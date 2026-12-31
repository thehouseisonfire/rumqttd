use crate::link::local::{LinkError, LinkRx, LinkTx};
use crate::link::network;
use crate::link::network::{Network, check_setup_deadline};
use crate::local::{LinkBuilder, RemoteRegistration};
use crate::protocol::{ConnAck, Connect, ConnectReturnCode, Login, Packet, Protocol};
use crate::router::{Event, Notification, Takeover};
use crate::{ConnectionId, ConnectionSettings};

use flume::{RecvError, SendError, Sender, TrySendError};
use std::collections::VecDeque;
use std::io;
use std::sync::Arc;
use subtle::ConstantTimeEq;
use tokio::select;
use tokio::time::{Duration, Instant, sleep_until};
use tracing::{Span, trace};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("I/O")]
    Io(#[from] io::Error),
    #[error("Zero keep alive")]
    ZeroKeepAlive,
    #[error("Not connect packet")]
    NotConnectPacket(Box<Packet>),
    #[error("Network {0}")]
    Network(#[from] network::Error),
    #[error("Channel send error")]
    Send(#[from] SendError<(ConnectionId, Event)>),
    #[error("Channel recv error")]
    Recv(#[from] RecvError),
    #[error("Got new session, disconnecting old one")]
    SessionEnd,
    #[error("Persistent session requires valid client id")]
    InvalidClientId,
    #[error("Unexpected router message")]
    NotConnectionAck,
    #[error("ConnAck error {0}")]
    ConnectionAck(String),
    #[error("Authentication error")]
    InvalidAuth,
    #[error("Channel try send error")]
    TrySend(#[from] TrySendError<(ConnectionId, Event)>),
    #[error("Link error = {0}")]
    Link(#[from] LinkError),
}

/// Orchestrates between Router and Network.
pub struct RemoteLink<P> {
    connect: Connect,
    network: Network<P>,
    link_tx: LinkTx,
    link_rx: LinkRx,
    takeover: Arc<Takeover>,
}

impl<P: Protocol> RemoteLink<P> {
    pub async fn new(
        router_tx: Sender<(ConnectionId, Event)>,
        tenant_id: Option<String>,
        mut network: Network<P>,
        connect_packet: Packet,
        dynamic_filters: bool,
        assigned_client_id: Option<String>,
        deadline: Instant,
    ) -> Result<RemoteLink<P>, Error> {
        let Packet::Connect(connect, props, lastwill, lastwill_props, _) = connect_packet else {
            return Err(Error::NotConnectPacket(Box::new(connect_packet)));
        };

        let client_id = assigned_client_id.as_ref().unwrap_or(&connect.client_id);
        let clean_session = connect.clean_session;

        let topic_alias_max = props.as_ref().and_then(|p| p.topic_alias_max);
        let receive_maximum = props
            .as_ref()
            .and_then(|p| p.receive_maximum)
            .unwrap_or(u16::MAX);
        if receive_maximum == 0 {
            let ack = ConnAck {
                session_present: false,
                code: ConnectReturnCode::ProtocolError,
            };
            network.write_connack(ack, None, deadline).await?;
            return Err(Error::ConnectionAck("zero Receive Maximum".into()));
        }
        let session_expiry = props
            .as_ref()
            .and_then(|p| p.session_expiry_interval)
            .unwrap_or_else(|| {
                network
                    .protocol
                    .default_session_expiry_interval(clean_session)
            });

        // timeout_at polls the inner future first. Authentication can
        // become ready while the listener is past its setup deadline.
        check_setup_deadline(deadline)?;
        let RemoteRegistration {
            tx: link_tx,
            rx: link_rx,
            ack,
            mut properties,
            takeover,
        } = LinkBuilder::new(client_id, router_tx)
            .tenant_id(tenant_id)
            .clean_session(clean_session)
            .session_expiry_interval(session_expiry)
            .receive_maximum(receive_maximum)
            .last_will(lastwill)
            .last_will_properties(lastwill_props)
            .dynamic_filters(dynamic_filters)
            .topic_alias_max(topic_alias_max.unwrap_or(0))
            .build_remote(network.protocol.supports_server_disconnect(), deadline)
            .await?;

        let id = link_rx.id();
        Span::current().record("connection_id", id);

        // Only this task writes to the socket. Queued session replay and
        // pipelined client packets wait for the complete CONNACK write.
        properties.assigned_client_identifier = assigned_client_id;
        select! {
            biased;
            _ = takeover.wait() => return Err(Error::SessionEnd),
            result = network.write_connack(ack, Some(properties), deadline) => result?,
        }

        Ok(RemoteLink {
            connect,
            network,
            link_tx,
            link_rx,
            takeover,
        })
    }

    pub async fn start(mut self) -> Result<(), Error> {
        self.network.set_keepalive(self.connect.keep_alive);
        let mqtt5 = self.network.protocol.supports_server_disconnect();
        // One timer per takeover, independent of the socket and notification
        // queue. Let an in-flight packet finish before the queued DISCONNECT.
        // If it stalls, dropping the whole link avoids splicing MQTT frames.
        let close = async {
            let taken_over_at = self.takeover.wait().await?;
            if mqtt5 {
                sleep_until(taken_over_at + TAKEOVER_GRACE).await;
            }
            Some(())
        };
        select! {
            biased;
            Some(()) = close => Ok(()),
            result = Self::run(&mut self.network, &self.link_tx, &mut self.link_rx, &self.takeover) => result,
        }
    }

    async fn run(
        network: &mut Network<P>,
        link_tx: &LinkTx,
        link_rx: &mut LinkRx,
        takeover: &Takeover,
    ) -> Result<(), Error> {
        let mut notifications = VecDeque::new();
        let mut closing = false;

        loop {
            closing |= takeover.has_started();
            select! {
                o = network.read(), if !closing => {
                    // Takeover can start during poll_read itself. Even EOF
                    // leaves the write half available for DISCONNECT.
                    if takeover.has_started() {
                        continue;
                    }
                    let packet = o?;
                    let (pending, disconnect) = {
                        let mut buffer = link_tx.buffer();
                        let pending = !buffer.is_empty();
                        buffer.push_back(packet);
                        let len = network.readv(&mut buffer)?;
                        trace!("Packets read from network, count = {}", len);
                        (pending, matches!(buffer.back(), Some(Packet::Disconnect(..))))
                    };

                    // The router swaps the entire buffer on each wakeup. A pending
                    // wakeup already covers the final batch. Keep the bounded send
                    // for ongoing traffic so a busy router still applies backpressure.
                    if !pending || !disconnect {
                        send_while_active(takeover, link_tx.notify()).await?;
                    }
                    // The router can reject an earlier packet in this batch.
                    // Stop reading and wait for its reply or channel closure.
                    closing = disconnect;
                }
                o = link_rx.exchange(&mut notifications) => {
                    match o {
                        Err(LinkError::Recv(RecvError::Disconnected)) if closing => return Ok(()),
                        other => other?,
                    }
                    closing |= takeover.has_started();
                    let mut packets = VecDeque::new();
                    let mut unscheduled = false;

                    for notif in notifications.drain(..) {
                        if closing && !matches!(notif, Notification::Disconnect(..)) {
                            continue;
                        }
                        if let Some(packet) = notif.into() {
                            packets.push_back(packet);
                        } else {
                            unscheduled = true;
                        }
                    }
                    if matches!(packets.back(), Some(Packet::Disconnect(..))) {
                        // The router has released this slot. Even a failed final
                        // write must not trigger a second disconnect for its ID.
                        if let Err(error) = network.writev(packets).await {
                            trace!(?error, "could not send final DISCONNECT");
                        }
                        return Ok(());
                    }
                    if closing {
                        continue;
                    }
                    network.writev(packets).await?;
                    if unscheduled {
                        send_while_active(takeover, link_rx.wake()).await?;
                    }
                }
            }
        }
    }
}

const TAKEOVER_GRACE: Duration = Duration::from_secs(1);

// The takeover receiver wakes this same task and is polled first. Cancel
// obsolete channel sends even if the router never frees a slot. Socket
// writes stay outside this helper so they can finish the current frame.
async fn send_while_active(
    takeover: &Takeover,
    send: impl Future<Output = Result<(), LinkError>>,
) -> Result<(), LinkError> {
    let mut send = std::pin::pin!(send);
    std::future::poll_fn(|cx| {
        if takeover.has_started() {
            std::task::Poll::Ready(Ok(()))
        } else {
            send.as_mut().poll(cx)
        }
    })
    .await
}

/// Read MQTT connect packet from network and verify it.
/// authentication and checks are done here.
pub async fn mqtt_connect<P>(
    config: Arc<ConnectionSettings>,
    network: &mut Network<P>,
    deadline: Instant,
) -> Result<Packet, Error>
where
    P: Protocol,
{
    // The listener runs the whole setup under one deadline, including
    // transport negotiation, authentication, registration and CONNACK.
    let packet = network.read().await?;

    let (connect, _props, login) = match packet {
        Packet::Connect(ref connect, ref props, _, _, ref login) => (connect, props, login),
        packet => return Err(Error::NotConnectPacket(Box::new(packet))),
    };

    Span::current().record("client_id", &connect.client_id);

    check_setup_deadline(deadline)?;
    handle_auth(config, login.as_ref(), &connect.client_id).await?;

    // When keep_alive feature is disabled client can live forever, which is not good in
    // distributed broker context so currenlty we don't allow it.
    if connect.keep_alive == 0 {
        return Err(Error::ZeroKeepAlive);
    }

    let empty_client_id = connect.client_id.is_empty();
    let clean_session = connect.clean_session;

    if empty_client_id && !clean_session {
        let ack = ConnAck {
            session_present: false,
            code: ConnectReturnCode::ClientIdentifierNotValid,
        };

        network.write_connack(ack, None, deadline).await?;

        return Err(Error::InvalidClientId);
    }

    Ok(packet)
}

async fn handle_auth(
    config: Arc<ConnectionSettings>,
    login: Option<&Login>,
    client_id: &str,
) -> Result<(), Error> {
    if config.auth.is_none() && config.external_auth.is_none() {
        return Ok(());
    }

    // if authentication is configured and connect packet doesn't have login details
    // return an error
    let Some(login) = login else {
        return Err(Error::InvalidAuth);
    };

    let username = &login.username;
    let password = &login.password;

    if let Some(auth) = &config.external_auth {
        if !auth(
            client_id.to_owned(),
            username.to_owned(),
            password.to_owned(),
        )
        .await
        {
            return Err(Error::InvalidAuth);
        }

        return Ok(());
    }

    if let Some(pairs) = &config.auth {
        if let Some(stored_password) = pairs.get(username)
            && stored_password.as_bytes().ct_eq(password.as_bytes()).into()
        {
            return Ok(());
        }

        return Err(Error::InvalidAuth);
    }

    Err(Error::InvalidAuth)
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc};

    use crate::{ConnectionSettings, protocol::Login};

    use super::handle_auth;

    fn config() -> ConnectionSettings {
        ConnectionSettings {
            connection_timeout_ms: 0,
            max_payload_size: 0,
            max_inflight_count: 0,
            auth: None,
            external_auth: None,
            dynamic_filters: false,
        }
    }

    // A synchronous codec or socket can use up the remaining setup time
    // without returning Pending. Advance the paused clock inside that poll.
    fn expire_setup() {
        use std::task::{Context, Waker};
        let mut advance = std::pin::pin!(tokio::time::advance(super::Duration::from_secs(1)));
        let _ = advance
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
    }

    #[tokio::test(start_paused = true)]
    async fn slow_codec_cannot_start_late_authentication_or_send_connack() {
        use super::{
            ConnAck, ConnectReturnCode, Duration, Instant, Network, Packet, Protocol, mqtt_connect,
            network,
        };
        use crate::protocol::{self, Connect, v4::V4, v5::V5};
        use bytes::BytesMut;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        struct Slow<P>(P);
        impl<P: Protocol> Protocol for Slow<P> {
            fn read_mut(
                &mut self,
                bytes: &mut BytesMut,
                max: usize,
            ) -> Result<Packet, protocol::Error> {
                let packet = self.0.read_mut(bytes, max)?;
                expire_setup();
                Ok(packet)
            }

            fn write(
                &self,
                packet: Packet,
                bytes: &mut BytesMut,
            ) -> Result<usize, protocol::Error> {
                let n = self.0.write(packet, bytes)?;
                expire_setup();
                Ok(n)
            }
        }

        async fn check(protocol: impl Protocol) {
            let mut settings = config();
            settings.set_auth_handler(|_, _, _| async { panic!("late authentication") });
            let (socket, mut peer) = tokio::io::duplex(128);
            let connect = Connect {
                keep_alive: 30,
                client_id: "late".into(),
                clean_session: true,
            };
            let mut bytes = BytesMut::new();
            protocol
                .write(
                    Packet::Connect(connect, None, None, None, Some(login())),
                    &mut bytes,
                )
                .unwrap();
            peer.write_all(&bytes).await.unwrap();
            let mut network = Network::new(Box::new(socket), 1024, 16, Slow(protocol));
            let deadline = Instant::now() + Duration::from_secs(1);
            assert!(matches!(
                mqtt_connect(Arc::new(settings), &mut network, deadline).await,
                Err(super::Error::Network(network::Error::SetupTimeout))
            ));

            let ack = ConnAck {
                session_present: false,
                code: ConnectReturnCode::Success,
            };
            let deadline = Instant::now() + Duration::from_secs(1);
            assert!(matches!(
                network.write_connack(ack, None, deadline).await,
                Err(network::Error::SetupTimeout)
            ));
            drop(network);
            assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
        }

        tokio::time::timeout(Duration::from_secs(5), async {
            check(V4).await;
            check(V5).await;
        })
        .await
        .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn connack_checks_time_between_ready_writes_and_before_flush() {
        use super::{ConnAck, ConnectReturnCode, Duration, Instant, Network, network};
        use crate::protocol::v4::V4;
        use std::{
            io,
            pin::Pin,
            task::{Context, Poll},
        };
        use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

        struct SlowWrite {
            limit: usize,
        }
        impl AsyncRead for SlowWrite {
            fn poll_read(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
                _: &mut ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                unreachable!()
            }
        }
        impl AsyncWrite for SlowWrite {
            fn poll_write(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                assert_eq!(buf[0], 0x20, "second write after deadline");
                expire_setup();
                Poll::Ready(Ok(buf.len().min(self.limit)))
            }
            fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                panic!("flush after deadline")
            }
            fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                unreachable!()
            }
        }

        for limit in [1, 4] {
            let mut network = Network::new(Box::new(SlowWrite { limit }), 1024, 16, V4);
            let ack = ConnAck {
                session_present: false,
                code: ConnectReturnCode::ClientIdentifierNotValid,
            };
            let deadline = Instant::now() + Duration::from_secs(1);
            assert!(matches!(
                network.write_connack(ack, None, deadline).await,
                Err(network::Error::SetupTimeout)
            ));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn rejected_connacks_obey_the_setup_deadline() {
        use super::{Error, Instant, Network, Protocol, RemoteLink, mqtt_connect, network::N};
        use crate::protocol::{v4::V4, v5::V5};
        use std::task::{Context, Waker};
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt, BufStream},
            time::{Duration, advance, timeout, timeout_at},
        };

        #[derive(Clone, Copy)]
        enum Stage {
            BeforeWrite,
            PartialWrite,
            PartialFlush,
        }

        async fn check(protocol: impl Protocol, connect: &[u8], stage: Stage) {
            let (mut socket, mut peer) = tokio::io::duplex(64);
            peer.write_all(connect).await.unwrap();
            if !matches!(stage, Stage::BeforeWrite) {
                // Leave room for only the CONNACK packet type.
                socket.write_all(&[0; 63]).await.unwrap();
            }
            let socket: Box<dyn N> = match stage {
                Stage::PartialFlush => Box::new(BufStream::new(socket)),
                _ => Box::new(socket),
            };
            let mut network = Network::new(socket, 1024, 16, protocol);
            let (tx, rx) = flume::bounded(1);
            let delay = Duration::from_secs(1);
            let deadline = Instant::now() + delay;
            let mut setup = Box::pin(timeout_at(deadline, async move {
                let packet = mqtt_connect(Arc::new(config()), &mut network, deadline).await?;
                RemoteLink::new(tx, None, network, packet, false, None, deadline).await
            }));

            if !matches!(stage, Stage::BeforeWrite) {
                let mut cx = Context::from_waker(Waker::noop());
                assert!(setup.as_mut().poll(&mut cx).is_pending());
                let mut prefix = [0; 64];
                peer.read_exact(&mut prefix).await.unwrap();
                assert_eq!(prefix[63], 0x20);
            }
            // Both the socket and the timeout are ready on this poll.
            advance(delay).await;
            assert!(matches!(
                setup.await,
                Ok(Err(Error::Network(
                    crate::link::network::Error::SetupTimeout
                )))
            ));
            assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
            assert!(rx.is_empty());
        }

        for stage in [Stage::BeforeWrite, Stage::PartialWrite, Stage::PartialFlush] {
            timeout(Duration::from_secs(5), async {
                // Persistent CONNECT with an empty identifier.
                check(V4, b"\x10\x0c\0\x04MQTT\x04\0\0\x1e\0\0", stage).await;
                check(V5, b"\x10\x0d\0\x04MQTT\x05\0\0\x1e\0\0\0", stage).await;
                // MQTT 5 Receive Maximum of zero.
                check(
                    V5,
                    b"\x10\x11\0\x04MQTT\x05\x02\0\x1e\x03\x21\0\0\0\x01x",
                    stage,
                )
                .await;
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn cancelled_connack_write_releases_registration() {
        use super::{Network, RemoteLink};
        use crate::{
            Router, RouterConfig,
            local::LinkBuilder,
            protocol::{Connect, Packet, v4::V4},
        };
        use std::time::Duration;
        let router = Router::new(
            0,
            RouterConfig {
                max_connections: 1,
                max_outgoing_packet_count: 16,
                max_segment_count: 1,
                max_segment_size: 1024,
                ..Default::default()
            },
        )
        .spawn();
        let (socket, mut peer) = tokio::io::duplex(1);
        let network = Network::new(Box::new(socket), 1024, 16, V4);
        let connect = Connect {
            keep_alive: 30,
            client_id: "remote".into(),
            clean_session: true,
        };
        let packet = Packet::Connect(connect, None, None, None, None);
        let mut connecting = Box::pin(RemoteLink::new(
            router.clone(),
            None,
            network,
            packet,
            false,
            None,
            tokio::time::Instant::now() + Duration::from_secs(5),
        ));
        use tokio::io::AsyncReadExt;
        tokio::select! {
            _ = &mut connecting => panic!("CONNACK cannot fit in the socket"),
            byte = tokio::time::timeout(Duration::from_secs(2), peer.read_u8()) => assert_eq!(byte.unwrap().unwrap(), 0x20),
        }
        drop(connecting);
        LinkBuilder::new("other", router).build().unwrap();
    }

    fn login() -> Login {
        Login {
            username: "u".to_owned(),
            password: "p".to_owned(),
        }
    }

    #[tokio::test]
    async fn no_login_no_auth() {
        let cfg = Arc::new(config());
        let r = handle_auth(cfg, None, "").await;
        assert!(r.is_ok());
    }

    #[tokio::test]
    async fn some_login_no_auth() {
        let cfg = Arc::new(config());
        let login = login();
        let r = handle_auth(cfg, Some(&login), "").await;
        assert!(r.is_ok());
    }

    #[tokio::test]
    async fn login_matches_static_auth() {
        let login = login();
        let mut map = HashMap::<String, String>::new();
        map.insert(login.username.clone(), login.password.clone());

        let mut cfg = config();
        cfg.auth = Some(map);

        let r = handle_auth(Arc::new(cfg), Some(&login), "").await;
        assert!(r.is_ok());
    }

    #[tokio::test]
    async fn login_fails_static_no_external() {
        let login = login();
        let mut map = HashMap::<String, String>::new();
        map.insert("wrong".to_owned(), "wrong".to_owned());

        let mut cfg = config();
        cfg.auth = Some(map);

        let r = handle_auth(Arc::new(cfg), Some(&login), "").await;
        assert!(r.is_err());
    }

    #[tokio::test]
    async fn login_fails_static_matches_external() {
        let login = login();

        let mut map = HashMap::<String, String>::new();
        map.insert("wrong".to_owned(), "wrong".to_owned());

        let dynamic = |_: String, _: String, _: String| async { true };

        let mut cfg = config();
        cfg.auth = Some(map);
        cfg.set_auth_handler(dynamic);

        let r = handle_auth(Arc::new(cfg), Some(&login), "").await;
        assert!(r.is_ok());
    }

    #[tokio::test]
    async fn login_fails_static_fails_external() {
        let login = login();

        let mut map = HashMap::<String, String>::new();
        map.insert("wrong".to_owned(), "wrong".to_owned());

        let dynamic = |_: String, _: String, _: String| async { false };

        let mut cfg = config();
        cfg.auth = Some(map);
        cfg.set_auth_handler(dynamic);

        let r = handle_auth(Arc::new(cfg), Some(&login), "").await;
        assert!(r.is_err());
    }

    #[tokio::test]
    async fn external_auth_clousre_or_fnptr_type_check_or_fail_compile() {
        let closure = |_: String, _: String, _: String| async { false };
        async fn fnptr(_: String, _: String, _: String) -> bool {
            true
        }

        let mut cfg = config();
        cfg.set_auth_handler(closure);
        cfg.set_auth_handler(fnptr);
    }
}
