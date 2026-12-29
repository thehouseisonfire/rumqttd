use flume::Sender;

#[cfg(feature = "use-rustls")]
use std::{path::Path, sync::Arc};

use std::{io, net::AddrParseError, time::Duration};

use tokio::{
    net::TcpStream,
    time::{Instant, sleep, sleep_until},
};

#[cfg(feature = "use-rustls")]
use tokio_rustls::{
    TlsConnector,
    rustls::{
        ClientConfig, Error as TLSError, RootCertStore,
        pki_types::{
            CertificateDer, InvalidDnsNameError, PrivateKeyDer, ServerName,
            pem::{self, PemObject},
        },
    },
};

use tracing::*;

use crate::{
    BridgeConfig, ConnectionId, Notification, Transport,
    link::{local::LinkError, network::Network},
    local::LinkBuilder,
    protocol::{self, Connect, Packet, PingReq, Protocol, QoS, RetainForwardRule, Subscribe},
    router::Event,
};

use super::network;

#[cfg(feature = "use-rustls")]
use super::network::N;
#[cfg(feature = "use-rustls")]
use crate::ClientAuth;

#[tracing::instrument(name = "bridge_link", skip_all)]
pub async fn start<P>(
    config: BridgeConfig,
    router_tx: Sender<(ConnectionId, Event)>,
    protocol: P,
) -> Result<(), BridgeError>
where
    P: Protocol + Clone + Send + 'static,
{
    run(&config, router_tx, async || {
        network_connect(&config, &config.addr, protocol.clone()).await
    })
    .await
}

async fn run<P: Protocol>(
    config: &BridgeConfig,
    router_tx: Sender<(ConnectionId, Event)>,
    mut connect: impl AsyncFnMut() -> Result<Network<P>, BridgeError>,
) -> Result<(), BridgeError> {
    info!(
        client_id = config.name,
        remote_addr = &config.addr,
        "Starting bridge with subscription on filter \"{}\"",
        &config.sub_path,
    );
    loop {
        let result = match handshake_timeout(config, connect()).await {
            Ok(network) => session(config, network, router_tx.clone()).await,
            Err(e) => Err(e),
        };
        match result {
            Err(e) if router_tx.is_disconnected() => return Err(e),
            Err(e) => warn!(error = ?e, "Bridge session failed, reconnecting"),
            Ok(()) => return Ok(()),
        }
        sleep(Duration::from_secs(config.reconnection_delay)).await;
    }
}

/// All upstream I/O, including acknowledgement writes, belongs to one
/// session. Drop the old transport before waiting to reconnect.
async fn session<P: Protocol>(
    config: &BridgeConfig,
    mut network: Network<P>,
    router_tx: Sender<(ConnectionId, Event)>,
) -> Result<(), BridgeError> {
    connect_upstream(config, &mut network).await?;
    // The upstream uses clean sessions. A fresh link prevents queued ACKs
    // and QoS state from the old connection crossing into the next one.
    let (mut tx, mut rx, _) = LinkBuilder::new(&config.name, router_tx)
        .dynamic_filters(true)
        .build_managed()?;
    // Only subscribe once we can route publications. A failed SUBACK
    // drops the managed receiver and releases the slot before retrying.
    subscribe_upstream(config, &mut network).await?;
    debug!(remote_addr = config.addr, "Bridge subscribed");
    let period = Duration::from_secs(config.ping_delay);
    let mut ping_deadline = Instant::now() + period;
    let mut ping_unacked = false;
    loop {
        tokio::select! {
            packet = network.read() => match packet? {
                packet @ Packet::Publish(..) => { tx.send(packet).await?; }
                Packet::PingResp(_) => ping_unacked = false,
                packet => warn!("Expected publish, got {:?}", packet),
            },
            notification = rx.next() => {
                if let Some(Notification::DeviceAck(ack)) = notification? {
                    network.write(ack.into()).await?;
                }
            }
            _ = sleep_until(ping_deadline) => {
                if ping_unacked {
                    return Err(io::Error::new(io::ErrorKind::TimedOut, "missing bridge PINGRESP").into());
                }
                network.write(Packet::PingReq(PingReq)).await?;
                // The peer gets the whole response interval even if the
                // transport took longer than one interval to accept the write.
                ping_deadline = Instant::now() + period;
                ping_unacked = true;
            }
        }
    }
}

async fn network_connect<P: Protocol>(
    config: &BridgeConfig,
    addr: &str,
    protocol: P,
) -> Result<Network<P>, BridgeError> {
    match &config.transport {
        Transport::Tcp => {
            let socket = TcpStream::connect(addr).await?;
            Ok(Network::new(
                Box::new(socket),
                config.connections.max_payload_size,
                config.connections.max_inflight_count,
                protocol,
            ))
        }
        #[cfg(feature = "use-rustls")]
        Transport::Tls { ca, client_auth } => {
            let tcp_stream = TcpStream::connect(addr).await?;
            // addr should be in format host:port
            let host = addr.split(':').next().unwrap();
            let socket = tls_connect(host, &ca, client_auth, tcp_stream).await?;
            Ok(Network::new(
                Box::new(socket),
                config.connections.max_payload_size,
                config.connections.max_inflight_count,
                protocol,
            ))
        }
        #[cfg(not(feature = "use-rustls"))]
        Transport::Tls { .. } => {
            Err(io::Error::new(io::ErrorKind::Unsupported, "bridge TLS requires use-rustls").into())
        }
    }
}

#[cfg(feature = "use-rustls")]
pub async fn tls_connect<P: AsRef<Path>>(
    host: &str,
    ca_file: P,
    client_auth_opt: &Option<ClientAuth>,
    tcp: TcpStream,
) -> Result<Box<dyn N>, BridgeError> {
    let mut root_cert_store = RootCertStore::empty();

    for cert in CertificateDer::pem_file_iter(ca_file)? {
        root_cert_store.add(cert?)?;
    }

    if root_cert_store.is_empty() {
        return Err(BridgeError::NoValidCertInChain);
    }

    let provider = tokio_rustls::rustls::crypto::aws_lc_rs::default_provider();
    let config = ClientConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(root_cert_store);

    let config = if let Some(ClientAuth {
        certs: certs_path,
        key: key_path,
    }) = client_auth_opt
    {
        let certs = CertificateDer::pem_file_iter(certs_path)?.collect::<Result<Vec<_>, _>>()?;
        let key = PrivateKeyDer::from_pem_file(key_path)?;
        config.with_client_auth_cert(certs, key)?
    } else {
        config.with_no_client_auth()
    };

    let connector = TlsConnector::from(Arc::new(config));
    let domain = ServerName::try_from(host)?.to_owned();
    Ok(Box::new(connector.connect(domain, tcp).await?))
}

async fn connect_upstream<P: Protocol>(
    config: &BridgeConfig,
    network: &mut Network<P>,
) -> Result<(), BridgeError> {
    let connect = Connect {
        keep_alive: 10,
        client_id: config.name.clone(),
        clean_session: true,
    };
    let packet = Packet::Connect(connect, None, None, None, None);

    send_and_recv(config, network, packet, |packet| {
        matches!(packet, Packet::ConnAck(ack, _) if
            ack.code == protocol::ConnectReturnCode::Success && !ack.session_present)
    })
    .await
}

async fn subscribe_upstream<P: Protocol>(
    config: &BridgeConfig,
    network: &mut Network<P>,
) -> Result<(), BridgeError> {
    use protocol::SubscribeReasonCode;
    let qos = protocol::qos(config.qos).ok_or(BridgeError::InvalidQos)?;

    let filters = vec![protocol::Filter {
        path: config.sub_path.clone(),
        qos,
        nolocal: false,
        preserve_retain: false,
        retain_forward_rule: RetainForwardRule::Never,
    }];

    let subscribe = Subscribe { pkid: 1, filters };
    let packet = Packet::Subscribe(subscribe, None);
    send_and_recv(config, network, packet, |packet| {
        let Packet::SubAck(ack, _) = packet else {
            return false;
        };
        let granted = match ack.return_codes.as_slice() {
            [SubscribeReasonCode::Success(qos)] => *qos,
            [SubscribeReasonCode::QoS0] => QoS::AtMostOnce,
            [SubscribeReasonCode::QoS1] => QoS::AtLeastOnce,
            [SubscribeReasonCode::QoS2] => QoS::ExactlyOnce,
            _ => return false,
        };
        ack.pkid == 1 && granted <= qos
    })
    .await
}

async fn send_and_recv<F: FnOnce(Packet) -> bool, P: Protocol>(
    config: &BridgeConfig,
    network: &mut Network<P>,
    send_packet: Packet,
    accept_recv: F,
) -> Result<(), BridgeError> {
    let exchange = async {
        network.write(send_packet).await?;
        if accept_recv(network.read().await?) {
            Ok(())
        } else {
            Err(BridgeError::InvalidPacket)
        }
    };
    handshake_timeout(config, exchange).await
}

/// Bound transport setup (including TLS) and each MQTT handshake exchange.
/// Dropping a timed-out future lets the reconnect loop start from a fresh socket.
async fn handshake_timeout<T>(
    config: &BridgeConfig,
    exchange: impl Future<Output = Result<T, BridgeError>>,
) -> Result<T, BridgeError> {
    let timeout = Duration::from_millis(config.connections.connection_timeout_ms.into());
    if timeout.is_zero() {
        return exchange.await;
    }
    tokio::time::timeout(timeout, exchange)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "bridge handshake timed out"))?
}

#[derive(Debug, thiserror::Error)]
pub enum BridgeError {
    #[error("Addr - {0}")]
    Addr(#[from] AddrParseError),
    #[error("I/O - {0}")]
    Io(#[from] io::Error),
    #[error("Network - {0}")]
    Network(#[from] network::Error),
    #[cfg(feature = "use-rustls")]
    #[error("Invalid PEM file - {0}")]
    Pem(#[from] pem::Error),
    #[error("DNS name - {0}")]
    #[cfg(feature = "use-rustls")]
    DNSName(#[from] InvalidDnsNameError),
    #[error("TLS error - {0}")]
    #[cfg(feature = "use-rustls")]
    Tls(#[from] TLSError),
    #[error("local link - {0}")]
    Link(#[from] LinkError),
    #[error("Invalid qos")]
    InvalidQos,
    #[error("Invalid packet")]
    InvalidPacket,
    #[cfg(feature = "use-rustls")]
    #[error("Invalid trust_anchor")]
    NoValidCertInChain,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ConnectionSettings, Router, RouterConfig, protocol::v4::V4};
    use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex, join};

    fn upstream() -> (Network<V4>, DuplexStream, DuplexStream) {
        upstream_with_capacity(128)
    }

    fn upstream_with_capacity(capacity: usize) -> (Network<V4>, DuplexStream, DuplexStream) {
        // Independent halves let the upstream refuse writes while its
        // publishing side stays open. A read error cannot cause this retry.
        let (reader, upstream_write) = duplex(128);
        let (writer, upstream_read) = duplex(capacity);
        let socket = Box::new(join(reader, writer));
        (
            Network::new(socket, 1024, 16, V4),
            upstream_read,
            upstream_write,
        )
    }

    fn config(qos: u8) -> BridgeConfig {
        BridgeConfig {
            name: "bridge".into(),
            addr: "test".into(),
            qos,
            sub_path: "a".into(),
            reconnection_delay: 0,
            ping_delay: 30,
            transport: Transport::Tcp,
            connections: ConnectionSettings {
                connection_timeout_ms: 1000,
                max_payload_size: 1024,
                max_inflight_count: 16,
                auth: None,
                external_auth: None,
                dynamic_filters: false,
            },
        }
    }

    fn router() -> Sender<(ConnectionId, Event)> {
        Router::new(
            0,
            RouterConfig {
                max_connections: 1,
                max_outgoing_packet_count: 16,
                max_segment_count: 1,
                max_segment_size: 1024,
                ..Default::default()
            },
        )
        .spawn()
    }

    async fn request(read: &mut DuplexStream, header: u8) {
        assert_eq!(read.read_u8().await.unwrap(), header);
        let len = read.read_u8().await.unwrap();
        let mut body = vec![0; len.into()];
        read.read_exact(&mut body).await.unwrap();
        if header == 0x82 {
            assert_eq!(&body[..2], &[0, 1]);
        }
    }

    async fn handshake(read: &mut DuplexStream, write: &mut DuplexStream, qos: u8) {
        request(read, 0x10).await;
        write.write_all(&[0x20, 2, 0, 0]).await.unwrap();
        request(read, 0x82).await;
        write.write_all(&[0x90, 3, 0, 1, qos]).await.unwrap();
    }

    #[tokio::test]
    async fn full_router_prevents_upstream_subscription() {
        let router = router();
        let _occupied = LinkBuilder::new("local", router.clone())
            .build_managed()
            .unwrap();
        let (network, mut read, mut write) = upstream();
        let config = config(1);
        let peer = async {
            request(&mut read, 0x10).await;
            write.write_all(&[0x20, 2, 0, 0]).await.unwrap();
            assert_eq!(
                read.read(&mut [0]).await.unwrap(),
                0,
                "unexpected SUBSCRIBE"
            );
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            let (result, ()) = tokio::join!(session(&config, network, router), peer);
            assert!(matches!(result, Err(BridgeError::Link(_))));
        })
        .await
        .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn missing_suback_releases_the_local_slot_on_timeout() {
        let router = router();
        let config = config(1);
        let (network, mut read, mut write) = upstream();
        let peer = async {
            request(&mut read, 0x10).await;
            write.write_all(&[0x20, 2, 0, 0]).await.unwrap();
            request(&mut read, 0x82).await;
            assert_eq!(read.read(&mut [0]).await.unwrap(), 0);
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            let (result, ()) = tokio::join!(session(&config, network, router.clone()), peer);
            assert!(
                matches!(result, Err(BridgeError::Io(e)) if e.kind() == io::ErrorKind::TimedOut)
            );
        })
        .await
        .unwrap();
        LinkBuilder::new("local", router).build_managed().unwrap();
    }

    #[tokio::test]
    async fn rejected_handshakes_release_the_local_slot() {
        let router = router();
        let config = config(1);
        for response in [
            &[0x20, 2, 0, 5][..],
            &[0x90, 3, 0, 1, 0x80],
            &[0x90, 3, 0, 2, 1],
        ] {
            let (network, mut read, mut write) = upstream();
            let peer = async {
                request(&mut read, 0x10).await;
                if response[0] == 0x90 {
                    write.write_all(&[0x20, 2, 0, 0]).await.unwrap();
                    request(&mut read, 0x82).await;
                    assert!(
                        LinkBuilder::new("local", router.clone())
                            .build_managed()
                            .is_err()
                    );
                }
                write.write_all(response).await.unwrap();
                assert_eq!(read.read(&mut [0]).await.unwrap(), 0);
            };
            tokio::time::timeout(Duration::from_secs(3), async {
                let (result, ()) = tokio::join!(session(&config, network, router.clone()), peer);
                assert!(matches!(result, Err(BridgeError::InvalidPacket)));
            })
            .await
            .unwrap();
            LinkBuilder::new("local", router.clone())
                .build_managed()
                .unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn ping_timeout_starts_after_backpressured_write() {
        let config = config(1);
        let period = Duration::from_secs(config.ping_delay);
        // One byte fits, so the two-byte PINGREQ cannot finish until we read.
        let (network, mut read, mut write) = upstream_with_capacity(1);
        let peer = async {
            handshake(&mut read, &mut write, 1).await;
            sleep(period * 3).await;
            request(&mut read, 0xc0).await;
            sleep(period / 2).await;
            write.write_all(&[0xd0, 0]).await.unwrap();
            request(&mut read, 0xc0).await;
        };
        tokio::select! {
            result = session(&config, network, router()) => panic!("premature timeout: {result:?}"),
            result = tokio::time::timeout(period * 5, peer) => result.unwrap(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn transport_timeout_retries_and_zero_waits_for_the_first_attempt() {
        for timeout_ms in [1000, 0] {
            let mut config = config(1);
            config.connections.connection_timeout_ms = timeout_ms;
            config.reconnection_delay = 2;
            let (network, mut read, mut write) = upstream();
            let mut socket = Some(network);
            let mut attempts = 0;
            let started = Instant::now();
            let bridge = run(&config, router(), async || {
                attempts += 1;
                if attempts == 1 {
                    // Model a TCP or TLS handshake stalled beyond the timeout.
                    sleep(Duration::from_secs(10)).await;
                }
                Ok(socket.take().unwrap())
            });
            tokio::select! {
                result = bridge => panic!("bridge stopped: {result:?}"),
                result = tokio::time::timeout(Duration::from_secs(12), handshake(&mut read, &mut write, 1)) => result.unwrap(),
            }
            if timeout_ms == 0 {
                assert_eq!(attempts, 1);
                assert!(started.elapsed() >= Duration::from_secs(10));
            } else {
                assert_eq!(attempts, 2);
                assert!(
                    (Duration::from_secs(3)..Duration::from_secs(4)).contains(&started.elapsed())
                );
            }
        }
    }

    #[tokio::test]
    async fn failed_ack_write_reconnects_and_resubscribes() {
        for qos in [1, 2] {
            let config = config(qos);
            let router = router();
            let (first, mut read, mut write) = upstream();
            let (second, mut next_read, mut next_write) = upstream();
            let mut sockets = [first, second].into_iter();
            let bridge = run(&config, router.clone(), async || {
                Ok(sockets.next().unwrap())
            });
            let exercise = async move {
                handshake(&mut read, &mut write, qos).await;
                drop(read);
                let mut publish = [0x30 | (qos << 1), 6, 0, 1, b'a', 0, 1, b'x'];
                write.write_all(&publish).await.unwrap();

                handshake(&mut next_read, &mut next_write, qos).await;
                publish[6] = 2;
                next_write.write_all(&publish).await.unwrap();
                let mut ack = [0; 4];
                next_read.read_exact(&mut ack).await.unwrap();
                let header = if qos == 1 { 0x40 } else { 0x50 };
                assert_eq!(ack, [header, 2, 0, 2]);
            };
            tokio::select! {
                result = bridge => panic!("bridge stopped: {result:?}"),
                result = tokio::time::timeout(Duration::from_secs(3), exercise) => result.unwrap(),
            }
            LinkBuilder::new("replacement", router).build().unwrap();
        }
    }
}
