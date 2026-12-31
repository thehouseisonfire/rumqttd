use crate::link::alerts;
use crate::link::console::ConsoleLink;
use crate::link::network::{self, N, Network};
use crate::link::remote::{self, RemoteLink, mqtt_connect};
use crate::link::{bridge, timer};
use crate::local::LinkBuilder;
use crate::protocol::v4::V4;
use crate::protocol::v5::V5;
use crate::protocol::{Packet, Protocol};
#[cfg(any(feature = "use-rustls", feature = "use-native-tls"))]
use crate::server::tls::{self, TLSAcceptor};
use crate::{ConnectionSettings, meters};
use flume::{RecvError, SendError, Sender};
use std::collections::HashMap;
use std::sync::Arc;
use tracing::{Instrument, error, field, info, warn};
use uuid::Uuid;

#[cfg(feature = "websocket")]
use async_tungstenite::tokio::accept_hdr_async;
#[cfg(feature = "websocket")]
use async_tungstenite::tungstenite::handshake::server::{
    Callback, ErrorResponse, Request, Response,
};
#[cfg(feature = "websocket")]
use async_tungstenite::tungstenite::http::HeaderValue;
#[cfg(feature = "websocket")]
use ws_stream_tungstenite::WsStream;

use super::workers::Workers;
use std::io;
use std::time::Duration;

use crate::link::console;
use crate::link::local::{self, LinkRx, LinkTx};
use crate::router::{Event, Router};
use crate::{Config, ConnectionId, ServerSettings};

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::time::error::Elapsed;
use tokio::{task, time};

#[derive(Debug, thiserror::Error)]
#[error("Acceptor error")]
pub enum Error {
    #[error("I/O {0}")]
    Io(#[from] io::Error),
    #[error("Timeout")]
    Timeout(#[from] Elapsed),
    #[error("Channel recv error")]
    Recv(#[from] RecvError),
    #[error("Channel send error")]
    Send(#[from] SendError<(ConnectionId, Event)>),
    #[cfg(any(feature = "use-rustls", feature = "use-native-tls"))]
    #[error("Certs error = {0}")]
    Certs(#[from] tls::Error),
    #[error("Accept error = {0}")]
    Accept(String),
    #[error("Remote error = {0}")]
    Remote(#[from] remote::Error),
    #[error("Invalid configuration: {0}")]
    Config(String),
}

pub struct Broker {
    config: Config,
    router_stopped: flume::Receiver<()>,
    router_tx: Sender<(ConnectionId, Event)>,
}

impl Broker {
    /// Starts the router. Panics on invalid router limits or thread creation failure.
    /// Use [Self::try_new] to handle these errors.
    pub fn new(config: Config) -> Self {
        Self::try_new(config).expect("failed to create broker")
    }

    /// Starts the router for local links. [Self::start] prepares network listeners.
    pub fn try_new(config: Config) -> io::Result<Self> {
        let router = Router::try_new(config.id, config.router.clone())?.try_spawn()?;
        Ok(Self {
            config,
            router_tx: router.tx,
            router_stopped: router.stopped,
        })
    }

    // Link to get meters
    pub fn meters(&self) -> Result<meters::MetersLink, meters::LinkError> {
        meters::MetersLink::new(self.router_tx.clone())
    }

    // Link to get alerts
    pub fn alerts(&self) -> Result<alerts::AlertsLink, alerts::LinkError> {
        alerts::AlertsLink::new(self.router_tx.clone())
    }

    pub fn link(&self, client_id: &str) -> Result<(LinkTx, LinkRx), local::LinkError> {
        // Register this connection with the router. Router replies with ack which if ok will
        // start the link. Router can sometimes reject the connection (ex. max connection limit).
        let (link_tx, link_rx, _ack) =
            LinkBuilder::new(client_id, self.router_tx.clone()).build()?;
        Ok((link_tx, link_rx))
    }

    /// Bind all configured listeners before starting any of their accept loops.
    #[tracing::instrument(skip(self))]
    pub fn start(&mut self) -> Result<(), Error> {
        Ok(self.start_workers()?.wait()?)
    }

    fn start_workers(&self) -> Result<Workers, Error> {
        let config = &self.config;
        if config
            .metrics
            .iter()
            .flat_map(HashMap::values)
            .any(|m| m.push_interval == 0)
        {
            return Err(Error::Config(
                "metrics push_interval must be positive".into(),
            ));
        }
        if config.prometheus.as_ref().is_some_and(|p| p.interval == 0) {
            return Err(Error::Config("prometheus interval must be positive".into()));
        }
        if let Some(bridge) = &config.bridge {
            validate_thread_name(&bridge.name)?;
            if bridge.qos > 2 || bridge.ping_delay == 0 {
                return Err(Error::Config(
                    "bridge requires QoS 0, 1 or 2 and a positive ping_delay".into(),
                ));
            }
            #[cfg(not(feature = "use-rustls"))]
            if matches!(bridge.transport, crate::Transport::Tls { .. }) {
                return Err(Error::Config("bridge TLS requires use-rustls".into()));
            }
        }

        #[cfg(not(feature = "websocket"))]
        if config.ws.is_some() {
            warn!("websocket feature is disabled, [ws] config will be ignored.");
        }

        let mut listeners = Vec::new();
        for (servers, kind) in [
            (&config.v4, ListenerKind::V4),
            (&config.v5, ListenerKind::V5),
            #[cfg(feature = "websocket")]
            (&config.ws, ListenerKind::Websocket),
        ] {
            for settings in servers.iter().flat_map(HashMap::values) {
                validate_thread_name(&settings.name)?;
                let transport = prepare_listener(settings)?;
                let listener = bind(&settings.name, settings.listen)?;
                listeners.push((listener, settings, kind, transport));
            }
        }
        if listeners.is_empty() {
            return Err(Error::Config(
                "at least one enabled MQTT listener is required".into(),
            ));
        }

        let mut workers = Workers::new(self.router_stopped.clone());
        if let Some(settings) = &config.console {
            let listener = bind("console", &settings.listen)?;
            let link = Arc::new(ConsoleLink::new(settings.clone(), self.router_tx.clone()));
            workers.spawn("Console", move || {
                let listener = TcpListener::from_std(listener)?;
                Ok(console::prepare(link, listener))
            })?;
        }

        if let Some(settings) = config.prometheus.clone() {
            let router_tx = self.router_tx.clone();
            workers.spawn("Prometheus", move || {
                meters::prepare_prometheus(settings, router_tx)
            })?;
        }

        if let Some(metrics) = config.metrics.clone().filter(|m| !m.is_empty()) {
            let router_tx = self.router_tx.clone();
            workers.spawn("timer", move || Ok(timer::start(metrics, router_tx)))?;
        }
        if let Some(bridge) = config.bridge.clone() {
            let router_tx = self.router_tx.clone();
            let name = bridge.name.clone();
            workers.spawn(&name, move || {
                Ok(async move {
                    bridge::start(bridge, router_tx, V4)
                        .await
                        .map_err(io::Error::other)?;
                    Ok(())
                })
            })?;
        }

        for (listener, settings, kind, transport) in listeners {
            let router_tx = self.router_tx.clone();
            let server = settings.clone();
            workers.spawn(&settings.name, move || {
                let listener = TcpListener::from_std(listener)?;
                let addr = listener.local_addr()?;
                Ok(async move {
                    match kind {
                        ListenerKind::V4 => {
                            Server::new(server, router_tx, V4)
                                .serve_inner(listener, addr, LinkType::Remote, transport)
                                .await
                        }
                        ListenerKind::V5 => {
                            Server::new(server, router_tx, V5)
                                .serve_inner(listener, addr, LinkType::Remote, transport)
                                .await
                        }
                        #[cfg(feature = "websocket")]
                        ListenerKind::Websocket => {
                            Server::new(server, router_tx, V4)
                                .serve_inner(listener, addr, LinkType::Websocket, transport)
                                .await
                        }
                    }
                })
            })?;
        }
        workers.start()?;
        Ok(workers)
    }
}

#[derive(Clone, Copy)]
enum ListenerKind {
    V4,
    V5,
    #[cfg(feature = "websocket")]
    Websocket,
}

fn validate_thread_name(name: &str) -> Result<(), Error> {
    if name.contains('\0') {
        return Err(Error::Config(
            "thread names cannot contain NUL bytes".into(),
        ));
    }
    Ok(())
}

struct Transport {
    #[cfg(any(feature = "use-rustls", feature = "use-native-tls"))]
    tls: Option<TLSAcceptor>,
}

impl Transport {
    async fn accept(
        &self,
        socket: TcpStream,
        kind: LinkType,
        deadline: time::Instant,
    ) -> Result<(Option<String>, Box<dyn N>), Error> {
        #[cfg(any(feature = "use-rustls", feature = "use-native-tls"))]
        let (tenant, stream): (_, Box<dyn N>) = match &self.tls {
            Some(tls) => handshake(deadline, tls.accept(socket)).await??,
            None => (None, Box::new(socket)),
        };
        #[cfg(not(any(feature = "use-rustls", feature = "use-native-tls")))]
        let (tenant, stream): (_, Box<dyn N>) = (None, Box::new(socket));

        match kind {
            LinkType::Remote => {
                network::check_setup_deadline(deadline).map_err(remote::Error::from)?;
                Ok((tenant, stream))
            }
            #[cfg(feature = "websocket")]
            LinkType::Websocket => Ok((tenant, Self::websocket(stream, deadline).await?)),
        }
    }

    #[cfg(feature = "websocket")]
    async fn websocket(stream: Box<dyn N>, deadline: time::Instant) -> Result<Box<dyn N>, Error> {
        let ws = handshake(deadline, accept_hdr_async(stream, WSCallback))
            .await?
            .map_err(|e| Error::Accept(e.to_string()))?;
        Ok(Box::new(WsStream::new(ws)))
    }
}

// timeout_at wakes a stalled setup, but polls it before checking the timer.
// Guard each negotiation separately so a late TLS completion cannot start
// a WebSocket upgrade, even when both would finish in the same poll.
#[cfg(any(
    feature = "use-rustls",
    feature = "use-native-tls",
    feature = "websocket"
))]
async fn handshake<F: Future>(
    deadline: time::Instant,
    operation: F,
) -> Result<F::Output, remote::Error> {
    let mut operation = std::pin::pin!(operation);
    std::future::poll_fn(|cx| {
        network::check_setup_deadline(deadline)?;
        let output = std::task::ready!(operation.as_mut().poll(cx));
        network::check_setup_deadline(deadline)?;
        std::task::Poll::Ready(Ok(output))
    })
    .await
}

fn prepare_listener(settings: &ServerSettings) -> Result<Transport, Error> {
    let limits = &settings.connections;
    if limits.connection_timeout_ms == 0
        || limits.max_inflight_count == 0
        || limits.max_payload_size == 0
    {
        return Err(Error::Config(format!(
            "{}: connection_timeout_ms, max_inflight_count and max_payload_size must be positive",
            settings.name
        )));
    }
    #[cfg(not(any(feature = "use-rustls", feature = "use-native-tls")))]
    if settings.tls.is_some() {
        return Err(Error::Config(format!(
            "{}: TLS support is disabled",
            settings.name
        )));
    }
    Ok(Transport {
        #[cfg(any(feature = "use-rustls", feature = "use-native-tls"))]
        tls: settings.tls.as_ref().map(TLSAcceptor::new).transpose()?,
    })
}

fn bind(
    name: &str,
    addr: impl std::net::ToSocketAddrs + std::fmt::Display,
) -> io::Result<std::net::TcpListener> {
    let listener = std::net::TcpListener::bind(&addr)
        .map_err(|e| io::Error::new(e.kind(), format!("cannot bind {name} at {addr}: {e}")))?;
    listener.set_nonblocking(true)?;
    Ok(listener)
}

#[derive(Copy, Clone)]
pub enum LinkType {
    #[cfg(feature = "websocket")]
    Websocket,
    Remote,
}

pub struct Server<P> {
    config: ServerSettings,
    router_tx: Sender<(ConnectionId, Event)>,
    protocol: P,
}

impl<P: Protocol + Clone + Send + 'static> Server<P> {
    pub fn new(
        config: ServerSettings,
        router_tx: Sender<(ConnectionId, Event)>,
        protocol: P,
    ) -> Server<P> {
        Server {
            config,
            router_tx,
            protocol,
        }
    }

    pub async fn start(&mut self, link_type: LinkType) -> Result<(), Error> {
        let listener = TcpListener::bind(self.config.listen).await?;
        self.serve(listener, link_type).await
    }

    /// Serve an already bound listener on the current runtime.
    ///
    /// The listener determines the address. Dropping the future stops accepting
    /// connections. Existing connections run in their own tasks.
    pub async fn serve(&mut self, listener: TcpListener, link_type: LinkType) -> Result<(), Error> {
        let transport = prepare_listener(&self.config)?;
        let addr = listener.local_addr()?;
        Ok(self
            .serve_inner(listener, addr, link_type, transport)
            .await?)
    }

    async fn serve_inner(
        &mut self,
        listener: TcpListener,
        addr: std::net::SocketAddr,
        link_type: LinkType,
        transport: Transport,
    ) -> io::Result<()> {
        let delay = Duration::from_millis(self.config.next_connection_delay_ms);
        let config = Arc::new(self.config.connections.clone());
        let timeout = Duration::from_millis(config.connection_timeout_ms.into());
        let transport = Arc::new(transport);
        let setups = Arc::new(Semaphore::new(MAX_PENDING_CONNECTIONS));
        let mut count = 0usize;
        info!(config = self.config.name, listen_addr = %addr, "Listening for remote connections");

        loop {
            // Apply backpressure before accepting sockets. The router still
            // decides session capacity after resolving client ID takeover.
            let permit = setups
                .clone()
                .acquire_owned()
                .await
                .expect("listener owns the semaphore");
            let (stream, peer) = match listener.accept().await {
                Ok(socket) => socket,
                Err(e) => {
                    error!(error=?e, "Unable to accept socket.");
                    continue;
                }
            };
            let deadline = time::Instant::now() + timeout;
            let transport = transport.clone();
            let config = config.clone();
            let router = self.router_tx.clone();
            let protocol = self.protocol.clone();
            let span = tracing::error_span!("remote_link", %peer,
                tenant_id = field::Empty, client_id = field::Empty, connection_id = field::Empty);
            task::spawn(
                async move {
                    let setup = connect(
                        stream, link_type, transport, config, router, protocol, deadline,
                    );
                    let result = time::timeout_at(deadline, setup).await;
                    drop(permit);
                    match result {
                        Ok(Ok(link)) => remote(link).await,
                        Ok(Err(e)) => error!(error=?e, "Connection setup failed"),
                        Err(_) => warn!("Connection setup timed out"),
                    }
                }
                .instrument(span),
            );

            count = count.wrapping_add(1);
            pace_accepts(delay, count).await;
        }
    }
}

// Bound incomplete setups independently of long-lived connections. Give
// established traffic a chance to run even while the backlog stays ready.
const MAX_PENDING_CONNECTIONS: usize = 64;
const ACCEPT_BATCH: usize = 8;

async fn pace_accepts(delay: Duration, count: usize) {
    if !delay.is_zero() {
        time::sleep(delay).await;
    } else if count.is_multiple_of(ACCEPT_BATCH) {
        task::yield_now().await;
    }
}

/// Configures the Websocket connection to indicate the correct protocol
/// by adding the "sec-websocket-protocol" with value of "mqtt" to the response header
#[cfg(feature = "websocket")]
struct WSCallback;
#[cfg(feature = "websocket")]
impl Callback for WSCallback {
    fn on_request(
        self,
        _request: &Request,
        mut response: Response,
    ) -> Result<Response, ErrorResponse> {
        response
            .headers_mut()
            .insert("sec-websocket-protocol", HeaderValue::from_static("mqtt"));
        Ok(response)
    }
}

async fn connect<P: Protocol>(
    stream: TcpStream,
    kind: LinkType,
    transport: Arc<Transport>,
    config: Arc<ConnectionSettings>,
    router_tx: Sender<(ConnectionId, Event)>,
    protocol: P,
    deadline: time::Instant,
) -> Result<RemoteLink<P>, Error> {
    let (tenant_id, stream) = transport.accept(stream, kind, deadline).await?;
    if let Some(tenant) = &tenant_id {
        tracing::Span::current().record("tenant_id", tenant);
    }
    let mut network = Network::new(
        stream,
        config.max_payload_size,
        config.max_inflight_count,
        protocol,
    );

    let dynamic_filters = config.dynamic_filters;

    let connect_packet = mqtt_connect(config, &mut network, deadline).await?;

    let Packet::Connect(connect, ..) = &connect_packet else {
        unreachable!()
    };
    let assigned_client_id = connect
        .client_id
        .is_empty()
        .then(|| format!("rumqtt-{}", Uuid::new_v4().simple()));

    Ok(RemoteLink::new(
        router_tx,
        tenant_id,
        network,
        connect_packet,
        dynamic_filters,
        assigned_client_id,
        deadline,
    )
    .await?)
}

async fn remote<P: Protocol>(link: RemoteLink<P>) {
    match link.start().await {
        Ok(()) => info!("disconnected"),
        Err(remote::Error::Link(e)) => error!(error=?e, "router-drop"),
        Err(remote::Error::Network(network::Error::Io(err)) | remote::Error::Io(err))
            if err.kind() == io::ErrorKind::ConnectionAborted =>
        {
            info!(error=?err, "disconnected");
        }
        Err(e) => error!(error=?e, "disconnected"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::blocking::{bounded, retry_port_contention};
    use metrics_exporter_prometheus::PrometheusBuilder;
    use std::{
        io::{Read, Write},
        net::{SocketAddr, TcpListener as StdListener, TcpStream as StdStream},
    };

    fn settings(addr: SocketAddr) -> Config {
        config::Config::builder()
            .add_source(config::File::from_str(
                &format!(
                    r#"
id = 0
[router]
max_connections = 1
max_outgoing_packet_count = 16
max_segment_size = 1024
max_segment_count = 1
[v4.test]
name = "mqtt"
listen = "127.0.0.1:0"
next_connection_delay_ms = 0
[v4.test.connections]
connection_timeout_ms = 1000
max_payload_size = 1024
max_inflight_count = 16
[console]
listen = "127.0.0.1:0"
[prometheus]
listen = "{addr}"
interval = 1
"#
                ),
                config::FileFormat::Toml,
            ))
            .build()
            .unwrap()
            .try_deserialize()
            .unwrap()
    }

    #[cfg(feature = "websocket")]
    #[tokio::test(start_paused = true)]
    async fn expired_websocket_handshake_cannot_send_an_upgrade() {
        use std::task::{Context, Waker};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        const REQUEST: &[u8] = b"GET /mqtt HTTP/1.1\r\nHost: localhost\r\n\
            Upgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\n\
            Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Protocol: mqtt\r\n\r\n";

        for expired in [false, true] {
            let (stream, mut peer) = tokio::io::duplex(1024);
            let deadline = time::Instant::now() + Duration::from_secs(1);
            let mut setup = Box::pin(time::timeout_at(
                deadline,
                Transport::websocket(Box::new(stream), deadline),
            ));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(setup.as_mut().poll(&mut cx).is_pending());
            if expired {
                time::advance(Duration::from_secs(1)).await;
            }
            peer.write_all(REQUEST).await.unwrap();
            let result = setup.await.unwrap();
            if expired {
                assert!(matches!(
                    result,
                    Err(Error::Remote(remote::Error::Network(
                        network::Error::SetupTimeout
                    )))
                ));
            } else {
                assert!(result.is_ok());
            }
            drop(result);

            let mut response = Vec::new();
            time::timeout(Duration::from_secs(1), peer.read_to_end(&mut response))
                .await
                .unwrap()
                .unwrap();
            if expired {
                assert!(response.is_empty());
            } else {
                assert!(response.starts_with(b"HTTP/1.1 101 "));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn only_positive_accept_delays_advance_the_clock() {
        let start = time::Instant::now();
        for n in 1..=2 * ACCEPT_BATCH {
            pace_accepts(Duration::ZERO, n).await;
        }
        assert_eq!(start.elapsed(), Duration::ZERO);
        let delay = Duration::from_millis(10);
        pace_accepts(delay, ACCEPT_BATCH).await;
        assert!(start.elapsed() >= delay);
    }

    #[tokio::test]
    async fn stalled_authentication_is_bounded_and_does_not_block_an_established_client() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut config = settings(addr);
        let mut settings = config.v4.take().unwrap().remove("test").unwrap();
        let (started, mut pending) = tokio::sync::mpsc::unbounded_channel();
        settings.set_auth_handler(move |id, _, password| {
            let started = started.clone();
            async move {
                started.send(id.clone()).unwrap();
                if id == "s" {
                    std::future::pending::<()>().await;
                }
                password == "p"
            }
        });
        let router = Router::new(0, config.router).spawn();
        let mut server = Server::new(settings, router, V4);
        let worker = tokio::spawn(async move { server.serve(listener, LinkType::Remote).await });
        let login = |id, password| async move {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            let mut packet = *b"\x10\x13\x00\x04MQTT\x04\xc2\x00\x1e\x00\x01x\x00\x01u\x00\x01p";
            packet[14] = id;
            packet[20] = password;
            stream.write_all(&packet).await.unwrap();
            stream
        };

        time::timeout(Duration::from_secs(5), async {
            let mut live = login(b'a', b'p').await;
            assert_eq!(pending.recv().await.unwrap(), "a");
            assert_eq!(live.read_u32().await.unwrap(), 0x20020000);
            // A failed authentication for the same ID must leave the
            // existing registration intact.
            let mut denied = login(b'a', b'!').await;
            assert_eq!(pending.recv().await.unwrap(), "a");
            assert_eq!(denied.read(&mut [0]).await.unwrap(), 0);
            let mut slow = Vec::new();
            for _ in 0..MAX_PENDING_CONNECTIONS {
                slow.push(login(b's', b'p').await);
                assert_eq!(pending.recv().await.unwrap(), "s");
            }
            let _next = login(b'b', b'p').await;
            live.write_all(&[0xc0, 0]).await.unwrap();
            assert_eq!(live.read_u16().await.unwrap(), 0xd000);
            assert!(pending.try_recv().is_err());
            // A timeout frees an admission permit even while the router's
            // only registered slot is still in use.
            assert_eq!(pending.recv().await.unwrap(), "b");
            assert_eq!(slow[0].read(&mut [0]).await.unwrap(), 0);
            live.write_all(&[0xc0, 0]).await.unwrap();
            assert_eq!(live.read_u16().await.unwrap(), 0xd000);
        })
        .await
        .unwrap();
        worker.abort();
    }

    #[test]
    fn sibling_failure_releases_remote_slot_preserves_session_and_delivers_will() {
        bounded(|| {
            for version in [4, 5] {
                check_cancelled_listener(version);
            }
        });
    }

    fn check_cancelled_listener(version: u8) {
        use crate::{Notification, router::Ack};
        use std::time::Instant;
        let mut config = settings("127.0.0.1:0".parse().unwrap());
        config.router.max_connections = 2;
        let settings = config.v4.take().unwrap().remove("test").unwrap();
        let broker = Broker::try_new(config).unwrap();
        let (mut observer, mut rx) = broker.link("observer").unwrap();
        let deadline = || Instant::now() + Duration::from_secs(3);
        observer.subscribe("a/b").unwrap();
        assert!(matches!(
            rx.recv_deadline(deadline()).unwrap(),
            Some(Notification::DeviceAck(_))
        ));

        let socket = bind("test", settings.listen).unwrap();
        let addr = socket.local_addr().unwrap();
        let router = broker.router_tx.clone();
        let mut workers = Workers::new(broker.router_stopped.clone());
        workers
            .spawn("mqtt", move || {
                let socket = TcpListener::from_std(socket)?;
                Ok(async move {
                    if version == 4 {
                        Server::new(settings, router, V4)
                            .serve(socket, LinkType::Remote)
                            .await
                    } else {
                        Server::new(settings, router, V5)
                            .serve(socket, LinkType::Remote)
                            .await
                    }
                    .map_err(io::Error::other)
                })
            })
            .unwrap();
        let (fail, trigger) = tokio::sync::oneshot::channel();
        workers
            .spawn("sibling", move || {
                Ok(async move {
                    trigger.await.unwrap();
                    Err(io::Error::other("lost sibling"))
                })
            })
            .unwrap();
        workers.start().unwrap();

        let limit = Duration::from_secs(2);
        let mut client = StdStream::connect_timeout(&addr, limit).unwrap();
        client.set_read_timeout(Some(limit)).unwrap();
        client.set_write_timeout(Some(limit)).unwrap();
        // Persistent session and Will. For MQTT 5, delay the Will past the
        // listener's lifetime, capped by a one-second session expiry.
        let mut body = b"\x00\x04MQTT".to_vec();
        body.extend([version, 4, 0, 30]);
        if version == 5 {
            body.extend([5, 0x11, 0, 0, 0, 1]);
        }
        body.extend([0, 1, b'p']);
        if version == 5 {
            body.extend([5, 0x18, 0, 0, 0, 60]);
        }
        body.extend_from_slice(b"\x00\x03a/b\x00\x04gone");
        client.write_all(&[0x10, body.len() as u8]).unwrap();
        client.write_all(&body).unwrap();
        let mut header = [0; 2];
        client.read_exact(&mut header).unwrap();
        assert_eq!(header[0], 0x20);
        let mut ack = vec![0; header[1] as usize];
        client.read_exact(&mut ack).unwrap();
        assert_eq!(&ack[..2], &[0, 0]);

        fail.send(()).unwrap();
        assert_eq!(workers.wait().unwrap_err().to_string(), "lost sibling");
        // A different ID cannot take over the previous connection.
        let replacement = LinkBuilder::new("other", broker.router_tx.clone())
            .build_managed()
            .unwrap();
        drop(replacement);
        let Some(Notification::Forward(will)) = rx.recv_deadline(deadline()).unwrap() else {
            panic!("missing Will");
        };
        assert_eq!(will.publish.payload, "gone");
        if version == 4 {
            let (_, _, resumed) = LinkBuilder::new("p", broker.router_tx.clone())
                .clean_session(false)
                .build()
                .unwrap();
            let Notification::DeviceAck(Ack::ConnAck(_, ack, _)) = resumed else {
                panic!("expected CONNACK");
            };
            assert!(ack.session_present);
        }
        observer.publish("a/b", "still alive").unwrap();
        let Some(Notification::Forward(next)) = rx.recv_deadline(deadline()).unwrap() else {
            panic!("observer was disconnected");
        };
        assert_eq!(next.publish.payload, "still alive");
    }

    // Block the caller's runtime just as Broker::start does while waiting.
    fn scrape(addr: SocketAddr) -> String {
        let limit = Duration::from_secs(2);
        let mut socket = StdStream::connect_timeout(&addr, limit).unwrap();
        socket.set_read_timeout(Some(limit)).unwrap();
        socket.set_write_timeout(Some(limit)).unwrap();
        socket
            .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .unwrap();
        let mut response = String::new();
        socket.read_to_string(&mut response).unwrap();
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        response
    }

    #[test]
    fn embedded_exporters_are_independent_of_the_host_and_each_other() {
        bounded(check_embedded_exporters);
    }

    fn check_embedded_exporters() {
        let host = PrometheusBuilder::new().build_recorder();
        let host_handle = host.handle();
        metrics::set_global_recorder(host).unwrap();
        metrics::gauge!("host_only").set(42.0);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            retry_port_contention(|| check_exporter_pair(&host_handle));
        });
    }

    fn check_exporter_pair(
        host_handle: &metrics_exporter_prometheus::PrometheusHandle,
    ) -> io::Result<()> {
        let first = StdListener::bind("127.0.0.1:0").unwrap();
        let second = StdListener::bind("127.0.0.1:0").unwrap();
        let a = first.local_addr().unwrap();
        let b = second.local_addr().unwrap();
        let mut broker_a = Broker::try_new(settings(a)).unwrap();
        let broker_b = Broker::try_new(settings(b)).unwrap();
        // Failed initialization can be retried on the same broker.
        let error = broker_a.start().unwrap_err();
        assert!(
            error.to_string().contains(&format!(
                "cannot start Prometheus at {a}: failed to create HTTP listener"
            )),
            "{error}"
        );
        let start = |broker: &Broker| {
            broker.start_workers().map_err(|error| match error {
                Error::Io(error) => error,
                other => panic!("unexpected broker failure: {other}"),
            })
        };
        drop(first);
        let workers_a = start(&broker_a)?;
        drop(second);
        let workers_b = start(&broker_b)?;

        for addr in [a, b] {
            let initial = scrape(addr);
            assert!(!initial.contains("host_only"));
            assert!(initial.contains("metrics_router_total_publishes 0"));
        }
        let (mut tx, _rx) = broker_a.link("local").unwrap();
        tx.publish("example", "value").unwrap();
        broker_a.router_tx.send((0, Event::SendMeters)).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while !scrape(a).contains("metrics_router_total_publishes 1") {
            assert!(
                std::time::Instant::now() < deadline,
                "missing publish metric"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(scrape(b).contains("metrics_router_total_publishes 0"));
        assert!(!host_handle.render().contains("metrics_router"));
        assert!(host_handle.render().contains("host_only 42"));
        drop((workers_a, workers_b));
        let _first = StdListener::bind(a)?;
        let _second = StdListener::bind(b)?;
        Ok(())
    }
}
