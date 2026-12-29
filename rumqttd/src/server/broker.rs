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
                validate_listener(settings)?;
                let listener = bind(&settings.name, settings.listen)?;
                listeners.push((listener, settings, kind));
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

        for (listener, settings, kind) in listeners {
            let router_tx = self.router_tx.clone();
            let server = settings.clone();
            workers.spawn(&settings.name, move || {
                let listener = TcpListener::from_std(listener)?;
                let addr = listener.local_addr()?;
                Ok(async move {
                    match kind {
                        ListenerKind::V4 => {
                            Server::new(server, router_tx, V4)
                                .serve_inner(listener, addr, LinkType::Remote)
                                .await
                        }
                        ListenerKind::V5 => {
                            Server::new(server, router_tx, V5)
                                .serve_inner(listener, addr, LinkType::Remote)
                                .await
                        }
                        #[cfg(feature = "websocket")]
                        ListenerKind::Websocket => {
                            Server::new(server, router_tx, V4)
                                .serve_inner(listener, addr, LinkType::Websocket)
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

fn validate_listener(settings: &ServerSettings) -> Result<(), Error> {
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
    if let Some(_tls) = &settings.tls {
        #[cfg(any(feature = "use-rustls", feature = "use-native-tls"))]
        TLSAcceptor::new(_tls)?;
        #[cfg(not(any(feature = "use-rustls", feature = "use-native-tls")))]
        return Err(Error::Config(format!(
            "{}: TLS support is disabled",
            settings.name
        )));
    }
    Ok(())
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

    // Depending on TLS or not create a new Network
    async fn tls_accept(&self, stream: TcpStream) -> Result<(Box<dyn N>, Option<String>), Error> {
        #[cfg(any(feature = "use-rustls", feature = "use-native-tls"))]
        match &self.config.tls {
            Some(c) => {
                let (tenant_id, network) = TLSAcceptor::new(c)?.accept(stream).await?;
                Ok((network, tenant_id))
            }
            None => Ok((Box::new(stream), None)),
        }
        #[cfg(not(any(feature = "use-rustls", feature = "use-native-tls")))]
        Ok((Box::new(stream), None))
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
        validate_listener(&self.config)?;
        let addr = listener.local_addr()?;
        Ok(self.serve_inner(listener, addr, link_type).await?)
    }

    async fn serve_inner(
        &mut self,
        listener: TcpListener,
        addr: std::net::SocketAddr,
        link_type: LinkType,
    ) -> io::Result<()> {
        let delay = Duration::from_millis(self.config.next_connection_delay_ms);
        let mut count: usize = 0;

        let config = Arc::new(self.config.connections.clone());
        info!(
            config = self.config.name,
            listen_addr = %addr,
            "Listening for remote connections",
        );
        loop {
            // Await new network connection.
            let (stream, addr) = match listener.accept().await {
                Ok((s, r)) => (s, r),
                Err(e) => {
                    error!(error=?e, "Unable to accept socket.");
                    continue;
                }
            };

            let (network, tenant_id) = match self.tls_accept(stream).await {
                Ok(o) => o,
                Err(e) => {
                    error!(error=?e, "Tls accept error");
                    continue;
                }
            };

            info!(
                name=?self.config.name, ?addr, count, tenant=?tenant_id, "accept"
            );

            let config = config.clone();
            let router_tx = self.router_tx.clone();
            count += 1;

            let protocol = self.protocol.clone();
            match link_type {
                #[cfg(feature = "websocket")]
                LinkType::Websocket => {
                    let stream = match accept_hdr_async(network, WSCallback).await {
                        Ok(s) => Box::new(WsStream::new(s)),
                        Err(e) => {
                            error!(error=?e, "Websocket failed handshake");
                            continue;
                        }
                    };
                    task::spawn(
                        remote(config, tenant_id.clone(), router_tx, stream, protocol).instrument(
                            tracing::info_span!(
                                "websocket_link",
                                client_id = field::Empty,
                                connection_id = field::Empty
                            ),
                        ),
                    )
                }
                LinkType::Remote => task::spawn(
                    remote(config, tenant_id.clone(), router_tx, network, protocol).instrument(
                        tracing::error_span!(
                            "remote_link",
                            ?tenant_id,
                            client_id = field::Empty,
                            connection_id = field::Empty,
                        ),
                    ),
                ),
            };

            time::sleep(delay).await;
        }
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

/// A new network connection should wait for a mqtt connect packet. This should be handled
/// asynchronously to avoid blocking other new connections while this connection is
/// waiting for mqtt connect packet. Also this honours connection wait time as per config to prevent
/// denial of service attacks (rogue clients which only establish network connections without
/// sending a mqtt connection packet to make the server reach its concurrent connection limit).
async fn remote<P: Protocol>(
    config: Arc<ConnectionSettings>,
    tenant_id: Option<String>,
    router_tx: Sender<(ConnectionId, Event)>,
    stream: Box<dyn N>,
    protocol: P,
) {
    let mut network = Network::new(
        stream,
        config.max_payload_size,
        config.max_inflight_count,
        protocol,
    );

    let dynamic_filters = config.dynamic_filters;

    let connect_packet = match mqtt_connect(config, &mut network).await {
        Ok(p) => p,
        Err(e) => {
            error!(error=?e, "Error while handling MQTT connect packet");
            return;
        }
    };

    let Packet::Connect(connect, ..) = &connect_packet else {
        unreachable!()
    };
    let assigned_client_id = connect
        .client_id
        .is_empty()
        .then(|| format!("rumqtt-{}", Uuid::new_v4().simple()));

    let mut link = match RemoteLink::new(
        router_tx,
        tenant_id,
        network,
        connect_packet,
        dynamic_filters,
        assigned_client_id,
    )
    .await
    {
        Ok(l) => l,
        Err(e) => {
            error!(error=?e, "Remote link error");
            return;
        }
    };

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
