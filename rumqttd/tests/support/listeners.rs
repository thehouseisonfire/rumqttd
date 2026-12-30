use rumqttd::{
    ConnectionSettings, LinkType, Router, RouterConfig, Server, ServerSettings, TlsConfig,
    protocol::{v4::V4, v5::V5},
};
use std::net::SocketAddr;
use tokio::net::TcpListener;

pub struct Listeners {
    pub v4: SocketAddr,
    pub v5: SocketAddr,
}

pub async fn start() -> Listeners {
    start_with(LinkType::Remote, None).await
}

pub async fn start_with(v4_link: LinkType, tls: Option<TlsConfig>) -> Listeners {
    let router = Router::new(
        0,
        RouterConfig {
            max_connections: 16,
            max_outgoing_packet_count: 16,
            max_segment_size: 4096,
            max_segment_count: 4,
            ..Default::default()
        },
    )
    .spawn();

    let v4 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let v5 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addresses = Listeners {
        v4: v4.local_addr().unwrap(),
        v5: v5.local_addr().unwrap(),
    };
    let settings = |listen: SocketAddr| ServerSettings {
        name: listen.to_string(),
        listen,
        tls: None,
        next_connection_delay_ms: 0,
        connections: ConnectionSettings {
            connection_timeout_ms: 3000,
            max_payload_size: 1024,
            max_inflight_count: 16,
            dynamic_filters: true,
            auth: None,
            external_auth: None,
        },
    };
    let mut server4 = Server::new(settings(addresses.v4), router.clone(), V4);
    let mut server5 = Server::new(
        ServerSettings {
            tls,
            ..settings(addresses.v5)
        },
        router,
        V5,
    );
    tokio::spawn(async move { server4.serve(v4, v4_link).await.unwrap() });
    tokio::spawn(async move { server5.serve(v5, LinkType::Remote).await.unwrap() });
    addresses
}
