use rumqttd::{
    ConnectionSettings, LinkType, Router, RouterConfig, Server, ServerSettings,
    protocol::{v4::V4, v5::V5},
};
use std::{net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

#[derive(Clone, Copy)]
pub enum Version {
    V4 = 4,
    V5 = 5,
}

pub struct Listeners {
    pub v4: SocketAddr,
    pub v5: SocketAddr,
}

pub async fn start() -> Listeners {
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
    let mut server5 = Server::new(settings(addresses.v5), router, V5);
    tokio::spawn(async move { server4.serve(v4, LinkType::Remote).await.unwrap() });
    tokio::spawn(async move { server5.serve(v5, LinkType::Remote).await.unwrap() });
    addresses
}

// Use independent wire fixtures. Every packet in these cases fits a one-byte Remaining Length.
pub async fn send(stream: &mut TcpStream, header: u8, body: &[u8]) {
    assert!(body.len() < 128);
    let mut frame = vec![header, body.len() as u8];
    frame.extend_from_slice(body);
    stream.write_all(&frame).await.unwrap();
}

pub async fn read(stream: &mut TcpStream, header: u8) -> Vec<u8> {
    timeout(Duration::from_secs(3), async {
        assert_eq!(stream.read_u8().await.unwrap(), header);
        let len = stream.read_u8().await.unwrap();
        assert!(len < 128);
        let mut body = vec![0; usize::from(len)];
        stream.read_exact(&mut body).await.unwrap();
        body
    })
    .await
    .expect("timed out waiting for a broker packet")
}

pub async fn connect(
    addr: SocketAddr,
    version: Version,
    id: u8,
    clean: bool,
    present: bool,
) -> TcpStream {
    connect_with_options(addr, version, id, clean, present, None).await
}

pub async fn connect_with_options(
    addr: SocketAddr,
    version: Version,
    id: u8,
    clean: bool,
    present: bool,
    will: Option<&[u8]>,
) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let mut body = b"\x00\x04MQTT".to_vec();
    let flags = (u8::from(clean) << 1) | (u8::from(will.is_some()) << 2);
    body.extend([version as u8, flags, 0, 30]);
    if matches!(version, Version::V5) {
        body.push(0); // Empty CONNECT properties
    }
    body.extend([0, 1, id]);
    if let Some(payload) = will {
        if matches!(version, Version::V5) {
            body.push(0); // Empty Will properties
        }
        body.extend_from_slice(b"\x00\x03a/b");
        body.extend(u16::try_from(payload.len()).unwrap().to_be_bytes());
        body.extend_from_slice(payload);
    }
    send(&mut stream, 0x10, &body).await;
    let ack = read(&mut stream, 0x20).await;
    assert_eq!(&ack[..2], &[u8::from(present), 0]);
    stream
}

pub async fn subscribe(stream: &mut TcpStream, version: Version) {
    let mut body = vec![0x12, 0x34];
    if matches!(version, Version::V5) {
        body.push(0);
    }
    body.extend_from_slice(b"\x00\x03a/+\x00");
    send(stream, 0x82, &body).await;
    let ack = read(stream, 0x90).await;
    match version {
        Version::V4 => assert_eq!(ack, [0x12, 0x34, 0]),
        Version::V5 => assert_eq!(ack, [0x12, 0x34, 0, 0]),
    }
}

pub async fn expect_closed(stream: &mut TcpStream) {
    let mut byte = [0];
    let result = timeout(Duration::from_secs(3), stream.read(&mut byte))
        .await
        .unwrap();
    match result {
        Ok(0) => {}
        Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => {}
        other => panic!("expected connection close, got {other:?}"),
    }
}
