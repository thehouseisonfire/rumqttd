mod listeners;
pub use listeners::start;
use std::{net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

#[derive(Clone, Copy)]
pub enum Version {
    V4 = 4,
    V5 = 5,
}

// Use independent wire fixtures. Large SUBSCRIBE batches need two length bytes.
pub async fn send(stream: &mut TcpStream, header: u8, body: &[u8]) {
    let mut frame = vec![header];
    let mut len = body.len();
    while len >= 128 {
        frame.push(len as u8 | 0x80);
        len >>= 7;
    }
    frame.push(len as u8);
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
