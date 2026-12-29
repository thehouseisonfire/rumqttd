mod support;

use support::{
    Version::{V4, V5},
    *,
};
use tokio::net::TcpStream;

#[tokio::test]
async fn clean_connect_subscribe_and_ping() {
    let listeners = start().await;
    for (version, addr) in [(V4, listeners.v4), (V5, listeners.v5)] {
        let mut stream = connect(addr, version, version as u8 + b'0', true, false).await;
        subscribe(&mut stream, version).await;
        send(&mut stream, 0xc0, &[]).await;
        assert!(read(&mut stream, 0xd0).await.is_empty());
        send(&mut stream, 0xe0, &[]).await;
        expect_closed(&mut stream).await;
    }
}

#[tokio::test]
async fn qos_one_publish_reaches_other_protocol_at_granted_qos() {
    let listeners = start().await;
    let mut v4 = connect(listeners.v4, V4, b'a', true, false).await;
    let mut v5 = connect(listeners.v5, V5, b'b', true, false).await;
    subscribe(&mut v5, V5).await;
    send(&mut v4, 0x32, b"\x00\x03a/b\x00\x01one").await;
    assert_eq!(read(&mut v4, 0x40).await, [0, 1]);
    assert_eq!(read(&mut v5, 0x30).await, b"\x00\x03a/b\x00one");

    subscribe(&mut v4, V4).await;
    send(&mut v5, 0x32, b"\x00\x03a/b\x00\x02\x00two").await;
    assert_eq!(read(&mut v5, 0x40).await, [0, 2]);
    assert_eq!(read(&mut v4, 0x30).await, b"\x00\x03a/btwo");
}

#[tokio::test]
async fn batched_disconnect_delivers_final_publish_and_discards_will() {
    use std::time::Duration;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        time::timeout,
    };

    let listeners = start().await;
    for (source, addr, target, peer) in [
        (V4, listeners.v4, V5, listeners.v5),
        (V5, listeners.v5, V4, listeners.v4),
    ] {
        let mut subscriber = connect(peer, target, b's', true, false).await;
        subscribe(&mut subscriber, target).await;
        let mut publisher =
            connect_with_options(addr, source, b'p', true, false, Some(b"clean")).await;

        // Send a QoS 0 PUBLISH and a normal DISCONNECT in a single write.
        let batch: &[u8] = match source {
            V4 => b"\x30\x09\x00\x03a/bdone\xe0\x00",
            V5 => b"\x30\x0a\x00\x03a/b\x00done\xe0\x00",
        };
        publisher.write_all(batch).await.unwrap();
        expect_closed(&mut publisher).await;
        let (done, will): (&[u8], &[u8]) = match target {
            V4 => (b"\x00\x03a/bdone", b"\x00\x03a/blost"),
            V5 => (b"\x00\x03a/b\x00done", b"\x00\x03a/b\x00lost"),
        };
        assert_eq!(read(&mut subscriber, 0x30).await, done);
        assert!(
            timeout(Duration::from_millis(200), subscriber.read_u8())
                .await
                .is_err(),
            "unexpected data or connection close after normal DISCONNECT"
        );

        // A late Will from the clean disconnect must not satisfy this control.
        let abrupt = connect_with_options(addr, source, b'x', true, false, Some(b"lost")).await;
        drop(abrupt);
        assert_eq!(read(&mut subscriber, 0x30).await, will);
    }
}

#[tokio::test]
async fn invalid_topic_alias_gets_a_reason_before_close() {
    use tokio::io::AsyncWriteExt;

    let addr = start().await.v5;
    for trailing_disconnect in [true, false] {
        let mut client = connect(addr, V5, b'a', true, false).await;
        // QoS 0 PUBLISH on a/b with Topic Alias 0, which is reserved.
        let mut batch = b"\x30\x09\x00\x03a/b\x03\x23\x00\x00".to_vec();
        if trailing_disconnect {
            batch.extend_from_slice(&[0xe0, 0]);
        }
        client.write_all(&batch).await.unwrap();
        assert_eq!(read(&mut client, 0xe0).await, [0x94]);
        expect_closed(&mut client).await;
    }
}

#[tokio::test]
async fn retained_publish_survives_end_of_clean_v4_session() {
    let addr = start().await.v4;
    let mut publisher = connect(addr, V4, b'p', true, false).await;
    send(&mut publisher, 0x33, b"\x00\x03a/b\x00\x01saved").await;
    assert_eq!(read(&mut publisher, 0x40).await, [0, 1]);
    send(&mut publisher, 0xe0, &[]).await;
    expect_closed(&mut publisher).await;

    let mut subscriber = connect(addr, V4, b's', true, false).await;
    subscribe(&mut subscriber, V4).await;
    assert_eq!(read(&mut subscriber, 0x31).await, b"\x00\x03a/bsaved");
}

#[tokio::test]
async fn rejects_ping_before_connect() {
    let listeners = start().await;
    for addr in [listeners.v4, listeners.v5] {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        send(&mut stream, 0xc0, &[]).await;
        expect_closed(&mut stream).await;
    }
}

#[tokio::test]
async fn persistent_v4_session_resumes_and_clean_connect_resets_it() {
    let addr = start().await.v4;
    let mut stream = connect(addr, V4, b'p', false, false).await;
    subscribe(&mut stream, V4).await;
    send(&mut stream, 0xe0, &[]).await;
    expect_closed(&mut stream).await;
    let mut resumed = connect(addr, V4, b'p', false, true).await;
    send(&mut resumed, 0x30, b"\x00\x03a/bresumed").await;
    assert_eq!(read(&mut resumed, 0x30).await, b"\x00\x03a/bresumed");
    send(&mut resumed, 0xe0, &[]).await;
    expect_closed(&mut resumed).await;
    let mut clean = connect(addr, V4, b'p', true, false).await;
    send(&mut clean, 0xe0, &[]).await;
    expect_closed(&mut clean).await;

    // A clean CONNECT always reports Session Present = 0. Only a persistent
    // reconnect with the same client ID can reveal a surviving session.
    let _fresh = connect(addr, V4, b'p', false, false).await;
}

#[cfg(not(feature = "allow-duplicate-clientid"))]
#[tokio::test]
async fn same_client_id_replaces_previous_connection() {
    let addr = start().await.v4;
    let mut old = connect(addr, V4, b'x', true, false).await;
    let mut new = connect(addr, V4, b'x', true, false).await;
    expect_closed(&mut old).await;
    send(&mut new, 0xc0, &[]).await;
    assert!(read(&mut new, 0xd0).await.is_empty());
}

#[tokio::test]
async fn truncated_connect_is_isolated_to_one_connection() {
    use tokio::io::AsyncWriteExt;
    let listeners = start().await;
    for (version, addr) in [(V4, listeners.v4), (V5, listeners.v5)] {
        let mut bad = TcpStream::connect(addr).await.unwrap();
        bad.write_all(&[0x10, 12, 0, 4, b'M']).await.unwrap();
        bad.shutdown().await.unwrap();
        expect_closed(&mut bad).await;
        let _healthy = connect(addr, version, version as u8 + b'0', true, false).await;
    }
}

#[tokio::test]
#[ignore = "requires the mosquitto_pub and mosquitto_sub executables"]
async fn mosquitto_retained_roundtrip() {
    use std::time::Duration;
    use tokio::{process::Command, time::timeout};

    let listeners = start().await;
    for (version, addr) in [("mqttv311", listeners.v4), ("mqttv5", listeners.v5)] {
        let port = addr.port().to_string();
        let args = [
            "-h",
            "127.0.0.1",
            "-p",
            &port,
            "-V",
            version,
            "-q",
            "1",
            "-t",
            version,
        ];
        for (program, options) in [
            ("mosquitto_pub", ["-r", "-m", "retained"]),
            ("mosquitto_sub", ["-C", "1", "-N"]),
        ] {
            let output = timeout(
                Duration::from_secs(5),
                Command::new(program)
                    .args(args)
                    .args(options)
                    .kill_on_drop(true)
                    .output(),
            )
            .await
            .expect("Mosquitto command timed out")
            .unwrap();
            assert!(output.status.success(), "{output:?}");
            if program == "mosquitto_sub" {
                assert_eq!(output.stdout, b"retained");
            }
        }
    }
}
