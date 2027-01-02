mod support;

use std::net::SocketAddr;
use support::{
    Version::{V4, V5},
    *,
};
use tokio::{io::AsyncWriteExt, net::TcpStream};

async fn persistent(addr: SocketAddr, version: Version, id: u8, expiry: u32) -> TcpStream {
    if matches!(version, V4) {
        return connect(addr, V4, id, false, false).await;
    }
    let mut stream = TcpStream::connect(addr).await.unwrap();
    // Clean Start with a nonzero Session Expiry Interval.
    let mut body = b"\x00\x04MQTT\x05\x02\x00\x1e\x05\x11".to_vec();
    body.extend(expiry.to_be_bytes());
    body.extend([0, 1, id]);
    send(&mut stream, 0x10, &body).await;
    assert_eq!(&read(&mut stream, 0x20).await[..2], [0, 0]);
    stream
}

async fn disconnect(stream: &mut TcpStream) {
    send(stream, 0xe0, &[]).await;
    expect_closed(stream).await;
}

async fn subscribe_filter(
    stream: &mut TcpStream,
    version: Version,
    filter: &str,
    options: u8,
    identifier: Option<u8>,
) {
    let mut body = vec![0, 1];
    if matches!(version, V5) {
        match identifier {
            Some(id) => body.extend([2, 0x0b, id]),
            None => body.push(0),
        }
    }
    body.extend((filter.len() as u16).to_be_bytes());
    body.extend(filter.as_bytes());
    body.push(options);
    let qos = options & 3;
    send(stream, 0x82, &body).await;
    let ack = read(stream, 0x90).await;
    match version {
        V4 => assert_eq!(ack, [0, 1, qos]),
        V5 => assert_eq!(ack, [0, 1, 0, qos]),
    }
}

async fn unsubscribe(stream: &mut TcpStream, version: Version, filter: &str) {
    let mut body = vec![0, 2];
    if matches!(version, V5) {
        body.push(0);
    }
    body.extend((filter.len() as u16).to_be_bytes());
    body.extend(filter.as_bytes());
    send(stream, 0xa2, &body).await;
    let ack = read(stream, 0xb0).await;
    match version {
        V4 => assert_eq!(ack, [0, 2]),
        V5 => assert_eq!(ack, [0, 2, 0, 0]),
    }
}

async fn publish(stream: &mut TcpStream, topic: &[u8; 3], value: u8) {
    let mut body = vec![0, 3];
    body.extend(topic);
    body.extend([0, 7, value]);
    send(stream, 0x32, &body).await;
    assert_eq!(read(stream, 0x40).await, [0, 7]);
}

#[tokio::test]
async fn replacing_a_subscription_changes_qos_and_clears_the_old_identifier() {
    let listeners = start().await;
    let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
    for (version, addr) in [(V4, listeners.v4), (V5, listeners.v5)] {
        for filter in ["a/+", "$share/g/a/+"] {
            let mut subscriber = connect(addr, version, b's', true, false).await;
            subscribe_filter(&mut subscriber, version, filter, 0, Some(77)).await;
            publish(&mut publisher, b"a/b", 1).await;
            let first = read(&mut subscriber, 0x30).await;
            match version {
                V4 => assert_eq!(first, b"\x00\x03a/b\x01"),
                V5 => assert_eq!(first, b"\x00\x03a/b\x02\x0b\x4d\x01"),
            }

            subscribe_filter(&mut subscriber, version, filter, 1, None).await;
            publish(&mut publisher, b"a/b", 2).await;
            let second = read(&mut subscriber, 0x32).await;
            match version {
                V4 => assert_eq!(&second[7..], [2]),
                V5 => assert_eq!(&second[7..], [0, 2]),
            }
            send(&mut subscriber, 0x40, &second[5..7]).await;

            subscribe_filter(&mut subscriber, version, filter, 0, None).await;
            publish(&mut publisher, b"a/b", 3).await;
            assert_eq!(read(&mut subscriber, 0x30).await.last(), Some(&3));
            ping(&mut subscriber).await;
            disconnect(&mut subscriber).await;
        }
    }
}

#[tokio::test]
async fn reverse_replacements_keep_parked_ordinary_and_shared_filters_independent() {
    for version in [V4, V5] {
        let listeners = start().await;
        let addr = match version {
            V4 => listeners.v4,
            V5 => listeners.v5,
        };
        let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
        let mut clients = Vec::new();
        // Each group parks only its selected member on the log. Use distinct
        // groups to keep 36 requests on that log and exercise its index.
        for id in b'A'..=b'L' {
            let mut client = persistent(addr, version, id, 60).await;
            subscribe_filter(&mut client, version, "a/+", 0, None).await;
            for group in ["g", "h"] {
                let path = format!("$share/{group}{id}/a/+");
                subscribe_filter(&mut client, version, &path, 0, None).await;
            }
            clients.push((id, client));
        }
        let options = match version {
            V4 => 1,
            V5 => 0x21, // QoS 1, Retain Handling 2
        };
        for (id, client) in clients.iter_mut().rev() {
            subscribe_filter(client, version, "a/+", options, Some(*id)).await;
        }

        // Resume one member in a different slot while the log is still idle.
        let (id, client) = &mut clients[0];
        disconnect(client).await;
        let mut other = connect(addr, version, b'o', true, false).await;
        *client = connect(addr, version, *id, false, true).await;
        for (id, client) in &mut clients {
            for group in ["g", "h"] {
                unsubscribe(client, version, &format!("$share/{group}{id}/a/+")).await;
            }
        }
        publish(&mut publisher, b"a/b", b'x').await;
        for (id, mut client) in clients {
            let body = read(&mut client, 0x32).await;
            match version {
                V4 => assert_eq!(&body[7..], [b'x']),
                V5 => assert_eq!(&body[7..], [2, 0x0b, id, b'x']),
            }
            send(&mut client, 0x40, &body[5..7]).await;
            ping(&mut client).await;
        }
        ping(&mut other).await;
    }
}

#[tokio::test]
async fn retain_handling_controls_initial_and_replacement_delivery() {
    let listeners = start().await;
    let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
    send(&mut publisher, 0x33, b"\x00\x03a/b\x00\x01saved").await;
    assert_eq!(read(&mut publisher, 0x40).await, [0, 1]);

    for (version, addr, options, first, repeat) in [
        (V4, listeners.v4, 0, true, true),
        (V5, listeners.v5, 0, true, true),
        (V5, listeners.v5, 0x10, true, false),
        (V5, listeners.v5, 0x20, false, false),
    ] {
        let mut subscriber = connect(addr, version, b's', true, false).await;
        for replay in [first, repeat] {
            subscribe_filter(&mut subscriber, version, "a/+", options, None).await;
            if replay {
                assert!(read(&mut subscriber, 0x31).await.ends_with(b"saved"));
            }
            ping(&mut subscriber).await;
        }
        disconnect(&mut subscriber).await;
    }

    // A shared subscription uses the same log but never replays retained data.
    let mut shared = connect(listeners.v5, V5, b'g', true, false).await;
    for _ in 0..2 {
        subscribe_filter(&mut shared, V5, "$share/g/a/+", 0, None).await;
        ping(&mut shared).await;
    }
}

async fn retain(publisher: &mut TcpStream, topic: u8) {
    send(publisher, 0x33, &[0, 3, b'a', b'/', topic, 0, 1, topic]).await;
    assert_eq!(read(publisher, 0x40).await, [0, 1]);
}

#[tokio::test]
async fn reverse_replacements_preserve_scheduled_order_and_apply_the_last_qos() {
    const TOPICS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmn";
    let listeners = start().await;
    let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
    let retained = [TOPICS[0], TOPICS[TOPICS.len() - 1]];
    for topic in retained {
        retain(&mut publisher, topic).await;
    }

    for (version, addr) in [(V4, listeners.v4), (V5, listeners.v5)] {
        let mut subscriber = connect(addr, version, b's', true, false).await;
        // One SUBSCRIBE keeps all 40 requests scheduled until the replacements
        // have been processed. Only the first and last filters match retained data.
        let mut body = vec![0, 1];
        if matches!(version, V5) {
            body.push(0);
        }
        let mut ack = body.clone();
        for &topic in TOPICS {
            body.extend([0, 3, b'a', b'/', topic, 0]);
            ack.push(0);
        }
        let options = match version {
            V4 => 1,
            V5 => 0x21, // QoS 1, no additional retained replay
        };
        for &topic in TOPICS.iter().rev() {
            body.extend([0, 3, b'a', b'/', topic, options]);
            ack.push(1);
        }
        send(&mut subscriber, 0x82, &body).await;
        assert_eq!(read(&mut subscriber, 0x90).await, ack);
        for topic in retained {
            assert_eq!(read(&mut subscriber, 0x31).await.last(), Some(&topic));
            if matches!(version, V4) {
                let replay = read(&mut subscriber, 0x33).await;
                assert_eq!(replay.last(), Some(&topic));
                send(&mut subscriber, 0x40, &replay[5..7]).await;
            }
        }
        publish(&mut publisher, b"a/M", 7).await;
        let live = read(&mut subscriber, 0x32).await;
        assert_eq!(live.last(), Some(&7));
        send(&mut subscriber, 0x40, &live[5..7]).await;
        ping(&mut subscriber).await;
        disconnect(&mut subscriber).await;
    }
}

#[tokio::test]
async fn duplicate_filters_replay_at_the_qos_granted_to_each_entry() {
    let listeners = start().await;
    let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
    retain(&mut publisher, b'b').await;
    retain(&mut publisher, b'c').await;
    // Only a/b has a match among the requested filters. The missing a/d
    // still gets a SUBACK entry and the unrelated a/c must never replay.
    let mut v4 = connect(listeners.v4, V4, b'4', true, false).await;
    send(
        &mut v4,
        0x82,
        b"\x00\x01\x00\x03a/b\x00\x00\x03a/b\x01\x00\x03a/d\x00",
    )
    .await;
    assert_eq!(read(&mut v4, 0x90).await, [0, 1, 0, 1, 0]);
    assert_eq!(read(&mut v4, 0x31).await, b"\x00\x03a/bb");
    let second = read(&mut v4, 0x33).await;
    assert_eq!(second.last(), Some(&b'b'));
    send(&mut v4, 0x40, &second[5..7]).await;
    ping(&mut v4).await;

    // MQTT 5 requests replay only for the first (QoS 0) entry.
    let mut v5 = connect(listeners.v5, V5, b'5', true, false).await;
    send(
        &mut v5,
        0x82,
        b"\x00\x01\x00\x00\x03a/b\x00\x00\x03a/b\x21\x00\x03a/d\x00",
    )
    .await;
    assert_eq!(read(&mut v5, 0x90).await, [0, 1, 0, 0, 1, 0]);
    assert_eq!(read(&mut v5, 0x31).await, b"\x00\x03a/b\x00b");
    ping(&mut v5).await;
    publish(&mut publisher, b"a/b", 3).await;
    assert_eq!(read(&mut v5, 0x32).await.last(), Some(&3));
}

#[tokio::test]
async fn wildcard_replays_resolve_each_alias_to_its_concrete_topic() {
    let listeners = start().await;
    let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
    for topic in *b"bc" {
        retain(&mut publisher, topic).await;
    }
    let mut subscriber = TcpStream::connect(listeners.v5).await.unwrap();
    // Session expiry 60 seconds and Topic Alias Maximum 2.
    send(
        &mut subscriber,
        0x10,
        b"\x00\x04MQTT\x05\x02\x00\x1e\x08\x11\x00\x00\x00\x3c\x22\x00\x02\x00\x01s",
    )
    .await;
    assert_eq!(&read(&mut subscriber, 0x20).await[..2], [0, 0]);
    let mut aliases = [None; 2];
    for first in [true, false] {
        subscribe_filter(&mut subscriber, V5, "a/+", 0, None).await;
        for _ in 0..2 {
            let body = read(&mut subscriber, 0x31).await;
            let len = u16::from_be_bytes([body[0], body[1]]) as usize;
            let props = &body[2 + len..];
            assert_eq!(&props[..3], [3, 0x23, 0]);
            let slot = &mut aliases[usize::from(props[3] - 1)];
            if first {
                assert_eq!(len, 3);
                assert_eq!(&body[2..4], b"a/");
                assert!(slot.replace(body[4]).is_none());
            } else {
                assert_eq!(len, 0);
            }
            assert_eq!(*slot, Some(props[4]));
        }
    }
    // With the table full a new topic must still carry its name.
    publish(&mut publisher, b"a/d", b'd').await;
    assert_eq!(read(&mut subscriber, 0x30).await, b"\x00\x03a/d\x00d");

    // The wire copy uses the alias. A resumed connection has no such binding.
    subscribe_filter(&mut subscriber, V5, "a/+", 0x21, None).await;
    publish(&mut publisher, b"a/b", 7).await;
    let aliased = read(&mut subscriber, 0x32).await;
    assert_eq!(&aliased[..2], [0, 0]);
    assert_eq!(aliases[usize::from(aliased[7] - 1)], Some(b'b'));
    disconnect(&mut subscriber).await;
    let mut resumed = connect(listeners.v5, V5, b's', false, true).await;
    let replay = read(&mut resumed, 0x3a).await;
    assert_eq!(&replay[..5], b"\x00\x03a/b");
    assert_eq!(&replay[5..7], &aliased[2..4]);
    assert_eq!(&replay[7..], [0, 7]);
    send(&mut resumed, 0x40, &replay[5..7]).await;
}

#[tokio::test]
async fn retained_retransmission_keeps_packet_id_and_uses_replacement_identifier() {
    let listeners = start().await;
    let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
    retain(&mut publisher, b'b').await;
    let mut subscriber = limited(listeners.v5, 1, false).await;
    subscribe_filter(&mut subscriber, V5, "a/+", 1, Some(17)).await;
    let first = read(&mut subscriber, 0x33).await;
    assert_eq!(&first[7..], [2, 0x0b, 17, b'b']);
    subscribe_filter(&mut subscriber, V5, "a/+", 0, Some(42)).await;
    assert_eq!(&read(&mut subscriber, 0x31).await[5..], [2, 0x0b, 42, b'b']);
    disconnect(&mut subscriber).await;
    let mut resumed = limited(listeners.v5, 1, true).await;
    let replay = read(&mut resumed, 0x3b).await;
    assert_eq!(&replay[..7], &first[..7]);
    assert_eq!(&replay[7..], [2, 0x0b, 42, b'b']);
    send(&mut resumed, 0x40, &first[5..7]).await;
    ping(&mut resumed).await;
}

#[tokio::test]
async fn replacement_updates_only_the_matching_subscription_on_replay() {
    let listeners = start().await;
    let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
    let mut subscriber = limited(listeners.v5, 2, false).await;
    // The filters overlap and intentionally share an identifier.
    for filter in ["a/+", "a/b"] {
        subscribe_filter(&mut subscriber, V5, filter, 1, Some(17)).await;
    }
    publish(&mut publisher, b"a/b", 1).await;
    let first = read(&mut subscriber, 0x32).await;
    let second = read(&mut subscriber, 0x32).await;
    subscribe_filter(&mut subscriber, V5, "a/+", 1, None).await;
    disconnect(&mut subscriber).await;

    let mut resumed = limited(listeners.v5, 2, true).await;
    let mut properties = Vec::new();
    for original in [first, second] {
        let replay = read(&mut resumed, 0x3a).await;
        assert_eq!(&replay[..7], &original[..7]);
        properties.push(replay[7..].to_vec());
        send(&mut resumed, 0x40, &replay[5..7]).await;
    }
    properties.sort();
    assert_eq!(properties, [vec![0, 1], vec![2, 0x0b, 17, 1]]);
    ping(&mut resumed).await;
}

#[tokio::test]
async fn pending_replay_keeps_its_qos_and_waits_for_quota_after_downgrade() {
    let listeners = start().await;
    let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
    for topic in *b"bc" {
        retain(&mut publisher, topic).await;
    }
    let mut subscriber = limited(listeners.v5, 1, false).await;
    subscribe_filter(&mut subscriber, V5, "a/+", 1, None).await;
    let first = read(&mut subscriber, 0x33).await;
    // No new snapshot, and the second original match still requires a slot.
    subscribe_filter(&mut subscriber, V5, "a/+", 0x20, None).await;
    ping(&mut subscriber).await;
    send(&mut subscriber, 0x40, &first[5..7]).await;
    let second = read(&mut subscriber, 0x33).await;
    assert_ne!(first.last(), second.last());
    publish(&mut publisher, b"a/d", 3).await;
    assert_eq!(read(&mut subscriber, 0x30).await, b"\x00\x03a/d\x00\x03");
    send(&mut subscriber, 0x40, &second[5..7]).await;
    ping(&mut subscriber).await;
}

#[tokio::test]
async fn replay_limit_rejects_only_the_excess_filter_and_survives_resumption() {
    let listeners = start().await;
    let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
    // 128 distinct topics per wildcard snapshot.
    for n in 0..128 {
        let mut body = b"\x00\x05".to_vec();
        body.extend(format!("a/{n:03}").as_bytes());
        body.extend([0, 1, 1]);
        send(&mut publisher, 0x33, &body).await;
        assert_eq!(read(&mut publisher, 0x40).await, [0, 1]);
    }
    for (version, addr) in [(V4, listeners.v4), (V5, listeners.v5)] {
        let mut subscriber = match version {
            V4 => connect(addr, V4, b'4', true, false).await,
            V5 => limited(addr, 1, false).await,
        };
        subscribe_filter(&mut subscriber, version, "a/+", 1, Some(17)).await;
        let first = read(&mut subscriber, 0x33).await;
        if matches!(version, V4) {
            for _ in 1..100 {
                read(&mut subscriber, 0x33).await;
            }
        }
        for _ in 1..32 {
            subscribe_filter(&mut subscriber, version, "a/+", 1, Some(17)).await;
        }
        if matches!(version, V5) {
            disconnect(&mut subscriber).await;
            subscriber = limited(addr, 1, true).await;
            assert_eq!(read(&mut subscriber, 0x3b).await, first);
        }
        let mut body = vec![0, 2];
        if matches!(version, V5) {
            body.extend([2, 0x0b, 42]);
        }
        body.extend(b"\x00\x03a/+\x00\x00\x01z\x00");
        send(&mut subscriber, 0x82, &body).await;
        let ack = read(&mut subscriber, 0x90).await;
        match version {
            V4 => assert_eq!(ack, [0, 2, 0x80, 0]),
            V5 => assert_eq!(ack, [0, 2, 0, 0x97, 0]),
        }
        ping(&mut subscriber).await;
        send(&mut subscriber, 0x40, &first[7..9]).await;
        let next = read(&mut subscriber, 0x33).await;
        if matches!(version, V5) {
            assert_eq!(&next[9..], [2, 0x0b, 17, 1]);
        }
        unsubscribe(&mut subscriber, version, "a/+").await;
        subscribe_filter(&mut subscriber, version, "a/+", 1, None).await;
        disconnect(&mut subscriber).await;
    }
}

#[tokio::test]
async fn replacement_preserves_inflight_and_unread_messages_across_resumption() {
    let listeners = start().await;
    let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
    let mut subscriber = limited(listeners.v5, 1, false).await;
    subscribe_filter(&mut subscriber, V5, "a/+", 1, Some(17)).await;
    publish(&mut publisher, b"a/b", 1).await;
    let first = read(&mut subscriber, 0x32).await;
    assert_eq!(&first[7..], [2, 0x0b, 17, 1]);

    // The first PUBLISH occupies the only slot. The second is still in the log.
    publish(&mut publisher, b"a/b", 2).await;
    subscribe_filter(&mut subscriber, V5, "a/+", 1, Some(42)).await;
    disconnect(&mut subscriber).await;
    let mut resumed = limited(listeners.v5, 1, true).await;
    let replay = read(&mut resumed, 0x3a).await;
    assert_eq!(&replay[..7], &first[..7]);
    assert_eq!(&replay[7..], [2, 0x0b, 42, 1]);
    send(&mut resumed, 0x40, &first[5..7]).await;
    let second = read(&mut resumed, 0x32).await;
    assert_eq!(&second[7..], [2, 0x0b, 42, 2]);
    send(&mut resumed, 0x40, &second[5..7]).await;
    ping(&mut resumed).await;
}

#[tokio::test]
async fn resumed_subscriptions_can_be_removed_independently() {
    let listeners = start().await;
    let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
    for (version, addr) in [(V4, listeners.v4), (V5, listeners.v5)] {
        let mut first = persistent(addr, version, b's', 60).await;
        for filter in ["a/b", "$share/g/c/d", "$share/g/e/f"] {
            subscribe_filter(&mut first, version, filter, 0, None).await;
        }
        disconnect(&mut first).await;
        // Force the resumed connection to use a different slot.
        let mut other = connect(addr, version, b'o', true, false).await;
        let mut resumed = connect(addr, version, b's', false, true).await;
        unsubscribe(&mut resumed, version, "a/b").await;
        unsubscribe(&mut resumed, version, "$share/g/c/d").await;
        publish(&mut publisher, b"a/b", b'x').await;
        publish(&mut publisher, b"c/d", b'y').await;
        publish(&mut publisher, b"e/f", b'z').await;
        let body = read(&mut resumed, 0x30).await;
        match version {
            V4 => assert_eq!(body, b"\x00\x03e/fz"),
            V5 => assert_eq!(body, b"\x00\x03e/f\x00z"),
        }
        disconnect(&mut resumed).await;
        disconnect(&mut other).await;
    }
}

#[tokio::test]
async fn resumed_v5_subscription_preserves_its_identifier() {
    let listeners = start().await;
    let mut subscriber = persistent(listeners.v5, V5, b's', 60).await;
    subscribe_filter(&mut subscriber, V5, "a/+", 0, Some(17)).await;
    disconnect(&mut subscriber).await;
    let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
    publish(&mut publisher, b"a/b", b'x').await;
    let mut resumed = connect(listeners.v5, V5, b's', false, true).await;
    assert_eq!(read(&mut resumed, 0x30).await, b"\x00\x03a/b\x02\x0b\x11x");
}

async fn qos2_publish(stream: &mut TcpStream, version: Version, id: u8, dup: bool) {
    let mut body = b"\x00\x03a/b\x00".to_vec();
    body.push(id);
    if matches!(version, V5) {
        body.push(0);
    }
    body.push(id);
    send(stream, if dup { 0x3c } else { 0x34 }, &body).await;
    assert_eq!(read(stream, 0x50).await, [0, id]);
}

async fn release(stream: &mut TcpStream, id: u8) {
    send(stream, 0x62, &[0, id]).await;
    assert_eq!(read(stream, 0x70).await, [0, id]);
}

#[tokio::test]
async fn inbound_qos2_resumes_by_packet_id_and_delivers_once() {
    let listeners = start().await;
    let mut subscriber = connect(listeners.v4, V4, b's', true, false).await;
    subscribe(&mut subscriber, V4).await;
    for (version, addr) in [(V4, listeners.v4), (V5, listeners.v5)] {
        let mut publisher = persistent(addr, version, b'p', 60).await;
        qos2_publish(&mut publisher, version, 1, false).await;
        qos2_publish(&mut publisher, version, 2, false).await;
        disconnect(&mut publisher).await;
        let mut resumed = connect(addr, version, b'p', false, true).await;
        qos2_publish(&mut resumed, version, 1, true).await;
        for id in [2, 1] {
            release(&mut resumed, id).await;
            assert_eq!(
                read(&mut subscriber, 0x30).await,
                [0, 3, b'a', b'/', b'b', id]
            );
        }
        // Repeated PUBREL must not release another message.
        send(&mut resumed, 0x62, &[0, 1]).await;
        let ack = read(&mut resumed, 0x70).await;
        assert_eq!(&ack[..2], [0, 1]);
        disconnect(&mut resumed).await;
    }
    send(&mut subscriber, 0xc0, &[]).await;
    assert!(read(&mut subscriber, 0xd0).await.is_empty());
}

#[tokio::test]
async fn last_shared_subscriber_resumes_unacknowledged_delivery() {
    for (version, qos) in [(V5, 1), (V5, 2), (V4, 1), (V4, 2)] {
        let listeners = start().await;
        let addr = match version {
            V4 => listeners.v4,
            V5 => listeners.v5,
        };
        let mut subscriber = persistent(addr, version, b's', 60).await;
        subscribe_filter(&mut subscriber, version, "$share/g/a/+", qos, None).await;
        let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
        qos2_publish(&mut publisher, V4, 1, false).await;
        release(&mut publisher, 1).await;
        let header = 0x30 | (qos << 1);
        let first = read(&mut subscriber, header).await;
        let pkid = &first[5..7];
        disconnect(&mut subscriber).await;
        let mut resumed = connect(addr, version, b's', false, true).await;
        assert_eq!(read(&mut resumed, header | 8).await, first);
        if qos == 1 {
            send(&mut resumed, 0x40, pkid).await;
        } else {
            send(&mut resumed, 0x50, pkid).await;
            assert_eq!(read(&mut resumed, 0x62).await, pkid);
            send(&mut resumed, 0x70, pkid).await;
        }
        send(&mut resumed, 0xc0, &[]).await;
        assert!(read(&mut resumed, 0xd0).await.is_empty());
    }
}

#[tokio::test]
async fn shared_delivery_stays_with_its_session_while_other_members_progress() {
    let listeners = start().await;
    let mut first = persistent(listeners.v5, V5, b's', 60).await;
    subscribe_filter(&mut first, V5, "$share/g/a/+", 2, None).await;
    let mut second = connect(listeners.v5, V5, b't', true, false).await;
    subscribe_filter(&mut second, V5, "$share/g/a/+", 2, None).await;
    let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;

    qos2_publish(&mut publisher, V4, 1, false).await;
    release(&mut publisher, 1).await;
    let assigned = read(&mut first, 0x34).await;
    disconnect(&mut first).await;
    qos2_publish(&mut publisher, V4, 2, false).await;
    release(&mut publisher, 2).await;
    let other = read(&mut second, 0x34).await;
    assert_eq!(other.last(), Some(&2));
    send(&mut second, 0x50, &other[5..7]).await;
    assert_eq!(read(&mut second, 0x62).await, &other[5..7]);
    send(&mut second, 0x70, &other[5..7]).await;
    disconnect(&mut second).await;

    let mut resumed = connect(listeners.v5, V5, b's', false, true).await;
    assert_eq!(read(&mut resumed, 0x3c).await, assigned);
    send(&mut resumed, 0x50, &assigned[5..7]).await;
    assert_eq!(read(&mut resumed, 0x62).await, &assigned[5..7]);
    send(&mut resumed, 0x70, &assigned[5..7]).await;
    send(&mut resumed, 0xc0, &[]).await;
    assert!(read(&mut resumed, 0xd0).await.is_empty());
}

#[tokio::test]
async fn clean_start_and_expiry_discard_pending_qos2_and_subscriptions() {
    let listeners = start().await;
    let mut observer = connect(listeners.v4, V4, b'o', true, false).await;
    subscribe(&mut observer, V4).await;
    for clean in [true, false] {
        let expiry = if clean { 60 } else { 1 };
        let mut first = persistent(listeners.v5, V5, b'p', expiry).await;
        subscribe_filter(&mut first, V5, "a/+", 0, Some(17)).await;
        qos2_publish(&mut first, V5, 1, false).await;
        disconnect(&mut first).await;
        if !clean {
            // The router measures expiry on its own thread using std::time.
            tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
        }
        let mut fresh = connect(listeners.v5, V5, b'p', clean, false).await;
        send(&mut fresh, 0x62, &[0, 1]).await;
        assert_eq!(read(&mut fresh, 0x70).await, [0, 1, 0x92, 0]);
        publish(&mut observer, b"a/b", b'x').await;
        assert_eq!(read(&mut observer, 0x30).await, b"\x00\x03a/bx");
        send(&mut fresh, 0xc0, &[]).await;
        assert!(read(&mut fresh, 0xd0).await.is_empty());
        disconnect(&mut fresh).await;
    }
}

#[tokio::test]
async fn pending_inbound_qos2_keeps_resolved_topic_across_connections() {
    let listeners = start().await;
    let mut observer = connect(listeners.v4, V4, b'o', true, false).await;
    subscribe(&mut observer, V4).await;
    let mut publisher = persistent(listeners.v5, V5, b'p', 60).await;
    send(
        &mut publisher,
        0x32,
        b"\x00\x03a/b\x00\x01\x03\x23\x00\x01set",
    )
    .await;
    assert_eq!(read(&mut publisher, 0x40).await, [0, 1]);
    assert_eq!(read(&mut observer, 0x30).await, b"\x00\x03a/bset");
    send(
        &mut publisher,
        0x34,
        b"\x00\x00\x00\x02\x03\x23\x00\x01pending",
    )
    .await;
    assert_eq!(read(&mut publisher, 0x50).await, [0, 2]);
    disconnect(&mut publisher).await;
    let mut resumed = connect(listeners.v5, V5, b'p', false, true).await;
    release(&mut resumed, 2).await;
    assert_eq!(read(&mut observer, 0x30).await, b"\x00\x03a/bpending");
}

#[tokio::test]
async fn resumed_qos2_replays_pubrel_before_new_deliveries() {
    for version in [V4, V5] {
        let listeners = start().await;
        let addr = match version {
            V4 => listeners.v4,
            V5 => listeners.v5,
        };
        let mut subscriber = persistent(addr, version, b's', 60).await;
        subscribe_filter(&mut subscriber, version, "$share/g/a/+", 2, None).await;
        let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
        qos2_publish(&mut publisher, V4, 1, false).await;
        release(&mut publisher, 1).await;
        let first = read(&mut subscriber, 0x34).await;
        let pkid = &first[5..7];
        send(&mut subscriber, 0x50, pkid).await;
        assert_eq!(read(&mut subscriber, 0x62).await, pkid);
        disconnect(&mut subscriber).await;

        qos2_publish(&mut publisher, V4, 2, false).await;
        release(&mut publisher, 2).await;
        let mut resumed = connect(addr, version, b's', false, true).await;
        assert_eq!(read(&mut resumed, 0x62).await, pkid);
        let next = read(&mut resumed, 0x34).await;
        assert_ne!(&next[5..7], pkid);
        assert_eq!(next.last(), Some(&2));
        send(&mut resumed, 0x70, pkid).await;
        send(&mut resumed, 0xc0, &[]).await;
        assert!(read(&mut resumed, 0xd0).await.is_empty());
    }
}

#[tokio::test]
async fn unsubscribe_removes_only_the_requested_filter_on_a_shared_log() {
    let listeners = start().await;
    let mut subscriber = persistent(listeners.v5, V5, b's', 60).await;
    subscribe_filter(&mut subscriber, V5, "$share/g/a/+", 0, Some(1)).await;
    subscribe_filter(&mut subscriber, V5, "a/+", 0, Some(2)).await;
    disconnect(&mut subscriber).await;
    let mut resumed = connect(listeners.v5, V5, b's', false, true).await;
    unsubscribe(&mut resumed, V5, "$share/g/a/+").await;

    let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
    publish(&mut publisher, b"a/b", b'x').await;
    assert_eq!(read(&mut resumed, 0x30).await, b"\x00\x03a/b\x02\x0b\x02x");
    send(&mut resumed, 0xc0, &[]).await;
    assert!(read(&mut resumed, 0xd0).await.is_empty());
    // A multi-filter UNSUBSCRIBE gets one response, in request order.
    send(&mut resumed, 0xa2, b"\x00\x07\x00\x00\x03a/+\x00\x03z/+").await;
    assert_eq!(read(&mut resumed, 0xb0).await, [0, 7, 0, 0, 0x11]);
}

async fn limited(addr: SocketAddr, maximum: u16, resume: bool) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    // Session Expiry Interval 60, Receive Maximum, client ID "s".
    let mut body = b"\x00\x04MQTT\x05".to_vec();
    body.extend([
        if resume { 0 } else { 2 },
        0,
        30,
        8,
        0x11,
        0,
        0,
        0,
        60,
        0x21,
    ]);
    body.extend(maximum.to_be_bytes());
    body.extend([0, 1, b's']);
    send(&mut stream, 0x10, &body).await;
    let ack = read(&mut stream, 0x20).await;
    if maximum == 0 {
        assert_eq!(&ack[..2], [0, 0x82]);
    } else {
        assert_eq!(&ack[..2], [u8::from(resume), 0]);
    }
    stream
}

async fn ping(stream: &mut TcpStream) {
    send(stream, 0xc0, &[]).await;
    assert!(read(stream, 0xd0).await.is_empty());
}

#[tokio::test]
async fn zero_receive_maximum_is_a_protocol_error() {
    let mut stream = limited(start().await.v5, 0, false).await;
    expect_closed(&mut stream).await;
}

#[tokio::test]
async fn smaller_receive_maximum_drains_replay_before_fresh_publications() {
    let listeners = start().await;
    let mut first = limited(listeners.v5, 2, false).await;
    subscribe_filter(&mut first, V5, "a/+", 1, None).await;
    let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
    for value in 1..=3 {
        publish(&mut publisher, b"a/b", value).await;
    }
    let one = read(&mut first, 0x32).await;
    let two = read(&mut first, 0x32).await;
    disconnect(&mut first).await;

    let mut resumed = limited(listeners.v5, 1, true).await;
    for original in [one, two] {
        assert_eq!(read(&mut resumed, 0x3a).await, original);
        // A control response must arrive before another PUBLISH.
        ping(&mut resumed).await;
        send(&mut resumed, 0x40, &original[5..7]).await;
    }
    let three = read(&mut resumed, 0x32).await;
    assert_eq!(three.last(), Some(&3));
}

#[tokio::test]
async fn fresh_qos2_quota_returns_on_pubcomp_or_negative_pubrec() {
    let listeners = start().await;
    let mut subscriber = limited(listeners.v5, 1, false).await;
    subscribe_filter(&mut subscriber, V5, "a/+", 2, None).await;
    let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
    for id in 1..=3 {
        qos2_publish(&mut publisher, V4, id, false).await;
        release(&mut publisher, id).await;
    }
    let first = read(&mut subscriber, 0x34).await;
    ping(&mut subscriber).await;
    send(&mut subscriber, 0x50, &first[5..7]).await;
    assert_eq!(read(&mut subscriber, 0x62).await, &first[5..7]);
    ping(&mut subscriber).await;
    send(&mut subscriber, 0x70, &first[5..7]).await;
    let second = read(&mut subscriber, 0x34).await;
    assert_eq!(second.last(), Some(&2));
    send(&mut subscriber, 0x50, &[second[5], second[6], 0x80, 0]).await;
    assert_eq!(read(&mut subscriber, 0x34).await.last(), Some(&3));
}

// Fill the QoS 1 window on a/b and hold the PUBACKs until the caller releases it.
async fn fill_publish_window(
    publisher: &mut TcpStream,
    subscriber: &mut TcpStream,
    window: u8,
) -> Vec<u8> {
    let mut batch = Vec::new();
    for id in 1..=window {
        batch.extend([0x32, 8, 0, 3, b'a', b'/', b'b', 0, id, 0]);
    }
    publisher.write_all(&batch).await.unwrap();
    let mut acks = Vec::new();
    for id in 1..=window {
        assert_eq!(read(publisher, 0x40).await, [0, id]);
        let body = read(subscriber, 0x32).await;
        acks.extend([0x40, 2, body[5], body[6]]);
    }
    acks
}

#[tokio::test]
async fn waiting_shared_member_keeps_replacement_across_resume_and_can_unsubscribe() {
    const GROUP: &str = "$share/g/a/+";
    let listeners = start().await;
    let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
    for (version, addr) in [(V4, listeners.v4), (V5, listeners.v5)] {
        let mut first = connect(addr, version, b'f', true, false).await;
        let mut second = persistent(addr, version, b's', 60).await;
        subscribe_filter(&mut first, version, GROUP, 0, None).await;
        subscribe_filter(&mut second, version, GROUP, 0, None).await;
        subscribe_filter(&mut second, version, GROUP, 1, Some(42)).await;
        disconnect(&mut second).await;
        let mut other = connect(addr, version, b'o', true, false).await;
        let mut resumed = connect(addr, version, b's', false, true).await;

        publish(&mut publisher, b"a/b", 1).await;
        assert_eq!(read(&mut first, 0x30).await.last(), Some(&1));
        publish(&mut publisher, b"a/b", 2).await;
        let delivery = read(&mut resumed, 0x32).await;
        match version {
            V4 => assert_eq!(&delivery[7..], [2]),
            V5 => assert_eq!(&delivery[7..], [2, 0x0b, 42, 2]),
        }
        send(&mut resumed, 0x40, &delivery[5..7]).await;
        unsubscribe(&mut resumed, version, GROUP).await;
        for value in [3, 4] {
            publish(&mut publisher, b"a/b", value).await;
            assert_eq!(read(&mut first, 0x30).await.last(), Some(&value));
        }
        ping(&mut resumed).await;
        ping(&mut other).await;
        disconnect(&mut first).await;
        disconnect(&mut resumed).await;
        disconnect(&mut other).await;
    }
}

#[tokio::test]
async fn blocked_shared_group_resumes_on_ack_and_transfers_unread_work_on_unsubscribe() {
    const GROUP: &str = "$share/g/c/d";
    for version in [V4, V5] {
        let listeners = start().await;
        let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
        let (mut first, window) = match version {
            V4 => (connect(listeners.v4, V4, b's', true, false).await, 100),
            V5 => (limited(listeners.v5, 1, false).await, 1),
        };
        let addr = match version {
            V4 => listeners.v4,
            V5 => listeners.v5,
        };
        let mut second = connect(addr, version, b't', true, false).await;
        subscribe_filter(&mut first, version, GROUP, 1, None).await;
        subscribe_filter(&mut second, version, GROUP, 0, None).await;
        subscribe_filter(&mut second, version, "e/f", 0, None).await;

        // Stop sending private data to the first member but keep its window full.
        subscribe_filter(&mut first, version, "a/b", 1, None).await;
        let first_acks = fill_publish_window(&mut publisher, &mut first, window).await;
        unsubscribe(&mut first, version, "a/b").await;
        subscribe_filter(&mut second, version, "a/b", 1, None).await;
        let second_acks = fill_publish_window(&mut publisher, &mut second, 100).await;
        publish(&mut publisher, b"a/b", 9).await;

        for value in [1, 2] {
            publish(&mut publisher, b"c/d", value).await;
        }
        publish(&mut publisher, b"e/f", 4).await;
        let other = read(&mut second, 0x30).await;
        assert_eq!(&other[..5], b"\x00\x03e/f");
        assert_eq!(other.last(), Some(&4));

        // One slot lets the first member advance the shared cursor. The
        // second member needs no quota or inbound packet to take its turn.
        first.write_all(&first_acks[..4]).await.unwrap();
        let one = read(&mut first, 0x32).await;
        assert_eq!(&one[..5], b"\x00\x03c/d");
        assert_eq!(one.last(), Some(&1));
        assert_eq!(read(&mut second, 0x30).await.last(), Some(&2));

        // The first member is selected again and still has no free slot.
        publish(&mut publisher, b"c/d", 3).await;
        unsubscribe(&mut first, version, GROUP).await;
        assert_eq!(read(&mut second, 0x30).await.last(), Some(&3));
        second.write_all(&second_acks[..4]).await.unwrap();
        assert_eq!(read(&mut second, 0x32).await.last(), Some(&9));
        ping(&mut first).await;
        ping(&mut second).await;
    }
}

#[tokio::test]
async fn replacing_a_caught_up_filter_keeps_unrelated_qos0_flowing() {
    let listeners = start().await;
    let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
    for version in [V4, V5] {
        let (mut subscriber, window) = match version {
            V4 => (connect(listeners.v4, V4, b's', true, false).await, 100),
            V5 => (limited(listeners.v5, 1, false).await, 1),
        };
        subscribe_filter(&mut subscriber, version, "a/b", 1, None).await;
        subscribe_filter(&mut subscriber, version, "c/d", 0, None).await;
        let acks = fill_publish_window(&mut publisher, &mut subscriber, window).await;

        // No inbound control packet or PUBACK may be needed to wake c/d.
        for qos in [1, 2] {
            subscribe_filter(&mut subscriber, version, "a/b", qos, None).await;
            publish(&mut publisher, b"c/d", qos).await;
            let delivery = read(&mut subscriber, 0x30).await;
            assert_eq!(&delivery[..5], b"\x00\x03c/d");
            assert_eq!(delivery.last(), Some(&qos));
        }
        subscriber.write_all(&acks).await.unwrap();
        disconnect(&mut subscriber).await;
    }
}

#[tokio::test]
async fn quota_blocked_replay_allows_unrelated_qos0_and_resumes_on_puback() {
    for version in [V4, V5] {
        let listeners = start().await;
        let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
        let (mut subscriber, window) = match version {
            V4 => (connect(listeners.v4, V4, b's', true, false).await, 100),
            V5 => (limited(listeners.v5, 1, false).await, 1),
        };
        subscribe_filter(&mut subscriber, version, "a/b", 1, None).await;
        subscribe_filter(&mut subscriber, version, "c/d", 0, None).await;
        // The live retained publication is the last unacknowledged delivery.
        let mut acks = fill_publish_window(&mut publisher, &mut subscriber, window - 1).await;
        retain(&mut publisher, b'b').await;
        let live = read(&mut subscriber, 0x32).await;
        acks.extend([0x40, 2, live[5], live[6]]);
        subscribe_filter(&mut subscriber, version, "a/b", 1, None).await;

        // Do not send any subscriber control traffic between these wakeups.
        for value in [1, 2] {
            publish(&mut publisher, b"c/d", value).await;
            let delivery = read(&mut subscriber, 0x30).await;
            assert_eq!(&delivery[..5], b"\x00\x03c/d");
            assert_eq!(delivery.last(), Some(&value));
        }

        subscriber.write_all(&acks[..4]).await.unwrap();
        let replay = read(&mut subscriber, 0x33).await;
        assert_eq!(&replay[..5], b"\x00\x03a/b");
        assert_eq!(replay.last(), Some(&b'b'));
        subscriber.write_all(&acks[4..]).await.unwrap();
        send(&mut subscriber, 0x40, &replay[5..7]).await;
        ping(&mut subscriber).await;
    }
}

#[tokio::test]
async fn deferred_replays_keep_fifo_order_when_the_first_filter_is_downgraded() {
    for version in [V4, V5] {
        let listeners = start().await;
        let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
        let (mut subscriber, window) = match version {
            V4 => (connect(listeners.v4, V4, b's', true, false).await, 100),
            V5 => (limited(listeners.v5, 1, false).await, 1),
        };
        subscribe_filter(&mut subscriber, version, "a/b", 1, None).await;
        let acks = fill_publish_window(&mut publisher, &mut subscriber, window).await;
        for (topic, filter) in [(b'c', "a/c"), (b'd', "a/d")] {
            retain(&mut publisher, topic).await;
            subscribe_filter(&mut subscriber, version, filter, 1, None).await;
        }
        let options = match version {
            V4 => 0,
            V5 => 0x20, // No new replay.
        };
        subscribe_filter(&mut subscriber, version, "a/c", options, None).await;
        ping(&mut subscriber).await;

        subscriber.write_all(&acks[..4]).await.unwrap();
        let first = read(&mut subscriber, 0x33).await;
        assert_eq!(first.last(), Some(&b'c'));
        if matches!(version, V4) {
            // The replacement also requested a new QoS 0 replay.
            assert_eq!(read(&mut subscriber, 0x31).await.last(), Some(&b'c'));
        }
        send(&mut subscriber, 0x40, &first[5..7]).await;
        assert_eq!(read(&mut subscriber, 0x33).await.last(), Some(&b'd'));
    }
}

#[tokio::test]
async fn eviction_releases_a_deferred_qos0_replay_without_an_ack() {
    for version in [V4, V5] {
        let listeners = start().await;
        let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
        let (mut subscriber, window) = match version {
            V4 => (connect(listeners.v4, V4, b's', true, false).await, 100),
            V5 => (limited(listeners.v5, 1, false).await, 1),
        };
        subscribe_filter(&mut subscriber, version, "a/b", 1, None).await;
        subscribe_filter(&mut subscriber, version, "r/+", 1, None).await;
        let acks = fill_publish_window(&mut publisher, &mut subscriber, window).await;

        // Replace an already deferred live request. Its QoS 0 snapshot must
        // wait behind the unread records, but only while they still exist.
        publish(&mut publisher, b"r/x", 1).await;
        send(&mut publisher, 0x31, b"\x00\x03r/xR").await;
        ping(&mut publisher).await;
        subscribe_filter(&mut subscriber, version, "r/+", 1, None).await;

        // Five 900-byte payloads fill each of the four 4 KiB segments.
        // The next append evicts the first segment and crosses the snapshot.
        let mut body = b"\x00\x03r/y\x00\x07".to_vec();
        body.extend([2; 900]);
        for segment in 0..4 {
            if segment == 1 {
                // First live record that will survive eviction.
                publish(&mut publisher, b"r/y", 4).await;
            }
            for _ in 0..5 {
                send(&mut publisher, 0x32, &body).await;
                assert_eq!(read(&mut publisher, 0x40).await, [0, 7]);
            }
        }
        ping(&mut subscriber).await;
        publish(&mut publisher, b"r/y", 3).await;
        let replay = read(&mut subscriber, 0x31).await;
        assert_eq!(&replay[..5], b"\x00\x03r/x");
        assert_eq!(replay.last(), Some(&b'R'));
        ping(&mut subscriber).await;

        subscriber.write_all(&acks[..4]).await.unwrap();
        let live = read(&mut subscriber, 0x32).await;
        assert_eq!(&live[..5], b"\x00\x03r/y");
        assert_eq!(live.last(), Some(&4));
    }
}

#[tokio::test]
async fn deferred_wildcard_replay_wakes_on_expiry_without_an_ack() {
    for version in [V4, V5] {
        let listeners = start().await;
        let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
        let mut source = connect(listeners.v5, V5, b'r', true, false).await;
        let (mut subscriber, window) = match version {
            V4 => (connect(listeners.v4, V4, b's', true, false).await, 100),
            V5 => (limited(listeners.v5, 1, false).await, 1),
        };
        subscribe_filter(&mut subscriber, version, "a/b", 1, None).await;
        let _acks = fill_publish_window(&mut publisher, &mut subscriber, window).await;

        // Discover the wildcard traversal order before updating the first
        // value in place. Neither the hash seed nor topic ordering is fixed.
        for topic in *b"xy" {
            send(&mut source, 0x31, &[0, 3, b'r', b'/', topic, 0, topic]).await;
        }
        ping(&mut source).await;
        subscribe_filter(&mut subscriber, version, "r/+", 0, None).await;
        let first = read(&mut subscriber, 0x31).await[4];
        let second = read(&mut subscriber, 0x31).await;
        unsubscribe(&mut subscriber, version, "r/+").await;

        // QoS 1, Message Expiry Interval one second.
        send(
            &mut source,
            0x33,
            &[0, 3, b'r', b'/', first, 0, 1, 5, 2, 0, 0, 0, 1, first],
        )
        .await;
        assert_eq!(read(&mut source, 0x40).await, [0, 1]);
        subscribe_filter(&mut subscriber, version, "r/+", 1, None).await;
        ping(&mut subscriber).await;
        // Clear the store's expiry timer. The snapshot must wake on its own.
        send(&mut source, 0x31, &[0, 3, b'r', b'/', first, 0]).await;
        ping(&mut source).await;
        assert_eq!(read(&mut subscriber, 0x31).await, second);
    }
}

#[tokio::test]
async fn deferred_live_requests_can_be_downgraded_or_unsubscribed() {
    for version in [V4, V5] {
        let listeners = start().await;
        let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
        let (mut subscriber, window) = match version {
            V4 => (connect(listeners.v4, V4, b's', true, false).await, 100),
            V5 => (limited(listeners.v5, 1, false).await, 1),
        };
        for filter in ["a/b", "c/d"] {
            subscribe_filter(&mut subscriber, version, filter, 1, None).await;
        }
        let acks = fill_publish_window(&mut publisher, &mut subscriber, window).await;
        publish(&mut publisher, b"a/b", 1).await;
        publish(&mut publisher, b"c/d", 2).await;
        ping(&mut subscriber).await;

        unsubscribe(&mut subscriber, version, "a/b").await;
        subscribe_filter(&mut subscriber, version, "c/d", 0, None).await;
        let delivery = read(&mut subscriber, 0x30).await;
        assert_eq!(&delivery[..5], b"\x00\x03c/d");
        assert_eq!(delivery.last(), Some(&2));
        subscriber.write_all(&acks).await.unwrap();
        ping(&mut subscriber).await;
        // A new delivery after quota returns must be the next packet.
        publish(&mut publisher, b"c/d", 3).await;
        assert_eq!(read(&mut subscriber, 0x30).await.last(), Some(&3));
        ping(&mut subscriber).await;
    }
}

#[tokio::test]
async fn replacement_replays_follow_unread_publications_at_each_subscribe() {
    for version in [V4, V5] {
        let listeners = start().await;
        let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
        let (mut subscriber, window) = match version {
            V4 => (connect(listeners.v4, V4, b's', true, false).await, 100),
            V5 => (limited(listeners.v5, 1, false).await, 1),
        };
        subscribe_filter(&mut subscriber, version, "a/b", 1, None).await;

        let acks = fill_publish_window(&mut publisher, &mut subscriber, window).await;

        // The second snapshot is at the log tail. It must drain without
        // another publication to wake the subscription.
        for value in [2, 4] {
            publish(&mut publisher, b"a/b", value - 1).await;
            send(&mut publisher, 0x33, &[0, 3, b'a', b'/', b'b', 0, 8, value]).await;
            assert_eq!(read(&mut publisher, 0x40).await, [0, 8]);
            subscribe_filter(&mut subscriber, version, "a/b", 1, None).await;
        }
        if matches!(version, V5) {
            disconnect(&mut subscriber).await;
            subscriber = limited(listeners.v5, 1, true).await;
            let replay = read(&mut subscriber, 0x3a).await;
            assert_eq!(&replay[5..7], &acks[2..]);
        }
        subscriber.write_all(&acks).await.unwrap();
        for value in [2, 4] {
            for (header, expected) in [(0x32, value - 1), (0x32, value), (0x33, value)] {
                let body = read(&mut subscriber, header).await;
                assert_eq!(body.last(), Some(&expected));
                send(&mut subscriber, 0x40, &body[5..7]).await;
            }
        }
        ping(&mut subscriber).await;
    }
}

#[tokio::test]
async fn receive_maximum_defers_excess_retained_matches() {
    let listeners = start().await;
    let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
    for topic in *b"bc" {
        retain(&mut publisher, topic).await;
    }
    let mut subscriber = limited(listeners.v5, 1, false).await;
    subscribe_filter(&mut subscriber, V5, "a/+", 1, None).await;
    let first = read(&mut subscriber, 0x33).await;
    ping(&mut subscriber).await;

    // Replacing the subscription queues a second snapshot while the
    // original still has one unsent match and the send window is full.
    subscribe_filter(&mut subscriber, V5, "a/+", 1, None).await;
    ping(&mut subscriber).await;
    send(&mut subscriber, 0x40, &first[5..7]).await;
    let second = read(&mut subscriber, 0x33).await;
    assert_ne!(first.last(), second.last());
    send(&mut subscriber, 0x40, &second[5..7]).await;

    let mut replayed = Vec::new();
    for _ in 0..2 {
        let replay = read(&mut subscriber, 0x33).await;
        replayed.push(*replay.last().unwrap());
        send(&mut subscriber, 0x40, &replay[5..7]).await;
    }
    replayed.sort_unstable();
    assert_eq!(replayed, b"bc");
    ping(&mut subscriber).await;
}

#[tokio::test]
async fn control_responses_continue_with_a_full_window_of_pubrels() {
    let listeners = start().await;
    let mut v4 = connect(listeners.v4, V4, b'a', true, false).await;
    let mut v5 = connect(listeners.v5, V5, b'b', true, false).await;
    subscribe_filter(&mut v4, V4, "a/+", 2, None).await;
    subscribe_filter(&mut v5, V5, "a/+", 2, None).await;
    let mut publisher = connect(listeners.v4, V4, b'p', true, false).await;
    // Fill the broker's 100 slots and leave one more publication queued.
    let mut batch = Vec::new();
    for id in 1..=101 {
        batch.extend([0x34, 8, 0, 3, b'a', b'/', b'b', 0, id, id]);
    }
    publisher.write_all(&batch).await.unwrap();
    batch.clear();
    for id in 1..=101 {
        assert_eq!(read(&mut publisher, 0x50).await, [0, id]);
        batch.extend([0x62, 2, 0, id]);
    }
    publisher.write_all(&batch).await.unwrap();
    for id in 1..=101 {
        assert_eq!(read(&mut publisher, 0x70).await, [0, id]);
    }
    for (stream, version) in [(&mut v4, V4), (&mut v5, V5)] {
        batch.clear();
        let mut ids = Vec::new();
        for _ in 0..100 {
            let body = read(stream, 0x34).await;
            ids.push([body[5], body[6]]);
            batch.extend([0x50, 2, body[5], body[6]]);
        }
        stream.write_all(&batch).await.unwrap();
        for id in &ids {
            assert_eq!(read(stream, 0x62).await, *id);
        }
        ping(stream).await;
        subscribe_filter(stream, version, "other", 0, None).await;
        unsubscribe(stream, version, "other").await;
        send(stream, 0x70, &ids[0]).await;
        assert_eq!(read(stream, 0x34).await.last(), Some(&101));
    }
}

async fn expiring(stream: &mut TcpStream, header: u8, id: u8, seconds: u32) {
    let mut body = b"\x00\x03a/b\x00".to_vec();
    body.extend([id, 5, 2]);
    body.extend(seconds.to_be_bytes());
    body.push(id);
    send(stream, header, &body).await;
    let ack = if header & 6 == 4 { 0x50 } else { 0x40 };
    assert_eq!(read(stream, ack).await, [0, id]);
}

#[tokio::test]
async fn shared_subscribers_skip_consecutive_expired_records_without_another_wakeup() {
    let listeners = start().await;
    let mut v4 = persistent(listeners.v4, V4, b'a', 60).await;
    let mut v5 = persistent(listeners.v5, V5, b'b', 60).await;
    subscribe_filter(&mut v4, V4, "$share/four/a/+", 0, None).await;
    subscribe_filter(&mut v5, V5, "$share/five/a/+", 0, None).await;
    disconnect(&mut v4).await;
    disconnect(&mut v5).await;
    let mut publisher = connect(listeners.v5, V5, b'p', true, false).await;
    for id in 1..=3 {
        expiring(&mut publisher, 0x32, id, 1).await;
    }
    send(&mut publisher, 0x32, b"\x00\x03a/b\x00\x04\x00live").await;
    assert_eq!(read(&mut publisher, 0x40).await, [0, 4]);
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let mut v4 = connect(listeners.v4, V4, b'a', false, true).await;
    let mut v5 = connect(listeners.v5, V5, b'b', false, true).await;
    assert_eq!(read(&mut v4, 0x30).await, b"\x00\x03a/blive");
    assert_eq!(read(&mut v5, 0x30).await, b"\x00\x03a/b\x00live");
}

#[tokio::test]
async fn expired_inbound_qos2_completes_without_delivery_on_resumption() {
    let listeners = start().await;
    let mut subscriber = connect(listeners.v4, V4, b's', true, false).await;
    subscribe(&mut subscriber, V4).await;
    let mut publisher = persistent(listeners.v5, V5, b'p', 60).await;
    expiring(&mut publisher, 0x34, 1, 1).await;
    disconnect(&mut publisher).await;
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let mut resumed = connect(listeners.v5, V5, b'p', false, true).await;
    // A duplicate PUBLISH cannot restart the original lifetime.
    expiring(&mut resumed, 0x3c, 1, 10).await;
    release(&mut resumed, 1).await;
    send(&mut resumed, 0x32, b"\x00\x03a/b\x00\x02\x00live").await;
    assert_eq!(read(&mut resumed, 0x40).await, [0, 2]);
    assert_eq!(read(&mut subscriber, 0x30).await, b"\x00\x03a/blive");
}

#[tokio::test]
async fn replay_reduces_expiry_even_after_the_deadline() {
    let listeners = start().await;
    let mut first = persistent(listeners.v5, V5, b's', 60).await;
    subscribe_filter(&mut first, V5, "a/+", 1, None).await;
    let mut publisher = connect(listeners.v5, V5, b'p', true, false).await;
    for (id, expiry) in [(1, 10), (2, 1)] {
        expiring(&mut publisher, 0x32, id, expiry).await;
        let body = read(&mut first, 0x32).await;
        assert_eq!(body.last(), Some(&id));
    }
    disconnect(&mut first).await;
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let mut resumed = connect(listeners.v5, V5, b's', false, true).await;
    for id in [1, 2] {
        let body = read(&mut resumed, 0x3a).await;
        assert_eq!(&body[7..10], [5, 2, 0]);
        let remaining = u32::from_be_bytes(body[9..13].try_into().unwrap());
        if id == 1 {
            assert!((1..10).contains(&remaining));
        } else {
            assert_eq!(remaining, 0);
        }
        assert_eq!(body.last(), Some(&id));
        send(&mut resumed, 0x40, &body[5..7]).await;
    }
    ping(&mut resumed).await;
}
