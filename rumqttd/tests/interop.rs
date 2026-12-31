//! Exercise the published clients against the same router and listeners as the wire tests.
#[path = "support/listeners.rs"]
mod listeners;

use rumqttc_v4 as v4;
use rumqttc_v5::{self as v5, QoS, QoS::*};
use std::{net::SocketAddr, time::Duration};
use tokio::time::timeout;

const TOPIC: &str = "interop/data";
const LIMIT: Duration = Duration::from_secs(10);

// The two crates have distinct event and packet types but identical operations here.
// Drive their real event loops directly so no reconnect or background task can mask a failure.
macro_rules! peer {
    ($name:ident, $mqtt:ident) => {
        struct $name {
            client: $mqtt::AsyncClient,
            events: $mqtt::EventLoop,
        }

        impl $name {
            async fn tcp(id: &str, addr: SocketAddr) -> Self {
                Self::connect(
                    $mqtt::MqttOptions::new(id, (addr.ip().to_string(), addr.port())),
                    false,
                )
                .await
            }

            async fn connect(options: $mqtt::MqttOptions, present: bool) -> Self {
                let (client, mut events) = $mqtt::AsyncClient::builder(options).capacity(8).build();
                let $mqtt::Event::Incoming($mqtt::Packet::ConnAck(ack)) =
                    events.poll().await.unwrap()
                else {
                    panic!("expected CONNACK")
                };
                assert_eq!(ack.session_present, present);
                Self { client, events }
            }

            async fn incoming(&mut self) -> $mqtt::Packet {
                loop {
                    if let $mqtt::Event::Incoming(packet) = self.events.poll().await.unwrap() {
                        return packet;
                    }
                }
            }

            async fn subscribe(&mut self, filter: &'static str, qos: QoS) {
                self.client.subscribe(filter, qos).await.unwrap();
                let $mqtt::Packet::SubAck(ack) = self.incoming().await else {
                    panic!("expected SUBACK")
                };
                assert_eq!(ack.return_codes, [$mqtt::SubscribeReasonCode::Success(qos)]);
            }

            async fn send(&mut self, payload: &'static str, qos: QoS, retain: bool) {
                let options = $mqtt::PublishOptions::new(qos).retain(retain);
                let notice = self
                    .client
                    .publish_tracked(TOPIC, payload, options)
                    .await
                    .unwrap();
                let completion = notice.wait_completion_async();
                tokio::pin!(completion);
                loop {
                    tokio::select! {
                        result = &mut completion => return result.unwrap(),
                        event = self.events.poll() => { event.unwrap(); }
                    }
                }
            }

            async fn receive(&mut self, payload: &str, qos: QoS, retain: bool) -> $mqtt::Publish {
                let $mqtt::Packet::Publish(message) = self.incoming().await else {
                    panic!("expected PUBLISH")
                };
                assert_eq!(message.topic, TOPIC.as_bytes());
                assert_eq!(message.payload, payload.as_bytes());
                assert_eq!((message.qos, message.retain), (qos, retain));
                if qos == ExactlyOnce {
                    let $mqtt::Packet::PubRel(rel) = self.incoming().await else {
                        panic!("expected PUBREL")
                    };
                    assert_eq!(rel.pkid, message.pkid);
                    assert_eq!(
                        self.events.poll().await.unwrap(),
                        $mqtt::Event::Outgoing($mqtt::Outgoing::PubComp(message.pkid))
                    );
                }
                message
            }

            async fn disconnect(mut self) {
                self.client.disconnect().await.unwrap();
                loop {
                    if let $mqtt::Event::Outgoing($mqtt::Outgoing::Disconnect) =
                        self.events.poll().await.unwrap()
                    {
                        return;
                    }
                }
            }
        }
    };
}
peer!(V4, v4);
peer!(V5, v5);

#[tokio::test]
async fn both_clients_complete_all_qos_levels_in_both_directions() {
    timeout(LIMIT, async {
        let levels = [AtMostOnce, AtLeastOnce, ExactlyOnce];
        for (max_qos, expected) in [
            (AtMostOnce, [AtMostOnce; 3]),
            (AtLeastOnce, [AtMostOnce, AtLeastOnce, AtLeastOnce]),
            (ExactlyOnce, levels),
        ] {
            let addr = listeners::start().await;
            let mut tx4 = V4::tcp("tx4", addr.v4).await;
            let mut tx5 = V5::tcp("tx5", addr.v5).await;
            let mut rx4 = V4::tcp("rx4", addr.v4).await;
            let mut rx5 = V5::tcp("rx5", addr.v5).await;
            rx4.subscribe(TOPIC, max_qos).await;
            rx5.subscribe(TOPIC, max_qos).await;
            for (qos, delivered) in levels.into_iter().zip(expected) {
                tx4.send("from-v4", qos, false).await;
                rx4.receive("from-v4", delivered, false).await;
                rx5.receive("from-v4", delivered, false).await;
                tx5.send("from-v5", qos, false).await;
                rx4.receive("from-v5", delivered, false).await;
                rx5.receive("from-v5", delivered, false).await;
            }
            // Require no duplicate after the final QoS 2 exchange.
            rx4.subscribe("interop/barrier", AtMostOnce).await;
            rx5.subscribe("interop/barrier", AtMostOnce).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn persistent_clients_resume_without_resubscribing() {
    timeout(LIMIT, async {
        let addr = listeners::start().await;
        let mut four = v4::MqttOptions::new("persistent4", ("127.0.0.1", addr.v4.port()));
        four.set_clean_session(false);
        let mut five = v5::MqttOptions::new("persistent5", ("127.0.0.1", addr.v5.port()));
        five.set_clean_start(false)
            .set_session_expiry_interval(Some(60));
        let mut rx4 = V4::connect(four.clone(), false).await;
        let mut rx5 = V5::connect(five.clone(), false).await;
        rx4.subscribe(TOPIC, ExactlyOnce).await;
        rx5.subscribe(TOPIC, ExactlyOnce).await;
        rx4.disconnect().await;
        rx5.disconnect().await;
        let mut tx = V5::tcp("pub", addr.v5).await;
        tx.send("offline", AtLeastOnce, false).await;
        V4::connect(four, true)
            .await
            .receive("offline", AtLeastOnce, false)
            .await;
        // This is a new event loop with no local session store.
        five.set_broker_session_resume_policy(v5::BrokerSessionResumePolicy::AllowBrokerOnly);
        V5::connect(five, true)
            .await
            .receive("offline", AtLeastOnce, false)
            .await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn v4_receives_retained_data_and_will_from_v5() {
    timeout(LIMIT, async {
        let addr = listeners::start().await;
        let mut options = v5::MqttOptions::new("device", ("127.0.0.1", addr.v5.port()));
        options.set_last_will(v5::LastWill::new(TOPIC, "gone", AtLeastOnce, false, None));
        let mut tx = V5::connect(options, false).await;
        tx.send("here", AtLeastOnce, true).await;
        let mut rx = V4::tcp("watcher", addr.v4).await;
        rx.subscribe(TOPIC, ExactlyOnce).await;
        rx.receive("here", AtLeastOnce, true).await;
        drop(tx);
        rx.receive("gone", AtLeastOnce, false).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn manual_ack_releases_v5_receive_window_without_stalling_v4() {
    timeout(LIMIT, async {
        let addr = listeners::start().await;
        let mut options = v5::MqttOptions::new("slow", ("127.0.0.1", addr.v5.port()));
        options
            .set_receive_maximum(Some(1))
            .set_ack_mode(v5::AckMode::Manual);
        let mut slow = V5::connect(options, false).await;
        let mut fast = V4::tcp("fast", addr.v4).await;
        let mut tx = V4::tcp("source", addr.v4).await;
        slow.subscribe(TOPIC, ExactlyOnce).await;
        fast.subscribe(TOPIC, ExactlyOnce).await;
        tx.send("one", AtLeastOnce, false).await;
        let first = slow.receive("one", AtLeastOnce, false).await;
        tx.send("two", AtLeastOnce, false).await;
        fast.receive("one", AtLeastOnce, false).await;
        fast.receive("two", AtLeastOnce, false).await;
        // A SUBACK acts as a barrier on the slow connection. A premature
        // second PUBLISH would arrive in its place.
        slow.subscribe("interop/barrier", AtMostOnce).await;
        slow.client.ack(&first).await.unwrap();
        let second = slow.receive("two", AtLeastOnce, false).await;
        slow.client.ack(&second).await.unwrap();
        slow.disconnect().await;
    })
    .await
    .unwrap();
}

#[cfg(all(
    feature = "websocket",
    feature = "use-rustls",
    not(feature = "verify-client-cert")
))]
#[tokio::test]
async fn tls_publisher_reaches_websocket_subscriber() {
    use rumqttd::{LinkType, TlsConfig};
    let dir = tempfile::tempdir().unwrap();
    let cert = rcgen::generate_simple_self_signed(["127.0.0.1".to_owned()]).unwrap();
    let certpath = dir.path().join("server.pem");
    let keypath = dir.path().join("key.pem");
    std::fs::write(&certpath, cert.cert.pem()).unwrap();
    std::fs::write(&keypath, cert.signing_key.serialize_pem()).unwrap();
    let tls = TlsConfig::Rustls {
        capath: None,
        certpath: certpath.to_str().unwrap().into(),
        keypath: keypath.to_str().unwrap().into(),
    };
    // Complete before the stalled transports' three-second deadline.
    timeout(Duration::from_secs(2), async {
        let addr = listeners::start_with(LinkType::Websocket, Some(tls)).await;
        // Leave both transports in their initial handshake. Subsequent
        // clients must still be served by the same listeners.
        let _slow_ws = tokio::net::TcpStream::connect(addr.v4).await.unwrap();
        let _slow_tls = tokio::net::TcpStream::connect(addr.v5).await.unwrap();
        let ws = v4::Broker::websocket(format!("ws://{}/mqtt", addr.v4)).unwrap();
        let mut rx = V4::connect(v4::MqttOptions::new("ws", ws), false).await;
        rx.subscribe(TOPIC, ExactlyOnce).await;
        let mut options = v5::MqttOptions::new("tls", ("127.0.0.1", addr.v5.port()));
        options.set_transport(v5::Transport::tls(cert.cert.pem().into_bytes(), None, None));
        let mut tx = V5::connect(options, false).await;
        tx.send("transport", AtLeastOnce, false).await;
        rx.receive("transport", AtLeastOnce, false).await;
    })
    .await
    .unwrap();
}
