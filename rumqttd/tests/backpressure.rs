use rumqttd::{Broker, Config, Notification, RouterConfig, local::LinkRx};
use std::time::{Duration, Instant};

fn next(rx: &mut LinkRx) -> Notification {
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(event) = rx.recv_deadline(deadline).unwrap() {
            return event;
        }
    }
}

#[test]
fn stalled_subscriber_resumes_without_blocking_other_deliveries() {
    let broker = Broker::new(Config {
        router: RouterConfig {
            max_connections: 3,
            max_outgoing_packet_count: 16,
            max_segment_size: 65536,
            max_segment_count: 2,
            ..Default::default()
        },
        ..Default::default()
    });
    let subscribe = |id| {
        let (mut tx, mut rx) = broker.link(id).unwrap();
        tx.subscribe("é/+").unwrap();
        assert!(matches!(next(&mut rx), Notification::DeviceAck(_)));
        rx
    };
    let mut slow = subscribe("slow");
    let mut fast = subscribe("fast");
    let (mut publisher, _rx) = broker.link("publisher").unwrap();
    // Send enough to fill the slow link's buffer, keeping the entire run within retention.
    for id in 0..512u32 {
        publisher
            .publish("é/test", id.to_be_bytes().to_vec())
            .unwrap();
        let Notification::Forward(message) = next(&mut fast) else {
            panic!("expected a publication on the fast link");
        };
        assert_eq!(message.publish.payload[..], id.to_be_bytes());
    }
    let mut paused = false;
    let mut received = 0u32;
    while received < 512 {
        match next(&mut slow) {
            Notification::Unschedule => {
                paused = true;
                slow.ready().unwrap();
            }
            Notification::Forward(message) => {
                assert_eq!(message.publish.payload[..], received.to_be_bytes());
                received += 1;
            }
            other => panic!("unexpected notification {other:?}"),
        }
    }
    assert!(paused);
}
