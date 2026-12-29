//! Measure local QoS 0 routing including delivery to every subscriber.
use rumqttd::{Broker, Config, Notification, RouterConfig, local::LinkRx};
use serde::Deserialize;
use std::{
    env,
    error::Error,
    fs,
    time::{Duration, Instant},
};

const TOPIC: &str = "bench/data";
const SEGMENT_BYTES: usize = 1024 * 1024;
const SEGMENT_COUNT: usize = 4;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Scenario {
    subscribers: usize,
    messages: u64,
    batch: u64,
    payload_bytes: usize,
}

impl Scenario {
    fn validate(&self) -> Result<(), String> {
        if self.subscribers == 0 || self.messages == 0 || self.batch == 0 || self.payload_bytes < 8
        {
            return Err("counts must be positive and payload_bytes must be at least 8".into());
        }

        // Match PublishData::size. The store rotates before the next append,
        // so the record that crosses the byte threshold still fits.
        let record_bytes = self
            .payload_bytes
            .checked_add(4 + TOPIC.len())
            .ok_or("record size overflow")?;
        let per_segment = SEGMENT_BYTES.div_ceil(record_bytes) as u64;
        let capacity = per_segment * SEGMENT_COUNT as u64;

        // A batch can start partway through a segment. With fixed-size records,
        // these offsets repeat after at most per_segment batches.
        let batches = self.messages.div_ceil(self.batch);
        for i in 0..batches.min(per_segment) {
            let start = i * self.batch;
            let count = self.batch.min(self.messages - start);
            let available = capacity - start % per_segment;
            if count > available {
                return Err(format!(
                    "batch starting at sequence {start} exceeds retention: {count} records, {available} available. Reduce batch or payload_bytes"
                ));
            }
        }
        Ok(())
    }
}

fn receive(rx: &mut LinkRx) -> Result<Notification, Box<dyn Error>> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match rx.recv_deadline(deadline)? {
            Some(Notification::Unschedule) => rx.ready()?,
            Some(notification) => return Ok(notification),
            None => continue,
        }
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    let path = env::args_os()
        .nth(1)
        .ok_or("expected a scenario TOML path")?;
    let scenario: Scenario = toml::from_str(&fs::read_to_string(path)?)?;
    scenario.validate()?;
    let Scenario {
        subscribers,
        messages,
        batch,
        payload_bytes,
    } = scenario;

    let broker = Broker::new(Config {
        router: RouterConfig {
            max_connections: subscribers + 1,
            max_outgoing_packet_count: 100,
            max_segment_size: SEGMENT_BYTES,
            max_segment_count: SEGMENT_COUNT,
            ..Default::default()
        },
        ..Default::default()
    });
    let (mut publisher, _publisher_rx) = broker.link("publisher")?;
    let mut receivers = Vec::new();
    for index in 0..subscribers {
        let (mut tx, mut rx) = broker.link(&format!("subscriber-{index}"))?;
        tx.subscribe("bench/+")?;
        if !matches!(receive(&mut rx)?, Notification::DeviceAck(_)) {
            return Err("expected subscription acknowledgement".into());
        }
        receivers.push(rx);
    }

    let start = Instant::now();
    let mut sent = 0;
    while sent < messages {
        let end = sent + batch.min(messages - sent);
        for sequence in sent..end {
            let mut payload = vec![0; payload_bytes];
            payload[..8].copy_from_slice(&sequence.to_be_bytes());
            publisher.publish(TOPIC, payload)?;
        }
        for rx in &mut receivers {
            for sequence in sent..end {
                let Notification::Forward(forward) = receive(rx)? else {
                    return Err("expected routed publication".into());
                };
                let publish = forward.publish;
                if publish.topic != TOPIC
                    || publish.payload.len() != payload_bytes
                    || publish.payload[..8] != sequence.to_be_bytes()
                {
                    return Err(format!("incorrect delivery at sequence {sequence}").into());
                }
            }
        }
        sent = end;
    }
    let seconds = start.elapsed().as_secs_f64();
    println!(
        "{}",
        serde_json::json!({
            "messages": messages,
            "subscribers": subscribers,
            "batch": batch,
            "payload_bytes": payload_bytes,
            "seconds": seconds,
            "deliveries_per_second": messages as f64 * subscribers as f64 / seconds,
        })
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_batch_larger_than_retention() {
        let mut scenario = Scenario {
            subscribers: 1,
            messages: 10_000,
            batch: 10_000,
            payload_bytes: 1024,
        };
        assert!(
            scenario
                .validate()
                .unwrap_err()
                .contains("exceeds retention")
        );
        scenario.messages = 100;
        assert!(scenario.validate().is_ok());
    }

    #[test]
    fn one_kib_payloads_fill_the_retention_window() {
        // Each segment holds 1,011 records including the topic and header.
        let mut scenario = Scenario {
            subscribers: 1,
            messages: 8_088,
            batch: 4_044,
            payload_bytes: 1024,
        };
        assert!(scenario.validate().is_ok());
        scenario.batch += 1;
        assert!(scenario.validate().is_err());
    }

    #[test]
    fn accounts_for_partly_filled_segments_and_short_final_batches() {
        // Four records per segment, sixteen across the retention window.
        let mut scenario = Scenario {
            subscribers: 1,
            messages: 30,
            batch: 15,
            payload_bytes: SEGMENT_BYTES / 4,
        };
        assert!(scenario.validate().unwrap_err().contains("sequence 15"));
        scenario.messages = 28;
        assert!(scenario.validate().is_ok());
        scenario.batch = 16;
        scenario.messages = u64::MAX;
        assert!(scenario.validate().is_ok());
    }
}
