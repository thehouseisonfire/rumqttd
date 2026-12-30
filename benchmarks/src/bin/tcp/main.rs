//! Closed-loop TCP measurements against a separate broker process.
mod peer;

use futures_util::future::try_join_all;
use peer::Peer;
use rumqttd::protocol::{Protocol, v4::V4, v5::V5};
use serde_json::{Value, json};
use std::{
    env, fs,
    net::SocketAddr,
    time::{Duration, Instant},
};
use tokio::time::timeout;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

struct Bench<P> {
    addr: SocketAddr,
    codec: P,
    pid: u32,
}

fn percentile(sorted: &[u64], percent: usize) -> f64 {
    sorted[(sorted.len() * percent).div_ceil(100) - 1] as f64 / 1000.0
}

impl<P: Protocol + Clone> Bench<P> {
    fn rss(&self) -> Result<i64> {
        let status = fs::read_to_string(format!("/proc/{}/status", self.pid))?;
        let value = status
            .lines()
            .find_map(|line| line.strip_prefix("VmRSS:"))
            .and_then(|field| field.split_whitespace().next())
            .ok_or("missing VmRSS")?;
        Ok(value.parse()?)
    }

    async fn connect(&self, prefix: &str, count: usize) -> Result<Vec<Peer<P>>> {
        try_join_all((0..count).map(|i| {
            Peer::connect(
                self.addr,
                self.codec.clone(),
                format!("{prefix}-{i}"),
                false,
            )
        }))
        .await
    }

    async fn churn(&self, count: usize, rounds: usize) -> Result<Value> {
        let mut connecting = Duration::ZERO;
        let mut idle = Vec::new();
        let mut active = Vec::new();
        let mut after = Vec::new();
        let mut publisher =
            Peer::connect(self.addr, self.codec.clone(), "probe".into(), false).await?;
        let baseline = self.rss()?;
        for round in 0..rounds {
            let start = Instant::now();
            let mut peers = self.connect("churn", count).await?;
            connecting += start.elapsed();
            idle.push(self.rss()?);
            try_join_all(peers.iter_mut().map(Peer::subscribe)).await?;
            publisher.publish(0, round, start)?;
            publisher.flush().await?;
            for peer in &mut peers {
                let (source, seq, _) = peer.receive(start).await?;
                if (source, seq) != (0, round) {
                    return Err("unexpected churn probe".into());
                }
            }
            active.push(self.rss()?);
            try_join_all(peers.into_iter().map(Peer::disconnect)).await?;
            after.push(self.rss()?);
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
        let settled = self.rss()?;
        publisher.disconnect().await?;
        Ok(json!({
            "connections_per_round": count,
            "connections_per_s": (count * rounds) as f64 / connecting.as_secs_f64(),
            "baseline_kib": baseline, "idle_kib": idle, "active_kib": active, "after_kib": after, "settled_kib": settled,
            "first_idle_kib_per_connection": (idle[0] - baseline) as f64 / count as f64,
            "first_active_kib_per_connection": (active[0] - baseline) as f64 / count as f64,
        }))
    }

    async fn traffic(
        &self,
        sources: usize,
        readers: usize,
        batches: usize,
        batch: usize,
        stall: bool,
    ) -> Result<Value> {
        let mut publishers = self.connect("pub", sources).await?;
        let mut subscribers = self.connect("sub", readers).await?;
        try_join_all(subscribers.iter_mut().map(Peer::subscribe)).await?;
        let slow = if stall {
            let mut peer =
                Peer::connect(self.addr, self.codec.clone(), "slow".into(), true).await?;
            peer.subscribe().await?;
            Some(peer)
        } else {
            None
        };

        let total = sources * batch * batches;
        let mut samples = vec![Vec::with_capacity(total); readers];
        let mut expected = vec![vec![0; sources]; readers];
        let start = Instant::now();
        for n in 0..batches {
            for (source, publisher) in publishers.iter_mut().enumerate() {
                for seq in n * batch..(n + 1) * batch {
                    publisher.publish(source, seq, start)?;
                }
            }
            try_join_all(publishers.iter_mut().map(Peer::flush)).await?;
            try_join_all(
                subscribers
                    .iter_mut()
                    .zip(&mut samples)
                    .zip(&mut expected)
                    .map(|((peer, times), next)| async move {
                        for _ in 0..sources * batch {
                            let (source, seq, latency) = peer.receive(start).await?;
                            if next.get(source) != Some(&seq) {
                                return Err(format!(
                                    "unexpected source {source} sequence {seq}, expected {next:?}"
                                )
                                .into());
                            }
                            next[source] += 1;
                            times.push(latency);
                        }
                        if next.iter().any(|&seq| seq != (n + 1) * batch) {
                            return Err("wrong delivery count per publisher".into());
                        }
                        Result::Ok(())
                    }),
            )
            .await?;
        }
        let seconds = start.elapsed().as_secs_f64();
        let mut latencies: Vec<_> = samples.into_iter().flatten().collect();
        latencies.sort_unstable();
        let mut result = json!({
            "publishers": sources, "subscribers": readers, "batch_per_publisher": batch,
            "publications": total, "seconds": seconds, "publications_per_s": total as f64 / seconds,
            "deliveries_per_s": latencies.len() as f64 / seconds,
            "p50_us": percentile(&latencies, 50), "p95_us": percentile(&latencies, 95),
            "p99_us": percentile(&latencies, 99),
        });
        try_join_all(subscribers.into_iter().map(Peer::disconnect)).await?;
        if let Some(mut slow) = slow {
            // A saturated broker may also drop a QoS 0 marker. Start draining
            // before probing for recovery. A quiet period only triggers the
            // probe, and cannot itself count as successful recovery.
            let mut received = 0;
            let mut next = 0;
            let mut probing = false;
            loop {
                let (source, seq, _) = if probing {
                    slow.receive(start).await?
                } else {
                    match timeout(Duration::from_millis(100), slow.receive(start)).await {
                        Ok(message) => message?,
                        Err(_) => {
                            publishers[0].publish(0, total, start)?;
                            publishers[0].flush().await?;
                            probing = true;
                            continue;
                        }
                    }
                };
                if source != 0 || seq < next || seq > total || (seq == total && !probing) {
                    return Err("invalid slow reader sequence".into());
                }
                if seq == total {
                    break;
                }
                received += 1;
                next = seq + 1;
            }
            slow.disconnect().await?;
            result["slow_skipped"] = json!(total - received);
        }
        try_join_all(publishers.into_iter().map(Peer::disconnect)).await?;
        Ok(result)
    }

    async fn run(&self, mode: &str) -> Result<Value> {
        let (count, rounds, batches) = match mode {
            "smoke" => (8, 2, 4),
            "full" => (128, 5, 256),
            "churn" => (128, 50, 256),
            _ => return Err("expected smoke, full or churn".into()),
        };
        let churn = self.churn(count, rounds).await?;
        self.traffic(1, 1, 16, 16, false).await?;
        let roundtrip = self.traffic(1, 1, batches * 4, 1, false).await?;
        let fan_in = self.traffic(4, 1, batches, 32, false).await?;
        let fan_out = self.traffic(1, 4, batches, 128, false).await?;
        let stalled = self.traffic(1, 1, batches, 128, true).await?;
        Ok(json!({
            "payload_bytes": peer::PAYLOAD, "churn": churn, "roundtrip": roundtrip,
            "fan_in": fan_in, "fan_out": fan_out, "stalled": stalled,
        }))
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let [version, address, pid, mode]: [String; 4] = env::args()
        .skip(1)
        .collect::<Vec<_>>()
        .try_into()
        .map_err(|_| "usage: tcp v4|v5 ADDRESS PID smoke|full|churn")?;
    let addr = address.parse()?;
    let pid = pid.parse()?;
    let result = timeout(Duration::from_secs(90), async {
        match version.as_str() {
            "v4" => {
                Bench {
                    addr,
                    pid,
                    codec: V4,
                }
                .run(&mode)
                .await
            }
            "v5" => {
                Bench {
                    addr,
                    pid,
                    codec: V5,
                }
                .run(&mode)
                .await
            }
            _ => Err("expected v4 or v5".into()),
        }
    })
    .await??;
    println!("{result}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nearest_rank_reports_microseconds() {
        let values: Vec<_> = (1..=100).map(|n| n * 1000).collect();
        assert_eq!(percentile(&values, 50), 50.0);
        assert_eq!(percentile(&values, 95), 95.0);
        assert_eq!(percentile(&values, 99), 99.0);
        assert_eq!(percentile(&[1500], 99), 1.5);
    }
}
