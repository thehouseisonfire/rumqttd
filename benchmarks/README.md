# Broker benchmarks

Run from the workspace root.

```sh
cargo run --locked --release -p benchmarks --bin routernxn -- benchmarks/scenarios/roundtrip.toml
cargo run --locked --release -p benchmarks --bin routernxn -- benchmarks/scenarios/fanout.toml
```

[routernxn](src/main.rs) measures local QoS 0 routing. It waits for each subscription
acknowledgement, publishes one batch, and checks the topic, size and sequence
at every subscriber before sending the next batch. Timing includes payload
allocation and validation. TCP, TLS and startup are outside the measurement.

Each filter retains four 1 MiB segments. Before starting the broker, the
harness checks that every batch fits until subscribers drain it. A batch
starting partway through a segment has less room. Reduce `batch` or
`payload_bytes` if the harness reports that a batch exceeds retention.

The [roundtrip](scenarios/roundtrip.toml) workload waits for every delivery.
The [fanout](scenarios/fanout.toml) workload counts four deliveries per publish.
Use identical profiles, hardware and scenarios for comparisons. Record the
commit, toolchain, warmups and individual samples alongside the results.

On Linux, run `bash scripts/test-low-memory.sh` for a longer fan-out run under
a 256 MiB address-space limit. The process prints peak resident memory in KiB.
The limit covers the workload process, including its embedded broker.

[simplerouter](simplerouter/) is a separate comparison implementation.

## TCP workloads

On Linux, the [runner](../scripts/bench-tcp.py) starts a fresh broker process
for each sample and MQTT version. The [Rust driver](src/bin/tcp/main.rs)
connects over IPv4 loopback. The runner uses Python 3.10+ and Linux `/proc`
to identify the child listener and measure broker memory.

```sh
cargo build --locked --release -p rumqttd-next --bin rumqttd -p benchmarks --bin tcp
python3 scripts/bench-tcp.py --mode smoke
python3 scripts/bench-tcp.py --repeats 3 > target/tcp.jsonl
python3 scripts/bench-tcp.py --mode churn > target/churn.jsonl
```

For a comparison, install the `mosquitto` broker on PATH and build the original
broker at the fork point in a separate directory. Both comparison flags are
optional. Pass `--broker` and `--driver` to override the release binary paths.

```sh
base=$(mktemp -d)
git archive e886a78 | tar -x -C "$base"
cargo build --manifest-path "$base/Cargo.toml" --locked --release -p rumqttd --bin rumqttd --target-dir "$base/target"
python3 scripts/bench-tcp.py --upstream "$base/target/release/rumqttd" --mosquitto --repeats 6 > target/comparison.jsonl
```

Each JSON line contains one broker, protocol and repeat. Broker order rotates
after every repeat. All brokers use clean sessions, plaintext TCP and the same
256-byte QoS 0 payloads. Both Rust brokers use four 256 KiB segments, a
256-connection limit and zero configured delay between accepts. Mosquitto
uses its default queues with persistence disabled. Queue limits differ, so
the slow reader's loss count describes each configuration.

| Phase | Full workload per sample |
| --- | --- |
| Churn | Connect 128 clients concurrently, subscribe each, verify a broadcast, disconnect through EOF and repeat five times with the same IDs |
| Warmup | Deliver 256 messages in batches of 16, excluded from the traffic results |
| Round trip | One publisher and one subscriber, 1,024 single-message batches |
| Fan-in | Four publishers, 32 messages each per batch, one subscriber |
| Fan-out | One publisher, 128 messages per batch, four subscribers |
| Stalled reader | Same publisher batch, one fast reader and one additional reader with an 8 KiB requested receive buffer |

The last three phases each use 256 batches. The driver waits for SUBACK
before sending and checks topic, payload, publisher sequence and delivery
count for each fast reader before advancing. The slow reader pauses for all
8 MiB of payloads, then resumes reading. Once 100 ms pass without another
delivery, the publisher sends a fresh marker. The reader must receive it.
Its earlier sequence may have gaps but must advance in order. The driver
reports these gaps separately and excludes the slow reader's drain time
and deliveries from throughput.

`--mode smoke` reduces churn to two rounds of eight connections and uses
four batches for each bulk phase. CI checks correctness without performance
thresholds. `--mode churn` extends the full profile to 50 rounds in one
broker process per protocol. A sample has a 90-second driver deadline.

### Reading the measurements

- Connection rate divides completed connections by the time from opening
  each group of sockets through its last successful CONNACK. Subscription
  and disconnect time are excluded.
- `idle_kib`, `active_kib` and `after_kib` sample broker RSS each round
  after CONNECT, verified delivery and disconnect respectively. First-round
  per-connection estimates subtract the baseline with the probe publisher
  connected. `settled_kib` samples again 250 ms after the last group closes.
  RSS includes allocator retention and shared pages.
- Throughput includes encoding, socket I/O, decoding and verification.
  P50, P95 and P99 use nearest rank over individual deliveries, measured
  in microseconds from payload construction through decode. These include
  batch assembly and client scheduling. The single-threaded driver requests
  TCP_NODELAY and Linux TCP_QUICKACK. This closed-loop workload can be
  limited by the client or host and does not measure broker saturation.
