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
