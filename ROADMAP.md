# Broker roadmap

- Extend [server requirement coverage](docs/spec/README.md) for QoS 2,
  retained delivery, session expiry, shared subscriptions and will delay.
- Extend the [TCP workloads](benchmarks/README.md) to persistent reconnects
  under a process memory limit and compare QoS 1 and 2 latency with the
  [QoS 0 baseline](benchmark-results/README.md).
- Compare the independent v4 and v5 codecs with broker packet fixtures,
  including CONNECT, server-only responses and MQTT 5 properties.
- Evaluate extracting the router once its public connection, session and
  shutdown contracts are covered by tests. Specify restart recovery and
  crash consistency before introducing a file-backed store.
