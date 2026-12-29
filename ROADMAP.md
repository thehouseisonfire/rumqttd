# Broker roadmap

- Extend [server requirement coverage](docs/spec/README.md) for QoS 2,
  retained delivery, session expiry, shared subscriptions and will delay.
- Exercise slow readers beyond retention, concurrent reconnects, and
  connection churn under a process memory limit.
- Measure TCP fan-in, fan-out and latency across protocol versions alongside
  the [local router workloads](benchmarks/README.md).
- Compare the independent v4 and v5 codecs with broker packet fixtures,
  including CONNECT, server-only responses and MQTT 5 properties.
- Evaluate extracting the router once its public connection, session and
  shutdown contracts are covered by tests. Specify restart recovery and
  crash consistency before introducing a file-backed store.
