# rumqttd-next

`rumqttd-next` is a standalone fork of [Bytebeam’s rumqttd](https://github.com/bytebeamio/rumqtt/tree/main/rumqttd),
an embeddable MQTT broker written in Rust. The Cargo package is `rumqttd-next`. The library and
executable are named `rumqttd`. Builds require Rust 1.89 or newer.

## Run from source

From the repository root, run `cargo run --locked -p rumqttd-next -- -c rumqttd/rumqttd.toml`.
The example configuration listens on port 1883 for MQTT 3.1.1 and port 1884 for MQTT 5.

Run `cargo test --locked --workspace` to test the checkout.

- [Broker configuration, Docker, and TLS](rumqttd/README.md)
- [Client interoperability and embedding](docs/recipes/README.md)
- [Broker architecture](docs/design.md) and [in-memory store](rumqttd-store/README.md)
- [MQTT server requirements](docs/spec/README.md)
- [TCP and router benchmarks](benchmarks/README.md) and [baseline results](benchmark-results/README.md)
- [Migration from upstream](MIGRATION.md) and [roadmap](ROADMAP.md)
- [Changelog](CHANGELOG.md)
- [Contributing](CONTRIBUTING.md) and [code of conduct](docs/CoC.md)

The project is distributed under the [Apache License 2.0](LICENSE).
