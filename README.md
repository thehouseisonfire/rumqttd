# rumqttd-next

`rumqttd-next` is a standalone continuation of `rumqttd`, an embeddable MQTT broker
written in Rust. This checkout builds the `rumqttd` library and executable.

## Run from source

From the repository root, run `cargo run --locked -p rumqttd -- -c rumqttd/rumqttd.toml`.
The example configuration listens on port 1883 for MQTT 3.1.1 and port 1884 for MQTT 5.

Run `cargo test --locked --workspace` to test the checkout.

- [Broker configuration, Docker, and TLS](rumqttd/README.md)
- [Broker architecture](rumqttd/architecture.md)
- [Changelog](CHANGELOG.md)
- [Contributing](CONTRIBUTING.md) and [code of conduct](docs/CoC.md)

The project is distributed under the [Apache License 2.0](LICENSE).
