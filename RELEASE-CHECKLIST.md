# Broker release checklist

- [ ] Confirm package versions, repository URLs, license, and author metadata.
- [ ] Check the store dependency version in `rumqttd/Cargo.toml`.
- [ ] Update the [changelog](rumqttd/CHANGELOG.md) and [migration guide](MIGRATION.md).
- [ ] Run stable CI, the Rust 1.89 check, feature matrix and dependency audit.
- [ ] Run the [Mosquitto recipe](docs/recipes/README.md) and [memory test](benchmarks/README.md).
- [ ] Inspect package contents with `cargo package --list -p rumqttd-store-next`
      and `cargo package --list -p rumqttd-next`.
- [ ] Verify the store package before publishing the broker that depends on it.
- [ ] Build the Docker image and check `rumqttd --version` and `generate-config`.
- [ ] Confirm the release target repository and tag format `rumqttd-next-X.Y.Z`
      before triggering the binary release workflow.
