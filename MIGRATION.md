# Migrating from upstream rumqttd 0.20.0

Use Rust 1.89 or later. The workspace uses edition 2024 and resolver 3.
For an application next to this checkout, depend on the broker with a local path.

```toml
[dependencies]
rumqttd = { package = "rumqttd-next", path = "../rumqttd/rumqttd" }
```

Imports such as `use rumqttd::Broker;` and the `rumqttd` executable retain
their existing names. Use `-p rumqttd-next` in Cargo commands. The version
remains 0.20.0 during development of the fork. The broker depends on the
sibling `rumqttd-store-next` package for its in-memory logs.

The default features are `use-rustls` and `websocket`. Rustls now uses
AWS-LC. Install a C toolchain, CMake and Perl for source builds.
`verify-client-cert` enables Rustls and the X.509 parser.

On Linux, `--features use-native-tls` with the defaults enabled builds both
backends. Cargo builds OpenSSL from source for this combination so AWS-LC's
`libcrypto` cannot shadow the OpenSSL library. This requires Make and Perl
and adds time to a clean build. To use system OpenSSL alone, build with
`--no-default-features --features use-native-tls`. Add `websocket` if needed.
Windows and Apple targets continue to use their platform TLS backends.

The [example configuration](rumqttd/rumqttd.toml) continues to use separate
MQTT 3.1.1 and MQTT 5 listeners. Run the
[cross-version recipe](docs/recipes/README.md) after migrating.
