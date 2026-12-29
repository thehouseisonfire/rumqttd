# Running the broker

From the repository root, start the broker with its [example configuration](../../rumqttd/rumqttd.toml).

```sh
cargo run --locked -p rumqttd-next -- -c rumqttd/rumqttd.toml -v
```

The example binds TCP listeners to all interfaces. For a local-only run,
generate a configuration with `cargo run --locked -p rumqttd-next -- generate-config > local.toml`
and change the listen addresses to `127.0.0.1` before starting with `-c local.toml`.

## Cross-version delivery

Start the MQTT 5 subscriber and wait for SUBACK in its debug output.

```sh
mosquitto_sub -d -h 127.0.0.1 -p 1884 -V mqttv5 -t 'demo/+' -q 1 -C 1
```

Publish from a second terminal using MQTT 3.1.1.

```sh
mosquitto_pub -h 127.0.0.1 -p 1883 -V mqttv311 -t demo/status -q 1 -m online
```

The subscriber prints `online` and exits. The [protocol tests](../../rumqttd/tests/protocol.rs)
exercise both directions and include a separate Mosquitto retained-message test.

## Embedding

The [single-node example](../../rumqttd/examples/singlenode.rs) demonstrates
`Broker::new` and local links. The [test fixture](../../rumqttd/tests/support/mod.rs)
shows how to serve two pre-bound listeners on an existing Tokio runtime.
See the [broker guide](../../rumqttd/README.md) for Docker and TLS.
