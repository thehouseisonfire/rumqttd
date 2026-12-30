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

## Published client interoperability

Run these commands at the repository root. The tests start private loopback
listeners on OS-assigned ports. No running broker or client checkout is needed.

```sh
cargo test --locked -p rumqttd-next --test interop
# Also requires mosquitto_pub and mosquitto_sub on PATH.
cargo test --locked -p rumqttd-next --test protocol mosquitto_retained_roundtrip -- --ignored
```

The [client suite](../../rumqttd/tests/interop.rs) uses the published
`rumqttc-v4-next` and `rumqttc-next` crates as development dependencies.
For each combination of publisher and subscriber versions it verifies all
nine pairs of publication and subscription QoS. It also exercises offline
delivery to resumed sessions, a retained status followed by a Will, and a
manual acknowledgement with MQTT 5 Receive Maximum set to one. The MQTT 5
reconnect opts into broker-only resumption because the test creates a fresh
client without a local session store.

With the default features, a Rustls MQTT 5 publisher reaches an MQTT 3.1.1
WebSocket subscriber. The test trusts an ephemeral loopback certificate and
removes its files afterward. It exercises server authentication and skips
builds that require client certificates. The Mosquitto CLI test checks
same-version retained delivery at QoS 1 and both cross-version paths at QoS 2.

## Embedding

The [single-node example](../../rumqttd/examples/singlenode.rs) demonstrates
`Broker::new` and local links. The [test fixture](../../rumqttd/tests/support/listeners.rs)
shows how to serve two pre-bound listeners on an existing Tokio runtime.
See the [broker guide](../../rumqttd/README.md) for Docker and TLS.
