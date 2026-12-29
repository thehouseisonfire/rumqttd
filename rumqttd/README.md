# rumqttd-next

An embeddable MQTT broker for Rust. Use the `rumqttd` library to run a
broker alongside your application or start the standalone executable.

## Run from the repository root

```sh
cargo run --locked --release -p rumqttd-next -- -c rumqttd/rumqttd.toml
```

The [example configuration](rumqttd.toml) is also embedded in the binary.
Run `rumqttd generate-config` to print it.

## Docker

```sh
./build_rumqttd_docker.sh
docker run --rm -p 1883:1883 -p 1884:1884 rumqttd
```

To supply your own configuration, mount it read-only.

```sh
docker run --rm -p 1883:1883 -p 1884:1884 \
  -v /absolute/path/to/rumqttd.toml:/rumqttd.toml:ro rumqttd -c /rumqttd.toml
```

## TLS

Build with the default Rustls feature for server authentication. To require
client certificates, enable `verify-client-cert` and configure `capath` with
the signing CA. Uncomment the complete `[v4.2]` listener in the example
configuration and set the certificate and private key paths.

```toml
[v4.2.tls]
certpath = "/etc/tls/server.cert.pem"
keypath = "/etc/tls/server.key.pem"
# capath = "/etc/tls/ca.cert.pem"
```

For Docker, mount those files at the paths specified in the configuration.

## Change log filters at runtime

With the HTTP console enabled on port 3030, send a tracing filter as plain text.

```sh
curl -H "Content-Type: text/plain" -d "rumqttd=debug" http://127.0.0.1:3030/logs
```

To match the client ID `pub-001`, use `[{client_id=pub-001}]`.
See the [tracing filter syntax](https://docs.rs/tracing-subscriber/latest/tracing_subscriber/struct.EnvFilter.html#directives).
