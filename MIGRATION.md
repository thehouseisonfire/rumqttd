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
`verify-client-cert` enables Rustls and the X.509 parser. A Rustls listener
with `capath` now requires this feature. Earlier builds could ignore the CA
and accept connections without verifying client certificates. For mutual TLS,
enable `verify-client-cert` and set `capath` to a valid CA certificate on
each Rustls listener. For server-only TLS, omit `capath` and leave the feature
disabled.

On Linux, `--features use-native-tls` with the defaults enabled builds both
backends. Cargo builds OpenSSL from source for this combination so AWS-LC's
`libcrypto` cannot shadow the OpenSSL library. This requires Make and Perl
and adds time to a clean build. To use system OpenSSL alone, build with
`--no-default-features --features use-native-tls`. Add `websocket` if needed.
Windows and Apple targets continue to use their platform TLS backends.

## Startup and configuration

Use `Broker::try_new(config)?` or `Router::try_new(id, config)?` to handle invalid
router limits. The existing `new` constructors panic on invalid limits, including
overrides for filters that have no subscribers yet. Set positive connection and
outgoing packet limits. Each log needs at least one segment of at least 1024 bytes.

Local links work without a network listener. Calling `Broker::start` requires
at least one enabled MQTT listener. Set positive values for
`connection_timeout_ms`, `max_payload_size`, `max_inflight_count` and any
configured metrics intervals. Bridges require a positive `ping_delay` and QoS
0, 1 or 2. A TLS listener needs the matching backend and valid credentials.

The CLI exits unsuccessfully if configuration or listener setup fails. Embedded
callers can handle `BrokerError` from `Broker::start` or `Server::serve`.
`Broker::start` blocks its calling thread. Use a dedicated thread if other
tasks must keep running on the caller's runtime. If setup fails, the broker
releases its listeners before returning and you can retry on the same broker.
A fatal worker error, an unexpected worker exit or router termination stops
the other workers and returns an error. After router termination, construct a
new broker. A lost upstream connection causes the bridge to reconnect and
resubscribe while local listeners keep serving clients. The bridge now
reserves a local connection after CONNACK and before SUBSCRIBE. A positive
`bridge.connections.connection_timeout_ms` sets a time limit for establishing
the transport, including TCP and any TLS handshake. CONNECT and SUBSCRIBE
each get a fresh timeout for their request and acknowledgement. Zero leaves
these waits unbounded. The PINGRESP timeout starts after the PINGREQ write
completes.

Each broker exports its own router gauges on its configured Prometheus
address. Applications that relied on the broker installing a process-wide
metrics recorder should install their own recorder for application metrics.
The console no longer counts toward `max_connections`.

## Connection setup

Set `next_connection_delay_ms = 0` on each listener where you want unpaced
accepts. A zero value previously still waited on the Tokio timer after
each accept. Positive values still pause the listener after spawning each
setup task. The sample configuration keeps its 1 ms delay.

Each listener now runs up to 64 concurrent setups. Additional sockets wait
in the operating system's backlog. This limit is independent of the router's
`max_connections`. The listener's `connection_timeout_ms` now covers all
setup work from TCP accept through the CONNACK flush, including TLS,
WebSocket negotiation, authentication and router registration. Allow time
for those steps when choosing the timeout.

Listeners load TLS credentials once at startup. Restart the listener or
broker to apply changes to certificates, keys or trust roots. Replacing a
file on disk no longer changes the credentials for the next connection.

By default, when a new connection takes over an active client ID, the
broker allows up to one second for the previous MQTT 5 connection to
finish any outstanding write and flush DISCONNECT with reason `0x8E`.
It then closes the old connection even if the peer has stopped reading.
An existing MQTT 3.1.1 connection closes immediately without a DISCONNECT.
The replacement does not wait for the old connection to close.

## Will handling in embedded brokers

`Router::handle_last_will` has been removed. Remove calls to this method and
any timers that invoked it. The router takes ownership of the Will at
registration. It handles unexpected connection loss, session takeover,
delayed publication and cancellation on resumption. A normal DISCONNECT
discards the Will.

For a local link, supply the Will through `LinkBuilder::last_will` and
`LinkBuilder::last_will_properties`. Send a DISCONNECT packet through
`LinkTx::send` to end the link explicitly. Dropping one half of a local
link does not end the registration.

## Retained replay limit

Each session can now queue up to **4,096 pending retained deliveries** across
all filters. Each requested replay counts separately. A wildcard matching
4,097 retained messages fails even on an idle session. If a replay would
exceed the remaining capacity, the broker rejects that filter in full and
leaves any existing subscription and earlier replays intact.

Check each SUBACK result for `0x80` (MQTT 3.1.1) or `0x97` (MQTT 5, Quota
Exceeded). For embedded links, a successful `LinkTx::subscribe` only queues
the request. Read the SUBACK from `LinkRx` and check for
`SubscribeReasonCode::QuotaExceeded`.

Split broad wildcards into narrower, non-overlapping filters and let each
replay drain before requesting the next. Filters in one SUBSCRIBE share the
same budget. On MQTT 5, set Retain Handling to `2` to skip retained messages
or `1` to request them only for new subscriptions.

## MQTT 5 sessions

Set Session Expiry Interval on CONNECT to keep subscriptions after disconnect.
Omitting it now ends the session when the connection closes, even with Clean
Start clear. Clean Start controls whether to resume an existing session.
Use `0xFFFFFFFF` for a session with no expiry. Session state is held in memory.

A client can revise a nonzero expiry on DISCONNECT. With reason `0x04`, the
broker publishes the Will when its delay elapses or the session ends,
whichever comes first. Resuming the session before then cancels the Will.
Resuming a session restores subscription identifiers, shared memberships
and pending QoS exchanges. The broker keeps unacknowledged outbound
publications with their original packet identifiers in memory, independently
of log rotation. Topic aliases last only for the network connection.
MQTT 3.1.1 clients continue to use Clean Session.

## MQTT 5 flow control and message expiry

Set a positive Receive Maximum on CONNECT to limit outstanding QoS 1 and
2 publications. The broker rejects zero with CONNACK reason `0x82`. Each
connection gets a fresh send quota, even when resuming a session. If a
client reconnects with a smaller limit, acknowledge retransmissions as
they arrive so the broker can send the rest. Control responses continue
while the quota is exhausted.

Message Expiry Interval starts when the broker receives the publication.
Waiting for PUBREL or resuming a session does not restart the interval.
Expired messages cannot begin delivery. An exchange that already started
still completes, with zero remaining lifetime on a retransmitted PUBLISH
after expiry.

The [example configuration](rumqttd/rumqttd.toml) continues to use separate
MQTT 3.1.1 and MQTT 5 listeners. Run the
[cross-version recipe](docs/recipes/README.md) after migrating.
