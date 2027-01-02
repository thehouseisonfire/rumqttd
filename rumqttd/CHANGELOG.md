# CHANGELOG

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Add `Broker::try_new` and `Router::try_new` for fallible construction and export `BrokerError`.
- Serve pre-bound Tokio listeners through `Server::serve`.
- Add server requirement indexes, published-client interoperability tests and local router workloads.
- Measure TCP latency, fan-in, fan-out, connection churn and slow readers on Linux.

### Changed

- Register network clients asynchronously and grow link queues on demand.
- Allow up to 64 concurrent setups per listener. Apply the connection timeout
  from TCP accept through CONNACK, including TLS, WebSockets and authentication.
- Load TLS credentials once per listener. [Restart the listener](../MIGRATION.md#connection-setup)
  to pick up new credentials.
- Package the broker as `rumqttd-next` and the segmented log as `rumqttd-store-next`.
  The library and executable retain the name `rumqttd`.
- Require Rust 1.89 and use edition 2024. Update the TLS and WebSocket dependencies.
- Grow connection and segment storage on demand and reuse cached subscription matches.
- Use shared MQTT topic helpers and reduce the size of router channel events.

### Removed

- Remove `Router::handle_last_will`. The router now manages Will delivery and cancellation automatically. See the [migration guide](../MIGRATION.md#will-handling-in-embedded-brokers).

### Fixed

- Skip the accept timer when `next_connection_delay_ms` is zero.
- Preserve the existing client and session when a replacement expires or
  is cancelled before the router commits to takeover.
- Stop pending TLS and WebSocket handshakes when the setup deadline expires.
- Send MQTT 5 Session Taken Over even when the router queue is full or the
  old client closes its write half during takeover. Close the old socket
  within one second if a write stalls.
- Ignore stale events after slot reuse and reject stale registration replies
  on local and remote links.
- Batch disconnects when the router queue fills, preserving event order and
  avoiding quadratic cleanup during mass disconnects.
- Check the setup deadline before authentication and at each CONNACK write
  and flush, including rejections and partial writes.
- Apply the new QoS and subscription identifier when a client replaces a
  subscription. Preserve unread messages and outstanding QoS exchanges.
- Keep the QoS granted for each pending retained replay. Retransmit inflight
  publications with the replacement subscription identifier.
- Send each replacement replay after unread publications already in the
  filter log and before publications received after the replacement.
- Keep unrelated QoS 0 traffic flowing when the send window is full, including
  while retained replays or unread live messages wait for an acknowledgement.
- Stop polling shared subscriptions while the selected member is blocked.
  Hand off unread messages when the member advances the group or leaves.
- Wake deferred subscriptions when a blocking retained message expires or
  log eviction removes the last unread record preceding a retained replay.
  Preserve replay order when a subscription downgrade leaves a replay blocked.
- Update parked subscriptions in place when no replay is due. Index large
  queues on demand so repeated replacements preserve wake-up order without
  scanning every subscriber each time.
- Keep scheduled subscriptions in their original queue positions on replacement.
  Index large queues on demand to avoid quadratic work in reverse-order batches.
- Look up retained messages directly for exact topic filters so repeated
  subscriptions avoid scanning unrelated retained topics.
- Stop retained replay selection at the first excess match. Reclaim expired
  retained messages in batches independently of subscription requests.
- Bind outgoing MQTT 5 topic aliases to concrete topics, including wildcard
  deliveries. Restore the full topic name on reconnect.
- [Limit queued retained deliveries](../MIGRATION.md#retained-replay-limit)
  to 4,096 per session. Reject filters that
  would exceed the limit with SUBACK `0x97` on MQTT 5 or `0x80` on MQTT 3.1.1
  while preserving existing subscriptions and accepted replays.
- Replay retained messages on MQTT 3.1.1 resubscription and honor MQTT 5
  Retain Handling on initial and repeated subscriptions. Shared subscriptions
  skip retained replay.
- Cap live and retained deliveries at the lower of published and granted QoS.
- Decode MQTT 5 CONNACK packets through the public protocol codec.
- Honor MQTT 5 Receive Maximum for fresh, retained and retransmitted publications on each connection.
- Keep control responses flowing when the outgoing QoS window is full.
- Preserve message expiry across QoS 2 handshakes, retained reads and session resumption.
- Advance shared subscriptions past expired records so live messages can still be delivered.
- Restore subscriptions, identifiers and pending QoS exchanges when resuming sessions.
- Keep shared deliveries with the selected subscriber and preserve the group cursor across disconnects.
- Remove only the requested subscriptions and send one UNSUBACK per request.
- Apply the bridge timeout to TCP and TLS setup and start the PINGRESP timeout after writing PINGREQ.
- Deliver MQTT 5 publications, retained messages and Wills to MQTT 3.1.1 subscribers without encoding properties.
- Honor MQTT 5 session expiry independently of Clean Start and apply DISCONNECT changes to delayed Wills.
- Reserve local bridge capacity before subscribing upstream and release it on rejected or timed-out handshakes.
- Reconnect and resubscribe after bridge acknowledgement write failures while local MQTT listeners continue serving clients.
- Release cancelled remote and bridge registrations without disconnecting clients that reused their slots.
- Keep delayed Wills in the shared router so they survive listener shutdown and can be cancelled by session resumption.
- Report router termination and unexpected worker exits as broker failures, even without metrics.
- Reject Rustls `capath` when client certificate verification is unavailable.
- Report invalid limits, unavailable TLS backends and listener bind failures during startup.
- Reject late MQTT packets even when a pending or interrupted read has bytes ready at the keepalive deadline.
- Release bound ports on startup failure and report worker errors and panics regardless of listener order.
- Run each Prometheus exporter with its own recorder and Tokio runtime, independent of the embedding application.
- Serve console requests without consuming an MQTT connection slot.
- Prevent rejected local sends from leaving packets queued and let async sends wait for capacity without blocking the runtime.
- Allow either metrics timer to run on its own.
- Preserve retained messages when an empty PUBLISH or Will has RETAIN clear.
- Flush MQTT 5 protocol errors before closing when a client sends DISCONNECT in the same batch.
- Encode reason-only MQTT 5 DISCONNECT packets without a trailing byte.
- Reject router benchmark batches that would expire unread records.
- Build both TLS backends together on systems where AWS-LC also provides `libcrypto`.
- Count empty records toward segment retention in `rumqttd-store-next`.
- Stop reading at MQTT DISCONNECT and avoid a second router disconnect on socket close.
- Release the router thread when its final external sender is dropped.
- Match topic names beginning with a multibyte UTF-8 character without slicing inside a character.
- Enable Rustls and the X.509 parser when selecting certificate verification.

---

## [rumqttd 0.20.0] - 25-10-2025

### Added
- Assign random identifier to clients connecting with empty client id.
- `Unsubscribe` with `local::LinkTx`.

### Changed
- Public re-export `Strategy` for shared subscriptions
- Public export `Server` and `LinkType` so Server can be spawned on custom (or global) tokio runtime
- Peer initiated disconnects logged as info rather than error.
- External authentication function must be async
- Update `tokio-rustls` to `0.25.0`, `rustls-webpki` to `0.102.1`, `tokio-native-tls` to `0.3.1` and
  `rust-pemfile` to `2.0.0`.
- Export `Forward` from root.

### Deprecated

### Removed

### Fixed
- MQTT keep alive interval
- Change default network keep alive interval from `Duration::ZERO` to `Duration::MAX`.
- record client id for remote link's span
- session present flag in connack
- Make write method return the number of bytes written correctly everywhere
- `ConnectionSettings` can be manually created
- Clippy error from time for toolchain >1.80.0

### Security
- Implement constant-time password comparison in authentication logic
---

## [rumqttd 0.19.0] - 12-12-2023

### Added
- Log warning if websocket config is getting ignored
- Add support for ECC keys when configuring TLS in rumqttd
- Support for external authentication with custom function

### Changed
- Console endpoint /config prints Router Config instead of returning console settings
- v4 config is optional, user can specify v4 and/or v5 config
- websocket feature is enabled by default
- console configuration is optional
- rustls client auth is featured gated behind "verify-client-cert" ( disabled by default ).

### Deprecated
- "websockets" feature is removed in favour of "websocket"

### Removed

### Fixed

### Security
- Update tungstenite and dependencies to fix [CVE](https://rustsec.org/advisories/RUSTSEC-2023-0065).

---

## [rumqttd 0.18.0] - 12-09-2023

### Added
- Will delay interval for MQTTv5 (#686)

### Changed
- Non-consuming builder pattern for constructing Connection

### Deprecated

### Removed
- Link and its implementation which were deprecated.

### Fixed
- Will Messages
- Retained Messages
- Publish properties in QoS2 publish

### Security
- Remove dependency on webpki. [CVE](https://rustsec.org/advisories/RUSTSEC-2023-0052)

---

## [rumqttd 0.17.0] - 15-08-2023

### Added
- Subscription IDs in v5 publish packets (#632)
- Shared Subscriptions with configurable strategies (#668)
- Bump dependencies to latest (#666)

### Changed

### Deprecated

### Removed

### Fixed

### Security

---

## [rumqttd 0.16.0] - 24-07-2023

### Added
- QoS2 support (#604)
- Support for Websocket connections (#633)
- LinkBuilder for constructing LinkRx/LinkTx (#659)
- Ability to configure segment size individually (#602)

### Changed

### Deprecated
- Link and its implementation, use LinkBuilder instead

### Removed

### Fixed
- Include reason code for UnsubAck in v5

### Security

---

## [rumqttd 0.15.0] - 30-05-2023

### Added
- Support for topic alias and message expiry in v5 (#616)

### Changed
- Certificate paths configured in config file are checked during startup and throws a panic if it is not valid. (#610)

### Deprecated

### Removed

### Fixed
- MQTTv5: Read the Unsubscribe package in match arms (#625)

### Security

---

## [rumqttd 0.14.0] - 31-03-2023

### Added
- `PrometheusSetting` now takes `listen` to specify listener address instead of default `127.0.0.1`. Do not use `listen` and `port` together.

### Deprecated
- `PrometheusSetting`'s `port` will be removed in favour of `listen`.

### Removed
- **Breaking:** Remove retained messages and lastwill features


## [rumqttd 0.13.0] - 08-03-2023

- No change, only version bump

## [rumqttd 0.12.7] - 04-03-2023

### Changed
- Re-design meters and alerts (#579)

## [rumqttd 0.12.6] - 14-02-2023

### Added
- Print version number with `--version` cli flag (#578)

## [rumqttd 0.12.5] - 07-02-2023

### Changed
- `structopt` is in maintainance mode, we now use `clap` instead (#571)

### Fixed
- Use `error` instead of `debug` to log message related to duplicate client_id (#572)

## [rumqttd 0.12.4] - 01-02-2023

### Fixed
- Client id with tenant prefix should be set globally (#564)

## [rumqttd 0.12.3] - 23-01-2023

### Added
- Add one way bridging support via BridgeLink (#558)

### Changed
- Restructure AlertsLink and MetersLink to support writing to Clickhouse (#557)

## [rumqttd 0.12.2] - 16-01-2023

### Added
- Add AlertLink to get alerts about router events (#538)
- Add basic username and password authentication (#553)

### Changed
- Don't allow client's with empty client_id (#546)
- Disconnect existing client on a new connection with similar client_id (#546)
- Skip client certificate verification when using native-tls because it doesn't support it (#550)


---

Old changelog entries can be found at [CHANGELOG.md](../CHANGELOG.md)
