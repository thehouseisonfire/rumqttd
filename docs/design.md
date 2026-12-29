# Broker design

```text
MQTT 3.1.1 / MQTT 5 listeners
            │
     Network + RemoteLink       embedded LinkTx / LinkRx
            │                           │
            └────────── Router ─────────┘
                          │
             subscription filter logs
                          │
              in-memory segments
```

[Broker](../rumqttd/src/server/broker.rs) creates one router thread. Each
configured listener runs on a Tokio runtime. An application using its own
runtime can bind a listener and pass it to `Server::serve`. Dropping that
future stops accepts. Active connections have their own tasks.

[Network](../rumqttd/src/link/network.rs) buffers frames. The v4 and v5
codecs convert bytes to a common [Packet](../rumqttd/src/protocol/mod.rs).
A [remote link](../rumqttd/src/link/remote.rs) registers with the router,
then alternates socket reads and router notifications. Embedded links
exchange packets directly with the same router.

The [router](../rumqttd/src/router/routing.rs) owns session state, retained
messages and subscriptions. Connections share packet buffers with the router.
A bounded channel carries events. Registration owns a boxed connection and
its buffers so routine wakeups fit in small channel entries. The thread
exits when all senders have gone away.

The [scheduler](../rumqttd/src/router/scheduler.rs) tracks read cursors.
When a subscriber catches up, its requests wait for a new append. When its
outgoing buffer fills, the router signals `Unschedule`. Consumers call
`ready()` or `wake().await` after draining. See the
[backpressure test](../rumqttd/tests/backpressure.rs).

[DataLog](../rumqttd/src/router/logs.rs) maps filters to
[segmented logs](../rumqttd-store/README.md). Each log has its own retention
window. A slow reader can fall behind that window. Segment limits cover a
single filter and the size estimate excludes publish properties. Sessions,
retained messages, and logs live in process memory.

The [original architecture notes](../rumqttd/architecture.md) describe the
upstream design and terminology.
