# MQTT connection admission on 2026-12-30

**The main bottleneck is a timer in the accept loop.** At `839455e`, setting
`next_connection_delay_ms = 0` still limits each listener to roughly 940
successful connections/s on this host. Skipping that timer alone raised the
rate to 51–53k/s. That change also concentrated more work into short bursts.
For workloads with established clients, I recommend combining the zero-delay
fix with on-demand queues, asynchronous router registration and a separate
limit on concurrent handshakes.

The [sample configuration](../../rumqttd/rumqttd.toml) still requests **1 ms**
on its active listeners. The high rates below require zero configured delay.
See the [migration guide](../../MIGRATION.md#connection-setup) for the new
setup deadline and TLS credential reload behavior.

## Implemented changes

The listener now admits up to 64 simultaneous setups, skips the timer for
zero delay and yields after every eight unpaced accepts. TLS and WebSocket
negotiation run inside those tasks. The network link awaits a one-shot
registration reply. It flushes CONNACK before it drains queued packets.
The router checks buffer ownership before handling a late event. A full
channel defers cleanup until the router has drained earlier input.

### Initial admission comparison

The release build labeled `final` and `839455e` ran in alternating order with the
same TCP driver, six samples per protocol per build for each workload.
The table gives medians. A burst connects 128 additional clients while
one publisher and one subscriber keep exchanging messages.

| Metric | 3.1.1 before | 3.1.1 final | 5 before | 5 final |
| --- | ---: | ---: | ---: | ---: |
| Successful connections/s | 942 | 69,783 | 929 | 66,442 |
| First idle KiB/client | 35.8 | 15.5 | 35.8 | 15.0 |
| First active KiB/client | 37.8 | 20.7 | 37.7 | 20.3 |
| Round-trip p99 µs | 15.8 | 14.9 | 17.2 | 15.8 |
| Fan-in, thousands/s | 913 | 916 | 895 | 869 |
| Fan-out, thousands/s | 2,763 | 2,810 | 2,673 | 2,658 |
| Fast reader, thousands/s | 928 | 925 | 889 | 892 |
| Burst completion ms | 126.77 | 2.66 | 126.81 | 2.23 |
| During bursts, deliveries/s | 69,733 | 66,282 | 64,957 | 79,376 |
| During bursts, p99 µs | 29.7 | 24.0 | 37.0 | 16.6 |
| During bursts, p99.9 µs | 74.2 | 190.0 | 84.2 | 64.2 |

**Connection gains were consistent. Delivery latency was variable.**
The `final` build sustained 54,642–71,870 connections/s across both protocols.
MQTT 5 fan-in fell 2.9% in this comparison. During bursts MQTT 3.1.1
throughput fell 4.9% and p99.9 rose. Across individual MQTT 3.1.1 runs
p99.9 ranged from 50 to 1,778 µs before and 37 to 1,833 µs after. The
median 200 ms window peak fell from 1,697 to 1,669 µs. This shared-host
test does not establish a latency guarantee or rule out regressions.

Use the `final` series in [rates.csv](rates.csv) and `final-pulses` in
[bursts.csv](bursts.csv) for this comparison. The earlier `prod` and
`prod-pulses` series measured an intermediate build before moving setup
future construction into the spawned task.

### After the registration fixes

The `reviewed` and `reviewed-pulses` series compare the original broker
(`before`), the initial admission build (`final`) and the build with ordered
disconnects, stale reply rejection and stricter setup deadlines (`reviewed`).
Each cell gives the median for MQTT 3.1.1 / MQTT 5 across six rate runs or
four burst runs per protocol. Host load varied between comparisons.

| Metric | Original | Initial admission | With fixes |
| --- | ---: | ---: | ---: |
| Successful connections/s | 923 / 924 | 38,097 / 38,846 | 40,391 / 43,054 |
| Idle KiB/client | 35.8 / 35.9 | 15.5 / 15.0 | 15.6 / 15.1 |
| Fan-out, thousands/s | 1,736 / 1,658 | 1,832 / 1,527 | 1,875 / 1,419 |
| Burst completion ms | 126.73 / 126.74 | 2.43 / 2.28 | 2.23 / 2.34 |
| During bursts, deliveries/s | 77,509 / 74,388 | 74,781 / 75,257 | 77,452 / 73,604 |
| During bursts, p99 µs | 24.8 / 27.0 | 23.4 / 19.4 | 19.1 / 21.4 |

The connection gains held. MQTT 5 fan-out fell 7% relative to the initial
admission build. Individual runs ranged from 0.97 to 2.35 million deliveries/s
with the fixes and 1.26 to 2.22 million without them. These samples leave
the effect on fan-out uncertain.

### Disconnect batching

The `batched` series in [rates.csv](rates.csv) compares the previous
`reviewed` build with the batched cleanup and shared CONNACK deadline checks.
Across six alternating runs per protocol, median connections/s changed from
71,231 to 70,291 for MQTT 3.1.1 and from 71,548 to 70,473 for MQTT 5.
Median fan-out fell about 1% for both versions.

A separate optimized queue benchmark filled a 1,000-entry flume 0.11.1
channel, submitted additional disconnects, then drained the queue in order.
It used the two cleanup implementations with a shared buffer identity and
checked that all senders and references were released. The table reports
median submission plus drain time over seven runs on one CPU. It excludes
socket I/O, session persistence and Will processing.

| Deferred disconnects | One sender per disconnect | Batched |
| ---: | ---: | ---: |
| 4,000 | 15.93 ms | 0.21 ms |
| 8,000 | 65.83 ms | 0.40 ms |
| 16,000 | 264.33 ms | 0.79 ms |

### Setup deadlines and takeover

The `guarded` series in [rates.csv](rates.csv) compares per-write deadline
checks and bounded takeover with the preceding `batched` build. The two builds
alternated for six runs per protocol with zero configured accept delay.
Median connections/s changed from 69,425 to 69,465 on MQTT 3.1.1 and from
69,712 to 69,729 on MQTT 5. Both differences were smaller than the variation
between runs. This workload measures ordinary connection churn. Separate
tests use a one-byte transport to exercise takeover under backpressure.

## Original investigation at `839455e`

### Where the time goes

1. Each [listener worker](../../rumqttd/src/server/workers.rs) has a
   current-thread Tokio runtime. [Server::serve_inner](../../rumqttd/src/server/broker.rs)
   accepts a socket, performs any TLS and WebSocket handshakes, spawns the
   remote task, then calls `time::sleep(delay).await` unconditionally.
   [Tokio timers](https://docs.rs/tokio/1.55.1/tokio/time/fn.sleep.html)
   have millisecond granularity and [round deadlines up](https://github.com/tokio-rs/tokio/blob/tokio-1.55.1/tokio/src/runtime/time/source.rs#L16-L20).
   Even a zero duration can wait for the next tick. For 128 clients a timer
   per accept predicts about 127 ms to the last CONNACK. We observed 126.7 ms
   with an established pair exchanging traffic.
2. [RemoteLink::new](../../rumqttd/src/link/remote.rs) runs after CONNECT
   decoding and authentication. It calls [LinkBuilder::build_managed](../../rumqttd/src/link/local.rs),
   which synchronously sends to a bounded router channel and blocks until a
   wakeup, then locks the outgoing queue to retrieve CONNACK. A single pending
   registration can stop every other task on the same listener thread.
3. Each connection reserves space for 700 elements across five deques before
   traffic warrants it. [Incoming and Outgoing](../../rumqttd/src/router/iobufs.rs)
   reserve 200 each. [AckLog](../../rumqttd/src/router/logs.rs), the link cache
   and the remote notification queue each reserve 100. Starting them empty
   leaves the channel limits, backpressure thresholds, flow control and
   [network buffers](../../rumqttd/src/link/network.rs) intact. RSS measures
   resident pages, so the savings depend on allocator behavior.
4. The [router](../../rumqttd/src/router/routing.rs) owns client identity,
   session restoration, Will deadlines, subscription indexes and replay.
   It can process 500 additional inbound events between scheduling passes.
   Keeping admission work bounded at the listener protects this shared path.
   There is no evidence here that splitting the router is necessary.

### What Mosquitto does

On Linux, Mosquitto 2.1.4 [drains ready accepts](https://github.com/eclipse-mosquitto/mosquitto/blob/v2.1.4/src/mux_epoll.c#L168-L177)
without a timer between sockets. Its [accept path](https://github.com/eclipse-mosquitto/mosquitto/blob/v2.1.4/src/net.c#L148-L259)
makes sockets nonblocking, checks capacity, uses the listener's TLS context
and registers the connection for I/O. [Authorized CONNECT processing](https://github.com/eclipse-mosquitto/mosquitto/blob/v2.1.4/src/handle_connect.c#L79-L291)
handles the previous owner and session before queuing CONNACK and subsequent
delivery. This avoids waiting on a separate routing thread for each connect.

The transferable idea is to keep the listener available while work is pending.
Tokio already supplies readiness and task scheduling. A bounded handoff to
the existing single-owner router preserves rumqttd's delivery batching.

## Prototype comparison

Each row is a median of six fresh processes per protocol. Columns give
**MQTT 3.1.1 / MQTT 5**. The first four Rust steps build on the previous row.
The yield experiment adds one cooperative yield per eight unpaced accepts.

| Variant | Successful connections/s | Idle KiB/client | Active KiB/client | RSS increase after five rounds, MiB |
| --- | ---: | ---: | ---: | ---: |
| Current (`before`) | 937 / 944 | 35.8 / 35.8 | 37.8 / 37.7 | 8.2 / 8.5 |
| Skip zero timer (`skip`) | 52,610 / 51,453 | 36.1 / 36.1 | 38.0 / 37.8 | 10.0 / 10.7 |
| Grow deques on demand (`small`) | 62,768 / 61,357 | 16.5 / 16.5 | 20.1 / 20.2 | 3.7 / 3.7 |
| Async registration (`async`) | 79,061 / 78,996 | 14.8 / 14.8 | 20.2 / 20.0 | 3.8 / 3.7 |
| Async plus yield (`fair`) | 80,082 / 79,035 | 14.9 / 14.8 | 20.1 / 20.0 | 3.7 / 3.7 |
| Mosquitto 2.1.4 | 88,694 / 88,644 | 5.0 / 5.1 | 5.1 / 5.1 | 0.6 / 0.6 |

The async step also replaces the first scheduler wakeup with a direct router
reply. Its gain includes both changes. In one longer run of 6,400 connections
per protocol, settled RSS rose 10.2 / 9.8 MiB on the current build, 13.4 / 14.0
with just the timer change and 4.1 / 4.0 with async registration. Reusing 128
IDs misses growth from distinct client histories. The [graveyard](../../rumqttd/src/router/graveyard.rs)
retains metrics even after session expiry. RSS alone cannot establish a leak.

### Delivery after churn

Rates are thousands of verified deliveries/s. Round-trip p99 is in µs. The
fast reader shares a topic with a stalled reader. All fast deliveries and
the recovery marker were verified. The stalled reader can miss QoS 0 messages
when 8 MiB of traffic exceeds 1 MiB of log retention.

| Variant | Round trip | p99 | Fan-in | Fan-out | Fast reader |
| --- | ---: | ---: | ---: | ---: | ---: |
| Current | 84.9 / 82.9 | 14.4 / 14.9 | 928 / 908 | 2,845 / 2,698 | 937 / 908 |
| Skip timer | 83.4 / 84.4 | 15.2 / 14.0 | 928 / 887 | 2,836 / 2,729 | 932 / 899 |
| On-demand queues | 84.7 / 83.3 | 14.5 / 15.4 | 927 / 900 | 2,839 / 2,731 | 934 / 902 |
| Async | 83.9 / 84.7 | 15.4 / 14.7 | 931 / 909 | 2,867 / 2,732 | 937 / 908 |
| Async plus yield | 84.5 / 84.3 | 14.7 / 14.4 | 931 / 904 | 2,877 / 2,719 | 951 / 902 |
| Mosquitto | 149.9 / 148.6 | 8.9 / 9.2 | 823 / 788 | 662 / 642 | 658 / 634 |

### Established traffic during connection bursts

In each 1.6 s run an established publisher sends one message at a time and
waits for the subscriber to verify it. A separate runtime connects 128 clients
every 200 ms starting at 100 ms, then disconnects them. Each row covers four
runs per protocol. Batch time is the median through the last CONNACK. Window
peak is the median of the longest delivery in each of 32 windows of 200 ms,
grouped by completion time. These peaks include client and OS scheduling.
The p99.9 column is the median of four run percentiles.

| Variant | Batch ms | Window peak µs | p99.9 µs | Verified deliveries/s |
| --- | ---: | ---: | ---: | ---: |
| Current | 126.71 / 126.77 | 621 / 607 | 35.4 / 36.9 | 84,157 / 83,151 |
| Skip timer | 2.66 / 2.66 | 990 / 980 | 36.2 / 36.8 | 83,807 / 83,411 |
| Async | 1.90 / 1.87 | 649 / 620 | 36.8 / 36.1 | 84,916 / 84,201 |
| Async plus yield | 1.87 / 1.91 | 633 / 601 | 36.7 / 34.1 | 85,095 / 84,602 |
| Mosquitto | 1.68 / 1.69 | 244 / 235 | 15.0 / 14.5 | 148,589 / 146,891 |

Skipping the timer alone makes the median worst pause about 60% longer.
That effect is almost invisible in p99.9 and average throughput. A periodic
[yield](https://docs.rs/tokio/1.55.1/tokio/task/fn.yield_now.html) is a
scheduling hint and gives no hard latency guarantee.

### Bounding pending work

Two follow-up comparisons used an owned semaphore permit acquired before
accept and released after CONNACK or any failure. The limit applies to
concurrent setup per listener, independently of registered sessions. Both
comparisons repeated the six-run rate and four-run burst measurements.

| Series and variant | Connections/s | Batch ms | Window peak µs | Burst p99.9 µs |
| --- | ---: | ---: | ---: | ---: |
| Limits, current (burst control only) | — | 126.79 / 126.82 | 592 / 589 | 35.9 / 36.0 |
| Limits, async | 79,754 / 79,455 | 1.88 / 1.91 | 635 / 621 | 33.9 / 36.8 |
| Limits, async with 16 permits (`bounded`) | 64,146 / 63,793 | 2.28 / 2.26 | 664 / 672 | 47.9 / 53.1 |
| Budget, current | 942 / 938 | 126.79 / 126.78 | 666 / 711 | 35.8 / 37.9 |
| Budget, async with 64 permits and yield every eight (`budget`) | 69,259 / 68,829 | 2.07 / 2.06 | 669 / 660 | 37.2 / 41.3 |

**Use 64 with periodic yielding as a starting point for testing.** This
configuration reached about 73× the paired baseline. It lowered idle RSS
from 35.8 / 35.8 to 15.0 / 14.9 KiB per client. Fan-in, fan-out and fast
reader throughput each stayed within 1% of the corresponding controls.
Both the permit count and yield policy changed between follow-ups, so the
measurements cannot assign their individual contributions.

There is still a cost to investigate. Across the six MQTT 5 runs, median
round-trip throughput fell from 84.3k to 82.5k/s and median p99 increased
from 14.6 to 16.2 µs. During bursts, MQTT 5 p99.9 rose from 37.9 to 41.3 µs.
The slowest observed MQTT 5 delivery was 1.65 ms versus 1.43 ms. The short
runs do not establish a penalty-free operating point. The semaphore also
limits throughput when handshakes are slow. For example, 64 slots occupied
for 50 ms each can complete at most about 1,280 setups/s. Size this limit
from actual setup latency, desired arrival rate and memory budget.

## Implementation order and MQTT constraints

1. **Separate pacing from overload control.** Preserve the existing positive
   sleep after spawning. When the configured delay is zero, omit the timer.
   Keep a bounded number of setups in progress so a connect burst cannot
   spawn unlimited waiting tasks. Keep the router's final capacity check
   after same-ID takeover. Counting pending handshakes against live session
   capacity could prevent legitimate reconnections at capacity.
2. **Grow per-link queues on demand.** Keep limits explicit. Verify
   allocation cost on the first large batch and local links, since they
   share the same queues. Avoid reducing packet sizes or inflight quotas.
3. **Use asynchronous registration only where the caller is async.** Keep
   the public synchronous link API. Use the existing bounded channel's
   `send_async` and a one-shot typed admission result from the router. Let
   the router finish validation, ownership transfer, Will handling, expiry
   and session restoration before signaling success. A fresh session can
   start paused until data arrives. Preserve scheduling for resumed sessions.
4. **Retain one owner throughout cancellation.** If the waiter is already
   gone, skip registration. If the reply cannot be delivered, the router
   cleans up. If the reply is queued when the task is cancelled,
   [close the receiver and inspect it](https://docs.rs/tokio/1.55.1/tokio/sync/oneshot/struct.Receiver.html#method.close)
   so the task takes responsibility for that registration. Transfer ownership
   to the managed link before awaiting the CONNACK write. The prototype's
   drop path can still block sending cleanup to a full router channel.
   Provide guaranteed cleanup capacity and test full-channel shutdown.
   Check ownership on late Ready and DeviceData events too. Today only
   Disconnect carries a buffer identity to guard against slot reuse.
5. **Treat TLS and WebSockets separately.** The current listener rebuilds
   the TLS acceptor per socket and waits for transport handshakes in the
   accept loop. Prepare a shared acceptor per listener with an explicit
   certificate reload policy, then perform handshakes in bounded tasks.
   Preserve tenant identity and certificate verification. Bound transport,
   CONNECT, external auth and reply stalls with documented deadlines. Today
   the MQTT read timeout only covers reading the first packet. Neither
   TLS nor WebSocket performance was measured here.

The ordering requirements follow [MQTT 3.1.1 §§3.1.4 and 3.2](https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html)
and [MQTT 5.0 §§3.1.4 and 3.2](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html).
Neither specifies a delay between independent accepts.

- Validate CONNECT and complete configured authentication before taking
  over an existing connection. Discard pipelined traffic if CONNECT fails.
  Follow each version's failure rules, including closing without CONNACK
  for a malformed MQTT 3.1.1 CONNECT.
- For an accepted duplicate ID, disconnect the old owner, apply Clean
  Session or Clean Start and compute Session Present from the resulting
  state. MQTT 5 specifies a Session Taken Over DISCONNECT (0x8E) for an
  existing MQTT 5 connection. The current takeover branch removes the
  registration without explicitly queuing that packet. Verify the old
  socket and Will semantics before shipping a concurrent path.
- Keep the network task as the sole writer. Send CONNACK first in MQTT
  3.1.1. In MQTT 5 only AUTH may precede a successful CONNACK. Never
  acknowledge speculatively or twice. Send replay only after CONNACK,
  honoring the new Receive Maximum and original expiry deadlines.

## Evidence and release criteria

[Rate and RSS samples](rates.csv) and [burst samples](bursts.csv) cover
208 prototype and control processes plus 196 processes in the five
implementation comparisons.
The Linux 7.4.0 host used an Intel Core i5-13500H and rustc 1.100.1. The
release broker ran on CPUs 2 and 4, the driver on 0 and 6. Processes
rotated order each repeat and protocol order alternated. Compare within
each series. CPU placement and host load differ from the [earlier baseline](../README.md).

The [TCP harness](../../scripts/bench-tcp.py) used loopback, anonymous
plain TCP, 256 router slots and zero accept delay. The [driver](../../benchmarks/src/bin/tcp/main.rs)
timed five groups of 128 concurrent clean connects through verified CONNACK,
including TCP and client work. It checked subscriptions, probe delivery and
disconnect separately. The longer churn series ran 50 groups. Each RSS
estimate subtracts the probe-only baseline and divides the first group's
delta by 128. Settled RSS is sampled after 250 ms. See the
[workload definitions](../../benchmarks/README.md#tcp-workloads) for
the subsequent 256-byte QoS 0 traffic.

The yield, 16-permit and 64-permit prototypes each passed the broker's
90 default library and integration tests plus the ignored Mosquitto
retained-message interoperability test. These tests do not prove all
registration races safe. Before enabling faster admission by default,
require the following evidence.

- Test both versions with pipelined CONNECT, rejected auth, capacity,
  simultaneous takeover, clean and persistent sessions, queued replay,
  delayed Wills and cancellation before and after router acceptance.
  Check every released slot and ensure stale tasks cannot affect its
  replacement. Exercise a full router queue and stalled CONNACK writes.
- Repeat sustained mixed traffic with fixed-rate publishers, QoS 1/2,
  slow handshakes, distinct IDs, TLS and real network latency. The current
  closed-loop workload sends fewer requests during a stall. Compare tail
  latency, control replies, throughput, CPU and peak RSS against paired
  controls and the deployment's latency budget.
- Keep the positive-delay configuration and the existing local API stable.
  Test zero and positive pacing with a controlled clock. Only change the
  sample policy after measuring the real admission workload.
