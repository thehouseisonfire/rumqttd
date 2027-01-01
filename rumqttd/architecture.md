## Introduction

---

- Router: Data storage + routing logic. Connections (links) forward data to router

## Initialization

The `Broker` when created spawns a `Router` which listens on the receiver for any events. When `Broker::start()` is called, a TCP listener is spawned which listens for MQTT connections.

## `RemoteLink` and `Network`

`LinkRx` is responsible for sending `Notification` from `Router` to `RemoteLink` and `LinkTx` is responsible for sending `Event`s from `RemoteLink` to `Router`, though `RemoteLink` is not the only thing sending `Event`s to `Router`.

Each listener reserves a permit before accepting a socket. A separate task
performs transport negotiation, reads CONNECT, authenticates the client and
awaits the router's registration decision. One timeout covers all these steps
and the CONNACK flush. The permit is released on completion, failure or
cancellation. Established connections use no setup permits.

The listener allows 64 concurrent setups. When the configured delay is zero,
it yields to other tasks after every eight accepts. A positive delay still
paces each accept. TLS listeners reuse the acceptor prepared at startup.

After CONNACK the task forwards packets between `Network` and the router.
`LinkTx` and `LinkRx` share separate input and output queues with the router.
They grow on demand. Each wakeup identifies its queue so a stale event for a
reused connection ID cannot affect the new owner.

## `Connection`

`Connection` is a struct used by `Router` to store all the metadata about a connection, as well as manage a QoS1 buffer for the same. `Connection` also holds onto the mpsc receiver which is used to notify the `RemoteLink` that are there some new notifications to send over to `Network`.

## `Router::readyqueue`

`Router::readyqueue` stores all the connections to which `Router` has some notifications to forward to, whether these are acks or publish messages.

## `DataRequest`

Each subscription has one `DataRequest` with its full filter, subscription
identifier, granted QoS, log cursor and pending retained messages. Ordinary
and shared subscriptions can read the same log while keeping separate requests.

When a subscription is caught up, its request waits on the log in parking
order. Replacing it without a retained replay updates the parked request in
place. If a replay is due, the router returns the request to the scheduler.
If a PUBLISH woke the request earlier in the same packet batch, the router
reuses that request when scheduling the replacement.

Each connection has a FIFO queue of scheduled requests. A replacement updates
the request in place, including any new replay, so it keeps its turn. At 32
or more requests, the first filter lookup or removal builds an ordered map
keyed by the full subscription filter. Replacing a batch in reverse order
then takes linear time on average. The index survives scheduling turns while
the queue is large. Below 16 requests the scheduler returns to a plain queue.

The log normally keeps a FIFO queue and wakes it in bulk on the next append.
With at least 32 parked requests, the first lookup or removal builds an
insertion-ordered map keyed by connection ID and full subscription filter.
That initial pass is linear in queue length. Subsequent lookups and removals
take constant time on average. Waking the log releases the index.

The cursor stays in place. Pending retransmissions keep their packet identifiers,
QoS and expiry, and use the new subscription identifier or omit it if the
replacement has none. The request and its inflight deliveries share the same
filter allocation. This distinguishes subscriptions even when two filters
have the same identifier or a client unsubscribes and later uses the same path.

MQTT 3.1.1 replays matching retained messages on each subscription. MQTT 5
uses the Retain Handling option on the new SUBSCRIBE. The local `subscribe()`
helper requests retained messages only on the first subscription to a filter.
Shared subscriptions skip retained replay. Each retained match keeps the
lower of its published QoS and the QoS granted when the replay was requested.
Only QoS 1 and 2 deliveries consume send quota.

Each snapshot records the log's next absolute offset at SUBSCRIBE time.
The router reads up to that offset, sends the snapshot, then continues with
later publications. If rotation has removed earlier records, the router
starts at the first available offset and sends any snapshots already due.
These offsets stay with the subscription across session resumption.

A session can queue up to **4,096 pending retained deliveries** across all
filters, including after a reconnect. Each matching message counts once per
requested replay. If the next filter would exceed the limit, the router
rejects that filter before changing its subscription. SUBACK reports
`0x97` for MQTT 5 or `0x80` for MQTT 3.1.1. Other filters in the same packet
are processed in order. The router releases capacity as entries leave the
queue for delivery, expire during processing or are removed by UNSUBSCRIBE.

Exact filters look up a single topic in the retained map. Wildcard filters
scan the map lazily. Both paths skip expired messages and stop at the first
live match over the remaining limit. The router tracks one deadline per
expiring retained topic and removes up to 128 expired entries per router
iteration. Replacing or clearing a retained value cancels its previous deadline.

When the send window is full, a filter with no unread records or pending
replays waits for its next append. Replacing that filter leaves unrelated
QoS 0 subscriptions free to receive messages.

Outgoing topic aliases belong to one network connection. Each alias maps to
a concrete topic name, including for wildcard and shared subscriptions.
Once the client's alias table is full, new topics travel with their full
names. The broker saves full names for retransmission on a new connection.

## `Tracker` (`Router::trackers`)

`Tracker` stores to current status of a given connection's `DataRequest`s. It has various unschedule flags, one if which is set whenever the connection is removed from the `Router::reaydqueue`, the reason for which in majority of cases is because the connection has caught up the with topic (`Tracker::caughtup_unschedule` flag is set in this case). Tracker also keeps all the `DataRequest`s for the given connection, as well as whether there are any pending acks for the connection in the `Router::ackslog`.

## `Waiters` (`Router::datalog::native[<filter>].waiters`)

`Router::datalog`, for each valid topic, stores all the pending `DataRequest`s. Note that these data requests pending because the corresponding connection has caught up with the logs. These `DataRequest`s being here means that they are not stored in `Router::trackers` when `Tracker::caughtup_unschedule` is set.

## `Router`

`Router::run()` loops over `Router::run_inner()`, which:

- if `Router::reaydqueue` is empty, blockingly wait over events receiver to prevent spinning in loop. There is nothing to send over to `RemoteLink`, and thus blocking here is fine.
- if `Router::readyqueue` is not empty, parses 0-500 events from receiver. This means that if there are no events to be parsed, router moves on to sending notifications over to `RemoteLink`.

`Router::consume(id: ConnectionId)` is the function where we for the given `id`:

1. send all the pending acks
2. send all the pending data, that is, all the messages from topics the connection has subscribed to, if any.

### New Connection Event

The router handles `Event::Connect` on its own thread. It resolves client ID
takeover, checks capacity, applies Clean Session or Clean Start and restores
any persistent session and subscription indexes. The router returns the slot
and Session Present flag on a dedicated reply channel. The network task
writes CONNACK before reading pipelined packets or draining replay. New
sessions start paused until they have work. Resumed sessions are scheduled
for replay.

The router checks for cancellation and expiry when it receives a request
and again after validation, tracing and client ID lookup. The second check
is the point at which the router commits to replacing the previous owner.
An abandoned request before that point leaves the owner and session intact.
Cancellation after that point follows the normal registration cleanup path.
Both local and remote callers reject a reply if the registration has already
closed.

The listener checks the setup deadline before each poll of a TLS or
WebSocket handshake and again when the handshake finishes. The remote task
checks it after decoding CONNECT and before authentication. For both
accepted and rejected connections it checks the deadline before encoding
CONNACK, before each transport write and flush, and after the flush.
A synchronous codec can finish late without starting another operation.

The router records the takeover time before waking the old task. The task
checks that shared timestamp when a read completes, so it can see a takeover
that started during the read itself. A pending handshake or established
MQTT 3.1.1 link closes immediately.

An established MQTT 5 link cancels pending device data and readiness
notifications to the router. It ignores the read result so a peer that
closes its write half can still receive Session Taken Over.
The task has one second from takeover to finish any socket write in progress
and flush the queued DISCONNECT. If the transport stalls, the task drops
the socket without appending a DISCONNECT inside a partial packet.
The replacement proceeds independently.

If the reply fails, the router unregisters the link immediately. Once the
router sends its reply, the waiting task owns cleanup until it hands the
registration to the managed receiver.

When the router channel is full, disconnects share a batch while its
`DisconnectBatch` marker waits for capacity. Once the marker enters the
channel, the batch closes. This keeps earlier device data ahead of cleanup
and later registrations behind it. A final graceful DISCONNECT can still
suppress the Will. The router processes each disconnect within its normal
event budget, resuming unfinished batches before reading the next event.
The batch survives listener shutdown and needs only one waiting sender.

### Device Data Event

Whenever the `RemoteLink` reads off some bytes from `Network`, it appends it to the shared buffer and notifies the `Router` via `Event::DeviceData`. The router parses these bytes as some MQTT packets and performs the required actions.

#### Publish Packets

The publish packets are appended to `CommitLog`, a puback is added to ackslog for the connection, and the connection is added to `Router::readyqueue` so that the ack gets flushed.

For all the the waiters on the topic, they are added to `DataLog::notifications`, which at the end of parsing loop, get added to respective trackers and corresponding connections are added to readyqueue.

Publish packet are only rejected if topic is invalid, in which case, the connection is disconnected.

#### Subscribe Packets

For each filter subsribed to, we validate the subscription and call `Router::prepare_consumption()`, which adds connection to readyqueue. If subscription is invalid, connection is disconnected.

#### PubAck Packets

These packets are registed with the QoS1 buffer in `Connection`, and if the ack is out of order or unsolicited then we disconnect.

#### Other Packets

`PingReq` and disconnect packets are also parsed, rest are ignored.

### Disconnect Event

`Router::handle_disconnection()` is called here, as well as within data events when disconnection is required. The connection is removed, and so is corresponding acks in `Router::ackslog`. All the data requests in waiters is pushed back to tracker, and tracker itself is saved in graveyard if clean session is not asked.

### Ready Event

When a connection's buffer is full, the router pushes an unschedule notification at the last of the buffer. So whenever the `RemoteLink` encounters unschedule notification, it sends a ready event to router to let it know that buffer has now free space for more notifications.

## State machine transitions

---

NOTE: Transition to ConnectionReady will schedule the connection for consumption

- Send acks (connack, suback, puback, pubrec ...) and data forwards
- Possible output states

  - ConnectionCaughtup
  - ConnectionBusy
  - InflightFull

- New connection (event)

  - New tracker initialized with ConnectionBusy
  - ConnectionBusy -> ConnectionReady

- New subscription

  - Initialize tracker with requests
  - if ConnectionCaughtUp
    - ConnectionCaughtUp -> ConnectionReady

- New publish

  - Write to a filter/s
  - Reinitialize trackers with parked requests
  - If ConnectionCaughtUp
    - ConnectionCaughtUp -> ConnectionReady

- Acks

  - Handle outgoing state
  - If InflightFull
    - ConnectionCaughtUp -> ConnectionReady

- Connection ready
  - Connection should already be in ConnectionBusy
  - If ConnectionBusy
    - ConnectionBusy -> ConnectionReady

## Basic Concepts and Procedures

### Ontology

Here are a few terms to understand before we move on. These terms are used internally, within the codebase, to organize the files and modules.

#### Core Concepts and Entities

0. Input and Output Queues (`ibufs` and `obufs`)

   The datapath of `rumqttd` are two instances of `VecDequeue` from `std::collections`. They are [`Slab`](https://docs.rs/slab/latest/slab/) datatypes, which pre-allocates storage. Everything else just manages these and their interfaces to various other parts of the system. The queues are as follows -

   - `ibufs`: All incoming data to `rumqttd` (represented by a `Packet`) is stored immediately in `ibufs` (which holds a `VecDequeue`)
   - `obufs`: All outgoing data `rumqttd` (represented by `Notification`) is stored immediately in the `obufs` (which holds a `VecDequeue`).

   `obufs` also has an _in-flight queue_ to track packets that have been sent via the network but have not been acknowledged.

1. Broker

   Top-level entity that handles _everything_, including, but not limited to

   - Configuring and creating the Router
   - Starting the Router
   - Maintaining a channel that communicates with the router

   When you create a new Broker, a new Router is also automatically created.

   When you start the Broker, the following happens ->

   1. The Router is started, and we recieve a channel (`router_tx`), which all other Links and Servers pass `Event`s into
   2. (on a new thread) Creates the metrics server
   3. (on a new thread) Starts all `mqttv4` servers
   4. (on a new thread) Starts all `mqttv5` servers
   5. (on a new thread, if enabled) Starts all `websocket` servers
   6. (on a new thread) Starts the prometheus listener
   7. (on the same thread) Starts the ConsoleLink to allow HTTP queries to monitor and manage the broker itself.

2. Router

   Entity created by the broker that controls the flow of data in `rumqttd`. The router is responsible for managing, authorizing, and scheduling the flow of data between components within and connected to `rumqttd`.

   <!-- At any given time, the router's event loop must choose between handling incoming messages or sending outgoing messages. -->

   The router is built on the reactor pattern, where it works primarily by _reacting_ to events that happen. As and when an event is added to `ibufs`, the router reacts by checking its current state (for a certain connection or message) and dispatching the appropriate action. This can involve changing other in-memory data structures, or writing the message to `obufs` to make sure it's handled by the appropriate link.

   An action of any sort on the router's end which involves communication usually involves the router adding a structure or packet to one of these buffers.

   The router also shares Channels, which do not contain the events themselves, but rather contain notifications to events that might be added into the shared event buffers. This also has the added benefit of preventing lock contention between different futures/tasks, which would've happened if they had to keep checking the buffers

   When you create the router, the following happens ->

   1. Transmission Channels get created to and from the router
   2. A `Graveyard` to store information to persist connections
   3. A tracker for All the alerts and metrics that are necessary to be handled
   4. A Map between subscriptions and devices gets created
   5. The two communication buffers `ibufs` and `obufs` get initialized
   6. Logs for message acknowledgements, subscriptions, and alerts get created
   7. A Packet Cache is created
   8. The Scheduler struct is created

   Once all necessary things have been initialized, the `spawn` method intializes the router's event loop on a separate thread.
   This method returns a cloneable transmission channel that the Broker passes to all links so they can communicate with the router.

3. Link

   An Asynchronous and usually network-facing entity that Handles transmission of information to and from the Router. Information here can mean things including but not limited to

   1. Messages incoming from devices (publish)
   2. Messages outgoing to devices (subscribe)
   3. Information about metrics
   4. Other events such as pings

   There are various types of Links. Here they are, explored in minimal detail -

   1. Bridge -> Can be used to link two `rumqttd` instances for high availability.
   2. Alerts -> Since `rumqttd` is embeddable, this allows developers to create custom hooks to handle alerts that `rumqttd` gives out.
   3. Console -> Creates a lightweight HTTP Server to obtain information and metrics from the `rumqttd` instance.
   4. Local -> Contains functions to perform Publish and Subscribe actions to the router. This is used inside RemoteLink.
   5. Meters -> Creates a link specifically to consume metrics, is useful for external observability or hooks
   6. Remote -> `RemoteLink` is an asynchronous entity that represents a network connection. It provides its own event loop, which does the following -
      - Reads from the network socket, writes to `ibufs` and notifies the router
      - Writes to the network socket when required
   7. Timer -> Handles timing actions for metrics, and sends `Event`s related to alerts and metrics to their respective links.

#### Folder Structure

- `link` -> Contains all the different `link`s and their individual logic
- `protocol` -> Handles serializing/deserializing MQTT v4 and v5 Packets while providing a unified abstraction to process the same. Pinned version of [mqttbytes](https://github.com/bytebeamio/mqttbytes)
- `replicator` (not in use) -> Contains primitives for a clustered setup
- `router` -> Contains the logic for the router, central I/O Buffers, Connection and Client Management, Scheduler, Timer
- `segments` -> Contains the logic for disk persistence and Memory Management
- `server` -> Contains the Broker, TLS Connection Logic, and some Commmon Types
