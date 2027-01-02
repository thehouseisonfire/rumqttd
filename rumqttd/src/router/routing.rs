use super::wills::{PendingWills, Will};
use crate::protocol::{
    Disconnect, DisconnectReasonCode, Packet, PingResp, PubAck, PubAckReason, PubRec, PubRecReason,
    PubRel, PubRelReason, Publish, PublishProperties, QoS, RetainForwardRule, SubAck,
    SubscribeReasonCode, UnsubAck, UnsubAckReason,
};
use crate::router::Forward;
use crate::router::alertlog::alert;
use crate::router::scheduler::{PauseReason, Tracker};
use crate::*;
use flume::{Receiver, RecvError, Sender, TryRecvError, bounded};
use rumqttd_store::Position;
use slab::Slab;
use std::collections::{HashMap, HashSet, VecDeque};
use std::str::Utf8Error;
use std::thread;
use std::time::{Duration, Instant, SystemTime};
use thiserror::Error;
use tracing::{debug, error, info, trace, warn};

use super::alertlog::{Alert, AlertLog};
use super::graveyard::{Graveyard, SessionState};
use super::logs::{AckLog, DataLog, PublishData, RetainedDelivery};
use super::scheduler::{ScheduleReason, Scheduler};
use super::shared_subs::SharedGroup;
use super::{
    Accepted, Disconnects, Registration, TOPIC_ALIAS_MAX,
    iobufs::{Incoming, IncomingBuffer, Outgoing, OutgoingBuffer},
};
use super::{
    Connection, DataRequest, Event, MAX_CHANNEL_CAPACITY, MAX_SCHEDULE_ITERATIONS, Meter,
    Notification, Print, RouterMeter, ShadowRequest, packetid,
};

#[derive(Error, Debug)]
pub enum RouterError {
    #[error("Topic not utf-8")]
    NonUtf8Topic(#[from] Utf8Error),
    #[cfg(feature = "validate-tenant-prefix")]
    #[error("Bad Tenant")]
    BadTenant(String, String),
    #[error("Invalid filter prefix {0}")]
    InvalidFilterPrefix(Filter),
    #[error("Invalid client_id {0}")]
    InvalidClientId(String),
    #[error("Disconnection (Reason: {0:?})")]
    Disconnect(DisconnectReasonCode),
}

pub(crate) struct RouterHandle {
    pub tx: Sender<(ConnectionId, Event)>,
    pub stopped: Receiver<()>,
}

pub struct Router {
    id: RouterId,
    /// Saved state of dead persistent connections
    graveyard: Graveyard,
    /// List of MetersLink's senders
    meters: Slab<Sender<Vec<Meter>>>,
    /// List of AlertsLink's senders with their respective subscription Filter
    alerts: Slab<Sender<Vec<Alert>>>,
    /// List of connections
    connections: Slab<Connection>,
    /// Connection map from device id to connection id
    connection_map: HashMap<String, ConnectionId>,
    /// Subscription map to interested connection ids
    subscription_map: HashMap<Filter, HashSet<ConnectionId>>,
    /// Incoming data grouped by connection
    ibufs: Slab<Incoming>,
    /// Outgoing data grouped by connection
    obufs: Slab<Outgoing>,
    /// Data log of all the subscriptions
    datalog: DataLog,
    /// Data log of all the alert subscriptions
    alertlog: AlertLog,
    /// Acks log per connection
    ackslog: Slab<AckLog>,
    /// Scheduler to schedule connections
    scheduler: Scheduler,
    /// Parked requests that are ready because of new data on the subscription
    notifications: VecDeque<(ConnectionId, DataRequest)>,
    /// Router metrics
    router_meters: RouterMeter,
    /// Buffer for cache exchange of incoming packets
    cache: Option<VecDeque<Packet>>,
    /// Each complete $share/<group>/<filter> has a distinct cursor.
    shared_subscriptions: HashMap<String, SharedGroup>,
    pending_wills: PendingWills,
    disconnects: Arc<Disconnects>,
    draining_disconnects: std::vec::IntoIter<(ConnectionId, OutgoingBuffer)>,
}

// Bound the references a single session can hold while delivery is stalled.
// The outgoing batch size and Receive Maximum limit different stages.
const MAX_PENDING_RETAINED: usize = 4096;
// Leave time for incoming events and forwarding during a burst of expirations.
const MAX_RETAINED_EXPIRATIONS_PER_TURN: usize = 128;

impl DataRequest {
    fn replace_subscription(
        &mut self,
        outgoing: &mut Outgoing,
        qos: QoS,
        subscription_id: Option<usize>,
        mut snapshot: VecDeque<RetainedDelivery>,
    ) {
        if self.subscription_id != subscription_id {
            outgoing.replace_identifier(&self.filter, subscription_id);
            self.subscription_id = subscription_id;
        }
        self.qos = qos as u8;
        if self.retained.is_empty() {
            self.retained = snapshot;
        } else {
            self.retained.append(&mut snapshot);
        }
    }
}

impl Router {
    /// Creates a router. Panics on invalid limits. Use [Self::try_new] for external configuration.
    pub fn new(router_id: RouterId, config: RouterConfig) -> Router {
        Self::try_new(router_id, config).expect("invalid router configuration")
    }

    /// Validates all limits, including those for filters created on demand.
    pub fn try_new(router_id: RouterId, config: RouterConfig) -> std::io::Result<Self> {
        if config.max_connections == 0 || config.max_outgoing_packet_count == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "max_connections and max_outgoing_packet_count must be positive",
            ));
        }
        let datalog = DataLog::new(config)?;
        let router_metrics = RouterMeter {
            router_id,
            ..RouterMeter::default()
        };

        Ok(Self {
            id: router_id,
            graveyard: Graveyard::new(),
            meters: Slab::new(),
            alerts: Slab::new(),
            connections: Slab::new(),
            connection_map: Default::default(),
            subscription_map: Default::default(),
            ibufs: Slab::new(),
            obufs: Slab::new(),
            datalog,
            alertlog: AlertLog::new(),
            ackslog: Slab::new(),
            scheduler: Scheduler::default(),
            notifications: VecDeque::with_capacity(1024),
            router_meters: router_metrics,
            cache: Some(VecDeque::with_capacity(MAX_CHANNEL_CAPACITY)),
            shared_subscriptions: HashMap::new(),
            pending_wills: PendingWills::default(),
            disconnects: Arc::default(),
            draining_disconnects: Default::default(),
        })
    }

    /// Run until the final sender held by a broker, listener or link is dropped.
    #[tracing::instrument(skip_all)]
    pub fn spawn(self) -> Sender<(ConnectionId, Event)> {
        self.try_spawn().expect("failed to spawn router thread").tx
    }

    pub(crate) fn try_spawn(mut self) -> std::io::Result<RouterHandle> {
        let (tx, rx) = bounded(1000);
        // The only sender lives on the router thread. Its drop wakes the
        // supervisor on normal exit and during panic unwinding.
        let (running, stopped) = bounded(0);
        thread::Builder::new()
            .name(format!("router-{}", self.id))
            .spawn(move || {
                let _running = running;
                while self.run_inner(&rx).is_ok() {}
            })?;
        Ok(RouterHandle { tx, stopped })
    }

    fn next_deadline(&self) -> Option<Instant> {
        self.pending_wills
            .next_deadline()
            .into_iter()
            .chain(self.graveyard.next_deadline())
            .chain(self.datalog.next_retained_deadline())
            .chain(self.scheduler.next_replay_deadline())
            .min()
    }

    fn run_inner(&mut self, rx: &Receiver<(ConnectionId, Event)>) -> Result<(), RecvError> {
        // Check deadlines even under continuous traffic. When idle, wake
        // for the earliest Will, session expiry or retained message expiry.
        if self.next_deadline().is_some() {
            let now = Instant::now();
            self.expire_sessions(now);
            while let Some(will) = self.pending_wills.pop_due(now) {
                self.publish_will(will);
            }
            self.datalog
                .expire_retained(now, MAX_RETAINED_EXPIRATIONS_PER_TURN);
            for _ in 0..MAX_RETAINED_EXPIRATIONS_PER_TURN {
                let Some(id) = self.scheduler.expire_replay(now) else {
                    break;
                };
                self.connections[id].pending_retained -= 1;
            }
        }
        if self.consume().is_none() && self.draining_disconnects.len() == 0 {
            let (id, data) = match self.next_deadline() {
                None => rx.recv()?,
                Some(deadline) => match rx.recv_deadline(deadline) {
                    Ok(event) => event,
                    Err(flume::RecvTimeoutError::Timeout) => return Ok(()),
                    Err(flume::RecvTimeoutError::Disconnected) => {
                        return Err(RecvError::Disconnected);
                    }
                },
            };
            self.events(id, data);
        }

        // Try reading more from connections in a non-blocking
        // fashion to accumulate data and handle subscriptions.
        // Accumulating more data lets requests retrieve bigger
        // bulks which in turn increases efficiency
        for _ in 0..500 {
            // Charge every disconnect to the normal event budget. Resume
            // a large batch before reading anything behind its marker.
            if let Some((id, owner)) = self.draining_disconnects.next() {
                self.events(id, Event::Disconnect(owner));
                if self.draining_disconnects.len() == 0 {
                    // Release the burst allocation even if the channel stays idle.
                    self.draining_disconnects = Default::default();
                }
                continue;
            }
            match rx.try_recv() {
                Ok((id, data)) => self.events(id, data),
                Err(TryRecvError::Disconnected) => return Err(RecvError::Disconnected),
                Err(TryRecvError::Empty) => break,
            }
        }

        // A connection should not be scheduled multiple times
        #[cfg(debug_assertions)]
        if let Some(readyqueue) = self.scheduler.check_readyqueue_duplicates() {
            warn!(
                "Connection was scheduled multiple times in readyqueue: {:?}",
                readyqueue
            );
        }

        // Poll 100 connections which are ready in ready queue
        for _ in 0..100 {
            self.consume();
        }

        // self.send_all_alerts();
        Ok(())
    }

    // A queued event may outlive a takeover. Compare buffer identity
    // before acting on a slot that the new connection may already own.
    fn owns_input(&self, id: ConnectionId, owner: &IncomingBuffer) -> bool {
        self.ibufs
            .get(id)
            .is_some_and(|input| Arc::ptr_eq(owner, &input.buffer))
    }

    fn owns_output(&self, id: ConnectionId, owner: &OutgoingBuffer) -> bool {
        self.obufs
            .get(id)
            .is_some_and(|out| Arc::ptr_eq(owner, &out.data_buffer))
    }

    fn events(&mut self, id: ConnectionId, data: Event) {
        let span = tracing::error_span!("[>] incoming", connection_id = id);
        let _guard = span.enter();

        match data {
            Event::Connect(registration) => self.handle_new_connection(*registration),
            Event::NewMeter(tx) => self.handle_new_meter(tx),
            Event::NewAlert(tx) => self.handle_new_alert(tx),
            Event::DeviceData(owner) if self.owns_input(id, &owner) => {
                self.handle_device_payload(id)
            }
            Event::DisconnectBatch => {
                self.draining_disconnects = self.disconnects.take_batch().into_iter()
            }
            Event::Disconnect(owner) if self.owns_output(id, &owner) => {
                self.handle_disconnection(id, None)
            }
            Event::Ready(owner) if self.owns_output(id, &owner) => {
                self.scheduler.reschedule(id, ScheduleReason::Ready)
            }
            Event::Shadow(request, owner) if self.owns_input(id, &owner) => {
                retrieve_shadow(&mut self.datalog, &mut self.obufs[id], request)
            }
            Event::DeviceData(_) | Event::Disconnect(_) | Event::Ready(_) | Event::Shadow(..) => {}
            Event::SendAlerts => {
                self.send_alerts();
            }
            Event::SendMeters => {
                self.send_meters();
            }
            Event::PrintStatus(metrics) => print_status(self, metrics),
        }
    }

    fn expire_sessions(&mut self, now: Instant) {
        while let Some(expired) = self.graveyard.pop_expired(now) {
            self.release_offline_memberships(&expired);
        }
    }

    fn release_offline_memberships(&mut self, session: &SessionState) {
        for request in session.tracker.data_requests.iter() {
            if let Some(group) = self.shared_subscriptions.get_mut(request.filter.as_ref()) {
                group.offline -= 1;
                if group.is_empty() {
                    self.shared_subscriptions.remove(request.filter.as_ref());
                }
            }
        }
    }

    fn handle_new_connection(&mut self, registration: Registration) {
        if registration.reply.is_cancelled() {
            return;
        }
        let client_id = &registration.outgoing.client_id;
        if let Err(err) = validate_clientid(client_id) {
            error!("Invalid client_id: {}", err);
            return;
        }

        let span = tracing::info_span!("incoming_connect", client_id);
        let _guard = span.enter();
        let previous = if cfg!(feature = "allow-duplicate-clientid") {
            None
        } else {
            self.connection_map.get(client_id).copied()
        };
        if let Some(id) = previous {
            info!(connection_id = id, "Duplicate client ID");
        }
        self.commit_registration(registration, previous);
    }

    fn commit_registration(&mut self, registration: Registration, previous: Option<ConnectionId>) {
        let Registration {
            mut connection,
            incoming,
            mut outgoing,
            reply,
        } = registration;
        // Validation and tracing can outlive the waiter. Check again at
        // the last point where the old owner and its session are intact.
        if reply.is_cancelled() {
            return;
        }
        if let Some(id) = previous {
            let old = &mut self.connections[id];
            if let Some(takeover) = old.takeover.take() {
                takeover.signal();
            }
            let reason = old
                .supports_server_disconnect
                .then_some(DisconnectReasonCode::SessionTakenOver);
            self.handle_disconnection(id, reason);
        }

        if self.connections.len() >= self.datalog.config.max_connections {
            error!("no space for new connection");
            return;
        }

        let client_id = outgoing.client_id.clone();
        let now = Instant::now();
        if let Some(will) = self
            .pending_wills
            .reconnect(&client_id, connection.clean, now)
        {
            self.publish_will(will);
        }

        let clean_session = connection.clean;
        // A deadline can pass while processing a batch of router events.
        self.expire_sessions(now);
        let session = self.graveyard.retrieve(&client_id).and_then(|saved| {
            connection.events = saved.metrics;
            if clean_session {
                if let Some(session) = saved.session_state {
                    self.release_offline_memberships(&session);
                }
                None
            } else {
                saved.session_state
            }
        });
        let previous_session = session.is_some();
        let mut ackslog = AckLog::new();
        let tracker = if let Some(session) = session {
            outgoing.inflight = session.outbound;
            ackslog.recorded = session.inbound;
            session.tracker
        } else {
            Tracker::new(client_id.clone())
        };

        let time = match SystemTime::now().duration_since(SystemTime::UNIX_EPOCH) {
            Ok(v) => v.as_millis().to_string(),
            Err(e) => format!("Time error = {e:?}"),
        };

        let event = "connection at ".to_owned() + &time + ", clean = " + &clean_session.to_string();
        connection.events.events.push_back(event);

        if connection.events.events.len() > 10 {
            connection.events.events.pop_front();
        }

        let connection_id = self.connections.insert(connection);
        assert_eq!(self.ibufs.insert(incoming), connection_id);
        assert_eq!(self.obufs.insert(outgoing), connection_id);

        self.connection_map.insert(client_id.clone(), connection_id);
        info!(connection_id, "Client connection registered");

        assert_eq!(self.ackslog.insert(ackslog), connection_id);
        // Rebuild live indexes with the new slot. Reusing the stored requests
        // preserves cursors and avoids a second retained-message replay.
        for request in tracker.data_requests.iter() {
            if let Some(group) = self.shared_subscriptions.get_mut(request.filter.as_ref()) {
                group.offline -= 1;
            }
            self.connections[connection_id].pending_retained += request.retained.len();
            self.register_filter(connection_id, request);
        }
        assert_eq!(self.scheduler.add(tracker), connection_id);

        // Check if there are multiple data requests on same filter.
        debug_assert!(
            self.scheduler
                .check_tracker_duplicates(connection_id)
                .is_none()
        );

        self.router_meters.total_connections += 1;
        if !reply.send(Accepted {
            id: connection_id,
            session_present: previous_session,
            cleanup: self.disconnects.clone(),
        }) {
            self.handle_disconnection(connection_id, None);
            return;
        }

        if previous_session {
            self.obufs[connection_id].replay_pubrels();
            self.scheduler
                .reschedule(connection_id, ScheduleReason::Init);
        } else {
            // No subscription or replay work until the first client packet.
            self.scheduler.trackers[connection_id].pause(PauseReason::Idle);
        }
    }

    fn handle_new_meter(&mut self, tx: Sender<Vec<Meter>>) {
        // A previous exporter may have been stopped before the next sample.
        self.meters.retain(|_, link| !link.is_disconnected());
        self.meters.insert(tx);
    }

    fn handle_new_alert(&mut self, tx: Sender<Vec<Alert>>) {
        let _alert_id = self.alerts.insert(tx);
    }

    fn handle_disconnection(&mut self, id: ConnectionId, reason: Option<DisconnectReasonCode>) {
        // Some clients can choose to send Disconnect packet before network disconnection.
        // This will lead to double Disconnect packets in router `events`
        let client_id = match &self.obufs.get(id) {
            Some(v) => v.client_id.clone(),
            None => {
                error!("no-connection id {} is already gone", id);
                return;
            }
        };

        let span = tracing::info_span!("incoming_disconnect", client_id);
        let _guard = span.enter();

        info!("Disconnecting connection");

        if let Some(reason_code) = reason {
            let outgoing = match self.obufs.get_mut(id) {
                Some(v) => v,
                None => {
                    error!("no-connection id {} is already gone", id);
                    return;
                }
            };

            let disconnect = Disconnect { reason_code };

            let disconnect_notification = Notification::Disconnect(disconnect, None);

            outgoing
                .data_buffer
                .lock()
                .push_back(disconnect_notification);

            outgoing.handle.try_send(()).ok();
        }

        // Remove connection from router
        let mut connection = self.connections.remove(id);
        let now = Instant::now();
        let will = self.pending_wills.disconnect(&mut connection, now);
        let _incoming = self.ibufs.remove(id);
        let outgoing = self.obufs.remove(id);
        let mut tracker = self.scheduler.remove(id);
        self.connection_map.remove(&client_id);
        let ackslog = self.ackslog.remove(id);
        // Scheduled requests are already in the tracker. Recover the rest
        // from their logs and shared groups before removing membership.
        for filter in &connection.subscriptions {
            if let Some(request) = self.take_parked(id, filter) {
                tracker.data_requests.push_back(request);
            }
        }
        let expiry = connection.session_expiry_interval;
        for request in tracker.data_requests.iter() {
            if expiry != 0
                && let Some(group) = self.shared_subscriptions.get_mut(request.filter.as_ref())
            {
                group.offline += 1;
            }
            self.unregister_filter(id, &request.filter);
        }

        // Add disconnection event to metrics
        let time = match SystemTime::now().duration_since(SystemTime::UNIX_EPOCH) {
            Ok(v) => v.as_millis().to_string(),
            Err(e) => format!("Time error = {e:?}"),
        };

        let event = "disconnection at ".to_owned() + &time;
        connection.events.events.push_back(event);

        if connection.events.events.len() > 10 {
            connection.events.events.pop_front();
        }

        // Save state for persistent sessions
        let replaced = if expiry != 0 {
            self.graveyard.save_state(
                SessionState {
                    tracker,
                    inbound: ackslog.recorded,
                    outbound: outgoing.inflight,
                    expires_at: (expiry != u32::MAX)
                        .then(|| now + Duration::from_secs(expiry.into())),
                },
                connection.events,
            )
        } else {
            self.graveyard.save_metrics(client_id, connection.events)
        };
        if let Some(session) = replaced {
            self.release_offline_memberships(&session);
        }
        self.router_meters.total_connections -= 1;
        if let Some(will) = will {
            self.publish_will(will);
        }
    }

    /// Handles new incoming data on a topic
    fn handle_device_payload(&mut self, id: ConnectionId) {
        // TODO: Retun errors and move error handling to the caller
        let incoming = match self.ibufs.get_mut(id) {
            Some(v) => v,
            None => {
                error!("no-connection id {} is already gone", id);
                return;
            }
        };

        let client_id = incoming.client_id.clone();
        let span = tracing::error_span!("incoming_payload", client_id);
        let _guard = span.enter();

        // Instead of exchanging, we should just append new incoming packets inside cache
        let mut packets = incoming.exchange(self.cache.take().unwrap());

        let mut force_ack = false;
        let mut new_data = false;
        let mut disconnect = false;
        let mut disconnect_reason: Option<DisconnectReasonCode> = None;

        // info!("{:15.15}[I] {:20} count = {}", client_id, "packets", packets.len());

        for packet in packets.drain(0..) {
            match packet {
                Packet::Publish(mut publish, mut properties) => {
                    let span = tracing::error_span!("publish", topic = ?publish.topic, pkid = publish.pkid);
                    let _guard = span.enter();

                    let qos = publish.qos;
                    let pkid = publish.pkid;

                    // Resolve aliases before storing QoS 2. Both the alias mapping
                    // and the connection can be gone by the time PUBREL arrives.
                    if let Err(error) =
                        prepare_publish(&mut publish, &mut properties, &mut self.connections[id])
                    {
                        self.router_meters.failed_publishes += 1;
                        disconnect = true;
                        if let RouterError::Disconnect(reason) = error {
                            disconnect_reason = Some(reason);
                        }
                        break;
                    }

                    match qos {
                        QoS::AtLeastOnce => {
                            let puback = PubAck {
                                pkid,
                                reason: PubAckReason::Success,
                            };

                            let ackslog = self.ackslog.get_mut(id).unwrap();
                            ackslog.puback(puback);
                            force_ack = true;
                        }
                        QoS::ExactlyOnce => {
                            let pubrec = PubRec {
                                pkid,
                                reason: PubRecReason::Success,
                            };

                            let ackslog = self.ackslog.get_mut(id).unwrap();
                            ackslog.pubrec(publish, properties, pubrec);
                            force_ack = true;
                            continue;
                        }
                        QoS::AtMostOnce => {
                            // Do nothing
                        }
                    };

                    self.router_meters.total_publishes += 1;

                    // Try to append publish to commitlog
                    match append_publish(
                        (publish.clone(), properties).into(),
                        &mut self.datalog,
                        &mut self.notifications,
                        #[cfg(feature = "validate-tenant-prefix")]
                        self.connections[id].tenant_prefix.as_deref(),
                    ) {
                        Ok(_offset) => {
                            // Even if one of the data in the batch is appended to commitlog,
                            // set new data. This triggers notifications to wake waiters.
                            // Don't overwrite this flag to false if it is already true.
                            new_data = true;
                        }
                        Err(e) => {
                            // Disconnect on bad publishes
                            error!(
                                reason = ?e, "Failed to append to commitlog"
                            );
                            self.router_meters.failed_publishes += 1;
                            disconnect = true;

                            if let RouterError::Disconnect(code) = e {
                                disconnect_reason = Some(code)
                            }

                            break;
                        }
                    };

                    let meter = &mut self.ibufs.get_mut(id).unwrap().meter;
                    if let Err(e) = meter.register_publish(&publish) {
                        error!(
                            reason = ?e, "Failed to write to incoming meter"
                        );
                    };
                }
                Packet::Subscribe(subscribe, props) => {
                    let mut return_codes = Vec::with_capacity(subscribe.filters.len());
                    let pkid = subscribe.pkid;
                    let subscription_id = props.and_then(|p| p.id);
                    for f in &subscribe.filters {
                        let span =
                            tracing::info_span!("subscribe", topic = f.path, pkid = subscribe.pkid);
                        let _guard = span.enter();

                        info!("Adding subscription on topic {}", f.path);
                        let connection = self.connections.get_mut(id).unwrap();

                        if let Err(e) = validate_subscription(connection, f) {
                            warn!(reason = ?e,"Subscription cannot be validated: {}", e);

                            disconnect = true;
                            break;
                        }

                        if subscription_id == Some(0) {
                            error!("Subscription identifier can't be 0");
                            disconnect = true;
                            disconnect_reason = Some(DisconnectReasonCode::ProtocolError);
                            break;
                        }

                        return_codes.push(self.prepare_filter(id, f, subscription_id));
                    }

                    let suback = SubAck { pkid, return_codes };
                    let ackslog = self.ackslog.get_mut(id).unwrap();
                    ackslog.suback(suback);
                    force_ack = true;
                }
                Packet::Unsubscribe(unsubscribe, _) => {
                    let mut reasons = Vec::with_capacity(unsubscribe.filters.len());
                    for filter in &unsubscribe.filters {
                        let connection = &mut self.connections[id];
                        let Some(path) = connection.subscriptions.take(filter.as_str()) else {
                            reasons.push(UnsubAckReason::NoSubscriptionExisted);
                            continue;
                        };
                        if let Some(request) = self
                            .scheduler
                            .remove_request(id, &path)
                            .or_else(|| self.take_unscheduled(id, &path))
                        {
                            self.connections[id].pending_retained -= request.retained.len();
                        }
                        self.unregister_filter(id, filter);
                        self.ibufs[id].meter.unregister_subscription(filter);
                        reasons.push(UnsubAckReason::Success);
                    }
                    self.ackslog[id].unsuback(UnsubAck {
                        pkid: unsubscribe.pkid,
                        reasons,
                    });
                    force_ack = true;
                }
                Packet::PubAck(puback, _) => {
                    let span = tracing::info_span!("puback", pkid = puback.pkid);
                    let _guard = span.enter();

                    let outgoing = self.obufs.get_mut(id).unwrap();
                    let pkid = puback.pkid;
                    if outgoing.register_puback(pkid).is_none() {
                        error!(pkid, "Unexpected acknowledgement for pkid {}", pkid);
                        disconnect = true;
                        break;
                    }

                    self.scheduler.reschedule(id, ScheduleReason::IncomingAck);
                }
                Packet::PubRec(pubrec, _) => {
                    let span = tracing::info_span!("pubrec", pkid = pubrec.pkid);
                    let _guard = span.enter();

                    let outgoing = self.obufs.get_mut(id).unwrap();
                    let pkid = pubrec.pkid;
                    let accepted = matches!(
                        pubrec.reason,
                        PubRecReason::Success | PubRecReason::NoMatchingSubscribers
                    );
                    if outgoing.register_pubrec(pkid, accepted).is_none() {
                        error!(pkid, "Unexpected PUBREC");
                        disconnect = true;
                        break;
                    }
                    self.scheduler.reschedule(id, ScheduleReason::IncomingAck);
                    if !accepted {
                        continue;
                    }
                    let ackslog = self.ackslog.get_mut(id).unwrap();
                    let pubrel = PubRel {
                        pkid: pubrec.pkid,
                        reason: PubRelReason::Success,
                    };

                    ackslog.pubrel(pubrel);
                }
                Packet::PubRel(pubrel, _) => {
                    self.scheduler.reschedule(id, ScheduleReason::IncomingAck);
                    let Some(publication) = self.ackslog[id].pubcomp(pubrel.pkid) else {
                        // A duplicate PUBREL still gets PUBCOMP without a second delivery.
                        continue;
                    };

                    // Try to append publish to commitlog
                    match append_publish(
                        publication,
                        &mut self.datalog,
                        &mut self.notifications,
                        #[cfg(feature = "validate-tenant-prefix")]
                        self.connections[id].tenant_prefix.as_deref(),
                    ) {
                        Ok(_offset) => {
                            // Even if one of the data in the batch is appended to commitlog,
                            // set new data. This triggers notifications to wake waiters.
                            // Don't overwrite this flag to false if it is already true.
                            new_data = true;
                        }
                        Err(e) => {
                            // Disconnect on bad publishes
                            error!(
                                reason = ?e, "Failed to append to commitlog"
                            );
                            self.router_meters.failed_publishes += 1;
                            disconnect = true;
                            break;
                        }
                    };
                }
                Packet::PubComp(pubcomp, _) => {
                    let span = tracing::info_span!("pubcomp", pkid = pubcomp.pkid);
                    let _guard = span.enter();

                    let outgoing = self.obufs.get_mut(id).unwrap();
                    let pkid = pubcomp.pkid;
                    if outgoing.register_pubcomp(pkid).is_none() {
                        error!(
                            pkid,
                            "ack received for pkid {}, but the pkid didn't exists!", pkid
                        );
                        disconnect = true;
                        break;
                    }
                    self.scheduler.reschedule(id, ScheduleReason::IncomingAck);
                }
                Packet::PingReq(_) => {
                    let ackslog = self.ackslog.get_mut(id).unwrap();
                    ackslog.pingresp(PingResp);

                    force_ack = true;
                }
                Packet::Disconnect(packet, properties) => {
                    disconnect = true;
                    let connection = &mut self.connections[id];
                    if let Some(expiry) = properties.and_then(|p| p.session_expiry_interval) {
                        // MQTT 5 §3.14.2.2.2 forbids making a zero interval
                        // persistent. An invalid DISCONNECT does not clear the Will.
                        if connection.session_expiry_interval == 0 && expiry != 0 {
                            disconnect_reason = Some(DisconnectReasonCode::ProtocolError);
                            break;
                        }
                        connection.session_expiry_interval = expiry;
                    }
                    if packet.reason_code != DisconnectReasonCode::DisconnectWithWillMessage {
                        connection.last_will = None;
                    }
                    break;
                }
                incoming => {
                    warn!(packet=?incoming, "Unexpected packet received, ignoring the packet." );
                }
            }
        }

        self.cache = Some(packets);

        if force_ack {
            self.scheduler
                .reschedule(id, ScheduleReason::ControlResponse);
        }

        if new_data {
            self.wake_consumers();
        }

        // Incase BytesMut represents 10 packets, publish error/diconnect event
        // on say 5th packet should not block new data notifications for packets
        // 1 - 4. Hence we use a flag instead of diconnecting immediately
        if disconnect {
            self.handle_disconnection(id, disconnect_reason);
        }
    }

    fn wake_consumers(&mut self) {
        while let Some((id, request)) = self.notifications.pop_front() {
            self.scheduler.track(id, request);
            self.scheduler.reschedule(id, ScheduleReason::FreshData);
        }
        // Quota waiters are not parked on the log. Rotation can remove all
        // live records ahead of a replay without freeing a single send slot.
        for (idx, filter, head) in self.datalog.drain_evictions() {
            while let Some((id, previous)) =
                self.scheduler.advance_evicted_replay(idx, filter, head)
            {
                log_cursor_jump(
                    &mut self.alertlog,
                    &self.obufs[id].client_id,
                    filter,
                    previous,
                    head,
                );
            }
        }
    }

    fn register_filter(&mut self, id: ConnectionId, request: &DataRequest) {
        let filter = &request.filter;
        let connection = &mut self.connections[id];
        connection.subscriptions.insert(filter.clone());
        self.ibufs[id]
            .meter
            .register_subscription(filter.to_string());
        self.subscription_map
            .entry(filter.to_string())
            .or_default()
            .insert(id);
        if shared_filter(filter).is_some() {
            self.shared_subscriptions
                .entry(filter.to_string())
                .or_insert_with(|| {
                    SharedGroup::new(
                        request.cursor,
                        self.datalog.config.shared_subscriptions_strategy.clone(),
                    )
                })
                .add_client(id);
        }
    }

    fn unregister_filter(&mut self, id: ConnectionId, filter: &str) {
        if let Some(members) = self.subscription_map.get_mut(filter) {
            members.remove(&id);
            if members.is_empty() {
                self.subscription_map.remove(filter);
            }
        }
        if let Some(group) = self.shared_subscriptions.get_mut(filter) {
            let selected = group.current_client() == Some(id);
            group.remove_client(id);
            if group.is_empty() {
                self.shared_subscriptions.remove(filter);
            } else if selected {
                activate_shared_member(group, &mut self.datalog, &mut self.scheduler);
            }
        }
    }

    fn take_parked(&mut self, id: ConnectionId, filter: &Arc<str>) -> Option<DataRequest> {
        if let Some(group) = self.shared_subscriptions.get_mut(filter.as_ref())
            && let Some(request) = group.take_waiting(id)
        {
            return Some(request);
        }
        self.datalog
            .waiters_mut(topic_filter(filter))?
            .remove(id, filter)
    }

    // A request outside the scheduler waits on its group or log, or was
    // woken by a PUBLISH earlier in this batch of device packets.
    fn take_unscheduled(&mut self, id: ConnectionId, filter: &Arc<str>) -> Option<DataRequest> {
        self.take_parked(id, filter).or_else(|| {
            let pos = self
                .notifications
                .iter()
                .position(|(owner, request)| *owner == id && request.filter == *filter)?;
            self.notifications.remove(pos).map(|(_, request)| request)
        })
    }

    fn prepare_filter(
        &mut self,
        id: ConnectionId,
        filter: &protocol::Filter,
        subscription_id: Option<usize>,
    ) -> SubscribeReasonCode {
        let connection = &mut self.connections[id];
        let existing = connection.subscriptions.get(filter.path.as_str());
        let replacing = existing.is_some();
        let replay = match filter.retain_forward_rule {
            RetainForwardRule::OnEverySubscribe => true,
            RetainForwardRule::OnNewSubscribe => !replacing,
            RetainForwardRule::Never => false,
        };

        // Check the whole filter before modifying any existing subscription.
        // Stop at the first excess match, even for a very broad wildcard.
        let snapshot = if replay && shared_filter(&filter.path).is_none() {
            let available = MAX_PENDING_RETAINED - connection.pending_retained;
            let Some(snapshot) =
                self.datalog
                    .retained_snapshot(&filter.path, filter.qos, available, Instant::now())
            else {
                return SubscribeReasonCode::QuotaExceeded;
            };
            snapshot
        } else {
            VecDeque::new()
        };

        let granted = match filter.qos {
            QoS::AtMostOnce => SubscribeReasonCode::QoS0,
            QoS::AtLeastOnce => SubscribeReasonCode::QoS1,
            QoS::ExactlyOnce => SubscribeReasonCode::QoS2,
        };
        connection.pending_retained += snapshot.len();
        // Scheduled requests keep their place even when a replay is due.
        // Parked requests only need scheduling if there is a replay to send.
        if let Some(path) = existing {
            let mut request =
                self.scheduler
                    .request_for_replacement(id, path, filter.qos, snapshot.front());
            if request.is_none() && snapshot.is_empty() {
                request = self
                    .shared_subscriptions
                    .get_mut(path.as_ref())
                    .and_then(|group| group.waiting_mut(id))
                    .or_else(|| {
                        self.datalog
                            .waiters_mut(topic_filter(path))
                            .and_then(|waiters| waiters.get_mut(id, path))
                    });
            }
            if let Some(request) = request {
                request.replace_subscription(
                    &mut self.obufs[id],
                    filter.qos,
                    subscription_id,
                    snapshot,
                );
                return granted;
            }
        }

        let previous = existing
            .cloned()
            .and_then(|path| self.take_unscheduled(id, &path));
        let request = if let Some(mut request) = previous {
            request.replace_subscription(
                &mut self.obufs[id],
                filter.qos,
                subscription_id,
                snapshot,
            );
            request
        } else {
            let (filter_idx, cursor) = self.datalog.next_native_offset(topic_filter(&filter.path));
            DataRequest {
                filter: Arc::from(filter.path.as_str()),
                subscription_id,
                filter_idx,
                qos: filter.qos as u8,
                cursor,
                read_count: 0,
                max_count: 100,
                retained: snapshot,
            }
        };
        if !replacing {
            self.register_filter(id, &request);
        }
        self.scheduler.track(id, request);
        self.scheduler.reschedule(id, ScheduleReason::NewFilter);
        granted
    }

    /// When a connection is ready, it should sweep native data from 'datalog',
    /// send data and notifications to consumer.
    /// To activate a connection, first connection's tracker is fetched and
    /// all the requests are handled.
    fn consume(&mut self) -> Option<()> {
        let (id, mut requests) = self.scheduler.poll()?;

        let span = tracing::info_span!("[<] outgoing", connection_id = id);
        let _guard = span.enter();

        let outgoing = match self.obufs.get_mut(id) {
            Some(v) => v,
            None => {
                error!("Connection is already disconnected");
                return Some(());
            }
        };

        let ackslog = self.ackslog.get_mut(id).unwrap();
        let datalog = &mut self.datalog;
        let alertlog = &mut self.alertlog;

        trace!("Consuming requests");

        // We always try to ack when ever a connection is scheduled
        ack_device_data(ackslog, outgoing);
        outgoing.replay_publishes();

        let connection = &mut self.connections[id];

        for _ in 0..MAX_SCHEDULE_ITERATIONS {
            // Retransmissions already had first claim on the quota. Give
            // remaining slots to deferred requests in their original order.
            let deferred = if outgoing.free_slots() > 0 {
                self.scheduler.pop_deferred(id)
            } else {
                None
            };
            let Some(mut request) = deferred.or_else(|| requests.pop_front()) else {
                self.scheduler.pause(id, PauseReason::Idle);
                return Some(());
            };

            // Only the selected member reads the shared cursor or needs a
            // quota slot. Other filters on this connection can keep running.
            let mut shared = self.shared_subscriptions.get_mut(request.filter.as_ref());
            if let Some(group) = &mut shared
                && group.current_client() != Some(id)
            {
                group.park(id, request);
                continue;
            }

            let status = forward_device_data(
                &mut request,
                datalog,
                outgoing,
                alertlog,
                connection,
                shared.as_deref_mut(),
            );
            if let Some(group) = shared
                && group.current_client() != Some(id)
            {
                group.park(id, request);
                activate_shared_member(group, datalog, &mut self.scheduler);
            } else {
                match status {
                    ConsumeStatus::BufferFull | ConsumeStatus::PartialRead => {
                        requests.push_back(request)
                    }
                    ConsumeStatus::InflightFull => self.scheduler.defer(id, request),
                    ConsumeStatus::FilterCaughtup => datalog.park(id, request),
                }
            }
            if matches!(status, ConsumeStatus::BufferFull) {
                self.scheduler.pause(id, PauseReason::Busy);
                break;
            }
        }

        self.scheduler.finish_turn(id, requests);
        Some(())
    }

    fn publish_will(&mut self, pending: Will) {
        let will = pending.message;
        let publish = Publish {
            dup: false,
            qos: will.qos,
            retain: will.retain,
            topic: will.topic,
            pkid: 0,
            payload: will.message,
        };

        let properties = pending.properties.map(|props| PublishProperties {
            payload_format_indicator: props.payload_format_indicator,
            message_expiry_interval: props.message_expiry_interval,
            response_topic: props.response_topic,
            correlation_data: props.correlation_data,
            user_properties: props.user_properties,
            content_type: props.content_type,
            ..Default::default()
        });

        match append_publish(
            (publish, properties).into(),
            &mut self.datalog,
            &mut self.notifications,
            #[cfg(feature = "validate-tenant-prefix")]
            pending.tenant_prefix.as_deref(),
        ) {
            Ok(_) => self.wake_consumers(),
            Err(e) => {
                // Disconnect on bad publishes
                error!(
                    reason = ?e, "Failed to append to commitlog"
                );
                self.router_meters.failed_publishes += 1;
                // Removed disconnect = true from here because we disconnect anyways
            }
        };
    }

    fn send_meters(&mut self) {
        let mut meters = Vec::with_capacity(10);
        if let Some(router_meter) = self.router_meters.get() {
            meters.push(Meter::Router(self.id, router_meter));
        }
        for f in self.subscription_map.keys() {
            let filter = f.to_owned();
            if let Some(subscription_meter) = self.datalog.meter(f).and_then(|meter| meter.get()) {
                meters.push(Meter::Subscription(filter, subscription_meter));
            }
        }

        if !meters.is_empty() {
            self.meters
                .retain(|meter_id, link| match link.try_send(meters.clone()) {
                    Ok(()) => true,
                    Err(flume::TrySendError::Disconnected(_)) => false,
                    Err(flume::TrySendError::Full(_)) => {
                        warn!(meter_id, "Meter queue full, dropping sample");
                        true
                    }
                });
        }
    }

    fn send_alerts(&mut self) {
        let alerts = self.alertlog.take();

        if !alerts.is_empty() {
            let alerts: Vec<Alert> = alerts.into();
            for (meter_id, link) in self.alerts.iter() {
                if let Err(e) = link.try_send(alerts.clone()) {
                    error!(meter_id, "Failed to send alert. Error = {:?}", e);
                }
            }
        }
    }
}

fn prepare_publish(
    publish: &mut Publish,
    properties: &mut Option<PublishProperties>,
    connection: &mut Connection,
) -> Result<(), RouterError> {
    let topic_alias = properties.as_mut().and_then(|p| {
        // clear the received value as it is irrelevant while forwarding publishes
        p.topic_alias.take()
    });

    if properties
        .as_ref()
        .is_some_and(|p| !p.subscription_identifiers.is_empty())
    {
        error!(
            "A PUBLISH packet sent from a Client to a Server MUST NOT contain a Subscription Identifier"
        );
        return Err(RouterError::Disconnect(
            DisconnectReasonCode::MalformedPacket,
        ));
    }

    if let Some(alias) = topic_alias {
        validate_and_set_topic_alias(publish, connection, alias)?;
    }
    Ok(())
}

fn log_cursor_jump(
    alertlog: &mut AlertLog,
    client_id: &str,
    filter: &str,
    previous: Offset,
    start: Offset,
) {
    warn!(request_cursor = ?previous, start_cursor = ?start, filter, "Read cursor jumped");
    alertlog.log(alert::cursorjump(client_id, filter, 0));
}

fn append_publish(
    data: PublishData,
    datalog: &mut DataLog,
    notifications: &mut VecDeque<(ConnectionId, DataRequest)>,
    #[cfg(feature = "validate-tenant-prefix")] tenant_prefix: Option<&str>,
) -> Result<Offset, RouterError> {
    #[cfg(feature = "validate-tenant-prefix")]
    if let Some(prefix) = tenant_prefix
        && !data.publish.topic.starts_with(prefix.as_bytes())
    {
        return Err(RouterError::BadTenant(
            prefix.to_owned(),
            std::str::from_utf8(&data.publish.topic)?.to_owned(),
        ));
    }
    Ok(datalog.append_publication(data, notifications)?)
}

fn validate_and_set_topic_alias(
    publish: &mut Publish,
    connection: &mut Connection,
    alias: u16,
) -> Result<(), RouterError> {
    if alias == 0 || alias > TOPIC_ALIAS_MAX {
        error!("Alias must be greater than 0 and <={TOPIC_ALIAS_MAX}");
        return Err(RouterError::Disconnect(
            DisconnectReasonCode::TopicAliasInvalid,
        ));
    }

    if publish.topic.is_empty() {
        // if publish topic is empty, publisher must have set a valid alias
        let Some(alias_topic) = connection.topic_aliases.get(&alias) else {
            error!("Empty topic name with invalid alias");
            return Err(RouterError::Disconnect(DisconnectReasonCode::ProtocolError));
        };
        // set the publish topic before further processing
        publish.topic = alias_topic.to_owned().into();
    } else {
        // if publish topic isn't empty, that means
        // publisher wants to establish new mapping for topic & alias
        let topic = std::str::from_utf8(&publish.topic)?;
        connection.topic_aliases.insert(alias, topic.to_owned());
        trace!("set alias {alias} for topic {topic}");
    };

    Ok(())
}

/// Sweep ackslog for all the pending acks.
/// We write everything to outgoing buf with out worrying about buffer size
/// because acks most certainly won't cause memory bloat
fn ack_device_data(ackslog: &mut AckLog, outgoing: &mut Outgoing) -> bool {
    let span = tracing::info_span!("outgoing_ack", client_id = outgoing.client_id);
    let _guard = span.enter();

    let acks = ackslog.readv();
    if acks.is_empty() {
        debug!("No acks pending");
        return false;
    }

    let mut count = 0;
    let mut buffer = outgoing.data_buffer.lock();

    // Unlike forwards, we are reading all the pending acks for a given connection.
    // At any given point of time, there can be a max of connection's buffer size
    for ack in acks.drain(..) {
        let pkid = packetid(&ack);
        trace!(pkid, "Ack added for pkid {}", pkid);
        let message = Notification::DeviceAck(ack);
        buffer.push_back(message);
        count += 1;
    }

    debug!(acks_count = count, "Acks sent to device");
    outgoing.handle.try_send(()).ok();
    true
}

// A newly selected member may already be scheduled (e.g. a new subscriber).
// Otherwise move only its request to the log or the scheduler.
fn activate_shared_member(
    group: &mut SharedGroup,
    datalog: &mut DataLog,
    scheduler: &mut Scheduler,
) {
    let Some(id) = group.current_client() else {
        return;
    };
    let Some(mut request) = group.take_waiting(id) else {
        return;
    };
    request.cursor = group.cursor;
    if datalog.is_caught_up(request.filter_idx, group.cursor) {
        datalog.park(id, request);
    } else {
        scheduler.track(id, request);
        scheduler.reschedule(id, ScheduleReason::FreshData);
    }
}

enum ConsumeStatus {
    /// Limit for publishes on outgoing channel reached
    BufferFull,
    /// Limit for inflight publishes on outgoing channel reached
    InflightFull,
    /// All publishes on topic forwarded
    FilterCaughtup,
    /// Some publishes on topic have been forwarded
    PartialRead,
}

/// Forward one batch for this request. A full send window defers the
/// request, while a full transport buffer pauses the entire connection.
fn forward_device_data(
    request: &mut DataRequest,
    datalog: &mut DataLog,
    outgoing: &mut Outgoing,
    alertlog: &mut AlertLog,
    connection: &mut Connection,
    shared_group: Option<&mut SharedGroup>,
) -> ConsumeStatus {
    let span = tracing::info_span!("outgoing_publish", client_id = outgoing.client_id);
    let _guard = span.enter();

    if let Some(ref shared_group) = shared_group {
        // update the request cursor to use shared cursor
        request.cursor = shared_group.cursor;
    }

    trace!(
        "Reading from datalog: {}[{}, {}]",
        request.filter, request.cursor.0, request.cursor.1
    );

    let now = Instant::now();
    let mut publishes = Vec::new();
    // A replacement replay belongs between the live records already in the
    // log and those appended later. Account for rotation before limiting the
    // read, since the store will skip any segments that have been evicted.
    let (cursor, live_limit) = match request.retained.front() {
        Some(delivery) => {
            let cursor = request
                .cursor
                .max(datalog.first_native_offset(request.filter_idx));
            (cursor, delivery.replay_at.saturating_sub(cursor.1))
        }
        None => (request.cursor, u64::MAX),
    };
    let (start, next, caughtup) = if live_limit == 0 {
        // Each replay has its own effective QoS. Only QoS 1 and 2 consume
        // send quota, even when several SUBSCRIBEs share the same filter.
        let mut slots = outgoing.free_slots();
        while (publishes.len() as u64) < datalog.config.max_outgoing_packet_count {
            let Some(delivery) = request.retained.front() else {
                break;
            };
            if delivery.replay_at > cursor.1 {
                break;
            }
            let expired = delivery.data.expiry.expired(now);
            if !expired && delivery.qos != QoS::AtMostOnce {
                if slots == 0 {
                    // Commit a cursor jump caused by eviction before deferring.
                    // The scheduler uses this cursor to identify the blocker.
                    if publishes.is_empty() && cursor == request.cursor {
                        return ConsumeStatus::InflightFull;
                    }
                    break;
                }
                slots -= 1;
            }
            let delivery = request.retained.pop_front().unwrap();
            connection.pending_retained -= 1;
            if !expired {
                let mut data = Arc::unwrap_or_clone(delivery.data);
                data.publish.qos = delivery.qos;
                publishes.push((data, None));
            }
        }
        if request.retained.is_empty() {
            request.retained = VecDeque::new();
        }
        // Schedule the log separately with the current subscription's QoS.
        (cursor, cursor, false)
    } else {
        let mut count = if request.qos == 0 {
            datalog.config.max_outgoing_packet_count
        } else {
            let slots = outgoing.free_slots();
            if slots == 0 {
                // A caught-up filter can wait on the log without a quota slot.
                if request.retained.is_empty() && datalog.is_caught_up(request.filter_idx, cursor) {
                    return ConsumeStatus::FilterCaughtup;
                }
                return ConsumeStatus::InflightFull;
            }
            slots as u64
        };
        if shared_group
            .as_ref()
            .is_some_and(|g| g.strategy == Strategy::RoundRobin)
        {
            count = 1;
        }
        let (position, records) =
            match datalog.native_readv(request.filter_idx, cursor, count.min(live_limit), now) {
                Ok(v) => v,
                Err(e) => {
                    error!(error = ?e, "Failed to read from commitlog {}", e);
                    return ConsumeStatus::FilterCaughtup;
                }
            };
        let max_qos = protocol::qos(request.qos).unwrap();
        publishes.extend(records.into_iter().map(|(mut data, offset)| {
            if data.publish.qos > max_qos {
                data.publish.qos = max_qos;
            }
            (data, Some(offset))
        }));
        match position {
            Position::Next { start, end } => (start, end, false),
            // A replay at the tail still needs a turn, even if every live
            // record in this read expired.
            Position::Done { start, end } => (start, end, request.retained.is_empty()),
        }
    };

    if start != request.cursor {
        log_cursor_jump(
            alertlog,
            &outgoing.client_id,
            &request.filter,
            request.cursor,
            start,
        );
    }

    trace!(
        "Read from commitlog, cursor = {}[{}, {}), read count = {}",
        request.filter,
        next.0,
        next.1,
        publishes.len()
    );

    request.read_count += publishes.len();
    request.cursor = next;
    let status = if caughtup {
        ConsumeStatus::FilterCaughtup
    } else {
        ConsumeStatus::PartialRead
    };
    if let Some(group) = shared_group {
        group.cursor = next;
        // Expired messages consume log positions, not a subscriber's turn.
        if !publishes.is_empty() {
            group.update_next_client();
        }
    }
    if publishes.is_empty() {
        return status;
    }

    // Fill and notify device data
    let forwards = publishes.into_iter().map(|(data, offset)| {
        let PublishData {
            mut publish,
            mut properties,
            expiry,
        } = data;
        expiry.apply(&mut properties, now);

        // DUP describes delivery on this connection only.
        publish.dup = false;
        if let Some(subscription_id) = request.subscription_id {
            // create new props if not already exists
            let mut props = properties.unwrap_or_default();
            props.subscription_identifiers.push(subscription_id);
            properties = Some(props);
        }

        (
            Forward {
                cursor: offset,
                size: 0,
                publish,
                properties,
            },
            expiry,
        )
    });

    let (len, inflight) = outgoing.push_forwards(
        forwards,
        &request.filter,
        connection.broker_topic_aliases.as_mut(),
    );

    debug!(
        inflight_count = inflight,
        forward_count = len,
        "Forwarding publishes, cursor = {}[{}, {}) forward count = {}",
        request.filter,
        request.cursor.0,
        request.cursor.1,
        len
    );

    if len >= MAX_CHANNEL_CAPACITY - 1 {
        debug!("Outgoing channel reached its capacity");
        outgoing.push_notification(Notification::Unschedule);
        outgoing.handle.try_send(()).ok();
        return ConsumeStatus::BufferFull;
    }

    outgoing.handle.try_send(()).ok();

    status
}

fn retrieve_shadow(datalog: &mut DataLog, outgoing: &mut Outgoing, shadow: ShadowRequest) {
    if let Some(reply) = datalog.shadow(&shadow.filter) {
        let publish = reply.0;
        let shadow_reply = router::ShadowReply {
            topic: publish.topic,
            payload: publish.payload,
        };

        // Fill notify shadow
        let message = Notification::Shadow(shadow_reply);
        let len = outgoing.push_notification(message);
        if len >= MAX_CHANNEL_CAPACITY - 1 {
            outgoing.push_notification(Notification::Unschedule);
        }
        outgoing.handle.try_send(()).ok();
    }
}

fn print_status(router: &mut Router, metrics: Print) {
    match metrics {
        Print::Config => {
            let config = &router.datalog.config;
            println!("{config:#?}");
        }
        Print::Router => {
            let metrics = router.router_meters.clone();
            println!("{metrics:#?}");
        }
        Print::Connection(id) => {
            let metrics = router.connection_map.get(&id).map(|v| {
                let c = router
                    .connections
                    .get(*v)
                    .map(|v| v.events.clone())
                    .unwrap();
                let t = router.scheduler.trackers.get(*v).cloned().unwrap();
                (c, t)
            });

            let metrics = match metrics {
                Some(v) => Some(v),
                None => router.graveyard.get(&id).map(|v| {
                    (
                        v.metrics.clone(),
                        v.session_state
                            .as_ref()
                            .map(|s| s.tracker.clone())
                            .unwrap_or_else(|| Tracker::new(id)),
                    )
                }),
            };

            println!("{metrics:#?}");
        }
        Print::Subscriptions => {
            let metrics: HashMap<Filter, Vec<String>> = router
                .subscription_map
                .iter()
                .map(|(filter, connections)| {
                    let connections = connections
                        .iter()
                        .map(|id| router.obufs[*id].client_id.clone())
                        .collect();

                    (filter.to_owned(), connections)
                })
                .collect();

            println!("{metrics:#?}");
        }
        Print::Subscription(filter) => {
            let metrics = router.datalog.meter(&filter);
            println!("{metrics:#?}");
        }
        Print::Waiters(filter) => {
            if let Some(waiters) = router.datalog.waiters(&filter) {
                let v: Vec<(String, DataRequest)> = waiters
                    .iter()
                    .map(|(id, request)| (router.obufs[id].client_id.clone(), request.clone()))
                    .collect();

                println!("{v:#?}");
            }
        }
        Print::ReadyQueue => {
            let metrics = router.scheduler.readyqueue.clone();
            println!("{metrics:#?}");
        }
    };
}

fn validate_subscription(
    connection: &mut Connection,
    filter: &protocol::Filter,
) -> Result<(), RouterError> {
    trace!(
        "validate subscription = {}, tenant = {:?}",
        filter.path, connection.tenant_prefix
    );
    // Ensure that only client devices of the tenant can
    #[cfg(feature = "validate-tenant-prefix")]
    if let Some(tenant_prefix) = &connection.tenant_prefix
        && !filter.path.starts_with(tenant_prefix)
    {
        return Err(RouterError::InvalidFilterPrefix(filter.path.to_owned()));
    }

    if filter.path.starts_with('$') && !filter.path.starts_with("$share") {
        return Err(RouterError::InvalidFilterPrefix(filter.path.to_owned()));
    }

    Ok(())
}

fn validate_clientid(client_id: &str) -> Result<(), RouterError> {
    trace!("Validating Client ID = {}", client_id,);
    // Ensure that only client devices of the tenant can
    if "+$#/".chars().any(|c| client_id.contains(c)) {
        return Err(RouterError::InvalidClientId(client_id.to_string()));
    }

    Ok(())
}

fn shared_filter(filter: &str) -> Option<&str> {
    filter
        .strip_prefix("$share/")?
        .split_once('/')
        .map(|(_, topic)| topic)
}

fn topic_filter(filter: &str) -> &str {
    shared_filter(filter).unwrap_or(filter)
}

#[cfg(test)]
mod registration_tests {
    use super::*;
    use crate::{
        local::{LinkBuilder, RemoteRegistration},
        server::blocking::bounded as run_bounded,
    };
    use std::task::{Context, Poll, Waker};

    fn deadline() -> tokio::time::Instant {
        tokio::time::Instant::now() + Duration::from_secs(10)
    }

    fn router() -> Router {
        Router::new(
            0,
            RouterConfig {
                max_connections: 1,
                max_outgoing_packet_count: 16,
                max_segment_count: 1,
                max_segment_size: 1024,
                ..Default::default()
            },
        )
    }

    fn register_client(router: &mut Router, name: &str, v5: bool) -> RemoteRegistration {
        let (tx, rx) = bounded(1);
        let mut cx = Context::from_waker(Waker::noop());
        let mut setup = std::pin::pin!(LinkBuilder::new(name, tx).build_remote(v5, deadline()));
        assert!(setup.as_mut().poll(&mut cx).is_pending());
        let (id, event) = rx.try_recv().unwrap();
        router.events(id, event);
        let Poll::Ready(Ok(link)) = setup.poll(&mut cx) else {
            panic!("expected registration");
        };
        link
    }

    fn registered_router(v5: bool) -> (Router, RemoteRegistration) {
        let mut router = router();
        let link = register_client(&mut router, "client", v5);
        (router, link)
    }

    fn subscribe(qos: QoS) -> Packet {
        Packet::Subscribe(
            protocol::Subscribe {
                pkid: 1,
                filters: vec![protocol::Filter {
                    path: "a/+".into(),
                    qos,
                    nolocal: false,
                    preserve_retain: false,
                    retain_forward_rule: RetainForwardRule::OnEverySubscribe,
                }],
            },
            None,
        )
    }

    #[test]
    fn replay_boundaries_survive_segment_eviction() {
        for v5 in [false, true] {
            let (mut router, link) = registered_router(v5);
            let id = link.rx.id();
            // The first retained value fills the only segment. Its live
            // record rotates out, but both snapshots still have a place.
            let first = Publish::new("a/b".to_owned(), "x".repeat(1024), true);
            link.tx.buffer().extend([
                subscribe(QoS::AtMostOnce),
                Packet::Publish(first, None),
                subscribe(QoS::AtMostOnce),
                Packet::Publish(Publish::new("a/b", "y", true), None),
                subscribe(QoS::AtMostOnce),
                Packet::Publish(Publish::new("a/b", "z", false), None),
            ]);
            router.handle_device_payload(id);
            router.consume().unwrap();
            let outgoing = router.obufs[id].data_buffer.lock();
            let deliveries: Vec<_> = outgoing
                .iter()
                .filter_map(|n| match n {
                    Notification::Forward(f) => Some((f.publish.payload[0], f.publish.retain)),
                    _ => None,
                })
                .collect();
            assert_eq!(
                deliveries,
                [(b'x', true), (b'y', false), (b'y', true), (b'z', false)]
            );
            assert_eq!(router.connections[id].pending_retained, 0);
        }
    }

    #[test]
    fn shared_requests_sleep_while_the_selected_member_is_blocked() {
        for strategy in [Strategy::RoundRobin, Strategy::Random, Strategy::Sticky] {
            for v5 in [false, true] {
                let mut router = router();
                router.datalog.config.max_connections = 2;
                router.datalog.config.max_outgoing_packet_count = 1;
                router.datalog.config.shared_subscriptions_strategy = strategy.clone();
                let first = register_client(&mut router, "first", v5);
                let second = register_client(&mut router, "second", v5);
                let a = first.rx.id();
                let b = second.rx.id();
                for (id, granted) in [(a, QoS::AtLeastOnce), (b, QoS::AtMostOnce)] {
                    for (path, qos) in [("full", QoS::AtLeastOnce), ("$share/g/work", granted)] {
                        let filter = protocol::Filter {
                            path: path.into(),
                            qos,
                            nolocal: false,
                            preserve_retain: false,
                            retain_forward_rule: RetainForwardRule::Never,
                        };
                        router.prepare_filter(id, &filter, None);
                    }
                }
                // Both members have a full send window and an unread private
                // record. Only the selected member needs quota for shared work.
                let slots = router.obufs[a].free_slots();
                for (topic, count) in [("full", slots + 1), ("work", 2)] {
                    for _ in 0..count {
                        let mut publish = Publish::new(topic, "x", false);
                        publish.qos = QoS::AtLeastOnce;
                        router
                            .datalog
                            .append_publication((publish, None).into(), &mut router.notifications)
                            .unwrap();
                    }
                }
                assert!(
                    (0..8).any(|_| router.consume().is_none()),
                    "{strategy:?} never slept"
                );
                for id in [a, b] {
                    assert_eq!(router.obufs[id].free_slots(), 0);
                    assert_eq!(router.obufs[id].data_buffer.lock().len(), slots);
                }
                // Leaving the group hands off the backlog without another append.
                router.handle_disconnection(a, None);
                assert!((0..8).any(|_| router.consume().is_none()));
                let data = router.obufs[b].data_buffer.lock();
                assert_eq!(data.len(), slots + 2);
                assert!(data.iter().skip(slots).all(|n| matches!(n,
                    Notification::Forward(f) if f.publish.topic == "work" && f.publish.qos == QoS::AtMostOnce
                )));
            }
        }
    }

    #[test]
    fn quota_waiters_yield_across_turns_and_sleep_until_an_ack() {
        for v5 in [false, true] {
            let (mut router, link) = registered_router(v5);
            let id = link.rx.id();
            let slots = router.obufs[id].free_slots();
            let blocked = MAX_SCHEDULE_ITERATIONS + 1;
            // Exhaust the window, queue more blocked replays than fit in a
            // turn, then put a runnable QoS 0 replay at the very end.
            for n in 0..=slots + blocked {
                let path = format!("a/{n}");
                let mut retained = Publish::new(path.clone(), "value".into(), true);
                retained.qos = QoS::AtLeastOnce;
                router
                    .datalog
                    .append_publication((retained, None).into(), &mut router.notifications)
                    .unwrap();
                let filter = protocol::Filter {
                    path,
                    qos: if n == slots + blocked {
                        QoS::AtMostOnce
                    } else {
                        QoS::AtLeastOnce
                    },
                    nolocal: false,
                    preserve_retain: false,
                    retain_forward_rule: RetainForwardRule::OnEverySubscribe,
                };
                router.prepare_filter(id, &filter, None);
            }
            router.consume().unwrap();
            assert!(router.connections[id].pending_retained >= blocked);
            // Each delivered replay can take another turn to park on the log.
            let budget = (2 * (slots + blocked + 1)).div_ceil(MAX_SCHEDULE_ITERATIONS);
            assert!((0..=budget).any(|_| router.consume().is_none()));
            assert_eq!(router.connections[id].pending_retained, blocked);
            let pkid = {
                let mut buffer = router.obufs[id].data_buffer.lock();
                assert_eq!(buffer.len(), slots + 1);
                let Some(Notification::Forward(last)) = buffer.back() else {
                    panic!()
                };
                assert_eq!(last.publish.qos, QoS::AtMostOnce);
                let Some(Notification::Forward(first)) = buffer.pop_front() else {
                    panic!()
                };
                first.publish.pkid
            };

            link.tx.buffer().push_back(Packet::PubAck(
                PubAck {
                    pkid,
                    reason: PubAckReason::Success,
                },
                None,
            ));
            router.handle_device_payload(id);
            router.consume().unwrap();
            assert!(router.consume().is_none());
            assert_eq!(router.connections[id].pending_retained, blocked - 1);
            let buffer = router.obufs[id].data_buffer.lock();
            let Some(Notification::Forward(next)) = buffer.back() else {
                panic!()
            };
            assert_eq!(next.publish.topic.as_ref(), format!("a/{slots}").as_bytes());
        }
    }

    #[test]
    fn replacement_without_replay_updates_the_parked_request_before_scheduling() {
        for v5 in [false, true] {
            let (mut router, link) = registered_router(v5);
            let id = link.rx.id();
            link.tx.buffer().push_back(subscribe(QoS::AtMostOnce));
            router.handle_device_payload(id);
            router.consume().unwrap();

            link.tx.buffer().push_back(subscribe(QoS::AtLeastOnce));
            router.handle_device_payload(id);
            // The SUBACK still needs a turn, but the data request does not.
            assert_eq!(router.scheduler.trackers[id].data_requests.len(), 0);
            let mut parked = router.datalog.waiters("a/+").unwrap().iter();
            let (owner, request) = parked.next().unwrap();
            assert_eq!(owner, id);
            assert_eq!(request.qos, 1);
            assert!(parked.next().is_none());
        }
    }

    #[test]
    fn replacement_reuses_a_waiter_woken_in_the_same_packet_batch() {
        for v5 in [false, true] {
            let (mut router, link) = registered_router(v5);
            let id = link.rx.id();
            link.tx.buffer().push_back(subscribe(QoS::AtMostOnce));
            router.handle_device_payload(id);
            router.consume().unwrap();

            // The PUBLISH moves the request from the log to notifications.
            // SUBSCRIBE must find it there before the batch drains.
            let mut publish = Publish::new("a/b", "queued", false);
            publish.qos = QoS::AtLeastOnce;
            publish.pkid = 2;
            link.tx
                .buffer()
                .extend([Packet::Publish(publish, None), subscribe(QoS::AtLeastOnce)]);
            router.handle_device_payload(id);
            assert_eq!(router.scheduler.trackers[id].data_requests.len(), 1);
            router.consume().unwrap();
            let outgoing = router.obufs[id].data_buffer.lock();
            let mut forwards = outgoing.iter().filter_map(|n| match n {
                Notification::Forward(f) => Some(&f.publish),
                _ => None,
            });
            let delivery = forwards.next().unwrap();
            assert_eq!(delivery.qos, QoS::AtLeastOnce);
            assert_eq!(delivery.payload, "queued");
            assert!(forwards.next().is_none());
            let parked = router.datalog.waiters("a/+").unwrap();
            assert_eq!(parked.iter().count(), 1);
        }
    }

    #[cfg(not(feature = "allow-duplicate-clientid"))]
    #[test]
    fn takeover_at_capacity_invalidates_an_unread_registration_reply() {
        run_bounded(|| {
            let mut router = router();
            let (tx, rx) = bounded(2);
            let mut cx = Context::from_waker(Waker::noop());
            let mut old =
                Box::pin(LinkBuilder::new("client", tx.clone()).build_remote(true, deadline()));
            let mut new = Box::pin(LinkBuilder::new("client", tx).build_remote(false, deadline()));
            assert!(old.as_mut().poll(&mut cx).is_pending());
            assert!(new.as_mut().poll(&mut cx).is_pending());
            router.run_inner(&rx).unwrap();
            assert!(matches!(old.as_mut().poll(&mut cx), Poll::Ready(Err(_))));
            assert!(matches!(new.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
            assert_eq!(router.connections.len(), 1);
        });
    }

    #[test]
    fn full_queue_orders_disconnect_before_a_later_registration() {
        run_bounded(|| {
            for v5 in [false, true] {
                let mut router = router();
                let (tx, rx) = bounded(1);
                let mut cx = Context::from_waker(Waker::noop());
                let mut old = std::pin::pin!(
                    LinkBuilder::new("old", tx.clone()).build_remote(v5, deadline())
                );
                assert!(old.as_mut().poll(&mut cx).is_pending());
                router.run_inner(&rx).unwrap();
                let Poll::Ready(Ok(link)) = old.as_mut().poll(&mut cx) else {
                    panic!("expected initial registration");
                };

                tx.try_send((0, Event::SendAlerts)).unwrap();
                drop(link);
                // Simulate freeing one slot midway through a router batch.
                // A later CONNECT must not overtake the blocked disconnect.
                let (id, event) = rx.try_recv().unwrap();
                router.events(id, event);
                let mut new =
                    std::pin::pin!(LinkBuilder::new("next", tx).build_remote(v5, deadline()));
                assert!(new.as_mut().poll(&mut cx).is_pending());
                router.run_inner(&rx).unwrap();
                let Poll::Ready(Ok(RemoteRegistration { rx: receiver, .. })) =
                    new.as_mut().poll(&mut cx)
                else {
                    panic!("replacement was rejected at capacity");
                };
                assert_eq!(router.connection_map["next"], receiver.id());
                drop(receiver);
                // The blocked send must not keep the router alive on shutdown.
                assert!(router.run_inner(&rx).is_err());
                assert!(router.connections.is_empty());
            }
        });
    }

    #[test]
    fn a_disconnect_burst_uses_one_waiter_and_yields_between_router_batches() {
        run_bounded(|| {
            for v5 in [false, true] {
                let mut router = router();
                let (tx, rx) = bounded(1);
                let mut cx = Context::from_waker(Waker::noop());
                let mut old = std::pin::pin!(
                    LinkBuilder::new("old", tx.clone()).build_remote(v5, deadline())
                );
                assert!(old.as_mut().poll(&mut cx).is_pending());
                router.run_inner(&rx).unwrap();
                let Poll::Ready(Ok(link)) = old.as_mut().poll(&mut cx) else {
                    panic!("expected initial registration");
                };

                // Many obsolete owners followed by the actual owner of the slot.
                tx.try_send((0, Event::SendAlerts)).unwrap();
                let stale = OutgoingBuffer::default();
                let senders = tx.sender_count();
                for _ in 0..16_000 {
                    router.disconnects.submit(&tx, link.rx.id(), &stale);
                }
                assert_eq!(tx.sender_count(), senders + 1);
                drop(link);
                let mut new =
                    std::pin::pin!(LinkBuilder::new("next", tx).build_remote(v5, deadline()));
                assert!(new.as_mut().poll(&mut cx).is_pending());
                router.run_inner(&rx).unwrap();
                assert!(router.connection_map.contains_key("old"));
                assert!(new.as_mut().poll(&mut cx).is_pending());

                while router.draining_disconnects.len() != 0 {
                    router.run_inner(&rx).unwrap();
                }
                assert!(matches!(new.as_mut().poll(&mut cx), Poll::Ready(Ok(_))));
                assert!(router.run_inner(&rx).is_err());
                assert!(router.connections.is_empty());
            }
        });
    }

    #[cfg(not(feature = "allow-duplicate-clientid"))]
    #[test]
    fn takeover_invalidates_a_delayed_synchronous_reply() {
        use crate::{local::LinkError, router::Reply};
        run_bounded(|| {
            let mut router = router();
            let (tx, rx) = bounded(2);
            let first = tx.clone();
            let worker = thread::spawn(move || LinkBuilder::new("client", first).build());
            let (id, Event::Connect(mut request)) = rx.recv().unwrap() else {
                panic!("expected registration");
            };
            // Hold the real acceptance until the second link owns the slot.
            let (gate, accepted) = bounded(1);
            let Reply::Local(reply) = std::mem::replace(&mut request.reply, Reply::Local(gate))
            else {
                panic!("expected a local reply");
            };
            router.events(id, Event::Connect(request));
            let mut cx = Context::from_waker(Waker::noop());
            let mut replacement =
                Box::pin(LinkBuilder::new("client", tx).build_remote(false, deadline()));
            assert!(replacement.as_mut().poll(&mut cx).is_pending());
            router.run_inner(&rx).unwrap();
            reply.send(accepted.try_recv().unwrap()).unwrap();
            assert!(matches!(
                worker.join().unwrap(),
                Err(LinkError::Recv(RecvError::Disconnected))
            ));
            assert!(matches!(
                replacement.as_mut().poll(&mut cx),
                Poll::Ready(Ok(_))
            ));
        });
    }

    #[cfg(not(feature = "allow-duplicate-clientid"))]
    #[tokio::test(start_paused = true)]
    async fn abandoned_clean_registration_preserves_the_owner_and_session() {
        for v5 in [false, true] {
            let mut router = router();
            let (tx, rx) = bounded(1);
            let mut cx = Context::from_waker(Waker::noop());
            let persistent = || {
                LinkBuilder::new("client", tx.clone())
                    .clean_session(false)
                    .build_remote(v5, deadline())
            };
            let mut active = Box::pin(persistent());
            assert!(active.as_mut().poll(&mut cx).is_pending());
            assert_eq!(rx.len(), 1);
            router.run_inner(&rx).unwrap();
            let Poll::Ready(Ok(old)) = active.as_mut().poll(&mut cx) else {
                panic!("expected initial registration");
            };
            let id = old.rx.id();
            let owner = router.obufs[id].buffer();

            // Simulate cancellation or expiry after duplicate-ID lookup.
            for cancel in [true, false] {
                let mut clean = Box::pin(
                    LinkBuilder::new("client", tx.clone())
                        .clean_session(true)
                        .build_remote(v5, deadline()),
                );
                assert!(clean.as_mut().poll(&mut cx).is_pending());
                let (_, Event::Connect(request)) = rx.try_recv().unwrap() else {
                    panic!("expected registration");
                };
                assert!(!request.reply.is_cancelled());
                let previous = router
                    .connection_map
                    .get(&request.outgoing.client_id)
                    .copied();
                assert_eq!(previous, Some(id));
                if cancel {
                    drop(clean);
                } else {
                    tokio::time::advance(Duration::from_secs(10)).await;
                }
                router.commit_registration(*request, previous);
                assert!(router.owns_output(id, &owner));
                assert!(!old.takeover.has_started());
                assert!(
                    std::pin::pin!(old.takeover.wait())
                        .poll(&mut cx)
                        .is_pending()
                );
            }

            drop(old);
            assert_eq!(rx.len(), 1);
            router.run_inner(&rx).unwrap();
            let mut resume = Box::pin(persistent());
            assert!(resume.as_mut().poll(&mut cx).is_pending());
            assert_eq!(rx.len(), 1);
            router.run_inner(&rx).unwrap();
            let Poll::Ready(Ok(resumed)) = resume.as_mut().poll(&mut cx) else {
                panic!("expected resumption");
            };
            assert!(resumed.ack.session_present);
        }
    }

    #[cfg(not(feature = "allow-duplicate-clientid"))]
    async fn connected_link<P: protocol::Protocol>(
        protocol: P,
        (socket, mut peer): (
            impl crate::link::network::N + 'static,
            tokio::io::DuplexStream,
        ),
        router: &mut Router,
        tx: &Sender<(ConnectionId, Event)>,
        rx: &Receiver<(ConnectionId, Event)>,
    ) -> (crate::link::remote::RemoteLink<P>, tokio::io::DuplexStream) {
        use crate::link::{network::Network, remote::RemoteLink};
        use tokio::io::AsyncReadExt;
        let network = Network::new(Box::new(socket), 1024, 16, protocol);
        let connect = protocol::Connect {
            keep_alive: 30,
            client_id: "client".into(),
            clean_session: true,
        };
        let packet = Packet::Connect(connect, None, None, None, None);
        let mut setup = Box::pin(RemoteLink::new(
            tx.clone(),
            None,
            network,
            packet,
            false,
            None,
            deadline(),
        ));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(setup.as_mut().poll(&mut cx).is_pending());
        assert_eq!(rx.len(), 1);
        router.run_inner(rx).unwrap();
        let (link, ()) = tokio::join!(setup, async {
            assert_eq!(peer.read_u8().await.unwrap(), 0x20);
            let len = peer.read_u8().await.unwrap();
            peer.read_exact(&mut vec![0; len as usize]).await.unwrap();
        });
        (link.unwrap(), peer)
    }

    #[cfg(not(feature = "allow-duplicate-clientid"))]
    #[tokio::test(start_paused = true)]
    async fn takeover_drains_disconnect_when_a_pending_read_returns_eof() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        async fn check(protocol: impl protocol::Protocol) {
            let v5 = protocol.supports_server_disconnect();
            let mut router = router();
            let (tx, rx) = bounded(2);
            let (link, mut peer) =
                connected_link(protocol, tokio::io::duplex(128), &mut router, &tx, &rx).await;
            let mut old = Box::pin(link.start());
            let mut cx = Context::from_waker(Waker::noop());
            assert!(old.as_mut().poll(&mut cx).is_pending());

            let mut replacement =
                Box::pin(LinkBuilder::new("client", tx).build_remote(!v5, deadline()));
            assert!(replacement.as_mut().poll(&mut cx).is_pending());
            let (id, connect) = rx.try_recv().unwrap();

            // Pause takeover between signalling the old task and queuing
            // DISCONNECT so EOF is the only ready branch of its inner select.
            let owner = router.connection_map["client"];
            router.connections[owner].takeover.take().unwrap().signal();
            peer.shutdown().await.unwrap();
            if v5 {
                assert!(old.as_mut().poll(&mut cx).is_pending());
            }
            router.events(id, connect);
            let _new = replacement.await.unwrap();
            old.await.unwrap();

            let mut received = Vec::new();
            peer.read_to_end(&mut received).await.unwrap();
            if v5 {
                assert_eq!(received, [0xe0, 1, 0x8e]);
            } else {
                assert!(received.is_empty());
            }
        }

        tokio::time::timeout(Duration::from_secs(2), async {
            check(protocol::v4::V4).await;
            check(protocol::v5::V5).await;
        })
        .await
        .unwrap();
    }

    #[cfg(not(feature = "allow-duplicate-clientid"))]
    #[tokio::test(start_paused = true)]
    async fn takeover_during_poll_read_sends_disconnect_before_closing_on_eof() {
        use parking_lot::Mutex;
        use std::pin::Pin;
        use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};

        struct ReplaceOnRead {
            router: Arc<Mutex<Option<Router>>>,
            events: Receiver<(ConnectionId, Event)>,
        }

        impl AsyncRead for ReplaceOnRead {
            fn poll_read(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
                _: &mut ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                // Commit the replacement and return EOF without giving the
                // outer select a chance to poll the takeover signal again.
                let (id, connect) = self.events.try_recv().unwrap();
                self.router.lock().as_mut().unwrap().events(id, connect);
                Poll::Ready(Ok(()))
            }
        }

        async fn check(protocol: impl protocol::Protocol) {
            let v5 = protocol.supports_server_disconnect();
            let (tx, rx) = bounded(2);
            let mut router = router();
            let shared = Arc::new(Mutex::new(None));
            let reader = ReplaceOnRead {
                router: shared.clone(),
                events: rx.clone(),
            };
            let (socket, peer) = tokio::io::duplex(128);
            let socket = tokio::io::join(reader, socket);
            let (link, mut peer) =
                connected_link(protocol, (socket, peer), &mut router, &tx, &rx).await;
            *shared.lock() = Some(router);

            let mut replacement =
                Box::pin(LinkBuilder::new("client", tx).build_remote(!v5, deadline()));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(replacement.as_mut().poll(&mut cx).is_pending());
            let result = link.start().await;
            let _new = replacement.await.unwrap();
            let mut received = Vec::new();
            peer.read_to_end(&mut received).await.unwrap();
            if v5 {
                assert_eq!(received, [0xe0, 1, 0x8e]);
            } else {
                assert!(received.is_empty());
            }
            result.unwrap();
        }

        tokio::time::timeout(Duration::from_secs(2), async {
            check(protocol::v5::V5).await;
            check(protocol::v4::V4).await;
        })
        .await
        .unwrap();
    }

    #[cfg(not(feature = "allow-duplicate-clientid"))]
    #[tokio::test(start_paused = true)]
    async fn takeover_bypasses_blocked_router_sends_without_interrupting_a_frame() {
        use crate::router::Ack;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        #[derive(Clone, Copy)]
        enum Blocked {
            Notify,
            Wake,
            PartialWriteBeforeWake,
        }

        async fn check(protocol: impl protocol::Protocol, blocked: Blocked) {
            let v5 = protocol.supports_server_disconnect();
            let partial = matches!(blocked, Blocked::PartialWriteBeforeWake);
            let mut router = router();
            let (tx, rx) = bounded(1);
            let (link, mut peer) = connected_link(
                protocol,
                tokio::io::duplex(if partial { 1 } else { 128 }),
                &mut router,
                &tx,
                &rx,
            )
            .await;
            let mut old = Box::pin(link.start());
            let mut cx = Context::from_waker(Waker::noop());

            // The router is handling CONNECT when another event fills the queue.
            let mut replacement =
                Box::pin(LinkBuilder::new("client", tx.clone()).build_remote(!v5, deadline()));
            assert!(replacement.as_mut().poll(&mut cx).is_pending());
            let (id, connect) = rx.try_recv().unwrap();
            tx.try_send((0, Event::SendAlerts)).unwrap();
            match blocked {
                Blocked::Notify => peer.write_all(&[0xc0, 0]).await.unwrap(),
                Blocked::Wake | Blocked::PartialWriteBeforeWake => {
                    let outgoing = &mut router.obufs[router.connection_map["client"]];
                    outgoing.push_notification(Notification::DeviceAck(Ack::PingResp(PingResp)));
                    outgoing.push_notification(Notification::Unschedule);
                    outgoing.handle.try_send(()).unwrap();
                }
            }
            assert!(old.as_mut().poll(&mut cx).is_pending());
            router.events(id, connect);
            let Poll::Ready(Ok(new)) = replacement.as_mut().poll(&mut cx) else {
                panic!("expected takeover");
            };
            assert_eq!(router.connection_map["client"], new.rx.id());

            // Keep the router queue full. Only the socket can make progress.
            let mut received = Vec::new();
            let (result, read) = tokio::join!(old, peer.read_to_end(&mut received));
            result.unwrap();
            read.unwrap();
            let mut expected = match blocked {
                Blocked::Notify => vec![],
                Blocked::PartialWriteBeforeWake if !v5 => vec![0xd0],
                _ => vec![0xd0, 0],
            };
            if v5 {
                expected.extend([0xe0, 1, 0x8e]);
            }
            assert_eq!(received, expected);
            assert!(matches!(rx.try_recv(), Ok((_, Event::SendAlerts))));
            assert!(rx.is_empty(), "obsolete send survived takeover");
        }

        for blocked in [
            Blocked::Notify,
            Blocked::Wake,
            Blocked::PartialWriteBeforeWake,
        ] {
            tokio::time::timeout(Duration::from_millis(500), async {
                check(protocol::v4::V4, blocked).await;
                check(protocol::v5::V5, blocked).await;
            })
            .await
            .unwrap();
        }
    }

    #[cfg(not(feature = "allow-duplicate-clientid"))]
    #[tokio::test(start_paused = true)]
    async fn takeover_closes_a_backpressured_link_even_during_an_earlier_write() {
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            time::timeout,
        };

        async fn check(protocol: impl protocol::Protocol, earlier_write: bool) {
            let v5 = protocol.supports_server_disconnect();
            let mut router = router();
            let (tx, rx) = bounded(4);
            let (link, mut peer) =
                connected_link(protocol, tokio::io::duplex(1), &mut router, &tx, &rx).await;
            let mut old = Box::pin(link.start());
            let mut cx = Context::from_waker(Waker::noop());
            if earlier_write {
                // The one-byte socket will hold only the PINGRESP header.
                for byte in [0xc0, 0] {
                    peer.write_u8(byte).await.unwrap();
                    assert!(old.as_mut().poll(&mut cx).is_pending());
                }
                assert_eq!(rx.len(), 1);
                router.run_inner(&rx).unwrap();
                assert!(old.as_mut().poll(&mut cx).is_pending());
            }
            let mut replacement =
                Box::pin(LinkBuilder::new("client", tx).build_remote(!v5, deadline()));
            assert!(replacement.as_mut().poll(&mut cx).is_pending());
            assert_eq!(rx.len(), 1);
            router.run_inner(&rx).unwrap();
            let Poll::Ready(Ok(new)) = replacement.as_mut().poll(&mut cx) else {
                panic!("takeover must not wait for the old socket");
            };
            assert_eq!(router.connection_map["client"], new.rx.id());
            if v5 {
                assert!(old.as_mut().poll(&mut cx).is_pending());
                timeout(Duration::from_secs(2), old).await.unwrap().unwrap();
            } else {
                assert!(matches!(old.as_mut().poll(&mut cx), Poll::Ready(Ok(()))));
            }
            let mut received = Vec::new();
            peer.read_to_end(&mut received).await.unwrap();
            if earlier_write {
                assert_eq!(received, [0xd0]);
            } else if v5 {
                assert_eq!(received, [0xe0]);
            } else {
                assert!(received.is_empty());
            }
            assert!(
                rx.is_empty(),
                "stale link must not disconnect the replacement"
            );
        }

        for earlier_write in [false, true] {
            timeout(Duration::from_secs(5), async {
                check(protocol::v4::V4, earlier_write).await;
                check(protocol::v5::V5, earlier_write).await;
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn expired_setup_cannot_register_or_complete_connack() {
        use crate::link::{
            network::Network,
            remote::{Error, RemoteLink},
        };
        use tokio::{
            io::AsyncReadExt,
            time::{advance, timeout, timeout_at},
        };

        #[derive(Clone, Copy)]
        enum ExpireAt {
            BeforeRegistration,
            ReadyReply,
            PartialWrite,
        }

        async fn check(protocol: impl protocol::Protocol, stage: ExpireAt) {
            let capacity = if matches!(stage, ExpireAt::PartialWrite) {
                1
            } else {
                256
            };
            let mut router = router();
            let (tx, rx) = bounded(1);
            let (socket, mut peer) = tokio::io::duplex(capacity);
            let network = Network::new(Box::new(socket), 1024, 16, protocol);
            let connect = protocol::Connect {
                keep_alive: 30,
                client_id: "late".into(),
                clean_session: true,
            };
            let packet = Packet::Connect(connect, None, None, None, None);
            let deadline = deadline();
            let link = RemoteLink::new(tx.clone(), None, network, packet, false, None, deadline);
            let mut setup = Box::pin(timeout_at(deadline, link));
            let mut cx = Context::from_waker(Waker::noop());
            if !matches!(stage, ExpireAt::BeforeRegistration) {
                assert!(setup.as_mut().poll(&mut cx).is_pending());
                assert_eq!(rx.len(), 1);
                router.run_inner(&rx).unwrap();
                assert_eq!(router.connections.len(), 1);
            }
            if matches!(stage, ExpireAt::PartialWrite) {
                // Let just the packet type through, then free write capacity.
                assert!(setup.as_mut().poll(&mut cx).is_pending());
                assert_eq!(peer.read_u8().await.unwrap(), 0x20);
            }

            // The setup future and its timer are ready on the same poll.
            advance(Duration::from_secs(11)).await;
            assert!(matches!(
                setup.await,
                Ok(Err(Error::Network(
                    crate::link::network::Error::SetupTimeout
                )))
            ));
            assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
            if matches!(stage, ExpireAt::BeforeRegistration) {
                assert!(rx.is_empty());
            } else {
                assert_eq!(rx.len(), 1);
                router.run_inner(&rx).unwrap();
            }
            assert!(router.connections.is_empty());
        }
        for stage in [
            ExpireAt::BeforeRegistration,
            ExpireAt::ReadyReply,
            ExpireAt::PartialWrite,
        ] {
            timeout(Duration::from_secs(30), async {
                check(protocol::v4::V4, stage).await;
                check(protocol::v5::V5, stage).await;
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn queued_registration_cannot_take_over_after_its_deadline() {
        for v5 in [false, true] {
            let mut router = router();
            let (tx, rx) = bounded(2);
            let mut cx = Context::from_waker(Waker::noop());
            let mut active =
                std::pin::pin!(LinkBuilder::new("client", tx.clone()).build_remote(v5, deadline()));
            assert!(active.as_mut().poll(&mut cx).is_pending());
            assert_eq!(rx.len(), 1);
            router.run_inner(&rx).unwrap();
            let Poll::Ready(Ok(RemoteRegistration { rx: receiver, .. })) =
                active.as_mut().poll(&mut cx)
            else {
                panic!("expected initial registration");
            };
            let owner = router.obufs[receiver.id()].buffer();
            let mut late =
                std::pin::pin!(LinkBuilder::new("client", tx.clone()).build_remote(v5, deadline()));
            assert!(late.as_mut().poll(&mut cx).is_pending());
            assert_eq!(rx.len(), 1);
            tokio::time::advance(Duration::from_secs(10)).await;
            router.run_inner(&rx).unwrap();
            assert!(matches!(late.as_mut().poll(&mut cx), Poll::Ready(Err(_))));
            assert!(router.owns_output(receiver.id(), &owner));
        }
    }

    // Poll the link and router independently to cancel at exact handoff points.
    #[test]
    fn cancellation_before_and_after_acceptance_releases_capacity_with_a_full_queue() {
        run_bounded(|| {
            let mut router = router();
            let (tx, rx) = bounded(1);
            let mut cx = Context::from_waker(Waker::noop());

            let mut before =
                Box::pin(LinkBuilder::new("first", tx.clone()).build_remote(false, deadline()));
            assert!(before.as_mut().poll(&mut cx).is_pending());
            drop(before);
            router.run_inner(&rx).unwrap();
            assert!(router.connections.is_empty());

            let mut after =
                Box::pin(LinkBuilder::new("second", tx.clone()).build_remote(true, deadline()));
            assert!(after.as_mut().poll(&mut cx).is_pending());
            router.run_inner(&rx).unwrap();
            assert_eq!(router.connections.len(), 1);
            tx.try_send((0, Event::SendAlerts)).unwrap();
            drop(after);
            router.run_inner(&rx).unwrap();
            assert!(router.connections.is_empty());
            assert_eq!(router.router_meters.total_connections, 0);
        });
    }

    #[test]
    fn cleanup_when_full_preserves_the_last_batch_and_ignores_old_wakeups() {
        run_bounded(|| {
            let mut router = router();
            let (tx, rx) = bounded(1);
            let mut cx = Context::from_waker(Waker::noop());
            let mut request = std::pin::pin!(
                LinkBuilder::new("first", tx.clone())
                    .clean_session(false)
                    .build_remote(true, deadline()),
            );
            assert!(request.as_mut().poll(&mut cx).is_pending());
            router.run_inner(&rx).unwrap();
            let Poll::Ready(Ok(RemoteRegistration {
                tx: old,
                rx: receiver,
                ..
            })) = request.as_mut().poll(&mut cx)
            else {
                panic!("expected an accepted link");
            };
            let id = receiver.id();
            let input = router.ibufs[id].buffer();
            let output = router.obufs[id].buffer();
            // A final DISCONNECT shortens session expiry. Dropping a full link
            // must not bypass this queued packet and save the old session.
            old.buffer().push_back(Packet::Disconnect(
                Disconnect {
                    reason_code: DisconnectReasonCode::NormalDisconnection,
                },
                Some(protocol::DisconnectProperties {
                    session_expiry_interval: Some(0),
                    reason_string: None,
                    user_properties: Vec::new(),
                    server_reference: None,
                }),
            ));
            tx.try_send((id, Event::DeviceData(input.clone()))).unwrap();
            drop(receiver);
            router.run_inner(&rx).unwrap();
            assert!(router.connections.is_empty());
            assert!(
                router
                    .graveyard
                    .get("first")
                    .unwrap()
                    .session_state
                    .is_none()
            );

            let mut replacement =
                std::pin::pin!(LinkBuilder::new("next", tx).build_remote(false, deadline()));
            assert!(replacement.as_mut().poll(&mut cx).is_pending());
            router.run_inner(&rx).unwrap();
            assert_eq!(router.connection_map["next"], id);
            router.ibufs[id]
                .buffer
                .lock()
                .push_back(Packet::PingReq(protocol::PingReq));
            router.events(id, Event::DeviceData(input));
            router.events(id, Event::Ready(output.clone()));
            router.events(id, Event::Disconnect(output));
            assert_eq!(router.ibufs[id].buffer.lock().len(), 1);
            assert!(router.scheduler.readyqueue.is_empty());
        });
    }
}

// #[cfg(test)]
// #[allow(non_snake_case)]
// mod test {
//     use std::{
//         thread,
//         time::{Duration, Instant},
//     };

//     use bytes::BytesMut;

//     use super::*;
//     use crate::{
//         link::local::*,
//         protocol::v4::{self, subscribe::SubscribeFilter, QoS},
//         router::ConnectionMeter,
//     };

//     /// Create a router and n connections
//     fn new_router(count: usize, clean: bool) -> (Router, VecDeque<(LinkTx, LinkRx)>) {
//         let config = RouterConfig {
//             instant_ack: true,
//             max_segment_size: 1024 * 10, // 10 KB
//             max_mem_segments: 10,
//             max_disk_segments: 0,
//             max_read_len: 128,
//             log_dir: None,
//             max_connections: 128,
//             dynamic_log: false,
//         };

//         let mut router = Router::new(0, config);
//         let link = router.link();
//         let handle = thread::spawn(move || {
//             (0..count)
//                 .map(|i| Link::new(&format!("link-{}", i), link.clone(), clean))
//                 .collect::<VecDeque<Result<_, _>>>()
//         });

//         router.run_exact(count).unwrap();
//         let links = handle
//             .join()
//             .unwrap()
//             .into_iter()
//             .map(|x| x.unwrap())
//             .collect();
//         (router, links)
//     }

//     fn reconnect(router: &mut Router, link_id: usize, clean: bool) -> (LinkTx, LinkRx) {
//         let link = router.link();
//         let handle =
//             thread::spawn(move || Link::new(&format!("link-{}", link_id), link, clean).unwrap());
//         router.run(1).unwrap();
//         handle.join().unwrap()
//     }

//     #[test]
//     fn test_graveyard_retreive_metrics_always() {
//         let (mut router, mut links) = new_router(1, false);
//         let (tx, _) = links.pop_front().unwrap();
//         let id = tx.connection_id;
//         let conn = router.connections.get_mut(id).unwrap();
//         conn.meter = ConnectionMeter {
//             publish_size: 1000,
//             publish_count: 1000,
//             subscriptions: HashSet::new(),
//             events: conn.meter.events.clone(),
//         };
//         conn.meter.push_event("graveyard-testing".to_string());
//         router.handle_disconnection(id);

//         let (tx, _) = reconnect(&mut router, 0, false);
//         let id = tx.connection_id;
//         let conn = router.connections.get_mut(id).unwrap();
//         assert_eq!(conn.meter.publish_size, 1000);
//         assert_eq!(conn.meter.publish_count, 1000);
//         assert_eq!(conn.meter.events.len(), 4);

//         let (mut router, mut links) = new_router(1, true);
//         let (tx, _) = links.pop_front().unwrap();
//         let id = tx.connection_id;
//         let conn = router.connections.get_mut(id).unwrap();
//         conn.meter = ConnectionMeter {
//             publish_size: 1000,
//             publish_count: 1000,
//             subscriptions: HashSet::new(),
//             events: conn.meter.events.clone(),
//         };
//         conn.meter.push_event("graveyard-testing".to_string());
//         router.handle_disconnection(id);

//         let (tx, _) = reconnect(&mut router, 0, true);
//         let id = tx.connection_id;
//         let conn = router.connections.get_mut(id).unwrap();
//         assert_eq!(conn.meter.publish_size, 1000);
//         assert_eq!(conn.meter.publish_count, 1000);
//         assert_eq!(conn.meter.events.len(), 4);
//     }

//     #[test]
//     #[should_panic]
//     fn test_blocking_too_many_connections() {
//         new_router(512, true);
//     }

//     #[test]
//     fn test_not_clean_sessions() {
//         // called once per data push (subscribe to 2 topics in our case)
//         // called once per each sub topic
//         // if prepare_data_request called, then Tracker::register_data_request is also called so
//         // no need to check separately for that

//         let (mut router, mut links) = new_router(2, false);
//         let (tx1, mut rx1) = links.pop_front().unwrap();
//         let id1 = tx1.connection_id;
//         let (tx2, mut rx2) = links.pop_front().unwrap();
//         let id2 = tx2.connection_id;

//         // manually subscribing to avoid calling Router::run(), so that we can see and test changes
//         // in Router::readyqueue.
//         let mut buf = BytesMut::new();
//         v4::subscribe::write(
//             vec![
//                 SubscribeFilter::new("hello/1/world".to_string(), QoS::AtMostOnce),
//                 SubscribeFilter::new("hello/2/world".to_string(), QoS::AtMostOnce),
//             ],
//             0,
//             &mut buf,
//         )
//         .unwrap();
//         let buf = buf.freeze();
//         {
//             let incoming = router.ibufs.get_mut(id1).unwrap();
//             let mut recv_buf = incoming.buffer.lock();
//             recv_buf.push_back(buf.clone());
//             assert_eq!(router.subscription_map.len(), 0);
//         }
//         {
//             let incoming = router.ibufs.get_mut(id2).unwrap();
//             let mut recv_buf = incoming.buffer.lock();
//             recv_buf.push_back(buf.clone());
//             assert_eq!(router.subscription_map.len(), 0);
//         }

//         router.handle_device_payload(id1);
//         assert_eq!(router.subscription_map.len(), 2);
//         assert_eq!(router.readyqueue.len(), 1);
//         router.consume(id1);
//         assert_eq!(
//             router
//                 .datalog
//                 .waiters(&"hello/1/world".to_string())
//                 .unwrap()
//                 .waiters()
//                 .len(),
//             1
//         );
//         assert_eq!(
//             router
//                 .datalog
//                 .waiters(&"hello/2/world".to_string())
//                 .unwrap()
//                 .waiters()
//                 .len(),
//             1
//         );

//         router.handle_device_payload(id2);
//         assert_eq!(router.subscription_map.len(), 2);
//         assert_eq!(router.readyqueue.len(), 2);
//         router.consume(id2);
//         assert_eq!(
//             router
//                 .datalog
//                 .waiters(&"hello/1/world".to_string())
//                 .unwrap()
//                 .waiters()
//                 .len(),
//             2
//         );
//         assert_eq!(
//             router
//                 .datalog
//                 .waiters(&"hello/2/world".to_string())
//                 .unwrap()
//                 .waiters()
//                 .len(),
//             2
//         );

//         assert!(matches!(rx1.recv().unwrap(), Some(Notification::DeviceAck(_))));
//         assert!(matches!(rx2.recv().unwrap(), Some(Notification::DeviceAck(_))));

//         router.handle_disconnection(id1);
//         router.handle_disconnection(id2);
//         router.run(1).unwrap();

//         let (_, _) = reconnect(&mut router, 0, false);
//         assert_eq!(
//             router
//                 .datalog
//                 .waiters(&"hello/1/world".to_string())
//                 .unwrap()
//                 .waiters()
//                 .len(),
//             1
//         );
//         assert_eq!(
//             router
//                 .datalog
//                 .waiters(&"hello/2/world".to_string())
//                 .unwrap()
//                 .waiters()
//                 .len(),
//             1
//         );

//         let (_, _) = reconnect(&mut router, 1, false);
//         assert_eq!(
//             router
//                 .datalog
//                 .waiters(&"hello/1/world".to_string())
//                 .unwrap()
//                 .waiters()
//                 .len(),
//             2
//         );
//         assert_eq!(
//             router
//                 .datalog
//                 .waiters(&"hello/2/world".to_string())
//                 .unwrap()
//                 .waiters()
//                 .len(),
//             2
//         );
//     }

//     #[test]
//     fn test_publish_appended_to_commitlog() {
//         let (mut router, mut links) = new_router(2, true);
//         let (mut sub_tx, _) = links.pop_front().unwrap();
//         let (mut pub_tx, _) = links.pop_front().unwrap();

//         sub_tx.subscribe("hello/1/world").unwrap();
//         router.run(1).unwrap();

//         // Each LinkTx::publish creates a single new event
//         for _ in 0..10 {
//             pub_tx.publish("hello/1/world", b"hello".to_vec()).unwrap();
//         }
//         router.run(1).unwrap();
//         assert_eq!(router.datalog.next_native_offset("hello/1/world").1, (0, 10));
//     }

//     #[test]
//     fn test_adding_caughtups_to_waiters() {
//         // number of times forward_device_data hit
//         //     = router.run times * topics * subscribers per topic
//         //     = 2 * 2 * 2 = 8
//         //
//         // we also call consume 2 times per subsriber, and one time it will call
//         // forward_device_data again, but no data will actually be forwarded.
//         // as 256 publishes at once, and router's config only reads 128 at a time, data needs to be
//         // read from same log twice, and thus half of the times the data reading is not done

//         let (mut router, mut links) = new_router(4, true);
//         let (mut sub1_tx, _) = links.pop_front().unwrap();
//         let (mut pub1_tx, _) = links.pop_front().unwrap();
//         let (mut sub2_tx, _) = links.pop_front().unwrap();
//         let (mut pub2_tx, _) = links.pop_front().unwrap();
//         sub1_tx.subscribe("hello/1/world").unwrap();
//         sub1_tx.subscribe("hello/2/world").unwrap();
//         sub2_tx.subscribe("hello/1/world").unwrap();
//         sub2_tx.subscribe("hello/2/world").unwrap();
//         router.run(1).unwrap();

//         assert_eq!(
//             router
//                 .datalog
//                 .waiters(&"hello/1/world".to_string())
//                 .unwrap()
//                 .waiters()
//                 .len(),
//             2
//         );
//         assert_eq!(
//             router
//                 .datalog
//                 .waiters(&"hello/2/world".to_string())
//                 .unwrap()
//                 .waiters()
//                 .len(),
//             2
//         );

//         for _ in 0..256 {
//             pub1_tx.publish("hello/1/world", b"hello".to_vec()).unwrap();
//             pub2_tx.publish("hello/2/world", b"hello".to_vec()).unwrap();
//         }
//         router.run(1).unwrap();

//         let tracker = router.trackers.get(sub1_tx.connection_id).unwrap();
//         assert_eq!(tracker.get_data_requests().len(), 2);
//         let tracker = router.trackers.get(sub2_tx.connection_id).unwrap();
//         assert_eq!(tracker.get_data_requests().len(), 2);

//         router.run(1).unwrap();

//         let tracker = router.trackers.get(sub1_tx.connection_id).unwrap();
//         assert_eq!(tracker.get_data_requests().len(), 2);
//         let tracker = router.trackers.get(sub2_tx.connection_id).unwrap();
//         assert_eq!(tracker.get_data_requests().len(), 2);

//         router.consume(sub1_tx.connection_id);
//         router.consume(sub2_tx.connection_id);

//         let tracker = router.trackers.get(sub1_tx.connection_id).unwrap();
//         assert_eq!(tracker.get_data_requests().len(), 1);
//         let tracker = router.trackers.get(sub2_tx.connection_id).unwrap();
//         assert_eq!(tracker.get_data_requests().len(), 1);

//         router.consume(sub1_tx.connection_id);
//         router.consume(sub2_tx.connection_id);

//         let tracker = router.trackers.get(sub1_tx.connection_id).unwrap();
//         assert_eq!(tracker.get_data_requests().len(), 0);
//         let tracker = router.trackers.get(sub2_tx.connection_id).unwrap();
//         assert_eq!(tracker.get_data_requests().len(), 0);

//         assert_eq!(
//             router
//                 .datalog
//                 .waiters(&"hello/1/world".to_string())
//                 .unwrap()
//                 .waiters()
//                 .len(),
//             2
//         );
//         assert_eq!(
//             router
//                 .datalog
//                 .waiters(&"hello/2/world".to_string())
//                 .unwrap()
//                 .waiters()
//                 .len(),
//             2
//         );
//     }

//     #[test]
//     fn test_disconnect_invalid_sub() {
//         let (mut router, mut links) = new_router(3, true);

//         let (mut tx, mut rx) = links.pop_front().unwrap();
//         tx.subscribe("$hello/world").unwrap();
//         router.run(1).unwrap();
//         assert!(matches!(rx.recv(), Err(LinkError::Recv(flume::RecvError::Disconnected))));

//         let (mut tx, mut rx) = links.pop_front().unwrap();
//         tx.subscribe("test/hello").unwrap();
//         router.run(1).unwrap();
//         assert!(matches!(rx.recv(), Err(LinkError::Recv(flume::RecvError::Disconnected))));
//     }

//     #[test]
//     fn test_disconnect_invalid_pub() {
//         let (mut router, mut links) = new_router(1, true);
//         let (mut tx, mut rx) = links.pop_front().unwrap();
//         tx.publish("invalid/topic", b"hello".to_vec()).unwrap();
//         router.run(1).unwrap();
//         assert!(matches!(rx.recv(), Err(LinkError::Recv(flume::RecvError::Disconnected))));
//     }

//     #[test]
//     fn test_pingreq() {
//         let (mut router, mut links) = new_router(1, true);
//         let (mut tx, mut rx) = links.pop_front().unwrap();
//         let mut buf = BytesMut::new();
//         mqttbytes::v4::PingReq.write(&mut buf).unwrap();
//         let buf = buf.freeze();
//         for _ in 0..10 {
//             tx.push(buf.clone()).unwrap();
//         }
//         router.run(1).unwrap();
//         for _ in 0..10 {
//             let ret = rx.recv().unwrap().unwrap();
//             assert!(matches!(ret, Notification::DeviceAck(Ack::PingResp)));
//         }
//     }

//     #[test]
//     fn test_disconnect() {
//         let (mut router, mut links) = new_router(1, true);
//         let (mut tx, mut rx) = links.pop_front().unwrap();
//         let mut buf = BytesMut::new();
//         mqttbytes::v4::Disconnect.write(&mut buf).unwrap();
//         let buf = buf.freeze();
//         tx.push(buf).unwrap();
//         router.run(1).unwrap();
//         assert!(matches!(rx.recv(), Err(LinkError::Recv(flume::RecvError::Disconnected))));
//     }

//     #[test]
//     fn test_connection_in_qos1() {
//         // connection as in crate::connection::Connection struct should get filled for all unacked,
//         // and refuse to add more packets than unacked.

//         let config = RouterConfig {
//             instant_ack: true,
//             max_segment_size: 1024 * 10, // 10 KB
//             max_mem_segments: 10,
//             max_disk_segments: 0,
//             max_read_len: 256,
//             log_dir: None,
//             max_connections: 128,
//             dynamic_log: false,
//         };

//         let mut router = Router::new(0, config);
//         let link = router.link();
//         let handle = thread::spawn(move || {
//             (0..2)
//                 .map(|i| Link::new(&format!("link-{}", i), link.clone(), true))
//                 .collect::<VecDeque<Result<_, _>>>()
//         });

//         router.run(2).unwrap();
//         let mut links: VecDeque<(LinkTx, LinkRx)> = handle
//             .join()
//             .unwrap()
//             .into_iter()
//             .map(|x| x.unwrap())
//             .collect();

//         let (mut sub_tx, _sub_rx) = links.pop_front().unwrap();
//         let (mut pub_tx, _) = links.pop_front().unwrap();

//         let mut buf = BytesMut::new();
//         mqttbytes::v4::Subscribe::new("hello/1/world", mqttbytes::QoS::AtLeastOnce)
//             .write(&mut buf)
//             .unwrap();
//         let buf = buf.freeze();
//         sub_tx.push(buf).unwrap();
//         router.run(1).unwrap();

//         for _ in 0..202 {
//             pub_tx.publish("hello/1/world", b"hello".to_vec()).unwrap();
//         }
//         router.run(1).unwrap();

//         let id = sub_tx.connection_id;
//         let tracker = router.trackers.get(id).unwrap();
//         assert_eq!(tracker.get_data_requests().front().unwrap().cursor, (0, 200));
//     }

//     #[test]
//     #[ignore]
//     fn test_resend_in_qos1() {
//         unimplemented!("we don't resend QoS1 packets yet")
//     }

//     #[test]
//     fn test_wildcard_subs() {
//         let (mut router, mut links) = new_router(3, true);

//         let (mut sub1_tx, mut sub1_rx) = links.pop_front().unwrap();
//         sub1_tx.subscribe("#").unwrap();

//         let (mut sub2_tx, mut sub2_rx) = links.pop_front().unwrap();
//         sub2_tx.subscribe("hello/+/world").unwrap();

//         let (mut pub_tx, mut _pub_rx) = links.pop_front().unwrap();
//         for _ in 0..10 {
//             for i in 0..10 {
//                 pub_tx
//                     .publish(format!("hello/{}/world", i), b"hello".to_vec())
//                     .unwrap();
//             }
//         }

//         for _ in 0..10 {
//             pub_tx.publish("hello/world", b"hello".to_vec()).unwrap();
//         }

//         router.run(1).unwrap();

//         let mut count = 0;
//         while let Ok(Some(notification)) =
//             sub1_rx.recv_deadline(Instant::now() + Duration::from_millis(1))
//         {
//             match notification {
//                 Notification::Forward { .. } => count += 1,
//                 _ => {}
//             }
//         }
//         assert_eq!(count, 110);

//         count = 0;
//         while let Ok(Some(notification)) =
//             sub2_rx.recv_deadline(Instant::now() + Duration::from_millis(1))
//         {
//             match notification {
//                 Notification::Forward { .. } => count += 1,
//                 _ => {}
//             }
//         }
//         assert_eq!(count, 100);
//     }
// }

// // #[cfg(test)]
// // mod test {
// //     use crate::connection::Connection;
// //     use crate::link::local::{Link, LinkRx, LinkTx};
// //     use crate::tracker::Tracker;
// //     use crate::{ConnectionId, Notification, Router, RouterConfig};
// //     use bytes::BytesMut;
// //     use flume::Receiver;
// //     use mqttbytes::v4::{Publish, Subscribe};
// //     use mqttbytes::QoS;
// //     use std::collections::VecDeque;
// //     use std::sync::atomic::AtomicBool;
// //     use std::sync::Arc;
// //     use std::thread;

// //     /// Create a router and n connections
// //     fn router(count: usize) -> (Router, VecDeque<(LinkTx, LinkRx)>) {
// //         let config = RouterConfig {
// //             data_filter: "hello/world".to_owned(),
// //             wildcard_filters: vec![],
// //             instant_ack: true,
// //             max_segment_size: 10 * 1024,
// //             max_segment_count: 10 * 1024,
// //             max_connections: 10,
// //         };

// //         let mut router = Router::new(0, config);
// //         let link = router.link();
// //         let handle = thread::spawn(move || {
// //             (0..count)
// //                 .map(|i| Link::new(&format!("link-{}", i), link.clone()).unwrap())
// //                 .collect()
// //         });

// //         router.run(count).unwrap();
// //         let links = handle.join().unwrap();
// //         (router, links)
// //     }

// //     /// Creates a connection
// //     fn connection(client_id: &str, clean: bool) -> (Connection, Receiver<Notification>) {
// //         let (tx, rx) = flume::bounded(10);
// //         let connection = Connection::new(client_id, clean, tx, Arc::new(AtomicBool::new(false)));
// //         (connection, rx)
// //     }

// //     /// Raw publish message
// //     fn publish(topic: &str) -> BytesMut {
// //         let mut publish = Publish::new(topic, QoS::AtLeastOnce, vec![1, 2, 3]);
// //         publish.pkid = 1;

// //         let mut o = BytesMut::new();
// //         publish.write(&mut o).unwrap();
// //         o
// //     }

// //     /// Raw publish message
// //     fn subscribe(topic: &str) -> BytesMut {
// //         let mut subscribe = Subscribe::new(topic, QoS::AtLeastOnce);
// //         subscribe.pkid = 1;

// //         let mut o = BytesMut::new();
// //         subscribe.write(&mut o).unwrap();
// //         o
// //     }

// //     /// When there is new data on a subscription's commitlog, it's
// //     /// consumer should start triggering data requests to pull data
// //     /// from commitlog
// //     #[test]
// //     fn new_connection_data_triggers_acks_of_self_and_data_of_consumer() {
// //         let (mut router, mut links) = router(2);
// //         let (mut l1tx, _l1rx) = links.pop_front().unwrap();
// //         let (mut l2tx, l2rx) = links.pop_front().unwrap();

// //         l2tx.subscribe("hello/world").unwrap();
// //         l1tx.publish("hello/world", vec![1, 2, 3]).unwrap();
// //         let _ = router.run(1);

// //         // Suback
// //         match l2rx.recv().unwrap() {
// //             Notification::DeviceAcks(_) => {}
// //             v => panic!("{:?}", v),
// //         }

// //         // Consumer data
// //         match l2rx.recv().unwrap() {
// //             Notification::DeviceData { cursor, .. } => assert_eq!(cursor, (0, 1)),
// //             v => panic!("{:?}", v),
// //         }

// //         // No acks for qos0 publish
// //     }

// //     #[test]
// //     fn half_open_connections_are_handled_correctly() {
// //         let config = RouterConfig {
// //             data_filter: "hello/world".to_owned(),
// //             wildcard_filters: vec![],
// //             instant_ack: true,
// //             max_segment_size: 10 * 1024,
// //             max_segment_count: 10 * 1024,
// //             max_connections: 10,
// //         };

// //         let mut router = Router::new(0, config);
// //         let (c, rx) = connection("test", true);
// //         router.handle_new_connection(c);

// //         let id = *router.connection_map.get("test").unwrap();
// //         router.handle_device_payload(id, subscribe("hello/data"));
// //         router.handle_device_payload(id, publish("hello/data"));

// //         let trackers = router.trackers.get(id).unwrap();
// //         assert!(trackers.get_data_requests().len() > 0);
// //         dbg!(trackers);

// //         // A new connection with same client id
// //         let (c, rx) = connection("test", true);
// //         router.handle_new_connection(c);

// //         let id = *router.connection_map.get("test").unwrap();
// //         let trackers = router.trackers.get(id).unwrap();
// //         dbg!(trackers);
// //     }
// // }
