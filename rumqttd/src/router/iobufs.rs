use std::{collections::VecDeque, sync::Arc};

use flume::{Receiver, Sender};
use parking_lot::Mutex;

use crate::{
    Notification,
    protocol::{Packet, PubRel, PubRelReason, QoS},
    router::MAX_CHANNEL_CAPACITY,
};

use super::{
    Ack, Forward, IncomingMeter, OutgoingMeter, connection::BrokerAliases, logs::MessageExpiry,
};
use std::time::Instant;

const MAX_INFLIGHT: usize = 100;

pub type IncomingBuffer = Arc<Mutex<VecDeque<Packet>>>;

#[derive(Debug)]
pub struct Incoming {
    /// Identifier associated with connected client
    pub(crate) client_id: String,
    /// Recv buffer
    pub(crate) buffer: IncomingBuffer,
    /// incoming metrics
    pub(crate) meter: IncomingMeter,
}

impl Incoming {
    #[inline]
    pub(crate) fn new(client_id: String) -> Self {
        Self {
            buffer: Arc::new(Mutex::new(VecDeque::new())),
            meter: Default::default(),
            client_id,
        }
    }

    #[inline]
    pub(crate) fn buffer(&self) -> IncomingBuffer {
        self.buffer.clone()
    }

    #[inline]
    pub(crate) fn exchange(&mut self, mut v: VecDeque<Packet>) -> VecDeque<Packet> {
        std::mem::swap(&mut v, &mut self.buffer.lock());
        v
    }
}

pub type OutgoingBuffer = Arc<Mutex<VecDeque<Notification>>>;

#[derive(Debug)]
struct PendingPublish {
    forward: Forward,
    expiry: MessageExpiry,
    subscription: Arc<str>,
}

/// Outgoing QoS exchanges belong to the session. Keep the assigned messages
/// independent of log retention, group cursors and connection-local aliases.
#[derive(Debug, Default)]
pub(super) struct Inflight {
    publishes: VecDeque<PendingPublish>,
    pubrels: VecDeque<u16>,
    last_pkid: u16,
}

impl Inflight {
    fn len(&self) -> usize {
        self.publishes.len() + self.pubrels.len()
    }

    fn next_id(&mut self) -> u16 {
        // PUBCOMP can arrive out of order, so a previous ID can still be live
        // when the counter wraps.
        loop {
            self.last_pkid = self.last_pkid.wrapping_add(1).max(1);
            if !self.pubrels.contains(&self.last_pkid)
                && !self
                    .publishes
                    .iter()
                    .any(|p| p.forward.publish.pkid == self.last_pkid)
            {
                return self.last_pkid;
            }
        }
    }
}

#[derive(Debug)]
pub struct Outgoing {
    /// Identifier associated with connected client
    pub(crate) client_id: String,
    /// Send buffer
    pub(crate) data_buffer: OutgoingBuffer,
    /// Handle which is given to router to allow router to communicate with this connection
    pub(crate) handle: Sender<()>,
    pub(super) inflight: Inflight,
    // MQTT 5 §4.9 resets the send quota on every connection.
    limit: usize,
    quota: usize,
    // Prefix of inflight.publishes sent on this connection. The rest
    // must be replayed before the router can start new QoS exchanges.
    sent: usize,
    /// Metrics of outgoing messages of this connection
    pub(crate) meter: OutgoingMeter,
}

impl Outgoing {
    #[inline]
    pub(crate) fn new(client_id: String, receive_maximum: u16) -> (Self, Receiver<()>) {
        let limit = MAX_INFLIGHT.min(usize::from(receive_maximum));
        let (handle, rx) = flume::bounded(MAX_CHANNEL_CAPACITY);
        let data_buffer = VecDeque::new();
        let outgoing = Self {
            client_id,
            data_buffer: Arc::new(Mutex::new(data_buffer)),
            inflight: Inflight::default(),
            limit,
            quota: limit,
            sent: 0,
            handle,
            meter: Default::default(),
        };

        (outgoing, rx)
    }

    #[inline]
    pub(crate) fn buffer(&self) -> OutgoingBuffer {
        self.data_buffer.clone()
    }

    pub fn free_slots(&self) -> usize {
        self.quota.min(MAX_INFLIGHT - self.inflight.len())
    }

    pub fn push_notification(&mut self, notification: Notification) -> usize {
        let mut buffer = self.data_buffer.lock();
        buffer.push_back(notification);
        buffer.len()
    }

    /// PUBREL retransmissions never spend the new connection's send quota.
    pub(super) fn replay_pubrels(&self) {
        if self.inflight.pubrels.is_empty() {
            return;
        }
        let mut buffer = self.data_buffer.lock();
        for &pkid in &self.inflight.pubrels {
            buffer.push_back(Notification::DeviceAck(Ack::PubRel(PubRel {
                pkid,
                reason: PubRelReason::Success,
            })));
        }
        self.handle.try_send(()).ok();
    }

    /// Run before reading new log entries, including after a quota increase.
    pub(super) fn replay_publishes(&mut self) {
        let count = self.quota.min(self.inflight.publishes.len() - self.sent);
        if count == 0 {
            return;
        }
        let mut buffer = self.data_buffer.lock();
        let now = Instant::now();
        for pending in self.inflight.publishes.range(self.sent..self.sent + count) {
            let mut forward = pending.forward.clone();
            pending.expiry.apply(&mut forward.properties, now);
            forward.publish.dup = true;
            buffer.push_back(Notification::Forward(forward));
        }
        self.sent += count;
        self.quota -= count;
        self.handle.try_send(()).ok();
    }

    /// Use the replacement identifier on every subsequent retransmission.
    /// Equal identifiers can belong to unrelated filters. Even the same path
    /// after UNSUBSCRIBE is a different subscription.
    pub(super) fn replace_identifier(&mut self, subscription: &Arc<str>, id: Option<usize>) {
        for pending in &mut self.inflight.publishes {
            if !Arc::ptr_eq(&pending.subscription, subscription) {
                continue;
            }
            let props = &mut pending.forward.properties;
            if let Some(props) = props {
                props.subscription_identifiers.clear();
            }
            if let Some(id) = id {
                props
                    .get_or_insert_default()
                    .subscription_identifiers
                    .push(id);
            }
        }
    }

    pub(super) fn push_forwards(
        &mut self,
        publishes: impl Iterator<Item = (Forward, MessageExpiry)>,
        subscription: &Arc<str>,
        mut aliases: Option<&mut BrokerAliases>,
    ) -> (usize, usize) {
        let mut buffer = self.data_buffer.lock();
        for (mut forward, expiry) in publishes {
            if forward.publish.qos != QoS::AtMostOnce {
                debug_assert_eq!(self.sent, self.inflight.publishes.len());
                self.quota -= 1;
                self.sent += 1;
                forward.publish.pkid = self.inflight.next_id();
                self.inflight.publishes.push_back(PendingPublish {
                    forward: forward.clone(),
                    expiry,
                    subscription: subscription.clone(),
                });
            }
            // Only the wire copy can depend on this connection's alias table.
            if let Some(alias) = aliases
                .as_deref_mut()
                .and_then(|table| table.encode(&mut forward.publish.topic))
            {
                forward.properties.get_or_insert_default().topic_alias = Some(alias);
            }
            self.meter.publish_count += 1;
            self.meter.total_size += forward.publish.topic.len() + forward.publish.payload.len();
            buffer.push_back(Notification::Forward(forward));
        }
        (buffer.len(), self.inflight.len())
    }

    fn acknowledge_publish(&mut self, pkid: u16, qos: QoS) -> Option<()> {
        let pending = &mut self.inflight.publishes;
        let index = pending
            .range(..self.sent)
            .position(|p| p.forward.publish.pkid == pkid && p.forward.publish.qos == qos)?;
        pending.remove(index)?;
        self.sent -= 1;
        Some(())
    }

    fn replenish(&mut self) {
        self.quota = (self.quota + 1).min(self.limit);
    }

    pub fn register_puback(&mut self, pkid: u16) -> Option<()> {
        self.acknowledge_publish(pkid, QoS::AtLeastOnce)?;
        self.replenish();
        Some(())
    }

    pub fn register_pubrec(&mut self, pkid: u16, accepted: bool) -> Option<()> {
        self.acknowledge_publish(pkid, QoS::ExactlyOnce)?;
        if accepted {
            self.inflight.pubrels.push_back(pkid);
        } else {
            self.replenish();
        }
        Some(())
    }

    pub fn register_pubcomp(&mut self, pkid: u16) -> Option<()> {
        let pending = &mut self.inflight.pubrels;
        let index = pending.iter().position(|&id| id == pkid)?;
        pending.remove(index)?;
        self.replenish();
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replayed_pubrel_cannot_raise_quota_above_receive_maximum() {
        let (mut outgoing, _rx) = Outgoing::new("client".into(), 1);
        outgoing.inflight.pubrels.push_back(42);
        outgoing.replay_pubrels();
        assert_eq!(outgoing.free_slots(), 1);
        outgoing.register_pubcomp(42).unwrap();
        assert_eq!(outgoing.free_slots(), 1);
    }

    #[test]
    fn packet_ids_skip_pending_pubrels_on_wrap() {
        let mut inflight = Inflight {
            last_pkid: u16::MAX,
            ..Default::default()
        };
        inflight.pubrels.push_back(1);
        assert_eq!(inflight.next_id(), 2);
    }
}
