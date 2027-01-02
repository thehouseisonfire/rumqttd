use super::Ack;
use slab::Slab;
use tracing::{debug, info};

use crate::protocol::{
    PingResp, PubAck, PubComp, PubRec, PubRel, Publish, PublishProperties, QoS, SubAck, UnsubAck,
    has_wildcards, matches,
};
use crate::router::{DataRequest, FilterIdx, SubscriptionMeter, Waiters};
use crate::{ConnectionId, Filter, Offset, RouterConfig, Topic};

use rumqttd_store::{CommitLog, Position, Storage};
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};

type PubWithProp = (Publish, Option<PublishProperties>);
pub(super) type PendingQos2 = HashMap<u16, PublishData>;

/// The original deadline survives PUBREC, storage, and repeated connections.
/// Only a packet about to go on the wire gets a reduced interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct MessageExpiry(Option<Instant>);

impl MessageExpiry {
    fn new(properties: Option<&PublishProperties>, now: Instant) -> Self {
        Self(
            properties
                .and_then(|p| p.message_expiry_interval)
                .map(|seconds| now + Duration::from_secs(seconds.into())),
        )
    }

    pub fn deadline(self) -> Option<Instant> {
        self.0
    }

    pub fn expired(self, now: Instant) -> bool {
        self.0.is_some_and(|deadline| deadline <= now)
    }

    pub fn apply(self, properties: &mut Option<PublishProperties>, now: Instant) {
        if let (Some(deadline), Some(properties)) = (self.0, properties) {
            // Subtract whole elapsed seconds. A started exchange continues
            // with interval zero even when the original deadline has passed.
            let left = deadline.saturating_duration_since(now);
            let seconds = left.as_secs() + u64::from(left.subsec_nanos() != 0);
            properties.message_expiry_interval = Some(seconds as u32);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishData {
    pub publish: Publish,
    pub properties: Option<PublishProperties>,
    pub(super) expiry: MessageExpiry,
}

/// A later SUBSCRIBE can change the live QoS before this replay is sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RetainedDelivery {
    pub data: Arc<PublishData>,
    pub qos: QoS,
    /// Absolute next offset of the filter log when SUBSCRIBE was processed.
    pub replay_at: u64,
}

impl RetainedDelivery {
    fn new(data: Arc<PublishData>, granted: QoS, replay_at: u64) -> Self {
        let published = data.publish.qos;
        let qos = if published < granted {
            published
        } else {
            granted
        };
        Self {
            data,
            qos,
            replay_at,
        }
    }
}

impl From<PubWithProp> for PublishData {
    fn from((publish, properties): PubWithProp) -> Self {
        Self {
            expiry: MessageExpiry::new(properties.as_ref(), Instant::now()),
            publish,
            properties,
        }
    }
}

impl Storage for PublishData {
    // TODO: calculate size of publish properties as well!
    fn size(&self) -> usize {
        let publish = &self.publish;
        4 + publish.topic.len() + publish.payload.len()
    }
}

/// Stores publications by subscription filter and tracks waiting consumers.
pub struct DataLog {
    pub config: RouterConfig,
    native: Slab<Data<PublishData>>,
    /// Logs whose first available offset advanced during this packet batch.
    evictions: Vec<FilterIdx>,
    /// Map of subscription filter name to filter index
    filter_indexes: HashMap<Filter, FilterIdx>,
    retained_publishes: HashMap<Topic, Arc<PublishData>>,
    /// One entry per expiring retained topic, even after repeated replacements.
    retained_deadlines: BTreeSet<(Instant, Topic)>,
    /// List of filters associated with a topic
    publish_filters: HashMap<Topic, Vec<FilterIdx>>,
}

impl DataLog {
    pub fn new(config: RouterConfig) -> io::Result<DataLog> {
        rumqttd_store::validate_limits(config.max_segment_size, config.max_segment_count)?;
        if let Some(overrides) = &config.custom_segment {
            for (filter, limits) in overrides {
                rumqttd_store::validate_limits(limits.max_segment_size, limits.max_segment_count)
                    .map_err(|e| io::Error::new(e.kind(), format!("custom_segment[{filter}]: {e}")))?;
            }
        }
        let mut native = Slab::new();
        let mut filter_indexes = HashMap::new();
        let retained_publishes = HashMap::new();
        let publish_filters = HashMap::new();

        if let Some(warmup_filters) = &config.initialized_filters {
            for filter in warmup_filters {
                let data = Data::new(filter, &config);

                // Add commitlog to datalog and add datalog index to filter to
                // datalog index map
                let idx = native.insert(data);
                filter_indexes.insert(filter.clone(), idx);
            }
        }

        Ok(DataLog {
            config,
            native,
            evictions: Vec::new(),
            publish_filters,
            filter_indexes,
            retained_publishes,
            retained_deadlines: BTreeSet::new(),
        })
    }

    pub fn meter(&mut self, filter: &str) -> Option<&mut SubscriptionMeter> {
        let data = self.native.get_mut(*self.filter_indexes.get(filter)?)?;
        Some(&mut data.meter)
    }

    pub fn waiters(&self, filter: &str) -> Option<&Waiters> {
        self.native
            .get(*self.filter_indexes.get(filter)?)
            .map(|data| &data.waiters)
    }

    pub fn waiters_mut(&mut self, filter: &str) -> Option<&mut Waiters> {
        let index = *self.filter_indexes.get(filter)?;
        Some(&mut self.native[index].waiters)
    }

    fn update_retained(&mut self, topic: &str, data: Option<&PublishData>) {
        let previous = match data {
            Some(data) => self
                .retained_publishes
                .insert(topic.to_owned(), Arc::new(data.clone())),
            None => self.retained_publishes.remove(topic),
        };
        if let Some(deadline) = previous.and_then(|old| old.expiry.0) {
            self.retained_deadlines
                .remove(&(deadline, topic.to_owned()));
        }
        if let Some(deadline) = data.and_then(|new| new.expiry.0) {
            self.retained_deadlines.insert((deadline, topic.to_owned()));
        }
    }

    pub fn next_retained_deadline(&self) -> Option<Instant> {
        self.retained_deadlines
            .first()
            .map(|&(deadline, _)| deadline)
    }

    pub fn expire_retained(&mut self, now: Instant, budget: usize) {
        for _ in 0..budget {
            if self
                .next_retained_deadline()
                .is_none_or(|deadline| deadline > now)
            {
                break;
            }
            let (_, topic) = self.retained_deadlines.pop_first().unwrap();
            self.retained_publishes.remove(&topic);
        }
    }

    /// Retain and distribute ordinary PUBLISH and Will messages identically.
    pub fn append_publication(
        &mut self,
        mut data: PublishData,
        notifications: &mut VecDeque<(ConnectionId, DataRequest)>,
    ) -> Result<Offset, std::str::Utf8Error> {
        let topic = std::str::from_utf8(&data.publish.topic)?;
        let expired = data.expiry.expired(Instant::now());
        if data.publish.retain {
            let keep = !expired && !data.publish.payload.is_empty();
            self.update_retained(topic, keep.then_some(&data));
            data.publish.retain = false;
        }

        if expired {
            return Ok((0, 0));
        }

        let filters = match self.publish_filters.get(topic) {
            Some(filters) => filters,
            None => {
                let filters: Vec<_> = self
                    .filter_indexes
                    .iter()
                    .filter(|(filter, _)| matches(topic, filter))
                    .map(|(_, &idx)| idx)
                    .collect();
                // Unmatched topics have no readers. Avoid caching unbounded misses.
                if filters.is_empty() {
                    return Ok((0, 0));
                }
                self.publish_filters
                    .entry(topic.to_owned())
                    .or_insert(filters)
            }
        };

        // Only additional recipients need a copy of the publication.
        let (&last, others) = filters
            .split_last()
            .expect("only nonempty matches are cached");
        let pkid = data.publish.pkid;
        let mut append = |idx: FilterIdx, item| {
            let data = &mut self.native[idx];
            let head = data.log.first_offset().0;
            let offset = data.append(item, notifications);
            if data.log.first_offset().0 != head {
                self.evictions.push(idx);
            }
            let filter = &data.filter;
            debug!(
                pkid,
                "Appended to commitlog: {}[{}, {})", filter, offset.0, offset.1
            );
            offset
        };
        for &idx in others {
            append(idx, data.clone());
        }
        Ok(append(last, data))
    }

    pub fn next_native_offset(&mut self, filter: &str) -> (FilterIdx, Offset) {
        let publish_filters = &mut self.publish_filters;
        let filter_indexes = &mut self.filter_indexes;

        let (filter_idx, data) = match filter_indexes.get(filter) {
            Some(idx) => (*idx, self.native.get(*idx).unwrap()),
            None => {
                let data = Data::new(filter, &self.config);

                // Add commitlog to datalog and add datalog index to filter to
                // datalog index map
                let idx = self.native.insert(data);
                self.filter_indexes.insert(filter.to_owned(), idx);

                // Match new filter to existing topics and add to publish_filters if it matches
                for (topic, filters) in publish_filters.iter_mut() {
                    if matches(topic, filter) {
                        filters.push(idx);
                    }
                }

                (idx, self.native.get(idx).unwrap())
            }
        };

        (filter_idx, data.log.next_offset())
    }

    pub fn drain_evictions(&mut self) -> impl Iterator<Item = (FilterIdx, &str, Offset)> {
        let native = &self.native;
        self.evictions.drain(..).map(move |idx| {
            let data = &native[idx];
            (idx, data.filter.as_str(), data.log.first_offset())
        })
    }

    pub fn first_native_offset(&self, filter_idx: FilterIdx) -> Offset {
        self.native[filter_idx].log.first_offset()
    }

    pub fn is_caught_up(&self, filter_idx: FilterIdx, cursor: Offset) -> bool {
        cursor.1 == self.native[filter_idx].log.next_offset().1
    }

    pub fn native_readv(
        &self,
        filter_idx: FilterIdx,
        offset: Offset,
        len: u64,
        now: Instant,
    ) -> io::Result<(Position, Vec<(PublishData, Offset)>)> {
        let mut records = Vec::new();
        let position = self.native[filter_idx]
            .log
            .readv(offset, len, &mut records)?;
        // Position includes skipped records, even if the entire batch expired.
        records.retain(|(record, _)| !record.expiry.expired(now));
        Ok((position, records))
    }

    pub fn shadow(&mut self, filter: &str) -> Option<PubWithProp> {
        let data = self.native.get_mut(*self.filter_indexes.get(filter)?)?;
        data.log
            .last()
            .filter(|p| !p.expiry.expired(Instant::now()))
            .map(|p| (p.publish, p.properties))
    }

    /// Wait for the next append once the subscription has caught up.
    pub fn park(&mut self, id: ConnectionId, request: DataRequest) {
        self.native[request.filter_idx]
            .waiters
            .register(id, request);
    }

    /// Capture the replay and its position together. A rejected filter must
    /// neither create a log nor leave a partial snapshot in the session.
    pub fn retained_snapshot(
        &self,
        filter: &str,
        granted: QoS,
        available: usize,
        now: Instant,
    ) -> Option<VecDeque<RetainedDelivery>> {
        let replay_at = self
            .filter_indexes
            .get(filter)
            .map_or(0, |&idx| self.native[idx].log.next_offset().1);
        let mut snapshot = VecDeque::new();
        for data in self.read_retained_messages(filter, now) {
            if snapshot.len() == available {
                return None;
            }
            snapshot.push_back(RetainedDelivery::new(Arc::clone(data), granted, replay_at));
        }
        Some(snapshot)
    }

    fn retained_candidates(
        &self,
        filter: &str,
    ) -> impl Iterator<Item = (&Topic, &Arc<PublishData>)> {
        // Only wildcard filters need a scan. Keep both paths on the same
        // expiry and topic matching rules, including reserved topics.
        let (exact, scan) = if has_wildcards(filter) {
            (None, self.retained_publishes.iter())
        } else {
            (
                self.retained_publishes.get_key_value(filter),
                Default::default(),
            )
        };
        exact.into_iter().chain(scan)
    }

    fn read_retained_messages(
        &self,
        filter: &str,
        now: Instant,
    ) -> impl Iterator<Item = &Arc<PublishData>> {
        // Cleanup runs in bounded batches. Ignore expired entries immediately
        // and let the caller stop at the first match over its replay limit.
        self.retained_candidates(filter)
            .filter(move |(topic, data)| !data.expiry.expired(now) && matches(topic, filter))
            .map(|(_, data)| data)
    }
}

pub struct Data<T> {
    filter: Filter,
    pub log: CommitLog<T>,
    pub waiters: Waiters,
    meter: SubscriptionMeter,
}

impl<T> Data<T>
where
    T: Storage + Clone,
{
    pub fn new(filter: &str, router_config: &RouterConfig) -> Data<T> {
        let mut max_segment_size = router_config.max_segment_size;
        let mut max_mem_segments = router_config.max_segment_count;

        // Override segment config for selected filter
        if let Some(config) = &router_config.custom_segment {
            for (f, segment_config) in config {
                if matches(filter, f) {
                    info!("Overriding segment config for filter: {}", filter);
                    max_segment_size = segment_config.max_segment_size;
                    max_mem_segments = segment_config.max_segment_count;
                }
            }
        }

        let log = CommitLog::new(max_segment_size, max_mem_segments)
            .expect("DataLog validates all segment limits at construction");

        let waiters = Waiters::default();
        let metrics = SubscriptionMeter::default();
        Data {
            filter: filter.to_owned(),
            log,
            waiters,
            meter: metrics,
        }
    }

    /// Writes to all the filters that are mapped to this publish topic
    /// and wakes up consumers that are matching this topic (if they exist)
    pub fn append(
        &mut self,
        item: T,
        notifications: &mut VecDeque<(ConnectionId, DataRequest)>,
    ) -> Offset {
        let size = item.size();
        let offset = self.log.append(item);
        self.waiters.wake(notifications);

        self.meter.count += 1;
        self.meter.total_size += size;

        offset
    }
}

/// Acks log for a subscription
#[derive(Debug)]
pub struct AckLog {
    // Committed acks per connection. First pkid, last pkid, data
    committed: VecDeque<Ack>,
    // Recorded qos 2 publishes
    pub(super) recorded: PendingQos2,
}

impl AckLog {
    /// New log
    pub fn new() -> AckLog {
        AckLog {
            committed: VecDeque::new(),
            recorded: HashMap::new(),
        }
    }

    pub fn suback(&mut self, ack: SubAck) {
        let ack = Ack::SubAck(ack);
        self.committed.push_back(ack);
    }

    pub fn puback(&mut self, ack: PubAck) {
        let ack = Ack::PubAck(ack);
        self.committed.push_back(ack);
    }

    pub fn pubrec(&mut self, publish: Publish, props: Option<PublishProperties>, ack: PubRec) {
        // A retransmitted PUBLISH needs another PUBREC, but only one delivery.
        self.recorded
            .entry(ack.pkid)
            .or_insert_with(|| (publish, props).into());
        self.committed.push_back(Ack::PubRec(ack));
    }

    pub fn pubrel(&mut self, ack: PubRel) {
        let ack = Ack::PubRel(ack);
        self.committed.push_back(ack);
    }

    pub fn pubcomp(&mut self, pkid: u16) -> Option<PublishData> {
        use crate::protocol::PubCompReason;
        let publication = self.recorded.remove(&pkid);
        let reason = if publication.is_some() {
            PubCompReason::Success
        } else {
            PubCompReason::PacketIdentifierNotFound
        };
        self.committed
            .push_back(Ack::PubComp(PubComp { pkid, reason }));
        publication
    }

    pub fn pingresp(&mut self, ack: PingResp) {
        let ack = Ack::PingResp(ack);
        self.committed.push_back(ack);
    }

    pub fn unsuback(&mut self, ack: UnsubAck) {
        let ack = Ack::UnsubAck(ack);
        self.committed.push_back(ack);
    }

    pub fn readv(&mut self) -> &mut VecDeque<Ack> {
        &mut self.committed
    }
}

#[cfg(test)]
mod test {
    use super::{DataLog, MessageExpiry, Publish, PublishData, PublishProperties, QoS};
    use crate::RouterConfig;
    use crate::router::shared_subs::Strategy;
    use std::time::{Duration, Instant};

    fn retained_log() -> DataLog {
        DataLog::new(RouterConfig {
            max_segment_size: 1024,
            max_segment_count: 1,
            ..Default::default()
        })
        .unwrap()
    }

    fn retain(
        log: &mut DataLog,
        topic: &'static str,
        payload: &'static str,
        deadline: Option<Instant>,
    ) {
        let data = PublishData {
            publish: Publish::new(topic, payload, true),
            properties: None,
            expiry: MessageExpiry(deadline),
        };
        log.append_publication(data, &mut Default::default())
            .unwrap();
    }

    #[test]
    fn exact_replays_consider_only_the_named_topic() {
        let mut log = retained_log();
        let deadline = Instant::now() + Duration::from_secs(60);
        retain(&mut log, "topic/a", "saved", None);
        retain(&mut log, "topic/a/b", "nested", None);
        retain(&mut log, "topic/b", "old", Some(deadline));
        retain(&mut log, "$SYS/status", "reserved", None);

        // Count candidates before matching so a full scan fails deterministically.
        assert_eq!(log.retained_candidates("topic/a").count(), 1);
        assert_eq!(log.retained_candidates("topic/missing").count(), 0);
        let snapshot = |filter: &str, available| {
            log.retained_snapshot(filter, QoS::AtLeastOnce, available, deadline)
        };
        assert!(snapshot("topic/a", 0).is_none());
        for filter in ["topic/missing", "topic/b", "$SYS/status"] {
            assert!(snapshot(filter, 0).unwrap().is_empty());
        }
        for filter in ["topic/a", "topic/+"] {
            let replay = snapshot(filter, 1).unwrap();
            assert_eq!(replay.len(), 1);
            assert_eq!(replay[0].data.publish.payload, "saved");
        }
        assert_eq!(snapshot("topic/#", 2).unwrap().len(), 2);
    }

    #[test]
    fn snapshots_skip_expired_matches_without_sweeping_the_store() {
        let mut log = retained_log();
        let deadline = Instant::now() + Duration::from_secs(60);
        for topic in ["topic/a", "topic/b", "topic/c"] {
            retain(&mut log, topic, "old", Some(deadline));
        }
        retain(&mut log, "topic/d", "live", None);

        assert!(
            log.retained_snapshot("topic/+", QoS::AtLeastOnce, 0, deadline)
                .is_none()
        );
        let snapshot = log
            .retained_snapshot("topic/+", QoS::AtLeastOnce, 1, deadline)
            .unwrap();
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0].data.publish.payload, "live");
        assert_eq!(log.retained_publishes.len(), 4);

        log.expire_retained(deadline, 2);
        assert_eq!(log.retained_publishes.len(), 2);
        assert_eq!(log.next_retained_deadline(), Some(deadline));
        log.expire_retained(deadline, 2);
        assert_eq!(log.retained_publishes.len(), 1);
        assert_eq!(log.next_retained_deadline(), None);
    }

    #[test]
    fn retained_overwrites_and_deletions_cancel_old_deadlines() {
        let mut log = retained_log();
        let first = Instant::now() + Duration::from_secs(60);
        let later = first + Duration::from_secs(60);
        for topic in ["topic/a", "topic/b", "topic/c", "topic/d"] {
            retain(&mut log, topic, "old", Some(first));
        }
        retain(&mut log, "topic/a", "new", Some(later));
        retain(&mut log, "topic/b", "permanent", None);
        retain(&mut log, "topic/c", "", Some(later));
        retain(&mut log, "topic/d", "expired", Some(Instant::now()));
        assert_eq!(log.next_retained_deadline(), Some(later));
        log.expire_retained(first, 4);
        assert_eq!(log.retained_publishes.len(), 2);
        assert_eq!(log.retained_publishes["topic/a"].publish.payload, "new");
        log.expire_retained(later, 4);
        assert_eq!(log.next_retained_deadline(), None);
        assert_eq!(log.retained_publishes.len(), 1);
        assert_eq!(
            log.retained_publishes["topic/b"].publish.payload,
            "permanent"
        );
    }

    #[test]
    fn retained_reads_reduce_only_the_outgoing_interval() {
        let mut log = retained_log();
        let start = Instant::now();
        let properties = Some(PublishProperties {
            message_expiry_interval: Some(10),
            ..Default::default()
        });
        let data = PublishData {
            expiry: MessageExpiry::new(properties.as_ref(), start),
            publish: Publish::new("topic/a", "value", true),
            properties,
        };
        log.append_publication(data, &mut Default::default())
            .unwrap();
        for (millis, expected) in [(2000, 8), (2500, 8), (5000, 5), (9900, 1)] {
            let now = start + Duration::from_millis(millis);
            let retained = log.read_retained_messages("topic/+", now).next().unwrap();
            let mut copy = retained.properties.clone();
            retained.expiry.apply(&mut copy, now);
            assert_eq!(copy.unwrap().message_expiry_interval, Some(expected));
            assert_eq!(
                retained
                    .properties
                    .as_ref()
                    .unwrap()
                    .message_expiry_interval,
                Some(10)
            );
        }
        assert!(
            log.read_retained_messages("topic/+", start + Duration::from_secs(10))
                .next()
                .is_none()
        );
    }

    #[test]
    fn publish_filters_updating_correctly_on_new_topic_subscription() {
        let config = RouterConfig {
            max_segment_size: 1024,
            max_connections: 10,
            max_segment_count: 10,
            max_outgoing_packet_count: 1024,
            custom_segment: None,
            initialized_filters: None,
            shared_subscriptions_strategy: Strategy::RoundRobin,
        };
        let mut data = DataLog::new(config).unwrap();
        data.next_native_offset("topic/a");
        data.append_publication(
            (Publish::new("topic/a", "payload", false), None).into(),
            &mut Default::default(),
        )
        .unwrap();

        data.next_native_offset("topic/+");

        assert_eq!(data.publish_filters.get("topic/a").unwrap().len(), 2);
    }

    #[test]
    fn publish_filters_updating_correctly_on_new_publish() {
        let config = RouterConfig {
            max_segment_size: 1024,
            max_connections: 10,
            max_segment_count: 10,
            max_outgoing_packet_count: 1024,
            custom_segment: None,
            initialized_filters: None,
            shared_subscriptions_strategy: Strategy::RoundRobin,
        };
        let mut data = DataLog::new(config).unwrap();
        data.next_native_offset("+/+");

        data.append_publication(
            (Publish::new("topic/a", "payload", false), None).into(),
            &mut Default::default(),
        )
        .unwrap();

        assert_eq!(data.publish_filters.get("topic/a").unwrap().len(), 1);
    }

    //     #[test]
    //     fn appends_are_written_to_correct_commitlog() {
    //         pretty_env_logger::init();
    //         let config = RouterConfig {
    //             instant_ack: true,
    //             max_segment_size: 1024,
    //             max_connections: 10,
    //             max_mem_segments: 10,
    //             max_disk_segments: 0,
    //             max_read_len: 1024,
    //             log_dir: None,
    //             dynamic_log: true,
    //         };

    //         let mut data = DataLog::new(config).unwrap();
    //         data.next_native_offset("/devices/2321/actions");
    //         for i in 0..2 {
    //             let publish = Publish::new("/devices/2321/events/imu/jsonarray", QoS::AtLeastOnce, vec![1, 2, 3]);
    //             let v = data.native_append(publish);
    //             dbg!(v);
    //         }

    //         for i in 0..2 {
    //             let publish = Publish::new("/devices/2321/actions", QoS::AtLeastOnce, vec![1, 2, 3]);
    //             let v = data.native_append(publish);
    //             dbg!(v);
    //         }
    //     }
}
