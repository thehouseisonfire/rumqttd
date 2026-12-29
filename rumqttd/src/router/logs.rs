use super::Ack;
use slab::Slab;
use tracing::{debug, info};

use crate::protocol::{
    ConnAck, ConnAckProperties, PingResp, PubAck, PubComp, PubRec, PubRel, Publish,
    PublishProperties, SubAck, UnsubAck, matches,
};
use crate::router::{DataRequest, FilterIdx, SubscriptionMeter, Waiters};
use crate::{ConnectionId, Filter, Offset, RouterConfig, Topic};

use rumqttd_store::{CommitLog, Position, Storage};
use std::collections::{HashMap, VecDeque};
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
    /// Map of subscription filter name to filter index
    filter_indexes: HashMap<Filter, FilterIdx>,
    retained_publishes: HashMap<Topic, Arc<PublishData>>,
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
            publish_filters,
            filter_indexes,
            retained_publishes,
        })
    }

    pub fn meter(&mut self, filter: &str) -> Option<&mut SubscriptionMeter> {
        let data = self.native.get_mut(*self.filter_indexes.get(filter)?)?;
        Some(&mut data.meter)
    }

    pub fn waiters(&self, filter: &Filter) -> Option<&Waiters<DataRequest>> {
        self.native
            .get(*self.filter_indexes.get(filter)?)
            .map(|data| &data.waiters)
    }

    pub fn remove_waiter(&mut self, id: ConnectionId, topic_filter: &str, filter: &str) {
        // Shared and ordinary subscriptions can park on the same log.
        if let Some(&index) = self.filter_indexes.get(topic_filter) {
            self.native[index]
                .waiters
                .get_mut()
                .retain(|(owner, request)| *owner != id || request.filter != filter);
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
            if expired || data.publish.payload.is_empty() {
                self.retained_publishes.remove(topic);
            } else {
                self.retained_publishes
                    .insert(topic.to_owned(), Arc::new(data.clone()));
            }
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
            let (offset, filter) = self.native[idx].append(item, notifications);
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

    /// This method is called when the subscriber has caught up with the commit log. In which case,
    /// instead of actively checking for commits in each `Router::run_inner` iteration, we instead
    /// wait and only try reading again when new messages have been added to the commit log. This
    /// methods converts a `DataRequest` (which actively reads the commit log in `Router::consume`)
    /// to a `Waiter` (which only reads when notified).
    pub fn park(&mut self, id: ConnectionId, request: DataRequest) {
        // calling unwrap on index here is fine, because only place this function is called is in
        // `Router::consume` method, when the status after reading from commit log of the same
        // filter as `request` is "done", that is, the subscriber has caught up. In other words,
        // there has been atleast 1 call to `native_readv` for the same filter, which means if
        // `native_readv` hasn't paniced, so this won't panic either.
        let data = self.native.get_mut(request.filter_idx).unwrap();
        data.waiters.register(id, request);
    }

    /// Cleanup a connection from all the waiters
    pub fn clean(&mut self, id: ConnectionId) -> Vec<DataRequest> {
        let mut inflight = Vec::new();
        for (_, data) in self.native.iter_mut() {
            inflight.append(&mut data.waiters.remove(id));
        }

        inflight
    }

    /// Snapshot matches at subscription time. A slow connection can drain
    /// these across several send windows without copying every payload.
    pub fn read_retained_messages(&mut self, filter: &str, now: Instant) -> Vec<Arc<PublishData>> {
        self.retained_publishes
            .retain(|_, data| !data.expiry.expired(now));
        self.retained_publishes
            .iter()
            .filter(|(topic, _)| matches(topic, filter))
            .map(|(_, data)| Arc::clone(data))
            .collect()
    }
}

pub struct Data<T> {
    filter: Filter,
    pub log: CommitLog<T>,
    pub waiters: Waiters<DataRequest>,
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

        let waiters = Waiters::with_capacity(10);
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
    ) -> (Offset, &Filter) {
        let size = item.size();
        let offset = self.log.append(item);
        if let Some(mut parked) = self.waiters.take() {
            notifications.append(&mut parked);
        }

        self.meter.count += 1;
        self.meter.total_size += size;

        (offset, &self.filter)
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
            committed: VecDeque::with_capacity(100),
            recorded: HashMap::new(),
        }
    }

    pub fn connack(&mut self, id: ConnectionId, ack: ConnAck, props: Option<ConnAckProperties>) {
        let ack = Ack::ConnAck(id, ack, props);
        self.committed.push_back(ack);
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
    use super::{DataLog, MessageExpiry, Publish, PublishData, PublishProperties};
    use crate::RouterConfig;
    use crate::router::shared_subs::Strategy;
    use std::time::{Duration, Instant};

    #[test]
    fn retained_reads_reduce_only_the_outgoing_interval() {
        let mut log = DataLog::new(RouterConfig {
            max_segment_size: 1024,
            max_segment_count: 1,
            ..Default::default()
        })
        .unwrap();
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
            let retained = log.read_retained_messages("topic/+", now).pop().unwrap();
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
                .is_empty()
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
