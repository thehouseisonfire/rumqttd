use std::collections::{BTreeSet, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Instant;

use hashlink::LinkedHashMap;
use serde::{Deserialize, Serialize};
use slab::Slab;
use tracing::trace;

use super::logs::RetainedDelivery;
use super::{DataRequest, FilterIdx, INDEX_THRESHOLD};
use crate::protocol::QoS;
use crate::{ConnectionId, Offset};

/// A FIFO of runnable or quota-blocked requests for one connection.
/// Index large queues only when a subscription is replaced or removed.
#[derive(Debug, Clone)]
pub(super) enum Requests {
    Queue(VecDeque<DataRequest>),
    Indexed(Box<LinkedHashMap<Arc<str>, DataRequest>>),
}

impl Default for Requests {
    fn default() -> Self {
        Self::Queue(VecDeque::new())
    }
}

impl Requests {
    fn index_if_large(&mut self) {
        if let Self::Queue(queue) = self
            && queue.len() >= INDEX_THRESHOLD
        {
            let mut index = LinkedHashMap::with_capacity(queue.len());
            for request in queue.drain(..) {
                let previous = index.insert(request.filter.clone(), request);
                debug_assert!(previous.is_none());
            }
            *self = Self::Indexed(Box::new(index));
        }
    }

    pub fn get_mut(&mut self, filter: &str) -> Option<&mut DataRequest> {
        self.index_if_large();
        match self {
            Self::Queue(queue) => queue.iter_mut().find(|r| r.filter.as_ref() == filter),
            Self::Indexed(index) => index.get_mut(filter),
        }
    }

    pub fn remove(&mut self, filter: &str) -> Option<DataRequest> {
        self.index_if_large();
        match self {
            Self::Queue(queue) => {
                let pos = queue.iter().position(|r| r.filter.as_ref() == filter)?;
                queue.remove(pos)
            }
            Self::Indexed(index) => {
                let removed = index.remove(filter)?;
                self.compact();
                Some(removed)
            }
        }
    }

    pub fn push_back(&mut self, request: DataRequest) {
        match self {
            Self::Queue(queue) => {
                debug_assert!(
                    queue.len() >= INDEX_THRESHOLD
                        || queue.iter().all(|r| r.filter != request.filter)
                );
                queue.push_back(request);
            }
            Self::Indexed(index) => {
                let previous = index.insert(request.filter.clone(), request);
                debug_assert!(previous.is_none());
            }
        }
    }

    pub fn pop_front(&mut self) -> Option<DataRequest> {
        match self {
            Self::Queue(queue) => queue.pop_front(),
            Self::Indexed(index) => index.pop_front().map(|(_, request)| request),
        }
    }

    // Compact after a scheduling turn, not between popping and requeuing
    // a blocked request. Keep the index across turns while the queue is large.
    fn compact(&mut self) {
        if let Self::Indexed(index) = self {
            if index.len() < INDEX_THRESHOLD / 2 {
                *self = Self::Queue(index.drain().map(|(_, request)| request).collect());
            } else if index.len() <= index.capacity() / 4 {
                index.shrink_to_fit();
            }
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Queue(queue) => queue.len(),
            Self::Indexed(index) => index.len(),
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = &DataRequest> {
        let (queue, index) = match self {
            Self::Queue(queue) => (Some(queue.iter()), None),
            Self::Indexed(index) => (None, Some(index.values())),
        };
        queue
            .into_iter()
            .flatten()
            .chain(index.into_iter().flatten())
    }
}

// The snapshot may be behind unread live records. Only a replay at the
// current cursor can be the reason this request is waiting for quota.
impl DataRequest {
    fn blocking_replay(&self) -> Option<&RetainedDelivery> {
        self.retained.front().filter(|delivery| {
            delivery.replay_at <= self.cursor.1 && delivery.qos != QoS::AtMostOnce
        })
    }

    fn replay_boundary(&self, id: ConnectionId) -> Option<(FilterIdx, u64, ConnectionId)> {
        let at = self.retained.front()?.replay_at;
        (at > self.cursor.1).then_some((self.filter_idx, at, id))
    }

    fn replay_deadline(&self, id: ConnectionId) -> Option<(Instant, ConnectionId, Arc<str>)> {
        let deadline = self.blocking_replay()?.data.expiry.deadline()?;
        Some((deadline, id, self.filter.clone()))
    }
}

#[derive(Default)]
pub struct Scheduler {
    /// Subscriptions and matching topics maintained per connection
    pub trackers: Slab<Tracker>,
    /// Connections with more pending requests and ready to make progress
    pub readyqueue: VecDeque<ConnectionId>,
    // Only non-shared subscriptions have snapshots, so each filter log
    // has at most one replay boundary per connection.
    replay_boundaries: BTreeSet<(FilterIdx, u64, ConnectionId)>,
    // One entry per expiring head, independent of changes to retained topics.
    replay_deadlines: BTreeSet<(Instant, ConnectionId, Arc<str>)>,
}

impl Scheduler {
    pub fn add(&mut self, tracker: Tracker) -> ConnectionId {
        self.trackers.insert(tracker)
    }

    pub fn remove(&mut self, id: ConnectionId) -> Tracker {
        let mut tracker = self.trackers.remove(id);
        if tracker.status == Status::Ready {
            self.readyqueue.retain(|&queued| queued != id);
        }
        // Quota belongs to the old connection. Restore a single queue for
        // session cleanup and re-evaluate every request on resumption.
        if let Some(mut waiting) = tracker.quota_waiters.take() {
            for request in waiting.iter() {
                self.cancel_replay(id, request);
            }
            while let Some(request) = tracker.data_requests.pop_front() {
                waiting.push_back(request);
            }
            tracker.data_requests = *waiting;
        }
        tracker
    }

    fn cancel_replay(&mut self, id: ConnectionId, request: &DataRequest) {
        if let Some(key) = request.replay_boundary(id) {
            self.replay_boundaries.remove(&key);
        } else if let Some(key) = request.replay_deadline(id) {
            self.replay_deadlines.remove(&key);
        }
    }

    pub fn defer(&mut self, id: ConnectionId, request: DataRequest) {
        if let Some(key) = request.replay_boundary(id) {
            self.replay_boundaries.insert(key);
        } else if let Some(key) = request.replay_deadline(id) {
            self.replay_deadlines.insert(key);
        }
        self.trackers[id]
            .quota_waiters
            .get_or_insert_default()
            .push_back(request);
    }

    fn take_deferred(
        &mut self,
        id: ConnectionId,
        take: impl FnOnce(&mut Requests) -> Option<DataRequest>,
    ) -> Option<DataRequest> {
        let request = self.trackers[id].take_deferred(take)?;
        self.cancel_replay(id, &request);
        Some(request)
    }

    pub fn pop_deferred(&mut self, id: ConnectionId) -> Option<DataRequest> {
        self.take_deferred(id, Requests::pop_front)
    }

    pub fn remove_request(&mut self, id: ConnectionId, filter: &str) -> Option<DataRequest> {
        self.trackers[id]
            .data_requests
            .remove(filter)
            .or_else(|| self.take_deferred(id, |waiting| waiting.remove(filter)))
    }

    pub fn request_for_replacement(
        &mut self,
        id: ConnectionId,
        filter: &str,
        qos: QoS,
        snapshot: Option<&RetainedDelivery>,
    ) -> Option<&mut DataRequest> {
        let tracker = &mut self.trackers[id];
        if let Some(waiting) = &mut tracker.quota_waiters
            && let Some(request) = waiting.get_mut(filter)
        {
            // Only live data adopts the new grant. A blocked retained
            // delivery keeps its place in the quota FIFO.
            if qos == QoS::AtMostOnce && request.blocking_replay().is_none() {
                if let Some(key) = request.replay_boundary(id) {
                    self.replay_boundaries.remove(&key);
                }
                tracker.make_runnable(filter);
            } else if request.retained.is_empty()
                && let Some(first) = snapshot
            {
                // A replacement can add the first snapshot to a request
                // already deferred behind unread live records.
                debug_assert!(first.replay_at > request.cursor.1);
                self.replay_boundaries
                    .insert((request.filter_idx, first.replay_at, id));
            }
        }
        tracker
            .data_requests
            .get_mut(filter)
            .or_else(|| tracker.quota_waiters.as_mut()?.get_mut(filter))
    }

    /// Advance one deferred request whose preceding live records were evicted.
    /// Return its previous cursor for the same alert as an ordinary log read.
    pub fn advance_evicted_replay(
        &mut self,
        idx: FilterIdx,
        filter: &str,
        head: Offset,
    ) -> Option<(ConnectionId, Offset)> {
        let &key = self
            .replay_boundaries
            .range((idx, 0, 0)..=(idx, head.1, ConnectionId::MAX))
            .next()?;
        self.replay_boundaries.remove(&key);
        let id = key.2;
        let request = self.trackers[id].deferred_mut(filter);
        let previous = std::mem::replace(&mut request.cursor, head);
        self.reconsider_replay(id, filter);
        Some((id, previous))
    }

    pub fn next_replay_deadline(&self) -> Option<Instant> {
        self.replay_deadlines.first().map(|entry| entry.0)
    }

    /// Expire one queued delivery and return the connection to credit.
    pub fn expire_replay(&mut self, now: Instant) -> Option<ConnectionId> {
        if self.next_replay_deadline()? > now {
            return None;
        }
        let (_, id, filter) = self.replay_deadlines.pop_first()?;
        let request = self.trackers[id].deferred_mut(&filter);
        let expired = request.retained.pop_front().expect("scheduled replay");
        debug_assert!(expired.data.expiry.expired(now));
        if request.retained.is_empty() {
            request.retained = VecDeque::new();
        }

        self.reconsider_replay(id, &filter);
        Some(id)
    }

    // Eviction and expiry can both expose a new replay. If it still needs
    // quota, arm its deadline in place without losing the FIFO position.
    fn reconsider_replay(&mut self, id: ConnectionId, filter: &str) {
        let tracker = &mut self.trackers[id];
        let request = tracker.deferred_mut(filter);
        if request.blocking_replay().is_some() {
            if let Some(key) = request.replay_deadline(id) {
                self.replay_deadlines.insert(key);
            }
        } else {
            tracker.make_runnable(filter);
            self.reschedule(id, ScheduleReason::FreshData);
        }
    }

    /// Next connection which is ready to make progress
    pub fn poll(&mut self) -> Option<(ConnectionId, Requests)> {
        let id = self.readyqueue.pop_front()?;
        let tracker = self.trackers.get_mut(id)?;

        let data_requests = std::mem::take(&mut tracker.data_requests);

        Some((id, data_requests))
    }

    pub fn track(&mut self, id: ConnectionId, request: DataRequest) {
        self.trackers[id].data_requests.push_back(request);
    }

    pub fn finish_turn(&mut self, id: ConnectionId, mut requests: Requests) {
        debug_assert_eq!(self.trackers[id].data_requests.len(), 0);
        requests.compact();
        self.trackers[id].data_requests = requests;
        // A shared delivery can wake another connection during this turn.
        // Requeue the current connection only if it can still make progress.
        if self.trackers[id].status == Status::Ready {
            self.readyqueue.push_back(id);
        }
    }

    pub fn reschedule(&mut self, id: ConnectionId, reason: ScheduleReason) {
        let tracker = self.trackers.get_mut(id).unwrap();
        if let Some(v) = tracker.try_ready(reason) {
            trace!(tracker_id = tracker.id, "reschedule {:?} -> Ready", v);
            self.readyqueue.push_back(id);
        }
    }

    pub fn pause(&mut self, id: ConnectionId, reason: PauseReason) {
        let tracker = self.trackers.get_mut(id).unwrap();

        trace!(
            tracker_id = tracker.id,
            "pause {:?} -> {:?}", tracker.status, reason
        );
        tracker.pause(reason);
    }
}

/// Used to register a new connection with the router
/// Connection messages encompasses a handle for router to
/// communicate with this connection
/// TODO: Don't expose tracker to the outside world
#[derive(Debug, Clone)]
pub struct Tracker {
    pub id: String,
    /// Runnable requests, checked out by the router during a scheduling turn.
    pub data_requests: Requests,
    /// Requests whose next delivery needs a free QoS 1/2 slot. Allocate
    /// this queue only for connections that actually exhaust their quota.
    quota_waiters: Option<Box<Requests>>,
    /// State machine
    pub status: Status,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Status {
    Ready,
    Paused(PauseReason),
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScheduleReason {
    Init,
    NewFilter,
    FreshData,
    ControlResponse,
    IncomingAck,
    Ready,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PauseReason {
    /// Waiting for fresh work or quota to resume deferred deliveries.
    Idle,
    Busy,
}

impl Tracker {
    pub fn new(client_id: String) -> Tracker {
        let requests = Requests::Queue(VecDeque::with_capacity(2));
        Tracker {
            id: client_id,
            data_requests: requests,
            quota_waiters: None,
            status: Status::Paused(PauseReason::Busy),
        }
    }

    fn deferred_mut(&mut self, filter: &str) -> &mut DataRequest {
        self.quota_waiters
            .as_mut()
            .and_then(|waiting| waiting.get_mut(filter))
            .expect("replay belongs to a deferred request")
    }

    fn take_deferred(
        &mut self,
        take: impl FnOnce(&mut Requests) -> Option<DataRequest>,
    ) -> Option<DataRequest> {
        let waiting = self.quota_waiters.as_mut()?;
        let request = take(waiting)?;
        if waiting.len() == 0 {
            self.quota_waiters = None;
        } else {
            waiting.compact();
        }
        Some(request)
    }

    // Only promote a request once its next delivery no longer depends on
    // a retained grant. Such a request has no outstanding expiry timer.
    fn make_runnable(&mut self, filter: &str) {
        let request = self
            .take_deferred(|waiting| waiting.remove(filter))
            .expect("request was deferred");
        debug_assert!(request.blocking_replay().is_none());
        self.data_requests.push_back(request);
    }

    /// Sets the state to ready if correct event to bring out of paused state
    /// is received.
    ///
    /// Doesn't change the state to ready if counter event is not received or
    /// if already in ready state
    ///
    /// Returns Some(previous state) if status is changed to ready.
    /// None return implies either the connection is already ready of the
    /// state cannot be changed to ready
    pub fn try_ready(&mut self, reason: ScheduleReason) -> Option<PauseReason> {
        let previous = match self.status {
            Status::Ready => return None,
            Status::Paused(p) => p,
        };

        match reason {
            ScheduleReason::Init => {
                debug_assert!(self.status == Status::Paused(PauseReason::Busy));
                self.status = Status::Ready;
                Some(previous)
            }
            // A full publish window still allows unrelated QoS 0 and control
            // packets. Only transport backpressure blocks the entire link.
            ScheduleReason::NewFilter
            | ScheduleReason::FreshData
            | ScheduleReason::ControlResponse
            | ScheduleReason::IncomingAck
                if previous != PauseReason::Busy =>
            {
                self.status = Status::Ready;
                Some(previous)
            }
            ScheduleReason::Ready => {
                debug_assert!(self.status == Status::Paused(PauseReason::Busy));
                self.status = Status::Ready;
                Some(previous)
            }
            _ => None,
        }
    }

    pub fn pause(&mut self, reason: PauseReason) {
        self.status = Status::Paused(reason);
    }
}

// Methods to check duplicates in trackers and schedulers
impl Scheduler {
    // Return a `Some` if duplicate were found, otherwise `None`
    #[cfg(debug_assertions)]
    pub fn check_readyqueue_duplicates(&self) -> Option<&VecDeque<ConnectionId>> {
        let readyqueue = &self.readyqueue;
        // In _worst_ case where all elements are unique, the size of uniq will be same as len of readyqueue
        let mut uniq = HashSet::with_capacity(readyqueue.len());

        let all_uniq = readyqueue.iter().all(|x| uniq.insert(x));

        if !all_uniq { Some(readyqueue) } else { None }
    }

    // Return a `Some` if duplicate were found, otherwise `None`
    pub fn check_tracker_duplicates(&self, id: ConnectionId) -> Option<&Requests> {
        let tracker = self.trackers.get(id).unwrap();
        let tracker_data_req = &tracker.data_requests;
        let mut uniq = HashSet::with_capacity(tracker_data_req.len());

        let all_uniq = tracker_data_req.iter().all(|x| uniq.insert(&x.filter));

        if !all_uniq {
            Some(&tracker.data_requests)
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{Publish, PublishProperties};

    fn request(filter: &str) -> DataRequest {
        DataRequest {
            filter: filter.into(),
            subscription_id: None,
            filter_idx: 0,
            qos: 0,
            cursor: (0, 7),
            read_count: 0,
            max_count: 100,
            retained: VecDeque::new(),
        }
    }

    fn expiring_replay(seconds: u32) -> RetainedDelivery {
        let mut publish = Publish::new("a/b", "value", true);
        publish.qos = QoS::AtLeastOnce;
        let properties = PublishProperties {
            message_expiry_interval: Some(seconds),
            ..Default::default()
        };
        RetainedDelivery {
            data: Arc::new((publish, Some(properties)).into()),
            qos: QoS::AtLeastOnce,
            replay_at: 7,
        }
    }

    #[test]
    fn eviction_arms_expiry_without_reordering_quota_waiters() {
        let mut scheduler = Scheduler::default();
        let id = scheduler.add(Tracker::new("client".into()));
        scheduler.trackers[id].pause(PauseReason::Idle);
        let mut first = request("a/+");
        first.qos = 1;
        first.cursor = (0, 5);
        first.retained.push_back(expiring_replay(10));
        let mut second = request("a/b");
        second.filter_idx = 1;
        second.qos = 1;
        second.cursor = (0, 5);
        second.retained.push_back(expiring_replay(20));
        scheduler.defer(id, first);
        scheduler.defer(id, second);

        assert_eq!(scheduler.advance_evicted_replay(0, "a/+", (1, 6)), None);
        assert!(scheduler.next_replay_deadline().is_none());
        assert_eq!(
            scheduler.advance_evicted_replay(0, "a/+", (2, 7)),
            Some((id, (0, 5)))
        );
        assert_eq!(scheduler.advance_evicted_replay(0, "a/+", (2, 7)), None);
        assert!(scheduler.next_replay_deadline().is_some());
        assert!(scheduler.readyqueue.is_empty());
        let first = scheduler.pop_deferred(id).unwrap();
        assert_eq!(first.filter.as_ref(), "a/+");
        assert_eq!(first.cursor, (2, 7));
        assert!(scheduler.next_replay_deadline().is_none());

        assert_eq!(
            scheduler.advance_evicted_replay(1, "a/b", (1, 9)),
            Some((id, (0, 5)))
        );
        let deadline = scheduler.next_replay_deadline().unwrap();
        assert_eq!(scheduler.expire_replay(deadline), Some(id));
        let (_, mut runnable) = scheduler.poll().unwrap();
        let second = runnable.pop_front().unwrap();
        assert_eq!(second.filter.as_ref(), "a/b");
        assert!(second.retained.is_empty());
    }

    #[test]
    fn leaving_the_quota_queue_cancels_eviction_wakeups() {
        let mut scheduler = Scheduler::default();
        let id = scheduler.add(Tracker::new("client".into()));
        let mut pending = request("a/+");
        pending.qos = 1;
        pending.cursor = (0, 5);
        pending.retained.push_back(expiring_replay(10));
        scheduler.defer(id, pending.clone());
        scheduler
            .request_for_replacement(id, "a/+", QoS::AtMostOnce, None)
            .unwrap()
            .qos = 0;
        assert!(scheduler.replay_boundaries.is_empty());
        scheduler.remove_request(id, "a/+").unwrap();

        scheduler.defer(id, pending.clone());
        scheduler.remove_request(id, "a/+").unwrap();
        assert!(scheduler.replay_boundaries.is_empty());

        scheduler.defer(id, pending);
        let saved = scheduler.remove(id);
        assert_eq!(saved.data_requests.len(), 1);
        assert_eq!(scheduler.add(Tracker::new("other".into())), id);
        assert_eq!(scheduler.advance_evicted_replay(0, "a/+", (1, 7)), None);
    }

    #[test]
    fn expiry_rearms_the_next_blocker_without_reordering_or_spinning() {
        let mut scheduler = Scheduler::default();
        let id = scheduler.add(Tracker::new("client".into()));
        scheduler.trackers[id].pause(PauseReason::Idle);
        let mut first = request("a/+");
        first
            .retained
            .extend([expiring_replay(10), expiring_replay(20)]);
        let mut second = request("a/b");
        second.retained.push_back(expiring_replay(30));
        scheduler.defer(id, first);
        scheduler.defer(id, second);

        let deadline = scheduler.next_replay_deadline().unwrap();
        assert_eq!(scheduler.expire_replay(deadline), Some(id));
        assert_eq!(scheduler.expire_replay(deadline), None);
        assert!(scheduler.readyqueue.is_empty());
        assert!(scheduler.next_replay_deadline().unwrap() > deadline);
        let first = scheduler.pop_deferred(id).unwrap();
        assert_eq!(first.filter.as_ref(), "a/+");
        assert_eq!(first.retained.len(), 1);
        assert_eq!(scheduler.replay_deadlines.len(), 1);

        let deadline = scheduler.next_replay_deadline().unwrap();
        assert_eq!(scheduler.expire_replay(deadline), Some(id));
        assert!(scheduler.next_replay_deadline().is_none());
        let (_, mut runnable) = scheduler.poll().unwrap();
        let second = runnable.pop_front().unwrap();
        assert_eq!(second.filter.as_ref(), "a/b");
        assert!(second.retained.is_empty());
    }

    #[test]
    fn unsubscribe_and_slot_reuse_cancel_deferred_expiry() {
        let mut scheduler = Scheduler::default();
        let id = scheduler.add(Tracker::new("client".into()));
        let mut pending = request("a/+");
        pending.retained.push_back(expiring_replay(10));
        scheduler.defer(id, pending);
        let deadline = scheduler.next_replay_deadline().unwrap();
        let removed = scheduler.remove_request(id, "a/+").unwrap();
        assert!(scheduler.next_replay_deadline().is_none());

        scheduler.defer(id, removed);
        let saved = scheduler.remove(id);
        assert_eq!(saved.data_requests.len(), 1);
        assert_eq!(scheduler.add(Tracker::new("other".into())), id);
        assert_eq!(scheduler.expire_replay(deadline), None);
        assert!(scheduler.readyqueue.is_empty());
    }

    #[test]
    fn scheduled_index_survives_rotation_and_releases_after_draining() {
        let mut scheduler = Scheduler::default();
        let id = scheduler.add(Tracker::new("client".into()));
        scheduler.reschedule(id, ScheduleReason::Init);
        scheduler.track(id, request("a/+"));
        let requests = &mut scheduler.trackers[id].data_requests;
        requests.get_mut("a/+").unwrap().qos = 1;
        for n in 0..INDEX_THRESHOLD {
            requests.push_back(request(&format!("$share/{n}/a/+")));
        }
        assert!(matches!(requests, Requests::Queue(_)));
        for n in (0..INDEX_THRESHOLD).rev() {
            let path = format!("$share/{n}/a/+");
            requests.get_mut(&path).unwrap().subscription_id = Some(n + 1);
        }
        assert!(matches!(requests, Requests::Indexed(_)));

        let (_, mut turn) = scheduler.poll().unwrap();
        let first = turn.pop_front().unwrap();
        assert_eq!(first.filter.as_ref(), "a/+");
        assert_eq!(first.qos, 1);
        turn.push_back(first);
        scheduler.finish_turn(id, turn);

        let requests = &mut scheduler.trackers[id].data_requests;
        assert!(matches!(requests, Requests::Indexed(_)));
        assert_eq!(requests.remove("a/+").unwrap().cursor, (0, 7));
        assert!(requests.get_mut("a/+").is_none());
        let (_, mut turn) = scheduler.poll().unwrap();
        for n in 0..INDEX_THRESHOLD - 1 {
            let next = turn.pop_front().unwrap();
            assert_eq!(next.subscription_id, Some(n + 1));
        }
        scheduler.finish_turn(id, turn);
        let requests = &mut scheduler.trackers[id].data_requests;
        assert!(matches!(requests, Requests::Queue(_)));
        assert_eq!(
            requests.pop_front().unwrap().subscription_id,
            Some(INDEX_THRESHOLD)
        );
    }
}
