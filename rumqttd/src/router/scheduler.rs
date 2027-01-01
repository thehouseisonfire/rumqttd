use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use hashlink::LinkedHashMap;
use serde::{Deserialize, Serialize};
use slab::Slab;
use tracing::trace;

use super::{DataRequest, INDEX_THRESHOLD};
use crate::ConnectionId;

/// One FIFO per connection. Most requests are consumed without any lookup.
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

#[derive(Default)]
pub struct Scheduler {
    /// Subscriptions and matching topics maintained per connection
    pub trackers: Slab<Tracker>,
    /// Connections with more pending requests and ready to make progress
    pub readyqueue: VecDeque<ConnectionId>,
}

impl Scheduler {
    pub fn add(&mut self, tracker: Tracker) -> ConnectionId {
        self.trackers.insert(tracker)
    }

    pub fn remove(&mut self, id: ConnectionId) -> Tracker {
        let tracker = self.trackers.remove(id);
        if tracker.status == Status::Ready {
            self.readyqueue.retain(|&queued| queued != id);
        }
        tracker
    }

    /// Next connection which is ready to make progress
    pub fn poll(&mut self) -> Option<(ConnectionId, Requests)> {
        let id = self.readyqueue.pop_front()?;
        let tracker = self.trackers.get_mut(id)?;

        let data_requests = std::mem::take(&mut tracker.data_requests);

        // Implicitly reschedule the connection. Router will take care of explicitly pausing if
        // required (it has the state necessary to determine if pausing is required)
        self.readyqueue.push_back(id);
        Some((id, data_requests))
    }

    pub fn track(&mut self, id: ConnectionId, request: DataRequest) {
        self.trackers[id].data_requests.push_back(request);
    }

    pub fn finish_turn(&mut self, id: ConnectionId, mut requests: Requests) {
        debug_assert_eq!(self.trackers[id].data_requests.len(), 0);
        requests.compact();
        self.trackers[id].data_requests = requests;
    }

    pub fn reschedule(&mut self, id: ConnectionId, reason: ScheduleReason) {
        let tracker = self.trackers.get_mut(id).unwrap();
        if let Some(v) = tracker.try_ready(reason) {
            trace!(tracker_id = tracker.id, "reschedule {:?} -> Ready", v);
            self.readyqueue.push_back(id);
        }
    }

    pub fn pause(&mut self, id: ConnectionId, reason: PauseReason) {
        assert_eq!(self.readyqueue.pop_back(), Some(id));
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
    /// Data requests of all the subscriptions of this connection
    pub data_requests: Requests,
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
    Caughtup,
    InflightFull,
    Busy,
}

impl Tracker {
    pub fn new(client_id: String) -> Tracker {
        let requests = Requests::Queue(VecDeque::with_capacity(2));
        Tracker {
            id: client_id,
            data_requests: requests,
            status: Status::Paused(PauseReason::Busy),
        }
    }

    pub fn _reset(&mut self) {
        self.data_requests = Requests::default();
        self.status = Status::Paused(PauseReason::Busy);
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
            ScheduleReason::NewFilter if previous == PauseReason::Caughtup => {
                self.status = Status::Ready;
                Some(previous)
            }
            ScheduleReason::FreshData if previous == PauseReason::Caughtup => {
                self.status = Status::Ready;
                Some(previous)
            }
            // A full publish window must still allow control packets. Busy
            // means the transport itself is blocked, so wait for its wakeup.
            ScheduleReason::ControlResponse | ScheduleReason::IncomingAck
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
