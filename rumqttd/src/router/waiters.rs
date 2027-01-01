use super::DataRequest;
use crate::ConnectionId;
use hashlink::LinkedHashMap;
use std::collections::VecDeque;
use std::sync::Arc;

type Waiter = (ConnectionId, DataRequest);
type Key = (ConnectionId, Arc<str>);

// Bound a small queue's linear search without indexing every broadcast.
const INDEX_THRESHOLD: usize = 32;

/// Requests parked on one log, in wake-up order. A connection can have
/// ordinary and shared subscriptions on the same log, so use the full path.
#[derive(Debug)]
pub enum Waiters {
    Queue(VecDeque<Waiter>),
    Indexed(LinkedHashMap<Key, DataRequest>),
}

impl Default for Waiters {
    fn default() -> Self {
        Self::Queue(VecDeque::new())
    }
}

impl Waiters {
    // Console inspection only.
    pub fn iter(&self) -> Box<dyn Iterator<Item = (ConnectionId, &DataRequest)> + '_> {
        match self {
            Self::Queue(queue) => Box::new(queue.iter().map(|(id, request)| (*id, request))),
            Self::Indexed(index) => Box::new(index.iter().map(|((id, _), request)| (*id, request))),
        }
    }

    #[inline]
    pub fn register(&mut self, id: ConnectionId, request: DataRequest) {
        match self {
            Self::Queue(queue) => queue.push_back((id, request)),
            Self::Indexed(index) => {
                let previous = index.insert((id, request.filter.clone()), request);
                debug_assert!(previous.is_none());
            }
        }
    }

    // Most queues go straight from parking to a broadcast. Only build an
    // ordered index on the first targeted operation in a large queue.
    fn index_if_large(&mut self) {
        if let Self::Queue(queue) = self
            && queue.len() >= INDEX_THRESHOLD
        {
            let mut index = LinkedHashMap::with_capacity(queue.len());
            for (id, request) in queue.drain(..) {
                index.insert((id, request.filter.clone()), request);
            }
            *self = Self::Indexed(index);
        }
    }

    pub fn get_mut(&mut self, id: ConnectionId, filter: &Arc<str>) -> Option<&mut DataRequest> {
        self.index_if_large();
        match self {
            Self::Queue(queue) => queue
                .iter_mut()
                .find(|(owner, request)| *owner == id && request.filter == *filter)
                .map(|(_, request)| request),
            Self::Indexed(index) => index.get_mut(&(id, filter.clone())),
        }
    }

    pub fn remove(&mut self, id: ConnectionId, filter: &Arc<str>) -> Option<DataRequest> {
        self.index_if_large();
        match self {
            Self::Queue(queue) => {
                let slot = queue
                    .iter()
                    .position(|(owner, request)| *owner == id && request.filter == *filter)?;
                queue.remove(slot).map(|(_, request)| request)
            }
            Self::Indexed(index) => {
                let removed = index.remove(&(id, filter.clone()))?;
                // A quiet log may lose most of its subscribers without an append.
                if index.is_empty() {
                    *self = Self::default();
                } else if index.len() <= index.capacity() / 4 {
                    index.shrink_to_fit();
                }
                Some(removed)
            }
        }
    }

    pub fn wake(&mut self, notifications: &mut VecDeque<Waiter>) {
        match self {
            Self::Queue(queue) => {
                if queue.is_empty() {
                    return;
                }
                // Hand off the buffer when possible, without leaving a small
                // filter holding a larger buffer from another log.
                if notifications.is_empty() && notifications.capacity() <= queue.capacity() {
                    std::mem::swap(queue, notifications);
                } else {
                    notifications.append(queue);
                }
            }
            Self::Indexed(index) => {
                notifications.extend(index.drain().map(|((id, _), request)| (id, request)));
                *self = Self::default();
            }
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
    fn reverse_updates_preserve_wake_order_and_only_index_large_queues_on_demand() {
        let path = Arc::from("a/+");
        for size in [INDEX_THRESHOLD - 1, INDEX_THRESHOLD, INDEX_THRESHOLD * 4] {
            let mut waiters = Waiters::default();
            for id in 0..size {
                waiters.register(id, request("a/+"));
            }
            assert!(matches!(waiters, Waiters::Queue(_)));
            for id in (0..size).rev() {
                let parked = waiters.get_mut(id, &path).unwrap();
                parked.subscription_id = Some(id + 1);
            }
            assert_eq!(
                matches!(waiters, Waiters::Indexed(_)),
                size >= INDEX_THRESHOLD
            );

            let mut notifications = VecDeque::new();
            waiters.wake(&mut notifications);
            assert!(matches!(waiters, Waiters::Queue(_)));
            assert_eq!(notifications.len(), size);
            for (expected, (id, request)) in notifications.into_iter().enumerate() {
                assert_eq!(id, expected);
                assert_eq!(request.subscription_id, Some(id + 1));
                assert_eq!(request.cursor, (0, 7));
            }
        }
    }

    #[test]
    fn indexed_removal_distinguishes_shared_paths_and_reused_slots() {
        let mut waiters = Waiters::default();
        let path = Arc::from("a/+");
        let shared = Arc::from("$share/g/a/+");
        for id in 0..INDEX_THRESHOLD {
            waiters.register(id, request("a/+"));
        }
        waiters.register(1, request("$share/g/a/+"));
        assert_eq!(waiters.remove(1, &path).unwrap().filter, path);
        assert!(waiters.remove(1, &path).is_none());
        waiters.register(1, request("a/+"));
        for id in 2..INDEX_THRESHOLD {
            assert!(waiters.remove(id, &path).is_some());
        }
        assert_eq!(waiters.get_mut(1, &shared).unwrap().filter, shared);
        let mut notifications = VecDeque::new();
        waiters.wake(&mut notifications);
        assert_eq!(notifications.len(), 3);
        assert_eq!(notifications[0].0, 0);
        assert_eq!(notifications[1].1.filter, shared);
        assert_eq!(notifications[2].1.filter, path);
        assert!(waiters.get_mut(1, &path).is_none());
    }
}
