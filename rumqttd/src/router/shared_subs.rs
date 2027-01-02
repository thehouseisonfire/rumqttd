use super::DataRequest;
use crate::ConnectionId;
use rand::Rng;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

pub struct SharedGroup {
    // Keep active connection slots in subscription order.
    clients: Vec<ConnectionId>,
    // Non-selected members wait here until it is their turn to read the log.
    waiting: HashMap<ConnectionId, DataRequest>,
    /// Keep the cursor while a persistent member is offline, but only
    /// connected members participate in delivery selection.
    pub offline: usize,
    // Index of the member selected for the next delivery.
    current_client_index: usize,
    pub cursor: (u64, u64),
    pub strategy: Strategy,
}

impl SharedGroup {
    pub fn new(cursor: (u64, u64), strategy: Strategy) -> Self {
        SharedGroup {
            clients: vec![],
            waiting: HashMap::new(),
            offline: 0,
            current_client_index: 0,
            cursor,
            strategy,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.clients.is_empty() && self.offline == 0
    }

    pub fn current_client(&self) -> Option<ConnectionId> {
        self.clients.get(self.current_client_index).copied()
    }

    pub fn park(&mut self, id: ConnectionId, request: DataRequest) {
        debug_assert_ne!(self.current_client(), Some(id));
        let previous = self.waiting.insert(id, request);
        debug_assert!(previous.is_none());
    }

    pub fn waiting_mut(&mut self, id: ConnectionId) -> Option<&mut DataRequest> {
        self.waiting.get_mut(&id)
    }

    pub fn take_waiting(&mut self, id: ConnectionId) -> Option<DataRequest> {
        self.waiting.remove(&id)
    }

    pub fn add_client(&mut self, id: ConnectionId) {
        self.clients.push(id);
    }

    pub fn remove_client(&mut self, id: ConnectionId) {
        debug_assert!(!self.waiting.contains_key(&id));
        let Some(index) = self.clients.iter().position(|&member| member == id) else {
            return;
        };
        self.clients.remove(index);
        // Persistent groups can outlive a burst of active subscribers.
        if self.clients.len() <= self.waiting.capacity() / 4 {
            self.waiting.shrink_to_fit();
        }
        if index < self.current_client_index {
            self.current_client_index -= 1;
        } else if self.current_client_index == self.clients.len() {
            self.current_client_index = 0;
        }
    }

    pub fn update_next_client(&mut self) {
        match self.strategy {
            Strategy::RoundRobin => {
                self.current_client_index = (self.current_client_index + 1) % self.clients.len();
            }
            Strategy::Random => {
                self.current_client_index = rand::thread_rng().gen_range(0..self.clients.len());
            }
            Strategy::Sticky => {}
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Strategy {
    #[default]
    RoundRobin,
    Random,
    Sticky,
}

#[cfg(test)]
mod tests {
    use crate::router::shared_subs::Strategy;

    use super::SharedGroup;

    fn round_robin_group() -> SharedGroup {
        let mut group = SharedGroup::new((0, 0), Strategy::RoundRobin);
        for id in 0..3 {
            group.add_client(id);
        }
        group
    }

    #[test]
    fn performs_round_robin() {
        let mut group = round_robin_group();
        group.update_next_client();
        assert_eq!(group.current_client_index, 1);
        group.update_next_client();
        assert_eq!(group.current_client_index, 2);
        group.update_next_client();
        assert_eq!(group.current_client_index, 0);
        group.add_client(3);
        assert_eq!(group.current_client_index, 0);
    }

    #[test]
    fn handles_round_robin_when_start_removed() {
        // [ A, B, C ] => 0
        // we remove A
        // [ B, C ] => Should be the next client (B)
        let mut group = round_robin_group();
        group.remove_client(0);
        assert_eq!(group.current_client_index, 0);
        group.update_next_client();
        assert_eq!(group.current_client_index, 1);
        group.update_next_client();
        assert_eq!(group.current_client_index, 0);
    }

    #[test]
    fn handles_round_robin_when_last_removed() {
        // [ A, B, C ] => 2 (C)
        // we remove C
        // [ A, B ] => Should be the next client (A)
        let mut group = round_robin_group();
        group.update_next_client();
        assert_eq!(group.current_client_index, 1);
        group.update_next_client();
        assert_eq!(group.current_client_index, 2);
        group.remove_client(2);
        assert_eq!(group.current_client_index, 0);
    }
}
