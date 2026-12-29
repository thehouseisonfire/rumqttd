use std::{
    collections::{BTreeSet, HashMap},
    time::Instant,
};

use super::{
    ConnectionEvents,
    iobufs::Inflight,
    logs::PendingQos2,
    scheduler::{PauseReason, Tracker},
};

pub struct Graveyard {
    connections: HashMap<String, SavedState>,
    deadlines: BTreeSet<(Instant, String)>,
}

impl Graveyard {
    pub fn new() -> Graveyard {
        Graveyard {
            connections: HashMap::new(),
            deadlines: BTreeSet::new(),
        }
    }

    pub fn next_deadline(&self) -> Option<Instant> {
        self.deadlines.first().map(|(deadline, _)| *deadline)
    }

    /// Retain metrics, returning the expired session for shared subscription cleanup.
    pub fn pop_expired(&mut self, now: Instant) -> Option<SessionState> {
        if self.next_deadline()? > now {
            return None;
        }
        let (_, id) = self.deadlines.pop_first()?;
        self.connections.get_mut(&id)?.session_state.take()
    }

    pub fn get(&self, id: &str) -> Option<&SavedState> {
        self.connections.get(id)
    }

    pub fn retrieve(&mut self, id: &str) -> Option<SavedState> {
        let (id, saved) = self.connections.remove_entry(id)?;
        if let Some(deadline) = saved.deadline() {
            self.deadlines.remove(&(deadline, id));
        }
        Some(saved)
    }

    fn insert(&mut self, id: String, state: SavedState) -> Option<SessionState> {
        // Duplicate client IDs can replace saved state without resuming it.
        if let Some(deadline) = self.get(&id).and_then(SavedState::deadline) {
            self.deadlines.remove(&(deadline, id.clone()));
        }
        if let Some(deadline) = state.deadline() {
            self.deadlines.insert((deadline, id.clone()));
        }
        self.connections
            .insert(id, state)
            .and_then(|old| old.session_state)
    }

    pub fn save_state(
        &mut self,
        mut session: SessionState,
        metrics: ConnectionEvents,
    ) -> Option<SessionState> {
        session.tracker.pause(PauseReason::Busy);
        self.insert(
            session.tracker.id.clone(),
            SavedState {
                session_state: Some(session),
                metrics,
            },
        )
    }

    /// Save only metrics for connection
    pub fn save_metrics(&mut self, id: String, metrics: ConnectionEvents) -> Option<SessionState> {
        self.insert(
            id,
            SavedState {
                session_state: None,
                metrics,
            },
        )
    }
}

#[derive(Debug)]
pub struct SavedState {
    pub session_state: Option<SessionState>,
    pub metrics: ConnectionEvents,
}

impl SavedState {
    fn deadline(&self) -> Option<Instant> {
        self.session_state.as_ref()?.expires_at
    }
}

#[derive(Debug)]
pub struct SessionState {
    pub expires_at: Option<Instant>,
    // Each request contains the full subscription filter and its read cursor.
    pub tracker: Tracker,
    pub subscription_ids: HashMap<String, usize>,
    pub inbound: PendingQos2,
    pub outbound: Inflight,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn replacement_and_resumption_remove_stale_expiry_deadlines() {
        let mut sessions = Graveyard::new();
        let first = Instant::now();
        let later = first + Duration::from_secs(30);
        let save = |sessions: &mut Graveyard, deadline| {
            sessions.save_state(
                SessionState {
                    expires_at: Some(deadline),
                    tracker: Tracker::new("p".into()),
                    subscription_ids: HashMap::new(),
                    inbound: PendingQos2::new(),
                    outbound: Inflight::default(),
                },
                ConnectionEvents::default(),
            );
        };
        save(&mut sessions, first);
        save(&mut sessions, later);
        assert!(sessions.pop_expired(first).is_none());
        assert_eq!(sessions.next_deadline(), Some(later));
        assert!(sessions.retrieve("p").unwrap().session_state.is_some());
        assert_eq!(sessions.next_deadline(), None);

        save(&mut sessions, later);
        assert!(sessions.pop_expired(later).is_some());
        assert!(sessions.get("p").unwrap().session_state.is_none());
        assert_eq!(sessions.next_deadline(), None);
    }
}
