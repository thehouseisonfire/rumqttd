//! Delayed Wills belong to the session and can outlive a listener runtime.
use super::Connection;
use crate::protocol::{LastWill, LastWillProperties};
use std::{
    collections::{BTreeSet, HashMap},
    time::{Duration, Instant},
};

pub(super) struct Will {
    pub message: LastWill,
    pub properties: Option<LastWillProperties>,
    #[cfg(feature = "validate-tenant-prefix")]
    pub tenant_prefix: Option<String>,
}

#[derive(Default)]
pub(super) struct PendingWills {
    pending: HashMap<String, (Instant, Will)>,
    deadlines: BTreeSet<(Instant, String)>,
}

impl PendingWills {
    pub fn disconnect(&mut self, connection: &mut Connection, now: Instant) -> Option<Will> {
        let will = Will {
            message: connection.last_will.take()?,
            properties: connection.last_will_properties.take(),
            #[cfg(feature = "validate-tenant-prefix")]
            tenant_prefix: connection.tenant_prefix.take(),
        };
        let delay = will
            .properties
            .as_ref()
            .and_then(|p| p.delay_interval)
            .unwrap_or(0)
            .min(connection.session_expiry_interval);
        if delay == 0 {
            return Some(will);
        }

        let deadline = now + Duration::from_secs(delay.into());
        let id = &connection.client_id;
        if let Some((previous, _)) = self.pending.insert(id.clone(), (deadline, will)) {
            self.deadlines.remove(&(previous, id.clone()));
        }
        self.deadlines.insert((deadline, id.clone()));
        None
    }

    /// Resuming the same session before the deadline cancels the Will.
    /// Starting a new session ends the old one and makes its Will due.
    pub fn reconnect(&mut self, id: &str, clean: bool, now: Instant) -> Option<Will> {
        let (id, (deadline, will)) = self.pending.remove_entry(id)?;
        self.deadlines.remove(&(deadline, id));
        (clean || now >= deadline).then_some(will)
    }

    pub fn next_deadline(&self) -> Option<Instant> {
        self.deadlines.first().map(|(deadline, _)| *deadline)
    }

    pub fn pop_due(&mut self, now: Instant) -> Option<Will> {
        if self.next_deadline()? > now {
            return None;
        }
        let (_, id) = self.deadlines.pop_first()?;
        self.pending.remove(&id).map(|(_, will)| will)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::QoS;

    fn client() -> Connection {
        let mut client = Connection::new(None, "client".into(), false, false);
        client.last_will(
            Some(LastWill {
                topic: "a".into(),
                message: "lost".into(),
                qos: QoS::AtMostOnce,
                retain: false,
            }),
            Some(LastWillProperties {
                delay_interval: Some(10),
                payload_format_indicator: None,
                message_expiry_interval: None,
                content_type: None,
                response_topic: None,
                correlation_data: None,
                user_properties: Vec::new(),
            }),
        );
        client
    }

    #[test]
    fn reconnect_cancels_only_an_unexpired_will_for_the_same_session() {
        let mut wills = PendingWills::default();
        let start = Instant::now();
        let deadline = start + Duration::from_secs(10);
        for (clean, now, publish) in [
            (false, start, false),
            (true, start, true),
            (false, deadline, true),
        ] {
            assert!(wills.disconnect(&mut client(), start).is_none());
            assert_eq!(wills.next_deadline(), Some(deadline));
            assert!(wills.pop_due(start).is_none());
            assert_eq!(wills.reconnect("client", clean, now).is_some(), publish);
            assert_eq!(wills.next_deadline(), None);
            assert!(wills.pop_due(deadline).is_none());
        }
    }
}
