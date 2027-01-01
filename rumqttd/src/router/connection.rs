use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use bytes::Bytes;

use crate::Topic;
use crate::protocol::{LastWill, LastWillProperties};

use super::{ConnectionEvents, registration::TakeoverSender};

/// Used to register a new connection with the router
/// Connection messages encompasses a handle for router to
/// communicate with this connection
#[derive(Debug)]
pub struct Connection {
    pub client_id: String,
    /// Id of client's organisation/tenant and the prefix associated with tenant's MQTT topic
    pub tenant_prefix: Option<String>,
    /// Dynamically create subscription filters incase they didn't exist during a publish
    pub dynamic_filters: bool,
    /// Discard any previous session at CONNECT.
    pub clean: bool,
    pub(crate) supports_server_disconnect: bool,
    pub(crate) takeover: Option<TakeoverSender>,
    /// Seconds to keep state after disconnect. u32::MAX means indefinitely.
    pub(crate) session_expiry_interval: u32,
    /// Subscriptions
    pub subscriptions: HashSet<Arc<str>>,
    pub(crate) pending_retained: usize,
    /// Last will of this connection
    pub last_will: Option<LastWill>,
    /// Properties of Last will
    pub last_will_properties: Option<LastWillProperties>,
    /// Connection events
    pub events: ConnectionEvents,
    /// Topic aliases set by clients
    pub(crate) topic_aliases: HashMap<u16, Topic>,
    /// Topic aliases used by broker
    pub(crate) broker_topic_aliases: Option<BrokerAliases>,
}

impl Connection {
    /// Create connection state to hold identifying information of connecting device
    pub fn new(
        tenant_id: Option<String>,
        client_id: String,
        clean: bool,
        dynamic_filters: bool,
    ) -> Connection {
        // Change client id to -> tenant_id.client_id and derive topic path prefix
        // to validate topics
        let (client_id, tenant_prefix) = match tenant_id {
            Some(tenant_id) => {
                let tenant_prefix = Some("/tenants/".to_owned() + &tenant_id + "/");
                let client_id = tenant_id + "." + &client_id;
                (client_id, tenant_prefix)
            }
            None => (client_id, None),
        };

        Connection {
            client_id,
            tenant_prefix,
            dynamic_filters,
            clean,
            supports_server_disconnect: false,
            takeover: None,
            session_expiry_interval: if clean { 0 } else { u32::MAX },
            subscriptions: HashSet::default(),
            last_will: None,
            last_will_properties: None,
            events: ConnectionEvents::default(),
            topic_aliases: HashMap::new(),
            broker_topic_aliases: None,
            pending_retained: 0,
        }
    }

    pub fn topic_alias_max(&mut self, max: u16) -> &mut Connection {
        // if topic_alias_max is 0, that means client doesn't want to use / support topic alias
        if max > 0 {
            self.broker_topic_aliases = Some(BrokerAliases::new(max));
        }
        self
    }

    pub fn last_will(
        &mut self,
        will: Option<LastWill>,
        props: Option<LastWillProperties>,
    ) -> &mut Connection {
        self.last_will = will;
        self.last_will_properties = props;
        self
    }
}

/// Outgoing aliases belong to the network connection. Keep each binding
/// stable until disconnect and send full topic names once the table is full.
#[derive(Debug)]
pub(crate) struct BrokerAliases {
    topics: HashMap<Bytes, u16>,
    maximum: u16,
}

impl BrokerAliases {
    fn new(maximum: u16) -> Self {
        Self {
            topics: HashMap::new(),
            maximum,
        }
    }

    pub fn encode(&mut self, topic: &mut Bytes) -> Option<u16> {
        if let Some(&alias) = self.topics.get(topic) {
            topic.clear();
            return Some(alias);
        }
        if self.topics.len() >= usize::from(self.maximum) {
            return None;
        }
        let alias = self.topics.len() as u16 + 1;
        // Avoid retaining the entire packet backing a sliced topic.
        self.topics.insert(Bytes::copy_from_slice(topic), alias);
        Some(alias)
    }
}
