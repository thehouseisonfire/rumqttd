use crate::ConnectionId;
use crate::protocol::{
    Filter, LastWill, LastWillProperties, Packet, Publish, QoS, RetainForwardRule, Subscribe,
    Unsubscribe,
};
use crate::router::Ack;
use crate::router::{
    Connection, Event, Notification, Registration, ShadowRequest,
    iobufs::{Incoming, Outgoing},
};
use bytes::Bytes;
use flume::{Receiver, RecvError, RecvTimeoutError, SendError, Sender, TrySendError};
use parking_lot::lock_api::MutexGuard;
use parking_lot::{Mutex, RawMutex};

use std::collections::VecDeque;
use std::mem;
use std::sync::Arc;
use std::time::Instant;

#[derive(Debug, thiserror::Error)]
pub enum LinkError {
    #[error("Unexpected router message")]
    NotConnectionAck,
    #[error("ConnAck error {0}")]
    ConnectionAck(String),
    #[error("Channel try send error")]
    TrySend(#[from] TrySendError<(ConnectionId, Event)>),
    #[error("Channel send error")]
    Send(#[from] SendError<(ConnectionId, Event)>),
    #[error("Channel recv error")]
    Recv(#[from] RecvError),
    #[error("Channel timeout recv error")]
    RecvTimeout(#[from] RecvTimeoutError),
    #[error("Timeout = {0}")]
    Elapsed(#[from] tokio::time::error::Elapsed),
}

// used to build LinkTx and LinkRx
pub struct LinkBuilder<'a> {
    tenant_id: Option<String>,
    client_id: &'a str,
    router_tx: Sender<(ConnectionId, Event)>,
    // true by default
    clean_session: bool,
    session_expiry_interval: Option<u32>,
    receive_maximum: u16,
    last_will: Option<LastWill>,
    last_will_properties: Option<LastWillProperties>,
    // false by default
    dynamic_filters: bool,
    // default to 0, indicating to not use topic alias
    topic_alias_max: u16,
}

impl<'a> LinkBuilder<'a> {
    pub fn new(client_id: &'a str, router_tx: Sender<(ConnectionId, Event)>) -> Self {
        LinkBuilder {
            client_id,
            router_tx,
            tenant_id: None,
            clean_session: true,
            session_expiry_interval: None,
            receive_maximum: u16::MAX,
            last_will: None,
            last_will_properties: None,
            dynamic_filters: false,
            topic_alias_max: 0,
        }
    }

    pub fn tenant_id(mut self, tenant_id: Option<String>) -> Self {
        self.tenant_id = tenant_id;
        self
    }

    pub fn last_will(mut self, last_will: Option<LastWill>) -> Self {
        self.last_will = last_will;
        self
    }

    pub fn last_will_properties(
        mut self,
        last_will_properties: Option<LastWillProperties>,
    ) -> Self {
        self.last_will_properties = last_will_properties;
        self
    }

    pub fn topic_alias_max(mut self, max: u16) -> Self {
        self.topic_alias_max = max;
        self
    }

    pub fn clean_session(mut self, clean: bool) -> Self {
        self.clean_session = clean;
        self
    }

    pub(super) fn session_expiry_interval(mut self, interval: u32) -> Self {
        self.session_expiry_interval = Some(interval);
        self
    }

    pub(super) fn receive_maximum(mut self, maximum: u16) -> Self {
        self.receive_maximum = maximum;
        self
    }

    pub fn dynamic_filters(mut self, dynamic_filters: bool) -> Self {
        self.dynamic_filters = dynamic_filters;
        self
    }

    /// Remote and bridge tasks own both halves for the whole registration.
    /// Local callers can keep publishing independently of their receiver.
    pub(crate) fn build_managed(self) -> Result<(LinkTx, LinkRx, Notification), LinkError> {
        let (tx, mut rx, ack) = self.build()?;
        rx.disconnect_on_drop = true;
        Ok((tx, rx, ack))
    }

    pub fn build(self) -> Result<(LinkTx, LinkRx, Notification), LinkError> {
        // Connect to router
        // Local connections to the router shall have access to all subscriptions
        let mut connection = Connection::new(
            self.tenant_id,
            self.client_id.to_owned(),
            self.clean_session,
            self.dynamic_filters,
        );

        if let Some(interval) = self.session_expiry_interval {
            connection.session_expiry_interval = interval;
        }
        connection
            .last_will(self.last_will, self.last_will_properties)
            .topic_alias_max(self.topic_alias_max);
        let incoming = Incoming::new(connection.client_id.to_owned());
        let (outgoing, link_rx) =
            Outgoing::new(connection.client_id.to_owned(), self.receive_maximum);
        let outgoing_data_buffer = outgoing.buffer();
        let incoming_data_buffer = incoming.buffer();

        let event = Event::Connect(Box::new(Registration {
            connection,
            incoming,
            outgoing,
        }));

        self.router_tx.send((0, event))?;

        link_rx.recv()?;
        let notification = outgoing_data_buffer
            .lock()
            .pop_front()
            .ok_or(LinkError::NotConnectionAck)?;

        // Right now link identifies failure with dropped rx in router,
        // which is probably ok. We need this here to get id assigned by router
        let id = match notification {
            Notification::DeviceAck(Ack::ConnAck(id, ..)) => id,
            _message => return Err(LinkError::NotConnectionAck),
        };

        let tx = LinkTx::new(id, self.router_tx.clone(), incoming_data_buffer);
        let rx = LinkRx::new(id, self.router_tx, link_rx, outgoing_data_buffer);
        Ok((tx, rx, notification))
    }
}

pub struct LinkTx {
    pub(crate) connection_id: ConnectionId,
    router_tx: Sender<(ConnectionId, Event)>,
    recv_buffer: Arc<Mutex<VecDeque<Packet>>>,
}

// LinkTx has exclusive producer access while sending. The router can take
// the entire batch on a prior wakeup, but never removes a single packet.
struct PendingPacket<'a> {
    buffer: &'a Mutex<VecDeque<Packet>>,
    len: usize,
}

impl PendingPacket<'_> {
    fn commit(mut self) -> usize {
        mem::take(&mut self.len)
    }
}

impl Drop for PendingPacket<'_> {
    fn drop(&mut self) {
        if self.len != 0 {
            let mut buffer = self.buffer.lock();
            if buffer.len() == self.len {
                buffer.pop_back();
            }
        }
    }
}

fn subscribe_packet(filter: String) -> Packet {
    let filters = vec![Filter {
        path: filter,
        qos: QoS::AtMostOnce,
        nolocal: false,
        preserve_retain: false,
        retain_forward_rule: RetainForwardRule::Never,
    }];

    let subscribe = Subscribe { pkid: 0, filters };

    Packet::Subscribe(subscribe, None)
}

fn unsubscribe_packet(filter: String) -> Packet {
    let unsubscribe = Unsubscribe {
        pkid: 0,
        filters: vec![filter],
    };

    Packet::Unsubscribe(unsubscribe, None)
}

impl LinkTx {
    pub fn new(
        connection_id: ConnectionId,
        router_tx: Sender<(ConnectionId, Event)>,
        recv_buffer: Arc<Mutex<VecDeque<Packet>>>,
    ) -> LinkTx {
        LinkTx {
            connection_id,
            router_tx,
            recv_buffer,
        }
    }

    pub fn buffer(&self) -> MutexGuard<'_, RawMutex, VecDeque<Packet>> {
        self.recv_buffer.lock()
    }

    fn enqueue(&self, data: Packet) -> PendingPacket<'_> {
        let mut buffer = self.recv_buffer.lock();
        buffer.push_back(data);
        PendingPacket {
            buffer: &self.recv_buffer,
            len: buffer.len(),
        }
    }

    fn push(&mut self, data: Packet) -> Result<usize, LinkError> {
        let pending = self.enqueue(data);
        self.router_tx
            .send((self.connection_id, Event::DeviceData))?;
        Ok(pending.commit())
    }

    /// Waits for router capacity without blocking the runtime. Cancelling
    /// removes the packet unless the router already took it with an earlier batch.
    pub async fn send(&mut self, data: Packet) -> Result<usize, LinkError> {
        let pending = self.enqueue(data);
        self.notify().await?;
        Ok(pending.commit())
    }

    fn try_push(&mut self, data: Packet) -> Result<usize, LinkError> {
        // The router takes this same lock to drain the batch. Reserve the
        // wakeup first so a failed try_send never publishes a rejected packet.
        let mut buffer = self.recv_buffer.lock();
        self.router_tx
            .try_send((self.connection_id, Event::DeviceData))?;
        buffer.push_back(data);
        Ok(buffer.len())
    }

    pub(crate) async fn notify(&self) -> Result<(), LinkError> {
        self.router_tx
            .send_async((self.connection_id, Event::DeviceData))
            .await?;

        Ok(())
    }

    /// Sends a MQTT Publish to the router
    pub fn publish<S, V>(&mut self, topic: S, payload: V) -> Result<usize, LinkError>
    where
        S: Into<Bytes>,
        V: Into<Bytes>,
    {
        let publish = Publish::new(topic.into(), payload.into(), false);
        self.push(Packet::Publish(publish, None))
    }

    /// Sends a MQTT Publish to the router
    pub fn try_publish<S, V>(&mut self, topic: S, payload: V) -> Result<usize, LinkError>
    where
        S: Into<Bytes>,
        V: Into<Bytes>,
    {
        let publish = Publish::new(topic.into(), payload.into(), false);
        self.try_push(Packet::Publish(publish, None))
    }

    /// Sends a MQTT Subscribe to the eventloop
    pub fn subscribe<S: Into<String>>(&mut self, filter: S) -> Result<usize, LinkError> {
        self.push(subscribe_packet(filter.into()))
    }

    /// Sends a MQTT Subscribe to the eventloop
    pub fn try_subscribe<S: Into<String>>(&mut self, filter: S) -> Result<usize, LinkError> {
        self.try_push(subscribe_packet(filter.into()))
    }

    /// Sends a MQTT Unsubscribe to the eventloop
    pub fn unsubscribe<S: Into<String>>(&mut self, filter: S) -> Result<usize, LinkError> {
        self.push(unsubscribe_packet(filter.into()))
    }

    /// Sends a MQTT Unsubscribe to the eventloop
    pub fn try_unsubscribe<S: Into<String>>(&mut self, filter: S) -> Result<usize, LinkError> {
        self.try_push(unsubscribe_packet(filter.into()))
    }

    /// Request to get device shadow
    pub fn shadow<S: Into<String>>(&mut self, filter: S) -> Result<(), LinkError> {
        let message = Event::Shadow(ShadowRequest {
            filter: filter.into(),
        });

        self.router_tx.try_send((self.connection_id, message))?;
        Ok(())
    }
}

#[derive(Debug)]
pub struct LinkRx {
    disconnect_on_drop: bool,
    connection_id: ConnectionId,
    router_tx: Sender<(ConnectionId, Event)>,
    router_rx: Receiver<()>,
    send_buffer: Arc<Mutex<VecDeque<Notification>>>,
    cache: VecDeque<Notification>,
}

impl Drop for LinkRx {
    fn drop(&mut self) {
        if self.disconnect_on_drop && !self.router_rx.is_disconnected() {
            // Shutdown may already have cancelled this task's runtime. The
            // router runs on its own thread and must see cleanup even if the
            // bounded queue is temporarily full.
            let event = Event::Disconnect(Arc::clone(&self.send_buffer));
            let _ = self.router_tx.send((self.connection_id, event));
        }
    }
}

impl LinkRx {
    pub fn new(
        connection_id: ConnectionId,
        router_tx: Sender<(ConnectionId, Event)>,
        router_rx: Receiver<()>,
        outgoing_data_buffer: Arc<Mutex<VecDeque<Notification>>>,
    ) -> LinkRx {
        LinkRx {
            disconnect_on_drop: false,
            connection_id,
            router_tx,
            router_rx,
            send_buffer: outgoing_data_buffer,
            cache: VecDeque::with_capacity(100),
        }
    }

    pub fn id(&self) -> ConnectionId {
        self.connection_id
    }

    pub fn recv(&mut self) -> Result<Option<Notification>, LinkError> {
        // Read from cache first
        // One router_rx trigger signifies a bunch of notifications. So we
        // should always check cache first
        match self.cache.pop_front() {
            Some(v) => Ok(Some(v)),
            None => {
                // If cache is empty, check for router trigger and get fresh notifications
                self.router_rx.recv()?;
                // Collect 'all' the data in the buffer after a notification.
                // Notification means fresh data which isn't previously collected
                mem::swap(&mut *self.send_buffer.lock(), &mut self.cache);
                Ok(self.cache.pop_front())
            }
        }
    }

    pub fn recv_deadline(&mut self, deadline: Instant) -> Result<Option<Notification>, LinkError> {
        // Read from cache first
        // One router_rx trigger signifies a bunch of notifications. So we
        // should always check cache first
        match self.cache.pop_front() {
            Some(v) => Ok(Some(v)),
            None => {
                // If cache is empty, check for router trigger and get fresh notifications
                self.router_rx.recv_deadline(deadline)?;
                mem::swap(&mut *self.send_buffer.lock(), &mut self.cache);
                Ok(self.cache.pop_front())
            }
        }
    }

    pub async fn next(&mut self) -> Result<Option<Notification>, LinkError> {
        // Read from cache first
        // One router_rx trigger signifies a bunch of notifications. So we
        // should always check cache first
        match self.cache.pop_front() {
            Some(v) => Ok(Some(v)),
            None => {
                // If cache is empty, check for router trigger and get fresh notifications
                self.router_rx.recv_async().await?;
                // Collect 'all' the data in the buffer after a notification.
                // Notification means fresh data which isn't previously collected
                mem::swap(&mut *self.send_buffer.lock(), &mut self.cache);
                Ok(self.cache.pop_front())
            }
        }
    }

    pub(crate) async fn exchange(
        &mut self,
        notifications: &mut VecDeque<Notification>,
    ) -> Result<(), LinkError> {
        self.router_rx.recv_async().await?;
        mem::swap(&mut *self.send_buffer.lock(), notifications);
        Ok(())
    }

    pub fn ready(&self) -> Result<(), LinkError> {
        self.router_tx.send((self.connection_id, Event::Ready))?;
        Ok(())
    }

    pub async fn wake(&self) -> Result<(), LinkError> {
        self.router_tx
            .send_async((self.connection_id, Event::Ready))
            .await?;

        Ok(())
    }
}

#[cfg(test)]
mod test {
    use super::{LinkError, LinkTx};
    use crate::protocol::Packet;
    use flume::bounded;
    use parking_lot::Mutex;
    use std::{collections::VecDeque, sync::Arc, thread};

    #[test]
    fn stale_cleanup_cannot_disconnect_a_reused_slot() {
        use super::LinkBuilder;
        use crate::{
            Router, RouterConfig,
            router::{Event, Notification},
        };
        let router = Router::new(
            0,
            RouterConfig {
                max_connections: 1,
                max_outgoing_packet_count: 16,
                max_segment_count: 1,
                max_segment_size: 1024,
                ..Default::default()
            },
        )
        .spawn();
        let (_, old, _) = LinkBuilder::new("old", router.clone())
            .build_managed()
            .unwrap();
        let slot = old.id();
        let stale = Event::Disconnect(old.send_buffer.clone());
        drop(old);
        let (mut tx, mut rx, _) = LinkBuilder::new("new", router.clone())
            .build_managed()
            .unwrap();
        assert_eq!(rx.id(), slot);
        router.send((slot, stale)).unwrap();
        tx.subscribe("alive").unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        assert!(matches!(
            rx.recv_deadline(deadline).unwrap(),
            Some(Notification::DeviceAck(_))
        ));
    }

    #[test]
    fn rejected_packets_never_reach_the_shared_buffer() {
        let (sender, receiver) = bounded(1);
        let buffer = Arc::new(Mutex::new(VecDeque::new()));
        let mut tx = LinkTx::new(1, sender, buffer.clone());
        tx.try_publish("a", "accepted").unwrap();
        assert!(matches!(
            tx.try_publish("a", "rejected"),
            Err(LinkError::TrySend(_))
        ));
        assert!(tx.try_subscribe("a").is_err());
        assert!(tx.try_unsubscribe("a").is_err());
        drop(receiver);
        assert!(tx.try_publish("a", "closed").is_err());
        let mut pending = buffer.lock();
        assert_eq!(pending.len(), 1);
        let Packet::Publish(publish, _) = pending.pop_front().unwrap() else {
            panic!("expected publish")
        };
        assert_eq!(publish.payload, "accepted");
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_send_leaves_previous_packets_intact() {
        let (sender, receiver) = bounded(1);
        let mut tx = LinkTx::new(1, sender, Arc::default());
        tx.try_publish("a", "accepted").unwrap();
        let ping = || Packet::PingReq(crate::protocol::PingReq);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), tx.send(ping()))
                .await
                .is_err()
        );
        assert_eq!(tx.buffer().len(), 1);
        assert!(matches!(tx.buffer().front(), Some(Packet::Publish(..))));
        receiver.try_recv().unwrap();
        assert_eq!(tx.send(ping()).await.unwrap(), 2);
        drop(receiver);
        assert!(tx.send(ping()).await.is_err());
        assert!(tx.publish("a", "closed").is_err());
        assert_eq!(tx.buffer().len(), 2);
    }

    #[test]
    fn push_sends_all_data_and_notifications_to_router() {
        let (router_tx, router_rx) = bounded(10);
        let mut buffers = Vec::new();
        const CONNECTIONS: usize = 1000;
        const MESSAGES_PER_CONNECTION: usize = 100;

        for i in 0..CONNECTIONS {
            let buffer = Arc::new(Mutex::new(VecDeque::new()));
            let mut link_tx = LinkTx::new(i, router_tx.clone(), buffer.clone());
            buffers.push(buffer);
            thread::spawn(move || {
                for _ in 0..MESSAGES_PER_CONNECTION {
                    link_tx.publish("hello/world", vec![1, 2, 3]).unwrap();
                }
            });
        }

        // Router should receive notifications from all the connections
        for _ in 0..CONNECTIONS * MESSAGES_PER_CONNECTION {
            let _v = router_rx.recv().unwrap();
        }

        // Every connection has expected number of messages
        for item in buffers.iter().take(CONNECTIONS) {
            assert_eq!(item.lock().len(), MESSAGES_PER_CONNECTION);
        }

        // TODO: Write a similar test to benchmark buffer vs channels
    }
}
