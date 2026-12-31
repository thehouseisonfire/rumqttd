//! Connection setup has its own reply path. Ordinary outgoing notifications
//! (including session replay) can then wait behind the link's CONNACK write.
use super::{Event, iobufs::OutgoingBuffer};
use crate::ConnectionId;
use flume::{Sender, TrySendError, r#async::SendFut};
use parking_lot::Mutex;
use std::{
    collections::VecDeque,
    pin::Pin,
    sync::{Arc, OnceLock},
    task::{Context, Poll, Waker},
};
use tokio::{
    sync::{Notify, oneshot},
    time::Instant,
};

#[derive(Debug)]
pub(crate) enum Reply {
    Local(Sender<Accepted>),
    Remote {
        tx: oneshot::Sender<Accepted>,
        deadline: Instant,
    },
}

impl Reply {
    pub fn is_cancelled(&self) -> bool {
        match self {
            Self::Local(tx) => tx.is_disconnected(),
            Self::Remote { tx, deadline } => tx.is_closed() || Instant::now() >= *deadline,
        }
    }

    pub fn send(self, accepted: Accepted) -> bool {
        match self {
            Self::Local(tx) => tx.try_send(accepted).is_ok(),
            Self::Remote { tx, .. } => tx.send(accepted).is_ok(),
        }
    }
}

#[derive(Debug)]
pub(crate) struct Accepted {
    pub id: ConnectionId,
    pub session_present: bool,
    pub cleanup: Arc<Disconnects>,
}

// A read can finish on the link task while the router is replacing it.
// Publish the timestamp before waking the task so the read can observe
// takeover even if the task has not polled its wakeup future again.
#[derive(Debug, Default)]
pub(crate) struct Takeover {
    started_at: OnceLock<Instant>,
    ready: Notify,
}

#[derive(Debug)]
pub(crate) struct TakeoverSender(Arc<Takeover>);

impl Takeover {
    pub fn channel() -> (TakeoverSender, Arc<Self>) {
        let state = Arc::new(Self::default());
        (TakeoverSender(state.clone()), state)
    }

    pub fn has_started(&self) -> bool {
        self.started_at.get().is_some()
    }

    pub async fn wait(&self) -> Option<Instant> {
        if let Some(&at) = self.started_at.get() {
            return Some(at);
        }
        self.ready.notified().await;
        self.started_at.get().copied()
    }
}

impl TakeoverSender {
    pub fn signal(self) {
        self.0.started_at.get_or_init(Instant::now);
    }
}

impl Drop for TakeoverSender {
    fn drop(&mut self) {
        // The single waiter also needs to wake if the router removes the
        // connection during CONNACK without a takeover. In that case wait
        // returns None. notify_one saves a permit if the link isn't waiting.
        self.0.ready.notify_one();
    }
}

type Batch = Vec<(ConnectionId, OutgoingBuffer)>;

#[derive(Debug, Default)]
struct Backlog {
    // One batch per DisconnectBatch marker in channel order. Only the last
    // marker can still be waiting for capacity.
    batches: VecDeque<Batch>,
    waiting: Option<SendFut<'static, (ConnectionId, Event)>>,
}

// A managed link may be dropped during runtime shutdown. Never block on
// channel capacity or rely on another task to finish the send.
#[derive(Debug, Default)]
pub(crate) struct Disconnects(Mutex<Backlog>);

impl Disconnects {
    pub fn submit(
        &self,
        router: &Sender<(ConnectionId, Event)>,
        id: ConnectionId,
        owner: &OutgoingBuffer,
    ) {
        let event = (id, Event::Disconnect(owner.clone()));
        let Err(TrySendError::Full((id, Event::Disconnect(owner)))) = router.try_send(event) else {
            return;
        };

        let mut backlog = self.0.lock();
        let mut cx = Context::from_waker(Waker::noop());
        // flume promotes waiting senders in FIFO order before freeing a
        // slot. While the marker is waiting, no later device data can
        // have entered the channel. Once admitted, seal that batch even
        // if the router hasn't processed its marker yet.
        if let Some(send) = &mut backlog.waiting
            && Pin::new(send).poll(&mut cx).is_pending()
        {
            backlog
                .batches
                .back_mut()
                .expect("waiting batch")
                .push((id, owner));
            return;
        }

        let completed = backlog.waiting.take();
        let mut marker = router.clone().into_send_async((0, Event::DisconnectBatch));
        match Pin::new(&mut marker).poll(&mut cx) {
            Poll::Pending => backlog.waiting = Some(marker),
            Poll::Ready(Ok(())) => {}
            Poll::Ready(Err(_)) => return,
        }
        backlog.batches.push_back(vec![(id, owner)]);
        drop(backlog);
        // Dropping a queued flume send scans other waiting senders.
        drop(completed);
    }

    pub(super) fn take_batch(&self) -> Batch {
        let mut backlog = self.0.lock();
        let batch = backlog.batches.pop_front().expect("one batch per marker");
        if backlog.batches.is_empty() {
            // Release the final sender even if no more links are dropped.
            let completed = backlog.waiting.take();
            drop(backlog);
            drop(completed);
        }
        batch
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn takeover_survives_handoff_from_connack_to_the_remote_loop() {
        use tokio::time::{Duration, advance, timeout};

        let (sender, takeover) = Takeover::channel();
        let mut setup = Box::pin(takeover.wait());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(setup.as_mut().poll(&mut cx).is_pending());

        // The CONNACK write completes in the poll that wakes the waiter.
        let start = Instant::now();
        sender.signal();
        assert!(takeover.has_started());
        drop(setup);
        advance(Duration::from_millis(100)).await;
        assert_eq!(
            timeout(Duration::from_secs(1), takeover.wait())
                .await
                .unwrap(),
            Some(start)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_the_sender_wakes_setup_without_signalling_takeover() {
        let (sender, takeover) = Takeover::channel();
        let mut setup = std::pin::pin!(takeover.wait());
        let mut cx = Context::from_waker(Waker::noop());
        assert!(setup.as_mut().poll(&mut cx).is_pending());
        drop(sender);
        assert!(!takeover.has_started());
        assert_eq!(setup.poll(&mut cx), Poll::Ready(None));
    }

    #[test]
    fn admitted_batch_cannot_absorb_cleanup_after_new_device_data() {
        let (tx, rx) = flume::bounded(2);
        let cleanup = Disconnects::default();
        let owner = OutgoingBuffer::default();
        tx.try_send((0, Event::SendAlerts)).unwrap();
        tx.try_send((0, Event::SendAlerts)).unwrap();
        cleanup.submit(&tx, 1, &owner);
        cleanup.submit(&tx, 2, &owner);

        // Admit the marker but leave it unread, then fill the freed slot.
        for _ in 0..2 {
            assert!(matches!(rx.try_recv(), Ok((_, Event::SendAlerts))));
        }
        tx.try_send((3, Event::DeviceData(Default::default())))
            .unwrap();
        cleanup.submit(&tx, 3, &owner);
        drop(tx);

        assert!(matches!(rx.try_recv(), Ok((_, Event::DisconnectBatch))));
        let first = cleanup.take_batch();
        assert_eq!(first.iter().map(|(id, _)| *id).collect::<Vec<_>>(), [1, 2]);
        assert!(matches!(rx.try_recv(), Ok((3, Event::DeviceData(_)))));
        assert!(matches!(rx.try_recv(), Ok((_, Event::DisconnectBatch))));
        assert!(matches!(cleanup.take_batch().as_slice(), [(3, _)]));
        assert!(rx.is_disconnected());
    }
}
