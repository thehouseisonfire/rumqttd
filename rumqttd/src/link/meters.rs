use crate::router::{Event, Meter};
use crate::{ConnectionId, PrometheusSetting};
use flume::{Receiver, RecvError, RecvTimeoutError, SendError, Sender, TryRecvError, TrySendError};
use metrics::{gauge, with_local_recorder};
use metrics_exporter_prometheus::PrometheusBuilder;
use std::{
    io,
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

#[derive(Debug, thiserror::Error)]
pub enum LinkError {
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
    #[error("Channel try_recv error")]
    TryRecv(#[from] TryRecvError),
}

pub struct MetersLink {
    router_rx: Receiver<Vec<Meter>>,
}

impl MetersLink {
    pub fn new(router_tx: Sender<(ConnectionId, Event)>) -> Result<MetersLink, LinkError> {
        let (tx, rx) = flume::bounded(100);

        router_tx.send((0, Event::NewMeter(tx)))?;
        let link = MetersLink { router_rx: rx };
        Ok(link)
    }

    pub async fn init(router_tx: Sender<(ConnectionId, Event)>) -> Result<MetersLink, LinkError> {
        let (tx, rx) = flume::bounded(100);

        router_tx.send_async((0, Event::NewMeter(tx))).await?;
        let link = MetersLink { router_rx: rx };
        Ok(link)
    }

    pub fn recv(&self) -> Result<Vec<Meter>, LinkError> {
        let o = self.router_rx.try_recv()?;
        Ok(o)
    }

    pub async fn next(&self) -> Result<Vec<Meter>, LinkError> {
        let o = self.router_rx.recv_async().await?;
        Ok(o)
    }
}

/// Build and bind inside the worker runtime. Registration with the router
/// waits until the supervisor has prepared every listener.
pub(crate) fn prepare_prometheus(
    settings: PrometheusSetting,
    router_tx: Sender<(ConnectionId, Event)>,
) -> io::Result<impl Future<Output = io::Result<()>>> {
    let interval = Duration::from_secs(settings.interval);
    // The legacy port setting takes precedence over listen.
    #[allow(deprecated)]
    let addr = settings
        .port
        .map(|port| SocketAddr::from((Ipv4Addr::LOCALHOST, port)))
        .or(settings.listen)
        .unwrap_or_else(|| SocketAddr::from((Ipv4Addr::LOCALHOST, 9042)));
    let (recorder, exporter) = PrometheusBuilder::new()
        .with_http_listener(addr)
        .build()
        .map_err(|e| io::Error::other(format!("cannot start Prometheus at {addr}: {e}")))?;

    // The gauge handles retain their own recorder's storage. Never install a
    // process-wide recorder or hold a thread-local override across an await.
    let (publishes, connections, failed) = with_local_recorder(&recorder, || {
        (
            gauge!("metrics.router.total_publishes"),
            gauge!("metrics.router.total_connections"),
            gauge!("metrics.router.failed_publishes"),
        )
    });

    Ok(async move {
        let link = MetersLink::init(router_tx)
            .await
            .map_err(io::Error::other)?;
        let update = async {
            loop {
                for meter in link.next().await.map_err(io::Error::other)? {
                    if let Meter::Router(_, r) = meter {
                        connections.set(r.total_connections as f64);
                        publishes.set(r.total_publishes as f64);
                        failed.set(r.failed_publishes as f64);
                    }
                }
                tokio::time::sleep(interval).await;
            }
        };
        tokio::select! {
            result = exporter => result.map_err(io::Error::other),
            result = update => result,
        }
    })
}
