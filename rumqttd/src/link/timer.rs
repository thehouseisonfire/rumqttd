use crate::{ConnectionId, MetricSettings, MetricType, router::Event};
use flume::Sender;
use std::{collections::HashMap, io, time::Duration};
use tokio::time::{MissedTickBehavior, interval};

pub async fn start(
    mut config: HashMap<MetricType, MetricSettings>,
    router_tx: Sender<(ConnectionId, Event)>,
) -> io::Result<()> {
    let alerts = config.remove(&MetricType::Alerts);
    let meters = config.remove(&MetricType::Meters);
    tokio::try_join!(
        tick(alerts, &router_tx, || Event::SendAlerts),
        tick(meters, &router_tx, || Event::SendMeters),
    )?;
    Ok(())
}

async fn tick(
    settings: Option<MetricSettings>,
    router_tx: &Sender<(ConnectionId, Event)>,
    event: impl Fn() -> Event,
) -> io::Result<()> {
    let Some(settings) = settings else {
        return Ok(());
    };
    let mut timer = interval(Duration::from_secs(settings.push_interval));
    timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        timer.tick().await;
        router_tx.send_async((0, event())).await.map_err(|_| {
            io::Error::new(io::ErrorKind::BrokenPipe, "metrics timer lost the router")
        })?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn each_timer_can_run_alone() {
        for kind in [MetricType::Alerts, MetricType::Meters] {
            let (tx, rx) = flume::bounded(1);
            let settings = HashMap::from([(kind.clone(), MetricSettings { push_interval: 1 })]);
            let task = tokio::spawn(start(settings, tx));
            let (_, event) = tokio::time::timeout(Duration::from_secs(2), rx.recv_async())
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                (kind, event),
                (MetricType::Alerts, Event::SendAlerts) | (MetricType::Meters, Event::SendMeters)
            ));
            drop(rx);
            let result = tokio::time::timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        }
    }
}
