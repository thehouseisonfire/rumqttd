//! Broker-owned runtimes. Prepare each worker on its own thread before
//! allowing any of them to accept connections or register router links.
use std::{
    io::{self, Result},
    thread,
};
use tokio::sync::watch;

#[derive(Clone, Copy, PartialEq)]
enum Phase {
    Preparing,
    Running,
    Stopping,
}

enum Status {
    Ready,
    Exited(usize),
}

// Notify the supervisor even when the worker unwinds. Joining that worker
// gives the original error or panic without waiting for a healthy sibling.
struct OnExit(usize, flume::Sender<Status>);

impl Drop for OnExit {
    fn drop(&mut self) {
        let _ = self.1.send(Status::Exited(self.0));
    }
}

pub(super) struct Workers {
    phase: watch::Sender<Phase>,
    status: flume::Sender<Status>,
    events: flume::Receiver<Status>,
    router_stopped: flume::Receiver<()>,
    handles: Vec<thread::JoinHandle<Result<()>>>,
}

impl Workers {
    pub fn new(router_stopped: flume::Receiver<()>) -> Self {
        let (status, events) = flume::unbounded();
        Self {
            router_stopped,
            phase: watch::Sender::new(Phase::Preparing),
            status,
            events,
            handles: Vec::new(),
        }
    }

    pub fn spawn<F>(
        &mut self,
        name: &str,
        prepare: impl FnOnce() -> Result<F> + Send + 'static,
    ) -> Result<()>
    where
        F: Future<Output = Result<()>>,
    {
        let mut phase = self.phase.subscribe();
        let status = self.status.clone();
        let index = self.handles.len();
        let handle = thread::Builder::new()
            .name(name.to_owned())
            .spawn(move || {
                let _exit = OnExit(index, status.clone());
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?
                    .block_on(async move {
                        let task = prepare()?;
                        let _ = status.send(Status::Ready);
                        if phase.changed().await.is_err()
                            || *phase.borrow_and_update() != Phase::Running
                        {
                            return Ok(());
                        }
                        tokio::select! {
                            biased;
                            _ = phase.changed() => Ok(()),
                            result = task => result,
                        }
                    })
            })?;
        self.handles.push(handle);
        Ok(())
    }

    fn next_status(&self) -> Result<Status> {
        flume::Selector::new()
            .recv(&self.router_stopped, |_| {
                Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "router thread stopped",
                ))
            })
            .recv(&self.events, |event| event.map_err(io::Error::other))
            .wait()
    }

    pub fn start(&mut self) -> Result<()> {
        for _ in 0..self.handles.len() {
            if let Status::Exited(index) = self.next_status()? {
                return self.join(index);
            }
        }
        self.phase.send_replace(Phase::Running);
        Ok(())
    }

    pub fn wait(mut self) -> Result<()> {
        let Status::Exited(index) = self.next_status()? else {
            unreachable!("all workers have reported readiness");
        };
        self.join(index)
    }

    fn join(&mut self, index: usize) -> Result<()> {
        let handle = self.handles.swap_remove(index);
        let name = handle.thread().name().unwrap_or("worker").to_owned();
        match handle.join() {
            Ok(Err(error)) => Err(error),
            Ok(Ok(())) => Err(io::Error::other(format!(
                "broker worker {name} exited unexpectedly"
            ))),
            Err(_) => Err(io::Error::other(format!("broker worker {name} panicked"))),
        }
    }
}

impl Drop for Workers {
    fn drop(&mut self) {
        self.phase.send_replace(Phase::Stopping);
        for handle in self.handles.drain(..) {
            let _ = handle.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::blocking::{bounded, retry_port_contention};
    use std::{future::pending, net::TcpListener, sync::mpsc, time::Duration};

    #[test]
    fn failed_preparation_releases_a_bound_exporter_without_registering_a_meter() {
        bounded(|| retry_port_contention(check_failed_preparation));
    }

    fn check_failed_preparation() -> io::Result<()> {
        let socket = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = socket.local_addr().unwrap();
        #[allow(deprecated)]
        let settings = crate::PrometheusSetting {
            port: None,
            listen: Some(addr),
            interval: 1,
        };
        let (_router, stopped) = flume::bounded(0);
        let mut workers = Workers::new(stopped);
        let (router, events) = flume::unbounded();
        let (bound, ready) = mpsc::channel();
        drop(socket);
        workers
            .spawn("Prometheus", move || {
                let task = crate::meters::prepare_prometheus(settings, router)?;
                bound.send(()).unwrap();
                Ok(task)
            })
            .unwrap();
        workers
            .spawn("broken", move || {
                // A bind failure closes the channel before readiness.
                if ready.recv_timeout(Duration::from_secs(3)).is_err() {
                    return Ok(pending());
                }
                Err::<std::future::Pending<Result<()>>, _>(io::Error::other("setup failed"))
            })
            .unwrap();
        let error = workers.start().unwrap_err();
        if error.to_string() != "setup failed" {
            return Err(error);
        }
        drop(workers);
        assert!(matches!(
            events.try_recv(),
            Err(flume::TryRecvError::Disconnected)
        ));
        let _released = TcpListener::bind(addr)?;
        Ok(())
    }

    #[test]
    fn router_exit_stops_idle_workers_without_metrics() {
        bounded(|| {
            let router = crate::Router::new(
                0,
                crate::RouterConfig {
                    max_connections: 1,
                    max_outgoing_packet_count: 16,
                    max_segment_count: 1,
                    max_segment_size: 1024,
                    ..Default::default()
                },
            )
            .try_spawn()
            .unwrap();
            let mut workers = Workers::new(router.stopped);
            workers.spawn("idle", || Ok(pending())).unwrap();
            workers.start().unwrap();
            // End the actual router thread while no worker is sending events.
            drop(router.tx);
            assert_eq!(
                workers.wait().unwrap_err().kind(),
                io::ErrorKind::BrokenPipe
            );
        });
    }

    #[test]
    fn unexpected_success_is_a_worker_failure() {
        bounded(|| {
            let (_running, stopped) = flume::bounded(0);
            let mut workers = Workers::new(stopped);
            workers.spawn("early", || Ok(async { Ok(()) })).unwrap();
            workers.start().unwrap();
            assert!(
                workers
                    .wait()
                    .unwrap_err()
                    .to_string()
                    .contains("early exited unexpectedly")
            );
        });
    }

    #[test]
    fn a_healthy_listener_cannot_mask_a_later_failure_or_panic() {
        for panic in [false, true] {
            retry_port_contention(|| {
                let listener = TcpListener::bind("127.0.0.1:0").unwrap();
                let addr = listener.local_addr().unwrap();
                let (done, result) = mpsc::channel();
                let supervisor = thread::spawn(move || {
                    let (_router, stopped) = flume::bounded(0);
                    let mut workers = Workers::new(stopped);
                    let (started, ready) = tokio::sync::oneshot::channel();
                    workers
                        .spawn("first", move || {
                            Ok(async move {
                                let _listener = listener;
                                started.send(()).unwrap();
                                pending().await
                            })
                        })
                        .unwrap();
                    workers
                        .spawn("second", move || {
                            Ok(async move {
                                ready.await.unwrap();
                                assert!(!panic, "simulated listener panic");
                                Err(io::Error::other("listener failed"))
                            })
                        })
                        .unwrap();
                    workers.start().unwrap();
                    done.send(workers.wait().unwrap_err()).unwrap();
                });
                let error = result.recv_timeout(Duration::from_secs(5)).unwrap();
                let expected = if panic {
                    "second panicked"
                } else {
                    "listener failed"
                };
                assert!(error.to_string().contains(expected), "{error}");
                supervisor.join().unwrap();
                let _released = TcpListener::bind(addr)?;
                Ok(())
            });
        }
    }
}
