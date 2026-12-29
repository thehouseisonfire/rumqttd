use crate::router::{Event, Print};
use crate::{ConnectionId, ConsoleSettings};
use axum::extract::{Path, State};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, http::StatusCode};
use axum::{Router, routing::get};
use flume::Sender;
use std::sync::Arc;
use tokio::net::TcpListener;
use tracing::info;

#[derive(Debug)]
pub struct ConsoleLink {
    config: ConsoleSettings,
    router_tx: Sender<(ConnectionId, Event)>,
}

impl ConsoleLink {
    pub fn new(config: ConsoleSettings, router_tx: Sender<(ConnectionId, Event)>) -> Self {
        Self { config, router_tx }
    }

    // Status requests are router-wide and require no MQTT connection.
    async fn request(&self, status: Print) -> (StatusCode, &'static str) {
        match self
            .router_tx
            .send_async((0, Event::PrintStatus(status)))
            .await
        {
            Ok(()) => (StatusCode::OK, "OK"),
            Err(_) => (StatusCode::NOT_FOUND, ""),
        }
    }
}

pub fn prepare(
    console: Arc<ConsoleLink>,
    listener: TcpListener,
) -> impl Future<Output = std::io::Result<()>> {
    let app = Router::new()
        .route("/", get(root))
        .route("/config", get(config))
        .route("/router", get(router))
        .route("/device/:device_id", get(device_with_id))
        .route("/subscriptions", get(subscriptions))
        .route("/subscriptions/:filter", get(subscriptions_with_filter))
        .route("/waiters/:filter", get(waiters_with_filter))
        .route("/readyqueue", get(readyqueue))
        .route("/logs", post(logs))
        .with_state(console);

    async move { axum::serve(listener, app).await }
}

async fn root(State(console): State<Arc<ConsoleLink>>) -> impl IntoResponse {
    Json(console.config.clone())
}

async fn config(State(console): State<Arc<ConsoleLink>>) -> impl IntoResponse {
    console.request(Print::Config).await
}

async fn router(State(console): State<Arc<ConsoleLink>>) -> impl IntoResponse {
    console.request(Print::Router).await
}

async fn device_with_id(
    Path(device_id): Path<String>,
    State(console): State<Arc<ConsoleLink>>,
) -> impl IntoResponse {
    console.request(Print::Connection(device_id)).await
}

async fn subscriptions(State(console): State<Arc<ConsoleLink>>) -> impl IntoResponse {
    console.request(Print::Subscriptions).await
}

async fn subscriptions_with_filter(
    Path(filter): Path<String>,
    State(console): State<Arc<ConsoleLink>>,
) -> impl IntoResponse {
    let filter = filter.replace('.', "/");
    console.request(Print::Subscription(filter)).await
}

async fn waiters_with_filter(
    Path(filter): Path<String>,
    State(console): State<Arc<ConsoleLink>>,
) -> impl IntoResponse {
    let filter = filter.replace('.', "/");
    console.request(Print::Waiters(filter)).await
}

async fn readyqueue(State(console): State<Arc<ConsoleLink>>) -> impl IntoResponse {
    console.request(Print::ReadyQueue).await
}

async fn logs(State(console): State<Arc<ConsoleLink>>, data: String) -> impl IntoResponse {
    info!("Reloading tracing filter");
    if let Some(handle) = &console.config.filter_handle {
        if handle.reload(&data).is_err() {
            return Response::builder().status(404).body("".to_owned()).unwrap();
        }
        return Response::new(data);
    }
    Response::builder().status(404).body("".to_owned()).unwrap()
}
