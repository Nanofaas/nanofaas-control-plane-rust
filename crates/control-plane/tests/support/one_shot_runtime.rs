//! Loopback one-shot runtime. The first HTTP response and the physical
//! release receipt have independent gates so a real callback can precede both.

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{Notify, oneshot};
use tokio::task::JoinHandle;

#[derive(Default)]
struct RuntimeState {
    first_response: Notify,
    release_enabled: AtomicBool,
    invokes: Mutex<Vec<String>>,
    paths: Mutex<Vec<String>>,
}

pub(crate) struct OneShotRuntime {
    pub(crate) addr: SocketAddr,
    state: Arc<RuntimeState>,
    shutdown: Option<oneshot::Sender<()>>,
    handle: Option<JoinHandle<()>>,
}

impl OneShotRuntime {
    pub async fn start_at(addr: SocketAddr) -> Self {
        let state = Arc::new(RuntimeState::default());
        let router = Router::new()
            .route("/health", get(health))
            .route("/runtime/status", get(runtime_status))
            .route("/runtime/executions/{execution}", get(execution))
            .route("/invoke", post(invoke))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .expect("bind one-shot runtime fixture");
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, router)
                .with_graceful_shutdown(async {
                    let _ = shutdown_rx.await;
                })
                .await;
        });
        Self {
            addr,
            state,
            shutdown: Some(shutdown_tx),
            handle: Some(handle),
        }
    }

    pub fn allow_release(&self) {
        self.state.release_enabled.store(true, Ordering::SeqCst);
    }

    pub fn allow_response(&self) {
        self.state.first_response.notify_one();
    }

    pub fn first_execution(&self) -> Option<String> {
        self.state
            .invokes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .first()
            .cloned()
    }

    pub fn invoke_count(&self) -> usize {
        self.state
            .invokes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    pub fn paths(&self) -> Vec<String> {
        self.state
            .paths
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.await;
        }
    }
}

impl Drop for OneShotRuntime {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

async fn health(State(state): State<Arc<RuntimeState>>) -> StatusCode {
    state
        .paths
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push("/health".to_owned());
    StatusCode::OK
}

async fn runtime_status() -> Json<Value> {
    Json(json!({
        "schemaVersion": 1,
        "maxConcurrentHandlers": 1,
        "activeHandlers": 0,
        "physicalReleaseProof": true,
        "incarnation": "one-shot-process"
    }))
}

async fn execution(
    State(state): State<Arc<RuntimeState>>,
    Path(execution): Path<String>,
) -> Response {
    state
        .paths
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(format!("/runtime/executions/{execution}"));
    let released = state.release_enabled.load(Ordering::SeqCst);
    let body = if released {
        json!({
            "state": "RELEASED",
            "incarnation": "one-shot-process",
            "executionId": execution,
            "dispatchAttempt": 1,
            "handlerStarted": true,
            "occupancySeconds": 0.125
        })
    } else {
        json!({
            "state": "ACTIVE",
            "incarnation": "one-shot-process",
            "executionId": execution,
            "dispatchAttempt": 1,
            "handlerStarted": true
        })
    };
    Json(body).into_response()
}

async fn invoke(State(state): State<Arc<RuntimeState>>, headers: HeaderMap) -> Response {
    let execution = headers
        .get("x-execution-id")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    state
        .paths
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push("/invoke".to_owned());
    let first = {
        let mut invokes = state
            .invokes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        invokes.push(execution);
        invokes.len() == 1
    };
    if first {
        state.first_response.notified().await;
    }
    (StatusCode::OK, Json(json!({"ok": true}))).into_response()
}
