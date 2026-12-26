use crate::prometheus::{MetricSource, expose};
use crate::state::AppState;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::routing::get;
use axum::{Json, Router};
use nanofaas_protocol::HealthResponse;
use std::sync::Arc;

pub fn management_router(state: AppState) -> Router {
    management_router_with(state, Vec::new())
}

/// `started` are the metrics of components that exist only once the server runs.
pub(crate) fn management_router_with(
    state: AppState,
    started: Vec<Arc<dyn MetricSource>>,
) -> Router {
    let export = &state.config().metrics_export;
    let mut router = Router::new();
    if export.exposes_health() {
        router = router
            .route("/actuator/health", get(readiness))
            .route("/actuator/health/liveness", get(liveness))
            .route("/actuator/health/readiness", get(readiness));
    }
    if export.exposes_prometheus() {
        let known = state.metric_sources().iter().cloned();
        let sources: Arc<[Arc<dyn MetricSource>]> = known.chain(started).collect();
        let metrics = move |State(state): State<AppState>| {
            let sources = Arc::clone(&sources);
            async move {
                let kind = "text/plain; version=0.0.4; charset=utf-8";
                let text = expose(&sources, state.config().metric_selection()).await;
                ([(header::CONTENT_TYPE, kind)], text)
            }
        };
        router = router.route("/actuator/prometheus", get(metrics));
    }
    router.with_state(state)
}

/// Readiness is DOWN after a post-rename catalog commit failure. The process
/// stops admitting mutations and invocations; restart is required.
async fn readiness(State(state): State<AppState>) -> (StatusCode, Json<HealthResponse>) {
    if state.is_ready() {
        (
            StatusCode::OK,
            Json(HealthResponse {
                status: "UP".to_string(),
            }),
        )
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(HealthResponse {
                status: "DOWN".to_string(),
            }),
        )
    }
}

async fn liveness() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "UP".to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;

    /// Each case was observed on the Java server.
    #[tokio::test]
    async fn meters_are_switched_by_micrometer_name() {
        let state = AppState::new(Config {
            experimental_in_memory: true,
            ..Config::default()
        })
        .await
        .unwrap();
        let shown = |settings: &[(&str, bool)]| {
            let enable = settings
                .iter()
                .map(|(meter, on)| ((*meter).to_owned(), *on))
                .collect();
            let selection = crate::prometheus::Selection {
                profile: crate::config::MetricsProfile::Basic,
                enable: &enable,
            };
            let families = state
                .metric_sources()
                .iter()
                .flat_map(|source| source.families());
            let names = families.filter(|family| selection.shows(family));
            names.map(|family| family.name).collect::<Vec<_>>()
        };

        let http = shown(&[("http", false)]);
        assert!(!http.contains(&"http_server_requests_seconds"));
        assert!(http.contains(&"reactor_netty_http_server_connections"));

        let mixed = shown(&[
            ("all", false),
            ("process.cpu", true),
            ("execution_store_size", true),
        ]);
        assert_eq!(
            mixed,
            [
                "process_cpu_usage",
                "process_cpu_time_ns_total",
                "execution_store_size"
            ]
        );

        // An underscore is not a hierarchy separator.
        let prefix = shown(&[("execution", false), ("nanofaas", false)]);
        assert!(prefix.contains(&"execution_store_size"));
        assert!(prefix.contains(&"nanofaas_http_pool_connections"));
        assert!(!prefix.contains(&"nanofaas_offload_total"));

        let timers = shown(&[("function_latency_ms", false), ("function_e2e", false)]);
        assert!(!timers.contains(&"function_latency_ms_seconds"));
        assert!(timers.contains(&"function_e2e_latency_ms_seconds"));

        let total = shown(&[("reactor.netty.http.server.connections.total", false)]);
        assert!(!total.contains(&"reactor_netty_http_server_connections"));
        assert!(total.contains(&"reactor_netty_http_server_connections_active"));
    }
}
