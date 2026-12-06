use crate::api::router;
use crate::config::Config;
use crate::management::management_router;
use crate::state::AppState;
use axum::Router;
use axum::body::Body;
use axum::extract::Request as AxumRequest;
use hyper::body::Incoming;
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use tower::ServiceExt;

/// Probe connections have their own small, finite pool so API saturation cannot
/// consume readiness/liveness capacity. Excess sockets are still closed, never
/// queued; the process serves at most `Config::max_connections + 8` connections.
const MANAGEMENT_MAX_CONNECTIONS: usize = 8;

/// Binds both listeners before either one serves. If the second bind fails the
/// first listener is dropped and no port is served.
pub async fn bind_listeners(config: &Config) -> io::Result<(TcpListener, TcpListener)> {
    let api = std::net::TcpListener::bind(config.api_listen)?;
    let management = std::net::TcpListener::bind(config.management_listen)?;
    api.set_nonblocking(true)?;
    management.set_nonblocking(true)?;
    Ok((
        TcpListener::from_std(api)?,
        TcpListener::from_std(management)?,
    ))
}

pub async fn serve_with_shutdown(
    state: AppState,
    api_listener: TcpListener,
    management_listener: TcpListener,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    #[cfg(all(
        feature = "p2p-membership-preview",
        not(feature = "offload-runtime-preview")
    ))]
    let p2p = crate::p2p_membership_runtime::MembershipRuntime::start(&state).await?;
    #[cfg(feature = "offload-runtime-preview")]
    let (p2p, mut offload) =
        crate::offload_runtime::OffloadRuntime::start_with_membership(&state).await?;
    #[cfg(feature = "offload-runtime-preview")]
    let preserve_catalog = offload.is_some();
    #[cfg(not(feature = "offload-runtime-preview"))]
    let preserve_catalog = false;
    state.start_background();
    let api_permits = Arc::new(Semaphore::new(state.config().max_connections));
    let management_permits = Arc::new(Semaphore::new(MANAGEMENT_MAX_CONNECTIONS));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let application = router(state.clone());
    #[cfg(feature = "p2p-membership-preview")]
    let application = match p2p.as_ref().and_then(|runtime| runtime.admin_routes()) {
        Some(admin) => application.merge(admin),
        None => application,
    };
    #[cfg(feature = "offload-runtime-preview")]
    let application = match &offload {
        Some(runtime) => application.merge(runtime.admin_routes()),
        None => application,
    };
    let api = run_server(api_listener, application, api_permits, shutdown_rx.clone());
    let management = run_server(
        management_listener,
        management_router(state.clone()),
        management_permits,
        shutdown_rx,
    );
    tokio::pin!(api);
    tokio::pin!(management);

    let drain = Duration::from_millis(state.config().shutdown_drain_ms);
    let served = tokio::select! {
        outcome = async {
            let mut api_done = false;
            let mut management_done = false;
            let result = tokio::select! {
                result = &mut api => {
                    api_done = true;
                    result
                }
                result = &mut management => {
                    management_done = true;
                    result
                }
            };
            (result, api_done, management_done)
        } => {
            let (result, api_done, management_done) = outcome;
            state.begin_shutdown_with_catalog(!preserve_catalog);
            // The other listener may still be serving admitted requests. Stop
            // it before awaiting physical ownership so no new execution can
            // hold the drain open. A listener that already returned is never
            // polled again.
            let _ = shutdown_tx.send(true);
            if !api_done {
                let _ = (&mut api).await;
            }
            if !management_done {
                let _ = (&mut management).await;
            }
            #[cfg(feature = "offload-runtime-preview")]
            let offload_result = finish_offload(&state, offload.take()).await;
            #[cfg(not(feature = "offload-runtime-preview"))]
            let offload_result = Ok(());
            let catalog = join_catalog(&state).await;
            let ownership = state.join_shutdown().await.map_err(io::Error::other);
            result.and(offload_result).and(catalog).and(ownership)
        },
        _ = shutdown => {
            // Close the pool and stop the retention sweep, then stop accepting
            // and abort connection tasks. The deadline bounds only listener
            // shutdown; physical ownership and accepted catalog writes have
            // their own joins below.
            state.begin_shutdown_with_catalog(!preserve_catalog);
            let _ = shutdown_tx.send(true);
            let _ = tokio::time::timeout(drain, async {
                let _ = tokio::join!(&mut api, &mut management);
            })
            .await;
            // Accepted catalog mutations are owned tasks. Shutdown joins them
            // without a transport-drain deadline: abandoning an acknowledged
            // write would leave disk and memory divergent. Physical ownership
            // is still joined even if the catalog join reports a failure.
            #[cfg(feature = "offload-runtime-preview")]
            let offload_result = finish_offload(&state, offload.take()).await;
            #[cfg(not(feature = "offload-runtime-preview"))]
            let offload_result = Ok(());
            let catalog = join_catalog(&state).await;
            let ownership = state.join_shutdown().await.map_err(io::Error::other);
            offload_result.and(catalog).and(ownership)
        }
    };
    #[cfg(feature = "p2p-membership-preview")]
    if let Some(p2p) = p2p {
        return served.and(p2p.close().await);
    }
    served
}

#[cfg(feature = "offload-runtime-preview")]
async fn finish_offload(
    state: &AppState,
    offload: Option<crate::offload_runtime::OffloadRuntime>,
) -> io::Result<()> {
    let Some(runtime) = offload else {
        return Ok(());
    };
    // A one-shot catalog mutation may release its generation only after
    // all physically owned invocation attempts have dropped their leases.
    let invocations = state
        .join_invocation_owners()
        .await
        .map_err(io::Error::other);
    let released = runtime.close().await;
    state.close_catalog();
    invocations.and(released)
}

async fn join_catalog(state: &AppState) -> io::Result<()> {
    state
        .join_catalog_mutations()
        .await
        .map_err(io::Error::other)
}

async fn wait_for_shutdown(receiver: &mut watch::Receiver<bool>) {
    if *receiver.borrow() {
        return;
    }
    let _ = receiver.changed().await;
}

/// Accepts connections with an explicit open-connection ceiling. When the
/// ceiling is reached the accepted socket is closed immediately rather than
/// parked behind an unbounded semaphore wait. Every connection task is tracked
/// so shutdown can abort it and close the socket before returning.
async fn run_server(
    listener: TcpListener,
    router: Router,
    permits: Arc<Semaphore>,
    mut shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    let service = router.map_request(|request: AxumRequest<Incoming>| request.map(Body::new));
    let mut connections: JoinSet<()> = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => break,
            // JoinSet retains completed entries until joined. Reap them before
            // accepting more sockets, even while the listener stays busy.
            _ = connections.join_next(), if !connections.is_empty() => {},
            accepted = listener.accept() => {
                let (stream, _address) = accepted?;
                let Ok(permit) = permits.clone().try_acquire_owned() else {
                    drop(stream);
                    continue;
                };
                let hyper_service = TowerToHyperService::new(service.clone());
                connections.spawn(async move {
                    let io = TokioIo::new(stream);
                    let builder = hyper::server::conn::http1::Builder::new();
                    let _ = builder.serve_connection(io, hyper_service).await;
                    drop(permit);
                });
            }
        }
    }
    drop(listener);
    connections.abort_all();
    while connections.join_next().await.is_some() {}
    Ok(())
}
