use crate::api::router;
use crate::config::Config;
use crate::http_server::{Listener, tag_route};
#[cfg(not(feature = "p2p-membership-preview"))]
use crate::management::management_router;
use crate::state::AppState;
use axum::Router;
use hyper::Request;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;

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

#[cfg(offload_one_shot)]
async fn start_offload_and_membership(
    state: &AppState,
) -> io::Result<(
    Option<crate::p2p_membership_runtime::MembershipRuntime>,
    Option<crate::offload_runtime::OffloadRuntime>,
)> {
    use crate::offload_runtime::OffloadStartup;
    use crate::p2p_membership_runtime::MembershipRuntime;

    let settings = &state.config().offload_one_shot;
    if !settings.enabled {
        return Ok((MembershipRuntime::start(state).await?, None));
    }
    let startup = OffloadStartup::new();
    let membership = MembershipRuntime::start_with_routes(state, |selected| {
        startup.routes(selected, settings.peer_timeout)
    })
    .await?
    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "one-shot requires membership"))?;
    match startup.start(state, &membership) {
        Ok(runtime) => Ok((Some(membership), Some(runtime))),
        Err(error) => {
            let _ = membership.close().await;
            Err(error)
        }
    }
}

#[cfg(all(test, offload_one_shot))]
#[path = "../../../../modules/offload/tests/support/offload_startup.rs"]
mod offload_startup_tests;

/// `api::router` tags its own routes; routers merged beside it need this.
fn tagged(router: Router) -> Router {
    router.layer(axum::middleware::from_fn(tag_route))
}

pub async fn serve_with_shutdown(
    state: AppState,
    api_listener: TcpListener,
    management_listener: TcpListener,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    #[cfg(all(feature = "p2p-membership-preview", not(offload_one_shot)))]
    let p2p = crate::p2p_membership_runtime::MembershipRuntime::start(&state).await?;
    #[cfg(offload_one_shot)]
    let (p2p, mut offload) = start_offload_and_membership(&state).await?;
    #[cfg(offload_one_shot)]
    let preserve_catalog = offload.is_some();
    #[cfg(not(offload_one_shot))]
    let preserve_catalog = false;
    crate::process::mark_application_started();
    state.start_background();
    let api_permits = Arc::new(Semaphore::new(state.config().max_connections));
    let management_permits = Arc::new(Semaphore::new(MANAGEMENT_MAX_CONNECTIONS));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let application = router(state.clone());
    #[cfg(feature = "p2p-membership-preview")]
    let application = match p2p.as_ref().and_then(|runtime| runtime.admin_routes()) {
        Some(admin) => application.merge(tagged(admin)),
        #[cfg(feature = "p2p-discovery")]
        None => application.merge(tagged(
            crate::p2p_membership_runtime::disabled_admin_routes(),
        )),
        #[cfg(not(feature = "p2p-discovery"))]
        None => application,
    };
    #[cfg(offload_one_shot)]
    let application = match &offload {
        Some(runtime) => application.merge(tagged(runtime.admin_routes())),
        None => application,
    };
    let application =
        application.method_not_allowed_fallback(crate::api::router_method_not_allowed);
    let api_metrics = Listener::api(
        Arc::clone(state.http_metrics()),
        api_listener.local_addr().ok(),
    );
    let api = run_server(
        api_listener,
        application,
        api_permits,
        api_metrics,
        shutdown_rx.clone(),
    );
    #[cfg(not(feature = "p2p-membership-preview"))]
    let management_app = management_router(state.clone());
    #[cfg(feature = "p2p-membership-preview")]
    let management_app = {
        let peer_metrics = p2p.as_ref().map(|runtime| runtime.metrics_reader());
        #[cfg(offload_one_shot)]
        let one_shot_metrics = offload.as_ref().map(|runtime| runtime.metrics_reader());
        crate::management::management_router_with_metrics(state.clone(), move || {
            let peers = peer_metrics.clone();
            #[cfg(offload_one_shot)]
            let one_shot = one_shot_metrics.clone();
            async move {
                let mut output = String::new();
                if let Some(peers) = peers {
                    crate::p2p_membership_runtime::render_peer_metrics(&mut output, &peers).await;
                }
                #[cfg(offload_one_shot)]
                if let Some(one_shot) = one_shot {
                    crate::offload_runtime::render_one_shot_metrics(
                        &mut output,
                        one_shot.snapshot(),
                    );
                }
                output
            }
        })
    };
    let management = run_server(
        management_listener,
        tagged(management_app),
        management_permits,
        Listener::management(Arc::clone(state.http_metrics())),
        shutdown_rx,
    );
    crate::process::mark_application_ready();
    tokio::pin!(api);
    tokio::pin!(management);

    let drain = Duration::from_millis(state.config().shutdown_drain_ms);
    let completed = tokio::select! {
        result = &mut api => Some((result, &mut management)),
        result = &mut management => Some((result, &mut api)),
        _ = shutdown => None,
    };
    state.begin_shutdown_with_catalog(!preserve_catalog);
    let _ = shutdown_tx.send(true);
    let listener_result = match completed {
        Some((result, remaining)) => {
            // Stop the other listener before awaiting physical ownership.
            let _ = remaining.await;
            result
        }
        None => {
            // The deadline applies only to the listeners on a shutdown signal.
            let _ = tokio::time::timeout(drain, async {
                let _ = tokio::join!(&mut api, &mut management);
            })
            .await;
            Ok(())
        }
    };
    #[cfg(offload_one_shot)]
    let offload_result = finish_offload(&state, offload.take()).await;
    #[cfg(not(offload_one_shot))]
    let offload_result = Ok(());
    // Accepted catalog mutations and physical ownership retain their own joins.
    let catalog = state
        .join_catalog_mutations()
        .await
        .map_err(io::Error::other);
    let ownership = state.join_shutdown().await.map_err(io::Error::other);
    let served = listener_result
        .and(offload_result)
        .and(catalog)
        .and(ownership);
    #[cfg(feature = "p2p-membership-preview")]
    if let Some(p2p) = p2p {
        return served.and(p2p.close().await);
    }
    served
}

#[cfg(offload_one_shot)]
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
    metrics: Listener,
    mut shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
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
                let (router, metrics) = (router.clone(), metrics.clone());
                connections.spawn(async move {
                    let _open = metrics.open();
                    let hyper_service = service_fn(move |request: Request<Incoming>| {
                        let served = metrics.clone().serve(router.clone(), request);
                        async move { Ok::<_, Infallible>(served.await) }
                    });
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
