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
    #[cfg(feature = "p2p-membership-preview")]
    let p2p = start_membership_preview(state.config()).await?;
    state.start_background();
    let api_permits = Arc::new(Semaphore::new(state.config().max_connections));
    let management_permits = Arc::new(Semaphore::new(MANAGEMENT_MAX_CONNECTIONS));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let api = run_server(
        api_listener,
        router(state.clone()),
        api_permits,
        shutdown_rx.clone(),
    );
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
            state.begin_shutdown();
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
            let catalog = join_catalog(&state).await;
            let ownership = state.join_shutdown().await;
            match (result, catalog, ownership) {
                (Err(error), _, _) => Err(error),
                (Ok(()), Err(error), _) => Err(error),
                (Ok(()), Ok(()), Err(error)) => Err(io::Error::other(error)),
                (Ok(()), Ok(()), Ok(())) => Ok(()),
            }
        },
        _ = shutdown => {
            // Close the pool and stop the retention sweep, then stop accepting
            // and abort connection tasks. The deadline bounds only listener
            // shutdown; physical ownership and accepted catalog writes have
            // their own joins below.
            state.begin_shutdown();
            let _ = shutdown_tx.send(true);
            let _ = tokio::time::timeout(drain, async {
                let _ = tokio::join!(&mut api, &mut management);
            })
            .await;
            // Accepted catalog mutations are owned tasks. Shutdown joins them
            // without a transport-drain deadline: abandoning an acknowledged
            // write would leave disk and memory divergent. Physical ownership
            // is still joined even if the catalog join reports a failure.
            let catalog = join_catalog(&state).await;
            let ownership = state.join_shutdown().await;
            match (catalog, ownership) {
                (Err(error), _) => Err(error),
                (Ok(()), Err(error)) => Err(io::Error::other(error)),
                (Ok(()), Ok(())) => Ok(()),
            }
        }
    };
    #[cfg(feature = "p2p-membership-preview")]
    if let Some(p2p) = p2p {
        return served.and(p2p.close().await);
    }
    served
}

#[cfg(feature = "p2p-membership-preview")]
async fn start_membership_preview(
    config: &Config,
) -> io::Result<Option<crate::p2p_membership_service::MembershipService>> {
    use crate::generation::format_uuid_v4;
    use crate::p2p_membership_service::MembershipService;
    use crate::p2p_membership_sync::Member;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

    const PREVIEW_CAPACITY: usize = 16;
    let settings = &config.p2p_membership;
    if !settings.enabled {
        return Ok(None);
    }
    let host = settings.external_host.as_deref().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "nanofaas.p2p.external-host is required",
        )
    })?;
    let bind_ip = if host.parse::<Ipv6Addr>().is_ok() {
        IpAddr::V6(Ipv6Addr::UNSPECIFIED)
    } else {
        IpAddr::V4(Ipv4Addr::UNSPECIFIED)
    };
    let id = settings
        .node_id
        .clone()
        .unwrap_or_else(|| format_uuid_v4(rand::random()));
    let local = Member {
        alias: Some(id.clone()),
        id,
        address: String::new(),
        namespace: "default".into(),
    };
    MembershipService::start_with_host(
        SocketAddr::new(bind_ip, settings.port),
        local,
        settings.seeds.clone(),
        PREVIEW_CAPACITY,
        Some(host),
    )
    .await
    .map(Some)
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
