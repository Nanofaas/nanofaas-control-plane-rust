use crate::api::router;
use crate::config::Config;
use crate::management::management_router;
use crate::state::AppState;
use std::future::Future;
use std::io;
use tokio::net::TcpListener;
use tokio::sync::watch;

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
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        shutdown.await;
        let _ = shutdown_tx.send(true);
    });

    let api = axum::serve(api_listener, router(state.clone()))
        .with_graceful_shutdown(wait_for_shutdown(shutdown_rx.clone()));
    let management = axum::serve(management_listener, management_router(state))
        .with_graceful_shutdown(wait_for_shutdown(shutdown_rx));
    tokio::try_join!(api, management)?;
    Ok(())
}

async fn wait_for_shutdown(mut receiver: watch::Receiver<bool>) {
    if *receiver.borrow() {
        return;
    }
    let _ = receiver.changed().await;
}
