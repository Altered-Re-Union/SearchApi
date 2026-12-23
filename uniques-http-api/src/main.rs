use std::future::Future;
use std::sync::Arc;

use anyhow::Context;
use tokio::net::TcpListener;
use uniques_http_api::{
    app, load_app_state, load_app_state_from_http, load_app_state_from_object_store, load_env,
    load_settings, refresh_overlay, spawn_formats_hot_reload, spawn_hot_reload, AnyIndexSource,
    DiskIndexSource, HttpIndexClient, HttpIndexSource, IndexSourceKind, ObjectStoreIndexClient,
    OverlaySource, RemoteIndexSource, ServerState, Settings,
};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Env files first, so that a RUST_LOG set in .env.local applies.
    load_env();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();
    let settings = Arc::new(load_settings()?);
    let addr = format!("0.0.0.0:{}", settings.server.port);
    let mut stop = Box::pin(stop_signal()?);

    // The port opens once the index is loaded: an open port means that the server can answer.
    let server = tokio::select! {
        server = start(settings) => server?,
        () = &mut stop => exit(),
    };
    let listener = TcpListener::bind(&addr).await?;
    tracing::info!("Server started successfully at {addr}");
    axum::serve(listener, app(server))
        .with_graceful_shutdown(stop)
        .await?;
    exit()
}

/// Resolves on SIGTERM or Ctrl-C. Without a handler, the server ignores SIGTERM when it is the
/// first process of a container, which is then killed after the grace period.
#[cfg(unix)]
fn stop_signal() -> std::io::Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    Ok(async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
    })
}

#[cfg(not(unix))]
fn stop_signal() -> std::io::Result<impl Future<Output = ()>> {
    Ok(async {
        let _ = tokio::signal::ctrl_c().await;
    })
}

/// Exit without waiting for an index load: it runs on a blocking thread that nothing can cancel.
fn exit() -> ! {
    tracing::info!("Server stopped");
    std::process::exit(0)
}

/// Load the index and start the hot-reload tasks.
async fn start(settings: Arc<Settings>) -> anyhow::Result<ServerState> {
    let to_load = Arc::clone(&settings);
    let (app_state, source) =
        tokio::task::spawn_blocking(move || load_app_state_and_source(&to_load)).await??;
    let server = ServerState::new(Arc::new(app_state), Arc::clone(&settings));

    let overlay = OverlaySource::from_settings(&settings);
    if let Some(overlay) = &overlay {
        // The full index alone is good enough to start: the next check applies the overlay.
        if let Err(e) = refresh_overlay(&server.app, &settings, overlay).await {
            tracing::warn!("starting without the published overlay: {e:#}");
        }
    }
    let reload = &settings.index.reload;
    if reload.enabled || !reload.api_key.trim().is_empty() {
        spawn_hot_reload(
            Arc::clone(&server.app),
            Arc::clone(&settings),
            source,
            overlay,
            Arc::clone(&server.reload),
        );
    }

    if let Some(interval_secs) = settings
        .formats
        .as_ref()
        .and_then(|f| f.reload_interval_secs())
    {
        spawn_formats_hot_reload(
            Arc::clone(&server.app),
            Arc::clone(&settings),
            interval_secs,
        );
    }

    Ok(server)
}

fn load_app_state_and_source(
    settings: &Settings,
) -> anyhow::Result<(uniques_http_api::AppState, AnyIndexSource)> {
    Ok(match settings.index.source {
        IndexSourceKind::Disk | IndexSourceKind::Archive => (
            load_app_state(settings)?,
            AnyIndexSource::Disk(DiskIndexSource::new(settings.index_path()?)),
        ),
        IndexSourceKind::ObjectStore => {
            let url = settings.object_store_url()?;
            let client = ObjectStoreIndexClient::new(url)
                .with_context(|| format!("connect to object store at {url}"))?;
            (
                load_app_state_from_object_store(&client, settings)?,
                AnyIndexSource::Remote(RemoteIndexSource::new(client)),
            )
        }
        IndexSourceKind::Http => {
            let url = settings.http_index_url()?;
            let client = HttpIndexClient::new(url, settings.index.http.cache_dir());
            (
                load_app_state_from_http(&client, settings)?,
                AnyIndexSource::Http(HttpIndexSource::new(client)),
            )
        }
    })
}
