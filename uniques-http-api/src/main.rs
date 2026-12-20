use std::sync::Arc;

use tokio::net::TcpListener;
use uniques_http_api::{
    app, build_reload_source, load_env, load_initial_snapshot, load_settings,
    reload_nonunique_once, spawn_formats_hot_reload, spawn_hot_reload, spawn_nonunique_hot_reload,
    AppState, NonUniqueOverlaySource, ServerState,
};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    load_env();
    let settings = Arc::new(load_settings()?);

    let reload_source = build_reload_source(&settings)?;
    let snapshot = load_initial_snapshot(&settings, reload_source.as_ref())?;
    let app_state = AppState::new(snapshot);
    let nonunique_source = NonUniqueOverlaySource::from_settings(&settings)?;
    let server = ServerState {
        app: Arc::new(app_state),
        settings: Arc::clone(&settings),
        nonunique_source: nonunique_source.clone(),
        reload_source: reload_source.clone(),
    };

    if let Some(ref nu_source) = nonunique_source {
        if let Err(err) = reload_nonunique_once(&server.app, &server.settings, nu_source).await {
            tracing::warn!("nonunique startup overlay skipped: {err:#}");
        }
        if let Some(interval_secs) = settings.nonunique_reload_interval_secs() {
            spawn_nonunique_hot_reload(
                Arc::clone(&server.app),
                Arc::clone(&server.settings),
                nu_source.clone(),
                interval_secs,
            );
        }
    }

    if settings.index.reload.enabled
        && let Some(source) = reload_source {
            spawn_hot_reload(
                Arc::clone(&server.app),
                Arc::clone(&settings),
                source,
                nonunique_source.clone(),
                settings.index.reload.interval_secs()?,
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

    let router = app(server);
    let addr = format!("0.0.0.0:{}", settings.server.port);
    let listener = TcpListener::bind(&addr).await?;
    tracing::info!("Server started successfully at {addr}");
    axum::serve(listener, router).await?;
    Ok(())
}
