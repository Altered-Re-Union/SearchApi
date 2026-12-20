use tokio::net::TcpListener;
use uniques_http_api::{app, load_env, load_settings, SearchRuntime};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    load_env();
    let settings = load_settings()?;
    let port = settings.server.port;
    let runtime = SearchRuntime::start(settings)?;

    let router = app(runtime.server_state());
    let addr = format!("0.0.0.0:{port}");
    let listener = TcpListener::bind(&addr).await?;
    tracing::info!("Server started successfully at {addr}");
    let serve_res = axum::serve(listener, router).await;
    runtime.shutdown();
    serve_res?;
    Ok(())
}
