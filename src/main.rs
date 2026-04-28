use std::sync::Arc;

use anyhow::Result;
use infer_gate::{
    analytics::AnalyticsSink,
    auth::ApiKeySet,
    config::Settings,
    metrics::GatewayMetrics,
    proto::inference_server::InferenceServer,
    rate_limit::{RatePolicy, RedisRateLimiter},
    router::ConsistentRouter,
    service::{GatewayGrpc, GatewayState},
};
use tokio::net::TcpListener;
use tonic::transport::Server;
use tower_http::trace::TraceLayer;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::registry()
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .with(tracing_subscriber::fmt::layer().json())
        .init();

    let settings = Settings::from_env()?;
    let auth = ApiKeySet::new(settings.api_keys.clone());
    let router = ConsistentRouter::new(settings.backends.clone())?;
    let limiter = Arc::new(
        RedisRateLimiter::connect(
            &settings.redis_url,
            RatePolicy {
                capacity: settings.rate_capacity,
                refill_per_sec: settings.rate_refill_per_sec,
            },
        )
        .await?,
    );
    let analytics = AnalyticsSink::new(
        &settings.clickhouse_url,
        &settings.clickhouse_database,
        &settings.clickhouse_events_table,
    );
    let metrics = GatewayMetrics::new()?;
    let state = GatewayState::new(
        auth,
        router,
        limiter,
        analytics,
        metrics,
        settings.upstream_timeout.as_millis() as u64,
    );

    let grpc = GatewayGrpc::new(state.clone());
    let rest = state.rest_router().layer(TraceLayer::new_for_http());
    let rest_addr = settings.rest_addr;
    let grpc_addr = settings.grpc_addr;

    let rest_listener = TcpListener::bind(rest_addr).await?;
    let rest_task = tokio::spawn(async move {
        tracing::info!(addr = %rest_addr, "rest server listening");
        axum::serve(rest_listener, rest).await
    });

    tracing::info!(addr = %grpc_addr, "grpc server listening");
    Server::builder()
        .add_service(InferenceServer::new(grpc))
        .serve_with_shutdown(grpc_addr, shutdown_signal())
        .await?;

    rest_task.abort();
    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}
