use std::{sync::Arc, time::Instant};

use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{
    async_trait,
    metadata::MetadataValue,
    transport::{Channel, Endpoint},
    Request, Status, Streaming,
};
use uuid::Uuid;

use crate::{
    analytics::{redact_key, AnalyticsSink, RequestEvent},
    auth::ApiKeySet,
    metrics::GatewayMetrics,
    proto::{
        inference_client::InferenceClient,
        inference_server::Inference,
        GenerateChunk, GenerateRequest, GenerateResponse,
    },
    rate_limit::RedisRateLimiter,
    router::ConsistentRouter,
};

#[derive(Clone)]
pub struct GatewayState {
    auth: ApiKeySet,
    router: ConsistentRouter,
    limiter: Arc<RedisRateLimiter>,
    analytics: AnalyticsSink,
    metrics: GatewayMetrics,
    upstream_timeout_ms: u64,
}

impl GatewayState {
    pub fn new(
        auth: ApiKeySet,
        router: ConsistentRouter,
        limiter: Arc<RedisRateLimiter>,
        analytics: AnalyticsSink,
        metrics: GatewayMetrics,
        upstream_timeout_ms: u64,
    ) -> Self {
        Self {
            auth,
            router,
            limiter,
            analytics,
            metrics,
            upstream_timeout_ms,
        }
    }

    pub fn rest_router(self) -> Router {
        Router::new()
            .route("/healthz", get(healthz))
            .route("/metrics", get(metrics))
            .route("/v1/infer", post(rest_generate))
            .with_state(Arc::new(self))
    }

    pub fn metrics(&self) -> GatewayMetrics {
        self.metrics.clone()
    }
}

#[derive(Clone)]
pub struct GatewayGrpc {
    state: Arc<GatewayState>,
}

impl GatewayGrpc {
    pub fn new(state: GatewayState) -> Self {
        Self {
            state: Arc::new(state),
        }
    }

    pub fn state(&self) -> Arc<GatewayState> {
        self.state.clone()
    }
}

#[async_trait]
impl Inference for GatewayGrpc {
    async fn generate(
        &self,
        request: Request<GenerateRequest>,
    ) -> Result<tonic::Response<GenerateResponse>, Status> {
        let api_key = self.state.auth.validate_metadata(request.metadata())?;
        let mut req = request.into_inner();
        ensure_request_id(&mut req);
        let response = forward_unary(self.state.clone(), api_key, req, "grpc_generate").await?;
        Ok(tonic::Response::new(response))
    }

    type GenerateStreamStream = ReceiverStream<Result<GenerateChunk, Status>>;

    async fn generate_stream(
        &self,
        request: Request<GenerateRequest>,
    ) -> Result<tonic::Response<Self::GenerateStreamStream>, Status> {
        let api_key = self.state.auth.validate_metadata(request.metadata())?;
        let mut req = request.into_inner();
        ensure_request_id(&mut req);
        let stream = forward_stream(self.state.clone(), api_key, req, "grpc_stream").await?;
        Ok(tonic::Response::new(stream))
    }

    type GenerateBidiStream = ReceiverStream<Result<GenerateChunk, Status>>;

    async fn generate_bidi(
        &self,
        request: Request<Streaming<GenerateRequest>>,
    ) -> Result<tonic::Response<Self::GenerateBidiStream>, Status> {
        let api_key = self.state.auth.validate_metadata(request.metadata())?;
        let mut inbound = request.into_inner();
        let state = self.state.clone();
        let (sender, receiver) = mpsc::channel(32);

        tokio::spawn(async move {
            while let Ok(Some(mut req)) = inbound.message().await {
                ensure_request_id(&mut req);
                let request_id = req.request_id.clone();
                match forward_unary(state.clone(), api_key.clone(), req, "grpc_bidi").await {
                    Ok(response) => {
                        let chunk = GenerateChunk {
                            request_id,
                            backend: response.backend,
                            text: response.output,
                            index: 0,
                            done: true,
                        };
                        if sender.send(Ok(chunk)).await.is_err() {
                            break;
                        }
                    }
                    Err(status) => {
                        let _ = sender.send(Err(status)).await;
                        break;
                    }
                }
            }
        });

        Ok(tonic::Response::new(ReceiverStream::new(receiver)))
    }
}

#[derive(Debug, Deserialize)]
struct RestGenerateRequest {
    request_id: Option<String>,
    model: String,
    input: String,
    max_tokens: Option<u32>,
}

#[derive(Debug, Serialize)]
struct RestGenerateResponse {
    request_id: String,
    backend: String,
    output: String,
    tokens: u32,
}

async fn healthz() -> &'static str {
    "ok"
}

async fn metrics(State(state): State<Arc<GatewayState>>) -> String {
    state.metrics.render()
}

async fn rest_generate(
    State(state): State<Arc<GatewayState>>,
    headers: HeaderMap,
    Json(payload): Json<RestGenerateRequest>,
) -> Result<Json<RestGenerateResponse>, GatewayHttpError> {
    let api_key = state
        .auth
        .validate_header(headers.get("x-api-key").and_then(|value| value.to_str().ok()))
        .map_err(GatewayHttpError::from_status)?;

    let request = GenerateRequest {
        request_id: payload.request_id.unwrap_or_else(|| Uuid::new_v4().to_string()),
        model: payload.model,
        input: payload.input,
        max_tokens: payload.max_tokens.unwrap_or(128),
    };

    let response = forward_unary(state, api_key, request, "rest_generate")
        .await
        .map_err(GatewayHttpError::from_status)?;

    Ok(Json(RestGenerateResponse {
        request_id: response.request_id,
        backend: response.backend,
        output: response.output,
        tokens: response.tokens,
    }))
}

async fn forward_unary(
    state: Arc<GatewayState>,
    api_key: String,
    request: GenerateRequest,
    route: &'static str,
) -> Result<GenerateResponse, Status> {
    let _guard = state.metrics.start_request();
    let started = Instant::now();
    let backend = state.router.choose(&route_key(&api_key, &request));

    let decision = state
        .limiter
        .check(&api_key)
        .await
        .map_err(|err| Status::unavailable(format!("rate limiter unavailable: {err}")))?;
    if !decision.allowed {
        state.metrics.observe_rate_limit(route);
        return Err(Status::resource_exhausted("rate limit exceeded"));
    }

    let mut client = client_for(&backend.uri, state.upstream_timeout_ms).await?;
    let mut upstream_request = Request::new(request.clone());
    upstream_request.metadata_mut().insert(
        "x-request-id",
        MetadataValue::try_from(request.request_id.as_str()).unwrap_or_else(|_| MetadataValue::from_static("invalid")),
    );

    let result = client.generate(upstream_request).await;
    let elapsed = started.elapsed();
    match result {
        Ok(response) => {
            let response = response.into_inner();
            state
                .metrics
                .observe(route, "ok", &response.backend, elapsed.as_secs_f64());
            write_event(
                state.analytics.clone(),
                &api_key,
                &request,
                &response.backend,
                "ok",
                elapsed.as_millis() as u64,
                response.tokens,
            );
            Ok(response)
        }
        Err(status) => {
            state
                .metrics
                .observe(route, "error", &backend.id, elapsed.as_secs_f64());
            write_event(
                state.analytics.clone(),
                &api_key,
                &request,
                &backend.id,
                "error",
                elapsed.as_millis() as u64,
                0,
            );
            Err(status)
        }
    }
}

async fn forward_stream(
    state: Arc<GatewayState>,
    api_key: String,
    request: GenerateRequest,
    route: &'static str,
) -> Result<ReceiverStream<Result<GenerateChunk, Status>>, Status> {
    let guard = state.metrics.start_request();
    let started = Instant::now();
    let backend = state.router.choose(&route_key(&api_key, &request)).clone();
    let decision = state
        .limiter
        .check(&api_key)
        .await
        .map_err(|err| Status::unavailable(format!("rate limiter unavailable: {err}")))?;
    if !decision.allowed {
        state.metrics.observe_rate_limit(route);
        return Err(Status::resource_exhausted("rate limit exceeded"));
    }

    let mut client = client_for(&backend.uri, state.upstream_timeout_ms).await?;
    let response = client.generate_stream(Request::new(request.clone())).await?;
    let mut stream = response.into_inner();
    let (sender, receiver) = mpsc::channel(32);
    let analytics = state.analytics.clone();
    let metrics = state.metrics.clone();

    tokio::spawn(async move {
        let _guard = guard;
        let mut tokens = 0;
        let mut final_status = "ok";
        while let Ok(Some(chunk)) = stream.message().await {
            tokens += 1;
            if sender.send(Ok(chunk)).await.is_err() {
                final_status = "closed";
                break;
            }
        }
        let elapsed = started.elapsed();
        metrics.observe(route, final_status, &backend.id, elapsed.as_secs_f64());
        write_event(
            analytics,
            &api_key,
            &request,
            &backend.id,
            final_status,
            elapsed.as_millis() as u64,
            tokens,
        );
    });

    Ok(ReceiverStream::new(receiver))
}

async fn client_for(uri: &str, timeout_ms: u64) -> Result<InferenceClient<Channel>, Status> {
    let endpoint = Endpoint::from_shared(uri.to_string())
        .map_err(|err| Status::invalid_argument(format!("invalid backend uri: {err}")))?
        .timeout(std::time::Duration::from_millis(timeout_ms));
    let channel = endpoint
        .connect()
        .await
        .map_err(|err| Status::unavailable(format!("backend unavailable: {err}")))?;
    Ok(InferenceClient::new(channel))
}

fn ensure_request_id(request: &mut GenerateRequest) {
    if request.request_id.trim().is_empty() {
        request.request_id = Uuid::new_v4().to_string();
    }
}

fn route_key(api_key: &str, request: &GenerateRequest) -> String {
    format!("{}:{}:{}", api_key, request.model, request.request_id)
}

fn write_event(
    analytics: AnalyticsSink,
    api_key: &str,
    request: &GenerateRequest,
    backend: &str,
    status: &str,
    latency_ms: u64,
    tokens: u32,
) {
    let event = RequestEvent {
        request_id: request.request_id.clone(),
        api_key_hash: redact_key(api_key),
        model: request.model.clone(),
        backend: backend.to_string(),
        status: status.to_string(),
        latency_ms,
        tokens,
    };

    tokio::spawn(async move {
        if let Err(err) = analytics.write(event).await {
            tracing::warn!(error = %err, "analytics write failed");
        }
    });
}

#[derive(Debug)]
struct GatewayHttpError {
    code: StatusCode,
    message: String,
}

impl GatewayHttpError {
    fn from_status(status: Status) -> Self {
        let code = match status.code() {
            tonic::Code::Unauthenticated => StatusCode::UNAUTHORIZED,
            tonic::Code::ResourceExhausted => StatusCode::TOO_MANY_REQUESTS,
            tonic::Code::InvalidArgument => StatusCode::BAD_REQUEST,
            tonic::Code::Unavailable => StatusCode::BAD_GATEWAY,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        Self {
            code,
            message: status.message().to_string(),
        }
    }
}

impl IntoResponse for GatewayHttpError {
    fn into_response(self) -> Response {
        let body = Json(serde_json::json!({ "error": self.message }));
        (self.code, body).into_response()
    }
}
