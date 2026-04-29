use std::{env, net::SocketAddr, time::Duration};

use anyhow::Result;
use infer_gate::proto::{
    inference_server::{Inference, InferenceServer},
    GenerateChunk, GenerateRequest, GenerateResponse,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{async_trait, transport::Server, Request, Response, Status, Streaming};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

#[derive(Debug, Clone)]
struct MockBackend {
    id: String,
    chunk_delay: Duration,
}

#[async_trait]
impl Inference for MockBackend {
    async fn generate(
        &self,
        request: Request<GenerateRequest>,
    ) -> Result<Response<GenerateResponse>, Status> {
        let request = request.into_inner();
        let output = format!("{} handled {} bytes", self.id, request.input.len());
        Ok(Response::new(GenerateResponse {
            request_id: request.request_id,
            backend: self.id.clone(),
            tokens: estimate_tokens(&output),
            output,
        }))
    }

    type GenerateStreamStream = ReceiverStream<Result<GenerateChunk, Status>>;

    async fn generate_stream(
        &self,
        request: Request<GenerateRequest>,
    ) -> Result<Response<Self::GenerateStreamStream>, Status> {
        let request = request.into_inner();
        let (sender, receiver) = mpsc::channel(8);
        let backend = self.id.clone();
        let delay = self.chunk_delay;

        tokio::spawn(async move {
            let parts = ["accepted", "routed", "completed"];
            for (index, part) in parts.iter().enumerate() {
                tokio::time::sleep(delay).await;
                let chunk = GenerateChunk {
                    request_id: request.request_id.clone(),
                    backend: backend.clone(),
                    text: (*part).to_string(),
                    index: index as u32,
                    done: index == parts.len() - 1,
                };
                if sender.send(Ok(chunk)).await.is_err() {
                    break;
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(receiver)))
    }

    type GenerateBidiStream = ReceiverStream<Result<GenerateChunk, Status>>;

    async fn generate_bidi(
        &self,
        request: Request<Streaming<GenerateRequest>>,
    ) -> Result<Response<Self::GenerateBidiStream>, Status> {
        let mut inbound = request.into_inner();
        let (sender, receiver) = mpsc::channel(16);
        let backend = self.id.clone();

        tokio::spawn(async move {
            while let Ok(Some(request)) = inbound.message().await {
                let chunk = GenerateChunk {
                    request_id: request.request_id,
                    backend: backend.clone(),
                    text: format!("{} handled {} bytes", backend, request.input.len()),
                    index: 0,
                    done: true,
                };
                if sender.send(Ok(chunk)).await.is_err() {
                    break;
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(receiver)))
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::registry()
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .with(tracing_subscriber::fmt::layer().json())
        .init();

    let id = env::var("BACKEND_ID").unwrap_or_else(|_| "local-a".to_string());
    let addr: SocketAddr = env::var("BACKEND_ADDR")
        .unwrap_or_else(|_| "0.0.0.0:5101".to_string())
        .parse()?;
    let delay_ms: u64 = env::var("CHUNK_DELAY_MS")
        .unwrap_or_else(|_| "15".to_string())
        .parse()?;

    let backend = MockBackend {
        id,
        chunk_delay: Duration::from_millis(delay_ms),
    };
    tracing::info!(addr = %addr, "backend listening");
    Server::builder()
        .add_service(InferenceServer::new(backend))
        .serve(addr)
        .await?;
    Ok(())
}

fn estimate_tokens(text: &str) -> u32 {
    text.split_whitespace().count().max(1) as u32
}
