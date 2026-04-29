use std::env;

use anyhow::Result;
use infer_gate::proto::{inference_client::InferenceClient, GenerateRequest};
use tonic::{metadata::MetadataValue, Request};
use uuid::Uuid;

#[tokio::main]
async fn main() -> Result<()> {
    let target = env::var("GRPC_TARGET").unwrap_or_else(|_| "http://127.0.0.1:50051".to_string());
    let api_key = env::var("API_KEY").unwrap_or_else(|_| "local-dev-key".to_string());
    let mut client = InferenceClient::connect(target).await?;

    let mut request = Request::new(GenerateRequest {
        request_id: Uuid::new_v4().to_string(),
        model: "demo-small".to_string(),
        input: "route this request".to_string(),
        max_tokens: 32,
    });
    request
        .metadata_mut()
        .insert("x-api-key", MetadataValue::try_from(api_key.as_str())?);

    let response = client.generate(request).await?.into_inner();
    println!(
        "request_id={} backend={} tokens={} output={}",
        response.request_id, response.backend, response.tokens, response.output
    );
    Ok(())
}
