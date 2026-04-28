use std::time::Duration;

use reqwest::Client;
use serde::Serialize;
use thiserror::Error;

#[derive(Debug, Clone)]
pub struct AnalyticsSink {
    client: Client,
    insert_url: String,
}

#[derive(Debug, Serialize, Clone)]
pub struct RequestEvent {
    pub request_id: String,
    pub api_key_hash: String,
    pub model: String,
    pub backend: String,
    pub status: String,
    pub latency_ms: u64,
    pub tokens: u32,
}

#[derive(Debug, Error)]
pub enum AnalyticsError {
    #[error("clickhouse insert failed: {0}")]
    Request(#[from] reqwest::Error),
}

impl AnalyticsSink {
    pub fn new(base_url: &str, database: &str, table: &str) -> Self {
        let insert_url = format!(
            "{}/?query=INSERT%20INTO%20{}.{}%20FORMAT%20JSONEachRow",
            base_url.trim_end_matches('/'),
            database,
            table
        );
        Self {
            client: Client::builder()
                .timeout(Duration::from_millis(800))
                .build()
                .expect("valid reqwest client"),
            insert_url,
        }
    }

    pub async fn write(&self, event: RequestEvent) -> Result<(), AnalyticsError> {
        let body = serde_json::to_string(&event).expect("request event serializes");
        self.client
            .post(&self.insert_url)
            .body(format!("{body}\n"))
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }
}

pub fn redact_key(key: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(key.as_bytes());
    format!("{:x}", digest)
}
