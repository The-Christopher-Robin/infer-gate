use std::{
    env,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Instant,
};

use anyhow::Result;
use futures::{stream, StreamExt};
use reqwest::Client;
use serde_json::json;

#[tokio::main]
async fn main() -> Result<()> {
    let url = env::var("TARGET_URL").unwrap_or_else(|_| "http://127.0.0.1:8080/v1/infer".to_string());
    let api_key = env::var("API_KEY").unwrap_or_else(|_| "local-dev-key".to_string());
    let requests: usize = env::var("REQUESTS")
        .unwrap_or_else(|_| "10000".to_string())
        .parse()?;
    let concurrency: usize = env::var("CONCURRENCY")
        .unwrap_or_else(|_| "256".to_string())
        .parse()?;

    let client = Client::new();
    let ok = Arc::new(AtomicUsize::new(0));
    let failed = Arc::new(AtomicUsize::new(0));
    let started = Instant::now();

    stream::iter(0..requests)
        .for_each_concurrent(concurrency, |idx| {
            let client = client.clone();
            let url = url.clone();
            let api_key = api_key.clone();
            let ok = ok.clone();
            let failed = failed.clone();
            async move {
                let body = json!({
                    "request_id": format!("probe-{idx}"),
                    "model": "demo-small",
                    "input": "route this request",
                    "max_tokens": 32
                });
                let result = client
                    .post(url)
                    .header("x-api-key", api_key)
                    .json(&body)
                    .send()
                    .await;
                match result {
                    Ok(response) if response.status().is_success() => {
                        ok.fetch_add(1, Ordering::Relaxed);
                    }
                    _ => {
                        failed.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        })
        .await;

    let elapsed = started.elapsed().as_secs_f64();
    let ok = ok.load(Ordering::Relaxed);
    let failed = failed.load(Ordering::Relaxed);
    println!(
        "requests={} ok={} failed={} elapsed_s={:.3} throughput_rps={:.1}",
        requests,
        ok,
        failed,
        elapsed,
        ok as f64 / elapsed
    );
    Ok(())
}
