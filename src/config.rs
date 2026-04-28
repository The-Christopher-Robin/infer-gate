use std::{env, net::SocketAddr, time::Duration};

use anyhow::{Context, Result};

#[derive(Debug, Clone)]
pub struct Settings {
    pub grpc_addr: SocketAddr,
    pub rest_addr: SocketAddr,
    pub api_keys: Vec<String>,
    pub backends: Vec<Backend>,
    pub redis_url: String,
    pub clickhouse_url: String,
    pub clickhouse_database: String,
    pub clickhouse_events_table: String,
    pub rate_capacity: u32,
    pub rate_refill_per_sec: u32,
    pub upstream_timeout: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Backend {
    pub id: String,
    pub uri: String,
}

impl Settings {
    pub fn from_env() -> Result<Self> {
        let grpc_addr = parse_addr("GRPC_ADDR", "0.0.0.0:50051")?;
        let rest_addr = parse_addr("REST_ADDR", "0.0.0.0:8080")?;
        let api_keys = parse_list("API_KEYS", "local-dev-key");
        let backends = parse_backends(&env_or("BACKENDS", "local-a=http://127.0.0.1:5101,local-b=http://127.0.0.1:5102"))?;

        Ok(Self {
            grpc_addr,
            rest_addr,
            api_keys,
            backends,
            redis_url: env_or("REDIS_URL", "redis://127.0.0.1:6379"),
            clickhouse_url: env_or("CLICKHOUSE_URL", "http://127.0.0.1:8123"),
            clickhouse_database: env_or("CLICKHOUSE_DATABASE", "infergate"),
            clickhouse_events_table: env_or("CLICKHOUSE_EVENTS_TABLE", "request_events"),
            rate_capacity: parse_u32("RATE_CAPACITY", 120)?,
            rate_refill_per_sec: parse_u32("RATE_REFILL_PER_SEC", 40)?,
            upstream_timeout: Duration::from_millis(parse_u64("UPSTREAM_TIMEOUT_MS", 1500)?),
        })
    }
}

fn env_or(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_string())
}

fn parse_addr(key: &str, default: &str) -> Result<SocketAddr> {
    env_or(key, default)
        .parse()
        .with_context(|| format!("{key} must be a socket address"))
}

fn parse_u32(key: &str, default: u32) -> Result<u32> {
    env_or(key, &default.to_string())
        .parse()
        .with_context(|| format!("{key} must be an unsigned integer"))
}

fn parse_u64(key: &str, default: u64) -> Result<u64> {
    env_or(key, &default.to_string())
        .parse()
        .with_context(|| format!("{key} must be an unsigned integer"))
}

fn parse_list(key: &str, default: &str) -> Vec<String> {
    env_or(key, default)
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

pub fn parse_backends(raw: &str) -> Result<Vec<Backend>> {
    let mut backends = Vec::new();

    for pair in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let (id, uri) = pair
            .split_once('=')
            .with_context(|| format!("backend entry {pair:?} must use id=uri"))?;
        if id.trim().is_empty() || uri.trim().is_empty() {
            anyhow::bail!("backend entry {pair:?} contains an empty field");
        }
        backends.push(Backend {
            id: id.trim().to_string(),
            uri: uri.trim().to_string(),
        });
    }

    if backends.is_empty() {
        anyhow::bail!("at least one backend is required");
    }

    Ok(backends)
}
