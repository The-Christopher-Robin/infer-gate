use redis::{aio::ConnectionManager, AsyncCommands};
use thiserror::Error;
use tokio::sync::Mutex;

#[derive(Debug, Clone, Copy)]
pub struct RatePolicy {
    pub capacity: u32,
    pub refill_per_sec: u32,
}

#[derive(Debug, Clone)]
pub struct RateDecision {
    pub allowed: bool,
    pub remaining: u32,
}

#[derive(Debug, Error)]
pub enum RateLimitError {
    #[error("redis error: {0}")]
    Redis(#[from] redis::RedisError),
}

pub struct RedisRateLimiter {
    connection: Mutex<ConnectionManager>,
    policy: RatePolicy,
}

impl RedisRateLimiter {
    pub async fn connect(redis_url: &str, policy: RatePolicy) -> Result<Self, RateLimitError> {
        let client = redis::Client::open(redis_url)?;
        let connection = client.get_connection_manager().await?;
        Ok(Self {
            connection: Mutex::new(connection),
            policy,
        })
    }

    pub async fn check(&self, key: &str) -> Result<RateDecision, RateLimitError> {
        let mut connection = self.connection.lock().await;
        let redis_key = format!("rate:{key}");
        let now_ms = current_millis();
        let script = redis::Script::new(
            r#"
local key = KEYS[1]
local now = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local refill = tonumber(ARGV[3])

local bucket = redis.call("HMGET", key, "tokens", "ts")
local tokens = tonumber(bucket[1]) or capacity
local ts = tonumber(bucket[2]) or now

local elapsed = math.max(0, now - ts) / 1000.0
tokens = math.min(capacity, tokens + elapsed * refill)

local allowed = 0
if tokens >= 1 then
  allowed = 1
  tokens = tokens - 1
end

redis.call("HMSET", key, "tokens", tokens, "ts", now)
redis.call("PEXPIRE", key, 120000)

return { allowed, math.floor(tokens) }
"#,
        );

        let result: (u8, u32) = script
            .key(redis_key)
            .arg(now_ms)
            .arg(self.policy.capacity)
            .arg(self.policy.refill_per_sec)
            .invoke_async(&mut *connection)
            .await?;

        Ok(RateDecision {
            allowed: result.0 == 1,
            remaining: result.1,
        })
    }
}

fn current_millis() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock is after unix epoch")
        .as_millis()
}

#[derive(Debug)]
pub struct LocalRateLimiter {
    remaining: Mutex<u32>,
}

impl LocalRateLimiter {
    pub fn new(tokens: u32) -> Self {
        Self {
            remaining: Mutex::new(tokens),
        }
    }

    pub async fn check(&self) -> RateDecision {
        let mut remaining = self.remaining.lock().await;
        if *remaining == 0 {
            RateDecision {
                allowed: false,
                remaining: 0,
            }
        } else {
            *remaining -= 1;
            RateDecision {
                allowed: true,
                remaining: *remaining,
            }
        }
    }
}
