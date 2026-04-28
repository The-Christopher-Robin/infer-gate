use sha2::{Digest, Sha256};

use crate::config::Backend;

#[derive(Debug, Clone)]
pub struct ConsistentRouter {
    backends: Vec<Backend>,
}

impl ConsistentRouter {
    pub fn new(backends: Vec<Backend>) -> anyhow::Result<Self> {
        if backends.is_empty() {
            anyhow::bail!("router requires at least one backend");
        }
        Ok(Self { backends })
    }

    pub fn choose(&self, key: &str) -> &Backend {
        self.backends
            .iter()
            .max_by_key(|backend| score(&backend.id, key))
            .expect("router has at least one backend")
    }

    pub fn len(&self) -> usize {
        self.backends.len()
    }
}

fn score(backend_id: &str, key: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(backend_id.as_bytes());
    hasher.update(b":");
    hasher.update(key.as_bytes());
    hasher.finalize().into()
}
