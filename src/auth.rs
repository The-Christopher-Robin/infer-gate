use std::collections::HashSet;

use tonic::{metadata::MetadataMap, Status};

#[derive(Debug, Clone)]
pub struct ApiKeySet {
    keys: HashSet<String>,
}

impl ApiKeySet {
    pub fn new(keys: impl IntoIterator<Item = String>) -> Self {
        Self {
            keys: keys.into_iter().collect(),
        }
    }

    pub fn validate_header(&self, value: Option<&str>) -> Result<String, Status> {
        let key = value
            .map(str::trim)
            .filter(|key| !key.is_empty())
            .ok_or_else(|| Status::unauthenticated("missing x-api-key"))?;

        if self.keys.contains(key) {
            Ok(key.to_string())
        } else {
            Err(Status::unauthenticated("invalid x-api-key"))
        }
    }

    pub fn validate_metadata(&self, metadata: &MetadataMap) -> Result<String, Status> {
        let key = metadata
            .get("x-api-key")
            .and_then(|value| value.to_str().ok());
        self.validate_header(key)
    }
}
