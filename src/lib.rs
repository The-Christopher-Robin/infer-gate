pub mod analytics;
pub mod auth;
pub mod config;
pub mod metrics;
pub mod rate_limit;
pub mod router;
pub mod service;

pub mod proto {
    tonic::include_proto!("infergate.v1");
}
