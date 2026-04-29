use infer_gate::{
    analytics::redact_key,
    auth::ApiKeySet,
    config::{parse_backends, Backend},
    metrics::GatewayMetrics,
    rate_limit::LocalRateLimiter,
    router::ConsistentRouter,
};

#[test]
fn parses_backend_list() {
    let backends = parse_backends("a=http://127.0.0.1:5101,b=http://127.0.0.1:5102").unwrap();
    assert_eq!(
        backends,
        vec![
            Backend {
                id: "a".to_string(),
                uri: "http://127.0.0.1:5101".to_string()
            },
            Backend {
                id: "b".to_string(),
                uri: "http://127.0.0.1:5102".to_string()
            }
        ]
    );
}

#[test]
fn rejects_bad_backend_entries() {
    let err = parse_backends("missing-separator").unwrap_err();
    assert!(err.to_string().contains("id=uri"));
}

#[test]
fn validates_api_keys() {
    let keys = ApiKeySet::new(["local-dev-key".to_string()]);
    assert_eq!(
        keys.validate_header(Some("local-dev-key")).unwrap(),
        "local-dev-key"
    );
    assert!(keys.validate_header(Some("wrong")).is_err());
    assert!(keys.validate_header(None).is_err());
}

#[test]
fn router_is_stable_for_same_key() {
    let router = ConsistentRouter::new(vec![
        Backend {
            id: "a".to_string(),
            uri: "http://a".to_string(),
        },
        Backend {
            id: "b".to_string(),
            uri: "http://b".to_string(),
        },
        Backend {
            id: "c".to_string(),
            uri: "http://c".to_string(),
        },
    ])
    .unwrap();

    let first = router.choose("customer-42:demo-small:req-9").id.clone();
    for _ in 0..50 {
        assert_eq!(router.choose("customer-42:demo-small:req-9").id, first);
    }
}

#[tokio::test]
async fn local_limiter_rejects_after_capacity() {
    let limiter = LocalRateLimiter::new(2);
    assert!(limiter.check().await.allowed);
    assert!(limiter.check().await.allowed);
    let decision = limiter.check().await;
    assert!(!decision.allowed);
    assert_eq!(decision.remaining, 0);
}

#[test]
fn redacted_keys_are_not_plaintext() {
    let hashed = redact_key("local-dev-key");
    assert_ne!(hashed, "local-dev-key");
    assert_eq!(hashed.len(), 64);
}

#[test]
fn metrics_render_prometheus_text() {
    let metrics = GatewayMetrics::new().unwrap();
    metrics.observe("rest_generate", "ok", "local-a", 0.015);
    metrics.observe_rate_limit("rest_generate");
    let output = metrics.render();
    assert!(output.contains("infergate_requests_total"));
    assert!(output.contains("infergate_rate_limited_total"));
}
