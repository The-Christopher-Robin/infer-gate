use prometheus::{
    Encoder, HistogramOpts, HistogramVec, IntCounterVec, IntGauge, Opts, Registry, TextEncoder,
};

#[derive(Clone)]
pub struct GatewayMetrics {
    registry: Registry,
    requests: IntCounterVec,
    latency: HistogramVec,
    in_flight: IntGauge,
    rate_limited: IntCounterVec,
}

impl GatewayMetrics {
    pub fn new() -> prometheus::Result<Self> {
        let registry = Registry::new();
        let requests = IntCounterVec::new(
            Opts::new("infergate_requests_total", "Gateway requests by status and route"),
            &["route", "status", "backend"],
        )?;
        let latency = HistogramVec::new(
            HistogramOpts::new("infergate_request_latency_seconds", "Gateway request latency")
                .buckets(vec![0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5]),
            &["route", "backend"],
        )?;
        let in_flight = IntGauge::new("infergate_in_flight_requests", "Requests in flight")?;
        let rate_limited = IntCounterVec::new(
            Opts::new("infergate_rate_limited_total", "Requests rejected by token bucket"),
            &["route"],
        )?;

        registry.register(Box::new(requests.clone()))?;
        registry.register(Box::new(latency.clone()))?;
        registry.register(Box::new(in_flight.clone()))?;
        registry.register(Box::new(rate_limited.clone()))?;

        Ok(Self {
            registry,
            requests,
            latency,
            in_flight,
            rate_limited,
        })
    }

    pub fn start_request(&self) -> InFlightGuard {
        self.in_flight.inc();
        InFlightGuard {
            gauge: self.in_flight.clone(),
        }
    }

    pub fn observe(&self, route: &str, status: &str, backend: &str, seconds: f64) {
        self.requests
            .with_label_values(&[route, status, backend])
            .inc();
        self.latency
            .with_label_values(&[route, backend])
            .observe(seconds);
    }

    pub fn observe_rate_limit(&self, route: &str) {
        self.rate_limited.with_label_values(&[route]).inc();
    }

    pub fn render(&self) -> String {
        let encoder = TextEncoder::new();
        let families = self.registry.gather();
        let mut buffer = Vec::new();
        encoder
            .encode(&families, &mut buffer)
            .expect("metrics render to text");
        String::from_utf8(buffer).expect("prometheus output is utf8")
    }
}

pub struct InFlightGuard {
    gauge: IntGauge,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.gauge.dec();
    }
}
