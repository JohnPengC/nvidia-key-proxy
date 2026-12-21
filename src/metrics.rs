//! In-memory dashboard counters shared by successive proxy snapshots.
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashSet},
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Mutex,
    },
};

pub(crate) static DROPPED_LOGS: AtomicU64 = AtomicU64::new(0);

#[derive(Default)]
pub struct Metrics {
    pub(crate) models: crate::model_health::History,
    labels: Mutex<HashSet<String>>,
    requests: AtomicU64,
    success: AtomicU64,
    errors: AtomicU64,
    retries: AtomicU64,
    input: AtomicU64,
    output: AtomicU64,
    total: AtomicU64,
    response: DurationStats,
    first_text: DurationStats,
    events: Mutex<BTreeMap<&'static str, u64>>,
}

#[derive(Default)]
struct DurationStats {
    count: AtomicU64,
    micros: AtomicU64,
}
impl DurationStats {
    fn observe(&self, elapsed: std::time::Duration) {
        self.micros.fetch_add(elapsed.as_micros() as u64, Relaxed);
        self.count.fetch_add(1, Relaxed);
    }
    fn average(&self) -> Option<f64> {
        let n = self.count.load(Relaxed);
        (n > 0).then(|| self.micros.load(Relaxed) as f64 / n as f64 / 1_000_000.)
    }
}
impl Metrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn admit_model_label(&self, model: &str) -> bool {
        let mut labels = self.labels.lock().unwrap();
        labels.contains(model) || (labels.len() < 256 && labels.insert(model.to_owned()))
    }

    // Only fixed event names from the proxy, never client input.
    pub(crate) fn event(&self, name: &'static str) {
        *self.events.lock().unwrap().entry(name).or_default() += 1;
    }
    pub fn inc_request(&self) {
        self.requests.fetch_add(1, Relaxed);
    }
    pub fn inc_success(&self) {
        self.success.fetch_add(1, Relaxed);
    }
    pub fn inc_error(&self) {
        self.errors.fetch_add(1, Relaxed);
    }
    pub fn inc_retry_attempt_failure(&self) {
        self.retries.fetch_add(1, Relaxed);
    }
    pub fn observe_latency(&self, elapsed: std::time::Duration) {
        self.response.observe(elapsed);
    }
    pub(crate) fn observe_first_text(&self, elapsed: std::time::Duration) {
        self.first_text.observe(elapsed);
    }
    pub fn record_usage(&self, prompt: Option<u64>, completion: Option<u64>, total: Option<u64>) {
        let input = prompt.unwrap_or_default();
        let output = completion.unwrap_or_default();
        self.input.fetch_add(input, Relaxed);
        self.output.fetch_add(output, Relaxed);
        self.total.fetch_add(
            total.unwrap_or_else(|| input.saturating_add(output)),
            Relaxed,
        );
    }
    pub(crate) fn sample(&self) -> [u64; 4] {
        [
            time::OffsetDateTime::now_utc().unix_timestamp() as u64,
            self.requests.load(Relaxed),
            self.errors.load(Relaxed),
            self.retries.load(Relaxed),
        ]
    }
    pub(crate) fn overview(&self) -> Value {
        let mut events = self.events.lock().unwrap().clone();
        let mut take = |key: &str| events.remove(key).unwrap_or_default();
        let sse = json!({"completed":take("completed"),"unconfirmed":take("unconfirmed"),
        "upstream_error":take("upstream_error"),"interrupted":take("interrupted")});
        json!({
            "requests":self.requests.load(Relaxed),"success":self.success.load(Relaxed),
            "errors":self.errors.load(Relaxed),"retries":self.retries.load(Relaxed),
            "tokens":self.total.load(Relaxed),"input_tokens":self.input.load(Relaxed),
            "output_tokens":self.output.load(Relaxed),"avg_seconds":self.response.average(),
            "first_text_seconds":self.first_text.average(),"sse":sse,"events":events,
            "dropped_logs":DROPPED_LOGS.load(Relaxed)
        })
    }
}
