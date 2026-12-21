//! Five-second, fixed-size histograms. Only configured, bounded labels enter this window.
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::Mutex,
    time::{Duration, Instant},
};

const BOUNDS: [u64; 30] = [
    1, 2, 4, 8, 15, 25, 50, 75, 100, 150, 250, 500, 750, 1000, 1500, 2000, 3000, 5000, 7500, 10000,
    15000, 20000, 30000, 45000, 60000, 90000, 120000, 180000, 300000, 600000,
];
#[derive(Default)]
struct Histogram([u32; 31]);
impl Histogram {
    fn add(&mut self, duration: Duration) {
        let slot = BOUNDS.partition_point(|ms| Duration::from_millis(*ms) < duration);
        self.0[slot] += 1;
    }
    fn merge(&mut self, other: &Self) {
        for (sum, &count) in self.0.iter_mut().zip(&other.0) {
            *sum += count;
        }
    }
    fn json(&self) -> Value {
        let count = self.0.iter().sum::<u32>();
        let pct = |p: u64| {
            let mut seen = 0u64;
            for (index, n) in self.0.iter().enumerate() {
                seen += *n as u64;
                if count > 0 && seen * 100 >= p * count as u64 {
                    return BOUNDS.get(index).copied();
                }
            }
            None
        };
        json!({"count":count,"p50_ms":pct(50),"p95_ms":if count>=20{pct(95)}else{None}})
    }
}

#[derive(Default)]
struct Slice {
    tick: u64,
    headers: Histogram,
    text: Histogram,
    tool: Histogram,
    stream: Histogram,
    http_ok: u64,
    failed_before_headers: u64,
    last_done: Option<i64>,
    state: Option<&'static str>,
    outcomes: BTreeMap<&'static str, u64>,
}

pub(crate) enum Event {
    Headers(Duration, bool),
    NoHeaders,
    Text(Duration),
    Tool(Duration),
    End(Duration, &'static str),
    Degraded,
}

#[derive(Default)]
struct Window(VecDeque<Slice>);
impl Window {
    fn prune(&mut self, tick: u64) {
        while self.0.front().is_some_and(|s| s.tick + 120 <= tick) {
            self.0.pop_front();
        }
    }
    fn record(&mut self, tick: u64, event: Event) {
        self.prune(tick);
        if self.0.back().is_none_or(|s| s.tick != tick) {
            self.0.push_back(Slice {
                tick,
                ..Default::default()
            });
        }
        let s = self.0.back_mut().unwrap();
        match event {
            Event::Headers(d, ok) => {
                s.headers.add(d);
                if ok {
                    s.http_ok += 1;
                    s.state = Some("responding");
                }
            }
            Event::NoHeaders => s.failed_before_headers += 1,
            Event::Text(d) => s.text.add(d),
            Event::Tool(d) => s.tool.add(d),
            Event::End(d, outcome) => {
                s.stream.add(d);
                *s.outcomes.entry(outcome).or_default() += 1;
                if outcome == "completed" {
                    s.last_done = Some(time::OffsetDateTime::now_utc().unix_timestamp());
                }
            }
            Event::Degraded => s.state = Some("degraded"),
        }
    }
    fn summary(&self) -> Value {
        let mut trend = Vec::new();
        let mut total = Slice::default();
        for s in &self.0 {
            trend.push(json!({"tick":s.tick, "headers_ms":s.headers.json()["p50_ms"],"text_ms":s.text.json()["p50_ms"],"failed":s.failed_before_headers}));
            total.headers.merge(&s.headers);
            total.text.merge(&s.text);
            total.tool.merge(&s.tool);
            total.stream.merge(&s.stream);
            total.http_ok += s.http_ok;
            total.failed_before_headers += s.failed_before_headers;
            total.state = s.state.or(total.state);
            total.last_done = s.last_done.or(total.last_done);
            for (&k, &v) in &s.outcomes {
                *total.outcomes.entry(k).or_default() += v;
            }
        }
        let headers = total.headers.json();
        let attempts = headers["count"].as_u64().unwrap() + total.failed_before_headers;
        let suggested = headers["p95_ms"]
            .as_u64()
            .map(|ms| (ms * 12).div_ceil(10000).max(1));
        json!({"trend":trend,"headers":headers,"tool":total.tool.json(),"text":total.text.json(),"stream":total.stream.json(),
            "suggested_header_seconds":suggested,"attempts":attempts,"http_ok":total.http_ok,
            "sse":total.outcomes,"last_done":total.last_done,
            "state":total.state.unwrap_or("unknown")})
    }
}

pub(crate) struct History {
    start: Instant,
    models: Mutex<HashMap<String, Window>>,
}
impl Default for History {
    fn default() -> Self {
        Self {
            start: Instant::now(),
            models: Default::default(),
        }
    }
}
impl History {
    pub fn snapshot(&self) -> Value {
        let names: Vec<_> = self.models.lock().unwrap().keys().cloned().collect();
        Value::Object(
            names
                .into_iter()
                .map(|m| {
                    let v = self.summary(&m);
                    (m, v)
                })
                .collect(),
        )
    }

    pub fn record(&self, model: &str, event: Event) {
        if model == "_unknown" {
            return;
        }
        let mut models = self.models.lock().unwrap();
        let w = if let Some(w) = models.get_mut(model) {
            w
        } else {
            models.entry(model.to_owned()).or_default()
        };
        w.record(self.start.elapsed().as_secs() / 5, event);
    }
    pub fn summary(&self, model: &str) -> Value {
        let mut models = self.models.lock().unwrap();
        let tick = self.start.elapsed().as_secs() / 5;
        let mut summary = if let Some(w) = models.get_mut(model) {
            w.prune(tick);
            w.summary()
        } else {
            Window::default().summary()
        };
        summary["tick"] = json!(tick);
        summary
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rolling_latency_buckets_expire_and_hide_sparse_p95() {
        let mut w = Window::default();
        for _ in 0..19 {
            w.record(1, Event::Headers(Duration::from_millis(32), true));
        }
        assert!(w.summary()["headers"]["p95_ms"].is_null());
        w.record(2, Event::Headers(Duration::from_secs(3), false));
        w.record(2, Event::Text(Duration::from_secs(4)));
        let v = w.summary();
        assert_eq!(v["headers"]["p95_ms"], 50);
        assert_eq!(v["text"]["p50_ms"], 5000);
        w.prune(121);
        assert_eq!(w.summary()["attempts"], 1);
        w.prune(122);
        assert_eq!(w.summary()["attempts"], 0);
    }
}
