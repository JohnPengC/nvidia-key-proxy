//! Request metadata only. Ownership follows the response until the last byte or cancellation.
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
    time::Instant,
};
#[derive(Clone, Default)]
pub(super) struct Registry {
    requests: Arc<Mutex<BTreeMap<String, Active>>>,
    failures: Arc<Mutex<VecDeque<Value>>>,
}
struct Active {
    start: Instant,
    model: String,
    key: Option<String>,
    stage: &'static str,
}
pub(super) struct RequestGuard(Registry, String);
impl Registry {
    pub fn failure(&self, model: &str, status: u16) {
        let mut failures = self.failures.lock().unwrap();
        if failures.len() >= 12 {
            failures.pop_back();
        }
        failures.push_front(json!({"at":time::OffsetDateTime::now_utc().unix_timestamp(),"model":model,"status":status}));
    }
    pub fn errors(&self) -> Value {
        json!(*self.failures.lock().unwrap())
    }

    pub fn track(&self, id: &str, model: &str) -> RequestGuard {
        self.requests.lock().unwrap().insert(
            id.into(),
            Active {
                start: Instant::now(),
                model: model.into(),
                key: None,
                stage: "selecting",
            },
        );
        RequestGuard(self.clone(), id.into())
    }
    pub fn snapshot(&self) -> Value {
        Value::Array(self.requests.lock().unwrap().values().take(100).map(|r|json!({"model":r.model,"key":r.key,"stage":r.stage,"elapsed_ms":r.start.elapsed().as_millis()})).collect())
    }
}
impl RequestGuard {
    pub fn id(&self) -> &str {
        &self.1
    }
    pub fn stage(&self, stage: &'static str, key: Option<String>) {
        if let Some(r) = self.0.requests.lock().unwrap().get_mut(&self.1) {
            r.stage = stage;
            if stage == "selecting" || key.is_some() {
                r.key = key
            }
        }
    }
}
impl Drop for RequestGuard {
    fn drop(&mut self) {
        self.0.requests.lock().unwrap().remove(&self.1);
    }
}
