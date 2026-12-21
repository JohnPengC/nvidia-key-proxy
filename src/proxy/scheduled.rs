//! Low-priority synthetic probes. Each tick is one target and at most one POST.
use super::{lifecycle::ConcurrencyGuard, InFlightGuard, Proxy};
use crate::{
    catalog::{probe, Options},
    AppState,
};
use serde_json::{json, Value};
use std::time::Duration;

impl Proxy {
    async fn probe_once(&self, model: &str, timeout: Option<u32>) -> Value {
        if self.retirement_remaining(model).await > 0 {
            return json!({"result":"retired_cache"});
        }
        let Ok(_slot) = tokio::time::timeout(
            Duration::ZERO,
            ConcurrencyGuard::acquire(&self.slots, model, self.metrics_model(model)),
        )
        .await
        else {
            return json!({"result":"busy"});
        };
        let Some(handle) = self.key_pool.acquire_for(model, &[]).await else {
            return json!({"result":"no_available_keys"});
        };
        let guard = InFlightGuard::new(handle);
        if guard
            .0
            .try_consume_for(model, 0, self.key_pool.quotas.as_ref())
            .await
            .is_err()
        {
            return json!({"result":"quota_wait"});
        }
        let key = guard.0.key().await;
        if guard.0.revoked() {
            return json!({"result":"no_available_keys"});
        }
        let options = Options {
            timeout,
            ..Default::default()
        };
        let row = probe::one(
            &self.client,
            &self.base_url,
            &key,
            &options,
            model,
            "stream",
        )
        .await;
        let retry = row["retry_after_seconds"].as_u64();
        if row["http_status"] == 429 || retry.is_some() {
            self.key_pool.mark_bad(&key, retry).await;
        }
        row
    }
}

impl AppState {
    pub async fn scheduled_probes(self) {
        let mut changed = self.runtime.probe_changed.subscribe();
        loop {
            changed.borrow_and_update();
            let plan = self
                .runtime
                .current
                .read()
                .await
                .config
                .scheduled_probe
                .clone();
            let version = changed.clone();
            let cycle = async {
                let Some(plan) = plan else {
                    return std::future::pending::<()>().await;
                };
                let interval = Duration::from_secs(plan.interval_seconds.into());
                let mut delay = interval;
                for model in plan.models.iter().cycle() {
                    tokio::time::sleep(delay).await;
                    let proxy = self.runtime.proxy().await;
                    let mut row = proxy.probe_once(model, plan.timeout_seconds).await;
                    delay = interval.max(Duration::from_secs(
                        row["retry_after_seconds"].as_u64().unwrap_or(0),
                    ));
                    row["at"] = json!(time::OffsetDateTime::now_utc().unix_timestamp());
                    // Synchronize publication with reload. Discard a superseded result.
                    let _current = self.runtime.current.read().await;
                    if version.has_changed().unwrap_or(true) {
                        return;
                    }
                    self.runtime.probes.write().await.insert(model.clone(), row);
                }
            };
            tokio::select! {
                biased;
                _=self.stop_signal.notified()=>return,
                _=changed.changed()=>{},
                _=cycle=>{},
            }
        }
    }
}
