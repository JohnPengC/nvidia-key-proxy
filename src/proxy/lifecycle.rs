//! 从取得候选密钥起计数。等待令牌、重试、客户端取消和流结束均依靠所有权释放。
use crate::key_pool::KeyStateHandle;

use futures_util::StreamExt;
use http_body_util::BodyExt;
use std::time::{Duration, Instant};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio::sync::Notify;
use warp::Reply;

pub(super) struct InFlightGuard(pub KeyStateHandle);

impl InFlightGuard {
    pub fn new(handle: KeyStateHandle) -> Self {
        Self(handle)
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.dec_in_flight();
    }
}

/// 所有配置快照共用。没有上限时也计数，方便在线增加上限。
#[derive(Default)]
pub(super) struct ModelSlots {
    limits: HashMap<String, u32>,
    active: HashMap<String, Occupancy>,
}

#[derive(Default)]
struct Occupancy {
    running: usize,
    waiting: usize,
    queue: Arc<Queue>,
}

#[derive(Default)]
struct Queue {
    // 每个目标只有队首等待名额，取消时自动将排队权交给下一位。
    front: tokio::sync::Mutex<()>,
    changed: Notify,
}

impl ModelSlots {
    pub fn resize(&mut self, limits: HashMap<String, u32>) {
        self.limits = limits;
        for entry in self.active.values() {
            entry.queue.changed.notify_one();
        }
    }
}

pub(super) struct ConcurrencyGuard {
    slots: Arc<Mutex<ModelSlots>>,
    model: String,
    current: Option<prometheus::Gauge>,
}

impl ConcurrencyGuard {
    pub async fn acquire(slots: &Arc<Mutex<ModelSlots>>, model: &str, label: &str) -> Self {
        let mut guard = Self {
            slots: slots.clone(),
            model: model.into(),
            current: None,
        };
        let queue = {
            let mut slots = slots.lock().unwrap();
            let entry = slots.active.entry(model.to_owned()).or_default();
            entry.waiting += 1;
            entry.queue.clone()
        };
        let _front = queue.front.lock().await;
        loop {
            {
                let mut slots = slots.lock().unwrap();
                let limit = slots.limits.get(model).copied().unwrap_or(0);
                let entry = slots.active.get_mut(model).unwrap();
                if limit == 0 || entry.running < limit as usize {
                    entry.waiting -= 1;
                    entry.running += 1;
                    break;
                }
            }
            // notify_one 保留一次未消费的通知，避免检查后、挂起前发生释放。
            queue.changed.notified().await;
        }
        let gauge = crate::metrics::concurrency_current().with_label_values(&[label]);
        gauge.inc();
        guard.current = Some(gauge);
        guard
    }
}

impl Drop for ConcurrencyGuard {
    fn drop(&mut self) {
        let mut slots = self.slots.lock().unwrap();
        let entry = slots.active.get_mut(&self.model).unwrap();
        if let Some(current) = &self.current {
            current.dec();
            entry.running -= 1;
            if entry.waiting > 0 {
                entry.queue.changed.notify_one();
            }
        } else {
            entry.waiting -= 1;
        }
        if entry.running == 0 && entry.waiting == 0 {
            slots.active.remove(&self.model);
        }
    }
}

/// 首次响应后不再重放。流结束、读失败、超时或下游取消都会释放两个 guard。
pub(super) fn guard_body(
    response: warp::reply::Response,
    key: InFlightGuard,
    slot: ConcurrencyGuard,
    idle: Option<Duration>,
    start: Instant,
) -> warp::reply::Response {
    let (parts, body) = response.into_parts();
    let state = (
        body.into_data_stream(),
        key,
        slot,
        StreamTimer {
            start,
            outcome: "cancelled",
        },
    );
    let guarded = warp::reply::stream(futures_util::stream::try_unfold(
        state,
        move |(mut body, key, slot, timer)| async move {
            let item = if let Some(limit) = idle {
                match tokio::time::timeout(limit, body.next()).await {
                    Ok(item) => item,
                    Err(_) => {
                        timer.finish("idle_timeout");
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "upstream stream idle timeout",
                        ));
                    }
                }
            } else {
                body.next().await
            };
            match item {
                Some(Ok(chunk)) => Ok(Some((chunk, (body, key, slot, timer)))),
                Some(Err(e)) => {
                    timer.finish("read_error");
                    Err(std::io::Error::other(e))
                }
                None => {
                    timer.finish("complete");
                    Ok(None)
                }
            }
        },
    ));
    warp::reply::Response::from_parts(parts, guarded.into_response().into_body())
}

struct StreamTimer {
    start: Instant,
    outcome: &'static str,
}
impl StreamTimer {
    fn finish(mut self, outcome: &'static str) {
        self.outcome = outcome;
    }
}

impl Drop for StreamTimer {
    fn drop(&mut self) {
        crate::metrics::observe_body(self.outcome, self.start.elapsed().as_secs_f64());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn resizing_wakes_queue_and_cancellation_releases_turn() {
        let slots = Arc::new(Mutex::new(ModelSlots::default()));
        let resize = |n| {
            slots
                .lock()
                .unwrap()
                .resize(HashMap::from([("a".into(), n)]))
        };
        let next = || ConcurrencyGuard::acquire(&slots, "a", "queue-test");
        resize(1);
        let first = next().await;
        assert!(tokio::time::timeout(Duration::from_millis(1), next())
            .await
            .is_err());
        let second = next();
        tokio::pin!(second);
        assert!(futures_util::poll!(&mut second).is_pending());
        resize(2);
        let second = tokio::time::timeout(Duration::from_secs(1), second)
            .await
            .unwrap();
        drop((first, second));
        assert!(slots.lock().unwrap().active.is_empty());
    }
}
