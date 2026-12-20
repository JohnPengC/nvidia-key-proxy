//! 从取得候选密钥起计数。等待令牌、重试、客户端取消和流结束均依靠所有权释放。
use crate::key_pool::KeyStateHandle;

use futures_util::StreamExt;
use std::time::{Duration, Instant};
use tokio::sync::OwnedSemaphorePermit;
use warp::hyper::Body;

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

pub(super) struct ConcurrencyGuard {
    _permit: OwnedSemaphorePermit,
    current: prometheus::Gauge,
}

impl ConcurrencyGuard {
    pub fn new(permit: OwnedSemaphorePermit, model: &str) -> Self {
        let current = crate::metrics::concurrency_current().with_label_values(&[model]);
        current.inc();
        Self {
            _permit: permit,
            current,
        }
    }
}

impl Drop for ConcurrencyGuard {
    fn drop(&mut self) {
        self.current.dec();
    }
}

/// 首次响应后不再重放。流结束、读失败、超时或下游取消都会释放两个 guard。
pub(super) fn guard_body(
    body: Body,
    key: InFlightGuard,
    slot: Option<ConcurrencyGuard>,
    idle: Option<Duration>,
    start: Instant,
) -> Body {
    let state = (
        body,
        key,
        slot,
        StreamTimer {
            start,
            outcome: "cancelled",
        },
    );
    Body::wrap_stream(futures_util::stream::try_unfold(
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
    ))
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
