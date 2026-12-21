//! 从取得候选密钥起计数。等待令牌、重试、客户端取消和流结束均依靠所有权释放。
use crate::key_pool::KeyStateHandle;

use futures_util::StreamExt;
use http_body_util::BodyExt;
use std::time::{Duration, Instant};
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

use super::{activity::RequestGuard, dispatch::failure, StatusCode};
use crate::protocol::{frame, Frame};
use bytes::Bytes;

// Do not let comments, usage-only packets or empty role deltas extend the deadline.
fn meaningful(line: &[u8]) -> bool {
    let Ok(text) = std::str::from_utf8(line) else {
        return false;
    };
    match frame(text) {
        Frame::Error => true,
        Frame::Json(v) => v["choices"].as_array().is_some_and(|choices| {
            choices.iter().any(|choice| {
                let d = &choice["delta"];
                [
                    &d["content"],
                    &d["reasoning_content"],
                    &d["reasoning"],
                    &d["refusal"],
                    &choice["text"],
                ]
                .iter()
                .any(|v| v.as_str().is_some_and(|s| !s.is_empty()))
                    || d["tool_calls"].as_array().is_some_and(|v| !v.is_empty())
                    || d["function_call"].is_object()
                    || d["audio"].is_object()
            })
        }),
        _ => false,
    }
}
impl super::Proxy {
    pub(super) async fn guard_body(
        &self,
        response: warp::reply::Response,
        key: InFlightGuard,
        slot: Option<tokio::sync::OwnedSemaphorePermit>,
        timeout: &crate::Timeout,
        start: Instant,
        activity: RequestGuard,
    ) -> warp::reply::Response {
        let id = activity.id();
        let (parts, body) = response.into_parts();
        let sse = parts
            .headers
            .get("content-type")
            .and_then(|h| h.to_str().ok())
            .is_some_and(|s| {
                s.split(';')
                    .next()
                    .unwrap_or("")
                    .trim()
                    .eq_ignore_ascii_case("text/event-stream")
            });
        let mut body = body.into_data_stream();
        let total = start + Duration::from_secs(timeout.request_seconds);
        let idle = Duration::from_secs(timeout.stream_idle_seconds);
        let mut lines = crate::protocol::Lines::default();
        let mut prefix = Vec::new();
        if sse {
            let first =
                total.min(Instant::now() + Duration::from_secs(timeout.first_content_seconds));
            loop {
                if Instant::now() >= first {
                    return failure(
                        StatusCode::GATEWAY_TIMEOUT,
                        "first_content_timeout",
                        "No stream content before deadline",
                        id,
                        None,
                    );
                }
                match tokio::time::timeout_at(first.into(), body.next()).await {
                    Ok(Some(Ok(chunk))) => {
                        let mut ready = false;
                        lines.feed(&chunk, |line, complete| {
                            ready |= complete && meaningful(line)
                        });
                        if prefix.len() + chunk.len() > 2 * 1024 * 1024 {
                            return failure(
                                StatusCode::BAD_GATEWAY,
                                "stream_prefix_limit",
                                "Too much data before stream content",
                                id,
                                None,
                            );
                        }
                        prefix.extend_from_slice(&chunk);
                        if ready {
                            break;
                        }
                    }
                    Ok(None) if lines.finish().is_some_and(|b| meaningful(&b)) => break,
                    Ok(_) => {
                        return failure(
                            StatusCode::BAD_GATEWAY,
                            "empty_stream",
                            "Upstream closed before stream content",
                            id,
                            None,
                        )
                    }
                    Err(_) => {
                        return failure(
                            StatusCode::GATEWAY_TIMEOUT,
                            "first_content_timeout",
                            "No stream content before deadline",
                            id,
                            None,
                        )
                    }
                }
            }
        }
        activity.stage("streaming", None);
        // The prefetched bytes will pass through the idle detector once.
        let lines = crate::protocol::Lines::default();
        let body =
            futures_util::stream::iter((!prefix.is_empty()).then(|| Ok(Bytes::from(prefix))))
                .chain(body);
        let state = (
            body,
            key,
            slot,
            StreamTimer {
                metrics: self.metrics.clone(),
                outcome: "cancelled",
            },
            activity,
            lines,
            Instant::now(),
        );
        let guarded = warp::reply::stream(futures_util::stream::try_unfold(
            state,
            move |(mut body, key, slot, timer, activity, mut lines, mut last)| async move {
                let deadline = total.min(last + idle);
                let item = if Instant::now() >= deadline {
                    None
                } else {
                    tokio::time::timeout_at(deadline.into(), body.next())
                        .await
                        .ok()
                };
                match item {
                    None => {
                        timer.finish(if deadline == total {
                            "request_timeout"
                        } else {
                            "idle_timeout"
                        });
                        Err(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "upstream stream deadline",
                        ))
                    }
                    Some(Some(Ok(chunk))) => {
                        if !sse {
                            last = Instant::now()
                        } else {
                            lines.feed(&chunk, |line, complete| {
                                if complete && meaningful(line) {
                                    last = Instant::now()
                                }
                            })
                        }
                        Ok(Some((
                            chunk,
                            (body, key, slot, timer, activity, lines, last),
                        )))
                    }
                    Some(Some(Err(e))) => {
                        timer.finish("read_error");
                        Err(std::io::Error::other(e))
                    }
                    Some(None) => {
                        timer.finish("complete");
                        Ok(None)
                    }
                }
            },
        ));
        warp::reply::Response::from_parts(parts, guarded.into_response().into_body())
    }
}
struct StreamTimer {
    metrics: std::sync::Arc<crate::metrics::Metrics>,
    outcome: &'static str,
}
impl StreamTimer {
    fn finish(mut self, outcome: &'static str) {
        self.outcome = outcome;
    }
}

impl Drop for StreamTimer {
    fn drop(&mut self) {
        if self.outcome != "complete" {
            self.metrics.event(self.outcome);
        }
    }
}
