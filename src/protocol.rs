//! NVIDIA Chat Completions emits a JSON object per SSE data line.
use serde_json::Value;
pub(crate) enum Frame {
    Done,
    Error,
    Json(Value),
    Ignore,
}
pub(crate) fn frame(line: &str) -> Frame {
    let line = line.trim_end();
    if line
        .strip_prefix("event:")
        .is_some_and(|v| v.trim() == "error")
    {
        return Frame::Error;
    }
    let data = line.strip_prefix("data:").map(str::trim_start);
    if data == Some("[DONE]") {
        return Frame::Done;
    }
    match serde_json::from_str::<Value>(data.unwrap_or(line)) {
        Ok(v) if !v["error"].is_null() || v["type"] == "error" => Frame::Error,
        Ok(v) => Frame::Json(v),
        Err(_) => Frame::Ignore,
    }
}
