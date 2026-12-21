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

/// Split only at LF, never at a UTF-8 code point. Oversized lines pass through
/// unchanged, without buffering or interpreting their remaining fragments.
#[derive(Default)]
pub(crate) struct Lines {
    pending: Vec<u8>,
    passthrough: bool,
}
impl Lines {
    pub fn feed(&mut self, bytes: &[u8], mut emit: impl FnMut(&[u8], bool)) {
        const LIMIT: usize = 2 * 1024 * 1024;
        for part in bytes.split_inclusive(|b| *b == b'\n') {
            let end = part.ends_with(b"\n");
            if self.passthrough || self.pending.len() + part.len() > LIMIT {
                if !self.pending.is_empty() {
                    emit(&self.pending, false);
                    self.pending.clear();
                }
                emit(part, false);
                self.passthrough = !end;
            } else if end && self.pending.is_empty() {
                emit(part, true);
            } else {
                self.pending.extend_from_slice(part);
                if end {
                    emit(&self.pending, true);
                    self.pending.clear();
                }
            }
        }
    }

    pub fn finish(&mut self) -> Option<bytes::Bytes> {
        (!self.pending.is_empty()).then(|| std::mem::take(&mut self.pending).into())
    }
}
