use crate::{
    protocol::{frame, Frame},
    proxy::{estimate_json_prompt, EstPromptCosts},
};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

fn request(model: &str, check: &str) -> Value {
    let prompt = match check {
        "stream" => "请只回答两个汉字：你好".to_owned(),
        "tools" => "Call echo exactly once with value NVIDIA_OK. Do not respond with prose.".to_owned(),
        "json" | "schema" => "Reply with a JSON object containing only the integer field answer set to 42.".into(),
        "long" => format!(
            "Read the START and END markers. Reply with their two codes, in order.\nSTART=A17K93\n{}\nEND=B39M72\nReturn the two codes only.",
            "The neutral record contains no marker.\n".repeat(768)
        ),
        _ => "Reply with OK.".into(),
    };
    let streaming = matches!(check, "stream" | "tools");
    let mut body = json!({
        "model":model,
        "messages":[{"role":"user","content":prompt}],
        "stream":streaming,
        "max_tokens":if check=="text"{128}else{512}
    });
    if streaming {
        body["stream_options"] = json!({"include_usage":true});
    }
    match check {
        "tools" => {
            body["tools"] = json!([{"type":"function","function":{
                "name":"echo","description":"Echo the supplied string",
                "parameters":{"type":"object","properties":{"value":{"type":"string"}},"required":["value"]}
            }}]);
            body["tool_choice"] = json!("auto");
        }
        "json" => body["response_format"] = json!({"type":"json_object"}),
        "schema" => {
            body["response_format"] = json!({"type":"json_schema","json_schema":{
                "name":"answer", "strict":true,
                "schema":{"type":"object", "properties":{"answer":{"type":"integer","enum":[42]}},
                          "required":["answer"],"additionalProperties":false}
            }});
        }
        _ => {}
    }
    body
}

#[derive(Default)]
struct Stream {
    lines: crate::protocol::Lines,
    done: bool,
    error: bool,
    text: String,
    first_reasoning: Option<u64>,
    first_text: Option<u64>,
    first_tool: Option<u64>,
    tools: BTreeMap<u64, (String, String)>,
    usage: Value,
}

fn usage(v: &Value) -> Value {
    let mut counts = Value::Null;
    for name in ["prompt_tokens", "completion_tokens", "total_tokens"] {
        if let Some(count) = v["usage"][name].as_u64() {
            counts[name] = json!(count);
        }
    }
    counts
}

impl Stream {
    fn feed(&mut self, bytes: &[u8], ms: u64) {
        let mut lines = std::mem::take(&mut self.lines);
        lines.feed(bytes, |line, complete| {
            if complete {
                if let Ok(text) = std::str::from_utf8(line) {
                    self.line(text, ms);
                }
            }
        });
        self.lines = lines;
    }
    fn line(&mut self, line: &str, ms: u64) {
        match frame(line) {
            Frame::Done => self.done = true,
            Frame::Error => self.error = true,
            Frame::Ignore => {}
            Frame::Json(v) => {
                let counts = usage(&v);
                if !counts.is_null() {
                    self.usage = counts;
                }
                let delta = &v["choices"][0]["delta"];
                if delta["reasoning_content"]
                    .as_str()
                    .is_some_and(|s| !s.is_empty())
                {
                    self.first_reasoning.get_or_insert(ms);
                }
                if let Some(text) = delta["content"].as_str().filter(|t| !t.is_empty()) {
                    self.first_text.get_or_insert(ms);
                    self.text.push_str(text);
                }
                for tool in delta["tool_calls"].as_array().into_iter().flatten() {
                    self.first_tool.get_or_insert(ms);
                    let (name, args) = self
                        .tools
                        .entry(tool["index"].as_u64().unwrap_or(0))
                        .or_default();
                    name.push_str(tool["function"]["name"].as_str().unwrap_or(""));
                    args.push_str(tool["function"]["arguments"].as_str().unwrap_or(""));
                }
            }
        }
    }
    fn result(&self, check: &str) -> &'static str {
        if self.error {
            return "upstream_error";
        }
        if !self.done {
            return "unconfirmed";
        }
        if check == "tools" {
            return match self.tools.first_key_value() {
                Some((_, (name, args)))
                    if self.tools.len() == 1
                        && name == "echo"
                        && serde_json::from_str::<Value>(args).ok()
                            == Some(json!({"value":"NVIDIA_OK"})) =>
                {
                    "ok"
                }
                None => "no_tool_call",
                _ => "invalid_tool_call",
            };
        }
        if self.text.trim().is_empty() {
            "no_text"
        } else if self.text.contains("你好") {
            "ok"
        } else {
            "unexpected_text"
        }
    }
}
fn content_result(check: &str, v: &Value) -> &'static str {
    if !v["error"].is_null() {
        return "upstream_error";
    }
    let Some(text) = v["choices"][0]["message"]["content"]
        .as_str()
        .filter(|s| !s.trim().is_empty())
    else {
        return "no_text";
    };
    match check {
        "long"
            if !text
                .split_once("A17K93")
                .is_some_and(|(_, tail)| tail.contains("B39M72")) =>
        {
            "recall_failed"
        }
        "json" | "schema"
            if serde_json::from_str::<Value>(text).ok() != Some(json!({"answer":42})) =>
        {
            "invalid_output"
        }
        _ => "ok",
    }
}

pub(crate) async fn one(
    client: &reqwest::Client,
    base_url: &str,
    key: &str,
    opts: &super::Options,
    model: &str,
    check: &str,
) -> Value {
    let mut body = request(model, check);
    let start = Instant::now();
    let mut row = json!({"estimated_prompt_tokens":estimate_json_prompt(&body,&EstPromptCosts::default_costs())});
    if let Some(effort) = &opts.reasoning_effort {
        body["reasoning_effort"] = json!(effort);
        row["reasoning_effort"] = json!(effort);
    }
    let mut stream = Stream::default();
    let mut streaming = false;
    let result = async {
        let mut resp = client
            .post(format!(
                "{}/v1/chat/completions",
                base_url.trim_end_matches('/')
            ))
            .bearer_auth(key)
            .timeout(Duration::from_secs(opts.timeout.unwrap_or(120).into()))
            .json(&body)
            .send()
            .await?;
        let status = resp.status();
        row["headers_ms"] = json!(start.elapsed().as_millis());
        row["http_status"] = json!(status.as_u16());
        row["retry_after"] = json!(resp.headers().contains_key("retry-after"));
        if let Some(delay) = resp
            .headers()
            .get("retry-after")
            .and_then(|h| h.to_str().ok())
            .and_then(crate::proxy::parse_retry_after)
        {
            row["retry_after_seconds"] = json!(delay);
        }
        streaming = status.is_success() && body["stream"] == true;
        let mut data = Vec::new();
        let mut total = 0;
        while let Some(chunk) = resp.chunk().await? {
            total += chunk.len();
            if total > 2 * 1024 * 1024 {
                return Ok("response_too_large");
            }
            if streaming {
                stream.feed(&chunk, start.elapsed().as_millis() as u64);
            } else {
                data.extend_from_slice(&chunk);
            }
        }
        if !status.is_success() {
            return Ok(super::classify(status, &data));
        }
        if streaming {
            stream.feed(b"\n", start.elapsed().as_millis() as u64);
            return Ok(stream.result(check));
        }
        let v = serde_json::from_slice(&data).unwrap_or_default();
        row["usage"] = usage(&v);
        Ok::<_, reqwest::Error>(content_result(check, &v))
    }
    .await;
    // Keep partial timings even if the stream stalls or disconnects.
    if streaming {
        row["first_reasoning_ms"] = json!(stream.first_reasoning);
        row["first_text_ms"] = json!(stream.first_text);
        row["first_tool_ms"] = json!(stream.first_tool);
        row["done"] = json!(stream.done);
        row["usage"] = stream.usage;
    }
    if let Err(error) = &result {
        row["failure_stage"] = json!(if error.is_connect() {
            "connect"
        } else if row["http_status"].is_null() {
            "before_headers"
        } else {
            "body"
        });
    }
    row["result"] = json!(match result {
        Ok(r) => r,
        Err(e) if e.is_timeout() => "timeout",
        Err(_) => "network_error",
    });
    row["elapsed_ms"] = json!(start.elapsed().as_millis());
    row
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fixture_boundaries_do_not_change_probe_results() {
        for (check, chunk, expected) in [
            (
                "tools",
                include_str!("../../tests/fixtures/nvidia/tools.sse"),
                "ok",
            ),
            (
                "stream",
                include_str!("../../tests/fixtures/nvidia/stream.sse"),
                "ok",
            ),
            (
                "stream",
                include_str!("../../tests/fixtures/nvidia/error.sse"),
                "upstream_error",
            ),
            (
                "stream",
                include_str!("../../tests/fixtures/nvidia/incomplete.sse"),
                "unconfirmed",
            ),
        ] {
            for size in [1, chunk.len()] {
                let mut stream = Stream::default();
                for bytes in chunk.as_bytes().chunks(size) {
                    stream.feed(bytes, 10);
                }
                assert_eq!(stream.result(check), expected);
                if check == "tools" {
                    assert_eq!(stream.usage["total_tokens"], 21);
                    assert!(stream.first_text.is_none());
                }
            }
        }
    }
    #[test]
    fn check_schema_and_recall_not_just_http_status() {
        let response = |content: &str| json!({"choices":[{"message":{"content":content}}]});
        assert_eq!(
            content_result("schema", &response(r#"{"answer":"42"}"#)),
            "invalid_output"
        );
        assert_eq!(content_result("json", &response(r#"{"answer":42}"#)), "ok");
        assert_eq!(
            content_result("long", &response("B39M72 A17K93")),
            "recall_failed"
        );
        assert_eq!(content_result("long", &response("A17K93 B39M72")), "ok");
        assert_eq!(content_result("text", &json!({"choices":[]})), "no_text");
    }
}
