//! Local policy shared by the CLI and the live dispatcher. No clients or credentials.
use crate::{Config, ModelCapabilities};
use serde_json::{json, Value};
use std::collections::HashMap;

#[derive(Default)]
pub struct Requirements {
    tools: bool,
    images: bool,
    audio: bool,
    structured_output: bool,
    streaming: bool,
}

impl Requirements {
    pub(crate) fn from_body(body: &serde_json::Value) -> Self {
        let nonempty = |v: &serde_json::Value| v.as_array().is_some_and(|a| !a.is_empty());
        let mut needs = Self {
            tools: nonempty(&body["tools"])
                || nonempty(&body["functions"])
                || !body["tool_choice"].is_null()
                || !body["function_call"].is_null(),
            streaming: body["stream"] == true,
            structured_output: matches!(
                body["response_format"]["type"].as_str(),
                Some("json_object" | "json_schema")
            ),
            audio: body["modalities"]
                .as_array()
                .is_some_and(|a| a.iter().any(|v| v == "audio")),
            ..Default::default()
        };
        for msg in body["messages"].as_array().into_iter().flatten() {
            needs.tools |= matches!(msg["role"].as_str(), Some("tool" | "function"))
                || nonempty(&msg["tool_calls"])
                || !msg["function_call"].is_null();
            needs.audio |= !msg["audio"].is_null();
            for part in msg["content"].as_array().into_iter().flatten() {
                match part["type"].as_str() {
                    Some("image_url" | "input_image" | "image") => needs.images = true,
                    Some("input_audio" | "audio_url" | "audio") => needs.audio = true,
                    _ => {}
                }
            }
        }
        needs
    }

    fn missing(&self, caps: &ModelCapabilities) -> Option<&'static str> {
        [
            ("tools", self.tools, caps.tools),
            ("images", self.images, caps.images),
            ("audio", self.audio, caps.audio),
            ("streaming", self.streaming, caps.streaming),
            (
                "structured_output",
                self.structured_output,
                caps.structured_output,
            ),
        ]
        .into_iter()
        .find_map(|(name, needed, enabled)| (needed && enabled == Some(false)).then_some(name))
    }

    pub fn parse(input: &str) -> Option<Self> {
        let mut r = Self::default();
        for name in input.split(',') {
            match name {
                "tools" => r.tools = true,
                "images" => r.images = true,
                "audio" => r.audio = true,
                "streaming" | "stream" => r.streaming = true,
                "structured_output" => r.structured_output = true,
                _ => return None,
            }
        }
        Some(r)
    }
}

#[derive(Clone)]
pub(crate) struct Policy {
    fallbacks: HashMap<String, Vec<String>>,
    caps: HashMap<String, ModelCapabilities>,
    limits: HashMap<String, u64>,
    default_limit: u64,
    fallback_timeout: u64,
    alias_timeouts: HashMap<String, u64>,
    timeouts: HashMap<String, u64>,
}
impl Policy {
    pub fn new(c: &Config) -> Self {
        Self {
            fallbacks: c.model_fallbacks.clone(),
            caps: c.model_capabilities.clone(),
            limits: c.request_max_prompt_tokens_per_model.clone(),
            default_limit: c.request_max_prompt_tokens,
            fallback_timeout: c.model_fallback_timeout_seconds,
            alias_timeouts: c.alias_fallback_timeout_seconds.clone(),
            timeouts: c.model_header_timeout_seconds.clone(),
        }
    }
    pub fn backups(&self, model: &str) -> &[String] {
        self.fallbacks
            .get(model)
            .map(Vec::as_slice)
            .unwrap_or_default()
    }
    pub fn limit(&self, alias: Option<&str>, target: &str) -> u64 {
        alias
            .and_then(|a| self.limits.get(a))
            .or_else(|| self.limits.get(target))
            .copied()
            .unwrap_or(self.default_limit)
    }
    pub fn timeout(&self, model: &str, alias: Option<&str>, can_switch: bool) -> u64 {
        let specific = self.timeouts.get(model).copied();
        if can_switch {
            if let Some(&seconds) = alias.and_then(|name| self.alias_timeouts.get(name)) {
                // A shorter alias window cannot relax a hard per-target deadline.
                return match specific {
                    Some(cap) if cap > 0 && seconds > 0 => cap.min(seconds),
                    Some(cap) if seconds == 0 => cap,
                    _ => seconds,
                };
            }
        }
        specific.unwrap_or(if can_switch { self.fallback_timeout } else { 0 })
    }
    pub fn skip(
        &self,
        model: &str,
        needs: &Requirements,
        prompt: impl FnOnce() -> Option<u64>,
    ) -> Option<&'static str> {
        if let Some(reason) = self.caps.get(model).and_then(|c| needs.missing(c)) {
            return Some(reason);
        }
        let limit = self.limit(None, model);
        (limit > 0 && prompt().is_some_and(|n| n >= limit)).then_some("prompt_limit")
    }
}

pub fn explain(c: &Config, name: &str, needs: &Requirements, prompt: Option<u64>) -> Value {
    let p = Policy::new(c);
    let primary = c.model_aliases.get(name).map_or(name, String::as_str);
    let limit = p.limit(Some(name), primary);
    let blocked = limit > 0 && prompt.is_some_and(|n| n >= limit);
    let mut rows = vec![];
    let mut order = vec![];
    for model in std::iter::once(primary).chain(p.backups(primary).iter().map(String::as_str)) {
        let first = model == primary;
        let reason = if blocked {
            Some(if first {
                "prompt_limit"
            } else {
                "primary_rejected"
            })
        } else if first {
            None
        } else {
            p.skip(model, needs, || prompt)
        };
        if reason.is_none() {
            order.push(model);
        }
        rows.push(json!({"model":model,"skip":reason,"prompt_limit":if first{limit}else{p.limit(None,model)}}));
    }
    let retries = c.retry.max_retries as usize;
    for row in &mut rows {
        let model = row["model"].as_str().unwrap();
        let Some(i) = order.iter().position(|m| *m == model) else {
            continue;
        };
        row["header_timeout_seconds"] = json!(p.timeout(
            model,
            (i == 0).then_some(name),
            i < retries && i + 1 < order.len()
        ));
        row["within_attempt_budget"] = json!(i <= retries);
    }
    let total = if needs.streaming && c.request_timeout_streaming_seconds > 0 {
        c.request_timeout_streaming_seconds
    } else {
        c.request_timeout_seconds
    };
    json!({"alias":name,"primary":primary,"prompt_tokens":prompt,"targets":rows,"order":order,
           "max_retries":retries,"total_timeout_seconds":total,"static_only":true})
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn fallback_capabilities_are_selective_and_default_to_allowed() {
        for (field, body) in [
            (
                "tools",
                json!({"messages":[{"role":"tool","content":"result"}]}),
            ),
            (
                "tools",
                json!({"messages":[{"role":"assistant","tool_calls":[{}]}]}),
            ),
            (
                "images",
                json!({"messages":[{"content":[{"type":"image_url"}]}]}),
            ),
            (
                "audio",
                json!({"messages":[{"content":[{"type":"input_audio"}]}]}),
            ),
            ("streaming", json!({"stream":true})),
            (
                "structured_output",
                json!({"response_format":{"type":"json_schema"}}),
            ),
        ] {
            let needs = Requirements::from_body(&body);
            let caps = toml::from_str(&format!("{field}=false")).unwrap();
            assert!(needs.missing(&caps) == Some(field), "{field}");
            assert!(needs.missing(&Default::default()).is_none());
            assert!(Requirements::from_body(&json!({"messages":[]}))
                .missing(&caps)
                .is_none());
        }
        assert!(toml::from_str::<crate::ModelCapabilities>("tool=false").is_err());
    }
}
