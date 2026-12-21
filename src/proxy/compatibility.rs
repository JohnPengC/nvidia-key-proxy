use tracing::warn;
pub(super) fn normalize(
    body_value: &mut Option<serde_json::Value>,
    inject_stream_usage: bool,
    client_req_id: &str,
) {
    if let Some(obj) = body_value.as_mut().and_then(|v| v.as_object_mut()) {
        // reasoning_effort 规范化：布尔 / 非规范 → 改写或丢弃
        if let Some(re) = obj.get("reasoning_effort").cloned() {
            let replacement: Option<serde_json::Value> = match &re {
                serde_json::Value::Bool(b) => {
                    if *b {
                        Some(serde_json::Value::String("high".to_string()))
                    } else {
                        None
                    }
                }
                serde_json::Value::Null => None,
                serde_json::Value::String(s) => match s.as_str() {
                    "low" | "medium" | "high" => Some(re.clone()),
                    _ => {
                        warn!(
                            client_req_id = %client_req_id,
                            "丢弃无法识别的 reasoning_effort 值: {}", s
                        );
                        None
                    }
                },
                // 数字 / 数组 / 对象：静默丢弃
                _ => None,
            };
            match replacement {
                Some(v) => {
                    obj.insert("reasoning_effort".to_string(), v);
                }
                None => {
                    obj.remove("reasoning_effort");
                }
            }
        }

        if inject_stream_usage {
            let is_stream = obj.get("stream").and_then(|s| s.as_bool()).unwrap_or(false);
            if is_stream {
                let client_set = obj
                    .get("stream_options")
                    .and_then(|so| so.get("include_usage"))
                    .is_some();
                if !client_set {
                    let mut so = obj
                        .get("stream_options")
                        .and_then(|v| v.as_object().cloned())
                        .unwrap_or_default();
                    so.insert("include_usage".to_string(), serde_json::Value::Bool(true));
                    obj.insert("stream_options".to_string(), serde_json::Value::Object(so));
                }
            }
        }

        // tools 规范化：NVIDIA 的 ToolDescription 要求 `description`
        // 与（当嵌在 `function` 下时）`function.description` 是 *string*——它
        // 以 400 拒绝 `null`（pydantic "Input should be a valid string,
        // input_value=None"）。cc-switch / Claude Code 发出的 tool 定义中有些
        // tool 不带 description（渲染成 `null`），它们被原样透传到 NVIDIA 并 400
        //（见 failure.log）。把缺失或为 null 的 `description` coerce 成空串；对
        // 防御性地
        // coerce `name`（NVIDIA 要求非 null），但保留 `parameters` 不动。
        //
        // 处理客户端可能发的两种形态：
        //   * flat：  {type, name, description, parameters}
        //   * nested（OpenAI 规范）：{type:"function", function:{name, description, parameters}}
        if let Some(arr) = obj.get_mut("tools").and_then(|t| t.as_array_mut()) {
            let mut fixed = 0u32;
            for tool in arr.iter_mut() {
                // 目标对象：有嵌套 `function` 时取它，否则取 tool 自身（flat 形态）。
                let target: Option<&mut serde_json::Map<String, serde_json::Value>> =
                    if let Some(func) = tool.get_mut("function") {
                        func.as_object_mut()
                    } else {
                        tool.as_object_mut()
                    };
                let Some(tobj) = target else { continue };

                // 当字段缺省或显式为 null 时需要修；一个真实字符串（哪怕是先前工
                // 具链路经我们往返后留下的空 ""）保持原样。
                let need_desc = tobj
                    .get("description")
                    .is_none_or(serde_json::Value::is_null);
                if need_desc {
                    tobj.insert(
                        "description".to_string(),
                        serde_json::Value::String(String::new()),
                    );
                    fixed += 1;
                }
                let need_name = tobj.get("name").is_none_or(serde_json::Value::is_null);
                if need_name {
                    tobj.insert("name".to_string(), serde_json::Value::String(String::new()));
                    fixed += 1;
                }
            }
            if fixed > 0 {
                warn!(
                    client_req_id = %client_req_id,
                    tool_fields_fixed = fixed,
                    "把 null/缺失的 tool description/name coerce 成空串（NVIDIA 拒绝 null）"
                );
            }
        }
    }
}
