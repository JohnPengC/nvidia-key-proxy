use reqwest::StatusCode;
use serde_json::Value;
pub fn classify(status: StatusCode, body: &[u8]) -> &'static str {
    match status {
        StatusCode::GONE => "retired",
        StatusCode::NOT_FOUND
            if String::from_utf8_lossy(body)
                .to_ascii_lowercase()
                .contains("not found for account") =>
        {
            "not_found_for_key"
        }
        StatusCode::NOT_FOUND => "not_found",
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => "unauthorized",
        StatusCode::TOO_MANY_REQUESTS => "rate_limited",
        StatusCode::BAD_REQUEST if String::from_utf8_lossy(body).contains("DEGRADED") => "degraded",
        StatusCode::BAD_REQUEST => "invalid_request",
        StatusCode::SERVICE_UNAVAILABLE => "capacity",
        StatusCode::GATEWAY_TIMEOUT => "gateway_timeout",
        StatusCode::BAD_GATEWAY => "bad_gateway",
        _ if status.is_success() => {
            let v = serde_json::from_slice::<Value>(body).unwrap_or_default();
            if v["choices"][0]["message"]["content"]
                .as_str()
                .is_some_and(|s| !s.trim().is_empty())
            {
                "ok"
            } else {
                "no_text"
            }
        }
        _ => "upstream_error",
    }
}
