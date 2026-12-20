//! 统一隐私保护与诊断导出脱敏模块
//!
//! 覆盖流量诊断 JSON、会话排行、能力矩阵、尝试明细、CSV 日志导出与模型鉴真报告导出：
//! - 绝不泄露完整会话 ID、请求/响应/文件 ID、API Key、Authorization、Cookie、OAuth Token、
//!   URL 查询密钥、提示词/模型回复原文、图片 Base64、本地用户名/私人路径及未清洗上游报错正文。
//! - 对需要关联分析的标识在同一份报告内提供稳定的匿名化句柄（如 `session_01`、`req_001`）。

use super::capabilities::short_sha256;
use super::stats::redact_session_id_for_storage;
use regex::Regex;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::LazyLock;

static RE_HTML: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?is)<!doctype\s+html|<html\b|<head\b|<body\b").expect("html regex")
});
static RE_DATA_IMAGE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)data:image/[a-z0-9.+-]+;base64,[a-z0-9+/=_\r\n-]{8,}").expect("data image regex")
});
static RE_URL_USERINFO: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)((?:https?|socks5h?)://)([^:@/\s]+):([^@/\s]+)@").expect("userinfo regex")
});
static RE_URL_QUERY_SECRET: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)([?&](?:key|api[_-]?key|token|access[_-]?token|refresh[_-]?token|id[_-]?token|oauth[_-]?token|auth|auth[_-]?token|sig|signature|secret|password|passwd|session|session[_-]?id|cookie)=)[^&\s"'<>]+"#,
    )
    .expect("query secret regex")
});
static RE_API_TOKENS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)(?:\bsk-(?:proj-|ant-|live-|test-)?[a-z0-9._-]{6,}|\bAIza[a-z0-9_-]{16,}|\bya29\.[a-z0-9._-]{12,}|\bgh[pousr]_[a-z0-9_]{12,}|\bxox[baprs]-[a-z0-9-]{10,}|\beyJ[a-z0-9_-]{8,}\.[a-z0-9_-]{8,}\.[a-z0-9_-]{6,}|\b(?:Bearer|Basic)[ \t]+[a-z0-9._~+/=-]{6,})",
    )
    .expect("api tokens regex")
});
static RE_HEADER_KV_SECRETS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)(\b(?:authorization|proxy-authorization|cookie|set-cookie|x-api-key|api[_-]?key|access[_-]?token|refresh[_-]?token|id[_-]?token|oauth[_-]?token|session[_-]?token|client[_-]?secret|password|private[_-]?key)\b["']?\s*[:=]\s*)(?:"[^"]*"|'[^']*'|[^\s,;&"}\]]+)"#,
    )
    .expect("kv secret regex")
});
static RE_PROVIDER_IDS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"\b(?:resp|msg|req|batch|asst|thread|run)_[A-Za-z0-9_-]{8,}\b|\b(?:chatcmpl|file)-[A-Za-z0-9_-]{6,}\b",
    )
    .expect("provider ids regex")
});
static RE_UUID: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b")
        .expect("uuid regex")
});
static RE_LOCAL_PATHS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)(?:/Users/[^/\s"'<>]+|/home/[^/\s"'<>]+|[A-Za-z]:\\Users\\[^\\\s"'<>]+|[A-Za-z]:/Users/[^/\s"'<>]+|/private/var/folders/[^\s"'<>]+)"#,
    )
    .expect("local path regex")
});
static RE_LONG_BASE64: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"[A-Za-z0-9+/=_-]{160,}").expect("long base64 regex")
});

/// 严格清洗文本中的凭据、Cookie、OAuth Token、URL 密钥参数、本地路径、图片 Base64、HTML 页及原始 ID。
pub fn sanitize_text_strict(raw: &str, max_chars: usize) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if RE_HTML.is_match(trimmed) {
        return "[redacted_html_page]".to_owned();
    }
    let single_line: String = trimmed
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();

    let s = RE_DATA_IMAGE.replace_all(&single_line, "[redacted_image]");
    let s = RE_URL_USERINFO.replace_all(&s, "$1[redacted]:[redacted]@");
    let s = RE_URL_QUERY_SECRET.replace_all(&s, "$1[redacted]");
    let s = RE_HEADER_KV_SECRETS.replace_all(&s, "$1[redacted]");
    let s = RE_API_TOKENS.replace_all(&s, "[redacted_secret]");
    let s = RE_PROVIDER_IDS.replace_all(&s, "[redacted_id]");
    let s = RE_UUID.replace_all(&s, "[redacted_id]");
    let s = RE_LOCAL_PATHS.replace_all(&s, "[redacted_path]");
    let s = RE_LONG_BASE64.replace_all(&s, "[redacted_blob]");

    let cleaned = s.trim();
    if max_chars > 0 && cleaned.chars().count() > max_chars {
        let mut out: String = cleaned.chars().take(max_chars).collect();
        out.push('…');
        out
    } else {
        cleaned.to_owned()
    }
}

/// 同一份导出报告内的稳定匿名化器：
/// 将原始会话 ID、请求 ID、作用域与端点映射为可关联但不可逆的短句柄（如 `session_01`、`req_001`）。
#[derive(Default)]
pub struct ReportAnonymizer {
    sessions: HashMap<String, String>,
    requests: HashMap<String, String>,
    scopes: HashMap<String, String>,
    endpoints: HashMap<String, String>,
    providers: HashMap<String, String>,
}

fn is_anonymized_prefixed_digits(s: &str, prefix: &str) -> bool {
    s.strip_prefix(prefix)
        .is_some_and(|rest| !rest.is_empty() && rest.chars().all(|c| c.is_ascii_digit()))
}

impl ReportAnonymizer {
    pub fn new() -> Self {
        Self::default()
    }

    /// 将任意（含旧版明文或已哈希）会话标识映射为报告内稳定匿名句柄 `session_01`（幂等）。
    pub fn session(&mut self, raw: &str) -> String {
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed == "anon" || trimmed == "未命名" {
            return "anon".to_owned();
        }
        if is_anonymized_prefixed_digits(trimmed, "session_") {
            return trimmed.to_owned();
        }
        // 先归一化为统一指纹，确保旧版明文 session 与新版 sess:xxx 若同源也能稳定归并
        let canonical = redact_session_id_for_storage(trimmed);
        if let Some(existing) = self.sessions.get(&canonical) {
            return existing.clone();
        }
        let handle = format!("session_{:02}", self.sessions.len() + 1);
        self.sessions.insert(canonical, handle.clone());
        handle
    }

    /// 将请求 UUID/ID 映射为报告内稳定匿名句柄 `req_001`（幂等）。
    pub fn request(&mut self, raw: &str) -> String {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return "req_000".to_owned();
        }
        if is_anonymized_prefixed_digits(trimmed, "req_") {
            return trimmed.to_owned();
        }
        if let Some(existing) = self.requests.get(trimmed) {
            return existing.clone();
        }
        let handle = format!("req_{:03}", self.requests.len() + 1);
        self.requests.insert(trimmed.to_owned(), handle.clone());
        handle
    }

    /// 匿名化能力作用域/文件授权作用域，保留协议信息但不泄露原端点路径或凭据哈希（幂等）。
    pub fn scope(&mut self, raw: &str) -> String {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return String::new();
        }
        if let Some(rest) = trimmed.strip_prefix("scope_") {
            let head = rest.split(':').next().unwrap_or("");
            if !head.is_empty() && head.chars().all(|c| c.is_ascii_digit()) {
                return trimmed.to_owned();
            }
        }
        let digest = short_sha256(trimmed.as_bytes(), 12);
        if let Some(existing) = self.scopes.get(&digest) {
            return existing.clone();
        }
        let proto = trimmed
            .split('|')
            .find_map(|part| part.strip_prefix("proto="))
            .filter(|s| !s.is_empty());
        let idx = self.scopes.len() + 1;
        let handle = match proto {
            Some(p) => format!("scope_{idx:02}:{p}"),
            None => format!("scope_{idx:02}"),
        };
        self.scopes.insert(digest, handle.clone());
        handle
    }

    /// 匿名化端点 Origin（保留 scheme，屏蔽个人中转站域名或内网地址，幂等）。
    pub fn endpoint_origin(&mut self, raw: &str) -> String {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return String::new();
        }
        if trimmed.ends_with(".redacted") && trimmed.contains("://endpoint_") {
            return trimmed.to_owned();
        }
        if let Some(existing) = self.endpoints.get(trimmed) {
            return existing.clone();
        }
        let scheme = url::Url::parse(trimmed)
            .ok()
            .map(|u| u.scheme().to_owned())
            .unwrap_or_else(|| "https".to_owned());
        let handle = format!("{scheme}://endpoint_{:02}.redacted", self.endpoints.len() + 1);
        self.endpoints.insert(trimmed.to_owned(), handle.clone());
        handle
    }

    /// 匿名化内部 provider_id（保留关联能力，不泄露内部 UUID 或含密钥命名的 ID，幂等）。
    pub fn provider_id(&mut self, raw: &str) -> String {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return "provider_00".to_owned();
        }
        if is_anonymized_prefixed_digits(trimmed, "provider_") {
            return trimmed.to_owned();
        }
        if let Some(existing) = self.providers.get(trimmed) {
            return existing.clone();
        }
        let handle = format!("provider_{:02}", self.providers.len() + 1);
        self.providers.insert(trimmed.to_owned(), handle.clone());
        handle
    }
}

/// 严禁出现在任何诊断导出 JSON 中的敏感内容键名（小写+连字符归一化比较）。
fn is_forbidden_content_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase().replace('_', "-");
    matches!(
        lower.as_str(),
        "prompt"
            | "prompts"
            | "messages"
            | "system-prompt"
            | "instructions"
            | "reply"
            | "completion"
            | "response-body"
            | "raw-body"
            | "request-body"
            | "image-url"
            | "b64-json"
            | "base64"
            | "file-content"
            | "file-body"
            | "authorization"
            | "proxy-authorization"
            | "cookie"
            | "set-cookie"
            | "api-key"
            | "apikey"
            | "access-token"
            | "refresh-token"
            | "id-token"
            | "oauth-token"
            | "session-token"
            | "client-secret"
            | "private-key"
            | "password"
            | "credentials"
            | "secret"
            | "upstream-raw-error"
    )
}

/// 递归清洗诊断导出 JSON：处理嵌套对象、数组、嵌套 JSON 字符串及全部敏感字段。
pub fn sanitize_diagnostic_value(value: &mut Value, anon: &mut ReportAnonymizer) {
    match value {
        Value::Object(map) => {
            let keys: Vec<String> = map.keys().cloned().collect();
            for key in keys {
                if is_forbidden_content_key(&key) {
                    map.insert(key, Value::String("[redacted]".to_owned()));
                    continue;
                }
                match key.as_str() {
                    "sessionId" | "session_id" => {
                        if let Some(s) = map.get(&key).and_then(Value::as_str).map(str::to_owned) {
                            map.insert(key, Value::String(anon.session(&s)));
                        }
                    }
                    "requestId" | "request_id" => {
                        if let Some(s) = map.get(&key).and_then(Value::as_str).map(str::to_owned) {
                            map.insert(key, Value::String(anon.request(&s)));
                        }
                    }
                    "providerId" | "provider_id" => {
                        if let Some(s) = map.get(&key).and_then(Value::as_str).map(str::to_owned) {
                            map.insert(key, Value::String(anon.provider_id(&s)));
                        }
                    }
                    "scopeKey" | "scope_key" | "authEndpointScope" | "auth_endpoint_scope" => {
                        if let Some(s) = map.get(&key).and_then(Value::as_str).map(str::to_owned) {
                            map.insert(key, Value::String(anon.scope(&s)));
                        }
                    }
                    "authorizedFileScopes" | "authorized_file_scopes" => {
                        if let Some(arr) = map.get_mut(&key).and_then(Value::as_array_mut) {
                            for item in arr.iter_mut() {
                                if let Some(s) = item.as_str().map(str::to_owned) {
                                    *item = Value::String(anon.scope(&s));
                                }
                            }
                        }
                    }
                    "endpointOrigin" | "endpoint_origin" => {
                        if let Some(s) = map.get(&key).and_then(Value::as_str).map(str::to_owned) {
                            map.insert(key, Value::String(anon.endpoint_origin(&s)));
                        }
                    }
                    "basePath" | "base_path" => {
                        if let Some(s) = map.get(&key).and_then(Value::as_str).map(str::to_owned) {
                            // 仅保留常见安全前缀，避免自定义路径中携带私密 Token
                            let safe = match s.as_str() {
                                "/" | "/v1" | "/v1beta" | "/v1alpha" | "/api/v1" => s,
                                _ => "/[redacted_path]".to_owned(),
                            };
                            map.insert(key, Value::String(safe));
                        }
                    }
                    "diagnosticsJson" => {
                        if let Some(raw_str) =
                            map.get(&key).and_then(Value::as_str).map(str::to_owned)
                        {
                            let parsed = serde_json::from_str::<Value>(&raw_str)
                                .ok()
                                .map(|mut inner| {
                                    sanitize_diagnostic_value(&mut inner, anon);
                                    inner
                                });
                            map.remove(&key);
                            if let Some(clean_diag) = parsed {
                                map.insert("diagnostics".into(), clean_diag);
                            }
                        } else {
                            map.remove(&key);
                        }
                    }
                    _ => {
                        if let Some(child) = map.get_mut(&key) {
                            sanitize_diagnostic_value(child, anon);
                        }
                    }
                }
            }
        }
        Value::Array(items) => {
            for item in items.iter_mut() {
                sanitize_diagnostic_value(item, anon);
            }
        }
        Value::String(text) => {
            // 若字段本身是嵌套 JSON 字符串（如旧表存的异常 JSON），先解包清洗再回写或文本脱敏
            let trimmed = text.trim();
            if (trimmed.starts_with('{') && trimmed.ends_with('}'))
                || (trimmed.starts_with('[') && trimmed.ends_with(']'))
            {
                if let Ok(mut nested) = serde_json::from_str::<Value>(trimmed) {
                    sanitize_diagnostic_value(&mut nested, anon);
                    *text = serde_json::to_string(&nested)
                        .unwrap_or_else(|_| sanitize_text_strict(trimmed, 240));
                    return;
                }
            }
            *text = sanitize_text_strict(text, 280);
        }
        _ => {}
    }
}

/// 专门清洗排行榜/topSpender 中的 session 条目（确保旧版明文 session_id 经同一匿名化器处理）。
pub fn sanitize_session_ranking_entry(entry: &mut Value, anon: &mut ReportAnonymizer) {
    let Some(obj) = entry.as_object_mut() else {
        return;
    };
    let raw = obj
        .get("key")
        .or_else(|| obj.get("label"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let safe = anon.session(&raw);
    obj.insert("key".into(), Value::String(safe.clone()));
    obj.insert("label".into(), Value::String(safe));
    sanitize_diagnostic_value(entry, anon);
}

/// 清洗告警文案中可能出现的会话指纹、路径、密钥或原始 ID。
pub fn sanitize_alert_entry(entry: &mut Value, anon: &mut ReportAnonymizer) {
    if let Some(obj) = entry.as_object_mut() {
        if let Some(kind) = obj.get("kind").and_then(Value::as_str).map(str::to_owned) {
            if let Some(rest) = kind.strip_prefix("session:") {
                let safe = anon.session(rest);
                obj.insert("kind".into(), Value::String(format!("session:{safe}")));
            } else if let Some(rest) = kind.strip_prefix("single:") {
                let safe = anon.provider_id(rest);
                obj.insert("kind".into(), Value::String(format!("single:{safe}")));
            }
        }
        if let Some(detail) = obj.get("detail").and_then(Value::as_str).map(str::to_owned) {
            // 将 detail 中出现的 `sess:xxxxxxxxxxxx` 同步替换为报告内匿名句柄
            let mut updated = detail;
            static RE_SESS_HASH: LazyLock<Regex> =
                LazyLock::new(|| Regex::new(r"\bsess:[0-9a-f]{12}\b").expect("sess regex"));
            let matches: Vec<String> = RE_SESS_HASH
                .find_iter(&updated)
                .map(|m| m.as_str().to_owned())
                .collect();
            for m in matches {
                let handle = anon.session(&m);
                updated = updated.replace(&m, &handle);
            }
            obj.insert("detail".into(), Value::String(sanitize_text_strict(&updated, 280)));
        }
    }
    sanitize_diagnostic_value(entry, anon);
}

/// 清洗 CSV 导出内容（按行脱敏凭据、Cookie、OAuth Token、URL 查询参数与本地私人路径）。
pub fn sanitize_csv_export(csv: &str) -> String {
    csv.lines()
        .map(|line| {
            let s = RE_DATA_IMAGE.replace_all(line, "[redacted_image]");
            let s = RE_URL_USERINFO.replace_all(&s, "$1[redacted]:[redacted]@");
            let s = RE_URL_QUERY_SECRET.replace_all(&s, "$1[redacted]");
            let s = RE_HEADER_KV_SECRETS.replace_all(&s, "$1[redacted]");
            let s = RE_API_TOKENS.replace_all(&s, "[redacted_secret]");
            let s = RE_LOCAL_PATHS.replace_all(&s, "[redacted_path]");
            s.into_owned()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// 对模型鉴真导出 JSON 做二次隐私兜底清洗（保留鉴真结构与结论，严禁泄露密钥/Cookie/OAuth/本地路径/查询密钥/Base64 大图）。
pub fn sanitize_authenticity_export_value(value: &mut Value) {
    match value {
        Value::Object(map) => {
            let keys: Vec<String> = map.keys().cloned().collect();
            for key in keys {
                let lower = key.to_ascii_lowercase().replace('_', "-");
                if matches!(
                    lower.as_str(),
                    "authorization"
                        | "proxy-authorization"
                        | "cookie"
                        | "set-cookie"
                        | "api-key"
                        | "apikey"
                        | "access-token"
                        | "refresh-token"
                        | "oauth-token"
                        | "client-secret"
                        | "password"
                        | "private-key"
                ) {
                    map.insert(key, Value::String("[已脱敏]".to_owned()));
                    continue;
                }
                if let Some(child) = map.get_mut(&key) {
                    sanitize_authenticity_export_value(child);
                }
            }
        }
        Value::Array(items) => {
            for item in items.iter_mut() {
                sanitize_authenticity_export_value(item);
            }
        }
        Value::String(text) => {
            let s = RE_DATA_IMAGE.replace_all(text, "[已脱敏]");
            let s = RE_URL_USERINFO.replace_all(&s, "$1[已脱敏]:[已脱敏]@");
            let s = RE_URL_QUERY_SECRET.replace_all(&s, "$1[已脱敏]");
            let s = RE_HEADER_KV_SECRETS.replace_all(&s, "$1[已脱敏]");
            let s = RE_API_TOKENS.replace_all(&s, "[已脱敏]");
            let s = RE_LOCAL_PATHS.replace_all(&s, "[已脱敏]");
            let s = RE_LONG_BASE64.replace_all(&s, "[已脱敏]");
            *text = s.into_owned();
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn sanitize_text_strict_strips_all_secret_and_private_classes() {
        let samples = [
            ("Bearer sk-proj-supersecret987654", "sk-proj-supersecret987654"),
            ("Cookie: session_id=abc123xyz987; theme=dark", "abc123xyz987"),
            ("OAuth ya29.a0AfH6SMBx99999999999999", "ya29.a0AfH6SMBx99999999999999"),
            ("JWT eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U", "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9"),
            ("https://api.example.com/v1?key=AIzaSySecretKey1234567890&foo=1", "AIzaSySecretKey1234567890"),
            ("https://alice:hunter2@proxy.local:7890/v1", "hunter2"),
            ("failed at /Users/alice/Desktop/secret.png", "/Users/alice"),
            (r"C:\Users\alice\Documents\key.txt", r"C:\Users\alice"),
            ("resp_07ed52cf35aa9e80016b25f336d55087 and file-abcdef123456", "resp_07ed52cf35aa9e80016b25f336d55087"),
            ("data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJ", "iVBORw0KGgo"),
            ("<!DOCTYPE html><html><title>private-relay.com 502</title></html>", "private-relay.com"),
        ];
        for (input, forbidden) in samples {
            let out = sanitize_text_strict(input, 300);
            assert!(
                !out.contains(forbidden),
                "leaked `{forbidden}` from `{input}` -> `{out}`"
            );
        }
    }

    #[test]
    fn report_anonymizer_preserves_correlation_without_leaking_raw_ids() {
        let mut anon = ReportAnonymizer::new();
        let a1 = anon.session("legacy-raw-conversation-id-alice");
        let a2 = anon.session(&redact_session_id_for_storage("legacy-raw-conversation-id-alice"));
        let b1 = anon.session("legacy-raw-conversation-id-bob");
        assert_eq!(a1, "session_01");
        assert_eq!(a2, "session_01", "raw and hashed forms of same session must correlate");
        assert_eq!(b1, "session_02");
        assert!(!a1.contains("alice"));
    }

    #[test]
    fn sanitize_diagnostic_value_scrubs_nested_json_and_forbidden_keys() {
        let mut anon = ReportAnonymizer::new();
        let mut doc = json!({
            "requestId": "550e8400-e29b-41d4-a716-446655440000",
            "sessionId": "raw-user-session-zxa-001",
            "scopeKey": "p=gpt1|o=https://secret-relay.example|bp=/v1/private|a=abcdef1234567890|proto=openai_responses",
            "prompt": "My secret source code",
            "diagnosticsJson": r#"[{"summary":"HTTP 502 Cookie: sid=xyz999 /Users/alice/code.rs","raw_body":"sk-secret123456"}]"#,
        });
        sanitize_diagnostic_value(&mut doc, &mut anon);
        let dumped = serde_json::to_string(&doc).unwrap();
        for forbidden in [
            "550e8400-e29b-41d4-a716-446655440000",
            "raw-user-session-zxa-001",
            "secret-relay.example",
            "abcdef1234567890",
            "My secret source code",
            "xyz999",
            "/Users/alice",
            "sk-secret123456",
        ] {
            assert!(!dumped.contains(forbidden), "leaked `{forbidden}` in `{dumped}`");
        }
        assert_eq!(doc["requestId"], "req_001");
        assert_eq!(doc["sessionId"], "session_01");
        assert!(doc["scopeKey"].as_str().unwrap().contains("openai_responses"));
    }
}
