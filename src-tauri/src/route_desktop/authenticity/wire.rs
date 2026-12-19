use super::{
    probes::{request_body, Probe},
    Family,
};
use crate::route_desktop::{upstream, Line};
use base64::{
    engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD},
    Engine,
};
use reqwest::{header, Client};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::LazyLock,
    time::{Duration, Instant},
};
use url::Url;

const BODY_LIMIT: usize = 1024 * 1024;
const FRAME_PREVIEW: usize = 12;
const ERROR_PREVIEW_CHARS: usize = 300;

fn clip(text: &str, limit: usize) -> String {
    match text.char_indices().nth(limit) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_owned(),
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Wire {
    Chat,
    Responses,
    Messages,
    Gemini,
}

impl Wire {
    fn for_line(line: &Line) -> Result<Self, String> {
        match line.format.as_str() {
            "openai_chat" => Ok(Self::Chat),
            "openai_responses" => Ok(Self::Responses),
            "anthropic" => Ok(Self::Messages),
            "gemini_native" => Ok(Self::Gemini),
            _ => Err("所选线路的协议不支持鉴真。".into()),
        }
    }

    fn resource(self) -> &'static str {
        match self {
            Self::Chat => "/chat/completions",
            Self::Responses => "/responses",
            Self::Messages => "/messages",
            Self::Gemini => "/models",
        }
    }

    fn url(self, base: &Url, model: &str, stream: bool) -> Result<Url, String> {
        let mut target = base.clone();
        let original = base.path().trim_end_matches('/');
        let root = upstream::base_path(original);
        let path = if self == Self::Gemini {
            let model = model.strip_prefix("models/").unwrap_or(model);
            if model.is_empty()
                || !model
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
            {
                return Err("Gemini 原生探针需要有效的模型 ID。".into());
            }
            let version = if ["/v1", "/v1beta", "/v1alpha"]
                .iter()
                .any(|v| root.ends_with(v))
            {
                ""
            } else {
                "/v1beta"
            };
            let method = if stream {
                "streamGenerateContent"
            } else {
                "generateContent"
            };
            if stream {
                target.query_pairs_mut().append_pair("alt", "sse");
            }
            format!("{root}{version}/models/{model}:{method}")
        } else if original.ends_with(self.resource()) {
            original.to_owned()
        } else if let Some(prefix) = root
            .strip_suffix("/v1beta")
            .or_else(|| root.strip_suffix("/v1alpha"))
        {
            format!("{prefix}/v1{}", self.resource())
        } else if root != original || root.ends_with("/v1") {
            format!("{root}{}", self.resource())
        } else {
            format!("{original}/v1{}", self.resource())
        };
        target.set_path(&path);
        Ok(target)
    }

    fn id_prefix(self) -> Option<&'static str> {
        match self {
            Self::Chat => Some("chatcmpl-"),
            Self::Responses => Some("resp_"),
            Self::Messages => Some("msg_"),
            Self::Gemini => None,
        }
    }
}

pub(crate) struct Redactor(Vec<String>);

impl Redactor {
    pub fn new(key: &str) -> Self {
        let mut forms = Vec::new();
        if !key.is_empty() {
            forms.push(key.to_owned());
            forms.push(url::form_urlencoded::byte_serialize(key.as_bytes()).collect());
            let all_percent_encoded = key.bytes().map(|b| format!("%{b:02X}")).collect::<String>();
            forms.push(all_percent_encoded.to_ascii_lowercase());
            forms.push(all_percent_encoded);
            forms.push(STANDARD.encode(key));
            forms.push(URL_SAFE_NO_PAD.encode(key));
        }
        forms.sort_by_key(|form| (std::cmp::Reverse(form.len()), form.clone()));
        forms.dedup();
        Self(forms)
    }

    pub fn text(&self, text: &str) -> String {
        static SECRET: LazyLock<regex::Regex> = LazyLock::new(|| {
            regex::Regex::new(
            r#"(?i)(?:\bsk-[a-z0-9_-]{6,}|\bAIza[a-z0-9_-]{20,}|\bBearer[ \t]+[a-z0-9._~+/-]{6,}|\b(?:x-api-key|api[_-]?key|access[_-]token|auth[_-]token|authorization|password)(?:"|')?\s*[:=]\s*(?:"[^"]+"|'[^']+'|[^\s,;&"}\\]+))"#
        ).expect("credential patterns")
        });
        let mut safe = text.to_owned();
        for key in &self.0 {
            safe = safe.replace(key, "\u{fffc}");
        }
        SECRET
            .replace_all(&safe, "[已脱敏]")
            .replace('\u{fffc}', "[已脱敏]")
    }

    fn contains_key(&self, text: &str) -> bool {
        self.0.iter().any(|key| text.contains(key))
    }

    pub fn preview(&self, text: &str, limit: usize) -> String {
        clip(&self.text(text), limit)
    }

    fn value(&self, value: &Value) -> Value {
        match value {
            Value::String(text) => json!(self.preview(text, 1500)),
            Value::Array(values) => Value::Array(
                values
                    .iter()
                    .take(24)
                    .map(|value| self.value(value))
                    .collect(),
            ),
            Value::Object(fields) => Value::Object(
                fields
                    .iter()
                    .take(48)
                    .map(|(key, value)| {
                        let name = key.to_ascii_lowercase().replace('_', "-");
                        let sensitive = matches!(
                            name.as_str(),
                            "authorization"
                                | "proxy-authorization"
                                | "key"
                                | "token"
                                | "cookie"
                                | "set-cookie"
                                | "password"
                                | "credentials"
                                | "secret"
                        ) || [
                            "api-key",
                            "access-token",
                            "refresh-token",
                            "auth-token",
                            "client-secret",
                            "session-token",
                            "subscription-key",
                        ]
                        .iter()
                        .any(|part| name.contains(part));
                        let hidden = matches!(
                            name.as_str(),
                            "signature"
                                | "thoughtsignature"
                                | "thinking"
                                | "reasoning-content"
                                | "encrypted-content"
                        );
                        let safe = if sensitive
                            || (hidden && value.is_string())
                            || (name == "text" && fields.get("thought") == Some(&Value::Bool(true)))
                        {
                            json!("[已脱敏]")
                        } else {
                            self.value(value)
                        };
                        (self.preview(key, 128), safe)
                    })
                    .collect(),
            ),
            _ => value.clone(),
        }
    }

    fn headers(&self, headers: &header::HeaderMap) -> BTreeMap<String, String> {
        headers
            .iter()
            .filter_map(|(name, value)| {
                let name = name.as_str();
                if matches!(
                    name,
                    "content-type"
                        | "request-id"
                        | "x-request-id"
                        | "x-goog-request-id"
                        | "retry-after"
                ) || name.starts_with("anthropic-")
                    || name.starts_with("openai-")
                {
                    let value = self.value(&json!({name:value.to_str().unwrap_or("[二进制]")}));
                    return value.as_object()?.iter().next().and_then(|(name, v)| {
                        v.as_str().map(|text| (name.clone(), text.to_owned()))
                    });
                }
                None
            })
            .collect()
    }
}

pub(super) struct Target {
    pub line: Line,
    pub configured_wire: Wire,
    pub wire: Wire,
    origin: Url,
    http: Client,
}

impl Target {
    pub fn new(line: Line, protocol: Option<Wire>) -> Result<Self, String> {
        let origin = upstream::parse_base_url(&line.endpoint)?;
        let configured_wire = Wire::for_line(&line)?;
        let wire = protocol.unwrap_or(configured_wire);
        wire.url(&origin, &line.model, false)?;
        let http = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .user_agent(concat!("Zrouter/", env!("CARGO_PKG_VERSION")))
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(
                line.timeout.unwrap_or(65).clamp(1, 180).into(),
            ))
            .build()
            .map_err(|_| "无法创建鉴真直连客户端。")?;
        Ok(Self {
            line,
            configured_wire,
            wire,
            origin,
            http,
        })
    }

    pub async fn guard(&self, address: &str, port: u16) -> Result<(), String> {
        tokio::time::timeout(
            Duration::from_secs(5),
            crate::proxy::upstream_guard::reject_self_forwarding(
                self.origin.as_str(),
                address,
                port,
            ),
        )
        .await
        .map_err(|_| "检查鉴真地址超时。")?
        .map_err(|_| "鉴真地址指向 Zrouter 本地监听，请填写上游地址。".into())
    }

    pub async fn send(&self, family: Family, probe: &Probe, redact: &Redactor) -> Observation {
        let clock = Instant::now();
        let wire = self.wire;
        let body = request_body(wire, &self.line.model, family, probe);
        let mut seen = Observation::new(wire, probe, redact.value(&body));
        let stream = probe.stream(wire);
        let url = match wire.url(&self.origin, &self.line.model, stream) {
            Ok(url) => url,
            Err(_) => {
                seen.exchange.error = Some("模型 ID 无法用于该原生 API".into());
                return seen;
            }
        };
        seen.exchange.path = Some(redact.preview(url.path(), 360));
        seen.exchange.request_url = Some(redact.text(url.as_str()));
        let method = self.http.post(url).json(&body).header(
            header::ACCEPT,
            if stream {
                "text/event-stream"
            } else {
                "application/json"
            },
        );
        let (auth, label) = match wire {
            Wire::Chat | Wire::Responses => (upstream::Auth::Bearer, "Bearer"),
            Wire::Gemini => (upstream::Auth::GeminiKey, "x-goog-api-key"),
            Wire::Messages => (upstream::Auth::AnthropicKey, "x-api-key"),
        };
        seen.exchange.auth = Some(label);
        let method = auth.apply(method, &self.line.key);
        let mut response = match method.send().await {
            Ok(response) => response,
            Err(error) => {
                seen.exchange.error = Some(
                    if error.is_timeout() {
                        "直连请求超时"
                    } else {
                        "无法连接所选线路"
                    }
                    .into(),
                );
                seen.exchange.elapsed_ms = millis(clock);
                return seen;
            }
        };
        let status = response.status();
        seen.exchange.status = Some(status.as_u16());
        seen.exchange.rate_limited = status.as_u16() == 429;
        seen.exchange.optional_rejected =
            probe.optional() && matches!(status.as_u16(), 400 | 403 | 422);
        seen.has_anthropic_headers = response
            .headers()
            .keys()
            .any(|name| name.as_str().starts_with("anthropic-"));
        seen.exchange.headers = redact.headers(response.headers());
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        seen.exchange.sse = content_type
            .split(';')
            .next()
            .is_some_and(|t| t.trim().eq_ignore_ascii_case("text/event-stream"));
        let mut raw = Vec::new();
        let mut decoder = Sse::default();
        loop {
            let chunk = match response.chunk().await {
                Ok(Some(chunk)) => chunk,
                Ok(None) => break,
                Err(_) => {
                    seen.exchange.error = Some("响应体读取超时或中断".into());
                    break;
                }
            };
            let available = BODY_LIMIT - raw.len();
            let part = &chunk[..chunk.len().min(available)];
            if seen.exchange.sse {
                decoder.feed(part, &mut seen, millis(clock));
            }
            raw.extend_from_slice(part);
            if chunk.len() > available {
                seen.exchange.error = Some("响应超过 1 MiB 上限".into());
                break;
            }
            if seen.exchange.sse && wire == Wire::Responses && seen.ended {
                break;
            }
        }
        seen.exchange.elapsed_ms = millis(clock);
        let mut omitted_sse = false;
        let mut fallback = None;
        if seen.exchange.sse {
            let incomplete = decoder.malformed > 0
                || (!seen.ended && (!decoder.pending.is_empty() || !decoder.data.is_empty()));
            if incomplete {
                seen.exchange
                    .error
                    .get_or_insert_with(|| "SSE 有无法解析或未结束的帧".into());
            }
            // A credential could be split across arbitrary text deltas. Reassemble first,
            // and omit the entire preview when it contains a known credential.
            let joined = format!("{}{}{}", seen.text, seen.thoughts, decoder.joined_strings);
            omitted_sse = redact.contains_key(&joined);
            seen.exchange.response = if omitted_sse {
                json!({"frameCount":decoder.count,"preview":"流式报文含凭据，已省略。"})
            } else {
                json!({"frameCount":decoder.count,"firstFrames":decoder.preview.iter().map(|v| redact.value(v)).collect::<Vec<_>>(),
                    "lastFrame":decoder.last.as_ref().map(|v| redact.value(v)),"done":seen.ended})
            };
            if !status.is_success() && !omitted_sse {
                fallback = decoder
                    .last
                    .as_ref()
                    .map(|frame| clip(&redact.value(frame).to_string(), ERROR_PREVIEW_CHARS));
            }
        } else if let Ok(value) = serde_json::from_slice::<Value>(&raw) {
            seen.read(&value, false, None, 0);
            seen.exchange.response = redact.value(&value);
            if !status.is_success() {
                fallback = Some(clip(
                    &seen.exchange.response.to_string(),
                    ERROR_PREVIEW_CHARS,
                ));
            }
        } else if !raw.is_empty() {
            let body = String::from_utf8_lossy(&raw);
            if status.as_u16() == 200 && rate_limit_message(&body) {
                seen.exchange.rate_limited = true;
                seen.upstream_message = Some(clip(body.trim(), ERROR_PREVIEW_CHARS));
            }
            seen.exchange.response =
                json!({"bodyBytes":raw.len(),"preview":"非 JSON/SSE 响应体已省略。"});
            seen.exchange
                .error
                .get_or_insert_with(|| "响应无法解析为协议报文".into());
        }
        if seen.exchange.rate_limited && status.is_success() {
            seen.upstream_message.get_or_insert_with(|| "上游返回限流错误".into());
        }
        if let Some(message) = seen.upstream_message.take() {
            seen.exchange.error = Some(if omitted_sse && !redact.contains_key(&message) {
                "流式错误正文含凭据，已省略".into()
            } else {
                redact.text(&message)
            });
        } else if !status.is_success() {
            let body = String::from_utf8_lossy(&raw);
            seen.exchange.error = fallback.or_else(|| {
                if omitted_sse {
                    Some("流式错误正文含凭据，已省略".into())
                } else if !body.trim().is_empty() {
                    Some(redact.preview(body.trim(), ERROR_PREVIEW_CHARS))
                } else {
                    seen.exchange
                        .error
                        .take()
                        .or_else(|| Some("上游未返回错误正文".into()))
                }
            });
        }
        seen
    }
}

fn millis(clock: Instant) -> u64 {
    clock.elapsed().as_millis() as u64
}

fn rate_limit_message(text: &str) -> bool {
    let text = text.to_ascii_lowercase().replace(['_', '-'], " " );
    text.contains("concurrency limit exceeded") || text.contains("rate limit")
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Usage {
    pub input: Option<u64>,
    pub reported_input: Option<u64>,
    pub cached: Option<u64>,
    pub output: Option<u64>,
    pub reasoning: Option<u64>,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum ErrorShape {
    OpenAi,
    Anthropic,
    Google,
    Unspecified,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Exchange {
    pub id: &'static str,
    pub label: &'static str,
    pub wire: Wire,
    pub path: Option<String>,
    pub method: &'static str,
    pub request_url: Option<String>,
    pub auth: Option<&'static str>,
    pub request: Value,
    pub response: Value,
    pub headers: BTreeMap<String, String>,
    pub usage: Usage,
    pub status: Option<u16>,
    pub elapsed_ms: u64,
    pub error: Option<String>,
    pub optional_rejected: bool,
    pub rate_limited: bool,
    pub sse: bool,
    pub error_shape: Option<ErrorShape>,
    pub response_wire: Option<Wire>,
}

impl Exchange {
    pub fn error_preview(&self) -> Option<String> {
        self.error
            .as_deref()
            .map(|error| clip(error, ERROR_PREVIEW_CHARS))
    }
}

pub(super) struct Observation {
    pub exchange: Exchange,
    upstream_message: Option<String>,
    pub text: String,
    pub thoughts: String,
    pub model: Option<String>,
    pub id: Option<String>,
    pub fingerprint: Option<String>,
    pub service_tier: Option<String>,
    pub finish: Option<String>,
    pub has_anthropic_headers: bool,
    pub logprob_rows: u32,
    pub thought_block: bool,
    pub signature_valid: bool,
    pub signature_present: bool,
    pub captured_signature: Option<String>,
    pub captured_gemini_call: Option<Value>,
    pub gemini_function: bool,
    pub responses_created: bool,
    pub responses_delta: bool,
    pub responses_completed: bool,
    pub message_start: bool,
    pub ended: bool,
    pub limited: bool,
    pub chunk_sizes: Vec<usize>,
    pub first_delta_ms: Option<u64>,
}

impl Observation {
    fn new(wire: Wire, probe: &Probe, request: Value) -> Self {
        Self {
            exchange: Exchange {
                id: probe.id,
                label: probe.label,
                wire,
                path: None,
                method: "POST",
                request_url: None,
                auth: None,
                request,
                response: Value::Null,
                headers: BTreeMap::new(),
                usage: Usage::default(),
                status: None,
                elapsed_ms: 0,
                error: None,
                optional_rejected: false,
                rate_limited: false,
                sse: false,
                error_shape: None,
                response_wire: None,
            },
            upstream_message: None,
            text: String::new(),
            thoughts: String::new(),
            model: None,
            id: None,
            fingerprint: None,
            service_tier: None,
            finish: None,
            has_anthropic_headers: false,
            logprob_rows: 0,
            thought_block: false,
            signature_valid: false,
            signature_present: false,
            captured_signature: None,
            captured_gemini_call: None,
            gemini_function: false,
            responses_created: false,
            responses_delta: false,
            responses_completed: false,
            message_start: false,
            ended: false,
            limited: false,
            chunk_sizes: Vec::new(),
            first_delta_ms: None,
        }
    }

    pub fn ok(&self) -> bool {
        self.exchange
            .status
            .is_some_and(|s| (200..300).contains(&s))
            && self.exchange.error.is_none()
            && self.exchange.error_shape.is_none()
    }

    #[cfg(test)]
    pub(super) fn for_test(wire: Wire, probe: &Probe, status: u16) -> Self {
        let mut obs = Self::new(wire, probe, Value::Null);
        obs.exchange.status = Some(status);
        obs
    }

    pub fn matching_wire(&self) -> bool {
        self.exchange.response_wire == Some(self.exchange.wire)
    }

    pub fn standard_id(&self) -> bool {
        self.id.as_deref().is_some_and(|id| {
            self.exchange
                .wire
                .id_prefix()
                .is_none_or(|prefix| id.starts_with(prefix) && id.len() > prefix.len())
        })
    }

    pub fn output_rate(&self) -> Option<f64> {
        if !self.ok() {
            return None;
        }
        self.exchange.usage.output.map(|n| {
            (n as f64 * 1000.0 / self.exchange.elapsed_ms.max(1) as f64 * 10.0).round() / 10.0
        })
    }

    fn read(&mut self, value: &Value, sse: bool, event_name: Option<&str>, at_ms: u64) {
        let event = value["type"].as_str().or(event_name).unwrap_or_default();
        let error = value
            .get("error")
            .filter(|field| !field.is_null())
            .or_else(|| {
                value
                    .pointer("/response/error")
                    .filter(|field| !field.is_null())
            });
        if let Some(error) = error {
            let format = if error["status"].is_string() && error["code"].is_number() {
                ErrorShape::Google
            } else if error["type"].is_string()
                && (error.get("param").is_some() || error.get("code").is_some())
            {
                ErrorShape::OpenAi
            } else if event == "error"
                && error["type"].is_string()
                && self.exchange.wire == Wire::Messages
            {
                ErrorShape::Anthropic
            } else {
                ErrorShape::Unspecified
            };
            self.exchange.error_shape = Some(format);
        }
        let failed_event = matches!(event, "response.failed" | "error");
        let rate_limited = self.exchange.status == Some(200)
            && [
                value.as_str(),
                value["message"].as_str(),
                error.and_then(Value::as_str),
                error.and_then(|e| e["message"].as_str()),
                error.and_then(|e| e["type"].as_str()),
                error.and_then(|e| e["code"].as_str()),
            ]
            .into_iter()
            .flatten()
            .any(rate_limit_message);
        self.exchange.rate_limited |= rate_limited;
        if error.is_some()
            || failed_event
            || rate_limited
            || self.exchange.status.is_some_and(|status| status >= 400)
        {
            self.upstream_message = error
                .and_then(|error| error["message"].as_str().or_else(|| error.as_str()))
                .or_else(|| value["message"].as_str())
                .or_else(|| value.as_str())
                .map(str::trim)
                .filter(|message| !message.is_empty())
                .map(str::to_owned)
                .or(self.upstream_message.take());
        }
        if failed_event {
            self.exchange
                .error
                .get_or_insert_with(|| "上游返回错误事件".into());
        }
        let shape = if event.starts_with("response.")
            || value["object"] == "response"
            || value["output"].is_array()
        {
            Some(Wire::Responses)
        } else if event.starts_with("message_")
            || event.starts_with("content_block_")
            || event == "message"
            || value["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("msg_"))
        {
            Some(Wire::Messages)
        } else if value["choices"].is_array()
            || value["object"]
                .as_str()
                .is_some_and(|object| object.starts_with("chat.completion"))
        {
            Some(Wire::Chat)
        } else if value["candidates"].is_array() || value["usageMetadata"].is_object() {
            Some(Wire::Gemini)
        } else {
            None
        };
        if let Some(shape) = shape {
            self.exchange.response_wire.get_or_insert(shape);
        }
        let wire = shape.unwrap_or(self.exchange.wire);
        let data = match (wire, event) {
            (Wire::Responses, _) if sse && value["response"].is_object() => &value["response"],
            (Wire::Messages, "message_start") => &value["message"],
            _ => value,
        };
        if wire == Wire::Gemini {
            capture(&mut self.model, &data["modelVersion"]);
            capture(&mut self.id, &data["responseId"]);
        } else {
            capture(&mut self.model, &data["model"]);
            capture(&mut self.id, &data["id"]);
        }
        capture(&mut self.fingerprint, &data["system_fingerprint"]);
        capture(&mut self.service_tier, &data["service_tier"]);
        self.read_usage(
            wire,
            if wire == Wire::Gemini {
                &data["usageMetadata"]
            } else {
                &data["usage"]
            },
        );

        let before = self.text.len();
        match wire {
            Wire::Chat => {
                if let Some(choice) = first(&data["choices"]) {
                    self.read_finish(&choice["finish_reason"], sse);
                    let body = if sse {
                        &choice["delta"]
                    } else {
                        &choice["message"]
                    };
                    push_text(&mut self.text, &body["content"]);
                    push_text(&mut self.thoughts, &body["reasoning_content"]);
                    self.logprob_rows += list(&choice["logprobs"]["content"])
                        .filter(|row| proper_logprobs(row))
                        .count() as u32;
                }
            }
            Wire::Responses => {
                self.responses_created |= event == "response.created" && data["id"].is_string();
                self.responses_delta |=
                    event == "response.output_text.delta" && value["delta"].is_string();
                self.responses_completed |=
                    event == "response.completed" && data["status"] == "completed";
                if data["status"] == "incomplete" {
                    let reason = &data["incomplete_details"]["reason"];
                    self.limited |= reason == "max_output_tokens";
                    capture(&mut self.finish, reason);
                }
                self.ended |= matches!(
                    event,
                    "response.completed" | "response.incomplete" | "response.failed" | "error"
                );
                if event == "response.output_text.delta" {
                    push_text(&mut self.text, &value["delta"]);
                    self.logprob_rows += list(&value["logprobs"])
                        .filter(|row| proper_logprobs(row))
                        .count() as u32;
                } else if !sse || matches!(event, "response.completed" | "response.incomplete") {
                    let recover_text = self.text.is_empty();
                    let mut rows = 0;
                    for item in list(&data["output"]).filter(|item| item["type"] == "message") {
                        for part in
                            list(&item["content"]).filter(|part| part["type"] == "output_text")
                        {
                            if recover_text {
                                push_text(&mut self.text, &part["text"]);
                            }
                            rows += list(&part["logprobs"])
                                .filter(|row| proper_logprobs(row))
                                .count() as u32;
                        }
                    }
                    self.logprob_rows = self.logprob_rows.max(rows);
                }
            }
            Wire::Messages => {
                self.message_start |= event == "message_start" && data["type"] == "message";
                self.ended |= event == "message_stop";
                self.read_finish(&data["stop_reason"], false);
                self.read_finish(&data["delta"]["stop_reason"], false);
                for part in list(&data["content"])
                    .chain(value.get("content_block"))
                    .chain(value.get("delta"))
                {
                    match part["type"].as_str().unwrap_or_default() {
                        "text" | "text_delta" => push_text(&mut self.text, &part["text"]),
                        "thinking" | "thinking_delta" => {
                            self.thought_block = true;
                            push_text(&mut self.thoughts, &part["thinking"]);
                            self.read_signature(&part["signature"]);
                        }
                        "signature_delta" => self.read_signature(&part["signature"]),
                        _ => {}
                    }
                }
            }
            Wire::Gemini => {
                if let Some(candidate) = first(&data["candidates"]) {
                    self.read_finish(&candidate["finishReason"], sse);
                    for part in list(&candidate["content"]["parts"]) {
                        self.read_signature(&part["thoughtSignature"]);
                        let matched_call = part["functionCall"]["name"] == "record_marker"
                            && part["functionCall"]["args"]["marker"] == "ivory-17";
                        if matched_call {
                            self.captured_gemini_call = Some(part["functionCall"].clone());
                        }
                        self.gemini_function |= matched_call;
                        if part["thought"] == true {
                            push_text(&mut self.thoughts, &part["text"]);
                        } else {
                            push_text(&mut self.text, &part["text"]);
                        }
                    }
                }
            }
        }
        if sse
            && before < self.text.len()
            && (wire != Wire::Responses || event == "response.output_text.delta")
        {
            self.first_delta_ms.get_or_insert(at_ms);
            self.chunk_sizes.push(self.text[before..].chars().count());
        }
    }

    fn read_usage(&mut self, wire: Wire, usage: &Value) {
        let number = |field: &str| usage[field].as_u64().filter(|n| *n <= 10_000_000);
        let (reported_input, cached) = match wire {
            Wire::Chat => (number("prompt_tokens"), usage.pointer("/prompt_tokens_details/cached_tokens").and_then(Value::as_u64)),
            Wire::Responses => (number("input_tokens"), usage.pointer("/input_tokens_details/cached_tokens").and_then(Value::as_u64)),
            Wire::Messages => (number("input_tokens"), number("cache_read_input_tokens")),
            Wire::Gemini => (number("promptTokenCount"), number("cachedContentTokenCount")),
        };
        let (input, output, reasoning) = match wire {
            Wire::Chat => (
                number("prompt_tokens"),
                number("completion_tokens"),
                usage
                    .pointer("/completion_tokens_details/reasoning_tokens")
                    .and_then(Value::as_u64),
            ),
            Wire::Responses => (
                number("input_tokens"),
                number("output_tokens"),
                usage
                    .pointer("/output_tokens_details/reasoning_tokens")
                    .and_then(Value::as_u64),
            ),
            Wire::Messages => (
                number("input_tokens").map(|n| {
                    n + number("cache_creation_input_tokens").unwrap_or(0)
                        + number("cache_read_input_tokens").unwrap_or(0)
                }),
                number("output_tokens"),
                None,
            ),
            Wire::Gemini => {
                let reasoning = number("thoughtsTokenCount");
                (
                    number("promptTokenCount"),
                    number("candidatesTokenCount")
                        .or(reasoning.map(|_| 0))
                        .map(|n| n + reasoning.unwrap_or(0)),
                    reasoning,
                )
            }
        };
        let usage = &mut self.exchange.usage;
        usage.input = input.or(usage.input);
        usage.reported_input = reported_input.or(usage.reported_input);
        usage.cached = cached.filter(|n| *n <= 10_000_000).or(usage.cached);
        usage.output = output.or(usage.output);
        usage.reasoning = reasoning.filter(|n| *n <= 10_000_000).or(usage.reasoning);
    }

    fn read_finish(&mut self, value: &Value, sse: bool) {
        if let Some(reason) = value.as_str() {
            self.limited |= matches!(reason, "length" | "max_tokens" | "MAX_TOKENS");
            self.ended |= sse;
            capture(&mut self.finish, value);
        }
    }

    fn read_signature(&mut self, signature: &Value) {
        if let Some(text) = signature.as_str().filter(|s| !s.is_empty()) {
            self.signature_present = true;
            let valid = [STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD]
                .iter()
                .any(|encoding| encoding.decode(text).is_ok_and(|bytes| bytes.len() >= 16));
            if valid && self.captured_signature.is_none() {
                self.captured_signature = Some(text.to_owned());
            }
            self.signature_valid |= valid;
        }
    }
}

fn proper_logprobs(row: &Value) -> bool {
    let Some(top) = row["top_logprobs"].as_array().filter(|top| top.len() == 2) else {
        return false;
    };
    let log = |part: &Value| {
        part["logprob"]
            .as_f64()
            .filter(|n| n.is_finite() && *n <= 0.0 && *n > -9999.0)
    };
    let (Some(p), Some(a), Some(b)) = (log(row), log(&top[0]), log(&top[1])) else {
        return false;
    };
    let (Some(t1), Some(t2)) = (top[0]["token"].as_str(), top[1]["token"].as_str()) else {
        return false;
    };
    row["token"].is_string() && t1 != t2 && a >= b && p <= a + 0.001 && a.exp() + b.exp() <= 1.001
}

fn capture(field: &mut Option<String>, value: &Value) {
    if let Some(text) = value.as_str().filter(|text| !text.is_empty()) {
        *field = Some(text.to_owned());
    }
}

fn push_text(text: &mut String, value: &Value) {
    if let Some(chunk) = value.as_str() {
        text.push_str(chunk);
    }
}

fn list(value: &Value) -> impl Iterator<Item = &Value> {
    value.as_array().into_iter().flatten()
}

fn first(value: &Value) -> Option<&Value> {
    value.as_array()?.first()
}

#[derive(Default)]
struct Sse {
    pending: Vec<u8>,
    data: Vec<u8>,
    event: Option<String>,
    count: usize,
    malformed: usize,
    preview: Vec<Value>,
    last: Option<Value>,
    joined_strings: String,
}

impl Sse {
    fn feed(&mut self, chunk: &[u8], seen: &mut Observation, at_ms: u64) {
        for part in chunk.split_inclusive(|byte| *byte == b'\n') {
            self.pending.extend_from_slice(part);
            if !part.ends_with(b"\n") {
                continue;
            }
            let line = &self.pending[..self.pending.len() - 1];
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            if let Some(data) = line.strip_prefix(b"data:") {
                if !self.data.is_empty() {
                    self.data.push(b'\n');
                }
                self.data
                    .extend_from_slice(data.strip_prefix(b" ").unwrap_or(data));
            } else if let Some(event) = line.strip_prefix(b"event:") {
                self.event = Some(String::from_utf8_lossy(event).trim().to_owned());
            } else if line.is_empty() {
                let name = self.event.take();
                if !self.data.is_empty() {
                    self.count += 1;
                    if self.data == b"[DONE]" {
                        seen.ended = true;
                    } else if let Ok(value) = serde_json::from_slice::<Value>(&self.data) {
                        append_strings(&value, &mut self.joined_strings);
                        seen.read(&value, true, name.as_deref(), at_ms);
                        let frame = json!({"event":name,"data":value});
                        if self.preview.len() < FRAME_PREVIEW {
                            self.preview.push(frame.clone());
                        }
                        self.last = Some(frame);
                    } else {
                        self.malformed += 1;
                    }
                    self.data.clear();
                }
            }
            self.pending.clear();
        }
    }
}

fn append_strings(value: &Value, joined: &mut String) {
    match value {
        Value::String(s) => joined.push_str(s),
        Value::Object(fields) => fields
            .values()
            .for_each(|field| append_strings(field, joined)),
        Value::Array(items) => items.iter().for_each(|field| append_strings(field, joined)),
        _ => {}
    }
}
