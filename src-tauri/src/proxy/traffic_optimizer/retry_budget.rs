use super::{
    capabilities::{sanitize_reason, CapabilityKind},
    incremental::{is_file_id_rejection, is_incremental_context_rejection},
    wire_compress::is_content_encoding_rejection,
};
use crate::proxy::ProxyError;
use serde::Serialize;
use serde_json::Value;
use std::time::{Duration, Instant};

/// 精细的上游错误分类，用于决定回退、冷却、等待或立即中止。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpstreamErrorClass {
    /// 401 / 403 鉴权或权限/余额错误：走鉴权处理，绝不触发兼容回退
    AuthOrPermission { status: u16 },
    /// 429 限流：遵循 Retry-After 等待提示
    RateLimit { retry_after: Option<Duration> },
    /// 413 请求体过大：禁止盲发更大的正文（如增量回退全量或压缩回退明文）
    PayloadTooLarge,
    /// 400 / 404 / 415 / 422 且明确指向某项上游能力不支持
    CapabilityRejected {
        capability: CapabilityKind,
        status: u16,
        reason: String,
    },
    /// 其它 4xx 普通业务错误：不触发盲目兼容回退
    ClientBusinessError { status: u16, reason: String },
    /// HTTP 400 且正文明确标注 `code: "upstream_error"`（状态码与错误正文语义不一致，非客户端参数错）：
    /// 保留 NonRetryable，不自动盲目重试、不降级压缩能力、不永久熔断，提示用户可手动重试或切线
    UpstreamProcessingError400 { status: u16, reason: String },
    /// 500 / 502 / 503 / 504 上游网关/服务异常：仅允许有限冷却与至多一次安全回退
    TransientGateway { status: u16, reason: String },
    /// 连接断开/重置（未收到完整响应头，需结合重放安全判定）
    ConnectionDropped { ambiguous: bool, reason: String },
    /// 超时（处理结果不明，避免盲目重放造成重复工具执行与重复计费）
    Timeout { ambiguous: bool, reason: String },
    /// 请求已取消
    Cancelled,
}

impl UpstreamErrorClass {
    pub fn label(&self) -> &'static str {
        match self {
            Self::AuthOrPermission { .. } => "auth_or_permission",
            Self::RateLimit { .. } => "rate_limit",
            Self::PayloadTooLarge => "payload_too_large",
            Self::CapabilityRejected { .. } => "capability_rejected",
            Self::ClientBusinessError { .. } => "client_business_error",
            Self::UpstreamProcessingError400 { .. } => "upstream_processing_400",
            Self::TransientGateway { .. } => "transient_gateway",
            Self::ConnectionDropped { .. } => "connection_dropped",
            Self::Timeout { .. } => "timeout",
            Self::Cancelled => "cancelled",
        }
    }
}

/// 脱敏后的单次尝试错误快照（用于全量也失败时保留两次错误供诊断，绝不含密钥/提示词/图片）。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AttemptErrorSnapshot {
    pub stage: String,
    pub status_code: Option<u16>,
    pub error_class: String,
    pub summary: String,
}

/// 结合 HTTP 状态码、错误体和本次启用的特性，精确分类上游错误。
pub fn classify_upstream_error(
    error: &ProxyError,
    used_encoding: Option<&str>,
    used_incremental: bool,
    used_files_api: bool,
    retry_after_header: Option<&str>,
) -> UpstreamErrorClass {
    match error {
        ProxyError::UpstreamError { status, body } => {
            let status = *status;
            let raw_body = body.as_deref().unwrap_or("");
            match status {
                401 | 403 => UpstreamErrorClass::AuthOrPermission { status },
                429 => UpstreamErrorClass::RateLimit {
                    retry_after: parse_retry_after(retry_after_header, raw_body),
                },
                413 => UpstreamErrorClass::PayloadTooLarge,
                400 | 404 | 415 | 422 => {
                    if let Some(enc) = used_encoding {
                        if is_content_encoding_rejection(error) {
                            let cap = if enc.eq_ignore_ascii_case("zstd") {
                                CapabilityKind::Zstd
                            } else {
                                CapabilityKind::Gzip
                            };
                            return UpstreamErrorClass::CapabilityRejected {
                                capability: cap,
                                status,
                                reason: sanitize_error_summary(status, raw_body),
                            };
                        }
                    }
                    if used_files_api && is_file_id_rejection(error) {
                        return UpstreamErrorClass::CapabilityRejected {
                            capability: CapabilityKind::FilesApi,
                            status,
                            reason: sanitize_error_summary(status, raw_body),
                        };
                    }
                    if used_incremental && is_incremental_context_rejection(error) {
                        return UpstreamErrorClass::CapabilityRejected {
                            capability: CapabilityKind::IncrementalContext,
                            status,
                            reason: sanitize_error_summary(status, raw_body),
                        };
                    }
                    if super::network_guard::is_upstream_processing_error_400(status, raw_body) {
                        return UpstreamErrorClass::UpstreamProcessingError400 {
                            status,
                            reason: sanitize_error_summary(status, raw_body),
                        };
                    }
                    UpstreamErrorClass::ClientBusinessError {
                        status,
                        reason: sanitize_error_summary(status, raw_body),
                    }
                }
                500 | 501 | 502 | 503 | 504 => {
                    if status == 501 {
                        if let Some(enc) = used_encoding {
                            let cap = if enc.eq_ignore_ascii_case("zstd") {
                                CapabilityKind::Zstd
                            } else {
                                CapabilityKind::Gzip
                            };
                            return UpstreamErrorClass::CapabilityRejected {
                                capability: cap,
                                status,
                                reason: sanitize_error_summary(status, raw_body),
                            };
                        }
                    }
                    UpstreamErrorClass::TransientGateway {
                        status,
                        reason: sanitize_error_summary(status, raw_body),
                    }
                }
                _ => UpstreamErrorClass::ClientBusinessError {
                    status,
                    reason: sanitize_error_summary(status, raw_body),
                },
            }
        }
        ProxyError::Timeout(msg) => {
            // 连接建立超时前无副作用；读响应/首字节超时说明服务端可能已开始执行
            let lower = msg.to_ascii_lowercase();
            let ambiguous = !lower.contains("connect");
            UpstreamErrorClass::Timeout {
                ambiguous,
                reason: sanitize_reason(msg),
            }
        }
        ProxyError::ForwardFailed(msg) => {
            let lower = msg.to_ascii_lowercase();
            if lower.contains("cancel") || lower.contains("aborted") {
                UpstreamErrorClass::Cancelled
            } else if lower.contains("timeout") || lower.contains("timed out") {
                UpstreamErrorClass::Timeout {
                    ambiguous: !lower.contains("connect"),
                    reason: sanitize_reason(msg),
                }
            } else {
                // 建连阶段（DNS / TCP / TLS / Connect）发生在发送请求体之前，无服务端副作用
                let pre_send = lower.contains("connection refused")
                    || lower.contains("dns")
                    || lower.contains("failed to connect")
                    || lower.contains("client error (connect)")
                    || lower.contains("上游连接失败")
                    || lower.contains("tls")
                    || lower.contains("certificate")
                    || lower.contains("handshake")
                    || lower.contains("network is unreachable")
                    || lower.contains("network is down");
                UpstreamErrorClass::ConnectionDropped {
                    ambiguous: !pre_send,
                    reason: sanitize_reason(msg),
                }
            }
        }
        _ => UpstreamErrorClass::ConnectionDropped {
            ambiguous: true,
            reason: sanitize_reason(&error.to_string()),
        },
    }
}

/// 严格白名单结构化错误摘要：
/// 绝不将上游原始错误正文、提示词片段、HTML title 域名、完整 response/file ID 或本地文件路径写入日志、SQLite 或导出！
pub fn sanitize_error_summary(status: u16, raw_body: &str) -> String {
    let lower = raw_body.to_ascii_lowercase();
    if lower.contains("previous_response_id") || lower.contains("previous response") {
        return format!("HTTP {status}: unsupported previous_response_id");
    }
    if lower.contains("store must be false")
        || lower.contains("store is not supported")
        || lower.contains("store=true")
        || lower.contains("unknown parameter: 'store'")
    {
        return format!("HTTP {status}: unsupported store parameter");
    }
    if lower.contains("no such file")
        || lower.contains("file not found")
        || lower.contains("expired file")
        || lower.contains("file expired")
    {
        return format!("HTTP {status}: file not found or expired");
    }
    if lower.contains("file_id") || lower.contains("invalid file") {
        return format!("HTTP {status}: unsupported file_id reference");
    }
    if status == 415
        || lower.contains("content-encoding")
        || lower.contains("unsupported encoding")
        || lower.contains("decompress")
    {
        return format!("HTTP {status}: unsupported content-encoding");
    }
    if super::network_guard::is_upstream_processing_error_400(status, raw_body) {
        return "HTTP 400: 上游处理失败（具体原因未知，可尝试手动重试或切换备用线路）".to_owned();
    }
    match status {
        400 => "HTTP 400: bad request".to_owned(),
        401 => "HTTP 401: unauthorized".to_owned(),
        403 => "HTTP 403: forbidden or insufficient balance".to_owned(),
        404 => "HTTP 404: endpoint or resource not found".to_owned(),
        413 => "HTTP 413: payload too large".to_owned(),
        422 => "HTTP 422: unprocessable entity".to_owned(),
        429 => "HTTP 429: rate limited".to_owned(),
        500 => "HTTP 500: upstream internal error".to_owned(),
        501 => "HTTP 501: not implemented".to_owned(),
        502 => "HTTP 502: bad gateway".to_owned(),
        503 => "HTTP 503: service unavailable".to_owned(),
        504 => "HTTP 504: gateway timeout".to_owned(),
        _ => format!("HTTP {status}: upstream error"),
    }
}

pub fn parse_retry_after_header(header_val: Option<&str>) -> Option<Duration> {
    parse_retry_after(header_val, "")
}

fn parse_retry_after(header_val: Option<&str>, body: &str) -> Option<Duration> {
    if let Some(raw) = header_val.map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(secs) = raw.parse::<u64>() {
            return Some(Duration::from_secs(secs.min(300)));
        }
        if let Ok(dt) = chrono::DateTime::parse_from_rfc2822(raw) {
            let secs = dt.timestamp().saturating_sub(chrono::Utc::now().timestamp());
            if secs > 0 {
                return Some(Duration::from_secs((secs as u64).min(300)));
            }
        }
    }
    // 尝试从 JSON 体的 retry_after 秒数读取
    if let Ok(val) = serde_json::from_str::<Value>(body) {
        if let Some(secs) = val
            .get("retry_after")
            .or_else(|| val.get("error").and_then(|e| e.get("retry_after")))
            .and_then(Value::as_f64)
        {
            if secs.is_finite() && secs > 0.0 {
                return Some(Duration::from_secs_f64(secs.min(300.0)));
            }
        }
    }
    None
}

/// 检测请求体是否包含待处理或刚返回的工具结果（用于模糊超时/断连时防止重复执行工具）。
pub fn request_contains_tool_execution_context(body: &Value) -> bool {
    if let Some(items) = body.get("input").and_then(Value::as_array) {
        if items.iter().any(|item| {
            matches!(
                item.get("type").and_then(Value::as_str),
                Some("function_call_output" | "custom_tool_call_output" | "computer_call_output")
            )
        }) {
            return true;
        }
    }
    if let Some(msgs) = body.get("messages").and_then(Value::as_array) {
        if msgs.iter().any(|m| {
            m.get("role").and_then(Value::as_str) == Some("tool")
                || m.get("content")
                    .and_then(Value::as_array)
                    .is_some_and(|arr| {
                        arr.iter()
                            .any(|b| b.get("type").and_then(Value::as_str) == Some("tool_result"))
                    })
        }) {
            return true;
        }
    }
    false
}

/// 全链路共享重试预算：首发、文件上传、兼容回退与供应商切换共用次数、截止时间与累计字节预算。
#[derive(Debug, Clone)]
pub struct RequestRetryBudget {
    pub max_total_attempts: usize,
    pub max_total_wire_bytes: u64,
    pub deadline: Option<Instant>,
    pub attempts_used: usize,
    pub wire_bytes_used: u64,
    pub output_started: bool,
    pub cancelled: bool,
    pub has_tool_context: bool,
    pub errors: Vec<AttemptErrorSnapshot>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BudgetDenial {
    Cancelled,
    OutputAlreadyStarted,
    DeadlineExceeded,
    AttemptsExhausted { used: usize, max: usize },
    ByteBudgetExhausted { used: u64, planned: u64, max: u64 },
    PayloadTooLargeForLargerRetry,
    AmbiguousOutcomeForbidsReplay,
}

impl BudgetDenial {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Cancelled => "cancelled",
            Self::OutputAlreadyStarted => "output_already_started",
            Self::DeadlineExceeded => "deadline_exceeded",
            Self::AttemptsExhausted { .. } => "attempts_exhausted",
            Self::ByteBudgetExhausted { .. } => "byte_budget_exhausted",
            Self::PayloadTooLargeForLargerRetry => "payload_too_large_forbids_larger_retry",
            Self::AmbiguousOutcomeForbidsReplay => "ambiguous_outcome_forbids_replay",
        }
    }
}

impl RequestRetryBudget {
    pub fn new(
        max_total_attempts: usize,
        max_total_wire_bytes: u64,
        deadline: Option<Instant>,
        has_tool_context: bool,
    ) -> Self {
        Self {
            max_total_attempts: max_total_attempts.max(1),
            max_total_wire_bytes: max_total_wire_bytes.max(1),
            deadline,
            attempts_used: 0,
            wire_bytes_used: 0,
            output_started: false,
            cancelled: false,
            has_tool_context,
            errors: Vec::new(),
        }
    }

    /// 登记首发或文件上传已实际消耗的字节与次数（首发本身始终允许发出，但会扣减后续重试/回退预算）。
    pub fn charge_initial_or_auxiliary(&mut self, bytes: u64, count_as_attempt: bool) {
        self.wire_bytes_used = self.wire_bytes_used.saturating_add(bytes);
        if count_as_attempt {
            self.attempts_used = self.attempts_used.saturating_add(1);
        }
    }

    /// 检查并扣减文件上传预算（正式纳入统一次数、字节与截止时间管理）。
    pub fn try_consume_file_upload(&mut self, planned_bytes: u64) -> Result<(), BudgetDenial> {
        if self.cancelled {
            return Err(BudgetDenial::Cancelled);
        }
        if self.deadline.is_some_and(|d| Instant::now() >= d) {
            return Err(BudgetDenial::DeadlineExceeded);
        }
        if self.attempts_used >= self.max_total_attempts {
            return Err(BudgetDenial::AttemptsExhausted {
                used: self.attempts_used,
                max: self.max_total_attempts,
            });
        }
        let projected = self.wire_bytes_used.saturating_add(planned_bytes);
        if projected > self.max_total_wire_bytes {
            return Err(BudgetDenial::ByteBudgetExhausted {
                used: self.wire_bytes_used,
                planned: planned_bytes,
                max: self.max_total_wire_bytes,
            });
        }
        self.attempts_used = self.attempts_used.saturating_add(1);
        self.wire_bytes_used = projected;
        Ok(())
    }

    /// 故障转移发往下一供应商前校验：已使用字节 + 本次预计发送量不得超预算，且次数与截止时间均未耗尽。
    pub fn check_next_provider_budget(&self, planned_wire_bytes: u64) -> Result<(), BudgetDenial> {
        if self.cancelled {
            return Err(BudgetDenial::Cancelled);
        }
        if self.output_started {
            return Err(BudgetDenial::OutputAlreadyStarted);
        }
        if self.deadline.is_some_and(|d| Instant::now() >= d) {
            return Err(BudgetDenial::DeadlineExceeded);
        }
        if self.attempts_used >= self.max_total_attempts {
            return Err(BudgetDenial::AttemptsExhausted {
                used: self.attempts_used,
                max: self.max_total_attempts,
            });
        }
        let projected = self.wire_bytes_used.saturating_add(planned_wire_bytes);
        if projected > self.max_total_wire_bytes {
            return Err(BudgetDenial::ByteBudgetExhausted {
                used: self.wire_bytes_used,
                planned: planned_wire_bytes,
                max: self.max_total_wire_bytes,
            });
        }
        Ok(())
    }

    /// 扣减一次故障转移尝试（须先通过 `check_next_provider_budget`）。
    pub fn try_consume_failover(&mut self, planned_wire_bytes: u64) -> Result<(), BudgetDenial> {
        self.check_next_provider_budget(planned_wire_bytes)?;
        self.attempts_used = self.attempts_used.saturating_add(1);
        self.wire_bytes_used = self.wire_bytes_used.saturating_add(planned_wire_bytes);
        Ok(())
    }

    /// 检查是否允许安全重放（兼容回退或故障转移），并在放行时扣减统一预算。
    pub fn try_consume_replay(
        &mut self,
        err_class: &UpstreamErrorClass,
        prev_wire_bytes: u64,
        planned_wire_bytes: u64,
        allow_ambiguous_compat_fallback: bool,
    ) -> Result<(), BudgetDenial> {
        if self.cancelled {
            return Err(BudgetDenial::Cancelled);
        }
        if self.output_started {
            return Err(BudgetDenial::OutputAlreadyStarted);
        }
        if self.deadline.is_some_and(|d| Instant::now() >= d) {
            return Err(BudgetDenial::DeadlineExceeded);
        }
        match err_class {
            UpstreamErrorClass::Cancelled => return Err(BudgetDenial::Cancelled),
            UpstreamErrorClass::PayloadTooLarge => {
                if planned_wire_bytes >= prev_wire_bytes {
                    return Err(BudgetDenial::PayloadTooLargeForLargerRetry);
                }
            }
            UpstreamErrorClass::Timeout { ambiguous: true, .. } => {
                // 处理结果不明的读超时：只要含工具上下文或不允许模糊重放，即禁止盲发
                if self.has_tool_context || !allow_ambiguous_compat_fallback {
                    return Err(BudgetDenial::AmbiguousOutcomeForbidsReplay);
                }
            }
            UpstreamErrorClass::ConnectionDropped {
                ambiguous: true, ..
            } => {
                if self.has_tool_context && !allow_ambiguous_compat_fallback {
                    return Err(BudgetDenial::AmbiguousOutcomeForbidsReplay);
                }
            }
            _ => {}
        }

        if self.attempts_used >= self.max_total_attempts {
            return Err(BudgetDenial::AttemptsExhausted {
                used: self.attempts_used,
                max: self.max_total_attempts,
            });
        }
        let projected = self.wire_bytes_used.saturating_add(planned_wire_bytes);
        if projected > self.max_total_wire_bytes {
            return Err(BudgetDenial::ByteBudgetExhausted {
                used: self.wire_bytes_used,
                planned: planned_wire_bytes,
                max: self.max_total_wire_bytes,
            });
        }

        self.attempts_used = self.attempts_used.saturating_add(1);
        self.wire_bytes_used = projected;
        Ok(())
    }

    pub fn record_error(
        &mut self,
        stage: &str,
        status_code: Option<u16>,
        err_class: &UpstreamErrorClass,
        summary: String,
    ) {
        if self.errors.len() < 6 {
            self.errors.push(AttemptErrorSnapshot {
                stage: stage.to_owned(),
                status_code,
                error_class: err_class.label().to_owned(),
                summary,
            });
        }
    }

    /// 生成保留两次错误（例如增量错误 + 全量回退错误）的脱敏诊断串。
    pub fn combined_diagnostic_summary(&self) -> String {
        self.errors
            .iter()
            .enumerate()
            .map(|(i, e)| {
                format!(
                    "#{}[{}|{}]: {}",
                    i + 1,
                    e.stage,
                    e.error_class,
                    e.summary
                )
            })
            .collect::<Vec<_>>()
            .join(" ; ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn small_initial_cannot_bypass_large_fallback_byte_budget() {
        // 首发只有 4 KiB（增量），回退全量却有 40 MiB；字节预算设为 25 MiB 时必须拦截
        let mut budget = RequestRetryBudget::new(4, 25 * 1024 * 1024, None, false);
        budget.charge_initial_or_auxiliary(4 * 1024, true);

        let err_class = UpstreamErrorClass::TransientGateway {
            status: 502,
            reason: "HTTP 502".into(),
        };
        let denied = budget.try_consume_replay(&err_class, 4 * 1024, 40 * 1024 * 1024, true);
        assert!(matches!(denied, Err(BudgetDenial::ByteBudgetExhausted { .. })));
    }

    #[test]
    fn forbids_larger_retry_on_413_and_any_retry_after_output_or_ambiguous_tool_timeout() {
        let mut b1 = RequestRetryBudget::new(4, 100 * 1024 * 1024, None, false);
        b1.charge_initial_or_auxiliary(10_000, true);
        assert_eq!(
            b1.try_consume_replay(&UpstreamErrorClass::PayloadTooLarge, 10_000, 95_000, true),
            Err(BudgetDenial::PayloadTooLargeForLargerRetry)
        );

        let mut b2 = RequestRetryBudget::new(4, 100 * 1024 * 1024, None, false);
        b2.output_started = true;
        let gw = UpstreamErrorClass::TransientGateway {
            status: 502,
            reason: "502".into(),
        };
        assert_eq!(
            b2.try_consume_replay(&gw, 10_000, 10_000, true),
            Err(BudgetDenial::OutputAlreadyStarted)
        );

        let tool_body = json!({"input":[{"type":"function_call_output","call_id":"c1","output":"done"}]});
        assert!(request_contains_tool_execution_context(&tool_body));
        let mut b3 = RequestRetryBudget::new(4, 100 * 1024 * 1024, None, true);
        b3.charge_initial_or_auxiliary(10_000, true);
        let timeout = UpstreamErrorClass::Timeout {
            ambiguous: true,
            reason: "read timeout".into(),
        };
        assert_eq!(
            b3.try_consume_replay(&timeout, 10_000, 10_000, false),
            Err(BudgetDenial::AmbiguousOutcomeForbidsReplay)
        );
    }

    #[test]
    fn parses_429_retry_after_and_html_502_sanitization() {
        let err_429 = ProxyError::UpstreamError {
            status: 429,
            body: Some(r#"{"error":{"message":"rate limit","retry_after":12}}"#.into()),
        };
        assert_eq!(
            classify_upstream_error(&err_429, None, false, false, Some("15")),
            UpstreamErrorClass::RateLimit {
                retry_after: Some(Duration::from_secs(15))
            }
        );

        let err_502 = ProxyError::UpstreamError {
            status: 502,
            body: Some("<!DOCTYPE html><html><head><title>gateway | 502: Bad gateway</title></head><body>big html</body></html>".into()),
        };
        match classify_upstream_error(&err_502, Some("gzip"), true, false, None) {
            UpstreamErrorClass::TransientGateway { status, reason } => {
                assert_eq!(status, 502);
                assert_eq!(reason, "HTTP 502: bad gateway");
                assert!(!reason.contains("<!DOCTYPE"));
                assert!(!reason.contains("gateway |"));
            }
            other => panic!("unexpected class: {other:?}"),
        }
    }
}
