use super::capabilities::{sanitize_reason, short_sha256};
use super::incremental::PendingIncrementalCommit;
use super::retry_budget::AttemptErrorSnapshot;
use super::TrafficOptimizer;
use crate::{
    database::Database,
    proxy::{content_encoding, hyper_client::ProxyResponse},
};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    sync::{Arc, Mutex},
    time::Instant,
};

/// 单次尝试类型（与逻辑请求通过 `request_id` 关联）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptKind {
    Primary,
    FileUpload,
    CompatFallback,
    Failover,
    CancelledPartial,
}

impl AttemptKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::FileUpload => "file_upload",
            Self::CompatFallback => "compat_fallback",
            Self::Failover => "failover",
            Self::CancelledPartial => "cancelled_partial",
        }
    }
}

/// 逻辑请求终态。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestOutcome {
    Succeeded,
    Failed,
    Cancelled,
}

impl RequestOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

/// 与单条逻辑请求关联的一次上游 HTTP 尝试明细（绝不含提示词、图片、密钥或完整身份标识）。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TrafficAttemptRecord {
    pub request_id: String,
    pub attempt_index: u32,
    pub kind: AttemptKind,
    pub provider_id: String,
    pub status_code: u16,
    pub wire_upload_bytes: u64,
    pub wire_download_bytes: u64,
    pub wire_encoding: String,
    /// 未确认是否完全送达的部分传输（例如写中途断连、客户端取消）显式标为估算
    pub is_estimated: bool,
    pub error_class: String,
    pub error_summary: String,
    pub created_at: i64,
}

/// 单次逻辑请求的完整流量核算记录（绝不含用户图片、完整提示词、API Key 或完整原始会话标识）。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TrafficLogRecord {
    pub request_id: String,
    pub created_at: i64,
    pub app_type: String,
    pub provider_id: String,
    pub provider_name: String,
    pub model: String,
    /// 脱敏后的不可逆短会话指纹（不落库完整原始会话/用户标识）
    pub session_id: String,
    pub protocol: String,
    pub status_code: u16,
    pub outcome: RequestOutcome,
    /// 应用层原始请求字节数（单次逻辑请求只计一次）
    pub raw_request_bytes: u64,
    /// 经过增量上下文与图片优化后、传输压缩前的 JSON 字节数
    pub optimized_request_bytes: u64,
    /// 首发主请求实际经 HTTP 发出到上游的有效载荷字节数
    pub wire_request_bytes: u64,
    /// 同源 `/v1/files` 首次上传（含 multipart 表单与头开销）的实际字节数；缓存命中为 0
    pub files_upload_bytes: u64,
    /// 因兼容回退、故障转移或失败重试额外多发送的 HTTP 有效载荷字节数
    pub retry_extra_bytes: u64,
    /// 本次逻辑请求全部实际上传字节之和（primary + files_upload + retry_extra）
    pub total_upload_bytes: u64,
    /// 失败/取消请求产生的上传开销（成功请求为 0）
    pub failed_upload_bytes: u64,
    /// 额外重试/回退/故障转移次数（不含首发与纯文件上传）
    pub retry_count: u32,
    /// 上游实际返回的响应有效载荷字节数
    pub response_bytes: u64,
    pub image_count: u32,
    pub duplicate_image_count: u32,
    pub raw_image_bytes: u64,
    pub duplicate_image_bytes: u64,
    pub optimized_image_bytes: u64,
    pub optimization_mode: String,
    pub incremental_used: bool,
    pub files_api_used: bool,
    pub wire_encoding: String,
    pub cache_hits: u32,
    /// 净节省字节（有符号，允许为负！成功请求 = raw - total_upload；失败/取消请求为 0，绝不产生正节省）
    pub net_saved_bytes: i64,
    /// 兼容旧列的非负节省投影（仅用于向后兼容旧查询，新核算全部以 `net_saved_bytes` 为准）
    pub saved_bytes: u64,
    /// 是否包含未确认的部分传输估算字节
    pub partial_estimated: bool,
    /// 脱敏后的双错误/回退诊断摘要 JSON
    pub diagnostics_json: String,
    pub latency_ms: u64,
    pub first_token_ms: Option<u64>,
    /// 本次逻辑请求关联的全部尝试记录
    pub attempts: Vec<TrafficAttemptRecord>,
}

/// 将原始会话 ID 脱敏为不可逆短指纹（保留稳定分组能力，不留存完整原始身份标识）。
pub fn redact_session_id_for_storage(raw_session_id: &str) -> String {
    let trimmed = raw_session_id.trim();
    if trimmed.is_empty() {
        return "anon".to_owned();
    }
    if trimmed.starts_with("sess:") && trimmed.len() == 17 {
        return trimmed.to_owned();
    }
    format!("sess:{}", short_sha256(trimmed.as_bytes(), 12))
}

/// 贯穿一次 `forward_with_retry` 尝试循环的可变流量累加器。
#[derive(Debug, Default)]
pub struct RequestTrafficAccumulator {
    pub request_id: String,
    pub app_type: String,
    pub session_id: String,
    pub provider_id: String,
    pub provider_name: String,
    pub model: String,
    pub protocol: String,
    /// 应用层原始请求字节（每个逻辑请求仅设定一次）
    pub raw_request_bytes: u64,
    pub raw_baseline_locked: bool,
    pub optimized_request_bytes: u64,
    pub primary_wire_bytes: Option<u64>,
    pub files_upload_bytes: u64,
    pub retry_extra_bytes: u64,
    pub retry_count: u32,
    pub image_count: u32,
    pub duplicate_image_count: u32,
    pub raw_image_bytes: u64,
    pub duplicate_image_bytes: u64,
    pub optimized_image_bytes: u64,
    pub optimization_mode: String,
    pub incremental_used: bool,
    pub files_api_used: bool,
    pub wire_encoding: String,
    pub cache_hits: u32,
    pub partial_estimated: bool,
    pub diagnostic_errors: Vec<AttemptErrorSnapshot>,
    pub attempts: Vec<TrafficAttemptRecord>,
    pub started_at: Option<Instant>,
}

impl RequestTrafficAccumulator {
    pub fn new(app_type: &str, raw_session_id: &str) -> Self {
        Self {
            request_id: uuid::Uuid::new_v4().to_string(),
            app_type: app_type.to_owned(),
            session_id: redact_session_id_for_storage(raw_session_id),
            started_at: Some(Instant::now()),
            ..Default::default()
        }
    }

    /// 锁定应用层原始基准字节（单次逻辑请求只计一次，防止回退或故障转移重复累加）。
    pub fn lock_raw_baseline_once(&mut self, bytes: u64) {
        if !self.raw_baseline_locked {
            self.raw_request_bytes = bytes;
            self.raw_baseline_locked = true;
        }
    }

    /// 记录同源 `/v1/files` 首次上传的实际传输字节（含 multipart 表单与头开销）；缓存命中传 0 不记录上传。
    pub fn record_file_upload(
        &mut self,
        provider_id: &str,
        wire_bytes: u64,
        status_code: u16,
        is_estimated: bool,
        error_class: &str,
        error_summary: &str,
    ) {
        if wire_bytes == 0 && error_class.is_empty() {
            return;
        }
        self.files_upload_bytes = self.files_upload_bytes.saturating_add(wire_bytes);
        if is_estimated {
            self.partial_estimated = true;
        }
        let idx = self.attempts.len() as u32 + 1;
        self.attempts.push(TrafficAttemptRecord {
            request_id: self.request_id.clone(),
            attempt_index: idx,
            kind: AttemptKind::FileUpload,
            provider_id: provider_id.to_owned(),
            status_code,
            wire_upload_bytes: wire_bytes,
            wire_download_bytes: 0,
            wire_encoding: "multipart/form-data".to_owned(),
            is_estimated,
            error_class: error_class.to_owned(),
            error_summary: sanitize_reason(error_summary),
            created_at: chrono::Utc::now().timestamp(),
        });
    }

    /// 记录一次发往主接口的实际 HTTP 有效载荷字节。
    /// 首次发送记为 `primary_wire_bytes`；后续任何兼容回退、故障转移或重试均累加到 `retry_extra_bytes`。
    pub fn record_wire_send_detailed(
        &mut self,
        provider_id: &str,
        kind: AttemptKind,
        bytes: u64,
        encoding: &str,
        is_estimated: bool,
    ) -> usize {
        if self.primary_wire_bytes.is_none() && kind == AttemptKind::Primary {
            self.primary_wire_bytes = Some(bytes);
            self.wire_encoding = encoding.to_owned();
        } else {
            self.retry_extra_bytes = self.retry_extra_bytes.saturating_add(bytes);
            self.retry_count = self.retry_count.saturating_add(1);
            self.wire_encoding = encoding.to_owned();
        }
        if is_estimated {
            self.partial_estimated = true;
        }
        let idx = self.attempts.len() as u32 + 1;
        self.attempts.push(TrafficAttemptRecord {
            request_id: self.request_id.clone(),
            attempt_index: idx,
            kind,
            provider_id: provider_id.to_owned(),
            status_code: 0,
            wire_upload_bytes: bytes,
            wire_download_bytes: 0,
            wire_encoding: encoding.to_owned(),
            is_estimated,
            error_class: String::new(),
            error_summary: String::new(),
            created_at: chrono::Utc::now().timestamp(),
        });
        self.attempts.len() - 1
    }

    /// 更新指定尝试的终态（状态码、下载字节、错误分类与摘要、是否部分估算）。
    pub fn finish_attempt(
        &mut self,
        attempt_slot: usize,
        status_code: u16,
        download_bytes: u64,
        is_estimated: bool,
        error_class: &str,
        error_summary: &str,
    ) {
        if is_estimated {
            self.partial_estimated = true;
        }
        if let Some(a) = self.attempts.get_mut(attempt_slot) {
            a.status_code = status_code;
            a.wire_download_bytes = a.wire_download_bytes.saturating_add(download_bytes);
            a.is_estimated = a.is_estimated || is_estimated;
            if !error_class.is_empty() {
                a.error_class = error_class.to_owned();
            }
            if !error_summary.is_empty() {
                a.error_summary = sanitize_reason(error_summary);
            }
        }
    }

    pub fn into_record(
        self,
        status_code: u16,
        outcome: RequestOutcome,
        response_bytes: u64,
        first_token_ms: Option<u64>,
    ) -> TrafficLogRecord {
        let wire_request_bytes = self.primary_wire_bytes.unwrap_or(0);
        let total_upload_bytes = wire_request_bytes
            .saturating_add(self.files_upload_bytes)
            .saturating_add(self.retry_extra_bytes);

        let is_success = outcome == RequestOutcome::Succeeded && (200..300).contains(&status_code);
        // 严格核算规则：
        // - 成功请求：净节省允许为负（raw - total_upload）
        // - 失败/取消请求：绝不产生正节省（net_saved_bytes = 0），全部上传计入 failed_upload_bytes
        let (net_saved_bytes, failed_upload_bytes) = if is_success {
            let diff = (self.raw_request_bytes as i128) - (total_upload_bytes as i128);
            (diff.clamp(i64::MIN as i128, i64::MAX as i128) as i64, 0)
        } else {
            (0i64, total_upload_bytes)
        };
        let saved_bytes = net_saved_bytes.max(0) as u64;
        let latency_ms = self
            .started_at
            .map(|t| t.elapsed().as_millis() as u64)
            .unwrap_or(0);
        let diagnostics_json = if self.diagnostic_errors.is_empty() {
            String::new()
        } else {
            serde_json::to_string(&self.diagnostic_errors).unwrap_or_default()
        };

        let mut attempts = self.attempts;
        if let Some(last) = attempts
            .iter_mut()
            .rev()
            .find(|a| a.kind != AttemptKind::FileUpload)
        {
            if last.status_code == 0 {
                last.status_code = status_code;
            }
            if last.wire_download_bytes == 0 {
                last.wire_download_bytes = response_bytes;
            }
            if outcome == RequestOutcome::Cancelled {
                last.is_estimated = true;
                if last.error_class.is_empty() {
                    last.error_class = "cancelled".to_owned();
                }
            }
        }

        TrafficLogRecord {
            request_id: self.request_id,
            created_at: chrono::Utc::now().timestamp(),
            app_type: self.app_type,
            provider_id: self.provider_id,
            provider_name: self.provider_name,
            model: self.model,
            session_id: self.session_id,
            protocol: self.protocol,
            status_code,
            outcome: if is_success {
                RequestOutcome::Succeeded
            } else if outcome == RequestOutcome::Cancelled {
                RequestOutcome::Cancelled
            } else {
                RequestOutcome::Failed
            },
            raw_request_bytes: self.raw_request_bytes,
            optimized_request_bytes: self.optimized_request_bytes,
            wire_request_bytes,
            files_upload_bytes: self.files_upload_bytes,
            retry_extra_bytes: self.retry_extra_bytes,
            total_upload_bytes,
            failed_upload_bytes,
            retry_count: self.retry_count,
            response_bytes,
            image_count: self.image_count,
            duplicate_image_count: self.duplicate_image_count,
            raw_image_bytes: self.raw_image_bytes,
            duplicate_image_bytes: self.duplicate_image_bytes,
            optimized_image_bytes: self.optimized_image_bytes,
            optimization_mode: if self.optimization_mode.is_empty() {
                "raw".into()
            } else {
                self.optimization_mode
            },
            incremental_used: self.incremental_used,
            files_api_used: self.files_api_used,
            wire_encoding: self.wire_encoding,
            cache_hits: self.cache_hits,
            net_saved_bytes,
            saved_bytes,
            partial_estimated: self.partial_estimated || outcome == RequestOutcome::Cancelled,
            diagnostics_json,
            latency_ms,
            first_token_ms,
            attempts,
        }
    }
}

const MAX_RESPONSE_CAPTURE_FOR_CHAIN: usize = 2 * 1024 * 1024;
const MAX_SSE_LINE_BUF: usize = 512 * 1024;

struct StreamObserverState {
    optimizer: Arc<TrafficOptimizer>,
    db: Arc<Database>,
    app_handle: Option<tauri::AppHandle>,
    accumulator: Option<RequestTrafficAccumulator>,
    pending_commit: Option<PendingIncrementalCommit>,
    status_code: u16,
    is_sse: bool,
    is_responses_protocol: bool,
    content_encoding: Option<String>,
    response_bytes: u64,
    first_token_ms: Option<u64>,
    started_at: Instant,
    /// SSE 行缓冲（仅解析终态完成/失败事件；严禁仅凭 response.created 提交会话链！）
    sse_line_buf: Vec<u8>,
    /// 仅当明确收到 `response.completed` 且 `status == "completed"` 且无错误时置为 Some
    completed_response_id: Option<String>,
    completed_output: Vec<Value>,
    saw_terminal_completed: bool,
    saw_terminal_error_or_incomplete: bool,
    stream_had_io_error: bool,
    stream_reached_eof: bool,
    /// 非流式 JSON 缓冲（上限 2 MiB）
    json_buf: Vec<u8>,
    json_overflowed: bool,
}

impl StreamObserverState {
    fn on_chunk(&mut self, chunk: &[u8]) {
        if chunk.is_empty() {
            return;
        }
        if self.first_token_ms.is_none() {
            self.first_token_ms = Some(self.started_at.elapsed().as_millis() as u64);
        }
        self.response_bytes = self.response_bytes.saturating_add(chunk.len() as u64);

        if !(200..300).contains(&self.status_code) {
            return;
        }

        if self.is_sse {
            for &b in chunk {
                if b == b'\n' {
                    self.process_sse_line();
                    self.sse_line_buf.clear();
                } else if self.sse_line_buf.len() < MAX_SSE_LINE_BUF {
                    self.sse_line_buf.push(b);
                }
            }
        } else if self.pending_commit.is_some() && !self.json_overflowed {
            if self.json_buf.len() + chunk.len() <= MAX_RESPONSE_CAPTURE_FOR_CHAIN {
                self.json_buf.extend_from_slice(chunk);
            } else {
                self.json_overflowed = true;
                self.json_buf.clear();
            }
        }
    }

    fn process_sse_line(&mut self) {
        let Ok(line) = std::str::from_utf8(&self.sse_line_buf) else {
            return;
        };
        let line = line.trim();
        let Some(data) = line.strip_prefix("data:") else {
            return;
        };
        let data = data.trim();
        if data.is_empty() || data == "[DONE]" {
            return;
        }
        // 只解析终态或错误事件：严禁在 response.created 阶段记录可提交的 response_id！
        if !data.contains("response.completed")
            && !data.contains("response.failed")
            && !data.contains("response.incomplete")
            && !data.contains("\"error\"")
        {
            return;
        }
        let Ok(val) = serde_json::from_str::<Value>(data) else {
            return;
        };
        let ev_type = val.get("type").and_then(Value::as_str).unwrap_or("");
        match ev_type {
            "response.completed" => {
                if let Some(resp) = val.get("response") {
                    let status_ok = resp
                        .get("status")
                        .and_then(Value::as_str)
                        .is_none_or(|s| s == "completed");
                    let has_err = resp.get("error").is_some_and(|e| !e.is_null());
                    if status_ok && !has_err {
                        if let Some(id) = resp
                            .get("id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                        {
                            self.completed_response_id = Some(id.to_owned());
                            self.saw_terminal_completed = true;
                            if let Some(out) = resp.get("output").and_then(Value::as_array) {
                                self.completed_output = out.clone();
                            }
                        }
                    } else {
                        self.saw_terminal_error_or_incomplete = true;
                    }
                }
            }
            "response.failed" | "response.incomplete" | "error" => {
                self.saw_terminal_error_or_incomplete = true;
                self.completed_response_id = None;
                self.saw_terminal_completed = false;
            }
            _ => {
                if val.get("error").is_some_and(|e| !e.is_null()) {
                    self.saw_terminal_error_or_incomplete = true;
                }
            }
        }
    }

    fn finalize(&mut self) {
        let Some(mut acc) = self.accumulator.take() else {
            return;
        };
        let http_ok = (200..300).contains(&self.status_code);
        let mut chain_commit_allowed = false;

        if http_ok && !self.stream_had_io_error && self.stream_reached_eof {
            if self.is_sse {
                if !self.sse_line_buf.is_empty() {
                    self.process_sse_line();
                }
                // SSE 流必须明确收到完整的 response.completed（绝不能仅收到 response.created 就提交！）
                chain_commit_allowed =
                    self.saw_terminal_completed && !self.saw_terminal_error_or_incomplete;
            } else if !self.json_overflowed && !self.json_buf.is_empty() {
                let raw = if let Some(enc) = self.content_encoding.as_deref() {
                    content_encoding::decompress_body_with_limit(
                        enc,
                        &self.json_buf,
                        MAX_RESPONSE_CAPTURE_FOR_CHAIN,
                    )
                    .ok()
                    .flatten()
                } else {
                    Some(std::mem::take(&mut self.json_buf))
                };
                if let Some(bytes) = raw {
                    if let Ok(val) = serde_json::from_slice::<Value>(&bytes) {
                        let status_ok = val
                            .get("status")
                            .and_then(Value::as_str)
                            .is_none_or(|s| s == "completed");
                        let has_err = val.get("error").is_some_and(|e| !e.is_null());
                        if status_ok && !has_err {
                            if let Some(id) = val
                                .get("id")
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                            {
                                self.completed_response_id = Some(id.to_owned());
                                if let Some(out) = val.get("output").and_then(Value::as_array) {
                                    self.completed_output = out.clone();
                                }
                                chain_commit_allowed = true;
                            }
                        } else {
                            self.saw_terminal_error_or_incomplete = true;
                        }
                    }
                }
            }
        }

        if let Some(pending) = self.pending_commit.take() {
            if chain_commit_allowed {
                if let Some(resp_id) = self.completed_response_id.as_deref() {
                    self.optimizer.incremental.commit_responses_turn(
                        &pending,
                        resp_id,
                        &self.completed_output,
                    );
                }
            }
        }

        // 严格区分成功 / 取消 / 失败：
        // - Responses SSE 协议必须明确收到终态 response.completed；仅收到 response.created 后正常 EOF 判定为失败，绝不计入成功节省！
        // - HTTP 2xx 但流未到 EOF 被提前 drop -> 判定为 Cancelled（部分传输标为估算，不计正节省）
        // - 流中 IO 报错或 SSE 返回业务错误/残缺事件 -> 判定为 Failed（不计正节省）
        let incomplete_responses_sse = self.is_responses_protocol
            && self.is_sse
            && self.stream_reached_eof
            && !self.saw_terminal_completed;
        let outcome = if !http_ok
            || self.stream_had_io_error
            || self.saw_terminal_error_or_incomplete
            || incomplete_responses_sse
        {
            RequestOutcome::Failed
        } else if !self.stream_reached_eof {
            acc.partial_estimated = true;
            RequestOutcome::Cancelled
        } else {
            RequestOutcome::Succeeded
        };

        let record = acc.into_record(
            self.status_code,
            outcome,
            self.response_bytes,
            self.first_token_ms,
        );
        let db = self.db.clone();
        let handle = self.app_handle.clone();
        let config = self.optimizer.config_snapshot();
        crate::route_desktop::traffic::record_async(db, handle, record, config);
    }
}

struct ObserverDropGuard(Arc<Mutex<StreamObserverState>>);

impl Drop for ObserverDropGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.0.lock() {
            guard.finalize();
        }
    }
}

/// 包装上游响应流：实时计量实际下载字节数、首包延迟，并在流**正常完成**时才提交增量链与落库流量统计。
pub fn attach_response_observer(
    response: ProxyResponse,
    optimizer: Arc<TrafficOptimizer>,
    db: Arc<Database>,
    app_handle: Option<tauri::AppHandle>,
    accumulator: RequestTrafficAccumulator,
    pending_commit: Option<PendingIncrementalCommit>,
) -> ProxyResponse {
    let status = response.status();
    let headers = response.headers().clone();
    let is_sse = response.is_sse();
    let is_responses_protocol = accumulator.protocol == "openai_responses";
    let content_encoding = content_encoding::get_content_encoding(&headers);
    let started_at = accumulator.started_at.unwrap_or_else(Instant::now);

    let state = Arc::new(Mutex::new(StreamObserverState {
        optimizer,
        db,
        app_handle,
        accumulator: Some(accumulator),
        pending_commit,
        status_code: status.as_u16(),
        is_sse,
        is_responses_protocol,
        content_encoding,
        response_bytes: 0,
        first_token_ms: None,
        started_at,
        sse_line_buf: Vec::new(),
        completed_response_id: None,
        completed_output: Vec::new(),
        saw_terminal_completed: false,
        saw_terminal_error_or_incomplete: false,
        stream_had_io_error: false,
        stream_reached_eof: false,
        json_buf: Vec::new(),
        json_overflowed: false,
    }));
    let drop_guard = ObserverDropGuard(state.clone());

    let (response, hook) = response.take_success_terminal_hook();
    let inner_stream = response.bytes_stream();
    let stream = futures::stream::unfold(
        (inner_stream, state, drop_guard),
        |(mut inner, state, guard)| async move {
            match inner.next().await {
                Some(item) => {
                    if let Ok(mut st) = state.lock() {
                        match &item {
                            Ok(bytes) => st.on_chunk(bytes),
                            Err(_) => st.stream_had_io_error = true,
                        }
                    }
                    Some((item, (inner, state, guard)))
                }
                None => {
                    if let Ok(mut st) = state.lock() {
                        st.stream_reached_eof = true;
                        st.finalize();
                    }
                    None
                }
            }
        },
    );
    let wrapped = ProxyResponse::streamed(status, headers, stream);
    if let Some(h) = hook {
        wrapped.with_success_terminal_hook(h)
    } else {
        wrapped
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_accounting_sample_matches_exact_spec() {
        // 固定样例：
        // 成功请求：原始 100 KiB，首发 10 KiB，回退 95 KiB，文件上传 20 KiB -> 上传 125 KiB，净节省 -25 KiB (-25%)
        // 失败请求：上传 15 KiB -> 失败开销 15 KiB，不产生正节省
        // 汇总：总上传 140 KiB，成功净节省 -25 KiB，节省率 -25%，失败开销 15 KiB
        const KIB: u64 = 1024;
        let mut ok_acc = RequestTrafficAccumulator::new("codex", "raw-secret-session-id");
        ok_acc.provider_id = "p1".into();
        ok_acc.provider_name = "P1".into();
        ok_acc.model = "gpt-5".into();
        ok_acc.lock_raw_baseline_once(100 * KIB);
        ok_acc.record_file_upload("p1", 20 * KIB, 200, false, "", "");
        ok_acc.record_wire_send_detailed("p1", AttemptKind::Primary, 10 * KIB, "gzip", false);
        ok_acc.record_wire_send_detailed(
            "p1",
            AttemptKind::CompatFallback,
            95 * KIB,
            "gzip",
            false,
        );
        let ok_rec = ok_acc.into_record(200, RequestOutcome::Succeeded, 1024, Some(50));

        assert_eq!(ok_rec.raw_request_bytes, 100 * KIB);
        assert_eq!(ok_rec.total_upload_bytes, 125 * KIB);
        assert_eq!(ok_rec.net_saved_bytes, -25 * KIB as i64);
        assert_eq!(ok_rec.failed_upload_bytes, 0);
        assert_eq!(ok_rec.attempts.len(), 3);
        // 原始会话 ID 必须被脱敏，不直接落盘
        assert!(!ok_rec.session_id.contains("raw-secret-session-id"));

        let mut fail_acc = RequestTrafficAccumulator::new("codex", "raw-secret-session-id");
        fail_acc.provider_id = "p1".into();
        fail_acc.provider_name = "P1".into();
        fail_acc.model = "gpt-5".into();
        fail_acc.lock_raw_baseline_once(100 * KIB);
        fail_acc.record_wire_send_detailed("p1", AttemptKind::Primary, 15 * KIB, "gzip", false);
        let fail_rec = fail_acc.into_record(502, RequestOutcome::Failed, 0, None);

        assert_eq!(fail_rec.total_upload_bytes, 15 * KIB);
        assert_eq!(fail_rec.failed_upload_bytes, 15 * KIB);
        assert_eq!(fail_rec.net_saved_bytes, 0);
        assert_eq!(fail_rec.saved_bytes, 0);

        let total_upload = ok_rec.total_upload_bytes + fail_rec.total_upload_bytes;
        let success_net_saved = ok_rec.net_saved_bytes + fail_rec.net_saved_bytes;
        let success_raw = ok_rec.raw_request_bytes;
        let failed_overhead = ok_rec.failed_upload_bytes + fail_rec.failed_upload_bytes;
        let saved_ratio = (success_net_saved as f64 / success_raw as f64) * 100.0;

        assert_eq!(total_upload, 140 * KIB);
        assert_eq!(success_net_saved, -25 * KIB as i64);
        assert!((saved_ratio - (-25.0)).abs() < 1e-6);
        assert_eq!(failed_overhead, 15 * KIB);
    }
}
