use super::capabilities::{sanitize_reason, short_sha256};
use super::incremental::{FileUploadAudit, PendingIncrementalCommit};
use super::network_guard::{
    ErrorSource, FailureStage, SendTelemetry, UploadCertainty,
};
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
    /// 本次尝试准备发送的请求体字节数（即便建连失败未发出也保留用于审计对比）
    pub prepared_upload_bytes: u64,
    /// 本次尝试记入账本的上传字节（建连/发前失败严格为 0 B；中途断流为传输层已交付字节；未知为 0 且由 certainty 标明）
    pub wire_upload_bytes: u64,
    /// 传输层观测到的已交付请求体字节（未知时为 None）
    pub delivered_upload_bytes: Option<u64>,
    pub wire_download_bytes: u64,
    pub wire_encoding: String,
    /// 上传量确定性（confirmed / transport_delivered / estimated / unknown）
    pub upload_certainty: UploadCertainty,
    /// 失败阶段（正常完成为空）
    pub failure_stage: FailureStage,
    /// 故障来源（local_transport / upstream_http / client / none）
    pub error_source: ErrorSource,
    /// 未确认是否完全送达的部分传输（例如上传途中断流、客户端取消）显式标为估算
    pub is_estimated: bool,
    pub error_class: String,
    pub error_summary: String,
    pub connect_ms: Option<u64>,
    pub upload_ms: Option<u64>,
    pub ttfb_ms: Option<u64>,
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
    /// 全部尝试准备发送的 HTTP 请求体字节之和（便于对照建连前失败未发出的字节）
    pub prepared_upload_bytes: u64,
    /// 首发主请求实际经 HTTP 发出/交付到上游的有效载荷字节数（建连失败为 0）
    pub wire_request_bytes: u64,
    /// 同源 `/v1/files` 首次上传（含 multipart 表单与头开销）的实际字节数；缓存命中或建连失败为 0
    pub files_upload_bytes: u64,
    /// 因兼容回退、故障转移或失败重试额外多发送的 HTTP 有效载荷字节数
    pub retry_extra_bytes: u64,
    /// 本次逻辑请求全部计入账本的上传字节之和（primary + files_upload + retry_extra）
    pub total_upload_bytes: u64,
    /// 其中已确认（Confirmed）的上传字节
    pub confirmed_upload_bytes: u64,
    /// 其中传输层已交付或估算（TransportDelivered / Estimated）的上传字节
    pub estimated_upload_bytes: u64,
    /// 整体上传量确定性
    pub upload_certainty: UploadCertainty,
    /// 失败/取消请求产生的上传开销（成功请求为 0；建连前失败为 0）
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
    /// 是否包含未确认的部分传输估算字节（确认 0 B 的建连失败不再标为 true）
    pub partial_estimated: bool,
    /// 失败阶段（成功请求为 None）
    pub failure_stage: FailureStage,
    /// 故障来源（local_transport / upstream_http / client / none）
    pub error_source: ErrorSource,
    /// 精细错误分类（15 类之一；成功请求为空）
    pub error_class: String,
    /// 脱敏后的双错误/回退诊断摘要 JSON
    pub diagnostics_json: String,
    pub latency_ms: u64,
    /// 首字节响应时间（响应头到达或首个网络包到达；区别于模型首 Token）
    pub ttfb_ms: Option<u64>,
    /// 真实首 Token 延迟 TTFT（首个有效模型输出事件：文本/推理/工具调用；不可测时为 None）
    pub first_token_ms: Option<u64>,
    pub connect_ms: Option<u64>,
    pub upload_ms: Option<u64>,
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
    pub auth_endpoint_scope: String,
    pub model: String,
    pub protocol: String,
    /// 应用层原始请求字节（每个逻辑请求仅设定一次）
    pub raw_request_bytes: u64,
    pub raw_baseline_locked: bool,
    pub optimized_request_bytes: u64,
    pub prepared_upload_bytes: u64,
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
    pub last_failure_stage: FailureStage,
    pub last_error_source: ErrorSource,
    pub last_error_class: String,
    pub connect_ms: Option<u64>,
    pub upload_ms: Option<u64>,
    pub ttfb_ms: Option<u64>,
    pub diagnostic_errors: Vec<AttemptErrorSnapshot>,
    pub attempts: Vec<TrafficAttemptRecord>,
    pub started_at: Option<Instant>,
    /// 最近一次实际发起上游尝试的时间起点（用于保证重试后 TTFB 与 TTFT 严格同口径）
    pub active_attempt_started_at: Option<Instant>,
}

impl RequestTrafficAccumulator {
    pub fn new(app_type: &str, raw_session_id: &str) -> Self {
        let now = Instant::now();
        Self {
            request_id: uuid::Uuid::new_v4().to_string(),
            app_type: app_type.to_owned(),
            session_id: redact_session_id_for_storage(raw_session_id),
            started_at: Some(now),
            active_attempt_started_at: Some(now),
            ..Default::default()
        }
    }

    /// 标记新一轮上游发送尝试的计时起点（与总请求 `started_at` 分离，保证重试后 TTFB 与 TTFT 口径一致）。
    pub fn mark_attempt_started(&mut self) {
        self.active_attempt_started_at = Some(Instant::now());
    }

    /// 锁定应用层原始基准字节（单次逻辑请求只计一次，防止回退或故障转移重复累加）。
    pub fn lock_raw_baseline_once(&mut self, bytes: u64) {
        if !self.raw_baseline_locked {
            self.raw_request_bytes = bytes;
            self.raw_baseline_locked = true;
        }
    }

    /// 兼容旧调用与单测的简化文件上传登记接口。
    #[allow(dead_code)]
    pub fn record_file_upload(
        &mut self,
        provider_id: &str,
        wire_bytes: u64,
        status_code: u16,
        is_estimated: bool,
        error_class: &str,
        error_summary: &str,
    ) {
        let certainty = if is_estimated {
            UploadCertainty::Estimated
        } else {
            UploadCertainty::Confirmed
        };
        self.record_file_upload_staged(
            provider_id,
            &FileUploadAudit {
                prepared_bytes: wire_bytes,
                wire_bytes,
                upload_certainty: certainty,
                failure_stage: if status_code == 0 && !error_class.is_empty() {
                    FailureStage::BodyUpload
                } else if status_code >= 400 {
                    FailureStage::UpstreamHttp
                } else {
                    FailureStage::None
                },
                error_source: if status_code == 0 && !error_class.is_empty() {
                    ErrorSource::LocalTransport
                } else if status_code >= 400 {
                    ErrorSource::UpstreamHttp
                } else {
                    ErrorSource::None
                },
                status_code,
                is_estimated,
                error_class: error_class.to_owned(),
                error_summary: error_summary.to_owned(),
            },
        );
    }

    /// 分阶段记录同源 `/v1/files` 上传开销：建连前失败记 0 B 上传但保留 prepared_bytes 与失败阶段。
    pub fn record_file_upload_staged(&mut self, provider_id: &str, audit: &FileUploadAudit) {
        if audit.prepared_bytes == 0 && audit.wire_bytes == 0 && audit.error_class.is_empty() {
            return;
        }
        let booked = if audit.upload_certainty == UploadCertainty::Unknown {
            0
        } else {
            audit.wire_bytes
        };
        self.prepared_upload_bytes = self
            .prepared_upload_bytes
            .saturating_add(audit.prepared_bytes);
        self.files_upload_bytes = self.files_upload_bytes.saturating_add(booked);
        let est = audit.is_estimated
            || matches!(
                audit.upload_certainty,
                UploadCertainty::TransportDelivered
                    | UploadCertainty::Estimated
                    | UploadCertainty::Unknown
            );
        if est {
            self.partial_estimated = true;
        }
        if audit.failure_stage != FailureStage::None {
            self.last_failure_stage = audit.failure_stage;
            self.last_error_source = audit.error_source;
            if !audit.error_class.is_empty() {
                self.last_error_class = audit.error_class.clone();
            }
        }
        let idx = self.attempts.len() as u32 + 1;
        self.attempts.push(TrafficAttemptRecord {
            request_id: self.request_id.clone(),
            attempt_index: idx,
            kind: AttemptKind::FileUpload,
            provider_id: provider_id.to_owned(),
            status_code: audit.status_code,
            prepared_upload_bytes: audit.prepared_bytes,
            wire_upload_bytes: booked,
            delivered_upload_bytes: if audit.upload_certainty == UploadCertainty::Unknown {
                None
            } else {
                Some(booked)
            },
            wire_download_bytes: 0,
            wire_encoding: "multipart/form-data".to_owned(),
            upload_certainty: audit.upload_certainty,
            failure_stage: audit.failure_stage,
            error_source: audit.error_source,
            is_estimated: est,
            error_class: audit.error_class.clone(),
            error_summary: sanitize_reason(&audit.error_summary),
            connect_ms: None,
            upload_ms: None,
            ttfb_ms: None,
            created_at: chrono::Utc::now().timestamp(),
        });
    }

    /// 本地超限防重复拦截登记（0 B 上传，实测确认未发出正文，失败绝不计正节省）。
    pub fn record_local_oversize_block(
        &mut self,
        provider_id: &str,
        prepared_bytes: u64,
        summary: &str,
    ) {
        let tel = SendTelemetry {
            prepared_body_bytes: prepared_bytes,
            delivered_body_bytes: 0,
            stale_retry_body_bytes: 0,
            upload_certainty: UploadCertainty::Confirmed,
            failure_stage: FailureStage::PreSend,
            error_source: ErrorSource::LocalTransport,
            detailed_error_class: "payload_too_large_blocked_locally".to_owned(),
            connect_ms: None,
            upload_ms: None,
            ttfb_ms: None,
            is_local_network_error: false,
        };
        self.record_wire_send_outcome(
            provider_id,
            AttemptKind::Primary,
            "identity",
            &tel,
            413,
            "payload_too_large_blocked_locally",
            summary,
        );
    }

    /// 兼容旧调用与单测：登记一次已知完整发送的尝试。
    #[allow(dead_code)]
    pub fn record_wire_send_detailed(
        &mut self,
        provider_id: &str,
        kind: AttemptKind,
        bytes: u64,
        encoding: &str,
        is_estimated: bool,
    ) -> usize {
        let tel = SendTelemetry {
            prepared_body_bytes: bytes,
            delivered_body_bytes: bytes,
            stale_retry_body_bytes: 0,
            upload_certainty: if is_estimated {
                UploadCertainty::Estimated
            } else {
                UploadCertainty::Confirmed
            },
            failure_stage: FailureStage::None,
            error_source: ErrorSource::None,
            detailed_error_class: String::new(),
            connect_ms: None,
            upload_ms: None,
            ttfb_ms: None,
            is_local_network_error: false,
        };
        self.record_wire_send_outcome(provider_id, kind, encoding, &tel, 0, "", "")
    }

    /// 在底层 `send_upstream_tracked` 返回后，按真实传输阶段与交付字节记入一次尝试（严禁在建连前预记完整上传量！）。
    #[allow(clippy::too_many_arguments)]
    pub fn record_wire_send_outcome(
        &mut self,
        provider_id: &str,
        kind: AttemptKind,
        encoding: &str,
        telemetry: &SendTelemetry,
        status_code: u16,
        error_class: &str,
        error_summary: &str,
    ) -> usize {
        // 若复用连接在写入部分正文后失效并由底层透明重连，先单独记账旧连接已交付字节，防止漏算或截断
        if telemetry.stale_retry_body_bytes > 0 {
            let stale_bytes = telemetry.stale_retry_body_bytes;
            self.prepared_upload_bytes = self
                .prepared_upload_bytes
                .saturating_add(telemetry.prepared_body_bytes);
            if self.primary_wire_bytes.is_none() && kind == AttemptKind::Primary {
                self.primary_wire_bytes = Some(stale_bytes);
            } else {
                self.retry_extra_bytes = self.retry_extra_bytes.saturating_add(stale_bytes);
                self.retry_count = self.retry_count.saturating_add(1);
            }
            self.partial_estimated = true;
            let stale_idx = self.attempts.len() as u32 + 1;
            self.attempts.push(TrafficAttemptRecord {
                request_id: self.request_id.clone(),
                attempt_index: stale_idx,
                kind,
                provider_id: provider_id.to_owned(),
                status_code: 0,
                prepared_upload_bytes: telemetry.prepared_body_bytes,
                wire_upload_bytes: stale_bytes,
                delivered_upload_bytes: Some(stale_bytes),
                wire_download_bytes: 0,
                wire_encoding: encoding.to_owned(),
                upload_certainty: UploadCertainty::TransportDelivered,
                failure_stage: FailureStage::BodyUpload,
                error_source: ErrorSource::LocalTransport,
                is_estimated: true,
                error_class: "stale_connection_retry".to_owned(),
                error_summary: "复用空闲连接写入途中失效，已自动建立新连接重试".to_owned(),
                connect_ms: None,
                upload_ms: None,
                ttfb_ms: None,
                created_at: chrono::Utc::now().timestamp(),
            });
        }

        let booked_bytes = if telemetry.upload_certainty == UploadCertainty::Unknown {
            0
        } else {
            telemetry.delivered_body_bytes
        };
        let effective_kind = if telemetry.stale_retry_body_bytes > 0 && kind == AttemptKind::Primary {
            AttemptKind::CompatFallback
        } else {
            kind
        };
        self.prepared_upload_bytes = self
            .prepared_upload_bytes
            .saturating_add(telemetry.prepared_body_bytes);

        if self.primary_wire_bytes.is_none() && effective_kind == AttemptKind::Primary {
            self.primary_wire_bytes = Some(booked_bytes);
            self.wire_encoding = encoding.to_owned();
        } else {
            self.retry_extra_bytes = self.retry_extra_bytes.saturating_add(booked_bytes);
            self.retry_count = self.retry_count.saturating_add(1);
            self.wire_encoding = encoding.to_owned();
        }

        let is_est = matches!(
            telemetry.upload_certainty,
            UploadCertainty::TransportDelivered
                | UploadCertainty::Estimated
                | UploadCertainty::Unknown
        );
        if is_est {
            self.partial_estimated = true;
        }
        // A retry must never inherit timings from another attempt.
        self.connect_ms = telemetry.connect_ms;
        self.upload_ms = telemetry.upload_ms;
        self.ttfb_ms = telemetry.ttfb_ms;
        if telemetry.failure_stage != FailureStage::None {
            self.last_failure_stage = telemetry.failure_stage;
            self.last_error_source = telemetry.error_source;
            if !error_class.is_empty() {
                self.last_error_class = error_class.to_owned();
            } else if !telemetry.detailed_error_class.is_empty() {
                self.last_error_class = telemetry.detailed_error_class.clone();
            }
        }

        let idx = self.attempts.len() as u32 + 1;
        let final_error_class = if !error_class.is_empty() {
            error_class.to_owned()
        } else {
            telemetry.detailed_error_class.clone()
        };
        self.attempts.push(TrafficAttemptRecord {
            request_id: self.request_id.clone(),
            attempt_index: idx,
            kind: effective_kind,
            provider_id: provider_id.to_owned(),
            status_code,
            prepared_upload_bytes: telemetry.prepared_body_bytes,
            wire_upload_bytes: booked_bytes,
            delivered_upload_bytes: if telemetry.upload_certainty == UploadCertainty::Unknown {
                None
            } else {
                Some(booked_bytes)
            },
            wire_download_bytes: 0,
            wire_encoding: encoding.to_owned(),
            upload_certainty: telemetry.upload_certainty,
            failure_stage: telemetry.failure_stage,
            error_source: telemetry.error_source,
            is_estimated: is_est,
            error_class: final_error_class,
            error_summary: sanitize_reason(error_summary),
            connect_ms: telemetry.connect_ms,
            upload_ms: telemetry.upload_ms,
            ttfb_ms: telemetry.ttfb_ms,
            created_at: chrono::Utc::now().timestamp(),
        });
        self.attempts.len() - 1
    }

    /// 兼容旧调用：更新指定尝试的终态。
    pub fn finish_attempt(
        &mut self,
        attempt_slot: usize,
        status_code: u16,
        download_bytes: u64,
        is_estimated: bool,
        error_class: &str,
        error_summary: &str,
    ) {
        let (stage, source) = if status_code >= 400 {
            (FailureStage::UpstreamHttp, ErrorSource::UpstreamHttp)
        } else if !error_class.is_empty() {
            (self.last_failure_stage, self.last_error_source)
        } else {
            (FailureStage::None, ErrorSource::None)
        };
        self.finish_attempt_detailed(
            attempt_slot,
            status_code,
            download_bytes,
            is_estimated,
            stage,
            source,
            error_class,
            error_summary,
        );
    }

    /// 更新指定尝试的精细终态（含失败阶段、故障来源、错误分类与脱敏摘要）。
    #[allow(clippy::too_many_arguments)]
    pub fn finish_attempt_detailed(
        &mut self,
        attempt_slot: usize,
        status_code: u16,
        download_bytes: u64,
        is_estimated: bool,
        failure_stage: FailureStage,
        error_source: ErrorSource,
        error_class: &str,
        error_summary: &str,
    ) {
        if is_estimated {
            self.partial_estimated = true;
        }
        if failure_stage != FailureStage::None {
            self.last_failure_stage = failure_stage;
        }
        if error_source != ErrorSource::None {
            self.last_error_source = error_source;
        }
        if !error_class.is_empty() {
            self.last_error_class = error_class.to_owned();
        }
        if let Some(a) = self.attempts.get_mut(attempt_slot) {
            a.status_code = status_code;
            a.wire_download_bytes = a.wire_download_bytes.saturating_add(download_bytes);
            if is_estimated {
                a.is_estimated = true;
                if a.upload_certainty == UploadCertainty::Confirmed {
                    a.upload_certainty = UploadCertainty::Estimated;
                }
            }
            if failure_stage != FailureStage::None {
                a.failure_stage = failure_stage;
            }
            if error_source != ErrorSource::None {
                a.error_source = error_source;
            }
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
        self.into_record_with_timing(
            status_code,
            outcome,
            response_bytes,
            None,
            first_token_ms,
        )
    }

    pub fn into_record_with_timing(
        self,
        status_code: u16,
        outcome: RequestOutcome,
        response_bytes: u64,
        ttfb_override: Option<u64>,
        first_token_ms: Option<u64>,
    ) -> TrafficLogRecord {
        let wire_request_bytes = self.primary_wire_bytes.unwrap_or(0);
        let total_upload_bytes = wire_request_bytes
            .saturating_add(self.files_upload_bytes)
            .saturating_add(self.retry_extra_bytes);

        let is_success = outcome == RequestOutcome::Succeeded && (200..300).contains(&status_code);
        // 严格核算规则：
        // - 成功请求：净节省允许为负（raw - total_upload）
        // - 失败/取消请求：绝不产生正节省（net_saved_bytes = 0），全部已上传字节计入 failed_upload_bytes（建连前失败为 0）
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
            if last.status_code == 0 && last.error_source != ErrorSource::LocalTransport {
                last.status_code = status_code;
            }
            if last.wire_download_bytes == 0 {
                last.wire_download_bytes = response_bytes;
            }
            if outcome == RequestOutcome::Cancelled {
                last.failure_stage = FailureStage::ClientCancelled;
                last.error_source = ErrorSource::Client;
                if last.error_class.is_empty() {
                    last.error_class = "client_cancelled".to_owned();
                }
            }
        }

        // 从尝试明细严格汇总「已确认上传」与「传输层已交付/估算上传」及整体确定性
        let mut confirmed_upload_bytes = 0u64;
        let mut estimated_upload_bytes = 0u64;
        let mut saw_unknown = false;
        let mut saw_estimated = false;
        let mut saw_transport_delivered = false;
        if attempts.is_empty() {
            confirmed_upload_bytes = total_upload_bytes;
        } else {
            for att in &attempts {
                match att.upload_certainty {
                    UploadCertainty::Confirmed => {
                        confirmed_upload_bytes =
                            confirmed_upload_bytes.saturating_add(att.wire_upload_bytes);
                    }
                    UploadCertainty::TransportDelivered => {
                        saw_transport_delivered = true;
                        estimated_upload_bytes =
                            estimated_upload_bytes.saturating_add(att.wire_upload_bytes);
                    }
                    UploadCertainty::Estimated => {
                        saw_estimated = true;
                        estimated_upload_bytes =
                            estimated_upload_bytes.saturating_add(att.wire_upload_bytes);
                    }
                    UploadCertainty::Unknown => {
                        saw_unknown = true;
                    }
                }
            }
        }
        let upload_certainty = if saw_unknown {
            UploadCertainty::Unknown
        } else if saw_estimated {
            UploadCertainty::Estimated
        } else if saw_transport_delivered {
            UploadCertainty::TransportDelivered
        } else {
            UploadCertainty::Confirmed
        };

        let (failure_stage, error_source, error_class) = if is_success {
            (FailureStage::None, ErrorSource::None, String::new())
        } else if outcome == RequestOutcome::Cancelled {
            (
                FailureStage::ClientCancelled,
                ErrorSource::Client,
                "client_cancelled".to_owned(),
            )
        } else {
            let stage = if self.last_failure_stage != FailureStage::None {
                self.last_failure_stage
            } else if status_code >= 400 {
                FailureStage::UpstreamHttp
            } else {
                FailureStage::None
            };
            let source = if self.last_error_source != ErrorSource::None {
                self.last_error_source
            } else if stage.is_connect_stage()
                || matches!(
                    stage,
                    FailureStage::PreSend
                        | FailureStage::BodyUpload
                        | FailureStage::ResponseWait
                        | FailureStage::SseStream
                )
            {
                ErrorSource::LocalTransport
            } else if status_code >= 400 {
                ErrorSource::UpstreamHttp
            } else {
                ErrorSource::None
            };
            (stage, source, self.last_error_class)
        };

        let partial_estimated = self.partial_estimated
            || outcome == RequestOutcome::Cancelled
            || matches!(
                upload_certainty,
                UploadCertainty::TransportDelivered
                    | UploadCertainty::Estimated
                    | UploadCertainty::Unknown
            );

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
            prepared_upload_bytes: self.prepared_upload_bytes.max(total_upload_bytes),
            wire_request_bytes,
            files_upload_bytes: self.files_upload_bytes,
            retry_extra_bytes: self.retry_extra_bytes,
            total_upload_bytes,
            confirmed_upload_bytes,
            estimated_upload_bytes,
            upload_certainty,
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
            partial_estimated,
            failure_stage,
            error_source,
            error_class,
            diagnostics_json,
            latency_ms,
            ttfb_ms: ttfb_override.or(self.ttfb_ms),
            first_token_ms,
            connect_ms: self.connect_ms,
            upload_ms: self.upload_ms,
            attempts,
        }
    }
}

const MAX_RESPONSE_CAPTURE_FOR_CHAIN: usize = 2 * 1024 * 1024;
const MAX_SSE_LINE_BUF: usize = 512 * 1024;

/// 判断一条 SSE `data:` 负载是否包含**首个有效模型输出**（正文、推理内容或工具调用），用于精确计量 TTFT。
///
/// 严格排除：
/// - HTTP 响应头、SSE 心跳注释（`: ...`）、空行、空 `data:`、`[DONE]`；
/// - `response.created`、`response.in_progress`、`response.content_part.added`、`response.completed` 等元数据事件；
/// - Anthropic `message_start`、`ping`、`keepalive`、空 `content_block_start(text)`；
/// - OpenAI Chat Completions 仅含 `delta.role` 而无正文/推理/工具调用的元数据首块、空 `choices: []`、usage 尾块；
/// - Gemini 空 `candidates` 或不含非空 `text`/`functionCall` 的元数据帧。
pub fn sse_event_is_effective_model_output(
    protocol: &str,
    event_name: Option<&str>,
    data: &str,
) -> bool {
    let data = data.trim();
    if data.is_empty() || data == "[DONE]" {
        return false;
    }
    let Ok(val) = serde_json::from_str::<Value>(data) else {
        return false;
    };

    let ev_type = val
        .get("type")
        .and_then(Value::as_str)
        .or_else(|| event_name.map(str::trim).filter(|s| !s.is_empty()))
        .unwrap_or("");

    // 1. Anthropic Messages SSE
    if protocol == "anthropic"
        || matches!(
            ev_type,
            "message_start"
                | "content_block_start"
                | "content_block_delta"
                | "content_block_stop"
                | "message_delta"
                | "message_stop"
                | "ping"
                | "keepalive"
        )
    {
        return match ev_type {
            "content_block_delta" => {
                let Some(delta) = val.get("delta") else {
                    return false;
                };
                json_non_empty(delta.get("text"))
                    || json_non_empty(delta.get("thinking"))
                    || json_non_empty(delta.get("partial_json"))
                    || json_non_empty(delta.get("input_json"))
            }
            "content_block_start" => {
                let Some(block) = val.get("content_block") else {
                    return false;
                };
                let btype = block.get("type").and_then(Value::as_str).unwrap_or("");
                if matches!(btype, "tool_use" | "server_tool_use") {
                    return json_non_empty(block.get("name")) || json_non_empty(block.get("id"));
                }
                json_non_empty(block.get("text")) || json_non_empty(block.get("thinking"))
            }
            _ => false,
        };
    }

    // 2. OpenAI Responses SSE
    if protocol == "openai_responses" || ev_type.starts_with("response.") {
        return match ev_type {
            "response.output_text.delta"
            | "response.refusal.delta"
            | "response.reasoning.delta"
            | "response.reasoning_text.delta"
            | "response.reasoning_summary_text.delta"
            | "response.function_call_arguments.delta"
            | "response.custom_tool_call_input.delta" => json_non_empty(val.get("delta")),
            "response.output_item.added" => {
                let Some(item) = val.get("item") else {
                    return false;
                };
                let itype = item.get("type").and_then(Value::as_str).unwrap_or("");
                match itype {
                    "function_call" | "custom_tool_call" => {
                        json_non_empty(item.get("name")) || json_non_empty(item.get("arguments"))
                    }
                    "reasoning" => {
                        json_non_empty(item.get("summary")) || json_non_empty(item.get("content"))
                    }
                    _ => false,
                }
            }
            _ => false,
        };
    }

    // 3. OpenAI Chat Completions SSE（严格排除仅含 role 的元数据首块）
    if let Some(choices) = val.get("choices").and_then(Value::as_array) {
        return choices.iter().any(|choice| {
            let Some(delta) = choice.get("delta") else {
                return false;
            };
            json_non_empty(delta.get("content"))
                || json_non_empty(delta.get("refusal"))
                || json_non_empty(delta.get("reasoning_content"))
                || json_non_empty(delta.get("reasoning"))
                || json_non_empty(delta.get("tool_calls"))
                || json_non_empty(delta.get("function_call"))
        });
    }

    // 4. Gemini Native SSE（正文文本、thought 推理文本、functionCall 工具调用）
    if let Some(candidates) = val.get("candidates").and_then(Value::as_array) {
        return candidates.iter().any(|cand| {
            cand.pointer("/content/parts")
                .and_then(Value::as_array)
                .is_some_and(|parts| {
                    parts.iter().any(|part| {
                        json_non_empty(part.get("text"))
                            || json_non_empty(part.get("functionCall"))
                    })
                })
        });
    }

    false
}

fn json_non_empty(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => false,
        Some(Value::String(s)) => !s.is_empty(),
        Some(Value::Array(arr)) => !arr.is_empty(),
        Some(Value::Object(obj)) => !obj.is_empty(),
        Some(_) => true,
    }
}

struct StreamObserverState {
    optimizer: Arc<TrafficOptimizer>,
    db: Arc<Database>,
    app_handle: Option<tauri::AppHandle>,
    accumulator: Option<RequestTrafficAccumulator>,
    pending_commit: Option<PendingIncrementalCommit>,
    auth_endpoint_scope: String,
    protocol: String,
    status_code: u16,
    is_sse: bool,
    is_responses_protocol: bool,
    content_encoding: Option<String>,
    response_bytes: u64,
    /// 首字节响应时间（TTFB），区别于模型首个有效输出时间（TTFT）
    ttfb_ms: Option<u64>,
    /// 首个有效模型输出时间（TTFT）：仅在收到真实正文/推理/工具调用 SSE 事件时记录；无法精确测量时保持 None
    first_token_ms: Option<u64>,
    started_at: Instant,
    /// 当前 SSE 事件块的 `event:` 名称
    current_sse_event: Option<String>,
    /// SSE 行缓冲（解析首字输出事件 + 终态完成/失败事件；严禁仅凭 response.created 提交会话链！）
    sse_line_buf: Vec<u8>,
    saw_effective_output: bool,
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
        // 首字节到达只记录 TTFB，绝不直接冒充 TTFT！
        if self.ttfb_ms.is_none() {
            self.ttfb_ms = Some(self.started_at.elapsed().as_millis() as u64);
        }
        self.response_bytes = self.response_bytes.saturating_add(chunk.len() as u64);

        if !(200..300).contains(&self.status_code) {
            return;
        }

        // 若流式响应被上游压缩，字节不是明文 SSE，不伪造 TTFT（保持 None = 未知）
        if self.is_sse && self.content_encoding.is_none() {
            for &b in chunk {
                if b == b'\n' {
                    self.process_sse_line();
                    self.sse_line_buf.clear();
                } else if self.sse_line_buf.len() < MAX_SSE_LINE_BUF {
                    self.sse_line_buf.push(b);
                }
            }
        } else if !self.is_sse
            && (self.pending_commit.is_some()
                || (self.is_responses_protocol && !self.auth_endpoint_scope.is_empty()))
            && !self.json_overflowed
        {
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
        if line.is_empty() {
            self.current_sse_event = None;
            return;
        }
        // SSE 心跳注释行（如 `: keep-alive`）：严格忽略，不计入 TTFT
        if line.starts_with(':') {
            return;
        }
        if let Some(ev) = line.strip_prefix("event:") {
            let name = ev.trim();
            self.current_sse_event = (!name.is_empty()).then(|| name.to_owned());
            return;
        }
        let Some(data) = line.strip_prefix("data:") else {
            return;
        };
        let data = data.trim();
        if data.is_empty() || data == "[DONE]" {
            return;
        }

        // 1. 真实 TTFT 检测（仅识别首个有效模型输出：正文、推理内容或工具调用；与 TTFB 同起点且不小于 TTFB）
        if self.first_token_ms.is_none()
            && sse_event_is_effective_model_output(
                &self.protocol,
                self.current_sse_event.as_deref(),
                data,
            )
        {
            let elapsed = self.started_at.elapsed().as_millis() as u64;
            self.first_token_ms = Some(elapsed.max(self.ttfb_ms.unwrap_or(0)));
            self.saw_effective_output = true;
        }

        // 2. 终态、错误事件与 response_id 归属追踪（严禁在 response.created 阶段提交增量链！）
        if !data.contains("response.created")
            && !data.contains("response.completed")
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
            "response.created" => {
                if !self.auth_endpoint_scope.is_empty() {
                    if let Some(id) = val
                        .pointer("/response/id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                    {
                        self.optimizer.response_provenance.record_persisted(
                            Some(self.db.as_ref()),
                            id,
                            &self.auth_endpoint_scope,
                        );
                    }
                }
            }
            "response.completed" => {
                if let Some(resp) = val.get("response") {
                    if !self.auth_endpoint_scope.is_empty() {
                        if let Some(id) = resp
                            .get("id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                        {
                            self.optimizer.response_provenance.record_persisted(
                                Some(self.db.as_ref()),
                                id,
                                &self.auth_endpoint_scope,
                            );
                        }
                    }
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
            if self.is_sse && self.content_encoding.is_none() {
                if !self.sse_line_buf.is_empty() {
                    self.process_sse_line();
                }
                // SSE 流必须明确收到完整的 response.completed（绝不能仅收到 response.created 就提交！）
                chain_commit_allowed =
                    self.saw_terminal_completed && !self.saw_terminal_error_or_incomplete;
            } else if !self.is_sse && !self.json_overflowed && !self.json_buf.is_empty() {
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
                                if !self.auth_endpoint_scope.is_empty() {
                                    self.optimizer.response_provenance.record_persisted(
                                        Some(self.db.as_ref()),
                                        id,
                                        &self.auth_endpoint_scope,
                                    );
                                }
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

        // 严格区分成功 / 取消 / 失败（含 SSE 断流阶段归因）：
        // - Responses SSE 协议必须明确收到终态 response.completed；仅收到 response.created 后正常 EOF 判定为失败，绝不计入成功节省！
        // - 流中 IO 报错或 SSE 返回业务错误/残缺事件 -> 判定为 Failed（保留已上传与已下载字节，绝不计正节省）
        // - HTTP 2xx 但流未到 EOF 被提前 drop -> 判定为 Cancelled
        let incomplete_responses_sse = self.is_responses_protocol
            && self.is_sse
            && self.content_encoding.is_none()
            && self.stream_reached_eof
            && !self.saw_terminal_completed;
        let outcome = if !http_ok
            || self.stream_had_io_error
            || self.saw_terminal_error_or_incomplete
            || incomplete_responses_sse
        {
            if self.stream_had_io_error || incomplete_responses_sse {
                let summary = if self.saw_effective_output {
                    "SSE 流式响应在已输出正文后中断（已保留真实上传与已接收下载量）"
                } else {
                    "SSE 流式响应在首个响应包后中断（未完成终态，未输出有效正文）"
                };
                if let Some(slot) = acc
                    .attempts
                    .iter()
                    .rposition(|a| a.kind != AttemptKind::FileUpload)
                {
                    acc.finish_attempt_detailed(
                        slot,
                        self.status_code,
                        self.response_bytes,
                        false,
                        FailureStage::SseStream,
                        ErrorSource::LocalTransport,
                        "sse_stream_interrupted",
                        summary,
                    );
                } else {
                    acc.last_failure_stage = FailureStage::SseStream;
                    acc.last_error_source = ErrorSource::LocalTransport;
                    acc.last_error_class = "sse_stream_interrupted".to_owned();
                }
            }
            RequestOutcome::Failed
        } else if !self.stream_reached_eof {
            acc.last_failure_stage = FailureStage::ClientCancelled;
            acc.last_error_source = ErrorSource::Client;
            acc.last_error_class = "client_cancelled".to_owned();
            RequestOutcome::Cancelled
        } else {
            RequestOutcome::Succeeded
        };

        let record = acc.into_record_with_timing(
            self.status_code,
            outcome,
            self.response_bytes,
            self.ttfb_ms,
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

/// 包装上游响应流：实时计量实际下载字节数、TTFB 与真实首 Token 延迟（TTFT），并在流**正常完成**时才提交增量链与落库流量统计。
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
    let protocol = accumulator.protocol.clone();
    let auth_endpoint_scope = accumulator.auth_endpoint_scope.clone();
    let is_responses_protocol = protocol == "openai_responses";
    let content_encoding = content_encoding::get_content_encoding(&headers);
    let started_at = accumulator
        .active_attempt_started_at
        .or(accumulator.started_at)
        .unwrap_or_else(Instant::now);
    let initial_ttfb = accumulator
        .ttfb_ms
        .or_else(|| Some(started_at.elapsed().as_millis() as u64));

    let state = Arc::new(Mutex::new(StreamObserverState {
        optimizer,
        db,
        app_handle,
        accumulator: Some(accumulator),
        pending_commit,
        auth_endpoint_scope,
        protocol,
        status_code: status.as_u16(),
        is_sse,
        is_responses_protocol,
        content_encoding,
        response_bytes: 0,
        ttfb_ms: initial_ttfb,
        first_token_ms: None,
        started_at,
        current_sse_event: None,
        sse_line_buf: Vec::new(),
        saw_effective_output: false,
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
        assert_eq!(ok_rec.confirmed_upload_bytes, 125 * KIB);
        assert_eq!(ok_rec.estimated_upload_bytes, 0);
        assert_eq!(ok_rec.net_saved_bytes, -25 * KIB as i64);
        assert_eq!(ok_rec.failed_upload_bytes, 0);
        assert_eq!(ok_rec.attempts.len(), 3);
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

    #[test]
    fn ttft_detector_ignores_metadata_and_detects_all_four_protocols() {
        // OpenAI Responses: ignore created/in_progress/empty; accept text/reasoning/tool_call
        assert!(!sse_event_is_effective_model_output(
            "openai_responses",
            Some("response.created"),
            r#"{"type":"response.created","response":{"id":"resp_1"}}"#
        ));
        assert!(!sse_event_is_effective_model_output(
            "openai_responses",
            Some("response.in_progress"),
            r#"{"type":"response.in_progress"}"#
        ));
        assert!(!sse_event_is_effective_model_output(
            "openai_responses",
            Some("response.output_text.delta"),
            r#"{"type":"response.output_text.delta","delta":""}"#
        ));
        assert!(sse_event_is_effective_model_output(
            "openai_responses",
            Some("response.output_text.delta"),
            r#"{"type":"response.output_text.delta","delta":"Hello"}"#
        ));
        assert!(sse_event_is_effective_model_output(
            "openai_responses",
            Some("response.reasoning_summary_text.delta"),
            r#"{"type":"response.reasoning_summary_text.delta","delta":"Thinking..."}"#
        ));
        assert!(sse_event_is_effective_model_output(
            "openai_responses",
            Some("response.function_call_arguments.delta"),
            r#"{"type":"response.function_call_arguments.delta","delta":"{\"x\":1}"}"#
        ));

        // OpenAI Chat Completions: ignore role-only / empty; accept content/reasoning/tool_calls
        assert!(!sse_event_is_effective_model_output(
            "openai_chat",
            None,
            r#"{"choices":[{"delta":{"role":"assistant"}}]}"#
        ));
        assert!(!sse_event_is_effective_model_output(
            "openai_chat",
            None,
            r#"{"choices":[]}"#
        ));
        assert!(sse_event_is_effective_model_output(
            "openai_chat",
            None,
            r#"{"choices":[{"delta":{"content":"Hi"}}]}"#
        ));
        assert!(sse_event_is_effective_model_output(
            "openai_chat",
            None,
            r#"{"choices":[{"delta":{"reasoning_content":"step 1"}}]}"#
        ));
        assert!(sse_event_is_effective_model_output(
            "openai_chat",
            None,
            r#"{"choices":[{"delta":{"tool_calls":[{"id":"call_1","function":{"name":"ls"}}]}}]}"#
        ));

        // Anthropic Messages: ignore message_start/ping/empty text start; accept text/thinking/tool_use
        assert!(!sse_event_is_effective_model_output(
            "anthropic",
            Some("message_start"),
            r#"{"type":"message_start","message":{"id":"msg_1"}}"#
        ));
        assert!(!sse_event_is_effective_model_output(
            "anthropic",
            Some("ping"),
            r#"{"type":"ping"}"#
        ));
        assert!(!sse_event_is_effective_model_output(
            "anthropic",
            Some("content_block_start"),
            r#"{"type":"content_block_start","content_block":{"type":"text","text":""}}"#
        ));
        assert!(sse_event_is_effective_model_output(
            "anthropic",
            Some("content_block_delta"),
            r#"{"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":"let me check"}}"#
        ));
        assert!(sse_event_is_effective_model_output(
            "anthropic",
            Some("content_block_delta"),
            r#"{"type":"content_block_delta","delta":{"type":"text_delta","text":"ok"}}"#
        ));
        assert!(sse_event_is_effective_model_output(
            "anthropic",
            Some("content_block_start"),
            r#"{"type":"content_block_start","content_block":{"type":"tool_use","id":"tu_1","name":"bash"}}"#
        ));

        // Gemini Native: ignore empty; accept text (incl. thought) and functionCall
        assert!(!sse_event_is_effective_model_output(
            "gemini_native",
            None,
            r#"{"candidates":[{"content":{"parts":[]}}]}"#
        ));
        assert!(sse_event_is_effective_model_output(
            "gemini_native",
            None,
            r#"{"candidates":[{"content":{"parts":[{"text":"hi"}]}}]}"#
        ));
        assert!(sse_event_is_effective_model_output(
            "gemini_native",
            None,
            r#"{"candidates":[{"content":{"parts":[{"thought":true,"text":"plan"}]}}]}"#
        ));
        assert!(sse_event_is_effective_model_output(
            "gemini_native",
            None,
            r#"{"candidates":[{"content":{"parts":[{"functionCall":{"name":"read_file"}}]}}]}"#
        ));
    }

    #[test]
    fn retried_request_keeps_per_attempt_timings_separate() {
        let mut acc = RequestTrafficAccumulator::new("codex", "session-abc");
        let first = SendTelemetry::for_http_response(429, 32, 32, 45, Some(10), Some(5));
        let retry = SendTelemetry::success(32, 32, 20, None, None);
        acc.record_wire_send_outcome("a", AttemptKind::Primary, "identity", &first, 429, "", "");
        acc.record_wire_send_outcome("a", AttemptKind::CompatFallback, "identity", &retry, 200, "", "");
        assert_eq!(acc.attempts[0].connect_ms, Some(10));
        assert_eq!((acc.connect_ms, acc.upload_ms, acc.ttfb_ms), (None, None, Some(20)));
    }

    #[test]
    fn connect_stage_failure_books_zero_upload_and_confirmed_certainty() {
        let mut acc = RequestTrafficAccumulator::new("codex", "session-abc");
        acc.provider_id = "gpt1".into();
        acc.provider_name = "GPT1".into();
        acc.model = "gpt-5".into();
        acc.lock_raw_baseline_once(5_890_000);
        let tel = SendTelemetry {
            prepared_body_bytes: 3_950_584,
            delivered_body_bytes: 0,
            stale_retry_body_bytes: 0,
            upload_certainty: UploadCertainty::Confirmed,
            failure_stage: FailureStage::TcpConnect,
            error_source: ErrorSource::LocalTransport,
            detailed_error_class: "tcp_connect_failed".into(),
            connect_ms: Some(3200),
            upload_ms: None,
            ttfb_ms: None,
            is_local_network_error: true,
        };
        acc.record_wire_send_outcome(
            "gpt1",
            AttemptKind::Primary,
            "gzip",
            &tel,
            0,
            "tcp_connect_failed",
            "连接建立失败",
        );
        let rec = acc.into_record(502, RequestOutcome::Failed, 0, None);
        assert_eq!(rec.prepared_upload_bytes, 3_950_584);
        assert_eq!(rec.wire_request_bytes, 0);
        assert_eq!(rec.total_upload_bytes, 0);
        assert_eq!(rec.confirmed_upload_bytes, 0);
        assert_eq!(rec.estimated_upload_bytes, 0);
        assert_eq!(rec.failed_upload_bytes, 0);
        assert_eq!(rec.net_saved_bytes, 0);
        assert_eq!(rec.upload_certainty, UploadCertainty::Confirmed);
        assert!(!rec.partial_estimated);
        assert_eq!(rec.failure_stage, FailureStage::TcpConnect);
        assert_eq!(rec.error_source, ErrorSource::LocalTransport);
    }
}
