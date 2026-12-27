//! 分阶段上传字节计数、15 类精细网络错误分类与连续网络异常轻量保护。
//!
//! 设计原则：
//! 1. **阶段准确**：DNS / TCP 建连 / TLS 握手 / 证书校验 / 建连超时 / 发送前断开 -> HTTP 请求体上传量为 0 B；
//!    上传途中中断 -> 通过流式分块计数记录已交付传输层的字节，并明确区分「传输层已交付」与「对端网卡实收」。
//! 2. **归因严谨**：严格区分本地 Zrouter 生成的 502/504 与上游真实返回的 HTTP 502/503/504，
//!    在无充分证据时绝不将异常武断归咎于 Clash、代理节点、中转站号池或防火墙。
//! 3. **故障隔离**：临时本地网络抖动与供应商自身故障分开记录，不因本地网络断开污染能力矩阵或长期误杀线路健康度；
//!    连续建连失败时按节流间隔主动清理失效空闲连接池，并在恢复后立即复位。
//! 4. **安全边界**：绝不修改系统代理、Clash 配置或网络设置，绝不主动探测收费模型接口，绝不关闭 TLS 证书校验。

use crate::proxy::ProxyError;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashSet, VecDeque},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

/// 流式请求体分块大小（16 KiB）：
/// 兼顾上传性能与中途断流时的字节粒度，同时配合显式 `Content-Length` 保持 HTTP/1.1 兼容性。
pub const STREAMING_BODY_CHUNK_BYTES: usize = 16 * 1024;

/// 上传字节统计的确定性等级。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UploadCertainty {
    /// 已确认（完整发送并收到上游 HTTP 响应，或确认在请求体发送前失败因此请求体上传为 0 B）
    #[default]
    Confirmed,
    /// 已交付给本地 HTTP 客户端传输层缓冲，但尚未收到上游响应（不等于对端网卡必然全部收妥）
    TransportDelivered,
    /// 估算值（例如旧版失败日志或无法观测精确偏移的传输写入失败）
    Estimated,
    /// 未知（无法确定实际上传量，绝不用完整请求体冒充实测值）
    Unknown,
}

impl UploadCertainty {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Confirmed => "confirmed",
            Self::TransportDelivered => "transport_delivered",
            Self::Estimated => "estimated",
            Self::Unknown => "unknown",
        }
    }

    pub fn from_str(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "confirmed" => Self::Confirmed,
            "transport_delivered" => Self::TransportDelivered,
            "estimated" => Self::Estimated,
            "unknown" => Self::Unknown,
            _ => Self::Estimated,
        }
    }
}

/// 请求失败所处的网络/协议阶段。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureStage {
    #[default]
    None,
    Dns,
    TcpConnect,
    TlsHandshake,
    TlsCert,
    ConnectTimeout,
    PreSend,
    BodyUpload,
    ResponseWait,
    UpstreamHttp,
    SseStream,
    ClientCancelled,
    NetworkChanged,
}

impl FailureStage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "",
            Self::Dns => "dns",
            Self::TcpConnect => "tcp_connect",
            Self::TlsHandshake => "tls_handshake",
            Self::TlsCert => "tls_cert",
            Self::ConnectTimeout => "connect_timeout",
            Self::PreSend => "pre_send",
            Self::BodyUpload => "body_upload",
            Self::ResponseWait => "response_wait",
            Self::UpstreamHttp => "upstream_http",
            Self::SseStream => "sse_stream",
            Self::ClientCancelled => "client_cancelled",
            Self::NetworkChanged => "network_changed",
        }
    }

    pub fn from_str(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "dns" => Self::Dns,
            "tcp_connect" => Self::TcpConnect,
            "tls_handshake" => Self::TlsHandshake,
            "tls_cert" => Self::TlsCert,
            "connect_timeout" => Self::ConnectTimeout,
            "pre_send" => Self::PreSend,
            "body_upload" => Self::BodyUpload,
            "response_wait" => Self::ResponseWait,
            "upstream_http" => Self::UpstreamHttp,
            "sse_stream" => Self::SseStream,
            "client_cancelled" => Self::ClientCancelled,
            "network_changed" => Self::NetworkChanged,
            _ => Self::None,
        }
    }

    pub fn label_zh(self) -> &'static str {
        match self {
            Self::None => "正常完成",
            Self::Dns => "DNS 解析",
            Self::TcpConnect => "TCP 建连",
            Self::TlsHandshake => "TLS 握手",
            Self::TlsCert => "TLS 证书校验",
            Self::ConnectTimeout => "连接超时",
            Self::PreSend => "请求体发送前",
            Self::BodyUpload => "请求体上传途中",
            Self::ResponseWait => "等待上游响应",
            Self::UpstreamHttp => "上游 HTTP 响应",
            Self::SseStream => "SSE 流式接收",
            Self::ClientCancelled => "客户端主动取消",
            Self::NetworkChanged => "本机网络状态变化",
        }
    }

    /// 是否确认发生在任何 HTTP 请求体字节发送之前（仅限建连/发前阶段；不含 `NetworkChanged`，因断网可能发生在上传途中或完整交付后）。
    pub fn is_before_body_send(self) -> bool {
        matches!(
            self,
            Self::Dns
                | Self::TcpConnect
                | Self::TlsHandshake
                | Self::TlsCert
                | Self::ConnectTimeout
                | Self::PreSend
        )
    }

    /// 是否属于建连阶段的网络故障（不含 `NetworkChanged`，避免把上传途中/完整上传后断网误归类为建连失败）。
    pub fn is_connect_stage(self) -> bool {
        matches!(
            self,
            Self::Dns
                | Self::TcpConnect
                | Self::TlsHandshake
                | Self::TlsCert
                | Self::ConnectTimeout
        )
    }
}

/// 故障来源归属：明确区分「Zrouter 本地传输异常生成的 502/504」与「上游真实返回的 HTTP 错误」。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorSource {
    #[default]
    None,
    LocalTransport,
    UpstreamHttp,
    Client,
}

impl ErrorSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "",
            Self::LocalTransport => "local_transport",
            Self::UpstreamHttp => "upstream_http",
            Self::Client => "client",
        }
    }

    pub fn from_str(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "local_transport" => Self::LocalTransport,
            "upstream_http" => Self::UpstreamHttp,
            "client" => Self::Client,
            _ => Self::None,
        }
    }
}

/// 15 类精细内部错误分类（用于内部诊断、流量归因与能力降级保护）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DetailedNetworkClass {
    DnsFailed,
    TcpConnectFailed,
    TlsHandshakeFailed,
    TlsCertFailed,
    ConnectTimeout,
    UploadInterrupted,
    ResponseTimeout,
    SseStreamInterrupted,
    UpstreamHttp400,
    UpstreamProcessingError400,
    UpstreamAuthFailed,
    UpstreamRateLimited,
    UpstreamHttp5xx,
    ProxyHtmlErrorPage,
    ClientCancelled,
    NetworkStateChanged,
}

impl DetailedNetworkClass {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DnsFailed => "dns_failed",
            Self::TcpConnectFailed => "tcp_connect_failed",
            Self::TlsHandshakeFailed => "tls_handshake_failed",
            Self::TlsCertFailed => "tls_cert_failed",
            Self::ConnectTimeout => "connect_timeout",
            Self::UploadInterrupted => "upload_interrupted",
            Self::ResponseTimeout => "response_timeout",
            Self::SseStreamInterrupted => "sse_stream_interrupted",
            Self::UpstreamHttp400 => "upstream_http_400",
            Self::UpstreamProcessingError400 => "upstream_processing_400",
            Self::UpstreamAuthFailed => "upstream_auth_failed",
            Self::UpstreamRateLimited => "upstream_rate_limited",
            Self::UpstreamHttp5xx => "upstream_http_5xx",
            Self::ProxyHtmlErrorPage => "proxy_html_error_page",
            Self::ClientCancelled => "client_cancelled",
            Self::NetworkStateChanged => "network_state_changed",
        }
    }

    pub fn stage(self) -> FailureStage {
        match self {
            Self::DnsFailed => FailureStage::Dns,
            Self::TcpConnectFailed => FailureStage::TcpConnect,
            Self::TlsHandshakeFailed => FailureStage::TlsHandshake,
            Self::TlsCertFailed => FailureStage::TlsCert,
            Self::ConnectTimeout => FailureStage::ConnectTimeout,
            Self::UploadInterrupted => FailureStage::BodyUpload,
            Self::ResponseTimeout => FailureStage::ResponseWait,
            Self::SseStreamInterrupted => FailureStage::SseStream,
            Self::UpstreamHttp400
            | Self::UpstreamProcessingError400
            | Self::UpstreamAuthFailed
            | Self::UpstreamRateLimited
            | Self::UpstreamHttp5xx
            | Self::ProxyHtmlErrorPage => FailureStage::UpstreamHttp,
            Self::ClientCancelled => FailureStage::ClientCancelled,
            Self::NetworkStateChanged => FailureStage::NetworkChanged,
        }
    }

    pub fn error_source(self) -> ErrorSource {
        match self {
            Self::DnsFailed
            | Self::TcpConnectFailed
            | Self::TlsHandshakeFailed
            | Self::TlsCertFailed
            | Self::ConnectTimeout
            | Self::UploadInterrupted
            | Self::ResponseTimeout
            | Self::SseStreamInterrupted
            | Self::NetworkStateChanged => ErrorSource::LocalTransport,
            Self::UpstreamHttp400
            | Self::UpstreamProcessingError400
            | Self::UpstreamAuthFailed
            | Self::UpstreamRateLimited
            | Self::UpstreamHttp5xx
            | Self::ProxyHtmlErrorPage => ErrorSource::UpstreamHttp,
            Self::ClientCancelled => ErrorSource::Client,
        }
    }

    /// 是否属于本地网络/连接层异常（此类异常严禁触发 gzip/zstd/增量上下文能力降级）。
    pub fn is_local_network_error(self) -> bool {
        matches!(
            self,
            Self::DnsFailed
                | Self::TcpConnectFailed
                | Self::TlsHandshakeFailed
                | Self::TlsCertFailed
                | Self::ConnectTimeout
                | Self::NetworkStateChanged
        )
    }

    pub fn title_zh(self) -> &'static str {
        match self {
            Self::DnsFailed => "连接建立失败（DNS 解析失败）",
            Self::TcpConnectFailed => "连接建立失败（TCP 连接中断或被拒）",
            Self::TlsHandshakeFailed => "连接建立失败（TLS 握手失败）",
            Self::TlsCertFailed => "连接建立失败（TLS 证书验证失败）",
            Self::ConnectTimeout => "连接建立超时",
            Self::UploadInterrupted => "请求体上传途中断流",
            Self::ResponseTimeout => "等待上游响应超时",
            Self::SseStreamInterrupted => "SSE 流式响应中途中断",
            Self::UpstreamHttp400 => "上游返回 HTTP 400（请求参数或格式错误）",
            Self::UpstreamProcessingError400 => "上游返回 HTTP 400（上游处理失败，具体原因未知）",
            Self::UpstreamAuthFailed => "上游鉴权或权限失败",
            Self::UpstreamRateLimited => "上游触发限流（HTTP 429）",
            Self::UpstreamHttp5xx => "上游返回 5xx 服务异常",
            Self::ProxyHtmlErrorPage => "代理或网关返回 HTML 错误页",
            Self::ClientCancelled => "客户端主动取消请求",
            Self::NetworkStateChanged => "本机网络接口状态发生变化",
        }
    }

    /// 中性、基于证据的排查建议（绝不武断归因于特定软件或号池）。
    pub fn suggestion_zh(self) -> &'static str {
        match self {
            Self::DnsFailed => "检查本机网络与 DNS 解析状态，稍后重试。",
            Self::TcpConnectFailed => "检查本机网络连接、代理链路及目标端点可达性。",
            Self::TlsHandshakeFailed => "检查当前网络链路稳定性或代理 TLS 转发状态。",
            Self::TlsCertFailed => "检查系统时间、根证书信任链或中间代理证书配置（Zrouter 不会关闭 TLS 校验）。",
            Self::ConnectTimeout => "网络连接超时，建议检查当前链路延迟或切换备用线路。",
            Self::UploadInterrupted => "请求体发送过程中连接断开，请检查网络稳定性或适当缩小单次图片负载。",
            Self::ResponseTimeout => "上游已接收请求但响应超时；为防重复计费/重复调用工具，请确认结果后再手动重试。",
            Self::SseStreamInterrupted => "流式输出在完成前中断，已保留本次真实上传与已接收下载量。",
            Self::UpstreamHttp400 => "请检查请求参数、模型名称、上下文长度或工具调用格式。",
            Self::UpstreamProcessingError400 => "HTTP 400 正文标注 upstream_error 但未给出具体原因，可手动重试或尝试切换备用线路；未自动降级压缩能力。",
            Self::UpstreamAuthFailed => "请检查该线路的 API Key、登录态或账号余额。",
            Self::UpstreamRateLimited => "已按 Retry-After 提示退避，请稍候或切换备用线路。",
            Self::UpstreamHttp5xx => "上游网关或后端服务返回 5xx 错误，可稍后重试或切换备用线路。",
            Self::ProxyHtmlErrorPage => "上游或中间网关返回了 HTML 错误页而非 JSON API 响应，请稍后重试或检查端点地址。",
            Self::ClientCancelled => "请求在完成前由客户端取消。",
            Self::NetworkStateChanged => "检测到网络接口切换或暂断，Zrouter 已清理旧连接池；待网络恢复后重试即可。",
        }
    }

    /// 生成内部诊断结构化摘要（脱敏、可读，同时保留原始故障原因与实际发生阶段）。
    pub fn format_diagnostic_summary_with_stage(
        self,
        actual_stage: FailureStage,
        delivered_body_bytes: u64,
        upstream_http_status: Option<u16>,
    ) -> String {
        let http_part = match upstream_http_status {
            Some(code) if code > 0 => format!("HTTP {code}"),
            _ => "未收到".to_owned(),
        };
        let stage_label = if actual_stage != FailureStage::None {
            actual_stage.label_zh()
        } else {
            self.stage().label_zh()
        };
        format!(
            "{} | 阶段：{} | 请求体上传：{} | 上游响应：{} | 建议：{}",
            self.title_zh(),
            stage_label,
            format_bytes_compact(delivered_body_bytes),
            http_part,
            self.suggestion_zh()
        )
    }

    /// 生成内部诊断结构化摘要（兼容旧调用，默认使用错误类型对应的默认阶段）。
    pub fn format_diagnostic_summary(
        self,
        delivered_body_bytes: u64,
        upstream_http_status: Option<u16>,
    ) -> String {
        self.format_diagnostic_summary_with_stage(
            self.stage(),
            delivered_body_bytes,
            upstream_http_status,
        )
    }
}

fn format_bytes_compact(bytes: u64) -> String {
    if bytes == 0 {
        return "0 B".to_owned();
    }
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    if bytes < 1024 * 1024 {
        return format!("{:.1} KiB", bytes as f64 / 1024.0);
    }
    format!("{:.2} MiB", bytes as f64 / (1024.0 * 1024.0))
}

/// 单次底层发送尝试的遥测结果（无论成功还是失败，均由 `send_upstream_tracked` 返回）。
#[derive(Debug, Clone, Default)]
pub struct SendTelemetry {
    pub prepared_body_bytes: u64,
    pub delivered_body_bytes: u64,
    /// 若复用连接在写入部分正文后失效并由底层透明重连，此处单独记录旧连接已交付的字节数，防止漏算或与新连接混叠。
    pub stale_retry_body_bytes: u64,
    pub upload_certainty: UploadCertainty,
    pub failure_stage: FailureStage,
    pub error_source: ErrorSource,
    pub detailed_error_class: String,
    pub connect_ms: Option<u64>,
    pub upload_ms: Option<u64>,
    pub ttfb_ms: Option<u64>,
    pub is_local_network_error: bool,
}

impl SendTelemetry {
    /// 根据收到的 HTTP 响应状态码与流式交付字节构造遥测：
    /// - `2xx` 成功响应且已交付完整请求体 -> `Confirmed`（上游已完整受理）；
    /// - 非 `2xx`（如上游提前返回 `413/401/403/429/502`）：无法证明对端已完整读取正文，
    ///   若 `delivered == 0` 标为 `Confirmed`（确认未发正文），若 `delivered > 0` 保守标为 `TransportDelivered`，
    ///   绝不过度标为 `Confirmed`！
    pub fn for_http_response(
        status_code: u16,
        prepared_body_bytes: u64,
        delivered_body_bytes: u64,
        elapsed_ms: u64,
        connect_ms: Option<u64>,
        upload_ms: Option<u64>,
    ) -> Self {
        let clamped = delivered_body_bytes.min(prepared_body_bytes);
        let is_2xx = (200..300).contains(&status_code);
        let (effective_delivered, certainty) = if prepared_body_bytes == 0 {
            (0, UploadCertainty::Confirmed)
        } else if is_2xx {
            if clamped >= prepared_body_bytes {
                (prepared_body_bytes, UploadCertainty::Confirmed)
            } else {
                (clamped, UploadCertainty::TransportDelivered)
            }
        } else if clamped == 0 {
            // 上游在请求体尚未交付任何字节前即拒收（例如仅凭请求头返回 401/413）
            (0, UploadCertainty::Confirmed)
        } else {
            // 上游提前返回 4xx/5xx，客户端可能已向本地套接字写入部分或全部请求体，
            // 但无法证实对端完整接收，保守记为 TransportDelivered
            (clamped, UploadCertainty::TransportDelivered)
        };
        Self {
            prepared_body_bytes,
            delivered_body_bytes: effective_delivered,
            stale_retry_body_bytes: 0,
            upload_certainty: certainty,
            failure_stage: FailureStage::None,
            error_source: ErrorSource::None,
            detailed_error_class: String::new(),
            connect_ms,
            upload_ms,
            ttfb_ms: Some(elapsed_ms),
            is_local_network_error: false,
        }
    }

    #[allow(dead_code)]
    pub fn success(
        prepared_body_bytes: u64,
        delivered_body_bytes: u64,
        elapsed_ms: u64,
        connect_ms: Option<u64>,
        upload_ms: Option<u64>,
    ) -> Self {
        Self::for_http_response(
            200,
            prepared_body_bytes,
            delivered_body_bytes,
            elapsed_ms,
            connect_ms,
            upload_ms,
        )
    }
}

/// First and final hand-off of the body to the local HTTP transport.
/// The first interval includes pool wait and setup, not necessarily a new TCP connection.
#[derive(Clone, Default)]
pub(crate) struct UploadTiming {
    first: Arc<std::sync::OnceLock<Instant>>,
    last: Arc<std::sync::OnceLock<Instant>>,
}

impl UploadTiming {
    pub(crate) fn mark(&self, first: bool, last: bool) {
        if first || last {
            let now = Instant::now();
            if first {
                let _ = self.first.set(now);
            }
            if last {
                let _ = self.last.set(now);
            }
        }
    }

    pub(crate) fn apply(&self, start: Instant, telemetry: &mut SendTelemetry) {
        if let (Some(first), Some(last)) = (self.first.get(), self.last.get()) {
            let ready = first.saturating_duration_since(start).as_millis() as u64;
            let done = last.saturating_duration_since(start).as_millis() as u64;
            if telemetry.ttfb_ms.is_some_and(|ms| done <= ms) {
                telemetry.connect_ms = Some(ready);
                telemetry.upload_ms = Some(done.saturating_sub(ready));
            }
        }
    }
}

/// 将 `Bytes` 包装为 16 KiB 零拷贝分块流，实时记录被 HTTP 客户端传输层读取交付的字节数。
///
/// 配合请求上显式设置的 `Content-Length` 头使用：
/// - 保持与普通定长请求相同的 HTTP/1.1 线协议（不触发分块编码 `Transfer-Encoding: chunked`）；
/// - 建连（DNS / TCP / TLS）失败时传输层尚未发送正文，配合 `is_connect()` 判定可将请求体上传量精确记为 0 B；
/// - 上传途中连接中断时，可通过 `counter` 观测已交付给本地传输层的字节，并标注为 `TransportDelivered`。
pub fn build_counting_body(bytes: Bytes, counter: Arc<AtomicU64>) -> reqwest::Body {
    timed_counting_body(bytes, counter, UploadTiming::default())
}

pub(crate) fn timed_counting_body(
    bytes: Bytes,
    counter: Arc<AtomicU64>,
    timing: UploadTiming,
) -> reqwest::Body {
    if bytes.is_empty() {
        return reqwest::Body::default();
    }
    let total = bytes.len();
    let stream = futures::stream::unfold((bytes, 0usize, counter, timing), move |(buf, offset, ctr, timing)| async move {
        if offset >= total {
            return None;
        }
        let end = (offset + STREAMING_BODY_CHUNK_BYTES).min(total);
        let chunk = buf.slice(offset..end);
        ctr.fetch_add(chunk.len() as u64, Ordering::Relaxed);
        timing.mark(offset == 0, end == total);
        Some((Ok::<Bytes, std::io::Error>(chunk), (buf, end, ctr, timing)))
    });
    reqwest::Body::wrap_stream(stream)
}

/// 仅测试环境可用的真实发送链故障注入器：
/// 在真实 `build_counting_body` 实际读取交付满 `fail_after_bytes` 字节后注入指定 OS 网络错误，
/// 用于端到端验证本地无法安全断网复现的 `network is unreachable` / `network changed` / `network is down` 等场景。
#[cfg(test)]
pub(crate) mod test_fault_injection {
    use super::*;
    use std::sync::{Mutex, OnceLock};

    #[derive(Debug, Clone)]
    pub(crate) struct InjectedBodyFault {
        pub url_contains: String,
        pub fail_after_bytes: u64,
        pub error_message: String,
        pub remaining_triggers: usize,
    }

    static INJECTED_FAULT: OnceLock<Mutex<Option<InjectedBodyFault>>> = OnceLock::new();

    fn slot() -> &'static Mutex<Option<InjectedBodyFault>> {
        INJECTED_FAULT.get_or_init(|| Mutex::new(None))
    }

    pub(crate) struct TestFaultGuard;

    impl Drop for TestFaultGuard {
        fn drop(&mut self) {
            if let Ok(mut g) = slot().lock() {
                *g = None;
            }
        }
    }

    pub(crate) fn arm_once(
        url_contains: impl Into<String>,
        fail_after_bytes: u64,
        error_message: impl Into<String>,
    ) -> TestFaultGuard {
        if let Ok(mut g) = slot().lock() {
            *g = Some(InjectedBodyFault {
                url_contains: url_contains.into(),
                fail_after_bytes,
                error_message: error_message.into(),
                remaining_triggers: 1,
            });
        }
        TestFaultGuard
    }

    pub(crate) fn take_matching_for_url(url: &str) -> Option<(u64, String)> {
        let mut g = slot().lock().ok()?;
        let matched = g
            .as_ref()
            .is_some_and(|f| f.remaining_triggers > 0 && url.contains(&f.url_contains));
        if !matched {
            return None;
        }
        let fault = g.as_mut()?;
        fault.remaining_triggers = fault.remaining_triggers.saturating_sub(1);
        let out = (fault.fail_after_bytes, fault.error_message.clone());
        if fault.remaining_triggers == 0 {
            *g = None;
        }
        Some(out)
    }

    pub(crate) fn build_counting_body_with_fault(
        bytes: Bytes,
        counter: Arc<AtomicU64>,
        fail_after_bytes: u64,
        error_message: String,
    ) -> reqwest::Body {
        let total = bytes.len();
        let stream = futures::stream::unfold(
            (bytes, 0usize, counter, fail_after_bytes, error_message, false),
            move |(buf, offset, ctr, threshold, msg, failed)| async move {
                if failed {
                    return None;
                }
                if (offset as u64) >= threshold {
                    return Some((
                        Err::<Bytes, std::io::Error>(std::io::Error::other(msg.clone())),
                        (buf, offset, ctr, threshold, msg, true),
                    ));
                }
                if offset >= total {
                    return None;
                }
                let remaining_until_fault = threshold.saturating_sub(offset as u64) as usize;
                let step = STREAMING_BODY_CHUNK_BYTES
                    .min(remaining_until_fault.max(1))
                    .min(total - offset);
                let end = offset + step;
                let chunk = buf.slice(offset..end);
                ctr.fetch_add(chunk.len() as u64, Ordering::Relaxed);
                Some((
                    Ok::<Bytes, std::io::Error>(chunk),
                    (buf, end, ctr, threshold, msg, false),
                ))
            },
        );
        reqwest::Body::wrap_stream(stream)
    }
}

/// 根据 `reqwest::Error` 原因链 + 流式上传计数，精确判定失败阶段、确定性与真实交付字节。
pub fn classify_reqwest_transport_failure(
    error: &reqwest::Error,
    prepared_body_bytes: u64,
    streamed_bytes: u64,
    elapsed_ms: u64,
) -> (DetailedNetworkClass, SendTelemetry) {
    let chain = crate::proxy::error::describe_error_chain(error);
    let lower = chain.to_ascii_lowercase();
    let io_kind = find_root_io_error_kind(error);
    let is_connect = error.is_connect();
    let is_timeout = error.is_timeout();

    let class = classify_transport_chain(
        &lower,
        io_kind,
        is_connect,
        is_timeout,
        streamed_bytes,
        prepared_body_bytes,
    );

    let (delivered, certainty, failure_stage) = finalize_failure_accounting(
        class,
        prepared_body_bytes,
        streamed_bytes,
        is_connect,
        true,
    );

    let telemetry = SendTelemetry {
        prepared_body_bytes,
        delivered_body_bytes: delivered,
        stale_retry_body_bytes: 0,
        upload_certainty: certainty,
        failure_stage,
        error_source: class.error_source(),
        detailed_error_class: class.as_str().to_owned(),
        connect_ms: if failure_stage.is_connect_stage()
            || (failure_stage == FailureStage::NetworkChanged && delivered == 0)
        {
            Some(elapsed_ms)
        } else {
            None
        },
        upload_ms: if failure_stage == FailureStage::BodyUpload {
            Some(elapsed_ms)
        } else {
            None
        },
        ttfb_ms: None,
        is_local_network_error: class.is_local_network_error(),
    };
    (class, telemetry)
}

/// 根据 `hyper_client` 路径的错误文本 + 套接字已写请求体字节，精确判定失败阶段与真实交付字节。
pub fn classify_hyper_transport_failure(
    error: &ProxyError,
    prepared_body_bytes: u64,
    socket_body_bytes_written: u64,
    known_pre_send: bool,
    elapsed_ms: u64,
) -> (DetailedNetworkClass, SendTelemetry) {
    classify_hyper_transport_failure_with_observation(
        error,
        prepared_body_bytes,
        socket_body_bytes_written,
        known_pre_send,
        true,
        elapsed_ms,
    )
}

/// 同 [`classify_hyper_transport_failure`]，但允许显式声明是否具备流式字节观测能力；
/// 当 `count_observed == false` 且无法确认为建连前失败时，绝不伪造 `0 B Confirmed`，而是标为 `Unknown`。
pub fn classify_hyper_transport_failure_with_observation(
    error: &ProxyError,
    prepared_body_bytes: u64,
    socket_body_bytes_written: u64,
    known_pre_send: bool,
    count_observed: bool,
    elapsed_ms: u64,
) -> (DetailedNetworkClass, SendTelemetry) {
    let msg = error.to_string();
    let lower = msg.to_ascii_lowercase();
    let is_timeout = matches!(error, ProxyError::Timeout(_))
        || lower.contains("timeout")
        || lower.contains("timed out");
    let is_connect = known_pre_send
        || lower.contains("tcp connect failed")
        || lower.contains("proxy tcp connect")
        || lower.contains("tls handshake failed")
        || lower.contains("proxy tls handshake")
        || lower.contains("connect write failed")
        || lower.contains("connect read failed")
        || lower.contains("connect rejected")
        || lower.contains("dns error")
        || lower.contains("failed to lookup address");

    let class = classify_transport_chain(
        &lower,
        None,
        is_connect,
        is_timeout,
        socket_body_bytes_written,
        prepared_body_bytes,
    );

    let (delivered, certainty, failure_stage) = finalize_failure_accounting(
        class,
        prepared_body_bytes,
        socket_body_bytes_written,
        is_connect,
        count_observed,
    );

    let telemetry = SendTelemetry {
        prepared_body_bytes,
        delivered_body_bytes: delivered,
        stale_retry_body_bytes: 0,
        upload_certainty: certainty,
        failure_stage,
        error_source: class.error_source(),
        detailed_error_class: class.as_str().to_owned(),
        connect_ms: if failure_stage.is_connect_stage()
            || (failure_stage == FailureStage::NetworkChanged && delivered == 0)
        {
            Some(elapsed_ms)
        } else {
            None
        },
        upload_ms: if failure_stage == FailureStage::BodyUpload {
            Some(elapsed_ms)
        } else {
            None
        },
        ttfb_ms: None,
        is_local_network_error: class.is_local_network_error(),
    };
    (class, telemetry)
}

fn find_root_io_error_kind(error: &(dyn std::error::Error + 'static)) -> Option<std::io::ErrorKind> {
    let mut cur = Some(error);
    let mut last = None;
    while let Some(cause) = cur {
        if let Some(io) = cause.downcast_ref::<std::io::Error>() {
            last = Some(io.kind());
        }
        cur = cause.source();
    }
    last
}

fn classify_transport_chain(
    lower: &str,
    io_kind: Option<std::io::ErrorKind>,
    is_connect: bool,
    is_timeout: bool,
    delivered_bytes: u64,
    prepared_body_bytes: u64,
) -> DetailedNetworkClass {
    if lower.contains("cancel") || lower.contains("aborted by client") {
        return DetailedNetworkClass::ClientCancelled;
    }
    if lower.contains("dns error")
        || lower.contains("failed to lookup address")
        || lower.contains("nodename nor servname")
        || lower.contains("no such host")
        || lower.contains("temporary failure in name resolution")
    {
        return DetailedNetworkClass::DnsFailed;
    }
    if lower.contains("certificate")
        || lower.contains("cert authority")
        || lower.contains("unknown cert")
        || lower.contains("bad cert")
        || lower.contains("untrusted cert")
        || lower.contains("expired cert")
        || lower.contains("x509")
        || lower.contains("unknownissuer")
        || lower.contains("unknown issuer")
        || lower.contains("unknownca")
        || lower.contains("unknown_ca")
        || lower.contains("unknown ca")
        || lower.contains("cert") && (lower.contains("verify") || lower.contains("invalid") || lower.contains("expired"))
        || lower.contains("notvalidforname")
        || lower.contains("notvalidyet")
        || lower.contains("badcertificate")
        || lower.contains("bad_certificate")
        || lower.contains("self-signed")
        || lower.contains("self signed")
        // Windows Schannel 证书校验 HRESULT（兼容中英文 Windows 本地化错误文本）
        || lower.contains("-2146893019") // SEC_E_UNTRUSTED_ROOT (0x80090325)
        || lower.contains("0x80090325")
        || lower.contains("-2146893022") // SEC_E_WRONG_PRINCIPAL (0x80090322)
        || lower.contains("0x80090322")
        || lower.contains("-2146893016") // SEC_E_CERT_EXPIRED (0x80090328)
        || lower.contains("0x80090328")
        || lower.contains("-2146893017") // SEC_E_CERT_UNKNOWN (0x80090327)
        || lower.contains("0x80090327")
        || lower.contains("-2146762487") // CERT_E_UNTRUSTEDROOT
        || lower.contains("-2146762495") // CERT_E_EXPIRED
        || lower.contains("-2146762481") // CERT_E_CN_NO_MATCH
        || lower.contains("-2146762486") // CERT_E_CHAINING
    {
        return DetailedNetworkClass::TlsCertFailed;
    }
    if lower.contains("tls")
        || lower.contains("handshake")
        || lower.contains("ssl")
        || lower.contains("schannel")
        || lower.contains("unexpected eof without close_notify")
        || lower.contains("record overflow")
        || lower.contains("bad record mac")
        || lower.contains("illegal parameter")
        || lower.contains("decode error")
        || lower.contains("decrypt error")
        || lower.contains("protocol version")
        || lower.contains("received corrupt message")
        || lower.contains("corruptmessage")
        || lower.contains("invalid peer message")
        || lower.contains("received fatal alert")
        || lower.contains("inappropriatemessage")
        || lower.contains("invalidcontenttype")
        || lower.contains("peer is incompatible")
        || lower.contains("protocolversion")
        || lower.contains("unrecognizedname")
        // Windows Schannel TLS 握手与记录解析错误（兼容中英文 Windows 本地化错误文本）
        || lower.contains("the token supplied to the function is invalid")
        || lower.contains("the message received was unexpected or badly formatted")
        || lower.contains("do not possess a common algorithm")
        || lower.contains("the specified data could not be decrypted")
        || lower.contains("-2146893048") // SEC_E_INVALID_TOKEN (0x80090308)
        || lower.contains("0x80090308")
        || lower.contains("-2146893018") // SEC_E_ILLEGAL_MESSAGE (0x80090326)
        || lower.contains("0x80090326")
        || lower.contains("-2146893007") // SEC_E_ALGORITHM_MISMATCH (0x80090331)
        || lower.contains("0x80090331")
        || lower.contains("-2146893008") // SEC_E_DECRYPT_FAILURE (0x80090330)
        || lower.contains("0x80090330")
        || lower.contains("-2146893032") // SEC_E_INCOMPLETE_MESSAGE (0x80090318)
        || lower.contains("0x80090318")
    {
        return DetailedNetworkClass::TlsHandshakeFailed;
    }
    if lower.contains("network is unreachable")
        || lower.contains("network is down")
        || lower.contains("no route to host")
        || lower.contains("host is unreachable")
        || lower.contains("enetdown")
        || lower.contains("enetunreach")
        || lower.contains("ehostunreach")
        || lower.contains("eaddrnotavail")
        || lower.contains("network changed")
        || matches!(
            io_kind,
            Some(std::io::ErrorKind::AddrNotAvailable)
        )
    {
        return DetailedNetworkClass::NetworkStateChanged;
    }
    if is_timeout {
        // 已开始向传输层交付部分正文后发生超时 -> 上传阻塞/中断超时（绝不误归为建连超时或等待响应超时）
        if delivered_bytes > 0 && delivered_bytes < prepared_body_bytes {
            return DetailedNetworkClass::UploadInterrupted;
        }
        if is_connect || lower.contains("connect timeout") || lower.contains("connect timed out") {
            return DetailedNetworkClass::ConnectTimeout;
        }
        if delivered_bytes == 0 && prepared_body_bytes > 0 && lower.contains("connect") {
            return DetailedNetworkClass::ConnectTimeout;
        }
        return DetailedNetworkClass::ResponseTimeout;
    }
    if is_connect
        || lower.contains("client error (connect)")
        || lower.contains("tcp connect error")
        || lower.contains("tcp connect failed")
        || lower.contains("connection refused")
        || lower.contains("proxy connect")
        || matches!(
            io_kind,
            Some(std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::PermissionDenied)
        )
    {
        return DetailedNetworkClass::TcpConnectFailed;
    }
    if delivered_bytes > 0 && delivered_bytes < prepared_body_bytes {
        return DetailedNetworkClass::UploadInterrupted;
    }
    if delivered_bytes >= prepared_body_bytes && prepared_body_bytes > 0 {
        if lower.contains("write failed")
            || lower.contains("flush failed")
            || lower.contains("body write")
            || lower.contains("broken pipe")
        {
            return DetailedNetworkClass::UploadInterrupted;
        }
        return DetailedNetworkClass::ResponseTimeout;
    }
    if lower.contains("sendrequest")
        || lower.contains("write failed")
        || lower.contains("flush failed")
        || lower.contains("broken pipe")
        || lower.contains("body write")
        || lower.contains("connection reset")
        || lower.contains("connection closed before message completed")
    {
        return DetailedNetworkClass::UploadInterrupted;
    }
    DetailedNetworkClass::TcpConnectFailed
}

/// 将「错误原因 (`class`)」与「请求体实际发送阶段 (`FailureStage`) 及上传核算」严格解耦：
/// 1. 只要观测到可信的非零交付字节（`clamped > 0`），绝不因 `NetworkStateChanged` 或任意错误分类强行清零！
///    - 若 `is_connect` 同时为真（异常/矛盾信号），仍保留已交付字节并降级为 `Estimated`；
///    - 若 `clamped < prepared_body_bytes`，记为 `(clamped, TransportDelivered, BodyUpload)`；
///    - 若 `clamped == prepared_body_bytes`，底层写/flush 错标 `BodyUpload`，其余（含完整交付后断网）标 `ResponseWait` + `TransportDelivered`。
/// 2. 仅当交付字节为 0 时：
///    - 确认建连/发前阶段失败（DNS / TCP / TLS / 证书 / ConnectTimeout / 0B 断网 / `is_connect`）-> `(0, Confirmed, stage)`；
///    - 有流式计数证实为 0 的发前断流 -> `(0, Confirmed, PreSend)`；
///    - 缺少交付观测证据且非建连前错误 -> `(0, Unknown, stage)`，不伪造实测确认也不强行记整包。
fn finalize_failure_accounting(
    class: DetailedNetworkClass,
    prepared_body_bytes: u64,
    streamed_bytes: u64,
    is_connect: bool,
    count_observed: bool,
) -> (u64, UploadCertainty, FailureStage) {
    let stage = class.stage();
    let clamped = streamed_bytes.min(prepared_body_bytes);

    // 优先级 1：已有可信的非零交付计数 -> 绝不清零，严格按真实发送阶段保留已交付字节！
    if clamped > 0 {
        let actual_stage = if clamped < prepared_body_bytes {
            FailureStage::BodyUpload
        } else if class == DetailedNetworkClass::UploadInterrupted {
            FailureStage::BodyUpload
        } else if class == DetailedNetworkClass::ClientCancelled {
            FailureStage::ClientCancelled
        } else {
            FailureStage::ResponseWait
        };
        let certainty = if is_connect || stage.is_before_body_send() {
            // 矛盾信号（建连阶段标记与非零交付并存）：绝不丢弃已交付字节，保守标记 Estimated
            UploadCertainty::Estimated
        } else {
            UploadCertainty::TransportDelivered
        };
        return (clamped, certainty, actual_stage);
    }

    // 优先级 2（clamped == 0）：明确确认请求体尚未发送 -> 0 B Confirmed
    if is_connect || stage.is_before_body_send() {
        return (0, UploadCertainty::Confirmed, stage);
    }

    if prepared_body_bytes == 0 {
        return (0, UploadCertainty::Confirmed, stage);
    }

    // 网络状态变化且非建连标记时：仅在具备真实流式观测证实为 0 B 时记 Confirmed，
    // 缺少观测证据（count_observed == false）必须标为 Unknown，绝不伪造 0 B Confirmed！
    if class == DetailedNetworkClass::NetworkStateChanged {
        return if count_observed {
            (0, UploadCertainty::Confirmed, stage)
        } else {
            (0, UploadCertainty::Unknown, stage)
        };
    }

    if class == DetailedNetworkClass::ClientCancelled {
        return if count_observed {
            (0, UploadCertainty::Confirmed, FailureStage::ClientCancelled)
        } else {
            (0, UploadCertainty::Unknown, FailureStage::ClientCancelled)
        };
    }

    // 经过流式计数观测、确认为 0 字节读出的发前断流 -> PreSend + 0 B Confirmed
    if count_observed {
        return (0, UploadCertainty::Confirmed, FailureStage::PreSend);
    }

    // 缺乏观测证据时严禁伪造 Confirmed 或整包上传量 -> 标记 Unknown
    (0, UploadCertainty::Unknown, stage)
}

/// 检测上游返回是否为代理/网关 HTML 错误页（而非 JSON API 错误响应）。
pub fn is_html_error_page(content_type: Option<&str>, body: &str) -> bool {
    if content_type.is_some_and(|ct| ct.to_ascii_lowercase().contains("text/html")) {
        return true;
    }
    let trimmed = body.trim_start();
    if trimmed.is_empty() {
        return false;
    }
    let prefix: String = trimmed.chars().take(128).collect();
    let lower = prefix.to_ascii_lowercase();
    lower.starts_with("<!doctype html") || lower.starts_with("<html") || lower.contains("<title>")
}

/// 检测 HTTP 400 中状态码与错误正文语义不一致的 `upstream_error`（例如中转网关把未知上游故障包装成 HTTP 400）。
///
/// 严格排除明确的客户端参数错误、上下文超限、工具调用错误或能力不支持错误，避免误伤正常 400 处理。
pub fn is_upstream_processing_error_400(status: u16, raw_body: &str) -> bool {
    if status != 400 {
        return false;
    }
    let Ok(val) = serde_json::from_str::<serde_json::Value>(raw_body) else {
        return false;
    };
    let code = val
        .pointer("/error/code")
        .or_else(|| val.get("code"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if code != "upstream_error" {
        return false;
    }
    let msg = val
        .pointer("/error/message")
        .or_else(|| val.get("message"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .to_ascii_lowercase();
    const CLIENT_PARAM_HINTS: &[&str] = &[
        "context_length",
        "context window",
        "maximum context",
        "max_tokens",
        "max_output_tokens",
        "missing required",
        "unknown parameter",
        "invalid parameter",
        "schema",
        "tool_call",
        "function_call",
        "previous_response_id",
        "file_id",
        "content-encoding",
        "unsupported encoding",
    ];
    !CLIENT_PARAM_HINTS.iter().any(|h| msg.contains(h))
}

/// 连续本地网络故障轻量保护器（与供应商自身故障分离）：
/// - 在滑动窗口内记录本地建连失败（DNS / TCP / TLS / ConnectTimeout / NetworkChanged）；
/// - 连续失败达到阈值时按节流频率清理空闲 HTTP/TCP 连接池，防止网络抖动恢复后继续复用半开死连接；
/// - 识别「多供应商共享同一本机网络异常」场景，避免误将所有健康线路永久打入熔断或放大无效重试；
/// - 任何一次成功响应立即复位异常状态；绝不长时间阻断正常请求或拦截用户手动切线/重试。
#[derive(Debug)]
struct NetworkGuardInner {
    recent_connect_failures: VecDeque<(Instant, String)>,
    consecutive_local_failures: u32,
    last_pool_eviction_at: Option<Instant>,
    pool_evictions: u64,
    anomaly_entered_at: Option<Instant>,
}

impl Default for NetworkGuardInner {
    fn default() -> Self {
        Self {
            recent_connect_failures: VecDeque::new(),
            consecutive_local_failures: 0,
            last_pool_eviction_at: None,
            pool_evictions: 0,
            anomaly_entered_at: None,
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct NetworkFaultDecision {
    /// 是否检测到本机连续网络异常（如短时断网/接口切换）
    #[allow(dead_code)]
    pub local_network_anomaly: bool,
    /// 本次是否触发了失效连接池清理
    pub evicted_idle_pools: bool,
    /// 建议给连续故障转移施加的短时退避（严格上限 ≤ 1000ms，不阻塞用户）
    pub short_backoff: Option<Duration>,
    /// 本次建连失败是否应视为「本机网络异常」而非「供应商自身故障」（防止多条健康线路集体误熔断）
    pub treat_as_local_outage_not_provider_fault: bool,
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NetworkGuardSnapshot {
    pub consecutive_local_failures: u32,
    pub recent_window_failures: usize,
    pub local_network_anomaly: bool,
    pub pool_evictions: u64,
}

#[derive(Default)]
pub struct NetworkHealthGuard {
    inner: Mutex<NetworkGuardInner>,
}

impl NetworkHealthGuard {
    const WINDOW: Duration = Duration::from_secs(30);
    const EVICT_MIN_INTERVAL: Duration = Duration::from_secs(3);
    const ANOMALY_TTL: Duration = Duration::from_secs(15);

    /// 记录一次成功连上上游（收到任意 HTTP 响应均说明本地网络通路已恢复），立即清除本地网络异常状态。
    pub fn record_transport_reachable(&self) {
        if let Ok(mut g) = self.inner.lock() {
            g.consecutive_local_failures = 0;
            g.anomaly_entered_at = None;
            g.recent_connect_failures.clear();
        }
    }

    /// 记录一次本地传输/建连阶段失败，返回连接池清理、短时退避及供应商健康度隔离决策。
    pub fn record_local_connect_failure(
        &self,
        provider_id: &str,
        class: DetailedNetworkClass,
        trigger_pool_eviction: bool,
    ) -> NetworkFaultDecision {
        if !class.is_local_network_error() {
            return NetworkFaultDecision::default();
        }
        let now = Instant::now();
        let mut should_evict = false;
        let decision = {
            let Ok(mut g) = self.inner.lock() else {
                return NetworkFaultDecision::default();
            };
            while let Some((ts, _)) = g.recent_connect_failures.front() {
                if now.duration_since(*ts) > Self::WINDOW {
                    g.recent_connect_failures.pop_front();
                } else {
                    break;
                }
            }
            g.recent_connect_failures
                .push_back((now, provider_id.to_owned()));
            g.consecutive_local_failures = g.consecutive_local_failures.saturating_add(1);

            let distinct_provider_count = g
                .recent_connect_failures
                .iter()
                .map(|(_, pid)| pid.as_str())
                .collect::<HashSet<_>>()
                .len();

            // 判定本地网络异常的证据条件：
            // 1. OS 明确报告网络状态变化（ENETDOWN / ENETUNREACH / EADDRNOTAVAIL）；
            // 2. 30 秒内至少 2 家不同供应商同时在建连阶段失败；
            // 3. 连续 3 次及以上本地建连阶段失败。
            let is_anomaly = class == DetailedNetworkClass::NetworkStateChanged
                || distinct_provider_count >= 2
                || g.consecutive_local_failures >= 3;

            if is_anomaly {
                g.anomaly_entered_at = Some(now);
            }

            // 连续 2 次建连失败或网络状态变化时清理失效连接池（按 3 秒节流，避免并发风暴重复重建客户端）
            let evict_allowed = g
                .last_pool_eviction_at
                .is_none_or(|prev| now.duration_since(prev) >= Self::EVICT_MIN_INTERVAL);
            if trigger_pool_eviction
                && evict_allowed
                && (class == DetailedNetworkClass::NetworkStateChanged
                    || g.consecutive_local_failures >= 2)
            {
                g.last_pool_eviction_at = Some(now);
                g.pool_evictions = g.pool_evictions.saturating_add(1);
                should_evict = true;
            }

            // 有界短时退避：仅在连续本地建连失败 >= 3 次时施加 250ms -> 500ms -> 800ms 上限，不长期阻塞
            let short_backoff = if g.consecutive_local_failures >= 3 {
                let ms = match g.consecutive_local_failures {
                    3 => 250,
                    4 => 500,
                    _ => 800,
                };
                Some(Duration::from_millis(ms))
            } else {
                None
            };

            // 只有在有充分证据表明是本机网络异常（OS 网络断开或多供应商同时建连失败）时，
            // 才将故障与单供应商健康度解耦，避免单家线路真挂掉时不触发熔断。
            let treat_as_local_outage = class == DetailedNetworkClass::NetworkStateChanged
                || distinct_provider_count >= 2;

            NetworkFaultDecision {
                local_network_anomaly: is_anomaly,
                evicted_idle_pools: should_evict,
                short_backoff,
                treat_as_local_outage_not_provider_fault: treat_as_local_outage,
            }
        };

        if should_evict {
            crate::proxy::http_client::evict_idle_connections_on_network_fault();
            crate::proxy::upstream_pool::UpstreamPool::global().clear_idle();
        }
        decision
    }

    pub fn snapshot(&self) -> NetworkGuardSnapshot {
        let now = Instant::now();
        let Ok(mut g) = self.inner.lock() else {
            return NetworkGuardSnapshot::default();
        };
        while let Some((ts, _)) = g.recent_connect_failures.front() {
            if now.duration_since(*ts) > Self::WINDOW {
                g.recent_connect_failures.pop_front();
            } else {
                break;
            }
        }
        let anomaly_active = g
            .anomaly_entered_at
            .is_some_and(|at| now.duration_since(at) < Self::ANOMALY_TTL);
        if !anomaly_active {
            g.anomaly_entered_at = None;
        }
        NetworkGuardSnapshot {
            consecutive_local_failures: g.consecutive_local_failures,
            recent_window_failures: g.recent_connect_failures.len(),
            local_network_anomaly: anomaly_active,
            pool_evictions: g.pool_evictions,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upload_intervals_need_complete_ordered_observations() {
        let t = UploadTiming::default();
        let start = Instant::now();
        let mut tel = SendTelemetry::success(32, 32, 50, None, None);
        t.first.set(start + Duration::from_millis(8)).unwrap();
        t.apply(start, &mut tel);
        assert_eq!((tel.connect_ms, tel.upload_ms), (None, None));
        t.last.set(start + Duration::from_millis(20)).unwrap();
        t.apply(start, &mut tel);
        assert_eq!((tel.connect_ms, tel.upload_ms), (Some(8), Some(12)));
        let mut early = SendTelemetry::success(32, 32, 15, None, None);
        t.apply(start, &mut early);
        assert_eq!((early.connect_ms, early.upload_ms), (None, None));
    }

    #[test]
    fn upstream_processing_error_400_distinguished_from_param_400() {
        let real_case = r#"{"error":{"code":"upstream_error","message":"The upstream request could not be completed.","type":"invalid_request_error"}}"#;
        assert!(is_upstream_processing_error_400(400, real_case));
        assert!(!is_upstream_processing_error_400(502, real_case));

        let ctx_overflow = r#"{"error":{"code":"upstream_error","message":"maximum context length exceeded","type":"invalid_request_error"}}"#;
        assert!(!is_upstream_processing_error_400(400, ctx_overflow));

        let normal_400 = r#"{"error":{"code":"invalid_model","message":"model not found","type":"invalid_request_error"}}"#;
        assert!(!is_upstream_processing_error_400(400, normal_400));
    }

    #[test]
    fn html_error_page_detection() {
        assert!(is_html_error_page(Some("text/html; charset=utf-8"), "plain"));
        assert!(is_html_error_page(
            None,
            "<!DOCTYPE html><html><head><title>502 Bad Gateway</title></head></html>"
        ));
        assert!(!is_html_error_page(
            Some("application/json"),
            r#"{"error":{"message":"bad gateway"}}"#
        ));
    }

    #[test]
    fn pre_send_connect_failures_always_record_zero_body_upload() {
        let prepared = 3_950_584u64;
        for (msg, expected_class, expected_stage) in [
            (
                "error sending request: dns error: failed to lookup address information",
                DetailedNetworkClass::DnsFailed,
                FailureStage::Dns,
            ),
            (
                "error sending request: client error (Connect): connection closed via error",
                DetailedNetworkClass::TcpConnectFailed,
                FailureStage::TcpConnect,
            ),
            (
                "TLS handshake failed: unexpected eof",
                DetailedNetworkClass::TlsHandshakeFailed,
                FailureStage::TlsHandshake,
            ),
            (
                "invalid peer certificate: UnknownIssuer",
                DetailedNetworkClass::TlsCertFailed,
                FailureStage::TlsCert,
            ),
            (
                "network is unreachable (os error 51)",
                DetailedNetworkClass::NetworkStateChanged,
                FailureStage::NetworkChanged,
            ),
        ] {
            let err = ProxyError::ForwardFailed(msg.to_owned());
            let (class, tel) = classify_hyper_transport_failure(&err, prepared, 0, true, 120);
            assert_eq!(class, expected_class, "msg={msg}");
            assert_eq!(tel.failure_stage, expected_stage, "msg={msg}");
            assert_eq!(tel.delivered_body_bytes, 0, "connect failure must report 0B body upload");
            assert_eq!(tel.upload_certainty, UploadCertainty::Confirmed);
            assert_eq!(tel.error_source, ErrorSource::LocalTransport);
            assert!(tel.is_local_network_error);
        }
    }

    #[test]
    fn mid_upload_drop_records_partial_delivered_bytes_with_transport_certainty() {
        let prepared = 4_000_000u64;
        let err = ProxyError::ForwardFailed(
            "上游请求发送失败: error sending request: client error (SendRequest): connection closed before message completed".into(),
        );
        let (class, tel) = classify_hyper_transport_failure(&err, prepared, 1_600_000, false, 800);
        assert_eq!(class, DetailedNetworkClass::UploadInterrupted);
        assert_eq!(tel.failure_stage, FailureStage::BodyUpload);
        assert_eq!(tel.delivered_body_bytes, 1_600_000);
        assert_eq!(tel.upload_certainty, UploadCertainty::TransportDelivered);
    }

    #[test]
    fn network_health_guard_separates_multi_provider_outage_and_resets_on_recovery() {
        let guard = NetworkHealthGuard::default();
        let d1 = guard.record_local_connect_failure("p1", DetailedNetworkClass::TcpConnectFailed, false);
        assert!(!d1.local_network_anomaly);
        assert!(!d1.treat_as_local_outage_not_provider_fault);

        // 第二家不同供应商也立即建连失败 -> 判定本机网络异常，解耦供应商健康度
        let d2 = guard.record_local_connect_failure("p2", DetailedNetworkClass::TlsHandshakeFailed, false);
        assert!(d2.local_network_anomaly);
        assert!(d2.treat_as_local_outage_not_provider_fault);

        let d3 = guard.record_local_connect_failure("p1", DetailedNetworkClass::TcpConnectFailed, false);
        assert!(d3.short_backoff.is_some());

        // 网络恢复后立即清零
        guard.record_transport_reachable();
        let snap = guard.snapshot();
        assert_eq!(snap.consecutive_local_failures, 0);
        assert!(!snap.local_network_anomaly);
    }
}
