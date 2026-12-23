//! 网络流量优化核心模块
//!
//! 解决长对话（尤其是 Codex 多轮携带历史截图）造成的重复上传与带宽浪费，
//! 同时严格保障稳定性、精确流量核算、用户隐私与上下文完整性：
//! 1. **SQLite 持久化供应商能力矩阵（`capabilities`）**：用户手动覆盖与自动判断分离存储，按供应商/源/基础路径/账号/协议/模型严格隔离，支持偶发 5xx 有限冷却与并发探测合并。
//! 2. **全链路共享重试预算与精细错误分类（`retry_budget`）**：首发、文件上传、兼容回退和供应商切换共享次数、截止时间与累计字节预算；严禁已输出/结果不明时盲目重发。
//! 3. **隐私优先增量上下文与同源 Files API（`incremental`）**：严格尊重 `store=false`；远端文件上传默认关闭且按账号单独显式授权；绝不跨来源转发凭据；必须收到终态 `response.completed` 才提交链条。
//! 4. **会话级 SHA-256 图片优化与兼容传输压缩（`image_opt` / `wire_compress`）**：默认无损优先，支持 `gzip`/`zstd` 独立兼容探测。
//! 5. **审计级逻辑请求流量核算（`stats`）**：逻辑请求关联全部尝试，净节省允许为负，失败不产生正节省，历史缺失字段绝不伪造补齐。

pub mod capabilities;
pub mod config;
pub mod image_opt;
pub mod incremental;
pub mod network_guard;
pub mod privacy;
pub mod retry_budget;
pub mod size_guard;
pub mod stats;
pub mod wire_compress;
#[cfg(test)]
mod e2e_tests;
#[cfg(test)]
mod v301_audit_tests;
#[cfg(test)]
mod v301_socket_matrix_tests;
#[cfg(test)]
mod v304_oversize_tests;
#[cfg(test)]
mod v304_round2_tests;
#[cfg(test)]
mod v3_spec_tests;

pub use capabilities::{
    mask_identifier, CapabilityGate, CapabilityKind, CapabilityRegistry, CapabilityScope,
};
#[cfg(test)]
pub use config::TrafficMode;
pub use config::{
    TrafficOptimizerConfig, DATA_SAVER_QUALITY_NOTICE, OVERSIZE_OPTIMIZATION_NOTICE,
    REMOTE_FILES_RETENTION_NOTICE,
};
pub use image_opt::{preview_image_optimization, ImageOptCache, ImageOptimizationPreview};
pub use incremental::{
    build_chain_key, try_rewrite_responses_images_with_files_api, IncrementalContextStore,
    PendingIncrementalCommit,
};
pub use network_guard::{
    is_html_error_page, is_upstream_processing_error_400, ErrorSource, FailureStage,
    NetworkHealthGuard, SendTelemetry,
};
pub use retry_budget::{
    classify_upstream_error, parse_retry_after_header, request_contains_tool_execution_context,
    sanitize_error_summary, RequestRetryBudget, UpstreamErrorClass,
};
pub use stats::{
    attach_response_observer, redact_session_id_for_storage, AttemptKind, RequestOutcome,
    RequestTrafficAccumulator, TrafficLogRecord,
};
pub use wire_compress::{choose_wire_encoding, compress_request_body};

use crate::database::Database;
use std::sync::{Arc, LazyLock, RwLock};

/// 零堆分配计算 `serde_json::Value` 紧凑序列化后的精确字节数，避免仅为统计长度而克隆大请求体。
pub fn json_byte_len(value: &serde_json::Value) -> u64 {
    struct CountingWriter(u64);
    impl std::io::Write for CountingWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.saturating_add(buf.len() as u64);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = CountingWriter(0);
    let _ = serde_json::to_writer(&mut counter, value);
    counter.0
}

/// 会话身份解析结果：明确区分「客户端提供的可靠会话标识」与「不可靠匿名请求」。
/// 身份不可靠时必须停用增量上下文链与跨请求文件复用，防止两条以相同文字开头的独立会话被误合并。
#[derive(Debug, Clone)]
pub struct ResolvedTrafficSession {
    pub id: String,
    pub reliable: bool,
}

pub fn resolve_traffic_session(
    headers: &http::HeaderMap,
    body: &serde_json::Value,
    fallback_session_id: &str,
    client_provided: bool,
) -> ResolvedTrafficSession {
    if client_provided && !fallback_session_id.trim().is_empty() {
        return ResolvedTrafficSession {
            id: fallback_session_id.trim().to_owned(),
            reliable: true,
        };
    }
    for name in [
        "session_id",
        "x-session-id",
        "session-id",
        "thread-id",
        "conversation_id",
        "x-claude-code-session-id",
        "claude-code-session-id",
    ] {
        if let Some(val) = headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty() && s.len() <= 160)
        {
            return ResolvedTrafficSession {
                id: format!("hdr:{val}"),
                reliable: true,
            };
        }
    }
    if let Some(pck) = body
        .get("prompt_cache_key")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 160)
    {
        return ResolvedTrafficSession {
            id: format!("pck:{pck}"),
            reliable: true,
        };
    }
    if let Some(msid) = body
        .get("metadata")
        .and_then(|m| m.get("session_id"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 160)
    {
        return ResolvedTrafficSession {
            id: format!("meta:{msid}"),
            reliable: true,
        };
    }

    // 身份不可靠：严禁按首条消息内容哈希合并不同请求！赋予单次匿名标识并标记 reliable=false。
    ResolvedTrafficSession {
        id: if fallback_session_id.trim().is_empty() {
            format!("anon:{}", uuid::Uuid::new_v4().simple())
        } else {
            format!("anon:{}", fallback_session_id.trim())
        },
        reliable: false,
    }
}

#[derive(Default)]
pub struct TrafficOptimizer {
    config: RwLock<TrafficOptimizerConfig>,
    pub images: ImageOptCache,
    pub incremental: IncrementalContextStore,
    pub capabilities: Arc<CapabilityRegistry>,
    pub network_guard: NetworkHealthGuard,
    pub payload_limits: size_guard::PayloadLimitStore,
    pub oversize_rejections: size_guard::OversizeRejectionCache,
    pub response_provenance: size_guard::ResponseIdProvenance,
}

#[derive(Debug, Clone, Copy, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TrafficCacheSnapshot {
    pub image_entries: usize,
    pub image_memory_bytes: usize,
    pub image_lookups: u64,
    pub image_hits: u64,
    pub active_sessions: usize,
    pub cached_files: usize,
    pub incremental_hits: u64,
    pub files_api_hits: u64,
}

static GLOBAL_OPTIMIZER: LazyLock<Arc<TrafficOptimizer>> =
    LazyLock::new(|| Arc::new(TrafficOptimizer::default()));

impl TrafficOptimizer {
    /// 全局共享实例（代理转发与桌面 UI 实时共享配置与缓存状态）
    pub fn global() -> Arc<Self> {
        GLOBAL_OPTIMIZER.clone()
    }

    #[cfg(test)]
    pub fn new_isolated(config: TrafficOptimizerConfig) -> Arc<Self> {
        Arc::new(Self {
            config: RwLock::new(config.sanitized()),
            images: ImageOptCache::default(),
            incremental: IncrementalContextStore::default(),
            capabilities: Arc::new(CapabilityRegistry::default()),
            network_guard: NetworkHealthGuard::default(),
            payload_limits: size_guard::PayloadLimitStore::default(),
            oversize_rejections: size_guard::OversizeRejectionCache::default(),
            response_provenance: size_guard::ResponseIdProvenance::default(),
        })
    }

    pub fn load_capabilities_from_db(&self, db: &Database) -> Result<(), String> {
        self.capabilities.load_from_db(db)?;
        self.payload_limits.load_from_db(db)?;
        self.response_provenance.load_from_db(db)
    }

    pub fn config_snapshot(&self) -> TrafficOptimizerConfig {
        self.config
            .read()
            .map(|c| c.clone())
            .unwrap_or_default()
    }

    pub fn set_config(&self, next: TrafficOptimizerConfig) {
        if let Ok(mut guard) = self.config.write() {
            *guard = next.sanitized();
        }
    }

    /// 仅清理本地图片缓存、本地会话链与本地 file_id 映射；
    /// 严禁清除 SQLite 中的用户手动能力覆盖，且绝不宣称远端供应商上的文件已被删除。
    pub fn clear_local_caches(&self) {
        self.images.clear();
        self.incremental.clear_local_caches();
        self.oversize_rejections.clear();
        self.response_provenance.clear();
    }

    pub fn cache_snapshot(&self) -> TrafficCacheSnapshot {
        let img = self.images.metrics();
        let inc = self.incremental.metrics();
        TrafficCacheSnapshot {
            image_entries: img.entries,
            image_memory_bytes: img.memory_bytes,
            image_lookups: img.total_lookups,
            image_hits: img.total_hits,
            active_sessions: inc.active_sessions,
            cached_files: inc.cached_files,
            incremental_hits: inc.incremental_hits,
            files_api_hits: inc.files_api_hits,
        }
    }
}
