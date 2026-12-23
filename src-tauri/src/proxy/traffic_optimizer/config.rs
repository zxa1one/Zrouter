use serde::{Deserialize, Serialize};
use std::collections::HashSet;

/// 远端文件上传留存与删除限制说明（用于配置接口、UI 提示与审计说明）。
pub const REMOTE_FILES_RETENTION_NOTICE: &str =
    "远端文件上传默认关闭且需按当前账号单独授权。启用后仅上传至当前所选供应商同源 /v1/files，留存周期与删除由供应商服务端策略控制；清理 Zrouter 本地缓存仅清除本地映射，不会宣称或保证远端文件已删除。";

/// 省流模式画质代价与安全保护说明（用于 UI 展示与预览对比）。
pub const DATA_SAVER_QUALITY_NOTICE: &str =
    "省流模式会将超出 1568px 的图片等比缩放，并对无透明通道的大图/照片启用高质量 JPEG 有损压缩（截图 Q85、照片 Q75），可能轻微柔化极小字号边缘；透明 PNG 自动保留透明通道，体积变大自动保留原图，绝不删图或改动本地源文件。";

/// 超限分级图片压缩与已有摘要替代授权说明。
pub const OVERSIZE_OPTIMIZATION_NOTICE: &str =
    "仅当请求在无损优化后仍超出当前供应商已确认的请求体大小限制（如 64 MB）时才会触发。优先保留当前轮用户原图与最新图片，绝不删除历史文字、系统指令、代码、文档或工具调用结果；已有摘要替代仅复用上下文中已存在的可靠文字描述，绝不生成空占位符，也绝不调用额外付费接口。";

/// 流量优化预设模式
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum TrafficMode {
    /// 原始模式：完全保持原有转发行为，仅做被动流量观测与统计
    Raw,
    /// 智能模式（推荐默认）：优先尊重隐私的增量上下文 + 无损优先图片优化 + 兼容感知请求体压缩（远端文件上传需单独显式授权）
    #[default]
    Smart,
    /// 省流模式：在保障可读性与上下文完整性的前提下启用更强图片分辨率控制与有损压缩（远端文件上传仍需单独授权）
    DataSaver,
    /// 自定义模式：由用户精细控制各项压缩、分辨率、增量、重试预算和提醒参数
    Custom,
}

impl TrafficMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Raw => "raw",
            Self::Smart => "smart",
            Self::DataSaver => "data_saver",
            Self::Custom => "custom",
        }
    }
}

/// HTTP 请求体压缩策略
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum BodyCompressionMode {
    #[default]
    Auto,
    Gzip,
    Zstd,
    Off,
}

/// 异常流量提醒阈值（默认仅提醒，不中断正在运行的任务）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct TrafficAlertThresholds {
    pub enabled: bool,
    /// 单次请求上传提醒阈值（MiB），默认 20 MiB
    pub single_request_mb: u64,
    /// 单个会话累计上传提醒阈值（MiB），默认 500 MiB
    pub session_mb: u64,
    /// 近 1 小时总流量提醒阈值（MiB），默认 1024 MiB (1 GiB)
    pub hourly_mb: u64,
    /// 单日总流量提醒阈值（MiB），默认 5120 MiB (5 GiB)
    pub daily_mb: u64,
}

impl Default for TrafficAlertThresholds {
    fn default() -> Self {
        Self {
            enabled: true,
            single_request_mb: 20,
            session_mb: 500,
            hourly_mb: 1024,
            daily_mb: 5120,
        }
    }
}

/// 持久化于 SQLite `settings["zrouter.traffic_optimizer"]` 的用户配置
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct TrafficOptimizerConfig {
    pub mode: TrafficMode,
    /// 启用 Responses API 增量上下文（`previous_response_id`），仅在客户端允许远端存储时生效，绝不把 store=false 静默改为 true
    pub incremental_context: bool,
    /// 远端文件上传总开关（默认关闭；即使旧版预设或旧配置为 true，未单独授权前仍不生效）
    pub files_api_upload: bool,
    /// 远端文件上传显式隐私授权开关（默认 false；旧版配置缺失此字段时反序列化为 false，绝不视为授权）
    pub remote_files_upload_authorized: bool,
    /// 已获得远端文件上传授权的账号+端点作用域集合（切换账号后 auth_hash 变化，必须重新授权，绝不继承上一账号授权）
    pub authorized_file_scopes: HashSet<String>,
    /// 启用图片优化（默认优先无损，智能模式保留原始分辨率与像素）
    pub image_optimization: bool,
    /// 允许按最长边等比缩放图片（与有损 JPEG 压缩独立控制；智能模式默认关闭，保留原始分辨率）
    pub allow_resize: bool,
    /// 允许对照片及超大非透明图使用有损 JPEG 压缩（与缩放独立控制；智能模式默认关闭）
    pub allow_lossy_compression: bool,
    /// 有损压缩清晰度（50–95）
    pub jpeg_quality: u8,
    /// 图片最长边限制（px，0 表示不缩放；仅在 allow_resize=true 或省流模式下生效）
    pub max_image_edge: u32,
    /// 请求体传输压缩模式（仅在确认兼容时生效，不兼容自动回退）
    pub body_compression: BodyCompressionMode,
    /// 大请求（≥ 10 MiB）重传保护：减少无意义的盲目重复上传和重复计费
    pub large_request_retry_guard: bool,
    /// 单次逻辑请求全链路累计上传字节预算（MiB，0 表示按 max(2.5×原始正文, 32 MiB) 动态计算）
    pub max_retry_budget_mb: u64,
    /// 智能无损超限保护（默认开启）：按供应商/账号/端点学习 413 上限，本地拦截重复超限请求，禁止反复上传必败大包
    pub oversize_guard_enabled: bool,
    /// 显式授权开关（默认 false）：仅在请求超出供应商实测大小限制时，允许对较早历史图片分级缩放与有损压缩（保留当前轮原图与最新图片）
    pub allow_oversize_lossy_compression: bool,
    /// 显式授权开关（默认 false）：仅在分级压缩后仍超限时，允许将较早历史图片替换为上下文中已存在的可靠文字摘要（绝不使用空占位符，不调用付费接口）
    pub allow_oversize_summary_replacement: bool,
    /// 异常流量提醒配置
    pub alerts: TrafficAlertThresholds,
}

impl Default for TrafficOptimizerConfig {
    fn default() -> Self {
        Self {
            mode: TrafficMode::Smart,
            incremental_context: true,
            files_api_upload: false,
            remote_files_upload_authorized: false,
            authorized_file_scopes: HashSet::new(),
            image_optimization: true,
            allow_resize: false,
            allow_lossy_compression: false,
            jpeg_quality: 85,
            max_image_edge: 0,
            body_compression: BodyCompressionMode::Auto,
            large_request_retry_guard: true,
            max_retry_budget_mb: 0,
            oversize_guard_enabled: true,
            allow_oversize_lossy_compression: false,
            allow_oversize_summary_replacement: false,
            alerts: TrafficAlertThresholds::default(),
        }
    }
}

/// 解析后的生效策略（用于实际转发与缓存键生成）
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EffectiveTrafficPolicy {
    pub mode: TrafficMode,
    pub incremental_context: bool,
    /// 仅当用户显式开启且完成远端文件上传授权时才为 true（绝不由 Smart/DataSaver 预设隐式开启）
    pub files_api_upload: bool,
    /// 已显式授权的账号+端点作用域集合（若非空，仅允许集合内账号使用；切换账号必须重新核对）
    pub authorized_file_scopes: HashSet<String>,
    pub image_optimization: bool,
    pub allow_resize: bool,
    pub allow_lossy: bool,
    pub screenshot_jpeg_quality: u8,
    pub photo_jpeg_quality: u8,
    pub max_image_edge: u32,
    pub body_compression: BodyCompressionMode,
    pub large_request_retry_guard: bool,
    pub large_request_threshold_bytes: usize,
    pub max_retry_budget_bytes: Option<u64>,
    pub oversize_guard_enabled: bool,
    pub allow_oversize_lossy_compression: bool,
    pub allow_oversize_summary_replacement: bool,
}

impl TrafficOptimizerConfig {
    pub fn sanitized(mut self) -> Self {
        self.jpeg_quality = self.jpeg_quality.clamp(50, 95);
        if self.max_image_edge != 0 {
            self.max_image_edge = self.max_image_edge.clamp(512, 4096);
        }
        self.max_retry_budget_mb = self.max_retry_budget_mb.min(2048);
        self.alerts.single_request_mb = self.alerts.single_request_mb.clamp(1, 10_000);
        self.alerts.session_mb = self.alerts.session_mb.clamp(10, 500_000);
        self.alerts.hourly_mb = self.alerts.hourly_mb.clamp(10, 500_000);
        self.alerts.daily_mb = self.alerts.daily_mb.clamp(50, 1_000_000);
        // 清理超长或无效作用域条目，限制数量上限防内存膨胀
        if self.authorized_file_scopes.len() > 256 {
            self.authorized_file_scopes = self
                .authorized_file_scopes
                .into_iter()
                .take(256)
                .collect();
        }
        self
    }

    /// 检查当前账号+端点作用域是否被明确授权使用远端 `/v1/files` 上传。
    /// 1. `files_api_upload` 与 `remote_files_upload_authorized` 均必须为 true；
    /// 2. `authorized_file_scopes` 必须包含该账号+端点作用域（换账号时 auth_hash 变化，立即要求重新授权）。
    #[allow(dead_code)]
    pub fn is_files_upload_authorized_for_scope(&self, auth_endpoint_scope: &str) -> bool {
        self.mode != TrafficMode::Raw
            && self.files_api_upload
            && self.remote_files_upload_authorized
            && self.authorized_file_scopes.contains(auth_endpoint_scope)
    }

    pub fn effective(&self) -> EffectiveTrafficPolicy {
        let explicit_files_allowed =
            self.files_api_upload && self.remote_files_upload_authorized;
        let max_retry_budget_bytes = (self.max_retry_budget_mb > 0)
            .then_some(self.max_retry_budget_mb.saturating_mul(1024 * 1024));
        match self.mode {
            TrafficMode::Raw => EffectiveTrafficPolicy {
                mode: TrafficMode::Raw,
                incremental_context: false,
                files_api_upload: false,
                authorized_file_scopes: HashSet::new(),
                image_optimization: false,
                allow_resize: false,
                allow_lossy: false,
                screenshot_jpeg_quality: 90,
                photo_jpeg_quality: 85,
                max_image_edge: 0,
                body_compression: BodyCompressionMode::Off,
                large_request_retry_guard: false,
                large_request_threshold_bytes: 10 * 1024 * 1024,
                max_retry_budget_bytes: None,
                oversize_guard_enabled: false,
                allow_oversize_lossy_compression: false,
                allow_oversize_summary_replacement: false,
            },
            TrafficMode::Smart => EffectiveTrafficPolicy {
                mode: TrafficMode::Smart,
                incremental_context: true,
                files_api_upload: explicit_files_allowed,
                authorized_file_scopes: if explicit_files_allowed {
                    self.authorized_file_scopes.clone()
                } else {
                    HashSet::new()
                },
                image_optimization: true,
                // 智能模式默认保留原始分辨率与像素：不缩放、不开启有损 JPEG，仅无损优化与会话缓存；
                // 超限有损/摘要替代必须依赖用户显式授权开关，绝不静默丢画质。
                allow_resize: false,
                allow_lossy: false,
                screenshot_jpeg_quality: 88,
                photo_jpeg_quality: 84,
                max_image_edge: 0,
                body_compression: BodyCompressionMode::Auto,
                large_request_retry_guard: true,
                large_request_threshold_bytes: 10 * 1024 * 1024,
                max_retry_budget_bytes,
                oversize_guard_enabled: self.oversize_guard_enabled,
                allow_oversize_lossy_compression: self.allow_oversize_lossy_compression,
                allow_oversize_summary_replacement: self.allow_oversize_summary_replacement,
            },
            TrafficMode::DataSaver => EffectiveTrafficPolicy {
                mode: TrafficMode::DataSaver,
                incremental_context: true,
                files_api_upload: explicit_files_allowed,
                authorized_file_scopes: if explicit_files_allowed {
                    self.authorized_file_scopes.clone()
                } else {
                    HashSet::new()
                },
                image_optimization: true,
                allow_resize: true,
                allow_lossy: true,
                screenshot_jpeg_quality: 85,
                photo_jpeg_quality: 75,
                max_image_edge: 1568,
                body_compression: BodyCompressionMode::Auto,
                large_request_retry_guard: true,
                large_request_threshold_bytes: 5 * 1024 * 1024,
                max_retry_budget_bytes,
                oversize_guard_enabled: self.oversize_guard_enabled,
                allow_oversize_lossy_compression: self.allow_oversize_lossy_compression,
                allow_oversize_summary_replacement: self.allow_oversize_summary_replacement,
            },
            TrafficMode::Custom => {
                let q = self.jpeg_quality.clamp(50, 95);
                // 缩放与 JPEG 有损完全独立控制：仅在 allow_resize=true 且 max_image_edge>0 时缩放
                let effective_edge = if self.allow_resize && self.max_image_edge > 0 {
                    self.max_image_edge.clamp(512, 4096)
                } else {
                    0
                };
                EffectiveTrafficPolicy {
                    mode: TrafficMode::Custom,
                    incremental_context: self.incremental_context,
                    files_api_upload: explicit_files_allowed,
                    authorized_file_scopes: if explicit_files_allowed {
                        self.authorized_file_scopes.clone()
                    } else {
                        HashSet::new()
                    },
                    image_optimization: self.image_optimization,
                    allow_resize: effective_edge > 0,
                    allow_lossy: self.allow_lossy_compression,
                    screenshot_jpeg_quality: q.max(82),
                    photo_jpeg_quality: q,
                    max_image_edge: effective_edge,
                    body_compression: self.body_compression,
                    large_request_retry_guard: self.large_request_retry_guard,
                    large_request_threshold_bytes: 10 * 1024 * 1024,
                    max_retry_budget_bytes,
                    oversize_guard_enabled: self.oversize_guard_enabled,
                    allow_oversize_lossy_compression: self.allow_oversize_lossy_compression,
                    allow_oversize_summary_replacement: self.allow_oversize_summary_replacement,
                }
            }
        }
    }
}

impl EffectiveTrafficPolicy {
    /// 用于图片缓存键的稳定策略指纹（参数变化自动隔离缓存）
    pub fn image_profile_key(&self) -> String {
        format!(
            "opt={}:resize={}:edge={}:lossy={}:sq={}:pq={}",
            u8::from(self.image_optimization),
            u8::from(self.allow_resize),
            self.max_image_edge,
            u8::from(self.allow_lossy),
            self.screenshot_jpeg_quality,
            self.photo_jpeg_quality
        )
    }

    /// 用于超限拒绝缓存的策略指纹：任一超限授权开关或画质参数变更后自动重新评估
    pub fn oversize_policy_key(&self) -> String {
        format!(
            "{}:guard={}:ov_lossy={}:ov_sum={}",
            self.image_profile_key(),
            u8::from(self.oversize_guard_enabled),
            u8::from(self.allow_oversize_lossy_compression),
            u8::from(self.allow_oversize_summary_replacement),
        )
    }

    pub fn allows_files_upload_for(&self, auth_endpoint_scope: &str) -> bool {
        self.files_api_upload && self.authorized_file_scopes.contains(auth_endpoint_scope)
    }

    /// 计算逻辑请求全链路累计字节预算上限（首发 + 文件上传 + 兼容回退 + 故障转移共享）。
    pub fn compute_wire_byte_budget(&self, raw_request_bytes: u64) -> u64 {
        if let Some(explicit) = self.max_retry_budget_bytes {
            return explicit.max(1024 * 1024);
        }
        // 默认：允许至多 2.5 倍原始正文（保底 32 MiB），保证正常一次全量回退但抑制大请求无节制重传
        let dynamic = raw_request_bytes
            .saturating_mul(5)
            .checked_div(2)
            .unwrap_or(raw_request_bytes);
        dynamic.max(32 * 1024 * 1024)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_preset_json_never_counts_as_remote_files_authorization() {
        // 旧版配置中 mode=smart 且 filesApiUpload=true，但没有 remoteFilesUploadAuthorized 字段
        let legacy_json = r#"{"mode":"smart","filesApiUpload":true,"incrementalContext":true}"#;
        let cfg: TrafficOptimizerConfig = serde_json::from_str(legacy_json).unwrap();
        assert!(!cfg.remote_files_upload_authorized);
        assert!(!cfg.effective().files_api_upload);
        assert!(!cfg.is_files_upload_authorized_for_scope("p1|https://a|/|hash1"));
    }

    #[test]
    fn account_switch_invalidates_remote_files_authorization() {
        let mut cfg = TrafficOptimizerConfig {
            mode: TrafficMode::Smart,
            files_api_upload: true,
            remote_files_upload_authorized: true,
            ..Default::default()
        };
        cfg.authorized_file_scopes
            .insert("p1|https://gw.test|/v1|acct_a_hash".into());
        let policy = cfg.effective();
        assert!(policy.allows_files_upload_for("p1|https://gw.test|/v1|acct_a_hash"));
        // 切换账号后 auth_hash 改变，绝不继承上一账号授权
        assert!(!policy.allows_files_upload_for("p1|https://gw.test|/v1|acct_b_hash"));
    }
}
