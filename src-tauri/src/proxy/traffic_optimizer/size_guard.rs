//! 智能请求体大小保护、跨请求 413 防重复上传、分级历史图片优化与跨线路响应引用隔离。
//!
//! 同时服务于 HTTP 转发路径（`forwarder.rs`）与 Codex WebSocket 长连接路径（`codex_ws.rs`）：
//! 1. **按 `(provider, origin, base_path, account)` 隔离学习上游 413 限制**：
//!    精确区分十进制 `MB`（1,000,000 B）与二进制 `MiB`（1,048,576 B），
//!    并识别上游是在压缩线上大小校验（`Wire`）还是解压后校验（`Decompressed`，如 GPT1 64MB）；
//!    为已确认限制预留安全余量（64 MB -> 安全目标 56.96 MB ≈ 54.32 MiB）。
//! 2. **跨请求超限拒绝缓存（`OversizeRejectionCache`）**：
//!    按 `供应商+账号+端点+会话+请求内容指纹+授权策略+当前限制` 隔离，
//!    防止客户端反复重发同一必败 413 大包（例如 20 次 × 50 MiB ≈ 1 GiB 流量浪费）；
//!    新消息、内容变化、线路切换、限制更新或用户开启超限授权后立即重新评估。
//! 3. **受用户显式授权控制的分级历史图片优化**：
//!    - 绝不删除用户文字、系统/开发者指令、工具调用与配对结果、代码、文档、当前轮原图或有效历史摘要；
//!    - 未获用户授权时绝不静默有损压缩、缩放或替换图片；
//!    - 授权后仅对较早历史图片按档位渐进压缩，优先保留当前轮原图与最新历史图片，达标即停；
//!    - 已有摘要替代仅复用上下文中已存在的可靠文字描述，绝不伪造占位符，绝不调用额外付费接口。
//! 4. **跨线路 `previous_response_id` 归属隔离（`ResponseIdProvenance`）**：
//!    记录经由 Zrouter 返回的 `response.id` 所属作用域（仅存哈希前缀，不落盘敏感原文），
//!    切线后绝不将旧供应商签发的 `previous_response_id` 直接转发给新供应商。

use super::{
    capabilities::mask_identifier,
    config::EffectiveTrafficPolicy,
    image_opt::{parse_data_image_url, ImageOptCache},
    json_byte_len,
};
use crate::database::Database;
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::Mutex,
    time::{Duration, Instant},
};

/// 限制学习记录保留天数（7 天）；若后续更大请求成功则自动放宽/刷新。
const LEARNED_LIMIT_TTL_SECS: i64 = 7 * 24 * 3600;
/// 跨请求 413 拒绝缓存最大条目与短期 TTL（10 分钟，足以拦截客户端连续重试风暴，又不长期锁定）。
const MAX_REJECTION_CACHE_ENTRIES: usize = 512;
const REJECTION_CACHE_TTL: Duration = Duration::from_secs(10 * 60);
/// 响应 ID 归属映射上限与持久化 TTL（7 天，跨越应用重启持久有效）。
const MAX_PROVENANCE_ENTRIES: usize = 4096;
const PROVENANCE_TTL_SECS: i64 = 7 * 24 * 3600;
const MAX_REJECTED_SCOPE_ENTRIES: usize = 1024;
const REJECTED_SCOPE_TTL_SECS: i64 = 24 * 3600;
/// 至少保留的最新历史图片数（在保护当前轮所有图片之外，优先维持高清晰度/不被摘要替换）。
const PROTECTED_RECENT_HISTORY_IMAGES: usize = 3;
/// 摘要替换时至少保留的历史图片数（严禁删空所有历史图片）。
const MIN_RETAINED_HISTORY_IMAGES_ON_SUMMARY: usize = 2;

/// 上游 413 校验发生的位置。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LimitCheckStage {
    /// 上游在解压后校验 JSON 请求体大小（即使 gzip/zstd 后小于限制仍返回 413）
    Decompressed,
    /// 上游按实际线上压缩传输体校验大小
    Wire,
    /// 仅在未压缩（identity）请求中触发 413，保守同时校验明文与线上体积
    Either,
}

impl LimitCheckStage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Decompressed => "decompressed",
            Self::Wire => "wire",
            Self::Either => "either",
        }
    }

    pub fn from_str(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "decompressed" => Self::Decompressed,
            "wire" => Self::Wire,
            _ => Self::Either,
        }
    }

    pub fn label_zh(self) -> &'static str {
        match self {
            Self::Decompressed => "解压后明文校验",
            Self::Wire => "传输压缩体校验",
            Self::Either => "明文/传输体校验",
        }
    }
}

/// 按 `(provider, origin, base_path, account)` 隔离存储的已学习上游请求体大小限制。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LearnedPayloadLimit {
    pub auth_endpoint_scope: String,
    pub limit_bytes: u64,
    pub enforcement_stage: LimitCheckStage,
    /// `true` 表示上游 413 正文未明写数字，根据被拒大小保守推断；`false` 表示从 413 报文显式解析
    pub is_inferred: bool,
    pub reason: String,
    pub updated_at: i64,
}

impl LearnedPayloadLimit {
    /// 计算带安全余量的目标字节上限：
    /// - 对 `>= 10 MB` 的限制保留约 11% 余量（如 `64 MB = 64,000,000 B` → `56,960,000 B` = `56.96 MB` ≈ `54.32 MiB`，落在 55–58 MB 安全区间）；
    /// - 对更小限制保留约 15% 余量。
    pub fn safe_target_bytes(&self) -> u64 {
        if self.limit_bytes >= 10_000_000 {
            self.limit_bytes.saturating_mul(89) / 100
        } else {
            self.limit_bytes.saturating_mul(85) / 100
        }
    }

    /// 在准备阶段（压缩前）判断明文 JSON 是否需要缩减。
    /// 仅当上游在解压后或明文阶段校验大小时才于压缩前触发；
    /// 对仅校验线上压缩传输体积（`Wire`）的供应商，必须先走无损传输压缩，绝不提前有损降画质。
    pub fn needs_uncompressed_shrink(&self, uncompressed_bytes: u64) -> bool {
        let target = self.safe_target_bytes();
        match self.enforcement_stage {
            LimitCheckStage::Decompressed | LimitCheckStage::Either => uncompressed_bytes > target,
            LimitCheckStage::Wire => false,
        }
    }

    /// 仅校验线上传输体（`Wire`）的供应商，在无损传输压缩完成后仍超出安全目标时才返回 `true`。
    pub fn needs_wire_shrink(&self, wire_bytes: u64) -> bool {
        self.enforcement_stage == LimitCheckStage::Wire && wire_bytes > self.safe_target_bytes()
    }

    /// 结合明文大小与压缩后线上大小，判断是否超过安全目标。
    pub fn exceeds_target(&self, uncompressed_bytes: u64, wire_bytes: u64) -> bool {
        let target = self.safe_target_bytes();
        match self.enforcement_stage {
            LimitCheckStage::Decompressed | LimitCheckStage::Either => {
                uncompressed_bytes > target || wire_bytes > target
            }
            LimitCheckStage::Wire => wire_bytes > target,
        }
    }

    /// 结合明文大小与压缩后线上大小，判断是否已超过上游硬限制（已知必返回 413）。
    pub fn exceeds_hard_limit(&self, uncompressed_bytes: u64, wire_bytes: u64) -> bool {
        match self.enforcement_stage {
            LimitCheckStage::Decompressed | LimitCheckStage::Either => {
                uncompressed_bytes > self.limit_bytes || wire_bytes > self.limit_bytes
            }
            LimitCheckStage::Wire => wire_bytes > self.limit_bytes,
        }
    }
}

/// 从上游 HTTP 413 或 WS 超限错误文本中精确解析大小上限（严格区分十进制 MB 与二进制 MiB）。
///
/// 示例：
/// - `"Request body too large, limit is 64MB"` -> `Some(64_000_000)` (64 MB)
/// - `"Payload exceeds 64 MiB"` -> `Some(67_108_864)` (64 MiB)
/// - `"max body size: 50.5 MB"` -> `Some(50_500_000)`
/// - `"content length exceeds 10485760 bytes"` -> `Some(10_485_760)`
pub fn parse_payload_limit_from_413(raw_body: &str) -> Option<u64> {
    let lower = raw_body.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let mut i = 0usize;
    let mut candidates: Vec<u64> = Vec::new();

    while i < bytes.len() {
        if !bytes[i].is_ascii_digit() {
            i += 1;
            continue;
        }
        // 避免把版本号（如 v1.2 / 413）或单词内部数字当成容量
        if i > 0 && bytes[i - 1].is_ascii_alphanumeric() {
            while i < bytes.len() && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                i += 1;
            }
            continue;
        }
        let num_start = i;
        let mut saw_dot = false;
        while i < bytes.len() {
            if bytes[i].is_ascii_digit() {
                i += 1;
            } else if bytes[i] == b'.' && !saw_dot && i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit() {
                saw_dot = true;
                i += 1;
            } else {
                break;
            }
        }
        let num_str = &lower[num_start..i];
        let Ok(val) = num_str.parse::<f64>() else {
            continue;
        };
        if !val.is_finite() || val <= 0.0 {
            continue;
        }

        // 跳过数字与单位之间的空白
        let mut u_start = i;
        while u_start < bytes.len() && bytes[u_start].is_ascii_whitespace() {
            u_start += 1;
        }
        let mut u_end = u_start;
        while u_end < bytes.len() && bytes[u_end].is_ascii_alphabetic() {
            u_end += 1;
        }
        let unit = &lower[u_start..u_end];
        let mult: Option<f64> = match unit {
            "mib" => Some(1_048_576.0),
            "mb" | "m" => Some(1_000_000.0),
            "gib" => Some(1_073_741_824.0),
            "gb" | "g" => Some(1_000_000_000.0),
            "kib" => Some(1_024.0),
            "kb" | "k" => Some(1_000.0),
            "b" | "byte" | "bytes" => Some(1.0),
            _ => None,
        };
        if let Some(m) = mult {
            let parsed = (val * m).round() as u64;
            // 合法的 API 请求体限制区间：64 KB ～ 1 GiB
            if (64_000..=1_073_741_824).contains(&parsed) {
                candidates.push(parsed);
            }
        }
    }

    // 当报文同时出现"当前大小"与"上限"（如 "74MB exceeds limit 64MB"）时，
    // 优先匹配紧跟在 limit / max / allowed 后面的值；否则取最小值（限制必然小于触发超限的请求大小）
    if candidates.is_empty() {
        return None;
    }
    if candidates.len() == 1 {
        return Some(candidates[0]);
    }
    for kw in ["limit is", "limit:", "limit of", "limit ", "max ", "maximum ", "allowed ", "上限"] {
        if let Some(pos) = lower.find(kw) {
            if let Some(after) = parse_payload_limit_from_413(&raw_body[pos + kw.len()..]) {
                return Some(after);
            }
        }
    }
    candidates.into_iter().min()
}

/// 判断 WS 错误文本或响应事件是否明确表示请求体大小超限（413 等价语义）。
/// 严格区分请求体字节超限与模型 Token 上下文窗口超限（context_length_exceeded）。
pub fn is_payload_too_large_error_text(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    // 排除模型 Token 上下文窗口超限，绝不与 HTTP 413 混淆
    if lower.contains("context_length_exceeded")
        || lower.contains("maximum context length")
        || lower.contains("too many tokens")
        || lower.contains("token limit")
    {
        return false;
    }
    lower.contains("request body too large")
        || lower.contains("payload too large")
        || lower.contains("request entity too large")
        || lower.contains("entity too large")
        || lower.contains("request_body_too_large")
        || lower.contains("body_too_large")
        || lower.contains("message too big")
        || lower.contains("frame too large")
        || (lower.contains("413") && (lower.contains("large") || lower.contains("limit")))
        || ((lower.contains("body") || lower.contains("payload"))
            && lower.contains("too large"))
}

/// SQLite 持久化 + 内存热镜像的供应商请求体大小限制存储。
#[derive(Default)]
pub struct PayloadLimitStore {
    limits: Mutex<HashMap<String, LearnedPayloadLimit>>,
}

impl PayloadLimitStore {
    pub fn ensure_schema(db: &Database) -> Result<(), String> {
        let conn = crate::database::lock_conn!(db.conn);
        conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS zrouter_provider_payload_limits (
                auth_endpoint_scope TEXT PRIMARY KEY,
                limit_bytes INTEGER NOT NULL,
                enforcement_stage TEXT NOT NULL,
                is_inferred INTEGER NOT NULL DEFAULT 0,
                reason TEXT NOT NULL DEFAULT '',
                updated_at INTEGER NOT NULL
            );
            ",
        )
        .map_err(|e| format!("初始化供应商请求体限制表失败: {e}"))
    }

    pub fn load_from_db(&self, db: &Database) -> Result<(), String> {
        Self::ensure_schema(db)?;
        let conn = crate::database::lock_conn!(db.conn);
        let mut loaded = HashMap::new();
        let mut stmt = conn
            .prepare(
                "SELECT auth_endpoint_scope, limit_bytes, enforcement_stage, is_inferred, reason, updated_at
                 FROM zrouter_provider_payload_limits",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([], |row| {
                Ok(LearnedPayloadLimit {
                    auth_endpoint_scope: row.get(0)?,
                    limit_bytes: row.get::<_, i64>(1)?.max(0) as u64,
                    enforcement_stage: LimitCheckStage::from_str(&row.get::<_, String>(2)?),
                    is_inferred: row.get::<_, i64>(3)? != 0,
                    reason: row.get(4)?,
                    updated_at: row.get(5)?,
                })
            })
            .map_err(|e| e.to_string())?;
        for rec in rows.flatten() {
            if rec.limit_bytes >= 64_000 {
                loaded.insert(rec.auth_endpoint_scope.clone(), rec);
            }
        }
        if let Ok(mut guard) = self.limits.lock() {
            *guard = loaded;
        }
        Ok(())
    }

    pub fn get(&self, auth_endpoint_scope: &str) -> Option<LearnedPayloadLimit> {
        let now = chrono::Utc::now().timestamp();
        let guard = self.limits.lock().ok()?;
        let rec = guard.get(auth_endpoint_scope)?;
        if now.saturating_sub(rec.updated_at) > LEARNED_LIMIT_TTL_SECS {
            return None;
        }
        Some(rec.clone())
    }

    pub fn list_all(&self) -> Vec<LearnedPayloadLimit> {
        let now = chrono::Utc::now().timestamp();
        let Ok(guard) = self.limits.lock() else {
            return Vec::new();
        };
        let mut out: Vec<LearnedPayloadLimit> = guard
            .values()
            .filter(|r| now.saturating_sub(r.updated_at) <= LEARNED_LIMIT_TTL_SECS)
            .cloned()
            .collect();
        out.sort_by(|a, b| b.updated_at.cmp(&a.updated_at));
        out
    }

    /// 从真实 HTTP 413 或 WS 超限错误中学习该 `(provider, origin, base_path, account)` 的请求体限制。
    pub fn record_413(
        &self,
        db: Option<&Database>,
        auth_endpoint_scope: &str,
        raw_error_body: &str,
        uncompressed_bytes: u64,
        wire_bytes: u64,
        used_encoding: Option<&str>,
    ) -> LearnedPayloadLimit {
        let now = chrono::Utc::now().timestamp();
        let parsed = parse_payload_limit_from_413(raw_error_body);
        let existing = self.get(auth_endpoint_scope);

        let (limit_bytes, is_inferred) = match parsed {
            Some(explicit) => (explicit, false),
            None => {
                // 未写具体上限数字时，从触发 413 的实际大小保守推断（压缩请求优先看解压后大小与线上大小）
                let basis = if used_encoding.is_some() && wire_bytes > 0 {
                    wire_bytes.min(uncompressed_bytes.max(wire_bytes))
                } else {
                    uncompressed_bytes.max(wire_bytes)
                };
                let inferred = basis.saturating_sub(1).max(64_000);
                match existing.as_ref().filter(|e| !e.is_inferred) {
                    Some(prev) => (prev.limit_bytes, false),
                    None => match existing.as_ref() {
                        Some(prev) => (prev.limit_bytes.min(inferred), true),
                        None => (inferred, true),
                    },
                }
            }
        };

        let enforcement_stage = if used_encoding.is_some() {
            if wire_bytes < limit_bytes && uncompressed_bytes >= limit_bytes {
                // 关键诊断：压缩后小于上限，但解压后超过上限且上游返回 413 -> 明确确认上游在解压后校验！
                LimitCheckStage::Decompressed
            } else if existing
                .as_ref()
                .is_some_and(|e| e.enforcement_stage == LimitCheckStage::Decompressed)
            {
                LimitCheckStage::Decompressed
            } else if wire_bytes >= limit_bytes {
                LimitCheckStage::Wire
            } else {
                LimitCheckStage::Decompressed
            }
        } else if existing
            .as_ref()
            .is_some_and(|e| e.enforcement_stage == LimitCheckStage::Decompressed)
        {
            LimitCheckStage::Decompressed
        } else {
            LimitCheckStage::Either
        };

        let reason = format!(
            "HTTP 413: body limit {} B ({}, {})",
            limit_bytes,
            enforcement_stage.as_str(),
            if is_inferred { "inferred" } else { "explicit" }
        );
        let rec = LearnedPayloadLimit {
            auth_endpoint_scope: auth_endpoint_scope.to_owned(),
            limit_bytes,
            enforcement_stage,
            is_inferred,
            reason,
            updated_at: now,
        };
        self.upsert(db, rec.clone());
        rec
    }

    /// 显式设定（主要供测试或手工校准使用）。
    #[cfg(test)]
    #[allow(dead_code)]
    pub fn set_explicit_for_test(
        &self,
        db: Option<&Database>,
        auth_endpoint_scope: &str,
        limit_bytes: u64,
        stage: LimitCheckStage,
    ) {
        let rec = LearnedPayloadLimit {
            auth_endpoint_scope: auth_endpoint_scope.to_owned(),
            limit_bytes,
            enforcement_stage: stage,
            is_inferred: false,
            reason: format!("explicit limit {limit_bytes} B ({})", stage.as_str()),
            updated_at: chrono::Utc::now().timestamp(),
        };
        self.upsert(db, rec);
    }

    /// 当同一作用域成功放行了一个严格大于旧限制的请求时，说明上游放宽了限制，自动清除过期记录。
    pub fn observe_success_size(
        &self,
        db: Option<&Database>,
        auth_endpoint_scope: &str,
        uncompressed_bytes: u64,
        wire_bytes: u64,
    ) {
        let Some(existing) = self.get(auth_endpoint_scope) else {
            return;
        };
        let clearly_above = match existing.enforcement_stage {
            LimitCheckStage::Decompressed | LimitCheckStage::Either => {
                uncompressed_bytes > existing.limit_bytes.saturating_add(256 * 1024)
            }
            LimitCheckStage::Wire => wire_bytes > existing.limit_bytes.saturating_add(256 * 1024),
        };
        if clearly_above {
            self.remove_scope(db, auth_endpoint_scope);
        }
    }

    pub fn remove_scope(&self, db: Option<&Database>, auth_endpoint_scope: &str) {
        if let Some(db) = db {
            if Self::ensure_schema(db).is_ok() {
                if let Ok(conn) = db.conn.lock() {
                    let _ = conn.execute(
                        "DELETE FROM zrouter_provider_payload_limits WHERE auth_endpoint_scope = ?1",
                        [auth_endpoint_scope],
                    );
                }
            }
        }
        if let Ok(mut guard) = self.limits.lock() {
            guard.remove(auth_endpoint_scope);
        }
    }

    pub fn clear_all(&self, db: Option<&Database>) {
        if let Some(db) = db {
            if Self::ensure_schema(db).is_ok() {
                if let Ok(conn) = db.conn.lock() {
                    let _ = conn.execute("DELETE FROM zrouter_provider_payload_limits", []);
                }
            }
        }
        if let Ok(mut guard) = self.limits.lock() {
            guard.clear();
        }
    }

    fn upsert(&self, db: Option<&Database>, rec: LearnedPayloadLimit) {
        if let Some(db) = db {
            if Self::ensure_schema(db).is_ok() {
                if let Ok(conn) = db.conn.lock() {
                    let _ = conn.execute(
                        "INSERT INTO zrouter_provider_payload_limits
                         (auth_endpoint_scope, limit_bytes, enforcement_stage, is_inferred, reason, updated_at)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                         ON CONFLICT(auth_endpoint_scope) DO UPDATE SET
                           limit_bytes = excluded.limit_bytes,
                           enforcement_stage = excluded.enforcement_stage,
                           is_inferred = excluded.is_inferred,
                           reason = excluded.reason,
                           updated_at = excluded.updated_at",
                        rusqlite::params![
                            rec.auth_endpoint_scope,
                            rec.limit_bytes as i64,
                            rec.enforcement_stage.as_str(),
                            i64::from(rec.is_inferred),
                            rec.reason,
                            rec.updated_at,
                        ],
                    );
                }
            }
        }
        if let Ok(mut guard) = self.limits.lock() {
            guard.insert(rec.auth_endpoint_scope.clone(), rec);
        }
    }
}

/// 跨请求超限拒绝缓存键（不含任何原文、图片或密钥，仅保存作用域、会话哈希、内容指纹、策略指纹与限制值）。
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OversizeRejectionKey {
    pub auth_endpoint_scope: String,
    pub session_hash: String,
    pub request_fingerprint: String,
    pub policy_oversize_key: String,
    pub limit_bytes: u64,
}

#[derive(Debug, Clone)]
pub struct CachedOversizeRejection {
    #[allow(dead_code)]
    pub limit_bytes: u64,
    #[allow(dead_code)]
    pub enforcement_stage: LimitCheckStage,
    pub raw_request_bytes: u64,
    pub post_opt_bytes: u64,
    pub wire_bytes: u64,
    #[allow(dead_code)]
    pub user_message: String,
    pub hit_count: u64,
    pub created_at: Instant,
}

#[derive(Default)]
struct OversizeRejectionInner {
    entries: HashMap<OversizeRejectionKey, CachedOversizeRejection>,
    order: VecDeque<OversizeRejectionKey>,
}

/// 跨请求 413 短期失败缓存：阻止客户端反复重传已确定超限的相同大包。
#[derive(Default)]
pub struct OversizeRejectionCache {
    inner: Mutex<OversizeRejectionInner>,
}

impl OversizeRejectionCache {
    pub fn check(&self, key: &OversizeRejectionKey) -> Option<CachedOversizeRejection> {
        let mut guard = self.inner.lock().ok()?;
        let now = Instant::now();
        evict_expired_rejections(&mut guard, now);
        if let Some(entry) = guard.entries.get_mut(key) {
            if now.duration_since(entry.created_at) < REJECTION_CACHE_TTL {
                entry.hit_count = entry.hit_count.saturating_add(1);
                return Some(entry.clone());
            }
        }
        None
    }

    pub fn record(&self, key: OversizeRejectionKey, entry: CachedOversizeRejection) {
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };
        let now = entry.created_at;
        evict_expired_rejections(&mut guard, now);
        if guard.entries.remove(&key).is_none() {
            while guard.entries.len() >= MAX_REJECTION_CACHE_ENTRIES {
                if let Some(oldest) = guard.order.pop_front() {
                    guard.entries.remove(&oldest);
                } else {
                    break;
                }
            }
            guard.order.push_back(key.clone());
        }
        guard.entries.insert(key, entry);
    }

    pub fn clear(&self) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.entries.clear();
            guard.order.clear();
        }
    }
}

fn evict_expired_rejections(inner: &mut OversizeRejectionInner, now: Instant) {
    while let Some(front) = inner.order.front() {
        let expired = inner
            .entries
            .get(front)
            .is_none_or(|e| now.duration_since(e.created_at) >= REJECTION_CACHE_TTL);
        if expired {
            if let Some(k) = inner.order.pop_front() {
                inner.entries.remove(&k);
            }
        } else {
            break;
        }
    }
}

/// 响应 ID 归属映射（SQLite 持久化 + 内存热镜像）：
/// - 追踪经由 Zrouter 返回的 `response_id` 所属 `(provider, origin, base_path, account)`（仅存 24 位 SHA-256 哈希，不存明文 ID）；
/// - 跨 Zrouter 重启持久化（7 天 TTL），切线后绝不把旧供应商签发的 `previous_response_id` 转发给新供应商；
/// - 单独记录被某线路拒绝过的未知/过期 `previous_response_id`（例如官方直连期间产生或缓存过期后的引用），
///   防止客户端重复发送无效引用，同时绝不误伤正常同线路续接。
#[derive(Default)]
struct ProvenanceInner {
    /// response_id_hash -> (owner_auth_endpoint_scope, unix_ts)
    map: HashMap<String, (String, i64)>,
    order: VecDeque<String>,
    /// (response_id_hash, rejected_auth_endpoint_scope) -> unix_ts
    rejected_for_scope: HashMap<(String, String), i64>,
    rejected_order: VecDeque<(String, String)>,
}

#[derive(Default)]
pub struct ResponseIdProvenance {
    inner: Mutex<ProvenanceInner>,
}

impl ResponseIdProvenance {
    fn key_hash(response_id: &str) -> String {
        short_sha256_hex(response_id.trim().as_bytes(), 24)
    }

    pub fn ensure_schema(db: &Database) -> Result<(), String> {
        let conn = crate::database::lock_conn!(db.conn);
        conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS zrouter_response_provenance (
                response_id_hash TEXT PRIMARY KEY,
                auth_endpoint_scope TEXT NOT NULL,
                updated_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_zrouter_resp_prov_updated
                ON zrouter_response_provenance(updated_at DESC);
            ",
        )
        .map_err(|e| format!("初始化响应归属表失败: {e}"))
    }

    pub fn load_from_db(&self, db: &Database) -> Result<(), String> {
        Self::ensure_schema(db)?;
        let now = chrono::Utc::now().timestamp();
        let cutoff = now.saturating_sub(PROVENANCE_TTL_SECS);
        let conn = crate::database::lock_conn!(db.conn);
        let _ = conn.execute(
            "DELETE FROM zrouter_response_provenance WHERE updated_at < ?1",
            [cutoff],
        );
        let mut stmt = conn
            .prepare(
                "SELECT response_id_hash, auth_endpoint_scope, updated_at
                 FROM zrouter_response_provenance
                 WHERE updated_at >= ?1
                 ORDER BY updated_at ASC
                 LIMIT ?2",
            )
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map(rusqlite::params![cutoff, MAX_PROVENANCE_ENTRIES as i64], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })
            .map_err(|e| e.to_string())?;

        if let Ok(mut guard) = self.inner.lock() {
            guard.map.clear();
            guard.order.clear();
            for (h, scope, ts) in rows.flatten() {
                if !h.is_empty() && !scope.is_empty() {
                    guard.order.push_back(h.clone());
                    guard.map.insert(h, (scope, ts));
                }
            }
        }
        Ok(())
    }

    pub fn record(&self, response_id: &str, auth_endpoint_scope: &str) {
        self.record_persisted(None, response_id, auth_endpoint_scope);
    }

    pub fn record_persisted(
        &self,
        db: Option<&Database>,
        response_id: &str,
        auth_endpoint_scope: &str,
    ) {
        let trimmed = response_id.trim();
        if trimmed.is_empty() || auth_endpoint_scope.is_empty() {
            return;
        }
        let now = chrono::Utc::now().timestamp();
        let k = Self::key_hash(trimmed);
        if let Ok(mut guard) = self.inner.lock() {
            let cutoff = now.saturating_sub(PROVENANCE_TTL_SECS);
            while let Some(front) = guard.order.front() {
                let expired = guard
                    .map
                    .get(front)
                    .is_none_or(|(_, ts)| *ts < cutoff);
                if expired {
                    if let Some(old) = guard.order.pop_front() {
                        guard.map.remove(&old);
                    }
                } else {
                    break;
                }
            }
            if !guard.map.contains_key(&k) {
                while guard.map.len() >= MAX_PROVENANCE_ENTRIES {
                    if let Some(old) = guard.order.pop_front() {
                        guard.map.remove(&old);
                    } else {
                        break;
                    }
                }
                guard.order.push_back(k.clone());
            }
            guard
                .map
                .insert(k.clone(), (auth_endpoint_scope.to_owned(), now));
            // 若该 ID 此前因临时异常被当前作用域标拒，现在被当前作用域成功签发则解除
            guard
                .rejected_for_scope
                .remove(&(k.clone(), auth_endpoint_scope.to_owned()));
        }
        if let Some(db) = db {
            if Self::ensure_schema(db).is_ok() {
                if let Ok(conn) = db.conn.lock() {
                    let _ = conn.execute(
                        "INSERT INTO zrouter_response_provenance
                         (response_id_hash, auth_endpoint_scope, updated_at)
                         VALUES (?1, ?2, ?3)
                         ON CONFLICT(response_id_hash) DO UPDATE SET
                           auth_endpoint_scope = excluded.auth_endpoint_scope,
                           updated_at = excluded.updated_at",
                        rusqlite::params![k, auth_endpoint_scope, now],
                    );
                }
            }
        }
    }

    /// 标记一个来源不明或已过期的 `previous_response_id` 已被指定作用域上游明确拒绝，
    /// 防止同一会话对该失效 ID 反复重试，且绝不影响其他线路。
    pub fn mark_rejected_for_scope(&self, response_id: &str, rejected_auth_endpoint_scope: &str) {
        let trimmed = response_id.trim();
        if trimmed.is_empty() || rejected_auth_endpoint_scope.is_empty() {
            return;
        }
        let now = chrono::Utc::now().timestamp();
        let cutoff = now.saturating_sub(REJECTED_SCOPE_TTL_SECS);
        let key = (Self::key_hash(trimmed), rejected_auth_endpoint_scope.to_owned());
        if let Ok(mut guard) = self.inner.lock() {
            while let Some(front) = guard.rejected_order.front() {
                let expired = guard
                    .rejected_for_scope
                    .get(front)
                    .is_none_or(|ts| *ts < cutoff);
                if expired {
                    if let Some(old) = guard.rejected_order.pop_front() {
                        guard.rejected_for_scope.remove(&old);
                    }
                } else {
                    break;
                }
            }
            if !guard.rejected_for_scope.contains_key(&key) {
                while guard.rejected_for_scope.len() >= MAX_REJECTED_SCOPE_ENTRIES {
                    if let Some(old) = guard.rejected_order.pop_front() {
                        guard.rejected_for_scope.remove(&old);
                    } else {
                        break;
                    }
                }
                guard.rejected_order.push_back(key.clone());
            }
            guard.rejected_for_scope.insert(key, now);
        }
    }

    /// 当 `response_id` 确凿归属另一供应商/端点/账号，或此前已被当前作用域明确拒绝时返回 `true`。
    /// 对从未见过且未被当前作用域拒绝的引用返回 `false`，避免误伤正常同线路续接。
    pub fn is_foreign(&self, response_id: &str, current_auth_endpoint_scope: &str) -> bool {
        let trimmed = response_id.trim();
        if trimmed.is_empty() {
            return false;
        }
        let Ok(guard) = self.inner.lock() else {
            return false;
        };
        let now = chrono::Utc::now().timestamp();
        let k = Self::key_hash(trimmed);
        if let Some((owner_scope, ts)) = guard.map.get(&k) {
            if now.saturating_sub(*ts) < PROVENANCE_TTL_SECS {
                return owner_scope != current_auth_endpoint_scope;
            }
        }
        if let Some(rej_ts) = guard
            .rejected_for_scope
            .get(&(k, current_auth_endpoint_scope.to_owned()))
        {
            if now.saturating_sub(*rej_ts) < REJECTED_SCOPE_TTL_SECS {
                return true;
            }
        }
        false
    }

    pub fn clear(&self) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.map.clear();
            guard.order.clear();
            guard.rejected_for_scope.clear();
            guard.rejected_order.clear();
        }
    }

    /// 供测试模拟归属缓存过期（将所有记录时间戳回拨至 TTL 之前）。
    #[cfg(test)]
    pub fn expire_all_for_test(&self) {
        if let Ok(mut guard) = self.inner.lock() {
            let expired_ts = chrono::Utc::now()
                .timestamp()
                .saturating_sub(PROVENANCE_TTL_SECS + 3600);
            for (_, ts) in guard.map.values_mut() {
                *ts = expired_ts;
            }
            for ts in guard.rejected_for_scope.values_mut() {
                *ts = expired_ts;
            }
        }
    }
}

/// 计算请求内容指纹（零整包克隆，流式写入 SHA-256）：
/// 只要文本、图片、工具调用或模型有任意变化，指纹立即改变，绝不误伤正常新消息。
pub fn request_content_fingerprint(body: &Value) -> String {
    struct HashWriter(Sha256);
    impl std::io::Write for HashWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.update(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = HashWriter(Sha256::new());
    let _ = serde_json::to_writer(&mut writer, body);
    let digest = writer.0.finalize();
    let mut out = String::with_capacity(32);
    for b in &digest[..16] {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

pub fn short_sha256_hex(data: &[u8], hex_len: usize) -> String {
    let digest = Sha256::digest(data);
    let bytes_needed = hex_len.div_ceil(2).min(digest.len());
    let mut out = String::with_capacity(bytes_needed * 2);
    for b in &digest[..bytes_needed] {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out.truncate(hex_len);
    out
}

// ============================================================================
// 分级历史图片压缩 + 已有可靠摘要替代（严格保护上下文完整性与当前轮原图）
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ImageSlotKind {
    ResponsesInputContent {
        item_idx: usize,
        block_idx: usize,
    },
    ResponsesToolOutput {
        item_idx: usize,
        block_idx: usize,
    },
    MessagesContent {
        msg_idx: usize,
        block_idx: usize,
    },
    MessagesToolResultContent {
        msg_idx: usize,
        block_idx: usize,
        nested_idx: usize,
    },
    GeminiPart {
        content_idx: usize,
        part_idx: usize,
    },
}

#[derive(Debug, Clone)]
struct ImageSlot {
    kind: ImageSlotKind,
    is_current_turn: bool,
    b64_len: usize,
    /// 原始未有损编码前 Base64 字符串的 SHA-256（64 位小写 hex）
    orig_b64_sha256: String,
    /// 原始解码后图片二进制字节的 SHA-256（64 位小写 hex，用于内容哈希精确锚定摘要）
    orig_raw_sha256: String,
    /// 仅当该图片槽位带有显式唯一结构化标识（如 `image_id` 字段或紧邻同块 `[image_id=...]` / 文件名标记）时填充
    explicit_label: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct OversizeProtectionResult {
    pub triggered: bool,
    pub before_bytes: u64,
    pub after_bytes: u64,
    pub target_bytes: u64,
    pub tiered_compressed_images: usize,
    pub summary_replaced_images: usize,
    pub preserved_current_turn_images: usize,
    pub fits_target: bool,
    pub needs_user_authorization: bool,
}

fn is_responses_tool_call(item: &Value) -> Option<&str> {
    let ty = item.get("type").and_then(Value::as_str).unwrap_or("");
    if matches!(
        ty,
        "function_call"
            | "custom_tool_call"
            | "local_shell_call"
            | "computer_call"
            | "mcp_call"
    ) {
        item.get("call_id")
            .or_else(|| item.get("id"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
    } else {
        None
    }
}

fn is_responses_tool_output(item: &Value) -> Option<&str> {
    let ty = item.get("type").and_then(Value::as_str).unwrap_or("");
    if matches!(
        ty,
        "function_call_output"
            | "custom_tool_call_output"
            | "local_shell_call_output"
            | "computer_call_output"
    ) || item.get("role").and_then(Value::as_str) == Some("tool")
    {
        item.get("call_id")
            .or_else(|| item.get("tool_call_id"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
    } else {
        None
    }
}

fn is_responses_real_user(item: &Value) -> bool {
    if item.get("role").and_then(Value::as_str) != Some("user") {
        return false;
    }
    if item.get("call_id").is_some() || item.get("tool_call_id").is_some() {
        return false;
    }
    if !matches!(
        item.get("type").and_then(Value::as_str),
        None | Some("message")
    ) {
        return false;
    }
    // 排除纯 tool_result 包装
    if let Some(arr) = item.get("content").and_then(Value::as_array) {
        if !arr.is_empty()
            && arr
                .iter()
                .all(|b| b.get("type").and_then(Value::as_str) == Some("tool_result"))
        {
            return false;
        }
    }
    true
}

fn is_responses_meta_item(item: &Value) -> bool {
    matches!(
        item.get("role").and_then(Value::as_str),
        Some("system" | "developer")
    )
}

fn compute_responses_current_turn_start(items: &[Value]) -> usize {
    if items.is_empty() {
        return 0;
    }
    // 1. 定位最后一个真实用户消息；reasoning / function_call / function_call_output / 中间进度回复绝不开启新轮
    let Some(last_u) = items.iter().rposition(is_responses_real_user) else {
        // 无法识别真实用户轮次边界时，保守保护全部图片
        return 0;
    };

    // 2. 合并同一轮中连续发送的多个 user 条目（如图片与文字拆成多条 user 消息）
    let mut turn_start = last_u;
    while turn_start > 0 {
        if is_responses_real_user(&items[turn_start - 1]) {
            turn_start -= 1;
        } else {
            break;
        }
    }

    // 3. 工具调用关联修正：若当前轮中的 tool_output 引用了更早的 tool_call，说明仍属同一未完结任务链，
    //    将当前轮起点回溯至对应 tool_call 所属的用户轮起始位置。
    loop {
        let mut needed_call_ids: HashSet<&str> = HashSet::new();
        for item in &items[turn_start..] {
            if let Some(cid) = is_responses_tool_output(item) {
                needed_call_ids.insert(cid);
            }
        }
        // 也检查 turn_start 之前是否存在未闭合的悬空 tool_call（没有在 turn_start 之前收到对应 output）
        let mut prior_calls: HashMap<&str, usize> = HashMap::new();
        let mut prior_outputs: HashSet<&str> = HashSet::new();
        for (i, item) in items[..turn_start].iter().enumerate() {
            if let Some(cid) = is_responses_tool_call(item) {
                prior_calls.insert(cid, i);
            }
            if let Some(cid) = is_responses_tool_output(item) {
                prior_outputs.insert(cid);
            }
        }
        let mut earliest_pull: Option<usize> = None;
        for (cid, decl_idx) in &prior_calls {
            if needed_call_ids.contains(cid) || !prior_outputs.contains(cid) {
                earliest_pull = Some(earliest_pull.map_or(*decl_idx, |cur| cur.min(*decl_idx)));
            }
        }
        let Some(pull_idx) = earliest_pull else {
            break;
        };
        // 回溯到包含 pull_idx 的最近真实用户轮起点
        let Some(prev_u) = items[..=pull_idx].iter().rposition(is_responses_real_user) else {
            return 0;
        };
        let mut next_start = prev_u;
        while next_start > 0 && is_responses_real_user(&items[next_start - 1]) {
            next_start -= 1;
        }
        if next_start >= turn_start {
            return 0;
        }
        turn_start = next_start;
    }

    if turn_start == 0 {
        return 0;
    }

    // 4. 校验 turn_start 之前确实存在明确已完结的先前轮次（至少包含一条 assistant 最终回复或历史 compaction 摘要）；
    //    若前序只有孤立工具输出/reasoning/system 或异常乱序，则保守返回 0 保护全部原图；
    //    若最后一条已完结回复之后、turn_start 之前存在未完结的 user 消息或工具返回截图，则把 turn_start 回溯到那里一起保护。
    let mut saw_prior_user_or_compaction = false;
    let mut last_completed_idx: Option<usize> = None;
    let mut prior_call_ids: HashSet<&str> = HashSet::new();
    for (idx, item) in items[..turn_start].iter().enumerate() {
        if let Some(cid) = is_responses_tool_call(item) {
            prior_call_ids.insert(cid);
        }
        if is_responses_meta_item(item) {
            continue;
        }
        if item.get("type").and_then(Value::as_str) == Some("compaction") {
            saw_prior_user_or_compaction = true;
            last_completed_idx = Some(idx);
        } else if is_responses_real_user(item) {
            saw_prior_user_or_compaction = true;
        } else if item.get("role").and_then(Value::as_str) == Some("assistant") {
            if saw_prior_user_or_compaction {
                last_completed_idx = Some(idx);
            }
        }
    }

    let Some(boundary) = last_completed_idx else {
        return 0;
    };

    for (rel, item) in items[boundary + 1..turn_start].iter().enumerate() {
        let abs_idx = boundary + 1 + rel;
        if let Some(cid) = is_responses_tool_output(item) {
            if !prior_call_ids.contains(cid) {
                return 0;
            }
        }
        let has_inline_image = item
            .get("content")
            .or_else(|| item.get("output"))
            .and_then(Value::as_array)
            .is_some_and(|arr| {
                arr.iter().any(|b| {
                    b.get("image_url")
                        .and_then(Value::as_str)
                        .is_some_and(|u| u.starts_with("data:image/"))
                })
            });
        if is_responses_real_user(item) || has_inline_image {
            return abs_idx;
        }
    }
    turn_start
}

fn is_messages_tool_result(msg: &Value) -> bool {
    let role = msg.get("role").and_then(Value::as_str).unwrap_or("");
    if matches!(role, "tool" | "function") {
        return true;
    }
    if role == "user" {
        if let Some(arr) = msg.get("content").and_then(Value::as_array) {
            // Anthropic Messages 协议把 tool_result 放在 role="user" 消息中，绝不能将其误判为新用户轮！
            if arr
                .iter()
                .any(|b| b.get("type").and_then(Value::as_str) == Some("tool_result"))
            {
                return true;
            }
        }
    }
    false
}

fn is_messages_real_user(msg: &Value) -> bool {
    msg.get("role").and_then(Value::as_str) == Some("user") && !is_messages_tool_result(msg)
}

fn is_messages_completed_assistant(msg: &Value) -> bool {
    if msg.get("role").and_then(Value::as_str) != Some("assistant") {
        return false;
    }
    if msg
        .get("tool_calls")
        .and_then(Value::as_array)
        .is_some_and(|a| !a.is_empty())
        || msg.get("function_call").is_some_and(|v| !v.is_null())
    {
        return false;
    }
    if let Some(arr) = msg.get("content").and_then(Value::as_array) {
        if arr
            .iter()
            .any(|b| b.get("type").and_then(Value::as_str) == Some("tool_use"))
        {
            return false;
        }
    }
    true
}

fn collect_messages_tool_call_ids(msg: &Value) -> Vec<&str> {
    let mut ids = Vec::new();
    if let Some(tcs) = msg.get("tool_calls").and_then(Value::as_array) {
        for tc in tcs {
            if let Some(id) = tc.get("id").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                ids.push(id);
            }
        }
    }
    if let Some(arr) = msg.get("content").and_then(Value::as_array) {
        for b in arr {
            if b.get("type").and_then(Value::as_str) == Some("tool_use") {
                if let Some(id) = b.get("id").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                    ids.push(id);
                }
            }
        }
    }
    ids
}

fn collect_messages_tool_result_ids(msg: &Value) -> Vec<&str> {
    let mut ids = Vec::new();
    if let Some(id) = msg
        .get("tool_call_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        ids.push(id);
    }
    if let Some(arr) = msg.get("content").and_then(Value::as_array) {
        for b in arr {
            if b.get("type").and_then(Value::as_str) == Some("tool_result") {
                if let Some(id) = b
                    .get("tool_use_id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    ids.push(id);
                }
            }
        }
    }
    ids
}

fn compute_messages_current_turn_start(msgs: &[Value]) -> usize {
    if msgs.is_empty() {
        return 0;
    }
    let Some(last_u) = msgs.iter().rposition(is_messages_real_user) else {
        return 0;
    };
    let mut turn_start = last_u;
    while turn_start > 0 && is_messages_real_user(&msgs[turn_start - 1]) {
        turn_start -= 1;
    }

    loop {
        let mut needed: HashSet<&str> = HashSet::new();
        for m in &msgs[turn_start..] {
            for id in collect_messages_tool_result_ids(m) {
                needed.insert(id);
            }
        }
        let mut prior_calls: HashMap<&str, usize> = HashMap::new();
        let mut prior_results: HashSet<&str> = HashSet::new();
        for (i, m) in msgs[..turn_start].iter().enumerate() {
            for id in collect_messages_tool_call_ids(m) {
                prior_calls.insert(id, i);
            }
            for id in collect_messages_tool_result_ids(m) {
                prior_results.insert(id);
            }
        }
        let mut earliest_pull: Option<usize> = None;
        for (id, idx) in &prior_calls {
            if needed.contains(id) || !prior_results.contains(id) {
                earliest_pull = Some(earliest_pull.map_or(*idx, |c| c.min(*idx)));
            }
        }
        let Some(pull_idx) = earliest_pull else {
            break;
        };
        let Some(prev_u) = msgs[..=pull_idx].iter().rposition(is_messages_real_user) else {
            return 0;
        };
        let mut next_start = prev_u;
        while next_start > 0 && is_messages_real_user(&msgs[next_start - 1]) {
            next_start -= 1;
        }
        if next_start >= turn_start {
            return 0;
        }
        turn_start = next_start;
    }

    if turn_start == 0 {
        return 0;
    }

    let mut saw_prior_user = false;
    let mut saw_completed_assistant = false;
    let mut last_non_sys_completed = false;
    for m in &msgs[..turn_start] {
        let role = m.get("role").and_then(Value::as_str).unwrap_or("");
        if matches!(role, "system" | "developer") {
            continue;
        }
        if is_messages_real_user(m) {
            saw_prior_user = true;
            last_non_sys_completed = false;
        } else if is_messages_completed_assistant(m) {
            if saw_prior_user {
                saw_completed_assistant = true;
            }
            last_non_sys_completed = true;
        } else {
            last_non_sys_completed = false;
        }
    }
    if !saw_completed_assistant || !last_non_sys_completed {
        return 0;
    }
    turn_start
}

fn is_gemini_tool_response(c: &Value) -> bool {
    if c.get("role").and_then(Value::as_str) == Some("function") {
        return true;
    }
    c.get("parts")
        .and_then(Value::as_array)
        .is_some_and(|parts| {
            parts
                .iter()
                .any(|p| p.get("functionResponse").is_some() || p.get("function_response").is_some())
        })
}

fn is_gemini_real_user(c: &Value) -> bool {
    matches!(c.get("role").and_then(Value::as_str), None | Some("user"))
        && !is_gemini_tool_response(c)
}

fn is_gemini_completed_model(c: &Value) -> bool {
    if c.get("role").and_then(Value::as_str) != Some("model") {
        return false;
    }
    !c.get("parts")
        .and_then(Value::as_array)
        .is_some_and(|parts| {
            parts
                .iter()
                .any(|p| p.get("functionCall").is_some() || p.get("function_call").is_some())
        })
}

fn compute_gemini_current_turn_start(contents: &[Value]) -> usize {
    if contents.is_empty() {
        return 0;
    }
    let Some(last_u) = contents.iter().rposition(is_gemini_real_user) else {
        return 0;
    };
    let mut turn_start = last_u;
    while turn_start > 0 && is_gemini_real_user(&contents[turn_start - 1]) {
        turn_start -= 1;
    }
    if turn_start == 0 {
        return 0;
    }
    let mut saw_prior_user = false;
    let mut saw_completed_model = false;
    let mut last_completed = false;
    for c in &contents[..turn_start] {
        if is_gemini_real_user(c) {
            saw_prior_user = true;
            last_completed = false;
        } else if is_gemini_completed_model(c) {
            if saw_prior_user {
                saw_completed_model = true;
            }
            last_completed = true;
        } else {
            last_completed = false;
        }
    }
    if !saw_completed_model || !last_completed {
        return 0;
    }
    turn_start
}

/// 找出当前用户轮的起始顶层索引：
/// - 基于真实用户轮次与工具调用配对关系判定边界；
/// - reasoning、function_call、function_call_output、tool_use/tool_result 与中间进度回复均属当前任务链，绝不开启新轮；
/// - 同一用户连续发送的多条 user 消息合并归入当前轮；
/// - 无法可靠判定边界或消息顺序异常时，保守返回 `0` 保护全部原图。
fn current_turn_start_idx(body: &Value) -> (usize, usize, usize) {
    let responses_start = body
        .get("input")
        .and_then(Value::as_array)
        .map(|items| compute_responses_current_turn_start(items))
        .unwrap_or(0);

    let messages_start = body
        .get("messages")
        .and_then(Value::as_array)
        .map(|msgs| compute_messages_current_turn_start(msgs))
        .unwrap_or(0);

    let gemini_start = body
        .get("contents")
        .and_then(Value::as_array)
        .map(|contents| compute_gemini_current_turn_start(contents))
        .unwrap_or(0);

    (responses_start, messages_start, gemini_start)
}

/// 从图片块自身结构化字段或紧邻其前的单个显式标签块提取唯一图片标识（绝不猜测普通自然语言文本）。
fn extract_explicit_image_label(blocks: &[Value], block_idx: usize) -> Option<String> {
    let block = blocks.get(block_idx)?;
    for key in ["image_id", "id", "name", "filename"] {
        if let Some(v) = block.get(key).and_then(Value::as_str) {
            let trimmed = v.trim();
            if !trimmed.is_empty() && trimmed.len() <= 80 && !trimmed.contains('\n') {
                return Some(trimmed.to_owned());
            }
        }
    }
    if block_idx > 0 {
        let prev = &blocks[block_idx - 1];
        if let Some(txt) = prev.get("text").and_then(Value::as_str) {
            if let Some(label) = parse_explicit_slot_label_tag(txt) {
                return Some(label);
            }
        }
    }
    None
}

/// 仅解析显式结构化单图标签（如 `[image_id=img_A]` / `[图片ID: screen_1.png]`），拒绝普通句子。
fn parse_explicit_slot_label_tag(text: &str) -> Option<String> {
    let trimmed = text.trim();
    if trimmed.len() > 160 || trimmed.contains('\n') {
        return None;
    }
    let lower = trimmed.to_ascii_lowercase();
    for prefix in [
        "[image_id=",
        "[image_id:",
        "[图片id=",
        "[图片id:",
        "[图片id：",
        "image_id=",
        "image_id:",
    ] {
        if let Some(pos) = lower.find(prefix) {
            let after = &trimmed[pos + prefix.len()..];
            let end = after
                .find(|c: char| c == ']' || c.is_whitespace())
                .unwrap_or(after.len());
            let label = after[..end].trim();
            if !label.is_empty() && label.len() <= 64 {
                return Some(label.to_owned());
            }
        }
    }
    None
}

fn build_image_slot(
    kind: ImageSlotKind,
    is_current_turn: bool,
    b64: &str,
    explicit_label: Option<String>,
) -> ImageSlot {
    let orig_b64_sha256 = short_sha256_hex(b64.as_bytes(), 64);
    let orig_raw_sha256 = B64
        .decode(b64.as_bytes())
        .map(|raw| short_sha256_hex(&raw, 64))
        .unwrap_or_else(|_| orig_b64_sha256.clone());
    ImageSlot {
        kind,
        is_current_turn,
        b64_len: b64.len(),
        orig_b64_sha256,
        orig_raw_sha256,
        explicit_label,
    }
}

fn collect_image_slots(body: &Value) -> Vec<ImageSlot> {
    let (resp_cur, msg_cur, gem_cur) = current_turn_start_idx(body);
    let mut slots = Vec::new();

    if let Some(items) = body.get("input").and_then(Value::as_array) {
        for (item_idx, item) in items.iter().enumerate() {
            let is_cur = item_idx >= resp_cur;
            if let Some(blocks) = item.get("content").and_then(Value::as_array) {
                for (block_idx, block) in blocks.iter().enumerate() {
                    if let Some((_mime, b64)) = extract_block_b64(block) {
                        let label = extract_explicit_image_label(blocks, block_idx);
                        slots.push(build_image_slot(
                            ImageSlotKind::ResponsesInputContent {
                                item_idx,
                                block_idx,
                            },
                            is_cur,
                            &b64,
                            label,
                        ));
                    }
                }
            }
            if let Some(blocks) = item.get("output").and_then(Value::as_array) {
                for (block_idx, block) in blocks.iter().enumerate() {
                    if let Some((_mime, b64)) = extract_block_b64(block) {
                        let label = extract_explicit_image_label(blocks, block_idx);
                        slots.push(build_image_slot(
                            ImageSlotKind::ResponsesToolOutput {
                                item_idx,
                                block_idx,
                            },
                            is_cur,
                            &b64,
                            label,
                        ));
                    }
                }
            }
        }
    }

    if let Some(msgs) = body.get("messages").and_then(Value::as_array) {
        for (msg_idx, msg) in msgs.iter().enumerate() {
            let is_cur = msg_idx >= msg_cur;
            if let Some(blocks) = msg.get("content").and_then(Value::as_array) {
                for (block_idx, block) in blocks.iter().enumerate() {
                    if let Some((_mime, b64)) = extract_block_b64(block) {
                        let label = extract_explicit_image_label(blocks, block_idx);
                        slots.push(build_image_slot(
                            ImageSlotKind::MessagesContent { msg_idx, block_idx },
                            is_cur,
                            &b64,
                            label,
                        ));
                    } else if block.get("type").and_then(Value::as_str) == Some("tool_result") {
                        if let Some(nested) = block.get("content").and_then(Value::as_array) {
                            for (nested_idx, nblock) in nested.iter().enumerate() {
                                if let Some((_mime, b64)) = extract_block_b64(nblock) {
                                    let label = extract_explicit_image_label(nested, nested_idx);
                                    slots.push(build_image_slot(
                                        ImageSlotKind::MessagesToolResultContent {
                                            msg_idx,
                                            block_idx,
                                            nested_idx,
                                        },
                                        is_cur,
                                        &b64,
                                        label,
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    if let Some(contents) = body.get("contents").and_then(Value::as_array) {
        for (content_idx, content) in contents.iter().enumerate() {
            let is_cur = content_idx >= gem_cur;
            if let Some(parts) = content.get("parts").and_then(Value::as_array) {
                for (part_idx, part) in parts.iter().enumerate() {
                    let inline = part
                        .get("inlineData")
                        .or_else(|| part.get("inline_data"));
                    if let Some(obj) = inline {
                        let mime = obj
                            .get("mimeType")
                            .or_else(|| obj.get("mime_type"))
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let data = obj.get("data").and_then(Value::as_str).unwrap_or("");
                        if mime.starts_with("image/") && !data.is_empty() {
                            let label = extract_explicit_image_label(parts, part_idx);
                            slots.push(build_image_slot(
                                ImageSlotKind::GeminiPart {
                                    content_idx,
                                    part_idx,
                                },
                                is_cur,
                                data,
                                label,
                            ));
                        }
                    }
                }
            }
        }
    }

    slots
}

/// 判断上游错误是否明确表示 `previous_response_id` 失效、未知或不属于当前线路。
pub fn is_previous_response_not_found_error(status: u16, raw_body: &str) -> bool {
    if !matches!(status, 400 | 404 | 422) {
        return false;
    }
    let lower = raw_body.to_ascii_lowercase();
    lower.contains("previous_response_not_found")
        || (lower.contains("previous_response")
            && (lower.contains("not found")
                || lower.contains("invalid")
                || lower.contains("expired")
                || lower.contains("unknown")
                || lower.contains("does not exist")))
        || (lower.contains("previous response")
            && (lower.contains("not found") || lower.contains("expired")))
}

fn read_slot_b64(body: &Value, kind: ImageSlotKind) -> Option<(String, String)> {
    match kind {
        ImageSlotKind::ResponsesInputContent {
            item_idx,
            block_idx,
        } => extract_block_b64(body.get("input")?.get(item_idx)?.get("content")?.get(block_idx)?),
        ImageSlotKind::ResponsesToolOutput {
            item_idx,
            block_idx,
        } => extract_block_b64(body.get("input")?.get(item_idx)?.get("output")?.get(block_idx)?),
        ImageSlotKind::MessagesContent { msg_idx, block_idx } => {
            extract_block_b64(body.get("messages")?.get(msg_idx)?.get("content")?.get(block_idx)?)
        }
        ImageSlotKind::MessagesToolResultContent {
            msg_idx,
            block_idx,
            nested_idx,
        } => extract_block_b64(
            body.get("messages")?
                .get(msg_idx)?
                .get("content")?
                .get(block_idx)?
                .get("content")?
                .get(nested_idx)?,
        ),
        ImageSlotKind::GeminiPart {
            content_idx,
            part_idx,
        } => {
            let part = body
                .get("contents")?
                .get(content_idx)?
                .get("parts")?
                .get(part_idx)?;
            let obj = part.get("inlineData").or_else(|| part.get("inline_data"))?;
            let mime = obj
                .get("mimeType")
                .or_else(|| obj.get("mime_type"))
                .and_then(Value::as_str)?;
            let data = obj.get("data").and_then(Value::as_str)?;
            Some((mime.to_owned(), data.to_owned()))
        }
    }
}

fn extract_block_b64(block: &Value) -> Option<(String, String)> {
    let btype = block.get("type").and_then(Value::as_str).unwrap_or("");
    match btype {
        "input_image" | "image_url" => {
            let url = block
                .get("image_url")
                .and_then(|v| v.as_str().or_else(|| v.get("url").and_then(Value::as_str)))?;
            let (mime, b64) = parse_data_image_url(url)?;
            Some((mime.to_owned(), b64.to_owned()))
        }
        "image" => {
            let src = block.get("source")?;
            let mime = src.get("media_type").and_then(Value::as_str)?;
            let data = src.get("data").and_then(Value::as_str)?;
            Some((mime.to_owned(), data.to_owned()))
        }
        _ => None,
    }
}

fn write_slot_b64(body: &mut Value, kind: ImageSlotKind, new_mime: &str, new_b64: &str) -> bool {
    match kind {
        ImageSlotKind::ResponsesInputContent {
            item_idx,
            block_idx,
        } => body
            .get_mut("input")
            .and_then(|v| v.get_mut(item_idx))
            .and_then(|v| v.get_mut("content"))
            .and_then(|v| v.get_mut(block_idx))
            .is_some_and(|b| update_block_b64(b, new_mime, new_b64)),
        ImageSlotKind::ResponsesToolOutput {
            item_idx,
            block_idx,
        } => body
            .get_mut("input")
            .and_then(|v| v.get_mut(item_idx))
            .and_then(|v| v.get_mut("output"))
            .and_then(|v| v.get_mut(block_idx))
            .is_some_and(|b| update_block_b64(b, new_mime, new_b64)),
        ImageSlotKind::MessagesContent { msg_idx, block_idx } => body
            .get_mut("messages")
            .and_then(|v| v.get_mut(msg_idx))
            .and_then(|v| v.get_mut("content"))
            .and_then(|v| v.get_mut(block_idx))
            .is_some_and(|b| update_block_b64(b, new_mime, new_b64)),
        ImageSlotKind::MessagesToolResultContent {
            msg_idx,
            block_idx,
            nested_idx,
        } => body
            .get_mut("messages")
            .and_then(|v| v.get_mut(msg_idx))
            .and_then(|v| v.get_mut("content"))
            .and_then(|v| v.get_mut(block_idx))
            .and_then(|v| v.get_mut("content"))
            .and_then(|v| v.get_mut(nested_idx))
            .is_some_and(|b| update_block_b64(b, new_mime, new_b64)),
        ImageSlotKind::GeminiPart {
            content_idx,
            part_idx,
        } => {
            let Some(part) = body
                .get_mut("contents")
                .and_then(|v| v.get_mut(content_idx))
                .and_then(|v| v.get_mut("parts"))
                .and_then(|v| v.get_mut(part_idx))
            else {
                return false;
            };
            let is_camel = part.get("inlineData").is_some();
            let key = if is_camel { "inlineData" } else { "inline_data" };
            let mime_key = if is_camel { "mimeType" } else { "mime_type" };
            let Some(obj) = part.get_mut(key).and_then(Value::as_object_mut) else {
                return false;
            };
            obj.insert(mime_key.into(), Value::String(new_mime.to_owned()));
            obj.insert("data".into(), Value::String(new_b64.to_owned()));
            true
        }
    }
}

fn update_block_b64(block: &mut Value, new_mime: &str, new_b64: &str) -> bool {
    let btype = block.get("type").and_then(Value::as_str).unwrap_or("");
    match btype {
        "input_image" | "image_url" => {
            let new_url = format!("data:{new_mime};base64,{new_b64}");
            if let Some(slot) = block.get_mut("image_url") {
                if slot.is_string() {
                    *slot = Value::String(new_url);
                    return true;
                } else if let Some(obj) = slot.as_object_mut() {
                    obj.insert("url".into(), Value::String(new_url));
                    return true;
                }
            }
            false
        }
        "image" => {
            if let Some(src) = block.get_mut("source").and_then(Value::as_object_mut) {
                src.insert("media_type".into(), Value::String(new_mime.to_owned()));
                src.insert("data".into(), Value::String(new_b64.to_owned()));
                return true;
            }
            false
        }
        _ => false,
    }
}

/// 严格校验候选摘要正文是否属于可靠、完整的图片视觉描述：
/// - 禁止普通进度说明（如 "I will check your project and get back to you..."）；
/// - 禁止代码、终端日志、堆栈报错、工具输出与普通用户指令；
/// - 禁止空、过短、截断、损坏或占位符内容；
/// 无法确定可靠性时一律返回 `None`（保留原图）。
fn validate_reliable_image_description(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.contains('\u{FFFD}') {
        return None;
    }
    if trimmed
        .chars()
        .any(|c| c.is_control() && !matches!(c, '\t' | ' '))
    {
        return None;
    }
    let non_ws: usize = trimmed.chars().filter(|c| !c.is_whitespace()).count();
    if non_ws < 16 {
        return None;
    }
    // 拒绝截断、损坏、未闭合或占位符文本
    if trimmed.ends_with("...")
        || trimmed.ends_with('…')
        || trimmed.ends_with("..")
        || trimmed.ends_with('[')
        || trimmed.ends_with('(')
        || trimmed.ends_with(':')
        || trimmed.ends_with('：')
    {
        return None;
    }
    let lower = trimmed.to_ascii_lowercase();
    for forbidden in [
        "placeholder",
        "image removed",
        "image omitted",
        "[truncated",
        "(truncated",
        "truncated",
        "corrupted",
        "broken summary",
        "invalid summary",
        "n/a",
        "待补充",
        "已删除",
        "截断",
        "损坏",
        "占位符",
        // 行动承诺/普通开发进度说明（非图片视觉描述）
        "i will check",
        "i'll check",
        "get back to you",
        "after the build",
        "let me check",
        "let me inspect",
        "let me look",
        "working on it",
        "will update you",
        "please wait",
        "one moment",
        "稍后回复",
        "等构建完成",
        "正在检查",
        "正在排查",
        "我会检查",
        "我将检查",
        "让我先看",
        "马上处理",
        // 代码、终端日志、堆栈报错、工具输出
        "```",
        "fn ",
        "pub fn ",
        "function ",
        "const ",
        "import ",
        "class ",
        "def ",
        "select ",
        "insert into ",
        "error[e",
        "traceback",
        "exception:",
        "panicked at",
        "stack trace",
        "exit code",
        "diff --git",
        "stderr:",
        "stdout:",
        "cargo test",
        "npm run",
        "curl ",
        "http 500",
        "http 502",
        "http 503",
        "http 413",
    ] {
        if lower.contains(forbidden) {
            return None;
        }
    }
    // 拒绝普通用户指令/提问句
    if trimmed.ends_with('?') || trimmed.ends_with('？') {
        return None;
    }
    for cmd_prefix in [
        "please ",
        "can you ",
        "could you ",
        "help me ",
        "fix ",
        "check ",
        "i will ",
        "i'll ",
        "let me ",
        "请帮我",
        "请检查",
        "帮我看",
        "请修复",
        "为什么",
    ] {
        if lower.starts_with(cmd_prefix) {
            return None;
        }
    }
    // 检查括号是否基本平衡，避免截断片段
    let open_paren = trimmed.matches('(').count() + trimmed.matches('（').count();
    let close_paren = trimmed.matches(')').count() + trimmed.matches('）').count();
    let open_bracket = trimmed.matches('[').count() + trimmed.matches('【').count();
    let close_bracket = trimmed.matches(']').count() + trimmed.matches('】').count();
    if open_paren != close_paren || open_bracket != close_bracket {
        return None;
    }
    if trimmed.chars().count() > 260 {
        // 过长段落可能是综合长文或整段回复，拒绝强行截断成残缺摘要
        return None;
    }
    Some(trimmed.to_owned())
}

#[derive(Debug)]
struct StructuredImageSummary {
    sha256_prefix: Option<String>,
    image_label: Option<String>,
    description: String,
    fingerprint: String,
}

/// 从单条结构化文本行解析显式绑定的图片摘要条目。
/// 仅接受带有明确内容哈希或显式图片 ID 锚定的结构化格式：
/// - `[image_summary sha256=<hex8+>] <description>`
/// - `[图片摘要 sha256=<hex8+>] <description>`
/// - `[image_summary id=<label>] <description>`
/// - `[图片摘要 id=<label>] <description>`
/// 任何普通助手回复、开发进度、代码、日志或无明确锚定的长文一律忽略！
fn parse_structured_summary_line(line: &str) -> Option<StructuredImageSummary> {
    let trimmed = line.trim();
    if !trimmed.starts_with('[') {
        return None;
    }
    let close = trimmed.find(']')?;
    let header = trimmed[1..close].trim();
    let rest = trimmed[close + 1..].trim();
    let rest = rest
        .strip_prefix(':')
        .or_else(|| rest.strip_prefix('：'))
        .unwrap_or(rest)
        .trim();

    let header_lower = header.to_ascii_lowercase();
    let after_tag = if let Some(s) = header_lower.strip_prefix("image_summary ") {
        &header[header.len() - s.len()..]
    } else if let Some(s) = header.strip_prefix("图片摘要 ") {
        s
    } else {
        return None;
    }
    .trim();

    let mut sha256_prefix: Option<String> = None;
    let mut image_label: Option<String> = None;
    for token in after_tag.split_whitespace() {
        let tok_lower = token.to_ascii_lowercase();
        if let Some(hex) = tok_lower
            .strip_prefix("sha256=")
            .or_else(|| tok_lower.strip_prefix("image_sha256="))
        {
            if hex.len() >= 8 && hex.len() <= 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                sha256_prefix = Some(hex.to_owned());
            } else {
                // 声明了 sha256 但格式损坏 -> 整条拒绝
                return None;
            }
        } else if let Some(rest_id) = token
            .strip_prefix("id=")
            .or_else(|| token.strip_prefix("ID="))
            .or_else(|| token.strip_prefix("image_id="))
        {
            let lbl = rest_id.trim();
            if !lbl.is_empty() && lbl.len() <= 64 {
                image_label = Some(lbl.to_owned());
            } else {
                return None;
            }
        }
    }

    if sha256_prefix.is_none() && image_label.is_none() {
        return None;
    }
    let description = validate_reliable_image_description(rest)?;
    let fingerprint = short_sha256_hex(description.as_bytes(), 24);
    Some(StructuredImageSummary {
        sha256_prefix,
        image_label,
        description,
        fingerprint,
    })
}

/// 收集对话中全部带有明确哈希或显式 ID 绑定的结构化图片摘要（不扫工具输出/代码，仅扫非工具文本）。
fn collect_structured_summaries(body: &Value) -> Vec<StructuredImageSummary> {
    let mut out = Vec::new();
    let mut scan_text = |text: &str| {
        for line in text.lines() {
            if let Some(entry) = parse_structured_summary_line(line) {
                out.push(entry);
            }
        }
    };

    if let Some(items) = body.get("input").and_then(Value::as_array) {
        for item in items {
            // 严禁把工具输出内容当作图片摘要来源
            if is_responses_tool_output(item).is_some() || is_responses_tool_call(item).is_some() {
                continue;
            }
            if let Some(txt) = extract_item_text(item) {
                scan_text(&txt);
            }
        }
    }
    if let Some(msgs) = body.get("messages").and_then(Value::as_array) {
        for msg in msgs {
            if is_messages_tool_result(msg) {
                continue;
            }
            if let Some(txt) = extract_item_text(msg) {
                scan_text(&txt);
            }
        }
    }
    if let Some(contents) = body.get("contents").and_then(Value::as_array) {
        for content in contents {
            if is_gemini_tool_response(content) {
                continue;
            }
            if let Some(txt) = extract_gemini_text(content) {
                scan_text(&txt);
            }
        }
    }
    out
}

/// 在对话上下文中查找与指定较早历史图片具备**明确强关联依据**的已有可靠摘要：
/// 1. 优先要求 SHA-256 内容哈希精确匹配（原图字节哈希或原始 Base64 哈希前缀 ≥ 8 位），跨多图、抗乱序；
/// 2. 其次仅允许槽位自身带有全局唯一显式 `image_id` 标识，且摘要条目精确绑定该唯一 `id`；
/// 3. 禁止凭相邻位置或回复长度猜测，禁止普通进度/代码/日志/报错/用户指令，禁止一段摘要复用到多张不同图片；
/// 4. 找不到可靠强关联依据时一律返回 `None`（保留原图）。
fn find_existing_reliable_summary_for_slot(
    structured_summaries: &[StructuredImageSummary],
    unique_label_counts: &HashMap<String, usize>,
    slot: &ImageSlot,
    used_summary_fingerprints: &HashSet<String>,
) -> Option<(String, String)> {
    // 1. 最强关联：内容 SHA-256 哈希精确匹配（支持原始二进制 SHA-256 与原始 Base64 SHA-256）
    for cand in structured_summaries {
        if used_summary_fingerprints.contains(&cand.fingerprint) {
            continue;
        }
        if let Some(ref hex) = cand.sha256_prefix {
            let matches_hash = slot.orig_raw_sha256.starts_with(hex.as_str())
                || slot.orig_b64_sha256.starts_with(hex.as_str());
            if matches_hash {
                // 若同时声明了 id，则 id 也必须一致，杜绝半截损坏/错配关联
                if let Some(ref cid) = cand.image_label {
                    if slot.explicit_label.as_deref() != Some(cid.as_str()) {
                        continue;
                    }
                }
                return Some((cand.description.clone(), cand.fingerprint.clone()));
            }
        }
    }

    // 2. 显式唯一 ID 1-对-1 绑定（仅当该 ID 在整次请求的图片槽位中严格唯一，且无哈希冲突时）
    if let Some(ref slot_lbl) = slot.explicit_label {
        if unique_label_counts.get(slot_lbl).copied().unwrap_or(0) == 1 {
            let mut matched: Vec<&StructuredImageSummary> = structured_summaries
                .iter()
                .filter(|c| {
                    !used_summary_fingerprints.contains(&c.fingerprint)
                        && c.sha256_prefix.is_none()
                        && c.image_label.as_deref() == Some(slot_lbl.as_str())
                })
                .collect();
            // 若对同一 ID 存在多条冲突描述，视为不可靠，宁可保留原图
            if matched.len() == 1 {
                let c = matched.pop().unwrap();
                return Some((c.description.clone(), c.fingerprint.clone()));
            }
        }
    }

    None
}

fn extract_item_text(item: &Value) -> Option<String> {
    let mut parts: Vec<&str> = Vec::new();
    if let Some(s) = item.get("content").and_then(Value::as_str) {
        if !s.trim().is_empty() {
            parts.push(s.trim());
        }
    } else if let Some(arr) = item.get("content").and_then(Value::as_array) {
        for block in arr {
            if matches!(
                block.get("type").and_then(Value::as_str),
                Some("input_text" | "output_text" | "text")
            ) {
                if let Some(t) = block.get("text").and_then(Value::as_str) {
                    if !t.trim().is_empty() {
                        parts.push(t.trim());
                    }
                }
            }
        }
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("\n"))
    }
}

fn extract_gemini_text(content: &Value) -> Option<String> {
    let parts = content.get("parts").and_then(Value::as_array)?;
    let texts: Vec<&str> = parts
        .iter()
        .filter_map(|p| p.get("text").and_then(Value::as_str))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if texts.is_empty() {
        None
    } else {
        Some(texts.join("\n"))
    }
}

fn replace_slot_with_summary_text(body: &mut Value, kind: ImageSlotKind, note: String) -> bool {
    match kind {
        ImageSlotKind::ResponsesInputContent {
            item_idx,
            block_idx,
        } => {
            if let Some(block) = body
                .get_mut("input")
                .and_then(|v| v.get_mut(item_idx))
                .and_then(|v| v.get_mut("content"))
                .and_then(|v| v.get_mut(block_idx))
            {
                *block = json!({"type": "input_text", "text": note});
                return true;
            }
            false
        }
        ImageSlotKind::ResponsesToolOutput {
            item_idx,
            block_idx,
        } => {
            if let Some(block) = body
                .get_mut("input")
                .and_then(|v| v.get_mut(item_idx))
                .and_then(|v| v.get_mut("output"))
                .and_then(|v| v.get_mut(block_idx))
            {
                *block = json!({"type": "input_text", "text": note});
                return true;
            }
            false
        }
        ImageSlotKind::MessagesContent { msg_idx, block_idx } => {
            if let Some(block) = body
                .get_mut("messages")
                .and_then(|v| v.get_mut(msg_idx))
                .and_then(|v| v.get_mut("content"))
                .and_then(|v| v.get_mut(block_idx))
            {
                *block = json!({"type": "text", "text": note});
                return true;
            }
            false
        }
        ImageSlotKind::MessagesToolResultContent {
            msg_idx,
            block_idx,
            nested_idx,
        } => {
            if let Some(block) = body
                .get_mut("messages")
                .and_then(|v| v.get_mut(msg_idx))
                .and_then(|v| v.get_mut("content"))
                .and_then(|v| v.get_mut(block_idx))
                .and_then(|v| v.get_mut("content"))
                .and_then(|v| v.get_mut(nested_idx))
            {
                *block = json!({"type": "text", "text": note});
                return true;
            }
            false
        }
        ImageSlotKind::GeminiPart {
            content_idx,
            part_idx,
        } => {
            if let Some(part) = body
                .get_mut("contents")
                .and_then(|v| v.get_mut(content_idx))
                .and_then(|v| v.get_mut("parts"))
                .and_then(|v| v.get_mut(part_idx))
            {
                *part = json!({"text": note});
                return true;
            }
            false
        }
    }
}

/// 在请求已执行完增量上下文和无损图片优化后，若仍超过当前供应商已确认限制的安全目标：
/// - 若用户未授权超限有损压缩或摘要替代：绝不静默修改任何图片，返回 `needs_user_authorization = true`；
/// - 若用户已授权超限分级压缩：按档位由旧到新压缩较早历史图片（始终保留当前轮全部原图），达标即停；
/// - 若仍超限且用户已授权已有摘要替代：仅对存在上下文可靠描述的较早历史图片替换为引用摘要（保留最新历史图与当前轮原图）。
pub fn apply_oversize_protection(
    body: &mut Value,
    images: &ImageOptCache,
    image_scope: &str,
    cache_reusable: bool,
    limit: &LearnedPayloadLimit,
    policy: &EffectiveTrafficPolicy,
) -> OversizeProtectionResult {
    let target_bytes = limit.safe_target_bytes();
    let before_bytes = json_byte_len(body);
    let slots = collect_image_slots(body);
    let preserved_current_turn_images = slots.iter().filter(|s| s.is_current_turn).count();

    let mut res = OversizeProtectionResult {
        triggered: before_bytes > target_bytes,
        before_bytes,
        after_bytes: before_bytes,
        target_bytes,
        tiered_compressed_images: 0,
        summary_replaced_images: 0,
        preserved_current_turn_images,
        fits_target: before_bytes <= target_bytes,
        needs_user_authorization: false,
    };

    if !res.triggered {
        return res;
    }

    // 所有可处理的较早历史图片索引（按时间由旧到新排序；严格排除当前轮全部图片！）
    let historical_indices: Vec<usize> = slots
        .iter()
        .enumerate()
        .filter(|(_, s)| !s.is_current_turn)
        .map(|(idx, _)| idx)
        .collect();

    if historical_indices.is_empty() {
        // 全是当前轮原图或纯文字/代码/工具结果，不擅自破坏任何当前轮内容
        res.needs_user_authorization =
            !policy.allow_oversize_lossy_compression && !policy.allow_oversize_summary_replacement;
        return res;
    }

    if !policy.allow_oversize_lossy_compression && !policy.allow_oversize_summary_replacement {
        res.needs_user_authorization = true;
        return res;
    }

    let mut current_bytes = before_bytes;
    let hist_len = historical_indices.len();
    let older_end = hist_len.saturating_sub(PROTECTED_RECENT_HISTORY_IMAGES);

    // 阶段 1：用户显式授权的较早历史图片分级压缩（先较早图片、后较新历史图片；绝不动当前轮原图！）
    // 每个历史图槽位始终从原始未有损编码的源图直出目标档位，杜绝多代 JPEG 叠压失真并保证多轮缓存稳定命中。
    if policy.allow_oversize_lossy_compression && current_bytes > target_bytes {
        // 档位：(tier_id, max_edge, jpeg_quality, include_recent_history)
        let tiers: &[(&str, u32, u8, bool)] = &[
            ("t1_old", 1568, 84, false),
            ("t2_old", 1280, 76, false),
            ("t3_old", 1024, 66, false),
            ("t4_old", 768, 58, false),
            ("t5_recent_hist", 1568, 84, true),
            ("t6_recent_hist", 1280, 76, true),
        ];

        // 仅在需要时缓存各历史槽位的原始源图、SHA-256 指纹与当前已写入长度（多档位共享一次哈希）
        let mut orig_sources: Vec<Option<(String, String, String)>> = vec![None; slots.len()];
        let mut cur_b64_lens: Vec<usize> = slots.iter().map(|s| s.b64_len).collect();
        let mut compressed_slot_flags = vec![false; slots.len()];

        for &(tier_id, max_edge, quality, include_recent) in tiers {
            if current_bytes <= target_bytes {
                break;
            }
            let candidates: &[usize] = if include_recent {
                &historical_indices[older_end..]
            } else if older_end > 0 {
                &historical_indices[..older_end]
            } else {
                &historical_indices[..]
            };

            for &slot_idx in candidates {
                if current_bytes <= target_bytes {
                    break;
                }
                let slot = &slots[slot_idx];
                if orig_sources[slot_idx].is_none() {
                    orig_sources[slot_idx] = read_slot_b64(body, slot.kind).map(|(m, b)| {
                        let sha = short_sha256_hex(b.as_bytes(), 64);
                        (m, b, sha)
                    });
                }
                let Some((ref orig_mime, ref orig_b64, ref orig_sha)) = orig_sources[slot_idx]
                else {
                    continue;
                };
                if let Some((new_mime, new_b64, _saved_vs_orig)) =
                    images.optimize_image_for_oversize_tier(
                        orig_mime,
                        orig_b64,
                        Some(orig_sha.as_str()),
                        image_scope,
                        cache_reusable,
                        tier_id,
                        max_edge,
                        quality,
                    )
                {
                    if new_b64.len() < cur_b64_lens[slot_idx] {
                        let delta = (cur_b64_lens[slot_idx] - new_b64.len()) as u64;
                        if write_slot_b64(body, slot.kind, &new_mime, &new_b64) {
                            cur_b64_lens[slot_idx] = new_b64.len();
                            current_bytes = current_bytes.saturating_sub(delta);
                            if !compressed_slot_flags[slot_idx] {
                                compressed_slot_flags[slot_idx] = true;
                                res.tiered_compressed_images += 1;
                            }
                        }
                    }
                }
            }
        }
        // 以实际序列化长度为最终准星，杜绝估算漂移
        current_bytes = json_byte_len(body);
    }

    // 阶段 2：若分级压缩后仍超限，且用户显式授权「已有可靠文字摘要替代」
    // 严格要求内容哈希或唯一结构化 ID 强关联，禁止凭相邻位置/文本长度猜摘要，禁止同段摘要复用至不同图片。
    if policy.allow_oversize_summary_replacement && current_bytes > target_bytes {
        let structured_summaries = collect_structured_summaries(body);
        if !structured_summaries.is_empty() {
            let mut label_counts: HashMap<String, usize> = HashMap::new();
            for s in &slots {
                if let Some(ref lbl) = s.explicit_label {
                    *label_counts.entry(lbl.clone()).or_insert(0) += 1;
                }
            }
            let mut used_summary_fps: HashSet<String> = HashSet::new();
            let max_replaceable_end =
                hist_len.saturating_sub(MIN_RETAINED_HISTORY_IMAGES_ON_SUMMARY);
            for (hist_pos, &slot_idx) in historical_indices[..max_replaceable_end].iter().enumerate() {
                if current_bytes <= target_bytes {
                    break;
                }
                let slot = &slots[slot_idx];
                let Some((reliable_summary, fp)) = find_existing_reliable_summary_for_slot(
                    &structured_summaries,
                    &label_counts,
                    slot,
                    &used_summary_fps,
                ) else {
                    // 无强关联可靠摘要时坚决保留原图，绝不伪造空占位符或误用无关回复！
                    continue;
                };
                let approx_kib = ((slot.b64_len * 3) / 4 / 1024).max(1);
                let replacement = format!(
                    "[历史图片 #{}（原约 {} KiB，sha256={}，按用户超限授权复用已有可靠摘要）] {}",
                    hist_pos + 1,
                    approx_kib,
                    &slot.orig_raw_sha256[..12.min(slot.orig_raw_sha256.len())],
                    reliable_summary
                );
                let before_block_len = read_slot_b64(body, slot.kind)
                    .map(|(_, b)| b.len() as u64)
                    .unwrap_or(0);
                if before_block_len <= replacement.len() as u64 {
                    continue;
                }
                if replace_slot_with_summary_text(body, slot.kind, replacement) {
                    used_summary_fps.insert(fp);
                    res.summary_replaced_images += 1;
                    current_bytes = json_byte_len(body);
                }
            }
        }
    }

    res.after_bytes = current_bytes;
    res.fits_target = current_bytes <= target_bytes;
    if !res.fits_target
        && (!policy.allow_oversize_lossy_compression || !policy.allow_oversize_summary_replacement)
    {
        res.needs_user_authorization = true;
    }
    res
}

fn fmt_mb_mib(bytes: u64) -> String {
    let mb = bytes as f64 / 1_000_000.0;
    let mib = bytes as f64 / 1_048_576.0;
    format!("{mb:.2} MB ({mib:.2} MiB)")
}

/// 构造清晰、脱敏、可操作的中文 HTTP 413 提示（兼容 OpenAI Responses / Chat JSON 错误格式）。
pub fn build_local_413_error_message(
    provider_name: &str,
    limit: &LearnedPayloadLimit,
    raw_bytes: u64,
    post_opt_bytes: u64,
    wire_bytes: u64,
    policy: &EffectiveTrafficPolicy,
    blocked_repeat: bool,
) -> String {
    let limit_mb = limit.limit_bytes as f64 / 1_000_000.0;
    let target_mb = limit.safe_target_bytes() as f64 / 1_000_000.0;
    let stage_desc = limit.enforcement_stage.label_zh();
    let repeat_note = if blocked_repeat {
        "已命中 Zrouter 本地超限防重复保护，未向该线路重复上传。"
    } else {
        "为防止反复上传浪费流量，Zrouter 已在本地拦截该超限请求。"
    };
    let auth_hint = if !policy.allow_oversize_lossy_compression {
        "当前未开启超限有损授权，Zrouter 未静默降低图片画质或删图。建议在「流量监控与优化 → 展开参数」中开启「超限时允许对较早历史图片分级压缩」（优先保留当前轮原图与最新图片），或切换更高请求体上限的线路 / 新开会话继续。"
    } else if !policy.allow_oversize_summary_replacement {
        "已对较早历史图片完成分级压缩（保留当前轮原图与全部文字/代码/工具结果），但仍超出上限。可选择开启「超限时允许将较早历史图片替换为上下文已有文字摘要」，或切换更大上限的线路 / 新开会话继续。"
    } else {
        "在保证上下文完整与当前轮原图不丢失的前提下，请求体仍超出该线路上限。建议切换支持更大请求体的线路，或整理后开启新会话继续。"
    };
    format!(
        "当前线路「{}」单次请求体上限约 {:.1} MB（{}，安全目标 {:.2} MB）。本次请求原始 {}，优化后 {}，压缩传输体 {}，仍超出上限。{} {}",
        provider_name,
        limit_mb,
        stage_desc,
        target_mb,
        fmt_mb_mib(raw_bytes),
        fmt_mb_mib(post_opt_bytes),
        fmt_mb_mib(wire_bytes),
        repeat_note,
        auth_hint
    )
}

pub fn build_local_413_error_json_string(message: &str) -> String {
    json!({
        "error": {
            "type": "invalid_request_error",
            "code": "request_body_too_large",
            "message": message
        }
    })
    .to_string()
}

pub fn build_ws_413_error_event(message: &str) -> Value {
    json!({
        "type": "error",
        "status": 413,
        "error": {
            "type": "invalid_request_error",
            "code": "request_body_too_large",
            "message": message
        }
    })
}

pub fn build_foreign_prev_response_error_json(prev_id: &str) -> String {
    json!({
        "error": {
            "type": "invalid_request_error",
            "code": "previous_response_not_found",
            "message": format!(
                "Zrouter 检测到 previous_response_id ({}) 来自已切换的旧线路，为保障会话隔离未跨供应商复用；客户端将自动以完整上下文在新线路续接。",
                mask_identifier(prev_id)
            )
        }
    })
    .to_string()
}

pub fn build_ws_foreign_prev_response_error_event(prev_id: &str) -> Value {
    json!({
        "type": "error",
        "status": 400,
        "error": {
            "type": "invalid_request_error",
            "code": "previous_response_not_found",
            "message": format!(
                "Zrouter 检测到 previous_response_id ({}) 来自已切换的旧线路，未跨供应商复用；请以完整上下文在新线路续接。",
                mask_identifier(prev_id)
            )
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_mb_vs_mib_and_computes_safe_margin_accurately() {
        // 严格区分十进制 MB 与二进制 MiB
        assert_eq!(
            parse_payload_limit_from_413("Request body too large, limit is 64MB"),
            Some(64_000_000)
        );
        assert_eq!(
            parse_payload_limit_from_413("Request body too large, limit is 64 MiB"),
            Some(67_108_864)
        );
        assert_eq!(
            parse_payload_limit_from_413("body size 74.6MB exceeds limit 64MB"),
            Some(64_000_000)
        );
        assert_eq!(
            parse_payload_limit_from_413("entity too large: max 10485760 bytes"),
            Some(10_485_760)
        );

        let limit = LearnedPayloadLimit {
            auth_endpoint_scope: "gpt1|https://gw.test|/v1|abc".into(),
            limit_bytes: 64_000_000,
            enforcement_stage: LimitCheckStage::Decompressed,
            is_inferred: false,
            reason: String::new(),
            updated_at: chrono::Utc::now().timestamp(),
        };
        // 64 MB 安全目标应落在 55–58 MB 区间（56.96 MB = 56,960,000 B）
        let target = limit.safe_target_bytes();
        assert!(
            (55_000_000..=58_000_000).contains(&target),
            "target={target} must sit in 55-58 MB"
        );
        // 压缩后 52.33 MiB (< 64 MB)，解压后 71.16 MiB (> 64 MB) -> Decompressed 判定超限！
        assert!(limit.exceeds_hard_limit(74_616_668, 54_871_982));
        assert!(limit.exceeds_target(58_000_000, 40_000_000));
        assert!(!limit.exceeds_target(54_000_000, 38_000_000));
    }

    #[test]
    fn distinguishes_payload_413_from_model_token_context_limit() {
        assert!(is_payload_too_large_error_text(
            "Request body too large, limit is 64MB"
        ));
        assert!(!is_payload_too_large_error_text(
            "This model's maximum context length is 128000 tokens (context_length_exceeded)"
        ));
    }
}
