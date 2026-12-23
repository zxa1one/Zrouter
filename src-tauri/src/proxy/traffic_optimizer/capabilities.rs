use crate::database::Database;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

/// 偶发 5xx/断连触发的有限冷却（秒）：阶梯退避 10m -> 30m -> 60m，绝不永久判定不支持。
pub const TRANSIENT_COOLDOWN_STEPS_SECS: &[i64] = &[10 * 60, 30 * 60, 60 * 60];
/// 单飞并发探测保护超时（秒）：防止异常未释放锁。
const PROBE_LEASE_TIMEOUT_SECS: i64 = 90;

/// 独立管理的四项上游传输/上下文能力。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CapabilityKind {
    IncrementalContext,
    FilesApi,
    Gzip,
    Zstd,
}

impl CapabilityKind {
    #[allow(dead_code)]
    pub const ALL: [Self; 4] = [Self::IncrementalContext, Self::FilesApi, Self::Gzip, Self::Zstd];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::IncrementalContext => "incremental_context",
            Self::FilesApi => "files_api",
            Self::Gzip => "gzip",
            Self::Zstd => "zstd",
        }
    }

    pub fn from_str(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "incremental_context" | "incremental" => Some(Self::IncrementalContext),
            "files_api" | "files" => Some(Self::FilesApi),
            "gzip" => Some(Self::Gzip),
            "zstd" => Some(Self::Zstd),
            _ => None,
        }
    }
}

/// 用户显式手动覆盖策略（优先级高于一切自动判断与冷却）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ManualDecision {
    Allow,
    Deny,
}

impl ManualDecision {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Deny => "deny",
        }
    }

    pub fn from_str(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "allow" => Some(Self::Allow),
            "deny" => Some(Self::Deny),
            _ => None,
        }
    }
}

/// 自动探测状态（与用户手动覆盖彻底分离存储）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AutoState {
    Unknown,
    Supported,
    Unsupported,
    Cooldown,
}

impl AutoState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Supported => "supported",
            Self::Unsupported => "unsupported",
            Self::Cooldown => "cooldown",
        }
    }

    pub fn from_str(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "supported" => Self::Supported,
            "unsupported" => Self::Unsupported,
            "cooldown" => Self::Cooldown,
            _ => Self::Unknown,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManualOverrideRecord {
    pub scope_key: String,
    pub capability: CapabilityKind,
    pub decision: ManualDecision,
    pub reason: String,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AutoCapabilityRecord {
    pub scope_key: String,
    pub capability: CapabilityKind,
    pub state: AutoState,
    pub reason: String,
    pub status_code: Option<u16>,
    pub cooldown_until: Option<i64>,
    pub consecutive_transient_failures: u32,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CapabilityStatusView {
    pub scope_key: String,
    pub capability: CapabilityKind,
    pub effective_allowed: bool,
    pub manual_override: Option<ManualOverrideRecord>,
    pub auto_state: Option<AutoCapabilityRecord>,
    pub cooldown_remaining_secs: u64,
}

/// 精确的能力隔离作用域：
/// 按供应商、服务地址（origin）、基础路径（base_path）、账号凭据哈希前缀、协议与模型严格隔离。
/// 禁止对任何个人中转站域名做硬编码特判。
#[derive(Debug, Clone)]
pub struct CapabilityScope {
    pub provider_id: String,
    pub origin: String,
    pub base_path: String,
    pub auth_hash: String,
    pub protocol: String,
    pub model: String,
}

impl CapabilityScope {
    pub fn build(
        provider_id: &str,
        endpoint_url: &str,
        auth_material: &str,
        protocol: &str,
        model: &str,
    ) -> Self {
        let auth_hash = short_sha256(auth_material.as_bytes(), 16);
        let (origin, base_path) = parse_origin_and_base_path(endpoint_url);
        Self {
            provider_id: provider_id.trim().to_owned(),
            origin,
            base_path,
            auth_hash,
            protocol: protocol.trim().to_ascii_lowercase(),
            model: model.trim().to_owned(),
        }
    }

    /// 账号 + 端点作用域（用于图片/文件 ID 与远端文件上传授权隔离）
    pub fn auth_endpoint_scope(&self) -> String {
        format!(
            "{}|{}|{}|{}",
            self.provider_id, self.origin, self.base_path, self.auth_hash
        )
    }

    /// 传输编码能力作用域（按供应商 + 服务地址 + 基础路径 + 账号 + 协议隔离）
    pub fn transport_scope_key(&self) -> String {
        format!(
            "p={}|o={}|bp={}|a={}|proto={}",
            self.provider_id, self.origin, self.base_path, self.auth_hash, self.protocol
        )
    }

    /// 上下文/文件能力作用域（再细分到模型维度，避免同一中转站不同模型后端能力串用）
    pub fn model_scope_key(&self) -> String {
        format!("{}|m={}", self.transport_scope_key(), self.model)
    }

    pub fn scope_key_for(&self, cap: CapabilityKind) -> String {
        match cap {
            CapabilityKind::Gzip | CapabilityKind::Zstd => self.transport_scope_key(),
            CapabilityKind::IncrementalContext | CapabilityKind::FilesApi => self.model_scope_key(),
        }
    }

    /// 检查用户级手动覆盖时同时支持精确作用域与传输级作用域（如用户在 UI 对整个端点禁用增量）
    pub fn manual_lookup_keys(&self, cap: CapabilityKind) -> Vec<String> {
        let exact = self.scope_key_for(cap);
        let transport = self.transport_scope_key();
        if exact == transport {
            vec![exact]
        } else {
            vec![exact, transport]
        }
    }
}

/// 判断结果：是否可以使用某能力，以及是否需要获取单飞探测权。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapabilityGate {
    /// 明确允许（已确认支持或用户手动允许）
    Allowed,
    /// 未知或冷却刚过期，需要探测；持有 `ProbeLease` 后可进行一次探测
    NeedsProbe,
    /// 当前被禁止（手动禁用 / 已确认不支持 / 冷却中 / 已有并发请求正在探测）
    Blocked(&'static str),
}

/// 单飞并发探测租约：Drop 时自动释放，防止任何并发请求重复探测同一未知能力。
pub struct ProbeLease {
    registry: Arc<CapabilityRegistry>,
    key: (String, CapabilityKind),
}

impl Drop for ProbeLease {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.registry.in_flight.lock() {
            guard.remove(&self.key);
        }
    }
}

#[derive(Default)]
pub struct CapabilityRegistry {
    /// 内存热镜像（与 SQLite 同步；无 DB 时在纯单元测试中独立工作）
    manual: Mutex<HashMap<(String, CapabilityKind), ManualOverrideRecord>>,
    auto: Mutex<HashMap<(String, CapabilityKind), AutoCapabilityRecord>>,
    /// 单飞并发探测锁：`(scope_key, capability) -> acquire_unix_ts`
    in_flight: Mutex<HashMap<(String, CapabilityKind), i64>>,
}

impl CapabilityRegistry {
    /// 幂等创建两张能力表（兼容旧版本 SQLite，不改动现有表结构）。
    pub fn ensure_schema(db: &Database) -> Result<(), String> {
        let conn = crate::database::lock_conn!(db.conn);
        conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS zrouter_provider_capability_overrides (
                scope_key TEXT NOT NULL,
                capability TEXT NOT NULL,
                decision TEXT NOT NULL,
                reason TEXT NOT NULL DEFAULT '',
                updated_at INTEGER NOT NULL,
                PRIMARY KEY (scope_key, capability)
            );
            CREATE TABLE IF NOT EXISTS zrouter_provider_capability_auto (
                scope_key TEXT NOT NULL,
                capability TEXT NOT NULL,
                state TEXT NOT NULL,
                reason TEXT NOT NULL DEFAULT '',
                status_code INTEGER,
                cooldown_until INTEGER,
                consecutive_transient_failures INTEGER NOT NULL DEFAULT 0,
                updated_at INTEGER NOT NULL,
                PRIMARY KEY (scope_key, capability)
            );
            ",
        )
        .map_err(|e| format!("初始化供应商能力表失败: {e}"))
    }

    /// 启动或测试重启时从 SQLite 载入全部手动覆盖与自动探测结论。
    pub fn load_from_db(&self, db: &Database) -> Result<(), String> {
        Self::ensure_schema(db)?;
        let conn = crate::database::lock_conn!(db.conn);

        let mut loaded_manual = HashMap::new();
        {
            let mut stmt = conn
                .prepare(
                    "SELECT scope_key, capability, decision, reason, updated_at
                     FROM zrouter_provider_capability_overrides",
                )
                .map_err(|e| e.to_string())?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, i64>(4)?,
                    ))
                })
                .map_err(|e| e.to_string())?;
            for row in rows.flatten() {
                if let (Some(cap), Some(decision)) =
                    (CapabilityKind::from_str(&row.1), ManualDecision::from_str(&row.2))
                {
                    loaded_manual.insert(
                        (row.0.clone(), cap),
                        ManualOverrideRecord {
                            scope_key: row.0,
                            capability: cap,
                            decision,
                            reason: row.3,
                            updated_at: row.4,
                        },
                    );
                }
            }
        }

        let mut loaded_auto = HashMap::new();
        {
            let mut stmt = conn
                .prepare(
                    "SELECT scope_key, capability, state, reason, status_code, cooldown_until,
                            consecutive_transient_failures, updated_at
                     FROM zrouter_provider_capability_auto",
                )
                .map_err(|e| e.to_string())?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, Option<i64>>(4)?,
                        row.get::<_, Option<i64>>(5)?,
                        row.get::<_, i64>(6)?,
                        row.get::<_, i64>(7)?,
                    ))
                })
                .map_err(|e| e.to_string())?;
            for row in rows.flatten() {
                if let Some(cap) = CapabilityKind::from_str(&row.1) {
                    loaded_auto.insert(
                        (row.0.clone(), cap),
                        AutoCapabilityRecord {
                            scope_key: row.0,
                            capability: cap,
                            state: AutoState::from_str(&row.2),
                            reason: row.3,
                            status_code: row.4.and_then(|v| u16::try_from(v).ok()),
                            cooldown_until: row.5,
                            consecutive_transient_failures: row.6.max(0) as u32,
                            updated_at: row.7,
                        },
                    );
                }
            }
        }

        if let Ok(mut g) = self.manual.lock() {
            *g = loaded_manual;
        }
        if let Ok(mut g) = self.auto.lock() {
            *g = loaded_auto;
        }
        Ok(())
    }

    /// 设置或清除用户手动覆盖（手动策略优先，持久写入 SQLite，绝不被清理图片缓存或模式切换清除）。
    pub fn set_manual_override(
        &self,
        db: Option<&Database>,
        scope_key: &str,
        capability: CapabilityKind,
        decision: Option<ManualDecision>,
        reason: &str,
    ) -> Result<(), String> {
        let now = chrono::Utc::now().timestamp();
        let clean_reason = sanitize_reason(reason);
        if let Some(db) = db {
            Self::ensure_schema(db)?;
            let conn = crate::database::lock_conn!(db.conn);
            match decision {
                Some(dec) => {
                    conn.execute(
                        "INSERT INTO zrouter_provider_capability_overrides
                         (scope_key, capability, decision, reason, updated_at)
                         VALUES (?1, ?2, ?3, ?4, ?5)
                         ON CONFLICT(scope_key, capability) DO UPDATE SET
                           decision = excluded.decision,
                           reason = excluded.reason,
                           updated_at = excluded.updated_at",
                        rusqlite::params![scope_key, capability.as_str(), dec.as_str(), clean_reason, now],
                    )
                    .map_err(|e| e.to_string())?;
                }
                None => {
                    conn.execute(
                        "DELETE FROM zrouter_provider_capability_overrides
                         WHERE scope_key = ?1 AND capability = ?2",
                        rusqlite::params![scope_key, capability.as_str()],
                    )
                    .map_err(|e| e.to_string())?;
                }
            }
        }
        if let Ok(mut g) = self.manual.lock() {
            match decision {
                Some(dec) => {
                    g.insert(
                        (scope_key.to_owned(), capability),
                        ManualOverrideRecord {
                            scope_key: scope_key.to_owned(),
                            capability,
                            decision: dec,
                            reason: clean_reason,
                            updated_at: now,
                        },
                    );
                }
                None => {
                    g.remove(&(scope_key.to_owned(), capability));
                }
            }
        }
        Ok(())
    }

    /// 单项重置自动探测记录（可选同时清除手动覆盖），用于 UI 触发重新检测。
    pub fn reset_capability(
        &self,
        db: Option<&Database>,
        scope_key: &str,
        capability: CapabilityKind,
        clear_manual: bool,
    ) -> Result<(), String> {
        if let Some(db) = db {
            Self::ensure_schema(db)?;
            let conn = crate::database::lock_conn!(db.conn);
            conn.execute(
                "DELETE FROM zrouter_provider_capability_auto
                 WHERE scope_key = ?1 AND capability = ?2",
                rusqlite::params![scope_key, capability.as_str()],
            )
            .map_err(|e| e.to_string())?;
            if clear_manual {
                conn.execute(
                    "DELETE FROM zrouter_provider_capability_overrides
                     WHERE scope_key = ?1 AND capability = ?2",
                    rusqlite::params![scope_key, capability.as_str()],
                )
                .map_err(|e| e.to_string())?;
            }
        }
        if let Ok(mut g) = self.auto.lock() {
            g.remove(&(scope_key.to_owned(), capability));
        }
        if clear_manual {
            if let Ok(mut g) = self.manual.lock() {
                g.remove(&(scope_key.to_owned(), capability));
            }
        }
        if let Ok(mut g) = self.in_flight.lock() {
            g.remove(&(scope_key.to_owned(), capability));
        }
        Ok(())
    }

    /// 记录自动探测已确认支持。
    pub fn mark_auto_supported(
        &self,
        db: Option<&Database>,
        scope_key: &str,
        capability: CapabilityKind,
        reason: &str,
    ) {
        let now = chrono::Utc::now().timestamp();
        let rec = AutoCapabilityRecord {
            scope_key: scope_key.to_owned(),
            capability,
            state: AutoState::Supported,
            reason: sanitize_reason(reason),
            status_code: Some(200),
            cooldown_until: None,
            consecutive_transient_failures: 0,
            updated_at: now,
        };
        self.upsert_auto(db, rec);
    }

    /// 记录自动探测明确不支持（仅用于 400/404/415/422 等确定性协议拒收；配置不变时不反复试探）。
    pub fn mark_auto_unsupported(
        &self,
        db: Option<&Database>,
        scope_key: &str,
        capability: CapabilityKind,
        status_code: Option<u16>,
        reason: &str,
    ) {
        let now = chrono::Utc::now().timestamp();
        let rec = AutoCapabilityRecord {
            scope_key: scope_key.to_owned(),
            capability,
            state: AutoState::Unsupported,
            reason: sanitize_reason(reason),
            status_code,
            cooldown_until: None,
            consecutive_transient_failures: 0,
            updated_at: now,
        };
        self.upsert_auto(db, rec);
    }

    /// 记录偶发 5xx（如 502/503/504）或断连触发的**有限冷却**，绝不永久判定不支持。
    pub fn mark_auto_cooldown(
        &self,
        db: Option<&Database>,
        scope_key: &str,
        capability: CapabilityKind,
        status_code: Option<u16>,
        reason: &str,
        override_cooldown_secs: Option<i64>,
    ) {
        let now = chrono::Utc::now().timestamp();
        let prev_failures = self
            .auto
            .lock()
            .ok()
            .and_then(|g| g.get(&(scope_key.to_owned(), capability)).cloned())
            .map(|r| r.consecutive_transient_failures)
            .unwrap_or(0);
        let next_failures = prev_failures.saturating_add(1);
        let step_idx = ((next_failures as usize).saturating_sub(1))
            .min(TRANSIENT_COOLDOWN_STEPS_SECS.len() - 1);
        let cooldown_secs = override_cooldown_secs
            .unwrap_or(TRANSIENT_COOLDOWN_STEPS_SECS[step_idx])
            .max(1);
        let rec = AutoCapabilityRecord {
            scope_key: scope_key.to_owned(),
            capability,
            state: AutoState::Cooldown,
            reason: sanitize_reason(reason),
            status_code,
            cooldown_until: Some(now.saturating_add(cooldown_secs)),
            consecutive_transient_failures: next_failures,
            updated_at: now,
        };
        self.upsert_auto(db, rec);
    }

    fn upsert_auto(&self, db: Option<&Database>, rec: AutoCapabilityRecord) {
        if let Some(db) = db {
            if Self::ensure_schema(db).is_ok() {
                if let Ok(conn) = db.conn.lock() {
                    let _ = conn.execute(
                        "INSERT INTO zrouter_provider_capability_auto
                         (scope_key, capability, state, reason, status_code, cooldown_until,
                          consecutive_transient_failures, updated_at)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                         ON CONFLICT(scope_key, capability) DO UPDATE SET
                           state = excluded.state,
                           reason = excluded.reason,
                           status_code = excluded.status_code,
                           cooldown_until = excluded.cooldown_until,
                           consecutive_transient_failures = excluded.consecutive_transient_failures,
                           updated_at = excluded.updated_at",
                        rusqlite::params![
                            rec.scope_key,
                            rec.capability.as_str(),
                            rec.state.as_str(),
                            rec.reason,
                            rec.status_code.map(i64::from),
                            rec.cooldown_until,
                            i64::from(rec.consecutive_transient_failures),
                            rec.updated_at,
                        ],
                    );
                }
            }
        }
        if let Ok(mut g) = self.auto.lock() {
            g.insert((rec.scope_key.clone(), rec.capability), rec);
        }
    }

    /// 只读判定，图片处理阶段不能抢占文件上传探测租约。
    pub(crate) fn known_gate(
        &self,
        scope: &CapabilityScope,
        capability: CapabilityKind,
    ) -> Option<CapabilityGate> {
        // 1. 用户手动策略永远最高优先级（支持精确作用域和端点级作用域）
        if let Ok(manual_guard) = self.manual.lock() {
            for k in scope.manual_lookup_keys(capability) {
                if let Some(ov) = manual_guard.get(&(k, capability)) {
                    return match ov.decision {
                        ManualDecision::Deny => Some(CapabilityGate::Blocked("manual_deny")),
                        ManualDecision::Allow => Some(CapabilityGate::Allowed),
                    };
                }
            }
        }

        // 2. 自动状态检查
        let auto_rec = self
            .auto
            .lock()
            .ok()
            .and_then(|g| g.get(&(scope.scope_key_for(capability), capability)).cloned());

        match auto_rec {
            Some(rec) if rec.state == AutoState::Supported => {
                return Some(CapabilityGate::Allowed);
            }
            Some(rec) if rec.state == AutoState::Unsupported => {
                return Some(CapabilityGate::Blocked("auto_unsupported"));
            }
            Some(rec) if rec.state == AutoState::Cooldown => {
                if rec.cooldown_until
                    .is_some_and(|until| chrono::Utc::now().timestamp() < until)
                {
                    return Some(CapabilityGate::Blocked("auto_cooldown"));
                }
                // 冷却期已过，允许单飞重新探测
            }
            _ => {}
        }
        None
    }

    /// 评估当前作用域下某能力是否可用，并在需要探测时进行单飞并发合并。
    pub fn evaluate_and_acquire_probe(
        self: &Arc<Self>,
        scope: &CapabilityScope,
        capability: CapabilityKind,
    ) -> (CapabilityGate, Option<ProbeLease>) {
        if let Some(gate) = self.known_gate(scope, capability) {
            return (gate, None);
        }

        let now = chrono::Utc::now().timestamp();
        let exact_key = scope.scope_key_for(capability);
        // 3. 未知或冷却到期：单飞并发探测合并（同一时间仅放行 1 个并发请求做探测）
        if let Ok(mut flight) = self.in_flight.lock() {
            let key = (exact_key, capability);
            if let Some(&acquired_at) = flight.get(&key) {
                if now.saturating_sub(acquired_at) < PROBE_LEASE_TIMEOUT_SECS {
                    return (CapabilityGate::Blocked("probe_in_flight"), None);
                }
            }
            flight.insert(key.clone(), now);
            return (
                CapabilityGate::NeedsProbe,
                Some(ProbeLease {
                    registry: self.clone(),
                    key,
                }),
            );
        }

        (CapabilityGate::Blocked("lock_error"), None)
    }

    /// 供 `choose_wire_encoding` 使用的只读检查：返回当前作用域被禁用/不支持/冷却的编码集合。
    pub fn blocked_encodings(&self, scope: &CapabilityScope) -> HashSet<String> {
        let now = chrono::Utc::now().timestamp();
        let mut blocked = HashSet::new();
        for (cap, name) in [(CapabilityKind::Gzip, "gzip"), (CapabilityKind::Zstd, "zstd")] {
            let exact_key = scope.scope_key_for(cap);
            if let Ok(manual_guard) = self.manual.lock() {
                let mut decided = false;
                for k in scope.manual_lookup_keys(cap) {
                    if let Some(ov) = manual_guard.get(&(k, cap)) {
                        if ov.decision == ManualDecision::Deny {
                            blocked.insert(name.to_owned());
                        }
                        decided = true;
                        break;
                    }
                }
                if decided {
                    continue;
                }
            }
            if let Ok(auto_guard) = self.auto.lock() {
                if let Some(rec) = auto_guard.get(&(exact_key, cap)) {
                    match rec.state {
                        AutoState::Unsupported => {
                            blocked.insert(name.to_owned());
                        }
                        AutoState::Cooldown if rec.cooldown_until.is_some_and(|u| now < u) => {
                            blocked.insert(name.to_owned());
                        }
                        _ => {}
                    }
                }
            }
        }
        blocked
    }

    /// 列出全部已记录的作用域与四项能力视图，供 UI 查看原因、单项重置与重新检测。
    pub fn list_status_views(&self) -> Vec<CapabilityStatusView> {
        let now = chrono::Utc::now().timestamp();
        let manual_snap = self.manual.lock().map(|g| g.clone()).unwrap_or_default();
        let auto_snap = self.auto.lock().map(|g| g.clone()).unwrap_or_default();

        let mut keys: HashSet<(String, CapabilityKind)> = HashSet::new();
        keys.extend(manual_snap.keys().cloned());
        keys.extend(auto_snap.keys().cloned());

        let mut list: Vec<CapabilityStatusView> = keys
            .into_iter()
            .map(|(scope_key, capability)| {
                let manual_override = manual_snap.get(&(scope_key.clone(), capability)).cloned();
                let auto_state = auto_snap.get(&(scope_key.clone(), capability)).cloned();
                let cooldown_remaining_secs = auto_state
                    .as_ref()
                    .filter(|a| a.state == AutoState::Cooldown)
                    .and_then(|a| a.cooldown_until)
                    .map(|u| (u - now).max(0) as u64)
                    .unwrap_or(0);
                let effective_allowed = if let Some(ref ov) = manual_override {
                    ov.decision == ManualDecision::Allow
                } else {
                    match auto_state.as_ref().map(|a| a.state) {
                        Some(AutoState::Unsupported) => false,
                        Some(AutoState::Cooldown) => cooldown_remaining_secs == 0,
                        _ => true,
                    }
                };
                CapabilityStatusView {
                    scope_key,
                    capability,
                    effective_allowed,
                    manual_override,
                    auto_state,
                    cooldown_remaining_secs,
                }
            })
            .collect();
        list.sort_by(|a, b| {
            a.scope_key
                .cmp(&b.scope_key)
                .then_with(|| a.capability.as_str().cmp(b.capability.as_str()))
        });
        list
    }

    /// 仅重置所有自动探测记录与冷却状态，严格保留全部用户手动允许/禁用策略（绝不误清手动禁用项）。
    pub fn reset_all_auto(&self, db: Option<&Database>) -> Result<usize, String> {
        let mut cleared = 0usize;
        if let Some(db) = db {
            Self::ensure_schema(db)?;
            let conn = crate::database::lock_conn!(db.conn);
            cleared = conn
                .execute("DELETE FROM zrouter_provider_capability_auto", [])
                .map_err(|e| format!("重置自动兼容性记录失败: {e}"))?;
        }
        if let Ok(mut g) = self.auto.lock() {
            cleared = cleared.max(g.len());
            g.clear();
        }
        if let Ok(mut flight) = self.in_flight.lock() {
            flight.clear();
        }
        Ok(cleared)
    }
}

pub fn parse_origin_and_base_path(endpoint_url: &str) -> (String, String) {
    let Ok(url) = url::Url::parse(endpoint_url) else {
        return ("unknown".to_owned(), "/".to_owned());
    };
    let origin = format!(
        "{}://{}{}",
        url.scheme(),
        url.host_str().unwrap_or(""),
        url.port().map(|p| format!(":{p}")).unwrap_or_default()
    );
    let raw_path = url.path().trim_end_matches('/');
    // 剥离已知动作端点后缀，保留网关基础路径（例如 /v1、/proxy/codex/v1）
    let base_path = [
        "/responses/compact",
        "/responses",
        "/chat/completions",
        "/messages",
        "/files",
    ]
    .iter()
    .find_map(|suffix| raw_path.strip_suffix(suffix))
    .unwrap_or(raw_path);
    let normalized = if base_path.is_empty() {
        "/".to_owned()
    } else {
        base_path.to_owned()
    };
    (origin, normalized)
}

pub fn short_sha256(bytes: &[u8], hex_len: usize) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out[..hex_len.min(out.len())].to_owned()
}

/// 原因文案脱敏并截断，严禁落入凭据、Cookie、OAuth、提示词片段、完整 response/file ID、本地路径或大段 HTML。
pub fn sanitize_reason(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    super::privacy::sanitize_text_strict(trimmed, 160)
}

/// 掩码敏感标识符（如 response_id / file_id），仅用于运行日志排查，不输出完整 ID。
pub fn mask_identifier(id: &str) -> String {
    let t = id.trim();
    if t.len() <= 8 {
        return "***".to_owned();
    }
    format!("{}***{}", &t[..4], &t[t.len() - 4..])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inspecting_file_support_never_consumes_a_probe_or_overrides_manual_choice() {
        let registry = Arc::new(CapabilityRegistry::default());
        let scope = CapabilityScope::build(
            "p1", "https://example.test/v1/responses", "a", "openai_responses", "test",
        );
        let cap = CapabilityKind::FilesApi;
        assert!(registry.known_gate(&scope, cap).is_none());
        let (gate, lease) = registry.evaluate_and_acquire_probe(&scope, cap);
        assert!(matches!(gate, CapabilityGate::NeedsProbe));
        assert!(lease.is_some());
        drop(lease);
        let key = scope.scope_key_for(cap);
        registry.mark_auto_unsupported(None, &key, cap, Some(404), "missing");
        assert!(matches!(
            registry.known_gate(&scope, cap),
            Some(CapabilityGate::Blocked("auto_unsupported"))
        ));
        registry.set_manual_override(None, &key, cap, Some(ManualDecision::Allow), "ok").unwrap();
        assert!(matches!(registry.known_gate(&scope, cap), Some(CapabilityGate::Allowed)));
    }

    #[test]
    fn manual_override_wins_and_persists_across_restart() {
        let db = Database::memory().expect("memory db");
        let reg1 = Arc::new(CapabilityRegistry::default());
        reg1.load_from_db(&db).unwrap();

        let scope = CapabilityScope::build(
            "p1",
            "https://gateway.example.test/api/v1/responses",
            "account-a-key",
            "openai_responses",
            "gpt-5",
        );
        let inc_key = scope.scope_key_for(CapabilityKind::IncrementalContext);
        let gzip_key = scope.scope_key_for(CapabilityKind::Gzip);

        // 手动关闭增量、保留 gzip
        reg1.set_manual_override(
            Some(&db),
            &inc_key,
            CapabilityKind::IncrementalContext,
            Some(ManualDecision::Deny),
            "用户手动关闭增量",
        )
        .unwrap();
        reg1.mark_auto_supported(Some(&db), &gzip_key, CapabilityKind::Gzip, "200 OK");

        // 模拟重启：全新注册表从 SQLite 加载
        let reg2 = Arc::new(CapabilityRegistry::default());
        reg2.load_from_db(&db).unwrap();

        let (inc_gate, _) = reg2.evaluate_and_acquire_probe(&scope, CapabilityKind::IncrementalContext);
        let (gzip_gate, _) = reg2.evaluate_and_acquire_probe(&scope, CapabilityKind::Gzip);
        assert_eq!(inc_gate, CapabilityGate::Blocked("manual_deny"));
        assert_eq!(gzip_gate, CapabilityGate::Allowed);

        // 换账号后不能沿用原账号的结论
        let scope_other_account = CapabilityScope::build(
            "p1",
            "https://gateway.example.test/api/v1/responses",
            "account-b-key",
            "openai_responses",
            "gpt-5",
        );
        let (other_gate, lease) =
            reg2.evaluate_and_acquire_probe(&scope_other_account, CapabilityKind::IncrementalContext);
        assert_eq!(other_gate, CapabilityGate::NeedsProbe);
        assert!(lease.is_some());

        // 换基础路径后不能沿用原路径的结论
        let scope_other_path = CapabilityScope::build(
            "p1",
            "https://gateway.example.test/v2/responses",
            "account-a-key",
            "openai_responses",
            "gpt-5",
        );
        let (path_gate, lease2) =
            reg2.evaluate_and_acquire_probe(&scope_other_path, CapabilityKind::IncrementalContext);
        assert_eq!(path_gate, CapabilityGate::NeedsProbe);
        assert!(lease2.is_some());
    }

    #[test]
    fn concurrent_probe_coalescing_allows_only_one_probe_at_a_time() {
        let reg = Arc::new(CapabilityRegistry::default());
        let scope = CapabilityScope::build(
            "p1",
            "https://gateway.example.test/v1/responses",
            "acct-1",
            "openai_responses",
            "gpt-5",
        );

        let (g1, lease1) = reg.evaluate_and_acquire_probe(&scope, CapabilityKind::IncrementalContext);
        assert_eq!(g1, CapabilityGate::NeedsProbe);
        assert!(lease1.is_some());

        // 并发第二个请求不得重复探测同一未知能力
        let (g2, lease2) = reg.evaluate_and_acquire_probe(&scope, CapabilityKind::IncrementalContext);
        assert_eq!(g2, CapabilityGate::Blocked("probe_in_flight"));
        assert!(lease2.is_none());

        // 释放首个探测租约后可再次评估
        drop(lease1);
        let (g3, lease3) = reg.evaluate_and_acquire_probe(&scope, CapabilityKind::IncrementalContext);
        assert_eq!(g3, CapabilityGate::NeedsProbe);
        assert!(lease3.is_some());
    }

    #[test]
    fn transient_502_triggers_finite_cooldown_never_permanent_unsupported() {
        let db = Database::memory().expect("memory db");
        let reg = Arc::new(CapabilityRegistry::default());
        let scope = CapabilityScope::build(
            "p1",
            "https://gateway.example.test/v1/responses",
            "acct-1",
            "openai_responses",
            "gpt-5",
        );
        let key = scope.scope_key_for(CapabilityKind::IncrementalContext);
        reg.mark_auto_cooldown(
            Some(&db),
            &key,
            CapabilityKind::IncrementalContext,
            Some(502),
            "HTTP 502 Bad Gateway",
            Some(60),
        );

        let views = reg.list_status_views();
        let view = views.iter().find(|v| v.scope_key == key).unwrap();
        assert_eq!(view.auto_state.as_ref().unwrap().state, AutoState::Cooldown);
        assert!(view.cooldown_remaining_secs > 0);
        assert!(!view.effective_allowed);
    }
}
