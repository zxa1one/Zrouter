mod cache_watch;

use crate::{
    app_config::AppType,
    database::Database,
    proxy::traffic_optimizer::{
        capabilities::{
            sanitize_reason, CapabilityKind, CapabilityRegistry, CapabilityScope,
            CapabilityStatusView, ManualDecision,
        },
        config::{BodyCompressionMode, TrafficMode},
        network_guard::{ErrorSource, FailureStage, UploadCertainty},
        preview_image_optimization,
        privacy::{
            sanitize_alert_entry, sanitize_diagnostic_value, sanitize_session_ranking_entry,
            ReportAnonymizer,
        },
        size_guard::{PayloadLimitStore, ResponseIdProvenance},
        redact_session_id_for_storage, ImageOptimizationPreview, RequestOutcome, TrafficLogRecord,
        TrafficOptimizer, TrafficOptimizerConfig, DATA_SAVER_QUALITY_NOTICE,
        OVERSIZE_OPTIMIZATION_NOTICE, REMOTE_FILES_RETENTION_NOTICE,
    },
    AppState,
};
use chrono::{Local, TimeZone};
use serde::Serialize;
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, LazyLock, Mutex,
    },
    time::{Duration, Instant},
};
use tauri::{AppHandle, State};

const SETTINGS_KEY: &str = "zrouter.traffic_optimizer";
const ALERT_COOLDOWN: Duration = Duration::from_secs(30 * 60);
const CURRENT_TRAFFIC_SCHEMA_VERSION: i64 = 3;
/// 流量日志默认保留天数（30 天）与最大行数（50,000 行），后台定期裁剪，防止 SQLite 无限膨胀。
pub const DEFAULT_LOG_RETENTION_DAYS: i64 = 30;
pub const DEFAULT_LOG_MAX_ROWS: usize = 50_000;

static WRITE_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TrafficAlertNotice {
    pub kind: String,
    pub title: String,
    pub detail: String,
    pub triggered_at: i64,
}

#[derive(Default)]
struct AlertState {
    last_notified: HashMap<String, Instant>,
    recent_alerts: Vec<TrafficAlertNotice>,
}

static ALERTS: LazyLock<Mutex<AlertState>> = LazyLock::new(|| Mutex::new(AlertState::default()));

/// 幂等、事务化的数据库迁移（可重复执行，兼容旧版 SQLite 数据库，绝不为旧行伪造补齐缺失列）。
pub fn ensure_schema(db: &Database) -> Result<(), String> {
    {
        let mut conn = crate::database::lock_conn!(db.conn);
        let tx = conn
            .transaction()
            .map_err(|e| format!("开启流量迁移事务失败: {e}"))?;
        tx.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS zrouter_traffic_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                request_id TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                app_type TEXT NOT NULL,
                provider_id TEXT NOT NULL,
                provider_name TEXT NOT NULL,
                model TEXT NOT NULL,
                session_id TEXT NOT NULL,
                protocol TEXT NOT NULL,
                status_code INTEGER NOT NULL,
                raw_request_bytes INTEGER NOT NULL,
                optimized_request_bytes INTEGER NOT NULL,
                wire_request_bytes INTEGER NOT NULL,
                retry_extra_bytes INTEGER NOT NULL,
                retry_count INTEGER NOT NULL,
                response_bytes INTEGER NOT NULL,
                image_count INTEGER NOT NULL,
                duplicate_image_count INTEGER NOT NULL,
                raw_image_bytes INTEGER NOT NULL,
                duplicate_image_bytes INTEGER NOT NULL,
                optimized_image_bytes INTEGER NOT NULL,
                optimization_mode TEXT NOT NULL,
                incremental_used INTEGER NOT NULL,
                files_api_used INTEGER NOT NULL,
                wire_encoding TEXT NOT NULL,
                cache_hits INTEGER NOT NULL,
                saved_bytes INTEGER NOT NULL,
                latency_ms INTEGER NOT NULL,
                first_token_ms INTEGER
            );
            CREATE INDEX IF NOT EXISTS idx_zrouter_traffic_created
                ON zrouter_traffic_logs(created_at DESC);
            CREATE INDEX IF NOT EXISTS idx_zrouter_traffic_app_created
                ON zrouter_traffic_logs(app_type, created_at DESC);
            CREATE INDEX IF NOT EXISTS idx_zrouter_traffic_session
                ON zrouter_traffic_logs(session_id, created_at DESC);
            CREATE INDEX IF NOT EXISTS idx_zrouter_traffic_provider
                ON zrouter_traffic_logs(provider_id, created_at DESC);
            CREATE INDEX IF NOT EXISTS idx_zrouter_traffic_reqid
                ON zrouter_traffic_logs(request_id);

            CREATE TABLE IF NOT EXISTS zrouter_traffic_attempts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                request_id TEXT NOT NULL,
                attempt_index INTEGER NOT NULL,
                kind TEXT NOT NULL,
                provider_id TEXT NOT NULL,
                status_code INTEGER NOT NULL,
                wire_upload_bytes INTEGER NOT NULL,
                wire_download_bytes INTEGER NOT NULL,
                wire_encoding TEXT NOT NULL,
                is_estimated INTEGER NOT NULL DEFAULT 0,
                error_class TEXT NOT NULL DEFAULT '',
                error_summary TEXT NOT NULL DEFAULT '',
                created_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_zrouter_traffic_attempts_req
                ON zrouter_traffic_attempts(request_id, attempt_index);
            CREATE INDEX IF NOT EXISTS idx_zrouter_traffic_attempts_created
                ON zrouter_traffic_attempts(created_at DESC);
            ",
        )
        .map_err(|e| format!("初始化流量统计表失败: {e}"))?;

        let existing_cols: HashSet<String> = {
            let mut stmt = tx
                .prepare("PRAGMA table_info(zrouter_traffic_logs)")
                .map_err(|e| e.to_string())?;
            let cols = stmt
                .query_map([], |row| row.get::<_, String>(1))
                .map_err(|e| e.to_string())?
                .collect::<Result<HashSet<_>, _>>()
                .map_err(|e| e.to_string())?;
            cols
        };

        // 增量新增 V3.0.0 / V3.0.1 核算列：旧行保持 NULL（绝不伪造补齐或删除），新行写入 schema_version = 3
        let log_migrations: &[(&str, &str)] = &[
            ("files_upload_bytes", "INTEGER"),
            ("total_upload_bytes", "INTEGER"),
            ("failed_upload_bytes", "INTEGER"),
            ("net_saved_bytes", "INTEGER"),
            ("outcome", "TEXT"),
            ("partial_estimated", "INTEGER"),
            ("diagnostics_json", "TEXT"),
            ("schema_version", "INTEGER"),
            // V3.0.1 分阶段上传核算、故障归因与 TTFB/建连耗时列
            ("prepared_upload_bytes", "INTEGER"),
            ("confirmed_upload_bytes", "INTEGER"),
            ("estimated_upload_bytes", "INTEGER"),
            ("upload_certainty", "TEXT"),
            ("failure_stage", "TEXT"),
            ("error_source", "TEXT"),
            ("error_class", "TEXT"),
            ("ttfb_ms", "INTEGER"),
            ("connect_ms", "INTEGER"),
            ("upload_ms", "INTEGER"),
        ];
        for (col, ty) in log_migrations {
            if !existing_cols.contains(*col) {
                tx.execute(
                    &format!("ALTER TABLE zrouter_traffic_logs ADD COLUMN {col} {ty}"),
                    [],
                )
                .map_err(|e| format!("流量表增量迁移列 {col} 失败: {e}"))?;
            }
        }

        let existing_attempt_cols: HashSet<String> = {
            let mut stmt = tx
                .prepare("PRAGMA table_info(zrouter_traffic_attempts)")
                .map_err(|e| e.to_string())?;
            let cols = stmt
                .query_map([], |row| row.get::<_, String>(1))
                .map_err(|e| e.to_string())?
                .collect::<Result<HashSet<_>, _>>()
                .map_err(|e| e.to_string())?;
            cols
        };
        let attempt_migrations: &[(&str, &str)] = &[
            ("prepared_upload_bytes", "INTEGER"),
            ("delivered_upload_bytes", "INTEGER"),
            ("upload_certainty", "TEXT"),
            ("failure_stage", "TEXT"),
            ("error_source", "TEXT"),
            ("connect_ms", "INTEGER"),
            ("upload_ms", "INTEGER"),
            ("ttfb_ms", "INTEGER"),
        ];
        for (col, ty) in attempt_migrations {
            if !existing_attempt_cols.contains(*col) {
                tx.execute(
                    &format!("ALTER TABLE zrouter_traffic_attempts ADD COLUMN {col} {ty}"),
                    [],
                )
                .map_err(|e| format!("流量尝试明细表增量迁移列 {col} 失败: {e}"))?;
            }
        }
        tx.commit().map_err(|e| format!("提交流量迁移事务失败: {e}"))?;
    }
    CapabilityRegistry::ensure_schema(db)?;
    PayloadLimitStore::ensure_schema(db)?;
    ResponseIdProvenance::ensure_schema(db)?;
    Ok(())
}

/// 按保留天数与最大行数事务化清理过期流量日志及孤儿尝试明细（不会触碰用户能力策略与配置）。
pub fn prune_old_logs(
    db: &Database,
    retention_days: i64,
    max_rows: usize,
) -> Result<usize, String> {
    ensure_schema(db)?;
    let cutoff = chrono::Utc::now()
        .timestamp()
        .saturating_sub(retention_days.max(1).saturating_mul(86_400));
    let mut conn = crate::database::lock_conn!(db.conn);
    let tx = conn
        .transaction()
        .map_err(|e| format!("开启流量日志清理事务失败: {e}"))?;
    let mut deleted = tx
        .execute(
            "DELETE FROM zrouter_traffic_logs WHERE created_at < ?1",
            [cutoff],
        )
        .map_err(|e| e.to_string())?;
    let total_rows: i64 = tx
        .query_row("SELECT COUNT(*) FROM zrouter_traffic_logs", [], |r| r.get(0))
        .unwrap_or(0);
    if total_rows > max_rows as i64 {
        let excess = total_rows - max_rows as i64;
        deleted += tx
            .execute(
                "DELETE FROM zrouter_traffic_logs
                 WHERE id IN (
                   SELECT id FROM zrouter_traffic_logs
                   ORDER BY created_at ASC, id ASC LIMIT ?1
                 )",
                [excess],
            )
            .map_err(|e| e.to_string())?;
    }
    tx.execute(
        "DELETE FROM zrouter_traffic_attempts
         WHERE request_id NOT IN (SELECT request_id FROM zrouter_traffic_logs)",
        [],
    )
    .map_err(|e| e.to_string())?;
    tx.commit().map_err(|e| e.to_string())?;
    Ok(deleted)
}

/// 初始化流量日志表、能力表、执行启动期过期清理并加载持久化配置与能力矩阵到全局优化器。
pub(super) fn init(db: &Database) -> Result<(), String> {
    ensure_schema(db)?;
    let _ = prune_old_logs(db, DEFAULT_LOG_RETENTION_DAYS, DEFAULT_LOG_MAX_ROWS);
    let cfg = read_config(db)?;
    let opt = TrafficOptimizer::global();
    opt.set_config(cfg);
    opt.load_capabilities_from_db(db)?;
    Ok(())
}

pub fn read_config(db: &Database) -> Result<TrafficOptimizerConfig, String> {
    db.get_setting(SETTINGS_KEY)
        .map_err(|e| e.to_string())?
        .map(|raw| serde_json::from_str::<TrafficOptimizerConfig>(&raw).map_err(|e| e.to_string()))
        .transpose()
        .map(|opt| opt.unwrap_or_default().sanitized())
}

pub fn save_config(
    db: &Database,
    config: TrafficOptimizerConfig,
) -> Result<TrafficOptimizerConfig, String> {
    let clean = config.sanitized();
    let json = serde_json::to_string(&clean).map_err(|e| e.to_string())?;
    db.set_setting(SETTINGS_KEY, &json)
        .map_err(|e| e.to_string())?;
    TrafficOptimizer::global().set_config(clean.clone());
    Ok(clean)
}

/// 同步事务落库一条逻辑流量记录及其全部关联尝试明细。
pub fn insert_record(db: &Database, r: &TrafficLogRecord) -> Result<(), String> {
    ensure_schema(db)?;
    let mut conn = crate::database::lock_conn!(db.conn);
    let tx = conn
        .transaction()
        .map_err(|e| format!("开启流量落库事务失败: {e}"))?;
    let safe_session_id = redact_session_id_for_storage(&r.session_id);
    tx.execute(
        "INSERT INTO zrouter_traffic_logs (
            request_id, created_at, app_type, provider_id, provider_name, model, session_id,
            protocol, status_code, raw_request_bytes, optimized_request_bytes, wire_request_bytes,
            retry_extra_bytes, retry_count, response_bytes, image_count, duplicate_image_count,
            raw_image_bytes, duplicate_image_bytes, optimized_image_bytes, optimization_mode,
            incremental_used, files_api_used, wire_encoding, cache_hits, saved_bytes,
            latency_ms, first_token_ms,
            files_upload_bytes, total_upload_bytes, failed_upload_bytes, net_saved_bytes,
            outcome, partial_estimated, diagnostics_json, schema_version,
            prepared_upload_bytes, confirmed_upload_bytes, estimated_upload_bytes,
            upload_certainty, failure_stage, error_source, error_class,
            ttfb_ms, connect_ms, upload_ms
        ) VALUES (
            ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24,?25,?26,?27,?28,
            ?29,?30,?31,?32,?33,?34,?35,?36,
            ?37,?38,?39,?40,?41,?42,?43,?44,?45,?46
        )",
        rusqlite::params![
            r.request_id,
            r.created_at,
            r.app_type,
            r.provider_id,
            r.provider_name,
            r.model,
            safe_session_id,
            r.protocol,
            r.status_code,
            r.raw_request_bytes as i64,
            r.optimized_request_bytes as i64,
            r.wire_request_bytes as i64,
            r.retry_extra_bytes as i64,
            r.retry_count as i64,
            r.response_bytes as i64,
            r.image_count as i64,
            r.duplicate_image_count as i64,
            r.raw_image_bytes as i64,
            r.duplicate_image_bytes as i64,
            r.optimized_image_bytes as i64,
            r.optimization_mode,
            i64::from(r.incremental_used),
            i64::from(r.files_api_used),
            r.wire_encoding,
            r.cache_hits as i64,
            r.saved_bytes as i64,
            r.latency_ms as i64,
            r.first_token_ms.map(|v| v as i64),
            r.files_upload_bytes as i64,
            r.total_upload_bytes as i64,
            r.failed_upload_bytes as i64,
            r.net_saved_bytes,
            r.outcome.as_str(),
            i64::from(r.partial_estimated),
            r.diagnostics_json,
            CURRENT_TRAFFIC_SCHEMA_VERSION,
            r.prepared_upload_bytes as i64,
            r.confirmed_upload_bytes as i64,
            r.estimated_upload_bytes as i64,
            r.upload_certainty.as_str(),
            r.failure_stage.as_str(),
            r.error_source.as_str(),
            r.error_class,
            r.ttfb_ms.map(|v| v as i64),
            r.connect_ms.map(|v| v as i64),
            r.upload_ms.map(|v| v as i64),
        ],
    )
    .map_err(|e| e.to_string())?;

    for attempt in &r.attempts {
        tx.execute(
            "INSERT INTO zrouter_traffic_attempts (
                request_id, attempt_index, kind, provider_id, status_code,
                wire_upload_bytes, wire_download_bytes, wire_encoding,
                is_estimated, error_class, error_summary, created_at,
                prepared_upload_bytes, delivered_upload_bytes, upload_certainty,
                failure_stage, error_source, connect_ms, upload_ms, ttfb_ms
            ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20)",
            rusqlite::params![
                attempt.request_id,
                attempt.attempt_index as i64,
                attempt.kind.as_str(),
                attempt.provider_id,
                attempt.status_code,
                attempt.wire_upload_bytes as i64,
                attempt.wire_download_bytes as i64,
                attempt.wire_encoding,
                i64::from(attempt.is_estimated),
                attempt.error_class,
                attempt.error_summary,
                attempt.created_at,
                attempt.prepared_upload_bytes as i64,
                attempt.delivered_upload_bytes.map(|v| v as i64),
                attempt.upload_certainty.as_str(),
                attempt.failure_stage.as_str(),
                attempt.error_source.as_str(),
                attempt.connect_ms.map(|v| v as i64),
                attempt.upload_ms.map(|v| v as i64),
                attempt.ttfb_ms.map(|v| v as i64),
            ],
        )
        .map_err(|e| e.to_string())?;
    }

    tx.commit().map_err(|e| e.to_string())?;
    Ok(())
}

/// 异步写入流量记录并检查异常流量提醒（仅提醒，绝不中断正在运行的任务）。
pub(crate) fn record_async(
    db: Arc<Database>,
    handle: Option<AppHandle>,
    record: TrafficLogRecord,
    config: TrafficOptimizerConfig,
) {
    let Ok(rt) = tokio::runtime::Handle::try_current() else {
        let _ = insert_record(&db, &record);
        return;
    };
    rt.spawn(async move {
        let db_for_write = db.clone();
        let rec_for_write = record.clone();
        let alerts_to_send = tokio::task::spawn_blocking(move || {
            if let Err(err) = insert_record(&db_for_write, &rec_for_write) {
                log::warn!("[Traffic] 写入流量记录失败: {err}");
                return Vec::new();
            }
            // 每 200 次异步落库执行一次轻量后台裁剪，保持 SQLite 体积与查询耗时长期稳定
            if WRITE_COUNTER.fetch_add(1, Ordering::Relaxed) % 200 == 199 {
                let _ = prune_old_logs(
                    &db_for_write,
                    DEFAULT_LOG_RETENTION_DAYS,
                    DEFAULT_LOG_MAX_ROWS,
                );
            }
            if !config.alerts.enabled {
                return Vec::new();
            }
            evaluate_alerts(&db_for_write, &rec_for_write, &config)
        })
        .await
        .unwrap_or_default();

        if let Some(app_handle) = handle {
            for alert in alerts_to_send {
                let _ = super::notification::send(&app_handle, &alert.title, &alert.detail).await;
            }
        }
    });
}

fn format_mib(bytes: u64) -> String {
    let mib = bytes as f64 / (1024.0 * 1024.0);
    if mib >= 1024.0 {
        format!("{:.2} GiB", mib / 1024.0)
    } else {
        format!("{:.1} MiB", mib)
    }
}

fn evaluate_alerts(
    db: &Database,
    record: &TrafficLogRecord,
    config: &TrafficOptimizerConfig,
) -> Vec<TrafficAlertNotice> {
    let th = &config.alerts;
    let mib = 1024u64 * 1024;
    let mut candidates: Vec<(String, String, String)> = Vec::new();

    let single_upload = record.total_upload_bytes;
    if single_upload >= th.single_request_mb.saturating_mul(mib) {
        candidates.push((
            format!("single:{}", record.provider_id),
            "Zrouter · 单次请求流量偏大".into(),
            format!(
                "{} / {} 本次实际上传 {}（应用层 {}），已超过 {} MiB 提醒阈值（任务未中断）。",
                record.provider_name,
                record.model,
                format_mib(single_upload),
                format_mib(record.raw_request_bytes),
                th.single_request_mb
            ),
        ));
    }

    let safe_sid = redact_session_id_for_storage(&record.session_id);
    let (session_total, hourly_total, daily_total) = {
        let Ok(conn) = db.conn.lock() else {
            return Vec::new();
        };
        let upload_expr = "COALESCE(total_upload_bytes, wire_request_bytes + retry_extra_bytes)";
        let session_bytes: i64 = conn
            .query_row(
                &format!(
                    "SELECT COALESCE(SUM({upload_expr}), 0)
                     FROM zrouter_traffic_logs WHERE session_id = ?1
                     AND created_at >= unixepoch(date('now','localtime'),'utc')"
                ),
                [&safe_sid],
                |row| row.get(0),
            )
            .unwrap_or(0);
        let hourly_bytes: i64 = conn
            .query_row(
                &format!(
                    "SELECT COALESCE(SUM({upload_expr} + response_bytes), 0)
                     FROM zrouter_traffic_logs WHERE created_at >= unixepoch() - 3600"
                ),
                [],
                |row| row.get(0),
            )
            .unwrap_or(0);
        let daily_bytes: i64 = conn
            .query_row(
                &format!(
                    "SELECT COALESCE(SUM({upload_expr} + response_bytes), 0)
                     FROM zrouter_traffic_logs WHERE created_at >= unixepoch(date('now','localtime'),'utc')"
                ),
                [],
                |row| row.get(0),
            )
            .unwrap_or(0);
        (
            session_bytes.max(0) as u64,
            hourly_bytes.max(0) as u64,
            daily_bytes.max(0) as u64,
        )
    };

    if safe_sid != "anon" && session_total >= th.session_mb.saturating_mul(mib) {
        candidates.push((
            format!("session:{safe_sid}"),
            "Zrouter · 单会话流量异常提醒".into(),
            format!(
                "会话 {} 今日累计上传 {}，已超过 {} MiB 阈值。建议检查历史图片或开启智能/省流模式（任务未中断）。",
                safe_sid,
                format_mib(session_total),
                th.session_mb
            ),
        ));
    }
    if hourly_total >= th.hourly_mb.saturating_mul(mib) {
        candidates.push((
            "hourly".into(),
            "Zrouter · 近 1 小时流量提醒".into(),
            format!(
                "近 1 小时总网络流量已达 {}，超过 {} MiB 阈值（仅提醒，未中断转发）。",
                format_mib(hourly_total),
                th.hourly_mb
            ),
        ));
    }
    if daily_total >= th.daily_mb.saturating_mul(mib) {
        candidates.push((
            "daily".into(),
            "Zrouter · 单日流量提醒".into(),
            format!(
                "今日总网络流量已达 {}，超过 {} MiB 阈值（仅提醒，未中断转发）。",
                format_mib(daily_total),
                th.daily_mb
            ),
        ));
    }

    if candidates.is_empty() {
        return Vec::new();
    }

    let now = Instant::now();
    let ts = chrono::Utc::now().timestamp();
    let mut fired = Vec::new();
    if let Ok(mut guard) = ALERTS.lock() {
        for (key, title, detail) in candidates {
            let cooling = guard
                .last_notified
                .get(&key)
                .is_some_and(|prev| now.duration_since(*prev) < ALERT_COOLDOWN);
            if !cooling {
                guard.last_notified.insert(key.clone(), now);
                let notice = TrafficAlertNotice {
                    kind: key,
                    title,
                    detail,
                    triggered_at: ts,
                };
                guard.recent_alerts.insert(0, notice.clone());
                guard.recent_alerts.truncate(8);
                fired.push(notice);
            }
        }
    }
    fired
}

pub fn active_alerts() -> Vec<TrafficAlertNotice> {
    ALERTS
        .lock()
        .map(|g| g.recent_alerts.clone())
        .unwrap_or_default()
}

/// 兼容入口：`days = 1 => "today"`, `days = 24 => "24h"`, `days = 7 => "7d"`。
#[allow(dead_code)]
pub fn query_stats(db: &Database, days: u8, app_filter: &str) -> Result<Value, String> {
    let range = match days {
        7 => "7d",
        24 => "24h",
        _ => "today",
    };
    query_stats_range(db, range, app_filter)
}

/// 严格按逻辑请求核算聚合统计，支持 `today`（今日）、`24h`（滚动 24 小时）、`7d`（近 7 天）：
/// - 原始基准只在成功逻辑请求中计一次；
/// - 失败/取消请求计入总上传与 `failedUploadBytes`，绝不产生正节省；
/// - 净节省允许为负（`successRawUploadBytes - successUploadBytes`）；
/// - 节省率按总量计算；全部失败（`successRawUploadBytes == 0`）时 `savedRatio` 为 `null` 且 `savedRatioDisplay = "不适用"`；
/// - 旧日志（`schema_version IS NULL`）缺失字段绝不伪造补齐，单独计入 `legacyRowsWithoutAttempts`。
pub fn query_stats_range(db: &Database, range: &str, app_filter: &str) -> Result<Value, String> {
    ensure_schema(db)?;
    let normalized_range = match range.trim().to_ascii_lowercase().as_str() {
        "7d" | "7" => "7d",
        "24h" | "24" => "24h",
        _ => "today",
    };
    let days: u8 = match normalized_range {
        "7d" => 7,
        "24h" => 24,
        _ => 1,
    };

    // 先在锁外解析当前活跃供应商上下文（避免重复锁 db.conn）
    let opt = TrafficOptimizer::global();
    let active_cfg = read_config(db).unwrap_or_else(|_| opt.config_snapshot());
    let current_provider_ctx = build_current_provider_context(db, app_filter, &active_cfg, &opt);

    let conn = crate::database::lock_conn!(db.conn);
    let now_ts = chrono::Utc::now().timestamp();
    let today_start: i64 = conn
        .query_row(
            "SELECT unixepoch(date('now','localtime'),'utc')",
            [],
            |row| row.get(0),
        )
        .unwrap_or_else(|_| now_ts - 86_400);
    // 使用本地日历计算近 7 天起点，兼容跨夏令时（DST）23h/25h 切换日
    let seven_days_start: i64 = conn
        .query_row(
            "SELECT unixepoch(date('now','localtime','-6 days'),'utc')",
            [],
            |row| row.get(0),
        )
        .unwrap_or_else(|_| today_start - 6 * 86_400);
    let rolling_24h_start = now_ts - 86_400;
    let range_start = match normalized_range {
        "7d" => seven_days_start,
        "24h" => rolling_24h_start,
        _ => today_start,
    };

    // 1. 汇总核算（逐条读取以精确区分新/旧 schema、已确认 vs 估算 vs 未知上传量、各阶段失败次数）
    let mut requests = 0u64;
    let mut succeeded_requests = 0u64;
    let mut failed_requests = 0u64;
    let mut cancelled_requests = 0u64;
    let mut legacy_rows = 0u64;
    let mut legacy_estimated_failed_rows = 0u64;
    let mut estimated_rows = 0u64;
    let mut unknown_upload_requests = 0u64;

    let mut network_connect_failures = 0u64;
    let mut pre_send_failures = 0u64;
    let mut mid_upload_failures = 0u64;
    let mut upstream_http_errors = 0u64;
    let mut local_transport_errors = 0u64;
    let mut sse_interruptions = 0u64;

    let mut raw_upload_all = 0u64;
    let mut success_raw_upload = 0u64;
    let mut optimized_upload = 0u64;
    let mut prepared_upload_all = 0u64;
    let mut wire_primary_upload = 0u64;
    let mut files_upload_known = 0u64;
    let mut retry_extra = 0u64;
    let mut retry_count = 0u64;
    let mut total_upload_all = 0u64;
    let mut confirmed_upload_all = 0u64;
    let mut estimated_upload_all = 0u64;
    let mut success_upload = 0u64;
    let mut failed_upload_overhead = 0u64;
    let mut success_net_saved: i64 = 0;

    let mut wire_download = 0u64;
    let mut image_count = 0u64;
    let mut dup_image_count = 0u64;
    let mut raw_image_bytes = 0u64;
    let mut dup_image_bytes = 0u64;
    let mut opt_image_bytes = 0u64;
    let mut incremental_requests = 0u64;
    let mut files_api_requests = 0u64;
    let mut cache_hits = 0u64;

    {
        let mut stmt = conn
            .prepare(
                "SELECT status_code, raw_request_bytes, optimized_request_bytes,
                        wire_request_bytes, retry_extra_bytes, retry_count, response_bytes,
                        image_count, duplicate_image_count, raw_image_bytes,
                        duplicate_image_bytes, optimized_image_bytes,
                        incremental_used, files_api_used, cache_hits,
                        files_upload_bytes, total_upload_bytes, failed_upload_bytes,
                        net_saved_bytes, outcome, partial_estimated, schema_version,
                        prepared_upload_bytes, confirmed_upload_bytes, estimated_upload_bytes,
                        upload_certainty, failure_stage, error_source
                 FROM zrouter_traffic_logs
                 WHERE created_at >= ?1 AND (?2 = '' OR app_type = ?2)",
            )
            .map_err(|e| e.to_string())?;
        let mut rows = stmt
            .query(rusqlite::params![range_start, app_filter])
            .map_err(|e| e.to_string())?;
        while let Some(row) = rows.next().map_err(|e| e.to_string())? {
            requests += 1;
            let status_code = row.get::<_, i64>(0).unwrap_or(0) as u16;
            let raw_b = row.get::<_, i64>(1).unwrap_or(0).max(0) as u64;
            let opt_b = row.get::<_, i64>(2).unwrap_or(0).max(0) as u64;
            let prim_b = row.get::<_, i64>(3).unwrap_or(0).max(0) as u64;
            let retry_b = row.get::<_, i64>(4).unwrap_or(0).max(0) as u64;
            let retry_c = row.get::<_, i64>(5).unwrap_or(0).max(0) as u64;
            let resp_b = row.get::<_, i64>(6).unwrap_or(0).max(0) as u64;
            let img_c = row.get::<_, i64>(7).unwrap_or(0).max(0) as u64;
            let dup_c = row.get::<_, i64>(8).unwrap_or(0).max(0) as u64;
            let raw_img_b = row.get::<_, i64>(9).unwrap_or(0).max(0) as u64;
            let dup_img_b = row.get::<_, i64>(10).unwrap_or(0).max(0) as u64;
            let opt_img_b = row.get::<_, i64>(11).unwrap_or(0).max(0) as u64;
            let inc_u = row.get::<_, i64>(12).unwrap_or(0).max(0) as u64;
            let files_u = row.get::<_, i64>(13).unwrap_or(0).max(0) as u64;
            let hits = row.get::<_, i64>(14).unwrap_or(0).max(0) as u64;
            let files_up_opt = row.get::<_, Option<i64>>(15).unwrap_or(None);
            let total_up_opt = row.get::<_, Option<i64>>(16).unwrap_or(None);
            let failed_up_opt = row.get::<_, Option<i64>>(17).unwrap_or(None);
            let net_saved_opt = row.get::<_, Option<i64>>(18).unwrap_or(None);
            let outcome_opt = row.get::<_, Option<String>>(19).unwrap_or(None);
            let partial_est_opt = row.get::<_, Option<i64>>(20).unwrap_or(None);
            let schema_ver_opt = row.get::<_, Option<i64>>(21).unwrap_or(None);
            let prepared_up_opt = row.get::<_, Option<i64>>(22).unwrap_or(None);
            let confirmed_up_opt = row.get::<_, Option<i64>>(23).unwrap_or(None);
            let estimated_up_opt = row.get::<_, Option<i64>>(24).unwrap_or(None);
            let certainty_opt = row.get::<_, Option<String>>(25).unwrap_or(None);
            let stage_opt = row.get::<_, Option<String>>(26).unwrap_or(None);
            let source_opt = row.get::<_, Option<String>>(27).unwrap_or(None);

            raw_upload_all = raw_upload_all.saturating_add(raw_b);
            optimized_upload = optimized_upload.saturating_add(opt_b);
            wire_primary_upload = wire_primary_upload.saturating_add(prim_b);
            retry_extra = retry_extra.saturating_add(retry_b);
            retry_count = retry_count.saturating_add(retry_c);
            wire_download = wire_download.saturating_add(resp_b);
            image_count = image_count.saturating_add(img_c);
            dup_image_count = dup_image_count.saturating_add(dup_c);
            raw_image_bytes = raw_image_bytes.saturating_add(raw_img_b);
            dup_image_bytes = dup_image_bytes.saturating_add(dup_img_b);
            opt_image_bytes = opt_image_bytes.saturating_add(opt_img_b);
            incremental_requests = incremental_requests.saturating_add(inc_u);
            files_api_requests = files_api_requests.saturating_add(files_u);
            cache_hits = cache_hits.saturating_add(hits);

            let is_partial_est = partial_est_opt.unwrap_or(0) != 0;
            if is_partial_est {
                estimated_rows += 1;
            }

            let stage = stage_opt
                .as_deref()
                .map(FailureStage::from_str)
                .unwrap_or(FailureStage::None);
            let source = source_opt
                .as_deref()
                .map(ErrorSource::from_str)
                .unwrap_or(ErrorSource::None);
            let row_total_up_hint = total_up_opt
                .map(|v| v.max(0) as u64)
                .unwrap_or_else(|| prim_b.saturating_add(retry_b));
            if stage.is_connect_stage()
                || (stage == FailureStage::NetworkChanged && row_total_up_hint == 0)
            {
                network_connect_failures += 1;
            }
            if stage.is_before_body_send()
                || (stage == FailureStage::NetworkChanged && row_total_up_hint == 0)
            {
                pre_send_failures += 1;
            }
            if stage == FailureStage::BodyUpload {
                mid_upload_failures += 1;
            }
            if stage == FailureStage::SseStream {
                sse_interruptions += 1;
            }
            match source {
                ErrorSource::LocalTransport => local_transport_errors += 1,
                ErrorSource::UpstreamHttp => upstream_http_errors += 1,
                _ => {}
            }

            let schema_ver = schema_ver_opt.unwrap_or(0);
            if schema_ver == 0 {
                // V1 旧版日志：绝不伪造缺失的文件上传或尝试明细；按已有实测列如实计入
                legacy_rows += 1;
                let known_up = prim_b.saturating_add(retry_b);
                prepared_upload_all = prepared_upload_all.saturating_add(known_up);
                total_upload_all = total_upload_all.saturating_add(known_up);
                if (200..300).contains(&status_code) {
                    succeeded_requests += 1;
                    confirmed_upload_all = confirmed_upload_all.saturating_add(known_up);
                    success_raw_upload = success_raw_upload.saturating_add(raw_b);
                    success_upload = success_upload.saturating_add(known_up);
                    success_net_saved = success_net_saved
                        .saturating_add((raw_b as i64).saturating_sub(known_up as i64));
                } else {
                    failed_requests += 1;
                    legacy_estimated_failed_rows += 1;
                    estimated_upload_all = estimated_upload_all.saturating_add(known_up);
                    failed_upload_overhead = failed_upload_overhead.saturating_add(known_up);
                    if status_code >= 400 && source == ErrorSource::None {
                        upstream_http_errors += 1;
                    }
                }
            } else {
                let files_up = files_up_opt.unwrap_or(0).max(0) as u64;
                let row_total_up = total_up_opt
                    .map(|v| v.max(0) as u64)
                    .unwrap_or_else(|| prim_b.saturating_add(files_up).saturating_add(retry_b));
                let row_prepared = prepared_up_opt
                    .map(|v| v.max(0) as u64)
                    .unwrap_or(row_total_up);
                files_upload_known = files_upload_known.saturating_add(files_up);
                prepared_upload_all = prepared_upload_all.saturating_add(row_prepared);
                total_upload_all = total_upload_all.saturating_add(row_total_up);

                // V3.0.1（schema_version >= 3）：精确分离已确认 / 传输层已交付估算 / 未知上传量；
                // V3.0.0（schema_version == 2）：对历史失败估算行（partial_estimated=1）诚实归入 estimatedUploadBytes，绝不篡改原始列
                if schema_ver >= 3 {
                    let cert = certainty_opt
                        .as_deref()
                        .map(UploadCertainty::from_str)
                        .unwrap_or(UploadCertainty::Confirmed);
                    if cert == UploadCertainty::Unknown {
                        unknown_upload_requests += 1;
                    }
                    let c_up = confirmed_up_opt.map(|v| v.max(0) as u64).unwrap_or_else(|| {
                        if cert == UploadCertainty::Confirmed {
                            row_total_up
                        } else {
                            0
                        }
                    });
                    let e_up = estimated_up_opt.map(|v| v.max(0) as u64).unwrap_or_else(|| {
                        if matches!(
                            cert,
                            UploadCertainty::TransportDelivered | UploadCertainty::Estimated
                        ) {
                            row_total_up
                        } else {
                            0
                        }
                    });
                    confirmed_upload_all = confirmed_upload_all.saturating_add(c_up);
                    estimated_upload_all = estimated_upload_all.saturating_add(e_up);
                } else {
                    // V3.0.0 schema_version == 2
                    let is_ok = outcome_opt.as_deref() == Some("succeeded");
                    if is_ok && !is_partial_est {
                        confirmed_upload_all = confirmed_upload_all.saturating_add(row_total_up);
                    } else {
                        estimated_upload_all = estimated_upload_all.saturating_add(row_total_up);
                        if !is_ok && is_partial_est {
                            legacy_estimated_failed_rows += 1;
                        }
                    }
                    if !is_ok && source == ErrorSource::None && status_code >= 400 {
                        if is_partial_est {
                            local_transport_errors += 1;
                        } else {
                            upstream_http_errors += 1;
                        }
                    }
                }

                match outcome_opt.as_deref() {
                    Some("succeeded") => {
                        succeeded_requests += 1;
                        success_raw_upload = success_raw_upload.saturating_add(raw_b);
                        success_upload = success_upload.saturating_add(row_total_up);
                        let row_net = net_saved_opt
                            .unwrap_or_else(|| (raw_b as i64).saturating_sub(row_total_up as i64));
                        success_net_saved = success_net_saved.saturating_add(row_net);
                    }
                    Some("cancelled") => {
                        cancelled_requests += 1;
                        let f_up = failed_up_opt.map(|v| v.max(0) as u64).unwrap_or(row_total_up);
                        failed_upload_overhead = failed_upload_overhead.saturating_add(f_up);
                    }
                    _ => {
                        failed_requests += 1;
                        let f_up = failed_up_opt.map(|v| v.max(0) as u64).unwrap_or(row_total_up);
                        failed_upload_overhead = failed_upload_overhead.saturating_add(f_up);
                    }
                }
            }
        }
    }

    let wire_total = total_upload_all.saturating_add(wire_download);
    let estimated_tcp_tls_total = (wire_total as f64 * 1.04).round() as u64;
    // 严格节省率：按总量计算，允许为负；无成功请求（全部失败）时为 null / "不适用"
    let saved_ratio: Option<f64> = if success_raw_upload > 0 {
        Some((success_net_saved as f64 * 100.0) / success_raw_upload as f64)
    } else {
        None
    };
    let saved_ratio_display = match saved_ratio {
        Some(pct) => format!("{pct:.1}%"),
        None => "不适用".to_owned(),
    };
    let duplicate_image_ratio = if image_count > 0 {
        (dup_image_count as f64 * 100.0) / image_count as f64
    } else {
        0.0
    };
    let image_share_ratio = if raw_upload_all > 0 {
        (raw_image_bytes as f64 * 100.0) / raw_upload_all as f64
    } else {
        0.0
    };

    let mut accuracy_parts: Vec<String> = Vec::new();
    accuracy_parts.push(
        "上传量区分「已确认」与「传输层已交付/估算」：建连（DNS/TCP/TLS）或发前失败严格计 0 B；中途断流反映本地客户端已交付给传输层的字节，与对端网卡实收可能存在缓冲差异。".to_owned(),
    );
    if legacy_estimated_failed_rows > 0 {
        accuracy_parts.push(format!(
            "当前范围内包含 {legacy_estimated_failed_rows} 条 V3.0.0 旧版失败估算记录（已保留原记录并归入估算项，无法精确还原建连阶段实际字节）。"
        ));
    }
    if unknown_upload_requests > 0 {
        accuracy_parts.push(format!(
            "另有 {unknown_upload_requests} 次请求无法确定实际上传量，已单独计数而未用完整请求体填充。"
        ));
    }
    let accuracy_note = accuracy_parts.join(" ");

    let mut summary_map = serde_json::Map::new();
    if let Value::Object(m) = json!({
        "requests": requests,
        "succeededRequests": succeeded_requests,
        "failedRequests": failed_requests,
        "cancelledRequests": cancelled_requests,
        "legacyRowsWithoutAttempts": legacy_rows,
        "legacyEstimatedFailedRows": legacy_estimated_failed_rows,
        "estimatedRows": estimated_rows,
        "unknownUploadRequests": unknown_upload_requests,
        "networkConnectFailures": network_connect_failures,
        "preSendFailures": pre_send_failures,
        "midUploadFailures": mid_upload_failures,
        "upstreamHttpErrors": upstream_http_errors,
        "localTransportErrors": local_transport_errors,
        "sseInterruptions": sse_interruptions,
        "internalRetries": retry_count,
        "rawUploadBytes": raw_upload_all,
        "successRawUploadBytes": success_raw_upload,
        "optimizedUploadBytes": optimized_upload,
        "preparedUploadBytes": prepared_upload_all,
        "wirePrimaryUploadBytes": wire_primary_upload,
        "filesUploadBytes": files_upload_known,
        "retryExtraBytes": retry_extra,
        "retryCount": retry_count,
    }) {
        summary_map.extend(m);
    }
    if let Value::Object(m) = json!({
        "wireUploadBytes": total_upload_all,
        "confirmedUploadBytes": confirmed_upload_all,
        "estimatedUploadBytes": estimated_upload_all,
        "successUploadBytes": success_upload,
        "failedUploadBytes": failed_upload_overhead,
        "wireDownloadBytes": wire_download,
        "wireTotalBytes": wire_total,
        "estimatedTcpTlsTotalBytes": estimated_tcp_tls_total,
        "netSavedBytes": success_net_saved,
        "savedBytes": success_net_saved,
        "savedRatio": saved_ratio,
        "savedRatioDisplay": saved_ratio_display,
        "imageCount": image_count,
        "duplicateImageCount": dup_image_count,
        "duplicateImageRatio": duplicate_image_ratio,
        "rawImageBytes": raw_image_bytes,
        "duplicateImageBytes": dup_image_bytes,
        "optimizedImageBytes": opt_image_bytes,
        "imageShareRatio": image_share_ratio,
        "incrementalRequests": incremental_requests,
        "filesApiRequests": files_api_requests,
        "cacheHits": cache_hits,
        "accuracyNote": accuracy_note,
        "networkGuard": opt.network_guard.snapshot(),
    }) {
        summary_map.extend(m);
    }
    let summary = Value::Object(summary_map);

    // 2. Rankings helper
    let upload_expr = "COALESCE(total_upload_bytes, wire_request_bytes + retry_extra_bytes)";
    let net_saved_expr = "CASE WHEN schema_version IS NOT NULL THEN COALESCE(net_saved_bytes, 0) WHEN status_code BETWEEN 200 AND 299 THEN raw_request_bytes - (wire_request_bytes + retry_extra_bytes) ELSE 0 END";
    let query_ranking = |col: &str| -> Result<Vec<Value>, String> {
        let sql = format!(
            "SELECT {col} AS grp,
                    COUNT(*) AS reqs,
                    COALESCE(SUM(raw_request_bytes), 0) AS raw_up,
                    COALESCE(SUM({upload_expr}), 0) AS wire_up,
                    COALESCE(SUM(response_bytes), 0) AS wire_down,
                    COALESCE(SUM({net_saved_expr}), 0) AS net_saved,
                    COALESCE(SUM(raw_image_bytes), 0) AS img_bytes,
                    COALESCE(SUM(retry_extra_bytes), 0) AS retry_bytes,
                    COALESCE(SUM(COALESCE(failed_upload_bytes, CASE WHEN status_code BETWEEN 200 AND 299 THEN 0 ELSE wire_request_bytes + retry_extra_bytes END)), 0) AS fail_bytes
             FROM zrouter_traffic_logs
             WHERE created_at >= ?1 AND (?2 = '' OR app_type = ?2)
             GROUP BY {col}
             ORDER BY (wire_up + wire_down) DESC
             LIMIT 10"
        );
        let mut stmt = conn.prepare(&sql).map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map(rusqlite::params![range_start, app_filter], |row| {
                let raw_key: String = row.get(0)?;
                let label = if raw_key.is_empty() {
                    "未命名".to_owned()
                } else {
                    raw_key
                };
                let up = row.get::<_, i64>(3)?.max(0) as u64;
                let down = row.get::<_, i64>(4)?.max(0) as u64;
                Ok(json!({
                    "key": label,
                    "label": label,
                    "requests": row.get::<_, i64>(1)?.max(0) as u64,
                    "rawUploadBytes": row.get::<_, i64>(2)?.max(0) as u64,
                    "wireUploadBytes": up,
                    "wireDownloadBytes": down,
                    "wireTotalBytes": up.saturating_add(down),
                    "netSavedBytes": row.get::<_, i64>(5)?,
                    "savedBytes": row.get::<_, i64>(5)?,
                    "rawImageBytes": row.get::<_, i64>(6)?.max(0) as u64,
                    "retryExtraBytes": row.get::<_, i64>(7)?.max(0) as u64,
                    "failedUploadBytes": row.get::<_, i64>(8)?.max(0) as u64,
                }))
            })
            .map_err(|e| e.to_string())?;
        rows.collect::<Result<Vec<_>, _>>().map_err(|e| e.to_string())
    };

    let by_provider = query_ranking("provider_name")?;
    let by_model = query_ranking("model")?;
    let by_app = query_ranking("app_type")?;
    // 会话排行按脱敏后的会话指纹聚合：确保旧版 SQLite 中的明文 session_id 绝不原样暴露到界面或导出
    let by_session = {
        #[derive(Default)]
        struct SessAgg {
            requests: u64,
            raw_up: u64,
            wire_up: u64,
            wire_down: u64,
            net_saved: i64,
            img_bytes: u64,
            retry_bytes: u64,
            fail_bytes: u64,
        }
        let sql = format!(
            "SELECT session_id,
                    COUNT(*),
                    COALESCE(SUM(raw_request_bytes), 0),
                    COALESCE(SUM({upload_expr}), 0),
                    COALESCE(SUM(response_bytes), 0),
                    COALESCE(SUM({net_saved_expr}), 0),
                    COALESCE(SUM(raw_image_bytes), 0),
                    COALESCE(SUM(retry_extra_bytes), 0),
                    COALESCE(SUM(COALESCE(failed_upload_bytes, CASE WHEN status_code BETWEEN 200 AND 299 THEN 0 ELSE wire_request_bytes + retry_extra_bytes END)), 0)
             FROM zrouter_traffic_logs
             WHERE created_at >= ?1 AND (?2 = '' OR app_type = ?2)
             GROUP BY session_id"
        );
        let mut stmt = conn.prepare(&sql).map_err(|e| e.to_string())?;
        let mut merged: HashMap<String, SessAgg> = HashMap::new();
        let mut rows = stmt
            .query(rusqlite::params![range_start, app_filter])
            .map_err(|e| e.to_string())?;
        while let Some(row) = rows.next().map_err(|e| e.to_string())? {
            let raw_sid: String = row.get(0).unwrap_or_default();
            let safe_sid = redact_session_id_for_storage(&raw_sid);
            let entry = merged.entry(safe_sid).or_default();
            entry.requests = entry.requests.saturating_add(row.get::<_, i64>(1).unwrap_or(0).max(0) as u64);
            entry.raw_up = entry.raw_up.saturating_add(row.get::<_, i64>(2).unwrap_or(0).max(0) as u64);
            entry.wire_up = entry.wire_up.saturating_add(row.get::<_, i64>(3).unwrap_or(0).max(0) as u64);
            entry.wire_down = entry.wire_down.saturating_add(row.get::<_, i64>(4).unwrap_or(0).max(0) as u64);
            entry.net_saved = entry.net_saved.saturating_add(row.get::<_, i64>(5).unwrap_or(0));
            entry.img_bytes = entry.img_bytes.saturating_add(row.get::<_, i64>(6).unwrap_or(0).max(0) as u64);
            entry.retry_bytes = entry.retry_bytes.saturating_add(row.get::<_, i64>(7).unwrap_or(0).max(0) as u64);
            entry.fail_bytes = entry.fail_bytes.saturating_add(row.get::<_, i64>(8).unwrap_or(0).max(0) as u64);
        }
        let mut list: Vec<(String, SessAgg)> = merged.into_iter().collect();
        list.sort_by(|a, b| {
            let ta = a.1.wire_up.saturating_add(a.1.wire_down);
            let tb = b.1.wire_up.saturating_add(b.1.wire_down);
            tb.cmp(&ta).then_with(|| a.0.cmp(&b.0))
        });
        list.truncate(10);
        list.into_iter()
            .map(|(sid, agg)| {
                json!({
                    "key": sid,
                    "label": sid,
                    "requests": agg.requests,
                    "rawUploadBytes": agg.raw_up,
                    "wireUploadBytes": agg.wire_up,
                    "wireDownloadBytes": agg.wire_down,
                    "wireTotalBytes": agg.wire_up.saturating_add(agg.wire_down),
                    "netSavedBytes": agg.net_saved,
                    "savedBytes": agg.net_saved,
                    "rawImageBytes": agg.img_bytes,
                    "retryExtraBytes": agg.retry_bytes,
                    "failedUploadBytes": agg.fail_bytes,
                })
            })
            .collect::<Vec<_>>()
    };

    // 3. 完整滚动 24 小时趋势图（24 个连续 1 小时桶，覆盖完整 [now_ts - 86400, now_ts]，
    //    按 UTC 秒分桶防夏令时重叠/跳变，按本地时区展示标签，与 range="24h" 汇总逐字节一致）
    let trend_24h = {
        #[derive(Default)]
        struct HourBucket {
            requests: u64,
            failed_requests: u64,
            raw_up: u64,
            wire_up: u64,
            wire_down: u64,
            net_saved: i64,
        }
        let mut buckets: Vec<HourBucket> = (0..24).map(|_| HourBucket::default()).collect();
        let mut stmt_24h = conn
            .prepare(&format!(
                "SELECT created_at, status_code, outcome,
                        raw_request_bytes, {upload_expr}, response_bytes, {net_saved_expr}
                 FROM zrouter_traffic_logs
                 WHERE created_at >= ?1 AND (?2 = '' OR app_type = ?2)"
            ))
            .map_err(|e| e.to_string())?;
        let mut rows = stmt_24h
            .query(rusqlite::params![rolling_24h_start, app_filter])
            .map_err(|e| e.to_string())?;
        while let Some(row) = rows.next().map_err(|e| e.to_string())? {
            let ts: i64 = row.get(0).unwrap_or(rolling_24h_start);
            let slot = ((ts.saturating_sub(rolling_24h_start)) / 3600).clamp(0, 23) as usize;
            let status_code = row.get::<_, i64>(1).unwrap_or(0) as u16;
            let outcome = row.get::<_, Option<String>>(2).unwrap_or(None);
            let is_fail = outcome
                .as_deref()
                .map(|o| o != "succeeded")
                .unwrap_or(!(200..300).contains(&status_code));
            let b = &mut buckets[slot];
            b.requests += 1;
            if is_fail {
                b.failed_requests += 1;
            }
            b.raw_up = b
                .raw_up
                .saturating_add(row.get::<_, i64>(3).unwrap_or(0).max(0) as u64);
            b.wire_up = b
                .wire_up
                .saturating_add(row.get::<_, i64>(4).unwrap_or(0).max(0) as u64);
            b.wire_down = b
                .wire_down
                .saturating_add(row.get::<_, i64>(5).unwrap_or(0).max(0) as u64);
            b.net_saved = b.net_saved.saturating_add(row.get::<_, i64>(6).unwrap_or(0));
        }

        buckets
            .into_iter()
            .enumerate()
            .map(|(i, b)| {
                let start_ts = rolling_24h_start + (i as i64) * 3600;
                let end_ts = start_ts + 3600;
                let start_local = Local
                    .timestamp_opt(start_ts, 0)
                    .single()
                    .unwrap_or_else(Local::now);
                let end_local = Local
                    .timestamp_opt(end_ts, 0)
                    .single()
                    .unwrap_or_else(Local::now);
                let bucket_key = start_local.format("%Y-%m-%d %H:%M").to_string();
                let window_label = format!(
                    "{}–{}",
                    start_local.format("%m-%d %H:%M"),
                    end_local.format("%H:%M")
                );
                json!({
                    "bucket": bucket_key,
                    "label": start_local.format("%H:%M").to_string(),
                    "windowLabel": window_label,
                    "bucketStart": start_ts,
                    "bucketEnd": end_ts,
                    "requests": b.requests,
                    "failedRequests": b.failed_requests,
                    "rawUploadBytes": b.raw_up,
                    "wireUploadBytes": b.wire_up,
                    "wireDownloadBytes": b.wire_down,
                    "netSavedBytes": b.net_saved,
                    "savedBytes": b.net_saved,
                })
            })
            .collect::<Vec<_>>()
    };

    let trend_24h_meta = json!({
        "mode": "rolling_24h",
        "bucketCount": 24,
        "bucketSeconds": 3600,
        "windowStart": rolling_24h_start,
        "windowEnd": now_ts,
        "timezoneOffset": Local::now().offset().to_string(),
        "description": "完整滚动 24 小时（24 个连续 1 小时桶，覆盖最近 86,400 秒，按本地时区展示并与「滚动 24 小时」汇总口径一致）",
    });

    // 4. 7d daily trend（补齐近 7 个本地自然日空桶，跨天/跨月/跨年及夏令时一致）
    let trend_7d = {
        let mut day_keys: Vec<String> = Vec::with_capacity(7);
        for offset in (0..=6).rev() {
            let day: String = conn
                .query_row(
                    "SELECT date('now','localtime',?1)",
                    [format!("-{offset} days")],
                    |row| row.get(0),
                )
                .unwrap_or_default();
            if !day.is_empty() && !day_keys.contains(&day) {
                day_keys.push(day);
            }
        }
        let mut by_day: HashMap<String, (u64, u64, u64, u64, i64)> = HashMap::new();
        let mut stmt_7d = conn
            .prepare(&format!(
                "SELECT date(created_at, 'unixepoch', 'localtime') AS bucket,
                        COUNT(*),
                        COALESCE(SUM(raw_request_bytes), 0),
                        COALESCE(SUM({upload_expr}), 0),
                        COALESCE(SUM(response_bytes), 0),
                        COALESCE(SUM({net_saved_expr}), 0)
                 FROM zrouter_traffic_logs
                 WHERE created_at >= ?1 AND (?2 = '' OR app_type = ?2)
                 GROUP BY bucket
                 ORDER BY bucket ASC"
            ))
            .map_err(|e| e.to_string())?;
        let mut rows = stmt_7d
            .query(rusqlite::params![seven_days_start, app_filter])
            .map_err(|e| e.to_string())?;
        while let Some(row) = rows.next().map_err(|e| e.to_string())? {
            let bucket: String = row.get(0).unwrap_or_default();
            by_day.insert(
                bucket,
                (
                    row.get::<_, i64>(1).unwrap_or(0).max(0) as u64,
                    row.get::<_, i64>(2).unwrap_or(0).max(0) as u64,
                    row.get::<_, i64>(3).unwrap_or(0).max(0) as u64,
                    row.get::<_, i64>(4).unwrap_or(0).max(0) as u64,
                    row.get::<_, i64>(5).unwrap_or(0),
                ),
            );
        }
        day_keys
            .into_iter()
            .map(|day| {
                let (reqs, raw_up, wire_up, wire_down, net_saved) =
                    by_day.get(&day).copied().unwrap_or((0, 0, 0, 0, 0));
                json!({
                    "bucket": day,
                    "label": day,
                    "requests": reqs,
                    "rawUploadBytes": raw_up,
                    "wireUploadBytes": wire_up,
                    "wireDownloadBytes": wire_down,
                    "netSavedBytes": net_saved,
                    "savedBytes": net_saved,
                })
            })
            .collect::<Vec<_>>()
    };

    // 5. Recent 50 logical requests + associated attempts (strictly metadata, legacy NULLs preserved honestly)
    let mut stmt_recent = conn
        .prepare(
            "SELECT request_id, created_at, app_type, provider_name, model, session_id, protocol,
                    status_code, raw_request_bytes, optimized_request_bytes, wire_request_bytes,
                    retry_extra_bytes, retry_count, response_bytes, image_count,
                    duplicate_image_count, raw_image_bytes, optimized_image_bytes,
                    optimization_mode, incremental_used, files_api_used, wire_encoding,
                    cache_hits, saved_bytes, latency_ms, first_token_ms,
                    files_upload_bytes, total_upload_bytes, failed_upload_bytes, net_saved_bytes,
                    outcome, partial_estimated, diagnostics_json, schema_version,
                    prepared_upload_bytes, confirmed_upload_bytes, estimated_upload_bytes,
                    upload_certainty, failure_stage, error_source, error_class,
                    ttfb_ms, connect_ms, upload_ms
             FROM zrouter_traffic_logs
             WHERE created_at >= ?1 AND (?2 = '' OR app_type = ?2)
             ORDER BY created_at DESC, id DESC LIMIT 50",
        )
        .map_err(|e| e.to_string())?;
    let recent_rows: Vec<(String, Value)> = stmt_recent
        .query_map(rusqlite::params![range_start, app_filter], |row| {
            let req_id: String = row.get(0)?;
            let schema_ver: Option<i64> = row.get(33)?;
            let is_legacy = schema_ver.is_none();
            let status_code = row.get::<_, u16>(7)?;
            let prim_b = row.get::<_, i64>(10)?.max(0) as u64;
            let retry_b = row.get::<_, i64>(11)?.max(0) as u64;
            let files_up: Option<u64> = row.get::<_, Option<i64>>(26)?.map(|v| v.max(0) as u64);
            let total_up: u64 = row
                .get::<_, Option<i64>>(27)?
                .map(|v| v.max(0) as u64)
                .unwrap_or_else(|| prim_b.saturating_add(retry_b));
            let failed_up: Option<u64> = row.get::<_, Option<i64>>(28)?.map(|v| v.max(0) as u64);
            let net_saved: Option<i64> = row.get(29)?;
            let outcome: Option<String> = row.get(30)?;
            let partial_est: Option<bool> = row.get::<_, Option<i64>>(31)?.map(|v| v != 0);
            let diag: Option<String> = row.get(32)?;
            let prepared_up: Option<u64> = row.get::<_, Option<i64>>(34)?.map(|v| v.max(0) as u64);
            let confirmed_up: Option<u64> = row.get::<_, Option<i64>>(35)?.map(|v| v.max(0) as u64);
            let estimated_up: Option<u64> = row.get::<_, Option<i64>>(36)?.map(|v| v.max(0) as u64);
            let certainty_raw: Option<String> = row.get(37)?;
            let stage_raw: Option<String> = row.get(38)?;
            let source_raw: Option<String> = row.get(39)?;
            let err_class_raw: Option<String> = row.get(40)?;
            let ttfb_ms: Option<u64> = row.get::<_, Option<i64>>(41)?.map(|v| v.max(0) as u64);
            let connect_ms: Option<u64> = row.get::<_, Option<i64>>(42)?.map(|v| v.max(0) as u64);
            let upload_ms: Option<u64> = row.get::<_, Option<i64>>(43)?.map(|v| v.max(0) as u64);

            let is_v2_legacy_est_fail = schema_ver.unwrap_or(0) < 3
                && outcome.as_deref() != Some("succeeded")
                && !(200..300).contains(&status_code)
                && (partial_est.unwrap_or(false) || is_legacy);
            let certainty = certainty_raw.unwrap_or_else(|| {
                if is_v2_legacy_est_fail || partial_est.unwrap_or(false) {
                    "estimated".to_owned()
                } else {
                    "confirmed".to_owned()
                }
            });
            let failure_stage = stage_raw.unwrap_or_default();
            let failure_stage_label = if failure_stage.is_empty() {
                String::new()
            } else {
                FailureStage::from_str(&failure_stage).label_zh().to_owned()
            };
            let safe_sid = redact_session_id_for_storage(&row.get::<_, String>(5)?);
            let mut rec_map = serde_json::Map::new();
            if let Value::Object(m) = json!({
                "requestId": req_id,
                "time": row.get::<_, i64>(1)?,
                "app": row.get::<_, String>(2)?,
                "providerName": row.get::<_, String>(3)?,
                "model": row.get::<_, String>(4)?,
                "sessionId": safe_sid,
                "protocol": row.get::<_, String>(6)?,
                "status": status_code,
                "outcome": outcome,
                "rawRequestBytes": row.get::<_, i64>(8)?.max(0) as u64,
                "optimizedRequestBytes": row.get::<_, i64>(9)?.max(0) as u64,
                "preparedUploadBytes": prepared_up.unwrap_or(total_up),
                "wireRequestBytes": prim_b,
                "filesUploadBytes": files_up,
                "retryExtraBytes": retry_b,
                "totalUploadBytes": total_up,
                "confirmedUploadBytes": confirmed_up,
                "estimatedUploadBytes": estimated_up,
                "uploadCertainty": certainty,
                "failedUploadBytes": failed_up,
                "retryCount": row.get::<_, i64>(12)?.max(0) as u32,
                "responseBytes": row.get::<_, i64>(13)?.max(0) as u64,
            }) {
                rec_map.extend(m);
            }
            if let Value::Object(m) = json!({
                "imageCount": row.get::<_, i64>(14)?.max(0) as u32,
                "duplicateImageCount": row.get::<_, i64>(15)?.max(0) as u32,
                "rawImageBytes": row.get::<_, i64>(16)?.max(0) as u64,
                "optimizedImageBytes": row.get::<_, i64>(17)?.max(0) as u64,
                "optimizationMode": row.get::<_, String>(18)?,
                "incrementalUsed": row.get::<_, i64>(19)? != 0,
                "filesApiUsed": row.get::<_, i64>(20)? != 0,
                "wireEncoding": row.get::<_, String>(21)?,
                "cacheHits": row.get::<_, i64>(22)?.max(0) as u32,
                "netSavedBytes": net_saved,
                "savedBytes": net_saved.unwrap_or(row.get::<_, i64>(23)?),
                "partialEstimated": partial_est,
                "failureStage": failure_stage,
                "failureStageLabel": failure_stage_label,
                "errorSource": source_raw.unwrap_or_default(),
                "errorClass": err_class_raw.unwrap_or_default(),
                "legacyEstimatedFailure": is_v2_legacy_est_fail,
                "diagnosticsJson": diag,
                "legacyIncomplete": is_legacy,
                "latencyMs": row.get::<_, i64>(24)?.max(0) as u64,
                "ttfbMs": ttfb_ms,
                "firstTokenMs": row.get::<_, Option<i64>>(25)?.map(|v| v.max(0) as u64),
                "connectMs": connect_ms,
                "uploadMs": upload_ms,
            }) {
                rec_map.extend(m);
            }
            Ok((req_id.clone(), Value::Object(rec_map)))
        })
        .map_err(|e| e.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;

    let mut recent = Vec::with_capacity(recent_rows.len());
    let mut stmt_attempts = conn
        .prepare(
            "SELECT attempt_index, kind, provider_id, status_code, wire_upload_bytes,
                    wire_download_bytes, wire_encoding, is_estimated, error_class,
                    error_summary, created_at,
                    prepared_upload_bytes, delivered_upload_bytes, upload_certainty,
                    failure_stage, error_source, connect_ms, upload_ms, ttfb_ms
             FROM zrouter_traffic_attempts
             WHERE request_id = ?1
             ORDER BY attempt_index ASC",
        )
        .map_err(|e| e.to_string())?;
    for (req_id, mut item) in recent_rows {
        let is_legacy = item["legacyIncomplete"].as_bool().unwrap_or(false);
        if is_legacy {
            item["attempts"] = Value::Null;
        } else {
            let attempts = stmt_attempts
                .query_map([&req_id], |row| {
                    let wire_up = row.get::<_, i64>(4)?.max(0) as u64;
                    let is_est = row.get::<_, i64>(7)? != 0;
                    let prep_up = row
                        .get::<_, Option<i64>>(11)?
                        .map(|v| v.max(0) as u64)
                        .unwrap_or(wire_up);
                    let deliv_up = row.get::<_, Option<i64>>(12)?.map(|v| v.max(0) as u64);
                    let cert = row.get::<_, Option<String>>(13)?.unwrap_or_else(|| {
                        if is_est {
                            "estimated".to_owned()
                        } else {
                            "confirmed".to_owned()
                        }
                    });
                    let stage_raw = row.get::<_, Option<String>>(14)?.unwrap_or_default();
                    let stage_label = if stage_raw.is_empty() {
                        String::new()
                    } else {
                        FailureStage::from_str(&stage_raw).label_zh().to_owned()
                    };
                    let source_raw = row.get::<_, Option<String>>(15)?.unwrap_or_default();
                    Ok(json!({
                        "attemptIndex": row.get::<_, i64>(0)?,
                        "kind": row.get::<_, String>(1)?,
                        "providerId": row.get::<_, String>(2)?,
                        "status": row.get::<_, u16>(3)?,
                        "preparedUploadBytes": prep_up,
                        "wireUploadBytes": wire_up,
                        "deliveredUploadBytes": deliv_up,
                        "wireDownloadBytes": row.get::<_, i64>(5)?.max(0) as u64,
                        "wireEncoding": row.get::<_, String>(6)?,
                        "uploadCertainty": cert,
                        "failureStage": stage_raw,
                        "failureStageLabel": stage_label,
                        "errorSource": source_raw,
                        "isEstimated": is_est,
                        "errorClass": row.get::<_, String>(8)?,
                        "errorSummary": row.get::<_, String>(9)?,
                        "connectMs": row.get::<_, Option<i64>>(16)?.map(|v| v.max(0) as u64),
                        "uploadMs": row.get::<_, Option<i64>>(17)?.map(|v| v.max(0) as u64),
                        "ttfbMs": row.get::<_, Option<i64>>(18)?.map(|v| v.max(0) as u64),
                        "time": row.get::<_, i64>(10)?,
                    }))
                })
                .map_err(|e| e.to_string())?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| e.to_string())?;
            item["attempts"] = Value::Array(attempts);
        }
        recent.push(item);
    }

    // Today's quick totals
    let (today_up, today_down, today_net_saved): (u64, u64, i64) = conn
        .query_row(
            &format!(
                "SELECT COALESCE(SUM({upload_expr}), 0),
                        COALESCE(SUM(response_bytes), 0),
                        COALESCE(SUM({net_saved_expr}), 0)
                 FROM zrouter_traffic_logs WHERE created_at >= ?1"
            ),
            [today_start],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?.max(0) as u64,
                    row.get::<_, i64>(1)?.max(0) as u64,
                    row.get::<_, i64>(2)?,
                ))
            },
        )
        .unwrap_or((0, 0, 0));

    // 提取最近一条含回退/错误/重试记录，供首屏直接回答「上次回退原因 / 首次错误 / 最终结果」
    let last_fallback = extract_last_fallback_summary(&recent, current_provider_ctx.as_ref());
    let mut current_provider_val = current_provider_ctx.unwrap_or(Value::Null);
    if let Some(obj) = current_provider_val.as_object_mut() {
        obj.insert("lastFallback".into(), last_fallback.clone());
    }

    let top_spender = json!({
        "session": by_session.first().cloned().unwrap_or(Value::Null),
        "provider": by_provider.first().cloned().unwrap_or(Value::Null),
        "model": by_model.first().cloned().unwrap_or(Value::Null),
        "app": by_app.first().cloned().unwrap_or(Value::Null),
    });

    let payload_limits_views: Vec<Value> = opt
        .payload_limits
        .list_all()
        .into_iter()
        .map(|rec| {
            // 仅暴露脱敏后的作用域展示标签（不含账号哈希或敏感原文）
            let short_scope = rec
                .auth_endpoint_scope
                .split('|')
                .take(3)
                .collect::<Vec<_>>()
                .join(" · ");
            json!({
                "scopeLabel": short_scope,
                "limitBytes": rec.limit_bytes,
                "safeTargetBytes": rec.safe_target_bytes(),
                "enforcementStage": rec.enforcement_stage.as_str(),
                "enforcementStageLabel": rec.enforcement_stage.label_zh(),
                "isInferred": rec.is_inferred,
                "updatedAt": rec.updated_at,
            })
        })
        .collect();

    Ok(json!({
        "days": days,
        "range": normalized_range,
        "appFilter": app_filter,
        "summary": summary,
        "topSpender": top_spender,
        "currentProvider": current_provider_val,
        "lastFallback": last_fallback,
        "today": {
            "wireUploadBytes": today_up,
            "wireDownloadBytes": today_down,
            "wireTotalBytes": today_up.saturating_add(today_down),
            "netSavedBytes": today_net_saved,
            "savedBytes": today_net_saved,
        },
        "rankings": {
            "session": by_session,
            "provider": by_provider,
            "model": by_model,
            "app": by_app,
        },
        "trend24h": trend_24h,
        "trend24hMeta": trend_24h_meta,
        "trend7d": trend_7d,
        "recent": recent,
        // Usage tables can be absent in traffic-only databases. Keep diagnostics available.
        "cacheDrops": cache_watch::query(&conn, range_start, app_filter).unwrap_or_default(),
        "cache": opt.cache_snapshot(),
        "config": active_cfg,
        "capabilities": opt.capabilities.list_status_views(),
        "payloadLimits": payload_limits_views,
        "remoteFilesRetentionNotice": REMOTE_FILES_RETENTION_NOTICE,
        "dataSaverQualityNotice": DATA_SAVER_QUALITY_NOTICE,
        "oversizeOptimizationNotice": OVERSIZE_OPTIMIZATION_NOTICE,
        "alerts": active_alerts(),
    }))
}

fn build_current_provider_context(
    db: &Database,
    app_filter: &str,
    cfg: &TrafficOptimizerConfig,
    opt: &TrafficOptimizer,
) -> Option<Value> {
    let target_app = match app_filter.trim().to_ascii_lowercase().as_str() {
        "claude" => AppType::Claude,
        "gemini" => AppType::Gemini,
        "codex" | "" => AppType::Codex,
        _ => AppType::Codex,
    };
    let current_id =
        crate::mode::current::provider_for(db, &target_app, crate::mode::current::Purpose::InUse)
            .ok()
            .flatten()?;
    let providers = db.get_all_providers(&target_app).ok()?;
    let provider = providers.get(&current_id)?;
    let adapter = crate::proxy::providers::get_adapter(&target_app)?;
    let base_url = adapter.extract_base_url(provider).unwrap_or_default();
    let protocol = match target_app {
        AppType::Codex => {
            if crate::proxy::providers::codex_provider_uses_anthropic(provider) {
                "anthropic"
            } else if crate::proxy::providers::codex_provider_uses_chat_completions(provider) {
                "openai_chat"
            } else {
                "openai_responses"
            }
        }
        AppType::Claude => crate::proxy::providers::get_claude_api_format(provider),
        AppType::Gemini => "gemini_native",
        _ => "passthrough",
    };
    let auth_material = adapter
        .extract_auth(provider)
        .map(|a| {
            if !a.api_key.is_empty() {
                a.api_key
            } else {
                a.access_token.unwrap_or_default()
            }
        })
        .unwrap_or_default();
    let scope = CapabilityScope::build(&provider.id, &base_url, &auth_material, protocol, "");
    let auth_endpoint_scope = scope.auth_endpoint_scope();
    let policy = cfg.effective();
    let files_authorized = policy.allows_files_upload_for(&auth_endpoint_scope);
    let provider_caps: Vec<CapabilityStatusView> = opt
        .capabilities
        .list_status_views()
        .into_iter()
        .filter(|v| {
            v.scope_key.starts_with(&format!("p={}|", provider.id))
                || v.scope_key.starts_with(&format!("{}|", provider.id))
        })
        .collect();
    let learned_payload_limit = opt.payload_limits.get(&auth_endpoint_scope).map(|rec| {
        json!({
            "limitBytes": rec.limit_bytes,
            "safeTargetBytes": rec.safe_target_bytes(),
            "enforcementStage": rec.enforcement_stage.as_str(),
            "enforcementStageLabel": rec.enforcement_stage.label_zh(),
            "isInferred": rec.is_inferred,
            "updatedAt": rec.updated_at,
        })
    });
    Some(json!({
        "app": target_app.as_str(),
        "providerId": provider.id,
        "providerName": provider.name,
        "protocol": protocol,
        "endpointOrigin": scope.origin,
        "basePath": scope.base_path,
        "authEndpointScope": auth_endpoint_scope,
        "filesAuthorizedForCurrentScope": files_authorized,
        "learnedPayloadLimit": learned_payload_limit,
        "effectivePolicy": {
            "mode": policy.mode.as_str(),
            "incrementalContext": policy.incremental_context,
            "filesApiUpload": files_authorized,
            "imageOptimization": policy.image_optimization,
            "allowResize": policy.allow_resize,
            "maxImageEdge": policy.max_image_edge,
            "allowLossy": policy.allow_lossy,
            "screenshotJpegQuality": policy.screenshot_jpeg_quality,
            "photoJpegQuality": policy.photo_jpeg_quality,
            "bodyCompression": match policy.body_compression {
                BodyCompressionMode::Auto => "auto",
                BodyCompressionMode::Gzip => "gzip",
                BodyCompressionMode::Zstd => "zstd",
                BodyCompressionMode::Off => "off",
            },
            "largeRequestRetryGuard": policy.large_request_retry_guard,
            "oversizeGuardEnabled": policy.oversize_guard_enabled,
            "allowOversizeLossyCompression": policy.allow_oversize_lossy_compression,
            "allowOversizeSummaryReplacement": policy.allow_oversize_summary_replacement,
        },
        "capabilities": provider_caps,
    }))
}

fn extract_last_fallback_summary(recent: &[Value], current_provider: Option<&Value>) -> Value {
    let cur_name = current_provider
        .and_then(|v| v.get("providerName"))
        .and_then(Value::as_str);
    let matcher = |item: &Value| -> bool {
        let retry_c = item.get("retryCount").and_then(Value::as_u64).unwrap_or(0);
        let has_diag = item
            .get("diagnosticsJson")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty() && s.trim() != "[]");
        let failed = item.get("outcome").and_then(Value::as_str) != Some("succeeded")
            && item.get("status").and_then(Value::as_u64).unwrap_or(200) >= 300;
        let has_fallback_attempt = item
            .get("attempts")
            .and_then(Value::as_array)
            .is_some_and(|arr| arr.len() > 1);
        retry_c > 0 || has_diag || failed || has_fallback_attempt
    };
    let candidate = cur_name
        .and_then(|name| {
            recent
                .iter()
                .find(|r| r.get("providerName").and_then(Value::as_str) == Some(name) && matcher(r))
        })
        .or_else(|| recent.iter().find(|r| matcher(r)));
    let Some(item) = candidate else {
        return Value::Null;
    };

    let mut first_error = String::new();
    let mut last_fallback_reason = String::new();
    if let Some(diag_raw) = item.get("diagnosticsJson").and_then(Value::as_str) {
        if let Ok(arr) = serde_json::from_str::<Vec<Value>>(diag_raw) {
            if let Some(first) = arr.first() {
                first_error = sanitize_reason(
                    first
                        .get("summary")
                        .and_then(Value::as_str)
                        .unwrap_or(""),
                );
            }
            if let Some(last) = arr.last() {
                last_fallback_reason = sanitize_reason(
                    last.get("summary")
                        .and_then(Value::as_str)
                        .unwrap_or(""),
                );
            }
        }
    }
    let attempt_count = item
        .get("attempts")
        .and_then(Value::as_array)
        .map_or(1, Vec::len);
    if first_error.is_empty() {
        if let Some(attempts) = item.get("attempts").and_then(Value::as_array) {
            if let Some(bad) = attempts.iter().find(|a| {
                a.get("errorSummary")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty())
            }) {
                first_error = sanitize_reason(
                    bad.get("errorSummary")
                        .and_then(Value::as_str)
                        .unwrap_or(""),
                );
            }
        }
    }
    if last_fallback_reason.is_empty() {
        last_fallback_reason = first_error.clone();
    }
    json!({
        "providerName": item.get("providerName").cloned().unwrap_or(Value::Null),
        "model": item.get("model").cloned().unwrap_or(Value::Null),
        "time": item.get("time").cloned().unwrap_or(Value::Null),
        "firstError": if first_error.is_empty() { "无错误详情".to_owned() } else { first_error },
        "lastFallbackReason": if last_fallback_reason.is_empty() { "无回退记录".to_owned() } else { last_fallback_reason },
        "finalStatus": item.get("status").cloned().unwrap_or(Value::Null),
        "finalOutcome": item.get("outcome").cloned().unwrap_or(json!("succeeded")),
        "failureStage": item.get("failureStage").cloned().unwrap_or(json!("")),
        "failureStageLabel": item.get("failureStageLabel").cloned().unwrap_or(json!("")),
        "errorSource": item.get("errorSource").cloned().unwrap_or(json!("")),
        "errorClass": item.get("errorClass").cloned().unwrap_or(json!("")),
        "uploadCertainty": item.get("uploadCertainty").cloned().unwrap_or(json!("confirmed")),
        "totalUploadBytes": item.get("totalUploadBytes").cloned().unwrap_or(json!(0)),
        "preparedUploadBytes": item.get("preparedUploadBytes").cloned().unwrap_or(json!(0)),
        "attemptCount": attempt_count,
    })
}

/// 导出严格脱敏后的流量诊断 JSON：
/// 覆盖排行榜、topSpender、当前线路、能力矩阵、尝试明细、告警及嵌套 JSON，
/// 绝不包含任何图片内容、提示词原文、API Key、Cookie、OAuth Token、URL 查询密钥、
/// 本地用户名/私人路径、上游原始报错正文、完整会话 ID 或完整请求/响应/文件 ID。
pub fn export_sanitized_diagnostics(
    db: &Database,
    range: &str,
    app_filter: &str,
) -> Result<Value, String> {
    let stats = query_stats_range(db, range, app_filter)?;
    let mut anon = ReportAnonymizer::new();

    let mut rankings = stats["rankings"].clone();
    if let Some(arr) = rankings.get_mut("session").and_then(Value::as_array_mut) {
        for entry in arr.iter_mut() {
            sanitize_session_ranking_entry(entry, &mut anon);
        }
    }
    sanitize_diagnostic_value(&mut rankings, &mut anon);

    let mut top_spender = stats["topSpender"].clone();
    if let Some(sess) = top_spender.get_mut("session") {
        if !sess.is_null() {
            sanitize_session_ranking_entry(sess, &mut anon);
        }
    }
    sanitize_diagnostic_value(&mut top_spender, &mut anon);

    let mut config_val = stats["config"].clone();
    sanitize_diagnostic_value(&mut config_val, &mut anon);

    let mut current_provider = stats["currentProvider"].clone();
    sanitize_diagnostic_value(&mut current_provider, &mut anon);

    let mut last_fallback = stats["lastFallback"].clone();
    sanitize_diagnostic_value(&mut last_fallback, &mut anon);

    let mut capabilities = stats["capabilities"].clone();
    sanitize_diagnostic_value(&mut capabilities, &mut anon);

    let mut alerts = stats["alerts"].clone();
    if let Some(arr) = alerts.as_array_mut() {
        for entry in arr.iter_mut() {
            sanitize_alert_entry(entry, &mut anon);
        }
    }

    let mut recent_sanitized = stats["recent"].clone();
    sanitize_diagnostic_value(&mut recent_sanitized, &mut anon);

    let mut payload = json!({
        "schema": "zrouter-traffic-diagnostics-v3.1",
        "exportedAt": chrono::Utc::now().to_rfc3339(),
        "appVersion": env!("CARGO_PKG_VERSION"),
        "sanitized": true,
        "privacyNotice": "本诊断报告已严格脱敏：不含用户图片、提示词原文、API Key、Cookie、OAuth Token、本地私人路径、上游原始响应正文及完整会话/请求/响应 ID；需要关联分析的标识均已替换为报告内匿名句柄。",
        "range": stats["range"],
        "appFilter": stats["appFilter"],
        "config": config_val,
        "currentProvider": current_provider,
        "lastFallback": last_fallback,
        "summary": stats["summary"],
        "topSpender": top_spender,
        "rankings": rankings,
        "trend24hMeta": stats["trend24hMeta"],
        "capabilities": capabilities,
        "payloadLimits": stats["payloadLimits"],
        "cache": stats["cache"],
        "alerts": alerts,
        "recentRequests": recent_sanitized,
    });
    // 二次全局递归清洗兜底，确保无任何嵌套遗漏
    sanitize_diagnostic_value(&mut payload, &mut anon);
    Ok(payload)
}

pub fn reset_all_auto_capabilities(db: &Database) -> Result<(usize, Vec<CapabilityStatusView>), String> {
    let opt = TrafficOptimizer::global();
    let cleared = opt.capabilities.reset_all_auto(Some(db))?;
    opt.payload_limits.clear_all(Some(db));
    opt.oversize_rejections.clear();
    Ok((cleared, opt.capabilities.list_status_views()))
}

pub fn authorize_files_scope(
    db: &Database,
    scope: &str,
    authorize: bool,
) -> Result<TrafficOptimizerConfig, String> {
    let clean_scope = scope.trim();
    if clean_scope.is_empty() {
        return Err("缺少有效的账号与端点作用域标识".into());
    }
    let mut cfg = read_config(db)?;
    if authorize {
        cfg.authorized_file_scopes.insert(clean_scope.to_owned());
        cfg.files_api_upload = true;
        cfg.remote_files_upload_authorized = true;
    } else {
        cfg.authorized_file_scopes.remove(clean_scope);
        if cfg.authorized_file_scopes.is_empty() {
            cfg.files_api_upload = false;
            cfg.remote_files_upload_authorized = false;
        }
    }
    save_config(db, cfg)
}

pub fn list_capabilities(db: &Database) -> Result<Vec<CapabilityStatusView>, String> {
    let opt = TrafficOptimizer::global();
    opt.load_capabilities_from_db(db)?;
    Ok(opt.capabilities.list_status_views())
}

pub fn set_capability_override(
    db: &Database,
    scope_key: &str,
    capability: &str,
    decision: Option<&str>,
    reason: &str,
) -> Result<Vec<CapabilityStatusView>, String> {
    let cap = CapabilityKind::from_str(capability)
        .ok_or_else(|| format!("不支持的能力类型: {capability}"))?;
    let dec = match decision {
        Some(raw) if !raw.trim().is_empty() => Some(
            ManualDecision::from_str(raw)
                .ok_or_else(|| format!("不支持的手动策略: {raw}（应为 allow 或 deny）"))?,
        ),
        _ => None,
    };
    let opt = TrafficOptimizer::global();
    opt.capabilities
        .set_manual_override(Some(db), scope_key, cap, dec, reason)?;
    Ok(opt.capabilities.list_status_views())
}

pub fn reset_capability(
    db: &Database,
    scope_key: &str,
    capability: &str,
    clear_manual: bool,
) -> Result<Vec<CapabilityStatusView>, String> {
    let cap = CapabilityKind::from_str(capability)
        .ok_or_else(|| format!("不支持的能力类型: {capability}"))?;
    let opt = TrafficOptimizer::global();
    opt.capabilities
        .reset_capability(Some(db), scope_key, cap, clear_manual)?;
    Ok(opt.capabilities.list_status_views())
}

#[tauri::command]
pub(super) async fn z_traffic_stats(
    state: State<'_, AppState>,
    days: Option<u8>,
    range: Option<String>,
    app: Option<String>,
) -> Result<Value, String> {
    let db = state.db.clone();
    let resolved_range = range.unwrap_or_else(|| match days.unwrap_or(1) {
        7 => "7d".to_owned(),
        24 => "24h".to_owned(),
        _ => "today".to_owned(),
    });
    let app = app.unwrap_or_default();
    tokio::task::spawn_blocking(move || query_stats_range(&db, &resolved_range, &app))
        .await
        .map_err(|e| e.to_string())?
}

#[tauri::command]
pub(super) fn z_reset_all_auto_capabilities(state: State<'_, AppState>) -> Result<Value, String> {
    let (cleared, items) = reset_all_auto_capabilities(&state.db)?;
    Ok(json!({
        "clearedAutoRecords": cleared,
        "items": items,
        "manualOverridesPreserved": true,
        "notice": format!("已重置 {cleared} 条自动兼容性记录与冷却状态，用户手动允许/禁用策略已完整保留。"),
    }))
}

#[tauri::command]
pub(super) fn z_authorize_files_scope(
    state: State<'_, AppState>,
    scope: String,
    authorize: bool,
) -> Result<TrafficOptimizerConfig, String> {
    authorize_files_scope(&state.db, &scope, authorize)
}

#[tauri::command]
pub(super) async fn z_preview_image_optimization(
    state: State<'_, AppState>,
    data_url: Option<String>,
    mode: Option<String>,
    allow_resize: Option<bool>,
    max_image_edge: Option<u32>,
    allow_lossy: Option<bool>,
    jpeg_quality: Option<u8>,
) -> Result<ImageOptimizationPreview, String> {
    let mut cfg = read_config(&state.db)?;
    if let Some(m) = mode.as_deref() {
        cfg.mode = match m.trim().to_ascii_lowercase().as_str() {
            "raw" => TrafficMode::Raw,
            "smart" => TrafficMode::Smart,
            "data_saver" => TrafficMode::DataSaver,
            "custom" => TrafficMode::Custom,
            _ => cfg.mode,
        };
    }
    if let Some(v) = allow_resize {
        cfg.allow_resize = v;
    }
    if let Some(v) = max_image_edge {
        cfg.max_image_edge = v;
    }
    if let Some(v) = allow_lossy {
        cfg.allow_lossy_compression = v;
    }
    if let Some(v) = jpeg_quality {
        cfg.jpeg_quality = v;
    }
    let policy = cfg.sanitized().effective();
    tokio::task::spawn_blocking(move || preview_image_optimization(data_url.as_deref(), &policy))
        .await
        .map_err(|e| e.to_string())?
}

#[tauri::command]
pub(super) async fn z_export_traffic_diagnostics(
    state: State<'_, AppState>,
    range: Option<String>,
    app: Option<String>,
) -> Result<Value, String> {
    let db = state.db.clone();
    let range = range.unwrap_or_else(|| "24h".to_owned());
    let app = app.unwrap_or_default();
    tokio::task::spawn_blocking(move || export_sanitized_diagnostics(&db, &range, &app))
        .await
        .map_err(|e| e.to_string())?
}

#[tauri::command]
pub(super) fn z_traffic_config(
    state: State<'_, AppState>,
    config: Option<TrafficOptimizerConfig>,
) -> Result<TrafficOptimizerConfig, String> {
    if let Some(next) = config {
        save_config(&state.db, next)
    } else {
        let cfg = read_config(&state.db)?;
        TrafficOptimizer::global().set_config(cfg.clone());
        Ok(cfg)
    }
}

#[tauri::command]
pub(super) fn z_traffic_capabilities(state: State<'_, AppState>) -> Result<Value, String> {
    let items = list_capabilities(&state.db)?;
    Ok(json!({
        "items": items,
        "remoteFilesRetentionNotice": REMOTE_FILES_RETENTION_NOTICE,
    }))
}

#[tauri::command]
pub(super) fn z_set_traffic_capability_override(
    state: State<'_, AppState>,
    scope_key: String,
    capability: String,
    decision: Option<String>,
    reason: Option<String>,
) -> Result<Value, String> {
    let items = set_capability_override(
        &state.db,
        &scope_key,
        &capability,
        decision.as_deref(),
        reason.as_deref().unwrap_or("用户手动设置"),
    )?;
    Ok(json!({ "items": items }))
}

#[tauri::command]
pub(super) fn z_reset_traffic_capability(
    state: State<'_, AppState>,
    scope_key: String,
    capability: String,
    clear_manual: Option<bool>,
) -> Result<Value, String> {
    let items = reset_capability(
        &state.db,
        &scope_key,
        &capability,
        clear_manual.unwrap_or(false),
    )?;
    Ok(json!({ "items": items }))
}

#[tauri::command]
pub(super) fn z_clear_traffic_cache() -> Result<Value, String> {
    let opt = TrafficOptimizer::global();
    // 仅清理本地内存图片/会话/本地文件映射缓存；绝不清空 SQLite 手动能力覆盖，绝不宣称远端文件已删除
    opt.clear_local_caches();
    if let Ok(mut guard) = ALERTS.lock() {
        guard.last_notified.clear();
        guard.recent_alerts.clear();
    }
    Ok(json!({
        "cache": opt.cache_snapshot(),
        "remoteFilesDeleted": false,
        "notice": "仅清理了本地图片、会话链与本地文件映射缓存；用户手动兼容性策略已保留，远端供应商服务器上的文件不会被删除。",
    }))
}

#[tauri::command]
pub(super) fn z_clear_traffic_logs(state: State<'_, AppState>) -> Result<(), String> {
    ensure_schema(&state.db)?;
    let mut conn = crate::database::lock_conn!(state.db.conn);
    let tx = conn.transaction().map_err(|e| e.to_string())?;
    tx.execute("DELETE FROM zrouter_traffic_attempts", [])
        .map_err(|e| e.to_string())?;
    tx.execute("DELETE FROM zrouter_traffic_logs", [])
        .map_err(|e| e.to_string())?;
    tx.commit().map_err(|e| e.to_string())?;
    Ok(())
}

#[allow(dead_code)]
pub fn outcome_from_status(status_code: u16) -> RequestOutcome {
    if (200..300).contains(&status_code) {
        RequestOutcome::Succeeded
    } else {
        RequestOutcome::Failed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proxy::traffic_optimizer::stats::{AttemptKind, TrafficAttemptRecord};

    fn make_record(
        id: &str,
        created_at: i64,
        app: &str,
        raw: u64,
        wire: u64,
        outcome: RequestOutcome,
        diag: &str,
    ) -> TrafficLogRecord {
        let ok = outcome == RequestOutcome::Succeeded;
        let net_saved = if ok { raw as i64 - wire as i64 } else { 0 };
        let failed = if ok { 0 } else { wire };
        TrafficLogRecord {
            request_id: id.to_owned(),
            created_at,
            app_type: app.to_owned(),
            provider_id: "p-test".into(),
            provider_name: "Test Line".into(),
            model: "gpt-5.3-codex".into(),
            session_id: "raw-secret-session-name-123".into(),
            protocol: "openai_responses".into(),
            status_code: if ok { 200 } else { 502 },
            outcome,
            raw_request_bytes: raw,
            optimized_request_bytes: wire,
            prepared_upload_bytes: wire,
            wire_request_bytes: wire,
            files_upload_bytes: 0,
            retry_extra_bytes: 0,
            total_upload_bytes: wire,
            confirmed_upload_bytes: wire,
            estimated_upload_bytes: 0,
            upload_certainty: UploadCertainty::Confirmed,
            failed_upload_bytes: failed,
            retry_count: 0,
            response_bytes: 512,
            image_count: 0,
            duplicate_image_count: 0,
            raw_image_bytes: 0,
            duplicate_image_bytes: 0,
            optimized_image_bytes: 0,
            optimization_mode: "smart".into(),
            incremental_used: false,
            files_api_used: false,
            wire_encoding: "gzip".into(),
            cache_hits: 0,
            net_saved_bytes: net_saved,
            saved_bytes: net_saved.max(0) as u64,
            partial_estimated: false,
            failure_stage: if ok {
                FailureStage::None
            } else {
                FailureStage::UpstreamHttp
            },
            error_source: if ok {
                ErrorSource::None
            } else {
                ErrorSource::UpstreamHttp
            },
            error_class: if ok {
                "".into()
            } else {
                "upstream_http_5xx".into()
            },
            diagnostics_json: diag.to_owned(),
            latency_ms: 42,
            ttfb_ms: Some(10),
            first_token_ms: Some(12),
            connect_ms: Some(4),
            upload_ms: Some(2),
            attempts: vec![TrafficAttemptRecord {
                request_id: id.to_owned(),
                attempt_index: 1,
                kind: AttemptKind::Primary,
                provider_id: "p-test".into(),
                status_code: if ok { 200 } else { 502 },
                prepared_upload_bytes: wire,
                wire_upload_bytes: wire,
                delivered_upload_bytes: Some(wire),
                wire_download_bytes: 512,
                wire_encoding: "gzip".into(),
                upload_certainty: UploadCertainty::Confirmed,
                failure_stage: if ok {
                    FailureStage::None
                } else {
                    FailureStage::UpstreamHttp
                },
                error_source: if ok {
                    ErrorSource::None
                } else {
                    ErrorSource::UpstreamHttp
                },
                is_estimated: false,
                error_class: if ok { "".into() } else { "transient_gateway".into() },
                error_summary: if ok {
                    "".into()
                } else {
                    "HTTP 502: bad gateway (sk-secret-leak-xyz resp_abc1234567890123)".into()
                },
                connect_ms: Some(4),
                upload_ms: Some(2),
                ttfb_ms: Some(10),
                created_at,
            }],
        }
    }

    #[test]
    fn ranges_cross_midnight_empty_negative_savings_and_filtered_totals() {
        let db = Database::memory().unwrap();
        ensure_schema(&db).unwrap();

        // 1. 空数据验证
        let empty = query_stats_range(&db, "today", "").unwrap();
        assert_eq!(empty["summary"]["requests"].as_u64(), Some(0));
        assert!(empty["summary"]["savedRatio"].is_null());
        assert_eq!(empty["summary"]["savedRatioDisplay"].as_str(), Some("不适用"));

        let now = chrono::Utc::now().timestamp();
        let today_start: i64 = db
            .conn
            .lock()
            .unwrap()
            .query_row("SELECT unixepoch(date('now','localtime'),'utc')", [], |r| {
                r.get(0)
            })
            .unwrap();
        // 跨午夜：本地午夜前 15 分钟（属于 24h & 7d，但不属于 today）
        let before_midnight = today_start - 900;
        let three_days_ago = today_start - 3 * 86_400 + 3600;

        // 今日 1 条负收益记录（原始 1000，实传 1500 -> 净节省 -500）
        insert_record(
            &db,
            &make_record("r-today-neg", now - 30, "codex", 1000, 1500, RequestOutcome::Succeeded, ""),
        )
        .unwrap();
        // 今日另一客户端 Claude 记录
        insert_record(
            &db,
            &make_record("r-today-claude", now - 20, "claude", 4000, 1000, RequestOutcome::Succeeded, ""),
        )
        .unwrap();
        // 午夜前 15 分钟记录（仅在 24h 与 7d 中出现）
        insert_record(
            &db,
            &make_record("r-pre-mid", before_midnight, "codex", 5000, 1000, RequestOutcome::Succeeded, ""),
        )
        .unwrap();
        // 3 天前记录（仅在 7d 中出现）
        insert_record(
            &db,
            &make_record("r-3d", three_days_ago, "codex", 8000, 2000, RequestOutcome::Succeeded, ""),
        )
        .unwrap();

        // Today + codex 筛选：只有负收益那条
        let today_codex = query_stats_range(&db, "today", "codex").unwrap();
        assert_eq!(today_codex["summary"]["requests"].as_u64(), Some(1));
        assert_eq!(today_codex["summary"]["netSavedBytes"].as_i64(), Some(-500));
        assert_eq!(today_codex["summary"]["savedRatioDisplay"].as_str(), Some("-50.0%"));

        // Today 全部应用：合计 2 条，netSaved = -500 + 3000 = +2500
        let today_all = query_stats_range(&db, "today", "").unwrap();
        assert_eq!(today_all["summary"]["requests"].as_u64(), Some(2));
        assert_eq!(today_all["summary"]["netSavedBytes"].as_i64(), Some(2500));

        // 滚动 24h + codex：当 now - before_midnight <= 86400 时包含午夜前记录
        let rolling_24h = query_stats_range(&db, "24h", "codex").unwrap();
        let expected_24h = if now - before_midnight <= 86_400 { 2 } else { 1 };
        assert_eq!(rolling_24h["summary"]["requests"].as_u64(), Some(expected_24h));

        // 7 天 + codex：包含全部 3 条 codex 记录
        let week_codex = query_stats_range(&db, "7d", "codex").unwrap();
        assert_eq!(week_codex["summary"]["requests"].as_u64(), Some(3));
        assert_eq!(week_codex["summary"]["netSavedBytes"].as_i64(), Some(-500 + 4000 + 6000));
    }

    #[test]
    fn log_pruning_orphan_cleanup_concurrent_rw_and_sanitized_export() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("traffic-prune.db");
        let db = Arc::new(Database::open_file_for_test(&db_path).unwrap());
        ensure_schema(&db).unwrap();

        let now = chrono::Utc::now().timestamp();
        // 写入 1 条 45 天前的过期记录 + 5 条当前记录（含敏感串用于验证脱敏导出）
        insert_record(
            &db,
            &make_record("old-45d", now - 45 * 86_400, "codex", 1000, 800, RequestOutcome::Succeeded, ""),
        )
        .unwrap();
        for i in 0..5 {
            let diag = r#"[{"stage":"primary","status_code":502,"error_class":"transient_gateway","summary":"HTTP 502 sk-supersecret1234567890 resp_deadbeef1234567890"}]"#;
            insert_record(
                &db,
                &make_record(
                    &format!("cur-{i}"),
                    now - (10 - i),
                    "codex",
                    2000,
                    1000,
                    if i == 4 { RequestOutcome::Failed } else { RequestOutcome::Succeeded },
                    diag,
                ),
            )
            .unwrap();
        }

        // 1. 裁剪保留 30 天、最多 3 条 -> 删除 old-45d 及最早 2 条，剩余 3 条，且孤儿 attempts 同步清净
        let removed = prune_old_logs(&db, 30, 3).unwrap();
        assert_eq!(removed, 3);
        {
            let conn = db.conn.lock().unwrap();
            let logs_left: i64 = conn
                .query_row("SELECT COUNT(*) FROM zrouter_traffic_logs", [], |r| r.get(0))
                .unwrap();
            let attempts_left: i64 = conn
                .query_row("SELECT COUNT(*) FROM zrouter_traffic_attempts", [], |r| r.get(0))
                .unwrap();
            assert_eq!(logs_left, 3);
            assert_eq!(attempts_left, 3, "orphan traffic_attempts must be pruned together with logs");
        }

        // 2. 脱敏诊断导出不得泄露任何 API Key、原始 session_id 或完整 response_id
        let export = export_sanitized_diagnostics(&db, "24h", "").unwrap();
        let export_str = serde_json::to_string(&export).unwrap();
        assert!(!export_str.contains("sk-supersecret1234567890"));
        assert!(!export_str.contains("sk-secret-leak-xyz"));
        assert!(!export_str.contains("resp_deadbeef1234567890"));
        assert!(!export_str.contains("resp_abc1234567890123"));
        assert!(!export_str.contains("raw-secret-session-name-123"));
        assert_eq!(export["sanitized"].as_bool(), Some(true));

        // 3. 并发读写测试（多线程同时写日志与查统计，验证无死锁无损坏）
        let mut handles = Vec::new();
        for t in 0..4 {
            let db_c = db.clone();
            handles.push(std::thread::spawn(move || {
                for j in 0..5 {
                    let rec = make_record(
                        &format!("conc-{t}-{j}"),
                        now,
                        "codex",
                        1500,
                        700,
                        RequestOutcome::Succeeded,
                        "",
                    );
                    insert_record(&db_c, &rec).unwrap();
                    let _ = query_stats_range(&db_c, "24h", "codex").unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let final_stats = query_stats_range(&db, "24h", "codex").unwrap();
        assert_eq!(final_stats["summary"]["requests"].as_u64(), Some(23));
    }

    #[test]
    fn reset_auto_capabilities_preserves_manual_denies_and_files_scope_persists() {
        let db = Database::memory().unwrap();
        ensure_schema(&db).unwrap();
        let reg = CapabilityRegistry::default();
        reg.set_manual_override(
            Some(&db),
            "p1|https://gw.test|/v1|acct1|openai_responses|m1",
            CapabilityKind::IncrementalContext,
            Some(ManualDecision::Deny),
            "manual deny",
        )
        .unwrap();
        reg.mark_auto_cooldown(
            Some(&db),
            "p1|https://gw.test|/v1|acct1|openai_responses|m1",
            CapabilityKind::Gzip,
            Some(502),
            "HTTP 502",
            Some(60),
        );
        let cleared = reg.reset_all_auto(Some(&db)).unwrap();
        assert!(cleared >= 1);
        let views = reg.list_status_views();
        // 手动禁用项必须完好保留，自动冷却记录必须已清除
        assert!(views
            .iter()
            .any(|v| v.capability == CapabilityKind::IncrementalContext && v.manual_override.is_some()));
        assert!(!views
            .iter()
            .any(|v| v.capability == CapabilityKind::Gzip && v.auto_state.is_some()));

        // 验证按账号作用域授权远端 /v1/files 持久化并在撤销后关闭
        let cfg1 = authorize_files_scope(&db, "p1|https://gw.test|/v1|acct1", true).unwrap();
        assert!(cfg1.is_files_upload_authorized_for_scope("p1|https://gw.test|/v1|acct1"));
        let reloaded = read_config(&db).unwrap();
        assert!(reloaded.is_files_upload_authorized_for_scope("p1|https://gw.test|/v1|acct1"));
        let cfg2 = authorize_files_scope(&db, "p1|https://gw.test|/v1|acct1", false).unwrap();
        assert!(!cfg2.is_files_upload_authorized_for_scope("p1|https://gw.test|/v1|acct1"));
    }
}
