use crate::database::{lock_conn, Database};
use crate::error::AppError;
use crate::proxy::server::ProxyState;
use axum::{
    extract::{Request, State},
    http::{header, Method, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use rusqlite::{params, Connection, OptionalExtension};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::str::FromStr;

pub(super) const CONFIG_KEY: &str = "zrouter.budget";
const MINUTE_MS: i64 = 60_000;

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct Limits {
    daily_usd: Option<String>,
    requests_per_minute: Option<u32>,
}

// 透明传输不能按请求计费或限速。只要设置了限额就保留 HTTP 路径。
pub(crate) fn unlimited(db: &Database) -> bool {
    match db.get_setting(CONFIG_KEY) {
        Ok(None) => true,
        Ok(Some(raw)) => serde_json::from_str::<Limits>(&raw)
            .is_ok_and(|v| v.daily_usd.is_none() && v.requests_per_minute.is_none()),
        Err(_) => false,
    }
}

impl Limits {
    pub(super) fn validate(&self) -> Result<(), String> {
        if let Some(raw) = &self.daily_usd {
            match Decimal::from_str(raw) {
                Ok(amount)
                    if amount > Decimal::ZERO
                        && amount <= Decimal::from(1_000_000)
                        && amount.scale() <= 6 => {}
                _ => return Err("单日上限须为大于 0 的美元金额，最多保留 6 位小数。".into()),
            }
        }
        if self
            .requests_per_minute
            .is_some_and(|limit| !(1..=100_000).contains(&limit))
        {
            return Err("每分钟上限须为 1–100,000 次。".into());
        }
        Ok(())
    }

    pub(super) fn save(&self, db: &Database) -> Result<(), AppError> {
        db.set_setting(
            CONFIG_KEY,
            &serde_json::to_string(self).map_err(|source| AppError::JsonSerialize { source })?,
        )
    }

    fn read(conn: &Connection) -> Result<Self, AppError> {
        let raw: Option<String> = conn
            .query_row(
                "SELECT value FROM settings WHERE key = ?1",
                [CONFIG_KEY],
                |row| row.get(0),
            )
            .optional()
            .map_err(database_error)?;
        raw.as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map(Option::unwrap_or_default)
            .map_err(|source| AppError::JsonSerialize { source })
    }
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum Reason {
    DailySpend,
    RequestRate,
}

impl Reason {
    fn code(self) -> &'static str {
        match self {
            Self::DailySpend => "zrouter_daily_budget",
            Self::RequestRate => "zrouter_request_rate",
        }
    }

    fn message(self) -> &'static str {
        match self {
            Self::DailySpend => "Zrouter 已暂停转发：今日已核算费用达到上限。限额在当地午夜重置，可在「服务设置」调整。",
            Self::RequestRate => "Zrouter 已暂停转发：过去 60 秒的请求数达到上限。请稍后重试。",
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Block {
    reason: Reason,
    message: &'static str,
    until_ms: i64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Status {
    limits: Limits,
    pub(super) spent_usd: String,
    requests_last_minute: u32,
    pub(super) blocked: Option<Block>,
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn database_error(error: rusqlite::Error) -> AppError {
    AppError::Database(error.to_string())
}

fn local_day(conn: &Connection, timestamp: i64) -> Result<String, AppError> {
    conn.query_row(
        "SELECT date(?1, 'unixepoch', 'localtime')",
        [timestamp],
        |row| row.get(0),
    )
    .map_err(database_error)
}

fn spent_on(conn: &Connection, day: &str) -> Result<Decimal, AppError> {
    let total: Option<String> = conn
        .query_row(
            "SELECT total_usd FROM zrouter_budget_days WHERE day = ?1",
            [day],
            |row| row.get(0),
        )
        .optional()
        .map_err(database_error)?;
    total
        .map(|total| {
            Decimal::from_str(&total).map_err(|error| AppError::Database(error.to_string()))
        })
        .transpose()
        .map(Option::unwrap_or_default)
}

pub(super) fn init(db: &Database) -> Result<(), AppError> {
    let mut conn = lock_conn!(db.conn);
    let tx = conn.transaction().map_err(database_error)?;
    tx.execute_batch("
        CREATE TABLE IF NOT EXISTS zrouter_budget_days (
            day TEXT PRIMARY KEY, total_usd TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS zrouter_budget_charges (
            request_id TEXT PRIMARY KEY, day TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS zrouter_budget_charge_day ON zrouter_budget_charges(day);
        CREATE TABLE IF NOT EXISTS zrouter_budget_requests (
            id INTEGER PRIMARY KEY, accepted_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS zrouter_budget_request_time ON zrouter_budget_requests(accepted_ms);
        CREATE TABLE IF NOT EXISTS zrouter_budget_alerts (
            code TEXT PRIMARY KEY, until_ms INTEGER NOT NULL
        );
    ").map_err(database_error)?;
    // Preserve today's spend when upgrading from installations that only kept request logs.
    let seeded = tx
        .execute(
            "INSERT OR IGNORE INTO settings (key, value) VALUES ('zrouter.budget.seeded', '1')",
            [],
        )
        .map_err(database_error)?;
    if seeded > 0 {
        let now = now_ms().div_euclid(1000);
        let mut stmt = tx
            .prepare(
                "
            SELECT request_id, created_at, total_cost_usd FROM proxy_request_logs
            WHERE created_at >= unixepoch(date(?1,'unixepoch','localtime'),'utc')
              AND app_type IN ('claude','codex','gemini')
              AND COALESCE(data_source,'proxy')='proxy' AND CAST(total_cost_usd AS REAL)>0
        ",
            )
            .map_err(database_error)?;
        let rows = stmt
            .query_map([now], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })
            .map_err(database_error)?;
        for row in rows {
            let (id, at, amount) = row.map_err(database_error)?;
            if let Ok(amount) = Decimal::from_str(&amount) {
                charge(&tx, &id, at, amount)?;
            }
        }
    }
    tx.commit().map_err(database_error)
}

/// Log and settled charge are committed in the same SQLite transaction.
pub(crate) fn charge(
    conn: &Connection,
    request_id: &str,
    at: i64,
    cost: Decimal,
) -> Result<(), AppError> {
    if cost <= Decimal::ZERO {
        return Ok(());
    }
    let day = local_day(conn, at)?;
    let inserted = conn
        .execute(
            "INSERT OR IGNORE INTO zrouter_budget_charges(request_id, day) VALUES (?1, ?2)",
            params![request_id, day],
        )
        .map_err(database_error)?;
    if inserted > 0 {
        let prior = spent_on(conn, &day)?;
        let total = prior
            .checked_add(cost)
            .ok_or_else(|| AppError::Database("Zrouter daily spend overflow".into()))?;
        conn.execute(
            "INSERT INTO zrouter_budget_days(day,total_usd) VALUES (?1,?2)
             ON CONFLICT(day) DO UPDATE SET total_usd=excluded.total_usd",
            params![day, total.normalize().to_string()],
        )
        .map_err(database_error)?;
        if prior.is_zero() {
            conn.execute(
                "DELETE FROM zrouter_budget_charges WHERE day < date(?1,'-8 days')",
                [&day],
            )
            .map_err(database_error)?;
        }
    }
    Ok(())
}

fn status_at(conn: &Connection, now: i64) -> Result<Status, AppError> {
    let limits = Limits::read(conn)?;
    let today = local_day(conn, now.div_euclid(1000))?;
    let spent = spent_on(conn, &today)?;
    let (count, oldest): (u32, Option<i64>) = conn
        .query_row(
            "SELECT COUNT(*), MIN(accepted_ms) FROM zrouter_budget_requests WHERE accepted_ms > ?1",
            [now - MINUTE_MS],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(database_error)?;
    let blocked = if limits
        .daily_usd
        .as_deref()
        .and_then(|raw| Decimal::from_str(raw).ok())
        .is_some_and(|limit| spent >= limit)
    {
        let next_midnight = conn
            .query_row(
                "SELECT unixepoch(date(?1,'+1 day'),'utc') * 1000",
                [&today],
                |row| row.get(0),
            )
            .map_err(database_error)?;
        Some((Reason::DailySpend, next_midnight))
    } else if limits
        .requests_per_minute
        .is_some_and(|limit| count >= limit)
    {
        // When lowered mid-window, more than one request can need to expire.
        let limit = limits.requests_per_minute.unwrap_or(1);
        let earliest = if count == limit {
            oldest.unwrap_or(now)
        } else {
            conn.query_row(
                "SELECT accepted_ms FROM zrouter_budget_requests WHERE accepted_ms > ?1
                 ORDER BY accepted_ms LIMIT 1 OFFSET ?2",
                params![now - MINUTE_MS, count - limit],
                |row| row.get(0),
            )
            .map_err(database_error)?
        };
        Some((Reason::RequestRate, earliest + MINUTE_MS))
    } else {
        None
    };
    Ok(Status {
        limits,
        spent_usd: spent.normalize().to_string(),
        requests_last_minute: count,
        blocked: blocked.map(|(reason, until_ms)| Block {
            reason,
            message: reason.message(),
            until_ms,
        }),
    })
}

pub(super) fn status(db: &Database) -> Result<Status, AppError> {
    let conn = lock_conn!(db.conn);
    status_at(&conn, now_ms())
}

fn admit(db: &Database, now: i64) -> Result<Option<(Block, bool)>, AppError> {
    let mut conn = lock_conn!(db.conn);
    let tx = conn.transaction().map_err(database_error)?;
    tx.execute(
        "DELETE FROM zrouter_budget_requests WHERE accepted_ms <= ?1",
        [now - MINUTE_MS],
    )
    .map_err(database_error)?;

    let denied = if let Some(block) = status_at(&tx, now)?.blocked {
        let notify = tx
            .execute(
                "INSERT INTO zrouter_budget_alerts(code,until_ms) VALUES (?1,?2)
             ON CONFLICT(code) DO UPDATE SET until_ms=excluded.until_ms
             WHERE zrouter_budget_alerts.until_ms <= ?3",
                params![block.reason.code(), block.until_ms, now],
            )
            .map_err(database_error)?
            > 0;
        Some((block, notify))
    } else {
        tx.execute(
            "INSERT INTO zrouter_budget_requests(accepted_ms) VALUES (?1)",
            [now],
        )
        .map_err(database_error)?;
        None
    };
    tx.commit().map_err(database_error)?;
    Ok(denied)
}

pub(crate) async fn enforce(
    State(state): State<ProxyState>,
    request: Request,
    next: Next,
) -> Response {
    if request.method() != Method::POST {
        return next.run(request).await;
    }
    let admission = state
        .db
        .run_blocking(|db| {
            if !db.get_bool_flag("zrouter.upgraded")? {
                return Ok(None);
            }
            admit(db, now_ms())
        })
        .await;
    match admission {
        Ok(None) => super::diagnostics::observe(request, next).await,
        Ok(Some((block, notify))) => {
            if notify {
                if let Some(handle) = &state.app_handle {
                    use tauri::Emitter;
                    let _ = handle.emit("zrouter-budget", &block);
                    let handle = handle.clone();
                    let message = block.message;
                    tokio::spawn(async move {
                        if let Err(error) =
                            super::notification::send(&handle, "Zrouter · 安全限额保护", message)
                                .await
                        {
                            log::warn!("Zrouter 系统通知发送失败: {error}");
                        }
                    });
                }
            }
            let wait = ((block.until_ms - now_ms()).max(1) + 999) / 1000;
            let mut reply = (
                StatusCode::TOO_MANY_REQUESTS,
                Json(json!({
                    "type": "error",
                    "error": { "type": "rate_limit_error", "status": "RESOURCE_EXHAUSTED",
                               "code": block.reason.code(), "message": block.message }
                })),
            )
                .into_response();
            if let Ok(value) = http::HeaderValue::from_str(&wait.to_string()) {
                reply.headers_mut().insert(header::RETRY_AFTER, value);
            }
            reply
        }
        Err(error) => {
            log::error!("Zrouter 安全限额检查失败: {error}");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"error": {"code":"zrouter_budget_unavailable", "message":"Zrouter 暂时无法读取安全限额。"}})),
            ).into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rate_limit_uses_a_full_rolling_minute_and_daily_limit_resets_at_midnight(
    ) -> Result<(), AppError> {
        let db = Database::memory().unwrap();
        init(&db).unwrap();
        Limits {
            daily_usd: Some("1".into()),
            requests_per_minute: Some(2),
        }
        .save(&db)
        .unwrap();
        let (midnight_ms, threshold) = {
            let conn = lock_conn!(db.conn);
            let midnight_ms: i64 = conn
                .query_row(
                    "SELECT unixepoch(date('now','localtime','+1 day'),'utc') * 1000",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            let threshold = midnight_ms - 180_000;
            (midnight_ms, threshold)
        };
        assert!(admit(&db, threshold).unwrap().is_none());
        assert!(admit(&db, threshold + 15_000).unwrap().is_none());
        let (block, notify) = admit(&db, threshold + 59_999).unwrap().unwrap();
        assert!(matches!(block.reason, Reason::RequestRate));
        assert!(notify);
        assert_eq!(block.until_ms, threshold + 60_000);
        assert!(admit(&db, threshold + 60_000).unwrap().is_none());
        {
            let conn = lock_conn!(db.conn);
            charge(&conn, "cost", midnight_ms / 1000 - 60, Decimal::ONE).unwrap();
            charge(&conn, "cost", midnight_ms / 1000 - 60, Decimal::ONE).unwrap();
        }
        let (block, _) = admit(&db, midnight_ms - 1000).unwrap().unwrap();
        assert!(matches!(block.reason, Reason::DailySpend));
        assert_eq!(block.until_ms, midnight_ms);
        assert!(admit(&db, midnight_ms).unwrap().is_none());
        Ok(())
    }
}
