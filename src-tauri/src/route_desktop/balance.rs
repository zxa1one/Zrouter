use super::{client, monitor::load_line, Line, CLIENTS, DIRECT_BACKUP, LIFECYCLE};
use crate::{AppState, AppType, Database, Provider};
use futures::{stream, StreamExt};
use rusqlite::{params, OptionalExtension};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, str::FromStr, time::Duration};
use tauri::State;
use url::Url;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    OneApi,
    NewApi,
    Custom,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Config {
    pub kind: Kind,
    pub path: String,
    pub pointer: String,
    pub currency: String,
    pub units_per_display: String,
    pub low: String,
    pub seconds: u32,
}

fn decimal(text: &str) -> Option<Decimal> {
    Decimal::from_str(text.trim())
        .ok()
        .or_else(|| Decimal::from_scientific(text.trim()).ok())
}

impl Config {
    pub(super) fn validate(&self) -> Result<(), String> {
        if !(15..=86400).contains(&self.seconds)
            || !matches!(self.currency.len(), 2..=10)
            || !self
                .currency
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric())
            || !decimal(&self.low).is_some_and(|value| value >= Decimal::ZERO)
        {
            return Err("请检查余额币种、低余额阈值和查询间隔（15–86400 秒）。".into());
        }
        if self.kind == Kind::NewApi && !self.currency.eq_ignore_ascii_case("USD") {
            return Err("NewAPI 原生令牌额度以 USD 显示。".into());
        }
        if self.kind == Kind::Custom {
            if !self.path.starts_with('/')
                || self.path.starts_with("//")
                || self
                    .path
                    .chars()
                    .any(|ch| matches!(ch, '\\' | '?' | '#') || ch.is_control())
            {
                return Err("自定义余额路径须为同源路径，如 /api/balance。".into());
            }
            if !self.pointer.starts_with('/')
                || self.pointer.len() > 256
                || !decimal(&self.units_per_display).is_some_and(|value| value > Decimal::ZERO)
            {
                return Err("请填写余额字段的 JSON Pointer 和大于 0 的换算除数。".into());
            }
        }
        Ok(())
    }
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Snapshot {
    remaining: Option<String>,
    unlimited: bool,
    low: bool,
    currency: String,
    checked_at: i64,
    error: Option<String>,
}

pub(super) fn init(db: &Database) -> Result<(), String> {
    let conn = crate::database::lock_conn!(db.conn);
    conn.execute_batch(
        "
        CREATE TABLE IF NOT EXISTS zrouter_balances (
            app_type TEXT NOT NULL, provider_id TEXT NOT NULL,
            remaining TEXT, unlimited INTEGER NOT NULL, checked_at INTEGER NOT NULL, error TEXT,
            PRIMARY KEY(app_type,provider_id)
        );
    ",
    )
    .map_err(|error| error.to_string())
}

pub(super) fn clear(db: &Database, app: &AppType, id: &str) -> Result<(), String> {
    let conn = crate::database::lock_conn!(db.conn);
    conn.execute(
        "DELETE FROM zrouter_balances WHERE app_type=?1 AND provider_id=?2",
        params![app.as_str(), id],
    )
    .map(|_| ())
    .map_err(|error| error.to_string())
}

fn number(value: &Value) -> Option<Decimal> {
    if let Some(text) = value.as_str() {
        decimal(text)
    } else if value.is_number() {
        decimal(&value.to_string())
    } else {
        None
    }
}

fn displayed(
    line: &Config,
    remaining: Option<String>,
    unlimited: bool,
    checked_at: i64,
    error: Option<String>,
) -> Snapshot {
    let low = !unlimited
        && remaining
            .as_deref()
            .and_then(decimal)
            .zip(decimal(&line.low))
            .is_some_and(|(balance, limit)| balance < limit);
    Snapshot {
        remaining,
        unlimited,
        low,
        currency: line.currency.to_ascii_uppercase(),
        checked_at,
        error,
    }
}

pub(super) fn snapshots(
    db: &Database,
) -> Result<BTreeMap<String, BTreeMap<String, Snapshot>>, String> {
    let conn = crate::database::lock_conn!(db.conn);
    let mut stmt = conn
        .prepare(
            "
        SELECT b.app_type,b.provider_id,json_extract(p.meta,'$.zrouter_balance'),
               b.remaining,b.unlimited,b.checked_at,b.error
        FROM zrouter_balances b JOIN providers p ON p.app_type=b.app_type AND p.id=b.provider_id
        WHERE CASE WHEN json_valid(p.meta) THEN json_type(p.meta,'$.zrouter_balance')='object' END
    ",
        )
        .map_err(|error| error.to_string())?;
    let mut result = BTreeMap::<String, BTreeMap<String, Snapshot>>::new();
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get(4)?,
                row.get(5)?,
                row.get(6)?,
            ))
        })
        .map_err(|error| error.to_string())?;
    for row in rows {
        let (app, id, config, remaining, unlimited, at, error) = row.map_err(|e| e.to_string())?;
        if let Ok(config) = serde_json::from_str::<Config>(&config) {
            result
                .entry(app)
                .or_default()
                .insert(id, displayed(&config, remaining, unlimited, at, error));
        }
    }
    Ok(result)
}

fn gateway_path(base: &Url, suffix: &str) -> String {
    let path = base.path().trim_end_matches('/');
    let root = path
        .strip_suffix("/v1")
        .or_else(|| path.strip_suffix("/v1beta"))
        .unwrap_or(path);
    format!("{root}{suffix}")
}

async fn get(
    http: &reqwest::Client,
    base: &Url,
    path: &str,
    key: &str,
    proxy: &crate::proxy::types::GlobalProxyConfig,
) -> Result<Value, String> {
    let mut url = base.clone();
    url.set_path(path);
    crate::proxy::upstream_guard::reject_self_forwarding(
        url.as_str(),
        &proxy.listen_address,
        proxy.listen_port,
    )
    .await
    .map_err(|_| "余额地址指向 Zrouter 自身。")?;
    let mut req = http.get(url);
    if !key.is_empty() {
        req = req.bearer_auth(key);
    }
    let mut response = req.send().await.map_err(|_| "余额查询连接失败。")?;
    if !response.status().is_success() {
        return Err(format!(
            "查询余额返回 HTTP {}。",
            response.status().as_u16()
        ));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| "读取余额响应失败。")? {
        if bytes.len() + chunk.len() > 1_048_576 {
            return Err("余额响应超出 1 MB。".into());
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes).map_err(|_| "余额响应不是有效 JSON。".into())
}

async fn query(
    line: &Line,
    config: &Config,
    proxy: &crate::proxy::types::GlobalProxyConfig,
) -> Result<(Decimal, bool), String> {
    config.validate()?;
    let base = Url::parse(&line.endpoint).map_err(|_| "线路 Base URL 无效。")?;
    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|_| "无法创建余额查询客户端。")?;
    match config.kind {
        Kind::OneApi => {
            let path = gateway_path(&base, "/v1/dashboard/billing/subscription");
            let sub = get(&http, &base, &path, &line.key, proxy).await?;
            let limit = sub
                .get("soft_limit_usd")
                .and_then(number)
                .or_else(|| sub.get("hard_limit_usd").and_then(number))
                .ok_or("中转站未返回兼容的计费额度。")?;
            if limit == Decimal::from(100_000_000) {
                return Ok((Decimal::ZERO, true));
            }
            let path = gateway_path(&base, "/v1/dashboard/billing/usage");
            let usage = get(&http, &base, &path, &line.key, proxy).await?;
            let cents = usage
                .get("total_usage")
                .and_then(number)
                .ok_or("中转站未返回兼容的已用额度。")?;
            let remaining = limit
                .checked_sub(cents / Decimal::from(100))
                .ok_or("余额数值超出范围。")?;
            Ok((remaining, false))
        }
        Kind::NewApi => {
            let path = gateway_path(&base, "/api/usage/token/");
            let token = get(&http, &base, &path, &line.key, proxy).await?;
            let usage = token
                .get("data")
                .filter(|_| token.get("code").and_then(Value::as_bool) == Some(true))
                .ok_or("NewAPI 未返回有效的令牌额度。")?;
            if usage.get("unlimited_quota").and_then(Value::as_bool) == Some(true) {
                return Ok((Decimal::ZERO, true));
            }
            let available = usage
                .get("total_available")
                .and_then(number)
                .ok_or("NewAPI 未返回令牌剩余额度。")?;
            let path = gateway_path(&base, "/api/status");
            let status = get(&http, &base, &path, "", proxy).await?;
            let per_dollar = status
                .pointer("/data/quota_per_unit")
                .and_then(number)
                .filter(|value| *value > Decimal::ZERO)
                .ok_or("NewAPI 未返回有效的额度换算比例。")?;
            Ok((
                available
                    .checked_div(per_dollar)
                    .ok_or("余额数值超出范围。")?,
                false,
            ))
        }
        Kind::Custom => {
            let value = get(&http, &base, &config.path, &line.key, proxy).await?;
            let remaining = value
                .pointer(&config.pointer)
                .and_then(number)
                .ok_or("余额响应中未找到指定的数值字段。")?;
            let units = decimal(&config.units_per_display).ok_or("余额换算除数无效。")?;
            Ok((
                remaining.checked_div(units).ok_or("余额数值超出范围。")?,
                false,
            ))
        }
    }
}

async fn refresh(state: &AppState, app: &AppType, row: Provider) -> Result<(), String> {
    let line = Line::from_provider(app, &row)?;
    let config = line.balance.as_ref().ok_or("请先在线路中配置余额查询。")?;
    let proxy = state.db.get_global_proxy_config().await?;
    let result = query(&line, config, &proxy).await;
    let _lifecycle = LIFECYCLE.lock().await;
    let current = load_line(&state.db, app, &row.id)?;
    if current.settings_config != row.settings_config
        || current.meta.and_then(|meta| meta.zrouter_balance).as_ref() != Some(config)
    {
        return Ok(());
    }
    let now = chrono::Utc::now().timestamp();
    let conn = crate::database::lock_conn!(state.db.conn);
    match result {
        Ok((remaining, unlimited)) => conn.execute("
            INSERT INTO zrouter_balances(app_type,provider_id,remaining,unlimited,checked_at,error)
            VALUES (?1,?2,?3,?4,?5,NULL) ON CONFLICT(app_type,provider_id) DO UPDATE SET
            remaining=excluded.remaining, unlimited=excluded.unlimited, checked_at=excluded.checked_at,error=NULL
        ", params![app.as_str(), row.id, (!unlimited).then(|| remaining.normalize().to_string()), unlimited, now]),
        Err(error) => conn.execute("
            INSERT INTO zrouter_balances(app_type,provider_id,remaining,unlimited,checked_at,error)
            VALUES (?1,?2,NULL,0,?3,?4) ON CONFLICT(app_type,provider_id) DO UPDATE SET
            checked_at=excluded.checked_at,error=excluded.error
        ", params![app.as_str(), row.id, now, error]),
    }.map(|_| ()).map_err(|error| error.to_string())
}

#[tauri::command]
pub(super) async fn z_refresh_balance(
    state: State<'_, AppState>,
    app: String,
    id: String,
) -> Result<(), String> {
    let app = client(&app)?;
    let row = load_line(&state.db, &app, &id)?;
    refresh(&state, &app, row).await
}

fn last_check(db: &Database, app: &AppType, id: &str) -> Result<Option<i64>, String> {
    let conn = crate::database::lock_conn!(db.conn);
    conn.query_row(
        "SELECT checked_at FROM zrouter_balances WHERE app_type=?1 AND provider_id=?2",
        params![app.as_str(), id],
        |row| row.get(0),
    )
    .optional()
    .map_err(|error| error.to_string())
}

pub(super) fn start(state: AppState) {
    tauri::async_runtime::spawn(async move {
        let mut timer = tokio::time::interval(Duration::from_secs(8));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            timer.tick().await;
            let now = chrono::Utc::now().timestamp();
            let mut work = Vec::new();
            for app in CLIENTS {
                if let Ok(lines) = state.db.get_all_providers(&app) {
                    for row in lines.into_values().filter(|row| row.id != DIRECT_BACKUP) {
                        if let Some(config) = row
                            .meta
                            .as_ref()
                            .and_then(|meta| meta.zrouter_balance.as_ref())
                        {
                            if last_check(&state.db, &app, &row.id)
                                .ok()
                                .flatten()
                                .is_none_or(|at| at > now || now - at >= i64::from(config.seconds))
                            {
                                work.push((app.clone(), row));
                            }
                        }
                    }
                }
            }
            stream::iter(work)
                .map(|(app, row)| {
                    let state = &state;
                    async move {
                        if let Err(error) = refresh(state, &app, row).await {
                            log::debug!("余额刷新已跳过: {error}");
                        }
                    }
                })
                .buffer_unordered(4)
                .collect::<Vec<_>>()
                .await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{http::HeaderMap, routing::get, Json, Router};
    use serde_json::json;

    #[tokio::test]
    async fn queries_one_api_new_api_and_custom_paths_with_the_line_key() {
        let mock = Router::new()
            .route(
                "/gateway/v1/dashboard/billing/subscription",
                get(|headers: HeaderMap| async move {
                    assert_eq!(headers["authorization"], "Bearer fixture-key");
                    Json(json!({"soft_limit_usd": 10}))
                }),
            )
            .route(
                "/gateway/v1/dashboard/billing/usage",
                get(|| async { Json(json!({"total_usage": 247})) }),
            )
            .route(
                "/gateway/api/usage/token/",
                get(|headers: HeaderMap| async move {
                    assert_eq!(headers["authorization"], "Bearer fixture-key");
                    Json(json!({"code":true,"data":{"total_available":3_765_000,"unlimited_quota":false}}))
                }),
            )
            .route(
                "/gateway/api/status",
                get(|headers: HeaderMap| async move {
                    assert!(!headers.contains_key("authorization"));
                    Json(json!({"success":true,"data":{"quota_per_unit":500_000}}))
                }),
            )
            .route(
                "/api/credits",
                get(|headers: HeaderMap| async move {
                    assert_eq!(headers["authorization"], "Bearer fixture-key");
                    Json(json!({"data":{"remaining_quota":"34500"}}))
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/gateway/v1", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
        let line = Line {
            id: None,
            name: "fixture".into(),
            endpoint,
            format: "openai_chat".into(),
            model: "fixture".into(),
            models: vec![],
            auth: "bearer".into(),
            timeout: None,
            mappings: Default::default(),
            pricing: None,
            balance: None,
            priority: None,
            backup: false,
            key: "fixture-key".into(),
        };
        let mut config = Config {
            kind: Kind::OneApi,
            path: String::new(),
            pointer: String::new(),
            currency: "USD".into(),
            units_per_display: "1".into(),
            low: "8".into(),
            seconds: 120,
        };
        let proxy = crate::proxy::types::GlobalProxyConfig {
            proxy_enabled: false,
            listen_address: "127.0.0.1".into(),
            listen_port: 15721,
            enable_logging: true,
        };
        let (remaining, unlimited) = query(&line, &config, &proxy).await.unwrap();
        assert_eq!(remaining, Decimal::new(753, 2));
        assert!(!unlimited);
        assert!(displayed(&config, Some(remaining.to_string()), unlimited, 0, None).low);
        config.kind = Kind::NewApi;
        let (remaining, unlimited) = query(&line, &config, &proxy).await.unwrap();
        assert_eq!(remaining, Decimal::new(753, 2));
        assert!(!unlimited);
        config.kind = Kind::Custom;
        config.path = "/api/credits".into();
        config.pointer = "/data/remaining_quota".into();
        config.units_per_display = "1000".into();
        let (remaining, _) = query(&line, &config, &proxy).await.unwrap();
        assert_eq!(remaining, Decimal::new(345, 1));
        config.path = "//other.invalid/credits".into();
        assert!(config.validate().is_err());
        task.abort();
    }
}
