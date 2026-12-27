//! Only combine cost and tokens from the same upstream bill. The local proxy
//! log can omit requests and uses different input/cache accounting.
use super::{balance::Kind, client, monitor::load_line, upstream, Line};
use crate::{proxy::types::GlobalProxyConfig, AppState};
use chrono::{Days, Local, NaiveDate, TimeZone};
use rust_decimal::Decimal;
use serde::Serialize;
use serde_json::Value;
use std::{collections::BTreeMap, str::FromStr, time::Duration};
use tauri::State;
use url::Url;

const INVALID: &str = "账单字段缺失或数值无效，未计算单价。";
const UNSUPPORTED: &str = "站点未提供可核对的实扣和用量，可导入账单 CSV。";
const EMPTY: &str = "所选时段暂无 Token 用量。";
const MAX_CSV: usize = 16 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct Usage {
    requests: u64,
    tokens: u64,
    output: Option<u64>,
    cached: Option<u64>,
    cost: Decimal,
}

fn add(a: u64, b: u64) -> Result<u64, String> {
    a.checked_add(b)
        .filter(|&n| n <= (1 << 53) - 1)
        .ok_or_else(|| INVALID.into())
}

fn money(s: &str) -> Result<Decimal, String> {
    let raw = s.trim().trim_start_matches('$').trim();
    Decimal::from_str(raw)
        .or_else(|_| Decimal::from_scientific(raw))
        .ok()
        .filter(|n| *n >= Decimal::ZERO)
        .ok_or_else(|| INVALID.into())
}

fn amount(v: &Value) -> Result<Decimal, String> {
    if let Some(s) = v.as_str() {
        money(s)
    } else if v.is_number() {
        money(&v.to_string())
    } else {
        Err(INVALID.into())
    }
}

fn count(v: &Value) -> Result<u64, String> {
    v.as_u64()
        .or_else(|| v.as_str()?.parse().ok())
        .ok_or_else(|| INVALID.into())
}

impl Usage {
    fn merge(self, rhs: Self) -> Result<Self, String> {
        Ok(Self {
            requests: add(self.requests, rhs.requests)?,
            tokens: add(self.tokens, rhs.tokens)?,
            output: self
                .output
                .zip(rhs.output)
                .map(|(a, b)| add(a, b))
                .transpose()?,
            cached: self
                .cached
                .zip(rhs.cached)
                .map(|(a, b)| add(a, b))
                .transpose()?,
            cost: self.cost.checked_add(rhs.cost).ok_or(INVALID)?,
        })
    }

    fn sub(row: &Value) -> Result<Self, String> {
        // Sub2API input_tokens excludes both cache counters. Prefer its total
        // when present, never add the cache to total_tokens again.
        let output = row.get("output_tokens").map(count).transpose()?;
        let cached = row.get("cache_read_tokens").map(count).transpose()?;
        let tokens = if let Some(total) = row.get("total_tokens") {
            count(total)?
        } else {
            let written = row
                .get("cache_creation_tokens")
                .or_else(|| row.get("cache_write_tokens"))
                .ok_or(INVALID)?;
            add(
                add(count(&row["input_tokens"])?, output.ok_or(INVALID)?)?,
                add(cached.ok_or(INVALID)?, count(written)?)?,
            )?
        };
        Ok(Self {
            tokens,
            output,
            cached,
            requests: count(&row["requests"])?,
            cost: amount(&row["actual_cost"])?,
        })
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Bill {
    source: &'static str,
    start: NaiveDate,
    end: NaiveDate,
    total: Usage,
    models: BTreeMap<String, Usage>,
    daily: BTreeMap<NaiveDate, Usage>,
    model_daily: BTreeMap<String, BTreeMap<NaiveDate, Usage>>,
}

impl Bill {
    fn new(source: &'static str, start: NaiveDate, end: NaiveDate) -> Self {
        Self {
            source,
            start,
            end,
            total: Usage {
                requests: 0,
                tokens: 0,
                output: Some(0),
                cached: Some(0),
                cost: Decimal::ZERO,
            },
            models: BTreeMap::new(),
            daily: BTreeMap::new(),
            model_daily: BTreeMap::new(),
        }
    }

    fn record(&mut self, name: Option<&str>, row: Usage) -> Result<(), String> {
        if add(row.cached.unwrap_or(0), row.output.unwrap_or(0))? > row.tokens {
            return Err(INVALID.into());
        }
        self.total = self.total.merge(row)?;
        if let Some(name) = name {
            let name = name.trim();
            if name.is_empty() || name.len() > 256 || name.chars().any(char::is_control) {
                return Err(INVALID.into());
            }
            if let Some(total) = self.models.get_mut(name) {
                *total = total.merge(row)?;
            } else {
                if self.models.len() >= 2048 {
                    return Err(INVALID.into());
                }
                self.models.insert(name.to_owned(), row);
            }
        }
        Ok(())
    }

    fn record_day(
        &mut self,
        date: NaiveDate,
        name: Option<&str>,
        row: Usage,
    ) -> Result<(), String> {
        self.record(name, row)?;
        let add_day = |days: &mut BTreeMap<NaiveDate, Usage>| -> Result<(), String> {
            let total = match days.get(&date) {
                Some(existing) => existing.merge(row)?,
                None => row,
            };
            days.insert(date, total);
            Ok(())
        };
        add_day(&mut self.daily)?;
        if let Some(model) = name {
            add_day(self.model_daily.entry(model.trim().to_owned()).or_default())?;
        }
        Ok(())
    }

    fn finish(self) -> Result<Self, String> {
        if self.total.tokens == 0 {
            return Err(EMPTY.into());
        }
        Ok(self)
    }
}

fn sub_bill(data: &Value, start: NaiveDate, end: NaiveDate) -> Result<Bill, String> {
    let mut bill = Bill::new("sub2api", start, end);
    if data
        .get("unit")
        .and_then(Value::as_str)
        .is_some_and(|u| !u.eq_ignore_ascii_case("USD"))
    {
        return Err("站点计价单位并非 USD，未参与比较。".into());
    }
    // The same charges can be returned grouped by model AND by day.
    // Parse them separately so the headline rate never double counts.
    let daily = |rows: &[Value]| -> Result<Bill, String> {
        let mut days = Bill::new("sub2api", start, end);
        for row in rows {
            let day = row["date"]
                .as_str()
                .ok_or(INVALID)?
                .parse::<NaiveDate>()
                .map_err(|_| INVALID)?;
            if (start..=end).contains(&day) {
                if days.daily.contains_key(&day) {
                    return Err(INVALID.into());
                }
                days.record_day(day, None, Usage::sub(row)?)?;
            }
        }
        Ok(days)
    };
    if let Some(rows) = data["model_stats"].as_array().filter(|r| !r.is_empty()) {
        for row in rows {
            bill.record(
                Some(row["model"].as_str().ok_or(INVALID)?),
                Usage::sub(row)?,
            )?;
        }
        // Some gateways ignore start_date/end_date and always return a
        // rolling window. For historical periods only trust dated evidence.
        let dated = data["daily_usage"].as_array().map(|rows| daily(rows));
        if end < Local::now().date_naive() && dated.is_none() {
            return Err("站点未提供可核对日期的历史明细，请导入 CSV。".into());
        }
        if let Some(result) = dated {
            match result {
                Ok(days)
                    if days.total.tokens == bill.total.tokens
                        && days.total.requests == bill.total.requests
                        && (days.total.cost - bill.total.cost).abs() <= Decimal::new(1, 6) =>
                {
                    bill.daily = days.daily;
                    if bill.models.len() == 1 {
                        if let Some(model) = bill.models.keys().next() {
                            bill.model_daily.insert(model.clone(), bill.daily.clone());
                        }
                    }
                }
                other if end < Local::now().date_naive() => return other?.finish(),
                _ => {}
            }
        }
        if start == end {
            bill.daily.insert(start, bill.total);
            for (model, usage) in &bill.models {
                bill.model_daily
                    .insert(model.clone(), BTreeMap::from([(start, *usage)]));
            }
        }
    } else if start == end && end == Local::now().date_naive() && data["usage"]["today"].is_object()
    {
        bill.record_day(end, None, Usage::sub(&data["usage"]["today"])?)?;
    } else if let Some(rows) = data["daily_usage"].as_array() {
        bill = daily(rows)?;
    } else if data["usage"]["today"].is_object() {
        return Err("站点未返回分日账单。可切换到「今日」或导入 CSV。".into());
    } else {
        return Err(UNSUPPORTED.into());
    }
    bill.finish()
}

// /api/log/token is capped by the site. Always label this as a sample.
// Only ordinary consumption entries with token counts belong in this rate.
fn new_api_bill(
    rows: &[Value],
    per_unit: Decimal,
    start: NaiveDate,
    end: NaiveDate,
) -> Result<Bill, String> {
    let mut bill = Bill::new("newApiRecent", start, end);
    if per_unit <= Decimal::ZERO {
        return Err(INVALID.into());
    }
    for row in rows {
        if row["type"].as_i64() != Some(2) {
            continue;
        }
        let date = Local
            .timestamp_opt(row["created_at"].as_i64().ok_or(INVALID)?, 0)
            .single()
            .ok_or(INVALID)?
            .date_naive();
        if !(start..=end).contains(&date) {
            continue;
        }
        let output = count(&row["completion_tokens"])?;
        let mut tokens = add(count(&row["prompt_tokens"])?, output)?;
        let decoded;
        let other = match &row["other"] {
            Value::String(raw) if !raw.is_empty() => {
                decoded = serde_json::from_str::<Value>(raw).map_err(|_| INVALID)?;
                &decoded
            }
            value => value,
        };
        let cached = other.get("cache_tokens").map(count).transpose()?;
        // Native Anthropic logs report fresh prompts; OpenAI logs already
        // include cached prompts. Do not add reasoning to completion_tokens.
        let semantics = other["usage_semantic"].as_str();
        if semantics == Some("anthropic") || (semantics.is_none() && other["claude"] == true) {
            let written = other
                .get("cache_creation_tokens")
                .map(count)
                .transpose()?
                .unwrap_or(0);
            tokens = add(tokens, add(cached.unwrap_or(0), written)?)?;
        }
        if tokens == 0 {
            continue;
        }
        bill.record_day(
            date,
            Some(row["model_name"].as_str().ok_or(INVALID)?),
            Usage {
                requests: 1,
                tokens,
                output: Some(output),
                cached,
                cost: amount(&row["quota"])?
                    .checked_div(per_unit)
                    .ok_or(INVALID)?,
            },
        )?;
    }
    if bill.total.tokens == 0 {
        return Err("站点返回的近期明细中没有该时段的 Token 请求。".into());
    }
    bill.finish()
}

fn parse_csv(text: &str) -> Result<Bill, String> {
    if text.len() > MAX_CSV {
        return Err("账单文件须小于等于 16 MB。".into());
    }
    let mut rdr = csv::ReaderBuilder::new()
        .trim(csv::Trim::All)
        .from_reader(text.as_bytes());
    let header = rdr.headers().map_err(|_| INVALID)?;
    let fields = [
        "Time",
        "Model",
        "Input Tokens",
        "Output Tokens",
        "Cache Read Tokens",
        "Cache Creation Tokens",
        "Billed Cost",
    ];
    let mut indices = [0; 7];
    for (idx, field) in fields.iter().enumerate() {
        let mut matches = header.iter().enumerate().filter(|(_, h)| *h == *field);
        indices[idx] = matches
            .next()
            .map(|(i, _)| i)
            .ok_or_else(|| format!("CSV 缺少「{field}」列，请使用站点的用量明细导出。"))?;
        if matches.next().is_some() {
            return Err(format!("CSV 有重复的「{field}」列。"));
        }
    }
    let mut bill = Bill::new("csv", NaiveDate::MAX, NaiveDate::MIN);
    for (idx, record) in rdr.records().enumerate() {
        let invalid = || format!("CSV 第 {} 条记录无效，未导入。", idx + 1);
        let row = record.map_err(|_| invalid())?;
        let field = |i: usize| &row[indices[i]];
        let date = chrono::DateTime::parse_from_rfc3339(field(0))
            .map_err(|_| invalid())?
            .date_naive();
        bill.start = bill.start.min(date);
        bill.end = bill.end.max(date);
        let read = |i| {
            field(i)
                .replace(',', "")
                .parse::<u64>()
                .map_err(|_| invalid())
        };
        let output = read(3)?;
        let cached = read(4)?;
        let tokens = add(add(read(2)?, output)?, add(cached, read(5)?)?)?;
        bill.record_day(
            date,
            Some(field(1)),
            Usage {
                requests: 1,
                tokens,
                output: Some(output),
                cached: Some(cached),
                cost: money(field(6)).map_err(|_| invalid())?,
            },
        )?;
    }
    bill.finish()
}

#[tauri::command]
pub(super) async fn z_csv_bill(text: String) -> Result<Bill, String> {
    tokio::task::spawn_blocking(move || parse_csv(&text))
        .await
        .map_err(|_| "读取账单失败。")?
}

// Paths are fixed and derived from the configured origin, never frontend URLs.
// Do not follow redirects, include the key in a URL, or expose response bodies.
async fn get(http: &reqwest::Client, url: Url, key: Option<&str>) -> Result<Option<Value>, String> {
    let mut req = http.get(url);
    if let Some(key) = key {
        req = req.bearer_auth(key);
    }
    let mut res = req.send().await.map_err(|_| "无法连接账单接口。")?;
    match res.status().as_u16() {
        404 | 405 | 501 => return Ok(None),
        401 | 403 => return Err("当前密钥无权查询此账单接口。".into()),
        200 => (),
        code => return Err(format!("账单查询返回 HTTP {code}。")),
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = res.chunk().await.map_err(|_| "读取账单失败。")? {
        if bytes.len() + chunk.len() > 4_194_304 {
            return Err("账单响应超过 4 MB。".into());
        }
        bytes.extend_from_slice(&chunk);
    }
    // Some gateways serve their dashboard HTML for unknown routes.
    Ok(serde_json::from_slice(&bytes).ok())
}

async fn query(
    endpoint: &str,
    key: &str,
    new_api: bool,
    period: (NaiveDate, NaiveDate),
    proxy: &GlobalProxyConfig,
) -> Result<Bill, String> {
    let (start, end) = period;
    let days = (end - start).num_days() + 1;
    if key.trim().is_empty() {
        return Err("线路未配置 API Key。".into());
    }
    let base = upstream::parse_base_url(endpoint)?;
    if base.scheme() != "https" && !crate::proxy::http_client::is_loopback_url(base.as_str()) {
        return Err("远程账单查询需要 HTTPS。".into());
    }
    crate::proxy::upstream_guard::reject_self_forwarding(
        base.as_str(),
        &proxy.listen_address,
        proxy.listen_port,
    )
    .await
    .map_err(|_| "账单地址指向 Zrouter 自身。")?;
    let http = upstream::direct_client(&base, Duration::from_secs(10))?;
    let path = upstream::base_path(base.path());
    let root = path
        .strip_suffix("/v1")
        .or_else(|| path.strip_suffix("/v1beta"))
        .unwrap_or(path);
    let url = |suffix: &str| {
        let mut url = base.clone();
        url.set_path(&format!("{root}{suffix}"));
        url
    };
    if !new_api {
        let mut target = url("/v1/usage");
        target
            .query_pairs_mut()
            .append_pair("start_date", &start.to_string())
            .append_pair("end_date", &end.to_string())
            .append_pair("days", &days.to_string());
        if let Some(data) = get(&http, target, Some(key)).await? {
            let data = data.get("data").filter(|v| v.is_object()).unwrap_or(&data);
            if ["model_stats", "daily_usage", "usage"]
                .iter()
                .any(|k| data.get(k).is_some())
            {
                return sub_bill(data, start, end);
            }
        }
    }
    // Confirm a New API quota scale before requesting this key's recent rows.
    let status = get(&http, url("/api/status"), None)
        .await?
        .ok_or(UNSUPPORTED)?;
    let scale = amount(status.pointer("/data/quota_per_unit").ok_or(UNSUPPORTED)?)?;
    let log = get(&http, url("/api/log/token"), Some(key))
        .await?
        .ok_or(UNSUPPORTED)?;
    if log["success"] != true {
        return Err(UNSUPPORTED.into());
    }
    new_api_bill(
        log["data"].as_array().ok_or(UNSUPPORTED)?,
        scale,
        start,
        end,
    )
}

fn period(days: u8, dates: Option<[NaiveDate; 2]>) -> Result<(NaiveDate, NaiveDate), String> {
    let today = Local::now().date_naive();
    match dates {
        Some([start, end]) if start <= end && end <= today && (end - start).num_days() < 90 => {
            Ok((start, end))
        }
        None if matches!(days, 1 | 2 | 7 | 30) => {
            Ok((today - Days::new(u64::from(days - 1)), today))
        }
        _ => Err("请选择截至今日、最多 90 天的有效账单日期。".into()),
    }
}

#[tauri::command]
pub(super) async fn z_site_bill(
    state: State<'_, AppState>,
    app: String,
    id: String,
    days: u8,
    dates: Option<[NaiveDate; 2]>,
) -> Result<Bill, String> {
    let app = client(&app)?;
    let row = load_line(&state.db, &app, &id)?;
    let line = Line::from_provider(&app, &row)?;
    let new_api = line
        .balance
        .as_ref()
        .is_some_and(|cfg| cfg.kind == Kind::NewApi);
    let proxy = state.db.get_global_proxy_config().await?;
    let bill = query(
        &line.endpoint,
        &line.key,
        new_api,
        period(days, dates)?,
        &proxy,
    )
    .await?;
    if bill.models.keys().any(|name| name.contains(&line.key)) {
        return Err(INVALID.into());
    }
    if load_line(&state.db, &app, &id)?.settings_config != row.settings_config {
        return Err("线路已更改，请重新同步。".into());
    }
    Ok(bill)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{extract::Query, http::HeaderMap, response::Redirect, routing::get, Json, Router};
    use serde_json::json;

    #[test]
    fn uses_actual_charge_from_one_scope_without_adding_cached_tokens_twice() {
        let day = Local::now().date_naive();
        let data = json!({
            "usage":{"total":{"total_tokens":99999,"actual_cost":40}, "today":{"total_tokens":1500,"actual_cost":3,"requests":3}},
            "model_stats":[
                {"model":"a","total_tokens":1000,"cache_read_tokens":800,"output_tokens":100,"requests":2,"cost":50,"actual_cost":"0.103"},
                {"model":"b","input_tokens":5,"cache_creation_tokens":6,"cache_read_tokens":7,"output_tokens":2,"requests":1,"actual_cost":0},
                {"model":"a","total_tokens":480,"output_tokens":1,"cache_read_tokens":400,"requests":1,"actual_cost":0.002}
            ]
        });
        let bill = sub_bill(&data, day, day).unwrap();
        assert_eq!(bill.total.tokens, 1500);
        assert_eq!(bill.total.cost, Decimal::new(105, 3));
        assert_eq!(bill.models["a"].requests, 3);
        assert_eq!(bill.models["b"].tokens, 20);
        assert_eq!(bill.total.cached, Some(1207));
        assert_eq!(bill.models["b"].cost, Decimal::ZERO);
    }

    #[test]
    fn daily_and_model_charges_must_reconcile() {
        let (yesterday, today) = period(2, None).unwrap();
        assert!(period(1, Some([today, yesterday])).is_err());
        let mut data = json!({"model_stats":[{"model":"one","total_tokens":800,"requests":4,"actual_cost":2}],
            "daily_usage":[{"date":yesterday,"total_tokens":500,"requests":2,"actual_cost":1},
                {"date":today,"total_tokens":300,"requests":2,"actual_cost":1}]});
        let bill = sub_bill(&data, yesterday, today).unwrap();
        assert_eq!(bill.total.tokens, 800);
        assert_eq!(bill.model_daily["one"][&today].tokens, 300);
        data["daily_usage"][0]["actual_cost"] = json!(3);
        assert!(sub_bill(&data, yesterday, today).unwrap().daily.is_empty());
        let only_today =
            json!({"usage":{"today":{"total_tokens":500,"requests":2,"actual_cost":1}}});
        assert!(sub_bill(&only_today, yesterday, yesterday).is_err());
        // A rolling model total must not be reported as yesterday's charge.
        let historical = sub_bill(&data, yesterday, yesterday).unwrap();
        assert_eq!(historical.total.tokens, 500);
        assert_eq!(historical.total.cost, Decimal::from(3));
        assert!(historical.models.is_empty());
        data["daily_usage"] = Value::Null;
        assert!(sub_bill(&data, yesterday, yesterday).is_err());
    }

    #[test]
    fn rejects_incomplete_bills_and_wrong_periods() {
        let day = Local::now().date_naive();
        let yesterday = day - Days::new(1);
        for row in [
            json!({"total_tokens":99,"requests":1,"cost":10}),
            json!({"total_tokens":99,"requests":1,"actual_cost":-5}),
            json!({"total_tokens":0,"requests":1,"actual_cost":2}),
            json!({"total_tokens":99,"requests":1,"actual_cost":2,"cache_read_tokens":100}),
        ] {
            assert!(sub_bill(&json!({"usage":{"today":row}}), day, day).is_err());
        }
        let data = json!({"usage":{"today":{"requests":1,"actual_cost":"0.1","total_tokens":12}}});
        assert!(sub_bill(&data, yesterday, day).is_err());
        assert_eq!(sub_bill(&data, day, day).unwrap().total.tokens, 12);
        let daily = json!({"daily_usage":[{"date":day,"total_tokens":500,"requests":2,"actual_cost":1},{"date":yesterday,"total_tokens":999,"requests":1,"actual_cost":1}]});
        assert_eq!(sub_bill(&daily, day, day).unwrap().total.tokens, 500);
    }

    #[test]
    fn csv_utf8_bom_quoted_model_dates_and_small_cost() {
        let text = "\u{feff}Time,API Key Name,Model,Input Tokens,Cache Read Tokens,Cache Creation Tokens,Output Tokens,Billed Cost,Original Cost\r\n\
            2026-12-25T01:02:03+08:00,private,\"a,b\",\"1,000\",300,55,5,0.00000001,10\r\n\
            2026-12-24T01:02:03+08:00,private,\"a,b\",5,0,5,10,$0.00021,30\r\n";
        let bill = parse_csv(text).unwrap();
        assert_eq!(bill.total.tokens, 1380);
        assert_eq!(bill.daily[&bill.start].tokens, 20);
        assert_eq!(bill.model_daily["a,b"][&bill.end].tokens, 1360);
        assert_eq!(bill.models["a,b"].requests, 2);
        assert_eq!(bill.total.cost, Decimal::new(21001, 8));
        assert_eq!(bill.start.to_string(), "2026-12-24");
        assert_eq!(bill.end.to_string(), "2026-12-25");
        assert!(!serde_json::to_string(&bill).unwrap().contains("private"));
        assert!(parse_csv(&text.replace("Billed Cost", "Cost")).is_err());
        assert!(parse_csv(&text.replace("$0.00021", "")).is_err());
        assert!(parse_csv(&text.replace("300", "-5")).is_err());
    }

    #[tokio::test]
    async fn same_origin_usage_preserves_gateway_and_date_range() {
        let mock = Router::new()
            .route("/gateway/v1/usage",get(|headers:HeaderMap,Query(q):Query<BTreeMap<String,String>>|async move {
                assert_eq!(headers["authorization"],"Bearer fixture-key");
                let day=Local::now().date_naive();
                assert_eq!(q["start_date"],(day - Days::new(6)).to_string());
                assert_eq!(q["end_date"],day.to_string());
                assert_eq!(q["days"],"7");
                Json(json!({"model_stats":[{"model":"x","requests":3,"total_tokens":100000000,"actual_cost":10.41}]}))
            }))
            .route("/redirect/v1/usage",get(|| async {Redirect::temporary("/gateway/v1/usage")}))
            .route("/new/api/status",get(|headers:HeaderMap|async move {
                assert!(!headers.contains_key("authorization"));
                Json(json!({"data":{"quota_per_unit":500000}}))
            }))
            .route("/new/api/log/token",get(|headers:HeaderMap|async move {
                assert_eq!(headers["authorization"],"Bearer fixture-key");
                let ts=Local::now().timestamp();
                Json(json!({"success":true,"data":[
                    {"type":2,"model_name":"a","created_at":ts,"quota":1000,"prompt_tokens":80,"completion_tokens":20,"other":"{\"cache_tokens\":60}"},
                    {"type":2,"model_name":"b","created_at":ts,"quota":500,"prompt_tokens":10,"completion_tokens":10,"other":{"claude":true,"cache_tokens":70,"cache_creation_tokens":10}},
                    {"type":2,"created_at":ts-900000},
                    {"type":1,"quota":500000}
                ]}))
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
        let proxy = GlobalProxyConfig {
            proxy_enabled: false,
            listen_address: "127.0.0.1".into(),
            listen_port: 0,
            enable_logging: false,
        };
        let sub = query(
            &format!("{base}/gateway/v1/responses"),
            "fixture-key",
            false,
            period(7, None).unwrap(),
            &proxy,
        )
        .await
        .unwrap();
        assert_eq!(sub.total.cost, Decimal::new(1041, 2));
        let recent = query(
            &format!("{base}/new/v1"),
            "fixture-key",
            false,
            period(1, None).unwrap(),
            &proxy,
        )
        .await
        .unwrap();
        assert_eq!(recent.source, "newApiRecent");
        assert_eq!(recent.total.tokens, 200);
        assert_eq!(recent.total.cost, Decimal::new(3, 3));
        assert_eq!(recent.total.requests, 2);
        assert!(query(
            &format!("{base}/redirect"),
            "fixture-key",
            false,
            period(7, None).unwrap(),
            &proxy
        )
        .await
        .unwrap_err()
        .contains("307"));
        task.abort();
    }
}
