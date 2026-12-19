use super::{authenticity::wire::Redactor, control, monitor, routing, Line};
use crate::{
    mode::stack::StackTarget,
    proxy::{
        hyper_client::ProxyResponse,
        server::ProxyServer,
        types::ProxyConfig,
        usage::{calculator::CostCalculator, logger::RequestLog},
    },
    AppState, AppType, Database,
};
use axum::{body::Body, extract::Request, middleware::Next, response::Response};
use futures::StreamExt;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    sync::{Arc, LazyLock, Mutex},
    time::Duration,
};

const MAX: usize = 128 * 1024;
#[derive(Default)]
pub(crate) struct Packet {
    path: String,
    incoming: String,
    outgoing: String,
    url: String,
    raw: Vec<u8>,
    secrets: Vec<String>,
    split: bool,
    truncated: bool,
    generation: u64,
}
pub(crate) type Trace = Arc<Mutex<Packet>>;
tokio::task_local! {
    static ACTIVE:Option<Trace>;
    static TARGET:(AppType,StackTarget);
}
struct Cache {
    generation: u64,
    limit: usize,
    rows: VecDeque<(String, String, String, Value)>,
}
static CACHE: LazyLock<Mutex<Cache>> = LazyLock::new(|| {
    Mutex::new(Cache {
        generation: 0,
        limit: 200,
        rows: VecDeque::new(),
    })
});

pub(crate) fn current() -> Option<Trace> {
    ACTIVE.try_with(Clone::clone).ok().flatten()
}
pub(crate) fn with_trace<T>(trace: Option<Trace>, f: impl FnOnce() -> T) -> T {
    ACTIVE.sync_scope(trace, f)
}
pub(crate) fn replay_target(app: &AppType) -> Option<StackTarget> {
    TARGET
        .try_with(|(expected, target)| (app == expected).then(|| target.clone()))
        .ok()
        .flatten()
}
pub(crate) async fn observe(req: Request, next: Next) -> Response {
    let path = req.uri().path().to_owned();
    let generation = CACHE.lock().map(|c| c.generation).unwrap_or_default();
    let trace = Arc::new(Mutex::new(Packet {
        path,
        generation,
        ..Default::default()
    }));
    ACTIVE.scope(Some(trace), next.run(req)).await
}
pub(crate) fn incoming(body: &Value, split: bool) {
    let Some(trace) = current() else { return };
    let Ok(mut p) = trace.lock() else { return };
    p.split = split;
    if p.incoming.is_empty() && CACHE.lock().is_ok_and(|c| c.limit > 0) {
        let mut bytes = Vec::new();
        use std::io::Write;
        // Cap serialization even for very large coding prompts.
        struct Limited<'a>(&'a mut Vec<u8>);
        impl Write for Limited<'_> {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                if self.0.len() + b.len() > MAX {
                    return Err(std::io::Error::other("limit"));
                }
                self.0.extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        if serde_json::to_writer(Limited(&mut bytes), body).is_ok() {
            p.incoming = String::from_utf8(bytes).unwrap_or_default();
        }
    }
}
pub(crate) fn outgoing(body: &[u8], url: &str, keys: &[String]) {
    let Some(trace) = current() else { return };
    let Ok(mut p) = trace.lock() else { return };
    if p.incoming.is_empty() {
        return;
    }
    p.raw.clear();
    p.truncated = false;
    p.secrets = keys.to_vec();
    p.url = url.into();
    p.outgoing = if body.len() <= MAX {
        String::from_utf8_lossy(body).into_owned()
    } else {
        "已省略超长请求".into()
    };
}
pub(crate) fn inspect(response: ProxyResponse) -> ProxyResponse {
    let Some(trace) = current() else {
        return response;
    };
    if !trace.lock().is_ok_and(|p| !p.outgoing.is_empty()) {
        return response;
    }
    let (response, hook) = response.take_success_terminal_hook();
    let wrapped = ProxyResponse::streamed(
        response.status(),
        response.headers().clone(),
        response.bytes_stream().inspect(move |chunk| {
            if let (Ok(bytes), Ok(mut p)) = (chunk, trace.lock()) {
                let n = (MAX - p.raw.len()).min(bytes.len());
                p.raw.extend_from_slice(&bytes[..n]);
                p.truncated |= n < bytes.len();
            }
        }),
    );
    if let Some(h) = hook {
        wrapped.with_success_terminal_hook(h)
    } else {
        wrapped
    }
}
fn scrub(text: &str, keys: &[String]) -> String {
    static FIELDS: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r#"(?i)"[^"]*(?:secret|password|apikey|api_key|api-key|authorization|cookie|access_token|refresh_token|signature|token|credentials|private_key)"\s*:\s*"(?:\\.|[^"\\])*""#).unwrap()
    });
    let clean = FIELDS.replace_all(text, r#""redacted":"[已脱敏]""#);
    let mut safe = Redactor::new("").text(&clean);
    for key in keys {
        safe = Redactor::new(key).text(&safe)
    }
    safe
}
pub(crate) fn store(trace: Option<Trace>, id: &str, log: &RequestLog) {
    let Some(trace) = trace else { return };
    let Ok(p) = trace.lock() else { return };
    if p.incoming.is_empty() {
        return;
    }
    let response = if p.raw.is_empty() {
        log.error_message.clone().unwrap_or_default()
    } else {
        String::from_utf8_lossy(&p.raw).into_owned()
    };
    let value = json!({"path":scrub(&p.path,&p.secrets),"url":scrub(&p.url,&p.secrets),"incoming":scrub(&p.incoming,&p.secrets),
        "outgoing":scrub(&p.outgoing,&p.secrets),"response":scrub(&response,&p.secrets),"truncated":p.truncated});
    if let Ok(mut cache) = CACHE.lock() {
        if cache.generation != p.generation || cache.limit == 0 {
            return;
        }
        cache.rows.push_front((
            id.into(),
            log.app_type.clone(),
            log.provider_id.clone(),
            value,
        ));
        let limit = cache.limit;
        cache.rows.truncate(limit);
    }
}
pub(super) fn clear() {
    if let Ok(mut c) = CACHE.lock() {
        c.rows.clear();
        c.generation += 1;
    }
}
pub(super) fn configure(limit: usize) {
    if let Ok(mut c) = CACHE.lock() {
        c.limit = limit.min(200);
        let n = c.limit;
        c.rows.truncate(n);
        c.generation += 1;
    }
}
#[tauri::command]
pub(super) fn z_capture_limit(
    state: tauri::State<'_, AppState>,
    limit: Option<usize>,
) -> Result<usize, String> {
    if let Some(n) = limit {
        if n > 200 {
            return Err("最多保留 200 条".into());
        }
        state
            .db
            .set_setting("zrouter.capture_limit", &n.to_string())
            .map_err(|e| e.to_string())?;
        configure(n);
    }
    Ok(CACHE.lock().map_err(|_| "抓包不可用")?.limit)
}
#[tauri::command]
pub(super) fn z_packet(id: String, app: String, provider: String) -> Option<Value> {
    CACHE
        .lock()
        .ok()?
        .rows
        .iter()
        .find(|(i, a, p, _)| i == &id && a == &app && p == &provider)
        .map(|r| r.3.clone())
}

#[tauri::command]
pub(super) async fn z_replay(
    handle: tauri::AppHandle,
    state: tauri::State<'_, AppState>,
    id: String,
    app: String,
    provider: String,
    target: String,
    model: String,
) -> Result<Value, String> {
    replay(Some(&handle), &state, id, app, provider, target, model).await
}
pub(super) async fn replay(
    handle: Option<&tauri::AppHandle>,
    state: &AppState,
    id: String,
    app: String,
    provider: String,
    target: String,
    model: String,
) -> Result<Value, String> {
    let packet = z_packet(id, app.clone(), provider).ok_or("报文已过期")?;
    let app = super::client(&app)?;
    let provider = monitor::load_line(&state.db, &app, &target)?;
    let line = Line::from_provider(&app, &provider)?;
    let model = model.trim();
    if model.is_empty() || model.len() > 256 || model.chars().any(char::is_control) {
        return Err("请指定重放模型".into());
    }
    let config = state.db.get_global_proxy_config().await?;
    // 校验目标线路未指向 Zrouter 本地监听地址，防止重放形成自转发环路
    crate::proxy::upstream_guard::reject_self_forwarding(
        &line.endpoint,
        &config.listen_address,
        config.listen_port,
    )
    .await
    .map_err(|_| "目标线路指向 Zrouter 本地监听，无法重放".to_string())?;
    if let Ok(status) = state.proxy_service.get_status().await {
        if status.running && status.port != config.listen_port {
            crate::proxy::upstream_guard::reject_self_forwarding(
                &line.endpoint,
                &status.address,
                status.port,
            )
            .await
            .map_err(|_| "目标线路指向 Zrouter 本地监听，无法重放".to_string())?;
        }
    }
    let mut body: Value = serde_json::from_str(packet["incoming"].as_str().unwrap_or_default())
        .map_err(|_| "报文不完整")?;
    let original = packet["path"].as_str().unwrap_or_default();
    let path = match app {
        AppType::Claude if original.ends_with("/messages") => "/v1/messages".into(),
        AppType::Codex if original.ends_with("/responses") => "/v1/responses".into(),
        AppType::Codex if original.ends_with("/chat/completions") => "/v1/chat/completions".into(),
        AppType::Gemini
            if model
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)) =>
        {
            if original.ends_with(":streamGenerateContent") {
                format!("/v1beta/models/{model}:streamGenerateContent?alt=sse")
            } else if original.ends_with(":generateContent") {
                format!("/v1beta/models/{model}:generateContent")
            } else {
                return Err("仅支持生成请求".into());
            }
        }
        _ => return Err("暂不支持重放此端点".into()),
    };
    if app != AppType::Gemini {
        body["model"] = json!(model);
    }
    let target = StackTarget {
        provider,
        upstream_model: model.into(),
        original_model: model.into(),
    };
    let server = ProxyServer::new_with_failover_state(
        ProxyConfig {
            listen_address: config.listen_address,
            listen_port: config.listen_port,
            ..Default::default()
        },
        state.db.clone(),
        handle.cloned(),
        None,
    );
    let request = Request::post(path)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .map_err(|_| "无效请求")?;
    // Internal router only. No client-controlled headers can select a replay target.
    let started = std::time::Instant::now();
    let send = async {
        let mut router = server.build_router();
        let reply = tower::Service::call(&mut router, request)
            .await
            .map_err(|_| "重放失败")?;
        let status = reply.status().as_u16();
        let mut stream = reply.into_body().into_data_stream();
        let mut bytes = Vec::new();
        let mut truncated = false;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| "重放响应中断")?;
            let n = (MAX - bytes.len()).min(chunk.len());
            bytes.extend_from_slice(&chunk[..n]);
            truncated |= n < chunk.len();
        }
        let elapsed_ms = started.elapsed().as_millis() as u64;
        let text = scrub(&String::from_utf8_lossy(&bytes), &[line.key]);
        Ok(json!({
            "status": status,
            "truncated": truncated,
            "elapsedMs": elapsed_ms,
            "text": text,
        }))
    };
    tokio::time::timeout(Duration::from_secs(180), TARGET.scope((app, target), send))
        .await
        .map_err(|_| "重放超时")?
}

pub(crate) fn estimate(
    db: &Database,
    log: &RequestLog,
    input: Option<Decimal>,
    trace: Option<&Trace>,
) -> (Option<f64>, Option<f64>) {
    use rust_decimal::prelude::ToPrimitive;
    let Some(cost) = &log.cost else {
        return (None, None);
    };
    let usage = &log.usage;
    if !usage.has_billable_tokens() || !(200..300).contains(&log.status_code) {
        return (None, None);
    }
    let cache = input.and_then(|price| {
        let n = Decimal::from(usage.cache_read_tokens) + Decimal::from(usage.cache_creation_tokens);
        // 零缓存读写请求不计入 cacheCount，避免虚高缓存命中次数统计
        if n.is_zero() {
            return None;
        }
        let rate = log.cost_multiplier.parse::<Decimal>().ok()?;
        ((price * n / Decimal::from(1_000_000) - cost.cache_read_cost - cost.cache_creation_cost)
            * rate)
            .to_f64()
    });
    let split = || {
        if !trace?.lock().ok()?.split {
            return None;
        }
        let app = super::client(&log.app_type).ok()?;
        let id = control::preferred_primary(db, &app)?;
        if id == log.provider_id {
            return None;
        }
        let p = monitor::load_line(db, &app, &id).ok()?;
        let line = Line::from_provider(&app, &p).ok()?;
        let model = routing::mapped_model(&app, &p, &log.request_model).unwrap_or_else(|| {
            if line.model.is_empty() {
                log.request_model.clone()
            } else {
                line.model
            }
        });
        let (pricing, rate, reasoning) = if let Some(price) = line.pricing {
            price.rates().ok()?
        } else {
            (
                db.cached_model_pricing(&model).ok()??,
                crate::provider::billing_multiplier(&p),
                None,
            )
        };
        let main = CostCalculator::calculate_with_reasoning_rate(
            usage,
            &pricing,
            rate,
            crate::services::sql_helpers::is_cache_inclusive_app(&log.app_type),
            reasoning,
        );
        (main.total_cost - cost.total_cost).to_f64()
    };
    (cache, split())
}

#[test]
fn packet_scrubs_credentials_and_keeps_prompt() {
    let clean = scrub(
        r#"{"password":"hidden","api_key":"private","prompt":"ping Bearer abcdefg raw-secret"}"#,
        &["raw-secret".into()],
    );
    for value in ["hidden", "private", "abcdefg", "raw-secret"] {
        assert!(!clean.contains(value))
    }
    assert!(serde_json::from_str::<Value>(&clean).unwrap()["prompt"]
        .as_str()
        .unwrap()
        .starts_with("ping"));
}

#[test]
fn estimate_omits_zero_cache_savings() {
    let db = Database::memory().unwrap();
    let mut log = RequestLog {
        request_id: "zero-cache".into(),
        provider_id: "p1".into(),
        app_type: "claude".into(),
        model: "claude-test".into(),
        request_model: "claude-test".into(),
        pricing_model: "claude-test".into(),
        usage: crate::proxy::usage::parser::TokenUsage {
            input_tokens: 100,
            output_tokens: 20,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            cache_creation_1h_tokens: 0,
            reasoning_tokens: 0,
            model: Some("claude-test".into()),
            message_id: None,
        },
        cost: Some(crate::proxy::usage::calculator::CostBreakdown {
            input_cost: Decimal::new(1, 3),
            output_cost: Decimal::new(2, 3),
            cache_read_cost: Decimal::ZERO,
            cache_creation_cost: Decimal::ZERO,
            total_cost: Decimal::new(3, 3),
        }),
        latency_ms: 100,
        first_token_ms: Some(50),
        status_code: 200,
        error_message: None,
        session_id: None,
        provider_type: None,
        is_streaming: false,
        cost_multiplier: "1".into(),
    };
    assert_eq!(estimate(&db, &log, Some(Decimal::new(3, 0)), None).0, None);
    log.usage.cache_read_tokens = 500;
    assert!(estimate(&db, &log, Some(Decimal::new(3, 0)), None).0.is_some());
}
