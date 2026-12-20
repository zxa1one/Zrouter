use super::{
    client, control, controller, shell, upstream, Line, CLIENTS, DIRECT_BACKUP, LIFECYCLE,
};
use crate::{AppState, AppType, Database, Provider};
use base64::{engine::general_purpose::STANDARD, Engine};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};
use tauri::{AppHandle, Manager, State};
use tokio::sync::RwLock;
use upstream::Auth;
use url::Url;

#[derive(Default)]
pub(super) struct ProbeCache(RwLock<BTreeMap<String, ProbeResult>>);

impl ProbeCache {
    pub(super) async fn clear(&self, app: &AppType, id: &str) {
        self.0.write().await.remove(&line_key(app.as_str(), id));
    }

    pub(super) async fn snapshot(&self, traffic: &Traffic) -> BTreeMap<String, ProbeResult> {
        let mut probes = self.0.write().await;
        probes.retain(|key, result| !traffic.supersedes(key, result));
        probes.clone()
    }

    async fn store(&self, results: BTreeMap<String, ProbeResult>) {
        let mut probes = self.0.write().await;
        for (key, result) in results {
            if probes
                .get(&key)
                .is_none_or(|previous| previous.started_at <= result.started_at)
            {
                probes.insert(key, result);
            }
        }
    }
}

pub(super) fn line_key(app: &str, id: &str) -> String {
    format!("{app}/{id}")
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ProbeResult {
    #[serde(skip)]
    started_at: DateTime<Utc>,
    outcome: &'static str,
    status: Option<u16>,
    pub(super) latency: u64,
    request_url: Option<String>,
    model: Option<String>,
    error: Option<String>,
    insufficient_balance: bool,
}

impl ProbeResult {
    fn failed(error: String, started_at: DateTime<Utc>) -> Self {
        Self {
            started_at,
            outcome: "failed",
            status: None,
            latency: 0,
            request_url: None,
            model: None,
            error: Some(error),
            insufficient_balance: false,
        }
    }
}

#[tauri::command]
pub(super) async fn z_key(
    state: State<'_, AppState>,
    app: String,
    id: String,
) -> Result<String, String> {
    let app = client(&app)?;
    let provider = load_line(&state.db, &app, &id)?;
    Ok(Line::from_provider(&app, &provider)?.key)
}

pub(super) fn load_line(db: &Database, app: &AppType, id: &str) -> Result<Provider, String> {
    if id == DIRECT_BACKUP {
        return Err("线路不存在。".into());
    }
    db.get_provider_by_id(id, app)?
        .ok_or_else(|| "线路不存在。".into())
}

#[tauri::command]
pub(super) async fn z_delete_line(
    state: State<'_, AppState>,
    app: String,
    id: String,
) -> Result<(), String> {
    let _guard = LIFECYCLE.lock().await;
    let app = client(&app)?;
    let mode = controller::app_mode_view(&state, &app)?;
    let active = mode.attached || control::virtual_route(&app).is_some();
    if id == DIRECT_BACKUP || !state.db.provider_exists(&id, &app)? {
        return Err("线路不存在。".into());
    }
    if active
        && [
            mode.route_provider_id,
            control::virtual_route(&app),
            control::preferred_primary(&state.db, &app),
        ]
        .into_iter()
        .flatten()
        .any(|route| route == id)
    {
        return Err("请先断开接管，或切换主线路。".into());
    }
    state
        .proxy_service
        .remove_from_failover_queue(&app, &id)
        .await?;
    state.db.delete_provider(&app, &id)?;
    if control::preferred_primary(&state.db, &app).as_deref() == Some(id.as_str()) {
        let key = format!("zrouter.primary.{}", app.as_str());
        let _ = state.db.delete_setting(&key);
    }
    super::balance::clear(&state.db, &app, &id)?;
    super::routing::remove_split_target(&state.db, &app, &id)?;
    Ok(())
}

pub(crate) fn can_probe_model(app: &AppType, provider: &Provider) -> bool {
    Line::from_provider(app, provider).is_ok_and(|line| !line.model.is_empty())
}

fn probe_payload(format: &str, model: &str) -> Value {
    let messages = json!([{"role":"user","content":"Reply OK"}]);
    match format {
        "openai_responses" => json!({
            "model": model, "instructions": "Reply with OK.",
            "input": [{"role": "user", "content": [{"type": "input_text", "text": "Reply OK"}]}],
            "store": false, "stream": true, "max_output_tokens": 16
        }),
        "gemini_native" => json!({
            "contents": [{"parts":[{"text":"Reply OK"}]}],
            "generationConfig":{"maxOutputTokens":1}
        }),
        _ => json!({"model":model, "messages":messages, "max_tokens":1}),
    }
}

fn probe_url(app: &AppType, base: &Url, format: &str, model: &str) -> Result<Url, String> {
    let path = base.path().trim_end_matches('/');
    let root = upstream::base_path(path);
    let mut base = base.clone();
    if format == "gemini_native" {
        let version = if *app == AppType::Gemini {
            root.rsplit('/')
                .next()
                .filter(|part| matches!(*part, "v1" | "v1beta" | "v1alpha"))
        } else {
            None
        };
        let prefix = version
            .and_then(|version| root.strip_suffix(version))
            .unwrap_or(root)
            .trim_end_matches('/');
        let version = version.unwrap_or("v1beta");
        if *app == AppType::Gemini {
            base.set_path(&format!(
                "{prefix}/{version}/models/{model}:generateContent"
            ));
            return Ok(base);
        }
        let endpoint = format!("/{version}/models/{model}:generateContent");
        let target = crate::proxy::gemini_url::build_gemini_native_url(base.as_str(), &endpoint);
        return Url::parse(&target).map_err(|_| "Gemini 探活 URL 无效。".into());
    }

    let resource = match format {
        "openai_chat" => "/chat/completions",
        "openai_responses" => "/responses",
        "anthropic" => "/messages",
        _ => return Err("该线路的协议不支持探活。".into()),
    };
    if path.ends_with(resource) {
        // An explicitly pasted inference endpoint can be probed as supplied.
        base.set_path(path);
        return Ok(base);
    }
    base.set_path(root);
    let endpoint = if *app == AppType::Codex && format != "anthropic" {
        resource.to_owned()
    } else {
        format!("/v1{resource}")
    };
    let adapter = crate::proxy::providers::get_adapter(app).ok_or("找不到上游协议适配器。")?;
    Url::parse(&adapter.build_url(base.as_str(), &endpoint)).map_err(|_| "探活 URL 无效。".into())
}

async fn probe(
    app: &AppType,
    provider: &Provider,
    listen: &crate::proxy::types::GlobalProxyConfig,
) -> ProbeResult {
    let started_at = Utc::now();
    probe_upstream(app, provider, listen, started_at)
        .await
        .unwrap_or_else(|error| ProbeResult::failed(error, started_at))
}

async fn probe_upstream(
    app: &AppType,
    provider: &Provider,
    listen: &crate::proxy::types::GlobalProxyConfig,
    started_at: DateTime<Utc>,
) -> Result<ProbeResult, String> {
    let line = Line::from_provider(app, provider)?;
    let start = Instant::now();
    let base = upstream::parse_base_url(&line.endpoint)?;
    let http = upstream::direct_client(
        &base,
        Duration::from_secs(line.timeout.unwrap_or(8).min(15).into()),
    )?;
    let model = if line.format == "gemini_native" {
        crate::proxy::gemini_url::normalize_gemini_model_id(&line.model)
    } else {
        line.model.as_str()
    };
    let target = if model.is_empty()
        || provider.meta.as_ref().and_then(|meta| meta.is_full_url) == Some(true)
    {
        base
    } else {
        probe_url(app, &base, &line.format, model)?
    };
    crate::proxy::upstream_guard::reject_self_forwarding(
        target.as_str(),
        &listen.listen_address,
        listen.listen_port,
    )
    .await
    .map_err(|_| "探活地址指向 Zrouter 自身。")?;
    let request = if model.is_empty() {
        http.get(target.clone())
    } else {
        let auth = match (line.format.as_str(), line.auth.as_str()) {
            ("gemini_native", _) => Auth::GeminiKey,
            ("anthropic", "bearer") => Auth::AnthropicBearer,
            ("anthropic", _) => Auth::AnthropicKey,
            _ => Auth::Bearer,
        };
        let mut request = http
            .post(target.clone())
            .json(&probe_payload(&line.format, model));
        if line.format == "openai_responses" {
            request = request.header(reqwest::header::ACCEPT, "text/event-stream");
        }
        if let Some(user_agent) = provider
            .meta
            .as_ref()
            .and_then(|meta| meta.custom_user_agent_header().ok().flatten())
        {
            request = request.header(reqwest::header::USER_AGENT, user_agent);
        }
        auth.apply(request, &line.key)
    };
    let result = request.send().await;
    let latency = start.elapsed().as_millis() as u64;
    let mut insufficient_balance = false;
    let (outcome, status, error) = match result {
        Ok(response) if model.is_empty() => ("reachable", Some(response.status().as_u16()), None),
        Ok(response) if response.status().is_success() => {
            ("healthy", Some(response.status().as_u16()), None)
        }
        Ok(response) => {
            let status = response.status().as_u16();
            let (error, balance_error) = upstream::error_excerpt(response, &line.key, 200).await;
            insufficient_balance = balance_error;
            ("failed", Some(status), Some(error))
        }
        Err(error) => (
            "failed",
            None,
            Some(upstream::safe_text(
                &error.without_url().to_string(),
                &line.key,
            )),
        ),
    };
    Ok(ProbeResult {
        started_at,
        outcome,
        status,
        latency,
        request_url: Some(upstream::safe_url(&target, &line.key)),
        model: (!model.is_empty()).then(|| upstream::safe_text(model, &line.key)),
        error,
        insufficient_balance,
    })
}

#[cfg(test)]
mod probe_tests {
    use super::*;
    use crate::route_desktop::tests::serve;
    use axum::{
        http::{HeaderMap, StatusCode},
        routing::post,
        Json, Router,
    };

    #[test]
    fn responses_probe_respects_the_codex_root_and_proxy_paths() {
        for (base, expected) in [
            ("https://example.com", "/v1/responses"),
            ("https://example.com/v1", "/v1/responses"),
            ("https://example.com/v1/", "/v1/responses"),
            ("https://example.com/v1/responses/", "/v1/responses"),
            ("https://example.com/prefix/v1//", "/prefix/v1/responses"),
            ("https://example.com/relay", "/relay/responses"),
            (
                "https://example.com/relay/v1/chat/completions",
                "/relay/v1/responses",
            ),
        ] {
            let base = upstream::parse_base_url(base).unwrap();
            assert_eq!(
                probe_url(&AppType::Codex, &base, "openai_responses", "GPT-Test")
                    .unwrap()
                    .path(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn responses_probe_shows_actual_404_url_model_and_bounded_redacted_body() {
        const KEY: &str = "fixture-secret-key";
        let (origin, task) = serve(Router::new().route(
            "/relay/v1/responses",
            post(|headers: HeaderMap, Json(body): Json<Value>| async move {
                assert_eq!(headers["authorization"], format!("Bearer {KEY}"));
                assert_eq!(body["model"], "Vendor/Case-Model");
                (
                    StatusCode::NOT_FOUND,
                    format!(
                        "unknown model, received credential {KEY}. {}",
                        "报".repeat(250)
                    ),
                )
            }),
        ))
        .await;
        let app = AppType::Codex;
        let db = Database::memory().unwrap();
        let listen = db.get_global_proxy_config().await.unwrap();
        for suffix in ["/relay/v1", "/relay/v1/", "/relay/v1/responses/"] {
            let line: Line = serde_json::from_value(json!({
                "name":"Fixture", "endpoint":format!("{origin}{suffix}"),
                "format":"openai_responses", "model":"Vendor/Case-Model", "auth":"key",
            }))
            .unwrap();
            let mut provider =
                Provider::with_id("fixture".into(), "fixture".into(), Value::Null, None);
            line.apply(&app, &mut provider, KEY).unwrap();
            let result = probe(&app, &provider, &listen).await;
            assert_eq!(result.status, Some(404));
            assert_eq!(result.outcome, "failed");
            assert_eq!(
                result.request_url.unwrap(),
                format!("{origin}/relay/v1/responses")
            );
            assert_eq!(result.model.as_deref(), Some("Vendor/Case-Model"));
            let error = result.error.unwrap();
            assert!(error.starts_with("unknown model, received credential [REDACTED]"));
            assert!(!error.contains(KEY));
            assert_eq!(error.chars().count(), 201);
            assert!(error.ends_with('…'));
        }
        task.abort();
    }

    #[tokio::test]
    async fn responses_probe_uses_codex_streaming_shape() {
        let (origin, task) = serve(Router::new().route(
            "/v1/responses",
            post(|headers: HeaderMap, Json(body): Json<Value>| async move {
                assert_eq!(headers["accept"], "text/event-stream");
                assert_eq!(headers["authorization"], "Bearer fixture-key");
                assert_eq!(body["stream"], true);
                assert_eq!(body["store"], false);
                assert_eq!(body["input"][0]["content"][0]["type"], "input_text");
                assert_eq!(body["max_output_tokens"], 16);
                (
                    [("content-type", "text/event-stream")],
                    "event: response.completed\ndata: {}\n\n",
                )
            }),
        ))
        .await;
        let app = AppType::Codex;
        let line: Line = serde_json::from_value(json!({
            "name":"Fixture", "endpoint":format!("{origin}/v1/"),
            "format":"openai_responses", "model":"Case-Model", "auth":"key",
        }))
        .unwrap();
        let mut provider = Provider::with_id("fixture".into(), "fixture".into(), Value::Null, None);
        line.apply(&app, &mut provider, "fixture-key").unwrap();
        let listen = Database::memory()
            .unwrap()
            .get_global_proxy_config()
            .await
            .unwrap();
        let result = probe(&app, &provider, &listen).await;
        assert_eq!(result.status, Some(200));
        assert_eq!(result.outcome, "healthy");
        task.abort();
    }

    #[tokio::test]
    async fn successful_forwarding_supersedes_older_probe_failure_and_supplies_latest_metrics() {
        let db = Database::memory().unwrap();
        let now = Utc::now();
        {
            let conn = db.conn.lock().unwrap();
            conn.execute_batch("
                INSERT INTO providers(id, app_type, name, settings_config)
                VALUES ('shared','claude','Claude','{}'), ('shared','codex','Codex','{}');
                INSERT INTO proxy_request_logs(request_id, provider_id, app_type, model, latency_ms,
                    first_token_ms, output_tokens, status_code, created_at, data_source) VALUES
                    ('day-before', 'shared', 'claude', 'model', 16000, 4162, 882, 200, unixepoch()-86400, 'proxy'),
                    ('error', 'shared', 'claude', 'model', 1, NULL, 0, 502, unixepoch(), 'proxy'),
                    ('import', 'shared', 'codex', 'model', 1, 0, 20000, 200, unixepoch(), 'codex');
            ").unwrap();
        }
        let cache = ProbeCache::default();
        let failed = ProbeResult::failed("Fixture 403".into(), now - chrono::Duration::seconds(2));
        cache
            .store(BTreeMap::from([
                (line_key("claude", "shared"), failed.clone()),
                (line_key("codex", "shared"), failed),
            ]))
            .await;
        assert_eq!(cache.snapshot(&traffic(&db).unwrap()).await.len(), 2);
        db.update_provider_health_with_threshold("shared", &AppType::Claude, true, None, 3)
            .await
            .unwrap();
        let traffic = traffic(&db).unwrap();
        let snapshot = cache.snapshot(&traffic).await;
        assert!(!snapshot.contains_key("claude/shared"));
        assert!(snapshot.contains_key("codex/shared"));
        let recent = traffic.latest.as_ref().unwrap();
        assert_eq!(
            (recent.latency, recent.first_token_ms, recent.output),
            (16000, Some(4162), 882)
        );
        assert!(
            traffic
                .line(&AppType::Claude, "shared")
                .unwrap()
                .last_success_at
                >= Some(now)
        );
        let newer_failure =
            ProbeResult::failed("Fixture 403".into(), now + chrono::Duration::seconds(1));
        cache
            .store(BTreeMap::from([(
                line_key("claude", "shared"),
                newer_failure,
            )]))
            .await;
        assert!(cache.snapshot(&traffic).await.contains_key("claude/shared"));
    }
}

#[tauri::command]
pub(super) async fn z_probe(
    state: State<'_, AppState>,
    cache: State<'_, ProbeCache>,
    app: Option<String>,
    id: Option<String>,
) -> Result<BTreeMap<String, ProbeResult>, String> {
    let global = state.db.get_global_proxy_config().await?;
    let mut work = vec![];
    for kind in CLIENTS {
        if app.as_deref().is_some_and(|filter| filter != kind.as_str()) {
            continue;
        }
        if let Some(id) = &id {
            work.push((kind.clone(), load_line(&state.db, &kind, id)?));
        } else {
            work.extend(
                state
                    .db
                    .get_all_providers(&kind)?
                    .into_values()
                    .filter(|row| row.id != DIRECT_BACKUP)
                    .map(|row| (kind.clone(), row)),
            );
        }
    }
    use futures::{stream, StreamExt};
    let results = stream::iter(work.into_iter().map(|(app, row)| {
        let global = &global;
        async move {
            let value = probe(&app, &row, global).await;
            (line_key(app.as_str(), &row.id), value)
        }
    }))
    .buffer_unordered(6)
    .collect::<BTreeMap<_, _>>()
    .await;
    cache.store(results.clone()).await;
    Ok(results)
}

#[tauri::command]
pub(super) async fn z_mascot(handle: AppHandle, state: String) -> Result<Option<String>, String> {
    if !matches!(state.as_str(), "online" | "failover" | "idle" | "error") {
        return Err("未知看板状态。".into());
    }
    let relative = format!("mascot/{state}.png");
    let mut paths = vec![super::companion::media_dir().join(&relative)];
    if let Ok(bundle) = handle.path().resource_dir() {
        paths.push(bundle.join(relative));
    }
    for path in paths {
        if std::fs::metadata(&path)
            .is_ok_and(|meta| meta.is_file() && meta.len() <= 20 * 1024 * 1024)
        {
            if let Ok(bytes) = std::fs::read(path) {
                if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
                    return Ok(Some(format!(
                        "data:image/png;base64,{}",
                        STANDARD.encode(bytes)
                    )));
                }
            }
        }
    }
    Ok(None)
}

pub(super) async fn recover_primary(
    state: &AppState,
    app: &AppType,
) -> Result<Option<(String, ProbeResult)>, String> {
    check_primary(state, app, None).await
}

// A manual retry must target the exact selected primary, even if the UI is stale.
pub(super) async fn check_primary(
    state: &AppState,
    app: &AppType,
    manual: Option<&str>,
) -> Result<Option<(String, ProbeResult)>, String> {
    let revision = state.db.route_revision(app);
    let mode = controller::app_mode_view(state, app)?;
    let Some(id) = control::preferred_primary(&state.db, app) else {
        return Ok(None);
    };
    let status = state.proxy_service.get_status().await?;
    let current = status
        .active_targets
        .iter()
        .find(|active| active.app_type == app.as_str())
        .map(|active| active.provider_id.as_str());
    if !status.running || (!mode.attached && control::virtual_route(app).is_none()) {
        return Ok(None);
    }

    if manual.is_some_and(|wanted| wanted != id) {
        return Err("主线路已改变，请刷新后重试。".into());
    }
    let switched_away = current.is_some_and(|active| active != id);
    let config = state.db.get_proxy_config_for_app(app).await?;
    let desktop = super::routing::enabled(&state.db, app);
    let router = state.proxy_service.provider_router().await;
    let circuit = if let Some(router) = router.as_ref().filter(|_| desktop) {
        router.circuits(app).await.get(&id).copied()
    } else {
        None
    };
    use crate::proxy::circuit_breaker::CircuitState;
    match circuit.map(|circuit| circuit.state) {
        Some(CircuitState::Open) => {
            // Do not start a paid heartbeat immediately after the breaker trips.
            let elapsed = u64::from(config.circuit_timeout_seconds)
                .saturating_sub(circuit.unwrap().remaining_seconds);
            if manual.is_none()
                && elapsed < u64::from(control::Preferences::read(&state.db)?.probe_interval)
            {
                return Ok(None);
            }
        }
        Some(CircuitState::HalfOpen) => {}
        _ if manual.is_some() || !switched_away || !config.auto_failover_enabled => {
            return Ok(None)
        }
        _ => {}
    }
    let provider = load_line(&state.db, app, &id)?;
    let global = state.db.get_global_proxy_config().await?;
    if !can_probe_model(app, &provider)
        || (desktop && super::budget::status(&state.db)?.blocked.is_some())
    {
        return Ok(None);
    }
    let permit = if let Some(router) = router.as_ref().filter(|_| desktop) {
        let permit = if circuit.is_some_and(|c| c.state == CircuitState::Open) {
            let Some(permit) = router.reserve_cooldown_probe(app, &id).await else {
                return Ok(None);
            };
            permit
        } else {
            router.allow_provider_request(&id, app).await
        };
        if !permit.allowed {
            return Ok(None);
        }
        Some(permit)
    } else {
        None
    };
    if state.db.route_revision(app) != revision || !control::is_attached(app) {
        return Ok(None);
    }
    let result = probe(app, &provider, &global).await;
    if state.db.route_revision(app) != revision || !control::is_attached(app) {
        return Ok(None);
    }
    if let Some((router, permit)) = router.as_ref().zip(permit.as_ref()) {
        router
            .settle_attempt(
                &id,
                app,
                Some(permit),
                result.outcome == "healthy",
                result.status,
                None,
            )
            .await?;
    }

    if switched_away && config.auto_failover_enabled && result.outcome == "healthy" {
        let _guard = LIFECYCLE.lock().await;
        if control::preferred_primary(&state.db, app).as_ref() == Some(&id)
            && state.db.route_revision(app) == revision
            && state
                .db
                .get_proxy_config_for_app(app)
                .await?
                .auto_failover_enabled
        {
            if !desktop {
                state
                    .proxy_service
                    .forget_circuit_breakers(app, Some(&id))
                    .await;
            }
            let switched = if mode.attached {
                controller::record_failover_route(state, app, &id, revision).await?
            } else if control::switch_virtual_route(app, &id) {
                state.db.advance_route_revision(app);
                state.proxy_service.set_active_target(app, &provider).await;
                true
            } else {
                false
            };
            if switched {
                record_event(
                    &state.db,
                    app,
                    &provider,
                    "recovery",
                    result.status.unwrap_or(200),
                    result.latency,
                );
            }
        }
    }
    Ok(Some((id, result)))
}

#[tauri::command]
pub(super) async fn z_retry_primary(
    state: State<'_, AppState>,
    cache: State<'_, ProbeCache>,
    app: String,
    id: String,
) -> Result<ProbeResult, String> {
    let app = client(&app)?;
    if super::budget::status(&state.db)?.blocked.is_some() {
        return Err("已触发本地安全限额，未发送探活请求。".into());
    }
    let (_, result) = check_primary(&state, &app, Some(&id))
        .await?
        .ok_or("未重试。请确认该主线仍在熔断、已配置模型且没有正在进行的探活。")?;
    cache
        .store(BTreeMap::from([(
            line_key(app.as_str(), &id),
            result.clone(),
        )]))
        .await;
    Ok(result)
}

pub(super) fn start(handle: AppHandle, state: AppState) {
    tauri::async_runtime::spawn(async move {
        let mut checked = Instant::now();
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            shell::update_status(&handle, &state).await;
            let Ok(prefs) = control::Preferences::read(&state.db) else {
                continue;
            };
            if checked.elapsed() >= Duration::from_secs(prefs.probe_interval.into()) {
                checked = Instant::now();
                let cache = handle.state::<ProbeCache>();
                for app in CLIENTS {
                    if let Ok(Some((id, result))) = recover_primary(&state, &app).await {
                        cache
                            .store(BTreeMap::from([(line_key(app.as_str(), &id), result)]))
                            .await;
                    }
                }
            }
        }
    });
}

#[derive(Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Traffic {
    latest: Option<SuccessMetrics>,
    lines: BTreeMap<String, LineTraffic>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct LineTraffic {
    last_success_at: Option<DateTime<Utc>>,
    failed: bool,
    metrics: Option<SuccessMetrics>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct SuccessMetrics {
    latency: u64,
    first_token_ms: Option<u64>,
    output: u64,
    #[serde(skip)]
    order: (i64, i64),
}

impl Traffic {
    fn supersedes(&self, key: &str, probe: &ProbeResult) -> bool {
        probe.outcome == "failed"
            && self.lines.get(key).is_some_and(|line| {
                line.last_success_at
                    .is_some_and(|success| success >= probe.started_at)
            })
    }

    pub(super) fn line(&self, app: &AppType, id: &str) -> Option<&LineTraffic> {
        self.lines.get(&line_key(app.as_str(), id))
    }
}

impl LineTraffic {
    pub(super) fn latency(&self) -> Option<u64> {
        self.metrics.as_ref().map(|metrics| metrics.latency)
    }

    pub(super) fn ttft(&self) -> Option<u64> {
        self.metrics
            .as_ref()
            .and_then(|metrics| metrics.first_token_ms)
    }

    pub(super) fn speed(&self) -> Option<f64> {
        let metrics = self.metrics.as_ref()?;
        let ttft = metrics.first_token_ms?;
        if metrics.output == 0 || metrics.latency <= ttft {
            return None;
        }
        Some(metrics.output as f64 / ((metrics.latency - ttft) as f64 / 1000.0))
    }
}

pub(super) fn traffic(db: &Database) -> Result<Traffic, crate::AppError> {
    let conn = crate::database::lock_conn!(db.conn);
    let mut stmt = conn.prepare(
        "
        SELECT v.app_type, v.id, h.last_success_at, COALESCE(h.is_healthy = 0, 0),
               p.rowid, p.created_at, p.latency_ms, p.first_token_ms, p.output_tokens
        FROM providers v
        LEFT JOIN provider_health h ON h.app_type = v.app_type AND h.provider_id = v.id
        LEFT JOIN proxy_request_logs p ON p.rowid = (
            SELECT r.rowid FROM proxy_request_logs r
            WHERE r.provider_id = v.id AND r.app_type = v.app_type
              AND COALESCE(r.data_source, 'proxy') = 'proxy' AND r.status_code BETWEEN 200 AND 299
            ORDER BY r.created_at DESC, r.rowid DESC LIMIT 1
        )
        WHERE v.app_type IN ('claude', 'codex', 'gemini') AND v.id != ?1
    ",
    )?;
    let mut rows = stmt.query([DIRECT_BACKUP])?;
    let mut result = Traffic::default();
    while let Some(row) = rows.next()? {
        let key = line_key(&row.get::<_, String>(0)?, &row.get::<_, String>(1)?);
        let metrics = if let Some(seq) = row.get::<_, Option<i64>>(4)? {
            Some(SuccessMetrics {
                order: (row.get(5)?, seq),
                latency: row.get(6)?,
                first_token_ms: row.get(7)?,
                output: row.get(8)?,
            })
        } else {
            None
        };
        let last_success_at = row
            .get::<_, Option<String>>(2)?
            .and_then(|raw| raw.parse::<DateTime<Utc>>().ok())
            .max(
                metrics
                    .as_ref()
                    .and_then(|value| DateTime::from_timestamp(value.order.0, 0)),
            );
        if let Some(metrics) = metrics.as_ref().filter(|value| {
            result
                .latest
                .as_ref()
                .is_none_or(|latest| latest.order < value.order)
        }) {
            result.latest = Some(metrics.clone());
        }
        result.lines.insert(
            key,
            LineTraffic {
                last_success_at,
                failed: row.get(3)?,
                metrics,
            },
        );
    }
    Ok(result)
}

pub(super) fn init(db: &Database) -> Result<(), String> {
    super::budget::init(db)?;
    super::traffic::init(db)?;
    super::diagnostics::configure(
        db.get_setting("zrouter.capture_limit")?
            .and_then(|s| s.parse().ok())
            .unwrap_or(200),
    );
    let conn = crate::database::lock_conn!(db.conn);
    conn.execute_batch("
        CREATE TABLE IF NOT EXISTS zrouter_savings (
            request_id TEXT PRIMARY KEY REFERENCES proxy_request_logs(request_id) ON DELETE CASCADE,
            cache REAL, split REAL
        );
        CREATE TABLE IF NOT EXISTS zrouter_events (
            seq INTEGER PRIMARY KEY, created_at INTEGER NOT NULL, app_type TEXT NOT NULL,
            provider_id TEXT NOT NULL, provider_name TEXT NOT NULL, format TEXT NOT NULL,
            event TEXT NOT NULL, status_code INTEGER NOT NULL, latency_ms INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS zrouter_events_scope ON zrouter_events(app_type, provider_id, event);
        PRAGMA secure_delete = ON;
    ").map_err(|e| e.to_string())
}

pub(crate) fn record_event(
    db: &Database,
    app: &AppType,
    line: &Provider,
    event: &str,
    status: u16,
    latency: u64,
) {
    // Other users of the core don't create the desktop event table.
    if control::preferred_primary(db, app).is_none() {
        return;
    }
    let Ok(conn) = db.conn.lock() else { return };
    let format = line
        .meta
        .as_ref()
        .and_then(|meta| meta.api_format.as_deref())
        .unwrap_or_default();
    let _ = conn.execute(
        "INSERT INTO zrouter_events(created_at,app_type,provider_id,provider_name,format,event,status_code,latency_ms)
         VALUES (unixepoch(),?1,?2,?3,?4,?5,?6,?7)",
        rusqlite::params![app.as_str(), line.id, line.name, format, event, status, latency],
    );
}

#[derive(Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(super) struct Filters {
    app: String,
    provider: String,
    status: u16,
    page: u32,
    export: bool,
    events: bool,
    days: u8,
    trend: bool,
}

impl Default for Filters {
    fn default() -> Self {
        Self {
            app: String::new(),
            provider: String::new(),
            status: 0,
            page: 0,
            export: false,
            events: true,
            days: 7,
            trend: false,
        }
    }
}

#[tauri::command]
pub(super) async fn z_logs(state: State<'_, AppState>, filters: Filters) -> Result<Value, String> {
    let db = state.db.clone();
    tauri::async_runtime::spawn_blocking(move || query_logs(&db, filters))
        .await
        .map_err(|e| e.to_string())?
}

pub(super) fn query_logs(db: &Database, f: Filters) -> Result<Value, String> {
    use rusqlite::params;
    let fresh_input = crate::services::sql_helpers::fresh_input_sql("p");
    let sources = format!("
        SELECT p.created_at, p.app_type, p.provider_id, COALESCE(v.name, p.provider_id) AS name,
               COALESCE(CASE WHEN json_valid(v.meta) THEN json_extract(v.meta, '$.apiFormat') END, '') AS format,
               'request' AS event, p.status_code, p.latency_ms, p.request_model, p.model,
               {fresh_input} AS input, p.output_tokens AS output, p.cache_read_tokens AS cache_read,
               p.cache_creation_tokens AS cache_creation, p.reasoning_tokens AS reasoning,
               p.total_cost_usd AS cost, p.pricing_known, p.request_id AS event_id, p.first_token_ms,
               CASE WHEN p.status_code >= 400 THEN p.error_message END AS failure
        FROM proxy_request_logs p LEFT JOIN providers v ON p.provider_id=v.id AND p.app_type=v.app_type
        WHERE p.created_at >= ?7 AND COALESCE(p.data_source,'proxy')='proxy'
        UNION ALL
        SELECT created_at, app_type, provider_id, provider_name, format, event, status_code, latency_ms,
               NULL, NULL, 0, 0, 0, 0, 0, '0', NULL, 'event-' || seq, NULL, NULL
        FROM zrouter_events WHERE ?4 AND created_at >= ?7
    ");
    const FILTER: &str = "WHERE (?1 = '' OR app_type = ?1) AND (?2 = '' OR provider_id = ?2) AND (?3 = 0 OR status_code = ?3)";
    let conn = crate::database::lock_conn!(db.conn);
    let days = if f.days == 1 { 1 } else { 7 };
    let start: i64 = conn
        .query_row(
            "SELECT unixepoch(date('now','localtime',?1),'utc')",
            [format!("-{} days", days - 1)],
            |row| row.get(0),
        )
        .map_err(|e| e.to_string())?;
    let limit = if f.export { -1 } else { 60 };
    let offset = if f.export { 0 } else { u64::from(f.page) * 60 };
    let mut statement = conn
        .prepare(&format!(
            "WITH rows AS ({sources}) SELECT * FROM rows {FILTER}
         ORDER BY created_at DESC, event ASC, provider_id ASC, event_id ASC LIMIT ?5 OFFSET ?6"
        ))
        .map_err(|e| e.to_string())?;
    let rows = statement.query_map(params![f.app, f.provider, f.status, f.events, limit, offset, start], |row| {
        Ok(json!({
            "time": row.get::<_, i64>(0)?, "app": row.get::<_, String>(1)?, "providerId": row.get::<_, String>(2)?,
            "name": row.get::<_, String>(3)?, "format": row.get::<_, String>(4)?, "event": row.get::<_, String>(5)?,
            "status": row.get::<_, u16>(6)?, "latency": row.get::<_, u64>(7)?,
            "requestModel": row.get::<_, Option<String>>(8)?, "model": row.get::<_, Option<String>>(9)?,
            "input": row.get::<_, u64>(10)?, "output": row.get::<_, u64>(11)?,
            "cacheRead": row.get::<_, u64>(12)?, "cacheCreation": row.get::<_, u64>(13)?,
            "reasoning": row.get::<_, u64>(14)?, "cost": row.get::<_, String>(15)?,
            "pricingKnown": row.get::<_, Option<bool>>(16)?, "eventId": row.get::<_, String>(17)?,
            "firstTokenMs": row.get::<_, Option<u64>>(18)?,
            "insufficientBalance": row.get::<_, Option<String>>(19)?.as_deref()
                .is_some_and(crate::proxy::error_mapper::insufficient_balance),
        }))
    }).map_err(|e| e.to_string())?.collect::<Result<Vec<_>, _>>().map_err(|e| e.to_string())?;
    let mut statement = conn.prepare(&format!(
        "WITH rows AS ({sources}) SELECT app_type,provider_id,MAX(name),
            SUM(event = 'request'), SUM(event = 'request' AND status_code BETWEEN 200 AND 299),
            COALESCE(AVG(CASE WHEN event = 'request' THEN latency_ms END),0.0),
            SUM(event = 'failover'), SUM(input), SUM(output), SUM(cache_read), SUM(cache_creation), SUM(reasoning),
            SUM(CAST(cost AS REAL)), SUM(pricing_known IS 0),
            SUM(event = 'request' AND status_code BETWEEN 200 AND 299 AND input + output + cache_read + cache_creation + reasoning = 0)
        FROM rows {FILTER} GROUP BY app_type,provider_id
        ORDER BY SUM(CAST(cost AS REAL)) DESC, app_type, provider_id"
    )).map_err(|e| e.to_string())?;
    let stats = statement.query_map(params![f.app, f.provider, f.status, true, 0, 0, start], |row| {
        let (input, output, read, creation): (u64, u64, u64, u64) = (row.get(7)?, row.get(8)?, row.get(9)?, row.get(10)?);
        Ok(json!({
            "app":row.get::<_, String>(0)?, "id":row.get::<_, String>(1)?, "name":row.get::<_, String>(2)?,
            "count":row.get::<_, u64>(3)?, "success":row.get::<_, u64>(4)?, "latency":row.get::<_, f64>(5)?,
            "switches":row.get::<_, u64>(6)?, "tokens":input + output + read + creation,
            "input":input, "output":output, "cacheRead":read, "cacheCreation":creation, "reasoning":row.get::<_, u64>(11)?,
            "cost":row.get::<_, f64>(12)?, "unpriced":row.get::<_, u64>(13)?, "missingUsage":row.get::<_, u64>(14)?,
        }))
    }).map_err(|e| e.to_string())?.collect::<Result<Vec<_>, _>>().map_err(|e| e.to_string())?;

    let trend = if f.trend {
        let mut statement = conn.prepare(&format!("
            WITH RECURSIVE calendar(day) AS (
                SELECT date('now','localtime','-6 days')
                UNION ALL SELECT date(day,'+1 day') FROM calendar WHERE day < date('now','localtime')
            ), rows AS ({sources}), sums AS (
                SELECT date(created_at,'unixepoch','localtime') AS day,
                    SUM(CAST(cost AS REAL)) AS cost, SUM(input + output + cache_read + cache_creation) AS tokens
                FROM rows {FILTER} GROUP BY day
            )
            SELECT calendar.day, COALESCE(sums.cost,0.0), COALESCE(sums.tokens,0)
            FROM calendar LEFT JOIN sums ON sums.day=calendar.day ORDER BY calendar.day
        ")).map_err(|e| e.to_string())?;
        let earliest: i64 = conn
            .query_row(
                "SELECT unixepoch(date('now','localtime','-6 days'),'utc')",
                [],
                |row| row.get(0),
            )
            .map_err(|e| e.to_string())?;
        let sample = statement.query_map(params![f.app, f.provider, f.status, false, 0, 0, earliest], |row| {
            Ok(json!({"day":row.get::<_, String>(0)?, "cost":row.get::<_, f64>(1)?, "tokens":row.get::<_, u64>(2)?}))
        }).map_err(|e| e.to_string())?.collect::<Result<Vec<_>, _>>().map_err(|e| e.to_string())?;
        sample
    } else {
        Vec::new()
    };
    let mut quality = Vec::new();
    let mut savings = Value::Null;
    if f.trend {
        savings = conn
            .query_row(
                "SELECT sum(s.cache),sum(s.split),count(s.cache),count(s.split)
            FROM zrouter_savings s JOIN proxy_request_logs p USING(request_id)
            WHERE p.created_at>=?1 AND (?2='' OR p.app_type=?2) AND (?3='' OR p.provider_id=?3)
            AND (?4=0 OR p.status_code=?4) AND p.status_code BETWEEN 200 AND 299",
                params![start, f.app, f.provider, f.status],
                |r| {
                    Ok(json!({
                        "cache":r.get::<_,Option<f64>>(0)?, "split":r.get::<_,Option<f64>>(1)?,
                        "cacheCount":r.get::<_,i64>(2)?, "splitCount":r.get::<_,i64>(3)?
                    }))
                },
            )
            .map_err(|e| e.to_string())?;
        let mut q = conn.prepare("SELECT app_type,provider_id,(unixepoch()-created_at)/3600,
                count(*),sum(status_code BETWEEN 200 AND 299),avg(latency_ms),sum(status_code=429),sum(status_code>=500)
            FROM proxy_request_logs WHERE created_at>unixepoch()-86400 AND created_at<=unixepoch()
            AND coalesce(data_source,'proxy')='proxy' AND (?1='' OR app_type=?1) AND (?2='' OR provider_id=?2)
            GROUP BY 1,2,3 ORDER BY 1,2,3 DESC").map_err(|e|e.to_string())?;
        quality = q.query_map(params![f.app,f.provider], |r| Ok(json!({
            "app":r.get::<_,String>(0)?, "id":r.get::<_,String>(1)?, "hour":r.get::<_,i64>(2)?,
            "count":r.get::<_,i64>(3)?, "ok":r.get::<_,i64>(4)?, "ms":r.get::<_,f64>(5)?,
            "limited":r.get::<_,i64>(6)?, "errors":r.get::<_,i64>(7)?
        }))).map_err(|e|e.to_string())?.collect::<Result<Vec<_>,_>>().map_err(|e|e.to_string())?;
    }
    Ok(json!({"rows":rows, "stats":stats, "trend":trend,"quality":quality,"savings":savings}))
}

#[tauri::command]
pub(super) async fn z_clear_logs(state: State<'_, AppState>) -> Result<(), String> {
    let db = state.db.clone();
    tauri::async_runtime::spawn_blocking(move || clear_logs(&db))
        .await
        .map_err(|error| error.to_string())?
}

pub(super) fn clear_logs(db: &Database) -> Result<(), String> {
    let mut conn = crate::database::lock_conn!(db.conn);
    let tx = conn.transaction().map_err(|error| error.to_string())?;
    tx.execute(
        "DELETE FROM proxy_request_logs WHERE COALESCE(data_source,'proxy')='proxy'",
        [],
    )
    .map_err(|error| error.to_string())?;
    tx.execute("DELETE FROM zrouter_savings", [])
        .map_err(|e| e.to_string())?;
    super::diagnostics::clear();
    tx.execute("DELETE FROM zrouter_events", [])
        .map_err(|error| error.to_string())?;
    tx.commit().map_err(|error| error.to_string())
}

#[tauri::command]
pub(super) async fn z_copy_url(
    state: State<'_, AppState>,
    app: String,
    id: String,
) -> Result<(), String> {
    let db = state.db.clone();
    tauri::async_runtime::spawn_blocking(move || {
        let app = client(&app)?;
        let row = load_line(&db, &app, &id)?;
        let line = Line::from_provider(&app, &row)?;
        arboard::Clipboard::new()
            .and_then(|mut clipboard| clipboard.set_text(line.endpoint))
            .map_err(|_| "无法访问系统剪贴板。".to_string())
    })
    .await
    .map_err(|e| e.to_string())?
}

fn parse_semver(tag: &str) -> Option<(u64, u64, u64)> {
    let clean = tag.trim().trim_start_matches(['v', 'V']);
    let mut parts = clean.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch_part = parts.next()?.split(['-', '+']).next()?;
    let patch = patch_part.parse().ok()?;
    Some((major, minor, patch))
}

#[tauri::command]
pub(super) async fn z_check_update() -> Result<Value, String> {
    let current = env!("CARGO_PKG_VERSION");
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .user_agent(concat!("Zrouter/", env!("CARGO_PKG_VERSION")))
        .build()
        .map_err(|_| "无法初始化更新检查客户端。".to_string())?;
    let response = client
        .get("https://api.github.com/repos/zxa1one/Zrouter/releases/latest")
        .header(reqwest::header::ACCEPT, "application/vnd.github+json")
        .send()
        .await
        .map_err(|_| "检查更新失败，请检查网络连接。".to_string())?;
    if !response.status().is_success() {
        return Err(format!("GitHub 返回 HTTP {}，请稍后再试。", response.status().as_u16()));
    }
    let body: Value = response
        .json()
        .await
        .map_err(|_| "无法解析 GitHub Release 响应。".to_string())?;
    let tag = body["tag_name"].as_str().unwrap_or_default();
    let latest = tag.trim_start_matches(['v', 'V']);
    let url = body["html_url"]
        .as_str()
        .filter(|s| s.starts_with("https://github.com/"))
        .unwrap_or("https://github.com/zxa1one/Zrouter/releases");
    let has_update = match (parse_semver(current), parse_semver(tag)) {
        (Some(c), Some(l)) => l > c,
        _ => false,
    };
    let notes = body["body"]
        .as_str()
        .map(|s| s.chars().take(400).collect::<String>())
        .unwrap_or_default();
    Ok(json!({
        "current": current,
        "latest": latest,
        "hasUpdate": has_update,
        "url": url,
        "notes": notes,
    }))
}

#[tauri::command]
pub(super) async fn z_export_csv(
    handle: AppHandle,
    content: String,
) -> Result<Option<String>, String> {
    use tauri_plugin_dialog::DialogExt;
    let (send, receive) = tokio::sync::oneshot::channel();
    handle
        .dialog()
        .file()
        .add_filter("CSV", &["csv"])
        .set_file_name("Zrouter-logs.csv")
        .save_file(move |file| {
            let _ = send.send(file);
        });
    let Some(path) = receive.await.map_err(|_| "保存对话框已关闭。")? else {
        return Ok(None);
    };
    let path = path.into_path().map_err(|_| "无法读取选中的保存路径。")?;
    let safe_csv = crate::proxy::traffic_optimizer::privacy::sanitize_csv_export(&content);
    crate::config::atomic_write_private(&path, safe_csv.as_bytes()).map_err(|e| e.to_string())?;
    Ok(Some(path.display().to_string()))
}
