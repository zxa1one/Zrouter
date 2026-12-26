mod authenticity;
mod backup;
pub(crate) mod codex_session_repair;
pub(crate) mod diagnostics;
pub(crate) mod balance;
pub(crate) mod billing;
pub(crate) mod budget;
mod companion;
pub(crate) mod control;
mod migration;
mod models;
pub(crate) mod monitor;
mod notification;
mod recovery;
pub(crate) mod routing;
pub(crate) mod secrets;
mod shell;
mod site_bill;
mod storage;
pub(crate) mod traffic;
mod upstream;

use std::sync::Arc;

use control::*;
use monitor::*;
use serde::Serialize;
use tauri::{Manager, RunEvent, State};
use tokio::sync::Mutex;

use crate::mode::controller;
use crate::{commands, AppState, AppType, Database};

const CLIENTS: [AppType; 3] = [AppType::Claude, AppType::Codex, AppType::Gemini];
pub(crate) const DIRECT_BACKUP: &str = "cc-route-direct-backup";
static LIFECYCLE: Mutex<()> = Mutex::const_new(());

fn client(name: &str) -> Result<AppType, String> {
    CLIENTS
        .into_iter()
        .find(|app| app.as_str() == name)
        .ok_or_else(|| format!("不支持的客户端：{name}"))
}

fn live_config(app: &AppType) -> Result<serde_json::Value, EnableError> {
    use crate::config::{get_claude_settings_path, read_json_file};
    use crate::gemini_config::{env_to_json, get_gemini_settings_path, read_gemini_env};
    use serde_json::{json, Value};

    backup::validate_targets(&backup::paths(app))?;
    let snapshot: Result<Value, crate::AppError> = match app {
        AppType::Claude => {
            let path = get_claude_settings_path();
            if path.try_exists().map_err(|e| e.to_string())? {
                read_json_file(&path)
            } else {
                Ok(json!({}))
            }
        }
        AppType::Codex => {
            if crate::get_codex_auth_path()
                .try_exists()
                .map_err(|e| e.to_string())?
                || crate::get_codex_config_path()
                    .try_exists()
                    .map_err(|e| e.to_string())?
            {
                crate::read_codex_live_settings()
            } else {
                Ok(json!({ "auth": {}, "config": "" }))
            }
        }
        AppType::Gemini => {
            let mut config = env_to_json(&read_gemini_env().map_err(|e| e.to_string())?);
            let path = get_gemini_settings_path();
            if path.try_exists().map_err(|e| e.to_string())? {
                config["config"] = read_json_file(&path).map_err(|e| e.to_string())?;
            }
            Ok(config)
        }
        _ => return Err("不支持的客户端。".into()),
    };
    let settings = snapshot.map_err(|e| e.to_string())?;
    if !settings.is_object() {
        return Err("无法保存原连接配置：客户端配置的根节点必须是对象。".into());
    }
    Ok(settings)
}

fn direct_config(app: &AppType) -> Result<serde_json::Value, EnableError> {
    let settings = live_config(app)?;
    let points_to_local_proxy = live_endpoints(app, &settings)
        .iter()
        .any(|url| is_local_endpoint(url))
        || (*app == AppType::Codex
            && settings["config"]
                .as_str()
                .is_some_and(crate::codex_config::codex_config_has_official_proxy_route));
    if points_to_local_proxy
        || crate::services::ProxyService::config_has_proxy_placeholder(app, &settings)
    {
        let name = match app {
            AppType::Claude => "Claude Code",
            AppType::Codex => "Codex CLI",
            AppType::Gemini => "Gemini CLI",
            _ => app.as_str(),
        };
        return Err(EnableError::ClientConflict(name.to_owned()));
    }
    Ok(settings)
}

fn is_local_endpoint(endpoint: &str) -> bool {
    let endpoint = endpoint.trim();
    crate::proxy::http_client::is_loopback_url(endpoint)
        || (!endpoint.contains("://")
            && crate::proxy::http_client::is_loopback_url(&format!(
                "http://{}",
                endpoint.trim_start_matches("//")
            )))
}

fn live_endpoints(app: &AppType, settings: &serde_json::Value) -> Vec<String> {
    let pointer = match app {
        AppType::Claude => "/env/ANTHROPIC_BASE_URL",
        AppType::Gemini => "/env/GOOGLE_GEMINI_BASE_URL",
        AppType::Codex => return codex_live_endpoints(settings["config"].as_str().unwrap_or("")),
        _ => return vec![],
    };
    settings
        .pointer(pointer)
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
        .into_iter()
        .collect()
}

#[cfg(test)]
fn codex_points_to_local_proxy(config: &str) -> bool {
    crate::codex_config::codex_config_has_official_proxy_route(config)
        || codex_live_endpoints(config)
            .iter()
            .any(|url| is_local_endpoint(url))
}

fn codex_live_endpoints(config: &str) -> Vec<String> {
    let Ok(doc) = config.parse::<toml::Value>() else {
        return vec![];
    };
    let profile = doc
        .get("profile")
        .and_then(toml::Value::as_str)
        .and_then(|name| doc.get("profiles")?.get(name));
    let field = |key: &str| {
        profile
            .and_then(|p| p.get(key))
            .or_else(|| doc.get(key))
            .and_then(toml::Value::as_str)
    };
    let endpoints = match field("model_provider") {
        None | Some("openai") => [field("openai_base_url"), field("base_url")],
        Some(active) => [
            doc.get("model_providers")
                .and_then(|providers| providers.get(active))
                .and_then(|p| p.get("base_url"))
                .and_then(toml::Value::as_str),
            field("base_url"),
        ],
    };
    endpoints.into_iter().flatten().map(str::to_owned).collect()
}

fn capture_direct(state: &AppState, app: &AppType) -> Result<(), EnableError> {
    let settings = direct_config(app)?;
    let mut provider =
        crate::Provider::with_id(DIRECT_BACKUP.into(), "原连接配置".into(), settings, None);
    if *app == AppType::Codex {
        let mut official = provider.clone();
        official.category = Some("official".into());
        if crate::proxy::providers::is_codex_official_provider(&official) {
            provider = official;
        }
        crate::services::provider::codex_direct::preflight(&state.db, &provider)
            .map_err(|e| e.to_string())?;
    }
    if *app == AppType::Gemini {
        crate::services::provider::gemini_direct::projection(&provider)
            .map_err(|e| e.to_string())?;
    }
    provider.settings_config = secrets::seal(&provider.id, &provider.settings_config)?;
    state
        .db
        .save_provider(app, &provider)
        .map_err(|e| e.to_string())?;
    state.db.set_current_provider(app, DIRECT_BACKUP)?;
    Ok(())
}

fn clear_backup(state: &AppState, app: &AppType) -> Result<(), String> {
    state
        .db
        .delete_provider(app, DIRECT_BACKUP)
        .map_err(|e| e.to_string())
}

#[tauri::command]
async fn z_codex_trial(state: State<'_, AppState>, enabled: bool, id: String) -> Result<(), String> {
    set_codex_trial(&state, enabled, &id).await
}

#[tauri::command]
async fn z_repair_codex_sessions(
) -> Result<codex_session_repair::CodexSessionRepairReport, String> {
    tokio::task::spawn_blocking(codex_session_repair::repair_all_codex_sessions)
        .await
        .map_err(|e| format!("修复 Codex 会话失败：{e}"))
}

async fn set_codex_trial(state: &AppState, enabled: bool, id: &str) -> Result<(), String> {
    use crate::proxy::codex_ws;
    let _lock = LIFECYCLE.lock().await;
    let app = AppType::Codex;
    let mode = controller::app_mode_view(state, &app)?;
    if !mode.attached || !backup::exists("codex") || !state.proxy_service.is_running().await
        || mode.route_provider_id.as_deref() != Some(id) {
        return Err("请先接管 Codex，并确认当前线路。".into());
    }
    recovery::validate_snapshot("codex")?;
    if enabled {
        if !codex_ws::permitted(&state.db).await {
            return Err("长连接仅适用于智能模式下的单线路。文件复用、分流、自动切换、隐私过滤、聚合或限额保护启用时保留普通连接。".into());
        }
        let (provider, _) = crate::mode::current::routing_providers(&state.db, &app, false)?;
        if !provider.is_some_and(|p| p.id == id && codex_ws::endpoint_for(&p).is_some()) {
            return Err("仅支持使用 HTTPS 的原生 Responses 单线路，且不能有模型映射。".into());
        }
    }
    let previous = codex_ws::selected();
    let saved = state.db.get_setting(codex_ws::DISABLED)?;
    state.db.set_setting(codex_ws::DISABLED, if enabled { "0" } else { "1" })?;
    codex_ws::select(enabled.then(||id.to_owned()));
    if let Err(e) = controller::enter_with_route(state, &app, false, Some(id)).await {
        codex_ws::select(previous);
        match saved {
            Some(value) => state.db.set_setting(codex_ws::DISABLED, &value)?,
            None => state.db.delete_setting(codex_ws::DISABLED)?,
        }
        return Err(e);
    }
    Ok(())
}

async fn detach(state: &AppState, app: &AppType) -> Result<(), String> {
    recovery::validate_snapshot(app.as_str())?;
    let mode = {
        let _lock = controller::lock_settled(state, app)
            .await
            .map_err(|e| e.to_string())?;
        controller::app_mode_view(state, app)?
    };
    if mode.attached || mode.mode != "direct" {
        backup::validate_targets(&backup::paths(app))?;
        if let Err(error) = controller::exit(state, app).await {
            if !backup::exists(app.as_str()) {
                return Err(error);
            }
            backup::replay(app.as_str(), false)?;
            controller::exit(state, app).await?;
        }
    }
    if *app == AppType::Claude && backup::exists(app.as_str()) {
        crate::services::provider::claude_direct::settle_claude_tombstones()
            .map_err(|e| e.to_string())?;
    }
    backup::restore(app.as_str())?;
    if *app == AppType::Codex {
        crate::proxy::codex_ws::select(None);
        if let Ok(report) = tokio::task::spawn_blocking(
            codex_session_repair::repair_codex_sessions_for_detach,
        )
        .await
        {
            if report.repaired_files > 0 {
                log::info!(
                    "[CodexSessionRepair] 断开接管时自动修复 {} 个会话（{} 条压缩摘要，{} 条思维链密文）",
                    report.repaired_files,
                    report.repaired_compaction_items,
                    report.repaired_reasoning_items
                );
            }
        }
    }
    clear_backup(state, app)
}

async fn attach(state: &AppState, app: &AppType, provider_id: &str) -> Result<(), EnableError> {
    if provider_id == DIRECT_BACKUP
        || !state
            .db
            .provider_exists(provider_id, app)
            .map_err(|e| e.to_string())?
    {
        return Err("请先选择线路。".into());
    }
    let mode = controller::app_mode_view(state, app)?;
    if !mode.attached {
        capture_direct(state, app)?;
        if let Err(error) = backup::capture(app.as_str(), &backup::paths(app)) {
            clear_backup(state, app)?;
            return Err(error.into());
        }
    }

    let result = async {
        if !state.proxy_service.is_running().await {
            state.proxy_service.start().await?;
        }
        let (origin, _) = state.proxy_service.build_proxy_urls().await?;
        recovery::record(app.as_str(), app.as_str(), &origin)?;
        crate::proxy::codex_ws::select_for_attach(&state.db, app, provider_id).await;
        controller::enter_with_route(state, app, false, Some(provider_id)).await
    }
    .await;
    if let Err(error) = result {
        return match detach(state, app).await {
            Ok(()) => Err(error.into()),
            Err(restore) => Err(format!("{error}。恢复仍待处理：{restore}").into()),
        };
    }
    Ok(())
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RouteOverview {
    mode: controller::AppModeView,
    status: crate::proxy::types::ProxyStatus,
    config: crate::proxy::types::GlobalProxyConfig,
    failover: bool,
    circuits: std::collections::BTreeMap<String, crate::proxy::circuit_breaker::CircuitSnapshot>,
}

#[tauri::command]
async fn route_overview(state: State<'_, AppState>, app: String) -> Result<RouteOverview, String> {
    let app = client(&app)?;
    let mode = controller::app_mode_view(state.inner(), &app)?;
    let config = state
        .db
        .get_global_proxy_config()
        .await
        .map_err(|e| e.to_string())?;
    let app_config = state
        .db
        .get_proxy_config_for_app(&app)
        .await
        .map_err(|e| e.to_string())?;
    Ok(RouteOverview {
        mode,
        status: {
            let mut status = state.proxy_service.get_status().await?;
            status.last_error = status.last_error.map(|_| "上次请求失败".into());
            status.active_targets.retain(|target| {
                client(&target.app_type).is_ok_and(|app| control::is_attached(&app))
            });
            status
        },
        config,
        failover: app_config.auto_failover_enabled,
        circuits: if let Some(router) = state.proxy_service.provider_router().await {
            router.circuits(&app).await
        } else {
            Default::default()
        },
    })
}

async fn restore_and_stop(state: &AppState) -> Result<(), String> {
    let _lock = LIFECYCLE.lock().await;
    restore_and_stop_locked(state).await
}

#[cfg(test)]
pub(crate) async fn attach_for_test(
    state: &AppState,
    app: &AppType,
    provider_id: &str,
) -> Result<(), String> {
    attach(state, app, provider_id).await.map_err(|e| format!("{e:?}"))
}

#[cfg(test)]
pub(crate) async fn restore_and_stop_for_test(state: &AppState) -> Result<(), String> {
    restore_and_stop(state).await
}

#[cfg(test)]
pub(crate) fn is_attached_for_test(app: &AppType) -> bool {
    control::is_attached(app)
}

#[cfg(test)]
pub(crate) async fn switch_primary_for_test(
    state: &AppState,
    app: &AppType,
    id: &str,
) -> Result<(), String> {
    let _guard = LIFECYCLE.lock().await;
    if id == DIRECT_BACKUP || !state.db.provider_exists(id, app)? {
        return Err("线路不存在。".into());
    }
    let previous = crate::proxy::codex_ws::selected();
    if *app == AppType::Codex && controller::app_mode_view(state, app)?.attached {
        crate::proxy::codex_ws::select_for_attach(&state.db, app, id).await;
    }
    if let Err(e) = controller::set_route(state, app, id).await {
        if *app == AppType::Codex {
            crate::proxy::codex_ws::select(previous);
        }
        return Err(e);
    }
    if *app == AppType::Codex {
        crate::proxy::codex_ws::notify_route_changed();
    }
    state
        .proxy_service
        .forget_circuit_breakers(app, Some(id))
        .await;
    Ok(())
}

async fn restore_and_stop_locked(state: &AppState) -> Result<(), String> {
    recovery::guard_restore(&state.db)?;
    let mut failures = Vec::new();
    for id in backup::custom_pending()? {
        if let Err(error) = backup::restore(&id) {
            failures.push(error);
        }
    }
    if failures.is_empty() {
        control::reset_virtual_routes();
    }
    for app in CLIENTS {
        let result = detach(state, &app).await;
        if let Err(error) = result {
            failures.push(format!("{}：{error}", app.as_str()));
        }
    }
    if !failures.is_empty() {
        return Err(failures.join("；"));
    }
    if state.proxy_service.is_running().await {
        state.proxy_service.stop().await?;
    }
    Ok(())
}

#[tauri::command]
async fn route_stop(state: State<'_, AppState>) -> Result<(), String> {
    restore_and_stop(state.inner()).await
}

#[derive(serde::Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Line {
    id: Option<String>,
    name: String,
    endpoint: String,
    format: String,
    model: String,
    #[serde(default)]
    models: Vec<models::LineModel>,
    auth: String,
    #[serde(default)]
    timeout: Option<u32>,
    #[serde(default)]
    mappings: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pricing: Option<billing::LinePricing>,
    #[serde(default)]
    balance: Option<balance::Config>,
    #[serde(default)]
    priority: Option<usize>,
    #[serde(default, skip_serializing)]
    backup: bool,
    #[serde(default, skip_serializing)]
    key: String,
}

fn line_spec(app: &AppType, format: &str) -> Result<(&'static str, &'static str), String> {
    match (app, format) {
        (AppType::Claude, "anthropic" | "openai_chat" | "openai_responses" | "gemini_native") => {
            Ok(("ANTHROPIC_BASE_URL", "ANTHROPIC_MODEL"))
        }
        (AppType::Gemini, "gemini_native") => Ok(("GOOGLE_GEMINI_BASE_URL", "GEMINI_MODEL")),
        (AppType::Codex, "openai_chat" | "openai_responses" | "anthropic") => Ok(("", "")),
        _ => Err("该客户端不支持所选的上游协议。".into()),
    }
}

fn line_key(app: &AppType, auth: &str) -> &'static str {
    match (app, auth) {
        (AppType::Gemini, _) => "GEMINI_API_KEY",
        (AppType::Codex, _) => "OPENAI_API_KEY",
        (_, "bearer") => "ANTHROPIC_AUTH_TOKEN",
        _ => "ANTHROPIC_API_KEY",
    }
}

impl Line {
    fn from_provider(app: &AppType, provider: &crate::Provider) -> Result<Self, String> {
        let meta = provider.meta.as_ref();
        let default_format = match app {
            AppType::Codex => "openai_responses",
            AppType::Gemini => "gemini_native",
            _ => "anthropic",
        };
        let format = meta
            .and_then(|meta| meta.api_format.as_deref())
            .unwrap_or(default_format);
        let (url_field, model_field) = line_spec(app, format)?;
        let key_field = meta
            .and_then(|meta| meta.api_key_field.as_deref())
            .unwrap_or("");
        let auth = if key_field == "ANTHROPIC_AUTH_TOKEN" {
            "bearer"
        } else {
            "key"
        };
        let config = &provider.settings_config;
        let (endpoint, model, key) = if *app == AppType::Codex {
            let raw = config["config"].as_str().unwrap_or_default();
            let doc: toml_edit::DocumentMut = raw.parse().map_err(|_| "无法读取线路配置。")?;
            (
                doc["model_providers"]["cc_route"]["base_url"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                doc["model"].as_str().unwrap_or_default().to_owned(),
                config["auth"]["OPENAI_API_KEY"]
                    .as_str()
                    .unwrap_or_default(),
            )
        } else {
            (
                config["env"][url_field]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                config["env"][model_field]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                config["env"][line_key(app, auth)]
                    .as_str()
                    .unwrap_or_default(),
            )
        };
        let models = models::configured(config, &model)?;
        Ok(Self {
            id: Some(provider.id.clone()),
            name: provider.name.clone(),
            endpoint,
            model,
            models,
            format: format.into(),
            auth: auth.into(),
            key: key.into(),
            timeout: meta.and_then(|meta| meta.zrouter_timeout),
            mappings: meta
                .map(|meta| meta.zrouter_models.clone())
                .unwrap_or_default(),
            pricing: meta.and_then(|meta| meta.zrouter_pricing.clone()),
            balance: meta.and_then(|meta| meta.zrouter_balance.clone()),
            priority: provider.sort_index,
            backup: false,
        })
    }

    fn apply(self, app: &AppType, provider: &mut crate::Provider, key: &str) -> Result<(), String> {
        self.apply_inner(app, provider, key, false)
    }

    fn apply_inner(
        mut self,
        app: &AppType,
        provider: &mut crate::Provider,
        key: &str,
        template: bool,
    ) -> Result<(), String> {
        let (url_field, model_field) = line_spec(app, &self.format)?;
        let endpoint = upstream::parse_base_url(&self.endpoint)?;
        let name = self.name.trim();
        let model = self.model.trim();
        let local = crate::proxy::http_client::is_loopback_url(endpoint.as_str());
        if name.is_empty()
            || (*app == AppType::Codex && model.is_empty())
            || (key.is_empty() && !local && !template)
        {
            return Err(
                "请填写线路名称、API Key，以及 Codex 的上游模型。回环地址可留空 API Key。".into(),
            );
        }
        models::validate(&mut self.models, model)?;

        provider.name = name.to_owned();
        let meta = provider.meta.get_or_insert_with(Default::default);
        meta.api_key_field = match app {
            AppType::Claude => Some(line_key(app, &self.auth).to_owned()),
            AppType::Codex if self.format == "anthropic" => Some(
                if self.auth == "bearer" {
                    "ANTHROPIC_AUTH_TOKEN"
                } else {
                    "ANTHROPIC_API_KEY"
                }
                .into(),
            ),
            _ => None,
        };
        if self
            .timeout
            .is_some_and(|timeout| !(1..=900).contains(&timeout))
        {
            return Err("超时时间须为 1–900 秒。".into());
        }
        routing::validate_mappings(&self.mappings, model, self.format == "gemini_native")?;
        meta.api_format = Some(self.format);
        meta.zrouter_timeout = self.timeout;
        meta.zrouter_models = self.mappings;
        if let Some(pricing) = &self.pricing {
            pricing.rates()?;
        }
        meta.zrouter_pricing = self.pricing;
        if let Some(balance) = &self.balance {
            balance.validate()?;
        }
        meta.zrouter_balance = self.balance;
        provider.sort_index = self.priority;
        if self.backup {
            provider.in_failover_queue = true;
        }
        if *app == AppType::Codex {
            let mut doc = toml_edit::DocumentMut::new();
            doc["model"] = toml_edit::value(model);
            doc["model_provider"] = toml_edit::value("cc_route");
            let provider_table = &mut doc["model_providers"]["cc_route"];
            provider_table["name"] = toml_edit::value(name);
            provider_table["base_url"] = toml_edit::value(endpoint.as_str());
            provider_table["wire_api"] = toml_edit::value("responses");
            provider.settings_config = serde_json::json!({
                "config": doc.to_string(),
                "auth": { "OPENAI_API_KEY": key },
            });
        } else {
            let mut env = serde_json::Map::new();
            env.insert(url_field.into(), endpoint.as_str().into());
            env.insert(line_key(app, &self.auth).into(), key.into());
            if !model.is_empty() {
                env.insert(model_field.into(), model.into());
            }
            provider.settings_config = if *app == AppType::Gemini && !model.is_empty() {
                serde_json::json!({ "env": env, "config": { "model": { "name": model } } })
            } else {
                serde_json::json!({ "env": env })
            };
        }
        if !self.models.is_empty() {
            provider.settings_config["modelCatalog"] = serde_json::json!({ "models": self.models });
        }
        Ok(())
    }
}

#[tauri::command]
async fn route_save_line(
    state: State<'_, AppState>,
    cache: State<'_, ProbeCache>,
    app: String,
    line: Line,
) -> Result<(), String> {
    let app = client(&app)?;
    let id = save_line(state.inner(), &app, line).await?;
    cache.clear(&app, &id).await;
    Ok(())
}

async fn save_line(state: &AppState, app: &AppType, line: Line) -> Result<String, String> {
    let _lifecycle = LIFECYCLE.lock().await;
    let _lock = controller::lock_settled(state, app)
        .await
        .map_err(|e| e.to_string())?;
    let mode = controller::app_mode_view(state, app)?;
    let virtual_route = control::virtual_route(app);
    let previous = line
        .id
        .as_deref()
        .map(|id| monitor::load_line(&state.db, app, id))
        .transpose()?;
    let mut provider = previous.clone().unwrap_or_else(|| {
        let mut provider = crate::Provider::with_id(
            uuid::Uuid::new_v4().to_string(),
            String::new(),
            serde_json::Value::Null,
            None,
        );
        provider.category = Some("custom".into());
        provider.created_at = Some(chrono::Utc::now().timestamp_millis());
        provider
    });
    let id = provider.id.clone();
    let routed = mode.attached && mode.route_provider_id.as_deref() == Some(&id);
    let virtual_active = virtual_route.as_deref() == Some(&id);
    if *app != AppType::Codex && (routed || virtual_active) {
        return Err("请先断开接管，再编辑当前线路。".into());
    }
    // Automatic failover switches the upstream without changing Codex's menu.
    let publish = *app == AppType::Codex
        && mode.attached
        && control::preferred_primary(&state.db, app)
            .or(mode.route_provider_id)
            .as_deref()
            == Some(&id);
    let original = if publish {
        backup::validate_targets(&backup::paths(app))?;
        // Prepare the encrypted rollback row before any writes.
        let mut original = previous.clone().ok_or("线路不存在。")?;
        original.settings_config = secrets::seal(&id, &original.settings_config)?;
        Some(original)
    } else {
        None
    };
    let key = match &previous {
        Some(previous) if line.key.trim().is_empty() => Line::from_provider(app, previous)?.key,
        _ => line.key.trim().to_owned(),
    };
    let enqueue = line.backup;
    line.apply(app, &mut provider, &key)?;
    let mut stored = provider.clone();
    stored.settings_config = secrets::seal(&id, &provider.settings_config)?;
    state.db.save_provider(app, &stored)?;
    if let Some(original) = original {
        if let Err(error) = controller::resync_codex_route_locked(state, &provider).await {
            if !crate::mode::operation::has_pending(app.as_str()) {
                state
                    .db
                    .save_provider(app, &original)
                    .map_err(|rollback| format!("{error}。还原原线路配置失败：{rollback}"))?;
            }
            return Err(error);
        }
    }
    if routed || virtual_active {
        state.proxy_service.set_active_target(app, &provider).await;
    }
    if routed || virtual_active || publish {
        state.db.advance_route_revision(app);
    }
    balance::clear(&state.db, app, &id)?;
    if enqueue {
        state.db.add_to_failover_queue(app, &id)?;
    }
    state
        .proxy_service
        .forget_circuit_breakers(app, Some(&id))
        .await;
    Ok(id)
}

#[tauri::command]
async fn route_lines(state: State<'_, AppState>, app: String) -> Result<Vec<Line>, String> {
    let app = client(&app)?;
    state
        .db
        .get_all_providers(&app)
        .map_err(|e| e.to_string())?
        .values()
        .filter(|provider| provider.id != DIRECT_BACKUP)
        .map(|provider| Line::from_provider(&app, provider))
        .collect()
}

pub fn run() {
    let app = tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_notification::init())
        .plugin(tauri_plugin_single_instance::init(|app, _, _| {
            shell::show_window(app)
        }))
        .on_window_event(|window, event| {
            if window.label() != "main" {
                return;
            }
            if let tauri::WindowEvent::CloseRequested { api, .. } = event {
                if window
                    .try_state::<AppState>()
                    .and_then(|state| control::Preferences::read(&state.db).ok())
                    .is_some_and(|prefs| prefs.tray)
                {
                    api.prevent_close();
                    shell::hide_window(window.app_handle());
                } else {
                    api.prevent_close();
                    shell::request_quit(window.app_handle());
                }
            }
        })
        .setup(|app| {
            #[cfg(windows)]
            crate::set_windows_app_user_model_id(app.handle());
            let dir = crate::config::get_device_config_dir();
            app.manage(storage::prepare(&dir)?);
            let first_run = !dir.join("cc-switch.db").exists();
            let state = AppState::new(Arc::new(Database::init()?));
            monitor::init(&state.db).map_err(std::io::Error::other)?;
            balance::init(&state.db).map_err(std::io::Error::other)?;
            state.proxy_service.set_app_handle(app.handle().clone());
            crate::settings::reload_settings()?;
            crate::proxy::http_client::init(None).map_err(std::io::Error::other)?;
            crate::mode::operation::recover_on_startup(&state.db);
            let startup_error = tauri::async_runtime::block_on(async {
                storage::upgrade_listener(&state.db).await?;
                if first_run {
                    for app in CLIENTS {
                        let mut config = state.db.get_proxy_config_for_app(&app).await?;
                        config.auto_failover_enabled = true;
                        state.db.update_proxy_config_for_app(config).await?;
                    }
                }
                if recovery::read()?.is_some() {
                    return recovery::guard_restore(&state.db);
                }
                restore_and_stop(&state).await
            })
            .err();
            crate::services::provider::claude_direct::resume_tombstone_sweep();
            let startup_error = startup_error.or_else(|| secrets::migrate(&state.db).err());
            let prefs = control::Preferences::read(&state.db).map_err(std::io::Error::other)?;
            prefs
                .save_retry_policy(&state.db)
                .map_err(std::io::Error::other)?;
            app.manage(StartupError(startup_error));
            app.manage(state.clone());
            app.manage(monitor::ProbeCache::default());
            app.manage(authenticity::AuthenticityState::default());
            app.manage(migration::PreviewCache::default());
            shell::install(app.handle())?;
            if prefs.tray
                && !recovery::pending()
                && std::env::args().any(|arg| arg == "--background")
            {
                shell::hide_window(app.handle());
            }
            balance::start(state.clone());
            monitor::start(app.handle().clone(), state);
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            route_overview,
            route_stop,
            route_startup_error,
            recovery::z_resume_takeover,
            migration::z_migration_preview,
            migration::z_migration_import,
            migration::z_config_export,
            route_lines,
            route_save_line,
            models::fetch_provider_models,
            z_enable,
            z_listen_conflict,
            z_choose_listen_port,
            z_select,
            z_desktop,
            z_set_primary,
            z_use_spare,
            z_toggle_failover,
            routing::z_split,
            routing::z_reset_breaker,
            monitor::z_retry_primary,
            balance::z_refresh_balance,
            z_client_dir,
            z_save_client,
            z_delete_client,
            z_restore_client,
            z_codex_trial,
            z_repair_codex_sessions,
            z_preview,
            z_settings,
            shell::z_panel_data,
            shell::z_panel_action,
            shell::z_main_is_visible,
            notification::z_test_notification,
            z_probe,
            z_key,
            z_mascot,
            companion::z_companion,
            companion::z_import_companion,
            companion::z_companion_options,
            companion::z_reset_companion,
            authenticity::z_authenticity_baselines,
            authenticity::z_authenticity_history,
            authenticity::z_save_authenticity_history,
            authenticity::z_clear_authenticity_history,
            authenticity::z_run_authenticity,
            authenticity::z_stop_authenticity,
            authenticity::z_export_authenticity,
            monitor::z_check_update,
            traffic::z_traffic_stats,
            site_bill::z_site_bill,
            site_bill::z_csv_bill,
            traffic::z_traffic_config,
            traffic::z_traffic_capabilities,
            traffic::z_set_traffic_capability_override,
            traffic::z_reset_traffic_capability,
            traffic::z_reset_all_auto_capabilities,
            traffic::z_authorize_files_scope,
            traffic::z_preview_image_optimization,
            traffic::z_export_traffic_diagnostics,
            traffic::z_clear_traffic_cache,
            traffic::z_clear_traffic_logs,
            z_logs,
            diagnostics::z_packet,
            diagnostics::z_replay,
            diagnostics::z_capture_limit,
            z_clear_logs,
            z_delete_line,
            z_export_csv,
            z_copy_url,
            commands::update_providers_sort_order,
            commands::get_failover_queue,
            commands::add_to_failover_queue,
            commands::remove_from_failover_queue,
        ])
        .build(crate::desktop_context())
        .expect("无法启动 Zrouter");

    app.run(|app, event| {
        #[cfg(target_os = "macos")]
        if matches!(
            event,
            RunEvent::Reopen {
                has_visible_windows: false,
                ..
            }
        ) {
            shell::show_window(app);
        }
        if let RunEvent::ExitRequested { ref api, .. } = event {
            if !app.state::<shell::ShellState>().may_exit() {
                api.prevent_exit();
                shell::request_quit(app);
            }
        }
        if matches!(event, RunEvent::Exit) {
            if let Some(state) = app.try_state::<AppState>() {
                let state = state.inner().clone();
                let cleanup = tauri::async_runtime::spawn(async move {
                    let result = restore_and_stop(&state).await;
                    let _ = tokio::task::spawn_blocking(
                        crate::services::provider::claude_direct::finish_tombstones_before_exit,
                    )
                    .await;
                    result
                });
                let finished = tauri::async_runtime::block_on(async move {
                    tokio::time::timeout(std::time::Duration::from_secs(8), cleanup).await
                });
                match finished {
                    Ok(Ok(Ok(()))) => {}
                    Ok(Ok(Err(error))) => eprintln!("恢复客户端配置失败：{error}"),
                    _ => eprintln!("退出前恢复客户端配置未完成，下次启动会重试。"),
                }
            }
        }
    });
}

struct StartupError(Option<String>);

#[tauri::command]
fn route_startup_error(state: State<'_, StartupError>) -> Option<String> {
    state.0.clone()
}

#[cfg(test)]
mod tests {
    mod crash_recovery;
    mod model_catalog;
    mod route_policies;
    use super::*;
    use axum::{http::StatusCode, routing::post, Json, Router};
    use serde_json::{json, Value};
    use std::sync::atomic::{AtomicU16, Ordering};

    pub(super) async fn serve(router: Router) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        (format!("http://{addr}"), task)
    }

    fn line(
        state: &AppState,
        app: &AppType,
        id: &str,
        endpoint: String,
        format: &str,
        model: &str,
    ) {
        let mut provider = crate::Provider::with_id(id.into(), id.into(), Value::Null, None);
        Line {
            id: None,
            name: id.into(),
            endpoint,
            format: format.into(),
            model: model.into(),
            models: vec![],
            auth: "bearer".into(),
            key: String::new(),
            timeout: None,
            mappings: Default::default(),
            pricing: None,
            balance: None,
            priority: None,
            backup: false,
        }
        .apply(app, &mut provider, "fixture-key")
        .unwrap();
        state.db.save_provider(app, &provider).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial]
    async fn route_converts_and_fails_over_then_restores_claude_connection() {
        let home = crate::test_support::TempUserHome::new();
        crate::settings::reload_settings().unwrap();
        let path = home.path().join(".claude/settings.json");
        let original = json!({
            "env": {
                "ANTHROPIC_BASE_URL": "https://original.example.com",
                "ANTHROPIC_API_KEY": "original-key",
                "ANTHROPIC_MODEL": "original-model",
                "KEEP": "keep"
            },
            "permissions": { "allow": ["Read"] }
        });
        let raw = serde_json::to_vec_pretty(&original).unwrap();
        crate::config::atomic_write_private(&path, &raw).unwrap();

        let state = AppState::new(Arc::new(Database::memory().unwrap()));
        let app = AppType::Claude;
        let mut global = state.db.get_global_proxy_config().await.unwrap();
        global.listen_port = 0;
        state.db.update_global_proxy_config(global).await.unwrap();
        let (primary, primary_task) = serve(Router::new().route(
            "/v1/messages",
            post(|| async {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(json!({"error":"fixture"})),
                )
            }),
        ))
        .await;
        let (backup, backup_task) = serve(Router::new().route(
            "/v1/chat/completions",
            post(
                |headers: axum::http::HeaderMap, Json(body): Json<Value>| async move {
                    assert_eq!(headers["authorization"], "Bearer fixture-key");
                    assert_eq!(body["model"], "backup-model");
                    assert_eq!(body["messages"][0]["content"], "ping");
                    Json(json!({
                        "id": "chatcmpl-test",
                        "object": "chat.completion",
                        "created": 1,
                        "model": "backup-model",
                        "choices": [{
                            "index": 0,
                            "finish_reason": "stop",
                            "message": {"role": "assistant", "content": "backup-response"}
                        }],
                        "usage": {"prompt_tokens": 4, "completion_tokens": 2, "total_tokens": 6}
                    }))
                },
            ),
        ))
        .await;
        line(
            &state,
            &app,
            "primary",
            primary,
            "anthropic",
            "primary-model",
        );
        line(
            &state,
            &app,
            "backup",
            backup,
            "openai_chat",
            "backup-model",
        );
        attach(&state, &app, "primary").await.unwrap();
        for id in ["primary", "backup"] {
            state.db.add_to_failover_queue(&app, id).unwrap();
        }
        state
            .db
            .update_provider_sort_indexes(&app, &[("primary".into(), 0), ("backup".into(), 1)])
            .unwrap();
        let mut config = state.db.get_proxy_config_for_app(&app).await.unwrap();
        config.auto_failover_enabled = true;
        state.db.update_proxy_config_for_app(config).await.unwrap();
        let status = state.proxy_service.get_status().await.unwrap();
        assert_eq!(status.total_bytes, 0);
        let live: Value = crate::config::read_json_file(&path).unwrap();
        assert_eq!(
            live["env"]["ANTHROPIC_BASE_URL"],
            format!("http://127.0.0.1:{}", status.port)
        );

        let response = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(format!("http://127.0.0.1:{}/v1/messages", status.port))
            .header("x-api-key", "PROXY_MANAGED")
            .header("anthropic-version", "2023-06-01")
            .json(&json!({
                "model": "primary-model",
                "max_tokens": 32,
                "messages": [{"role": "user", "content": "ping"}]
            }))
            .send()
            .await
            .unwrap();
        let code = response.status();
        let output: Value = response.json().await.unwrap();
        assert_eq!(code, StatusCode::OK, "{output}");
        assert_eq!(output["content"][0]["text"], "backup-response");
        let status = state.proxy_service.get_status().await.unwrap();
        assert_eq!(status.current_provider_id.as_deref(), Some("backup"));
        assert_eq!(status.failover_count, 1);
        assert!(status.total_bytes > 0);

        detach(&state, &app).await.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), raw);
        let restored: Value = crate::config::read_json_file(&path).unwrap();
        for (key, value) in original["env"].as_object().unwrap() {
            assert_eq!(restored["env"][key], *value, "{key}");
        }
        assert_eq!(restored["permissions"], original["permissions"]);
        assert!(!state.db.provider_exists(DIRECT_BACKUP, &app).unwrap());
        assert!(!state.proxy_service.is_running().await);
        primary_task.abort();
        backup_task.abort();
    }
    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial]
    async fn trial_codex_ws_switch_restores_original() {
        let home = crate::test_support::TempUserHome::new();
        crate::settings::reload_settings().unwrap();
        let codex = home.path().join(".codex/config.toml");
        let original = "# user config\nmodel = 'original'\ncli_auth_credentials_store = 'file'\n";
        crate::config::atomic_write_private(&codex, original.as_bytes()).unwrap();
        let state = AppState::new(Arc::new(Database::memory().unwrap()));
        let mut global = state.db.get_global_proxy_config().await.unwrap();
        global.listen_port = 0;
        state.db.update_global_proxy_config(global).await.unwrap();
        let app = AppType::Codex;
        line(&state,&app,"trial","https://gateway.example.com/v1".into(),"openai_responses","test-model");
        let mut provider=state.db.get_provider_by_id("trial",&app).unwrap().unwrap();
        provider.category=Some("custom".into());
        state.db.save_provider(&app,&provider).unwrap();
        attach(&state,&app,"trial").await.unwrap();
        let active=||{
            let d=std::fs::read_to_string(&codex).unwrap().parse::<toml_edit::DocumentMut>().unwrap();
            d["model_providers"][d["model_provider"].as_str().unwrap()].get("supports_websockets").and_then(|v|v.as_bool()).unwrap_or(false)
        };
        assert!(active(), "default on for eligible native provider");
        assert!(set_codex_trial(&state,true,"other").await.is_err());
        set_codex_trial(&state,false,"trial").await.unwrap();
        assert!(!active());
        restore_and_stop(&state).await.unwrap();
        attach(&state,&app,"trial").await.unwrap();
        assert!(!active(), "manual opt-out persists");
        state.db.set_setting("zrouter.budget", r#"{"requestsPerMinute":10}"#).unwrap();
        assert!(set_codex_trial(&state,true,"trial").await.is_err());
        state.db.set_setting("zrouter.budget", "{}").unwrap();
        set_codex_trial(&state,true,"trial").await.unwrap();
        assert!(active());
        set_codex_trial(&state,false,"trial").await.unwrap();
        assert!(!active());
        set_codex_trial(&state,true,"trial").await.unwrap();
        assert!(active());
        restore_and_stop(&state).await.unwrap();
        assert!(crate::proxy::codex_ws::selected().is_none());
        assert_eq!(std::fs::read_to_string(&codex).unwrap(),original);
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial]
    async fn stop_restores_codex_and_gemini_connections() {
        let home = crate::test_support::TempUserHome::new();
        crate::settings::reload_settings().unwrap();
        let codex = home.path().join(".codex/config.toml");
        let codex_config = r#"model = "original-codex"
model_provider = "custom"
cli_auth_credentials_store = "file"
[model_providers.custom]
name = "Original"
base_url = "https://original.example.com/v1"
wire_api = "responses"
experimental_bearer_token = "fixture-original"
"#;
        let gemini_env = home.path().join(".gemini/.env");
        let gemini_settings = home.path().join(".gemini/settings.json");
        let gemini_json = json!({
            "security": { "auth": { "selectedType": "vertex-ai" } },
            "model": { "name": "original-gemini" },
            "ui": { "theme": "fixture" }
        });
        crate::config::atomic_write_private(&codex, codex_config.as_bytes()).unwrap();
        crate::config::atomic_write_private(
            &gemini_env,
            b"# retained\nGOOGLE_GENAI_USE_VERTEXAI=true\nGOOGLE_CLOUD_LOCATION=us-central1\n",
        )
        .unwrap();
        crate::config::atomic_write_private(
            &gemini_settings,
            &serde_json::to_vec(&gemini_json).unwrap(),
        )
        .unwrap();

        let state = AppState::new(Arc::new(Database::memory().unwrap()));
        let mut global = state.db.get_global_proxy_config().await.unwrap();
        global.listen_port = 0;
        state.db.update_global_proxy_config(global).await.unwrap();
        line(
            &state,
            &AppType::Codex,
            "codex",
            "https://gateway.example.com/v1".into(),
            "openai_chat",
            "routed-codex",
        );
        line(
            &state,
            &AppType::Gemini,
            "gemini",
            "https://gateway.example.com".into(),
            "gemini_native",
            "routed-gemini",
        );
        attach(&state, &AppType::Codex, "codex").await.unwrap();
        attach(&state, &AppType::Gemini, "gemini").await.unwrap();
        assert!(std::fs::read_to_string(&codex)
            .unwrap()
            .contains("http://127.0.0.1:"));
        let routed: Value = crate::config::read_json_file(&gemini_settings).unwrap();
        assert_eq!(routed["model"]["name"], "routed-gemini");
        restore_and_stop(&state).await.unwrap();

        let contents = std::fs::read_to_string(&codex).unwrap();
        assert_eq!(contents, codex_config);
        assert!(!crate::get_codex_auth_path().exists());
        assert!(!crate::codex_config::get_codex_model_catalog_path().exists());
        let restored = contents.parse::<toml_edit::DocumentMut>().unwrap();
        assert_eq!(restored["model"].as_str(), Some("original-codex"));
        let provider = restored["model_provider"].as_str().unwrap();
        let table = &restored["model_providers"][provider];
        assert_eq!(
            table["base_url"].as_str(),
            Some("https://original.example.com/v1")
        );
        assert_eq!(
            table["experimental_bearer_token"].as_str(),
            Some("fixture-original")
        );
        let gemini: Value = crate::config::read_json_file(&gemini_settings).unwrap();
        assert_eq!(gemini, gemini_json);
        let env = std::fs::read_to_string(&gemini_env).unwrap();
        assert!(env.contains("GOOGLE_GENAI_USE_VERTEXAI=true"));
        assert_eq!(
            env,
            "# retained\nGOOGLE_GENAI_USE_VERTEXAI=true\nGOOGLE_CLOUD_LOCATION=us-central1\n"
        );
        assert!(!state.proxy_service.is_running().await);
    }
    async fn configured_state() -> AppState {
        let state = AppState::new(Arc::new(Database::memory().unwrap()));
        let mut global = state.db.get_global_proxy_config().await.unwrap();
        global.listen_port = 0;
        global.enable_logging = true;
        state.db.update_global_proxy_config(global).await.unwrap();
        monitor::init(&state.db).unwrap();
        state
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial]
    async fn codex_429_switches_to_chat_and_health_probe_switches_back() {
        let _home = crate::test_support::TempUserHome::new();
        crate::settings::reload_settings().unwrap();
        let state = configured_state().await;
        let app = AppType::Codex;
        let error = Arc::new(AtomicU16::new(429));
        let primary_error = error.clone();
        let (primary, primary_task) = serve(Router::new().route(
            "/v1/responses",
            post(move |Json(body): Json<Value>| {
                let code = primary_error.load(Ordering::Relaxed);
                async move {
                    assert_eq!(body["model"], "primary-model");
                    if code == 200 {
                        (
                            StatusCode::OK,
                            Json(json!({
                                "id":"resp_primary", "object":"response", "status":"completed",
                                "model":"primary-model", "output":[]
                            })),
                        )
                    } else {
                        (
                            StatusCode::from_u16(code).unwrap(),
                            Json(json!({"error":{"message":"test-key must never be displayed"}})),
                        )
                    }
                }
            }),
        ))
        .await;
        let (backup, backup_task) = serve(Router::new().route(
            "/v1/chat/completions",
            post(|Json(body): Json<Value>| async move {
                assert_eq!(body["model"], "backup-mapped");
                assert_eq!(body["messages"][0]["content"], "ping");
                Json(json!({
                    "id":"chatcmpl-fixture", "object":"chat.completion", "created":1,
                    "model":"backup-mapped", "choices":[{"index":0,"finish_reason":"stop",
                      "message":{"role":"assistant","content":"from-chat"}}],
                    "usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}
                }))
            }),
        ))
        .await;
        line(
            &state,
            &app,
            "primary",
            primary,
            "openai_responses",
            "primary-model",
        );
        line(
            &state,
            &app,
            "backup",
            backup,
            "openai_chat",
            "backup-default",
        );
        let mut row = state
            .db
            .get_provider_by_id("backup", &app)
            .unwrap()
            .unwrap();
        row.meta
            .as_mut()
            .unwrap()
            .zrouter_models
            .insert("primary-model".into(), "backup-mapped".into());
        row.settings_config = secrets::seal(&row.id, &row.settings_config).unwrap();
        state.db.save_provider(&app, &row).unwrap();
        assert!(state
            .db
            .get_provider_by_id("backup", &app)
            .unwrap()
            .unwrap()
            .settings_config["auth"]
            .is_object());
        state
            .db
            .set_setting("zrouter.primary.codex", "primary")
            .unwrap();
        state
            .db
            .set_setting("zrouter.retry-policy", "[[429,503],true]")
            .unwrap();
        for id in ["backup", "primary"] {
            state.db.add_to_failover_queue(&app, id).unwrap();
        }
        let mut config = state.db.get_proxy_config_for_app(&app).await.unwrap();
        config.auto_failover_enabled = true;
        config.circuit_failure_threshold = 1;
        config.circuit_timeout_seconds = 300;
        state.db.update_proxy_config_for_app(config).await.unwrap();
        attach(&state, &app, "primary").await.unwrap();
        let port = state.proxy_service.get_status().await.unwrap().port;
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let payload = json!({"model":"primary-model","input":"ping","stream":false});
        let send = || {
            http.post(format!("http://127.0.0.1:{port}/v1/responses"))
                .bearer_auth("PROXY_MANAGED")
                .json(&payload)
                .send()
        };
        let response = send().await.unwrap();
        let code = response.status();
        let received: Value = response.json().await.unwrap();
        assert_eq!(code, StatusCode::OK, "{received}");
        assert!(received.to_string().contains("from-chat"), "{received}");
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while controller::app_mode_view(&state, &app)
                .unwrap()
                .route_provider_id
                .as_deref()
                != Some("backup")
            {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            control::preferred_primary(&state.db, &app).as_deref(),
            Some("primary")
        );
        error.store(200, Ordering::Relaxed);
        assert!(monitor::recover_primary(&state, &app)
            .await
            .unwrap()
            .is_some());
        assert_eq!(
            controller::app_mode_view(&state, &app)
                .unwrap()
                .route_provider_id
                .as_deref(),
            Some("primary")
        );
        let response: Value = send().await.unwrap().json().await.unwrap();
        assert_eq!(response["id"], "resp_primary");
        let snapshot = monitor::query_logs(&state.db, monitor::Filters::default())
            .unwrap()
            .to_string();
        assert!(snapshot.contains("429"));
        assert!(snapshot.contains("recovery"));
        assert!(snapshot.contains("failover"));
        assert!(!snapshot.contains("test-key"));
        restore_and_stop(&state).await.unwrap();
        assert!(!crate::get_codex_config_path().exists());
        primary_task.abort();
        backup_task.abort();
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial]
    async fn restart_restores_all_original_files_from_persisted_state() {
        let home = crate::test_support::TempUserHome::new();
        crate::settings::reload_settings().unwrap();
        let claude = crate::config::get_claude_settings_path();
        let codex = crate::get_codex_config_path();
        let gemini = crate::gemini_config::get_gemini_env_path();
        let originals = [
            (&claude, br#"{ "env": { "KEEP": "value" } }"#.as_slice()),
            (&codex, b"# previous settings\nmodel = \"gpt-test\"\ncli_auth_credentials_store = \"file\"\n"),
            (&gemini, b"# keep this exact format\nGEMINI_API_KEY=fixture-original\n"),
        ];
        std::fs::create_dir_all(crate::config::get_app_config_dir()).unwrap();
        for (path, bytes) in originals {
            crate::config::atomic_write_private(path, bytes).unwrap();
        }
        let state = AppState::new(Arc::new(Database::init().unwrap()));
        let mut config = state.db.get_global_proxy_config().await.unwrap();
        config.listen_port = 0;
        state.db.update_global_proxy_config(config).await.unwrap();
        for (app, format) in [
            (AppType::Claude, "anthropic"),
            (AppType::Codex, "openai_responses"),
            (AppType::Gemini, "gemini_native"),
        ] {
            line(
                &state,
                &app,
                "primary",
                "https://gateway.example.com".into(),
                format,
                "test-model",
            );
            attach(&state, &app, "primary").await.unwrap();
            assert!(backup::exists(app.as_str()));
        }
        // Simulate a process that lost its listener before the normal detach path.
        state.proxy_service.stop().await.unwrap();
        drop(state);
        let fresh = AppState::new(Arc::new(Database::init().unwrap()));
        crate::mode::operation::recover_on_startup(&fresh.db);
        restore_and_stop(&fresh).await.unwrap();
        for (path, bytes) in originals {
            assert_eq!(std::fs::read(path).unwrap(), bytes, "{}", path.display());
        }
        for app in CLIENTS {
            assert!(!backup::exists(app.as_str()));
        }
        assert_eq!(crate::config::get_home_dir(), home.path());
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial]
    async fn occupied_port_is_reported_before_backup_and_os_port_retry_routes() {
        let _home = crate::test_support::TempUserHome::new();
        crate::settings::reload_settings().unwrap();
        let state = configured_state().await;
        let path = crate::config::get_claude_settings_path();
        let original = br#"{ "env": { "KEEP": "original" } }"#;
        crate::config::atomic_write_private(&path, original).unwrap();
        let blocker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut cfg = state.db.get_global_proxy_config().await.unwrap();
        cfg.listen_port = blocker.local_addr().unwrap().port();
        state.db.update_global_proxy_config(cfg).await.unwrap();
        line(
            &state,
            &AppType::Claude,
            "primary",
            "https://gateway.example.com".into(),
            "anthropic",
            "test-model",
        );
        let occupied = blocker.local_addr().unwrap();
        assert!(matches!(
            control::enable(&state, false).await.unwrap_err(),
            EnableError::PortOccupied(address) if address == occupied
        ));
        assert_eq!(std::fs::read(&path).unwrap(), original);
        assert!(!backup::exists("claude"));
        assert!(!state.proxy_service.is_running().await);
        assert!(
            !state
                .db
                .get_global_proxy_config()
                .await
                .unwrap()
                .proxy_enabled
        );

        control::enable(&state, true).await.unwrap();
        let available = state
            .db
            .get_global_proxy_config()
            .await
            .unwrap()
            .listen_port;
        assert_ne!(available, occupied.port());
        assert_eq!(
            state.proxy_service.get_status().await.unwrap().port,
            available
        );
        assert!(tokio::net::TcpStream::connect(("127.0.0.1", available))
            .await
            .is_ok());
        assert!(std::fs::read_to_string(&path)
            .unwrap()
            .contains(&format!("127.0.0.1:{available}")));
        restore_and_stop(&state).await.unwrap();
        assert_eq!(std::fs::read(path).unwrap(), original);
        assert!(!backup::exists("claude"));
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial]
    async fn any_selected_local_proxy_rejects_takeover_before_other_clients_are_backed_up() {
        let home = crate::test_support::TempUserHome::new();
        crate::settings::reload_settings().unwrap();
        let state = configured_state().await;
        let custom_id = format!("custom-{}", uuid::Uuid::new_v4());
        let paths = [
            crate::config::get_claude_settings_path(),
            crate::get_codex_config_path(),
            crate::gemini_config::get_gemini_env_path(),
            home.path().join("custom.json"),
        ];
        state.db.set_setting("zrouter.desktop", &json!({
            "selected": {"claude": true, "codex": true, "gemini": true, (&custom_id): true},
            "custom": [{"id":custom_id,"name":"Custom","protocol":"claude","path":paths[3],"field":"/base"}],
        }).to_string()).unwrap();
        for (app, format) in [
            (AppType::Claude, "anthropic"),
            (AppType::Codex, "openai_responses"),
            (AppType::Gemini, "gemini_native"),
        ] {
            line(
                &state,
                &app,
                "primary",
                "https://relay.example".into(),
                format,
                "fixture",
            );
        }
        let direct = [
            r#"{"env":{"ANTHROPIC_BASE_URL":"https://relay.example"},"keep":true}"#,
            "openai_base_url = 'https://relay.example/v1'",
            "GOOGLE_GEMINI_BASE_URL=https://relay.example",
            r#"{"base":"https://relay.example"}"#,
        ];
        let local = [
            (
                "Claude Code",
                r#"{"env":{"ANTHROPIC_BASE_URL":"http://127.0.0.1:15721"},"keep":true}"#,
            ),
            ("Codex CLI", "openai_base_url = 'http://localhost:15721/v1'"),
            (
                "Gemini CLI",
                "export GOOGLE_GEMINI_BASE_URL='http://[::1]:15721'",
            ),
            ("Custom", r#"{"base":"localhost:15721/v1"}"#),
        ];
        for (selected, (name, text)) in local.iter().enumerate() {
            let mut originals = direct;
            originals[selected] = text;
            for (path, original) in paths.iter().zip(originals) {
                crate::config::atomic_write_private(path, original.as_bytes()).unwrap();
            }
            assert!(matches!(
                control::enable(&state, false).await.unwrap_err(),
                EnableError::ClientConflict(client) if client == *name
            ));
            assert!(!crate::config::get_device_config_dir()
                .join("backups/zrouter-takeover")
                .exists());
            assert!(!state.proxy_service.is_running().await);
            for (path, original) in paths.iter().zip(originals) {
                assert_eq!(std::fs::read(path).unwrap(), original.as_bytes());
            }
            for app in CLIENTS {
                assert!(!state.db.provider_exists(DIRECT_BACKUP, &app).unwrap());
            }
        }
    }

    #[test]
    fn codex_conflict_detection_uses_the_active_provider_and_profile() {
        assert!(codex_points_to_local_proxy(
            "model_provider = 'custom'\n[model_providers.custom]\nbase_url = 'http://127.1:15721/v1'",
        ));
        assert!(codex_points_to_local_proxy(
            "profile = 'dev'\n[profiles.dev]\nopenai_base_url = 'http://localhost.:15721/v1'",
        ));
        assert!(!codex_points_to_local_proxy(
            "openai_base_url = 'https://relay.example'\n[model_providers.stale]\nbase_url = 'http://localhost:15721/v1'",
        ));
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial]
    async fn custom_json_client_routes_without_rewriting_builtin_config() {
        let home = crate::test_support::TempUserHome::new();
        crate::settings::reload_settings().unwrap();
        let path = home.path().join("client.json");
        let original = br#"{ "api": { "base": "https://original.example.com" }, "keep": true }"#;
        crate::config::atomic_write_private(&path, original).unwrap();
        let state = configured_state().await;
        let id = format!("custom-{}", uuid::Uuid::new_v4());
        state.db.set_setting("zrouter.desktop", &json!({
            "selected": { (&id): true },
            "custom": [{"id":id,"name":"Custom","protocol":"claude","path":path,"field":"/api/base"}],
        }).to_string()).unwrap();
        let (upstream, task) = serve(Router::new().route(
            "/v1/messages",
            post(|| async {
                Json(
                    json!({"id":"msg_custom","type":"message","role":"assistant","model":"demo",
                "content":[{"type":"text","text":"custom routed"}], "stop_reason":"end_turn",
                "usage":{"input_tokens":1,"output_tokens":1}}),
                )
            }),
        ))
        .await;
        line(
            &state,
            &AppType::Claude,
            "primary",
            upstream,
            "anthropic",
            "demo",
        );
        control::enable(&state, false).await.unwrap();
        let routed: Value = crate::config::read_json_file(&path).unwrap();
        let base = routed["api"]["base"].as_str().unwrap();
        let response = reqwest::Client::builder().no_proxy().build().unwrap()
            .post(format!("{base}/v1/messages"))
            .json(&json!({"model":"demo","max_tokens":2,"messages":[{"role":"user","content":"ping"}]}))
            .send().await.unwrap();
        let code = response.status();
        let body = response.text().await.unwrap();
        let builtin_untouched = !crate::config::get_claude_settings_path().exists();
        restore_and_stop(&state).await.unwrap();
        assert_eq!(code, StatusCode::OK, "{body}");
        let response: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(response["content"][0]["text"], "custom routed");
        assert!(builtin_untouched);
        assert_eq!(std::fs::read(&path).unwrap(), original);
        assert!(!state.proxy_service.is_running().await);
        task.abort();
    }

    #[test]
    fn api_key_is_authenticated_and_not_stored_in_cleartext() {
        let config = json!({"env":{"ANTHROPIC_API_KEY":"test-only-secret"}});
        let encrypted = secrets::seal("line-a", &config).unwrap();
        assert!(!encrypted.to_string().contains("test-only-secret"));
        assert_eq!(secrets::open("line-a", encrypted.clone()).unwrap(), config);
        assert!(secrets::open("line-b", encrypted).is_err());
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial]
    async fn detach_automatically_repairs_codex_compaction_rollouts() {
        let home = crate::test_support::TempUserHome::new();
        crate::settings::reload_settings().unwrap();
        let codex = home.path().join(".codex/config.toml");
        let original = "model = 'gpt-6.3-astra'\ncli_auth_credentials_store = 'file'\n";
        crate::config::atomic_write_private(&codex, original.as_bytes()).unwrap();

        let state = configured_state().await;
        let app = AppType::Codex;
        line(
            &state,
            &app,
            "third-party",
            "https://gateway.example.com/v1".into(),
            "openai_responses",
            "gpt-6.3-astra",
        );
        attach(&state, &app, "third-party").await.unwrap();

        // 模拟路由期间 Codex 触发远程压缩并落盘了 ccswitch-compaction-v1 条目
        let session_dir = home.path().join(".codex/sessions/2026/12/24");
        std::fs::create_dir_all(&session_dir).unwrap();
        let rollout = session_dir.join("rollout-2026-12-24T12-00-00-demo.jsonl");
        let summary = "进度摘要：".to_string() + &"已经完成双向切换测试与配置检查。".repeat(25);
        let encoded =
            crate::proxy::providers::codex_compaction::encode_compaction_summary(&summary);
        let line1 = format!(
            "{}\n",
            json!({ "type": "session_meta", "payload": { "id": "demo" } })
        );
        let line2 = format!(
            "{}\n",
            json!({
                "type": "compacted",
                "payload": {
                    "message": "",
                    "replacement_history": [
                        { "type": "compaction", "id": "cmp_demo", "encrypted_content": encoded }
                    ]
                }
            })
        );
        let line3 = format!(
            "{}\n",
            json!({
                "type": "response_item",
                "payload": { "type": "message", "role": "assistant", "content": [{ "type": "output_text", "text": "ok" }] }
            })
        );
        let before = format!("{line1}{line2}{line3}");
        std::fs::write(&rollout, &before).unwrap();

        restore_and_stop(&state).await.unwrap();

        let after = std::fs::read_to_string(&rollout).unwrap();
        assert_eq!(after.len(), before.len(), "byte offsets must stay aligned");
        assert!(!after.contains("ccswitch-compaction-v1:"));
        let rows: Vec<Value> = after
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(rows.len(), 3);
        let item = &rows[1]["payload"]["replacement_history"][0];
        assert_eq!(item["type"], "message");
        assert_eq!(item["role"], "user");
        assert!(item["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains(&summary));
    }
}
