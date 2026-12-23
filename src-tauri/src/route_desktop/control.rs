use super::{
    attach, backup, client, controller, detach, direct_config, is_local_endpoint,
    restore_and_stop_locked, CLIENTS, DIRECT_BACKUP, LIFECYCLE,
};
use crate::{
    proxy::{server::listen_socket_addr, ProxyError},
    services::proxy::ProxyStartError,
    AppError, AppState, AppType, Database,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    io::ErrorKind,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::RwLock,
};
use tauri::{Manager, State};

#[derive(Clone, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct Preferences {
    pub selected: BTreeMap<String, bool>,
    pub custom: Vec<CustomClient>,
    pub tray: bool,
    pub(super) tray_status: super::shell::TrayStatus,
    pub login: bool,
    pub failover_statuses: Vec<u16>,
    pub failover_timeout: bool,
    pub retries: u32,
    pub probe_interval: u32,
    pub single_line_breaker: bool,
    pub circuit_failures: u32,
    pub circuit_cooldown: u32,
}

impl Default for Preferences {
    fn default() -> Self {
        Self {
            selected: BTreeMap::from([("claude".into(), true)]),
            custom: vec![],
            tray: true,
            tray_status: super::shell::TrayStatus::Off,
            login: false,
            failover_statuses: vec![429, 500, 502, 503, 504],
            failover_timeout: true,
            retries: 3,
            probe_interval: 30,
            single_line_breaker: true,
            circuit_failures: 3,
            circuit_cooldown: 180,
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CustomClient {
    pub(super) id: Option<String>,
    name: String,
    pub(super) protocol: String,
    pub(super) path: PathBuf,
    pub(super) field: String,
}

static VIRTUAL_ROUTES: RwLock<BTreeMap<String, String>> = RwLock::new(BTreeMap::new());

pub(crate) fn virtual_route(app: &AppType) -> Option<String> {
    VIRTUAL_ROUTES.read().unwrap().get(app.as_str()).cloned()
}

pub(crate) fn switch_virtual_route(app: &AppType, id: &str) -> bool {
    let mut routes = VIRTUAL_ROUTES.write().unwrap();
    if let Some(route) = routes.get_mut(app.as_str()) {
        *route = id.to_owned();
        true
    } else {
        false
    }
}

pub(super) fn is_attached(app: &AppType) -> bool {
    crate::mode::current::mode_state(app).attached || virtual_route(app).is_some()
}

pub(crate) fn has_virtual_routes() -> bool {
    !VIRTUAL_ROUTES.read().unwrap().is_empty()
}

pub(super) async fn resume_virtual(
    state: &AppState,
    app: &AppType,
    id: String,
) -> Result<(), String> {
    let provider = super::monitor::load_line(&state.db, app, &id)?;
    VIRTUAL_ROUTES
        .write()
        .unwrap()
        .insert(app.as_str().into(), id);
    state.db.advance_route_revision(app);
    state.proxy_service.set_active_target(app, &provider).await;
    Ok(())
}

pub(super) fn reset_virtual_routes() {
    VIRTUAL_ROUTES.write().unwrap().clear();
}

impl Preferences {
    pub fn read(db: &Database) -> Result<Self, String> {
        db.get_setting("zrouter.desktop")?
            .map(|value| serde_json::from_str(&value).map_err(|e| e.to_string()))
            .transpose()
            .map(Option::unwrap_or_default)
    }

    pub(super) fn validate_policy(&self) -> Result<(), String> {
        if !(5..=3600).contains(&self.probe_interval)
            || !(1..=100).contains(&self.circuit_failures)
            || !(1..=86400).contains(&self.circuit_cooldown)
            || self.retries > 20
            || self
                .failover_statuses
                .iter()
                .any(|code| !(400..=599).contains(code))
        {
            return Err("请检查故障转移状态码、重试次数、探活间隔和熔断参数。".into());
        }
        Ok(())
    }

    pub(super) fn apply_circuit(&self, config: &mut crate::proxy::types::AppProxyConfig) {
        // Zero disables the breaker without disabling routing metrics or model rules.
        config.circuit_failure_threshold =
            if config.auto_failover_enabled || self.single_line_breaker {
                self.circuit_failures
            } else {
                0
            };
        config.circuit_success_threshold = 1;
        config.circuit_timeout_seconds = self.circuit_cooldown;
        config.circuit_min_requests = 0;
    }

    pub(super) fn save_retry_policy(&self, db: &Database) -> Result<(), String> {
        db.set_setting(
            "zrouter.retry-policy",
            &serde_json::to_string(&(&self.failover_statuses, self.failover_timeout))
                .map_err(|error| error.to_string())?,
        )?;
        Ok(())
    }

    fn save(&self, db: &Database) -> Result<(), String> {
        db.set_setting(
            "zrouter.desktop",
            &serde_json::to_string(self).map_err(|e| e.to_string())?,
        )
        .map_err(|e| e.to_string())
    }
}

pub(super) fn primary_key(app: &AppType) -> String {
    format!("zrouter.primary.{}", app.as_str())
}

pub(crate) fn preferred_primary(db: &Database, app: &AppType) -> Option<String> {
    db.get_setting(&primary_key(app)).ok().flatten()
}

pub(super) fn primary(state: &AppState, app: &AppType) -> Result<Option<String>, String> {
    let providers = state.db.get_all_providers(app)?;
    let mode = controller::app_mode_view(state, app)?;
    Ok(preferred_primary(&state.db, app)
        .or(mode.route_provider_id)
        .filter(|id| id != DIRECT_BACKUP && providers.contains_key(id))
        .or_else(|| {
            providers
                .keys()
                .find(|id| id.as_str() != DIRECT_BACKUP)
                .cloned()
        }))
}

#[tauri::command]
pub(super) async fn z_set_primary(
    state: State<'_, AppState>,
    app: String,
    id: String,
) -> Result<(), String> {
    let _guard = LIFECYCLE.lock().await;
    let app = client(&app)?;
    if id == DIRECT_BACKUP || !state.db.provider_exists(&id, &app)? {
        return Err("线路不存在。".into());
    }
    let previous = crate::proxy::codex_ws::selected();
    if app == AppType::Codex && controller::app_mode_view(&state, &app)?.attached {
        crate::proxy::codex_ws::select_for_attach(&state.db, &app, &id).await;
    }
    if let Err(e) = controller::set_route(&state, &app, &id).await {
        if app == AppType::Codex { crate::proxy::codex_ws::select(previous); }
        return Err(e);
    }
    state.db.set_setting(&primary_key(&app), &id)?;
    if switch_virtual_route(&app, &id) {
        state.db.advance_route_revision(&app);
        if app == AppType::Codex {
            crate::proxy::codex_ws::notify_route_changed();
        }
        let provider = state
            .db
            .get_provider_by_id(&id, &app)?
            .ok_or("主线路不存在。")?;
        state.proxy_service.set_active_target(&app, &provider).await;
    }
    state
        .proxy_service
        .forget_circuit_breakers(&app, Some(&id))
        .await;
    Ok(())
}

pub(super) async fn use_spare(state: &AppState, app: &AppType, id: &str) -> Result<(), String> {
    let _guard = LIFECYCLE.lock().await;
    if !state.proxy_service.is_running().await || !is_attached(app) {
        return Err("请先启用该客户端的路由。".into());
    }
    let provider = super::monitor::load_line(&state.db, app, id)?;
    if !provider.in_failover_queue
        || !crate::proxy::provider_router::provider_supports_failover(app, &provider)
    {
        return Err("所选线路不在可用备用队列中。".into());
    }
    if let Some(router) = state.proxy_service.provider_router().await {
        if router.circuits(app).await.get(id).is_some_and(|circuit| {
            circuit.state != crate::proxy::circuit_breaker::CircuitState::Closed
        }) {
            return Err("请先解除所选线路的熔断。".into());
        }
    }
    let previous_ws = crate::proxy::codex_ws::selected();
    if *app == AppType::Codex && controller::app_mode_view(state, app)?.attached {
        crate::proxy::codex_ws::select_for_attach(&state.db, app, id).await;
    }
    if controller::app_mode_view(state, app)?.attached {
        if let Err(e) = controller::set_route(state, app, id).await {
            if *app == AppType::Codex {
                crate::proxy::codex_ws::select(previous_ws);
            }
            return Err(e);
        }
    }
    if switch_virtual_route(app, id) {
        state.db.advance_route_revision(app);
        if *app == AppType::Codex {
            crate::proxy::codex_ws::notify_route_changed();
        }
        state.proxy_service.set_active_target(app, &provider).await;
    }
    Ok(())
}

#[tauri::command]
pub(super) async fn z_use_spare(
    state: State<'_, AppState>,
    app: String,
    id: String,
) -> Result<(), String> {
    use_spare(&state, &client(&app)?, &id).await
}

#[tauri::command]
pub(super) async fn z_toggle_failover(
    state: State<'_, AppState>,
    app: String,
    enabled: bool,
) -> Result<(), String> {
    let _guard = LIFECYCLE.lock().await;
    let app = client(&app)?;
    let mut config = state.db.get_proxy_config_for_app(&app).await?;
    if let Some(id) = primary(&state, &app)? {
        state.db.set_setting(&primary_key(&app), &id)?;
        state.db.add_to_failover_queue(&app, &id)?;
        if !enabled {
            if controller::app_mode_view(&state, &app)?.attached {
                controller::set_route(&state, &app, &id).await?;
            }
            if switch_virtual_route(&app, &id) {
                state.db.advance_route_revision(&app);
                let provider = state
                    .db
                    .get_provider_by_id(&id, &app)?
                    .ok_or("主线路不存在。")?;
                state.proxy_service.set_active_target(&app, &provider).await;
            }
        }
    }
    config.auto_failover_enabled = enabled;
    Preferences::read(&state.db)?.apply_circuit(&mut config);
    let circuit = (&config).into();
    state.db.update_proxy_config_for_app(config).await?;
    state
        .proxy_service
        .update_circuit_breaker_config_for_app(&app, circuit)
        .await?;
    Ok(())
}

pub(super) async fn prepare_route(
    state: &AppState,
    app: &AppType,
    id: &str,
    prefs: &Preferences,
) -> Result<(), String> {
    let mut config = state.db.get_proxy_config_for_app(app).await?;
    config.max_retries = prefs.retries;
    prefs.apply_circuit(&mut config);
    state
        .proxy_service
        .update_circuit_breaker_config_for_app(app, (&config).into())
        .await?;
    state.db.update_proxy_config_for_app(config).await?;
    state.db.set_setting(&primary_key(app), id)?;
    state.db.add_to_failover_queue(app, id)?;
    Ok(())
}

#[derive(Clone, Debug, Serialize, thiserror::Error)]
#[serde(tag = "kind", content = "detail", rename_all = "camelCase")]
pub(super) enum EnableError {
    #[error("监听地址 {0} 已被占用")]
    PortOccupied(SocketAddr),
    #[error("检测到 {0} 当前已被其他本地代理接管，请先在原软件中断开接管后再启用 Zrouter。")]
    ClientConflict(String),
    #[error("{0}")]
    Other(String),
}

impl From<String> for EnableError {
    fn from(error: String) -> Self {
        Self::Other(error)
    }
}

impl From<&str> for EnableError {
    fn from(error: &str) -> Self {
        Self::Other(error.to_owned())
    }
}

impl From<AppError> for EnableError {
    fn from(error: AppError) -> Self {
        Self::Other(error.to_string())
    }
}

pub(super) async fn enable(state: &AppState, use_available_port: bool) -> Result<(), EnableError> {
    let _lock = LIFECYCLE.lock().await;
    if state.proxy_service.is_running().await {
        return Ok(());
    }
    if super::recovery::read()?.is_some() {
        return super::recovery::resume_locked(state)
            .await
            .map_err(Into::into);
    }
    if CLIENTS.iter().any(|app| backup::exists(app.as_str()))
        || !backup::custom_pending()?.is_empty()
    {
        return Err("请先断开接管并恢复上次的客户端配置。".into());
    }
    let prefs = Preferences::read(&state.db)?;
    let mut selected_clients = Vec::new();
    for app in CLIENTS {
        let key = app.as_str();
        let built_in = prefs.selected.get(key) == Some(&true);
        let custom = prefs
            .custom
            .iter()
            .filter(|row| {
                row.protocol == key
                    && row
                        .id
                        .as_ref()
                        .is_some_and(|id| prefs.selected.get(id) == Some(&true))
            })
            .collect::<Vec<_>>();
        if built_in || !custom.is_empty() {
            if built_in {
                direct_config(&app)?;
            }
            for row in &custom {
                row.takeover_config()?;
            }
            selected_clients.push((app, built_in, custom));
        }
    }
    if selected_clients.is_empty() {
        return Err("请选择至少一个客户端。".into());
    }
    let plans = selected_clients
        .into_iter()
        .map(|(app, built_in, custom)| {
            let id = primary(state, &app)?
                .ok_or_else(|| format!("请先为 {} 添加上游线路。", app.as_str()))?;
            Ok((app, built_in, custom, id))
        })
        .collect::<Result<Vec<_>, String>>()?;
    state
        .proxy_service
        .start_on_port(use_available_port)
        .await
        .map_err(|error| match error {
            ProxyStartError::Listener(ProxyError::AddressInUse(address)) => {
                EnableError::PortOccupied(address)
            }
            other => EnableError::Other(format!("启动本地路由失败：{other}")),
        })?;
    let result = async {
        if state.db.get_setting("zrouter.retry-policy")?.is_none() {
            state.db.set_setting(
                "zrouter.retry-policy",
                &serde_json::to_string(&(&prefs.failover_statuses, prefs.failover_timeout))
                    .map_err(|e| e.to_string())?,
            )?;
        }
        for (app, built_in, custom, id) in &plans {
            prepare_route(state, app, id, &prefs).await?;
            if *built_in {
                attach(state, app, id).await?;
            }
            if !custom.is_empty() {
                VIRTUAL_ROUTES
                    .write()
                    .unwrap()
                    .insert(app.as_str().into(), id.clone());
                if !*built_in {
                    let provider = state
                        .db
                        .get_provider_by_id(id, app)?
                        .ok_or("主线路不存在。")?;
                    state.proxy_service.set_active_target(app, &provider).await;
                }
                let (base, _) = state.proxy_service.build_proxy_urls().await?;
                for row in custom {
                    row.attach(&base)?;
                }
            }
        }
        Ok::<_, EnableError>(())
    }
    .await;
    if let Err(error) = result {
        return match restore_and_stop_locked(state).await {
            Ok(()) => Err(error),
            Err(restore) => Err(format!("{error}。恢复仍待处理：{restore}").into()),
        };
    }
    Ok(())
}

#[tauri::command]
pub(super) async fn z_enable(
    handle: tauri::AppHandle,
    state: State<'_, AppState>,
    use_available_port: Option<bool>,
) -> Result<(), EnableError> {
    if handle.state::<super::shell::ShellState>().quitting() {
        return Err("正在处理退出请求。".into());
    }
    enable(&state, use_available_port.unwrap_or(false)).await
}

async fn listen_conflict(state: &AppState) -> Result<Option<SocketAddr>, String> {
    if state.proxy_service.is_running().await {
        return Ok(None);
    }
    let config = state.db.get_global_proxy_config().await?;
    let address = listen_socket_addr(&config.listen_address, config.listen_port)
        .map_err(|error| error.to_string())?;
    match tokio::net::TcpListener::bind(address).await {
        Ok(_) => Ok(None),
        Err(error) if error.kind() == ErrorKind::AddrInUse => Ok(Some(address)),
        Err(error) => Err(format!("无法检查本地监听地址 {address}：{error}")),
    }
}

#[tauri::command]
pub(super) async fn z_listen_conflict(
    state: State<'_, AppState>,
) -> Result<Option<SocketAddr>, String> {
    let _lock = LIFECYCLE.lock().await;
    // Recovery reuses the address installed into the clients. Any conflict at
    // that address is reported by the reconnect action.
    if super::recovery::read()?.is_some() {
        return Ok(None);
    }
    listen_conflict(&state).await
}

/// Choose a port while the application is still idle. The next enable operation
/// always validates availability at the actual bind.
pub(super) async fn choose_listen_port(state: &AppState) -> Result<SocketAddr, String> {
    let _lock = LIFECYCLE.lock().await;
    if state.proxy_service.is_running().await || super::recovery::read()?.is_some() {
        return Err("请先恢复客户端原始配置，再修改监听端口。".into());
    }
    let mut config = state.db.get_global_proxy_config().await?;
    let address =
        listen_socket_addr(&config.listen_address, 0).map_err(|error| error.to_string())?;
    let listener = tokio::net::TcpListener::bind(address)
        .await
        .map_err(|error| format!("无法分配本地监听端口：{error}"))?;
    let available = listener.local_addr().map_err(|error| error.to_string())?;
    config.listen_port = available.port();
    state.db.update_global_proxy_config(config).await?;
    Ok(available)
}

#[tauri::command]
pub(super) async fn z_choose_listen_port(state: State<'_, AppState>) -> Result<SocketAddr, String> {
    choose_listen_port(&state).await
}

#[tauri::command]
pub(super) async fn z_select(
    state: State<'_, AppState>,
    id: String,
    selected: bool,
) -> Result<(), String> {
    let _guard = LIFECYCLE.lock().await;
    let mut prefs = Preferences::read(&state.db)?;
    if client(&id).is_err() && !prefs.custom.iter().any(|row| row.id.as_ref() == Some(&id)) {
        return Err("客户端不存在。".into());
    }
    prefs.selected.insert(id, selected);
    prefs.save(&state.db)
}

fn allowed_custom_path(path: &Path, app_config: &Path) -> bool {
    path.is_absolute()
        && !path.starts_with(app_config)
        && path.file_name().is_some()
        && !path
            .components()
            .any(|part| matches!(part, std::path::Component::ParentDir))
}

impl CustomClient {
    pub(super) fn validate(&self) -> Result<(), String> {
        client(&self.protocol)?;
        backup::validate_targets(std::slice::from_ref(&self.path))?;
        let resolved = crate::config::resolved_path(&self.path);
        if self.name.trim().is_empty()
            || !self.field.starts_with('/')
            || self.field == "/"
            || !allowed_custom_path(
                &resolved,
                &crate::config::resolved_path(&crate::config::get_app_config_dir()),
            )
            || !self.path.extension().is_some_and(|ext| ext == "json")
        {
            return Err(
                "请填写名称、现有 JSON 配置的绝对路径和 JSON Pointer，例如 /env/BASE_URL。".into(),
            );
        }
        if CLIENTS
            .iter()
            .flat_map(backup::paths)
            .any(|path| crate::config::resolved_path(&path) == resolved)
        {
            return Err("请在对应的内置客户端中管理此文件。".into());
        }
        self.read_original().map(|_| ())
    }

    pub(super) fn read_original(&self) -> Result<Value, String> {
        if !std::fs::metadata(&self.path)
            .is_ok_and(|meta| meta.is_file() && meta.len() <= 8 * 1024 * 1024)
        {
            return Err("自定义客户端配置必须是小于 8 MB 的现有 JSON 文件。".into());
        }
        let value: Value =
            crate::config::read_json_file(&self.path).map_err(|_| "无法读取自定义客户端配置。")?;
        if !value.pointer(&self.field).is_some_and(Value::is_string) {
            return Err("JSON Pointer 必须指向现有的字符串字段。".into());
        }
        Ok(value)
    }

    fn address(&self, origin: &str) -> String {
        if self.protocol == "codex" {
            format!("{origin}/v1")
        } else {
            origin.to_owned()
        }
    }

    fn takeover_config(&self) -> Result<Value, EnableError> {
        self.validate()?;
        let value = self.read_original()?;
        if value
            .pointer(&self.field)
            .and_then(Value::as_str)
            .is_some_and(is_local_endpoint)
        {
            return Err(EnableError::ClientConflict(self.name.clone()));
        }
        Ok(value)
    }

    fn attach(&self, origin: &str) -> Result<(), EnableError> {
        let id = self.id.as_deref().ok_or("客户端缺少 ID。")?;
        let mut value = self.takeover_config()?;
        *value.pointer_mut(&self.field).ok_or("无法更新端点字段。")? = self.address(origin).into();
        let bytes = serde_json::to_vec_pretty(&value).map_err(|e| e.to_string())?;
        backup::capture(id, std::slice::from_ref(&self.path))?;
        super::recovery::record(id, &self.protocol, origin)?;
        crate::config::atomic_write_private(&self.path, &bytes).map_err(|e| e.to_string())?;
        Ok(())
    }
}

#[tauri::command]
pub(super) async fn z_save_client(
    state: State<'_, AppState>,
    mut row: CustomClient,
) -> Result<(), String> {
    let _guard = LIFECYCLE.lock().await;
    let mut prefs = Preferences::read(&state.db)?;
    row.validate()?;
    if prefs.custom.iter().any(|candidate| {
        candidate.id != row.id
            && crate::config::resolved_path(&candidate.path)
                == crate::config::resolved_path(&row.path)
    }) {
        return Err("此配置文件已由另一个客户端使用。".into());
    }
    if let Some(id) = row.id.as_ref() {
        if backup::exists(id) {
            return Err("请先恢复该客户端的配置。".into());
        }
        let existing = prefs
            .custom
            .iter_mut()
            .find(|candidate| candidate.id.as_ref() == Some(id))
            .ok_or("客户端不存在。")?;
        *existing = row;
    } else {
        row.id = Some(format!("custom-{}", uuid::Uuid::new_v4()));
        prefs.custom.push(row);
    }
    prefs.save(&state.db)
}

#[tauri::command]
pub(super) async fn z_delete_client(state: State<'_, AppState>, id: String) -> Result<(), String> {
    let _guard = LIFECYCLE.lock().await;
    let mut prefs = Preferences::read(&state.db)?;
    if !prefs
        .custom
        .iter()
        .any(|candidate| candidate.id.as_ref() == Some(&id))
    {
        return Err("客户端不存在。".into());
    }
    if backup::exists(&id) {
        return Err("请先恢复该客户端的配置。".into());
    }
    prefs.custom.retain(|row| row.id.as_ref() != Some(&id));
    prefs.selected.remove(&id);
    prefs.save(&state.db)
}

#[tauri::command]
pub(super) async fn z_restore_client(state: State<'_, AppState>, id: String) -> Result<(), String> {
    let _guard = LIFECYCLE.lock().await;
    super::recovery::guard_restore(&state.db)?;
    if let Ok(app) = client(&id) {
        detach(&state, &app).await?;
    } else {
        let prefs = Preferences::read(&state.db)?;
        let row = prefs
            .custom
            .iter()
            .find(|row| row.id.as_ref() == Some(&id))
            .ok_or("客户端不存在。")?;
        backup::restore(&id)?;
        if !prefs.custom.iter().any(|other| {
            other.protocol == row.protocol && other.id.as_deref().is_some_and(backup::exists)
        }) {
            VIRTUAL_ROUTES.write().unwrap().remove(&row.protocol);
            state.db.advance_route_revision(&client(&row.protocol)?);
        }
    }
    if !crate::mode::current::any_proxy()
        && !has_virtual_routes()
        && state.proxy_service.is_running().await
    {
        state.proxy_service.stop().await?;
    }
    Ok(())
}

#[tauri::command]
pub(super) async fn z_client_dir(
    state: State<'_, AppState>,
    app: String,
    path: String,
) -> Result<(), String> {
    let _guard = LIFECYCLE.lock().await;
    let app = client(&app)?;
    if backup::exists(app.as_str()) || controller::app_mode_view(&state, &app)?.attached {
        return Err("请先恢复该客户端的配置。".into());
    }
    let mut settings = crate::settings::get_settings();
    let slot = match app {
        AppType::Claude => &mut settings.claude_config_dir,
        AppType::Codex => &mut settings.codex_config_dir,
        AppType::Gemini => &mut settings.gemini_config_dir,
        _ => unreachable!(),
    };
    let path = path.trim();
    if !path.is_empty() && !Path::new(path).is_absolute() {
        return Err("请填写配置目录的绝对路径。".into());
    }
    if !path.is_empty() {
        backup::validate_targets(&[PathBuf::from(path)])?;
    }
    *slot = (!path.is_empty()).then(|| path.into());
    crate::settings::update_settings(settings).map_err(|e| e.to_string())
}

#[tauri::command]
pub(super) async fn z_desktop(
    state: State<'_, AppState>,
    cache: State<'_, super::monitor::ProbeCache>,
) -> Result<Value, String> {
    let prefs = Preferences::read(&state.db)?;
    let budget = state.db.run_blocking(super::budget::status).await?;
    let balances = super::balance::snapshots(&state.db)?;
    let mut clients = vec![];
    let mut split_rules = BTreeMap::new();
    for app in CLIENTS {
        split_rules.insert(
            app.as_str().to_owned(),
            super::routing::read_split(&state.db, &app)?,
        );
        let mode = controller::app_mode_view(&state, &app)?;
        let paths = backup::paths(&app);
        let override_path = crate::settings::get_override_dir(&app);
        clients.push(json!({
            "id": app.as_str(), "attached": mode.attached, "pendingRecovery": backup::exists(app.as_str()),
            "detected": paths.iter().any(|p| p.is_file()), "paths": paths, "overridePath": override_path,
            "primaryId": primary(&state, &app)?, "activeId": mode.route_provider_id,
            "wsTrial": app == AppType::Codex && crate::proxy::codex_ws::selected().is_some(),
            "wsConnected": app == AppType::Codex && crate::proxy::codex_ws::connected(),
        }));
    }
    for row in &prefs.custom {
        let id = row.id.as_deref().ok_or("客户端缺少 ID。")?;
        clients.push(json!({
            "id": id, "name": row.name, "protocol": row.protocol, "field": row.field,
            "path": row.path, "paths": [&row.path], "detected": row.path.is_file(),
            "attached": backup::exists(id) && client(&row.protocol).ok().and_then(|app| virtual_route(&app)).is_some(),
            "pendingRecovery": backup::exists(id),
        }));
    }
    let recovery = if !state.proxy_service.is_running().await {
        super::recovery::summary()
    } else {
        None
    };
    let traffic = state.db.run_blocking(super::monitor::traffic).await?;
    let probes = cache.snapshot(&traffic).await;
    Ok(
        json!({"recovery": recovery, "preferences": prefs, "budget": budget,
        "balances": balances, "splitRules": split_rules, "clients": clients,
        "version": env!("CARGO_PKG_VERSION"), "probes": probes, "traffic": traffic}),
    )
}

fn safe_address(raw: Option<&str>) -> String {
    raw.and_then(|text| url::Url::parse(text).ok())
        .and_then(|url| Some(format!("{}://{}", url.scheme(), url.host_str()?)))
        .unwrap_or_else(|| "客户端默认值".into())
}

#[tauri::command]
pub(super) async fn z_preview(state: State<'_, AppState>, id: String) -> Result<String, String> {
    let _guard = LIFECYCLE.lock().await;
    let (origin, codex) = state.proxy_service.build_proxy_urls().await?;
    let mut lines = vec![];
    let mut add = |field: &str, before: String, after: &str| {
        lines.push(format!("{field}\n− {before}\n+ {after}"));
    };
    match client(&id) {
        Ok(AppType::Claude) => {
            let path = crate::config::get_claude_settings_path();
            let value: Value = crate::config::read_json_file(&path).unwrap_or_default();
            add(
                "settings.json · env.ANTHROPIC_BASE_URL",
                safe_address(
                    value
                        .pointer("/env/ANTHROPIC_BASE_URL")
                        .and_then(Value::as_str),
                ),
                &origin,
            );
            add(
                "settings.json · Anthropic 鉴权",
                "••••••".into(),
                "本地路由占位符",
            );
        }
        Ok(AppType::Codex) => {
            let raw = std::fs::read_to_string(crate::get_codex_config_path()).unwrap_or_default();
            let doc = raw.parse::<toml_edit::DocumentMut>().unwrap_or_default();
            let before = doc
                .get("model_provider")
                .and_then(|p| p.as_str())
                .and_then(|id| {
                    doc.get("model_providers")?
                        .get(id)?
                        .get("base_url")?
                        .as_str()
                });
            add(
                "config.toml · 当前模型提供商 Base URL",
                safe_address(before),
                &codex,
            );
            add("auth.json · API Key", "••••••".into(), "本地路由占位符");
        }
        Ok(AppType::Gemini) => {
            let env =
                crate::gemini_config::read_gemini_env().map_err(|_| "无法读取 Gemini 配置。")?;
            add(
                ".env · GOOGLE_GEMINI_BASE_URL",
                safe_address(env.get("GOOGLE_GEMINI_BASE_URL").map(String::as_str)),
                &origin,
            );
            add(".env · GEMINI_API_KEY", "••••••".into(), "本地路由占位符");
        }
        Ok(_) => unreachable!(),
        Err(_) => {
            let prefs = Preferences::read(&state.db)?;
            let row = prefs
                .custom
                .iter()
                .find(|row| row.id.as_ref() == Some(&id))
                .ok_or("客户端不存在。")?;
            let value = row.read_original()?;
            add(
                &row.field,
                safe_address(value.pointer(&row.field).and_then(Value::as_str)),
                &row.address(&origin),
            );
        }
    }
    Ok(lines.join("\n\n"))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct SettingsInput {
    address: String,
    port: u16,
    tray: bool,
    #[serde(default)]
    tray_status: super::shell::TrayStatus,
    login: bool,
    failover_statuses: Vec<u16>,
    failover_timeout: bool,
    retries: u32,
    probe_interval: u32,
    #[serde(default)]
    single_line_breaker: Option<bool>,
    circuit_failures: u32,
    circuit_cooldown: u32,
    #[serde(default)]
    budget: super::budget::Limits,
}

#[tauri::command]
pub(super) async fn z_settings(
    state: State<'_, AppState>,
    values: SettingsInput,
) -> Result<(), String> {
    let _guard = LIFECYCLE.lock().await;
    let mut global = state.db.get_global_proxy_config().await?;
    values.budget.validate()?;
    let address = values
        .address
        .trim()
        .parse::<std::net::IpAddr>()
        .map_err(|_| "请输入本机回环 IP 地址。")?;
    if !address.is_loopback() || values.port < 1024 {
        return Err("请输入本机回环 IP 和 1024–65535 之间的端口。".into());
    }
    if (state.proxy_service.is_running().await || super::recovery::read()?.is_some())
        && (global.listen_address != address.to_string() || global.listen_port != values.port)
    {
        return Err("请先断开接管，再修改监听地址。".into());
    }
    let mut prefs = Preferences::read(&state.db)?;
    let login_changed = prefs.login != values.login;
    prefs.tray = values.tray;
    prefs.tray_status = values.tray_status;
    prefs.login = values.login;
    prefs.failover_statuses = values.failover_statuses;
    prefs.failover_statuses.sort_unstable();
    prefs.failover_statuses.dedup();
    prefs.failover_timeout = values.failover_timeout;
    prefs.retries = values.retries;
    prefs.probe_interval = values.probe_interval;
    if let Some(enabled) = values.single_line_breaker {
        prefs.single_line_breaker = enabled;
    }
    prefs.circuit_failures = values.circuit_failures;
    prefs.circuit_cooldown = values.circuit_cooldown;
    prefs.validate_policy()?;
    if login_changed {
        super::shell::set_login(values.login)?;
    }
    global.listen_address = address.to_string();
    global.listen_port = values.port;
    global.enable_logging = true;
    state.db.update_global_proxy_config(global).await?;
    prefs.save(&state.db)?;
    prefs.save_retry_policy(&state.db)?;
    values.budget.save(&state.db)?;
    for app in CLIENTS {
        let mut config = state.db.get_proxy_config_for_app(&app).await?;
        config.max_retries = prefs.retries;
        prefs.apply_circuit(&mut config);
        state
            .proxy_service
            .update_circuit_breaker_config_for_app(&app, (&config).into())
            .await?;
        state.db.update_proxy_config_for_app(config).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[tokio::test]
    #[serial_test::serial]
    async fn startup_conflict_check_and_port_selection_keep_routing_idle() {
        let state = AppState::new(Arc::new(Database::memory().unwrap()));
        let blocker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let busy = blocker.local_addr().unwrap();
        let mut global = state.db.get_global_proxy_config().await.unwrap();
        global.listen_port = busy.port();
        state.db.update_global_proxy_config(global).await.unwrap();

        assert_eq!(listen_conflict(&state).await.unwrap(), Some(busy));
        let available = choose_listen_port(&state).await.unwrap();
        assert_ne!(available, busy);
        assert_eq!(listen_conflict(&state).await.unwrap(), None);
        let saved = state.db.get_global_proxy_config().await.unwrap();
        assert_eq!(saved.listen_port, available.port());
        assert!(!saved.proxy_enabled);
        assert!(!state.proxy_service.is_running().await);
    }
}
