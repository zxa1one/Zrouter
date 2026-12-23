use super::{
    backup, client, control, controller, is_local_endpoint, live_config, live_endpoints, CLIENTS,
    LIFECYCLE,
};
use crate::{config, AppState, Database};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fs, io::ErrorKind, path::PathBuf};
use tauri::State;
use url::Url;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Takeover {
    version: u8,
    pid: u32,
    origin: String,
    started_at: String,
    clients: BTreeMap<String, Snapshot>,
}

#[derive(PartialEq, Serialize, Deserialize)]
struct Snapshot {
    protocol: String,
    path: PathBuf,
    sha256: String,
}

fn path() -> PathBuf {
    config::get_device_config_dir().join("takeover-state.json")
}

pub(super) fn read() -> Result<Option<Takeover>, String> {
    let path = path();
    match fs::symlink_metadata(&path) {
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Ok(meta) if meta.is_file() && !config::is_cc_switch_path(&path) => (),
        _ => return Err("无法读取 Zrouter 接管锁文件。".into()),
    }
    let bytes = fs::read(path).map_err(|_| "无法读取 Zrouter 接管锁文件。")?;
    let lock: Takeover =
        serde_json::from_slice(&bytes).map_err(|_| "Zrouter 接管锁文件格式无效。")?;
    if lock.version != 1
        || lock.pid == 0
        || lock.pid > i32::MAX as u32
        || !valid_origin(&lock.origin)
        || lock.clients.is_empty()
        || lock.clients.iter().any(|(id, row)| {
            client(&row.protocol).is_err() || !(id == &row.protocol || valid_custom(id))
        })
    {
        return Err("Zrouter 接管锁文件记录无效。".into());
    }
    Ok(Some(lock))
}

fn valid_custom(id: &str) -> bool {
    id.strip_prefix("custom-")
        .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok())
}

fn valid_origin(origin: &str) -> bool {
    is_local_endpoint(origin)
        && Url::parse(origin).is_ok_and(|url| {
            url.scheme() == "http"
                && url.port().is_some()
                && url.path() == "/"
                && url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none()
                && url.query().is_none()
        })
}

fn write(lock: &Takeover) -> Result<(), String> {
    let path = path();
    backup::validate_targets(std::slice::from_ref(&path))?;
    let bytes = serde_json::to_vec_pretty(lock).map_err(|e| e.to_string())?;
    config::atomic_write_private(&path, &bytes).map_err(|e| e.to_string())?;
    sync_parent(&path)
}

fn sync_parent(path: &std::path::Path) -> Result<(), String> {
    #[cfg(unix)]
    fs::File::open(path.parent().ok_or("接管锁文件路径无效。")?)
        .and_then(|file| file.sync_all())
        .map_err(|error| error.to_string())?;
    Ok(())
}

pub(super) fn record(id: &str, protocol: &str, origin: &str) -> Result<(), String> {
    if !valid_origin(origin) {
        return Err("接管地址必须是本机 HTTP 回环地址。".into());
    }
    let mut lock = read()?.unwrap_or_else(|| Takeover {
        version: 1,
        pid: std::process::id(),
        origin: origin.into(),
        started_at: chrono::Utc::now().to_rfc3339(),
        clients: BTreeMap::new(),
    });
    if lock.origin != origin || lock.pid != std::process::id() {
        return Err("上一次接管仍待恢复。".into());
    }
    if lock.clients.contains_key(id) {
        return validate(&lock, id);
    }
    let (path, sha256) = backup::snapshot(id)?.ok_or("未找到客户端原始快照。")?;
    sync_parent(&path)?;
    lock.clients.insert(
        id.into(),
        Snapshot {
            protocol: protocol.into(),
            path,
            sha256,
        },
    );
    write(&lock)
}

pub(super) fn forget(id: &str) -> Result<(), String> {
    let Some(mut lock) = read()? else {
        return Ok(());
    };
    if lock.clients.remove(id).is_none() {
        return Ok(());
    }
    if lock.clients.is_empty() {
        fs::remove_file(path()).map_err(|e| e.to_string())?;
        sync_parent(&path())
    } else {
        write(&lock)
    }
}

fn validate(lock: &Takeover, id: &str) -> Result<(), String> {
    if let Some(row) = lock.clients.get(id) {
        if backup::snapshot(id)? != Some((row.path.clone(), row.sha256.clone())) {
            return Err(format!("{id} 的原始配置快照缺失或 SHA-256 校验失败。"));
        }
    }
    Ok(())
}

pub(super) fn validate_snapshot(id: &str) -> Result<(), String> {
    read()?.map_or(Ok(()), |lock| validate(&lock, id))
}

fn owner_alive(pid: u32) -> bool {
    #[cfg(unix)]
    {
        // Signal zero checks existence without sending a signal.
        (unsafe { libc::kill(pid as i32, 0) == 0 })
            || std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
    }
    #[cfg(windows)]
    {
        crate::zcode_config::is_process_alive(pid.into())
    }
    #[cfg(not(any(unix, windows)))]
    {
        pid == std::process::id()
    }
}

fn address_matches(address: &str, origin: &str) -> bool {
    let (Ok(url), Ok(origin)) = (Url::parse(address), Url::parse(origin)) else {
        return false;
    };
    is_local_endpoint(address)
        && url.scheme() == origin.scheme()
        && url.host() == origin.host()
        && url.port_or_known_default() == origin.port()
}

fn endpoints(prefs: &control::Preferences, id: &str) -> Result<Vec<String>, String> {
    if let Ok(app) = client(id) {
        let settings = live_config(&app).map_err(|error| error.to_string())?;
        return Ok(live_endpoints(&app, &settings));
    }
    let row = prefs
        .custom
        .iter()
        .find(|row| row.id.as_deref() == Some(id))
        .ok_or("找不到待恢复的自定义客户端。")?;
    backup::validate_targets(std::slice::from_ref(&row.path))?;
    let value = row.read_original()?;
    Ok(value
        .pointer(&row.field)
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
        .into_iter()
        .collect())
}

fn inspect(db: &Database, lock: &Takeover, require_owned: bool) -> Result<(), String> {
    if lock.pid != std::process::id() && owner_alive(lock.pid) {
        return Err("接管锁记录的旧进程仍在运行。请退出旧进程后再试。".into());
    }
    let prefs = control::Preferences::read(db)?;
    for id in lock.clients.keys() {
        let urls = endpoints(&prefs, id)?;
        let owned = urls.iter().any(|url| address_matches(url, &lock.origin));
        if urls
            .iter()
            .any(|url| is_local_endpoint(url) && !address_matches(url, &lock.origin))
        {
            return Err(format!(
                "检测到 {id} 已指向其他本地代理，请先在原软件中断开接管。"
            ));
        }
        if require_owned && !owned {
            return Err(format!(
                "{id} 当前未指向原 Zrouter 监听地址，请选择无损恢复。"
            ));
        }
        // The last step of a successful restore may have removed the manifest
        // just before a power loss. No active endpoint can be left unverified.
        if !owned && !backup::exists(id) && !require_owned {
            forget(id)?;
        } else {
            validate(lock, id)?;
        }
    }
    Ok(())
}

pub(super) fn guard_restore(db: &Database) -> Result<(), String> {
    read()?.map_or(Ok(()), |lock| inspect(db, &lock, false))
}

pub(super) fn pending() -> bool {
    path().exists()
        || CLIENTS.iter().any(|app| backup::exists(app.as_str()))
        || backup::custom_pending().is_ok_and(|ids| !ids.is_empty())
}

pub(super) fn summary() -> Option<serde_json::Value> {
    match read() {
        Ok(Some(lock)) => Some(serde_json::json!({
            "address": lock.origin, "clients": lock.clients.keys().collect::<Vec<_>>(),
        })),
        Ok(None) => None,
        Err(error) => Some(serde_json::json!({"error":error})),
    }
}

pub(super) async fn resume_locked(state: &AppState) -> Result<(), String> {
    let mut lock = read()?.ok_or("没有待重连的接管配置。")?;
    inspect(&state.db, &lock, true)?;
    let (origin, _) = state.proxy_service.build_proxy_urls().await?;
    if origin != lock.origin {
        return Err("监听配置已变更，请先无损恢复原始配置。".into());
    }
    let prefs = control::Preferences::read(&state.db)?;
    let mut routes = BTreeMap::new();
    for row in lock.clients.values() {
        let app = client(&row.protocol)?;
        let id = control::primary(state, &app)?.ok_or("请先配置接管客户端的主线路。")?;
        routes.insert(row.protocol.clone(), id);
    }
    lock.pid = std::process::id();
    write(&lock)?;
    state
        .proxy_service
        .start_on_port(false)
        .await
        .map_err(|error| format!("无法重连原监听地址 {}：{error}", lock.origin))?;
    let result = async {
        for (protocol, id) in routes {
            let app = client(&protocol)?;
            control::prepare_route(state, &app, &id, &prefs).await?;
            if lock.clients.contains_key(&protocol) {
                crate::proxy::codex_ws::select_for_attach(&state.db, &app, &id).await;
                controller::enter_with_route(state, &app, false, Some(&id)).await?;
            }
            if lock
                .clients
                .iter()
                .any(|(key, row)| row.protocol == protocol && key != &protocol)
            {
                control::resume_virtual(state, &app, id).await?;
            }
        }
        Ok(())
    }
    .await;
    if result.is_err() {
        control::reset_virtual_routes();
        if state.proxy_service.is_running().await {
            let _ = state.proxy_service.stop().await;
        }
    }
    result
}

#[tauri::command]
pub(super) async fn z_resume_takeover(state: State<'_, AppState>) -> Result<(), String> {
    let _guard = LIFECYCLE.lock().await;
    if state.proxy_service.is_running().await {
        return Ok(());
    }
    resume_locked(&state).await
}
