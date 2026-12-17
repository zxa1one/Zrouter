use super::{
    backup, budget, client, control, models, recovery, routing, secrets, upstream, Line, CLIENTS,
    DIRECT_BACKUP, LIFECYCLE,
};
use crate::{config, AppState, AppType, Database, Provider};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::Mutex,
};
use tauri::{AppHandle, Manager, State};
use tauri_plugin_dialog::DialogExt;
use uuid::Uuid;

const FORMAT: &str = "zrouter-config";
const MAX_FILE: u64 = 16 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Entry {
    app: String,
    #[serde(flatten)]
    line: Line,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    api_key: Option<String>,
    #[serde(default)]
    queued: bool,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Routes {
    primary: Option<String>,
    failover: bool,
    split: routing::SplitRules,
}

#[derive(Serialize, Deserialize)]
struct Backup {
    format: String,
    version: u8,
    redacted: bool,
    entries: Vec<Entry>,
    #[serde(default)]
    routes: BTreeMap<String, Routes>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    settings: Option<Settings>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Settings {
    preferences: control::Preferences,
    listen_address: String,
    listen_port: u16,
    limits: budget::Limits,
}

#[derive(Default)]
pub(super) struct PreviewCache(Mutex<Option<(Uuid, Backup)>>);

#[derive(Clone, Copy, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(super) enum Strategy {
    Skip,
    Rename,
    Replace,
}

fn empty_source() -> Backup {
    Backup {
        format: FORMAT.into(),
        version: 1,
        redacted: false,
        entries: vec![],
        routes: BTreeMap::new(),
        settings: None,
    }
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T, String> {
    if !path.is_file() || fs::metadata(path).map_err(|_| "无法读取所选文件。")?.len() > MAX_FILE
    {
        return Err("请选择小于 16 MiB 的 JSON 配置文件。".into());
    }
    use std::io::Read;
    let file = fs::File::open(path).map_err(|_| "无法打开所选文件。")?;
    let mut bytes = Vec::new();
    file.take(MAX_FILE + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "无法读取所选文件。")?;
    if bytes.len() as u64 > MAX_FILE {
        return Err("JSON 配置超过 16 MiB。".into());
    }
    serde_json::from_slice(&bytes).map_err(|_| "JSON 配置格式无效。".into())
}

fn source_stamp(path: &Path) -> std::io::Result<Option<(u64, std::time::SystemTime, u64)>> {
    match fs::metadata(path) {
        Ok(meta) if meta.is_file() => {
            #[cfg(unix)]
            use std::os::unix::fs::MetadataExt;
            #[cfg(unix)]
            let inode = meta.ino();
            #[cfg(not(unix))]
            let inode = 0;
            Ok(Some((meta.len(), meta.modified()?, inode)))
        }
        Ok(_) => Err(std::io::Error::other("not a regular file")),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn sqlite_source(path: &Path) -> Result<Vec<(String, Provider)>, String> {
    // SQLite may create a shared-memory sidecar even for a read-only WAL connection.
    // Open a private copy with its WAL so the source is only accessed via read().
    let temp = tempfile::tempdir().map_err(|_| "无法创建私有导入目录。")?;
    let copy = temp.path().join("source.db");
    let paths = ["", "-wal", "-journal"].map(|suffix| {
        (
            PathBuf::from(format!("{}{suffix}", path.display())),
            PathBuf::from(format!("{}{suffix}", copy.display())),
        )
    });
    let stamp = || {
        paths
            .iter()
            .map(|(path, _)| source_stamp(path))
            .collect::<std::io::Result<Vec<_>>>()
    };
    'snapshot: for _ in 0..3 {
        let before = stamp().map_err(|_| "无法读取 CC Switch 数据库。")?;
        if before[0].is_none() {
            return Err("找不到 CC Switch 数据库。".into());
        }
        for ((from, to), state) in paths.iter().zip(&before) {
            if state.is_some() {
                if fs::copy(from, to).is_err() {
                    if stamp().map_err(|_| "无法检查 CC Switch 数据库。")? != before {
                        continue 'snapshot;
                    }
                    return Err("无法复制 CC Switch 数据库到临时目录。".into());
                }
            } else if to.exists() {
                fs::remove_file(to).map_err(|_| "无法处理临时数据库。")?;
            }
        }
        if stamp().map_err(|_| "无法检查 CC Switch 数据库。")? != before {
            continue;
        }
        let connection = Connection::open_with_flags(&copy, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|_| "无法打开 CC Switch 数据库副本。")?;
        let has_meta = connection
            .prepare("SELECT meta FROM providers LIMIT 0")
            .is_ok();
        let selector = if has_meta { "meta" } else { "'{}'" };
        let mut stmt = connection.prepare(&format!(
            "SELECT app_type,id,name,settings_config,{selector} FROM providers WHERE app_type IN ('claude','codex','gemini') ORDER BY app_type,name,id"
        )).map_err(|_| "CC Switch 数据库供应商表格式不受支持。")?;
        let rows = stmt
            .query_map([], |row| {
                let app: String = row.get(0)?;
                let config: String = row.get(3)?;
                let settings = serde_json::from_str(&config).unwrap_or(Value::Null);
                let mut provider = Provider::with_id(row.get(1)?, row.get(2)?, settings, None);
                let meta: Option<String> = row.get(4)?;
                provider.meta = meta.and_then(|raw| serde_json::from_str(&raw).ok());
                Ok((app, provider))
            })
            .map_err(|_| "无法读取 CC Switch 线路。")?;
        return rows
            .collect::<Result<_, _>>()
            .map_err(|_| "无法读取 CC Switch 线路。".into());
    }
    Err("CC Switch 正在更新数据库，请稍后重试。".into())
}

fn cc_switch(path: &Path) -> Result<(Backup, Vec<Value>), String> {
    let source = if path.is_dir() {
        [path.join("cc-switch.db"), path.join("config.json")]
            .into_iter()
            .find(|p| p.is_file())
            .ok_or("该目录内没有 cc-switch.db 或 config.json。")?
    } else {
        path.to_owned()
    };
    let rows = if source
        .extension()
        .is_some_and(|extension| extension.eq_ignore_ascii_case("json"))
    {
        let document: Value = read_json(&source)?;
        let mut rows = vec![];
        for app in CLIENTS {
            if let Some(providers) = document[app.as_str()]["providers"].as_object() {
                for (id, value) in providers {
                    let mut value = value.clone();
                    if let Some(object) = value.as_object_mut() {
                        object.entry("id").or_insert(json!(id));
                    }
                    if let Ok(provider) = serde_json::from_value::<Provider>(value) {
                        rows.push((app.as_str().to_owned(), provider));
                    }
                }
            }
        }
        rows
    } else {
        sqlite_source(&source)?
    };
    let mut backup = empty_source();
    let mut skipped = vec![];
    for (app, provider) in rows {
        match translate(client(&app)?, &provider) {
            Ok(entry) => backup.entries.push(entry),
            Err(reason) => skipped.push(json!({"app":app,"name":provider.name,"reason":reason})),
        }
    }
    Ok((backup, skipped))
}

fn translate(app: AppType, provider: &Provider) -> Result<Entry, &'static str> {
    use crate::proxy::providers::{self, AuthStrategy};
    let meta = provider.meta.as_ref();
    if provider.is_codex_oauth() || provider.is_xai_oauth() || provider.is_github_copilot() {
        return Err("该线路依赖 CC Switch 的登录凭据");
    }
    let adapter = providers::get_adapter(&app).ok_or("不支持的客户端")?;
    let endpoint = adapter
        .extract_base_url(provider)
        .map_err(|_| "缺少 Base URL")?;
    upstream::parse_base_url(&endpoint).map_err(|_| "Base URL 无效或含凭据")?;
    let settings = &provider.settings_config;
    let config = settings.get("config").unwrap_or(&Value::Null);
    let toml = config
        .as_str()
        .and_then(|raw| raw.parse::<toml::Value>().ok());
    let (format, model) = match app {
        AppType::Codex => {
            let doc_model = toml
                .as_ref()
                .and_then(|doc| doc.get("model"))
                .and_then(toml::Value::as_str);
            let format = if providers::codex_provider_uses_anthropic(provider) {
                "anthropic"
            } else if providers::codex_provider_uses_chat_completions(provider) {
                "openai_chat"
            } else {
                "openai_responses"
            };
            (
                format,
                doc_model
                    .or_else(|| config["model"].as_str())
                    .or_else(|| settings["model"].as_str()),
            )
        }
        AppType::Claude => (
            providers::get_claude_api_format(provider),
            settings["env"]["ANTHROPIC_MODEL"].as_str(),
        ),
        AppType::Gemini => (
            "gemini_native",
            settings["env"]["GEMINI_MODEL"]
                .as_str()
                .or_else(|| config["model"]["name"].as_str()),
        ),
        _ => return Err("不支持的客户端"),
    };
    let auth = adapter.extract_auth(provider);
    if auth
        .as_ref()
        .is_some_and(|auth| auth.strategy == AuthStrategy::GoogleOAuth)
    {
        return Err("该线路依赖 Google OAuth 登录凭据");
    }
    let auth_mode = match auth.as_ref().map(|auth| &auth.strategy) {
        Some(AuthStrategy::Bearer | AuthStrategy::ClaudeAuth) if format == "anthropic" => "bearer",
        _ => "key",
    };
    let api_key = auth
        .map(|auth| auth.api_key)
        .filter(|key| !key.is_empty() && key != "PROXY_MANAGED");
    if api_key.is_none() && !super::is_local_endpoint(&endpoint) {
        return Err("没有可迁移的 API Key");
    }
    let mut model = model.unwrap_or_default().to_owned();
    let mut catalog = model_catalog(settings, &model)?;
    if model.is_empty() {
        if let Some(first) = catalog.first() {
            model = first.model.clone();
        }
    }
    for field in [
        "ANTHROPIC_DEFAULT_OPUS_MODEL",
        "ANTHROPIC_DEFAULT_SONNET_MODEL",
        "ANTHROPIC_DEFAULT_HAIKU_MODEL",
    ] {
        if let Some(id) = settings["env"][field].as_str().filter(|id| !id.is_empty()) {
            if !catalog.iter().any(|row| row.model == id) {
                catalog.push(models::LineModel {
                    model: id.into(),
                    ..Default::default()
                });
            }
        }
    }
    if app == AppType::Codex && model.is_empty() {
        return Err("缺少 Codex 默认模型");
    }
    Ok(Entry {
        app: app.as_str().into(),
        api_key,
        queued: false,
        line: Line {
            id: Some(provider.id.clone()),
            name: provider.name.clone(),
            endpoint,
            format: format.into(),
            model,
            models: catalog,
            auth: auth_mode.into(),
            timeout: meta.and_then(|m| m.zrouter_timeout),
            mappings: Default::default(),
            pricing: None,
            balance: None,
            priority: None,
            backup: false,
            key: String::new(),
        },
    })
}

fn model_catalog(settings: &Value, model: &str) -> Result<Vec<models::LineModel>, &'static str> {
    if settings.pointer("/modelCatalog/models").is_some() {
        return models::configured(settings, model).map_err(|_| "模型列表格式无效");
    }
    let mut rows = models::configured(settings, model).map_err(|_| "模型列表格式无效")?;
    if let Some(models) = settings.get("models").and_then(Value::as_array) {
        for value in models {
            let Some(id) = value
                .as_str()
                .or_else(|| value["id"].as_str())
                .or_else(|| value["model"].as_str())
            else {
                continue;
            };
            if !rows.iter().any(|row| row.model == id) {
                rows.push(models::LineModel {
                    model: id.to_owned(),
                    ..Default::default()
                });
            }
        }
    }
    Ok(rows)
}

async fn collect(state: &AppState, redacted: bool) -> Result<Backup, String> {
    let mut backup = empty_source();
    backup.redacted = redacted;
    for app in CLIENTS {
        let primary = control::primary(state, &app)?;
        let config = state.db.get_proxy_config_for_app(&app).await?;
        backup.routes.insert(
            app.as_str().into(),
            Routes {
                primary,
                failover: config.auto_failover_enabled,
                split: routing::read_split(&state.db, &app)?,
            },
        );
        for row in state
            .db
            .get_all_providers(&app)?
            .into_values()
            .filter(|row| row.id != DIRECT_BACKUP)
        {
            let mut line = Line::from_provider(&app, &row)?;
            let api_key = Some(std::mem::take(&mut line.key)).filter(|key| !key.is_empty());
            backup.entries.push(Entry {
                line,
                app: app.as_str().into(),
                api_key,
                queued: row.in_failover_queue,
            });
        }
    }
    let config = state.db.get_global_proxy_config().await?;
    let limits = state
        .db
        .get_setting(budget::CONFIG_KEY)?
        .map(|raw| serde_json::from_str(&raw))
        .transpose()
        .map_err(|_| "预算配置格式无效。")?
        .unwrap_or_default();
    backup.settings = Some(Settings {
        preferences: control::Preferences::read(&state.db)?,
        listen_address: config.listen_address,
        listen_port: config.listen_port,
        limits,
    });
    Ok(backup)
}

fn encode(mut backup: Backup) -> Result<Vec<u8>, String> {
    let mut keys = vec![];
    if backup.redacted {
        // Form fields are explicitly selected above. Also strip any credentials
        // accidentally pasted into free-text fields, URL paths or mapping keys.
        for entry in &mut backup.entries {
            keys.extend(entry.api_key.take());
            entry.line.balance = None;
            entry.line.pricing = None;
        }
        backup.settings = None;
    }
    let mut value = serde_json::to_value(backup).map_err(|_| "无法生成配置备份。")?;
    if value["redacted"] == true {
        redact(&mut value, &keys);
    }
    serde_json::to_vec_pretty(&value).map_err(|_| "无法生成配置备份。".into())
}

fn redact(value: &mut Value, keys: &[String]) {
    let clean = |value: &str| crate::redact_known_secrets_strict(value, keys);
    match value {
        Value::String(text) => *text = clean(text),
        Value::Array(items) => items.iter_mut().for_each(|item| redact(item, keys)),
        Value::Object(fields) => {
            *fields = std::mem::take(fields)
                .into_iter()
                .map(|(key, mut value)| {
                    redact(&mut value, keys);
                    (clean(&key), value)
                })
                .collect();
        }
        _ => (),
    }
}

fn put(tx: &Transaction<'_>, key: &str, value: &str) -> rusqlite::Result<usize> {
    tx.execute("INSERT INTO settings(key,value) VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value", params![key,value])
}

fn apply(
    db: &Database,
    backup: Backup,
    selection: &[usize],
    strategy: Strategy,
) -> Result<(usize, usize), String> {
    if backup.format != FORMAT || backup.version != 1 {
        return Err("配置备份版本不受支持。".into());
    }
    let replace = strategy == Strategy::Replace;
    if replace && backup.redacted {
        return Err("脱敏模板可合并导入。".into());
    }
    let mut selection = selection.iter().copied().collect::<BTreeSet<_>>();
    if replace {
        selection = (0..backup.entries.len()).collect();
    }
    if selection
        .last()
        .is_some_and(|index| *index >= backup.entries.len())
    {
        return Err("所选线路已失效。".into());
    }
    let mut conn = crate::database::lock_conn!(db.conn);
    let tx = conn.transaction().map_err(sql_error)?;
    let previous = {
        let mut stmt = tx.prepare("SELECT app_type, name, id FROM providers WHERE app_type IN ('claude','codex','gemini') AND id != ?1 ORDER BY id").map_err(sql_error)?;
        let rows = stmt
            .query_map([DIRECT_BACKUP], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })
            .map_err(sql_error)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(sql_error)?
    };
    let mut names: BTreeMap<_, _> = previous
        .into_iter()
        .map(|(app, name, id)| ((app, name), id))
        .collect();
    if replace {
        tx.execute(
            "DELETE FROM providers WHERE app_type IN ('claude','codex','gemini') AND id != ?1",
            [DIRECT_BACKUP],
        )
        .map_err(sql_error)?;
    }
    let mut ids: BTreeMap<(String, String), String> = BTreeMap::new();
    let mut imported = 0;
    let mut skipped = 0;
    for (index, entry) in backup.entries.into_iter().enumerate() {
        if !selection.contains(&index) {
            continue;
        }
        let Entry {
            app,
            mut line,
            api_key,
            queued,
        } = entry;
        let app_type = client(&app)?;
        let source_id = line.id.take().unwrap_or_default();
        let base_name = line.name.trim().to_owned();
        let same = names.get(&(app.clone(), base_name.clone()));
        if let Some(existing) = same {
            if strategy == Strategy::Skip {
                ids.insert((app, source_id), existing.clone());
                skipped += 1;
                continue;
            }
        }
        line.name = if strategy == Strategy::Rename && same.is_some() {
            (2..)
                .map(|i| format!("{base_name} ({i})"))
                .find(|name| !names.contains_key(&(app.clone(), name.clone())))
                .unwrap()
        } else {
            base_name
        };
        let id = if replace && Uuid::parse_str(&source_id).is_ok() {
            source_id.clone()
        } else {
            Uuid::new_v4().to_string()
        };
        let key = api_key.unwrap_or_default();
        let mut provider = Provider::with_id(id.clone(), line.name.clone(), Value::Null, None);
        line.apply_inner(&app_type, &mut provider, &key, true)?;
        provider.settings_config = secrets::seal(&id, &provider.settings_config)?;
        let meta = provider.meta.unwrap_or_default();
        tx.execute("INSERT INTO providers(id,app_type,name,settings_config,category,created_at,sort_index,meta,in_failover_queue) VALUES (?1,?2,?3,?4,'custom',?5,?6,?7,?8)",
            params![id, app, provider.name, provider.settings_config.to_string(), chrono::Utc::now().timestamp_millis(), provider.sort_index, serde_json::to_string(&meta).map_err(|_| "线路配置无效。")?, queued]).map_err(sql_error)?;
        names.insert((app.clone(), provider.name), id.clone());
        ids.insert((app, source_id), id);
        imported += 1;
    }
    for app in CLIENTS {
        let protocol = app.as_str();
        let primary = control::primary_key(&app);
        let split = routing::split_key(&app);
        if replace {
            tx.execute(
                "DELETE FROM settings WHERE key IN (?1,?2)",
                params![primary, split],
            )
            .map_err(sql_error)?;
        }
        if let Some(routes) = backup.routes.get(protocol) {
            let mapped = |id: &str| ids.get(&(protocol.to_owned(), id.to_owned()));
            if let Some(id) = routes.primary.as_deref().and_then(mapped) {
                if replace {
                    put(&tx, &primary, id).map_err(sql_error)?;
                } else {
                    tx.execute(
                        "INSERT OR IGNORE INTO settings(key,value) VALUES(?1,?2)",
                        params![primary, id],
                    )
                    .map_err(sql_error)?;
                }
            }
            routing::validate_rules(&routes.split.rules)?;
            let mut rules = routing::SplitRules {
                enabled: routes.split.enabled,
                rules: routes
                    .split
                    .rules
                    .iter()
                    .filter_map(|(pattern, id)| Some((pattern.clone(), mapped(id)?.clone())))
                    .collect(),
            };
            if !replace {
                if let Some(raw) = tx
                    .query_row("SELECT value FROM settings WHERE key=?1", [&split], |row| {
                        row.get::<_, String>(0)
                    })
                    .optional()
                    .map_err(sql_error)?
                {
                    let existing: routing::SplitRules =
                        serde_json::from_str(&raw).map_err(|_| "本地分流规则无效。")?;
                    rules.enabled = existing.enabled;
                    rules.rules.extend(existing.rules);
                }
            }
            routing::validate_rules(&rules.rules)?;
            put(
                &tx,
                &split,
                &serde_json::to_string(&rules).map_err(|_| "分流规则无效。")?,
            )
            .map_err(sql_error)?;
            if replace {
                tx.execute(
                    "UPDATE proxy_config SET auto_failover_enabled=?1 WHERE app_type=?2",
                    params![routes.failover, app],
                )
                .map_err(sql_error)?;
            }
        }
    }
    if replace {
        if let Some(mut settings) = backup.settings {
            let ip = settings
                .listen_address
                .parse::<std::net::IpAddr>()
                .map_err(|_| "备份的监听地址无效。")?;
            if !ip.is_loopback() || settings.listen_port < 1024 {
                return Err("备份的监听地址无效。".into());
            }
            settings.limits.validate()?;
            settings.preferences.validate_policy()?;
            for row in &settings.preferences.custom {
                row.validate()?;
            }
            // LaunchAgents are tied to an installation path and are managed in Settings.
            let existing: Option<String> = tx
                .query_row(
                    "SELECT value FROM settings WHERE key='zrouter.desktop'",
                    [],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql_error)?;
            settings.preferences.login = existing
                .as_deref()
                .and_then(|raw| serde_json::from_str::<control::Preferences>(raw).ok())
                .is_some_and(|prefs| prefs.login);
            for (key, value) in [
                (
                    "zrouter.desktop",
                    serde_json::to_string(&settings.preferences),
                ),
                (
                    "zrouter.retry-policy",
                    serde_json::to_string(&(
                        &settings.preferences.failover_statuses,
                        settings.preferences.failover_timeout,
                    )),
                ),
                (budget::CONFIG_KEY, serde_json::to_string(&settings.limits)),
            ] {
                put(&tx, key, &value.map_err(|_| "备份设置无效。")?).map_err(sql_error)?;
            }
            tx.execute("UPDATE proxy_config SET listen_address=?1,listen_port=?2,max_retries=?3,circuit_failure_threshold=CASE WHEN auto_failover_enabled OR ?6 THEN ?4 ELSE 0 END,circuit_timeout_seconds=?5",
                params![ip.to_string(),settings.listen_port,settings.preferences.retries,settings.preferences.circuit_failures,settings.preferences.circuit_cooldown,settings.preferences.single_line_breaker]).map_err(sql_error)?;
        }
    }
    tx.commit().map_err(sql_error)?;
    for app in CLIENTS {
        db.advance_route_revision(&app);
    }
    Ok((imported, skipped))
}

fn sql_error(_: rusqlite::Error) -> String {
    "无法写入 Zrouter 配置。已回滚本次导入。".into()
}

#[tauri::command]
pub(super) async fn z_migration_preview(
    handle: AppHandle,
    source: String,
) -> Result<Option<Value>, String> {
    tauri::async_runtime::spawn_blocking(move || {
        let is_backup = source == "backup";
        let path = match source.as_str() {
            "auto" => config::get_home_dir().join(".cc-switch"),
            "directory" | "file" | "backup" => {
                let dialog = handle.dialog().file().set_title(if is_backup { "打开 Zrouter 配置备份" } else { "选择 CC Switch 数据源" });
                let picked = if source == "directory" { dialog.blocking_pick_folder() } else { dialog.blocking_pick_file() };
                let Some(picked) = picked else { return Ok(None) };
                picked.into_path().map_err(|_| "无法读取所选路径。")?
            }
            _ => return Err("未知的导入来源。".into()),
        };
        let (backup, skipped) = if is_backup {
            (read_json::<Backup>(&path)?, vec![])
        } else { cc_switch(&path)? };
        if backup.format != FORMAT || backup.version != 1 { return Err("配置备份版本不受支持。".into()); }
        let token = Uuid::new_v4();
        let rows = backup.entries.iter().enumerate().map(|(i, entry)| json!({
            "index":i, "app":entry.app, "name":entry.line.name, "format":entry.line.format,
            "endpoint": crate::redact_url_for_log(&entry.line.endpoint), "model":entry.line.model,
            "models": entry.line.models.len(), "hasKey": entry.api_key.as_ref().is_some_and(|key| !key.is_empty()),
        })).collect::<Vec<_>>();
        let redacted = backup.redacted;
        let keys = backup.entries.iter().filter_map(|entry| entry.api_key.clone()).collect::<Vec<_>>();
        let mut preview = json!({"token":token,"rows":rows,"skipped":skipped,"redacted":redacted});
        if let Some(rows) = preview["rows"].as_array_mut() {
            for row in rows {
                for field in ["endpoint","model","name"] { redact(&mut row[field], &keys); }
            }
        }
        *handle.state::<PreviewCache>().0.lock().map_err(|_| "无法保存导入预览。")? = Some((token,backup));
        Ok(Some(preview))
    }).await.map_err(|_| "读取导入文件失败。")?
}

#[tauri::command]
pub(super) async fn z_migration_import(
    state: State<'_, AppState>,
    cache: State<'_, PreviewCache>,
    token: Uuid,
    selection: Vec<usize>,
    strategy: Strategy,
) -> Result<Value, String> {
    let _guard = LIFECYCLE.lock().await;
    if strategy == Strategy::Replace
        && (state.proxy_service.is_running().await || recovery::pending())
    {
        return Err("请先断开接管并恢复客户端配置，再覆盖导入。".into());
    }
    let preview = cache.0.lock().map_err(|_| "无法读取导入预览。")?.take();
    let (_, backup) = preview
        .filter(|(id, _)| *id == token)
        .ok_or("导入预览已失效，请重新选择。")?;
    let db = state.db.clone();
    let (imported, skipped) =
        tauri::async_runtime::spawn_blocking(move || apply(&db, backup, &selection, strategy))
            .await
            .map_err(|_| "写入配置失败。")??;
    Ok(json!({"imported":imported,"skipped":skipped}))
}

#[tauri::command]
pub(super) async fn z_config_export(
    handle: AppHandle,
    state: State<'_, AppState>,
    redacted: bool,
) -> Result<Option<String>, String> {
    let backup = {
        let _guard = LIFECYCLE.lock().await;
        collect(&state, redacted).await?
    };
    tauri::async_runtime::spawn_blocking(move || {
        let dialog = handle
            .dialog()
            .file()
            .add_filter("JSON", &["json"])
            .set_file_name(if redacted {
                "Zrouter-Template.json"
            } else {
                "Zrouter-Backup.json"
            });
        let Some(file) = dialog.blocking_save_file() else {
            return Ok(None);
        };
        let path = file.into_path().map_err(|_| "无法读取保存路径。")?;
        backup::validate_targets(std::slice::from_ref(&path))?;
        if config::resolved_path(&path).starts_with(config::get_device_config_dir())
            || !path
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("json"))
        {
            return Err("请选择 Zrouter 数据目录以外的 JSON 文件。".into());
        }
        config::atomic_write_private(&path, &encode(backup)?).map_err(|_| "无法保存配置备份。")?;
        Ok(Some(path.display().to_string()))
    })
    .await
    .map_err(|_| "保存配置备份失败。")?
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    const SECRET: &str = "sk-fixture-only-83961";

    fn source(path: &Path) -> Connection {
        let conn = Connection::open(path).unwrap();
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
            CREATE TABLE providers(id TEXT, app_type TEXT, name TEXT, settings_config TEXT, meta TEXT);").unwrap();
        let catalog = json!({"models":[
            {"model":"gpt-X","displayName":"Menu X","contextWindow":272000,"reasoningLevels":["low","high"],"defaultReasoningLevel":"high"},
            {"model":"gpt-Y"}
        ]});
        let rows = [
            (
                "claude",
                json!({"env":{"ANTHROPIC_BASE_URL":"https://c.example/v1","ANTHROPIC_AUTH_TOKEN":SECRET,"ANTHROPIC_MODEL":"claude-X","ANTHROPIC_DEFAULT_HAIKU_MODEL":"claude-Y"}}),
                json!({"apiFormat":"anthropic","apiKeyField":"ANTHROPIC_AUTH_TOKEN"}),
            ),
            (
                "codex",
                json!({"auth":{"OPENAI_API_KEY":SECRET},"config":"model = 'gpt-X'\nmodel_provider = 'relay'\n[model_providers.relay]\nname = 'Relay'\nbase_url = 'https://o.example/v1'\nwire_api = 'chat'","modelCatalog":catalog}),
                json!({}),
            ),
            (
                "gemini",
                json!({"env":{"GOOGLE_GEMINI_BASE_URL":"https://g.example/v1beta","GEMINI_API_KEY":SECRET},"config":{"model":{"name":"gemini-X"}}}),
                json!({}),
            ),
        ];
        for (app, settings, meta) in rows {
            conn.execute(
                "INSERT INTO providers VALUES (?1,?1,'Fixture',?2,?3)",
                params![app, settings.to_string(), meta.to_string()],
            )
            .unwrap();
        }
        conn
    }

    fn snapshot(dir: &Path) -> BTreeMap<PathBuf, (std::time::SystemTime, Vec<u8>)> {
        fs::read_dir(dir)
            .unwrap()
            .map(|entry| {
                let path = entry.unwrap().path();
                (
                    path.clone(),
                    (
                        fs::metadata(&path).unwrap().modified().unwrap(),
                        Sha256::digest(fs::read(path).unwrap()).to_vec(),
                    ),
                )
            })
            .collect()
    }

    #[test]
    fn cc_switch_wal_import_is_read_only_and_preserves_three_protocols_and_catalog() {
        let dir = tempfile::tempdir().unwrap();
        let cc = dir.path().join(".cc-switch");
        fs::create_dir(&cc).unwrap();
        let conn = source(&cc.join("cc-switch.db"));
        let before = snapshot(&cc);
        let (found, skipped) = cc_switch(&cc).unwrap();
        assert!(skipped.is_empty(), "{skipped:?}");
        assert_eq!(found.entries.len(), 3);
        let db = Database::memory().unwrap();
        assert_eq!(
            apply(&db, found, &[0, 1, 2], Strategy::Skip).unwrap(),
            (3, 0)
        );
        let (same, _) = cc_switch(&cc).unwrap();
        assert_eq!(
            apply(&db, same, &[0, 1, 2], Strategy::Skip).unwrap(),
            (0, 3)
        );
        let (renamed, _) = cc_switch(&cc).unwrap();
        assert_eq!(apply(&db, renamed, &[1], Strategy::Rename).unwrap(), (1, 0));
        for (app, expected) in [
            (AppType::Claude, "anthropic"),
            (AppType::Codex, "openai_chat"),
            (AppType::Gemini, "gemini_native"),
        ] {
            let providers = db.get_all_providers(&app).unwrap();
            let row = providers
                .values()
                .find(|row| row.name == "Fixture")
                .unwrap();
            let line = Line::from_provider(&app, row).unwrap();
            assert_eq!(line.key, SECRET);
            assert_eq!(line.format, expected);
            if app == AppType::Codex {
                assert!(providers.values().any(|row| row.name == "Fixture (2)"));
                assert_eq!(line.model, "gpt-X");
                assert_eq!(line.models[0].display_name.as_deref(), Some("Menu X"));
                assert_eq!(line.models[0].context_window, Some(272000));
                assert_eq!(
                    line.models[0].default_reasoning_level.as_deref(),
                    Some("high")
                );
                assert_eq!(line.models[1].model, "gpt-Y");
            }
        }
        assert_eq!(snapshot(&cc), before);
        drop(conn);
    }

    #[tokio::test]
    async fn backup_roundtrip_restores_keys_and_remaps_routes_and_redacts_template() {
        let dir = tempfile::tempdir().unwrap();
        let _conn = source(&dir.path().join("cc-switch.db"));
        let (found, _) = cc_switch(dir.path()).unwrap();
        let state = AppState::new(std::sync::Arc::new(Database::memory().unwrap()));
        apply(&state.db, found, &[0, 1, 2], Strategy::Skip).unwrap();
        let old = state.db.get_all_providers(&AppType::Codex).unwrap();
        let id = old.keys().next().unwrap();
        state
            .db
            .set_setting(&control::primary_key(&AppType::Codex), id)
            .unwrap();
        state
            .db
            .set_setting(
                &routing::split_key(&AppType::Codex),
                &json!({"enabled":true,"rules":{"*mini*":id}}).to_string(),
            )
            .unwrap();
        state.db.add_to_failover_queue(&AppType::Codex, id).unwrap();

        let full = encode(collect(&state, false).await.unwrap()).unwrap();
        assert!(String::from_utf8_lossy(&full).contains(SECRET));
        let template = encode(collect(&state, true).await.unwrap()).unwrap();
        assert!(!String::from_utf8_lossy(&template).contains(SECRET));
        assert!(!String::from_utf8_lossy(&template).contains("apiKey"));
        let clone = Database::memory().unwrap();
        let template: Backup = serde_json::from_slice(&template).unwrap();
        assert_eq!(
            apply(&clone, template, &[0, 1, 2], Strategy::Skip)
                .unwrap()
                .0,
            3
        );
        assert_ne!(
            clone
                .get_all_providers(&AppType::Codex)
                .unwrap()
                .keys()
                .next(),
            Some(id)
        );
        let full: Backup = serde_json::from_slice(&full).unwrap();
        assert_eq!(apply(&clone, full, &[], Strategy::Replace).unwrap().0, 3);
        let imported = clone
            .get_provider_by_id(id, &AppType::Codex)
            .unwrap()
            .unwrap();
        assert_eq!(
            Line::from_provider(&AppType::Codex, &imported).unwrap().key,
            SECRET
        );
        assert_eq!(
            &routing::read_split(&clone, &AppType::Codex).unwrap().rules["*mini*"],
            id
        );
        assert!(imported.in_failover_queue);
        assert_eq!(
            clone.get_global_proxy_config().await.unwrap().listen_port,
            15722
        );
    }
}
