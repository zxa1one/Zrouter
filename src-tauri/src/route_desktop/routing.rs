use super::{client, monitor::load_line, CLIENTS, DIRECT_BACKUP, LIFECYCLE};
use crate::{AppState, AppType, Database, Provider};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use tauri::State;

const USE_DEFAULT: &str = "@default";

pub(crate) fn enabled(db: &Database, app: &AppType) -> bool {
    CLIENTS.contains(app) && db.get_bool_flag("zrouter.upgraded").unwrap_or(false)
}

#[derive(Default, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct SplitRules {
    pub enabled: bool,
    pub rules: BTreeMap<String, String>,
}

pub(super) fn split_key(app: &AppType) -> String {
    format!("zrouter.split.{app}")
}

pub(crate) fn read_split(db: &Database, app: &AppType) -> Result<SplitRules, String> {
    db.get_setting(&split_key(app))?
        .map(|raw| serde_json::from_str(&raw).map_err(|err| err.to_string()))
        .transpose()
        .map(Option::unwrap_or_default)
}

#[tauri::command]
pub(super) async fn z_split(
    state: State<'_, AppState>,
    app: String,
    rules: SplitRules,
) -> Result<(), String> {
    let app = client(&app)?;
    let _guard = LIFECYCLE.lock().await;
    validate_rules(&rules.rules)?;
    for id in rules.rules.values() {
        let provider = load_line(&state.db, &app, id)?;
        if !crate::proxy::provider_router::provider_supports_failover(&app, &provider) {
            return Err("所选线路只能直连。".into());
        }
    }
    state.db.set_setting(
        &split_key(&app),
        &serde_json::to_string(&rules).map_err(|e| e.to_string())?,
    )?;
    state.db.advance_route_revision(&app);
    Ok(())
}

#[tauri::command]
pub(super) async fn z_reset_breaker(
    state: State<'_, AppState>,
    cache: State<'_, super::monitor::ProbeCache>,
    app: String,
    id: String,
) -> Result<(), String> {
    let app = client(&app)?;
    let _guard = LIFECYCLE.lock().await;
    load_line(&state.db, &app, &id)?;
    state.proxy_service.reset_circuit(&app, &id).await?;
    cache.clear(&app, &id).await;
    Ok(())
}

pub(super) fn remove_split_target(db: &Database, app: &AppType, id: &str) -> Result<(), String> {
    let mut rules = read_split(db, app)?;
    let prior = rules.rules.len();
    rules.rules.retain(|_, target| target != id);
    if rules.rules.len() != prior {
        db.set_setting(
            &split_key(app),
            &serde_json::to_string(&rules).map_err(|error| error.to_string())?,
        )?;
    }
    Ok(())
}

pub(crate) fn validate_rules(rules: &BTreeMap<String, String>) -> Result<(), String> {
    if rules.len() > 100
        || rules.iter().any(|(pattern, value)| {
            [pattern, value].into_iter().any(|part| {
                part.is_empty()
                    || part.len() > 256
                    || part.trim() != part
                    || part.chars().any(char::is_control)
            })
        })
    {
        return Err("每组最多 100 条规则，匹配项和目标须为 1–256 字符。".into());
    }
    Ok(())
}

pub(crate) fn split_target(db: &Database, app: &AppType, model: &str) -> Option<Provider> {
    let config = read_split(db, app).ok()?;
    if !config.enabled {
        return None;
    }
    let id = match_rule(&config.rules, model)?;
    if id == DIRECT_BACKUP {
        return None;
    }
    db.get_provider_by_id(id, app)
        .ok()
        .flatten()
        .filter(|provider| crate::proxy::provider_router::provider_supports_failover(app, provider))
}

// Exact rules win. Among globs, order by literal specificity and then the pattern text.
pub(crate) fn match_rule<'a>(rules: &'a BTreeMap<String, String>, model: &str) -> Option<&'a str> {
    rules
        .get(model)
        .or_else(|| {
            rules
                .iter()
                .filter(|(pattern, _)| pattern.contains('*') && glob_matches(pattern, model))
                .max_by(|(left, _), (right, _)| {
                    let rank = |pattern: &str| pattern.bytes().filter(|byte| *byte != b'*').count();
                    rank(left).cmp(&rank(right)).then_with(|| right.cmp(left))
                })
                .map(|(_, target)| target)
        })
        .map(String::as_str)
}

fn glob_matches(pattern: &str, text: &str) -> bool {
    let mut parts = pattern.split('*');
    let prefix = parts.next().unwrap_or_default();
    let Some(text) = text.strip_prefix(prefix) else {
        return false;
    };
    let suffix = parts.next_back().unwrap_or_default();
    let Some(mut remaining) = text.strip_suffix(suffix) else {
        return false;
    };
    for part in parts.filter(|part| !part.is_empty()) {
        let Some((_, tail)) = remaining.split_once(part) else {
            return false;
        };
        remaining = tail;
    }
    true
}

pub(super) fn validate_mappings(
    mappings: &BTreeMap<String, String>,
    model: &str,
    gemini: bool,
) -> Result<(), String> {
    validate_rules(mappings)?;
    if mappings.values().any(|target| target == USE_DEFAULT) && model.is_empty() {
        return Err("选择「目标默认模型」前请填写上游默认模型。".into());
    }
    if gemini
        && mappings
            .values()
            .filter(|target| *target != USE_DEFAULT)
            .map(|target| target.strip_prefix("models/").unwrap_or(target))
            .chain((!model.is_empty()).then(|| model.strip_prefix("models/").unwrap_or(model)))
            .any(|target| {
                target.is_empty()
                    || !target
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"-._".contains(&byte))
            })
    {
        return Err("Gemini 映射目标须为有效的模型 ID。".into());
    }
    Ok(())
}

pub(crate) fn mapped_model(app: &AppType, provider: &Provider, model: &str) -> Option<String> {
    let target = match_rule(&provider.meta.as_ref()?.zrouter_models, model)?;
    if target == USE_DEFAULT {
        if *app == AppType::Codex {
            return crate::proxy::providers::codex_provider_upstream_model(provider);
        }
        let key = if *app == AppType::Gemini {
            "GEMINI_MODEL"
        } else {
            "ANTHROPIC_MODEL"
        };
        return provider.settings_config["env"][key]
            .as_str()
            .filter(|value| !value.is_empty())
            .map(str::to_owned);
    }
    Some(target.to_owned())
}

pub(crate) fn gemini_endpoint(endpoint: &str, original: &str, target: &str) -> Option<String> {
    let target = target.strip_prefix("models/").unwrap_or(target);
    if target.is_empty()
        || !target
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-._".contains(&byte))
    {
        return None;
    }
    let (prefix, rest) = endpoint.split_once("/models/")?;
    let suffix = rest.strip_prefix(original)?;
    if !suffix.starts_with(':') {
        return None;
    }
    Some(format!("{prefix}/models/{target}{suffix}"))
}
