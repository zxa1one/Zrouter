use super::{client, line_spec, monitor::load_line, upstream, Line};
use crate::{
    proxy::types::GlobalProxyConfig,
    services::model_fetch::{
        build_models_url_candidates, catalog_entry_id, ends_with_version_segment, FetchedModel,
    },
    AppState,
};
use reqwest::{Client, Response, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashSet},
    time::Duration,
};
use tauri::State;
use upstream::Auth;
use url::Url;

#[cfg(test)]
mod tests;

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct LineModel {
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasoning_levels: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_reasoning_level: Option<String>,
}

pub(super) fn configured(config: &Value, default_model: &str) -> Result<Vec<LineModel>, String> {
    let mut models: Vec<LineModel> = config
        .pointer("/modelCatalog/models")
        .map(|value| serde_json::from_value(value.clone()).map_err(|_| "无法读取线路模型列表。"))
        .transpose()?
        .unwrap_or_default();
    // Existing routes only have a single upstream model field.
    if !default_model.is_empty() && !models.iter().any(|row| row.model == default_model) {
        models.insert(
            0,
            LineModel {
                model: default_model.to_owned(),
                ..Default::default()
            },
        );
    }
    Ok(models)
}

pub(super) fn validate(models: &mut [LineModel], default_model: &str) -> Result<(), String> {
    const EFFORTS: &[&str] = &["none", "minimal", "low", "medium", "high", "xhigh", "max"];
    let mut ids = HashSet::new();
    for row in models {
        row.model = row.model.trim().to_owned();
        if row.model.is_empty() || row.model.chars().any(char::is_control) {
            return Err("请为每一行填写有效的实际请求模型。".into());
        }
        if !ids.insert(row.model.clone()) {
            return Err(format!("模型列表中存在重复的 ID：{}", row.model));
        }
        row.display_name = row
            .display_name
            .take()
            .map(|name| name.trim().to_owned())
            .filter(|name| !name.is_empty());
        if row.context_window == Some(0) {
            return Err("上下文窗口须为正整数。".into());
        }
        if row
            .reasoning_levels
            .iter()
            .any(|level| !EFFORTS.contains(&level.as_str()))
            || row
                .default_reasoning_level
                .as_ref()
                .is_some_and(|level| !row.reasoning_levels.contains(level))
        {
            return Err("模型的思考等级无效。".into());
        }
    }
    if !ids.is_empty() && !ids.contains(default_model) {
        return Err("请从模型列表中选择一个默认主模型。".into());
    }
    Ok(())
}

#[tauri::command]
pub(super) async fn fetch_provider_models(
    state: State<'_, AppState>,
    app: String,
    id: Option<String>,
    endpoint: String,
    key: String,
    format: String,
) -> Result<Vec<FetchedModel>, String> {
    let app = client(&app)?;
    line_spec(&app, &format)?;
    let base = upstream::parse_base_url(&endpoint)?;
    let mut key = key.trim().to_owned();
    if key.is_empty() {
        if let Some(id) = id {
            let provider = load_line(&state.db, &app, &id)?;
            let existing = Line::from_provider(&app, &provider)?;
            if upstream::parse_base_url(&existing.endpoint)
                .is_ok_and(|saved| saved.origin() == base.origin())
            {
                key = existing.key;
            }
        }
        if key.is_empty() && !crate::proxy::http_client::is_loopback_url(base.as_str()) {
            return Err("请填写此 Base URL 对应的 API Key。".into());
        }
    }
    let listen = state.db.get_global_proxy_config().await?;
    fetch(&base, &key, &format, &listen).await
}

fn model_urls(base: &Url, format: &str) -> Result<Vec<Url>, String> {
    let mut root = base.clone();
    let path = upstream::base_path(base.path());
    root.set_path(path);
    if format == "gemini_native" {
        if let Some(path) = path.strip_suffix("/v1alpha") {
            root.set_path(path);
        }
        let native = crate::proxy::gemini_url::build_gemini_native_url(
            root.as_str(),
            "/v1beta/models?pageSize=1000",
        );
        return Ok(vec![
            Url::parse(&native).map_err(|_| "Gemini 模型列表 URL 无效。")?
        ]);
    }
    let mut urls = build_models_url_candidates(root.as_str(), false, None)?;
    if !ends_with_version_segment(path) {
        root.set_path(&format!("{path}/models"));
        urls.insert(1, root.to_string());
    }
    urls.into_iter()
        .map(|url| Url::parse(&url).map_err(|_| "模型列表 URL 无效。".into()))
        .collect()
}

async fn fetch(
    base: &Url,
    key: &str,
    format: &str,
    listen: &GlobalProxyConfig,
) -> Result<Vec<FetchedModel>, String> {
    let http = upstream::direct_client(base, Duration::from_secs(15))?;
    let candidates = model_urls(base, format)?;
    tokio::time::timeout(Duration::from_secs(40), async {
        crate::proxy::upstream_guard::reject_self_forwarding(
            base.as_str(),
            &listen.listen_address,
            listen.listen_port,
        )
        .await
        .map_err(|_| "模型列表地址指向 Zrouter 自身，请填写上游地址。")?;
        fetch_candidates(&http, candidates, key, format).await
    })
    .await
    .map_err(|_| "获取上游模型列表超时。")?
}

async fn fetch_candidates(
    http: &Client,
    candidates: Vec<Url>,
    key: &str,
    format: &str,
) -> Result<Vec<FetchedModel>, String> {
    let auth_methods: &[Auth] = match (format, key.is_empty()) {
        ("anthropic", false) => &[Auth::AnthropicKey, Auth::AnthropicBearer],
        ("anthropic", true) => &[Auth::AnthropicKey],
        ("gemini_native", false) => &[Auth::GeminiKey, Auth::Bearer],
        _ => &[Auth::Bearer],
    };
    let mut errors = Vec::new();
    for url in candidates {
        let mut try_next_path = false;
        for &auth in auth_methods {
            let response = request(http, &url, auth, key).await?;
            let status = response.status();
            if status.is_success() {
                return read_pages(http, url, response, auth, key, format).await;
            }
            errors.push(http_error(&url, response, key).await);
            try_next_path |= status == StatusCode::NOT_FOUND;
            if !matches!(
                status,
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::NOT_FOUND
            ) {
                return Err(errors.join("\n"));
            }
        }
        if !try_next_path {
            break;
        }
    }
    Err(errors.join("\n"))
}

async fn request(http: &Client, url: &Url, auth: Auth, key: &str) -> Result<Response, String> {
    auth.apply(http.get(url.clone()), key)
        .send()
        .await
        .map_err(|error| {
            format!(
                "{} · {}",
                upstream::safe_url(url, key),
                upstream::safe_text(&error.without_url().to_string(), key)
            )
        })
}

async fn http_error(url: &Url, response: Response, key: &str) -> String {
    let status = response.status();
    let (excerpt, balance_error) = upstream::error_excerpt(response, key, 200).await;
    let hint = if balance_error {
        "线路余额不足 · "
    } else {
        ""
    };
    format!(
        "HTTP {status} · {hint}{}\n{excerpt}",
        upstream::safe_url(url, key)
    )
}

async fn read_pages(
    http: &Client,
    url: Url,
    mut response: Response,
    auth: Auth,
    key: &str,
    format: &str,
) -> Result<Vec<FetchedModel>, String> {
    const MAX_PAGE_BYTES: usize = 8 * 1024 * 1024;
    let mut all = BTreeMap::new();
    let mut cursors = HashSet::new();
    loop {
        let page_url = response.url().clone();
        if !response.status().is_success() {
            return Err(http_error(&page_url, response, key).await);
        }
        let status = response.status();
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| "读取模型列表响应失败。")?
        {
            if chunk.len() > MAX_PAGE_BYTES - body.len() {
                return Err("上游单页模型列表过大。".into());
            }
            body.extend_from_slice(&chunk);
        }
        let invalid = || {
            format!(
                "HTTP {status} · {}\n上游未返回模型列表。{}",
                upstream::safe_url(&page_url, key),
                upstream::excerpt(&String::from_utf8_lossy(&body), key, 200)
            )
        };
        let page: Value = serde_json::from_slice(&body).map_err(|_| invalid())?;
        let gemini = format == "gemini_native";
        let models = page
            .as_array()
            .or_else(|| page.get("data")?.as_array())
            .or_else(|| page.get("models")?.as_array())
            .ok_or_else(invalid)?;
        for entry in models {
            let Some(id) = entry.as_str().or_else(|| catalog_entry_id(entry, gemini)) else {
                continue;
            };
            let id = id.trim();
            let id = if gemini {
                crate::proxy::gemini_url::normalize_gemini_model_id(id)
            } else {
                id
            };
            if id.is_empty() || id.chars().any(char::is_control) {
                continue;
            }
            // Model metadata is untrusted and some relays echo request credentials.
            if id == key || (key.len() >= 8 && upstream::safe_text(id, key) != id) {
                continue;
            }
            all.entry(id.to_owned()).or_insert_with(|| FetchedModel {
                id: id.to_owned(),
                owned_by: entry
                    .get("owned_by")
                    .and_then(Value::as_str)
                    .map(|owner| upstream::safe_text(owner, key)),
            });
        }

        let cursor = match format {
            "gemini_native" => page
                .get("nextPageToken")
                .and_then(Value::as_str)
                .map(|value| ("pageToken", value)),
            "anthropic" if page["has_more"] == true => {
                page["last_id"].as_str().map(|value| ("after_id", value))
            }
            _ => None,
        };
        let Some((field, value)) = cursor.filter(|(_, value)| !value.is_empty()) else {
            return Ok(all.into_values().collect());
        };
        if !cursors.insert(value.to_owned()) {
            return Err("上游重复返回相同分页游标。".into());
        }
        let mut next = url.clone();
        next.query_pairs_mut().append_pair(field, value);
        response = request(http, &next, auth, key).await?;
    }
}
