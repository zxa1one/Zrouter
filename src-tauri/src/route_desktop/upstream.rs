use reqwest::{Client, RequestBuilder, Response};
use std::time::Duration;
use url::Url;

pub(super) fn parse_base_url(raw: &str) -> Result<Url, String> {
    if raw.trim().is_empty() {
        return Err("请先填写 Base URL。".into());
    }
    let url = Url::parse(raw.trim()).map_err(|_| "请输入有效的上游 URL。")?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err("请输入 HTTP 或 HTTPS 的 Base URL。凭据请填入 API Key 字段。".into());
    }
    Ok(url)
}

pub(super) fn base_path(path: &str) -> &str {
    let path = path.trim_end_matches('/');
    let root = [
        "/chat/completions",
        "/responses/compact",
        "/responses",
        "/messages",
        "/models",
    ]
    .iter()
    .find_map(|suffix| path.strip_suffix(suffix))
    .or_else(|| {
        let (base, resource) = path.rsplit_once("/models/")?;
        let (_, method) = resource.rsplit_once(':')?;
        matches!(method, "generateContent" | "streamGenerateContent").then_some(base)
    })
    .unwrap_or(path);
    root.trim_end_matches('/')
}

pub(super) fn direct_client(url: &Url, timeout: Duration) -> Result<Client, String> {
    let builder = Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(timeout.min(Duration::from_secs(5)))
        .timeout(timeout)
        .user_agent("Zrouter");
    crate::proxy::http_client::build_for_url(builder, url.as_str())
        .map_err(|_| "无法创建上游 HTTP 客户端。".into())
}

#[derive(Clone, Copy)]
pub(super) enum Auth {
    Bearer,
    AnthropicKey,
    AnthropicBearer,
    GeminiKey,
}

impl Auth {
    pub(super) fn apply(self, request: RequestBuilder, key: &str) -> RequestBuilder {
        let request = if matches!(self, Self::AnthropicKey | Self::AnthropicBearer) {
            request.header("anthropic-version", "2023-06-01")
        } else {
            request
        };
        if key.is_empty() {
            return request;
        }
        match self {
            Self::AnthropicKey => request.header("x-api-key", key),
            Self::GeminiKey => request.header("x-goog-api-key", key),
            Self::Bearer | Self::AnthropicBearer => request.bearer_auth(key),
        }
    }
}

pub(super) fn safe_text(text: &str, key: &str) -> String {
    let encoded: String = url::form_urlencoded::byte_serialize(key.as_bytes()).collect();
    let secrets = [key.to_owned(), encoded];
    crate::redact_known_secrets_strict(text, &secrets)
}

pub(super) fn safe_url(url: &Url, key: &str) -> String {
    safe_text(&crate::redact_url_for_log(url.as_str()), key)
}

pub(super) async fn error_excerpt(
    mut response: Response,
    key: &str,
    chars: usize,
) -> (String, bool) {
    // Redact before truncating so an echoed key crossing the preview boundary is removed.
    const PREVIEW_BYTES: usize = 32 * 1024;
    let mut data = Vec::new();
    while let Ok(Some(chunk)) = response.chunk().await {
        let available = PREVIEW_BYTES - data.len();
        data.extend_from_slice(&chunk[..chunk.len().min(available)]);
        if data.len() == PREVIEW_BYTES {
            break;
        }
    }
    let body = String::from_utf8_lossy(&data);
    let balance_error = crate::proxy::error_mapper::insufficient_balance(&body);
    (excerpt(&body, key, chars), balance_error)
}

pub(super) fn excerpt(text: &str, key: &str, limit: usize) -> String {
    let safe = safe_text(text.trim(), key);
    let mut chars = safe.chars();
    let mut preview: String = chars.by_ref().take(limit).collect();
    if chars.next().is_some() {
        preview.push('…');
    }
    preview
}
