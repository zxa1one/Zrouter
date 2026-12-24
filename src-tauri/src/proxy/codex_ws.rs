//! Codex 原生 Responses 单线路。客户端管理续接，路由不合成 previous_response_id、不重放。
//! 消息级转换与 HTTP 共用历史摘要及无损图片处理，不修改上游自己的密文。
use super::{
    browser_guard::ConnectionAddrs,
    error::ProxyError,
    handler_context::RequestContext,
    http_client,
    opaque_state_rectifier,
    providers::{self, CodexAdapter, ProviderAdapter},
    server::ProxyState,
    traffic_optimizer::{
        capabilities::CapabilityScope,
        config::EffectiveTrafficPolicy,
        size_guard::{
            self, CachedOversizeRejection, OversizeRejectionKey,
        },
        TrafficOptimizer,
    },
    types::RectifierConfig,
    upstream_guard,
};
use crate::app_config::AppType;
use axum::{extract::Request, response::Response};
use base64::{engine::general_purpose::STANDARD, Engine};
use http::{header, HeaderMap, HeaderValue, StatusCode};
use hyper_util::rt::TokioIo;
use std::time::Duration;
use tokio::time::timeout;

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    LazyLock, RwLock,
};
static TRIAL: RwLock<Option<String>> = RwLock::new(None);
static ACTIVE: AtomicUsize = AtomicUsize::new(0);
static ROUTE_CHANGE: LazyLock<tokio::sync::Notify> = LazyLock::new(tokio::sync::Notify::new);

pub(crate) fn selected() -> Option<String> {
    TRIAL.read().ok()?.clone()
}

pub(crate) fn notify_route_changed() {
    ROUTE_CHANGE.notify_waiters();
}

pub(crate) fn select(value: Option<String>) {
    *TRIAL.write().unwrap_or_else(|e| e.into_inner()) = value;
    notify_route_changed();
}

struct Active;
impl Drop for Active {
    fn drop(&mut self) {
        ACTIVE.fetch_sub(1, Ordering::Relaxed);
    }
}
pub(crate) fn connected() -> bool {
    ACTIVE.load(Ordering::Relaxed) > 0
}

pub(crate) fn endpoint_for(provider: &crate::Provider) -> Option<url::Url> {
    if provider.category.as_deref() != Some("custom")
        || provider.is_codex_oauth()
        || provider.is_github_copilot()
        || provider.is_xai_oauth()
        || providers::is_codex_official_provider(provider)
        || providers::codex_provider_uses_chat_completions(provider)
        || providers::codex_provider_uses_anthropic(provider)
        || !provider.meta.as_ref().is_some_and(|m| {
            m.api_format.as_deref() == Some("openai_responses")
                && m.zrouter_models.is_empty()
                && m.is_full_url != Some(true)
        })
    {
        return None;
    }
    let adapter = CodexAdapter::new();
    let base = adapter.extract_base_url(provider).ok()?;
    let endpoint = adapter.build_url(&base, "/responses");
    let url = url::Url::parse(&endpoint).ok()?;
    let local_test = cfg!(test) && url.scheme() == "http" && url.host_str() == Some("127.0.0.1");
    if (!local_test && url.scheme() != "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || url.path() != "/v1/responses"
    {
        return None;
    }
    Some(url)
}

pub(crate) async fn permitted(db: &crate::Database) -> bool {
    let app = AppType::Codex;
    crate::route_desktop::traffic::read_config(db).is_ok_and(|c| {
        c.mode == super::traffic_optimizer::config::TrafficMode::Smart
            && !c.effective().files_api_upload
    }) && crate::route_desktop::budget::unlimited(db)
        && db.get_privacy_filter_config().is_ok_and(|v| !v.enabled)
        && crate::route_desktop::routing::read_split(db, &app).is_ok_and(|v| !v.enabled)
        && !crate::mode::stack::stack_mode_now(&app)
        && db
            .get_proxy_config_for_app(&app)
            .await
            .is_ok_and(|v| !v.auto_failover_enabled)
}

pub(crate) const DISABLED: &str = "zrouter.codex_ws.disabled";

// 只对内置 Codex 的当前接管线路自动启用，手动关闭跨启动保留。
pub(crate) async fn select_for_attach(db: &crate::Database, app: &AppType, id: &str) {
    if *app != AppType::Codex {
        return;
    }
    let eligible = db
        .get_setting(DISABLED)
        .is_ok_and(|v| v.as_deref().is_none_or(|s| s == "0"))
        && permitted(db).await
        && db
            .get_provider_by_id(id, app)
            .ok()
            .flatten()
            .is_some_and(|p| endpoint_for(&p).is_some());
    select(eligible.then(|| id.to_owned()));
}

fn has_token(headers: &HeaderMap, name: header::HeaderName, token: &str) -> bool {
    headers.get_all(name).iter().any(|v| {
        v.to_str()
            .is_ok_and(|s| s.split(',').any(|v| v.trim().eq_ignore_ascii_case(token)))
    })
}

fn handshake_key(headers: &HeaderMap) -> Option<&str> {
    if !has_token(headers, header::CONNECTION, "upgrade")
        || !has_token(headers, header::UPGRADE, "websocket")
        || headers.get(header::SEC_WEBSOCKET_VERSION)? != "13"
        || headers.contains_key(header::ORIGIN)
        || headers.contains_key(header::SEC_WEBSOCKET_PROTOCOL)
        || headers.get_all(header::SEC_WEBSOCKET_KEY).iter().count() != 1
    {
        return None;
    }
    let key = headers.get(header::SEC_WEBSOCKET_KEY)?.to_str().ok()?;
    (key.len() == 24 && STANDARD.decode(key).ok()?.len() == 16).then_some(key)
}

fn valid_upgrade(headers: &HeaderMap, key: &str) -> bool {
    let challenge = format!("{key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    let accept = STANDARD.encode(ring::digest::digest(
        &ring::digest::SHA1_FOR_LEGACY_USE_ONLY,
        challenge.as_bytes(),
    ));
    headers
        .get(header::SEC_WEBSOCKET_ACCEPT)
        .is_some_and(|v| v == accept.as_str())
        && headers.get_all(header::SEC_WEBSOCKET_ACCEPT).iter().count() == 1
        && has_token(headers, header::CONNECTION, "upgrade")
        && has_token(headers, header::UPGRADE, "websocket")
        && !headers.contains_key(header::SEC_WEBSOCKET_EXTENSIONS)
        && !headers.contains_key(header::SEC_WEBSOCKET_PROTOCOL)
}

fn upstream_headers(incoming: &HeaderMap, key: &str, mut bearer: HeaderValue) -> Option<HeaderMap> {
    let mut headers = HeaderMap::new();
    bearer.set_sensitive(true);
    headers.insert(header::AUTHORIZATION, bearer);
    headers.insert(header::CONNECTION, HeaderValue::from_static("Upgrade"));
    headers.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
    headers.insert(
        header::SEC_WEBSOCKET_VERSION,
        HeaderValue::from_static("13"),
    );
    headers.insert(header::SEC_WEBSOCKET_KEY, HeaderValue::from_str(key).ok()?);
    for name in [
        "openai-beta",
        "user-agent",
        "originator",
        "session_id",
        "conversation_id",
        "x-codex-turn-state",
        "x-codex-turn-metadata",
        "x-codex-beta-features",
    ] {
        if let Some(v) = incoming.get(name) {
            headers.insert(name, v.clone());
        }
    }
    Some(headers)
}

pub(super) async fn try_upgrade(state: &ProxyState, request: &mut Request) -> Option<Response> {
    let pin = selected()?;
    timeout(Duration::from_secs(6), connect(state, request, &pin))
        .await
        .ok()?
}

async fn connect(state: &ProxyState, request: &mut Request, pin: &str) -> Option<Response> {
    let peer = request.extensions().get::<ConnectionAddrs>()?;
    if !peer.remote.ip().is_loopback()
        || !peer.local?.ip().is_loopback()
        || request.uri().query().is_some()
        || request
            .extensions()
            .get::<hyper::upgrade::OnUpgrade>()
            .is_none()
    {
        return None;
    }
    let key = handshake_key(request.headers())?;
    let app = AppType::Codex;
    if !permitted(&state.db).await {
        return None;
    }
    let ctx = RequestContext::new(
        state,
        &serde_json::json!({}),
        request.headers(),
        app.clone(),
        "Codex",
        "codex",
        None,
    )
    .await
    .ok()?;
    let provider = &ctx.provider;
    if provider.id != pin
        || ctx.current_provider_id != pin
        || ctx.is_stack
        || ctx.get_providers().len() != 1
        || ctx.app_config.auto_failover_enabled
        || ctx.privacy_filter_config.enabled
    {
        return None;
    }
    let adapter = CodexAdapter::new();
    let url = endpoint_for(provider)?;
    let endpoint = url.to_string();
    let config = state.config.read().await.clone();
    upstream_guard::reject_self_forwarding(&endpoint, &config.listen_address, config.listen_port)
        .await
        .ok()?;
    let auth = adapter.extract_auth(provider)?;
    let auth_material = if !auth.api_key.is_empty() {
        auth.api_key.clone()
    } else {
        auth.access_token.clone().unwrap_or_default()
    };
    let base_url = adapter.extract_base_url(provider).unwrap_or_default();
    let auth_endpoint_scope = CapabilityScope::build(
        &provider.id,
        &base_url,
        &auth_material,
        "openai_responses",
        "",
    )
    .auth_endpoint_scope();
    let header_session_id = request
        .headers()
        .get("session_id")
        .or_else(|| request.headers().get("conversation_id"))
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    let bearer = adapter
        .get_auth_headers(&auth)
        .ok()?
        .into_iter()
        .find_map(|(k, v)| (k == header::AUTHORIZATION).then_some(v))?;
    // 禁止跨地址跳转，TLS 只协商 HTTP/1.1，避免 ALPN 选中 h2 后升级失败。
    let client = http_client::build_for_url(
        reqwest::Client::builder()
            .http1_only()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never()),
        &endpoint,
    )
    .ok()?;
    let upstream = client
        .get(url)
        .version(http::Version::HTTP_11)
        .headers(upstream_headers(request.headers(), key, bearer)?)
        .send()
        .await
        .ok()?;
    if upstream.status() != StatusCode::SWITCHING_PROTOCOLS
        || !valid_upgrade(upstream.headers(), key)
    {
        return None;
    }
    let mut response = Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(header::CONNECTION, "Upgrade")
        .header(header::UPGRADE, "websocket")
        .header(
            header::SEC_WEBSOCKET_ACCEPT,
            upstream.headers().get(header::SEC_WEBSOCKET_ACCEPT)?,
        );
    for h in ["x-codex-turn-state", "x-models-etag", "x-request-id"] {
        if let Some(v) = upstream.headers().get(h) {
            response = response.header(h, v);
        }
    }
    let response = response.body(axum::body::Body::empty()).ok()?;
    let remote = upstream.upgrade().await.ok()?;
    let revision = ctx.route_revision;
    if state.db.route_revision(&app) != revision
        || state.db.get_privacy_filter_config().ok()?.enabled
    {
        return None;
    }
    if selected().as_deref() != Some(pin) || !permitted(&state.db).await {
        return None;
    }
    let pin = pin.to_owned();
    let relay_meta = WsRelayMeta {
        provider_id: provider.id.clone(),
        provider_name: provider.name.clone(),
        auth_endpoint_scope,
        session_id: header_session_id.unwrap_or_else(|| format!("ws-conn-{}", uuid::Uuid::new_v4())),
        optimizer: state.traffic_optimizer.clone(),
        rectifier_config: ctx.rectifier_config.clone(),
    };
    let local = hyper::upgrade::on(request);
    let state = state.clone();
    tokio::spawn(async move {
        let Ok(Ok(local)) = timeout(Duration::from_secs(5), local).await else {
            return;
        };
        ACTIVE.fetch_add(1, Ordering::Relaxed);
        let _active = Active;
        let transfer = relay(
            TokioIo::new(local),
            remote,
            &state,
            &pin,
            revision,
            relay_meta,
        );
        tokio::pin!(transfer);
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        loop {
            let route_notified = ROUTE_CHANGE.notified();
            tokio::select! {
                _ = &mut transfer => break,
                _ = route_notified => {
                    if !state.status.read().await.running || state.db.route_revision(&app) != revision
                        || selected().as_deref() != Some(pin.as_str()) || !permitted(&state.db).await
                    {break;}
                }
                _ = tick.tick() => {
                    if !state.status.read().await.running || state.db.route_revision(&app) != revision
                        || selected().as_deref() != Some(pin.as_str()) || !permitted(&state.db).await
                    {break;}
                }
            }
        }
    });
    Some(response)
}

#[derive(Clone)]
struct WsRelayMeta {
    provider_id: String,
    provider_name: String,
    auth_endpoint_scope: String,
    session_id: String,
    optimizer: std::sync::Arc<TrafficOptimizer>,
    rectifier_config: RectifierConfig,
}

impl WsRelayMeta {
    fn session_hash(&self) -> String {
        size_guard::short_sha256_hex(self.session_id.as_bytes(), 16)
    }
}

#[derive(Clone)]
struct WsSentFrameMeta {
    raw_bytes: u64,
    plain_bytes: u64,
    request_fingerprint: String,
    policy: EffectiveTrafficPolicy,
    prev_response_id: Option<String>,
}

/// 当 WS `response.create` 携带跨供应商密文状态（如官方直连产生的 `compaction` / `reasoning`）
/// 时保留一份待整流快照：若上游在首个输出事件前以密文验签失败拒收，则在同条 WS 连接上
/// 自动执行 `opaque_state_rectifier` 并无感重发一次。
struct WsOpaqueRetry {
    body: Value,
    binary: bool,
    trigger: bool,
    rectified_once: bool,
    buffered_lifecycle: Vec<Message>,
}

enum WsPrepareOutcome {
    Forward {
        msg: Message,
        trigger: bool,
        sent_meta: Option<WsSentFrameMeta>,
        opaque_retry: Option<WsOpaqueRetry>,
    },
    LocalError(Message),
}

enum WsReplyAction {
    ToClient(Vec<Message>),
    ResendUpstream(Message),
}

use super::providers::codex_compaction as compact;
use futures::{SinkExt, StreamExt};
use serde_json::Value;
use tokio_tungstenite::{
    tungstenite::{
        protocol::{frame::coding::CloseCode, Role, WebSocketConfig},
        Message,
    },
    WebSocketStream,
};

fn encode_message(value: &Value, binary: bool) -> Option<Message> {
    let text = serde_json::to_string(value).ok()?;
    Some(if binary {
        Message::binary(text.into_bytes())
    } else {
        Message::text(text)
    })
}

/// 兼容旧测试签名：不附带供应商元数据时的纯消息准备入口。
#[cfg(test)]
fn prepare_message(msg: Message, scope: &str) -> Option<(Message, bool)> {
    match prepare_message_with_meta(msg, scope, None)? {
        WsPrepareOutcome::Forward { msg, trigger, .. } => Some((msg, trigger)),
        WsPrepareOutcome::LocalError(msg) => Some((msg, false)),
    }
}

/// 解析待发送的 WS 消息：
/// - 保持工具结果、真正的上游密文和同线路续接引用不变；
/// - 拦截跨线路 `previous_response_id`，避免把旧供应商响应 ID 发往新供应商；
/// - 与 HTTP 共用历史摘要转换、无损图片优化、已学习请求体限制、跨请求 413 防重复缓存与授权分级保护。
fn prepare_message_with_meta(
    msg: Message,
    scope: &str,
    meta: Option<&WsRelayMeta>,
) -> Option<WsPrepareOutcome> {
    let binary = msg.is_binary();
    let raw = msg.to_text().ok()?;
    if !raw.contains("response.create") {
        return Some(WsPrepareOutcome::Forward {
            msg,
            trigger: false,
            sent_meta: None,
            opaque_retry: None,
        });
    }
    let opt_arc = meta
        .map(|m| m.optimizer.clone())
        .unwrap_or_else(TrafficOptimizer::global);
    let opt = opt_arc.as_ref();
    let learned_limit = meta.and_then(|m| opt.payload_limits.get(&m.auth_endpoint_scope));
    let has_prev_id = raw.contains("previous_response_id");
    let has_image = raw.contains("data:image/");
    let may_carry_opaque = meta.is_some_and(|m| m.rectifier_config.enabled)
        && (raw.contains("reasoning") || raw.contains("encrypted_content"));
    let needs_json = raw.contains("compaction")
        || has_image
        || raw.contains("\\u")
        || may_carry_opaque
        || (meta.is_some() && (has_prev_id || learned_limit.is_some() || raw.len() >= 65_536));
    if !needs_json {
        return Some(WsPrepareOutcome::Forward {
            msg,
            trigger: false,
            sent_meta: None,
            opaque_retry: None,
        });
    }
    let mut body: Value = serde_json::from_str(raw).ok()?;
    if body.get("type").and_then(Value::as_str) != Some("response.create") {
        return Some(WsPrepareOutcome::Forward {
            msg,
            trigger: false,
            sent_meta: None,
            opaque_retry: None,
        });
    }

    // 1. 跨线路 previous_response_id 隔离：绝不把旧供应商响应 ID 或已拒绝的无效 ID 转发给新供应商
    let sent_prev_response_id = body
        .get("previous_response_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    if let Some(m) = meta {
        if let Some(prev_id) = sent_prev_response_id.as_deref() {
            if opt
                .response_provenance
                .is_foreign(prev_id, &m.auth_endpoint_scope)
            {
                let err_ev = size_guard::build_ws_foreign_prev_response_error_event(prev_id);
                return Some(WsPrepareOutcome::LocalError(encode_message(
                    &err_ev, binary,
                )?));
            }
        }
    }

    let trigger = compact::is_compaction_request(&body);
    let mut changed = compact::prepare_native_third_party_request(&mut body);
    let policy = opt.config_snapshot().effective();
    let raw_bytes = raw.len() as u64;
    let track_oversize =
        meta.is_some() && (has_image || learned_limit.is_some() || raw_bytes >= 65_536);
    let request_fingerprint = if track_oversize {
        size_guard::request_content_fingerprint(&body)
    } else {
        String::new()
    };

    // 2. 跨请求 413 拒绝缓存检查（同一大包再次提交时本地立即拦截，0 B 上传）
    if let (Some(m), true) = (meta, policy.oversize_guard_enabled && !request_fingerprint.is_empty())
    {
        if let Some(limit) = learned_limit.as_ref() {
            let rej_key = OversizeRejectionKey {
                auth_endpoint_scope: m.auth_endpoint_scope.clone(),
                session_hash: m.session_hash(),
                request_fingerprint: request_fingerprint.clone(),
                policy_oversize_key: policy.oversize_policy_key(),
                limit_bytes: limit.limit_bytes,
            };
            if let Some(cached) = opt.oversize_rejections.check(&rej_key) {
                let err_msg = size_guard::build_local_413_error_message(
                    &m.provider_name,
                    limit,
                    cached.raw_request_bytes,
                    cached.post_opt_bytes,
                    cached.wire_bytes,
                    &policy,
                    true,
                );
                let err_ev = size_guard::build_ws_413_error_event(&err_msg);
                return Some(WsPrepareOutcome::LocalError(encode_message(
                    &err_ev, binary,
                )?));
            }
        }
    }

    // 3. 无损图片优化（保持 V3.0.3 行为；若已知超限也允许触发无损优化）
    let over_learned_target = learned_limit
        .as_ref()
        .is_some_and(|l| l.exceeds_target(raw_bytes, raw_bytes));
    let lossless_eligible = has_image
        && ((body.get("store") == Some(&Value::Bool(false))
            && body.get("previous_response_id").is_none())
            || over_learned_target);
    if lossless_eligible
        && policy.image_optimization
        && !policy.files_api_upload
        && (policy.mode == super::traffic_optimizer::config::TrafficMode::Smart
            || over_learned_target)
    {
        let report = opt
            .images
            .inspect_and_optimize_body_scoped(&mut body, scope, true, true, &policy);
        changed |= report.optimized_image_bytes < report.raw_image_bytes;
    }

    // 4. 已学习限制下的授权分级保护与发前硬超限拦截
    let mut plain_bytes = if changed {
        super::traffic_optimizer::json_byte_len(&body)
    } else {
        raw_bytes
    };
    if let (Some(m), Some(limit)) = (meta, learned_limit.as_ref()) {
        if policy.oversize_guard_enabled {
            // WS 不经过 HTTP Content-Encoding 压缩，明文即线上体积，使用 exceeds_target 统一判断
            if limit.exceeds_target(plain_bytes, plain_bytes) {
                let res = size_guard::apply_oversize_protection(
                    &mut body,
                    &opt.images,
                    scope,
                    true,
                    limit,
                    &policy,
                );
                if res.tiered_compressed_images > 0 || res.summary_replaced_images > 0 {
                    changed = true;
                    plain_bytes = res.after_bytes;
                }
            }
            if limit.exceeds_hard_limit(plain_bytes, plain_bytes) {
                let err_msg = size_guard::build_local_413_error_message(
                    &m.provider_name,
                    limit,
                    raw_bytes,
                    plain_bytes,
                    plain_bytes,
                    &policy,
                    false,
                );
                if !request_fingerprint.is_empty() {
                    opt.oversize_rejections.record(
                        OversizeRejectionKey {
                            auth_endpoint_scope: m.auth_endpoint_scope.clone(),
                            session_hash: m.session_hash(),
                            request_fingerprint: request_fingerprint.clone(),
                            policy_oversize_key: policy.oversize_policy_key(),
                            limit_bytes: limit.limit_bytes,
                        },
                        CachedOversizeRejection {
                            limit_bytes: limit.limit_bytes,
                            enforcement_stage: limit.enforcement_stage,
                            raw_request_bytes: raw_bytes,
                            post_opt_bytes: plain_bytes,
                            wire_bytes: plain_bytes,
                            user_message: err_msg.clone(),
                            hit_count: 1,
                            created_at: std::time::Instant::now(),
                        },
                    );
                }
                let err_ev = size_guard::build_ws_413_error_event(&err_msg);
                return Some(WsPrepareOutcome::LocalError(encode_message(
                    &err_ev, binary,
                )?));
            }
        }
    }

    let sent_meta = if track_oversize || sent_prev_response_id.is_some() {
        Some(WsSentFrameMeta {
            raw_bytes,
            plain_bytes,
            request_fingerprint,
            policy,
            prev_response_id: sent_prev_response_id,
        })
    } else {
        None
    };

    let opaque_retry = meta
        .is_some_and(|m| m.rectifier_config.enabled)
        .then(|| {
            opaque_state_rectifier::carries_opaque_state(&body).then(|| WsOpaqueRetry {
                body: body.clone(),
                binary,
                trigger,
                rectified_once: false,
                buffered_lifecycle: Vec::new(),
            })
        })
        .flatten();

    Some(WsPrepareOutcome::Forward {
        msg: if changed {
            encode_message(&body, binary)?
        } else {
            msg
        },
        trigger,
        sent_meta,
        opaque_retry,
    })
}

fn ws_unreadable_agent_task_event() -> Value {
    let ProxyError::UpstreamError { body: Some(body), .. } =
        opaque_state_rectifier::unreadable_agent_task_error()
    else {
        return serde_json::json!({
            "type": "error",
            "status": 400,
            "error": {
                "type": "invalid_request_error",
                "code": "unreadable_encrypted_agent_task",
                "message": "The sub-agent task was encrypted by another provider."
            }
        });
    };
    let error = serde_json::from_str::<Value>(&body)
        .ok()
        .and_then(|v| v.get("error").cloned())
        .unwrap_or_else(|| serde_json::json!({ "message": body }));
    serde_json::json!({
        "type": "error",
        "status": 400,
        "error": error,
    })
}

fn ws_opaque_rejection(
    event: &Value,
    request: &Value,
    config: &RectifierConfig,
) -> Option<opaque_state_rectifier::OpaqueStateRejection> {
    if !config.enabled {
        return None;
    }
    let response = event.get("response").unwrap_or(event);
    let error_obj = response.get("error").unwrap_or(response);
    if let Some(proxy_err) = opaque_state_rectifier::in_stream_rejection(error_obj, request) {
        return opaque_state_rectifier::detect_opaque_state_rejection(
            &proxy_err,
            config,
            Some(request),
            true,
        );
    }
    // 非官方网关对无法识别的官方压缩条目可能只回通用 400/422 错误，复用 rectifier 的压缩回退判定。
    let status = event
        .get("status")
        .and_then(Value::as_u64)
        .and_then(|s| u16::try_from(s).ok())
        .or_else(|| {
            (error_obj.get("type").and_then(Value::as_str) == Some("invalid_request_error"))
                .then_some(400)
        })
        .unwrap_or(500);
    let proxy_err = ProxyError::UpstreamError {
        status,
        body: Some(serde_json::json!({ "error": error_obj }).to_string()),
    };
    opaque_state_rectifier::detect_opaque_state_rejection(&proxy_err, config, Some(request), true)
}

fn record_lifecycle_provenance(
    msgs: &[Message],
    meta: Option<&WsRelayMeta>,
    db: Option<&crate::Database>,
) {
    let Some(m) = meta else {
        return;
    };
    for msg in msgs {
        let Ok(raw) = msg.to_text() else {
            continue;
        };
        if !raw.contains("response.created") {
            continue;
        }
        if let Ok(ev) = serde_json::from_str::<Value>(raw) {
            if ev.get("type").and_then(Value::as_str) == Some("response.created") {
                if let Some(resp_id) = ev
                    .get("response")
                    .and_then(|r| r.get("id"))
                    .and_then(Value::as_str)
                {
                    m.optimizer
                        .response_provenance
                        .record_persisted(db, resp_id, &m.auth_endpoint_scope);
                }
            }
        }
    }
}

#[cfg(test)]
fn reply_messages(
    msg: Message,
    bridge: &mut Option<compact::NativeCompactionState>,
) -> Option<Vec<Message>> {
    match reply_messages_with_meta(msg, bridge, None, None, &mut None, &mut None)? {
        WsReplyAction::ToClient(msgs) => Some(msgs),
        WsReplyAction::ResendUpstream(_) => None,
    }
}

fn reply_messages_with_meta(
    msg: Message,
    bridge: &mut Option<compact::NativeCompactionState>,
    meta: Option<&WsRelayMeta>,
    db: Option<&crate::Database>,
    last_sent: &mut Option<WsSentFrameMeta>,
    opaque_retry: &mut Option<WsOpaqueRetry>,
) -> Option<WsReplyAction> {
    let raw_text = match msg.to_text() {
        Ok(t) => t,
        Err(_) => return Some(WsReplyAction::ToClient(vec![msg])),
    };
    let need_parse = bridge.is_some()
        || opaque_retry.is_some()
        || (meta.is_some()
            && (raw_text.contains("response.created")
                || raw_text.contains("response.completed")
                || raw_text.contains("response.failed")
                || raw_text.contains("\"error\"")
                || size_guard::is_payload_too_large_error_text(raw_text)));
    if !need_parse {
        return Some(WsReplyAction::ToClient(vec![msg]));
    }
    let Ok(event) = serde_json::from_slice::<Value>(raw_text.as_bytes()) else {
        return Some(WsReplyAction::ToClient(vec![msg]));
    };
    let ev_type = event.get("type").and_then(Value::as_str).unwrap_or("");

    // 首包输出前若存在待整流上下文，先拦截生命周期帧与密文拒绝事件。
    let mut prefix_msgs: Vec<Message> = Vec::new();
    if let Some(retry) = opaque_retry.as_mut() {
        match ev_type {
            "response.created" | "response.in_progress" | "response.queued" => {
                retry.buffered_lifecycle.push(msg);
                return Some(WsReplyAction::ToClient(Vec::new()));
            }
            "error" | "response.failed"
                if !size_guard::is_payload_too_large_error_text(raw_text) =>
            {
                let config = meta
                    .map(|m| m.rectifier_config.clone())
                    .unwrap_or_default();
                if let Some(rejection) = ws_opaque_rejection(&event, &retry.body, &config) {
                    if !retry.rectified_once {
                        let rectified =
                            opaque_state_rectifier::rectify_opaque_state(&mut retry.body, rejection);
                        if rectified.applied {
                            retry.buffered_lifecycle.clear();
                            retry.rectified_once = true;
                            *bridge = retry
                                .trigger
                                .then(compact::NativeCompactionState::default);
                            let resent = encode_message(&retry.body, retry.binary)?;
                            return Some(WsReplyAction::ResendUpstream(resent));
                        }
                    }
                    if opaque_state_rectifier::carries_encrypted_agent_task(&retry.body) {
                        let binary = retry.binary;
                        *opaque_retry = None;
                        *bridge = None;
                        let err_ev = ws_unreadable_agent_task_event();
                        return Some(WsReplyAction::ToClient(vec![encode_message(
                            &err_ev, binary,
                        )?]));
                    }
                }
                if let Some(done) = opaque_retry.take() {
                    prefix_msgs = done.buffered_lifecycle;
                }
            }
            _ => {
                if let Some(done) = opaque_retry.take() {
                    record_lifecycle_provenance(&done.buffered_lifecycle, meta, db);
                    prefix_msgs = done.buffered_lifecycle;
                }
            }
        }
    }

    // 记录响应归属、学习上游 WS 超限 413、并在成功时放宽过期限制
    if let Some(m) = meta {
        let opt = m.optimizer.as_ref();
        if matches!(ev_type, "response.created" | "response.completed") {
            if let Some(resp_id) = event
                .get("response")
                .and_then(|r| r.get("id"))
                .and_then(Value::as_str)
            {
                opt.response_provenance
                    .record_persisted(db, resp_id, &m.auth_endpoint_scope);
            }
        }
        if ev_type == "response.completed" {
            if let Some(sent) = last_sent.take() {
                opt.payload_limits.observe_success_size(
                    db,
                    &m.auth_endpoint_scope,
                    sent.plain_bytes,
                    sent.plain_bytes,
                );
            }
        } else if matches!(ev_type, "error" | "response.failed")
            && size_guard::is_payload_too_large_error_text(raw_text)
        {
            if let Some(sent) = last_sent.take() {
                let learned = opt.payload_limits.record_413(
                    db,
                    &m.auth_endpoint_scope,
                    raw_text,
                    sent.plain_bytes,
                    sent.plain_bytes,
                    None,
                );
                let err_msg = size_guard::build_local_413_error_message(
                    &m.provider_name,
                    &learned,
                    sent.raw_bytes,
                    sent.plain_bytes,
                    sent.plain_bytes,
                    &sent.policy,
                    false,
                );
                if !sent.request_fingerprint.is_empty() {
                    opt.oversize_rejections.record(
                        OversizeRejectionKey {
                            auth_endpoint_scope: m.auth_endpoint_scope.clone(),
                            session_hash: m.session_hash(),
                            request_fingerprint: sent.request_fingerprint,
                            policy_oversize_key: sent.policy.oversize_policy_key(),
                            limit_bytes: learned.limit_bytes,
                        },
                        CachedOversizeRejection {
                            limit_bytes: learned.limit_bytes,
                            enforcement_stage: learned.enforcement_stage,
                            raw_request_bytes: sent.raw_bytes,
                            post_opt_bytes: sent.plain_bytes,
                            wire_bytes: sent.plain_bytes,
                            user_message: err_msg.clone(),
                            hit_count: 1,
                            created_at: std::time::Instant::now(),
                        },
                    );
                }
                *bridge = None;
                let out_ev = size_guard::build_ws_413_error_event(&err_msg);
                return Some(WsReplyAction::ToClient(vec![encode_message(
                    &out_ev,
                    msg.is_binary(),
                )?]));
            }
        } else if matches!(ev_type, "response.failed" | "response.incomplete" | "response.cancelled" | "error") {
            if let Some(sent) = last_sent.take() {
                if let Some(prev_id) = sent.prev_response_id.as_deref() {
                    if size_guard::is_previous_response_not_found_error(400, raw_text) {
                        opt.response_provenance
                            .mark_rejected_for_scope(prev_id, &m.auth_endpoint_scope);
                    }
                }
            }
        }
    }

    let Some(state) = bridge.as_mut() else {
        prefix_msgs.push(msg);
        return Some(WsReplyAction::ToClient(prefix_msgs));
    };
    let terminal = matches!(
        ev_type,
        "response.completed"
            | "response.failed"
            | "response.incomplete"
            | "response.cancelled"
            | "error"
    );
    let converted = state.convert_event(event);
    if terminal {
        *bridge = None;
    }
    match converted {
        None => {
            prefix_msgs.push(msg);
            Some(WsReplyAction::ToClient(prefix_msgs))
        }
        Some(events) => {
            for v in &events {
                prefix_msgs.push(encode_message(v, msg.is_binary())?);
            }
            Some(WsReplyAction::ToClient(prefix_msgs))
        }
    }
}

async fn relay<L, R>(
    local: L,
    remote: R,
    state: &ProxyState,
    pin: &str,
    revision: u64,
    meta: WsRelayMeta,
) -> Option<()>
where
    L: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    R: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let limit = super::handlers::MAX_REQUEST_BODY_BYTES;
    let config = WebSocketConfig::default()
        .max_frame_size(Some(limit))
        .max_message_size(Some(limit))
        .read_buffer_size(16384)
        .write_buffer_size(16384);
    let mut client =
        WebSocketStream::from_raw_socket(local, Role::Server, Some(config.clone())).await;
    let mut upstream = WebSocketStream::from_raw_socket(remote, Role::Client, Some(config)).await;
    let scope = std::sync::Arc::new(format!("ws:{}:{}", meta.provider_id, uuid::Uuid::new_v4()));
    let meta = std::sync::Arc::new(meta);
    let mut bridge = None;
    let mut last_sent: Option<WsSentFrameMeta> = None;
    let mut opaque_retry: Option<WsOpaqueRetry> = None;
    loop {
        tokio::select! {
            frame=client.next()=>{
                let frame=frame?.ok()?;
                match frame {
                    Message::Ping(_)=>{client.flush().await.ok()?;}
                    Message::Close(_)=>{let _=client.flush().await;let _=upstream.close(None).await;return Some(());}
                    Message::Text(_)|Message::Binary(_)=>{
                        let key=scope.clone();
                        let meta_clone=meta.clone();
                        let prepared=if frame.len()>=65536 {
                            tokio::task::spawn_blocking(move||prepare_message_with_meta(frame,&key,Some(meta_clone.as_ref()))).await.ok()??
                        } else { prepare_message_with_meta(frame,&key,Some(meta_clone.as_ref()))? };
                        if selected().as_deref()!=Some(pin) || state.db.route_revision(&AppType::Codex)!=revision ||
                           !state.status.read().await.running || !permitted(&state.db).await {return None;}
                        match prepared {
                            WsPrepareOutcome::LocalError(err_msg) => {
                                // 本地拦截超限或跨线响应引用：不向远端发送任何字节，直接回送清晰错误事件
                                opaque_retry = None;
                                client.send(err_msg).await.ok()?;
                            }
                            WsPrepareOutcome::Forward { msg, trigger, sent_meta, opaque_retry: retry } => {
                                if trigger {bridge=Some(compact::NativeCompactionState::default());}
                                last_sent = sent_meta;
                                opaque_retry = retry;
                                upstream.send(msg).await.ok()?;
                            }
                        }
                    }
                    _=>{}
                }
            }
            frame=upstream.next()=>{
                let frame=frame?.ok()?;
                match frame {
                    Message::Ping(_)=>{upstream.flush().await.ok()?;}
                    Message::Close(reason)=>{
                        // 检测协议层 RFC 6455 1009 (Message Too Big) 或明确超限关闭原因，自动学习限制
                        if let Some(ref cf) = reason {
                            let reason_str = cf.reason.as_ref();
                            if cf.code == CloseCode::Size
                                || size_guard::is_payload_too_large_error_text(reason_str)
                            {
                                if let Some(sent) = last_sent.take() {
                                    let opt = meta.optimizer.as_ref();
                                    let learned = opt.payload_limits.record_413(
                                        Some(state.db.as_ref()),
                                        &meta.auth_endpoint_scope,
                                        reason_str,
                                        sent.plain_bytes,
                                        sent.plain_bytes,
                                        None,
                                    );
                                    let err_msg = size_guard::build_local_413_error_message(
                                        &meta.provider_name,
                                        &learned,
                                        sent.raw_bytes,
                                        sent.plain_bytes,
                                        sent.plain_bytes,
                                        &sent.policy,
                                        false,
                                    );
                                    if !sent.request_fingerprint.is_empty() {
                                        opt.oversize_rejections.record(
                                            OversizeRejectionKey {
                                                auth_endpoint_scope: meta.auth_endpoint_scope.clone(),
                                                session_hash: meta.session_hash(),
                                                request_fingerprint: sent.request_fingerprint,
                                                policy_oversize_key: sent.policy.oversize_policy_key(),
                                                limit_bytes: learned.limit_bytes,
                                            },
                                            CachedOversizeRejection {
                                                limit_bytes: learned.limit_bytes,
                                                enforcement_stage: learned.enforcement_stage,
                                                raw_request_bytes: sent.raw_bytes,
                                                post_opt_bytes: sent.plain_bytes,
                                                wire_bytes: sent.plain_bytes,
                                                user_message: err_msg.clone(),
                                                hit_count: 1,
                                                created_at: std::time::Instant::now(),
                                            },
                                        );
                                    }
                                    if let Some(ev) = encode_message(
                                        &size_guard::build_ws_413_error_event(&err_msg),
                                        false,
                                    ) {
                                        let _ = client.send(ev).await;
                                    }
                                }
                            }
                        }
                        let _=upstream.flush().await;
                        let _=client.close(reason).await;
                        return Some(());
                    }
                    Message::Text(_)|Message::Binary(_)=>{
                        match reply_messages_with_meta(
                            frame,
                            &mut bridge,
                            Some(meta.as_ref()),
                            Some(state.db.as_ref()),
                            &mut last_sent,
                            &mut opaque_retry,
                        )? {
                            WsReplyAction::ToClient(msgs) => {
                                for msg in msgs {
                                    client.send(msg).await.ok()?;
                                }
                            }
                            WsReplyAction::ResendUpstream(rectified_msg) => {
                                upstream.send(rectified_msg).await.ok()?;
                            }
                        }
                    }
                    _=>{}
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const KEY: &str = "dGhlIHNhbXBsZSBub25jZQ==";
    #[test]
    fn validates_both_handshakes_and_never_forwards_client_credentials() {
        let mut src = HeaderMap::new();
        for (k, v) in [
            ("connection", "keep-alive, Upgrade"),
            ("upgrade", "WebSocket"),
            ("sec-websocket-key", KEY),
            ("sec-websocket-version", "13"),
            ("authorization", "local"),
            ("cookie", "local"),
            ("session_id", "s"),
        ] {
            src.insert(k, HeaderValue::from_static(v));
        }
        assert_eq!(handshake_key(&src), Some(KEY));
        let mut out = upstream_headers(&src, KEY, HeaderValue::from_static("Bearer fake")).unwrap();
        assert_eq!(out[header::AUTHORIZATION], "Bearer fake");
        assert!(out[header::AUTHORIZATION].is_sensitive());
        assert!(!out.contains_key(header::COOKIE));
        assert_eq!(out["session_id"], "s");
        src.insert(
            header::ORIGIN,
            HeaderValue::from_static("https://example.test"),
        );
        assert!(handshake_key(&src).is_none());
        assert!(!valid_upgrade(&out, KEY));
        out.insert(
            header::SEC_WEBSOCKET_ACCEPT,
            HeaderValue::from_static("s3pPLMBiTxaQ9kYGzzhZRbK+xOo="),
        );
        assert!(valid_upgrade(&out, KEY));
        out.insert(
            header::SEC_WEBSOCKET_EXTENSIONS,
            HeaderValue::from_static("permessage-deflate"),
        );
        assert!(!valid_upgrade(&out, KEY));
    }
}

#[cfg(test)]
mod bridge_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn replays_local_summary_without_touching_other_input() {
        let foreign =
            json!({"type":"compaction","id":"cmp_remote","encrypted_content":"foreign-opaque"});
        let tool = json!({"type":"function_call_output","call_id":"call_a","output":"unchanged"});
        let original = json!({"type":"response.create","store":false,"previous_response_id":"resp_prev",
            "input":[compact::compaction_output_item("原有上下文"),foreign,tool]});
        for binary in [false, true] {
            let (msg, trigger) =
                prepare_message(encode_message(&original, binary).unwrap(), "test").unwrap();
            let out: Value = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            assert!(!trigger);
            assert_eq!(msg.is_binary(), binary);
            assert_eq!(out["input"][0]["type"], "message");
            assert!(out["input"][0]["content"][0]["text"]
                .as_str()
                .unwrap()
                .ends_with("原有上下文"));
            assert_eq!(out["input"][1], foreign);
            assert_eq!(out["input"][2], tool);
            assert_eq!(out["store"], false);
            assert_eq!(out["previous_response_id"], "resp_prev");
        }
        let foreign_only = json!({"type":"response.create","input":[foreign,tool]});
        let msg = Message::text(serde_json::to_string_pretty(&foreign_only).unwrap());
        assert_eq!(prepare_message(msg.clone(), "test").unwrap().0, msg);
    }

    #[test]
    fn ws_summary_trigger_finishes_once_and_clears_state() {
        let input = json!({"type":"response.create","input":[{"type":"compaction_trigger"}],"tools":[],"store":false});
        let (msg, trigger) = prepare_message(Message::text(input.to_string()), "test").unwrap();
        assert!(trigger);
        assert!(!msg.to_text().unwrap().contains("compaction_trigger"));
        let mut bridge = Some(compact::NativeCompactionState::default());
        let done = json!({"type":"response.output_item.done","output_index":0,"item":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"summary"}]}});
        let end =
            json!({"type":"response.completed","response":{"status":"completed","output":[]}});
        assert_eq!(
            reply_messages(Message::text(done.to_string()), &mut bridge)
                .unwrap()
                .len(),
            1
        );
        let result = reply_messages(Message::text(end.to_string()), &mut bridge).unwrap();
        assert_eq!(result.len(), 2);
        assert!(bridge.is_none());
        let first: Value = serde_json::from_str(result[0].to_text().unwrap()).unwrap();
        let last: Value = serde_json::from_str(result[1].to_text().unwrap()).unwrap();
        assert_eq!(first["item"], last["response"]["output"][0]);
        assert_eq!(
            compact::decode_compaction_summary(
                first["item"]["encrypted_content"].as_str().unwrap()
            )
            .as_deref(),
            Some("summary")
        );
        for kind in ["error", "response.incomplete", "response.failed"] {
            bridge = Some(compact::NativeCompactionState::default());
            let frame = Message::text(json!({"type":kind}).to_string());
            assert_eq!(
                reply_messages(frame.clone(), &mut bridge).unwrap(),
                vec![frame]
            );
            assert!(bridge.is_none());
        }
    }

    fn test_ws_meta(rectifier_enabled: bool) -> WsRelayMeta {
        WsRelayMeta {
            provider_id: "p-third-party".to_string(),
            provider_name: "ThirdParty".to_string(),
            auth_endpoint_scope: "scope-third-party".to_string(),
            session_id: "sess-1".to_string(),
            optimizer: std::sync::Arc::new(TrafficOptimizer::default()),
            rectifier_config: RectifierConfig {
                enabled: rectifier_enabled,
                ..RectifierConfig::default()
            },
        }
    }

    #[test]
    fn ws_rectifies_foreign_compaction_and_reasoning_on_rejection_and_retries() {
        let meta = test_ws_meta(true);
        let original = json!({
            "type": "response.create",
            "store": false,
            "input": [
                { "type": "compaction", "id": "cmp_official", "encrypted_content": "gAAAAABofficial-blob" },
                { "type": "reasoning", "id": "rs_official", "summary": [], "encrypted_content": "gAAAAABofficial-rs" },
                { "type": "message", "role": "user", "content": [{ "type": "input_text", "text": "继续上次的工作" }] }
            ]
        });
        let prepared = prepare_message_with_meta(
            Message::text(original.to_string()),
            "ws:test",
            Some(&meta),
        )
        .unwrap();
        let WsPrepareOutcome::Forward {
            mut opaque_retry,
            mut sent_meta,
            ..
        } = prepared
        else {
            panic!("expected Forward");
        };
        assert!(opaque_retry.is_some());
        let mut bridge = None;

        // 上游先回 response.created，再在输出前以密文验签失败拒收
        let created = Message::text(
            json!({ "type": "response.created", "response": { "id": "resp_bad_1" } }).to_string(),
        );
        match reply_messages_with_meta(
            created,
            &mut bridge,
            Some(&meta),
            None,
            &mut sent_meta,
            &mut opaque_retry,
        )
        .unwrap()
        {
            WsReplyAction::ToClient(msgs) => assert!(msgs.is_empty(), "created should be buffered"),
            WsReplyAction::ResendUpstream(_) => panic!("unexpected resend on created"),
        }

        let failed = Message::text(
            json!({
                "type": "response.failed",
                "response": {
                    "id": "resp_bad_1",
                    "status": "failed",
                    "error": {
                        "type": "invalid_request_error",
                        "code": "invalid_encrypted_content",
                        "message": "The encrypted content for item cmp_official could not be verified."
                    }
                }
            })
            .to_string(),
        );
        let resent = match reply_messages_with_meta(
            failed,
            &mut bridge,
            Some(&meta),
            None,
            &mut sent_meta,
            &mut opaque_retry,
        )
        .unwrap()
        {
            WsReplyAction::ResendUpstream(msg) => msg,
            WsReplyAction::ToClient(_) => panic!("expected transparent retry"),
        };
        let resent_body: Value = serde_json::from_str(resent.to_text().unwrap()).unwrap();
        let input = resent_body["input"].as_array().unwrap();
        assert_eq!(input.len(), 2, "foreign reasoning stripped, compaction replaced");
        assert_eq!(input[0]["type"], "message");
        assert_eq!(
            input[0]["content"][0]["text"],
            compact::OPAQUE_COMPACTION_NOTE
        );
        assert_eq!(input[1]["content"][0]["text"], "继续上次的工作");

        // 重试成功后，新的 response.created 与输出事件正常提交给客户端
        let created_ok = Message::text(
            json!({ "type": "response.created", "response": { "id": "resp_ok_2" } }).to_string(),
        );
        match reply_messages_with_meta(
            created_ok.clone(),
            &mut bridge,
            Some(&meta),
            None,
            &mut sent_meta,
            &mut opaque_retry,
        )
        .unwrap()
        {
            WsReplyAction::ToClient(msgs) => assert!(msgs.is_empty()),
            WsReplyAction::ResendUpstream(_) => panic!("unexpected resend"),
        }
        let delta = Message::text(
            json!({ "type": "response.output_text.delta", "delta": "好的" }).to_string(),
        );
        match reply_messages_with_meta(
            delta.clone(),
            &mut bridge,
            Some(&meta),
            None,
            &mut sent_meta,
            &mut opaque_retry,
        )
        .unwrap()
        {
            WsReplyAction::ToClient(msgs) => {
                assert_eq!(msgs, vec![created_ok, delta]);
            }
            WsReplyAction::ResendUpstream(_) => panic!("unexpected resend"),
        }
        assert!(opaque_retry.is_none());
        assert!(!meta
            .optimizer
            .response_provenance
            .is_foreign("resp_ok_2", &meta.auth_endpoint_scope));
    }

    #[test]
    fn ws_generic_400_with_unrecognized_compaction_only_replaces_compaction() {
        let meta = test_ws_meta(true);
        let original = json!({
            "type": "response.create",
            "store": false,
            "input": [
                { "type": "compaction", "id": "cmp_official", "encrypted_content": "gAAAAABofficial-blob" },
                { "type": "reasoning", "id": "rs_own", "summary": [], "encrypted_content": "gAAAAABown-rs" },
                { "type": "message", "role": "user", "content": [{ "type": "input_text", "text": "hi" }] }
            ]
        });
        let WsPrepareOutcome::Forward {
            mut opaque_retry,
            mut sent_meta,
            ..
        } = prepare_message_with_meta(Message::text(original.to_string()), "ws:test", Some(&meta))
            .unwrap()
        else {
            panic!("expected Forward");
        };
        let mut bridge = None;
        let err = Message::text(
            json!({
                "type": "error",
                "status": 400,
                "error": { "type": "invalid_request_error", "message": "unsupported item type compaction" }
            })
            .to_string(),
        );
        let WsReplyAction::ResendUpstream(resent) = reply_messages_with_meta(
            err,
            &mut bridge,
            Some(&meta),
            None,
            &mut sent_meta,
            &mut opaque_retry,
        )
        .unwrap() else {
            panic!("expected retry");
        };
        let body: Value = serde_json::from_str(resent.to_text().unwrap()).unwrap();
        let input = body["input"].as_array().unwrap();
        assert_eq!(input.len(), 3, "own reasoning must stay intact");
        assert_eq!(input[0]["type"], "message");
        assert_eq!(input[1]["type"], "reasoning");
        assert_eq!(input[1]["id"], "rs_own");
    }

    #[test]
    fn ws_rectifier_disabled_passes_rejection_through_without_retry() {
        let meta = test_ws_meta(false);
        let original = json!({
            "type": "response.create",
            "input": [
                { "type": "compaction", "id": "cmp_official", "encrypted_content": "gAAAAABofficial" }
            ]
        });
        let WsPrepareOutcome::Forward {
            mut opaque_retry,
            mut sent_meta,
            ..
        } = prepare_message_with_meta(Message::text(original.to_string()), "ws:test", Some(&meta))
            .unwrap()
        else {
            panic!("expected Forward");
        };
        assert!(opaque_retry.is_none());
        let mut bridge = None;
        let err = Message::text(
            json!({
                "type": "error",
                "status": 400,
                "error": { "code": "invalid_encrypted_content", "message": "The encrypted content could not be verified." }
            })
            .to_string(),
        );
        match reply_messages_with_meta(
            err.clone(),
            &mut bridge,
            Some(&meta),
            None,
            &mut sent_meta,
            &mut opaque_retry,
        )
        .unwrap()
        {
            WsReplyAction::ToClient(msgs) => assert_eq!(msgs, vec![err]),
            WsReplyAction::ResendUpstream(_) => panic!("must not retry when rectifier disabled"),
        }
    }
}
