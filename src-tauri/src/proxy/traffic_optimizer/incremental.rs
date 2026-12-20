use super::{
    capabilities::{sanitize_reason, CapabilityScope},
    image_opt::parse_data_image_url,
    retry_budget::RequestRetryBudget,
};
use crate::proxy::ProxyError;
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::Mutex,
    time::{Duration, Instant},
};

const MAX_SESSIONS: usize = 256;
const SESSION_TTL: Duration = Duration::from_secs(2 * 60 * 60);
const MAX_FILES_CACHE: usize = 512;
const FILES_TTL: Duration = Duration::from_secs(4 * 60 * 60);

/// 单会话的 Responses API 增量上下文链状态。
///
/// 严格按 `(provider_id, origin, base_path, auth_hash, protocol, model, session_id)` 隔离。
#[derive(Debug, Clone)]
pub struct SessionChainState {
    pub last_response_id: String,
    /// 已随链条提交给上游的完整 input 条目语义哈希序列
    pub committed_input_hashes: Vec<[u8; 32]>,
    /// 上一轮上游返回的 output 条目语义哈希序列
    pub last_output_hashes: Vec<[u8; 32]>,
    /// 已在上游上下文中存在的工具调用 call_id 集合，用于校验工具调用/结果配对完整性
    pub committed_call_ids: HashSet<String>,
    pub instructions_hash: [u8; 32],
    pub tools_hash: [u8; 32],
    /// 单调递增代数，防止并发乱序响应倒退覆盖更新的链条
    pub generation: u64,
    pub updated_at: Instant,
}

/// 待提交的增量上下文快照：仅当上游完整终态完成（`response.completed`）时才落入会话缓存。
#[derive(Debug, Clone)]
pub struct PendingIncrementalCommit {
    pub chain_key: String,
    pub full_input_hashes: Vec<[u8; 32]>,
    pub input_call_ids: HashSet<String>,
    pub instructions_hash: [u8; 32],
    pub tools_hash: [u8; 32],
    pub base_generation: u64,
}

/// 增量改写的结果
#[derive(Debug, Clone)]
pub struct IncrementalRewriteResult {
    /// 已改为携带 `previous_response_id` 且只包含新增增量 `input` 的请求体
    pub body: Value,
    pub previous_response_id: String,
    pub skipped_prefix_items: usize,
    pub delta_items: usize,
    pub pending_commit: PendingIncrementalCommit,
}

#[derive(Debug, Clone)]
struct CachedFileEntry {
    file_id: String,
    created_at: Instant,
}

#[derive(Default)]
struct IncrementalInner {
    sessions: HashMap<String, SessionChainState>,
    session_order: VecDeque<String>,
    files: HashMap<String, CachedFileEntry>,
    file_order: VecDeque<String>,
    incremental_hits: u64,
    files_api_hits: u64,
}

impl IncrementalInner {
    fn evict_expired(&mut self, now: Instant) {
        while let Some(front) = self.session_order.front() {
            let expired = self
                .sessions
                .get(front)
                .is_none_or(|s| now.duration_since(s.updated_at) >= SESSION_TTL);
            if expired {
                if let Some(k) = self.session_order.pop_front() {
                    self.sessions.remove(&k);
                }
            } else {
                break;
            }
        }
        while let Some(front) = self.file_order.front() {
            let expired = self
                .files
                .get(front)
                .is_none_or(|f| now.duration_since(f.created_at) >= FILES_TTL);
            if expired {
                if let Some(k) = self.file_order.pop_front() {
                    self.files.remove(&k);
                }
            } else {
                break;
            }
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct IncrementalCacheMetrics {
    pub active_sessions: usize,
    pub cached_files: usize,
    pub incremental_hits: u64,
    pub files_api_hits: u64,
}

#[derive(Default)]
pub struct IncrementalContextStore {
    inner: Mutex<IncrementalInner>,
}

impl IncrementalContextStore {
    pub fn metrics(&self) -> IncrementalCacheMetrics {
        let Ok(guard) = self.inner.lock() else {
            return IncrementalCacheMetrics::default();
        };
        IncrementalCacheMetrics {
            active_sessions: guard.sessions.len(),
            cached_files: guard.files.len(),
            incremental_hits: guard.incremental_hits,
            files_api_hits: guard.files_api_hits,
        }
    }

    /// 仅清理本地会话链与本地 `file_id` 映射缓存（绝不清除 SQLite 中用户手动能力覆盖，且绝不宣称远端文件已删除）。
    pub fn clear_local_caches(&self) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.sessions.clear();
            guard.session_order.clear();
            guard.files.clear();
            guard.file_order.clear();
        }
    }

    pub fn invalidate_session_chain(&self, chain_key: &str) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.sessions.remove(chain_key);
        }
    }

    pub fn has_active_session_chain(&self, chain_key: &str) -> bool {
        let Ok(mut guard) = self.inner.lock() else {
            return false;
        };
        guard.evict_expired(Instant::now());
        guard.sessions.contains_key(chain_key)
    }

    pub fn get_cached_file_id(&self, file_key: &str) -> Option<String> {
        let Ok(mut guard) = self.inner.lock() else {
            return None;
        };
        guard.evict_expired(Instant::now());
        guard.files.get(file_key).map(|e| e.file_id.clone())
    }

    pub fn put_cached_file_id(&self, file_key: String, file_id: String) {
        if let Ok(mut guard) = self.inner.lock() {
            let now = Instant::now();
            guard.evict_expired(now);
            while guard.files.len() >= MAX_FILES_CACHE {
                if let Some(old) = guard.file_order.pop_front() {
                    guard.files.remove(&old);
                }
            }
            guard.file_order.push_back(file_key.clone());
            guard.files.insert(
                file_key,
                CachedFileEntry {
                    file_id,
                    created_at: now,
                },
            );
        }
    }

    pub fn remove_cached_file_ids(&self, keys: &[String]) {
        if let Ok(mut guard) = self.inner.lock() {
            for k in keys {
                guard.files.remove(k);
            }
        }
    }

    /// 构造本次 Responses API 请求的待提交元数据，并在满足严格一致性校验时生成增量 `previous_response_id` 请求体。
    ///
    /// 核心红线：
    /// - 客户端明确指定 `store: false` 时，绝不静默改为 `true`，且停用增量上下文链；
    /// - 客户端已主动传入 `previous_response_id` 时保持原意不干预；
    /// - 历史编辑、回溯、分叉、指令/工具变更或工具调用与结果配对不一致时，一律保守返回完整合法上下文；
    /// - 绝不删图或丢失工具结果。
    pub fn prepare_responses_request(
        &self,
        chain_key: &str,
        body: &Value,
        can_use_incremental: bool,
    ) -> (Option<IncrementalRewriteResult>, Option<PendingIncrementalCommit>) {
        // 严格尊重客户端明确指定的 store=false，绝不静默改为 true，也不建立服务端存储链
        if body.get("store") == Some(&Value::Bool(false)) {
            return (None, None);
        }

        // 客户端自己已经指定了 previous_response_id 时完全尊重原请求
        if body
            .get("previous_response_id")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty())
        {
            return (None, None);
        }

        let Some(items) = body.get("input").and_then(Value::as_array) else {
            return (None, None);
        };
        if items.is_empty() {
            return (None, None);
        }

        let instructions_hash = hash_optional_value(body.get("instructions"));
        let tools_hash = hash_optional_value(body.get("tools"));
        let incoming_hashes: Vec<[u8; 32]> = items.iter().map(hash_response_item).collect();
        let input_call_ids = collect_tool_call_ids(items);

        let Ok(mut guard) = self.inner.lock() else {
            return (None, None);
        };
        guard.evict_expired(Instant::now());

        let existing = guard.sessions.get(chain_key).cloned();
        let base_generation = existing.as_ref().map_or(0, |s| s.generation);
        let pending = PendingIncrementalCommit {
            chain_key: chain_key.to_owned(),
            full_input_hashes: incoming_hashes.clone(),
            input_call_ids,
            instructions_hash,
            tools_hash,
            base_generation,
        };

        if !can_use_incremental {
            return (None, None);
        }

        let Some(prev) = existing else {
            return (None, Some(pending));
        };

        // 指令或工具列表发生变化时保守回退全量上下文
        if prev.instructions_hash != instructions_hash || prev.tools_hash != tools_hash {
            return (None, Some(pending));
        }

        // 前缀长度不足或任一历史条目发生编辑/回溯/分叉，保守回退全量上下文
        let committed_len = prev.committed_input_hashes.len();
        if incoming_hashes.len() <= committed_len
            || incoming_hashes[..committed_len] != prev.committed_input_hashes[..]
        {
            return (None, Some(pending));
        }

        // 跳过客户端在下一轮原样回显的上一轮 assistant output 条目
        let mut cursor = committed_len;
        if !prev.last_output_hashes.is_empty() {
            let mut out_idx = 0usize;
            while cursor < incoming_hashes.len() && out_idx < prev.last_output_hashes.len() {
                if incoming_hashes[cursor] == prev.last_output_hashes[out_idx] {
                    cursor += 1;
                    out_idx += 1;
                } else {
                    out_idx += 1;
                }
            }
        }

        if cursor >= incoming_hashes.len() {
            return (None, Some(pending));
        }

        let delta_slice = &items[cursor..];

        // 工具调用与工具结果配对校验：
        // delta 中的每个工具结果（call_id）必须在已提交链（prev.committed_call_ids）或本轮 delta 自身中存在对应工具调用，
        // 避免前缀截断破坏工具配对。
        let delta_call_ids = collect_tool_call_ids(delta_slice);
        for output_call_id in collect_tool_output_call_ids(delta_slice) {
            if !prev.committed_call_ids.contains(&output_call_id)
                && !delta_call_ids.contains(&output_call_id)
            {
                return (None, Some(pending));
            }
        }

        let mut delta_body = body.clone();
        if let Some(obj) = delta_body.as_object_mut() {
            obj.insert(
                "previous_response_id".into(),
                Value::String(prev.last_response_id.clone()),
            );
            obj.insert("input".into(), Value::Array(delta_slice.to_vec()));
            // 不篡改原请求的 store 字段（绝不把未声明或 false 的 store 静默改成 true）
        }

        guard.incremental_hits = guard.incremental_hits.saturating_add(1);

        let rewrite = IncrementalRewriteResult {
            body: delta_body,
            previous_response_id: prev.last_response_id,
            skipped_prefix_items: cursor,
            delta_items: delta_slice.len(),
            pending_commit: pending.clone(),
        };
        (Some(rewrite), Some(pending))
    }

    /// 上游完整终态返回合法 `response.id`（`response.completed`）后才提交会话链条。
    /// 带并发乱序保护：若并发期间已有更新且更长的链条先提交，则忽略过期的乱序旧响应。
    pub fn commit_responses_turn(
        &self,
        pending: &PendingIncrementalCommit,
        response_id: &str,
        output_items: &[Value],
    ) {
        if response_id.trim().is_empty() {
            return;
        }
        let output_hashes: Vec<[u8; 32]> = output_items.iter().map(hash_response_item).collect();
        let mut committed_call_ids = pending.input_call_ids.clone();
        committed_call_ids.extend(collect_tool_call_ids(output_items));

        if let Ok(mut guard) = self.inner.lock() {
            let now = Instant::now();
            guard.evict_expired(now);

            // 并发乱序保护：若当前链条代数已推进且更长，拒绝用旧响应倒退覆盖
            let next_generation = if let Some(current) = guard.sessions.get(&pending.chain_key) {
                if current.generation > pending.base_generation
                    && current.committed_input_hashes.len() >= pending.full_input_hashes.len()
                {
                    return;
                }
                current.generation.saturating_add(1)
            } else {
                1
            };

            while guard.sessions.len() >= MAX_SESSIONS {
                if let Some(old) = guard.session_order.pop_front() {
                    guard.sessions.remove(&old);
                }
            }
            if !guard.sessions.contains_key(&pending.chain_key) {
                guard.session_order.push_back(pending.chain_key.clone());
            }
            guard.sessions.insert(
                pending.chain_key.clone(),
                SessionChainState {
                    last_response_id: response_id.to_owned(),
                    committed_input_hashes: pending.full_input_hashes.clone(),
                    last_output_hashes: output_hashes,
                    committed_call_ids,
                    instructions_hash: pending.instructions_hash,
                    tools_hash: pending.tools_hash,
                    generation: next_generation,
                    updated_at: now,
                },
            );
        }
    }

    pub fn record_files_api_hit(&self, count: u64) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.files_api_hits = guard.files_api_hits.saturating_add(count);
        }
    }
}

fn collect_tool_call_ids(items: &[Value]) -> HashSet<String> {
    let mut ids = HashSet::new();
    for item in items {
        if matches!(
            item.get("type").and_then(Value::as_str),
            Some("function_call" | "custom_tool_call" | "computer_call")
        ) {
            if let Some(cid) = item
                .get("call_id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                ids.insert(cid.to_owned());
            }
        }
    }
    ids
}

fn collect_tool_output_call_ids(items: &[Value]) -> HashSet<String> {
    let mut ids = HashSet::new();
    for item in items {
        if matches!(
            item.get("type").and_then(Value::as_str),
            Some("function_call_output" | "custom_tool_call_output" | "computer_call_output")
        ) {
            if let Some(cid) = item
                .get("call_id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                ids.insert(cid.to_owned());
            }
        }
    }
    ids
}

/// 生成 Responses API 单条 item 的语义 SHA-256（剥离上游/客户端可能重写的瞬态字段如 `id`/`status`）。
pub fn hash_response_item(item: &Value) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hash_normalized_item(item, &mut hasher);
    hasher.finalize().into()
}

fn hash_optional_value(val: Option<&Value>) -> [u8; 32] {
    let mut hasher = Sha256::new();
    if let Some(v) = val {
        hash_canonical_json(v, &mut hasher);
    }
    hasher.finalize().into()
}

fn hash_normalized_item(item: &Value, hasher: &mut Sha256) {
    let Some(obj) = item.as_object() else {
        hash_canonical_json(item, hasher);
        return;
    };
    hasher.update(b"{");
    let mut keys: Vec<&String> = obj
        .keys()
        .filter(|k| !matches!(k.as_str(), "id" | "status" | "parsed_arguments"))
        .collect();
    keys.sort();
    for k in keys {
        hasher.update(k.as_bytes());
        hasher.update(b":");
        if k == "content" {
            if let Some(arr) = obj[k].as_array() {
                hasher.update(b"[");
                for block in arr {
                    hash_normalized_content_block(block, hasher);
                    hasher.update(b",");
                }
                hasher.update(b"]");
            } else {
                hash_canonical_json(&obj[k], hasher);
            }
        } else {
            hash_canonical_json(&obj[k], hasher);
        }
        hasher.update(b",");
    }
    hasher.update(b"}");
}

fn hash_normalized_content_block(block: &Value, hasher: &mut Sha256) {
    let Some(obj) = block.as_object() else {
        hash_canonical_json(block, hasher);
        return;
    };
    hasher.update(b"{");
    let mut keys: Vec<&String> = obj
        .keys()
        .filter(|k| !matches!(k.as_str(), "annotations" | "logprobs"))
        .collect();
    keys.sort();
    for k in keys {
        hasher.update(k.as_bytes());
        hasher.update(b":");
        hash_canonical_json(&obj[k], hasher);
        hasher.update(b",");
    }
    hasher.update(b"}");
}

fn hash_canonical_json(value: &Value, hasher: &mut Sha256) {
    match value {
        Value::Null => hasher.update(b"null"),
        Value::Bool(b) => hasher.update(if *b { &b"true"[..] } else { &b"false"[..] }),
        Value::Number(n) => hasher.update(n.to_string().as_bytes()),
        Value::String(s) => {
            hasher.update(b"\"");
            hasher.update(s.as_bytes());
            hasher.update(b"\"");
        }
        Value::Array(arr) => {
            hasher.update(b"[");
            for item in arr {
                hash_canonical_json(item, hasher);
                hasher.update(b",");
            }
            hasher.update(b"]");
        }
        Value::Object(map) => {
            hasher.update(b"{");
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            for k in keys {
                hasher.update(k.as_bytes());
                hasher.update(b":");
                hash_canonical_json(&map[k], hasher);
                hasher.update(b",");
            }
            hasher.update(b"}");
        }
    }
}

/// 判断上游错误是否因不支持 `previous_response_id` 或 `store: true` 引起。
pub fn is_incremental_context_rejection(error: &ProxyError) -> bool {
    let ProxyError::UpstreamError { status, body } = error else {
        return false;
    };
    if !matches!(*status, 400 | 404 | 422) {
        return false;
    }
    let lower = body.as_deref().unwrap_or("").to_ascii_lowercase();
    const HINTS: &[&str] = &[
        "previous_response_id",
        "previous response",
        "response_not_found",
        "response not found",
        "no response found",
        "unknown parameter: 'store'",
        "unknown parameter: \"store\"",
        "store is not supported",
        "store must be false",
        "store=true",
        "unsupported parameter: store",
        "stateful",
    ];
    HINTS.iter().any(|h| lower.contains(h))
}

/// 判断上游错误是否因不支持 `file_id`（或引用的文件已过期/不存在）引起。
pub fn is_file_id_rejection(error: &ProxyError) -> bool {
    let ProxyError::UpstreamError { status, body } = error else {
        return false;
    };
    if !matches!(*status, 400 | 404 | 422) {
        return false;
    }
    let lower = body.as_deref().unwrap_or("").to_ascii_lowercase();
    const HINTS: &[&str] = &[
        "file_id",
        "no such file",
        "file not found",
        "expired file",
        "invalid file",
        "unsupported image",
        "image_url is required",
        "missing required parameter",
    ];
    HINTS.iter().any(|h| lower.contains(h))
}

/// 由 Responses 端点 URL 推导出**严格同源**的 `/files` 端点 URL（严禁跨来源转发凭据）。
pub fn derive_same_origin_files_api_url(responses_url: &str) -> Option<String> {
    let orig = url::Url::parse(responses_url).ok()?;
    let mut url = orig.clone();
    let path = url.path().trim_end_matches('/').to_owned();
    let new_path = if let Some(prefix) = path.strip_suffix("/responses") {
        format!("{prefix}/files")
    } else if let Some(prefix) = path.strip_suffix("/responses/compact") {
        format!("{prefix}/files")
    } else {
        return None;
    };
    url.set_path(&new_path);
    url.set_query(None);
    // 严格同源校验（scheme + host + port 必须一致）
    if url.scheme() != orig.scheme()
        || url.host_str() != orig.host_str()
        || url.port_or_known_default() != orig.port_or_known_default()
    {
        return None;
    }
    Some(url.to_string())
}

#[derive(Debug, Clone)]
pub struct FileUploadAudit {
    pub prepared_bytes: u64,
    pub wire_bytes: u64,
    pub upload_certainty: super::network_guard::UploadCertainty,
    pub failure_stage: super::network_guard::FailureStage,
    pub error_source: super::network_guard::ErrorSource,
    pub status_code: u16,
    pub is_estimated: bool,
    pub error_class: String,
    pub error_summary: String,
}

#[derive(Debug, Default)]
pub struct FilesRewriteOutcome {
    pub replaced_count: usize,
    pub saved_inline_bytes: u64,
    pub used_keys: Vec<String>,
    /// 本次真实发起的 HTTP 上传审计列表（缓存命中不会出现在此列表中，避免重复计费/计量）
    pub uploads: Vec<FileUploadAudit>,
    /// 若上游明确返回不支持 /v1/files（如 404/405/501），置为 Some((status, reason))
    pub unsupported_signal: Option<(u16, String)>,
    /// 若上游返回 5xx/断连等临时错误，置为 Some((status, reason))，仅触发冷却不永久封禁
    pub transient_signal: Option<(Option<u16>, String)>,
}

/// 将 Responses API 请求体中的重复内联 `input_image` 替换为同一供应商 `/v1/files` 上传后的 `file_id`。
///
/// 安全与隐私保证：
/// - 仅在用户显式授权当前账号+端点作用域后由调用方触发；
/// - 严格同源且禁用 HTTP 重定向，绝不跨来源转发凭据；
/// - 尊重用户主动传入的 `file_id` 或外部 URL，只处理内联 `data:image/...;base64,...`；
/// - 缓存命中不产生上传流量；首次上传精确计入 multipart 表单字节并受统一重试预算约束。
#[allow(clippy::too_many_arguments)]
pub async fn try_rewrite_responses_images_with_files_api(
    store: &IncrementalContextStore,
    auth_endpoint_scope: &str,
    reliable_session_id: &str,
    responses_url: &str,
    auth_headers: &[(http::HeaderName, http::HeaderValue)],
    listen_address: &str,
    listen_port: u16,
    body: &mut Value,
    seen_duplicate_hashes: &HashSet<String>,
    mut budget: Option<&mut RequestRetryBudget>,
) -> FilesRewriteOutcome {
    let mut outcome = FilesRewriteOutcome::default();
    let Some(files_url) = derive_same_origin_files_api_url(responses_url) else {
        return outcome;
    };
    if crate::proxy::upstream_guard::reject_self_forwarding(&files_url, listen_address, listen_port)
        .await
        .is_err()
    {
        return outcome;
    }

    // 只收集内联 data:image/...;base64,... 候选；用户主动提供的 file_id 或外部 URL 保持原意不触碰
    let mut candidates: HashMap<String, (String, String)> = HashMap::new();
    collect_responses_inline_images(body, &mut candidates);
    if candidates.is_empty() {
        return outcome;
    }

    let mut resolved: HashMap<String, (String, String)> = HashMap::new();
    let mut to_upload: Vec<(String, String, String, String)> = Vec::new();

    for (sha, (mime, b64)) in candidates {
        // 按账号 + 端点 + 可靠会话 ID 严格隔离 file_id 缓存，同账号不同会话绝不交叉复用文件 ID
        let file_key = format!("{auth_endpoint_scope}:{reliable_session_id}:{sha}");
        if let Some(fid) = store.get_cached_file_id(&file_key) {
            // 缓存命中：不触发任何 HTTP 上传，上传字节为 0
            resolved.insert(sha, (file_key, fid));
        } else if seen_duplicate_hashes.contains(&sha) {
            to_upload.push((sha, file_key, mime, b64));
        }
    }

    if !to_upload.is_empty() {
        // 专用无重定向客户端：严格禁止 3xx 跳转到第三方域导致凭据泄露
        let client = build_no_redirect_files_client(&files_url);
        for (sha, file_key, mime, b64) in to_upload {
            let Ok(raw_bytes) = B64.decode(b64.as_bytes()) else {
                continue;
            };
            let (boundary, multipart_body) = build_multipart_vision_body(&mime, &raw_bytes);
            let wire_bytes = multipart_body.len() as u64;

            if let Some(ref mut b) = budget {
                if b.try_consume_file_upload(wire_bytes).is_err() {
                    // 预算不足：跳过剩余上传，已上传部分正常保留，未上传图片保持内联
                    break;
                }
            }

            match upload_multipart_to_same_origin_files_api(
                &client,
                &files_url,
                auth_headers,
                &boundary,
                multipart_body,
            )
            .await
            {
                Ok((file_id, status, delivered_bytes)) => {
                    outcome.uploads.push(FileUploadAudit {
                        prepared_bytes: wire_bytes,
                        wire_bytes: delivered_bytes,
                        upload_certainty: super::network_guard::UploadCertainty::Confirmed,
                        failure_stage: super::network_guard::FailureStage::None,
                        error_source: super::network_guard::ErrorSource::None,
                        status_code: status,
                        is_estimated: false,
                        error_class: String::new(),
                        error_summary: String::new(),
                    });
                    store.put_cached_file_id(file_key.clone(), file_id.clone());
                    resolved.insert(sha, (file_key, file_id));
                }
                Err(FilesUploadError::Unsupported {
                    status,
                    reason,
                    delivered_bytes,
                }) => {
                    outcome.uploads.push(FileUploadAudit {
                        prepared_bytes: wire_bytes,
                        wire_bytes: delivered_bytes,
                        upload_certainty: if delivered_bytes == 0 {
                            super::network_guard::UploadCertainty::Confirmed
                        } else {
                            super::network_guard::UploadCertainty::TransportDelivered
                        },
                        failure_stage: super::network_guard::FailureStage::UpstreamHttp,
                        error_source: super::network_guard::ErrorSource::UpstreamHttp,
                        status_code: status,
                        is_estimated: delivered_bytes > 0,
                        error_class: "capability_rejected".into(),
                        error_summary: reason.clone(),
                    });
                    outcome.unsupported_signal = Some((status, reason));
                    break;
                }
                Err(FilesUploadError::RedirectBlocked {
                    status,
                    delivered_bytes,
                }) => {
                    // 上游试图跨源重定向时立即中止，防止凭据外泄
                    outcome.uploads.push(FileUploadAudit {
                        prepared_bytes: wire_bytes,
                        wire_bytes: delivered_bytes,
                        upload_certainty: if delivered_bytes == 0 {
                            super::network_guard::UploadCertainty::Confirmed
                        } else {
                            super::network_guard::UploadCertainty::TransportDelivered
                        },
                        failure_stage: super::network_guard::FailureStage::UpstreamHttp,
                        error_source: super::network_guard::ErrorSource::UpstreamHttp,
                        status_code: status,
                        is_estimated: delivered_bytes > 0,
                        error_class: "redirect_blocked".into(),
                        error_summary: format!("HTTP {status} redirect blocked for credential safety"),
                    });
                    outcome.unsupported_signal = Some((
                        status,
                        "Files API redirect blocked to prevent cross-origin credential leak".into(),
                    ));
                    break;
                }
                Err(FilesUploadError::Transient {
                    status,
                    reason,
                    delivered_bytes,
                    certainty,
                    failure_stage,
                    error_source,
                    error_class,
                    is_local_network_error,
                }) => {
                    let is_est = matches!(
                        certainty,
                        super::network_guard::UploadCertainty::TransportDelivered
                            | super::network_guard::UploadCertainty::Estimated
                            | super::network_guard::UploadCertainty::Unknown
                    );
                    outcome.uploads.push(FileUploadAudit {
                        prepared_bytes: wire_bytes,
                        wire_bytes: delivered_bytes,
                        upload_certainty: certainty,
                        failure_stage,
                        error_source,
                        status_code: status.unwrap_or(0),
                        is_estimated: is_est,
                        error_class,
                        error_summary: reason.clone(),
                    });
                    // 本地网络建连失败绝不降级供应商 FilesApi 能力状态
                    if !is_local_network_error {
                        outcome.transient_signal = Some((status, reason));
                    }
                    break;
                }
            }
        }
    }

    if resolved.is_empty() {
        return outcome;
    }

    apply_file_ids_to_responses_body(
        body,
        &resolved,
        &mut outcome.replaced_count,
        &mut outcome.saved_inline_bytes,
        &mut outcome.used_keys,
    );
    if outcome.replaced_count > 0 {
        store.record_files_api_hit(outcome.replaced_count as u64);
    }
    outcome
}

fn build_no_redirect_files_client(files_url: &str) -> reqwest::Client {
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(25));
    // 本机回环测试/本地网关强制直连不走系统代理
    if let Ok(u) = url::Url::parse(files_url) {
        if matches!(u.host_str(), Some("127.0.0.1" | "localhost" | "::1")) {
            builder = builder.no_proxy();
        }
    }
    builder
        .build()
        .unwrap_or_else(|_| crate::proxy::http_client::upstream_for_url(files_url).1)
}

fn build_multipart_vision_body(mime: &str, raw_bytes: &[u8]) -> (String, Vec<u8>) {
    let ext = match mime {
        "image/jpeg" | "image/jpg" => "jpg",
        "image/webp" => "webp",
        "image/gif" => "gif",
        _ => "png",
    };
    let boundary = format!("----zrouter-file-{}", uuid::Uuid::new_v4().simple());
    let mut body = Vec::with_capacity(raw_bytes.len() + 512);
    body.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"purpose\"\r\n\r\nvision\r\n\
             --{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"image.{ext}\"\r\n\
             Content-Type: {mime}\r\n\r\n"
        )
        .as_bytes(),
    );
    body.extend_from_slice(raw_bytes);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    (boundary, body)
}

enum FilesUploadError {
    Unsupported {
        status: u16,
        reason: String,
        delivered_bytes: u64,
    },
    RedirectBlocked {
        status: u16,
        delivered_bytes: u64,
    },
    Transient {
        status: Option<u16>,
        reason: String,
        delivered_bytes: u64,
        certainty: super::network_guard::UploadCertainty,
        failure_stage: super::network_guard::FailureStage,
        error_source: super::network_guard::ErrorSource,
        error_class: String,
        is_local_network_error: bool,
    },
}

async fn upload_multipart_to_same_origin_files_api(
    client: &reqwest::Client,
    files_url: &str,
    auth_headers: &[(http::HeaderName, http::HeaderValue)],
    boundary: &str,
    multipart_body: Vec<u8>,
) -> Result<(String, u16, u64), FilesUploadError> {
    use super::network_guard::{
        build_counting_body, classify_reqwest_transport_failure, ErrorSource, FailureStage,
        UploadCertainty,
    };
    use std::sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    };

    let started = Instant::now();
    let prepared_len = multipart_body.len() as u64;
    let delivered_counter = Arc::new(AtomicU64::new(0));
    let counting_body = build_counting_body(bytes::Bytes::from(multipart_body), delivered_counter.clone());

    let mut req = client
        .post(files_url)
        .timeout(Duration::from_secs(20))
        .header(
            http::header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .header(http::header::CONTENT_LENGTH, prepared_len.to_string())
        .body(counting_body);
    for (k, v) in auth_headers {
        req = req.header(k, v);
    }
    let resp = req.send().await.map_err(|e| {
        let streamed = delivered_counter.load(Ordering::Relaxed);
        let elapsed = started.elapsed().as_millis() as u64;
        let (class, tel) = classify_reqwest_transport_failure(&e, prepared_len, streamed, elapsed);
        FilesUploadError::Transient {
            status: None,
            reason: sanitize_reason(&class.format_diagnostic_summary(tel.delivered_body_bytes, None)),
            delivered_bytes: tel.delivered_body_bytes,
            certainty: tel.upload_certainty,
            failure_stage: tel.failure_stage,
            error_source: tel.error_source,
            error_class: class.as_str().to_owned(),
            is_local_network_error: tel.is_local_network_error,
        }
    })?;
    let delivered = delivered_counter.load(Ordering::Relaxed).min(prepared_len);
    let status = resp.status().as_u16();
    if (300..400).contains(&status) {
        return Err(FilesUploadError::RedirectBlocked {
            status,
            delivered_bytes: delivered,
        });
    }
    if matches!(status, 400 | 404 | 405 | 415 | 422 | 501) {
        return Err(FilesUploadError::Unsupported {
            status,
            reason: format!("HTTP {status} /files unsupported"),
            delivered_bytes: delivered,
        });
    }
    if matches!(status, 401 | 403 | 429) || !(200..300).contains(&status) {
        return Err(FilesUploadError::Transient {
            status: Some(status),
            reason: format!("HTTP {status} /files error"),
            delivered_bytes: delivered,
            certainty: if delivered == 0 {
                UploadCertainty::Confirmed
            } else {
                UploadCertainty::TransportDelivered
            },
            failure_stage: FailureStage::UpstreamHttp,
            error_source: ErrorSource::UpstreamHttp,
            error_class: if matches!(status, 401 | 403) {
                "upstream_auth_failed".into()
            } else if status == 429 {
                "upstream_rate_limited".into()
            } else {
                "upstream_http_5xx".into()
            },
            is_local_network_error: false,
        });
    }
    let json: Value = resp.json().await.map_err(|_| FilesUploadError::Unsupported {
        status,
        reason: "invalid /files JSON response".into(),
        delivered_bytes: prepared_len,
    })?;
    json.get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map(|id| (id.to_owned(), status, prepared_len))
        .ok_or_else(|| FilesUploadError::Unsupported {
            status,
            reason: "missing id in /files response".into(),
            delivered_bytes: prepared_len,
        })
}

fn collect_responses_inline_images(body: &Value, out: &mut HashMap<String, (String, String)>) {
    let Some(items) = body.get("input").and_then(Value::as_array) else {
        return;
    };
    for item in items {
        for field in ["content", "output"] {
            let Some(blocks) = item.get(field).and_then(Value::as_array) else {
                continue;
            };
            for block in blocks {
                if block.get("type").and_then(Value::as_str) != Some("input_image") {
                    continue;
                }
                // 用户已经主动提供了 file_id 时严禁触碰或覆盖
                if block
                    .get("file_id")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty())
                {
                    continue;
                }
                if let Some(url) = block.get("image_url").and_then(Value::as_str) {
                    if let Some((mime, b64)) = parse_data_image_url(url) {
                        let sha = hex_sha256(b64.as_bytes());
                        out.entry(sha)
                            .or_insert_with(|| (mime.to_owned(), b64.to_owned()));
                    }
                }
            }
        }
    }
}

fn apply_file_ids_to_responses_body(
    body: &mut Value,
    resolved: &HashMap<String, (String, String)>,
    replaced: &mut usize,
    saved_bytes: &mut u64,
    used_keys: &mut Vec<String>,
) {
    let Some(items) = body.get_mut("input").and_then(Value::as_array_mut) else {
        return;
    };
    for item in items {
        for field in ["content", "output"] {
            let Some(blocks) = item.get_mut(field).and_then(Value::as_array_mut) else {
                continue;
            };
            for block in blocks {
                if block.get("type").and_then(Value::as_str) != Some("input_image") {
                    continue;
                }
                if block
                    .get("file_id")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty())
                {
                    continue;
                }
                let url = match block.get("image_url").and_then(Value::as_str) {
                    Some(u) => u.to_owned(),
                    None => continue,
                };
                let Some((_, b64)) = parse_data_image_url(&url) else {
                    continue;
                };
                let sha = hex_sha256(b64.as_bytes());
                if let Some((file_key, file_id)) = resolved.get(&sha) {
                    if let Some(obj) = block.as_object_mut() {
                        let old_len = url.len() as u64;
                        obj.remove("image_url");
                        obj.insert("file_id".into(), Value::String(file_id.clone()));
                        let new_len = file_id.len() as u64 + 12;
                        *replaced += 1;
                        *saved_bytes = saved_bytes.saturating_add(old_len.saturating_sub(new_len));
                        if !used_keys.contains(file_key) {
                            used_keys.push(file_key.clone());
                        }
                    }
                }
            }
        }
    }
}

fn hex_sha256(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

/// 构造隔离的会话链键（含供应商、origin、base_path、账号凭据哈希、协议、模型与可靠会话 ID）。
pub fn build_chain_key(scope: &CapabilityScope, reliable_session_id: &str) -> String {
    format!("{}|s={}", scope.model_scope_key(), reliable_session_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn respects_explicit_store_false_and_never_mutates_to_true() {
        let store = IncrementalContextStore::default();
        let req = json!({
            "model": "gpt-5",
            "store": false,
            "input": [{"role": "user", "content": [{"type": "input_text", "text": "hello"}]}]
        });
        let (rw, pending) = store.prepare_responses_request("chain-1", &req, true);
        assert!(rw.is_none());
        assert!(pending.is_none());
    }

    #[test]
    fn incremental_context_sends_only_delta_and_handles_edit_branch_and_tool_pairing() {
        let store = IncrementalContextStore::default();
        let chain_key = "p=1|o=https://gw|bp=/v1|a=abc|proto=openai_responses|m=gpt-5|s=s1";

        let turn1 = json!({
            "model": "gpt-5",
            "store": true,
            "input": [{
                "role": "user",
                "content": [
                    {"type": "input_text", "text": "请检查这张截图"},
                    {"type": "input_image", "image_url": "data:image/png;base64,AAAA"}
                ]
            }]
        });
        let (rw1, p1) = store.prepare_responses_request(chain_key, &turn1, true);
        assert!(rw1.is_none());
        let p1 = p1.expect("turn 1 pending");
        let out1 = vec![
            json!({"id":"msg_1","status":"completed","type":"message","role":"assistant","content":[{"type":"output_text","text":"需要调用工具"}]}),
            json!({"id":"fc_1","status":"completed","type":"function_call","call_id":"call_123","name":"read_file","arguments":"{}"}),
        ];
        store.commit_responses_turn(&p1, "resp_001", &out1);

        // Turn 2：正确回显工具调用与匹配的工具结果 -> 命中增量且保留完整配对
        let turn2 = json!({
            "model": "gpt-5",
            "store": true,
            "input": [
                turn1["input"][0].clone(),
                {"type":"message","role":"assistant","content":[{"type":"output_text","text":"需要调用工具"}]},
                {"type":"function_call","call_id":"call_123","name":"read_file","arguments":"{}"},
                {"type":"function_call_output","call_id":"call_123","output":"ok"}
            ]
        });
        let (rw2, p2) = store.prepare_responses_request(chain_key, &turn2, true);
        let rw2 = rw2.expect("turn 2 should use incremental");
        assert_eq!(rw2.previous_response_id, "resp_001");
        assert_eq!(rw2.delta_items, 1);
        assert_eq!(rw2.body["input"][0]["type"], "function_call_output");
        assert_eq!(rw2.body["input"][0]["call_id"], "call_123");

        // Turn 2 若出现未配对的孤立 tool output（引用未提交过的 call_999）-> 必须回退全量上下文
        let bad_tool_turn = json!({
            "model": "gpt-5",
            "store": true,
            "input": [
                turn1["input"][0].clone(),
                {"type":"function_call_output","call_id":"call_999","output":"orphan"}
            ]
        });
        let (rw_bad, _) = store.prepare_responses_request(chain_key, &bad_tool_turn, true);
        assert!(rw_bad.is_none(), "unpaired tool output must fall back to full context");

        // 提交 Turn 2 推进链条
        store.commit_responses_turn(
            &p2.unwrap(),
            "resp_002",
            &[json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":"已修复"}]})],
        );

        // 并发乱序旧响应（base_generation=0 且更短）不得覆盖已提交的 resp_002
        store.commit_responses_turn(&p1, "resp_stale", &out1);
        let turn3 = json!({
            "model": "gpt-5",
            "store": true,
            "input": [
                turn1["input"][0].clone(),
                {"type":"message","role":"assistant","content":[{"type":"output_text","text":"需要调用工具"}]},
                {"type":"function_call","call_id":"call_123","name":"read_file","arguments":"{}"},
                {"type":"function_call_output","call_id":"call_123","output":"ok"},
                {"type":"message","role":"assistant","content":[{"type":"output_text","text":"已修复"}]},
                {"role":"user","content":[{"type":"input_text","text":"下一步"}]}
            ]
        });
        let (rw3, _) = store.prepare_responses_request(chain_key, &turn3, true);
        assert_eq!(rw3.expect("turn 3").previous_response_id, "resp_002");

        // 用户编辑历史文本或回溯分叉 -> 自动回退完整上下文
        let edited = json!({
            "model": "gpt-5",
            "store": true,
            "input": [
                {"role": "user", "content": [{"type": "input_text", "text": "已修改首轮提示"}]},
                {"role": "user", "content": [{"type": "input_text", "text": "继续"}]}
            ]
        });
        let (rw_edit, _) = store.prepare_responses_request(chain_key, &edited, true);
        assert!(rw_edit.is_none());
    }

    #[test]
    fn user_supplied_file_id_is_never_replaced_by_local_cache() {
        let mut body = json!({
            "input": [{
                "role": "user",
                "content": [
                    {"type": "input_image", "file_id": "file-user-original"},
                    {"type": "input_image", "image_url": "https://cdn.example/img.png"}
                ]
            }]
        });
        let mut candidates = HashMap::new();
        collect_responses_inline_images(&body, &mut candidates);
        assert!(candidates.is_empty());

        let mut resolved = HashMap::new();
        resolved.insert("anything".into(), ("k".into(), "file-local-cached".into()));
        let mut replaced = 0;
        let mut saved = 0;
        let mut used = Vec::new();
        apply_file_ids_to_responses_body(&mut body, &resolved, &mut replaced, &mut saved, &mut used);
        assert_eq!(replaced, 0);
        assert_eq!(body["input"][0]["content"][0]["file_id"], "file-user-original");
        assert_eq!(
            body["input"][0]["content"][1]["image_url"],
            "https://cdn.example/img.png"
        );
    }
}
