mod profiled_png;

use super::config::{EffectiveTrafficPolicy, TrafficMode, DATA_SAVER_QUALITY_NOTICE};
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use image::{
    codecs::jpeg::JpegEncoder,
    codecs::png::{CompressionType, FilterType as PngFilter, PngEncoder},
    imageops::FilterType,
    DynamicImage, GenericImageView, ImageEncoder, ImageReader,
};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    io::Cursor,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Mutex,
    },
    time::{Duration, Instant},
};

const DEFAULT_MAX_CACHED_IMAGES: usize = 512;
const DEFAULT_MAX_CACHE_BYTES: usize = 128 * 1024 * 1024;
const DEFAULT_CACHE_TTL: Duration = Duration::from_secs(2 * 60 * 60);
const MAX_SEEN_SESSIONS: usize = 256;
const MAX_IMAGES_PER_SESSION: usize = 512;
const MIN_OPTIMIZE_BYTES: usize = 24 * 1024;
/// 单张图片允许解码的最大像素总量（40 MP，防止超大图像或解压炸弹撑爆内存）
pub const MAX_DECODE_PIXELS: u64 = 40_000_000;
/// 单张图片允许进入优化管线的原始字节上限（32 MiB）
pub const MAX_SINGLE_RAW_BYTES: usize = 32 * 1024 * 1024;
/// 全局同时执行重度图片编解码的并发上限（超限时安全回退原图转发，避免并发尖峰拖慢代理）
const MAX_CONCURRENT_IMAGE_JOBS: usize = 2;
/// 单张图片处理时间预算（超时即停止额外编码尝试或回退原图）
const MAX_IMAGE_OPT_BUDGET: Duration = Duration::from_millis(2_500);

static ACTIVE_IMAGE_JOBS: AtomicUsize = AtomicUsize::new(0);

struct ImageJobGuard;

impl ImageJobGuard {
    fn try_acquire() -> Option<Self> {
        let mut cur = ACTIVE_IMAGE_JOBS.load(Ordering::Acquire);
        loop {
            if cur >= MAX_CONCURRENT_IMAGE_JOBS {
                return None;
            }
            match ACTIVE_IMAGE_JOBS.compare_exchange_weak(
                cur,
                cur + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(Self),
                Err(next) => cur = next,
            }
        }
    }
}

impl Drop for ImageJobGuard {
    fn drop(&mut self) {
        ACTIVE_IMAGE_JOBS.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImageKind {
    /// 代码、终端、文档、UI 界面截图（高纯色占比、低离散色数）
    ScreenshotOrCode,
    /// 带真实半透明通道的图形
    GraphicWithAlpha,
    /// 普通实景照片（连续渐变、高色彩熵）
    Photo,
}

impl ImageKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ScreenshotOrCode => "screenshot_or_code",
            Self::GraphicWithAlpha => "graphic_with_alpha",
            Self::Photo => "photo",
        }
    }
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct CachedOptimizedImage {
    pub sha256_hex: String,
    pub output_b64_sha256_hex: String,
    pub kind: ImageKind,
    pub original_raw_bytes: usize,
    pub optimized_raw_bytes: usize,
    pub output_mime: String,
    pub output_b64: String,
    pub was_optimized: bool,
    pub skip_reason: &'static str,
    pub width: u32,
    pub height: u32,
    pub out_width: u32,
    pub out_height: u32,
    pub alpha_preserved: bool,
    pub exif_orientation: Option<u16>,
    pub color_profile_preserved: bool,
    created_at: Instant,
}

#[derive(Debug, Clone, Default)]
pub struct ImageAuditReport {
    // 限制单个无状态请求中额外的截图编码耗时，多图分批处理。
    profile_budget: Option<Duration>,
    pub image_count: usize,
    pub unique_image_count: usize,
    pub duplicate_image_count: usize,
    /// JSON 中图片 Base64 原始字节数总计
    pub raw_image_bytes: u64,
    /// 其中属于会话历史重复图片的原始字节数
    pub duplicate_image_bytes: u64,
    /// 优化后 JSON 中图片 Base64 字节数总计（若已替换为 file_id，由上层再扣减）
    pub optimized_image_bytes: u64,
    pub cache_hits: usize,
    pub compressed_count: usize,
    /// 本次请求中各图片去重后的 (sha256_hex, mime, raw_bytes_for_files_api)
    pub distinct_images: Vec<ImageDescriptor>,
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct ImageDescriptor {
    pub sha256_hex: String,
    /// 当前写回请求体 JSON 中的实际 Base64 的 SHA-256（未优化时与 sha256_hex 相同，优化后为 output_b64 的哈希）
    pub body_sha256_hex: String,
    pub mime: String,
    pub raw_bytes_len: usize,
    pub seen_before_in_session: bool,
}

/// 图片压缩效果预览/对比结构（仅供 UI 预览对比，不修改本地源文件也不写入日志）。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageOptimizationPreview {
    pub mode: String,
    pub image_kind: String,
    pub original_mime: String,
    pub output_mime: String,
    pub original_bytes: usize,
    pub optimized_bytes: usize,
    pub saved_bytes: usize,
    pub saved_pct: f64,
    pub original_width: u32,
    pub original_height: u32,
    pub out_width: u32,
    pub out_height: u32,
    pub was_optimized: bool,
    pub skip_reason: String,
    pub alpha_preserved: bool,
    pub exif_orientation: Option<u16>,
    pub color_profile_preserved: bool,
    pub original_data_url: String,
    pub optimized_data_url: String,
    pub quality_notice: String,
}

/// 4 维缓存键：`scope_key`（账号+端点+会话） × `profile_key`（策略参数） × `sha256_hex`（原图内容）。
type ImageCacheKey = (String, String, String);

struct ImageCacheInner {
    max_entries: usize,
    max_bytes: usize,
    ttl: Duration,
    entries: HashMap<ImageCacheKey, CachedOptimizedImage>,
    order: VecDeque<ImageCacheKey>,
    total_bytes: usize,
    /// `scope_key -> (Instant, HashSet<sha256_hex>)` 用于精确统计会话内历史图片重复率，严格隔离账号/端点/会话
    session_seen: HashMap<String, (Instant, HashSet<String>)>,
    session_order: VecDeque<String>,
    total_lookups: u64,
    total_hits: u64,
}

impl Default for ImageCacheInner {
    fn default() -> Self {
        Self {
            max_entries: DEFAULT_MAX_CACHED_IMAGES,
            max_bytes: DEFAULT_MAX_CACHE_BYTES,
            ttl: DEFAULT_CACHE_TTL,
            entries: HashMap::new(),
            order: VecDeque::new(),
            total_bytes: 0,
            session_seen: HashMap::new(),
            session_order: VecDeque::new(),
            total_lookups: 0,
            total_hits: 0,
        }
    }
}

impl ImageCacheInner {
    fn evict_expired(&mut self, now: Instant) {
        let ttl = self.ttl;
        while let Some(front) = self.order.front() {
            let expired = self
                .entries
                .get(front)
                .is_none_or(|e| now.duration_since(e.created_at) >= ttl);
            if expired {
                if let Some(key) = self.order.pop_front() {
                    if let Some(removed) = self.entries.remove(&key) {
                        self.total_bytes = self.total_bytes.saturating_sub(removed.output_b64.len());
                    }
                }
            } else {
                break;
            }
        }
        while let Some(front) = self.session_order.front() {
            let expired = self
                .session_seen
                .get(front)
                .is_none_or(|(ts, _)| now.duration_since(*ts) >= ttl);
            if expired {
                if let Some(key) = self.session_order.pop_front() {
                    self.session_seen.remove(&key);
                }
            } else {
                break;
            }
        }
    }

    fn insert_entry(&mut self, key: ImageCacheKey, entry: CachedOptimizedImage) {
        let now = entry.created_at;
        self.evict_expired(now);
        let entry_size = entry.output_b64.len();
        // 单条缓存超过总内存上限时不强行写入，直接跳过缓存并保持正常转发
        if entry_size > self.max_bytes {
            return;
        }
        if let Some(prev) = self.entries.remove(&key) {
            self.total_bytes = self.total_bytes.saturating_sub(prev.output_b64.len());
        }
        while (self.entries.len() >= self.max_entries
            || self.total_bytes.saturating_add(entry_size) > self.max_bytes)
            && !self.order.is_empty()
        {
            if let Some(oldest) = self.order.pop_front() {
                if let Some(removed) = self.entries.remove(&oldest) {
                    self.total_bytes = self.total_bytes.saturating_sub(removed.output_b64.len());
                }
            }
        }
        if self.entries.len() >= self.max_entries
            || self.total_bytes.saturating_add(entry_size) > self.max_bytes
        {
            return;
        }
        self.total_bytes = self.total_bytes.saturating_add(entry_size);
        self.order.push_back(key.clone());
        self.entries.insert(key, entry);
    }

    fn check_and_record_session_image(&mut self, scope_key: &str, sha256: &str) -> bool {
        let now = Instant::now();
        self.evict_expired(now);
        if let Some((ts, set)) = self.session_seen.get_mut(scope_key) {
            *ts = now;
            if set.contains(sha256) {
                return true;
            }
            if set.len() < MAX_IMAGES_PER_SESSION {
                set.insert(sha256.to_owned());
            }
            return false;
        }
        while self.session_seen.len() >= MAX_SEEN_SESSIONS {
            if let Some(old) = self.session_order.pop_front() {
                self.session_seen.remove(&old);
            }
        }
        let mut set = HashSet::new();
        set.insert(sha256.to_owned());
        self.session_order.push_back(scope_key.to_owned());
        self.session_seen.insert(scope_key.to_owned(), (now, set));
        false
    }
}

#[derive(Default)]
pub struct ImageOptCache {
    inner: Mutex<ImageCacheInner>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ImageCacheMetrics {
    pub entries: usize,
    pub memory_bytes: usize,
    pub total_lookups: u64,
    pub total_hits: u64,
}

impl ImageOptCache {
    #[cfg(test)]
    pub fn with_limits(max_entries: usize, max_bytes: usize, ttl: Duration) -> Self {
        Self {
            inner: Mutex::new(ImageCacheInner {
                max_entries: max_entries.max(1),
                max_bytes: max_bytes.max(1024),
                ttl,
                ..ImageCacheInner::default()
            }),
        }
    }

    pub fn metrics(&self) -> ImageCacheMetrics {
        let Ok(guard) = self.inner.lock() else {
            return ImageCacheMetrics::default();
        };
        ImageCacheMetrics {
            entries: guard.entries.len(),
            memory_bytes: guard.total_bytes,
            total_lookups: guard.total_lookups,
            total_hits: guard.total_hits,
        }
    }

    pub fn clear(&self) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.entries.clear();
            guard.order.clear();
            guard.total_bytes = 0;
            guard.session_seen.clear();
            guard.session_order.clear();
        }
    }

    /// 扫描并（在策略开启时）优化请求体中的所有 Base64 图片。
    /// `cache_reusable = false` 表示匿名/不可靠会话，仅在本请求内去重，不读取也不污染跨请求缓存。
    pub fn inspect_and_optimize_body_scoped(
        &self,
        body: &mut Value,
        scope_key: &str,
        cache_reusable: bool,
        inline_only: bool,
        policy: &EffectiveTrafficPolicy,
    ) -> ImageAuditReport {
        let mut report = ImageAuditReport::default();
        let mut seen_in_request: HashSet<String> = HashSet::new();
        let mut profile_key = policy.image_profile_key();
        // 仅处理无状态、无法文件复用的完整请求，避免破坏增量前缀或已上传的文件引用。
        if policy.mode == TrafficMode::Smart
            && body.get("store") == Some(&Value::Bool(false))
            && body.get("previous_response_id").is_none()
            && body.get("input").is_some_and(Value::is_array)
            && cache_reusable
            && inline_only
        {
            profile_key.push_str(":stateless-png");
            report.profile_budget = Some(Duration::from_millis(300));
        }

        // 1. OpenAI Responses `input`
        if let Some(input) = body.get_mut("input") {
            self.walk_responses_input(
                input,
                scope_key,
                cache_reusable,
                &profile_key,
                policy,
                &mut seen_in_request,
                &mut report,
            );
        }

        // 2. OpenAI Chat & Anthropic Messages `messages`
        if let Some(messages) = body.get_mut("messages").and_then(Value::as_array_mut) {
            for msg in messages {
                if let Some(content) = msg.get_mut("content") {
                    self.walk_message_content(
                        content,
                        scope_key,
                        cache_reusable,
                        &profile_key,
                        policy,
                        &mut seen_in_request,
                        &mut report,
                    );
                }
            }
        }

        // 3. Gemini Native `contents`
        if let Some(contents) = body.get_mut("contents").and_then(Value::as_array_mut) {
            for content in contents {
                if let Some(parts) = content.get_mut("parts").and_then(Value::as_array_mut) {
                    for part in parts {
                        self.walk_gemini_part(
                            part,
                            scope_key,
                            cache_reusable,
                            &profile_key,
                            policy,
                            &mut seen_in_request,
                            &mut report,
                        );
                    }
                }
            }
        }

        report.unique_image_count = seen_in_request.len();
        report
    }

    /// 兼容入口（默认 `cache_reusable = true`）。
    #[allow(dead_code)]
    pub fn inspect_and_optimize_body(
        &self,
        body: &mut Value,
        scope_key: &str,
        policy: &EffectiveTrafficPolicy,
    ) -> ImageAuditReport {
        self.inspect_and_optimize_body_scoped(body, scope_key, true, !policy.files_api_upload, policy)
    }

    /// 供超限分级保护调用（仅在用户明确授权 `allow_oversize_lossy_compression` 且请求仍超限时触发）：
    /// 按指定档位（最大边长 + JPEG 质量）对单张较早历史图片执行缩放/有损压缩，并按档位隔离缓存。
    /// - 自动烘焙 EXIF Orientation；
    /// - 保留真实透明通道（含半透明图优先缩放后 PNG）；
    /// - 对 macOS Display P3 截图等含非 sRGB ICC 的静态 PNG，在用户授权超限救援下允许解码缩放压缩以真正突破 64MB 限制；
    /// - 压缩后体积未严格变小则返回 `None`，绝不反向膨胀或修改用户本地源文件。
    pub(crate) fn optimize_image_for_oversize_tier(
        &self,
        mime: &str,
        b64: &str,
        precomputed_sha256: Option<&str>,
        scope_key: &str,
        cache_reusable: bool,
        tier_id: &str,
        max_edge: u32,
        jpeg_quality: u8,
    ) -> Option<(String, String, u64)> {
        let sha256_hex = match precomputed_sha256 {
            Some(s) if !s.is_empty() => s.to_owned(),
            _ => hex_sha256(b64.as_bytes()),
        };
        let profile_key = format!("oversize_tier={tier_id}:edge={max_edge}:q={jpeg_quality}");
        let cache_key: ImageCacheKey = (scope_key.to_owned(), profile_key, sha256_hex.clone());

        if cache_reusable {
            if let Ok(mut guard) = self.inner.lock() {
                guard.evict_expired(Instant::now());
                guard.total_lookups += 1;
                if let Some(hit) = guard.entries.get(&cache_key).cloned() {
                    guard.total_hits += 1;
                    if hit.was_optimized && !hit.output_b64.is_empty() && hit.output_b64.len() < b64.len() {
                        let saved = b64.len().saturating_sub(hit.output_b64.len()) as u64;
                        return Some((hit.output_mime, hit.output_b64, saved));
                    }
                    return None;
                }
            }
        }

        let computed = optimize_single_base64_for_oversize_tier(
            mime,
            b64,
            &sha256_hex,
            max_edge,
            jpeg_quality,
        );
        if cache_reusable && computed.skip_reason != "concurrency_limit" {
            if let Ok(mut guard) = self.inner.lock() {
                guard.insert_entry(cache_key, computed.clone());
            }
        }
        if computed.was_optimized
            && !computed.output_b64.is_empty()
            && computed.output_b64.len() < b64.len()
        {
            let saved = b64.len().saturating_sub(computed.output_b64.len()) as u64;
            Some((computed.output_mime, computed.output_b64, saved))
        } else {
            None
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn walk_responses_input(
        &self,
        input: &mut Value,
        scope_key: &str,
        cache_reusable: bool,
        profile_key: &str,
        policy: &EffectiveTrafficPolicy,
        seen_in_request: &mut HashSet<String>,
        report: &mut ImageAuditReport,
    ) {
        match input {
            Value::Array(items) => {
                for item in items {
                    self.walk_responses_item(
                        item,
                        scope_key,
                        cache_reusable,
                        profile_key,
                        policy,
                        seen_in_request,
                        report,
                    );
                }
            }
            Value::Object(_) => {
                self.walk_responses_item(
                    input,
                    scope_key,
                    cache_reusable,
                    profile_key,
                    policy,
                    seen_in_request,
                    report,
                );
            }
            _ => {}
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn walk_responses_item(
        &self,
        item: &mut Value,
        scope_key: &str,
        cache_reusable: bool,
        profile_key: &str,
        policy: &EffectiveTrafficPolicy,
        seen_in_request: &mut HashSet<String>,
        report: &mut ImageAuditReport,
    ) {
        if let Some(content) = item.get_mut("content") {
            self.walk_message_content(
                content,
                scope_key,
                cache_reusable,
                profile_key,
                policy,
                seen_in_request,
                report,
            );
        }
        // Codex 工具返回结果（function_call_output）也可能直接内嵌图片块数组
        if let Some(output) = item.get_mut("output") {
            if output.is_array() {
                self.walk_message_content(
                    output,
                    scope_key,
                    cache_reusable,
                    profile_key,
                    policy,
                    seen_in_request,
                    report,
                );
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn walk_message_content(
        &self,
        content: &mut Value,
        scope_key: &str,
        cache_reusable: bool,
        profile_key: &str,
        policy: &EffectiveTrafficPolicy,
        seen_in_request: &mut HashSet<String>,
        report: &mut ImageAuditReport,
    ) {
        let Some(blocks) = content.as_array_mut() else {
            return;
        };
        for block in blocks {
            let block_type = block.get("type").and_then(Value::as_str).unwrap_or("");
            match block_type {
                "input_image" | "image_url" => {
                    if let Some(url_str) = block
                        .get("image_url")
                        .and_then(|v| v.as_str().or_else(|| v.get("url").and_then(Value::as_str)))
                        .map(str::to_owned)
                    {
                        if let Some((mime, b64)) = parse_data_image_url(&url_str) {
                            let updated = self.handle_base64_image(
                                mime,
                                b64,
                                scope_key,
                                cache_reusable,
                                profile_key,
                                policy,
                                seen_in_request,
                                report,
                            );
                            if let Some((new_mime, new_b64)) = updated {
                                let new_url = format!("data:{new_mime};base64,{new_b64}");
                                if let Some(slot) = block.get_mut("image_url") {
                                    if slot.is_string() {
                                        *slot = Value::String(new_url);
                                    } else if let Some(obj) = slot.as_object_mut() {
                                        obj.insert("url".into(), Value::String(new_url));
                                    }
                                }
                            }
                        }
                    }
                }
                "image" => {
                    let source_info = block.get("source").and_then(|src| {
                        if src.get("type").and_then(Value::as_str) != Some("base64") {
                            return None;
                        }
                        let mime = src.get("media_type").and_then(Value::as_str)?;
                        let data = src.get("data").and_then(Value::as_str)?;
                        Some((mime.to_owned(), data.to_owned()))
                    });
                    if let Some((mime, b64)) = source_info {
                        if let Some((new_mime, new_b64)) = self.handle_base64_image(
                            &mime,
                            &b64,
                            scope_key,
                            cache_reusable,
                            profile_key,
                            policy,
                            seen_in_request,
                            report,
                        ) {
                            if let Some(src) = block.get_mut("source").and_then(Value::as_object_mut)
                            {
                                src.insert("media_type".into(), Value::String(new_mime));
                                src.insert("data".into(), Value::String(new_b64));
                            }
                        }
                    }
                }
                "tool_result" => {
                    if let Some(nested) = block.get_mut("content") {
                        self.walk_message_content(
                            nested,
                            scope_key,
                            cache_reusable,
                            profile_key,
                            policy,
                            seen_in_request,
                            report,
                        );
                    }
                }
                _ => {}
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn walk_gemini_part(
        &self,
        part: &mut Value,
        scope_key: &str,
        cache_reusable: bool,
        profile_key: &str,
        policy: &EffectiveTrafficPolicy,
        seen_in_request: &mut HashSet<String>,
        report: &mut ImageAuditReport,
    ) {
        let key = if part.get("inlineData").is_some() {
            "inlineData"
        } else if part.get("inline_data").is_some() {
            "inline_data"
        } else {
            return;
        };
        let mime_key = if key == "inlineData" {
            "mimeType"
        } else {
            "mime_type"
        };
        let info = part.get(key).and_then(|inline| {
            let mime = inline.get(mime_key).and_then(Value::as_str)?;
            if !mime.starts_with("image/") {
                return None;
            }
            let data = inline.get("data").and_then(Value::as_str)?;
            Some((mime.to_owned(), data.to_owned()))
        });
        if let Some((mime, b64)) = info {
            if let Some((new_mime, new_b64)) = self.handle_base64_image(
                &mime,
                &b64,
                scope_key,
                cache_reusable,
                profile_key,
                policy,
                seen_in_request,
                report,
            ) {
                if let Some(inline) = part.get_mut(key).and_then(Value::as_object_mut) {
                    inline.insert(mime_key.into(), Value::String(new_mime));
                    inline.insert("data".into(), Value::String(new_b64));
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_base64_image(
        &self,
        mime: &str,
        b64: &str,
        scope_key: &str,
        cache_reusable: bool,
        profile_key: &str,
        policy: &EffectiveTrafficPolicy,
        seen_in_request: &mut HashSet<String>,
        report: &mut ImageAuditReport,
    ) -> Option<(String, String)> {
        let b64_len = b64.len() as u64;
        let sha256_hex = hex_sha256(b64.as_bytes());
        let first_in_req = seen_in_request.insert(sha256_hex.clone());

        let seen_before_in_session = if !cache_reusable {
            !first_in_req
        } else if let Ok(mut guard) = self.inner.lock() {
            if first_in_req {
                guard.check_and_record_session_image(scope_key, &sha256_hex)
            } else {
                true
            }
        } else {
            false
        };

        report.image_count += 1;
        report.raw_image_bytes = report.raw_image_bytes.saturating_add(b64_len);
        if seen_before_in_session {
            report.duplicate_image_count += 1;
            report.duplicate_image_bytes = report.duplicate_image_bytes.saturating_add(b64_len);
        }

        // 原始模式或关闭图片优化：绝不主动解码或改写任何图片，仅被动计量
        if policy.mode == TrafficMode::Raw || !policy.image_optimization {
            report.optimized_image_bytes = report.optimized_image_bytes.saturating_add(b64_len);
            if first_in_req {
                report.distinct_images.push(ImageDescriptor {
                    body_sha256_hex: sha256_hex.clone(),
                    sha256_hex,
                    mime: mime.to_owned(),
                    raw_bytes_len: (b64.len() * 3) / 4,
                    seen_before_in_session,
                });
            }
            return None;
        }

        // 4 维隔离缓存键：(账号+端点+会话, 策略指纹, 原图 SHA-256)
        let cache_key = (
            scope_key.to_owned(),
            profile_key.to_owned(),
            sha256_hex.clone(),
        );
        let cached = if cache_reusable {
            if let Ok(mut guard) = self.inner.lock() {
                guard.total_lookups += 1;
                let now = Instant::now();
                let ttl = guard.ttl;
                let hit = guard
                    .entries
                    .get(&cache_key)
                    .filter(|e| now.duration_since(e.created_at) < ttl)
                    .cloned();
                if hit.is_some() {
                    guard.total_hits += 1;
                }
                hit
            } else {
                None
            }
        } else {
            None
        };

        let entry = if let Some(hit) = cached {
            report.cache_hits += 1;
            hit
        } else {
            let computed = optimize_single_base64(
                mime, b64, &sha256_hex, policy, report.profile_budget.as_mut(),
            );
            if cache_reusable
                && !matches!(computed.skip_reason, "concurrency_limit" | "profile_budget")
            {
                if let Ok(mut guard) = self.inner.lock() {
                    guard.insert_entry(cache_key, computed.clone());
                }
            }
            computed
        };

        if first_in_req {
            let body_sha256_hex = if entry.was_optimized {
                entry.output_b64_sha256_hex.clone()
            } else {
                entry.sha256_hex.clone()
            };
            report.distinct_images.push(ImageDescriptor {
                sha256_hex: entry.sha256_hex.clone(),
                body_sha256_hex,
                mime: entry.output_mime.clone(),
                raw_bytes_len: entry.optimized_raw_bytes,
                seen_before_in_session,
            });
        }

        if entry.was_optimized {
            report.compressed_count += 1;
            report.optimized_image_bytes = report
                .optimized_image_bytes
                .saturating_add(entry.output_b64.len() as u64);
            Some((entry.output_mime, entry.output_b64))
        } else {
            report.optimized_image_bytes = report.optimized_image_bytes.saturating_add(b64_len);
            None
        }
    }
}

pub fn parse_data_image_url(url: &str) -> Option<(&str, &str)> {
    let rest = url.strip_prefix("data:")?;
    let (meta, data) = rest.split_once(',')?;
    let mime = meta.strip_suffix(";base64")?;
    if !mime.starts_with("image/") || data.is_empty() {
        return None;
    }
    Some((mime, data))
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

#[derive(Debug, Default, Clone, Copy)]
struct JpegSafetyMeta {
    orientation: Option<u16>,
    corrupt_exif: bool,
    has_non_srgb_icc: bool,
    is_cmyk: bool,
}

/// 纯 Rust 解析 JPEG 段头：提取 EXIF Orientation (Tag `0x0112`)、CMYK 与非 sRGB 广色域 ICC 标记。
#[allow(dead_code)]
pub fn parse_jpeg_exif_orientation(raw: &[u8]) -> Option<u16> {
    let meta = inspect_jpeg_safety(raw);
    if meta.corrupt_exif {
        None
    } else {
        meta.orientation
    }
}

fn inspect_jpeg_safety(raw: &[u8]) -> JpegSafetyMeta {
    let mut meta = JpegSafetyMeta::default();
    if raw.len() < 4 || raw[0] != 0xFF || raw[1] != 0xD8 {
        return meta;
    }
    let mut i = 2usize;
    while i + 3 < raw.len() {
        // 跳过填充 0xFF
        while i < raw.len() && raw[i] != 0xFF {
            i += 1;
        }
        while i < raw.len() && raw[i] == 0xFF {
            i += 1;
        }
        if i >= raw.len() {
            break;
        }
        let marker = raw[i];
        i += 1;
        // SOS (0xDA) 或 EOI (0xD9) 后即进入熵编码图像流
        if marker == 0xDA || marker == 0xD9 {
            break;
        }
        // 无载荷段 (RST0..RST7, TEM)
        if matches!(marker, 0x01 | 0xD0..=0xD7) {
            continue;
        }
        if i + 2 > raw.len() {
            break;
        }
        let seg_len = u16::from_be_bytes([raw[i], raw[i + 1]]) as usize;
        if seg_len < 2 || i + seg_len > raw.len() {
            break;
        }
        let payload = &raw[i + 2..i + seg_len];

        // SOF0..SOF15（排除 DHT=0xC4, JPG=0xC8, DAC=0xCC）检查色彩通道数（4 通道 = CMYK/YCCK）
        if (0xC0..=0xCF).contains(&marker) && !matches!(marker, 0xC4 | 0xC8 | 0xCC) {
            if payload.len() >= 6 && payload[5] == 4 {
                meta.is_cmyk = true;
            }
        } else if marker == 0xE1 && payload.starts_with(b"Exif\0\0") {
            match parse_tiff_orientation(&payload[6..]) {
                Ok(Some(v)) if (1..=8).contains(&v) => meta.orientation = Some(v),
                Ok(Some(_)) | Err(()) => meta.corrupt_exif = true,
                Ok(None) => {}
            }
        } else if marker == 0xE2 && payload.starts_with(b"ICC_PROFILE\0") {
            let icc = &payload[12..];
            if icc_payload_looks_non_srgb(icc) {
                meta.has_non_srgb_icc = true;
            }
        }

        i += seg_len;
    }
    meta
}

fn parse_tiff_orientation(tiff: &[u8]) -> Result<Option<u16>, ()> {
    if tiff.len() < 8 {
        return Err(());
    }
    let little_endian = match &tiff[0..2] {
        b"II" => true,
        b"MM" => false,
        _ => return Err(()),
    };
    let read_u16 = |off: usize| -> Result<u16, ()> {
        if off + 2 > tiff.len() {
            return Err(());
        }
        Ok(if little_endian {
            u16::from_le_bytes([tiff[off], tiff[off + 1]])
        } else {
            u16::from_be_bytes([tiff[off], tiff[off + 1]])
        })
    };
    let read_u32 = |off: usize| -> Result<u32, ()> {
        if off + 4 > tiff.len() {
            return Err(());
        }
        Ok(if little_endian {
            u32::from_le_bytes([tiff[off], tiff[off + 1], tiff[off + 2], tiff[off + 3]])
        } else {
            u32::from_be_bytes([tiff[off], tiff[off + 1], tiff[off + 2], tiff[off + 3]])
        })
    };
    if read_u16(2)? != 42 {
        return Err(());
    }
    let ifd0 = read_u32(4)? as usize;
    let count = read_u16(ifd0)? as usize;
    for idx in 0..count.min(128) {
        let entry = ifd0 + 2 + idx * 12;
        if entry + 12 > tiff.len() {
            break;
        }
        let tag = read_u16(entry)?;
        if tag == 0x0112 {
            let ty = read_u16(entry + 2)?;
            let cnt = read_u32(entry + 4)?;
            if ty != 3 || cnt != 1 {
                return Err(());
            }
            return Ok(Some(read_u16(entry + 8)?));
        }
    }
    Ok(None)
}

fn icc_payload_looks_non_srgb(icc: &[u8]) -> bool {
    let lower = String::from_utf8_lossy(icc).to_ascii_lowercase();
    if lower.contains("srgb") && !lower.contains("p3") && !lower.contains("adobe") {
        return false;
    }
    for marker in [
        "display p3",
        "dci-p3",
        "apple wide",
        "adobe rgb",
        "prophoto",
        "rec2020",
        "rec. 2020",
        "bt.2020",
        "cmyk",
    ] {
        if lower.contains(marker) {
            return true;
        }
    }
    false
}

#[derive(Debug, Default, Clone, Copy)]
struct PngSafetyMeta {
    is_animated_apng: bool,
    has_non_srgb_icc: bool,
}

fn inspect_png_safety(raw: &[u8]) -> PngSafetyMeta {
    let mut meta = PngSafetyMeta::default();
    if raw.len() < 8 || &raw[0..8] != b"\x89PNG\r\n\x1a\n" {
        return meta;
    }
    let mut i = 8usize;
    while i + 12 <= raw.len() {
        let len = u32::from_be_bytes([raw[i], raw[i + 1], raw[i + 2], raw[i + 3]]) as usize;
        let kind = &raw[i + 4..i + 8];
        let data_start = i + 8;
        let Some(data_end) = data_start.checked_add(len) else {
            break;
        };
        if data_end + 4 > raw.len() {
            break;
        }
        if kind == b"acTL" {
            meta.is_animated_apng = true;
        } else if kind == b"cICP" {
            meta.has_non_srgb_icc = true;
        } else if kind == b"iCCP" {
            let chunk = &raw[data_start..data_end];
            let name_end = chunk.iter().position(|&b| b == 0).unwrap_or(chunk.len().min(80));
            let name = String::from_utf8_lossy(&chunk[..name_end]).to_ascii_lowercase();
            if !name.contains("srgb") {
                meta.has_non_srgb_icc = true;
            }
        } else if kind == b"IDAT" || kind == b"IEND" {
            break;
        }
        i = data_end + 4;
    }
    meta
}

fn apply_exif_orientation(img: DynamicImage, orientation: u16) -> DynamicImage {
    match orientation {
        2 => img.fliph(),
        3 => img.rotate180(),
        4 => img.flipv(),
        5 => img.rotate90().fliph(),
        6 => img.rotate90(),
        7 => img.rotate270().fliph(),
        8 => img.rotate270(),
        _ => img,
    }
}

/// 快速图像内容分类：区分代码/文档/界面截图 vs 真实照片 vs 半透明图形。
pub fn classify_image(img: &DynamicImage) -> ImageKind {
    let rgba = img.to_rgba8();
    let (w, h) = rgba.dimensions();
    if w == 0 || h == 0 {
        return ImageKind::ScreenshotOrCode;
    }

    let step_x = (w / 80).max(1) as usize;
    let step_y = (h / 60).max(1) as usize;
    let mut has_alpha = false;
    let mut flat_pairs = 0usize;
    let mut total_pairs = 0usize;
    let mut buckets: HashSet<u16> = HashSet::with_capacity(256);

    for y in (0..h as usize).step_by(step_y) {
        let mut prev: Option<[u8; 3]> = None;
        for x in (0..w as usize).step_by(step_x) {
            let p = rgba.get_pixel(x as u32, y as u32).0;
            if p[3] < 252 {
                has_alpha = true;
            }
            let bucket =
                (((p[0] as u16) >> 4) << 8) | (((p[1] as u16) >> 4) << 4) | ((p[2] as u16) >> 4);
            buckets.insert(bucket);
            if let Some(q) = prev {
                total_pairs += 1;
                let diff = (p[0] as i16 - q[0] as i16).abs()
                    + (p[1] as i16 - q[1] as i16).abs()
                    + (p[2] as i16 - q[2] as i16).abs();
                if diff <= 6 {
                    flat_pairs += 1;
                }
            }
            prev = Some([p[0], p[1], p[2]]);
        }
    }

    if has_alpha {
        return ImageKind::GraphicWithAlpha;
    }
    let flat_ratio = if total_pairs > 0 {
        flat_pairs as f64 / total_pairs as f64
    } else {
        1.0
    };
    if flat_ratio >= 0.45 || buckets.len() <= 140 {
        ImageKind::ScreenshotOrCode
    } else {
        ImageKind::Photo
    }
}

fn image_has_non_opaque_alpha(img: &DynamicImage) -> bool {
    if !img.color().has_alpha() {
        return false;
    }
    img.to_rgba8().pixels().any(|p| p.0[3] < 252)
}

fn encode_png_best(img: &DynamicImage, keep_alpha: bool) -> Option<Vec<u8>> {
    let mut buf = Vec::new();
    let (w, h) = img.dimensions();
    let encoder = PngEncoder::new_with_quality(&mut buf, CompressionType::Best, PngFilter::Adaptive);
    let res = if keep_alpha {
        let rgba = img.to_rgba8();
        encoder.write_image(rgba.as_raw(), w, h, image::ExtendedColorType::Rgba8)
    } else {
        let rgb = img.to_rgb8();
        encoder.write_image(rgb.as_raw(), w, h, image::ExtendedColorType::Rgb8)
    };
    res.ok().map(|()| buf)
}

fn encode_jpeg(img: &DynamicImage, quality: u8) -> Option<Vec<u8>> {
    let rgb = img.to_rgb8();
    let (w, h) = rgb.dimensions();
    let mut buf = Vec::new();
    let mut encoder = JpegEncoder::new_with_quality(&mut buf, quality);
    encoder
        .encode(rgb.as_raw(), w, h, image::ExtendedColorType::Rgb8)
        .ok()
        .map(|()| buf)
}

fn optimize_single_base64(
    mime: &str,
    b64: &str,
    sha256_hex: &str,
    policy: &EffectiveTrafficPolicy,
    profile_budget: Option<&mut Duration>,
) -> CachedOptimizedImage {
    let started = Instant::now();
    let fallback = |raw_len: usize,
                    reason: &'static str,
                    kind: ImageKind,
                    dims: (u32, u32),
                    alpha: bool,
                    orient: Option<u16>,
                    icc: bool| CachedOptimizedImage {
        sha256_hex: sha256_hex.to_owned(),
        output_b64_sha256_hex: sha256_hex.to_owned(),
        kind,
        original_raw_bytes: raw_len,
        optimized_raw_bytes: raw_len,
        output_mime: mime.to_owned(),
        output_b64: String::new(),
        was_optimized: false,
        skip_reason: reason,
        width: dims.0,
        height: dims.1,
        out_width: dims.0,
        out_height: dims.1,
        alpha_preserved: alpha,
        exif_orientation: orient,
        color_profile_preserved: icc,
        created_at: started,
    };

    // 仅处理 PNG / JPEG；GIF/WebP/SVG/AVIF/TIFF 等无法安全无损重编码的格式保持原样
    let mime_lower = mime.to_ascii_lowercase();
    let is_png = mime_lower == "image/png";
    let is_jpeg = mime_lower == "image/jpeg" || mime_lower == "image/jpg";
    if !is_png && !is_jpeg {
        return fallback(
            (b64.len() * 3) / 4,
            "unsupported_format_preserved",
            ImageKind::ScreenshotOrCode,
            (0, 0),
            false,
            None,
            true,
        );
    }

    let approx_raw = (b64.len() * 3) / 4;
    if approx_raw > MAX_SINGLE_RAW_BYTES {
        return fallback(
            approx_raw,
            "raw_size_limit_exceeded",
            ImageKind::ScreenshotOrCode,
            (0, 0),
            false,
            None,
            true,
        );
    }

    let Ok(raw_bytes) = B64.decode(b64.as_bytes()) else {
        return fallback(
            approx_raw,
            "base64_decode_failed",
            ImageKind::ScreenshotOrCode,
            (0, 0),
            false,
            None,
            true,
        );
    };
    if raw_bytes.len() > MAX_SINGLE_RAW_BYTES {
        return fallback(
            raw_bytes.len(),
            "raw_size_limit_exceeded",
            ImageKind::ScreenshotOrCode,
            (0, 0),
            false,
            None,
            true,
        );
    }
    if raw_bytes.len() < MIN_OPTIMIZE_BYTES {
        return fallback(
            raw_bytes.len(),
            "below_min_size",
            ImageKind::ScreenshotOrCode,
            (0, 0),
            false,
            None,
            true,
        );
    }

    // 元数据与色彩安全预检（在整图解码前执行，O(1) 内存）
    let mut jpeg_meta = JpegSafetyMeta::default();
    if is_jpeg {
        jpeg_meta = inspect_jpeg_safety(&raw_bytes);
        if jpeg_meta.is_cmyk || jpeg_meta.has_non_srgb_icc || jpeg_meta.corrupt_exif {
            return fallback(
                raw_bytes.len(),
                "icc_or_exif_preserved",
                ImageKind::Photo,
                (0, 0),
                false,
                jpeg_meta.orientation,
                true,
            );
        }
    } else if is_png {
        let png_meta = inspect_png_safety(&raw_bytes);
        if png_meta.has_non_srgb_icc && !png_meta.is_animated_apng {
            if let Some(budget) = profile_budget {
                let kind = ImageKind::ScreenshotOrCode;
                let unchanged = |why| {
                    fallback(raw_bytes.len(), why, kind, (0, 0), true, None, true)
                };
                if budget.is_zero() {
                    return unchanged("profile_budget");
                }
                let Some(_job) = ImageJobGuard::try_acquire() else {
                    return unchanged("concurrency_limit");
                };
                let candidate = profiled_png::repack(&raw_bytes);
                *budget = budget.saturating_sub(started.elapsed());
                if let Some((out, w, h)) = candidate {
                    if out.len().saturating_mul(100) < raw_bytes.len().saturating_mul(98)
                        && started.elapsed() < MAX_IMAGE_OPT_BUDGET
                    {
                        let mut entry =
                            fallback(raw_bytes.len(), "", kind, (w, h), true, None, true);
                        entry.optimized_raw_bytes = out.len();
                        entry.output_b64 = B64.encode(out);
                        entry.output_b64_sha256_hex = hex_sha256(entry.output_b64.as_bytes());
                        entry.was_optimized = true;
                        return entry;
                    }
                }
            }
        }
        if png_meta.is_animated_apng || png_meta.has_non_srgb_icc {
            return fallback(
                raw_bytes.len(),
                if png_meta.is_animated_apng {
                    "animated_png_preserved"
                } else {
                    "icc_profile_preserved"
                },
                ImageKind::ScreenshotOrCode,
                (0, 0),
                true,
                None,
                true,
            );
        }
    }

    // 解码前检查像素总量上限（防 100MP 超大图或解压炸弹撑爆内存）
    let header_dims = ImageReader::new(Cursor::new(&raw_bytes))
        .with_guessed_format()
        .ok()
        .and_then(|r| r.into_dimensions().ok());
    let Some((hw, hh)) = header_dims else {
        return fallback(
            raw_bytes.len(),
            "decode_failed",
            ImageKind::ScreenshotOrCode,
            (0, 0),
            false,
            jpeg_meta.orientation,
            true,
        );
    };
    if hw == 0 || hh == 0 || (hw as u64).saturating_mul(hh as u64) > MAX_DECODE_PIXELS {
        return fallback(
            raw_bytes.len(),
            "pixel_limit_exceeded",
            ImageKind::Photo,
            (hw, hh),
            false,
            jpeg_meta.orientation,
            true,
        );
    }

    // 已经压缩过的 JPEG，在未开启缩放且未开启有损压缩（或体积已 <=256 KiB）时直接原样透传，保留 EXIF 避免二次画质损失
    let jpeg_needs_resize = policy.allow_resize
        && policy.max_image_edge > 0
        && hw.max(hh) > policy.max_image_edge;
    if is_jpeg
        && !jpeg_needs_resize
        && (!policy.allow_lossy || raw_bytes.len() <= 256 * 1024)
    {
        return fallback(
            raw_bytes.len(),
            "already_compressed_jpeg",
            ImageKind::Photo,
            (hw, hh),
            false,
            jpeg_meta.orientation,
            true,
        );
    }

    // 并发槽位保护：超过并发上限时安全退回原图转发，绝不阻塞代理
    let Some(_job_guard) = ImageJobGuard::try_acquire() else {
        return fallback(
            raw_bytes.len(),
            "concurrency_limit",
            ImageKind::ScreenshotOrCode,
            (hw, hh),
            false,
            jpeg_meta.orientation,
            true,
        );
    };

    let Ok(decoded) = image::load_from_memory(&raw_bytes) else {
        return fallback(
            raw_bytes.len(),
            "decode_failed",
            ImageKind::ScreenshotOrCode,
            (hw, hh),
            false,
            jpeg_meta.orientation,
            true,
        );
    };

    // 若 JPEG 携带 EXIF Orientation (2..=8)，在重编码/缩放前烘焙像素方向，保证输出方向完全正确
    let img = if let Some(orient) = jpeg_meta.orientation.filter(|&o| (2..=8).contains(&o)) {
        apply_exif_orientation(decoded, orient)
    } else {
        decoded
    };
    let (w, h) = img.dimensions();
    let kind = classify_image(&img);
    let has_real_alpha = kind == ImageKind::GraphicWithAlpha || image_has_non_opaque_alpha(&img);

    if started.elapsed() >= MAX_IMAGE_OPT_BUDGET {
        return fallback(
            raw_bytes.len(),
            "time_budget_exceeded",
            kind,
            (w, h),
            has_real_alpha,
            jpeg_meta.orientation,
            true,
        );
    }

    // 缩放与 JPEG 有损完全解耦：仅当 policy.allow_resize && policy.max_image_edge > 0 时才缩放
    let needs_resize =
        policy.allow_resize && policy.max_image_edge > 0 && w.max(h) > policy.max_image_edge;

    let working = if needs_resize {
        let max_edge = policy.max_image_edge;
        let (nw, nh) = if w >= h {
            (
                max_edge,
                ((h as u64 * max_edge as u64) / w.max(1) as u64).max(1) as u32,
            )
        } else {
            (
                ((w as u64 * max_edge as u64) / h.max(1) as u64).max(1) as u32,
                max_edge,
            )
        };
        img.resize_exact(nw, nh, FilterType::Lanczos3)
    } else {
        img
    };
    let (out_w, out_h) = working.dimensions();
    let keep_alpha = has_real_alpha || image_has_non_opaque_alpha(&working);

    let mut best: Option<(String, Vec<u8>)> = None;

    match kind {
        ImageKind::ScreenshotOrCode | ImageKind::GraphicWithAlpha => {
            // 默认无损优先：剥离无用透明通道 + Best PNG 编码，保证小字号中文与代码 100% 锐利可读
            if let Some(png_bytes) = encode_png_best(&working, keep_alpha) {
                best = Some(("image/png".to_owned(), png_bytes));
            }
            // 仅在用户允许有损（如省流模式）、无透明通道、未超时间预算且无损 PNG 仍偏大时比较高质量 JPEG
            if policy.allow_lossy && !keep_alpha && started.elapsed() < MAX_IMAGE_OPT_BUDGET {
                let png_len = best.as_ref().map_or(usize::MAX, |(_, b)| b.len());
                if png_len > 300 * 1024 {
                    if let Some(jpg_bytes) = encode_jpeg(&working, policy.screenshot_jpeg_quality) {
                        // 必须显著小于无损 PNG（至少小 35%）才采用高质量 JPEG，避免为微小收益牺牲文字边缘
                        if jpg_bytes.len().saturating_mul(100) < png_len.saturating_mul(65) {
                            best = Some(("image/jpeg".to_owned(), jpg_bytes));
                        }
                    }
                }
            }
        }
        ImageKind::Photo => {
            if policy.allow_lossy && !keep_alpha {
                if let Some(jpg_bytes) = encode_jpeg(&working, policy.photo_jpeg_quality) {
                    best = Some(("image/jpeg".to_owned(), jpg_bytes));
                }
            } else if is_png {
                if let Some(png_bytes) = encode_png_best(&working, keep_alpha) {
                    best = Some(("image/png".to_owned(), png_bytes));
                }
            } else if is_jpeg && needs_resize {
                // 仅在用户显式开启缩放（allow_resize=true）时重编码缩小后的 JPEG（高画质 Q88）
                if let Some(jpg_bytes) = encode_jpeg(&working, 88) {
                    best = Some(("image/jpeg".to_owned(), jpg_bytes));
                }
            }
        }
    }

    // 严格遵守：处理后体积未减少（至少 2%）则保留原图
    if let Some((out_mime, out_bytes)) = best {
        if out_bytes.len().saturating_mul(100) < raw_bytes.len().saturating_mul(98) {
            let out_b64 = B64.encode(&out_bytes);
            let output_b64_sha256_hex = hex_sha256(out_b64.as_bytes());
            return CachedOptimizedImage {
                sha256_hex: sha256_hex.to_owned(),
                output_b64_sha256_hex,
                kind,
                original_raw_bytes: raw_bytes.len(),
                optimized_raw_bytes: out_bytes.len(),
                output_mime: out_mime,
                output_b64: out_b64,
                was_optimized: true,
                skip_reason: "",
                width: w,
                height: h,
                out_width: out_w,
                out_height: out_h,
                alpha_preserved: keep_alpha,
                exif_orientation: jpeg_meta.orientation,
                color_profile_preserved: true,
                created_at: started,
            };
        }
    }

    fallback(
        raw_bytes.len(),
        "not_smaller_kept_original",
        kind,
        (w, h),
        has_real_alpha,
        jpeg_meta.orientation,
        true,
    )
}

/// 超限分级历史图片压缩核心实现（仅在用户明确授权且超出上游限制时由 `size_guard` 调用）。
fn optimize_single_base64_for_oversize_tier(
    mime: &str,
    b64: &str,
    sha256_hex: &str,
    max_edge: u32,
    jpeg_quality: u8,
) -> CachedOptimizedImage {
    let started = Instant::now();
    let fallback = |raw_len: usize, reason: &'static str| CachedOptimizedImage {
        sha256_hex: sha256_hex.to_owned(),
        output_b64_sha256_hex: sha256_hex.to_owned(),
        kind: ImageKind::ScreenshotOrCode,
        original_raw_bytes: raw_len,
        optimized_raw_bytes: raw_len,
        output_mime: mime.to_owned(),
        output_b64: String::new(),
        was_optimized: false,
        skip_reason: reason,
        width: 0,
        height: 0,
        out_width: 0,
        out_height: 0,
        alpha_preserved: false,
        exif_orientation: None,
        color_profile_preserved: true,
        created_at: started,
    };

    let mime_lower = mime.to_ascii_lowercase();
    let is_png = mime_lower == "image/png";
    let is_jpeg = mime_lower == "image/jpeg" || mime_lower == "image/jpg";
    if !is_png && !is_jpeg {
        return fallback((b64.len() * 3) / 4, "unsupported_format_preserved");
    }
    let approx_raw = (b64.len() * 3) / 4;
    if approx_raw > MAX_SINGLE_RAW_BYTES {
        return fallback(approx_raw, "raw_size_limit_exceeded");
    }
    let Ok(raw_bytes) = B64.decode(b64.as_bytes()) else {
        return fallback(approx_raw, "base64_decode_failed");
    };
    if raw_bytes.len() > MAX_SINGLE_RAW_BYTES || raw_bytes.len() < MIN_OPTIMIZE_BYTES {
        return fallback(raw_bytes.len(), "size_skipped");
    }

    let mut jpeg_meta = JpegSafetyMeta::default();
    if is_jpeg {
        jpeg_meta = inspect_jpeg_safety(&raw_bytes);
        if jpeg_meta.is_cmyk || jpeg_meta.corrupt_exif {
            return fallback(raw_bytes.len(), "cmyk_or_corrupt_exif_preserved");
        }
    } else if is_png {
        let png_meta = inspect_png_safety(&raw_bytes);
        if png_meta.is_animated_apng {
            return fallback(raw_bytes.len(), "animated_png_preserved");
        }
    }

    let Some((hw, hh)) = ImageReader::new(Cursor::new(&raw_bytes))
        .with_guessed_format()
        .ok()
        .and_then(|r| r.into_dimensions().ok())
    else {
        return fallback(raw_bytes.len(), "decode_failed");
    };
    if hw == 0 || hh == 0 || (hw as u64).saturating_mul(hh as u64) > MAX_DECODE_PIXELS {
        return fallback(raw_bytes.len(), "pixel_limit_exceeded");
    }

    let Some(_job_guard) = ImageJobGuard::try_acquire() else {
        return fallback(raw_bytes.len(), "concurrency_limit");
    };
    let Ok(decoded) = image::load_from_memory(&raw_bytes) else {
        return fallback(raw_bytes.len(), "decode_failed");
    };
    let img = if let Some(orient) = jpeg_meta.orientation.filter(|&o| (2..=8).contains(&o)) {
        apply_exif_orientation(decoded, orient)
    } else {
        decoded
    };
    let (w, h) = img.dimensions();
    let kind = classify_image(&img);
    let has_real_alpha = kind == ImageKind::GraphicWithAlpha || image_has_non_opaque_alpha(&img);

    let working = if max_edge > 0 && w.max(h) > max_edge {
        let (nw, nh) = if w >= h {
            (
                max_edge,
                ((h as u64 * max_edge as u64) / w.max(1) as u64).max(1) as u32,
            )
        } else {
            (
                ((w as u64 * max_edge as u64) / h.max(1) as u64).max(1) as u32,
                max_edge,
            )
        };
        img.resize_exact(nw, nh, FilterType::Lanczos3)
    } else {
        img
    };
    let (out_w, out_h) = working.dimensions();
    let keep_alpha = has_real_alpha || image_has_non_opaque_alpha(&working);
    let q = jpeg_quality.clamp(52, 92);

    let mut best: Option<(String, Vec<u8>)> = None;
    if keep_alpha {
        // 透明图优先尝试缩放后的 PNG，保留透明通道
        if let Some(png_bytes) = encode_png_best(&working, true) {
            best = Some(("image/png".to_owned(), png_bytes));
        }
    } else {
        // 非透明图（含截图/照片）：比较高质量 JPEG 与无损 PNG，取更小者以突破 64MB 上限同时保持文字清晰
        if let Some(jpg_bytes) = encode_jpeg(&working, q) {
            best = Some(("image/jpeg".to_owned(), jpg_bytes));
        }
        if kind == ImageKind::ScreenshotOrCode && started.elapsed() < MAX_IMAGE_OPT_BUDGET {
            if let Some(png_bytes) = encode_png_best(&working, false) {
                let jpg_len = best.as_ref().map_or(usize::MAX, |(_, b)| b.len());
                if png_bytes.len() < jpg_len {
                    best = Some(("image/png".to_owned(), png_bytes));
                }
            }
        }
    }

    if let Some((out_mime, out_bytes)) = best {
        if out_bytes.len().saturating_mul(100) < raw_bytes.len().saturating_mul(97) {
            let out_b64 = B64.encode(&out_bytes);
            let output_b64_sha256_hex = hex_sha256(out_b64.as_bytes());
            return CachedOptimizedImage {
                sha256_hex: sha256_hex.to_owned(),
                output_b64_sha256_hex,
                kind,
                original_raw_bytes: raw_bytes.len(),
                optimized_raw_bytes: out_bytes.len(),
                output_mime: out_mime,
                output_b64: out_b64,
                was_optimized: true,
                skip_reason: "",
                width: w,
                height: h,
                out_width: out_w,
                out_height: out_h,
                alpha_preserved: keep_alpha,
                exif_orientation: jpeg_meta.orientation,
                color_profile_preserved: false,
                created_at: started,
            };
        }
    }

    fallback(raw_bytes.len(), "not_smaller_kept_original")
}

/// 生成内置高质量合成测试样本（包含细密终端/中文模拟笔画区 + 连续色彩照片渐变区），
/// 供 UI 在不读取任何用户真实文件的情况下一键预览对比智能无损与省流模式效果。
fn build_synthetic_preview_sample_data_url() -> String {
    let (w, h) = (1920u32, 1200u32);
    let mut img = image::RgbaImage::new(w, h);
    let mut rng: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next_u32 = || {
        rng ^= rng >> 12;
        rng ^= rng << 25;
        rng ^= rng >> 27;
        ((rng.wrapping_mul(0x2545_F491_4F6C_DD1D)) >> 32) as u32
    };
    for y in 0..h {
        for x in 0..w {
            let px = if x < w / 2 {
                // 左半区：深色终端代码 + 密集小字号笔画
                let is_stroke = (y % 18) >= 4
                    && (y % 18) <= 13
                    && (x % 10) >= 2
                    && (x % 10) <= 7
                    && (next_u32() % 5 != 0);
                if is_stroke {
                    match (y / 18 + x / 60) % 4 {
                        0 => image::Rgba([242, 107, 29, 255]),
                        1 => image::Rgba([130, 195, 255, 255]),
                        2 => image::Rgba([148, 226, 165, 255]),
                        _ => image::Rgba([238, 240, 246, 255]),
                    }
                } else {
                    image::Rgba([20, 24, 34, 255])
                }
            } else {
                // 右半区：连续照片渐变与细微纹理
                let fx = (x - w / 2) as f32 / (w / 2) as f32;
                let fy = y as f32 / h as f32;
                let wave = ((fx * 15.0).sin() * (fy * 12.0).cos() * 32.0) as i16;
                let grain = (next_u32() % 17) as i16 - 8;
                let r = ((40.0 + fx * 195.0) as i16 + wave + grain).clamp(0, 255) as u8;
                let g = ((52.0 + fy * 175.0) as i16 - wave / 2 + grain).clamp(0, 255) as u8;
                let b = ((215.0 - fx * 110.0) as i16 + wave / 3 + grain).clamp(0, 255) as u8;
                image::Rgba([r, g, b, 255])
            };
            img.put_pixel(x, y, px);
        }
    }
    let mut buf = Vec::new();
    PngEncoder::new_with_quality(&mut buf, CompressionType::Fast, PngFilter::NoFilter)
        .write_image(img.as_raw(), w, h, image::ExtendedColorType::Rgba8)
        .expect("encode preview sample");
    format!("data:image/png;base64,{}", B64.encode(&buf))
}

/// 预览/比较单张图片在指定策略下的优化效果（纯内存临时计算，不修改任何本地文件，不写入日志）。
pub fn preview_image_optimization(
    data_url_opt: Option<&str>,
    policy: &EffectiveTrafficPolicy,
) -> Result<ImageOptimizationPreview, String> {
    let source_url = match data_url_opt.map(str::trim).filter(|s| !s.is_empty()) {
        Some(u) => u.to_owned(),
        None => build_synthetic_preview_sample_data_url(),
    };
    let (mime, b64) =
        parse_data_image_url(&source_url).ok_or_else(|| "无效的 data:image/...;base64 预览图片".to_owned())?;
    let sha = hex_sha256(b64.as_bytes());

    let quality_notice = match policy.mode {
        TrafficMode::Raw => "原始模式不做任何图片改写，100% 透传原图字节。".to_owned(),
        TrafficMode::Smart => {
            "智能模式默认保留原始分辨率与像素，仅执行无损重压缩与重复图会话缓存，文字与代码零模糊。".to_owned()
        }
        TrafficMode::DataSaver => DATA_SAVER_QUALITY_NOTICE.to_owned(),
        TrafficMode::Custom => format!(
            "自定义策略：{}；{}。",
            if policy.allow_resize && policy.max_image_edge > 0 {
                format!("最长边缩放至 {} px", policy.max_image_edge)
            } else {
                "保留原始分辨率".to_owned()
            },
            if policy.allow_lossy {
                format!(
                    "允许有损 JPEG（截图 Q{} / 照片 Q{}）",
                    policy.screenshot_jpeg_quality, policy.photo_jpeg_quality
                )
            } else {
                "仅无损优化".to_owned()
            }
        ),
    };

    if policy.mode == TrafficMode::Raw || !policy.image_optimization {
        let raw_len = (b64.len() * 3) / 4;
        let (w, h) = B64
            .decode(b64.as_bytes())
            .ok()
            .and_then(|bytes| {
                ImageReader::new(Cursor::new(&bytes))
                    .with_guessed_format()
                    .ok()
                    .and_then(|r| r.into_dimensions().ok())
            })
            .unwrap_or((0, 0));
        return Ok(ImageOptimizationPreview {
            mode: policy.mode.as_str().to_owned(),
            image_kind: "untouched".to_owned(),
            original_mime: mime.to_owned(),
            output_mime: mime.to_owned(),
            original_bytes: raw_len,
            optimized_bytes: raw_len,
            saved_bytes: 0,
            saved_pct: 0.0,
            original_width: w,
            original_height: h,
            out_width: w,
            out_height: h,
            was_optimized: false,
            skip_reason: "raw_or_disabled".to_owned(),
            alpha_preserved: true,
            exif_orientation: None,
            color_profile_preserved: true,
            original_data_url: source_url.clone(),
            optimized_data_url: source_url,
            quality_notice,
        });
    }

    let mut preview_budget = MAX_IMAGE_OPT_BUDGET;
    let budget = (policy.mode == TrafficMode::Smart).then_some(&mut preview_budget);
    let res = optimize_single_base64(mime, b64, &sha, policy, budget);
    let saved_bytes = res.original_raw_bytes.saturating_sub(res.optimized_raw_bytes);
    let saved_pct = if res.original_raw_bytes > 0 {
        (saved_bytes as f64 * 100.0) / res.original_raw_bytes as f64
    } else {
        0.0
    };
    let optimized_data_url = if res.was_optimized {
        format!("data:{};base64,{}", res.output_mime, res.output_b64)
    } else {
        source_url.clone()
    };

    Ok(ImageOptimizationPreview {
        mode: policy.mode.as_str().to_owned(),
        image_kind: res.kind.as_str().to_owned(),
        original_mime: mime.to_owned(),
        output_mime: res.output_mime,
        original_bytes: res.original_raw_bytes,
        optimized_bytes: res.optimized_raw_bytes,
        saved_bytes,
        saved_pct,
        original_width: res.width,
        original_height: res.height,
        out_width: res.out_width,
        out_height: res.out_height,
        was_optimized: res.was_optimized,
        skip_reason: res.skip_reason.to_owned(),
        alpha_preserved: res.alpha_preserved,
        exif_orientation: res.exif_orientation,
        color_profile_preserved: res.color_profile_preserved,
        original_data_url: source_url,
        optimized_data_url,
        quality_notice,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proxy::traffic_optimizer::config::{TrafficMode, TrafficOptimizerConfig};
    use image::{Rgba, RgbaImage};
    use serde_json::json;

    fn make_uncompressed_screenshot_png(w: u32, h: u32) -> Vec<u8> {
        let mut img = RgbaImage::from_pixel(w, h, Rgba([24, 28, 36, 255]));
        for row in (40..h.saturating_sub(40)).step_by(24) {
            for x in 60..(w.saturating_sub(120)).min(60 + ((row * 37) % 1200)) {
                let color = if (x / 18 + row / 24) % 5 == 0 {
                    Rgba([242, 107, 29, 255])
                } else {
                    Rgba([226, 232, 240, 255])
                };
                img.put_pixel(x, row, color);
                if row + 1 < h {
                    img.put_pixel(x, row + 1, color);
                }
            }
        }
        let mut out = Vec::new();
        let enc = PngEncoder::new_with_quality(&mut out, CompressionType::Fast, PngFilter::NoFilter);
        enc.write_image(img.as_raw(), w, h, image::ExtendedColorType::Rgba8)
            .unwrap();
        out
    }

    fn make_photo_rgba(w: u32, h: u32) -> RgbaImage {
        let mut img = RgbaImage::new(w, h);
        let mut rng: u64 = 0x1234_5678_9ABC_DEF0;
        for y in 0..h {
            for x in 0..w {
                rng ^= rng >> 12;
                rng ^= rng << 25;
                rng ^= rng >> 27;
                let n = ((rng.wrapping_mul(0x2545_F491_4F6C_DD1D)) >> 56) as i16 % 19;
                let r = ((x * 255 / w.max(1)) as i16 + n).clamp(0, 255) as u8;
                let g = ((y * 255 / h.max(1)) as i16 - n / 2).clamp(0, 255) as u8;
                let b = (220 - (x * 160 / w.max(1)) as i16 + n / 3).clamp(0, 255) as u8;
                img.put_pixel(x, y, Rgba([r, g, b, 255]));
            }
        }
        img
    }

    /// 构造带指定 EXIF Orientation (Tag 0x0112) 的真实 JPEG 字节流
    fn inject_exif_orientation_into_jpeg(jpg: &[u8], orientation: u16) -> Vec<u8> {
        assert_eq!(&jpg[0..2], &[0xFF, 0xD8]);
        // Little-endian TIFF header + IFD0 (1 entry: 0x0112 SHORT count=1 value=orientation)
        let mut tiff = Vec::new();
        tiff.extend_from_slice(b"II");
        tiff.extend_from_slice(&42u16.to_le_bytes());
        tiff.extend_from_slice(&8u32.to_le_bytes());
        tiff.extend_from_slice(&1u16.to_le_bytes());
        tiff.extend_from_slice(&0x0112u16.to_le_bytes());
        tiff.extend_from_slice(&3u16.to_le_bytes());
        tiff.extend_from_slice(&1u32.to_le_bytes());
        tiff.extend_from_slice(&orientation.to_le_bytes());
        tiff.extend_from_slice(&0u16.to_le_bytes());
        tiff.extend_from_slice(&0u32.to_le_bytes());

        let mut app1 = Vec::new();
        app1.extend_from_slice(b"Exif\0\0");
        app1.extend_from_slice(&tiff);
        let seg_len = (app1.len() + 2) as u16;

        let mut out = Vec::with_capacity(jpg.len() + app1.len() + 4);
        out.extend_from_slice(&[0xFF, 0xD8, 0xFF, 0xE1]);
        out.extend_from_slice(&seg_len.to_be_bytes());
        out.extend_from_slice(&app1);
        out.extend_from_slice(&jpg[2..]);
        out
    }

    #[test]
    fn lossless_smart_mode_preserves_original_resolution_and_pixels_exactly() {
        // 2880×1800 小字号中文/终端代码截图：智能模式必须 100% 保留 2880×1800 原分辨率与逐像素无损！
        let png = make_uncompressed_screenshot_png(2880, 1800);
        let orig_img = image::load_from_memory(&png).unwrap().to_rgb8();
        let b64 = B64.encode(&png);
        let data_url = format!("data:image/png;base64,{b64}");

        let cache = ImageOptCache::default();
        let policy = TrafficOptimizerConfig {
            mode: TrafficMode::Smart,
            ..Default::default()
        }
        .effective();
        assert!(!policy.allow_resize);
        assert_eq!(policy.max_image_edge, 0);
        assert!(!policy.allow_lossy);

        let mut body1 = json!({
            "model": "gpt-5.3-codex",
            "input": [{
                "type": "message",
                "role": "user",
                "content": [{ "type": "input_image", "image_url": data_url }]
            }]
        });
        let r1 = cache.inspect_and_optimize_body(&mut body1, "acct1:ep1:sess1", &policy);
        assert_eq!(r1.image_count, 1);
        assert_eq!(r1.duplicate_image_count, 0);
        assert_eq!(r1.cache_hits, 0);
        assert_eq!(r1.compressed_count, 1);
        assert!(r1.optimized_image_bytes < r1.raw_image_bytes);

        // 解码优化后的图并核对分辨率与逐像素 RGB 完全一致（100% 无损，绝不缩到 2048！）
        let out_url = body1["input"][0]["content"][0]["image_url"].as_str().unwrap();
        let (out_mime, out_b64) = parse_data_image_url(out_url).unwrap();
        assert_eq!(out_mime, "image/png");
        let out_img = image::load_from_memory(&B64.decode(out_b64).unwrap())
            .unwrap()
            .to_rgb8();
        assert_eq!(out_img.dimensions(), (2880, 1800));
        assert_eq!(out_img.as_raw(), orig_img.as_raw(), "Smart mode must be 100% pixel-identical RGB lossless");

        // 同账号+同端点+同会话 Turn 2 命中 4 维缓存
        let mut body2 = json!({
            "model": "gpt-5.3-codex",
            "input": [{
                "type": "message",
                "role": "user",
                "content": [{ "type": "input_image", "image_url": format!("data:image/png;base64,{b64}") }]
            }]
        });
        let r2 = cache.inspect_and_optimize_body(&mut body2, "acct1:ep1:sess1", &policy);
        assert_eq!(r2.duplicate_image_count, 1);
        assert_eq!(r2.cache_hits, 1);
        assert_eq!(r2.optimized_image_bytes, r1.optimized_image_bytes);

        // 不同会话（或不同账号/端点）不能命中上一个会话的 4 维缓存
        let mut body3 = json!({
            "model": "gpt-5.3-codex",
            "input": [{
                "type": "message",
                "role": "user",
                "content": [{ "type": "input_image", "image_url": format!("data:image/png;base64,{b64}") }]
            }]
        });
        let r3 = cache.inspect_and_optimize_body(&mut body3, "acct1:ep1:sess2", &policy);
        assert_eq!(r3.duplicate_image_count, 0);
        assert_eq!(r3.cache_hits, 0, "4D cache must isolate different sessions");
    }

    #[test]
    fn resize_and_lossy_are_independently_controlled() {
        let photo = make_photo_rgba(2200, 1400);
        let mut png = Vec::new();
        PngEncoder::new_with_quality(&mut png, CompressionType::Fast, PngFilter::NoFilter)
            .write_image(photo.as_raw(), 2200, 1400, image::ExtendedColorType::Rgba8)
            .unwrap();
        let data_url = format!("data:image/png;base64,{}", B64.encode(&png));

        // A: 仅开缩放 (1200px)，关闭 JPEG 有损 -> 缩小到 1200px 但仍输出无损 PNG
        let p_resize_only = TrafficOptimizerConfig {
            mode: TrafficMode::Custom,
            allow_resize: true,
            max_image_edge: 1200,
            allow_lossy_compression: false,
            ..Default::default()
        }
        .effective();
        let prev_a = preview_image_optimization(Some(&data_url), &p_resize_only).unwrap();
        assert_eq!(prev_a.output_mime, "image/png");
        assert_eq!(prev_a.out_width, 1200);

        // B: 关闭缩放，仅开有损 JPEG -> 保留 2200×1400 原分辨率但转为 JPEG
        let p_lossy_only = TrafficOptimizerConfig {
            mode: TrafficMode::Custom,
            allow_resize: false,
            max_image_edge: 1200,
            allow_lossy_compression: true,
            jpeg_quality: 80,
            ..Default::default()
        }
        .effective();
        let prev_b = preview_image_optimization(Some(&data_url), &p_lossy_only).unwrap();
        assert_eq!(prev_b.output_mime, "image/jpeg");
        assert_eq!((prev_b.out_width, prev_b.out_height), (2200, 1400));
        assert!(prev_b.optimized_bytes < prev_b.original_bytes);
    }

    #[test]
    fn transparent_alpha_png_preserves_alpha_even_in_datasaver() {
        let mut img = RgbaImage::from_pixel(1200, 900, Rgba([0, 0, 0, 0]));
        for y in 100..800 {
            for x in 100..1100 {
                img.put_pixel(x, y, Rgba([242, 107, 29, 128]));
            }
        }
        let mut png = Vec::new();
        PngEncoder::new_with_quality(&mut png, CompressionType::Fast, PngFilter::NoFilter)
            .write_image(img.as_raw(), 1200, 900, image::ExtendedColorType::Rgba8)
            .unwrap();
        let data_url = format!("data:image/png;base64,{}", B64.encode(&png));

        let ds = TrafficOptimizerConfig {
            mode: TrafficMode::DataSaver,
            ..Default::default()
        }
        .effective();
        let prev = preview_image_optimization(Some(&data_url), &ds).unwrap();
        assert_eq!(prev.output_mime, "image/png", "transparent PNG must never be flattened to JPEG");
        assert!(prev.alpha_preserved);
        let (_, out_b64) = parse_data_image_url(&prev.optimized_data_url).unwrap();
        let out_img = image::load_from_memory(&B64.decode(out_b64).unwrap())
            .unwrap()
            .to_rgba8();
        assert_eq!(out_img.get_pixel(10, 10).0[3], 0, "transparent background must stay alpha=0");
        assert_eq!(out_img.get_pixel(500, 500).0[3], 128, "semi-transparent alpha must survive");
    }

    #[test]
    fn jpeg_exif_orientation_and_already_compressed_jpeg_are_handled_safely() {
        // 制作一张 2200×1200 横图 + EXIF Orientation=6（顺时针旋转 90° 后应为 1200×2200 竖图）
        let photo = DynamicImage::ImageRgba8(make_photo_rgba(2200, 1200));
        let raw_jpg = encode_jpeg(&photo, 95).unwrap();
        let oriented_jpg = inject_exif_orientation_into_jpeg(&raw_jpg, 6);
        assert_eq!(parse_jpeg_exif_orientation(&oriented_jpg), Some(6));
        let data_url = format!("data:image/jpeg;base64,{}", B64.encode(&oriented_jpg));

        // 1. Smart 模式：不重编码已压缩 JPEG，完整保留原字节与 EXIF 方向
        let smart = TrafficOptimizerConfig {
            mode: TrafficMode::Smart,
            ..Default::default()
        }
        .effective();
        let prev_smart = preview_image_optimization(Some(&data_url), &smart).unwrap();
        assert!(!prev_smart.was_optimized);
        assert_eq!(prev_smart.exif_orientation, Some(6));
        assert_eq!(prev_smart.optimized_data_url, data_url);

        // 2. DataSaver 模式：烘焙 Orientation=6 并等比缩放到长边 1568 -> 输出竖图 (out_h == 1568, out_w < out_h)！
        let ds = TrafficOptimizerConfig {
            mode: TrafficMode::DataSaver,
            ..Default::default()
        }
        .effective();
        let prev_ds = preview_image_optimization(Some(&data_url), &ds).unwrap();
        assert!(prev_ds.was_optimized);
        assert_eq!(prev_ds.out_height, 1568);
        assert!(
            prev_ds.out_width < prev_ds.out_height,
            "Orientation=6 landscape JPEG must become upright portrait after baking EXIF: {}x{}",
            prev_ds.out_width,
            prev_ds.out_height
        );
        assert!(prev_ds.optimized_bytes < prev_ds.original_bytes);

        // 3. 已压缩的小体积 JPEG (<=256 KiB) 在允许有损但不缩放时不二次有损重压
        let small_photo = DynamicImage::ImageRgba8(make_photo_rgba(800, 600));
        let small_jpg = encode_jpeg(&small_photo, 75).unwrap();
        assert!(small_jpg.len() < 256 * 1024);
        let small_url = format!("data:image/jpeg;base64,{}", B64.encode(&small_jpg));
        let lossy_no_resize = TrafficOptimizerConfig {
            mode: TrafficMode::Custom,
            allow_resize: false,
            allow_lossy_compression: true,
            ..Default::default()
        }
        .effective();
        let prev_small = preview_image_optimization(Some(&small_url), &lossy_no_resize).unwrap();
        assert!(!prev_small.was_optimized, "already-compressed JPEG must not suffer double-lossy re-encoding");
    }

    fn build_png_chunk(kind: &[u8; 4], data: &[u8]) -> Vec<u8> {
        let mut crc = flate2::Crc::new();
        crc.update(kind);
        crc.update(data);
        let mut out = Vec::with_capacity(12 + data.len());
        out.extend_from_slice(&(data.len() as u32).to_be_bytes());
        out.extend_from_slice(kind);
        out.extend_from_slice(data);
        out.extend_from_slice(&crc.sum().to_be_bytes());
        out
    }

    #[test]
    fn non_srgb_icc_apng_and_unsupported_formats_stay_untouched() {
        let smart = TrafficOptimizerConfig::default().effective();
        let ds = TrafficOptimizerConfig {
            mode: TrafficMode::DataSaver,
            ..Default::default()
        }
        .effective();

        // 1. 携带 Display P3 iCCP 色彩配置文件的 PNG：必须原样保留，避免广色域色偏
        let base_png = make_uncompressed_screenshot_png(1200, 800);
        let mut p3_png = Vec::with_capacity(base_png.len() + 64);
        // PNG sig (8) + IHDR chunk (4 len + 4 type + 13 data + 4 crc = 25) = 33 bytes
        p3_png.extend_from_slice(&base_png[..33]);
        let mut iccp_data = b"Display P3\0\0".to_vec();
        iccp_data.extend_from_slice(&[0x78, 0x9C, 0x03, 0x00, 0x00, 0x00, 0x00, 0x01]);
        p3_png.extend_from_slice(&build_png_chunk(b"iCCP", &iccp_data));
        p3_png.extend_from_slice(&base_png[33..]);
        let p3_url = format!("data:image/png;base64,{}", B64.encode(&p3_png));
        let prev_p3 = preview_image_optimization(Some(&p3_url), &ds).unwrap();
        assert!(!prev_p3.was_optimized);
        assert_eq!(prev_p3.skip_reason, "icc_profile_preserved");
        assert!(prev_p3.color_profile_preserved);
        assert_eq!(prev_p3.optimized_data_url, p3_url);

        // 2. 携带 acTL 块的动图 APNG：必须原样保留，禁止拍平动画
        let mut apng = Vec::with_capacity(base_png.len() + 32);
        apng.extend_from_slice(&base_png[..33]);
        apng.extend_from_slice(&build_png_chunk(b"acTL", &[0, 0, 0, 2, 0, 0, 0, 0]));
        apng.extend_from_slice(&base_png[33..]);
        let apng_url = format!("data:image/png;base64,{}", B64.encode(&apng));
        let prev_apng = preview_image_optimization(Some(&apng_url), &smart).unwrap();
        assert!(!prev_apng.was_optimized);
        assert_eq!(prev_apng.skip_reason, "animated_png_preserved");

        // 3. WebP / SVG / GIF 等不安全重编码格式保持原样
        let svg_url = format!(
            "data:image/svg+xml;base64,{}",
            B64.encode("<svg xmlns='http://www.w3.org/2000/svg' width='100' height='100'></svg>")
        );
        let prev_svg = preview_image_optimization(Some(&svg_url), &ds).unwrap();
        assert!(!prev_svg.was_optimized);
        assert_eq!(prev_svg.skip_reason, "unsupported_format_preserved");
        assert_eq!(prev_svg.optimized_data_url, svg_url);
    }

    #[test]
    fn huge_image_corrupt_stream_cache_expiry_and_memory_pressure_all_forward_cleanly() {
        let ds = TrafficOptimizerConfig {
            mode: TrafficMode::DataSaver,
            ..Default::default()
        }
        .effective();

        // 1. 合法 IHDR/tEXt/IDAT/IEND 结构的 10000×5000 (50 MP > 40 MP) PNG：解码前即被像素上限拦截，原样安全透传，绝不 OOM
        let mut ihdr = Vec::with_capacity(13);
        ihdr.extend_from_slice(&10_000u32.to_be_bytes());
        ihdr.extend_from_slice(&5_000u32.to_be_bytes());
        ihdr.extend_from_slice(&[8, 2, 0, 0, 0]);
        let mut text_payload = b"Comment\0".to_vec();
        text_payload.extend(std::iter::repeat_n(b'x', 30 * 1024));
        let mut fake_50mp_png = Vec::with_capacity(32 * 1024);
        fake_50mp_png.extend_from_slice(b"\x89PNG\r\n\x1a\n");
        fake_50mp_png.extend_from_slice(&build_png_chunk(b"IHDR", &ihdr));
        fake_50mp_png.extend_from_slice(&build_png_chunk(b"tEXt", &text_payload));
        fake_50mp_png.extend_from_slice(&build_png_chunk(b"IDAT", &[0x78, 0x9C, 0x03, 0x00, 0x00, 0x00, 0x00, 0x01]));
        fake_50mp_png.extend_from_slice(&build_png_chunk(b"IEND", &[]));
        let huge_url = format!("data:image/png;base64,{}", B64.encode(&fake_50mp_png));
        let prev_huge = preview_image_optimization(Some(&huge_url), &ds).unwrap();
        assert!(!prev_huge.was_optimized);
        assert_eq!(prev_huge.skip_reason, "pixel_limit_exceeded");
        assert_eq!(prev_huge.optimized_data_url, huge_url);

        // 2. 损坏的图片字节流：安全保留原样不崩溃不删图
        let corrupt_url = format!("data:image/png;base64,{}", B64.encode(vec![0xAB; 40_000]));
        let mut corrupt_body = json!({
            "input": [{"role": "user", "content": [{"type": "input_image", "image_url": corrupt_url.clone()}]}]
        });
        let cache_c = ImageOptCache::default();
        let rc = cache_c.inspect_and_optimize_body(&mut corrupt_body, "s:c", &ds);
        assert_eq!(rc.image_count, 1);
        assert_eq!(rc.compressed_count, 0);
        assert_eq!(
            corrupt_body["input"][0]["content"][0]["image_url"].as_str(),
            Some(corrupt_url.as_str()),
            "corrupted image must never be deleted or panic"
        );

        // 3. 缓存过期与内存压力淘汰
        let png1 = make_uncompressed_screenshot_png(1200, 800);
        let png2 = make_uncompressed_screenshot_png(1220, 800);
        let url1 = format!("data:image/png;base64,{}", B64.encode(&png1));
        let url2 = format!("data:image/png;base64,{}", B64.encode(&png2));
        let smart = TrafficOptimizerConfig::default().effective();

        // 极短 TTL (15ms) 验证过期重新计算
        let exp_cache = ImageOptCache::with_limits(8, 16 * 1024 * 1024, Duration::from_millis(15));
        let mut b1 = json!({"input":[{"role":"user","content":[{"type":"input_image","image_url":url1.clone()}]}]});
        let _ = exp_cache.inspect_and_optimize_body(&mut b1, "s:ttl", &smart);
        std::thread::sleep(Duration::from_millis(30));
        let mut b2 = json!({"input":[{"role":"user","content":[{"type":"input_image","image_url":url1.clone()}]}]});
        let r_after_exp = exp_cache.inspect_and_optimize_body(&mut b2, "s:ttl", &smart);
        assert_eq!(r_after_exp.cache_hits, 0, "expired cache entry must not be reused");

        // 极小容量 (max_entries = 1) 模拟内存压力：写入第 2 张图自动淘汰第 1 张，不报错且容量严格受控
        let tight_cache = ImageOptCache::with_limits(1, 16 * 1024 * 1024, Duration::from_secs(60));
        let mut t1 = json!({"input":[{"role":"user","content":[{"type":"input_image","image_url":url1}]}]});
        let mut t2 = json!({"input":[{"role":"user","content":[{"type":"input_image","image_url":url2}]}]});
        let _ = tight_cache.inspect_and_optimize_body(&mut t1, "s:mem", &smart);
        let _ = tight_cache.inspect_and_optimize_body(&mut t2, "s:mem", &smart);
        assert!(tight_cache.metrics().entries <= 1, "cache must enforce strict entry/memory cap");
    }

    #[test]
    fn raw_mode_measures_without_mutating_body() {
        let png = make_uncompressed_screenshot_png(2560, 1440);
        let b64 = B64.encode(&png);
        let data_url = format!("data:image/png;base64,{b64}");

        let cache = ImageOptCache::default();
        let policy = TrafficOptimizerConfig {
            mode: TrafficMode::Raw,
            ..Default::default()
        }
        .effective();

        let mut body = json!({
            "input": [{
                "type": "message",
                "role": "user",
                "content": [{ "type": "input_image", "image_url": data_url.clone() }]
            }]
        });
        let r = cache.inspect_and_optimize_body(&mut body, "p:s", &policy);
        assert_eq!(r.image_count, 1);
        assert_eq!(r.compressed_count, 0);
        assert_eq!(
            body["input"][0]["content"][0]["image_url"].as_str(),
            Some(data_url.as_str())
        );
    }
}
