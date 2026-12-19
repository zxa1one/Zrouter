use super::{
    config::{BodyCompressionMode, TrafficAlertThresholds, TrafficMode, TrafficOptimizerConfig},
    TrafficOptimizer,
};
use crate::{
    app_config::AppType,
    database::Database,
    provider::{Provider, ProviderMeta},
    proxy::{server::ProxyServer, types::ProxyConfig},
};
use axum::{
    body::to_bytes,
    extract::Request,
    http::{header, StatusCode},
    response::IntoResponse,
    routing::any,
    Router,
};
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use futures::StreamExt;
use image::{
    codecs::png::{CompressionType, FilterType as PngFilter, PngEncoder},
    ColorType, ImageEncoder, Rgba, RgbaImage,
};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    io::Read,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::sync::Mutex;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MockUpstreamMode {
    /// 支持 previous_response_id + store + zstd/gzip（如 OpenAI 官方 Responses 及标准兼容网关）
    StatefulResponses,
    /// 不支持 previous_response_id/store，但支持同源 /v1/files + file_id + zstd/gzip
    FilesApiStateless,
    /// 普通无状态中转站：不支持增量、不支持 Files API，但支持 zstd/gzip 请求体压缩
    StatelessRelay,
    /// 最严苛无状态中转站：不支持增量、不支持 Files API、且拒收 Content-Encoding: zstd/gzip
    StatelessRejectEncoding,
    /// 支持增量但拒收 Content-Encoding（专门验证多层回退协同）
    StatefulRejectEncoding,
    /// 模拟第 1 跳返回 503，用于测试大请求重试保护
    Flaky503,
    /// 模拟真实第三方逆向网关（如 Cloudflare 后端）：Turn 1 接受 gzip + store:true 返回 200，
    /// 但收到 previous_response_id 时后端直接崩掉，返回 HTTP 502 Cloudflare HTML（不含 JSON 与关键字）。
    Cloudflare502OnIncremental,
}

#[derive(Default)]
struct MockUpstreamStats {
    /// 上游在解压前实际从 HTTP 线缆收到的请求体总字节数（含 /v1/responses、/v1/files 和所有重试）
    total_wire_bytes_received: AtomicU64,
    /// 其中来自 /v1/files 上传的字节数
    files_upload_wire_bytes: AtomicU64,
    /// 收到的 /v1/files 真实上传 HTTP 次数
    files_http_calls: AtomicUsize,
    /// 收到的 /v1/responses 总 HTTP 次数（含回退/重试）
    responses_http_calls: AtomicUsize,
    /// 成功完成的轮次数
    completed_turns: AtomicUsize,
    /// 使用了 previous_response_id 的轮次数
    incremental_turns: AtomicUsize,
    /// 使用了 file_id 的图片引用总数
    file_id_refs_total: AtomicUsize,
    /// 通过 image::load_from_memory 校验可正常解码的图片实例总数（累计全部轮次）
    verified_decodable_images_total: AtomicUsize,
    /// 逐轮校验图片顺序不一致的次数（验收必须严格为 0）
    image_order_mismatches: AtomicUsize,
    /// 逐轮在重建上下文中完整保留的 tool call + tool result 配对计数
    verified_tool_results_total: AtomicUsize,
    /// 最后一轮上游还原得到的完整历史用户轮数
    last_turn_reconstructed_user_turns: AtomicUsize,
    /// 最后一轮上游可用的有效图片总数
    last_turn_available_images: AtomicUsize,
    /// 收到 gzip/zstd 压缩请求的次数
    compressed_requests_seen: AtomicUsize,
}

struct MockUpstreamState {
    mode: MockUpstreamMode,
    stats: Arc<MockUpstreamStats>,
    /// response_id -> 该响应结束时累计的完整上下文 item（含用户消息与助手回复）
    stored_histories: Mutex<HashMap<String, Vec<Value>>>,
    /// file_id -> 校验通过的原始图片尺寸 (w, h)
    uploaded_files: Mutex<HashMap<String, (u32, u32)>>,
    /// 已经验证过合法解码的 data URL 哈希集合，避免 100 轮基准重复 PNG 解码耗时拖慢模拟上游本身
    verified_data_hashes: Mutex<HashMap<String, (u32, u32)>>,
    next_id: AtomicU64,
    flaky_failures_left: AtomicUsize,
}

impl MockUpstreamState {
    fn new(mode: MockUpstreamMode, flaky_failures: usize) -> Arc<Self> {
        Arc::new(Self {
            mode,
            stats: Arc::new(MockUpstreamStats::default()),
            stored_histories: Mutex::new(HashMap::new()),
            uploaded_files: Mutex::new(HashMap::new()),
            verified_data_hashes: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            flaky_failures_left: AtomicUsize::new(flaky_failures),
        })
    }
}

async fn spawn_mock_upstream(
    mode: MockUpstreamMode,
    flaky_failures: usize,
) -> (String, Arc<MockUpstreamStats>, tokio::task::JoinHandle<()>) {
    let state = MockUpstreamState::new(mode, flaky_failures);
    let stats = state.stats.clone();
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("bind mock upstream");
    let addr = listener.local_addr().expect("mock addr");

    let app = Router::new().fallback(any({
        let state = state.clone();
        move |req: Request| {
            let state = state.clone();
            async move { handle_mock_upstream(state, req).await }
        }
    }));

    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}/v1"), stats, handle)
}

async fn handle_mock_upstream(
    state: Arc<MockUpstreamState>,
    req: Request,
) -> axum::response::Response {
    let (parts, body) = req.into_parts();
    let path = parts.uri.path().to_owned();
    let raw_bytes = match to_bytes(body, 200 * 1024 * 1024).await {
        Ok(b) => b,
        Err(e) => {
            return (StatusCode::BAD_REQUEST, format!("body read error: {e}")).into_response();
        }
    };

    // 真实记录未解压前的 HTTP 线缆请求体字节
    state
        .stats
        .total_wire_bytes_received
        .fetch_add(raw_bytes.len() as u64, Ordering::Relaxed);

    if path.ends_with("/files") {
        state
            .stats
            .files_upload_wire_bytes
            .fetch_add(raw_bytes.len() as u64, Ordering::Relaxed);
        state
            .stats
            .files_http_calls
            .fetch_add(1, Ordering::Relaxed);
        if state.mode != MockUpstreamMode::FilesApiStateless {
            return (
                StatusCode::NOT_FOUND,
                [(header::CONTENT_TYPE, "application/json")],
                json!({"error":{"message":"files endpoint not supported"}}).to_string(),
            )
                .into_response();
        }
        // 从 multipart body 提取上传的图片字节并用 image::load_from_memory 校验完整性
        let Some(img_bytes) = extract_multipart_file_bytes(&raw_bytes) else {
            return (
                StatusCode::BAD_REQUEST,
                json!({"error":{"message":"missing multipart file"}}).to_string(),
            )
                .into_response();
        };
        let Ok(decoded) = image::load_from_memory(img_bytes) else {
            return (
                StatusCode::BAD_REQUEST,
                json!({"error":{"message":"uploaded file is not a valid image"}}).to_string(),
            )
                .into_response();
        };
        let id = format!(
            "file-mock-{}",
            state.next_id.fetch_add(1, Ordering::Relaxed)
        );
        state
            .uploaded_files
            .lock()
            .await
            .insert(id.clone(), (decoded.width(), decoded.height()));
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            json!({"id": id, "object": "file", "purpose": "vision"}).to_string(),
        )
            .into_response();
    }

    state
        .stats
        .responses_http_calls
        .fetch_add(1, Ordering::Relaxed);

    if state.mode == MockUpstreamMode::Flaky503 {
        let prev = state.flaky_failures_left.load(Ordering::SeqCst);
        if prev > 0
            && state
                .flaky_failures_left
                .compare_exchange(prev, prev - 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                [(header::CONTENT_TYPE, "application/json")],
                json!({"error":{"message":"upstream temporary overload"}}).to_string(),
            )
                .into_response();
        }
    }

    // 处理 Content-Encoding
    let content_encoding = parts
        .headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();

    let decoded_body: Vec<u8> = if content_encoding.contains("zstd")
        || content_encoding.contains("gzip")
    {
        state
            .stats
            .compressed_requests_seen
            .fetch_add(1, Ordering::Relaxed);
        if matches!(
            state.mode,
            MockUpstreamMode::StatelessRejectEncoding | MockUpstreamMode::StatefulRejectEncoding
        ) {
            return (
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                [(header::CONTENT_TYPE, "application/json")],
                json!({"error":{"message":"unsupported content-encoding header"}}).to_string(),
            )
                .into_response();
        }
        if content_encoding.contains("zstd") {
            match zstd::stream::decode_all(raw_bytes.as_ref()) {
                Ok(v) => v,
                Err(e) => {
                    return (
                        StatusCode::BAD_REQUEST,
                        json!({"error":{"message": format!("bad zstd: {e}")}}).to_string(),
                    )
                        .into_response();
                }
            }
        } else {
            let mut dec = flate2::read::GzDecoder::new(raw_bytes.as_ref());
            let mut out = Vec::new();
            if let Err(e) = dec.read_to_end(&mut out) {
                return (
                    StatusCode::BAD_REQUEST,
                    json!({"error":{"message": format!("bad gzip: {e}")}}).to_string(),
                )
                    .into_response();
            }
            out
        }
    } else {
        raw_bytes.to_vec()
    };

    let payload: Value = match serde_json::from_slice(&decoded_body) {
        Ok(v) => v,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                json!({"error":{"message": format!("invalid json: {e}")}}).to_string(),
            )
                .into_response();
        }
    };

    // 检查是否请求了 previous_response_id 或 store: true
    let prev_id = payload
        .get("previous_response_id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let store_true = payload.get("store") == Some(&Value::Bool(true));

    if prev_id.is_some() && state.mode == MockUpstreamMode::Cloudflare502OnIncremental {
        return (
            StatusCode::BAD_GATEWAY,
            [(header::CONTENT_TYPE, "text/html; charset=UTF-8")],
            "<!DOCTYPE html><html><head><title>relay.example | 502: Bad gateway</title></head><body><h1>Bad gateway</h1><span>Error code 502</span></body></html>",
        )
            .into_response();
    }

    let supports_stateful = matches!(
        state.mode,
        MockUpstreamMode::StatefulResponses
            | MockUpstreamMode::StatefulRejectEncoding
            | MockUpstreamMode::Flaky503
    );

    if prev_id.is_some() && !supports_stateful {
        return (
            StatusCode::BAD_REQUEST,
            [(header::CONTENT_TYPE, "application/json")],
            json!({"error":{"message":"previous_response_id is not supported by this upstream"}})
                .to_string(),
        )
            .into_response();
    }
    if store_true
        && !supports_stateful
        && state.mode != MockUpstreamMode::Cloudflare502OnIncremental
    {
        return (
            StatusCode::BAD_REQUEST,
            [(header::CONTENT_TYPE, "application/json")],
            json!({"error":{"message":"store=true is not supported on stateless gateway"}})
                .to_string(),
        )
            .into_response();
    }

    let current_input = payload
        .get("input")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    // 重建完整历史上下文
    let mut reconstructed = Vec::new();
    if let Some(pid) = prev_id {
        let guard = state.stored_histories.lock().await;
        let Some(prior) = guard.get(&pid) else {
            return (
                StatusCode::BAD_REQUEST,
                [(header::CONTENT_TYPE, "application/json")],
                json!({"error":{"message": format!("previous_response_id {pid} not found")}})
                    .to_string(),
            )
                .into_response();
        };
        reconstructed.extend(prior.iter().cloned());
        state
            .stats
            .incremental_turns
            .fetch_add(1, Ordering::Relaxed);
    }
    reconstructed.extend(current_input);

    // 验证重建后完整上下文中的每一张图片都真实存在、顺序完整且可解码，同时校验工具调用结果完整保留
    let mut turn_images = 0usize;
    let mut turn_user_msgs = 0usize;
    let mut turn_tool_calls = std::collections::HashSet::new();
    let mut turn_tool_outputs = 0usize;
    let mut seen_slot_tags: Vec<usize> = Vec::new();
    for item in &reconstructed {
        if item.get("role").and_then(Value::as_str) == Some("user") {
            turn_user_msgs += 1;
        }
        if item.get("type").and_then(Value::as_str) == Some("function_call") {
            if let Some(cid) = item.get("call_id").and_then(Value::as_str) {
                turn_tool_calls.insert(cid.to_owned());
            }
        }
        if item.get("type").and_then(Value::as_str) == Some("function_call_output") {
            if let Some(cid) = item.get("call_id").and_then(Value::as_str) {
                if turn_tool_calls.contains(cid) {
                    turn_tool_outputs += 1;
                }
            }
        }
        let Some(blocks) = item.get("content").and_then(Value::as_array) else {
            continue;
        };
        let mut last_slot_tag: Option<usize> = None;
        for block in blocks {
            if block.get("type").and_then(Value::as_str) == Some("input_text") {
                if let Some(txt) = block.get("text").and_then(Value::as_str) {
                    if let Some(rest) = txt.strip_prefix("[img-slot-") {
                        if let Some(num) = rest.strip_suffix(']').and_then(|s| s.parse::<usize>().ok()) {
                            last_slot_tag = Some(num);
                        }
                    }
                }
                continue;
            }
            if block.get("type").and_then(Value::as_str) != Some("input_image") {
                continue;
            }
            if let Some(slot) = last_slot_tag.take() {
                seen_slot_tags.push(slot);
            }
            if let Some(fid) = block.get("file_id").and_then(Value::as_str) {
                if state.mode != MockUpstreamMode::FilesApiStateless {
                    return (
                        StatusCode::BAD_REQUEST,
                        [(header::CONTENT_TYPE, "application/json")],
                        json!({"error":{"message":"file_id is not supported"}}).to_string(),
                    )
                        .into_response();
                }
                let ok = state.uploaded_files.lock().await.contains_key(fid);
                if !ok {
                    return (
                        StatusCode::BAD_REQUEST,
                        [(header::CONTENT_TYPE, "application/json")],
                        json!({"error":{"message": format!("unknown file_id: {fid}")}}).to_string(),
                    )
                        .into_response();
                }
                state
                    .stats
                    .file_id_refs_total
                    .fetch_add(1, Ordering::Relaxed);
                turn_images += 1;
            } else if let Some(url) = block.get("image_url").and_then(Value::as_str) {
                if !verify_data_url_image(&state, url).await {
                    return (
                        StatusCode::BAD_REQUEST,
                        [(header::CONTENT_TYPE, "application/json")],
                        json!({"error":{"message":"corrupted inline image"}}).to_string(),
                    )
                        .into_response();
                }
                turn_images += 1;
            }
        }
    }

    // 校验带 slot 标记的图片是否严格按 1..=N 顺序完整存在
    if !seen_slot_tags.is_empty() {
        let expected: Vec<usize> = (1..=seen_slot_tags.len()).collect();
        if seen_slot_tags != expected {
            state
                .stats
                .image_order_mismatches
                .fetch_add(1, Ordering::Relaxed);
        }
    }
    state
        .stats
        .verified_tool_results_total
        .fetch_add(turn_tool_outputs, Ordering::Relaxed);

    state
        .stats
        .verified_decodable_images_total
        .fetch_add(turn_images, Ordering::Relaxed);
    state
        .stats
        .last_turn_available_images
        .store(turn_images, Ordering::Relaxed);
    state
        .stats
        .last_turn_reconstructed_user_turns
        .store(turn_user_msgs, Ordering::Relaxed);
    let turn_seq = state.stats.completed_turns.fetch_add(1, Ordering::Relaxed) + 1;

    let resp_id = format!(
        "resp_mock_{}",
        state.next_id.fetch_add(1, Ordering::Relaxed)
    );
    let assistant_text = format!(
        "ok turn={turn_seq} images={turn_images} history_turns={turn_user_msgs}"
    );
    let assistant_output_item = json!({
        "type": "message",
        "role": "assistant",
        "content": [{"type": "output_text", "text": assistant_text}]
    });

    if supports_stateful {
        let mut next_history = reconstructed;
        next_history.push(assistant_output_item.clone());
        state
            .stored_histories
            .lock()
            .await
            .insert(resp_id.clone(), next_history);
    }

    let model = payload
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("gpt-5.3-codex");
    let resp_obj = json!({
        "id": resp_id,
        "object": "response",
        "status": "completed",
        "model": model,
        "output": [assistant_output_item],
        "usage": {
            "input_tokens": 1200 + turn_seq * 10,
            "output_tokens": 32,
            "total_tokens": 1232 + turn_seq * 10
        }
    });

    if payload.get("stream") == Some(&Value::Bool(true)) {
        let sse = format!(
            "event: response.created\ndata: {}\n\nevent: response.output_text.delta\ndata: {}\n\nevent: response.completed\ndata: {}\n\n",
            json!({"type":"response.created","response":{"id":resp_id,"status":"in_progress","model":model}}),
            json!({"type":"response.output_text.delta","delta":assistant_text}),
            json!({"type":"response.completed","response":resp_obj}),
        );
        (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/event-stream")],
            sse,
        )
            .into_response()
    } else {
        (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            resp_obj.to_string(),
        )
            .into_response()
    }
}

async fn verify_data_url_image(state: &MockUpstreamState, data_url: &str) -> bool {
    use sha2::{Digest, Sha256};
    let Some(comma) = data_url.find(',') else {
        return false;
    };
    let b64 = &data_url[comma + 1..];
    let hash = format!("{:x}", Sha256::digest(b64.as_bytes()));
    if state.verified_data_hashes.lock().await.contains_key(&hash) {
        return true;
    }
    let Ok(bytes) = B64.decode(b64) else {
        return false;
    };
    let Ok(img) = image::load_from_memory(&bytes) else {
        return false;
    };
    let dims = (img.width(), img.height());
    if dims.0 == 0 || dims.1 == 0 {
        return false;
    }
    state.verified_data_hashes.lock().await.insert(hash, dims);
    true
}

fn extract_multipart_file_bytes(raw: &[u8]) -> Option<&[u8]> {
    // 找 `name="file"` 之后的第一个 `\r\n\r\n`，一直到下一个 `\r\n--`
    let marker = b"name=\"file\"";
    let start_pos = raw
        .windows(marker.len())
        .position(|w| w == marker)?;
    let rest = &raw[start_pos..];
    let header_end = rest.windows(4).position(|w| w == b"\r\n\r\n")?;
    let body_start = &rest[header_end + 4..];
    let body_end = body_start.windows(4).position(|w| w == b"\r\n--")?;
    Some(&body_start[..body_end])
}

async fn start_test_proxy(
    upstream_base_url: &str,
    config: TrafficOptimizerConfig,
    provider_id: &str,
) -> (
    ProxyServer,
    Arc<Database>,
    Arc<TrafficOptimizer>,
    String,
) {
    let db = Arc::new(Database::memory().expect("memory db"));
    let mut provider = Provider::with_id(
        provider_id.to_owned(),
        format!("Mock {provider_id}"),
        json!({
            "base_url": upstream_base_url,
            "auth": { "OPENAI_API_KEY": "sk-mock-traffic-key" },
        }),
        None,
    );
    provider.meta = Some(ProviderMeta::default());
    db.save_provider(&AppType::Codex, &provider)
        .expect("save provider");
    db.set_current_provider(&AppType::Codex, &provider.id)
        .expect("set current");

    let optimizer = TrafficOptimizer::new_isolated(config);
    let proxy = ProxyServer::new(
        ProxyConfig {
            listen_port: 0,
            ..ProxyConfig::default()
        },
        db.clone(),
        None,
    )
    .with_traffic_optimizer(optimizer.clone());
    let info = proxy.start().await.expect("start proxy");
    let proxy_url = format!("http://{}:{}/v1/responses", info.address, info.port);
    (proxy, db, optimizer, proxy_url)
}

/// 生成一张逼真的小型 PNG 截图（用于快速 E2E 测试，含文字笔画与不透明 Alpha）
fn make_small_test_png(seed: u32, w: u32, h: u32) -> String {
    let mut img = RgbaImage::new(w, h);
    let bg = Rgba([24, 28, 38, 255]);
    for (x, y, px) in img.enumerate_pixels_mut() {
        let mut p = bg;
        if x < w / 5 {
            p = Rgba([32, 37, 50, 255]);
        } else if (y / 14 + seed) % 3 == 0 && x % 9 < 6 && x > w / 5 + 12 && x < w - 20 {
            let accent = ((x / 37 + y / 14 + seed) % 4) as u8;
            p = match accent {
                0 => Rgba([240, 120, 48, 255]),
                1 => Rgba([130, 190, 255, 255]),
                2 => Rgba([150, 225, 160, 255]),
                _ => Rgba([230, 232, 240, 255]),
            };
        }
        *px = p;
    }
    let mut buf = Vec::new();
    PngEncoder::new_with_quality(&mut buf, CompressionType::Fast, PngFilter::NoFilter)
        .write_image(img.as_raw(), w, h, ColorType::Rgba8.into())
        .expect("encode png");
    format!("data:image/png;base64,{}", B64.encode(&buf))
}

fn render_calibrated_screenshot_png(idx: u32, detail_rows: u32) -> Vec<u8> {
    let (w, h) = (2880u32, 1800u32);
    let mut raw = vec![0u8; (w * h * 4) as usize];
    let mut rng: u64 = 0x9E37_79B9_7F4A_7C15u64 ^ ((idx as u64 + 1) * 0xBF58_476D_1CE4_E5B9);
    let mut next_u32 = || {
        rng ^= rng >> 12;
        rng ^= rng << 25;
        rng ^= rng >> 27;
        ((rng.wrapping_mul(0x2545_F491_4F6C_DD1D)) >> 32) as u32
    };

    let is_dark = idx % 2 == 0;
    let (bg_r, bg_g, bg_b) = if is_dark { (22, 26, 36) } else { (248, 245, 238) };
    let (sb_r, sb_g, sb_b) = if is_dark { (30, 36, 48) } else { (238, 233, 224) };
    let palette: [(u8, u8, u8); 6] = if is_dark {
        [
            (235, 238, 245),
            (242, 128, 60),
            (118, 188, 255),
            (148, 226, 165),
            (218, 175, 255),
            (145, 160, 188),
        ]
    } else {
        [
            (34, 30, 26),
            (216, 92, 24),
            (32, 102, 198),
            (24, 138, 86),
            (128, 64, 186),
            (112, 102, 92),
        ]
    };

    // 整洁 IDE/文档界面底色（保证高纯色占比，分类器稳定识别为 ScreenshotOrCode）
    for y in 0..h {
        let row_off = (y * w * 4) as usize;
        for x in 0..w {
            let off = row_off + (x * 4) as usize;
            let (r, g, b) = if x < 420 || y < 88 || y >= h - 48 {
                (sb_r, sb_g, sb_b)
            } else {
                (bg_r, bg_g, bg_b)
            };
            raw[off] = r;
            raw[off + 1] = g;
            raw[off + 2] = b;
            raw[off + 3] = 255;
        }
    }

    // 绘制清晰的 2×2 块代码文本行
    for row_idx in 0..52u32 {
        let y0 = 112 + row_idx * 30;
        if y0 + 18 >= h - 60 {
            break;
        }
        let indent = ((row_idx * 3 + idx) % 4) * 36;
        let cols = 55 + (next_u32() % 95);
        for col in 0..cols {
            let x0 = 468 + indent + col * 14;
            if x0 + 12 >= w - 40 {
                break;
            }
            let glyph = next_u32();
            if glyph % 6 == 0 {
                continue;
            }
            let c = palette[((col / 7 + row_idx + idx) as usize) % palette.len()];
            for gy in 0..6u32 {
                for gx in 0..4u32 {
                    if ((glyph >> ((gy * 4 + gx) % 31)) & 1) == 0 {
                        continue;
                    }
                    for dy in 0..2u32 {
                        for dx in 0..2u32 {
                            let off = (((y0 + gy * 2 + dy) * w + (x0 + gx * 2 + dx)) * 4) as usize;
                            raw[off] = c.0;
                            raw[off + 1] = c.1;
                            raw[off + 2] = c.2;
                        }
                    }
                }
            }
        }
    }

    // 模拟屏幕底部/右侧嵌合的浏览器预览/终端亚像素抗锯齿细节区（行数由二分精准校准到 ~2.88 MiB PNG）
    let detail_end = (120 + detail_rows).min(h - 60);
    for y in 120..detail_end {
        let row_off = (y * w * 4) as usize;
        for x in 1720..(w - 60) {
            let off = row_off + (x * 4) as usize;
            let v = next_u32();
            let c = palette[(v as usize) % palette.len()];
            // 子像素抗锯齿混合，模拟真实网页/图表/毛玻璃窗口内容
            raw[off] = ((c.0 as u16 + bg_r as u16 + ((v >> 8) & 15) as u16) / 2).min(255) as u8;
            raw[off + 1] =
                ((c.1 as u16 + bg_g as u16 + ((v >> 12) & 15) as u16) / 2).min(255) as u8;
            raw[off + 2] =
                ((c.2 as u16 + bg_b as u16 + ((v >> 16) & 15) as u16) / 2).min(255) as u8;
        }
    }

    let mut png_bytes = Vec::with_capacity(4 * 1024 * 1024);
    PngEncoder::new_with_quality(&mut png_bytes, CompressionType::Fast, PngFilter::Sub)
        .write_image(&raw, w, h, ColorType::Rgba8.into())
        .expect("encode screenshot png");
    png_bytes
}

fn render_calibrated_photo_png(idx: u32, detail_rows: u32) -> Vec<u8> {
    let (w, h) = (2560u32, 1600u32);
    let mut raw = vec![0u8; (w * h * 4) as usize];
    let mut rng: u64 = 0xD1B5_4A32_D192_ED03u64 ^ ((idx as u64 + 11) * 0x94D0_49BB_1331_11EB);
    let mut next_i16 = || {
        rng ^= rng >> 12;
        rng ^= rng << 25;
        rng ^= rng >> 27;
        ((rng.wrapping_mul(0x2545_F491_4F6C_DD1D)) >> 56) as i16 - 128
    };

    let bw = (w / 4) as usize;
    let bh = (h / 4) as usize;
    let mut coarse = vec![0i16; bw * bh];
    for g in &mut coarse {
        *g = next_i16() / 14;
    }

    for y in 0..h {
        let fy = y as f32 / h as f32;
        let row_off = (y * w * 4) as usize;
        let gy = (y / 4) as usize;
        let fine_band = y < detail_rows;
        for x in 0..w {
            let fx = x as f32 / w as f32;
            let off = row_off + (x * 4) as usize;
            let gx = (x / 4) as usize;
            let wave = ((fx * 13.0 + idx as f32 * 1.4).sin()
                * (fy * 11.0 + idx as f32 * 0.7).cos()
                * 38.0) as i16;
            let hill = (((fx - 0.5).powi(2) + (fy - 0.5).powi(2)).sqrt() * -65.0) as i16;
            let grain = if fine_band {
                next_i16() / 16
            } else {
                coarse[gy * bw + gx]
            };
            let r = ((48.0 + fx * 185.0 + idx as f32 * 14.0) as i16 + wave + hill + grain)
                .clamp(0, 255) as u8;
            let g = ((56.0 + fy * 168.0) as i16 - wave / 2 + hill / 2 + grain).clamp(0, 255) as u8;
            let b = ((215.0 - fx * 115.0 + fy * 42.0) as i16 + wave / 3 + grain).clamp(0, 255) as u8;
            raw[off] = r;
            raw[off + 1] = g;
            raw[off + 2] = b;
            raw[off + 3] = 255;
        }
    }

    let mut png_bytes = Vec::with_capacity(5 * 1024 * 1024);
    PngEncoder::new_with_quality(&mut png_bytes, CompressionType::Default, PngFilter::Paeth)
        .write_image(&raw, w, h, ColorType::Rgba8.into())
        .expect("encode photo png");
    png_bytes
}

/// 生成 14 张总计精准约 57.5 MiB Base64 的高分辨率真实特征测试图集：
/// - 10 张 2880×1800 macOS Retina 代码/文档/界面截图（每张 Base64 ≈ 3.85 MiB，共 ≈ 38.5 MiB）
/// - 4 张 2560×1600 连续渐变实景照片（每张 Base64 ≈ 4.75 MiB，共 ≈ 19.0 MiB）
fn build_14_realistic_images_57_5mib() -> (Vec<String>, usize) {
    let target_shot_png = (3.85 * 1024.0 * 1024.0 * 0.75) as usize;
    let target_photo_png = (4.75 * 1024.0 * 1024.0 * 0.75) as usize;

    // 仅校准 1 次截图细节高度和 1 次照片细节高度（各 ~7 步二分，总耗时 <1s），之后复用给同类各图
    let mut lo = 0u32;
    let mut hi = 1600u32;
    for _ in 0..8 {
        let mid = (lo + hi) / 2;
        if render_calibrated_screenshot_png(0, mid).len() < target_shot_png {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    let shot_rows = hi;

    let mut lo_p = 0u32;
    let mut hi_p = 1600u32;
    for _ in 0..8 {
        let mid = (lo_p + hi_p) / 2;
        if render_calibrated_photo_png(0, mid).len() < target_photo_png {
            lo_p = mid;
        } else {
            hi_p = mid;
        }
    }
    let photo_rows = hi_p;

    let mut images = Vec::with_capacity(14);
    let mut total_b64_bytes = 0usize;

    for idx in 0..10u32 {
        let png = render_calibrated_screenshot_png(idx, shot_rows);
        let b64 = B64.encode(&png);
        total_b64_bytes += b64.len();
        images.push(format!("data:image/png;base64,{b64}"));
    }
    for idx in 0..4u32 {
        let png = render_calibrated_photo_png(idx, photo_rows);
        let b64 = B64.encode(&png);
        total_b64_bytes += b64.len();
        images.push(format!("data:image/png;base64,{b64}"));
    }

    (images, total_b64_bytes)
}

async fn send_sse_turn_and_measure_ttft(
    client: &reqwest::Client,
    proxy_url: &str,
    session_id: &str,
    payload: &Value,
) -> (StatusCode, f64, String) {
    let started = Instant::now();
    let resp = client
        .post(proxy_url)
        .header("x-session-id", session_id)
        .header("content-type", "application/json")
        .json(payload)
        .send()
        .await
        .expect("send request to proxy");
    let status = resp.status();
    let mut stream = resp.bytes_stream();
    let mut ttft_ms = 0.0;
    let mut first_effective_seen = false;
    let mut body_acc = Vec::new();
    while let Some(chunk) = stream.next().await {
        let bytes = chunk.expect("read response chunk");
        body_acc.extend_from_slice(&bytes);
        if !first_effective_seen && !bytes.is_empty() {
            let so_far = String::from_utf8_lossy(&body_acc);
            if so_far.contains("response.output_text.delta") || !so_far.contains("event:") {
                ttft_ms = started.elapsed().as_secs_f64() * 1000.0;
                first_effective_seen = true;
            }
        }
    }
    if !first_effective_seen {
        ttft_ms = started.elapsed().as_secs_f64() * 1000.0;
    }
    let text = String::from_utf8_lossy(&body_acc).into_owned();
    (status, ttft_ms, text)
}

fn extract_assistant_text_from_sse(sse: &str) -> String {
    for line in sse.lines() {
        if let Some(data) = line.strip_prefix("data:") {
            if let Ok(v) = serde_json::from_str::<Value>(data.trim()) {
                if v.get("type").and_then(Value::as_str) == Some("response.output_text.delta") {
                    if let Some(delta) = v.get("delta").and_then(Value::as_str) {
                        return delta.to_owned();
                    }
                }
            }
        }
    }
    "ok".to_owned()
}

#[cfg(not(target_os = "windows"))]
fn process_cpu_ms_and_rss_mib() -> (f64, f64) {
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe {
        libc::getrusage(libc::RUSAGE_SELF, &mut usage);
    }
    let user_ms =
        usage.ru_utime.tv_sec as f64 * 1000.0 + usage.ru_utime.tv_usec as f64 / 1000.0;
    let sys_ms =
        usage.ru_stime.tv_sec as f64 * 1000.0 + usage.ru_stime.tv_usec as f64 / 1000.0;
    // macOS ru_maxrss 单位为字节，Linux 单位为 KiB
    #[cfg(target_os = "macos")]
    let rss_mib = usage.ru_maxrss as f64 / (1024.0 * 1024.0);
    #[cfg(not(target_os = "macos"))]
    let rss_mib = usage.ru_maxrss as f64 / 1024.0;
    (user_ms + sys_ms, rss_mib)
}

#[cfg(target_os = "windows")]
fn process_cpu_ms_and_rss_mib() -> (f64, f64) {
    (0.0, 0.0)
}

#[tokio::test]
async fn e2e_stateful_responses_incremental_context_and_sse_chaining() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (upstream_url, upstream_stats, upstream_task) =
        spawn_mock_upstream(MockUpstreamMode::StatefulResponses, 0).await;
    let (proxy, db, optimizer, proxy_url) = start_test_proxy(
        &upstream_url,
        TrafficOptimizerConfig {
            mode: TrafficMode::Smart,
            ..Default::default()
        },
        "p-stateful",
    )
    .await;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let img1 = make_small_test_png(1, 640, 400);
    let img2 = make_small_test_png(2, 640, 400);
    let mut history = vec![json!({
        "role": "user",
        "content": [
            {"type": "input_text", "text": "分析这两张截图中的异常"},
            {"type": "input_image", "image_url": img1},
            {"type": "input_image", "image_url": img2},
        ]
    })];

    let mut raw_total = 0u64;
    for turn in 1..=5 {
        let body = json!({
            "model": "gpt-5.3-codex",
            "stream": true,
            "store": true,
            "input": history,
        });
        raw_total += serde_json::to_vec(&body).unwrap().len() as u64;
        let (status, _ttft, sse) =
            send_sse_turn_and_measure_ttft(&client, &proxy_url, "sess-inc-1", &body).await;
        assert_eq!(status, StatusCode::OK, "turn {turn} failed: {sse}");
        let reply = extract_assistant_text_from_sse(&sse);
        history.push(json!({
            "role": "assistant",
            "content": [{"type": "output_text", "text": reply}]
        }));
        history.push(json!({
            "role": "user",
            "content": [{"type": "input_text", "text": format!("继续跟进第 {} 步排查", turn + 1)}]
        }));
    }

    // 等待异步写库落盘
    tokio::time::sleep(Duration::from_millis(120)).await;

    let wire_total = upstream_stats
        .total_wire_bytes_received
        .load(Ordering::Relaxed);
    assert_eq!(upstream_stats.completed_turns.load(Ordering::Relaxed), 5);
    assert_eq!(
        upstream_stats.incremental_turns.load(Ordering::Relaxed),
        4,
        "turns 2..=5 must hit previous_response_id incremental chain"
    );
    assert_eq!(
        upstream_stats
            .verified_decodable_images_total
            .load(Ordering::Relaxed),
        10,
        "upstream must reconstruct and decode all 2 images on every one of the 5 turns"
    );
    assert_eq!(
        upstream_stats
            .last_turn_reconstructed_user_turns
            .load(Ordering::Relaxed),
        5
    );
    assert!(
        wire_total * 4 < raw_total,
        "expected >75% wire upload savings on 5 turns: raw={raw_total}, wire={wire_total}"
    );

    // 验证 SQLite 持久化统计准确
    let stats_json =
        crate::route_desktop::traffic::query_stats(&db, 1, "codex").expect("query_stats");
    assert_eq!(stats_json["summary"]["requests"].as_u64(), Some(5));
    assert_eq!(
        stats_json["summary"]["incrementalRequests"].as_u64(),
        Some(4)
    );
    assert!(
        stats_json["summary"]["savedBytes"].as_u64().unwrap_or(0) > 0,
        "savedBytes must be recorded"
    );
    assert_eq!(optimizer.cache_snapshot().incremental_hits, 4);

    proxy.stop().await.unwrap();
    upstream_task.abort();
}

#[tokio::test]
async fn e2e_fallback_from_previous_response_id_to_files_api_and_inline() {
    let _ = rustls::crypto::ring::default_provider().install_default();

    // 场景 A：不支持 previous_response_id，但支持同源 /v1/files（按当前账号显式授权）
    let (files_url, files_stats, files_task) =
        spawn_mock_upstream(MockUpstreamMode::FilesApiStateless, 0).await;
    let auth_scope_a = super::CapabilityScope::build(
        "p-files",
        &format!("{files_url}/responses"),
        "sk-mock-traffic-key",
        "openai_responses",
        "gpt-5.3-codex",
    )
    .auth_endpoint_scope();
    let mut cfg_a = TrafficOptimizerConfig {
        mode: TrafficMode::Smart,
        files_api_upload: true,
        remote_files_upload_authorized: true,
        ..Default::default()
    };
    cfg_a.authorized_file_scopes.insert(auth_scope_a);
    let (proxy_a, _db_a, opt_a, url_a) = start_test_proxy(&files_url, cfg_a, "p-files").await;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let img = make_small_test_png(7, 900, 600);
    let mut history = vec![json!({
        "role": "user",
        "content": [
            {"type": "input_text", "text": "帮我看看截图"},
            {"type": "input_image", "image_url": img},
        ]
    })];

    for turn in 1..=4 {
        let body = json!({
            "model": "gpt-5.3-codex",
            "stream": true,
            "store": false,
            "input": history,
        });
        let (status, _, sse) =
            send_sse_turn_and_measure_ttft(&client, &url_a, "sess-files-1", &body).await;
        assert_eq!(status, StatusCode::OK, "files api turn {turn} failed: {sse}");
        let reply = extract_assistant_text_from_sse(&sse);
        history.push(json!({
            "role": "assistant",
            "content": [{"type": "output_text", "text": reply}]
        }));
        history.push(json!({
            "role": "user",
            "content": [{"type": "input_text", "text": format!("追问 {turn}")}]
        }));
    }

    assert_eq!(files_stats.completed_turns.load(Ordering::Relaxed), 4);
    assert!(
        files_stats.file_id_refs_total.load(Ordering::Relaxed) >= 3,
        "turns 2..=4 should reuse same-provider file_id"
    );
    assert_eq!(
        files_stats
            .verified_decodable_images_total
            .load(Ordering::Relaxed),
        4
    );
    assert!(opt_a.cache_snapshot().cached_files >= 1);
    proxy_a.stop().await.unwrap();
    files_task.abort();

    // 场景 B：普通无状态中转站（不支持增量也不支持 Files API），仍 100% 透明回退内联完整图
    let (relay_url, relay_stats, relay_task) =
        spawn_mock_upstream(MockUpstreamMode::StatelessRelay, 0).await;
    let (proxy_b, _db_b, _opt_b, url_b) = start_test_proxy(
        &relay_url,
        TrafficOptimizerConfig {
            mode: TrafficMode::Smart,
            ..Default::default()
        },
        "p-relay",
    )
    .await;

    for turn in 1..=3 {
        let body = json!({
            "model": "gpt-5.3-codex",
            "stream": true,
            "store": false,
            "input": history,
        });
        let (status, _, sse) =
            send_sse_turn_and_measure_ttft(&client, &url_b, "sess-relay-1", &body).await;
        assert_eq!(status, StatusCode::OK, "relay turn {turn} failed: {sse}");
    }
    assert_eq!(relay_stats.completed_turns.load(Ordering::Relaxed), 3);
    assert_eq!(
        relay_stats
            .verified_decodable_images_total
            .load(Ordering::Relaxed),
        3
    );
    proxy_b.stop().await.unwrap();
    relay_task.abort();
}

#[tokio::test]
async fn e2e_fallback_when_upstream_rejects_content_encoding_and_caches_capability() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (upstream_url, stats, upstream_task) =
        spawn_mock_upstream(MockUpstreamMode::StatefulRejectEncoding, 0).await;
    let (proxy, _db, _opt, proxy_url) = start_test_proxy(
        &upstream_url,
        TrafficOptimizerConfig {
            mode: TrafficMode::Smart,
            ..Default::default()
        },
        "p-no-enc",
    )
    .await;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let big_text = "code line example for zrouter compression check\n".repeat(1200);
    for turn in 1..=4 {
        let body = json!({
            "model": "gpt-5.3-codex",
            "stream": false,
            "input": [{"role": "user", "content": [{"type":"input_text","text": format!("{big_text} #{turn}")}]}]
        });
        let resp = client
            .post(&proxy_url)
            .header("x-session-id", format!("sess-enc-{turn}"))
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    assert_eq!(stats.completed_turns.load(Ordering::Relaxed), 4);
    // Auto 模式先探测 zstd（1 次 415 并缓存），次轮自动降级探测 gzip（1 次 415 并缓存），
    // 第 3、4 轮全部直接发明文，不再重复碰壁，因此总压缩尝试次数稳定为 2。
    assert_eq!(
        stats.compressed_requests_seen.load(Ordering::Relaxed),
        2,
        "after zstd and gzip are both rejected and cached, subsequent requests must skip compression"
    );

    proxy.stop().await.unwrap();
    upstream_task.abort();
}

#[tokio::test]
async fn e2e_session_and_provider_cache_isolation_and_non_blocking_alerts() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (upstream_url, stats, upstream_task) =
        spawn_mock_upstream(MockUpstreamMode::StatefulResponses, 0).await;

    // 刻意设极低提醒阈值，确认只提醒不阻断正常业务
    let mut cfg = TrafficOptimizerConfig {
        mode: TrafficMode::Custom,
        ..Default::default()
    };
    cfg.alerts = TrafficAlertThresholds {
        enabled: true,
        single_request_mb: 1,
        session_mb: 1,
        hourly_mb: 1,
        daily_mb: 1,
    };
    let (proxy, _db, _opt, proxy_url) = start_test_proxy(&upstream_url, cfg, "p-iso").await;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let img = make_small_test_png(42, 640, 400);
    let body = json!({
        "model": "gpt-5.3-codex",
        "stream": true,
        "store": false,
        "input": [{
            "role": "user",
            "content": [
                {"type":"input_text","text":"session isolation check"},
                {"type":"input_image","image_url": img},
            ]
        }]
    });

    // 两个不同 session 发送相同首轮内容，绝对不能跨会话误用 previous_response_id
    let (s1, _, _) = send_sse_turn_and_measure_ttft(&client, &proxy_url, "sess-A", &body).await;
    let (s2, _, _) = send_sse_turn_and_measure_ttft(&client, &proxy_url, "sess-B", &body).await;
    assert_eq!(s1, StatusCode::OK);
    assert_eq!(s2, StatusCode::OK);
    assert_eq!(
        stats.incremental_turns.load(Ordering::Relaxed),
        0,
        "different sessions must never share incremental previous_response_id chain"
    );

    proxy.stop().await.unwrap();
    upstream_task.abort();
}

#[tokio::test]
async fn e2e_large_request_retry_guard_caps_failover_and_tracks_retry_bytes() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (u1, s1, t1) = spawn_mock_upstream(MockUpstreamMode::Flaky503, 5).await;
    let (u2, s2, t2) = spawn_mock_upstream(MockUpstreamMode::Flaky503, 5).await;
    let (u3, s3, t3) = spawn_mock_upstream(MockUpstreamMode::StatefulResponses, 0).await;

    let db = Arc::new(Database::memory().expect("memory db"));
    let mut app_cfg = db
        .get_proxy_config_for_app(&AppType::Codex)
        .await
        .expect("get codex proxy cfg");
    app_cfg.auto_failover_enabled = true;
    app_cfg.max_retries = 3;
    db.update_proxy_config_for_app(app_cfg)
        .await
        .expect("enable failover");

    for (idx, (id, url)) in [("p-1", u1), ("p-2", u2), ("p-3", u3)]
        .into_iter()
        .enumerate()
    {
        let mut p = Provider::with_id(
            id.to_owned(),
            format!("Node {id}"),
            json!({
                "base_url": url,
                "auth": { "OPENAI_API_KEY": format!("sk-key-{id}") },
            }),
            None,
        );
        p.meta = Some(ProviderMeta::default());
        p.in_failover_queue = true;
        p.sort_index = Some(idx);
        db.save_provider(&AppType::Codex, &p).unwrap();
    }
    db.set_current_provider(&AppType::Codex, "p-1").unwrap();

    // Custom 模式：关请求体压缩以保证发送体 >10 MiB，开启大请求重传保护
    let cfg = TrafficOptimizerConfig {
        mode: TrafficMode::Custom,
        incremental_context: false,
        files_api_upload: false,
        image_optimization: false,
        body_compression: BodyCompressionMode::Off,
        large_request_retry_guard: true,
        ..Default::default()
    };
    let optimizer = TrafficOptimizer::new_isolated(cfg);
    let proxy = ProxyServer::new(
        ProxyConfig {
            listen_port: 0,
            ..ProxyConfig::default()
        },
        db.clone(),
        None,
    )
    .with_traffic_optimizer(optimizer);
    let info = proxy.start().await.unwrap();
    let proxy_url = format!("http://{}:{}/v1/responses", info.address, info.port);

    let big_payload = "A".repeat(11 * 1024 * 1024);
    let body = json!({
        "model": "gpt-5.3-codex",
        "stream": false,
        "input": [{"role": "user", "content": [{"type": "input_text", "text": big_payload}]}]
    });
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let resp = client
        .post(&proxy_url)
        .header("x-session-id", "sess-retry-guard")
        .json(&body)
        .send()
        .await
        .unwrap();
    assert!(
        !resp.status().is_success(),
        "guard should cap 11 MiB failover retries at 2 attempts before reaching 3rd node"
    );

    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(s1.responses_http_calls.load(Ordering::Relaxed), 1);
    assert_eq!(s2.responses_http_calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        s3.responses_http_calls.load(Ordering::Relaxed),
        0,
        "3rd node must NOT be called because large_request_retry_guard caps attempts at 2"
    );

    let stats_json = crate::route_desktop::traffic::query_stats(&db, 1, "codex").unwrap();
    assert!(
        stats_json["summary"]["retryExtraBytes"].as_u64().unwrap_or(0) >= 10 * 1024 * 1024,
        "retryExtraBytes must record the ~11 MiB retry upload: {stats_json}"
    );
    assert!(
        stats_json["summary"]["retryCount"].as_u64().unwrap_or(0) >= 1,
        "retryCount must be recorded"
    );

    proxy.stop().await.unwrap();
    t1.abort();
    t2.abort();
    t3.abort();
}

#[tokio::test]
async fn e2e_cloudflare_502_html_on_previous_response_id_falls_back_seamlessly_and_caches() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (upstream_url, stats, upstream_task) =
        spawn_mock_upstream(MockUpstreamMode::Cloudflare502OnIncremental, 0).await;
    let (proxy, _db, _opt, proxy_url) = start_test_proxy(
        &upstream_url,
        TrafficOptimizerConfig {
            mode: TrafficMode::Smart,
            ..Default::default()
        },
        "p-cf-502",
    )
    .await;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let big_ctx = "context line for codex conversation\n".repeat(2500); // ~90 KiB，触发 Turn 1 尝试建立增量链
    let mut history = vec![json!({
        "role": "user",
        "content": [{"type": "input_text", "text": big_ctx}]
    })];

    for turn in 1..=4 {
        let body = json!({
            "model": "gpt-6.3-astra",
            "stream": true,
            "store": true,
            "input": history,
        });
        let (status, _ttft, sse) =
            send_sse_turn_and_measure_ttft(&client, &proxy_url, "sess-cf-502", &body).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "turn {turn} must seamlessly recover from Cloudflare 502 HTML on previous_response_id"
        );
        let reply = extract_assistant_text_from_sse(&sse);
        history.push(json!({
            "role": "assistant",
            "content": [{"type": "output_text", "text": reply}]
        }));
        history.push(json!({
            "role": "user",
            "content": [{"type": "input_text", "text": format!("继续第 {turn} 轮排查")}]
        }));
    }

    assert_eq!(stats.completed_turns.load(Ordering::Relaxed), 4);
    // Turn 1: 1 次 200；Turn 2: 1 次 502 + 1 次无感回退 200（随即缓存不支持）；Turn 3 & 4: 各 1 次直发 200
    // 总 HTTP 次数必须严格等于 5（绝不会像修复前那样在 Turn 3/4 反复撞 502）
    assert_eq!(
        stats.responses_http_calls.load(Ordering::Relaxed),
        5,
        "only Turn 2 should probe incremental once and cache unsupported for Turn 3 & 4"
    );
    // 全程依然享受 gzip 请求体压缩
    assert!(
        stats.compressed_requests_seen.load(Ordering::Relaxed) >= 4,
        "gzip request compression must remain active after incremental fallback"
    );

    proxy.stop().await.unwrap();
    upstream_task.abort();
}

#[derive(Debug)]
struct BenchmarkResult {
    label: String,
    raw_app_bytes: u64,
    wire_upload_bytes: u64,
    files_upload_bytes: u64,
    files_http_calls: usize,
    responses_http_calls: usize,
    compressed_requests_seen: usize,
    db_recorded_upload_bytes: u64,
    db_recorded_files_bytes: u64,
    db_recorded_net_saved_bytes: i64,
    avg_wire_bytes: f64,
    reduction_pct: f64,
    success_turns: usize,
    verified_images_total: usize,
    image_order_mismatches: usize,
    verified_tool_results_total: usize,
    last_turn_images: usize,
    last_turn_history_turns: usize,
    avg_ttft_ms: f64,
    p50_ttft_ms: f64,
    p95_ttft_ms: f64,
    cpu_delta_ms: f64,
    peak_rss_mib: f64,
    image_cache_hit_rate_pct: f64,
    incremental_hits: usize,
    file_id_refs: usize,
    wall_secs: f64,
}

async fn run_100_turn_scenario(
    label: &str,
    provider_id: &str,
    upstream_mode: MockUpstreamMode,
    mut config: TrafficOptimizerConfig,
    authorize_files_api: bool,
    images: &[String],
    turns: usize,
) -> BenchmarkResult {
    let (upstream_url, upstream_stats, upstream_task) =
        spawn_mock_upstream(upstream_mode, 0).await;
    if authorize_files_api {
        let auth_scope = super::CapabilityScope::build(
            provider_id,
            &format!("{upstream_url}/responses"),
            "sk-mock-traffic-key",
            "openai_responses",
            "gpt-5.3-codex",
        )
        .auth_endpoint_scope();
        config.files_api_upload = true;
        config.remote_files_upload_authorized = true;
        config.authorized_file_scopes.insert(auth_scope);
    }
    let (proxy, db, optimizer, proxy_url) =
        start_test_proxy(&upstream_url, config, provider_id).await;

    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(60))
        .build()
        .unwrap();

    // 构建包含全部固定测试图片 + 真实代码日志上下文 + 工具调用结果的历史上下文（轮次只增加问答，不重复追加整套图片）
    let mut initial_blocks = Vec::with_capacity(images.len() * 2 + 1);
    let context_snippet = "fn route_request(ctx: &RouteContext) -> Result<Response, ProxyError> { /* context log */ }\n".repeat(260);
    initial_blocks.push(json!({
        "type": "input_text",
        "text": format!("请结合这 {} 张完整界面/日志截图与工具结果排查路由和渲染异常。\n{}", images.len(), context_snippet)
    }));
    for (i, img) in images.iter().enumerate() {
        initial_blocks.push(json!({
            "type": "input_text",
            "text": format!("[img-slot-{}]", i + 1)
        }));
        initial_blocks.push(json!({
            "type": "input_image",
            "image_url": img
        }));
    }
    let mut history = vec![
        json!({
            "role": "user",
            "content": initial_blocks
        }),
        json!({
            "type": "function_call",
            "call_id": "call_diag_01",
            "name": "read_route_log",
            "arguments": "{\"limit\":5}"
        }),
        json!({
            "type": "function_call_output",
            "call_id": "call_diag_01",
            "output": "{\"status\":\"ok\",\"active_nodes\":2}"
        }),
    ];

    let mut ttfts = Vec::with_capacity(turns);
    let mut raw_app_bytes = 0u64;
    let mut success_turns = 0usize;

    let (cpu_before, _) = process_cpu_ms_and_rss_mib();
    let wall_start = Instant::now();

    let client_allows_store = upstream_mode == MockUpstreamMode::StatefulResponses;
    for turn in 1..=turns {
        let payload = json!({
            "model": "gpt-5.3-codex",
            "stream": true,
            "store": client_allows_store,
            "input": history,
        });
        raw_app_bytes += super::json_byte_len(&payload);

        let (status, ttft_ms, sse) =
            send_sse_turn_and_measure_ttft(&client, &proxy_url, "bench-long-session", &payload)
                .await;
        assert_eq!(status, StatusCode::OK, "[{label}] turn {turn} failed: {sse}");
        success_turns += 1;
        ttfts.push(ttft_ms);

        let reply = extract_assistant_text_from_sse(&sse);
        history.push(json!({
            "role": "assistant",
            "content": [{"type": "output_text", "text": reply}]
        }));
        history.push(json!({
            "role": "user",
            "content": [{
                "type": "input_text",
                "text": format!("第 {turn} 轮补充：请核对前文第 {} 张截图对应的代码上下文。", (turn % images.len().max(1)) + 1)
            }]
        }));
    }

    let wall_secs = wall_start.elapsed().as_secs_f64();
    let (cpu_after, peak_rss_mib) = process_cpu_ms_and_rss_mib();
    // 等待异步 SQLite 流量统计全部落盘后再对账
    tokio::time::sleep(Duration::from_millis(200)).await;
    let stats_json = crate::route_desktop::traffic::query_stats(&db, 1, "codex").unwrap();
    let db_recorded_upload_bytes = stats_json["summary"]["wireUploadBytes"].as_u64().unwrap_or(0);
    let db_recorded_files_bytes = stats_json["summary"]["filesUploadBytes"].as_u64().unwrap_or(0);
    let db_recorded_net_saved_bytes = stats_json["summary"]["netSavedBytes"].as_i64().unwrap_or(0);

    ttfts.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let avg_ttft_ms = ttfts.iter().sum::<f64>() / ttfts.len().max(1) as f64;
    let p50_ttft_ms = ttfts[ttfts.len() / 2];
    let p95_ttft_ms = ttfts[((ttfts.len() as f64) * 0.95).min((ttfts.len() - 1) as f64) as usize];

    let wire_upload_bytes = upstream_stats
        .total_wire_bytes_received
        .load(Ordering::Relaxed);
    let files_upload_bytes = upstream_stats
        .files_upload_wire_bytes
        .load(Ordering::Relaxed);
    let reduction_pct = if raw_app_bytes > 0 {
        (1.0 - (wire_upload_bytes as f64 / raw_app_bytes as f64)) * 100.0
    } else {
        0.0
    };
    let snap = optimizer.cache_snapshot();
    let image_cache_hit_rate_pct = if snap.image_lookups > 0 {
        (snap.image_hits as f64 / snap.image_lookups as f64) * 100.0
    } else {
        0.0
    };

    let result = BenchmarkResult {
        label: label.to_owned(),
        raw_app_bytes,
        wire_upload_bytes,
        files_upload_bytes,
        files_http_calls: upstream_stats.files_http_calls.load(Ordering::Relaxed),
        responses_http_calls: upstream_stats.responses_http_calls.load(Ordering::Relaxed),
        compressed_requests_seen: upstream_stats.compressed_requests_seen.load(Ordering::Relaxed),
        db_recorded_upload_bytes,
        db_recorded_files_bytes,
        db_recorded_net_saved_bytes,
        avg_wire_bytes: wire_upload_bytes as f64 / turns as f64,
        reduction_pct,
        success_turns,
        verified_images_total: upstream_stats
            .verified_decodable_images_total
            .load(Ordering::Relaxed),
        image_order_mismatches: upstream_stats.image_order_mismatches.load(Ordering::Relaxed),
        verified_tool_results_total: upstream_stats
            .verified_tool_results_total
            .load(Ordering::Relaxed),
        last_turn_images: upstream_stats
            .last_turn_available_images
            .load(Ordering::Relaxed),
        last_turn_history_turns: upstream_stats
            .last_turn_reconstructed_user_turns
            .load(Ordering::Relaxed),
        avg_ttft_ms,
        p50_ttft_ms,
        p95_ttft_ms,
        cpu_delta_ms: (cpu_after - cpu_before).max(0.0),
        peak_rss_mib,
        image_cache_hit_rate_pct,
        incremental_hits: upstream_stats.incremental_turns.load(Ordering::Relaxed),
        file_id_refs: upstream_stats.file_id_refs_total.load(Ordering::Relaxed),
        wall_secs,
    };

    proxy.stop().await.unwrap();
    upstream_task.abort();
    result
}

/// 复查问题 #6 回归 + 小样本全 6 场景端到端验收：
/// 验证所有 6 种场景均精确命中目标能力、显式授权 Files API 的真实上传次数与 file_id 复用次数、
/// 逐轮图片数量/顺序/工具结果完整性，以及模拟上游实测线缆字节与 Zrouter SQLite 账本精确对账。
#[tokio::test]
async fn e2e_small_sample_all_6_scenarios_reconcile_and_hit_expected_paths() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let images = vec![
        make_small_test_png(11, 640, 400),
        make_small_test_png(22, 640, 400),
        make_small_test_png(33, 640, 400),
    ];
    let img_count = images.len();
    let turns = 5usize;

    let scenarios = vec![
        (
            "1-raw",
            "bench-s1",
            MockUpstreamMode::StatelessRelay,
            TrafficOptimizerConfig {
                mode: TrafficMode::Raw,
                ..Default::default()
            },
            false,
        ),
        (
            "2-inc",
            "bench-s2",
            MockUpstreamMode::StatefulResponses,
            TrafficOptimizerConfig {
                mode: TrafficMode::Smart,
                ..Default::default()
            },
            false,
        ),
        (
            "3-files",
            "bench-s3",
            MockUpstreamMode::FilesApiStateless,
            TrafficOptimizerConfig {
                mode: TrafficMode::Smart,
                ..Default::default()
            },
            true,
        ),
        (
            "4-stateless-gzip",
            "bench-s4",
            MockUpstreamMode::StatelessRelay,
            TrafficOptimizerConfig {
                mode: TrafficMode::Smart,
                ..Default::default()
            },
            false,
        ),
        (
            "5-stateless-noenc",
            "bench-s5",
            MockUpstreamMode::StatelessRejectEncoding,
            TrafficOptimizerConfig {
                mode: TrafficMode::Smart,
                ..Default::default()
            },
            false,
        ),
        (
            "6-datasaver",
            "bench-s6",
            MockUpstreamMode::StatelessRelay,
            TrafficOptimizerConfig {
                mode: TrafficMode::DataSaver,
                ..Default::default()
            },
            false,
        ),
    ];

    let mut results = Vec::new();
    for (label, pid, mode, cfg, auth_files) in scenarios {
        let r = run_100_turn_scenario(label, pid, mode, cfg, auth_files, &images, turns).await;
        assert_eq!(r.success_turns, turns, "[{label}] all turns must succeed");
        assert_eq!(r.verified_images_total, img_count * turns, "[{label}] image count mismatch");
        assert_eq!(r.image_order_mismatches, 0, "[{label}] image order must stay exact");
        assert_eq!(
            r.verified_tool_results_total, turns,
            "[{label}] tool call/output pair must survive every turn"
        );
        assert_eq!(r.last_turn_images, img_count);
        assert_eq!(r.last_turn_history_turns, turns);
        assert_eq!(
            r.db_recorded_upload_bytes, r.wire_upload_bytes,
            "[{label}] SQLite totalUploadBytes must reconcile exactly with mock upstream wire bytes"
        );
        assert_eq!(
            r.db_recorded_files_bytes, r.files_upload_bytes,
            "[{label}] SQLite filesUploadBytes must reconcile exactly with mock upstream /v1/files bytes"
        );
        results.push(r);
    }

    // 1. Raw: 零优化干预
    assert_eq!(results[0].incremental_hits, 0);
    assert_eq!(results[0].files_http_calls, 0);
    assert_eq!(results[0].file_id_refs, 0);
    assert_eq!(results[0].compressed_requests_seen, 0);

    // 2. Authorized Incremental: 第 2..=turns 轮全部命中增量链
    assert_eq!(results[1].incremental_hits, turns - 1);
    assert_eq!(results[1].files_http_calls, 0);

    // 3. Authorized Files API only: 精确上传 img_count 次 /v1/files，复用 img_count * (turns - 1) 次 file_id
    assert_eq!(
        results[2].files_http_calls, img_count,
        "Files API scenario must upload each distinct image exactly once"
    );
    assert_eq!(
        results[2].file_id_refs,
        img_count * (turns - 1),
        "Files API scenario must reuse file_id across all subsequent turns"
    );
    assert!(results[2].files_upload_bytes > 0);
    assert_eq!(results[2].incremental_hits, 0);

    // 4. Stateless + gzip: 走压缩且零 Files 上传
    assert!(results[3].compressed_requests_seen >= turns);
    assert_eq!(results[3].files_http_calls, 0);

    // 5. Stateless reject encoding: 仅探测 2 次 (zstd + gzip) 并持久化禁用，后续不再碰壁
    assert_eq!(results[4].compressed_requests_seen, 2);
    assert_eq!(results[4].files_http_calls, 0);

    // 6. DataSaver: 在不删图的前提下进一步压小体积
    assert!(results[5].wire_upload_bytes <= results[3].wire_upload_bytes);
}

/// 14 张图片（约 57.5 MiB Base64）× 100 轮连续请求本地模拟上游实测基准。
/// 运行命令：
/// `cargo test --release --manifest-path src-tauri/Cargo.toml --locked --features test-hooks --lib benchmark_14_images_57_5mb_100_turns -- --ignored --nocapture`
#[tokio::test]
#[ignore]
async fn benchmark_14_images_57_5mb_100_turns() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let gen_start = Instant::now();
    let (images, total_b64_bytes) = build_14_realistic_images_57_5mib();
    let b64_mib = total_b64_bytes as f64 / (1024.0 * 1024.0);
    println!(
        "\n=== 14 张测试图生成完毕: 总 Base64 体积 = {:.2} MiB ({} 字节), 生成耗时 {:.2}s ===",
        b64_mib,
        total_b64_bytes,
        gen_start.elapsed().as_secs_f64()
    );
    assert!(
        (50.0..=65.0).contains(&b64_mib),
        "expected ~57.5 MiB Base64 payload, got {b64_mib:.2} MiB"
    );

    let turns = 100usize;
    let scenarios = vec![
        (
            "1. Raw 原始模式（优化前基线）",
            "bench-raw",
            MockUpstreamMode::StatelessRelay,
            TrafficOptimizerConfig {
                mode: TrafficMode::Raw,
                ..Default::default()
            },
            false,
        ),
        (
            "2. Smart 模式 · 授权增量上下文上游 (Responses)",
            "bench-inc",
            MockUpstreamMode::StatefulResponses,
            TrafficOptimizerConfig {
                mode: TrafficMode::Smart,
                ..Default::default()
            },
            false,
        ),
        (
            "3. Smart 模式 · 显式授权同源 /v1/files 无状态上游",
            "bench-files",
            MockUpstreamMode::FilesApiStateless,
            TrafficOptimizerConfig {
                mode: TrafficMode::Smart,
                ..Default::default()
            },
            true,
        ),
        (
            "4. Smart 模式 · 普通无状态中转站 (支持压缩)",
            "bench-gzip",
            MockUpstreamMode::StatelessRelay,
            TrafficOptimizerConfig {
                mode: TrafficMode::Smart,
                ..Default::default()
            },
            false,
        ),
        (
            "5. Smart 模式 · 无状态中转站 (拒收 gzip/zstd)",
            "bench-noenc",
            MockUpstreamMode::StatelessRejectEncoding,
            TrafficOptimizerConfig {
                mode: TrafficMode::Smart,
                ..Default::default()
            },
            false,
        ),
        (
            "6. DataSaver 省流模式 · 普通无状态中转站",
            "bench-datasaver",
            MockUpstreamMode::StatelessRelay,
            TrafficOptimizerConfig {
                mode: TrafficMode::DataSaver,
                ..Default::default()
            },
            false,
        ),
    ];

    let mut results = Vec::new();
    for (label, pid, mode, cfg, auth_files) in scenarios {
        println!(">>> 运行场景: {label} (100 轮)...");
        let res = run_100_turn_scenario(label, pid, mode, cfg, auth_files, &images, turns).await;
        assert_eq!(res.success_turns, turns);
        assert_eq!(res.verified_images_total, 14 * turns);
        assert_eq!(res.image_order_mismatches, 0, "[{label}] image order mismatch");
        assert_eq!(
            res.verified_tool_results_total, turns,
            "[{label}] tool result missing"
        );
        assert_eq!(res.last_turn_images, 14);
        assert_eq!(res.last_turn_history_turns, turns);
        assert_eq!(
            res.db_recorded_upload_bytes, res.wire_upload_bytes,
            "[{label}] DB totalUploadBytes vs upstream wire mismatch"
        );
        assert_eq!(
            res.db_recorded_files_bytes, res.files_upload_bytes,
            "[{label}] DB filesUploadBytes vs upstream /v1/files mismatch"
        );
        results.push(res);
    }

    println!("\n==================== 14 图 ({b64_mib:.2} MiB) × 100 轮实测结果汇总 ====================");
    for r in &results {
        println!(
            "\n[{}]\n  应用层原始累计: {:.2} MiB ({:.3} GiB)\n  实际网络上传累计: {:.2} MiB ({:.3} GiB) [其中 Files API 上传 {:.2} MiB / {} 次, DB对账={:.2} MiB]\n  相对原始降幅: {:.2}% | DB净节省: {:.2} MiB\n  平均单次上传: {:.2} MiB ({:.1} KiB)\n  成功率: {}/100 | 校验可解码图片: {}/1400 (末轮 {}/14, 顺序错位={}) | 工具结果保留: {}/100 | 末轮完整历史轮数: {}/100\n  首个有效输出延迟 (ms): avg={:.2} | p50={:.2} | p95={:.2}\n  CPU 耗时: {:.0} ms | 墙钟总耗时: {:.2} s | 进程峰值 RSS: {:.1} MiB\n  图片缓存命中率: {:.1}% | 增量命中轮次: {} | file_id 引用次数: {} | 压缩请求次数: {} | /responses 总请求: {}",
            r.label,
            r.raw_app_bytes as f64 / (1024.0 * 1024.0),
            r.raw_app_bytes as f64 / (1024.0 * 1024.0 * 1024.0),
            r.wire_upload_bytes as f64 / (1024.0 * 1024.0),
            r.wire_upload_bytes as f64 / (1024.0 * 1024.0 * 1024.0),
            r.files_upload_bytes as f64 / (1024.0 * 1024.0),
            r.files_http_calls,
            r.db_recorded_upload_bytes as f64 / (1024.0 * 1024.0),
            r.reduction_pct,
            r.db_recorded_net_saved_bytes as f64 / (1024.0 * 1024.0),
            r.avg_wire_bytes / (1024.0 * 1024.0),
            r.avg_wire_bytes / 1024.0,
            r.success_turns,
            r.verified_images_total,
            r.last_turn_images,
            r.image_order_mismatches,
            r.verified_tool_results_total,
            r.last_turn_history_turns,
            r.avg_ttft_ms,
            r.p50_ttft_ms,
            r.p95_ttft_ms,
            r.cpu_delta_ms,
            r.wall_secs,
            r.peak_rss_mib,
            r.image_cache_hit_rate_pct,
            r.incremental_hits,
            r.file_id_refs,
            r.compressed_requests_seen,
            r.responses_http_calls,
        );
    }

    // 严格核对每个场景真实命中对应能力，杜绝“回退凑数通过”
    assert_eq!(results[0].incremental_hits, 0);
    assert_eq!(results[0].files_http_calls, 0);
    assert_eq!(results[0].compressed_requests_seen, 0);

    assert_eq!(results[1].incremental_hits, turns - 1);
    assert_eq!(results[1].files_http_calls, 0);
    assert!(
        results[1].reduction_pct >= 95.0,
        "stateful incremental reduction should be >= 95%, got {:.2}%",
        results[1].reduction_pct
    );

    assert_eq!(
        results[2].files_http_calls, 14,
        "authorized Files API benchmark must upload all 14 distinct images exactly once"
    );
    assert_eq!(
        results[2].file_id_refs,
        14 * (turns - 1),
        "authorized Files API benchmark must reuse file_id 14*99=1386 times"
    );
    assert!(
        results[2].reduction_pct >= 95.0,
        "files api reduction should be >= 95%, got {:.2}%",
        results[2].reduction_pct
    );

    assert!(results[3].compressed_requests_seen >= turns);
    assert_eq!(results[3].files_http_calls, 0);
    assert_eq!(results[4].compressed_requests_seen, 2);
    assert!(
        results[5].reduction_pct > results[3].reduction_pct,
        "DataSaver must reduce more than lossless-first Smart on stateless relay"
    );
    let _ = BodyCompressionMode::Auto;
}
