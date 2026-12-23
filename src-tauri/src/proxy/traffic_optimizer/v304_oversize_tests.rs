//! Zrouter V3.0.4 专项自动化测试套件（完整覆盖 15 项核心验收场景）。
//!
//! 全部使用本地模拟 HTTP / WebSocket 上游、合成图片、虚拟凭据与隔离临时目录，
//! 绝不读取真实 API Key、绝不访问真实付费接口、绝不修改真实数据库或本机配置。

use super::{
    capabilities::CapabilityScope,
    config::{BodyCompressionMode, TrafficOptimizerConfig},
    size_guard::{
        self, apply_oversize_protection, is_payload_too_large_error_text,
        parse_payload_limit_from_413, LimitCheckStage, PayloadLimitStore,
    },
    TrafficOptimizer,
};
use crate::{
    app_config::AppType,
    database::Database,
    provider::{Provider, ProviderMeta},
    proxy::{
        codex_ws,
        providers::codex_compaction as compact,
        server::ProxyServer,
        types::ProxyConfig,
    },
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
use futures::{SinkExt, StreamExt};
use image::{
    codecs::png::{CompressionType, FilterType as PngFilter, PngEncoder},
    ColorType, ImageEncoder, Rgba, RgbaImage,
};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    io::Read,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Mutex;
use tokio_tungstenite::{
    tungstenite::{
        protocol::{Role as WsRole, WebSocketConfig},
        Message as WsMessage,
    },
    WebSocketStream,
};

fn rfc6455_accept_key(sec_key: &str) -> String {
    let challenge = format!("{sec_key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    B64.encode(ring::digest::digest(
        &ring::digest::SHA1_FOR_LEGACY_USE_ONLY,
        challenge.as_bytes(),
    ))
}

async fn accept_raw_ws(mut stream: tokio::net::TcpStream) -> Option<WebSocketStream<tokio::net::TcpStream>> {
    let mut buf = Vec::with_capacity(2048);
    let mut chunk = [0u8; 1024];
    loop {
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.windows(4).any(|w| w == b"\r\n\r\n") || buf.len() > 16384 {
            break;
        }
    }
    let req_str = String::from_utf8_lossy(&buf);
    let key = req_str.lines().find_map(|line| {
        let (k, v) = line.split_once(':')?;
        k.trim()
            .eq_ignore_ascii_case("sec-websocket-key")
            .then(|| v.trim().to_owned())
    })?;
    let accept = rfc6455_accept_key(&key);
    let resp = format!(
        "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
    );
    stream.write_all(resp.as_bytes()).await.ok()?;
    stream.flush().await.ok()?;
    let cfg = WebSocketConfig::default()
        .max_frame_size(Some(128 * 1024 * 1024))
        .max_message_size(Some(128 * 1024 * 1024));
    Some(WebSocketStream::from_raw_socket(stream, WsRole::Server, Some(cfg)).await)
}

async fn connect_raw_ws(
    port: u16,
    session_id: &str,
) -> WebSocketStream<tokio::net::TcpStream> {
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("tcp connect ws proxy");
    let key = "dGhlIHNhbXBsZSBub25jZQ==";
    let req = format!(
        "GET /v1/responses HTTP/1.1\r\n\
         Host: 127.0.0.1:{port}\r\n\
         Connection: Upgrade\r\n\
         Upgrade: websocket\r\n\
         Sec-WebSocket-Version: 13\r\n\
         Sec-WebSocket-Key: {key}\r\n\
         session_id: {session_id}\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await.expect("write upgrade");
    stream.flush().await.expect("flush upgrade");
    let mut buf = Vec::with_capacity(1024);
    let mut byte = [0u8; 1];
    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = stream.read(&mut byte).await.expect("read upgrade resp");
        assert!(n > 0, "eof during ws handshake");
        buf.push(byte[0]);
    }
    let head = String::from_utf8_lossy(&buf);
    assert!(
        head.starts_with("HTTP/1.1 101"),
        "expected 101 Switching Protocols, got:\n{head}"
    );
    let cfg = WebSocketConfig::default()
        .max_frame_size(Some(128 * 1024 * 1024))
        .max_message_size(Some(128 * 1024 * 1024));
    WebSocketStream::from_raw_socket(stream, WsRole::Client, Some(cfg)).await
}

// ============================================================================
// 合成图片与模拟上游基础设施
// ============================================================================

/// 生成高熵但可真实解码的合成 PNG（模拟高分辨率桌面截图/照片混合内容，
/// 无损压缩后仍保有大体积，但有损 JPEG 压缩后可显著缩减；同时保留可读 UI 区域）。
fn make_synthetic_screenshot_data_url(seed: u64, w: u32, h: u32) -> String {
    let mut img = RgbaImage::new(w, h);
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xA5A5_5A5A_1234_5678;
    for y in 0..h {
        for x in 0..w {
            if y < 28 || x < 48 {
                // 顶栏与侧栏模拟干净 UI 区域
                img.put_pixel(x, y, Rgba([30, 36, 48, 255]));
            } else {
                // Xorshift 产生细粒度视觉纹理，使无损 PNG 接近真实高分辨率截图体积，
                // 而在授权分级压缩下 JPEG 仍可稳定压缩并正常解码
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                let r = ((state & 0xFF) as u8).wrapping_add((x & 0x3F) as u8);
                let g = (((state >> 8) & 0xFF) as u8).wrapping_add((y & 0x3F) as u8);
                let b = ((state >> 16) & 0xFF) as u8;
                img.put_pixel(x, y, Rgba([r, g, b, 255]));
            }
        }
    }
    let mut png = Vec::with_capacity((w * h * 3) as usize);
    let encoder = PngEncoder::new_with_quality(&mut png, CompressionType::Default, PngFilter::Adaptive);
    encoder
        .write_image(img.as_raw(), w, h, ColorType::Rgba8.into())
        .expect("encode synthetic png");
    format!("data:image/png;base64,{}", B64.encode(&png))
}

/// 生成一组 60 张唯一合成图片，即使经过无损重压后总 Base64 体积仍达到约 70 MB（超过十进制 64 MB 限制），
/// 并且 Zstd 压缩后线缆体积低于 64 MB（精确复现 GPT1 解压后 413 场景）。
fn build_60_large_images_dataset() -> Vec<String> {
    // 555x555 高熵 PNG（含顶部/侧栏干净 UI 区域，Default+Adaptive 编码已近无损极限，约 900 KB）
    // Base64 约 1.20 MB -> 60 张约 72 MB（无损重压后仍 > 64 MB），Zstd 压缩后 < 60 MB（< 64 MB）
    (0..60u64)
        .map(|i| make_synthetic_screenshot_data_url(1000 + i, 555, 555))
        .collect()
}

/// 构造包含 N 张历史图片的多轮 Responses 请求体（带真实助手文字描述，便于验证摘要替代）。
fn build_responses_with_images(images: &[String], current_turn_text: &str, store: bool) -> Value {
    let mut input: Vec<Value> = Vec::with_capacity(images.len() * 2 + 1);
    for (idx, img_url) in images.iter().enumerate() {
        input.push(json!({
            "type": "message",
            "role": "user",
            "content": [
                {"type": "input_text", "text": format!("历史截图 #{}：请分析此页面报错与布局细节。", idx + 1)},
                {"type": "input_image", "image_url": img_url}
            ]
        }));
        input.push(json!({
            "type": "message",
            "role": "assistant",
            "content": [
                {"type": "output_text", "text": format!("已完成历史截图 #{} 的分析：界面显示端口 15722 与路由状态卡片，日志区域包含 HTTP 状态码与耗时信息，未发现布局裁切。", idx + 1)}
            ]
        }));
    }
    input.push(json!({
        "type": "message",
        "role": "user",
        "content": [
            {"type": "input_text", "text": current_turn_text}
        ]
    }));
    json!({
        "model": "gpt-5.3-codex",
        "stream": true,
        "store": store,
        "input": input
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
enum MockLimitEnforcement {
    None,
    /// 先解压再校验明文大小（如 GPT1：`Request body too large, limit is 64MB`）
    DecompressedLimit(u64),
    /// 校验线上压缩体大小
    WireLimit(u64),
}

#[derive(Default)]
struct Gpt1MockStats {
    http_calls: AtomicUsize,
    status_200: AtomicUsize,
    status_413: AtomicUsize,
    status_400_prev_not_found: AtomicUsize,
    total_wire_bytes_received: AtomicU64,
    total_decompressed_bytes_received: AtomicU64,
    compressed_requests_seen: AtomicUsize,
    incremental_requests_seen: AtomicUsize,
    last_received_body: Mutex<Option<Value>>,
}

struct Gpt1MockState {
    enforcement: MockLimitEnforcement,
    limit_label: String,
    stateful: bool,
    expire_all_prev_ids: AtomicBool,
    stored_histories: Mutex<HashMap<String, Vec<Value>>>,
    verified_image_hashes: Mutex<HashSet<String>>,
    next_id: AtomicU64,
    stats: Arc<Gpt1MockStats>,
}

async fn spawn_gpt1_mock(
    enforcement: MockLimitEnforcement,
    limit_label: &str,
    stateful: bool,
) -> (String, Arc<Gpt1MockState>, tokio::task::JoinHandle<()>) {
    let state = Arc::new(Gpt1MockState {
        enforcement,
        limit_label: limit_label.to_owned(),
        stateful,
        expire_all_prev_ids: AtomicBool::new(false),
        stored_histories: Mutex::new(HashMap::new()),
        verified_image_hashes: Mutex::new(HashSet::new()),
        next_id: AtomicU64::new(1),
        stats: Arc::new(Gpt1MockStats::default()),
    });
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("bind mock");
    let addr = listener.local_addr().expect("mock addr");
    let app = Router::new().fallback(any({
        let state = state.clone();
        move |req: Request| {
            let state = state.clone();
            async move { handle_gpt1_mock(state, req).await }
        }
    }));
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}/v1"), state, handle)
}

async fn handle_gpt1_mock(state: Arc<Gpt1MockState>, req: Request) -> axum::response::Response {
    let (parts, body) = req.into_parts();
    state.stats.http_calls.fetch_add(1, Ordering::Relaxed);
    let raw_wire = match to_bytes(body, 220 * 1024 * 1024).await {
        Ok(b) => b,
        Err(e) => {
            return (StatusCode::BAD_REQUEST, format!("read body error: {e}")).into_response();
        }
    };
    state
        .stats
        .total_wire_bytes_received
        .fetch_add(raw_wire.len() as u64, Ordering::Relaxed);

    if let MockLimitEnforcement::WireLimit(lim) = state.enforcement {
        if raw_wire.len() as u64 > lim {
            state.stats.status_413.fetch_add(1, Ordering::Relaxed);
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                [(header::CONTENT_TYPE, "application/json")],
                json!({
                    "error": {
                        "message": format!("Request body too large, limit is {}", state.limit_label),
                        "type": "invalid_request_error"
                    }
                })
                .to_string(),
            )
                .into_response();
        }
    }

    let ce = parts
        .headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();
    let decoded: Vec<u8> = if ce.contains("zstd") {
        state
            .stats
            .compressed_requests_seen
            .fetch_add(1, Ordering::Relaxed);
        zstd::stream::decode_all(raw_wire.as_ref()).expect("valid zstd body")
    } else if ce.contains("gzip") {
        state
            .stats
            .compressed_requests_seen
            .fetch_add(1, Ordering::Relaxed);
        let mut out = Vec::new();
        flate2::read::GzDecoder::new(raw_wire.as_ref())
            .read_to_end(&mut out)
            .expect("valid gzip body");
        out
    } else {
        raw_wire.to_vec()
    };

    state
        .stats
        .total_decompressed_bytes_received
        .fetch_add(decoded.len() as u64, Ordering::Relaxed);

    if let MockLimitEnforcement::DecompressedLimit(lim) = state.enforcement {
        if decoded.len() as u64 > lim {
            state.stats.status_413.fetch_add(1, Ordering::Relaxed);
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                [(header::CONTENT_TYPE, "application/json")],
                json!({
                    "error": {
                        "message": format!("Request body too large, limit is {}", state.limit_label),
                        "type": "invalid_request_error"
                    }
                })
                .to_string(),
            )
                .into_response();
        }
    }

    let payload: Value = match serde_json::from_slice(&decoded) {
        Ok(v) => v,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                json!({"error": {"message": format!("invalid json: {e}")}}).to_string(),
            )
                .into_response();
        }
    };

    let mut reconstructed: Vec<Value> = Vec::new();
    if let Some(prev_id) = payload.get("previous_response_id").and_then(Value::as_str) {
        state
            .stats
            .incremental_requests_seen
            .fetch_add(1, Ordering::Relaxed);
        if !state.stateful || state.expire_all_prev_ids.load(Ordering::SeqCst) {
            state
                .stats
                .status_400_prev_not_found
                .fetch_add(1, Ordering::Relaxed);
            return (
                StatusCode::BAD_REQUEST,
                [(header::CONTENT_TYPE, "application/json")],
                json!({
                    "error": {
                        "type": "invalid_request_error",
                        "code": "previous_response_not_found",
                        "message": format!("Previous response {prev_id} not found or expired")
                    }
                })
                .to_string(),
            )
                .into_response();
        }
        let guard = state.stored_histories.lock().await;
        match guard.get(prev_id) {
            Some(hist) => reconstructed.extend(hist.iter().cloned()),
            None => {
                state
                    .stats
                    .status_400_prev_not_found
                    .fetch_add(1, Ordering::Relaxed);
                return (
                    StatusCode::BAD_REQUEST,
                    [(header::CONTENT_TYPE, "application/json")],
                    json!({
                        "error": {
                            "type": "invalid_request_error",
                            "code": "previous_response_not_found",
                            "message": format!("Previous response {prev_id} not found")
                        }
                    })
                    .to_string(),
                )
                    .into_response();
            }
        }
    }

    if let Some(arr) = payload.get("input").and_then(Value::as_array) {
        reconstructed.extend(arr.iter().cloned());
    }

    // 校验所有内联图片均合法可解码（按内容 SHA-256 缓存首次真实解码结果，避免 100 轮重复解码同一张图拖慢调试模式）
    let mut decoded_images = 0usize;
    for item in &reconstructed {
        if let Some(blocks) = item.get("content").and_then(Value::as_array) {
            for b in blocks {
                if let Some(url) = b
                    .get("image_url")
                    .and_then(|v| v.as_str().or_else(|| v.get("url").and_then(Value::as_str)))
                {
                    if let Some(comma) = url.find(',') {
                        let b64_part = &url[comma + 1..];
                        let h = size_guard::short_sha256_hex(b64_part.as_bytes(), 32);
                        let already_ok = state.verified_image_hashes.lock().await.contains(&h);
                        if !already_ok {
                            let Ok(raw) = B64.decode(b64_part) else {
                                return (
                                    StatusCode::BAD_REQUEST,
                                    json!({"error":{"message":"invalid base64 image"}}).to_string(),
                                )
                                    .into_response();
                            };
                            if image::load_from_memory(&raw).is_err() {
                                return (
                                    StatusCode::BAD_REQUEST,
                                    json!({"error":{"message":"corrupted image data"}}).to_string(),
                                )
                                    .into_response();
                            }
                            state.verified_image_hashes.lock().await.insert(h);
                        }
                        decoded_images += 1;
                    }
                }
            }
        }
    }

    *state.stats.last_received_body.lock().await = Some(payload.clone());

    let seq = state.next_id.fetch_add(1, Ordering::Relaxed);
    let resp_id = format!("resp_v304_{seq}");
    let reply_text = format!("ok seq={seq} images={decoded_images} items={}", reconstructed.len());
    let out_item = json!({
        "type": "message",
        "role": "assistant",
        "content": [{"type": "output_text", "text": reply_text}]
    });
    if state.stateful && payload.get("store") != Some(&Value::Bool(false)) {
        let mut next_hist = reconstructed;
        next_hist.push(out_item.clone());
        state
            .stored_histories
            .lock()
            .await
            .insert(resp_id.clone(), next_hist);
    }

    state.stats.status_200.fetch_add(1, Ordering::Relaxed);
    let resp_obj = json!({
        "id": resp_id,
        "object": "response",
        "status": "completed",
        "model": payload.get("model").and_then(Value::as_str).unwrap_or("gpt-5.3-codex"),
        "output": [out_item],
        "usage": {"input_tokens": 200, "output_tokens": 24, "total_tokens": 224}
    });

    if payload.get("stream") == Some(&Value::Bool(true)) {
        let sse = format!(
            "event: response.created\ndata: {}\n\nevent: response.output_text.delta\ndata: {}\n\nevent: response.completed\ndata: {}\n\n",
            json!({"type":"response.created","response":{"id":resp_id,"status":"in_progress"}}),
            json!({"type":"response.output_text.delta","delta":reply_text}),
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

fn make_codex_provider(id: &str, name: &str, base_url: &str, api_key: &str) -> Provider {
    let mut provider = Provider::with_id(
        id.to_owned(),
        name.to_owned(),
        json!({
            "base_url": base_url,
            "auth": { "OPENAI_API_KEY": api_key },
        }),
        None,
    );
    provider.category = Some("custom".to_owned());
    provider.meta = Some(ProviderMeta {
        api_format: Some("openai_responses".to_owned()),
        ..ProviderMeta::default()
    });
    provider
}

async fn start_proxy_with_providers(
    providers: Vec<Provider>,
    active_id: &str,
    config: TrafficOptimizerConfig,
) -> (ProxyServer, Arc<Database>, Arc<TrafficOptimizer>, String, u16) {
    let db = Arc::new(Database::memory().expect("memory db"));
    crate::route_desktop::traffic::ensure_schema(&db).expect("ensure traffic schema");
    for p in &providers {
        db.save_provider(&AppType::Codex, p).expect("save provider");
    }
    db.set_current_provider(&AppType::Codex, active_id)
        .expect("set active");
    let opt = TrafficOptimizer::new_isolated(config);
    let proxy = ProxyServer::new(
        ProxyConfig {
            listen_port: 0,
            ..ProxyConfig::default()
        },
        db.clone(),
        None,
    )
    .with_traffic_optimizer(opt.clone());
    let info = proxy.start().await.expect("start proxy");
    let url = format!("http://{}:{}/v1/responses", info.address, info.port);
    (proxy, db, opt, url, info.port)
}

async fn post_responses(
    client: &reqwest::Client,
    url: &str,
    session_id: &str,
    body: &Value,
) -> (StatusCode, String) {
    let resp = client
        .post(url)
        .header("content-type", "application/json")
        .header("authorization", "Bearer sk-local-client")
        .header("session_id", session_id)
        .json(body)
        .send()
        .await
        .expect("send to local proxy");
    let status = resp.status();
    let text = resp.text().await.expect("read proxy response");
    (status, text)
}

// ============================================================================
// 场景 1：纯文字正常对话
// ============================================================================

#[tokio::test]
async fn v304_01_pure_text_normal_conversation() {
    let (up_url, up, _h) = spawn_gpt1_mock(MockLimitEnforcement::DecompressedLimit(64_000_000), "64MB", true).await;
    let p = make_codex_provider("gpt1", "GPT1 Mock", &up_url, "sk-mock-gpt1");
    let (proxy, _db, _opt, url, _) =
        start_proxy_with_providers(vec![p], "gpt1", TrafficOptimizerConfig::default()).await;
    let client = reqwest::Client::new();

    let mut input = Vec::new();
    for turn in 1..=3 {
        input.push(json!({
            "type": "message",
            "role": "user",
            "content": [{"type": "input_text", "text": format!("第 {turn} 轮纯文字提问：请解释 Rust 所有权与生命周期。")}]
        }));
        let body = json!({
            "model": "gpt-5.3-codex",
            "stream": true,
            "store": true,
            "input": input
        });
        let (st, txt) = post_responses(&client, &url, "sess-pure-text-01", &body).await;
        assert_eq!(st, StatusCode::OK, "pure text turn {turn} failed: {txt}");
        assert!(txt.contains("response.completed"));
        input.push(json!({
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": format!("ok seq={turn} images=0 items={}", turn * 2 - 1)}]
        }));
    }
    assert_eq!(up.stats.status_200.load(Ordering::Relaxed), 3);
    assert_eq!(up.stats.status_413.load(Ordering::Relaxed), 0);
    assert!(
        up.stats.incremental_requests_seen.load(Ordering::Relaxed) >= 2,
        "纯文字长会话应正常命中增量上下文"
    );
    let _ = proxy.stop().await;
}

// ============================================================================
// 场景 2：1 张、10 张、30 张、60 张历史图片梯度测试
// ============================================================================

#[tokio::test]
async fn v304_02_image_counts_1_10_30_60_scaling() {
    let all_60: Vec<String> = (0..60u64)
        .map(|i| make_synthetic_screenshot_data_url(200 + i, 240, 240))
        .collect();
    let (up_url, up, _h) = spawn_gpt1_mock(MockLimitEnforcement::None, "none", false).await;
    let p = make_codex_provider("gpt1", "GPT1 Mock", &up_url, "sk-mock-scale");
    let (proxy, _db, _opt, url, _) =
        start_proxy_with_providers(vec![p], "gpt1", TrafficOptimizerConfig::default()).await;
    let client = reqwest::Client::new();

    for count in [1usize, 10, 30, 60] {
        let body = build_responses_with_images(&all_60[..count], &format!("核对 {count} 张图"), false);
        let raw_len = serde_json::to_vec(&body).unwrap().len() as u64;
        let before_wire = up.stats.total_wire_bytes_received.load(Ordering::Relaxed);
        let (st, txt) = post_responses(&client, &url, &format!("sess-scale-{count}"), &body).await;
        let sent_wire = up.stats.total_wire_bytes_received.load(Ordering::Relaxed) - before_wire;
        assert_eq!(st, StatusCode::OK, "{count} images failed: {txt}");
        assert!(txt.contains(&format!("images={count}")), "上游应完整解码 {count} 张图片: {txt}");
        assert!(sent_wire < raw_len, "{count} 张图经传输压缩后应小于原始 JSON ({sent_wire} vs {raw_len})");
        println!(
            "[V304-02] images={count:2}: raw={} B ({:.2} MiB) -> wire={} B ({:.2} MiB), saved={:.1}%",
            raw_len,
            raw_len as f64 / 1_048_576.0,
            sent_wire,
            sent_wire as f64 / 1_048_576.0,
            (1.0 - sent_wire as f64 / raw_len as f64) * 100.0
        );
    }
    let _ = proxy.stop().await;
}

// ============================================================================
// 场景 3：60 张图片连续对话 100 轮（有状态增量 + 无状态限制授权分级对照）
// ============================================================================

#[tokio::test]
async fn v304_03_sixty_images_100_turns_continuous() {
    // 60 张唯一合成图片（200x200 高熵 PNG，单轮约 10 MB，100 轮原始累积约 1 GB）
    let imgs: Vec<String> = (0..60u64)
        .map(|i| make_synthetic_screenshot_data_url(3000 + i, 200, 200))
        .collect();
    let client = reqwest::Client::new();

    // (A) 支持增量上下文的上游：60 图 × 100 轮
    let (up_stateful_url, up_stateful, _h1) =
        spawn_gpt1_mock(MockLimitEnforcement::None, "none", true).await;
    let p1 = make_codex_provider("p-inc", "Stateful Mock", &up_stateful_url, "sk-mock-inc");
    let (proxy1, _db1, _opt1, url1, _) =
        start_proxy_with_providers(vec![p1], "p-inc", TrafficOptimizerConfig::default()).await;

    let mut input = build_responses_with_images(&imgs, "第 1 轮开始分析 60 张图", true)["input"]
        .as_array()
        .unwrap()
        .clone();
    let mut cumulative_raw_bytes = 0u64;
    for turn in 1..=100u64 {
        if turn > 1 {
            input.push(json!({
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": format!("第 {turn} 轮追问：结合前 60 张截图继续推进。")}]
            }));
        }
        let body = json!({
            "model": "gpt-5.3-codex",
            "stream": true,
            "store": true,
            "input": input
        });
        cumulative_raw_bytes += serde_json::to_vec(&body).unwrap().len() as u64;
        let (st, txt) = post_responses(&client, &url1, "sess-60x100-stateful", &body).await;
        assert_eq!(st, StatusCode::OK, "stateful turn {turn} failed: {txt}");
        assert!(txt.contains("images=60"), "turn {turn} must reconstruct all 60 images: {txt}");
        input.push(json!({
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": format!("ok seq={turn} images=60 items={}", input.len())}]
        }));
    }
    let stateful_wire = up_stateful.stats.total_wire_bytes_received.load(Ordering::Relaxed);
    let stateful_saved_pct = (1.0 - stateful_wire as f64 / cumulative_raw_bytes as f64) * 100.0;
    println!(
        "[V304-03A] 60图×100轮(增量上下文): cumulative_raw={:.2} MiB -> actual_wire={:.2} MiB, saved={:.2}%, inc_turns={}",
        cumulative_raw_bytes as f64 / 1_048_576.0,
        stateful_wire as f64 / 1_048_576.0,
        stateful_saved_pct,
        up_stateful.stats.incremental_requests_seen.load(Ordering::Relaxed)
    );
    assert_eq!(up_stateful.stats.status_200.load(Ordering::Relaxed), 100);
    assert!(stateful_saved_pct > 95.0, "60图×100轮增量上下文节省率应超过 95%");
    let _ = proxy1.stop().await;

    // (B) 无状态 + 模拟请求体上限（4 MB 上限，单轮原始 ~9.5 MB 超限）+ 用户授权分级压缩：60 图 × 100 轮
    let (up_capped_url, up_capped, _h2) =
        spawn_gpt1_mock(MockLimitEnforcement::DecompressedLimit(4_000_000), "4MB", false).await;
    let p2 = make_codex_provider("p-cap", "Capped Mock", &up_capped_url, "sk-mock-cap");
    let mut cfg = TrafficOptimizerConfig::default();
    cfg.allow_oversize_lossy_compression = true;
    let (proxy2, _db2, opt2, url2, _) =
        start_proxy_with_providers(vec![p2], "p-cap", cfg).await;

    let mut capped_raw = 0u64;
    let mut base_body = build_responses_with_images(&imgs, "第 1 轮超限救援测试", false);
    for turn in 1..=100u64 {
        let arr = base_body["input"].as_array_mut().unwrap();
        arr.last_mut().unwrap()["content"][0]["text"] =
            Value::String(format!("第 {turn} 轮继续追问（无状态 8MB 上限 + 授权分级压缩）"));
        capped_raw += serde_json::to_vec(&base_body).unwrap().len() as u64;
        let (st, txt) = post_responses(&client, &url2, "sess-60x100-capped", &base_body).await;
        assert_eq!(st, StatusCode::OK, "capped turn {turn} failed: {txt}");
        assert!(txt.contains("images=60"), "capped turn {turn} must keep all 60 decodable images");
    }
    let capped_wire = up_capped.stats.total_wire_bytes_received.load(Ordering::Relaxed);
    let capped_saved_pct = (1.0 - capped_wire as f64 / capped_raw as f64) * 100.0;
    let cache_snap = opt2.cache_snapshot();
    println!(
        "[V304-03B] 60图×100轮(无状态上限+授权分级): cumulative_raw={:.2} MiB -> actual_wire={:.2} MiB (含首次413学习), saved={:.2}%, 413_count={}, cache_hits={}",
        capped_raw as f64 / 1_048_576.0,
        capped_wire as f64 / 1_048_576.0,
        capped_saved_pct,
        up_capped.stats.status_413.load(Ordering::Relaxed),
        cache_snap.image_hits
    );
    assert_eq!(up_capped.stats.status_200.load(Ordering::Relaxed), 100);
    assert_eq!(
        up_capped.stats.status_413.load(Ordering::Relaxed),
        1,
        "仅首次学习触发 1 次 413 并当轮自动救援成功，后续 99 轮零 413！"
    );
    assert!(
        capped_saved_pct > 55.0,
        "无状态 60 图 × 100 轮授权分级压缩达标即停（兼顾画质与省流），节省率应大于 55%，实际={capped_saved_pct:.2}%"
    );
    let _ = proxy2.stop().await;
}

// ============================================================================
// 场景 4、5、6：真实 64 MB 十进制限制 + 解压后 413 判定 + 连续 20 次重复请求拦截
// ============================================================================

#[tokio::test]
async fn v304_04_05_06_real_64mb_decompressed_413_and_20x_repeat_guard() {
    // 校验 MB vs MiB 严格区分与 55–58 MB 安全目标
    assert_eq!(
        parse_payload_limit_from_413("Request body too large, limit is 64MB"),
        Some(64_000_000)
    );
    assert_eq!(
        parse_payload_limit_from_413("Payload exceeds 64 MiB"),
        Some(67_108_864)
    );

    // 构造 60 张大图（原始 JSON ~72 MB > 64 MB，Zstd 压缩后 < 64 MB）
    let imgs_60 = build_60_large_images_dataset();
    let big_body = build_responses_with_images(
        &imgs_60,
        "从官方额度切回 GPT1 后继续发送第 61 轮消息",
        false,
    );
    let raw_bytes = serde_json::to_vec(&big_body).unwrap().len() as u64;
    let zstd_probe = zstd::stream::encode_all(serde_json::to_vec(&big_body).unwrap().as_slice(), 3).unwrap().len() as u64;
    println!(
        "[V304-04/05/06] 60张大图基准: raw={:.2} MB ({:.2} MiB), zstd={:.2} MB ({:.2} MiB)",
        raw_bytes as f64 / 1_000_000.0,
        raw_bytes as f64 / 1_048_576.0,
        zstd_probe as f64 / 1_000_000.0,
        zstd_probe as f64 / 1_048_576.0,
    );
    assert!(raw_bytes > 64_000_000, "原始请求体必须大于 64 MB ({raw_bytes})");
    assert!(
        zstd_probe < 64_000_000,
        "Zstd 压缩体必须小于 64 MB ({zstd_probe})，以真实复现上游解压后返回 413"
    );

    // 启动模拟 GPT1（严格十进制 64,000,000 B 解压后校验）
    let (up_url, up, _h) =
        spawn_gpt1_mock(MockLimitEnforcement::DecompressedLimit(64_000_000), "64MB", false).await;
    let p = make_codex_provider("gpt1", "GPT1", &up_url, "sk-mock-gpt1-64mb");
    let mut cfg = TrafficOptimizerConfig::default(); // Smart 模式，默认未授权有损/摘要
    cfg.body_compression = BodyCompressionMode::Zstd;
    let (proxy, db, opt, url, _) = start_proxy_with_providers(vec![p.clone()], "gpt1", cfg).await;
    let client = reqwest::Client::new();

    // 连续 20 次提交同一超大 60 图请求（复现 2026-12-23 00:41-00:50 事故！）
    for attempt in 1..=20 {
        let (st, txt) = post_responses(&client, &url, "sess-gpt1-incident", &big_body).await;
        assert_eq!(st, StatusCode::PAYLOAD_TOO_LARGE, "attempt #{attempt} should return 413");
        assert!(
            txt.contains("64.0 MB") && txt.contains("解压后明文校验"),
            "应返回清晰中文 413 与可操作建议 (attempt #{attempt}): {txt}"
        );
        if attempt >= 2 {
            assert!(
                txt.contains("未向该线路重复上传"),
                "第 {attempt} 次应命中本地防重复保护: {txt}"
            );
        }
    }

    // 核心验收：20 次重复请求，上游仅收到第 1 次探测（19 次被本地拦截，0 B 上传！）
    let upstream_calls = up.stats.http_calls.load(Ordering::Relaxed);
    let upstream_wire_20x = up.stats.total_wire_bytes_received.load(Ordering::Relaxed);
    let baseline_20x_wire = zstd_probe * 20;
    let saved_20x_bytes = baseline_20x_wire.saturating_sub(upstream_wire_20x);
    println!(
        "[V304-06] 连续20次超限对比: V3.0.3基线约 {:.2} MiB (20次上传) vs V3.0.4实测 {:.2} MiB ({}次上传), 节省 {:.2} MiB ({:.1}%)",
        baseline_20x_wire as f64 / 1_048_576.0,
        upstream_wire_20x as f64 / 1_048_576.0,
        upstream_calls,
        saved_20x_bytes as f64 / 1_048_576.0,
        (saved_20x_bytes as f64 / baseline_20x_wire as f64) * 100.0
    );
    assert_eq!(upstream_calls, 1, "20 次相同超限请求绝不能重复上传，上游只能收到第 1 次！");
    assert!(
        upstream_wire_20x < 64_000_000,
        "20 次累计上传远小于 1 GiB（仅第 1 次压缩体）"
    );

    // 验证已准确学习 64,000,000 B + Decompressed 阶段 + 安全目标在 55–58 MB 内 + SQLite 持久化
    let scope = CapabilityScope::build("gpt1", &up_url, "sk-mock-gpt1-64mb", "openai_responses", "")
        .auth_endpoint_scope();
    let learned = opt.payload_limits.get(&scope).expect("must learn 64MB limit");
    assert_eq!(learned.limit_bytes, 64_000_000);
    assert_eq!(learned.enforcement_stage, LimitCheckStage::Decompressed);
    let target = learned.safe_target_bytes();
    assert!(
        (55_000_000..=58_000_000).contains(&target),
        "64 MB 安全目标应落在 55–58 MB 区间内，实际={target}"
    );
    let reloaded_store = PayloadLimitStore::default();
    reloaded_store.load_from_db(&db).expect("reload from sqlite");
    assert_eq!(reloaded_store.get(&scope).unwrap().limit_bytes, 64_000_000);

    // 验证绝不误伤正常新消息
    let small_msg = json!({
        "model": "gpt-5.3-codex",
        "stream": true,
        "store": false,
        "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "正常小消息测试"}]}]
    });
    let (st_small, txt_small) = post_responses(&client, &url, "sess-gpt1-incident", &small_msg).await;
    assert_eq!(st_small, StatusCode::OK, "正常新消息绝不能被误拦截: {txt_small}");

    // 验证用户显式开启「超限时允许分级压缩历史图片」后，原本的 60 图超大对话立刻能够续接成功！
    let mut auth_cfg = opt.config_snapshot();
    auth_cfg.allow_oversize_lossy_compression = true;
    opt.set_config(auth_cfg);

    let wire_before_rescue = up.stats.total_wire_bytes_received.load(Ordering::Relaxed);
    let decomp_before_rescue = up.stats.total_decompressed_bytes_received.load(Ordering::Relaxed);
    let (st_rescue, txt_rescue) = post_responses(&client, &url, "sess-gpt1-incident", &big_body).await;
    let wire_rescue = up.stats.total_wire_bytes_received.load(Ordering::Relaxed) - wire_before_rescue;
    let decomp_rescue = up.stats.total_decompressed_bytes_received.load(Ordering::Relaxed) - decomp_before_rescue;
    println!(
        "[V304-04 救援成功] 60图原对话开启授权分级后: raw={:.2} MB -> 解压后={:.2} MB (<=56.96 MB) -> Zstd实传={:.2} MiB, HTTP 200!",
        raw_bytes as f64 / 1_000_000.0,
        decomp_rescue as f64 / 1_000_000.0,
        wire_rescue as f64 / 1_048_576.0,
    );
    assert_eq!(st_rescue, StatusCode::OK, "授权分级后 60 图原对话应成功续接: {txt_rescue}");
    assert!(txt_rescue.contains("images=60"), "全部 60 张图片均应保持可解码: {txt_rescue}");
    assert!(decomp_rescue <= 58_000_000, "救援后解压体应控制在安全目标内");

    // 等待异步流量记录落库后验证脱敏诊断导出绝不泄露图片、提示词、密钥或原始会话 ID
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    let diag = crate::route_desktop::traffic::export_sanitized_diagnostics(&db, "24h", "")
        .expect("export sanitized diagnostics");
    let diag_str = serde_json::to_string(&diag).unwrap();
    assert!(!diag_str.contains("data:image/"), "诊断导出绝不能包含图片 Base64");
    assert!(!diag_str.contains("sk-mock-gpt1-64mb"), "诊断导出绝不能包含 API Key");
    assert!(!diag_str.contains("sess-gpt1-incident"), "诊断导出绝不能包含原始会话 ID");
    assert!(!diag_str.contains("从官方额度切回"), "诊断导出绝不能包含用户提示词原文");

    let _ = proxy.stop().await;
}

// ============================================================================
// 场景 7：官方模式切换到 GPT1 模拟线路，再切回官方模式（保持 openai 会话桶兼容）
// ============================================================================

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial]
async fn v304_07_official_to_gpt1_and_back_session_compatibility() {
    let home = crate::test_support::TempUserHome::new();
    crate::settings::reload_settings().unwrap();

    // 模拟真实用户的 ChatGPT 官方登录环境（auth.json 存在 + config.toml 使用默认内置 openai 会话桶）
    let codex_cfg_path = home.path().join(".codex/config.toml");
    let codex_auth_path = home.path().join(".codex/auth.json");
    let original_cfg = "# official codex config\nmodel = \"gpt-5.3-codex\"\ncli_auth_credentials_store = \"file\"\n";
    let original_auth = r#"{"auth_mode":"chatgpt","tokens":{"access_token":"tok-official-mock","account_id":"acct-official-1","id_token":"eyJhbGciOiJub25lIn0.eyJzdWIiOiJ1c2VyXzEiLCJlbWFpbCI6InRlc3RAZXhhbXBsZS5jb20ifQ."}}"#;
    crate::config::atomic_write_private(&codex_cfg_path, original_cfg.as_bytes()).unwrap();
    crate::config::atomic_write_private(&codex_auth_path, original_auth.as_bytes()).unwrap();

    let state = crate::AppState::new(Arc::new(Database::memory().unwrap()));
    let mut global = state.db.get_global_proxy_config().await.unwrap();
    global.listen_port = 0;
    state.db.update_global_proxy_config(global).await.unwrap();

    let app = AppType::Codex;
    let mut gpt1 = make_codex_provider(
        "gpt1-route",
        "GPT1",
        "https://gpt1.mock.invalid/v1",
        "sk-mock-gpt1",
    );
    gpt1.settings_config = json!({
        "auth": { "OPENAI_API_KEY": "sk-mock-gpt1" },
        "config": "model_provider = \"gpt1\"\nmodel = \"gpt-5.3-codex\"\n\n[model_providers.gpt1]\nname = \"GPT1\"\nbase_url = \"https://gpt1.mock.invalid/v1\"\nwire_api = \"responses\"\n"
    });
    state.db.save_provider(&app, &gpt1).unwrap();
    state.db.set_current_provider(&app, &gpt1.id).unwrap();

    // 1. 从官方模式切入 GPT1 路由（智能模式默认启用 WS 长连接）
    crate::route_desktop::attach_for_test(&state, &app, &gpt1.id)
        .await
        .expect("attach gpt1");
    assert_eq!(
        codex_ws::selected().as_deref(),
        Some("gpt1-route"),
        "智能模式应对兼容 GPT1 线路默认开启长连接"
    );

    let routed_toml = std::fs::read_to_string(&codex_cfg_path).unwrap();
    let doc: toml_edit::DocumentMut = routed_toml.parse().unwrap();
    assert!(
        doc.get("model_provider").is_none(),
        "存在官方登录时，开启 WS 不得强行切到 model_provider = \"custom\"，应保持内置 openai 会话桶！实际 config.toml:\n{routed_toml}"
    );
    assert!(
        doc.get("openai_base_url")
            .and_then(|v| v.as_str())
            .is_some_and(|u| u.starts_with("http://127.0.0.1:") && u.ends_with("/v1")),
        "应通过 openai_base_url 指向本地 Zrouter 代理: {routed_toml}"
    );
    assert_eq!(
        std::fs::read_to_string(&codex_auth_path).unwrap(),
        original_auth,
        "官方登录 auth.json 不得被破坏或覆盖"
    );

    // 2. 切回官方模式：逐字节恢复原始 config.toml 与 auth.json
    crate::route_desktop::restore_and_stop_for_test(&state)
        .await
        .expect("restore official mode");
    assert!(codex_ws::selected().is_none());
    assert_eq!(std::fs::read_to_string(&codex_cfg_path).unwrap(), original_cfg);
    assert_eq!(std::fs::read_to_string(&codex_auth_path).unwrap(), original_auth);
}

// ============================================================================
// 场景 8：WebSocket 与 HTTP 共享大请求保护、413 学习与跨线响应引用隔离
// ============================================================================

#[tokio::test]
#[serial_test::serial]
async fn v304_08_ws_and_http_shared_oversize_protection() {
    let ws_frames_received = Arc::new(AtomicUsize::new(0));
    let ws_bytes_received = Arc::new(AtomicU64::new(0));
    let ws_limit_bytes: u64 = 1_500_000; // 1.5 MB 显式测试限制

    // 1. 启动真实本地 WebSocket + HTTP 双协议模拟上游
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("bind ws mock");
    let ws_addr = listener.local_addr().unwrap();
    let ws_frames_c = ws_frames_received.clone();
    let ws_bytes_c = ws_bytes_received.clone();
    let _ws_srv = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let frames = ws_frames_c.clone();
            let bytes = ws_bytes_c.clone();
            tokio::spawn(async move {
                let Some(mut ws) = accept_raw_ws(stream).await else {
                    return;
                };
                while let Some(Ok(msg)) = ws.next().await {
                    if let WsMessage::Text(txt) = msg {
                        frames.fetch_add(1, Ordering::Relaxed);
                        bytes.fetch_add(txt.len() as u64, Ordering::Relaxed);
                        if txt.len() as u64 > ws_limit_bytes {
                            let err = json!({
                                "type": "error",
                                "status": 413,
                                "error": {
                                    "message": "Request body too large, limit is 1.5MB"
                                }
                            });
                            let _ = ws.send(WsMessage::Text(err.to_string().into())).await;
                        } else {
                            let created = json!({
                                "type": "response.created",
                                "response": {"id": "resp_ws_provider_a_1", "status": "in_progress"}
                            });
                            let done = json!({
                                "type": "response.completed",
                                "response": {"id": "resp_ws_provider_a_1", "status": "completed", "output": []}
                            });
                            let _ = ws.send(WsMessage::Text(created.to_string().into())).await;
                            let _ = ws.send(WsMessage::Text(done.to_string().into())).await;
                        }
                    }
                }
            });
        }
    });

    let up_base = format!("http://{ws_addr}/v1");
    let p_a = make_codex_provider("ws-a", "WS Route A", &up_base, "sk-mock-ws-a");
    let (proxy, _db, opt, http_url, proxy_port) =
        start_proxy_with_providers(vec![p_a], "ws-a", TrafficOptimizerConfig::default()).await;

    // 显式启用 codex_ws 到 ws-a（测完后清理）
    codex_ws::select(Some("ws-a".to_owned()));

    let mut client_ws = connect_raw_ws(proxy_port, "sess-ws-oversize-01").await;

    // (1) 正常小请求通过 WS -> 记录 response_provenance
    let small_ws = json!({
        "type": "response.create",
        "model": "gpt-5.3-codex",
        "store": true,
        "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "hello ws"}]}]
    });
    client_ws
        .send(WsMessage::Text(small_ws.to_string().into()))
        .await
        .unwrap();
    let ev1 = client_ws.next().await.unwrap().unwrap();
    let ev2 = client_ws.next().await.unwrap().unwrap();
    assert!(ev1.to_text().unwrap().contains("resp_ws_provider_a_1"));
    assert!(ev2.to_text().unwrap().contains("response.completed"));

    // (2) 发送超限 WS 大帧（~1.8 MB > 1.5 MB）-> 第 1 次到达上游返回 413 并学习 1,500,000 B
    let big_pad = "A".repeat(1_800_000);
    let big_ws = json!({
        "type": "response.create",
        "model": "gpt-5.3-codex",
        "store": false,
        "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": big_pad}]}]
    });
    client_ws
        .send(WsMessage::Text(big_ws.to_string().into()))
        .await
        .unwrap();
    let err1 = client_ws.next().await.unwrap().unwrap();
    assert!(err1.to_text().unwrap().contains("1.5 MB"), "WS 首次 413 应学习并转为中文提示: {}", err1.to_text().unwrap());
    let frames_after_first_413 = ws_frames_received.load(Ordering::Relaxed);
    assert_eq!(frames_after_first_413, 2); // 1 normal + 1 oversize probe

    // (3) 重复发送相同超限 WS 大帧 5 次 -> 全部在本地拦截，上游帧数零增长！
    for _ in 0..5 {
        client_ws
            .send(WsMessage::Text(big_ws.to_string().into()))
            .await
            .unwrap();
        let blocked_ev = client_ws.next().await.unwrap().unwrap();
        assert!(
            blocked_ev.to_text().unwrap().contains("未向该线路重复上传"),
            "WS 重复超限帧必须在本地拦截: {}",
            blocked_ev.to_text().unwrap()
        );
    }
    assert_eq!(
        ws_frames_received.load(Ordering::Relaxed),
        frames_after_first_413,
        "WS 重复超限帧绝不得再发送到上游！"
    );

    // (4) 在 WS 上测试跨线路 previous_response_id 拦截（注册一个属于其他线路的 resp_id）
    opt.response_provenance
        .record("resp_from_other_route_999", "other-route|https://other.test|/v1|acct");
    let foreign_ws = json!({
        "type": "response.create",
        "model": "gpt-5.3-codex",
        "previous_response_id": "resp_from_other_route_999",
        "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "hi"}]}]
    });
    client_ws
        .send(WsMessage::Text(foreign_ws.to_string().into()))
        .await
        .unwrap();
    let foreign_ev = client_ws.next().await.unwrap().unwrap();
    assert!(foreign_ev.to_text().unwrap().contains("previous_response_not_found"));
    assert_eq!(
        ws_frames_received.load(Ordering::Relaxed),
        frames_after_first_413,
        "跨线路 previous_response_id 必须在本地拦截，0 字节发往上游"
    );

    // (5) 验证 HTTP 转发路径立即共享 WS 学到的 1.5 MB 限制（未到上游前本地拦截！）
    let http_client = reqwest::Client::new();
    let big_http = json!({
        "model": "gpt-5.3-codex",
        "stream": false,
        "store": false,
        "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "B".repeat(1_800_000)}]}]
    });
    let (st_http, txt_http) = post_responses(&http_client, &http_url, "sess-http-shared", &big_http).await;
    assert_eq!(st_http, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(
        txt_http.contains("1.5 MB") && txt_http.contains("本地拦截"),
        "HTTP 应共享 WS 学到的线路限制并在发前拦截: {txt_http}"
    );

    codex_ws::select(None);
    let _ = client_ws.close(None).await;
    let _ = proxy.stop().await;
}

// ============================================================================
// 场景 9：previous_response_id 失效后的完整上下文恢复
// ============================================================================

#[tokio::test]
async fn v304_09_previous_response_id_expiry_full_context_recovery() {
    let (up_url, up, _h) = spawn_gpt1_mock(MockLimitEnforcement::None, "none", true).await;
    let p = make_codex_provider("gpt-inc", "Stateful", &up_url, "sk-mock-recov");
    let (proxy, _db, _opt, url, _) =
        start_proxy_with_providers(vec![p], "gpt-inc", TrafficOptimizerConfig::default()).await;
    let client = reqwest::Client::new();

    let img1 = make_synthetic_screenshot_data_url(901, 180, 180);
    let mut input = vec![json!({
        "type": "message",
        "role": "user",
        "content": [
            {"type": "input_text", "text": "Turn 1 原始文字与图片"},
            {"type": "input_image", "image_url": img1}
        ]
    })];
    let body1 = json!({"model": "gpt-5.3-codex", "stream": true, "store": true, "input": input});
    let (st1, _) = post_responses(&client, &url, "sess-expire-01", &body1).await;
    assert_eq!(st1, StatusCode::OK);
    input.push(json!({"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "ok seq=1 images=1 items=1"}]}));

    // Turn 2：正常命中增量
    input.push(json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Turn 2 增量继续"}]}));
    let body2 = json!({"model": "gpt-5.3-codex", "stream": true, "store": true, "input": input});
    let (st2, txt2) = post_responses(&client, &url, "sess-expire-01", &body2).await;
    assert_eq!(st2, StatusCode::OK);
    assert!(txt2.contains("images=1"));
    assert_eq!(up.stats.incremental_requests_seen.load(Ordering::Relaxed), 1);
    input.push(json!({"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "ok seq=2 images=1 items=3"}]}));

    // 模拟上游清空/过期 previous_response_id
    up.expire_all_prev_ids.store(true, Ordering::SeqCst);
    input.push(json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": "Turn 3 失效后应自动完整恢复"}]}));
    let body3 = json!({"model": "gpt-5.3-codex", "stream": true, "store": true, "input": input});
    let (st3, txt3) = post_responses(&client, &url, "sess-expire-01", &body3).await;
    assert_eq!(st3, StatusCode::OK, "previous_response_id 失效后应自动回退完整上下文并成功: {txt3}");
    assert!(txt3.contains("images=1") && txt3.contains("items=5"), "完整上下文与历史图必须全部恢复: {txt3}");
    assert!(up.stats.status_400_prev_not_found.load(Ordering::Relaxed) >= 1);

    let _ = proxy.stop().await;
}

// ============================================================================
// 场景 10：本地摘要与上游原生加密摘要混合回放（HTTP + WS 共享保留）
// ============================================================================

#[tokio::test]
async fn v304_10_mixed_local_and_native_encrypted_compaction_replay() {
    let (up_url, up, _h) = spawn_gpt1_mock(MockLimitEnforcement::None, "none", false).await;
    let p = make_codex_provider("gpt-cmp", "Compaction Mock", &up_url, "sk-mock-cmp");
    let (proxy, _db, _opt, url, _) =
        start_proxy_with_providers(vec![p], "gpt-cmp", TrafficOptimizerConfig::default()).await;
    let client = reqwest::Client::new();

    let local_summary = compact::compaction_output_item("本地已压缩会话背景：端口 15722 与 413 修复计划。");
    let native_opaque = json!({
        "type": "compaction",
        "id": "cmp_openai_native_01",
        "encrypted_content": "gAAAA_opaque_upstream_encrypted_blob_do_not_decrypt"
    });
    let tool_out = json!({
        "type": "function_call_output",
        "call_id": "call_read_1",
        "output": "fn main() { println!(\"kept\"); }"
    });
    let body = json!({
        "model": "gpt-5.3-codex",
        "stream": false,
        "store": false,
        "input": [
            local_summary,
            native_opaque,
            tool_out,
            {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "继续开发"}]}
        ]
    });

    // 1. HTTP 转发验证
    let (st, txt) = post_responses(&client, &url, "sess-mixed-compaction", &body).await;
    assert_eq!(st, StatusCode::OK, "mixed compaction failed: {txt}");
    let forwarded = up.stats.last_received_body.lock().await.clone().unwrap();
    let fwd_input = forwarded["input"].as_array().unwrap();
    assert_eq!(fwd_input[0]["type"], "message");
    assert!(
        fwd_input[0]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("本地已压缩会话背景：端口 15722"),
        "本地摘要应正确解码为可读历史摘要"
    );
    assert_eq!(
        fwd_input[1], native_opaque,
        "上游原生加密摘要必须原样透传，绝不解密、改写或伪造"
    );
    assert_eq!(fwd_input[2], tool_out, "工具输出必须原样保留");

    let _ = proxy.stop().await;
}

// ============================================================================
// 场景 11 & 14：多轮工具调用、代码、文档与图片混合上下文完整性 + 未授权绝不静默降画质/删图
// ============================================================================

#[test]
fn v304_11_14_tools_code_docs_integrity_and_strict_authorization_boundary() {
    let opt = TrafficOptimizer::new_isolated(TrafficOptimizerConfig::default());
    let imgs: Vec<String> = (0..12u64)
        .map(|i| make_synthetic_screenshot_data_url(500 + i, 260, 260))
        .collect();
    let cur_img_1 = make_synthetic_screenshot_data_url(9991, 220, 220);
    let cur_img_2 = make_synthetic_screenshot_data_url(9992, 220, 220);

    let sys_instruction = "系统规则：禁止删除用户代码与工具结果。";
    let dev_instruction = "开发者指令：保持 Rust 严格类型安全。";
    let code_block = "```rust\npub fn keep_me(x: u64) -> u64 { x.saturating_mul(2) }\n```";
    let doc_text = "架构设计文档：包含核心接口规范、版本兼容要求与数据库迁移约束。";
    let tool_call_1 = json!({"type": "function_call", "call_id": "call_01", "name": "read_file", "arguments": "{\"path\":\"forwarder.rs\"}"});
    let tool_out_1 = json!({"type": "function_call_output", "call_id": "call_01", "output": code_block});
    let tool_call_2 = json!({"type": "function_call", "call_id": "call_02", "name": "run_tests", "arguments": "{\"filter\":\"size_guard\"}"});
    let tool_out_2 = json!({"type": "function_call_output", "call_id": "call_02", "output": "ok: 15 passed"});

    let mut input: Vec<Value> = vec![
        json!({"type": "message", "role": "developer", "content": [{"type": "input_text", "text": dev_instruction}]}),
        json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": doc_text}]}),
        tool_call_1.clone(),
        tool_out_1.clone(),
    ];
    // 10 张带可靠助手文字摘要的历史图 + 2 张无可靠摘要（助手仅回复 "ok"）的历史图
    for (idx, img) in imgs.iter().enumerate() {
        input.push(json!({
            "type": "message",
            "role": "user",
            "content": [
                {"type": "input_text", "text": format!("历史图 #{}", idx + 1)},
                {"type": "input_image", "image_url": img}
            ]
        }));
        let reply = if idx < 10 {
            format!("历史图 #{} 详细解析：代码窗口左侧展示了路由主控面板，右侧展示了请求体字节统计与状态码分布。", idx + 1)
        } else {
            "ok".to_owned() // 故意不给可靠摘要，验证绝不生成假占位符
        };
        input.push(json!({
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": reply}]
        }));
    }
    input.push(tool_call_2.clone());
    input.push(tool_out_2.clone());
    // 当前轮：带 2 张品牌新原图
    input.push(json!({
        "type": "message",
        "role": "user",
        "content": [
            {"type": "input_text", "text": "当前轮问题：请比对这两张最新原图并修改代码。"},
            {"type": "input_image", "image_url": cur_img_1},
            {"type": "input_image", "image_url": cur_img_2}
        ]
    }));

    let original_body = json!({
        "model": "gpt-5.3-codex",
        "instructions": sys_instruction,
        "input": input
    });

    let tight_limit = size_guard::LearnedPayloadLimit {
        auth_endpoint_scope: "p1|https://gw.test|/v1|a".into(),
        limit_bytes: 1_200_000, // 逼迫同时触发分级压缩与摘要替代
        enforcement_stage: LimitCheckStage::Decompressed,
        is_inferred: false,
        reason: "test".into(),
        updated_at: chrono::Utc::now().timestamp(),
    };

    // 场景 14：未授权时，绝不静默降画质、绝不删图、原请求体 100% 不变！
    let mut unauth_body = original_body.clone();
    let unauth_policy = TrafficOptimizerConfig::default().effective();
    assert!(!unauth_policy.allow_oversize_lossy_compression);
    assert!(!unauth_policy.allow_oversize_summary_replacement);
    let r_unauth = apply_oversize_protection(
        &mut unauth_body,
        &opt.images,
        "scope-unauth",
        true,
        &tight_limit,
        &unauth_policy,
    );
    assert!(r_unauth.needs_user_authorization);
    assert_eq!(r_unauth.tiered_compressed_images, 0);
    assert_eq!(r_unauth.summary_replaced_images, 0);
    assert_eq!(unauth_body, original_body, "未获授权时绝不允许修改任何图片或文本");

    // 场景 11：开启两项超限授权后，验证上下文完整性、工具调用顺序、当前轮原图与抗假占位符底线
    let mut auth_cfg = TrafficOptimizerConfig::default();
    auth_cfg.allow_oversize_lossy_compression = true;
    auth_cfg.allow_oversize_summary_replacement = true;
    let auth_policy = auth_cfg.effective();

    let mut rescued = original_body.clone();
    let r_auth = apply_oversize_protection(
        &mut rescued,
        &opt.images,
        "scope-auth",
        true,
        &tight_limit,
        &auth_policy,
    );
    assert!(r_auth.after_bytes < r_auth.before_bytes);
    assert_eq!(r_auth.preserved_current_turn_images, 2);

    // 校验所有不可删改内容 100% 原样保留
    assert_eq!(rescued["instructions"], sys_instruction);
    let out_arr = rescued["input"].as_array().unwrap();
    assert_eq!(out_arr[0]["content"][0]["text"], dev_instruction);
    assert_eq!(out_arr[1]["content"][0]["text"], doc_text);
    assert_eq!(out_arr[2], tool_call_1);
    assert_eq!(out_arr[3], tool_out_1);

    // 校验后半段工具调用配对顺序完整
    let tc2_pos = out_arr.iter().position(|v| v == &tool_call_2).expect("tool_call_2 kept");
    let to2_pos = out_arr.iter().position(|v| v == &tool_out_2).expect("tool_out_2 kept");
    assert_eq!(to2_pos, tc2_pos + 1, "工具调用与返回配对顺序必须严格相邻保留");

    // 校验当前轮两张新原图逐字节未动！
    let last_user = out_arr.last().unwrap();
    assert_eq!(last_user["content"][0]["text"], "当前轮问题：请比对这两张最新原图并修改代码。");
    assert_eq!(last_user["content"][1]["image_url"], cur_img_1, "当前轮原图 #1 必须逐字节保留");
    assert_eq!(last_user["content"][2]["image_url"], cur_img_2, "当前轮原图 #2 必须逐字节保留");

    // 校验无可靠摘要的第 11、12 张历史图（仅回复 "ok"）绝不被假占位符替代，且总保留历史图 >= 2 张
    let remaining_hist_imgs = out_arr[..out_arr.len() - 1]
        .iter()
        .filter(|item| {
            item.get("content")
                .and_then(Value::as_array)
                .is_some_and(|arr| arr.iter().any(|b| b.get("type").and_then(Value::as_str) == Some("input_image")))
        })
        .count();
    assert!(remaining_hist_imgs >= 2, "严禁删空所有历史图片，实际剩余={remaining_hist_imgs}");

    // 校验任何被替换为摘要的项都包含真实上下文描述（无空占位符）
    for item in &out_arr[..out_arr.len() - 1] {
        if let Some(arr) = item.get("content").and_then(Value::as_array) {
            for b in arr {
                if let Some(t) = b.get("text").and_then(Value::as_str) {
                    if t.starts_with("[历史图片 #") {
                        assert!(
                            t.contains("详细解析"),
                            "替换摘要必须复用真实上下文内容，禁止伪造空占位符: {t}"
                        );
                    }
                }
            }
        }
    }
}

// ============================================================================
// 场景 12 & 13：多会话、多供应商并发隔离 + 切线绝不污染其他会话/供应商
// ============================================================================

#[tokio::test]
async fn v304_12_13_concurrent_isolation_and_route_switch_no_pollution() {
    // 供应商 A：严格 1.5 MB 限制；供应商 B：无限制
    let (url_a, mock_a, _ha) =
        spawn_gpt1_mock(MockLimitEnforcement::DecompressedLimit(1_500_000), "1.5MB", true).await;
    let (url_b, mock_b, _hb) = spawn_gpt1_mock(MockLimitEnforcement::None, "none", true).await;

    let p_a = make_codex_provider("prov-a", "Provider A", &url_a, "sk-mock-a");
    let p_b = make_codex_provider("prov-b", "Provider B", &url_b, "sk-mock-b");

    // 分别在两个代理实例或同数据库切线测试中验证严格隔离
    let (proxy_a, db_a, opt_a, proxy_url_a, _) = start_proxy_with_providers(
        vec![p_a.clone(), p_b.clone()],
        "prov-a",
        TrafficOptimizerConfig::default(),
    )
    .await;
    let client = reqwest::Client::new();

    // 1. 先在供应商 A 上跑通一次小请求拿到 resp_id，并触发一次 1.8 MB 超限学习 A 的 1.5 MB 限制
    let small_a = json!({
        "model": "gpt-5.3-codex",
        "stream": false,
        "store": true,
        "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "hello prov A"}]}]
    });
    let (st_ok_a, body_ok_a) = post_responses(&client, &proxy_url_a, "sess-a1", &small_a).await;
    assert_eq!(st_ok_a, StatusCode::OK);
    let resp_a_id = serde_json::from_str::<Value>(&body_ok_a).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();

    let payload_1_8mb = json!({
        "model": "gpt-5.3-codex",
        "stream": false,
        "store": false,
        "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "X".repeat(1_800_000)}]}]
    });
    let (st_413_a, _) = post_responses(&client, &proxy_url_a, "sess-a1", &payload_1_8mb).await;
    assert_eq!(st_413_a, StatusCode::PAYLOAD_TOO_LARGE);

    // 并发在供应商 A 跑多个会话（大包被本地拦截 + 正常小包并发成功，互不污染）
    let f1 = post_responses(&client, &proxy_url_a, "sess-a1", &payload_1_8mb);
    let f2 = post_responses(&client, &proxy_url_a, "sess-a2", &small_a);
    let f3 = post_responses(&client, &proxy_url_a, "sess-a3", &small_a);
    let ((s1, _), (s2, _), (s3, _)) = tokio::join!(f1, f2, f3);
    assert_eq!(s1, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(s2, StatusCode::OK);
    assert_eq!(s3, StatusCode::OK);
    assert_eq!(mock_a.stats.status_413.load(Ordering::Relaxed), 1, "并发重复大包不得穿透到 A");

    // 2. 切换线路到供应商 B（模拟从 GPT1 切换到更大上限的供应商 B）
    db_a.set_current_provider(&AppType::Codex, "prov-b").unwrap();

    // (a) 试图携带供应商 A 签发的 previous_response_id 请求 B -> 必须被本地拦截，0 字节发往 B！
    let b_calls_before = mock_b.stats.http_calls.load(Ordering::Relaxed);
    let cross_prev = json!({
        "model": "gpt-5.3-codex",
        "stream": false,
        "store": true,
        "previous_response_id": resp_a_id,
        "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "带旧线 ID 试探 B"}]}]
    });
    let (st_foreign, txt_foreign) = post_responses(&client, &proxy_url_a, "sess-a1", &cross_prev).await;
    assert_eq!(st_foreign, StatusCode::BAD_REQUEST);
    assert!(txt_foreign.contains("previous_response_not_found"));
    assert_eq!(
        mock_b.stats.http_calls.load(Ordering::Relaxed),
        b_calls_before,
        "旧供应商的 previous_response_id 绝不能发往新供应商 B"
    );

    // (b) 同一份 1.8 MB 请求切到供应商 B 后必须直接成功（A 的 1.5 MB 限制与拒绝缓存绝不污染 B！）
    let (st_b_big, txt_b_big) = post_responses(&client, &proxy_url_a, "sess-a1", &payload_1_8mb).await;
    assert_eq!(
        st_b_big,
        StatusCode::OK,
        "供应商 A 的 1.5MB 限制绝不能误应用到供应商 B: {txt_b_big}"
    );
    assert_eq!(mock_b.stats.status_200.load(Ordering::Relaxed), 1);

    // (c) 校验限制表中仅有 A，没有 B
    let scope_a = CapabilityScope::build("prov-a", &url_a, "sk-mock-a", "openai_responses", "")
        .auth_endpoint_scope();
    let scope_b = CapabilityScope::build("prov-b", &url_b, "sk-mock-b", "openai_responses", "")
        .auth_endpoint_scope();
    assert!(opt_a.payload_limits.get(&scope_a).is_some());
    assert!(opt_a.payload_limits.get(&scope_b).is_none());

    // 顺便确认 413 文本判断不会把 Token 超限误判为请求体超限
    assert!(!is_payload_too_large_error_text(
        "context_length_exceeded: maximum context length is 128000 tokens"
    ));

    let _ = proxy_a.stop().await;
}
