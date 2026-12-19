use super::{
    capabilities::{AutoState, CapabilityKind, CapabilityScope, ManualDecision},
    config::{BodyCompressionMode, TrafficMode, TrafficOptimizerConfig},
    stats::{AttemptKind, RequestOutcome, RequestTrafficAccumulator},
    TrafficOptimizer,
};
use crate::{
    app_config::AppType,
    database::Database,
    provider::{Provider, ProviderMeta},
    proxy::{server::ProxyServer, types::ProxyConfig},
    route_desktop::traffic,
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
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::Mutex;

fn synth_png_data_url(seed: u32, w: u32, h: u32) -> String {
    let mut img = RgbaImage::new(w, h);
    for (x, y, px) in img.enumerate_pixels_mut() {
        let p = if x < w / 4 {
            Rgba([28, 34, 46, 255])
        } else if (y / 12 + seed) % 3 == 0 && (x % 10) < 7 {
            Rgba([238, 122, 46, 255])
        } else {
            Rgba([20, 24, 34, 255])
        };
        *px = p;
    }
    let mut buf = Vec::new();
    PngEncoder::new_with_quality(&mut buf, CompressionType::Fast, PngFilter::NoFilter)
        .write_image(img.as_raw(), w, h, ColorType::Rgba8.into())
        .expect("encode png");
    format!("data:image/png;base64,{}", B64.encode(&buf))
}

#[derive(Clone)]
struct SpecUpstreamConfig {
    fail_incremental_with_502_html: bool,
    fail_all_with_503_after_502: bool,
    return_413_on_incremental: bool,
    return_401_always: bool,
    created_only_disconnect: bool,
    return_sse_failed_event: bool,
    return_sse_incomplete_event: bool,
    support_files_api: bool,
    files_redirect_target: Option<String>,
    expire_uploaded_files: Arc<AtomicBool>,
    slow_delay_ms: u64,
    stream_slow_before_completed_ms: u64,
}

impl Default for SpecUpstreamConfig {
    fn default() -> Self {
        Self {
            fail_incremental_with_502_html: false,
            fail_all_with_503_after_502: false,
            return_413_on_incremental: false,
            return_401_always: false,
            created_only_disconnect: false,
            return_sse_failed_event: false,
            return_sse_incomplete_event: false,
            support_files_api: false,
            files_redirect_target: None,
            expire_uploaded_files: Arc::new(AtomicBool::new(false)),
            slow_delay_ms: 0,
            stream_slow_before_completed_ms: 0,
        }
    }
}

#[derive(Default)]
struct SpecUpstreamTelemetry {
    total_wire_bytes_received: AtomicU64,
    files_wire_bytes_received: AtomicU64,
    responses_calls: AtomicUsize,
    files_calls: AtomicUsize,
    incremental_probes_seen: AtomicUsize,
    gzip_requests_seen: AtomicUsize,
    store_false_seen: AtomicUsize,
    store_true_seen: AtomicUsize,
    decoded_images_total: AtomicUsize,
    seen_file_ids: Mutex<Vec<String>>,
}

struct SpecUpstreamState {
    cfg: SpecUpstreamConfig,
    tel: Arc<SpecUpstreamTelemetry>,
    histories: Mutex<HashMap<String, Vec<Value>>>,
    files: Mutex<HashMap<String, (u32, u32)>>,
    next_id: AtomicU64,
}

async fn spawn_spec_upstream(
    cfg: SpecUpstreamConfig,
) -> (String, Arc<SpecUpstreamTelemetry>, tokio::task::JoinHandle<()>) {
    let tel = Arc::new(SpecUpstreamTelemetry::default());
    let state = Arc::new(SpecUpstreamState {
        cfg,
        tel: tel.clone(),
        histories: Mutex::new(HashMap::new()),
        files: Mutex::new(HashMap::new()),
        next_id: AtomicU64::new(1),
    });
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("bind");
    let addr = listener.local_addr().unwrap();
    let app = Router::new().fallback(any({
        let state = state.clone();
        move |req: Request| {
            let state = state.clone();
            async move { handle_spec_upstream(state, req).await }
        }
    }));
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}/v1"), tel, handle)
}

async fn handle_spec_upstream(
    state: Arc<SpecUpstreamState>,
    req: Request,
) -> axum::response::Response {
    let (parts, body) = req.into_parts();
    let path = parts.uri.path().to_owned();
    let raw = to_bytes(body, 200 * 1024 * 1024)
        .await
        .unwrap_or_default();
    state
        .tel
        .total_wire_bytes_received
        .fetch_add(raw.len() as u64, Ordering::Relaxed);

    if path.ends_with("/files") {
        state.tel.files_calls.fetch_add(1, Ordering::Relaxed);
        state
            .tel
            .files_wire_bytes_received
            .fetch_add(raw.len() as u64, Ordering::Relaxed);
        if let Some(ref target) = state.cfg.files_redirect_target {
            return (
                StatusCode::FOUND,
                [(header::LOCATION, target.as_str())],
                "",
            )
                .into_response();
        }
        if !state.cfg.support_files_api {
            return (
                StatusCode::NOT_FOUND,
                [(header::CONTENT_TYPE, "application/json")],
                r#"{"error":{"message":"files api unsupported"}}"#,
            )
                .into_response();
        }
        let fid = format!("file-spec-{}", state.next_id.fetch_add(1, Ordering::Relaxed));
        state.files.lock().await.insert(fid.clone(), (640, 400));
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            json!({"id": fid, "object": "file"}).to_string(),
        )
            .into_response();
    }

    state.tel.responses_calls.fetch_add(1, Ordering::Relaxed);
    if state.cfg.slow_delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(state.cfg.slow_delay_ms)).await;
    }
    if state.cfg.return_401_always {
        return (
            StatusCode::UNAUTHORIZED,
            [(header::CONTENT_TYPE, "application/json")],
            r#"{"error":{"message":"invalid api key"}}"#,
        )
            .into_response();
    }

    let enc = parts
        .headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();
    let decoded = if enc.contains("gzip") {
        state.tel.gzip_requests_seen.fetch_add(1, Ordering::Relaxed);
        let mut dec = flate2::read::GzDecoder::new(raw.as_ref());
        let mut out = Vec::new();
        dec.read_to_end(&mut out).unwrap();
        out
    } else if enc.contains("zstd") {
        zstd::stream::decode_all(raw.as_ref()).unwrap()
    } else {
        raw.to_vec()
    };

    let payload: Value = serde_json::from_slice(&decoded).unwrap_or(Value::Null);
    match payload.get("store") {
        Some(Value::Bool(false)) => {
            state.tel.store_false_seen.fetch_add(1, Ordering::Relaxed);
        }
        Some(Value::Bool(true)) => {
            state.tel.store_true_seen.fetch_add(1, Ordering::Relaxed);
        }
        _ => {}
    }

    let prev_id = payload
        .get("previous_response_id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    if prev_id.is_some() {
        state
            .tel
            .incremental_probes_seen
            .fetch_add(1, Ordering::Relaxed);
        if state.cfg.return_413_on_incremental {
            return (
                StatusCode::PAYLOAD_TOO_LARGE,
                [(header::CONTENT_TYPE, "application/json")],
                r#"{"error":{"message":"payload too large"}}"#,
            )
                .into_response();
        }
        if state.cfg.fail_incremental_with_502_html {
            return (
                StatusCode::BAD_GATEWAY,
                [(header::CONTENT_TYPE, "text/html; charset=UTF-8")],
                "<!DOCTYPE html><html><head><title>relay.test | 502: Bad gateway</title></head><body>502 Bad gateway</body></html>",
            )
                .into_response();
        }
    } else if state.cfg.fail_all_with_503_after_502
        && state.tel.incremental_probes_seen.load(Ordering::Relaxed) > 0
    {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::CONTENT_TYPE, "application/json")],
            r#"{"error":{"message":"backend pool temporarily unavailable"}}"#,
        )
            .into_response();
    }

    let mut full_input = Vec::new();
    if let Some(pid) = prev_id {
        if let Some(prior) = state.histories.lock().await.get(&pid) {
            full_input.extend(prior.iter().cloned());
        } else {
            return (
                StatusCode::BAD_REQUEST,
                [(header::CONTENT_TYPE, "application/json")],
                r#"{"error":{"message":"previous_response_id not found"}}"#,
            )
                .into_response();
        }
    }
    if let Some(arr) = payload.get("input").and_then(Value::as_array) {
        full_input.extend(arr.iter().cloned());
    }

    // 检查所有图片与 file_id
    for item in &full_input {
        if let Some(blocks) = item.get("content").and_then(Value::as_array) {
            for block in blocks {
                if block.get("type").and_then(Value::as_str) != Some("input_image") {
                    continue;
                }
                if let Some(fid) = block.get("file_id").and_then(Value::as_str) {
                    state.tel.seen_file_ids.lock().await.push(fid.to_owned());
                    if fid.starts_with("file-spec-")
                        && state.cfg.expire_uploaded_files.load(Ordering::Relaxed)
                    {
                        return (
                            StatusCode::NOT_FOUND,
                            [(header::CONTENT_TYPE, "application/json")],
                            r#"{"error":{"message":"no such file: file expired"}}"#,
                        )
                            .into_response();
                    }
                    state
                        .tel
                        .decoded_images_total
                        .fetch_add(1, Ordering::Relaxed);
                } else if let Some(url) = block.get("image_url").and_then(Value::as_str) {
                    if let Some(comma) = url.find(',') {
                        if let Ok(bytes) = B64.decode(&url[comma + 1..]) {
                            if image::load_from_memory(&bytes).is_ok() {
                                state
                                    .tel
                                    .decoded_images_total
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                }
            }
        }
    }

    let resp_id = format!("resp_spec_{}", state.next_id.fetch_add(1, Ordering::Relaxed));
    let model = payload
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("gpt-5.3-codex");
    let assistant_item = json!({
        "type": "message",
        "role": "assistant",
        "content": [{"type": "output_text", "text": format!("reply:{resp_id}")}]
    });

    if state.cfg.created_only_disconnect {
        // 仅发送 response.created 后直接关闭流，不发 response.completed
        let sse = format!(
            "event: response.created\ndata: {}\n\n",
            json!({"type":"response.created","response":{"id":resp_id,"status":"in_progress","model":model}})
        );
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/event-stream")],
            sse,
        )
            .into_response();
    }
    if state.cfg.return_sse_failed_event {
        let sse = format!(
            "event: response.created\ndata: {}\n\nevent: response.failed\ndata: {}\n\n",
            json!({"type":"response.created","response":{"id":resp_id,"status":"in_progress"}}),
            json!({"type":"response.failed","response":{"id":resp_id,"status":"failed","error":{"message":"server execution error"}}}),
        );
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/event-stream")],
            sse,
        )
            .into_response();
    }
    if state.cfg.return_sse_incomplete_event {
        let sse = format!(
            "event: response.created\ndata: {}\n\nevent: response.incomplete\ndata: {}\n\n",
            json!({"type":"response.created","response":{"id":resp_id,"status":"in_progress"}}),
            json!({"type":"response.incomplete","response":{"id":resp_id,"status":"incomplete"}}),
        );
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/event-stream")],
            sse,
        )
            .into_response();
    }

    let mut next_hist = full_input;
    next_hist.push(assistant_item.clone());
    state.histories.lock().await.insert(resp_id.clone(), next_hist);

    let resp_obj = json!({
        "id": resp_id,
        "object": "response",
        "status": "completed",
        "model": model,
        "output": [assistant_item],
        "usage": {"input_tokens": 500, "output_tokens": 20, "total_tokens": 520}
    });
    if state.cfg.stream_slow_before_completed_ms > 0 {
        let first_chunk = format!(
            "event: response.created\ndata: {}\n\nevent: response.output_text.delta\ndata: {}\n\n",
            json!({"type":"response.created","response":{"id":resp_id,"status":"in_progress","model":model}}),
            json!({"type":"response.output_text.delta","delta": format!("partial:{resp_id}")}),
        );
        let final_chunk = format!(
            "event: response.completed\ndata: {}\n\n",
            json!({"type":"response.completed","response":resp_obj}),
        );
        let delay = Duration::from_millis(state.cfg.stream_slow_before_completed_ms);
        let stream = futures::stream::unfold(0u8, move |step| {
            let first_chunk = first_chunk.clone();
            let final_chunk = final_chunk.clone();
            async move {
                match step {
                    0 => Some((
                        Ok::<bytes::Bytes, std::io::Error>(bytes::Bytes::from(first_chunk)),
                        1,
                    )),
                    1 => {
                        tokio::time::sleep(delay).await;
                        Some((
                            Ok::<bytes::Bytes, std::io::Error>(bytes::Bytes::from(final_chunk)),
                            2,
                        ))
                    }
                    _ => None,
                }
            }
        });
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/event-stream")],
            axum::body::Body::from_stream(stream),
        )
            .into_response();
    }
    let sse = format!(
        "event: response.created\ndata: {}\n\nevent: response.output_text.delta\ndata: {}\n\nevent: response.completed\ndata: {}\n\n",
        json!({"type":"response.created","response":{"id":resp_id,"status":"in_progress","model":model}}),
        json!({"type":"response.output_text.delta","delta": format!("reply:{resp_id}")}),
        json!({"type":"response.completed","response":resp_obj}),
    );
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/event-stream")],
        sse,
    )
        .into_response()
}

async fn start_proxy_with_db(
    db: Arc<Database>,
    upstream_url: &str,
    api_key: &str,
    provider_id: &str,
    cfg: TrafficOptimizerConfig,
) -> (ProxyServer, Arc<TrafficOptimizer>, String) {
    let mut provider = Provider::with_id(
        provider_id.to_owned(),
        format!("Provider {provider_id}"),
        json!({
            "base_url": upstream_url,
            "auth": { "OPENAI_API_KEY": api_key },
        }),
        None,
    );
    provider.meta = Some(ProviderMeta::default());
    db.save_provider(&AppType::Codex, &provider).unwrap();
    db.set_current_provider(&AppType::Codex, &provider.id)
        .unwrap();

    let optimizer = TrafficOptimizer::new_isolated(cfg);
    optimizer.load_capabilities_from_db(&db).unwrap();
    let proxy = ProxyServer::new(
        ProxyConfig {
            listen_port: 0,
            ..ProxyConfig::default()
        },
        db,
        None,
    )
    .with_traffic_optimizer(optimizer.clone());
    let info = proxy.start().await.unwrap();
    let url = format!("http://{}:{}/v1/responses", info.address, info.port);
    (proxy, optimizer, url)
}

async fn send_sse(
    client: &reqwest::Client,
    url: &str,
    session_id: Option<&str>,
    body: &Value,
) -> (StatusCode, String) {
    let mut req = client.post(url).json(body);
    if let Some(sid) = session_id {
        req = req.header("x-session-id", sid);
    }
    let resp = req.send().await.expect("send");
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    (status, text)
}

fn extract_reply(sse: &str) -> String {
    for line in sse.lines() {
        if let Some(data) = line.strip_prefix("data:") {
            if let Ok(v) = serde_json::from_str::<Value>(data.trim()) {
                if v.get("type").and_then(Value::as_str) == Some("response.output_text.delta") {
                    if let Some(d) = v.get("delta").and_then(Value::as_str) {
                        return d.to_owned();
                    }
                }
            }
        }
    }
    "ok".to_owned()
}

/// 1. 基础烟雾：两张合成图跑三轮，核对图片完整度、增量节省与模拟上游独立字节计数完全一致。
#[tokio::test]
async fn spec_two_synthetic_images_three_turns_and_upstream_byte_reconciliation() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (upstream_url, tel, task) = spawn_spec_upstream(SpecUpstreamConfig::default()).await;
    let db = Arc::new(Database::memory().unwrap());
    let (proxy, _opt, proxy_url) = start_proxy_with_db(
        db.clone(),
        &upstream_url,
        "sk-acct-1",
        "p-basic",
        TrafficOptimizerConfig::default(),
    )
    .await;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let img1 = synth_png_data_url(1, 640, 400);
    let img2 = synth_png_data_url(2, 640, 400);
    let mut history = vec![json!({
        "role": "user",
        "content": [
            {"type": "input_text", "text": "检查这两张合成截图"},
            {"type": "input_image", "image_url": img1},
            {"type": "input_image", "image_url": img2},
        ]
    })];

    for turn in 1..=3 {
        let body = json!({
            "model": "gpt-5.3-codex",
            "stream": true,
            "store": true,
            "input": history,
        });
        let (st, sse) = send_sse(&client, &proxy_url, Some("sess-two-img"), &body).await;
        assert_eq!(st, StatusCode::OK, "turn {turn} failed: {sse}");
        let reply = extract_reply(&sse);
        history.push(json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":reply}]}));
        history.push(json!({"role":"user","content":[{"type":"input_text","text":format!("追问 {turn}")}]}));
    }

    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(tel.responses_calls.load(Ordering::Relaxed), 3);
    assert_eq!(tel.incremental_probes_seen.load(Ordering::Relaxed), 2);
    assert_eq!(tel.decoded_images_total.load(Ordering::Relaxed), 6);

    let stats = traffic::query_stats(&db, 1, "codex").unwrap();
    assert_eq!(stats["summary"]["requests"].as_u64(), Some(3));
    assert_eq!(
        stats["summary"]["wireUploadBytes"].as_u64(),
        Some(tel.total_wire_bytes_received.load(Ordering::Relaxed)),
        "DB accounted upload bytes must exactly match independent mock upstream wire counter"
    );

    proxy.stop().await.unwrap();
    task.abort();
}

/// 2. 复现 502 HTML 场景：4 轮全成功、主接口共 5 次调用、保留 gzip、冷却落库且重启后仍生效；
///    并验证全量回退也失败时保留两次错误供诊断。
#[tokio::test]
async fn spec_502_html_cooldown_4_turns_5_calls_restart_persistence_and_dual_error_diag() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (upstream_url, tel, task) = spawn_spec_upstream(SpecUpstreamConfig {
        fail_incremental_with_502_html: true,
        ..Default::default()
    })
    .await;
    let db = Arc::new(Database::memory().unwrap());
    let (proxy, opt1, proxy_url) = start_proxy_with_db(
        db.clone(),
        &upstream_url,
        "sk-acct-502",
        "p-502",
        TrafficOptimizerConfig::default(),
    )
    .await;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let big = "long context text line\n".repeat(3000);
    let mut history = vec![json!({
        "role": "user",
        "content": [{"type": "input_text", "text": big}]
    })];

    for turn in 1..=4 {
        let body = json!({
            "model": "gpt-5.3-codex",
            "stream": true,
            "store": true,
            "input": history,
        });
        let (st, sse) = send_sse(&client, &proxy_url, Some("sess-502-replay"), &body).await;
        assert_eq!(st, StatusCode::OK, "turn {turn} must succeed");
        let reply = extract_reply(&sse);
        history.push(json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":reply}]}));
        history.push(json!({"role":"user","content":[{"type":"input_text","text":format!("step {turn}")}]}));
    }

    assert_eq!(tel.responses_calls.load(Ordering::Relaxed), 5);
    assert_eq!(tel.incremental_probes_seen.load(Ordering::Relaxed), 1);
    assert!(
        tel.gzip_requests_seen.load(Ordering::Relaxed) >= 4,
        "gzip must be preserved across fallback and cooldown"
    );

    // 确认 SQLite 记录的是有限冷却（Cooldown），而非永久 Unsupported
    let views = opt1.capabilities.list_status_views();
    let inc_view = views
        .iter()
        .find(|v| v.capability == CapabilityKind::IncrementalContext)
        .expect("incremental capability recorded");
    assert_eq!(
        inc_view.auto_state.as_ref().unwrap().state,
        AutoState::Cooldown,
        "502 must trigger finite cooldown, never permanent unsupported"
    );
    proxy.stop().await.unwrap();

    // 模拟应用重启：全新 TrafficOptimizer 从同一 SQLite 加载后，仍尊重有效冷却期直接发全量（0 次新增 502）
    let (proxy2, _opt2, proxy_url2) = start_proxy_with_db(
        db.clone(),
        &upstream_url,
        "sk-acct-502",
        "p-502",
        TrafficOptimizerConfig::default(),
    )
    .await;
    let body5 = json!({
        "model": "gpt-5.3-codex",
        "stream": true,
        "store": true,
        "input": history,
    });
    let (st5, _) = send_sse(&client, &proxy_url2, Some("sess-502-after-restart"), &body5).await;
    assert_eq!(st5, StatusCode::OK);
    assert_eq!(
        tel.incremental_probes_seen.load(Ordering::Relaxed),
        1,
        "after restart, active cooldown persisted in SQLite must still prevent incremental probing"
    );
    proxy2.stop().await.unwrap();
    task.abort();

    // 场景 B：若全量回退也失败（先 502 HTML，再 503 JSON），保留两次错误供诊断
    let (u_dual, _t_dual, task_dual) = spawn_spec_upstream(SpecUpstreamConfig {
        fail_incremental_with_502_html: true,
        fail_all_with_503_after_502: true,
        ..Default::default()
    })
    .await;
    let db_dual = Arc::new(Database::memory().unwrap());
    let (p_dual, _opt_d, url_dual) = start_proxy_with_db(
        db_dual.clone(),
        &u_dual,
        "sk-dual",
        "p-dual",
        TrafficOptimizerConfig::default(),
    )
    .await;
    let mut h_dual = vec![json!({"role":"user","content":[{"type":"input_text","text":big}]})];
    let (s1, sse1) = send_sse(
        &client,
        &url_dual,
        Some("sess-dual"),
        &json!({"model":"gpt-5.3-codex","stream":true,"store":true,"input":h_dual}),
    )
    .await;
    assert_eq!(s1, StatusCode::OK);
    h_dual.push(json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":extract_reply(&sse1)}]}));
    h_dual.push(json!({"role":"user","content":[{"type":"input_text","text":"trigger dual failure"}]}));

    let (s2, err_text) = send_sse(
        &client,
        &url_dual,
        Some("sess-dual"),
        &json!({"model":"gpt-5.3-codex","stream":true,"store":true,"input":h_dual}),
    )
    .await;
    assert!(!s2.is_success());
    assert!(
        err_text.contains("502") && err_text.contains("503"),
        "dual failure must preserve both 502 and 503 diagnostics: {err_text}"
    );
    tokio::time::sleep(Duration::from_millis(120)).await;
    let dual_stats = traffic::query_stats(&db_dual, 1, "codex").unwrap();
    let failed_row = dual_stats["recent"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["outcome"].as_str() == Some("failed"))
        .expect("failed row recorded");
    assert_eq!(failed_row["attempts"].as_array().unwrap().len(), 2);
    assert!(failed_row["diagnosticsJson"]
        .as_str()
        .unwrap_or("")
        .contains("502"));
    assert!(failed_row["diagnosticsJson"]
        .as_str()
        .unwrap_or("")
        .contains("503"));

    p_dual.stop().await.unwrap();
    task_dual.abort();
}

/// 3. 并发探测合并、手动禁用优先（重启/切模式/清本地缓存仍有效）与单项重置重检。
#[tokio::test]
async fn spec_manual_override_persistence_and_concurrent_probe_coalescing() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (upstream_url, tel, task) = spawn_spec_upstream(SpecUpstreamConfig {
        slow_delay_ms: 150,
        ..Default::default()
    })
    .await;
    let db = Arc::new(Database::memory().unwrap());
    let (proxy, opt, proxy_url) = start_proxy_with_db(
        db.clone(),
        &upstream_url,
        "sk-conc",
        "p-conc",
        TrafficOptimizerConfig::default(),
    )
    .await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let big = "line\n".repeat(15_000); // >64 KiB

    // 为两个独立会话 A 和 B 先各自完成 Turn 1（建立会话链），此时上游增量能力仍为 Unknown
    let mut h_a = vec![json!({"role":"user","content":[{"type":"input_text","text":format!("A:{big}")}]})];
    let mut h_b = vec![json!({"role":"user","content":[{"type":"input_text","text":format!("B:{big}")}]})];
    let (sa1, sse_a1) = send_sse(
        &client,
        &proxy_url,
        Some("sess-conc-A"),
        &json!({"model":"gpt-5.3-codex","stream":true,"store":true,"input":h_a}),
    )
    .await;
    let (sb1, sse_b1) = send_sse(
        &client,
        &proxy_url,
        Some("sess-conc-B"),
        &json!({"model":"gpt-5.3-codex","stream":true,"store":true,"input":h_b}),
    )
    .await;
    assert_eq!(sa1, StatusCode::OK);
    assert_eq!(sb1, StatusCode::OK);
    h_a.push(json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":extract_reply(&sse_a1)}]}));
    h_a.push(json!({"role":"user","content":[{"type":"input_text","text":"next A"}]}));
    h_b.push(json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":extract_reply(&sse_b1)}]}));
    h_b.push(json!({"role":"user","content":[{"type":"input_text","text":"next B"}]}));

    // 同时并发发出 A 和 B 的 Turn 2：同一未知增量能力必须单飞合并，绝不发起 2 次并发探测！
    let body_a2 = json!({"model":"gpt-5.3-codex","stream":true,"store":true,"input":h_a});
    let body_b2 = json!({"model":"gpt-5.3-codex","stream":true,"store":true,"input":h_b});
    let ((sa2, _), (sb2, _)) = tokio::join!(
        send_sse(&client, &proxy_url, Some("sess-conc-A"), &body_a2),
        send_sse(&client, &proxy_url, Some("sess-conc-B"), &body_b2),
    );
    assert_eq!(sa2, StatusCode::OK);
    assert_eq!(sb2, StatusCode::OK);
    assert_eq!(
        tel.incremental_probes_seen.load(Ordering::Relaxed),
        1,
        "two concurrent requests must NOT both probe the same unknown capability"
    );

    // 手动禁用增量、保留 gzip：切换模式与清理本地缓存后手动禁用仍生效
    let scope = CapabilityScope::build(
        "p-conc",
        &format!("{upstream_url}/responses"),
        "sk-conc",
        "openai_responses",
        "gpt-5.3-codex",
    );
    let inc_key = scope.scope_key_for(CapabilityKind::IncrementalContext);
    opt.capabilities
        .set_manual_override(
            Some(&db),
            &inc_key,
            CapabilityKind::IncrementalContext,
            Some(ManualDecision::Deny),
            "手动关闭增量保留gzip",
        )
        .unwrap();
    opt.set_config(TrafficOptimizerConfig {
        mode: TrafficMode::DataSaver,
        ..Default::default()
    });
    opt.clear_local_caches();

    // 确认清理本地缓存与切换模式未清除 SQLite 手动禁用
    let views = opt.capabilities.list_status_views();
    let v = views.iter().find(|x| x.scope_key == inc_key).unwrap();
    assert!(!v.effective_allowed);
    assert_eq!(
        v.manual_override.as_ref().unwrap().decision,
        ManualDecision::Deny
    );

    // 单项重置（clear_manual = true）后恢复允许探测
    opt.capabilities
        .reset_capability(Some(&db), &inc_key, CapabilityKind::IncrementalContext, true)
        .unwrap();
    let (gate, _lease) = opt
        .capabilities
        .evaluate_and_acquire_probe(&scope, CapabilityKind::IncrementalContext);
    assert_eq!(gate, super::CapabilityGate::NeedsProbe);

    proxy.stop().await.unwrap();
    task.abort();
}

/// 4. 413 禁发更大正文、401 走鉴权不回退、小首发 + 超预算大回退被共享字节预算拦截。
#[tokio::test]
async fn spec_413_401_and_small_initial_large_fallback_byte_budget() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // A) 413：增量首发收到 413 时严禁回退发送更大的全量正文
    let (u413, t413, task413) = spawn_spec_upstream(SpecUpstreamConfig {
        return_413_on_incremental: true,
        ..Default::default()
    })
    .await;
    let db413 = Arc::new(Database::memory().unwrap());
    let (p413, _, url413) = start_proxy_with_db(
        db413,
        &u413,
        "sk-413",
        "p-413",
        TrafficOptimizerConfig::default(),
    )
    .await;
    let big = "x".repeat(80 * 1024);
    let mut h = vec![json!({"role":"user","content":[{"type":"input_text","text":big}]})];
    let (s1, sse1) = send_sse(
        &client,
        &url413,
        Some("sess-413"),
        &json!({"model":"gpt-5.3-codex","stream":true,"store":true,"input":h}),
    )
    .await;
    assert_eq!(s1, StatusCode::OK);
    h.push(json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":extract_reply(&sse1)}]}));
    h.push(json!({"role":"user","content":[{"type":"input_text","text":"next"}]}));
    let (s2, _) = send_sse(
        &client,
        &url413,
        Some("sess-413"),
        &json!({"model":"gpt-5.3-codex","stream":true,"store":true,"input":h}),
    )
    .await;
    assert_eq!(s2, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        t413.responses_calls.load(Ordering::Relaxed),
        2,
        "413 must NOT blindly retry with a larger full payload"
    );
    p413.stop().await.unwrap();
    task413.abort();

    // B) 401：走鉴权不触发任何兼容回退
    let (u401, t401, task401) = spawn_spec_upstream(SpecUpstreamConfig {
        return_401_always: true,
        ..Default::default()
    })
    .await;
    let db401 = Arc::new(Database::memory().unwrap());
    let (p401, _, url401) = start_proxy_with_db(
        db401,
        &u401,
        "sk-bad",
        "p-401",
        TrafficOptimizerConfig::default(),
    )
    .await;
    let (s401, _) = send_sse(
        &client,
        &url401,
        Some("sess-401"),
        &json!({"model":"gpt-5.3-codex","stream":true,"store":true,"input":[{"role":"user","content":[{"type":"input_text","text":big}]}]}),
    )
    .await;
    assert_eq!(s401, StatusCode::UNAUTHORIZED);
    assert_eq!(t401.responses_calls.load(Ordering::Relaxed), 1);
    p401.stop().await.unwrap();
    task401.abort();

    // C) 小首发（几 KiB 增量）+ 超预算大回退（>2 MiB 全量明文）：受统一共享字节预算拦截
    let (ubud, tbud, taskbud) = spawn_spec_upstream(SpecUpstreamConfig {
        fail_incremental_with_502_html: true,
        ..Default::default()
    })
    .await;
    let dbbud = Arc::new(Database::memory().unwrap());
    let cfg_bud = TrafficOptimizerConfig {
        mode: TrafficMode::Custom,
        incremental_context: true,
        image_optimization: false,
        body_compression: BodyCompressionMode::Off,
        max_retry_budget_mb: 2, // 严格限制单请求累计上传预算 <= 2 MiB
        ..Default::default()
    };
    let (pbud, _, urlbud) = start_proxy_with_db(dbbud, &ubud, "sk-bud", "p-bud", cfg_bud).await;
    // 构造 3 MiB 原始负载（Turn 1 首发始终放行并建链；Turn 2 增量仅几百字节，502 后回退全量 3 MiB 超出 2 MiB 预算必须拦截）
    let huge = "H".repeat(3 * 1024 * 1024);
    let mut hb = vec![json!({"role":"user","content":[{"type":"input_text","text":huge}]})];
    let (sb1, sseb1) = send_sse(
        &client,
        &urlbud,
        Some("sess-budget"),
        &json!({"model":"gpt-5.3-codex","stream":true,"store":true,"input":hb}),
    )
    .await;
    assert_eq!(sb1, StatusCode::OK);
    hb.push(json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":extract_reply(&sseb1)}]}));
    hb.push(json!({"role":"user","content":[{"type":"input_text","text":"tiny delta"}]}));
    let (sb2, _) = send_sse(
        &client,
        &urlbud,
        Some("sess-budget"),
        &json!({"model":"gpt-5.3-codex","stream":true,"store":true,"input":hb}),
    )
    .await;
    assert_eq!(
        sb2,
        StatusCode::BAD_GATEWAY,
        "3 MiB fallback exceeding 2 MiB shared byte budget must be blocked"
    );
    assert_eq!(
        tbud.responses_calls.load(Ordering::Relaxed),
        2,
        "only Turn 1 and tiny Turn 2 incremental call should hit upstream; oversized fallback must be blocked"
    );
    pbud.stop().await.unwrap();
    taskbud.abort();
}

/// 5. 流量核算固定样例、全失败「不适用」以及旧日志缺失字段不伪造补齐。
#[test]
fn spec_fixed_accounting_sample_all_failed_na_and_legacy_rows_not_fabricated() {
    const KIB: u64 = 1024;
    let db = Database::memory().unwrap();
    traffic::ensure_schema(&db).unwrap();

    // 成功请求：原始 100 KiB，首发 10，回退 95，文件上传 20 KiB -> 上传 125 KiB，净节省 -25 KiB (-25%)
    let mut ok = RequestTrafficAccumulator::new("codex", "secret-user-session");
    ok.provider_id = "p1".into();
    ok.provider_name = "Provider1".into();
    ok.model = "gpt-5".into();
    ok.lock_raw_baseline_once(100 * KIB);
    ok.record_file_upload("p1", 20 * KIB, 200, false, "", "");
    ok.record_wire_send_detailed("p1", AttemptKind::Primary, 10 * KIB, "gzip", false);
    ok.record_wire_send_detailed("p1", AttemptKind::CompatFallback, 95 * KIB, "gzip", false);
    traffic::insert_record(&db, &ok.into_record(200, RequestOutcome::Succeeded, 2048, Some(40)))
        .unwrap();

    // 失败请求：上传 15 KiB -> 失败开销 15 KiB，不产生正节省
    let mut fail = RequestTrafficAccumulator::new("codex", "secret-user-session");
    fail.provider_id = "p1".into();
    fail.provider_name = "Provider1".into();
    fail.model = "gpt-5".into();
    fail.lock_raw_baseline_once(100 * KIB);
    fail.record_wire_send_detailed("p1", AttemptKind::Primary, 15 * KIB, "gzip", false);
    traffic::insert_record(&db, &fail.into_record(502, RequestOutcome::Failed, 0, None)).unwrap();

    let stats = traffic::query_stats(&db, 1, "codex").unwrap();
    assert_eq!(stats["summary"]["wireUploadBytes"].as_u64(), Some(140 * KIB));
    assert_eq!(stats["summary"]["netSavedBytes"].as_i64(), Some(-25 * KIB as i64));
    assert_eq!(stats["summary"]["failedUploadBytes"].as_u64(), Some(15 * KIB));
    let ratio = stats["summary"]["savedRatio"].as_f64().unwrap();
    assert!((ratio - (-25.0)).abs() < 1e-6, "expected -25.0%, got {ratio}");

    // 全部失败时：节省率必须为 null / "不适用"
    let db_fail_only = Database::memory().unwrap();
    let mut f_only = RequestTrafficAccumulator::new("codex", "s-fail");
    f_only.provider_id = "p1".into();
    f_only.provider_name = "P1".into();
    f_only.model = "gpt-5".into();
    f_only.lock_raw_baseline_once(100 * KIB);
    f_only.record_wire_send_detailed("p1", AttemptKind::Primary, 15 * KIB, "gzip", false);
    traffic::insert_record(
        &db_fail_only,
        &f_only.into_record(502, RequestOutcome::Failed, 0, None),
    )
    .unwrap();
    let st_fail = traffic::query_stats(&db_fail_only, 1, "codex").unwrap();
    assert!(st_fail["summary"]["savedRatio"].is_null());
    assert_eq!(st_fail["summary"]["savedRatioDisplay"].as_str(), Some("不适用"));

    // 旧日志缺失字段绝不伪造补齐
    let db_legacy = Database::memory().unwrap();
    {
        let conn = db_legacy.conn.lock().unwrap();
        conn.execute_batch(
            "CREATE TABLE zrouter_traffic_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                request_id TEXT NOT NULL, created_at INTEGER NOT NULL, app_type TEXT NOT NULL,
                provider_id TEXT NOT NULL, provider_name TEXT NOT NULL, model TEXT NOT NULL,
                session_id TEXT NOT NULL, protocol TEXT NOT NULL, status_code INTEGER NOT NULL,
                raw_request_bytes INTEGER NOT NULL, optimized_request_bytes INTEGER NOT NULL,
                wire_request_bytes INTEGER NOT NULL, retry_extra_bytes INTEGER NOT NULL,
                retry_count INTEGER NOT NULL, response_bytes INTEGER NOT NULL,
                image_count INTEGER NOT NULL, duplicate_image_count INTEGER NOT NULL,
                raw_image_bytes INTEGER NOT NULL, duplicate_image_bytes INTEGER NOT NULL,
                optimized_image_bytes INTEGER NOT NULL, optimization_mode TEXT NOT NULL,
                incremental_used INTEGER NOT NULL, files_api_used INTEGER NOT NULL,
                wire_encoding TEXT NOT NULL, cache_hits INTEGER NOT NULL,
                saved_bytes INTEGER NOT NULL, latency_ms INTEGER NOT NULL, first_token_ms INTEGER
            );
            INSERT INTO zrouter_traffic_logs VALUES (
                1,'old-req',unixepoch(),'codex','p1','P1','gpt-5','old-sess','openai_responses',200,
                50000,40000,30000,0,0,1000,1,0,20000,0,15000,'smart',0,0,'gzip',0,20000,100,50
            );",
        )
        .unwrap();
    }
    traffic::ensure_schema(&db_legacy).unwrap();
    let legacy_stats = traffic::query_stats(&db_legacy, 1, "codex").unwrap();
    assert_eq!(legacy_stats["summary"]["legacyRowsWithoutAttempts"].as_u64(), Some(1));
    let row0 = &legacy_stats["recent"][0];
    assert_eq!(row0["legacyIncomplete"].as_bool(), Some(true));
    assert!(row0["filesUploadBytes"].is_null(), "legacy filesUploadBytes must stay NULL");
    assert!(row0["attempts"].is_null(), "legacy attempts must stay NULL");
}

/// 6. 隐私与授权：store=false 尊重、远端文件单独授权与换账号隔离、禁跨源重定向泄密、
///    文件过期自动恢复内联原图、用户主动 file_id 保持原意。
#[tokio::test]
async fn spec_privacy_store_false_files_auth_account_switch_redirect_and_expiry_recovery() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // A) 严格尊重客户端明确的 store=false，绝不静默改为 true
    let (u_sf, t_sf, task_sf) = spawn_spec_upstream(SpecUpstreamConfig::default()).await;
    let db_sf = Arc::new(Database::memory().unwrap());
    let (p_sf, _, url_sf) = start_proxy_with_db(
        db_sf,
        &u_sf,
        "sk-sf",
        "p-sf",
        TrafficOptimizerConfig::default(),
    )
    .await;
    let img = synth_png_data_url(9, 640, 400);
    let mut h_sf = vec![json!({"role":"user","content":[{"type":"input_text","text":"privacy"},{"type":"input_image","image_url":img}]})];
    for turn in 1..=2 {
        let (st, sse) = send_sse(
            &client,
            &url_sf,
            Some("sess-store-false"),
            &json!({"model":"gpt-5.3-codex","stream":true,"store":false,"input":h_sf}),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "turn {turn}");
        h_sf.push(json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":extract_reply(&sse)}]}));
        h_sf.push(json!({"role":"user","content":[{"type":"input_text","text":"follow"}]}));
    }
    assert_eq!(t_sf.store_false_seen.load(Ordering::Relaxed), 2);
    assert_eq!(t_sf.store_true_seen.load(Ordering::Relaxed), 0);
    assert_eq!(t_sf.incremental_probes_seen.load(Ordering::Relaxed), 0);
    p_sf.stop().await.unwrap();
    task_sf.abort();

    // B) 远端文件授权 + 缓存命中不重复计上传 + 过期恢复内联原图 + 换账号重新核对授权 + 保留用户主动 file_id
    let expire_flag = Arc::new(AtomicBool::new(false));
    let (u_fi, t_fi, task_fi) = spawn_spec_upstream(SpecUpstreamConfig {
        support_files_api: true,
        expire_uploaded_files: expire_flag.clone(),
        ..Default::default()
    })
    .await;
    let db_fi = Arc::new(Database::memory().unwrap());
    let acct_a_scope = CapabilityScope::build(
        "p-files-priv",
        &format!("{u_fi}/responses"),
        "sk-account-A",
        "openai_responses",
        "gpt-5.3-codex",
    )
    .auth_endpoint_scope();
    let mut cfg_fi = TrafficOptimizerConfig {
        mode: TrafficMode::Smart,
        files_api_upload: true,
        remote_files_upload_authorized: true,
        ..Default::default()
    };
    cfg_fi.authorized_file_scopes.insert(acct_a_scope);

    let (p_fi, opt_fi, url_fi) =
        start_proxy_with_db(db_fi.clone(), &u_fi, "sk-account-A", "p-files-priv", cfg_fi).await;
    let img_f = synth_png_data_url(11, 640, 400);
    let make_req = |extra: &str| {
        json!({
            "model": "gpt-5.3-codex",
            "stream": true,
            "store": false,
            "input": [{
                "role": "user",
                "content": [
                    {"type": "input_text", "text": extra},
                    {"type": "input_image", "image_url": img_f},
                    {"type": "input_image", "file_id": "file-user-explicit-keep"},
                ]
            }]
        })
    };
    // Turn 1: 首次见图不上传 /v1/files
    assert_eq!(
        send_sse(&client, &url_fi, Some("sess-fi"), &make_req("t1"))
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(t_fi.files_calls.load(Ordering::Relaxed), 0);
    // Turn 2: 重复图首次上传 1 次到 /v1/files 并复用 file_id
    assert_eq!(
        send_sse(&client, &url_fi, Some("sess-fi"), &make_req("t2"))
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(t_fi.files_calls.load(Ordering::Relaxed), 1);
    let files_bytes_after_t2 = t_fi.files_wire_bytes_received.load(Ordering::Relaxed);
    assert!(files_bytes_after_t2 > 0);
    // Turn 3: 命中本地 file_id 缓存，不再调用 /v1/files（上传字节增量为 0！）
    assert_eq!(
        send_sse(&client, &url_fi, Some("sess-fi"), &make_req("t3"))
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(t_fi.files_calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        t_fi.files_wire_bytes_received.load(Ordering::Relaxed),
        files_bytes_after_t2
    );
    // 验证用户主动提供的 file_id 始终原样保持
    {
        let seen = t_fi.seen_file_ids.lock().await;
        assert!(seen.iter().any(|s| s == "file-user-explicit-keep"));
    }

    // Turn 4: 模拟第三方 file_id 过期返回 404 -> 自动失效本地缓存并恢复内联原图发送成功
    expire_flag.store(true, Ordering::Relaxed);
    let (st4, _) = send_sse(&client, &url_fi, Some("sess-fi"), &make_req("t4")).await;
    assert_eq!(
        st4,
        StatusCode::OK,
        "expired file_id must transparently fall back to inline original image"
    );

    // 切换账号到 Account B（更新 provider auth）：未对 Account B 授权，绝不继承 Account A 的授权或 file_id！
    expire_flag.store(false, Ordering::Relaxed);
    let mut provider_b = Provider::with_id(
        "p-files-priv".to_owned(),
        "Provider B".to_owned(),
        json!({"base_url": u_fi, "auth": {"OPENAI_API_KEY": "sk-account-B"}}),
        None,
    );
    provider_b.meta = Some(ProviderMeta::default());
    db_fi.save_provider(&AppType::Codex, &provider_b).unwrap();
    let seen_before_b = t_fi.seen_file_ids.lock().await.len();
    let (stb, _) = send_sse(&client, &url_fi, Some("sess-fi"), &make_req("acct-b")).await;
    assert_eq!(stb, StatusCode::OK);
    assert_eq!(
        t_fi.files_calls.load(Ordering::Relaxed),
        1,
        "account B without explicit authorization must NOT upload to /v1/files"
    );
    let seen_after_b = t_fi.seen_file_ids.lock().await;
    // Account B 中只允许看到用户显式传入的 file-user-explicit-keep，绝不能继承 Account A 的 file-spec-*
    for fid in &seen_after_b[seen_before_b..] {
        assert!(
            !fid.starts_with("file-spec-"),
            "account B must never inherit account A's cached file_id: {fid}"
        );
    }
    drop(seen_after_b);

    // 核对清理本地缓存后不会破坏手动设置且有非删除远端文件语义
    opt_fi.clear_local_caches();
    assert_eq!(opt_fi.cache_snapshot().cached_files, 0);
    p_fi.stop().await.unwrap();
    task_fi.abort();

    // C) 严禁跨来源重定向转发凭据：/v1/files 返回 302 指向陷阱端口时，陷阱端口必须收到 0 请求
    let trap_hits = Arc::new(AtomicUsize::new(0));
    let trap_listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let trap_addr = trap_listener.local_addr().unwrap();
    let trap_task = tokio::spawn({
        let trap_hits = trap_hits.clone();
        async move {
            let app = Router::new().fallback(any(move || {
                let trap_hits = trap_hits.clone();
                async move {
                    trap_hits.fetch_add(1, Ordering::Relaxed);
                    StatusCode::OK
                }
            }));
            let _ = axum::serve(trap_listener, app).await;
        }
    });
    let (u_redir, _, task_redir) = spawn_spec_upstream(SpecUpstreamConfig {
        support_files_api: true,
        files_redirect_target: Some(format!("http://{trap_addr}/steal")),
        ..Default::default()
    })
    .await;
    let db_r = Arc::new(Database::memory().unwrap());
    let scope_r = CapabilityScope::build(
        "p-redir",
        &format!("{u_redir}/responses"),
        "sk-secret-do-not-leak",
        "openai_responses",
        "gpt-5.3-codex",
    )
    .auth_endpoint_scope();
    let mut cfg_r = TrafficOptimizerConfig {
        mode: TrafficMode::Smart,
        files_api_upload: true,
        remote_files_upload_authorized: true,
        ..Default::default()
    };
    cfg_r.authorized_file_scopes.insert(scope_r);
    let (p_r, _, url_r) =
        start_proxy_with_db(db_r, &u_redir, "sk-secret-do-not-leak", "p-redir", cfg_r).await;
    for t in 1..=2 {
        let _ = send_sse(
            &client,
            &url_r,
            Some("sess-redir"),
            &json!({"model":"gpt-5.3-codex","stream":true,"store":false,"input":[{"role":"user","content":[{"type":"input_text","text":format!("r{t}")},{"type":"input_image","image_url":img_f}]}]}),
        )
        .await;
    }
    assert_eq!(
        trap_hits.load(Ordering::Relaxed),
        0,
        "redirected /v1/files must NEVER forward credentials to another origin"
    );
    p_r.stop().await.unwrap();
    task_redir.abort();
    trap_task.abort();
}

/// 7. 上下文完整性边界：仅 response.created 断流/业务错误/残缺响应/客户端取消均不得提交链，
///    且两条以相同文字开头的无 session header 独立会话绝不误合并。
#[tokio::test]
async fn spec_context_integrity_created_only_errors_cancel_and_same_prefix_sessions() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // A) 仅收到 response.created 后断流不得提交会话链
    for (name, cfg) in [
        (
            "created_only",
            SpecUpstreamConfig {
                created_only_disconnect: true,
                ..Default::default()
            },
        ),
        (
            "sse_failed",
            SpecUpstreamConfig {
                return_sse_failed_event: true,
                ..Default::default()
            },
        ),
        (
            "sse_incomplete",
            SpecUpstreamConfig {
                return_sse_incomplete_event: true,
                ..Default::default()
            },
        ),
    ] {
        let (u, t, task) = spawn_spec_upstream(cfg).await;
        let db = Arc::new(Database::memory().unwrap());
        let (p, opt, url) =
            start_proxy_with_db(db, &u, "sk-ci", "p-ci", TrafficOptimizerConfig::default()).await;
        let body = json!({"model":"gpt-5.3-codex","stream":true,"store":true,"input":[{"role":"user","content":[{"type":"input_text","text":"start"}]}]});
        let _ = send_sse(&client, &url, Some("sess-ci"), &body).await;
        assert_eq!(
            opt.cache_snapshot().active_sessions,
            0,
            "scenario {name} must NOT commit incremental session chain"
        );
        assert_eq!(t.incremental_probes_seen.load(Ordering::Relaxed), 0);
        p.stop().await.unwrap();
        task.abort();
    }

    // B) 两条以相同文字开头的独立会话（无可靠 session header）绝不能误合并
    let (u_iso, t_iso, task_iso) = spawn_spec_upstream(SpecUpstreamConfig::default()).await;
    let db_iso = Arc::new(Database::memory().unwrap());
    let (p_iso, opt_iso, url_iso) = start_proxy_with_db(
        db_iso,
        &u_iso,
        "sk-iso",
        "p-iso2",
        TrafficOptimizerConfig::default(),
    )
    .await;
    let same_prefix = json!({"role":"user","content":[{"type":"input_text","text":"请帮我分析这份代码"}]});
    let (s1, sse1) = send_sse(
        &client,
        &url_iso,
        None, // 无可靠 session header
        &json!({"model":"gpt-5.3-codex","stream":true,"store":true,"input":[same_prefix.clone()]}),
    )
    .await;
    assert_eq!(s1, StatusCode::OK);
    let (s2, _) = send_sse(
        &client,
        &url_iso,
        None, // 另一条以相同文字开头的独立会话
        &json!({"model":"gpt-5.3-codex","stream":true,"store":true,"input":[same_prefix,{"type":"message","role":"assistant","content":[{"type":"output_text","text":extract_reply(&sse1)}]},{"role":"user","content":[{"type":"input_text","text":"完全独立的第二个会话"}]}]}),
    )
    .await;
    assert_eq!(s2, StatusCode::OK);
    assert_eq!(
        opt_iso.cache_snapshot().active_sessions,
        0,
        "unreliable session identity must disable cross-request chain reuse"
    );
    assert_eq!(t_iso.incremental_probes_seen.load(Ordering::Relaxed), 0);

    // C) 客户端在 response.completed 之前提前取消读取 SSE 流：不得提交链，且记录为 cancelled + partial_estimated
    let (u_can, _, task_can) = spawn_spec_upstream(SpecUpstreamConfig {
        stream_slow_before_completed_ms: 600,
        ..Default::default()
    })
    .await;
    let db_can = Arc::new(Database::memory().unwrap());
    let (p_can, opt_can, url_can) = start_proxy_with_db(
        db_can.clone(),
        &u_can,
        "sk-can",
        "p-can",
        TrafficOptimizerConfig::default(),
    )
    .await;
    let resp = client
        .post(&url_can)
        .header("x-session-id", "sess-cancel")
        .json(&json!({"model":"gpt-5.3-codex","stream":true,"store":true,"input":[{"role":"user","content":[{"type":"input_text","text":"will cancel"}]}]}))
        .send()
        .await
        .unwrap();
    let mut stream = resp.bytes_stream();
    let _first = stream.next().await;
    drop(stream); // 仅读到 response.created + delta 后立即取消连接
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        opt_can.cache_snapshot().active_sessions,
        0,
        "cancelled SSE stream before response.completed must NOT commit session chain"
    );
    let can_stats = traffic::query_stats(&db_can, 1, "codex").unwrap();
    assert_eq!(can_stats["summary"]["cancelledRequests"].as_u64(), Some(1));
    assert_eq!(can_stats["summary"]["estimatedRows"].as_u64(), Some(1));
    assert_eq!(can_stats["summary"]["netSavedBytes"].as_i64(), Some(0));
    p_can.stop().await.unwrap();
    task_can.abort();

    p_iso.stop().await.unwrap();
    task_iso.abort();
}

/// 8. 数据库迁移可重复执行、备份可恢复、事务失败能完整回滚。
#[test]
fn spec_db_migration_idempotent_backup_restore_and_rollback_on_failure() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("zrouter-migration-test.db");
    let backup_path = dir.path().join("zrouter-migration-test.db.bak");

    // 1. 构造旧版 v1 文件数据库并写入旧行
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE zrouter_traffic_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                request_id TEXT NOT NULL, created_at INTEGER NOT NULL, app_type TEXT NOT NULL,
                provider_id TEXT NOT NULL, provider_name TEXT NOT NULL, model TEXT NOT NULL,
                session_id TEXT NOT NULL, protocol TEXT NOT NULL, status_code INTEGER NOT NULL,
                raw_request_bytes INTEGER NOT NULL, optimized_request_bytes INTEGER NOT NULL,
                wire_request_bytes INTEGER NOT NULL, retry_extra_bytes INTEGER NOT NULL,
                retry_count INTEGER NOT NULL, response_bytes INTEGER NOT NULL,
                image_count INTEGER NOT NULL, duplicate_image_count INTEGER NOT NULL,
                raw_image_bytes INTEGER NOT NULL, duplicate_image_bytes INTEGER NOT NULL,
                optimized_image_bytes INTEGER NOT NULL, optimization_mode TEXT NOT NULL,
                incremental_used INTEGER NOT NULL, files_api_used INTEGER NOT NULL,
                wire_encoding TEXT NOT NULL, cache_hits INTEGER NOT NULL,
                saved_bytes INTEGER NOT NULL, latency_ms INTEGER NOT NULL, first_token_ms INTEGER
            );
            INSERT INTO zrouter_traffic_logs VALUES (
                1,'legacy-1',1700000000,'codex','p1','P1','gpt-5','s1','openai_responses',200,
                1000,900,800,0,0,100,0,0,0,0,0,'smart',0,0,'gzip',0,200,50,10
            );",
        )
        .unwrap();
    }

    // 2. 创建冷备份
    std::fs::copy(&db_path, &backup_path).unwrap();

    // 3. 连续执行 3 次迁移，验证幂等可重复执行且旧行零丢失
    let db = Database::open_file_for_test(&db_path).unwrap();
    for _ in 0..3 {
        traffic::ensure_schema(&db).unwrap();
    }
    {
        let conn = db.conn.lock().unwrap();
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM zrouter_traffic_logs", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 1);

        // 4. 模拟事务内失败：插入后再触发错误，事务未提交自动回滚，表数据毫发无损
        let rollback_res: Result<(), rusqlite::Error> = (|| {
            let mut c = rusqlite::Connection::open(&db_path)?;
            let tx = c.transaction()?;
            tx.execute(
                "INSERT INTO zrouter_provider_capability_overrides
                 (scope_key, capability, decision, reason, updated_at)
                 VALUES ('k','gzip','deny','temp',1)",
                [],
            )?;
            tx.execute("ALTER TABLE non_existent_table ADD COLUMN boom INTEGER", [])?;
            tx.commit()?;
            Ok(())
        })();
        assert!(rollback_res.is_err());
        let ov_count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM zrouter_provider_capability_overrides",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(ov_count, 0, "failed migration transaction must roll back cleanly");
    }
    drop(db);

    // 5. 从备份恢复并验证可重新打开与再次迁移
    std::fs::copy(&backup_path, &db_path).unwrap();
    let restored = Database::open_file_for_test(&db_path).unwrap();
    traffic::ensure_schema(&restored).unwrap();
    let count_after_restore: i64 = restored
        .conn
        .lock()
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM zrouter_traffic_logs WHERE request_id = 'legacy-1'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count_after_restore, 1);
}

/// 复查问题 #1 复现与回归：同账号、同端点、不同会话使用相同图片时，绝不能跨会话复用 file_id。
#[tokio::test]
async fn review_fix1_same_account_different_sessions_never_share_file_id() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (u, tel, task) = spawn_spec_upstream(SpecUpstreamConfig {
        support_files_api: true,
        ..Default::default()
    })
    .await;
    let db = Arc::new(Database::memory().unwrap());
    let scope = CapabilityScope::build(
        "p-sess-iso",
        &format!("{u}/responses"),
        "sk-same-acct",
        "openai_responses",
        "gpt-5.3-codex",
    )
    .auth_endpoint_scope();
    let mut cfg = TrafficOptimizerConfig {
        mode: TrafficMode::Smart,
        files_api_upload: true,
        remote_files_upload_authorized: true,
        ..Default::default()
    };
    cfg.authorized_file_scopes.insert(scope);
    let (proxy, _, url) =
        start_proxy_with_db(db, &u, "sk-same-acct", "p-sess-iso", cfg).await;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let shared_img = synth_png_data_url(77, 640, 400);
    let req = json!({
        "model": "gpt-5.3-codex",
        "stream": true,
        "store": false,
        "input": [{
            "role": "user",
            "content": [
                {"type": "input_text", "text": "check image"},
                {"type": "input_image", "image_url": shared_img}
            ]
        }]
    });

    // 会话 A 跑 2 轮 -> 第 2 轮触发上传 file-spec-1 并缓存
    assert_eq!(send_sse(&client, &url, Some("sess-alpha"), &req).await.0, StatusCode::OK);
    assert_eq!(send_sse(&client, &url, Some("sess-alpha"), &req).await.0, StatusCode::OK);
    assert_eq!(tel.files_calls.load(Ordering::Relaxed), 1);

    // 同账号、同端点、全新会话 B 跑 2 轮：
    // 第 1 轮绝不能直接复用会话 A 的 file-spec-1；第 2 轮才应独立为会话 B 上传新的 file_id！
    let seen_before_b = tel.seen_file_ids.lock().await.len();
    assert_eq!(send_sse(&client, &url, Some("sess-beta"), &req).await.0, StatusCode::OK);
    {
        let seen = tel.seen_file_ids.lock().await;
        assert_eq!(
            seen.len(),
            seen_before_b,
            "session B turn 1 must NOT inherit session A's cached file_id: {:?}",
            &seen[seen_before_b..]
        );
    }
    assert_eq!(send_sse(&client, &url, Some("sess-beta"), &req).await.0, StatusCode::OK);
    assert_eq!(
        tel.files_calls.load(Ordering::Relaxed),
        2,
        "session B turn 2 must upload its own isolated file_id instead of reusing session A's"
    );

    proxy.stop().await.unwrap();
    task.abort();
}

/// 复查问题 #2 复现与回归：故障转移发送前必须校验 used + planned 字节预算，且文件上传纳入统一预算次数与字节管理。
#[tokio::test]
async fn review_fix2_failover_checks_used_plus_planned_budget_and_files_count_attempts() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (u1, t1, task1) = spawn_spec_upstream(SpecUpstreamConfig {
        fail_all_with_503_after_502: false,
        ..Default::default()
    })
    .await;
    // 用一个固定返回 503 的节点 1 和正常节点 2
    let fail_hits = Arc::new(AtomicUsize::new(0));
    let l1 = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let a1 = l1.local_addr().unwrap();
    let fh = fail_hits.clone();
    let h1 = tokio::spawn(async move {
        let app = Router::new().fallback(any(move || {
            let fh = fh.clone();
            async move {
                fh.fetch_add(1, Ordering::Relaxed);
                (StatusCode::SERVICE_UNAVAILABLE, r#"{"error":{"message":"down"}}"#)
            }
        }));
        let _ = axum::serve(l1, app).await;
    });

    let db = Arc::new(Database::memory().unwrap());
    let mut app_cfg = db.get_proxy_config_for_app(&AppType::Codex).await.unwrap();
    app_cfg.auto_failover_enabled = true;
    app_cfg.max_retries = 3;
    db.update_proxy_config_for_app(app_cfg).await.unwrap();

    for (idx, (id, url)) in [("pf-1", format!("http://{a1}/v1")), ("pf-2", u1)]
        .into_iter()
        .enumerate()
    {
        let mut p = Provider::with_id(
            id.to_owned(),
            format!("N {id}"),
            json!({"base_url": url, "auth": {"OPENAI_API_KEY": format!("sk-{id}")}}),
            None,
        );
        p.meta = Some(ProviderMeta::default());
        p.in_failover_queue = true;
        p.sort_index = Some(idx);
        db.save_provider(&AppType::Codex, &p).unwrap();
    }
    db.set_current_provider(&AppType::Codex, "pf-1").unwrap();

    // 请求体 1.5 MiB，预算上限 2 MiB：
    // 节点 1 首发用掉 1.5 MiB（< 2 MiB），如果故障转移只看 used >= max 就会误放行节点 2 再发 1.5 MiB（合计 3 MiB > 2 MiB）！
    // 正确行为：校验 used (1.5 MiB) + planned (1.5 MiB) = 3 MiB > 2 MiB -> 阻止发往节点 2！
    let cfg = TrafficOptimizerConfig {
        mode: TrafficMode::Custom,
        incremental_context: false,
        image_optimization: false,
        body_compression: BodyCompressionMode::Off,
        large_request_retry_guard: false,
        max_retry_budget_mb: 2,
        ..Default::default()
    };
    let opt = TrafficOptimizer::new_isolated(cfg);
    let proxy = ProxyServer::new(
        ProxyConfig {
            listen_port: 0,
            ..ProxyConfig::default()
        },
        db.clone(),
        None,
    )
    .with_traffic_optimizer(opt);
    let info = proxy.start().await.unwrap();
    let proxy_url = format!("http://{}:{}/v1/responses", info.address, info.port);

    let payload = json!({
        "model": "gpt-5.3-codex",
        "stream": false,
        "input": [{"role": "user", "content": [{"type": "input_text", "text": "B".repeat(1536 * 1024)}]}]
    });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let resp = client.post(&proxy_url).json(&payload).send().await.unwrap();
    assert!(!resp.status().is_success());
    assert_eq!(fail_hits.load(Ordering::Relaxed), 1);
    assert_eq!(
        t1.responses_calls.load(Ordering::Relaxed),
        0,
        "node 2 must be blocked because used (1.5 MiB) + planned (1.5 MiB) exceeds 2 MiB budget"
    );

    // 同步核对文件上传也消耗 RequestRetryBudget 统一次数上限
    let mut b = super::RequestRetryBudget::new(2, 10 * 1024 * 1024, None, false);
    assert!(b.try_consume_file_upload(1024).is_ok());
    assert_eq!(b.attempts_used, 1, "file upload must count toward unified attempt budget");
    assert!(b.try_consume_file_upload(1024).is_ok());
    assert!(
        b.try_consume_file_upload(1024).is_err(),
        "3rd file upload must be rejected when unified attempt budget (2) is exhausted"
    );

    proxy.stop().await.unwrap();
    h1.abort();
    task1.abort();
}

/// 复查问题 #3 复现与回归：Responses SSE 仅收到 response.created 后正常 EOF，不得判定为成功也不得产生正节省。
#[tokio::test]
async fn review_fix3_responses_sse_created_only_eof_is_failed_and_zero_savings() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (u, _, task) = spawn_spec_upstream(SpecUpstreamConfig {
        created_only_disconnect: true,
        ..Default::default()
    })
    .await;
    let db = Arc::new(Database::memory().unwrap());
    let (proxy, opt, url) =
        start_proxy_with_db(db.clone(), &u, "sk-r3", "p-r3", TrafficOptimizerConfig::default())
            .await;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let big = "line\n".repeat(15_000); // 会走 gzip 压缩，若误判为成功就会产生虚假正节省！
    let body = json!({
        "model": "gpt-5.3-codex",
        "stream": true,
        "store": true,
        "input": [{"role": "user", "content": [{"type": "input_text", "text": big}]}]
    });
    let _ = send_sse(&client, &url, Some("sess-r3"), &body).await;
    tokio::time::sleep(Duration::from_millis(120)).await;

    assert_eq!(opt.cache_snapshot().active_sessions, 0);
    let stats = traffic::query_stats(&db, 1, "codex").unwrap();
    assert_eq!(
        stats["summary"]["succeededRequests"].as_u64(),
        Some(0),
        "created-only EOF on Responses SSE must NOT count as succeeded"
    );
    assert_eq!(stats["summary"]["failedRequests"].as_u64(), Some(1));
    assert_eq!(
        stats["summary"]["netSavedBytes"].as_i64(),
        Some(0),
        "incomplete Responses SSE must NEVER produce positive savings"
    );
    assert!(stats["summary"]["savedRatio"].is_null());

    proxy.stop().await.unwrap();
    task.abort();
}

/// 复查问题 #4 复现与回归：429 保留 HTTP Retry-After 响应头，且超过请求剩余预算时安全结束不提前重试。
#[tokio::test]
async fn review_fix4_429_preserves_retry_after_header_and_stops_when_exceeding_budget() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let hits_n1 = Arc::new(AtomicUsize::new(0));
    let hits_n2 = Arc::new(AtomicUsize::new(0));

    let l1 = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let a1 = l1.local_addr().unwrap();
    let h1 = tokio::spawn({
        let hits = hits_n1.clone();
        async move {
            let app = Router::new().fallback(any(move || {
                let hits = hits.clone();
                async move {
                    hits.fetch_add(1, Ordering::Relaxed);
                    // HTTP 响应头给出 Retry-After: 30，正文不含任何 retry_after 字段
                    (
                        StatusCode::TOO_MANY_REQUESTS,
                        [
                            (header::CONTENT_TYPE, "application/json"),
                            (header::RETRY_AFTER, "30"),
                        ],
                        r#"{"error":{"message":"rate limited"}}"#,
                    )
                }
            }));
            let _ = axum::serve(l1, app).await;
        }
    });

    let l2 = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let a2 = l2.local_addr().unwrap();
    let h2 = tokio::spawn({
        let hits = hits_n2.clone();
        async move {
            let app = Router::new().fallback(any(move || {
                let hits = hits.clone();
                async move {
                    hits.fetch_add(1, Ordering::Relaxed);
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "application/json")],
                        r#"{"id":"resp_ok","status":"completed","output":[]}"#,
                    )
                }
            }));
            let _ = axum::serve(l2, app).await;
        }
    });

    let db = Arc::new(Database::memory().unwrap());
    let mut app_cfg = db.get_proxy_config_for_app(&AppType::Codex).await.unwrap();
    app_cfg.auto_failover_enabled = true;
    app_cfg.max_retries = 3;
    app_cfg.non_streaming_timeout = 3; // 预算截止时间约 6s，远小于 Retry-After: 30s！
    db.update_proxy_config_for_app(app_cfg).await.unwrap();

    for (idx, (id, url)) in [
        ("rl-1", format!("http://{a1}/v1")),
        ("rl-2", format!("http://{a2}/v1")),
    ]
    .into_iter()
    .enumerate()
    {
        let mut p = Provider::with_id(
            id.to_owned(),
            format!("RL {id}"),
            json!({"base_url": url, "auth": {"OPENAI_API_KEY": format!("sk-{id}")}}),
            None,
        );
        p.meta = Some(ProviderMeta::default());
        p.in_failover_queue = true;
        p.sort_index = Some(idx);
        db.save_provider(&AppType::Codex, &p).unwrap();
    }
    db.set_current_provider(&AppType::Codex, "rl-1").unwrap();

    let opt = TrafficOptimizer::new_isolated(TrafficOptimizerConfig::default());
    let proxy = ProxyServer::new(
        ProxyConfig {
            listen_port: 0,
            ..ProxyConfig::default()
        },
        db,
        None,
    )
    .with_traffic_optimizer(opt);
    let info = proxy.start().await.unwrap();
    let proxy_url = format!("http://{}:{}/v1/responses", info.address, info.port);

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let started = std::time::Instant::now();
    let resp = client
        .post(&proxy_url)
        .json(&json!({"model":"gpt-5.3-codex","stream":false,"input":[{"role":"user","content":"hi"}]}))
        .send()
        .await
        .unwrap();
    let elapsed = started.elapsed();

    assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(hits_n1.load(Ordering::Relaxed), 1);
    assert_eq!(
        hits_n2.load(Ordering::Relaxed),
        0,
        "when Retry-After (30s) exceeds request budget (~6s), must stop safely without premature retry"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "exceeding budget must exit immediately instead of sleeping 2s and retrying early, elapsed={elapsed:?}"
    );

    proxy.stop().await.unwrap();
    h1.abort();
    h2.abort();
}

/// 复查问题 #5 复现与回归：脱敏审计禁止把上游错误正文、提示词片段、完整 response ID、密钥或文件路径落盘。
#[test]
fn review_fix5_sanitization_strips_raw_upstream_body_prompts_and_response_ids() {
    let leaked_upstream_body = r#"{"error":{"message":"Prompt rejected: 'SELECT secret_password FROM users' for resp_0123456789abcdef0123456789abcdef with file-abcdef1234567890 at /Users/alice/private.key"}}"#;
    let summary = super::sanitize_error_summary(400, leaked_upstream_body);
    assert!(!summary.contains("secret_password"), "must strip prompt fragment: {summary}");
    assert!(!summary.contains("resp_0123456789"), "must strip full response id: {summary}");
    assert!(!summary.contains("file-abcdef"), "must strip file id: {summary}");
    assert!(!summary.contains("/Users/alice"), "must strip local path: {summary}");

    let html_502 = "<!DOCTYPE html><html><head><title>secret-host.internal | 502: Bad gateway</title></head><body>upstream body</body></html>";
    let s502 = super::sanitize_error_summary(502, html_502);
    assert!(!s502.contains("secret-host.internal"), "must not leak gateway hostname from HTML title: {s502}");
    assert!(s502.contains("502"));
}
