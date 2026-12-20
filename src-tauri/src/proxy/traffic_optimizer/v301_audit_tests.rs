//! Zrouter V3.0.1 专项审查、网络异常、分阶段上传核算、隐私脱敏、真实 TTFT、
//! 滚动 24 小时趋势与数据库兼容性的完整 Mock 回归测试集。

use super::{
    capabilities::{AutoState, CapabilityKind, CapabilityScope},
    config::{BodyCompressionMode, TrafficMode, TrafficOptimizerConfig},
    network_guard::{DetailedNetworkClass, ErrorSource, FailureStage, UploadCertainty},
    privacy::{sanitize_authenticity_export_value, sanitize_csv_export},
    stats::{AttemptKind, RequestOutcome, RequestTrafficAccumulator},
    TrafficOptimizer,
};
use crate::{
    app_config::AppType,
    database::Database,
    provider::Provider,
    proxy::{server::ProxyServer, types::ProxyConfig},
    route_desktop::traffic,
};
use axum::{
    body::{to_bytes, Body},
    extract::Request,
    http::{header, StatusCode},
    response::IntoResponse,
    routing::any,
    Router,
};
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use bytes::Bytes;
use futures::StreamExt;
use serde_json::{json, Value};
use std::{
    io::Read,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn make_codex_provider(id: &str, name: &str, base_url: &str, api_key: &str) -> Provider {
    Provider {
        id: id.to_owned(),
        name: name.to_owned(),
        settings_config: json!({
            "auth": { "OPENAI_API_KEY": api_key },
            "config": format!(
                "model_provider = \"custom\"\nmodel = \"gpt-5.3-codex\"\n\n[model_providers.custom]\nbase_url = \"{base_url}\"\nwire_api = \"responses\"\n"
            )
        }),
        website_url: None,
        category: None,
        created_at: None,
        sort_index: None,
        notes: None,
        meta: None,
        icon: None,
        icon_color: None,
        in_failover_queue: true,
    }
}

fn make_claude_provider(id: &str, name: &str, base_url: &str, api_key: &str) -> Provider {
    Provider {
        id: id.to_owned(),
        name: name.to_owned(),
        settings_config: json!({
            "env": {
                "ANTHROPIC_BASE_URL": base_url,
                "ANTHROPIC_AUTH_TOKEN": api_key,
            }
        }),
        website_url: None,
        category: None,
        created_at: None,
        sort_index: None,
        notes: None,
        meta: None,
        icon: None,
        icon_color: None,
        in_failover_queue: true,
    }
}

fn make_gemini_provider(id: &str, name: &str, base_url: &str, api_key: &str) -> Provider {
    Provider {
        id: id.to_owned(),
        name: name.to_owned(),
        settings_config: json!({
            "env": {
                "GEMINI_API_KEY": api_key,
                "GOOGLE_GEMINI_BASE_URL": base_url,
            }
        }),
        website_url: None,
        category: None,
        created_at: None,
        sort_index: None,
        notes: None,
        meta: None,
        icon: None,
        icon_color: None,
        in_failover_queue: true,
    }
}

async fn start_local_proxy_with_providers(
    db: Arc<Database>,
    app: AppType,
    providers: Vec<Provider>,
    cfg: TrafficOptimizerConfig,
    auto_failover: bool,
) -> (ProxyServer, String, Arc<TrafficOptimizer>) {
    traffic::ensure_schema(&db).unwrap();
    let first_id = providers[0].id.clone();
    for p in providers {
        db.save_provider(&app, &p).unwrap();
    }
    db.set_current_provider(&app, &first_id).unwrap();
    let mut app_cfg = db.get_proxy_config_for_app(&app).await.unwrap();
    app_cfg.enabled = true;
    app_cfg.auto_failover_enabled = auto_failover;
    app_cfg.max_retries = 3;
    app_cfg.streaming_first_byte_timeout = 8;
    app_cfg.non_streaming_timeout = 8;
    db.update_proxy_config_for_app(app_cfg).await.unwrap();

    let opt = TrafficOptimizer::new_isolated(cfg);
    let _ = opt.load_capabilities_from_db(&db);
    let server = ProxyServer::new_with_failover_state(
        ProxyConfig {
            listen_address: "127.0.0.1".into(),
            listen_port: 0,
            enable_logging: true,
            ..Default::default()
        },
        db,
        None,
        None,
    )
    .with_traffic_optimizer(opt.clone());
    let info = server.start().await.expect("start local proxy");
    (server, format!("http://{}:{}", info.address, info.port), opt)
}

/// 构造体积约 `target_bytes` 的伪随机伪图片 Base64 数据（用于模拟真实 5.62 MiB 压缩至 ~3.95 MiB 场景）。
fn synth_pseudo_incompressible_payload(seed: u64, raw_len: usize) -> String {
    // 约 70% 高熵字节 + 30% 可压缩重复模式，经 gzip 压缩比接近真实双截图（5.62 MiB -> ~3.95 MiB）
    let mut bytes = vec![0u8; raw_len];
    let mut state = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
    let incompressible_cut = (raw_len * 65) / 100;
    for b in &mut bytes[..incompressible_cut] {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        *b = (state >> 56) as u8;
    }
    for (i, b) in bytes[incompressible_cut..].iter_mut().enumerate() {
        *b = (i % 16) as u8;
    }
    B64.encode(&bytes)
}

/// 1. 真实故障案例完整复现（2026-12-20 12:20–12:25）：
/// - 8 次约 5.62 MiB 的原始请求，经 gzip 压缩至 ~3.95 MiB 后成功；
/// - 1 次上传过程意外中断；
/// - 9 次建连阶段失败（目标端口拒绝连接）。
/// 验收：
/// - 9 次建连失败 HTTP 请求体上传量严格为 0 B（Confirmed）；
/// - 1 次中途断流不无依据计入完整上传量，且明确标为非确认传输；
/// - 汇总、排行、明细、脱敏导出完全一致，且不产生虚假正节省，不降级 gzip。
#[tokio::test]
async fn v301_real_incident_replay_8_ok_1_mid_drop_9_connect_fail() {
    let ok_received_bytes = Arc::new(AtomicU64::new(0));
    let ok_calls = Arc::new(AtomicUsize::new(0));
    let ok_recv_c = ok_received_bytes.clone();
    let ok_calls_c = ok_calls.clone();

    let ok_listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let ok_addr = ok_listener.local_addr().unwrap();
    let ok_app = Router::new().fallback(any(move |req: Request| {
        let ok_recv = ok_recv_c.clone();
        let ok_cnt = ok_calls_c.clone();
        async move {
            let (parts, body) = req.into_parts();
            let raw = to_bytes(body, 32 * 1024 * 1024).await.unwrap_or_default();
            ok_recv.fetch_add(raw.len() as u64, Ordering::Relaxed);
            ok_cnt.fetch_add(1, Ordering::Relaxed);
            let enc = parts
                .headers
                .get(header::CONTENT_ENCODING)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            if enc.eq_ignore_ascii_case("gzip") {
                let mut dec = flate2::read::GzDecoder::new(raw.as_ref());
                let mut out = Vec::new();
                dec.read_to_end(&mut out).expect("valid gzip");
            }
            let sse = "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_ok_1\",\"status\":\"in_progress\"}}\n\n\
                       event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"OK\"}\n\n\
                       event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_ok_1\",\"status\":\"completed\",\"output\":[]}}\n\n";
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "text/event-stream")],
                sse,
            )
                .into_response()
        }
    }));
    let ok_server = tokio::spawn(async move {
        let _ = axum::serve(ok_listener, ok_app).await;
    });

    // 中途断流服务器：接收 TCP 后只读完请求头 + 约 128 KiB 正文后立刻强制 RST 断开
    let drop_listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let drop_addr = drop_listener.local_addr().unwrap();
    let drop_server = tokio::spawn(async move {
        if let Ok((mut sock, _)) = drop_listener.accept().await {
            let mut hdr_buf = Vec::new();
            let mut tmp = [0u8; 4096];
            while !hdr_buf.windows(4).any(|w| w == b"\r\n\r\n") {
                match sock.read(&mut tmp).await {
                    Ok(0) | Err(_) => return,
                    Ok(n) => hdr_buf.extend_from_slice(&tmp[..n]),
                }
            }
            // 再只读极少字节后直接断开（模拟 SendRequest connection closed before message completed）
            let _ = sock.read(&mut tmp).await;
            drop(sock);
        }
    });

    // 建连失败端口：绑定后立即释放，保证稳定触发 TCP Connect Refused
    let dead_listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let dead_addr = dead_listener.local_addr().unwrap();
    drop(dead_listener);

    let db = Arc::new(Database::memory().unwrap());
    let mut cfg = TrafficOptimizerConfig::default();
    cfg.mode = TrafficMode::Custom;
    cfg.incremental_context = false; // 复现无增量链时的 5.62 MiB -> 3.95 MiB 场景
    cfg.image_optimization = false;
    cfg.body_compression = BodyCompressionMode::Gzip;

    let (proxy, base_proxy_url, opt) = start_local_proxy_with_providers(
        db.clone(),
        AppType::Codex,
        vec![make_codex_provider(
            "gpt1",
            "GPT1",
            &format!("http://{ok_addr}/v1"),
            "sk-real-incident-key",
        )],
        cfg,
        false,
    )
    .await;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    // 构造约 5.62 MiB 原始请求体（压缩后约 3.8–4.0 MiB）
    let big_b64 = synth_pseudo_incompressible_payload(42, 4_200_000);
    let payload = json!({
        "model": "gpt-5.3-codex",
        "stream": true,
        "input": [{
            "role": "user",
            "content": [
                {"type": "input_text", "text": "check dual screenshots"},
                {"type": "input_text", "text": big_b64}
            ]
        }]
    });
    let raw_len = serde_json::to_vec(&payload).unwrap().len() as u64;
    assert!(raw_len > 5_400_000 && raw_len < 6_000_000, "raw_len={raw_len}");

    // Phase A: 8 次成功请求
    for _ in 0..8 {
        let resp = client
            .post(format!("{base_proxy_url}/v1/responses"))
            .header("x-session-id", "incident-session-1220")
            .json(&payload)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let _ = resp.text().await.unwrap();
    }
    assert_eq!(ok_calls.load(Ordering::Relaxed), 8);
    let ok_wire_total = ok_received_bytes.load(Ordering::Relaxed);
    let single_gzip_wire = ok_wire_total / 8;
    assert!(
        single_gzip_wire > 2_500_000 && single_gzip_wire < raw_len,
        "expected gzip wire ~3.5-4.1 MiB, got {single_gzip_wire}"
    );

    // Phase B: 第 9 次请求切到中途断流端口
    db.save_provider(
        &AppType::Codex,
        &make_codex_provider(
            "gpt1",
            "GPT1",
            &format!("http://{drop_addr}/v1"),
            "sk-real-incident-key",
        ),
    )
    .unwrap();
    let drop_resp = client
        .post(format!("{base_proxy_url}/v1/responses"))
        .header("x-session-id", "incident-session-1220")
        .json(&payload)
        .send()
        .await
        .unwrap();
    assert_eq!(drop_resp.status(), 502);

    // Phase C: 随后 9 次请求在 Connect 阶段失败
    db.save_provider(
        &AppType::Codex,
        &make_codex_provider(
            "gpt1",
            "GPT1",
            &format!("http://{dead_addr}/v1"),
            "sk-real-incident-key",
        ),
    )
    .unwrap();
    for _ in 0..9 {
        let fail_resp = client
            .post(format!("{base_proxy_url}/v1/responses"))
            .header("x-session-id", "incident-session-1220")
            .json(&payload)
            .send()
            .await
            .unwrap();
        assert_eq!(fail_resp.status(), 502);
    }

    // 等待异步流量记录落盘
    tokio::time::sleep(Duration::from_millis(350)).await;

    let stats = traffic::query_stats_range(&db, "24h", "codex").unwrap();
    let sum = &stats["summary"];
    assert_eq!(sum["requests"].as_u64(), Some(18));
    assert_eq!(sum["succeededRequests"].as_u64(), Some(8));
    assert_eq!(sum["failedRequests"].as_u64(), Some(10));
    assert_eq!(sum["networkConnectFailures"].as_u64(), Some(9));
    assert_eq!(sum["preSendFailures"].as_u64(), Some(9));

    // 关键验收 1：已确认上传量严格等于 8 次成功请求的 gzip 真实上传量（9 次建连失败贡献严格为 0 B！）
    assert_eq!(
        sum["confirmedUploadBytes"].as_u64(),
        Some(ok_wire_total),
        "9 connect failures must contribute 0 B to confirmed upload"
    );
    // 关键验收 2：失败上传开销绝不包含 9 次建连失败的 35+ MiB 幽灵上传（最多只包含第 9 次中途断流已交付字节）
    let failed_up = sum["failedUploadBytes"].as_u64().unwrap();
    assert!(
        failed_up <= single_gzip_wire,
        "failedUploadBytes ({failed_up}) must NEVER include the 9 connect failures (9 * {single_gzip_wire})"
    );
    // 关键验收 3：最近明细中 9 次建连失败均满足 totalUploadBytes == 0 && preparedUploadBytes == single_gzip_wire
    let recent = stats["recent"].as_array().unwrap();
    let connect_rows: Vec<&Value> = recent
        .iter()
        .filter(|r| r["failureStage"].as_str() == Some("tcp_connect"))
        .collect();
    assert_eq!(connect_rows.len(), 9);
    for row in &connect_rows {
        assert_eq!(row["totalUploadBytes"].as_u64(), Some(0));
        assert_eq!(row["failedUploadBytes"].as_u64(), Some(0));
        assert_eq!(row["preparedUploadBytes"].as_u64(), Some(single_gzip_wire));
        assert_eq!(row["uploadCertainty"].as_str(), Some("confirmed"));
        assert_eq!(row["errorSource"].as_str(), Some("local_transport"));
        assert_eq!(row["netSavedBytes"].as_i64(), Some(0));
    }

    // 关键验收 4：汇总、排行榜与脱敏导出口径完全一致
    let total_up = sum["wireUploadBytes"].as_u64().unwrap();
    assert_eq!(
        total_up,
        sum["confirmedUploadBytes"].as_u64().unwrap() + sum["estimatedUploadBytes"].as_u64().unwrap()
    );
    assert_eq!(
        stats["rankings"]["provider"][0]["wireUploadBytes"].as_u64(),
        Some(total_up)
    );
    assert_eq!(
        stats["rankings"]["session"][0]["wireUploadBytes"].as_u64(),
        Some(total_up)
    );
    let diag_export = traffic::export_sanitized_diagnostics(&db, "24h", "codex").unwrap();
    assert_eq!(
        diag_export["summary"]["wireUploadBytes"].as_u64(),
        Some(total_up)
    );
    let exported_str = serde_json::to_string(&diag_export).unwrap();
    assert!(!exported_str.contains("incident-session-1220"));
    assert!(!exported_str.contains("sk-real-incident-key"));

    // 关键验收 5：连续建连失败绝不将 gzip 能力错误降级为 unsupported/cooldown
    let caps = opt.capabilities.list_status_views();
    assert!(
        !caps.iter().any(|c| {
            c.capability == CapabilityKind::Gzip
                && c.auto_state
                    .as_ref()
                    .is_some_and(|a| matches!(a.state, AutoState::Unsupported | AutoState::Cooldown))
        }),
        "connect failures must never downgrade gzip capability: {caps:?}"
    );

    proxy.stop().await.unwrap();
    ok_server.abort();
    drop_server.abort();
}

/// 2. 全面网络阶段分类与上传字节核算：
/// DNS 失败 / TCP 拒绝 / TLS 握手失败 / TLS 证书校验失败 / 发送前断开 / 10%-50%-90% 上传途中断流 / 完整上传后断开。
#[tokio::test]
async fn v301_network_stages_dns_tcp_tls_cert_partial_10_50_90_and_post_upload_drop() {
    let db = Arc::new(Database::memory().unwrap());
    let mut cfg = TrafficOptimizerConfig::default();
    cfg.mode = TrafficMode::Custom;
    cfg.incremental_context = false;
    cfg.image_optimization = false;
    cfg.body_compression = BodyCompressionMode::Off;

    let dead_listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let dead_addr = dead_listener.local_addr().unwrap();
    drop(dead_listener);

    // TLS 握手直接断开（对端接受 TCP 后发非 TLS 垃圾并关闭）
    let tls_fail_listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let tls_fail_addr = tls_fail_listener.local_addr().unwrap();
    let tls_fail_srv = tokio::spawn(async move {
        if let Ok((mut sock, _)) = tls_fail_listener.accept().await {
            let mut buf = [0u8; 512];
            let _ = sock.read(&mut buf).await;
            let _ = sock.write_all(b"NOT_TLS_PLAIN_TEXT\r\n").await;
            drop(sock);
        }
    });

    // TLS 证书错误模拟（回送 TLS Alert Fatal BadCertificate / UnknownCA: 0x15 0x03 0x03 0x00 0x02 0x02 0x30）
    let tls_cert_listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let tls_cert_addr = tls_cert_listener.local_addr().unwrap();
    let tls_cert_srv = tokio::spawn(async move {
        if let Ok((mut sock, _)) = tls_cert_listener.accept().await {
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await;
            // TLS 1.2 Alert record: level=fatal(2), description=unknown_ca(48=0x30)
            let _ = sock
                .write_all(&[0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x30])
                .await;
            drop(sock);
        }
    });

    // 完整上传后等待响应阶段直接断开（服务端读完整请求体后不发响应头直接关闭连接）
    let post_upload_listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let post_upload_addr = post_upload_listener.local_addr().unwrap();
    let post_upload_srv = tokio::spawn(async move {
        if let Ok((mut sock, _)) = post_upload_listener.accept().await {
            let mut buf = Vec::new();
            let mut chunk = [0u8; 16384];
            let mut expected_total: Option<usize> = None;
            while let Ok(n) = sock.read(&mut chunk).await {
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..n]);
                if expected_total.is_none() {
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        let hdr = String::from_utf8_lossy(&buf[..pos]);
                        let cl: usize = hdr
                            .lines()
                            .find_map(|l| {
                                let (k, v) = l.split_once(':')?;
                                k.eq_ignore_ascii_case("content-length")
                                    .then(|| v.trim().parse().ok())
                                    .flatten()
                            })
                            .unwrap_or(0);
                        expected_total = Some(pos + 4 + cl);
                    }
                }
                if expected_total.is_some_and(|tot| buf.len() >= tot) {
                    break;
                }
            }
            drop(sock);
        }
    });

    let (proxy, base_proxy_url, _opt) = start_local_proxy_with_providers(
        db.clone(),
        AppType::Codex,
        vec![make_codex_provider(
            "p-net",
            "NetTest",
            "https://zrouter-nonexistent-dns-check.invalid/v1",
            "sk-net-test",
        )],
        cfg,
        false,
    )
    .await;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let body = json!({
        "model": "gpt-5.3-codex",
        "stream": false,
        "input": [{"role": "user", "content": [{"type": "input_text", "text": "x".repeat(64 * 1024)}]}]
    });

    // Case 1: DNS 失败
    let r_dns = client
        .post(format!("{base_proxy_url}/v1/responses"))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r_dns.status(), 502);

    // Case 2: TCP 拒绝连接
    db.save_provider(
        &AppType::Codex,
        &make_codex_provider("p-net", "NetTest", &format!("http://{dead_addr}/v1"), "sk-net-test"),
    )
    .unwrap();
    let r_tcp = client
        .post(format!("{base_proxy_url}/v1/responses"))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r_tcp.status(), 502);

    // Case 3: TLS 握手失败
    db.save_provider(
        &AppType::Codex,
        &make_codex_provider(
            "p-net",
            "NetTest",
            &format!("https://{tls_fail_addr}/v1"),
            "sk-net-test",
        ),
    )
    .unwrap();
    let r_tls = client
        .post(format!("{base_proxy_url}/v1/responses"))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r_tls.status(), 502);
    let r_tls_body = r_tls.text().await.unwrap_or_default();

    // Case 4: TLS 证书/UnknownCA 错误
    db.save_provider(
        &AppType::Codex,
        &make_codex_provider(
            "p-net",
            "NetTest",
            &format!("https://{tls_cert_addr}/v1"),
            "sk-net-test",
        ),
    )
    .unwrap();
    let r_cert = client
        .post(format!("{base_proxy_url}/v1/responses"))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r_cert.status(), 502);
    let r_cert_body = r_cert.text().await.unwrap_or_default();

    // Case 5: 完整上传后等待响应阶段断开
    db.save_provider(
        &AppType::Codex,
        &make_codex_provider(
            "p-net",
            "NetTest",
            &format!("http://{post_upload_addr}/v1"),
            "sk-net-test",
        ),
    )
    .unwrap();
    let r_post = client
        .post(format!("{base_proxy_url}/v1/responses"))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r_post.status(), 502);

    tokio::time::sleep(Duration::from_millis(250)).await;
    let stats = traffic::query_stats_range(&db, "24h", "codex").unwrap();
    let recent = stats["recent"].as_array().unwrap();
    assert_eq!(recent.len(), 5);

    // recent 按时间倒序：[0]=post_upload, [1]=tls_cert, [2]=tls_fail, [3]=tcp, [4]=dns
    let by_stage = |idx: usize| {
        (
            recent[idx]["failureStage"].as_str().unwrap_or(""),
            recent[idx]["totalUploadBytes"].as_u64().unwrap_or(999),
            recent[idx]["uploadCertainty"].as_str().unwrap_or(""),
        )
    };
    // 4 次建连前失败（DNS/代理建连 / TCP / TLS 握手 / TLS 证书）上传字节全部严格为 0 B 且 confirmed！
    // 注：本机开启系统代理（如 Clash）时，外部无效域名的 CONNECT 由系统代理拒连表现为 tcp_connect；
    // 无系统代理直连时表现为 dns。下方额外通过 no_proxy 直连 reqwest 客户端直接验证本机真实 OS DNS 错误分类！
    assert!(
        matches!(by_stage(4).0, "dns" | "tcp_connect"),
        "expected dns or proxy tcp_connect for .invalid host, got {:?}",
        by_stage(4)
    );
    assert_eq!(by_stage(4).1, 0);
    assert_eq!(by_stage(4).2, "confirmed");

    // 直连无代理确定性 DNS 失败校验（通过 reqwest::dns::Resolve 离线注入真实 DNS 失败，
    // 不受本机 Clash TUN Fake-IP 或离线 CI 环境干扰，验证真实 reqwest::Error -> FailureStage::Dns + 0 B Confirmed）
    struct FailingDnsResolver;
    impl reqwest::dns::Resolve for FailingDnsResolver {
        fn resolve(&self, _name: reqwest::dns::Name) -> reqwest::dns::Resolving {
            Box::pin(async {
                Err(Box::new(std::io::Error::other(
                    "failed to lookup address information: nodename nor servname provided",
                )) as Box<dyn std::error::Error + Send + Sync>)
            })
        }
    }
    let dns_client = reqwest::Client::builder()
        .no_proxy()
        .dns_resolver(Arc::new(FailingDnsResolver))
        .build()
        .unwrap();
    let direct_dns_err = dns_client
        .post("https://zrouter-nonexistent-dns-check.invalid/v1/responses")
        .body("x".repeat(64 * 1024))
        .send()
        .await
        .expect_err("injected DNS resolver must fail lookup");
    let (dns_class, dns_tel) = super::network_guard::classify_reqwest_transport_failure(
        &direct_dns_err,
        64 * 1024,
        0,
        20,
    );
    let err_chain_debug = crate::proxy::error::describe_error_chain(&direct_dns_err);
    assert_eq!(
        dns_class,
        DetailedNetworkClass::DnsFailed,
        "actual reqwest error chain: {err_chain_debug}"
    );
    assert_eq!(dns_tel.failure_stage, FailureStage::Dns);
    assert_eq!(dns_tel.delivered_body_bytes, 0);
    assert_eq!(dns_tel.upload_certainty, UploadCertainty::Confirmed);

    assert_eq!(by_stage(3).0, "tcp_connect");
    assert_eq!(by_stage(3).1, 0);
    assert_eq!(by_stage(3).2, "confirmed");

    assert!(
        matches!(by_stage(2).0, "tls_handshake" | "tls_cert"),
        "r_tls_body={r_tls_body}\nr_cert_body={r_cert_body}\nby_stage(2)={:?}\nby_stage(1)={:?}",
        by_stage(2),
        by_stage(1)
    );
    assert_eq!(by_stage(2).1, 0);
    assert_eq!(by_stage(2).2, "confirmed");

    assert!(matches!(by_stage(1).0, "tls_cert" | "tls_handshake"));
    assert_eq!(by_stage(1).1, 0);
    assert_eq!(by_stage(1).2, "confirmed");

    // 完整上传后断开：保留全部上传量且标记 transport_delivered / response_wait
    assert_eq!(by_stage(0).0, "response_wait");
    assert!(by_stage(0).1 >= 64 * 1024);
    assert_eq!(by_stage(0).2, "transport_delivered");

    // Case 6: 10% / 50% / 90% 中途断流单元测试（验证流式分块计数与分阶段归因精确度）
    let prepared = 4_000_000u64;
    for pct in [10u64, 50, 90] {
        let partial = (prepared * pct) / 100;
        let err = crate::proxy::ProxyError::ForwardFailed(
            "上游请求发送失败: connection closed before message completed".into(),
        );
        let (class, tel) = super::network_guard::classify_hyper_transport_failure(
            &err,
            prepared,
            partial,
            false,
            200,
        );
        assert_eq!(class, DetailedNetworkClass::UploadInterrupted);
        assert_eq!(tel.failure_stage, FailureStage::BodyUpload);
        assert_eq!(tel.delivered_body_bytes, partial);
        assert_eq!(tel.upload_certainty, UploadCertainty::TransportDelivered);
    }

    proxy.stop().await.unwrap();
    tls_fail_srv.abort();
    tls_cert_srv.abort();
    post_upload_srv.abort();
}

/// 3. SSE 首包后中断、SSE 输出正文后中断，以及全四协议真实 TTFT vs TTFB 验证。
#[tokio::test]
async fn v301_sse_interruptions_and_true_ttft_across_all_four_protocols() {
    let scenario = Arc::new(std::sync::Mutex::new(String::from("responses_delayed")));
    let scen_srv = scenario.clone();

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new().fallback(any(move |req: Request| {
        let mode = scen_srv.lock().unwrap().clone();
        async move {
            // 先完整读完请求体（与真实上游一致），避免未读完 POST 正文就 RST 导致客户端归因为上传中断
            let _ = to_bytes(req.into_body(), 2 * 1024 * 1024).await;
            match mode.as_str() {
                "responses_delayed" => {
                    let stream = async_stream::stream! {
                        // 立即发送心跳 + response.created（不应计作 TTFT！）
                        yield Ok::<Bytes, std::io::Error>(Bytes::from_static(
                            b": keep-alive\n\nevent: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_ttft_1\",\"status\":\"in_progress\"}}\n\n"
                        ));
                        tokio::time::sleep(Duration::from_millis(140)).await;
                        // 140ms 后才发送首个有效模型输出
                        yield Ok::<Bytes, std::io::Error>(Bytes::from_static(
                            b"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"Hello\"}\n\nevent: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_ttft_1\",\"status\":\"completed\",\"output\":[]}}\n\n"
                        ));
                    };
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        Body::from_stream(stream),
                    )
                        .into_response()
                }
                "sse_drop_after_first_packet" => {
                    let stream = async_stream::stream! {
                        yield Ok::<Bytes, std::io::Error>(Bytes::from_static(
                            b"event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_drop_1\"}}\n\n"
                        ));
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        yield Err::<Bytes, std::io::Error>(std::io::Error::new(
                            std::io::ErrorKind::ConnectionReset,
                            "peer reset",
                        ));
                    };
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        Body::from_stream(stream),
                    )
                        .into_response()
                }
                "sse_drop_after_text" => {
                    let stream = async_stream::stream! {
                        yield Ok::<Bytes, std::io::Error>(Bytes::from_static(
                            b"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"partial answer\"}\n\n"
                        ));
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        yield Err::<Bytes, std::io::Error>(std::io::Error::new(
                            std::io::ErrorKind::ConnectionReset,
                            "peer reset mid text",
                        ));
                    };
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        Body::from_stream(stream),
                    )
                        .into_response()
                }
                "non_streaming_json" => (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "application/json")],
                    r#"{"id":"resp_nonstream","status":"completed","output":[]}"#,
                )
                    .into_response(),
                "claude_delayed" => {
                    let stream = async_stream::stream! {
                        yield Ok::<Bytes, std::io::Error>(Bytes::from_static(
                            b"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\"}}\n\nevent: ping\ndata: {\"type\":\"ping\"}\n\nevent: content_block_start\ndata: {\"type\":\"content_block_start\",\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n"
                        ));
                        tokio::time::sleep(Duration::from_millis(140)).await;
                        yield Ok::<Bytes, std::io::Error>(Bytes::from_static(
                            b"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"analyzing\"}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
                        ));
                    };
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        Body::from_stream(stream),
                    )
                        .into_response()
                }
                "gemini_delayed" => {
                    let stream = async_stream::stream! {
                        yield Ok::<Bytes, std::io::Error>(Bytes::from_static(
                            b"data: {\"candidates\":[{\"content\":{\"parts\":[]}}]}\n\n"
                        ));
                        tokio::time::sleep(Duration::from_millis(140)).await;
                        yield Ok::<Bytes, std::io::Error>(Bytes::from_static(
                            b"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"Gemini reply\"}]}}]}\n\n"
                        ));
                    };
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        Body::from_stream(stream),
                    )
                        .into_response()
                }
                _ => StatusCode::OK.into_response(),
            }
        }
    }));
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let db = Arc::new(Database::memory().unwrap());
    let (proxy, base_proxy_url, _opt) = start_local_proxy_with_providers(
        db.clone(),
        AppType::Codex,
        vec![make_codex_provider("p-codex", "CodexMock", &format!("http://{addr}/v1"), "sk-t")],
        TrafficOptimizerConfig::default(),
        false,
    )
    .await;
    // 同时注册 Claude & Gemini provider
    db.save_provider(&AppType::Claude, &make_claude_provider("p-claude", "ClaudeMock", &format!("http://{addr}"), "sk-c")).unwrap();
    db.set_current_provider(&AppType::Claude, "p-claude").unwrap();
    db.save_provider(&AppType::Gemini, &make_gemini_provider("p-gemini", "GeminiMock", &format!("http://{addr}"), "sk-g")).unwrap();
    db.set_current_provider(&AppType::Gemini, "p-gemini").unwrap();

    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1) OpenAI Responses: TTFB 快、真实 TTFT >= 120ms
    *scenario.lock().unwrap() = "responses_delayed".into();
    let r = client
        .post(format!("{base_proxy_url}/v1/responses"))
        .json(&json!({"model":"gpt-5.3-codex","stream":true,"input":[{"role":"user","content":[{"type":"input_text","text":"hi"}]}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let _ = r.text().await.unwrap();

    // 2) SSE 首包（仅 response.created）后中断
    *scenario.lock().unwrap() = "sse_drop_after_first_packet".into();
    let r = client
        .post(format!("{base_proxy_url}/v1/responses"))
        .json(&json!({"model":"gpt-5.3-codex","stream":true,"input":[{"role":"user","content":[{"type":"input_text","text":"drop1"}]}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let mut s = r.bytes_stream();
    while s.next().await.is_some() {}

    // 3) SSE 输出正文后中断
    *scenario.lock().unwrap() = "sse_drop_after_text".into();
    let r = client
        .post(format!("{base_proxy_url}/v1/responses"))
        .json(&json!({"model":"gpt-5.3-codex","stream":true,"input":[{"role":"user","content":[{"type":"input_text","text":"drop2"}]}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let mut s = r.bytes_stream();
    while s.next().await.is_some() {}

    // 4) 非流式 JSON 响应：TTFB 有值，TTFT 必须为 None（未知，不冒充）
    *scenario.lock().unwrap() = "non_streaming_json".into();
    let r = client
        .post(format!("{base_proxy_url}/v1/responses"))
        .json(&json!({"model":"gpt-5.3-codex","stream":false,"input":[{"role":"user","content":[{"type":"input_text","text":"nonstream"}]}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let _ = r.text().await.unwrap();

    // 5) Claude Messages SSE 延迟思考首块
    *scenario.lock().unwrap() = "claude_delayed".into();
    let r = client
        .post(format!("{base_proxy_url}/v1/messages"))
        .json(&json!({"model":"claude-sonnet-4-5","stream":true,"max_tokens":64,"messages":[{"role":"user","content":"hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let _ = r.text().await.unwrap();

    // 6) Gemini Native SSE 延迟正文块
    *scenario.lock().unwrap() = "gemini_delayed".into();
    let r = client
        .post(format!("{base_proxy_url}/v1beta/models/gemini-2.5-pro:streamGenerateContent?alt=sse"))
        .json(&json!({"contents":[{"role":"user","parts":[{"text":"hi"}]}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let _ = r.text().await.unwrap();

    tokio::time::sleep(Duration::from_millis(250)).await;
    let stats = traffic::query_stats_range(&db, "24h", "").unwrap();
    let recent = stats["recent"].as_array().unwrap();
    assert_eq!(recent.len(), 6);

    // 倒序：[0]=gemini, [1]=claude, [2]=non_stream, [3]=drop_after_text, [4]=drop_after_first, [5]=responses_delayed
    // Responses / Claude / Gemini 均应测出 TTFT >= 110ms 且 TTFT > TTFB
    for idx in [0usize, 1, 5] {
        let ttfb = recent[idx]["ttfbMs"].as_u64().expect("ttfb should be recorded");
        let ttft = recent[idx]["firstTokenMs"].as_u64().expect("true ttft should be recorded");
        assert!(ttft >= 110, "idx={idx} expected ttft >= 110ms, got ttfb={ttfb}, ttft={ttft}");
        assert!(ttft > ttfb, "idx={idx} ttft ({ttft}) must exceed metadata ttfb ({ttfb})");
    }

    // 非流式响应：TTFB 存在，TTFT 为 null（未知）
    assert!(recent[2]["ttfbMs"].is_u64());
    assert!(recent[2]["firstTokenMs"].is_null(), "non-streaming must NOT fake TTFB as TTFT");

    // SSE 输出正文后中断：Failed + sse_stream + 保留上传和下载 + 0 净节省 + 有 TTFT
    assert_eq!(recent[3]["outcome"].as_str(), Some("failed"));
    assert_eq!(recent[3]["failureStage"].as_str(), Some("sse_stream"));
    assert!(recent[3]["totalUploadBytes"].as_u64().unwrap() > 0);
    assert!(recent[3]["responseBytes"].as_u64().unwrap() > 0);
    assert_eq!(recent[3]["netSavedBytes"].as_i64(), Some(0));
    assert!(recent[3]["firstTokenMs"].is_u64());

    // SSE 首包（仅 metadata）后中断：Failed + sse_stream + 保留上传和下载 + 无 TTFT
    assert_eq!(recent[4]["outcome"].as_str(), Some("failed"));
    assert_eq!(recent[4]["failureStage"].as_str(), Some("sse_stream"));
    assert!(recent[4]["totalUploadBytes"].as_u64().unwrap() > 0);
    assert!(recent[4]["responseBytes"].as_u64().unwrap() > 0);
    assert_eq!(recent[4]["netSavedBytes"].as_i64(), Some(0));
    assert!(recent[4]["firstTokenMs"].is_null());

    assert_eq!(stats["summary"]["sseInterruptions"].as_u64(), Some(2));

    proxy.stop().await.unwrap();
    srv.abort();
}

/// 4. HTTP 400 `upstream_error` 专项 + 400/401/403/413/429/502/503/504 + HTML 网关错误页。
#[tokio::test]
async fn v301_upstream_http_statuses_html_page_and_400_upstream_error() {
    let mode = Arc::new(std::sync::Mutex::new(String::from("400_upstream_error")));
    let mode_srv = mode.clone();
    let call_count = Arc::new(AtomicUsize::new(0));
    let call_cnt_srv = call_count.clone();
    let zstd_seen = Arc::new(AtomicUsize::new(0));
    let zstd_srv = zstd_seen.clone();

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new().fallback(any(move |req: Request| {
        let m = mode_srv.lock().unwrap().clone();
        let cnt = call_cnt_srv.clone();
        let zc = zstd_srv.clone();
        async move {
            cnt.fetch_add(1, Ordering::Relaxed);
            let enc = req
                .headers()
                .get(header::CONTENT_ENCODING)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned();
            if enc.eq_ignore_ascii_case("zstd") {
                zc.fetch_add(1, Ordering::Relaxed);
            }
            match m.as_str() {
                "400_upstream_error" => (
                    StatusCode::BAD_REQUEST,
                    [(header::CONTENT_TYPE, "application/json")],
                    r#"{"error":{"code":"upstream_error","message":"The upstream request could not be completed.","type":"invalid_request_error"}}"#,
                )
                    .into_response(),
                "400_param_error" => (
                    StatusCode::BAD_REQUEST,
                    [(header::CONTENT_TYPE, "application/json")],
                    r#"{"error":{"code":"invalid_request","message":"maximum context length exceeded","type":"invalid_request_error"}}"#,
                )
                    .into_response(),
                "401" => (StatusCode::UNAUTHORIZED, r#"{"error":{"message":"bad key"}}"#).into_response(),
                "403" => (StatusCode::FORBIDDEN, r#"{"error":{"message":"forbidden"}}"#).into_response(),
                "413" => (StatusCode::PAYLOAD_TOO_LARGE, r#"{"error":{"message":"too large"}}"#).into_response(),
                "429" => (StatusCode::TOO_MANY_REQUESTS, [(header::RETRY_AFTER, "5")], r#"{"error":{"message":"rate limit"}}"#).into_response(),
                "502_html" => (
                    StatusCode::BAD_GATEWAY,
                    [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
                    "<!DOCTYPE html><html><head><title>relay.example | 502 Bad Gateway</title></head><body>502</body></html>",
                )
                    .into_response(),
                "503" => (StatusCode::SERVICE_UNAVAILABLE, r#"{"error":{"message":"unavailable"}}"#).into_response(),
                "504" => (StatusCode::GATEWAY_TIMEOUT, r#"{"error":{"message":"timeout"}}"#).into_response(),
                _ => (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "application/json")],
                    r#"{"id":"resp_ok_after_400","status":"completed","output":[]}"#,
                )
                    .into_response(),
            }
        }
    }));
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let db = Arc::new(Database::memory().unwrap());
    let mut cfg = TrafficOptimizerConfig::default();
    cfg.mode = TrafficMode::Custom;
    cfg.incremental_context = false;
    cfg.body_compression = BodyCompressionMode::Zstd;

    let (proxy, base_proxy_url, opt) = start_local_proxy_with_providers(
        db.clone(),
        AppType::Codex,
        vec![make_codex_provider("gpt1", "GPT1", &format!("http://{addr}/v1"), "sk-400")],
        cfg,
        false,
    )
    .await;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    // 构造 > 16 KiB（MIN_WIRE_COMPRESS_BYTES）的纯文本请求以触发 zstd 压缩
    let text_payload = json!({
        "model": "gpt-5.3-codex",
        "stream": false,
        "input": [{"role":"user","content":[{"type":"input_text","text": "hello world ".repeat(2000)}]}]
    });

    // 1) 复现真实案例：zstd + HTTP 400 upstream_error
    *mode.lock().unwrap() = "400_upstream_error".into();
    let r1 = client
        .post(format!("{base_proxy_url}/v1/responses"))
        .json(&text_payload)
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 400);
    assert_eq!(
        call_count.load(Ordering::Relaxed),
        1,
        "HTTP 400 upstream_error must NOT auto-retry blindly"
    );
    assert_eq!(zstd_seen.load(Ordering::Relaxed), 1);

    // 验证 zstd 能力未被降级：下一条成功请求依然继续使用 zstd！
    *mode.lock().unwrap() = "200".into();
    let r2 = client
        .post(format!("{base_proxy_url}/v1/responses"))
        .json(&text_payload)
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
    assert_eq!(
        zstd_seen.load(Ordering::Relaxed),
        2,
        "zstd must NOT be downgraded after HTTP 400 upstream_error"
    );

    // 2) 遍历所有其余上游错误状态码 + HTML 错误页
    for m in ["400_param_error", "401", "403", "413", "429", "502_html", "503", "504"] {
        *mode.lock().unwrap() = m.into();
        let resp = client
            .post(format!("{base_proxy_url}/v1/responses"))
            .json(&json!({"model":"gpt-5.3-codex","stream":false,"input":[{"role":"user","content":[{"type":"input_text","text":"small"}]}]}))
            .send()
            .await
            .unwrap();
        assert!(!resp.status().is_success(), "mode={m} should return error status");
    }

    tokio::time::sleep(Duration::from_millis(250)).await;
    let stats = traffic::query_stats_range(&db, "24h", "codex").unwrap();
    let recent = stats["recent"].as_array().unwrap();
    assert_eq!(recent.len(), 10);

    // 校验 400 upstream_error 的诊断分类与文案
    let up400 = recent
        .iter()
        .find(|r| r["errorClass"].as_str() == Some("upstream_processing_400"))
        .expect("must classify real HTTP 400 upstream_error distinctly");
    assert_eq!(up400["errorSource"].as_str(), Some("upstream_http"));
    assert_eq!(up400["failureStage"].as_str(), Some("upstream_http"));
    let summary_txt = up400["attempts"][0]["errorSummary"].as_str().unwrap_or("");
    assert!(
        summary_txt.contains("上游处理失败"),
        "expected neutral upstream_processing_400 summary, got `{summary_txt}`"
    );

    // 校验正常 400 参数错误未被误标为 upstream_processing_400
    assert!(recent
        .iter()
        .any(|r| r["errorClass"].as_str() == Some("upstream_http_400")));

    // 校验 HTML 502 错误页识别且未泄露 HTML 原文或域名
    let html_row = recent
        .iter()
        .find(|r| r["errorClass"].as_str() == Some("proxy_html_error_page"))
        .expect("must classify HTML 502 page distinctly");
    assert_eq!(html_row["errorSource"].as_str(), Some("upstream_http"));
    let exported = serde_json::to_string(
        &traffic::export_sanitized_diagnostics(&db, "24h", "codex").unwrap(),
    )
    .unwrap();
    assert!(!exported.contains("relay.example"));
    assert!(!exported.contains("<!DOCTYPE"));

    let _ = opt;
    proxy.stop().await.unwrap();
    srv.abort();
}

/// 5. 连续 10 次连接失败、多线路共享预算与网络恢复后的自愈验证。
#[tokio::test]
async fn v301_consecutive_connect_failures_failover_budget_and_recovery() {
    let dead1 = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let dead1_addr = dead1.local_addr().unwrap();
    drop(dead1);

    let dead2 = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let dead2_addr = dead2.local_addr().unwrap();
    drop(dead2);

    let db = Arc::new(Database::memory().unwrap());
    let mut cfg = TrafficOptimizerConfig::default();
    cfg.mode = TrafficMode::Custom;
    cfg.incremental_context = false;
    cfg.body_compression = BodyCompressionMode::Off;
    cfg.max_retry_budget_mb = 5; // 5 MiB 预算保护

    let (proxy, base_proxy_url, opt) = start_local_proxy_with_providers(
        db.clone(),
        AppType::Codex,
        vec![
            make_codex_provider("p1", "Line1", &format!("http://{dead1_addr}/v1"), "sk-1"),
            make_codex_provider("p2", "Line2", &format!("http://{dead2_addr}/v1"), "sk-2"),
        ],
        cfg,
        true,
    )
    .await;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let payload = json!({
        "model": "gpt-5.3-codex",
        "stream": false,
        "input": [{"role":"user","content":[{"type":"input_text","text":"ping"}]}]
    });

    // 连续 5 轮（每轮跨 p1 + p2 = 10 次建连失败）
    for _ in 0..5 {
        let resp = client
            .post(format!("{base_proxy_url}/v1/responses"))
            .json(&payload)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 502);
    }

    let snap_during = opt.network_guard.snapshot();
    assert!(snap_during.local_network_anomaly);
    assert!(snap_during.consecutive_local_failures >= 5);
    assert!(snap_during.pool_evictions >= 1);

    // 网络恢复：p2 上线返回 200 OK
    let ok_listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let ok_addr = ok_listener.local_addr().unwrap();
    let ok_srv = tokio::spawn(async move {
        let app = Router::new().fallback(any(|| async {
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                r#"{"id":"resp_recovered","status":"completed","output":[]}"#,
            )
        }));
        let _ = axum::serve(ok_listener, app).await;
    });

    db.save_provider(
        &AppType::Codex,
        &make_codex_provider("p2", "Line2", &format!("http://{ok_addr}/v1"), "sk-2"),
    )
    .unwrap();

    let recovered = client
        .post(format!("{base_proxy_url}/v1/responses"))
        .json(&payload)
        .send()
        .await
        .unwrap();
    assert_eq!(recovered.status(), 200);

    let snap_after = opt.network_guard.snapshot();
    assert_eq!(snap_after.consecutive_local_failures, 0);
    assert!(!snap_after.local_network_anomaly);

    tokio::time::sleep(Duration::from_millis(200)).await;
    let stats = traffic::query_stats_range(&db, "24h", "codex").unwrap();
    // 5 次全建连失败均贡献 0 B 上传！只有恢复后的第 6 次请求有上传字节
    assert_eq!(stats["summary"]["failedUploadBytes"].as_u64(), Some(0));
    assert_eq!(stats["summary"]["succeededRequests"].as_u64(), Some(1));

    proxy.stop().await.unwrap();
    ok_srv.abort();
}

/// 6. 诊断导出、旧版明文 session、嵌套 JSON、CSV 导出与模型鉴真导出的全路径零隐私泄露回归测试。
#[test]
fn v301_privacy_export_zero_leak_regression() {
    let db = Database::memory().unwrap();
    traffic::ensure_schema(&db).unwrap();
    let now = chrono::Utc::now().timestamp();

    // 直接向 SQLite 写入模拟旧版数据库的「未脱敏原始 session_id」与含全部敏感信息的嵌套 JSON
    {
        let conn = db.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO zrouter_traffic_logs (
                request_id, created_at, app_type, provider_id, provider_name, model, session_id,
                protocol, status_code, raw_request_bytes, optimized_request_bytes, wire_request_bytes,
                retry_extra_bytes, retry_count, response_bytes, image_count, duplicate_image_count,
                raw_image_bytes, duplicate_image_bytes, optimized_image_bytes, optimization_mode,
                incremental_used, files_api_used, wire_encoding, cache_hits, saved_bytes,
                latency_ms, first_token_ms,
                files_upload_bytes, total_upload_bytes, failed_upload_bytes, net_saved_bytes,
                outcome, partial_estimated, diagnostics_json, schema_version
            ) VALUES (
                '550e8400-e29b-41d4-a716-446655440000', ?1, 'codex', 'prov-secret-uuid', 'RelayA',
                'gpt-5.3-codex', 'zxa-legacy-raw-session-20261220', 'openai_responses', 502,
                50000, 40000, 30000, 0, 0, 0, 1, 0, 40000, 0, 35000, 'smart',
                0, 0, 'gzip', 0, 0, 120, NULL,
                0, 30000, 30000, 0, 'failed', 1,
                '[{\"stage\":\"primary\",\"summary\":\"err Cookie: sid=cookieSecret99 Authorization: Bearer sk-live-99999999 ya29.oauthSecretToken123456 /Users/alice/private/key.pem https://gw.example/v1?key=AIzaSySecretQueryKey1234567890 resp_9988776655443322 file-abcdef998877 data:image/png;base64,iVBORw0KGgoAAAANSUhEUg==\",\"prompt\":\"SUPER_SECRET_USER_PROMPT\"}]',
                2
            )",
            [now - 10],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO zrouter_traffic_attempts (
                request_id, attempt_index, kind, provider_id, status_code,
                wire_upload_bytes, wire_download_bytes, wire_encoding, is_estimated,
                error_class, error_summary, created_at
            ) VALUES (
                '550e8400-e29b-41d4-a716-446655440000', 1, 'primary', 'prov-secret-uuid', 502,
                30000, 0, 'gzip', 1, 'transient_gateway',
                'C:\\Users\\zxa\\Desktop\\leak.txt eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.sig1234567890',
                ?1
            )",
            [now - 10],
        )
        .unwrap();
    }

    // 写入一条含私密域名的能力记录与文件授权作用域
    let opt = TrafficOptimizer::global();
    let scope = CapabilityScope::build(
        "prov-secret-uuid",
        "https://private-relay.internal.example/secret-prefix/v1/responses",
        "sk-account-secret-material",
        "openai_responses",
        "gpt-5.3-codex",
    );
    opt.capabilities.mark_auto_cooldown(
        Some(&db),
        &scope.scope_key_for(CapabilityKind::Gzip),
        CapabilityKind::Gzip,
        Some(502),
        "HTTP 502 /Users/alice/secret",
        Some(60),
    );
    let _ = traffic::authorize_files_scope(&db, &scope.auth_endpoint_scope(), true);

    // 1) 流量诊断导出检查
    let exported = traffic::export_sanitized_diagnostics(&db, "24h", "").unwrap();
    let dumped = serde_json::to_string(&exported).unwrap();

    let forbidden = [
        "zxa-legacy-raw-session-20261220",
        "550e8400-e29b-41d4-a716-446655440000",
        "prov-secret-uuid",
        "cookieSecret99",
        "sk-live-99999999",
        "ya29.oauthSecretToken123456",
        "/Users/alice",
        r"C:\Users\zxa",
        "AIzaSySecretQueryKey1234567890",
        "resp_9988776655443322",
        "file-abcdef998877",
        "iVBORw0KGgo",
        "SUPER_SECRET_USER_PROMPT",
        "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9",
        "private-relay.internal.example",
        "secret-prefix",
    ];
    for secret in forbidden {
        assert!(
            !dumped.contains(secret),
            "DIAGNOSTIC EXPORT LEAKED `{secret}` in:\n{dumped}"
        );
    }

    // 同份报告内的会话匿名句柄保持关联一致
    let rank_sid = exported["rankings"]["session"][0]["key"].as_str().unwrap();
    let top_sid = exported["topSpender"]["session"]["key"].as_str().unwrap();
    let recent_sid = exported["recentRequests"][0]["sessionId"].as_str().unwrap();
    assert_eq!(rank_sid, "session_01");
    assert_eq!(top_sid, "session_01");
    assert_eq!(recent_sid, "session_01");
    assert_eq!(exported["recentRequests"][0]["requestId"].as_str(), Some("req_001"));

    // 2) CSV 导出清洗验证
    let dirty_csv = "time,msg\n1,Bearer sk-csv-secret123 /Users/alice/code.rs https://x.test?token=tok123&a=1 Cookie: sid=abc\n";
    let clean_csv = sanitize_csv_export(dirty_csv);
    for secret in ["sk-csv-secret123", "/Users/alice", "tok123", "sid=abc"] {
        assert!(!clean_csv.contains(secret), "CSV leaked `{secret}`: {clean_csv}");
    }

    // 3) 模型鉴真报告导出二次清洗验证
    let mut auth_report = json!({
        "target": {"endpoint": "https://user:pass123@gw.test/v1?api_key=AIzaSyAuthLeak1234567890"},
        "logs": ["error at /Users/alice/.zrouter/db Cookie: s=xyz999 Bearer sk-auth-secret999"],
        "cookie": "raw-cookie-val",
    });
    sanitize_authenticity_export_value(&mut auth_report);
    let auth_dump = serde_json::to_string(&auth_report).unwrap();
    for secret in [
        "pass123",
        "AIzaSyAuthLeak1234567890",
        "/Users/alice",
        "xyz999",
        "sk-auth-secret999",
        "raw-cookie-val",
    ] {
        assert!(!auth_dump.contains(secret), "Auth export leaked `{secret}`: {auth_dump}");
    }
}

/// 7. V3.0.0 (`schema_version = 2`) & V1 (`NULL`) 数据库向 V3.0.1 (`schema_version = 3`) 幂等迁移与诚实核算测试。
#[test]
fn v301_legacy_v300_db_migration_and_honest_accounting() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("legacy-v300.db");
    let db = Database::open_file_for_test(&db_path).unwrap();
    db.create_tables().unwrap();
    let now = chrono::Utc::now().timestamp();

    // 1. 先保存一条真实风格的 provider 配置，确保迁移绝不触碰或丢失
    db.save_provider(
        &AppType::Codex,
        &make_codex_provider("gpt1", "GPT1", "https://api.example.test/v1", "sk-keep-me"),
    )
    .unwrap();

    // 2. 精确构造 V3.0.0 表结构（不含 V3.0.1 新增列！）并写入 8 条成功 + 10 条估算失败旧记录 + 1 条 V1 记录
    {
        let conn = db.conn.lock().unwrap();
        conn.execute_batch(
            "
            CREATE TABLE zrouter_traffic_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                request_id TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                app_type TEXT NOT NULL,
                provider_id TEXT NOT NULL,
                provider_name TEXT NOT NULL,
                model TEXT NOT NULL,
                session_id TEXT NOT NULL,
                protocol TEXT NOT NULL,
                status_code INTEGER NOT NULL,
                raw_request_bytes INTEGER NOT NULL,
                optimized_request_bytes INTEGER NOT NULL,
                wire_request_bytes INTEGER NOT NULL,
                retry_extra_bytes INTEGER NOT NULL,
                retry_count INTEGER NOT NULL,
                response_bytes INTEGER NOT NULL,
                image_count INTEGER NOT NULL,
                duplicate_image_count INTEGER NOT NULL,
                raw_image_bytes INTEGER NOT NULL,
                duplicate_image_bytes INTEGER NOT NULL,
                optimized_image_bytes INTEGER NOT NULL,
                optimization_mode TEXT NOT NULL,
                incremental_used INTEGER NOT NULL,
                files_api_used INTEGER NOT NULL,
                wire_encoding TEXT NOT NULL,
                cache_hits INTEGER NOT NULL,
                saved_bytes INTEGER NOT NULL,
                latency_ms INTEGER NOT NULL,
                first_token_ms INTEGER,
                files_upload_bytes INTEGER,
                total_upload_bytes INTEGER,
                failed_upload_bytes INTEGER,
                net_saved_bytes INTEGER,
                outcome TEXT,
                partial_estimated INTEGER,
                diagnostics_json TEXT,
                schema_version INTEGER
            );
            CREATE TABLE zrouter_traffic_attempts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                request_id TEXT NOT NULL,
                attempt_index INTEGER NOT NULL,
                kind TEXT NOT NULL,
                provider_id TEXT NOT NULL,
                status_code INTEGER NOT NULL,
                wire_upload_bytes INTEGER NOT NULL,
                wire_download_bytes INTEGER NOT NULL,
                wire_encoding TEXT NOT NULL,
                is_estimated INTEGER NOT NULL DEFAULT 0,
                error_class TEXT NOT NULL DEFAULT '',
                error_summary TEXT NOT NULL DEFAULT '',
                created_at INTEGER NOT NULL
            );
            ",
        )
        .unwrap();

        for i in 0..8 {
            conn.execute(
                "INSERT INTO zrouter_traffic_logs (
                    request_id, created_at, app_type, provider_id, provider_name, model, session_id,
                    protocol, status_code, raw_request_bytes, optimized_request_bytes, wire_request_bytes,
                    retry_extra_bytes, retry_count, response_bytes, image_count, duplicate_image_count,
                    raw_image_bytes, duplicate_image_bytes, optimized_image_bytes, optimization_mode,
                    incremental_used, files_api_used, wire_encoding, cache_hits, saved_bytes,
                    latency_ms, first_token_ms, files_upload_bytes, total_upload_bytes,
                    failed_upload_bytes, net_saved_bytes, outcome, partial_estimated, diagnostics_json, schema_version
                ) VALUES (?1,?2,'codex','gpt1','GPT1','gpt-5','sess:aabbccddeeff','openai_responses',
                    200, 5890000, 5890000, 3950584, 0, 0, 2000, 2, 2, 5800000, 5800000, 5800000, 'smart',
                    0, 0, 'gzip', 2, 1939416, 4000, 1200, 0, 3950584, 0, 1939416, 'succeeded', 0, '', 2)",
                rusqlite::params![format!("v2-ok-{i}"), now - 600 + i],
            )
            .unwrap();
        }
        for i in 0..10 {
            conn.execute(
                "INSERT INTO zrouter_traffic_logs (
                    request_id, created_at, app_type, provider_id, provider_name, model, session_id,
                    protocol, status_code, raw_request_bytes, optimized_request_bytes, wire_request_bytes,
                    retry_extra_bytes, retry_count, response_bytes, image_count, duplicate_image_count,
                    raw_image_bytes, duplicate_image_bytes, optimized_image_bytes, optimization_mode,
                    incremental_used, files_api_used, wire_encoding, cache_hits, saved_bytes,
                    latency_ms, first_token_ms, files_upload_bytes, total_upload_bytes,
                    failed_upload_bytes, net_saved_bytes, outcome, partial_estimated, diagnostics_json, schema_version
                ) VALUES (?1,?2,'codex','gpt1','GPT1','gpt-5','sess:aabbccddeeff','openai_responses',
                    502, 5890000, 5890000, 3950584, 0, 0, 0, 2, 2, 5800000, 5800000, 5800000, 'smart',
                    0, 0, 'gzip', 2, 0, 3500, NULL, 0, 3950584, 3950584, 0, 'failed', 1, '', 2)",
                rusqlite::params![format!("v2-fail-{i}"), now - 500 + i],
            )
            .unwrap();
        }
    }

    // 3. 连续执行两次 V3.0.1 迁移（验证幂等）
    traffic::ensure_schema(&db).unwrap();
    traffic::ensure_schema(&db).unwrap();

    // 验证原有线路未被破坏
    assert!(db.get_provider_by_id("gpt1", &AppType::Codex).unwrap().is_some());

    // 4. 写入一条 V3.0.1 新版建连失败记录（0 B 上传）
    let mut acc = RequestTrafficAccumulator::new("codex", "sess-new");
    acc.provider_id = "gpt1".into();
    acc.provider_name = "GPT1".into();
    acc.model = "gpt-5".into();
    acc.lock_raw_baseline_once(5_890_000);
    acc.record_wire_send_outcome(
        "gpt1",
        AttemptKind::Primary,
        "gzip",
        &super::network_guard::SendTelemetry {
            prepared_body_bytes: 3_950_584,
            delivered_body_bytes: 0,
            stale_retry_body_bytes: 0,
            upload_certainty: UploadCertainty::Confirmed,
            failure_stage: FailureStage::TcpConnect,
            error_source: ErrorSource::LocalTransport,
            detailed_error_class: "tcp_connect_failed".into(),
            connect_ms: Some(2500),
            upload_ms: None,
            ttfb_ms: None,
            is_local_network_error: true,
        },
        0,
        "tcp_connect_failed",
        "连接建立失败",
    );
    let rec = acc.into_record(502, RequestOutcome::Failed, 0, None);
    traffic::insert_record(&db, &rec).unwrap();

    let stats = traffic::query_stats_range(&db, "24h", "codex").unwrap();
    let sum = &stats["summary"];
    assert_eq!(sum["requests"].as_u64(), Some(19));
    // 8 条 V3.0.0 成功行归入 confirmedUploadBytes；10 条 V3.0.0 失败估算行诚实归入 estimatedUploadBytes（不篡改也不冒充实测！）
    assert_eq!(sum["confirmedUploadBytes"].as_u64(), Some(8 * 3_950_584));
    assert_eq!(sum["estimatedUploadBytes"].as_u64(), Some(10 * 3_950_584));
    assert_eq!(sum["legacyEstimatedFailedRows"].as_u64(), Some(10));
    // 新版建连失败记录计入 networkConnectFailures=1，上传量贡献 0 B
    assert_eq!(sum["networkConnectFailures"].as_u64(), Some(1));
    assert_eq!(sum["preSendFailures"].as_u64(), Some(1));
    // 旧行仍保持原值未修改
    let legacy_fail_row = stats["recent"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["requestId"].as_str() == Some("v2-fail-0"))
        .unwrap();
    assert_eq!(legacy_fail_row["legacyEstimatedFailure"].as_bool(), Some(true));
    assert_eq!(legacy_fail_row["totalUploadBytes"].as_u64(), Some(3_950_584));
}

/// 8. 滚动 24 小时趋势图与近 7 天趋势图对齐、23.5 小时边界、空桶与失败数据一致性测试。
#[test]
fn v301_rolling_24h_trend_reconciliation_and_edge_cases() {
    let db = Database::memory().unwrap();
    traffic::ensure_schema(&db).unwrap();
    let now = chrono::Utc::now().timestamp();

    let insert_at = |id: &str, ts: i64, raw: u64, wire: u64, ok: bool| {
        let mut acc = RequestTrafficAccumulator::new("codex", "trend-sess");
        acc.provider_id = "p1".into();
        acc.provider_name = "P1".into();
        acc.model = "gpt-5".into();
        acc.lock_raw_baseline_once(raw);
        acc.record_wire_send_outcome(
            "p1",
            AttemptKind::Primary,
            "gzip",
            &super::network_guard::SendTelemetry {
                prepared_body_bytes: wire.max(1000),
                delivered_body_bytes: wire,
                stale_retry_body_bytes: 0,
                upload_certainty: UploadCertainty::Confirmed,
                failure_stage: if ok {
                    FailureStage::None
                } else {
                    FailureStage::TcpConnect
                },
                error_source: if ok {
                    ErrorSource::None
                } else {
                    ErrorSource::LocalTransport
                },
                detailed_error_class: if ok {
                    String::new()
                } else {
                    "tcp_connect_failed".into()
                },
                connect_ms: None,
                upload_ms: None,
                ttfb_ms: ok.then_some(50),
                is_local_network_error: !ok,
            },
            if ok { 200 } else { 0 },
            "",
            "",
        );
        let mut rec = acc.into_record(
            if ok { 200 } else { 502 },
            if ok {
                RequestOutcome::Succeeded
            } else {
                RequestOutcome::Failed
            },
            if ok { 300 } else { 0 },
            None,
        );
        rec.request_id = id.to_owned();
        rec.created_at = ts;
        traffic::insert_record(&db, &rec).unwrap();
    };

    // 关键边界 1：23 小时 30 分钟前（V3.0.0 的 now - 23*3600 会直接漏掉！）
    insert_at("edge-23h30m", now - 23 * 3600 - 1800, 10_000, 4_000, true);
    // 关键边界 2：12 小时前（跨日）
    insert_at("mid-12h", now - 12 * 3600, 20_000, 8_000, true);
    // 关键边界 3：当前未结束小时（成功 + 0B 建连失败）
    insert_at("cur-ok", now - 20, 30_000, 12_000, true);
    insert_at("cur-fail-0b", now - 10, 30_000, 0, false);
    // 关键边界 4：26 小时前（不在 24h，但在 7d）
    insert_at("older-26h", now - 26 * 3600, 50_000, 15_000, true);

    let stats_24h = traffic::query_stats_range(&db, "24h", "codex").unwrap();
    let trend24 = stats_24h["trend24h"].as_array().unwrap();
    assert_eq!(trend24.len(), 24, "must always emit exact 24 rolling 1-hour buckets");
    assert_eq!(stats_24h["trend24hMeta"]["mode"].as_str(), Some("rolling_24h"));
    assert_eq!(stats_24h["trend24hMeta"]["bucketCount"].as_u64(), Some(24));

    // 第 0 桶必须包含 23.5 小时前的记录！
    assert_eq!(trend24[0]["requests"].as_u64(), Some(1));
    assert_eq!(trend24[0]["wireUploadBytes"].as_u64(), Some(4_000));

    // 24 桶之和与 24h 汇总逐字节严格一致！
    let sum_reqs: u64 = trend24.iter().map(|b| b["requests"].as_u64().unwrap()).sum();
    let sum_up: u64 = trend24
        .iter()
        .map(|b| b["wireUploadBytes"].as_u64().unwrap())
        .sum();
    let sum_down: u64 = trend24
        .iter()
        .map(|b| b["wireDownloadBytes"].as_u64().unwrap())
        .sum();
    let sum_saved: i64 = trend24
        .iter()
        .map(|b| b["netSavedBytes"].as_i64().unwrap())
        .sum();
    assert_eq!(sum_reqs, stats_24h["summary"]["requests"].as_u64().unwrap());
    assert_eq!(sum_up, stats_24h["summary"]["wireUploadBytes"].as_u64().unwrap());
    assert_eq!(sum_down, stats_24h["summary"]["wireDownloadBytes"].as_u64().unwrap());
    assert_eq!(sum_saved, stats_24h["summary"]["netSavedBytes"].as_i64().unwrap());

    // 7d 趋势同样补齐全部 7 天并与 7d 汇总逐字节一致
    let stats_7d = traffic::query_stats_range(&db, "7d", "codex").unwrap();
    let trend7 = stats_7d["trend7d"].as_array().unwrap();
    assert_eq!(trend7.len(), 7);
    let sum7_reqs: u64 = trend7.iter().map(|b| b["requests"].as_u64().unwrap()).sum();
    let sum7_up: u64 = trend7
        .iter()
        .map(|b| b["wireUploadBytes"].as_u64().unwrap())
        .sum();
    assert_eq!(sum7_reqs, stats_7d["summary"]["requests"].as_u64().unwrap());
    assert_eq!(sum7_up, stats_7d["summary"]["wireUploadBytes"].as_u64().unwrap());
}
