//! Zrouter V3.0.1 发布前专项审计测试集：
//! 1. 12 类网络状态变化/断连错误 × 6 个交付比例（0/10/40/50/90/100%）= 72 组合完整回归矩阵；
//! 2. 20 个真实本地 TCP/TLS Socket 分阶段断流与边界集成测试（覆盖表 01–20）；
//! 3. 真实本地 Socket + 真实 `build_counting_body` 读取计数的网络状态变化故障注入端到端测试；
//! 4. 2026-12-20 12:20–12:25 实际事故 5 阶段断网复现测试（第 9 次请求在 0%/10%/50%/90%/100% 发生网络变化）。

use super::{
    config::{BodyCompressionMode, TrafficMode, TrafficOptimizerConfig},
    network_guard::{
        classify_hyper_transport_failure, classify_hyper_transport_failure_with_observation,
        test_fault_injection, DetailedNetworkClass, FailureStage, UploadCertainty,
    },
    retry_budget::RequestRetryBudget,
    stats::{AttemptKind, RequestOutcome, RequestTrafficAccumulator},
    TrafficOptimizer,
};
use crate::{
    app_config::AppType,
    database::Database,
    provider::Provider,
    proxy::{server::ProxyServer, types::ProxyConfig, ProxyError},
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

async fn start_isolated_proxy(
    db: Arc<Database>,
    app: AppType,
    providers: Vec<Provider>,
    cfg: TrafficOptimizerConfig,
    auto_failover: bool,
    timeout_secs: u64,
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
    app_cfg.streaming_first_byte_timeout = timeout_secs as u32;
    app_cfg.non_streaming_timeout = timeout_secs as u32;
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

fn synth_gzip_realistic_b64(seed: u64, raw_len: usize) -> String {
    let mut bytes = vec![0u8; raw_len];
    let mut state = seed
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    let cut = (raw_len * 92) / 100;
    for b in &mut bytes[..cut] {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        *b = (state >> 56) as u8;
    }
    for (i, b) in bytes[cut..].iter_mut().enumerate() {
        *b = (i % 16) as u8;
    }
    B64.encode(&bytes)
}

/// 构造约 4 MiB 不可轻易被内核单次写吞没的纯 JSON 测试请求体（无压缩模式）。
fn build_4mib_responses_payload(stream: bool) -> (Value, u64) {
    let text = "A".repeat(4 * 1024 * 1024);
    let payload = json!({
        "model": "gpt-5.3-codex",
        "stream": stream,
        "input": [{
            "role": "user",
            "content": [{"type": "input_text", "text": text}]
        }]
    });
    let len = serde_json::to_vec(&payload).unwrap().len() as u64;
    (payload, len)
}

/// 辅助函数：从原始 TCP Socket 读取完整 HTTP 请求头，返回 `(header_bytes_end, content_length, already_read_body_bytes)`。
async fn read_http_headers_raw(sock: &mut tokio::net::TcpStream) -> Option<(usize, Vec<u8>)> {
    let mut buf = Vec::with_capacity(8192);
    let mut tmp = [0u8; 4096];
    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
        match sock.read(&mut tmp).await {
            Ok(0) | Err(_) => return None,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
        if buf.len() > 256 * 1024 {
            return None;
        }
    }
    let pos = buf.windows(4).position(|w| w == b"\r\n\r\n")?;
    let hdr = String::from_utf8_lossy(&buf[..pos]);
    let cl: usize = hdr
        .lines()
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse().ok())
                .flatten()
        })
        .unwrap_or(0);
    let body_tail = buf[pos + 4..].to_vec();
    Some((cl, body_tail))
}

/// 辅助函数：启动原始 TCP Mock 服务端，精确读取指定百分比正文后按策略处理（关闭 / 延迟 / 提前回错误 / 停止消费）。
enum RawServerBehavior {
    CloseAfterHeadersOnly,
    DropAfterBodyPct(u64),
    StallAfterFullBody(Duration),
    EarlyHttpStatusAfterBytes {
        read_limit: usize,
        status_line: &'static str,
        extra_headers: &'static str,
        body: &'static str,
    },
    StopConsumingAfterBytes {
        read_limit: usize,
        hold_for: Duration,
    },
    ThrottledSlowRead {
        chunk_delay: Duration,
    },
}

async fn spawn_raw_tcp_mock(
    behavior: RawServerBehavior,
) -> (std::net::SocketAddr, Arc<AtomicU64>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_recv_body = Arc::new(AtomicU64::new(0));
    let recv_c = server_recv_body.clone();

    let handle = tokio::spawn(async move {
        let Ok((mut sock, _)) = listener.accept().await else {
            return;
        };
        let Some((cl, initial_body)) = read_http_headers_raw(&mut sock).await else {
            return;
        };
        let mut received = initial_body.len();
        recv_c.store(received as u64, Ordering::Relaxed);

        match behavior {
            RawServerBehavior::CloseAfterHeadersOnly => {
                // 仅读完请求头，不继续读正文，立刻丢弃连接触发 RST
                drop(sock);
            }
            RawServerBehavior::DropAfterBodyPct(pct) => {
                let target = if pct >= 100 {
                    cl
                } else {
                    ((cl as u64 * pct) / 100) as usize
                };
                let mut buf = [0u8; 16384];
                while received < target {
                    let want = (target - received).min(buf.len());
                    match sock.read(&mut buf[..want]).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            received += n;
                            recv_c.store(received as u64, Ordering::Relaxed);
                        }
                    }
                }
                drop(sock);
            }
            RawServerBehavior::StallAfterFullBody(wait_dur) => {
                let mut buf = [0u8; 32768];
                while received < cl {
                    match sock.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            received += n;
                            recv_c.store(received as u64, Ordering::Relaxed);
                        }
                    }
                }
                tokio::time::sleep(wait_dur).await;
                drop(sock);
            }
            RawServerBehavior::EarlyHttpStatusAfterBytes {
                read_limit,
                status_line,
                extra_headers,
                body,
            } => {
                let mut buf = [0u8; 8192];
                while received < read_limit && received < cl {
                    let want = (read_limit - received).min(buf.len());
                    match sock.read(&mut buf[..want]).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            received += n;
                            recv_c.store(received as u64, Ordering::Relaxed);
                        }
                    }
                }
                let resp = format!(
                    "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\n{extra_headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                let _ = sock.flush().await;
                let _ = sock.shutdown().await;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            RawServerBehavior::StopConsumingAfterBytes {
                read_limit,
                hold_for,
            } => {
                let mut buf = [0u8; 8192];
                while received < read_limit && received < cl {
                    let want = (read_limit - received).min(buf.len());
                    match sock.read(&mut buf[..want]).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            received += n;
                            recv_c.store(received as u64, Ordering::Relaxed);
                        }
                    }
                }
                // 停止消费，让客户端发送缓冲区打满并触发发送阻塞直至超时
                tokio::time::sleep(hold_for).await;
                drop(sock);
            }
            RawServerBehavior::ThrottledSlowRead { chunk_delay } => {
                let mut buf = [0u8; 16384];
                while received < cl {
                    match sock.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            received += n;
                            recv_c.store(received as u64, Ordering::Relaxed);
                            tokio::time::sleep(chunk_delay).await;
                        }
                    }
                }
                drop(sock);
            }
        }
    });
    (addr, server_recv_body, handle)
}

/// 一、网络状态变化与断连专项回归矩阵（12 种错误 × 6 个交付比例 = 72 组合 + 矛盾信号 + 未知观测校验）。
#[test]
fn v301_network_state_change_72_case_regression_matrix() {
    let prepared: u64 = 4_000_000;
    let pcts: [u64; 6] = [0, 10, 40, 50, 90, 100];

    let network_change_errors = [
        "network is unreachable",
        "network is down",
        "network changed",
        "no route to host",
        "host is unreachable",
        "ENETDOWN",
        "ENETUNREACH",
        "EHOSTUNREACH",
        "EADDRNOTAVAIL",
    ];
    let stream_drop_errors = [
        "connection reset by peer",
        "broken pipe",
        "connection closed before message completed",
    ];

    let db = Database::memory().unwrap();
    traffic::ensure_schema(&db).unwrap();
    let mut expected_total_failed_upload: u64 = 0;
    let mut total_cases = 0usize;

    for err_msg in network_change_errors
        .iter()
        .chain(stream_drop_errors.iter())
    {
        let is_net_change = network_change_errors.contains(err_msg);
        for &pct in &pcts {
            total_cases += 1;
            let delivered = (prepared * pct) / 100;
            let err = ProxyError::ForwardFailed(format!("上游请求发送失败: {err_msg}"));
            let (class, tel) =
                classify_hyper_transport_failure(&err, prepared, delivered, false, 350);

            // 1. 绝不超过准备发送量
            assert!(tel.delivered_body_bytes <= prepared);
            // 2. 精确核对非零交付绝不清零、零交付绝不记整包
            assert_eq!(
                tel.delivered_body_bytes, delivered,
                "case err=`{err_msg}` pct={pct}% failed: expected {delivered}, got {}",
                tel.delivered_body_bytes
            );

            if is_net_change {
                // 原始错误原因必须保留为 NetworkStateChanged！
                assert_eq!(
                    class,
                    DetailedNetworkClass::NetworkStateChanged,
                    "must preserve NetworkStateChanged cause for `{err_msg}` at {pct}%"
                );
                assert_eq!(tel.detailed_error_class, "network_state_changed");
                assert!(tel.is_local_network_error);
                match pct {
                    0 => {
                        assert_eq!(tel.failure_stage, FailureStage::NetworkChanged);
                        assert_eq!(tel.upload_certainty, UploadCertainty::Confirmed);
                    }
                    10 | 40 | 50 | 90 => {
                        assert_eq!(tel.failure_stage, FailureStage::BodyUpload);
                        assert_eq!(tel.upload_certainty, UploadCertainty::TransportDelivered);
                    }
                    100 => {
                        assert_eq!(tel.failure_stage, FailureStage::ResponseWait);
                        assert_eq!(tel.upload_certainty, UploadCertainty::TransportDelivered);
                    }
                    _ => unreachable!(),
                }
            } else {
                match pct {
                    0 => {
                        assert_eq!(tel.failure_stage, FailureStage::PreSend);
                        assert_eq!(tel.upload_certainty, UploadCertainty::Confirmed);
                    }
                    10 | 40 | 50 | 90 => {
                        assert_eq!(class, DetailedNetworkClass::UploadInterrupted);
                        assert_eq!(tel.failure_stage, FailureStage::BodyUpload);
                        assert_eq!(tel.upload_certainty, UploadCertainty::TransportDelivered);
                    }
                    100 => {
                        assert_eq!(tel.upload_certainty, UploadCertainty::TransportDelivered);
                        if *err_msg == "broken pipe" {
                            assert_eq!(tel.failure_stage, FailureStage::BodyUpload);
                        } else {
                            assert_eq!(tel.failure_stage, FailureStage::ResponseWait);
                        }
                    }
                    _ => unreachable!(),
                }
            }

            // 诊断摘要同时保留错误原因与真实发送阶段
            let summary =
                class.format_diagnostic_summary_with_stage(tel.failure_stage, tel.delivered_body_bytes, None);
            assert!(summary.contains(class.title_zh()));
            assert!(summary.contains(tel.failure_stage.label_zh()));

            // 落库并核验失败请求绝不产生虚假正节省、重试预算绝不放宽
            let mut acc = RequestTrafficAccumulator::new("codex", "matrix-session-secret");
            acc.provider_id = "p-matrix".into();
            acc.provider_name = "MatrixLine".into();
            acc.model = "gpt-5.3-codex".into();
            acc.lock_raw_baseline_once(prepared);
            acc.record_wire_send_outcome(
                "p-matrix",
                AttemptKind::Primary,
                "gzip",
                &tel,
                0,
                &tel.detailed_error_class,
                &summary,
            );
            let rec = acc.into_record(502, RequestOutcome::Failed, 0, None);
            assert_eq!(rec.total_upload_bytes, delivered);
            assert_eq!(rec.failed_upload_bytes, delivered);
            assert!(rec.net_saved_bytes <= 0, "failed request must never produce positive savings");
            traffic::insert_record(&db, &rec).unwrap();
            expected_total_failed_upload += delivered;

            // 校验重试预算依然按准备发送量保守预扣（不因统计修复 0B 或部分字节而放宽重试限制！）
            let mut budget = RequestRetryBudget::new(3, 5 * 1024 * 1024, None, false);
            budget.charge_initial_or_auxiliary(prepared, true);
            assert!(
                budget.check_next_provider_budget(prepared).is_err(),
                "retry budget must remain conservative even when 0B was actually uploaded"
            );
        }
    }
    assert_eq!(total_cases, 72);

    // 矛盾信号测试：is_connect=true 但流式计数非零 -> 绝不清零，降级为 Estimated
    let err_contradict = ProxyError::ForwardFailed("network is unreachable".into());
    let (cls_c, tel_c) =
        classify_hyper_transport_failure(&err_contradict, prepared, 1_600_000, true, 120);
    assert_eq!(cls_c, DetailedNetworkClass::NetworkStateChanged);
    assert_eq!(tel_c.delivered_body_bytes, 1_600_000);
    assert_eq!(tel_c.upload_certainty, UploadCertainty::Estimated);
    assert_eq!(tel_c.failure_stage, FailureStage::BodyUpload);

    // 未知观测测试：count_observed=false 且非建连前错误 -> 标记 Unknown，绝不伪造 Confirmed
    let err_unknown = ProxyError::ForwardFailed("connection closed before message completed".into());
    let (_, tel_u) = classify_hyper_transport_failure_with_observation(
        &err_unknown,
        prepared,
        0,
        false,
        false,
        120,
    );
    assert_eq!(tel_u.delivered_body_bytes, 0);
    assert_eq!(tel_u.upload_certainty, UploadCertainty::Unknown);

    // 核验汇总、排行、告警与脱敏导出 100% 一致
    let stats = traffic::query_stats_range(&db, "24h", "codex").unwrap();
    let sum = &stats["summary"];
    assert_eq!(sum["requests"].as_u64(), Some(72));
    assert_eq!(sum["failedRequests"].as_u64(), Some(72));
    assert_eq!(sum["wireUploadBytes"].as_u64(), Some(expected_total_failed_upload));
    assert_eq!(sum["failedUploadBytes"].as_u64(), Some(expected_total_failed_upload));
    assert_eq!(sum["confirmedUploadBytes"].as_u64(), Some(0));
    assert_eq!(sum["estimatedUploadBytes"].as_u64(), Some(expected_total_failed_upload));
    assert_eq!(sum["netSavedBytes"].as_i64(), Some(0));
    assert_eq!(
        stats["rankings"]["provider"][0]["wireUploadBytes"].as_u64(),
        Some(expected_total_failed_upload)
    );
    assert_eq!(
        stats["rankings"]["session"][0]["wireUploadBytes"].as_u64(),
        Some(expected_total_failed_upload)
    );
    let exported = traffic::export_sanitized_diagnostics(&db, "24h", "codex").unwrap();
    assert_eq!(
        exported["summary"]["wireUploadBytes"].as_u64(),
        Some(expected_total_failed_upload)
    );
    let exported_str = serde_json::to_string(&exported).unwrap();
    assert!(!exported_str.contains("matrix-session-secret"));
    println!(
        "=== 72-Case Network Matrix PASSED: 12 errors × 6 delivery pcts, total failed upload = {} B (100% reconciled) ===",
        expected_total_failed_upload
    );
}

/// 二、真实本地 TCP/TLS Socket 20 场景分阶段断流与边界集成测试（覆盖表 01–20）。
#[tokio::test]
async fn v301_real_socket_20_scenarios_staged_drop_suite() {
    #[derive(Debug)]
    struct AuditRow {
        id: &'static str,
        name: &'static str,
        raw_bytes: u64,
        prepared_bytes: u64,
        server_recv_bytes: u64,
        db_booked_bytes: u64,
        error_class: String,
        stage: String,
        certainty: String,
        retries: u64,
        net_saved: i64,
    }
    let mut rows: Vec<AuditRow> = Vec::new();
    let (payload_4m_stream, raw_4m_stream) = build_4mib_responses_payload(true);
    let (payload_4m_nonstream, raw_4m_nonstream) = build_4mib_responses_payload(false);
    let small_payload = json!({
        "model": "gpt-5.3-codex",
        "stream": true,
        "input": [{"role":"user","content":[{"type":"input_text","text":"hello socket test"}]}]
    });
    let small_raw = serde_json::to_vec(&small_payload).unwrap().len() as u64;

    let mut cfg = TrafficOptimizerConfig::default();
    cfg.mode = TrafficMode::Custom;
    cfg.incremental_context = false;
    cfg.image_optimization = false;
    cfg.body_compression = BodyCompressionMode::Off;
    cfg.large_request_retry_guard = false;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 辅助闭包：用独立临时 DB 和 ProxyServer 跑单个 Codex 场景，避免任何跨场景污染；
    // 当需要启用 1s 首包/响应超时（场景 03/11/18）时开启 auto_failover（单线路 max_retries=0，不切线仅启用超时）。
    let run_codex_case = |url: String,
                          payload: Value,
                          timeout_secs: u64,
                          enable_timeout: bool,
                          server_recv_counter: Option<Arc<AtomicU64>>| {
        let cfg_c = cfg.clone();
        let client_c = client.clone();
        async move {
            let db = Arc::new(Database::memory().unwrap());
            let (proxy, proxy_url, _opt) = start_isolated_proxy(
                db.clone(),
                AppType::Codex,
                vec![make_codex_provider("p1", "SockLine", &url, "sk-sock-test")],
                cfg_c,
                enable_timeout,
                timeout_secs,
            )
            .await;
            if enable_timeout {
                let mut app_cfg = db.get_proxy_config_for_app(&AppType::Codex).await.unwrap();
                app_cfg.max_retries = 0;
                db.update_proxy_config_for_app(app_cfg).await.unwrap();
            }
            let resp = client_c
                .post(format!("{proxy_url}/v1/responses"))
                .header("x-session-id", "sock-20-session")
                .json(&payload)
                .send()
                .await
                .unwrap();
            let status = resp.status().as_u16();
            let mut s = resp.bytes_stream();
            while s.next().await.is_some() {}
            tokio::time::sleep(Duration::from_millis(220)).await;
            let stats = traffic::query_stats_range(&db, "24h", "codex").unwrap();
            let latest = stats["recent"][0].clone();
            proxy.stop().await.unwrap();
            let srv_rx = server_recv_counter
                .map(|c| c.load(Ordering::Relaxed))
                .unwrap_or(0);
            (status, latest, srv_rx)
        }
    };

    // === 场景 01: DNS 解析失败（离线注入真实 reqwest::dns::Resolve + ProxyServer 验证 0 B） ===
    {
        struct FailDns;
        impl reqwest::dns::Resolve for FailDns {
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
            .dns_resolver(Arc::new(FailDns))
            .build()
            .unwrap();
        let err = dns_client
            .post("https://zrouter-nonexistent-audit.invalid/v1/responses")
            .body("x".repeat(64 * 1024))
            .send()
            .await
            .expect_err("must fail dns");
        let (cls, tel) = super::network_guard::classify_reqwest_transport_failure(&err, 65536, 0, 15);
        assert_eq!(cls, DetailedNetworkClass::DnsFailed);
        assert_eq!(tel.failure_stage, FailureStage::Dns);
        assert_eq!(tel.delivered_body_bytes, 0);
        assert_eq!(tel.upload_certainty, UploadCertainty::Confirmed);
        rows.push(AuditRow {
            id: "01",
            name: "DNS 解析失败",
            raw_bytes: 65536,
            prepared_bytes: 65536,
            server_recv_bytes: 0,
            db_booked_bytes: tel.delivered_body_bytes,
            error_class: tel.detailed_error_class,
            stage: tel.failure_stage.as_str().to_owned(),
            certainty: tel.upload_certainty.as_str().to_owned(),
            retries: 0,
            net_saved: 0,
        });
    }

    // === 场景 02: TCP 拒绝连接 ===
    {
        let dead = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let dead_addr = dead.local_addr().unwrap();
        drop(dead);
        let (st, rec, rx) = run_codex_case(
            format!("http://{dead_addr}/v1"),
            payload_4m_stream.clone(),
            3,
            false,
            None,
        )
        .await;
        assert_eq!(st, 502);
        assert_eq!(rec["totalUploadBytes"].as_u64(), Some(0));
        assert_eq!(rec["failureStage"].as_str(), Some("tcp_connect"));
        assert_eq!(rec["uploadCertainty"].as_str(), Some("confirmed"));
        rows.push(AuditRow {
            id: "02",
            name: "TCP 拒绝连接",
            raw_bytes: raw_4m_stream,
            prepared_bytes: rec["preparedUploadBytes"].as_u64().unwrap_or(0),
            server_recv_bytes: rx,
            db_booked_bytes: rec["totalUploadBytes"].as_u64().unwrap_or(0),
            error_class: rec["errorClass"].as_str().unwrap_or("").to_owned(),
            stage: rec["failureStage"].as_str().unwrap_or("").to_owned(),
            certainty: rec["uploadCertainty"].as_str().unwrap_or("").to_owned(),
            retries: rec["retryCount"].as_u64().unwrap_or(0),
            net_saved: rec["netSavedBytes"].as_i64().unwrap_or(0),
        });
    }

    // === 场景 03: 建连/TLS 握手超时（本地监听接受 TCP 后卡住 TLS 握手直至首包超时 1s -> 0 B Confirmed） ===
    {
        let stall_listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let stall_addr = stall_listener.local_addr().unwrap();
        let h = tokio::spawn(async move {
            if let Ok((sock, _)) = stall_listener.accept().await {
                tokio::time::sleep(Duration::from_secs(4)).await;
                drop(sock);
            }
        });
        let (st, rec, rx) = run_codex_case(
            format!("https://{stall_addr}/v1"),
            payload_4m_stream.clone(),
            1,
            true,
            None,
        )
        .await;
        h.abort();
        assert_eq!(st, 504);
        assert_eq!(rec["totalUploadBytes"].as_u64(), Some(0));
        assert_eq!(rec["failureStage"].as_str(), Some("connect_timeout"));
        assert_eq!(rec["uploadCertainty"].as_str(), Some("confirmed"));
        rows.push(AuditRow {
            id: "03",
            name: "建连/握手超时",
            raw_bytes: raw_4m_stream,
            prepared_bytes: rec["preparedUploadBytes"].as_u64().unwrap_or(0),
            server_recv_bytes: rx,
            db_booked_bytes: rec["totalUploadBytes"].as_u64().unwrap_or(0),
            error_class: rec["errorClass"].as_str().unwrap_or("").to_owned(),
            stage: rec["failureStage"].as_str().unwrap_or("").to_owned(),
            certainty: rec["uploadCertainty"].as_str().unwrap_or("").to_owned(),
            retries: rec["retryCount"].as_u64().unwrap_or(0),
            net_saved: rec["netSavedBytes"].as_i64().unwrap_or(0),
        });
    }

    // === 场景 04: TLS 握手途中断开 ===
    {
        let l = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let a = l.local_addr().unwrap();
        let h = tokio::spawn(async move {
            if let Ok((mut s, _)) = l.accept().await {
                let mut b = [0u8; 512];
                let _ = s.read(&mut b).await;
                let _ = s.write_all(b"NOT_TLS_PLAIN_TEXT\r\n").await;
                drop(s);
            }
        });
        let (st, rec, rx) = run_codex_case(
            format!("https://{a}/v1"),
            payload_4m_stream.clone(),
            3,
            false,
            None,
        )
        .await;
        h.abort();
        assert_eq!(st, 502);
        assert_eq!(rec["totalUploadBytes"].as_u64(), Some(0));
        assert!(matches!(
            rec["failureStage"].as_str(),
            Some("tls_handshake" | "tls_cert")
        ));
        assert_eq!(rec["uploadCertainty"].as_str(), Some("confirmed"));
        rows.push(AuditRow {
            id: "04",
            name: "TLS 握手途中断开",
            raw_bytes: raw_4m_stream,
            prepared_bytes: rec["preparedUploadBytes"].as_u64().unwrap_or(0),
            server_recv_bytes: rx,
            db_booked_bytes: rec["totalUploadBytes"].as_u64().unwrap_or(0),
            error_class: rec["errorClass"].as_str().unwrap_or("").to_owned(),
            stage: rec["failureStage"].as_str().unwrap_or("").to_owned(),
            certainty: rec["uploadCertainty"].as_str().unwrap_or("").to_owned(),
            retries: rec["retryCount"].as_u64().unwrap_or(0),
            net_saved: rec["netSavedBytes"].as_i64().unwrap_or(0),
        });
    }

    // === 场景 05: TLS 证书验证失败 ===
    {
        let l = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let a = l.local_addr().unwrap();
        let h = tokio::spawn(async move {
            if let Ok((mut s, _)) = l.accept().await {
                let mut b = [0u8; 512];
                let _ = s.read(&mut b).await;
                let _ = s.write_all(&[0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x30]).await;
                drop(s);
            }
        });
        let (st, rec, rx) = run_codex_case(
            format!("https://{a}/v1"),
            payload_4m_stream.clone(),
            3,
            false,
            None,
        )
        .await;
        h.abort();
        assert_eq!(st, 502);
        assert_eq!(rec["totalUploadBytes"].as_u64(), Some(0));
        assert_eq!(rec["failureStage"].as_str(), Some("tls_cert"));
        assert_eq!(rec["uploadCertainty"].as_str(), Some("confirmed"));
        rows.push(AuditRow {
            id: "05",
            name: "TLS 证书验证失败",
            raw_bytes: raw_4m_stream,
            prepared_bytes: rec["preparedUploadBytes"].as_u64().unwrap_or(0),
            server_recv_bytes: rx,
            db_booked_bytes: rec["totalUploadBytes"].as_u64().unwrap_or(0),
            error_class: rec["errorClass"].as_str().unwrap_or("").to_owned(),
            stage: rec["failureStage"].as_str().unwrap_or("").to_owned(),
            certainty: rec["uploadCertainty"].as_str().unwrap_or("").to_owned(),
            retries: rec["retryCount"].as_u64().unwrap_or(0),
            net_saved: rec["netSavedBytes"].as_i64().unwrap_or(0),
        });
    }

    // === 场景 06: 请求头发送完成、正文尚未开始时断开 ===
    {
        let (a, srv_rx, h) = spawn_raw_tcp_mock(RawServerBehavior::CloseAfterHeadersOnly).await;
        let (st, rec, rx) = run_codex_case(
            format!("http://{a}/v1"),
            payload_4m_nonstream.clone(),
            5,
            false,
            Some(srv_rx),
        )
        .await;
        h.abort();
        assert_eq!(st, 502);
        let booked = rec["totalUploadBytes"].as_u64().unwrap();
        let prep = rec["preparedUploadBytes"].as_u64().unwrap();
        // 绝不无依据计入完整 4 MiB（OS 发送缓冲最多允许少量早期交付）
        assert!(booked < prep, "header-only close must not book full 4MiB: booked={booked} prep={prep}");
        assert_eq!(rec["netSavedBytes"].as_i64(), Some(0));
        rows.push(AuditRow {
            id: "06",
            name: "请求头完、正文前断开",
            raw_bytes: raw_4m_nonstream,
            prepared_bytes: prep,
            server_recv_bytes: rx,
            db_booked_bytes: booked,
            error_class: rec["errorClass"].as_str().unwrap_or("").to_owned(),
            stage: rec["failureStage"].as_str().unwrap_or("").to_owned(),
            certainty: rec["uploadCertainty"].as_str().unwrap_or("").to_owned(),
            retries: rec["retryCount"].as_u64().unwrap_or(0),
            net_saved: rec["netSavedBytes"].as_i64().unwrap_or(0),
        });
    }

    // === 场景 07 / 08 / 09: 真实 TCP Socket 上游读取约 10% / 50% / 90% 正文后断开 ===
    let mut booked_by_pct = Vec::new();
    for (id, label, pct) in [
        ("07", "上游读约 10% 正文后断开", 10u64),
        ("08", "上游读约 50% 正文后断开", 50u64),
        ("09", "上游读约 90% 正文后断开", 90u64),
    ] {
        let (a, srv_rx, h) = spawn_raw_tcp_mock(RawServerBehavior::DropAfterBodyPct(pct)).await;
        let (st, rec, rx) = run_codex_case(
            format!("http://{a}/v1"),
            payload_4m_nonstream.clone(),
            5,
            false,
            Some(srv_rx),
        )
        .await;
        h.abort();
        assert_eq!(st, 502, "case {id} expected 502");
        let prep = rec["preparedUploadBytes"].as_u64().unwrap();
        let booked = rec["totalUploadBytes"].as_u64().unwrap();
        assert!(booked >= rx, "case {id}: booked ({booked}) must be >= server_received ({rx})");
        assert!(booked <= prep, "case {id}: booked ({booked}) must be <= prepared ({prep})");
        assert_eq!(
            rec["uploadCertainty"].as_str(),
            Some("transport_delivered"),
            "case {id}: real socket partial drop must be transport_delivered"
        );
        if pct <= 50 {
            assert!(
                booked < prep,
                "case {id} ({pct}% of 4MiB): booked ({booked}) must be strictly less than full body ({prep})"
            );
            assert_eq!(rec["failureStage"].as_str(), Some("body_upload"));
        }
        assert_eq!(rec["netSavedBytes"].as_i64(), Some(0));
        booked_by_pct.push((pct, rx, booked));
        rows.push(AuditRow {
            id,
            name: label,
            raw_bytes: raw_4m_nonstream,
            prepared_bytes: prep,
            server_recv_bytes: rx,
            db_booked_bytes: booked,
            error_class: rec["errorClass"].as_str().unwrap_or("").to_owned(),
            stage: rec["failureStage"].as_str().unwrap_or("").to_owned(),
            certainty: rec["uploadCertainty"].as_str().unwrap_or("").to_owned(),
            retries: rec["retryCount"].as_u64().unwrap_or(0),
            net_saved: rec["netSavedBytes"].as_i64().unwrap_or(0),
        });
    }
    // 真实流式计数随读取进度单调递增：10% < 50% <= 90%
    assert!(
        booked_by_pct[0].2 < booked_by_pct[1].2,
        "10% booked ({}) must be strictly less than 50% booked ({})",
        booked_by_pct[0].2,
        booked_by_pct[1].2
    );
    assert!(
        booked_by_pct[1].2 <= booked_by_pct[2].2,
        "50% booked ({}) must be <= 90% booked ({})",
        booked_by_pct[1].2,
        booked_by_pct[2].2
    );

    // === 场景 10: 上游完整读取正文后断开 ===
    {
        let (a, srv_rx, h) = spawn_raw_tcp_mock(RawServerBehavior::DropAfterBodyPct(100)).await;
        let (st, rec, rx) = run_codex_case(
            format!("http://{a}/v1"),
            payload_4m_nonstream.clone(),
            5,
            false,
            Some(srv_rx),
        )
        .await;
        h.abort();
        assert_eq!(st, 502);
        let prep = rec["preparedUploadBytes"].as_u64().unwrap();
        assert_eq!(rx, prep);
        assert_eq!(rec["totalUploadBytes"].as_u64(), Some(prep));
        assert_eq!(rec["failureStage"].as_str(), Some("response_wait"));
        assert_eq!(rec["uploadCertainty"].as_str(), Some("transport_delivered"));
        rows.push(AuditRow {
            id: "10",
            name: "完整读取正文后断开",
            raw_bytes: raw_4m_nonstream,
            prepared_bytes: prep,
            server_recv_bytes: rx,
            db_booked_bytes: rec["totalUploadBytes"].as_u64().unwrap_or(0),
            error_class: rec["errorClass"].as_str().unwrap_or("").to_owned(),
            stage: rec["failureStage"].as_str().unwrap_or("").to_owned(),
            certainty: rec["uploadCertainty"].as_str().unwrap_or("").to_owned(),
            retries: rec["retryCount"].as_u64().unwrap_or(0),
            net_saved: rec["netSavedBytes"].as_i64().unwrap_or(0),
        });
    }

    // === 场景 11: 完整上传后等待响应超时 ===
    {
        let (a, srv_rx, h) =
            spawn_raw_tcp_mock(RawServerBehavior::StallAfterFullBody(Duration::from_secs(4))).await;
        let (st, rec, rx) = run_codex_case(
            format!("http://{a}/v1"),
            small_payload.clone(),
            1,
            true,
            Some(srv_rx),
        )
        .await;
        h.abort();
        assert_eq!(st, 504);
        let prep = rec["preparedUploadBytes"].as_u64().unwrap();
        assert_eq!(rx, prep);
        assert_eq!(rec["totalUploadBytes"].as_u64(), Some(prep));
        assert_eq!(rec["failureStage"].as_str(), Some("response_wait"));
        assert_eq!(rec["uploadCertainty"].as_str(), Some("transport_delivered"));
        rows.push(AuditRow {
            id: "11",
            name: "完整上传后等待响应超时",
            raw_bytes: small_raw,
            prepared_bytes: prep,
            server_recv_bytes: rx,
            db_booked_bytes: rec["totalUploadBytes"].as_u64().unwrap_or(0),
            error_class: rec["errorClass"].as_str().unwrap_or("").to_owned(),
            stage: rec["failureStage"].as_str().unwrap_or("").to_owned(),
            certainty: rec["uploadCertainty"].as_str().unwrap_or("").to_owned(),
            retries: rec["retryCount"].as_u64().unwrap_or(0),
            net_saved: rec["netSavedBytes"].as_i64().unwrap_or(0),
        });
    }

    // === 场景 12 / 13 / 14: 上游提前返回 HTTP 413 / 401(403) / 429 ===
    for (id, label, status_line, extra_hdr, body_txt, expected_st) in [
        (
            "12",
            "上游提前返回 HTTP 413",
            "413 Payload Too Large",
            "",
            r#"{"error":{"message":"payload too large"}}"#,
            413u16,
        ),
        (
            "13",
            "上游提前返回 HTTP 401/403",
            "401 Unauthorized",
            "",
            r#"{"error":{"message":"invalid api key"}}"#,
            401u16,
        ),
        (
            "14",
            "上游提前返回 HTTP 429",
            "429 Too Many Requests",
            "Retry-After: 60\r\n",
            r#"{"error":{"message":"rate limit exceeded"}}"#,
            429u16,
        ),
    ] {
        let (a, srv_rx, h) = spawn_raw_tcp_mock(RawServerBehavior::EarlyHttpStatusAfterBytes {
            read_limit: 32 * 1024,
            status_line,
            extra_headers: extra_hdr,
            body: body_txt,
        })
        .await;
        let (st, rec, rx) = run_codex_case(
            format!("http://{a}/v1"),
            payload_4m_nonstream.clone(),
            5,
            false,
            Some(srv_rx),
        )
        .await;
        h.abort();
        // 注意：当服务端提前关连接写 413/401/429 时，HTTP 客户端可能正常读到对应状态码，或在写入剩余正文时先收到 RST（502）
        assert!(
            st == expected_st || st == 502,
            "case {id}: expected {expected_st} or 502 (early RST), got {st}"
        );
        let booked = rec["totalUploadBytes"].as_u64().unwrap();
        let prep = rec["preparedUploadBytes"].as_u64().unwrap();
        assert!(booked <= prep);
        // 关键核查：绝不把上游提前拒收的非 2xx 过度标记为 Confirmed（仅 0B 未发正文时才可 Confirmed）！
        if booked > 0 {
            assert_eq!(
                rec["uploadCertainty"].as_str(),
                Some("transport_delivered"),
                "case {id}: early {expected_st} rejection with non-zero local write must NOT overclaim confirmed"
            );
        }
        assert_eq!(rec["netSavedBytes"].as_i64(), Some(0));
        rows.push(AuditRow {
            id,
            name: label,
            raw_bytes: raw_4m_nonstream,
            prepared_bytes: prep,
            server_recv_bytes: rx,
            db_booked_bytes: booked,
            error_class: rec["errorClass"].as_str().unwrap_or("").to_owned(),
            stage: rec["failureStage"].as_str().unwrap_or("").to_owned(),
            certainty: rec["uploadCertainty"].as_str().unwrap_or("").to_owned(),
            retries: rec["retryCount"].as_u64().unwrap_or(0),
            net_saved: rec["netSavedBytes"].as_i64().unwrap_or(0),
        });
    }

    // === 场景 15 & 16: SSE 首包后断开 / SSE 已输出模型正文后断开 ===
    for (id, label, first_frame, expect_ttft) in [
        (
            "15",
            "SSE 首包后断开",
            "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_s15\"}}\n\n",
            false,
        ),
        (
            "16",
            "SSE 已输出正文后断开",
            "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"Hello world\"}\n\n",
            true,
        ),
    ] {
        let srv_rx = Arc::new(AtomicU64::new(0));
        let rx_c = srv_rx.clone();
        let frame_bytes = Bytes::from_static(first_frame.as_bytes());
        let l = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let a = l.local_addr().unwrap();
        let app = Router::new().fallback(any(move |req: Request| {
            let rx_c = rx_c.clone();
            let frame = frame_bytes.clone();
            async move {
                let raw = to_bytes(req.into_body(), 1024 * 1024).await.unwrap_or_default();
                rx_c.store(raw.len() as u64, Ordering::Relaxed);
                let stream = async_stream::stream! {
                    yield Ok::<Bytes, std::io::Error>(frame);
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    yield Err::<Bytes, std::io::Error>(std::io::Error::new(
                        std::io::ErrorKind::ConnectionReset,
                        "sse drop",
                    ));
                };
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Body::from_stream(stream),
                )
                    .into_response()
            }
        }));
        let h = tokio::spawn(async move {
            let _ = axum::serve(l, app).await;
        });
        let (st, rec, rx) = run_codex_case(
            format!("http://{a}/v1"),
            small_payload.clone(),
            5,
            false,
            Some(srv_rx),
        )
        .await;
        h.abort();
        assert_eq!(st, 200);
        assert_eq!(rec["failureStage"].as_str(), Some("sse_stream"));
        assert_eq!(rec["outcome"].as_str(), Some("failed"));
        assert_eq!(rec["totalUploadBytes"].as_u64(), Some(rx));
        assert!(rec["responseBytes"].as_u64().unwrap_or(0) > 0);
        assert_eq!(rec["netSavedBytes"].as_i64(), Some(0));
        assert_eq!(rec["firstTokenMs"].is_u64(), expect_ttft);
        rows.push(AuditRow {
            id,
            name: label,
            raw_bytes: small_raw,
            prepared_bytes: rec["preparedUploadBytes"].as_u64().unwrap_or(0),
            server_recv_bytes: rx,
            db_booked_bytes: rec["totalUploadBytes"].as_u64().unwrap_or(0),
            error_class: rec["errorClass"].as_str().unwrap_or("").to_owned(),
            stage: rec["failureStage"].as_str().unwrap_or("").to_owned(),
            certainty: rec["uploadCertainty"].as_str().unwrap_or("").to_owned(),
            retries: rec["retryCount"].as_u64().unwrap_or(0),
            net_saved: rec["netSavedBytes"].as_i64().unwrap_or(0),
        });
    }

    // === 场景 17: 客户端主动取消上传（验证 SendCancelDropGuard 绝不丢账） ===
    {
        let (a, srv_rx, srv_h) = spawn_raw_tcp_mock(RawServerBehavior::ThrottledSlowRead {
            chunk_delay: Duration::from_millis(8),
        })
        .await;
        let db = Arc::new(Database::memory().unwrap());
        let (proxy, proxy_url, _opt) = start_isolated_proxy(
            db.clone(),
            AppType::Codex,
            vec![make_codex_provider(
                "p-cancel",
                "CancelLine",
                &format!("http://{a}/v1"),
                "sk-cancel",
            )],
            cfg.clone(),
            false,
            10,
        )
        .await;

        let req_client = client.clone();
        let req_payload = payload_4m_nonstream.clone();
        let req_url = format!("{proxy_url}/v1/responses");
        let client_task = tokio::spawn(async move {
            let _ = req_client
                .post(req_url)
                .header("x-session-id", "cancel-upload-sess")
                .json(&req_payload)
                .send()
                .await;
        });

        // 等待上游真实收到至少 128 KiB 后，模拟客户端 Ctrl+C 主动中止连接！
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while srv_rx.load(Ordering::Relaxed) < 128 * 1024
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        client_task.abort();
        let _ = client_task.await;
        tokio::time::sleep(Duration::from_millis(300)).await;

        let stats = traffic::query_stats_range(&db, "24h", "codex").unwrap();
        let rec = stats["recent"]
            .as_array()
            .and_then(|arr| arr.first())
            .expect("client-cancelled upload MUST be recorded by SendCancelDropGuard")
            .clone();
        assert_eq!(rec["outcome"].as_str(), Some("cancelled"));
        assert_eq!(rec["failureStage"].as_str(), Some("client_cancelled"));
        assert_eq!(rec["errorSource"].as_str(), Some("client"));
        let booked = rec["totalUploadBytes"].as_u64().unwrap();
        assert!(booked > 0, "cancelled mid-upload must retain delivered bytes, got 0");
        assert_eq!(rec["uploadCertainty"].as_str(), Some("transport_delivered"));
        assert_eq!(rec["netSavedBytes"].as_i64(), Some(0));
        rows.push(AuditRow {
            id: "17",
            name: "客户端主动取消上传",
            raw_bytes: raw_4m_nonstream,
            prepared_bytes: rec["preparedUploadBytes"].as_u64().unwrap_or(0),
            server_recv_bytes: srv_rx.load(Ordering::Relaxed),
            db_booked_bytes: booked,
            error_class: rec["errorClass"].as_str().unwrap_or("").to_owned(),
            stage: rec["failureStage"].as_str().unwrap_or("").to_owned(),
            certainty: rec["uploadCertainty"].as_str().unwrap_or("").to_owned(),
            retries: rec["retryCount"].as_u64().unwrap_or(0),
            net_saved: rec["netSavedBytes"].as_i64().unwrap_or(0),
        });
        proxy.stop().await.unwrap();
        srv_h.abort();
    }

    // === 场景 18: 上游读取期间停止消费，造成发送阻塞直至超时 ===
    {
        let (a, srv_rx, h) = spawn_raw_tcp_mock(RawServerBehavior::StopConsumingAfterBytes {
            read_limit: 64 * 1024,
            hold_for: Duration::from_secs(4),
        })
        .await;
        let (st, rec, rx) = run_codex_case(
            format!("http://{a}/v1"),
            payload_4m_stream.clone(),
            1,
            true,
            Some(srv_rx),
        )
        .await;
        h.abort();
        assert_eq!(st, 504);
        let prep = rec["preparedUploadBytes"].as_u64().unwrap();
        let booked = rec["totalUploadBytes"].as_u64().unwrap();
        assert!(booked >= rx && booked < prep, "blocked send must record partial delivered bytes ({booked} vs prep {prep}, rx {rx})");
        assert_eq!(rec["failureStage"].as_str(), Some("body_upload"));
        assert_eq!(rec["uploadCertainty"].as_str(), Some("transport_delivered"));
        rows.push(AuditRow {
            id: "18",
            name: "上游停止消费导致发送阻塞",
            raw_bytes: raw_4m_stream,
            prepared_bytes: prep,
            server_recv_bytes: rx,
            db_booked_bytes: booked,
            error_class: rec["errorClass"].as_str().unwrap_or("").to_owned(),
            stage: rec["failureStage"].as_str().unwrap_or("").to_owned(),
            certainty: rec["uploadCertainty"].as_str().unwrap_or("").to_owned(),
            retries: rec["retryCount"].as_u64().unwrap_or(0),
            net_saved: rec["netSavedBytes"].as_i64().unwrap_or(0),
        });
    }

    // === 场景 19: 复用连接失效后重新建连（走 Claude exact-header / hyper_client UpstreamPool 真实路径） ===
    {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let conn_count = Arc::new(AtomicUsize::new(0));
        let conn_c = conn_count.clone();
        let second_req_rx = Arc::new(AtomicU64::new(0));
        let rx_c = second_req_rx.clone();

        let srv_h = tokio::spawn(async move {
            // 连接 #1：完整处理第 1 个请求返回 HTTP 200 Keep-Alive，等客户端放回连接池后由服务端主动关闭空闲连接！
            if let Ok((mut s1, _)) = listener.accept().await {
                conn_c.fetch_add(1, Ordering::Relaxed);
                if let Some((cl, mut body)) = read_http_headers_raw(&mut s1).await {
                    let mut buf = [0u8; 8192];
                    while body.len() < cl {
                        match s1.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => body.extend_from_slice(&buf[..n]),
                        }
                    }
                    let resp_body = r#"{"id":"msg_pool_1","type":"message","role":"assistant","content":[{"type":"text","text":"ok1"}]}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: keep-alive\r\nContent-Length: {}\r\n\r\n{resp_body}",
                        resp_body.len()
                    );
                    let _ = s1.write_all(resp.as_bytes()).await;
                    let _ = s1.flush().await;
                    // 等客户端读完响应并把连接放回空闲池后，主动关闭连接制造失效复用套接字
                    tokio::time::sleep(Duration::from_millis(80)).await;
                    let _ = s1.shutdown().await;
                    drop(s1);
                }
            }
            // 连接 #2：接收自动重连后的第 2 个请求并返回 HTTP 200
            if let Ok((mut s2, _)) = listener.accept().await {
                conn_c.fetch_add(1, Ordering::Relaxed);
                if let Some((cl, mut body)) = read_http_headers_raw(&mut s2).await {
                    let mut buf = [0u8; 8192];
                    while body.len() < cl {
                        match s2.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => body.extend_from_slice(&buf[..n]),
                        }
                    }
                    rx_c.store(body.len() as u64, Ordering::Relaxed);
                    let resp_body = r#"{"id":"msg_pool_2","type":"message","role":"assistant","content":[{"type":"text","text":"ok2"}]}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{resp_body}",
                        resp_body.len()
                    );
                    let _ = s2.write_all(resp.as_bytes()).await;
                    let _ = s2.flush().await;
                }
            }
        });

        let db = Arc::new(Database::memory().unwrap());
        let (proxy, proxy_url, _opt) = start_isolated_proxy(
            db.clone(),
            AppType::Claude,
            vec![make_claude_provider(
                "p-claude-pool",
                "ClaudePool",
                &format!("http://{addr}"),
                "sk-ant-pool",
            )],
            cfg.clone(),
            false,
            5,
        )
        .await;

        let claude_payload = json!({
            "model": "claude-sonnet-4-5",
            "max_tokens": 32,
            "stream": false,
            "messages": [{"role": "user", "content": "reuse pool check"}]
        });
        let claude_raw = serde_json::to_vec(&claude_payload).unwrap().len() as u64;

        let r1 = client
            .post(format!("{proxy_url}/v1/messages"))
            .header("anthropic-version", "2023-06-01")
            .json(&claude_payload)
            .send()
            .await
            .unwrap();
        assert_eq!(r1.status(), 200);
        let _ = r1.text().await.unwrap();

        // 等待服务端关闭空闲连接
        tokio::time::sleep(Duration::from_millis(160)).await;

        let r2 = client
            .post(format!("{proxy_url}/v1/messages"))
            .header("anthropic-version", "2023-06-01")
            .json(&claude_payload)
            .send()
            .await
            .unwrap();
        assert_eq!(r2.status(), 200, "stale pooled connection must reconnect transparently");
        let _ = r2.text().await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;

        assert_eq!(conn_count.load(Ordering::Relaxed), 2, "must have opened a fresh second TCP connection");
        let stats = traffic::query_stats_range(&db, "24h", "claude").unwrap();
        let rec = stats["recent"][0].clone();
        assert_eq!(rec["status"].as_u64(), Some(200));
        assert!(rec["totalUploadBytes"].as_u64().unwrap() >= second_req_rx.load(Ordering::Relaxed));
        rows.push(AuditRow {
            id: "19",
            name: "复用连接失效后重新建连",
            raw_bytes: claude_raw,
            prepared_bytes: rec["preparedUploadBytes"].as_u64().unwrap_or(0),
            server_recv_bytes: second_req_rx.load(Ordering::Relaxed),
            db_booked_bytes: rec["totalUploadBytes"].as_u64().unwrap_or(0),
            error_class: rec["errorClass"].as_str().unwrap_or("").to_owned(),
            stage: rec["failureStage"].as_str().unwrap_or("").to_owned(),
            certainty: rec["uploadCertainty"].as_str().unwrap_or("").to_owned(),
            retries: rec["retryCount"].as_u64().unwrap_or(0),
            net_saved: rec["netSavedBytes"].as_i64().unwrap_or(0),
        });
        proxy.stop().await.unwrap();
        srv_h.abort();
    }

    // === 场景 20: 多线路重试过程中断流（p1 读 30% 后断连 -> 故障转移至 p2 成功 + 校验重试后 TTFB/TTFT 同口径） ===
    {
        let (a1, srv1_rx, h1) = spawn_raw_tcp_mock(RawServerBehavior::DropAfterBodyPct(30)).await;

        let srv2_rx = Arc::new(AtomicU64::new(0));
        let rx2_c = srv2_rx.clone();
        let l2 = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let a2 = l2.local_addr().unwrap();
        let app2 = Router::new().fallback(any(move |req: Request| {
            let rx2_c = rx2_c.clone();
            async move {
                let raw = to_bytes(req.into_body(), 16 * 1024 * 1024).await.unwrap_or_default();
                rx2_c.store(raw.len() as u64, Ordering::Relaxed);
                let stream = async_stream::stream! {
                    yield Ok::<Bytes, std::io::Error>(Bytes::from_static(
                        b"event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_fo_ok\"}}\n\n"
                    ));
                    tokio::time::sleep(Duration::from_millis(120)).await;
                    yield Ok::<Bytes, std::io::Error>(Bytes::from_static(
                        b"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"Failover OK\"}\n\nevent: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_fo_ok\",\"status\":\"completed\",\"output\":[]}}\n\n"
                    ));
                };
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Body::from_stream(stream),
                )
                    .into_response()
            }
        }));
        let h2 = tokio::spawn(async move {
            let _ = axum::serve(l2, app2).await;
        });

        let db = Arc::new(Database::memory().unwrap());
        let mut fo_cfg = cfg.clone();
        fo_cfg.max_retry_budget_mb = 32; // 允许 2 次 4 MiB 尝试以验证多线路中断重传
        let (proxy, proxy_url, _opt) = start_isolated_proxy(
            db.clone(),
            AppType::Codex,
            vec![
                make_codex_provider("p1", "PrimaryDrop", &format!("http://{a1}/v1"), "sk-p1"),
                make_codex_provider("p2", "BackupOk", &format!("http://{a2}/v1"), "sk-p2"),
            ],
            fo_cfg,
            true,
            10,
        )
        .await;

        let r = client
            .post(format!("{proxy_url}/v1/responses"))
            .header("x-session-id", "failover-drop-sess")
            .json(&payload_4m_stream)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
        let _ = r.text().await.unwrap();
        tokio::time::sleep(Duration::from_millis(250)).await;

        let stats = traffic::query_stats_range(&db, "24h", "codex").unwrap();
        let rec = stats["recent"][0].clone();
        let attempts = rec["attempts"].as_array().unwrap();
        assert_eq!(attempts.len(), 2, "must record both p1 mid-drop attempt and p2 success attempt");
        let a1_up = attempts[0]["wireUploadBytes"].as_u64().unwrap();
        let a2_up = attempts[1]["wireUploadBytes"].as_u64().unwrap();
        assert!(a1_up > 0 && a1_up < raw_4m_stream, "p1 partial drop must be >0 and <4MiB, got {a1_up}");
        assert_eq!(a2_up, srv2_rx.load(Ordering::Relaxed));
        assert_eq!(rec["totalUploadBytes"].as_u64(), Some(a1_up + a2_up));
        assert_eq!(rec["retryCount"].as_u64(), Some(1));
        // 净节省必须诚实为负值（因为重传了 p1 已交付的字节）
        assert!(rec["netSavedBytes"].as_i64().unwrap() < 0, "failover after partial upload must show negative net savings");
        // 重试后 TTFB 与 TTFT 同口径：ttfbMs <= firstTokenMs <= latencyMs 且 firstTokenMs >= 100ms
        let ttfb = rec["ttfbMs"].as_u64().unwrap();
        let ttft = rec["firstTokenMs"].as_u64().unwrap();
        let lat = rec["latencyMs"].as_u64().unwrap();
        assert!(ttfb <= ttft && ttft <= lat, "expected ttfb({ttfb}) <= ttft({ttft}) <= latency({lat})");
        assert!(ttft >= 100, "expected real delayed ttft >= 100ms, got {ttft}");

        rows.push(AuditRow {
            id: "20",
            name: "多线路重试过程中断流",
            raw_bytes: raw_4m_stream,
            prepared_bytes: rec["preparedUploadBytes"].as_u64().unwrap_or(0),
            server_recv_bytes: srv1_rx.load(Ordering::Relaxed) + srv2_rx.load(Ordering::Relaxed),
            db_booked_bytes: rec["totalUploadBytes"].as_u64().unwrap_or(0),
            error_class: attempts[0]["errorClass"].as_str().unwrap_or("").to_owned(),
            stage: attempts[0]["failureStage"].as_str().unwrap_or("").to_owned(),
            certainty: rec["uploadCertainty"].as_str().unwrap_or("").to_owned(),
            retries: rec["retryCount"].as_u64().unwrap_or(0),
            net_saved: rec["netSavedBytes"].as_i64().unwrap_or(0),
        });
        proxy.stop().await.unwrap();
        h1.abort();
        h2.abort();
    }

    assert_eq!(rows.len(), 20);
    println!("\n=== 20-Scenario Real Local Socket Staged-Drop Audit Table ===");
    println!("| ID | 场景 | 原始大小 | 准备发送 | 服务端实收 | DB 记账 | 错误分类 | 阶段 | 可信度 | 重试 | 净节省 |");
    println!("|---|---|---:|---:|---:|---:|---|---|---|---:|---:|");
    for r in &rows {
        println!(
            "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
            r.id,
            r.name,
            r.raw_bytes,
            r.prepared_bytes,
            r.server_recv_bytes,
            r.db_booked_bytes,
            if r.error_class.is_empty() { "-" } else { &r.error_class },
            if r.stage.is_empty() { "-" } else { &r.stage },
            r.certainty,
            r.retries,
            r.net_saved
        );
    }
}

/// 三、真实本地 Socket + 真实 `build_counting_body` 读取计数的网络状态变化故障注入端到端测试。
#[tokio::test]
async fn v301_real_socket_network_change_fault_injection_end_to_end() {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv_h = tokio::spawn(async move {
        let app = Router::new().fallback(any(|req: Request| async move {
            let _ = to_bytes(req.into_body(), 16 * 1024 * 1024).await;
            StatusCode::OK
        }));
        let _ = axum::serve(listener, app).await;
    });

    let mut cfg = TrafficOptimizerConfig::default();
    cfg.mode = TrafficMode::Custom;
    cfg.incremental_context = false;
    cfg.image_optimization = false;
    cfg.body_compression = BodyCompressionMode::Off;

    let (payload, raw_len) = build_4mib_responses_payload(false);
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    for (err_text, pct) in [
        ("network is unreachable", 0u64),
        ("network is unreachable", 10u64),
        ("network changed", 50u64),
        ("network is down", 90u64),
        ("network changed", 100u64),
    ] {
        let db = Arc::new(Database::memory().unwrap());
        let target_url = format!("http://{addr}/v1");
        let (proxy, proxy_url, _opt) = start_isolated_proxy(
            db.clone(),
            AppType::Codex,
            vec![make_codex_provider("p-fi", "FaultInj", &target_url, "sk-fi-secret")],
            cfg.clone(),
            false,
            5,
        )
        .await;

        let threshold = (raw_len * pct) / 100;
        let _guard = test_fault_injection::arm_once(
            format!("127.0.0.1:{}/v1/responses", addr.port()),
            threshold,
            err_text,
        );

        let resp = client
            .post(format!("{proxy_url}/v1/responses"))
            .header("x-session-id", "fi-secret-session")
            .json(&payload)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 502);
        tokio::time::sleep(Duration::from_millis(220)).await;

        let stats = traffic::query_stats_range(&db, "24h", "codex").unwrap();
        let rec = &stats["recent"][0];
        assert_eq!(
            rec["totalUploadBytes"].as_u64(),
            Some(threshold),
            "end-to-end fault injection `{err_text}` at {pct}% must record exact streamed bytes {threshold}, got {:?}",
            rec["totalUploadBytes"]
        );
        assert_eq!(rec["errorClass"].as_str(), Some("network_state_changed"));
        assert_eq!(rec["netSavedBytes"].as_i64(), Some(0));
        match pct {
            0 => {
                assert_eq!(rec["failureStage"].as_str(), Some("network_changed"));
                assert_eq!(rec["uploadCertainty"].as_str(), Some("confirmed"));
            }
            10 | 50 | 90 => {
                assert_eq!(rec["failureStage"].as_str(), Some("body_upload"));
                assert_eq!(rec["uploadCertainty"].as_str(), Some("transport_delivered"));
            }
            100 => {
                assert_eq!(rec["failureStage"].as_str(), Some("response_wait"));
                assert_eq!(rec["uploadCertainty"].as_str(), Some("transport_delivered"));
            }
            _ => unreachable!(),
        }
        // 核验脱敏导出完全对账且无泄漏
        let diag = traffic::export_sanitized_diagnostics(&db, "24h", "codex").unwrap();
        assert_eq!(diag["summary"]["wireUploadBytes"].as_u64(), Some(threshold));
        let dumped = serde_json::to_string(&diag).unwrap();
        assert!(!dumped.contains("fi-secret-session"));
        assert!(!dumped.contains("sk-fi-secret"));

        proxy.stop().await.unwrap();
    }
    srv_h.abort();
}

/// 四、2026-12-20 12:20–12:25 实际事故 5 阶段断网复现测试：
/// 8 次 ~5.62 MiB -> ~3.95 MiB gzip 成功 + 第 9 次分别在 0%/10%/50%/90%/100% 发生网络状态变化 + 9 次真实建连失败。
#[tokio::test]
async fn v301_dec20_incident_five_stage_network_change_replay() {
    let ok_recv = Arc::new(AtomicU64::new(0));
    let ok_recv_c = ok_recv.clone();
    let ok_listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let ok_addr = ok_listener.local_addr().unwrap();
    let ok_app = Router::new().fallback(any(move |req: Request| {
        let ok_recv_c = ok_recv_c.clone();
        async move {
            let (parts, body) = req.into_parts();
            let raw = to_bytes(body, 32 * 1024 * 1024).await.unwrap_or_default();
            ok_recv_c.fetch_add(raw.len() as u64, Ordering::Relaxed);
            if parts
                .headers
                .get(header::CONTENT_ENCODING)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v.eq_ignore_ascii_case("gzip"))
            {
                let mut dec = flate2::read::GzDecoder::new(raw.as_ref());
                let mut out = Vec::new();
                let _ = dec.read_to_end(&mut out);
            }
            let sse = "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1220\"}}\n\n\
                       event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"OK\"}\n\n\
                       event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1220\",\"status\":\"completed\",\"output\":[]}}\n\n";
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "text/event-stream")],
                sse,
            )
                .into_response()
        }
    }));
    let ok_srv = tokio::spawn(async move {
        let _ = axum::serve(ok_listener, ok_app).await;
    });

    let dead = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let dead_addr = dead.local_addr().unwrap();
    drop(dead);

    // 构造约 5.62 MiB 原始请求体（经 gzip 压缩后约 3.8–4.0 MiB）
    let big_b64 = synth_gzip_realistic_b64(1220, 4_200_000);
    let payload = json!({
        "model": "gpt-5.3-codex",
        "stream": true,
        "input": [{
            "role": "user",
            "content": [
                {"type": "input_text", "text": "dual screenshot incident"},
                {"type": "input_text", "text": big_b64}
            ]
        }]
    });
    let raw_len = serde_json::to_vec(&payload).unwrap().len() as u64;
    assert!(raw_len > 5_400_000 && raw_len < 6_000_000);

    let mut cfg = TrafficOptimizerConfig::default();
    cfg.mode = TrafficMode::Custom;
    cfg.incremental_context = false;
    cfg.image_optimization = false;
    cfg.body_compression = BodyCompressionMode::Gzip;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    println!("\n=== 2026-12-20 实际事故 5 阶段断网复现结果（8 成功 + 第 9 次断网 + 9 建连失败） ===");
    println!("| 第9次断网阶段 | 8次成功上传 | 第9次实际交付 | 9次建连失败上传 | Zrouter总记账 | 汇总/排行/导出对账 |");
    println!("|---|---:|---:|---:|---:|---|");

    for (stage_label, pct, err_msg) in [
        ("正文发送前 (0%)", 0u64, "network is unreachable"),
        ("上传 10% 后", 10u64, "network is unreachable"),
        ("上传 50% 后", 50u64, "network changed"),
        ("上传 90% 后", 90u64, "network is down"),
        ("完整交付后 (100%)", 100u64, "network changed"),
    ] {
        ok_recv.store(0, Ordering::Relaxed);
        let db = Arc::new(Database::memory().unwrap());
        let (proxy, proxy_url, _opt) = start_isolated_proxy(
            db.clone(),
            AppType::Codex,
            vec![make_codex_provider(
                "gpt1",
                "GPT1",
                &format!("http://{ok_addr}/v1"),
                "sk-1220-replay",
            )],
            cfg.clone(),
            false,
            8,
        )
        .await;

        // 8 次成功请求
        for _ in 0..8 {
            let r = client
                .post(format!("{proxy_url}/v1/responses"))
                .header("x-session-id", "dec20-5stage-session")
                .json(&payload)
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), 200);
            let _ = r.text().await.unwrap();
        }
        let eight_ok_wire = ok_recv.load(Ordering::Relaxed);
        let single_gzip = eight_ok_wire / 8;
        let expected_9th = (single_gzip * pct) / 100;

        // 第 9 次请求在真实流式发送至 pct% 时注入网络状态变化错误
        let _fault_guard = test_fault_injection::arm_once(
            format!("127.0.0.1:{}/v1/responses", ok_addr.port()),
            expected_9th,
            err_msg,
        );
        let r9 = client
            .post(format!("{proxy_url}/v1/responses"))
            .header("x-session-id", "dec20-5stage-session")
            .json(&payload)
            .send()
            .await
            .unwrap();
        assert_eq!(r9.status(), 502);

        // 随后 9 次真实建连失败（端口拒绝）
        db.save_provider(
            &AppType::Codex,
            &make_codex_provider("gpt1", "GPT1", &format!("http://{dead_addr}/v1"), "sk-1220-replay"),
        )
        .unwrap();
        for _ in 0..9 {
            let rf = client
                .post(format!("{proxy_url}/v1/responses"))
                .header("x-session-id", "dec20-5stage-session")
                .json(&payload)
                .send()
                .await
                .unwrap();
            assert_eq!(rf.status(), 502);
        }

        tokio::time::sleep(Duration::from_millis(300)).await;
        let stats = traffic::query_stats_range(&db, "24h", "codex").unwrap();
        let sum = &stats["summary"];
        assert_eq!(sum["requests"].as_u64(), Some(18));
        assert_eq!(sum["succeededRequests"].as_u64(), Some(8));
        assert_eq!(sum["failedRequests"].as_u64(), Some(10));

        // 严格验收：9 次建连失败严格贡献 0 B；第 9 次已交付字节严格保留为 expected_9th！
        let expected_total = eight_ok_wire + expected_9th;
        assert_eq!(sum["confirmedUploadBytes"].as_u64(), Some(eight_ok_wire));
        assert_eq!(sum["failedUploadBytes"].as_u64(), Some(expected_9th));
        assert_eq!(sum["wireUploadBytes"].as_u64(), Some(expected_total));
        assert_eq!(
            stats["rankings"]["provider"][0]["wireUploadBytes"].as_u64(),
            Some(expected_total)
        );
        assert_eq!(
            stats["rankings"]["session"][0]["wireUploadBytes"].as_u64(),
            Some(expected_total)
        );
        let diag = traffic::export_sanitized_diagnostics(&db, "24h", "codex").unwrap();
        assert_eq!(diag["summary"]["wireUploadBytes"].as_u64(), Some(expected_total));

        // 验证 9 次建连失败每行均为 0 B
        let recent = stats["recent"].as_array().unwrap();
        let nine_connect_sum: u64 = recent
            .iter()
            .filter(|r| r["failureStage"].as_str() == Some("tcp_connect"))
            .map(|r| r["totalUploadBytes"].as_u64().unwrap())
            .sum();
        assert_eq!(nine_connect_sum, 0);

        println!(
            "| {} | {:.2} MiB ({}) | {:.2} MiB ({}) | 0 B | {:.2} MiB ({}) | 100% 一致 |",
            stage_label,
            eight_ok_wire as f64 / 1048576.0,
            eight_ok_wire,
            expected_9th as f64 / 1048576.0,
            expected_9th,
            expected_total as f64 / 1048576.0,
            expected_total
        );

        proxy.stop().await.unwrap();
    }
    ok_srv.abort();
}

#[tokio::test]
async fn independent_claude_cancel() {
    let mut cfg = TrafficOptimizerConfig::default();
    cfg.mode = TrafficMode::Custom;
    cfg.incremental_context = false;
    cfg.image_optimization = false;
    cfg.body_compression = BodyCompressionMode::Off;
    cfg.large_request_retry_guard = false;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // === 场景 17: 客户端主动取消上传（验证 SendCancelDropGuard 绝不丢账） ===
    {
        let (a, srv_rx, srv_h) = spawn_raw_tcp_mock(RawServerBehavior::ThrottledSlowRead {
            chunk_delay: Duration::from_millis(8),
        })
        .await;
        let db = Arc::new(Database::memory().unwrap());
        let (proxy, proxy_url, _opt) = start_isolated_proxy(
            db.clone(),
            AppType::Claude,
            vec![make_claude_provider(
                "p-cancel",
                "CancelLine",
                &format!("http://{a}"),
                "sk-cancel",
            )],
            cfg.clone(),
            false,
            10,
        )
        .await;

        let req_client = client.clone();
        let req_payload = json!({"model":"claude-sonnet-4-5","max_tokens":32,"stream":false,"messages":[{"role":"user","content":"X".repeat(8*1024*1024)}]});
        let req_url = format!("{proxy_url}/v1/messages");
        let client_task = tokio::spawn(async move {
            let _ = req_client
                .post(req_url)
                .header("anthropic-version","2023-06-01").header("x-session-id", "cancel-upload-sess")
                .json(&req_payload)
                .send()
                .await;
        });

        // 等待上游真实收到至少 128 KiB 后，模拟客户端 Ctrl+C 主动中止连接！
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while srv_rx.load(Ordering::Relaxed) < 128 * 1024
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        client_task.abort();
        let _ = client_task.await;
        tokio::time::sleep(Duration::from_millis(300)).await;

        let stats = traffic::query_stats_range(&db, "24h", "claude").unwrap();
        let rec = stats["recent"]
            .as_array()
            .and_then(|arr| arr.first())
            .expect("client-cancelled upload MUST be recorded by SendCancelDropGuard")
            .clone();
        eprintln!("CLAUDE cancel: rx={} booked={} stage={} certainty={} prepared={}",srv_rx.load(Ordering::Relaxed),rec["totalUploadBytes"],rec["failureStage"],rec["uploadCertainty"],rec["preparedUploadBytes"]);
        assert!(srv_rx.load(Ordering::Relaxed)>=128*1024);
        assert_eq!(rec["outcome"].as_str(), Some("cancelled"));
        assert_eq!(rec["failureStage"].as_str(), Some("client_cancelled"));
        assert_eq!(rec["errorSource"].as_str(), Some("client"));
        let booked = rec["totalUploadBytes"].as_u64().unwrap();
        assert!(booked > 0, "cancelled mid-upload must retain delivered bytes, got 0");
        assert_eq!(rec["uploadCertainty"].as_str(), Some("transport_delivered"));
        assert_eq!(rec["netSavedBytes"].as_i64(), Some(0));
        proxy.stop().await.unwrap(); srv_h.abort();
    }
}

#[tokio::test]
async fn independent_claude_timeout() {
    let mut cfg = TrafficOptimizerConfig::default();
    cfg.mode = TrafficMode::Custom;
    cfg.incremental_context = false;
    cfg.image_optimization = false;
    cfg.body_compression = BodyCompressionMode::Off;
    cfg.large_request_retry_guard = false;

    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // === 场景 17: 客户端主动取消上传（验证 SendCancelDropGuard 绝不丢账） ===
    {
        let (a, srv_rx, srv_h) = spawn_raw_tcp_mock(RawServerBehavior::ThrottledSlowRead {
            chunk_delay: Duration::from_millis(8),
        })
        .await;
        let db = Arc::new(Database::memory().unwrap());
        let (proxy, proxy_url, _opt) = start_isolated_proxy(
            db.clone(),
            AppType::Claude,
            vec![make_claude_provider(
                "p-cancel",
                "CancelLine",
                &format!("http://{a}"),
                "sk-cancel",
            )],
            cfg.clone(),
            true,
            1,
        )
        .await;

        let mut ac = db.get_proxy_config_for_app(&AppType::Claude).await.unwrap();
        ac.max_retries = 0;
        db.update_proxy_config_for_app(ac).await.unwrap();
        let req_payload = json!({"model":"claude-sonnet-4-5","max_tokens":32,"stream":true,"messages":[{"role":"user","content":"X".repeat(8*1024*1024)}]});
        let resp = client.post(format!("{proxy_url}/v1/messages")).header("anthropic-version","2023-06-01").json(&req_payload).timeout(Duration::from_secs(8)).send().await.unwrap();
        let status = resp.status().as_u16();
        let _ = resp.bytes().await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        let stats = traffic::query_stats_range(&db, "24h", "claude").unwrap();
        let rec = &stats["recent"][0];
        let rx = srv_rx.load(Ordering::Relaxed);
        eprintln!("CLAUDE timeout: status={} rx={} booked={} stage={} certainty={} prepared={}",status,rx,rec["totalUploadBytes"],rec["failureStage"],rec["uploadCertainty"],rec["preparedUploadBytes"]);
        assert!(rx>0);
        assert!(rec["totalUploadBytes"].as_u64().unwrap() >= rx);
        proxy.stop().await.unwrap(); srv_h.abort();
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

async fn read_http_headers_generic<S: tokio::io::AsyncRead + Unpin>(
    sock: &mut S,
) -> Option<(usize, Vec<u8>)> {
    let mut buf = Vec::with_capacity(8192);
    let mut tmp = [0u8; 4096];
    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
        match sock.read(&mut tmp).await {
            Ok(0) | Err(_) => return None,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
        if buf.len() > 256 * 1024 {
            return None;
        }
    }
    let pos = buf.windows(4).position(|w| w == b"\r\n\r\n")?;
    let hdr = String::from_utf8_lossy(&buf[..pos]);
    let cl: usize = hdr
        .lines()
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse().ok())
                .flatten()
        })
        .unwrap_or(0);
    let body_tail = buf[pos + 4..].to_vec();
    Some((cl, body_tail))
}

async fn serve_keepalive_then_slow_stream<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    mut stream: S,
    req2_rx: Arc<AtomicU64>,
    chunk_delay: Duration,
) {
    let warm_body = r#"{"id":"msg_warm","type":"message","role":"assistant","model":"claude-sonnet-4-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":2}}"#;
    let warm_resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: keep-alive\r\nKeep-Alive: timeout=30, max=100\r\nContent-Length: {}\r\n\r\n{}",
        warm_body.len(),
        warm_body
    );

    // Request #1: 快速完整接收并回复 keep-alive 200 OK，使连接归还至 UpstreamPool
    let Some((cl1, tail1)) = read_http_headers_generic(&mut stream).await else {
        return;
    };
    let mut got1 = tail1.len();
    let mut buf = vec![0u8; 16 * 1024];
    while got1 < cl1 {
        let want = (cl1 - got1).min(buf.len());
        match stream.read(&mut buf[..want]).await {
            Ok(0) | Err(_) => return,
            Ok(n) => got1 += n,
        }
    }
    if stream.write_all(warm_resp.as_bytes()).await.is_err() {
        return;
    }
    if stream.flush().await.is_err() {
        return;
    }

    // Request #2（复用同一连接）: 限速慢读，精确统计服务端收到的明文 HTTP 正文字节
    let Some((cl2, tail2)) = read_http_headers_generic(&mut stream).await else {
        return;
    };
    let mut got2 = tail2.len().min(cl2);
    req2_rx.store(got2 as u64, Ordering::Relaxed);
    while got2 < cl2 {
        tokio::time::sleep(chunk_delay).await;
        let want = (cl2 - got2).min(buf.len());
        match stream.read(&mut buf[..want]).await {
            Ok(0) | Err(_) => return,
            Ok(n) => {
                got2 += n;
                req2_rx.store(got2 as u64, Ordering::Relaxed);
            }
        }
    }
    let _ = stream.write_all(warm_resp.as_bytes()).await;
    let _ = stream.flush().await;
}

async fn spawn_keepalive_slow_second_server(
    use_tls: bool,
    chunk_delay: Duration,
) -> (
    std::net::SocketAddr,
    Arc<AtomicUsize>,
    Arc<AtomicU64>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let conn_count = Arc::new(AtomicUsize::new(0));
    let req2_rx = Arc::new(AtomicU64::new(0));
    let acceptor = use_tls.then(|| {
        tokio_rustls::TlsAcceptor::from(crate::proxy::upstream_pool::test_support::tls_server_config())
    });

    let conn_c = conn_count.clone();
    let rx_c = req2_rx.clone();
    let handle = tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            conn_c.fetch_add(1, Ordering::Relaxed);
            let rx_inner = rx_c.clone();
            let acc_inner = acceptor.clone();
            tokio::spawn(async move {
                if let Some(acc) = acc_inner {
                    if let Ok(tls_stream) = acc.accept(sock).await {
                        serve_keepalive_then_slow_stream(tls_stream, rx_inner, chunk_delay).await;
                    }
                } else {
                    serve_keepalive_then_slow_stream(sock, rx_inner, chunk_delay).await;
                }
            });
        }
    });
    (addr, conn_count, req2_rx, handle)
}

async fn spawn_tls_single_conn_server(
    slow_delay: Option<Duration>,
) -> (
    std::net::SocketAddr,
    Arc<AtomicU64>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv_rx = Arc::new(AtomicU64::new(0));
    let acceptor = tokio_rustls::TlsAcceptor::from(
        crate::proxy::upstream_pool::test_support::tls_server_config(),
    );
    let rx_c = srv_rx.clone();
    let handle = tokio::spawn(async move {
        let Ok((sock, _)) = listener.accept().await else {
            return;
        };
        let Ok(mut tls_stream) = acceptor.accept(sock).await else {
            return;
        };
        let Some((cl, tail)) = read_http_headers_generic(&mut tls_stream).await else {
            return;
        };
        let mut got = tail.len().min(cl);
        rx_c.store(got as u64, Ordering::Relaxed);
        let mut buf = vec![0u8; 16 * 1024];
        while got < cl {
            if let Some(d) = slow_delay {
                tokio::time::sleep(d).await;
            }
            let want = (cl - got).min(buf.len());
            match tls_stream.read(&mut buf[..want]).await {
                Ok(0) | Err(_) => return,
                Ok(n) => {
                    got += n;
                    rx_c.store(got as u64, Ordering::Relaxed);
                }
            }
        }
        let body = r#"{"id":"msg_tls_ok","type":"message","role":"assistant","model":"claude-sonnet-4-5","content":[{"type":"text","text":"tls ok"}],"stop_reason":"end_turn","usage":{"input_tokens":10,"output_tokens":4}}"#;
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = tls_stream.write_all(resp.as_bytes()).await;
        let _ = tls_stream.flush().await;
    });
    (addr, srv_rx, handle)
}

/// 五、V3.0.1 Round 3 专项：未观测分支（`count_observed=false`）严禁把非建连断网/取消误标为 `0 B Confirmed`。
#[test]
fn v301_r3_unobserved_network_change_returns_unknown() {
    let prepared = 4_000_000u64;
    for msg in [
        "network changed",
        "network is unreachable",
        "network is down",
        "no route to host",
        "ENETDOWN",
    ] {
        let err = ProxyError::ForwardFailed(format!("上游请求发送失败: {msg}"));

        // 核心修复验证：is_connect=false, count_observed=false, streamed=0 -> 必须为 Unknown（绝非 Confirmed）
        let (cls_unobs, tel_unobs) = classify_hyper_transport_failure_with_observation(
            &err, prepared, 0, false, false, 40,
        );
        assert_eq!(cls_unobs, DetailedNetworkClass::NetworkStateChanged, "msg={msg}");
        assert_eq!(tel_unobs.delivered_body_bytes, 0, "msg={msg}");
        assert_eq!(
            tel_unobs.upload_certainty,
            UploadCertainty::Unknown,
            "unobserved non-connect NetworkStateChanged MUST be Unknown, got {:?}",
            tel_unobs.upload_certainty
        );
        assert_eq!(tel_unobs.failure_stage, FailureStage::NetworkChanged);

        // 对照 1：count_observed=true 且确认为 0 B -> Confirmed
        let (_, tel_obs) = classify_hyper_transport_failure_with_observation(
            &err, prepared, 0, false, true, 40,
        );
        assert_eq!(tel_obs.delivered_body_bytes, 0);
        assert_eq!(tel_obs.upload_certainty, UploadCertainty::Confirmed);
        assert_eq!(tel_obs.failure_stage, FailureStage::NetworkChanged);

        // 对照 2：known_pre_send=true（明确建连前失败）-> Confirmed
        let (_, tel_pre) = classify_hyper_transport_failure_with_observation(
            &err, prepared, 0, true, false, 40,
        );
        assert_eq!(tel_pre.delivered_body_bytes, 0);
        assert_eq!(tel_pre.upload_certainty, UploadCertainty::Confirmed);

        // 对照 3：已有非零交付（1.6M / 4M）-> 严格保留交付字节
        let (_, tel_part) = classify_hyper_transport_failure_with_observation(
            &err, prepared, 1_600_000, false, true, 40,
        );
        assert_eq!(tel_part.delivered_body_bytes, 1_600_000);
        assert_eq!(tel_part.upload_certainty, UploadCertainty::TransportDelivered);
        assert_eq!(tel_part.failure_stage, FailureStage::BodyUpload);

        let (_, tel_full) = classify_hyper_transport_failure_with_observation(
            &err, prepared, prepared, false, true, 40,
        );
        assert_eq!(tel_full.delivered_body_bytes, prepared);
        assert_eq!(tel_full.upload_certainty, UploadCertainty::TransportDelivered);
        assert_eq!(tel_full.failure_stage, FailureStage::ResponseWait);
    }

    // ClientCancelled 未观测分支同样不得伪造 Confirmed
    let cancel_err = ProxyError::ForwardFailed("aborted by client".into());
    let (cls_cancel, tel_cancel) = classify_hyper_transport_failure_with_observation(
        &cancel_err,
        prepared,
        0,
        false,
        false,
        20,
    );
    assert_eq!(cls_cancel, DetailedNetworkClass::ClientCancelled);
    assert_eq!(tel_cancel.delivered_body_bytes, 0);
    assert_eq!(tel_cancel.upload_certainty, UploadCertainty::Unknown);
    assert_eq!(tel_cancel.failure_stage, FailureStage::ClientCancelled);

    // 上传途中超时：delivered > 0 && delivered < prepared -> UploadInterrupted / BodyUpload / TransportDelivered
    let timeout_err = ProxyError::Timeout("请求超时: 1s".into());
    let (cls_to, tel_to) = classify_hyper_transport_failure_with_observation(
        &timeout_err,
        prepared,
        1_200_000,
        false,
        true,
        1000,
    );
    assert_eq!(cls_to, DetailedNetworkClass::UploadInterrupted);
    assert_eq!(tel_to.delivered_body_bytes, 1_200_000);
    assert_eq!(tel_to.failure_stage, FailureStage::BodyUpload);
    assert_eq!(tel_to.upload_certainty, UploadCertainty::TransportDelivered);

    // Windows Schannel TLS 握手与证书错误（中英文 Windows 均需精确归类并记 0 B Confirmed）
    for (msg, expected_cls, expected_stage) in [
        (
            "client error (Connect): The token supplied to the function is invalid (os error -2146893048)",
            DetailedNetworkClass::TlsHandshakeFailed,
            FailureStage::TlsHandshake,
        ),
        (
            "client error (Connect): 提供给函数的令牌无效 (os error -2146893048)",
            DetailedNetworkClass::TlsHandshakeFailed,
            FailureStage::TlsHandshake,
        ),
        (
            "client error (Connect): The message received was unexpected or badly formatted (os error -2146893018)",
            DetailedNetworkClass::TlsHandshakeFailed,
            FailureStage::TlsHandshake,
        ),
        (
            "client error (Connect): 证书链是由不受信任的颁发机构颁发的 (os error -2146893019)",
            DetailedNetworkClass::TlsCertFailed,
            FailureStage::TlsCert,
        ),
    ] {
        let e = ProxyError::ForwardFailed(msg.into());
        let (cls, tel) = classify_hyper_transport_failure(&e, prepared, 0, true, 12);
        assert_eq!(cls, expected_cls, "msg={msg}");
        assert_eq!(tel.failure_stage, expected_stage, "msg={msg}");
        assert_eq!(tel.delivered_body_bytes, 0, "msg={msg}");
        assert_eq!(tel.upload_certainty, UploadCertainty::Confirmed, "msg={msg}");
    }
}

/// 六、V3.0.1 Round 3 专项：Claude 真实 HTTP 复用连接（keep-alive pool）取消与阻塞超时测试。
#[tokio::test]
async fn v301_r3_claude_http_reused_connection_cancel_and_timeout() {
    let mut cfg = TrafficOptimizerConfig::default();
    cfg.mode = TrafficMode::Custom;
    cfg.incremental_context = false;
    cfg.image_optimization = false;
    cfg.body_compression = BodyCompressionMode::Off;
    cfg.large_request_retry_guard = false;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let warm_payload = json!({"model":"claude-sonnet-4-5","max_tokens":16,"stream":false,"messages":[{"role":"user","content":"warmup"}]});

    // === A. HTTP 复用连接：上传途中客户端取消 ===
    {
        let (addr, conn_count, req2_rx, srv_h) =
            spawn_keepalive_slow_second_server(false, Duration::from_millis(8)).await;
        let db = Arc::new(Database::memory().unwrap());
        let (proxy, proxy_url, _opt) = start_isolated_proxy(
            db.clone(),
            AppType::Claude,
            vec![make_claude_provider(
                "p-reused-http-cancel",
                "ReusedHttpCancel",
                &format!("http://{addr}"),
                "sk-reused-cancel",
            )],
            cfg.clone(),
            false,
            10,
        )
        .await;

        // 第 1 次短请求预热 keep-alive 连接池
        let r1 = client
            .post(format!("{proxy_url}/v1/messages"))
            .header("anthropic-version", "2023-06-01")
            .header("x-session-id", "reused-http-cancel")
            .json(&warm_payload)
            .send()
            .await
            .unwrap();
        assert_eq!(r1.status(), 200);
        let _ = r1.bytes().await.unwrap();
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(conn_count.load(Ordering::Relaxed), 1);

        // 第 2 次 8 MiB 请求复用同一连接，收满 >=128 KiB 后客户端主动取消
        let big_payload = json!({"model":"claude-sonnet-4-5","max_tokens":32,"stream":false,"messages":[{"role":"user","content":"R".repeat(8 * 1024 * 1024)}]});
        let req_client = client.clone();
        let req_url = format!("{proxy_url}/v1/messages");
        let task = tokio::spawn(async move {
            let _ = req_client
                .post(req_url)
                .header("anthropic-version", "2023-06-01")
                .header("x-session-id", "reused-http-cancel")
                .json(&big_payload)
                .send()
                .await;
        });
        let dl = tokio::time::Instant::now() + Duration::from_secs(5);
        while req2_rx.load(Ordering::Relaxed) < 128 * 1024 && tokio::time::Instant::now() < dl {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        task.abort();
        let _ = task.await;
        tokio::time::sleep(Duration::from_millis(300)).await;

        assert_eq!(
            conn_count.load(Ordering::Relaxed),
            1,
            "Request #2 must reuse the pooled HTTP connection without opening a second socket"
        );
        let rx = req2_rx.load(Ordering::Relaxed);
        let stats = traffic::query_stats_range(&db, "24h", "claude").unwrap();
        let rec = stats["recent"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["outcome"].as_str() == Some("cancelled"))
            .expect("reused HTTP cancel record must exist");
        let booked = rec["totalUploadBytes"].as_u64().unwrap();
        let prepared = rec["preparedUploadBytes"].as_u64().unwrap();
        eprintln!(
            "CLAUDE HTTP reused cancel: conns={} rx={} booked={} prepared={} stage={} certainty={}",
            conn_count.load(Ordering::Relaxed),
            rx,
            booked,
            prepared,
            rec["failureStage"],
            rec["uploadCertainty"]
        );
        assert!(rx >= 128 * 1024);
        assert!(booked >= rx, "booked ({booked}) must be >= server rx ({rx})");
        assert!(booked <= prepared, "booked ({booked}) must not exceed prepared ({prepared})");
        assert_eq!(rec["failureStage"].as_str(), Some("client_cancelled"));
        assert_eq!(rec["uploadCertainty"].as_str(), Some("transport_delivered"));
        assert_eq!(rec["retryCount"].as_u64(), Some(0));
        assert_eq!(rec["netSavedBytes"].as_i64(), Some(0));

        proxy.stop().await.unwrap();
        srv_h.abort();
    }

    // === B. HTTP 复用连接：上传阻塞 1s 超时 ===
    {
        let (addr, conn_count, req2_rx, srv_h) =
            spawn_keepalive_slow_second_server(false, Duration::from_millis(8)).await;
        let db = Arc::new(Database::memory().unwrap());
        let (proxy, proxy_url, _opt) = start_isolated_proxy(
            db.clone(),
            AppType::Claude,
            vec![make_claude_provider(
                "p-reused-http-timeout",
                "ReusedHttpTimeout",
                &format!("http://{addr}"),
                "sk-reused-timeout",
            )],
            cfg.clone(),
            true,
            1,
        )
        .await;
        let mut ac = db.get_proxy_config_for_app(&AppType::Claude).await.unwrap();
        ac.max_retries = 0;
        db.update_proxy_config_for_app(ac).await.unwrap();

        let r1 = client
            .post(format!("{proxy_url}/v1/messages"))
            .header("anthropic-version", "2023-06-01")
            .header("x-session-id", "reused-http-timeout")
            .json(&warm_payload)
            .send()
            .await
            .unwrap();
        assert_eq!(r1.status(), 200);
        let _ = r1.bytes().await.unwrap();
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(conn_count.load(Ordering::Relaxed), 1);

        let big_payload = json!({"model":"claude-sonnet-4-5","max_tokens":32,"stream":true,"messages":[{"role":"user","content":"T".repeat(8 * 1024 * 1024)}]});
        let r2 = client
            .post(format!("{proxy_url}/v1/messages"))
            .header("anthropic-version", "2023-06-01")
            .header("x-session-id", "reused-http-timeout")
            .json(&big_payload)
            .timeout(Duration::from_secs(8))
            .send()
            .await
            .unwrap();
        let status = r2.status().as_u16();
        let _ = r2.bytes().await;
        tokio::time::sleep(Duration::from_millis(300)).await;

        assert_eq!(conn_count.load(Ordering::Relaxed), 1);
        assert_eq!(status, 504);
        let rx = req2_rx.load(Ordering::Relaxed);
        let stats = traffic::query_stats_range(&db, "24h", "claude").unwrap();
        let rec = stats["recent"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["status"].as_u64() == Some(504))
            .expect("reused HTTP timeout record must exist");
        let booked = rec["totalUploadBytes"].as_u64().unwrap();
        let prepared = rec["preparedUploadBytes"].as_u64().unwrap();
        eprintln!(
            "CLAUDE HTTP reused timeout: conns={} status={} rx={} booked={} prepared={} stage={} certainty={}",
            conn_count.load(Ordering::Relaxed),
            status,
            rx,
            booked,
            prepared,
            rec["failureStage"],
            rec["uploadCertainty"]
        );
        assert!(rx > 0);
        assert!(booked >= rx, "booked ({booked}) must be >= server rx ({rx})");
        assert!(booked <= prepared, "booked ({booked}) must not exceed prepared ({prepared})");
        assert_eq!(rec["failureStage"].as_str(), Some("body_upload"));
        assert_eq!(rec["errorClass"].as_str(), Some("upload_interrupted"));
        assert_eq!(rec["uploadCertainty"].as_str(), Some("transport_delivered"));
        assert_eq!(rec["retryCount"].as_u64(), Some(0));
        assert_eq!(rec["netSavedBytes"].as_i64(), Some(0));

        proxy.stop().await.unwrap();
        srv_h.abort();
    }
}

/// 七、V3.0.1 Round 3 专项：Claude 真实本地 HTTPS/TLS（新建连接 + 复用 TLS 连接）取消、超时与明文正文精确核算（绝不含 TLS 密文开销）。
#[tokio::test]
async fn v301_r3_claude_https_tls_new_and_reused_cancel_timeout_and_exact_plaintext_body() {
    let _ = rustls::crypto::ring::default_provider().install_default();

    let mut cfg = TrafficOptimizerConfig::default();
    cfg.mode = TrafficMode::Custom;
    cfg.incremental_context = false;
    cfg.image_optimization = false;
    cfg.body_compression = BodyCompressionMode::Off;
    cfg.large_request_retry_guard = false;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // === A. HTTPS 新建连接成功：512 KiB 请求体跨越 32+ TLS record，核验 booked == prepared 精确相等（0 字节 TLS 密文混入） ===
    {
        let (addr, srv_rx, srv_h) = spawn_tls_single_conn_server(None).await;
        let db = Arc::new(Database::memory().unwrap());
        let (proxy, proxy_url, _opt) = start_isolated_proxy(
            db.clone(),
            AppType::Claude,
            vec![make_claude_provider(
                "p-tls-exact",
                "TlsExactLine",
                &format!("https://{addr}"),
                "sk-tls-exact",
            )],
            cfg.clone(),
            false,
            10,
        )
        .await;

        let payload = json!({"model":"claude-sonnet-4-5","max_tokens":32,"stream":false,"messages":[{"role":"user","content":"P".repeat(512 * 1024)}]});
        let resp = client
            .post(format!("{proxy_url}/v1/messages"))
            .header("anthropic-version", "2023-06-01")
            .header("x-session-id", "tls-exact-plaintext")
            .json(&payload)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let _ = resp.bytes().await.unwrap();
        tokio::time::sleep(Duration::from_millis(250)).await;

        let stats = traffic::query_stats_range(&db, "24h", "claude").unwrap();
        let rec = &stats["recent"][0];
        let rx = srv_rx.load(Ordering::Relaxed);
        let prepared = rec["preparedUploadBytes"].as_u64().unwrap();
        let booked = rec["totalUploadBytes"].as_u64().unwrap();
        eprintln!(
            "CLAUDE HTTPS exact plaintext: rx={} prepared={} booked={} certainty={}",
            rx, prepared, booked, rec["uploadCertainty"]
        );
        assert_eq!(rx, prepared, "TLS server decrypted plaintext must equal prepared body");
        assert_eq!(
            booked, prepared,
            "HTTPS upload accounting MUST equal exact plaintext HTTP body (zero TLS record/AEAD overhead)"
        );
        assert_eq!(rec["uploadCertainty"].as_str(), Some("confirmed"));
        assert_eq!(rec["outcome"].as_str(), Some("succeeded"));

        proxy.stop().await.unwrap();
        srv_h.abort();
    }

    // === B. HTTPS 新建连接：上传途中客户端取消 ===
    {
        let (addr, srv_rx, srv_h) =
            spawn_tls_single_conn_server(Some(Duration::from_millis(8))).await;
        let db = Arc::new(Database::memory().unwrap());
        let (proxy, proxy_url, _opt) = start_isolated_proxy(
            db.clone(),
            AppType::Claude,
            vec![make_claude_provider(
                "p-tls-new-cancel",
                "TlsNewCancel",
                &format!("https://{addr}"),
                "sk-tls-cancel",
            )],
            cfg.clone(),
            false,
            10,
        )
        .await;

        let big_payload = json!({"model":"claude-sonnet-4-5","max_tokens":32,"stream":false,"messages":[{"role":"user","content":"C".repeat(8 * 1024 * 1024)}]});
        let req_client = client.clone();
        let req_url = format!("{proxy_url}/v1/messages");
        let task = tokio::spawn(async move {
            let _ = req_client
                .post(req_url)
                .header("anthropic-version", "2023-06-01")
                .header("x-session-id", "tls-new-cancel")
                .json(&big_payload)
                .send()
                .await;
        });
        let dl = tokio::time::Instant::now() + Duration::from_secs(5);
        while srv_rx.load(Ordering::Relaxed) < 128 * 1024 && tokio::time::Instant::now() < dl {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        task.abort();
        let _ = task.await;
        tokio::time::sleep(Duration::from_millis(300)).await;

        let rx = srv_rx.load(Ordering::Relaxed);
        let stats = traffic::query_stats_range(&db, "24h", "claude").unwrap();
        let rec = &stats["recent"][0];
        let booked = rec["totalUploadBytes"].as_u64().unwrap();
        let prepared = rec["preparedUploadBytes"].as_u64().unwrap();
        eprintln!(
            "CLAUDE HTTPS new cancel: rx={} booked={} prepared={} stage={} certainty={}",
            rx, booked, prepared, rec["failureStage"], rec["uploadCertainty"]
        );
        assert!(rx >= 128 * 1024);
        assert!(booked >= rx, "HTTPS new cancel booked ({booked}) must be >= rx ({rx})");
        assert!(booked <= prepared);
        assert_eq!(rec["outcome"].as_str(), Some("cancelled"));
        assert_eq!(rec["failureStage"].as_str(), Some("client_cancelled"));
        assert_eq!(rec["uploadCertainty"].as_str(), Some("transport_delivered"));
        assert_eq!(rec["netSavedBytes"].as_i64(), Some(0));

        proxy.stop().await.unwrap();
        srv_h.abort();
    }

    // === C. HTTPS 新建连接：发送阻塞 1s 超时 ===
    {
        let (addr, srv_rx, srv_h) =
            spawn_tls_single_conn_server(Some(Duration::from_millis(8))).await;
        let db = Arc::new(Database::memory().unwrap());
        let (proxy, proxy_url, _opt) = start_isolated_proxy(
            db.clone(),
            AppType::Claude,
            vec![make_claude_provider(
                "p-tls-new-timeout",
                "TlsNewTimeout",
                &format!("https://{addr}"),
                "sk-tls-timeout",
            )],
            cfg.clone(),
            true,
            1,
        )
        .await;
        let mut ac = db.get_proxy_config_for_app(&AppType::Claude).await.unwrap();
        ac.max_retries = 0;
        db.update_proxy_config_for_app(ac).await.unwrap();

        let big_payload = json!({"model":"claude-sonnet-4-5","max_tokens":32,"stream":true,"messages":[{"role":"user","content":"S".repeat(8 * 1024 * 1024)}]});
        let resp = client
            .post(format!("{proxy_url}/v1/messages"))
            .header("anthropic-version", "2023-06-01")
            .header("x-session-id", "tls-new-timeout")
            .json(&big_payload)
            .timeout(Duration::from_secs(8))
            .send()
            .await
            .unwrap();
        let status = resp.status().as_u16();
        let _ = resp.bytes().await;
        tokio::time::sleep(Duration::from_millis(300)).await;

        let rx = srv_rx.load(Ordering::Relaxed);
        let stats = traffic::query_stats_range(&db, "24h", "claude").unwrap();
        let rec = &stats["recent"][0];
        let booked = rec["totalUploadBytes"].as_u64().unwrap();
        let prepared = rec["preparedUploadBytes"].as_u64().unwrap();
        eprintln!(
            "CLAUDE HTTPS new timeout: status={} rx={} booked={} prepared={} stage={} certainty={}",
            status, rx, booked, prepared, rec["failureStage"], rec["uploadCertainty"]
        );
        assert_eq!(status, 504);
        assert!(rx > 0);
        assert!(booked >= rx, "HTTPS new timeout booked ({booked}) must be >= rx ({rx})");
        assert!(booked <= prepared);
        assert_eq!(rec["failureStage"].as_str(), Some("body_upload"));
        assert_eq!(rec["errorClass"].as_str(), Some("upload_interrupted"));
        assert_eq!(rec["uploadCertainty"].as_str(), Some("transport_delivered"));
        assert_eq!(rec["netSavedBytes"].as_i64(), Some(0));

        proxy.stop().await.unwrap();
        srv_h.abort();
    }

    // === D. HTTPS 复用 TLS 连接：取消与 1s 超时（核验仅 1 次 TLS 握手、零重复记账） ===
    let warm_payload = json!({"model":"claude-sonnet-4-5","max_tokens":16,"stream":false,"messages":[{"role":"user","content":"tls warmup"}]});
    {
        let (addr, conn_count, req2_rx, srv_h) =
            spawn_keepalive_slow_second_server(true, Duration::from_millis(8)).await;
        let db = Arc::new(Database::memory().unwrap());
        let (proxy, proxy_url, _opt) = start_isolated_proxy(
            db.clone(),
            AppType::Claude,
            vec![make_claude_provider(
                "p-tls-reused-cancel",
                "TlsReusedCancel",
                &format!("https://{addr}"),
                "sk-tls-rc",
            )],
            cfg.clone(),
            false,
            10,
        )
        .await;

        let r1 = client
            .post(format!("{proxy_url}/v1/messages"))
            .header("anthropic-version", "2023-06-01")
            .header("x-session-id", "tls-reused-cancel")
            .json(&warm_payload)
            .send()
            .await
            .unwrap();
        assert_eq!(r1.status(), 200);
        let _ = r1.bytes().await.unwrap();
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(conn_count.load(Ordering::Relaxed), 1);

        let big_payload = json!({"model":"claude-sonnet-4-5","max_tokens":32,"stream":false,"messages":[{"role":"user","content":"U".repeat(8 * 1024 * 1024)}]});
        let req_client = client.clone();
        let req_url = format!("{proxy_url}/v1/messages");
        let task = tokio::spawn(async move {
            let _ = req_client
                .post(req_url)
                .header("anthropic-version", "2023-06-01")
                .header("x-session-id", "tls-reused-cancel")
                .json(&big_payload)
                .send()
                .await;
        });
        let dl = tokio::time::Instant::now() + Duration::from_secs(5);
        while req2_rx.load(Ordering::Relaxed) < 128 * 1024 && tokio::time::Instant::now() < dl {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        task.abort();
        let _ = task.await;
        tokio::time::sleep(Duration::from_millis(300)).await;

        assert_eq!(conn_count.load(Ordering::Relaxed), 1);
        let rx = req2_rx.load(Ordering::Relaxed);
        let stats = traffic::query_stats_range(&db, "24h", "claude").unwrap();
        let rec = stats["recent"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["outcome"].as_str() == Some("cancelled"))
            .expect("reused HTTPS cancel record must exist");
        let booked = rec["totalUploadBytes"].as_u64().unwrap();
        let prepared = rec["preparedUploadBytes"].as_u64().unwrap();
        eprintln!(
            "CLAUDE HTTPS reused cancel: conns={} rx={} booked={} prepared={} stage={} certainty={}",
            conn_count.load(Ordering::Relaxed),
            rx,
            booked,
            prepared,
            rec["failureStage"],
            rec["uploadCertainty"]
        );
        assert!(rx >= 128 * 1024);
        assert!(booked >= rx);
        assert!(booked <= prepared);
        assert_eq!(rec["failureStage"].as_str(), Some("client_cancelled"));
        assert_eq!(rec["uploadCertainty"].as_str(), Some("transport_delivered"));
        assert_eq!(rec["retryCount"].as_u64(), Some(0));
        assert_eq!(rec["netSavedBytes"].as_i64(), Some(0));

        proxy.stop().await.unwrap();
        srv_h.abort();
    }

    {
        let (addr, conn_count, req2_rx, srv_h) =
            spawn_keepalive_slow_second_server(true, Duration::from_millis(8)).await;
        let db = Arc::new(Database::memory().unwrap());
        let (proxy, proxy_url, _opt) = start_isolated_proxy(
            db.clone(),
            AppType::Claude,
            vec![make_claude_provider(
                "p-tls-reused-timeout",
                "TlsReusedTimeout",
                &format!("https://{addr}"),
                "sk-tls-rt",
            )],
            cfg.clone(),
            true,
            1,
        )
        .await;
        let mut ac = db.get_proxy_config_for_app(&AppType::Claude).await.unwrap();
        ac.max_retries = 0;
        db.update_proxy_config_for_app(ac).await.unwrap();

        let r1 = client
            .post(format!("{proxy_url}/v1/messages"))
            .header("anthropic-version", "2023-06-01")
            .header("x-session-id", "tls-reused-timeout")
            .json(&warm_payload)
            .send()
            .await
            .unwrap();
        assert_eq!(r1.status(), 200);
        let _ = r1.bytes().await.unwrap();
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(conn_count.load(Ordering::Relaxed), 1);

        let big_payload = json!({"model":"claude-sonnet-4-5","max_tokens":32,"stream":true,"messages":[{"role":"user","content":"V".repeat(8 * 1024 * 1024)}]});
        let r2 = client
            .post(format!("{proxy_url}/v1/messages"))
            .header("anthropic-version", "2023-06-01")
            .header("x-session-id", "tls-reused-timeout")
            .json(&big_payload)
            .timeout(Duration::from_secs(8))
            .send()
            .await
            .unwrap();
        let status = r2.status().as_u16();
        let _ = r2.bytes().await;
        tokio::time::sleep(Duration::from_millis(300)).await;

        assert_eq!(conn_count.load(Ordering::Relaxed), 1);
        assert_eq!(status, 504);
        let rx = req2_rx.load(Ordering::Relaxed);
        let stats = traffic::query_stats_range(&db, "24h", "claude").unwrap();
        let rec = stats["recent"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["status"].as_u64() == Some(504))
            .expect("reused HTTPS timeout record must exist");
        let booked = rec["totalUploadBytes"].as_u64().unwrap();
        let prepared = rec["preparedUploadBytes"].as_u64().unwrap();
        eprintln!(
            "CLAUDE HTTPS reused timeout: conns={} status={} rx={} booked={} prepared={} stage={} certainty={}",
            conn_count.load(Ordering::Relaxed),
            status,
            rx,
            booked,
            prepared,
            rec["failureStage"],
            rec["uploadCertainty"]
        );
        assert!(rx > 0);
        assert!(booked >= rx);
        assert!(booked <= prepared);
        assert_eq!(rec["failureStage"].as_str(), Some("body_upload"));
        assert_eq!(rec["errorClass"].as_str(), Some("upload_interrupted"));
        assert_eq!(rec["uploadCertainty"].as_str(), Some("transport_delivered"));
        assert_eq!(rec["retryCount"].as_u64(), Some(0));
        assert_eq!(rec["netSavedBytes"].as_i64(), Some(0));

        proxy.stop().await.unwrap();
        srv_h.abort();
    }
}

/// 八、V3.0.1 Round 3 专项：Gemini 真实 Socket 上传取消与发送阻塞超时核验（跨协议回归）。
#[tokio::test]
async fn v301_r3_gemini_upload_cancel_and_timeout() {
    let mut cfg = TrafficOptimizerConfig::default();
    cfg.mode = TrafficMode::Custom;
    cfg.incremental_context = false;
    cfg.image_optimization = false;
    cfg.body_compression = BodyCompressionMode::Off;
    cfg.large_request_retry_guard = false;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // === A. Gemini 上传途中客户端取消 ===
    {
        let (addr, srv_rx, srv_h) = spawn_raw_tcp_mock(RawServerBehavior::ThrottledSlowRead {
            chunk_delay: Duration::from_millis(8),
        })
        .await;
        let db = Arc::new(Database::memory().unwrap());
        let (proxy, proxy_url, _opt) = start_isolated_proxy(
            db.clone(),
            AppType::Gemini,
            vec![make_gemini_provider(
                "p-gem-cancel",
                "GeminiCancel",
                &format!("http://{addr}"),
                "AIza-test-cancel",
            )],
            cfg.clone(),
            false,
            10,
        )
        .await;

        let payload = json!({
            "contents": [{"role": "user", "parts": [{"text": "G".repeat(8 * 1024 * 1024)}]}]
        });
        let req_client = client.clone();
        let req_url = format!("{proxy_url}/v1beta/models/gemini-2.5-pro:generateContent");
        let task = tokio::spawn(async move {
            let _ = req_client
                .post(req_url)
                .header("x-goog-api-key", "PROXY_MANAGED")
                .header("x-session-id", "gemini-cancel-sess")
                .json(&payload)
                .send()
                .await;
        });
        let dl = tokio::time::Instant::now() + Duration::from_secs(5);
        while srv_rx.load(Ordering::Relaxed) < 128 * 1024 && tokio::time::Instant::now() < dl {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        task.abort();
        let _ = task.await;
        tokio::time::sleep(Duration::from_millis(300)).await;

        let rx = srv_rx.load(Ordering::Relaxed);
        let stats = traffic::query_stats_range(&db, "24h", "gemini").unwrap();
        let rec = &stats["recent"][0];
        let booked = rec["totalUploadBytes"].as_u64().unwrap();
        let prepared = rec["preparedUploadBytes"].as_u64().unwrap();
        eprintln!(
            "GEMINI cancel: rx={} booked={} prepared={} stage={} certainty={}",
            rx, booked, prepared, rec["failureStage"], rec["uploadCertainty"]
        );
        assert!(rx >= 128 * 1024);
        assert!(booked >= rx);
        assert!(booked <= prepared);
        assert_eq!(rec["outcome"].as_str(), Some("cancelled"));
        assert_eq!(rec["failureStage"].as_str(), Some("client_cancelled"));
        assert_eq!(rec["uploadCertainty"].as_str(), Some("transport_delivered"));
        assert_eq!(rec["netSavedBytes"].as_i64(), Some(0));

        proxy.stop().await.unwrap();
        srv_h.abort();
    }

    // === B. Gemini 流式上传阻塞 1s 超时 ===
    {
        let (addr, srv_rx, srv_h) = spawn_raw_tcp_mock(RawServerBehavior::ThrottledSlowRead {
            chunk_delay: Duration::from_millis(8),
        })
        .await;
        let db = Arc::new(Database::memory().unwrap());
        let (proxy, proxy_url, _opt) = start_isolated_proxy(
            db.clone(),
            AppType::Gemini,
            vec![make_gemini_provider(
                "p-gem-timeout",
                "GeminiTimeout",
                &format!("http://{addr}"),
                "AIza-test-timeout",
            )],
            cfg.clone(),
            true,
            1,
        )
        .await;
        let mut ac = db.get_proxy_config_for_app(&AppType::Gemini).await.unwrap();
        ac.max_retries = 0;
        db.update_proxy_config_for_app(ac).await.unwrap();

        let payload = json!({
            "contents": [{"role": "user", "parts": [{"text": "M".repeat(8 * 1024 * 1024)}]}]
        });
        let resp = client
            .post(format!(
                "{proxy_url}/v1beta/models/gemini-2.5-pro:streamGenerateContent?alt=sse"
            ))
            .header("x-goog-api-key", "PROXY_MANAGED")
            .header("x-session-id", "gemini-timeout-sess")
            .json(&payload)
            .timeout(Duration::from_secs(8))
            .send()
            .await
            .unwrap();
        let status = resp.status().as_u16();
        let _ = resp.bytes().await;
        tokio::time::sleep(Duration::from_millis(300)).await;

        let rx = srv_rx.load(Ordering::Relaxed);
        let stats = traffic::query_stats_range(&db, "24h", "gemini").unwrap();
        let rec = &stats["recent"][0];
        let booked = rec["totalUploadBytes"].as_u64().unwrap();
        let prepared = rec["preparedUploadBytes"].as_u64().unwrap();
        eprintln!(
            "GEMINI timeout: status={} rx={} booked={} prepared={} stage={} certainty={}",
            status, rx, booked, prepared, rec["failureStage"], rec["uploadCertainty"]
        );
        assert_eq!(status, 504);
        assert!(rx > 0);
        assert!(booked >= rx);
        assert!(booked <= prepared);
        assert_eq!(rec["failureStage"].as_str(), Some("body_upload"));
        assert_eq!(rec["errorClass"].as_str(), Some("upload_interrupted"));
        assert_eq!(rec["uploadCertainty"].as_str(), Some("transport_delivered"));
        assert_eq!(rec["netSavedBytes"].as_i64(), Some(0));

        proxy.stop().await.unwrap();
        srv_h.abort();
    }
}
