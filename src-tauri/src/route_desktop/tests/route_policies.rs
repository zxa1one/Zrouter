use super::{attach, configured_state, control, line, monitor, restore_and_stop, serve, AppType};
use crate::proxy::circuit_breaker::CircuitState;
use axum::{http::StatusCode, routing::post, Json, Router};
use serde_json::{json, Value};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

async fn desktop_state() -> crate::AppState {
    let state = configured_state().await;
    state.db.set_setting("zrouter.upgraded", "1").unwrap();
    control::Preferences::default()
        .save_retry_policy(&state.db)
        .unwrap();
    state
}

fn http() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(8))
        .build()
        .unwrap()
}

async fn route_url(state: &crate::AppState, path: &str) -> String {
    let port = state.proxy_service.get_status().await.unwrap().port;
    format!("http://127.0.0.1:{port}{path}")
}

fn responses(model: &Value, name: &str, index: usize, usage: Value) -> Value {
    json!({
        "id": format!("resp_{name}{index}"), "object": "response",
        "status": "completed", "model": model, "output": [], "usage": usage,
    })
}

async fn send_codex(http: &reqwest::Client, url: &str) -> reqwest::Response {
    http.post(url)
        .bearer_auth("PROXY_MANAGED")
        .json(&json!({"model":"upstream-model","input":"ping","stream":false}))
        .send()
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial]
async fn three_503s_open_primary_and_only_one_half_open_request_can_recover_it() {
    let _home = crate::test_support::TempUserHome::new();
    crate::settings::reload_settings().unwrap();
    let state = desktop_state().await;
    let app = AppType::Codex;
    let hits = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let upstream = {
        let (hits, entered, release) = (hits.clone(), entered.clone(), release.clone());
        Router::new().route(
            "/v1/responses",
            post(move |Json(body): Json<Value>| {
                let (hits, entered, release) = (hits.clone(), entered.clone(), release.clone());
                async move {
                    let index = hits.fetch_add(1, Ordering::SeqCst) + 1;
                    if index == 4 {
                        entered.notify_one();
                        release.notified().await;
                    }
                    if index <= 4 {
                        return (
                            StatusCode::SERVICE_UNAVAILABLE,
                            Json(json!({"error":"fixture offline"})),
                        );
                    }
                    (
                        StatusCode::OK,
                        Json(responses(
                            &body["model"],
                            "primary",
                            index,
                            json!({"input_tokens":4,"output_tokens":3}),
                        )),
                    )
                }
            }),
        )
    };
    let (primary, primary_task) = serve(upstream).await;
    let backup_hits = Arc::new(AtomicUsize::new(0));
    let (backup, backup_task) = serve(Router::new().route(
        "/v1/responses",
        post({
            let hits = backup_hits.clone();
            move |Json(body): Json<Value>| {
                let count = hits.fetch_add(1, Ordering::SeqCst) + 1;
                async move {
                    Json(responses(
                        &body["model"],
                        "backup",
                        count,
                        json!({"input_tokens":4,"output_tokens":3}),
                    ))
                }
            }
        }),
    ))
    .await;
    line(
        &state,
        &app,
        "primary",
        primary,
        "openai_responses",
        "upstream-model",
    );
    line(
        &state,
        &app,
        "backup",
        backup,
        "openai_responses",
        "upstream-model",
    );
    state
        .db
        .set_setting("zrouter.primary.codex", "primary")
        .unwrap();
    for id in ["backup", "primary"] {
        state.db.add_to_failover_queue(&app, id).unwrap();
    }
    let mut config = state.db.get_proxy_config_for_app(&app).await.unwrap();
    control::Preferences::default().apply_circuit(&mut config);
    assert_eq!(config.circuit_failure_threshold, 3);
    assert_eq!(config.circuit_timeout_seconds, 180);
    config.auto_failover_enabled = true;
    config.circuit_timeout_seconds = 1;
    state.db.update_proxy_config_for_app(config).await.unwrap();
    attach(&state, &app, "primary").await.unwrap();
    let router = state.proxy_service.provider_router().await.unwrap();
    let url = route_url(&state, "/v1/responses").await;
    let http = http();

    for expected in 1..=3 {
        let response: Value = send_codex(&http, &url).await.json().await.unwrap();
        assert_eq!(response["id"], format!("resp_backup{expected}"));
        assert_eq!(hits.load(Ordering::SeqCst), expected);
        let circuit = router.circuits(&app).await["primary"];
        assert_eq!(
            circuit.state,
            if expected == 3 {
                CircuitState::Open
            } else {
                CircuitState::Closed
            }
        );
    }
    assert!(monitor::recover_primary(&state, &app)
        .await
        .unwrap()
        .is_none());
    let response: Value = send_codex(&http, &url).await.json().await.unwrap();
    assert_eq!(response["id"], "resp_backup4");
    assert_eq!(
        hits.load(Ordering::SeqCst),
        3,
        "an open primary must receive no request"
    );

    tokio::time::sleep(Duration::from_millis(1050)).await;
    let probe = tokio::spawn({
        let (http, url) = (http.clone(), url.clone());
        async move { send_codex(&http, &url).await.json::<Value>().await.unwrap() }
    });
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();
    assert_eq!(
        router.circuits(&app).await["primary"].state,
        CircuitState::HalfOpen
    );
    let backup_while_probe = async { send_codex(&http, &url).await.json::<Value>().await.unwrap() };
    let response = tokio::time::timeout(Duration::from_secs(1), backup_while_probe)
        .await
        .unwrap();
    assert_eq!(response["id"], "resp_backup5");
    assert_eq!(hits.load(Ordering::SeqCst), 4);
    assert!(monitor::recover_primary(&state, &app)
        .await
        .unwrap()
        .is_none());
    release.notify_one();
    assert_eq!(probe.await.unwrap()["id"], "resp_backup6");
    assert_eq!(
        router.circuits(&app).await["primary"].state,
        CircuitState::Open
    );

    tokio::time::sleep(Duration::from_millis(1050)).await;
    let response: Value = send_codex(&http, &url).await.json().await.unwrap();
    assert_eq!(response["id"], "resp_primary5");
    assert_eq!(
        router.circuits(&app).await["primary"].state,
        CircuitState::Closed
    );
    assert_eq!(backup_hits.load(Ordering::SeqCst), 6);
    let response: Value = send_codex(&http, &url).await.json().await.unwrap();
    assert_eq!(response["id"], "resp_primary6");
    restore_and_stop(&state).await.unwrap();
    primary_task.abort();
    backup_task.abort();
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial]
async fn exact_glob_and_default_rewrite_before_conversion_and_split_keeps_the_primary() {
    let _home = crate::test_support::TempUserHome::new();
    crate::settings::reload_settings().unwrap();
    let state = desktop_state().await;
    let app = AppType::Claude;
    let (main, main_task) = serve(Router::new().route("/v1/messages", post(|Json(body): Json<Value>| async move {
        Json(json!({
            "id":"msg_main","type":"message","model":body["model"],"content":[],
            "role":"assistant","stop_reason":"end_turn","usage":{"input_tokens":3,"output_tokens":2}
        }))
    }))).await;
    let hits = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (low, low_task) = serve(Router::new().route("/v1/chat/completions", post({
        let hits = hits.clone();
        move |Json(body): Json<Value>| {
            let hits = hits.clone();
            async move {
                assert_eq!(body["messages"][0]["content"], "ping");
                let mut received = hits.lock().unwrap();
                received.push(body["model"].as_str().unwrap().to_owned());
                Json(json!({
                    "id":format!("chatcmpl_{}", received.len()),"model":body["model"],"object":"chat.completion",
                    "choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"low"}}],
                    "usage":{"prompt_tokens":12,"completion_tokens":8,"completion_tokens_details":{"reasoning_tokens":3}}
                }))
            }
        }
    }))).await;
    line(&state, &app, "primary", main, "anthropic", "claude-opus");
    line(&state, &app, "low", low, "openai_chat", "local-default");
    let mut low = state.db.get_provider_by_id("low", &app).unwrap().unwrap();
    low.meta.as_mut().unwrap().zrouter_models = [
        ("*", "@default"),
        ("claude-3-5-haiku*", "deepseek-chat"),
        ("claude-3-5-haiku-unique", "local-exact"),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_owned(), value.to_owned()))
    .collect();
    let price = |n: &str| {
        Some(crate::route_desktop::billing::LinePricing {
            input: n.into(),
            output: n.into(),
            cache_read: "0".into(),
            cache_creation: "0".into(),
            reasoning: None,
            usd_rate: "1".into(),
        })
    };
    let mut primary = state
        .db
        .get_provider_by_id("primary", &app)
        .unwrap()
        .unwrap();
    primary.meta.as_mut().unwrap().zrouter_pricing = price("10");
    state.db.save_provider(&app, &primary).unwrap();
    low.meta.as_mut().unwrap().zrouter_pricing = price("1");
    state.db.save_provider(&app, &low).unwrap();
    state
        .db
        .set_setting("zrouter.primary.claude", "primary")
        .unwrap();
    state
        .db
        .set_setting(
            "zrouter.split.claude",
            r#"{"enabled":true,"rules":{"*haiku*":"low","*mini*":"low"}}"#,
        )
        .unwrap();
    attach(&state, &app, "primary").await.unwrap();
    let url = route_url(&state, "/v1/messages").await;
    let http = http();
    for model in [
        "claude-3-5-haiku-unique",
        "claude-3-5-haiku-20241022",
        "aux-mini",
        "claude-opus",
    ] {
        let response = http.post(&url).header("x-api-key","PROXY_MANAGED").json(&json!({
            "model":model,"max_tokens":32,"stream":false,"messages":[{"role":"user","content":"ping"}],
        })).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = response.json().await.unwrap();
        if model != "claude-opus" {
            assert_eq!(body["content"][0]["text"], "low");
        } else {
            assert_eq!(body["id"], "msg_main");
        }
    }
    assert_eq!(
        &*hits.lock().unwrap(),
        &["local-exact", "deepseek-chat", "local-default"]
    );
    assert!(state
        .proxy_service
        .get_status()
        .await
        .unwrap()
        .active_targets
        .iter()
        .any(|row| row.provider_id == "primary"));
    let logs = monitor::query_logs(&state.db, monitor::Filters::default()).unwrap();
    let rows = logs["rows"].as_array().unwrap();
    assert!(rows
        .iter()
        .any(|row| row["requestModel"] == "claude-3-5-haiku-20241022"
            && row["model"] == "deepseek-chat"
            && row["reasoning"] == 3));
    assert!(rows.iter().any(|row| row["event"] == "split"));
    use super::super::diagnostics;
    let id = rows
        .iter()
        .find(|row| row["requestModel"] == "claude-opus")
        .unwrap()["eventId"]
        .as_str()
        .unwrap()
        .to_string();
    let packet = diagnostics::z_packet(id.clone(), "claude".into(), "primary".into()).unwrap();
    assert!(packet["response"].as_str().unwrap().contains("msg_main"));
    let result = diagnostics::replay(
        None,
        &state,
        id,
        "claude".into(),
        "primary".into(),
        "low".into(),
        "manual-model".into(),
    )
    .await
    .unwrap();
    assert_eq!(result["status"], 200, "{result}");
    assert!(result["elapsedMs"].as_u64().is_some(), "{result}");
    assert_eq!(hits.lock().unwrap().last().unwrap(), "manual-model");
    assert_eq!(
        super::super::control::preferred_primary(&state.db, &app).as_deref(),
        Some("primary")
    );
    let filters = serde_json::from_value(json!({"trend":true})).unwrap();
    let usage = monitor::query_logs(&state.db, filters).unwrap();
    assert_eq!(usage["quality"].as_array().unwrap().len(), 2);
    assert_eq!(usage["savings"]["splitCount"], 3);
    assert!((usage["savings"]["split"].as_f64().unwrap() - 0.00054).abs() < 1e-8);
    restore_and_stop(&state).await.unwrap();
    main_task.abort();
    low_task.abort();
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial]
async fn gemini_model_in_url_is_split_and_rewritten_and_usage_includes_thoughts() {
    let _home = crate::test_support::TempUserHome::new();
    crate::settings::reload_settings().unwrap();
    let state = desktop_state().await;
    let app = AppType::Gemini;
    let (upstream, task) = serve(Router::new().route(
        "/v1beta/models/served-flash:generateContent",
        post(|| async { Json(json!({
            "responseId":"gemini-mapped","modelVersion":"served-flash",
            "candidates":[{"finishReason":"STOP","content":{"parts":[{"text":"OK"}]}}],
            "usageMetadata":{"promptTokenCount":100,"cachedContentTokenCount":40,
                "toolUsePromptTokenCount":3,"candidatesTokenCount":10,"thoughtsTokenCount":22,"totalTokenCount":135},
        })) }),
    )).await;
    line(
        &state,
        &app,
        "primary",
        "http://127.0.0.1:1".into(),
        "gemini_native",
        "gemini-pro",
    );
    line(
        &state,
        &app,
        "low",
        upstream,
        "gemini_native",
        "served-flash",
    );
    let mut low = state.db.get_provider_by_id("low", &app).unwrap().unwrap();
    low.meta
        .as_mut()
        .unwrap()
        .zrouter_models
        .insert("*flash*".into(), "@default".into());
    state.db.save_provider(&app, &low).unwrap();
    state
        .db
        .set_setting("zrouter.primary.gemini", "primary")
        .unwrap();
    state
        .db
        .set_setting(
            "zrouter.split.gemini",
            r#"{"enabled":true,"rules":{"*flash*":"low"}}"#,
        )
        .unwrap();
    attach(&state, &app, "primary").await.unwrap();
    let http = http();
    let url = route_url(&state, "/v1beta/models/gemini-light-flash:generateContent").await;
    let response = http
        .post(url)
        .header("x-goog-api-key", "PROXY_MANAGED")
        .json(&json!({"contents":[{"parts":[{"text":"ping"}]}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let logs = monitor::query_logs(&state.db, monitor::Filters::default()).unwrap();
    let rows = logs["rows"].as_array().unwrap();
    assert!(
        rows.iter()
            .any(|row| row["requestModel"] == "gemini-light-flash"
                && row["model"] == "served-flash"
                && row["input"] == 63
                && row["output"] == 32
                && row["cacheRead"] == 40
                && row["reasoning"] == 22),
        "{logs}"
    );
    restore_and_stop(&state).await.unwrap();
    task.abort();
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial]
async fn codex_balance_error_reaches_client_and_log_without_credentials() {
    let _home = crate::test_support::TempUserHome::new();
    crate::settings::reload_settings().unwrap();
    let state = desktop_state().await;
    let app = AppType::Codex;
    let (upstream, task) = serve(Router::new().route(
        "/v1/responses",
        post(|| async {
            (
                StatusCode::FORBIDDEN,
                Json(json!({"error":{
                    "type":"billing_error", "message":"insufficient balance for fixture-key"
                }})),
            )
        }),
    ))
    .await;
    line(
        &state,
        &app,
        "fixture-primary",
        upstream,
        "openai_responses",
        "fixture-codex-model",
    );
    attach(&state, &app, "fixture-primary").await.unwrap();
    let response = http()
        .post(route_url(&state, "/v1/responses").await)
        .bearer_auth("PROXY_MANAGED")
        .json(&json!({"model":"fixture-codex-model","input":"ping","stream":true}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let body: Value = response.json().await.unwrap();
    let message = body["error"]["message"].as_str().unwrap();
    for item in [
        "Zrouter",
        "线路余额不足",
        "fixture-primary",
        "fixture-codex-model",
        "HTTP 403",
        "insufficient balance",
    ] {
        assert!(message.contains(item), "{message}");
    }
    assert!(!message.contains("CC Switch"));
    assert!(!body.to_string().contains("fixture-key"));
    assert_eq!(body["error"]["type"], "billing_error");
    assert_eq!(body["error"]["upstream_status"], 403);
    let logs = monitor::query_logs(&state.db, monitor::Filters::default()).unwrap();
    assert_eq!(logs["rows"][0]["insufficientBalance"], true);
    assert!(!logs.to_string().contains("fixture-key"));
    let stored: String = state
        .db
        .conn
        .lock()
        .unwrap()
        .query_row(
            "SELECT error_message FROM proxy_request_logs WHERE status_code=403",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(stored.contains("insufficient balance"));
    assert!(!stored.contains("fixture-key"));
    restore_and_stop(&state).await.unwrap();
    task.abort();
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial]
async fn settled_stream_cost_uses_request_rates_and_blocks_after_log_clear() {
    let _home = crate::test_support::TempUserHome::new();
    crate::settings::reload_settings().unwrap();
    let state = desktop_state().await;
    let app = AppType::Codex;
    let hits = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(tokio::sync::Notify::new());
    let finish = Arc::new(tokio::sync::Notify::new());
    let (upstream, task) = serve(Router::new().route(
        "/v1/responses",
        post({
            let hits = hits.clone();
            let entered = entered.clone();
            let finish = finish.clone();
            move |Json(body): Json<Value>| {
                let index = hits.fetch_add(1, Ordering::SeqCst) + 1;
                let entered = entered.clone();
                let finish = finish.clone();
                async move {
                    if index == 1 {
                        entered.notify_one();
                        finish.notified().await;
                    }
                    let response = responses(
                        &body["model"],
                        "budget",
                        index,
                        json!({
                            "input_tokens":1000,"output_tokens":400,
                            "input_tokens_details":{"cached_tokens":100,"cache_write_tokens":50},
                            "output_tokens_details":{"reasoning_tokens":70}
                        }),
                    );
                    let event = json!({"type":"response.completed", "response":response});
                    (
                        [("content-type", "text/event-stream")],
                        format!("event: response.completed\ndata: {event}\n\n"),
                    )
                }
            }
        }),
    ))
    .await;
    line(
        &state,
        &app,
        "primary",
        upstream,
        "openai_responses",
        "upstream-model",
    );
    let mut provider = state
        .db
        .get_provider_by_id("primary", &app)
        .unwrap()
        .unwrap();
    provider.meta.as_mut().unwrap().zrouter_pricing =
        Some(crate::route_desktop::billing::LinePricing {
            input: "1000".into(),
            output: "2000".into(),
            cache_read: "100".into(),
            cache_creation: "1500".into(),
            reasoning: Some("3000".into()),
            usd_rate: "0.5".into(),
        });
    state.db.save_provider(&app, &provider).unwrap();
    state
        .db
        .set_setting(
            "zrouter.budget",
            r#"{"dailyUsd":"0.9025","requestsPerMinute":60}"#,
        )
        .unwrap();
    attach(&state, &app, "primary").await.unwrap();
    let http = http();
    let url = route_url(&state, "/v1/responses").await;
    let first = tokio::spawn({
        let http = http.clone();
        let url = url.clone();
        async move {
            let response = http
                .post(url)
                .bearer_auth("PROXY_MANAGED")
                .json(&json!({"model":"upstream-model","input":"ping","stream":true}))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert!(response
                .text()
                .await
                .unwrap()
                .contains("response.completed"));
        }
    });
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();
    provider.meta.as_mut().unwrap().zrouter_pricing = None;
    state.db.save_provider(&app, &provider).unwrap();
    finish.notify_one();
    first.await.unwrap();
    let logs = monitor::query_logs(&state.db, monitor::Filters::default()).unwrap();
    let row = &logs["rows"][0];
    let amount = row["cost"]
        .as_str()
        .unwrap()
        .parse::<rust_decimal::Decimal>()
        .unwrap();
    assert_eq!(amount, rust_decimal::Decimal::new(9025, 4));
    let summary = monitor::query_logs(
        &state.db,
        serde_json::from_value(json!({"trend":true})).unwrap(),
    )
    .unwrap();
    assert_eq!(summary["savings"]["cacheCount"], 1);
    assert!((summary["savings"]["cache"].as_f64().unwrap() - 0.0325).abs() < 1e-8);
    let packet = super::super::diagnostics::z_packet(
        row["eventId"].as_str().unwrap().into(),
        "codex".into(),
        row["providerId"].as_str().unwrap().into(),
    )
    .unwrap();
    assert!(packet["response"]
        .as_str()
        .unwrap()
        .contains("response.completed"));
    assert_eq!(
        (
            row["input"].as_u64(),
            row["cacheRead"].as_u64(),
            row["cacheCreation"].as_u64(),
            row["reasoning"].as_u64()
        ),
        (Some(850), Some(100), Some(50), Some(70))
    );
    monitor::clear_logs(&state.db).unwrap();
    let blocked = send_codex(&http, &url).await;
    assert_eq!(blocked.status(), StatusCode::TOO_MANY_REQUESTS);
    assert!(
        blocked.headers()["retry-after"]
            .to_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            > 0
    );
    let reason: Value = blocked.json().await.unwrap();
    assert_eq!(reason["error"]["code"], "zrouter_daily_budget");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    let status =
        serde_json::to_value(crate::route_desktop::budget::status(&state.db).unwrap()).unwrap();
    assert_eq!(status["spentUsd"], "0.9025");
    restore_and_stop(&state).await.unwrap();
    task.abort();
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial]
async fn simultaneous_coding_requests_obey_the_local_rolling_minute_limit() {
    let _home = crate::test_support::TempUserHome::new();
    crate::settings::reload_settings().unwrap();
    let state = desktop_state().await;
    let app = AppType::Codex;
    let hits = Arc::new(AtomicUsize::new(0));
    let (upstream, task) = serve(Router::new().route(
        "/v1/responses",
        post({
            let hits = hits.clone();
            move |Json(body): Json<Value>| {
                let index = hits.fetch_add(1, Ordering::SeqCst) + 1;
                async move {
                    Json(responses(
                        &body["model"],
                        "limit",
                        index,
                        json!({"input_tokens":4,"output_tokens":3}),
                    ))
                }
            }
        }),
    ))
    .await;
    line(
        &state,
        &app,
        "primary",
        upstream,
        "openai_responses",
        "upstream-model",
    );
    state
        .db
        .set_setting("zrouter.budget", r#"{"requestsPerMinute":3}"#)
        .unwrap();
    attach(&state, &app, "primary").await.unwrap();
    let http = http();
    let url = route_url(&state, "/v1/responses").await;
    let replies = futures::future::join_all((0..10).map(|_| send_codex(&http, &url))).await;
    let mut blocked = 0;
    for reply in replies {
        match reply.status() {
            StatusCode::OK => {}
            StatusCode::TOO_MANY_REQUESTS => {
                assert_eq!(
                    reply.json::<Value>().await.unwrap()["error"]["code"],
                    "zrouter_request_rate"
                );
                blocked += 1;
            }
            unexpected => panic!("unexpected status {unexpected}"),
        }
    }
    assert_eq!(blocked, 7);
    assert_eq!(hits.load(Ordering::SeqCst), 3);
    restore_and_stop(&state).await.unwrap();
    task.abort();
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial]
async fn single_route_cooldown_reports_cause_and_allows_only_targeted_recovery() {
    let _home = crate::test_support::TempUserHome::new();
    crate::settings::reload_settings().unwrap();
    let state = desktop_state().await;
    let app = AppType::Codex;
    let hits = Arc::new(AtomicUsize::new(0));
    let status = Arc::new(AtomicUsize::new(502));
    let (upstream, server) = serve(Router::new().route(
        "/v1/responses",
        post({
            let hits = hits.clone();
            let status = status.clone();
            move |Json(body): Json<Value>| {
                let hits = hits.clone();
                let status = status.clone();
                async move {
                    let index = hits.fetch_add(1, Ordering::SeqCst) + 1;
                    assert_eq!(body["model"], "upstream-model");
                    (
                        StatusCode::from_u16(status.load(Ordering::SeqCst) as u16).unwrap(),
                        Json(responses(
                            &body["model"],
                            "primary",
                            index,
                            json!({"input_tokens":4,"output_tokens":3}),
                        )),
                    )
                }
            }
        }),
    ))
    .await;
    line(
        &state,
        &app,
        "fixture-primary",
        upstream,
        "openai_responses",
        "upstream-model",
    );
    let mut config = state.db.get_proxy_config_for_app(&app).await.unwrap();
    let mut prefs = control::Preferences::default();
    config.auto_failover_enabled = false;
    prefs.apply_circuit(&mut config);
    state
        .db
        .update_proxy_config_for_app(config.clone())
        .await
        .unwrap();
    state
        .db
        .set_setting("zrouter.primary.codex", "fixture-primary")
        .unwrap();
    attach(&state, &app, "fixture-primary").await.unwrap();
    let router = state.proxy_service.provider_router().await.unwrap();
    let url = route_url(&state, "/v1/responses").await;
    let http = http();
    for _ in 0..3 {
        assert_eq!(send_codex(&http, &url).await.status(), 502);
    }
    let refusal = send_codex(&http, &url).await;
    assert_eq!(refusal.status(), 503);
    let message = refusal.text().await.unwrap();
    for expected in [
        "fixture-primary",
        "连续失败 3 次",
        "最近 HTTP 502",
        "剩余冷却",
        "自动故障转移未开启",
    ] {
        assert!(message.contains(expected), "{message}");
    }
    assert_eq!(hits.load(Ordering::SeqCst), 3);
    assert!(monitor::check_primary(&state, &app, Some("backup"))
        .await
        .is_err());
    let permit = router.reserve_cooldown_probe(&app, "fixture-primary").await.unwrap();
    assert!(monitor::check_primary(&state, &app, Some("fixture-primary"))
        .await
        .unwrap()
        .is_none());
    drop(permit);
    assert!(monitor::check_primary(&state, &app, Some("fixture-primary"))
        .await
        .unwrap()
        .is_some());
    assert_eq!(
        router.circuits(&app).await["fixture-primary"].state,
        CircuitState::Open
    );
    status.store(200, Ordering::SeqCst);
    assert!(monitor::check_primary(&state, &app, Some("fixture-primary"))
        .await
        .unwrap()
        .is_some());
    assert_eq!(
        router.circuits(&app).await["fixture-primary"].state,
        CircuitState::Closed
    );
    assert_eq!(send_codex(&http, &url).await.status(), 200);
    status.store(502, Ordering::SeqCst);
    for _ in 0..3 {
        assert_eq!(send_codex(&http, &url).await.status(), 502);
    }
    state
        .db
        .set_setting("zrouter.desktop", r#"{"probeInterval":5}"#)
        .unwrap();
    assert!(monitor::recover_primary(&state, &app)
        .await
        .unwrap()
        .is_none());
    tokio::time::sleep(Duration::from_millis(5050)).await;
    status.store(200, Ordering::SeqCst);
    assert!(monitor::recover_primary(&state, &app)
        .await
        .unwrap()
        .is_some());
    assert_eq!(
        router.circuits(&app).await["fixture-primary"].state,
        CircuitState::Closed
    );
    status.store(502, Ordering::SeqCst);
    for _ in 0..3 {
        assert_eq!(send_codex(&http, &url).await.status(), 502);
    }
    prefs.single_line_breaker = false;
    prefs.apply_circuit(&mut config);
    router.update_app_configs(&app, (&config).into()).await;
    for _ in 0..5 {
        assert_eq!(send_codex(&http, &url).await.status(), 502);
    }
    assert_eq!(
        router.circuits(&app).await["fixture-primary"].state,
        CircuitState::Closed
    );
    config.auto_failover_enabled = true;
    prefs.apply_circuit(&mut config);
    assert_eq!(config.circuit_failure_threshold, 3);
    assert_eq!(
        control::preferred_primary(&state.db, &app).as_deref(),
        Some("fixture-primary")
    );
    restore_and_stop(&state).await.unwrap();
    server.abort();
}
