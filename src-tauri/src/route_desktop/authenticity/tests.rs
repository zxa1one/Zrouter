use super::*;
use axum::{
    extract::{OriginalUri, State as AxumState},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};
use std::{collections::BTreeMap, sync::Arc};
use tokio::{sync::Notify, task::JoinHandle};

const KEY: &str = "fixture-ZK:model/+proof-secret9";
const MODEL: &str = "gpt-5";
const SEED: [u8; 16] = [
    13, 21, 34, 55, 89, 11, 22, 33, 17, 29, 51, 21, 34, 8, 93, 95,
];

#[derive(Clone, Copy)]
enum ErrorBody {
    JsonError,
    JsonMessage,
    Sse,
    Text,
}

#[derive(Clone)]
enum Mode {
    Good,
    ForgedUsage,
    Gateway,
    RecoverRateLimit,
    TokenOutlier { recurring: bool },
    CrossVendor,
    Downgrade,
    Outage(u16),
    Forbidden(ErrorBody, String),
    RejectLogprobs(u16),
    Redirect(String),
    SplitKey,
    Stall,
    Claude,
    Gemini,
}

struct Mock {
    mode: Mode,
    prompts: BTreeMap<String, (&'static str, Option<Value>)>,
    hits: Mutex<Vec<String>>,
    mixed_hits: std::sync::atomic::AtomicUsize,
    started: Notify,
    attempts: Mutex<Vec<(std::time::Instant, Value)>>,
}

impl Mock {
    async fn serve(mode: Mode) -> (Arc<Self>, String, JoinHandle<()>) {
        let prompts = probes::tokenizer()
            .into_iter()
            .chain(probes::identities(&SEED))
            .chain(probes::abilities(&SEED))
            .map(|p| (p.prompt, (p.id, p.expected)))
            .collect();
        let mock = Arc::new(Self {
            mode,
            prompts,
            hits: Mutex::new(vec![]),
            mixed_hits: Default::default(),
            started: Notify::new(),
            attempts: Mutex::new(vec![]),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let router = Router::new()
            .fallback(post(handle))
            .with_state(mock.clone());
        let handle = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        (mock, format!("http://{addr}"), handle)
    }

    fn hits(&self) -> usize {
        self.hits.lock().unwrap().len()
    }
}

fn reference(family: Family) -> &'static assessment::Reference {
    assessment::REFERENCES
        .iter()
        .find(|r| r.family == family)
        .unwrap()
}

fn last_prompt(body: &Value) -> &str {
    body["input"]
        .as_array()
        .and_then(|input| input.last()?["content"][0]["text"].as_str())
        .or_else(|| body["messages"].as_array()?.last()?["content"].as_str())
        .or_else(|| body["contents"].as_array()?.last()?["parts"][0]["text"].as_str())
        .unwrap_or_default()
}

fn named_stream(frames: Vec<(&str, Value)>) -> Response {
    let body = frames
        .into_iter()
        .map(|(event, data)| format!("event: {event}\r\ndata: {data}\r\n\r\n"))
        .collect::<String>();
    ([("content-type", "text/event-stream; charset=utf-8")], body).into_response()
}

fn chat_text(text: &str, model: &str, input: u64, reasoning: u64, probabilities: bool) -> Value {
    let mut payload = json!({
        "object":"chat.completion", "id":"chatcmpl-zrouter", "model":model,
        "system_fingerprint":"fp_mock","service_tier":"default",
        "usage":{"prompt_tokens":input,"completion_tokens":reasoning+25,"completion_tokens_details":{"reasoning_tokens":reasoning}},
        "choices":[{"index":0,"message":{"content":text},"finish_reason":"stop"}]
    });
    if probabilities {
        payload["choices"][0]["logprobs"] = json!({"content":[{"token":"orange", "logprob":-0.4,
            "top_logprobs":[{"token":"orange","logprob":-0.4},{"token":"gold","logprob":-1.8}]}]});
    }
    payload
}

fn stream(frames: Vec<Value>) -> Response {
    let mut body = frames
        .into_iter()
        .map(|v| format!("data: {v}\r\n\r\n"))
        .collect::<String>();
    body.push_str("data: [DONE]\r\n\r\n");
    ([("content-type", "text/event-stream; charset=utf-8")], body).into_response()
}

async fn handle(
    AxumState(mock): AxumState<Arc<Mock>>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let path = uri.path();
    let gemini = path.contains("/models/");
    let anthropic = path.ends_with("/messages");
    let responses = path.ends_with("/responses");
    assert_eq!(headers.contains_key("authorization"), !gemini && !anthropic);
    assert_eq!(headers.contains_key("x-api-key"), anthropic);
    assert_eq!(headers.contains_key("x-goog-api-key"), gemini);
    match (gemini, anthropic) {
        (true, _) => assert_eq!(headers.get("x-goog-api-key").unwrap(), KEY),
        (_, true) => {
            assert_eq!(headers.get("x-api-key").unwrap(), KEY);
            assert_eq!(headers.get("anthropic-version").unwrap(), "2023-06-01");
        }
        _ => assert_eq!(
            headers.get("authorization").unwrap().to_str().unwrap(),
            format!("Bearer {KEY}")
        ),
    }
    if responses {
        assert!(headers["user-agent"]
            .to_str()
            .unwrap()
            .starts_with("Zrouter/"));
        assert_eq!(headers["accept"], "text/event-stream");
        assert_eq!(body["stream"], true);
        assert_eq!(body["store"], false);
        assert!(body.get("max_output_tokens").is_none() || matches!(body["max_output_tokens"].as_u64(), Some(20 | 32)));
        assert!(body.get("logprobs").is_none());
        let messages = body["input"].as_array().unwrap();
        assert!(!messages.is_empty());
        for message in messages {
            assert_eq!(message["type"], "message");
            let part = &message["content"][0];
            let kind = if message["role"] == "assistant" {
                "output_text"
            } else {
                "input_text"
            };
            assert_eq!(part["type"], kind);
            assert!(part["text"].is_string());
        }
    }
    mock.hits.lock().unwrap().push(path.to_owned());
    mock.started.notify_one();
    match &mock.mode {
        Mode::Forbidden(format, message) => {
            let mut reply = match format {
                ErrorBody::JsonError => Json(json!({"error":{"message":message}})).into_response(),
                ErrorBody::JsonMessage => Json(json!({"message":message})).into_response(),
                ErrorBody::Sse => named_stream(vec![(
                    "response.failed",
                    json!({
                        "response":{"id":"resp_refused","error":{"message":message}}
                    }),
                )]),
                ErrorBody::Text => message.clone().into_response(),
            };
            *reply.status_mut() = StatusCode::FORBIDDEN;
            return reply;
        }
        Mode::Outage(status) => {
            let encoded: String = url::form_urlencoded::byte_serialize(KEY.as_bytes()).collect();
            return (StatusCode::from_u16(*status).unwrap(), Json(json!({
                "error":{"type":"rate_limit_error","code":"fixture","param":null,
                    "message":format!("Bearer {KEY} ENCODED {encoded} BASE64 {}", STANDARD.encode(KEY))},
                "debug":{"x-api-key":KEY, "password":"also-private", "keyFromElsewhere":"sk-notourkey-abc789"}
            }))).into_response();
        }
        Mode::RecoverRateLimit => {
            let attempt = {
                let mut attempts = mock.attempts.lock().unwrap();
                attempts.push((std::time::Instant::now(), body.clone()));
                attempts.len()
            };
            if attempt == 1 {
                return (StatusCode::TOO_MANY_REQUESTS, "rate limit").into_response();
            }
            if attempt == 2 {
                return named_stream(vec![("response.failed", json!({
                    "response": {"error": {"message": "Concurrency limit exceeded"}}
                }))]);
            }
        }
        Mode::Redirect(url) => {
            return (StatusCode::TEMPORARY_REDIRECT, [("location", url)]).into_response()
        }
        Mode::Stall => return std::future::pending().await,
        Mode::RejectLogprobs(status) if body["top_logprobs"] == 2 => {
            return (StatusCode::from_u16(*status).unwrap(), Json(json!({
                "error": {"message":"This route does not support top_logprobs.","type":"invalid_request_error","param":"top_logprobs"}
            }))).into_response();
        }
        Mode::CrossVendor
            if anthropic && body["thinking"].is_object() && body["stream"] == true =>
        {
            return (StatusCode::BAD_REQUEST,Json(json!({"error":{"message":"Only OpenAI compatible","type":"invalid_request_error","param":"thinking","code":null}}))).into_response();
        }
        _ => {}
    }

    let cap = body["max_output_tokens"].as_u64()
        .or_else(|| body["max_tokens"].as_u64())
        .or_else(|| body["max_completion_tokens"].as_u64())
        .or_else(|| body["generationConfig"]["maxOutputTokens"].as_u64());
    let boundary = if responses { matches!(cap, Some(20 | 32)) } else { matches!(cap, Some(12 | 24)) };
    if let Some(cap) = cap.filter(|_| boundary) {
        if !matches!(&mock.mode, Mode::ForgedUsage | Mode::Gateway) {
            if responses {
                return named_stream(vec![
                    ("response.output_text.delta", json!({"delta": &probes::BOUNDARY_TEXT[..cap as usize]})),
                    ("response.incomplete", json!({"response":{"object":"response","id":"resp_mock","model":body["model"],"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"usage":{"output_tokens":cap}}})),
                ]);
            }
            return (StatusCode::UNPROCESSABLE_ENTITY, Json(json!({"error":{"message":"Output cap unavailable"}}))).into_response();
        }
    }
    let prompt = last_prompt(&body);
    let (probe, expected) = mock
        .prompts
        .get(prompt)
        .map(|(id, v)| (*id, v.as_ref()))
        .unwrap_or(("", None));
    let claude = matches!(&mock.mode, Mode::Claude);
    let google = matches!(&mock.mode, Mode::Gemini);
    let family = if claude {
        Family::Claude
    } else if google {
        Family::Gemini
    } else {
        Family::OpenAi
    };
    let reference = reference(family);
    let mut input = 117
        + ["token-en", "token-zh", "token-mixed", "token-code"]
            .iter()
            .position(|id| *id == probe)
            .map_or(0, |i| reference.vector[i] as u64);
    let mut cached = 0;
    if matches!(&mock.mode, Mode::Gateway) {
        input += 18_644 - 117;
        cached = 18_432;
    }
    if let Mode::TokenOutlier { recurring } = &mock.mode {
        if probe == "token-mixed" {
            let shot = mock.mixed_hits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let injected = *recurring || shot == 0;
            input += if injected { 1800 } else { 0 };
            cached = if injected { 48 } else { 12 };
        }
    }
    let effort = body["reasoning"]["effort"]
        .as_str()
        .or_else(|| body["reasoning_effort"].as_str())
        .unwrap_or_default();
    let reasoning = if effort.is_empty() {
        0
    } else if matches!(&mock.mode, Mode::Downgrade) {
        if effort == "high" {
            19
        } else {
            18
        }
    } else if effort == "high" {
        800
    } else {
        80
    };
    let model = if matches!(&mock.mode, Mode::CrossVendor) {
        "gpt-4o"
    } else {
        body["model"].as_str().unwrap_or("gemini-2.5-pro")
    };
    let signed = STANDARD.encode(b"fixture-signature-with-opaque-bytes");
    if claude && body["thinking"].is_object() && body["stream"] == true {
        return stream(vec![
            json!({"type":"message_start","message":{"id":"msg_mock","type":"message","model":model,"usage":{"input_tokens":input,"output_tokens":0}}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"","signature":""}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"opaque sample"}}),
            json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":signed}}),
            json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":4}}),
            json!({"type":"message_stop"}),
        ]);
    }
    if google && body["tools"].is_array() {
        return stream(vec![json!({
            "modelVersion":model,"responseId":"gemini_mock",
            "candidates":[{"content":{"parts":[{"functionCall":{"name":"record_marker","args":{"marker":"ivory-17"}},"thoughtSignature":signed}]},"finishReason":"STOP"}],
            "usageMetadata":{"promptTokenCount":input,"candidatesTokenCount":9}
        })]);
    }
    let text = if effort == "high" && matches!(&mock.mode, Mode::Downgrade) {
        r#"{"x": -1, "check": -1}"#.to_owned()
    } else if let Some(answer) = expected {
        answer
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| answer.to_string())
    } else if probe == "identity-boundary" {
        "Checklist: Report the loss. Contact badge administration.".into()
    } else {
        "OK".into()
    };
    if responses {
        let mut frames = vec![(
            "response.created",
            json!({"response":{"object":"response","id":"resp_mock","status":"in_progress","model":model}}),
        )];
        let literal = probes::STREAM_TEXT;
        let output_tokens = if boundary {
            let text = if matches!(&mock.mode, Mode::Gateway) { probes::BOUNDARY_TEXT } else { "OK" };
            frames.push(("response.output_text.delta", json!({"delta":text})));
            65
        } else if prompt.contains(literal) {
            frames.extend(
                [&literal[..8], &literal[8..23], &literal[23..]]
                    .into_iter()
                    .map(|part| ("response.output_text.delta", json!({"delta":part}))),
            );
            reference.stream_tokens.unwrap_or(25)
        } else {
            let mut delta = json!({"delta":text});
            if body["top_logprobs"] == 2 {
                assert_eq!(body["include"], json!(["message.output_text.logprobs"]));
                delta["logprobs"] =
                    chat_text("", model, 0, 0, true)["choices"][0]["logprobs"]["content"].clone();
            }
            frames.push(("response.output_text.delta", delta));
            reasoning + 20
        };
        frames.push(("response.completed",json!({"response":{"object":"response","id":"resp_mock","model":model,"status":"completed","service_tier":"default",
            "usage":{"input_tokens":input,"input_tokens_details":{"cached_tokens":cached},"output_tokens":output_tokens,"output_tokens_details":{"reasoning_tokens":reasoning}}}})));
        return named_stream(frames);
    }
    if body["stream"] == true || uri.query() == Some("alt=sse") {
        let parts = if matches!(&mock.mode, Mode::SplitKey) {
            vec![&KEY[..12], &KEY[12..]]
        } else {
            let text = probes::STREAM_TEXT;
            vec![&text[..8], &text[8..23], &text[23..]]
        };
        let visible = reference.stream_tokens.unwrap_or(25);
        return if claude {
            stream(std::iter::once(json!({"type":"message_start","message":{"id":"msg_mock","type":"message","model":model,"usage":{"input_tokens":input}}}))
                .chain(parts.iter().map(|part| json!({"type":"content_block_delta","delta":{"type":"text_delta","text":part}})))
                .chain([json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":visible}}),json!({"type":"message_stop"})]).collect())
        } else if google {
            stream(parts.iter().map(|part| json!({"modelVersion":model,"candidates":[{"content":{"parts":[{"text":part}]}}]}))
                .chain(std::iter::once(json!({"candidates":[{"finishReason":"STOP"}],"usageMetadata":{"candidatesTokenCount":visible}}))).collect())
        } else {
            stream(parts.iter().map(|part| json!({"object":"chat.completion.chunk","id":"chatcmpl-mock","model":model,"choices":[{"delta":{"content":part},"finish_reason":null}]}))
                .chain(std::iter::once(json!({"object":"chat.completion.chunk","choices":[{"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":input,"completion_tokens":visible}}))).collect())
        };
    }
    let value = if claude {
        json!({"type":"message","id":"msg_mock","model":model,"stop_reason":"end_turn",
            "usage":{"input_tokens":input-10,"cache_read_input_tokens":10,"output_tokens":22},
            "content":[{"type":"text","text":text}]})
    } else if google {
        json!({"modelVersion":model,"responseId":"gemini_mock",
            "usageMetadata":{"promptTokenCount":input,"candidatesTokenCount":15,"thoughtsTokenCount":reasoning},
            "candidates":[{"content":{"parts":[{"text":text}]},"finishReason":"STOP"}]})
    } else {
        chat_text(
            &text,
            model,
            input,
            reasoning,
            body["logprobs"] == true && body["top_logprobs"] == 2,
        )
    };
    let mut response = Json(value).into_response();
    if claude {
        response
            .headers_mut()
            .insert("anthropic-version", "2023-06-01".parse().unwrap());
    }
    response
}

fn line(url: String, format: &str, model: &str) -> Line {
    Line {
        id: None,
        name: "Proof Fixture".into(),
        endpoint: url,
        format: format.into(),
        model: model.into(),
        models: vec![],
        auth: "key".into(),
        timeout: Some(5),
        mappings: Default::default(),
        pricing: None,
        balance: None,
        priority: None,
        backup: false,
        key: KEY.into(),
    }
}

async fn task(line: Line, declared: &str, baseline: Option<&Fingerprint>) -> Report {
    let target = Target::new(line, None).unwrap();
    run_target(&target, "codex", declared, baseline).await
}

async fn run_target(
    target: &Target,
    app: &str,
    declared: &str,
    baseline: Option<&Fingerprint>,
) -> Report {
    let (_send, receive) = watch::channel(false);
    execute(
        target,
        Task {
            id: Uuid::new_v4(),
            app,
            declared,
            baseline,
            seed: SEED,
            cooldown: Duration::ZERO,
        },
        &Redactor::new(&target.line.key),
        receive,
        |_| {},
    )
    .await
}

#[tokio::test]
async fn aligned_from_real_tokenizer_reference_and_native_responses() {
    let (mock, url, server) = Mock::serve(Mode::Good).await;
    let report = task(
        line(
            format!("{url}/relay/v1/responses"),
            "openai_responses",
            MODEL,
        ),
        MODEL,
        None,
    )
    .await;
    assert_eq!(
        report.conclusion.verdict,
        assessment::Verdict::Aligned,
        "{}",
        report.conclusion.reason
    );
    assert_eq!(
        report.token.measured,
        Some(reference(Family::OpenAi).vector)
    );
    assert_eq!(report.token.base, Some(117));
    assert_eq!(report.conclusion.inferred_family, Some(Family::OpenAi));
    assert_eq!(
        report
            .conclusion
            .candidates
            .iter()
            .map(|f| f.share)
            .sum::<u16>(),
        100
    );
    assert_eq!(
        report
            .protocol
            .iter()
            .find(|f| f.id == "logprobs")
            .unwrap()
            .mark,
        evidence::Mark::Unknown
    );
    assert_eq!(
        report
            .protocol
            .iter()
            .find(|f| f.id == "responses-events")
            .unwrap()
            .mark,
        evidence::Mark::Present
    );
    assert!(report.ability.iter().all(|a| a.passed == Some(true)));
    assert!(report.identity.iter().all(|a| a.passed == Some(true)));
    assert_eq!(assessment::gradient(&report.metrics.effort), Some(true));
    assert!(report
        .stream
        .as_ref()
        .is_some_and(|s| s.chunks == 3 && s.exact_text && s.completed));
    assert_eq!(mock.hits(), 15);
    assert!(mock
        .hits
        .lock()
        .unwrap()
        .iter()
        .all(|path| path == "/relay/v1/responses"));
    let base = &report.exchanges[0];
    assert!(base.sse);
    assert_eq!(base.usage.input, Some(117));
    assert_eq!(
        base.request,
        json!({"model":MODEL,"stream":true,"store":false,
        "input":[{"type":"message","role":"user","content":[{"type":"input_text","text":probes::CORPUS.base}]}]})
    );
    server.abort();
}

#[tokio::test]
async fn same_named_routes_use_exact_client_and_provider_id_and_keep_the_target_on_override() {
    use crate::AppType;

    let db = Database::memory().unwrap();
    let (claude, claude_url, claude_server) = Mock::serve(Mode::Claude).await;
    let (codex, codex_url, codex_server) = Mock::serve(Mode::Good).await;
    let (decoy, decoy_url, decoy_server) = Mock::serve(Mode::Good).await;
    for (app, id, url, format, model) in [
        (
            AppType::Claude,
            "chosen",
            claude_url,
            "anthropic",
            "claude-opus-4-6",
        ),
        (
            AppType::Codex,
            "other",
            decoy_url,
            "openai_chat",
            "gpt-5-mini",
        ),
        (
            AppType::Codex,
            "chosen",
            format!("{codex_url}/relay/v1/responses"),
            "openai_responses",
            "gpt-6.2-sol",
        ),
    ] {
        let mut provider = crate::Provider::with_id(id.into(), "牛来".into(), Value::Null, None);
        let mut configured = line(url, format, model);
        configured.name = "牛来".into();
        configured.apply(&app, &mut provider, KEY).unwrap();
        db.save_provider(&app, &provider).unwrap();
    }

    let mut options: Options = serde_json::from_value(json!({
        "runId": Uuid::new_v4(), "app": "codex", "providerId": "牛来",
        "declaredModel": "gpt-6.2-sol"
    }))
    .unwrap();
    assert!(select_line(&db, &options, &options.declared_model).is_err());
    assert_eq!(claude.hits() + codex.hits() + decoy.hits(), 0);

    options.provider_id = "chosen".into();
    let selected = select_line(&db, &options, &options.declared_model).unwrap();
    let target = Target::new(selected, options.protocol).unwrap();
    let report = run_target(&target, &options.app, &options.declared_model, None).await;
    let base = &report.exchanges[0];
    assert_eq!(report.target.provider_id.as_deref(), Some("chosen"));
    assert_eq!(report.target.line, "牛来");
    assert_eq!(report.target.wire, Wire::Responses);
    assert_eq!(base.auth, Some("Bearer"));
    assert_eq!(base.request["model"], "gpt-6.2-sol");
    assert_eq!(
        base.request_url.as_deref(),
        Some(format!("{codex_url}/relay/v1/responses").as_str())
    );
    assert!(report
        .exchanges
        .iter()
        .all(|reply| reply.wire == Wire::Responses));
    assert_eq!(codex.hits(), report.planned_requests);
    assert_eq!(claude.hits() + decoy.hits(), 0);

    options.protocol = Some(Wire::Chat);
    let selected = select_line(&db, &options, &options.declared_model).unwrap();
    let override_target = Target::new(selected, options.protocol).unwrap();
    let overridden = run_target(
        &override_target,
        &options.app,
        &options.declared_model,
        None,
    )
    .await;
    assert_eq!(overridden.target.provider_id, report.target.provider_id);
    assert_eq!(overridden.target.configured_wire, Wire::Responses);
    assert_eq!(overridden.target.wire, Wire::Chat);
    assert_eq!(overridden.exchanges[0].auth, Some("Bearer"));
    assert_eq!(
        overridden.exchanges[0].request_url.as_deref(),
        Some(format!("{codex_url}/relay/v1/chat/completions").as_str())
    );
    assert_eq!(
        select_line(&db, &options, &options.declared_model)
            .unwrap()
            .format,
        "openai_responses"
    );
    assert_eq!(claude.hits() + decoy.hits(), 0);

    options.app = "claude".into();
    // A claimed OpenAI model must not select an OpenAI API on this route.
    let target = Target::new(
        select_line(&db, &options, &options.declared_model).unwrap(),
        None,
    )
    .unwrap();
    let report = run_target(&target, &options.app, &options.declared_model, None).await;
    assert_eq!(report.target.wire, Wire::Messages);
    assert_eq!(report.exchanges[0].auth, Some("x-api-key"));
    assert_eq!(report.exchanges[0].path.as_deref(), Some("/v1/messages"));
    assert_eq!(report.exchanges[0].request["model"], "claude-opus-4-6");
    assert_eq!(claude.hits(), report.planned_requests);
    assert_eq!(decoy.hits(), 0);

    claude_server.abort();
    codex_server.abort();
    decoy_server.abort();
}

#[tokio::test]
async fn reports_403_with_actual_request_and_redacted_upstream_reason() {
    for format in [
        ErrorBody::JsonError,
        ErrorBody::JsonMessage,
        ErrorBody::Sse,
        ErrorBody::Text,
    ] {
        let detail = format!(
            "该模型未加入线路的授权组：{KEY}\n{}。",
            "请联系线路管理员".repeat(250)
        );
        let (mock, url, server) = Mock::serve(Mode::Forbidden(format, detail.clone())).await;
        let request_url = format!("{url}/relay/v1/responses");
        let configured = line(format!("{url}/relay/v1/"), "openai_responses", MODEL);
        let report = task(configured, MODEL, None).await;
        assert_eq!(mock.hits(), 1);
        assert_eq!(report.exchanges.len(), 1);

        let base = &report.exchanges[0];
        assert_eq!(base.method, "POST");
        assert_eq!(base.request_url.as_deref(), Some(request_url.as_str()));
        assert_eq!(base.auth, Some("Bearer"));
        assert_eq!(base.status, Some(403));
        assert!(!base.optional_rejected);
        let masked = detail.replace(KEY, "[已脱敏]");
        let expected = if matches!(format, ErrorBody::Text) {
            masked.chars().take(300).collect::<String>() + "…"
        } else {
            masked
        };
        assert_eq!(base.error.as_deref(), Some(expected.as_str()));
        assert!(report.logs.iter().any(|log| log
            .message
            .contains(&format!("POST {request_url} · Bearer · HTTP 403"))
            && log.message.contains("该模型未加入线路的授权组")));
        assert!(report.conclusion.reason.contains("HTTP 403"));
        let rendered = serde_json::to_string(&report).unwrap();
        assert!(!rendered.contains(KEY));
        assert!(!rendered.contains("。。"));
        server.abort();
    }
}

#[tokio::test]
async fn reasoning_responses_exempts_logprobs_and_completes_stream_and_ability_probes() {
    for status in [400, 403, 422] {
        let (mock, url, server) = Mock::serve(Mode::RejectLogprobs(status)).await;
        let report = task(line(url, "openai_responses", MODEL), MODEL, None).await;
        assert_eq!(mock.hits(), report.planned_requests);
        assert!(report.exchanges.iter().all(|r| r.request.get("top_logprobs").is_none()));
        assert!(report.protocol.iter().any(|item| item.id == "logprobs"
            && item.mark == evidence::Mark::Unknown
            && item.detail.contains("协议正常豁免")));
        assert!(report
            .stream
            .as_ref()
            .is_some_and(|stream| stream.completed && stream.exact_text));
        assert!(report
            .ability
            .iter()
            .all(|ability| ability.passed == Some(true)));
        assert_eq!(assessment::gradient(&report.metrics.effort), Some(true));
        assert_eq!(report.conclusion.verdict, assessment::Verdict::Aligned);
        server.abort();
    }
}

#[tokio::test]
async fn responses_boundary_uses_distinct_legal_caps_and_incomplete_reason() {
    let (_, url, server) = Mock::serve(Mode::Good).await;
    let report = task(line(url, "openai_responses", MODEL), MODEL, None).await;
    for (id, cap) in [("boundary-20", 20), ("boundary-32", 32)] {
        let request = report.exchanges.iter().find(|row| row.id == id).unwrap();
        assert_eq!(request.request["max_output_tokens"], cap);
        let feature = report.protocol.iter().find(|row| row.id == id).unwrap();
        assert_eq!(feature.mark, evidence::Mark::Present);
        assert!(feature.detail.contains("停止原因 max_output_tokens"));
    }
    assert_eq!(report.conclusion.verdict, assessment::Verdict::Aligned);
    server.abort();
}

#[tokio::test]
async fn rechecks_one_outlying_token_sample_and_keeps_both_raw_usages() {
    let standard = reference(Family::OpenAi).vector;
    for recurring in [false, true] {
        let (mock, url, server) = Mock::serve(Mode::TokenOutlier { recurring }).await;
        let report = task(line(url, "openai_responses", MODEL), MODEL, None).await;
        assert_eq!(mock.hits(), 16);
        assert_eq!(report.planned_requests, 16);
        let recheck = report.token.recheck.unwrap();
        assert_eq!(recheck.first.input_tokens, Some(117 + standard[2] as u64 + 1800));
        assert_eq!(recheck.first.cached_tokens, Some(48));
        assert_eq!(recheck.repeat.input_tokens, Some(117 + standard[2] as u64 + if recurring { 1800 } else { 0 }));
        assert_eq!(recheck.repeat.cached_tokens, Some(if recurring { 48 } else { 12 }));
        if recurring {
            assert!(recheck.outcome == assessment::RecheckOutcome::Repeated);
            assert_eq!(report.token.deviation_percent, None);
            assert_eq!(report.conclusion.verdict, assessment::Verdict::Inconclusive);
        } else {
            assert!(recheck.outcome == assessment::RecheckOutcome::Recovered);
            assert_eq!(report.token.measured, Some(standard));
            assert_eq!(report.token.deviation_percent, Some(0.0));
            assert_eq!(report.conclusion.verdict, assessment::Verdict::Aligned);
        }
        server.abort();
    }
}

#[tokio::test]
async fn exact_token_vector_does_not_override_two_conflicting_output_caps() {
    let (_, url, server) = Mock::serve(Mode::ForgedUsage).await;
    let report = task(line(url, "openai_responses", MODEL), MODEL, None).await;
    assert_eq!(report.token.measured, Some(reference(Family::OpenAi).vector));
    assert_eq!(report.conclusion.verdict, assessment::Verdict::Inconclusive);
    assert_eq!(report.protocol.iter().filter(|r| r.id.starts_with("boundary-") && r.mark == evidence::Mark::Mismatch).count(), 2);
    server.abort();
}

#[tokio::test]
async fn ignored_responses_cap_and_18k_prefix_flag_gateway_without_downgrading_model() {
    let (_, url, server) = Mock::serve(Mode::Gateway).await;
    let report = task(line(url, "openai_responses", MODEL), MODEL, None).await;
    assert_eq!(report.conclusion.verdict, assessment::Verdict::Gateway);
    assert_eq!(report.conclusion.inferred_family, Some(Family::OpenAi));
    assert_eq!(report.token.measured, Some(reference(Family::OpenAi).vector));
    assert_eq!(report.token.base, Some(18_644));
    assert_eq!(report.token.base_cached, Some(18_432));
    assert!(report.token.hidden_prefix);
    assert!(report.ignored_output_cap);
    assert_eq!(report.protocol.iter().filter(|p| p.mark == evidence::Mark::Warning).count(), 2);
    assert_eq!(report.ability.iter().take(3).filter(|p| p.passed == Some(true)).count(), 3);
    server.abort();
}

#[tokio::test]
async fn flags_cross_vendor_usage_and_native_error_shape() {
    let (mock, url, server) = Mock::serve(Mode::CrossVendor).await;
    let report = task(
        line(url, "anthropic", "claude-opus-4-6"),
        "claude-opus-4-6",
        None,
    )
    .await;
    assert_eq!(
        report.conclusion.verdict,
        assessment::Verdict::CrossVendor,
        "{}",
        report.conclusion.reason
    );
    assert_eq!(report.conclusion.inferred_family, Some(Family::OpenAi));
    assert_eq!(
        report.token.measured,
        Some(reference(Family::OpenAi).vector)
    );
    assert!(report
        .protocol
        .iter()
        .any(|f| f.id == "model-id" && f.mark == evidence::Mark::Mismatch));
    assert!(report
        .protocol
        .iter()
        .any(|f| f.id == "claude-signature" && f.detail.contains("上游不支持或拒绝")));
    assert_eq!(mock.hits(), 16);
    server.abort();
}

#[tokio::test]
async fn flags_same_family_downgrade_when_high_grade_and_gradient_are_weak() {
    let (_, url, server) = Mock::serve(Mode::Downgrade).await;
    let report = task(line(url, "openai_chat", MODEL), MODEL, None).await;
    assert_eq!(
        report.conclusion.verdict,
        assessment::Verdict::Downgrade,
        "{}",
        report.conclusion.reason
    );
    assert_eq!(report.conclusion.inferred_family, Some(Family::OpenAi));
    assert_eq!(report.ability[3].passed, Some(false));
    assert_eq!(report.ability[3].reasoning_tokens, Some(19));
    assert_eq!(assessment::gradient(&report.metrics.effort), Some(false));
    let raw = report
        .exchanges
        .iter()
        .filter(|r| matches!(r.id, "ability-low" | "ability-high"))
        .collect::<Vec<_>>();
    assert_eq!(raw[0].request["messages"], raw[1].request["messages"]);
    assert_ne!(
        raw[0].request["reasoning_effort"],
        raw[1].request["reasoning_effort"]
    );
    server.abort();
}

#[tokio::test]
async fn no_failover_on_outage_or_rate_limit_and_export_is_redacted() {
    let db = Database::memory().unwrap();
    let (backup, spare, spare_server) = Mock::serve(Mode::Good).await;
    let app = crate::AppType::Codex;
    let mut settings = db.get_proxy_config_for_app(&app).await.unwrap();
    settings.auto_failover_enabled = true;
    settings.max_retries = 3;
    db.update_proxy_config_for_app(settings).await.unwrap();
    for status in [429, 503] {
        let (configured, url, server) = Mock::serve(Mode::Outage(status)).await;
        for (id, address) in [("chosen", url), ("spare", spare.clone())] {
            let mut provider = crate::Provider::with_id(id.into(), id.into(), Value::Null, None);
            line(address, "openai_chat", MODEL)
                .apply(&app, &mut provider, KEY)
                .unwrap();
            db.save_provider(&app, &provider).unwrap();
        }
        db.set_current_provider(&app, "chosen").unwrap();
        db.add_to_failover_queue(&app, "chosen").unwrap();
        db.add_to_failover_queue(&app, "spare").unwrap();
        let opts = Options {
            run_id: Uuid::new_v4(),
            app: "codex".into(),
            provider_id: "chosen".into(),
            protocol: None,
            declared_model: MODEL.into(),
            request_model: None,
            baseline_id: None,
            record_name: None,
            cooldown_ms: None,
        };
        let report = task(select_line(&db, &opts, MODEL).unwrap(), MODEL, None).await;
        assert_eq!(configured.hits(), if status == 429 { 3 } else { 1 });
        assert_eq!(backup.hits(), 0);
        assert_eq!(report.exchanges[0].status, Some(status));
        assert!(report.policy.bypass_failover);
        assert_eq!(report.policy.retry, 0);
        assert_eq!(report.completed_probes, 1);
        assert_eq!(report.conclusion.verdict, assessment::Verdict::Inconclusive);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("proof.json");
        export(&report, &path).unwrap();
        let bytes = std::fs::read_to_string(path).unwrap();
        let encoded: String = url::form_urlencoded::byte_serialize(KEY.as_bytes()).collect();
        for secret in [
            KEY.to_owned(),
            encoded,
            STANDARD.encode(KEY),
            "also-private".into(),
            "sk-notourkey-abc789".into(),
        ] {
            assert!(!bytes.contains(&secret), "report leaked a test credential");
        }
        assert!(bytes.contains("已脱敏"));
        server.abort();
    }
    let (configured, url, server) = Mock::serve(Mode::RecoverRateLimit).await;
    let mut provider = crate::Provider::with_id("chosen".into(), "chosen".into(), Value::Null, None);
    line(url, "openai_responses", MODEL).apply(&app, &mut provider, KEY).unwrap();
    db.save_provider(&app, &provider).unwrap();
    let opts: Options = serde_json::from_value(json!({
        "runId": Uuid::new_v4(), "app": "codex", "providerId": "chosen",
        "declaredModel": MODEL, "cooldownMs": 20
    })).unwrap();
    let target = Target::new(select_line(&db, &opts, MODEL).unwrap(), None).unwrap();
    let (_send, receive) = watch::channel(false);
    let redact = Redactor::new(KEY);
    let cooldown = Duration::from_millis(opts.cooldown_ms.unwrap());
    let report = execute(
        &target,
        Task { id: opts.run_id, app: "codex", declared: MODEL, baseline: None, seed: SEED, cooldown },
        &redact, receive, |_| {},
    ).await;
    assert_eq!(report.conclusion.verdict, assessment::Verdict::Aligned);
    assert_eq!(report.completed_probes, report.planned_requests);
    assert_eq!(report.exchanges.len(), report.completed_probes + 2);
    assert_eq!(backup.hits(), 0);
    for (row, status) in report.exchanges.iter().zip([429, 200, 200]) {
        assert_eq!(row.id, "token-base");
        assert_eq!(row.status, Some(status));
    }
    assert!(report.exchanges[1].error.as_deref().unwrap().contains("Concurrency limit exceeded"));
    assert_eq!(report.logs.iter().filter(|log| {
        log.done == 0 && log.message.contains("正在退避重试")
    }).count(), 2);
    assert!(save_profile(&db, &report, "Retried baseline".into(), &redact).is_ok());
    let attempts = configured.attempts.lock().unwrap();
    assert_eq!(attempts[0].1, attempts[1].1);
    assert_eq!(attempts[1].1, attempts[2].1);
    assert!(attempts[1].0 - attempts[0].0 >= Duration::from_secs(3));
    assert!(attempts[2].0 - attempts[1].0 >= Duration::from_secs(6));
    assert!(attempts[3..].windows(2).all(|pair| pair[1].0 - pair[0].0 >= cooldown));
    server.abort();
    spare_server.abort();
}

#[tokio::test]
async fn redirects_are_not_followed_and_split_sse_credentials_are_omitted() {
    let (spare, spare_url, spare_server) = Mock::serve(Mode::Good).await;
    let (first, url, first_server) =
        Mock::serve(Mode::Redirect(format!("{spare_url}/v1/chat/completions"))).await;
    let report = task(line(url, "openai_chat", MODEL), MODEL, None).await;
    assert_eq!(first.hits(), 1);
    assert_eq!(spare.hits(), 0);
    assert_eq!(report.exchanges[0].status, Some(307));

    let (_, url, server) = Mock::serve(Mode::SplitKey).await;
    let report = task(line(url, "openai_chat", MODEL), MODEL, None).await;
    let capture = report.exchanges.iter().find(|r| r.id == "stream").unwrap();
    assert_eq!(capture.response["preview"], "流式报文含凭据，已省略。");
    let payload = serde_json::to_string(&report).unwrap();
    assert!(!payload.contains(&KEY[..12]));
    assert!(!payload.contains(&KEY[12..]));
    first_server.abort();
    spare_server.abort();
    server.abort();
}

#[tokio::test]
async fn records_and_compares_claude_fingerprints_and_checks_signatures() {
    let (_, url, server) = Mock::serve(Mode::Claude).await;
    let model = "claude-opus-4-6";
    let first = task(line(url.clone(), "anthropic", model), model, None).await;
    assert_eq!(first.token.base, Some(117));
    assert_eq!(first.conclusion.verdict, assessment::Verdict::Inconclusive);
    assert!(first
        .protocol
        .iter()
        .any(|f| f.id == "claude-signature" && f.mark == evidence::Mark::Present));
    let db = Database::memory().unwrap();
    let profile = save_profile(&db, &first, "Claude 官方基准".into(), &Redactor::new(KEY)).unwrap();
    let rows = library(&db).unwrap();
    assert_eq!(rows[0].id, profile.id);
    let compared = task(line(url, "anthropic", model), model, Some(&rows[0])).await;
    let diff = compared.baseline_diff.as_ref().unwrap();
    assert_eq!(diff.token_deltas, [Some(0); 4]);
    assert_eq!(diff.similarity_percent, Some(100.0));
    assert!(diff.protocol_diffs.is_empty());
    assert_eq!(
        compared.conclusion.verdict,
        assessment::Verdict::Aligned,
        "{}",
        compared.conclusion.reason
    );
    assert!(!db.get_setting(BASELINE_KEY).unwrap().unwrap().contains(KEY));
    server.abort();
}

#[tokio::test]
async fn reads_gemini_candidate_thought_signature_and_native_stream() {
    let (mock, url, server) = Mock::serve(Mode::Gemini).await;
    let model = "gemini-2.5-pro";
    let report = task(
        line(
            format!("{url}/v1beta/models/gemini-ignored:generateContent"),
            "gemini_native",
            model,
        ),
        model,
        None,
    )
    .await;
    assert_eq!(
        report.conclusion.verdict,
        assessment::Verdict::Aligned,
        "{}",
        report.conclusion.reason
    );
    assert!(report
        .protocol
        .iter()
        .any(|f| f.id == "gemini-signature" && f.mark == evidence::Mark::Present));
    assert!(report
        .protocol
        .iter()
        .any(|f| f.id == "gemini-finish" && f.detail == "STOP"));
    assert!(mock
        .hits
        .lock()
        .unwrap()
        .iter()
        .any(|path| path == "/v1beta/models/gemini-2.5-pro:streamGenerateContent"));
    server.abort();
}

#[tokio::test]
async fn stops_a_pending_probe_without_making_another_request() {
    let (mock, url, server) = Mock::serve(Mode::Stall).await;
    let (send, receive) = watch::channel(false);
    let run = tokio::spawn(async move {
        let target = Target::new(line(url, "openai_chat", MODEL), None).unwrap();
        execute(
            &target,
            Task {
                id: Uuid::new_v4(),
                app: "codex",
                declared: MODEL,
                baseline: None,
                seed: SEED,
                cooldown: Duration::ZERO,
            },
            &Redactor::new(KEY),
            receive,
            |_| {},
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), mock.started.notified())
        .await
        .unwrap();
    send.send_replace(true);
    let report = tokio::time::timeout(Duration::from_secs(1), run)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report.conclusion.verdict, assessment::Verdict::Cancelled);
    assert_eq!(mock.hits(), 1);
    server.abort();
}

#[tokio::test]
async fn stops_during_cooldown_or_backoff_without_sending_another_attempt() {
    for (mode, wait_message) in [(Mode::Good, "探针冷却"), (Mode::Outage(429), "正在退避重试")] {
        let (mock, url, server) = Mock::serve(mode).await;
        let target = Target::new(line(url, "openai_responses", MODEL), None).unwrap();
        let (send, receive) = watch::channel(false);
        let report = tokio::time::timeout(Duration::from_secs(2), execute(
            &target,
            Task { id: Uuid::new_v4(), app: "codex", declared: MODEL, baseline: None, seed: SEED, cooldown: Duration::from_millis(DEFAULT_COOLDOWN_MS) },
            &Redactor::new(KEY), receive, |log| {
                if log.message.contains(wait_message) {
                    send.send_replace(true);
                }
            },
        )).await.unwrap();
        assert_eq!(report.conclusion.verdict, assessment::Verdict::Cancelled);
        assert_eq!(mock.hits(), 1);
        server.abort();
    }
}

#[test]
fn exercises_use_dynamic_inputs_and_require_single_unwrapped_json_with_distinct_keys() {
    let first = probes::abilities(&SEED);
    let second = probes::abilities(&[3; 16]);
    for (a, b) in first.iter().zip(&second) {
        assert_ne!(a.prompt, b.prompt);
    }
    assert_eq!(first[2].prompt, first[3].prompt);
    assert_eq!(first[2].expected, first[3].expected);
    let base = probes::strict_json(r#"{"x": 1, "y": 2}"#);
    assert_eq!(base, Some(json!({"x":1,"y":2})));
    assert!(probes::strict_json(r#"{"x":1,"x":1}"#).is_none());
    assert!(probes::strict_json(r#"{"x":1} {"y":2}"#).is_none());
}
