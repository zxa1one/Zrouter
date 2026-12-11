use super::*;
use crate::route_desktop::tests::serve;
use axum::{
    extract::OriginalUri, http::HeaderMap, response::IntoResponse, routing::get, Json, Router,
};
use serde_json::json;

const KEY: &str = "fixture-secret-key";

fn ids(rows: &[FetchedModel]) -> Vec<&str> {
    rows.iter().map(|row| row.id.as_str()).collect()
}

async fn lookup(base: &str, format: &str) -> Result<Vec<FetchedModel>, String> {
    let db = crate::Database::memory().unwrap();
    let listen = db.get_global_proxy_config().await.unwrap();
    fetch(
        &upstream::parse_base_url(base).unwrap(),
        KEY,
        format,
        &listen,
    )
    .await
}

#[test]
fn model_listing_normalizes_versions_and_inference_suffixes() {
    for (base, format, expected) in [
        ("https://example.com/v1", "openai_chat", "/v1/models"),
        ("https://example.com/v1/", "openai_responses", "/v1/models"),
        ("https://example.com", "openai_responses", "/v1/models"),
        (
            "https://example.com/hub/v1/chat/completions///",
            "openai_chat",
            "/hub/v1/models",
        ),
        (
            "https://example.com/hub/v1/responses",
            "openai_responses",
            "/hub/v1/models",
        ),
        (
            "https://example.com/hub/v1/messages",
            "anthropic",
            "/hub/v1/models",
        ),
        (
            "https://example.com/hub/v4",
            "openai_chat",
            "/hub/v4/models",
        ),
        (
            "https://example.com/hub/v1beta/models/gemini-m:generateContent",
            "gemini_native",
            "/hub/v1beta/models",
        ),
        (
            "https://example.com/v1beta/openai/chat/completions",
            "gemini_native",
            "/v1beta/models",
        ),
        (
            "https://example.com/hub/v1alpha/",
            "gemini_native",
            "/hub/v1beta/models",
        ),
    ] {
        let urls = model_urls(&upstream::parse_base_url(base).unwrap(), format).unwrap();
        assert_eq!(urls[0].path(), expected, "{base}");
        assert!(
            urls.iter().all(|url| !url.path().contains("/v1/v1")),
            "{base}"
        );
    }
}

#[tokio::test]
async fn responses_and_chat_fetch_openai_newapi_data_on_the_first_candidate() {
    let (origin, task) = serve(Router::new().route(
        "/v1/models",
        get(|headers: HeaderMap| async move {
            assert_eq!(headers["authorization"], format!("Bearer {KEY}"));
            Json(json!({
                "data":[{"id":"gpt-6.2-sol","owned_by":"openai"},
                        {"id":"Vendor/Case-Model","supported_endpoint_types":["openai"]},
                        {"id":"gpt-6.2-sol"}],
                "models":{"ignored":"standard data takes priority"}
            }))
        }),
    ))
    .await;
    for base in [
        origin.clone(),
        format!("{origin}/v1"),
        format!("{origin}/v1/"),
    ] {
        let found = lookup(&base, "openai_responses").await.unwrap();
        assert_eq!(ids(&found), ["Vendor/Case-Model", "gpt-6.2-sol"]);
        assert_eq!(found[1].owned_by.as_deref(), Some("openai"));
    }
    assert_eq!(lookup(&origin, "openai_chat").await.unwrap().len(), 2);
    task.abort();
}

#[tokio::test]
async fn unversioned_fallback_parses_wrapped_and_bare_string_arrays() {
    let (origin, task) = serve(
        Router::new()
            .route("/relay/v1/models", get(|| async { StatusCode::NOT_FOUND }))
            .route(
                "/relay/models",
                get(|| async {
                    Json(json!({"models":["GPT-Upper", {"id":"gpt-lower"}, "GPT-Upper"]}))
                }),
            )
            .route("/plain/models", get(|| async { Json(json!(["Relay-ID"])) })),
    )
    .await;
    assert_eq!(
        ids(&lookup(&format!("{origin}/relay"), "openai_chat")
            .await
            .unwrap()),
        ["GPT-Upper", "gpt-lower"]
    );
    assert_eq!(
        ids(&lookup(&format!("{origin}/plain"), "openai_chat")
            .await
            .unwrap()),
        ["Relay-ID"]
    );
    task.abort();
}

#[tokio::test]
async fn anthropic_prefers_native_headers_and_follows_native_pagination() {
    let (origin, task) = serve(Router::new().route(
        "/v1/models",
        get(|OriginalUri(uri): OriginalUri, headers: HeaderMap| async move {
            assert_eq!(headers["x-api-key"], KEY);
            assert_eq!(headers["anthropic-version"], "2023-06-01");
            assert!(!headers.contains_key("authorization"));
            let page = match uri.query() {
                None => json!({"data":[{"id":"claude-first","display_name":"Claude first"}],"has_more":true,"last_id":"claude-first"}),
                Some("after_id=claude-first") => json!({"data":[{"id":"claude-second"}],"has_more":false}),
                query => panic!("unexpected query {query:?}"),
            };
            Json(page)
        }),
    )).await;
    assert_eq!(
        ids(&lookup(&format!("{origin}/v1/messages"), "anthropic")
            .await
            .unwrap()),
        ["claude-first", "claude-second"]
    );
    task.abort();
}

#[tokio::test]
async fn anthropic_falls_back_to_bearer_on_401_403_and_404() {
    for rejection in [
        StatusCode::UNAUTHORIZED,
        StatusCode::FORBIDDEN,
        StatusCode::NOT_FOUND,
    ] {
        let (origin, task) = serve(Router::new().route(
            "/v1/models",
            get(move |headers: HeaderMap| async move {
                assert_eq!(headers["anthropic-version"], "2023-06-01");
                if headers.get("x-api-key").is_some() {
                    assert!(!headers.contains_key("authorization"));
                    return rejection.into_response();
                }
                assert_eq!(headers["authorization"], format!("Bearer {KEY}"));
                Json(json!({"data":[{"id":"claude-relay"}]})).into_response()
            }),
        ))
        .await;
        assert_eq!(
            ids(&lookup(&origin, "anthropic").await.unwrap()),
            ["claude-relay"]
        );
        task.abort();
    }
}

#[tokio::test]
async fn gemini_cleans_resource_names_and_reuses_auth_for_next_page() {
    let (origin, task) = serve(Router::new().route(
        "/v1beta/models",
        get(
            |OriginalUri(uri): OriginalUri, headers: HeaderMap| async move {
                let is_page_two = uri.query().unwrap().contains("pageToken=second");
                if headers.contains_key("x-goog-api-key") {
                    assert_eq!(headers["x-goog-api-key"], KEY);
                    assert!(!is_page_two);
                    return StatusCode::FORBIDDEN.into_response();
                }
                assert_eq!(headers["authorization"], format!("Bearer {KEY}"));
                Json(if is_page_two {
                    json!({"models":[{"name":"Gemini-Test"}]})
                } else {
                    json!({"models":[{"name":"models/gemini-first"}],"nextPageToken":"second"})
                })
                .into_response()
            },
        ),
    ))
    .await;
    assert_eq!(
        ids(&lookup(&format!("{origin}/v1beta/"), "gemini_native")
            .await
            .unwrap()),
        ["Gemini-Test", "gemini-first"]
    );
    task.abort();
}

#[tokio::test]
async fn returns_http_status_and_original_reason_without_echoing_credentials() {
    let (origin, task) = serve(
        Router::new()
            .route(
                "/auth/v1/models",
                get(|| async { (StatusCode::UNAUTHORIZED, format!("invalid bearer {KEY}")) }),
            )
            .route(
                "/auth/models",
                get(|| async { Json(json!(["unexpected-fallback"])) }),
            )
            .route(
                "/missing/v1/models",
                get(|| async { (StatusCode::NOT_FOUND, "no model listing here") }),
            ),
    )
    .await;
    let unauthorized = lookup(&format!("{origin}/auth"), "openai_chat")
        .await
        .unwrap_err();
    assert!(unauthorized.contains("HTTP 401"));
    assert!(unauthorized.contains("/auth/v1/models"));
    assert!(unauthorized.contains("invalid bearer [REDACTED]"));
    assert!(!unauthorized.contains(KEY));
    let not_found = lookup(&format!("{origin}/missing/v1"), "openai_responses")
        .await
        .unwrap_err();
    assert!(not_found.contains("HTTP 404"));
    assert!(not_found.contains("no model listing here"));
    assert!(!not_found.contains("/v1/v1"));
    task.abort();
}
