use super::*;

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial]
async fn publishes_catalog_on_enable_and_live_update_then_restores_original_codex_bytes() {
    let home = crate::test_support::TempUserHome::new();
    crate::settings::reload_settings().unwrap();
    let app = AppType::Codex;
    let config = crate::get_codex_config_path();
    let auth = crate::get_codex_auth_path();
    let catalog = crate::codex_config::get_codex_model_catalog_path();
    let original_config = b"# Keep my formatting\nmodel  =  'before'\nmodel_provider = 'fixture'\ncli_auth_credentials_store = 'file'\nmodel_catalog_json = 'cc-switch-model-catalog.json'\n\n[model_providers.fixture]\nname = 'Original'\nbase_url = 'https://original.example/v1'\nwire_api = 'responses'\n";
    let original_auth = b"{ \"OPENAI_API_KEY\" : \"original-key\" }\n\n";
    let original_catalog = b"{   \"models\" : [] }\n";
    for (path, raw) in [
        (&config, original_config.as_slice()),
        (&auth, original_auth.as_slice()),
        (&catalog, original_catalog.as_slice()),
    ] {
        crate::config::atomic_write_private(path, raw).unwrap();
    }

    let state = configured_state().await;
    balance::init(&state.db).unwrap();
    state
        .db
        .set_setting("zrouter.desktop", r#"{"selected":{"codex":true}}"#)
        .unwrap();
    let original_line: Line = serde_json::from_value(json!({
        "name":"Fixture", "endpoint":"https://relay.example/v1",
        "format":"openai_responses", "auth":"key", "key":"fixture-model-list-key",
        "model":"gpt-6.2-sol",
        "models":[
            {"model":"gpt-6.2-sol","displayName":"Coding","contextWindow":272000,
             "reasoningLevels":["low","medium","high","xhigh","max"]},
            {"model":"Vendor/Case-Model","reasoningLevels":["low"],"defaultReasoningLevel":"low"}
        ]
    }))
    .unwrap();
    let id = save_line(&state, &app, original_line).await.unwrap();
    let row = monitor::load_line(&state.db, &app, &id).unwrap();
    let mut edit = Line::from_provider(&app, &row).unwrap();
    assert_eq!(edit.models.len(), 2);
    assert_eq!(edit.model, "gpt-6.2-sol");
    assert_eq!(std::fs::read(&config).unwrap(), original_config);
    assert_eq!(std::fs::read(&catalog).unwrap(), original_catalog);

    control::enable(&state, false).await.unwrap();
    let config_model = || {
        let doc: toml_edit::DocumentMut =
            std::fs::read_to_string(&config).unwrap().parse().unwrap();
        assert_eq!(
            doc["model_catalog_json"].as_str(),
            catalog.to_str(),
            "Codex must read the generated catalog"
        );
        doc["model"].as_str().unwrap().to_owned()
    };
    assert_eq!(config_model(), "gpt-6.2-sol");
    let published: Value = crate::config::read_json_file(&catalog).unwrap();
    assert_eq!(published["models"][0]["slug"], "gpt-6.2-sol");
    assert_eq!(published["models"][0]["display_name"], "Coding");
    assert_eq!(published["models"][0]["context_window"], 272000);
    assert_eq!(
        published["models"][0]["supported_reasoning_levels"][4]["effort"],
        "max"
    );
    assert_eq!(published["models"][1]["slug"], "Vendor/Case-Model");
    assert_eq!(published["models"][1]["display_name"], "Vendor/Case-Model");
    assert_eq!(published["models"][1]["default_reasoning_level"], "low");

    // While the backup serves requests, model edits still publish the primary's menu.
    line(
        &state,
        &app,
        "backup",
        "https://backup.example/v1".into(),
        "openai_responses",
        "backup-model",
    );
    let mut cfg = state.db.get_proxy_config_for_app(&app).await.unwrap();
    cfg.auto_failover_enabled = true;
    state.db.update_proxy_config_for_app(cfg).await.unwrap();
    assert!(controller::record_failover_route(
        &state,
        &app,
        "backup",
        state.db.route_revision(&app)
    )
    .await
    .unwrap());
    edit.key.clear();
    edit.model = "Vendor/Case-Model".into();
    edit.models[1].display_name = Some("Edited label".into());
    edit.models[1].context_window = Some(96_000);
    assert_eq!(save_line(&state, &app, edit).await.unwrap(), id);
    assert_eq!(config_model(), "Vendor/Case-Model");
    assert_eq!(
        controller::app_mode_view(&state, &app)
            .unwrap()
            .route_provider_id
            .as_deref(),
        Some("backup")
    );
    let published: Value = crate::config::read_json_file(&catalog).unwrap();
    assert_eq!(published["models"][1]["display_name"], "Edited label");
    assert_eq!(published["models"][1]["context_window"], 96000);
    let updated = monitor::load_line(&state.db, &app, &id).unwrap();
    assert_eq!(
        Line::from_provider(&app, &updated).unwrap().key,
        "fixture-model-list-key"
    );

    restore_and_stop(&state).await.unwrap();
    assert_eq!(std::fs::read(config).unwrap(), original_config);
    assert_eq!(std::fs::read(auth).unwrap(), original_auth);
    assert_eq!(std::fs::read(catalog).unwrap(), original_catalog);
    assert!(!backup::exists("codex"));
    assert!(home.path().join(".codex").is_dir());
}

#[test]
fn validates_default_and_exact_model_ids() {
    let mut rows = [
        models::LineModel {
            model: "GPT-Relay".into(),
            ..Default::default()
        },
        models::LineModel {
            model: "gpt-relay".into(),
            ..Default::default()
        },
    ];
    assert!(models::validate(&mut rows, "gpt-relay").is_ok());
    assert!(models::validate(&mut rows, "missing").is_err());
    rows[0].model = " gpt-relay ".into();
    assert!(models::validate(&mut rows, "gpt-relay")
        .unwrap_err()
        .contains("重复"));
}
