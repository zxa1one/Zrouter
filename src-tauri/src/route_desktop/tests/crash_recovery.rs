use super::*;

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial]
async fn dead_owner_reconnects_without_replacing_snapshots_and_rejects_foreign_listener() {
    let _home = crate::test_support::TempUserHome::new();
    crate::settings::reload_settings().unwrap();
    let path = crate::config::get_claude_settings_path();
    let original = b"{\n  \"env\": {\"ANTHROPIC_BASE_URL\": \"https://relay.example\", \"KEEP\": \"yes\"}\n}\n";
    crate::config::atomic_write_private(&path, original).unwrap();
    let state = AppState::new(Arc::new(Database::init().unwrap()));
    let mut proxy = state.db.get_global_proxy_config().await.unwrap();
    assert_eq!(proxy.listen_port, 15722);
    // Bind the real default when available. A user's running instance may own it.
    let socket = match tokio::net::TcpListener::bind("127.0.0.1:15722").await {
        Ok(socket) => socket,
        Err(_) => tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap(),
    };
    let port = socket.local_addr().unwrap().port();
    proxy.listen_port = port;
    state.db.update_global_proxy_config(proxy).await.unwrap();
    drop(socket);
    line(
        &state,
        &AppType::Claude,
        "route",
        "https://relay.example".into(),
        "anthropic",
        "claude-test",
    );
    control::enable(&state, false).await.unwrap();
    let snapshot = backup::manifest("claude");
    let saved = std::fs::read(snapshot).unwrap();
    let residual = std::fs::read(&path).unwrap();
    let lock_path = crate::config::get_device_config_dir().join("takeover-state.json");
    let mut lock: Value = crate::config::read_json_file(&lock_path).unwrap();
    assert_eq!(lock["origin"], format!("http://127.0.0.1:{port}"));
    assert_eq!(
        lock["clients"]["claude"]["sha256"],
        backup::snapshot("claude").unwrap().unwrap().1
    );
    assert_eq!(lock["pid"], std::process::id());
    state.proxy_service.stop().await.unwrap();

    let dead_pid = {
        #[cfg(windows)]
        let mut command = {
            let mut command = std::process::Command::new("cmd.exe");
            command.args(["/C", "exit", "0"]);
            command
        };
        #[cfg(not(windows))]
        let mut command = std::process::Command::new("/usr/bin/true");
        let mut child = command.spawn().unwrap();
        let pid = child.id();
        child.wait().unwrap();
        pid
    };
    lock["pid"] = json!(dead_pid);
    crate::config::atomic_write_private(&lock_path, &serde_json::to_vec(&lock).unwrap()).unwrap();
    let restarted = AppState::new(state.db.clone());
    assert!(control::choose_listen_port(&restarted).await.is_err());
    let external = b"{\"env\":{\"ANTHROPIC_BASE_URL\":\"http://127.0.0.1:15721\"}}";
    crate::config::atomic_write_private(&path, external).unwrap();
    assert!(recovery::resume_locked(&restarted)
        .await
        .unwrap_err()
        .contains("其他本地代理"));
    assert!(restore_and_stop(&restarted).await.is_err());
    assert_eq!(std::fs::read(&path).unwrap(), external);
    assert_eq!(std::fs::read(backup::manifest("claude")).unwrap(), saved);

    crate::config::atomic_write_private(&path, &residual).unwrap();
    crate::config::atomic_write_private(&backup::manifest("claude"), b"corrupted snapshot")
        .unwrap();
    assert!(recovery::resume_locked(&restarted)
        .await
        .unwrap_err()
        .contains("SHA-256"));
    crate::config::atomic_write_private(&backup::manifest("claude"), &saved).unwrap();
    recovery::resume_locked(&restarted).await.unwrap();
    assert!(restarted.proxy_service.is_running().await);
    assert_eq!(std::fs::read(backup::manifest("claude")).unwrap(), saved);
    line(
        &restarted,
        &AppType::Claude,
        "spare",
        "https://spare.example".into(),
        "anthropic",
        "claude-test",
    );
    assert!(control::use_spare(&restarted, &AppType::Claude, "spare")
        .await
        .is_err());
    restarted
        .db
        .add_to_failover_queue(&AppType::Claude, "spare")
        .unwrap();
    control::use_spare(&restarted, &AppType::Claude, "spare")
        .await
        .unwrap();
    assert_eq!(
        control::preferred_primary(&restarted.db, &AppType::Claude).as_deref(),
        Some("route")
    );
    assert_eq!(
        controller::app_mode_view(&restarted, &AppType::Claude)
            .unwrap()
            .route_provider_id
            .as_deref(),
        Some("spare")
    );
    assert_eq!(std::fs::read(backup::manifest("claude")).unwrap(), saved);

    restore_and_stop(&restarted).await.unwrap();
    assert_eq!(std::fs::read(path).unwrap(), original);
    assert!(!lock_path.exists());
    assert!(!backup::exists("claude"));
}
