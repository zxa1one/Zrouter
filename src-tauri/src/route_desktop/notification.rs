use serde::Serialize;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum Delivery {
    Native,
    #[cfg(target_os = "macos")]
    AppleScript,
}

pub(super) async fn send(
    handle: &tauri::AppHandle,
    title: &str,
    body: &str,
) -> Result<Delivery, String> {
    #[cfg(target_os = "macos")]
    {
        let _ = handle;
        macos::send(title, body).await
    }
    #[cfg(not(target_os = "macos"))]
    {
        use tauri_plugin_notification::NotificationExt;

        handle
            .notification()
            .builder()
            .title(title)
            .body(body)
            .show()
            .map_err(|error| error.to_string())?;
        Ok(Delivery::Native)
    }
}

#[cfg(target_os = "macos")]
mod macos {
    use super::Delivery;
    use std::{ffi::CString, os::raw::c_char, time::Duration};

    extern "C" {
        fn zrouter_deliver_native_notification(title: *const c_char, body: *const c_char) -> bool;
    }

    const DISPLAY_NOTIFICATION: &str = r#"
on run argv
    display notification (item 2 of argv) with title (item 1 of argv)
end run
"#;

    pub(super) async fn send(title: &str, body: &str) -> Result<Delivery, String> {
        let headline = CString::new(title).map_err(|_| "通知标题无效。")?;
        let message = CString::new(body).map_err(|_| "通知正文无效。")?;
        let native = tokio::task::spawn_blocking(move || {
            // The bridge copies both strings before dispatching to the main queue.
            unsafe { zrouter_deliver_native_notification(headline.as_ptr(), message.as_ptr()) }
        })
        .await;
        if matches!(native, Ok(true)) {
            return Ok(Delivery::Native);
        }

        let output = tokio::time::timeout(
            Duration::from_secs(5),
            tokio::process::Command::new("/usr/bin/osascript")
                .args(["-e", DISPLAY_NOTIFICATION, "--", title, body])
                .kill_on_drop(true)
                .output(),
        )
        .await
        .map_err(|_| "macOS 原生通知未确认投递，AppleScript 兜底超时。")?
        .map_err(|error| format!("macOS 原生通知未确认投递，无法启动 AppleScript 兜底：{error}"))?;
        if !output.status.success() {
            let detail = String::from_utf8_lossy(&output.stderr);
            return Err(format!(
                "macOS 原生通知未确认投递，AppleScript 兜底失败：{}",
                detail.trim()
            ));
        }
        Ok(Delivery::AppleScript)
    }
}

#[tauri::command]
pub(super) async fn z_test_notification(handle: tauri::AppHandle) -> Result<Delivery, String> {
    send(
        &handle,
        "Zrouter · 安全限额保护",
        "这是一条测试通知。触发用量或请求频率上限时，Zrouter 会发出同类提醒。",
    )
    .await
}
