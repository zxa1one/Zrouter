use super::{
    budget, control, monitor, recovery, restore_and_stop_locked, CLIENTS, DIRECT_BACKUP, LIFECYCLE,
};
use crate::{AppState, Database};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicU8, Ordering},
    Mutex,
};
use tauri::{
    tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent},
    AppHandle, Emitter, Manager, PhysicalPosition, Rect, State, WebviewUrl, WebviewWindowBuilder,
};
use tauri_plugin_dialog::{
    DialogExt, MessageDialogButtons, MessageDialogKind, MessageDialogResult,
};

const TRAY: &str = "zrouter";
const PANEL: &str = "tray-panel";
const PANEL_WIDTH: f64 = 368.0;
const PANEL_HEIGHT: f64 = 448.0;
const RESTORE_QUIT: &str = "恢复原始配置后退出";
const KEEP_RUNNING: &str = "隐藏到菜单栏继续运行";

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum TrayStatus {
    #[default]
    Off,
    Line,
    Cost,
}

#[derive(Default)]
pub(super) struct ShellState {
    quit: AtomicU8,
    last_tray: Mutex<Option<(u8, String, String)>>,
}

impl ShellState {
    pub(super) fn quitting(&self) -> bool {
        self.quit.load(Ordering::Acquire) != 0
    }
    pub(super) fn may_exit(&self) -> bool {
        self.quit.load(Ordering::Acquire) == 2
    }
}

pub(super) fn show_window(app: &AppHandle) {
    hide_panel(app);
    #[cfg(target_os = "macos")]
    let _ = app.set_dock_visibility(true);
    if let Some(window) = app.get_webview_window("main") {
        let _ = window.show();
        let _ = window.unminimize();
        let _ = window.set_focus();
        let _ = window.emit("zrouter-main-visible", true);
    }
}

pub(super) fn hide_window(app: &AppHandle) {
    if let Some(window) = app.get_webview_window("main") {
        let _ = window.emit("zrouter-main-visible", false);
        let _ = window.hide();
    }
    #[cfg(target_os = "macos")]
    let _ = app.set_dock_visibility(false);
}

fn hide_panel(app: &AppHandle) {
    if let Some(window) = app.get_webview_window(PANEL) {
        let _ = window.hide();
        let _ = window.emit("zrouter-panel-visible", false);
    }
}

fn toggle_panel(app: &AppHandle, rect: Rect) -> tauri::Result<()> {
    let Some(window) = app.get_webview_window(PANEL) else {
        return Ok(());
    };
    if window.is_visible()? && window.is_focused()? {
        hide_panel(app);
        return Ok(());
    }
    let anchor: PhysicalPosition<f64> = match rect.position {
        tauri::Position::Physical(pos) => PhysicalPosition::new(pos.x as f64, pos.y as f64),
        tauri::Position::Logical(pos) => pos.to_physical(window.scale_factor()?),
    };
    let monitor = window
        .monitor_from_point(anchor.x, anchor.y)?
        .or(window.primary_monitor()?);
    let scale = monitor
        .as_ref()
        .map(|m| m.scale_factor())
        .unwrap_or(window.scale_factor()?);
    let size = rect.size.to_physical::<f64>(scale);
    let width = PANEL_WIDTH * scale;
    let x = anchor.x + size.width / 2.0 - width / 2.0;
    let y = anchor.y + size.height + 4.0 * scale;
    let (x, y) = if let Some(monitor) = monitor {
        let work = monitor.work_area();
        let left = work.position.x as f64;
        let top = work.position.y as f64;
        let height = PANEL_HEIGHT * scale;
        let bottom = top + work.size.height as f64;
        let y = if y + height > bottom && anchor.y - height - 4.0 * scale >= top {
            anchor.y - height - 4.0 * scale
        } else {
            y
        };
        (
            x.max(left + 5.0)
                .min((left + work.size.width as f64 - width - 5.0).max(left)),
            y.max(top)
                .min((bottom - height - 5.0).max(top)),
        )
    } else {
        (x, y)
    };
    window.set_position(PhysicalPosition::new(x.round() as i32, y.round() as i32))?;
    window.show()?;
    window.set_focus()?;
    window.emit("zrouter-panel-visible", true)?;
    Ok(())
}

fn icon(state: u8) -> tauri::Result<tauri::image::Image<'static>> {
    let base = tauri::image::Image::from_bytes(include_bytes!("../../icons/zrouter-menubar.png"))?;
    if state == 0 {
        return Ok(base);
    }
    let (w, h) = (base.width(), base.height());
    let mut rgba = base.rgba().to_vec();
    let dot_x = w as f32 * 0.14;
    let dot_y = h as f32 * 0.16;
    let radius = w.min(h) as f32 * 0.14;
    for (index, pixel) in rgba.chunks_exact_mut(4).enumerate() {
        // Unified Claude orange (#F26B1D) for active/warning across light & dark menu bars.
        pixel[..3].copy_from_slice(&[242, 107, 29]);
        if state == 2 {
            let x = (index as u32 % w) as f32 - dot_x;
            let y = (index as u32 / w) as f32 - dot_y;
            let src_a = ((radius - x.hypot(y)) + 0.5).clamp(0.0, 1.0);
            if src_a > 0.0 {
                // Composite red alert dot (#EF4444) over the orange line art.
                let dst_a = pixel[3] as f32 / 255.0;
                let out_a = src_a + dst_a * (1.0 - src_a);
                let inv = if out_a > 0.0 { 1.0 / out_a } else { 0.0 };
                let r = (239.0 * src_a + 242.0 * dst_a * (1.0 - src_a)) * inv;
                let g = (68.0 * src_a + 107.0 * dst_a * (1.0 - src_a)) * inv;
                let b = (68.0 * src_a + 29.0 * dst_a * (1.0 - src_a)) * inv;
                pixel.copy_from_slice(&[
                    r.round() as u8,
                    g.round() as u8,
                    b.round() as u8,
                    (out_a * 255.0).round() as u8,
                ]);
            }
        }
    }
    Ok(tauri::image::Image::new_owned(rgba, w, h))
}

#[cfg(target_os = "macos")]
fn resize_tray_icon_on_main(tray: &tauri::tray::TrayIcon) {
    use objc2::{msg_send, runtime::AnyObject};
    use objc2_foundation::NSSize;
    const TARGET_HEIGHT: f64 = 22.0;
    let _ = tray.with_inner_tray_icon(|inner| unsafe {
        let Some(item) = inner.ns_status_item() else {
            return;
        };
        let item_ptr: *const AnyObject = objc2::rc::Retained::as_ptr(&item).cast();
        let button: *mut AnyObject = msg_send![item_ptr, button];
        if button.is_null() {
            return;
        }
        let image: *mut AnyObject = msg_send![button, image];
        if image.is_null() {
            return;
        }
        let size: NSSize = msg_send![image, size];
        if size.height > 0.0 && (size.height - TARGET_HEIGHT).abs() > 0.1 {
            let width = size.width * (TARGET_HEIGHT / size.height);
            let _: () = msg_send![image, setSize: NSSize::new(width, TARGET_HEIGHT)];
            let _: () = msg_send![button, setImage: image];
        }
    });
}

pub(super) fn install(app: &AppHandle) -> tauri::Result<()> {
    app.manage(ShellState::default());
    #[cfg(target_os = "macos")]
    {
        install_quit_menu(app)?;
        native_quit::install(app)?;
    }
    let window = WebviewWindowBuilder::new(app, PANEL, WebviewUrl::App("menu-bar.html".into()))
        .title("Zrouter 快捷面板")
        .inner_size(PANEL_WIDTH, PANEL_HEIGHT)
        .resizable(false)
        .maximizable(false)
        .minimizable(false)
        .decorations(false)
        .transparent(true)
        .shadow(true)
        .always_on_top(true)
        .skip_taskbar(true)
        .visible_on_all_workspaces(true)
        .visible(false)
        .focused(false)
        .build()?;
    let owned = window.clone();
    window.on_window_event(move |event| match event {
        tauri::WindowEvent::Focused(false)
            if !owned.app_handle().state::<ShellState>().quitting() =>
        {
            hide_panel(owned.app_handle())
        }
        tauri::WindowEvent::CloseRequested { api, .. } => {
            api.prevent_close();
            hide_panel(owned.app_handle());
        }
        _ => (),
    });
    TrayIconBuilder::with_id(TRAY)
        .icon(icon(0)?)
        .icon_as_template(true)
        .tooltip("Zrouter · 未接管")
        .on_tray_icon_event(|tray, event| {
            if let TrayIconEvent::Click {
                button: MouseButton::Left,
                button_state: MouseButtonState::Up,
                rect,
                ..
            } = event
            {
                let app = tray.app_handle().clone();
                let dispatch = app.clone();
                let _ = app.run_on_main_thread(move || {
                    if let Err(error) = toggle_panel(&dispatch, rect) {
                        log::warn!("无法打开 Zrouter 菜单栏面板：{error}");
                        show_window(&dispatch);
                    }
                });
            }
        })
        .build(app)?;
    #[cfg(target_os = "macos")]
    if let Some(tray) = app.tray_by_id(TRAY) {
        resize_tray_icon_on_main(&tray);
    }
    Ok(())
}

async fn warn_state(
    state: &AppState,
    visual: &crate::proxy::types::ProxyStatus,
    blocked: bool,
) -> bool {
    if blocked || (!visual.running && recovery::pending()) {
        return true;
    }
    for app in CLIENTS {
        if !control::is_attached(&app) {
            continue;
        }
        if let Some(primary) = control::preferred_primary(&state.db, &app) {
            if visual.active_targets.iter().any(|row| {
                row.app_type.eq_ignore_ascii_case(app.as_str()) && row.provider_id != primary
            }) {
                return true;
            }
        }
        if let Some(router) = state.proxy_service.provider_router().await {
            if router
                .circuits(&app)
                .await
                .values()
                .any(|row| row.remaining_seconds > 0)
            {
                return true;
            }
        }
    }
    false
}

pub(super) async fn update_status(app: &AppHandle, state: &AppState) {
    let (Ok(visual), Ok(prefs), Ok(budget)) = (
        state.proxy_service.get_status().await,
        control::Preferences::read(&state.db),
        budget::status(&state.db),
    ) else {
        return;
    };
    let mood = if warn_state(state, &visual, budget.blocked.is_some()).await {
        2
    } else {
        u8::from(visual.running)
    };
    let line = visual
        .active_targets
        .iter()
        .find_map(|row| {
            let app = super::client(&row.app_type).ok()?;
            control::is_attached(&app).then_some(row.provider_name.as_str())
        })
        .filter(|name| !name.is_empty());
    let title = match prefs.tray_status {
        TrayStatus::Line => line.unwrap_or("").chars().take(13).collect(),
        TrayStatus::Cost => format!(
            "${:.2}",
            budget.spent_usd.parse::<f64>().unwrap_or_default()
        ),
        TrayStatus::Off => String::new(),
    };
    let status = if mood == 2 {
        "Zrouter · 需要关注"
    } else if visual.running {
        "Zrouter · 路由接管中"
    } else {
        "Zrouter · 未接管"
    };
    let mut label = line.map_or_else(|| status.to_owned(), |name| format!("{status} · {name}"));
    if matches!(prefs.tray_status, TrayStatus::Cost) {
        label.push_str(&format!(" · 今日 {title}"));
    }
    let shell = app.state::<ShellState>();
    let changed = {
        let Ok(mut previous) = shell.last_tray.lock() else {
            return;
        };
        let next = (mood, title.clone(), label.clone());
        if previous.as_ref() == Some(&next) {
            return;
        }
        let changed = previous.as_ref().is_none_or(|saved| saved.0 != mood);
        *previous = Some(next);
        changed
    };
    if let Some(tray) = app.tray_by_id(TRAY) {
        let _ = tray.set_tooltip(Some(label));
        let _ = tray.set_title((!title.is_empty()).then_some(title));
        if changed {
            let app_main = app.clone();
            let _ = app.run_on_main_thread(move || {
                if let Some(tray) = app_main.tray_by_id(TRAY) {
                    if let Ok(image) = icon(mood) {
                        let _ = tray.set_icon(Some(image));
                    }
                    let _ = tray.set_icon_as_template(mood == 0);
                    #[cfg(target_os = "macos")]
                    resize_tray_icon_on_main(&tray);
                }
            });
        }
    }
}

#[cfg(target_os = "macos")]
fn install_quit_menu(app: &AppHandle) -> tauri::Result<()> {
    use tauri::menu::{Menu, MenuItem};
    let menu = Menu::default(app)?;
    let items = menu.items()?;
    let app_menu = items
        .first()
        .and_then(|item| item.as_submenu())
        .ok_or_else(|| std::io::Error::other("无法读取 macOS 应用菜单。"))?;
    let last = app_menu
        .items()?
        .len()
        .checked_sub(1)
        .ok_or_else(|| std::io::Error::other("无法读取 macOS 退出菜单。"))?;
    app_menu.remove_at(last)?;
    app_menu.append(&MenuItem::with_id(
        app,
        "zrouter-quit-protected",
        "退出 Zrouter",
        true,
        Some("Cmd+Q"),
    )?)?;
    app.set_menu(menu)?;
    app.on_menu_event(|app, event| {
        if event.id().as_ref() == "zrouter-quit-protected" {
            request_quit(app);
        }
    });
    Ok(())
}

// The Dock and other macOS clients can send NSApplication.terminate: directly.
// Ask AppKit to wait while Zrouter settles the active configuration.

#[cfg(target_os = "macos")]
mod native_quit {
    use super::{request_quit, AppHandle, Manager, ShellState};
    use objc2::{
        class, ffi, msg_send,
        rc::Retained,
        runtime::{AnyClass, AnyObject, Imp, Sel},
        sel,
    };
    use std::{
        io,
        sync::{
            atomic::{AtomicBool, Ordering},
            OnceLock,
        },
    };

    static APP: OnceLock<AppHandle> = OnceLock::new();
    static PENDING: AtomicBool = AtomicBool::new(false);

    pub(super) fn finish(app: &AppHandle, approved: bool) -> bool {
        if !PENDING.swap(false, Ordering::AcqRel) {
            return false;
        }
        app.run_on_main_thread(move || unsafe {
            let ns_app: *mut AnyObject = msg_send![class!(NSApplication), sharedApplication];
            let approved = objc2::runtime::Bool::new(approved);
            let _: () = msg_send![ns_app, replyToApplicationShouldTerminate: approved];
        })
        .is_ok()
    }

    extern "C-unwind" fn should_terminate(_: &AnyObject, _: Sel, _: &AnyObject) -> usize {
        let Some(app) = APP.get() else { return 1 };
        if app.state::<ShellState>().may_exit() {
            return 1; // NSTerminateNow
        }
        PENDING.store(true, Ordering::Release);
        request_quit(app);
        2 // NSTerminateLater
    }

    pub(super) fn install(app: &AppHandle) -> tauri::Result<()> {
        // Tauri runs setup on the main thread after installing its delegate.
        unsafe {
            let ns_app: *mut AnyObject = msg_send![class!(NSApplication), sharedApplication];
            let delegate: *mut AnyObject = msg_send![ns_app, delegate];
            let delegate = Retained::retain(delegate)
                .ok_or_else(|| io::Error::other("无法读取 macOS 应用委托。"))?;
            let class = delegate.class() as *const AnyClass as *mut AnyClass;
            let method: extern "C-unwind" fn(&AnyObject, Sel, &AnyObject) -> usize =
                should_terminate;
            let imp = std::mem::transmute::<_, Imp>(method);
            if !ffi::class_addMethod(
                class,
                sel!(applicationShouldTerminate:),
                imp,
                c"Q@:@".as_ptr(),
            )
            .as_bool()
            {
                return Err(io::Error::other("无法安装 macOS 退出保护。").into());
            }
            let _ = APP.set(app.clone());
            // Refresh the delegate's selector cache while it is retained.
            let _: () = msg_send![ns_app, setDelegate: std::ptr::null::<AnyObject>()];
            let _: () = msg_send![ns_app, setDelegate: &*delegate];
        }
        Ok(())
    }
}

fn routing_active() -> bool {
    recovery::pending() || crate::mode::current::any_proxy() || control::has_virtual_routes()
}

#[derive(PartialEq, Eq, Debug)]
enum QuitChoice {
    Restore,
    Hide,
    Cancel,
}

fn quit_choice(answer: MessageDialogResult) -> QuitChoice {
    match answer {
        MessageDialogResult::Yes => QuitChoice::Restore,
        MessageDialogResult::No => QuitChoice::Hide,
        MessageDialogResult::Custom(text) if text == RESTORE_QUIT => QuitChoice::Restore,
        MessageDialogResult::Custom(text) if text == KEEP_RUNNING => QuitChoice::Hide,
        _ => QuitChoice::Cancel,
    }
}

pub(super) fn request_quit(app: &AppHandle) {
    let shell = app.state::<ShellState>();
    if shell
        .quit
        .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return;
    }
    let app = app.clone();
    tauri::async_runtime::spawn(async move {
        // Let any takeover or switch already in progress settle before deciding.
        let active = {
            let _guard = LIFECYCLE.lock().await;
            routing_active()
        };
        let choice = if active {
            let (send, receive) = tokio::sync::oneshot::channel();
            app.dialog()
                .message("退出后，接管中的终端客户端需要恢复原始连接配置。")
                .title("退出 Zrouter")
                .kind(MessageDialogKind::Warning)
                .buttons(MessageDialogButtons::YesNoCancelCustom(
                    RESTORE_QUIT.into(),
                    KEEP_RUNNING.into(),
                    "取消".into(),
                ))
                .show_with_result(move |result| {
                    let _ = send.send(result);
                });
            quit_choice(receive.await.unwrap_or(MessageDialogResult::Cancel))
        } else {
            QuitChoice::Restore
        };
        if choice == QuitChoice::Restore {
            let state = app.state::<AppState>();
            let _guard = LIFECYCLE.lock().await;
            if let Err(error) = restore_and_stop_locked(&state).await {
                app.state::<ShellState>().quit.store(0, Ordering::Release);
                let main = app.clone();
                let _ = app.run_on_main_thread(move || show_window(&main));
                let _ = app.emit("zrouter-error", error);
                #[cfg(target_os = "macos")]
                native_quit::finish(&app, false);
                return;
            }
            app.state::<ShellState>().quit.store(2, Ordering::Release);
            drop(_guard);
            #[cfg(target_os = "macos")]
            if native_quit::finish(&app, true) {
                return;
            }
            app.exit(0);
        } else {
            #[cfg(target_os = "macos")]
            native_quit::finish(&app, false);
            app.state::<ShellState>().quit.store(0, Ordering::Release);
            if choice == QuitChoice::Hide {
                let handle = app.clone();
                let _ = app.run_on_main_thread(move || {
                    hide_panel(&handle);
                    hide_window(&handle);
                });
            }
        }
    });
}

#[tauri::command]
pub(super) fn z_panel_action(handle: AppHandle, action: String) -> Result<(), String> {
    match action.as_str() {
        "open" => show_window(&handle),
        "quit" => request_quit(&handle),
        "hide" => hide_panel(&handle),
        _ => return Err("未知的菜单栏操作。".into()),
    }
    Ok(())
}

#[tauri::command]
pub(super) fn z_main_is_visible(handle: AppHandle) -> bool {
    handle.get_webview_window("main").is_some_and(|window| {
        window.is_visible().unwrap_or(false) && !window.is_minimized().unwrap_or(false)
    })
}

fn today(db: &Database) -> Result<(u64, String, Option<f64>), String> {
    let conn = crate::database::lock_conn!(db.conn);
    let fresh = crate::services::sql_helpers::fresh_input_sql("p");
    conn.query_row(
        &format!(
            "SELECT COUNT(*), printf('%.6f', COALESCE(SUM(CAST(total_cost_usd AS REAL)),0)),
            COALESCE(SUM({fresh}), 0), COALESCE(SUM(cache_read_tokens), 0), COALESCE(SUM(cache_creation_tokens), 0)
            FROM proxy_request_logs p WHERE created_at >= unixepoch(date('now','localtime'),'utc')
            AND COALESCE(data_source,'proxy')='proxy'"
        ),
        [],
        |row| {
            let count: u64 = row.get(0)?;
            let cost: String = row.get(1)?;
            let input: u64 = row.get(2)?;
            let cache_read: u64 = row.get(3)?;
            let cache_creation: u64 = row.get(4)?;
            let denom = input + cache_read + cache_creation;
            let cache_hit = (denom > 0 && (cache_read > 0 || cache_creation > 0))
                .then(|| (cache_read as f64 * 100.0) / denom as f64);
            Ok((count, cost, cache_hit))
        },
    )
    .map_err(|_| "无法读取今日用量。".into())
}

fn endpoint_host(endpoint: &str) -> String {
    url::Url::parse(endpoint)
        .ok()
        .and_then(|url| {
            let host = url.host_str()?;
            Some(match url.port() {
                Some(port) => format!("{host}:{port}"),
                None => host.to_owned(),
            })
        })
        .unwrap_or_default()
}

#[tauri::command]
pub(super) async fn z_panel_data(
    state: State<'_, AppState>,
    cache: State<'_, monitor::ProbeCache>,
) -> Result<Value, String> {
    let visual = state.proxy_service.get_status().await?;
    let budget = budget::status(&state.db)?;
    let (requests, cost, cache_hit) = today(&state.db)?;
    let traffic = state.db.run_blocking(monitor::traffic).await?;
    let probes = cache.snapshot(&traffic).await;
    let router = state.proxy_service.provider_router().await;
    let mut clients = vec![];
    for app in CLIENTS {
        let primary = control::primary(&state, &app)?;
        let active = visual.active_targets.iter().find(|row| {
            row.app_type.eq_ignore_ascii_case(app.as_str()) && control::is_attached(&app)
        });
        let profiles = state.db.get_all_providers(&app)?;
        let focus_id = active.map(|row| &row.provider_id).or(primary.as_ref());
        let focus_traffic = focus_id.and_then(|id| traffic.line(&app, id));
        let latency = focus_traffic.and_then(|row| row.latency()).or_else(|| {
            focus_id.and_then(|id| {
                probes
                    .get(&monitor::line_key(app.as_str(), id))
                    .map(|probe| probe.latency)
            })
        });
        let ttft_ms = focus_traffic.and_then(|row| row.ttft());
        let speed = focus_traffic.and_then(|row| row.speed());
        let focus_meta = focus_id
            .and_then(|id| profiles.get(id))
            .and_then(|provider| super::Line::from_provider(&app, provider).ok());
        let circuits = if let Some(router) = &router {
            router.circuits(&app).await
        } else {
            Default::default()
        };
        let lines = profiles
            .values()
            .filter(|line| line.id != DIRECT_BACKUP)
            .map(|row| {
                let parsed = super::Line::from_provider(&app, row).ok();
                let line_latency = traffic
                    .line(&app, &row.id)
                    .and_then(|entry| entry.latency())
                    .or_else(|| {
                        probes
                            .get(&monitor::line_key(app.as_str(), &row.id))
                            .map(|probe| probe.latency)
                    });
                json!({
                    "id": row.id,
                    "name": row.name,
                    "backup": row.in_failover_queue,
                    "circuit": circuits.get(&row.id),
                    "model": parsed.as_ref().map(|item| item.model.as_str()).unwrap_or(""),
                    "format": parsed.as_ref().map(|item| item.format.as_str()).unwrap_or(""),
                    "host": parsed.as_ref().map(|item| endpoint_host(&item.endpoint)).unwrap_or_default(),
                    "latency": line_latency,
                })
            })
            .collect::<Vec<_>>();
        let failover = active
            .zip(primary.as_ref())
            .is_some_and(|(cur, pref)| cur.provider_id != *pref);
        clients.push(json!({
            "app": app.as_str(),
            "primary": primary,
            "active": active.map(|row| &row.provider_id),
            "primaryName": primary.as_ref().and_then(|id| profiles.get(id)).map(|row| &row.name),
            "activeName": active.map(|row| &row.provider_name),
            "activeModel": focus_meta.as_ref().map(|item| item.model.as_str()).unwrap_or(""),
            "activeFormat": focus_meta.as_ref().map(|item| item.format.as_str()).unwrap_or(""),
            "activeHost": focus_meta.as_ref().map(|item| endpoint_host(&item.endpoint)).unwrap_or_default(),
            "latency": latency,
            "ttftMs": ttft_ms,
            "speed": speed,
            "failover": failover,
            "attached": control::is_attached(&app) && visual.running,
            "lines": lines,
        }));
    }
    let warning = warn_state(&state, &visual, budget.blocked.is_some()).await;
    Ok(json!({
        "running": visual.running,
        "port": visual.port,
        "warning": warning,
        "blocked": budget.blocked.is_some(),
        "recovery": !visual.running && recovery::pending(),
        "requests": requests,
        "cost": cost,
        "cacheHit": cache_hit,
        "clients": clients
    }))
}
#[cfg(target_os = "macos")]
pub(super) fn set_login(enabled: bool) -> Result<(), String> {
    let folder = crate::config::get_home_dir().join("Library/LaunchAgents");
    let path = folder.join("com.zrouter.desktop.plist");
    if !enabled {
        return match std::fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.to_string()),
        };
    }
    let executable = std::env::current_exe().map_err(|e| e.to_string())?;
    let value = executable
        .to_str()
        .ok_or("Zrouter 安装路径无法用于开机自启。")?
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;");
    let xml = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
<key>Label</key><string>com.zrouter.desktop</string>
<key>ProgramArguments</key><array><string>{value}</string><string>--background</string></array>
<key>RunAtLoad</key><true/>
</dict>
</plist>
"#
    );
    std::fs::create_dir_all(folder).map_err(|e| e.to_string())?;
    crate::config::atomic_write_private(&path, xml.as_bytes()).map_err(|e| e.to_string())
}

#[cfg(windows)]
pub(super) fn set_login(enabled: bool) -> Result<(), String> {
    use winreg::{enums::HKEY_CURRENT_USER, RegKey};

    let (run, _) = RegKey::predef(HKEY_CURRENT_USER)
        .create_subkey("Software\\Microsoft\\Windows\\CurrentVersion\\Run")
        .map_err(|error| error.to_string())?;
    if enabled {
        let executable = std::env::current_exe().map_err(|error| error.to_string())?;
        let command = format!("\"{}\" --background", executable.display());
        run.set_value("Zrouter", &command).map_err(|error| error.to_string())
    } else {
        match run.delete_value("Zrouter") {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.to_string()),
        }
    }
}

#[cfg(not(any(target_os = "macos", windows)))]
pub(super) fn set_login(_: bool) -> Result<(), String> {
    Err("当前系统不支持 Zrouter 登录时启动。".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quit_confirmation_requires_explicit_restore_or_hide() {
        use MessageDialogResult::*;
        for (answer, expected) in [
            (Yes, QuitChoice::Restore),
            (Custom(RESTORE_QUIT.into()), QuitChoice::Restore),
            (No, QuitChoice::Hide),
            (Custom(KEEP_RUNNING.into()), QuitChoice::Hide),
            (Cancel, QuitChoice::Cancel),
            (Ok, QuitChoice::Cancel),
            (Custom("unexpected".into()), QuitChoice::Cancel),
        ] {
            assert_eq!(quit_choice(answer), expected);
        }
        assert!(!ShellState::default().may_exit());
    }

    #[test]
    fn tray_alert_icons_change_without_changing_geometry() {
        let idle = icon(0).unwrap();
        let active = icon(1).unwrap();
        let alert = icon(2).unwrap();
        assert_eq!(
            (idle.width(), idle.height()),
            (alert.width(), alert.height())
        );
        assert_ne!(active.rgba(), idle.rgba());
        assert_ne!(active.rgba(), alert.rgba());
    }
}
