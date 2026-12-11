use std::fs::{self, File};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use tauri::{AppHandle, Manager};
use tauri_plugin_dialog::DialogExt;
use tokio::sync::{oneshot, Mutex};
use uuid::Uuid;

const VIDEO_EXTENSIONS: &[&str] = &["mp4", "mov", "webm"];
const IMAGE_EXTENSIONS: &[&str] = &["png"];
static UPDATE: Mutex<()> = Mutex::const_new(());

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Profile {
    Light,
    Dark,
}

impl Profile {
    fn directory(self, root: PathBuf) -> PathBuf {
        match self {
            Self::Light => root,
            Self::Dark => root.join("dark"),
        }
    }
}

#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "lowercase")]
pub(super) enum MediaKind {
    Video,
    Image,
}

impl MediaKind {
    fn extensions(self) -> &'static [&'static str] {
        match self {
            Self::Video => VIDEO_EXTENSIONS,
            Self::Image => IMAGE_EXTENSIONS,
        }
    }

    fn dialog_label(self) -> &'static str {
        match self {
            Self::Video => "伴随视频",
            Self::Image => "伴随立绘",
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(default)]
struct Preferences {
    video: Option<String>,
    image: Option<String>,
    blend: bool,
    muted: bool,
    looping: bool,
}

impl Default for Preferences {
    fn default() -> Self {
        Self {
            video: None,
            image: None,
            blend: true,
            muted: true,
            looping: true,
        }
    }
}

impl Preferences {
    fn read(folder: &Path) -> Result<Self, String> {
        match fs::read(folder.join("preferences.json")) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|error| error.to_string()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(error) => Err(error.to_string()),
        }
    }

    fn save(&self, folder: &Path) -> Result<(), String> {
        fs::create_dir_all(folder).map_err(|error| error.to_string())?;
        let bytes = serde_json::to_vec_pretty(self).map_err(|error| error.to_string())?;
        crate::config::atomic_write_private(&folder.join("preferences.json"), &bytes)
            .map_err(|error| error.to_string())
    }

    fn media(&mut self, kind: MediaKind) -> &mut Option<String> {
        match kind {
            MediaKind::Video => &mut self.video,
            MediaKind::Image => &mut self.image,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Companion {
    video: Option<String>,
    image: Option<String>,
    blend: bool,
    muted: bool,
    looping: bool,
    imported: bool,
}

fn data_dir(profile: Profile) -> PathBuf {
    profile.directory(media_dir().join("companion"))
}

pub(super) fn media_dir() -> PathBuf {
    #[cfg(target_os = "macos")]
    {
        crate::config::get_home_dir().join("Library/Application Support/Zrouter")
    }
    #[cfg(not(target_os = "macos"))]
    {
        crate::config::get_device_config_dir()
    }
}

fn imported_path(folder: &Path, name: &str, kind: MediaKind) -> Option<PathBuf> {
    let (id, ext) = name.strip_prefix("imported-")?.split_once('.')?;
    Uuid::parse_str(id).ok()?;
    kind.extensions().contains(&ext).then(|| folder.join(name))
}

fn default_media(folder: &Path, kind: MediaKind) -> Option<PathBuf> {
    let default = kind
        .extensions()
        .iter()
        .map(|ext| folder.join(format!("companion.{ext}")))
        .find(|path| is_media_file(path));
    if default.is_some() || matches!(kind, MediaKind::Image) {
        return default;
    }
    // Prefer the documented file names. For other video names, use a stable sort.
    fs::read_dir(folder)
        .ok()?
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| {
            let name = path
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or_default();
            let ext = path
                .extension()
                .and_then(|ext| ext.to_str())
                .unwrap_or_default();
            !name.starts_with("imported-")
                && kind
                    .extensions()
                    .iter()
                    .any(|allowed| ext.eq_ignore_ascii_case(allowed))
                && is_media_file(path)
        })
        .min()
}

fn is_media_file(path: &Path) -> bool {
    // Only exact, non-symlink files are shared with the webview.
    fs::symlink_metadata(path).is_ok_and(|meta| meta.is_file() && meta.len() > 0)
}

fn media_path(
    folder: &Path,
    bundled: Option<&Path>,
    name: Option<&str>,
    kind: MediaKind,
) -> Option<PathBuf> {
    name.and_then(|name| imported_path(folder, name, kind))
        .filter(|path| is_media_file(path))
        .or_else(|| default_media(folder, kind))
        .or_else(|| bundled.and_then(|root| default_media(root, kind)))
}

fn companion(
    handle: &AppHandle,
    profile: Profile,
    folder: &Path,
    prefs: &Preferences,
) -> Result<Companion, String> {
    let bundled = handle
        .path()
        .resource_dir()
        .ok()
        .map(|root| profile.directory(root.join("companion")));
    let scope = handle.asset_protocol_scope();
    let scoped = |name, kind| -> Result<Option<String>, String> {
        media_path(folder, bundled.as_deref(), name, kind)
            .map(|path| {
                let path = path.canonicalize().map_err(|error| error.to_string())?;
                scope.allow_file(&path).map_err(|error| error.to_string())?;
                Ok(path.to_string_lossy().into_owned())
            })
            .transpose()
    };
    Ok(Companion {
        video: scoped(prefs.video.as_deref(), MediaKind::Video)?,
        image: scoped(prefs.image.as_deref(), MediaKind::Image)?,
        blend: prefs.blend,
        muted: prefs.muted,
        looping: prefs.looping,
        imported: prefs.video.is_some() || prefs.image.is_some(),
    })
}

fn import_media(folder: &Path, source: &Path, kind: MediaKind) -> Result<Preferences, String> {
    let ext = source
        .extension()
        .and_then(|ext| ext.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    if !kind.extensions().contains(&ext.as_str()) {
        return Err(format!("请选择 {} 文件。", kind.extensions().join(" / ")));
    }
    let mut input = File::open(source).map_err(|error| error.to_string())?;
    if !input
        .metadata()
        .is_ok_and(|meta| meta.is_file() && meta.len() > 0)
    {
        return Err("所选素材为空或无法读取。".into());
    }
    let mut prefs = Preferences::read(folder)?;
    fs::create_dir_all(folder).map_err(|error| error.to_string())?;
    let mut copy = tempfile::NamedTempFile::new_in(folder).map_err(|error| error.to_string())?;
    std::io::copy(&mut input, &mut copy).map_err(|error| error.to_string())?;
    copy.as_file()
        .sync_all()
        .map_err(|error| error.to_string())?;
    let name = format!("imported-{}.{ext}", Uuid::new_v4());
    let path = folder.join(&name);
    copy.persist(&path).map_err(|error| error.to_string())?;

    let previous = prefs.media(kind).replace(name);
    if let Err(error) = prefs.save(folder) {
        let _ = fs::remove_file(path);
        return Err(error);
    }
    remove_import(folder, previous.as_deref(), kind);
    Ok(prefs)
}

fn remove_import(folder: &Path, name: Option<&str>, kind: MediaKind) {
    if let Some(path) = name.and_then(|name| imported_path(folder, name, kind)) {
        let _ = fs::remove_file(path);
    }
}

#[tauri::command]
pub(super) async fn z_companion(
    handle: AppHandle,
    profile: Option<Profile>,
) -> Result<Companion, String> {
    let profile = profile.unwrap_or(Profile::Light);
    let folder = data_dir(profile);
    companion(&handle, profile, &folder, &Preferences::read(&folder)?)
}

#[tauri::command]
pub(super) async fn z_import_companion(
    handle: AppHandle,
    kind: MediaKind,
    profile: Option<Profile>,
) -> Result<Option<Companion>, String> {
    let _guard = UPDATE.lock().await;
    let (send, receive) = oneshot::channel();
    handle
        .dialog()
        .file()
        .set_title(kind.dialog_label())
        .add_filter(kind.dialog_label(), kind.extensions())
        .pick_file(move |file| {
            let _ = send.send(file);
        });
    let Some(path) = receive.await.map_err(|_| "素材选择器已关闭。")? else {
        return Ok(None);
    };
    let path = path.into_path().map_err(|_| "无法读取选中的素材。")?;
    let profile = profile.unwrap_or(Profile::Light);
    let folder = data_dir(profile);
    tauri::async_runtime::spawn_blocking(move || {
        let prefs = import_media(&folder, &path, kind)?;
        companion(&handle, profile, &folder, &prefs).map(Some)
    })
    .await
    .map_err(|error| error.to_string())?
}

#[tauri::command]
pub(super) async fn z_companion_options(
    handle: AppHandle,
    profile: Profile,
    blend: bool,
    muted: bool,
    looping: bool,
) -> Result<Companion, String> {
    let _guard = UPDATE.lock().await;
    let folder = data_dir(profile);
    let mut prefs = Preferences::read(&folder)?;
    prefs.blend = blend;
    prefs.muted = muted;
    prefs.looping = looping;
    prefs.save(&folder)?;
    companion(&handle, profile, &folder, &prefs)
}

#[tauri::command]
pub(super) async fn z_reset_companion(
    handle: AppHandle,
    profile: Option<Profile>,
) -> Result<Companion, String> {
    let _guard = UPDATE.lock().await;
    let profile = profile.unwrap_or(Profile::Light);
    let folder = data_dir(profile);
    let mut prefs = Preferences::read(&folder)?;
    let video = prefs.video.take();
    let image = prefs.image.take();
    prefs.save(&folder)?;
    remove_import(&folder, video.as_deref(), MediaKind::Video);
    remove_import(&folder, image.as_deref(), MediaKind::Image);
    companion(&handle, profile, &folder, &prefs)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn companion_profiles_keep_legacy_light_media_and_dark_preferences_separate() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("companion");
        let light = Profile::Light.directory(root.clone());
        let dark = Profile::Dark.directory(root);
        fs::create_dir_all(&light).unwrap();
        fs::write(light.join("preferences.json"), br#"{"blend":false}"#).unwrap();
        let legacy = Preferences::read(&light).unwrap();
        assert!(!legacy.blend && legacy.muted && legacy.looping);
        let art = temp.path().join("night.png");
        fs::write(&art, b"night artwork").unwrap();
        let mut dark_prefs = import_media(&dark, &art, MediaKind::Image).unwrap();
        dark_prefs.looping = false;
        dark_prefs.save(&dark).unwrap();
        assert!(Preferences::read(&dark).unwrap().image.is_some());
        assert!(!Preferences::read(&dark).unwrap().looping);
        assert!(Preferences::read(&light).unwrap().image.is_none());
    }

    #[test]
    fn imports_replaces_and_reopens_companion_files() {
        let temp = tempfile::tempdir().unwrap();
        let folder = temp.path().join("data");
        let bundle = temp.path().join("bundle");
        fs::create_dir(&bundle).unwrap();
        fs::write(bundle.join("companion.webm"), b"bundled").unwrap();
        fs::write(bundle.join("example.mp4"), b"another video").unwrap();
        fs::write(bundle.join("companion.png"), b"still").unwrap();
        let default = Preferences::read(&folder).unwrap();
        assert!(default.blend);
        assert_eq!(
            media_path(&folder, Some(&bundle), None, MediaKind::Video),
            Some(bundle.join("companion.webm"))
        );
        assert_eq!(
            media_path(&folder, Some(&bundle), None, MediaKind::Image),
            Some(bundle.join("companion.png"))
        );

        let first = temp.path().join("first.MP4");
        fs::write(&first, b"original").unwrap();
        let prefs = import_media(&folder, &first, MediaKind::Video).unwrap();
        let old = folder.join(prefs.video.unwrap());
        assert_eq!(fs::read(&old).unwrap(), b"original");

        let unsupported = temp.path().join("video.avi");
        assert!(import_media(&folder, &unsupported, MediaKind::Video).is_err());
        assert!(old.is_file());

        let second = temp.path().join("second.mov");
        fs::write(&second, b"replacement").unwrap();
        import_media(&folder, &second, MediaKind::Video).unwrap();
        assert!(!old.exists());
        let prefs = Preferences::read(&folder).unwrap();
        let current = media_path(
            &folder,
            Some(&bundle),
            prefs.video.as_deref(),
            MediaKind::Video,
        )
        .unwrap();
        assert_eq!(fs::read(&current).unwrap(), b"replacement");
        assert!(first.is_file() && second.is_file());
        remove_import(&folder, prefs.video.as_deref(), MediaKind::Video);
        assert_eq!(
            media_path(
                &folder,
                Some(&bundle),
                prefs.video.as_deref(),
                MediaKind::Video
            ),
            Some(bundle.join("companion.webm"))
        );
    }
}
