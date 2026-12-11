use crate::{config, AppType};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
};

fn dir() -> PathBuf {
    config::get_device_config_dir().join("backups/zrouter-takeover")
}

pub(super) fn paths(app: &AppType) -> Vec<PathBuf> {
    match app {
        AppType::Claude => vec![config::get_claude_settings_path()],
        AppType::Codex => vec![
            crate::get_codex_config_path(),
            crate::get_codex_auth_path(),
            crate::codex_config::get_codex_model_catalog_path(),
            crate::codex_config::get_codex_managed_oauth_live_auth_marker_path(),
        ],
        AppType::Gemini => vec![
            crate::gemini_config::get_gemini_env_path(),
            crate::gemini_config::get_gemini_settings_path(),
        ],
        _ => vec![],
    }
}

#[derive(Serialize, Deserialize)]
struct Original {
    path: PathBuf,
    contents: Option<String>,
    #[serde(default)]
    mode: Option<u32>,
}

pub(super) fn manifest(id: &str) -> PathBuf {
    dir().join(format!("{id}.json"))
}

pub(super) fn validate_targets(paths: &[PathBuf]) -> Result<(), String> {
    for path in paths {
        if config::is_cc_switch_path(path) {
            return Err(format!(
                "Zrouter 无法接管或恢复 CC Switch 数据目录中的文件：{}",
                path.display()
            ));
        }
    }
    Ok(())
}

fn validate_manifest(path: &Path) -> Result<(), String> {
    if config::is_cc_switch_path(path) {
        return Err("Zrouter 备份目录指向了 CC Switch 数据目录。".into());
    }
    match fs::symlink_metadata(path) {
        Ok(meta) if !meta.is_file() => Err("Zrouter 接管备份必须是普通文件。".into()),
        Ok(_) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.to_string()),
    }
}

pub(super) fn capture(id: &str, paths: &[PathBuf]) -> Result<(), String> {
    let manifest = manifest(id);
    validate_manifest(&manifest)?;
    validate_targets(paths)?;
    if manifest.try_exists().map_err(|e| e.to_string())? {
        return Err("上一次接管的原始备份仍待恢复。".into());
    }
    let mut files = Vec::new();
    for path in paths {
        let path = config::resolve_symlink_target(path);
        let (contents, mode) = match fs::read(&path) {
            Ok(bytes) => {
                #[cfg(unix)]
                let mode = {
                    use std::os::unix::fs::PermissionsExt;
                    Some(
                        fs::metadata(&path)
                            .map_err(|e| e.to_string())?
                            .permissions()
                            .mode()
                            & 0o777,
                    )
                };
                #[cfg(not(unix))]
                let mode = None;
                (Some(STANDARD.encode(bytes)), mode)
            }
            Err(e) if e.kind() == ErrorKind::NotFound => (None, None),
            Err(e) => return Err(format!("无法备份 {}：{e}", path.display())),
        };
        files.push(Original {
            path,
            contents,
            mode,
        });
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir())
            .map_err(|e| e.to_string())?;
    }
    let data = serde_json::to_vec(&files).map_err(|e| e.to_string())?;
    config::atomic_write_private(&manifest, &data).map_err(|e| e.to_string())
}

pub(super) fn exists(id: &str) -> bool {
    manifest(id).is_file()
}

pub(super) fn snapshot(id: &str) -> Result<Option<(PathBuf, String)>, String> {
    use sha2::{Digest, Sha256};
    let path = manifest(id);
    validate_manifest(&path)?;
    Ok(read_optional(&path)?.map(|data| (path, format!("{:x}", Sha256::digest(data)))))
}

pub(super) fn restore(id: &str) -> Result<(), String> {
    super::recovery::validate_snapshot(id)?;
    replay(id, true)?;
    super::recovery::forget(id)
}

pub(super) fn replay(id: &str, remove: bool) -> Result<(), String> {
    let manifest = manifest(id);
    validate_manifest(&manifest)?;
    if let Some(data) = read_optional(&manifest)? {
        let files: Vec<Original> = serde_json::from_slice(&data).map_err(|e| e.to_string())?;
        for file in &files {
            validate_targets(std::slice::from_ref(&file.path))?;
        }
        for original in files {
            let path = original.path;
            match original.contents {
                Some(encoded) => {
                    let bytes = STANDARD.decode(encoded).map_err(|e| e.to_string())?;
                    if read_optional(&path)?.as_deref() != Some(&bytes) {
                        config::atomic_write_private(&path, &bytes).map_err(|e| e.to_string())?;
                    }
                    #[cfg(unix)]
                    if let Some(mode) = original.mode {
                        use std::os::unix::fs::PermissionsExt;
                        fs::set_permissions(&path, fs::Permissions::from_mode(mode))
                            .map_err(|e| e.to_string())?;
                    }
                    if fs::read(&path).map_err(|e| e.to_string())? != bytes {
                        return Err(format!("恢复校验失败：{}", path.display()));
                    }
                }
                None => match fs::remove_file(&path) {
                    Ok(()) => (),
                    Err(e) if e.kind() == ErrorKind::NotFound => (),
                    Err(e) => {
                        return Err(format!("无法移除接管创建的文件 {}：{e}", path.display()))
                    }
                },
            }
        }
        if remove {
            fs::remove_file(manifest).map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}

pub(super) fn custom_pending() -> Result<Vec<String>, String> {
    let entries = match fs::read_dir(dir()) {
        Ok(entries) => entries,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(vec![]),
        Err(e) => return Err(e.to_string()),
    };
    Ok(entries
        .filter_map(Result::ok)
        .filter_map(|entry| entry.path().file_stem()?.to_str().map(str::to_owned))
        .filter(|id| id.starts_with("custom-") && uuid::Uuid::parse_str(&id[7..]).is_ok())
        .collect())
}

fn read_optional(path: &Path) -> Result<Option<Vec<u8>>, String> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("无法读取 {}：{e}", path.display())),
    }
}
