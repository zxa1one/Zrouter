use std::{
    fs::{self, File, OpenOptions},
    io::{self, ErrorKind},
    path::Path,
};

use crate::{config, proxy::types::DEFAULT_LISTEN_PORT, Database};

/// Move the earlier Zrouter data as a unit, including any SQLite WAL and
/// client recovery manifests. The old app uses the same exclusive lock file.
pub(super) fn prepare(dir: &Path) -> io::Result<File> {
    let legacy = dir.with_file_name(".cc-route");
    if !is_private_directory(dir)? && is_private_directory(&legacy)? {
        let lock = instance_lock(&legacy)?;
        // Windows cannot rename a directory with an open child file handle.
        // The desktop single-instance guard already serializes startup here.
        #[cfg(windows)]
        drop(lock);
        fs::rename(&legacy, dir)?;
        #[cfg(windows)]
        return instance_lock(dir);
        #[cfg(not(windows))]
        return Ok(lock);
    }

    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(dir)?;
    instance_lock(dir)
}

fn is_private_directory(dir: &Path) -> io::Result<bool> {
    let metadata = match fs::symlink_metadata(dir) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    if !metadata.is_dir() || config::is_cc_switch_path(dir) {
        return Err(io::Error::other(format!(
            "Zrouter 数据目录必须是独立的实际目录：{}",
            dir.display()
        )));
    }

    // These files can be opened in place by SQLite or the device store.
    for name in [
        "cc-switch.db",
        "cc-switch.db-shm",
        "cc-switch.db-wal",
        "cc-switch.db-journal",
        "settings.json",
        "live-state.json",
        "zrouter.lock",
    ] {
        let path = dir.join(name);
        if let Ok(file) = fs::symlink_metadata(&path) {
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                if file.nlink() != 1 {
                    return Err(io::Error::other(format!(
                        "Zrouter 拒绝使用链接文件：{}",
                        path.display()
                    )));
                }
            }
            if !file.is_file() {
                return Err(io::Error::other(format!(
                    "Zrouter 拒绝使用非常规文件：{}",
                    path.display()
                )));
            }
        }
    }
    let backups = dir.join("backups");
    let takeover = backups.join("zrouter-takeover");
    for path in [backups, takeover] {
        match fs::symlink_metadata(&path) {
            Ok(meta) if !meta.is_dir() => {
                return Err(io::Error::other(format!(
                    "Zrouter 备份目录必须是实际目录：{}",
                    path.display()
                )));
            }
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(true)
}

fn instance_lock(dir: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.create(true).truncate(false).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_SHARE_READ;
        options.share_mode(FILE_SHARE_READ);
    }
    let file = options.open(dir.join("zrouter.lock"))?;
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        // The OS releases the advisory lock on process termination.
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(io::Error::other(
                "Zrouter 已在运行，请先退出旧版再打开新版本。",
            ));
        }
    }
    Ok(file)
}

pub(super) async fn upgrade_listener(db: &Database) -> Result<(), String> {
    if db.get_setting("zrouter.listen-port-v2")?.is_none() {
        let mut config = db.get_global_proxy_config().await?;
        if config.listen_port == 15721 {
            config.listen_port = DEFAULT_LISTEN_PORT;
        }
        config.enable_logging = true;
        db.update_global_proxy_config(config).await?;
        db.set_setting("zrouter.listen-port-v2", "1")?;
    }
    if db.get_setting("zrouter.upgraded")?.is_none() {
        db.set_setting("zrouter.upgraded", "1")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[serial_test::serial]
    fn migrates_only_cc_route_with_locked_database_wal_and_recovery_manifests() {
        let home = crate::test_support::TempUserHome::new();
        let cc_switch = home.path().join(".cc-switch");
        let old = home.path().join(".cc-route");
        let new = config::get_device_config_dir();
        fs::create_dir(&cc_switch).unwrap();
        fs::write(cc_switch.join("cc-switch.db"), b"CC Switch").unwrap();
        fs::create_dir_all(old.join("backups/zrouter-takeover")).unwrap();
        fs::write(
            old.join("backups/zrouter-takeover/claude.json"),
            b"snapshot",
        )
        .unwrap();
        fs::write(old.join("cc-switch.db-wal"), b"wal").unwrap();

        let running = instance_lock(&old).unwrap();
        #[cfg(any(unix, windows))]
        assert!(prepare(&new).is_err());
        assert!(old.exists());
        drop(running);
        let new_lock = prepare(&new).unwrap();

        assert!(!old.exists());
        assert_eq!(fs::read(new.join("cc-switch.db-wal")).unwrap(), b"wal");
        assert_eq!(
            fs::read(new.join("backups/zrouter-takeover/claude.json")).unwrap(),
            b"snapshot"
        );
        assert_eq!(
            fs::read(cc_switch.join("cc-switch.db")).unwrap(),
            b"CC Switch"
        );
        #[cfg(any(unix, windows))]
        assert!(instance_lock(&new).is_err());
        drop(new_lock);
    }

    #[test]
    #[cfg(unix)]
    #[serial_test::serial]
    fn refuses_links_to_cc_switch_data() {
        use std::os::unix::fs::symlink;

        let home = crate::test_support::TempUserHome::new();
        let cc_switch = home.path().join(".cc-switch");
        let new = config::get_device_config_dir();
        fs::create_dir_all(cc_switch.join("backups")).unwrap();
        fs::write(cc_switch.join("cc-switch.db"), b"CC Switch").unwrap();

        symlink(&cc_switch, &new).unwrap();
        assert!(prepare(&new).is_err());
        fs::remove_file(&new).unwrap();
        fs::create_dir(&new).unwrap();
        symlink(cc_switch.join("backups"), new.join("backups")).unwrap();
        assert!(prepare(&new).is_err());
        assert_eq!(
            fs::read(cc_switch.join("cc-switch.db")).unwrap(),
            b"CC Switch"
        );
        assert!(!cc_switch.join("zrouter.lock").exists());
    }

    #[tokio::test]
    async fn upgrades_old_default_once_and_preserves_custom_ports() {
        for (old, expected) in [(15721, DEFAULT_LISTEN_PORT), (23456, 23456)] {
            let db = Database::memory().unwrap();
            let mut settings = db.get_global_proxy_config().await.unwrap();
            assert_eq!(settings.listen_port, DEFAULT_LISTEN_PORT);
            settings.listen_port = old;
            db.update_global_proxy_config(settings).await.unwrap();

            upgrade_listener(&db).await.unwrap();
            let mut settings = db.get_global_proxy_config().await.unwrap();
            assert_eq!(settings.listen_port, expected);
            settings.listen_port = 24567;
            db.update_global_proxy_config(settings).await.unwrap();
            upgrade_listener(&db).await.unwrap();
            assert_eq!(
                db.get_global_proxy_config().await.unwrap().listen_port,
                24567
            );
        }
    }
}
