use base64::{engine::general_purpose::STANDARD, Engine};
use ring::{
    aead,
    rand::{SecureRandom, SystemRandom},
};
use serde_json::{json, Value};

const MARKER: &str = "zrouterEncryptedV1";

pub(super) fn is_encrypted(value: &Value) -> bool {
    value.get(MARKER).is_some()
}

pub(super) fn seal(id: &str, value: &Value) -> Result<Value, String> {
    let key = key(true)?;
    let mut nonce = [0; 12];
    SystemRandom::new()
        .fill(&mut nonce)
        .map_err(|_| "无法生成加密随机数。")?;
    let mut bytes = serde_json::to_vec(value).map_err(|_| "无法保存线路。")?;
    key.seal_in_place_append_tag(
        aead::Nonce::assume_unique_for_key(nonce),
        aead::Aad::from(id),
        &mut bytes,
    )
    .map_err(|_| "无法加密线路凭据。")?;
    Ok(json!({(MARKER): STANDARD.encode([nonce.as_slice(), &bytes].concat())}))
}

pub(crate) fn open(id: &str, value: Value) -> Result<Value, String> {
    let Some(encoded) = value.get(MARKER) else {
        return Ok(value);
    };
    let invalid = "无法解密线路凭据。";
    let mut bytes = STANDARD
        .decode(encoded.as_str().ok_or(invalid)?)
        .map_err(|_| invalid)?;
    if bytes.len() < 12 + 16 {
        return Err(invalid.into());
    }
    let (nonce, payload) = bytes.split_at_mut(12);
    let key = key(false)?;
    let clear = key
        .open_in_place(
            aead::Nonce::try_assume_unique_for_key(nonce).map_err(|_| invalid)?,
            aead::Aad::from(id),
            payload,
        )
        .map_err(|_| invalid)?;
    serde_json::from_slice(clear).map_err(|_| invalid.into())
}

#[cfg(all(target_os = "macos", not(test)))]
fn key(create: bool) -> Result<aead::LessSafeKey, String> {
    use security_framework::passwords::{get_generic_password, set_generic_password};
    use std::sync::Mutex;

    static MASTER: Mutex<Option<[u8; 32]>> = Mutex::new(None);
    let mut cached = MASTER.lock().map_err(|_| "无法读取线路密钥。")?;
    if cached.is_none() {
        let service = "com.zrouter.desktop";
        let account = "line-encryption-v1";
        let bytes = match get_generic_password(service, account) {
            Ok(bytes) => bytes
                .try_into()
                .map_err(|_| "Zrouter 钥匙串密钥格式无效。")?,
            Err(error) if error.code() == -25300 && create => {
                let mut bytes = [0; 32];
                SystemRandom::new()
                    .fill(&mut bytes)
                    .map_err(|_| "无法生成线路密钥。")?;
                set_generic_password(service, account, &bytes)
                    .map_err(|_| "无法写入 macOS 钥匙串。")?;
                bytes
            }
            Err(_) => return Err("无法读取 Zrouter 的 macOS 钥匙串密钥。".into()),
        };
        *cached = Some(bytes);
    }
    aead::UnboundKey::new(&aead::AES_256_GCM, cached.as_ref().unwrap())
        .map(aead::LessSafeKey::new)
        .map_err(|_| "无法加载线路密钥。".into())
}

#[cfg(all(windows, not(test)))]
fn key(create: bool) -> Result<aead::LessSafeKey, String> {
    use std::sync::Mutex;

    static MASTER: Mutex<Option<[u8; 32]>> = Mutex::new(None);
    let mut cached = MASTER.lock().map_err(|_| "无法读取线路密钥。")?;
    if cached.is_none() {
        let target = "com.zrouter.desktop:line-encryption-v1";
        let bytes = match windows_credential::read(target)? {
            Some(bytes) => bytes,
            None if create => {
                let mut bytes = [0; 32];
                SystemRandom::new()
                    .fill(&mut bytes)
                    .map_err(|_| "无法生成线路密钥。")?;
                windows_credential::write(target, &bytes)?;
                bytes
            }
            None => return Err("Windows 凭据管理器中没有 Zrouter 线路密钥。".into()),
        };
        *cached = Some(bytes);
    }
    aead::UnboundKey::new(&aead::AES_256_GCM, cached.as_ref().unwrap())
        .map(aead::LessSafeKey::new)
        .map_err(|_| "无法加载线路密钥。".into())
}

#[cfg(windows)]
mod windows_credential {
    use std::ptr;
    use windows_sys::Win32::{
        Foundation::{GetLastError, ERROR_NOT_FOUND},
        Security::Credentials::{
            CredFree, CredReadW, CredWriteW, CREDENTIALW, CRED_PERSIST_LOCAL_MACHINE, CRED_TYPE_GENERIC,
        },
    };

    fn wide(value: &str) -> Vec<u16> {
        value.encode_utf16().chain([0]).collect()
    }

    pub(super) fn read(target: &str) -> Result<Option<[u8; 32]>, String> {
        let target = wide(target);
        let mut credential: *mut CREDENTIALW = ptr::null_mut();
        // SAFETY: target is NUL-terminated and credential is an out pointer.
        if unsafe { CredReadW(target.as_ptr(), CRED_TYPE_GENERIC, 0, &mut credential) } == 0 {
            let code = unsafe { GetLastError() };
            return if code == ERROR_NOT_FOUND {
                Ok(None)
            } else {
                Err(format!("无法读取 Windows 凭据管理器（错误码 {code}）。"))
            };
        }
        // SAFETY: CredReadW returned an owned system allocation. Copy before freeing.
        unsafe {
            let row = &*credential;
            let result = if row.CredentialBlobSize == 32 && !row.CredentialBlob.is_null() {
                let mut key = [0; 32];
                ptr::copy_nonoverlapping(row.CredentialBlob, key.as_mut_ptr(), key.len());
                Ok(Some(key))
            } else {
                Err("Windows 凭据管理器中的 Zrouter 密钥格式无效。".into())
            };
            CredFree(credential.cast());
            result
        }
    }

    pub(super) fn write(target: &str, bytes: &[u8; 32]) -> Result<(), String> {
        let mut target = wide(target);
        let mut user = wide("Zrouter");
        let credential = CREDENTIALW {
            Type: CRED_TYPE_GENERIC,
            TargetName: target.as_mut_ptr(),
            CredentialBlobSize: bytes.len() as u32,
            CredentialBlob: bytes.as_ptr().cast_mut(),
            Persist: CRED_PERSIST_LOCAL_MACHINE,
            UserName: user.as_mut_ptr(),
            ..Default::default()
        };
        // SAFETY: CredWriteW reads the buffers during the call.
        if unsafe { CredWriteW(&credential, 0) } == 0 {
            let code = unsafe { GetLastError() };
            return Err(format!("无法写入 Windows 凭据管理器（错误码 {code}）。"));
        }
        Ok(())
    }

    #[cfg(test)]
    #[test]
    fn round_trips_a_binary_master_key_in_windows_credential_manager() {
        use windows_sys::Win32::Security::Credentials::CredDeleteW;
        let target = format!("Zrouter CI:{}", uuid::Uuid::new_v4());
        let bytes = std::array::from_fn(|i| (i * 13) as u8);
        assert_eq!(read(&target).unwrap(), None);
        write(&target, &bytes).unwrap();
        let read_back = read(&target);
        let deleted = unsafe { CredDeleteW(wide(&target).as_ptr(), CRED_TYPE_GENERIC, 0) };
        assert_ne!(deleted, 0);
        assert_eq!(read_back.unwrap(), Some(bytes));
    }
}

#[cfg(all(not(any(target_os = "macos", windows)), not(test)))]
fn key(_: bool) -> Result<aead::LessSafeKey, String> {
    Err("当前系统没有可用的 Zrouter 凭据存储。".into())
}

#[cfg(test)]
fn key(_: bool) -> Result<aead::LessSafeKey, String> {
    let key = aead::UnboundKey::new(&aead::AES_256_GCM, &[42; 32]).unwrap();
    Ok(aead::LessSafeKey::new(key))
}

pub(super) fn migrate(db: &crate::Database) -> Result<(), String> {
    let mut conn = crate::database::lock_conn!(db.conn);
    let tx = conn.transaction().map_err(|e| e.to_string())?;
    let rows = {
        let mut statement = tx
            .prepare(
                "SELECT id, app_type, settings_config FROM providers
             WHERE category = 'custom' AND app_type IN ('claude', 'codex', 'gemini')",
            )
            .map_err(|e| e.to_string())?;
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })
            .map_err(|e| e.to_string())?;
        rows.collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?
    };
    let mut migrated = false;
    for (id, app, raw) in rows {
        let value: Value = serde_json::from_str(&raw).map_err(|_| "旧线路配置无法读取。")?;
        if !is_encrypted(&value) {
            let sealed = seal(&id, &value)?;
            migrated = true;
            tx.execute(
                "UPDATE providers SET settings_config = ?1 WHERE id = ?2 AND app_type = ?3",
                rusqlite::params![sealed.to_string(), id, app],
            )
            .map_err(|e| e.to_string())?;
        }
    }
    tx.commit().map_err(|e| e.to_string())?;
    if migrated {
        conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}
