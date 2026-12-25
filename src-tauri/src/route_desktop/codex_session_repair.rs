//! Codex 会话离线兼容修复：将 Zrouter 第三方压缩写入本地 rollout 的
//! `ccswitch-compaction-v1:` 密文（及第三方思维链 `ccswitch-*` 密文）还原为
//! Codex 官方直连与所有 Zrouter 线路都原生兼容的标准格式。
//!
//! 关键安全保证：
//! - 仅修改结构化的 `compacted.payload.replacement_history` 与 `response_item.payload`
//!   中由 Zrouter/CC Switch 签发的 `ccswitch-*` 条目；绝不改动普通对话正文、绝不改动
//!   OpenAI 原生 `gAAAA...` 密文；
//! - 行数绝对不变，且通过行末 JSON 空白填充严格保持逐行字节长度不变（当新行不长于原行时），
//!   保证 Codex `thread_history_1.sqlite` 中的 `rollout_ordinal` / `rollout_byte_offset`
//!   与 `next_rollout_byte_offset` 索引完全对齐；
//! - 流式扫描 + 同目录临时文件 + `sync_all` + 原子 `rename`，并保留原文件权限；
//! - 完全幂等：修复后的会话再次走官方直连或 Zrouter（HTTP / WebSocket）均可正常续接。

use std::fs::{self, File};
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::{Duration, Instant, SystemTime};

use aho_corasick::AhoCorasick;
use serde::Serialize;
use serde_json::{json, Value};

use crate::proxy::providers::codex_compaction::{
    decode_compaction_summary, is_ccswitch_envelope, is_compaction_item, user_message_item,
    SUMMARY_PREFIX,
};

const CCSWITCH_FAST_NEEDLE: &str = "ccswitch-";
const SHORT_SUMMARY_PREFIX: &str = "Summary of earlier conversation:";
const SCAN_CHUNK_BYTES: usize = 256 * 1024;
const SCAN_OVERLAP_BYTES: usize = 32;

/// 断开接管时的自动修复窗口：覆盖最近 30 天内有写入的会话，并设置时间预算避免拖慢退出。
const AUTO_REPAIR_MAX_AGE: Duration = Duration::from_secs(30 * 24 * 60 * 60);
const AUTO_REPAIR_TIME_BUDGET: Duration = Duration::from_secs(3);

static NEEDLE_FINDER: LazyLock<AhoCorasick> = LazyLock::new(|| {
    AhoCorasick::new([CCSWITCH_FAST_NEEDLE]).expect("static needle must compile")
});

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CodexSessionRepairReport {
    pub scanned_files: usize,
    pub repaired_files: usize,
    pub repaired_compaction_items: usize,
    pub repaired_reasoning_items: usize,
    pub exact_length_preserved_files: usize,
    pub skipped_files: usize,
    pub timed_out: bool,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct RepairOptions {
    pub include_archived: bool,
    pub max_age: Option<Duration>,
    pub time_budget: Option<Duration>,
    pub backup_dir: Option<PathBuf>,
}

struct LineRepair {
    bytes: Vec<u8>,
    compaction_items: usize,
    reasoning_items: usize,
    exact_length: bool,
}

/// 断开 Codex 接管或停止路由时调用：自动修复最近 30 天内活跃会话中的 Zrouter 专用密文。
pub(crate) fn repair_codex_sessions_for_detach() -> CodexSessionRepairReport {
    let codex_dir = crate::codex_config::get_codex_config_dir();
    repair_codex_sessions_in_dir(
        &codex_dir,
        &RepairOptions {
            include_archived: false,
            max_age: Some(AUTO_REPAIR_MAX_AGE),
            time_budget: Some(AUTO_REPAIR_TIME_BUDGET),
            backup_dir: None,
        },
    )
}

/// 用户手动触发的全量修复：扫描 `sessions/` 与 `archived_sessions/` 下所有 Codex 会话。
pub(crate) fn repair_all_codex_sessions() -> CodexSessionRepairReport {
    let codex_dir = crate::codex_config::get_codex_config_dir();
    repair_codex_sessions_in_dir(
        &codex_dir,
        &RepairOptions {
            include_archived: true,
            max_age: None,
            time_budget: None,
            backup_dir: None,
        },
    )
}

pub(crate) fn repair_codex_sessions_in_dir(
    codex_dir: &Path,
    options: &RepairOptions,
) -> CodexSessionRepairReport {
    let mut report = CodexSessionRepairReport::default();
    let mut roots = vec![codex_dir.join("sessions")];
    if options.include_archived {
        roots.push(codex_dir.join("archived_sessions"));
    }

    let files = collect_rollout_files(&roots, options.max_age);
    let started = Instant::now();

    for path in files {
        if options
            .time_budget
            .is_some_and(|budget| started.elapsed() >= budget)
        {
            report.timed_out = true;
            break;
        }
        report.scanned_files += 1;
        match repair_rollout_file(&path, options.backup_dir.as_deref()) {
            Ok(Some(file_report)) => {
                report.repaired_files += 1;
                report.repaired_compaction_items += file_report.compaction_items;
                report.repaired_reasoning_items += file_report.reasoning_items;
                if file_report.exact_length_preserved {
                    report.exact_length_preserved_files += 1;
                }
            }
            Ok(None) => {}
            Err(err) => {
                report.skipped_files += 1;
                log::warn!(
                    "[CodexSessionRepair] 跳过文件 {}: {err}",
                    path.display()
                );
            }
        }
    }

    report
}

struct SingleFileRepair {
    compaction_items: usize,
    reasoning_items: usize,
    exact_length_preserved: bool,
}

fn collect_rollout_files(roots: &[PathBuf], max_age: Option<Duration>) -> Vec<PathBuf> {
    let cutoff = max_age.and_then(|age| SystemTime::now().checked_sub(age));
    let mut found: Vec<(SystemTime, PathBuf)> = Vec::new();
    let mut stack: Vec<PathBuf> = roots.iter().filter(|p| p.is_dir()).cloned().collect();

    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if ft.is_symlink() {
                continue;
            }
            let path = entry.path();
            if ft.is_dir() {
                stack.push(path);
                continue;
            }
            if !ft.is_file() {
                continue;
            }
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if name.starts_with('.') || !name.ends_with(".jsonl") {
                continue;
            }
            let Ok(meta) = entry.metadata() else {
                continue;
            };
            let modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
            if cutoff.is_some_and(|min_ts| modified < min_ts) {
                continue;
            }
            found.push((modified, path));
        }
    }

    // 最近修改的会话优先修复，确保即使触达时间预算也能优先覆盖当前活跃对话。
    found.sort_by(|a, b| b.0.cmp(&a.0));
    found.into_iter().map(|(_, path)| path).collect()
}

fn file_contains_needle(path: &Path) -> std::io::Result<bool> {
    let mut file = File::open(path)?;
    let mut buf = vec![0u8; SCAN_CHUNK_BYTES + SCAN_OVERLAP_BYTES];
    let mut carry = 0usize;

    loop {
        let read = file.read(&mut buf[carry..])?;
        if read == 0 {
            return Ok(false);
        }
        let valid = carry + read;
        if NEEDLE_FINDER.find(&buf[..valid]).is_some() {
            return Ok(true);
        }
        if valid > SCAN_OVERLAP_BYTES {
            buf.copy_within(valid - SCAN_OVERLAP_BYTES..valid, 0);
            carry = SCAN_OVERLAP_BYTES;
        } else {
            carry = valid;
        }
    }
}

fn file_needs_structural_repair(path: &Path) -> std::io::Result<bool> {
    if !file_contains_needle(path)? {
        return Ok(false);
    }
    let mut reader = BufReader::with_capacity(SCAN_CHUNK_BYTES, File::open(path)?);
    let mut line = Vec::new();
    loop {
        line.clear();
        let read = reader.read_until(b'\n', &mut line)?;
        if read == 0 {
            return Ok(false);
        }
        if NEEDLE_FINDER.find(&line).is_some() && repair_rollout_line(&line).is_some() {
            return Ok(true);
        }
    }
}

fn repair_rollout_file(
    path: &Path,
    backup_dir: Option<&Path>,
) -> std::io::Result<Option<SingleFileRepair>> {
    if !file_needs_structural_repair(path)? {
        return Ok(None);
    }

    let orig_meta = fs::metadata(path)?;
    let orig_permissions = orig_meta.permissions();
    let parent = path.parent().ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "missing parent directory")
    })?;

    if let Some(dir) = backup_dir {
        fs::create_dir_all(dir)?;
        if let Some(file_name) = path.file_name() {
            let backup_path = dir.join(file_name);
            if !backup_path.exists() {
                fs::copy(path, &backup_path)?;
            }
        }
    }

    let temp = tempfile::Builder::new()
        .prefix(".zrouter-repair-")
        .suffix(".tmp")
        .tempfile_in(parent)?;

    let mut compaction_items = 0usize;
    let mut reasoning_items = 0usize;
    let mut exact_length_preserved = true;

    // 注意：必须在 temp.persist(path) 之前释放源文件 reader 句柄；
    // Windows 下若同一进程仍持有目标文件句柄，原子替换会触发共享冲突失败。
    {
        let mut reader = BufReader::with_capacity(SCAN_CHUNK_BYTES, File::open(path)?);
        let mut writer = BufWriter::with_capacity(SCAN_CHUNK_BYTES, temp.as_file());
        let mut line = Vec::new();
        loop {
            line.clear();
            let read = reader.read_until(b'\n', &mut line)?;
            if read == 0 {
                break;
            }
            if NEEDLE_FINDER.find(&line).is_some() {
                if let Some(repaired) = repair_rollout_line(&line) {
                    // 落盘前校验修复后的单行依然是合法 JSON，杜绝写入损坏数据。
                    serde_json::from_slice::<serde::de::IgnoredAny>(&repaired.bytes).map_err(
                        |e| std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()),
                    )?;
                    writer.write_all(&repaired.bytes)?;
                    compaction_items += repaired.compaction_items;
                    reasoning_items += repaired.reasoning_items;
                    exact_length_preserved &= repaired.exact_length;
                    continue;
                }
            }
            writer.write_all(&line)?;
        }
        writer.flush()?;
    }

    if compaction_items == 0 && reasoning_items == 0 {
        return Ok(None);
    }

    temp.as_file().sync_all()?;
    temp.as_file().set_permissions(orig_permissions)?;
    temp.persist(path).map_err(|e| e.error)?;

    Ok(Some(SingleFileRepair {
        compaction_items,
        reasoning_items,
        exact_length_preserved,
    }))
}

fn line_ending(raw: &[u8]) -> &'static [u8] {
    if raw.ends_with(b"\r\n") {
        b"\r\n"
    } else if raw.ends_with(b"\n") {
        b"\n"
    } else {
        b""
    }
}

fn serialize_with_optional_padding(
    value: &Value,
    orig_len: usize,
    ending: &[u8],
) -> Option<(Vec<u8>, bool)> {
    let mut out = serde_json::to_vec(value).ok()?;
    let total_without_pad = out.len() + ending.len();
    if total_without_pad <= orig_len {
        let pad = orig_len - total_without_pad;
        out.reserve(pad + ending.len());
        out.resize(out.len() + pad, b' ');
        out.extend_from_slice(ending);
        Some((out, true))
    } else {
        out.extend_from_slice(ending);
        Some((out, false))
    }
}

fn is_ccswitch_reasoning_item(item: &Value) -> bool {
    item.get("type").and_then(Value::as_str) == Some("reasoning")
        && item
            .get("encrypted_content")
            .and_then(Value::as_str)
            .is_some_and(is_ccswitch_envelope)
}

fn own_compaction_summary(item: &Value) -> Option<String> {
    if !is_compaction_item(item) {
        return None;
    }
    item.get("encrypted_content")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .and_then(decode_compaction_summary)
}

fn compaction_plain_message(prefix: &str, summary: &str) -> Value {
    if prefix.is_empty() {
        user_message_item(summary)
    } else {
        user_message_item(&format!("{prefix}\n{summary}"))
    }
}

fn clean_remote_compaction_metadata(meta: &mut Value) {
    if let Some(obj) = meta.as_object_mut() {
        obj.remove("compaction_without_file_error_sources");
        obj.remove("compaction_model_hash");
    }
}

fn apply_compacted_repair(doc: &Value, prefix: &str) -> Option<(Value, usize, usize)> {
    let mut cloned = doc.clone();
    let payload = cloned.get_mut("payload")?.as_object_mut()?;
    let orig_history_len = payload
        .get("replacement_history")
        .and_then(Value::as_array)
        .map(Vec::len)?;
    let has_parallel_meta = payload
        .get("replacement_history_metadata")
        .and_then(Value::as_array)
        .is_some_and(|meta| meta.len() == orig_history_len);

    let history = payload
        .get_mut("replacement_history")
        .and_then(Value::as_array_mut)?;
    let old_history = std::mem::take(history);
    let old_meta = if has_parallel_meta {
        payload
            .get_mut("replacement_history_metadata")
            .and_then(Value::as_array_mut)
            .map(std::mem::take)
    } else {
        None
    };

    let mut new_history = Vec::with_capacity(old_history.len());
    let mut new_meta = old_meta.as_ref().map(|m| Vec::with_capacity(m.len()));
    let mut meta_iter = old_meta.into_iter().flatten();
    let mut compaction_items = 0usize;
    let mut reasoning_items = 0usize;

    for item in old_history {
        let mut meta_entry = meta_iter.next();
        if let Some(summary) = own_compaction_summary(&item) {
            compaction_items += 1;
            new_history.push(compaction_plain_message(prefix, &summary));
            if let Some(mut m) = meta_entry.take() {
                clean_remote_compaction_metadata(&mut m);
                if let Some(ref mut out_meta) = new_meta {
                    out_meta.push(m);
                }
            }
            continue;
        }
        if is_ccswitch_reasoning_item(&item) {
            reasoning_items += 1;
            // 同时丢弃平行 metadata 条目，保持两数组 1:1 对齐。
            continue;
        }
        new_history.push(item);
        if let (Some(m), Some(ref mut out_meta)) = (meta_entry, new_meta.as_mut()) {
            out_meta.push(m);
        }
    }

    if compaction_items == 0 && reasoning_items == 0 {
        return None;
    }

    payload.insert("replacement_history".to_string(), Value::Array(new_history));
    if let Some(out_meta) = new_meta {
        payload.insert(
            "replacement_history_metadata".to_string(),
            Value::Array(out_meta),
        );
    }

    Some((cloned, compaction_items, reasoning_items))
}

fn apply_response_item_repair(doc: &Value, prefix: &str) -> Option<(Value, usize, usize)> {
    let payload = doc.get("payload")?;
    if let Some(summary) = own_compaction_summary(payload) {
        let mut cloned = doc.clone();
        cloned["payload"] = compaction_plain_message(prefix, &summary);
        return Some((cloned, 1, 0));
    }
    if is_ccswitch_reasoning_item(payload) {
        // 保留整行以维持 rollout 行号（ordinal）与字节偏移，改写为 Codex 忽略的 ResponseItem::Other。
        let mut cloned = doc.clone();
        cloned["payload"] = json!({ "type": "other" });
        return Some((cloned, 0, 1));
    }
    None
}

fn repair_rollout_line(raw: &[u8]) -> Option<LineRepair> {
    let doc: Value = serde_json::from_slice(raw).ok()?;
    let line_type = doc.get("type").and_then(Value::as_str)?;
    let ending = line_ending(raw);

    let build = |prefix: &str| -> Option<(Value, usize, usize)> {
        match line_type {
            "compacted" => apply_compacted_repair(&doc, prefix),
            "response_item" => apply_response_item_repair(&doc, prefix),
            _ => None,
        }
    };

    let (primary_doc, compaction_items, reasoning_items) = build(SUMMARY_PREFIX)?;
    let (primary_bytes, exact_length) =
        serialize_with_optional_padding(&primary_doc, raw.len(), ending)?;
    if exact_length {
        return Some(LineRepair {
            bytes: primary_bytes,
            compaction_items,
            reasoning_items,
            exact_length: true,
        });
    }

    // 极短摘要场景下优先尝试简短前缀以保持逐行字节长度不变，避免偏移 Codex SQLite 投影索引；
    // 若仍超出原行长度则回退完整 SUMMARY_PREFIX，绝不截断任何摘要正文。
    if compaction_items > 0 {
        if let Some((short_doc, c, r)) = build(SHORT_SUMMARY_PREFIX) {
            if let Some((short_bytes, true)) =
                serialize_with_optional_padding(&short_doc, raw.len(), ending)
            {
                return Some(LineRepair {
                    bytes: short_bytes,
                    compaction_items: c,
                    reasoning_items: r,
                    exact_length: true,
                });
            }
        }
    }

    Some(LineRepair {
        bytes: primary_bytes,
        compaction_items,
        reasoning_items,
        exact_length: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proxy::providers::codex_compaction::encode_compaction_summary;

    #[test]
    fn repairs_compacted_ccswitch_item_with_exact_byte_length_and_parallel_metadata() {
        let summary = "## 当前任务\n\n".to_string() + &"用户正在排查双向切换兼容性并测试长上下文摘要。".repeat(30);
        let encoded = encode_compaction_summary(&summary);
        let line = json!({
            "timestamp": "2026-12-23T00:34:12.052Z",
            "ordinal": 2716,
            "type": "compacted",
            "payload": {
                "message": "",
                "replacement_history": [
                    {
                        "type": "message",
                        "id": "msg_1",
                        "role": "user",
                        "content": [{ "type": "input_text", "text": "hi" }]
                    },
                    {
                        "type": "compaction",
                        "id": "cmp_c5a4b29ebd6640abaaef45492dd9e447",
                        "encrypted_content": encoded
                    }
                ],
                "replacement_history_metadata": [
                    { "history_sequence": 1, "client_authored": true },
                    {
                        "history_sequence": 1068,
                        "sampled_through_sequence": 1055,
                        "client_authored": false,
                        "compaction_without_file_error_sources": true,
                        "compaction_model_hash": "3000"
                    }
                ]
            }
        });
        let raw = format!("{}\n", serde_json::to_string(&line).unwrap());
        let repaired = repair_rollout_line(raw.as_bytes()).expect("should repair");

        assert_eq!(repaired.compaction_items, 1);
        assert_eq!(repaired.reasoning_items, 0);
        assert!(repaired.exact_length, "byte length must remain unchanged");
        assert_eq!(repaired.bytes.len(), raw.len());
        assert!(repaired.bytes.ends_with(b"\n"));

        let parsed: Value = serde_json::from_slice(&repaired.bytes).unwrap();
        let rh = parsed["payload"]["replacement_history"].as_array().unwrap();
        assert_eq!(rh.len(), 2);
        assert_eq!(rh[1]["type"], "message");
        assert_eq!(rh[1]["role"], "user");
        let text = rh[1]["content"][0]["text"].as_str().unwrap();
        assert!(text.starts_with(SUMMARY_PREFIX));
        assert!(text.contains(&summary));

        let meta = parsed["payload"]["replacement_history_metadata"]
            .as_array()
            .unwrap();
        assert_eq!(meta.len(), 2);
        assert_eq!(meta[1]["history_sequence"], 1068);
        assert!(meta[1].get("compaction_model_hash").is_none());
        assert!(meta[1]
            .get("compaction_without_file_error_sources")
            .is_none());

        // 幂等性：修复后再跑一遍不再触发改动。
        assert!(repair_rollout_line(&repaired.bytes).is_none());
    }

    #[test]
    fn preserves_native_openai_encrypted_items_and_plain_chat_mentions() {
        let native_compacted = format!(
            "{}\n",
            json!({
                "timestamp": "2026-12-23T00:00:00Z",
                "type": "compacted",
                "payload": {
                    "replacement_history": [
                        { "type": "compaction", "id": "cmp_native", "encrypted_content": "gAAAAABrEl8KqZKyc1VUq5O0" },
                        { "type": "reasoning", "id": "rs_native", "encrypted_content": "gAAAAABrKxcpdmcp" }
                    ]
                }
            })
        );
        assert!(repair_rollout_line(native_compacted.as_bytes()).is_none());

        let chat_mention = format!(
            "{}\n",
            json!({
                "timestamp": "2026-12-23T00:00:00Z",
                "type": "response_item",
                "payload": {
                    "type": "message",
                    "role": "assistant",
                    "content": [{ "type": "output_text", "text": "we found ccswitch-compaction-v1:abc in logs" }]
                }
            })
        );
        assert!(repair_rollout_line(chat_mention.as_bytes()).is_none());
    }

    #[test]
    fn repairs_response_item_compaction_and_ccswitch_reasoning_without_shifting_offsets() {
        let tmp = tempfile::tempdir().unwrap();
        let sessions = tmp.path().join("sessions/2026/12/24");
        fs::create_dir_all(&sessions).unwrap();
        let rollout = sessions.join("rollout-2026-12-24T12-00-00-test.jsonl");

        let long_summary = "阶段总结：".to_string() + &"完成了客户端代理切换与流量统计验证。".repeat(25);
        let line1 = format!("{}\n", json!({ "type": "session_meta", "payload": { "id": "t1" } }));
        let line2 = format!(
            "{}\n",
            json!({
                "type": "response_item",
                "payload": {
                    "type": "compaction",
                    "id": "cmp_1",
                    "encrypted_content": encode_compaction_summary(&long_summary)
                }
            })
        );
        let line3 = format!(
            "{}\n",
            json!({
                "type": "response_item",
                "payload": {
                    "type": "reasoning",
                    "id": "rs_claude",
                    "summary": [],
                    "encrypted_content": "ccswitch-anthropic-thinking-v1:eyJ0eXBlIjoidGhpbmtpbmciLCJ0aGlua2luZyI6Inh4eCJ9"
                }
            })
        );
        let line4 = format!(
            "{}\n",
            json!({
                "type": "response_item",
                "payload": {
                    "type": "reasoning",
                    "id": "rs_openai",
                    "encrypted_content": "gAAAAABrKxcpdmcp"
                }
            })
        );
        let original = format!("{line1}{line2}{line3}{line4}");
        let line4_offset = line1.len() + line2.len() + line3.len();
        fs::write(&rollout, &original).unwrap();

        let report = repair_codex_sessions_in_dir(
            tmp.path(),
            &RepairOptions {
                include_archived: true,
                max_age: None,
                time_budget: None,
                backup_dir: None,
            },
        );
        assert_eq!(report.scanned_files, 1);
        assert_eq!(report.repaired_files, 1);
        assert_eq!(report.repaired_compaction_items, 1);
        assert_eq!(report.repaired_reasoning_items, 1);
        assert_eq!(report.exact_length_preserved_files, 1);

        let after = fs::read(&rollout).unwrap();
        assert_eq!(after.len(), original.len());
        assert_eq!(&after[line4_offset..], line4.as_bytes());

        let lines: Vec<Value> = after
            .split(|&b| b == b'\n')
            .filter(|s| !s.is_empty())
            .map(|s| serde_json::from_slice(s).unwrap())
            .collect();
        assert_eq!(lines.len(), 4);
        assert_eq!(lines[1]["payload"]["type"], "message");
        assert!(lines[1]["payload"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains(&long_summary));
        assert_eq!(lines[2]["payload"]["type"], "other");
        assert_eq!(lines[3]["payload"]["encrypted_content"], "gAAAAABrKxcpdmcp");

        // 第二次运行完全幂等
        let second = repair_codex_sessions_in_dir(tmp.path(), &RepairOptions::default());
        assert_eq!(second.repaired_files, 0);
    }

    #[test]
    fn short_summary_uses_concise_prefix_to_preserve_length_without_truncating() {
        let short_summary = "continue working on task";
        let line = json!({
            "type": "compacted",
            "payload": {
                "replacement_history": [
                    {
                        "type": "compaction",
                        "id": "cmp_short",
                        "encrypted_content": encode_compaction_summary(short_summary)
                    }
                ]
            }
        });
        let raw = format!("{}\n", serde_json::to_string(&line).unwrap());
        let repaired = repair_rollout_line(raw.as_bytes()).unwrap();
        let parsed: Value = serde_json::from_slice(&repaired.bytes).unwrap();
        let text = parsed["payload"]["replacement_history"][0]["content"][0]["text"]
            .as_str()
            .unwrap();
        assert!(text.contains(short_summary));
    }
}
