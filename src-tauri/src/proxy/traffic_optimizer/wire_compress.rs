use super::config::BodyCompressionMode;
use crate::proxy::ProxyError;
use std::collections::HashSet;
use std::io::Write;

/// 低于该阈值的明文 JSON 请求不启用传输压缩，避免小包额外 CPU 开销。
pub const MIN_WIRE_COMPRESS_BYTES: usize = 16 * 1024;

/// 选出本次上游发送应尝试的 `Content-Encoding`。
///
/// 仅在确认尚未被该供应商拒绝、且正文足够大时启用。
pub fn choose_wire_encoding(
    mode: BodyCompressionMode,
    raw_len: usize,
    client_used_zstd: bool,
    rejected_encodings: &HashSet<String>,
) -> Option<&'static str> {
    if raw_len < MIN_WIRE_COMPRESS_BYTES {
        return None;
    }
    match mode {
        BodyCompressionMode::Off => None,
        BodyCompressionMode::Zstd => (!rejected_encodings.contains("zstd")).then_some("zstd"),
        BodyCompressionMode::Gzip => (!rejected_encodings.contains("gzip")).then_some("gzip"),
        BodyCompressionMode::Auto => {
            if client_used_zstd && !rejected_encodings.contains("zstd") {
                Some("zstd")
            } else if !rejected_encodings.contains("gzip") {
                Some("gzip")
            } else if !rejected_encodings.contains("zstd") {
                Some("zstd")
            } else {
                None
            }
        }
    }
}

/// 压缩 HTTP 请求体。若压缩后体积未减少至少 3%，返回 `None` 保留明文。
pub fn compress_request_body(body: &[u8], encoding: &str) -> Result<Option<Vec<u8>>, std::io::Error> {
    if body.len() < MIN_WIRE_COMPRESS_BYTES {
        return Ok(None);
    }
    let compressed = match encoding {
        "gzip" => {
            let mut encoder = flate2::write::GzEncoder::new(
                Vec::with_capacity(body.len() / 2),
                flate2::Compression::new(4),
            );
            encoder.write_all(body)?;
            encoder.finish()?
        }
        "zstd" => zstd::stream::encode_all(std::io::Cursor::new(body), 3)?,
        _ => return Ok(None),
    };
    // 只有真正减小传输体积（至少 3%）才使用压缩体
    if compressed.len().saturating_mul(100) < body.len().saturating_mul(97) {
        Ok(Some(compressed))
    } else {
        Ok(None)
    }
}

/// 判断上游报错是否因不支持请求体 `Content-Encoding`（gzip/zstd）引起。
/// 命中后调用方立即缓存该供应商不支持此编码，并用明文请求无缝重试一次。
pub fn is_content_encoding_rejection(error: &ProxyError) -> bool {
    let ProxyError::UpstreamError { status, body } = error else {
        return false;
    };
    if matches!(*status, 415 | 501) {
        return true;
    }
    if !matches!(*status, 400 | 422) {
        return false;
    }
    let lower = body.as_deref().unwrap_or("").to_ascii_lowercase();
    const HINTS: &[&str] = &[
        "content-encoding",
        "unsupported encoding",
        "gzip",
        "zstd",
        "decompress",
        "invalid character '\\x1f'",
        "invalid character '\u{1f}'",
        "invalid json",
        "json parse",
        "unexpected token",
        "syntaxerror",
        "malformed json",
        "could not parse",
        "failed to decode",
        "expected value at line 1 column 1",
    ];
    HINTS.iter().any(|hint| lower.contains(hint))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compresses_large_json_payload_with_gzip_and_zstd() {
        let payload = format!(
            r#"{{"model":"gpt-5.3-codex","input":[{}]}}"#,
            (0..800)
                .map(|i| format!(r#"{{"type":"message","role":"user","content":"line {i} repeated content"}}"#))
                .collect::<Vec<_>>()
                .join(",")
        );
        let raw = payload.as_bytes();
        assert!(raw.len() > MIN_WIRE_COMPRESS_BYTES);

        let gz = compress_request_body(raw, "gzip").unwrap().unwrap();
        let zs = compress_request_body(raw, "zstd").unwrap().unwrap();
        assert!(gz.len() < raw.len() / 5);
        assert!(zs.len() < raw.len() / 5);
    }

    #[test]
    fn skips_small_payloads() {
        let small = br#"{"hello":"world"}"#;
        assert!(compress_request_body(small, "gzip").unwrap().is_none());
        assert!(compress_request_body(small, "zstd").unwrap().is_none());
    }

    #[test]
    fn detects_encoding_rejection_statuses_and_messages() {
        assert!(is_content_encoding_rejection(&ProxyError::UpstreamError {
            status: 415,
            body: None,
        }));
        assert!(is_content_encoding_rejection(&ProxyError::UpstreamError {
            status: 400,
            body: Some(r#"{"error":"invalid json: unexpected token"}"#.into()),
        }));
        assert!(!is_content_encoding_rejection(&ProxyError::UpstreamError {
            status: 400,
            body: Some(r#"{"error":"model_not_found"}"#.into()),
        }));
    }
}
