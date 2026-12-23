//! 静态 PNG 截图无损重编码，保留原有色彩空间、位深和透明通道。
use std::io::Cursor;

const MAX_FRAME_BYTES: usize = 32 * 1024 * 1024;

/// 只接受已知的截图格式，按原顺序保留元数据。重压缩会改变数据偏移，必须去掉旧 iDOT。
pub(super) fn repack(raw: &[u8]) -> Option<(Vec<u8>, u32, u32)> {
    use png::{BitDepth, ColorType};
    if !raw.starts_with(b"\x89PNG\r\n\x1a\n") || raw.get(8..16)? != b"\0\0\0\rIHDR" {
        return None;
    }
    let mut rest = &raw[8..];
    let mut metadata = Vec::new();
    let mut data = false;
    let mut cicp = false;
    let mut iccp = false;
    loop {
        let n = u32::from_be_bytes(rest.get(..4)?.try_into().ok()?) as usize;
        let kind: [u8; 4] = rest.get(4..8)?.try_into().ok()?;
        let end = n.checked_add(8)?;
        let chunk = rest.get(8..end)?;
        let mut crc = flate2::Crc::new();
        crc.update(rest.get(4..end)?);
        if rest.get(end..end.checked_add(4)?)? != crc.sum().to_be_bytes() {
            return None;
        }
        let first = rest.len() == raw.len() - 8;
        rest = rest.get(end + 4..)?;
        match &kind {
            b"IHDR" if first => (),
            b"IDAT" => data = true,
            b"IEND" if data && n == 0 && rest.is_empty() => break,
            b"iDOT" if !data && n == 28 => (),
            b"iCCP" | b"cICP" | b"eXIf" | b"pHYs" | b"iTXt" | b"sBIT" | b"gAMA" | b"cHRM"
                if !data && metadata.len() < 32 =>
            {
                if &kind == b"cICP" {
                    if cicp || n != 4 {
                        return None;
                    }
                    cicp = true;
                }
                if &kind == b"iCCP" {
                    if iccp {
                        return None;
                    }
                    iccp = true;
                }
                metadata.push((png::chunk::ChunkType(kind), chunk));
            }
            _ => return None,
        }
    }
    if !cicp || !iccp {
        return None;
    }
    let mut decoder = png::Decoder::new_with_limits(
        Cursor::new(raw),
        png::Limits {
            bytes: MAX_FRAME_BYTES,
        },
    );
    decoder.set_ignore_text_chunk(true);
    decoder.set_ignore_iccp_chunk(true);
    let mut reader = decoder.read_info().ok()?;
    let info = reader.info();
    if info.interlaced
        || info.animation_control.is_some()
        || !matches!(info.color_type, ColorType::Rgb | ColorType::Rgba)
        || !matches!(info.bit_depth, BitDepth::Eight | BitDepth::Sixteen)
        || info.width.max(info.height) > 8192
    {
        return None;
    }
    let size = reader.output_buffer_size()?;
    if size > MAX_FRAME_BYTES {
        return None;
    }
    let mut pixels = vec![0; size];
    let frame = reader.next_frame(&mut pixels).ok()?;
    reader.finish().ok()?;
    let mut out = Vec::with_capacity(raw.len());
    let mut encoder = png::Encoder::new(&mut out, frame.width, frame.height);
    encoder.set_color(frame.color_type);
    encoder.set_depth(frame.bit_depth);
    encoder.set_filter(png::Filter::Adaptive);
    encoder.set_deflate_compression(png::DeflateCompression::Level(4));
    let mut writer = encoder.write_header().ok()?;
    for (kind, chunk) in metadata {
        writer.write_chunk(kind, chunk).ok()?;
    }
    writer.write_image_data(&pixels).ok()?;
    writer.finish().ok()?;
    Some((out, frame.width, frame.height))
}

#[cfg(test)]
mod tests {
    use super::super::{ImageOptCache, B64};
    use super::*;
    use crate::proxy::traffic_optimizer::config::TrafficOptimizerConfig;
    use base64::Engine;
    use serde_json::json;

    fn screenshot(depth: png::BitDepth) -> Vec<u8> {
        let mut raw = Vec::new();
        let mut enc = png::Encoder::new(&mut raw, 384, 192);
        enc.set_depth(depth);
        enc.set_color(png::ColorType::Rgba);
        enc.set_compression(png::Compression::NoCompression);
        let mut w = enc.write_header().unwrap();
        for (kind, data) in [
            (*b"iCCP", &b"Display P3\0\0\x78\x9c\x03\0\0\0\0\x01"[..]),
            (*b"cICP", &[12, 13, 0, 1][..]),
            (*b"iDOT", &[0; 28][..]),
        ] {
            w.write_chunk(png::chunk::ChunkType(kind), data).unwrap();
        }
        let len = 384 * 192 * 4 * if depth == png::BitDepth::Eight { 1 } else { 2 };
        let samples: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
        w.write_image_data(&samples).unwrap();
        w.finish().unwrap();
        raw
    }

    #[test]
    fn preserves_8_and_16_bit_samples_including_alpha_and_profiles() {
        for depth in [png::BitDepth::Eight, png::BitDepth::Sixteen] {
            let src = screenshot(depth);
            let (out, w, h) = repack(&src).unwrap();
            assert_eq!((w, h), (384, 192));
            assert!(out.len() < src.len());
            assert_eq!(
                image::load_from_memory(&src).unwrap(),
                image::load_from_memory(&out).unwrap()
            );
            let before = src.windows(4).position(|x| x == b"iDOT").unwrap() - 4;
            assert_eq!(&out[..before], &src[..before]);
            assert_eq!(&out[before + 4..before + 8], b"IDAT");
        }
    }

    #[test]
    fn malformed_truncated_or_mixed_layout_falls_back() {
        let mut src = screenshot(png::BitDepth::Eight);
        for n in [0, 8, 20, src.len() - 12, src.len() - 1] {
            assert!(repack(&src[..n]).is_none());
        }
        src.push(1);
        assert!(repack(&src).is_none());
        src.pop();
        src[47] ^= 1;
        assert!(repack(&src).is_none());
    }

    #[test]
    fn protects_file_and_continuation_paths_and_preserves_tool_outputs() {
        let policy = TrafficOptimizerConfig::default().effective();
        let cache = ImageOptCache::default();
        let url = format!(
            "data:image/png;base64,{}",
            B64.encode(screenshot(png::BitDepth::Eight))
        );
        let base = json!({"store":false,"instructions":"keep","input":[
        {"type":"function_call","name":"demo","arguments":"{}","call_id":"c1"},
        {"type":"function_call_output","call_id":"c1","output":[
            {"type":"input_text","text":"result"},{"type":"input_image","image_url":url,"detail":"original"}
        ]}]});
        let mut first = base.clone();
        let report = cache.inspect_and_optimize_body_scoped(&mut first, "a", true, true, &policy);
        assert_eq!(report.compressed_count, 1);
        let mut again = base.clone();
        let report = cache.inspect_and_optimize_body_scoped(&mut again, "a", true, true, &policy);
        assert_eq!(report.cache_hits, 1);
        assert_eq!(first, again);
        first["input"][1]["output"][1]["image_url"] = json!(url);
        assert_eq!(first, base);
        for (reliable, inline, store, previous) in [
            (false, true, false, false),
            (true, false, false, false),
            (true, true, true, false),
            (true, true, false, true),
        ] {
            let mut body = base.clone();
            body["store"] = json!(store);
            if previous {
                body["previous_response_id"] = json!("resp_test");
            }
            let original = body.clone();
            cache.inspect_and_optimize_body_scoped(&mut body, "a", reliable, inline, &policy);
            assert_eq!(body, original);
        }
    }
}
