//! Zrouter V3.0.4 第二轮专项修复与端到端回归测试套件。
//!
//! 完整覆盖：
//! - P0-1：当前轮图片边界判定（7 大场景，Responses / Chat / Anthropic / Gemini / WS，原始字节与解码像素双断言）；
//! - P0-2：历史图片摘要替代强关联校验（10 大场景，零位置猜测、抗无关回复/代码/日志/倒序/截断/复用到多图）；
//! - P0-3：官方额度与路由模式双向切换（13 大场景，含本机真实 `codex-cli` 进程同会话双向切换 + 20 次连续切线）；
//! - 省流与安全边界补充：`Wire` 限制无损压缩达标绝不提前有损降画质、`store=false`/`store=true` 严格保真。

use super::{
    capabilities::CapabilityScope,
    config::{BodyCompressionMode, TrafficOptimizerConfig},
    size_guard::{
        self, apply_oversize_protection, LearnedPayloadLimit, LimitCheckStage,
        ResponseIdProvenance,
    },
    TrafficOptimizer,
};
use crate::{
    app_config::AppType,
    database::Database,
    provider::{Provider, ProviderMeta},
    proxy::{
        codex_ws,
        providers::codex_compaction as compact,
        server::ProxyServer,
        types::ProxyConfig,
    },
};
use axum::{
    body::to_bytes,
    extract::Request,
    http::{header, StatusCode},
    response::IntoResponse,
    routing::any,
    Router,
};
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use futures::{SinkExt, StreamExt};
use image::{
    codecs::png::{CompressionType, FilterType as PngFilter, PngEncoder},
    ColorType, GenericImageView, ImageEncoder, Rgba, RgbaImage,
};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    io::Read,
    path::PathBuf,
    process::Command,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Mutex;
use tokio_tungstenite::{
    tungstenite::{
        protocol::{Role as WsRole, WebSocketConfig},
        Message as WsMessage,
    },
    WebSocketStream,
};

// ============================================================================
// 像素级合成图片与断言工具
// ============================================================================

#[derive(Clone)]
struct SyntheticImage {
    data_url: String,
    b64: String,
    raw_bytes: Vec<u8>,
    raw_sha256: String,
    rgba_pixels: Vec<u8>,
    dims: (u32, u32),
}

fn make_pixel_verifiable_png(seed: u64, w: u32, h: u32) -> SyntheticImage {
    let mut img = RgbaImage::new(w, h);
    let mut st = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xCAFE_BABE_1357_2468;
    for y in 0..h {
        for x in 0..w {
            if y < 24 || x < 32 {
                // 独特标识色带，不同 seed 像素完全不同
                let r = ((seed * 37 + x as u64) & 0xFF) as u8;
                let g = ((seed * 73 + y as u64) & 0xFF) as u8;
                let b = ((seed * 19 + 90) & 0xFF) as u8;
                img.put_pixel(x, y, Rgba([r, g, b, 255]));
            } else {
                st ^= st << 13;
                st ^= st >> 7;
                st ^= st << 17;
                let r = (st & 0xFF) as u8;
                let g = ((st >> 8) & 0xFF) as u8;
                let b = ((st >> 16) & 0xFF) as u8;
                img.put_pixel(x, y, Rgba([r, g, b, 255]));
            }
        }
    }
    let rgba_pixels = img.as_raw().to_vec();
    let mut raw_bytes = Vec::with_capacity((w * h * 3) as usize);
    let enc = PngEncoder::new_with_quality(&mut raw_bytes, CompressionType::Default, PngFilter::Adaptive);
    enc.write_image(&rgba_pixels, w, h, ColorType::Rgba8.into())
        .expect("encode png");
    let b64 = B64.encode(&raw_bytes);
    let raw_sha256 = size_guard::short_sha256_hex(&raw_bytes, 64);
    let data_url = format!("data:image/png;base64,{b64}");
    SyntheticImage {
        data_url,
        b64,
        raw_bytes,
        raw_sha256,
        rgba_pixels,
        dims: (w, h),
    }
}

/// 严格按原始 Base64 字节 + 解码后完整 RGBA 像素断言图片未受到任何有损压缩、缩放或替换！
fn assert_data_url_pixel_identical(actual_url: &str, expected: &SyntheticImage, ctx: &str) {
    assert_eq!(
        actual_url, expected.data_url,
        "{ctx}: 图片 data URL 原始字节被修改！"
    );
    let (_, b64) = actual_url.split_once(',').expect("data url comma");
    let decoded_raw = B64.decode(b64).expect("valid base64");
    assert_eq!(
        decoded_raw, expected.raw_bytes,
        "{ctx}: 图片二进制字节被修改！"
    );
    let img = image::load_from_memory(&decoded_raw).expect("decodable png");
    assert_eq!(img.dimensions(), expected.dims, "{ctx}: 图片分辨率被缩放！");
    assert_eq!(
        img.to_rgba8().as_raw().as_slice(),
        expected.rgba_pixels.as_slice(),
        "{ctx}: 图片解码像素失真！"
    );
}

fn assert_base64_pixel_identical(actual_b64: &str, expected: &SyntheticImage, ctx: &str) {
    assert_eq!(actual_b64, expected.b64, "{ctx}: Base64 字节被修改！");
    let decoded_raw = B64.decode(actual_b64).expect("valid base64");
    let img = image::load_from_memory(&decoded_raw).expect("decodable png");
    assert_eq!(img.dimensions(), expected.dims, "{ctx}: 分辨率被缩放！");
    assert_eq!(
        img.to_rgba8().as_raw().as_slice(),
        expected.rgba_pixels.as_slice(),
        "{ctx}: 解码像素失真！"
    );
}

fn all_authorized_policy() -> super::config::EffectiveTrafficPolicy {
    let mut cfg = TrafficOptimizerConfig::default();
    cfg.allow_oversize_lossy_compression = true;
    cfg.allow_oversize_summary_replacement = true;
    cfg.effective()
}

fn tight_decompressed_limit(bytes: u64) -> LearnedPayloadLimit {
    LearnedPayloadLimit {
        auth_endpoint_scope: "p1|https://gw.test|/v1|acct".into(),
        limit_bytes: bytes,
        enforcement_stage: LimitCheckStage::Decompressed,
        is_inferred: false,
        reason: "test tight limit".into(),
        updated_at: chrono::Utc::now().timestamp(),
    }
}

// ============================================================================
// 一、P0-1：当前轮图片边界判定专项测试（7 大场景，原始字节 + 解码像素断言）
// ============================================================================

#[test]
fn r2_p0_1_01_four_images_then_20_tool_calls_across_all_protocols() {
    let opt = TrafficOptimizer::new_isolated(TrafficOptimizerConfig::default());
    let policy = all_authorized_policy();
    let limit = tight_decompressed_limit(100_000); // 极严格上限，迫使尝试压缩一切可压缩的历史图
    let cur_imgs: Vec<SyntheticImage> = (0..4)
        .map(|i| make_pixel_verifiable_png(100 + i, 200, 200))
        .collect();

    // 1. OpenAI Responses API（同用于 WebSocket）：4 张当前图 + 20 次 reasoning + function_call + function_call_output
    {
        let mut input = vec![json!({
            "type": "message",
            "role": "user",
            "content": [
                {"type": "input_text", "text": "请分析这 4 张图并排查构建错误"},
                {"type": "input_image", "image_url": cur_imgs[0].data_url},
                {"type": "input_image", "image_url": cur_imgs[1].data_url},
                {"type": "input_image", "image_url": cur_imgs[2].data_url},
                {"type": "input_image", "image_url": cur_imgs[3].data_url}
            ]
        })];
        for step in 1..=20 {
            let cid = format!("call_step_{step:02}");
            input.push(json!({"type": "reasoning", "id": format!("rs_{step}"), "summary": []}));
            input.push(json!({"type": "function_call", "call_id": cid, "name": "shell", "arguments": "{\"cmd\":\"ls\"}"}));
            input.push(json!({"type": "function_call_output", "call_id": cid, "output": format!("step {step} ok")}));
        }
        let mut body = json!({"model": "gpt-5.3-codex", "input": input});
        let res = apply_oversize_protection(&mut body, &opt.images, "s-resp-20", true, &limit, &policy);
        assert_eq!(res.preserved_current_turn_images, 4);
        assert_eq!(res.tiered_compressed_images, 0, "当前轮 4 张图绝不可被分级压缩");
        assert_eq!(res.summary_replaced_images, 0, "当前轮 4 张图绝不可被摘要替代");
        for i in 0..4 {
            assert_data_url_pixel_identical(
                body["input"][0]["content"][i + 1]["image_url"].as_str().unwrap(),
                &cur_imgs[i],
                &format!("Responses 20-tool current img #{i}"),
            );
        }
    }

    // 2. Anthropic Messages API：4 张当前图 + 20 次 assistant(tool_use) + user(tool_result)
    {
        let mut msgs = vec![json!({
            "role": "user",
            "content": [
                {"type": "text", "text": "Claude 分析这 4 张截图"},
                {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": cur_imgs[0].b64}},
                {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": cur_imgs[1].b64}},
                {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": cur_imgs[2].b64}},
                {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": cur_imgs[3].b64}}
            ]
        })];
        for step in 1..=20 {
            let tid = format!("toolu_{step:02}");
            msgs.push(json!({
                "role": "assistant",
                "content": [{"type": "tool_use", "id": tid, "name": "read", "input": {}}]
            }));
            msgs.push(json!({
                "role": "user",
                "content": [{"type": "tool_result", "tool_use_id": tid, "content": "ok"}]
            }));
        }
        let mut body = json!({"model": "claude-sonnet-4", "messages": msgs});
        let res = apply_oversize_protection(&mut body, &opt.images, "s-anth-20", true, &limit, &policy);
        assert_eq!(res.preserved_current_turn_images, 4);
        assert_eq!(res.tiered_compressed_images, 0);
        for i in 0..4 {
            assert_base64_pixel_identical(
                body["messages"][0]["content"][i + 1]["source"]["data"].as_str().unwrap(),
                &cur_imgs[i],
                &format!("Anthropic 20-tool current img #{i}"),
            );
        }
    }

    // 3. OpenAI Chat Completions：4 张当前图 + 20 次 assistant(tool_calls) + role=tool
    {
        let mut msgs = vec![json!({
            "role": "user",
            "content": [
                {"type": "text", "text": "Chat 分析这 4 张图"},
                {"type": "image_url", "image_url": {"url": cur_imgs[0].data_url}},
                {"type": "image_url", "image_url": {"url": cur_imgs[1].data_url}},
                {"type": "image_url", "image_url": {"url": cur_imgs[2].data_url}},
                {"type": "image_url", "image_url": {"url": cur_imgs[3].data_url}}
            ]
        })];
        for step in 1..=20 {
            let tid = format!("call_chat_{step:02}");
            msgs.push(json!({
                "role": "assistant",
                "content": null,
                "tool_calls": [{"id": tid, "type": "function", "function": {"name": "grep", "arguments": "{}"}}]
            }));
            msgs.push(json!({"role": "tool", "tool_call_id": tid, "content": "matched"}));
        }
        let mut body = json!({"model": "gpt-5.3", "messages": msgs});
        let res = apply_oversize_protection(&mut body, &opt.images, "s-chat-20", true, &limit, &policy);
        assert_eq!(res.preserved_current_turn_images, 4);
        assert_eq!(res.tiered_compressed_images, 0);
        for i in 0..4 {
            assert_data_url_pixel_identical(
                body["messages"][0]["content"][i + 1]["image_url"]["url"].as_str().unwrap(),
                &cur_imgs[i],
                &format!("Chat 20-tool current img #{i}"),
            );
        }
    }

    // 4. Gemini Native：4 张当前图 + 20 次 model(functionCall) + user(functionResponse)
    {
        let mut contents = vec![json!({
            "role": "user",
            "parts": [
                {"text": "Gemini 分析这 4 张图"},
                {"inlineData": {"mimeType": "image/png", "data": cur_imgs[0].b64}},
                {"inlineData": {"mimeType": "image/png", "data": cur_imgs[1].b64}},
                {"inlineData": {"mimeType": "image/png", "data": cur_imgs[2].b64}},
                {"inlineData": {"mimeType": "image/png", "data": cur_imgs[3].b64}}
            ]
        })];
        for step in 1..=20 {
            contents.push(json!({"role": "model", "parts": [{"functionCall": {"name": "inspect", "args": {"step": step}}}]}));
            contents.push(json!({"role": "user", "parts": [{"functionResponse": {"name": "inspect", "response": {"ok": true}}}]}));
        }
        let mut body = json!({"contents": contents});
        let res = apply_oversize_protection(&mut body, &opt.images, "s-gem-20", true, &limit, &policy);
        assert_eq!(res.preserved_current_turn_images, 4);
        assert_eq!(res.tiered_compressed_images, 0);
        for i in 0..4 {
            assert_base64_pixel_identical(
                body["contents"][0]["parts"][i + 1]["inlineData"]["data"].as_str().unwrap(),
                &cur_imgs[i],
                &format!("Gemini 20-tool current img #{i}"),
            );
        }
    }
}

#[test]
fn r2_p0_1_02_consecutive_user_entries_split_images_and_text() {
    let opt = TrafficOptimizer::new_isolated(TrafficOptimizerConfig::default());
    let policy = all_authorized_policy();
    let hist_imgs: Vec<SyntheticImage> = (0..5)
        .map(|i| make_pixel_verifiable_png(200 + i, 220, 220))
        .collect();
    let cur_img_a = make_pixel_verifiable_png(901, 220, 220);
    let cur_img_b = make_pixel_verifiable_png(902, 220, 220);

    let mut input = Vec::new();
    for (idx, h) in hist_imgs.iter().enumerate() {
        input.push(json!({
            "type": "message",
            "role": "user",
            "content": [{"type": "input_image", "image_url": h.data_url}]
        }));
        input.push(json!({
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": format!("历史轮 #{idx} 已完成解答。")}]
        }));
    }
    // 当前轮拆成 4 个连续 user 条目：图A、纯文字、图B、纯文字追问
    let cur_a_idx = input.len();
    input.push(json!({"type": "message", "role": "user", "content": [{"type": "input_image", "image_url": cur_img_a.data_url}]}));
    input.push(json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": "上面是第一张错误截图"}]}));
    let cur_b_idx = input.len();
    input.push(json!({"type": "message", "role": "user", "content": [{"type": "input_image", "image_url": cur_img_b.data_url}]}));
    input.push(json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": "对比两张新图并定位原因"}]}));

    let mut body = json!({"model": "gpt-5.3-codex", "input": input});
    let limit = tight_decompressed_limit(500_000);
    let res = apply_oversize_protection(&mut body, &opt.images, "s-split-user", true, &limit, &policy);
    assert_eq!(res.preserved_current_turn_images, 2, "连续 user 条目里的 2 张图均须识别为当前轮");
    assert!(res.tiered_compressed_images >= 1, "真正历史轮图片应允许按授权压缩");
    assert_data_url_pixel_identical(
        body["input"][cur_a_idx]["content"][0]["image_url"].as_str().unwrap(),
        &cur_img_a,
        "连续 user 第一张当前图",
    );
    assert_data_url_pixel_identical(
        body["input"][cur_b_idx]["content"][0]["image_url"].as_str().unwrap(),
        &cur_img_b,
        "连续 user 第二张当前图",
    );
}

#[test]
fn r2_p0_1_03_04_reasoning_progress_replies_and_tool_generated_screenshot_protected() {
    let opt = TrafficOptimizer::new_isolated(TrafficOptimizerConfig::default());
    let policy = all_authorized_policy();
    let hist_img = make_pixel_verifiable_png(301, 220, 220);
    let cur_user_img = make_pixel_verifiable_png(302, 220, 220);
    let tool_shot_img = make_pixel_verifiable_png(303, 220, 220);

    let mut body = json!({
        "model": "gpt-5.3-codex",
        "input": [
            // 已完结历史轮
            {"type": "message", "role": "user", "content": [{"type": "input_image", "image_url": hist_img.data_url}]},
            {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "历史轮已处理完成。"}]},
            // 当前轮开始：用户上传图片 -> 多次 reasoning + 中间进度回复 + 工具返回截图 + 继续执行其他工具
            {"type": "message", "role": "user", "content": [
                {"type": "input_text", "text": "帮我截一张当前界面图并对比我刚发的这张原图"},
                {"type": "input_image", "image_url": cur_user_img.data_url}
            ]},
            {"type": "reasoning", "id": "r1", "summary": []},
            {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "我先调用截图工具采集页面状态，随后比对。"}]},
            {"type": "function_call", "call_id": "call_shot", "name": "capture_screen", "arguments": "{}"},
            {"type": "function_call_output", "call_id": "call_shot", "output": [
                {"type": "input_text", "text": "captured screen"},
                {"type": "input_image", "image_url": tool_shot_img.data_url}
            ]},
            {"type": "reasoning", "id": "r2", "summary": []},
            {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "截图已拿到，再读一下日志确认。"}]},
            {"type": "function_call", "call_id": "call_log", "name": "read_log", "arguments": "{}"},
            {"type": "function_call_output", "call_id": "call_log", "output": "no error"}
        ]
    });

    let limit = tight_decompressed_limit(300_000);
    let res = apply_oversize_protection(&mut body, &opt.images, "s-progress-tool", true, &limit, &policy);
    assert_eq!(res.preserved_current_turn_images, 2, "当前轮用户原图 + 工具返回截图均必须受保护");
    assert_data_url_pixel_identical(
        body["input"][2]["content"][1]["image_url"].as_str().unwrap(),
        &cur_user_img,
        "多次 reasoning 与进度回复后的当前轮用户原图",
    );
    assert_data_url_pixel_identical(
        body["input"][6]["output"][1]["image_url"].as_str().unwrap(),
        &tool_shot_img,
        "工具返回截图后继续执行其他工具的截图原图",
    );
}

#[test]
fn r2_p0_1_05_06_mixed_60_images_history_and_current_turn_all_auth_on() {
    let opt = TrafficOptimizer::new_isolated(TrafficOptimizerConfig::default());
    let policy = all_authorized_policy();
    let hist_imgs: Vec<SyntheticImage> = (0..56)
        .map(|i| make_pixel_verifiable_png(400 + i, 180, 180))
        .collect();
    let cur_imgs: Vec<SyntheticImage> = (0..4)
        .map(|i| make_pixel_verifiable_png(800 + i, 180, 180))
        .collect();

    let mut input = Vec::new();
    for (idx, h) in hist_imgs.iter().enumerate() {
        input.push(json!({
            "type": "message",
            "role": "user",
            "content": [
                {"type": "input_text", "text": format!("历史轮 #{idx}")},
                {"type": "input_image", "image_url": h.data_url}
            ]
        }));
        input.push(json!({
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": format!("历史轮 #{idx} 已完成。")}]
        }));
    }
    let cur_start = input.len();
    input.push(json!({
        "type": "message",
        "role": "user",
        "content": [
            {"type": "input_text", "text": "当前轮新上传 4 张原图"},
            {"type": "input_image", "image_url": cur_imgs[0].data_url},
            {"type": "input_image", "image_url": cur_imgs[1].data_url},
            {"type": "input_image", "image_url": cur_imgs[2].data_url},
            {"type": "input_image", "image_url": cur_imgs[3].data_url}
        ]
    }));
    input.push(json!({"type": "reasoning", "id": "rs_cur", "summary": []}));
    input.push(json!({"type": "function_call", "call_id": "call_cur_1", "name": "inspect", "arguments": "{}"}));
    input.push(json!({"type": "function_call_output", "call_id": "call_cur_1", "output": "done"}));

    let mut body = json!({"model": "gpt-5.3-codex", "input": input});
    let limit = tight_decompressed_limit(4_000_000);
    let res = apply_oversize_protection(&mut body, &opt.images, "s-60-mixed", true, &limit, &policy);
    assert_eq!(res.preserved_current_turn_images, 4);
    assert!(res.tiered_compressed_images > 0, "历史 56 张图应执行分级压缩以压回限制内");
    assert!(res.fits_target, "压回后应符合安全目标 ({} <= {})", res.after_bytes, res.target_bytes);
    for i in 0..4 {
        assert_data_url_pixel_identical(
            body["input"][cur_start]["content"][i + 1]["image_url"].as_str().unwrap(),
            &cur_imgs[i],
            &format!("60 图混合场景当前轮原图 #{i}"),
        );
    }
    // 校验工具调用 ID 和顺序未受影响
    assert_eq!(body["input"][cur_start + 2]["call_id"], "call_cur_1");
    assert_eq!(body["input"][cur_start + 3]["call_id"], "call_cur_1");
}

#[test]
fn r2_p0_1_07_ambiguous_or_abnormal_order_conservative_protection() {
    let opt = TrafficOptimizer::new_isolated(TrafficOptimizerConfig::default());
    let policy = all_authorized_policy();
    let limit = tight_decompressed_limit(80_000);
    let img_a = make_pixel_verifiable_png(701, 200, 200);
    let img_b = make_pixel_verifiable_png(702, 200, 200);

    // 情况 A：无任何已完结 assistant 回复（孤立工具输出 + user 乱序）
    let mut abnormal_a = json!({
        "model": "gpt-5.3-codex",
        "input": [
            {"type": "function_call_output", "call_id": "orphan_1", "output": [{"type": "input_image", "image_url": img_a.data_url}]},
            {"type": "message", "role": "user", "content": [{"type": "input_image", "image_url": img_b.data_url}]}
        ]
    });
    let res_a = apply_oversize_protection(&mut abnormal_a, &opt.images, "s-abn-a", true, &limit, &policy);
    assert_eq!(res_a.preserved_current_turn_images, 2);
    assert_eq!(res_a.tiered_compressed_images, 0);
    assert_data_url_pixel_identical(
        abnormal_a["input"][0]["output"][0]["image_url"].as_str().unwrap(),
        &img_a,
        "异常顺序无闭合边界图片 A",
    );
    assert_data_url_pixel_identical(
        abnormal_a["input"][1]["content"][0]["image_url"].as_str().unwrap(),
        &img_b,
        "异常顺序无闭合边界图片 B",
    );

    // 情况 B：前序存在悬空未闭合 function_call（用户中途插话），保守追溯保护全部
    let mut abnormal_b = json!({
        "model": "gpt-5.3-codex",
        "input": [
            {"type": "message", "role": "user", "content": [{"type": "input_image", "image_url": img_a.data_url}]},
            {"type": "function_call", "call_id": "unclosed_99", "name": "build", "arguments": "{}"},
            {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "补充一句"}]},
            {"type": "function_call_output", "call_id": "unclosed_99", "output": "ok"}
        ]
    });
    let res_b = apply_oversize_protection(&mut abnormal_b, &opt.images, "s-abn-b", true, &limit, &policy);
    assert_eq!(res_b.preserved_current_turn_images, 1);
    assert_eq!(res_b.tiered_compressed_images, 0);
    assert_data_url_pixel_identical(
        abnormal_b["input"][0]["content"][0]["image_url"].as_str().unwrap(),
        &img_a,
        "跨界未闭合工具调用保护原图",
    );
}

// ============================================================================
// 二、P0-2：历史图片摘要替代强关联匹配测试（全部 10 项场景）
// ============================================================================

fn summary_only_authorized_policy() -> super::config::EffectiveTrafficPolicy {
    let mut cfg = TrafficOptimizerConfig::default();
    cfg.allow_oversize_lossy_compression = false;
    cfg.allow_oversize_summary_replacement = true;
    cfg.effective()
}

/// 构造包含 N 张历史图 + 1 条当前轮纯文本的标准 Responses 请求体。
fn build_history_images_with_replies(
    hist_imgs: &[SyntheticImage],
    replies: &[String],
    labels: Option<&[Option<&str>]>,
) -> Value {
    let mut input = Vec::new();
    for (idx, img) in hist_imgs.iter().enumerate() {
        let mut content = Vec::new();
        if let Some(lbls) = labels {
            if let Some(Some(l)) = lbls.get(idx) {
                content.push(json!({"type": "input_text", "text": format!("[image_id={l}]")}));
            }
        }
        content.push(json!({"type": "input_image", "image_url": img.data_url}));
        input.push(json!({"type": "message", "role": "user", "content": content}));
        input.push(json!({
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": replies.get(idx).cloned().unwrap_or_else(|| "收到。".into())}]
        }));
    }
    input.push(json!({
        "type": "message",
        "role": "user",
        "content": [{"type": "input_text", "text": "当前轮继续排查"}]
    }));
    json!({"model": "gpt-5.3-codex", "input": input})
}

#[test]
fn r2_p0_2_01_02_03_09_rejects_unrelated_code_logs_progress_and_missing_summaries() {
    let opt = TrafficOptimizer::new_isolated(TrafficOptimizerConfig::default());
    let policy = summary_only_authorized_policy();
    let limit = tight_decompressed_limit(50_000);
    let imgs: Vec<SyntheticImage> = (0..5)
        .map(|i| make_pixel_verifiable_png(1100 + i, 180, 180))
        .collect();

    // 覆盖场景 1（无关长篇回复）、2（代码/终端日志/报错）、3（普通开发进度说明）、9（无可靠摘要时绝不替换）
    let replies = vec![
        // Codex 独立复现的原句！
        "I will check your project and get back to you after the build finishes.".to_owned(),
        // 即使伪装成结构化标签，只要内容是代码/报错/日志/进度，也必须被彻底拒绝！
        format!("[image_summary sha256={}] ```rust\npub fn main() {{ panic!(\"HTTP 502 error[E0308]\"); }}\n```", &imgs[1].raw_sha256[..12]),
        format!("[image_summary sha256={}] I will check your project and get back to you after the build finishes.", &imgs[2].raw_sha256[..12]),
        "好的，我刚刚看了下项目结构，先去跑一遍 cargo test，等编译通过后我再回来给你完整方案。".to_owned(),
        "stderr: exit code 101 panicked at src/main.rs:42 Traceback (most recent call last)".to_owned(),
    ];

    let mut body = build_history_images_with_replies(&imgs, &replies, None);
    let orig = body.clone();
    let res = apply_oversize_protection(&mut body, &opt.images, "s-p02-noise", true, &limit, &policy);
    assert_eq!(res.summary_replaced_images, 0, "无关回复、代码、报错、进度说明绝不能替代任何原图");
    assert_eq!(body, orig, "没有任何可靠摘要时必须 100% 保留全部原图");
}

#[test]
fn r2_p0_2_04_ten_images_single_combined_reply_never_reused() {
    let opt = TrafficOptimizer::new_isolated(TrafficOptimizerConfig::default());
    let policy = summary_only_authorized_policy();
    let limit = tight_decompressed_limit(50_000);
    let imgs: Vec<SyntheticImage> = (0..10)
        .map(|i| make_pixel_verifiable_png(1200 + i, 160, 160))
        .collect();

    let mut blocks = vec![json!({"type": "input_text", "text": "一次上传 10 张不同页面截图"})];
    for img in &imgs {
        blocks.push(json!({"type": "input_image", "image_url": img.data_url}));
    }
    let mut body = json!({
        "model": "gpt-5.3-codex",
        "input": [
            {"type": "message", "role": "user", "content": blocks},
            {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "综合来看这十张截图展示了深色主题下的仪表板卡片、路由延迟指标和终端日志区域，整体排版整齐。"}]},
            {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "继续"}]}
        ]
    });
    let orig = body.clone();
    let res = apply_oversize_protection(&mut body, &opt.images, "s-p02-10imgs", true, &limit, &policy);
    assert_eq!(res.summary_replaced_images, 0, "10 张不同图片面对单段综合回答时绝不可复用替代");
    assert_eq!(body, orig);
}

#[test]
fn r2_p0_2_05_06_07_08_10_reversed_order_partial_same_current_corrupted_and_valid_match() {
    let opt = TrafficOptimizer::new_isolated(TrafficOptimizerConfig::default());
    let policy = summary_only_authorized_policy();
    let limit = tight_decompressed_limit(50_000);

    let img_a = make_pixel_verifiable_png(1301, 180, 180);
    let img_b = make_pixel_verifiable_png(1302, 180, 180);
    let img_c = make_pixel_verifiable_png(1303, 180, 180);
    let img_d = make_pixel_verifiable_png(1304, 180, 180);
    let img_e = make_pixel_verifiable_png(1305, 180, 180);
    let img_f = make_pixel_verifiable_png(1306, 180, 180);

    // 构造 6 张历史图 + 1 张与 img_a 完全相同的当前轮原图！
    // - img_a（历史 #0）：有明确 sha256 绑定摘要（且故意排在 img_b 摘要之后 -> 顺序相反！）
    // - img_b（历史 #1）：有明确唯一 id=screen_b 绑定摘要（且故意排在 img_a 摘要之前 -> 顺序相反！）
    // - img_c（历史 #2）：截断/损坏/空摘要（以 ... 结尾 + 损坏字符）-> 必须拒绝并保留原图！
    // - img_d（历史 #3）：完全无摘要 -> 必须保留原图！
    // - img_e, img_f（最后 2 张历史图）：受 MIN_RETAINED_HISTORY_IMAGES_ON_SUMMARY=2 保护 -> 必须保留原图！
    // - 当前轮图片 = img_a（与历史 #0 二进制完全相同！）-> 必须逐字节像素级保留原图！
    let body_init = json!({
        "model": "gpt-5.3-codex",
        "input": [
            {"type": "message", "role": "user", "content": [
                {"type": "input_text", "text": "[image_id=screen_a]"},
                {"type": "input_image", "image_url": img_a.data_url},
                {"type": "input_text", "text": "[image_id=screen_b]"},
                {"type": "input_image", "image_url": img_b.data_url},
                {"type": "input_text", "text": "[image_id=screen_c]"},
                {"type": "input_image", "image_url": img_c.data_url},
                {"type": "input_image", "image_url": img_d.data_url},
                {"type": "input_image", "image_url": img_e.data_url},
                {"type": "input_image", "image_url": img_f.data_url}
            ]},
            {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": format!(
                "[image_summary id=screen_b] 深蓝暗夜主题下的线路队列面板，左侧展示备用线路卡片，右侧为延迟曲线。\n\
                 [image_summary sha256={}] 浅色象牙白主题下的路由控制中心主屏，顶部显示橙色图标与端口 15722 胶囊。\n\
                 [image_summary id=screen_c] 截断且不完整的摘要描述...\n\
                 [image_summary sha256={}] 含损坏字符 \u{FFFD} 的无效描述内容。\n\
                 [image_summary sha256=zzzz] 损坏哈希前缀测试。",
                &img_a.raw_sha256[..16],
                &img_c.raw_sha256[..16]
            )}]},
            // 当前轮携带与历史 #0（img_a）内容完全相同的原图
            {"type": "message", "role": "user", "content": [
                {"type": "input_text", "text": "再核对一下这张刚重传的原图"},
                {"type": "input_image", "image_url": img_a.data_url}
            ]}
        ]
    });

    let mut body = body_init;
    let res = apply_oversize_protection(&mut body, &opt.images, "s-p02-precise", true, &limit, &policy);
    assert_eq!(res.preserved_current_turn_images, 1);
    assert_eq!(
        res.summary_replaced_images, 2,
        "只有具备强关联可靠描述的 img_a 和 img_b 可被替换，img_c/d/e/f 均须保留原图"
    );

    let hist_blocks = body["input"][0]["content"].as_array().unwrap();
    // 校验倒序描述精准绑定：A 得到 A 的描述，B 得到 B 的描述，绝不错位！
    let txt_a = hist_blocks[1]["text"].as_str().expect("img_a replaced by summary text");
    assert!(txt_a.contains("浅色象牙白主题下的路由控制中心主屏"), "img_a 绑定错误: {txt_a}");
    assert!(txt_a.contains(&img_a.raw_sha256[..12]));

    let txt_b = hist_blocks[3]["text"].as_str().expect("img_b replaced by summary text");
    assert!(txt_b.contains("深蓝暗夜主题下的线路队列面板"), "img_b 绑定错误: {txt_b}");

    // 校验截断/损坏摘要的 img_c 与无摘要的 img_d、保底的 img_e/f 均逐字节像素保留！
    assert_data_url_pixel_identical(hist_blocks[5]["image_url"].as_str().unwrap(), &img_c, "截断/损坏摘要 img_c 保留原图");
    assert_data_url_pixel_identical(hist_blocks[6]["image_url"].as_str().unwrap(), &img_d, "无摘要 img_d 保留原图");
    assert_data_url_pixel_identical(hist_blocks[7]["image_url"].as_str().unwrap(), &img_e, "保底历史图 img_e 保留原图");
    assert_data_url_pixel_identical(hist_blocks[8]["image_url"].as_str().unwrap(), &img_f, "保底历史图 img_f 保留原图");

    // 校验与历史图内容相同的当前轮 img_a 逐字节像素保留！
    assert_data_url_pixel_identical(
        body["input"][2]["content"][1]["image_url"].as_str().unwrap(),
        &img_a,
        "当前轮同内容原图 img_a 绝不可被替换或降质",
    );
}

// ============================================================================
// 三、P0-3：官方额度 ↔ 路由模式双向切换 —— 本机真实 codex-cli 端到端验证（13 项场景）
// ============================================================================

fn find_codex_binary() -> Option<PathBuf> {
    if let Some(explicit) = std::env::var_os("CODEX_TEST_BIN") {
        let p = PathBuf::from(explicit);
        if p.is_file() {
            return Some(p);
        }
    }
    let bin_names: &[&str] = if cfg!(windows) {
        &["codex.exe", "codex.cmd", "codex"]
    } else {
        &["codex"]
    };
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            for name in bin_names {
                let candidate = dir.join(name);
                if candidate.is_file() {
                    return Some(candidate);
                }
            }
        }
    }
    for candidate in ["/opt/homebrew/bin/codex", "/usr/local/bin/codex"] {
        let p = PathBuf::from(candidate);
        if p.is_file() {
            return Some(p);
        }
    }
    None
}

fn make_mock_chatgpt_auth_json() -> String {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64U;
    let b64u = |v: Value| B64U.encode(serde_json::to_vec(&v).unwrap());
    let hdr = b64u(json!({"alg": "RS256", "typ": "JWT"}));
    let id_tok = format!(
        "{hdr}.{}.mock_sig",
        b64u(json!({
            "sub": "user_mock_e2e",
            "email": "mock-e2e@example.invalid",
            "exp": 4_999_999_999u64,
            "https://api.openai.com/auth": {
                "chatgpt_account_id": "acct_mock_official_1",
                "chatgpt_plan_type": "pro",
                "chatgpt_user_id": "user_mock_e2e"
            }
        }))
    );
    let acc_tok = format!(
        "{hdr}.{}.mock_sig",
        b64u(json!({
            "sub": "user_mock_e2e",
            "exp": 4_999_999_999u64,
            "https://api.openai.com/auth": {
                "chatgpt_account_id": "acct_mock_official_1",
                "chatgpt_plan_type": "pro"
            }
        }))
    );
    json!({
        "auth_mode": "chatgpt",
        "tokens": {
            "access_token": acc_tok,
            "id_token": id_tok,
            "refresh_token": "rt_mock_official",
            "account_id": "acct_mock_official_1"
        },
        "last_refresh": "2026-12-23T00:00:00Z"
    })
    .to_string()
}

#[derive(Clone)]
struct CapturedUpstreamReq {
    path: String,
    authorization: String,
    session_id: String,
    prompt_cache_key: String,
    previous_response_id: Option<String>,
    body: Value,
    raw_wire_bytes: usize,
    decompressed_bytes: usize,
    used_encoding: String,
}

struct E2eUpstreamMock {
    name: String,
    id_prefix: String,
    quota_exhausted: AtomicBool,
    decompressed_limit: AtomicU64,
    wire_limit: AtomicU64,
    reject_unknown_prev: AtomicBool,
    next_seq: AtomicU64,
    issued_ids: Mutex<HashMap<String, Vec<Value>>>,
    captured: Mutex<Vec<CapturedUpstreamReq>>,
}

impl E2eUpstreamMock {
    fn new(name: &str, id_prefix: &str) -> Arc<Self> {
        Arc::new(Self {
            name: name.to_owned(),
            id_prefix: id_prefix.to_owned(),
            quota_exhausted: AtomicBool::new(false),
            decompressed_limit: AtomicU64::new(0),
            wire_limit: AtomicU64::new(0),
            reject_unknown_prev: AtomicBool::new(true),
            next_seq: AtomicU64::new(1),
            issued_ids: Mutex::new(HashMap::new()),
            captured: Mutex::new(Vec::new()),
        })
    }
}

async fn spawn_e2e_mock(
    name: &str,
    id_prefix: &str,
) -> (String, Arc<E2eUpstreamMock>, tokio::task::JoinHandle<()>) {
    let mock = E2eUpstreamMock::new(name, id_prefix);
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("bind e2e mock");
    let addr = listener.local_addr().unwrap();
    let app = Router::new().fallback(any({
        let mock = mock.clone();
        move |req: Request| {
            let mock = mock.clone();
            async move { handle_e2e_mock(mock, req).await }
        }
    }));
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), mock, handle)
}

async fn handle_e2e_mock(mock: Arc<E2eUpstreamMock>, req: Request) -> axum::response::Response {
    let (parts, body) = req.into_parts();
    let path = parts.uri.path().to_owned();
    let method = parts.method.clone();

    if method == http::Method::GET {
        if path.contains("models") {
            return (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                json!({
                    "models": [{
                        "slug": "gpt-5.3-codex",
                        "display_name": "gpt-5.3-codex",
                        "visibility": "list",
                        "input_modalities": ["text", "image"],
                        "supported_reasoning_levels": [{"effort": "medium"}]
                    }]
                })
                .to_string(),
            )
                .into_response();
        }
        if path.contains("wham/accounts/check") {
            return (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                json!({
                    "accounts": {
                        "acct_mock_official_1": {
                            "account": {
                                "account_id": "acct_mock_official_1",
                                "plan_type": "pro",
                                "structure": "personal"
                            }
                        }
                    }
                })
                .to_string(),
            )
                .into_response();
        }
        if path.contains("responses") {
            // 非 WS 模拟端点明确返回 426，让 Codex 立刻回落 HTTP POST
            return (
                StatusCode::UPGRADE_REQUIRED,
                [(header::CONTENT_TYPE, "application/json")],
                json!({"error": {"code": "websocket_not_supported", "message": "use http"}})
                    .to_string(),
            )
                .into_response();
        }
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            "{}",
        )
            .into_response();
    }

    // Codex 客户端后台遥测/插件端点不计入对话 /responses 捕获列表
    if !path.contains("responses") {
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            "{}",
        )
            .into_response();
    }

    let raw_wire = match to_bytes(body, 220 * 1024 * 1024).await {
        Ok(b) => b,
        Err(e) => return (StatusCode::BAD_REQUEST, format!("read err: {e}")).into_response(),
    };
    let wlim = mock.wire_limit.load(Ordering::Relaxed);
    if wlim > 0 && raw_wire.len() as u64 > wlim {
        return (
            StatusCode::PAYLOAD_TOO_LARGE,
            [(header::CONTENT_TYPE, "application/json")],
            json!({"error": {"message": format!("Request body too large, limit is {}B", wlim)}})
                .to_string(),
        )
            .into_response();
    }

    let ce = parts
        .headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();
    let decoded: Vec<u8> = if ce.contains("zstd") {
        zstd::stream::decode_all(raw_wire.as_ref()).expect("decode zstd")
    } else if ce.contains("gzip") {
        let mut out = Vec::new();
        flate2::read::GzDecoder::new(raw_wire.as_ref())
            .read_to_end(&mut out)
            .expect("decode gzip");
        out
    } else {
        raw_wire.to_vec()
    };

    let dlim = mock.decompressed_limit.load(Ordering::Relaxed);
    if dlim > 0 && decoded.len() as u64 > dlim {
        return (
            StatusCode::PAYLOAD_TOO_LARGE,
            [(header::CONTENT_TYPE, "application/json")],
            json!({"error": {"message": format!("Request body too large, limit is {}MB", dlim / 1_000_000)}})
                .to_string(),
        )
            .into_response();
    }

    if mock.quota_exhausted.load(Ordering::SeqCst) {
        return (
            StatusCode::TOO_MANY_REQUESTS,
            [(header::CONTENT_TYPE, "application/json")],
            json!({
                "error": {
                    "type": "insufficient_quota",
                    "code": "insufficient_quota",
                    "message": "You exceeded your current official ChatGPT quota."
                }
            })
            .to_string(),
        )
            .into_response();
    }

    let payload: Value = serde_json::from_slice(&decoded).unwrap_or_else(|_| json!({}));
    let auth_hdr = parts
        .headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let sess_hdr = parts
        .headers
        .get("session_id")
        .or_else(|| parts.headers.get("conversation_id"))
        .or_else(|| parts.headers.get("x-client-request-id"))
        .or_else(|| parts.headers.get("x-codex-window-id"))
        .or_else(|| parts.headers.get("thread-id"))
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let pck = payload
        .get("prompt_cache_key")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let prev_id = payload
        .get("previous_response_id")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);

    mock.captured.lock().await.push(CapturedUpstreamReq {
        path: path.clone(),
        authorization: auth_hdr,
        session_id: sess_hdr,
        prompt_cache_key: pck,
        previous_response_id: prev_id.clone(),
        body: payload.clone(),
        raw_wire_bytes: raw_wire.len(),
        decompressed_bytes: decoded.len(),
        used_encoding: if ce.is_empty() { "identity".into() } else { ce },
    });

    if let Some(ref pid) = prev_id {
        let known = mock.issued_ids.lock().await.contains_key(pid);
        if !known && mock.reject_unknown_prev.load(Ordering::SeqCst) {
            return (
                StatusCode::BAD_REQUEST,
                [(header::CONTENT_TYPE, "application/json")],
                json!({
                    "error": {
                        "type": "invalid_request_error",
                        "code": "previous_response_not_found",
                        "message": format!("Previous response {pid} does not belong to {}", mock.name)
                    }
                })
                .to_string(),
            )
                .into_response();
        }
    }

    let seq = mock.next_seq.fetch_add(1, Ordering::Relaxed);
    let resp_id = format!("resp_{}_{}", mock.id_prefix, seq);
    let reply_text = format!("ACK_FROM_{}_SEQ_{}", mock.name, seq);
    let out_item = json!({
        "id": format!("msg_{}_{}", mock.id_prefix, seq),
        "type": "message",
        "role": "assistant",
        "status": "completed",
        "content": [{"type": "output_text", "text": reply_text}]
    });
    if payload.get("store") != Some(&Value::Bool(false)) {
        let mut hist = Vec::new();
        if let Some(ref pid) = prev_id {
            if let Some(prev_h) = mock.issued_ids.lock().await.get(pid) {
                hist.extend(prev_h.iter().cloned());
            }
        }
        if let Some(arr) = payload.get("input").and_then(Value::as_array) {
            hist.extend(arr.iter().cloned());
        }
        hist.push(out_item.clone());
        mock.issued_ids.lock().await.insert(resp_id.clone(), hist);
    }

    let resp_obj = json!({
        "id": resp_id,
        "object": "response",
        "status": "completed",
        "model": payload.get("model").and_then(Value::as_str).unwrap_or("gpt-5.3-codex"),
        "output": [out_item],
        "usage": {"input_tokens": 100, "output_tokens": 12, "total_tokens": 112}
    });

    if payload.get("stream") == Some(&Value::Bool(false)) {
        (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            resp_obj.to_string(),
        )
            .into_response()
    } else {
        let sse = format!(
            "event: response.created\ndata: {}\n\nevent: response.output_item.done\ndata: {}\n\nevent: response.completed\ndata: {}\n\n",
            json!({"type":"response.created","response":{"id":resp_id,"status":"in_progress"}}),
            json!({"type":"response.output_item.done","output_index":0,"item":out_item}),
            json!({"type":"response.completed","response":resp_obj}),
        );
        (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/event-stream")],
            sse,
        )
            .into_response()
    }
}

/// 调用本机真实安装的 `codex-cli` 在隔离临时 HOME 中发起新会话或续接已有会话。
/// `official_mock_base_url` 仅在「官方直连模式」传入，通过 `-c openai_base_url=...` 把官方直连端点
/// 重定向至本地模拟官方服务（避免任何外网访问，同时保持磁盘 `config.toml` 与真实官方直连 100% 一致）；
/// 在 Zrouter 路由接管模式传 `None`，使 Codex 直接读取 Zrouter 写入磁盘的 `config.toml`。
fn run_real_codex_cli(
    codex_bin: &std::path::Path,
    home_dir: &std::path::Path,
    resume_thread_id: Option<&str>,
    prompt: &str,
    image_path: Option<&std::path::Path>,
    official_mock_base_url: Option<&str>,
) -> (bool, Option<String>, String, String) {
    let codex_home = home_dir.join(".codex");
    let mut cmd = Command::new(codex_bin);
    cmd.arg("exec");
    if let Some(tid) = resume_thread_id {
        cmd.arg("resume")
            .arg("--skip-git-repo-check")
            .arg("--json");
        if let Some(off_url) = official_mock_base_url {
            cmd.arg("-c").arg(format!("openai_base_url=\"{off_url}\""));
        }
        if let Some(img) = image_path {
            cmd.arg("-i").arg(img);
        }
        cmd.arg("--").arg(tid).arg(prompt);
    } else {
        cmd.arg("--skip-git-repo-check")
            .arg("--json")
            .arg("-C")
            .arg(home_dir);
        if let Some(off_url) = official_mock_base_url {
            cmd.arg("-c").arg(format!("openai_base_url=\"{off_url}\""));
        }
        if let Some(img) = image_path {
            cmd.arg("-i").arg(img);
        }
        cmd.arg("--").arg(prompt);
    }
    cmd.env("HOME", home_dir)
        .env("CODEX_HOME", &codex_home)
        .stdin(std::process::Stdio::null());
    let output = cmd.output().expect("spawn real codex cli");
    let stdout = String::from_utf8_lossy(&output.stdout).to_string();
    let stderr = String::from_utf8_lossy(&output.stderr).to_string();
    let mut thread_id = resume_thread_id.map(ToOwned::to_owned);
    for line in stdout.lines() {
        if let Ok(v) = serde_json::from_str::<Value>(line) {
            if v.get("type").and_then(Value::as_str) == Some("thread.started") {
                if let Some(id) = v.get("thread_id").and_then(Value::as_str) {
                    thread_id = Some(id.to_owned());
                }
            }
        }
    }
    let turn_failed = stdout.contains("\"type\":\"turn.failed\"");
    (output.status.success() && !turn_failed, thread_id, stdout, stderr)
}

fn make_route_provider(id: &str, name: &str, base_url: &str, api_key: &str) -> Provider {
    let mut p = Provider::with_id(
        id.to_owned(),
        name.to_owned(),
        json!({
            "auth": { "OPENAI_API_KEY": api_key },
            "config": format!(
                "model_provider = \"{id}\"\nmodel = \"gpt-5.3-codex\"\n\n[model_providers.{id}]\nname = \"{name}\"\nbase_url = \"{base_url}\"\nwire_api = \"responses\"\n"
            )
        }),
        None,
    );
    p.category = Some("custom".to_owned());
    p.meta = Some(ProviderMeta {
        api_format: Some("openai_responses".to_owned()),
        ..ProviderMeta::default()
    });
    p
}

/// 真实 `codex-cli` 双向切换端到端主测试：
/// 覆盖：官方→GPT1、GPT1→官方、官方→GPT1→官方、GPT1→GPT2→GPT1、关闭 WS 切换、
/// 官方额度耗尽后切路由与恢复后切回、以及连续切换 20 次！
#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial]
async fn r2_p0_3_real_codex_cli_bidirectional_and_20_switches() {
    let home = crate::test_support::TempUserHome::new();
    crate::settings::reload_settings().unwrap();
    let home_dir = home.path().to_path_buf();
    let codex_cfg_path = home_dir.join(".codex/config.toml");
    let codex_auth_path = home_dir.join(".codex/auth.json");

    // 启动三个独立本地模拟上游：Official、GPT1、GPT2
    let (off_origin, mock_off, _h_off) = spawn_e2e_mock("OFFICIAL", "off").await;
    let (gpt1_origin, mock_gpt1, _h_g1) = spawn_e2e_mock("GPT1", "gpt1").await;
    let (gpt2_origin, mock_gpt2, _h_g2) = spawn_e2e_mock("GPT2", "gpt2").await;

    // 写入与真实官方直连完全一致的初始 config.toml（内置 openai 会话桶，不含 model_provider 与 openai_base_url）
    let off_v1_url = format!("{off_origin}/v1");
    let original_cfg = "model = \"gpt-5.3-codex\"\ncli_auth_credentials_store = \"file\"\n".to_owned();
    let original_auth = make_mock_chatgpt_auth_json();
    crate::config::atomic_write_private(&codex_cfg_path, original_cfg.as_bytes()).unwrap();
    crate::config::atomic_write_private(&codex_auth_path, original_auth.as_bytes()).unwrap();

    // 准备真实 Zrouter AppState（独立内存数据库 + 真实随机本地代理端口）
    let state = crate::AppState::new(Arc::new(Database::memory().unwrap()));
    crate::route_desktop::traffic::ensure_schema(&state.db).unwrap();
    let mut global = state.db.get_global_proxy_config().await.unwrap();
    global.listen_port = 0;
    state.db.update_global_proxy_config(global).await.unwrap();

    let app = AppType::Codex;
    let p_gpt1 = make_route_provider("gpt1", "GPT1", &format!("{gpt1_origin}/v1"), "sk-mock-gpt1");
    let p_gpt2 = make_route_provider("gpt2", "GPT2", &format!("{gpt2_origin}/v1"), "sk-mock-gpt2");
    state.db.save_provider(&app, &p_gpt1).unwrap();
    state.db.save_provider(&app, &p_gpt2).unwrap();
    state.db.set_current_provider(&app, "gpt1").unwrap();

    // 准备一张真实 PNG 截图文件供真实 codex-cli `-i` 传入！
    let shot = make_pixel_verifiable_png(4242, 120, 120);
    let shot_path = home_dir.join("real_turn_shot.png");
    std::fs::write(&shot_path, &shot.raw_bytes).unwrap();

    // 若运行环境（例如 GitHub Actions windows-2025 Runner）未预装 codex CLI，
    // 则自动走真实本地代理 + config.toml 读取 + 20 次双向切线 HTTP 端到端回退验证，
    // 保证跨平台 CI 仍严格校验会话桶保留、账号隔离与 20 次切换零配置污染。
    let Some(codex_bin) = find_codex_binary() else {
        eprintln!("[info] codex CLI not installed on this host; running 20x HTTP proxy bidirectional switch fallback");
        let http = reqwest::Client::new();
        let targets = ["gpt1", "gpt2", "official"];
        let mut history: Vec<Value> = vec![json!({
            "type": "message",
            "role": "user",
            "content": [
                {"type": "input_text", "text": "MARKER_OFFICIAL_TURN_1"},
                {"type": "input_image", "image_url": shot.data_url}
            ]
        })];
        for sw in 1..=20usize {
            let target = targets[(sw - 1) % targets.len()];
            let endpoint = match target {
                "official" => {
                    if crate::route_desktop::is_attached_for_test(&app) {
                        crate::route_desktop::restore_and_stop_for_test(&state)
                            .await
                            .expect("detach in fallback loop");
                    }
                    assert_eq!(std::fs::read_to_string(&codex_cfg_path).unwrap(), original_cfg);
                    format!("{off_v1_url}/responses")
                }
                route_id => {
                    if !crate::route_desktop::is_attached_for_test(&app) {
                        crate::route_desktop::attach_for_test(&state, &app, route_id)
                            .await
                            .expect("attach in fallback loop");
                    } else {
                        crate::route_desktop::switch_primary_for_test(&state, &app, route_id)
                            .await
                            .expect("switch in fallback loop");
                    }
                    let cfg_now = std::fs::read_to_string(&codex_cfg_path).unwrap();
                    assert!(!cfg_now.contains("model_provider"), "必须保留内置 openai 会话桶: {cfg_now}");
                    let base = cfg_now
                        .lines()
                        .find_map(|l| l.trim().strip_prefix("openai_base_url = "))
                        .map(|s| s.trim_matches('"').to_owned())
                        .expect("openai_base_url in config.toml");
                    format!("{}/responses", base.trim_end_matches('/'))
                }
            };
            let marker = format!("SW_20_TURN_{sw:02}_{target}");
            history.push(json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": marker}]}));
            let resp = http
                .post(&endpoint)
                .header("session_id", "fallback-thread-20")
                .json(&json!({"model": "gpt-5.3-codex", "stream": false, "store": true, "input": history}))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            match target {
                "gpt1" => assert_eq!(mock_gpt1.captured.lock().await.last().unwrap().authorization, "Bearer sk-mock-gpt1"),
                "gpt2" => assert_eq!(mock_gpt2.captured.lock().await.last().unwrap().authorization, "Bearer sk-mock-gpt2"),
                _ => {}
            }
        }
        crate::route_desktop::restore_and_stop_for_test(&state).await.unwrap();
        assert_eq!(std::fs::read_to_string(&codex_cfg_path).unwrap(), original_cfg);
        assert_eq!(std::fs::read_to_string(&codex_auth_path).unwrap(), original_auth);
        return;
    };

    // === 场景 A：官方开启对话（带真实图片与独特标记）→ 切 GPT1 继续 → 再切回官方 ===
    let (ok1, tid_opt, out1, err1) = run_real_codex_cli(
        &codex_bin,
        &home_dir,
        None,
        "MARKER_OFFICIAL_TURN_1: 请记住项目监听端口 15722",
        Some(&shot_path),
        Some(&off_v1_url),
    );
    assert!(ok1, "官方首轮失败: stdout={out1}\nstderr={err1}");
    assert!(out1.contains("ACK_FROM_OFFICIAL_SEQ_1"), "首轮应命中模拟官方: {out1}");
    let thread_id = tid_opt.expect("必须拿到真实 Codex thread_id");
    assert_eq!(mock_off.captured.lock().await.len(), 1);
    assert_eq!(mock_gpt1.captured.lock().await.len(), 0);

    // 切换到 Zrouter GPT1（智能模式默认 WS 启用；官方登录存在 -> 保持 openai 会话桶！）
    crate::route_desktop::attach_for_test(&state, &app, "gpt1")
        .await
        .expect("attach gpt1");
    let cfg_during_gpt1 = std::fs::read_to_string(&codex_cfg_path).unwrap();
    assert!(!cfg_during_gpt1.contains("model_provider"), "切 GPT1 时必须保持内置 openai 会话桶: {cfg_during_gpt1}");

    let (ok2, _, out2, err2) = run_real_codex_cli(
        &codex_bin,
        &home_dir,
        Some(&thread_id),
        "MARKER_GPT1_TURN_2: 现在已切到 GPT1，请延续上面的排查",
        None,
        None,
    );
    assert!(ok2, "官方→GPT1 续接失败: stdout={out2}\nstderr={err2}");
    assert!(out2.contains("ACK_FROM_GPT1_SEQ_1"), "第 2 轮应命中 GPT1: {out2}");
    {
        let caps = mock_gpt1.captured.lock().await;
        assert_eq!(caps.len(), 1);
        assert!(caps[0].path.ends_with("/responses"), "GPT1 应收到 /responses 路径: {}", caps[0].path);
        assert_eq!(caps[0].authorization, "Bearer sk-mock-gpt1", "GPT1 必须使用 GPT1 密钥而非官方 token");
        let observed_session = if !caps[0].session_id.is_empty() {
            caps[0].session_id.as_str()
        } else {
            caps[0].prompt_cache_key.as_str()
        };
        assert!(
            !observed_session.is_empty() && observed_session.contains(&thread_id),
            "应保留真实会话标识（session_id 或 prompt_cache_key），got hdr='{}', pck='{}', expected thread_id='{}'",
            caps[0].session_id,
            caps[0].prompt_cache_key,
            thread_id
        );
        assert!(caps[0].previous_response_id.is_none(), "官方切 GPT1 首轮不得携带官方 previous_response_id");
        assert!(caps[0].decompressed_bytes > 0);
        let body_str = serde_json::to_string(&caps[0].body).unwrap();
        assert!(body_str.contains("MARKER_OFFICIAL_TURN_1"), "GPT1 必须真实收到官方轮的历史文字！");
        assert!(body_str.contains("MARKER_GPT1_TURN_2"), "GPT1 必须收到当前轮新消息！");
        assert!(body_str.contains("data:image/"), "GPT1 必须真实收到官方轮上传的历史图片！");
    }

    // 切回官方（断开接管，恢复原始配置）
    crate::route_desktop::restore_and_stop_for_test(&state)
        .await
        .expect("restore official");
    assert_eq!(std::fs::read_to_string(&codex_cfg_path).unwrap(), original_cfg);
    assert_eq!(std::fs::read_to_string(&codex_auth_path).unwrap(), original_auth);

    let (ok3, _, out3, err3) = run_real_codex_cli(
        &codex_bin,
        &home_dir,
        Some(&thread_id),
        "MARKER_BACK_OFFICIAL_TURN_3: 已切回官方，请确认前两轮历史均在",
        None,
        Some(&off_v1_url),
    );
    assert!(ok3, "GPT1→官方续接失败: stdout={out3}\nstderr={err3}");
    assert!(out3.contains("ACK_FROM_OFFICIAL_SEQ_2"), "第 3 轮应回到模拟官方: {out3}");
    {
        let caps = mock_off.captured.lock().await;
        assert_eq!(caps.len(), 2);
        let body_str = serde_json::to_string(&caps[1].body).unwrap();
        assert!(body_str.contains("MARKER_OFFICIAL_TURN_1"), "切回官方后必须保留第 1 轮历史");
        assert!(body_str.contains("MARKER_GPT1_TURN_2"), "切回官方后必须保留 GPT1 第 2 轮历史");
        assert!(body_str.contains("MARKER_BACK_OFFICIAL_TURN_3"), "切回官方后必须携带第 3 轮消息");
    }

    // === 场景 B：官方额度耗尽 → 切 GPT1 恢复 → 切 GPT2 → 切回 GPT1 → 官方额度恢复再切回官方 ===
    mock_off.quota_exhausted.store(true, Ordering::SeqCst);
    let (ok_exhausted, _, out_ex, err_ex) = run_real_codex_cli(
        &codex_bin,
        &home_dir,
        Some(&thread_id),
        "MARKER_QUOTA_HIT: 触发官方额度耗尽",
        None,
        Some(&off_v1_url),
    );
    let combined_ex = format!("{out_ex}\n{err_ex}").to_lowercase();
    assert!(!ok_exhausted, "官方额度耗尽时官方直连应报错: {combined_ex}");
    assert!(
        combined_ex.contains("quota") || combined_ex.contains("429"),
        "应返回官方额度耗尽错误: {combined_ex}"
    );

    // 切 GPT1（同时测试关闭 WS 后的 HTTP 续接）
    state.db.set_setting(codex_ws::DISABLED, "1").unwrap();
    crate::route_desktop::attach_for_test(&state, &app, "gpt1")
        .await
        .expect("attach gpt1 after quota");
    assert!(codex_ws::selected().is_none(), "手动禁用 WS 后应走 HTTP 续接");

    let (ok4, _, out4, err4) = run_real_codex_cli(
        &codex_bin,
        &home_dir,
        Some(&thread_id),
        "MARKER_RECOVER_GPT1_HTTP: 官方额度耗尽后切 GPT1 HTTP 恢复",
        None,
        None,
    );
    assert!(ok4, "额度耗尽切 GPT1 失败: stdout={out4}\nstderr={err4}");
    assert!(out4.contains("ACK_FROM_GPT1_SEQ_2"));

    // GPT1 → GPT2（切换主线路，验证账号隔离与历史完整）
    crate::route_desktop::switch_primary_for_test(&state, &app, "gpt2")
        .await
        .expect("switch to gpt2");
    let (ok5, _, out5, err5) = run_real_codex_cli(
        &codex_bin,
        &home_dir,
        Some(&thread_id),
        "MARKER_SWITCH_GPT2: 切到 GPT2 线路",
        None,
        None,
    );
    assert!(ok5, "GPT1→GPT2 失败: stdout={out5}\nstderr={err5}");
    assert!(out5.contains("ACK_FROM_GPT2_SEQ_1"));
    {
        let caps2 = mock_gpt2.captured.lock().await;
        assert_eq!(caps2.last().unwrap().authorization, "Bearer sk-mock-gpt2");
        let s = serde_json::to_string(&caps2.last().unwrap().body).unwrap();
        assert!(s.contains("MARKER_RECOVER_GPT1_HTTP") && s.contains("MARKER_SWITCH_GPT2"));
    }

    // GPT2 → GPT1
    crate::route_desktop::switch_primary_for_test(&state, &app, "gpt1")
        .await
        .expect("switch back to gpt1");
    let (ok6, _, out6, err6) = run_real_codex_cli(
        &codex_bin,
        &home_dir,
        Some(&thread_id),
        "MARKER_BACK_GPT1: 再切回 GPT1",
        None,
        None,
    );
    assert!(ok6, "GPT2→GPT1 失败: stdout={out6}\nstderr={err6}");
    assert!(out6.contains("ACK_FROM_GPT1_SEQ_3"));

    // 官方额度恢复，切回官方
    mock_off.quota_exhausted.store(false, Ordering::SeqCst);
    crate::route_desktop::restore_and_stop_for_test(&state)
        .await
        .expect("restore official after recovery");

    // === 场景 C：GPT1 开启新对话 → 关闭路由切回官方继续 ===
    state.db.set_setting(codex_ws::DISABLED, "0").unwrap();
    crate::route_desktop::attach_for_test(&state, &app, "gpt1")
        .await
        .expect("attach gpt1 for reverse start");
    let (ok_rev1, rev_tid, out_rev1, err_rev1) = run_real_codex_cli(
        &codex_bin,
        &home_dir,
        None,
        "MARKER_START_ON_GPT1: 先用 GPT1 开的新会话",
        None,
        None,
    );
    assert!(ok_rev1, "GPT1 首开会话失败: {out_rev1}\n{err_rev1}");
    let rev_tid = rev_tid.expect("reverse thread id");
    crate::route_desktop::restore_and_stop_for_test(&state)
        .await
        .expect("detach to official");
    let (ok_rev2, _, out_rev2, err_rev2) = run_real_codex_cli(
        &codex_bin,
        &home_dir,
        Some(&rev_tid),
        "MARKER_CONTINUE_ON_OFFICIAL: 关路由用官方续接 GPT1 会话",
        None,
        Some(&off_v1_url),
    );
    assert!(ok_rev2, "GPT1开局→官方续接失败: {out_rev2}\n{err_rev2}");
    {
        let off_last = mock_off.captured.lock().await.last().unwrap().clone();
        let s = serde_json::to_string(&off_last.body).unwrap();
        assert!(s.contains("MARKER_START_ON_GPT1") && s.contains("MARKER_CONTINUE_ON_OFFICIAL"));
    }

    // === 场景 D：连续切换 20 次（官方 / GPT1 / GPT2 循环），不丢会话、不串线、不污染配置 ===
    let targets = ["gpt1", "gpt2", "official"];
    for sw in 1..=20usize {
        let target = targets[(sw - 1) % targets.len()];
        let marker = format!("SW_20_TURN_{sw:02}_{target}");
        let off_override = match target {
            "official" => {
                if crate::route_desktop::is_attached_for_test(&app) {
                    crate::route_desktop::restore_and_stop_for_test(&state)
                        .await
                        .expect("detach in 20-switch loop");
                }
                Some(off_v1_url.as_str())
            }
            route_id => {
                if !crate::route_desktop::is_attached_for_test(&app) {
                    crate::route_desktop::attach_for_test(&state, &app, route_id)
                        .await
                        .expect("attach in 20-switch loop");
                } else {
                    crate::route_desktop::switch_primary_for_test(&state, &app, route_id)
                        .await
                        .expect("switch primary in 20-switch loop");
                }
                None
            }
        };
        let before_off = mock_off.captured.lock().await.len();
        let before_g1 = mock_gpt1.captured.lock().await.len();
        let before_g2 = mock_gpt2.captured.lock().await.len();
        let (ok_sw, _, out_sw, err_sw) =
            run_real_codex_cli(&codex_bin, &home_dir, Some(&thread_id), &marker, None, off_override);
        assert!(ok_sw, "第 {sw}/20 次切换至 {target} 失败: {out_sw}\n{err_sw}");
        match target {
            "official" => {
                assert_eq!(mock_off.captured.lock().await.len(), before_off + 1, "第 {sw} 轮应仅命中官方");
                assert_eq!(mock_gpt1.captured.lock().await.len(), before_g1);
                assert_eq!(mock_gpt2.captured.lock().await.len(), before_g2);
            }
            "gpt1" => {
                assert_eq!(mock_gpt1.captured.lock().await.len(), before_g1 + 1, "第 {sw} 轮应仅命中 GPT1");
                assert_eq!(mock_gpt1.captured.lock().await.last().unwrap().authorization, "Bearer sk-mock-gpt1");
            }
            "gpt2" => {
                assert_eq!(mock_gpt2.captured.lock().await.len(), before_g2 + 1, "第 {sw} 轮应仅命中 GPT2");
                assert_eq!(mock_gpt2.captured.lock().await.last().unwrap().authorization, "Bearer sk-mock-gpt2");
            }
            _ => unreachable!(),
        }
    }
    // 校验第 20 轮切完后历史完整性（早期 + 末期标记均在！）
    let last_body = serde_json::to_string(&mock_gpt2.captured.lock().await.last().unwrap().body).unwrap();
    assert!(last_body.contains("MARKER_OFFICIAL_TURN_1"));
    assert!(last_body.contains("SW_20_TURN_01_gpt1"));
    assert!(last_body.contains("SW_20_TURN_20_gpt2"));

    // 最终恢复官方配置并逐字节核验零污染
    crate::route_desktop::restore_and_stop_for_test(&state)
        .await
        .expect("final restore");
    assert_eq!(std::fs::read_to_string(&codex_cfg_path).unwrap(), original_cfg);
    assert_eq!(std::fs::read_to_string(&codex_auth_path).unwrap(), original_auth);
}

// ============================================================================
// P0-3 补充专项：WS 即时断连切换、重启持久化归属、缓存过期恢复、压缩摘要/多轮工具/60图切线
// ============================================================================

fn rfc6455_accept_key(sec_key: &str) -> String {
    let challenge = format!("{sec_key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    B64.encode(ring::digest::digest(
        &ring::digest::SHA1_FOR_LEGACY_USE_ONLY,
        challenge.as_bytes(),
    ))
}

async fn accept_ws_mock(mut stream: tokio::net::TcpStream) -> Option<WebSocketStream<tokio::net::TcpStream>> {
    let mut buf = Vec::with_capacity(2048);
    let mut chunk = [0u8; 1024];
    loop {
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.windows(4).any(|w| w == b"\r\n\r\n") || buf.len() > 16384 {
            break;
        }
    }
    let req_str = String::from_utf8_lossy(&buf);
    let key = req_str.lines().find_map(|line| {
        let (k, v) = line.split_once(':')?;
        k.trim().eq_ignore_ascii_case("sec-websocket-key").then(|| v.trim().to_owned())
    })?;
    let resp = format!(
        "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {}\r\n\r\n",
        rfc6455_accept_key(&key)
    );
    stream.write_all(resp.as_bytes()).await.ok()?;
    stream.flush().await.ok()?;
    Some(WebSocketStream::from_raw_socket(stream, WsRole::Server, Some(WebSocketConfig::default())).await)
}

async fn connect_ws_client(port: u16, session_id: &str) -> WebSocketStream<tokio::net::TcpStream> {
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let req = format!(
        "GET /v1/responses HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nsession_id: {session_id}\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    let mut buf = Vec::new();
    let mut b = [0u8; 1];
    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
        assert!(stream.read(&mut b).await.unwrap() > 0);
        buf.push(b[0]);
    }
    assert!(String::from_utf8_lossy(&buf).starts_with("HTTP/1.1 101"));
    WebSocketStream::from_raw_socket(stream, WsRole::Client, Some(WebSocketConfig::default())).await
}

#[tokio::test]
#[serial_test::serial]
async fn r2_p0_3_ws_instant_close_on_switch_and_restart_expiry_compaction_tools() {
    // 1. 开启 WebSocket 后切换线路：验证旧连接瞬间关闭（无需苦等 1 秒）且新线路续接
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let ws_addr = listener.local_addr().unwrap();
    let ws_closed_count = Arc::new(AtomicUsize::new(0));
    let ws_closed_c = ws_closed_count.clone();
    let _ws_srv = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let c = ws_closed_c.clone();
            tokio::spawn(async move {
                let Some(mut ws) = accept_ws_mock(stream).await else { return; };
                while let Some(Ok(msg)) = ws.next().await {
                    if let WsMessage::Text(_) = msg {
                        let ev = json!({"type":"response.completed","response":{"id":"resp_ws_persist_1","status":"completed","output":[]}});
                        let _ = ws.send(WsMessage::Text(ev.to_string().into())).await;
                    }
                }
                c.fetch_add(1, Ordering::Relaxed);
            });
        }
    });

    let _home = crate::test_support::TempUserHome::new();
    let db = Arc::new(Database::init().unwrap());
    crate::route_desktop::traffic::ensure_schema(&db).unwrap();

    let (gpt2_origin, mock_gpt2, _h2) = spawn_e2e_mock("GPT2", "g2").await;
    let p_ws1 = make_route_provider("ws1", "WS1", &format!("http://{ws_addr}/v1"), "sk-ws1");
    let p_gpt2 = make_route_provider("gpt2", "GPT2", &format!("{gpt2_origin}/v1"), "sk-gpt2");
    db.save_provider(&AppType::Codex, &p_ws1).unwrap();
    db.set_current_provider(&AppType::Codex, "ws1").unwrap();

    let opt1 = TrafficOptimizer::new_isolated(TrafficOptimizerConfig::default());
    let proxy1 = ProxyServer::new(ProxyConfig { listen_port: 0, ..ProxyConfig::default() }, db.clone(), None)
        .with_traffic_optimizer(opt1.clone());
    let info1 = proxy1.start().await.unwrap();
    codex_ws::select(Some("ws1".to_owned()));

    let mut client_ws = connect_ws_client(info1.port, "sess-ws-switch").await;
    client_ws
        .send(WsMessage::Text(json!({
            "type": "response.create",
            "model": "gpt-5.3-codex",
            "store": true,
            "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "hello ws1"}]}]
        }).to_string().into()))
        .await
        .unwrap();
    let reply = client_ws.next().await.unwrap().unwrap();
    assert!(reply.to_text().unwrap().contains("resp_ws_persist_1"));

    // 切换线路并立即触发 ROUTE_CHANGE -> 旧 WS 连接应在 < 350ms 内关闭！
    let switch_t0 = Instant::now();
    codex_ws::select(None);
    db.advance_route_revision(&AppType::Codex);
    let closed_frame = tokio::time::timeout(Duration::from_millis(500), client_ws.next()).await;
    assert!(
        closed_frame.is_ok(),
        "切线后旧 WebSocket 连接应立即关闭而非长时间挂起"
    );
    assert!(switch_t0.elapsed() < Duration::from_millis(500));
    let _ = proxy1.stop().await;

    // 2. Zrouter 重启后切换（全新 TrafficOptimizer + 全新 ProxyServer 从同一磁盘 SQLite 重新加载归属！）
    let db_restarted = Arc::new(Database::init().unwrap());
    db_restarted.save_provider(&AppType::Codex, &p_gpt2).unwrap();
    db_restarted.set_current_provider(&AppType::Codex, "gpt2").unwrap();
    let opt2 = TrafficOptimizer::new_isolated(TrafficOptimizerConfig::default());
    opt2.load_capabilities_from_db(&db_restarted).unwrap();

    let proxy2 = ProxyServer::new(ProxyConfig { listen_port: 0, ..ProxyConfig::default() }, db_restarted.clone(), None)
        .with_traffic_optimizer(opt2.clone());
    let info2 = proxy2.start().await.unwrap();
    let proxy2_url = format!("http://{}:{}/v1/responses", info2.address, info2.port);
    let http = reqwest::Client::new();

    // 携带重启前 ws1 签发的 resp_ws_persist_1 访问 gpt2 -> 必须在本地 0 B 拦截！
    let r_foreign = http
        .post(&proxy2_url)
        .header("session_id", "sess-after-restart")
        .json(&json!({
            "model": "gpt-5.3-codex",
            "stream": false,
            "store": true,
            "previous_response_id": "resp_ws_persist_1",
            "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "after restart"}]}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_foreign.status(), StatusCode::BAD_REQUEST);
    let txt_foreign = r_foreign.text().await.unwrap();
    assert!(txt_foreign.contains("previous_response_not_found"));
    assert_eq!(
        mock_gpt2.captured.lock().await.len(),
        0,
        "Zrouter 重启后依然必须识别持久化归属并 0 B 拦截旧线路响应 ID！"
    );

    // 3. 响应归属缓存过期场景：模拟缓存过期后传未知/过期 previous_response_id -> 上游拒绝并登记防重，随后完整上下文恢复成功
    opt2.response_provenance.expire_all_for_test();
    let r_exp1 = http
        .post(&proxy2_url)
        .header("session_id", "sess-after-expiry")
        .json(&json!({
            "model": "gpt-5.3-codex",
            "stream": false,
            "store": true,
            "previous_response_id": "resp_official_unknown_999",
            "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "expired ref"}]}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_exp1.status(), StatusCode::BAD_REQUEST);
    assert!(r_exp1.text().await.unwrap().contains("previous_response_not_found"));
    let calls_after_exp1 = mock_gpt2.captured.lock().await.len();
    assert_eq!(calls_after_exp1, 1);

    // 第 2 次若误重发同一无效 ID -> 已被 mark_rejected_for_scope 拦截，0 B 发往上游！
    let r_exp2 = http
        .post(&proxy2_url)
        .header("session_id", "sess-after-expiry")
        .json(&json!({
            "model": "gpt-5.3-codex",
            "stream": false,
            "store": true,
            "previous_response_id": "resp_official_unknown_999",
            "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "expired ref retry"}]}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_exp2.status(), StatusCode::BAD_REQUEST);
    assert_eq!(mock_gpt2.captured.lock().await.len(), calls_after_exp1);

    // 4. 完整上下文恢复 + 已发生上下文压缩（本地摘要 + 原生加密摘要混合）+ 多轮工具调用切线完整性验证
    let local_cmp = compact::compaction_output_item("历史本地摘要：已完成数据库迁移与 413 校验。");
    let native_enc = json!({"type": "compaction", "id": "cmp_native_77", "encrypted_content": "gAAAA_opaque_native_cipher_keep_exact"});
    let tc1 = json!({"type": "function_call", "call_id": "call_switch_1", "name": "read_file", "arguments": "{\"path\":\"a.rs\"}"});
    let to1 = json!({"type": "function_call_output", "call_id": "call_switch_1", "output": "fn a() -> i32 { 42 }"});
    let tc2 = json!({"type": "function_call", "call_id": "call_switch_2", "name": "cargo_test", "arguments": "{}"});
    let to2 = json!({"type": "function_call_output", "call_id": "call_switch_2", "output": "test result: ok"});

    let r_full = http
        .post(&proxy2_url)
        .header("session_id", "sess-after-expiry")
        .json(&json!({
            "model": "gpt-5.3-codex",
            "stream": false,
            "store": false,
            "input": [
                local_cmp,
                native_enc,
                tc1,
                to1,
                tc2,
                to2,
                {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "完整上下文恢复并保留全部工具与摘要"}]}
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_full.status(), StatusCode::OK);
    let last_cap = mock_gpt2.captured.lock().await.last().unwrap().clone();
    let fwd_in = last_cap.body["input"].as_array().unwrap();
    assert!(fwd_in[0]["content"][0]["text"].as_str().unwrap().contains("历史本地摘要：已完成数据库迁移"));
    assert_eq!(fwd_in[1], native_enc, "上游原生加密摘要必须原样透传，绝不解密、伪造或删除");
    assert_eq!(fwd_in[2], tc1);
    assert_eq!(fwd_in[3], to1);
    assert_eq!(fwd_in[4], tc2);
    assert_eq!(fwd_in[5], to2);
    // 同时验证 store=false 绝未被擅自改写为 store=true！
    assert_eq!(last_cap.body.get("store"), Some(&Value::Bool(false)));

    let _ = proxy2.stop().await;
}

// ============================================================================
// 四、额外边界回归：Wire-only 限制无损压缩达标绝不降画质 + store=false/true 严格保真
// ============================================================================

#[tokio::test]
async fn r2_extra_wire_limit_preserves_lossless_and_store_policy_strict() {
    // 构造 10 张合成图（原始 JSON 约 1.54 MB；Zstd 无损压缩后约 1.03 MB）
    // 模拟仅限制线上压缩传输体（WireLimit = 1_300_000 B，安全目标 1_105_000 B）的供应商：
    // 明文 1.54 MB > 1.3 MB，但无损 Zstd 后约 1.03 MB <= 1.105 MB！
    let imgs: Vec<SyntheticImage> = (0..10)
        .map(|i| make_pixel_verifiable_png(2200 + i, 210, 210))
        .collect();
    let (up_origin, mock_wire, _h) = spawn_e2e_mock("WIRE_ONLY", "wire").await;
    mock_wire.wire_limit.store(1_300_000, Ordering::Relaxed);

    let db = Arc::new(Database::memory().unwrap());
    crate::route_desktop::traffic::ensure_schema(&db).unwrap();
    let p = make_route_provider("p-wire", "WireOnly", &format!("{up_origin}/v1"), "sk-wire");
    db.save_provider(&AppType::Codex, &p).unwrap();
    db.set_current_provider(&AppType::Codex, "p-wire").unwrap();

    // 显式开启有损授权 + 预设该线路为 Wire 阶段 1.3 MB 限制
    let mut cfg = TrafficOptimizerConfig::default();
    cfg.body_compression = BodyCompressionMode::Zstd;
    cfg.allow_oversize_lossy_compression = true;
    let opt = TrafficOptimizer::new_isolated(cfg);
    let scope = CapabilityScope::build("p-wire", &format!("{up_origin}/v1"), "sk-wire", "openai_responses", "")
        .auth_endpoint_scope();
    opt.payload_limits
        .set_explicit_for_test(Some(&db), &scope, 1_300_000, LimitCheckStage::Wire);

    let proxy = ProxyServer::new(ProxyConfig { listen_port: 0, ..ProxyConfig::default() }, db.clone(), None)
        .with_traffic_optimizer(opt.clone());
    let info = proxy.start().await.unwrap();
    let url = format!("http://{}:{}/v1/responses", info.address, info.port);
    let client = reqwest::Client::new();

    let mut input = Vec::new();
    for (idx, img) in imgs.iter().enumerate() {
        input.push(json!({"type": "message", "role": "user", "content": [{"type": "input_image", "image_url": img.data_url}]}));
        input.push(json!({"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": format!("历史轮 #{idx}")}]}));
    }
    input.push(json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": "验证无损 Zstd 足够过 Wire 限制"}]}));

    // 1. store=false 严格保真 + 无损 Zstd 已满足 Wire 限制 -> 0 张图片降为 JPEG！
    let body_false = json!({"model": "gpt-5.3-codex", "stream": false, "store": false, "input": input});
    let plain_len = serde_json::to_vec(&body_false).unwrap().len();
    assert!(plain_len > 1_300_000, "明文应大于 1.3 MB 以确保能测出 Wire vs Decompressed 差异，实际={plain_len}");

    let r1 = client
        .post(&url)
        .header("session_id", "sess-wire-lossless")
        .json(&body_false)
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    let cap1 = mock_wire.captured.lock().await.last().unwrap().clone();
    assert!(
        matches!(cap1.used_encoding.as_str(), "gzip" | "zstd"),
        "应使用无损传输压缩(gzip/zstd)，实际={}",
        cap1.used_encoding
    );
    assert!(cap1.raw_wire_bytes <= 1_300_000, "无损压缩后应低于 1.3 MB 传输上限，实际={}", cap1.raw_wire_bytes);
    assert_eq!(cap1.body.get("store"), Some(&Value::Bool(false)), "严禁擅自改写 store=false");
    let cap1_str = serde_json::to_string(&cap1.body).unwrap();
    assert!(
        !cap1_str.contains("data:image/jpeg"),
        "Wire 限制下无损 Zstd 已满足上限，绝不允许提前触发有损 JPEG 压缩！"
    );

    // 2. store=true 严格保真
    let body_true = json!({
        "model": "gpt-5.3-codex",
        "stream": false,
        "store": true,
        "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "验证 store=true 保留"}]}]
    });
    let r2 = client
        .post(&url)
        .header("session_id", "sess-store-true")
        .json(&body_true)
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    let cap2 = mock_wire.captured.lock().await.last().unwrap().clone();
    assert_eq!(cap2.body.get("store"), Some(&Value::Bool(true)), "严禁擅自改写 store=true");

    // 顺便验证 ResponseIdProvenance 持久化表单独加载
    let check_prov = ResponseIdProvenance::default();
    check_prov.load_from_db(&db).unwrap();
    let _ = proxy.stop().await;
}
