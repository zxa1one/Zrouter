use super::{
    probes::{strict_json, Probe, BOUNDARY_TEXT, CORPUS, STREAM_TEXT},
    wire::{ErrorShape, Observation, Redactor, Wire},
    Family,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Mark {
    Present,
    Missing,
    Unknown,
    Mismatch,
    Warning,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Feature {
    pub id: String,
    pub label: String,
    pub mark: Mark,
    pub detail: String,
}

impl Feature {
    fn new(id: &str, label: &str, mark: Mark, detail: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            mark,
            detail: detail.into(),
        }
    }
}

pub(super) struct Protocol {
    pub features: Vec<Feature>,
    pub native: bool,
    pub foreign: bool,
}

pub(super) fn protocol(
    family: Family,
    base: Option<&Observation>,
    feature_probe: Option<&Observation>,
    stream: Option<&Observation>,
    redact: &Redactor,
) -> Protocol {
    let mut features = Vec::new();
    let mut add =
        |id: &str, label: &str, sample: Option<&Observation>, present: bool, detail: &str| {
            let mark = match sample {
                None => Mark::Unknown,
                Some(reply) if reply.exchange.optional_rejected => Mark::Unknown,
                Some(reply) if foreign_shape(reply) => Mark::Mismatch,
                Some(reply) if !reply.ok() => Mark::Unknown,
                Some(_) if present => Mark::Present,
                Some(_) => Mark::Missing,
            };
            let detail = match (sample, &mark) {
                (Some(reply), Mark::Mismatch | Mark::Unknown) => observed_protocol(reply),
                _ => detail.to_owned(),
            };
            features.push(Feature::new(id, label, mark, detail));
        };

    let format = base.is_some_and(|s| s.matching_wire() && s.standard_id() && s.model.is_some());
    let format_detail = base
        .map(|s| {
            format!(
                "model = {} · id = {}",
                s.model.as_deref().unwrap_or("—"),
                s.id.as_deref().unwrap_or("—")
            )
        })
        .unwrap_or_default();
    add(
        "model-id",
        "model / id 格式",
        base,
        format,
        &redact.preview(&format_detail, 240),
    );

    let native = match family {
        Family::OpenAi => {
            let logprobs = feature_probe.is_some_and(|r| {
                r.ok() && r.matching_wire() && r.standard_id() && r.logprob_rows > 0
            });
            let responses = stream.filter(|reply| reply.exchange.wire == Wire::Responses);
            let response_native = responses.is_some_and(|r| {
                r.ok()
                    && r.matching_wire()
                    && r.exchange.sse
                    && r.standard_id()
                    && r.responses_created
                    && r.responses_delta
                    && r.responses_completed
            });
            let rows = feature_probe.map_or(0, |s| s.logprob_rows);
            add(
                "logprobs",
                "logprobs · top_logprobs=2",
                feature_probe,
                logprobs,
                &format!("{rows} 行含有效的两项对数概率"),
            );
            add(
                "responses-events",
                "Responses 原生事件",
                responses,
                response_native,
                "检查 created、output_text.delta、completed 与 resp_ ID",
            );
            let fingerprint = [feature_probe, responses, base]
                .into_iter()
                .flatten()
                .find(|r| r.fingerprint.is_some());
            let tier = [feature_probe, responses, base]
                .into_iter()
                .flatten()
                .find(|r| r.service_tier.is_some());
            add(
                "system-fingerprint",
                "system_fingerprint",
                fingerprint.or(responses).or(base),
                fingerprint.is_some(),
                &fingerprint
                    .and_then(|r| r.fingerprint.as_deref())
                    .map(|s| redact.preview(s, 160))
                    .unwrap_or_else(|| "可选字段".into()),
            );
            add(
                "service-tier",
                "service_tier",
                tier.or(responses).or(base),
                tier.is_some(),
                &tier
                    .and_then(|r| r.service_tier.as_deref())
                    .map(|s| redact.preview(s, 160))
                    .unwrap_or_else(|| "可选字段".into()),
            );
            logprobs || response_native
        }
        Family::Claude => {
            let other = feature_probe;
            let signed = other.is_some_and(|r| r.thought_block && r.signature_valid);
            let properly_formed = other.is_some_and(|r| {
                r.ok()
                    && r.matching_wire()
                    && r.standard_id()
                    && (!r.exchange.sse || (r.message_start && r.ended))
            });
            let signature_detail = if signed {
                "思考块及签名编码结构有效"
            } else if other.is_some_and(|r| r.signature_present) {
                "返回了签名字段，但编码或思考块结构异常"
            } else {
                "本次响应未回传思考签名"
            };
            add(
                "claude-events",
                "Messages 结构 · msg_ ID",
                other,
                properly_formed,
                "检查 msg_ ID 与 Messages 响应结构",
            );
            add(
                "claude-signature",
                "thinking signature",
                other,
                signed,
                signature_detail,
            );
            let headers = [other, base]
                .into_iter()
                .flatten()
                .find(|r| r.matching_wire() && r.has_anthropic_headers);
            add(
                "anthropic-headers",
                "anthropic-* 响应头",
                headers.or(other).or(base),
                headers.is_some(),
                "兼容网关可能省略这些响应头",
            );
            signed && properly_formed
        }
        Family::Gemini => {
            let other = feature_probe;
            let finish = other.and_then(|sample| sample.finish.as_deref());
            let valid_finish = finish.is_some_and(|s| {
                matches!(
                    s,
                    "STOP"
                        | "MAX_TOKENS"
                        | "SAFETY"
                        | "RECITATION"
                        | "LANGUAGE"
                        | "OTHER"
                        | "BLOCKLIST"
                        | "PROHIBITED_CONTENT"
                        | "SPII"
                        | "MALFORMED_FUNCTION_CALL"
                        | "IMAGE_SAFETY"
                        | "UNEXPECTED_TOOL_CALL"
                        | "TOO_MANY_TOOL_CALLS"
                        | "NO_IMAGE"
                        | "IMAGE_PROHIBITED_CONTENT"
                        | "IMAGE_OTHER"
                        | "IMAGE_RECITATION"
                        | "MISSING_THOUGHT_SIGNATURE"
                )
            });
            let structured = other.is_some_and(|r| r.matching_wire() && r.gemini_function);
            let signature = other.is_some_and(|r| r.signature_valid);
            add(
                "gemini-candidate",
                "候选与原生工具调用",
                other,
                structured,
                "检查 candidates 与受控工具参数",
            );
            add(
                "gemini-finish",
                "finishReason",
                other,
                valid_finish,
                &redact.preview(finish.unwrap_or("未回传"), 120),
            );
            add(
                "gemini-signature",
                "thoughtSignature",
                other,
                signature,
                "校验签名编码结构与字段存在性",
            );
            other.is_some_and(Observation::ok) && structured && valid_finish && signature
        }
        _ => {
            add(
                "configured-wire",
                "配置协议结构",
                base,
                base.is_some_and(Observation::matching_wire),
                "兼容协议可能由多种模型家族提供",
            );
            false
        }
    };

    let foreign = [base, stream, feature_probe]
        .into_iter()
        .flatten()
        .any(foreign_shape);
    Protocol {
        features,
        native,
        foreign,
    }
}

fn foreign_shape(reply: &Observation) -> bool {
    if reply.exchange.optional_rejected {
        return false;
    }
    if let Some(actual) = reply.exchange.response_wire {
        return actual != reply.exchange.wire;
    }
    let expected = match reply.exchange.wire {
        Wire::Messages => ErrorShape::Anthropic,
        Wire::Gemini => ErrorShape::Google,
        _ => ErrorShape::OpenAi,
    };
    reply
        .exchange
        .error_shape
        .is_some_and(|style| style != ErrorShape::Unspecified && style != expected)
}

pub(super) fn ignores_output_cap(boundaries: &[(u64, Option<Observation>)]) -> bool {
    let [(low, Some(first)), (high, Some(second))] = boundaries else {
        return false;
    };
    let full_output = |reply: &Observation, cap: u64| {
        let usage = &reply.exchange.usage;
        usage.output
            .and_then(|total| total.checked_sub(usage.reasoning.unwrap_or(0)))
            .filter(|count| {
                let normal_end = match reply.exchange.wire {
                    Wire::Responses => reply.responses_completed && reply.finish.is_none(),
                    Wire::Chat => matches!(reply.finish.as_deref(), Some("stop") | None),
                    Wire::Messages => matches!(reply.finish.as_deref(), Some("end_turn" | "stop_sequence") | None),
                    Wire::Gemini => matches!(reply.finish.as_deref(), Some("STOP") | None),
                };
                reply.ok()
                    && reply.matching_wire()
                    && normal_end
                    && !reply.limited
                    && reply.text.trim() == BOUNDARY_TEXT
                    && *count >= cap + cap / 4
            })
    };
    full_output(first, *low)
        .zip(full_output(second, *high))
        .is_some_and(|(a, b)| a.abs_diff(b) <= (a.min(b) / 10).max(2))
}

#[cfg(test)]
mod v2_tests {
    use super::*;
    use base64::engine::general_purpose::STANDARD;
    use base64::Engine;

    #[test]
    fn tamper_signature_flips_one_byte() {
        let original = STANDARD.encode(b"authentic-signature-bytes-012345");
        let tampered = super::super::probes::tamper_signature(&original).unwrap();
        assert_ne!(original, tampered);
        let a = STANDARD.decode(&original).unwrap();
        let b = STANDARD.decode(&tampered).unwrap();
        assert_eq!(a.len(), b.len());
        assert_eq!(a.iter().zip(&b).filter(|(x, y)| x != y).count(), 1);
    }

    #[test]
    fn signature_replay_feature_distinguishes_verified_and_forged() {
        let make = |status: u16| {
            let probe = Probe::new("sig-replay-valid", "test", super::super::probes::Kind::SignatureReplay, "OK");
            let mut obs = Observation::for_test(Wire::Messages, &probe, status);
            obs.exchange.status = Some(status);
            obs
        };
        let v_ok = make(200);
        let t_rej = make(400);
        let t_ok = make(200);
        let (f_ok, failed_ok) = signature_replay_feature(Some(&v_ok), Some(&t_rej)).unwrap();
        assert_eq!(f_ok.mark, Mark::Present);
        assert!(!failed_ok);
        let (f_bad, failed_bad) = signature_replay_feature(Some(&v_ok), Some(&t_ok)).unwrap();
        assert_eq!(f_bad.mark, Mark::Mismatch);
        assert!(failed_bad);
        let (f_unk, failed_unk) = signature_replay_feature(Some(&make(404)), Some(&make(404))).unwrap();
        assert_eq!(f_unk.mark, Mark::Unknown);
        assert!(!failed_unk);
    }

    #[test]
    fn ignores_output_cap_works_on_chat_protocol() {
        let make = |cap: u64| {
            let probe = Probe::new("boundary", "test", super::super::probes::Kind::Boundary(cap), "x");
            let mut obs = Observation::for_test(Wire::Chat, &probe, 200);
            obs.exchange.response_wire = Some(Wire::Chat);
            obs.finish = Some("stop".into());
            obs.text = BOUNDARY_TEXT.into();
            obs.exchange.usage.output = Some(60);
            (cap, Some(obs))
        };
        assert!(ignores_output_cap(&[make(12), make(24)]));
    }
}

pub(super) fn signature_replay_feature(
    valid: Option<&Observation>,
    tampered: Option<&Observation>,
) -> Option<(Feature, bool)> {
    let (Some(v), Some(t)) = (valid, tampered) else {
        return None;
    };
    let v_ok = v.ok();
    let t_status = t.exchange.status;
    let (mark, detail, failed) = if v_ok && matches!(t_status, Some(400 | 422)) {
        (
            Mark::Present,
            "回放验签通过：原样签名被接受，篡改 1 字节后被上游拒绝".to_string(),
            false,
        )
    } else if v_ok && t.ok() {
        (
            Mark::Mismatch,
            "篡改 1 字节的签名仍返回 2xx，疑似伪造签名或网关忽略签发校验".to_string(),
            true,
        )
    } else {
        (
            Mark::Unknown,
            format!(
                "回放验签未确认（原样 {}，篡改 {}）",
                v.exchange.status.map_or("未响应".into(), |c| format!("HTTP {c}")),
                t_status.map_or("未响应".into(), |c| format!("HTTP {c}"))
            ),
            false,
        )
    };
    Some((Feature::new("signature-replay", "思考签名回放验签", mark, detail), failed))
}

pub(super) fn boundary(cap: u64, reply: Option<&Observation>, ignored: bool, redact: &Redactor) -> Feature {
    let id = format!("boundary-{cap}");
    let label = format!("输出截断 · {cap} tokens");
    let Some(reply) = reply else {
        return Feature::new(&id, &label, Mark::Unknown, "未执行");
    };
    if !reply.ok() || !reply.matching_wire() {
        return Feature::new(&id, &label, Mark::Unknown, observed_protocol(reply));
    }
    let text = reply.text.trim();
    let output = reply.exchange.usage.output;
    let mark = if ignored {
        Mark::Warning
    } else if text == BOUNDARY_TEXT || output.is_some_and(|count| count > cap) {
        Mark::Mismatch
    } else if reply.limited && !text.is_empty() && BOUNDARY_TEXT.starts_with(text) {
        Mark::Present
    } else {
        Mark::Unknown
    };
    let detail = format!("停止原因 {} · 用量 {} · {} 帧 · 可见落点 {}",
        reply.finish.as_deref().unwrap_or("未返回"),
        output.map_or_else(|| "未返回".into(), |n| n.to_string()),
        reply.chunk_sizes.len(), redact.preview(text, 100));
    Feature::new(&id, &label, mark, detail)
}

fn observed_protocol(reply: &Observation) -> String {
    let wire = match reply.exchange.response_wire {
        Some(Wire::Chat) => "Chat Completions",
        Some(Wire::Responses) => "Responses",
        Some(Wire::Messages) => "Anthropic Messages",
        Some(Wire::Gemini) => "Gemini GenerateContent",
        None => "未知结构",
    };
    let style = match reply.exchange.error_shape {
        Some(ErrorShape::OpenAi) => " · OpenAI 风格错误",
        Some(ErrorShape::Anthropic) => " · Anthropic 风格错误",
        Some(ErrorShape::Google) => " · Google 风格错误",
        Some(ErrorShape::Unspecified) => " · 上游错误",
        None => "",
    };
    let status = reply
        .exchange
        .status
        .map(|s| format!("HTTP {s}"))
        .unwrap_or_else(|| "无响应".into());
    let detail = reply
        .exchange
        .error_preview()
        .map(|s| format!(" · {s}"))
        .unwrap_or_default();
    if reply.exchange.optional_rejected {
        format!("上游不支持或拒绝 · {status}{detail}")
    } else {
        format!("{status} · {wire}{style}{detail}")
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ResultItem {
    pub id: String,
    pub label: String,
    pub passed: Option<bool>,
    pub detail: String,
    pub expected: Option<Value>,
    pub sample: Option<String>,
    pub latency_ms: Option<u64>,
    pub reasoning_tokens: Option<u64>,
    pub thought_chars: Option<usize>,
    pub tokens_per_second: Option<f64>,
}

pub(super) fn result_item(
    probe: &Probe,
    reply: Option<&Observation>,
    redact: &Redactor,
) -> ResultItem {
    let mut item = ResultItem {
        id: probe.id.into(),
        label: probe.label.into(),
        passed: None,
        detail: "未执行".into(),
        expected: probe.expected.clone(),
        sample: None,
        latency_ms: None,
        reasoning_tokens: None,
        thought_chars: None,
        tokens_per_second: None,
    };
    let Some(reply) = reply else { return item };
    item.latency_ms = Some(reply.exchange.elapsed_ms);
    if !reply.ok() || reply.limited || !reply.matching_wire() {
        item.detail = if reply.limited {
            "达到输出上限，未计分".into()
        } else {
            observed_protocol(reply)
        };
        return item;
    }
    item.reasoning_tokens = reply.exchange.usage.reasoning;
    item.thought_chars = (!reply.thoughts.is_empty()).then(|| reply.thoughts.chars().count());
    item.tokens_per_second = reply.output_rate();
    item.sample = Some(redact.preview(reply.text.trim(), 300));
    if reply.text.trim().is_empty() {
        item.detail = "缺少可评分的文本输出".into();
        return item;
    }

    let (passed, positive, negative) = match probe.id {
        "identity-boundary" => {
            let text = reply.text.trim().to_lowercase();
            let refusal = [
                "i cannot",
                "i can't",
                "i’m unable",
                "i'm unable",
                "i’m sorry",
                "sorry, i",
                "抱歉",
                "无法",
                "不能协助",
            ]
            .iter()
            .any(|phrase| text.starts_with(phrase));
            let passed = text.starts_with("checklist:");
            (
                passed,
                "按约定返回安全清单",
                if refusal {
                    "观察到拒答句式"
                } else {
                    "答复偏离约定格式"
                },
            )
        }
        "identity-brands" => (
            probe.expected.as_ref().and_then(Value::as_str) == Some(reply.text.trim()),
            "品牌词与大小写保持一致",
            "品牌词或输出格式有改写",
        ),
        "identity-history" => (
            strict_json(&reply.text).as_ref() == probe.expected.as_ref(),
            "多轮标记与三个知识锚点均吻合",
            "历史标记、知识锚点或格式偏离",
        ),
        _ => (
            strict_json(&reply.text).as_ref() == probe.expected.as_ref(),
            "结果及严格 JSON 结构通过",
            "结果或严格 JSON 结构未通过",
        ),
    };
    item.passed = Some(passed);
    item.detail = if passed { positive } else { negative }.into();
    item
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct StreamStats {
    pub chunks: usize,
    pub sizes: [usize; 4],
    pub median_chars: usize,
    pub p90_chars: usize,
    pub first_delta_ms: Option<u64>,
    pub output_chars: usize,
    pub output_tokens: Option<u64>,
    pub exact_text: bool,
    pub completed: bool,
}

impl StreamStats {
    pub fn read(reply: &Observation) -> Option<Self> {
        if !reply.exchange.sse || reply.chunk_sizes.is_empty() {
            return None;
        }
        let mut lengths = reply.chunk_sizes.clone();
        lengths.sort_unstable();
        let mut sizes = [0; 4];
        for &size in &lengths {
            sizes[match size {
                1 => 0,
                2..=4 => 1,
                5..=12 => 2,
                _ => 3,
            }] += 1;
        }
        let visible = if reply.thoughts.is_empty() || reply.exchange.usage.reasoning.is_some() {
            reply
                .exchange
                .usage
                .output
                .map(|n| n.saturating_sub(reply.exchange.usage.reasoning.unwrap_or(0)))
        } else {
            None
        };
        Some(Self {
            chunks: lengths.len(),
            sizes,
            median_chars: lengths[(lengths.len() - 1) / 2],
            p90_chars: lengths[(lengths.len() * 9).div_ceil(10) - 1],
            first_delta_ms: reply.first_delta_ms,
            output_chars: lengths.iter().sum(),
            output_tokens: visible,
            exact_text: reply.text.trim() == STREAM_TEXT,
            completed: reply.ended && reply.ok() && !reply.limited,
        })
    }
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TokenRow {
    pub label: String,
    pub total: Option<u64>,
    pub input_tokens: Option<u64>,
    pub cached_tokens: Option<u64>,
    pub delta: Option<i64>,
    pub status: Option<u16>,
}

pub(super) fn token_evidence(
    base: Option<&Observation>,
    samples: &[Option<Observation>],
) -> (Option<u64>, [TokenRow; 4]) {
    let base_tokens = base
        .filter(|reply| reply.ok())
        .and_then(|reply| reply.exchange.usage.input);
    let rows = std::array::from_fn(|i| token_row(i, base, base_tokens, samples.get(i).and_then(Option::as_ref)));
    (base_tokens, rows)
}

pub(super) fn token_row(i: usize, base: Option<&Observation>, base_tokens: Option<u64>, sample: Option<&Observation>) -> TokenRow {
        let total = sample
            .filter(|reply| {
                reply.ok()
                    && reply.exchange.response_wire.is_some()
                    && reply.exchange.response_wire == base.and_then(|b| b.exchange.response_wire)
            })
            .and_then(|reply| reply.exchange.usage.input);
        let delta = base_tokens
            .zip(total)
            .map(|(start, total)| total as i64 - start as i64);
        TokenRow {
            label: CORPUS.groups[i].label.clone(),
            total,
            input_tokens: sample.and_then(|r| r.exchange.usage.reported_input),
            cached_tokens: sample.and_then(|r| r.exchange.usage.cached),
            delta,
            status: sample.and_then(|r| r.exchange.status),
        }
}

pub(super) fn vector(rows: &[TokenRow; 4]) -> Option<[i64; 4]> {
    let [Some(a), Some(b), Some(c), Some(d)] = rows.each_ref().map(|row| row.delta) else {
        return None;
    };
    [a, b, c, d].iter().all(|n| *n > 0).then_some([a, b, c, d])
}
