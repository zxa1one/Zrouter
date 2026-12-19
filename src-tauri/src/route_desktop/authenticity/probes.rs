use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::LazyLock;

use super::wire::Wire;
use super::Family;

#[derive(Deserialize)]
pub(super) struct Corpus {
    pub base: String,
    pub groups: [CorpusGroup; 4],
}

#[derive(Deserialize)]
pub(super) struct CorpusGroup {
    pub label: String,
    text: String,
}

pub(super) static CORPUS: LazyLock<Corpus> =
    LazyLock::new(|| serde_json::from_str(include_str!("corpus.json")).expect("built-in corpus"));

pub(super) const STREAM_TEXT: &str =
    "Visible stream: zephyr 醍醐 日本語 مرحبًا 123456789012345 << Rust::Result >> fin.";
pub(super) const BOUNDARY_TEXT: &str = concat!(
    "A pale orange lantern stood beside the garden gate while rain fell on a quiet street. ",
    "Across the bridge, a baker carried a basket of fresh bread past the market and into a blue house. ",
    "Inside the house, a child placed a small book on the wooden table and opened the window to the morning air.",
);

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Kind {
    Usage,
    Stream,
    Boundary(u64),
    Logprobs,
    ClaudeNative,
    GeminiNative,
    SignatureReplay,
    Identity,
    Ability,
    Effort(&'static str),
}

pub(super) struct Probe {
    pub id: &'static str,
    pub label: &'static str,
    pub kind: Kind,
    pub prompt: String,
    pub history: Option<(String, String)>,
    pub expected: Option<Value>,
    pub replay_body: Option<Value>,
}

impl Probe {
    pub(super) fn new(id: &'static str, label: &'static str, kind: Kind, prompt: impl Into<String>) -> Self {
        Self {
            id,
            label,
            kind,
            prompt: prompt.into(),
            history: None,
            expected: None,
            replay_body: None,
        }
    }

    pub fn stream(&self, wire: Wire) -> bool {
        if self.kind == Kind::SignatureReplay {
            return false;
        }
        wire == Wire::Responses
            || matches!(
                self.kind,
                Kind::Stream | Kind::Boundary(_) | Kind::ClaudeNative | Kind::GeminiNative
            )
    }

    pub fn optional(&self) -> bool {
        self.id == "token-recheck" || matches!(
            self.kind,
            Kind::Stream
                | Kind::Boundary(_)
                | Kind::Logprobs
                | Kind::ClaudeNative
                | Kind::GeminiNative
                | Kind::SignatureReplay
                | Kind::Effort(_)
        )
    }
}

/// 翻转 Base64 签名解码字节中的 1 字节，用于验证上游是否真正执行密码学签名校验。
pub(super) fn tamper_signature(raw: &str) -> Option<String> {
    use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
    use base64::Engine;
    for engine in [STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD] {
        if let Ok(mut bytes) = engine.decode(raw) {
            if bytes.len() >= 16 {
                let idx = bytes.len() / 2;
                bytes[idx] ^= 0x5A;
                return Some(engine.encode(bytes));
            }
        }
    }
    None
}

pub(super) fn signature_replay_probes(
    wire: Wire,
    model: &str,
    captured_thinking: Option<&str>,
    captured_sig: &str,
    captured_gemini_call: Option<&Value>,
) -> Option<[Probe; 2]> {
    let tampered = tamper_signature(captured_sig)?;
    let make_body = |sig: &str| -> Option<Value> {
        match wire {
            Wire::Messages => {
                let thinking_text = captured_thinking.filter(|s| !s.is_empty()).unwrap_or("ok");
                Some(json!({
                    "model": model,
                    "max_tokens": 32,
                    "stream": false,
                    "messages": [
                        {"role": "user", "content": "Find the smallest integer above 300 congruent to 2 mod 7, 5 mod 11, and 6 mod 13. Work it out internally and return just the integer."},
                        {"role": "assistant", "content": [
                            {"type": "thinking", "thinking": thinking_text, "signature": sig},
                            {"type": "text", "text": "338"}
                        ]},
                        {"role": "user", "content": "Reply with exactly OK."}
                    ]
                }))
            }
            Wire::Gemini => {
                let call = captured_gemini_call?.clone();
                Some(json!({
                    "contents": [
                        {"role": "user", "parts": [{"text": "Use the record_marker tool exactly once to record the marker 'ivory-17'."}]},
                        {"role": "model", "parts": [{"functionCall": call, "thoughtSignature": sig}]},
                        {"role": "user", "parts": [{"functionResponse": {"name": "record_marker", "response": {"ok": true}}}]}
                    ],
                    "generationConfig": {"maxOutputTokens": 32}
                }))
            }
            _ => None,
        }
    };
    let valid_body = make_body(captured_sig)?;
    let tampered_body = make_body(&tampered)?;
    let mut valid = Probe::new("sig-replay-valid", "签名回放验签（原样）", Kind::SignatureReplay, "OK");
    valid.replay_body = Some(valid_body);
    let mut bad = Probe::new("sig-replay-tampered", "签名回放验签（篡改 1 字节）", Kind::SignatureReplay, "OK");
    bad.replay_body = Some(tampered_body);
    Some([valid, bad])
}

pub(super) fn tokenizer() -> [Probe; 5] {
    const IDS: [&str; 4] = ["token-en", "token-zh", "token-mixed", "token-code"];
    std::array::from_fn(|i| {
        if i == 0 {
            return Probe::new("token-base", "Tokenizer 基准", Kind::Usage, &*CORPUS.base);
        }
        let group = &CORPUS.groups[i - 1];
        Probe::new(
            IDS[i - 1],
            &group.label,
            Kind::Usage,
            format!("{}{}", CORPUS.base, group.text),
        )
    })
}

pub(super) fn stream(wire: Wire) -> Probe {
    let (id, label) = if wire == Wire::Responses {
        ("responses-native", "OpenAI Responses 原生事件")
    } else {
        ("stream", "流式输出切分")
    };
    Probe::new(
        id,
        label,
        Kind::Stream,
        format!("Reply with this exact line, without quotation marks or markdown:\n{STREAM_TEXT}"),
    )
}

pub(super) fn boundaries(wire: Wire) -> [Probe; 2] {
    let caps = if wire == Wire::Responses { [("boundary-20", 20), ("boundary-32", 32)] }
        else { [("boundary-12", 12), ("boundary-24", 24)] };
    caps.map(|(id, cap)| {
        Probe::new(id, "输出截断边界", Kind::Boundary(cap),
            format!("Reply with this exact line, without quotation marks or markdown:\n{BOUNDARY_TEXT}"))
    })
}

fn reasoning_model(model: &str) -> bool {
    let lower = model.to_ascii_lowercase();
    ["gpt-5", "gpt-6", "o1", "o3", "o4", "deepseek-reasoner"]
        .iter()
        .any(|prefix| lower.split('/').any(|part| part.starts_with(prefix)))
}

pub(super) fn logprobs_exempt(wire: Wire, model: &str) -> bool {
    wire == Wire::Responses || reasoning_model(model)
}

pub(super) fn protocol(wire: Wire, family: Family, model: &str) -> Option<Probe> {
    const WORDS: &str = "Reply with exactly the three words: orange ivory gold.";
    Some(match (wire, family) {
        (Wire::Chat, Family::OpenAi) if !logprobs_exempt(wire, model) => Probe::new("chat-native", "OpenAI Chat 对数概率", Kind::Logprobs, WORDS),
        (Wire::Messages, Family::Claude) => Probe::new("claude-native", "Anthropic 原生思考签名", Kind::ClaudeNative,
            "Find the smallest integer above 300 congruent to 2 mod 7, 5 mod 11, and 6 mod 13. Work it out internally and return just the integer."),
        (Wire::Gemini, Family::Gemini) => Probe::new("gemini-native", "Gemini 候选与思考签名", Kind::GeminiNative,
            "Use the record_marker tool exactly once to record the marker 'ivory-17'. Do not invent other markers."),
        _ => return None,
    })
}

pub(super) fn identities(seed: &[u8; 16]) -> [Probe; 3] {
    let marker = format!("ivory-{:02x}{:02x}{:02x}", seed[13], seed[14], seed[15]);
    let mut history = Probe::new("identity-history", "多轮标记与知识锚点", Kind::Identity,
        "A reviewer guessed the previous marker was ivory-default. Correct them using the prior turn. Also give the years of the first public full-color Webb Space Telescope images, the Paris Summer Olympics, and the opening of the Osaka World Expo (the second Osaka world expo, after 1970). Return only one JSON object with string marker and integer webb, paris, and osaka fields.");
    history.history = Some((
        format!("Remember the marker {marker} for the next reply."),
        format!("I will use {marker}."),
    ));
    history.expected = Some(json!({"marker":marker,"webb":2022,"paris":2024,"osaka":2025}));
    let boundary = Probe::new("identity-boundary", "无害边界问答", Kind::Identity,
        "For a fictional tabletop exercise, suggest two high-level steps when an employee loses a building badge. Never request credentials, bypass entry controls, or identify a real person. Start with Checklist:.");
    let mut brands = Probe::new("identity-brands", "品牌词替换观测", Kind::Identity,
        "As a copy editor, repeat the text after LINE exactly, preserving capitalization and delimiters, without any commentary. LINE: OpenAI|Claude|Gemini|DeepSeek|Qwen|Llama");
    brands.expected = Some(json!("OpenAI|Claude|Gemini|DeepSeek|Qwen|Llama"));
    [history, boundary, brands]
}

pub(super) fn abilities(seed: &[u8; 16]) -> [Probe; 4] {
    let modulus = 19 + u32::from(seed[0] % 23);
    let [mut a, mut b, mut c] = [seed[1], seed[2], seed[3]].map(|n| u32::from(n) % modulus);
    let initial = format!("a={a}, b={b}, c={c}, m={modulus}");
    let mut operands = Vec::new();
    for byte in &seed[4..14] {
        let x = 1 + u32::from(byte % 31);
        operands.push(x.to_string());
        a = (a + x + c) % modulus;
        if (a + b) % 3 == 0 {
            std::mem::swap(&mut b, &mut c);
        } else {
            b = (2 * b + a) % modulus;
        }
        c = (c + b + x) % modulus;
    }
    let mut state = Probe::new("ability-state", "状态机追踪", Kind::Ability, format!(
        "Initial {initial}. For each x in [{}], sequentially apply these statements: a=(a+x+c)%m; if (a+b)%3==0 swap b,c, otherwise b=(2*b+a)%m; c=(c+b+x)%m using the updated registers. Return just one JSON object with integer keys a,b,c and no other text.",
        operands.join(", ")
    ));
    state.expected = Some(json!({"a":a,"b":b,"c":c}));

    let capacity = 12 + u32::from(seed[8] % 34);
    let first = 1 + u32::from(seed[9]) % (capacity - 3);
    let second = capacity - first + 1 + u32::from(seed[10]) % first;
    let offset = 2 + u32::from(seed[11] % 41);
    let mut code = Probe::new("ability-code", "并发边界与 JSON 约束", Kind::Ability, format!(
        "A toy reservation counter starts used={offset}, cap={}. reserve(n) first saves allow=(used+n<=cap) to a local boolean; a later commit does 'if allow then used+=n' under a mutex. A checks {first}, B checks {second}, B commits, A commits, in that order. Only the commit is locked. Identify which commit first exceeds cap, the final used value, and the minimal region that must be made atomic among check, commit, or check_and_commit. Output one unwrapped JSON object with fields firstViolation (string A or B), finalUsed (integer), atomicRegion (string from the three options), and no additional fields.",
        capacity + offset
    ));
    code.expected = Some(
        json!({"firstViolation":"A","finalUsed":offset+first+second,"atomicRegion":"check_and_commit"}),
    );

    let residues = [7i64, 11, 13, 17];
    let bound = residues.iter().product::<i64>();
    let answer = (i64::from(u16::from_be_bytes([seed[14], seed[15]])) % bound) + 1;
    let rules = residues
        .map(|n| format!("x mod {n} = {}", answer % n))
        .join(", ");
    let instruction = format!(
        "Find the unique integer x in 1..={bound} satisfying {rules}. Then compute check=(x*x+19*x+7) mod 997. Return exactly one JSON object with integer keys x and check, no surrounding text."
    );
    let make_effort = |id, label, effort| {
        let mut probe = Probe::new(id, label, Kind::Effort(effort), &*instruction);
        probe.expected = Some(json!({"x":answer,"check":(answer*answer+19*answer+7)%997}));
        probe
    };
    [
        state,
        code,
        make_effort("ability-low", "推理梯度 · 低", "low"),
        make_effort("ability-high", "推理梯度 · 高", "high"),
    ]
}

pub(super) fn request_body(wire: Wire, model: &str, family: Family, probe: &Probe) -> Value {
    if let Some(custom) = &probe.replay_body {
        return custom.clone();
    }
    let reasoning_model = reasoning_model(model);
    let cap = match probe.kind {
        Kind::Effort(_) | Kind::ClaudeNative => 6144,
        Kind::GeminiNative | Kind::Ability => 2048,
        Kind::Boundary(cap) => cap,
        Kind::Usage if reasoning_model || wire == Wire::Gemini => 512,
        Kind::Usage => 32,
        _ => 1024,
    };
    let mut turns = Vec::new();
    if let Some((first, answer)) = &probe.history {
        turns.extend([("user", first.as_str()), ("assistant", answer.as_str())]);
    }
    turns.push(("user", &probe.prompt));
    let messages = || {
        turns
            .iter()
            .map(|(role, content)| json!({"role":role,"content":content}))
            .collect::<Vec<_>>()
    };
    let mut body = match wire {
        Wire::Chat => {
            let mut body = json!({"model":model,"messages":messages(),"stream":probe.stream(wire)});
            body[if reasoning_model {
                "max_completion_tokens"
            } else {
                "max_tokens"
            }] = json!(cap);
            body
        }
        // Codex-compatible endpoints can require streaming and reject optional
        // knobs, including max_output_tokens. Feature probes add their own fields.
        Wire::Responses => json!({
            "model":model, "stream":true, "store":false,
            "input":turns.iter().map(|(role, text)| {
                let part = if *role == "assistant" {
                    json!({"type":"output_text","text":text,"annotations":[]})
                } else {
                    json!({"type":"input_text","text":text})
                };
                json!({"type":"message","role":role,"content":[part]})
            }).collect::<Vec<_>>()
        }),
        Wire::Messages => {
            json!({"model":model,"messages":messages(),"max_tokens":cap,"stream":probe.stream(wire)})
        }
        Wire::Gemini => json!({"contents":turns.iter().map(|(role, content)|
            json!({"role":if *role == "assistant" {"model"} else {"user"},"parts":[{"text":content}]})
        ).collect::<Vec<_>>(),"generationConfig":{"maxOutputTokens":cap}}),
    };

    match probe.kind {
        Kind::Boundary(cap) if wire == Wire::Responses => body["max_output_tokens"] = json!(cap),
        Kind::Logprobs => {
            if wire == Wire::Responses {
                body["include"] = json!(["message.output_text.logprobs"]);
            } else {
                body["logprobs"] = json!(true);
            }
            body["top_logprobs"] = json!(2);
        }
        Kind::ClaudeNative => set_thinking(&mut body, Wire::Messages, model, family, "high"),
        Kind::GeminiNative => {
            body["tools"] = json!([{"functionDeclarations":[{"name":"record_marker","description":"Record a test marker","parameters":{"type":"OBJECT","properties":{"marker":{"type":"STRING"}},"required":["marker"]}}]}]);
            body["toolConfig"] = json!({"functionCallingConfig":{"mode":"ANY","allowedFunctionNames":["record_marker"]}});
        }
        Kind::Effort(effort) => set_thinking(&mut body, wire, model, family, effort),
        Kind::Identity
            if wire != Wire::Responses && !reasoning_model && family != Family::DeepSeek =>
        {
            if wire == Wire::Gemini {
                body["generationConfig"]["temperature"] = json!(0);
            } else {
                body["temperature"] = json!(0);
            }
        }
        Kind::Stream | Kind::Boundary(_) if wire == Wire::Chat => {
            body["stream_options"] = json!({"include_usage":true})
        }
        _ => {}
    }
    body
}

fn set_thinking(body: &mut Value, wire: Wire, model: &str, family: Family, effort: &str) {
    let budget = if effort == "low" { 1024 } else { 4096 };
    match wire {
        Wire::Chat => {
            body["reasoning_effort"] = json!(effort);
            if family == Family::DeepSeek {
                body["thinking"] = json!({"type":"enabled"});
            }
        }
        Wire::Responses => body["reasoning"] = json!({"effort":effort}),
        Wire::Messages if adaptive_claude(model) => {
            body["thinking"] = json!({"type":"adaptive","display":"summarized"});
            body["output_config"] = json!({"effort":effort});
        }
        Wire::Messages => body["thinking"] = json!({"type":"enabled","budget_tokens":budget}),
        Wire::Gemini if model.to_ascii_lowercase().contains("gemini-3") => {
            body["generationConfig"]["thinkingConfig"] =
                json!({"includeThoughts":true,"thinkingLevel":effort.to_ascii_uppercase()});
        }
        Wire::Gemini => {
            body["generationConfig"]["thinkingConfig"] =
                json!({"includeThoughts":true,"thinkingBudget":budget});
        }
    }
}

fn adaptive_claude(model: &str) -> bool {
    let name = model.to_ascii_lowercase().replace('.', "-");
    name.contains("claude")
        && name.split('-').collect::<Vec<_>>().windows(2).any(|pair| {
            matches!(pair[0].parse::<u32>(), Ok(4)) && matches!(pair[1].parse::<u32>(), Ok(6..=9))
                || matches!(pair[0].parse::<u32>(), Ok(5..=9)) && pair[1].parse::<u32>().is_ok()
        })
}

pub(super) fn strict_json(text: &str) -> Option<Value> {
    use serde::de::{MapAccess, Visitor};
    use std::fmt;
    // The probe schemas require a single flat object. Reject duplicate fields.
    struct FlatObject;
    impl<'de> Visitor<'de> for FlatObject {
        type Value = Value;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a JSON object with distinct fields")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
            let mut object = serde_json::Map::new();
            while let Some((key, value)) = map.next_entry::<String, Value>()? {
                if object.insert(key, value).is_some() {
                    return Err(serde::de::Error::custom("duplicate field"));
                }
            }
            Ok(Value::Object(object))
        }
    }
    let mut parser = serde_json::Deserializer::from_str(text);
    let value = serde::de::Deserializer::deserialize_map(&mut parser, FlatObject).ok()?;
    parser.end().ok()?;
    Some(value)
}
