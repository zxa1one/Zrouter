use super::{
    evidence::{Feature, Mark, Protocol, ResultItem, StreamStats, TokenRow},
    wire::Wire,
    Family, PROFILE_VERSION,
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::LazyLock};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Reference {
    pub family: Family,
    pub name: String,
    pub vector: [i64; 4],
    pub source: String,
    pub scope: String,
    pub legacy: bool,
    pub sha256: Option<String>,
    pub stream_tokens: Option<u64>,
}

pub(super) static REFERENCES: LazyLock<Vec<Reference>> = LazyLock::new(|| {
    serde_json::from_str(include_str!("tokenizers.json"))
        .expect("built-in tokenizer reference data")
});

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Distribution {
    pub samples: usize,
    pub min: Option<f64>,
    pub p50: Option<f64>,
    pub max: Option<f64>,
}

impl Distribution {
    pub fn measure(mut samples: Vec<f64>) -> Self {
        samples.sort_unstable_by(f64::total_cmp);
        Self {
            samples: samples.len(),
            min: samples.first().copied(),
            p50: samples.get(samples.len() / 2).copied(),
            max: samples.last().copied(),
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Effort {
    pub passed: Option<bool>,
    pub tokens: Option<u64>,
    pub thought_chars: Option<usize>,
    pub latency_ms: Option<u64>,
}

impl From<&ResultItem> for Effort {
    fn from(item: &ResultItem) -> Self {
        Self {
            passed: item.passed,
            tokens: item.reasoning_tokens,
            thought_chars: item.thought_chars,
            latency_ms: item.latency_ms,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Metrics {
    pub vector: Option<[i64; 4]>,
    pub protocol: BTreeMap<String, Mark>,
    pub ability: BTreeMap<String, Option<bool>>,
    pub identity: BTreeMap<String, Option<bool>>,
    pub effort: [Effort; 2],
    pub stream: Option<StreamStats>,
    pub rate: Distribution,
    pub latency: Distribution,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Fingerprint {
    pub id: String,
    pub version: u32,
    pub name: String,
    pub declared_model: String,
    pub request_model: String,
    pub family: Family,
    pub recorded_at: String,
    pub wire: Wire,
    pub metrics: Metrics,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TokenEvidence {
    pub base: Option<u64>,
    pub base_cached: Option<u64>,
    pub hidden_prefix: bool,
    pub groups: [TokenRow; 4],
    pub measured: Option<[i64; 4]>,
    pub reference: Option<Reference>,
    pub deviation_percent: Option<f64>,
    pub recheck: Option<TokenRecheck>,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum RecheckOutcome {
    Recovered,
    Repeated,
    Unresolved,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TokenRecheck {
    pub first: TokenRow,
    pub repeat: TokenRow,
    pub outcome: RecheckOutcome,
}

pub(super) fn near_token_count(value: i64, reference: i64) -> bool {
    value.abs_diff(reference) <= 2_u64.max(reference.unsigned_abs() / 20)
}

fn large_token_surplus(value: i64, reference: i64) -> bool {
    let excess = value - reference;
    excess > 1000 || excess > reference * 5
}

pub(super) fn single_outlier(measured: [i64; 4], reference: [i64; 4]) -> Option<usize> {
    (0..4).find(|&i| {
        large_token_surplus(measured[i], reference[i])
            && (0..4).filter(|&j| j != i).all(|j| near_token_count(measured[j], reference[j]))
    })
}

pub(super) fn recheck_outcome(first: i64, repeat: Option<i64>, reference: i64) -> RecheckOutcome {
    match repeat {
        Some(value) if near_token_count(value, reference) => RecheckOutcome::Recovered,
        Some(value) if large_token_surplus(value, reference) && value.abs_diff(first) <= 16_u64.max(first.unsigned_abs() / 20) => RecheckOutcome::Repeated,
        _ => RecheckOutcome::Unresolved,
    }
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Candidate {
    pub family: Family,
    pub label: &'static str,
    pub share: u16,
    pub tokenizer: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Verdict {
    Aligned,
    Gateway,
    Downgrade,
    CrossVendor,
    Inconclusive,
    Cancelled,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Conclusion {
    pub verdict: Verdict,
    pub title: &'static str,
    pub reason: String,
    pub inferred_family: Option<Family>,
    pub inferred_label: Option<&'static str>,
    pub tier: &'static str,
    pub candidates: Vec<Candidate>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Difference<T> {
    current: T,
    baseline: T,
}

impl<T> Difference<T> {
    fn new(current: T, baseline: T) -> Self {
        Self { current, baseline }
    }
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct BaselineDiff {
    pub id: String,
    pub name: String,
    pub model: String,
    pub model_matches: bool,
    pub same_wire: bool,
    pub token_deltas: [Option<i64>; 4],
    pub similarity_percent: Option<f64>,
    pub protocol_diffs: BTreeMap<String, Difference<Option<Mark>>>,
    pub ability_diffs: BTreeMap<String, Difference<Option<bool>>>,
    pub identity_diffs: BTreeMap<String, Difference<Option<bool>>>,
    pub reasoning: Difference<[Effort; 2]>,
    pub output_rate: Difference<Distribution>,
    pub latency: Difference<Distribution>,
    pub stream: Difference<Option<StreamStats>>,
}

pub(super) fn reference(
    family: Family,
    model: &str,
    measured: Option<[i64; 4]>,
    baseline: Option<&Fingerprint>,
) -> Option<Reference> {
    if let Some(profile) = baseline {
        if let Some(vector) = profile.metrics.vector {
            return Some(Reference {
                family: profile.family,
                name: profile.name.clone(),
                vector,
                source: "用户录制的直连基准".into(),
                scope: profile.declared_model.clone(),
                legacy: false,
                sha256: None,
                stream_tokens: profile
                    .metrics
                    .stream
                    .as_ref()
                    .filter(|s| s.exact_text && s.completed)
                    .and_then(|s| s.output_tokens),
            });
        }
    }
    let name = model.to_ascii_lowercase();
    let preferred = match family {
        Family::OpenAi
            if name.starts_with("gpt-3.5")
                || (name.starts_with("gpt-4")
                    && !name.starts_with("gpt-4o")
                    && !name.starts_with("gpt-4.1")) =>
        {
            Some("cl100k_base")
        }
        Family::OpenAi if name.starts_with("gpt-") || name.starts_with("o") => Some("o200k_base"),
        Family::DeepSeek if name.contains("v4") => Some("DeepSeek V4"),
        Family::Gemini if name.contains("3.1") || name.contains("3.5") => {
            Some("Google SDK · Gemma 4")
        }
        _ => None,
    };
    let rows = REFERENCES.iter().filter(|r| r.family == family);
    if let Some(preferred) = preferred {
        if let Some(row) = rows.clone().find(|r| r.name == preferred) {
            return Some(row.clone());
        }
    }
    match measured {
        Some(vector) => rows
            .min_by(|a, b| distance(&vector, &a.vector).total_cmp(&distance(&vector, &b.vector)))
            .cloned(),
        None => rows.into_iter().next().cloned(),
    }
}

pub(super) fn distance(observed: &[i64; 4], expected: &[i64; 4]) -> f64 {
    observed
        .iter()
        .zip(expected)
        .map(|(a, b)| (a - b).unsigned_abs() as f64 / b.unsigned_abs().max(1) as f64)
        .sum::<f64>()
        / 4.0
}

pub(super) fn percent(value: f64) -> f64 {
    (1000.0 * value).round() / 10.0
}

fn same_model(left: &str, right: &str) -> bool {
    left.trim_start_matches("models/")
        .eq_ignore_ascii_case(right.trim_start_matches("models/"))
}

pub(super) fn comparison(
    declared: &str,
    wire: Wire,
    current: &Metrics,
    base: &Fingerprint,
) -> BaselineDiff {
    let baseline = &base.metrics;
    let vectors = current.vector.zip(baseline.vector);
    let model_matches = same_model(declared, &base.declared_model);
    let same_wire = wire == base.wire;
    let mut checks = vec![];
    if let Some((measured, standard)) = vectors {
        checks.push((0.60, 1.0 - distance(&measured, &standard).min(1.0)));
    }
    if same_wire {
        let protocol = paired_ratio(&current.protocol, &baseline.protocol, |value| {
            value != &Mark::Unknown
        });
        if let Some(rate) = protocol {
            checks.push((0.25, rate));
        }
    }
    if let Some(rate) = paired_ratio(&current.ability, &baseline.ability, Option::is_some) {
        checks.push((0.15, rate));
    }
    let similarity_percent = (!checks.is_empty()).then(|| {
        percent(
            checks.iter().map(|(w, score)| w * score).sum::<f64>()
                / checks.iter().map(|(w, _)| w).sum::<f64>(),
        )
    });
    BaselineDiff {
        id: base.id.clone(),
        name: base.name.clone(),
        model: base.declared_model.clone(),
        model_matches,
        same_wire,
        token_deltas: std::array::from_fn(|i| {
            vectors.map(|(measured, standard)| measured[i] - standard[i])
        }),
        similarity_percent,
        protocol_diffs: difference_map(&current.protocol, &baseline.protocol, |value| {
            value.cloned()
        }),
        ability_diffs: difference_map(&current.ability, &baseline.ability, |value| {
            value.copied().flatten()
        }),
        identity_diffs: difference_map(&current.identity, &baseline.identity, |value| {
            value.copied().flatten()
        }),
        reasoning: Difference::new(current.effort.clone(), baseline.effort.clone()),
        output_rate: Difference::new(current.rate.clone(), baseline.rate.clone()),
        latency: Difference::new(current.latency.clone(), baseline.latency.clone()),
        stream: Difference::new(current.stream.clone(), baseline.stream.clone()),
    }
}

fn difference_map<A, B: PartialEq>(
    current: &BTreeMap<String, A>,
    standard: &BTreeMap<String, A>,
    convert: impl Fn(Option<&A>) -> Option<B>,
) -> BTreeMap<String, Difference<Option<B>>> {
    current
        .keys()
        .chain(standard.keys())
        .filter_map(|id| {
            let current = convert(current.get(id));
            let baseline = convert(standard.get(id));
            (current != baseline).then(|| (id.clone(), Difference::new(current, baseline)))
        })
        .collect()
}

fn paired_ratio<T: PartialEq>(
    current: &BTreeMap<String, T>,
    standard: &BTreeMap<String, T>,
    known: impl Fn(&T) -> bool,
) -> Option<f64> {
    let (same, total) = current
        .iter()
        .filter_map(|(id, value)| {
            standard
                .get(id)
                .filter(|other| known(other) && known(value))
                .map(|other| value == other)
        })
        .fold((0, 0), |(same, total), equal| {
            (same + u32::from(equal), total + 1)
        });
    (total > 0).then(|| f64::from(same) / f64::from(total))
}

struct Ranked {
    family: Family,
    distance: f64,
    reference: String,
}

fn rank(vector: Option<[i64; 4]>, baseline: Option<&Fingerprint>) -> Vec<Ranked> {
    let Some(vector) = vector else {
        return Vec::new();
    };
    let mut ranked: BTreeMap<Family, Ranked> = BTreeMap::new();
    for (family, standard, name) in REFERENCES
        .iter()
        .filter(|r| !r.legacy)
        .map(|r| (r.family, r.vector, r.name.as_str()))
        .chain(
            baseline
                .filter(|r| r.version == PROFILE_VERSION && r.family != Family::Unknown)
                .and_then(|r| r.metrics.vector.map(|vec| (r.family, vec, r.name.as_str()))),
        )
    {
        let distance = distance(&vector, &standard);
        if ranked
            .get(&family)
            .is_none_or(|old| distance < old.distance)
        {
            ranked.insert(
                family,
                Ranked {
                    family,
                    distance,
                    reference: name.to_owned(),
                },
            );
        }
    }
    let mut ranked = ranked.into_values().collect::<Vec<_>>();
    ranked.sort_by(|a, b| a.distance.total_cmp(&b.distance));
    ranked
}

fn candidate_shares(ranked: &[Ranked], protocol_family: Option<Family>) -> Vec<Candidate> {
    let mut weights: Vec<_> = ranked
        .iter()
        .filter(|r| r.distance <= 0.32)
        .map(|r| {
            let exact = if r.distance == 0.0 { 3.0 } else { 1.0 };
            let signal = exact * (-57.0 * r.distance).exp();
            (
                r.family,
                signal
                    * if protocol_family == Some(r.family) {
                        3.5
                    } else {
                        1.0
                    },
                Some(r.reference.clone()),
            )
        })
        .collect();
    if let Some(family) =
        protocol_family.filter(|f| !weights.iter().any(|(family, _, _)| f == family))
    {
        weights.push((family, if ranked.is_empty() { 1.0 } else { 0.006 }, None));
    }
    weights.sort_by(|a, b| b.1.total_cmp(&a.1));
    weights.truncate(3);
    let total: f64 = weights.iter().map(|(_, weight, _)| weight).sum();
    let mut candidates: Vec<_> = weights
        .into_iter()
        .map(|(family, weight, tokenizer)| Candidate {
            family,
            label: family.label(),
            share: (100.0 * weight / total).round() as u16,
            tokenizer,
        })
        .collect();
    let round_sum: u16 = candidates.iter().map(|row| row.share).sum();
    if let Some(first) = candidates.first_mut() {
        first.share = first.share + 100 - round_sum;
    }
    candidates
}

pub(super) fn gradient(effort: &[Effort; 2]) -> Option<bool> {
    let [low, high] = effort;
    let separated = |lo: u64, hi: u64| hi >= lo.saturating_add(16) && hi as f64 >= lo as f64 * 1.35;
    if let Some((lo, hi)) = low.tokens.zip(high.tokens) {
        return Some(separated(lo, hi));
    }
    low.thought_chars
        .zip(high.thought_chars)
        .map(|(lo, hi)| separated(lo as u64, hi as u64))
}

fn claimed_upper_tier(model: &str) -> bool {
    let name = model.to_ascii_lowercase();
    let lightweight = ["haiku", "mini", "nano", "flash", "lite", "small"]
        .iter()
        .any(|part| name.contains(part));
    !lightweight
        && [
            "opus", "gpt-5", "gpt-6", "gpt-4", "o1", "o3", "pro", "reasoner", "ultra", "flagship",
        ]
        .iter()
        .any(|part| name.contains(part))
}

pub(super) struct RunEvidence<'a> {
    pub blocked: Option<&'a str>,
    pub cancelled: bool,
    pub stream_anomaly: bool,
    pub boundary_verified: bool,
    pub suspect_gateway: bool,
}

pub(super) fn close_candidates(
    vector: Option<[i64; 4]>,
    baseline: Option<&Fingerprint>,
) -> bool {
    let ranked = rank(vector, baseline);
    matches!(ranked.as_slice(), [first, second, ..] if first.distance <= 0.08 && second.distance - first.distance < 0.06)
}

pub(super) fn conclude(
    declared: &str,
    protocol: &Protocol,
    metrics: &Metrics,
    baseline: Option<&Fingerprint>,
    run: RunEvidence<'_>,
) -> Conclusion {
    use Verdict::*;
    let RunEvidence { blocked, cancelled, stream_anomaly, boundary_verified, suspect_gateway } = run;
    let family = Family::from_model(declared);
    let ranked = rank(
        metrics.vector,
        baseline.filter(|b| b.family == family || family == Family::Unknown),
    );
    let strongest = ranked.first().filter(|first| {
        first.distance <= 0.065
            && ranked
                .get(1)
                .is_none_or(|second| second.distance - first.distance >= 0.033)
    });
    let known_protocol = protocol.native.then_some(family);
    let candidates = candidate_shares(&ranked, known_protocol);
    let prediction = strongest.map(|r| r.family).or(known_protocol);
    let fits_family = ranked.iter().find(|r| r.family == family).is_some_and(|r| {
        r.distance <= 0.075 && strongest.is_none_or(|first| first.family == family)
    });
    let strong_cross_family =
        family != Family::Unknown && strongest.is_some_and(|r| r.family != family);
    let [state, code, high] = ["ability-state", "ability-code", "ability-high"]
        .map(|id| metrics.ability.get(id).copied().flatten());
    let matched_baseline =
        baseline.filter(|b| same_model(declared, &b.declared_model) && b.family == family);
    let agreement_with_baseline = matched_baseline.is_some_and(|base| {
        state == Some(true)
            && code == Some(true)
            && high.is_none()
            && base
                .metrics
                .ability
                .get("ability-high")
                .copied()
                .flatten()
                .is_none()
    });
    let grade_passed = state == Some(true)
        && code == Some(true)
        && (high == Some(true) || agreement_with_baseline);
    let base_gap = matched_baseline.is_some_and(|b| {
        b.metrics.effort[1]
            .tokens
            .zip(metrics.effort[1].tokens)
            .is_some_and(|(reference, actual)| reference >= 32 && actual < reference / 2)
            || b.metrics.effort[1]
                .thought_chars
                .zip(metrics.effort[1].thought_chars)
                .is_some_and(|(reference, actual)| reference >= 64 && actual < reference / 2)
    });
    let weak_high = high == Some(false) && (gradient(&metrics.effort) == Some(false) || base_gap);
    let native_expectation = matches!(family, Family::Claude | Family::Gemini | Family::OpenAi);
    let (verdict, title, reason, tier, inferred) = if cancelled {
        (
            Cancelled,
            "鉴真已停止",
            "保留已完成的取证结果。".into(),
            "档位未确认",
            prediction,
        )
    } else if protocol.foreign && strong_cross_family {
        (
            CrossVendor,
            "检出造假/降级证据（疑似跨厂套壳）",
            format!(
                "四组分词增量更接近 {}，所选端点同时返回了跨协议结构。",
                strongest.unwrap().family.label()
            ),
            "档位未确认",
            prediction,
        )
    } else if fits_family
        && !protocol.foreign
        && weak_high
        && (claimed_upper_tier(declared) || matched_baseline.is_some())
    {
        (
            Downgrade,
            "检出造假/降级证据（疑似同族降级）",
            "分词增量接近宣称家族，高强度题未通过，且可观察的推理用量或思考长度未拉开预期差距。"
                .into(),
            "较低档位候选",
            Some(family),
        )
    } else if fits_family
        && !protocol.foreign
        && (protocol.native || !native_expectation)
        && grade_passed
        && !stream_anomaly
        && blocked.is_none()
    {
        let fully_aligned = protocol.native && high == Some(true);
        let (verdict, title) = if fully_aligned && suspect_gateway {
            (Gateway, "底模特征吻合 · 疑似伪官/逆向网关")
        } else if fully_aligned && boundary_verified {
            (Aligned, "特征高度吻合（疑似官方直连）")
        } else {
            (Aligned, "底模特征吻合 · 直连待确认")
        };
        (
            verdict,
            title,
            if protocol.native {
                "分词增量、原生协议特征与阶梯能力测量均吻合。黑盒探针无法验证端点归属。".into()
            } else {
                "分词增量、配置协议与能力结果与宣称家族相符。".into()
            },
            "与宣称档位相容",
            Some(family),
        )
    } else {
        let reason = if let Some(block) = blocked {
            format!("{block} · 已停止后续探针")
        } else if protocol.foreign {
            "所选端点出现跨协议转接迹象，底模家族仍需更多证据复核。".into()
        } else if strong_cross_family {
            "分词增量更接近另一家族，其他独立证据未确认该判断。".into()
        } else if family == Family::Claude && !fits_family {
            "现代 Claude 需要通过已录制的直连分词向量复核。".into()
        } else if stream_anomaly {
            "输出截断或流式用量与观察结果冲突，建议结合报文与直连基准复核。".into()
        } else {
            "部分分词、协议或能力证据缺失或相互冲突。".into()
        };
        (
            Inconclusive,
            "证据不足 · 待复核",
            reason,
            "档位未确认",
            prediction,
        )
    };
    Conclusion {
        verdict,
        title,
        reason,
        inferred_family: inferred,
        inferred_label: inferred.map(Family::label),
        tier,
        candidates,
    }
}

pub(super) fn marks(features: &[Feature]) -> BTreeMap<String, Mark> {
    features
        .iter()
        .map(|f| (f.id.clone(), f.mark.clone()))
        .collect()
}
