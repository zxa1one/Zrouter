mod assessment;
mod evidence;
mod probes;
#[cfg(test)]
mod tests;
pub(crate) mod wire;

use assessment::{BaselineDiff, Conclusion, Distribution, Fingerprint, Metrics, RecheckOutcome, TokenEvidence, TokenRecheck};
use evidence::{Feature, ResultItem, StreamStats};
use probes::{Kind, Probe};
use serde::{Deserialize, Serialize};
use std::{path::Path, sync::Mutex, time::Duration};
use tauri::{ipc::Channel, AppHandle, State};
use tauri_plugin_dialog::DialogExt;
use tokio::sync::{oneshot, watch};
use uuid::Uuid;
use wire::{Exchange, Observation, Redactor, Target, Wire};

use super::{client, monitor, Line};
use crate::{AppState, Database};

const PROFILE_VERSION: u32 = 1;
const BASELINE_KEY: &str = "zrouter.model_authenticity.fingerprints_v1";
const HISTORY_KEY: &str = "zrouter.model_authenticity.history_v1";
const MAX_HISTORY: usize = 50;
const MAX_BASELINES: usize = 50;
const RUN_TIMEOUT: Duration = Duration::from_secs(480);
const DEFAULT_COOLDOWN_MS: u64 = 1_200;
const MAX_COOLDOWN_MS: u64 = 10_000;
const RATE_LIMIT_BACKOFF_MS: [u64; 2] = [3_000, 6_000];

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
enum Family {
    #[serde(rename = "openai")]
    OpenAi,
    Claude,
    Gemini,
    #[serde(rename = "deepseek")]
    DeepSeek,
    Qwen,
    Llama,
    Unknown,
}

impl Family {
    fn from_model(model: &str) -> Self {
        let name = model.to_ascii_lowercase();
        if ["anthropic", "claude"].iter().any(|m| name.contains(m)) {
            Self::Claude
        } else if name.contains("gemini") {
            Self::Gemini
        } else if name.contains("deepseek") {
            Self::DeepSeek
        } else if name.contains("qwen") {
            Self::Qwen
        } else if name.contains("llama") {
            Self::Llama
        } else if name.contains("openai")
            || name.contains("gpt-")
            || name.split(['/', ':', ' ']).any(|part| {
                ["o1", "o3", "o4"]
                    .iter()
                    .any(|prefix| part == *prefix || part.starts_with(&format!("{prefix}-")))
            })
        {
            Self::OpenAi
        } else {
            Self::Unknown
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::OpenAi => "OpenAI 家族",
            Self::Claude => "Claude 家族",
            Self::Gemini => "Gemini 家族",
            Self::DeepSeek => "DeepSeek 家族",
            Self::Qwen => "Qwen 家族",
            Self::Llama => "Llama 家族",
            Self::Unknown => "未知家族",
        }
    }
}

#[derive(Default)]
pub(super) struct AuthenticityState(Mutex<Session>);

#[derive(Default)]
struct Session {
    running: Option<(Uuid, watch::Sender<bool>)>,
    last_report: Option<Report>,
}

struct Running<'a>(&'a AuthenticityState);
impl Drop for Running<'_> {
    fn drop(&mut self) {
        if let Ok(mut session) = self.0 .0.lock() {
            session.running = None;
        }
    }
}

impl AuthenticityState {
    fn start(&self, id: Uuid) -> Result<(Running<'_>, watch::Receiver<bool>), String> {
        let mut session = self.0.lock().map_err(|_| "鉴真任务状态不可用。")?;
        if session.running.is_some() {
            return Err("已有鉴真任务在运行。".into());
        }
        let (send, receive) = watch::channel(false);
        session.running = Some((id, send));
        Ok((Running(self), receive))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Options {
    run_id: Uuid,
    app: String,
    #[serde(alias = "id")]
    provider_id: String,
    protocol: Option<Wire>,
    declared_model: String,
    request_model: Option<String>,
    baseline_id: Option<String>,
    record_name: Option<String>,
    cooldown_ms: Option<u64>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct ReportTarget {
    app: String,
    provider_id: Option<String>,
    line: String,
    declared_model: String,
    request_model: String,
    configured_wire: Wire,
    wire: Wire,
}

#[derive(Clone, Serialize)]
struct Policy {
    bypass_failover: bool,
    retry: u8,
    cooldown_ms: u64,
    rate_limit_backoff_ms: [u64; 2],
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct LogEntry {
    time: String,
    level: &'static str,
    message: String,
    done: usize,
    total: usize,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct BaselineSave {
    profile: Option<BaselineSummary>,
    error: Option<String>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Report {
    version: u32,
    run_id: Uuid,
    started_at: String,
    elapsed_ms: u64,
    planned_requests: usize,
    completed_probes: usize,
    policy: Policy,
    target: ReportTarget,
    conclusion: Conclusion,
    token: TokenEvidence,
    protocol: Vec<Feature>,
    ability: Vec<ResultItem>,
    identity: Vec<ResultItem>,
    stream: Option<StreamStats>,
    ignored_output_cap: bool,
    signals: Vec<&'static str>,
    metrics: Metrics,
    baseline_diff: Option<BaselineDiff>,
    baseline_save: Option<BaselineSave>,
    logs: Vec<LogEntry>,
    exchanges: Vec<Exchange>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct BaselineSummary {
    id: String,
    name: String,
    model: String,
    recorded_at: String,
}

impl From<&Fingerprint> for BaselineSummary {
    fn from(profile: &Fingerprint) -> Self {
        Self {
            id: profile.id.clone(),
            name: profile.name.clone(),
            model: profile.declared_model.clone(),
            recorded_at: profile.recorded_at.clone(),
        }
    }
}

fn library(db: &Database) -> Result<Vec<Fingerprint>, String> {
    match db
        .get_setting(BASELINE_KEY)
        .map_err(|_| "无法读取本地基准指纹库。")?
    {
        None => Ok(Vec::new()),
        Some(value) => serde_json::from_str(&value).map_err(|_| "本地基准指纹库格式无效。".into()),
    }
}

fn save_profile(
    db: &Database,
    report: &Report,
    name: String,
    redact: &Redactor,
) -> Result<BaselineSummary, String> {
    if report.conclusion.verdict == assessment::Verdict::Cancelled {
        return Err("任务已停止，未录制基准。".into());
    }
    if report.completed_probes != report.planned_requests {
        return Err("本轮探针未执行完毕，请恢复线路后再录制基准。".into());
    }
    if report.metrics.vector.is_none()
        || report
            .ability
            .iter()
            .take(2)
            .any(|probe| probe.passed.is_none())
    {
        return Err("录制需要完整的四组分词增量，以及两道可评分的能力题。".into());
    }
    let mut profiles = library(db)?;
    if profiles.len() >= MAX_BASELINES {
        return Err("本地基准数已达到 50 条。".into());
    }
    let profile = Fingerprint {
        id: Uuid::new_v4().to_string(),
        version: PROFILE_VERSION,
        name: redact.preview(&name, 80),
        declared_model: report.target.declared_model.clone(),
        request_model: report.target.request_model.clone(),
        family: Family::from_model(&report.target.declared_model),
        recorded_at: chrono::Utc::now().to_rfc3339(),
        wire: report.target.wire,
        metrics: report.metrics.clone(),
    };
    let summary = BaselineSummary::from(&profile);
    profiles.push(profile);
    let value = serde_json::to_string(&profiles).map_err(|_| "无法生成基准指纹。")?;
    db.set_setting(BASELINE_KEY, &value)
        .map_err(|_| "无法保存基准指纹。")?;
    Ok(summary)
}

fn short_text(text: &str, max: usize, label: &str) -> Result<String, String> {
    let text = text.trim();
    if text.is_empty() || text.chars().any(char::is_control) || text.chars().count() > max {
        return Err(format!("请填写有效的{label}（最多 {max} 字）。"));
    }
    Ok(text.to_owned())
}

fn select_line(db: &Database, options: &Options, declared: &str) -> Result<Line, String> {
    let app = client(&options.app).map_err(|_| "请选择有效的线路。")?;
    let row =
        monitor::load_line(db, &app, &options.provider_id).map_err(|_| "无法读取所选线路。")?;
    let mut line = Line::from_provider(&app, &row)?;
    if line.key.is_empty() {
        return Err("所选线路未配置 API Key。".into());
    }
    let requested = options
        .request_model
        .as_deref()
        .filter(|value| !value.trim().is_empty());
    if let Some(model) = requested.or((!line.model.is_empty()).then_some(line.model.as_str())) {
        line.model = short_text(model, 200, "请求模型名")?;
    } else {
        line.model = declared.to_owned();
    }
    Ok(line)
}

struct Runner<'a, F> {
    target: &'a Target,
    family: Family,
    redact: &'a Redactor,
    cancel: watch::Receiver<bool>,
    deadline: tokio::time::Instant,
    progress: F,
    log: Vec<LogEntry>,
    exchanges: Vec<Exchange>,
    rates: Vec<f64>,
    latency: Vec<f64>,
    total: usize,
    completed: usize,
    cooldown: Duration,
    blocked: Option<String>,
}

impl<F: Fn(&LogEntry)> Runner<'_, F> {
    fn log(&mut self, level: &'static str, message: impl Into<String>) {
        let entry = LogEntry {
            time: chrono::Utc::now().to_rfc3339(),
            level,
            message: message.into(),
            done: self.completed,
            total: self.total,
        };
        (self.progress)(&entry);
        self.log.push(entry);
    }

    async fn within_run<T>(&mut self, operation: impl std::future::Future<Output = T>) -> Option<T> {
        tokio::select! {
            biased;
            _ = self.cancel.wait_for(|stop| *stop) => None,
            _ = tokio::time::sleep_until(self.deadline) => {
                self.blocked = Some("任务达到 8 分钟总时限。".into());
                None
            },
            result = operation => Some(result),
        }
    }

    async fn send(&mut self, probe: &Probe) -> Option<Observation> {
        if *self.cancel.borrow() || self.blocked.is_some() {
            return None;
        }
        if !self.exchanges.is_empty() && !self.cooldown.is_zero() {
            self.log("system", format!("探针冷却 {} ms", self.cooldown.as_millis()));
            self.within_run(tokio::time::sleep(self.cooldown)).await?;
        }

        let mut backoffs = RATE_LIMIT_BACKOFF_MS.into_iter();
        self.log("probe", format!("→ {}", probe.label));
        loop {
            let request = self.target.send(self.family, probe, self.redact);
            let result = self.within_run(request).await?;
            let retry = if result.exchange.rate_limited { backoffs.next() } else { None };
            if retry.is_none() {
                self.completed += 1;
            }
            self.record(probe, &result);
            let Some(delay_ms) = retry else {
                self.check_blocked(probe, &result);
                return Some(result);
            };
            let wait = self.cooldown.max(Duration::from_millis(delay_ms));
            self.log("warn", format!(
                "触发上游并发限流，正在退避重试… · {} ms · 第 {}/2 次 · {}",
                wait.as_millis(), RATE_LIMIT_BACKOFF_MS.len() - backoffs.len(), probe.label,
            ));
            self.within_run(tokio::time::sleep(wait)).await?;
            self.log("probe", format!("→ {} · 原线路重试", probe.label));
        }
    }

    fn record(&mut self, probe: &Probe, result: &Observation) {
        let sample = &result.exchange;
        let status = sample
            .status
            .map(|code| format!("HTTP {code}"))
            .unwrap_or_else(|| "未响应".into());
        let usage = sample
            .usage
            .input
            .map(|n| format!(" · 输入 {n} tokens"))
            .unwrap_or_default();
        let error = sample
            .error_preview()
            .map(|e| format!(" · {e}"))
            .unwrap_or_default();
        let request = sample
            .request_url
            .as_deref()
            .map(|url| {
                format!(
                    " · {} {url} · {}",
                    sample.method,
                    sample.auth.unwrap_or("—")
                )
            })
            .unwrap_or_default();
        let optional = if sample.optional_rejected {
            " · 上游不支持或拒绝"
        } else {
            ""
        };
        if probe.kind != Kind::Usage && result.ok() && result.matching_wire() {
            self.latency.push(sample.elapsed_ms as f64);
            self.rates.extend(result.output_rate());
        }
        self.exchanges.push(result.exchange.clone());
        self.log(
            if result.ok() { "ok" } else { "warn" },
            format!(
                "← {}{request} · {status} · {} ms{usage}{optional}{error}",
                probe.label, sample.elapsed_ms
            ),
        );
    }

    fn check_blocked(&mut self, probe: &Probe, result: &Observation) {
        let sample = &result.exchange;
        let transport_failure = sample.status.is_none() && sample.request_url.is_some();
        let upstream_blocked =
            sample.rate_limited || matches!(sample.status, Some(300..=399 | 401 | 403 | 500..=599));
        let baseline_rejected = probe.id == "token-base" && !result.ok();
        if probe.id != "token-recheck"
            && !probe.id.starts_with("sig-replay-")
            && !sample.optional_rejected
            && (transport_failure || upstream_blocked || baseline_rejected)
        {
            let status = sample.status.map_or_else(|| "未响应".into(), |code| format!("HTTP {code}"));
            let detail = if sample.rate_limited { " · 上游仍在限流" } else { "" };
            self.blocked = Some(format!("{} 返回 {status}{detail}", probe.label));
        }
    }
}

struct Task<'a> {
    id: Uuid,
    app: &'a str,
    declared: &'a str,
    baseline: Option<&'a Fingerprint>,
    seed: [u8; 16],
    cooldown: Duration,
}

async fn execute(
    target: &Target,
    task: Task<'_>,
    redact: &Redactor,
    cancel: watch::Receiver<bool>,
    progress: impl Fn(&LogEntry),
) -> Report {
    let start = std::time::Instant::now();
    let started_at = chrono::Utc::now().to_rfc3339();
    let family = Family::from_model(task.declared);
    let feature_probe = probes::protocol(target.wire, family, &target.line.model);
    let total = 15 + usize::from(feature_probe.is_some());
    let mut runner = Runner {
        target,
        family,
        redact,
        cancel,
        progress,
        total,
        deadline: tokio::time::Instant::now() + RUN_TIMEOUT,
        log: vec![],
        exchanges: vec![],
        rates: vec![],
        latency: vec![],
        blocked: None,
        completed: 0,
        cooldown: task.cooldown,
    };
    runner.log(
        "system",
        format!("单线路直连已开始 · 探针间隔 {} ms · 限流原地退避 3 s / 6 s", task.cooldown.as_millis()),
    );
    let [base, mut samples @ ..] = probes::tokenizer();
    let base = runner.send(&base).await;
    let mut measured_samples = Vec::with_capacity(4);
    for probe in &samples {
        measured_samples.push(runner.send(probe).await);
    }
    let (base_tokens, mut groups) = evidence::token_evidence(base.as_ref(), &measured_samples);
    let initial = evidence::vector(&groups);
    let expected = assessment::reference(family, task.declared, None, task.baseline);
    let mut recheck = None;
    if let Some((measured, expected)) = initial.zip(expected.as_ref()) {
        if let Some(i) = assessment::single_outlier(measured, expected.vector) {
            runner.total += 1;
            runner.log("warn", format!("分词增量离群，复测 {}", groups[i].label));
            let probe = &mut samples[i];
            probe.id = "token-recheck";
            let sample = runner.send(probe).await;
            let repeat = evidence::token_row(i, base.as_ref(), base_tokens, sample.as_ref());
            let outcome = assessment::recheck_outcome(measured[i], repeat.delta, expected.vector[i]);
            let first = groups[i].clone();
            if outcome == RecheckOutcome::Recovered {
                groups[i] = repeat.clone();
            }
            recheck = Some(TokenRecheck { first, repeat, outcome });
        }
    }
    let native = match feature_probe {
        Some(probe) => runner.send(&probe).await,
        None => None,
    };
    let mut sig_replay: Option<(Option<Observation>, Option<Observation>)> = None;
    if let Some(reply) = native.as_ref().filter(|r| r.ok() && r.signature_valid) {
        if let Some(sig) = reply.captured_signature.as_deref() {
            if let Some([valid_probe, tampered_probe]) = probes::signature_replay_probes(
                target.wire,
                &target.line.model,
                (!reply.thoughts.is_empty()).then_some(reply.thoughts.as_str()),
                sig,
                reply.captured_gemini_call.as_ref(),
            ) {
                runner.total += 2;
                runner.log("probe", "执行思考签名黑盒回放验签（原样 vs 篡改 1 字节）");
                let v = runner.send(&valid_probe).await;
                let t = runner.send(&tampered_probe).await;
                sig_replay = Some((v, t));
            }
        }
    }
    let stream = runner.send(&probes::stream(target.wire)).await;
    let mut boundaries = Vec::new();
    for probe in &probes::boundaries(target.wire) {
        if let Kind::Boundary(cap) = probe.kind {
            let response = runner.send(probe).await;
            boundaries.push((cap, response));
        }
    }
    let mut identity = Vec::new();
    for probe in &probes::identities(&task.seed) {
        let sample = runner.send(probe).await;
        identity.push(evidence::result_item(probe, sample.as_ref(), redact));
    }
    let mut ability = Vec::new();
    for probe in &probes::abilities(&task.seed) {
        let sample = runner.send(probe).await;
        ability.push(evidence::result_item(probe, sample.as_ref(), redact));
    }

    let recheck_unstable = recheck.as_ref().is_some_and(|result| result.outcome != RecheckOutcome::Recovered);
    let vector = if recheck_unstable { None } else { evidence::vector(&groups) };
    let reference = assessment::reference(family, task.declared, vector, task.baseline);
    let token = TokenEvidence {
        base: base_tokens,
        base_cached: base.as_ref().filter(|reply| reply.ok()).and_then(|reply| reply.exchange.usage.cached),
        hidden_prefix: base_tokens.is_some_and(|count| count > 500),
        groups,
        measured: vector,
        deviation_percent: vector
            .zip(reference.as_ref())
            .map(|(m, r)| assessment::percent(assessment::distance(&m, &r.vector))),
        reference,
        recheck,
    };
    let mut protocol = evidence::protocol(
        family,
        base.as_ref(),
        native.as_ref(),
        stream.as_ref(),
        redact,
    );
    if family == Family::OpenAi && probes::logprobs_exempt(target.wire, &target.line.model) {
        if let Some(feature) = protocol.features.iter_mut().find(|value| value.id == "logprobs") {
            feature.detail = "协议正常豁免 · 当前协议或推理模型无需返回 top_logprobs".into();
        }
    }
    let ignored_output_cap = evidence::ignores_output_cap(&boundaries);
    let boundaries: Vec<_> = boundaries.iter().map(|(cap, reply)| {
        evidence::boundary(*cap, reply.as_ref(), ignored_output_cap, redact)
    }).collect();
    let boundary_anomaly = boundaries.iter().all(|row| row.mark == evidence::Mark::Mismatch);
    let boundary_verified = boundaries.iter().all(|row| row.mark == evidence::Mark::Present);
    protocol.features.extend(boundaries);
    let mut sig_tampered_accepted = false;
    if let Some((v, t)) = sig_replay.as_ref() {
        if let Some((feature, failed)) = evidence::signature_replay_feature(v.as_ref(), t.as_ref()) {
            sig_tampered_accepted = failed;
            protocol.features.push(feature);
        }
    }
    let stats = stream.as_ref().and_then(StreamStats::read);
    let mut signals = Vec::new();
    if sig_tampered_accepted {
        signals.push("签名篡改回放未被上游拒绝");
    }
    if assessment::close_candidates(vector, task.baseline) {
        signals.push("候选分词距离接近 · 建议录制官方基准");
    }
    if protocol.foreign {
        signals.push("跨协议结构");
    }
    if vector.is_none() && token.recheck.is_none() {
        signals.push("差分用量缺失或不一致");
    }
    if identity.iter().any(|r| r.passed == Some(false)) {
        signals.push("身份行为探针有偏差");
    }
    if stats.as_ref().is_some_and(|s| s.chunks == 1) {
        signals.push("流式输出集中在单帧");
    }
    if stats.as_ref().is_some_and(|s| !s.completed) {
        signals.push("SSE 缺少完整结束事件");
    }
    let stream_anomaly = boundary_anomaly || stats
        .as_ref()
        .filter(|s| s.exact_text && s.completed)
        .and_then(|s| s.output_tokens)
        .zip(token.reference.as_ref().and_then(|r| r.stream_tokens))
        .is_some_and(|(measured, reference)| {
            measured.abs_diff(reference) > 6_u64.max(reference / 4)
        });
    if stream_anomaly {
        signals.push(if boundary_anomaly { "两个截断上限均与实际输出冲突" } else { "可见流式输出的回报用量偏离参考" });
    }

    let metrics = Metrics {
        vector,
        protocol: assessment::marks(&protocol.features),
        ability: ability.iter().map(|r| (r.id.clone(), r.passed)).collect(),
        identity: identity.iter().map(|r| (r.id.clone(), r.passed)).collect(),
        effort: [(&ability[2]).into(), (&ability[3]).into()],
        stream: stats.clone(),
        rate: Distribution::measure(std::mem::take(&mut runner.rates)),
        latency: Distribution::measure(std::mem::take(&mut runner.latency)),
    };
    let conclusion = assessment::conclude(
        task.declared,
        &protocol,
        &metrics,
        task.baseline,
        assessment::RunEvidence {
            blocked: runner.blocked.as_deref(),
            cancelled: *runner.cancel.borrow(),
            stream_anomaly,
            boundary_verified,
            suspect_gateway: token.hidden_prefix || ignored_output_cap,
        },
    );
    if let Some(reason) = runner.blocked.clone() {
        runner.log("warn", format!("{reason} · 后续探针已停止"));
    }
    runner.log("system", conclusion.title);
    let baseline_diff = task
        .baseline
        .map(|base| assessment::comparison(task.declared, target.wire, &metrics, base));
    Report {
        version: PROFILE_VERSION,
        run_id: task.id,
        started_at,
        elapsed_ms: start.elapsed().as_millis() as u64,
        planned_requests: runner.total,
        completed_probes: runner.completed,
        policy: Policy {
            bypass_failover: true,
            retry: 0,
            cooldown_ms: task.cooldown.as_millis() as u64,
            rate_limit_backoff_ms: RATE_LIMIT_BACKOFF_MS,
        },
        target: ReportTarget {
            app: task.app.into(),
            provider_id: target.line.id.as_ref().map(|id| redact.text(id)),
            line: redact.preview(&target.line.name, 100),
            declared_model: redact.preview(task.declared, 200),
            request_model: redact.preview(&target.line.model, 200),
            configured_wire: target.configured_wire,
            wire: target.wire,
        },
        conclusion,
        token,
        protocol: protocol.features,
        ability,
        identity,
        stream: stats,
        ignored_output_cap,
        signals,
        metrics,
        baseline_diff,
        baseline_save: None,
        logs: runner.log,
        exchanges: runner.exchanges,
    }
}

#[tauri::command]
pub(super) fn z_authenticity_baselines(
    state: State<'_, AppState>,
) -> Result<Vec<BaselineSummary>, String> {
    Ok(library(&state.db)?
        .iter()
        .rev()
        .filter(|p| p.version == PROFILE_VERSION)
        .map(BaselineSummary::from)
        .collect())
}

#[tauri::command]
pub(super) fn z_authenticity_history(state: State<'_, AppState>) -> Result<Vec<serde_json::Value>, String> {
    match state
        .db
        .get_setting(HISTORY_KEY)
        .map_err(|_| "无法读取鉴真历史。".to_string())?
    {
        None => Ok(Vec::new()),
        Some(raw) => serde_json::from_str::<Vec<serde_json::Value>>(&raw)
            .map(|mut rows| {
                rows.truncate(MAX_HISTORY);
                rows
            })
            .map_err(|_| "鉴真历史格式无效。".to_string()),
    }
}

#[tauri::command]
pub(super) fn z_save_authenticity_history(
    state: State<'_, AppState>,
    entries: Vec<serde_json::Value>,
) -> Result<(), String> {
    let mut trimmed = entries;
    trimmed.truncate(MAX_HISTORY);
    let raw = serde_json::to_string(&trimmed).map_err(|_| "无法序列化鉴真历史。".to_string())?;
    if raw.len() > 256 * 1024 {
        return Err("鉴真历史超出大小上限。".into());
    }
    state
        .db
        .set_setting(HISTORY_KEY, &raw)
        .map_err(|_| "无法保存鉴真历史。".to_string())
}

#[tauri::command]
pub(super) fn z_clear_authenticity_history(state: State<'_, AppState>) -> Result<(), String> {
    state
        .db
        .delete_setting(HISTORY_KEY)
        .map_err(|_| "无法清空鉴真历史。".to_string())
}

#[tauri::command]
pub(super) async fn z_run_authenticity(
    state: State<'_, AppState>,
    jobs: State<'_, AuthenticityState>,
    options: Options,
    progress: Channel<LogEntry>,
) -> Result<Report, String> {
    let (_running, cancel) = jobs.start(options.run_id)?;
    let declared = short_text(&options.declared_model, 200, "宣称模型名")?;
    let record = options
        .record_name
        .as_deref()
        .map(|name| short_text(name, 80, "基准名称"))
        .transpose()?;
    let stored = if options.baseline_id.is_some() || record.is_some() {
        library(&state.db)?
    } else {
        vec![]
    };
    let baseline = options
        .baseline_id
        .as_deref()
        .map(|id| {
            stored
                .iter()
                .find(|profile| profile.id == id && profile.version == PROFILE_VERSION)
                .ok_or("所选基准已失效。")
        })
        .transpose()?;
    let target = Target::new(
        select_line(&state.db, &options, &declared)?,
        options.protocol,
    )?;
    let config = state
        .db
        .get_global_proxy_config()
        .await
        .map_err(|_| "无法读取本地监听配置。")?;
    target
        .guard(&config.listen_address, config.listen_port)
        .await?;
    if let Ok(status) = state.proxy_service.get_status().await {
        if status.running && status.port != config.listen_port {
            target.guard(&status.address, status.port).await?;
        }
    }
    let redact = Redactor::new(&target.line.key);
    let task = Task {
        id: options.run_id,
        app: &options.app,
        declared: &declared,
        baseline,
        seed: *Uuid::new_v4().as_bytes(),
        cooldown: Duration::from_millis(options.cooldown_ms.unwrap_or(DEFAULT_COOLDOWN_MS).min(MAX_COOLDOWN_MS)),
    };
    let mut report = execute(&target, task, &redact, cancel, |log| {
        let _ = progress.send(log.clone());
    })
    .await;
    if let Some(name) = record {
        let message = match save_profile(&state.db, &report, name, &redact) {
            Ok(profile) => BaselineSave {
                profile: Some(profile),
                error: None,
            },
            Err(error) => BaselineSave {
                profile: None,
                error: Some(error),
            },
        };
        report.baseline_save = Some(message);
    }
    jobs.0
        .lock()
        .map_err(|_| "无法读取鉴真任务状态。")?
        .last_report = Some(report.clone());
    Ok(report)
}

#[tauri::command]
pub(super) fn z_stop_authenticity(
    jobs: State<'_, AuthenticityState>,
    run_id: Uuid,
) -> Result<(), String> {
    let state = jobs.0.lock().map_err(|_| "无法读取鉴真任务状态。")?;
    if let Some((id, sender)) = &state.running {
        if *id == run_id {
            sender.send_replace(true);
        }
    }
    Ok(())
}

fn export(report: &Report, path: &Path) -> Result<(), String> {
    let mut val = serde_json::to_value(report).map_err(|_| "无法生成鉴真报告。")?;
    crate::proxy::traffic_optimizer::privacy::sanitize_authenticity_export_value(&mut val);
    let bytes = serde_json::to_vec_pretty(&val).map_err(|_| "无法生成鉴真报告。")?;
    crate::config::atomic_write_private(path, &bytes).map_err(|_| "无法写入鉴真报告。".into())
}

#[tauri::command]
pub(super) async fn z_export_authenticity(
    handle: AppHandle,
    jobs: State<'_, AuthenticityState>,
    run_id: Uuid,
) -> Result<Option<String>, String> {
    let report = jobs
        .0
        .lock()
        .map_err(|_| "无法读取鉴真任务状态。")?
        .last_report
        .clone()
        .filter(|report| report.run_id == run_id)
        .ok_or("没有可导出的鉴真报告。")?;
    let (send, recv) = oneshot::channel();
    handle
        .dialog()
        .file()
        .add_filter("JSON", &["json"])
        .set_file_name("Zrouter-模型鉴真.json")
        .save_file(move |file| {
            let _ = send.send(file);
        });
    let Some(file) = recv.await.map_err(|_| "保存对话框已关闭。")? else {
        return Ok(None);
    };
    let path = file.into_path().map_err(|_| "无法读取保存路径。")?;
    export(&report, &path)?;
    Ok(Some(path.display().to_string()))
}
