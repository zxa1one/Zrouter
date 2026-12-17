const invoke = (name, args) => {
  if (!window.__TAURI__) return Promise.reject(new Error("请从 Zrouter 桌面应用打开此界面。"));
  return window.__TAURI__.core.invoke(name, args);
};
const $ = (id) => document.getElementById(id);
if (navigator.userAgent.includes("Windows")) document.documentElement.dataset.platform = "windows";
const companion = createCompanionStage(invoke, notice);
const readyAt = Date.now();
const titles = {
  dashboard: "路由控制中心", clients: "客户端接入", routes: "线路与备用队列",
  authenticity: "模型鉴真", logs: "用量统计与日志", settings: "本地路由服务设置",
};
const apps = { claude: "Claude Code", codex: "Codex CLI", gemini: "Gemini CLI" };
const wire = { claude: "Messages", codex: "Responses", gemini: "Gemini" };
const formats = {
  anthropic: "Messages", openai_responses: "Responses",
  openai_chat: "Chat Completions", gemini_native: "Gemini",
};
const choices = {
  claude: ["anthropic", "openai_responses", "openai_chat", "gemini_native"],
  codex: ["openai_responses", "openai_chat", "anthropic"],
  gemini: ["gemini_native"],
};
const presets = {
  deepseek: { name: "DeepSeek", endpoint: "https://api.deepseek.com/v1", formats: { claude: "openai_chat", codex: "openai_chat" } },
  openai: { name: "OpenAI", endpoint: "https://api.openai.com/v1", formats: { claude: "openai_responses", codex: "openai_responses" } },
  claude: { name: "Claude", endpoint: "https://api.anthropic.com", formats: { claude: "anthropic", codex: "anthropic" } },
  ollama: { name: "Ollama", endpoint: "http://127.0.0.1:11434/v1", formats: { claude: "openai_chat", codex: "openai_chat" } },
  lmstudio: { name: "LM Studio", endpoint: "http://127.0.0.1:1234/v1", formats: { claude: "openai_chat", codex: "openai_chat" } },
  gemini: { name: "Gemini", endpoint: "https://generativelanguage.googleapis.com", formats: { claude: "gemini_native", gemini: "gemini_native" } },
};
const scopeKey = "zrouter-workspace-client";
let data, view = "dashboard", scope = "claude", scopeId, busy = false, refreshing = false;
let logs = { rows: [], stats: [], trend: [] };
let probes = {};
let filters = { app: "", provider: "", status: 0, page: 0, events: true, days: 7, trend: true };
let reveal = null, revealTimer, routeMood;
let sortingQueue = false, autoScroll = true, needsLine;
let lastSample, rate = 0, renderKey, dialogSubmit;
let refreshAgain = false, lastLiveOutput, listeningSince, hasDashboardLogs = false;
let toastTimer, copiedId, probeInProgress, renderedPage, closingDialog, previousActiveClients = new Set();
const appearance = window.zrouterAppearance;
const dynamics = window.zrouterDynamics;
const playMotion = dynamics.animate;
let lastScopeLayout;
let lastRequestIds;
const metricValues = new Map();
const enter = (node) => playMotion(node, [{ opacity: 0, transform: "translateY(5px)" }, { opacity: 1, transform: "none" }]);
const html = (value = "") => String(value ?? "").replace(/[&<>"']/g, (c) => ({
  "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
})[c]);
const attr = html;
const checked = (value) => value ? "checked" : "";
const disabled = (value) => value ? "disabled" : "";
const selected = (a, b) => a === b ? "selected" : "";
const label = (row) => row?.name || apps[row?.id] || row?.id || "";
const icon = (name) => `<svg class="icon" aria-hidden="true"><use href="#i-${name}"/></svg>`;
const routeModels = createRouteModelEditor({ invoke, html, attr, icon });
const action = (text, type, id = "", opts = {}) =>
  `<button type="button" data-action="${type}" data-id="${attr(id)}" ${disabled(opts.disabled)} class="${opts.className || ""}" ${opts.title ? `aria-label="${attr(opts.title)}" title="${attr(opts.title)}"` : ""}>${opts.icon ? icon(opts.icon) : ""}${html(text)}</button>`;
const pill = (text, mood = "") => `<span class="pill ${mood}"><i></i>${html(text)}</span>`;
const sectionTitle = (text, symbol) => `<h2 class="section-title">${icon(symbol)}${html(text)}</h2>`;
const lineData = () => data?.lines[scope] || [];
const lineKey = (app, id) => app + "/" + id;
const lineTraffic = (app, id) => data?.traffic?.lines?.[lineKey(app, id)];
const overview = () => data?.overviews[scope];
const active = () => overview()?.status.active_targets.find((row) => row.app_type.toLowerCase() === scope);
const primaryId = () => data?.clients.find((row) => row.id === scope)?.primaryId;
const queueIds = () => (data?.queues[scope] || []).map((row) => row.providerId);
const protocolLabel = (app, format) => {
  const api = { anthropic: "Messages API", openai_responses: "Responses API", openai_chat: "Chat API", gemini_native: "Gemini API" };
  const source = { claude: api.anthropic, codex: api.openai_responses, gemini: api.gemini_native }[app];
  const upstream = api[format] || source;
  if (source && upstream && source !== upstream) return `${source} ⇄ ${upstream}`;
  return upstream || "—";
};
const clientStatus = (row) => row.attached ? pill("已路由接管", "good")
  : row.pendingRecovery ? pill("待恢复", "warn") : row.detected ? pill("未接管") : pill("待配置");
const authenticity = createModelAuthenticity({
  invoke, notice: (message, success) => success ? toast(message) : notice(message), openDialog, render, apps, formats, html, attr, icon, pill, sectionTitle,
  openRoutes: () => setView("routes"),
});
const throughput = (bytes) => `${(bytes / 1000).toFixed(1)} KB/s`;
const countLabel = (value) => Number(value || 0).toLocaleString("zh-CN");
const usdLabel = (value) => {
  const amount = Number(value || 0);
  if (amount > 0 && amount < 0.000001) return "< $0.000001";
  return amount.toLocaleString("en-US", { style: "currency", currency: "USD", minimumFractionDigits: 2, maximumFractionDigits: 6 });
};
const cacheHit = (row) => {
  const prompt = row.input + row.cacheRead + row.cacheCreation;
  return prompt ? `${(row.cacheRead / prompt * 100).toFixed(1)}%` : "—";
};
const guardBlock = () => overview()?.status.running && data?.budget?.blocked;

const timeLabel = (time) => new Date(time).toLocaleTimeString("zh-CN", { hour12: false });

function listenAddress(status, config) {
  const host = (status?.running ? status.address : config?.listenAddress) || "127.0.0.1";
  const port = (status?.running ? status.port : config?.listenPort) || 15722;
  return `${host.includes(":") && !host.startsWith("[") ? "[" + host + "]" : host}:${port}`;
}

function statusCodes() {
  const codes = data.preferences.failoverStatuses;
  return [503, 429, ...codes.filter((code) => code !== 503 && code !== 429)].filter((code) => codes.includes(code));
}

function notice(message) {
  clearTimeout(toastTimer);
  $("notice").classList.remove("toast-out");
  $("notice-message").textContent = message ? String(message) : "";
  $("notice").hidden = !message;
}

function toast(message) {
  notice(message);
  enter($("notice"));
  toastTimer = setTimeout(() => {
    $("notice").classList.add("toast-out");
    toastTimer = setTimeout(() => notice(""), appearance.reduced() ? 0 : 180);
  }, 3300);
}

async function refresh() {
  if (refreshing) {
    refreshAgain = true;
    return;
  }
  refreshing = true;
  const requestView = view;
  const logFilters = requestView === "logs" ? { ...filters } : { days: 1 };
  try {
    const ids = Object.keys(apps);
    const [desktop, lines, overviews, queues, logResult] = await Promise.all([
      invoke("z_desktop"),
      Promise.all(ids.map((app) => invoke("route_lines", { app }))),
      Promise.all(ids.map((app) => invoke("route_overview", { app }))),
      Promise.all(ids.map((appType) => invoke("get_failover_queue", { appType }))),
      requestView === "dashboard" || requestView === "logs"
        ? invoke("z_logs", { filters: logFilters })
        : Promise.resolve(null),
    ]);
    const asMap = (values) => Object.fromEntries(ids.map((id, index) => [id, values[index]]));
    data = { ...desktop, lines: asMap(lines), overviews: asMap(overviews), queues: asMap(queues) };
    reconcileScope();
    if (view === requestView && logResult && (view !== "logs" || JSON.stringify(logFilters) === JSON.stringify(filters))) {
      logs = logResult;
      if (view === "dashboard") {
        hasDashboardLogs = true;
      }
    }
    probes = desktop.probes;
    const status = overview()?.status;
    const now = performance.now();
    const count = status?.total_bytes || 0;
    rate = lastSample && status?.running && count >= lastSample.count
      ? (count - lastSample.count) * 1000 / Math.max(100, now - lastSample.now) : 0;
    if (!status?.running) listeningSince = undefined;
    else if (!lastSample || count < lastSample.count) listeningSince = Date.now() - (status.uptime_seconds || 0) * 1000;
    lastSample = status?.running ? { count, now } : null;
    render();
  } finally {
    refreshing = false;
    if (refreshAgain) {
      refreshAgain = false;
      refresh().catch(notice);
    }
  }
}

async function change(task, dialog = false) {
  if (busy) return;
  busy = true;
  notice("");
  $("dialog-error").hidden = true;
  render();
  try {
    await task();
    if (dialog) await closeDialog();
    await refresh();
  } catch (error) {
    await refresh().catch(() => {});
    if (dialog && $("dialog").open) {
      $("dialog-error").textContent = routingErrorText(error);
      $("dialog-error").hidden = false;
    } else notice(routingErrorText(error));
  } finally {
    busy = false;
    render();
  }
}

// Only an explicit workspace choice is sticky. Takeover targets are separate.
function reconcileScope() {
  let preferred = scopeId;
  if (!preferred) {
    try { preferred = localStorage.getItem(scopeKey); } catch {}
  }
  const clients = data.clients;
  const row = clients.find((client) => client.id === preferred)
    || clients.find((client) => client.attached)
    || clients.find((client) => data.preferences.selected[client.id])
    || clients.find((client) => client.primaryId)
    || clients[0];
  if (!row || (scopeId === row.id && scope === (row.protocol || row.id))) return;
  selectScope(row.id);
  if (view === "logs" && filters.app && filters.app !== scope) {
    filters = { ...filters, app: scope, provider: "", page: 0 };
    refreshAgain = true;
  }
}

function selectScope(next) {
  const row = data?.clients.find((client) => client.id === next);
  scope = row?.protocol || (apps[next] ? next : "claude");
  scopeId = row?.id || scope;
  sortingQueue = false;
  concealKey();
}

function highlightScope() {
  const group = $("scope-wrap");
  if (group.hidden) return;
  const current = group.querySelector('[aria-pressed="true"]');
  if (!current) return;
  // Reveal an offscreen custom client without scrolling the workspace vertically.
  if (current.offsetLeft < group.scrollLeft || current.offsetLeft + current.offsetWidth > group.scrollLeft + group.clientWidth) {
    group.scrollLeft = current.offsetLeft - (group.clientWidth - current.offsetWidth) / 2;
  }
  playMotion(current.querySelector(".scope-ring"), [{ opacity: 0 }, { opacity: 1, offset: .25 }, { opacity: 0 }], 1100);
}

function renderScope() {
  const group = $("scope-wrap");
  group.hidden = !data || !["dashboard", "routes", "logs"].includes(view);
  if (group.hidden) return;
  const clients = data.clients;
  const rows = [{id: "", name: "全部"}, ...clients];
  const layout = JSON.stringify(rows.map((row) => [row.id, row.name, row.protocol]));
  if (lastScopeLayout !== layout) {
    lastScopeLayout = layout;
    $("scope-items").innerHTML = rows.map((row) => `<button type="button" data-scope-id="${attr(row.id)}"
      title="${attr(label(row) + (row.protocol ? " · " + apps[row.protocol] + " 协议" : "") + (row.id ? " · 自动记住上次查看的客户端" : ""))}">${row.id ? clientMark(row) : ""}
      <span class="scope-copy"><strong class="truncate">${html(label(row))}</strong>${row.id ? '<small class="scope-status"><i class="scope-dot" aria-hidden="true"></i><span></span></small>' : ""}</span>
      <span class="scope-ring" aria-hidden="true"></span></button>`).join("");
  }
  for (const button of $("scope-items").children) {
    const id = button.dataset.scopeId;
    button.hidden = !id && view !== "logs";
    const row = clients.find((client) => client.id === id);
    const current = view === "logs" && !filters.app ? id === "" : id === scopeId;
    button.setAttribute("aria-pressed", String(current));
    const dot = button.querySelector(".scope-dot");
    dot?.classList.toggle("routed", Boolean(row?.attached));
    const status = button.querySelector(".scope-status span");
    if (status) {
      const text = row?.attached ? "已接管" : row?.pendingRecovery ? "待恢复" : "未接管";
      const count = data?.lines[row?.protocol || id]?.length;
      status.textContent = count == null ? text : text + " · " + count + " 条线路";
    }
  }
  if (renderedPage !== view) highlightScope();
}

function displayMetric(key, node, value, format) {
  if (!node || !Number.isFinite(value)) return;
  const last = metricValues.get(key);
  if (!dynamics.hasNumber(node) && last !== undefined) dynamics.number(node, last, format);
  dynamics.number(node, value, format);
  metricValues.set(key, value);
}

function displayGeneration(key, row, speedNode, ttftNode) {
  const ttft = row?.firstTokenMs;
  const seconds = Number.isFinite(ttft) ? (row.latency - ttft) / 1000 : 0;
  if (seconds > 0 && row.output > 0) {
    displayMetric(key + "/speed", speedNode, row.output / seconds, (value) => value.toFixed(1) + " tok/s");
  } else speedNode.textContent = "—";
  if (Number.isFinite(ttft)) {
    displayMetric(key + "/ttft", ttftNode, ttft, (value) => Math.round(value) + " ms");
  } else ttftNode.textContent = "—";
}

function updateRequestPulses() {
  const requests = logs.rows.filter((row) => row.event === "request");
  const ids = new Set(requests.map((row) => row.eventId));
  const fresh = lastRequestIds ? requests.filter((row) => row.eventId && !lastRequestIds.has(row.eventId)) : [];
  lastRequestIds = ids;
  if (!fresh.length) return;
  const routedApps = new Set(fresh.map((row) => row.app));
  dynamics.pulse($("global-status"));
  for (const tile of $("view").querySelectorAll(".client-tile.active")) {
    const client = data.clients.find((row) => row.id === tile.querySelector("[data-select]")?.dataset.select);
    if (client && routedApps.has(client.protocol || client.id)) dynamics.pulse(tile);
  }
  if (routedApps.has(scope)) dynamics.pulse($("view").querySelector(".primary-panel[data-live]"));
}

function routingErrorText(error) {
  if (error?.kind === "portOccupied") return `监听地址 ${error.detail} 已被占用。`;
  if (error?.kind === "clientConflict") {
    return `检测到 ${error.detail} 当前已被其他本地代理接管，请先在原软件中断开接管后再启用 Zrouter。`;
  }
  return error?.kind === "other" ? error.detail : String(error);
}

function showPortConflict(address, enableAfterSwitch) {
  const message = `监听地址 ${address} 已被其他进程占用。`;
  if ($("dialog").open) {
    notice(message);
    return;
  }
  const button = enableAfterSwitch ? "切换端口并启用" : "切换到可用端口";
  confirmDialog("本地端口已被占用", message, button, async () => {
    if (enableAfterSwitch) {
      await invoke("z_enable", { useAvailablePort: true });
    } else {
      const next = await invoke("z_choose_listen_port");
      notice(`已将本地监听地址改为 ${next}。`);
    }
  });
}

function presentEnableError(error) {
  if (error?.kind === "portOccupied") {
    showPortConflict(error.detail, true);
    return;
  }
  if (error?.kind === "clientConflict" && !$("dialog").open) {
    openDialog("客户端接管冲突", `<p>${html(routingErrorText(error))}</p>`, null, "知道了");
    return;
  }
  const missing = routingErrorText(error).match(/^请先为 (claude|codex|gemini) 添加上游线路。$/);
  if (missing) {
    needsLine = missing[1];
    selectScope(needsLine);
    setView("dashboard");
  } else notice(routingErrorText(error));
}

async function startRouting() {
  needsLine = undefined;
  await change(async () => {
    try {
      await invoke("z_enable", { useAvailablePort: false });
    } catch (error) {
      presentEnableError(error);
    }
  });
  if (needsLine && view === "dashboard" && scope === needsLine) {
    $("view").querySelector(".setup-action")?.focus();
  }
}

function setView(next) {
  if (view !== next && next === "dashboard") {
    hasDashboardLogs = false;
    lastRequestIds = undefined;
  }
  if (view !== next && next === "logs" && filters.app && filters.app !== scope) {
    filters = { ...filters, app: scope, provider: "", page: 0 };
  }
  view = next;
  sortingQueue = false;
  concealKey();
  renderKey = undefined;
  $("main").scrollTop = 0;
  render();
  if (next === "authenticity") authenticity.loadBaselines();
  refresh().catch(notice);
}

function updateMascot(status) {
  const targets = status?.active_targets || [];
  const inUse = targets.map((row) => row.provider_id);
  const activeKinds = targets.map((row) => row.app_type.toLowerCase());
  const eligible = activeKinds.flatMap((app) => [
    data.clients.find((row) => row.id === app)?.primaryId,
    ...(data.overviews[app]?.failover ? data.queues[app].map((item) => item.providerId) : []),
  ].filter(Boolean).map((id) => [app, id]));
  const newest = logs.rows[0];
  const exhausted = newest?.event === "request" && newest.status >= 400 &&
    status?.failed_requests && !status?.success_requests && status.last_error;
  const allFailed = eligible.length > 0 && eligible.every(([app, id]) => lineFailed(id, app));
  const fellBack = data?.clients.some((row) => row.primaryId && activeKinds.includes(row.id) &&
    targets.some((target) => target.app_type.toLowerCase() === row.id && target.provider_id !== row.primaryId));
  const state = !status?.running ? "idle" : allFailed || (exhausted && inUse.length) ? "error" : fellBack ? "failover" : "online";
  const blocked = guardBlock();
  const mood = blocked ? "error" : state;
  if (mood !== routeMood && !blocked) {
    if (mood === "failover") toast("主线路异常，当前使用备用线路。");
    if (mood === "error") toast("当前线路均不可用。");
  }
  routeMood = mood;
  companion.setRouteState(mood);
}

function render() {
  const settingsFocused = view === "settings" && $("view").contains(document.activeElement);
  const status = overview()?.status;
  const conf = overview()?.config;
  const recovering = !status?.running && (data?.recovery || data?.clients.some((row) => row.pendingRecovery));
  const address = listenAddress(status, conf);
  const blocked = guardBlock();
  $("global-status").className = `pill ${blocked || recovering ? "warn" : status?.running ? "good" : ""}`;
  const globalText = blocked ? "限额保护 · 转发暂停"
    : status?.running ? `路由接管中 | ${address}` : recovering ? "客户端配置待恢复" : data ? "未接管" : "读取内核";
  if ($("global-status").textContent.trim() !== globalText || !$("global-status").firstElementChild) {
    $("global-status").replaceChildren(document.createElement("i"), globalText);
  }
  $("enable").disabled = busy || !data || Boolean(status?.running);
  $("disconnect").disabled = busy || (!status?.running && !recovering);
  $("mascot-check").disabled = busy || !data;
  $("version").textContent = data ? `Zrouter Engine v${data.version}` : "Zrouter Engine";
  $("engine-address").textContent = address;
  displayMetric("engine:traffic", $("traffic"), rate, throughput);
  displayGeneration("engine", data?.traffic?.latest, $("engine-speed"), $("engine-ttft"));
  displayMetric("engine:connections", $("connections"), status?.active_connections || 0, (value) => countLabel(Math.round(value)));
  const pref = data?.preferences;
  $("engine-failover").textContent = pref ? overview().failover
    ? [...statusCodes(), ...(pref.failoverTimeout ? ["超时"] : [])].join("/") || "网络错误"
    : "已关闭" : "—";
  $("engine-retries").textContent = pref ? `${pref.retries} 次` : "—";
  renderScope();
  $("view-title").textContent = titles[view];
  $("view-icon").querySelector("use").setAttribute("href", `#i-${view}`);
  $("view").dataset.view = view;
  for (const button of document.querySelectorAll("nav [data-view]")) {
    if (button.dataset.view === view) button.setAttribute("aria-current", "page");
    else button.removeAttribute("aria-current");
  }
  const navHighlight = document.querySelector(".nav-highlight");
  const currentNav = document.querySelector("nav [aria-current]");
  if (currentNav && navHighlight) navHighlight.style.setProperty("--nav-y", currentNav.offsetTop + "px");
  updateMascot(status);
  if (!data) {
    $("view").innerHTML = '<div class="card empty">正在读取路由内核…</div>';
    return;
  }
  if (settingsFocused && renderKey?.startsWith("settings")) return;
  const recovery = data.recovery;
  const recoveryMarkup = !status?.running && recovery && view !== "authenticity" ? `<section class="card recovery-card">
    <div class="section-head"><h2>检测到上次接管残留</h2></div>
    <p class="muted">${html(recovery.error || "原始配置快照已保留。可在原监听地址 " + recovery.address + " 继续路由，或逐字节恢复客户端。")}</p>
    <div class="cluster migration-options">
      ${action("静默重连并继续路由", "resume-takeover", "", { className: "primary", disabled: busy || Boolean(recovery.error) })}
      ${action("无损恢复原始配置", "recover-takeover", "", { disabled: busy || Boolean(recovery.error) })}
    </div></section>` : "";
  const recoveryShown = Boolean(recoveryMarkup);
  const newlyShown = recoveryShown && !$("view").hasAttribute("data-recovery");
  $("view").toggleAttribute("data-recovery", recoveryShown);
  const output = recoveryMarkup + { dashboard, clients: clientsView, routes: routesView, authenticity: authenticity.layout, logs: logsView, settings: settingsView }[view]();
  const key = `${view}:${output}`;
  if (renderKey !== key) {
    renderKey = key;
    const terminal = $("view").querySelector(".terminal");
    const previous = terminal?.scrollTop || 0;
    $("view").innerHTML = output;
    if (view === "logs") {
      for (const bar of $("view").querySelectorAll(".quality-bars i")) {
        bar.style.height = Number(bar.dataset.height) + "%";
      }
    }
    const next = $("view").querySelector(".terminal");
    if (next) next.scrollTop = previous;
    companion.refreshSettings();
    if (newlyShown) $("main").scrollTop = 0;
    if (renderedPage !== view) dynamics.enterPage($("view"));
    renderedPage = view;
    const activeIds = new Set(data.clients.filter((row) => row.attached).map((row) => row.id));
    for (const tile of $("view").querySelectorAll(".client-tile.active")) {
      if (!previousActiveClients.has(tile.querySelector("[data-select]")?.dataset.select)) tile.classList.add("activated");
    }
    previousActiveClients = activeIds;
  }
  if (view === "authenticity") authenticity.update($("view"), data.lines, busy, scope);
  if (view === "dashboard") {
    const panel = $("view");
    displayMetric("dashboard:traffic", panel.querySelector("[data-throughput]"), rate, throughput);
    displayGeneration(lineKey(scope, primaryId()), lineTraffic(scope, primaryId())?.metrics,
      panel.querySelector("[data-generation]"), panel.querySelector("[data-ttft]"));
    const latency = panel.querySelector("[data-latency]");
    displayMetric("dashboard:latency:" + scope, latency, Number(latency?.dataset.latency ?? NaN), (value) => `${Math.round(value)} ms`);
    $("view").querySelector("[data-auto-scroll]").checked = autoScroll;
    updateLiveLog(status, address);
    if (hasDashboardLogs) updateRequestPulses();
  }
  if (view === "logs") {
    for (const node of $("view").querySelectorAll("[data-metric-value]")) {
      const name = node.dataset.metric;
      const format = name === "cost" ? usdLabel : name === "count" ? (value) => countLabel(Math.round(value)) : (value) => `${Math.round(value)} ms`;
      displayMetric(`logs:${name}:${filters.app}:${filters.provider}`, node, Number(node.dataset.metricValue), format);
    }
  }
  $("submit-dialog").disabled = busy;
}

function clientMark(row) {
  return `<span class="client-mark ${apps[row.id] ? row.id : "custom"}">${apps[row.id] ? `<img src="icons/${row.id}.png" alt="">` : icon("clients")}</span>`;
}

function clientTile(row) {
  const on = data.preferences.selected[row.id];
  return `<label class="client-tile ${row.attached ? "active" : on ? "selected" : ""}">
    ${clientMark(row)}
    <span class="client-name truncate" title="${attr(label(row))}">${html(label(row))}</span>
    <input type="checkbox" aria-label="接入 ${attr(label(row))}" data-select="${attr(row.id)}" ${checked(on)} ${disabled(busy || overview()?.status.running)}>
    ${clientStatus(row)}
  </label>`;
}

function circuitBadge(line) {
  const circuit = overview()?.circuits?.[line?.id];
  if (circuit?.state === "open") return pill(circuit.probing ? "正在探活" : `熔断冷却 · ${circuit.remainingSeconds}s`, "warn");
  if (circuit?.state === "half_open") return pill("半开探活", "warn");
  return "";
}

function retryPrimary(line) {
  if (!line || line.id !== primaryId() || !circuitBadge(line)) return "";
  const circuit = overview().circuits[line.id];
  const title = `仅向 ${line.name} 的 ${line.model || "未配置模型"} 发送一条轻量探活，可能计费。不会重发原对话。`;
  return action("强制重试当前线路", "retry-primary", line.id, {
    title, className: "breaker-retry", disabled: busy || circuit.probing || !line.model,
  });
}

function resetCircuit(line) {
  return circuitBadge(line)
    ? action("立即解除熔断", "reset-breaker", line.id, { className: "quiet-action breaker-reset", disabled: busy })
    : "";
}

function balanceBadge(line) {
  if (!line?.balance) return "";
  const balance = data?.balances?.[scope]?.[line.id];
  const label = line.balance.kind === "new_api" ? "令牌额度" : "余额";
  if (!balance) return pill(`${label}待查询`);
  const amount = balance.remaining == null ? null : Number(balance.remaining);
  const shown = balance.unlimited ? "无限额" : amount == null ? "未获取" : balance.currency === "USD"
    ? usdLabel(amount) : `${amount.toLocaleString("zh-CN", { maximumFractionDigits: 4 })} ${balance.currency}`;
  const time = new Date(balance.checkedAt * 1000).toLocaleString("zh-CN");
  return `<span class="pill balance-badge ${balance.low || balance.error ? "warn" : "good"}" title="${attr(balance.error && (amount != null || balance.unlimited) ? `${balance.error} 保留上次有效结果` : balance.error || `查询于 ${time}`)}"><i></i>${label} ${html(shown)}${balance.error && (amount != null || balance.unlimited) ? " · 待更新" : ""}</span>`;
}

function lineFailed(id, app = scope) {
  return data?.overviews[app]?.circuits?.[id]?.state === "open"
    || probes[lineKey(app, id)]?.outcome === "failed" || Boolean(lineTraffic(app, id)?.failed);
}

function httpLabel(result) {
  const hint = result.insufficientBalance ? " · 线路余额不足" : "";
  return `HTTP ${result.status}${result.status === 200 ? " OK" : ""}${hint}`;
}

function probeLabel(line) {
  if (!line) return "";
  const result = probes[lineKey(scope, line.id)];
  const success = lineTraffic(scope, line.id)?.lastSuccessAt;
  const lastAvailable = success ? `最近可用 ` + new Date(success).toLocaleString("zh-CN") : "";
  if (!result) {
    return success && !lineFailed(line.id) ? `<span class="good probe-latency" title="${attr(lastAvailable)}">转发正常</span>` : "";
  }
  if (result.outcome === "failed") {
    const status = result.status ? httpLabel(result) : "探活失败";
    const detail = [status, result.requestUrl, result.model && `模型 ${result.model}`, result.error].filter(Boolean).join("\n");
    return `<button type="button" class="probe-error" data-action="probe-detail" data-id="${attr(line.id)}"
      title="${attr(detail)}" aria-label="${status}，查看测速详情">${html(status)}</button>`;
  }
  return `<span class="good probe-latency" title="${attr(lastAvailable || "探活耗时")}">${result.latency} ms${result.outcome === "reachable" ? " · 可达" : " · 探活"}</span>`;
}

function showProbeDetail(line) {
  const result = probes[lineKey(scope, line?.id)];
  if (!result) return;
  openDialog("线路测速详情", `<dl class="probe-detail">
    <div><dt>线路</dt><dd>${html(line.name)}</dd></div>
    <div><dt>状态</dt><dd>${html(result.status ? httpLabel(result) : "探活失败")}</dd></div>
    <div><dt>请求 URL</dt><dd><code>${html(result.requestUrl || "未发送")}</code></dd></div>
    <div><dt>发送模型</dt><dd><code>${html(result.model || "—")}</code></dd></div>
  </dl><div class="probe-excerpt"><strong>${result.status ? "上游响应（前 200 字）" : "探活错误"}</strong>
    <pre>${html(result.error || "上游未返回错误正文。")}</pre></div>`, null, "完成");
}

function queueRow(line, index, queue, expanded = false, sortable = expanded) {
  const focused = line.id === primaryId();
  const isActive = line.id === active()?.provider_id && overview()?.status.running;
  const ranked = index >= 0 && !focused;
  const failed = lineFailed(line.id);
  const state = focused ? "主线路" : isActive ? "接管中" : failed ? "异常" : ranked ? "备用待命" : "未加入队列";
  const mood = isActive ? "good" : failed ? "bad" : focused ? "warn" : "";
  const controls = [
    focused ? retryPrimary(line) : "",
    resetCircuit(line),
    expanded && line.balance ? action("查余额", "refresh-balance", line.id, { disabled: busy }) : "",
    sortable && ranked ? action("↑", "up", line.id, { disabled: busy || index === 0, title: "提高优先级" }) : "",
    sortable && ranked ? action("↓", "down", line.id, { disabled: busy || index === queue.length - 1, title: "降低优先级" }) : "",
    !focused ? action("设为主线", "primary", line.id, { disabled: busy }) : "",
    expanded && !focused ? action(ranked ? "移出队列" : "加入队列", "queue", line.id, { disabled: busy }) : "",
    expanded ? action(probeInProgress === line.id ? "测速中…" : "测速", "probe", line.id, { disabled: busy, className: probeInProgress === line.id ? "route-probing" : "" }) : "",
    expanded ? action("编辑", "edit-line", line.id, { disabled: busy || (isActive && scope !== "codex") }) : "",
    expanded ? action("删除", "delete-line", line.id, { disabled: busy || isActive }) : "",
  ].join("");
  return `<div class="queue-row ${isActive ? "in-use" : ""}">
    <span class="queue-rank">${ranked ? index + 1 : "—"}</span>
    <div class="queue-info">
      <div class="queue-title"><strong class="truncate" title="${attr(line.name)}">${html(line.name)}</strong>${circuitBadge(line) || pill(state, mood)}${balanceBadge(line)}</div>
      <div class="queue-summary">
        <small class="truncate" title="${attr(line.model)}">${html([ranked && `优先级 ${index + 1}`, formats[line.format], line.model, expanded && line.models?.length > 1 && `${line.models.length} 个模型`, expanded && line.endpoint].filter(Boolean).join(" · "))}</small>
        ${probeLabel(line)}
      </div>
    </div>
    <div class="cluster">${controls}</div>
  </div>`;
}

function primaryPanel(line, status) {
  const current = active();
  const showKey = line && reveal?.id === line.id && reveal.scope === scope;
  const latency = lineTraffic(scope, line?.id)?.metrics?.latency;
  const state = !status.running ? "等待启用" : !current ? "未接管"
    : circuitBadge(line) && current.provider_id === line?.id ? "熔断保护"
    : current.provider_id === line?.id ? "运行中" : "备用接管中";
  const stateTone = state === "运行中" ? "good" : ["备用接管中","熔断保护"].includes(state) ? "warn" : "";
  const exampleFormat = choices[scope].includes("openai_chat") ? "openai_chat" : choices[scope][0];
  const endpoint = line?.endpoint || (scope === "gemini" ? presets.gemini.endpoint : presets.deepseek.endpoint);
  const protocol = protocolLabel(scope, line?.format || exampleFormat);
  const compatiblePresets = Object.entries(presets).filter(([, preset]) => preset.formats[scope]);
  return `<section class="card primary-panel" aria-label="当前主线路" ${state === "运行中" ? "data-live" : ""}>
    <div class="section-head">
      ${sectionTitle("当前主线路", "routes")}
      <div class="cluster line-badges">
        ${probeLabel(line)}
        ${balanceBadge(line)}
        <span class="line-tag truncate ${line ? "" : "unset"}" title="${attr(line?.name)}">${line ? html(line.name) : "未配置主线路"}</span>
      </div>
    </div>
    ${circuitBadge(line) ? `<div class="cluster breaker-strip">
      <div class="cluster">${circuitBadge(line)}<small>连续失败 ${overview().circuits[line.id].failures ?? data.preferences.circuitFailures} 次${overview().circuits[line.id].lastStatus ? " · HTTP " + overview().circuits[line.id].lastStatus : ""} · ${overview().failover ? "自动故障转移已开启" : "自动故障转移未开启"}</small></div>
      <div class="cluster">${retryPrimary(line)}${resetCircuit(line)}</div>
    </div>` : ""}
    ${line?.model ? `<div class="primary-model truncate" title="${attr(line.model)}"><span>上游模型</span><code>${html(line.model)}</code></div>` : ""}
    <div class="credentials" data-placeholder="${!line}">
      <div class="credential">
        <span>Base URL</span><code class="truncate" title="${attr(endpoint)}">${html(endpoint)}</code>
        ${action("", "copy-url", line?.id, { icon: copiedId && copiedId === line?.id ? "check" : "copy", className: copiedId && copiedId === line?.id ? "icon-button copy-done" : "icon-button", title: "复制 Base URL", disabled: busy || !line })}
      </div>
      <div class="credential">
        <span>API Key</span><code class="truncate secret ${showKey ? "revealed" : ""}">${showKey ? html(reveal.key) : "••••••••••••••••"}</code>
        ${action("", "reveal", line?.id, { icon: showKey ? "eye-off" : "eye", title: showKey ? "隐藏 API Key" : "显示 API Key", className: "icon-button", disabled: busy || !line })}
      </div>
    </div>
    <div class="protocol-band ${line ? "" : "placeholder"}">
      ${icon("swap")}<span>协议转换</span><strong class="truncate" title="${attr(protocol)}">${html(protocol)}</strong>${line ? "" : "<small>示例</small>"}
    </div>
    <dl class="route-status" aria-label="主线路状态">
      <div><dt>最近耗时</dt><dd ${Number.isFinite(latency) ? `data-latency="${latency}"` : ""}>${Number.isFinite(latency) ? html(latency) + " ms" : "—"}</dd></div>
      <div><dt>吞吐量</dt><dd data-throughput>0.0 KB/s</dd></div>
      <div><dt>生成速率</dt><dd data-generation>—</dd></div>
      <div><dt title="首字延迟">TTFT</dt><dd data-ttft>—</dd></div>
      <div><dt>状态</dt><dd class="state ${stateTone}"><i></i>${html(state)}</dd></div>
    </dl>
    ${!line ? `<div class="route-setup ${needsLine === scope ? "attention" : ""}">
      <div class="setup-top">
        ${action("立即添加主线路", "new-line", "", { icon: "plus", className: "setup-action accent", disabled: busy })}
        ${needsLine === scope ? `<small role="status">为 ${html(apps[scope])} 配置后即可启用。</small>` : ""}
      </div>
      <div class="presets" aria-label="快速预设"><small>快速预设</small>
        ${compatiblePresets.map(([id, preset]) => action(preset.name, "preset", id, { disabled: busy })).join("")}
        ${action("自定义", "new-line", "", { disabled: busy })}
      </div>
    </div>` : ""}
    <div class="panel-actions">
      <div class="cluster">
        ${action("管理线路", "view-routes", "", { icon: "settings" })}
        ${action(probeInProgress && probeInProgress === line?.id ? "测速中…" : "测试延迟", "probe", line?.id, { icon: "pulse", disabled: busy || !line, className: probeInProgress && probeInProgress === line?.id ? "route-probing" : "" })}
      </div>
      <label class="switch toggle forward-toggle">
        <span>本机流量转发</span><span class="toggle-value">${status.running ? "ON" : "OFF"}</span>
        <input type="checkbox" role="switch" data-forward aria-label="本机流量转发" ${checked(status.running)} ${disabled(busy)}>
      </label>
    </div>
  </section>`;
}

function backupPanel(backups) {
  const enabled = overview().failover;
  const codes = statusCodes();
  const shortCodes = codes.includes(503) && codes.includes(429) ? "503/429" : codes.slice(0, 2).join("/");
  const hasMore = codes.length > 2;
  const policy = [...codes, ...(data.preferences.failoverTimeout ? ["超时"] : [])].join(" / ") || "网络错误";
  return `<section class="card backup-panel" aria-label="备用队列与健康检查">
    <div class="section-head">
      ${sectionTitle("备用队列与健康检查", "pulse")}
      ${action("", "probe-group", "", { icon: "pulse", className: "icon-button", title: "检查该客户端所有线路", disabled: busy || !lineData().length })}
    </div>
    <div class="failover-strip">
      <label class="switch toggle distinct-toggle" title="${attr(policy)}">
        <input type="checkbox" role="switch" data-failover ${checked(enabled)} ${disabled(busy)}>
        <span>${shortCodes ? html(shortCodes) + (hasMore ? " 等" : "") + " " : ""}自动故障转移</span>
      </label>
      ${pill(enabled ? "已开启" : "已关闭", enabled ? "good" : "")}
    </div>
    <div class="queue-list">
      ${backups.length
        ? backups.map((row, index) => queueRow(row, index, backups, false, sortingQueue)).join("")
        : [1, 2].map((index) => `<div class="queue-row queue-slot"><span class="queue-rank">${index}</span>
            <div><strong>优先级 ${index}</strong><small>备用线路待添加</small></div><span class="slot-dash" aria-hidden="true">—</span></div>`).join("")}
    </div>
    ${backups.length ? "" : `<p class="queue-hint">暂无备用线路。${enabled
      ? `添加后，主线路${shortCodes ? "返回 " + html(shortCodes) + (hasMore ? " 等状态码" : "") + " 时" : "出现网络错误时"}，将按优先级切换。`
      : "开启故障转移后，可按优先级接续请求。"}</p>`}
    <div class="cluster queue-actions panel-actions">
      ${action("添加备用线路", "new-backup", "", { icon: "plus", className: "accent", disabled: busy })}
      ${action(sortingQueue ? "完成排序" : "排序调整", "sort-queue", "", { icon: "sort", disabled: busy || backups.length < 2 })}
    </div>
  </section>`;
}

function dashboard() {
  const lines = lineData();
  const configuredPrimary = lines.find((line) => line.id === primaryId());
  const backups = queueIds().filter((id) => id !== primaryId())
    .map((id) => lines.find((line) => line.id === id)).filter(Boolean);
  const picked = data.clients.filter((row) => data.preferences.selected[row.id]).length;
  const viewing = label(data.clients.find((row) => row.id === scopeId));
  const today = logs.stats.filter((row) => row.app === scope).reduce((totals, row) => ({
    input: totals.input + row.input, cacheRead: totals.cacheRead + row.cacheRead, cacheCreation: totals.cacheCreation + row.cacheCreation,
  }), { input: 0, cacheRead: 0, cacheCreation: 0 });
  return `<section class="card client-panel">
      <div class="section-head">${sectionTitle("启用路由时接管的客户端", "clients")}
        <span class="client-count"><span class="truncate" title="${attr(viewing)}">当前查看 <b>${html(viewing)}</b></span>已选 ${picked} / ${data.clients.length}</span>
      </div>
      <div class="client-grid">${data.clients.map(clientTile).join("")}${action("添加新客户端", "new-client", "", { icon: "plus", className: "new-client", disabled: busy })}</div>
    </section>
    <div class="dash-columns">
      ${primaryPanel(configuredPrimary, overview().status)}
      ${backupPanel(backups)}
    </div>
    <section class="card log-card">
      <div class="section-head">${sectionTitle("实时路由与协议转换日志", "terminal")}<div class="cluster"><span class="pill good dashboard-cache"><i></i>今日缓存命中 ${html(cacheHit(today))}</span>${action("查看详情", "view-logs", "", { className: "quiet-action", icon: "logs" })}</div></div>
      <div class="terminal-shell">
        <div class="terminal-head">
          <span class="live-title"><i></i>实时日志 <small>Live Log</small></span>
          <div class="cluster">
            ${action("清除日志", "clear", "", { icon: "trash", className: "terminal-action", disabled: busy })}
            <label class="switch toggle log-toggle"><input type="checkbox" role="switch" data-auto-scroll checked>自动滚动</label>
          </div>
        </div>
        <div class="terminal live-rows" tabindex="0" aria-label="最近路由事件"></div>
      </div>
    </section>`;
}

function clientsView() {
  return data.clients.map((row) => `<section class="card client-detail">
    <div class="section-head"><div class="client-detail-title">${clientMark(row)}<h2>${html(label(row))}</h2></div>${clientStatus(row)}</div>
    <div class="paths">${row.paths.map((path) => `<code>${html(path)}</code>`).join("")}</div>
    <div class="cluster">
      ${action(row.protocol ? "编辑客户端" : "配置目录", "edit-client", row.id, { disabled: busy || row.attached })}
      ${action("接管差异预览", "preview", row.id, { disabled: busy })}
      ${action("还原配置", "restore-client", row.id, { disabled: busy || (!row.attached && !row.pendingRecovery) })}
      ${row.protocol ? action("删除客户端", "delete-client", row.id, { disabled: busy || row.attached }) : ""}
    </div></section>`).join("") + action("+ 添加新客户端", "new-client", "", { disabled: busy });
}

function routesView() {
  const split = data.splitRules?.[scope] || { enabled: false, rules: {} };
  const entries = Object.entries(split.rules);
  const names = new Map(lineData().map((line) => [line.id, line.name]));
  const queue = queueIds().filter((id) => id !== primaryId());
  const sorted = [...lineData()].sort((a, b) => {
    const rank = (line) => line.id === primaryId() ? -1 : queue.includes(line.id) ? queue.indexOf(line.id) : Infinity;
    return rank(a) - rank(b);
  });
  return `<section class="card route-split">
    <div class="section-head">${sectionTitle("按模型分流", "routes")}<div class="cluster">
      <label class="switch toggle"><input type="checkbox" role="switch" data-split ${checked(split.enabled)} ${disabled(busy)}>启用分流</label>
      ${action("编辑规则", "split-rules", "", { disabled: busy || !lineData().length })}
    </div></div>
    ${entries.length ? `<div class="split-summary">${entries.map(([model, id]) => `<span><code>${html(model)}</code><span aria-hidden="true">→</span><strong>${html(names.get(id) || "线路已移除")}</strong></span>`).join("")}</div>`
      : `<p class="muted">将 <code>*haiku*</code>、<code>*mini*</code> 或 <code>*flash*</code> 送往低价线路或本地模型。其余模型沿用主线路。</p>`}
  </section>
  <section class="card">
    <div class="section-head"><h2>${html(apps[scope])} 线路</h2><div class="cluster">
      <label class="switch toggle"><input type="checkbox" role="switch" data-failover ${checked(overview().failover)} ${disabled(busy)}>自动故障转移</label>
      ${action("从 CC Switch 导入", "cc-import", "", { icon: "import", disabled: busy })}
      ${action(probeInProgress === "*" ? "正在检查…" : "检查全部线路", "probe-group", "", { disabled: busy, className: probeInProgress === "*" ? "route-probing" : "" })}${action("+ 添加线路", "new-line", "", { className: "primary", disabled: busy })}
    </div></div>
    <div class="route-list">${sorted.length ? sorted.map((line) => queueRow(line, queue.indexOf(line.id), queue, true)).join("") : '<div class="empty">还没有上游线路。</div>'}</div>
  </section>`;
}

function logRows(rows) {
  return rows.map((row) => {
    const type = { attempt: "线路失败", failover: "故障转移", recovery: "主线恢复", split: "模型分流", split_fallback: "分流回退" }[row.event];
    const mapping = row.requestModel && row.model && row.requestModel !== row.model
      ? `<span class="log-model">${html(row.requestModel)} =&gt; ${html(row.model)}</span>` : "";
    const hit = row.cacheRead > 0 ? `<span class="log-cache">缓存命中 ${html(cacheHit(row))}</span>` : "";
    const charge = Number(row.cost) > 0 ? `<span class="log-cost">${html(usdLabel(row.cost))}</span>`
      : row.pricingKnown === false ? '<span class="log-cost">未定价</span>' : "";
    const tone = row.status >= 400 || row.status === 0 ? "bad"
      : row.status >= 200 && row.status < 300 ? "good" : "warn";
    const result = row.status === 0 ? "连接失败" : httpLabel(row);
    return `<div ${row.event==="request"?`role="button" tabindex="0" data-action="packet" data-id="${attr(row.eventId)}" title="查看请求与重放"`:""} class="log-line ${row.event === "failover" ? "log-switch" : ""}">
      <span class="log-time">[${html(timeLabel(row.time * 1000))}]</span>
      <span class="log-message">${type ? `<span class="log-event">${type}</span>` : ""}
      <span class="log-client">${html(apps[row.app] || row.app)}</span><span class="log-arrow"> → </span>
      <span class="log-protocol">[${html(protocolLabel(row.app, row.format))}]</span><span class="log-arrow"> → </span>
      ${html(row.name)}<span class="log-arrow"> → </span><span class="log-status ${tone}">${html(result)}</span>
      <span class="log-latency">(${html(row.latency)} ms)</span>${mapping}${hit}${charge}</span></div>`;
  }).join("");
}

function updateLiveLog(status, address) {
  const terminal = $("view").querySelector(".live-rows");
  const rows = logs.rows.slice(0, 20).reverse();
  const start = listeningSince || readyAt;
  const output = rows.length ? logRows(rows) : `<div class="log-line log-startup">
    <span class="log-time">[${html(timeLabel(start))}]</span>
    <span class="log-message"><span class="log-client">Zrouter Core</span> ${status.running
      ? `已监听 <span class="log-address">${html(address)}</span>，等待路由请求…`
      : `已就绪，等待启用路由 <span class="log-address">${html(address)}</span>`}</span>
    </div>`;
  if (output === lastLiveOutput && terminal.childElementCount) return;
  const updated = lastLiveOutput && lastLiveOutput !== output;
  lastLiveOutput = output;
  const position = terminal.scrollTop;
  terminal.innerHTML = output;
  if (updated) terminal.lastElementChild?.classList.add("log-new");
  terminal.scrollTop = autoScroll ? terminal.scrollHeight : position;
}

function terminal(rows) {
  return `<div class="terminal" tabindex="0" aria-label="请求日志">${rows.length
    ? logRows(rows) : '<p class="log-note">当前筛选条件下没有日志。</p>'}</div>`;
}

function usageTrend(days) {
  if (!days?.length) return "";
  const maxCost = Math.max(0.000001, ...days.map((day) => day.cost));
  const maxTokens = Math.max(1, ...days.map((day) => day.tokens));
  return `<figure class="usage-trend">
    <figcaption><strong>近 7 天趋势</strong><span><i></i>费用</span><span><i></i>Tokens</span></figcaption>
    <div class="trend-grid">
      ${days.map((day) => `<div class="trend-row">
        <time datetime="${attr(day.day)}">${html(day.day.slice(5))}</time>
        <meter class="trend-cost" min="0" max="${maxCost}" value="${day.cost}" aria-label="${attr(day.day)} 费用">${day.cost}</meter>
        <b>${html(usdLabel(day.cost))}</b>
        <meter class="trend-tokens" min="0" max="${maxTokens}" value="${day.tokens}" aria-label="${attr(day.day)} Tokens">${day.tokens}</meter>
        <b>${countLabel(day.tokens)}</b>
      </div>`).join("")}
    </div>
  </figure>`;
}

function qualityPanel(){
  const savings=logs.savings || {};
  const amount=key=>savings[key]==null?"暂无可比数据":`${savings[key]<0?"多花":"节省"} $${Math.abs(savings[key]).toFixed(5)} · ${savings[key+"Count"]} 次`;
  const groups=new Map();
  for(const row of logs.quality || []){
    const k=JSON.stringify([row.app,row.id]);
    if(!groups.has(k)) groups.set(k,Array(24).fill(null));
    groups.get(k)[23-row.hour]=row;
  }
  const lines=[...groups.values()].map(hours=>{
    const rows=hours.filter(Boolean), {app,id}=rows[0];
    const name=data.lines[app]?.find(l=>l.id===id)?.name||id;
    const sum=key=>rows.reduce((s,r)=>s+r[key],0);
    const n=sum("count"), percent=100*sum("ok")/n;
    const total=rows.reduce((s,r)=>s+r.ms*r.count,0);
    const last=hours[23], prev=last && n-last.count;
    const slower=prev>=3 && last.count>=3 && last.ms>2*(total-last.ms*last.count)/prev;
    const warning=n>=3 && percent<90?"成功率低于 90%":slower?"最近一小时耗时翻倍":"";
    const max=Math.max(1,...rows.map(r=>r.ms));
    return `<div class="quality-row"><div><strong>${html(apps[app])} · ${html(name)}</strong> ${warning?pill(warning,"warn"):""}
    <br><small>${percent.toFixed(1)}% 成功 · ${n} 次 · 平均 ${Math.round(total/n)} ms · 429 × ${sum("limited")} · 5xx × ${sum("errors")}</small></div>
    <div class="quality-bars">${hours.map((r,i)=>`<i title="${24-i}–${23-i} 小时前 · ${r?`${Math.round(r.ms)} ms · 成功 ${r.ok}/${r.count}`:"无请求"}" class="${!r?"idle":r.ok<r.count?"failed":"normal"}" data-height="${r?Math.max(8,100*r.ms/max):4}"></i>`).join("")}</div></div>`;
  });
  return `<div class="insights"><div class="cluster"><strong>缓存净额 · ${amount("cache")}</strong><strong>模型分流 · ${amount("split")}</strong></div>
  <small>按所选周期估算，缓存扣除写入溢价，分流按相同用量对比主线价格。仅计有用量和价格的新记录。</small>
  <h3>近 24 小时线路质量</h3><small>按最终请求统计，含全部状态码。右侧为每小时平均耗时，最右为最近一小时，琥珀色表示有失败。</small>
  ${lines.join("")||"<p>暂无请求样本</p>"}</div>`;
}

async function showPacket(id){
  const row=logs.rows.find(r=>r.eventId===id);
  if(!row)return;
  const args={id,app:row.app,provider:row.providerId};
  const packet=await invoke("z_packet",args);
  const routes=(data.lines[row.app]||[]).filter(l=>l.id!==row.providerId);
  const summary=`<p>${html(row.name)} · ${html(row.model || row.requestModel || "模型未知")} · ${html(httpLabel(row))} · 总耗时 ${row.latency} ms · TTFT ${row.firstTokenMs??"—"} ms</p>`;
  const hint = row.insufficientBalance ? "<p>上游返回余额不足，请检查该线路的账户余额或 API Key 可用额度。</p>" : "";
  if(!packet)return openDialog("请求详情",summary+hint+"<p>无可用报文。抓包可能已关闭，或报文已过期、超出大小限制。</p>",null,"完成");
  const pretty=s=>{try{return JSON.stringify(JSON.parse(s),null,2)}catch{return s}};
  openDialog("请求详情 · 已过滤常见凭据",summary+hint+`<small>POST ${html(packet.url)}</small>
    <button type="button" id="packet-copy">复制脱敏 cURL</button>
    ${["incoming","outgoing","response"].map((k,i)=>`<details ${i===0?"open":""}><summary>${["原始请求","转换后请求","上游响应"+(packet.truncated?"（已截断）":"")][i]}</summary><pre>${html(pretty(packet[k]))}</pre></details>`).join("")}
    <div class="fields"><label>重放到另一条线路<select id="packet-target"><option value="">请选择线路</option>${routes.map(l=>`<option value="${attr(l.id)}">${html(l.name)}</option>`).join("")}</select></label>
    <label>指定模型<input id="packet-model" list="packet-list" placeholder="输入或选择模型"><datalist id="packet-list"></datalist></label></div>
    <small>重放将向指定上游发送上方原始请求中的内容，可能包含私人代码并产生费用，请先核对。</small>
    <button class="primary" type="button" disabled id="packet-send">确认重放一次</button><pre aria-live="polite" id="packet-result"></pre>`,null,"完成","packet");
  const target=$("packet-target"),model=$("packet-model"),send=$("packet-send"),result=$("packet-result");
  const valid=()=>send.disabled=!target.value||!model.value.trim();
  target.onchange=()=>{
    const line=routes.find(l=>l.id===target.value);
    $("packet-list").innerHTML=[...new Set([line?.model,...(line?.models||[]).map(m=>m.model)])].filter(Boolean).map(m=>`<option value="${attr(m)}"></option>`).join("");
    model.value="";
    valid();
  };
  model.oninput=valid;
  $("packet-copy").onclick=async()=>{
    const quote=s=>"'"+s.replaceAll("'","'\\''")+"'";
    try{
      await navigator.clipboard.writeText(`curl -X POST --url ${quote(packet.url)} -H 'Content-Type: application/json' --data-raw ${quote(packet.outgoing)}`);
      result.textContent="已复制，未包含鉴权头";
    }catch{result.textContent="剪贴板不可用"}
  };
  send.onclick=async()=>{
    send.disabled=target.disabled=model.disabled=true;
    result.textContent="正在重放…";
    try{
      const reply=await invoke("z_replay",{...args,target:target.value,model:model.value.trim()});
      result.textContent=`HTTP ${reply.status}${reply.truncated?" · 已截断":""}\n${pretty(reply.text)}`;
    }catch(e){result.textContent=String(e)}
    finally{target.disabled=model.disabled=false;valid()}
  };
}

let captureLimit=200;
invoke("z_capture_limit",{limit:null}).then(n=>{if(Number.isInteger(n)) captureLimit=n}).catch(notice);
$("view").addEventListener("keydown",event=>{
  if(event.target.matches('[data-action="packet"]') && ["Enter"," "].includes(event.key)){event.preventDefault();event.target.click()}
});
$("view").addEventListener("change",async event=>{
  if(event.target.id!=="capture-limit")return;
  try{captureLimit=await invoke("z_capture_limit",{limit:Number(event.target.value)});toast("抓包设置已更新")}
  catch(error){event.target.value=captureLimit;notice(error)}
});

function logsView() {
  const totals = Object.fromEntries(["count", "success", "switches", "tokens", "input", "output", "cacheRead", "cacheCreation", "reasoning", "cost", "unpriced", "missingUsage"].map(
    (metric) => [metric, logs.stats.reduce((sum, row) => sum + (row[metric] || 0), 0)],
  ));
  const pct = (success, count) => count ? `${(success / count * 100).toFixed(1)}%` : "—";
  const ms = (latency, count) => count ? `${Math.round(latency)} ms` : "—";
  const providers = Object.entries(data.lines).filter(([app]) => !filters.app || app === filters.app).flatMap(([, lines]) => lines);
  const summary = [
    ["费用估算 · USD", usdLabel(totals.cost), "spend"],
    ["缓存命中率", cacheHit(totals), "hit"],
    ["Input", countLabel(totals.input)],
    ["Output", countLabel(totals.output)],
    ["Cache Read", countLabel(totals.cacheRead)],
    ["Cache Creation", countLabel(totals.cacheCreation)],
    ["Reasoning", countLabel(totals.reasoning)],
  ];
  return `<section class="card usage-card">
    <div class="section-head">${sectionTitle("Token 用量与费用", "logs")}<div class="cluster usage-filters">
      <select data-filter="days" aria-label="统计时间">
        <option value="1" ${selected(filters.days, 1)}>今日</option><option value="7" ${selected(filters.days, 7)}>近 7 天</option>
      </select>
      <select data-filter="provider" aria-label="按线路筛选"><option value="">所有线路</option>${providers.map((row) => `<option value="${attr(row.id)}" ${selected(filters.provider, row.id)}>${html(row.name)}</option>`).join("")}</select>
    </div></div>
    <div class="stats usage-stats">
      ${summary.map(([label, value, tone]) => `<div class="stat ${tone || ""}"><small>${label}</small><strong title="${attr(value)}" ${tone === "spend" ? `data-metric="cost" data-metric-value="${totals.cost}"` : ""}>${html(value)}</strong></div>`).join("")}
    </div>
    <div class="usage-caption">
      <span><span data-metric="count" data-metric-value="${totals.count}">${countLabel(totals.count)}</span> 次请求 · 成功率 ${pct(totals.success, totals.count)} · ${countLabel(totals.switches)} 次故障转移</span>
      <span>Input 为新输入，Output 含上游报告的 Reasoning。</span>
    </div>
    ${totals.unpriced || totals.missingUsage ? `<div class="usage-alert" role="status">
      ${totals.unpriced ? `${countLabel(totals.unpriced)} 条有用量但缺少单价，可在线路中补充费率。` : ""}
      ${totals.missingUsage ? `${countLabel(totals.missingUsage)} 条成功请求未提供可计量用量。` : ""}
    </div>` : ""}
    ${usageTrend(logs.trend)}
    ${qualityPanel()}
    ${logs.stats.length ? `<div class="table-wrap"><table class="usage-table"><thead><tr><th>客户端</th><th>线路</th><th>请求</th><th>成功率</th><th>平均延迟</th><th>转移</th><th>Tokens</th><th>缓存命中</th><th>费用</th></tr></thead>
      <tbody>${logs.stats.map((row) => `<tr><td>${html(apps[row.app] || row.app)}</td><td>${html(row.name)}</td><td>${countLabel(row.count)}</td><td>${pct(row.success, row.count)}</td><td>${ms(row.latency, row.count)}</td><td>${row.switches}</td><td>${countLabel(row.tokens)}</td><td>${cacheHit(row)}</td><td>${html(usdLabel(row.cost))}</td></tr>`).join("")}</tbody>
    </table></div>` : ""}
    </section>
    <section class="card"><div class="section-head"><h2>请求日志</h2><div class="cluster">${action("导出 CSV", "export", "", { disabled: busy })}${action("清空", "clear", "", { className: "danger", disabled: busy })}</div></div>
      <div class="cluster section-head">
        <input type="number" min="100" max="599" data-filter="status" aria-label="按 HTTP 状态码筛选" placeholder="HTTP 状态码" value="${filters.status || ""}">
        <label class="switch"><input type="checkbox" data-filter="events" ${checked(filters.events)}>显示路由事件</label>
      </div>
      ${terminal(logs.rows)}
      <div class="cluster"><small>第 ${filters.page + 1} 页</small>${action("上一页", "previous", "", { disabled: filters.page === 0 })}${action("下一页", "next", "", { disabled: logs.rows.length < 60 })}</div>
    </section>`;
}

function settingsView() {
  const prefs = data.preferences;
  const config = overview().config;
  return `<form id="settings-form" class="card settings-grid">
    <h2 class="full">监听与故障转移</h2>
    <label>监听地址<input name="address" value="${attr(config.listenAddress)}" required></label>
    <label>监听端口<input type="number" name="port" min="1024" max="65535" required value="${config.listenPort}"></label>
    <label>失败重试次数<input type="number" name="retries" min="0" max="20" required value="${prefs.retries}"></label>
    <label class="switch toggle full"><input name="singleLineBreaker" type="checkbox" role="switch" ${checked(prefs.singleLineBreaker !== false)}>关闭自动故障转移时仍启用熔断保护</label>
    <small class="muted full">取消勾选并保存后，未开启故障转移的客户端将直接重试指定线路，不再因连续失败而冷却。开启故障转移时始终保留熔断保护。</small>
    <label>连续失败熔断阈值<input type="number" name="circuitFailures" min="1" max="100" required value="${prefs.circuitFailures}"></label>
    <label>熔断冷却（秒）<input type="number" name="circuitCooldown" min="1" max="86400" required value="${prefs.circuitCooldown}"></label>
    <label>主线路探活间隔（秒）<input type="number" name="probeInterval" min="5" max="3600" required value="${prefs.probeInterval}"></label>
    <small class="muted full">主线冷却时按探活间隔发送轻量请求，成功后提前恢复。探活可能产生少量上游费用，手动重试不会重发原对话。</small>
    <label class="full">故障转移状态码<input name="failoverStatuses" value="${prefs.failoverStatuses.join(", ")}" placeholder="429, 500, 502, 503, 504"></label>
    <label class="switch toggle full"><input name="failoverTimeout" type="checkbox" role="switch" ${checked(prefs.failoverTimeout)}>请求超时触发故障转移</label>
    <label class="full">请求抓包 · 仅保留在内存中（可能含代码和对话）<select id="capture-limit">${[0,20,50,100,200].map(n=>`<option value="${n}" ${selected(captureLimit,n)}>${n?"最近 "+n+" 条":"关闭并清空"}</option>`).join("")}</select></label>
    <h2 class="full">安全限额保护</h2>
    <label>单日消费上限（USD）<input type="number" name="dailyUsd" min="0.000001" max="1000000" step="0.000001" placeholder="留空关闭" value="${attr(data.budget?.limits.dailyUsd)}"></label>
    <label>每 60 秒请求上限<input type="number" name="requestsPerMinute" min="1" max="100000" placeholder="留空关闭" value="${attr(data.budget?.limits.requestsPerMinute)}"></label>
    <div class="full safety-readout">
      ${pill(data.budget?.blocked ? "转发保护已触发" : "今日已核算 " + usdLabel(data.budget?.spentUsd), data.budget?.blocked ? "warn" : "good")}
      <small>近 60 秒 ${countLabel(data.budget?.requestsLastMinute)} 次。费用按上游已报告且有价格的用量累计，当地午夜重置。</small>
      ${action("发送测试通知", "test-notification", "", { icon: "pulse", disabled: busy })}
    </div>
    <h2 class="full">桌面与后台</h2>
    <label class="switch toggle"><input name="tray" type="checkbox" role="switch" ${checked(prefs.tray)}>关闭主窗口后在后台运行</label>
    <label>托盘状态摘要<select name="trayStatus">
      ${Object.entries({off:"关闭",line:"显示当前线路简名",cost:"显示今日估算费用"}).map(([value,text]) => `<option value="${value}" ${selected(value,prefs.trayStatus || "off")}>${text}</option>`).join("")}
    </select></label>
    <label class="switch toggle"><input name="login" type="checkbox" role="switch" ${checked(prefs.login)}>登录时打开 Zrouter</label>
    <div class="actions full"><button class="primary" type="submit" ${disabled(busy)}>保存设置</button></div>
  </form>
  <section class="card">
    <div class="section-head">${sectionTitle("迁移与配置备份", "import")}</div>
    <div class="cluster">
      ${action("从 CC Switch 导入", "cc-import", "", { disabled: busy })}
      ${action("导出 Zrouter 配置", "config-export", "", { disabled: busy })}
      ${action("导入 Zrouter 配置", "config-import", "", { disabled: busy })}
    </div>
  </section>
  <section class="card companion-settings" id="companion-settings-panel" tabindex="-1">
    <div class="section-head">${sectionTitle("外观与伴随形象", "theme")}</div>
    <label>主题 <select id="appearance-theme">
      <option value="light" ${selected("light", appearance.preferences().theme)}>浅色</option>
      <option value="dark" ${selected("dark", appearance.preferences().theme)}>深蓝暗夜</option>
      <option value="system" ${selected("system", appearance.preferences().theme)}>跟随系统</option>
    </select></label>
    <label class="switch toggle"><input id="appearance-reduced" type="checkbox" role="switch" ${checked(appearance.preferences().reduced)}>减少动态效果</label>
    <div class="segmented" id="media-profiles" role="group" aria-label="伴随形象主题">
      <span class="segment-indicator" aria-hidden="true"></span>
      <div class="segment-items">
        <button type="button" data-media-profile="light">浅色素材</button>
        <button type="button" data-media-profile="dark">深蓝暗夜素材</button>
      </div>
    </div>
    <p id="companion-source" class="muted companion-summary" role="status"></p>
    <div class="cluster appearance-options">
      <label class="switch toggle"><input id="companion-blend" type="checkbox" role="switch" data-media-option="blend"><span id="companion-blend-label">白底融合</span></label>
      <label class="switch toggle"><input id="companion-muted" type="checkbox" role="switch" data-media-option="muted">静音</label>
      <label class="switch toggle"><input id="companion-looping" type="checkbox" role="switch" data-media-option="looping">循环播放</label>
    </div>
    <div class="cluster">
      <button type="button" data-companion-kind="video">导入视频</button>
      <button type="button" data-companion-kind="image">导入 PNG 立绘</button>
      <button type="button" id="companion-reset">移除已导入素材</button>
    </div>
  </section>`;
}

function openDialog(title, fields, submit, text = "保存", layout = "") {
  $("dialog").dataset.layout = layout;
  $("dialog-title").textContent = title;
  $("dialog-fields").innerHTML = fields;
  $("dialog-error").hidden = true;
  $("submit-dialog").textContent = text;
  $("cancel-dialog").hidden = !submit;
  dialogSubmit = submit;
  if (!$("dialog").open) {
    $("dialog").showModal();
    playMotion($("dialog"), [{ opacity: 0, transform: "translateY(12px) scale(.948)" }, { opacity: 1, transform: "none" }], 315, dynamics.spring);
  } else enter($("dialog-fields"));
}

async function closeDialog() {
  const dialog = $("dialog");
  if (!dialog.open || closingDialog) return;
  closingDialog = true;
  const animation = playMotion(dialog, [{ opacity: 1, transform: "none" }, { opacity: 0, transform: "translateY(5px) scale(.988)" }], 145);
  if (animation) await Promise.race([animation.finished.catch(() => {}), new Promise((resolve) => setTimeout(resolve, 200))]);
  dialog.close();
  $("dialog-fields").replaceChildren();
  dialogSubmit = null;
  closingDialog = false;
}

function openCcImport() {
  openDialog("从 CC Switch 导入", `<p class="muted">从本机读取线路，预览后勾选要导入的项目。</p>
    <div class="migration-options"><button type="button" data-migration-source="auto">自动读取 ~/.cc-switch</button>
    <button type="button" data-migration-source="directory">选择目录…</button>
    <button type="button" data-migration-source="file">选择数据库或 JSON…</button></div>`, null, "完成");
}

async function previewImport(source) {
  try {
    const preview = await invoke("z_migration_preview", { source });
    if (!preview) return;
    const isBackup = source === "backup";
    const rows = preview.rows.map((row) => `<label>
      <input type="checkbox" name="route" value="${row.index}" checked>
      <strong>[${html(apps[row.app] || row.app)}] ${html(row.name)} · ${html(formats[row.format] || row.format)}</strong>
      <small>${html(row.endpoint)} · ${html(row.model || "默认模型待配置")} · ${row.models} 个模型 · ${row.hasKey ? "已包含凭据" : "未包含凭据"}</small>
    </label>`).join("");
    const skipped = preview.skipped.map((row) => `<li>[${html(apps[row.app] || row.app)}] ${html(row.name)} · ${html(row.reason)}</li>`).join("");
    const overwrite = isBackup && !preview.redacted;
    openDialog(isBackup ? "预览 Zrouter 配置备份" : "预览 CC Switch 线路", `
      <p class="muted">${preview.rows.length} 条线路。${preview.redacted ? "这是脱敏模板，导入后可为新线路补填 API Key。" : ""}</p>
      ${rows ? '<div class="migration-list">' + rows + '</div>' : '<p class="muted">未找到可导入的线路。</p>'}
      ${skipped ? '<details><summary>查看跳过的线路</summary><ul>' + skipped + '</ul></details>' : ""}
      ${rows || overwrite ? `<label>导入方式<select name="strategy">
        <option value="skip">合并 · 跳过同名线路</option><option value="rename">合并 · 自动重命名</option>
        ${overwrite ? '<option value="replace">覆盖恢复 · 替换现有线路及路由设置</option>' : ""}
      </select></label>${overwrite ? '<label class="switch migration-options" id="confirm-overwrite" hidden><input type="checkbox" name="confirm">确认覆盖全部线路及设置</label>' : ""}` : ""}
    `, rows || overwrite ? async (form) => {
      const strategy = form.get("strategy");
      const selection = form.getAll("route").map(Number);
      if (strategy !== "replace" && !selection.length) throw new Error("请至少勾选一条线路。");
      if (strategy === "replace" && !form.has("confirm")) throw new Error("请确认覆盖恢复。");
      const result = await invoke("z_migration_import", { token: preview.token, selection, strategy });
      toast(`已导入 ${result.imported} 条线路${result.skipped ? "，跳过 " + result.skipped + " 条同名线路" : ""}。`);
    } : null, rows || overwrite ? "确认导入" : "完成");
  } catch (error) { notice(routingErrorText(error)); }
}

function exportConfig() {
  openDialog("导出 Zrouter 配置", `<label>备份内容<select name="mode">
    <option value="redacted">脱敏模板 · 隐藏所有 API Key</option>
    <option value="full">完整配置 · 含明文 API Key</option>
    </select></label><p class="muted">完整备份请保存在私有目录。</p>`, async (form) => {
      const saved = await invoke("z_config_export", { redacted: form.get("mode") !== "full" });
      if (saved) toast("已导出配置备份。");
    }, "选择保存位置");
}

function confirmDialog(title, message, button, task) {
  openDialog(title, `<p>${html(message)}</p>`, task, button);
}

function ruleRow(kind, from = "", to = "") {
  const target = kind === "split"
    ? `<select name="splitTo" aria-label="目标线路"><option value="">选择目标线路</option>
      ${lineData().map((line) => `<option value="${attr(line.id)}" ${selected(to, line.id)}>${html(line.name)}</option>`).join("")}</select>`
    : `<input name="mapTo" maxlength="256" spellcheck="false" value="${attr(to)}" placeholder="deepseek-chat 或 @default" aria-label="上游模型">`;
  return `<div class="rule-row" data-rule-row>
    <input name="${kind}From" maxlength="256" spellcheck="false" value="${attr(from)}" placeholder="${kind === "split" ? "*mini*" : "claude-3-5-haiku*"}" aria-label="匹配请求模型">
    <span aria-hidden="true">→</span>
    ${target}
    <button type="button" data-rule-remove aria-label="移除规则" title="移除规则">×</button>
  </div>`;
}

function ruleTable(kind, rules) {
  const entries = Object.entries(rules || {});
  return `<div data-rule-list="${kind}">${(entries.length ? entries : [["", ""]]).map(([from, to]) => ruleRow(kind, from, to)).join("")}</div>
    <button type="button" class="quiet-action" data-rule-add="${kind}">＋ 添加规则</button>`;
}

function readRules(form, kind) {
  const patterns = form.getAll(kind + "From");
  const targets = form.getAll(kind + "To");
  const entries = new Map();
  for (const [index, pattern] of patterns.entries()) {
    const from = pattern.trim(), to = targets[index].trim();
    if (!from && !to) continue;
    if (!from || !to) throw new Error("请为每条规则填写匹配模型和目标。");
    if (entries.has(from)) throw new Error(`同一个模型模式只能填写一次：${from}`);
    entries.set(from, to);
  }
  return Object.fromEntries(entries);
}

function openSplit() {
  const app = scope;
  const split = data.splitRules?.[app] || { enabled: false, rules: {} };
  openDialog(`${apps[app]} 分流规则`, `<div class="fields">
    <label class="switch toggle full"><input type="checkbox" role="switch" name="enabled" ${checked(split.enabled)}>启用分流</label>
    <p class="muted full">用 <code>*</code> 匹配任意片段。精确匹配优先，通配规则按匹配文字长度排序。分流线路异常时，已开启的故障转移会接续到常规队列。</p>
    <fieldset class="line-options full"><legend>请求模型 → 线路</legend>${ruleTable("split", split.rules)}</fieldset>
  </div>`, (form) => invoke("z_split", { app, rules: { enabled: form.has("enabled"), rules: readRules(form, "split") } }));
}

function lineRates(pricing) {
  const priceFields = [["input", "Input"], ["output", "Output"], ["cacheRead", "Cache Read"],
    ["cacheCreation", "Cache Creation"], ["reasoning", "Reasoning（可选）"]];
  return `<details class="line-options full" ${pricing ? "open" : ""}>
    <summary>Token 计价</summary>
    <label class="switch"><input type="checkbox" name="customPricing" ${checked(pricing)}>使用线路自定义单价</label>
    <div class="fields price-fields" data-custom-pricing ${pricing ? "" : "hidden"}>
      ${priceFields.map(([name, label]) => `<label>${label}<input name="${name}" type="number" min="0" step="any" max="1000000" value="${attr(pricing?.[name])}" placeholder="${name === "reasoning" ? "按 Output 计" : "每百万 Token"}"></label>`).join("")}
      <label>汇率（1 报价单位 = USD）<input name="usdRate" type="number" min="0.0000000001" step="any" value="${attr(pricing?.usdRate || "1")}"></label>
      <small class="full muted">本地免费线路可将单价设为 0。关闭自定义后使用内置 USD 参考价。</small>
    </div>
  </details>`;
}

function balanceFields(balance) {
  const kind = balance?.kind || "";
  return `<details class="line-options full" ${kind ? "open" : ""}>
    <summary>余额与低额提醒</summary>
    <label>余额来源<select name="balanceKind"><option value="">关闭</option>
      <option value="one_api" ${selected(kind, "one_api")}>OneAPI / NewAPI 兼容计费</option>
      <option value="new_api" ${selected(kind, "new_api")}>NewAPI 原生令牌额度</option>
      <option value="custom" ${selected(kind, "custom")}>自定义同源路径</option></select></label>
    <div class="fields balance-fields" data-balance-settings ${kind ? "" : "hidden"}>
      <label data-balance-unit ${kind === "new_api" ? "hidden" : ""}>显示单位<input name="currency" maxlength="10" value="${attr(balance?.currency || "USD")}" placeholder="USD"></label>
      <label>低余额阈值<input name="low" type="number" min="0" step="any" value="${attr(balance?.low || "1")}"></label>
      <label>轮询间隔（秒）<input name="seconds" type="number" min="15" max="86400" value="${attr(balance?.seconds || "120")}"></label>
      <small class="muted">沿用本线路的 API Key。NewAPI 原生模式以 USD 显示令牌额度。</small>
    </div>
    <div class="fields balance-fields" data-balance-custom ${kind === "custom" ? "" : "hidden"}>
      <label>查询路径<input name="path" placeholder="/api/balance" value="${attr(balance?.path)}"></label>
      <label>JSON Pointer<input name="pointer" placeholder="/data/balance" value="${attr(balance?.pointer)}"></label>
      <label>额度换算除数<input name="unitsPerDisplay" type="number" min="0.0000000001" step="any" value="${attr(balance?.unitsPerDisplay || "1")}"></label>
    </div>
  </details>`;
}

function openLine(line, backup = false, template) {
  const app = scope;
  const format = line?.format || template?.formats[app] || choices[app][0];
  let readModels;
  openDialog(line ? "编辑线路" : backup ? "添加备用线路" : primaryId() ? "添加线路" : "添加主线路", `<div class="fields">
    <label>供应商名称<input name="name" required maxlength="100" value="${attr(line?.name || template?.name)}"></label>
    <label>上游协议<select name="format">${choices[app].map((value) => `<option value="${value}" ${selected(value, format)}>${formats[value]}</option>`).join("")}</select></label>
    <label class="full">Base URL<input type="url" name="endpoint" required placeholder="https://api.example.com/v1" value="${attr(line?.endpoint || template?.endpoint)}"></label>
    <label>API Key<input type="password" name="key" autocomplete="off" placeholder="${line ? "留空沿用已有密钥" : "回环端点可留空"}"></label>
    <label>Anthropic 鉴权<select name="auth"><option value="key">API Key</option><option value="bearer" ${selected("bearer", line?.auth)}>Bearer Token</option></select></label>
    <label>超时（秒）<input name="timeout" type="number" min="1" max="900" placeholder="使用内核默认值" value="${attr(line?.timeout)}"></label>
    <label>优先级排序值<input name="priority" type="number" min="0" max="999999" placeholder="自动排在末尾" value="${attr(line?.priority)}"></label>
    ${routeModels.layout(app)}
    <fieldset class="line-options full"><legend>模型映射</legend>
      <small class="muted">精确模型优先于通配符。<code>*</code> → <code>@default</code> 使用上方默认模型。</small>
      ${ruleTable("map", line?.mappings)}
    </fieldset>
    ${lineRates(line?.pricing)}
    ${balanceFields(line?.balance)}
  </div>`, async (form) => {
    const row = Object.fromEntries(form);
    const { name, format, endpoint, auth, key, timeout, priority } = row;
    const { model, models } = readModels();
    const pricing = form.has("customPricing") ? {
      input: row.input, output: row.output, cacheRead: row.cacheRead, cacheCreation: row.cacheCreation, reasoning: row.reasoning || null, usdRate: row.usdRate,
    } : null;
    const balance = row.balanceKind ? {
      kind: row.balanceKind, path: row.path.trim(), pointer: row.pointer.trim(),
      currency: row.balanceKind === "new_api" ? "USD" : row.currency.trim(),
      unitsPerDisplay: row.unitsPerDisplay, low: row.low, seconds: Number(row.seconds),
    } : null;
    await invoke("route_save_line", { app, line: {
      id: line?.id || null, name, format, endpoint, auth, key, model, models,
      timeout: timeout ? Number(timeout) : null, priority: priority !== "" ? Number(priority) : null,
      backup, mappings: readRules(form, "map"), pricing, balance,
    } });
    if (line) delete probes[line.id];
    concealKey();
  }, "保存", "line");
  readModels = routeModels.mount($("dialog-fields").querySelector("[data-route-models]"), app, line);
}

function openClient(row) {
  if (row && !row.protocol) {
    openDialog(`${label(row)} 配置目录`, `<div class="fields"><label class="full">配置目录的绝对路径<input name="path" value="${attr(row.overridePath)}" placeholder="留空使用默认目录"></label></div>`,
      (form) => invoke("z_client_dir", { app: row.id, path: form.get("path") }));
    return;
  }
  openDialog(row ? "编辑客户端" : "添加自定义客户端", `<div class="fields">
    <label>客户端名称<input name="name" value="${attr(row?.name)}" required></label>
    <label>客户端协议<select name="protocol">${Object.entries(wire).map(([app, title]) => `<option value="${app}" ${selected(app, row?.protocol)}>${title}${app === "codex" ? " / Chat" : ""}</option>`).join("")}</select></label>
    <label class="full">已有 JSON 配置绝对路径<input name="path" value="${attr(row?.path)}" required></label>
    <label class="full">Base URL 字段的 JSON Pointer<input name="field" placeholder="/env/BASE_URL" value="${attr(row?.field)}" required></label>
  </div>`, (form) => invoke("z_save_client", { row: { id: row?.id || null, ...Object.fromEntries(form) } }));
}

function concealKey() {
  clearTimeout(revealTimer);
  reveal = null;
}

async function probeLines(app, id, mascot = false) {
  probeInProgress = id || "*";
  render();
  if (mascot) toast("正在检查线路…");
  try {
    const results = await invoke("z_probe", { app, id });
    const rows = Object.values(results);
    const passed = rows.filter((row) => row.outcome !== "failed").length;
    if (mascot) toast(rows.length ? `检查完成，${passed} / ${rows.length} 条线路响应正常。` : "请先添加线路。");
    else if (!rows.length) notice("请先添加线路。");
  } finally {
    probeInProgress = null;
  }
}

function exportLogs() {
  return invoke("z_logs", { filters: { ...filters, export: true } }).then(({ rows }) => {
    const csvField = (field) => {
      let cell = String(field ?? "");
      if (/^[=+\-@\t\r]/.test(cell)) cell = "'" + cell;
      return '"' + cell.replace(/"/g, '""') + '"';
    };
    const lines = [["时间", "客户端", "协议", "线路", "事件", "HTTP", "延迟 (ms)", "原模型", "实际模型",
      "Input", "Output", "Cache Read", "Cache Creation", "Reasoning", "缓存命中率", "费用 (USD)", "已定价"],
      ...rows.map((row) => [new Date(row.time * 1000).toISOString(), apps[row.app] || row.app,
        protocolLabel(row.app, row.format), row.name, row.event, row.status, row.latency, row.requestModel, row.model,
        row.input, row.output, row.cacheRead, row.cacheCreation, row.reasoning, cacheHit(row), row.cost,
        row.pricingKnown == null ? "" : row.pricingKnown ? "是" : "否"])];
    const content = "\uFEFF" + lines.map((row) => row.map(csvField).join(",")).join("\r\n");
    return invoke("z_export_csv", { content }).then((path) => {
      if (path) notice(`已导出到 ${path}`);
    });
  });
}

$("scope-items").addEventListener("click", (event) => {
  const button = event.target.closest("[data-scope-id]");
  if (!button) return;
  const id = button.dataset.scopeId;
  if (id) {
    selectScope(id);
    try { localStorage.setItem(scopeKey, scopeId); } catch {}
  }
  if (view === "logs" && (filters.app !== (id ? scope : "") || filters.provider || filters.page)) {
    filters = { ...filters, app: id ? scope : "", provider: "", page: 0 };
    refresh().catch(notice);
  }
  render();
  button.scrollIntoView?.({ behavior: "instant", block: "nearest", inline: "nearest" });
});
window.addEventListener("resize", () => {
  companion.refreshSettings();
  dynamics.moveIndicator(document.querySelector(".auth-tabs"));
});
function renderAppearance() {
  const { theme, reduced } = appearance.preferences();
  for (const option of $("theme-control").children) {
    option.setAttribute("aria-pressed", String(option.dataset.themeChoice === theme));
  }
  if ($("appearance-theme")) $("appearance-theme").value = theme;
  if ($("appearance-reduced")) $("appearance-reduced").checked = reduced;
}
for (const option of $("theme-control").children) {
  option.addEventListener("click", () => appearance.save({ theme: option.dataset.themeChoice }));
}
window.addEventListener("zrouter-appearance", renderAppearance);
renderAppearance();
document.querySelectorAll("nav [data-view]").forEach((button) => button.addEventListener("click", () => setView(button.dataset.view)));
$("enable").addEventListener("click", startRouting);
$("disconnect").addEventListener("click", () => change(() => invoke("route_stop")));
$("dismiss-notice").addEventListener("click", () => notice(""));
$("mascot-check").addEventListener("click", () => change(() => probeLines(null, null, true)));
for (const id of ["close-dialog", "cancel-dialog"]) {
  $(id).addEventListener("click", () => { if (!busy) closeDialog(); });
}
$("dialog").addEventListener("cancel", (event) => { event.preventDefault(); if (!busy) closeDialog(); });
$("dialog-fields").addEventListener("click", (event) => {
  const source = event.target.closest("[data-migration-source]");
  if (source) {
    const choices = Array.from($("dialog-fields").querySelectorAll("[data-migration-source]"));
    choices.forEach((button) => { button.disabled = true; });
    previewImport(source.dataset.migrationSource).finally(() => { choices.forEach((button) => { button.disabled = false; }); });
    return;
  }
  const add = event.target.closest("[data-rule-add]");
  if (add) {
    const kind = add.dataset.ruleAdd;
    const list = $("dialog-fields").querySelector(`[data-rule-list="${kind}"]`);
    if (list.childElementCount >= 100) {
      $("dialog-error").hidden = false;
      $("dialog-error").textContent = "每组最多 100 条规则。";
      return;
    }
    list.insertAdjacentHTML("beforeend", ruleRow(kind));
    list.lastElementChild.querySelector("input").focus();
  }
  const remove = event.target.closest("[data-rule-remove]");
  if (remove) remove.closest("[data-rule-row]").remove();
});
$("dialog-fields").addEventListener("change", (event) => {
  if (event.target.name === "strategy") {
    const confirmation = $("confirm-overwrite");
    if (confirmation) confirmation.hidden = event.target.value !== "replace";
  }
  if (event.target.name === "customPricing") {
    $("dialog-fields").querySelector("[data-custom-pricing]").hidden = !event.target.checked;
  }
  if (event.target.name === "balanceKind") {
    $("dialog-fields").querySelector("[data-balance-settings]").hidden = !event.target.value;
    $("dialog-fields").querySelector("[data-balance-custom]").hidden = event.target.value !== "custom";
    $("dialog-fields").querySelector("[data-balance-unit]").hidden = event.target.value === "new_api";
  }
});
$("dialog-form").addEventListener("submit", (event) => {
  event.preventDefault();
  if (closingDialog || busy) return;
  if (dialogSubmit) {
    const form = new FormData(event.currentTarget);
    change(() => dialogSubmit(form), true);
  } else closeDialog();
});

$("view").addEventListener("submit", (event) => {
  if (event.target.id !== "settings-form") return;
  event.preventDefault();
  const form = event.target;
  const values = Object.fromEntries(new FormData(form));
  values.budget = { dailyUsd: values.dailyUsd || null, requestsPerMinute: values.requestsPerMinute ? Number(values.requestsPerMinute) : null };
  delete values.dailyUsd;
  delete values.requestsPerMinute;
  for (const key of ["retries", "probeInterval", "port", "circuitFailures", "circuitCooldown"]) values[key] = Number(values[key]);
  for (const key of ["tray", "login", "failoverTimeout", "singleLineBreaker"]) values[key] = Boolean(values[key]);
  const statuses = values.failoverStatuses.trim();
  if (statuses && !/^\d{3}(?:[\s,，]+\d{3})*$/.test(statuses)) {
    notice("请填写逗号分隔的三位数 HTTP 状态码。");
    return;
  }
  values.failoverStatuses = statuses ? statuses.split(/[\s,，]+/).map(Number) : [];
  document.activeElement?.blur();
  change(() => invoke("z_settings", { values }));
});

$("view").addEventListener("change", (event) => {
  const input = event.target;
  if (input.id === "appearance-reduced") appearance.save({ reduced: input.checked });
  if (input.id === "appearance-theme") appearance.save({ theme: input.value });
  if (input.dataset.mediaOption) companion.setOption(input.dataset.mediaOption, input.checked);
  if ("select" in input.dataset) change(() => invoke("z_select", { id: input.dataset.select, selected: input.checked }));
  if ("forward" in input.dataset) {
    if (input.checked) startRouting();
    else change(() => invoke("route_stop"));
  }
  if ("autoScroll" in input.dataset) {
    autoScroll = input.checked;
    const terminal = $("view").querySelector(".live-rows");
    if (autoScroll) terminal.scrollTop = terminal.scrollHeight;
  }
  if ("split" in input.dataset) {
    const app = scope;
    change(() => invoke("z_split", { app, rules: { rules: data.splitRules?.[app]?.rules || {}, enabled: input.checked } }));
  }
  if ("failover" in input.dataset) change(() => invoke("z_toggle_failover", { app: scope, enabled: input.checked }));
  if (input.dataset.filter) {
    const name = input.dataset.filter;
    filters[name] = input.type === "checkbox" ? input.checked
      : input.type === "number" || name === "days" ? Number(input.value) : input.value;
    if (name === "app") filters.provider = "";
    filters.page = 0;
    refresh().catch(notice);
  }
});

$("view").addEventListener("click", (event) => {
  const mediaProfile = event.target.closest("[data-media-profile]");
  if (mediaProfile) {
    companion.selectProfile(mediaProfile.dataset.mediaProfile);
    return;
  }
  const mediaButton = event.target.closest("[data-companion-kind]");
  if (mediaButton) {
    companion.importMedia(mediaButton.dataset.companionKind);
    return;
  }
  if (event.target.closest("#companion-reset")) {
    companion.reset();
    return;
  }
  const button = event.target.closest("[data-action]");
  if (!button || busy) return;
  const { action: name, id } = button.dataset;
  const app = scope;
  const line = lineData().find((row) => row.id === id);
  const clientRow = data.clients.find((row) => row.id === id);
  const queue = queueIds().filter((value) => value !== primaryId());
  const previous = queue.indexOf(id);
  switch (name) {
    case "packet": showPacket(id).catch(notice); break;
    case "resume-takeover": change(() => invoke("z_resume_takeover")); break;
    case "recover-takeover": change(() => invoke("route_stop")); break;
    case "cc-import": openCcImport(); break;
    case "config-export": exportConfig(); break;
    case "config-import": previewImport("backup"); break;
    case "sort-queue": sortingQueue = !sortingQueue; render(); break;
    case "view-routes": setView("routes"); break;
    case "view-logs": setView("logs"); break;
    case "split-rules": openSplit(); break;
    case "retry-primary":
      change(async () => {
        const result = await invoke("z_retry_primary", { app, id });
        if (result.outcome === "healthy") toast(`${line.name} 已恢复，回到客户端继续即可。`);
        else notice(`${line.name} 重试失败 · ${result.status ? httpLabel(result) : result.error || "无法连接"}。未切换线路。`);
      });
      break;
    case "reset-breaker":
      change(async () => {
        await invoke("z_reset_breaker", { app, id });
        delete probes[lineKey(app, id)];
      });
      break;
    case "refresh-balance": change(() => invoke("z_refresh_balance", { app, id })); break;
    case "new-line": openLine(); break;
    case "preset": openLine(null, false, presets[id]); break;
    case "new-backup": openLine(null, true); break;
    case "edit-line": openLine(line); break;
    case "new-client": openClient(); break;
    case "edit-client": openClient(clientRow); break;
    case "delete-line":
      confirmDialog("删除线路", `将删除「${line.name}」和它的 API Key。`, "删除", () => invoke("z_delete_line", { app, id })); break;
    case "delete-client":
      confirmDialog("删除客户端", `将移除「${label(clientRow)}」的接入记录。`, "删除", () => invoke("z_delete_client", { id })); break;
    case "restore-client": change(() => invoke("z_restore_client", { id })); break;
    case "preview":
      change(async () => {
        const diff = await invoke("z_preview", { id });
        openDialog("接管差异预览", `<pre>${html(diff)}</pre>`, null, "完成");
      });
      break;
    case "copy-url":
      change(async () => {
        await invoke("z_copy_url", { app, id });
        copiedId = id;
        toast("已复制 Base URL。");
        setTimeout(() => { if (copiedId === id) { copiedId = null; render(); } }, 1500);
      }); break;
    case "reveal":
      if (reveal?.id === id) { concealKey(); render(); break; }
      change(async () => {
        const key = await invoke("z_key", { app, id });
        if (app !== scope || view !== "dashboard") return;
        reveal = { id, scope: app, key };
        revealTimer = setTimeout(() => { concealKey(); render(); }, 15000);
      });
      break;
    case "probe": change(() => probeLines(app, id)); break;
    case "probe-detail": showProbeDetail(line); break;
    case "probe-group": change(() => probeLines(app, null)); break;
    case "primary": change(() => invoke("z_set_primary", { app, id })); break;
    case "queue":
      change(() => invoke(previous >= 0 ? "remove_from_failover_queue" : "add_to_failover_queue", { appType: app, providerId: id })); break;
    case "up":
    case "down": {
      const next = previous + (name === "up" ? -1 : 1);
      if (previous < 0 || next < 0 || next >= queue.length) break;
      [queue[previous], queue[next]] = [queue[next], queue[previous]];
      const updates = queue.map((lineId, sortIndex) => ({ id: lineId, sortIndex }));
      change(() => invoke("update_providers_sort_order", { app, updates }));
      break;
    }
    case "export": change(exportLogs); break;
    case "test-notification":
      change(async () => {
        const route = await invoke("z_test_notification");
        notice(route === "appleScript" ? "已通过 AppleScript 提交测试通知，请查看通知中心。" : "已提交测试通知，请查看系统通知中心。");
      });
      break;
    case "clear":
      confirmDialog("清空日志", "将清空路由日志和用量统计。当天已核算的限额费用会继续累计。", "清空", () => invoke("z_clear_logs")); break;
    case "previous": filters.page -= 1; refresh().catch(notice); break;
    case "next": filters.page += 1; refresh().catch(notice); break;
  }
});

window.addEventListener("blur", () => { concealKey(); render(); });
render();
refresh().catch(notice);
if (window.__TAURI__) {
  companion.load();
  invoke("route_startup_error").then((error) => { if (error) notice(`上次接管恢复待处理：${error}`); }).catch(notice);
  window.__TAURI__.event.listen("zrouter-budget", () => refresh().catch(notice)).catch(notice);
  window.__TAURI__.event.listen("zrouter-main-visible", ({ payload }) => {
    if (payload) highlightScope();
  }).catch(notice);
  invoke("z_listen_conflict").then((address) => { if (address) showPortConflict(address, false); }).catch(notice);
  window.__TAURI__.event.listen("zrouter-enable-error", ({ payload }) => presentEnableError(payload)).catch(notice);
  window.__TAURI__.event.listen("zrouter-error", ({ payload }) => notice(payload)).catch(notice);
  window.__TAURI__.event.listen("proxy-loopback-hijacked", () => notice("系统代理拦截了本机路由，请把本机监听地址加入代理绕过列表。")).catch(notice);
  setInterval(() => { if (!busy && !document.hidden) refresh().catch(notice); }, 1600);
}
