const $ = (id) => document.getElementById(id);
const core = window.__TAURI__.core;
const invoke = (name, args) => core.invoke(name, args);
const names = { claude: "Claude Code", codex: "Codex CLI", gemini: "Gemini CLI" };
const formats = {
  openai_responses: "Responses",
  openai_chat: "Chat",
  anthropic: "Messages",
  gemini_native: "Gemini",
};
let visible = false, updating = false, busy = false, state, scope, routeKey;
const make = (tag, text, cls) => {
  const node = document.createElement(tag);
  if (text != null) node.textContent = text;
  if (cls) node.className = cls;
  return node;
};

function errorText(error) {
  const message = error?.detail || String(error || "");
  $("error").textContent = message;
  $("error").hidden = !message;
}

function fmtLatency(ms) {
  if (ms == null) return "";
  return ms >= 10000 ? (ms / 1000).toFixed(1) + " s" : ms + " ms";
}

function renderTabs(info) {
  const tabs = $("client-tabs");
  tabs.replaceChildren(...state.clients.map((row) => {
    const btn = make("button", "", "client-tab");
    btn.type = "button";
    btn.role = "tab";
    btn.disabled = busy;
    btn.setAttribute("aria-selected", String(row.app === info.app));
    const dot = make("span", "", row.attached ? "dot live" : "dot");
    btn.append(dot, document.createTextNode(names[row.app] || row.app));
    btn.addEventListener("click", () => {
      if (scope === row.app) return;
      scope = row.app;
      render();
    });
    return btn;
  }));
}

function renderActiveCard(info) {
  const card = $("active-card");
  const currentId = info.active || info.primary;
  const currentLine = info.lines.find((line) => line.id === currentId);
  const open = currentLine?.circuit?.state === "open" || currentLine?.circuit?.state === "half_open";
  const lineName = info.activeName || info.primaryName || "未配置线路";

  card.dataset.live = String(Boolean(info.attached && !open));
  card.dataset.warn = String(Boolean(open || info.failover));
  $("active-name").textContent = lineName;

  const badge = $("active-badge");
  if (open) {
    badge.textContent = currentLine.circuit?.remainingSeconds > 0
      ? "熔断 " + currentLine.circuit.remainingSeconds + "s" : "半开探活";
    badge.dataset.tone = "warning";
  } else if (info.attached && info.failover) {
    badge.textContent = "已切备用";
    badge.dataset.tone = "warning";
  } else if (info.attached) {
    badge.textContent = "接管中 · 主线";
    badge.dataset.tone = "good";
  } else if (info.primaryName) {
    badge.textContent = "待接管 · 主线";
    delete badge.dataset.tone;
  } else {
    badge.textContent = "未配置";
    delete badge.dataset.tone;
  }

  const meta = $("active-meta");
  const chips = [];
  const model = info.activeModel || currentLine?.model;
  const format = formats[info.activeFormat || currentLine?.format] || (info.activeFormat || currentLine?.format || "");
  const host = info.activeHost || currentLine?.host;
  if (model) chips.push(make("span", model, "meta-chip accent"));
  if (format) chips.push(make("span", format, "meta-chip"));
  if (Number.isFinite(info.speed) && info.speed > 0) {
    chips.push(make("span", info.speed.toFixed(1) + " tok/s", "meta-chip metric"));
  } else if (info.latency != null) {
    chips.push(make("span", fmtLatency(info.latency), "meta-chip metric"));
  }
  if (Number.isFinite(info.ttftMs) && info.ttftMs > 0) {
    chips.push(make("span", "TTFT " + fmtLatency(info.ttftMs), "meta-chip"));
  }
  if (host) chips.push(make("span", host, "meta-chip muted"));
  if (!chips.length) {
    chips.push(make("span", info.lines.length ? "请在下方选择或启用线路" : "请先在主窗口添加线路", "meta-chip muted"));
  }
  meta.replaceChildren(...chips);

  $("active").textContent = "主线 " + (info.primaryName || "待配置") + (info.activeName && info.active !== info.primary ? " · 当前 " + info.activeName : "");
}

function render() {
  if (!state) return;
  const info = state.clients.find((row) => row.app === scope) || state.clients[0];
  const status = $("status");
  status.querySelector("span").textContent = state.recovery ? "上次接管待恢复" : state.blocked ? "限额保护已触发"
    : state.running ? (state.warning ? "线路告警" : "路由接管中") + " · :" + state.port : "未接管";
  if (state.running || state.warning) status.dataset.tone = state.warning ? "warning" : "good";
  else delete status.dataset.tone;

  const toggle = $("toggle");
  toggle.textContent = state.running ? "断开接管" : state.recovery ? "静默重连" : "启用路由";
  toggle.classList.toggle("stop", Boolean(state.running));
  toggle.disabled = busy;

  renderTabs(info);
  renderActiveCard(info);

  $("requests").textContent = state.requests.toLocaleString("zh-CN");
  $("cost").textContent = "$" + Number(state.cost).toFixed(Number(state.cost) < .01 ? 4 : 2);
  if (Number.isFinite(state.cacheHit)) {
    $("third-label").textContent = "缓存命中";
    $("latency").textContent = state.cacheHit.toFixed(1) + "%";
  } else {
    $("third-label").textContent = "最近延迟";
    $("latency").textContent = info?.latency == null ? "—" : fmtLatency(info.latency);
  }
  $("route-count").textContent = info.lines.length ? info.lines.length + " 条线路" : "";

  const key = JSON.stringify([info.app, info.primary, info.active, info.attached, info.lines, busy, state.recovery]);
  if (routeKey === key) return;
  routeKey = key;
  const list = $("routes");
  const scroll = list.scrollTop;
  const focus = list.contains(document.activeElement) ? document.activeElement.dataset.id : null;
  list.replaceChildren(...info.lines.map((line) => {
    const row = make("li", "", "route-row");
    const isCurrent = info.attached && info.active === line.id;
    const isPrimary = info.primary === line.id;
    const open = line.circuit?.state === "open" || line.circuit?.state === "half_open";
    if (isCurrent) row.dataset.current = "true";
    if (open) row.dataset.warning = "";

    const label = make("div", "");
    const titleRow = make("div", "", "route-name-line");
    titleRow.append(make("strong", line.name));
    if (isCurrent) titleRow.append(make("span", "使用中", "role-tag live"));
    else if (isPrimary) titleRow.append(make("span", "主线", "role-tag primary"));
    else if (line.backup) titleRow.append(make("span", "备用", "role-tag"));
    if (open) {
      titleRow.append(make("span", line.circuit?.remainingSeconds > 0 ? "熔断 " + line.circuit.remainingSeconds + "s" : "半开探活", "role-tag warn"));
    }
    label.append(titleRow);

    const proto = formats[line.format] || line.format || "";
    const subParts = [line.model, proto, line.latency != null ? fmtLatency(line.latency) : ""].filter(Boolean);
    if (!subParts.length) subParts.push(isPrimary ? "默认主线路" : line.backup ? "备用队列" : "可用线路");
    label.append(make("small", subParts.join(" · ")));
    row.append(label);

    const actions = make("div", "", "route-actions");
    const button = (text, command, unavailable = false) => {
      const node = make("button", text);
      node.type = "button";
      node.disabled = busy || state.recovery || unavailable;
      node.dataset.id = command + ":" + line.id;
      node.addEventListener("click", () => run(command, { app: info.app, id: line.id }));
      actions.append(node);
    };
    if (open) button("解除熔断", "z_reset_breaker");
    if (line.backup && info.attached && info.active !== line.id && info.primary !== line.id) button("切备", "z_use_spare", open);
    if (info.primary !== line.id) button("设为主线", "z_set_primary", open);
    else if (info.active && info.active !== line.id) button("切回主线", "z_set_primary");
    if (actions.childElementCount) row.append(actions);
    return row;
  }));
  if (!info.lines.length) list.append(make("li", "请在主窗口为该客户端添加线路", "route-empty"));
  if (focus) Array.from(list.querySelectorAll("button")).find((button) => button.dataset.id === focus)?.focus({ preventScroll: true });
  list.scrollTop = scroll;
}

async function refresh() {
  if (!visible || updating) return;
  updating = true;
  try {
    state = await invoke("z_panel_data");
    scope ||= state.clients.find((row) => row.attached)?.app || state.clients.find((row) => row.lines.length)?.app || "claude";
    render();
  } catch (error) { errorText(error); }
  finally { updating = false; }
}

async function run(command, args) {
  if (busy) return;
  busy = true;
  errorText("");
  render();
  try { await invoke(command, args); }
  catch (error) { errorText(error); }
  finally { busy = false; render(); await refresh(); }
}

$("toggle").addEventListener("click", () => run(state?.running ? "route_stop" : state?.recovery ? "z_resume_takeover" : "z_enable"));
$("open").addEventListener("click", () => run("z_panel_action", { action: "open" }));
$("quit").addEventListener("click", () => run("z_panel_action", { action: "quit" }));
document.addEventListener("keydown", (event) => {
  if (event.key === "Escape") invoke("z_panel_action", { action: "hide" }).catch(errorText);
});
function visibility(value) {
  if (visible === value) return;
  visible = value;
  document.body.toggleAttribute("data-visible", visible);
  if (visible) refresh();
}
window.__TAURI__.event.listen("zrouter-panel-visible", ({ payload }) => visibility(payload)).catch(errorText);
window.addEventListener("focus", () => visibility(true));
setInterval(refresh, 1200);
