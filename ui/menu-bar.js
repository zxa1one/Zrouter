const $ = (id) => document.getElementById(id);
const core = window.__TAURI__.core;
const invoke = (name, args) => core.invoke(name, args);
const names = { claude: "Claude Code", codex: "Codex CLI", gemini: "Gemini CLI" };
let visible = false, updating = false, busy = false, state, scope, routeKey;
const make = (tag, text) => Object.assign(document.createElement(tag), { textContent: text });

function errorText(error) {
  const message = error?.detail || String(error || "");
  $("error").textContent = message;
  $("error").hidden = !message;
}

function render() {
  if (!state) return;
  const info = state.clients.find((row) => row.app === scope) || state.clients[0];
  const status = $("status");
  status.querySelector("span").textContent = state.recovery ? "上次接管待恢复" : state.blocked ? "限额保护已触发"
    : state.running ? (state.warning ? "线路告警" : "路由接管中") + " | :" + state.port : "未接管";
  if (state.running || state.warning) status.dataset.tone = state.warning ? "warning" : "good";
  else delete status.dataset.tone;
  $("toggle").textContent = state.running ? "断开接管" : state.recovery ? "静默重连" : "⚡ 启用路由";
  $("toggle").disabled = busy;
  $("requests").textContent = state.requests.toLocaleString("zh-CN");
  $("cost").textContent = "$" + Number(state.cost).toFixed(Number(state.cost) < .01 ? 4 : 2);
  $("latency").textContent = info?.latency == null ? "—" : info.latency + " ms";
  $("client").disabled = busy;
  if ($("client").length === 0) {
    $("client").replaceChildren(...state.clients.map((row) => new Option(names[row.app],row.app)));
  }
  $("client").value = info.app;
  $("active").textContent = "主线 " + (info.primaryName || "待配置") + (info.activeName && info.active !== info.primary ? " · 当前 " + info.activeName : "");
  const key = JSON.stringify([info.app, info.primary, info.active, info.lines, busy, state.recovery]);
  if (routeKey === key) return;
  routeKey = key;
  const list = $("routes");
  const scroll = list.scrollTop;
  const focus = list.contains(document.activeElement) ? document.activeElement.dataset.id : null;
  list.replaceChildren(...info.lines.map((line) => {
    const row = make("li", "");
    row.className = "route-row";
    const label = make("div", "");
    label.append(make("strong", line.name));
    const open = line.circuit?.state === "open" || line.circuit?.state === "half_open";
    if (open) row.dataset.warning = "";
    const circuit = line.circuit?.remainingSeconds > 0 ? "熔断 " + line.circuit.remainingSeconds + " s" : open ? "半开探活" : "";
    const role = info.primary === line.id ? "主线" : line.backup ? "备用" : "可用线路";
    label.append(make("small", [role,info.active === line.id ? "接管中" : "",circuit].filter(Boolean).join(" · ")));
    row.append(label);
    const button = (text, command, unavailable = false) => {
      const node = make("button",text);
      node.type = "button";
      node.disabled = busy || state.recovery || unavailable;
      node.dataset.id = command + ":" + line.id;
      node.addEventListener("click", () => run(command,{app:info.app,id:line.id}));
      row.append(node);
    };
    if (open) button("解除熔断","z_reset_breaker");
    if (line.backup && info.attached && info.active !== line.id && info.primary !== line.id) button("切到备用","z_use_spare",open);
    if (info.primary !== line.id) button("设为主线","z_set_primary",open);
    else if (info.active && info.active !== line.id) button("切回主线","z_set_primary");
    return row;
  }));
  if (!info.lines.length) list.append(make("li","请在主窗口添加线路。"));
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
  try { await invoke(command,args); }
  catch (error) { errorText(error); }
  finally { busy = false; render(); await refresh(); }
}

$("client").addEventListener("change", (event) => { scope = event.target.value; render(); });
$("toggle").addEventListener("click", () => run(state?.running ? "route_stop" : state?.recovery ? "z_resume_takeover" : "z_enable"));
$("open").addEventListener("click", () => run("z_panel_action",{action:"open"}));
$("quit").addEventListener("click", () => run("z_panel_action",{action:"quit"}));
document.addEventListener("keydown", (event) => {
  if (event.key === "Escape") invoke("z_panel_action", {action:"hide"}).catch(errorText);
});
function visibility(value) {
  if (visible === value) return;
  visible = value;
  document.body.toggleAttribute("data-visible",visible);
  if (visible) refresh();
}
window.__TAURI__.event.listen("zrouter-panel-visible",({ payload }) => visibility(payload)).catch(errorText);
window.addEventListener("focus", () => visibility(true));
setInterval(refresh, 1200);
