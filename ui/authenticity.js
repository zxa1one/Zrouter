function createModelAuthenticity({ invoke, notice, openDialog, render, apps, formats, html, attr, icon, pill, sectionTitle, openRoutes }) {
  const terminalTabs = {
    live: "鉴真实时日志",
    tokens: "差分 Token 原始数据",
    protocol: "原生协议报文",
    diff: "官方基准 Diff",
  };
  const moods = { aligned: "good", gateway: "warn", downgrade: "warn", cross_vendor: "bad", inconclusive: "neutral", cancelled: "neutral" };
  const symbols = { present: "✓", missing: "–", unknown: "?", mismatch: "×", warning: "!" };
  const markText = { present: "检出", missing: "未检出", unknown: "未测得", mismatch: "冲突", warning: "网关迹象" };
  const number = (n) => n == null ? "—" : String(n);
  const json = (value) => JSON.stringify(value, null, 2);
  const wireNames = { chat: "Chat Completions", responses: "Responses", messages: "Anthropic Messages", gemini: "Gemini GenerateContent" };
  const protocolNames = { responses: "OpenAI Responses", chat: "OpenAI Chat", messages: "Anthropic Messages", gemini: "Gemini" };
  const tokenSign = (n) => n == null ? "—" : n > 0 ? "+" + n : String(n);
  const state = {
    lines: [], selected: "", protocol: "", defaultModel: "", declared: "", requestModel: "",
    baselines: [], baselineId: "", active: null, stopping: false, busy: false,
    report: null, logs: [], tab: "live", error: "", rounds: 1, cooldownMs: "1200",
  };
  let mounted;
  const storageKey = "zrouter.auth.history.v3";
  let history = [];
  let historyLoaded = false;
  try {
    const saved=JSON.parse(localStorage.getItem(storageKey));
    if(Array.isArray(saved)) history=saved.filter(r=>r && Array.isArray(r.vector)).slice(0,50);
  } catch {}
  async function loadHistory(){
    if (historyLoaded) return;
    historyLoaded = true;
    try {
      const stored = await invoke("z_authenticity_history");
      if (Array.isArray(stored) && stored.length) {
        history = stored.filter(r=>r && Array.isArray(r.vector)).slice(0,50);
      } else if (history.length) {
        await invoke("z_save_authenticity_history", { entries: history });
      }
      render();
    } catch {}
  }
  function saveHistory(){
    try {localStorage.setItem(storageKey,JSON.stringify(history))} catch {}
    invoke("z_save_authenticity_history", { entries: history }).catch(()=>{});
  }
  function clearHistory(){
    history=[];
    try {localStorage.removeItem(storageKey)} catch {}
    invoke("z_clear_authenticity_history").catch(()=>{});
  }
  function median(nums){
    const valid = nums.filter(n=>typeof n==="number" && Number.isFinite(n)).sort((a,b)=>a-b);
    if (!valid.length) return null;
    const mid = Math.floor(valid.length / 2);
    return valid.length % 2 ? valid[mid] : Math.round((valid[mid-1] + valid[mid]) / 2);
  }
  function fuseBatch(recent){
    if (!recent.length) return null;
    const counts = new Map();
    for (const r of recent) {
      const prev = counts.get(r.verdict) || { count: 0, title: r.title };
      prev.count += 1;
      counts.set(r.verdict, prev);
    }
    const [topVerdict, top] = [...counts.entries()].sort((a,b)=>b[1].count-a[1].count)[0];
    const dims = [0,1,2,3].map(j=>median(recent.map(r=>r.vector[j])));
    const ratio = top.count / recent.length;
    const stability = ratio === 1 ? "稳定" : ratio >= 0.6 ? "轻微波动" : "存在分歧";
    return { verdict: topVerdict, title: top.title, count: top.count, total: recent.length, dims, stability };
  }
  function remember(report,options,batch,round){
    const {target,token,ability,conclusion,baselineDiff}=report;
    const scored=ability.filter(a=>typeof a.passed==="boolean");
    history.unshift({batch,round,time:new Date().toLocaleString(),line:target.line,
      key:JSON.stringify([options.app,options.providerId,options.declaredModel,options.requestModel,target.wire]),
      app:options.app,model:options.declaredModel,request:options.requestModel,wire:target.wire,
      vector:token.groups.map(g=>g.delta),title:conclusion.title,verdict:conclusion.verdict,
      score:scored.length?scored.filter(a=>a.passed).length+"/"+scored.length:"—",
      reference:baselineDiff?.name,similarity:baselineDiff?.similarityPercent});
    history.length=Math.min(50,history.length);
    saveHistory();
  }
  function drawHistory(root){
    const node=root.querySelector(".auth-history");
    const stamp=JSON.stringify([history[0]?.batch,history.length,history[0]?.round]);
    if(node.dataset.stamp===stamp)return;
    node.dataset.stamp=stamp;
    const recent=history.filter(r=>r.batch===history[0]?.batch);
    const fusion=fuseBatch(recent);
    node.innerHTML='<div class="section-head">'+sectionTitle("鉴真历史 · SQLite 最近 50 轮","authenticity")+
      '<button type="button">清空历史</button></div><p class="auth-help">'+
      (fusion?'本批融合（'+fusion.total+' 轮 · '+fusion.stability+'）：多数结论「'+html(fusion.title)+'」 '+fusion.count+'/'+fusion.total+' · 中位指纹 ['+fusion.dims.map(number).join(", ")+'] · 上方详情和导出仅对应最近一轮。':'每轮独立出题，摘要自动持久化到本机 SQLite。')+
      '</p><div class="history-list">'+history.map((r,i)=>{
        const prev=history.slice(i+1).find(h=>h.key===r.key);
        const delta=prev?r.vector.map((n,j)=>n==null||prev.vector[j]==null?"—":tokenSign(n-prev.vector[j])).join(", "):"";
        return '<div><strong>'+html([apps[r.app],r.line,r.model,r.request!==r.model?r.request:null,r.wire].filter(Boolean).join(" · "))+
          '</strong> '+pill(r.title,moods[r.verdict])+'<br><small>'+html(r.time+' · 第 '+r.round+' 轮 · 能力子项 '+r.score+' · 指纹 ['+r.vector.map(number).join(", ")+']'+
          (prev?' · 较上次同配置 ['+delta+'] · 上次能力 '+prev.score:"")+(r.reference?' · '+r.reference+' '+number(r.similarity)+'%':""))+'</small></div>';
      }).join("")+'</div>';
    node.querySelector("button").onclick=()=>{clearHistory();drawHistory(root)};
  }


  function layout() {
    return [
      '<section class="card auth-task">',
      '<header class="section-head"><div>', sectionTitle("鉴真任务", "authenticity"),
      '<p class="auth-help">检测所选上游的分词、协议与推理表现。</p></div>',
      '<span class="auth-direct">单线路直连 <i></i> 限流原地退避</span></header>',
      '<form id="auth-task-form">',
      '<div class="auth-fields">',
      '<label>待测线路<select name="line" required></select></label>',
      '<label>检测协议<select name="protocol"><option value="">自动跟随线路</option>',
      Object.entries(protocolNames).map(([wire, label]) => '<option value="' + wire + '">' + label + '</option>').join(""),
      '</select></label>',
      '<label>宣称模型名<input name="declared" required maxlength="200" placeholder="例如 Claude Opus"></label>',
      '<label>请求模型<input name="requestModel" maxlength="200" placeholder="留空使用线路模型" title="直连时发送的模型 ID，可填写中转别名"></label>',
      '<label>比对基准<select name="baseline"></select></label>',
      '</div>',
      '<label>随机盲测<select name="rounds"><option value="1">1 轮</option><option value="3">3 轮</option><option value="5">5 轮</option></select></label>',
      '<details class="auth-raw auth-advanced"><summary>高级选项</summary>',
      '<label>探针间隔（ms）<input type="number" name="cooldownMs" min="0" max="10000" step="1" placeholder="1200"></label>',
      '<small class="auth-help">限流后原线路最多重试两次，等待 3 秒、6 秒，并遵循所设探针间隔。</small></details>',
      '<div class="auth-task-footer"><p class="auth-help" id="auth-selection-hint"></p><div class="cluster auth-actions">',
      '<button type="submit" class="primary">', icon("authenticity"), '开始鉴定真实模型</button>',
      '<button type="button" data-auth-action="record">', icon("pin"), '录制官方基准指纹</button>',
      '<button type="button" data-auth-action="export">', icon("import"), '导出鉴真报告</button>',
      '</div></div>',
      '<div class="auth-progress" hidden><div><strong id="auth-progress-count"></strong><progress aria-label="鉴真请求进度"></progress></div>',
      '<p id="auth-progress-message" role="status"></p><button type="button" data-auth-action="stop">停止鉴真</button></div>',
      '<p class="auth-error bad" role="alert" hidden></p></form></section>',
      '<div class="auth-evidence"></div>',
      '<section class="card auth-history"></section>',
      '<section class="card auth-terminal-card">',
      '<div class="section-head">', sectionTitle("取证终端", "terminal"), '<small>协议报文已脱敏</small></div>',
      '<div class="auth-console">',
      '<div class="auth-tabs segmented" role="group" aria-label="取证终端内容"><span class="segment-indicator" aria-hidden="true"></span><div class="segment-items">',
      Object.entries(terminalTabs).map(([key, title]) => '<button type="button" data-auth-tab="' + key + '">' + title + '</button>').join("") + "</div>",
      '</div><pre class="auth-output" tabindex="0" aria-label="取证详情"></pre></div></section>',
    ].join("");
  }

  function setRoute(key) {
    state.selected = key;
    state.protocol = "";
    const item = state.lines.find((e) => e.key === key);
    state.defaultModel = item?.line.model || "";
    state.declared = state.defaultModel;
    state.requestModel = state.defaultModel;
    if (mounted?.isConnected) {
      const form = mounted.querySelector("form");
      form.elements.protocol.value = state.protocol;
      form.elements.declared.value = state.declared;
      form.elements.requestModel.value = state.requestModel;
    }
  }

  function routeLabel({ app, line }) {
    return `[${apps[app]}] ${line.name} · ${formats[line.format] || line.format}`;
  }

  function update(host, groups, busy, scope) {
    const root = host.querySelector(".auth-task")?.parentNode;
    if (!root) return;
    const form = root.querySelector("#auth-task-form");
    // The view host survives navigation. Bind once to each newly rendered form.
    if (!form.dataset.authMounted) {
      form.dataset.authMounted = "true";
      mounted = root;
      form.elements.declared.value = state.declared;
      form.elements.requestModel.value = state.requestModel;
      form.elements.protocol.value = state.protocol;
      form.elements.cooldownMs.value = state.cooldownMs;
      form.elements.rounds.value = state.rounds;
      mountForm(root, form);
    }

    state.busy = busy;
    state.lines = Object.keys(apps).flatMap((app) => (groups[app] || []).map((line) => ({ app, line, key: app + ":" + line.id })));
    let current = state.lines.find((row) => row.key === state.selected);
    if (!state.active && !current) {
      current = null;
      const key = current?.key || "";
      if (key !== state.selected) setRoute(key);
    }
    if (!state.active && current) {
      const model = current.line.model || "";
      if (model !== state.defaultModel) {
        if (state.declared === state.defaultModel) form.elements.declared.value = state.declared = model;
        if (state.requestModel === state.defaultModel) form.elements.requestModel.value = state.requestModel = model;
        state.defaultModel = model;
      }
    }
    const options = '<option value="">手动选择待测线路</option>' + state.lines.map((item) =>
      '<option value="' + attr(item.key) + '">' + html(routeLabel(item)) + '</option>').join("");
    const select = form.elements.line;
    if (select.dataset.options !== options) {
      select.innerHTML = options || '<option value="">暂无线路</option>';
      select.dataset.options = options;
    }
    if (select.value !== state.selected) select.value = state.selected;
    const baselineSelect = form.elements.baseline;
    const baselineOptions = '<option value="">内置家族特征库</option>' + state.baselines.map((item) =>
      '<option value="' + attr(item.id) + '">' + html([item.name,item.model,item.recordedAt?.slice(0,10)].filter(Boolean).join(" · ")) + '</option>').join("");
    if (baselineOptions !== baselineSelect.dataset.options) {
      baselineSelect.innerHTML = baselineOptions;
      baselineSelect.dataset.options = baselineOptions;
      baselineSelect.value = state.baselineId;
    }
    const disabled = Boolean(busy || state.active || !current);
    select.disabled = Boolean(busy || state.active || !state.lines.length);
    form.elements.rounds.disabled = disabled;
    select.title = current ? routeLabel(current) : "";
    form.elements.protocol.disabled = disabled;
    form.elements.declared.disabled = disabled;
    form.elements.requestModel.disabled = disabled;
    form.elements.cooldownMs.disabled = disabled;
    baselineSelect.disabled = disabled;
    form.querySelector("[type=submit]").disabled = disabled;
    form.querySelector('[data-auth-action="record"]').disabled = disabled;
    form.querySelector('[data-auth-action="export"]').disabled = busy || Boolean(state.active) || !state.report;
    const status = root.querySelector("#auth-selection-hint");
    if (current) {
      const configured = formats[current.line.format] || current.line.format;
      const effective = state.protocol ? `${protocolNames[state.protocol]}（线路配置 ${configured}）` : configured;
      status.textContent = effective + " · 最多 "+(19*state.rounds)+" 条探针（含签名回放与离群复测，限流另计），按轮计费。";
    }
    else if (state.lines.length) status.textContent="请选择要鉴定的线路并核对模型。";
    else if (!status.querySelector("button")) status.innerHTML = '<button type="button" data-auth-action="routes">先添加线路</button>';
    root.querySelector(".auth-error").textContent = state.error;
    root.querySelector(".auth-error").hidden = !state.error;

    const log = state.logs.at(-1);
    const progress = root.querySelector(".auth-progress");
    progress.hidden = !state.active;
    if (state.active) {
      progress.querySelector("progress").max = log?.total || 14;
      progress.querySelector("progress").value = log?.done || 0;
      progress.querySelector("strong").textContent = "第 "+state.active.round+"/"+state.active.total+" 轮 · "+(log?.done || 0) + " / " + (log?.total || "—");
      progress.querySelector("p").textContent = state.stopping ? "正在停止…" : (log?.message || "正在连接选定线路…");
      progress.querySelector("button").disabled = state.stopping;
    }

    const pane = root.querySelector(".auth-evidence");
    const key = state.active?.id || state.report?.runId || "empty";
    const phase = state.active ? " running" : " done";
    if (pane.dataset.key !== key + phase) {
      pane.dataset.key = key + phase;
      pane.innerHTML = state.active ? pending(true) : state.report ? result(state.report) : pending(false);
    }
    drawHistory(root);
    updateTerminal(root);
  }

  function mountForm(root, form) {
    // The individual panels are replaced on navigation. The listener belongs to
    // the form and terminal card, so earlier views are collected with their DOM.
    const capture = (type, handler) => {
      form.addEventListener(type, handler);
      if (type === "click") root.querySelector(".auth-terminal-card").addEventListener(type, handler);
    };
    capture("input", (event) => {
      if (event.target.name === "declared") state.declared = event.target.value;
      if (event.target.name === "requestModel") state.requestModel = event.target.value;
      if (event.target.name === "cooldownMs") state.cooldownMs = event.target.value;
    });
    capture("change", (event) => {
      if (event.target.name === "rounds") state.rounds=Number(event.target.value);
      if (event.target.name === "line") setRoute(event.target.value);
      if (event.target.name === "protocol") state.protocol = event.target.value;
      if (event.target.name === "baseline") state.baselineId = event.target.value;
      if (event.target.tagName === "SELECT") render();
    });
    capture("submit", (event) => { event.preventDefault(); start(); });
    capture("click", (event) => {
      const tab = event.target.closest("[data-auth-tab]");
      if (tab) {
        state.tab = tab.dataset.authTab;
        updateTerminal(root, true);
      }
      const button = event.target.closest("[data-auth-action]");
      if (!button) return;
      switch (button.dataset.authAction) {
        case "routes": openRoutes(); break;
        case "stop": stop(); break;
        case "record": record(); break;
        case "export": exportReport(); break;
      }
    });
  }

  function pending(running) {
    return '<section class="card auth-empty"><div class="auth-empty-mark">' + icon("authenticity") +
      '</div><div><h2>' + (running ? "正在鉴真" : "暂无鉴真结论") + '</h2><p class="auth-help">' +
      (running ? "探针正在依次直连。已完成的请求会出现在取证终端。" : "选定一条线路和宣称模型后，开始采集取证数据。") +
      '</p></div></section>';
  }

  function result(report) {
    const { conclusion, target, token, protocol, ability, identity, stream, signals, baselineDiff } = report;
    const latestAttempts = new Map(report.exchanges.map((row) => [row.id, row]));
    const failed = Array.from(latestAttempts.values()).filter((row) => row.error || row.status >= 400);
    const failure = failed.find((row) => !row.optionalRejected) || failed[0];
    const targetProtocol = wireNames[target.wire] || target.wire;
    const targetLabel = `[${apps[target.app] || target.app}] ${target.line} · ${targetProtocol}`;
    const configured = target.configuredWire && target.configuredWire !== target.wire
      ? ` · 线路配置 ${wireNames[target.configuredWire] || target.configuredWire}` : "";
    const candidateBars = conclusion.candidates.map((item) =>
      '<div class="auth-candidate"><div><strong>' + html(item.label) + '</strong><span>' + number(item.share) +
      '%</span></div><meter min="0" max="100" value="' + item.share + '" aria-label="' + attr(item.label) +
      ' 候选相对权重"></meter></div>').join("");
    const summary = '<section class="card auth-verdict" data-mood="' + moods[conclusion.verdict] + '"><div class="auth-verdict-main">' +
      '<div class="auth-kicker">' + icon("authenticity") + '<h2>身份鉴定结论</h2></div><h3>' + html(conclusion.title) +
      '</h3><div class="auth-models"><div><small>宣称模型</small><strong>' + html(target.declaredModel) + '</strong></div>' +
      icon("chevron") + '<div><small>实测推定</small><strong>' + html(conclusion.inferredLabel || "待确认") +
      '</strong><small>' + html(conclusion.tier) + '</small></div></div><p>' + html(conclusion.reason) +
      '</p><small class="auth-target-line">' + html(targetLabel + configured) +
      ' · ' + report.exchanges.length + ' 次请求</small>' + prefixNotice(token) +
      (report.ignoredOutputCap ? gatewayNotice("上游忽略输出上限参数（常见于伪官/逆向网关剥离参数）") : "") +
      recheckNotice(token.recheck) + (failure ? failureSummary(failure, failed) : "") +
      '</div><aside class="auth-candidates"><h3>候选模型家族</h3>' +
      (candidateBars || '<p class="auth-help">暂无足够的候选证据。</p>') +
      '<small>百分比为候选间的相对证据权重。</small></aside></section>';
    const diff = baselineDiff ? '<p class="auth-baseline-tag">' + icon("pin") + '与「' + html(baselineDiff.name) +
      '」相似度 <strong>' + (baselineDiff.similarityPercent == null ? "待测" : baselineDiff.similarityPercent + "%") +
      '</strong>' + (baselineDiff.modelMatches && baselineDiff.sameWire ? "" : " · 两次声明模型或请求协议有差异") + '</p>' : "";
    const saved = report.baselineSave
      ? '<p class="auth-baseline-tag ' + (report.baselineSave.error ? "bad" : "good") + '">' + icon("pin") +
        html(report.baselineSave.error || ("已录制为「" + report.baselineSave.profile.name + "」")) + '</p>' : "";
    return summary + diff + saved + '<div class="auth-grid">' +
      evidenceCard("Tokenizer 差分指纹", "pulse", prefixNotice(token) + tokenTable(token), token) +
      evidenceCard("原生协议与签名特征", "swap",
        '<ul class="auth-facts">' + protocol.map((check) => fact(check.label, check.mark, check.detail)).join("") + '</ul>' +
        '<p class="auth-help">签名检查覆盖编码和协议结构，未验证签发方。</p>', protocol) +
      evidenceCard("阶梯能力与推理档位", "bolt", abilityTable(ability), ability) +
      evidenceCard("隐蔽身份与流式切分", "terminal", identityTable(identity, stream, signals), { identity, stream, signals }) +
      '</div>';
  }

  function gatewayNotice(label) {
    return '<p class="auth-gateway-notice">' + pill(label, "warn") + '</p>';
  }

  function prefixNotice(token) {
    if (!token.hiddenPrefix) return "";
    const cached = token.baseCached;
    const cache = cached == null ? "缓存命中未返回" : "缓存命中 " + number(cached) + " tokens" +
      (cached <= token.base ? " · " + (cached / token.base * 100).toFixed(1) + "%" : "");
    return gatewayNotice("检测到上游附加约 " + number(token.base) + " tokens 隐藏前缀（" + cache + "）· 常见于伪官/逆向号池");
  }

  function recheckNotice(recheck) {
    if (!recheck) return "";
    const labels = {
      recovered: "检测到上游节点池波动或偶发提示词注入",
      repeated: "疑似被网关强制注入隐藏系统提示词",
      unresolved: "单组分词离群复测未确认，暂缓分词评分",
    };
    const sample = (name, row) => '<dt>' + name + '</dt><dd>input_tokens ' + number(row.inputTokens) +
      ' · cached_tokens ' + number(row.cachedTokens) + ' · Δ ' + number(row.delta) + '</dd>';
    return '<div class="auth-recheck" role="status">' + pill(labels[recheck.outcome] || "分词离群复测", recheck.outcome === "repeated" ? "bad" : "warn") +
      '<dl>' + sample("初测 · " + html(recheck.first.label), recheck.first) + sample("复测", recheck.repeat) + '</dl></div>';
  }

  function failureSummary(failure, failed) {
    const { method, requestUrl, auth, status, error, optionalRejected, label } = failure;
    const tag = optionalRejected ? "上游不支持或拒绝" : "请求失败";
    return '<div class="auth-request-error" data-optional="' + Boolean(optionalRejected) + '"><div><strong>' + html(tag) +
      '</strong><span>' + html(label) + ' · ' + (status ? 'HTTP ' + number(status) : '未响应') + '</span></div>' +
      '<code>' + html([method, requestUrl].filter(Boolean).join(" ")) + '</code><small>鉴权 ' + html(auth || "—") + '</small>' +
      (error ? '<pre>' + html(error) + '</pre>' : "") +
      '<details class="auth-raw"><summary>展开原始依据</summary><pre>' + html(json(failed)) + '</pre></details></div>';
  }

  function evidenceCard(title, symbol, content, raw) {
    return '<section class="card auth-evidence-card">' + sectionTitle(title, symbol) + content +
      '<details class="auth-raw"><summary>展开原始依据</summary><pre>' + html(json(raw)) + '</pre></details></section>';
  }

  function tokenTable(token) {
    const reference = token.reference;
    const rows = token.groups.map((entry, i) =>
      '<tr><th scope="row">' + html(entry.label) + '</th><td>' + number(entry.delta) +
      '</td><td>' + number(reference?.vector[i]) + '</td><td>' +
      tokenSign(entry.delta == null || !reference ? null : entry.delta - reference.vector[i]) + '</td></tr>').join("");
    return '<p class="auth-help">基准 ' + number(token.base) + ' tokens · 平均偏差 ' +
      (token.deviationPercent == null ? "—" : token.deviationPercent + "%") + '</p>' +
      '<table class="auth-table"><thead><tr><th>语料组</th><th>实测 Δ</th><th>参考 Δ</th><th>差值</th></tr></thead><tbody>' +
      rows + '</tbody></table><p class="auth-help">' + html(reference ? reference.name + " · " + reference.scope : "未找到适用的分词参考。") + '</p>';
  }

  function fact(label, mark, detail) {
    return '<li><span class="auth-mark" data-mark="' + mark + '" aria-label="' + markText[mark] + '">' +
      symbols[mark] + '</span><div><strong>' + html(label) + '</strong><small>' + html(detail) + '</small></div></li>';
  }

  function resultMark(passed) {
    return passed === true ? "present" : passed === false ? "missing" : "unknown";
  }

  function abilityTable(ability) {
    const scored = [ability[0], ability[1], ability[3]].filter((row) => row?.passed === true).length;
    const tested = [ability[0], ability[1], ability[3]].filter((row) => row?.passed != null).length;
    const results = ability.slice(0, 2).map((item) => fact(item.label, resultMark(item.passed), item.detail)).join("");
    const intensity = ability.slice(2).map((item) => '<tr><th scope="row">' + html(item.label.replace("推理梯度 · ", "")) +
      '</th><td>' + (item.passed == null ? "—" : item.passed ? "通过" : "未通过") + '</td><td>' +
      number(item.reasoningTokens) + '</td><td>' + number(item.thoughtChars) + '</td><td>' +
      number(item.latencyMs) + '</td></tr>').join("");
    return '<p class="auth-help">三道题 · 通过 ' + scored + ' / ' + tested + ' 道已评分题</p><ul class="auth-facts">' + results +
      '</ul><table class="auth-table"><thead><tr><th>推理档</th><th>判分</th><th>Tokens</th><th>思考字数</th><th>ms</th></tr>' +
      '</thead><tbody>' + intensity + '</tbody></table>';
  }

  function identityTable(identity, stream, signals) {
    const rows = identity.map((item) => fact(item.label, resultMark(item.passed), item.detail)).join("");
    const chunks = stream
      ? 'SSE ' + stream.chunks + ' 个文本块 · 中位 ' + stream.medianChars + ' 字符 · 首字 ' + number(stream.firstDeltaMs) + ' ms'
      : "未采得可用的 SSE 文本分块";
    const tags = signals.map((text) => pill(text, "warn")).join("");
    return '<ul class="auth-facts">' + rows +
      fact("SSE 单帧粒度", stream?.completed ? "present" : "unknown", chunks) +
      '</ul>' + (tags ? '<div class="cluster auth-tags">' + tags + '</div>' : "");
  }

  function updateTerminal(root, switched = false) {
    const node = root.querySelector(".auth-output");
    const key = [state.tab, state.active?.id || state.report?.runId || "", state.logs.length, Boolean(state.active)].join("/");
    if (node.dataset.key === key && !switched) return;
    node.dataset.key = key;
    root.querySelectorAll("[data-auth-tab]").forEach((button) => button.setAttribute("aria-pressed", String(button.dataset.authTab === state.tab)));
    window.zrouterDynamics?.moveIndicator(root.querySelector(".auth-tabs"));
    const report = state.active ? null : state.report;
    if (state.tab === "live") {
      const entries = state.active ? state.logs : (report?.logs || state.logs);
      node.innerHTML = entries.map((row) => '<span class="auth-console-row" data-level="' + attr(row.level) + '"><time>' +
        html(new Date(row.time).toLocaleTimeString("zh-CN", { hour12: false })) + '</time> ' + html(row.message) + '</span>').join("\n");
      if (!entries.length) node.textContent = "等待鉴真任务…";
      node.scrollTop = node.scrollHeight;
    } else {
      const content = state.tab === "tokens" ? report?.token : state.tab === "protocol" ? report?.exchanges : report?.baselineDiff;
      node.textContent = content ? json(content) : state.active ? "将在本次任务结束后显示。" :
        state.tab === "diff" ? "选择已录制的基准并运行任务后显示差异。" : "还没有取证记录。";
      node.scrollTop = 0;
    }
  }

  async function loadBaselines(newId) {
    try {
      await loadHistory();
      state.baselines = await invoke("z_authenticity_baselines");
      if (newId) state.baselineId = newId;
      else if (!state.baselines.some((row) => row.id === state.baselineId)) state.baselineId = "";
      render();
    } catch (error) {
      notice(error);
    }
  }

  function record() {
    const form = mounted.querySelector("#auth-task-form");
    if (!form.reportValidity() || state.active || state.busy) return;
    openDialog("录制官方基准指纹",
      '<div class="fields"><label class="full">基准名称<input name="name" required maxlength="80" value="' +
      attr((state.declared + " 官方基准").slice(0, 80)) + '"></label></div><p class="auth-record-confirm">' +
      '<label><input type="checkbox" required> 我确认所选线路为可信官方直连</label></p>' +
      '<p class="auth-help">Zrouter 会保存本次实测指纹与统计数据。</p>',
      (values) => { void start(values.get("name"), true); }, "开始录制");
  }

  function jobId() {
    if (crypto.randomUUID) return crypto.randomUUID();
    const bytes = crypto.getRandomValues(new Uint8Array(16));
    bytes[6] = (bytes[6] & 15) | 64;
    bytes[8] = (bytes[8] & 63) | 128;
    const hex = Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
    return [hex.slice(0, 8), hex.slice(8, 12), hex.slice(12, 16), hex.slice(16, 20), hex.slice(20)].join("-");
  }

  async function start(recordName, fromDialog = false) {
    const form = mounted?.querySelector("#auth-task-form");
    if (state.active || (state.busy && !fromDialog) || !form) return;
    if (!form.elements.cooldownMs.reportValidity()) return;
    if (form.elements.line.value !== state.selected) setRoute(form.elements.line.value);
    const selection = state.lines.find((row) => row.key === state.selected);
    const declared = form.elements.declared.value.trim();
    if (!selection || !declared) return;
    const options = {
      runId: jobId(), app: selection.app, providerId: selection.line.id, protocol: form.elements.protocol.value || null,
      declaredModel: declared, requestModel: form.elements.requestModel.value.trim() || null,
      baselineId: recordName ? null : state.baselineId || null, recordName: recordName || null,
      cooldownMs: Number.isNaN(form.elements.cooldownMs.valueAsNumber) ? null : form.elements.cooldownMs.valueAsNumber,
    };
    const batch = options.runId, total = recordName ? 1 : state.rounds;
    state.active = { id:batch, round:1, total };
    state.report = null;
    state.logs = [];
    state.tab = "live";
    state.error = "";
    render();
    try {
      for(let round=1; round<=total && !state.stopping; round++){
      const id=round===1?batch:jobId();
      state.active={id,round,total};
      state.logs=[];
      render();
      const progress = new window.__TAURI__.core.Channel();
      progress.onmessage = (event) => {
        if (state.active?.id !== id) return;
        state.logs.push(event);
        render();
      };
      const report = await invoke("z_run_authenticity", { options:{...options,runId:id}, progress });
      state.report = report;
      if(report.conclusion.verdict!=="cancelled") remember(report,options,batch,round);
      if(state.stopping || report.conclusion.verdict==="cancelled" || round===total){
        notice(report.conclusion.title,true);
        if (report.baselineSave?.profile) await loadBaselines(report.baselineSave.profile.id);
        break;
      }
      state.active.waiting=true;
      render();
      await new Promise(resolve=>setTimeout(resolve,options.cooldownMs??1200));
      }
    } catch (error) {
      state.error = String(error);
    } finally {
      state.active = null;
      state.stopping = false;
      render();
    }
  }

  async function stop() {
    if (!state.active || state.stopping) return;
    state.stopping = true;
    render();
    try {
      if(state.active.waiting)return;
      await invoke("z_stop_authenticity", { runId: state.active.id });
    } catch (error) {
      state.stopping = false;
      notice(error);
      render();
    }
  }

  async function exportReport() {
    if (!state.report || state.active) return;
    try {
      const path = await invoke("z_export_authenticity", { runId: state.report.runId });
      if (path) notice("已导出鉴真报告至 " + path, true);
    } catch (error) {
      notice(error);
    }
  }

  function speech(visible) {
    if (state.active) return { state: "online", text: "正在提取 Tokenizer 指纹与原生协议特征，检查模型是否吻合…" };
    if (!visible || !state.report) return null;
    const c = state.report.conclusion;
    return ({
      aligned: { state: "online", text: "特征高度吻合！分词指纹、协议特征和能力都与宣称模型相符～" },
      gateway: { state: "failover", text: "底模特征吻合，检测到疑似逆向网关的迹象。" },
      cross_vendor: { state: "error", text: "抓到异常啦！这条线路更接近 " + (c.inferredLabel || "另一个模型家族") + "，疑似跨厂套壳。" },
      downgrade: { state: "failover", text: "分词指纹相似，但推理表现有差距，疑似同族降级！" },
      inconclusive: { state: "idle", text: "证据还不够，可以选一个直连基准再比对。" },
      cancelled: { state: "idle", text: "鉴真已停止，完成的取证结果还在。" },
    })[c.verdict];
  }

  return { layout, update, loadBaselines, speech };
}
