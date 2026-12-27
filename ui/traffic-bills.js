// Site bills have their own calendar ranges. The traffic monitor's 1.6 s
// refresh is local only, and must never poll a provider's billing endpoint.
function createTrafficBills({ invoke, notice, render, apps, html, icon, sectionTitle, selected, getLines }) {
  let opened = false, days = 7, model = "", filter = "", generation = 0;
  let dates = null, showDates = false;
  const expanded = new Set();
  const calendar = (offset = 0) => {
    const d = new Date();
    d.setDate(d.getDate() + offset);
    return [d.getFullYear(), String(d.getMonth()+1).padStart(2,"0"), String(d.getDate()).padStart(2,"0")].join("-");
  };
  const online = new Map(), imports = new Map();
  const number = (n) => Number(n).toLocaleString("zh-CN");
  const money = (value, digits = 2) => {
    const n = Number(value);
    if (!Number.isFinite(n) || value == null) return "—";
    if (n > 0 && n < 10 ** -digits) return `&lt; $${(10 ** -digits).toFixed(digits)}`;
    return "$" + n.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: digits });
  };
  function sites() {
    return Object.entries(getLines()).flatMap(([app, lines]) => lines.map(({ name, id, endpoint }) => {
      let host = "";
      try { host = new URL(endpoint).host; } catch { /* backend validates the configured URL */ }
      return { name, app, id, host, key: JSON.stringify([app, id, endpoint]) };
    })).filter((site) => !filter || site.app === filter);
  }
  function navigation() {
    return `<div class="bill-nav" role="group" aria-label="监控内容">
      <button type="button" data-traffic-overview aria-pressed="${!opened}">${icon("traffic")}流量概览</button>
      <button type="button" data-bill-action="open" aria-pressed="${opened}" title="从各线路的 API 站点只读查询账单">${icon("logs")}每亿 Token 费用</button>
    </div>`;
  }

  // Only keep aggregate snapshots in memory. A new date range, manual sync
  // or leaving the page supersedes pending results.
  async function sync() {
    const current = ++generation;
    const queue = sites().filter((site) => !imports.has(site.key));
    const period = { days: Math.max(1, days), dates: days === -1 ? [calendar(-1), calendar(-1)] : dates };
    for (const site of queue) online.set(site.key, { loading: true });
    render();
    async function worker() {
      while (queue.length && current === generation) {
        const { app, id, key } = queue.shift();
        let result;
        try {
          const bill = await invoke("z_site_bill", { app, id, ...period });
          result = { bill, time: new Date().toLocaleTimeString("zh-CN", { hour12: false }) };
        } catch (error) {
          result = { error: String(error) };
        }
        if (current !== generation) return;
        online.set(key, result);
        render();
      }
    }
    await Promise.all(Array.from({ length: Math.min(3, queue.length) }, worker));
  }
  function close() {
    generation++;
    online.clear();
    model = "";
    expanded.clear();
    opened = false;
  }

  async function readFile(file, key) {
    if (!file) return;
    try {
      if (file.size > 16 * 1024 * 1024) throw new Error("请使用 16 MB 以内的 UTF-8 账单。");
      const bill = await invoke("z_csv_bill", { text: await file.text() });
      imports.set(key, bill);
      model = "";
      render();
    } catch (error) {
      notice(error);
    }
  }

  function usageFor(bill) {
    if (!bill) return null;
    return model ? (Object.hasOwn(bill.models, model) ? bill.models[model] : null) : bill.total;
  }

  const rateKey = (site) => "zrouter.billRate." + JSON.stringify([site.app, site.id, site.host]);
  const price = (u) => u.tokens > 0 ? Number(u.cost) * 1e8 / u.tokens : null;
  const hitRatio = (u) => u.output != null && u.cached != null && u.tokens > u.output
    ? u.cached / (u.tokens - u.output) : null;
  const pct = (ratio) => ratio == null ? "—" : (ratio * 100).toFixed(1) + "%";

  function history(site, bill, usage, index) {
    const open = expanded.has(site.key);
    let rate = 0;
    try { rate = Number(localStorage.getItem(rateKey(site))); } catch {}
    if (!Number.isFinite(rate) || rate <= 0) rate = 0;
    const yuan = (amount) => "¥" + (amount * rate).toLocaleString("zh-CN", { minimumFractionDigits:2, maximumFractionDigits:4 });
    const toggle = `<div class="bill-history-head">
      <button type="button" data-bill-action="trend" data-index="${index}" aria-expanded="${open}">${open ? "收起明细" : "每日趋势与换算"}</button>
      ${rate && usage.tokens ? `<b>折合 ${yuan(price(usage))} / 亿 · 共 ${yuan(usage.cost)}</b>` : ""}
    </div>`;
    if (!open) return toggle;
    const daily = model ? (Object.hasOwn(bill.modelDaily || {}, model) ? bill.modelDaily[model] : null) : bill.daily;
    const rows = Object.entries(daily || {}).sort(([a],[b]) => b.localeCompare(a));
    const max = rows.reduce((m,[,u]) => Math.max(m, price(u) || 0), 0);
    const bar = (value, label) => `<div><b>${label}</b><i><span style="width:${Math.min(100, value * 100)}%"></span></i></div>`;
    // Exclude today, partial samples and periods with missing dates.
    const today = calendar();
    const complete = rows.filter(([date]) => date < today);
    const last = bill.end === today ? calendar(-1) : bill.end;
    const span = (Date.parse(last) - Date.parse(bill.start)) / 86400000 + 1;
    const canForecast = bill.source === "sub2api" && complete.length >= 2 && complete.length === span;
    const estimate = canForecast ? complete.reduce((n,[,u]) => n + Number(u.cost), 0) * 30 / span : null;
    const models = Object.entries(bill.models).sort((a,b) => Number(b[1].cost) - Number(a[1].cost));
    return toggle + `<div class="bill-history">
      <div class="bill-conversion">
        <label>充值 ¥ <input data-bill-rate="${index}" type="number" step="any" min="0" placeholder="未设置" value="${rate || ""}"> / $1 额度</label>
        ${canForecast ? `<span title="按所选时段 ${span} 个完整自然日的日均扣费估算，不含今天">预计 30 天 ${money(estimate)}${rate ? " ≈ " + yuan(estimate) : ""}</span>` : ""}
      </div>
      ${rows.length ? `<div class="bill-plot">
        <div class="bill-day bill-labels"><span>日期</span><span>每亿费用</span><span>缓存命中</span><span>扣费</span><span>总 Token</span></div>
        ${rows.map(([date,u]) => `<div class="bill-day">
          <span>${html(date)}</span>
          ${bar(max ? price(u)/max : 0, money(price(u)))}
          ${bar(hitRatio(u), pct(hitRatio(u)))}
          <span>${money(u.cost, 5)}</span><span>${number(u.tokens)}</span>
        </div>`).join("")}
      </div>` : `<span class="muted">${model ? "没有可核对的分模型日账单，可查看全部模型或导入 CSV。" : "站点没有提供与合计一致的每日明细。"}</span>`}
      ${!model && models.length > 1 ? `<div class="bill-models"><span>模型累计</span>${models.map(([name,u]) => `<span>${html(name)} <b>${money(u.cost, 5)}</b></span>`).join("")}</div>` : ""}
    </div>`;
  }

  function row({ site, bill, loading, error, time, usage }, index) {
    const source = bill?.source;
    const sample = source === "newApiRecent";
    const csv = source === "csv";
    const badge = csv ? "CSV 实扣" : sample ? "近期样本" : bill ? "站点实扣" : loading ? "同步中" : "暂无账单";
    const dates = bill && (bill.start === bill.end ? bill.end : `${bill.start} 至 ${bill.end}`);
    const noUsage = error || (loading ? "正在读取站点账单…" : bill
      ? (Object.keys(bill.models).length ? "此账单没有该模型的用量。" : "站点只返回了合计，请选择全部模型。")
      : "点击「同步账单」读取站点数据，或导入本站 CSV。");
    return `<section class="card bill-row">
      <div class="bill-head">
        <div class="bill-site">
          <strong>${html(site.name)}</strong>
          <span class="bill-source ${sample ? "sample" : bill ? "valid" : ""}">${badge}</span>
        </div>
        <div class="cluster">
          ${csv ? `<button type="button" data-bill-action="remove" data-index="${index}">移除 CSV</button>` : ""}
          <button type="button" data-bill-action="file" data-index="${index}" aria-label="${html(site.name)} ${csv ? "替换" : "导入"}账单 CSV">${icon("import")}${csv ? "替换" : "导入"} CSV</button>
          <input type="file" data-bill-file="${index}" accept=".csv,text/csv" hidden>
        </div>
      </div>
      <div class="bill-domain">${html(site.host)} · ${html(apps[site.app])}</div>
      ${usage ? `<dl class="bill-metrics">
        <div class="bill-price"><dt>每亿 Token</dt><dd>${money(price(usage))}</dd></div>
        <div><dt>站内扣费</dt><dd>${money(usage.cost, 6)}</dd></div>
        <div><dt>总 Token</dt><dd>${number(usage.tokens)}</dd></div>
        <div><dt>缓存命中</dt><dd>${pct(hitRatio(usage))}</dd></div>
        <div><dt>请求数</dt><dd>${number(usage.requests)}</dd></div>
      </dl>` : `<p class="bill-message">${html(noUsage)}</p>`}
      ${bill ? `<div class="bill-meta">
        <span>${html(dates)} · ${csv ? "整份文件" : sample ? "仅站点返回的近期消费明细" : "站点统计"}${!csv && time ? " · " + html(time) + " 同步" : ""}</span>
        <span>${html(model || (Object.keys(bill.models).length === 1 ? Object.keys(bill.models)[0] : "全部模型"))}</span>
      </div>` : ""}
      ${usage ? history(site, bill, usage, index) : ""}
    </section>`;
  }

  function layout() {
    const rows = sites().map((site) => {
      const status = imports.has(site.key) ? { bill: imports.get(site.key) } : online.get(site.key) || {};
      return { site, ...status, usage: usageFor(status.bill) };
    });
    const models = new Set(rows.flatMap(({ bill }) => Object.keys(bill?.models || {})));
    if (model) models.add(model);
    const busy = rows.some((r) => r.loading);
    const canSync = rows.some((r) => r.bill?.source !== "csv");
    return `<div class="traffic-page bill-page">
      ${navigation()}
      <section class="card bill-tools">
        <div class="section-head">
          ${sectionTitle("站点账单", "logs")}
          <button type="button" class="primary" data-bill-action="sync" ${busy || !canSync ? "disabled" : ""}>${icon("repeat")}${busy ? "同步中…" : "同步账单"}</button>
        </div>
        <div class="traffic-top-bar">
          <div class="traffic-range-pills" role="group" aria-label="站点查询时段">
            ${[[1,"今日"],[-1,"昨日"],[2,"近两天"],[7,"近 7 天"],[30,"近 30 天"]].map(([n, name]) =>
              `<button type="button" data-bill-days="${n}" aria-pressed="${!showDates && n === days}" class="${!showDates && n === days ? "accent" : ""}">${name}</button>`).join("")}
            <button type="button" data-bill-action="custom" aria-pressed="${showDates}" class="${showDates ? "accent" : ""}">自选日期</button>
          </div>
          <div class="cluster">
            <select data-bill-filter="client" aria-label="账单线路所属客户端">
              <option value="">全部客户端</option>
              ${Object.entries(apps).map(([k,v]) => `<option value="${k}" ${selected(filter,k)}>${html(v)}</option>`).join("")}
            </select>
            <select data-bill-filter="model" aria-label="按账单模型筛选">
              <option value="">全部模型</option>
              ${[...models].sort().map((m) => `<option value="${html(m)}" ${selected(model,m)}>${html(m)}</option>`).join("")}
            </select>
          </div>
        </div>
        ${showDates ? `<div class="bill-dates">
          <input type="date" aria-label="起始日期" max="${calendar()}" value="${dates?.[0] || calendar(-6)}">
          至 <input type="date" aria-label="结束日期" max="${calendar()}" value="${dates?.[1] || calendar()}">
          <button type="button" data-bill-action="apply">查询</button>
        </div>` : ""}
        <p>每亿费用 = 站内扣费 ÷ 总 Token × 1 亿。在线账单包含同一密钥在其他客户端的用量。</p>
      </section>
      ${rows.length ? rows.map(row).join("") : '<div class="card empty">没有可查询的线路，请先在「线路」添加 API。</div>'}
      <div class="bill-note">人民币按各线路填写的充值价估算，仅在本机保存换算比例。近期样本可能只覆盖部分请求。CSV 按文件内的全部日期统计，优先于该线路的在线账单，仅在本次运行中保留汇总。</div>
    </div>`;
  }

  function handleClick(target) {
    const button = target.closest("[data-bill-action], [data-bill-days]");
    if (!button) return false;
    if (button.dataset.billDays) {
      const next = Number(button.dataset.billDays);
      if (next !== days || showDates) {
        showDates = false;
        dates = null;
        days = next;
        online.clear();
        model = "";
        sync();
      }
      return true;
    }
    switch (button.dataset.billAction) {
      case "trend": {
        const key = sites()[Number(button.dataset.index)]?.key;
        if (expanded.has(key)) expanded.delete(key);
        else expanded.add(key);
        render();
        break;
      }
      case "custom": showDates = true; render(); break;
      case "apply": {
        const [start,end] = Array.from(button.parentElement.querySelectorAll("input"), i => i.value);
        if (!start || !end || start > end || end > calendar() || Date.parse(end) - Date.parse(start) >= 90 * 86400000) {
          notice("请选择截至今日、最多 90 天的有效账单日期。");
          break;
        }
        dates = [start,end];
        days = 0;
        online.clear();
        model = "";
        sync();
        break;
      }
      case "open":
        if (!opened) { opened = true; sync(); }
        break;
      case "sync": sync(); break;
      case "file": button.parentElement.querySelector("[data-bill-file]").click(); break;
      case "remove": {
        const key = sites()[Number(button.dataset.index)]?.key;
        imports.delete(key);
        model = "";
        if (!online.has(key) || online.get(key).loading) sync();
        else render();
        break;
      }
    }
    return true;
  }
  function handleChange(input) {
    if (input.matches("[data-bill-rate]")) {
      const site = sites()[Number(input.dataset.billRate)];
      const rate = input.valueAsNumber;
      if (input.validity.badInput || (input.value && !(rate > 0 && Number.isFinite(rate)))) {
        notice("请填写正数，或清空以移除换算。");
        return true;
      }
      try {
        if (input.value) localStorage.setItem(rateKey(site), String(rate));
        else localStorage.removeItem(rateKey(site));
      } catch { notice("无法在本机保存换算比例。"); }
      render();
    } else if (input.matches("[data-bill-file]")) {
      const site = sites()[Number(input.dataset.billFile)];
      if (site) readFile(input.files?.[0], site.key);
      input.value = "";
    } else if (input.dataset.billFilter === "client") {
      filter = input.value;
      model = "";
      sync();
    } else if (input.dataset.billFilter === "model") {
      model = input.value;
      render();
    } else return false;
    return true;
  }
  return { navigation, layout, handleClick, handleChange, close, active: () => opened };
}
