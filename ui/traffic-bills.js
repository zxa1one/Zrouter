// Site bills have their own calendar ranges. The traffic monitor's 1.6 s
// refresh is local only, and must never poll a provider's billing endpoint.
function createTrafficBills({ invoke, notice, render, apps, html, icon, sectionTitle, selected, getLines }) {
  let opened = false, days = 7, model = "", filter = "", generation = 0;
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
    const period = days;
    for (const site of queue) online.set(site.key, { loading: true });
    render();
    async function worker() {
      while (queue.length && current === generation) {
        const { app, id, key } = queue.shift();
        let result;
        try {
          const bill = await invoke("z_site_bill", { app, id, days: period });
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

  function row({ site, bill, loading, error, time, usage }, index) {
    const source = bill?.source;
    const sample = source === "newApiRecent";
    const csv = source === "csv";
    const badge = csv ? "CSV 实扣" : sample ? "近期样本" : bill ? "站点实扣" : loading ? "同步中" : "暂无账单";
    const dates = bill && (bill.start === bill.end ? bill.end : `${bill.start} 至 ${bill.end}`);
    const hit = usage?.output != null && usage.cached != null && usage.tokens > usage.output
      ? (usage.cached / (usage.tokens - usage.output) * 100).toFixed(1) + "%" : "—";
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
        <div class="bill-price"><dt>每亿 Token</dt><dd>${usage.tokens > 0 ? money(Number(usage.cost) * 1e8 / usage.tokens) : "—"}</dd></div>
        <div><dt>站内扣费</dt><dd>${money(usage.cost, 6)}</dd></div>
        <div><dt>总 Token</dt><dd>${number(usage.tokens)}</dd></div>
        <div><dt>缓存命中</dt><dd>${hit}</dd></div>
        <div><dt>请求数</dt><dd>${number(usage.requests)}</dd></div>
      </dl>` : `<p class="bill-message">${html(noUsage)}</p>`}
      ${bill ? `<div class="bill-meta">
        <span>${html(dates)} · ${csv ? "整份文件" : sample ? "仅站点返回的近期消费明细" : "站点统计"}${!csv && time ? " · " + html(time) + " 同步" : ""}</span>
        <span>${html(model || (Object.keys(bill.models).length === 1 ? Object.keys(bill.models)[0] : "全部模型"))}</span>
      </div>` : ""}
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
            ${[[1,"今日"],[7,"近 7 天"],[30,"近 30 天"]].map(([n, name]) =>
              `<button type="button" data-bill-days="${n}" aria-pressed="${n === days}" class="${n === days ? "accent" : ""}">${name}</button>`).join("")}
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
        <p>每亿费用 = 站内扣费 ÷ 总 Token × 1 亿。在线账单包含同一密钥在其他客户端的用量。</p>
      </section>
      ${rows.length ? rows.map(row).join("") : '<div class="card empty">没有可查询的线路，请先在「线路」添加 API。</div>'}
      <div class="bill-note">金额为各站扣费额度，未换算充值汇率。近期样本可能只覆盖部分请求。CSV 按文件内的全部日期统计，优先于该线路的在线账单，仅在本次运行中保留汇总。</div>
    </div>`;
  }

  function handleClick(target) {
    const button = target.closest("[data-bill-action], [data-bill-days]");
    if (!button) return false;
    if (button.dataset.billDays) {
      const next = Number(button.dataset.billDays);
      if (next !== days) {
        days = next;
        online.clear();
        model = "";
        sync();
      }
      return true;
    }
    switch (button.dataset.billAction) {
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
    if (input.matches("[data-bill-file]")) {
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
