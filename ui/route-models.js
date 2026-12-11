function createRouteModelEditor({ invoke, html, attr, icon }) {
  const efforts = {
    default: [],
    low: ["low"],
    medium: ["medium"],
    high: ["high"],
    range: ["low", "medium", "high", "xhigh", "max"],
  };
  const effortLabels = { default: "默认", low: "low", medium: "medium", high: "high", range: "low → max" };
  const families = [
    ["openai", "OpenAI", /gpt|openai|codex|(?:^|[/\s-])o[1-9](?:\b|-)/i],
    ["anthropic", "Claude", /claude|anthropic/i],
    ["google", "Gemini", /gemini|gemma|google/i],
    ["deepseek", "DeepSeek", /deepseek/i],
    ["qwen", "Qwen", /qwen|tongyi/i],
  ];
  const familyOf = ({ id, ownedBy }) =>
    families.find(([, , pattern]) => pattern.test(id))?.[0] ||
    families.find(([, , pattern]) => pattern.test(ownedBy || ""))?.[0] || "other";

  function layout(app) {
    return `<fieldset class="line-options full model-editor" data-route-models>
      <legend>模型列表</legend>
      <div class="model-editor-toolbar">
        <div class="cluster">
          <span class="muted" data-model-count></span>
          <button type="button" class="quiet-action" data-model-toggle aria-expanded="false" aria-controls="route-model-picker" hidden></button>
        </div>
        <div class="cluster">
          <button type="button" class="accent" data-model-fetch>${icon("download")}获取模型列表</button>
          <button type="button" data-model-new>${icon("plus")}手动添加</button>
        </div>
      </div>
      <p class="model-fetch-feedback" data-model-feedback role="status" hidden></p>
      <section class="model-picker" id="route-model-picker" aria-label="上游可用模型" data-model-picker hidden>
        <div class="model-picker-header">
          <strong data-model-available></strong>
          <input type="search" data-model-search aria-label="搜索可用模型" placeholder="搜索 gpt、claude、sol、deepseek…">
        </div>
        <div class="cluster model-families" aria-label="按模型家族筛选" data-model-families></div>
        <div class="model-picker-results" data-model-results></div>
        <div class="model-picker-footer">
          <span class="muted" data-model-picked aria-live="polite"></span>
          <button type="button" class="accent" data-model-add>${icon("plus")}添加选中模型</button>
        </div>
      </section>
      <div class="model-editor-grid model-editor-columns" data-model-columns aria-hidden="true" hidden>
        <span>默认</span><span>菜单显示名</span><span>实际请求模型</span><span>上下文窗口</span><span>思考等级</span><span></span>
      </div>
      <div class="model-editor-rows" data-model-rows></div>
      <p class="model-editor-empty muted" data-model-empty>获取上游模型，或手动填写模型 ID。</p>
      ${app === "codex" ? '<p class="model-editor-help muted">修改模型列表并接管后，重启 Codex 即可在菜单中看到新模型。</p>' : ""}
    </fieldset>`;
  }

  function modelRow({ model = "", displayName, contextWindow, reasoningLevels = [], defaultReasoningLevel } = {}) {
    const preset = Object.entries(efforts).find(([, values]) =>
      values.length === reasoningLevels.length && values.every((value) => reasoningLevels.includes(value)))?.[0] || "saved";
    const options = Object.entries(effortLabels)
      .map(([value, label]) => `<option value="${value}" ${preset === value ? "selected" : ""}>${label}</option>`);
    if (preset === "saved") options.push('<option value="saved" selected>已配置</option>');
    return `<div class="model-editor-grid model-editor-row" data-model-row
        data-model-efforts="${attr(JSON.stringify(reasoningLevels))}" data-default-effort="${attr(defaultReasoningLevel)}">
      <input type="radio" name="defaultModel" aria-label="设为默认主模型" title="设为默认主模型" data-model-default>
      <input data-model-name aria-label="菜单显示名" placeholder="${attr(model || "自动使用模型 ID")}" value="${attr(displayName)}">
      <input data-model-id aria-label="实际请求模型" placeholder="输入模型 ID" spellcheck="false" value="${attr(model)}" required>
      <input data-model-context type="number" min="1" step="1" placeholder="可选" aria-label="上下文窗口" value="${attr(contextWindow)}">
      <select data-model-effort aria-label="思考等级">${options.join("")}</select>
      <button type="button" class="icon-button" data-model-remove title="删除模型" aria-label="删除模型">${icon("trash")}</button>
    </div>`;
  }

  function mount(root, app, line) {
    const find = (selector) => root.querySelector(selector);
    const form = root.closest("form");
    const rows = find("[data-model-rows]");
    const picker = find("[data-model-picker]");
    const results = find("[data-model-results]");
    const search = find("[data-model-search]");
    const feedback = find("[data-model-feedback]");
    const fetchButton = find("[data-model-fetch]");
    const toggle = find("[data-model-toggle]");
    let models = [], pending = new Set(), family = "", requestId = 0;
    const configuredRows = () => Array.from(rows.children);
    const rowId = (row) => row.querySelector("[data-model-id]").value.trim();
    const findRow = (id) => configuredRows().find((row) => rowId(row) === id);
    const defaultRadio = (row) => row.querySelector("[data-model-default]");
    const keyFields = ["endpoint", "key", "format"];

    function message(value, error = false) {
      feedback.textContent = value;
      feedback.hidden = !value;
      feedback.classList.toggle("error", error);
    }

    function updateRows() {
      const all = configuredRows();
      if (all.length && !all.some((row) => defaultRadio(row).checked)) {
        defaultRadio(all.find(rowId) || all[0]).checked = true;
      }
      for (const row of all) {
        const id = rowId(row);
        row.classList.toggle("is-default", defaultRadio(row).checked);
        row.querySelector("[data-model-name]").placeholder = id || "自动使用模型 ID";
        defaultRadio(row).setAttribute("aria-label", id ? `设为默认主模型：${id}` : "设为默认主模型");
      }
      find("[data-model-columns]").hidden = !all.length;
      find("[data-model-empty]").hidden = Boolean(all.length);
      find("[data-model-count]").textContent = `已配置 ${all.length} 个模型`;
    }

    function append(config = {}) {
      rows.insertAdjacentHTML("beforeend", modelRow(config));
      return rows.lastElementChild;
    }

    const initial = line?.models?.length ? line.models : line?.model ? [{ model: line.model }] : [];
    for (const config of initial) {
      const row = append(config);
      if (config.model === line?.model) defaultRadio(row).checked = true;
    }
    updateRows();

    function updateSelection() {
      const existing = new Set(configuredRows().map(rowId));
      for (const id of pending) if (existing.has(id)) pending.delete(id);
      find("[data-model-picked]").textContent = `已选 ${pending.size} 个`;
      find("[data-model-add]").disabled = !pending.size;
    }

    function showResults(resetScroll = false) {
      if (picker.hidden) return;
      updateSelection();
      const existing = new Set(configuredRows().map(rowId));
      const keywords = search.value.trim().toLowerCase().split(/\s+/);
      const visible = models.filter(({ id, category }) =>
        (!family || family === category) && keywords.every((term) => id.toLowerCase().includes(term)));
      find("[data-model-available]").textContent = `${models.length} 个可用模型${visible.length === models.length ? "" : ` · 显示 ${visible.length}`}`;
      const top = results.scrollTop;
      results.innerHTML = visible.length ? visible.map(({ id }) => {
        const added = existing.has(id);
        return `<div class="model-picker-row">
          <label title="${attr(id)}"><input type="checkbox" data-model-pick="${attr(id)}" ${added ? "disabled checked" : pending.has(id) ? "checked" : ""}>
            <code class="truncate">${html(id)}</code></label>
          ${added ? '<span class="model-already">已添加</span>' : ""}
          <button type="button" data-model-use="${attr(id)}" aria-label="将 ${attr(id)} 设为默认模型">设为默认</button>
        </div>`;
      }).join("") : `<p class="muted model-picker-empty">${models.length ? "没有符合当前筛选的模型。" : "上游返回了空模型列表。"}</p>`;
      results.scrollTop = resetScroll ? 0 : top;
    }

    function showFamilies() {
      const present = new Set(models.map((model) => model.category));
      const available = [["", "全部"], ...families, ["other", "其他"]].filter(([value]) => !value || present.has(value));
      find("[data-model-families]").innerHTML = available.map(([value, label]) =>
        `<button type="button" aria-pressed="${value === family}" data-model-family="${value}">${label}</button>`).join("");
    }

    function showPicker(open) {
      picker.hidden = !open;
      toggle.setAttribute("aria-expanded", String(open));
      toggle.textContent = open ? "收起可用模型" : `显示 ${models.length} 个可用模型`;
      if (open) showResults();
    }

    function loading(value) {
      fetchButton.disabled = value;
      fetchButton.setAttribute("aria-busy", String(value));
      fetchButton.innerHTML = value ? "正在拉取…" : `${icon("download")}获取模型列表`;
    }

    async function fetchModels() {
      const endpoint = form.elements.endpoint.value.trim();
      const key = form.elements.key.value.trim();
      const format = form.elements.format.value;
      if (!endpoint) {
        message("请先填写 Base URL。", true);
        form.elements.endpoint.focus();
        return;
      }
      const request = ++requestId;
      picker.hidden = true;
      toggle.hidden = true;
      pending.clear();
      loading(true);
      message("正在请求该线路的模型目录…");
      try {
        const found = await invoke("fetch_provider_models", { app, id: line?.id || null, endpoint, key, format });
        if (request !== requestId || !root.isConnected) return;
        models = found.map((model) => ({ ...model, category: familyOf(model) }));
        family = "";
        search.value = "";
        message("");
        showFamilies();
        results.scrollTop = 0;
        toggle.hidden = false;
        showPicker(true);
      } catch (error) {
        if (request === requestId && root.isConnected) message(String(error), true);
      } finally {
        if (request === requestId && root.isConnected) loading(false);
      }
    }

    for (const field of keyFields) {
      form.elements[field].addEventListener("input", () => {
        requestId++;
        picker.hidden = true;
        toggle.hidden = true;
        loading(false);
        message("");
      });
    }
    search.addEventListener("input", () => showResults(true));
    search.addEventListener("keydown", (event) => {
      if (event.key === "Enter") event.preventDefault();
    });

    root.addEventListener("click", ({ target }) => {
      if (target.closest("[data-model-fetch]")) return fetchModels();
      if (target.closest("[data-model-toggle]")) return showPicker(picker.hidden);
      if (target.closest("[data-model-new]")) {
        append().querySelector("[data-model-id]").focus();
      } else if (target.closest("[data-model-remove]")) {
        target.closest("[data-model-row]").remove();
      } else if (target.closest("[data-model-add]")) {
        const existing = new Set(configuredRows().map(rowId));
        for (const model of pending) if (!existing.has(model)) append({ model });
        pending.clear();
      } else if (target.closest("[data-model-use]")) {
        const { modelUse: model } = target.closest("[data-model-use]").dataset;
        const row = findRow(model) || append({ model });
        defaultRadio(row).checked = true;
      } else if (target.closest("[data-model-family]")) {
        family = target.closest("[data-model-family]").dataset.modelFamily;
        for (const button of find("[data-model-families]").children) {
          button.setAttribute("aria-pressed", String(button.dataset.modelFamily === family));
        }
        return showResults(true);
      } else return;
      updateRows();
      showResults();
    });
    root.addEventListener("change", ({ target }) => {
      if (target.matches("[data-model-pick]")) {
        const id = target.dataset.modelPick;
        if (target.checked) pending.add(id);
        else pending.delete(id);
        updateSelection();
      } else if (target.matches("[data-model-default]")) updateRows();
    });
    rows.addEventListener("input", ({ target }) => {
      if (!target.matches("[data-model-id]")) return;
      updateRows();
      showResults();
    });

    return function read() {
      const seen = new Set();
      let model = "";
      const configured = configuredRows().map((row) => {
        const id = rowId(row);
        const context = row.querySelector("[data-model-context]").value;
        if (!id) throw new Error("请填写实际请求模型。");
        if (seen.has(id)) throw new Error(`模型列表中存在重复的 ID：${id}`);
        if (context && (!Number.isSafeInteger(Number(context)) || Number(context) < 1)) {
          throw new Error("上下文窗口须为正整数。");
        }
        seen.add(id);
        if (defaultRadio(row).checked) model = id;
        const effort = row.querySelector("[data-model-effort]").value;
        const reasoningLevels = effort === "saved" ? JSON.parse(row.dataset.modelEfforts) : efforts[effort];
        const defaultReasoningLevel = reasoningLevels.length === 1 ? reasoningLevels[0]
          : reasoningLevels.includes(row.dataset.defaultEffort) ? row.dataset.defaultEffort : null;
        return {
          model: id, displayName: row.querySelector("[data-model-name]").value.trim() || null,
          contextWindow: context ? Number(context) : null, reasoningLevels, defaultReasoningLevel,
        };
      });
      if (app === "codex" && !model) throw new Error("请为 Codex CLI 添加并选择默认主模型。");
      return { model, models: configured };
    };
  }

  return { layout, mount };
}
