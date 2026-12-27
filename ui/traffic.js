function createTrafficMonitor({ invoke, notice, toast, render, apps, html, attr, icon, pill, sectionTitle, checked, selected, getLines }) {
  const bills = createTrafficBills({ invoke, notice, render, apps, html, icon, sectionTitle, selected, getLines });
  let stats = null;
  let config = null;
  let range = "today"; // "today" | "24h" | "7d"
  let appFilter = "";
  let trendRange = "24h";
  let rankTab = "session";
  let showAdvanced = false;
  let showCapabilities = true;
  let expandedReqId = "";
  let saving = false;

  // 图片画质预览对比状态（纯内存，不修改本地源文件）
  let previewLoading = false;
  let previewSmart = null;
  let previewDataSaver = null;
  let previewCustom = null;
  let previewSourceDataUrl = "";
  let previewSourceName = "内置中文/终端代码与照片混合样张";

  const modeMeta = [
    {
      id: "raw",
      name: "原始模式",
      desc: "不改写、不探测，100% 原样透传，仅做被动流量统计。",
    },
    {
      id: "smart",
      name: "智能模式",
      badge: "推荐",
      desc: "无损保留原图分辨率与像素，配合增量上下文与兼容压缩。",
    },
    {
      id: "data_saver",
      name: "省流模式",
      desc: "超 1568px 等比缩放 + 高清 JPEG 有损，透明图保留 Alpha。",
    },
    {
      id: "custom",
      name: "自定义模式",
      desc: "独立控制缩放、有损画质、压缩算法、预算与提醒阈值。",
    },
  ];

  const capLabels = {
    incremental_context: "增量上下文",
    files_api: "同源 /v1/files",
    gzip: "Gzip 压缩",
    zstd: "Zstd 压缩",
  };

  const certaintyLabels = {
    confirmed: "实测确认",
    transport_delivered: "传输层已交付",
    estimated: "估算",
    unknown: "未知",
  };

  const attemptKindLabels = {
    primary: "首发",
    file_upload: "文件首传",
    compat_fallback: "兼容回退",
    failover: "跨线切换",
    cancelled_partial: "取消",
  };

  const errorClassLabels = {
    dns_failed: "DNS 失败",
    tcp_connect_failed: "TCP 建连失败",
    tls_handshake_failed: "TLS 握手失败",
    tls_cert_failed: "TLS 证书校验失败",
    connect_timeout: "建连超时",
    upload_interrupted: "上传途中断流",
    response_timeout: "等待响应超时",
    sse_stream_interrupted: "SSE 断流",
    upstream_http_400: "上游 HTTP 400",
    upstream_processing_400: "上游 400 处理失败",
    upstream_auth_failed: "上游鉴权失败",
    upstream_rate_limited: "上游限流 429",
    payload_too_large: "上游 413 请求体超限",
    payload_too_large_blocked_locally: "本地拦截 413 超限（0 B）",
    upstream_http_5xx: "上游 5xx",
    proxy_html_error_page: "网关 HTML 错误页",
    client_cancelled: "客户端取消",
    network_state_changed: "网络状态变化",
  };

  function fmtCertainty(cert) {
    return certaintyLabels[cert] || "估算";
  }

  function fmtSource(src, status) {
    if (src === "local_transport") return `本地 ${status || 502}`;
    if (src === "upstream_http") return `上游 HTTP ${status || "—"}`;
    if (src === "client") return "客户端取消";
    return status ? `HTTP ${status}` : "—";
  }

  function fmtTiming(r) {
    const parts = [];
    if (r.ttfbMs !== null && r.ttfbMs !== undefined) parts.push(`TTFB ${r.ttfbMs}ms`);
    if (r.firstTokenMs !== null && r.firstTokenMs !== undefined) parts.push(`TTFT ${r.firstTokenMs}ms`);
    else if (r.outcome === "succeeded") parts.push("TTFT 未知");
    if (r.latencyMs) parts.push(`总 ${r.latencyMs}ms`);
    return parts.join(" · ");
  }

  function renderStages(r) {
    const { connectMs: ready, ttfbMs: headers, firstTokenMs: first } = r;
    // On an interrupted upload legacy logs store elapsed time to failure.
    const sent = headers == null ? null : r.uploadMs;
    const known = (v) => Number.isFinite(v) && v >= 0;
    const wait = [ready, sent, headers].every(known) ? headers - ready - sent : null;
    const stages = [
      ["发送准备", ready, "含连接池等待或建连"],
      ["本地交付", sent, "交给本机传输层，不代表对端已收完"],
      ["等待响应头", wait, "从本地交付结束到收到响应头"],
      ["首次输出 · 累计", first, "从本次尝试开始到首次有效输出，含推理或工具调用"],
    ];
    if (!stages.some(([, v]) => known(v))) return "";
    return `<div class="traffic-stages">${stages.map(([name, value, hint]) =>
      `<div title="${hint}"><span>${name}</span><b>${known(value) ? value === 0 ? "&lt;1 ms" : value.toLocaleString() + " ms" : "—"}</b></div>`
    ).join("")}</div>`;
  }

  function renderCacheDrops() {
    const drops = stats?.cacheDrops || [];
    if (!drops.length) return "";
    const percentage = (ratio) => (ratio * 100).toFixed(1) + "%";
    return `<section class="traffic-alert-banner cache-drops" role="status">
      <strong>缓存命中率曾连续下降</strong>
      ${drops.map((d) => `<div>
        <span>${new Date(d.time * 1000).toLocaleString("zh-CN", { month:"2-digit", day:"2-digit", hour:"2-digit", minute:"2-digit", hour12:false })} · ${html(apps[d.app] || d.app)} · ${html(d.providerName)} · ${html(d.model)}</span>
        <b>${percentage(d.before)} → ${percentage(d.after)}</b>
        <span>连续 ${d.count} 次低命中，估计少命中 ${d.extraTokens.toLocaleString("zh-CN")} Token</span>
      </div>`).join("")}
      <small>对比同一会话、线路和模型中相邻不超过 2 分钟、输入长度相近的请求。仅提醒，不切线。可检查是否更改了对话前缀或缓存设置。</small>
    </section>`;
  }

  function fmtBytes(bytes) {
    if (bytes === null || bytes === undefined) return "—";
    const raw = Number(bytes || 0);
    const neg = raw < 0;
    const n = Math.abs(raw);
    let text;
    if (n < 1024) text = `${n} B`;
    else if (n < 1024 * 1024) text = `${(n / 1024).toFixed(1)} KiB`;
    else if (n < 1024 * 1024 * 1024) text = `${(n / (1024 * 1024)).toFixed(2)} MiB`;
    else text = `${(n / (1024 * 1024 * 1024)).toFixed(2)} GiB`;
    return neg ? `−${text}` : text;
  }

  function fmtSignedBytes(bytes) {
    if (bytes === null || bytes === undefined) return "不适用";
    const raw = Number(bytes);
    if (raw > 0) return `+${fmtBytes(raw)}`;
    return fmtBytes(raw);
  }

  function fmtPct(v) {
    if (v === null || v === undefined || Number.isNaN(Number(v))) return "不适用";
    return `${Number(v).toFixed(1)}%`;
  }

  function rangeLabel(r) {
    if (r === "7d") return "近 7 天";
    if (r === "24h") return "滚动 24 小时";
    return "今日";
  }

  function defaultConfig() {
    return {
      mode: "smart",
      incrementalContext: true,
      filesApiUpload: false,
      remoteFilesUploadAuthorized: false,
      authorizedFileScopes: [],
      imageOptimization: true,
      allowResize: false,
      allowLossyCompression: false,
      jpegQuality: 85,
      maxImageEdge: 0,
      bodyCompression: "auto",
      largeRequestRetryGuard: true,
      maxRetryBudgetMb: 0,
      oversizeGuardEnabled: true,
      allowOversizeLossyCompression: false,
      allowOversizeSummaryReplacement: false,
      alerts: { enabled: true, singleRequestMb: 20, sessionMb: 500, hourlyMb: 1024, dailyMb: 5120 },
    };
  }

  async function refresh() {
    if (bills.active()) return;
    try {
      const daysCompat = range === "7d" ? 7 : (range === "24h" ? 24 : 1);
      const next = await invoke("z_traffic_stats", { days: daysCompat, range, app: appFilter });
      if (next) {
        stats = next;
        if (next.config) config = next.config;
      }
    } catch (error) {
      notice(error);
    }
  }

  async function saveConfig(next) {
    if (saving) return;
    saving = true;
    render();
    try {
      config = await invoke("z_traffic_config", { config: next });
      await refresh();
      toast("流量优化设置已持久化并实时生效");
    } catch (error) {
      notice(error);
    } finally {
      saving = false;
      render();
    }
  }

  async function clearCache() {
    try {
      const res = await invoke("z_clear_traffic_cache");
      await refresh();
      toast(res?.notice || "已清理本地图片与会话缓存（手动禁用策略已保留，远端文件不会被删除）");
      render();
    } catch (error) {
      notice(error);
    }
  }

  async function resetAutoCapabilities() {
    try {
      const res = await invoke("z_reset_all_auto_capabilities");
      await refresh();
      toast(res?.notice || "已重置自动兼容性记录，用户手动策略已完整保留");
      render();
    } catch (error) {
      notice(error);
    }
  }

  async function clearLogs() {
    try {
      await invoke("z_clear_traffic_logs");
      await refresh();
      toast("已删除历史流量统计记录（优化策略与手动禁用项不受影响）");
      render();
    } catch (error) {
      notice(error);
    }
  }

  async function setCapabilityOverride(scopeKey, capability, decision) {
    try {
      await invoke("z_set_traffic_capability_override", {
        scopeKey,
        capability,
        decision: decision || null,
        reason: decision === "deny" ? "用户手动禁用" : (decision === "allow" ? "用户手动允许" : "恢复自动检测"),
      });
      await refresh();
      toast(decision === "deny" ? "已手动禁用该能力" : (decision === "allow" ? "已手动允许该能力" : "已清除手动策略"));
      render();
    } catch (error) {
      notice(error);
    }
  }

  async function resetSingleCapability(scopeKey, capability, clearManual) {
    try {
      await invoke("z_reset_traffic_capability", { scopeKey, capability, clearManual: Boolean(clearManual) });
      await refresh();
      toast(clearManual ? "已重置该能力的手动与自动记录" : "已重置该能力的自动冷却/不支持记录");
      render();
    } catch (error) {
      notice(error);
    }
  }

  async function toggleFilesScopeAuth(scope, authorize) {
    try {
      config = await invoke("z_authorize_files_scope", { scope, authorize });
      await refresh();
      toast(authorize ? "已授权当前账号与端点使用同源 /v1/files 复用" : "已撤销当前账号的远端文件上传授权");
      render();
    } catch (error) {
      notice(error);
    }
  }

  async function runImagePreview() {
    if (previewLoading) return;
    previewLoading = true;
    render();
    try {
      const dataUrl = previewSourceDataUrl || null;
      const [smartRes, dsRes] = await Promise.all([
        invoke("z_preview_image_optimization", { dataUrl, mode: "smart" }),
        invoke("z_preview_image_optimization", { dataUrl, mode: "data_saver" }),
      ]);
      previewSmart = smartRes;
      previewDataSaver = dsRes;
      if ((config?.mode || "smart") === "custom") {
        previewCustom = await invoke("z_preview_image_optimization", {
          dataUrl,
          mode: "custom",
          allowResize: Boolean(config?.allowResize),
          maxImageEdge: Number(config?.maxImageEdge || 0),
          allowLossy: Boolean(config?.allowLossyCompression),
          jpegQuality: Number(config?.jpegQuality || 85),
        });
      } else {
        previewCustom = null;
      }
      toast("图片压缩效果对比已生成（仅本地内存预览，原文件未改动）");
    } catch (error) {
      notice(error);
    } finally {
      previewLoading = false;
      render();
    }
  }

  async function exportDiagnostics() {
    try {
      const payload = await invoke("z_export_traffic_diagnostics", { range, app: appFilter });
      const text = JSON.stringify(payload, null, 2);
      const blob = new Blob([text], { type: "application/json;charset=utf-8" });
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = `zrouter-traffic-diagnostics-${range}-${new Date().toISOString().slice(0, 10)}.json`;
      document.body.appendChild(a);
      a.click();
      a.remove();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
      toast("已导出脱敏流量诊断报告（不含图片、提示词与凭据）");
    } catch (error) {
      notice(error);
    }
  }

  function renderTopAnswers(s, c, cfg) {
    const top = stats?.topSpender || {};
    const cur = stats?.currentProvider || null;
    const fb = stats?.lastFallback || cur?.lastFallback || null;

    const topSession = top.session;
    const topProvider = top.provider;
    const topModel = top.model;
    const whoHeadline = topProvider
      ? `${topProvider.label || topProvider.key} · ${fmtBytes(topProvider.wireTotalBytes)}`
      : (s.requests ? "暂无显著消耗项" : "当前范围内暂无请求");
    const whoSub = [];
    if (topSession) whoSub.push(`头号会话 ${topSession.label || topSession.key}（${fmtBytes(topSession.wireUploadBytes)}）`);
    if (topModel) whoSub.push(`头号模型 ${topModel.label || topModel.key}`);
    if ((s.failedUploadBytes || 0) > 0) whoSub.push(`失败消耗 ${fmtBytes(s.failedUploadBytes)}`);
    if ((s.rawImageBytes || 0) > 0) whoSub.push(`图片占原始上传 ${fmtPct(s.imageShareRatio)}`);

    const netSaved = s.netSavedBytes ?? s.savedBytes ?? 0;
    const ratioDisplay = s.savedRatioDisplay || fmtPct(s.savedRatio);
    const ratioTone = s.savedRatio === null || s.savedRatio === undefined
      ? ""
      : (netSaved > 0 ? "good" : (netSaved < 0 ? "warn" : ""));

    const hitRate = c.imageLookups > 0 ? `${((c.imageHits / c.imageLookups) * 100).toFixed(1)}%` : "—";
    const eff = cur?.effectivePolicy || null;
    const activeStrategyText = eff
      ? `${modeMeta.find((m) => m.id === eff.mode)?.name || eff.mode} · ${eff.allowResize && eff.maxImageEdge ? `缩放≤${eff.maxImageEdge}px` : "原分辨率"} · ${eff.allowLossy ? "允许有损" : "纯无损"} · 压缩 ${eff.bodyCompression}`
      : `${modeMeta.find((m) => m.id === cfg.mode)?.name || cfg.mode}`;

    return `<section class="traffic-hero-grid" aria-label="首屏核心问答">
      <article class="traffic-hero-card">
        <div class="hero-head">
          <span class="hero-q">1. 谁在耗流量？</span>
          ${(s.failedUploadBytes || 0) > 0 ? pill(`失败开销 ${fmtBytes(s.failedUploadBytes)}`, "warn") : pill(`${s.requests || 0} 次请求`, "")}
        </div>
        <div class="hero-main" title="${attr(whoHeadline)}">${html(whoHeadline)}</div>
        <div class="hero-meta">${whoSub.length ? html(whoSub.join(" · ")) : "发起请求后自动识别高消耗会话、供应商、模型与图片占比。"}</div>
      </article>

      <article class="traffic-hero-card">
        <div class="hero-head">
          <span class="hero-q">2. 实际上传多少？</span>
          ${pill(`净省 ${ratioDisplay}`, ratioTone)}
        </div>
        <div class="hero-main">${fmtBytes(s.wireUploadBytes)} <small class="hero-inline-sub">下载 ${fmtBytes(s.wireDownloadBytes)}</small></div>
        <div class="hero-breakdown">
          <span title="完整发送并收到上游响应，或确认发前失败计 0 B">实测上传 <b>${fmtBytes(s.confirmedUploadBytes ?? s.wireUploadBytes)}</b></span>
          <span title="上传途中断流已交付传输层的字节，或旧版失败估算记录">估算上传 <b>${fmtBytes(s.estimatedUploadBytes || 0)}</b></span>
          ${(s.unknownUploadRequests || 0) > 0 ? `<span class="warn">未知上传 <b>${s.unknownUploadRequests} 次</b></span>` : ""}
          <span>原始基准 <b>${fmtBytes(s.successRawUploadBytes ?? s.rawUploadBytes)}</b></span>
          <span>文件首传 <b>${fmtBytes(s.filesUploadBytes || 0)}</b></span>
          <span>重试(${s.internalRetries ?? s.retryCount ?? 0}次) <b>${fmtBytes(s.retryExtraBytes || 0)}</b></span>
          <span class="${netSaved > 0 ? "good" : (netSaved < 0 ? "warn" : "")}">有效净省 <b>${fmtSignedBytes(s.savedRatio === null ? null : netSaved)}</b></span>
        </div>
        <div class="hero-est-note">TCP/TLS 估算（+4%，单独标注）：<strong>${fmtBytes(s.estimatedTcpTlsTotalBytes)}</strong></div>
        <details class="hero-diag-details">
          <summary>异常阶段与统计准确性说明${((s.networkConnectFailures || 0) + (s.midUploadFailures || 0) + (s.upstreamHttpErrors || 0) + (s.sseInterruptions || 0)) > 0 ? ` · 建连失败 ${s.networkConnectFailures || 0} / 上传断流 ${s.midUploadFailures || 0} / 上游错 ${s.upstreamHttpErrors || 0}` : ""}</summary>
          <div class="hero-diag-grid">
            <span>网络连接失败 <b>${s.networkConnectFailures || 0}</b></span>
            <span>发前失败(0B) <b>${s.preSendFailures || 0}</b></span>
            <span>上传断流 <b>${s.midUploadFailures || 0}</b></span>
            <span>上游 HTTP 错 <b>${s.upstreamHttpErrors || 0}</b></span>
            <span>SSE 断流 <b>${s.sseInterruptions || 0}</b></span>
            <span>内部重试 <b>${s.internalRetries ?? s.retryCount ?? 0}</b></span>
            <span>未知上传请求 <b>${s.unknownUploadRequests || 0}</b></span>
            ${(s.legacyEstimatedFailedRows || 0) > 0 ? `<span class="warn">旧版估算失败 <b>${s.legacyEstimatedFailedRows}</b></span>` : ""}
          </div>
          <p class="hero-accuracy-note">${html(s.accuracyNote || "建连或请求体发送前失败严格计 0 B；中途断流反映本地客户端已交付给传输层的字节，与对端网卡实收可能存在缓冲差异。")}</p>
        </details>
      </article>

      <article class="traffic-hero-card">
        <div class="hero-head">
          <span class="hero-q">3. 哪项优化生效了？</span>
          ${pill(cur ? cur.providerName : "全局策略", "good")}
        </div>
        <div class="hero-strategy">${html(activeStrategyText)}</div>
        <div class="hero-meta">
          <div class="hero-meta-line"><strong>网络少发</strong>：增量 ${s.incrementalRequests || 0} 次 · File ID ${s.filesApiRequests || 0} 次 · 净省 ${fmtSignedBytes(s.savedRatio === null ? null : netSaved)}</div>
          <div class="hero-meta-line"><strong>本地缓存</strong>（免重复编码）：${c.imageHits || 0}/${c.imageLookups || 0}（${hitRate} · ${fmtBytes(c.imageMemoryBytes)}）</div>
        </div>
        ${fb ? `<div class="hero-fallback">
          <div><strong>最近异常/回退追踪</strong>（${html(fb.providerName || "—")} · ${fb.attemptCount || 1} 次尝试${fb.failureStageLabel ? ` · 阶段：${html(fb.failureStageLabel)}` : ""}）</div>
          <div><span>来源：<b>${html(fmtSource(fb.errorSource, fb.finalStatus))}</b></span> · <span>上传：<b>${fb.totalUploadBytes === 0 && (fb.preparedUploadBytes || 0) > 0 ? `0 B（未发出请求体）` : fmtBytes(fb.totalUploadBytes ?? 0)}</b>（${html(fmtCertainty(fb.uploadCertainty))}）</span></div>
          <div><span>首次错误：${html(fb.firstError || "—")}</span> · <span>最终结果：<b>${html(fb.finalOutcome || "—")}</b></span></div>
        </div>` : `<div class="hero-fallback clean">当前范围内无回退或失败错误记录，线路运行平稳。</div>`}
      </article>
    </section>`;
  }

  function renderCapabilitiesCard() {
    const caps = stats?.capabilities || [];
    const cur = stats?.currentProvider || null;
    const filesScope = cur?.authEndpointScope || "";
    const filesAuthed = Boolean(cur?.filesAuthorizedForCurrentScope);

    return `<section class="card">
      <div class="section-head">
        ${sectionTitle("供应商能力矩阵与远端文件授权", "routes")}
        <div class="cluster">
          <button type="button" data-traffic-action="toggle-caps">${showCapabilities ? "收起矩阵" : "展开矩阵"}</button>
          <button type="button" data-traffic-action="reset-auto-caps" title="仅清除自动探测到的不支持与冷却状态，完整保留您的手动禁用/允许项">重置自动兼容性记录</button>
        </div>
      </div>

      ${cur ? `<div class="traffic-files-auth-bar">
        <div class="files-auth-copy">
          <strong>当前线路（${html(cur.providerName)} · ${html(cur.protocol)}）同源 /v1/files 授权</strong>
          <small>${html(stats?.remoteFilesRetentionNotice || "")}</small>
        </div>
        <div class="files-auth-actions">
          ${filesAuthed
            ? `${pill("当前账号已授权", "good")}<button type="button" data-traffic-files-auth="revoke" data-scope="${attr(filesScope)}">撤销此账号授权</button>`
            : `${pill("默认关闭", "")}<button type="button" class="primary" data-traffic-files-auth="grant" data-scope="${attr(filesScope)}">显式授权当前账号</button>`}
        </div>
      </div>` : ""}

      ${showCapabilities ? (caps.length ? `<div class="traffic-cap-list">
        ${caps.map((item) => {
          const capName = capLabels[item.capability] || item.capability;
          const shortScope = String(item.scopeKey || "").split("|").slice(0, 3).join(" · ");
          let statusLabel = "待探测";
          let statusTone = "";
          let reason = "尚未探测";
          if (item.manualOverride) {
            statusLabel = item.manualOverride.decision === "deny" ? "手动禁用" : "手动允许";
            statusTone = item.manualOverride.decision === "deny" ? "warn" : "good";
            reason = item.manualOverride.reason || statusLabel;
          } else if (item.autoState) {
            if (item.autoState.state === "supported") {
              statusLabel = "自动确认支持";
              statusTone = "good";
            } else if (item.autoState.state === "unsupported") {
              statusLabel = "自动不支持";
              statusTone = "warn";
            } else if (item.autoState.state === "cooldown") {
              statusLabel = item.cooldownRemainingSecs > 0 ? `冷却中 ${item.cooldownRemainingSecs}s` : "冷却已到期";
              statusTone = item.cooldownRemainingSecs > 0 ? "warn" : "";
            }
            reason = item.autoState.reason || statusLabel;
          }
          return `<div class="traffic-cap-row">
            <div class="cap-info">
              <strong>${html(capName)} ${pill(statusLabel, statusTone)}</strong>
              <small class="muted" title="${attr(item.scopeKey)}">${html(shortScope)} · ${html(reason)}</small>
            </div>
            <div class="cap-actions">
              <button type="button" data-cap-action="allow" data-scope="${attr(item.scopeKey)}" data-cap="${attr(item.capability)}">允许</button>
              <button type="button" data-cap-action="deny" data-scope="${attr(item.scopeKey)}" data-cap="${attr(item.capability)}">禁用</button>
              <button type="button" data-cap-action="reset-auto" data-scope="${attr(item.scopeKey)}" data-cap="${attr(item.capability)}">重测</button>
              ${item.manualOverride ? `<button type="button" data-cap-action="clear-manual" data-scope="${attr(item.scopeKey)}" data-cap="${attr(item.capability)}">取消手动</button>` : ""}
            </div>
          </div>`;
        }).join("")}
      </div>` : '<div class="muted" style="padding:10px 0">暂无已记录的能力探测项。发起请求后将自动记录增量上下文、Files API、Gzip 与 Zstd 兼容性状态。</div>') : ""}
    </section>`;
  }

  function renderPreviewComparison() {
    if (!previewSmart && !previewDataSaver && !previewLoading) return "";
    const renderCard = (title, item) => {
      if (!item) return "";
      const dims = `${item.originalWidth}×${item.originalHeight} → ${item.outWidth}×${item.outHeight}`;
      return `<div class="traffic-preview-card">
        <div class="preview-head">
          <strong>${html(title)}</strong>
          ${pill(item.wasOptimized ? `省 ${item.savedPct.toFixed(1)}%` : "保持原图", item.wasOptimized ? "good" : "")}
        </div>
        <div class="preview-stats">
          <span>体积：<code>${fmtBytes(item.originalBytes)}</code> → <code>${fmtBytes(item.optimizedBytes)}</code></span>
          <span>尺寸：<code>${html(dims)}</code> · 格式：<code>${html(item.outputMime)}</code></span>
          <span>透明保护：${item.alphaPreserved ? "保留" : "无透明"} · 色彩保护：${item.colorProfilePreserved ? "安全" : "—"}</span>
        </div>
        <small class="muted">${html(item.qualityNotice)}</small>
        ${item.optimizedDataUrl ? `<img class="preview-thumb" src="${attr(item.optimizedDataUrl)}" alt="${attr(title)}预览图" />` : ""}
      </div>`;
    };
    return `<div class="traffic-preview-panel">
      <div class="preview-toolbar">
        <span>对比样本：<strong>${html(previewSourceName)}</strong>（仅本地内存临时计算，绝不修改本地源文件）</span>
        <label class="preview-file-btn">选择本地图片预览<input type="file" accept="image/png,image/jpeg,image/webp" data-traffic-preview-file hidden></label>
      </div>
      ${previewLoading ? '<div class="muted" style="padding:14px 0">正在生成智能无损与省流模式压缩对比…</div>' : `
      <div class="traffic-preview-grid">
        ${renderCard("智能模式（原分辨率 · 纯无损）", previewSmart)}
        ${renderCard("省流模式（≤1568px · 有损对比）", previewDataSaver)}
        ${previewCustom ? renderCard("当前自定义策略", previewCustom) : ""}
      </div>`}
    </div>`;
  }

  function renderTrend() {
    const list = trendRange === "7d" ? (stats?.trend7d || []) : (stats?.trend24h || []);
    if (!list.length) return '<div class="muted" style="padding:18px 0;text-align:center">暂无趋势数据</div>';
    const maxVal = Math.max(1, ...list.map((b) => (b.wireUploadBytes + b.wireDownloadBytes + Math.max(0, b.netSavedBytes ?? b.savedBytes ?? 0))));
    const cols = list.length;
    const step = cols > 12 ? 4 : 1;
    return `
      <div class="traffic-trend-chart" style="--cols:${cols}">
        ${list.map((b, idx) => {
          const label = String(b.label || b.bucket || "");
          const windowLabel = String(b.windowLabel || label);
          const wire = (b.wireUploadBytes || 0) + (b.wireDownloadBytes || 0);
          const netSaved = b.netSavedBytes ?? b.savedBytes ?? 0;
          const saved = Math.max(0, netSaved);
          const wireH = wire > 0 ? Math.max(3, Math.round((wire / maxVal) * 88)) : 0;
          const savedH = saved > 0 ? Math.max(2, Math.round((saved / maxVal) * 88)) : 0;
          const showLabel = idx % step === 0 || idx === cols - 1;
          const failTxt = b.failedRequests ? ` · 失败 ${b.failedRequests} 次` : "";
          const tip = `${windowLabel} · 实传 ${fmtBytes(wire)} · 净省 ${fmtSignedBytes(netSaved)} · ${b.requests} 次${failTxt}`;
          return `<div class="traffic-bar-col" title="${attr(tip)}">
            <div class="traffic-bar-stack">
              ${savedH ? `<div class="traffic-bar-saved" style="height:${savedH}px"></div>` : ""}
              ${wireH ? `<div class="traffic-bar-wire" style="height:${wireH}px"></div>` : ""}
            </div>
            <span>${showLabel ? html(label.slice(-5)) : ""}</span>
          </div>`;
        }).join("")}
      </div>
      <div class="traffic-legend">
        <span><i class="wire"></i>实际网络传输（上传 + 下载）</span>
        <span><i class="saved"></i>成功请求净节省上传流量</span>
      </div>
      ${trendRange === "24h" && stats?.trend24hMeta?.description ? `<div class="traffic-trend-note">${html(stats.trend24hMeta.description)}</div>` : ""}`;
  }

  function renderRankings() {
    const list = stats?.rankings?.[rankTab] || [];
    if (!list.length) return '<div class="muted" style="padding:18px 0;text-align:center">当前筛选范围内暂无流量记录</div>';
    const maxTotal = Math.max(1, ...list.map((r) => r.wireTotalBytes || 0));
    return `<div class="traffic-rank-list">
      ${list.map((row) => {
        const pct = Math.max(2, Math.round(((row.wireTotalBytes || 0) / maxTotal) * 100));
        const rawLabel = row.label || row.key || "未命名";
        const name = rankTab === "app" ? (apps[rawLabel] || rawLabel) : rawLabel;
        const netSaved = row.netSavedBytes ?? row.savedBytes ?? 0;
        const failedBytes = row.failedUploadBytes || 0;
        return `<div class="traffic-rank-row ${failedBytes > 0 ? "has-fail" : ""}">
          <div class="traffic-rank-head">
            <strong title="${attr(row.key || rawLabel)}">${html(name)}</strong>
            <code>${fmtBytes(row.wireTotalBytes)}</code>
          </div>
          <div class="traffic-rank-bar"><span style="width:${pct}%"></span></div>
          <div class="traffic-rank-sub">
            <span>上传 ${fmtBytes(row.wireUploadBytes)}</span>
            <span>下载 ${fmtBytes(row.wireDownloadBytes)}</span>
            ${netSaved !== 0 ? `<span class="${netSaved > 0 ? "good" : "warn"}">净省 ${fmtSignedBytes(netSaved)}</span>` : ""}
            ${row.rawImageBytes ? `<span>图片 ${fmtBytes(row.rawImageBytes)}</span>` : ""}
            ${row.retryExtraBytes ? `<span class="warn">重试 ${fmtBytes(row.retryExtraBytes)}</span>` : ""}
            ${failedBytes ? `<span class="danger">失败开销 ${fmtBytes(failedBytes)}</span>` : ""}
            <span>${row.requests} 次</span>
          </div>
        </div>`;
      }).join("")}
    </div>`;
  }

  function renderRecentTable() {
    const rows = stats?.recent || [];
    if (!rows.length) {
      return '<div class="muted" style="padding:18px 0;text-align:center">当前范围内暂无代理流量记录。启用路由并发起请求后将自动实时统计。</div>';
    }
    return `<div class="traffic-table-wrap"><table class="traffic-table">
      <thead><tr>
        <th>时间</th><th>应用 / 线路 / 模型</th><th>原始基准</th><th>实际上传（确定性）</th><th>下载</th><th>图片 / 重复</th><th>阶段、优化与结果</th>
      </tr></thead>
      <tbody>
        ${rows.map((r, idx) => {
          const rowKey = String(r.requestId || `${r.time}-${idx}`);
          const isOpen = expandedReqId === rowKey;
          const ts = new Date(r.time * 1000).toLocaleTimeString("zh-CN", { hour12: false });
          const tags = [];
          if (r.incrementalUsed) tags.push('<span class="traffic-tag good">增量上下文</span>');
          if (r.filesApiUsed) tags.push('<span class="traffic-tag good">File ID</span>');
          if (r.rawImageBytes > r.optimizedImageBytes && r.optimizedImageBytes > 0) tags.push('<span class="traffic-tag accent">图片优化</span>');
          if (r.wireEncoding && r.wireEncoding !== "identity") tags.push(`<span class="traffic-tag accent">${html(r.wireEncoding)}</span>`);
          if (r.filesUploadBytes > 0) tags.push(`<span class="traffic-tag">首传 ${fmtBytes(r.filesUploadBytes)}</span>`);
          if (r.retryExtraBytes > 0 || r.retryCount > 0) tags.push(`<span class="traffic-tag warn">重试 ${r.retryCount || 1}次</span>`);
          if (r.errorClass && errorClassLabels[r.errorClass]) {
            const tone = r.errorClass === "upstream_processing_400" ? "warn" : "danger";
            tags.push(`<span class="traffic-tag ${tone}">${html(errorClassLabels[r.errorClass])}</span>`);
          } else if (r.failureStageLabel) {
            tags.push(`<span class="traffic-tag danger">${html(r.failureStageLabel)}</span>`);
          }
          if (r.outcome === "failed") tags.push('<span class="traffic-tag danger">失败</span>');
          else if (r.outcome === "cancelled") tags.push('<span class="traffic-tag warn">已取消</span>');
          if (r.legacyEstimatedFailure) tags.push('<span class="traffic-tag warn">旧版估算</span>');
          else if (r.uploadCertainty === "transport_delivered") tags.push('<span class="traffic-tag warn">传输层已交付</span>');
          else if (r.uploadCertainty === "unknown") tags.push('<span class="traffic-tag warn">上传未知</span>');
          else if (r.partialEstimated) tags.push('<span class="traffic-tag warn">部分估算</span>');
          if (r.legacyIncomplete) tags.push('<span class="traffic-tag">旧日志</span>');
          if (!tags.length) tags.push(`<span class="traffic-tag">${html(r.optimizationMode)}</span>`);

          const sentTotal = r.totalUploadBytes ?? ((r.wireRequestBytes || 0) + (r.filesUploadBytes || 0) + (r.retryExtraBytes || 0));
          const preparedTotal = r.preparedUploadBytes ?? sentTotal;
          const netSaved = r.netSavedBytes ?? r.savedBytes ?? 0;
          const isFailed = r.outcome === "failed" || r.outcome === "cancelled";
          const certLabel = fmtCertainty(r.uploadCertainty || (r.partialEstimated ? "estimated" : "confirmed"));
          const timingText = fmtTiming(r);
          const sentSub = isFailed
            ? (sentTotal === 0 && preparedTotal > 0
                ? `<br><small class="good">未发出正文（准备 ${fmtBytes(preparedTotal)}）</small>`
                : `<br><small class="warn">${html(certLabel)} · 失败不计正节省</small>`)
            : (netSaved > 0
                ? `<br><small class="good">${html(certLabel)} · 净省 ${fmtBytes(netSaved)}</small>`
                : (netSaved < 0
                    ? `<br><small class="warn">${html(certLabel)} · 净增 ${fmtBytes(Math.abs(netSaved))}</small>`
                    : `<br><small class="muted">${html(certLabel)}</small>`));

          const attempts = Array.isArray(r.attempts) ? r.attempts : [];
          const activeOpts = [];
          if (r.incrementalUsed) activeOpts.push("增量上下文");
          if (r.filesApiUsed) activeOpts.push("同源 Files API");
          if (r.wireEncoding && r.wireEncoding !== "identity") activeOpts.push(`传输压缩(${r.wireEncoding})`);
          if (r.rawImageBytes > r.optimizedImageBytes && r.optimizedImageBytes > 0) activeOpts.push("图片优化");
          if (!activeOpts.length) activeOpts.push("无改写/透传");

          const detailRow = isOpen ? `<tr class="traffic-detail-row"><td colspan="7">
            <div class="traffic-detail-box">
              ${renderStages(r)}
              <div class="detail-meta-strip">
                <span>线路：<b>${html(r.providerName || "—")}</b>（${html(r.protocol || "—")}）</span>
                <span>结果来源：<b>${html(fmtSource(r.errorSource, r.status))}</b></span>
                <span>失败阶段：<b>${html(r.failureStageLabel || (isFailed ? "未细分" : "无"))}</b></span>
                <span>是否实际上传：<b>${sentTotal > 0 ? `是（${fmtBytes(sentTotal)} / ${html(certLabel)}）` : `否（0 B，准备 ${fmtBytes(preparedTotal)}）`}</b></span>
                <span>重试/切线：<b>${r.retryCount > 0 ? `是（${r.retryCount} 次，额外 ${fmtBytes(r.retryExtraBytes || 0)}）` : "否"}</b></span>
                <span>生效优化：<b>${html(activeOpts.join(" + "))}</b></span>
              </div>
              ${r.legacyEstimatedFailure ? '<div class="detail-legacy-note">此记录由 V3.0.0 写入并标记为估算；V3.0.1 保留原记录不伪造还原，新产生的建连失败已精确计为 0 B。</div>' : ""}
              ${attempts.length ? `<div class="detail-attempts">
                ${attempts.map((a) => {
                  const kindName = attemptKindLabels[a.kind] || a.kind;
                  const stageName = a.failureStageLabel || (a.status >= 200 && a.status < 300 ? "正常完成" : (a.status ? `HTTP ${a.status}` : "传输阶段"));
                  const aCert = fmtCertainty(a.uploadCertainty || (a.isEstimated ? "estimated" : "confirmed"));
                  return `<div class="detail-attempt-item">
                    <code>#${a.attemptIndex} ${html(kindName)}</code>
                    <span>阶段：<b>${html(stageName)}</b></span>
                    <span>上传：<code>${fmtBytes(a.wireUploadBytes)}</code> / 准备 <code>${fmtBytes(a.preparedUploadBytes ?? a.wireUploadBytes)}</code>（${html(aCert)}）</span>
                    <span>响应：<code>${html(fmtSource(a.errorSource, a.status))}</code></span>
                    ${a.errorSummary ? `<span class="detail-err">${html(a.errorSummary)}</span>` : ""}
                  </div>`;
                }).join("")}
              </div>` : '<div class="muted" style="font-size:11px">无多段尝试明细（旧版日志或单次直发）。</div>'}
            </div>
          </td></tr>` : "";

          return `<tr class="traffic-row-toggle ${isOpen ? "expanded" : ""}" data-traffic-row="${attr(rowKey)}" title="点击展开/收起阶段与尝试明细">
            <td><code>${ts}</code></td>
            <td><strong>${html(apps[r.app] || r.app)}</strong> · ${html(r.providerName)}<br><small class="muted">${html(r.model || "—")} · ${html(fmtSource(r.errorSource, r.status))}${timingText ? ` · ${html(timingText)}` : ""}</small></td>
            <td><code>${fmtBytes(r.rawRequestBytes)}</code></td>
            <td><code>${r.uploadCertainty === "unknown" ? "未知" : fmtBytes(sentTotal)}</code>${sentSub}</td>
            <td><code>${fmtBytes(r.responseBytes)}</code></td>
            <td>${r.imageCount ? `${r.imageCount} 张 / 重复 ${r.duplicateImageCount}` : '<span class="muted">—</span>'}</td>
            <td><div class="traffic-tags">${tags.join("")}</div></td>
          </tr>${detailRow}`;
        }).join("")}
      </tbody>
    </table></div>`;
  }

  function layout() {
    if (bills.active()) return bills.layout();
    const s = stats?.summary || {};
    const c = stats?.cache || {};
    const cfg = { ...defaultConfig(), ...(config || {}) };
    const alerts = stats?.alerts || [];
    const expanded = showAdvanced || cfg.mode === "custom";

    return `<div class="traffic-page">
      ${bills.navigation()}
      <div class="traffic-top-bar">
        <div class="traffic-range-pills" role="group" aria-label="时间范围">
          ${[["today", "今日"], ["24h", "滚动 24 小时"], ["7d", "近 7 天"]].map(([k, label]) =>
            `<button type="button" data-traffic-range="${k}" class="${range === k ? "primary" : ""}">${label}</button>`
          ).join("")}
        </div>
        <div class="cluster">
          <select data-traffic-filter="app" aria-label="按应用筛选">
            <option value="" ${selected(appFilter, "")}>全部客户端</option>
            ${Object.entries(apps).map(([k, v]) => `<option value="${k}" ${selected(appFilter, k)}>${html(v)}</option>`).join("")}
          </select>
          <button type="button" data-traffic-action="export-diag">导出脱敏诊断</button>
        </div>
      </div>

      ${alerts.length ? `<section class="traffic-alert-banner" role="status">
        <strong>异常流量提醒（仅提醒，未中断正在运行的任务）</strong>
        ${alerts.slice(0, 3).map((a) => `<small>• ${html(a.detail)}</small>`).join("")}
      </section>` : ""}

      ${renderCacheDrops()}
      ${renderTopAnswers(s, c, cfg)}

      <section class="card">
        <div class="section-head">
          ${sectionTitle("流量优化模式与图片画质控制", "bolt")}
          <div class="cluster">
            <button type="button" data-traffic-action="preview-image" ${previewLoading ? "disabled" : ""}>${previewLoading ? "对比生成中…" : "预览/对比压缩效果"}</button>
            <button type="button" data-traffic-action="toggle-advanced">${expanded ? "收起精细参数" : "展开参数与阈值"}</button>
            <button type="button" data-traffic-action="clear-cache" title="仅清理本地内存图片与会话缓存，不清除手动禁用项，不宣称删除远端文件">清理本地图片缓存</button>
          </div>
        </div>
        <div class="traffic-modes" role="group" aria-label="流量优化模式">
          ${modeMeta.map((m) => `<button type="button" class="traffic-mode-card" data-traffic-mode="${m.id}" aria-pressed="${cfg.mode === m.id}" ${saving ? "disabled" : ""}>
            <strong>${html(m.name)}${m.badge ? `<span class="traffic-mode-badge">${m.badge}</span>` : ""}</strong>
            <small>${html(m.desc)}</small>
          </button>`).join("")}
        </div>
        ${cfg.mode === "data_saver" ? `<div class="traffic-quality-notice">${html(stats?.dataSaverQualityNotice || "")}</div>` : ""}
        ${cfg.mode !== "raw" ? (() => {
          const curLim = stats?.currentProvider?.learnedPayloadLimit || null;
          const limText = curLim
            ? `已学习「${stats.currentProvider.providerName}」单次上限 ${(curLim.limitBytes / 1_000_000).toFixed(1)} MB（${curLim.enforcementStageLabel}，安全目标 ${(curLim.safeTargetBytes / 1_000_000).toFixed(2)} MB）`
            : "";
          return `<div class="traffic-oversize-strip">
            <div class="traffic-oversize-head">
              <strong>超大上下文 413 保护与授权</strong>
              <div class="cluster">
                ${limText ? pill(limText, "warn") : pill("默认纯无损 · 不静默降画质或删图", "")}
              </div>
            </div>
            <div class="traffic-oversize-toggles">
              <label class="switch toggle traffic-oversize-item">
                <input type="checkbox" role="switch" data-oversize-toggle="oversizeGuardEnabled" ${checked(cfg.oversizeGuardEnabled !== false)} ${saving ? "disabled" : ""}>
                <span class="traffic-oversize-copy">
                  <span>启用超限保护与防重复 413 拦截</span>
                  <small>自动记忆线路请求体上限，避免超限请求反复失败重试</small>
                </span>
              </label>
              <label class="switch toggle traffic-oversize-item">
                <input type="checkbox" role="switch" data-oversize-toggle="allowOversizeLossyCompression" ${checked(cfg.allowOversizeLossyCompression)} ${saving ? "disabled" : ""}>
                <span class="traffic-oversize-copy">
                  <span>超限时授权对较早历史图片分级压缩</span>
                  <small>始终保留当前轮原图，仅在无损优化后仍超限时生效</small>
                </span>
              </label>
              <label class="switch toggle traffic-oversize-item">
                <input type="checkbox" role="switch" data-oversize-toggle="allowOversizeSummaryReplacement" ${checked(cfg.allowOversizeSummaryReplacement)} ${saving ? "disabled" : ""}>
                <span class="traffic-oversize-copy">
                  <span>超限时授权以已有文字摘要替代较早历史图片</span>
                  <small>仅复用上下文已有可靠描述，不生成空占位符，不调额外付费接口</small>
                </span>
              </label>
            </div>
            <p class="traffic-oversize-note">${html(stats?.oversizeOptimizationNotice || "正常请求保持原分辨率与无损；仅在超过当前线路已确认请求体上限且获得上方显式授权时，才会对较早历史图片分级压缩或复用上下文已有文字摘要。")}</p>
          </div>`;
        })() : ""}
        ${renderPreviewComparison()}
        ${expanded ? `<form id="traffic-config-form" class="traffic-config-grid">
          <label class="switch toggle"><input type="checkbox" role="switch" name="incrementalContext" ${checked(cfg.incrementalContext)}>启用 Responses 增量上下文（previous_response_id，尊重 store=false，502 有限冷却）</label>
          <label class="switch toggle"><input type="checkbox" role="switch" name="imageOptimization" ${checked(cfg.imageOptimization)}>启用图片优化（默认无损优先，变大自动保留原图，不改源文件）</label>
          <label class="switch toggle"><input type="checkbox" role="switch" name="allowResize" ${checked(cfg.allowResize)}>允许等比缩放图片（与 JPEG 有损压缩独立控制）</label>
          <label>最长边分辨率上限（开启缩放时生效）<select name="maxImageEdge">
            ${[[0, "保持原始分辨率（不缩放）"], [1024, "1024 px（极致省流）"], [1568, "1568 px（省流推荐）"], [2048, "2048 px（代码/文档高清晰）"], [2560, "2560 px（超清）"]].map(([v, t]) => `<option value="${v}" ${selected(Number(cfg.maxImageEdge ?? 0), v)}>${t}</option>`).join("")}
          </select></label>
          <label class="switch toggle"><input type="checkbox" role="switch" name="allowLossyCompression" ${checked(cfg.allowLossyCompression)}>允许 JPEG 有损压缩（仅对无透明通道图片生效，独立于缩放）</label>
          <label>有损压缩清晰度（50–95）<input type="number" name="jpegQuality" min="50" max="95" value="${cfg.jpegQuality ?? 85}"></label>
          <label>请求体传输压缩<select name="bodyCompression">
            ${[["auto", "自动兼容（优先 gzip/zstd，拒收自动记忆并回退明文）"], ["gzip", "Gzip（兼容优先）"], ["zstd", "Zstd（高压缩比）"], ["off", "关闭请求体压缩"]].map(([v, t]) => `<option value="${v}" ${selected(cfg.bodyCompression || "auto", v)}>${t}</option>`).join("")}
          </select></label>
          <label>单次逻辑请求总上传预算（MiB，0=自动 2.5×）<input type="number" name="maxRetryBudgetMb" min="0" max="2048" value="${cfg.maxRetryBudgetMb ?? 0}"></label>
          <label class="switch toggle full"><input type="checkbox" role="switch" name="largeRequestRetryGuard" ${checked(cfg.largeRequestRetryGuard)}>大请求（≥10 MiB）重传保护，与全链路字节/次数/截止时间预算联合防雪崩</label>
          <div class="full">
            <label class="switch toggle" style="margin-bottom:8px"><input type="checkbox" role="switch" name="alertsEnabled" ${checked(cfg.alerts?.enabled !== false)}>开启异常流量桌面提醒（支持调整、去重与 30 分钟冷却，只提醒不中断任务）</label>
            <div class="traffic-thresholds">
              <label>单次请求阈值（MiB）<input type="number" name="singleRequestMb" min="1" max="10000" value="${cfg.alerts?.singleRequestMb ?? 20}"></label>
              <label>单会话阈值（MiB）<input type="number" name="sessionMb" min="10" max="500000" value="${cfg.alerts?.sessionMb ?? 500}"></label>
              <label>近 1 小时阈值（MiB）<input type="number" name="hourlyMb" min="10" max="500000" value="${cfg.alerts?.hourlyMb ?? 1024}"></label>
              <label>单日总阈值（MiB）<input type="number" name="dailyMb" min="50" max="1000000" value="${cfg.alerts?.dailyMb ?? 5120}"></label>
            </div>
          </div>
          <div class="actions full">
            <button type="submit" class="primary" ${saving ? "disabled" : ""}>保存流量优化设置</button>
            <small class="muted">设置保存在本地 SQLite，重启后自动恢复；随时可切回「原始模式」一键回滚。</small>
          </div>
        </form>` : ""}
      </section>

      ${renderCapabilitiesCard()}

      <div class="traffic-two-col">
        <section class="card">
          <div class="section-head">
            ${sectionTitle("流量趋势", "pulse")}
            <div class="cluster">
              <button type="button" data-traffic-trend="24h" class="${trendRange === "24h" ? "primary" : ""}">近 24 小时</button>
              <button type="button" data-traffic-trend="7d" class="${trendRange === "7d" ? "primary" : ""}">近 7 天</button>
            </div>
          </div>
          ${renderTrend()}
        </section>

        <section class="card">
          <div class="section-head">
            ${sectionTitle(`${rangeLabel(range)}流量排行（含失败开销）`, "logs")}
            <div class="cluster">
              ${[["session", "会话"], ["provider", "供应商"], ["model", "模型"], ["app", "应用"]].map(([k, label]) =>
                `<button type="button" data-traffic-rank="${k}" class="${rankTab === k ? "primary" : ""}">${label}</button>`
              ).join("")}
            </div>
          </div>
          ${renderRankings()}
        </section>
      </div>

      <section class="card">
        <div class="section-head">
          ${sectionTitle(`近期逻辑请求明细（${rangeLabel(range)}）`, "terminal")}
          <div class="cluster">
            <button type="button" data-traffic-action="clear-logs" title="仅删除历史流量统计日志，不影响优化配置或手动禁用项">删除流量历史</button>
          </div>
        </div>
        ${renderRecentTable()}
        <p class="traffic-footnote">
          核算口径：<strong>原始基准</strong>按每条成功逻辑请求计一次；<strong>实际发送</strong>包含首发、文件首传、兼容回退与跨线路重试的全部实测字节；失败/取消请求绝不产生正节省，净节省允许为负；<strong>本地缓存命中</strong>表示免重复解码编码，与实际网络少发字节分开统计；<strong>TCP/TLS 估算（+4%）</strong>单独标注。日志默认保留 30 天（上限 5 万条）并自动后台清理，绝不保存用户图片、提示词或凭据。
        </p>
      </section>
    </div>`;
  }

  function handleClick(target) {
    if (bills.handleClick(target)) return true;
    if (target.closest("[data-traffic-overview]")) {
      bills.close();
      render();
      refresh().then(render);
      return true;
    }
    const rowToggle = target.closest("[data-traffic-row]");
    if (rowToggle) {
      const key = rowToggle.dataset.trafficRow || "";
      expandedReqId = expandedReqId === key ? "" : key;
      render();
      return true;
    }
    const rangeBtn = target.closest("[data-traffic-range]");
    if (rangeBtn) {
      range = rangeBtn.dataset.trafficRange || "today";
      refresh().then(render);
      return true;
    }
    const modeBtn = target.closest("[data-traffic-mode]");
    if (modeBtn) {
      const nextMode = modeBtn.dataset.trafficMode;
      const base = { ...defaultConfig(), ...(config || {}) };
      if (nextMode === "custom") showAdvanced = true;
      saveConfig({ ...base, mode: nextMode });
      return true;
    }
    const trendBtn = target.closest("[data-traffic-trend]");
    if (trendBtn) {
      trendRange = trendBtn.dataset.trafficTrend;
      render();
      return true;
    }
    const rankBtn = target.closest("[data-traffic-rank]");
    if (rankBtn) {
      rankTab = rankBtn.dataset.trafficRank;
      render();
      return true;
    }
    const filesAuthBtn = target.closest("[data-traffic-files-auth]");
    if (filesAuthBtn) {
      const scope = filesAuthBtn.dataset.scope || "";
      const authorize = filesAuthBtn.dataset.trafficFilesAuth === "grant";
      toggleFilesScopeAuth(scope, authorize);
      return true;
    }
    const capBtn = target.closest("[data-cap-action]");
    if (capBtn) {
      const act = capBtn.dataset.capAction;
      const scopeKey = capBtn.dataset.scope || "";
      const cap = capBtn.dataset.cap || "";
      if (act === "allow") setCapabilityOverride(scopeKey, cap, "allow");
      else if (act === "deny") setCapabilityOverride(scopeKey, cap, "deny");
      else if (act === "clear-manual") setCapabilityOverride(scopeKey, cap, null);
      else if (act === "reset-auto") resetSingleCapability(scopeKey, cap, false);
      return true;
    }
    const actBtn = target.closest("[data-traffic-action]");
    if (actBtn) {
      const act = actBtn.dataset.trafficAction;
      if (act === "toggle-advanced") {
        showAdvanced = !showAdvanced;
        render();
      } else if (act === "toggle-caps") {
        showCapabilities = !showCapabilities;
        render();
      } else if (act === "clear-cache") {
        clearCache();
      } else if (act === "reset-auto-caps") {
        resetAutoCapabilities();
      } else if (act === "clear-logs") {
        clearLogs();
      } else if (act === "preview-image") {
        runImagePreview();
      } else if (act === "export-diag") {
        exportDiagnostics();
      }
      return true;
    }
    return false;
  }

  function handleChange(target) {
    if (bills.handleChange(target)) return true;
    if (target.matches("[data-traffic-preview-file]")) {
      const file = target.files?.[0];
      if (!file) return true;
      const reader = new FileReader();
      reader.onload = () => {
        if (typeof reader.result === "string") {
          previewSourceDataUrl = reader.result;
          previewSourceName = file.name || "本地预览图";
          runImagePreview();
        }
      };
      reader.readAsDataURL(file);
      return true;
    }
    if (target.matches("[data-oversize-toggle]")) {
      const field = target.dataset.oversizeToggle;
      if (field) {
        const base = { ...defaultConfig(), ...(config || {}) };
        saveConfig({ ...base, [field]: Boolean(target.checked) });
      }
      return true;
    }
    if (!target.matches("[data-traffic-filter]")) return false;
    if (target.dataset.trafficFilter === "app") appFilter = target.value || "";
    refresh().then(render);
    return true;
  }

  function handleSubmit(form) {
    if (form.id !== "traffic-config-form") return false;
    const fd = new FormData(form);
    const prev = { ...defaultConfig(), ...(config || {}) };
    const next = {
      ...prev,
      mode: "custom",
      incrementalContext: fd.get("incrementalContext") === "on",
      imageOptimization: fd.get("imageOptimization") === "on",
      allowResize: fd.get("allowResize") === "on",
      allowLossyCompression: fd.get("allowLossyCompression") === "on",
      jpegQuality: Number(fd.get("jpegQuality") || 85),
      maxImageEdge: Number(fd.get("maxImageEdge") ?? 0),
      bodyCompression: String(fd.get("bodyCompression") || "auto"),
      largeRequestRetryGuard: fd.get("largeRequestRetryGuard") === "on",
      maxRetryBudgetMb: Number(fd.get("maxRetryBudgetMb") || 0),
      alerts: {
        enabled: fd.get("alertsEnabled") === "on",
        singleRequestMb: Number(fd.get("singleRequestMb") || 20),
        sessionMb: Number(fd.get("sessionMb") || 500),
        hourlyMb: Number(fd.get("hourlyMb") || 1024),
        dailyMb: Number(fd.get("dailyMb") || 5120),
      },
    };
    saveConfig(next);
    return true;
  }

  return {
    closeBills: bills.close,
    refresh,
    layout,
    handleClick,
    handleChange,
    handleSubmit,
    hasAlerts: () => Boolean(stats?.alerts?.length),
  };
}
