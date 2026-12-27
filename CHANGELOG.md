# Zrouter 更新日志

本文件记录 Zrouter 各正式版本的核心变更、兼容性说明以及升级/回滚指引。

## V3.1.0（包版本 `3.1.0`）

### 缓存提醒、分阶段测速与账单趋势

- **缓存提醒**　按客户端、线路、模型和会话分析最近的成功请求。仅在长上下文连续出现低命中时提醒，显示估计少命中的 Token 数。实际扣费以站点账单为准。
- **分阶段测速**　记录 HTTP 请求的发送准备、本地交付、等待响应头和累计首次有效输出耗时。各次尝试独立计时，旧日志不补估值。
- **账单趋势**　新增昨日、近两天和自选日期查询，支持每日每亿 Token 费用、命中率和模型累计消费。按线路填写人民币充值价后可查看折算成本。30 天预估只使用可核对的完整自然日。
- **兼容性**　保留现有选线与接管设置，不新增自动切线、自动重放或上下文改写。仅有流量表的旧数据库仍可导出诊断。

## V3.0.6（包版本 `3.0.6`）

### 站点真实账单「每亿 Token 费用」核对与全界面导航排版升级

1. **「流量与计费 → 每亿 Token 费用」站点实扣账单模块（`route_desktop/site_bill.rs` / `ui/traffic-bills.js` / `ui/traffic.css`）**
   - 新增独立「每亿 Token 费用」子页，按已配置线路直接向各 API 站点同源只读接口拉取真实站内扣费与 Token 用量，按同一批记录精确核算 `每亿费用 = 站内扣费 ÷ 总 Token × 100,000,000`，支持今日 / 近 7 天 / 近 30 天以及按客户端、按模型并排对比每亿单价、站内扣费、总 Token、缓存命中率与请求数。
   - **区分真实账单口径**：自动兼容 Sub2API 站点 `/v1/usage` 实扣（`actual_cost`，标为「站点实扣」）与 New API 站点 `/api/log/token` + `/api/status` 消费明细（标为「近期样本」）；接口不可用、仅返回余额或缺少实扣字段时明确说明原因，绝不用模型参考价填补。
   - **支持本机账单 CSV 导入**：每条线路卡片支持独立导入、替换或移除站点导出的 UTF-8 用量明细 CSV（≤ 16 MB，纯本机解析、仅在当前运行期保留内存汇总），按 `Billed Cost` 与全量 Token 汇总，优先于在线账单。
   - **严格安全与并发防护**：仅向已配置线路同源发起只读 GET 请求，不调用模型、不跟随 HTTP 重定向、远程站点强制 HTTPS、防止自环回转发、绝不泄露 API Key，且快速切换时段或退出页面时自动丢弃乱序晚到的旧响应。

2. **侧边栏精简重排与桌面整体排版去拥挤优化（`ui/index.html` / `ui/app.js` / `ui/style.css` / `ui/traffic.js` / `ui/traffic.css` / `ui/authenticity.css`）**
   - 精简全部 6 个侧边栏栏目标题并将「线路」调整至「路由服务设置」上方，新导航顺序为：`控制中心` → `客户端` → `模型鉴真` → `流量与计费` → `线路` → `路由服务设置`。
   - 重构「流量优化模式与图片画质控制」中的「超大上下文 413 保护与授权」区块：将原先横向挤压的三枚开关改造为独立分行的纵向子卡片（标题 + 辅助说明 + 独立底部提示），彻底消除文字拥挤，深浅色主题及 880 px 窄窗口均清晰易读。
   - 全面优化全局行高、卡片与区块留白、设置页分组分隔线、模型鉴真卡片间距以及流量核心指标卡两列对齐网格，缓解长页面文字密集感。

## V3.0.5（包版本 `3.0.5`）

### Codex 同一会话「官方直连 ↔ 第三方路由」双向切换无缝兼容

1. **Codex 离线会话兼容自动修复与手动全量修复（`route_desktop/codex_session_repair.rs` / `route_desktop.rs` / `ui/app.js`）**
   - 彻底解决通过 Zrouter 第三方线路触发 Codex 远程压缩后，切回官方直连出现 `The encrypted content for item cmp_... could not be verified. Reason: Encrypted content could not be decrypted or parsed.` 的问题。
   - 在断开 Codex 接管、停止路由或退出恢复时，自动扫描最近 30 天内活跃的 Codex rollout 文件（带 3 秒时间预算，不阻塞退出），将结构化 `compacted.payload.replacement_history` 与 `response_item.payload` 中的 `ccswitch-compaction-v1:` 压缩密文还原为官方直连与所有 Zrouter 线路通用的标准摘要消息，并同步清理远程压缩专属 metadata 与第三方 `ccswitch-*` 思维链密文。
   - **严格保索引安全写入**：逐行 JSON 校验后通过行末空白填充保持原字节长度与行数不变，确保 Codex `thread_history_1.sqlite` 的 `rollout_ordinal` 与 `rollout_byte_offset` 索引完全对齐；绝不改动 OpenAI 原生 `gAAAA...` 密文与普通对话文本；同目录临时文件 + `sync_all` + 原子替换，完全幂等。
   - 在桌面端「客户端接入 → Codex CLI」卡片新增 **「修复会话兼容」** 按钮（`z_repair_codex_sessions`），支持随时一键全量扫描并修复 `sessions/` 与 `archived_sessions/` 下的历史会话。

2. **Codex WebSocket 长连接密文整流与无感重试（`proxy/codex_ws.rs` / `proxy/opaque_state_rectifier.rs`）**
   - 补齐「官方直连 → Zrouter WebSocket 长连接」方向的密文兼容：当 `response.create` 携带异源 `compaction` / `reasoning` 密文或加密工具片段时，在收到首个有效输出前缓冲生命周期帧（`response.created` / `response.in_progress` / `response.queued`）。
   - 若上游以 `invalid_encrypted_content`、`could not be verified` 或对未知压缩条目的 400/422 拒收，自动丢弃已缓冲生命周期帧、按 `opaque_state_rectifier` 规则整流历史并在同一 WebSocket 连接上无感重试；子 agent 加密任务不可解密时返回清晰中文错误提示；关闭整流开关时原样透传不重试。

## V3.0.4（包版本 `3.0.4`）

### 超大上下文请求体保护与跨路线切换兼容

1. **智能请求体大小保护与 HTTP 413 精准学习（`proxy/traffic_optimizer/size_guard.rs`）**
   - 在实际上传之前统一核验原始请求大小、图片优化后大小、压缩传输体大小以及当前供应商已学习的单次请求体上限；限制记录按 `(provider, origin, base_path, account)` 隔离持久化到 SQLite（`zrouter_provider_payload_limits`），绝不将某条线路（如 GPT1 的 64 MB）限制误用到其他线路。
   - 严格区分十进制 `MB`（1,000,000 B）与二进制 `MiB`（1,048,576 B），并识别上游是在压缩线上体积校验（`wire`）还是解压后明文校验（`decompressed`，覆盖「Zstd 压缩后 < 64 MB 但上游解压后仍返回 413」场景）；仅限制传输体积（`wire`）且无损 `gzip/zstd` 压缩后已满足安全上限时，绝不提前触发有损图片优化；为 64 MB 限制自动预留安全余量至 **56.96 MB**（≈ 54.32 MiB，落在 55–58 MB 安全区间）。
   - 明确区分 HTTP 413 请求体字节超限与模型 Token 上下文窗口超限（`context_length_exceeded`）及网络故障；保留已有 nginx HTML 413 兜底提示的同时，对 Zrouter 识别的 413 返回清晰的中文说明与可操作建议。

2. **跨请求超限防重复上传保护（`OversizeRejectionCache`）**
   - 按 `供应商 + 账号 + 端点 + 会话哈希 + 请求内容指纹 + 授权策略 + 限制值` 隔离建立短期失败拦截缓存（仅存哈希指纹，绝不记录用户图片、提示词或凭据）。
   - 当客户端反复重发同一必败 413 大包时，第 2 次起在本地直接拦截（**0 B 上传**）；新消息、内容变化、切线、限制刷新或用户开启授权后立即重新评估，绝不误伤正常请求。

3. **受用户显式授权控制的历史图片分级优化（`image_opt.rs` / `size_guard.rs`）**
   - 智能模式默认保持原分辨率无损，两项超限授权开关（`allowOversizeLossyCompression`、`allowOversizeSummaryReplacement`）默认全部关闭；**未获授权时绝不静默降画质、缩放或删图**。
   - **当前轮图片精准边界保护（第二轮 P0 修复）**：按协议语义与工具调用链（Responses、Chat Completions、Anthropic Messages、Gemini Native 与 WebSocket）判定真实用户轮次边界；`reasoning`、工具调用/返回与中间进度回复绝不开启新轮，连续 `user` 条目自动合并为当前轮，任务期间工具返回的截图同等受保护，缺少明确闭合边界或异常消息顺序时保守保护全部原图。
   - **历史图片摘要替代强关联校验（第二轮 P0 修复）**：彻底移除按相邻位置与文本长度猜测摘要的启发式逻辑；仅当上下文中存在带明确图片内容 SHA-256 哈希前缀（≥ 8 位）或全局唯一 `image_id` 锚定的结构化视觉描述，且通过进度话术/代码/终端日志/报错/截断/损坏内容过滤时才允许替代，并杜绝单段回答复用到多张图片；无法可靠匹配时一律保留原图，严禁空占位符或擅自调用额外付费接口，且至少保留 2 张历史图片。
   - 获得授权且请求超出线路限制时，仅对较早历史图片按档位渐进压缩（各档位从原图直出，杜绝多代 JPEG 叠压；达标即停以保留尽可能多的原图清晰度），始终 100% 保护当前轮上传原图、全部用户文字、系统/开发者指令、代码、文档及完整配对顺序的工具调用结果；同步将 `ImageOptCache` 容量上限调至 512 项（总内存仍受 128 MiB 硬顶约束），消除多图多档位长会话的缓存抖动。

4. **官方额度 ↔ 第三方路由双向切换兼容与 WebSocket/HTTP 共享保护（`codex_direct.rs` / `codex_ws.rs` / `control.rs`）**
   - 修复 V3.0.3 开启长连接时在已有 ChatGPT 官方登录的情况下仍强制改写为 `model_provider = "custom"` 导致的会话桶割裂问题：保留内置 `openai` 会话桶（通过 `openai_base_url` 指向本地代理），使官方额度与第三方线路之间切换时原有会话保持可续接，同时保留智能模式默认开启长连接、手动关闭持久记忆及不兼容回退 HTTP 的原有能力。
   - **响应归属跨重启持久化与切线即时断连（第二轮 P0 修复）**：将 `ResponseIdProvenance` 持久化到 SQLite（`zrouter_response_provenance`，仅存响应 ID 哈希，保留 7 天），并增加单作用域失效拒绝追踪（`mark_rejected_for_scope`），在 Zrouter 重启、缓存过期或遇到官方直连期间产生的未知响应引用时仍可安全触发完整上下文恢复而不误伤同线路正常续接；切线时通过即时通知立即关闭旧 WebSocket 连接，并在界面启用/断开 Codex 路由时如实提示已打开的客户端需重启或执行 `codex resume` 以应用新配置。
   - `codex_ws.rs` 与 `forwarder.rs` 共享同一 `TrafficOptimizer` 实例、已学习限制、413 防重拦截、分级优化与响应归属隔离，严格保留 `store=false` / `store=true` 策略，并完整保留 V3.0.3 本地摘要转换与上游原生加密摘要原样透传能力。

## V3.0.1（包版本 `3.0.1`）

### P0 关键修复

1. **分阶段流式上传核算：修复失败请求整包高估与网络状态变化清零缺陷**
   - 修复 V3.0.0 在 `send_upstream` 之前预记完整压缩请求体导致 DNS/TCP/TLS 建连失败仍被记入整包上传量的问题（对应 2026-12-20 12:20–12:25 真实网络故障：8 次成功 29.97 MiB + 1 次发送中断 + 9 次建连失败被高估为 67.65 MiB，同期 Clash 记录仅 30.07 MiB）。
   - **解耦错误原因与发送阶段（发布前专项修复）**：将 `FailureStage::NetworkChanged` 移出 `is_before_body_send()` / `is_connect_stage()`，建立「可信非零交付计数优先保留」的核算优先级，修复上传途中或完整交付后发生 `network is unreachable` / `network changed` / `network is down` 等网络状态变化时已交付字节被误清零的问题，并同时保留原始网络变化原因与真实发生阶段（`body_upload` / `response_wait` / `network_changed`）。
   - 为 `reqwest` 转发、`hyper_client` 原始套接字路径、`hyper-util` 回退路径（新增 16 KiB 定长 `CountingBytesBody`）以及同源 `/v1/files` 上传接入流式分块计数（显式保留 `Content-Length` 定长请求语义，不破坏网关兼容）。
   - **原始明文 HTTP 实时分块写入计数（发布前第三轮修复）**：将 `upstream_pool::write_raw_request_tracked` 改为在明文 HTTP 层按 16 KiB 分块写入并在每次 `Ok(n)` 后实时同步更新共享正文进度（扣除 HTTP 请求头并夹紧至 `body_len`，绝不把 TLS 密文/record 头/握手字节误算作请求体），修复 Claude（`preserve_exact_header_case` 原始路径）在上传途中主动取消或触发首包/发送阻塞超时时因 `write_all` 未返回而被误记为 `0 B confirmed` / `connect_timeout` 的问题；同时覆盖新建连接与 keep-alive 复用连接（HTTP 与 HTTPS/TLS），避免复用重连丢账或重复累计。
   - **全链路边界补全**：
     - 上游提前返回非 `2xx` 错误（如 HTTP 413 / 401 / 403 / 429 / 502）且本地已有写入时，保守标记为 `transport_delivered`（不再过度标为 `confirmed`）；
     - 新增 `SendCancelDropGuard` 与 `RequestForwarder::drop` 重试间隙兜底，捕获客户端在上传中途或重试间隙主动取消/异步任务 Drop，按已交付字节落库记录（`outcome = cancelled`，`failure_stage = client_cancelled`），防止 Claude/Codex/Gemini 已发流量静默漏算；
     - 超时分类新增上传途中判断：`0 < delivered < prepared` 时归类为 `upload_interrupted` / `body_upload`（不再误判为 `connect_timeout` 或 `response_timeout`）；
     - 复用空闲连接失效后底层透明重连时，单独记录旧连接已交付的 `stale_retry_body_bytes`，避免漏算或截断；并将 `optional_param_retry` 统一纳入 `send_upstream_with_traffic` 核算；
     - 修正 `NetworkStateChanged` 与 `ClientCancelled` 的未观测分支：当 `is_connect = false`、`count_observed = false`、`streamed_bytes = 0` 且 `prepared > 0` 时严格标记 `unknown`，绝不伪造 `0 B confirmed`；保留保守重试预算预扣，不因统计修复放宽重试防护。

2. **诊断与日志导出全路径隐私脱敏修复**
   - 新增统一脱敏与报告内匿名关联模块（`proxy/traffic_optimizer/privacy.rs`），覆盖流量诊断 JSON、旧版数据库会话排行、`topSpender`、能力矩阵、尝试明细、告警列表、CSV 日志导出（`z_export_csv`）及模型鉴真报告导出（`authenticity::export`）。
   - 修复 V3.0.0 旧版明文 `session_id` 在会话排行和导出中可能泄露的问题：统一归一化并替换为同报告内可关联且幂等的匿名句柄（`session_01`、`req_001`、`scope_01`、`provider_01`、`endpoint_01.redacted`）。
   - 递归清洗嵌套 JSON 与字符串中的已识别 API Key、Authorization、Cookie、OAuth Token、JWT、URL 查询密钥、图片 Base64、提示词/模型回复原文、本地用户名与私人路径（macOS/Linux/Windows）及未清洗上游错误正文/HTML 页。

### P1 网络稳定性、统计精度与测试可靠性升级

3. **15+ 类细粒度网络与上游异常分类**
   - 明确区分 Zrouter 本机生成的 502/504 与上游真实 HTTP 502/503/504、代理/网关 HTML 错误页，以及 DNS 解析、TCP 建连、TLS 握手、TLS 证书校验（兼容 macOS Security.framework / rustls / OpenSSL 与 Windows 错误文案）、建连超时、上传中断、等待响应超时、SSE 中断、HTTP 400、鉴权失败、限流、客户端取消与网络状态变化。
   - 本机网络/连接层故障绝不触发 `gzip`、`zstd`、增量上下文或 `/v1/files` 的能力降级或冷却，诊断建议保持中性、基于证据。

4. **连续本机网络故障保护与陈旧连接池自愈**
   - 新增轻量级 `NetworkHealthGuard`：将本机短时断网/多供应商并发建连异常与单供应商自身熔断健康度分离，避免本机网络抖动误伤主线路健康状态。
   - 连续本地建连失败时主动淘汰 `reqwest` 与 `UpstreamPool` 失效空闲连接池，并在单请求内施加受控短退避，不修改系统代理/Clash 配置、不关闭 TLS 校验、不调用付费模型接口探活，完整保留用户手动重试与切线能力。

5. **HTTP 400 `upstream_error` 精准归类**
   - 精准识别状态码为 HTTP 400 但正文声明 `code: "upstream_error"` 且无客户端参数/上下文超限/工具调用错误线索的网关包装异常，标记为 `upstream_processing_400`（「上游处理失败，具体原因未知，可尝试手动重试或切换备用线路」）。
   - 保持 `NonRetryable`（不盲目自动重试）、不触发 `zstd`/`gzip` 降级、不触发线路熔断，原有业务参数 400 处理逻辑保持不变。

6. **区分首字节延迟（TTFB）与真实首 Token 延迟（TTFT），统一重试后计时起点**
   - 流式观测器分别记录 `ttfb_ms` 与真实 `first_token_ms`（TTFT），严格忽略 HTTP 响应头、SSE 心跳（`:`）、空事件、`response.created`、`message_start` 及仅含角色的 Chat 元数据帧。
   - 覆盖 OpenAI Responses、Chat Completions、Claude Messages 与 Gemini Native 四协议的正文、推理内容及工具调用首个有效输出；重试后 `ttfb_ms` 与 `first_token_ms` 统一以成功那次尝试的发送时刻为起点（保证 `ttfb_ms <= first_token_ms <= latency_ms`），非流式或无法精确测量时记为 `NULL`（显示「未知」）。

7. **修复滚动 24 小时趋势图与近 7 天统计口径**
   - 将 V3.0.0 仅回溯 23 小时的问题修正为严格覆盖 `[now - 86400, now]` 的 24 个连续 1 小时桶（按 UTC 秒分桶避免夏令时重叠/跳变，按本地时区展示起止窗口，与「滚动 24 小时」汇总逐字节对齐）。
   - 近 7 天趋势图补齐全部 7 个本地自然日空桶，正确处理跨天、跨月、跨年、空数据与失败请求计数。

8. **前端冒烟测试稳定性加固**
   - 为 `tests/appearance-smoke.cjs` 增加 90 秒全局看门狗超时、单次 CDP 命令 15 秒超时、HTTP 连接强制回收、`SIGTERM -> SIGKILL` Chrome 清理与信号钩子，防止偶发挂起或残留测试浏览器进程。

### P2 流量监控与诊断界面完善

8. **保持原有设计风格的无侵入增强**
   - 核心指标卡补充实测上传 / 估算上传 / 未知上传请求数、文件首传开销、重试额外开销与有效净节省，并提供折叠展开的故障阶段分布与统计准确性说明。
   - 最近异常追踪与最近请求明细支持点击展开查看：本机传输 vs 上游 HTTP 故障来源、失败阶段、准备发送 vs 实际交付字节、可信度标签、TTFB/TTFT 对比及逐次尝试记录。
   - 同步修正 `route_desktop/traffic.rs` 当前线路查询统一经 `mode::current::provider_for(..., Purpose::InUse)` 获取。

### 数据库兼容性与升级/回滚说明

- **事务化幂等迁移（`schema_version = 3`）**：向 `zrouter_traffic_logs` 新增 10 列、向 `zrouter_traffic_attempts` 新增 8 列；完整保留原有供应商配置、密钥、模型目录、鉴真历史及所有历史流量日志。
- **诚实处理历史估算行**：V3.0.0 写入的 `partial_estimated=1` 失败记录不会被篡改或伪造清零，而在统计中诚实归入「估算上传」并标注为 V3.0.0 历史估算行；V3.0.1 新产生的建连失败记录精确计为 0 B。
- **从 V3.0.0 升级**：断开接管 -> 退出旧版 -> 备份 `~/.zrouter/cc-switch.db`（`cp ~/.zrouter/cc-switch.db ~/.zrouter/cc-switch.db.v3.0.0.bak`）-> 安装并启动 V3.0.1。
- **回滚**：仅停用流量优化可在「流量监控与优化」切回 **「原始模式」**；完整回退 V3.0.0 时先断开接管退出应用，替换回 V3.0.0 应用并恢复 `cc-switch.db.v3.0.0.bak`（同时清理 `.db-wal` / `.db-shm`）。

---

## V3.0.0（包版本 `3.0.0`）

### 核心新增与改进

1. **长对话网络流量优化引擎（隐私优先、可完全关闭与回滚）**
   - 保留四种模式：**原始模式**（零改写、零探测，仅被动观测）、**智能模式**（默认推荐：保留原始分辨率与像素，纯无损 PNG 优化 + 4 维隔离缓存 + 增量上下文 + 兼容感知 `gzip/zstd` 压缩）、**省流模式**（最长边 1568px 等比缩放 + 高清 JPEG 有损，透明图保留 Alpha，附明确画质代价说明与本地预览对比）及**自定义模式**（缩放与 JPEG 有损完全独立控制）。
   - **增量上下文严格尊重隐私与完整性**：客户端声明 `store=false` 时绝不篡改为 `true`；身份不可靠的匿名请求不跨请求合并；必须收到 Responses 终态 `response.completed` 才提交会话链，仅收到 `response.created` 即 EOF 或中途取消绝不提交且不计成功节省。
   - **同源 `/v1/files` 复用显式按账号授权**：默认关闭；必须针对当前账号与端点作用域单独授权，切换账号立即失效需重新授权；按账号+端点+可靠会话 ID 三重隔离缓存，同账号不同会话绝不共享 `file_id`；禁用 HTTP 重定向，严禁跨源泄露凭据。

2. **SQLite 持久化供应商能力矩阵与全链路共享重试预算**
   - 按供应商/来源/基础路径/账号/协议/模型隔离四项能力（增量上下文、同源 `/v1/files`、Gzip、Zstd），用户手动允许/禁用策略与自动探测状态分离存储且手动策略最高优先。
   - 偶发 502/5xx（如第三方逆向网关 Cloudflare 502 HTML）在可安全重试时回退并进入有限冷却（持久化跨重启生效），绝不永久误判不支持；支持并发单飞探测合并。
   - 首发、文件上传、兼容回退与跨供应商故障转移共享次数、字节上限与截止时间预算；下一供应商发送前校验 `已用字节 + 预计发送字节`；429 保留 HTTP `Retry-After` 响应头，超出请求剩余预算时立即安全结束而不提前重发。

3. **图片画质与性能安全护栏**
   - 修正智能模式下关闭有损压缩仍缩放至 2048px 的问题，默认 100% 保留原始分辨率与逐像素无损。
   - 纯 Rust 解析 JPEG EXIF Orientation（`0x0112`），重编码时烘焙正确像素朝向；自动识别并原样保护 Display P3 等非 sRGB ICC 广色域图、CMYK JPEG、APNG 动图以及 WebP/SVG/GIF；已压缩小体积 JPEG 避免二次有损重压；压缩后未变小自动保留原图，绝不删除历史图片或修改本地源文件。
   - 新增 40MP 像素上限、32 MiB 单图上限、并发编码槽位上限与 2.5 秒单图时间预算，超大图、损坏流、缓存过期与内存压力下均可稳定转发。

4. **流量监控、诊断导出与历史清理**
   - 重构「流量监控与优化」面板：首屏直接回答「谁在耗流量？」「实际上传多少？」「哪项优化生效了？」，展示当前供应商生效策略、首次错误、上次回退原因与最终结果。
   - 精确区分原始基准、首发上传、文件首传、重试额外、失败消耗、下载与可为负的净节省；失败/取消请求绝不产生正节省，全部失败时节省率显示「不适用」；明确区分本地缓存命中与实际网络少发字节，单独标注 TCP/TLS 估算（+4%）。
   - 支持今日 / 滚动 24 小时 / 近 7 天、四维排行（高亮失败开销）、可调异常提醒阈值（默认单次 20 MiB / 会话 500 MiB / 每小时 1 GiB / 每日 5 GiB，支持去重与 30 分钟冷却，仅提醒不中断任务）。
   - 新增一键预览对比压缩效果、一键导出诊断 JSON，以及分开执行「清理本地图片缓存 / 重置自动兼容性记录（保留手动禁用项）/ 删除流量历史」。
   - 新增 SQLite 复合索引与事务化后台裁剪（默认保留 30 天、最多 5 万条记录，同步清理孤儿尝试明细），日志和诊断导出会过滤 API Key、提示词、上游原始正文与完整响应 ID。

5. **工程与发布一致性**
   - 应用名称保持 `Zrouter`，macOS Bundle ID 保持 `com.zrouter.desktop`，独立数据目录保持 `~/.zrouter`。
   - 新增 `scripts/check-version-sync.cjs`（`npm run check:version`）并接入 Windows GitHub Actions 工作流，校验全仓库版本一致性与私人素材隔离。

### 已知限制

旧会话排行可能在诊断导出中保留完整会话标识，请勿公开分享原始文件。部分首 Token 计时可能采用首包时间，24 小时趋势图可能少显示最早一小时。

### 从 v1.2.0 升级步骤

1. 在正在运行的 Zrouter v1.2.0 中点击 **「断开接管」**，确认客户端配置恢复原样后完全退出应用。
2. （推荐）复制备份本机数据目录中的数据库：`cp ~/.zrouter/cc-switch.db ~/.zrouter/cc-switch.db.v1.2.0.bak`（Windows 为 `%USERPROFILE%\.zrouter\cc-switch.db`）。
3. 打开 `Zrouter-3.0.0-macos-arm64.dmg`（或 Windows 安装程序 `Zrouter-3.0.0-windows-x64-setup.exe`）完成安装并启动。
4. 首次启动会自动执行事务化 SQLite 迁移，原有供应商线路、模型目录、加密密钥与鉴真历史完整保留；旧版流量日志缺失字段保持 `NULL`，不会伪造补齐。

### 回滚步骤

- **仅回滚流量优化行为（无需降级应用）**：进入「流量监控与优化」页，点击 **「原始模式」**，即可停用流量优化改写与探测。
- **完整回退到 v1.2.0**：
  1. 在 Zrouter V3.0.0 中点击 **「断开接管」** 并完全退出应用。
  2. 将 `/Applications/Zrouter.app` 替换回 v1.2.0 版本（Windows 卸载后重装 v1.2.0 安装包）。
  3. 如需还原数据库至升级前状态，将此前备份的 `cc-switch.db.v1.2.0.bak` 覆盖回 `~/.zrouter/cc-switch.db`（并清理同目录 `.db-wal` / `.db-shm` 临时文件）后再启动。

---

## v1.2.0

- 模型鉴真 2.0 升级（Anthropic / Gemini 签名回放与篡改检测、四协议输出截断、SQLite 持久化历史、多轮多数裁决融合）。
- 实时日志筛选（仅看报错、HTTP 状态、近 7 天分页）、手动双线 A/B 对照、24h 成功率劣化提示。
- 22pt 线条风菜单栏头像图标与快捷控制台升级。
- 手动检查更新、单线熔断状态修复与公开构建私人素材硬门禁。

## v1.1.3

- 去框化精简界面与 5 页导航，移除重复的独立用量页并合并控制中心费用与 CSV 导出。
- 品牌头像升级与双主题自动切换、280ms 主题过渡动效。

## v1.1.2

- 区分上游余额不足与普通 403 权限错误，增强单线熔断恢复与错误日志密钥脱敏。

## v1.1.0

- 多轮随机盲测鉴真、请求抓包诊断与手动跨线路重放、近 24h 质量趋势与客户端选择记忆。

## v1.0.0

- 初始正式公开版本：本地 HTTP 路由转发、多协议转换、三客户端接管、熔断与故障转移、费用统计、模型鉴真与双平台安装包。
