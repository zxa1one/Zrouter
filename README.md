# Zrouter v1.1.0

**测的是你选中的 API 线路。比的是分词、协议、输出边界和可自动判分的能力。**

Zrouter 是面向 Windows 与 macOS 的本地 AI API 路由器，基于 CC Switch 的 Rust 路由内核。它可以接管 Claude Code、Codex CLI、Gemini CLI，也可以在完全不接管客户端的情况下单独鉴定第三方线路宣称的模型。

[v1.1.0 发布说明](https://github.com/zxa1one/Zrouter/releases/tag/v1.1.0) · [历史版本](https://github.com/zxa1one/Zrouter/releases) · [模型鉴真怎么做](#模型鉴真) · [源码与打包](#源码与打包)

| 平台 | 安装包 |
| --- | --- |
| Windows 10 / 11 · x64 | [下载 Windows 安装程序](https://github.com/zxa1one/Zrouter/releases/download/v1.1.0/Zrouter-1.1.0-windows-x64-setup.exe)，使用 Microsoft Edge WebView2 |
| macOS 12+ · Apple Silicon | [下载 macOS DMG](https://github.com/zxa1one/Zrouter/releases/download/v1.1.0/Zrouter-1.1.0-macos-arm64.dmg) |

Windows 安装包按当前用户安装。托盘入口位于任务栏通知区，macOS 入口位于菜单栏。

[SHA-256 校验清单](https://github.com/zxa1one/Zrouter/releases/download/v1.1.0/SHA256SUMS.txt) · Windows 安装包未签名，macOS 应用使用 ad hoc 签名，未经 Apple 公证。升级前请先断开接管并退出旧版。

## v1.1.0 更新

- **多轮鉴真**。指定线路和模型，连续跑 1、3 或 5 轮随机题。对照本机历史和用户录制的官方基准，检查同一配置的指纹与能力是否稳定。
- **请求诊断**。在实时日志中查看脱敏报文，手动指定另一条线路与模型重放。新增近 24 小时的请求质量和缓存、分流节省估算。
- **桌面操作**。记住上次查看的客户端，保留独立的接管勾选。扩大顶部、侧边空白和底栏拖动区域。质量提醒不会自动改变主线或模型。

## 模型鉴真

1. 在「线路与备用队列」添加待测 API。进入「模型鉴真」，按客户端和线路 ID 选择上游，核对宣称模型与实际请求模型。检测协议默认跟随线路，也可以手动指定。
2. 选择 1、3 或 5 轮随机盲测，再点击「开始鉴定真实模型」。每轮最多执行 **17 条合成探针**（包含可选复测，限流重试另计）。请求按协议直连所选上游、不跟随重定向、不走备用队列。默认串行间隔 **1,200 ms**，可在高级选项调整。遇到 HTTP 429 或 HTTP 200 内嵌的限流错误，原请求在同一线路退避 3 秒、6 秒，最多重试两次。探针可能产生上游费用。
3. 查看结论、各项取证和候选家族的相对证据权重。你可以用可信的官方直连线路录制基准，然后对照同模型、同协议的中转结果。基准存放在本地 SQLite，取证报告可导出 JSON，认证头和已识别的凭据会脱敏。

| 取证维度 | 具体如何验证 |
| --- | --- |
| **差分分词指纹** | 先测极短基准，再分别追加罕见英文、中文、多语言和代码数字四组固定语料。用 `Δ = input_tokens(基准 + 语料) − input_tokens(基准)` 抵消各请求共用的前置上下文，再与参考向量比较。单组异常暴涨时原线路复测，并保留两次输入和缓存计数。 |
| **原生协议结构** | 按线路协议检查原生报文。Responses 查看 SSE 生命周期和响应 ID，兼容的 Chat 模型可检查 logprobs，Anthropic 与 Gemini 检查思考签名的编码和结构。推理模型及 Responses 的 logprobs 豁免不会作为冲突。 |
| **截断边界与流式输出** | 让模型复述已知文本，Responses 分别请求 20 / 32 个输出 Token，检查截断原因、可见输出和 SSE 帧。两档都输出完整且明显超上限时，标记为疑似网关忽略 `max_output_tokens`，不作为底模降级的证据。 |
| **动态能力题与推理档位** | 每轮用随机参数生成状态机追踪、代码边界与严格 JSON 题，并比较低、高推理强度下的结果和可观察的推理用量。多轮一致性与品牌词替换检查提供辅助信号。 |
| **隐藏前缀与官方基准** | 极短基准超过 500 个输入 Token 时，显示疑似上游附加的上下文、缓存命中数和可计算的占比。可并排比较官方基准与待测线路的分词、协议、判分、推理和速率。 |

### 如何解读结论

- **特征高度吻合（疑似官方直连）**：分词、原生协议、能力和截断吻合，未观察到大额前置上下文或忽略上限的迹象。
- **底模特征吻合 · 疑似伪官/逆向网关**：底模证据相符，但短基准出现大额隐藏前缀，或两档截断均未生效。长前缀也可能来自合法的上游系统提示。
- **检出造假/降级证据**：例如分词接近另一家族且原生协议冲突，或同族分词吻合而高强度题及推理变化不达预期。样本缺失或信号无法交叉验证时显示「证据不足 · 待复核」。

分词统计和协议字段都可以被网关模拟。候选百分比表示本轮候选间的相对权重，签名检查只覆盖格式，未验证签发方。建议将结论作为上游诊断依据，并在重要线路上用官方实测基准交叉验证。语料、词表来源和摘要分别见 [corpus.json](src-tauri/src/route_desktop/authenticity/corpus.json) 与 [tokenizers.json](src-tauri/src/route_desktop/authenticity/tokenizers.json)。现代 Claude 建议使用自己的官方基准。

## 使用

在「线路与备用队列」配置每个客户端的供应商、协议、Base URL、API Key 和模型，在控制中心勾选客户端，再点「启用路由」。主线和备用顺序按客户端协议分别管理。自定义客户端支持现有 JSON 配置中的 Base URL 字符串字段（JSON Pointer），并与所选协议的内置客户端共享上游线路。

「断开接管」会逐字节还原原始配置。接管时会在 `~/.zrouter/takeover-state.json` 记录监听地址、进程和快照的 SHA-256。异常退出后，启动页提供「静默重连并继续路由」和「无损恢复原始配置」。重连沿用第一次接管的快照。恢复会覆盖接管期间对这些文件的手动编辑。旧版的无锁快照仍沿用启动恢复流程。

点击 macOS 顶部的 Zrouter 图标可查看主线、当前线路、今日用量和冷却倒计时，并直接启停、切线或解除熔断。「本地路由服务设置 → macOS」可设置关闭窗口时后台运行，并在图标旁显示线路简名或今日估算费用。接管期间退出或按 `Cmd+Q`，可选择恢复后退出、隐藏并继续运行、取消。

默认监听 `127.0.0.1:15722`。启动时发现端口被占用可点「切换到可用端口」。启用时遇到占用可点「切换端口并启用」。所有已勾选的客户端会先检查当前 Base URL。若已指向本机回环地址，请在原软件中断开接管后再启用 Zrouter。Ollama 等本机服务可继续在线路编辑器中设为 Zrouter 的上游。

核心数据保存在 `~/.zrouter`，包括 `cc-switch.db`、设备设置与 `backups/zrouter-takeover/` 接管快照。退出旧版后首次启动会把旧 Zrouter 的 `~/.cc-route` 连同 SQLite WAL 和待恢复快照迁入新目录。旧默认端口 15721 会更新为 15722，其他已设置的端口会保留。Windows 的核心目录是 `%USERPROFILE%\.zrouter`。线路配置使用 AES-256-GCM 加密，主密钥保存在 macOS 登录钥匙串或 Windows 凭据管理器。跨系统迁移请使用配置导出和导入。

## 迁移与配置备份

在「线路与备用队列」或「本地路由服务设置 → 迁移与配置备份」点击「从 CC Switch 导入」。可自动读取 `~/.cc-switch`，也可选择目录、数据库或旧版 JSON。确认预览后，可跳过同名线路或自动改名。依赖原应用托管登录的线路会列明跳过原因。

同一区块可导出完整配置 JSON 或脱敏模板。完整备份包含明文 API Key，保存权限为当前用户可读写。备份覆盖线路、模型目录、备用队列、分流和路由设置。模板可合并导入，导入后可为新线路补填密钥。覆盖恢复要求先断开接管。自动登录项与本机安装位置绑定，在设置页管理。

## 熔断与模型分流

在「本地路由服务设置」设置连续失败阈值和冷却秒数，默认 3 次、180 秒。启用自动故障转移后，冷却中的线路会被跳过。冷却结束后，真实请求和后台探活共享一个半开放行名额。成功后恢复该线路的优先级，失败则重新冷却。控制中心和线路页显示倒计时，也可手动解除。点击路由助手或「线路测速」可手动探活。探活填写了上游模型时会发送简短生成请求，可能产生上游费用。主线路未填写模型时，半开探测由真实请求完成。

在「线路与备用队列」的线路编辑器添加模型映射，例如 `claude-3-5-haiku* → deepseek-chat`。`* → @default` 使用当前线路的默认模型。精确规则优先，通配规则按匹配文字长度排序。页面上方的「按模型分流」用客户端发起的模型名选择线路，再应用那条线路自己的映射。可将 `*haiku*`、`*mini*` 或 `*flash*` 指向低价线路，也可选择使用兼容协议的回环端点。匹配不到规则时沿用主线路。

## 请求诊断与历史对比

- 鉴真历史在本机保留最近 50 轮摘要。每轮独立出题，按线路 ID、声明与请求模型、协议比较上次结果。录制基准仅执行一轮，报告导出只包含最近一轮。多轮结论变化时请核对原始证据。
- 在控制中心或用量页点击请求行，查看请求、转换后报文与上游响应。默认内存保留最近 200 条，可在服务设置调低或关闭。超过 128 KiB 的输入跳过抓包，响应仅截取前 128 KiB。重启或清空日志会清除报文。
- 复制 cURL 不包含认证头。凭据过滤无法识别所有私人内容，复制或跨线路重放前请检查代码、文件内容和对话。手动选择另一条线路及模型后才能重放，重放可能计费并受本地限额约束，不会改变主线。
- 近 24 小时质量基于已记录的最终请求，按小时统计耗时。无请求的时段留空。至少 3 个样本且成功率低于 90%，或近一小时与之前时段各至少 3 个样本且平均耗时超过之前两倍时显示提醒。监控不会触发切线。
- 缓存净额按普通输入价格减去实际读写缓存估价。分流节省按同等用量比较主线与实际目标的估算费用，两项单独展示，负值表示多花。旧记录不追溯。

## 用量、余额与限额

「用量统计与日志」按今日或近 7 天、客户端和线路查看费用、Token、缓存命中率与趋势。Input 记录新输入，缓存读取与创建单列。Output 包含上游报告的 Reasoning；自定义推理单价时按该价格拆算。在线路的「Token 计价」中可填写每百万 Token 单价和换算为 USD 的汇率。使用内置单价时，费用按实际发出的模型名估算。上游省略用量或没有匹配单价时，相应费用无法核算。

在线路的「余额与低额提醒」选择 OneAPI / NewAPI 兼容计费、NewAPI 原生令牌额度或自定义同源路径，并填写轮询间隔与低余额阈值。NewAPI 原生模式显示该 API Key 的额度。自定义路径通过 JSON Pointer 取数，可按除数把原始额度换成显示单位。

「本地路由服务设置」的「安全限额保护」可设置单日 USD 上限或滚动 60 秒请求上限。达到上限后，新的客户端 POST 请求会收到本地 429 和 `Retry-After`。已核算费用写入独立账本，清空日志不影响限额，当地午夜重置单日额度。并发在途请求可在结算前继续完成，探活及直连鉴真请求另计。首次拦截会尝试发送系统通知。macOS 原生通知无法确认投递时使用 AppleScript。可以在同一区块点击「发送测试通知」，再查看横幅或通知中心。

## 导入伴随视频和立绘

点击顶部状态胶囊左侧的分段按钮可切换浅色、深蓝暗夜或跟随系统。主窗口和菜单栏共用外观偏好。「本地路由服务设置」→「外观与伴随形象」中可选择跟随系统、减少动态效果，并为两个主题分别导入 PNG、MP4、MOV 或 WebM，设置静音、循环及背景融合。窗口隐藏或最小化时，伴随视频自动暂停，重新显示时恢复播放。

浅色自定义素材存放在 `~/Library/Application Support/Zrouter/companion/`，暗夜素材独立存放在 `~/Library/Application Support/Zrouter/companion/dark/`。可在对应目录放置 `companion.png` 或 `companion.mp4`、`companion.mov`、`companion.webm`，也可通过设置页导入。源码构建可将默认素材分别放入 `Assets/companion/` 和 `Assets/companion/dark/`。优先使用设置中导入的素材，再找对应应用数据目录与包内素材。视频解码由系统 WebView 提供，流畅循环优先使用 H.264 编码的 MP4。WebM 会在片尾重新载入，可能有短暂过渡。视频无法播放时回退至静态立绘。

### 路由状态专用立绘

将 PNG 文件放到 **`~/Library/Application Support/Zrouter/mascot/`**。目录不存在时可以自行创建。四个文件可以逐个替换：

| 文件 | 状态 |
| --- | --- |
| `online.png` | 主线路运行中 |
| `failover.png` | 备用线路接管 |
| `idle.png` | 待机 |
| `error.png` | 线路不可用 |

切换对应状态或重新打开应用可载入图片。源码构建可放入 `Assets/mascot/` 作为内置资源，本地目录的图片优先。没有视频或伴随静态图时使用这些状态图，找不到对应 PNG 时显示内置 Zrouter 徽标。Windows 的自定义素材目录为 `%USERPROFILE%\.zrouter\companion` 和 `%USERPROFILE%\.zrouter\mascot`。

## 源码与打包

- `src-tauri/src/route_desktop/authenticity/` 负责探针、直连协议、分词与判定、报告脱敏。
- `src-tauri/src/route_desktop/` 的其余模块负责接管控制、配置恢复、线路探活及桌面集成。
- `src-tauri/src/proxy/` 和 `src-tauri/src/mode/` 保留 CC Switch 转发、协议转换与客户端配置接管。
- `ui/` 存放桌面界面。

**Windows x64**：安装 [Visual Studio C++ Build Tools、WebView2 和 Rust MSVC 工具链](https://v2.tauri.app/start/prerequisites/#windows)，执行 `npm ci` 和 `npm run build:release:windows`。NSIS 安装包位于 `src-tauri/target/release/bundle/nsis/`。GitHub Actions 在 Windows Runner 上编译、测试、静默安装并检查主窗口与数据隔离。

**Apple Silicon macOS**：执行 `npm ci` 和 `APPLE_SIGNING_IDENTITY=- npm run build:release:mac`，生成 `src-tauri/target/release/bundle/macos/Zrouter.app`。使用 `tests/verify-app.zsh /path/to/Zrouter.app` 验证 arm64、签名、默认端口和隔离启动。

**本地回归**：运行 `cargo test --locked --manifest-path src-tauri/Cargo.toml --features test-hooks --lib route_desktop:: -- --test-threads=1`。鉴真 Mock 覆盖原生协议、跨厂结构、档位降级、上游限流、异常用量、截断差异和报告脱敏，不需要真实 API Key。

CC Switch 内核来自 [farion1231/cc-switch](https://github.com/farion1231/cc-switch)，基线提交 [be22dca](https://github.com/farion1231/cc-switch/commit/be22dca0b13d610644c7e6fc63f75f4ca08dc02d)，保留其版权声明及 [MIT 许可证](LICENSE)。

Gemini CLI 的 API Key 线路可直接配置。上游遗留的 Gemini OAuth 自动刷新需要通过环境变量 `ZROUTER_GEMINI_OAUTH_CLIENT_ID` 和 `ZROUTER_GEMINI_OAUTH_CLIENT_SECRET` 提供自己的 OAuth 客户端。
