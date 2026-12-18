# docs/

## 个人站点的 Node 入口

在 `runtime/web/` 执行 `CI=true pnpm install --frozen-lockfile` 和 `pnpm --filter @wyckoff/api build:node`。只部署 `apps/api/dist/server.cjs` 至 `/opt/wyckoff-api/`，服务单元见 `runtime/packaging/wyckoff-api.service`。凭据 `wyckoff-market.dsn` 经 systemd 解密，仅服务进程读取。服务固定监听 `127.0.0.1:18095`，`/internal/market-health` 仅检查三个基准的最后有效日期，不证明全池完整，禁止反代到公网。行情库账号与个人业务库账号隔离。

业务 API 需要 `OWNER_USER_ID`、`SUPABASE_URL`、`SUPABASE_ANON_KEY` 和至少 32 字符的 `CHAT_TOOL_APPROVAL_SECRET`，缺配置时拒绝业务请求。身份和业务库须提供兼容的用户验证与数据接口，在服务端禁用注册并限制本人访问。可选的计算服务通过 `AGENT_SERVICE_URL` 和 `AGENT_SERVICE_TOKEN` 配置。Node 入口不启动上游定时任务，未适配的队列、远程控制及会员数据服务须单独验证后再开放。

前端使用 `VITE_MARKET_SOURCE=postgresql`、`VITE_ALLOW_REGISTRATION=false`、自有 `VITE_SUPABASE_URL` 和 `VITE_SUPABASE_ANON_KEY` 构建，默认不加载 Clarity。Agent 对话的日线查询、观察篮及持仓估值从服务器查库，来源标为 `postgresql`。港美股持仓需配置 `PORTFOLIO_HKD_CNY_RATE` 或 `PORTFOLIO_USD_CNY_RATE`，缺汇率或价格时保留原估值。图表、单股和持仓分析、股票对比及导出经 `GET /api/market/daily` 查询日线，需本人有效会话，每次单个标的、最多 730 条，缺数返回 404。导出与图表沿用各市场的调整口径。此入口未提供通用供应商代理或盘中行情。

### 单人身份和数据隔离

个人部署使用独立 PostgreSQL 业务库。GoTrue `v2.199.0` 使用独立 `auth` schema 与专用登录角色，`GOTRUE_DISABLE_SIGNUP=true`，只允许邮箱密码登录。管理员在回环接口创建唯一账号。令牌的 `aud` 为 `authenticated`，`role` 为无登录权限的 `wstock_personal`。PostgREST `v14.18` 仅暴露 `personal` schema，禁匿名访问，连接角色设 `NOINHERIT` 并授予切换到该角色的权限。两个服务使用相同签名密钥，密钥不进入浏览器。业务库禁止使用行情库账号。

先建立 `personal` schema 并向 `wstock_personal` 授予 `USAGE`。在 `runtime/` 执行 `python scripts/personal_schema.py <本人 UUID>` 输出可审阅的建表和授权语句，在业务库执行。只有令牌 `sub` 为指定 UUID 的请求才能读写本人设置和持仓。`planet_members` 是本地功能权限兼容视图，`analytics_excluded_users` 关闭本人的活动记录。两者不连接外部会员系统。模型密钥通过设置页写入业务库，须保护数据库和备份。

反向代理须将 `Accept-Profile` 和 `Content-Profile` 固定为 `personal`，否则上游 SDK 默认请求 `public` 会收到 406。浏览器侧仅反代 `/auth/v1/token`、`/auth/v1/user`（只读）、`/auth/v1/logout`、设置和权限视图，以及经过认证的 `/api/`。禁止反代注册、管理、任意目标转发和内部健康检查。API 使用仅回环可访问的 `/auth/v1/user` 和 `/rest/v1/`。更新后验证令牌登录、刷新、退出、缺数和未授权拒绝。单实例限流使用进程内计数，重启清零。

### 美股收盘筛选

VPS 经 `python -m workflows.market_funnel_pg` 调用上游 `run_market_funnel("us")`，参数回测和 Optuna 留在开发机。安装 `packaging/wyckoff-screen.conf` 到 `sysusers.d` 并用 `systemd-sysusers` 创建专用账号，再安装 `wyckoff-us-funnel.service`、`wyckoff-us-funnel.timer` 和 `wyckoff-api.service`。筛选进程从 `/opt/wyckoff-funnel/app/` 运行，解释器位于相邻 `.venv/`，只允许访问本机网络。它复用只读行情凭据，不写推荐表、不发送通知。

启用 `systemctl enable --now wyckoff-us-funnel.timer` 后，每小时第 05、35 分钟只读核对美股表的最新日期和最大 `update_time`。报告缺失或修订标记变化时才运行筛选，在读取行情的同一事务内记录标记。日更独立执行，筛选不触发采集。补齐后可用 `systemctl start wyckoff-us-funnel` 提前检查。成功后原子替换 `/var/lib/wyckoff-screen/us_result.json`，失败保留上一次成功结果。用 `journalctl -u wyckoff-us-funnel` 查执行状态。API 进程通过共享组只读访问报告，`GET /api/market/us-screen` 仅返回本人可见的日期、覆盖数、分层数量和最多 100 条候选摘要。读盘室的快捷入口按报告日期展示，部分覆盖不能视作全市场结论。行业缺失时注意核对 L3 的行业覆盖数。

### A 股收盘筛选

A 股与美股共用同一条筛选管线，只把市场换成 `cn`：`Environment=WYCKOFF_SCREEN_MARKET=cn` 时 `python -m workflows.market_funnel_pg` 调用 `run_market_funnel("cn")`，产出 `/var/lib/wyckoff-screen/cn_result.json`、`cn-YYYY-MM-DD.json` 归档和 `cn_report.md`。安装 `wyckoff-cn-funnel.service`、`wyckoff-cn-funnel.timer` 后启用即可，修订标记取 `stock_hist_cache` 中 6 位代码的最大日期与最大 `updated_at`，因此只在 A 股采集落库后重跑。

A 股不维护静态池文件：标的从行情库当天的 6 位代码里取（约 5,600 只），按当日成交额截断到 3,200 只再进入漏斗。名称来自 `data/market_universes/cn_names.json`（由采集器的 `stock_list_cache.json` 生成），缺失时回退成代码本身。参数走生产 A 股口径：主板/创业板/北交所准入、日均额 4000 万、价格门 2 元、25 亿市值门槛（行情库无市值快照时自动跳过）。

行业与题材标签单独入库：`wyckoff-cn-tags.timer` 每天跑一次 `scripts/cn_tag_sync.py`，把东财 F10 报表写进行情库的 `public.instrument_tags`（`tag_type` 分 `industry` / `industry_sw` / `region` / `concept` / `index_fund` / `style` / `other`）。写库用独立最小权限角色 `wyckoff_tag_writer`（只对本表与进度表增删改查），DSN 以 `systemd-creds` 加密放在 `/etc/credstore.encrypted/wyckoff-tag.dsn`；漏斗仍用只读角色。`.github/workflows/cn_tag_sync.yml` 只保留手动触发，作为换机或复盘时的兜底。

`industry` 取 `RPT_F10_BASIC_ORGINFO` 的 `EM2016` 二级（单标签，唯一进策略的一类）；题材来自 `RPT_F10_CORETHEME_BOARDTYPE`，`IS_PRECISE=1` 记为 `concept`，其余按关键词归到指数资金/风格/其它。不用 `push2` 的 `f100`：机房 IP 连续翻页会被断连，F10 报表支持 `pageSize=5000`，28 页拉完全量。抓取进度记在 `public.tag_sync_progress`（按月 + 数据集 + 下一页），被限频或时间预算用完就以 2 退出，第二天从断点续跑，抓完之后当月每天空转退出。表结构 `(market, symbol, tag_type, tag_name)` 一行一个标签，另有 `(market, tag_type, tag_name, symbol)` 覆盖索引：按题材反查 0.15ms、全市场题材分桶计数 12ms。`instrument_tags` 为空时 `sector_coverage` 为 0，L3 退化为直通并在日志提示，不会让漏斗失败。当前 5,606 只 A 股行业覆盖率 100%，按 `top_n_sectors=5` 过滤后 L3 从 1,919 降到 380。

该单元默认 `MarketMax=1800M`、`MARKET_FUNNEL_MAX_SYMBOLS=3200`，单次约一分钟。`GET /api/market/cn-screen` 与 `GET /api/market/review?market=cn` 与美股同构；读盘室的筛选面板和 `/tracking`、`/attribution` 页按市场切换，默认 A 股。

### 个人站的模型设置

在 `/settings#model` 填写默认供应商的密钥、模型 ID 和可信公网 HTTPS 基址。OpenAI 兼容接口填到版本路径，例如 `https://models.example.org/v1`，服务端拼接 `/chat/completions`。Anthropic 兼容接口可填到 `/v1`，服务端补齐 `/v1/messages`。仅接受公网域名和标准 HTTPS 端口，拒绝地址中的账号、密码、查询参数、片段、私网解析和重定向。域名无需预先登记。请先核对地址，模型测试会将所选密钥发送给该服务并可能计费。订阅的可用范围以供应商规定为准。

OpenCode Console 的 OpenAI 兼容基址按[官方文档](https://opencode.ai/docs/console/harnesses/)区分按量和 Go 套餐。站点向官方 `/inference/` 接口发送真实客户端标识 `wyckoff-research/1.0` 和会话标识。同一浏览器运行期间，相同用户、报告场景、供应商、模型和地址复用随机会话标识，以利网关复用提示前缀；不同用户和配置分别隔离，重新加载页面后重建标识。标识不包含密钥或用户 ID，也不保证缓存命中。Go 要求典型编程助手流量，投研场景请先确认授权范围。OpenAI 兼容面板会标出按量入口 `https://opencode.ai/inference/openai/v1`，点击「切换到 Go 地址」只将当前表单改为 `https://opencode.ai/inference/go/openai/v1`，保存后才生效。个人站 `/api/settings/test-model` 对模型调用失败返回 HTTP 422 和脱敏原因，提示里的 HTTP 码来自模型服务，避免反代用 HTML 替换错误详情。

读盘室（含对话内工具）、单股分析、多股对抗和持仓诊断各选一个供应商。留空模型 ID 使用该供应商的模型，选择「跟随默认」则使用全局配置。一个密钥可配多个场景的不同模型。测试通过后仍需保存。场景覆盖保存在 `user_settings.custom_providers.__scenes`，只记录供应商与模型 ID，无需迁移。个人版调用失败不会换供应商重发。`GET /api/chat/config?scene=analysis` 查询本人场景，`POST /api/reports/{analysis|battle|portfolio}` 根据服务端保存的设置转发报告流，读盘室使用 `/api/chat`。该行为仅适用于个人 Node 站，公共 Worker 和行情代理保留原有限制。

### Gemini 请求与成本

Google 官方 `https://generativelanguage.googleapis.com/v1beta/openai` 的读盘室、嵌套分析和三个报告场景共用请求适配：Gemini 2.5/3/4 系列的普通 Flash 在没有显式思考配置时使用 `reasoning_effort=low`；Lite 保留关闭或 minimal 的更低默认思考，Pro 保持分析默认强度。流式请求启用 usage 回报，读盘室沿用实际 token 与缓存命中统计。OpenCode、1Route 和自定义代理保持其原有请求协议与计费方式。

连通性测试只请求简短 OK，不重试。Google 直连的普通 Flash/Pro 使用低思考，Lite 保留默认；最多 1,024 输出 token，以容纳思考与可见正文；这是上限，不是固定用量。空正文返回失败。主对话关闭 SDK 的内部重试，流错误由业务层接管并保留上游状态；业务层仍仅在尚未输出且错误可重试时再尝试一次；嵌套工具沿用各自重试策略。分析输入、日线条数、输出上限、工具 thought signature 及保存的模型配置不变。

系统提示保持稳定，时间和实时上下文放在请求尾部，以利重复前缀进入隐式缓存；未新增显式缓存、TTL 存储收费或 Mem0 服务，也不把在线请求送入最长可等 24 小时的 Batch。缓存门槛、价格与可用模型以 [Google 兼容接口](https://ai.google.dev/gemini-api/docs/openai)、[缓存文档](https://ai.google.dev/gemini-api/docs/caching)和所用代理规定为准。文章价格不能直接换算本站节省金额；低思考对报告质量的影响须结合真实报告评估。

### 个人站手机端与收盘复盘

手机从站点根路径登录，左上角打开导航。`/m` 仅用于已有电脑配对的遥控会话。`/settings#model` 配置个人模型，未配置时仍可筛选、画线、复盘和导出。个人版 `/fib` 要求登录，A 股和美股图表均走同源日线，三年档最多 730 根。`/membership` 回到设置。未启用模拟交易时，影子账户显示状态，不调用上游账本。

本人登录后，`GET /api/market/benchmarks` 显示 SPY、QQQ、IWM 最新收盘及日期，不推断风险状态。`GET /api/market/review` 默认选择最新报告，可加 `date=YYYY-MM-DD` 选择最近 30 个已发布的美股报告日期之一。筛选成功更新前将旧报告硬链接为同目录 `us-YYYY-MM-DD.json`，同日以最新成功修订为准。归档自启用后逐日积累，不重建历史。API 读取最近 90 根日线，按报告基准交易日对齐到 T+5，缺少准确报价时保留空值。跟踪和归因仅覆盖这些美股候选，信号可重叠，价格变化不含交易成本。没有上游调权或模拟成交数据时不生成替代记录。

## wxjer 运行方式

在 `runtime/` 执行 `uv sync --frozen`。服务端注入 `WYCKOFF_MARKET_DSN` 后可执行 `uv run --frozen python scripts/market_funnel_job.py --market us`。独立账号只需对 `public.stock_hist_cache` 与 `public.us_daily_bars` 拥有 SELECT 权限。美股和基准 ETF 只查新表。用池内大写代码精确匹配，类别股使用 `BRK.B` 这样的点号格式，不覆盖大小写混合证券，缺数不回退到旧表。不要把连接串写入仓库、前端或日志。上游兼容测试显式设置 `WYCKOFF_MARKET_SOURCE=upstream` 并移除 DSN。个人部署不使用该选项。根目录的采集工作流独立运行，嵌套的上游工作流不会被 GitHub 调度。

Python 沿用 `qfq` 入口。美股只使用 Massive `adjusted=true` 拆股复权，不含现金分红，成交额用 `vwap × volume` 估算，保留小数成交量。若 VWAP 为空且成交量为零，估算金额为零，原表不回写。其他市场按 `qfq` 读旧表。用 `END_CALENDAR_DAY=YYYY-MM-DD` 指定日期上限。港美股漏斗按池内截至该日的最新交易日选取有效报价，基准和历史须在同日有数据。库内缺失或非正成交额用收盘价乘成交量估算。报告列出当日缺报价、估算成交额及预筛后日线不足的数量。没有有效历史或同日基准时停止，部分覆盖时结果仅代表可用样本。分钟线、历史全市场 RPS 和未入库的市值与行业信息不能据日线推断。

美股沿用上游静态 `data/market_universes/us.txt`，默认 0.5 美元、30 万美元成交额门槛，按成交额取前 3,500 只，读取 320 根日线，至少 220 根。默认基准依次为 SPY、QQQ。沿用上游成交额门槛导致空池时去掉该门槛重排的行为。历史研究使用当前成分时须注明存活偏差。

Python 集成测试默认启动临时 PostgreSQL，也可显式指定 `MASSIVE_RUNTIME_TEST_DSN`。Node 集成测试在 `runtime/web/` 设置 `MASSIVE_TEST_DATABASE_URL` 后执行 `pnpm --filter @wyckoff/api test:node`。外部测试连接必须各自指向独立空库，库名以 `_test` 结尾，测试会创建表。Python 还会创建角色，使用隔离集群，禁止连接生产实例。

本目录只放操作/架构说明（怎么跑、契约是什么），不放研究结论。

研究假设与回测证据请开/更新 GitHub Issue；不要把 RESULTS/图表/ablation 证据落到仓库 docs。
