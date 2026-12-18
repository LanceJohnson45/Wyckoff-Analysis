# docs/

## 个人站点的 Node 入口

在 `runtime/web/` 执行 `CI=true pnpm install --frozen-lockfile` 和 `pnpm --filter @wyckoff/api build:node`。只部署 `apps/api/dist/server.cjs` 至 `/opt/wyckoff-api/`，服务单元见 `runtime/packaging/wyckoff-api.service`。凭据 `wyckoff-market.dsn` 经 systemd 解密，仅服务进程读取。服务固定监听 `127.0.0.1:18095`，`/internal/market-health` 仅检查三个基准的最后有效日期，不证明全池完整，禁止反代到公网。行情库账号与个人业务库账号隔离。

业务 API 需要 `OWNER_USER_ID`、`SUPABASE_URL`、`SUPABASE_ANON_KEY` 和至少 32 字符的 `CHAT_TOOL_APPROVAL_SECRET`，缺配置时拒绝业务请求。身份和业务库须提供兼容的用户验证与数据接口，在服务端禁用注册并限制本人访问。可选的计算服务通过 `AGENT_SERVICE_URL` 和 `AGENT_SERVICE_TOKEN` 配置。Node 入口不启动上游定时任务，未适配的队列、远程控制及会员数据服务须单独验证后再开放。

前端使用 `VITE_MARKET_SOURCE=postgresql`、`VITE_ALLOW_REGISTRATION=false`、自有 `VITE_SUPABASE_URL` 和 `VITE_SUPABASE_ANON_KEY` 构建，默认不加载 Clarity。Agent 对话的日线查询、观察篮及持仓估值从服务器查库，来源标为 `postgresql`。港美股持仓需配置 `PORTFOLIO_HKD_CNY_RATE` 或 `PORTFOLIO_USD_CNY_RATE`，缺汇率或价格时保留原估值。图表、单股和持仓分析、股票对比及导出经 `GET /api/market/daily` 查询前复权日线，需本人有效会话，每次单个标的、最多 730 条，缺数返回 404。导出仅支持前复权。此入口未提供通用供应商代理或盘中行情。

## wxjer 运行方式

在 `runtime/` 执行 `uv sync --frozen`。服务端注入 `WYCKOFF_MARKET_DSN` 后可执行 `uv run --frozen python scripts/market_funnel_job.py --market us`。仅授予独立账号对 `public.stock_hist_cache` 的 SELECT 权限。不要把连接串写入仓库、前端或日志。上游兼容测试显式设置 `WYCKOFF_MARKET_SOURCE=upstream` 并移除 DSN。个人部署不使用该选项。根目录的采集工作流独立运行，嵌套的上游工作流不会被 GitHub 调度。

Python 日线只查 `qfq`。用 `END_CALENDAR_DAY=YYYY-MM-DD` 指定日期上限。港美股漏斗按池内截至该日的最新交易日选取有效报价，基准和历史须在同日有数据。库内缺失或非正成交额用收盘价乘成交量估算。报告列出当日缺报价、估算成交额及预筛后日线不足的数量。没有有效历史或同日基准时停止，部分覆盖时结果仅代表可用样本。分钟线、历史全市场 RPS 和未入库的市值与行业信息不能据日线推断。

美股沿用上游静态 `data/market_universes/us.txt`，默认 0.5 美元、30 万美元成交额门槛，按成交额取前 3,500 只，读取 320 根日线，至少 220 根。默认基准依次为 SPY、QQQ。沿用上游成交额门槛导致空池时去掉该门槛重排的行为。历史研究使用当前成分时须注明存活偏差。

本目录只放操作/架构说明（怎么跑、契约是什么），不放研究结论。

研究假设与回测证据请开/更新 GitHub Issue；不要把 RESULTS/图表/ablation 证据落到仓库 docs。
