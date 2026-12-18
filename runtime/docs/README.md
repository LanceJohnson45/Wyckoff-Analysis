# docs/

## 个人站点的 Node 入口

在 `runtime/web/` 执行 `CI=true pnpm install --frozen-lockfile` 和 `pnpm --filter @wyckoff/api build:node`。只部署 `apps/api/dist/server.cjs` 至 `/opt/wyckoff-api/`，服务单元见 `runtime/packaging/wyckoff-api.service`。凭据 `wyckoff-market.dsn` 经 systemd 解密，仅服务进程读取。服务固定监听 `127.0.0.1:18095`，`/internal/market-health` 仅检查三个基准的最后有效日期，不证明全池完整，禁止反代到公网。行情库账号与个人业务库账号隔离。

业务 API 需要 `OWNER_USER_ID`、`SUPABASE_URL`、`SUPABASE_ANON_KEY` 和至少 32 字符的 `CHAT_TOOL_APPROVAL_SECRET`，缺配置时拒绝业务请求。身份和业务库须提供兼容的用户验证与数据接口，在服务端禁用注册并限制本人访问。可选的计算服务通过 `AGENT_SERVICE_URL` 和 `AGENT_SERVICE_TOKEN` 配置。Node 入口不启动上游定时任务，未适配的队列、远程控制及会员数据服务须单独验证后再开放。

前端使用 `VITE_MARKET_SOURCE=postgresql`、`VITE_ALLOW_REGISTRATION=false`、自有 `VITE_SUPABASE_URL` 和 `VITE_SUPABASE_ANON_KEY` 构建，默认不加载 Clarity。Agent 对话的日线查询、观察篮及持仓估值从服务器查库，来源标为 `postgresql`。港美股持仓需配置 `PORTFOLIO_HKD_CNY_RATE` 或 `PORTFOLIO_USD_CNY_RATE`，缺汇率或价格时保留原估值。图表、单股和持仓分析、股票对比及导出经 `GET /api/market/daily` 查询前复权日线，需本人有效会话，每次单个标的、最多 730 条，缺数返回 404。导出仅支持前复权。此入口未提供通用供应商代理或盘中行情。

### 单人身份和数据隔离

个人部署使用独立 PostgreSQL 业务库。GoTrue `v2.199.0` 使用独立 `auth` schema 与专用登录角色，`GOTRUE_DISABLE_SIGNUP=true`，只允许邮箱密码登录。管理员在回环接口创建唯一账号。令牌的 `aud` 为 `authenticated`，`role` 为无登录权限的 `wstock_personal`。PostgREST `v14.18` 仅暴露 `personal` schema，禁匿名访问，连接角色设 `NOINHERIT` 并授予切换到该角色的权限。两个服务使用相同签名密钥，密钥不进入浏览器。业务库禁止使用行情库账号。

先建立 `personal` schema 并向 `wstock_personal` 授予 `USAGE`。在 `runtime/` 执行 `python scripts/personal_schema.py <本人 UUID>` 输出可审阅的建表和授权语句，在业务库执行。只有令牌 `sub` 为指定 UUID 的请求才能读写本人设置和持仓。`planet_members` 是本地功能权限兼容视图，`analytics_excluded_users` 关闭本人的活动记录。两者不连接外部会员系统。模型密钥通过设置页写入业务库，须保护数据库和备份。

反向代理须将 `Accept-Profile` 和 `Content-Profile` 固定为 `personal`，否则上游 SDK 默认请求 `public` 会收到 406。浏览器侧仅反代 `/auth/v1/token`、`/auth/v1/user`（只读）、`/auth/v1/logout`、设置和权限视图，以及经过认证的 `/api/`。禁止反代注册、管理、任意目标转发和内部健康检查。API 使用仅回环可访问的 `/auth/v1/user` 和 `/rest/v1/`。更新后验证令牌登录、刷新、退出、缺数和未授权拒绝。单实例限流使用进程内计数，重启清零。

### 美股收盘筛选

VPS 只运行上游 `scripts/market_funnel_job.py --market us`，参数回测和 Optuna 留在开发机。安装 `packaging/wyckoff-screen.conf` 到 `sysusers.d` 并用 `systemd-sysusers` 创建专用账号，再安装 `wyckoff-us-funnel.service`、`wyckoff-us-funnel.timer` 和 `wyckoff-api.service`。筛选进程从 `/opt/wyckoff-funnel/app/` 运行，解释器位于相邻 `.venv/`，只允许访问本机网络。它复用只读行情凭据，不写推荐表、不发送通知。

启用 `systemctl enable --now wyckoff-us-funnel.timer` 后，每周一至五 21:35 UTC 读取运行时最新可见截面。采集任务独立运行，时间先后不保证数据完整。补齐后可用 `systemctl start wyckoff-us-funnel` 重筛。成功后原子替换 `/var/lib/wyckoff-screen/us_result.json`，失败保留上一次成功结果。用 `journalctl -u wyckoff-us-funnel` 查执行状态。API 进程通过共享组只读访问报告，`GET /api/market/us-screen` 仅返回本人可见的日期、覆盖数、分层数量和最多 100 条候选摘要。读盘室的快捷入口按报告日期展示，部分覆盖不能视作全市场结论。行业缺失时注意核对 L3 的行业覆盖数。

## wxjer 运行方式

在 `runtime/` 执行 `uv sync --frozen`。服务端注入 `WYCKOFF_MARKET_DSN` 后可执行 `uv run --frozen python scripts/market_funnel_job.py --market us`。仅授予独立账号对 `public.stock_hist_cache` 的 SELECT 权限。不要把连接串写入仓库、前端或日志。上游兼容测试显式设置 `WYCKOFF_MARKET_SOURCE=upstream` 并移除 DSN。个人部署不使用该选项。根目录的采集工作流独立运行，嵌套的上游工作流不会被 GitHub 调度。

Python 日线只查 `qfq`。用 `END_CALENDAR_DAY=YYYY-MM-DD` 指定日期上限。港美股漏斗按池内截至该日的最新交易日选取有效报价，基准和历史须在同日有数据。库内缺失或非正成交额用收盘价乘成交量估算。报告列出当日缺报价、估算成交额及预筛后日线不足的数量。没有有效历史或同日基准时停止，部分覆盖时结果仅代表可用样本。分钟线、历史全市场 RPS 和未入库的市值与行业信息不能据日线推断。

美股沿用上游静态 `data/market_universes/us.txt`，默认 0.5 美元、30 万美元成交额门槛，按成交额取前 3,500 只，读取 320 根日线，至少 220 根。默认基准依次为 SPY、QQQ。沿用上游成交额门槛导致空池时去掉该门槛重排的行为。历史研究使用当前成分时须注明存活偏差。

本目录只放操作/架构说明（怎么跑、契约是什么），不放研究结论。

研究假设与回测证据请开/更新 GitHub Issue；不要把 RESULTS/图表/ablation 证据落到仓库 docs。
