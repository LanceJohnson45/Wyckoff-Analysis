# Changelog

## Unreleased

### 改进
- **A 股行业与题材标签入库**：新增 `public.instrument_tags`（一行一个标签，含反向覆盖索引）与 `public.tag_sync_progress`；`wyckoff-cn-tags.timer` 每天用最小权限角色写东财 F10 的行业/申万行业/地域/概念/指数资金/风格标签，抓取按页记进度，被限频就次日续跑，抓完当月空转退出。漏斗按 `industry` 做 L3 行业共振（`top_n_sectors=5`），标签为空时退化为直通并提示。
- **个人站接入 A 股收盘漏斗**：新增 `cn` 市场（`WYCKOFF_SCREEN_MARKET=cn` + `wyckoff-cn-funnel.{service,timer}`），从行情库的 6 位代码取池、按成交额截断到 3,200 只，产出 `cn_result.json` / `cn-YYYY-MM-DD.json`；`GET /api/market/cn-screen`、`GET /api/market/review?market=cn` 与美股同构，读盘室筛选面板与 `/tracking`、`/attribution` 按市场切换并默认 A 股。
- **个人站漏斗工具改读本地报告**：`screen_stocks` 与 `query_recommendations` 新增 `market` 参数（默认 A 股），Node 入口注入 `SCREEN_REPORT` / `PATTERN_REVIEW` 后直接读收盘筛选报告与行情库算出的 T+N 复盘，公共 Worker 仍读推荐表。
- **星球会员硬切与权限解耦**：Web、Worker、TUI 和数据库统一使用 `planet_members` 语义；会员身份不再代替个人 TickFlow/Tushare 或模型配置，单股分析只在真实行情 Key 就绪后开放；前后端到期日统一按 `Asia/Shanghai` 自然日判断。
- **DeepSeek V4 全链路适配**：官方 Flash/Pro 统一支持 1M 上下文、`off/low/high/max` 思考强度和 Responses 联网搜索；旧 `deepseek-chat` / `deepseek-reasoner` 配置在官方端点按原思考语义迁移，代理端点保持普通兼容协议。网页专项报告、读盘室、后台任务、TUI 与桌面打包使用各自明确的完整输出策略。

### 修复
- **漏斗工具静默空结果**：`execScreenStocks` 不再丢弃 Supabase `error`，读不到表和读不到数据分开提示，避免“表不存在”被展示成“今天没票”或误导成会员限制。
- **读盘室发布就绪校验**：生产 Worker 强制使用独立工具审批签名密钥，健康检查和部署流程会在密钥缺失或强度不足时直接失败，不再等到用户发起对话后才暴露配置错误。
- **TUI 模型故障切换**：本地和云端的 `deepseek` 配置统一识别为专用官方 provider；备用配置不可用时不再覆盖默认模型的原始错误，状态栏同步显示实际活跃模型。

## 0.9.3 (2026-05-19)

### 改进
- **记忆系统精简**: 只提取 `[偏好]` 和 `[决策]`，移除 `[股票]`/`[市场]` 等噪声类型
- **语义去重**: 新记忆保存时用 LLM 判断是否与已有记忆重复，避免同义反复
- **Ctrl+C 即时中断**: 流式等待从 60s 改为 0.5s 粒度轮询，按下即断
- **断联友好提示**: 网络异常不再静默卡死，显示中文错误信息
- **`/changelog` 命令**: 查看版本更新日志
