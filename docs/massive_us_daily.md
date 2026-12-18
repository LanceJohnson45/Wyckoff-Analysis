# 美股日更

根目录 `US Daily Market Data` 在美东周二至周六 00:23 拉取前一交易日的 Massive 全市场日线，`US Daily Bar Refresh` 手动入口复用相同工作流。运行时只读服务已读取 `public.us_daily_bars`，采集不改应用代码，不删旧行情表。

使用现有 PostgreSQL Secrets 和 `MASSIVE_API_KEY`。密钥只在本机 `.env` 和 Actions Secrets 中配置，不写入脚本。Python 3.12，`uv sync --frozen --no-dev`。

每个交易日一次 grouped daily 请求，排除 OTC，使用 `adjusted=true` 拆股复权。`v`、`vw`、`n` 分别存为 `volume`、`vwap`、`trade_count`。共享 PostgreSQL 限频槽保证请求间隔 13 秒，包含重试。429 最少等待 65 秒，网络和 5xx 有界重试。不会回退到 Yahoo 或 Tickflow。

已完成一次 501 个交易日回补。日更补齐窗口内的缺口，并重新请求最近三个交易日以覆盖上游修订。窗口限制在免费两年范围内，最多保留 501 个交易日，节假日分布可能使两年内少于 501 日。新表超出窗口的数据在成功更新和拆股检查后清理，旧表不受影响。

拆股接口检查至请求时的美东日期，包含隔夜已生效事件。对库内受影响证券重新获取窗口内拆股复权历史，原子替换并记录事件。历史返回不完整时保留该证券原有历史并失败告警，不混入未复权数据。首次检查可能重取近期已发生拆股的证券。

基准 `INDEX:US:SPY`、`INDEX:US:QQQ`、`INDEX:US:IWM` 分别由表内 `SPY`、`QQQ`、`IWM` 提供，日更要求三者覆盖全部目标交易日。零成交量及其缺失的可选字段按上游保留，不伪造 VWAP 或笔数。

手动运行入口如下，指定已经完成的交易日。采集器要求表和初始回补已经存在，日更不自动建表或复制权限。

```bash
uv run --frozen --no-dev python scripts/massive_us_daily.py --daily --end-date 2026-12-17
```

产物在 `logs/massive_us/`，含控制台日志、覆盖报告、通知摘要和本次拉取的压缩原始响应。工作流上传报告和日志，保留 7 天。失败和成功沿用既有通知渠道。

接口契约参考 [Daily Market Summary](https://massive.com/docs/rest/stocks/aggregates/daily-market-summary) 和 [Splits](https://massive.com/docs/rest/stocks/corporate-actions/splits)。

拆股历史刷新仅覆盖该证券已经入库的交易日。单股范围接口返回的其他日期（例如证券转入 OTC 后的记录）不加入上市市场数据。若原有交易日缺失或返回的原有记录不合格，任务仍会失败并明确给出证券和异常日期。
