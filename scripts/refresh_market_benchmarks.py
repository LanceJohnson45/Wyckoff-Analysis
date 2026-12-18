"""Actions数据任务：维护沪深300/SPY完整日线，供本机一并同步。"""

from __future__ import annotations

import argparse
from datetime import date, timedelta
import json
from pathlib import Path
import sys

from dotenv import load_dotenv

BENCHMARK_SCRIPT_ROOT = Path(__file__).resolve().parents[1]
if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(BENCHMARK_SCRIPT_ROOT))
load_dotenv(BENCHMARK_SCRIPT_ROOT / ".env")

from core.kline_quality import check_kline_quality
from core.stock_cache import normalize_hist_df, upsert_cache_data
from integrations.data_source import fetch_index_hist
from integrations.fetch_a_share_csv import _resolve_trading_window
from integrations.market_data_sync import BENCHMARK_SYMBOLS
from utils.trading_clock import resolve_end_calendar_day_for_market


# 读盘室 market_history / market_overview 依赖的 A 股大盘指数（沪深300 由主基准维护）。
EXTRA_CN_INDEXES = ("000001", "399001", "399006", "000016", "000905")


def refresh_benchmark(
    market: str, *, calendar_days: int = 550, end_date: date | None = None, symbol: str | None = None
) -> int:
    """覆盖重取小规模基准历史，保留既有数据源的调整口径。"""
    if market not in BENCHMARK_SYMBOLS or calendar_days < 200:
        raise ValueError("市场必须为 cn/us，历史窗口至少200个自然日")
    symbol = symbol or BENCHMARK_SYMBOLS[market]
    end = end_date or resolve_end_calendar_day_for_market(market)
    required_end = _resolve_trading_window(end, 1).end_trade_date if market == "cn" else end_date
    frame = normalize_hist_df(fetch_index_hist(symbol, end - timedelta(days=calendar_days), end, market=market, min_rows=100, required_end=required_end))
    report = check_kline_quality(frame)
    if not report.ok or len(frame) < 100:
        raise ValueError("基准历史不足或质量检查未通过")
    if not upsert_cache_data(f"INDEX:{market.upper()}:{symbol}", "qfq", "market_benchmark", frame, context="background"):
        raise RuntimeError("基准写入云端失败")
    return len(frame)


def refresh_extra_cn_indexes(end_date: date | None = None) -> dict[str, int | str]:
    """尽力刷新其余大盘指数；单个指数失败只记录，不拖垮主基准任务。"""
    result: dict[str, int | str] = {}
    for symbol in EXTRA_CN_INDEXES:
        try:
            result[symbol] = refresh_benchmark("cn", end_date=end_date, symbol=symbol)
        except Exception as exc:  # noqa: BLE001
            result[symbol] = f"failed: {type(exc).__name__}: {exc}"[:200]
    return result


def main() -> int:
    """数据任务入口，不执行任何形态或交易策略。"""
    parser = argparse.ArgumentParser(description="更新本机分析使用的云端基准日线")
    parser.add_argument("--market", required=True, choices=["cn", "us"])
    parser.add_argument("--end-date", type=date.fromisoformat, help="固定为本轮批次计划的目标日")
    args = parser.parse_args()
    rows = refresh_benchmark(args.market, end_date=args.end_date)
    payload: dict[str, object] = {"market": args.market, "benchmark_rows": rows}
    if args.market == "cn":
        payload["extra_indexes"] = refresh_extra_cn_indexes(args.end_date)
    sys.stdout.write(json.dumps(payload, ensure_ascii=False) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
