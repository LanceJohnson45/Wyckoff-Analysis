"""Actions 数据任务：维护沪深300及 A 股大盘指数/SPY 完整日线，写入 VPS PostgreSQL。"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv

BENCHMARK_SCRIPT_ROOT = Path(__file__).resolve().parents[1]
if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(BENCHMARK_SCRIPT_ROOT))
load_dotenv(BENCHMARK_SCRIPT_ROOT / ".env")

from core.kline_quality import check_kline_quality
from core.stock_cache import normalize_hist_df, upsert_cache_data
from integrations.fetch_a_share_csv import resolve_trading_window
from integrations.market_data_sync import BENCHMARK_SYMBOLS
from utils.trading_clock import resolve_end_calendar_day_for_market

# 读盘室 market_history / market_overview 依赖的 A 股大盘指数（沪深300 由主基准维护）。
EXTRA_CN_INDEXES = ("000001", "399001", "399006", "000016", "000905")


def _tencent_cn_index_daily(symbol: str, start: date, end: date) -> pd.DataFrame:
    import urllib.request

    prefix = "sz" if symbol.startswith("399") else "sh"
    code = f"{prefix}{symbol}"
    url = f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={code},day,{start.isoformat()},{end.isoformat()},500,qfq"
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=15) as resp:
        payload = json.loads(resp.read().decode("utf-8", errors="ignore"))
    node = (payload.get("data") or {}).get(code) or {}
    bars = node.get("qfqday") or node.get("day") or []
    if not bars:
        raise RuntimeError(f"tencent index empty for {symbol}")
    rows = []
    for r in bars:
        if not isinstance(r, list) or len(r) < 6:
            continue
        rows.append(
            {
                "date": str(r[0])[:10],
                "open": float(r[1]),
                "close": float(r[2]),
                "high": float(r[3]),
                "low": float(r[4]),
                "volume": float(r[5]) * 100.0,
            }
        )
    frame = pd.DataFrame(rows).dropna(subset=["date", "close"]).sort_values("date").drop_duplicates("date", keep="last")
    frame["pct_chg"] = frame["close"].pct_change(fill_method=None) * 100.0
    return frame.loc[frame["date"].between(start.isoformat(), end.isoformat())].reset_index(drop=True)


def _sina_cn_index_daily(symbol: str, start: date, end: date) -> pd.DataFrame:
    import akshare as ak

    prefix = "sz" if symbol.startswith("399") else "sh"
    frame = ak.stock_zh_index_daily(symbol=f"{prefix}{symbol}")
    if frame is None or frame.empty:
        raise RuntimeError(f"sina index empty for {symbol}")
    frame = frame.copy()
    frame["date"] = pd.to_datetime(frame["date"], errors="coerce").dt.strftime("%Y-%m-%d")
    for col in ("open", "high", "low", "close", "volume"):
        frame[col] = pd.to_numeric(frame[col], errors="coerce")
    frame = frame.sort_values("date").drop_duplicates("date", keep="last")
    frame["pct_chg"] = frame["close"].pct_change(fill_method=None) * 100.0
    return frame.loc[frame["date"].between(start.isoformat(), end.isoformat())].reset_index(drop=True)


def _yfinance_us_index_daily(symbol: str, start: date, end: date) -> pd.DataFrame:
    import yfinance as yf

    df = yf.download(
        symbol, start=start.isoformat(), end=(end + timedelta(days=1)).isoformat(), auto_adjust=True, progress=False
    )
    if df is None or df.empty:
        raise RuntimeError(f"yfinance empty for {symbol}")
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = df.columns.get_level_values(0)
    df = df.reset_index()
    date_col = "Date" if "Date" in df.columns else df.columns[0]
    out = (
        pd.DataFrame(
            {
                "date": pd.to_datetime(df[date_col]).dt.strftime("%Y-%m-%d"),
                "open": pd.to_numeric(df["Open"], errors="coerce"),
                "high": pd.to_numeric(df["High"], errors="coerce"),
                "low": pd.to_numeric(df["Low"], errors="coerce"),
                "close": pd.to_numeric(df["Close"], errors="coerce"),
                "volume": pd.to_numeric(df["Volume"], errors="coerce"),
            }
        )
        .dropna(subset=["date", "close"])
        .sort_values("date")
        .drop_duplicates("date", keep="last")
        .reset_index(drop=True)
    )
    out["pct_chg"] = out["close"].pct_change(fill_method=None) * 100.0
    return out


def fetch_benchmark_frame(
    symbol: str, start: date, end: date, *, market: str, required_end: date | None
) -> pd.DataFrame:
    if market == "us":
        frame = _yfinance_us_index_daily(symbol, start, end)
    else:
        try:
            frame = _tencent_cn_index_daily(symbol, start, end)
        except Exception:  # noqa: BLE001
            frame = _sina_cn_index_daily(symbol, start, end)
    if len(frame) < 100:
        raise RuntimeError(f"benchmark insufficient history rows={len(frame)} for {symbol}")
    if required_end and str(frame["date"].max()) < required_end.isoformat():
        raise RuntimeError(f"benchmark stale latest={frame['date'].max()}, required={required_end}")
    return frame


def refresh_benchmark(
    market: str, *, calendar_days: int = 550, end_date: date | None = None, symbol: str | None = None
) -> int:
    """覆盖重取小规模基准历史，统一以股为单位写入 VPS PostgreSQL。"""
    if market not in BENCHMARK_SYMBOLS or calendar_days < 200:
        raise ValueError("市场必须为 cn/us，历史窗口至少200个自然日")
    symbol = symbol or BENCHMARK_SYMBOLS[market]
    end = end_date or resolve_end_calendar_day_for_market(market)
    required_end = resolve_trading_window(end, 1).end_trade_date if market == "cn" else end_date
    raw = fetch_benchmark_frame(
        symbol, end - timedelta(days=calendar_days), end, market=market, required_end=required_end
    )
    frame = normalize_hist_df(raw)
    report = check_kline_quality(frame)
    if not report.ok or len(frame) < 100:
        raise ValueError("基准历史不足或质量检查未通过")
    if not upsert_cache_data(
        f"INDEX:{market.upper()}:{symbol}", "qfq", "market_benchmark", frame, context="background"
    ):
        raise RuntimeError("基准写入数据库失败")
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
    parser = argparse.ArgumentParser(description="更新基准日线至 VPS PostgreSQL")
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
