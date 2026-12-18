"""Read the scheduled collectors' PostgreSQL bars without a write or network fallback."""

from __future__ import annotations

import os
import re
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date

import pandas as pd
import psycopg

from core.ohlc_guard import sanitize_ohlcv_frame

_COLUMNS = {
    "date": "日期",
    "open": "开盘",
    "high": "最高",
    "low": "最低",
    "close": "收盘",
    "volume": "成交量",
    "amount": "成交额",
    "pct_chg": "涨跌幅",
    "turnover_rate": "换手率",
    "amplitude": "振幅",
}
_BARS = """
SELECT requested.symbol, bar.*
FROM unnest(%s::text[]) AS requested(symbol)
CROSS JOIN LATERAL (
    SELECT date, open, high, low, close, volume, amount, pct_chg, turnover_rate, amplitude
    FROM public.stock_hist_cache
    WHERE symbol = requested.symbol AND adjust = 'qfq' AND date BETWEEN %s AND %s
    ORDER BY date DESC LIMIT %s
) AS bar
ORDER BY requested.symbol, bar.date
"""
_US_BARS = """
SELECT requested.symbol, bar.*
FROM unnest(%s::text[]) AS requested(symbol)
CROSS JOIN LATERAL (
    SELECT date, open, high, low, close, volume,
           NULL::double precision AS amount, NULL::double precision AS pct_chg,
           NULL::double precision AS turnover_rate, NULL::double precision AS amplitude
    FROM public.us_daily_bars
    WHERE symbol = replace(regexp_replace(requested.symbol, '^(INDEX:)?US:', ''), '-', '.')
      AND date BETWEEN %s AND %s
    ORDER BY date DESC LIMIT %s
) AS bar
ORDER BY requested.symbol, bar.date
"""


def enabled() -> bool:
    # The fork defaults to PG even if a service lost its credentials during restart.
    return bool(os.getenv("WYCKOFF_MARKET_DSN")) or os.getenv("WYCKOFF_MARKET_SOURCE") != "upstream"


def cache_key(symbol: str, *, index: bool = False) -> str:
    code = symbol.strip().upper()
    if re.fullmatch(r"\d{6}(?:\.(?:SH|SZ|BJ))?", code):
        is_index = index or re.fullmatch(r"000\d{3}\.SH|399\d{3}\.SZ", code)
        return ("INDEX:CN:" if is_index else "") + code[:6]
    if re.fullmatch(r"\d{1,5}\.HK", code):
        return f"HK:{int(code[:-3]):04d}.HK"
    ticker = code.removeprefix("US:").removesuffix(".US")
    if re.fullmatch(r"[A-Z][A-Z0-9]*(?:[.-][A-Z0-9]+)?", ticker):
        prefix = "INDEX:US:" if index else "US:"
        return prefix + ticker.replace(".", "-")
    raise ValueError(f"无法识别行情代码 {symbol}")


@contextmanager
def snapshot() -> Iterator[psycopg.Connection]:
    dsn = os.getenv("WYCKOFF_MARKET_DSN", "").strip()
    if not dsn:
        raise RuntimeError("未配置 WYCKOFF_MARKET_DSN，无法读取行情库")
    try:
        with psycopg.connect(dsn, connect_timeout=8) as conn:
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            conn.execute("SET LOCAL statement_timeout = '30s'")
            yield conn
    except psycopg.Error as exc:
        raise RuntimeError(f"行情库只读查询失败 ({type(exc).__name__})") from None


def histories(
    conn: psycopg.Connection, keys: list[str], start: date, end: date, count: int | None = None
) -> dict[str, pd.DataFrame]:
    if start > end:
        raise ValueError("开始日期晚于截止日")
    rows = bar_rows(conn, keys, start, end, count)
    frame = pd.DataFrame.from_records(rows, columns=["symbol", *_COLUMNS])
    if frame.empty:
        return {}
    frame["date"] = frame["date"].astype(str)
    for key in list(_COLUMNS)[1:]:
        frame[key] = pd.to_numeric(frame[key], errors="coerce")
    latest = frame.groupby("symbol")["date"].max()
    frame, _ = sanitize_ohlcv_frame(frame)
    frame = frame.dropna(subset=["volume"])
    frame["pct_chg"] = frame.pct_chg.fillna(frame.groupby("symbol").close.pct_change(fill_method=None) * 100)
    return {
        key: group.drop(columns="symbol").reset_index(drop=True)
        for key, group in frame.groupby("symbol", sort=False)
        if group.date.iloc[-1] == latest[key]
    }


def bar_rows(conn: psycopg.Connection, keys: list[str], start: date, end: date, count: int | None):
    """分别读取两市，保持股票代码和日期的索引查询。"""
    us = [key for key in dict.fromkeys(keys) if key.startswith(("US:", "INDEX:US:"))]
    other = [key for key in dict.fromkeys(keys) if key not in us]
    rows = []
    for selected, query in ((us, _US_BARS), (other, _BARS)):
        if selected:
            rows.extend(conn.execute(query, (selected, start, end, count)).fetchall())
    return rows


def latest_date(conn: psycopg.Connection, keys: list[str], end: date) -> date | None:
    """保留最新原始行情日期，不能因后续校验失败而悄悄倒退交易日。"""
    return max((row[1] for row in bar_rows(conn, keys, date.min, end, 1)), default=None)


def history(
    symbol: str, start: str | date, end: str | date, *, index: bool = False, adjust: str = "qfq"
) -> pd.DataFrame:
    if adjust != "qfq":
        raise ValueError("行情库只提供前复权日线，请指定 qfq")
    key = cache_key(symbol, index=index)
    with snapshot() as conn:
        bars = histories(conn, [key], pd.Timestamp(start).date(), pd.Timestamp(end).date()).get(key)
    if bars is None:
        raise RuntimeError(f"行情库缺少有效日线 {key} {start} 至 {end}")
    result = bars if index else bars.rename(columns=_COLUMNS)
    result.attrs["source"] = "postgresql"
    return result
