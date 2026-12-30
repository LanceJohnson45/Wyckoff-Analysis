"""Read quotes, benchmark and ranked histories from one committed market snapshot."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import date
from pathlib import Path

import pandas as pd
import psycopg

from integrations import market_pg
from tools.market_universe_meta import load_symbol_name_map
from utils.trading_clock import resolve_end_calendar_day
from workflows.market_funnel_data import fetch_market_inputs
from workflows.market_funnel_runtime import RuntimeConfig


class DailySnapshot:
    def __init__(self, conn: psycopg.Connection, market: str, as_of: date):
        self.conn = conn
        self.names = load_symbol_name_map((market,))
        self.as_of = as_of
        self.estimated = 0

    def get_quotes(self, symbols: list[str]) -> dict[str, dict]:
        keys = {market_pg.cache_key(s): s for s in symbols}
        bars = market_pg.histories(self.conn, list(keys), self.as_of, self.as_of)
        quotes = {}
        for key, frame in bars.items():
            symbol = keys[key]
            row = frame.iloc[-1].to_dict()
            if not row["amount"] > 0:
                row["amount"] = row["volume"] * row["close"]
                self.estimated += 1
            quotes[symbol] = dict(row, name=self.names.get(symbol), change_pct=row["pct_chg"])
        return quotes

    def get_klines_batch(
        self, symbols: list[str], *, period: str, count: int, adjust: str, index: bool = False
    ) -> dict[str, pd.DataFrame]:
        if period != "1d" or adjust != "forward":
            raise ValueError("行情库只提供前复权日线")
        keys = {market_pg.cache_key(s, index=index): s for s in symbols}
        bars = market_pg.histories(self.conn, list(keys), date.min, self.as_of, count)
        return {keys[k]: df for k, df in bars.items() if df.date.iloc[-1] == self.as_of.isoformat()}

    def get_klines(self, symbol: str, **kwargs) -> pd.DataFrame | None:
        return self.get_klines_batch([symbol], index=True, **kwargs).get(symbol)


def _us_revision(conn: psycopg.Connection, end: date) -> str:
    latest, changed = conn.execute(
        "SELECT max(date), max(update_time) FROM public.us_daily_bars WHERE date <= %s", (end,)
    ).fetchone()
    if latest is None or changed is None:
        raise RuntimeError("美股行情缺少日期或修订时间")
    return f"{latest}/{changed.isoformat()}"


def _cn_revision(conn: psycopg.Connection, end: date) -> str:
    # A 股只认个股 6 位代码（排除 15/51/56/58 开头 ETF 与 INDEX:CN: 基准）。
    latest, changed = conn.execute(
        "SELECT max(date), max(updated_at) FROM public.stock_hist_cache "
        "WHERE symbol ~ '^(00|30|60|68)[0-9]{4}$' AND adjust = 'qfq' AND date <= %s",
        (end,),
    ).fetchone()
    if latest is None or changed is None:
        raise RuntimeError("A 股行情缺少日期或修订时间")
    return f"{latest}/{changed.isoformat()}"


def _revision(conn: psycopg.Connection, market: str, end: date) -> str:
    return _cn_revision(conn, end) if market == "cn" else _us_revision(conn, end)


def cn_universe() -> list[str]:
    """A 股标的池：直接从行情库取个股代码（排除 ETF）。"""
    with market_pg.snapshot() as conn:
        rows = conn.execute(
            "SELECT DISTINCT symbol FROM public.stock_hist_cache "
            "WHERE symbol ~ '^(00|30|60|68)[0-9]{4}$' AND adjust = 'qfq' ORDER BY symbol"
        ).fetchall()
    symbols = [str(row[0]) for row in rows if row and row[0]]
    if not symbols:
        raise RuntimeError("行情库里没有 A 股标的")
    return symbols


def screen_due(report: Path, market: str = "us") -> bool:
    try:
        previous = json.loads(report.read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError):
        return True
    with market_pg.snapshot() as conn:
        return previous.get("fetch_stats", {}).get(f"{market}_revision") != _revision(
            conn, market, resolve_end_calendar_day()
        )


# 兼容旧调用点：美股是默认市场。
def us_screen_due(report: Path) -> bool:
    return screen_due(report, "us")


def fetch_pg_inputs(symbols: list[str], runtime: RuntimeConfig):
    end = resolve_end_calendar_day()
    keys = [market_pg.cache_key(s) for s in symbols]
    with market_pg.snapshot() as conn:
        # Use the newest stock session, never quietly shift a whole pool back to a stale benchmark.
        as_of = market_pg.latest_date(conn, keys, end)
        if as_of is None:
            raise RuntimeError(f"行情库缺少截至 {end} 的股票池日线，共 {len(keys)} 只")
        client = DailySnapshot(conn, runtime.spec.key, as_of)
        batch = replace(runtime, quote_batch_sleep=0, kline_batch_sleep=0)
        quotes, ranked, bench, symbol, bars, stats = fetch_market_inputs(client, symbols, batch)
        if runtime.spec.key in ("us", "cn"):
            stats[f"{runtime.spec.key}_revision"] = _revision(conn, runtime.spec.key, end)
    if bench is None or not bars:
        raise RuntimeError(
            f"{as_of} 行情不足，报价 {len(quotes)}/{len(keys)}，有效日线 {len(bars)}，基准 {symbol or '缺失'}"
        )
    stats.update(
        source="postgresql", as_of=str(as_of), missing_quotes=len(keys) - len(quotes), estimated_amount=client.estimated
    )
    return quotes, ranked, bench, symbol, bars, stats


def refresh_screen(market: str, directory: Path) -> None:
    from workflows.market_funnel_job import run_market_funnel

    label = market.upper()
    report = directory / f"{market}_result.json"
    if not screen_due(report, market):
        print(f"[market-funnel] {label} data unchanged, keeping previous report")
        return
    output = directory / "next.json"
    result = run_market_funnel(market, output=str(output))
    if not result.get("ok"):
        raise RuntimeError(f"{label} 筛选失败，保留原报告")
    try:
        previous = json.loads(report.read_text(encoding="utf-8"))
        previous_date = date.fromisoformat(previous["fetch_stats"]["as_of"])
    except (FileNotFoundError, ValueError, KeyError, TypeError):
        previous_date = None
    if previous_date and previous.get("ok"):
        # The refresh always replaces the inode, so a link keeps the last published revision intact.
        archived = directory / "previous.json"
        archived.unlink(missing_ok=True)
        archived.hardlink_to(report)
        archived.replace(directory / f"{market}-{previous_date.isoformat()}.json")
    output.with_suffix(".md").replace(directory / f"{market}_report.md")
    output.replace(report)


def refresh_us_screen(directory: Path) -> None:
    refresh_screen("us", directory)


if __name__ == "__main__":
    import os

    credentials = Path(os.environ["CREDENTIALS_DIRECTORY"]) / "wyckoff-market.dsn"
    os.environ["WYCKOFF_MARKET_DSN"] = credentials.read_text(encoding="utf-8").strip()
    refresh_screen(os.getenv("WYCKOFF_SCREEN_MARKET", "us").strip().lower(), Path(os.environ["STATE_DIRECTORY"]))
