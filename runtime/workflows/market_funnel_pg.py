"""Read quotes, benchmark and ranked histories from one committed market snapshot."""

from __future__ import annotations

from dataclasses import replace
from datetime import date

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


def fetch_pg_inputs(symbols: list[str], runtime: RuntimeConfig):
    end = resolve_end_calendar_day()
    keys = [market_pg.cache_key(s) for s in symbols]
    with market_pg.snapshot() as conn:
        # Use the newest stock session, never quietly shift a whole pool back to a stale benchmark.
        as_of = conn.execute(
            """SELECT max(t.date) FROM unnest(%s::text[]) AS u(symbol)
               CROSS JOIN LATERAL (SELECT date FROM public.stock_hist_cache
                   WHERE symbol=u.symbol AND adjust='qfq' AND date<=%s ORDER BY date DESC LIMIT 1) t""",
            (keys, end),
        ).fetchone()[0]
        if as_of is None:
            raise RuntimeError(f"行情库缺少截至 {end} 的股票池日线，共 {len(keys)} 只")
        client = DailySnapshot(conn, runtime.spec.key, as_of)
        batch = replace(runtime, quote_batch_sleep=0, kline_batch_sleep=0)
        quotes, ranked, bench, symbol, bars, stats = fetch_market_inputs(client, symbols, batch)
    if bench is None or not bars:
        raise RuntimeError(
            f"{as_of} 行情不足，报价 {len(quotes)}/{len(keys)}，有效日线 {len(bars)}，基准 {symbol or '缺失'}"
        )
    stats.update(
        source="postgresql", as_of=str(as_of), missing_quotes=len(keys) - len(quotes), estimated_amount=client.estimated
    )
    return quotes, ranked, bench, symbol, bars, stats
