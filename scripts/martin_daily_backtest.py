"""基于本地 VPS PostgreSQL 的日 K 版 Martin Luk 盘后扫描与 A/B 历史回测脚本。

同池对比两种无分时入场方式：
1. breakout_high：D 日盘后出池 -> D+1 日盘中突破 D.high 触发（Buy Stop-Limit）+ D.low 结构止损
2. next_open：D 日盘后出池 -> D+1 日开盘直买 + 同口径结构止损
全程扣减双边交易摩擦成本，输出存活样本量、日均命中数、触发率、净收益、R 倍数及超额收益。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd
import psycopg

ROOT = Path(__file__).resolve().parents[1]
if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(ROOT))

from core.martin_luk_daily import MartinDailyConfig, compute_martin_factors, scan_martin_daily, simulate_daily_trade
from core.trade_friction import round_trip_cost_pct


def _read_market_dsn() -> str:
    val = os.environ.get("WYCKOFF_MARKET_DSN", "").strip()
    if val:
        return val
    cred_dir = os.environ.get("CREDENTIALS_DIRECTORY", "").strip()
    if cred_dir:
        cred_path = Path(cred_dir) / "wyckoff-attribution.market_dsn"
        if cred_path.is_file():
            return cred_path.read_text(encoding="utf-8").strip()
    raise KeyError("Missing WYCKOFF_MARKET_DSN")


def _load_universe_frames(
    dsn: str,
    market: str,
    lookback_sessions: int,
    max_symbols: int,
) -> tuple[list[date], dict[date, float], dict[str, pd.DataFrame]]:
    bench_sym = "SPY" if market == "us" else "INDEX:CN:000300"
    with psycopg.connect(dsn, connect_timeout=8) as conn:
        if market == "us":
            d_rows = conn.execute(
                "SELECT date, close FROM public.us_daily_bars WHERE symbol = 'SPY' ORDER BY date DESC LIMIT %s",
                (lookback_sessions,),
            ).fetchall()
            dates = sorted(r[0] for r in d_rows)
            bench = {r[0]: float(r[1]) for r in d_rows}
            start_day = dates[0]
            sym_rows = conn.execute(
                """
                SELECT symbol FROM public.us_daily_bars
                WHERE date = %s AND close >= 5 AND volume > 0
                ORDER BY (close * volume) DESC LIMIT %s
                """,
                (dates[-1], max_symbols),
            ).fetchall()
            syms = [r[0] for r in sym_rows if r[0] != "SPY"]
            raw = conn.execute(
                """
                SELECT symbol, date, open, high, low, close, volume
                FROM public.us_daily_bars
                WHERE date >= %s AND symbol = ANY(%s::text[])
                ORDER BY symbol, date
                """,
                (start_day, syms),
            ).fetchall()
        else:
            d_rows = conn.execute(
                """
                SELECT date, close FROM public.stock_hist_cache
                WHERE symbol = %s AND adjust = 'qfq' ORDER BY date DESC LIMIT %s
                """,
                (bench_sym, lookback_sessions),
            ).fetchall()
            dates = sorted(r[0] for r in d_rows)
            bench = {r[0]: float(r[1]) for r in d_rows}
            start_day = dates[0]
            sym_rows = conn.execute(
                """
                SELECT symbol FROM public.stock_hist_cache
                WHERE date = %s AND adjust = 'qfq' AND symbol ~ '^[0-9]{6}$' AND close >= 3 AND volume > 0
                ORDER BY (close * volume) DESC LIMIT %s
                """,
                (dates[-1], max_symbols),
            ).fetchall()
            syms = [r[0] for r in sym_rows]
            raw = conn.execute(
                """
                SELECT symbol, date, open, high, low, close, volume
                FROM public.stock_hist_cache
                WHERE adjust = 'qfq' AND date >= %s AND symbol = ANY(%s::text[])
                ORDER BY symbol, date
                """,
                (start_day, syms),
            ).fetchall()

    grouped: dict[str, list[tuple[Any, ...]]] = {}
    for row in raw:
        grouped.setdefault(row[0], []).append(row[1:])
    frames = {
        sym: pd.DataFrame(rows, columns=["date", "open", "high", "low", "close", "volume"])
        for sym, rows in grouped.items()
        if len(rows) >= 85
    }
    return dates, bench, frames


def _summarize_trades(trades: list[dict[str, Any]], total_signals: int, bench_ret_5d: float) -> dict[str, Any]:
    if not trades:
        return {"signals": total_signals, "triggered": 0, "trigger_rate_pct": 0.0}
    cnt = len(trades)
    wins = sum(1 for t in trades if t["net_return_pct"] > 0)
    stops = sum(1 for t in trades if "stop" in t["reason"])
    avg_ret = sum(t["net_return_pct"] for t in trades) / cnt
    avg_r = sum(t["r_multiple"] for t in trades) / cnt
    avg_risk = sum(t["risk_pct"] for t in trades) / cnt
    return {
        "signals": total_signals,
        "triggered": cnt,
        "trigger_rate_pct": round(cnt / max(total_signals, 1) * 100.0, 1),
        "win_rate_pct": round(wins / cnt * 100.0, 2),
        "stop_rate_pct": round(stops / cnt * 100.0, 2),
        "avg_net_return_pct": round(avg_ret, 2),
        "avg_excess_vs_bench_pct": round(avg_ret - bench_ret_5d, 2),
        "avg_r_multiple": round(avg_r, 3),
        "avg_risk_pct": round(avg_risk, 2),
    }


def run_backtest(
    dsn: str,
    market: str,
    days: int,
    max_symbols: int,
    top_k: int,
    scan_latest: bool,
) -> dict[str, Any]:
    t0 = time.monotonic()
    cfg = MartinDailyConfig.for_market(market)
    cost_pct = round_trip_cost_pct() if market == "cn" else 0.08
    lookback = max(days + 100, 160)
    dates, bench, raw_frames = _load_universe_frames(dsn, market, lookback, max_symbols)
    computed = {sym: compute_martin_factors(df, cfg) for sym, df in raw_frames.items()}

    if scan_latest:
        latest_day = dates[-1]
        b_ret = (
            ((bench[latest_day] / bench[dates[-cfg.rs_window - 1]] - 1.0) * 100.0)
            if len(dates) > cfg.rs_window
            else None
        )
        hits = []
        for sym, df in computed.items():
            if df.iloc[-1]["date"] != latest_day:
                continue
            sig = scan_martin_daily(df, cfg, bench_rs_return=b_ret, symbol=sym)
            if sig:
                hits.append(sig)
        hits.sort(key=lambda x: x["score"], reverse=True)
        return {
            "market": market,
            "as_of": latest_day.isoformat(),
            "universe_survived": len(computed),
            "total_hits": len(hits),
            "top_candidates": hits[:top_k],
            "elapsed_s": round(time.monotonic() - t0, 2),
        }

    eval_dates = dates[-days - cfg.hold_sessions : -cfg.hold_sessions]
    date_to_idx = {d: i for i, d in enumerate(dates)}
    trades_a: list[dict[str, Any]] = []
    trades_b: list[dict[str, Any]] = []
    total_signals = 0
    bench_5d_samples: list[float] = []

    for day in eval_dates:
        d_idx = date_to_idx[day]
        b_prev = bench.get(dates[d_idx - cfg.rs_window]) if d_idx >= cfg.rs_window else None
        b_curr = bench.get(day)
        b_ret_rs = ((b_curr / b_prev - 1.0) * 100.0) if (b_prev and b_curr) else None
        b_exit = bench.get(dates[d_idx + cfg.hold_sessions])
        if b_curr and b_exit:
            bench_5d_samples.append((b_exit / b_curr - 1.0) * 100.0)

        day_hits: list[tuple[dict[str, Any], pd.DataFrame, int]] = []
        for sym, df in computed.items():
            pos_arr = df.index[df["date"] == day].tolist()
            if not pos_arr:
                continue
            pos = pos_arr[0]
            sig = scan_martin_daily(df.iloc[: pos + 1], cfg, bench_rs_return=b_ret_rs, symbol=sym)
            if sig:
                day_hits.append((sig, df, pos))
        day_hits.sort(key=lambda item: item[0]["score"], reverse=True)

        for sig, df, pos in day_hits[:top_k]:
            total_signals += 1
            fut_df = df.iloc[pos + 1 : pos + 1 + cfg.hold_sessions]
            fut_bars = [
                (str(r.date), float(r.open), float(r.high), float(r.low), float(r.close))
                for r in fut_df.itertuples(index=False)
            ]
            tr_a = simulate_daily_trade(sig, fut_bars, cfg, entry_mode="breakout_high", cost_pct=cost_pct)
            tr_b = simulate_daily_trade(sig, fut_bars, cfg, entry_mode="next_open", cost_pct=cost_pct)
            if tr_a:
                trades_a.append(tr_a)
            if tr_b:
                trades_b.append(tr_b)

    avg_bench_5d = round(sum(bench_5d_samples) / max(len(bench_5d_samples), 1), 2)
    return {
        "market": market,
        "window": f"{eval_dates[0].isoformat()} ~ {eval_dates[-1].isoformat()}",
        "eval_days": len(eval_dates),
        "universe_survived": len(computed),
        "cost_pct": round(cost_pct, 3),
        "avg_signals_per_day": round(total_signals / max(len(eval_dates), 1), 2),
        "benchmark_avg_5d_pct": avg_bench_5d,
        "mode_a_breakout_high": _summarize_trades(trades_a, total_signals, avg_bench_5d),
        "mode_b_next_open": _summarize_trades(trades_b, total_signals, avg_bench_5d),
        "elapsed_s": round(time.monotonic() - t0, 2),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--market", choices=["us", "cn"], default="us")
    parser.add_argument("--days", type=int, default=60, help="回测交易日数")
    parser.add_argument("--max-symbols", type=int, default=1500, help="按成交额截断的股票池上限")
    parser.add_argument("--top-k", type=int, default=5, help="每日最多取前 K 只最高分候选")
    parser.add_argument("--scan-latest", action="store_true", help="仅执行最新交易日盘后扫描并输出挂单计划")
    args = parser.parse_args()

    result = run_backtest(_read_market_dsn(), args.market, args.days, args.max_symbols, args.top_k, args.scan_latest)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
