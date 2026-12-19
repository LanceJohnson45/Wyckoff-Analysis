"""基于生产漏斗历史观测（signal_observations）的执行闸门组合消融回测脚本。

严格遵循 Strategy Evidence Rules：
1. 100% 消费生产 run_market_funnel 已落库的 signal_observations，不手搓选股代理；
2. 扣除真实双边摩擦成本（A 股 round_trip_cost_pct ~0.202%，美股 0.08%）；
3. 完整输出单改与组合消融（V0 Baseline / V1 大盘闸门 / V2 突破确认 / V3 移动止损 / V4 全组合 / V5 突破+移动止损），
   对比笔数、胜率、盈亏比、扣费均收益、总收益率与最大回撤。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import psycopg

ROOT = Path(__file__).resolve().parents[1]
if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(ROOT))

from core.trade_friction import round_trip_cost_pct


@dataclass(frozen=True)
class VariantSpec:
    name: str
    regime_gate: bool = False
    breakout_entry: bool = False
    trailing_exit: bool = False
    max_gap_up: float = 0.04
    max_stop_pct: float = 0.06
    fixed_stop_pct: float = 0.06
    hold_sessions: int = 5
    max_hold_trailing: int = 20


VARIANTS: tuple[VariantSpec, ...] = (
    VariantSpec("V0_baseline"),
    VariantSpec("V1_regime_only", regime_gate=True),
    VariantSpec("V2_breakout_only", breakout_entry=True),
    VariantSpec("V3_trailing_only", trailing_exit=True),
    VariantSpec("V4_full_combo", regime_gate=True, breakout_entry=True, trailing_exit=True),
    VariantSpec("V5_breakout_trailing", breakout_entry=True, trailing_exit=True),
)


def _read_dsn(env_name: str, cred_name: str) -> str:
    val = os.environ.get(env_name, "").strip()
    if val:
        return val
    cred_dir = os.environ.get("CREDENTIALS_DIRECTORY", "").strip()
    if cred_dir:
        p = Path(cred_dir) / cred_name
        if p.is_file():
            return p.read_text(encoding="utf-8").strip()
    raise KeyError(f"Missing {env_name}")


def compute_regime_ok(all_dates: list[date], bench: dict[date, tuple[float, float, float, float]]) -> dict[date, bool]:
    """大盘水温闸门：收盘站上 MA20 且 MA20 不向下（>= 3 日前 MA20）。"""
    closes: list[tuple[date, float]] = [(d, bench[d][3]) for d in all_dates if d in bench and bench[d][3] > 0]
    ma20: dict[date, float] = {}
    for i, (d, _) in enumerate(closes):
        if i >= 19:
            ma20[d] = sum(c for _, c in closes[i - 19 : i + 1]) / 20.0
    out: dict[date, bool] = {}
    for i, (d, c) in enumerate(closes):
        if d not in ma20 or i < 22:
            out[d] = False
            continue
        prev_d = closes[i - 3][0]
        out[d] = c >= ma20[d] and ma20[d] >= ma20.get(prev_d, ma20[d])
    return out


def _calc_ma10(sym_bars: dict[date, tuple[float, float, float, float]], dates: list[date]) -> dict[date, float]:
    seq = [(d, sym_bars[d][3]) for d in dates if d in sym_bars and sym_bars[d][3] > 0]
    return {d: sum(c for _, c in seq[i - 9 : i + 1]) / 10.0 for i, (d, _) in enumerate(seq) if i >= 9}


def simulate_variant(
    spec: VariantSpec,
    all_dates: list[date],
    start_day: date,
    by_day: dict[date, list[dict[str, Any]]],
    bars: dict[str, dict[date, tuple[float, float, float, float]]],
    regime_ok: dict[date, bool],
    *,
    market: str,
    cost_rate: float,
    initial_capital: float = 100_000.0,
    max_positions: int = 4,
) -> dict[str, Any]:
    lot_size = 100 if market == "cn" else 1
    t_plus_1 = market == "cn"
    ma10_map = {sym: _calc_ma10(bmap, all_dates) for sym, bmap in bars.items()}

    cash = initial_capital
    positions: dict[str, dict[str, Any]] = {}
    pending: list[dict[str, Any]] = []
    closed_rets: list[float] = []
    stop_count = 0
    equities: list[float] = []

    sim_dates = [d for d in all_dates if d >= start_day]
    for idx, day in enumerate(sim_dates):
        # 1. 入场执行
        for cand in pending:
            code, bkey = cand["symbol"], cand["bar_key"]
            if code in positions or len(positions) >= max_positions:
                continue
            bar = bars.get(bkey, {}).get(day)
            if not bar or bar[0] <= 0:
                continue
            open_px, high_px, _low_px, _close_px = bar
            sig_bar = bars.get(bkey, {}).get(cand["signal_date"])
            sig_high = sig_bar[1] if sig_bar else cand["close"]
            sig_low = sig_bar[2] if sig_bar else cand["close"] * (1 - spec.fixed_stop_pct)

            if spec.breakout_entry or spec.trailing_exit:
                if cand["close"] > 0 and (open_px / cand["close"] - 1.0) > spec.max_gap_up:
                    continue

            stop_px = (
                max(sig_low, open_px * (1 - spec.fixed_stop_pct))
                if spec.trailing_exit
                else round(open_px * (1 - spec.fixed_stop_pct), 4)
            )
            if spec.breakout_entry:
                if open_px <= stop_px or high_px < sig_high:
                    continue
                buy_px = max(open_px, sig_high)
            else:
                if open_px <= stop_px:
                    continue
                buy_px = open_px

            if not spec.trailing_exit:
                stop_px = round(buy_px * (1 - spec.fixed_stop_pct), 4)
            risk_pct = (buy_px - stop_px) / buy_px
            if risk_pct <= 0 or (spec.trailing_exit and risk_pct > spec.max_stop_pct):
                continue

            budget = min(cash, initial_capital / max_positions)
            lots = int(budget / (buy_px * (1 + cost_rate / 2)) // lot_size)
            if lots <= 0:
                continue
            qty = lots * lot_size
            fee = buy_px * qty * (cost_rate / 2)
            cash -= buy_px * qty + fee
            positions[code] = {
                "bar_key": bkey,
                "shares": qty,
                "avg_cost": buy_px,
                "buy_fee": fee,
                "opened_idx": idx,
                "stop_px": stop_px,
                "peak_px": buy_px,
            }
        pending = []

        # 2. 出场检查
        for code in list(positions):
            pos = positions[code]
            bar = bars.get(pos["bar_key"], {}).get(day)
            if not bar or bar[3] <= 0:
                continue
            open_px, high_px, low_px, close_px = bar
            held = idx - pos["opened_idx"]
            if t_plus_1 and held < 1:
                continue
            pos["peak_px"] = max(pos["peak_px"], high_px)

            # 移动止损：盈利 >= +5% 抬止损至保本，盈利后跟踪 MA10 或从最高点回撤 5%
            eff_stop = pos["stop_px"]
            if spec.trailing_exit and pos["peak_px"] >= pos["avg_cost"] * 1.05:
                eff_stop = max(eff_stop, pos["avg_cost"] * 1.002, pos["peak_px"] * 0.95)

            sell_px: float | None = None
            is_stop = False
            if open_px <= eff_stop:
                sell_px, is_stop = open_px, True
            elif (not t_plus_1) and low_px <= eff_stop:
                sell_px, is_stop = eff_stop, True
            elif close_px <= eff_stop:
                sell_px, is_stop = close_px, True
            elif spec.trailing_exit:
                ma10 = ma10_map.get(pos["bar_key"], {}).get(day)
                if held >= 3 and ma10 and close_px < ma10:
                    sell_px = close_px
                elif held >= spec.max_hold_trailing:
                    sell_px = close_px
            elif held >= spec.hold_sessions:
                sell_px = close_px

            if sell_px is None:
                continue
            fee = sell_px * pos["shares"] * (cost_rate / 2)
            cash += sell_px * pos["shares"] - fee
            net_ret = (
                (sell_px * pos["shares"] - fee) / (pos["avg_cost"] * pos["shares"] + pos["buy_fee"]) - 1.0
            ) * 100.0
            closed_rets.append(net_ret)
            if is_stop and net_ret < 0:
                stop_count += 1
            del positions[code]

        # 3. 每日估值
        mv = sum(
            (bars.get(p["bar_key"], {}).get(day, (0, 0, 0, p["avg_cost"]))[3] or p["avg_cost"]) * p["shares"]
            for p in positions.values()
        )
        equities.append(cash + mv)

        # 4. 盘后生成次日候选队列（受大盘水温闸门约束）
        if day in by_day and (not spec.regime_gate or regime_ok.get(day, False)):
            pending = by_day[day][:2]

    peak = initial_capital
    max_dd = 0.0
    for eq in equities:
        peak = max(peak, eq)
        max_dd = min(max_dd, (eq / peak - 1.0) * 100.0)
    wins = [r for r in closed_rets if r > 0]
    losses = [r for r in closed_rets if r <= 0]
    avg_win = sum(wins) / len(wins) if wins else 0.0
    avg_loss = abs(sum(losses) / len(losses)) if losses else 0.0
    final_eq = equities[-1] if equities else initial_capital
    return {
        "variant": spec.name,
        "trades": len(closed_rets),
        "win_rate_pct": round(len(wins) / max(len(closed_rets), 1) * 100.0, 1),
        "stop_loss_rate_pct": round(stop_count / max(len(closed_rets), 1) * 100.0, 1),
        "avg_win_pct": round(avg_win, 2),
        "avg_loss_pct": round(-avg_loss, 2),
        "payoff_ratio": round(avg_win / avg_loss, 2) if avg_loss > 0 else None,
        "expectancy_pct": round(sum(closed_rets) / max(len(closed_rets), 1), 2),
        "total_return_pct": round((final_eq / initial_capital - 1.0) * 100.0, 2),
        "max_drawdown_pct": round(abs(max_dd), 2),
        "final_equity": round(final_eq, 2),
    }


def _norm_bar_sym(sym: str, market: str) -> str:
    s = sym.strip().upper()
    return s[:-3] if (market == "us" and s.endswith(".US")) else s


def run_ablation(market_dsn: str, personal_dsn: str, market: str) -> dict[str, Any]:
    bench_sym = "SPY" if market == "us" else "INDEX:CN:000300"
    cost_pct = round_trip_cost_pct() if market == "cn" else 0.08
    with psycopg.connect(personal_dsn, connect_timeout=8) as pconn:
        obs = pconn.execute(
            """
            SELECT trade_date, symbol, score, entry_close
            FROM personal.signal_observations
            WHERE market = %s AND source = 'pg_replay' AND symbol <> '__NONE__'
            ORDER BY trade_date, candidate_rank
            """,
            (market,),
        ).fetchall()
    if not obs:
        return {"market": market, "error": "no observations"}

    min_day = min(r[0] for r in obs)
    by_day: dict[date, list[dict[str, Any]]] = {}
    syms = set()
    for tdate, sym, score, entry_close in obs:
        bkey = _norm_bar_sym(sym, market)
        syms.add(bkey)
        by_day.setdefault(tdate, []).append(
            {
                "signal_date": tdate,
                "symbol": sym,
                "bar_key": bkey,
                "score": float(score or 0),
                "close": float(entry_close or 0),
            }
        )

    with psycopg.connect(market_dsn, connect_timeout=8) as mconn:
        if market == "us":
            d_rows = mconn.execute(
                "SELECT date FROM public.us_daily_bars WHERE symbol = 'SPY' ORDER BY date DESC LIMIT 120"
            ).fetchall()
            all_dates = sorted(r[0] for r in d_rows)
            raw = mconn.execute(
                "SELECT symbol, date, open, high, low, close FROM public.us_daily_bars WHERE date >= %s AND symbol = ANY(%s::text[]) ORDER BY symbol, date",
                (all_dates[0], sorted(syms | {bench_sym})),
            ).fetchall()
        else:
            d_rows = mconn.execute(
                "SELECT date FROM public.stock_hist_cache WHERE symbol = %s AND adjust = 'qfq' ORDER BY date DESC LIMIT 120",
                (bench_sym,),
            ).fetchall()
            all_dates = sorted(r[0] for r in d_rows)
            raw = mconn.execute(
                "SELECT symbol, date, open, high, low, close FROM public.stock_hist_cache WHERE adjust = 'qfq' AND date >= %s AND symbol = ANY(%s::text[]) ORDER BY symbol, date",
                (all_dates[0], sorted(syms | {bench_sym})),
            ).fetchall()

    bars: dict[str, dict[date, tuple[float, float, float, float]]] = {}
    for sym, d, o, h, l, c in raw:
        bars.setdefault(sym, {})[d] = (float(o), float(h), float(l), float(c))
    bench = bars.get(bench_sym, {})
    regime_ok = compute_regime_ok(all_dates, bench)
    regime_pass_days = sum(1 for d in by_day if regime_ok.get(d, False))

    results = [
        simulate_variant(spec, all_dates, min_day, by_day, bars, regime_ok, market=market, cost_rate=cost_pct / 100.0)
        for spec in VARIANTS
    ]
    return {
        "market": market,
        "window": f"{min_day.isoformat()} ~ {all_dates[-1].isoformat()}",
        "signal_days": len(by_day),
        "observations": len(obs),
        "regime_open_days": regime_pass_days,
        "cost_pct": round(cost_pct, 3),
        "variants": results,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--market", choices=["cn", "us"], default="cn")
    args = parser.parse_args()
    out = run_ablation(
        _read_dsn("WYCKOFF_MARKET_DSN", "wyckoff-attribution.market_dsn"),
        _read_dsn("WYCKOFF_PERSONAL_DSN", "wyckoff-attribution.personal_dsn"),
        args.market,
    )
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
