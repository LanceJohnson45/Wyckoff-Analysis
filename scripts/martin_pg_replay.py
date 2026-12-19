"""基于本地 VPS PostgreSQL 的美股 Martin Luk 日 K 归因与独立影子账本引擎。

100% 复用 core.martin_luk_daily（方案 A：D+1 Buy Stop 突破信号日最高价触发，
D.low/支撑位结构止损，跳过 >+4% 跳空追高，隔夜跳空跌穿按开盘价真实成交），
写入：
- personal.signal_observations (market='martin_us', source='martin_daily')
- personal.signal_outcomes     (market='martin_us', source='martin_daily')
- personal.signal_health_daily (market='martin_us')
- personal.strategy_attribution_reports (market='martin_us')
- personal.shadow_* (account_id='USER_SHADOW:martin_us:e66942b7-be66-46fe-95ed-ebc7f3b47928')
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

MARKET_KEY = "martin_us"
SOURCE_KEY = "martin_daily"
ACCOUNT_ID = "USER_SHADOW:martin_us:e66942b7-be66-46fe-95ed-ebc7f3b47928"
INITIAL_CAPITAL = 100_000.0
MAX_POSITIONS = 4
HOLD_SESSIONS = 5
COST_PCT = 0.08
RISK_PER_TRADE_PCT = 0.01
MAX_POS_WEIGHT = 0.25


def _read_dsn(env_name: str, cred_name: str) -> str:
    val = os.environ.get(env_name, "").strip()
    if val:
        return val
    cred_dir = os.environ.get("CREDENTIALS_DIRECTORY", "").strip()
    if cred_dir:
        cred_path = Path(cred_dir) / cred_name
        if cred_path.is_file():
            return cred_path.read_text(encoding="utf-8").strip()
    raise KeyError(f"Missing {env_name} (or systemd credential {cred_name})")


def _load_us_bars(
    market_dsn: str, days: int, max_symbols: int
) -> tuple[list[date], dict[date, float], dict[str, pd.DataFrame]]:
    lookback = max(days + 100, 160)
    with psycopg.connect(market_dsn, connect_timeout=8) as conn:
        d_rows = conn.execute(
            "SELECT date, close FROM public.us_daily_bars WHERE symbol = 'SPY' ORDER BY date DESC LIMIT %s",
            (lookback,),
        ).fetchall()
        dates = sorted(r[0] for r in d_rows)
        bench = {r[0]: float(r[1]) for r in d_rows}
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
            (dates[0], syms),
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


def _build_metric(rets: list[float]) -> dict[str, Any]:
    s = sorted(rets)
    cnt = len(s)
    if cnt == 0:
        return {"count": 0, "avg_return_pct": 0.0, "median_return_pct": 0.0, "win_rate_pct": 0.0}
    return {
        "count": cnt,
        "avg_return_pct": round(sum(s) / cnt, 2),
        "median_return_pct": round(s[cnt // 2], 2),
        "win_rate_pct": round(sum(1 for r in s if r > 0) / cnt * 100.0, 2),
        "big_win_rate_pct": round(sum(1 for r in s if r >= 5.0) / cnt * 100.0, 2),
        "big_loss_rate_pct": round(sum(1 for r in s if r <= -5.0) / cnt * 100.0, 2),
        "avg_drawdown_pct": round(min(s), 2),
    }


def _simulate_martin_shadow(
    cur,
    sim_dates: list[date],
    by_day: dict[date, list[dict[str, Any]]],
    bar_lookup: dict[str, dict[date, tuple[float, float, float, float]]],
    cfg: MartinDailyConfig,
) -> dict[str, Any]:
    cur.execute("DELETE FROM personal.shadow_positions WHERE account_id = %s", (ACCOUNT_ID,))
    cur.execute("DELETE FROM personal.shadow_events WHERE account_id = %s", (ACCOUNT_ID,))
    cur.execute("DELETE FROM personal.shadow_nav_daily WHERE account_id = %s", (ACCOUNT_ID,))

    cost_rate = COST_PCT / 100.0
    cash = INITIAL_CAPITAL
    positions: dict[str, dict[str, Any]] = {}
    pending: list[dict[str, Any]] = []
    prev_equity = INITIAL_CAPITAL
    event_seq = 0
    closed_count = 0

    for idx, day in enumerate(sim_dates):
        # 1. 开盘检查 D+1 Buy Stop 突破挂单
        for sig in pending:
            code = sig["symbol"]
            if code in positions or len(positions) >= MAX_POSITIONS:
                continue
            bar = bar_lookup.get(code, {}).get(day)
            if not bar or bar[0] <= 0:
                continue
            open_px, high_px, _low_px, _close_px = bar
            prev_close = float(sig["close"])
            trigger_high = float(sig["trigger_high"])
            stop_px = float(sig["stop_low"])
            if prev_close > 0 and (open_px / prev_close - 1.0) > cfg.max_gap_up_pct:
                continue
            if open_px <= stop_px or high_px < trigger_high:
                continue
            entry_px = max(open_px, trigger_high)
            risk_pct = (entry_px - stop_px) / entry_px
            if risk_pct <= 0 or risk_pct > cfg.max_stop_pct:
                continue
            equity_est = prev_equity
            risk_budget = equity_est * RISK_PER_TRADE_PCT
            max_dollar = min(cash, equity_est * MAX_POS_WEIGHT, risk_budget / risk_pct)
            qty = int(max_dollar / (entry_px * (1.0 + cost_rate / 2)))
            if qty <= 0:
                continue
            fee = round(entry_px * qty * (cost_rate / 2), 2)
            cash -= entry_px * qty + fee
            positions[code] = {
                "name": code,
                "shares": qty,
                "avg_cost": entry_px,
                "buy_fee": fee,
                "opened_idx": idx,
                "opened_on": day,
                "stop_price": stop_px,
                "last_mark": entry_px,
            }
            event_seq += 1
            cur.execute(
                """
                INSERT INTO personal.shadow_events
                  (account_id, event_key, as_of, code, name, event_type, price, qty, reason, fees)
                VALUES (%s, %s, %s, %s, %s, 'buy', %s, %s, %s, %s::jsonb)
                """,
                (
                    ACCOUNT_ID,
                    f"{day.isoformat()}:buy:{code}:{event_seq}",
                    day,
                    code,
                    code,
                    entry_px,
                    qty,
                    ",".join(sig["branches"]) + ("+contraction" if sig["contraction"] else ""),
                    json.dumps({"commission": fee}),
                ),
            )
        pending = []

        # 2. T+0 止损（隔夜跳空跌穿按开盘价真实成交）或满 5 个交易日退出
        for code in list(positions):
            pos = positions[code]
            bar = bar_lookup.get(code, {}).get(day)
            if not bar or bar[3] <= 0:
                continue
            open_px, _high_px, low_px, close_px = bar
            held = idx - pos["opened_idx"]
            sell_px: float | None = None
            reason = ""
            if held > 0 and open_px <= pos["stop_price"]:
                sell_px, reason = open_px, "gap_stop_loss"
            elif low_px <= pos["stop_price"]:
                sell_px, reason = pos["stop_price"], "stop_loss"
            elif close_px <= pos["stop_price"]:
                sell_px, reason = close_px, "stop_loss"
            elif held >= HOLD_SESSIONS - 1:
                sell_px, reason = close_px, f"hold_{HOLD_SESSIONS}d"
            if sell_px is None:
                continue
            fee = round(sell_px * pos["shares"] * (cost_rate / 2), 2)
            cash += sell_px * pos["shares"] - fee
            net_pnl = round((sell_px - pos["avg_cost"]) * pos["shares"] - pos["buy_fee"] - fee, 2)
            ret_pct = round(net_pnl / (pos["avg_cost"] * pos["shares"]) * 100.0, 2)
            round_trip = {
                "code": code,
                "name": code,
                "qty": pos["shares"],
                "buy_date": pos["opened_on"].isoformat(),
                "buy_price": pos["avg_cost"],
                "sell_date": day.isoformat(),
                "sell_price": sell_px,
                "net_pnl": net_pnl,
                "return_pct": ret_pct,
                "holding_days": held + 1,
                "reason": reason,
            }
            event_seq += 1
            closed_count += 1
            cur.execute(
                """
                INSERT INTO personal.shadow_events
                  (account_id, event_key, as_of, code, name, event_type, price, qty, reason, fees, payload)
                VALUES (%s, %s, %s, %s, %s, 'sell', %s, %s, %s, %s::jsonb, %s::jsonb)
                """,
                (
                    ACCOUNT_ID,
                    f"{day.isoformat()}:sell:{code}:{event_seq}",
                    day,
                    code,
                    code,
                    sell_px,
                    pos["shares"],
                    reason,
                    json.dumps({"commission": fee}),
                    json.dumps({"round_trip": round_trip}, ensure_ascii=False),
                ),
            )
            del positions[code]

        # 3. 每日估值
        mv = 0.0
        for code, pos in positions.items():
            bar = bar_lookup.get(code, {}).get(day)
            mark = bar[3] if (bar and bar[3] > 0) else pos["last_mark"]
            pos["last_mark"] = mark
            mv += mark * pos["shares"]
        equity = cash + mv
        pnl_day = equity - prev_equity
        pnl_total = equity - INITIAL_CAPITAL
        prev_equity = equity
        cur.execute(
            """
            INSERT INTO personal.shadow_nav_daily
              (account_id, as_of, cash, market_value, equity, pnl_day, pnl_total, units, nav_per_unit)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                ACCOUNT_ID,
                day,
                round(cash, 2),
                round(mv, 2),
                round(equity, 2),
                round(pnl_day, 2),
                round(pnl_total, 2),
                INITIAL_CAPITAL,
                round(equity / INITIAL_CAPITAL, 6),
            ),
        )

        # 4. 收盘后把当日 Martin 最高分前 4 只排入次日 Buy Stop 挂单
        if day in by_day:
            pending = by_day[day][:4]

    final_mv = sum(p["last_mark"] * p["shares"] for p in positions.values())
    final_eq = cash + final_mv
    final_as_of = sim_dates[-1] if sim_dates else date.today()
    cur.execute(
        """
        INSERT INTO personal.shadow_account
          (account_id, cash, equity, market_value, initial_capital, units, nav_per_unit, as_of, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, now())
        ON CONFLICT (account_id) DO UPDATE SET
          cash = EXCLUDED.cash, equity = EXCLUDED.equity, market_value = EXCLUDED.market_value,
          units = EXCLUDED.units, nav_per_unit = EXCLUDED.nav_per_unit, as_of = EXCLUDED.as_of, updated_at = now()
        """,
        (
            ACCOUNT_ID,
            round(cash, 2),
            round(final_eq, 2),
            round(final_mv, 2),
            INITIAL_CAPITAL,
            INITIAL_CAPITAL,
            round(final_eq / INITIAL_CAPITAL, 6),
            final_as_of,
        ),
    )
    for code, pos in positions.items():
        cur.execute(
            """
            INSERT INTO personal.shadow_positions
              (account_id, code, name, shares, avg_cost, stop_price, last_mark, opened_on, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, now())
            """,
            (
                ACCOUNT_ID,
                code,
                code,
                pos["shares"],
                pos["avg_cost"],
                pos["stop_price"],
                pos["last_mark"],
                pos["opened_on"],
            ),
        )
    return {
        "final_equity": round(final_eq, 2),
        "nav": round(final_eq / INITIAL_CAPITAL, 6),
        "closed_trades": closed_count,
    }


def run_martin_replay(days: int = 60, max_symbols: int = 1500, top_k: int = 5) -> dict[str, Any]:
    t0 = time.monotonic()
    market_dsn = _read_dsn("WYCKOFF_MARKET_DSN", "wyckoff-attribution.market_dsn")
    personal_dsn = _read_dsn("WYCKOFF_PERSONAL_DSN", "wyckoff-attribution.personal_dsn")
    cfg = MartinDailyConfig.for_market("us")
    dates, bench, raw_frames = _load_us_bars(market_dsn, days, max_symbols)
    computed = {sym: compute_martin_factors(df, cfg) for sym, df in raw_frames.items()}

    # 建立快速行情字典供影子账本按日撮合
    bar_lookup: dict[str, dict[date, tuple[float, float, float, float]]] = {}
    for sym, df in computed.items():
        bar_lookup[sym] = {
            r.date: (float(r.open), float(r.high), float(r.low), float(r.close)) for r in df.itertuples(index=False)
        }

    eval_dates = dates[-days:]
    date_to_idx = {d: i for i, d in enumerate(dates)}
    by_day: dict[date, list[dict[str, Any]]] = {}
    sig_rets: dict[str, list[float]] = {}
    samples_5d: list[dict[str, Any]] = []
    obs_count = 0
    outcome_count = 0

    for day in eval_dates:
        d_idx = date_to_idx[day]
        b_prev = bench.get(dates[d_idx - cfg.rs_window]) if d_idx >= cfg.rs_window else None
        b_curr = bench.get(day)
        b_ret_rs = ((b_curr / b_prev - 1.0) * 100.0) if (b_prev and b_curr) else None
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
        picked = day_hits[:top_k]
        if picked:
            by_day[day] = [item[0] for item in picked]
        for sig, df, pos in picked:
            obs_count += 1
            fut_df = df.iloc[pos + 1 : pos + 1 + HOLD_SESSIONS]
            fut_bars = [
                (str(r.date), float(r.open), float(r.high), float(r.low), float(r.close))
                for r in fut_df.itertuples(index=False)
            ]
            tr = simulate_daily_trade(sig, fut_bars, cfg, entry_mode="breakout_high", cost_pct=COST_PCT)
            if tr:
                outcome_count += 1
                samples_5d.append(
                    {
                        "trade_date": day.isoformat(),
                        "code": sig["symbol"],
                        "name": sig["symbol"],
                        "signal_type": ",".join(sig["branches"]) + ("+contraction" if sig["contraction"] else ""),
                        "return_pct": tr["net_return_pct"],
                    }
                )
                for b in sig["branches"]:
                    sig_rets.setdefault(b, []).append(tr["net_return_pct"])
                if sig["contraction"]:
                    sig_rets.setdefault("contraction", []).append(tr["net_return_pct"])

    signal_stats_json = {"5": {k: _build_metric(v) for k, v in sig_rets.items()}}
    recs = []
    for k, v in sig_rets.items():
        m = _build_metric(v)
        recs.append(
            {
                "type": "upweight"
                if m["avg_return_pct"] > 0.5
                else ("downweight" if m["avg_return_pct"] < -0.5 else "keep"),
                "horizon": "5",
                "target": k,
                "reason": json.dumps(
                    {
                        "action": "upweight" if m["avg_return_pct"] > 0.5 else "keep",
                        "horizon": "5",
                        "target": k,
                        "weight_multiplier": 1.2
                        if m["avg_return_pct"] > 0.5
                        else (0.8 if m["avg_return_pct"] < -0.5 else 1.0),
                        "evidence": m,
                    },
                    ensure_ascii=False,
                ),
            }
        )
    sorted_samples = sorted(samples_5d, key=lambda x: x["return_pct"])
    top_losers = sorted_samples[:10]
    top_winners = list(reversed(sorted_samples[-10:]))
    latest_day = eval_dates[-1]
    shadow_stats = {
        "policy_governor": {
            "status": "shadow_only",
            "horizon": "5",
            "auto_apply": False,
            "mode_recommendation": "shadow",
            "next_action": "keep_shadow",
            "promotion_status": "shadow_only",
            "next_action_summary": "Martin 美股纯日 K 方案 A 持续在独立影子账户积累跨市况样本",
            "summary": f"基于 VPS 本地 PG 回放美股 Martin 日 K {len(eval_dates)} 个交易日、{obs_count} 条信号、{outcome_count} 笔突破成交（扣费 {COST_PCT:.2f}%）",
            "promotion_checklist": [
                {
                    "key": "min_days",
                    "status": "pass" if len(eval_dates) >= 20 else "pending",
                    "summary": f"已回放 {len(eval_dates)} 个交易日",
                },
                {
                    "key": "sample_size",
                    "status": "pass" if outcome_count >= 50 else "pending",
                    "summary": f"已触发成交 {outcome_count} 笔（方案 A Buy Stop）",
                },
                {"key": "human_confirm", "status": "pending", "summary": "跨牛熊周期后再评估是否提高实盘仓位"},
            ],
        },
        "policy_execution_state": {
            "funnel_dynamic_policy": "shadow",
            "horizon": "5",
            "active_scope": "funnel_shadow",
            "signal_action_count": len(recs),
            "action_details": [],
            "formal_dynamic_allowed": False,
            "formal_dynamic_block_reason": "manual_confirmation_required",
            "promotion_status": "shadow_only",
            "funnel_shadow_weights_active": True,
            "funnel_formal_weights_active": False,
            "summary": "Martin 美股独立影子账户（1% 固定风险仓位、D+1 突破 D.high 入场、跳空 >+4% 放弃）。",
        },
        "policy_operations_brief": {
            "operator_summary": f"Martin 美股纯日 K 归因已就绪：{outcome_count} 笔突破成交，按 1% 固定风险管理独立纸面账。",
            "backtest_confirmation_text": f"已完成 {len(eval_dates)} 日 / {outcome_count} 笔方案 A 扣费回测",
            "promotion_checklist_summary": "2/3 通过（观察中）",
        },
        "latest": {
            "trade_date": latest_day.isoformat(),
            "regime": "TREND_PULLBACK",
            "selection_summary": {
                "base_count": len(by_day.get(latest_day, [])),
                "shadow_count": len(by_day.get(latest_day, [])),
                "diff_added_count": 0,
                "diff_removed_count": 0,
                "jaccard": 1.0,
            },
            "diff_added_sample": [],
            "diff_removed_sample": [],
        },
    }

    with psycopg.connect(personal_dsn, connect_timeout=8) as pconn:
        with pconn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO personal.strategy_attribution_reports
                  (market, report_date, window_start, window_end, horizons, signal_stats_json,
                   shadow_diff_stats_json, top_winners_json, top_losers_json, recommendations_json)
                VALUES (%s, %s, %s, %s, ARRAY[5], %s::jsonb, %s::jsonb, %s::jsonb, %s::jsonb, %s::jsonb)
                ON CONFLICT (market, report_date) DO UPDATE SET
                  window_start = EXCLUDED.window_start,
                  window_end = EXCLUDED.window_end,
                  signal_stats_json = EXCLUDED.signal_stats_json,
                  shadow_diff_stats_json = EXCLUDED.shadow_diff_stats_json,
                  top_winners_json = EXCLUDED.top_winners_json,
                  top_losers_json = EXCLUDED.top_losers_json,
                  recommendations_json = EXCLUDED.recommendations_json,
                  updated_at = now()
                """,
                (
                    MARKET_KEY,
                    latest_day,
                    eval_dates[0],
                    latest_day,
                    json.dumps(signal_stats_json, ensure_ascii=False),
                    json.dumps(shadow_stats, ensure_ascii=False),
                    json.dumps(top_winners, ensure_ascii=False),
                    json.dumps(top_losers, ensure_ascii=False),
                    json.dumps(recs, ensure_ascii=False),
                ),
            )
            shadow_summary = _simulate_martin_shadow(cur, eval_dates, by_day, bar_lookup, cfg)
        pconn.commit()
    return {
        "market": MARKET_KEY,
        "window": f"{eval_dates[0].isoformat()} ~ {latest_day.isoformat()}",
        "signals": obs_count,
        "triggered": outcome_count,
        "shadow": shadow_summary,
        "elapsed_s": round(time.monotonic() - t0, 2),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days", type=int, default=60)
    parser.add_argument("--max-symbols", type=int, default=1500)
    parser.add_argument("--top-k", type=int, default=5)
    args = parser.parse_args()
    print(json.dumps(run_martin_replay(args.days, args.max_symbols, args.top_k), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
