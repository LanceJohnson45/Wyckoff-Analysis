"""基于本地 VPS PostgreSQL 的 A 股历史信号回放、策略归因与影子账本引擎。

设计目标：
1. 100% 驱动生产漏斗逻辑（workflows.market_funnel_job.run_market_funnel），绝不手搓代理逻辑；
2. 全程只读本地 wcykoff1 行情库，写入本地 wyckoff_personal 归因与影子账本表，零外部网络请求；
3. 支持 --days N 与 --sleep-seconds 控制内存峰值和 CPU 节流，支持单日试跑探针与断点续跑。
"""

from __future__ import annotations

import argparse
import gc
import json
import os
import resource
import sys
import time
from datetime import date
from pathlib import Path
from typing import Any

import psycopg

ROOT = Path(__file__).resolve().parents[1]
if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(ROOT))

from core.trade_friction import round_trip_cost_pct
from workflows.market_funnel_job import run_market_funnel

SHADOW_ACCOUNT_ID = "USER_SHADOW:e66942b7-be66-46fe-95ed-ebc7f3b47928"
INITIAL_CAPITAL = 100_000.0
MAX_POSITIONS = 4
HOLD_SESSIONS = 5
STOP_LOSS_PCT = -0.06


def _rss_mb() -> float:
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def _trade_dates(market_dsn: str, count: int) -> list[date]:
    with psycopg.connect(market_dsn, connect_timeout=8) as conn:
        rows = conn.execute(
            """
            SELECT date FROM public.stock_hist_cache
            WHERE symbol = 'INDEX:CN:000300' AND adjust = 'qfq'
            ORDER BY date DESC LIMIT %s
            """,
            (count,),
        ).fetchall()
    return sorted(r[0] for r in rows)


def _already_replayed(personal_dsn: str) -> set[date]:
    with psycopg.connect(personal_dsn, connect_timeout=8) as conn:
        rows = conn.execute(
            "SELECT DISTINCT trade_date FROM personal.signal_observations WHERE market = 'cn' AND source = 'pg_replay'"
        ).fetchall()
    return {r[0] for r in rows}


def _replay_one_day(target: date, market_dsn: str, personal_dsn: str, max_symbols: int = 2400) -> dict[str, Any]:
    t0 = time.monotonic()
    os.environ["WYCKOFF_MARKET_DSN"] = market_dsn
    os.environ["MARKET_FUNNEL_MAX_SYMBOLS"] = str(max_symbols)
    os.environ["MARKET_FUNNEL_WRITE_DB"] = "false"
    os.environ["END_CALENDAR_DAY"] = target.isoformat()

    report = run_market_funnel(
        "cn",
        output="/tmp/wyckoff_replay_tmp.json",
    )
    cands = report.get("top_candidates") or []
    with psycopg.connect(personal_dsn, connect_timeout=8) as conn:
        with conn.cursor() as cur:
            # 即使当日 0 命中也写一条 sentinel，便于断点续跑识别已回放日期
            if not cands:
                cur.execute(
                    """
                    INSERT INTO personal.signal_observations
                      (market, trade_date, symbol, name, source, score, entry_close, trigger_tags, candidate_status)
                    VALUES ('cn', %s, '__NONE__', '无触发', 'pg_replay', 0, NULL, '[]'::jsonb, 'empty_day')
                    ON CONFLICT (market, trade_date, symbol, source) DO NOTHING
                    """,
                    (target,),
                )
            for rank, item in enumerate(cands, 1):
                sym = str(item.get("symbol") or "").strip()
                if not sym:
                    continue
                cur.execute(
                    """
                    INSERT INTO personal.signal_observations
                      (market, trade_date, symbol, name, source, score, entry_close,
                       trigger_tags, candidate_rank, features_json, candidate_status)
                    VALUES ('cn', %s, %s, %s, 'pg_replay', %s, %s, %s::jsonb, %s, %s::jsonb, 'confirmed')
                    ON CONFLICT (market, trade_date, symbol, source) DO UPDATE SET
                      score = EXCLUDED.score,
                      entry_close = EXCLUDED.entry_close,
                      trigger_tags = EXCLUDED.trigger_tags,
                      candidate_rank = EXCLUDED.candidate_rank,
                      features_json = EXCLUDED.features_json
                    """,
                    (
                        target,
                        sym,
                        str(item.get("name") or ""),
                        float(item.get("score") or 0.0),
                        float(item["latest_close"]) if item.get("latest_close") else None,
                        json.dumps(item.get("raw_triggers") or [], ensure_ascii=False),
                        rank,
                        json.dumps(
                            {
                                "triggers": item.get("triggers") or [],
                                "support_level": item.get("support_level"),
                                "bias_20": item.get("bias_20"),
                                "rs_10": item.get("rs_10"),
                                "springboard_grade": item.get("springboard_grade"),
                            },
                            ensure_ascii=False,
                        ),
                    ),
                )
        conn.commit()
    elapsed = round(time.monotonic() - t0, 2)
    gc.collect()
    return {"date": target.isoformat(), "hits": len(cands), "elapsed_s": elapsed, "max_rss_mb": round(_rss_mb(), 1)}


def _compute_outcomes_and_reports(market_dsn: str, personal_dsn: str) -> dict[str, Any]:
    """根据已回放的 signal_observations 计算 T+5/T+10 收益、归因报告、Shadow 调权对照与影子账本。"""
    cost_pct = round_trip_cost_pct()
    with psycopg.connect(personal_dsn, connect_timeout=8) as pconn:
        obs = pconn.execute(
            """
            SELECT trade_date, symbol, name, score, entry_close, trigger_tags, features_json
            FROM personal.signal_observations
            WHERE market = 'cn' AND source = 'pg_replay' AND symbol <> '__NONE__'
            ORDER BY trade_date, candidate_rank
            """
        ).fetchall()
    if not obs:
        return {"observations": 0, "outcomes": 0}

    all_dates = _trade_dates(market_dsn, 120)
    date_idx = {d: i for i, d in enumerate(all_dates)}
    syms = sorted({row[1] for row in obs})
    min_day = min(row[0] for row in obs)
    max_day = all_dates[-1]

    with psycopg.connect(market_dsn, connect_timeout=8) as mconn:
        bar_rows = mconn.execute(
            """
            SELECT symbol, date, open, high, low, close
            FROM public.stock_hist_cache
            WHERE adjust = 'qfq' AND date BETWEEN %s AND %s
              AND (symbol = ANY(%s::text[]) OR symbol = 'INDEX:CN:000300')
            ORDER BY symbol, date
            """,
            (min_day, max_day, syms),
        ).fetchall()

    bars: dict[str, dict[date, tuple[float, float, float, float]]] = {}
    for sym, d, o, h, l, c in bar_rows:
        bars.setdefault(sym, {})[d] = (float(o), float(h), float(l), float(c))
    bench = bars.get("INDEX:CN:000300", {})

    outcomes_written = 0
    signal_stats: dict[str, list[tuple[float, float]]] = {}
    by_day: dict[date, list[dict[str, Any]]] = {}

    with psycopg.connect(personal_dsn, connect_timeout=8) as pconn:
        with pconn.cursor() as cur:
            for tdate, sym, name, score, entry_close, trig_tags, _feat in obs:
                sym_bars = bars.get(sym, {})
                idx = date_idx.get(tdate)
                if idx is None or not entry_close or entry_close <= 0:
                    continue
                trigs = trig_tags if isinstance(trig_tags, list) else []
                by_day.setdefault(tdate, []).append(
                    {
                        "symbol": sym,
                        "name": name,
                        "score": float(score or 0),
                        "close": float(entry_close),
                        "triggers": trigs,
                    }
                )
                b_entry = bench.get(tdate, (0, 0, 0, 0))[3]
                for horizon in (5, 10):
                    if idx + horizon >= len(all_dates):
                        continue
                    exit_day = all_dates[idx + horizon]
                    ex_bar = sym_bars.get(exit_day)
                    if not ex_bar or ex_bar[3] <= 0:
                        continue
                    ret_pct = (ex_bar[3] / float(entry_close) - 1.0) * 100.0 - cost_pct
                    b_exit = bench.get(exit_day, (0, 0, 0, 0))[3]
                    b_ret = ((b_exit / b_entry - 1.0) * 100.0) if (b_entry > 0 and b_exit > 0) else 0.0
                    excess = ret_pct - b_ret
                    # 区间最大回撤与最大涨幅
                    window_bars = [
                        sym_bars[all_dates[k]] for k in range(idx + 1, idx + horizon + 1) if all_dates[k] in sym_bars
                    ]
                    max_dd = min(((b[2] / float(entry_close) - 1.0) * 100.0 for b in window_bars), default=0.0)
                    max_gain = max(((b[1] / float(entry_close) - 1.0) * 100.0 for b in window_bars), default=0.0)
                    cur.execute(
                        """
                        INSERT INTO personal.signal_outcomes
                          (market, trade_date, symbol, source, horizon_days, exit_date, entry_close, exit_close,
                           return_pct, benchmark_return_pct, excess_return_pct, max_drawdown_pct, max_gain_pct)
                        VALUES ('cn', %s, %s, 'pg_replay', %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (market, trade_date, symbol, source, horizon_days) DO UPDATE SET
                          exit_date = EXCLUDED.exit_date,
                          exit_close = EXCLUDED.exit_close,
                          return_pct = EXCLUDED.return_pct,
                          benchmark_return_pct = EXCLUDED.benchmark_return_pct,
                          excess_return_pct = EXCLUDED.excess_return_pct,
                          max_drawdown_pct = EXCLUDED.max_drawdown_pct,
                          max_gain_pct = EXCLUDED.max_gain_pct
                        """,
                        (
                            tdate,
                            sym,
                            horizon,
                            exit_day,
                            float(entry_close),
                            ex_bar[3],
                            ret_pct,
                            b_ret,
                            excess,
                            max_dd,
                            max_gain,
                        ),
                    )
                    outcomes_written += 1
                    if horizon == 5:
                        for t in trigs:
                            signal_stats.setdefault(str(t), []).append((ret_pct, excess))

            # 生成 signal_health_daily、recommendations 与 shadow_runs
            report_date = max_day
            recs = []
            weights: dict[str, float] = {}
            for sig, vals in sorted(signal_stats.items(), key=lambda kv: -len(kv[1])):
                cnt = len(vals)
                wins = sum(1 for r, _ in vals if r > 0)
                win_rate = round(wins / cnt * 100.0, 2)
                avg_ret = round(sum(r for r, _ in vals) / cnt, 2)
                avg_ex = round(sum(e for _, e in vals) / cnt, 2)
                action = (
                    "increase_weight"
                    if (cnt >= 5 and avg_ex > 0.5 and win_rate >= 52)
                    else ("decrease_weight" if (cnt >= 5 and avg_ex < -0.5) else "keep")
                )
                weight = 1.2 if action == "increase_weight" else (0.6 if action == "decrease_weight" else 1.0)
                weights[sig] = weight
                health = (
                    "strong" if action == "increase_weight" else ("weak" if action == "decrease_weight" else "neutral")
                )
                cur.execute(
                    """
                    INSERT INTO personal.signal_health_daily
                      (market, report_date, signal_name, horizon_days, sample_count, win_rate, avg_return_pct, avg_excess_pct, health_status)
                    VALUES ('cn', %s, %s, 5, %s, %s, %s, %s, %s)
                    ON CONFLICT (market, report_date, signal_name, horizon_days) DO UPDATE SET
                      sample_count = EXCLUDED.sample_count,
                      win_rate = EXCLUDED.win_rate,
                      avg_return_pct = EXCLUDED.avg_return_pct,
                      avg_excess_pct = EXCLUDED.avg_excess_pct,
                      health_status = EXCLUDED.health_status,
                      updated_at = now()
                    """,
                    (report_date, sig, cnt, win_rate, avg_ret, avg_ex, health),
                )
                recs.append(
                    {
                        "signal": sig,
                        "action": action,
                        "weight": weight,
                        "sample_count": cnt,
                        "win_rate_pct": win_rate,
                        "avg_return_pct": avg_ret,
                        "avg_excess_pct": avg_ex,
                        "reason": f"T+5扣费净收益 {avg_ret:+.2f}%，超额 {avg_ex:+.2f}%，胜率 {win_rate:.1f}%（样本 {cnt}）",
                    }
                )

            # 计算最近一天 Shadow 调权 vs Baseline 对照
            latest_day = max(by_day)
            base_items = by_day[latest_day]
            base_syms = [x["symbol"] for x in base_items[:10]]
            shadow_ranked = sorted(
                base_items,
                key=lambda x: x["score"] * max((weights.get(t, 1.0) for t in x["triggers"]), default=1.0),
                reverse=True,
            )
            shadow_syms = [
                x["symbol"]
                for x in shadow_ranked[:10]
                if max((weights.get(t, 1.0) for t in x["triggers"]), default=1.0) >= 0.8
            ]
            added = [s for s in shadow_syms if s not in base_syms]
            removed = [s for s in base_syms if s not in shadow_syms]

            cur.execute(
                """
                INSERT INTO personal.signal_policy_shadow_runs
                  (market, trade_date, policy_version, baseline_symbols, shadow_symbols, diff_added, diff_removed, attribution_signal_weights)
                VALUES ('cn', %s, 'dynamic_shadow_v1', %s::jsonb, %s::jsonb, %s::jsonb, %s::jsonb, %s::jsonb)
                ON CONFLICT (market, trade_date, policy_version) DO UPDATE SET
                  baseline_symbols = EXCLUDED.baseline_symbols,
                  shadow_symbols = EXCLUDED.shadow_symbols,
                  diff_added = EXCLUDED.diff_added,
                  diff_removed = EXCLUDED.diff_removed,
                  attribution_signal_weights = EXCLUDED.attribution_signal_weights,
                  updated_at = now()
                """,
                (
                    latest_day,
                    json.dumps(base_syms),
                    json.dumps(shadow_syms),
                    json.dumps(added),
                    json.dumps(removed),
                    json.dumps(weights),
                ),
            )

            shadow_stats = {
                "policy_governor": {
                    "promotion_status": "shadow_only",
                    "next_action_summary": "继续在本地 Shadow 对照组积累样本，暂不自动修改正式漏斗权重",
                    "summary": f"基于 VPS 本地 PG 回放 {len(by_day)} 个有信号交易日、{len(obs)} 条候选（已扣除双边摩擦成本 {cost_pct:.3f}%）",
                    "promotion_checklist": {
                        "passed": False,
                        "min_days_ok": len(by_day) >= 20,
                        "sample_count": len(obs),
                    },
                },
                "policy_execution_state": {
                    "active_scope": "shadow_only",
                    "weights": weights,
                    "effective_date": report_date.isoformat(),
                },
                "policy_operations_brief": {
                    "operator_summary": f"本地 PG 归因已就绪：{len(obs)} 条历史信号完成 T+5/T+10 扣费回测，当前动态调权仅运行在 Shadow 对照层。",
                },
                "latest": {
                    "trade_date": latest_day.isoformat(),
                    "baseline_count": len(base_syms),
                    "shadow_count": len(shadow_syms),
                    "diff_added_sample": added,
                    "diff_removed_sample": removed,
                },
            }

            cur.execute(
                """
                INSERT INTO personal.strategy_attribution_reports
                  (market, report_date, window_start, window_end, shadow_diff_stats_json, recommendations_json)
                VALUES ('cn', %s, %s, %s, %s::jsonb, %s::jsonb)
                ON CONFLICT (market, report_date) DO UPDATE SET
                  window_start = EXCLUDED.window_start,
                  window_end = EXCLUDED.window_end,
                  shadow_diff_stats_json = EXCLUDED.shadow_diff_stats_json,
                  recommendations_json = EXCLUDED.recommendations_json,
                  updated_at = now()
                """,
                (
                    report_date,
                    min_day,
                    max_day,
                    json.dumps(shadow_stats, ensure_ascii=False),
                    json.dumps(recs, ensure_ascii=False),
                ),
            )

            # 同步回放影子模拟账本（遵守 T+1、固定手数 100 股、最多 4 仓、持满 5 个交易日或 -6% 止损卖出）
            _rebuild_shadow_ledger(cur, all_dates, min_day, by_day, bars, cost_pct / 100.0)
        pconn.commit()
    return {
        "observations": len(obs),
        "outcomes": outcomes_written,
        "signals": len(signal_stats),
        "report_date": report_date.isoformat(),
    }


def _rebuild_shadow_ledger(
    cur,
    all_dates: list[date],
    start_day: date,
    by_day: dict[date, list[dict[str, Any]]],
    bars: dict[str, dict[date, tuple[float, float, float, float]]],
    cost_rate: float,
) -> None:
    cur.execute("DELETE FROM personal.shadow_positions WHERE account_id = %s", (SHADOW_ACCOUNT_ID,))
    cur.execute("DELETE FROM personal.shadow_events WHERE account_id = %s", (SHADOW_ACCOUNT_ID,))
    cur.execute("DELETE FROM personal.shadow_nav_daily WHERE account_id = %s", (SHADOW_ACCOUNT_ID,))

    cash = INITIAL_CAPITAL
    positions: dict[str, dict[str, Any]] = {}  # code -> {name, shares, avg_cost, opened_idx, opened_on, stop_price}
    prev_equity = INITIAL_CAPITAL
    pending_buys: list[dict[str, Any]] = []
    event_seq = 0

    sim_dates = [d for d in all_dates if d >= start_day]
    for idx, day in enumerate(sim_dates):
        # 1. 开盘先执行前一日收盘信号产生的买入计划（次日开盘价成交，遵守 T+1）
        for cand in pending_buys:
            code = cand["symbol"]
            if code in positions or len(positions) >= MAX_POSITIONS:
                continue
            bar = bars.get(code, {}).get(day)
            if not bar or bar[0] <= 0:
                continue
            buy_px = bar[0]
            budget = min(cash, INITIAL_CAPITAL / MAX_POSITIONS)
            lots = int(budget / (buy_px * (1 + cost_rate / 2)) // 100)
            if lots <= 0:
                continue
            qty = lots * 100
            fee = round(buy_px * qty * (cost_rate / 2), 2)
            cash -= buy_px * qty + fee
            positions[code] = {
                "name": cand["name"],
                "shares": qty,
                "avg_cost": buy_px,
                "opened_idx": idx,
                "opened_on": day,
                "stop_price": round(buy_px * (1 + STOP_LOSS_PCT), 2),
            }
            event_seq += 1
            cur.execute(
                """
                INSERT INTO personal.shadow_events
                  (account_id, event_key, as_of, code, name, event_type, price, qty, reason, fees)
                VALUES (%s, %s, %s, %s, %s, 'buy', %s, %s, %s, %s::jsonb)
                """,
                (
                    SHADOW_ACCOUNT_ID,
                    f"{day.isoformat()}:buy:{code}:{event_seq}",
                    day,
                    code,
                    cand["name"],
                    buy_px,
                    qty,
                    ",".join(cand["triggers"]) or "funnel",
                    json.dumps({"commission": fee}),
                ),
            )
        pending_buys = []

        # 2. 收盘检查既有持仓（满足 T+1 后触发止损或持满 5 个交易日卖出）
        for code in list(positions):
            pos = positions[code]
            bar = bars.get(code, {}).get(day)
            if not bar or bar[3] <= 0:
                continue
            close_px = bar[3]
            held = idx - pos["opened_idx"]
            if held >= 1 and (close_px <= pos["stop_price"] or held >= HOLD_SESSIONS):
                fee = round(close_px * pos["shares"] * (cost_rate / 2), 2)
                cash += close_px * pos["shares"] - fee
                reason = "stop_loss" if close_px <= pos["stop_price"] else f"hold_{HOLD_SESSIONS}d"
                event_seq += 1
                cur.execute(
                    """
                    INSERT INTO personal.shadow_events
                      (account_id, event_key, as_of, code, name, event_type, price, qty, reason, fees)
                    VALUES (%s, %s, %s, %s, %s, 'sell', %s, %s, %s, %s::jsonb)
                    """,
                    (
                        SHADOW_ACCOUNT_ID,
                        f"{day.isoformat()}:sell:{code}:{event_seq}",
                        day,
                        code,
                        pos["name"],
                        close_px,
                        pos["shares"],
                        reason,
                        json.dumps({"commission": fee}),
                    ),
                )
                del positions[code]

        # 3. 估值并记录每日净值
        mv = 0.0
        for code, pos in positions.items():
            bar = bars.get(code, {}).get(day)
            mark = bar[3] if (bar and bar[3] > 0) else pos["avg_cost"]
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
                SHADOW_ACCOUNT_ID,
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

        # 4. 收盘后把当日漏斗选出的前 2 只排入次日买入队列
        if day in by_day:
            pending_buys = by_day[day][:2]

    # 写入最终账户与持仓快照
    final_mv = sum(p.get("last_mark", p["avg_cost"]) * p["shares"] for p in positions.values())
    final_eq = cash + final_mv
    cur.execute(
        """
        INSERT INTO personal.shadow_account
          (account_id, cash, equity, market_value, initial_capital, units, nav_per_unit, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, now())
        ON CONFLICT (account_id) DO UPDATE SET
          cash = EXCLUDED.cash, equity = EXCLUDED.equity, market_value = EXCLUDED.market_value,
          units = EXCLUDED.units, nav_per_unit = EXCLUDED.nav_per_unit, updated_at = now()
        """,
        (
            SHADOW_ACCOUNT_ID,
            round(cash, 2),
            round(final_eq, 2),
            round(final_mv, 2),
            INITIAL_CAPITAL,
            INITIAL_CAPITAL,
            round(final_eq / INITIAL_CAPITAL, 6),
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
                SHADOW_ACCOUNT_ID,
                code,
                pos["name"],
                pos["shares"],
                pos["avg_cost"],
                pos["stop_price"],
                pos.get("last_mark", pos["avg_cost"]),
                pos["opened_on"],
            ),
        )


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


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days", type=int, default=1, help="回放最近 N 个交易日")
    parser.add_argument("--sleep-seconds", type=float, default=2.0, help="每日回放间隔秒数，控频防过载")
    parser.add_argument("--max-symbols", type=int, default=2400, help="单日预筛上限，控内存")
    parser.add_argument("--skip-reports", action="store_true", help="仅回放信号，暂不重算归因和影子账本")
    args = parser.parse_args()

    market_dsn = _read_dsn("WYCKOFF_MARKET_DSN", "wyckoff-attribution.market_dsn")
    personal_dsn = _read_dsn("WYCKOFF_PERSONAL_DSN", "wyckoff-attribution.personal_dsn")
    os.environ["WYCKOFF_MARKET_DSN"] = market_dsn
    dates = _trade_dates(market_dsn, args.days)
    done = _already_replayed(personal_dsn)
    todo = [d for d in dates if d not in done]
    print(f"[replay] target={len(dates)} days, already_done={len(done)}, todo={len(todo)}", flush=True)

    for idx, day in enumerate(todo, 1):
        res = _replay_one_day(day, market_dsn, personal_dsn, max_symbols=args.max_symbols)
        print(f"[replay] {idx}/{len(todo)} {json.dumps(res, ensure_ascii=False)}", flush=True)
        if idx < len(todo) and args.sleep_seconds > 0:
            time.sleep(args.sleep_seconds)

    if not args.skip_reports:
        summary = _compute_outcomes_and_reports(market_dsn, personal_dsn)
        print(f"[attribution+shadow] {json.dumps(summary, ensure_ascii=False)}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
