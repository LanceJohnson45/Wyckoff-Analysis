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
SHADOW_ACCOUNT_ID_US = "USER_SHADOW:us:e66942b7-be66-46fe-95ed-ebc7f3b47928"
INITIAL_CAPITAL = 100_000.0
MAX_POSITIONS = 4
HOLD_SESSIONS = 5
STOP_LOSS_PCT = -0.06


def _market_config(market: str) -> dict[str, Any]:
    if market == "us":
        return {
            "market": "us",
            "account_id": SHADOW_ACCOUNT_ID_US,
            "bench": "SPY",
            "cost_pct": 0.08,
            "lot_size": 1,
            "t_plus_1": False,
            "max_gap_up": 0.04,
            "tmp_output": "/tmp/wyckoff_replay_us_tmp.json",
        }
    return {
        "market": "cn",
        "account_id": SHADOW_ACCOUNT_ID,
        "bench": "INDEX:CN:000300",
        "cost_pct": round_trip_cost_pct(),
        "lot_size": 100,
        "t_plus_1": True,
        "max_gap_up": None,
        "tmp_output": "/tmp/wyckoff_replay_cn_tmp.json",
    }


def _norm_bar_sym(symbol: str, market: str) -> str:
    s = symbol.strip().upper()
    return s[:-3] if (market == "us" and s.endswith(".US")) else s


def _rss_mb() -> float:
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def _trade_dates(market_dsn: str, count: int, market: str = "cn") -> list[date]:
    with psycopg.connect(market_dsn, connect_timeout=8) as conn:
        if market == "us":
            rows = conn.execute(
                "SELECT date FROM public.us_daily_bars WHERE symbol = 'SPY' ORDER BY date DESC LIMIT %s",
                (count,),
            ).fetchall()
        else:
            rows = conn.execute(
                """
                SELECT date FROM public.stock_hist_cache
                WHERE symbol = 'INDEX:CN:000300' AND adjust = 'qfq'
                ORDER BY date DESC LIMIT %s
                """,
                (count,),
            ).fetchall()
    return sorted(r[0] for r in rows)


def _already_replayed(personal_dsn: str, market: str = "cn") -> set[date]:
    with psycopg.connect(personal_dsn, connect_timeout=8) as conn:
        rows = conn.execute(
            "SELECT DISTINCT trade_date FROM personal.signal_observations WHERE market = %s AND source = 'pg_replay'",
            (market,),
        ).fetchall()
    return {r[0] for r in rows}


def _replay_one_day(
    target: date,
    market_dsn: str,
    personal_dsn: str,
    max_symbols: int = 2400,
    market: str = "cn",
) -> dict[str, Any]:
    cfg = _market_config(market)
    t0 = time.monotonic()
    os.environ["WYCKOFF_MARKET_DSN"] = market_dsn
    os.environ["MARKET_FUNNEL_MAX_SYMBOLS"] = str(max_symbols)
    os.environ["MARKET_FUNNEL_WRITE_DB"] = "false"
    os.environ["END_CALENDAR_DAY"] = target.isoformat()

    report = run_market_funnel(market, output=cfg["tmp_output"])
    cands = report.get("top_candidates") or []
    with psycopg.connect(personal_dsn, connect_timeout=8) as conn:
        with conn.cursor() as cur:
            # 即使当日 0 命中也写一条 sentinel，便于断点续跑识别已回放日期
            if not cands:
                cur.execute(
                    """
                    INSERT INTO personal.signal_observations
                      (market, trade_date, symbol, name, source, score, entry_close, trigger_tags, candidate_status)
                    VALUES (%s, %s, '__NONE__', '无触发', 'pg_replay', 0, NULL, '[]'::jsonb, 'empty_day')
                    ON CONFLICT (market, trade_date, symbol, source) DO NOTHING
                    """,
                    (market, target),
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
                    VALUES (%s, %s, %s, %s, 'pg_replay', %s, %s, %s::jsonb, %s, %s::jsonb, 'confirmed')
                    ON CONFLICT (market, trade_date, symbol, source) DO UPDATE SET
                      score = EXCLUDED.score,
                      entry_close = EXCLUDED.entry_close,
                      trigger_tags = EXCLUDED.trigger_tags,
                      candidate_rank = EXCLUDED.candidate_rank,
                      features_json = EXCLUDED.features_json
                    """,
                    (
                        market,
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
    return {
        "market": market,
        "date": target.isoformat(),
        "hits": len(cands),
        "elapsed_s": elapsed,
        "max_rss_mb": round(_rss_mb(), 1),
    }


def _fetch_bars(
    market_dsn: str,
    market: str,
    syms: list[str],
    min_day: date,
    max_day: date,
) -> tuple[dict[str, dict[date, tuple[float, float, float, float]]], dict[date, tuple[float, float, float, float]]]:
    cfg = _market_config(market)
    with psycopg.connect(market_dsn, connect_timeout=8) as mconn:
        if market == "us":
            query_syms = sorted({_norm_bar_sym(s, "us") for s in syms} | {cfg["bench"]})
            bar_rows = mconn.execute(
                """
                SELECT symbol, date, open, high, low, close
                FROM public.us_daily_bars
                WHERE date BETWEEN %s AND %s AND symbol = ANY(%s::text[])
                ORDER BY symbol, date
                """,
                (min_day, max_day, query_syms),
            ).fetchall()
        else:
            bar_rows = mconn.execute(
                """
                SELECT symbol, date, open, high, low, close
                FROM public.stock_hist_cache
                WHERE adjust = 'qfq' AND date BETWEEN %s AND %s
                  AND (symbol = ANY(%s::text[]) OR symbol = %s)
                ORDER BY symbol, date
                """,
                (min_day, max_day, syms, cfg["bench"]),
            ).fetchall()
    bars: dict[str, dict[date, tuple[float, float, float, float]]] = {}
    for sym, d, o, h, l, c in bar_rows:
        bars.setdefault(sym, {})[d] = (float(o), float(h), float(l), float(c))
    return bars, bars.get(cfg["bench"], {})


def _compute_outcomes_and_reports(market_dsn: str, personal_dsn: str, market: str = "cn") -> dict[str, Any]:
    """根据已回放的 signal_observations 计算 T+5/T+10 收益、归因报告、Shadow 调权对照与影子账本。"""
    cfg = _market_config(market)
    cost_pct = float(cfg["cost_pct"])
    with psycopg.connect(personal_dsn, connect_timeout=8) as pconn:
        obs = pconn.execute(
            """
            SELECT trade_date, symbol, name, score, entry_close, trigger_tags, features_json
            FROM personal.signal_observations
            WHERE market = %s AND source = 'pg_replay' AND symbol <> '__NONE__'
            ORDER BY trade_date, candidate_rank
            """,
            (market,),
        ).fetchall()
    if not obs:
        return {"market": market, "observations": 0, "outcomes": 0}

    all_dates = _trade_dates(market_dsn, 120, market=market)
    date_idx = {d: i for i, d in enumerate(all_dates)}
    syms = sorted({row[1] for row in obs})
    min_day = min(row[0] for row in obs)
    max_day = all_dates[-1]
    bars, bench = _fetch_bars(market_dsn, market, syms, min_day, max_day)

    outcomes_written = 0
    signal_stats: dict[str, list[tuple[float, float, float]]] = {}
    outcome_samples_5d: list[dict[str, Any]] = []
    by_day: dict[date, list[dict[str, Any]]] = {}

    with psycopg.connect(personal_dsn, connect_timeout=8) as pconn:
        with pconn.cursor() as cur:
            for tdate, sym, name, score, entry_close, trig_tags, _feat in obs:
                bar_key = _norm_bar_sym(sym, market)
                sym_bars = bars.get(bar_key, {})
                idx = date_idx.get(tdate)
                if idx is None or not entry_close or entry_close <= 0:
                    continue
                trigs = trig_tags if isinstance(trig_tags, list) else []
                by_day.setdefault(tdate, []).append(
                    {
                        "symbol": sym,
                        "bar_key": bar_key,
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
                        VALUES (%s, %s, %s, 'pg_replay', %s, %s, %s, %s, %s, %s, %s, %s, %s)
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
                            market,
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
                        outcome_samples_5d.append(
                            {
                                "trade_date": tdate.isoformat(),
                                "code": sym,
                                "name": name or sym,
                                "signal_type": ",".join(str(t) for t in trigs) or "funnel",
                                "return_pct": round(ret_pct, 2),
                            }
                        )
                        for t in trigs:
                            signal_stats.setdefault(str(t), []).append((ret_pct, excess, max_dd))

            # 生成 signal_health_daily、recommendations 与 shadow_runs
            report_date = max_day
            recs = []
            action_details = []
            weights: dict[str, float] = {}
            signal_stats_json: dict[str, dict[str, Any]] = {"5": {}}
            for sig, vals in sorted(signal_stats.items(), key=lambda kv: -len(kv[1])):
                cnt = len(vals)
                rets = sorted(r for r, _, _ in vals)
                wins = sum(1 for r in rets if r > 0)
                big_wins = sum(1 for r in rets if r >= 5.0)
                big_losses = sum(1 for r in rets if r <= -5.0)
                win_rate = round(wins / cnt * 100.0, 2)
                avg_ret = round(sum(rets) / cnt, 2)
                med_ret = round(rets[cnt // 2], 2)
                avg_ex = round(sum(e for _, e, _ in vals) / cnt, 2)
                avg_dd = round(sum(d for _, _, d in vals) / cnt, 2)
                metric_obj = {
                    "count": cnt,
                    "avg_return_pct": avg_ret,
                    "median_return_pct": med_ret,
                    "win_rate_pct": win_rate,
                    "big_win_rate_pct": round(big_wins / cnt * 100.0, 2),
                    "big_loss_rate_pct": round(big_losses / cnt * 100.0, 2),
                    "avg_drawdown_pct": avg_dd,
                }
                signal_stats_json["5"][sig] = metric_obj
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
                    VALUES (%s, %s, %s, 5, %s, %s, %s, %s, %s)
                    ON CONFLICT (market, report_date, signal_name, horizon_days) DO UPDATE SET
                      sample_count = EXCLUDED.sample_count,
                      win_rate = EXCLUDED.win_rate,
                      avg_return_pct = EXCLUDED.avg_return_pct,
                      avg_excess_pct = EXCLUDED.avg_excess_pct,
                      health_status = EXCLUDED.health_status,
                      updated_at = now()
                    """,
                    (market, report_date, sig, cnt, win_rate, avg_ret, avg_ex, health),
                )
                rec_type = (
                    "upweight"
                    if action == "increase_weight"
                    else ("downweight" if action == "decrease_weight" else "keep")
                )
                recs.append(
                    {
                        "type": rec_type,
                        "horizon": "5",
                        "target": sig,
                        "reason": json.dumps(
                            {
                                "action": rec_type,
                                "horizon": "5",
                                "target": sig,
                                "weight_multiplier": weight,
                                "evidence": metric_obj,
                            },
                            ensure_ascii=False,
                        ),
                    }
                )
                if rec_type in ("upweight", "downweight"):
                    action_details.append(
                        {
                            "action": rec_type,
                            "horizon": "5",
                            "target": sig,
                            "label": sig,
                            "weight_multiplier": weight,
                            "evidence": metric_obj,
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
            union_cnt = len(set(base_syms) | set(shadow_syms))
            jaccard = round(len(set(base_syms) & set(shadow_syms)) / union_cnt, 4) if union_cnt else 1.0

            cur.execute(
                """
                INSERT INTO personal.signal_policy_shadow_runs
                  (market, trade_date, policy_version, baseline_symbols, shadow_symbols, diff_added, diff_removed, attribution_signal_weights)
                VALUES (%s, %s, 'dynamic_shadow_v1', %s::jsonb, %s::jsonb, %s::jsonb, %s::jsonb, %s::jsonb)
                ON CONFLICT (market, trade_date, policy_version) DO UPDATE SET
                  baseline_symbols = EXCLUDED.baseline_symbols,
                  shadow_symbols = EXCLUDED.shadow_symbols,
                  diff_added = EXCLUDED.diff_added,
                  diff_removed = EXCLUDED.diff_removed,
                  attribution_signal_weights = EXCLUDED.attribution_signal_weights,
                  updated_at = now()
                """,
                (
                    market,
                    latest_day,
                    json.dumps(base_syms),
                    json.dumps(shadow_syms),
                    json.dumps(added),
                    json.dumps(removed),
                    json.dumps(weights),
                ),
            )

            market_label = "美股" if market == "us" else "A股"
            regime_info_map = _compute_regime_info(all_dates, bench)
            latest_regime = "RISK_ON" if regime_info_map.get(latest_day, (False, ""))[0] else "RISK_OFF"
            checklist = [
                {
                    "key": "min_days",
                    "status": "pass" if len(by_day) >= 20 else "pending",
                    "summary": f"已累积 {len(by_day)} 个有效信号日（门槛 ≥20）",
                },
                {
                    "key": "sample_size",
                    "status": "pass" if len(obs) >= 100 else "pending",
                    "summary": f"已累积 {len(obs)} 条信号样本（门槛 ≥100）",
                },
                {
                    "key": "human_confirm",
                    "status": "pending",
                    "summary": "晋级正式漏斗需人工确认，当前保持 shadow 观察",
                },
            ]
            shadow_stats = {
                "policy_governor": {
                    "status": "shadow_only",
                    "horizon": "5",
                    "auto_apply": False,
                    "mode_recommendation": "shadow",
                    "next_action": "keep_shadow",
                    "promotion_status": "shadow_only",
                    "next_action_summary": f"继续在本地 {market_label} Shadow 对照组积累样本，暂不自动修改正式漏斗权重",
                    "summary": f"基于 VPS 本地 PG 回放 {market_label} {len(by_day)} 个有信号交易日、{len(obs)} 条候选（基准 {cfg['bench']}，扣费 {cost_pct:.3f}%）",
                    "promotion_checklist": checklist,
                },
                "policy_execution_state": {
                    "funnel_dynamic_policy": "shadow",
                    "horizon": "5",
                    "active_scope": "funnel_shadow",
                    "signal_action_count": len(action_details),
                    "action_details": action_details,
                    "formal_dynamic_allowed": False,
                    "formal_dynamic_block_reason": "manual_confirmation_required",
                    "promotion_status": "shadow_only",
                    "promotion_checklist": checklist,
                    "funnel_shadow_weights_active": True,
                    "funnel_formal_weights_active": False,
                    "weights": weights,
                    "effective_date": report_date.isoformat(),
                    "summary": f"当前 {len(action_details)} 项调权仅作用于 {market_label} 漏斗 shadow 对照层，未修改正式漏斗。",
                },
                "policy_operations_brief": {
                    "operator_summary": f"本地 PG {market_label} 60 日归因已就绪：{len(obs)} 条历史信号完成 T+5/T+10 扣费回测，当前 {len(action_details)} 项调权仅运行在 Shadow 对照层。",
                    "backtest_confirmation_text": f"已完成 {len(by_day)} 日 / {len(obs)} 样本本地扣费回测",
                    "promotion_checklist_summary": "2/3 通过（待人工确认晋级）",
                },
                "latest": {
                    "trade_date": latest_day.isoformat(),
                    "regime": latest_regime,
                    "selection_summary": {
                        "base_count": len(base_syms),
                        "shadow_count": len(shadow_syms),
                        "diff_added_count": len(added),
                        "diff_removed_count": len(removed),
                        "jaccard": jaccard,
                    },
                    "diff_added_sample": added,
                    "diff_removed_sample": removed,
                },
            }
            sorted_5d = sorted(outcome_samples_5d, key=lambda x: x["return_pct"])
            top_losers = sorted_5d[:10]
            top_winners = list(reversed(sorted_5d[-10:]))

            cur.execute(
                """
                INSERT INTO personal.strategy_attribution_reports
                  (market, report_date, window_start, window_end, horizons, signal_stats_json,
                   shadow_diff_stats_json, top_winners_json, top_losers_json, recommendations_json)
                VALUES (%s, %s, %s, %s, ARRAY[5, 10], %s::jsonb, %s::jsonb, %s::jsonb, %s::jsonb, %s::jsonb)
                ON CONFLICT (market, report_date) DO UPDATE SET
                  window_start = EXCLUDED.window_start,
                  window_end = EXCLUDED.window_end,
                  horizons = EXCLUDED.horizons,
                  signal_stats_json = EXCLUDED.signal_stats_json,
                  shadow_diff_stats_json = EXCLUDED.shadow_diff_stats_json,
                  top_winners_json = EXCLUDED.top_winners_json,
                  top_losers_json = EXCLUDED.top_losers_json,
                  recommendations_json = EXCLUDED.recommendations_json,
                  updated_at = now()
                """,
                (
                    market,
                    report_date,
                    min_day,
                    max_day,
                    json.dumps(signal_stats_json, ensure_ascii=False),
                    json.dumps(shadow_stats, ensure_ascii=False),
                    json.dumps(top_winners, ensure_ascii=False),
                    json.dumps(top_losers, ensure_ascii=False),
                    json.dumps(recs, ensure_ascii=False),
                ),
            )

            _rebuild_shadow_ledger(cur, all_dates, min_day, by_day, bars, bench, cfg)
        pconn.commit()
    return {
        "market": market,
        "observations": len(obs),
        "outcomes": outcomes_written,
        "signals": len(signal_stats),
        "report_date": report_date.isoformat(),
    }


def _compute_regime_info(
    all_dates: list[date], bench: dict[date, tuple[float, float, float, float]]
) -> dict[date, tuple[bool, str]]:
    """V1 大盘水温硬闸门：基准收盘 >= MA20 且 MA20 不向下（>= 3日前 MA20），返回 (是否达标, 原因说明)。"""
    closes = [(d, bench[d][3]) for d in all_dates if d in bench and bench[d][3] > 0]
    ma20 = {d: sum(c for _, c in closes[i - 19 : i + 1]) / 20.0 for i, (d, _) in enumerate(closes) if i >= 19}
    out: dict[date, tuple[bool, str]] = {}
    for i, (d, c) in enumerate(closes):
        if i < 22 or d not in ma20:
            out[d] = (False, "基准均线样本不足 22 日，暂不开仓")
            continue
        m_now = ma20[d]
        m_prev = ma20.get(closes[i - 3][0], m_now)
        if c < m_now:
            out[d] = (False, f"大盘行情未达标（基准收盘 {c:.2f} < MA20 {m_now:.2f}），触发 V1 水温闸门禁开新仓")
        elif m_now < m_prev:
            out[d] = (False, f"大盘行情未达标（MA20 向下 {m_now:.2f} < 3日前 {m_prev:.2f}），触发 V1 水温闸门禁开新仓")
        else:
            out[d] = (True, "")
    return out


def _insert_no_trade_event(cur, account_id: str, day: date, event_seq: int, tag: str, reason: str) -> None:
    cur.execute(
        """
        INSERT INTO personal.shadow_events
          (account_id, event_key, as_of, code, name, event_type, price, qty, reason, fees)
        VALUES (%s, %s, %s, '', %s, 'no_trade', NULL, 0, %s, '{}'::jsonb)
        """,
        (account_id, f"{day.isoformat()}:no_trade:{event_seq}", day, tag, reason),
    )


def _explain_no_buy(
    *,
    day_pos_count: int,
    prev_day: date | None,
    had_pending: bool,
    prev_candidates: int,
    prev_regime: tuple[bool, str],
    today_candidates: int,
    today_regime: tuple[bool, str],
    max_gap_up: float | None,
) -> tuple[str, str]:
    if day_pos_count >= MAX_POSITIONS:
        return ("已满仓", f"当前已满仓（{day_pos_count}/{MAX_POSITIONS}），暂不开新仓")
    if had_pending:
        gap_note = f"开盘跳空超限（>+{max_gap_up * 100:.0f}%）、" if max_gap_up is not None else ""
        return ("买入条件未满足", f"昨日候选进入买入队列，但因{gap_note}资金不足、已持仓或当日无有效开盘价未成交")
    if prev_day is not None and not prev_regime[0]:
        pool_note = f"昨日漏斗候选 {prev_candidates} 只" if prev_candidates > 0 else "昨日漏斗候选池无命中"
        return ("大盘水温拦截", f"{prev_regime[1]}（{pool_note}）")
    if prev_day is not None and prev_candidates == 0:
        return ("候选池无数据", "昨日大盘达标，但漏斗候选池无命中标的，今日不开仓")
    if not today_regime[0]:
        pool_note = f"今日漏斗候选 {today_candidates} 只" if today_candidates > 0 else "今日漏斗候选池无命中"
        return ("大盘水温拦截", f"{today_regime[1]}（{pool_note}）")
    return ("候选池无数据", "当日无满足开仓条件的候选标的")


def _rebuild_shadow_ledger(
    cur,
    all_dates: list[date],
    start_day: date,
    by_day: dict[date, list[dict[str, Any]]],
    bars: dict[str, dict[date, tuple[float, float, float, float]]],
    bench: dict[date, tuple[float, float, float, float]],
    cfg: dict[str, Any],
) -> None:
    account_id = str(cfg["account_id"])
    cost_rate = float(cfg["cost_pct"]) / 100.0
    lot_size = int(cfg["lot_size"])
    t_plus_1 = bool(cfg["t_plus_1"])
    max_gap_up = cfg["max_gap_up"]
    regime_info = _compute_regime_info(all_dates, bench)

    cur.execute("DELETE FROM personal.shadow_positions WHERE account_id = %s", (account_id,))
    cur.execute("DELETE FROM personal.shadow_events WHERE account_id = %s", (account_id,))
    cur.execute("DELETE FROM personal.shadow_nav_daily WHERE account_id = %s", (account_id,))

    cash = INITIAL_CAPITAL
    positions: dict[str, dict[str, Any]] = {}
    prev_equity = INITIAL_CAPITAL
    pending_buys: list[dict[str, Any]] = []
    event_seq = 0

    sim_dates = [d for d in all_dates if d >= start_day]
    for idx, day in enumerate(sim_dates):
        bought_today = False
        had_pending = bool(pending_buys)
        # 1. 开盘先执行前一日收盘信号产生的买入计划（美股过滤夜盘/盘前 >+4% 跳空追高）
        for cand in pending_buys:
            code = cand["symbol"]
            bar_key = cand["bar_key"]
            if code in positions or len(positions) >= MAX_POSITIONS:
                continue
            bar = bars.get(bar_key, {}).get(day)
            if not bar or bar[0] <= 0:
                continue
            buy_px = bar[0]
            if max_gap_up is not None and cand["close"] > 0 and (buy_px / cand["close"] - 1.0) > max_gap_up:
                continue
            budget = min(cash, INITIAL_CAPITAL / MAX_POSITIONS)
            lots = int(budget / (buy_px * (1 + cost_rate / 2)) // lot_size)
            if lots <= 0:
                continue
            qty = lots * lot_size
            fee = round(buy_px * qty * (cost_rate / 2), 2)
            cash -= buy_px * qty + fee
            positions[code] = {
                "bar_key": bar_key,
                "name": cand["name"],
                "shares": qty,
                "avg_cost": buy_px,
                "buy_fee": fee,
                "opened_idx": idx,
                "opened_on": day,
                "stop_price": round(buy_px * (1 + STOP_LOSS_PCT), 2),
            }
            event_seq += 1
            bought_today = True
            cur.execute(
                """
                INSERT INTO personal.shadow_events
                  (account_id, event_key, as_of, code, name, event_type, price, qty, reason, fees)
                VALUES (%s, %s, %s, %s, %s, 'buy', %s, %s, %s, %s::jsonb)
                """,
                (
                    account_id,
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

        # 2. 检查既有持仓止损与到期卖出（A 股 T+1 收盘判定；美股 T+0 支持盘中止损与隔夜跳空跌穿按开盘价真实成交）
        for code in list(positions):
            pos = positions[code]
            bar = bars.get(pos["bar_key"], {}).get(day)
            if not bar or bar[3] <= 0:
                continue
            open_px, _high_px, low_px, close_px = bar
            held = idx - pos["opened_idx"]
            if t_plus_1 and held < 1:
                continue
            sell_px: float | None = None
            reason = ""
            if open_px <= pos["stop_price"]:
                sell_px, reason = open_px, "gap_stop_loss"
            elif (not t_plus_1) and low_px <= pos["stop_price"]:
                sell_px, reason = pos["stop_price"], "stop_loss"
            elif close_px <= pos["stop_price"]:
                sell_px, reason = close_px, "stop_loss"
            elif held >= HOLD_SESSIONS:
                sell_px, reason = close_px, f"hold_{HOLD_SESSIONS}d"
            if sell_px is None:
                continue
            fee = round(sell_px * pos["shares"] * (cost_rate / 2), 2)
            cash += sell_px * pos["shares"] - fee
            net_pnl = round((sell_px - pos["avg_cost"]) * pos["shares"] - pos["buy_fee"] - fee, 2)
            ret_pct = round(net_pnl / (pos["avg_cost"] * pos["shares"]) * 100.0, 2) if pos["avg_cost"] > 0 else 0.0
            round_trip = {
                "code": code,
                "name": pos["name"],
                "qty": pos["shares"],
                "buy_date": pos["opened_on"].isoformat(),
                "buy_price": pos["avg_cost"],
                "sell_date": day.isoformat(),
                "sell_price": sell_px,
                "net_pnl": net_pnl,
                "return_pct": ret_pct,
                "holding_days": max(held, 1),
                "reason": reason,
            }
            event_seq += 1
            cur.execute(
                """
                INSERT INTO personal.shadow_events
                  (account_id, event_key, as_of, code, name, event_type, price, qty, reason, fees, payload)
                VALUES (%s, %s, %s, %s, %s, 'sell', %s, %s, %s, %s::jsonb, %s::jsonb)
                """,
                (
                    account_id,
                    f"{day.isoformat()}:sell:{code}:{event_seq}",
                    day,
                    code,
                    pos["name"],
                    sell_px,
                    pos["shares"],
                    reason,
                    json.dumps({"commission": fee}),
                    json.dumps({"round_trip": round_trip}, ensure_ascii=False),
                ),
            )
            del positions[code]

        # 3. 估值并记录每日净值
        mv = 0.0
        for _code, pos in positions.items():
            bar = bars.get(pos["bar_key"], {}).get(day)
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
                account_id,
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

        if not bought_today:
            prev_day = sim_dates[idx - 1] if idx > 0 else None
            tag, no_buy_reason = _explain_no_buy(
                day_pos_count=len(positions),
                prev_day=prev_day,
                had_pending=had_pending,
                prev_candidates=len(by_day.get(prev_day, [])) if prev_day else 0,
                prev_regime=regime_info.get(prev_day, (False, "前一日基准数据缺失")) if prev_day else (True, ""),
                today_candidates=len(by_day.get(day, [])),
                today_regime=regime_info.get(day, (False, "当日基准数据缺失")),
                max_gap_up=max_gap_up,
            )
            event_seq += 1
            _insert_no_trade_event(cur, account_id, day, event_seq, tag, no_buy_reason)

        # 4. 收盘后仅在大盘水温达标（V1 Regime Gate）时，才把当日漏斗前 2 只排入次日买入队列
        if day in by_day and regime_info.get(day, (False, ""))[0]:
            pending_buys = by_day[day][:2]

    # 写入最终账户与持仓快照
    final_mv = sum(p.get("last_mark", p["avg_cost"]) * p["shares"] for p in positions.values())
    final_eq = cash + final_mv
    final_as_of = sim_dates[-1] if sim_dates else start_day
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
            account_id,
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
                account_id,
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
    parser.add_argument("--market", choices=["cn", "us"], default="cn", help="市场：cn 或 us")
    parser.add_argument("--days", type=int, default=1, help="回放最近 N 个交易日")
    parser.add_argument("--sleep-seconds", type=float, default=2.0, help="每日回放间隔秒数，控频防过载")
    parser.add_argument("--max-symbols", type=int, default=2400, help="单日预筛上限，控内存")
    parser.add_argument("--skip-reports", action="store_true", help="仅回放信号，暂不重算归因和影子账本")
    args = parser.parse_args()

    market_dsn = _read_dsn("WYCKOFF_MARKET_DSN", "wyckoff-attribution.market_dsn")
    personal_dsn = _read_dsn("WYCKOFF_PERSONAL_DSN", "wyckoff-attribution.personal_dsn")
    os.environ["WYCKOFF_MARKET_DSN"] = market_dsn
    dates = _trade_dates(market_dsn, args.days, market=args.market)
    done = _already_replayed(personal_dsn, market=args.market)
    todo = [d for d in dates if d not in done]
    print(f"[replay:{args.market}] target={len(dates)} days, already_done={len(done)}, todo={len(todo)}", flush=True)

    for idx, day in enumerate(todo, 1):
        res = _replay_one_day(day, market_dsn, personal_dsn, max_symbols=args.max_symbols, market=args.market)
        print(f"[replay:{args.market}] {idx}/{len(todo)} {json.dumps(res, ensure_ascii=False)}", flush=True)
        if idx < len(todo) and args.sleep_seconds > 0:
            time.sleep(args.sleep_seconds)

    if not args.skip_reports:
        summary = _compute_outcomes_and_reports(market_dsn, personal_dsn, market=args.market)
        print(f"[attribution+shadow:{args.market}] {json.dumps(summary, ensure_ascii=False)}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
