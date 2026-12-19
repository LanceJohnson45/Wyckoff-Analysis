"""纯日 K 版 Martin Luk 盘后扫描与次日突破触发引擎离线单元测试。"""

from __future__ import annotations

from datetime import date, timedelta

import pandas as pd
import pytest

from core.martin_luk_daily import (
    MartinDailyConfig,
    compute_martin_factors,
    scan_martin_daily,
    simulate_daily_trade,
)


def _make_uptrend_df(days: int = 95, *, last_pullback: bool = True, high_adr: bool = True) -> pd.DataFrame:
    rows = []
    start = date(2026, 1, 2)
    price = 50.0
    for i in range(days):
        d = start + timedelta(days=i)
        if last_pullback and i == days - 1:
            # 缩幅回踩接近 EMA9/21，收在支撑上方，形成日线反应 K 线
            o = price * 0.992
            c = price * 0.996
            h = price * 1.005
            low = price * 0.980
            vol = 700_000.0
        else:
            price *= 1.0065
            spread = 0.028 if high_adr else 0.005
            o = price * (1 - spread * 0.3)
            c = price
            h = price * (1 + spread)
            low = price * (1 - spread)
            vol = 1_200_000.0
        rows.append((d, round(o, 4), round(h, 4), round(low, 4), round(c, 4), vol))
    return pd.DataFrame(rows, columns=["date", "open", "high", "low", "close", "volume"])


def test_factor_prefix_invariance_no_lookahead() -> None:
    cfg = MartinDailyConfig.for_market("us")
    full = _make_uptrend_df(100)
    prefix = full.iloc[:90].copy()
    f_full = compute_martin_factors(full, cfg).iloc[:90]
    f_pref = compute_martin_factors(prefix, cfg)
    for col in ("ema_fast", "ema_middle", "ema_slow", "atr", "adr", "range_ratio", "breakout_level"):
        pd.testing.assert_series_equal(f_full[col], f_pref[col], check_names=True)


def test_mature_pullback_scan_and_adr_filter() -> None:
    cfg = MartinDailyConfig.for_market("us")
    df = compute_martin_factors(_make_uptrend_df(95, last_pullback=True, high_adr=True), cfg)
    sig = scan_martin_daily(df, cfg, bench_rs_return=2.0, symbol="NVDA")
    assert sig is not None
    assert "mature" in sig["branches"]
    assert sig["trigger_high"] == pytest.approx(float(df.iloc[-1]["high"]), rel=1e-4)
    assert sig["stop_low"] <= float(df.iloc[-1]["low"])
    assert sig["stop_dist_pct"] <= cfg.max_stop_pct * 100.0

    # 低波动股票应被 ADR 门槛过滤
    low_df = compute_martin_factors(_make_uptrend_df(95, last_pullback=True, high_adr=False), cfg)
    assert scan_martin_daily(low_df, cfg, bench_rs_return=2.0, symbol="LOWV") is None


def test_simulate_breakout_vs_next_open_and_gap_guards() -> None:
    cfg_us = MartinDailyConfig.for_market("us")
    sig = {"symbol": "NVDA", "date": "2026-10-01", "close": 100.0, "trigger_high": 101.0, "stop_low": 97.5}

    # 1. D+1 未突破 D.high：breakout_high 不触发，next_open 触发
    weak_fut = [
        ("2026-10-02", 99.5, 100.5, 98.5, 99.0),
        ("2026-10-03", 99.0, 99.5, 98.0, 98.5),
    ]
    assert simulate_daily_trade(sig, weak_fut, cfg_us, entry_mode="breakout_high", cost_pct=0.08) is None
    tr_open = simulate_daily_trade(sig, weak_fut, cfg_us, entry_mode="next_open", cost_pct=0.08)
    assert tr_open is not None and tr_open["entry_px"] == 99.5

    # 2. D+1 正常突破 D.high 后上涨至 5 日退出
    strong_fut = [
        ("2026-10-02", 100.2, 102.0, 99.8, 101.8),
        ("2026-10-03", 102.0, 105.0, 101.5, 104.5),
        ("2026-10-04", 104.5, 107.0, 104.0, 106.0),
        ("2026-10-05", 106.0, 108.0, 105.5, 107.0),
        ("2026-10-06", 107.0, 109.0, 106.5, 108.0),
    ]
    tr_brk = simulate_daily_trade(sig, strong_fut, cfg_us, entry_mode="breakout_high", cost_pct=0.08)
    assert tr_brk is not None
    assert tr_brk["entry_px"] == 101.0
    assert tr_brk["reason"] == "hold_5d"
    assert tr_brk["net_return_pct"] == pytest.approx((108.0 / 101.0 - 1.0) * 100.0 - 0.08, abs=0.02)

    # 3. 隔夜/夜盘大幅跳空超 +4% 放弃追高
    gap_up_fut = [("2026-10-02", 105.5, 106.0, 104.0, 104.5)]
    assert simulate_daily_trade(sig, gap_up_fut, cfg_us, entry_mode="breakout_high", cost_pct=0.08) is None

    # 4. 次日隔夜直接跳空跌穿止损线，按真实开盘价成交（gap_stop_loss）
    gap_down_fut = [
        ("2026-10-02", 100.5, 102.0, 100.0, 101.5),
        ("2026-10-03", 95.0, 96.0, 94.5, 95.5),
    ]
    tr_gap_stop = simulate_daily_trade(sig, gap_down_fut, cfg_us, entry_mode="breakout_high", cost_pct=0.08)
    assert tr_gap_stop is not None
    assert tr_gap_stop["reason"] == "gap_stop_loss"
    assert tr_gap_stop["exit_px"] == 95.0


def test_cn_t_plus_1_prevents_same_day_stop() -> None:
    cfg_cn = MartinDailyConfig.for_market("cn")
    sig = {"symbol": "600519", "date": "2026-10-01", "close": 100.0, "trigger_high": 101.0, "stop_low": 97.5}
    fut = [
        ("2026-10-02", 100.5, 101.5, 96.0, 96.5),  # 当日跌破止损，但 A 股 T+1 无法当日卖出
        ("2026-10-03", 96.0, 97.0, 95.5, 96.2),  # 次日开盘即按真实开盘价止损
    ]
    tr = simulate_daily_trade(sig, fut, cfg_cn, entry_mode="breakout_high", cost_pct=0.202)
    assert tr is not None
    assert tr["exit_date"] == "2026-10-03"
    assert tr["exit_px"] == 96.0
    assert tr["reason"] == "gap_stop_loss"
