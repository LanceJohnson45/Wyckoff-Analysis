"""执行闸门组合消融回测（scripts/ablation_execution_gates.py）离线单元测试。"""

from __future__ import annotations

from datetime import date, timedelta

from scripts.ablation_execution_gates import VariantSpec, compute_regime_ok, simulate_variant


def test_regime_gate_blocks_downtrend_and_allows_uptrend() -> None:
    start = date(2026, 1, 1)
    dates = [start + timedelta(days=i) for i in range(40)]
    bench = {}
    # 前 25 天上涨，后 15 天下跌
    px = 100.0
    for i, d in enumerate(dates):
        px = px * 1.01 if i < 25 else px * 0.985
        bench[d] = (px, px * 1.005, px * 0.995, px)
    ok = compute_regime_ok(dates, bench)
    assert ok[dates[24]] is True
    assert ok[dates[39]] is False


def test_breakout_entry_skips_falling_knife_and_trailing_captures_trend() -> None:
    start = date(2026, 5, 1)
    dates = [start + timedelta(days=i) for i in range(35)]
    # 股票 A：第 10 天出信号，之后一路上涨（移动止损应赚得比 5 天机械卖更多）
    bars_a = {}
    for i, d in enumerate(dates):
        base = 100.0 + (i - 10) * 2.5 if i >= 10 else 100.0
        bars_a[d] = (base, base + 1.5, base - 0.5, base + 1.0)
    # 股票 B：第 10 天出信号，第 11 天低开低走（突破确认应跳过）
    bars_b = {}
    for i, d in enumerate(dates):
        if i <= 10:
            bars_b[d] = (100.0, 102.0, 99.0, 100.5)
        else:
            drop = 98.0 - (i - 11) * 2.0
            bars_b[d] = (drop, drop + 0.5, drop - 1.5, drop - 1.0)

    sig_day = dates[10]
    by_day = {
        sig_day: [
            {"signal_date": sig_day, "symbol": "WIN", "bar_key": "WIN", "score": 90.0, "close": 101.0},
            {"signal_date": sig_day, "symbol": "KNIFE", "bar_key": "KNIFE", "score": 85.0, "close": 100.5},
        ]
    }
    bars = {"WIN": bars_a, "KNIFE": bars_b}
    regime_ok = {d: True for d in dates}

    v0 = simulate_variant(VariantSpec("V0"), dates, dates[10], by_day, bars, regime_ok, market="us", cost_rate=0.0008)
    v5 = simulate_variant(
        VariantSpec("V5", breakout_entry=True, trailing_exit=True),
        dates,
        dates[10],
        by_day,
        bars,
        regime_ok,
        market="us",
        cost_rate=0.0008,
    )
    # V0 买进了两只（包含飞刀 KNIFE），V5 跳过了 KNIFE 且用移动止损拿住了 WIN
    assert v0["trades"] == 2
    assert v5["trades"] == 1
    assert v5["total_return_pct"] > v0["total_return_pct"]
