from __future__ import annotations

from dataclasses import asdict
from datetime import date

from core.backtest_run import _base_funnel_config
from core.market_funnel_config import funnel_config_for_market
from core.wyckoff_engine import FunnelConfig
from workflows.backtest import BacktestWorkflowRequest, _build_run_config


def test_funnel_config_for_market_has_no_etf_special_case() -> None:
    etf_cfg = funnel_config_for_market("etf")
    generic_cfg = funnel_config_for_market("unknown")

    assert etf_cfg.sos_pct_min == generic_cfg.sos_pct_min == 6.0
    assert etf_cfg.sos_vol_ratio == generic_cfg.sos_vol_ratio
    assert etf_cfg.evr_min_turnover == generic_cfg.evr_min_turnover
    assert etf_cfg.spring_vol_ratio == generic_cfg.spring_vol_ratio


def test_us_keeps_sos_lps_compression_while_a_share_defaults_stay_off() -> None:
    us_cfg = funnel_config_for_market("us")
    hk_cfg = funnel_config_for_market("hk")
    a_share_default = FunnelConfig()

    for flag in ("enable_sos_trigger", "enable_lps_trigger", "enable_compression_trigger"):
        assert getattr(us_cfg, flag) is True, flag
        assert getattr(a_share_default, flag) is False, flag
        assert getattr(hk_cfg, flag) is False, flag


def test_backtest_base_funnel_config_matches_market_funnel_config_for_us_and_hk() -> None:
    for market in ("us", "hk"):
        req = BacktestWorkflowRequest(
            start_dt=date(2026, 7, 1),
            end_dt=date(2026, 9, 1),
            hold_days=5,
            top_n=5,
            board=market,
            sample_size=0,
            trading_days=320,
            max_workers=1,
        )
        prod_cfg = asdict(funnel_config_for_market(market, trading_days=320))
        bt_cfg = asdict(_base_funnel_config(_build_run_config(req)))
        prod_cfg.pop("enable_leader_radar", None)
        bt_cfg.pop("enable_leader_radar", None)
        assert bt_cfg == prod_cfg


def test_us_penny_and_spike_filter_ranks_by_quality_and_liquidity() -> None:
    from workflows.market_funnel_job import _filter_and_rank_us_candidates

    us_cfg = funnel_config_for_market("us")
    assert us_cfg.l1_min_close_price == 5.0

    candidates = [
        {
            "symbol": "PENNY.US",
            "latest_close": 2.2,
            "score": 4236.0,
            "raw_triggers": ["sos"],
            "bias_20": 63.8,
            "entry_quality_score": 61.0,
            "avg_amount_20_yi": 0.45,
            "entry_risk_flags": "",
            "actionable": False,
        },
        {
            "symbol": "ILLIQ.US",
            "latest_close": 6.5,
            "score": 3.0,
            "raw_triggers": ["evr"],
            "bias_20": 1.1,
            "entry_quality_score": 61.0,
            "avg_amount_20_yi": 0.11,
            "entry_risk_flags": "成交额偏低",
            "actionable": True,
        },
        {
            "symbol": "SPIKE.US",
            "latest_close": 8.5,
            "score": 17.8,
            "raw_triggers": ["evr"],
            "bias_20": 0.4,
            "entry_quality_score": 53.0,
            "avg_amount_20_yi": 2.0,
            "entry_risk_flags": "",
            "actionable": False,
        },
        {
            "symbol": "EXT.US",
            "latest_close": 25.0,
            "score": 2.5,
            "raw_triggers": ["lps"],
            "bias_20": 18.0,
            "entry_quality_score": 80.0,
            "avg_amount_20_yi": 5.0,
            "entry_risk_flags": "",
            "actionable": False,
        },
        {
            "symbol": "WATCH_BIG.US",
            "latest_close": 90.0,
            "score": 1.5,
            "raw_triggers": ["evr"],
            "bias_20": 5.7,
            "entry_quality_score": 91.0,
            "avg_amount_20_yi": 19.3,
            "entry_risk_flags": "",
            "actionable": False,
        },
        {
            "symbol": "ACT_B.US",
            "latest_close": 62.7,
            "score": 2.0,
            "raw_triggers": ["spring"],
            "bias_20": 0.04,
            "entry_quality_score": 75.0,
            "avg_amount_20_yi": 5.7,
            "entry_risk_flags": "",
            "actionable": True,
        },
        {
            "symbol": "ACT_S.US",
            "latest_close": 16.9,
            "score": 2.2,
            "raw_triggers": ["spring"],
            "bias_20": 2.8,
            "entry_quality_score": 81.0,
            "avg_amount_20_yi": 2.7,
            "entry_risk_flags": "",
            "actionable": True,
        },
    ]
    kept, filtered = _filter_and_rank_us_candidates(candidates)
    assert filtered == 4
    assert [c["symbol"] for c in kept] == ["ACT_S.US", "ACT_B.US", "WATCH_BIG.US"]
