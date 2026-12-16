"""核对并购、新股和复牌边界，防止缺失校验跨过证券实际交易期。"""

from datetime import date

from integrations.market_data_policy import announced_suspension_days, exclusion_applies, load_security_overrides
from integrations.us_sp500_universe import fetch_sp500_constituents
from scripts.funnel_prewarm import _confirmed_listing_date


def test_december_mergers_leave_active_universe() -> None:
    """两只股票均在 12 月 2 日开盘前停止交易，保留最后正常交易日。"""
    policies = load_security_overrides()
    pool = set(fetch_sp500_constituents().symbols)
    assert {"AES", "TECH"}.isdisjoint(pool)
    assert {"AAPL", "SNDK"} <= pool
    for symbol in ("AES", "TECH"):
        policy = policies["us", symbol]
        assert not exclusion_applies(policy, date(2026, 12, 1))
        assert exclusion_applies(policy, date(2026, 12, 2))


def test_cn_ipo_and_suspension_boundaries() -> None:
    """元数据接口失效时仍要求上市日及复牌日有真实行情。"""
    policies = load_security_overrides()
    assert _confirmed_listing_date("cn", "301661", policies, {}) == date(2026, 12, 8)
    days = [date(2026, 11, 30)] + [date(2026, 12, n) for n in range(1, 5)]
    assert announced_suspension_days(policies["cn", "600180"], days) == set(days[1:4])
