"""核对并购、新股和复牌边界，防止缺失校验跨过证券实际交易期。"""

from datetime import date
from pathlib import Path

import pandas as pd
import pytest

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


def test_lingnan_delisting_preserves_last_trading_day() -> None:
    """摘牌前仅按停牌公告处理，最后有成交的 10 月 12 日仍须验收。"""
    policy = load_security_overrides()["cn", "002717"]
    assert not exclusion_applies(policy, date(2026, 12, 13))
    assert exclusion_applies(policy, date(2026, 12, 14))
    days = [date(2026, 10, 12), date(2026, 10, 13), date(2026, 12, 11)]
    assert announced_suspension_days(policy, days) == set(days[1:])


@pytest.mark.parametrize("sz_down,delist_down", [(False, False), (True, False), (False, True)])
def test_cn_fallback_keeps_recent_trades_and_checks_delist_dates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, sz_down: bool, delist_down: bool,
) -> None:
    """备用名单混入旧股且少了新股时，保留未确认、未到摘牌日或已重新上市的股票。"""
    from integrations import fetch_a_share_csv as source
    from scripts import funnel_prewarm as prewarm

    def offline(**kwargs: object) -> None:
        raise ConnectionResetError()

    monkeypatch.setattr(source, "__file__", str(tmp_path / "integrations" / "source.py"))
    monkeypatch.setattr(source.ak, "stock_info_a_code_name", offline)
    codes = ["sz002717", "sz000030", "sz000031", "sz000032", "sh600001", "bj920001"]
    monkeypatch.setattr(source.ak, "stock_zh_a_spot", lambda: pd.DataFrame({"代码": codes, "名称": codes}))
    monkeypatch.setattr(source.ak, "stock_info_sh_name_code", offline)
    monkeypatch.setattr(source.ak, "stock_info_sh_delist", offline)
    active = pd.DataFrame({"A股代码": ["301661", "000030", "301700", "301701"],
                           "A股简称": ["猎奇智能", "重新上市", "未来", "当日上市"],
                           "A股上市日期": ["2026-12-08", "2026-02-01", "2026-12-21", "2026-12-17"]})
    monkeypatch.setattr(source.ak, "stock_info_sz_name_code", offline if sz_down else lambda **kw: active)
    retired = pd.DataFrame({"证券代码": ["002717", "000030", "000031"],
                            "终止上市日期": ["2026-12-14", "2024-01-01", "2026-12-21"]})
    monkeypatch.setattr(source.ak, "stock_info_sz_delist", offline if delist_down else lambda **kw: retired)
    monkeypatch.setattr("scripts.cn_tickflow_batch.load_traded_cn_symbols", lambda day: {"301661", "000030", "600003"})
    items, warnings = prewarm._load_cn_universe(date(2026, 12, 17), date(2026, 12, 16))
    assert not warnings
    codes = {row["code"] for row in items}
    assert {"301661", "000030", "000031", "000032", "600001", "600003", "920001"} <= codes
    assert "301700" not in codes
    assert ("301701" in codes) == (not sz_down)
    assert ("002717" in codes) == (sz_down or delist_down)
    if sz_down or delist_down:
        assert exclusion_applies(load_security_overrides()["cn", "002717"], date(2026, 12, 17))
