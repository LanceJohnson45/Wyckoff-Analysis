"""免费日终发布时间与实际交易日覆盖，不将缺失的最新交易日当成休市。"""

import asyncio
from datetime import date, datetime

import pytest

from integrations.massive_client import ET, MassiveError
from scripts.massive_us_daily import target_dates


@pytest.mark.parametrize(
    "target,returned,ok",
    [
        (date(2026, 12, 17), date(2026, 12, 17), True),
        (date(2026, 12, 17), date(2026, 12, 16), False),
        (date(2026, 12, 25), date(2026, 12, 24), True),
    ],
)
def test_daily_calendar_checks_latest_session(target, returned, ok) -> None:
    """正常日、最新日丢失和圣诞节三种情况分别判断。"""

    class API:
        async def get(self, path, params):
            stamp = int(datetime.combine(returned, datetime.min.time(), ET).timestamp() * 1000)
            return {"results": [{"t": stamp}]}

    if ok:
        days = asyncio.run(target_dates(API(), target, 501, recent_only=True))
        assert len(days) == 501 and days[-1] == returned
    else:
        with pytest.raises(MassiveError, match="calendar"):
            asyncio.run(target_dates(API(), target, 501, recent_only=True))


def test_daily_window_uses_available_two_year_history(monkeypatch) -> None:
    """【边界值】指定较早截止日时，两年可用窗口少于501日仍可日更。"""
    from scripts import massive_us_daily as daily

    monkeypatch.setattr(daily, "completed_day", lambda: date(2026, 12, 17))

    class API:
        async def get(self, path, params):
            stamp = int(datetime(2026, 12, 16, tzinfo=ET).timestamp() * 1000)
            return {"results": [{"t": stamp}]}

    days = asyncio.run(target_dates(API(), date(2026, 12, 16), 501, recent_only=True))
    assert len(days) == 500
    assert days[0] == date(2024, 12, 18)
    assert days[-1] == date(2026, 12, 16)
