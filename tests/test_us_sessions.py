from datetime import date

import pytest

from scripts import us_yfinance_backfill as backfill
from utils.us_sessions import history_sessions


def test_two_years_include_special_closures_and_half_days():
    days = history_sessions(date(2026, 12, 17))
    assert (days[0], days[-1], len(days)) == (
        date(2024, 12, 17),
        date(2026, 12, 17),
        502,
    )
    assert date(2025, 1, 9) not in days
    assert date(2025, 11, 28) in days


def test_two_year_window_follows_session_and_leap_year():
    assert history_sessions(date(2024, 2, 29))[0] == date(2022, 2, 28)
    assert history_sessions(date(2026, 12, 20)) == history_sessions(date(2026, 12, 18))
    assert history_sessions(date(2026, 12, 18), lookback_days=1) == [
        date(2026, 12, 17),
        date(2026, 12, 18),
    ]
    with pytest.raises(ValueError):
        history_sessions(date(2026, 12, 20), start=date(2026, 12, 19))


def test_plan_only_is_offline(monkeypatch, capsys):
    monkeypatch.setenv("MARKET_DISK_GUARD", "1")
    for key in ("US_BACKFILL_START_DATE", "US_BACKFILL_LOOKBACK_DAYS"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setattr(
        backfill, "_load_symbols", lambda **kw: pytest.fail("不能查询成分")
    )
    monkeypatch.setattr(
        backfill.DiskGuard, "check", lambda *a, **k: pytest.fail("不能连接数据库")
    )
    args = backfill.build_parser().parse_args(
        ["--end-date", "2026-12-17", "--plan-only"]
    )
    assert backfill.run_backfill(args) == 0
    assert "2024-12-17..2026-12-17 sessions=502" in capsys.readouterr().out
