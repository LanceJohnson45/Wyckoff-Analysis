"""美股历史窗口与研究端使用相同的 XNYS 交易日历。"""

from datetime import date
from functools import lru_cache

import exchange_calendars as xcals
import pandas as pd


@lru_cache(maxsize=1)
def us_calendar() -> xcals.ExchangeCalendar:
    return xcals.get_calendar("XNYS", start="1990-01-01", end="2040-12-31")


def history_sessions(
    end: date, start: date | None = None, lookback_days: int | None = None
) -> list[date]:
    calendar = us_calendar()
    last = calendar.date_to_session(pd.Timestamp(end), direction="previous")
    if start is not None:
        first = pd.Timestamp(start)
    elif lookback_days is not None:
        if lookback_days < 1:
            raise ValueError("lookback_days must be positive")
        first = pd.Timestamp(end) - pd.Timedelta(days=lookback_days)
    else:
        first = last - pd.DateOffset(years=2)
    if first > last:
        raise ValueError("没有可用美股交易日，请检查起止日期")
    return calendar.sessions_in_range(first, last).date.tolist()
