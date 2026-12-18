"""拆股刷新使用真实 PostgreSQL，网络响应在接口边界替换。"""

import asyncio
from datetime import date, datetime, time, timedelta
import os

import pytest
import psycopg
from sqlalchemy import select

from integrations.massive_client import ET, MassiveError
from integrations.massive_store import BARS, IMPORTS, METADATA, SPLITS
from scripts.massive_us_daily import database_engine, refresh_splits, store_day
from tests.test_massive_market import payload


@pytest.mark.parametrize("event_timing", ["same_day", "overnight", "incomplete", "otc_extra"])
def test_split_refresh_is_atomic_and_idempotent(monkeypatch, event_timing) -> None:
    """窗口内历史整段更新，SPY 不变，已处理拆股事件不再次发单股请求。"""
    dsn = os.getenv("MASSIVE_TEST_DSN")
    if not dsn:
        pytest.skip("需要独立的 MASSIVE_TEST_DSN")
    assert psycopg.conninfo.conninfo_to_dict(dsn).get("dbname", "").endswith("_test")
    monkeypatch.setenv("PG_DSN", dsn)
    days = [date(2026, 12, 16), date(2026, 12, 17)]
    execution = days[-1] + timedelta(days=event_timing == "overnight")
    start = days[0] - timedelta(days=event_timing == "otc_extra")

    class API:
        calls = 0

        async def get(self, path, params, aggregate=True):
            if not aggregate:
                return {"results": [{"id": "split-1", "ticker": "TSLA", "execution_date": str(execution)}]}
            self.calls += 1
            body = {
                "results": [
                    {"o": 5, "h": 6, "l": 4, "c": 5.5, "v": 40.5, "vw": 5.25, "n": 7, "t": int(datetime.combine(day, time(0), ET).timestamp() * 1000)}
                    for day in (days[:-1] if event_timing == "incomplete" else days)
                ]
            }
            if event_timing == "otc_extra":
                body["results"].append(dict(payload(start, "TSLA")["results"][0], otc=True))
            return body

    async def exercise():
        engine = database_engine()
        try:
            async with engine.begin() as conn:
                await conn.run_sync(METADATA.drop_all)
                await conn.run_sync(METADATA.create_all)
            for day in days:
                body = payload(day)
                body["results"].extend(payload(day, "TSLA")["results"])
                await store_day(engine, day, body)
            api = API()
            if event_timing == "incomplete":
                with pytest.raises(MassiveError, match="incomplete_split_history"):
                    await refresh_splits(engine, api, days[0], days[-1], days[0])
                async with engine.connect() as conn:
                    assert (await conn.scalars(select(BARS.c.close).where(BARS.c.symbol == "TSLA"))).all() == [11, 11]
                    assert (await conn.scalars(select(SPLITS.c.event_id))).all() == []
                return
            assert await refresh_splits(engine, api, start, days[-1], start, through=execution) == 1
            assert await refresh_splits(engine, api, start, days[-1], start, through=execution) == 0
            assert api.calls == 1
            async with engine.connect() as conn:
                prices = (await conn.execute(select(BARS.c.symbol, BARS.c.close))).all()
                assert sorted(v for s, v in prices if s == "TSLA") == [5.5, 5.5]
                assert sorted(v for s, v in prices if s == "SPY") == [11, 11]
                assert (await conn.scalars(select(IMPORTS.c.row_count))).all() == [2, 2]
        finally:
            await engine.dispose()

    asyncio.run(exercise())
