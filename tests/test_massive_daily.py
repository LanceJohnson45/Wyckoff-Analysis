"""日更真实 PostgreSQL 回归，仅在外部 API 边界替换响应。"""

import argparse
import asyncio
from datetime import date
import json
import os

import psycopg
import pytest
from sqlalchemy import func, select

from integrations.massive_client import MassiveClient
from integrations.massive_store import BARS, IMPORTS, METADATA
from scripts import massive_us_daily as daily
from tests.test_massive_market import payload


@pytest.mark.parametrize("missing_qqq", [False, True])
def test_daily_repairs_gaps_replays_and_checks_benchmarks(monkeypatch, tmp_path, missing_qqq):
    """【正常值/异常值/幂等性】补漏、重跑和缺少独立基准会给出真实结果。"""
    dsn = os.getenv("MASSIVE_TEST_DSN")
    if not dsn:
        pytest.skip("需要独立的 MASSIVE_TEST_DSN")
    assert psycopg.conninfo.conninfo_to_dict(dsn).get("dbname", "").endswith("_test")
    monkeypatch.setenv("PG_DSN", dsn)
    monkeypatch.setenv("MASSIVE_API_KEY", "unit-test-key")
    monkeypatch.delenv("MARKET_DISK_GUARD", raising=False)
    days = [date(2026, 12, 11), date(2026, 12, 14), date(2026, 12, 15), date(2026, 12, 16)]
    fetched = []

    async def calendar(*args, **kwargs):
        return days

    async def get(self, path, params, aggregate=True):
        if not aggregate:
            return {"results": []}
        day = date.fromisoformat(path.rsplit("/", 1)[-1])
        fetched.append(day)
        body = payload(day)
        body["results"].extend(payload(day, "IWM")["results"])
        if not (missing_qqq and day == days[-1]):
            body["results"].extend(payload(day, "QQQ")["results"])
        return body

    monkeypatch.setattr(daily, "target_dates", calendar)
    monkeypatch.setattr(MassiveClient, "get", get)
    args = argparse.Namespace(daily=True, refresh=False, end_date=days[-1], sessions=501, cache_dir=tmp_path)

    async def exercise():
        engine = daily.database_engine()
        try:
            async with engine.begin() as conn:
                await conn.run_sync(METADATA.drop_all)
                await conn.run_sync(METADATA.create_all)
            # 初始化日期在新窗口之外，模拟漏跑后由日更补齐整个缺口。
            await daily.store_day(engine, date(2026, 12, 10), payload(date(2026, 12, 10)))
        finally:
            await engine.dispose()
        expected = 2 if missing_qqq else 0
        assert await daily.import_market(args) == expected
        assert fetched == days
        first_report = json.loads((tmp_path / "report.json").read_text())
        assert first_report["benchmarks"] == {"SPY": 4, "QQQ": 3 if missing_qqq else 4, "IWM": 4}
        assert first_report["success"] is (not missing_qqq)
        fetched.clear()
        assert await daily.import_market(args) == expected
        assert fetched == days[-3:]
        engine = daily.database_engine()
        try:
            async with engine.connect() as conn:
                assert await conn.scalar(select(func.count()).select_from(BARS)) == 12
                assert await conn.scalar(select(func.count()).select_from(IMPORTS)) == (5 if missing_qqq else 4)
        finally:
            await engine.dispose()

    asyncio.run(exercise())
