"""Massive 日线解析、原子提交及共享限频的真实 PostgreSQL 回归。"""

import asyncio
from datetime import date, datetime
import os

import pytest
import psycopg
from pydantic import JsonValue
from sqlalchemy import delete, func, select

from integrations.massive_client import ET, MassiveClient
from integrations.massive_store import BARS, IMPORTS, METADATA
from scripts.massive_us_daily import database_engine, parse_bars, store_day, trading_date, verified_days


def payload(day: date, symbol: str = "SPY") -> dict[str, JsonValue]:
    """生成与上游字段一致的聚合响应。"""
    stamp = int(datetime.combine(day, datetime.min.time(), ET).replace(hour=20).timestamp() * 1000)
    return {
        "results": [{"T": symbol, "o": 10, "h": 12, "l": 9, "c": 11, "v": 20.25, "vw": 10.5, "n": 7, "t": stamp}],
        "adjusted": True,
        "status": "OK",
    }


def test_extended_fields_and_date() -> None:
    """保留小数成交量、VWAP、笔数，并识别前晚开始的交易日。"""
    day = date(2026, 12, 17)
    rows, bad = parse_bars(payload(day), day)
    assert not bad
    assert (rows[0]["volume"], rows[0]["vwap"], rows[0]["trade_count"]) == (20.25, 10.5, 7)
    stamp = int(datetime(2026, 12, 16, 21, tzinfo=ET).timestamp() * 1000)
    assert trading_date(stamp, grouped=False) == day
    assert trading_date(stamp, grouped=True) == date(2026, 12, 16)


def test_zero_volume_and_optional_fields_preserve_source() -> None:
    """零量和缺少可选字段的真实全市场记录保留原值，不伪造 VWAP 或笔数。"""
    day = date(2026, 12, 17)
    body = payload(day)
    body["results"][0]["v"] = 0
    body["results"][0].pop("vw")
    body["results"][0].pop("n")
    rows, bad = parse_bars(body, day)
    assert not bad
    assert (rows[0]["volume"], rows[0]["vwap"], rows[0]["trade_count"]) == (0, None, None)


@pytest.mark.parametrize("field,value", [("h", 8), ("v", -1), ("n", 2.5), ("vw", float("inf"))])
def test_invalid_fields_are_visible(field, value) -> None:
    """无效行情会阻止该交易日被标成完整。"""
    body = payload(date(2026, 12, 17))
    body["results"][0][field] = value
    rows, bad = parse_bars(body, date(2026, 12, 17))
    assert not rows and len(bad) == 1


def test_postgres_commit_restart_and_replay(monkeypatch) -> None:
    """独立 PG 验证重复导入、持久读取和检查点与行情一致。"""
    dsn = os.getenv("MASSIVE_TEST_DSN")
    if not dsn:
        pytest.skip("需要独立的 MASSIVE_TEST_DSN，不连接生产库运行测试")
    assert psycopg.conninfo.conninfo_to_dict(dsn).get("dbname", "").endswith("_test")
    monkeypatch.setenv("PG_DSN", dsn)

    async def exercise():
        day = date(2026, 12, 17)
        engine = database_engine()
        try:
            async with engine.begin() as conn:
                await conn.run_sync(METADATA.drop_all)
                await conn.run_sync(METADATA.create_all)
            body = payload(day)
            assert (await store_day(engine, day, body)).status == "complete"
            async with engine.connect() as conn:
                created = await conn.scalar(select(BARS.c.create_time))
            body["results"][0]["v"] = 25.75
            await store_day(engine, day, body)
        finally:
            await engine.dispose()
        engine = database_engine()
        try:
            async with engine.connect() as conn:
                assert await conn.scalar(select(func.count()).select_from(BARS)) == 1
                assert await conn.scalar(select(BARS.c.volume)) == 25.75
                assert await conn.scalar(select(IMPORTS.c.row_count)) == 1
                assert await conn.scalar(select(IMPORTS.c.status)) == "complete"
                assert await conn.scalar(select(BARS.c.create_time)) == created
            assert await verified_days(engine) == {day}
            async with engine.begin() as conn:
                await conn.execute(delete(BARS).where(BARS.c.date == day))
            assert await verified_days(engine) == set()
            await store_day(engine, day, body)
            # 新实例共用同一个 PG 限频槽，第二次须等待约 13 秒。
            first = MassiveClient(None, engine, "test-key")
            second = MassiveClient(None, engine, "test-key")
            from time import monotonic

            await first.slot()
            started = monotonic()
            await second.slot()
            assert monotonic() - started >= 12
        finally:
            await engine.dispose()

    asyncio.run(exercise())
