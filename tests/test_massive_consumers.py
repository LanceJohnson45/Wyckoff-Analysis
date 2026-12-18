"""美股切表后的 PG 读取与本地 SQLite 同步契约。"""

import asyncio
from datetime import date, datetime
import os

import pytest
from sqlalchemy import select

from integrations.local_market_store import DailyBar, LocalMarketWriter, LOCAL_BARS, local_engine, read_local_daily
from integrations.market_data_sync import postgres_delta_source, sync_market
from integrations.massive_client import CN
from integrations.massive_store import METADATA
from scripts.massive_us_daily import database_engine, store_day
from tests.test_massive_market import payload


def test_real_pg_consumers_switch_and_keep_cn(tmp_path, monkeypatch) -> None:
    """真实查询新表、清除旧美股口径，A 股和扩充字段在同步后保持正确。"""
    dsn = os.getenv("MASSIVE_TEST_DSN")
    if not dsn:
        pytest.skip("需要独立的 MASSIVE_TEST_DSN，不连接生产库运行测试")
    monkeypatch.setenv("PG_DSN", dsn)
    monkeypatch.setenv("PG_ENABLED", "1")
    day = date(2026, 12, 17)

    async def seed():
        engine = database_engine()
        try:
            async with engine.begin() as conn:
                await conn.run_sync(METADATA.drop_all)
                await conn.run_sync(METADATA.create_all)
            body = payload(day)
            body["results"].extend(payload(day, "AAPL")["results"])
            await store_day(engine, day, body)
        finally:
            await engine.dispose()

    asyncio.run(seed())
    from integrations.massive_repository import load_history
    from integrations.stock_hist_repository import get_stock_hist

    frame = load_history("US:AAPL", day, day)
    assert frame.iloc[0]["vwap"] == 10.5
    assert frame.iloc[0]["trade_count"] == 7
    frame = get_stock_hist("AAPL", day, day, market="us", adjust="qfq", cache_only=True)
    assert frame.attrs["source"] == "massive_split_adjusted"
    assert len(frame) == 1
    with postgres_delta_source() as source:
        source_id = source.source_id
    path = tmp_path / "market.sqlite3"
    with local_engine(path, writable=True) as engine:
        writer = LocalMarketWriter(engine, source_id)
        values = dict(open=2, high=2, low=2, close=2, volume=10, updated_at=datetime.now(CN))
        writer.write([DailyBar("cn", "stock", "600519", day, **values), DailyBar("us", "stock", "OLD", day, **values)])
    result = sync_market("us", path=path)
    assert result.rows == 3 and result.rejected == 0
    with local_engine(path) as engine, engine.connect() as conn:
        rows = conn.execute(select(LOCAL_BARS)).mappings().all()
    assert {r["symbol"] for r in rows} == {"SPY", "AAPL", "600519"}
    assert next(r["close"] for r in rows if r["symbol"] == "600519") == 2
    local = read_local_daily("AAPL", "us", day, path=path)
    assert local.iloc[0]["vwap"] == 10.5 and local.iloc[0]["trade_count"] == 7
    assert local.iloc[0]["source"] == "massive_split_adjusted"
