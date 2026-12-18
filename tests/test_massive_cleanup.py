"""在独立 PostgreSQL 中验证迁移删除门槛、备份和 A 股保留。"""

import asyncio
from datetime import date, datetime, timedelta
import gzip
import json
import os

import pytest
from sqlalchemy import Column, Date, DateTime, Float, MetaData, String, Table, func, insert, select
from sqlalchemy.exc import IntegrityError

from integrations.massive_client import CN
from integrations.massive_store import BARS, IMPORTS, METADATA
from scripts.massive_us_daily import database_engine
from scripts.massive_legacy_cleanup import clean


@pytest.mark.parametrize("sessions", [500, 501])
def test_cleanup_requires_complete_import_and_preserves_cn(tmp_path, monkeypatch, sessions) -> None:
    """少一天不删旧数据，完整后备份并只删 US/HK，约束阻止旧写入器回填。"""
    dsn = os.getenv("MASSIVE_TEST_DSN")
    if not dsn:
        pytest.skip("需要独立的 MASSIVE_TEST_DSN")
    monkeypatch.setenv("PG_DSN", dsn)
    legacy_meta = MetaData()
    legacy = Table(
        "stock_hist_cache",
        legacy_meta,
        Column("symbol", String, primary_key=True),
        Column("adjust", String, primary_key=True),
        Column("date", Date, primary_key=True),
        Column("close", Float),
        Column("updated_at", DateTime(timezone=True)),
        schema="public",
    )

    async def exercise():
        engine = database_engine()
        try:
            now = datetime.now(CN)
            async with engine.begin() as conn:
                await conn.run_sync(legacy_meta.drop_all)
                await conn.run_sync(METADATA.drop_all)
                await conn.run_sync(legacy_meta.create_all)
                await conn.run_sync(METADATA.create_all)
                await conn.execute(
                    insert(legacy),
                    [dict(symbol=s, adjust="qfq", date=date(2026, 12, 17), close=11, updated_at=now) for s in ["600519", "US:AAPL", "HK:0001.HK"]],
                )
                bars, manifests = [], []
                for n in range(sessions):
                    day = date(2024, 12, 18) + timedelta(days=n)
                    bars.append(
                        dict(
                            symbol="SPY",
                            date=day,
                            open=10,
                            high=12,
                            low=9,
                            close=11,
                            volume=20,
                            timestamp_ms=0,
                            adjusted=True,
                            source="massive",
                            create_time=now,
                            update_time=now,
                        )
                    )
                    manifests.append(dict(date=day, status="complete", row_count=1, invalid_count=0, sha256="a" * 64, update_time=now))
                await conn.execute(insert(BARS), bars)
                await conn.execute(insert(IMPORTS), manifests)
            if sessions == 500:
                with pytest.raises(ValueError, match="禁止清理"):
                    await clean(tmp_path)
                async with engine.connect() as conn:
                    assert await conn.scalar(select(func.count()).select_from(legacy)) == 3
            else:
                report = await clean(tmp_path)
                assert report["deleted"] == 2 and report["cn_rows_unchanged"] == 1
                with gzip.open(report["backup"], "rt") as file:
                    saved = [json.loads(line) for line in file]
                assert {r["symbol"] for r in saved} == {"US:AAPL", "HK:0001.HK"}
                restore = legacy.to_metadata(MetaData(), name="legacy_restore_probe")
                for row in saved:
                    row["date"] = date.fromisoformat(row["date"])
                    row["updated_at"] = datetime.fromisoformat(row["updated_at"])
                async with engine.begin() as conn:
                    await conn.run_sync(restore.metadata.drop_all)
                    await conn.run_sync(restore.metadata.create_all)
                    await conn.execute(insert(restore), saved)
                    assert await conn.scalar(select(func.count()).select_from(restore)) == 2
                async with engine.connect() as conn:
                    assert (await conn.scalars(select(legacy.c.symbol))).all() == ["600519"]
                with pytest.raises(IntegrityError):
                    async with engine.begin() as conn:
                        await conn.execute(insert(legacy).values(symbol="US:AAPL", adjust="qfq", date=date(2026, 12, 17), close=11, updated_at=now))
        finally:
            await engine.dispose()

    asyncio.run(exercise())
