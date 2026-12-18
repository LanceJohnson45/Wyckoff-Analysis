"""核对美股新表后，备份并移除旧表中的美股和港股，保留 A 股。"""

from __future__ import annotations

import argparse
import asyncio
from datetime import date, datetime
import gzip
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(ROOT))
from dotenv import load_dotenv

load_dotenv(ROOT / ".env")

from sqlalchemy import MetaData, Table, delete, func, or_, select, text
import structlog

from integrations.massive_client import CN
from integrations.massive_store import BARS, IMPORTS
from scripts.massive_us_daily import database_engine

LOG = structlog.get_logger()


def json_value(value: object) -> str:
    """备份时间统一带上海时区，日期保留 ISO 日期字符串。"""
    if isinstance(value, datetime):
        return value.astimezone(CN).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    raise TypeError(type(value).__name__)


async def clean(output: Path) -> dict:
    """导出、复读核对、加锁再比对，删除和旧表 A 股约束在同一事务提交。"""
    engine = database_engine()
    output.mkdir(parents=True, exist_ok=True)
    path = output / f"legacy_us_hk_{datetime.now(CN).strftime('%Y%m%d_%H%M%S_%f')}.jsonl.gz"
    try:
        async with engine.connect() as conn:
            dates = (
                await conn.execute(
                    select(IMPORTS.c.date, IMPORTS.c.row_count, func.count(BARS.c.symbol))
                    .select_from(IMPORTS.join(BARS, BARS.c.date == IMPORTS.c.date))
                    .where(IMPORTS.c.status == "complete", IMPORTS.c.invalid_count == 0)
                    .group_by(IMPORTS.c.date, IMPORTS.c.row_count)
                )
            ).all()
            manifest_count = await conn.scalar(select(func.count()).select_from(IMPORTS))
            if len(dates) != 501 or manifest_count != 501 or any(wanted != actual for _, wanted, actual in dates):
                raise ValueError("501 个交易日的新表数量核对未通过，禁止清理")
            legacy = await conn.run_sync(lambda sync: Table("stock_hist_cache", MetaData(), schema="public", autoload_with=sync))
            outside = or_(*(legacy.c.symbol.like(prefix) for prefix in ("US:%", "INDEX:US:%", "HK:%", "INDEX:HK:%")))
            cn = or_(legacy.c.symbol.op("~")(r"^[0-9]{6}$"), legacy.c.symbol.like("INDEX:CN:%"))
            before_cn = await conn.scalar(select(func.count()).select_from(legacy).where(cn))
            snapshot = (await conn.execute(select(func.count(), func.max(legacy.c.updated_at)).where(outside))).one()
            query = select(legacy).where(outside).order_by(legacy.c.symbol, legacy.c.adjust, legacy.c.date)
            stream = await conn.stream(query)
            count, digest = 0, hashlib.sha256()
            with gzip.open(path, "wt", encoding="utf-8") as file:
                async for part in stream.mappings().partitions(1000):
                    lines = [json.dumps(dict(row), ensure_ascii=False, sort_keys=True, default=json_value, allow_nan=False) + "\n" for row in part]
                    data = "".join(lines)
                    await asyncio.to_thread(file.write, data)
                    digest.update(data.encode())
                    count += len(part)
        if count != snapshot[0]:
            raise ValueError("旧表备份数量变化，未删除任何数据")

        # 复读压缩文件，防止只验证内存计数而未验证实际备份。
        def verify():
            saved_count, saved_hash = 0, hashlib.sha256()
            with gzip.open(path, "rt", encoding="utf-8") as file:
                for line in file:
                    json.loads(line)
                    saved_hash.update(line.encode())
                    saved_count += 1
            return saved_count, saved_hash.hexdigest()

        if await asyncio.to_thread(verify) != (count, digest.hexdigest()):
            raise ValueError("压缩备份复读校验失败，未删除任何数据")
        async with engine.begin() as conn:
            await conn.execute(text("SET LOCAL lock_timeout='5s'"))
            await conn.execute(text("LOCK TABLE public.stock_hist_cache IN SHARE ROW EXCLUSIVE MODE"))
            current = (await conn.execute(select(func.count(), func.max(legacy.c.updated_at)).where(outside))).one()
            if current != snapshot:
                raise ValueError("备份后美股或港股发生更新，须重新备份")
            await conn.execute(delete(legacy).where(outside))
            remaining = await conn.scalar(select(func.count()).select_from(legacy).where(~cn))
            after_cn = await conn.scalar(select(func.count()).select_from(legacy).where(cn))
            if remaining or before_cn != after_cn:
                raise ValueError("清理后 A 股数量或剩余市场不符合预期，事务回滚")
            present = await conn.scalar(
                text(
                    "SELECT count(*) FROM pg_constraint WHERE conname='ck_stock_hist_cache_cn_only' AND conrelid='public.stock_hist_cache'::regclass"
                )
            )
            if not present:
                await conn.execute(
                    text(
                        "ALTER TABLE public.stock_hist_cache ADD CONSTRAINT ck_stock_hist_cache_cn_only CHECK (symbol ~ '^[0-9]{6}$' OR symbol LIKE 'INDEX:CN:%')"
                    )
                )
        report = {
            "create_time": datetime.now(CN).isoformat(),
            "backup": str(path),
            "sha256_uncompressed": digest.hexdigest(),
            "deleted": count,
            "cn_rows_unchanged": after_cn,
            "verified_sessions": len(dates),
        }
        await asyncio.to_thread(path.with_suffix(".report.json").write_text, json.dumps(report, ensure_ascii=False, indent=2))
        LOG.info("legacy_market_cleanup_complete", **report)
        return report
    finally:
        await engine.dispose()


def main() -> int:
    """生产切换核验完成后执行本脚本，备份保留在本机日志目录。"""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backup-dir", type=Path, default=ROOT / "logs" / "market_migration")
    args = parser.parse_args()
    asyncio.run(clean(args.backup_dir))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
