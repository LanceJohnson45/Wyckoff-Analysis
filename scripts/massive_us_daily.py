"""按全市场交易日回补 Massive 美股日 K，使用同一入口执行日更和断点续传。"""

from __future__ import annotations

import argparse
import asyncio
from datetime import date, datetime, time, timedelta
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import sys
from typing import Literal

ROOT = Path(__file__).resolve().parents[1]
if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(ROOT))
from dotenv import load_dotenv

import httpx
import psycopg
from pydantic import BaseModel, JsonValue
from sqlalchemy import delete, func, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
import structlog

from integrations.massive_client import CN, ET, MassiveClient, MassiveError
from integrations.massive_settings import MassiveSettings
from integrations.massive_store import BARS, IMPORTS, SPLITS
from integrations.postgres_base import get_postgres_dsn

logger = structlog.get_logger(__name__)
BENCHMARKS = ("SPY", "QQQ", "IWM")


class DayImportResult(BaseModel):
    """单交易日原子提交及独立行数核验结果。"""

    date: date
    status: Literal["complete", "invalid"]
    rows: int
    invalid: list[dict[str, str]]


def completed_day() -> date:
    """以免费套餐美东 20:15 的发布边界选候选日期，实际交易日由 SPY 日线确认。"""
    now = datetime.now(ET)
    candidate = now.date() if now.time() >= time(20, 15) else now.date() - timedelta(days=1)
    while candidate.weekday() > 4:
        candidate -= timedelta(days=1)
    return candidate


def trading_date(stamp: int, *, grouped: bool) -> date:
    """按 Massive 隔夜交易日规则转换毫秒时间戳。"""
    moment = datetime.fromtimestamp(stamp / 1000, ET)
    day = moment.date()
    if not grouped and day >= date(2026, 12, 6) and moment.hour >= 21:
        day += timedelta(days=1)
    return day


def parse_bars(body: dict, target: date) -> tuple[list[dict], list[dict]]:
    """校验整日响应，每个无效或重复证券都记录原因，不静默丢失。"""
    now, rows, invalid, seen = datetime.now(CN), [], [], set()
    for raw in body["results"]:
        symbol = str(raw.get("T", ""))
        try:
            if not symbol or len(symbol) > 32 or raw.get("otc") is True or symbol in seen:
                raise ValueError("invalid_or_duplicate_symbol")
            seen.add(symbol)
            stamp = int(raw["t"])
            if trading_date(stamp, grouped=True) != target:
                raise ValueError("wrong_trading_date")
            o, h, low, c, volume = [float(raw[k]) for k in ("o", "h", "l", "c", "v")]
            if (
                not all(math.isfinite(v) and v > 0 for v in (o, h, low, c))
                or not math.isfinite(volume)
                or volume < 0
                or not low <= min(o, c) <= max(o, c) <= h
            ):
                raise ValueError("invalid_ohlcv")
            vwap = float(raw["vw"]) if raw.get("vw") is not None else None
            n = raw.get("n")
            if vwap is not None and not (math.isfinite(vwap) and vwap > 0):
                raise ValueError("invalid_vwap")
            if n is not None and (isinstance(n, bool) or int(n) != n or n < 0):
                raise ValueError("invalid_trade_count")
            rows.append(
                dict(
                    symbol=symbol,
                    date=target,
                    open=o,
                    high=h,
                    low=low,
                    close=c,
                    volume=volume,
                    vwap=vwap,
                    trade_count=int(n) if n is not None else None,
                    timestamp_ms=stamp,
                    adjusted=True,
                    source="massive",
                    create_time=now,
                    update_time=now,
                )
            )
        except (ValueError, KeyError, TypeError, OverflowError, OSError) as exc:
            invalid.append({"symbol": symbol, "reason": str(exc)[:80]})
    return rows, invalid


def database_engine() -> AsyncEngine:
    """复用当前 Actions 的 PG 配置，连接和写入均异步且有时限。"""
    dsn = get_postgres_dsn()

    async def connect() -> psycopg.AsyncConnection:
        return await psycopg.AsyncConnection.connect(dsn, connect_timeout=15, options="-c timezone=Asia/Shanghai -c statement_timeout=120000")

    return create_async_engine("postgresql+psycopg://", async_creator=connect, hide_parameters=True, pool_size=2, max_overflow=1)


def save_payload(path: Path, payload: dict) -> None:
    """保留已下载的原始行情，写库失败后可免 API 请求重试。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(".tmp")
    with gzip.open(temp, "wt", encoding="utf-8") as stream:
        json.dump(payload, stream, ensure_ascii=False)
    temp.replace(path)


def read_payload(path: Path) -> dict[str, JsonValue]:
    """从本次回补缓存读取成功响应。"""
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        return json.load(stream)


async def store_day(engine: AsyncEngine, target: date, body: dict[str, JsonValue]) -> DayImportResult:
    """单交易日原子提交行情和检查点，再用独立事务复核行数。"""
    rows, invalid = parse_bars(body, target)
    if not rows or "SPY" not in {r["symbol"] for r in rows}:
        raise MassiveError(f"{target}_missing_spy_or_all_rows")
    digest = hashlib.sha256(json.dumps(body["results"], sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    status = "complete" if not invalid else "invalid"
    async with engine.begin() as conn:
        await conn.execute(text("SELECT pg_advisory_xact_lock(:namespace, :day)"), {"namespace": 1296126803, "day": int(target.strftime("%Y%m%d"))})
        first_seen = dict((await conn.execute(select(BARS.c.symbol, BARS.c.create_time).where(BARS.c.date == target))).all())
        for row in rows:
            row["create_time"] = first_seen.get(row["symbol"], row["create_time"])
        # 复跑同日应替换响应快照，避免保留上游已撤销的错误行。
        await conn.execute(delete(BARS).where(BARS.c.date == target))
        for offset in range(0, len(rows), 1000):
            await conn.execute(insert(BARS), rows[offset : offset + 1000])
        record = insert(IMPORTS).values(
            date=target, status=status, row_count=len(rows), invalid_count=len(invalid), sha256=digest, update_time=datetime.now(CN)
        )
        await conn.execute(
            record.on_conflict_do_update(
                index_elements=["date"], set_={c: record.excluded[c] for c in ("status", "row_count", "invalid_count", "sha256", "update_time")}
            )
        )
    async with engine.connect() as conn:
        actual = await conn.scalar(select(func.count()).select_from(BARS).where(BARS.c.date == target))
    if actual != len(rows):
        raise MassiveError(f"{target}_row_count_mismatch")
    return DayImportResult(date=target, status=status, rows=actual, invalid=invalid)


async def target_dates(api: MassiveClient, target: date, count: int, *, recent_only: bool = False) -> list[date]:
    """一次查询 SPY 两年日线，冻结准确的 NYSE 交易日，包含节假日和半日市。"""
    start = max(target, completed_day()) - timedelta(days=729) if recent_only else target - timedelta(days=729)
    query_start = target - timedelta(days=14) if recent_only else start
    body = await api.get(f"/v2/aggs/ticker/SPY/range/1/day/{query_start}/{target}", {"adjusted": "true", "sort": "asc", "limit": 50000})
    dates = sorted({trading_date(int(row["t"]), grouped=False) for row in body["results"]})
    dates = [d for d in dates if start <= d <= target]
    if not recent_only and len(dates) < count:
        raise MassiveError(f"requested_{count}_sessions_but_only_{len(dates)}_available")
    import exchange_calendars as calendars

    expected = [stamp.date() for stamp in calendars.get_calendar("XNYS").sessions_in_range(str(start), str(target))]
    available = min(count, len(expected)) if recent_only else count
    checked = min(available, len(dates)) if recent_only else count
    if not checked or dates[-checked:] != expected[-checked:]:
        raise MassiveError("SPY_dates_do_not_match_NYSE_calendar")
    if not recent_only and len(expected) < count:
        raise MassiveError("NYSE_calendar_window_too_short")
    return expected[-available:]


async def verified_days(engine: AsyncEngine) -> set[date]:
    """检查点必须与实际行情行数一致，损坏或部分删除的日期重新下载。"""
    counts = select(BARS.c.date, func.count().label("n")).group_by(BARS.c.date).subquery()
    async with engine.connect() as conn:
        return set(
            (
                await conn.scalars(
                    select(IMPORTS.c.date)
                    .join(counts, counts.c.date == IMPORTS.c.date)
                    .where(IMPORTS.c.status == "complete", IMPORTS.c.invalid_count == 0, IMPORTS.c.row_count == counts.c.n)
                )
            ).all()
        )


async def refresh_splits(engine: AsyncEngine, api: MassiveClient, start: date, target: date, since: date, *, through: date | None = None) -> int:
    """根据官方拆股事件整段刷新受影响股票，防止前后两种股本口径拼接。"""
    from urllib.parse import quote

    execution_end = through or target
    body = await api.get(
        "/stocks/v1/splits",
        {"execution_date.gte": str(since), "execution_date.lte": str(execution_end), "limit": 5000, "sort": "execution_date.asc"},
        aggregate=False,
    )
    async with engine.connect() as conn:
        known = set((await conn.scalars(select(SPLITS.c.event_id))).all())
    repaired = 0
    for event in body["results"]:
        identity = hashlib.sha256(json.dumps(event, sort_keys=True).encode()).hexdigest()
        if identity in known:
            continue
        symbol = event.get("ticker")
        execution = date.fromisoformat(event["execution_date"])
        if not symbol or not since <= execution <= execution_end:
            raise MassiveError("invalid_split_event")
        async with engine.connect() as conn:
            existing_times = dict(
                (await conn.execute(select(BARS.c.date, BARS.c.create_time).where(BARS.c.symbol == symbol, BARS.c.date.between(start, target)))).all()
            )
            existing_dates = set(existing_times)
        if existing_dates:
            history = await api.get(
                f"/v2/aggs/ticker/{quote(symbol, safe='')}/range/1/day/{start}/{target}", {"adjusted": "true", "sort": "asc", "limit": 50000}
            )
            all_rows, invalid = [], []
            for raw in history["results"]:
                day = trading_date(int(raw["t"]), grouped=False)
                if not start <= day <= target:
                    raise MassiveError(f"split_history_outside_window:{symbol}:{day}")
                # 单股接口可混入转入 OTC 后或其他非入库日期，只刷新原有日线。
                if day not in existing_dates:
                    continue
                # 转换为同日 grouped 时间戳仅用于复用校验，存储仍保留原始时间戳。
                checked = dict(raw, T=symbol, t=int(datetime.combine(day, time(20), ET).timestamp() * 1000))
                rows, rejected = parse_bars({"results": [checked]}, day)
                if rows:
                    rows[0]["timestamp_ms"] = int(raw["t"])
                    rows[0]["create_time"] = existing_times.get(day, rows[0]["create_time"])
                all_rows.extend(rows)
                invalid.extend(dict(item, date=str(day)) for item in rejected)
            if not all_rows or invalid:
                details = ",".join(f"{item['date']}:{item['reason']}" for item in invalid[:3])
                raise MassiveError(f"invalid_split_history:{symbol}:{details or 'no_rows'}")
            if not existing_dates.issubset({row["date"] for row in all_rows}):
                missing = sorted(existing_dates - {row["date"] for row in all_rows})
                raise MassiveError(f"incomplete_split_history:{symbol}:{','.join(map(str, missing[:3]))}")
            async with engine.begin() as conn:
                await conn.execute(delete(BARS).where(BARS.c.symbol == symbol, BARS.c.date.between(start, target)))
                await conn.execute(insert(BARS), all_rows)
                await conn.execute(
                    insert(SPLITS)
                    .values(event_id=identity, symbol=symbol, execution_date=execution, update_time=datetime.now(CN))
                    .on_conflict_do_nothing()
                )
                counts = select(BARS.c.date, func.count().label("n")).where(BARS.c.date.between(start, target)).group_by(BARS.c.date).subquery()
                await conn.execute(IMPORTS.update().where(IMPORTS.c.date == counts.c.date).values(row_count=counts.c.n, update_time=datetime.now(CN)))
            repaired += 1
            logger.info("massive_split_history_refreshed", symbol=symbol, execution_date=str(execution), rows=len(all_rows))
    return repaired


async def import_market(args: argparse.Namespace) -> int:
    """逐日全市场下载并提交，不触碰旧表的任何数据。"""
    settings = MassiveSettings()
    key = settings.massive_api_key.get_secret_value().strip()
    if not key:
        raise MassiveError("missing_MASSIVE_API_KEY")
    engine = database_engine()
    try:
        async with httpx.AsyncClient(
            base_url=settings.massive_base_url, headers={"Authorization": f"Bearer {key}"}, timeout=45, follow_redirects=False
        ) as http:
            api = MassiveClient(http, engine, key)
            # 冻结日历后断点续传不重新查询，避免跨日漂移。
            plan_path = args.cache_dir / f"plan_{args.end_date}_{args.sessions}.json"
            daily_window = None
            if args.daily:
                daily_window = await target_dates(api, args.end_date, 501, recent_only=True)
                async with engine.connect() as conn:
                    initialized = await conn.scalar(select(func.count()).select_from(IMPORTS).where(IMPORTS.c.status == "complete"))
                if not initialized:
                    raise MassiveError("bootstrap_required_before_daily")
                known = await verified_days(engine)
                # 回补所有缺口，最近三个交易日强制刷新，以取得上游日终修订。
                dates = sorted((set(daily_window) - known) | set(daily_window[-3:]))
                plan = {"target_date": str(args.end_date), "dates": list(map(str, dates))}
            elif plan_path.exists():
                plan = json.loads(await asyncio.to_thread(plan_path.read_text))
                dates = list(map(date.fromisoformat, plan["dates"]))
                if len(dates) != args.sessions or dates != sorted(set(dates)) or dates[-1] > args.end_date:
                    raise MassiveError("invalid_frozen_plan")
            else:
                dates = await target_dates(api, args.end_date, args.sessions)
                plan = {"target_date": str(args.end_date), "sessions": args.sessions, "dates": list(map(str, dates))}
                args.cache_dir.mkdir(parents=True, exist_ok=True)
                await asyncio.to_thread(plan_path.write_text, json.dumps(plan, indent=2))
            logger.info("massive_import_plan", sessions=len(dates), first=str(dates[0]), last=str(dates[-1]))
            complete = await verified_days(engine)
            completed, failed = [], []
            from scripts.market_disk_guard import DiskGuard

            guard = DiskGuard() if os.getenv("MARKET_DISK_GUARD") == "1" else None
            for index, day in enumerate(dates, 1):
                if day in complete and not args.refresh and not args.daily:
                    completed.append(str(day))
                    continue
                if guard:
                    await asyncio.to_thread(guard.check, backfill=not args.daily)
                path = args.cache_dir / f"{day}.json.gz"
                if path.exists() and not args.refresh and not args.daily:
                    body = await asyncio.to_thread(read_payload, path)
                else:
                    body = await api.get(f"/v2/aggs/grouped/locale/us/market/stocks/{day}", {"adjusted": "true", "include_otc": "false"})
                    await asyncio.to_thread(save_payload, path, body)
                result = await store_day(engine, day, body)
                logger.info("massive_day_committed", progress=f"{index}/{len(dates)}", **result.model_dump(mode="json"))
                if result.status != "complete":
                    failed.append(result.model_dump(mode="json"))
                else:
                    completed.append(str(day))
            split_repairs = 0
            if daily_window and not failed:
                async with engine.connect() as conn:
                    seed_time = await conn.scalar(select(func.min(BARS.c.create_time)))
                since = min(dates) - timedelta(days=7)
                # 回补开始前的拆股已由 adjusted=true 反映，只需检查回补以来的事件。
                if seed_time:
                    since = max(since, seed_time.astimezone(ET).date())
                split_repairs = await refresh_splits(engine, api, daily_window[0], daily_window[-1], since, through=datetime.now(ET).date())
                dates = daily_window
            async with engine.connect() as conn:
                db_counts = (
                    await conn.execute(
                        select(IMPORTS.c.date, IMPORTS.c.row_count, func.count(BARS.c.symbol))
                        .select_from(IMPORTS.join(BARS, BARS.c.date == IMPORTS.c.date))
                        .where(IMPORTS.c.date.in_(dates), IMPORTS.c.status == "complete")
                        .group_by(IMPORTS.c.date, IMPORTS.c.row_count)
                    )
                ).all()
            valid = {d for d, wanted, actual in db_counts if wanted == actual}
            async with engine.connect() as conn:
                benchmark_counts = dict(
                    (
                        await conn.execute(
                            select(BARS.c.symbol, func.count()).where(BARS.c.symbol.in_(BENCHMARKS), BARS.c.date.in_(dates)).group_by(BARS.c.symbol)
                        )
                    ).all()
                )
            benchmark_coverage = {symbol: benchmark_counts.get(symbol, 0) for symbol in BENCHMARKS}
            report = {
                "create_time": datetime.now(CN).isoformat(),
                "target_date": str(dates[-1]),
                "sessions": len(dates),
                "complete_sessions": len(valid),
                "failed": failed,
                "rows": sum(actual for d, wanted, actual in db_counts),
                "split_repairs": split_repairs,
                "benchmarks": benchmark_coverage,
                "success": valid == set(dates) and not failed and all(n == len(dates) for n in benchmark_coverage.values()),
            }
            if args.daily and report["success"]:
                async with engine.begin() as conn:
                    await conn.execute(delete(BARS).where(BARS.c.date < dates[0]))
                    await conn.execute(delete(IMPORTS).where(IMPORTS.c.date < dates[0]))
            await asyncio.to_thread((args.cache_dir / "report.json").write_text, json.dumps(report, ensure_ascii=False, indent=2))
            today_count = next((actual for d, wanted, actual in db_counts if d == dates[-1]), 0)
            notice = {
                "market": "us",
                "target_date": str(dates[-1]),
                "status": "ok" if report["success"] else "partial",
                "counts": {"cache_ready": today_count},
                "total": today_count,
                "universe_warning": "" if report["success"] else "历史交易日覆盖未完整通过，查看 report.json",
                "pool_mode": "massive_full_market",
            }
            await asyncio.to_thread(
                (args.cache_dir / f"prewarm_us_{dates[-1]}_summary.json").write_text, json.dumps(notice, ensure_ascii=False, indent=2)
            )
            logger.info("massive_import_finished", **report)
            return 0 if report["success"] else 2
    finally:
        await engine.dispose()


def main() -> int:
    """默认导入最近 501 个交易日，日更使用 --daily。"""
    load_dotenv(ROOT / ".env")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sessions", type=int, default=501)
    parser.add_argument("--end-date", type=date.fromisoformat, default=completed_day())
    parser.add_argument("--cache-dir", type=Path, default=ROOT / "logs" / "massive_us")
    parser.add_argument("--refresh", action="store_true", help="重新请求并替换所选交易日，用于日更修订")
    parser.add_argument("--daily", action="store_true", help="日更全市场、补漏跑交易日并刷新拆股历史，持续维护最近501个交易日")
    args = parser.parse_args()
    if not 1 <= args.sessions <= 501 or args.end_date > completed_day():
        parser.error("sessions 须为 1 至 501，结束日必须已经发布日终行情")
    try:
        return asyncio.run(import_market(args))
    except MassiveError as exc:
        logger.error("massive_import_failed", reason=str(exc))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
