"""Massive 异步 REST 客户端，使用 PostgreSQL 在本机和 Actions 之间统一频控。"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
import hashlib
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncEngine
import structlog

from integrations.massive_store import LIMITS

ROOT = Path(__file__).resolve().parents[1]
CN = ZoneInfo("Asia/Shanghai")
ET = ZoneInfo("America/New_York")
INTERVAL_SECONDS = 13
LOG = structlog.get_logger()


class MassiveSettings(BaseSettings):
    """只从环境和未跟踪的 .env 读取密钥。"""

    model_config = SettingsConfigDict(env_file=ROOT / ".env", extra="ignore")
    massive_api_key: SecretStr = SecretStr("")


class MassiveError(RuntimeError):
    """不包含请求 URL、密钥或上游错误正文的异常。"""


class MassiveClient:
    """所有请求串行，429、网络和 5xx 有界重试。"""

    def __init__(self, http: httpx.AsyncClient, engine: AsyncEngine, key: str) -> None:
        self.http, self.engine = http, engine
        self.bucket = hashlib.sha256(key.encode()).hexdigest()
        self.lock_id = int(self.bucket[:15], 16)

    async def slot(self) -> None:
        """以事务锁预定限频槽，跨机器和进程共享每 13 秒一次的限制。"""
        async with self.engine.begin() as conn:
            await conn.execute(text("SELECT pg_advisory_xact_lock(:lock)"), {"lock": self.lock_id})
            previous = await conn.scalar(select(LIMITS.c.next_time).where(LIMITS.c.bucket == self.bucket))
            now = datetime.now(CN)
            scheduled = max(now, previous) if previous else now
            statement = insert(LIMITS).values(bucket=self.bucket, next_time=scheduled + timedelta(seconds=INTERVAL_SECONDS))
            await conn.execute(statement.on_conflict_do_update(index_elements=["bucket"], set_={"next_time": statement.excluded.next_time}))
        await asyncio.sleep(max(0, (scheduled - datetime.now(CN)).total_seconds()))

    async def get(self, path: str, params: dict, *, aggregate: bool = True) -> dict:
        """请求聚合数据，权限不足和空数据保留为明确失败。"""
        for attempt in range(3):
            await self.slot()
            try:
                response = await self.http.get(path, params=params)
            except httpx.RequestError:
                if attempt == 2:
                    raise MassiveError("network_error") from None
                await asyncio.sleep(5)
                continue
            code = response.status_code
            if code == 429 or code >= 500:
                if attempt == 2:
                    raise MassiveError(f"http_{code}_retry_exhausted")
                delay = 65.0 if code == 429 else 5.0
                try:
                    delay = max(delay, float(response.headers.get("Retry-After", "0")))
                except ValueError:
                    pass
                LOG.warning("massive_retry", http_status=code, wait_seconds=min(delay, 300))
                await asyncio.sleep(min(delay, 300))
                continue
            if code != 200:
                raise MassiveError({401: "invalid_key", 403: "plan_or_date_not_authorized"}.get(code, f"http_{code}"))
            try:
                body = response.json()
            except ValueError:
                raise MassiveError("invalid_json") from None
            if not isinstance(body, dict) or body.get("status") not in {"OK", "DELAYED"}:
                raise MassiveError("provider_status_error")
            if body.get("next_url"):
                raise MassiveError("unexpected_pagination")
            if not isinstance(body.get("results", []), list):
                raise MassiveError("invalid_results")
            body.setdefault("results", [])
            if body.get("resultsCount") is not None and body["resultsCount"] != len(body["results"]):
                raise MassiveError("results_count_mismatch")
            if aggregate and not body["results"]:
                raise MassiveError("no_bars_check_market_calendar_or_release_time")
            if aggregate and body.get("adjusted") is not True:
                raise MassiveError("response_is_not_split_adjusted")
            return body
        raise MassiveError("retry_exhausted")
