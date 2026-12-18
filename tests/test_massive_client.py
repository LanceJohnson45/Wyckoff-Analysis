"""Massive 权限错误、返回完整性和 429 有界重试。"""

import asyncio

import httpx
import pytest

from integrations import massive_client as module
from integrations.massive_client import MassiveClient, MassiveError


@pytest.mark.parametrize("case", ["throttle", "forbidden", "count"])
def test_http_outcomes_are_explicit_and_redacted(monkeypatch, case) -> None:
    """模拟外部 HTTP 边界，权限不重试、429 等待，错误内容不泄露密钥。"""
    attempts, waits = [], []

    def handle(request):
        attempts.append(request)
        if case == "forbidden":
            return httpx.Response(403, json={"message": "secret-for-test"})
        if case == "throttle" and len(attempts) == 1:
            return httpx.Response(429, headers={"Retry-After": "1"}, json={"error": "secret-for-test"})
        return httpx.Response(200, json={"status": "OK", "adjusted": True, "results": [{}], "resultsCount": 2 if case == "count" else 1})

    async def sleep(seconds):
        waits.append(seconds)

    async def slot(self):
        pass

    monkeypatch.setattr(module.asyncio, "sleep", sleep)
    monkeypatch.setattr(MassiveClient, "slot", slot)

    async def exercise():
        async with httpx.AsyncClient(
            base_url="https://api.massive.com", transport=httpx.MockTransport(handle), headers={"Authorization": "Bearer secret-for-test"}
        ) as http:
            client = MassiveClient(http, None, "secret-for-test")
            if case == "throttle":
                assert (await client.get("/v2/aggs/test", {}))["status"] == "OK"
            else:
                with pytest.raises(MassiveError) as error:
                    await client.get("/v2/aggs/test", {})
                assert "secret-for-test" not in str(error.value)
                assert str(error.value) == ("plan_or_date_not_authorized" if case == "forbidden" else "results_count_mismatch")

    asyncio.run(exercise())
    assert len(attempts) == (2 if case == "throttle" else 1)
    assert waits == ([65] if case == "throttle" else [])
    assert all("secret-for-test" not in str(req.url) for req in attempts)
