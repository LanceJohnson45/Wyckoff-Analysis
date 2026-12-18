"""维护 A 股行业映射（东财 F10 行业），供漏斗 L3 行业共振使用。

行情库的日线没有行业字段，Tushare 的 `stock_basic.industry` 在 PG 模式下被
`get_pro()` 主动关掉，所以行业只能单独维护一份静态快照。行业分类变动很慢，
按月度刷新一次即可；这个脚本就是月度任务的实现。

为什么不用 `push2.eastmoney.com` 的 `f100`：实测机房 IP 连续翻页会被直接断连
（curl 000 / 502），裸域名还只回 502。东财 F10 报表
（`datacenter-web` 的 `RPT_F10_BASIC_ORGINFO`）同样给行业，且支持大页：
`pageSize=5000` 分 5 页就能拉完全市场，请求数少一个数量级，机房 IP 也稳定。

行业取 `EM2016`（东财三级分类，形如 "食品饮料-饮料-白酒"）的**二级**，
与生产用的 Tushare industry 粒度相当；缺失时退回 `INDUSTRYCSRC1` 的一级。
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import requests

EM_URL = "https://datacenter-web.eastmoney.com/api/data/v1/get"
EM_REPORT = "RPT_F10_BASIC_ORGINFO"
EM_COLUMNS = "SECURITY_CODE,EM2016,INDUSTRYCSRC1"
EM_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
    "Referer": "https://quote.eastmoney.com/",
}
PAGE_SIZE = 5000
PAGE_SLEEP = 0.5
RETRIES = 4
RETRY_BACKOFF = (3.0, 8.0, 15.0, 25.0)
MIN_ROWS = 4000
MIN_INDUSTRIES = 40

DEFAULT_OUTPUT = Path(__file__).resolve().parent.parent / "data" / "cn_sector_map.json"


def fetch_page(page: int) -> tuple[list[dict[str, Any]], int]:
    params = {
        "reportName": EM_REPORT,
        "columns": EM_COLUMNS,
        "pageSize": PAGE_SIZE,
        "pageNumber": page,
        "sortColumns": "SECURITY_CODE",
        "sortTypes": 1,
    }
    last_error: Exception | None = None
    for attempt in range(RETRIES):
        try:
            response = requests.get(EM_URL, params=params, headers=EM_HEADERS, timeout=30)
            response.raise_for_status()
            payload = response.json()
            if not payload.get("success"):
                raise RuntimeError(str(payload.get("message") or "eastmoney report error"))
            result = payload.get("result") or {}
            return list(result.get("data") or []), int(result.get("count") or 0)
        except Exception as exc:  # noqa: BLE001 - 网络/解析失败都要退避重试
            last_error = exc
            if attempt < RETRIES - 1:
                time.sleep(RETRY_BACKOFF[attempt])
    raise RuntimeError(f"东财行业第 {page} 页取数失败: {last_error}")


def industry_of(row: dict[str, Any]) -> str:
    """东财三级行业取二级；缺失时退回证监会行业的一级。"""
    em2016 = str(row.get("EM2016") or "").strip()
    parts = [part.strip() for part in em2016.split("-") if part.strip()]
    if len(parts) >= 2:
        return parts[1]
    if parts:
        return parts[0]
    csrc = str(row.get("INDUSTRYCSRC1") or "").strip()
    csrc_parts = [part.strip() for part in csrc.split("-") if part.strip()]
    return csrc_parts[0] if csrc_parts else ""


def fetch_all() -> tuple[dict[str, str], int]:
    sectors: dict[str, str] = {}
    total = 0
    page = 1
    while True:
        rows, total = fetch_page(page)
        if not rows:
            break
        for row in rows:
            code = str(row.get("SECURITY_CODE") or "").strip()
            industry = industry_of(row)
            if len(code) == 6 and code.isdigit() and industry:
                sectors[code] = industry
        if len(rows) < PAGE_SIZE or (total and page * PAGE_SIZE >= total):
            break
        page += 1
        time.sleep(PAGE_SLEEP)
    return sectors, total


def validate(sectors: dict[str, str], total: int) -> None:
    if len(sectors) < MIN_ROWS:
        raise SystemExit(f"行业映射只有 {len(sectors)} 条，低于下限 {MIN_ROWS}，拒绝写入")
    industries = {value for value in sectors.values()}
    if len(industries) < MIN_INDUSTRIES:
        raise SystemExit(f"只解析出 {len(industries)} 个行业，分类明显异常，拒绝写入")
    if total and len(sectors) / total < 0.5:
        raise SystemExit(f"行业覆盖 {len(sectors)}/{total} 不足 50%，拒绝写入")


def build_payload(sectors: dict[str, str]) -> dict[str, Any]:
    return {
        "updated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "source": f"eastmoney:{EM_REPORT}:EM2016-level2",
        "count": len(sectors),
        "industries": len({value for value in sectors.values()}),
        "sectors": dict(sorted(sectors.items())),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="刷新 A 股行业映射快照")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()

    sectors, total = fetch_all()
    validate(sectors, total=total)
    payload = build_payload(sectors)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(payload, ensure_ascii=False, indent=0), encoding="utf-8")
    print(f"[cn-sector] wrote {args.output} rows={payload['count']} industries={payload['industries']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
