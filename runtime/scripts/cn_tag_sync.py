"""A 股行业/题材标签的月度维护任务（可跨天续跑）。

数据源是东财 F10 报表，直接写进采集器的 PostgreSQL（`instrument_tags`），
不再落仓库文件 —— 和每日行情同步走同一条 PG 通道。

被东财限频或当次时间预算用完时，本次只保存进度并以 2 退出；第二天的工作流
从上次的页码接着抓，直到本月全部数据集完成。完成后再触发会立即以 0 退出。
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import requests

from integrations import market_tags
from integrations.market_tags import (
    TAG_CONCEPT,
    TAG_INDEX_FUND,
    TAG_INDUSTRY,
    TAG_INDUSTRY_SW,
    TAG_OTHER,
    TAG_REGION,
    TAG_STYLE,
)

EM_URL = "https://datacenter-web.eastmoney.com/api/data/v1/get"
EM_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
    "Referer": "https://quote.eastmoney.com/",
}
MARKET = "cn"
PAGE_SIZE = 5000
PAGE_SLEEP = 0.5
RETRIES = 4
RETRY_BACKOFF = (3.0, 8.0, 15.0, 25.0)
DEFAULT_BUDGET_SECONDS = 600
EXIT_PENDING = 2


@dataclass(frozen=True)
class Dataset:
    key: str
    report: str
    columns: str
    tag_types: tuple[str, ...]
    source: str


DATASETS: tuple[Dataset, ...] = (
    Dataset(
        key="industry",
        report="RPT_F10_BASIC_ORGINFO",
        columns="SECURITY_CODE,EM2016,INDUSTRYCSRC1",
        tag_types=(TAG_INDUSTRY,),
        source="eastmoney:RPT_F10_BASIC_ORGINFO:EM2016-level2",
    ),
    Dataset(
        key="boards",
        report="RPT_F10_CORETHEME_BOARDTYPE",
        columns="SECURITY_CODE,BOARD_NAME,BOARD_TYPE,IS_PRECISE",
        tag_types=(TAG_INDUSTRY_SW, TAG_REGION, TAG_CONCEPT, TAG_INDEX_FUND, TAG_STYLE, TAG_OTHER),
        source="eastmoney:RPT_F10_CORETHEME_BOARDTYPE",
    ),
)


def current_period() -> str:
    return datetime.now(UTC).strftime("%Y%m")


def fetch_page(dataset: Dataset, page: int) -> tuple[list[dict[str, Any]], int]:
    params = {
        "reportName": dataset.report,
        "columns": dataset.columns,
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
        except Exception as exc:  # noqa: BLE001 - 网络/限频/解析失败都要退避重试
            last_error = exc
            if attempt < RETRIES - 1:
                time.sleep(RETRY_BACKOFF[attempt])
    raise RuntimeError(f"{dataset.key} 第 {page} 页取数失败: {last_error}")


def _is_cn_code(value: object) -> bool:
    code = str(value or "").strip()
    return len(code) == 6 and code.isdigit()


def industry_rows(dataset: Dataset, rows: list[dict[str, Any]]) -> list[tuple[str, str, str, str, str, bool]]:
    out: list[tuple[str, str, str, str, str, bool]] = []
    for row in rows:
        code = str(row.get("SECURITY_CODE") or "").strip()
        if not _is_cn_code(code):
            continue
        industry = market_tags.industry_from_em2016(row.get("EM2016"))
        if industry:
            out.append((MARKET, code, industry, TAG_INDUSTRY, dataset.source, False))
    return out


def board_rows(dataset: Dataset, rows: list[dict[str, Any]]) -> list[tuple[str, str, str, str, str, bool]]:
    out: list[tuple[str, str, str, str, str, bool]] = []
    for row in rows:
        code = str(row.get("SECURITY_CODE") or "").strip()
        name = str(row.get("BOARD_NAME") or "").strip()
        if not _is_cn_code(code) or not name:
            continue
        precise = str(row.get("IS_PRECISE")).strip() == "1"
        tag_type = market_tags.classify_tag(name, str(row.get("BOARD_TYPE") or ""), precise)
        out.append((MARKET, code, name, tag_type, dataset.source, precise))
    return out


ROW_BUILDERS = {"industry": industry_rows, "boards": board_rows}


def sync_dataset(conn, dataset: Dataset, period: str, deadline: float, *, sleep=time.sleep) -> tuple[bool, str]:
    """返回 (是否完成, 说明)。未完成时进度已落库，下次从 next_page 继续。"""
    progress = market_tags.read_progress(conn, MARKET, period, dataset.key)
    if progress["finished"]:
        return True, f"{dataset.key}: 本月已完成"
    page = max(int(progress["next_page"]), 1)
    written = int(progress["rows_written"])
    build = ROW_BUILDERS[dataset.key]
    while True:
        if time.monotonic() > deadline:
            market_tags.write_progress(
                conn,
                MARKET,
                period,
                dataset.key,
                next_page=page,
                finished=False,
                rows_written=written,
                last_error="budget exhausted",
            )
            conn.commit()
            return False, f"{dataset.key}: 时间预算用完，停在 page={page}"
        try:
            rows, total = fetch_page(dataset, page)
        except RuntimeError as exc:
            market_tags.write_progress(
                conn,
                MARKET,
                period,
                dataset.key,
                next_page=page,
                finished=False,
                rows_written=written,
                last_error=str(exc),
            )
            conn.commit()
            return False, f"{dataset.key}: {exc}"
        tags = build(dataset, rows)
        if page == 1:
            # 换月整批重来；和本页写入同一个事务，失败不会把旧标签清空。
            market_tags.replace_scope(conn, MARKET, dataset.tag_types)
        written += market_tags.upsert_tags(conn, tags)
        done = not rows or len(rows) < PAGE_SIZE or (total and page * PAGE_SIZE >= total)
        market_tags.write_progress(
            conn,
            MARKET,
            period,
            dataset.key,
            next_page=page if done else page + 1,
            finished=done,
            rows_written=written,
        )
        conn.commit()
        print(f"[cn-tags] {dataset.key} page={page} rows={len(rows)} tags={len(tags)} total={total} done={done}")
        if done:
            return True, f"{dataset.key}: 本月完成，累计 {written} 条"
        page += 1
        sleep(PAGE_SLEEP)


def _apply_systemd_credential() -> None:
    """VPS 上由 systemd 解密 DSN；本地开发仍走 PG_DSN/PG_*。"""
    directory = os.environ.get("CREDENTIALS_DIRECTORY", "").strip()
    if not directory or os.environ.get("PG_DSN", "").strip():
        return
    path = Path(directory) / "wyckoff-tag.dsn"
    if path.is_file():
        os.environ["PG_DSN"] = path.read_text(encoding="utf-8").strip()


def main() -> int:
    _apply_systemd_credential()
    parser = argparse.ArgumentParser(description="同步 A 股行业/题材标签到 PostgreSQL")
    parser.add_argument("--budget-seconds", type=int, default=DEFAULT_BUDGET_SECONDS)
    parser.add_argument("--period", default="", help="覆盖月份，默认按 UTC 当月 YYYYMM")
    args = parser.parse_args()

    period = args.period.strip() or current_period()
    deadline = time.monotonic() + max(int(args.budget_seconds), 30)
    pending: list[str] = []
    with market_tags.connect() as conn:
        market_tags.ensure_schema(conn)
        conn.commit()
        for dataset in DATASETS:
            finished, note = sync_dataset(conn, dataset, period, deadline)
            print(f"[cn-tags] {note}")
            if not finished:
                pending.append(dataset.key)
    if pending:
        print(f"[cn-tags] 本月 {period} 未完成: {', '.join(pending)}（下次运行继续）")
        return EXIT_PENDING
    print(f"[cn-tags] 本月 {period} 全部数据集已完成")
    return 0


if __name__ == "__main__":
    sys.exit(main())
