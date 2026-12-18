"""A 股行业与标签的读写：东财 F10 快照入库，漏斗按行业做 L3 共振。

行情库是采集器写入的公共 PG（`wcykoff1`），日线表没有行业/题材字段，Tushare 在
PG 模式又被 `get_pro()` 关掉，所以行业和题材单独维护一张标签表：

- `instrument_tags`：一行一个标签，`tag_type` 区分行业/申万行业/地域/概念/指数资金/风格/其它
- `tag_sync_progress`：按月记录抓取进度，被东财限频时第二天接着抓

标签分类里只有 `industry`（东财 EM2016 二级，单标签）会进策略；其余供展示和后续
研究用，分类靠显式关键词规则，落库时同时保留原始名称与 API 自带标记。
"""

from __future__ import annotations

import os
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import Any

import psycopg

TAG_INDUSTRY = "industry"
TAG_INDUSTRY_SW = "industry_sw"
TAG_REGION = "region"
TAG_CONCEPT = "concept"
TAG_INDEX_FUND = "index_fund"
TAG_STYLE = "style"
TAG_OTHER = "other"

# 东财 F10「所属板块」页面把非精确标的归到指数/资金、风格两组；接口本身不区分，
# 这里用固定关键词还原分组。命中不了的一律进 other，不丢数据。
INDEX_FUND_TOKENS = (
    "沪深",
    "中证",
    "上证",
    "深证",
    "深成",
    "创业板综",
    "创业成份",
    "HS300",
    "央视50",
    "茅指数",
    "宁组合",
    "MSCI",
    "富时",
    "标准普尔",
    "沪股通",
    "深股通",
    "融资融券",
    "重仓",
    "增仓",
    "减仓",
    "新进",
    "持股",
    "QFII",
    "社保",
    "保险",
    "私募",
    "信托",
    "券商金股",
    "北上",
    "养老金",
    "大基金",
    "指数",
)
STYLE_TOKENS = (
    "盘股",
    "盘成长",
    "盘价值",
    "成长",
    "价值股",
    "红利",
    "权重",
    "龙头",
    "趋势",
    "热股",
    "题材",
    "风格",
    "百元股",
    "破净",
    "破发",
    "超跌",
    "微利",
    "股东户数",
    "股权分散",
    "股权集中",
    "反转",
    "市净率",
    "市盈率",
)

SCHEMA_SQL = (
    """
    CREATE TABLE IF NOT EXISTS public.instrument_tags (
        market text NOT NULL,
        symbol text NOT NULL,
        tag_name text NOT NULL,
        tag_type text NOT NULL,
        source text NOT NULL,
        is_precise boolean,
        updated_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (market, symbol, tag_type, tag_name)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_instrument_tags_type ON public.instrument_tags (market, tag_type)",
    # 反查「哪些股票属于某个题材」和按题材分桶计数都走这条覆盖索引：单标签查询 17ms → 0.15ms。
    "CREATE INDEX IF NOT EXISTS idx_instrument_tags_name "
    "ON public.instrument_tags (market, tag_type, tag_name, symbol)",
    """
    CREATE TABLE IF NOT EXISTS public.tag_sync_progress (
        market text NOT NULL,
        period text NOT NULL,
        dataset text NOT NULL,
        next_page integer NOT NULL DEFAULT 1,
        finished boolean NOT NULL DEFAULT false,
        rows_written bigint NOT NULL DEFAULT 0,
        last_error text,
        updated_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (market, period, dataset)
    )
    """,
)


def classify_tag(name: str, board_type: str, is_precise: bool) -> str:
    """把一条东财板块记录归到策略/展示用的类别。"""
    clean = str(name or "").strip()
    kind = str(board_type or "").strip()
    if kind == "行业":
        return TAG_INDUSTRY_SW
    if kind == "板块":
        return TAG_REGION
    if is_precise:
        return TAG_CONCEPT
    if any(token in clean for token in INDEX_FUND_TOKENS):
        return TAG_INDEX_FUND
    if any(token in clean for token in STYLE_TOKENS):
        return TAG_STYLE
    return TAG_OTHER


def industry_from_em2016(value: object) -> str:
    """东财三级行业取二级（'食品饮料-饮料-白酒' → '饮料'），缺失时退回一级。"""
    parts = [part.strip() for part in str(value or "").split("-") if part.strip()]
    if len(parts) >= 2:
        return parts[1]
    return parts[0] if parts else ""


def resolve_dsn() -> str:
    """与采集器共用一套连接约定：优先 PG_DSN，其次 PG_*，最后行情库 DSN。"""
    direct = str(os.getenv("PG_DSN", "") or "").strip()
    if direct:
        return direct
    host = str(os.getenv("PG_HOST", "") or "").strip()
    if host:
        parts = {
            "host": host,
            "port": str(os.getenv("PG_PORT", "5432") or "5432").strip(),
            "dbname": str(os.getenv("PG_DATABASE", "") or "").strip(),
            "user": str(os.getenv("PG_USER", "") or "").strip(),
            "password": str(os.getenv("PG_PASSWORD", "") or "").strip(),
            "sslmode": str(os.getenv("PG_SSLMODE", "disable") or "disable").strip(),
        }
        if not all(parts.values()):
            raise RuntimeError("PG_HOST/PORT/DATABASE/USER/PASSWORD 未配齐")
        return " ".join(f"{key}={value}" for key, value in parts.items())
    dsn = str(os.getenv("WYCKOFF_MARKET_DSN", "") or "").strip()
    if dsn:
        return dsn
    raise RuntimeError("未配置 PG_DSN / PG_* / WYCKOFF_MARKET_DSN，无法写标签库")


@contextmanager
def connect() -> Iterator[psycopg.Connection]:
    with psycopg.connect(resolve_dsn(), connect_timeout=10) as conn:
        yield conn


def ensure_schema(conn: psycopg.Connection) -> None:
    """建表与授权；已由运维预建、或账号没 DDL 权限时静默跳过，交给调用方报错。"""
    for statement in SCHEMA_SQL:
        try:
            conn.execute(statement)
            conn.commit()
        except psycopg.Error:
            conn.rollback()
    # 漏斗用只读账号读行业，建表后顺手补授权；没权限时交给运维手动授。
    try:
        conn.execute("GRANT SELECT ON public.instrument_tags TO wyckoff_market_reader")
        conn.commit()
    except psycopg.Error:
        conn.rollback()


def upsert_tags(conn: psycopg.Connection, rows: Sequence[tuple[str, str, str, str, str, bool]]) -> int:
    """COPY 到临时表再 ON CONFLICT，避免逐行往返；同批重复键先按主键去重。"""
    unique = list(dict.fromkeys(rows))
    if not unique:
        return 0
    with conn.cursor() as cur:
        cur.execute("CREATE TEMP TABLE _tags_stage (LIKE public.instrument_tags INCLUDING DEFAULTS) ON COMMIT DROP")
        with cur.copy("COPY _tags_stage (market, symbol, tag_name, tag_type, source, is_precise) FROM STDIN") as copy:
            for row in unique:
                copy.write_row(row)
        cur.execute(
            """
            INSERT INTO public.instrument_tags (market, symbol, tag_name, tag_type, source, is_precise, updated_at)
            SELECT market, symbol, tag_name, tag_type, source, is_precise, now() FROM _tags_stage
            ON CONFLICT (market, symbol, tag_type, tag_name)
            DO UPDATE SET source = EXCLUDED.source, is_precise = EXCLUDED.is_precise, updated_at = now()
            """
        )
    return len(unique)


def replace_scope(conn: psycopg.Connection, market: str, tag_types: Sequence[str]) -> None:
    """换月后整批重来：先清掉上次的同类标签，再按页写入。"""
    if not tag_types:
        return
    conn.execute(
        "DELETE FROM public.instrument_tags WHERE market = %s AND tag_type = ANY(%s)",
        (market, list(tag_types)),
    )


def read_progress(conn: psycopg.Connection, market: str, period: str, dataset: str) -> dict[str, Any]:
    row = conn.execute(
        "SELECT next_page, finished, rows_written FROM public.tag_sync_progress "
        "WHERE market = %s AND period = %s AND dataset = %s",
        (market, period, dataset),
    ).fetchone()
    if row is None:
        return {"next_page": 1, "finished": False, "rows_written": 0}
    return {"next_page": int(row[0]), "finished": bool(row[1]), "rows_written": int(row[2])}


def write_progress(
    conn: psycopg.Connection,
    market: str,
    period: str,
    dataset: str,
    *,
    next_page: int,
    finished: bool,
    rows_written: int,
    last_error: str = "",
) -> None:
    conn.execute(
        """
        INSERT INTO public.tag_sync_progress
            (market, period, dataset, next_page, finished, rows_written, last_error, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, now())
        ON CONFLICT (market, period, dataset) DO UPDATE SET
            next_page = EXCLUDED.next_page,
            finished = EXCLUDED.finished,
            rows_written = EXCLUDED.rows_written,
            last_error = EXCLUDED.last_error,
            updated_at = now()
        """,
        (market, period, dataset, next_page, finished, rows_written, last_error[:400] or None),
    )


def load_industry_map(market: str = "cn") -> dict[str, str]:
    """漏斗用：只取单标签行业。表不存在或没数据时返回空表，让 L3 退化直通。"""
    from integrations import market_pg

    if not market_pg.enabled():
        return {}
    try:
        with market_pg.snapshot() as conn:
            rows = conn.execute(
                "SELECT symbol, tag_name FROM public.instrument_tags WHERE market = %s AND tag_type = %s",
                (market, TAG_INDUSTRY),
            ).fetchall()
    except (RuntimeError, psycopg.Error):
        return {}
    return {str(symbol): str(name) for symbol, name in rows if symbol and name}
