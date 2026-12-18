"""工作台和历史缓存接口读取美股专表，统一按 Massive 拆股复权分析。"""

from __future__ import annotations

from datetime import date
from contextlib import contextmanager
from collections.abc import Iterator

import pandas as pd
import psycopg
from sqlalchemy import create_engine, select
from sqlalchemy.engine import Connection

from integrations.massive_store import BARS
from integrations.postgres_base import get_postgres_dsn


def canonical_symbol(symbol: str) -> str:
    """兼容旧 US:、基准前缀以及 Yahoo 的类别股连接符。"""
    value = symbol.removeprefix("INDEX:US:").removeprefix("US:").strip().upper()
    return value.replace("-", ".")


def is_us_key(symbol: str) -> bool:
    """识别旧接口传入的明确美股键。"""
    return symbol.startswith(("US:", "INDEX:US:"))


@contextmanager
def read_connection() -> Iterator[Connection]:
    """复用当前 PG 设置，以只读连接查询新表。"""
    engine = create_engine(
        "postgresql+psycopg://",
        hide_parameters=True,
        creator=lambda: psycopg.connect(
            get_postgres_dsn(), connect_timeout=15, options="-c timezone=Asia/Shanghai -c default_transaction_read_only=on -c statement_timeout=60000"
        ),
    )
    try:
        with engine.connect() as conn:
            yield conn
    finally:
        engine.dispose()


def load_history(symbol: str, start: date, end: date) -> pd.DataFrame:
    """读取美股 OHLCV 和扩充字段，指标始终从同一拆股复权序列计算。"""
    query = select(BARS).where(BARS.c.symbol == canonical_symbol(symbol), BARS.c.date.between(start, end)).order_by(BARS.c.date)
    with read_connection() as conn:
        rows = conn.execute(query).mappings().all()
    if not rows:
        return pd.DataFrame()
    result = pd.DataFrame(rows)
    result["pct_chg"] = result["close"].pct_change(fill_method=None) * 100
    result["amplitude"] = (result["high"] - result["low"]) / result["close"].shift(1) * 100
    result["amount"] = None
    result["turnover_rate"] = None
    result["date"] = result["date"].astype(str)
    result.attrs["source"] = "massive_split_adjusted"
    return result
