"""Massive 美股专用表和统一的拆股复权口径。"""

from __future__ import annotations

from sqlalchemy import BigInteger, Boolean, CheckConstraint, Column, Date, DateTime, Float, Index, Integer, MetaData, String, Table

MARKET_READ_GRANTS = """
DO $grant$
DECLARE reader text;
BEGIN
    FOR reader IN SELECT DISTINCT grantee FROM information_schema.role_table_grants
        WHERE table_schema='public' AND table_name='stock_hist_cache'
          AND privilege_type='SELECT' AND grantee<>current_user
    LOOP
        IF reader='PUBLIC' THEN
            GRANT SELECT ON public.us_daily_bars TO PUBLIC;
        ELSE
            EXECUTE format('GRANT SELECT ON public.us_daily_bars TO %I', reader);
        END IF;
    END LOOP;
END $grant$;
"""

METADATA = MetaData()
BARS = Table(
    "us_daily_bars",
    METADATA,
    Column("symbol", String(32), primary_key=True),
    Column("date", Date, primary_key=True),
    *(Column(name, Float, nullable=False) for name in ("open", "high", "low", "close", "volume")),
    Column("vwap", Float),
    Column("trade_count", BigInteger),
    Column("timestamp_ms", BigInteger, nullable=False),
    Column("adjusted", Boolean, nullable=False),
    Column("source", String(16), nullable=False),
    Column("create_time", DateTime(timezone=True), nullable=False),
    Column("update_time", DateTime(timezone=True), nullable=False),
    CheckConstraint(
        "open>0 AND close>0 AND low>0 AND high>=open AND high>=close AND low<=open AND low<=close AND volume>=0", name="ck_us_daily_bars_ohlcv"
    ),
    CheckConstraint("adjusted AND source='massive'", name="ck_us_daily_bars_source"),
    schema="public",
)
Index("idx_us_daily_bars_date", BARS.c.date)
Index("idx_us_daily_bars_update_time", BARS.c.update_time, BARS.c.symbol, BARS.c.date)
IMPORTS = Table(
    "us_daily_imports",
    METADATA,
    Column("date", Date, primary_key=True),
    Column("status", String(16), nullable=False),
    Column("row_count", Integer, nullable=False),
    Column("invalid_count", Integer, nullable=False),
    Column("sha256", String(64), nullable=False),
    Column("update_time", DateTime(timezone=True), nullable=False),
    schema="public",
)
LIMITS = Table(
    "market_api_limits",
    METADATA,
    Column("bucket", String(64), primary_key=True),
    Column("next_time", DateTime(timezone=True), nullable=False),
    schema="public",
)
SPLITS = Table(
    "us_split_events",
    METADATA,
    Column("event_id", String(64), primary_key=True),
    Column("symbol", String(32), nullable=False),
    Column("execution_date", Date, nullable=False),
    Column("update_time", DateTime(timezone=True), nullable=False),
    schema="public",
)
