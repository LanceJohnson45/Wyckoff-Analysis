from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
from datetime import date
from pathlib import Path

import psycopg
import pytest

from agents.market_tools import get_market_overview
from integrations import market_pg
from integrations.data_source import fetch_stock_hist
from integrations.index_data_source import fetch_index_hist
from integrations.stock_hist_repository import get_stock_hist
from workflows.market_funnel_job import run_market_funnel
from workflows.market_funnel_pg import fetch_pg_inputs, refresh_us_screen, us_screen_due
from workflows.market_funnel_runtime import runtime_config_from_env


def _initialize_market_data(conn: psycopg.Connection) -> None:
    """在独立测试库建立两市分表样本。"""
    conn.execute("""CREATE TABLE public.stock_hist_cache (
        symbol text, adjust text, date date, open float, high float, low float, close float,
        volume float, amount float, pct_chg float, turnover_rate float, amplitude float,
        PRIMARY KEY (symbol, adjust, date))""")
    conn.execute("""INSERT INTO public.stock_hist_cache
        SELECT s, 'qfq', date '2026-12-16' + i, 10, 12, 9, 10 + i%2, 80000, NULL
        FROM unnest(ARRAY['000001','INDEX:CN:000300']) s,
        generate_series(-330, 1) i""")
    conn.execute("""CREATE TABLE public.us_daily_bars (
        symbol text, date date, open float, high float, low float, close float, volume float, vwap float,
        update_time timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (symbol,date))""")
    conn.execute("""INSERT INTO public.us_daily_bars
        SELECT s, date '2026-12-16' + i, 10, 12, 9, 10 + i%2, 80000.25, 10.5
        FROM unnest(ARRAY['BRK.B','SPY']) s, generate_series(-330,1) i""")
    conn.execute("""INSERT INTO public.us_daily_bars VALUES
        ('OLD','2026-12-15',10,11,9,10,50000),
        ('BAD','2026-12-15',10,11,9,10,50000),
        ('BAD','2026-12-16',10,8,9,10,50000),
        ('NEW','2026-12-16',10,11,9,10,50000)""")


@pytest.fixture(scope="module")
def isolated_pg():
    supplied = os.getenv("MASSIVE_RUNTIME_TEST_DSN")
    if supplied:
        with psycopg.connect(supplied) as conn:
            if not conn.info.dbname.endswith("_test"):
                raise ValueError("仅允许独立的 _test 数据库")
            _initialize_market_data(conn)
        yield supplied
        return
    initdb = shutil.which("initdb")
    if not initdb:
        pytest.skip("需要 PostgreSQL 本地测试二进制")
    pg_ctl = Path(initdb).with_name("pg_ctl")
    with tempfile.TemporaryDirectory(dir="/tmp") as root:
        data = Path(root) / "pg"
        subprocess.run([initdb, "-D", data, "-A", "trust", "--no-sync", "-U", "tester"], check=True)
        subprocess.run([pg_ctl, "-D", data, "-l", data / "pg.log", "-o", f"-h '' -k {root}", "-w", "start"], check=True)
        try:
            dsn = f"host={root} user=tester dbname=postgres"
            with psycopg.connect(dsn) as conn:
                _initialize_market_data(conn)
            yield dsn
        finally:
            subprocess.run([pg_ctl, "-D", data, "-m", "immediate", "-w", "stop"], check=True)


def test_personal_schema_owner_only(isolated_pg):
    from uuid import uuid4

    from scripts.personal_schema import personal_schema

    owner, other = uuid4(), uuid4()
    with psycopg.connect(isolated_pg, autocommit=True) as conn:
        conn.execute("CREATE ROLE wstock_personal NOLOGIN")
        conn.execute("CREATE SCHEMA auth; CREATE SCHEMA personal; GRANT USAGE ON SCHEMA personal TO wstock_personal")
        conn.execute("CREATE TABLE auth.users (id uuid PRIMARY KEY, created_at timestamptz)")
        conn.execute("INSERT INTO auth.users (id) VALUES (%s), (%s)", (owner, other))
        conn.execute(personal_schema(owner))
        conn.execute(personal_schema(owner))
        conn.execute("SET ROLE wstock_personal")
        for subject, expected in ((owner, 1), (other, 0)):
            conn.execute(
                "SELECT set_config('request.jwt.claims', json_build_object('sub', %s::uuid)::text, false)", (subject,)
            )
            for table in ("user_settings", "planet_members", "portfolios"):
                assert conn.execute(f"SELECT count(*) FROM personal.{table}").fetchone() == (expected,)
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                conn.execute("INSERT INTO personal.portfolios VALUES (%s)", (f"USER_LIVE:{other}",))


@pytest.fixture
def pg(monkeypatch, isolated_pg):
    monkeypatch.setenv("WYCKOFF_MARKET_DSN", isolated_pg)
    monkeypatch.setenv("END_CALENDAR_DAY", "2026-12-16")


def test_pg_default_fails_closed(monkeypatch):
    monkeypatch.delenv("WYCKOFF_MARKET_SOURCE", raising=False)
    monkeypatch.setenv("TICKFLOW_API_KEY", "fake")
    with pytest.raises(RuntimeError, match="WYCKOFF_MARKET_DSN"):
        fetch_stock_hist("AAPL.US", "20261201", "20261216")
    monkeypatch.setenv("WYCKOFF_MARKET_DSN", "invalid_option=hidden")
    with pytest.raises(RuntimeError, match="行情库只读查询失败") as exc:
        fetch_stock_hist("AAPL.US", "20261201", "20261216")
    assert "hidden" not in str(exc.value)
    assert market_pg.cache_key("00700.HK") == "HK:0700.HK"
    assert market_pg.cache_key("BRK.B.US") == "US:BRK-B"
    assert market_pg.cache_key("000001.SH") == "INDEX:CN:000001"
    assert market_pg.cache_key("000001.SZ") == "000001"
    with pytest.raises(ValueError, match="前复权"):
        fetch_stock_hist("000001", "20261201", "20261216", adjust="hfq")


def test_snapshot_is_read_only_and_sorted(pg):
    with market_pg.snapshot() as conn:
        assert conn.execute("SHOW transaction_read_only").fetchone()[0] == "on"
        assert conn.execute("SHOW transaction_isolation").fetchone()[0] == "repeatable read"
        rows = market_pg.histories(conn, ["US:BRK-B", "US:BAD"], date.min, date(2026, 12, 16), 2)
        assert set(rows) == {"US:BRK-B"}
        assert rows["US:BRK-B"].amount.iloc[-1] == pytest.approx(80000.25 * 10.5)
        assert rows["US:BRK-B"].date.tolist() == ["2026-12-15", "2026-12-16"]
    result = get_stock_hist("BRK.B.US", "20261215", "20261216")
    assert result.attrs["source"] == "postgresql"
    assert result["涨跌幅"].iloc[-1] == pytest.approx((10 / 9 - 1) * 100)
    with pytest.raises(RuntimeError, match="INDEX:CN:000001"):
        fetch_index_hist("000001", "20261215", "20261216")
    assert set(get_market_overview("20261216")["indices"]) == {"沪深300"}


def test_funnel_uses_one_day_and_reports_missing(pg, tmp_path, monkeypatch):
    symbols = tmp_path / "symbols.txt"
    symbols.write_text("BRK.B.US OLD.US BAD.US NEW.US ABSENT.US")
    monkeypatch.setenv("MARKET_FUNNEL_US_SYMBOL_FILE", str(symbols))
    monkeypatch.setenv("MARKET_FUNNEL_QUOTE_BATCH_SIZE", "2")
    monkeypatch.setattr("workflows.market_funnel_job.write_tracking_candidates_if_enabled", lambda *_: None)
    monkeypatch.setattr("workflows.market_funnel_job.send_market_funnel_notification", lambda *_: None)
    result = run_market_funnel("us", output=str(tmp_path / "us_result.json"))
    assert result["quote_count"] == 2 and result["fetched_count"] == 1
    assert result["metrics"]["benchmark_symbol"] == "SPY.US"
    stats = result["fetch_stats"]
    assert stats["as_of"] == "2026-12-16" and stats["missing_quotes"] == 3
    assert stats["estimated_amount"] == 1 and stats["failed"] == 1
    report = tmp_path / "us_result.json"
    assert us_screen_due(tmp_path / "missing.json")
    assert not us_screen_due(report)
    with psycopg.connect(os.environ["WYCKOFF_MARKET_DSN"]) as conn:
        conn.execute("UPDATE public.us_daily_bars SET update_time = now() WHERE symbol='BRK.B' AND date='2026-12-15'")
    assert us_screen_due(report)
    original = report.read_bytes()
    refresh_us_screen(tmp_path)
    assert not us_screen_due(report)
    assert (tmp_path / "us-2026-12-16.json").read_bytes() == original
    before = report.read_bytes()
    monkeypatch.setattr("workflows.market_funnel_job.run_market_funnel", lambda *a, **kw: {"ok": False})
    refresh_us_screen(tmp_path)
    monkeypatch.setenv("END_CALENDAR_DAY", "2026-12-17")
    with pytest.raises(RuntimeError, match="保留原报告"):
        refresh_us_screen(tmp_path)
    assert report.read_bytes() == before
    assert us_screen_due(report)
    monkeypatch.setenv("END_CALENDAR_DAY", "2026-12-16")
    assert "2026-12-16 收盘行情" in (tmp_path / "us_report.md").read_text()
    runtime = runtime_config_from_env("us", None)
    with pytest.raises(RuntimeError, match="缺少"):
        fetch_pg_inputs(["ABSENT.US"], runtime)
    with pytest.raises(RuntimeError, match="行情不足"):
        fetch_pg_inputs(["NEW.US"], runtime)
