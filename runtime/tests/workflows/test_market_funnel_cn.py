from __future__ import annotations

from datetime import date, datetime

import pytest

import workflows.market_funnel_pg as market_pg_job
from core.market_funnel_config import funnel_config_for_market
from tools.market_universe_meta import load_symbol_name_map
from workflows.market_funnel_pg import _revision
from workflows.market_funnel_runtime import MARKET_SPECS, runtime_config_from_env


class _FakeConn:
    def __init__(self, row: tuple[object, object]) -> None:
        self.row = row
        self.sql = ""

    def execute(self, sql: str, params=None):  # noqa: ANN001
        self.sql = sql
        return self

    def fetchone(self) -> tuple[object, object]:
        return self.row


def test_cn_market_spec_uses_a_share_benchmarks_and_price_floor():
    runtime = runtime_config_from_env("cn", None)

    assert "cn" in MARKET_SPECS
    assert runtime.spec.label == "A股"
    assert runtime.benchmark_symbols == ("000300.SH", "000001.SH")
    assert runtime.min_quote_price == 2.0


def test_cn_funnel_config_restores_main_board_gates():
    cfg = funnel_config_for_market("cn")

    # 港美股把这几项关掉/清零了；A 股必须回到生产口径，否则北交所、ST、低价股全被放进来。
    assert cfg.require_cn_main_or_chinext is True
    assert cfg.min_market_cap_yi == 25.0
    assert cfg.min_avg_amount_wan == 4000.0
    assert cfg.l1_min_close_price == 2.0


def test_revision_dispatch_reads_cn_bars_for_cn_market():
    conn = _FakeConn((date(2026, 12, 18), datetime(2026, 12, 18, 13, 57, 29)))

    assert _revision(conn, "cn", date(2026, 12, 31)) == "2026-12-18/2026-12-18T13:57:29"
    assert "stock_hist_cache" in conn.sql


def test_revision_dispatch_reads_us_bars_for_us_market():
    conn = _FakeConn((date(2026, 12, 17), datetime(2026, 12, 18, 2, 5, 0)))

    assert _revision(conn, "us", date(2026, 12, 31)) == "2026-12-17/2026-12-18T02:05:00"
    assert "us_daily_bars" in conn.sql


def test_screen_due_compares_the_market_specific_revision(tmp_path, monkeypatch):
    report = tmp_path / "cn_result.json"
    report.write_text('{"fetch_stats": {"cn_revision": "stale"}}', encoding="utf-8")
    monkeypatch.setattr(market_pg_job, "_revision", lambda conn, market, end: f"{market}-new")
    conn = _FakeConn((date(2026, 12, 18), datetime(2026, 12, 18)))

    class _Ctx:
        def __enter__(self):
            return conn

        def __exit__(self, *exc):
            return False

    monkeypatch.setattr(market_pg_job.market_pg, "snapshot", lambda: _Ctx())

    assert market_pg_job.screen_due(report, "cn") is True
    report.write_text('{"fetch_stats": {"cn_revision": "cn-new"}}', encoding="utf-8")
    assert market_pg_job.screen_due(report, "cn") is False


def test_cn_symbol_name_map_reads_the_collector_cache():
    names = load_symbol_name_map(("cn",))

    assert names.get("000001") == "平安银行"


def test_cn_universe_requires_postgres_when_pool_file_is_missing(monkeypatch):
    monkeypatch.setattr(market_pg_job.market_pg, "enabled", lambda: False)

    with pytest.raises(FileNotFoundError):
        from workflows.market_funnel_job import _market_universe

        _market_universe(runtime_config_from_env("cn", None))


def test_sector_map_for_cn_merges_the_monthly_snapshot(tmp_path, monkeypatch):
    import workflows.market_funnel_job as market_job

    snapshot = tmp_path / "cn_sector_map.json"
    snapshot.write_text(
        '{"sectors": {"600519": "白酒Ⅱ", "000001": "银行"}}',
        encoding="utf-8",
    )
    monkeypatch.setattr(market_job, "load_cn_sector_map", lambda: {"600519": "白酒Ⅱ", "000001": "银行"})

    ranked = [{"symbol": "600519", "sector": "饮料制造"}, {"symbol": "300750"}]
    merged = market_job._sector_map_for_market(runtime_config_from_env("cn", None), ranked)

    # 报价行自带的行业覆盖快照，快照补齐其余标的。
    assert merged == {"600519": "饮料制造", "000001": "银行"}


def test_sector_map_for_us_ignores_the_cn_snapshot(monkeypatch):
    import workflows.market_funnel_job as market_job

    def boom():
        raise AssertionError("美股不应读 A 股行业快照")

    monkeypatch.setattr(market_job, "load_cn_sector_map", boom)
    ranked = [{"symbol": "AAPL.US", "sector": "Technology"}]

    assert market_job._sector_map_for_market(runtime_config_from_env("us", None), ranked) == {"AAPL.US": "Technology"}


def test_sector_map_for_cn_degrades_when_snapshot_missing(monkeypatch):
    import workflows.market_funnel_job as market_job

    monkeypatch.setattr(market_job, "load_cn_sector_map", lambda: {})

    assert market_job._sector_map_for_market(runtime_config_from_env("cn", None), [{"symbol": "600519"}]) == {}


def test_load_cn_sector_map_reads_the_monthly_snapshot(tmp_path, monkeypatch):
    import tools.market_universe_meta as meta

    snapshot = tmp_path / "cn_sector_map.json"
    snapshot.write_text('{"sectors": {"600519": "白酒Ⅱ", "000001": " "}}', encoding="utf-8")
    monkeypatch.setattr(meta, "runtime_resource", lambda _relative: snapshot)

    assert meta.load_cn_sector_map() == {"600519": "白酒Ⅱ"}
