"""上市边界、日线覆盖和人工审核的行为回归。"""

from datetime import date, timedelta
import json
from pathlib import Path

import pandas as pd
import pytest

from integrations.fetch_a_share_csv import TradingWindow
from integrations.market_data_policy import BeforeListingRange, exclusion_applies, load_security_overrides
from integrations.market_data_review import write_review
from scripts import funnel_prewarm as prewarm


@pytest.fixture
def maintenance(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, inline_prewarm) -> dict:
    """【正常值】隔离行情I/O，真实执行缺口处理、主入口和文件写出。"""
    monkeypatch.setenv("PG_ENABLED", "0")
    dates = list(pd.bdate_range("2026-03-02", "2026-10-15").date)
    cache: dict[str, list[date]] = {}
    requests = []
    monkeypatch.setattr(prewarm, "_PREWARM_RUN_STATE_PATH", tmp_path / "state.json")
    monkeypatch.setattr(prewarm, "fetch_cn_suspensions", lambda target: {})
    monkeypatch.setattr(prewarm, "fetch_cn_listing_dates", lambda exchange: {}, raising=False)
    monkeypatch.setattr(prewarm, "_RECENT_GAP_MAX_AGE_DAYS", 0)
    monkeypatch.setattr(prewarm, "_job_end_calendar_day", lambda: dates[-1])
    monkeypatch.setattr(prewarm, "_resolve_trading_window", lambda **kwargs: TradingWindow(dates[0], kwargs["end_calendar_day"]))
    monkeypatch.setattr(prewarm, "_resolve_us_window", lambda **kwargs: TradingWindow(dates[0], kwargs["end_calendar_day"]))
    monkeypatch.setattr(prewarm, "_expected_trade_dates", lambda window, market: [d for d in dates if d <= window.end_trade_date])
    monkeypatch.setattr(prewarm, "load_cached_dates", lambda symbol, *args, **kwargs: cache.get(symbol, []).copy())
    monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)

    def fetch(*, symbol: str, market: str, start: date, end: date, **kwargs: object) -> pd.DataFrame:
        requests.append((symbol, start, end))
        return pd.DataFrame({"date": [str(d) for d in dates if start <= d <= end], "open": 10, "high": 11, "low": 9, "close": 10, "volume": 1000})

    def write(*, symbol: str, df: pd.DataFrame, **kwargs: object) -> bool:
        cache.setdefault(symbol, []).extend(pd.to_datetime(df["date"]).dt.date)
        return True

    monkeypatch.setattr(prewarm, "fetch_stock_hist", fetch)
    monkeypatch.setattr(prewarm, "upsert_cache_data", write)
    return {"dates": dates, "cache": cache, "requests": requests, "fetch": fetch, "path": tmp_path}


def test_normal_known_ipo_does_not_request_prelisting_data(maintenance: dict) -> None:
    """【正常值】001237不足320根是新上市，不请求上市前区间且近期补齐。"""
    ipo = date(2026, 5, 22)
    maintenance["cache"]["001237"] = [d for d in maintenance["dates"] if ipo <= d <= date(2026, 10, 8)]

    result = prewarm._prefetch_one("001237", "cn", 320, listing_date=ipo)

    assert result[1] == "gap_repaired"
    assert all(start >= ipo for _, start, _ in maintenance["requests"])
    assert result[8]["latest_date"] == "2026-10-15"
    assert result[8]["listing_date"] == "2026-05-22"


def test_normal_main_suspension_preserves_history_and_rechecks_resumption(maintenance: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """【正常值】已确认当天停牌不补造K线，取消停牌证据后必须恢复拉取。"""
    history = maintenance["dates"][:-2]
    maintenance["cache"]["601326"] = history.copy()
    evidence = "https://data.eastmoney.com/tfpxx/ (query_date=2026-10-15)"
    monkeypatch.setattr(prewarm, "fetch_cn_suspensions", lambda target: {"601326": prewarm.SuspensionPeriod(date(2026, 10, 14), evidence)})
    monkeypatch.setattr("sys.argv", ["prewarm", "--market", "cn", "--symbols", "601326", "--review-dir", str(maintenance["path"])])

    assert prewarm.main() == 0
    coverage = pd.read_csv(maintenance["path"] / "prewarm_cn_2026-10-15_coverage.csv", dtype=str)
    assert coverage.iloc[0]["status"] == "suspended"
    assert coverage.iloc[0]["evidence"] == evidence
    assert maintenance["cache"]["601326"] == history
    assert not maintenance["requests"]

    monkeypatch.setattr(prewarm, "fetch_cn_suspensions", lambda target: {})
    assert prewarm.main() == 0
    assert maintenance["cache"]["601326"] == maintenance["dates"]
    assert maintenance["requests"] == [("601326", date(2026, 10, 14), date(2026, 10, 15))]


def test_resumption_keeps_only_previously_verified_suspension(maintenance: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """复牌后上游可能丢弃上一段停牌，不能因此要求补造停牌日或漏查复牌日。"""
    days = maintenance["dates"]
    code = "600999"
    maintenance["cache"][code] = days[:-3]
    monkeypatch.setattr("sys.argv", ["prewarm", "--market", "cn", "--symbols", code, "--review-dir", str(maintenance["path"])])
    monkeypatch.setattr(prewarm, "_job_end_calendar_day", lambda: days[-2])
    monkeypatch.setattr(prewarm, "fetch_cn_suspensions", lambda target: {
        code: prewarm.SuspensionPeriod(days[-3], "https://data.eastmoney.com/tfpxx/")})
    assert prewarm.main() == 0
    monkeypatch.setattr(prewarm, "_job_end_calendar_day", lambda: days[-1])
    monkeypatch.setattr(prewarm, "fetch_cn_suspensions", lambda target: {})
    assert prewarm.main() == 0
    assert maintenance["requests"] == [(code, days[-1], days[-1])]


def test_error_suspension_lookup_failure_does_not_hide_missing_bars(maintenance: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """【异常值】停牌证据接口失败时，缺失当天日线仍报错。"""
    def fail(*args: object, **kwargs: object) -> None:
        raise RuntimeError("network unavailable")

    maintenance["cache"]["601326"] = maintenance["dates"][:-1]
    monkeypatch.setattr(prewarm, "fetch_cn_suspensions", fail)
    monkeypatch.setattr(prewarm, "fetch_stock_hist", fail)
    monkeypatch.setattr("sys.argv", ["prewarm", "--market", "cn", "--symbols", "601326", "--review-dir", str(maintenance["path"])])

    assert prewarm.main() == 2


def test_boundary_suspension_evidence_rejects_intraday_and_resumed_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    """【边界值】只认目标日全天停牌；不放行盘中停牌、已复牌和未来停牌。"""
    import akshare as ak
    from integrations.market_data_policy import fetch_cn_suspensions

    common = {"停牌时间": "2026-10-14", "停牌截止时间": None, "预计复牌时间": None, "停牌期限": "连续停牌"}
    rows = [dict(common, 代码="601326"), dict(common, 代码="000001", 停牌期限="盘中停牌"),
            dict(common, 代码="000002", 预计复牌时间="2026-10-15"), dict(common, 代码="000003", 停牌时间="2026-10-16"),
            dict(common, 代码="000005", 停牌截止时间="2026-10-14"),
            dict(common, 代码="300237", 停牌时间="2026-10-15", 停牌期限="停牌一天", 预计复牌时间="2026-10-16")]
    monkeypatch.setattr(ak, "stock_tfp_em", lambda **kwargs: pd.DataFrame(rows))

    periods = fetch_cn_suspensions(date(2026, 10, 15))
    assert set(periods) == {"601326", "300237"}
    assert periods["601326"].first_day == date(2026, 10, 14)


@pytest.mark.parametrize("market,symbol", [("cn", "001257"), ("us", "NEWIPO")], ids=["cn-ipo", "us-ipo"])
def test_normal_provider_listing_boundary_is_not_delisting(maintenance: dict, monkeypatch: pytest.MonkeyPatch, market: str, symbol: str) -> None:
    """【正常值】供应商确认上市边界时保留股票，先更新近期再排除上市前空档。"""
    ipo = date(2026, 3, 31)
    key = symbol if market == "cn" else f"US:{symbol}"
    maintenance["cache"][key] = [d for d in maintenance["dates"] if ipo <= d <= date(2026, 10, 8)]
    order = []

    def fetch(**kwargs: object) -> pd.DataFrame:
        order.append(kwargs["end"])
        if kwargs["end"] < ipo:
            raise BeforeListingRange(ipo)
        return maintenance["fetch"](**kwargs)

    monkeypatch.setattr(prewarm, "fetch_stock_hist", fetch)
    result = prewarm._prefetch_one(symbol, market, 320)

    assert result[1] == "gap_repaired"
    assert order[0] == date(2026, 10, 15)
    assert result[8]["latest_date"] == "2026-10-15"
    assert result[8]["listing_date"] == str(ipo)
    assert not result[8]["errors"]


def test_error_old_gap_failure_keeps_latest_repair_and_requires_review(maintenance: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """【异常值】未知旧空档不擅自当上市前，近期仍更新，但任务保留失败供审核。"""
    maintenance["cache"]["001257"] = [d for d in maintenance["dates"] if date(2026, 3, 31) <= d <= date(2026, 10, 8)]

    def fetch(**kwargs: object) -> pd.DataFrame:
        if kwargs["end"] < date(2026, 3, 31):
            raise RuntimeError("possibly delisted; no timezone found")
        return maintenance["fetch"](**kwargs)

    monkeypatch.setattr(prewarm, "fetch_stock_hist", fetch)
    result = prewarm._prefetch_one("001257", "cn", 320)

    assert result[1] == "gap_partial"
    assert result[8]["latest_date"] == "2026-10-15"
    assert result[8]["listing_date"] == ""
    assert "possibly delisted" in result[8]["errors"][0]


@pytest.mark.parametrize("missing_recent", [False, True], ids=["recent-complete", "recent-gap"])
def test_boundary_short_cache_repairs_only_configured_recent_window(maintenance: dict, monkeypatch: pytest.MonkeyPatch, missing_recent: bool) -> None:
    """【边界值】短缓存同样按45天策略补数，近期缺口必须修复、旧缺口不请求。"""
    cutoff = date(2026, 10, 15) - timedelta(days=45)
    cached = [d for d in maintenance["dates"] if d >= cutoff]
    maintenance["cache"]["920011"] = cached[:-1] if missing_recent else cached.copy()
    monkeypatch.setattr(prewarm, "_RECENT_GAP_MAX_AGE_DAYS", 45)

    def fetch(**kwargs: object) -> pd.DataFrame:
        if kwargs["start"] < cutoff:
            raise RuntimeError("不应请求策略窗口以外的旧区间")
        return maintenance["fetch"](**kwargs)

    monkeypatch.setattr(prewarm, "fetch_stock_hist", fetch)
    result = prewarm._prefetch_one("920011", "cn", 320)

    assert result[1] == ("gap_repaired" if missing_recent else "cache_ready")
    assert not result[8]["errors"]
    assert maintenance["cache"]["920011"] == cached
    assert all(start >= cutoff for _, start, _ in maintenance["requests"])


def test_normal_cold_start_uses_explicit_provider_listing_metadata(maintenance: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """【正常值】新股首次完整拉取按元数据截断预期交易日，不补造上市前K线。"""
    ipo = date(2026, 5, 22)

    def fetch(**kwargs: object) -> pd.DataFrame:
        frame = maintenance["fetch"](**kwargs)
        frame = frame.loc[frame["date"] >= str(ipo)].copy()
        frame.attrs["listing_date"] = str(ipo)
        return frame

    monkeypatch.setattr(prewarm, "fetch_stock_hist", fetch)
    result = prewarm._prefetch_one("001237", "cn", 320)

    assert result[1] == "gap_repaired"
    assert min(maintenance["cache"]["001237"]) == ipo
    assert result[4] == len([d for d in maintenance["dates"] if d >= ipo])


@pytest.mark.parametrize("symbol,exchange", [("920296", "bj"), ("301569", "sz")], ids=["bse-ipo", "sz-ipo"])
def test_normal_main_uses_official_listing_dates_on_cold_start(maintenance: dict, monkeypatch: pytest.MonkeyPatch, symbol: str, exchange: str) -> None:
    """【正常值】首次维护新股先读交易所上市日期，成功保存日期与来源证据。"""
    ipo = date(2026, 10, 15)
    evidence = "https://www.bse.cn/nq/listedcompany.html" if exchange == "bj" else "https://www.szse.cn/market/product/stock/list/index.html"
    monkeypatch.setattr(prewarm, "fetch_cn_listing_dates", lambda requested: {symbol: {"listing_date": str(ipo), "evidence": evidence}})

    def fetch(**kwargs: object) -> pd.DataFrame:
        frame = maintenance["fetch"](**kwargs)
        return frame.loc[frame["date"] >= str(ipo)].copy()

    monkeypatch.setattr(prewarm, "fetch_stock_hist", fetch)
    monkeypatch.setattr("sys.argv", ["prewarm", "--market", "cn", "--symbols", symbol, "--review-dir", str(maintenance["path"])])

    assert prewarm.main() == 0
    coverage = pd.read_csv(maintenance["path"] / "prewarm_cn_2026-10-15_coverage.csv", dtype=str)
    if exchange == "bj":
        assert maintenance["requests"] == []
        assert coverage.iloc[0]["status"] == "excluded"
        assert coverage.iloc[0]["reason"] == "excluded_cn_board"
        return
    assert maintenance["requests"] == [(symbol, ipo, ipo)]
    assert coverage.iloc[0]["listing_date"] == str(ipo)
    assert coverage.iloc[0]["evidence"] == evidence
    state = json.loads((maintenance["path"] / "state.json").read_text())["cn"]
    assert state["ready_symbols"][symbol]["listing_date"] == str(ipo)


@pytest.mark.parametrize("exchange", ["bj", "sz"], ids=["bse-schema", "sz-schema"])
def test_boundary_official_listing_dates_require_valid_metadata(monkeypatch: pytest.MonkeyPatch, exchange: str) -> None:
    """【边界值】交易所日期转换为业务日期，未知日期不能推断或批准边界。"""
    import akshare as ak
    from integrations.market_data_policy import fetch_cn_listing_dates

    code_column, date_column = ("证券代码", "上市日期") if exchange == "bj" else ("A股代码", "A股上市日期")
    rows = [{code_column: "920296" if exchange == "bj" else "001246", date_column: "2026-10-15"},
            {code_column: "000002", date_column: "unknown"}]
    function = "stock_info_bj_name_code" if exchange == "bj" else "stock_info_sz_name_code"
    monkeypatch.setattr(ak, function, lambda **kwargs: pd.DataFrame(rows))

    result = fetch_cn_listing_dates(exchange)

    assert len(result) == 1
    assert next(iter(result.values()))["listing_date"] == "2026-10-15"
    assert "000002" not in result


def test_normal_main_freezes_target_when_run_crosses_day_switch(maintenance: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """【边界值】模拟跨过16点，整批仍以启动时10月15日核验和写报表。"""
    original_fetch = maintenance["fetch"]

    def fetch(**kwargs: object) -> pd.DataFrame:
        monkeypatch.setattr(prewarm, "_job_end_calendar_day", lambda: date(2026, 10, 16))
        return original_fetch(**kwargs)

    monkeypatch.setattr(prewarm, "fetch_stock_hist", fetch)
    monkeypatch.setattr("sys.argv", ["prewarm", "--market", "cn", "--symbols", "000001,000002", "--max-workers", "1", "--review-dir", str(maintenance["path"])])

    code = prewarm.main()
    coverage = pd.read_csv(maintenance["path"] / "prewarm_cn_2026-10-15_coverage.csv", dtype=str)

    assert code == 0
    assert set(coverage["target_date"]) == {"2026-10-15"}
    assert set(coverage["latest_date"]) == {"2026-10-15"}
    assert all(end == date(2026, 10, 15) for _, _, end in maintenance["requests"])


@pytest.mark.parametrize("kind", ["partial", "failed"], ids=["remaining-gap", "source-error"])
def test_error_main_partial_success_returns_nonzero_and_persists_review(maintenance: dict, monkeypatch: pytest.MonkeyPatch, kind: str) -> None:
    """【异常值】一只成功不能掩盖另一只失败/缺口；报表与检查点真实保存。"""
    def fetch(**kwargs: object) -> pd.DataFrame:
        if kwargs["symbol"] == "000002":
            if kind == "failed":
                raise RuntimeError("Connection reset by peer; possibly delisted")
            return maintenance["fetch"](**kwargs).iloc[:-1]
        return maintenance["fetch"](**kwargs)

    monkeypatch.setattr(prewarm, "fetch_stock_hist", fetch)
    monkeypatch.setattr("sys.argv", ["prewarm", "--market", "cn", "--symbols", "000001,000002", "--review-dir", str(maintenance["path"])])

    code = prewarm.main()
    report = pd.read_csv(maintenance["path"] / "prewarm_cn_2026-10-15_review.csv", dtype=str)
    state = json.loads((maintenance["path"] / "state.json").read_text())["cn"]

    assert code == 2
    assert report["symbol"].tolist() == ["000002"]
    assert report.iloc[0]["status"] == ("failed" if kind == "failed" else "gap_partial")
    assert state["status"] == "partial"
    assert set(state["ready_symbols"]) == {"000001"}
    if kind == "failed":
        assert report.iloc[0]["reason"] == "source_or_network_error"


def test_normal_all_cn_pool_keeps_st_but_excludes_star_bse_and_delisting(maintenance: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """【正常值】数据维护保留ST，但按项目范围排除科创/北交所及已批准退市代码。"""
    items = [{"code": "000004", "name": "国华退"}, {"code": "000010", "name": "*ST美丽"}, {"code": "688001", "name": "科创样本"}, {"code": "920001", "name": "北交样本"}]
    monkeypatch.setattr(prewarm, "get_all_stocks", lambda **kwargs: items)
    monkeypatch.setattr("sys.argv", ["prewarm", "--market", "cn", "--universe", "all", "--review-dir", str(maintenance["path"])])

    code = prewarm.main()
    coverage = pd.read_csv(maintenance["path"] / "prewarm_cn_2026-10-15_coverage.csv", dtype=str).set_index("symbol")

    assert code == 0
    assert set(maintenance["cache"]) == {"000010"}
    assert coverage.loc["688001", "status"] == "excluded"
    assert coverage.loc["920001", "status"] == "excluded"
    assert coverage.loc["000004", "status"] == "excluded"
    assert coverage.loc["000004", "reason"] == "confirmed_delisted"
    assert len(coverage) == 4


def test_boundary_old_manifest_is_revalidated(maintenance: dict) -> None:
    """【边界值】旧版可能误报成功的检查点不再直接跳过整轮。"""
    prewarm._save_prewarm_run_state({"cn": {"status": "ok", "end_trade_date": "2026-10-15", "trading_days": 320,
                                              "symbol_count": 1, "symbol_digest": prewarm._symbol_digest(["000001"])}})

    skip, _ = prewarm._should_skip_prewarm_run(market="cn", trading_days=320, end_trade_date=date(2026, 10, 15), symbols=["000001"])

    assert not skip
    assert not prewarm._symbol_manifest_record_is_ready({"status": "ready", "end_trade_date": "2026-10-15", "trading_days": 320}, end_trade_date=date(2026, 10, 15), trading_days=320)


def test_normal_review_files_include_pending_and_excluded_and_redact_keys(tmp_path: Path) -> None:
    """【正常值】检查点含未完成项，审核CSV保护密钥与表格公式，排除记录仍可审计。"""
    records = {"AAPL": {"symbol": "AAPL", "status": "pending", "detail": "token=secret"},
               "CTRA": {"symbol": "CTRA", "status": "excluded"},
               "MSFT": {"symbol": "MSFT", "status": "failed", "detail": "=HYPERLINK(unsafe)"}}

    summary = write_review(tmp_path, "us", "2026-10-15", records, pool_mode="sp500", status="partial")
    review = pd.read_csv(tmp_path / "prewarm_us_2026-10-15_review.csv", dtype=str)
    coverage = pd.read_csv(tmp_path / "prewarm_us_2026-10-15_coverage.csv", dtype=str)

    assert summary["counts"] == {"pending": 1, "excluded": 1, "failed": 1}
    assert len(coverage) == 3 and set(review["symbol"]) == {"AAPL", "MSFT"}
    assert "secret" not in (tmp_path / "prewarm_us_2026-10-15_review.csv").read_text()
    assert review.loc[review["symbol"] == "MSFT", "detail"].iloc[0].startswith("'=")


def test_normal_manual_exclusion_has_evidence_and_effective_date() -> None:
    """【正常值】退市排除只对确认后的目标日期生效，历史行情不会删除。"""
    records = load_security_overrides()

    assert not exclusion_applies(records[("cn", "000004")], date(2026, 7, 13))
    assert exclusion_applies(records[("cn", "000004")], date(2026, 7, 14))
    assert exclusion_applies(records[("us", "CTRA")], date(2026, 10, 15))


def test_boundary_yunchuang_exclusion_starts_on_delisting_date() -> None:
    """【边界值】云创退仅从摘牌日排除，最后交易日的历史维护仍保留。"""
    record = load_security_overrides().get(("cn", "920305"), {})

    assert not exclusion_applies(record, date(2026, 7, 29))
    assert exclusion_applies(record, date(2026, 7, 30))
    assert record["reason"] == "confirmed_delisted"
    assert record["evidence"].startswith("https://www.bse.cn/disclosure/")


@pytest.mark.parametrize("symbol", ["601059", "601198"], ids=["cinda", "dongxing"])
def test_boundary_merged_brokers_excluded_only_after_delisting(symbol: str) -> None:
    """【边界值】合并退市从公告摘牌日生效，原代码的历史数据仍保留。"""
    record = load_security_overrides().get(("cn", symbol), {})

    assert not exclusion_applies(record, date(2026, 10, 18))
    assert exclusion_applies(record, date(2026, 10, 19))
    assert record["evidence"].startswith("https://static.cninfo.com.cn/")


def test_normal_main_excludes_delisted_yunchuang_and_preserves_history(maintenance: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """【正常值】名单残留云创退时不补退市后行情，保留缓存及排除审计。"""
    history = [date(2026, 7, 29)]
    maintenance["cache"]["920305"] = history.copy()
    items = [{"code": "920305", "name": "*ST云创"}, {"code": "920001", "name": "北交样本"}]

    def fetch(**kwargs: object) -> pd.DataFrame:
        if kwargs["symbol"] == "920305":
            raise RuntimeError("退市后无行情")
        return maintenance["fetch"](**kwargs)

    monkeypatch.setattr(prewarm, "fetch_stock_hist", fetch)
    monkeypatch.setattr(prewarm, "get_all_stocks", lambda **kwargs: items)
    monkeypatch.setattr("sys.argv", ["prewarm", "--market", "cn", "--universe", "all", "--review-dir", str(maintenance["path"])])

    code = prewarm.main()
    coverage = pd.read_csv(maintenance["path"] / "prewarm_cn_2026-10-15_coverage.csv", dtype=str).set_index("symbol")
    review = pd.read_csv(maintenance["path"] / "prewarm_cn_2026-10-15_review.csv", dtype=str)

    assert code == 0
    assert maintenance["cache"]["920305"] == history
    assert all(symbol != "920305" for symbol, _, _ in maintenance["requests"])
    assert coverage.loc["920305", "status"] == "excluded"
    assert coverage.loc["920305", "reason"] == "confirmed_delisted"
    assert coverage.loc["920305", "evidence"] == load_security_overrides()[("cn", "920305")]["evidence"]
    assert review.empty


def test_error_forced_failure_invalidates_previous_ready_checkpoint(maintenance: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """【边界值】强制重跑失败后，不得沿用旧ready令下一次跳过该股票。"""
    prewarm._save_prewarm_progress(run_state={}, market="cn", status="ok", end_trade_date=date(2026, 10, 15), trading_days=320,
        symbols=["000002"], pool_mode="cli_symbols", cache_ready=1, fast_skipped=0, repaired_symbols=0, repaired_ranges=0, repaired_rows=0,
        ready_updates={"000002": prewarm._ready_symbol_manifest_entry(end_trade_date=date(2026, 10, 15), trading_days=320, expected_count=1, cached_count=1)})
    monkeypatch.setattr(prewarm, "fetch_stock_hist", lambda **kwargs: (_ for _ in ()).throw(RuntimeError("Connection reset")))
    monkeypatch.setattr("sys.argv", ["prewarm", "--market", "cn", "--symbols", "000002", "--force", "--review-dir", str(maintenance["path"])])

    code = prewarm.main()
    state = json.loads((maintenance["path"] / "state.json").read_text())["cn"]

    assert code == 2
    assert state["status"] == "partial"
    assert state["ready_symbols"] == {}


def test_error_stale_universe_fallback_cannot_report_complete_success(maintenance: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """【异常值】名单刷新失败时仍更新已知股票，但不能声称全市场覆盖成功。"""
    def universe(**kwargs: object) -> list[dict[str, str]]:
        kwargs["on_warning"]("名单刷新失败，沿用旧缓存")
        return [{"code": "000001", "name": "示例"}]

    monkeypatch.setattr(prewarm, "get_all_stocks", universe)
    monkeypatch.setattr("sys.argv", ["prewarm", "--market", "cn", "--universe", "all", "--review-dir", str(maintenance["path"])])

    code = prewarm.main()
    summary = json.loads((maintenance["path"] / "prewarm_cn_2026-10-15_summary.json").read_text())

    assert code == 2
    assert summary["status"] == "partial"
    assert "名单刷新失败" in summary["universe_warning"]
    assert maintenance["cache"]["000001"][-1] == date(2026, 10, 15)


def test_error_failed_symbols_stay_invalid_after_multiple_checkpoints(maintenance: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """【边界值】检查点替换内存字典后，后续失败仍清除该股票的旧ready。"""
    symbols = ["000001", "000002"]
    entries = {symbol: prewarm._ready_symbol_manifest_entry(end_trade_date=date(2026, 10, 15), trading_days=320, expected_count=1, cached_count=1) for symbol in symbols}
    prewarm._save_prewarm_progress(run_state={}, market="cn", status="ok", end_trade_date=date(2026, 10, 15), trading_days=320,
        symbols=symbols, pool_mode="cli_symbols", cache_ready=2, fast_skipped=0, repaired_symbols=0, repaired_ranges=0, repaired_rows=0, ready_updates=entries)
    monkeypatch.setattr(prewarm, "_PREWARM_CHECKPOINT_EVERY", 1)
    monkeypatch.setattr(prewarm, "fetch_stock_hist", lambda **kwargs: (_ for _ in ()).throw(RuntimeError("Connection reset")))
    monkeypatch.setattr("sys.argv", ["prewarm", "--market", "cn", "--symbols", ",".join(symbols), "--force", "--review-dir", str(maintenance["path"])])

    assert prewarm.main() == 2
    state = json.loads((maintenance["path"] / "state.json").read_text())["cn"]
    assert state["ready_symbols"] == {}


def test_normal_force_refresh_bypasses_checkout_timestamp_cache(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """【正常值】Git checkout刷新mtime不能让每日任务永久使用仓库旧股票名单。"""
    from integrations import fetch_a_share_csv as source

    cache = tmp_path / "data" / "stock_list_cache.json"
    cache.parent.mkdir()
    cache.write_text(json.dumps([{"code": "000001", "name": "旧名单"}]))
    monkeypatch.setattr(source, "__file__", str(tmp_path / "integrations" / "source.py"))
    monkeypatch.setattr(source.ak, "stock_info_a_code_name", lambda: pd.DataFrame([{"code": "688001", "name": "新名单"}]))

    old = source.get_all_stocks()
    fresh = source.get_all_stocks(force_refresh=True)

    assert old[0]["code"] == "000001"
    assert fresh[0]["code"] == "688001"
    assert json.loads(cache.read_text())[0]["code"] == "688001"


def test_error_empty_universe_provider_preserves_last_good_snapshot(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """【异常值】空上游名单不覆盖有效缓存，并把未确认覆盖原因交给任务摘要。"""
    from integrations import fetch_a_share_csv as source

    cache = tmp_path / "data" / "stock_list_cache.json"
    cache.parent.mkdir()
    cache.write_text(json.dumps([{"code": "000001", "name": "有效旧名单"}]))
    monkeypatch.setattr(source, "__file__", str(tmp_path / "integrations" / "source.py"))
    monkeypatch.setattr(source.ak, "stock_info_a_code_name", lambda: pd.DataFrame())
    monkeypatch.setattr(source.ak, "stock_zh_a_spot", lambda: pd.DataFrame())
    warnings = []

    result = source.get_all_stocks(force_refresh=True, on_warning=warnings.append)

    assert result[0]["code"] == "000001"
    assert len(json.loads(cache.read_text())) == 1
    assert warnings and "旧缓存" in warnings[0]


@pytest.mark.parametrize("complete", [True, False], ids=["all-exchanges", "missing-bse"])
def test_boundary_universe_fallback_requires_all_three_exchanges(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, complete: bool) -> None:
    """【边界值】交易所名单失败后用新浪完整名单，缺北交所时保留旧缓存和警告。"""
    from integrations import fetch_a_share_csv as source

    cache = tmp_path / "data" / "stock_list_cache.json"
    cache.parent.mkdir()
    old = [{"code": "000001", "name": "旧名单"}]
    cache.write_text(json.dumps(old))
    monkeypatch.setattr(source, "__file__", str(tmp_path / "integrations" / "source.py"))
    monkeypatch.setattr(source.ak, "stock_info_a_code_name", lambda: pd.DataFrame())
    rows = [{"代码": "sh688001", "名称": "科创样本"}, {"代码": "sz000010", "名称": "*ST样本"}]
    if complete:
        rows.append({"代码": "bj920001", "名称": "北交样本"})
    monkeypatch.setattr(source.ak, "stock_zh_a_spot", lambda: pd.DataFrame(rows))
    warnings = []

    result = source.get_all_stocks(force_refresh=True, on_warning=warnings.append)

    assert result == ([{"code": row["代码"][2:], "name": row["名称"]} for row in rows] if complete else old)
    assert json.loads(cache.read_text()) == result
    assert bool(warnings) is not complete


def test_normal_confirmed_listing_boundary_survives_daily_checkpoint() -> None:
    """【正常值】已确认首次交易日跨日复用，人工修订仍具有更高优先级。"""
    ready = {"US:NEWIPO": prewarm._ready_symbol_manifest_entry(end_trade_date=date(2026, 10, 15), trading_days=320, expected_count=50, cached_count=50, listing_date="2026-05-22")}

    inferred = prewarm._confirmed_listing_date("us", "NEWIPO", {}, ready)
    manual = prewarm._confirmed_listing_date("us", "NEWIPO", {("us", "NEWIPO"): {"listing_date": "2026-05-20"}}, ready)

    assert inferred == date(2026, 5, 22)
    assert manual == date(2026, 5, 20)


@pytest.mark.parametrize("representation", ["epoch", "timestamp", "date"], ids=["raw-yahoo-epoch", "sdk-datetime", "sdk-date"])
def test_normal_yahoo_listing_metadata_accepts_sdk_date_formats(monkeypatch: pytest.MonkeyPatch, representation: str) -> None:
    """【正常值】真实SDK已将firstTradeDate转换为日期时仍能正确识别上市边界。"""
    from datetime import datetime
    from zoneinfo import ZoneInfo
    import yfinance as yf
    from integrations.market_data_policy import yahoo_first_trade_date

    instant = datetime(2026, 3, 31, 9, 30, tzinfo=ZoneInfo("Asia/Shanghai"))
    value = instant.timestamp() if representation == "epoch" else instant if representation == "timestamp" else instant.date()

    class Ticker:
        def history(self, **kwargs: object) -> pd.DataFrame:
            return pd.DataFrame()

        def get_history_metadata(self) -> dict:
            return {"firstTradeDate": value, "exchangeTimezoneName": "Asia/Shanghai"}

    monkeypatch.setattr(yf, "Ticker", lambda symbol: Ticker())

    result = yahoo_first_trade_date("001257.SZ")

    assert result == date(2026, 3, 31)


def test_normal_job_log_survives_vendor_stdout_redirection(capfd: pytest.CaptureFixture[str]) -> None:
    """【正常值】SDK临时重定向stdout时，主任务状态日志仍输出且带UTC+8时区。"""
    from contextlib import redirect_stdout
    from io import StringIO

    hidden = StringIO()

    with redirect_stdout(hidden):
        prewarm._log("prewarm test status")
    line = capfd.readouterr().out

    event = json.loads(line)
    assert event["event"] == "prewarm test status"
    assert event["timestamp"].endswith("+08:00")
    assert hidden.getvalue() == ""


def test_error_budget_saves_pending_and_next_run_resumes(maintenance: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """【异常值】预算耗尽返回2，保存成功检查点和待办审核；续跑只补未完成股票。"""
    from concurrent.futures import Future
    from scripts.prewarm_workers import PrewarmBudgetExpired

    inline = prewarm.iter_bounded_jobs

    def stop_after_first(function, jobs, **options):
        for index, job in enumerate(jobs):
            if index == 0:
                yield from inline(function, [job])
            else:
                future = Future()
                future.set_exception(PrewarmBudgetExpired("batch deadline"))
                yield job[0], future

    monkeypatch.setattr(prewarm, "iter_bounded_jobs", stop_after_first)
    monkeypatch.setattr("sys.argv", ["prewarm", "--market", "cn", "--symbols", "000001,000002", "--review-dir", str(maintenance["path"])])

    assert prewarm.main() == 2
    state = json.loads((maintenance["path"] / "state.json").read_text())["cn"]
    summary = json.loads((maintenance["path"] / "prewarm_cn_2026-10-15_summary.json").read_text())
    assert state["status"] == "partial"
    assert set(state["ready_symbols"]) == {"000001"}
    assert summary["counts"]["pending"] == 1

    monkeypatch.setattr(prewarm, "iter_bounded_jobs", inline)
    maintenance["requests"].clear()
    assert prewarm.main() == 0
    assert {symbol for symbol, _, _ in maintenance["requests"]} == {"000002"}


def test_error_symbol_timeout_preserves_other_stock_checkpoint(maintenance: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """【异常值】单票超时单独入审核，其他股票完成并保存检查点，整批返回2。"""
    from concurrent.futures import Future

    inline = prewarm.iter_bounded_jobs

    def timeout_first(function, jobs, **options):
        for index, job in enumerate(jobs):
            if index == 0:
                future = Future()
                future.set_exception(TimeoutError("symbol timeout: 000001 exceeded 60s"))
                yield job[0], future
            else:
                yield from inline(function, [job])

    monkeypatch.setattr(prewarm, "iter_bounded_jobs", timeout_first)
    monkeypatch.setattr("sys.argv", ["prewarm", "--market", "cn", "--symbols", "000001,000002", "--review-dir", str(maintenance["path"])])

    assert prewarm.main() == 2
    report = pd.read_csv(maintenance["path"] / "prewarm_cn_2026-10-15_review.csv", dtype=str)
    state = json.loads((maintenance["path"] / "state.json").read_text())["cn"]
    assert report["symbol"].tolist() == ["000001"]
    assert report.iloc[0]["reason"] == "symbol_timeout"
    assert set(state["ready_symbols"]) == {"000002"}


@pytest.mark.parametrize("force", [False, True])
def test_manual_excluded_boards_do_not_fetch_even_when_forced(maintenance: dict, monkeypatch: pytest.MonkeyPatch, force: bool) -> None:
    """显式代码及force均不能绕过板块排除，不把正常排除计为失败。"""
    args=['prewarm','--market','cn','--symbols','688001,689009,920002,430047','--review-dir',str(maintenance['path'])]
    if force:
        args.append('--force')
    monkeypatch.setattr('sys.argv',args)
    assert prewarm.main()==0
    assert maintenance['requests']==[]
    coverage=pd.read_csv(maintenance['path']/'prewarm_cn_2026-10-15_coverage.csv',dtype=str)
    assert len(coverage)==4
    assert set(coverage['status'])=={'excluded'}


def test_normal_batches_freeze_pool_date_and_keep_independent_resume(maintenance: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """【正常值】真实主入口分批不漏不重，跨日仍按冻结日，重跑首批复用自己的检查点。"""
    from scripts.market_data_batches import create_plan

    symbols = ["000002", "600000", "600004"]
    target = maintenance["dates"][-1]
    plan = create_plan([{"code": code, "name": code} for code in symbols],
                       target_date=target, window_start=maintenance["dates"][0],
                       trade_dates=maintenance["dates"], trading_days=320, batch_size=2)
    plan_path = maintenance["path"] / "plan.json"
    plan_path.write_text(json.dumps(plan))
    monkeypatch.setattr(prewarm, "_job_end_calendar_day", lambda: target + timedelta(days=1))
    monkeypatch.setattr(prewarm, "_load_cn_universe", lambda: pytest.fail("冻结计划不得重取名单"))
    monkeypatch.setattr(prewarm, "_resolve_trading_window", lambda **kwargs: pytest.fail("冻结计划不得重算窗口"))

    for batch_id in [0, 1, 0]:
        folder = maintenance["path"] / f"batch-{batch_id}"
        monkeypatch.setattr("sys.argv", ["prewarm", "--market", "cn", "--batch-plan", str(plan_path), "--batch-id", str(batch_id), "--review-dir", str(folder)])
        assert prewarm.main() == 0
        summary = json.loads((folder / f"prewarm_cn_{target}_summary.json").read_text())
        assert summary["target_date"] == str(target)
        metadata = json.loads((folder / "batch_metadata.json").read_text())
        assert metadata == {"batch_id": batch_id, "plan_id": plan["plan_id"]}

    assert sorted(code for code, _, _ in maintenance["requests"]) == symbols
    first = json.loads((maintenance["path"] / "batch-0" / f"prewarm_cn_{target}_summary.json").read_text())
    assert first["counts"] == {"manifest_cached": 2}
    assert (maintenance["path"] / "state.batch-0.json").exists()
    assert (maintenance["path"] / "state.batch-1.json").exists()


def test_normal_failed_batch_resume_preserves_other_batch_results(maintenance: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """【正常值】首批部分失败不阻断后批，只重跑失败批后全池汇总真实完成。"""
    from scripts.market_data_batches import create_plan, merge_batches

    target = maintenance["dates"][-1]
    plan = create_plan([{"code": code} for code in ["000002", "600000", "600004"]],
                       target_date=target, window_start=maintenance["dates"][0], trade_dates=maintenance["dates"],
                       trading_days=320, batch_size=2)
    plan_path = maintenance["path"] / "plan.json"
    plan_path.write_text(json.dumps(plan))

    def fetch(**kwargs: object) -> pd.DataFrame:
        if kwargs["symbol"] == "600000":
            raise TimeoutError("fixture provider timeout")
        return maintenance["fetch"](**kwargs)

    monkeypatch.setattr(prewarm, "fetch_stock_hist", fetch)
    for batch_id, expected in [(0, 2), (1, 0)]:
        monkeypatch.setattr("sys.argv", ["prewarm", "--market", "cn", "--batch-plan", str(plan_path), "--batch-id", str(batch_id), "--review-dir", str(maintenance["path"] / f"cn-daily-batch-{batch_id}")])
        assert prewarm.main() == expected
    incomplete = merge_batches(plan, maintenance["path"], maintenance["path"] / "aggregate")
    assert incomplete["status"] == "partial"
    assert incomplete["counts"]["failed"] == 1
    second_before = (maintenance["path"] / f"cn-daily-batch-1/prewarm_cn_{target}_coverage.csv").read_bytes()

    monkeypatch.setattr(prewarm, "fetch_stock_hist", maintenance["fetch"])
    monkeypatch.setattr("sys.argv", ["prewarm", "--market", "cn", "--batch-plan", str(plan_path), "--batch-id", "0", "--review-dir", str(maintenance["path"] / "cn-daily-batch-0")])
    assert prewarm.main() == 0
    complete = merge_batches(plan, maintenance["path"], maintenance["path"] / "aggregate")

    assert complete["status"] == "ok"
    assert complete["total"] == 3
    assert complete["counts"] == {"manifest_cached": 1, "gap_repaired": 2}
    assert (maintenance["path"] / f"cn-daily-batch-1/prewarm_cn_{target}_coverage.csv").read_bytes() == second_before


def test_normal_batch_plan_cli_emits_frozen_matrix(maintenance: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """【正常值】计划CLI实际落盘证券快照、交易窗口和供Actions消费的矩阵。"""
    from scripts import market_data_batches as batches, prewarm_workers

    target = maintenance["dates"][-1]
    output = maintenance["path"] / "github-output"
    plan_file = maintenance["path"] / "plan.json"
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    monkeypatch.setattr(prewarm_workers, "bounded_call", lambda function, *args, timeout, **kwargs: function(*args, **kwargs))
    def universe(day: date, previous: date) -> tuple[list[dict[str, str]], list[str]]:
        assert (day, previous) == (target, maintenance["dates"][-2])
        return [{"code": "600000"}, {"code": "000002"}], []

    monkeypatch.setattr(prewarm, "_load_cn_universe", universe)
    monkeypatch.setattr("sys.argv", ["batches", "plan", "--target-date", str(target), "--batch-size", "1", "--output", str(plan_file)])

    assert batches.main() == 0
    plan = batches.load_plan(plan_file)

    assert plan["target_date"] == str(target)
    assert plan["trade_dates"][-1] == str(target)
    assert plan["batches"][0]["securities"][0]["code"] == "000002"
    assert 'matrix={"batch_id": [0, 1]}' in output.read_text()
    assert f"target_date={target}" in output.read_text()


def test_batch_reuses_prepared_suspension_when_live_lookup_is_unavailable(maintenance: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """准备阶段已确认停牌后，逐股核验复用该轮证据且无需再次查询。"""
    from scripts.market_data_batches import create_plan, load_suspension_snapshot, write_suspension_snapshot

    target = maintenance["dates"][-1]
    stock = "600185"
    maintenance["cache"][stock] = maintenance["dates"][:-2]
    plan = create_plan([{"code": stock}], target_date=target, window_start=maintenance["dates"][0],
                       trade_dates=maintenance["dates"], trading_days=320)
    folder = maintenance["path"]
    plan_path = folder / "plan.json"
    plan_path.write_text(json.dumps(plan), encoding="utf-8")
    snapshot_path = folder / "suspensions.json"
    period = prewarm.SuspensionPeriod(maintenance["dates"][-2], "https://example.com/suspension")
    write_suspension_snapshot(snapshot_path, plan, {stock: period})
    with pytest.raises(ValueError, match="停牌快照"):
        load_suspension_snapshot(snapshot_path, {**plan, "plan_id": "different"})
    monkeypatch.setattr(prewarm, "fetch_cn_suspensions", lambda target: pytest.fail("不应重复查询当日停牌"))
    monkeypatch.setattr("sys.argv", ["prewarm", "--market", "cn", "--batch-plan", str(plan_path), "--batch-id", "0",
                                     "--suspension-snapshot", str(snapshot_path), "--review-dir", str(folder)])

    assert prewarm.main() == 0
    coverage = pd.read_csv(folder / f"prewarm_cn_{target}_coverage.csv", dtype=str)
    assert coverage.iloc[0]["status"] == "suspended"
    assert coverage.iloc[0]["evidence"] == period.evidence
    assert not maintenance["requests"]


def test_normal_batch_warning_is_reported_once_at_pool_level(
    maintenance: dict, monkeypatch: pytest.MonkeyPatch
) -> None:
    """冻结计划的名单告警只在全池汇总中出现，不重复污染单批摘要。"""
    from scripts.market_data_batches import create_plan, merge_batches

    target = maintenance["dates"][-1]
    plan = create_plan(
        [{"code": "600000"}],
        target_date=target,
        window_start=maintenance["dates"][0],
        trade_dates=maintenance["dates"],
        trading_days=320,
        universe_warning="名单刷新失败，沿用旧缓存",
    )
    plan_path = maintenance["path"] / "plan.json"
    plan_path.write_text(json.dumps(plan), encoding="utf-8")
    folder = maintenance["path"] / "cn-daily-batch-0"
    monkeypatch.setattr(
        "sys.argv",
        [
            "prewarm",
            "--market",
            "cn",
            "--batch-plan",
            str(plan_path),
            "--batch-id",
            "0",
            "--review-dir",
            str(folder),
        ],
    )

    assert prewarm.main() == 0
    summary = json.loads((folder / f"prewarm_cn_{target}_summary.json").read_text())
    aggregate = merge_batches(plan, maintenance["path"], maintenance["path"] / "merged")

    assert summary["status"] == "ok"
    assert "universe_warning" not in summary or not summary["universe_warning"]
    assert aggregate["status"] == "partial"
    assert aggregate["counts"] == {"gap_repaired": 1}
    assert "名单刷新失败" in aggregate["universe_warning"]
