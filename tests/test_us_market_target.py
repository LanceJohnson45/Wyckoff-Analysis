"""目标日校验须拒绝 Yahoo 的无收盘价占位行。"""

from datetime import date

import pandas as pd
import pytest

from scripts import us_market_target as target


@pytest.mark.parametrize("count,opening,usable", [(26, 340, True), (25, 340, False), (26, 339, False)])
def test_open_outside_daily_range_requires_complete_intraday_evidence(
    monkeypatch: pytest.MonkeyPatch, count: int, opening: float, usable: bool,
) -> None:
    """HD 日线漏算开盘高点，只有完整同日分时且开盘一致时才能修复。"""
    import yfinance as yf
    from integrations import data_source as ds

    daily = pd.DataFrame({"Open": [340.], "High": [339.93], "Low": [330.05], "Close": [330.34], "Volume": [3677232]},
                         index=pd.DatetimeIndex(["2026-12-15"], tz="America/New_York"))
    bars = pd.DataFrame({"Open": opening, "High": 340.1, "Low": 330.05, "Close": 330.35},
                        index=pd.date_range("2026-12-15 09:30", periods=count, freq="15min", tz="America/New_York"))
    monkeypatch.setattr(yf.Ticker, "history", lambda self, **kw: daily if kw["interval"] == "1d" else bars)
    monkeypatch.setattr("utils.trading_clock.resolve_end_calendar_day_for_market", lambda market: date(2026, 12, 15))
    frame = pd.DataFrame({"日期": ["2026-12-15"], "收盘": [float("nan")]})
    ds._repair_us_close(frame, "HD", date(2026, 12, 15))
    if usable:
        assert frame.iloc[0][["最高", "收盘", "成交量"]].tolist() == [340.1, 330.34, 3677232]
    else:
        assert pd.isna(frame.iloc[0]["收盘"])


@pytest.mark.parametrize("single_date,close,volume,valid", [
    ("2026-12-15", 327.68, 39657586, True),
    ("2026-12-14", 327.68, 39657586, False),
    ("2026-12-15", 350, 39657586, False),
    ("2026-12-15", 327.68, 0, False),
])
def test_yahoo_completed_day_replaces_only_matching_placeholder(
    monkeypatch: pytest.MonkeyPatch, single_date: str, close: float, volume: int, valid: bool,
) -> None:
    """多日查询仅有成交量时，补取同一交易日的完整单日线，保留历史及拆股信息。"""
    import yfinance as yf
    from integrations import data_source as ds

    frame = pd.DataFrame({"Open": [339, None], "High": [340, None], "Low": [331, None],
                          "Close": [332.67, None], "Volume": [46795800, 39657586], "Stock Splits": [2, 0]},
                         index=pd.DatetimeIndex(["2026-12-14", "2026-12-15"], name="Date"))
    day = pd.DataFrame({"Open": [332.21], "High": [333.37], "Low": [327.63], "Close": [close], "Volume": [volume]},
                       index=pd.DatetimeIndex([single_date], tz="America/New_York", name="Date"))
    monkeypatch.setattr(yf, "download", lambda *a, **kw: frame)
    monkeypatch.setattr(yf.Ticker, "history", lambda self, **kw: day)
    monkeypatch.setattr("utils.trading_clock.resolve_end_calendar_day_for_market", lambda market: date(2026, 12, 15))
    result = ds._fetch_stock_yfinance("AAPL", "20261214", "20261215")
    assert result.iloc[0]["收盘"] == 332.67
    assert result.attrs["split_dates"] == ["2026-12-14"]
    if valid:
        assert result.iloc[-1]["收盘"] == close
        assert result.iloc[-1]["成交额"] == close * volume
    else:
        assert pd.isna(result.iloc[-1]["收盘"])


def test_empty_ohlc_is_rejected_even_when_volume_exists(monkeypatch: pytest.MonkeyPatch) -> None:
    """本次真实失败样本只有成交量，不能据此启动全池。"""
    monkeypatch.setattr(target, "_fetch_stock_yfinance", lambda *args: pd.DataFrame({
        "开盘": [None], "最高": [None], "最低": [None], "收盘": [None], "成交量": [9297240],
    }))
    with pytest.raises(RuntimeError, match="上游日线未就绪"):
        target.verify_target(date(2026, 11, 18))


def test_us_zero_volume_does_not_satisfy_coverage(monkeypatch: pytest.MonkeyPatch) -> None:
    """TECH 停止交易后只剩前收盘价及零成交，不能作为实际交易日。"""
    from integrations import data_source as ds

    frame = pd.DataFrame({"日期": ["2026-12-02"], "开盘": [73], "最高": [73],
                          "最低": [73], "收盘": [73], "成交量": [0]})
    monkeypatch.setattr(ds, "_fetch_stock_yfinance", lambda *args: frame)
    monkeypatch.setenv("DATA_SOURCE_DISABLE_TICKFLOW", "1")
    day = date(2026, 12, 2)
    with pytest.raises(RuntimeError, match="missing required trading dates"):
        ds.fetch_stock_hist("TECH", day, day, market="us", required_dates=[day])
