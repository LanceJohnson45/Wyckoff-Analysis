# -*- coding: utf-8 -*-
# Copyright (c) 2024-2026 youngcan. All Rights Reserved.
# 本代码仅供个人学习研究使用，未经授权不得用于商业目的。
# 商业授权请联系作者支付授权费用。

"""
统一数据源：A 股个股日线 yfinance / tickflow / tencent / akshare / baostock / efinance 逐级回退；
US/HK 个股优先 yfinance，失败回退 tickflow；A 股指数优先 yfinance，失败回退 akshare；行业/市值仅读缓存。

输出格式与 akshare 兼容：日期, 开盘, 最高, 最低, 收盘, 成交量, 成交额, 涨跌幅, 换手率, 振幅
"""

from __future__ import annotations

import atexit
import contextlib
import io
import json
from math import isfinite
import os
import re
import socket
import sys
from collections.abc import Callable
from uuid import uuid4
from zoneinfo import ZoneInfo
import threading
import time
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any, Literal
from http.client import RemoteDisconnected

import pandas as pd
import structlog

from integrations.market_data_policy import BeforeListingRange, yahoo_first_trade_date
from integrations.tencent_daily import fetch_tencent_daily as _fetch_stock_tencent


_BAOSTOCK_LOGGED = False
_BAOSTOCK_EXIT_HOOKED = False
_BAOSTOCK_MODULE = None
_BAOSTOCK_LOCK = threading.RLock()
_SPOT_SNAPSHOT_TTL_SECONDS = int(os.getenv("SPOT_SNAPSHOT_TTL_SECONDS", "20"))
_SPOT_SNAPSHOT_TIMEOUT_SECONDS = float(
    os.getenv("SPOT_SNAPSHOT_TIMEOUT_SECONDS", "8.0")
)
_SPOT_SNAPSHOT_TS = 0.0
_SPOT_SNAPSHOT_MAP: dict[str, dict[str, float | None]] = {}
_SPOT_SNAPSHOT_LOCK = threading.RLock()
_SPOT_TURNOVER_MAX_REL_ERR = float(os.getenv("SPOT_TURNOVER_MAX_REL_ERR", "0.35"))
_DATA_SOURCE_DEBUG = os.getenv("DATA_SOURCE_DEBUG", "").strip().lower() in {
    "1",
    "true",
    "yes",
    "on",
}
_BAOSTOCK_MAX_SECONDS = float(os.getenv("BAOSTOCK_MAX_SECONDS", "6.0"))
_BAOSTOCK_SOCKET_TIMEOUT = float(os.getenv("BAOSTOCK_SOCKET_TIMEOUT", "3.0"))
_BAOSTOCK_CIRCUIT_THRESHOLD = int(os.getenv("BAOSTOCK_CIRCUIT_THRESHOLD", "10"))
_AKSHARE_RETRY_TIMES = max(int(os.getenv("AKSHARE_RETRY_TIMES", "2")), 1)
_AKSHARE_RETRY_SLEEP_SECONDS = float(os.getenv("AKSHARE_RETRY_SLEEP_SECONDS", "0.8"))
_BAOSTOCK_CONSEC_FAILS = 0
_BAOSTOCK_CIRCUIT_OPEN = False
_BAOSTOCK_CIRCUIT_NOTE = ""
_TICKFLOW_CLIENT = None
_TICKFLOW_CLIENT_READY = False
_TICKFLOW_DAILY_MAX_COUNT = max(int(os.getenv("TICKFLOW_DAILY_MAX_COUNT", "10000")), 64)
_TICKFLOW_DAILY_MIN_INTERVAL_SECONDS = max(
    float(os.getenv("TICKFLOW_DAILY_MIN_INTERVAL_SECONDS", "6.2")),
    0.0,
)
_TICKFLOW_DAILY_LOCK = threading.RLock()
_TICKFLOW_DAILY_LAST_TS = 0.0


def _debug_source_fail(source: str, err: Exception) -> None:
    if _DATA_SOURCE_DEBUG:
        print(f"[data_source] {source} failed: {type(err).__name__}: {err}")


def _baostock_circuit_state() -> tuple[bool, str]:
    with _BAOSTOCK_LOCK:
        return (_BAOSTOCK_CIRCUIT_OPEN, _BAOSTOCK_CIRCUIT_NOTE)


def _baostock_mark_success() -> None:
    global _BAOSTOCK_CONSEC_FAILS
    with _BAOSTOCK_LOCK:
        _BAOSTOCK_CONSEC_FAILS = 0


def _baostock_mark_failure(reason: str) -> None:
    global _BAOSTOCK_CONSEC_FAILS, _BAOSTOCK_CIRCUIT_OPEN, _BAOSTOCK_CIRCUIT_NOTE
    with _BAOSTOCK_LOCK:
        _BAOSTOCK_CONSEC_FAILS += 1
        if (
            not _BAOSTOCK_CIRCUIT_OPEN
            and _BAOSTOCK_CIRCUIT_THRESHOLD > 0
            and _BAOSTOCK_CONSEC_FAILS >= _BAOSTOCK_CIRCUIT_THRESHOLD
        ):
            _BAOSTOCK_CIRCUIT_OPEN = True
            _BAOSTOCK_CIRCUIT_NOTE = (
                f"consecutive_failures={_BAOSTOCK_CONSEC_FAILS}, reason={reason}"
            )
            if _DATA_SOURCE_DEBUG:
                print(
                    f"[data_source] baostock circuit opened: {_BAOSTOCK_CIRCUIT_NOTE}"
                )


def _compact_error(err: Exception, max_len: int = 120) -> str:
    msg = str(err or "").strip().replace("\n", " ")
    msg = re.sub(r"\s+", " ", msg)
    if len(msg) > max_len:
        msg = msg[: max_len - 3] + "..."
    if msg:
        return f"{type(err).__name__}: {msg}"
    return type(err).__name__


def _network_hint_from_details(details: list[str]) -> str:
    blob = " ".join(details).lower()
    dns_markers = [
        "nameresolutionerror",
        "nodename nor servname provided",
        "temporary failure in name resolution",
        "getaddrinfo failed",
        "failed to resolve",
    ]
    ssl_markers = [
        "ssl",
        "certificate",
        "cert verify failed",
    ]
    if any(k in blob for k in dns_markers):
        return "疑似 DNS/网络异常，请检查代理、DNS、系统防火墙或公司网络策略。"
    if any(k in blob for k in ssl_markers):
        return "疑似 SSL/证书链异常，请检查系统证书与 Python requests/certifi 环境。"
    transient_markers = [
        "remotedisconnected",
        "remote end closed connection",
        "timed out",
        "timeout",
        "connection aborted",
        "connection reset",
        "网络接收错误",
        "接收数据异常",
    ]
    if any(k in blob for k in transient_markers):
        return "疑似上游行情源瞬时断连，可稍后重试；服务端已支持自动重试。"
    if "permission denied" in blob and "efinance" in blob:
        return "部署环境对 site-packages 为只读，efinance 本地缓存写入失败；建议依赖 akshare/baostock 或启用兼容修复。"
    return ""


@contextlib.contextmanager
def _vendor_output_guard():
    if _DATA_SOURCE_DEBUG:
        yield
        return
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(
        io.StringIO()
    ):
        yield


def _is_retryable_akshare_error(err: Exception) -> bool:
    text = _compact_error(err).lower()
    markers = [
        "remotedisconnected",
        "remote end closed connection",
        "connection aborted",
        "connection reset",
        "read timed out",
        "connecttimeout",
        "proxyerror",
    ]
    return any(m in text for m in markers) or isinstance(err, RemoteDisconnected)


def _get_tickflow_client():
    """懒加载 TickFlow client（缺 key 时返回 None）。"""
    global _TICKFLOW_CLIENT, _TICKFLOW_CLIENT_READY
    if _TICKFLOW_CLIENT_READY:
        return _TICKFLOW_CLIENT
    _TICKFLOW_CLIENT_READY = True
    api_key = os.getenv("TICKFLOW_API_KEY", "").strip() or os.getenv(
        "TIKFLOW_API_KEY", ""
    ).strip()
    if not api_key:
        _TICKFLOW_CLIENT = None
        return None
    try:
        from integrations.tickflow_client import TickFlowClient

        _TICKFLOW_CLIENT = TickFlowClient(api_key=api_key)
    except Exception as e:
        _debug_source_fail("tickflow(client_init)", e)
        _TICKFLOW_CLIENT = None
    return _TICKFLOW_CLIENT


def _wait_tickflow_daily_slot() -> None:
    """TickFlow 日线 K 线限频：10/min，按最小间隔串行化请求。"""
    global _TICKFLOW_DAILY_LAST_TS
    min_interval = float(_TICKFLOW_DAILY_MIN_INTERVAL_SECONDS)
    if min_interval <= 0:
        return
    with _TICKFLOW_DAILY_LOCK:
        now = time.monotonic()
        elapsed = now - float(_TICKFLOW_DAILY_LAST_TS)
        if _TICKFLOW_DAILY_LAST_TS > 0 and elapsed < min_interval:
            time.sleep(min_interval - elapsed)
        _TICKFLOW_DAILY_LAST_TS = time.monotonic()


def _tag_source(df: pd.DataFrame, source: str) -> pd.DataFrame:
    """在 DataFrame 上附加真实数据源标识，供上层缓存/展示使用。"""
    df.attrs["source"] = source
    return df


def _has_valid_ohlc(df: pd.DataFrame | None) -> bool:
    """Return whether a fetched frame contains at least one usable OHLC row."""
    if df is None or df.empty:
        return False
    columns = ("开盘", "最高", "最低", "收盘")
    if not all(column in df.columns for column in columns):
        return False
    numeric = df.loc[:, columns].apply(pd.to_numeric, errors="coerce")
    return bool(numeric.notna().all(axis=1).any())


def _to_float_or_none(v: Any) -> float | None:
    if v is None or pd.isna(v):
        return None
    try:
        return float(v)
    except Exception:
        try:
            s = str(v).strip().replace(",", "")
            if s.endswith("%"):
                s = s[:-1]
            return float(s)
        except Exception:
            return None


def _pick_first(row: pd.Series, candidates: tuple[str, ...]) -> Any:
    for key in candidates:
        if key in row.index:
            v = row.get(key)
            if v is not None and not pd.isna(v):
                return v
    return None


def _normalize_spot_symbol(v: Any) -> str:
    s = str(v or "").strip()
    if "." in s:
        s = s.split(".", 1)[0]
    m = re.search(r"(\d{6})", s)
    if m:
        return m.group(1)
    if s.isdigit():
        return s.zfill(6)
    return ""


def _normalize_spot_turnover(
    close_v: float | None,
    volume_v: float | None,
    amount_v: float | None,
) -> tuple[float | None, float | None, bool]:
    """
    统一实时快照的量能单位到“股/元”。
    不同数据源可能返回“股/手”与“元/千元/万元”混合口径。
    用“隐含成交均价≈最新价”做最优匹配；若误差过大，返回不可用。
    """
    if close_v is None or volume_v is None or amount_v is None:
        return (None, None, False)
    close = float(close_v)
    vol_raw = float(volume_v)
    amt_raw = float(amount_v)
    if close <= 0 or vol_raw <= 0 or amt_raw <= 0:
        return (None, None, False)

    # volume: 原始可能是 股 或 手；amount: 原始可能是 元 / 千元 / 万元
    vol_factors = (1.0, 100.0)
    amt_factors = (1.0, 1000.0, 10000.0)
    best: tuple[float, float, float] | None = None  # (rel_err, vol_shares, amt_yuan)
    for vf in vol_factors:
        vol_shares = vol_raw * vf
        if vol_shares <= 0:
            continue
        for af in amt_factors:
            amt_yuan = amt_raw * af
            if amt_yuan <= 0:
                continue
            implied_price = amt_yuan / vol_shares
            rel_err = abs(implied_price - close) / max(close, 1e-9)
            if best is None or rel_err < best[0]:
                best = (rel_err, vol_shares, amt_yuan)
    if best is None:
        return (None, None, False)

    rel_err, vol_shares, amt_yuan = best
    if rel_err <= max(_SPOT_TURNOVER_MAX_REL_ERR, 0.0):
        return (float(vol_shares), float(amt_yuan), True)
    return (None, None, False)


def _load_spot_snapshot_map(
    force_refresh: bool = False,
) -> dict[str, dict[str, float | None]]:
    global _SPOT_SNAPSHOT_TS, _SPOT_SNAPSHOT_MAP
    now_ts = time.time()
    with _SPOT_SNAPSHOT_LOCK:
        if (
            not force_refresh
            and _SPOT_SNAPSHOT_MAP
            and (now_ts - _SPOT_SNAPSHOT_TS) < max(_SPOT_SNAPSHOT_TTL_SECONDS, 1)
        ):
            return _SPOT_SNAPSHOT_MAP

        try:
            import akshare as ak

            with ThreadPoolExecutor(max_workers=1) as ex:
                fut = ex.submit(ak.stock_zh_a_spot_em)
                df = fut.result(timeout=max(_SPOT_SNAPSHOT_TIMEOUT_SECONDS, 1.0))
            if df is None or df.empty:
                raise RuntimeError("spot snapshot empty")

            code_col = "代码"
            if code_col not in df.columns:
                fallback_cols = [c for c in df.columns if "代码" in str(c)]
                if fallback_cols:
                    code_col = str(fallback_cols[0])
                else:
                    raise RuntimeError("spot snapshot code column missing")

            spot_map: dict[str, dict[str, float | None]] = {}
            for _, row in df.iterrows():
                symbol = _normalize_spot_symbol(row.get(code_col))
                if not symbol:
                    continue
                close_v = _to_float_or_none(
                    _pick_first(row, ("最新价", "最新", "现价", "收盘"))
                )
                if close_v is None or close_v <= 0:
                    continue
                open_v = _to_float_or_none(_pick_first(row, ("今开", "开盘")))
                high_v = _to_float_or_none(_pick_first(row, ("最高",)))
                low_v = _to_float_or_none(_pick_first(row, ("最低",)))
                volume_raw = _to_float_or_none(
                    _pick_first(row, ("成交量", "总手", "总量"))
                )
                amount_raw = _to_float_or_none(_pick_first(row, ("成交额", "金额")))
                volume_v, amount_v, turnover_unit_ok = _normalize_spot_turnover(
                    close_v=close_v,
                    volume_v=volume_raw,
                    amount_v=amount_raw,
                )
                pct_v = _to_float_or_none(_pick_first(row, ("涨跌幅", "涨跌幅%")))

                spot_map[symbol] = {
                    "open": open_v,
                    "high": high_v,
                    "low": low_v,
                    "close": close_v,
                    "volume": volume_v,
                    "amount": amount_v,
                    "pct_chg": pct_v,
                    "turnover_unit_ok": 1.0 if turnover_unit_ok else 0.0,
                }
            if not spot_map:
                raise RuntimeError("spot snapshot parsed empty")

            _SPOT_SNAPSHOT_MAP = spot_map
            _SPOT_SNAPSHOT_TS = now_ts
            return _SPOT_SNAPSHOT_MAP
        except FuturesTimeoutError:
            _debug_source_fail(
                "spot_snapshot",
                TimeoutError(f"timeout>{_SPOT_SNAPSHOT_TIMEOUT_SECONDS:.1f}s"),
            )
            return _SPOT_SNAPSHOT_MAP
        except Exception as e:
            _debug_source_fail("spot_snapshot", e)
            return _SPOT_SNAPSHOT_MAP


def fetch_stock_spot_snapshot(
    symbol: str,
    *,
    force_refresh: bool = False,
) -> dict[str, float | None] | None:
    """
    获取单只股票最新快照（open/high/low/close/volume/amount/pct_chg）。
    用于日线延迟时的“单点补偿”。
    """
    s = _normalize_spot_symbol(symbol)
    if not s:
        return None
    spot_map = _load_spot_snapshot_map(force_refresh=force_refresh)
    return spot_map.get(s)


# --- 个股 ---


def _fetch_stock_sina_bse(symbol: str, start: str, end: str, adjust: str) -> pd.DataFrame:
    """北交所使用新浪bj代码及复权日线，保留SDK成交量股单位。"""
    import akshare as ak

    frame = ak.stock_zh_a_daily(symbol=f"bj{symbol}", start_date=start, end_date=end, adjust=adjust)
    if frame is None or frame.empty:
        raise RuntimeError("sina bse empty")
    frame = frame.copy().sort_values("date")
    frame["pct_chg"] = pd.to_numeric(frame["close"], errors="coerce").pct_change(fill_method=None) * 100
    if "turnover" in frame.columns:
        frame["turnover"] = pd.to_numeric(frame["turnover"], errors="coerce") * 100
    frame = frame.rename(columns={"date": "日期", "open": "开盘", "high": "最高", "low": "最低", "close": "收盘", "volume": "成交量", "amount": "成交额", "turnover": "换手率", "pct_chg": "涨跌幅"})
    frame["日期"] = pd.to_datetime(frame["日期"], errors="coerce").dt.strftime("%Y-%m-%d")
    if not _has_valid_ohlc(frame):
        raise RuntimeError("sina bse invalid OHLC")
    return frame


def _fetch_stock_akshare(
    symbol: str, start: str, end: str, adjust: str
) -> pd.DataFrame:
    import akshare as ak

    df = ak.stock_zh_a_hist(
        symbol=symbol,
        period="daily",
        start_date=start,
        end_date=end,
        adjust=adjust if adjust else "",
        timeout=15,
    )
    if df is None or df.empty:
        raise RuntimeError("akshare empty")
    if "日期" in df.columns:
        df = df.copy()
        df["日期"] = pd.to_datetime(df["日期"], errors="coerce").dt.strftime("%Y-%m-%d")
    return df


def _fetch_stock_baostock(symbol: str, start: str, end: str) -> pd.DataFrame:
    if symbol.startswith(("600", "601", "603", "605", "688")):
        bs_code = f"sh.{symbol}"
    else:
        bs_code = f"sz.{symbol}"
    start_dash = f"{start[:4]}-{start[4:6]}-{start[6:]}"
    end_dash = f"{end[:4]}-{end[4:6]}-{end[6:]}"
    with _BAOSTOCK_LOCK:
        old_sock_timeout = socket.getdefaulttimeout()
        if _BAOSTOCK_SOCKET_TIMEOUT > 0:
            socket.setdefaulttimeout(_BAOSTOCK_SOCKET_TIMEOUT)
        try:
            with _vendor_output_guard():
                bs = _ensure_baostock_login()
                started = time.monotonic()
                rs = bs.query_history_k_data_plus(
                    bs_code,
                    "date,open,high,low,close,volume,amount,pctChg",
                    start_date=start_dash,
                    end_date=end_dash,
                    frequency="d",
                    adjustflag="2",  # 前复权
                )
                if rs.error_code != "0":
                    raise RuntimeError(f"baostock: {rs.error_msg}")
                rows: list[list[str]] = []
                while rs.next():
                    if (
                        _BAOSTOCK_MAX_SECONDS > 0
                        and (time.monotonic() - started) > _BAOSTOCK_MAX_SECONDS
                    ):
                        raise TimeoutError(
                            f"baostock hard timeout > {_BAOSTOCK_MAX_SECONDS:.2f}s"
                        )
                    rows.append(rs.get_row_data())
        finally:
            socket.setdefaulttimeout(old_sock_timeout)
    if not rows:
        raise RuntimeError("baostock empty")
    df = pd.DataFrame(rows, columns=rs.fields)
    df = df.rename(
        columns={
            "date": "日期",
            "open": "开盘",
            "high": "最高",
            "low": "最低",
            "close": "收盘",
            "volume": "成交量",
            "amount": "成交额",
            "pctChg": "涨跌幅",
        }
    )
    df["日期"] = pd.to_datetime(df["日期"], errors="coerce").dt.strftime("%Y-%m-%d")
    for c in ["开盘", "最高", "最低", "收盘", "成交量", "成交额", "涨跌幅"]:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce")
    df["换手率"] = pd.NA
    df["振幅"] = pd.NA
    return df


def _baostock_logout_on_exit() -> None:
    global _BAOSTOCK_LOGGED
    with _BAOSTOCK_LOCK:
        bs = _BAOSTOCK_MODULE
        if not _BAOSTOCK_LOGGED or bs is None:
            return
        try:
            bs.logout()
        except BaseException:
            pass
        _BAOSTOCK_LOGGED = False


def _ensure_baostock_login():
    """
    进程内复用 baostock 会话，避免每只股票 login/logout 导致大量开销与阻塞日志。
    运行特性说明：该会话在当前 Python 进程生命周期内复用，并由 atexit 在进程退出时回收。
    若未来改为长生命周期守护进程/热重载模式，需要关注其“跨任务复用”行为是否符合预期。
    """
    global _BAOSTOCK_LOGGED, _BAOSTOCK_EXIT_HOOKED, _BAOSTOCK_MODULE
    with _BAOSTOCK_LOCK:
        import baostock as bs

        _BAOSTOCK_MODULE = bs
        if _BAOSTOCK_LOGGED:
            return bs

        lg = bs.login()
        if lg.error_code != "0":
            raise RuntimeError(f"baostock login: {lg.error_msg}")
        _BAOSTOCK_LOGGED = True

        if not _BAOSTOCK_EXIT_HOOKED:
            atexit.register(_baostock_logout_on_exit)
            _BAOSTOCK_EXIT_HOOKED = True
        return bs


def _fetch_stock_efinance(symbol: str, start: str, end: str) -> pd.DataFrame:
    # Streamlit Cloud / 只读部署环境下，efinance 在 import 阶段会尝试写 site-packages/efinance/data。
    # 这里做一次兼容导入：临时忽略该 mkdir 的 PermissionError，随后把缓存目录重定向到 /tmp。
    import pathlib
    import tempfile

    orig_mkdir = pathlib.Path.mkdir

    def _patched_mkdir(self, *args, **kwargs):
        try:
            return orig_mkdir(self, *args, **kwargs)
        except PermissionError:
            path_text = str(self)
            if (
                "site-packages" in path_text
                and "efinance" in path_text
                and "data" in path_text
            ):
                return None
            raise

    pathlib.Path.mkdir = _patched_mkdir
    try:
        import efinance as ef
        import efinance.config as ef_cfg
    except (PermissionError, FileNotFoundError) as e:
        _debug_source_fail("efinance_patch", e)
    finally:
        pathlib.Path.mkdir = orig_mkdir

    cache_dir = Path(tempfile.gettempdir()) / "efinance-cache"
    try:
        cache_dir.mkdir(parents=True, exist_ok=True)
    except Exception:
        pass
    ef_cfg.DATA_DIR = cache_dir
    ef_cfg.SEARCH_RESULT_CACHE_PATH = str(cache_dir / "search-cache.json")

    # 额外抑制 efinance 内部对 site-packages 下 data 目录的硬编码访问尝试导致的 FileNotFoundError
    # 这种错误通常发生在 Python 3.13 + Streamlit Cloud 环境下

    # fqt: 0 不复权, 1 前复权, 2 后复权
    fqt = 1  # 默认前复权
    result = ef.stock.get_quote_history(symbol, beg=start, end=end, klt=101, fqt=fqt)
    if isinstance(result, dict):
        df = result.get(str(symbol))
    else:
        df = result
    if df is None or (hasattr(df, "empty") and df.empty):
        raise RuntimeError("efinance empty")

    # efinance 不同版本列名可能带单位后缀，如：涨跌幅(%)、成交额(元)
    df = df.copy()

    def _rename_prefix(std: str) -> None:
        if std in df.columns:
            return
        for c in df.columns:
            if str(c).startswith(std):
                df.rename(columns={c: std}, inplace=True)
                return

    # 日期列兼容
    if "日期" not in df.columns:
        for c in df.columns:
            if str(c).endswith("日期") or "日期" in str(c):
                df.rename(columns={c: "日期"}, inplace=True)
                break

    for std in [
        "开盘",
        "最高",
        "最低",
        "收盘",
        "成交量",
        "成交额",
        "涨跌幅",
        "换手率",
        "振幅",
    ]:
        _rename_prefix(std)
    # efinance: 日期, 开盘, 收盘, 最高, 最低, 成交量, 成交额, 振幅, 涨跌幅, 换手率
    out_cols = [
        "日期",
        "开盘",
        "最高",
        "最低",
        "收盘",
        "成交量",
        "成交额",
        "涨跌幅",
        "换手率",
        "振幅",
    ]
    for c in ["日期", "开盘", "最高", "最低", "收盘", "成交量", "成交额", "涨跌幅"]:
        if c not in df.columns:
            raise RuntimeError(f"efinance missing column {c}")
    for c in ["换手率", "振幅"]:
        if c not in df.columns:
            df = df.assign(**{c: pd.NA})
    df["日期"] = pd.to_datetime(df["日期"]).dt.strftime("%Y-%m-%d")
    return df[out_cols].copy()


def _repair_us_close(frame: pd.DataFrame, symbol: str, target: date) -> None:
    """Yahoo 多日行情缺收盘时，仅用同日、已收盘的完整前复权日线替换占位行。"""
    from utils.trading_clock import resolve_end_calendar_day_for_market

    if not re.fullmatch(r"[A-Z][A-Z0-9-]*", symbol) or target > resolve_end_calendar_day_for_market("us"):
        return
    mask = frame["日期"].eq(target.isoformat())
    if mask.sum() != 1 or not frame.loc[mask, "收盘"].isna().all():
        return
    import yfinance as yf

    ticker = yf.Ticker(symbol)
    daily = ticker.history(period="1d", interval="1d", auto_adjust=True, actions=True, timeout=8)
    if len(daily) != 1 or daily.index[0].date() != target:
        return
    bar = daily.iloc[0]
    values = [float(bar[key]) for key in ("Open", "High", "Low", "Close", "Volume")]
    if not all(isfinite(value) and value > 0 for value in values):
        return
    opening, high, low, close, _ = values
    if not low <= close <= high:
        return
    if not low <= opening <= high:
        # 日线有时漏掉开盘成交。只在完整美东常规时段逐根核实后使用分时极值。
        bars = ticker.history(period="1d", interval="15m", prepost=False, auto_adjust=True, timeout=8)
        expected = pd.date_range(f"{target} 09:30", periods=26, freq="15min", tz="America/New_York")
        if not bars.index.equals(expected):
            return
        prices = bars[["Open", "High", "Low", "Close"]].apply(pd.to_numeric, errors="coerce")
        if not (prices.gt(0) & prices.lt(float("inf"))).all().all():
            return
        if (prices["High"] < prices[["Open", "Close"]].max(axis=1)).any() or (
            prices["Low"] > prices[["Open", "Close"]].min(axis=1)
        ).any():
            return
        if prices["Open"].iloc[0] != opening or prices["High"].max() < high or prices["Low"].min() > low:
            return
        values[1:3] = [prices["High"].max(), prices["Low"].min()]
        frame.attrs["verified_intraday_range"] = target.isoformat()
    frame.loc[mask, ["开盘", "最高", "最低", "收盘", "成交量"]] = values
    if bar.get("Stock Splits", 0) > 0:
        frame.attrs["split_dates"] = sorted(set(frame.attrs.get("split_dates", [])) | {target.isoformat()})
    frame.attrs["single_day_repair"] = target.isoformat()


def _fetch_stock_yfinance(
    symbol: str,
    start: str,
    end: str,
) -> pd.DataFrame:
    try:
        import yfinance as yf
    except Exception as e:
        raise RuntimeError(f"yfinance unavailable: {e}")

    start_ts = pd.to_datetime(f"{start[:4]}-{start[4:6]}-{start[6:8]}", errors="coerce")
    end_req_ts = pd.to_datetime(f"{end[:4]}-{end[4:6]}-{end[6:8]}", errors="coerce")
    if pd.isna(start_ts):
        raise RuntimeError("invalid start date")
    if pd.isna(end_req_ts):
        raise RuntimeError("invalid end date")
    if start_ts > end_req_ts:
        raise RuntimeError("start date after end date")

    start_iso = start_ts.strftime("%Y-%m-%d")
    end_iso = end_req_ts.strftime("%Y-%m-%d")

    # US/HK 的节假日边界、小区间缺口补拉时，直接按原始起止请求偶发 empty。
    # 这里向前后各扩几天抓取，再裁剪回目标区间，提升稳定性。
    fetch_start_ts = start_ts - pd.Timedelta(days=7)
    # yfinance 的 end 为开区间，+1 天可覆盖 end 当天；这里额外再留缓冲。
    fetch_end_ts = end_req_ts + pd.Timedelta(days=3)

    df = yf.download(
        str(symbol).strip(),
        start=fetch_start_ts.strftime("%Y-%m-%d"),
        end=fetch_end_ts.strftime("%Y-%m-%d"),
        interval="1d",
        auto_adjust=True,
        actions=True,
        threads=False,
        progress=False,
    )
    if df is None or df.empty:
        first_trade = yahoo_first_trade_date(symbol)
        if first_trade is not None and end_req_ts.date() < first_trade:
            raise BeforeListingRange(first_trade)
        raise RuntimeError("yfinance empty")

    work = df.copy()
    work.columns = [c[0] if isinstance(c, tuple) else c for c in work.columns]
    work = work.reset_index()
    date_col = (
        "Date"
        if "Date" in work.columns
        else ("index" if "index" in work.columns else None)
    )
    if date_col is None:
        raise RuntimeError("yfinance missing date column")

    work = work.rename(
        columns={
            date_col: "日期",
            "Open": "开盘",
            "High": "最高",
            "Low": "最低",
            "Close": "收盘",
            "Volume": "成交量",
        }
    )
    if "Stock Splits" in work.columns:
        splits = pd.to_numeric(work["Stock Splits"], errors="coerce").fillna(0)
        work.attrs["split_dates"] = pd.to_datetime(work.loc[splits.ne(0), "日期"]).dt.strftime("%Y-%m-%d").tolist()
    required = ["日期", "开盘", "最高", "最低", "收盘", "成交量"]
    for col in required:
        if col not in work.columns:
            raise RuntimeError(f"yfinance missing column {col}")
    work["日期"] = pd.to_datetime(work["日期"], errors="coerce").dt.strftime("%Y-%m-%d")
    work = work.loc[
        (work["日期"] >= start_iso) & (work["日期"] <= end_iso)
    ].copy()
    if work.empty:
        first_trade = yahoo_first_trade_date(symbol)
        if first_trade is not None and end_req_ts.date() < first_trade:
            raise BeforeListingRange(first_trade)
        raise RuntimeError("yfinance empty after date filter")
    if work["日期"].min() > start_iso:
        first_trade = yahoo_first_trade_date(symbol)
        if first_trade is not None:
            work.attrs["listing_date"] = first_trade.isoformat()
            work.attrs["listing_date_source"] = "Yahoo firstTradeDate"
    for col in ["开盘", "最高", "最低", "收盘", "成交量"]:
        work[col] = pd.to_numeric(work[col], errors="coerce")

    if pd.isna(work["收盘"].iloc[-1]):
        _repair_us_close(work, symbol, end_req_ts.date())
    work["成交额"] = work["收盘"] * work["成交量"]
    work["涨跌幅"] = work["收盘"].pct_change(fill_method=None) * 100.0
    work["换手率"] = pd.NA
    base = work["收盘"].shift(1)
    work["振幅"] = (work["最高"] - work["最低"]) / base.replace(0, pd.NA) * 100.0

    return work[
        [
            "日期",
            "开盘",
            "最高",
            "最低",
            "收盘",
            "成交量",
            "成交额",
            "涨跌幅",
            "换手率",
            "振幅",
        ]
    ].copy()


def _fetch_index_yfinance(code: str, start: str, end: str) -> pd.DataFrame:
    frame = _fetch_stock_yfinance(code, start, end)
    if frame is None or frame.empty:
        raise RuntimeError("yfinance index empty")
    return frame.rename(
        columns={
            "日期": "date",
            "开盘": "open",
            "最高": "high",
            "最低": "low",
            "收盘": "close",
            "成交量": "volume",
            "涨跌幅": "pct_chg",
        }
    )[["date", "open", "high", "low", "close", "volume", "pct_chg"]].copy()


def _cn_index_to_yfinance_symbol(code: str) -> str:
    code_s = str(code or "").strip().upper()
    if not code_s:
        raise ValueError("empty CN index code")
    if code_s.endswith((".SS", ".SZ")):
        return code_s
    if "." in code_s:
        base, suffix = code_s.split(".", 1)
        suffix = suffix.upper()
        if suffix in {"SH", "SS"}:
            return f"{base}.SS"
        if suffix == "SZ":
            return f"{base}.SZ"
    if code_s.isdigit() and len(code_s) == 6:
        return f"{code_s}.SZ" if code_s.startswith("399") else f"{code_s}.SS"
    return code_s


def _cn_stock_to_yfinance_symbol(symbol: str) -> str:
    code_s = str(symbol or "").strip().upper()
    if code_s.endswith((".SS", ".SZ")):
        return code_s
    if "." in code_s:
        base, suffix = code_s.split(".", 1)
        suffix = suffix.upper()
        if suffix in {"SH", "SS"}:
            return f"{base}.SS"
        if suffix == "SZ":
            return f"{base}.SZ"
    digits = "".join(ch for ch in code_s if ch.isdigit())
    if len(digits) != 6:
        return ""
    if digits.startswith(("600", "601", "603", "605", "688")):
        return f"{digits}.SS"
    if digits.startswith(("000", "001", "002", "003", "300", "301")):
        return f"{digits}.SZ"
    return ""


def _cn_index_yfinance_has_sufficient_history(
    frame: pd.DataFrame,
    *,
    start: str,
    end: str,
) -> bool:
    if frame is None or frame.empty:
        return False
    if len(frame) >= 2:
        return True
    start_dt = pd.to_datetime(start, format="%Y%m%d", errors="coerce")
    end_dt = pd.to_datetime(end, format="%Y%m%d", errors="coerce")
    if pd.isna(start_dt) or pd.isna(end_dt):
        return len(frame) >= 1
    requested_days = (end_dt - start_dt).days + 1
    if requested_days <= 3:
        return len(frame) >= 1
    return False


def _fetch_stock_tickflow(
    symbol: str, start: str, end: str, adjust: str
) -> pd.DataFrame:
    """
    TickFlow 日线主链路（优先级最高）。
    输出列与主链路保持一致：日期, 开盘, 最高, 最低, 收盘, 成交量, 成交额, 涨跌幅, 换手率, 振幅
    """
    client = _get_tickflow_client()
    if client is None:
        raise RuntimeError("TICKFLOW_API_KEY 未配置")

    try:
        start_d = datetime.strptime(start, "%Y%m%d").date()
        end_d = datetime.strptime(end, "%Y%m%d").date()
    except Exception as e:
        raise RuntimeError(f"tickflow date parse failed: {start}..{end}") from e
    if end_d < start_d:
        raise RuntimeError(f"tickflow invalid range: {start}..{end}")

    cn_tz = timezone(timedelta(hours=8))
    start_dt = datetime.combine(start_d, datetime.min.time(), tzinfo=cn_tz)
    end_dt = datetime.combine(end_d + timedelta(days=1), datetime.min.time(), tzinfo=cn_tz) - timedelta(
        milliseconds=1
    )
    start_ms = int(start_dt.timestamp() * 1000)
    end_ms = int(end_dt.timestamp() * 1000)

    day_span = (end_d - start_d).days + 1
    count = min(max(day_span * 2 + 16, 64), _TICKFLOW_DAILY_MAX_COUNT)
    adjust_norm = str(adjust or "").strip().lower()
    adjust_map = {
        "": "none",
        "none": "none",
        "qfq": "forward",
        "forward": "forward",
        "hfq": "backward",
        "backward": "backward",
    }
    tick_adjust = adjust_map.get(adjust_norm, "forward")

    _wait_tickflow_daily_slot()
    df = client.get_klines(
        symbol=symbol,
        period="1d",
        count=count,
        intraday=False,
        start_time_ms=start_ms,
        end_time_ms=end_ms,
        adjust=tick_adjust,
    )
    if df is None or df.empty:
        raise RuntimeError("tickflow empty")

    start_iso = start_d.isoformat()
    end_iso = end_d.isoformat()
    out = df[(df["date"] >= start_iso) & (df["date"] <= end_iso)].copy()
    if out.empty:
        raise RuntimeError("tickflow empty in range")

    close = pd.to_numeric(out.get("close"), errors="coerce")
    prev_close = pd.to_numeric(out.get("prev_close"), errors="coerce")
    prev_ref = prev_close.where(prev_close > 0)
    if prev_ref.notna().sum() == 0:
        prev_ref = close.shift(1)
    pct = (close / prev_ref - 1.0) * 100.0
    amp = (pd.to_numeric(out.get("high"), errors="coerce") - pd.to_numeric(out.get("low"), errors="coerce")) / prev_ref * 100.0

    volume = pd.to_numeric(out.get("volume"), errors="coerce")
    amount = pd.to_numeric(out.get("amount"), errors="coerce")
    lot_mask = (volume > 0) & (amount > 0) & (close > 0) & (((amount / volume) / close).between(30.0, 300.0))
    volume = volume.where(~lot_mask, volume * 100.0)

    result = pd.DataFrame(
        {
            "日期": out["date"],
            "开盘": pd.to_numeric(out.get("open"), errors="coerce"),
            "最高": pd.to_numeric(out.get("high"), errors="coerce"),
            "最低": pd.to_numeric(out.get("low"), errors="coerce"),
            "收盘": close,
            "成交量": volume,
            "成交额": amount,
            "涨跌幅": pct,
            "换手率": pd.NA,
            "振幅": amp,
        }
    )
    return result[
        [
            "日期",
            "开盘",
            "最高",
            "最低",
            "收盘",
            "成交量",
            "成交额",
            "涨跌幅",
            "换手率",
            "振幅",
        ]
    ].copy()


def _fetch_stock_tickflow_global(
    symbol: str,
    start: str,
    end: str,
    adjust: str,
    *,
    market: Literal["cn", "us", "hk"] = "cn",
) -> pd.DataFrame:
    market_norm = str(market or "cn").strip().lower()
    if market_norm == "cn":
        return _fetch_stock_tickflow(symbol, start, end, adjust)

    client = _get_tickflow_client()
    if client is None:
        raise RuntimeError("TickFlow API key 未配置（支持 TICKFLOW_API_KEY / TIKFLOW_API_KEY）")

    try:
        start_d = datetime.strptime(start, "%Y%m%d").date()
        end_d = datetime.strptime(end, "%Y%m%d").date()
    except Exception as e:
        raise RuntimeError(f"tickflow date parse failed: {start}..{end}") from e
    if end_d < start_d:
        raise RuntimeError(f"tickflow invalid range: {start}..{end}")

    day_span = (end_d - start_d).days + 1
    count = min(max(day_span * 2 + 16, 64), _TICKFLOW_DAILY_MAX_COUNT)
    adjust_norm = str(adjust or "").strip().lower()
    adjust_map = {
        "": "none",
        "none": "none",
        "qfq": "forward",
        "forward": "forward",
        "hfq": "backward",
        "backward": "backward",
    }
    tick_adjust = adjust_map.get(adjust_norm, "forward")

    _wait_tickflow_daily_slot()
    df = client.get_klines(
        symbol=str(symbol).strip().upper(),
        period="1d",
        count=count,
        intraday=False,
        adjust=tick_adjust,
    )
    if df is None or df.empty:
        raise RuntimeError("tickflow empty")

    start_iso = start_d.isoformat()
    end_iso = end_d.isoformat()
    out = df[(df["date"] >= start_iso) & (df["date"] <= end_iso)].copy()
    if out.empty:
        raise RuntimeError("tickflow empty in range")

    close = pd.to_numeric(out.get("close"), errors="coerce")
    prev_close = pd.to_numeric(out.get("prev_close"), errors="coerce")
    prev_ref = prev_close.where(prev_close > 0)
    if prev_ref.notna().sum() == 0:
        prev_ref = close.shift(1)
    pct = (close / prev_ref - 1.0) * 100.0
    amp = (
        pd.to_numeric(out.get("high"), errors="coerce")
        - pd.to_numeric(out.get("low"), errors="coerce")
    ) / prev_ref * 100.0

    volume = pd.to_numeric(out.get("volume"), errors="coerce")
    amount = pd.to_numeric(out.get("amount"), errors="coerce")
    lot_mask = (volume > 0) & (amount > 0) & (close > 0) & (((amount / volume) / close).between(30.0, 300.0))
    volume = volume.where(~lot_mask, volume * 100.0)

    result = pd.DataFrame(
        {
            "日期": out["date"],
            "开盘": pd.to_numeric(out.get("open"), errors="coerce"),
            "最高": pd.to_numeric(out.get("high"), errors="coerce"),
            "最低": pd.to_numeric(out.get("low"), errors="coerce"),
            "收盘": close,
            "成交量": volume,
            "成交额": amount,
            "涨跌幅": pct,
            "换手率": pd.NA,
            "振幅": amp,
        }
    )
    return result[
        [
            "日期",
            "开盘",
            "最高",
            "最低",
            "收盘",
            "成交量",
            "成交额",
            "涨跌幅",
            "换手率",
            "振幅",
        ]
    ].copy()


def fetch_stock_hist(
    symbol: str,
    start: str | date,
    end: str | date,
    adjust: Literal["", "qfq", "hfq"] = "qfq",
    market: Literal["cn", "us", "hk"] = "cn",
    *,
    required_dates: list[date] | None = None,
) -> pd.DataFrame:
    """
    个股日线：A 股 yfinance 优先，失败时回退 tickflow/tencent/akshare/baostock/efinance。
    北交所优先新浪bj日线，失败回退tickflow；跳过不支持北交所的BaoStock。
    US/HK 个股优先 yfinance，失败回退 tickflow。
    required_dates由维护入口提供；缺少必需交易日时继续尝试下一数据源。
    可用环境变量按需禁用数据源：
    - DATA_SOURCE_DISABLE_YFINANCE=1
    - DATA_SOURCE_DISABLE_TICKFLOW=1
    - DATA_SOURCE_DISABLE_TENCENT=1
    - DATA_SOURCE_DISABLE_AKSHARE=1
    - DATA_SOURCE_DISABLE_BAOSTOCK=1
    - DATA_SOURCE_DISABLE_EFINANCE=1
    返回列：日期, 开盘, 最高, 最低, 收盘, 成交量, 成交额, 涨跌幅, 换手率, 振幅
    """
    market_norm = str(market or "cn").strip().lower()
    if market_norm not in {"cn", "us", "hk"}:
        raise ValueError(f"unsupported market: {market}")

    start_s = (
        start.strftime("%Y%m%d")
        if isinstance(start, date)
        else str(start).replace("-", "")
    )
    end_s = (
        end.strftime("%Y%m%d") if isinstance(end, date) else str(end).replace("-", "")
    )

    request_id = uuid4().hex
    request_started = time.monotonic()
    attempt_number = 0

    def trace(event: str, **fields: Any) -> None:
        if _DATA_SOURCE_DEBUG:
            logger = structlog.wrap_logger(
                structlog.PrintLogger(file=sys.stdout),
                processors=[structlog.processors.JSONRenderer(ensure_ascii=False)],
            )
            logger.info(
                event, request_id=request_id, process_id=os.getpid(), market=market_norm, symbol=symbol,
                start=start_s, end=end_s, adjust=adjust,
                timestamp=datetime.now(ZoneInfo("Asia/Shanghai")).isoformat(), **fields,
            )

    def fetch(source: str, function: Callable[..., pd.DataFrame], *args: Any, **kwargs: Any) -> pd.DataFrame:
        nonlocal attempt_number
        attempt_number += 1
        started = time.monotonic()
        trace("data_source_attempt", source=source, attempt=attempt_number)
        try:
            frame = function(*args, **kwargs)
        except Exception as exc:
            # 不输出上游异常原文，避免请求 URL/鉴权信息进入 Actions 日志。
            text = str(exc).lower()
            reason = (
                "missing_required_dates" if "missing required trading dates" in text
                else "empty_data" if "empty" in text or "no data" in text
                else "timeout" if isinstance(exc, TimeoutError) or "timeout" in text
                else "rate_limited" if "429" in text or "too many requests" in text
                else "provider_error"
            )
            trace("data_source_failure", source=source, attempt=attempt_number,
                  error_type=type(exc).__name__, reason=reason,
                  elapsed_ms=round((time.monotonic() - started) * 1000, 2))
            raise
        trace("data_source_returned", source=source, attempt=attempt_number,
              rows=0 if frame is None else len(frame.index),
              elapsed_ms=round((time.monotonic() - started) * 1000, 2))
        return frame

    def checked(frame: pd.DataFrame, source: str) -> pd.DataFrame:
        if required_dates:
            columns = ["开盘", "最高", "最低", "收盘", "成交量"]
            if frame is None or frame.empty or not {"日期", *columns}.issubset(frame.columns):
                trace("data_source_rejected", source=source, reason="empty_or_invalid_schema")
                raise RuntimeError("missing required trading dates: empty or invalid schema")
            numeric = frame[columns].apply(pd.to_numeric, errors="coerce")
            valid = numeric.notna().all(axis=1) & numeric["成交量"].ge(0)
            if market_norm == "us":
                valid &= numeric.gt(0).all(axis=1) & numeric.lt(float("inf")).all(axis=1)
                valid &= numeric["最低"].le(numeric[["开盘", "收盘"]].min(axis=1))
                valid &= numeric["最高"].ge(numeric[["开盘", "收盘"]].max(axis=1))
            present = set(pd.to_datetime(frame.loc[valid, "日期"], errors="coerce").dt.date)
            missing = sorted(set(required_dates) - present)
            if missing:
                trace("data_source_rejected", source=source, reason="missing_required_dates", missing_count=len(missing), missing_dates=[str(day) for day in missing[:5]])
                raise RuntimeError(f"missing required trading dates: {','.join(str(day) for day in missing[:5])}")
        trace("data_source_selected", source=source, rows=0 if frame is None else len(frame.index), attempts=attempt_number, elapsed_ms=round((time.monotonic() - request_started) * 1000, 2))
        return _tag_source(frame, source)

    if _DATA_SOURCE_DEBUG:
        trace("data_source_request", required_date_count=len(required_dates or []),
              tickflow_configured=bool(os.getenv("TICKFLOW_API_KEY") or os.getenv("TIKFLOW_API_KEY")),
              disabled_sources=[name.lower() for name in ("YFINANCE", "TICKFLOW", "TENCENT", "AKSHARE", "BAOSTOCK", "EFINANCE")
                                if os.getenv(f"DATA_SOURCE_DISABLE_{name}", "").strip().lower() in {"1", "true", "yes", "on"}])

    if market_norm in {"us", "hk"}:
        failed_sources: list[str] = []
        failed_details: list[str] = []
        disable_tickflow = os.getenv("DATA_SOURCE_DISABLE_TICKFLOW", "").strip().lower() in {
            "1",
            "true",
            "yes",
            "on",
        }
        for _ in range(2 if market_norm == "us" else 1):
            try:
                yf_frame = fetch("yfinance", _fetch_stock_yfinance, symbol, start_s, end_s)
                if not _has_valid_ohlc(yf_frame):
                    raise RuntimeError("yfinance returned no valid OHLC rows")
                return checked(yf_frame, "yfinance")
            except BeforeListingRange:
                raise
            except Exception as e:
                _debug_source_fail(f"yfinance({market_norm})", e)
                failed_sources.append("yfinance")
                failed_details.append(f"yfinance={_compact_error(e)}")

        if disable_tickflow:
            failed_sources.append("tickflow(disabled)")
            failed_details.append("tickflow=disabled_by_env")
        elif not (
            os.getenv("TICKFLOW_API_KEY", "").strip()
            or os.getenv("TIKFLOW_API_KEY", "").strip()
        ):
            failed_sources.append("tickflow(unconfigured)")
            failed_details.append("tickflow=api_key_missing")
        else:
            try:
                return checked(
                    fetch("tickflow", _fetch_stock_tickflow_global,
                        symbol,
                        start_s,
                        end_s,
                        adjust,
                        market=market_norm,
                    ),
                    "tickflow",
                )
            except Exception as e:
                _debug_source_fail(f"tickflow({market_norm})", e)
                failed_sources.append("tickflow")
                failed_details.append(f"tickflow={_compact_error(e)}")

        if market_norm == "us" and not disable_tickflow:
            try:
                from integrations.us_tickflow_free import fetch_us_tickflow_free

                return checked(fetch("tickflow_free", fetch_us_tickflow_free, symbol, start_s, end_s), "tickflow_free")
            except Exception as e:
                failed_details.append(f"tickflow_free={type(e).__name__}")

        detail_suffix = (
            f" 失败详情：{'；'.join(failed_details[:4])}。" if failed_details else ""
        )
        raise RuntimeError(
            f"{market_norm.upper()} stock fetch failed [symbol:{symbol}, range:{start_s}..{end_s}]："
            f"已尝试 Yahoo、TickFlow 及可用的免费备用源，均无可用 K 线数据。{detail_suffix}"
        )

    failed_sources: list[str] = []
    failed_details: list[str] = []
    disable_akshare = os.getenv("DATA_SOURCE_DISABLE_AKSHARE", "").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }
    disable_yfinance = os.getenv("DATA_SOURCE_DISABLE_YFINANCE", "").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }
    disable_tickflow = os.getenv("DATA_SOURCE_DISABLE_TICKFLOW", "").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }
    disable_baostock = os.getenv("DATA_SOURCE_DISABLE_BAOSTOCK", "").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }
    disable_efinance = os.getenv(
        "DATA_SOURCE_DISABLE_EFINANCE", ""
    ).strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }

    # 1. yfinance 优先，避免 A 股全量 funnel 卡在 tushare。
    if disable_yfinance:
        failed_sources.append("yfinance(disabled)")
        failed_details.append("yfinance=disabled_by_env")
    else:
        yf_symbol = _cn_stock_to_yfinance_symbol(symbol)
        if not yf_symbol:
            failed_sources.append("yfinance(unsupported_symbol)")
            failed_details.append("yfinance=unsupported_cn_symbol")
        else:
            try:
                return checked(
                    fetch("yfinance", _fetch_stock_yfinance, yf_symbol, start_s, end_s), "yfinance"
                )
            except BeforeListingRange:
                raise
            except Exception as e:
                _debug_source_fail("yfinance(cn)", e)
                failed_sources.append("yfinance")
                failed_details.append(f"yfinance={_compact_error(e)}")

    # 北交所先用新浪日线；失败再进入TickFlow限频队列，避免全池日更被串行化。
    if not disable_akshare and str(symbol).startswith(("4", "8", "92")):
        try:
            return checked(fetch("sina_bse", _fetch_stock_sina_bse, symbol, start_s, end_s, adjust), "sina_bse")
        except Exception as exc:
            _debug_source_fail("sina(bse)", exc)
            failed_sources.append("sina_bse")
            failed_details.append(f"sina_bse={_compact_error(exc)}")

    # 2. tickflow（固定 qfq）
    if disable_tickflow:
        failed_sources.append("tickflow(disabled)")
        failed_details.append("tickflow=disabled_by_env")
    elif not (
        os.getenv("TICKFLOW_API_KEY", "").strip()
        or os.getenv("TIKFLOW_API_KEY", "").strip()
    ):
        failed_sources.append("tickflow(unconfigured)")
        failed_details.append("tickflow=api_key_missing(支持 TICKFLOW_API_KEY / TIKFLOW_API_KEY)")
    else:
        try:
            return checked(
                fetch("tickflow", _fetch_stock_tickflow, symbol, start_s, end_s, adjust),
                "tickflow",
            )
        except Exception as e:
            _debug_source_fail("tickflow", e)
            failed_sources.append("tickflow")
            failed_details.append(f"tickflow={_compact_error(e)}")

    # 腾讯原始日线配合新浪比例因子，不把腾讯等差复权混入现有历史。
    if os.getenv("DATA_SOURCE_DISABLE_TENCENT", "").strip().lower() in {"1", "true", "yes", "on"}:
        failed_sources.append("tencent(disabled)")
        failed_details.append("tencent=disabled_by_env")
    elif str(symbol).startswith(("4", "8", "92")):
        failed_sources.append("tencent(unsupported_bse)")
        failed_details.append("tencent=unsupported_bse")
    else:
        try:
            return checked(fetch("tencent", _fetch_stock_tencent, symbol, start_s, end_s, adjust), "tencent")
        except Exception as exc:
            _debug_source_fail("tencent", exc)
            failed_sources.append("tencent")
            failed_details.append(f"tencent={_compact_error(exc)}")

    # 3. akshare
    if disable_akshare:
        failed_sources.append("akshare(disabled)")
        failed_details.append("akshare=disabled_by_env")
    else:
        for attempt in range(1, _AKSHARE_RETRY_TIMES + 1):
            try:
                return checked(
                    fetch("akshare", _fetch_stock_akshare, symbol, start_s, end_s, adjust), "akshare"
                )
            except ModuleNotFoundError as e:
                _debug_source_fail("akshare", e)
                failed_sources.append(f"akshare(缺少依赖 {e.name})")
                failed_details.append(f"akshare={_compact_error(e)}")
                break
            except Exception as e:
                _debug_source_fail("akshare", e)
                if attempt < _AKSHARE_RETRY_TIMES and _is_retryable_akshare_error(e):
                    time.sleep(max(_AKSHARE_RETRY_SLEEP_SECONDS, 0.0))
                    continue
                failed_sources.append("akshare")
                failed_details.append(f"akshare={_compact_error(e)}")
                break

    # 4. baostock (仅前复权)
    baostock_circuit_open, baostock_circuit_note = _baostock_circuit_state()
    if disable_baostock:
        failed_sources.append("baostock(disabled)")
        failed_details.append("baostock=disabled_by_env")
    elif str(symbol).startswith(("4", "8", "92")):
        # BaoStock只提供沪深代码，不能把北交所代码拼成sz并占用串行会话。
        failed_sources.append("baostock(unsupported_bse)")
        failed_details.append("baostock=unsupported_bse")
    elif baostock_circuit_open:
        note = baostock_circuit_note or "circuit_open"
        failed_sources.append("baostock(circuit_open)")
        failed_details.append(f"baostock={note}")
    else:
        started = time.monotonic()
        try:
            df = fetch("baostock", _fetch_stock_baostock, symbol, start_s, end_s)
            elapsed = time.monotonic() - started
            if _BAOSTOCK_MAX_SECONDS > 0 and elapsed > _BAOSTOCK_MAX_SECONDS:
                raise TimeoutError(
                    f"baostock slow={elapsed:.2f}s > {_BAOSTOCK_MAX_SECONDS:.2f}s"
                )
            _baostock_mark_success()
            return checked(df, "baostock")
        except ModuleNotFoundError as e:
            _debug_source_fail("baostock", e)
            _baostock_mark_failure(_compact_error(e))
            failed_sources.append(f"baostock(未安装: {e.name})")
            failed_details.append(f"baostock={_compact_error(e)}")
        except Exception as e:
            _debug_source_fail("baostock", e)
            if str(e) == "baostock empty":
                # 成功连接但该区间无成交，不应熔断其他正常股票的备用源。
                _baostock_mark_success()
            else:
                _baostock_mark_failure(_compact_error(e))
            failed_sources.append("baostock")
            failed_details.append(f"baostock={_compact_error(e)}")

    # 5. efinance (仅前复权)
    if disable_efinance:
        failed_sources.append("efinance(disabled)")
        failed_details.append("efinance=disabled_by_env")
    else:
        try:
            return checked(
                fetch("efinance", _fetch_stock_efinance, symbol, start_s, end_s), "efinance"
            )
        except ModuleNotFoundError as e:
            _debug_source_fail("efinance", e)
            failed_sources.append(f"efinance(未安装: {e.name})")
            failed_details.append(f"efinance={_compact_error(e)}")
        except Exception as e:
            _debug_source_fail("efinance", e)
            failed_sources.append("efinance")
            failed_details.append(f"efinance={_compact_error(e)}")

    detail_suffix = (
        f" 失败详情：{'；'.join(failed_details[:4])}。" if failed_details else ""
    )
    hint = _network_hint_from_details(failed_details)
    hint_suffix = f" 诊断提示：{hint}" if hint else ""
    terminal_cause = (
        "疑似上游网络或行情源瞬时异常。"
        if hint
        else "请检查该标的是否已退市或处于长期停牌期。"
    )
    raise RuntimeError(
        f"数据拉取全线失败 [标:{symbol}, 范围:{start_s}..{end_s}, 复权:{adjust}]：已尝试 {'→'.join(failed_sources)}，"
        f"均无可用 K 线数据。{terminal_cause}{detail_suffix}{hint_suffix}"
    )


# --- 大盘指数 ---


def _fetch_index_sina(code: str, start: str, end: str) -> pd.DataFrame:
    """东财不可用时读取新浪同一指数，按请求区间截取，不用ETF替代。"""
    import akshare as ak

    yf_symbol = _cn_index_to_yfinance_symbol(code)
    digits, suffix = yf_symbol.rsplit(".", 1)
    frame = ak.stock_zh_index_daily(symbol=f"{'sh' if suffix == 'SS' else 'sz'}{digits}")
    if frame is None or frame.empty:
        raise RuntimeError("sina index empty")
    frame = frame.copy()
    frame["date"] = pd.to_datetime(frame["date"], errors="coerce").dt.strftime("%Y-%m-%d")
    for col in ("open", "high", "low", "close", "volume"):
        frame[col] = pd.to_numeric(frame[col], errors="coerce")
    frame = frame.sort_values("date").drop_duplicates("date", keep="last")
    frame["pct_chg"] = frame["close"].pct_change(fill_method=None) * 100
    lower = pd.to_datetime(start, format="%Y%m%d").strftime("%Y-%m-%d")
    upper = pd.to_datetime(end, format="%Y%m%d").strftime("%Y-%m-%d")
    return frame.loc[frame["date"].between(lower, upper)].reset_index(drop=True)


def _fetch_index_tencent(code: str, start: str, end: str) -> pd.DataFrame:
    """腾讯同一指数历史备用源，SDK的amount实际为成交量（手），统一为股。"""
    import akshare as ak

    digits, suffix = _cn_index_to_yfinance_symbol(code).rsplit(".", 1)
    frame = ak.stock_zh_index_daily_tx(
        symbol=f"{'sh' if suffix == 'SS' else 'sz'}{digits}",
        start_date=start,
        end_date=end,
    )
    if frame is None or frame.empty:
        raise RuntimeError("tencent index empty")
    frame = frame.copy().sort_values("date").drop_duplicates("date", keep="last")
    for col in ("open", "high", "low", "close", "amount"):
        frame[col] = pd.to_numeric(frame[col], errors="coerce")
    frame["volume"] = frame["amount"] * 100
    frame["pct_chg"] = frame["close"].pct_change(fill_method=None) * 100
    return frame[["date", "open", "high", "low", "close", "volume", "pct_chg"]]


def _fetch_index_akshare(code: str, start: str, end: str) -> pd.DataFrame:
    """akshare 大盘指数日线 fallback（tushare 不可用时自动降级）。"""
    import akshare as ak

    df = ak.index_zh_a_hist(
        symbol=code,
        period="daily",
        start_date=start,
        end_date=end,
    )
    if df is None or df.empty:
        raise RuntimeError("akshare 大盘指数返回空数据")
    df = df.rename(
        columns={
            "日期": "date",
            "开盘": "open",
            "最高": "high",
            "最低": "low",
            "收盘": "close",
            "成交量": "volume",
            "涨跌幅": "pct_chg",
        }
    )
    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.strftime("%Y-%m-%d")
    for c in ["open", "high", "low", "close", "volume", "pct_chg"]:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce")
    return df[["date", "open", "high", "low", "close", "volume", "pct_chg"]].copy()


def fetch_index_hist(
    code: str,
    start: str | date,
    end: str | date,
    *,
    market: Literal["cn", "us", "hk"] = "cn",
    min_rows: int = 1,
    required_end: date | None = None,
) -> pd.DataFrame:
    """
    大盘指数日线：A股依次尝试Yahoo、东财、新浪、腾讯；US/HK 使用Yahoo。
    min_rows/required_end供日常基准任务拒绝过短或过时的上游响应。
    返回列：date, open, high, low, close, volume, pct_chg（小写，供 step2 使用）
    """
    start_s = (
        start.strftime("%Y%m%d")
        if isinstance(start, date)
        else str(start).replace("-", "")
    )
    end_s = (
        end.strftime("%Y%m%d") if isinstance(end, date) else str(end).replace("-", "")
    )

    market_norm = str(market or "cn").strip().lower()
    if min_rows < 1:
        raise ValueError("min_rows must be positive")

    def checked(frame: pd.DataFrame) -> pd.DataFrame:
        if frame is None or frame.empty or "date" not in frame.columns:
            raise RuntimeError("index empty or missing date")
        dates = pd.to_datetime(frame["date"], errors="coerce")
        filtered = frame.loc[dates.between(pd.to_datetime(start_s), pd.to_datetime(end_s))].copy()
        filtered["date"] = pd.to_datetime(filtered["date"]).dt.strftime("%Y-%m-%d")
        filtered = filtered.sort_values("date").drop_duplicates("date", keep="last").reset_index(drop=True)
        if len(filtered) < min_rows:
            raise RuntimeError(f"index insufficient history rows={len(filtered)}, minimum={min_rows}")
        if required_end and filtered["date"].max() < required_end.isoformat():
            raise RuntimeError(f"index stale latest={filtered['date'].max()}, required={required_end}")
        return filtered

    if market_norm in {"us", "hk"}:
        try:
            return checked(_fetch_index_yfinance(str(code).strip(), start_s, end_s))
        except Exception as e:
            _debug_source_fail("yfinance(index)", e)
            raise RuntimeError(f"{market_norm.upper()} index {code} fetch failed via yfinance: {_compact_error(e)}") from e

    yfinance_symbol = _cn_index_to_yfinance_symbol(code)
    try:
        frame = _fetch_index_yfinance(yfinance_symbol, start_s, end_s)
        if _cn_index_yfinance_has_sufficient_history(
            frame,
            start=start_s,
            end=end_s,
        ):
            checked_frame = checked(frame)
            vols = pd.to_numeric(checked_frame["volume"], errors="coerce")
            # Yahoo 对 000001.SS / 399001.SZ 的历史日线与当日日线存在 1000~10000 倍量纲断层（数十万 vs 数十亿股），拒绝入库并切东财/新浪。
            if len(vols.dropna()) >= 5 and (vols.min() <= 0 or float(vols.max()) / max(float(vols.median()), 1.0) > 100.0):
                raise RuntimeError(f"yfinance CN index volume unit cliff max/median={float(vols.max()) / max(float(vols.median()), 1.0):.1f}")
            return checked_frame
        raise RuntimeError(
            f"yfinance insufficient history rows={len(frame)} for range {start_s}..{end_s}"
        )
    except Exception as e1:
        _debug_source_fail("yfinance(index:cn)", e1)
        errors = [f"yfinance={_compact_error(e1)}"]

    try:
        return checked(_fetch_index_akshare(code, start_s, end_s))
    except Exception as e2:
        _debug_source_fail("akshare(index)", e2)
        errors.append(f"eastmoney={_compact_error(e2)}")

    try:
        return checked(_fetch_index_sina(code, start_s, end_s))
    except Exception as exc:
        _debug_source_fail("sina(index)", exc)
        errors.append(f"sina={_compact_error(exc)}")

    try:
        return checked(_fetch_index_tencent(code, start_s, end_s))
    except Exception as exc:
        _debug_source_fail("tencent(index)", exc)
        errors.append(f"tencent={_compact_error(exc)}")

    raise RuntimeError(
        f"大盘指数 {code} 拉取失败：已尝试 yfinance({yfinance_symbol}) -> akshare(东财) -> sina -> tencent。失败详情：{'；'.join(errors)}"
    )


# --- 行业 & 市值批量获取（仅缓存） ---

_DATA_CACHE_DIR = Path(__file__).resolve().parent.parent / "data"
_SECTOR_CACHE = _DATA_CACHE_DIR / "yahoo_sector_map_cache.json"
_MARKET_CAP_CACHE = _DATA_CACHE_DIR / "market_cap_cache.json"
_SECTOR_CACHE_TTL = int(os.getenv("SECTOR_CACHE_TTL_SECONDS", str(7 * 24 * 60 * 60)))
_MARKET_CAP_CACHE_TTL = int(
    os.getenv("MARKET_CAP_CACHE_TTL_SECONDS", str(24 * 60 * 60))
)


def _atomic_write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_name: str | None = None
    try:
        with NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=str(path.parent),
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as tmp:
            json.dump(payload, tmp, ensure_ascii=False)
            tmp.flush()
            os.fsync(tmp.fileno())
            tmp_name = tmp.name
        os.replace(tmp_name, path)
        tmp_name = None
    finally:
        if tmp_name and os.path.exists(tmp_name):
            try:
                os.remove(tmp_name)
            except Exception:
                pass


def _ts_code_to_symbol(ts_code: str) -> str:
    """000001.SZ -> 000001"""
    return ts_code.split(".")[0] if "." in ts_code else ts_code


def fetch_sector_map() -> dict[str, str]:
    """
    全市场 symbol/code -> Yahoo 统一行业映射。仅使用本地缓存。
    CN 返回 6 位代码键；HK/US 返回 Yahoo 符号键。
    """
    try:
        from integrations.sector_map_yfinance import sector_map_from_cache

        return sector_map_from_cache()
    except Exception as e:
        _debug_source_fail("sector_cache_read", e)
    return {}


def fetch_industry_map() -> dict[str, str]:
    """
    全市场 symbol/code -> Yahoo 统一细分行业映射。仅使用本地缓存。
    CN 返回 6 位代码键；HK/US 返回 Yahoo 符号键。
    """
    try:
        from integrations.sector_map_yfinance import industry_map_from_cache

        return industry_map_from_cache()
    except Exception as e:
        _debug_source_fail("industry_cache_read", e)
    return {}


def fetch_market_cap_map(*, market: str = "cn") -> dict[str, float]:
    """
    市值映射（单位：CNY 亿元等价值）。
    CN 优先 Yahoo 统一缓存，缺失时回退旧本地缓存；
    HK/US 使用 Yahoo 统一缓存。
    """
    market_norm = str(market or "cn").strip().lower()
    if market_norm in {"cn", "hk", "us"}:
        try:
            from integrations.sector_map_yfinance import market_cap_map_from_cache

            yahoo_map = market_cap_map_from_cache(market=market_norm)
            if yahoo_map or market_norm != "cn":
                return yahoo_map
        except Exception as e:
            _debug_source_fail("market_cap_yahoo_cache_read", e)

    if market_norm != "cn":
        return {}

    try:
        if (
            _MARKET_CAP_CACHE.exists()
            and (time.time() - _MARKET_CAP_CACHE.stat().st_mtime)
            < _MARKET_CAP_CACHE_TTL
        ):
            with open(_MARKET_CAP_CACHE, "r", encoding="utf-8") as f:
                return {k: float(v) for k, v in json.load(f).items()}
    except Exception as e:
        _debug_source_fail("market_cap_cache_read", e)

    try:
        if _MARKET_CAP_CACHE.exists():
            with open(_MARKET_CAP_CACHE, "r", encoding="utf-8") as f:
                return {k: float(v) for k, v in json.load(f).items()}
    except Exception as e:
        _debug_source_fail("market_cap_cache_fallback_read", e)
    return {}
