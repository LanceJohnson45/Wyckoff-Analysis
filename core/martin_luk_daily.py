"""纯日 K 版 Martin Luk 盘后扫描与次日突破触发引擎（无分时依赖）。

将 codex/stock-research 的 Martin Luk 筛选层（EMA9/21/50、ATR14、ADR20、RS20、
成熟趋势回调与早期突破首回踩）与日线级入场触发（D+1 突破 D 日最高价 + D 日低点结构止损）
解耦为纯函数模块，供盘后扫描和本地 PostgreSQL 历史回测复用。
"""

from __future__ import annotations

from dataclasses import dataclass
from math import isfinite
from typing import Any

import numpy as np
import pandas as pd


@dataclass(frozen=True)
class MartinDailyConfig:
    """日 K 版 Martin Luk 策略参数（显式区分 A 股/美股风控阈值）。"""

    market: str = "us"
    ema_fast: int = 9
    ema_mid: int = 21
    ema_slow: int = 50
    slope_window: int = 5
    atr_window: int = 14
    adr_window: int = 20
    rs_window: int = 20
    pullback_window: int = 5
    breakout_window: int = 60
    breakout_recency: int = 20
    recent_window: int = 3
    base_window: int = 10
    support_atr: float = 0.75
    extension_atr: float = 3.0
    contraction_ratio: float = 0.75
    min_adr_pct: float = 3.5
    max_gap_up_pct: float = 0.04
    max_stop_pct: float = 0.065
    max_stop_atr: float = 1.35
    hold_sessions: int = 5
    t_plus_1: bool = False

    @classmethod
    def for_market(cls, market: str) -> MartinDailyConfig:
        if market == "cn":
            return cls(market="cn", min_adr_pct=3.0, max_gap_up_pct=0.035, max_stop_pct=0.06, t_plus_1=True)
        return cls(market="us", min_adr_pct=4.0, max_gap_up_pct=0.04, max_stop_pct=0.07, t_plus_1=False)


def _finite(val: Any) -> float | None:
    try:
        out = float(val)
    except (TypeError, ValueError):
        return None
    return out if isfinite(out) else None


def compute_martin_factors(frame: pd.DataFrame, cfg: MartinDailyConfig) -> pd.DataFrame:
    """计算纯日线 Martin 因子；严格单向计算，无未来数据泄漏。"""
    df = frame.sort_values("date").reset_index(drop=True).copy()
    close, high, low, volume = df["close"], df["high"], df["low"], df["volume"]
    df["ema_fast"] = close.ewm(span=cfg.ema_fast, adjust=False).mean()
    df["ema_middle"] = close.ewm(span=cfg.ema_mid, adjust=False).mean()
    df["ema_slow"] = close.ewm(span=cfg.ema_slow, adjust=False).mean()

    prev_close = close.shift()
    tr = pd.concat([high - low, (high - prev_close).abs(), (low - prev_close).abs()], axis=1).max(axis=1)
    df["atr"] = tr.rolling(cfg.atr_window).mean()
    df["adr"] = ((high / low.replace(0, np.nan) - 1.0) * 100.0).rolling(cfg.adr_window).mean()
    df["return_rs"] = close.pct_change(cfg.rs_window, fill_method=None) * 100.0

    r_win, b_win = cfg.recent_window, cfg.base_window
    base_range = (high - low).shift(r_win).rolling(b_win).mean().replace(0, np.nan)
    base_vol = volume.shift(r_win).rolling(b_win).mean().replace(0, np.nan)
    df["range_ratio"] = (high - low).rolling(r_win).mean() / base_range
    df["volume_ratio"] = volume.rolling(r_win).mean() / base_vol
    df["extension"] = (close - df["ema_middle"]) / df["atr"].replace(0, np.nan)
    df["breakout_level"] = high.shift().rolling(cfg.breakout_window).max()
    df["breakout"] = close > df["breakout_level"]

    trend = (df["ema_fast"] > df["ema_middle"]) & (df["ema_middle"] > df["ema_slow"]) & (close >= df["ema_middle"])
    for col in ("ema_fast", "ema_middle", "ema_slow"):
        trend &= df[col] > df[col].shift(cfg.slope_window)
    df["trend"] = trend
    return df


def _pick_support(df: pd.DataFrame, cfg: MartinDailyConfig, platform: float | None = None) -> dict[str, Any] | None:
    """只选收盘下方的有效支撑；同距离优先 platform -> ema_middle -> ema_fast。"""
    latest = df.iloc[-1]
    atr = _finite(latest["atr"])
    if not atr or atr <= 0:
        return None
    candidates: list[dict[str, Any]] = []
    levels = [
        ("platform", platform),
        ("ema_middle", _finite(latest["ema_middle"])),
        ("ema_fast", _finite(latest["ema_fast"])),
    ]
    for priority, (kind, level) in enumerate(levels):
        if level is None or level <= 0:
            continue
        dist_atr = abs(float(latest["low"]) - level) / atr
        rising = kind == "platform" or platform is None or level > float(df.iloc[-cfg.slope_window - 1][kind])
        if level <= float(latest["close"]) and dist_atr <= cfg.support_atr and rising:
            candidates.append(
                {
                    "kind": kind,
                    "price": round(level, 4),
                    "distance_atr": round(dist_atr, 4),
                    "close_distance": float(latest["close"]) - level,
                    "priority": priority,
                }
            )
    if not candidates:
        return None
    candidates.sort(key=lambda item: (item["close_distance"], item["priority"]))
    return candidates[0]


def _retest_episodes(after: pd.DataFrame, support: dict[str, Any], platform: float, cfg: MartinDailyConfig) -> int:
    kind = support["kind"]
    levels = pd.Series(platform, index=after.index) if kind == "platform" else after[kind]
    touched = ((after["low"] - levels).abs() <= cfg.support_atr * after["atr"]) & (after["close"] >= levels)
    return int((touched & ~touched.shift(fill_value=False)).sum())


def _eval_mature(df: pd.DataFrame, cfg: MartinDailyConfig) -> dict[str, Any] | None:
    latest, prev = df.iloc[-1], df.iloc[-2]
    support = _pick_support(df, cfg)
    if not support or not bool(latest["trend"]):
        return None
    pullback = float(latest["close"]) < float(df["close"].iloc[-cfg.pullback_window - 1 : -1].max()) or (
        float(latest["low"]) < float(prev["low"]) and float(latest["close"]) < float(prev["high"])
    )
    ext = _finite(latest["extension"])
    if not pullback or ext is None or ext > cfg.extension_atr:
        return None
    return {"branch": "mature", "support": support}


def _eval_early(df: pd.DataFrame, cfg: MartinDailyConfig) -> dict[str, Any] | None:
    latest = df.iloc[-1]
    window = df.iloc[-cfg.breakout_recency : -1]
    events = window.index[window["breakout"]].tolist()
    if not events:
        return None
    event_idx = events[-1]
    platform = _finite(df.loc[event_idx, "breakout_level"])
    if platform is None:
        return None
    after = df.loc[event_idx + 1 :]
    if bool((after["close"] < platform - cfg.support_atr * after["atr"]).any()):
        return None
    support = _pick_support(df, cfg, platform=platform)
    if not support:
        return None
    pullback = float(latest["close"]) < float(df.loc[event_idx:, "close"].max())
    ext = _finite(latest["extension"])
    if not pullback or ext is None or ext > cfg.extension_atr:
        return None
    if _retest_episodes(after, support, platform, cfg) != 1:
        return None
    return {"branch": "early", "support": support, "breakout_date": str(df.loc[event_idx, "date"])}


def scan_martin_daily(
    df: pd.DataFrame,
    cfg: MartinDailyConfig,
    *,
    bench_rs_return: float | None = None,
    symbol: str = "",
) -> dict[str, Any] | None:
    """对单只股票截断日线执行 Martin 盘后日 K 扫描，返回候选与次日挂单计划。"""
    min_bars = max(cfg.breakout_window + cfg.breakout_recency, cfg.ema_slow + cfg.slope_window + 2)
    if len(df) < min_bars:
        return None
    latest = df.iloc[-1]
    atr = _finite(latest["atr"])
    adr = _finite(latest["adr"])
    close_px = _finite(latest["close"])
    high_px = _finite(latest["high"])
    low_px = _finite(latest["low"])
    if not all(v and v > 0 for v in (atr, adr, close_px, high_px, low_px)) or adr < cfg.min_adr_pct:
        return None

    hits = [h for h in (_eval_mature(df, cfg), _eval_early(df, cfg)) if h is not None]
    if not hits:
        return None

    primary = hits[0]
    support = primary["support"]
    stop_price = round(min(low_px, float(support["price"])), 4)
    stop_dist_pct = (high_px - stop_price) / high_px
    stop_dist_atr = (high_px - stop_price) / atr
    if stop_dist_pct <= 0 or stop_dist_pct > cfg.max_stop_pct or stop_dist_atr > cfg.max_stop_atr:
        return None

    ret_rs = _finite(latest["return_rs"])
    rs_20 = round(ret_rs - bench_rs_return, 2) if (ret_rs is not None and bench_rs_return is not None) else None
    rr = _finite(latest["range_ratio"])
    vr = _finite(latest["volume_ratio"])
    contraction = bool(rr is not None and vr is not None and rr <= cfg.contraction_ratio and vr <= 1.0)
    prox = max(0.0, 1.0 - float(support["distance_atr"]) / cfg.support_atr)
    score = round(
        (max(rs_20 or 0.0, -20.0) * 0.6)
        + prox * 30.0
        + (12.0 if contraction else 0.0)
        + (8.0 if len(hits) == 2 else 0.0)
        + min(adr, 12.0) * 1.2,
        2,
    )
    return {
        "symbol": symbol,
        "date": str(latest["date"]),
        "branches": [h["branch"] for h in hits],
        "score": score,
        "close": round(close_px, 4),
        "trigger_high": round(high_px, 4),
        "stop_low": stop_price,
        "stop_dist_pct": round(stop_dist_pct * 100.0, 2),
        "support_kind": support["kind"],
        "support_price": support["price"],
        "adr_20": round(adr, 2),
        "rs_20": rs_20,
        "contraction": contraction,
    }


def simulate_daily_trade(
    signal: dict[str, Any],
    future_bars: list[tuple[str, float, float, float, float]],
    cfg: MartinDailyConfig,
    *,
    entry_mode: str = "breakout_high",
    cost_pct: float = 0.08,
) -> dict[str, Any] | None:
    """用纯日 K 模拟单笔交易：支持 D+1 突破 D.high 触发或 D+1 开盘直买。"""
    if not future_bars:
        return None
    d1_date, d1_open, d1_high, d1_low, d1_close = future_bars[0]
    if d1_open <= 0 or d1_close <= 0:
        return None
    prev_close = float(signal["close"])
    trigger_high = float(signal["trigger_high"])
    stop_price = float(signal["stop_low"])
    if prev_close > 0 and (d1_open / prev_close - 1.0) > cfg.max_gap_up_pct:
        return None

    if entry_mode == "breakout_high":
        if d1_open <= stop_price or d1_high < trigger_high:
            return None
        entry_px = max(d1_open, trigger_high)
    else:
        if d1_open <= stop_price:
            return None
        entry_px = d1_open

    risk_pct = (entry_px - stop_price) / entry_px
    if risk_pct <= 0 or risk_pct > cfg.max_stop_pct:
        return None

    exit_px, exit_date, reason = d1_close, d1_date, f"hold_{cfg.hold_sessions}d"
    held = 0
    for idx, (b_date, b_open, _b_high, b_low, b_close) in enumerate(future_bars[: cfg.hold_sessions]):
        held = idx + 1
        exit_px, exit_date = b_close, b_date
        if cfg.t_plus_1 and idx == 0:
            continue
        if idx > 0 and b_open <= stop_price:
            exit_px, exit_date, reason = b_open, b_date, "gap_stop_loss"
            break
        if (not cfg.t_plus_1) and b_low <= stop_price:
            exit_px, exit_date, reason = stop_price, b_date, "stop_loss"
            break
        if b_close <= stop_price:
            exit_px, exit_date, reason = b_close, b_date, "stop_loss"
            break

    gross_ret = (exit_px / entry_px - 1.0) * 100.0
    net_ret = gross_ret - cost_pct
    r_mult = (net_ret / 100.0) / risk_pct
    return {
        "symbol": signal["symbol"],
        "signal_date": signal["date"],
        "entry_date": d1_date,
        "exit_date": exit_date,
        "entry_px": round(entry_px, 4),
        "exit_px": round(exit_px, 4),
        "stop_px": round(stop_price, 4),
        "risk_pct": round(risk_pct * 100.0, 2),
        "net_return_pct": round(net_ret, 2),
        "r_multiple": round(r_mult, 2),
        "held_sessions": held,
        "reason": reason,
    }
