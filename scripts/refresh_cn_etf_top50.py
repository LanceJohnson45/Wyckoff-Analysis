"""维护 A 股主流成交额 Top 50 非货币 ETF 列表，并从腾讯拉取前复权历史日 K 写入 PostgreSQL。"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import time
import urllib.request
from pathlib import Path
from typing import Any

EM_ETF_URL = (
    "https://push2.eastmoney.com/api/qt/clist/get"
    "?pn=1&pz=120&po=1&np=1&ut=bd1d9ddb04089700cf9c27f6f7426281"
    "&fltt=2&invt=2&fid=f6&fs=b:MK0021,b:MK0022,b:MK0023,b:MK0024"
    "&fields=f12,f14,f2,f3,f5,f6"
)
MONEY_ETF_KEYWORDS = (
    "添益",
    "日利",
    "货币",
    "现金",
    "快线",
    "保证金",
    "理财",
    "收益",
    "短融",
    "国债",
    "政金债",
    "城投债",
    "可转债",
)
DEFAULT_UNIVERSE_PATH = Path(__file__).resolve().parents[1] / "data" / "market_universes" / "cn_etf_top50.json"


def _is_money_or_bond_etf(code: str, name: str) -> bool:
    if code.startswith(("511", "15900")):
        return True
    return any(kw in name for kw in MONEY_ETF_KEYWORDS)


def fetch_top50_etfs(limit: int = 50) -> list[dict[str, Any]]:
    req = urllib.request.Request(
        EM_ETF_URL,
        headers={"User-Agent": "Mozilla/5.0", "Referer": "https://quote.eastmoney.com/"},
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        payload = json.loads(resp.read().decode("utf-8", errors="ignore"))
    diff = (payload.get("data") or {}).get("diff") or []
    result: list[dict[str, Any]] = []
    seen: set[str] = set()
    for row in diff:
        code = str(row.get("f12") or "").strip()
        name = str(row.get("f14") or "").strip()
        if len(code) != 6 or not code.isdigit() or not name or code in seen:
            continue
        if _is_money_or_bond_etf(code, name):
            continue
        seen.add(code)
        turnover = float(row.get("f6") or 0.0)
        result.append(
            {
                "code": code,
                "name": name,
                "exchange": "SH" if code.startswith(("5", "6")) else "SZ",
                "turnover_yi": round(turnover / 1e8, 2),
            }
        )
        if len(result) >= limit:
            break
    return result


def fetch_tencent_etf_bars(code: str, count: int = 500) -> list[tuple[Any, ...]]:
    prefix = "sh" if code.startswith(("5", "6")) else "sz"
    tc_sym = f"{prefix}{code}"
    url = f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={tc_sym},day,,,{count},qfq"
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=15) as resp:
        payload = json.loads(resp.read().decode("utf-8", errors="ignore"))
    node = (payload.get("data") or {}).get(tc_sym) or {}
    bars = node.get("qfqday") or node.get("day") or []
    rows: list[tuple[Any, ...]] = []
    prev_close: float | None = None
    for r in bars:
        if not isinstance(r, list) or len(r) < 6:
            continue
        d = str(r[0])[:10]
        o, c, h, l, vol_lots = float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5])
        if c <= 0 or l <= 0:
            continue
        vol_shares = vol_lots * 100.0
        amt = round(vol_shares * c, 2)
        pct = round((c / prev_close - 1.0) * 100.0, 4) if prev_close and prev_close > 0 else None
        prev_close = c
        rows.append((code, "qfq", d, o, h, l, c, vol_shares, amt, pct))
    return rows


def _upsert_via_psql(rows: list[tuple[Any, ...]], container: str, db_user: str, db_name: str) -> int:
    if not rows:
        return 0
    lines = [
        "INSERT INTO public.stock_hist_cache (symbol, adjust, date, open, high, low, close, volume, amount, pct_chg, updated_at) VALUES"
    ]
    vals = []
    for sym, adj, d, o, h, l, c, vol, amt, pct in rows:
        pct_sql = "NULL" if pct is None else f"{pct:.4f}"
        vals.append(f"('{sym}','{adj}','{d}',{o:.4f},{h:.4f},{l:.4f},{c:.4f},{vol:.2f},{amt:.2f},{pct_sql},now())")
    lines.append(",\n".join(vals))
    lines.append(
        "ON CONFLICT (symbol, adjust, date) DO UPDATE SET "
        "open=EXCLUDED.open, high=EXCLUDED.high, low=EXCLUDED.low, close=EXCLUDED.close, "
        "volume=EXCLUDED.volume, amount=EXCLUDED.amount, pct_chg=EXCLUDED.pct_chg, updated_at=now();"
    )
    sql = "\n".join(lines)
    subprocess.run(
        ["docker", "exec", "-i", container, "psql", "-U", db_user, "-d", db_name, "-q"],
        input=sql,
        text=True,
        check=True,
    )
    return len(rows)


def _load_or_refresh_universe(path: Path, limit: int, refresh_list: bool) -> list[dict[str, Any]]:
    if refresh_list or not path.exists():
        try:
            etfs = fetch_top50_etfs(limit)
            if etfs:
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(json.dumps(etfs, ensure_ascii=False, indent=2), encoding="utf-8")
                return etfs
        except Exception as exc:
            print(f"[etf-top50] refresh list failed, falling back to cache: {exc}")
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))[:limit]
    raise RuntimeError("无法获取 A 股 Top 50 ETF 列表且本地缓存不存在")


def _load_held_etfs(container: str, db_user: str) -> list[dict[str, Any]]:
    """自动合并用户持仓中所有 6 位 A 股 ETF 代码，确保个人持仓 ETF 始终有日 K。"""
    try:
        out = subprocess.check_output(
            [
                "docker",
                "exec",
                container,
                "psql",
                "-U",
                db_user,
                "-d",
                "wyckoff_personal",
                "-t",
                "-A",
                "-F",
                "|",
                "-c",
                "SELECT DISTINCT code, COALESCE(name, '') FROM personal.portfolio_positions WHERE code ~ '^(15|51|56|58)[0-9]{4}$'",
            ],
            text=True,
            timeout=10,
        )
    except Exception:
        return []
    held: list[dict[str, Any]] = []
    for line in out.splitlines():
        parts = line.strip().split("|")
        if parts and len(parts[0]) == 6 and parts[0].isdigit():
            held.append(
                {
                    "code": parts[0],
                    "name": parts[1] if len(parts) > 1 else "",
                    "exchange": "SH" if parts[0].startswith(("5", "6")) else "SZ",
                }
            )
    return held


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days", type=int, default=30, help="每只 ETF 拉取的交易日数（首次补历史传 500）")
    parser.add_argument("--limit", type=int, default=50)
    parser.add_argument("--universe", type=Path, default=DEFAULT_UNIVERSE_PATH)
    parser.add_argument("--refresh-list", action="store_true", help="刷新成交额 Top 50 ETF 名单")
    parser.add_argument("--sleep", type=float, default=0.15)
    parser.add_argument("--container", default=os.getenv("PG_DOCKER_CONTAINER", "1Panel-postgresql-yNCR"))
    parser.add_argument("--db-user", default=os.getenv("PG_USER", "user_wfzeJD"))
    parser.add_argument("--db-name", default=os.getenv("PG_DATABASE", "wcykoff1"))
    args = parser.parse_args()

    etfs = _load_or_refresh_universe(args.universe, args.limit, args.refresh_list)
    seen = {str(x["code"]) for x in etfs}
    for extra in _load_held_etfs(args.container, args.db_user):
        if extra["code"] not in seen:
            etfs.append(extra)
            seen.add(extra["code"])
    total_rows = 0
    ok_cnt = 0
    for idx, item in enumerate(etfs, 1):
        code = str(item["code"])
        try:
            bars = fetch_tencent_etf_bars(code, count=args.days)
            if bars:
                total_rows += _upsert_via_psql(bars, args.container, args.db_user, args.db_name)
                ok_cnt += 1
        except Exception as exc:
            print(f"[etf-top50] {idx}/{len(etfs)} {code} {item.get('name', '')} failed: {exc}")
        if args.sleep > 0:
            time.sleep(args.sleep)
    print(f"[etf-top50] done ok={ok_cnt}/{len(etfs)} rows={total_rows} days={args.days}")
    return 0 if ok_cnt > 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
