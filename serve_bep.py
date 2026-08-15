"""HTTP 服务器：静态页面 + BEP 边界 JSON + Deribit 3m K 线。

配合 collect_dte_boundaries.py（后台 3m 采样）与 dte_tv.html（前端 TradingView
Lightweight Charts 图表）使用。

端点:
    /                  → dte_tv.html
    /currencies        → 可选 USDC linear 标的
    /bep?currency=BTC  → BEP 边界时序 JSON（读分标的 CSV）
    /klines?currency=BTC&limit=5000 → Deribit USDC linear 3m K 线
    /spot?currency=BTC → 最新现货价
用法: uv run python serve_bep.py [--data-dir PATH]

注: K 线用 Deribit 而非 Binance —— Binance fapi 在本机网络不可达，且 Deribit
    与 BEP/现货同源，价格口径一致。服务器用多线程，单个慢请求不阻塞整体。
"""

from __future__ import annotations

import argparse
import csv
import json
import mimetypes
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import TextIOWrapper
from pathlib import Path
from threading import Lock
from typing import Any, cast
from urllib.parse import parse_qs, urlparse

import requests

if hasattr(sys.stdout, "reconfigure"):
    stdout = cast(TextIOWrapper, sys.stdout)
    stdout.reconfigure(encoding="utf-8", errors="replace")

ROOT = Path(__file__).resolve().parent
DEFAULT_DATA_DIR = ROOT
data_dir = DEFAULT_DATA_DIR
DERIBIT_TV = "https://www.deribit.com/api/v2/public/get_tradingview_chart_data"
PORT = 8766
HOST = "0.0.0.0"
DEFAULT_CURRENCY = "BTC"
SUPPORTED_CURRENCIES = ("BTC", "ETH", "SOL", "XRP", "AVAX")
DEFAULT_KLINES_LIMIT = 5_000
MAX_KLINES_LIMIT = 20_000
STATIC_SUFFIXES = {".css", ".html", ".js"}

# K 线缓存（Deribit 可达，缓存减少请求；TTL 15s 兼顾实时性）
_KLINES_CACHE: dict[tuple[str, int], dict[str, Any]] = {}
_KLINES_LOCK = Lock()
_KLINES_TTL = 15.0


def _floor180(ts: str) -> int:
    """采样时间戳对齐到 3m K 线 open time（秒），让 BEP 点贴到对应 K 线。"""
    dt = datetime.strptime(ts, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    return (int(dt.timestamp()) // 180) * 180


def currency_csv_path(currency: str) -> Path:
    return data_dir / f"dte_boundaries_{currency}_USDC.csv"


def validate_currency(value: str) -> str:
    currency = value.upper()
    if currency not in SUPPORTED_CURRENCIES:
        supported = ", ".join(SUPPORTED_CURRENCIES)
        raise ValueError(f"currency 必须是以下标的之一: {supported}")
    return currency


def bep_payload(currency: str) -> dict[str, list[dict[str, Any]]]:
    """读 CSV，输出 Lightweight Charts line series 格式（全部到期日 + 活跃标记）。

    已到期的到期日不再下发新数据，但历史点保留，前端以灰色显示、标记「已结算」，
    不删除——避免「昨天的数据消失」的错觉。
    """
    grouped: dict[tuple[str, str], list[dict[str, str]]] = defaultdict(list)
    spot_by_ts: dict[str, float] = {}
    try:
        with currency_csv_path(currency).open(newline="", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                try:
                    grouped[(r["expiry"], r["side"])].append(r)
                    spot_by_ts[r["ts_utc"]] = float(r["spot"])
                except (KeyError, TypeError, ValueError):
                    # 采集器追加文件时，忽略尚未写完的行。
                    continue
    except FileNotFoundError:
        pass

    # 活跃到期日 = 最后一次采样出现的 expiry 集合（到期结算后采集器自动顺延）。
    active_exps: set[str] = set()
    last_ts = max(
        (r["ts_utc"] for rows in grouped.values() for r in rows),
        default=None,
    )
    if last_ts is not None:
        active_exps = {
            exp
            for (exp, _), rows in grouped.items()
            for r in rows
            if r["ts_utc"] == last_ts
        }

    series = []
    ordered_groups = sorted(
        grouped.items(),
        key=lambda kv: (kv[0][0], kv[0][1] == "call"),
    )
    for (exp, side), rows in ordered_groups:
        series.append({
            "expiry": exp, "side": side,
            "active": exp in active_exps,
            "points": [
                {"time": _floor180(r["ts_utc"]), "value": float(r["bep"])}
                for r in rows
            ],
        })
    spot = [{"time": _floor180(t), "value": v} for t, v in sorted(spot_by_ts.items())]
    return {"series": series, "spot": spot}


def klines_payload(currency: str, limit: int) -> list[dict[str, Any]]:
    """Deribit USDC linear perpetual 3m K 线（标准 OHLCV）。"""
    now = time.time()
    cache_key = (currency, limit)
    with _KLINES_LOCK:
        cached = _KLINES_CACHE.get(cache_key)
        if cached and now - cached["ts"] < _KLINES_TTL:
            return cached["data"]

    now_ms = int(now * 1000)
    start_ms = now_ms - limit * 180 * 1000  # limit 根 3m 往前推
    r = requests.get(DERIBIT_TV, params={
        "instrument_name": f"{currency}_USDC-PERPETUAL",
        "resolution": "3",
        "start_timestamp": start_ms,
        "end_timestamp": now_ms,
    }, timeout=15)
    r.raise_for_status()
    res = r.json().get("result", {})

    ticks = res.get("ticks", [])
    o = res.get("open", [])
    h = res.get("high", [])
    l = res.get("low", [])
    c = res.get("close", [])
    v = res.get("volume", [])
    out = []
    for i, t in enumerate(ticks):
        # Deribit 无成交的 bar 会返回 null，跳过。
        if o[i] is None or h[i] is None or l[i] is None or c[i] is None:
            continue
        out.append({
            "time": int(t) // 1000,
            "open": float(o[i]), "high": float(h[i]),
            "low": float(l[i]), "close": float(c[i]),
            "volume": float(v[i]) if i < len(v) and v[i] else 0.0,
        })
    with _KLINES_LOCK:
        _KLINES_CACHE[cache_key] = {"data": out, "ts": now}
    return out


def spot_payload(currency: str) -> dict[str, float]:
    try:
        with currency_csv_path(currency).open(newline="", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        spot = 0.0
        for row in reversed(rows):
            try:
                spot = float(row["spot"])
                break
            except (KeyError, TypeError, ValueError):
                continue
    except FileNotFoundError:
        spot = 0.0
    return {"spot": spot}


def currencies_payload() -> dict[str, list[dict[str, Any]]]:
    return {
        "currencies": [
            {
                "currency": currency,
                "has_data": currency_csv_path(currency).is_file(),
            }
            for currency in SUPPORTED_CURRENCIES
        ]
    }


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):  # 静默，避免刷屏
        pass

    def _json(self, obj: Any, status: int = 200) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _static(self, path: str) -> None:
        if path == "/":
            path = "/dte_tv.html"
        fp = (ROOT / path.lstrip("/")).resolve()
        # 防目录穿越 + 仅服务明确允许的静态文件。
        if not fp.is_relative_to(ROOT) or fp.suffix not in STATIC_SUFFIXES or not fp.is_file():
            self.send_error(404)
            return
        ctype = mimetypes.guess_type(fp.name)[0] or "application/octet-stream"
        with fp.open("rb") as f:
            body = f.read()
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        u = urlparse(self.path)
        q = parse_qs(u.query)
        try:
            if u.path == "/bep":
                currency = validate_currency(q.get("currency", [DEFAULT_CURRENCY])[0])
                self._json(bep_payload(currency))
            elif u.path == "/klines":
                currency = validate_currency(q.get("currency", [DEFAULT_CURRENCY])[0])
                limit = int(q.get("limit", [str(DEFAULT_KLINES_LIMIT)])[0])
                if not 1 <= limit <= MAX_KLINES_LIMIT:
                    raise ValueError(f"limit 必须在 1 到 {MAX_KLINES_LIMIT} 之间")
                self._json(klines_payload(currency, limit))
            elif u.path == "/spot":
                currency = validate_currency(q.get("currency", [DEFAULT_CURRENCY])[0])
                self._json(spot_payload(currency))
            elif u.path == "/currencies":
                self._json(currencies_payload())
            else:
                self._static(u.path)
        except ValueError as e:
            self._json({"error": str(e)}, status=400)
        except requests.RequestException:
            self._json({"error": "Deribit K 线服务暂不可用"}, status=502)
        except Exception:
            self._json({"error": "服务器内部错误"}, status=500)


def main() -> None:
    global data_dir

    parser = argparse.ArgumentParser(description="BEP 图表 HTTP 服务")
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help="分标的 BEP CSV 目录",
    )
    args = parser.parse_args()

    data_dir = args.data_dir.expanduser().resolve()
    srv = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"服务已启动: http://{HOST}:{PORT}/  | 数据目录: {data_dir}", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n已停止。")
