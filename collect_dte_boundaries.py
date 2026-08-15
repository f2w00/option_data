"""采集 Deribit USDC linear 期权 BEP 边界和 3m K 线到本地 CSV。"""

from __future__ import annotations

import argparse
import csv
import os
import sys
import time
from datetime import datetime, timezone
from io import TextIOWrapper
from pathlib import Path
from typing import Any

import requests

if isinstance(sys.stdout, TextIOWrapper):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

BASE = "https://www.deribit.com/api/v2"
DEFAULT_CURRENCIES = ("BTC", "ETH", "SOL", "XRP", "AVAX")
DEFAULT_MAX_ROWS = 20_000
KLINE_BACKFILL_ROWS = 400
KLINE_MAX_ROWS = 20_000
HEADER = [
    "ts_utc",
    "spot",
    "expiry",
    "side",
    "name",
    "strike",
    "iv_pct",
    "contract_size",
    "premium_per_unit_usdc",
    "premium_usdc",
    "bep",
]
DEFAULT_DATA_DIR = Path(__file__).resolve().parent
KLINE_HEADER = ["time", "open", "high", "low", "close", "volume"]


def get(path: str, params: dict[str, str]) -> Any:
    r = requests.get(f"{BASE}/{path}", params=params, timeout=15)
    r.raise_for_status()
    data = r.json()
    if "error" in data:
        raise RuntimeError(f"Deribit error: {data['error']}")
    return data["result"]


def csv_path(data_dir: Path, currency: str) -> Path:
    return data_dir / f"dte_boundaries_{currency}_USDC.csv"


def kline_csv_path(data_dir: Path, currency: str) -> Path:
    return data_dir / f"klines_{currency}_USDC.csv"


def read_csv_rows(path: Path) -> list[dict[str, str]]:
    try:
        with path.open(newline="", encoding="utf-8") as f:
            return list(csv.DictReader(f))
    except FileNotFoundError:
        return []


def write_csv_rows(path: Path, header: list[str], rows: list[dict[str, Any]]) -> None:
    temp_path = path.with_suffix(f"{path.suffix}.tmp")
    with temp_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=header)
        writer.writeheader()
        writer.writerows(rows)
    os.replace(temp_path, path)


def fetch_klines(currency: str, start_ms: int, end_ms: int) -> list[dict[str, Any]]:
    result = get("public/get_tradingview_chart_data", {
        "instrument_name": f"{currency}_USDC-PERPETUAL",
        "resolution": "3",
        "start_timestamp": str(start_ms),
        "end_timestamp": str(end_ms),
    })
    ticks = result.get("ticks", [])
    opens = result.get("open", [])
    highs = result.get("high", [])
    lows = result.get("low", [])
    closes = result.get("close", [])
    volumes = result.get("volume", [])
    rows: list[dict[str, Any]] = []
    for index, tick in enumerate(ticks):
        if any(values[index] is None for values in (opens, highs, lows, closes)):
            continue
        rows.append({
            "time": int(tick) // 1000,
            "open": float(opens[index]),
            "high": float(highs[index]),
            "low": float(lows[index]),
            "close": float(closes[index]),
            "volume": float(volumes[index]) if index < len(volumes) and volumes[index] else 0.0,
        })
    return rows


def update_klines(data_dir: Path, currency: str) -> int:
    """首次补足 400 根；后续仅拉取并合并最新 bar，最多保留 20000 根。"""
    path = kline_csv_path(data_dir, currency)
    existing = read_csv_rows(path)
    now_ms = int(time.time() * 1000)
    needs_backfill = len(existing) < KLINE_BACKFILL_ROWS
    if needs_backfill:
        start_ms = now_ms - KLINE_BACKFILL_ROWS * 180 * 1000
    else:
        latest_time = int(existing[-1]["time"])
        start_ms = (latest_time - 180) * 1000

    fetched = fetch_klines(currency, start_ms, now_ms)
    merged = {int(row["time"]): row for row in existing}
    merged.update({int(row["time"]): row for row in fetched})
    rows = [merged[key] for key in sorted(merged)]
    if needs_backfill:
        rows = rows[-KLINE_BACKFILL_ROWS:]
    else:
        rows = rows[-KLINE_MAX_ROWS:]
    write_csv_rows(path, KLINE_HEADER, rows)
    return len(rows)


def sample_currency(
    currency: str,
    instruments: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """采集一个标的的最近三个到期日，各一档 OTM put/call。"""
    options = [
        instrument
        for instrument in instruments
        if instrument.get("instrument_type") == "linear"
        and instrument.get("base_currency") == currency
        and instrument.get("settlement_currency") == "USDC"
    ]
    if not options:
        return []

    price_index = str(options[0]["price_index"])
    spot = float(get("public/get_index_price", {"index_name": price_index})["index_price"])
    now_ms = int(time.time() * 1000)
    expiries = sorted(
        {
            int(instrument["expiration_timestamp"])
            for instrument in options
            if int(instrument["expiration_timestamp"]) > now_ms
        }
    )[:3]

    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    rows: list[dict[str, Any]] = []
    for exp_ms in expiries:
        label = datetime.fromtimestamp(exp_ms / 1000, tz=timezone.utc).strftime("%d%b%y").upper()
        expiry_options = [
            instrument
            for instrument in options
            if int(instrument["expiration_timestamp"]) == exp_ms
        ]
        puts = sorted(
            (
                instrument
                for instrument in expiry_options
                if instrument["option_type"] == "put" and float(instrument["strike"]) < spot
            ),
            key=lambda instrument: float(instrument["strike"]),
            reverse=True,
        )
        calls = sorted(
            (
                instrument
                for instrument in expiry_options
                if instrument["option_type"] == "call" and float(instrument["strike"]) > spot
            ),
            key=lambda instrument: float(instrument["strike"]),
        )
        for side, instrument, is_put in (
            ("put", puts[0] if puts else None, True),
            ("call", calls[0] if calls else None, False),
        ):
            if instrument is None:
                continue
            ticker = get("public/ticker", {"instrument_name": str(instrument["instrument_name"])})
            premium_per_unit = float(ticker.get("mark_price") or 0.0)
            contract_size = float(instrument["contract_size"])
            strike = float(instrument["strike"])
            bep = strike - premium_per_unit if is_put else strike + premium_per_unit
            rows.append({
                "ts_utc": ts,
                "spot": round(spot, 8),
                "expiry": label,
                "side": side,
                "name": instrument["instrument_name"],
                "strike": strike,
                "iv_pct": round(float(ticker.get("mark_iv") or 0.0), 3),
                "contract_size": contract_size,
                "premium_per_unit_usdc": premium_per_unit,
                "premium_usdc": round(premium_per_unit * contract_size, 8),
                "bep": round(bep, 8),
            })
    return rows


def append_rows(rows: list[dict[str, Any]], path: Path, max_rows: int) -> None:
    """原子写入最新记录，避免 HTTP 服务读到截断的 CSV。"""
    existing = read_csv_rows(path)
    merged: list[dict[str, Any]] = [*existing, *rows]
    if max_rows:
        merged = merged[-max_rows:]
    write_csv_rows(path, HEADER, merged)


def next_boundary(now: float, interval: int) -> float:
    """下一个 UTC K 线边界（秒）。"""
    return (int(now) // interval + 1) * interval


def parse_currencies(value: str) -> tuple[str, ...]:
    currencies = tuple(part.strip().upper() for part in value.split(",") if part.strip())
    if not currencies:
        raise argparse.ArgumentTypeError("至少指定一个标的")
    return currencies


def main() -> None:
    parser = argparse.ArgumentParser(description="Deribit USDC linear 期权 BEP 采集器")
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help="分标的 CSV 输出目录（默认脚本所在目录）",
    )
    parser.add_argument(
        "--currencies",
        type=parse_currencies,
        default=DEFAULT_CURRENCIES,
        help="采集标的，逗号分隔（默认 BTC,ETH,SOL,XRP,AVAX）",
    )
    parser.add_argument("--interval", type=int, default=180, help="采样间隔秒（默认 180）")
    parser.add_argument(
        "--max-rows",
        type=int,
        default=DEFAULT_MAX_ROWS,
        help="每个 CSV 的最大数据行数，0 表示不限制（默认 20000）",
    )
    parser.add_argument("--once", action="store_true", help="只采一次后退出")
    args = parser.parse_args()

    if args.interval <= 0:
        parser.error("interval 必须大于 0")
    if args.max_rows < 0:
        parser.error("max-rows 不能小于 0")
    data_dir = args.data_dir.expanduser().resolve()
    data_dir.mkdir(parents=True, exist_ok=True)
    print(
        f"采集器启动 | 标的: {', '.join(args.currencies)} | 目录: {data_dir} | "
        f"间隔: {args.interval}s | BEP 每文件最多: {args.max_rows or '不限'} 行 | "
        f"K线最多: {KLINE_MAX_ROWS} 根",
        flush=True,
    )

    while True:
        try:
            instruments = get(
                "public/get_instruments",
                {"currency": "USDC", "kind": "option", "expired": "false"},
            )
            for currency in args.currencies:
                try:
                    rows = sample_currency(currency, instruments)
                    if not rows:
                        print(f"{currency}: 没有可用的 USDC linear 期权", flush=True)
                        continue
                    append_rows(rows, csv_path(data_dir, currency), args.max_rows)
                    kline_count = update_klines(data_dir, currency)
                    expiries = ", ".join(sorted({str(row["expiry"]) for row in rows}))
                    print(
                        f"[{datetime.now(timezone.utc):%Y-%m-%d %H:%M:%SZ}] {currency} "
                        f"采样 {len(rows)} 行 | K线 {kline_count} 根 | "
                        f"现货 {float(rows[0]['spot']):,.4f} | 到期 {expiries}",
                        flush=True,
                    )
                except Exception as e:
                    print(f"[{datetime.now(timezone.utc):%H:%M:%SZ}] {currency} 采样失败: {e}", flush=True)
        except Exception as e:
            print(f"[{datetime.now(timezone.utc):%H:%M:%SZ}] 采样失败: {e}", flush=True)

        if args.once:
            return
        wait = next_boundary(time.time(), args.interval) - time.time() + 0.5
        time.sleep(wait)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n已停止（Ctrl+C）。", flush=True)
