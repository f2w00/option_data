import asyncio
import logging
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Coroutine, Literal

import pandas as pd
from binance import AsyncClient, BinanceSocketManager, Client
from binance.exceptions import ReadLoopClosed

logger = logging.getLogger(__name__)


def _format_str(offset_days: int = 1) -> str:
    return (datetime.now() + timedelta(days=offset_days)).strftime("%y%m%d")


def get_options_mark_price_levels(
    underlying: str = "BTCUSDT",
    instrument: str = "BTC",
    offset_days: int = 1,
    otm_itm: Literal[0, 1] = 0,
):
    """
    calls is sorted ascending while puts is sorted descending
    """
    client = Client()
    calls = []
    puts = []
    strikes = []
    underlying = underlying.upper()
    instrument = instrument.upper()
    time_str = _format_str(offset_days=offset_days)

    index_price = float(client.options_index_price(underlying=underlying)["indexPrice"])
    all_marks = client.options_mark_price()

    for mark in all_marks:
        symbol = mark["symbol"]
        parts = str.split(symbol, "-")
        if parts[0] != instrument or parts[1] != time_str:
            continue
        strike = float(parts[2])
        if parts[3] == "C":
            if otm_itm == 0 and strike < index_price:
                continue
            if otm_itm == 1 and strike > index_price:
                continue
            strikes.append(strike)
            calls.append(strike + float(mark["markPrice"]))
        else:
            if otm_itm == 0 and strike > index_price:
                continue
            if otm_itm == 1 and strike < index_price:
                continue
            strikes.append(strike)
            puts.append(strike - float(mark["markPrice"]))
    calls = sorted(calls)
    puts = sorted(puts, reverse=True)
    strikes = sorted(strikes)
    return calls, puts, strikes


def get_options_add_data(
    underlying: str = "BTCUSDT",
    instrument: str = "BTC",
    offset_days: int = 1,
    otm_itm: Literal[0, 1] = 0,
) -> Callable[[], Coroutine[Any, Any, dict[str, Any]]]:
    underlying, instrument = underlying.upper(), instrument.upper()

    async def add_data():
        calls, puts, strikes = get_options_mark_price_levels(
            underlying=underlying,
            instrument=instrument,
            offset_days=offset_days,
            otm_itm=otm_itm,
        )
        return {
            "omp_calls": calls,
            "omp_puts": puts,
            "omp_strikes": strikes,
        }

    return add_data


def make_on_err(log_path: str = "errors.log") -> Callable[[Any], None]:
    from logging.handlers import RotatingFileHandler

    err_logger = logging.getLogger("errors")
    if not err_logger.handlers:
        handler = RotatingFileHandler(
            log_path, maxBytes=10 * 1024 * 1024, backupCount=3
        )
        handler.setFormatter(logging.Formatter("%(asctime)s | %(message)s"))
        err_logger.addHandler(handler)
    err_logger.setLevel(logging.ERROR)

    def on_err(e: Any):
        err_logger.error("%s: %s", type(e).__name__, e)

    return on_err


def make_on_data(
    parquet_path: str = "data.parquet",
) -> Callable[[dict[str, Any]], Coroutine[Any, Any, None]]:
    async def on_data(frame: dict[str, Any]):
        df = pd.DataFrame([frame])
        if Path(parquet_path).exists():
            existing = pd.read_parquet(parquet_path)
            df = pd.concat([existing, df], ignore_index=True)
        if len(df) > 20000:
            df = df.tail(20000)
        df.to_parquet(parquet_path, index=False)
        logger.info(
            "written %s | rows=%d ts=%d", parquet_path, len(df), frame.get("ts", 0)
        )

    return on_data


async def live_stream(
    on_err: Callable[[Any], None],
    on_data: Callable[[dict[str, Any]], Coroutine[Any, Any, None]],
    add_data: Callable[..., Coroutine[Any, Any, dict[str, Any]]],
    symbol: str,
    interval: str,
):
    client = await AsyncClient.create()
    bm = BinanceSocketManager(client)
    ts = bm.kline_futures_socket(symbol=symbol, interval=interval)
    logger.info("connected: symbol=%s interval=%s", symbol, interval)

    try:
        async with ts as tscm:
            while True:
                try:
                    res = await tscm.recv()

                    if isinstance(res, dict) and res.get("e") == "error":
                        on_err(res)
                        break

                    if isinstance(res, dict) and "k" in res:
                        if res["k"]["x"]:
                            k = res["k"]
                            add_to = await add_data()
                            frame = {
                                "open": float(k["o"]),
                                "high": float(k["h"]),
                                "low": float(k["l"]),
                                "close": float(k["c"]),
                                "volume": float(k["v"]),
                                "ts": int(k["t"]),
                                **add_to,
                            }
                            await on_data(frame)
                    else:
                        on_err(res)
                except KeyboardInterrupt:
                    raise
                except ReadLoopClosed as e:
                    on_err(e)
                    break
                except Exception as e:
                    on_err(e)
                    await asyncio.sleep(5)
    finally:
        await ts.close()
        await client.close_connection()


async def bn_stream(
    symbol: str,
    interval: str,
    parquet_path: str = "data.parquet",
    err_log_path: str = "errors.log",
    underlying: str = "BTCUSDT",
    instrument: str = "BTC",
    offset_days: int = 1,
    otm_itm: Literal[0, 1] = 0,
):
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )
    symbol = symbol.upper()
    logger.info(
        "start bn_stream: symbol=%s interval=%s parquet=%s",
        symbol,
        interval,
        parquet_path,
    )
    on_err = make_on_err(err_log_path)
    on_data = make_on_data(parquet_path)
    add_data = get_options_add_data(
        underlying=underlying,
        instrument=instrument,
        offset_days=offset_days,
        otm_itm=otm_itm,
    )

    while True:
        try:
            await live_stream(
                on_err=on_err,
                on_data=on_data,
                add_data=add_data,
                symbol=symbol,
                interval=interval,
            )
        except KeyboardInterrupt:
            logger.info("stop bn_stream: symbol=%s", symbol)
            break
        except Exception as e:
            on_err(e)

        logger.info("reconnect in 10s: symbol=%s interval=%s", symbol, interval)
        await asyncio.sleep(10)


if __name__ == "__main__":
    asyncio.run(bn_stream("BTCUSDT", "3m"))
