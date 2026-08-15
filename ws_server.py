import asyncio
import logging
import os
from pathlib import Path
from typing import Any, Callable, Coroutine

import msgpack
import pandas as pd
import websockets

logger = logging.getLogger(__name__)

connected_recv: set[websockets.ServerConnection] = set()
handlers: dict[
    str, Callable[[dict[str, Any], websockets.ServerConnection], Coroutine]
] = {}
parquet_path: str = "data.parquet"


def _native(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {k: _native(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_native(v) for v in obj]
    if hasattr(obj, "tolist"):
        return obj.tolist()
    return obj


async def ret_data(params: dict[str, Any], conn: websockets.ServerConnection):
    path = Path(parquet_path)
    if path.exists():
        df = pd.read_parquet(path)
        df = df.sort_values("ts", ascending=False)
        ret = _native(df.to_dict(orient="list"))
        logger.info("send data: rows=%d cols=%d", len(df), len(df.columns))
    else:
        ret = {}
        logger.info("send data: parquet not found, empty result")
    ret_msg = msgpack.dumps(ret)
    await conn.send(ret_msg)  # pyright: ignore[reportArgumentType]


handlers["wsdata"] = ret_data


async def handle_connection(conn: websockets.ServerConnection):
    connected_recv.add(conn)
    logger.info("client connected: %s", conn.remote_address)
    try:
        async for msg in conn:
            params = msgpack.loads(msg)
            if not isinstance(params, dict):
                continue
            event: str = params["event"]
            logger.info("recv event=%s from %s", event, conn.remote_address)
            if event in handlers:
                await handlers[event](params["data"], conn)
    except websockets.exceptions.ConnectionClosedOK:
        pass
    except Exception as e:
        logger.info(e)
    finally:
        connected_recv.remove(conn)
        logger.info("client disconnected: %s", conn.remote_address)


async def start_server():
    logging.basicConfig(
        level=logging.WARNING,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )
    host = os.environ.get("WS_HOST", "0.0.0.0")
    port = int(os.environ.get("WS_PORT", "8765"))
    logger.info("websocket server starting on %s:%d, parquet=%s", host, port, parquet_path)
    server = await websockets.serve(handle_connection, host, port)
    await server.wait_closed()


if __name__ == "__main__":
    asyncio.run(start_server())
