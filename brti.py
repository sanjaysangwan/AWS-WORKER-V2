"""Record CF Benchmarks BRTI from the authenticated Kalshi feed."""

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

import pyarrow as pa
import websockets
from websockets.exceptions import WebSocketException

from auth import sign_headers

PATH = "/trade-api/ws/v2"
URL = f"wss://external-api-ws.kalshi.com{PATH}"
SUBSCRIPTION = {
    "id": 1,
    "cmd": "subscribe",
    "params": {"channels": ["cfbenchmarks_value"], "index_ids": ["BRTI"]},
}
LOG = logging.getLogger(__name__)
SCHEMA = pa.schema([
    ("ts", pa.timestamp("ns", tz="UTC")),
    ("local_ts", pa.timestamp("ns", tz="UTC")),
    ("symbol", pa.string()),
    ("value_usd", pa.decimal128(38, 18)),
])


class FeedError(Exception):
    pass


async def consume(socket, writer):
    await socket.send(json.dumps(SUBSCRIPTION))
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 30
    while True:
        async with asyncio.timeout_at(deadline):
            raw = await socket.recv()
        received = datetime.now(timezone.utc)
        try:
            message = json.loads(raw, parse_float=Decimal)
            kind = message.get("type")
            if kind == "error":
                raise FeedError("BRTI subscription rejected")
            if kind != "cfbenchmarks_value":
                continue
            body = message["msg"]
            data = body.get("data", body)
            if isinstance(data, str):
                data = json.loads(data, parse_float=Decimal)
            if (data.get("id") or body.get("index_id")) != "BRTI":
                continue
            value = Decimal(str(data["value"]))
            if not value.is_finite() or value <= 0:
                raise ValueError("invalid BRTI value")
            event_time = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(
                milliseconds=int(data["time"])
            )
        except (AttributeError, KeyError, ValueError, TypeError, InvalidOperation, OverflowError):
            LOG.warning("Discarded malformed CF Benchmarks message")
            continue
        writer.add({"ts": event_time, "local_ts": received, "symbol": "BRTI", "value_usd": value})
        deadline = loop.time() + 30


async def record(writer, key, key_id):
    while True:
        headers = sign_headers(key, key_id, "GET", PATH)
        try:
            async with websockets.connect(URL, additional_headers=headers) as socket:
                await consume(socket, writer)
        except (FeedError, WebSocketException, TimeoutError, OSError) as exc:
            LOG.warning("CF Benchmarks feed interrupted (%s). Retrying in 10 seconds.",
                        type(exc).__name__)
            await asyncio.sleep(10)
