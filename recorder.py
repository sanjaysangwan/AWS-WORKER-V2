import asyncio
import json
import logging
import os
import signal
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from itertools import count
from uuid import uuid4

import pyarrow as pa
import requests
import websockets
from dotenv import load_dotenv
from websockets.exceptions import WebSocketException

import brti
from auth import load_private_key, sign_headers
from orderbook import Orderbook
from writer import DailyParquetWriter


REST = "https://api.elections.kalshi.com/trade-api/v2"
WS_PATH = "/trade-api/ws/v2"
WS = f"wss://api.elections.kalshi.com{WS_PATH}"
CHANNELS = ("orderbook_delta", "trade", "ticker")
TERMINAL = {"finalized", "settled"}
LOG = logging.getLogger(__name__)

UTC = pa.timestamp("ns", tz="UTC")
NUMBER = pa.decimal128(28, 10)
LEVELS = pa.list_(pa.struct([("price", NUMBER), ("size", NUMBER)]))
COMMON = [
    ("ts", UTC), ("local_ts", UTC), ("ticker", pa.string()),
    ("connection_id", pa.string()), ("sid", pa.int64()), ("seq", pa.int64()),
]
QUOTES = [(name, NUMBER) for name in ("yes_bid", "yes_ask", "no_bid", "no_ask")]
SCHEMAS = {
    "bbo": pa.schema(COMMON + QUOTES + [
        (name, NUMBER) for name in ("last_price", "volume_fp", "mid", "spread")
    ]),
    "trades": pa.schema(COMMON + [
        ("trade_id", pa.string()), ("price", NUMBER), ("size", NUMBER),
        ("taker_side", pa.string()),
    ]),
    "orderbook": pa.schema(COMMON + QUOTES + [
        ("message_type", pa.string()), ("yes_levels", LEVELS), ("no_levels", LEVELS),
    ]),
    "markets": pa.schema([
        ("ticker", pa.string()), ("open_time", UTC), ("close_time", UTC),
        ("floor_strike", NUMBER), ("status", pa.string()), ("result", pa.string()),
        ("expiration_value", NUMBER), ("recorded_at", UTC),
    ]),
}


def decimal_field(message, field, legacy=None, divisor=1):
    value = message.get(field)
    if value is not None and value != "":
        return Decimal(str(value))
    value = message.get(legacy) if legacy else None
    return Decimal(str(value)) / divisor if value is not None and value != "" else None


def iso_timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")) if value else None


def event_timestamp(message):
    if message.get("ts_ms") is not None:
        return datetime.fromtimestamp(int(message["ts_ms"]) / 1000, timezone.utc)
    value = message.get("ts")
    if isinstance(value, str) and ("T" in value or "-" in value):
        return iso_timestamp(value)
    return datetime.fromtimestamp(float(value), timezone.utc) if value is not None else None


def get_markets(series, status):
    cursor = None
    while True:
        params = {"series_ticker": series, "status": status, "limit": 100}
        if cursor:
            params["cursor"] = cursor
        response = requests.get(f"{REST}/markets", params=params, timeout=5)
        response.raise_for_status()
        page = response.json()
        yield from page["markets"]
        cursor = page.get("cursor")
        if not cursor:
            return


def discover(series, status):
    return list(get_markets(series, status))


def get_market(ticker):
    response = requests.get(f"{REST}/markets/{ticker}", timeout=5)
    response.raise_for_status()
    return response.json()["market"]


class FeedError(Exception):
    pass


class Feed:
    def __init__(self, socket, writers, desired):
        self.socket = socket
        self.writers = writers
        self.desired = desired
        self.connection_id = uuid4().hex
        self.ids = count(1)
        self.pending = {}
        self.subscriptions = {}
        self.members = {}
        self.sequences = {}
        self.books = {}

    def track_sequence(self, envelope):
        sid, seq = envelope.get("sid"), envelope.get("seq")
        book_message = envelope["type"] in {"orderbook_snapshot", "orderbook_delta"}
        if not book_message and (sid is None or sid != self.subscriptions.get("orderbook_delta")):
            return
        if not book_message and seq is None:
            return
        if not isinstance(seq, int) or not isinstance(sid, int):
            raise FeedError("order-book message missing sid or seq")
        last = self.sequences.get(sid)
        if last is not None and seq != last + 1:
            raise FeedError(f"order-book gap on sid {sid}: expected {last + 1}, received {seq}")
        self.sequences[sid] = seq

    async def send(self, command, params, change):
        request_id = next(self.ids)
        self.pending[request_id] = (asyncio.get_running_loop().time(), change)
        await self.socket.send(json.dumps({"id": request_id, "cmd": command, "params": params}))

    async def sync(self):
        now = asyncio.get_running_loop().time()
        if any(now - sent > 5 for sent, _ in self.pending.values()):
            raise FeedError("subscription acknowledgement timed out")
        busy = {change[0] for _, change in self.pending.values()}
        for channel in CHANNELS:
            if channel in busy:
                continue
            sid = self.subscriptions.get(channel)
            if sid is None:
                if self.desired:
                    tickers = set(self.desired)
                    await self.send("subscribe", {
                        "channels": [channel], "market_tickers": sorted(tickers),
                    }, (channel, "subscribe", tickers))
                continue
            active = self.members[channel]
            for action, tickers in (
                ("add_markets", self.desired - active),
                ("delete_markets", active - self.desired),
            ):
                if not tickers:
                    continue
                if action == "delete_markets" and tickers == active:
                    await self.send("unsubscribe", {"sids": [sid]}, (channel, "unsubscribe", tickers))
                else:
                    await self.send("update_subscription", {
                        "sids": [sid], "market_tickers": sorted(tickers), "action": action,
                    }, (channel, action, tickers))
                break

    def acknowledge(self, envelope):
        pending = self.pending.pop(envelope.get("id"), None)
        if pending is None:
            return
        _, (channel, action, tickers) = pending
        body = envelope.get("msg", {})
        kind = envelope["type"]
        if action == "subscribe" and kind == "subscribed":
            if body.get("channel") != channel:
                raise FeedError(f"unexpected channel in acknowledgement for {channel}")
            self.subscriptions[channel] = body["sid"]
            self.members[channel] = tickers
        elif action == "unsubscribe" and kind == "unsubscribed":
            sid = self.subscriptions.pop(channel)
            self.sequences.pop(sid, None)
            del self.members[channel]
        elif action in {"add_markets", "delete_markets"} and kind == "ok":
            if action == "add_markets":
                self.members[channel].update(tickers)
            else:
                self.members[channel].difference_update(tickers)
        else:
            raise FeedError(f"unexpected {kind} acknowledgement for {action}")
        if channel == "orderbook_delta" and action in {"delete_markets", "unsubscribe"}:
            for ticker in tickers:
                self.books.pop(ticker, None)

    def record(self, envelope, received):
        kind = envelope["type"]
        message = envelope.get("msg", {})
        ticker = message.get("market_ticker")
        sid, seq = envelope.get("sid"), envelope.get("seq")
        row = {
            "ts": event_timestamp(message), "local_ts": received, "ticker": ticker,
            "connection_id": self.connection_id, "sid": sid, "seq": seq,
        }
        if kind in {"orderbook_snapshot", "orderbook_delta"}:
            if kind == "orderbook_snapshot":
                book = Orderbook()
                book.apply_snapshot(message.get("yes_dollars_fp", []), message.get("no_dollars_fp", []))
                self.books[ticker] = book
            else:
                book = self.books.get(ticker)
                if book is None:
                    raise FeedError(f"order-book delta before snapshot for {ticker}")
                book.apply_delta(message["side"], Decimal(message["price_dollars"]), Decimal(message["delta_fp"]))
            yes, no = book.to_lists()
            row.update(book.best_bid_ask(), message_type=kind,
                       yes_levels=[{"price": p, "size": s} for p, s in yes],
                       no_levels=[{"price": p, "size": s} for p, s in no])
            self.writers["orderbook"].add(row)
        elif ticker in self.desired and kind == "ticker":
            bid = decimal_field(message, "yes_bid_dollars", "yes_bid", 100)
            ask = decimal_field(message, "yes_ask_dollars", "yes_ask", 100)
            row.update(
                yes_bid=bid, yes_ask=ask, no_bid=1 - ask if ask is not None else None,
                no_ask=1 - bid if bid is not None else None,
                last_price=decimal_field(message, "price_dollars", "price", 100),
                volume_fp=decimal_field(message, "volume_fp", "volume"),
                mid=(bid + ask) / 2 if bid is not None and ask is not None else None,
                spread=ask - bid if bid is not None and ask is not None else None,
            )
            self.writers["bbo"].add(row)
        elif ticker in self.desired and kind == "trade":
            row.update(trade_id=message.get("trade_id"),
                       price=decimal_field(message, "yes_price_dollars", "yes_price", 100),
                       size=decimal_field(message, "count_fp", "count"),
                       taker_side=message.get("taker_side"))
            self.writers["trades"].add(row)


class Recorder:
    def __init__(self, series, writers, poll_interval=2, flush_interval=5):
        self.series = series
        self.writers = writers
        self.poll_interval = poll_interval
        self.flush_interval = flush_interval
        self.desired = set()
        self.pending_results = set()
        self.metadata = {}
        self.closed = set()

    def market(self, market):
        ticker = market["ticker"]
        status = market.get("status")
        row = {
            "ticker": ticker,
            "open_time": iso_timestamp(market.get("open_time")),
            "close_time": iso_timestamp(market.get("close_time")),
            "floor_strike": decimal_field(market, "floor_strike"),
            "status": status,
            "result": market.get("result") or None,
            "expiration_value": decimal_field(market, "expiration_value"),
        }
        if row != self.metadata.get(ticker):
            self.writers["markets"].add(dict(row, recorded_at=datetime.now(timezone.utc)))
            self.metadata[ticker] = row
        if status in TERMINAL:
            self.closed.add(ticker)
            self.desired.discard(ticker)
            self.pending_results.discard(ticker)
        elif status in {"closed", "determined"}:
            self.closed.add(ticker)
            self.desired.discard(ticker)
            self.pending_results.add(ticker)
        elif ticker not in self.closed:
            opens_soon = row["open_time"] is not None and (
                row["open_time"] <= datetime.now(timezone.utc) + timedelta(minutes=1)
            )
            if status in {"active", "open"} or opens_soon:
                self.desired.add(ticker)

    def lifecycle(self, message):
        ticker = message.get("market_ticker", "")
        if not ticker.startswith(self.series + "-"):
            return
        event = message.get("event_type")
        if event in {"created", "activated"} and ticker not in self.closed:
            self.desired.add(ticker)
        elif event in {"closed", "determined", "settled", "finalized"}:
            self.closed.add(ticker)
            self.desired.discard(ticker)
            self.pending_results.add(ticker)

    async def discover_loop(self, status):
        while True:
            try:
                markets = await asyncio.to_thread(discover, self.series, status)
            except requests.RequestException:
                LOG.exception("%s market discovery failed", status)
            else:
                for market in markets:
                    self.market(market)
                if status == "open":
                    now = datetime.now(timezone.utc)
                    for ticker in tuple(self.desired):
                        close = self.metadata.get(ticker, {}).get("close_time")
                        if close is not None and close <= now:
                            self.pending_results.add(ticker)
            await asyncio.sleep(self.poll_interval)

    async def settlement_loop(self):
        while True:
            for ticker in tuple(self.pending_results):
                try:
                    market = await asyncio.to_thread(get_market, ticker)
                except requests.RequestException:
                    LOG.exception("Could not refresh market %s", ticker)
                else:
                    self.market(market)
            await asyncio.sleep(15)

    def flush(self):
        for writer in self.writers.values():
            writer.flush()

    async def flush_loop(self):
        while True:
            await asyncio.sleep(self.flush_interval)
            self.flush()

    async def consume(self, socket):
        feed = Feed(socket, self.writers, self.desired)
        lifecycle = "market_lifecycle_v2"
        await feed.send("subscribe", {"channels": [lifecycle]}, (lifecycle, "subscribe", set()))
        while True:
            await feed.sync()
            try:
                raw = await asyncio.wait_for(socket.recv(), timeout=0.25)
            except TimeoutError:
                continue
            received = datetime.now(timezone.utc)
            message = json.loads(raw)
            kind = message["type"]
            feed.track_sequence(message)
            if kind == "error":
                pending = feed.pending.get(message.get("id"))
                if pending and pending[1][0] == lifecycle:
                    del feed.pending[message["id"]]
                    LOG.warning("Lifecycle subscription rejected; using REST discovery: %s", message.get("msg"))
                    continue
                raise FeedError(f"Kalshi rejected WebSocket command: {message.get('msg')}")
            if kind in {"subscribed", "unsubscribed", "ok"}:
                feed.acknowledge(message)
            elif kind == lifecycle:
                self.lifecycle(message["msg"])
            elif kind in {"orderbook_snapshot", "orderbook_delta", "ticker", "trade"}:
                feed.record(message, received)

    async def connect(self, key, key_id):
        while True:
            try:
                headers = sign_headers(key, key_id, "GET", WS_PATH)
                async with websockets.connect(WS, additional_headers=headers) as socket:
                    await self.consume(socket)
            except (FeedError, WebSocketException, OSError, TimeoutError):
                LOG.exception("WebSocket interrupted; reconnecting with fresh subscriptions")
                await asyncio.sleep(1)

    async def run(self, key, key_id):
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)
        try:
            async with asyncio.TaskGroup() as group:
                tasks = [
                    group.create_task(self.discover_loop("open")),
                    group.create_task(self.discover_loop("unopened")),
                    group.create_task(self.settlement_loop()),
                    group.create_task(self.flush_loop()),
                    group.create_task(self.connect(key, key_id)),
                ]
                if "brti" in self.writers:
                    tasks.append(group.create_task(brti.record(self.writers["brti"], key, key_id)))
                await stop.wait()
                for task in tasks:
                    task.cancel()
        finally:
            self.flush()


def main():
    load_dotenv()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    key = load_private_key(os.environ["KALSHI_PEM_PATH"])
    key_id = os.environ["KALSHI_API_KEY_ID"]
    data_dir = os.getenv("DATA_DIR", "./data")
    writers = {name: DailyParquetWriter(data_dir, name, schema) for name, schema in SCHEMAS.items()}
    poll_interval = float(os.getenv("MARKET_POLL_SECONDS", "2"))
    flush_interval = float(os.getenv("FLUSH_SECONDS", "5"))
    if not 0 < poll_interval or not 0 < flush_interval:
        raise ValueError("MARKET_POLL_SECONDS and FLUSH_SECONDS must be positive")
    recorder = Recorder(os.getenv("SERIES", "KXBTC15M"), writers, poll_interval, flush_interval)
    if os.getenv("KALSHI_BRTI_ENABLED", "1") == "1":
        writers["brti"] = DailyParquetWriter(data_dir, "brti", brti.SCHEMA)
    asyncio.run(recorder.run(key, key_id))


if __name__ == "__main__":
    main()
