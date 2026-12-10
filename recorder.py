import asyncio
import json
import logging
import os
import signal
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from itertools import count
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
import requests
import websockets
from dotenv import load_dotenv

from auth import load_private_key, require_credentials, sign_headers
from orderbook import Orderbook
from writer import DailyParquetWriter, prune_partitions


REST = "https://api.elections.kalshi.com/trade-api/v2"
WS_PATH = "/trade-api/ws/v2"
WS = f"wss://api.elections.kalshi.com{WS_PATH}"
CHANNELS = ("orderbook_delta", "trade", "ticker")
# REST market.status is never "settled". That word is only a GET /markets filter
# and it matches finalized. The result is already known at "determined".
TERMINAL_STATUSES = {"finalized", "settled"}
PENDING_STATUSES = {"closed", "determined", "disputed", "amended"}
MAX_MARKET_PAGES = 20
SETTLED_SCAN_SECONDS = 900
SETTLEMENT_WARN_SECONDS = 2 * 60 * 60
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
        ("expiration_value", NUMBER), ("settlement_ts", UTC),
        ("settlement_value", NUMBER), ("recorded_at", UTC),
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


def unix_timestamp(value):
    if value is None or value == "":
        return None
    return datetime.fromtimestamp(int(value), timezone.utc)


def retry_after_seconds(exc):
    response = getattr(exc, "response", None)
    headers = getattr(response, "headers", None)
    raw = headers.get("Retry-After") if headers is not None else None
    if raw is None:
        return None
    try:
        return min(float(raw), 300)
    except (TypeError, ValueError):
        return None


def get_markets(series, status, **extra):
    cursor = None
    for _ in range(MAX_MARKET_PAGES):
        params = {"series_ticker": series, "status": status, "limit": 100, **extra}
        if cursor:
            params["cursor"] = cursor
        response = requests.get(f"{REST}/markets", params=params, timeout=5)
        response.raise_for_status()
        page = response.json()
        markets = page.get("markets")
        if not isinstance(markets, list):
            raise requests.RequestException("markets response missing markets")
        yield from markets
        cursor = page.get("cursor") or None
        if not cursor:
            return
    LOG.warning("stopped %s market scan after %s pages", status, MAX_MARKET_PAGES)


def discover(series, status, **extra):
    return list(get_markets(series, status, **extra))


def get_market(ticker):
    response = requests.get(f"{REST}/markets/{ticker}", timeout=5)
    response.raise_for_status()
    market = response.json().get("market")
    if not isinstance(market, dict):
        raise requests.RequestException(f"market response missing market for {ticker}")
    return market


def plan_reconnect(delay, elapsed, *, reset_after=30, initial=1, cap=30):
    """Return (sleep_seconds, next_delay). A connection that stayed up resets the backoff."""
    if elapsed >= reset_after:
        return initial, initial
    return delay, min(max(delay, initial) * 2, cap)


def unsettled_tickers(markets_dir, lookback_hours, now=None):
    """Latest non-terminal ticker in the lookback window. Empty when the dataset is absent."""
    now = now or datetime.now(timezone.utc)
    root = markets_dir
    if not root.exists():
        return []
    start = (now - timedelta(hours=lookback_hours)).date()
    latest = {}
    for part in sorted(root.glob("date=*")):
        try:
            day = datetime.strptime(part.name.removeprefix("date="), "%Y-%m-%d").date()
        except ValueError:
            continue
        if day < start:
            continue
        try:
            table = pq.read_table(part, columns=["ticker", "status", "recorded_at"])
        except Exception:
            LOG.exception("skipping unreadable markets partition %s", part)
            continue
        for row in table.to_pylist():
            ticker, recorded = row.get("ticker"), row.get("recorded_at")
            if not ticker or recorded is None:
                continue
            if recorded.tzinfo is None:
                recorded = recorded.replace(tzinfo=timezone.utc)
            current = latest.get(ticker)
            if current is None or recorded >= current[0]:
                latest[ticker] = (recorded, row.get("status"))
    return [ticker for ticker, (_, status) in latest.items() if status not in TERMINAL_STATUSES]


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
    def __init__(self, series, writers, poll_interval=2, flush_interval=5,
                 settlement_interval=15, lookback_hours=168, retention_days=0):
        self.series = series
        self.writers = writers
        self.poll_interval = poll_interval
        self.flush_interval = flush_interval
        self.settlement_interval = settlement_interval
        self.lookback_hours = lookback_hours
        self.retention_days = retention_days
        self.last_prune = 0.0
        self.desired = set()
        self.pending_results = {}
        self.metadata = {}
        self.closed = set()
        self.finalized = set()
        self.failure_logs = {}

    def tracks(self, ticker):
        return isinstance(ticker, str) and ticker.startswith(self.series + "-")

    def log_failure(self, key, interval=60):
        now = time.monotonic()
        last = self.failure_logs.get(key)
        if last is not None and now - last < interval:
            return False
        self.failure_logs[key] = now
        return True

    def reopen(self, ticker):
        if ticker in self.finalized:
            return
        self.closed.discard(ticker)
        self.pending_results.pop(ticker, None)
        self.desired.add(ticker)

    def ensure_pending(self, ticker, *, unsubscribe, wake=False):
        if ticker in self.finalized:
            return
        if unsubscribe:
            self.closed.add(ticker)
            self.desired.discard(ticker)
        state = self.pending_results.get(ticker)
        if state is None:
            self.pending_results[ticker] = {
                "next": 0.0, "failures": 0, "since": time.monotonic(), "warned": False,
            }
        elif wake:
            state["next"] = 0.0

    def warn_if_stale(self, ticker, state, now):
        if not state["warned"] and now - state["since"] >= SETTLEMENT_WARN_SECONDS:
            state["warned"] = True
            LOG.warning("settlement for %s still unresolved after 2 hours", ticker)

    def note_failure(self, ticker, exc, now):
        state = self.pending_results.get(ticker)
        if state is None:
            return
        state["failures"] += 1
        delay = retry_after_seconds(exc)
        if delay is None:
            delay = min(self.settlement_interval * 2 ** min(state["failures"] - 1, 5), 300)
        state["next"] = now + delay
        if state["failures"] in {1, 8}:
            LOG.error("Could not refresh market %s after %s failures: %s", ticker, state["failures"], exc)
        self.warn_if_stale(ticker, state, now)

    def note_close(self, ticker, close_ts):
        if ticker in self.finalized:
            return
        close = unix_timestamp(close_ts)
        row = self.metadata.get(ticker)
        if close is not None and row is not None and row.get("close_time") != close:
            updated = dict(row, close_time=close)
            self.writers["markets"].add(dict(updated, recorded_at=datetime.now(timezone.utc)))
            self.metadata[ticker] = updated
        if close is not None and close <= datetime.now(timezone.utc):
            self.ensure_pending(ticker, unsubscribe=True, wake=True)
        elif close is not None:
            self.reopen(ticker)
        else:
            self.ensure_pending(ticker, unsubscribe=False, wake=True)

    def market(self, market):
        ticker = market.get("ticker", "")
        if not self.tracks(ticker):
            return
        status = market.get("status")
        row = {
            "ticker": ticker,
            "open_time": iso_timestamp(market.get("open_time")),
            "close_time": iso_timestamp(market.get("close_time")),
            "floor_strike": decimal_field(market, "floor_strike"),
            "status": status,
            "result": market.get("result") or None,
            "expiration_value": decimal_field(market, "expiration_value"),
            "settlement_ts": iso_timestamp(market.get("settlement_ts")),
            "settlement_value": decimal_field(market, "settlement_value_dollars"),
        }
        if row != self.metadata.get(ticker):
            self.writers["markets"].add(dict(row, recorded_at=datetime.now(timezone.utc)))
            self.metadata[ticker] = row
            if status in TERMINAL_STATUSES:
                LOG.info("recorded settlement %s status=%s result=%s", ticker, status, row["result"])
        if status in TERMINAL_STATUSES:
            self.finalized.add(ticker)
            self.closed.add(ticker)
            self.desired.discard(ticker)
            self.pending_results.pop(ticker, None)
        elif status in PENDING_STATUSES:
            self.finalized.discard(ticker)
            self.ensure_pending(ticker, unsubscribe=True)
        elif status == "inactive":
            self.finalized.discard(ticker)
            self.closed.discard(ticker)
            self.desired.add(ticker)
        elif status in {"active", "open"}:
            self.finalized.discard(ticker)
            self.reopen(ticker)
        elif ticker not in self.closed and ticker not in self.finalized:
            opens_soon = row["open_time"] is not None and (
                row["open_time"] <= datetime.now(timezone.utc) + timedelta(minutes=1)
            )
            if opens_soon:
                self.desired.add(ticker)

    def lifecycle(self, message):
        ticker = message.get("market_ticker", "")
        if not self.tracks(ticker):
            return
        event = message.get("event_type")
        # Documented events are created, activated, deactivated, close_date_updated,
        # determined, and settled. closed/finalized are REST statuses; accept them
        # too so an older feed that still emits them drops the live book.
        if event in {"created", "activated"}:
            self.reopen(ticker)
        elif event == "deactivated" and ticker not in self.closed and ticker not in self.finalized:
            self.desired.add(ticker)
        elif event == "close_date_updated":
            self.note_close(ticker, message.get("close_ts"))
        elif event in {"determined", "settled", "closed", "finalized"}:
            self.ensure_pending(ticker, unsubscribe=True, wake=True)

    async def discover_loop(self, status):
        interval = self.poll_interval if status in {"open", "unopened"} else self.settlement_interval
        while True:
            try:
                markets = await asyncio.to_thread(discover, self.series, status)
            except asyncio.CancelledError:
                raise
            except Exception:
                if self.log_failure(f"discover:{status}"):
                    LOG.exception("%s market discovery failed", status)
            else:
                for market in markets:
                    try:
                        self.market(market)
                    except Exception:
                        if self.log_failure(f"market:{status}"):
                            LOG.exception("could not record %s market", status)
                        break
                if status == "open":
                    now = datetime.now(timezone.utc)
                    for ticker in tuple(self.desired):
                        close = self.metadata.get(ticker, {}).get("close_time")
                        if close is not None and close <= now:
                            self.ensure_pending(ticker, unsubscribe=False)
            await asyncio.sleep(interval)

    async def scan_settled_once(self):
        cutoff = int((datetime.now(timezone.utc) - timedelta(hours=self.lookback_hours)).timestamp())
        try:
            markets = await asyncio.to_thread(
                discover, self.series, "settled", min_settled_ts=cutoff)
        except asyncio.CancelledError:
            raise
        except Exception:
            if self.log_failure("discover:settled"):
                LOG.exception("settled market backfill failed")
            return
        for market in markets:
            self.market(market)

    async def settled_backfill_loop(self):
        while True:
            await self.scan_settled_once()
            await asyncio.sleep(SETTLED_SCAN_SECONDS)

    async def settle_due(self, limit=20):
        now = time.monotonic()
        due = [ticker for ticker, state in self.pending_results.items() if state["next"] <= now][:limit]
        for ticker in due:
            state = self.pending_results.get(ticker)
            if state is None:
                continue
            self.warn_if_stale(ticker, state, now)
            try:
                market = await asyncio.to_thread(get_market, ticker)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.note_failure(ticker, exc, time.monotonic())
            else:
                self.market(market)
                state = self.pending_results.get(ticker)
                if state is not None:
                    state["failures"] = 0
                    state["next"] = time.monotonic() + self.settlement_interval

    async def settlement_loop(self):
        while True:
            await self.settle_due()
            await asyncio.sleep(1)

    def seed_unsettled(self, now=None):
        directory = self.writers["markets"].base_dir
        for ticker in unsettled_tickers(directory, self.lookback_hours, now):
            if self.tracks(ticker):
                self.ensure_pending(ticker, unsubscribe=True)

    def flush(self):
        for writer in self.writers.values():
            writer.flush()

    def prune(self, now=None):
        if self.retention_days <= 0:
            return []
        root = self.writers["markets"].base_dir.parent
        removed = prune_partitions(root, self.retention_days, now)
        if removed:
            LOG.info("pruned %s partitions older than %s days", len(removed), self.retention_days)
        return removed

    async def flush_loop(self):
        while True:
            await asyncio.sleep(self.flush_interval)
            self.flush()
            if self.retention_days > 0 and time.monotonic() - self.last_prune >= 3600:
                self.last_prune = time.monotonic()
                try:
                    self.prune()
                except Exception:
                    if self.log_failure("prune"):
                        LOG.exception("partition prune failed")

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
        delay = 1
        while True:
            started = time.monotonic()
            try:
                headers = sign_headers(key, key_id, "GET", WS_PATH)
                async with websockets.connect(WS, additional_headers=headers) as socket:
                    await self.consume(socket)
            except asyncio.CancelledError:
                raise
            except Exception:
                if self.log_failure("websocket"):
                    LOG.exception("WebSocket interrupted; reconnecting with fresh subscriptions")
            sleep_for, delay = plan_reconnect(delay, time.monotonic() - started)
            await asyncio.sleep(sleep_for)

    async def run(self, key, key_id):
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)
        self.seed_unsettled()
        try:
            self.prune()
        except Exception:
            LOG.exception("partition prune failed")
        try:
            async with asyncio.TaskGroup() as group:
                tasks = [
                    group.create_task(self.discover_loop("open")),
                    group.create_task(self.discover_loop("unopened")),
                    group.create_task(self.discover_loop("closed")),
                    group.create_task(self.discover_loop("paused")),
                    group.create_task(self.settled_backfill_loop()),
                    group.create_task(self.settlement_loop()),
                    group.create_task(self.flush_loop()),
                    group.create_task(self.connect(key, key_id)),
                ]
                await stop.wait()
                for task in tasks:
                    task.cancel()
        finally:
            self.flush()


def main():
    load_dotenv()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    key_id = os.getenv("KALSHI_API_KEY_ID", "")
    pem_path = os.getenv("KALSHI_PEM_PATH", "")
    require_credentials(key_id, pem_path)
    key = load_private_key(pem_path)
    data_dir = os.getenv("DATA_DIR", "./data")
    writers = {name: DailyParquetWriter(data_dir, name, schema) for name, schema in SCHEMAS.items()}
    poll_interval = float(os.getenv("MARKET_POLL_SECONDS", "2"))
    flush_interval = float(os.getenv("FLUSH_SECONDS", "5"))
    lookback_hours = float(os.getenv("SETTLEMENT_LOOKBACK_HOURS", "168"))
    retention_days = float(os.getenv("DATA_RETENTION_DAYS", "0"))
    if not 0 < poll_interval or not 0 < flush_interval:
        raise ValueError("MARKET_POLL_SECONDS and FLUSH_SECONDS must be positive")
    if lookback_hours < 0 or lookback_hours != lookback_hours or lookback_hours == float("inf"):
        raise SystemExit("SETTLEMENT_LOOKBACK_HOURS must be a finite number >= 0")
    if retention_days < 0 or retention_days != retention_days or retention_days == float("inf"):
        raise SystemExit("DATA_RETENTION_DAYS must be a finite number >= 0")
    recorder = Recorder(
        os.getenv("SERIES", "KXBTC15M"), writers, poll_interval, flush_interval,
        lookback_hours=lookback_hours, retention_days=retention_days,
    )
    asyncio.run(recorder.run(key, key_id))


if __name__ == "__main__":
    main()
