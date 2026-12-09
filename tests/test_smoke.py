import asyncio
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import pyarrow.parquet as pq

from recorder import FeedError, Recorder, SCHEMAS
from writer import DailyParquetWriter


class Socket:
    def __init__(self):
        self.commands = asyncio.Queue()
        self.messages = asyncio.Queue()

    async def send(self, raw):
        await self.commands.put(json.loads(raw))

    async def recv(self):
        return json.dumps(await self.messages.get())

    async def command(self):
        return await asyncio.wait_for(self.commands.get(), timeout=2)

    async def reply(self, kind, **fields):
        await self.messages.put({"type": kind, **fields})


class SmokeTest(unittest.IsolatedAsyncioTestCase):
    async def test_rollover_and_gap_on_one_connection(self):
        old = "KXBTC15M-OLD"
        new = "KXBTC15M-NEW"
        with tempfile.TemporaryDirectory() as directory:
            writers = {name: DailyParquetWriter(directory, name, schema)
                       for name, schema in SCHEMAS.items()}
            recorder = Recorder("KXBTC15M", writers)
            recorder.market({"ticker": old, "status": "active"})
            socket = Socket()
            consumer = asyncio.create_task(recorder.consume(socket))
            try:
                subscriptions = {}
                for sid in range(1, 5):
                    command = await socket.command()
                    channel, = command["params"]["channels"]
                    subscriptions[channel] = sid
                    await socket.reply("subscribed", id=command["id"], msg={"channel": channel, "sid": sid})
                book_sid = subscriptions["orderbook_delta"]
                await socket.reply("orderbook_snapshot", sid=book_sid, seq=1,
                                   msg={"market_ticker": old, "yes_dollars_fp": [["0.40", "2"]]})
                await socket.reply("market_lifecycle_v2", msg={"market_ticker": new, "event_type": "created"})
                for _ in range(3):
                    command = await socket.command()
                    self.assertEqual(command["cmd"], "update_subscription")
                    self.assertEqual(command["params"]["action"], "add_markets")
                    self.assertEqual(command["params"]["market_tickers"], [new])
                    sid, = command["params"]["sids"]
                    sequence = {"sid": sid, "seq": 2} if sid == book_sid else {}
                    await socket.reply("ok", id=command["id"], **sequence)
                await socket.reply("orderbook_snapshot", sid=book_sid, seq=3,
                                   msg={"market_ticker": new, "yes_dollars_fp": [["0.41", "2"]]})
                await socket.reply("trade", sid=subscriptions["trade"], msg={
                    "market_ticker": new, "yes_price_dollars": "0.41", "count_fp": "1.25", "ts": 1760000000,
                })
                await socket.reply("market_lifecycle_v2", msg={"market_ticker": old, "event_type": "closed"})
                for _ in range(3):
                    command = await socket.command()
                    self.assertEqual(command["params"]["action"], "delete_markets")
                    self.assertEqual(command["params"]["market_tickers"], [old])
                    await socket.reply("ok", id=command["id"])
                await socket.reply("orderbook_delta", sid=book_sid, seq=5, msg={"market_ticker": new})
                with self.assertRaisesRegex(FeedError, "order-book gap"):
                    await asyncio.wait_for(consumer, timeout=2)
            finally:
                if not consumer.done():
                    consumer.cancel()
                    await asyncio.gather(consumer, return_exceptions=True)

            recorder.flush()
            books = pq.read_table(Path(directory) / "orderbook").to_pylist()
            self.assertEqual([(row["ticker"], row["seq"]) for row in books], [(old, 1), (new, 3)])
            self.assertEqual(len({row["connection_id"] for row in books}), 1)
            self.assertEqual(books[1]["sid"], book_sid)
            trade, = pq.read_table(Path(directory) / "trades").to_pylist()
            self.assertEqual(trade["price"], Decimal("0.41"))
            self.assertEqual(trade["size"], Decimal("1.25"))

    async def test_discovery_updates_existing_connection_without_lifecycle_event(self):
        with tempfile.TemporaryDirectory() as directory:
            writers = {name: DailyParquetWriter(directory, name, schema)
                       for name, schema in SCHEMAS.items()}
            recorder = Recorder("KXBTC15M", writers)
            socket = Socket()
            consumer = asyncio.create_task(recorder.consume(socket))
            try:
                lifecycle = await socket.command()
                await socket.reply("error", id=lifecycle["id"], msg={"msg": "channel unavailable"})
                market = {
                    "ticker": "KXBTC15M-REST",
                    "status": "initialized",
                    "open_time": (datetime.now(timezone.utc) + timedelta(seconds=30)).isoformat(),
                }
                with patch("recorder.discover", return_value=[market]) as discover:
                    poller = asyncio.create_task(recorder.discover_loop("unopened"))
                    try:
                        command = await socket.command()
                        discover.assert_called_once_with("KXBTC15M", "unopened")
                    finally:
                        poller.cancel()
                        await asyncio.gather(poller, return_exceptions=True)
                self.assertEqual(command["cmd"], "subscribe")
                self.assertEqual(command["params"]["market_tickers"], ["KXBTC15M-REST"])
            finally:
                consumer.cancel()
                await asyncio.gather(consumer, return_exceptions=True)

    def test_writer_restart_and_utc_rotation(self):
        with tempfile.TemporaryDirectory() as directory:
            first = datetime(2026, 1, 1, 23, 59, tzinfo=timezone.utc)
            second = datetime(2026, 1, 2, tzinfo=timezone.utc)
            writer = DailyParquetWriter(directory, "trades", SCHEMAS["trades"])
            writer.add({"local_ts": first, "trade_id": "before-midnight"})
            writer.add({"local_ts": second, "trade_id": "after-midnight"})
            writer.close()
            restarted = DailyParquetWriter(directory, "trades", SCHEMAS["trades"], flush_rows=1)
            restarted.add({"local_ts": second, "trade_id": "after-restart"})
            restarted.close()
            dataset = Path(directory) / "trades"
            self.assertEqual(len(list(dataset.rglob("*.parquet"))), 3)
            rows = pq.read_table(dataset).to_pylist()
            self.assertEqual({row["trade_id"]: row["date"] for row in rows}, {
                "before-midnight": "2026-01-01", "after-midnight": "2026-01-02",
                "after-restart": "2026-01-02",
            })
