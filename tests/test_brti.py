import asyncio
import json
import tempfile
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import pyarrow.parquet as pq

import brti
from writer import DailyParquetWriter


class Socket:
    def __init__(self, messages):
        self.messages = asyncio.Queue()
        for message in messages:
            self.messages.put_nowait(json.dumps(message))

    async def recv(self):
        return await self.messages.get()

    async def send(self, raw):
        self.subscription = json.loads(raw)


class BrtiTest(unittest.IsolatedAsyncioTestCase):
    async def test_subscribes_and_writes_reference_point(self):
        socket = Socket([
            {"type": "cfbenchmarks_value", "msg": {
                "data": {"id": "ERTI", "value": "10", "time": 1760000000123},
            }},
            {"type": "cfbenchmarks_value", "msg": {
                "data": json.dumps({
                    "type": "value", "id": "BRTI", "value": "95732.123456", "time": 1760000000123,
                }),
            }},
            {"type": "error"},
        ])
        with tempfile.TemporaryDirectory() as directory:
            writer = DailyParquetWriter(directory, "brti", brti.SCHEMA)
            with self.assertRaisesRegex(brti.FeedError, "subscription rejected"):
                await asyncio.wait_for(brti.consume(socket, writer), timeout=2)
            writer.close()
            self.assertEqual(socket.subscription, {
                "id": 1,
                "cmd": "subscribe",
                "params": {"channels": ["cfbenchmarks_value"], "index_ids": ["BRTI"]},
            })
            row, = pq.read_table(Path(directory) / "brti").to_pylist()
            self.assertEqual(row["symbol"], "BRTI")
            self.assertEqual(row["value_usd"], Decimal("95732.123456"))
            self.assertEqual(row["ts"], datetime.fromtimestamp(1760000000.123, timezone.utc))
            self.assertIsNotNone(row["local_ts"])
