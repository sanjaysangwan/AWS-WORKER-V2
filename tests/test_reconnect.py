import asyncio
import unittest
from tempfile import TemporaryDirectory
from unittest.mock import patch

from recorder import Recorder, SCHEMAS, plan_reconnect
from writer import DailyParquetWriter


class Socket:
    def __init__(self, frames):
        self.frames = list(frames)
        self.sent = []

    async def send(self, raw):
        self.sent.append(raw)

    async def recv(self):
        if not self.frames:
            raise asyncio.CancelledError()
        return self.frames.pop(0)

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class ReconnectTest(unittest.TestCase):
    def test_backoff_doubles_and_resets_after_a_healthy_connection(self):
        self.assertEqual(plan_reconnect(1, 0), (1, 2))
        self.assertEqual(plan_reconnect(2, 0.2), (2, 4))
        self.assertEqual(plan_reconnect(16, 1), (16, 30))
        self.assertEqual(plan_reconnect(30, 0), (30, 30))
        self.assertEqual(plan_reconnect(30, 30), (1, 1))
        self.assertEqual(plan_reconnect(8, 45), (1, 1))


class ReconnectLoopTest(unittest.IsolatedAsyncioTestCase):
    async def test_malformed_frame_reconnects_with_backoff(self):
        with TemporaryDirectory() as directory:
            writers = {name: DailyParquetWriter(directory, name, schema)
                       for name, schema in SCHEMAS.items()}
            recorder = Recorder("KXBTC15M", writers)
            sockets = [Socket(["not-json"]), Socket(["{"]), Socket(["[]"])]
            sleeps = []

            async def fake_sleep(seconds):
                sleeps.append(seconds)
                if len(sleeps) == 3:
                    raise asyncio.CancelledError()

            with patch("recorder.websockets.connect", side_effect=sockets), \
                 patch("recorder.sign_headers", return_value={}), \
                 patch("recorder.asyncio.sleep", side_effect=fake_sleep):
                with self.assertRaises(asyncio.CancelledError):
                    await recorder.connect(object(), "key")
            self.assertEqual(sleeps, [1, 2, 4])
            self.assertTrue(sockets[0].sent)
            self.assertTrue(sockets[1].sent)
