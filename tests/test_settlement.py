import time
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from tempfile import TemporaryDirectory
from unittest.mock import patch

import pyarrow.parquet as pq
import requests

from recorder import MAX_MARKET_PAGES, Recorder, SCHEMAS, get_markets
from writer import DailyParquetWriter


def writers(directory):
    return {name: DailyParquetWriter(directory, name, schema) for name, schema in SCHEMAS.items()}


def market(ticker, status, **extra):
    payload = {
        "ticker": ticker,
        "status": status,
        "open_time": "2026-12-10T15:00:00Z",
        "close_time": "2026-12-10T15:15:00Z",
        "floor_strike": 95000,
        "result": "",
        "expiration_value": "",
    }
    payload.update(extra)
    return payload


class Response:
    def __init__(self, payload, status=200, headers=None):
        self.payload = payload
        self.status_code = status
        self.headers = headers or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            error = requests.HTTPError(f"HTTP {self.status_code}")
            error.response = self
            raise error

    def json(self):
        return self.payload


class SettlementTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.recorder = Recorder("KXBTC15M", writers(self.directory.name), lookback_hours=168)
        self.ticker = "KXBTC15M-26DEC1015"

    def tearDown(self):
        self.directory.cleanup()

    def test_determined_stores_result_and_finalized_stores_settlement_time(self):
        self.recorder.market(market(self.ticker, "active"))
        self.assertIn(self.ticker, self.recorder.desired)

        self.recorder.market(market(self.ticker, "determined", result="yes", expiration_value="95123.5"))
        self.assertNotIn(self.ticker, self.recorder.desired)
        self.assertIn(self.ticker, self.recorder.pending_results)
        self.recorder.flush()
        determined = next(row for row in pq.read_table(f"{self.directory.name}/markets").to_pylist()
                          if row["status"] == "determined")
        self.assertEqual(determined["status"], "determined")
        self.assertEqual(determined["result"], "yes")
        self.assertEqual(determined["expiration_value"], Decimal("95123.5"))
        self.assertIsNone(determined["settlement_ts"])

        self.recorder.market(market(
            self.ticker, "finalized", result="yes", expiration_value="95123.5",
            settlement_ts="2026-12-10T15:16:30Z", settlement_value_dollars="1.0000",
        ))
        self.assertNotIn(self.ticker, self.recorder.pending_results)
        self.assertIn(self.ticker, self.recorder.finalized)
        self.recorder.flush()
        finalized = next(row for row in pq.read_table(f"{self.directory.name}/markets").to_pylist()
                         if row["status"] == "finalized")
        self.assertEqual(finalized["status"], "finalized")
        self.assertEqual(finalized["settlement_ts"], datetime(2026, 12, 10, 15, 16, 30, tzinfo=timezone.utc))
        self.assertEqual(finalized["settlement_value"], Decimal("1"))

    def test_settled_alias_is_terminal_and_amended_is_watched_again(self):
        self.recorder.market(market(self.ticker, "settled", result="no", settlement_ts="2026-12-10T15:16:00Z"))
        self.assertIn(self.ticker, self.recorder.finalized)
        self.assertNotIn(self.ticker, self.recorder.pending_results)

        self.recorder.market(market(self.ticker, "amended", result="yes"))
        self.assertNotIn(self.ticker, self.recorder.finalized)
        self.assertIn(self.ticker, self.recorder.pending_results)
        self.assertNotIn(self.ticker, self.recorder.desired)

    def test_disputed_and_other_series_are_not_treated_as_settled(self):
        self.recorder.market(market(self.ticker, "disputed", result="no"))
        self.assertIn(self.ticker, self.recorder.pending_results)
        self.recorder.market(market("KXBTCD-OTHER", "finalized", result="yes"))
        self.assertNotIn("KXBTCD-OTHER", self.recorder.finalized)

    def test_lifecycle_events_follow_documented_transitions(self):
        self.recorder.market(market(self.ticker, "active"))
        past = int((datetime.now(timezone.utc) - timedelta(hours=1)).timestamp())
        past_at = datetime.fromtimestamp(past, timezone.utc)
        future = int((datetime.now(timezone.utc) + timedelta(minutes=10)).timestamp())

        self.recorder.lifecycle({"market_ticker": self.ticker, "event_type": "closed"})
        self.assertNotIn(self.ticker, self.recorder.desired)
        self.assertIn(self.ticker, self.recorder.pending_results)

        self.recorder.lifecycle({"market_ticker": self.ticker, "event_type": "activated"})
        self.assertIn(self.ticker, self.recorder.desired)
        self.assertNotIn(self.ticker, self.recorder.pending_results)

        self.recorder.lifecycle({
            "market_ticker": self.ticker, "event_type": "close_date_updated", "close_ts": past,
        })
        self.assertNotIn(self.ticker, self.recorder.desired)
        self.assertEqual(self.recorder.metadata[self.ticker]["close_time"], past_at)

        self.recorder.lifecycle({
            "market_ticker": self.ticker, "event_type": "close_date_updated", "close_ts": future,
        })
        self.assertIn(self.ticker, self.recorder.desired)
        self.assertNotIn(self.ticker, self.recorder.pending_results)
        self.assertGreater(self.recorder.metadata[self.ticker]["close_time"], datetime.now(timezone.utc))

        self.recorder.lifecycle({"market_ticker": self.ticker, "event_type": "determined"})
        self.recorder.lifecycle({"market_ticker": self.ticker, "event_type": "settled"})
        self.assertIn(self.ticker, self.recorder.pending_results)
        self.assertEqual(self.recorder.pending_results[self.ticker]["next"], 0)

    def test_restart_reloads_unsettled_tickers_only(self):
        self.recorder.market(market(self.ticker, "determined", result="yes"))
        other = "KXBTC15M-26DEC1016"
        self.recorder.market(market(other, "finalized", result="no", settlement_ts="2026-12-10T15:16:00Z"))
        self.recorder.flush()
        restarted = Recorder("KXBTC15M", writers(self.directory.name), lookback_hours=168)
        restarted.seed_unsettled()
        self.assertIn(self.ticker, restarted.pending_results)
        self.assertNotIn(other, restarted.pending_results)

    async def test_settle_due_records_finalized_payload(self):
        self.recorder.ensure_pending(self.ticker, unsubscribe=True)
        payload = market(
            self.ticker, "finalized", result="yes", settlement_ts="2026-12-10T15:16:30Z",
            settlement_value_dollars="1.0000", expiration_value="95100",
        )
        with patch("recorder.get_market", return_value=payload) as get_market:
            await self.recorder.settle_due()
        get_market.assert_called_once_with(self.ticker)
        self.assertNotIn(self.ticker, self.recorder.pending_results)
        self.recorder.flush()
        row = pq.read_table(f"{self.directory.name}/markets").to_pylist()[-1]
        self.assertEqual(row["result"], "yes")
        self.assertEqual(row["status"], "finalized")

    async def test_refresh_failures_back_off_and_keep_the_ticker(self):
        self.recorder.ensure_pending(self.ticker, unsubscribe=True)
        error = requests.HTTPError("HTTP 429")
        error.response = Response({}, status=429, headers={"Retry-After": "12"})
        with patch("recorder.get_market", side_effect=error):
            await self.recorder.settle_due()
        state = self.recorder.pending_results[self.ticker]
        self.assertEqual(state["failures"], 1)
        self.assertGreater(state["next"] - time.monotonic(), 10)
        self.assertIn(self.ticker, self.recorder.pending_results)

    async def test_settled_scan_uses_the_filter_and_lookback(self):
        with patch("recorder.discover", return_value=[]) as discover_mock:
            await self.recorder.scan_settled_once()
        series, status = discover_mock.call_args.args
        self.assertEqual((series, status), ("KXBTC15M", "settled"))
        cutoff = discover_mock.call_args.kwargs["min_settled_ts"]
        age = datetime.now(timezone.utc).timestamp() - cutoff
        self.assertAlmostEqual(age, 168 * 3600, delta=5)

    def test_market_pages_follow_cursor_and_stop(self):
        pages = [
            {"markets": [{"ticker": "KXBTC15M-A"}], "cursor": "next"},
            {"markets": [{"ticker": "KXBTC15M-B"}]},
        ]

        def fake_get(url, params, timeout):
            self.assertEqual(params["status"], "closed")
            self.assertEqual(params["series_ticker"], "KXBTC15M")
            return Response(pages.pop(0))

        with patch("recorder.requests.get", side_effect=fake_get):
            self.assertEqual(
                [row["ticker"] for row in get_markets("KXBTC15M", "closed")],
                ["KXBTC15M-A", "KXBTC15M-B"],
            )

        def always(url, params, timeout):
            return Response({"markets": [{"ticker": "KXBTC15M-A"}], "cursor": "again"})

        with patch("recorder.requests.get", side_effect=always) as get:
            rows = list(get_markets("KXBTC15M", "settled", min_settled_ts=1))
        self.assertEqual(len(rows), MAX_MARKET_PAGES)
        self.assertEqual(get.call_count, MAX_MARKET_PAGES)
