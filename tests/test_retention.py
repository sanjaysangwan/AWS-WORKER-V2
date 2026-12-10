import unittest
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from recorder import Recorder, SCHEMAS
from writer import DailyParquetWriter, prune_partitions


def build(directory, retention_days=0):
    writers = {name: DailyParquetWriter(directory, name, schema) for name, schema in SCHEMAS.items()}
    return Recorder("KXBTC15M", writers, retention_days=retention_days)


class RetentionTest(unittest.TestCase):
    def test_default_keeps_old_partitions_and_a_positive_value_deletes_them(self):
        now = datetime(2026, 12, 10, tzinfo=timezone.utc)
        with TemporaryDirectory() as directory:
            root = Path(directory)
            old = root / "trades" / "date=2020-01-01"
            kept = root / "markets" / "date=2026-12-03"
            odd = root / "trades" / "date=not-a-date"
            other = root / "notes" / "date=2020-01-01"
            for path in (old, kept, odd, other):
                path.mkdir(parents=True)
                (path / "part.parquet").write_bytes(b"x")

            self.assertEqual(prune_partitions(root, 0, now), [])
            self.assertTrue(old.exists())

            recorder = build(directory, retention_days=0)
            self.assertEqual(recorder.prune(now), [])
            self.assertTrue(old.exists())

            removed = prune_partitions(root, 7, now)
            self.assertEqual(removed, [old])
            self.assertFalse(old.exists())
            self.assertTrue(kept.exists())
            self.assertTrue(odd.exists())
            self.assertTrue(other.exists())

            again = build(directory, retention_days=7)
            self.assertEqual(again.prune(now), [])
