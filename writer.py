import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

DATASETS = ("bbo", "trades", "orderbook", "markets")


class DailyParquetWriter:
    def __init__(self, base_dir, dataset, schema, flush_rows=5000):
        self.base_dir = Path(base_dir) / dataset
        self.schema = schema
        self.flush_rows = flush_rows
        self.date = None
        self.buffer = []

    def add(self, row):
        received = row.get("local_ts") or row.get("recorded_at")
        day = (received or datetime.now(timezone.utc)).astimezone(timezone.utc).date()
        if self.date != day:
            self.flush()
            self.date = day
        self.buffer.append(row)
        if len(self.buffer) >= self.flush_rows:
            self.flush()

    def flush(self):
        if not self.buffer:
            return
        directory = self.base_dir / f"date={self.date}"
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / f"part-{uuid4().hex}.parquet"
        temporary = path.with_suffix(".tmp")
        try:
            table = pa.Table.from_pylist(self.buffer, schema=self.schema)
            pq.write_table(table, temporary, compression="zstd")
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)
        self.buffer.clear()

    def close(self):
        self.flush()


def prune_partitions(base_dir, retention_days, now=None):
    """Delete UTC date partitions older than retention_days. Zero or negative keeps everything."""
    if not retention_days or retention_days <= 0:
        return []
    now = now or datetime.now(timezone.utc)
    cutoff = (now - timedelta(days=retention_days)).date()
    removed = []
    root = Path(base_dir)
    for name in DATASETS:
        dataset = root / name
        if not dataset.is_dir():
            continue
        for part in list(dataset.glob("date=*")):
            if part.is_symlink() or not part.is_dir():
                continue
            try:
                day = datetime.strptime(part.name.removeprefix("date="), "%Y-%m-%d").date()
            except ValueError:
                continue
            if day < cutoff:
                shutil.rmtree(part)
                removed.append(part)
    return removed
