# Kalshi KXBTC15M Recorder

Long-running recorder for Kalshi KXBTC15M markets, writing daily Parquet files.

## Setup on Lightsail

```bash
git clone https://github.com/sanjaysangwan/Kalshi-Collector.git
cd Kalshi-Collector
python3 -m venv ~/venv
source ~/venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
# Edit .env with your key ID and PEM path
```

Place your PEM at the path specified in `.env` (recommended: `/home/ubuntu/secrets/kalshi.pem`, mode 600).

## Run with systemd

```bash
sudo cp kalshi-recorder.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now kalshi-recorder
sudo journalctl -u kalshi-recorder -f
```

Data lands in `$DATA_DIR` partitioned by date.

## Rollover and saved data

The recorder listens for market lifecycle events and adds newly created or activated
contracts to its existing stream subscriptions. REST discovery runs in parallel
every `MARKET_POLL_SECONDS` (default 2) and includes unopened contracts whose scheduled
open is within one minute. Closed contracts are refreshed until settlement. If the
order-book stream has a sequence gap, the recorder reconnects and rebuilds from fresh
snapshots. Events that arrive while disconnected can be missed.

Parquet files are written as unique parts in UTC date partitions. A part is published
after it is closed, and buffered rows are flushed every `FLUSH_SECONDS` (default 5),
at the row threshold, on UTC date change, or on graceful shutdown. A sudden process
or host crash can lose buffered rows. Keep older files in a separate dataset directory
when upgrading because the schema now includes decimal prices and quantities, typed
depth levels, and the WebSocket connection ID, subscription ID, and sequence number.
Exchange timestamps and sequence numbers are null when the feed omits them.

Use Python 3.12 to match GitHub Actions. Run the smoke tests with
`python -m unittest discover -s tests -v`. Tests use a simulated WebSocket and real
Parquet files and require no Kalshi credentials.

## BRTI feed

The recorder uses the existing Kalshi credentials on a separate WebSocket
connection for the [CF Benchmarks value channel](https://docs.kalshi.com/websockets/cfbenchmarks-value).
The Kalshi account needs access to `BRTI`. Data is written to
`brti/date=YYYY-MM-DD/` alongside the Kalshi datasets. Each row contains
the index symbol, USD value, provider timestamp, and local receive time.
Set `KALSHI_BRTI_ENABLED=0` to disable this connection.

## Local dashboard

From this checkout on your Mac, run `npm start` with Node.js 18 or newer,
then open `http://127.0.0.1:8765`. The dashboard uses the
`kalshi-collector` alias in your SSH config and needs `ssh` and `rsync`
available locally, plus `rsync` on Lightsail. If your key has a passphrase,
load it into your Mac's SSH agent before starting the dashboard.

The dashboard shows recorder status, disk space, and recording freshness.
**Copy new files** copies completed Parquet files over SSH to
`Kalshi-Parquet-Backup/` inside this checkout, keeping the dataset and date directories.
Git ignores the backup folder.
Set `KALSHI_BACKUP_DIR` before starting to choose another local directory.

The **Interruptions and errors** panel reads the Lightsail systemd journal
over SSH. The first check looks back 24 hours. Later checks resume from the
last successful journal check. It shows up to 50 events, flags BRTI, quote,
and order-book files older than two minutes, and reports when SSH or journal
access is unavailable. It can only use journal entries Lightsail still
retains. The newest 1,000 journal entries are read per check. The dashboard
stores check times and recent events in a Git-ignored file on your Mac.

Use **Clear dashboard history** after setup or planned maintenance to start
a new local history. This leaves the Lightsail journal and current health
alerts intact and continues showing new incidents.
