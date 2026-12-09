# Kalshi KXBTC15M Recorder

Long-running recorder for Kalshi KXBTC15M markets, writing daily Parquet files.

## Setup on Lightsail

```bash
git clone https://github.com/sanjaysangwan/AWS-WORKER-V2.git
cd AWS-WORKER-V2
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
