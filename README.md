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
Startup refuses `KALSHI_API_KEY_ID` when it is empty, `your-key-id-here`, or begins with `CHANGE_ME`,
and refuses a missing or empty PEM. The message names the problem and does not print the key id.

## Run with systemd

```bash
sudo cp kalshi-recorder.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now kalshi-recorder
sudo journalctl -u kalshi-recorder -f
```

Data lands in `$DATA_DIR` partitioned by date.

## Rollover, settlement, and saved data

The recorder listens for market lifecycle events and adds newly created or activated
contracts to its existing stream subscriptions. A deactivated market stays subscribed.
`close_date_updated` follows the new close: a close moved into the past leaves the live
book and is queued for a settlement read, and a close moved into the future subscribes
again. REST discovery runs every `MARKET_POLL_SECONDS` (default 2) for `open` and
`unopened` markets, including unopened contracts whose scheduled open is within one
minute, and every 15 seconds for `closed` and `paused`. If the order-book stream has a
sequence gap, or a frame cannot be parsed, the recorder reconnects and rebuilds from
fresh snapshots. Reconnects wait 1 second, then 2, 4, and so on up to 30 seconds, and
that wait resets after a socket has stayed up for 30 seconds. Events that arrive while
disconnected can be missed.

Kalshi's REST `status` is `initialized`, `active`, `inactive`, `closed`, `determined`,
`disputed`, `amended`, or `finalized`. `settled` is not one of those values. It is only
a `GET /markets` filter, and that filter means `finalized`. The result is stored when
status is `determined`. `finalized` updates the same ticker with `settlement_ts` and
`settlement_value`. `disputed` and `amended` stay in the refresh set. The websocket
payout event is `settled`; that event queues a REST read, and the REST read is what
records `finalized`.

Per-ticker refreshes start at 15 seconds and back off to 5 minutes, honoring
`Retry-After` when Kalshi sends one. A market still unresolved after 2 hours is logged
and kept, because a dispute can last longer than that. On startup, and every 15 minutes,
the recorder reloads non-finalized tickers from the local `markets` dataset and from
`GET /markets?status=settled` over `SETTLEMENT_LOOKBACK_HOURS` (default 168). Each scan
stops after 20 pages and keeps the newest markets. That lookback is what fills in
settlements missed while the process was down.

Parquet files are written as unique parts in UTC date partitions. A part is published
after it is closed, and buffered rows are flushed every `FLUSH_SECONDS` (default 5),
at the row threshold, on UTC date change, or on graceful shutdown. A sudden process
or host crash can lose buffered rows. Keep older files in a separate dataset directory
when upgrading because the schema now includes decimal prices and quantities, typed
depth levels, the WebSocket connection ID, subscription ID, and sequence number, plus
`settlement_ts` and `settlement_value` on `markets`.
Exchange timestamps and sequence numbers are null when the feed omits them.

Partitions stay on disk until `DATA_RETENTION_DAYS` is set. The default is `0`, which
deletes nothing. A positive value deletes `date=YYYY-MM-DD` directories under `bbo`,
`trades`, `orderbook`, and `markets` once that UTC date is older than the given number
of days. The check runs at startup and then about once an hour.

Use Python 3.12 to match GitHub Actions. Run the smoke tests with
`python -m unittest discover -s tests -v`. Tests use a simulated WebSocket and real
Parquet files and require no Kalshi credentials.
