# Prediction market extraction pilot

Collect public market observations for research into market prices, liquidity,
wallet activity, and resolution. Measure collection performance before allocating
more resources.

## Extraction engine

Install the pinned packages in a Python 3.12 environment. Use one new output
directory for each capture. The examples use the virtual environment below.

```sh
# Full open-market catalogue, with a two-minute live capture after discovery.
.venv/bin/python extract.py --output runs/universe-01 --seconds 120

# Collect a category and an additional market. Exclusion takes priority.
.venv/bin/python extract.py --output runs/focus-01 --category politics \
  --market 559652 --exclude market-slug-to-ignore

# Backfill one market. The time interval is start-inclusive and end-exclusive.
.venv/bin/python extract.py --output runs/history-01 --market 559652 \
  --start 1796012155 --end 1796015755

# Screen a closed capture and save a local list of account candidates.
.venv/bin/python screen_accounts.py runs/focus-01 runs/focus-01/accounts.json
```

Repeat `--market`, `--category`, `--exclude`, or `--wallet` for multiple
values. Market selection accepts numeric IDs and slugs. Category selection uses
Gamma tag slugs. With no selection, the engine follows Gamma's full open
catalogue. The live subscription requires an open market with an order book
and a supported outcome ID. The manifest records the selected scope and the
number of books observed on each transport. Refresh discovery every five minutes.
Open-market status can change while the catalogue is being paged.

Live capture uses sharded CLOB WebSockets, batched REST books, Data API trade
pages, and Polygon exchange logs. A disconnected shard requests a fresh
snapshot. The block checkpoint advances after each saved range. To resume
Polygon after a restart, use its saved `next_block` as `--from-block` in a new
output directory with the same scope. Captured blocks lag the chain tip by
32 blocks. This delay does not guarantee finality. Scoped runs save decoded
CTF Exchange V2 fills for mapped assets. Unfiltered runs also archive raw logs
from the configured exchanges. Other event layouts and older contracts need
decoder and deployment-range validation. Polygon cannot restore quote changes.

The historical mode captures current Gamma metadata, dated Data API trades,
Data API and CLOB price history, and resolution data when present. Use both
`--from-block` and `--to-block` for an explicit Polygon backfill. Verify that
these block bounds match the intended time window. Public APIs can limit the
available dates and pages. See the gap log for capped or failed reads.
Historical WebSocket messages and historical depth require an earlier archive.

Add a public address with `--wallet` to capture platform-reported portfolio
value, PnL, open and closed positions, and wallet activity. These wallet queries
have account-wide scope. The screening tool combines available data with
selected-market trade activity. It shows closed-position sample win rate and
profit factor when supported. The position value excludes cash. Participant
classification requires separate evidence and is left unresolved.

Runs save gzip-compressed source records and Zstandard-compressed Parquet for
DuckDB queries. The default output limit is 2 GiB. Change it with
`--max-output-gib`. The collector also stops when free space falls below
1 GiB. A zero or absent `--seconds` runs until stopped or until a resource
limit applies. Use persistent storage and a retention policy on the remote
server. Keep results outside Git. This code does not install a server service.

## Run

Use Python 3.12 and install the pinned packages in `requirements.txt` in a virtual
environment. The current cloud computer also has local packages in `.deps`.

```sh
python -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m unittest -v
.venv/bin/python pilot.py --output runs/pilot-01 --seconds 3600
```

For the current cloud setup, use `PYTHONPATH=.deps python` in place of
`.venv/bin/python`. A smoke run uses `--seconds 45 --markets 4 --wallets 2
--samples 2`. Use a new output directory for each run. SIGINT and SIGTERM request
a clean stop. The run creates `progress.json` every five seconds and a final
`REPORT.md`. To rebuild a report from flushed output:

```sh
PYTHONPATH=.deps python pilot.py --output runs/pilot-01 --report
```

Check identifier and source coverage after collection:

```sh
PYTHONPATH=.deps python audit.py runs/pilot-01
```

This creates `audit.json` and `AUDIT.md`. A run can finish while coverage checks
still require review. Source timestamps are grouped by event type because an
initial snapshot can describe a book last changed before the subscription.

## Scope and sources

The default run selects five eligible markets from each of politics, economics,
sports, and crypto, using Gamma's volume order within the first 100 results per
group. It excludes duplicate market IDs and requires working outcome mappings.
Require end times beyond the pilot window plus a margin, and verify each
outcome's REST book before selection. Discovery flags can lag market closure.
It records the sample and selection time in `manifest.json`. This is a test
sample, not a representative sample of all markets.

- Gamma supplies questions, rules, event links, outcome mappings, and versions.
- Data API v2 supplies trade observations, wallet activity, open positions,
  holders, open interest, price history, source freshness, and resolutions.
- Production CLOB supplies book snapshots and the public live market stream.
- Public Polygon RPC supplies the current block number and up to five sampled
  transaction receipts. No paid service or trading credential is needed.

The collector selects CTF token IDs or Protocol V2 position IDs from the market
version. It rejects unsupported versions and incomplete outcome mappings. A run
that finds only one protocol version records that limit.

NEX is a separate access-controlled sandbox. Its test books are not used as
production data. External asset feeds and historical book vendors are later
options, after this test identifies the required coverage.

## Collection and storage

Use one asynchronous process, pooled HTTP connections, a bounded stream queue,
and one file writer. Requests start at most twice per second per host. The client
honors Retry-After, retries transient failures up to three times, and pauses
failed sources. A permanent request error pauses only that request resource;
it does not pause other outcomes. A host lock limits requests to one in flight
per host.

At startup, fetch up to 100 pages of 1,000 trades, stopping at a local 24-hour
cutoff. Market-scoped date filters are ignored by Data API v2, so the collector
checks row timestamps. Report a page cap as incomplete history. Choose at most
50 wallet addresses in sorted order from this sample.

During the timed collection window:

- Receive book updates continuously. Request initial snapshots on subscription.
- Fetch recent trades every 30 seconds with a 150-second overlap window.
- Fetch open interest and freshness every minute.
- Fetch metadata, REST books, and sampled wallet activity/open positions every
  five minutes. Wallet reads use at most three pages per request shape.
- Fetch selected holder samples, minute price history, five resolved-market
  records, sampled receipts, and benchmarks once.

Use 100-row trade pages during live polling and follow cursors to the cutoff,
with a 5,000-row limit per poll. Use 1,000-row pages for the initial history fetch.
This reduces repeated old-row downloads in quiet markets while preserving the
live poll's maximum row budget. A reached cap is recorded as incomplete coverage.

Save raw responses to compressed JSON lines. Store typed observation envelopes
in Zstandard-compressed Parquet batches, with the exact row in `payload_json`.
The envelope carries the source, source time, receive time, storage batch time,
condition ID, asset ID, schema version, request context, and a content hash.
Keep outcome IDs from request parameters for price-history rows that omit them.
Raw responses also retain request context. Decimal JSON values
are retained as decimal strings rather than converted to binary floating point.
Stored time is batch serialization time; receive-to-file timing also measures
the file replacement. It does not claim a power-loss durability guarantee.

SQLite tracks repeated trade row observations. Raw responses retain repeats.
Identical public API rows can also describe indistinguishable fills; therefore,
the normalized table is not a verified economic-fill ledger. Use on-chain
version-specific decoding and reconciliation before calculating verified volume,
counterparty roles, or PnL.

Checkpoints record cursors after a flush. These are audit evidence for each page
walk. Automatic continuation of a stopped run is not implemented. A replacement
run uses a new directory and repeats the bounded lookback. Stored SQLite hashes
support replay deduplication within a store, which is covered by a unit test.

## Performance checks and limits

Record HTTP header and total response times, status, bytes, retries, and available
CDN edge headers for every request. Use 30 paced pooled samples for a Gamma
lookup, a market-filtered trade lookup, and one actual CLOB book. Also use three
fresh curl connections per service to record DNS, connect, TLS, first-byte, and
total times. Cold CLOB probes use its clock endpoint, so cold/warm CLOB values
are not a controlled comparison of the same payload.

Record live-stream handshake, first message, message rate, and bytes. Sample
process CPU, memory, cgroup memory, output bytes, CPU throttling counters, and
queue depth every five seconds. Measure normalization, writes, receive-to-file
batch delay, and a final DuckDB query. The extraction process has no application
server; remote API latency and local processing are measured separately.

The cloud proxy is part of these measurements. A CDN edge location does not
identify the test computer or the origin server. These checks measure client
observations, not Polymarket's capacity or internal processing time.

The collection window lasts 60 minutes after a preflight capped at five minutes.
Stop early at 2 GiB output, less than 1 GiB free disk, or cgroup memory above
6 GiB for 30 seconds. Stop output lists any interrupted one-time jobs. Memory
and disk safety checks run every five seconds. There is no silent quote-gap
recovery: disconnects are recorded and the next subscription requests snapshots.
Live events are retained for later book reconstruction; full order-book state
validation is not yet implemented.

Targets are local normalization p95 below 100 ms, no persistent queue growth,
process memory below 4 GiB, and CPU below 70% of effective quota. A full pilot
must be reviewed against these targets; a successful process exit alone does
not establish complete data or production readiness.

Run outputs stay outside Git. `manifest.json` records hardware and dependencies;
`metrics.jsonl` contains measurements; `gaps.jsonl` lists unavailable or incomplete
coverage; `summary.json` and `REPORT.md` contain final results. Requests may be
cached or throttled. A one-hour test cannot establish daily traffic patterns.

## Source references

- [Data API v2 migration](https://docs.polymarket.com/migrate/data-api-v1-to-v2.md)
- [Data API schema](https://data-api.polymarket.com/v2/openapi.json)
- [Gamma schema](https://docs.polymarket.com/api-spec/gamma-openapi.yaml)
- [Protocol V2 identifiers](https://docs.polymarket.com/migrate/polymarket-v2/api-integrations.md)
- [Market stream schema](https://docs.polymarket.com/asyncapi.json)
- [NEX sandbox](https://docs.polymarket.com/nex/overview.md)
