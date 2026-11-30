# Extraction scope and research uses

## First pilot

Run for 60 minutes on 20 markets and up to 50 observed wallets. Use public data
sources. Do not place orders, buy data, or deploy to another cloud region.

Select five eligible markets from each of four categories. Require outcome IDs
that match the protocol version, an end time beyond the run plus a margin, and
a usable REST book for each outcome. Save the exact sample in the run manifest.
Keep five resolved markets as a separate outcome sample.

## Source and field coverage

| Source | Saved data | Research use | Limit |
|---|---|---|---|
| Gamma | Questions, rules, events, categories, versions, outcome IDs, market state | Contract definitions and joins | Discovery state can lag closure; verify books |
| Data API v2 trades | Wallet, side, outcome, price, size, transaction hash, source time | Trade flow and wallet activity | Taker-side row observations; no complete maker/counterparty ledger |
| Data API v2 activity | Selected-wallet activity within the selected markets | Position lifecycle investigation | Page caps and selected-market scope; completeness must be checked |
| Data API v2 positions | Current open positions and platform-reported economics | Exposure snapshots and API PnL checks | No independent accounting validation or closed-position history |
| Data API v2 positions/snapshot (separate probe) | Daily historical wallet holdings and valuation fields | Daily exposure and accounting research | One wallet/day verified; not integrated into the one-hour collector; servable date range applies |
| Data API v2 holders | Top 20 holder samples per selected market | Ownership concentration screening | Not a full holder census |
| Data API v2 open interest | Selected-market open interest snapshots | Capital and activity measures | API definition and indexer freshness apply |
| Data API v2 history | One-minute price series for the prior 24 hours | Historical price comparisons | These are bucketed prices, not executable historical books |
| Data API v2 resolutions | Resolution state for five resolved markets | Outcome and oracle-state checks | Does not capture every proposal and dispute event |
| Data API v2 status | Serving and ingestion freshness | Separate indexer lag from HTTP delay | Status age and serving lag are distinct fields |
| CLOB REST | Full returned book snapshots | Spread and depth research | Snapshots only at request times |
| CLOB public stream | Initial books, quote changes, trades, lifecycle messages | Live liquidity and price research | No public order-owner history; gaps cannot be repaired fully |
| Polygon public RPC | Head and five transaction receipts with raw logs | Independent source access check | Version-specific decoding and economic reconciliation remain to be built |

Retain raw payloads and request context. Put typed observation envelopes in
Parquet, with payload fields available as JSON. Store all outcome IDs as strings
and amounts as decimal strings. Use the manifest to join outcome IDs to markets.
Keep snapshots, API observations, and chain logs distinct.

## Research capability after this pilot

Use the retained data to inspect market definitions, current exposure, price
history, liquidity snapshots, stream traffic, and source freshness. The pilot
also measures the collection workload and identifies source gaps.

The following analyses require more work before their results can be trusted:

- Maker/taker ratios, counterparties, and verified volume need version-specific
  fill decoding and deduplication of economic executions.
- Verified PnL needs fees, transfers, splits, merges, conversions, redemptions,
  historical positions, and a defined valuation and cost-basis method.
- Executable arbitrage studies need synchronized and validated books across all
  legs, fees, contract-rule equivalence, and an execution model.
- Price impact and markouts need signed fills joined to valid quote state at
  defined horizons. Source time and receive time must remain distinct.
- Cancellation rates and individual fill rates require order-level evidence
  that the public aggregate feed may not expose.
- Calibration needs resolved outcomes paired with the relevant historical
  probability observations. A trade price is not a stated trader forecast.
- Funding graphs and cross-asset studies need additional chain extraction and
  external price/event feeds.

## Efficiency and measurement

Use pooled HTTP connections and the live stream. Poll slow-changing data at
longer intervals. Cap request starts at two per second per host and keep a
bounded queue and one writer. Use local compressed files and DuckDB for this
test, avoiding a separate database service.

Report latency by endpoint and connection mode. Include sample count, success
rate, median, p95, maximum, bytes, and retries. Keep proxy/CDN delay, indexer
freshness, source timestamp age, local processing, and batch-write delay
separate. A CDN edge code does not identify the origin or test-computer region.

Record CPU quota, visible CPUs, memory limit, process RSS, cgroup memory,
throttling, queue depth, disk growth, and query time. Estimate storage growth
after the startup history fetch. Do not extrapolate a full-market deployment
from market count alone: activity and book depth vary.

## Paid-source decision

Use the measured gaps to decide whether a paid source is needed. A paid Polygon
RPC can improve log-query capacity and reliability for public blockchain data.
A historical order-book archive may supply past quotes that cannot be recovered
from fills. An indexed dataset can reduce bulk extraction and decoding work.
External financial feeds can support cross-asset research later.

Check coverage, timestamps, sampling, licensing, and price before selecting a
provider. No paid provider is selected or purchased in this pilot. NEX access
is a separate sandbox integration and does not supply missing production history.
The current Data API schema also lists free daily historical position snapshots.
A separate read probe returned a position for one wallet on 2026-11-29. Check
the available date range and `price_source`: a value can use a settlement price,
a recorded mark, or a cost-basis fallback. It is not a tick-level position ledger.

## Completion evidence

Review the final manifest, timing report, resource metrics, source-gap log, and
identifier audit. A finished process is not sufficient evidence of complete
data. Record any failed target and retain the associated observations. Keep raw
data and machine-specific run outputs outside Git. Publish source and project
documentation to the private repository.
