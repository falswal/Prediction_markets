"""Check identifier coverage and expose research limits in a collected run."""
import argparse
import json
from pathlib import Path
import time

import duckdb

from pilot import atomic_json, outcome_ids


def audit(path):
    path = Path(path)
    manifest = json.loads((path / "manifest.json").read_text())
    schema_version = manifest["schema_version"]
    assets = sorted({asset for m in manifest.get("markets", []) for asset in outcome_ids(m)})
    conditions = sorted({m["conditionId"] for m in manifest.get("markets", [])})
    result = {"run_state": manifest["state"], "schema_version": schema_version,
              "expected_assets": len(assets), "expected_conditions": len(conditions),
              "checks": {}, "limits": []}
    if schema_version < 2:
        result["limits"].append("Schema v1 omitted request context. Price-history rows cannot be assigned reliably to an outcome from normalized rows alone.")
    with duckdb.connect() as db:
        db.from_parquet(str(path / "observations-*.parquet")).create_view("observations")
        counts = db.execute("SELECT source,count(*) FROM observations GROUP BY source ORDER BY source").fetchall()
        result["source_counts"] = dict(counts)
        observed_assets = [r[0] for r in db.execute("SELECT DISTINCT asset_id FROM observations WHERE source='price_history'").fetchall()]
        result["checks"]["price_history_rows_have_asset"] = bool(observed_assets) and all(a and a in assets for a in observed_assets)
        result["price_history_assets"] = len([a for a in observed_assets if a in assets])
        result["price_history_missing_assets"] = sorted(set(assets)-set(observed_assets))
        trade_quality = db.execute("""
            SELECT count(*), count(*) FILTER (WHERE condition_id=''),
              count(*) FILTER (WHERE asset_id=''),
              count(*) FILTER (WHERE try_cast(json_extract_string(payload_json,'$.price') AS DECIMAL(38,18)) NOT BETWEEN 0 AND 1),
              count(*) FILTER (WHERE try_cast(json_extract_string(payload_json,'$.size') AS DECIMAL(38,18)) <= 0)
            FROM observations WHERE source='trades'
        """).fetchone()
        result["trade_rows"] = trade_quality[0]
        result["trade_missing_condition"] = trade_quality[1]
        result["trade_missing_asset"] = trade_quality[2]
        result["trade_price_out_of_range"] = trade_quality[3]
        result["trade_nonpositive_size"] = trade_quality[4]
        result["checks"]["trade_identifiers_present"] = trade_quality[1:3] == (0, 0) and trade_quality[0] > 0
        book_assets = {r[0] for r in db.execute("""
            SELECT DISTINCT asset_id FROM observations
            WHERE source='market_stream' AND json_extract_string(payload_json,'$.event_type')='book'
        """).fetchall()}
        result["initial_stream_book_assets"] = len(set(assets) & book_assets)
        result["stream_missing_book_assets"] = sorted(set(assets)-book_assets)
        result["checks"]["all_assets_have_stream_snapshot"] = bool(assets) and not result["stream_missing_book_assets"]
        result["stream_event_types"] = dict(db.execute("""
            SELECT coalesce(json_extract_string(payload_json,'$.event_type'),'missing'), count(*)
            FROM observations WHERE source='market_stream' GROUP BY 1 ORDER BY 1
        """).fetchall())
        delay = db.execute("""
            WITH t AS (
                SELECT received_at,try_cast(source_time AS DOUBLE) AS ts
                FROM observations WHERE source='market_stream'
            ), d AS (
                SELECT (received_at - CASE WHEN ts>1e12 THEN ts/1000 ELSE ts END)*1000 AS ms
                FROM t WHERE ts IS NOT NULL AND ts>0
            ) SELECT count(*),median(ms),quantile_cont(ms,0.95),min(ms),max(ms) FROM d
        """).fetchone()
        result["source_to_receive_estimate_ms"] = dict(zip(["samples", "median", "p95", "minimum", "maximum"], delay))
        result["source_to_receive_by_event_type"] = [dict(zip(
            ["event_type", "samples", "median_ms", "p95_ms", "minimum_ms", "maximum_ms"], r))
            for r in db.execute("""
                WITH t AS (
                    SELECT received_at,try_cast(source_time AS DOUBLE) AS ts,
                           json_extract_string(payload_json,'$.event_type') AS event_type
                    FROM observations WHERE source='market_stream'
                ), d AS (
                    SELECT event_type,(received_at-CASE WHEN ts>1e12 THEN ts/1000 ELSE ts END)*1000 AS ms
                    FROM t WHERE ts IS NOT NULL AND ts>0
                ) SELECT event_type,count(*),median(ms),quantile_cont(ms,.95),min(ms),max(ms)
                  FROM d GROUP BY event_type ORDER BY event_type
            """).fetchall()]
        result["checks"]["raw_chain_receipts_present"] = result["source_counts"].get("rpc_receipt", 0) > 0
        receipt_errors = db.execute("""
            SELECT count(*) FROM observations WHERE source='rpc_receipt'
            AND (json_extract(payload_json,'$.result') IS NULL
                 OR json_extract(payload_json,'$.result')='null'
                 OR json_extract(payload_json,'$.error') IS NOT NULL)
        """).fetchone()[0]
        result["receipt_errors_or_null"] = receipt_errors
    result["limits"].extend([
        "Content-hash deduplication identifies repeated API row observations, not unique economic fills.",
        "Book snapshots and updates are retained; full book reconstruction and gap validation are not implemented.",
        "Source-to-receive delay depends on clock agreement and source timestamp semantics; it is not one-way network latency.",
        "Snapshot timestamps can predate subscription. Use event-type delay groups; do not interpret old snapshots as slow network delivery.",
        "Only sampled raw chain receipts are retained. Maker/taker reconciliation, lifecycle decoding, and verified PnL remain untested.",
        "Wallet positions are current open-position samples. Closed-position history and funding graphs are not covered.",
        "Holder reads are top-holder samples. These are not a complete participant census.",
        "Automatic continuation of an interrupted collector run is not implemented.",
    ])
    gaps = [json.loads(line) for line in (path / "gaps.jsonl").read_text().splitlines()]
    result["gap_counts"] = {}
    for gap in gaps:
        source = gap["source"]
        result["gap_counts"][source] = result["gap_counts"].get(source, 0) + 1
    result["audited_at"] = time.time()
    atomic_json(path / "audit.json", result)
    lines = ["# Extraction coverage audit", "", f"Run state: {result['run_state']}.", "",
             "| Check | Result |", "|---|---|"]
    lines.extend(f"| {name} | {'Pass' if passed else 'Review required'} |" for name, passed in result["checks"].items())
    lines.extend(["", f"Price-history outcome coverage: {result['price_history_assets']}/{len(assets)}.",
                  f"Initial stream book coverage: {result['initial_stream_book_assets']}/{len(assets)}.",
                  f"Trade row observations: {result['trade_rows']}.", "", "## Limits", ""])
    lines.extend("- " + limit for limit in result["limits"])
    (path / "AUDIT.md").write_text("\n".join(lines) + "\n")
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("run_directory")
    args = parser.parse_args()
    print(json.dumps(audit(args.run_directory), indent=2))
