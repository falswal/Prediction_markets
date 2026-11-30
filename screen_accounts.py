"""Screen observed trade activity without treating estimates as verified PnL."""
import argparse
import json
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

import duckdb


def screen(run, output):
    run = Path(run)
    manifest = json.loads((run / "manifest.json").read_text())
    if manifest.get("state") != "finished":
        raise ValueError("Screen a finished run")
    markets = {str(m["conditionId"]): m for m in manifest["markets"]}
    wallets = {}
    with duckdb.connect() as db:
        source = str(run / "observations-*.parquet")
        records = db.execute("""SELECT source,payload_json,received_at FROM read_parquet(?)
            WHERE source IN ('trades','wallet_value','wallet_pnl','wallet_closed','polygon_fills')
            ORDER BY received_at""", [source]).fetchall()
    values, pnl, closed, chain_counts = {}, {}, {}, {}
    for source, payload, received_at in records:
        row = json.loads(payload, parse_float=Decimal)
        wallet = str(row.get("proxy_wallet", "")).lower()
        if source == "wallet_value" and wallet:
            values[wallet] = (row.get("value"), received_at)
        elif source == "wallet_pnl" and wallet:
            pnl[wallet] = (row.get("points", []), received_at)
        elif source == "wallet_closed" and wallet and row.get("token_id"):
            closed.setdefault(wallet, {})[row["token_id"]] = row.get("realized_pnl")
        elif source == "polygon_fills" and not row.get("exchange_counterparty"):
            for role in ("maker", "taker"):
                if row.get(role):
                    counts = chain_counts.setdefault(row[role], {"maker": 0, "taker": 0})
                    counts[role] += 1
    for source, payload, _ in records:
        if source != "trades":
            continue
        row = json.loads(payload, parse_float=Decimal)
        wallet = row.get("proxy_wallet")
        if not wallet:
            continue
        try:
            timestamp = int(row["timestamp"])
            size, price = Decimal(str(row["size"])), Decimal(str(row["price"]))
            if not size.is_finite() or not price.is_finite() or size <= 0 or not 0 <= price <= 1:
                raise ValueError("Invalid price or size")
            day = datetime.fromtimestamp(timestamp, timezone.utc).date().isoformat()
        except (KeyError, ValueError, InvalidOperation, OverflowError, OSError):
            continue
        item = wallets.setdefault(wallet.lower(), {"days": {}, "conditions": set(),
                                                   "groups": set(), "notional": Decimal(0), "rows": 0})
        item["rows"] += 1
        item["days"][day] = item["days"].get(day, 0) + 1
        condition = str(row.get("condition_id", ""))
        item["conditions"].add(condition)
        market = markets.get(condition, {})
        item["groups"].update(market.get("selected_categories", []))
        group = market.get("pilot_group")
        if group:
            item["groups"].add(group)
        item["notional"] += size * price
    result = []
    for wallet in wallets.keys() | values.keys() | pnl.keys() | closed.keys() | chain_counts.keys():
        item = wallets.get(wallet, {"rows": 0, "days": {}, "notional": Decimal(0),
                                    "conditions": set(), "groups": set()})
        position_value, valued_at = values.get(wallet, (None, None))
        realized = [Decimal(str(v)) for v in closed.get(wallet, {}).values() if v is not None]
        gains = sum(v for v in realized if v > 0)
        losses = -sum(v for v in realized if v < 0)
        average = item["notional"] / item["rows"] if item["rows"] else None
        result.append({"wallet": wallet, "observed_trade_rows": item["rows"],
                       "observed_daily_rows_utc": item["days"],
                       "observed_markets": len(item["conditions"]),
                       "observed_categories": sorted(item["groups"]),
                       "observed_trade_notional": str(item["notional"]),
                       "average_observed_trade_notional": str(average) if average is not None else None,
                       "reported_pnl_latest_point": (pnl.get(wallet, ([], None))[0] or [None])[-1],
                       "closed_position_sample_size": len(realized),
                       "closed_position_sample_win_rate": sum(v > 0 for v in realized)/len(realized) if realized else None,
                       "closed_position_sample_profit_factor": str(gains/losses) if losses else None,
                       "reported_position_value": position_value, "position_value_observed_at": valued_at,
                       "average_trade_to_reported_position_value": str(average/Decimal(str(position_value)))
                           if average is not None and position_value is not None
                           and Decimal(str(position_value)) > 0 else None,
                       "polygon_fill_rows_by_role": chain_counts.get(wallet),
                       "classification": "insufficient evidence"})
    result.sort(key=lambda item: (-item["observed_trade_rows"], item["wallet"]))
    output = Path(output)
    if output.exists():
        raise FileExistsError(output)
    output.write_text(json.dumps({"source_run": str(run.resolve()),
        "selection": "Rank by observed taker trade rows in the selected markets and captured time window.",
        "limitations": ["Activity is sample-dependent and is not a full daily count.",
          "Content hashes can merge indistinguishable fills. Rows are not verified economic executions.",
          "Wallets are addresses and do not establish beneficial ownership.",
          "Only captured wallet endpoints contribute platform metrics. The closed-position sample may be incomplete.",
          "Reported portfolio positions exclude cash; the exposure ratio uses collection-time position value.",
          "Polygon role counts are evidence of executed fills. Account reconciliation and participant classifications remain unverified."],
        "accounts": result}, indent=2, default=str) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("run")
    parser.add_argument("output")
    args = parser.parse_args()
    screen(args.run, args.output)
