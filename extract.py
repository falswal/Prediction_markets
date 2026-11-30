"""Collect public market data into bounded, compressed run directories."""
import argparse
import asyncio
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import re
import signal
import time

import websockets

from pilot import CLOB, DATA, GAMMA, RPC, WS, Pilot, atomic_json, cursor_from, dumps, outcome_ids, report, rows_from

EXCHANGES = [
    "0xE111180000d2663C0091e4f400237545B87B996B",
    "0xe2222d279d744050d28e00520010520000310F59",
    "0xe3333700cA9d93003F00f0F71f8515005F6c00Aa",
]
CTF_FILL = "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee"


def selected_fill(log, asset_map):
    topics = log.get("topics", [])
    data = log.get("data", "")
    if (len(topics) != 4 or topics[0] != CTF_FILL or len(data) != 450
            or log.get("address", "").lower() not in {address.lower() for address in EXCHANGES[:2]}):
        return None
    try:
        asset = str(int(data[66:130], 16))
    except ValueError:
        return None
    if asset not in asset_map:
        return None
    maker, taker = ("0x"+topic[-40:].lower() for topic in topics[2:4])
    return {**log, "asset_id": asset, "condition_id": asset_map[asset],
            "maker": maker, "taker": taker,
            "exchange_counterparty": taker == log["address"].lower()}


class Extractor(Pilot):
    async def archive_catalogue(self, markets, selected, excluded):
        included = [market for market in markets
                    if str(market["id"]) not in excluded and market.get("slug") not in excluded
                    and market.get("conditionId")]
        if included:
            await self.emit("gamma_catalog", (included, time.time()), included)
        fields = ("id", "slug", "question", "conditionId", "version", "outcomes",
                  "clobTokenIds", "positionIds", "enableOrderBook", "closed")
        for market in included:
            selected[str(market["id"])] = {field: market[field] for field in fields if field in market}

    async def discover(self):
        tags = []
        for slug in self.args.category:
            result = await self.client.request("gamma_tag", f"{GAMMA}/tags/slug/{slug}")
            if not result or not result[0].get("id"):
                raise RuntimeError(f"Cannot resolve category {slug}")
            tags.append((result[0]["id"], slug))
        selected = {}
        groups = {}
        excluded = set(self.args.exclude)
        selectors = set(self.args.market)
        for tag, category in tags or [(None, None)]:
            if tag is None and selectors:
                continue
            cursor = None
            seen = set()
            while True:
                params = {"closed": "false", "limit": 100, "include_tag": "true"}
                if tag is not None:
                    params["tag_id"] = tag
                if cursor:
                    params["after_cursor"] = cursor
                result = await self.client.request("gamma_catalog", GAMMA + "/markets/keyset", params)
                if not result:
                    raise RuntimeError("Gamma discovery is incomplete")
                await self.archive_catalogue(result[0]["markets"], selected, excluded)
                for market in result[0]["markets"]:
                    key = str(market["id"])
                    if category:
                        groups.setdefault(key, set()).add(category)
                cursor = result[0].get("next_cursor")
                if not cursor:
                    break
                if cursor in seen:
                    raise RuntimeError("Gamma returned a repeated cursor")
                seen.add(cursor)
        for selector in selectors - excluded:
            route = "/markets/" if selector.isdecimal() else "/markets/slug/"
            result = await self.client.request("gamma_market", GAMMA + route + selector)
            if not result:
                raise RuntimeError(f"Cannot resolve market {selector}")
            await self.archive_catalogue([result[0]], selected, excluded)
        self.markets = list(selected.values())
        for market in self.markets:
            market["selected_categories"] = sorted(groups.get(str(market["id"]), ()))
        self.by_condition = {m["conditionId"]: m for m in self.markets}
        self.asset_map = {}
        self.chain_assets = {}
        for market in self.markets:
            try:
                assets = outcome_ids(market)
            except ValueError as error:
                self.store.gap("asset_mapping", f"{market['id']}: {error}")
                continue
            self.chain_assets.update({asset: market["conditionId"] for asset in assets})
            if market.get("enableOrderBook") and not market.get("closed"):
                self.asset_map.update({asset: market["conditionId"] for asset in assets})
        self.manifest.update(markets=self.markets, live_assets=len(self.asset_map),
                             catalogue_completed_at=time.time())
        atomic_json(self.path / "manifest.json", self.manifest)

    async def shard(self, assets):
        subscribed = set(assets)
        received_books = set()
        delay = 1
        while True:
            try:
                async with websockets.connect(WS, open_timeout=15, max_size=32*1024**2,
                                               max_queue=16) as ws:
                    await ws.send(dumps({"type": "market", "assets_ids": assets,
                                         "initial_dump": True}))
                    next_ping = time.monotonic()+8
                    while True:
                        if time.monotonic() >= next_ping:
                            await ws.send("PING")
                            next_ping = time.monotonic()+8
                        try:
                            frame = await asyncio.wait_for(ws.recv(), timeout=8)
                        except TimeoutError:
                            await ws.send("PING")
                            frame = await asyncio.wait_for(ws.recv(), timeout=10)
                        if frame == "PONG":
                            continue
                        received = time.time()
                        payload = json.loads(frame, parse_float=Decimal)
                        events = payload if isinstance(payload, list) else [payload]
                        selected = []
                        for event in events:
                            if not isinstance(event, dict):
                                continue
                            if event.get("asset_id") in subscribed:
                                selected.append(event)
                            elif event.get("price_changes"):
                                changes = [p for p in event["price_changes"] if p.get("asset_id") in subscribed]
                                if changes:
                                    selected.append({**event, "price_changes": changes})
                        events = selected
                        received_books.update(e["asset_id"] for e in events if
                                              e.get("event_type") == "book" and e.get("asset_id") in subscribed)
                        self.covered.update(received_books)
                        self.stream_bytes += len(frame)
                        delay = 1
                        if events:
                            await self.emit("market_stream", (events, received), events)
            except (OSError, TimeoutError, ValueError, websockets.WebSocketException) as error:
                self.store.gap("market_stream", f"{type(error).__name__}; shard of {len(assets)} assets. Quote history may have a gap.")
                await asyncio.sleep(delay)
                delay = min(60, delay*2)

    async def refresh_books(self):
        assets = sorted(self.asset_map)
        for index in range(0, len(assets), 100):
            batch = [{"token_id": asset} for asset in assets[index:index+100]]
            result = await self.client.request("clob_books", CLOB + "/books", body=batch)
            if result and isinstance(result[0], list):
                rows = [row for row in result[0] if row.get("asset_id") in self.asset_map]
                self.rest_assets.update(row["asset_id"] for row in rows)
                await self.emit("clob_books", result, rows)

    async def data_trades(self, condition=None, start=None, end=None):
        params = {"limit": 1000, "taker_only": "true"}
        if condition:
            params["condition"] = condition
        cursor = None
        seen = set()
        cutoff = start if start is not None else int(time.time())-180
        for _ in range(self.args.pages):
            result = await self.client.request("data_trades", DATA + "/v2/trades",
                                               {**params, **({"cursor": cursor} if cursor else {})})
            if not result:
                self.store.gap("data_trades", "Trade page unavailable; capture window may be incomplete")
                return
            rows = rows_from(result[0])
            filtered = [r for r in rows if r.get("condition_id") in self.by_condition
                        and int(r["timestamp"]) >= cutoff and (end is None or int(r["timestamp"]) < end)]
            # Save selected rows only; a global page can contain excluded markets.
            await self.emit("trades", ({"data": filtered}, *result[1:]), filtered, True)
            cursor = cursor_from(result[0])
            if not cursor or rows and min(int(r["timestamp"]) for r in rows) < cutoff:
                return
            if cursor in seen:
                break
            seen.add(cursor)
        self.store.gap("data_trades", f"Cursor or page limit reached for {condition or 'global feed'}")

    async def chain(self):
        head = await self.client.request("polygon_head", RPC,
            body={"jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber", "params": []})
        if not head or not head[0].get("result"):
            self.store.gap("polygon", "Head unavailable")
            return
        end = int(head[0]["result"], 16)-32
        if self.args.to_block is not None:
            end = min(end, self.args.to_block)
        start = self.next_block if self.next_block is not None else end-9
        while start <= end:
            last = min(start+9, end)
            query = {"fromBlock": hex(start), "toBlock": hex(last), "address": EXCHANGES}
            response = await self.client.request("polygon_logs", RPC, body={
                "jsonrpc": "2.0", "id": 1, "method": "eth_getLogs", "params": [query]})
            if not response or not isinstance(response[0].get("result"), list):
                self.store.gap("polygon", f"Blocks {start}–{last} unavailable; retry from {start}")
                return
            logs = response[0]["result"]
            fills = [fill for log in logs if (fill := selected_fill(log, self.chain_assets))]
            if not (self.args.market or self.args.category or self.args.exclude):
                await self.emit("polygon_logs", response, logs)
            await self.emit("polygon_fills", (fills, *response[1:]), fills)
            await self.queue.join()
            self.store.flush()
            self.next_block = start = last+1
            atomic_json(self.path / "polygon_checkpoint.json", {"next_block": start})

    async def backfill(self):
        for market in self.markets:
            await self.data_trades(market["conditionId"], self.args.start, self.args.end)
            result = await self.client.request("resolution", DATA + "/v2/resolutions",
                                               {"condition": market["conditionId"]})
            await self.emit("resolution", result)
            try:
                assets = outcome_ids(market)
            except ValueError:
                continue  # Discovery recorded the mapping failure.
            for asset in assets:
                for name, route, params in [
                    ("data_price_history", DATA + "/v2/prices-history",
                     {"start": self.args.start, "end": self.args.end, "bucket_seconds": 300}),
                    ("clob_price_history", CLOB + "/prices-history",
                     {"startTs": self.args.start, "endTs": self.args.end, "fidelity": 5}),
                ]:
                    result = await self.client.request(name, route, {"token_id" if name.startswith("data") else "market": asset, **params})
                    if result:
                        rows = rows_from(result[0]) if name.startswith("data") else result[0].get("history", [])
                        await self.emit(name, result, [{**row, "asset_id": asset} for row in rows])
                    if result and result[0].get("pagination", {}).get("next_cursor"):
                        self.store.gap(name, f"Additional history pages exist for {asset}")
        self.store.gap("historical_books", "Public sources provide historical prices. Historical order-book updates require an existing archive.")

    async def wallet_data(self):
        for wallet in self.args.wallet:
            for name, route, extra in [
                ("wallet_value", "/v2/value", {}),
                ("wallet_pnl", "/v2/user-pnl", {}),
                ("wallet_open", "/v2/positions", {"status": "OPEN", "limit": 100}),
                ("wallet_closed", "/v2/positions", {"status": "CLOSED", "limit": 100}),
                ("wallet_activity", "/v2/activity", {"limit": 100}),
            ]:
                cursor = None
                seen = set()
                for _ in range(self.args.pages):
                    result = await self.client.request(name, DATA + route, {
                        "user": wallet, **extra, **({"cursor": cursor} if cursor else {})})
                    if not result:
                        break
                    await self.emit(name, result, rows_from(result[0]))
                    cursor = cursor_from(result[0])
                    if not cursor:
                        break
                    if cursor in seen:
                        self.store.gap(name, f"Repeated wallet cursor for {wallet}")
                        break
                    seen.add(cursor)
                else:
                    self.store.gap(name, f"Wallet page limit reached for {wallet}")

    async def refresh_universe(self):
        previous = set(self.asset_map)
        await self.discover()
        if previous != set(self.asset_map):
            await self.replace_shards()

    async def replace_shards(self):
        for task in self.shards:
            task.cancel()
        await asyncio.gather(*self.shards, return_exceptions=True)
        assets = sorted(self.asset_map)
        self.shards = [asyncio.create_task(self.shard(assets[i:i+self.args.shard_size]))
                       for i in range(0, len(assets), self.args.shard_size)]

    async def run(self):
        self.covered, self.rest_assets = set(), set()
        self.stream_bytes, self.next_block = 0, self.args.from_block
        self.shards = []
        self.manifest["scope"] = {"market": self.args.market, "category": self.args.category,
                                  "exclude": self.args.exclude, "wallet": self.args.wallet}
        self.manifest["restart_policy"] = "Resume Polygon in a new output directory with --from-block from polygon_checkpoint.json. Use the same market scope."
        writer = self.writer_task = asyncio.create_task(self.writer())
        tasks = [asyncio.create_task(self.resources())]
        for sig in (signal.SIGINT, signal.SIGTERM):
            asyncio.get_running_loop().add_signal_handler(sig, self.stop.set)
        try:
            self.asset_map = {}
            await self.discover()
            if not self.markets:
                raise RuntimeError("Selection matched zero markets")
            self.manifest.update(state="collecting", collection_started_at=time.time())
            atomic_json(self.path / "manifest.json", self.manifest)
            if self.args.start is not None:
                await self.backfill()
                await self.wallet_data()
                if self.next_block is not None:
                    await self.chain()
            else:
                await self.replace_shards()
                async def later_refresh():
                    await asyncio.sleep(300)
                    await self.periodic(300, self.refresh_universe)
                stopper = asyncio.create_task(self.stop.wait())
                tasks.extend(asyncio.create_task(self.periodic(interval, job)) for interval, job in
                             [(15, self.data_trades), (30, self.chain), (300, self.refresh_books),
                              (300, self.wallet_data),
                              ])
                tasks.extend([asyncio.create_task(later_refresh()), stopper])
                await asyncio.wait({writer, *tasks[1:]},
                                   timeout=self.args.seconds or None, return_when=asyncio.FIRST_COMPLETED)
                if writer.done():
                    writer.result()
            self.manifest["state"] = "finished"
        except BaseException:
            self.manifest["state"] = "failed"
            raise
        finally:
            self.stop.set()
            for task in tasks+self.shards:
                task.cancel()
            await asyncio.gather(*tasks, *self.shards, return_exceptions=True)
            if not writer.done():
                await self.queue.put(None)
                await writer
            await self.client.http.aclose()
            self.store.close()
            self.manifest.update(finished_at=time.time(), counts=dict(self.store.counts),
                stream_assets_with_books=len(self.covered & self.asset_map.keys()),
                rest_assets_with_books=len(self.rest_assets & self.asset_map.keys()),
                websocket_bytes=self.stream_bytes, next_polygon_block=self.next_block)
            atomic_json(self.path / "manifest.json", self.manifest)
            if self.store.part:
                report(self.path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True)
    parser.add_argument("--category", action="append", default=[])
    parser.add_argument("--market", action="append", default=[])
    parser.add_argument("--exclude", action="append", default=[])
    parser.add_argument("--wallet", action="append", default=[], help="Follow a public Polygon wallet")
    parser.add_argument("--seconds", type=int, default=0, help="Zero runs until stopped")
    parser.add_argument("--shard-size", type=int, default=400)
    parser.add_argument("--pages", type=int, default=20)
    parser.add_argument("--max-output-gib", type=float, default=2)
    parser.add_argument("--from-block", type=int)
    parser.add_argument("--to-block", type=int)
    parser.add_argument("--start", type=int, help="Historical start in Unix seconds")
    parser.add_argument("--end", type=int, help="Historical end in Unix seconds")
    args = parser.parse_args()
    if args.seconds < 0 or not 1 <= args.shard_size <= 500 or args.pages < 1 or not 0 < args.max_output_gib < float("inf"):
        parser.error("Invalid run limits")
    if any(not re.fullmatch(r"[a-zA-Z0-9_-]+", value) for value in args.market+args.category+args.exclude):
        parser.error("Use market IDs, market slugs, or category slugs")
    if any(not re.fullmatch(r"0x[0-9a-fA-F]{40}", wallet) for wallet in args.wallet):
        parser.error("Wallet values must be Polygon addresses")
    if (args.start is None) != (args.end is None) or args.start is not None and (
            args.start >= args.end or not args.market or args.category):
        parser.error("Historical mode requires a valid time range and explicit markets")
    if args.to_block is not None and (args.from_block is None or args.to_block < args.from_block):
        parser.error("Supply a valid Polygon block range")
    if args.start is not None and (args.from_block is None) != (args.to_block is None):
        parser.error("Historical Polygon capture requires both block bounds")
    if Path(args.output).resolve().is_relative_to(Path("/workspace/credentials")):
        parser.error("Choose an output directory outside the credentials boundary")
    asyncio.run(Extractor(args).run())


if __name__ == "__main__":
    main()
