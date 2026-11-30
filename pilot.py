"""Collect public market observations and measure the extraction path."""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter, defaultdict
from contextlib import suppress
from datetime import datetime, timezone
from decimal import Decimal
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import random
import shutil
import signal
import sqlite3
import time
from urllib.parse import urlsplit

import duckdb
import httpx
import psutil
import pyarrow as pa
import pyarrow.parquet as pq
import websockets

GAMMA = "https://gamma-api.polymarket.com"
DATA = "https://data-api.polymarket.com"
CLOB = "https://clob.polymarket.com"
WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
RPC = "https://polygon-bor-rpc.publicnode.com"
SCHEMA_VERSION = 2


def dumps(value):
    return json.dumps(value, default=str, sort_keys=True, separators=(",", ":"))


def atomic_json(path, value):
    temporary = path.with_suffix(path.suffix + ".tmp")
    with temporary.open("w") as f:
        f.write(dumps(value))
        f.flush()
        os.fsync(f.fileno())
    temporary.replace(path)


def outcome_ids(market):
    version = market.get("version")
    if version not in ("v1", "v2"):
        raise ValueError("Unsupported or missing market version")
    values = market.get("positionIds" if version == "v2" else "clobTokenIds")
    values = json.loads(values) if isinstance(values, str) else values
    outcomes = market.get("outcomes")
    outcomes = json.loads(outcomes) if isinstance(outcomes, str) else outcomes
    if not values or not outcomes or len(values) != len(outcomes):
        raise ValueError("Outcome and identifier counts differ")
    if not all(isinstance(v, str) and v.isdecimal() for v in values):
        raise ValueError("Outcome identifiers must be decimal strings")
    return values


def rows_from(payload):
    if not isinstance(payload, dict) or "data" not in payload:
        raise ValueError("Data API v2 response envelope is missing")
    data = payload["data"]
    if data is None:
        return []
    return data if isinstance(data, list) else [data]


def cursor_from(payload):
    pagination = payload.get("pagination") or {}
    if pagination.get("has_more") and not pagination.get("next_cursor"):
        raise ValueError("Pagination reports more data without a cursor")
    return pagination.get("next_cursor")


def percentile(values, fraction):
    values = sorted(values)
    return values[max(0, math.ceil(len(values) * fraction) - 1)] if values else None


def hardware(path):
    def read(name):
        p = Path(name)
        return p.read_text().strip() if p.exists() else None
    return {
        "visible_cpus": os.cpu_count(),
        "cpu_max": read("/sys/fs/cgroup/cpu.max"),
        "memory_max": read("/sys/fs/cgroup/memory.max"),
        "host_memory_bytes": psutil.virtual_memory().total,
        "disk_free_bytes": shutil.disk_usage(path).free,
        "cpu_model": next((line.split(":", 1)[1].strip() for line in
                           Path("/proc/cpuinfo").read_text().splitlines()
                           if line.startswith("model name")), "unknown"),
        "location": "Region is not exposed; proxy and CDN edges are not host location.",
    }


class Store:
    """Keep raw observations and typed envelopes. Never assert economic fill identity."""
    def __init__(self, path):
        self.path = path
        path.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path / "state.sqlite")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("CREATE TABLE IF NOT EXISTS seen (key TEXT PRIMARY KEY)")
        self.raw = gzip.open(path / "raw.jsonl.gz", "at")
        self.metrics = (path / "metrics.jsonl").open("a")
        self.gaps = (path / "gaps.jsonl").open("a")
        self.buffer = []
        self.counts = Counter()
        self.part = len(list(path.glob("observations-*.parquet")))
        self.last_flush = time.monotonic()

    def metric(self, value):
        self.metrics.write(dumps({"recorded_at": time.time(), **value}) + "\n")
        self.metrics.flush()

    def gap(self, source, detail):
        self.gaps.write(dumps({"recorded_at": time.time(), "source": source,
                               "detail": detail}) + "\n")
        self.gaps.flush()

    def save(self, source, payload, received_at, *, row_data=None, deduplicate=False, context=None):
        start = time.perf_counter()
        context = context or {}
        params = context.get("params") or {}
        self.raw.write(dumps({"source": source, "received_at": received_at,
                              "request_context": context, "payload": payload}) + "\n")
        for row in (row_data if row_data is not None else [payload]):
            body = dumps(row)
            key = hashlib.sha256((source + body).encode()).hexdigest()
            if deduplicate:
                result = self.db.execute("INSERT OR IGNORE INTO seen VALUES (?)", (key,))
                if not result.rowcount:
                    self.counts["repeated_observations"] += 1
                    continue
            self.buffer.append({
                "schema_version": SCHEMA_VERSION, "source": source,
                "received_at": received_at, "stored_at": time.time(),
                "condition_id": str(row.get("condition_id", row.get("conditionId", row.get("market", "")))) if isinstance(row, dict) else "",
                "asset_id": str(row.get("token_id", row.get("asset_id", params.get("token_id", "")))) if isinstance(row, dict) else str(params.get("token_id", "")),
                "source_time": str(row.get("timestamp", "")) if isinstance(row, dict) else "",
                "observation_hash": key, "payload_json": body,
                "request_context_json": dumps(context),
            })
            self.counts[source] += 1
        self.metric({"kind": "local", "component": "normalize",
                     "ms": (time.perf_counter() - start) * 1000,
                     "receive_to_normalize_ms": max(0, (time.time() - received_at) * 1000)})

    def flush(self):
        start = time.perf_counter()
        if self.buffer:
            persisted_at = time.time()
            for row in self.buffer:
                row["stored_at"] = persisted_at
            table = pa.Table.from_pylist(self.buffer)
            target = self.path / f"observations-{self.part:06d}.parquet"
            temporary = target.with_suffix(".tmp")
            pq.write_table(table, temporary, compression="zstd")
            temporary.replace(target)
            persisted_at = time.time()
            delays = [(persisted_at-row["received_at"])*1000 for row in self.buffer]
            self.metric({"kind": "local", "component": "receive_to_file_batch_p95",
                         "ms": percentile(delays, .95), "rows": len(delays)})
            self.part += 1
            self.buffer.clear()
        self.raw.flush()
        self.db.commit()
        self.last_flush = time.monotonic()
        self.metric({"kind": "local", "component": "batch_write",
                     "ms": (time.perf_counter() - start) * 1000})

    def close(self):
        self.flush()
        self.raw.close()
        self.db.close()
        self.metrics.close()
        self.gaps.close()


class Client:
    def __init__(self, store):
        self.store = store
        self.http = httpx.AsyncClient(timeout=15, limits=httpx.Limits(
            max_connections=8, max_keepalive_connections=8), trust_env=True)
        self.locks = defaultdict(asyncio.Lock)
        self.next_start = defaultdict(float)
        self.failures = Counter()
        self.break_until = defaultdict(float)

    async def request(self, source, url, params=None, body=None):
        host = urlsplit(url).netloc
        resource = (source, url, dumps(params), dumps(body))
        if time.monotonic() < max(self.break_until[source], self.break_until[resource]):
            return None
        for attempt in range(3):
            async with self.locks[host]:
                await asyncio.sleep(max(0, self.next_start[host] - time.monotonic()))
                self.next_start[host] = time.monotonic() + 0.5
                start = time.perf_counter()
                try:
                    method = "POST" if body is not None else "GET"
                    async with self.http.stream(method, url, params=params, json=body) as response:
                        headers_at = time.perf_counter()
                        raw = await response.aread()
                    received_at = time.time()
                    self.store.metric({"kind": "http", "component": source,
                        "status": response.status_code, "attempt": attempt,
                        "headers_ms": (headers_at-start)*1000,
                        "total_ms": (time.perf_counter()-start)*1000,
                        "bytes": len(raw), "cf_ray": response.headers.get("cf-ray"),
                        "edge": response.headers.get("x-amz-cf-pop")})
                    if response.status_code == 429 or response.status_code >= 500:
                        try:
                            wait = float(response.headers.get("retry-after", 2**attempt))
                        except ValueError:
                            from email.utils import parsedate_to_datetime
                            try:
                                wait = max(0, parsedate_to_datetime(response.headers["retry-after"]).timestamp()-time.time())
                            except (ValueError, TypeError, KeyError):
                                wait = 2**attempt
                        if wait > 60:
                            self.break_until[source] = time.monotonic() + wait
                            self.store.gap(source, "Retry-After exceeds retry budget; source paused")
                            return None
                        await asyncio.sleep(max(wait, 0) + random.uniform(0, 0.2))
                        continue
                    if response.status_code != 200:
                        self.store.gap(source, f"HTTP {response.status_code}: {raw[:200].decode(errors='replace')} Request: {dumps({'url': url, 'params': params})}")
                        self.break_until[resource] = time.monotonic() + 300
                        return None
                    decoded = json.loads(raw, parse_float=Decimal)
                    self.failures[source] = 0
                    return decoded, received_at, {"url": url, "params": params or {},
                                                  "method": method, "body": body}
                except (httpx.HTTPError, ValueError) as error:
                    self.store.metric({"kind": "http", "component": source, "status": 0,
                        "total_ms": (time.perf_counter()-start)*1000, "attempt": attempt,
                        "error": type(error).__name__})
            await asyncio.sleep(2**attempt)
        self.failures[source] += 1
        self.break_until[source] = time.monotonic() + 60
        self.store.gap(source, "Request failed after three attempts; source paused")
        return None


class Pilot:
    def __init__(self, args):
        self.args = args
        self.path = Path(args.output).resolve()
        if self.path.exists():
            raise ValueError("Use a new output directory for each run")
        self.store = Store(self.path)
        self.client = Client(self.store)
        self.stop = asyncio.Event()
        self.queue = asyncio.Queue(maxsize=2000)
        self.markets = []
        self.resolved = []
        self.wallets = set()
        self.transactions = set()
        self.checkpoints = {}
        self.manifest = {"state": "preflight", "started_at": time.time(),
            "duration_seconds": args.seconds, "hardware": hardware(self.path),
            "schema_version": SCHEMA_VERSION, "pid": os.getpid(),
            "collector_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "trade_semantics": "Unique API row observations, not proven unique economic fills.",
            "restart_policy": "New run directory; completed observations remain readable. Interrupted cursors are evidence only; retry the bounded window with overlap.",
            "dependencies": {x: __import__(x).__version__ for x in ("httpx", "websockets", "psutil", "pyarrow", "duckdb")}}
        atomic_json(self.path / "manifest.json", self.manifest)

    async def emit(self, source, result, rows=None, deduplicate=False):
        if result is None:
            return
        if hasattr(self, "writer_task") and self.writer_task.done():
            self.writer_task.result()
            raise RuntimeError("Writer stopped")
        payload, received = result[:2]
        context = result[2] if len(result) > 2 else {}
        await self.queue.put((source, payload, received, rows, deduplicate, context))

    async def writer(self):
        while True:
            try:
                item = await asyncio.wait_for(self.queue.get(), timeout=1)
            except asyncio.TimeoutError:
                if time.monotonic() - self.store.last_flush >= 5:
                    self.store.flush()
                continue
            try:
                if item is None:
                    return
                source, payload, received, rows, deduplicate, context = item
                self.store.save(source, payload, received, row_data=rows,
                                deduplicate=deduplicate, context=context)
                if len(self.store.buffer) >= 10000 or time.monotonic()-self.store.last_flush >= 5:
                    self.store.flush()
            finally:
                self.queue.task_done()

    async def discover(self):
        used = set()
        for slug in ("politics", "economics", "sports", "crypto"):
            tag = await self.client.request("tags", GAMMA + "/tags/slug/" + slug)
            if not tag:
                continue
            result = await self.client.request("markets", GAMMA + "/markets/keyset", {
                "closed": "false", "limit": 100, "tag_id": str(tag[0]["id"]),
                "order": "volume24hr", "ascending": "false", "include_tag": "true",
                "end_date_min": datetime.fromtimestamp(time.time()+self.args.seconds+300,
                                                        timezone.utc).isoformat()})
            if not result:
                continue
            await self.emit("market_discovery", result)
            count = 0
            for market in result[0].get("markets", []):
                if market["id"] in used or not market.get("acceptingOrders") or not market.get("enableOrderBook"):
                    continue
                try:
                    outcome_ids(market)
                except ValueError as error:
                    self.store.gap("market_mapping", str(error) + ": " + market["id"])
                    continue
                end = market.get("endDate")
                if not end or datetime.fromisoformat(end.replace("Z", "+00:00")).timestamp() < time.time()+self.args.seconds+120:
                    self.store.gap("market_selection", "End time does not cover pilot window: " + market["id"])
                    continue
                usable = True
                for asset in outcome_ids(market):
                    book = await self.client.request("book_preflight", CLOB + "/book", {"token_id": asset})
                    if book is None:
                        usable = False
                        break
                    await self.emit("book_preflight", book)
                if not usable:
                    self.store.gap("market_selection", "Book preflight failed: " + market["id"])
                    continue
                market["pilot_group"] = slug
                self.markets.append(market)
                used.add(market["id"])
                count += 1
                if count >= self.args.markets // 4:
                    break
        if len(self.markets) != self.args.markets:
            raise RuntimeError(f"Expected {self.args.markets} active markets; found {len(self.markets)}")
        result = await self.client.request("resolved_discovery", GAMMA + "/markets/keyset", {
            "closed": "true", "limit": 100, "order": "endDate", "ascending": "false"})
        if result:
            await self.emit("resolved_discovery", result)
            self.resolved = [m for m in result[0].get("markets", [])
                if m.get("resolutionStatus") == "resolved" or m.get("umaResolutionStatus") == "resolved"][:5]
        versions = sorted({m.get("version", "missing") for m in self.markets})
        self.store.gap("version_coverage", "Observed active protocol versions: " + ",".join(versions))
        if len(self.resolved) < 5:
            self.store.gap("resolutions", "Fewer than five verified resolved markets in discovery sample")
        self.conditions = ",".join(m["conditionId"] for m in self.markets)
        self.assets = [asset for m in self.markets for asset in outcome_ids(m)]
        self.manifest.update(markets=self.markets, resolved_markets=self.resolved,
            selection="Five highest-volume eligible markets per group from each top-100 response; duplicates excluded. End times must cover the pilot plus a margin. Each outcome must pass a REST book preflight.")
        atomic_json(self.path / "manifest.json", self.manifest)

    async def paged(self, name, route, params, max_pages=3, cutoff=None):
        cursor = None
        seen_cursors = set()
        for page in range(max_pages):
            result = await self.client.request(name, DATA + route,
                {**params, **({"cursor": cursor} if cursor else {})})
            if not result:
                return []
            payload, received = result[:2]
            try:
                rows = rows_from(payload)
                following = cursor_from(payload)
            except ValueError as error:
                await self.emit(name + "_invalid", result)
                self.store.gap(name, str(error))
                return []
            selected = [r for r in rows if cutoff is None or int(r.get("timestamp", 0)) >= cutoff]
            await self.emit(name, result, selected, name == "trades")
            if name == "trades":
                for row in selected:
                    wallet = row.get("proxy_wallet")
                    if wallet:
                        self.wallets.add(wallet)
                    if row.get("transaction_hash"):
                        self.transactions.add(row["transaction_hash"])
            self.checkpoints[name] = {"cursor": following, "params": params, "received_at": received}
            # Flush output before a checkpoint can refer to it.
            await self.queue.join()
            self.store.flush()
            atomic_json(self.path / "checkpoints.json", self.checkpoints)
            if not following:
                return selected
            if cutoff is not None and rows and min(int(r.get("timestamp", 0)) for r in rows) < cutoff:
                return selected
            if following in seen_cursors:
                self.store.gap(name, "Repeated pagination cursor")
                return selected
            seen_cursors.add(following)
            cursor = following
        self.store.gap(name, f"Page cap {max_pages} reached; this extraction window may be incomplete")
        return []

    async def trades(self, history=False):
        cutoff = int(time.time()) - (86400 if history else 150)
        # Market-scoped start/end are ignored by this API; stop on timestamps locally.
        await self.paged("trades", "/v2/trades", {"condition": self.conditions,
            "limit": 1000 if history else 100, "taker_only": "true"},
            100 if history else 50, cutoff)

    async def snapshots(self):
        for market in self.markets:
            result = await self.client.request("market_details", GAMMA + "/markets/" + market["id"])
            await self.emit("market_details", result)

    async def books(self):
        for asset in self.assets:
            result = await self.client.request("book", CLOB + "/book", {"token_id": asset})
            await self.emit("book", result)

    async def oi(self):
        result = await self.client.request("open_interest", DATA + "/v2/oi", {"condition": self.conditions})
        await self.emit("open_interest", result)
        result = await self.client.request("freshness", DATA + "/v2/status")
        await self.emit("freshness", result)

    async def wallets_snapshot(self):
        for wallet in self.sample_wallets:
            for name, route, extra in (("activity", "/v2/activity", {"start": self.history_start}),
                                      ("positions", "/v2/positions", {"status": "OPEN"})):
                await self.paged(name, route, {"user": wallet, "condition": self.conditions,
                    "limit": 1000, **extra}, max_pages=3)

    async def reference_data(self):
        for market in self.markets:
            result = await self.client.request("holders", DATA + "/v2/holders", {
                "condition": market["conditionId"], "limit": 20, "include_pnl": "true"})
            await self.emit("holders", result)
        for asset in self.assets:
            await self.paged("price_history", "/v2/prices-history", {
                "token_id": asset, "start": self.history_start, "end": self.history_end,
                "bucket_seconds": 60, "limit": 10000}, max_pages=2)
        for market in self.resolved:
            result = await self.client.request("resolutions", DATA + "/v2/resolutions", {"condition": market["conditionId"]})
            await self.emit("resolutions", result)

    async def rpc(self):
        result = await self.client.request("rpc_head", RPC,
            body={"jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber", "params": []})
        await self.emit("rpc_head", result)
        for tx in sorted(self.transactions)[:5]:
            result = await self.client.request("rpc_receipt", RPC,
                body={"jsonrpc": "2.0", "id": 1, "method": "eth_getTransactionReceipt", "params": [tx]})
            await self.emit("rpc_receipt", result)
            if result and (result[0].get("error") or result[0].get("result") is None):
                self.store.gap("rpc_receipt", "Provider returned an error or no receipt")
        self.store.gap("chain_decoding", "Pilot retains sampled raw receipts only. Version-specific lifecycle decoding and economic-fill reconciliation are not implemented; do not calculate verified chain volume or PnL from this run.")

    async def stream(self):
        attempts = 0
        while not self.stop.is_set() and attempts < 5:
            started = time.perf_counter()
            first = True
            try:
                async with websockets.connect(WS, open_timeout=15, max_size=8*1024*1024,
                        max_queue=32, ping_interval=20, ping_timeout=20) as ws:
                    connected = time.perf_counter()
                    self.store.metric({"kind": "ws", "component": "handshake", "ms": (connected-started)*1000})
                    await ws.send(dumps({"type": "market", "assets_ids": self.assets,
                        "initial_dump": True, "custom_feature_enabled": True}))
                    async def heartbeat():
                        while True:
                            await asyncio.sleep(10)
                            await ws.send("PING")
                    beat = asyncio.create_task(heartbeat())
                    try:
                        async for message in ws:
                            received = time.time()
                            if message in ("PONG", "PING"):
                                continue
                            payload = json.loads(message, parse_float=Decimal)
                            events = payload if isinstance(payload, list) else [payload]
                            if first:
                                self.store.metric({"kind": "ws", "component": "first_message", "ms": (time.perf_counter()-connected)*1000})
                                first = False
                            await self.emit("market_stream", (payload, received), events)
                            self.store.metric({"kind": "ws", "component": "message", "bytes": len(message), "events": len(events)})
                    finally:
                        beat.cancel()
                        with suppress(asyncio.CancelledError):
                            await beat
            except asyncio.CancelledError:
                raise
            except Exception as error:
                self.store.gap("market_stream", type(error).__name__ + ": " + str(error)[:200])
            attempts += 1
            self.store.gap("market_stream", "Disconnected interval; new subscription requests fresh snapshots. No complete quote-history claim.")
            await asyncio.sleep(min(2**attempts, 30))

    async def periodic(self, seconds, function):
        while not self.stop.is_set():
            start = time.monotonic()
            try:
                await function()
            except asyncio.CancelledError:
                raise
            except Exception as error:
                self.store.gap(function.__name__, type(error).__name__ + ": " + str(error)[:200])
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=max(1, seconds-(time.monotonic()-start)))
            except asyncio.TimeoutError:
                pass

    async def resources(self):
        process = psutil.Process()
        process.cpu_percent()
        high_memory_since = None
        while not self.stop.is_set():
            memory = process.memory_info().rss
            cgroup = Path("/sys/fs/cgroup/memory.current")
            total_memory = int(cgroup.read_text()) if cgroup.exists() else memory
            disk_bytes = sum(p.stat().st_size for p in self.path.iterdir() if p.is_file())
            self.store.metric({"kind": "resource", "rss_bytes": memory,
                "cgroup_memory_bytes": total_memory, "cpu_percent_one_core": process.cpu_percent(),
                "disk_bytes": disk_bytes, "queue_depth": self.queue.qsize(),
                "cpu_stat": Path("/sys/fs/cgroup/cpu.stat").read_text()})
            if total_memory > 6*1024**3:
                high_memory_since = high_memory_since or time.monotonic()
            else:
                high_memory_since = None
            disk_limit = getattr(self.args, "max_output_gib", 2)*1024**3
            if disk_bytes >= disk_limit or shutil.disk_usage(self.path).free < 1024**3 or (
                    high_memory_since and time.monotonic()-high_memory_since >= 30):
                self.manifest["early_stop"] = "Resource limit"
                self.stop.set()
                return
            atomic_json(self.path / "progress.json", {"updated_at": time.time(),
                "counts": dict(self.store.counts), "queue_depth": self.queue.qsize(),
                "state": self.manifest["state"], "disk_bytes": disk_bytes})
            await asyncio.sleep(5)

    async def benchmark(self):
        for component, url, params in (
                ("bench_gamma", GAMMA + "/markets/keyset", {"closed": "false", "limit": 1}),
                ("bench_data", DATA + "/v2/trades", {"limit": 1, "condition": self.conditions}),
                ("bench_clob", CLOB + "/book", {"token_id": self.assets[0]})):
            for _ in range(self.args.samples):
                result = await self.client.request(component, url, params)
                await self.emit(component, result)

    async def cold_benchmark(self):
        # Each curl process uses a fresh connection and the inherited proxy.
        for name, url in (("gamma", GAMMA + "/markets/keyset?limit=1"),
                          ("data", DATA + "/v2/trades?limit=1"),
                          ("clob_clock", CLOB + "/time")):
            for _ in range(3):
                host = urlsplit(url).netloc
                async with self.client.locks[host]:
                    await asyncio.sleep(max(0, self.client.next_start[host]-time.monotonic()))
                    self.client.next_start[host] = time.monotonic() + .5
                    await self.cold_request(name, url)

    async def cold_request(self, name, url):
        process = await asyncio.create_subprocess_exec(
            "curl", "-sS", "--max-time", "15", "-o", os.devnull,
            "-w", "%{json}", url, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE)
        try:
            output, _ = await process.communicate()
        except asyncio.CancelledError:
            process.terminate()
            await process.wait()
            raise
        try:
            value = json.loads(output)
            self.store.metric({"kind": "cold_http", "component": name,
                "status": value["http_code"], "total_ms": value["time_total"]*1000,
                "dns_ms": value["time_namelookup"]*1000,
                "connect_cumulative_ms": value["time_connect"]*1000,
                "tls_cumulative_ms": value["time_appconnect"]*1000,
                "ttfb_cumulative_ms": value["time_starttransfer"]*1000,
                "note": "Includes proxy; DNS may describe proxy resolution."})
        except (ValueError, KeyError):
            self.store.gap("cold_http", name + ": curl timing result unavailable")

    async def preflight(self):
        await self.discover()
        self.history_end = int(time.time())
        self.history_start = self.history_end - 86400
        await self.trades(history=True)

    async def run(self):
        writer = asyncio.create_task(self.writer())
        self.writer_task = writer
        watcher = asyncio.create_task(self.resources())
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, self.stop.set)
        tasks = []
        try:
            await asyncio.wait_for(self.preflight(), timeout=300)
            self.sample_wallets = sorted(self.wallets)[:self.args.wallets]
            self.manifest["wallets"] = self.sample_wallets
            self.manifest["state"] = "collecting"
            self.manifest["collection_started_at"] = time.time()
            self.manifest["collection_deadline"] = time.time() + self.args.seconds
            atomic_json(self.path / "manifest.json", self.manifest)
            tasks = [asyncio.create_task(self.stream()),
                asyncio.create_task(self.periodic(30, self.trades)),
                asyncio.create_task(self.periodic(300, self.snapshots)),
                asyncio.create_task(self.periodic(300, self.books)),
                asyncio.create_task(self.periodic(60, self.oi)),
                asyncio.create_task(self.periodic(300, self.wallets_snapshot)),
                asyncio.create_task(self.reference_data()),
                asyncio.create_task(self.rpc()), asyncio.create_task(self.benchmark()),
                asyncio.create_task(self.cold_benchmark())]
            print(dumps({"state": "collecting", "output": str(self.path),
                         "markets": len(self.markets), "wallets": len(self.sample_wallets),
                         "seconds": self.args.seconds}), flush=True)
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=self.args.seconds)
            except asyncio.TimeoutError:
                self.manifest["stop_reason"] = "Scheduled duration reached"
            self.stop.set()
        except Exception as error:
            self.manifest["state"] = "failed"
            self.manifest["error"] = type(error).__name__ + ": " + str(error)
            self.store.gap("run", self.manifest["error"])
            raise
        finally:
            self.stop.set()
            for task in tasks:
                if task.done() and not task.cancelled() and task.exception():
                    self.store.gap("task", type(task.exception()).__name__ + ": " + str(task.exception())[:200])
                elif not task.done():
                    self.store.gap("task_stop", task.get_coro().__name__ + ": stopped at run boundary")
            for task in tasks + [watcher]:
                task.cancel()
            await asyncio.gather(*tasks, watcher, return_exceptions=True)
            # A failed writer must not leave shutdown waiting forever.
            if writer.done() and writer.exception():
                self.manifest["state"] = "failed"
                self.manifest["error"] = "Writer failed: " + str(writer.exception())
            else:
                await asyncio.wait_for(self.queue.join(), timeout=30)
                await self.queue.put(None)
                await writer
            await self.client.http.aclose()
            self.store.close()
            self.manifest["state"] = "finished" if self.manifest["state"] != "failed" else "failed"
            self.manifest["finished_at"] = time.time()
            self.manifest["counts"] = dict(self.store.counts)
            self.manifest.setdefault("stop_reason", "Interrupted or resource limit")
            atomic_json(self.path / "manifest.json", self.manifest)
            report(self.path)


def report(path):
    path = Path(path)
    manifest = json.loads((path / "manifest.json").read_text())
    metrics = [json.loads(line) for line in (path / "metrics.jsonl").read_text().splitlines()]
    groups = defaultdict(list)
    resources = []
    for m in metrics:
        if m["kind"] == "resource":
            resources.append(m)
        elif "component" in m:
            groups[(m["kind"], m["component"])].append(m)
    summary = {}
    lines = ["# Extraction pilot results", "", f"State: {manifest['state']}.", "",
        "API times include the cloud proxy and remote service. They are not origin processing times.",
        "", "| Component | Samples | Success | Median ms | p95 ms | Maximum ms |",
        "|---|---:|---:|---:|---:|---:|"]
    for (kind, name), group in sorted(groups.items()):
        times = [x.get("total_ms", x.get("ms")) for x in group]
        times = [x for x in times if x is not None]
        if not times:
            continue
        success = sum(x.get("status", 200) == 200 for x in group)
        summary[kind + ":" + name] = {"samples": len(group), "success": success,
            "median_ms": percentile(times, .5), "p95_ms": percentile(times, .95), "max_ms": max(times)}
        if kind == "http" and len(group) > 1:
            span = max(x["recorded_at"] for x in group) - min(x["recorded_at"] for x in group)
            summary[kind + ":" + name]["observed_request_rate_per_second"] = (len(group)-1)/span if span else None
        lines.append(f"| {kind}:{name} | {len(group)} | {success} | {percentile(times,.5):.2f} | {percentile(times,.95):.2f} | {max(times):.2f} |")
    if resources:
        peak_rss = max(x["rss_bytes"] for x in resources)
        disk = resources[-1]["disk_bytes"]
        elapsed = max(1, resources[-1]["recorded_at"]-resources[0]["recorded_at"])
        summary["resources"] = {"peak_rss_bytes": peak_rss, "disk_bytes": disk,
            "peak_cpu_one_core_percent": max(x["cpu_percent_one_core"] for x in resources),
            "peak_queue": max(x["queue_depth"] for x in resources),
            "linear_daily_bytes": disk / elapsed * 86400}
        steady = [x for x in resources if x["recorded_at"] >= manifest.get("collection_started_at", float("inf")) + 300]
        if len(steady) > 1:
            span = steady[-1]["recorded_at"] - steady[0]["recorded_at"]
            summary["resources"]["steady_daily_bytes"] = (steady[-1]["disk_bytes"]-steady[0]["disk_bytes"])/span*86400
        quota = manifest["hardware"].get("cpu_max", "max").split()
        cores = float(quota[0])/float(quota[1]) if quota[0] != "max" else manifest["hardware"]["visible_cpus"]
        summary["resources"]["mean_cpu_quota_percent"] = sum(x["cpu_percent_one_core"] for x in resources)/len(resources)/cores
        summary["resource_targets"] = {
            "memory_under_4gib": peak_rss < 4*1024**3,
            "mean_cpu_under_70pct_quota": summary["resources"]["mean_cpu_quota_percent"] < 70,
            "last_queue_depth": resources[-1]["queue_depth"],
        }
        lines.extend(["", f"Peak process memory: {peak_rss/1024**2:.1f} MiB.",
            f"Output size at last resource sample: {disk/1024**2:.1f} MiB.",
            "Daily storage estimates are linear projections of this sample, not capacity guarantees."])
    parquet_files = list(path.glob("observations-*.parquet"))
    if parquet_files:
        start = time.perf_counter()
        with duckdb.connect() as db:
            counts = db.execute("SELECT source, count(*) FROM read_parquet(?) GROUP BY source ORDER BY source",
                                [str(path / "observations-*.parquet")]).fetchall()
        summary["query_ms"] = (time.perf_counter()-start)*1000
        lines.extend(["", "## Stored observations", "", *[f"- {source}: {count}" for source, count in counts]])
    gaps = (path / "gaps.jsonl").read_text().splitlines()
    lines.extend(["", f"Gap records: {len(gaps)}. See gaps.jsonl for incomplete or unavailable coverage.",
        "", "Trade rows are API observations. Identical rows can be repeated observations or indistinguishable fills. Raw responses are retained. No verified PnL, cancellation rate, individual order ownership, or complete historical book is claimed.",
        "", "NEX, external asset feeds, and paid archives are outside this pilot."])
    atomic_json(path / "summary.json", summary)
    (path / "REPORT.md").write_text("\n".join(lines) + "\n")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", required=True)
    parser.add_argument("--seconds", type=int, default=3600)
    parser.add_argument("--markets", type=int, default=20, choices=[4, 20])
    parser.add_argument("--wallets", type=int, default=50)
    parser.add_argument("--samples", type=int, default=30)
    parser.add_argument("--report", action="store_true")
    args = parser.parse_args()
    if args.report:
        report(Path(args.output))
    else:
        if args.seconds <= 0 or not 0 <= args.wallets <= 50 or not 0 <= args.samples <= 30:
            parser.error("Invalid run limits")
        asyncio.run(Pilot(args).run())


if __name__ == "__main__":
    main()
