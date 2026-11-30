"""Measure stream and writer behavior while adding markets in steps."""
import argparse
import asyncio
from collections import Counter
import gzip
import json
import math
from pathlib import Path
import shutil
import time

import psutil
import websockets

from pilot import WS, outcome_ids


async def run(args):
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=False)
    manifest = json.loads(Path(args.catalogue).read_text())
    markets = []
    for market in manifest["markets"]:
        if market.get("closed") or not market.get("enableOrderBook"):
            continue
        try:
            assets = outcome_ids(market)
        except ValueError:
            continue
        markets.append((market["id"], assets))
    markets.sort(key=lambda market: str(market[0]))
    queue = asyncio.Queue(maxsize=2000)
    counters = Counter()
    connections = set()
    failures = []
    tasks = []
    process = psutil.Process()
    process.cpu_percent()
    started = time.monotonic()
    last_growth = 0
    blocked = 0.0

    async def writer():
        with gzip.open(output / "frames.jsonl.gz", "wt", compresslevel=3) as file:
            while True:
                item = await queue.get()
                try:
                    if item is None:
                        return
                    file.write(json.dumps(item, separators=(",", ":")) + "\n")
                    counters["written"] += 1
                    if counters["written"] % 100 == 0:
                        file.flush()
                finally:
                    queue.task_done()

    async def stream(index, batch):
        nonlocal blocked
        assets = [asset for _, ids in batch for asset in ids]
        try:
            async with websockets.connect(WS, open_timeout=15, max_size=32*1024**2,
                                           max_queue=16, ping_interval=None) as socket:
                await socket.send(json.dumps({"type": "market", "assets_ids": assets,
                                              "initial_dump": True}))
                connections.add(index)
                async def heartbeat():
                    while True:
                        await asyncio.sleep(8)
                        await socket.send("PING")
                beat = asyncio.create_task(heartbeat())
                try:
                    async for frame in socket:
                        if frame == "PONG":
                            continue
                        counters["frames"] += 1
                        counters["bytes"] += len(frame.encode())
                        before = time.monotonic()
                        await queue.put({"received_at": time.time(), "shard": index,
                                         "payload": frame})
                        blocked += time.monotonic() - before
                finally:
                    beat.cancel()
                    await asyncio.gather(beat, return_exceptions=True)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            failures.append({"time": time.time(), "shard": index, "error": str(error),
                             "type": type(error).__name__, "queue_depth": queue.qsize()})
        finally:
            connections.discard(index)

    writer_task = asyncio.create_task(writer())
    target = min(args.initial, len(markets))
    offset = 0
    steps = []
    try:
        while offset < len(markets):
            if target > args.max_markets:
                target = args.max_markets
            new = markets[offset:target]
            for i in range(0, len(new), 200):
                tasks.append(asyncio.create_task(stream(len(tasks), new[i:i+200])))
            offset = target
            await asyncio.sleep(5)
            size = sum(path.stat().st_size for path in output.iterdir() if path.is_file())
            step = {"elapsed_seconds": time.monotonic()-started, "markets_requested": offset,
                    "shards_started": len(tasks), "connected_shards": len(connections),
                    "failure_count": len(failures), "queue_depth": queue.qsize(),
                    "frames_received": counters["frames"], "frames_written": counters["written"],
                    "payload_bytes": counters["bytes"], "queue_wait_seconds": blocked,
                    "rss_bytes": process.memory_info().rss,
                    "cpu_percent_one_core": process.cpu_percent(), "output_bytes": size}
            steps.append(step)
            (output / "progress.json").write_text(json.dumps(step))
            print(json.dumps(step), flush=True)
            if writer_task.done():
                writer_task.result()
                break
            if len(failures) > last_growth:
                break
            if queue.full() or size > 2*1024**3 or shutil.disk_usage(output).free < 1024**3:
                break
            if offset >= args.max_markets:
                break
            last_growth = len(failures)
            target = min(len(markets), offset + max(1, math.ceil(offset*.1)))
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if not writer_task.done():
            await queue.put(None)
            await writer_task
        (output / "result.json").write_text(json.dumps({"catalogue_markets": len(markets),
            "steps": steps, "failures": failures, "frames_written_final": counters["written"],
            "note": "Five-second intervals do not prove long-term stability. This test captures raw frames, not the production Parquet writer."}, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalogue", default="runs/universe-01/manifest.json")
    parser.add_argument("--output", required=True)
    parser.add_argument("--initial", type=int, default=20)
    parser.add_argument("--max-markets", type=int, default=5000)
    args = parser.parse_args()
    asyncio.run(run(args))
