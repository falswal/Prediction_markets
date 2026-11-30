"""Compare connection counts at fixed market sizes with the same writer."""
import argparse
import asyncio
from collections import Counter
import gzip
import json
from pathlib import Path
import shutil
import time

import psutil
import websockets

from pilot import WS, outcome_ids


async def measure(markets, size, shard_size, seconds, directory, writer_mode):
    assets = [asset for _, values in markets[:size] for asset in values]
    groups = [assets[i:i+shard_size] for i in range(0, len(assets), shard_size)]
    queue = asyncio.Queue(2000)
    counts = Counter()
    failures = []
    books = set()
    connected = set()
    started = time.monotonic()
    process = psutil.Process()
    process.cpu_percent()
    samples = []
    filename = directory / f"{size}-{shard_size}.jsonl.gz"

    async def writer():
        def write_batch(file, batch):
            file.writelines(json.dumps(item, separators=(",", ":")) + "\n" for item in batch)
            file.flush()
        with gzip.open(filename, "wt", compresslevel=3) as file:
            while True:
                item = await queue.get()
                if item is None:
                    queue.task_done()
                    return
                batch = [item]
                if writer_mode == "threaded":
                    while len(batch) < 500 and not queue.empty():
                        batch.append(queue.get_nowait())
                try:
                    if writer_mode == "threaded":
                        await asyncio.to_thread(write_batch, file, batch)
                    else:
                        file.write(json.dumps(item, separators=(",", ":")) + "\n")
                        if (counts["written"]+1) % 100 == 0:
                            file.flush()
                    counts["written"] += len(batch)
                finally:
                    for _ in batch:
                        queue.task_done()

    async def stream(index, group):
        try:
            async with websockets.connect(WS, open_timeout=20, max_size=32*1024**2,
                                           max_queue=16, ping_interval=None) as socket:
                await socket.send(json.dumps({"type": "market", "assets_ids": group,
                                              "initial_dump": True}))
                connected.add(index)
                async def heartbeat():
                    while True:
                        await asyncio.sleep(8)
                        await socket.send("PING")
                beat = asyncio.create_task(heartbeat())
                try:
                    async for frame in socket:
                        if frame == "PONG":
                            continue
                        received = time.time()
                        value = json.loads(frame)
                        for event in value if isinstance(value, list) else [value]:
                            if isinstance(event, dict) and event.get("event_type") == "book":
                                books.add(event.get("asset_id"))
                        counts["received"] += 1
                        counts["bytes"] += len(frame.encode())
                        before = time.monotonic()
                        await queue.put({"received_at": received, "shard": index, "payload": frame})
                        counts["queue_wait_us"] += int((time.monotonic()-before)*1e6)
                finally:
                    beat.cancel()
                    await asyncio.gather(beat, return_exceptions=True)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            failures.append({"shard": index, "type": type(error).__name__, "detail": str(error),
                             "code": getattr(error, "code", None), "queue": queue.qsize(),
                             "elapsed": time.monotonic()-started})
        finally:
            connected.discard(index)

    writer_task = asyncio.create_task(writer())
    tasks = [asyncio.create_task(stream(i, group)) for i, group in enumerate(groups)]
    stop_reason = "duration"
    try:
        while time.monotonic()-started < seconds:
            await asyncio.sleep(5)
            current = {"elapsed": time.monotonic()-started, "connected": len(connected),
                       "frames": counts["received"], "written": counts["written"],
                       "books": len(books), "queue": queue.qsize(),
                       "rss": process.memory_info().rss, "cpu": process.cpu_percent(),
                       "cgroup_memory": int(Path('/sys/fs/cgroup/memory.current').read_text()),
                       "disk_free": shutil.disk_usage(directory).free,
                       "queue_wait_us": counts["queue_wait_us"]}
            samples.append(current)
            print(json.dumps({"markets": size, "connections": len(groups), **current}), flush=True)
            if failures or writer_task.done() or current["queue"] >= 2000:
                stop_reason = "failure or queue limit"
                break
            if current["cgroup_memory"] > 6*1024**3 or current["disk_free"] < 1024**3:
                stop_reason = "memory or disk limit"
                break
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if not writer_task.done():
            await queue.put(None)
        await writer_task
    return {"markets": size, "assets": len(assets), "connections": len(groups),
            "shard_size": shard_size, "writer_mode": writer_mode, "seconds": seconds, "stop_reason": stop_reason,
            "samples": samples, "failures": failures, "frames_written": counts["written"],
            "bytes": counts["bytes"], "unique_books": len(books), "output_bytes": filename.stat().st_size}


async def main(args):
    directory = Path(args.output)
    directory.mkdir(parents=True, exist_ok=False)
    data = json.loads(Path(args.catalogue).read_text())
    markets = []
    for market in data["markets"]:
        if not market.get("enableOrderBook") or market.get("closed"):
            continue
        try:
            markets.append((market["id"], outcome_ids(market)))
        except ValueError:
            continue
    del data
    markets.sort(key=lambda item: str(item[0]))
    results = []
    for size in args.sizes:
        for shard_size in (args.shards or [size*2, 400]):
            result = await measure(markets, size, shard_size, args.seconds, directory, args.writer)
            results.append(result)
            (directory / "results.json").write_text(json.dumps(results, indent=2))
            if result["stop_reason"] == "memory or disk limit":
                break
        if results[-1]["stop_reason"] == "memory or disk limit":
            break


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", required=True)
    parser.add_argument("--catalogue", default="runs/universe-01/manifest.json")
    parser.add_argument("--sizes", type=int, nargs="+", default=[5000, 10000, 20000, 40000])
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--shards", type=int, nargs="+", help="Outcome IDs per connection")
    parser.add_argument("--writer", choices=["inline", "threaded"], default="inline")
    asyncio.run(main(parser.parse_args()))
