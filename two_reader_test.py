"""Divide a fixed market set across separate reader/writer processes."""
import argparse
import asyncio
import json
import multiprocessing
from pathlib import Path
import time

from connection_test import measure
from pilot import outcome_ids


def worker(index, markets, seconds, directory, start, output):
    try:
        start.wait()
        result = asyncio.run(measure(markets, len(markets), 2000, seconds,
                                     directory, "inline"))
        output.put({"worker": index, "result": result})
    except BaseException as error:
        output.put({"worker": index, "error": repr(error)})
        raise


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalogue", default="runs/universe-01/manifest.json")
    parser.add_argument("--output", required=True)
    parser.add_argument("--markets", type=int, default=125042)
    parser.add_argument("--seconds", type=int, default=30)
    args = parser.parse_args()
    directory = Path(args.output)
    directory.mkdir(parents=True, exist_ok=False)
    data = json.loads(Path(args.catalogue).read_text())
    markets = []
    for market in data["markets"]:
        if market.get("closed") or not market.get("enableOrderBook"):
            continue
        try:
            markets.append((market["id"], outcome_ids(market)))
        except ValueError:
            continue
    del data
    markets.sort(key=lambda item: str(item[0]))
    markets = markets[:args.markets]
    if len(markets) != args.markets:
        raise ValueError("Catalogue contains fewer eligible markets than requested")
    context = multiprocessing.get_context("fork")
    start = context.Event()
    output = context.Queue()
    midpoint = len(markets)//2
    workers = []
    for index, subset in enumerate((markets[:midpoint], markets[midpoint:])):
        path = directory / f"worker-{index}"
        path.mkdir()
        process = context.Process(target=worker, args=(index, subset, args.seconds, path, start, output))
        process.start()
        workers.append(process)
    start.set()
    results = [output.get(timeout=args.seconds+120) for _ in workers]
    for process in workers:
        process.join(timeout=30)
    if any(process.is_alive() or process.exitcode != 0 for process in workers):
        raise RuntimeError("A reader process did not complete successfully")
    (directory / "results.json").write_text(json.dumps({"started_at": time.time()-args.seconds,
        "partition": "Sorted market IDs split equally between two processes",
        "workers": sorted(results, key=lambda item: item["worker"])}, indent=2))


if __name__ == "__main__":
    main()
