import asyncio
import gzip
import json
from pathlib import Path
import tempfile
import unittest

import httpx
import pyarrow.parquet as pq

from pilot import Client, Pilot, Store, cursor_from, outcome_ids, rows_from
from audit import audit


class ExtractionTests(unittest.TestCase):
    def test_version_selects_id_even_if_both_fields_exist(self):
        market = {"version": "v2", "outcomes": '["Yes","No"]',
                  "positionIds": ["100", "101"], "clobTokenIds": '["200","201"]'}
        self.assertEqual(outcome_ids(market), ["100", "101"])
        market["version"] = "v1"
        self.assertEqual(outcome_ids(market), ["200", "201"])
        market["version"] = "v3"
        with self.assertRaises(ValueError):
            outcome_ids(market)

    def test_bad_outcome_mapping_is_rejected(self):
        for value in (["1"], [1, 2], ["1", "oops"]):
            with self.assertRaises(ValueError):
                outcome_ids({"version": "v2", "outcomes": '["Yes","No"]', "positionIds": value})

    def test_empty_page_and_bad_envelope(self):
        self.assertEqual(rows_from({"data": None}), [])
        with self.assertRaises(ValueError):
            rows_from({"unexpected": []})
        with self.assertRaises(ValueError):
            cursor_from({"pagination": {"has_more": True}})

    def test_raw_repeats_survive_normalized_dedup_and_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            for _ in range(2):
                store = Store(path)
                store.save("trades", {"data": [{"price": "0.5"}]}, 1,
                           row_data=[{"price": "0.5"}], deduplicate=True)
                store.close()
            self.assertEqual(len(list(path.glob("observations-*.parquet"))), 1)
            table = pq.read_table(next(path.glob("observations-*.parquet")))
            self.assertEqual(table.num_rows, 1)
            with gzip.open(path / "raw.jsonl.gz", "rt") as f:
                self.assertEqual(len(f.readlines()), 2)

    def test_history_rows_keep_outcome_id_from_request(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            store = Store(path)
            for asset in ["100", "101"]:
                store.save("price_history", {"data": [{"price": "0.5", "timestamp": 1}]},
                           2, row_data=[{"price": "0.5", "timestamp": 1}],
                           context={"params": {"token_id": asset}})
            store.close()
            records = pq.read_table(next(path.glob("observations-*.parquet"))).to_pylist()
            self.assertEqual([r["asset_id"] for r in records], ["100", "101"])
            with gzip.open(path / "raw.jsonl.gz", "rt") as f:
                requests = [json.loads(line)["request_context"] for line in f]
            self.assertEqual(requests[0]["params"]["token_id"], "100")

    def test_audit_checks_history_and_initial_books(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            market = {"version": "v2", "conditionId": "condition",
                      "positionIds": ["100", "101"], "outcomes": '["Yes","No"]'}
            (path / "manifest.json").write_text(json.dumps({"state": "finished",
                "schema_version": 2, "markets": [market]}))
            store = Store(path)
            for asset in ["100", "101"]:
                store.save("price_history", {}, 2, row_data=[{"price": "0.5", "timestamp": 1}],
                           context={"params": {"token_id": asset}})
                store.save("market_stream", {}, 2, row_data=[{"asset_id": asset,
                    "event_type": "book", "timestamp": 1}])
            store.close()
            result = audit(path)
            self.assertTrue(result["checks"]["price_history_rows_have_asset"])
            self.assertTrue(result["checks"]["all_assets_have_stream_snapshot"])
            self.assertFalse(result["checks"]["trade_identifiers_present"])
            self.assertEqual(result["price_history_assets"], 2)


class ClientTests(unittest.IsolatedAsyncioTestCase):
    async def test_live_pages_are_smaller_without_reducing_row_budget(self):
        pilot = Pilot.__new__(Pilot)
        pilot.conditions = "condition"
        calls = []
        async def paged(name, route, params, pages, cutoff):
            calls.append((params["limit"], pages, cutoff))
        pilot.paged = paged
        await pilot.trades(history=True)
        await pilot.trades(history=False)
        self.assertEqual(calls[0][0:2], (1000, 100))
        self.assertEqual(calls[1][0:2], (100, 50))
        self.assertEqual(calls[1][0]*calls[1][1], 5000)
        self.assertGreater(calls[1][2], calls[0][2])

    async def test_missing_book_does_not_pause_other_outcomes(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            client = Client(store)
            calls = []
            def handler(request):
                calls.append(request)
                return httpx.Response(404 if request.url.params['token_id'] == 'missing' else 200,
                                      json={"data": []})
            await client.http.aclose()
            client.http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
            self.assertIsNone(await client.request("book", "https://example.test/book", {"token_id": "missing"}))
            self.assertIsNotNone(await client.request("book", "https://example.test/book", {"token_id": "valid"}))
            self.assertIsNone(await client.request("book", "https://example.test/book", {"token_id": "missing"}))
            self.assertEqual(len(calls), 2)
            await client.http.aclose()
            store.close()

    async def test_rate_limit_retry_and_success(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            client = Client(store)
            calls = []
            def handler(request):
                calls.append(request)
                if len(calls) == 1:
                    return httpx.Response(429, headers={"retry-after": "0"})
                return httpx.Response(200, json={"data": []})
            await client.http.aclose()
            client.http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
            result = await client.request("test", "https://example.test/data")
            self.assertEqual(result[0], {"data": []})
            self.assertEqual(len(calls), 2)
            await client.http.aclose()
            store.close()

    async def test_invalid_request_is_not_retried(self):
        with tempfile.TemporaryDirectory() as directory:
            store = Store(Path(directory))
            client = Client(store)
            calls = []
            def handler(request):
                calls.append(request)
                return httpx.Response(400, json={"error": "invalid"})
            await client.http.aclose()
            client.http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
            self.assertIsNone(await client.request("test", "https://example.test/data"))
            self.assertEqual(len(calls), 1)
            await client.http.aclose()
            store.close()


if __name__ == "__main__":
    unittest.main()
