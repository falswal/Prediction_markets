import unittest

from extract import CTF_FILL, EXCHANGES, selected_fill


class PolygonScopeTests(unittest.TestCase):
    def test_ctf_fill_uses_token_word_and_marks_exchange_counterparty(self):
        maker = "0x" + "ab"*20
        exchange = EXCHANGES[0].lower()
        log = {
            "address": exchange,
            "topics": [CTF_FILL, "0x" + "00"*32,
                       "0x" + "00"*12 + maker[2:],
                       "0x" + "00"*12 + exchange[2:]],
            "data": "0x" + "".join(f"{word:064x}" for word in (1, 123, 20, 12, 0, 0, 0)),
        }
        result = selected_fill(log, {"123": "condition"})
        self.assertEqual(result["condition_id"], "condition")
        self.assertEqual(result["maker"], maker)
        self.assertEqual(result["taker"], exchange)
        self.assertTrue(result["exchange_counterparty"])
        self.assertIsNone(selected_fill(log, {"124": "other"}))
        self.assertIsNone(selected_fill({**log, "address": EXCHANGES[2]}, {"123": "condition"}))
