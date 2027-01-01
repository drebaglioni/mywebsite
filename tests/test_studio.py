"""The Studio page must never take an order by accident."""
import json
import unittest
from pathlib import Path


class StudioOrders(unittest.TestCase):
    def setUp(self):
        root = Path(__file__).resolve().parents[1]
        self.pieces = json.loads((root / "data/swag.json").read_text(encoding="utf-8"))["pieces"]

    def test_orders_are_shut_or_ready(self):
        for piece in self.pieces:
            order = piece.get("order")
            if order is None:
                continue
            with self.subTest(piece=piece["name"]):
                self.assertIsInstance(order["open"], bool)
                self.assertTrue(order["shut"])
                links = [colour["order"] for colour in piece["colours"] if colour.get("order")]
                self.assertTrue(all(link.startswith("https://") for link in links))
                self.assertEqual(len(links), len(set(links)), "two colours share one payment link")
                if order["open"]:
                    self.assertTrue(order["price"], "open for orders without a price")
                    self.assertTrue(links, "open for orders without a payment link")


if __name__ == "__main__":
    unittest.main()
