"""The Studio page must never take an order by accident."""
import json
import unittest
from pathlib import Path


class StudioOrders(unittest.TestCase):
    def setUp(self):
        root = Path(__file__).resolve().parents[1]
        self.data = json.loads((root / "data/swag.json").read_text(encoding="utf-8"))
        self.pieces = self.data["pieces"]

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

    def test_every_piece_says_something(self):
        for piece in self.pieces:
            self.assertTrue(piece["line"].strip(), piece["name"])

    def test_waitlist_uses_only_a_public_key(self):
        waitlist = self.data["waitlist"]
        self.assertEqual(bool(waitlist["url"]), bool(waitlist["key"]))
        if waitlist["url"]:
            self.assertRegex(waitlist["url"], r"^https://[a-z]+\.supabase\.co/rest/v1/rpc/join_waitlist$")
            self.assertTrue(waitlist["key"].startswith("sb_publishable_"))


if __name__ == "__main__":
    unittest.main()
