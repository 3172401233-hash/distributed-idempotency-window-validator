import unittest

from idempotency_window.fingerprint import (
    canonical_payload_bytes,
    payload_digest,
    stable_effect_id,
)
from idempotency_window.models import Request


class FingerprintTests(unittest.TestCase):
    def test_dictionary_key_order_is_canonical(self):
        first = canonical_payload_bytes({"a": 1, "b": [2, 3]})
        second = canonical_payload_bytes({"b": [2, 3], "a": 1})
        self.assertEqual(first, second)

    def test_different_payloads_have_different_digests(self):
        self.assertNotEqual(
            payload_digest({"amount": 100}),
            payload_digest({"amount": 200}),
        )

    def test_type_tags_avoid_json_collisions(self):
        self.assertNotEqual(payload_digest("1"), payload_digest(1))
        self.assertNotEqual(payload_digest(True), payload_digest(1))

    def test_request_identity_contains_stable_effect_id(self):
        request = Request("business-key", {"amount": 1})
        expected = stable_effect_id("business-key", request.payload_digest)
        self.assertEqual(request.effect_id, expected)
        self.assertTrue(request.effect_id.startswith("eff_"))

    def test_effect_id_changes_with_business_key_and_payload(self):
        digest = payload_digest({"amount": 1})
        self.assertNotEqual(
            stable_effect_id("key-a", digest),
            stable_effect_id("key-b", digest),
        )
        self.assertNotEqual(
            stable_effect_id("key", digest),
            stable_effect_id("key", payload_digest({"amount": 2})),
        )

    def test_empty_business_key_rejected(self):
        with self.assertRaises(ValueError):
            Request("", {"a": 1})


if __name__ == "__main__":
    unittest.main()
