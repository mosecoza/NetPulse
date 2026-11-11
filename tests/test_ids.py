import re
import unittest

from netpulse.core.ids import (
    RUN_ID_RE,
    TRACE_ID_RE,
    is_valid_trace_id,
    new_run_id,
    new_trace_id,
    new_ulid,
)

CROCKFORD = re.compile(r"^[0-9A-HJKMNP-TV-Z]{26}$")


class UlidTests(unittest.TestCase):
    def test_ulid_format_and_uniqueness(self):
        values = {new_ulid() for _ in range(1000)}
        self.assertEqual(len(values), 1000)
        self.assertTrue(all(CROCKFORD.match(v) for v in values))

    def test_ulid_sorts_by_timestamp(self):
        earlier = new_ulid(1_700_000_000_000)
        later = new_ulid(1_700_000_000_001)
        self.assertLess(earlier, later)

    def test_ulid_known_timestamp_prefix(self):
        # 2020-01-01T00:00:00Z in ms encodes to a stable 10-character prefix.
        self.assertEqual(new_ulid(1_577_836_800_000)[:10], "01DXF6DT00")

    def test_ulid_rejects_out_of_range_timestamp(self):
        with self.assertRaises(ValueError):
            new_ulid(1 << 48)
        with self.assertRaises(ValueError):
            new_ulid(-1)


class TraceIdTests(unittest.TestCase):
    def test_generated_trace_ids_match_contract(self):
        self.assertRegex(new_trace_id(), TRACE_ID_RE)

    def test_spec_example_is_valid(self):
        self.assertTrue(is_valid_trace_id("tr_01JCD8A2B4C6D8E0F2G4H6J8K0"))

    def test_invalid_trace_ids_are_rejected(self):
        for value in (
            None,
            "",
            "01JCD8A2B4C6D8E0F2G4H6J8K0",
            "tr_01JCD8A2B4C6D8E0F2G4H6J8K",
            "tr_01JCD8A2B4C6D8E0F2G4H6J8K00",
            "tr_01JCD8A2B4C6D8E0F2G4H6J8KI",  # I is not Crockford base32
            "tr_01jcd8a2b4c6d8e0f2g4h6j8k0",
            "tr_01JCD8A2B4C6D8E0F2G4H6J8K0\n",
            42,
        ):
            self.assertFalse(is_valid_trace_id(value), value)


class RunIdTests(unittest.TestCase):
    def test_run_ids(self):
        self.assertRegex(new_run_id("st"), RUN_ID_RE)
        self.assertRegex(new_run_id("isp"), RUN_ID_RE)

    def test_unknown_kind_rejected(self):
        with self.assertRaises(ValueError):
            new_run_id("other")


if __name__ == "__main__":
    unittest.main()
