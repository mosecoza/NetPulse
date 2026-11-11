import asyncio
import json
import logging
import unittest

from support import TOKEN, AppFixture

from netpulse.core.ids import TRACE_ID_RE
from netpulse.core.logging_setup import JsonFormatter
from netpulse.core.trace import current_trace_id, trace_scope

AUTH = {"X-NetPulse-Token": TOKEN}
VALID_TRACE = "tr_01JCD8A2B4C6D8E0F2G4H6J8K0"


class TracePropagationTests(unittest.TestCase):
    def setUp(self):
        self.fixture = AppFixture()
        self.addCleanup(self.fixture.close)
        self.client = self.fixture.client(raise_server_exceptions=False)

    def test_valid_inbound_trace_id_is_reused_and_echoed(self):
        response = self.client.get("/api/probe", headers={**AUTH, "X-Trace-Id": VALID_TRACE})
        self.assertEqual(response.headers["X-Trace-Id"], VALID_TRACE)

    def test_missing_or_invalid_trace_id_is_replaced(self):
        for headers in ({}, {"X-Trace-Id": "not-a-trace"}, {"X-Trace-Id": VALID_TRACE.lower()}):
            response = self.client.get("/api/probe", headers={**AUTH, **headers})
            generated = response.headers["X-Trace-Id"]
            self.assertRegex(generated, TRACE_ID_RE)
            self.assertNotEqual(generated, VALID_TRACE)

    def test_each_request_without_header_gets_a_distinct_trace_id(self):
        first = self.client.get("/api/probe", headers=AUTH).headers["X-Trace-Id"]
        second = self.client.get("/api/probe", headers=AUTH).headers["X-Trace-Id"]
        self.assertNotEqual(first, second)

    def test_gate5_trace_id_appears_in_logs_and_error_envelope(self):
        headers = {"X-Trace-Id": VALID_TRACE}
        with self.assertLogs("netpulse.api.middleware", logging.INFO) as logs:
            response = self.client.get("/api/probe", headers=headers)  # no token -> 401
        self.assertEqual(response.status_code, 401)
        self.assertEqual(response.json()["error"]["trace_id"], VALID_TRACE)
        self.assertEqual(response.headers["X-Trace-Id"], VALID_TRACE)
        self.assertTrue(logs.records)
        self.assertEqual({r.trace_id for r in logs.records}, {VALID_TRACE})

    def test_request_log_has_method_path_status_and_no_query(self):
        with self.assertLogs("netpulse.api.middleware", logging.INFO) as logs:
            self.client.get("/api/probe?x=1", headers={**AUTH, "X-Trace-Id": VALID_TRACE})
        record = next(r for r in logs.records if getattr(r, "event", "") == "request")
        self.assertEqual((record.method, record.path, record.status), ("GET", "/api/probe", 200))
        self.assertGreaterEqual(record.duration_ms, 0.0)

    def test_trace_id_propagates_into_spawned_tasks(self):
        with self.assertLogs("netpulse.test.probe", logging.INFO) as logs:
            self.client.get("/api/probe/task-log", headers={**AUTH, "X-Trace-Id": VALID_TRACE})
        self.assertEqual(logs.records[0].trace_id, VALID_TRACE)

    def test_unhandled_error_returns_envelope_without_leaking_details(self):
        with self.assertLogs("netpulse.api.middleware", logging.ERROR):
            response = self.client.get("/api/probe/boom", headers={**AUTH, "X-Trace-Id": VALID_TRACE})
        self.assertEqual(response.status_code, 500)
        error = response.json()["error"]
        self.assertEqual(error["code"], "INTERNAL_ERROR")
        self.assertEqual(error["trace_id"], VALID_TRACE)
        self.assertEqual(response.headers["X-Trace-Id"], VALID_TRACE)
        self.assertNotIn("secret internal detail", response.text)

    def test_validation_error_envelope_does_not_echo_input(self):
        response = self.client.get("/api/probe/typed/not-a-number-SENTINEL", headers=AUTH)
        self.assertEqual(response.status_code, 422)
        self.assertEqual(response.json()["error"]["code"], "INVALID_PAYLOAD_RANGE")
        self.assertNotIn("SENTINEL", response.text)

    def test_unknown_route_and_method_use_envelopes(self):
        missing = self.client.get("/api/does-not-exist", headers=AUTH)
        self.assertEqual((missing.status_code, missing.json()["error"]["code"]), (404, "NOT_FOUND"))
        wrong = self.client.delete("/api/probe/typed/1", headers=AUTH)
        self.assertEqual((wrong.status_code, wrong.json()["error"]["code"]), (405, "METHOD_NOT_ALLOWED"))


class TraceScopeTests(unittest.TestCase):
    def test_scope_binds_and_restores(self):
        self.assertIsNone(current_trace_id())
        with trace_scope(VALID_TRACE) as bound:
            self.assertEqual(bound, VALID_TRACE)
            self.assertEqual(current_trace_id(), VALID_TRACE)
        self.assertIsNone(current_trace_id())

    def test_invalid_trace_id_rejected(self):
        with self.assertRaises(ValueError):
            with trace_scope("bad"):
                pass

    def test_concurrent_tasks_keep_separate_traces(self):
        async def work(trace_id: str) -> str:
            with trace_scope(trace_id):
                await asyncio.sleep(0)
                return current_trace_id()

        other = "tr_01JCD8A2B4C6D8E0F2G4H6J8K1"

        async def main():
            return await asyncio.gather(work(VALID_TRACE), work(other))

        self.assertEqual(asyncio.run(main()), [VALID_TRACE, other])


class JsonLoggingTests(unittest.TestCase):
    def test_json_formatter_includes_trace_id_and_extras(self):
        logger = logging.getLogger("netpulse.test.json")
        with self.assertLogs(logger, logging.INFO) as logs:
            with trace_scope(VALID_TRACE):
                logger.info("hello %s", "world", extra={"event": "demo", "count": 3})
        payload = json.loads(JsonFormatter().format(logs.records[0]))
        self.assertEqual(payload["message"], "hello world")
        self.assertEqual(payload["trace_id"], VALID_TRACE)
        self.assertEqual((payload["event"], payload["count"]), ("demo", 3))
        self.assertRegex(payload["ts"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")
        self.assertEqual(payload["level"], "INFO")


if __name__ == "__main__":
    unittest.main()
