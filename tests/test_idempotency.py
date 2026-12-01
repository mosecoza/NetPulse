import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from job_support import AUTH, ENDPOINT, K1, K2, FakeJobRunner, RuntimeFixture

from netpulse.core.enums import JobFailureReason, JobStatus
from netpulse.core.jobs import JobOutcome, ReserveOutcome
from netpulse.core.ids import RUN_ID_RE, TRACE_ID_RE
from netpulse.storage.database import Database
from netpulse.storage.idempotency import KEYLESS_PREFIX, IdempotencyStore
from netpulse.storage.metrics_store import MetricsStore

TRACE = "tr_01JCD8A2B4C6D8E0F2G4H6J8K0"
OTHER_ENDPOINT = "/api/isp-probe/run"


def wait_for(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.01)
    raise AssertionError("condition not met in time")


class StoreTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.db = Database(Path(self._tmp.name) / "netpulse.db")
        self.db.open()
        self.addCleanup(self.db.close)
        self.store = IdempotencyStore(self.db)

    def reserve(self, key, *, run="run_st_A", trace=TRACE, now=1000, endpoint=ENDPOINT):
        return self.store.reserve(
            endpoint=endpoint, key=key, run_id=run, trace_id=trace,
            initial_response={"run_id": run, "trace_id": trace, "status": "RUNNING"}, now_epoch=now,
        )

    def complete(self, key, *, now, status=JobStatus.COMPLETED, endpoint=ENDPOINT, run="run_st_A"):
        return self.store.complete(
            endpoint=endpoint, key=key, status=status,
            response={"run_id": run, "trace_id": TRACE, "status": status.value}, now_epoch=now,
        )

    def rows(self):
        with self.db.read() as conn:
            return [dict(r) for r in conn.execute("SELECT * FROM idempotency_keys ORDER BY created_epoch")]


class ReserveTests(StoreTestCase):
    def test_new_key_is_persisted_as_running_with_cached_202(self):
        result = self.reserve(K1)
        self.assertEqual(result.outcome, ReserveOutcome.STARTED)
        row = self.rows()[0]
        self.assertEqual((row["endpoint"], row["idem_key"], row["job_status"], row["status_code"]),
                         (ENDPOINT, K1, "RUNNING", 202))
        self.assertEqual((row["run_id"], row["trace_id"]), ("run_st_A", TRACE))
        self.assertEqual((row["created_epoch"], row["expires_epoch"]), (1000, 1900))

    def test_replay_of_a_running_key_returns_the_original_202_without_a_new_row(self):
        self.reserve(K1)
        again = self.reserve(K1, run="run_st_B", trace="tr_01JCD8A2B4C6D8E0F2G4H6J8K1", now=1005)
        self.assertEqual(again.outcome, ReserveOutcome.REPLAY)
        self.assertEqual((again.record.status_code, again.record.run_id), (202, "run_st_A"))
        self.assertEqual(again.record.trace_id, TRACE)
        self.assertEqual(len(self.rows()), 1)

    def test_new_key_while_running_conflicts_and_reports_the_active_run(self):
        self.reserve(K1)
        result = self.reserve(K2, run="run_st_B", now=1005)
        self.assertEqual(result.outcome, ReserveOutcome.CONFLICT)
        self.assertEqual(result.record.run_id, "run_st_A")
        self.assertEqual(len(self.rows()), 1)

    def test_keys_are_scoped_to_the_endpoint(self):
        self.reserve(K1)
        other = self.reserve(K1, run="run_isp_A", endpoint=OTHER_ENDPOINT)
        self.assertEqual(other.outcome, ReserveOutcome.STARTED)
        self.assertEqual(len(self.rows()), 2)

    def test_keyless_jobs_take_the_slot_and_are_persisted(self):
        started = self.reserve(None, run="run_st_K")
        self.assertTrue(started.record.key.startswith(KEYLESS_PREFIX))
        self.assertEqual(self.reserve(K1, run="run_st_B").outcome, ReserveOutcome.CONFLICT)
        self.assertEqual(len(self.store.fail_running(reason=JobFailureReason.DAEMON_RESTARTED, now_epoch=1100)), 1)

    def test_running_records_never_expire(self):
        self.reserve(K1)
        far_future = 1000 + 10 * 24 * 3600
        self.assertEqual(self.reserve(K1, now=far_future).outcome, ReserveOutcome.REPLAY)
        self.assertEqual(self.reserve(K2, run="run_st_B", now=far_future).outcome, ReserveOutcome.CONFLICT)


class CompletionTests(StoreTestCase):
    def test_completion_is_one_atomic_terminal_update_with_ttl_from_the_transition(self):
        self.reserve(K1)
        self.assertTrue(self.complete(K1, now=1500))
        row = self.rows()[0]
        self.assertEqual((row["job_status"], row["status_code"]), ("COMPLETED", 200))
        self.assertIn('"status":"COMPLETED"', row["response_json"])
        self.assertEqual(row["expires_epoch"], 1500 + 900)  # not created_epoch + 900

    def test_second_completion_is_a_noop(self):
        self.reserve(K1)
        self.assertTrue(self.complete(K1, now=1500))
        self.assertFalse(self.complete(K1, now=1600, status=JobStatus.FAILED))
        self.assertEqual(self.rows()[0]["job_status"], "COMPLETED")

    def test_completion_requires_a_terminal_status(self):
        self.reserve(K1)
        with self.assertRaises(ValueError):
            self.complete(K1, now=1500, status=JobStatus.RUNNING)

    def test_terminal_replay_is_stable_until_expiry_then_the_key_is_reusable(self):
        self.reserve(K1)
        self.complete(K1, now=1500)
        first = self.reserve(K1, run="run_st_X", now=1600)
        second = self.reserve(K1, run="run_st_Y", now=2399)
        self.assertEqual((first.outcome, second.outcome), (ReserveOutcome.REPLAY, ReserveOutcome.REPLAY))
        self.assertEqual(first.record, second.record)
        self.assertEqual((first.record.status_code, first.record.status), (200, JobStatus.COMPLETED))
        reused = self.reserve(K1, run="run_st_Z", now=2400)
        self.assertEqual(reused.outcome, ReserveOutcome.STARTED)
        self.assertEqual(self.rows()[0]["run_id"], "run_st_Z")

    def test_a_finished_job_frees_the_slot_for_a_new_key(self):
        self.reserve(K1)
        self.complete(K1, now=1500)
        self.assertEqual(self.reserve(K2, run="run_st_B", now=1501).outcome, ReserveOutcome.STARTED)


class ReconciliationTests(StoreTestCase):
    def test_gate2_running_jobs_become_failed_daemon_restarted_with_a_stable_200(self):
        self.reserve(K1, trace=TRACE)
        failed = self.store.fail_running(reason=JobFailureReason.DAEMON_RESTARTED, now_epoch=5000)
        self.assertEqual(len(failed), 1)
        row = self.rows()[0]
        self.assertEqual((row["job_status"], row["status_code"]), ("FAILED", 200))
        self.assertEqual(row["expires_epoch"], 5000 + 900)
        replays = [self.reserve(K1, run="run_st_NEW", now=5001 + i) for i in range(3)]
        for replay in replays:
            self.assertEqual(replay.outcome, ReserveOutcome.REPLAY)
            self.assertEqual(replay.record.response, {
                "run_id": "run_st_A", "trace_id": TRACE, "status": "FAILED", "reason": "DAEMON_RESTARTED",
            })
        self.assertEqual(len(self.rows()), 1, "no duplicate job is recorded")

    def test_only_running_rows_are_touched_and_a_second_pass_finds_nothing(self):
        self.reserve(K1)
        self.complete(K1, now=1500)
        self.reserve(K2, run="run_st_B", now=1600)
        failed = self.store.fail_running(reason=JobFailureReason.DAEMON_SHUTDOWN, now_epoch=1700)
        self.assertEqual([r.run_id for r in failed], ["run_st_B"])
        self.assertEqual(self.store.get(ENDPOINT, K1).status, JobStatus.COMPLETED)
        self.assertEqual(self.store.fail_running(reason=JobFailureReason.DAEMON_SHUTDOWN, now_epoch=1800), [])

    def test_a_new_key_may_start_after_reconciliation(self):
        self.reserve(K1)
        self.store.fail_running(reason=JobFailureReason.DAEMON_RESTARTED, now_epoch=1100)
        self.assertEqual(self.reserve(K2, run="run_st_B", now=1101).outcome, ReserveOutcome.STARTED)

    def test_reconciliation_covers_every_endpoint(self):
        self.reserve(K1)
        self.reserve(K1, run="run_isp_A", endpoint=OTHER_ENDPOINT)
        self.assertEqual(len(self.store.fail_running(reason=JobFailureReason.DAEMON_RESTARTED, now_epoch=1100)), 2)


class ConcurrencyTests(StoreTestCase):
    def race(self, keys):
        barrier = threading.Barrier(len(keys))
        outcomes = []

        def work(index, key):
            barrier.wait(5)
            outcomes.append(self.reserve(key, run=f"run_st_{index}").outcome)

        threads = [threading.Thread(target=work, args=(i, k)) for i, k in enumerate(keys)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
        return outcomes

    def test_competing_requests_for_one_key_start_exactly_one_job(self):
        outcomes = self.race([K1] * 8)
        self.assertEqual(outcomes.count(ReserveOutcome.STARTED), 1)
        self.assertEqual(outcomes.count(ReserveOutcome.REPLAY), 7)
        self.assertEqual(len(self.rows()), 1)

    def test_competing_requests_with_different_keys_start_exactly_one_job(self):
        keys = [f"{i:08x}-8f2d-4e47-9a3b-5d6e7f8a9b0c" for i in range(8)]
        outcomes = self.race(keys)
        self.assertEqual(outcomes.count(ReserveOutcome.STARTED), 1)
        self.assertEqual(outcomes.count(ReserveOutcome.CONFLICT), 7)
        self.assertEqual(len(self.rows()), 1)


class RetentionOfKeysTests(StoreTestCase):
    def test_age_pruning_removes_expired_terminal_keys_but_never_running_ones(self):
        self.reserve(K1)
        self.complete(K1, now=1500)  # expires 2400
        self.reserve(K2, run="run_st_B", now=1600)  # RUNNING
        report = MetricsStore(self.db).prune_by_age(10_000_000)
        self.assertEqual(report.idempotency_keys, 1)
        self.assertEqual([r["idem_key"] for r in self.rows()], [K2])


class JobServiceHttpTests(unittest.TestCase):
    def start(self, **kwargs):
        self.fixture = RuntimeFixture(**kwargs)
        self.addCleanup(self.fixture.close)
        client = self.fixture.client()
        client.__enter__()
        self.addCleanup(client.__exit__, None, None, None)
        self.client = client
        return client

    def post(self, key=None, headers=None):
        all_headers = {**AUTH, **(headers or {})}
        if key is not None:
            all_headers["Idempotency-Key"] = key
        return self.client.post(ENDPOINT, headers=all_headers)

    def test_new_key_returns_202_with_ids_and_runs_the_job_once(self):
        self.start()
        response = self.post(K1)
        self.assertEqual(response.status_code, 202)
        body = response.json()
        self.assertRegex(body["run_id"], RUN_ID_RE)
        self.assertRegex(body["trace_id"], TRACE_ID_RE)
        self.assertEqual(body["status"], "RUNNING")
        self.assertRegex(body["created_at"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")
        wait_for(lambda: self.fixture.job_rows()[0]["job_status"] == "COMPLETED")
        self.assertEqual(len(self.fixture.runner.calls), 1)

    def test_completed_job_replays_a_stable_200_without_a_second_run(self):
        self.start()
        first = self.post(K1).json()
        wait_for(lambda: self.fixture.job_rows()[0]["job_status"] == "COMPLETED")
        replays = [self.post(K1) for _ in range(3)]
        for replay in replays:
            self.assertEqual(replay.status_code, 200)
            self.assertEqual(replay.json(), replays[0].json())
        done = replays[0].json()
        self.assertEqual((done["run_id"], done["trace_id"], done["status"]), (first["run_id"], first["trace_id"], "COMPLETED"))
        self.assertEqual(done["download_mbps"], 123.45)
        self.assertEqual(len(self.fixture.runner.calls), 1)

    def test_replay_while_running_returns_the_original_202(self):
        runner = FakeJobRunner(hold=True)
        self.start(runner=runner)
        first = self.post(K1)
        self.assertTrue(runner.started.wait(5))
        replay = self.post(K1)
        self.assertEqual((replay.status_code, replay.json()), (202, first.json()))
        self.assertEqual(len(runner.calls), 1)
        runner.release.set()

    def test_uppercase_uuid_is_the_same_key(self):
        runner = FakeJobRunner(hold=True)
        self.start(runner=runner)
        self.post(K1)
        self.assertEqual(self.post(K1.upper()).status_code, 202)
        self.assertEqual(len(self.fixture.job_rows()), 1)
        runner.release.set()

    def test_new_key_while_running_returns_409_with_the_active_run(self):
        runner = FakeJobRunner(hold=True)
        self.start(runner=runner)
        first = self.post(K1).json()
        self.assertTrue(runner.started.wait(5))
        response = self.post(K2, headers={"X-Trace-Id": TRACE})
        self.assertEqual(response.status_code, 409)
        error = response.json()["error"]
        self.assertEqual(error["code"], "JOB_ALREADY_RUNNING")
        self.assertEqual(error["details"]["active_run_id"], first["run_id"])
        self.assertRegex(error["details"]["started_at"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")
        self.assertEqual(error["trace_id"], TRACE)
        self.assertEqual(len(self.fixture.job_rows()), 1)
        runner.release.set()

    def test_keyless_requests_still_serialize_on_the_slot(self):
        runner = FakeJobRunner(hold=True)
        self.start(runner=runner)
        self.assertEqual(self.post().status_code, 202)
        self.assertEqual(self.post().status_code, 409)
        runner.release.set()
        wait_for(lambda: self.fixture.job_rows()[0]["job_status"] == "COMPLETED")
        self.assertEqual(self.post().status_code, 202)

    def test_invalid_keys_are_rejected(self):
        self.start()
        for key in ("not-a-uuid", "0b1c6a5e-8f2d-1e47-9a3b-5d6e7f8a9b0c", "0b1c6a5e8f2d4e479a3b5d6e7f8a9b0c", ""):
            response = self.post(key)
            self.assertEqual(response.status_code, 422, key)
            self.assertEqual(response.json()["error"]["code"], "INVALID_PAYLOAD_RANGE")
        self.assertEqual(self.fixture.job_rows(), [])

    def test_replay_is_still_subject_to_authentication(self):
        self.start()
        self.post(K1)
        response = self.client.post(ENDPOINT, headers={"Idempotency-Key": K1})
        self.assertEqual(response.status_code, 401)

    def test_runner_crash_is_recorded_as_failed_internal_error(self):
        self.start(runner=FakeJobRunner(error=RuntimeError("boom")))
        with self.assertLogs("netpulse.core.jobs", "ERROR"):
            self.post(K1)
            wait_for(lambda: self.fixture.job_rows()[0]["job_status"] == "FAILED")
        replay = self.post(K1)
        self.assertEqual(replay.status_code, 200)
        self.assertEqual((replay.json()["status"], replay.json()["reason"]), ("FAILED", "INTERNAL_ERROR"))
        self.assertNotIn("boom", replay.text)

    def test_unserializable_job_result_is_recorded_as_failed(self):
        outcome = JobOutcome(JobStatus.COMPLETED, extra={"invalid": object()})
        self.start(runner=FakeJobRunner(outcome=outcome))
        with self.assertLogs("netpulse.core.jobs", "ERROR"):
            self.post(K1)
            wait_for(lambda: self.fixture.job_rows()[0]["job_status"] == "FAILED")
        replay = self.post(K1)
        self.assertEqual(replay.status_code, 200)
        self.assertEqual(replay.json()["reason"], "INTERNAL_ERROR")
        self.assertEqual(self.post(K2).status_code, 202)

    def test_persistent_store_failure_stops_admitting_jobs(self):
        self.start()
        with mock.patch.object(
            self.fixture.runtime.idempotency, "complete", side_effect=RuntimeError("storage unavailable")
        ), self.assertLogs("netpulse.core.jobs", "CRITICAL"):
            self.post(K1)
            wait_for(lambda: self.fixture.runtime.lifecycle.draining)
        self.assertEqual(self.post(K2).status_code, 503)

    def test_deferred_outcome_is_stored_with_its_reason(self):
        outcome = JobOutcome(JobStatus.DEFERRED, "BACKGROUND_TRAFFIC")
        self.start(runner=FakeJobRunner(outcome=outcome))
        self.post(K1)
        wait_for(lambda: self.fixture.job_rows()[0]["job_status"] == "DEFERRED")
        self.assertEqual(self.post(K1).json()["reason"], "BACKGROUND_TRAFFIC")

    def test_draining_rejects_new_jobs_with_503_and_records_nothing(self):
        self.start()
        self.fixture.runtime.lifecycle.begin_draining()
        response = self.post(K1)
        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.json()["error"]["code"], "SERVER_SHUTTING_DOWN")
        self.assertEqual(self.fixture.job_rows(), [])


class StartupReconciliationHttpTests(unittest.TestCase):
    def test_gate2_restart_reconciles_a_running_job_and_replay_is_stable(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = Path(tmp)
            # "Process 1": a job was started and the process died before finishing it.
            db = Database(data_dir / "netpulse.db")
            db.open()
            IdempotencyStore(db).reserve(
                endpoint=ENDPOINT, key=K1, run_id="run_st_01JCD8A2B4C6D8E0F2G4H6J8K0", trace_id=TRACE,
                initial_response={"status": "RUNNING"}, now_epoch=int(time.time()),
            )
            db.close()

            # "Process 2": startup reconciles before any request is admitted.
            runner = FakeJobRunner()
            fixture = RuntimeFixture(data_dir, runner=runner)
            with fixture.client() as client:
                headers = {**AUTH, "Idempotency-Key": K1}
                replays = [client.post(ENDPOINT, headers=headers) for _ in range(3)]
                for replay in replays:
                    self.assertEqual(replay.status_code, 200)
                    self.assertEqual(replay.json(), {
                        "run_id": "run_st_01JCD8A2B4C6D8E0F2G4H6J8K0",
                        "trace_id": TRACE,
                        "status": "FAILED",
                        "reason": "DAEMON_RESTARTED",
                    })
                self.assertEqual(runner.calls, [], "replay must not spawn a duplicate job")
                fresh = client.post(ENDPOINT, headers={**AUTH, "Idempotency-Key": K2})
                self.assertEqual(fresh.status_code, 202, "the slot is free after reconciliation")
                wait_for(lambda: len(runner.calls) == 1)


class TracePropagationGateTests(unittest.TestCase):
    def test_gate5_trace_id_reaches_logs_job_row_runner_and_error_envelope(self):
        runner = FakeJobRunner(hold=True)
        fixture = RuntimeFixture(runner=runner)
        self.addCleanup(fixture.close)
        with fixture.client() as client:
            with self.assertLogs("netpulse", "INFO") as logs:
                response = client.post(
                    ENDPOINT, headers={**AUTH, "Idempotency-Key": K1, "X-Trace-Id": TRACE}
                )
                self.assertTrue(runner.started.wait(5))
                self.assertEqual(response.json()["trace_id"], TRACE)
                self.assertEqual(response.headers["X-Trace-Id"], TRACE)
                conflict = client.post(
                    ENDPOINT, headers={**AUTH, "Idempotency-Key": K2, "X-Trace-Id": TRACE}
                )
                self.assertEqual(conflict.status_code, 409)
                self.assertEqual(conflict.json()["error"]["trace_id"], TRACE)
                runner.release.set()
                wait_for(lambda: fixture.job_rows()[0]["job_status"] == "COMPLETED")

                forced = client.post(
                    ENDPOINT,
                    headers={**AUTH, "Idempotency-Key": K2, "X-Trace-Id": "tr_01JCD8A2B4C6D8E0F2G4H6J8K9"},
                )
                self.assertEqual(forced.status_code, 202)  # slot free again
            replay = client.post(ENDPOINT, headers={**AUTH, "Idempotency-Key": K1, "X-Trace-Id": "tr_01JCD8A2B4C6D8E0F2G4H6J8KA"})

        self.assertEqual(runner.trace_ids_seen[0], TRACE)
        self.assertEqual(runner.calls[0].trace_id, TRACE)
        self.assertEqual(fixture.job_rows()[0]["trace_id"], TRACE)
        lifecycle = [r for r in logs.records if getattr(r, "event", "") in ("job_started", "job_finished")]
        first_job_events = [r for r in lifecycle if r.trace_id == TRACE]
        self.assertEqual({r.event for r in first_job_events}, {"job_started", "job_finished"})
        requests = [r for r in logs.records if getattr(r, "event", "") == "request" and r.trace_id == TRACE]
        self.assertEqual({r.status for r in requests}, {202, 409})
        self.assertEqual(replay.json()["trace_id"], TRACE, "a replay reports the original trace_id")

    def test_conflict_envelope_carries_the_new_requests_trace_id(self):
        runner = FakeJobRunner(hold=True)
        fixture = RuntimeFixture(runner=runner)
        self.addCleanup(fixture.close)
        with fixture.client() as client:
            client.post(ENDPOINT, headers={**AUTH, "Idempotency-Key": K1, "X-Trace-Id": TRACE})
            conflict = client.post(
                ENDPOINT, headers={**AUTH, "Idempotency-Key": K2, "X-Trace-Id": "tr_01JCD8A2B4C6D8E0F2G4H6J8KB"}
            )
            runner.release.set()
        self.assertEqual(conflict.json()["error"]["trace_id"], "tr_01JCD8A2B4C6D8E0F2G4H6J8KB")


if __name__ == "__main__":
    unittest.main()
