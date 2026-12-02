"""SPEC Phase 1 Gate 7 against a real server process: graceful stop and forced termination."""

import contextlib
import json
import os
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from websockets.exceptions import ConnectionClosed
from websockets.sync.client import connect

TESTS_DIR = Path(__file__).resolve().parent
SERVER = TESTS_DIR / "shutdown_server.py"
TOKEN = "gate7-test-token-0123456789abcdefghijklmnopqrstuvwxyz"
K1 = "0b1c6a5e-8f2d-4e47-9a3b-5d6e7f8a9b0c"
K2 = "1c2d7b6f-9a3e-4f58-8b4c-6e7f8a9b0c1d"
RUN_ID = "run_st_"


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def process_alive(pid: int) -> bool:
    if sys.platform == "win32":
        out = subprocess.run(
            ["tasklist", "/FI", f"PID eq {pid}", "/NH"], capture_output=True, text=True
        ).stdout
        return str(pid) in out
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


class ServerProcess:
    def __init__(self, data_dir: Path, port: int, label: str) -> None:
        self.port = port
        self.log_path = data_dir / f"server-{label}.log"
        self._log = open(self.log_path, "wb")
        env = {
            **os.environ,
            "NP_PORT": str(port),
            "NP_DATA": str(data_dir),
            "NP_TOKEN": TOKEN,
            "PYTHONPATH": os.pathsep.join(
                [str(TESTS_DIR.parent / "src"), os.environ.get("PYTHONPATH", "")]
            ),
        }
        flags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
        self.proc = subprocess.Popen(
            [sys.executable, str(SERVER)], env=env, stdout=self._log, stderr=self._log,
            creationflags=flags,
        )

    def request(self, method: str, path: str, key: str | None = None):
        headers = {"X-NetPulse-Token": TOKEN}
        if key:
            headers["Idempotency-Key"] = key
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", method=method, headers=headers,
            data=b"" if method == "POST" else None,
        )
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read() or b"null")
        except urllib.error.HTTPError as err:
            return err.code, json.loads(err.read() or b"null")

    def wait_ready(self, timeout: float = 20.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise AssertionError(f"server exited early:\n{self.logs()}")
            try:
                if self.request("GET", "/api/openapi.json")[0] == 200:
                    return
            except OSError:
                time.sleep(0.1)
        raise AssertionError(f"server not ready:\n{self.logs()}")

    def stop_gracefully(self) -> None:
        if sys.platform == "win32":
            self.proc.send_signal(signal.CTRL_BREAK_EVENT)
        else:
            self.proc.send_signal(signal.SIGTERM)

    def kill(self) -> None:
        self.proc.kill()
        self.proc.wait(10)

    def logs(self) -> str:
        self._log.flush()
        return self.log_path.read_text(errors="replace")

    def log_events(self) -> list[dict]:
        events = []
        for line in self.logs().splitlines():
            try:
                events.append(json.loads(line))
            except ValueError:
                continue
        return events

    def close(self) -> None:
        if self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(10)
        self._log.close()


class Gate7Tests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.data_dir = Path(self._tmp.name)
        self.servers: list[ServerProcess] = []
        self.addCleanup(lambda: [s.close() for s in self.servers])

    def start(self, label: str) -> ServerProcess:
        server = ServerProcess(self.data_dir, free_port(), label)
        self.servers.append(server)
        server.wait_ready()
        return server

    def assert_stable_replay(self, server, key, expected_reason):
        replies = [server.request("POST", "/api/speedtest/run", key) for _ in range(3)]
        for status, body in replies:
            self.assertEqual(status, 200, server.logs())
            self.assertEqual((body["status"], body["reason"]), ("FAILED", expected_reason))
        self.assertEqual(replies[0], replies[1])
        self.assertEqual(replies[1], replies[2])
        return replies[0][1]

    def test_gate7_graceful_stop_with_job_websocket_and_child(self):
        server = self.start("one")
        status, started = server.request("POST", "/api/speedtest/run", K1)
        self.assertEqual(status, 202)
        status, child = server.request("POST", "/api/test/spawn-child")
        self.assertEqual(status, 200)
        self.assertTrue(process_alive(child["pid"]))

        with connect(f"ws://127.0.0.1:{server.port}/ws/probe?token={TOKEN}", open_timeout=5) as ws:
            status, _ = server.request("POST", "/api/test/hold-write")
            self.assertEqual(status, 200)
            began = time.monotonic()
            server.stop_gracefully()
            frame = json.loads(ws.recv(timeout=10))
            self.assertEqual(frame["type"], "SERVER_SHUTDOWN")
            self.assertRegex(frame["ts_utc"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")
            with self.assertRaises(ConnectionClosed) as closed:
                ws.recv(timeout=10)
            self.assertEqual(closed.exception.rcvd.code, 1001)
        exit_code = server.proc.wait(15)
        elapsed = time.monotonic() - began

        self.assertEqual(exit_code, 0, server.logs())
        self.assertNotIn(TOKEN, server.logs())
        self.assertLess(elapsed, 10.0, "shutdown must finish within 10 seconds")
        time.sleep(0.3)
        self.assertFalse(process_alive(child["pid"]), "owned child must be reaped")
        finished = [e for e in server.log_events() if e.get("event") == "shutdown_finished"]
        self.assertEqual(len(finished), 1, server.logs())
        self.assertTrue(finished[0]["clean"], finished[0])
        self.assertLess(finished[0]["duration_seconds"], 10.0)

        restarted = self.start("two")
        with contextlib.closing(sqlite3.connect(self.data_dir / "netpulse.db")) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM shutdown_test_write").fetchone()[0], 1)
        body = self.assert_stable_replay(restarted, K1, "DAEMON_SHUTDOWN")
        self.assertEqual(body["run_id"], started["run_id"])
        self.assertEqual(body["trace_id"], started["trace_id"])
        status, _ = restarted.request("POST", "/api/speedtest/run", K2)
        self.assertEqual(status, 202, "no stale RUNNING job may block the slot")
        restarted.stop_gracefully()
        self.assertEqual(restarted.proc.wait(15), 0, restarted.logs())

    def test_gate7_forced_termination_recovers_without_duplicate_jobs(self):
        server = self.start("one")
        status, started = server.request("POST", "/api/speedtest/run", K1)
        self.assertEqual(status, 202)
        with connect(f"ws://127.0.0.1:{server.port}/ws/probe?token={TOKEN}", open_timeout=5) as ws:
            status, _ = server.request("POST", "/api/test/hold-write")
            self.assertEqual(status, 200)
            server.kill()
            with self.assertRaises(ConnectionClosed):
                ws.recv(timeout=10)
        self.assertTrue((self.data_dir / "netpulse.db").exists())

        restarted = self.start("two")
        with contextlib.closing(sqlite3.connect(self.data_dir / "netpulse.db")) as conn:
            self.assertEqual(conn.execute("PRAGMA integrity_check").fetchone()[0], "ok")
            self.assertEqual(conn.execute(
                "SELECT COUNT(*) FROM sqlite_master WHERE name = 'shutdown_test_write'"
            ).fetchone()[0], 0)
        reconciled = [e for e in restarted.log_events() if e.get("event") == "job_reconciled"]
        self.assertEqual([e["run_id"] for e in reconciled], [started["run_id"]])
        body = self.assert_stable_replay(restarted, K1, "DAEMON_RESTARTED")
        self.assertEqual(body["run_id"], started["run_id"])
        status, _ = restarted.request("POST", "/api/speedtest/run", K2)
        self.assertEqual(status, 202)
        restarted.stop_gracefully()
        self.assertEqual(restarted.proc.wait(15), 0, restarted.logs())

    def test_slow_inflight_request_is_cancelled_and_exit_is_nonzero(self):
        server = self.start("slow")
        def request():
            try:
                server.request("GET", "/api/test/slow")
            except (OSError, TimeoutError):
                pass

        thread = threading.Thread(target=request)
        thread.start()
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if any(event.get("event") == "slow_started" for event in server.log_events()):
                break
            time.sleep(0.05)
        else:
            self.fail("slow request did not reach the server")
        began = time.monotonic()
        server.stop_gracefully()
        exit_code = server.proc.wait(16)
        thread.join(6)
        self.assertNotEqual(exit_code, 0, server.logs())
        self.assertLess(time.monotonic() - began, 14)
        self.assertTrue(
            any(
                event.get("event") in {"shutdown_incomplete", "forced_exit"}
                for event in server.log_events()
            ),
            server.logs(),
        )

    def test_task_ignoring_cancellation_cannot_hang_process_exit(self):
        server = self.start("stubborn")
        status, _ = server.request("POST", "/api/test/stubborn")
        self.assertEqual(status, 200)
        began = time.monotonic()
        server.stop_gracefully()
        self.assertNotEqual(server.proc.wait(13), 0, server.logs())
        self.assertLess(time.monotonic() - began, 12)


if __name__ == "__main__":
    unittest.main()
