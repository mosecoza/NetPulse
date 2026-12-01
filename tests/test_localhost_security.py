import logging
import os
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from starlette.websockets import WebSocketDisconnect

from support import BASE_URL, TOKEN, AppFixture

from netpulse.core.config import LOOPBACK_HOST, Settings
from netpulse.core.security import generate_token, verify_token, write_token_file

AUTH = {"X-NetPulse-Token": TOKEN}


class HostAndOriginTests(unittest.TestCase):
    def setUp(self):
        self.fixture = AppFixture()
        self.addCleanup(self.fixture.close)
        self.client = self.fixture.client()

    def assert_forbidden(self, response):
        self.assertEqual(response.status_code, 403, response.text)
        error = response.json()["error"]
        self.assertEqual(error["code"], "FORBIDDEN_ORIGIN")
        self.assertRegex(error["trace_id"], r"^tr_[0-9A-HJKMNP-TV-Z]{26}$")

    def test_loopback_hosts_are_allowed(self):
        for host in ("127.0.0.1:8080", "localhost:8080", "LOCALHOST:8080"):
            response = self.client.get("/api/probe", headers={**AUTH, "Host": host})
            self.assertEqual(response.status_code, 200, host)

    def test_foreign_or_malformed_hosts_are_rejected(self):
        for host in ("evil.local:8080", "127.0.0.1:9999", "127.0.0.1", "localhost", "[::1]:8080", ""):
            self.assert_forbidden(self.client.get("/api/probe", headers={**AUTH, "Host": host}))

    def test_gate4_post_with_valid_token_and_evil_host_is_rejected(self):
        self.assert_forbidden(
            self.client.post("/api/probe", headers={**AUTH, "Host": "evil.local:8080"})
        )

    def test_gate4_post_with_valid_token_and_evil_origin_is_rejected(self):
        for origin in ("https://evil.example", "null", "http://localhost:8080", "http://127.0.0.1:9999", "http://127.0.0.1:8080/"):
            self.assert_forbidden(self.client.post("/api/probe", headers={**AUTH, "Origin": origin}))

    def test_matching_origin_and_absent_origin_are_allowed(self):
        ok = self.client.post("/api/probe", headers={**AUTH, "Origin": "http://127.0.0.1:8080"})
        self.assertEqual(ok.status_code, 200)
        self.assertEqual(self.client.post("/api/probe", headers=AUTH).status_code, 200)

    def test_duplicate_origin_is_rejected(self):
        response = self.client.post(
            "/api/probe",
            headers=[
                ("X-NetPulse-Token", TOKEN),
                ("Origin", "http://127.0.0.1:8080"),
                ("Origin", "https://evil.example"),
            ],
        )
        self.assert_forbidden(response)

    def test_all_mutating_methods_check_origin(self):
        for method in ("POST", "PUT", "PATCH", "DELETE"):
            response = self.client.request(
                method, "/api/probe", headers={**AUTH, "Origin": "https://evil.example"}
            )
            self.assert_forbidden(response)

    def test_host_is_checked_before_the_token(self):
        response = self.client.get("/api/probe", headers={"Host": "evil.local:8080"})
        self.assert_forbidden(response)


class TokenEnforcementTests(unittest.TestCase):
    def setUp(self):
        self.fixture = AppFixture()
        self.addCleanup(self.fixture.close)
        self.client = self.fixture.client()

    def test_missing_and_wrong_tokens_return_401_envelope(self):
        for headers in ({}, {"X-NetPulse-Token": ""}, {"X-NetPulse-Token": TOKEN + "x"}, {"X-NetPulse-Token": TOKEN[:-1]}):
            response = self.client.get("/api/probe", headers=headers)
            self.assertEqual(response.status_code, 401)
            self.assertEqual(response.json()["error"]["code"], "UNAUTHORIZED")
            self.assertIn("trace_id", response.json()["error"])

    def test_valid_token_is_accepted(self):
        self.assertEqual(self.client.get("/api/probe", headers=AUTH).status_code, 200)

    def test_query_string_token_is_not_accepted_on_rest(self):
        self.assertEqual(self.client.get(f"/api/probe?token={TOKEN}").status_code, 401)

    def test_duplicate_token_headers_are_rejected(self):
        response = self.client.get(
            "/api/probe",
            headers=[("X-NetPulse-Token", TOKEN), ("X-NetPulse-Token", "wrong")],
        )
        self.assertEqual(response.status_code, 401)

    def test_openapi_schema_requires_the_token(self):
        self.assertEqual(self.client.get("/api/openapi.json").status_code, 401)
        self.assertEqual(self.client.get("/api/openapi.json", headers=AUTH).status_code, 200)
        self.assertEqual(self.client.get("/docs").status_code, 404)

    def test_non_api_paths_do_not_need_a_token(self):
        response = self.client.get("/")
        self.assertEqual(response.status_code, 404)
        self.assertEqual(response.json()["error"]["code"], "NOT_FOUND")

    def test_token_is_never_logged(self):
        with self.assertLogs("netpulse", level=logging.DEBUG) as logs:
            self.client.get(f"/api/probe?token={TOKEN}", headers=AUTH)
            self.client.get("/api/probe", headers={"X-NetPulse-Token": "wrong-token-value"})
        joined = "\n".join(logs.output)
        self.assertNotIn(TOKEN, joined)
        self.assertNotIn("wrong-token-value", joined)
        self.assertNotIn("token=", joined)


class WebSocketGuardTests(unittest.TestCase):
    # Starlette's TestClient ignores base_url for the WebSocket Host header.
    HOST = {"Host": "127.0.0.1:8080"}

    def setUp(self):
        self.fixture = AppFixture()
        self.addCleanup(self.fixture.close)
        self.client = self.fixture.client()

    def connect(self, path, headers=None):
        return self.client.websocket_connect(path, headers={**self.HOST, **(headers or {})})

    def assert_rejected(self, path, headers=None):
        with self.assertRaises(WebSocketDisconnect):
            with self.connect(path, headers):
                pass

    def test_valid_token_connects(self):
        with self.connect(f"/ws/probe?token={TOKEN}") as ws:
            self.assertEqual(ws.receive_text(), "hello")

    def test_missing_or_wrong_token_is_rejected(self):
        self.assert_rejected("/ws/probe")
        self.assert_rejected("/ws/probe?token=nope")

    def test_foreign_origin_is_rejected(self):
        self.assert_rejected(f"/ws/probe?token={TOKEN}", {"Origin": "https://evil.example"})

    def test_foreign_host_is_rejected(self):
        self.assert_rejected(f"/ws/probe?token={TOKEN}", {"Host": "evil.local:8080"})

    def test_matching_origin_connects(self):
        with self.connect(f"/ws/probe?token={TOKEN}", {"Origin": "http://127.0.0.1:8080"}) as ws:
            self.assertEqual(ws.receive_text(), "hello")


class TokenStorageTests(unittest.TestCase):
    def test_generated_tokens_are_256_bit_urlsafe_and_unique(self):
        tokens = {generate_token() for _ in range(50)}
        self.assertEqual(len(tokens), 50)
        for token in tokens:
            self.assertEqual(len(token), 43)  # 32 bytes, unpadded base64url
            self.assertRegex(token, r"^[A-Za-z0-9_-]+$")

    def test_verify_token(self):
        self.assertTrue(verify_token("abc", "abc"))
        self.assertFalse(verify_token("abd", "abc"))
        self.assertFalse(verify_token("", "abc"))
        self.assertFalse(verify_token(None, "abc"))
        self.assertFalse(verify_token("é", "abc"))

    def test_token_file_is_private_to_the_current_user(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "nested" / "session.token"
            write_token_file(path, "secret-token")
            self.assertEqual(path.read_text(encoding="ascii"), "secret-token")
            if sys.platform == "win32":
                acl = subprocess.run(["icacls", str(path)], capture_output=True, text=True, check=True).stdout
                for broad in ("Everyone", "BUILTIN\\Users", "Authenticated Users"):
                    self.assertNotIn(broad, acl)
                self.assertNotIn("(I)", acl, "inherited ACEs must be removed")
            else:
                self.assertEqual(stat.S_IMODE(os.stat(path).st_mode), 0o600)

    def test_token_file_is_overwritten_each_boot(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "session.token"
            write_token_file(path, "first-token-value")
            write_token_file(path, "second")
            self.assertEqual(path.read_text(encoding="ascii"), "second")


class SettingsTests(unittest.TestCase):
    def test_binds_to_loopback_only_and_derives_allowed_values(self):
        settings = Settings(port=9090, data_dir=Path("x"))
        self.assertEqual(settings.host, LOOPBACK_HOST)
        self.assertEqual(settings.allowed_hosts, {"127.0.0.1:9090", "localhost:9090"})
        self.assertEqual(settings.allowed_origin, "http://127.0.0.1:9090")

    def test_default_port_matches_spec(self):
        self.assertEqual(Settings(data_dir=Path("x")).port, 8080)
        self.assertEqual(BASE_URL, "http://127.0.0.1:8080")

    def test_invalid_ports_rejected(self):
        for port in (0, -1, 65536):
            with self.assertRaises(ValueError):
                Settings(port=port, data_dir=Path("x"))


if __name__ == "__main__":
    unittest.main()
