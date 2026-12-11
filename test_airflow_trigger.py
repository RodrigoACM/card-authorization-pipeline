from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
from tempfile import TemporaryDirectory
import threading
import unittest
from unittest import mock

from airflow_trigger import (
    AirflowNotifier, DisabledNotifier, dag_run_id_for, notifier_from_env,
)

SHA = "a" * 64


class FakeAirflow:
    """Minimal stand-in for the Airflow token and trigger endpoints."""

    def __init__(self, trigger_status=200):
        self.requests = []
        self.trigger_status = trigger_status
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                fake.requests.append((self.path, dict(self.headers), body))
                if self.path == "/auth/token":
                    ok = body == {"username": "tester", "password": "fixture-password"}
                    self._reply(201 if ok else 401, {"access_token": "token-1"} if ok else {})
                else:
                    self._reply(fake.trigger_status, {"dag_run_id": body.get("dag_run_id")})

            def _reply(self, status, payload):
                data = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()


class AirflowNotifierTest(unittest.TestCase):
    def notifier(self, url, password="fixture-password"):
        return AirflowNotifier(base_url=url, username="tester", password=password, timeout=5)

    def test_triggers_dag_with_batch_identity(self):
        airflow = FakeAirflow()
        self.addCleanup(airflow.close)

        status = self.notifier(airflow.url + "/").notify("authorizations-2026-01-02", "2026-01-02", SHA)

        self.assertEqual(status, "triggered")
        (_, _, login), (path, headers, body) = airflow.requests
        self.assertEqual(login["username"], "tester")
        self.assertEqual(path, "/api/v2/dags/authorization_batch_bronze/dagRuns")
        self.assertEqual(headers["Authorization"], "Bearer token-1")
        self.assertIsNone(body["logical_date"])
        self.assertEqual(body["dag_run_id"], "authorizations-2026-01-02__" + "a" * 16)
        self.assertEqual(body["conf"], {
            "batch_id": "authorizations-2026-01-02",
            "reference_date": "2026-01-02",
            "content_sha256": SHA,
        })

    def test_existing_run_for_same_content_is_not_an_error(self):
        airflow = FakeAirflow(trigger_status=409)
        self.addCleanup(airflow.close)
        status = self.notifier(airflow.url).notify("authorizations-2026-01-02", "2026-01-02", SHA)
        self.assertEqual(status, "already_triggered")

    def test_rejected_login_and_unreachable_airflow_fail_softly(self):
        airflow = FakeAirflow()
        self.addCleanup(airflow.close)
        bad_login = self.notifier(airflow.url, password="wrong")
        self.assertEqual(bad_login.notify("authorizations-2026-01-02", "2026-01-02", SHA), "failed")

        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            closed_port = probe.getsockname()[1]
        unreachable = self.notifier(f"http://127.0.0.1:{closed_port}")
        self.assertEqual(unreachable.notify("authorizations-2026-01-02", "2026-01-02", SHA), "failed")

    def test_run_id_changes_with_content(self):
        self.assertNotEqual(
            dag_run_id_for("authorizations-2026-01-02", "a" * 64),
            dag_run_id_for("authorizations-2026-01-02", "b" * 64),
        )

    def test_trigger_is_disabled_without_airflow_url(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertIsInstance(notifier_from_env(), DisabledNotifier)
        settings = {
            "AIRFLOW_API_URL": "http://127.0.0.1:8080",
            "AIRFLOW_API_USERNAME": "tester",
            "AIRFLOW_API_PASSWORD": "fixture-password",
        }
        with mock.patch.dict(os.environ, settings, clear=True):
            notifier = notifier_from_env()
        self.assertIsInstance(notifier, AirflowNotifier)
        self.assertEqual(notifier.dag_id, "authorization_batch_bronze")

    def test_reads_password_from_airflow_generated_file(self):
        with TemporaryDirectory() as directory:
            password_file = Path(directory) / "passwords.json"
            password_file.write_text(json.dumps({"tester": "fixture-password"}))
            settings = {
                "AIRFLOW_API_URL": "http://127.0.0.1:8080",
                "AIRFLOW_API_USERNAME": "tester",
                "AIRFLOW_API_PASSWORD_FILE": str(password_file),
            }
            with mock.patch.dict(os.environ, settings, clear=True):
                notifier = notifier_from_env()
        self.assertEqual(notifier.password, "fixture-password")


if __name__ == "__main__":
    unittest.main()
