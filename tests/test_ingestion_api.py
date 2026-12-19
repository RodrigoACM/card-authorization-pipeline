from concurrent.futures import ThreadPoolExecutor
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from fastapi.testclient import TestClient

from generator import generate_batch
from ingestion_api import create_app


class RecordingNotifier:
    def __init__(self, status="triggered"):
        self.calls = []
        self.status = status

    def notify(self, batch_id, reference_date, content_sha256):
        self.calls.append((batch_id, reference_date, content_sha256))
        return self.status


class DocsTest(unittest.TestCase):
    def test_docs_use_the_pipeline_favicon(self):
        with TemporaryDirectory() as directory, TestClient(create_app(Path(directory))) as client:
            self.assertIn("/favicon.svg", client.get("/docs").text)
            icon = client.get("/favicon.ico")
            self.assertEqual(icon.headers["content-type"], "image/svg+xml")
            self.assertIn("<svg", icon.text)


class IngestionAPITest(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(TemporaryDirectory())
        self.landing_dir = Path(directory) / "landing"
        self.app = create_app(self.landing_dir)
        self.client = self.enterContext(TestClient(self.app))
        self.batch = generate_batch(date(2026, 1, 2))
        self.file = self.landing_dir / f"{self.batch['batch_id']}.json"

    def test_accepts_batch_and_preserves_original_json(self):
        original = (json.dumps(self.batch, indent=2) + "\n").encode("utf-8")
        response = self.client.post(
            "/batches", content=original, headers={"content-type": "application/json"}
        )

        self.assertEqual(response.status_code, 201)
        self.assertEqual(self.file.read_bytes(), original)
        self.assertEqual(response.json(), {
            "batch_id": self.batch["batch_id"],
            "reference_date": self.batch["reference_date"],
            "row_count": self.batch["row_count"],
            "authorization_count": self.batch["authorization_count"],
            "content_sha256": sha256(original).hexdigest(),
            "status": "landed",
            "pipeline_trigger": "disabled",
        })

    def test_refuses_a_request_for_another_host(self):
        response = self.client.post("/batches", json=self.batch,
                                    headers={"Host": "attacker.example"})
        self.assertEqual(response.status_code, 400)
        self.assertFalse(self.file.exists())

    def test_returns_existing_receipt_without_replacing_original(self):
        first = self.client.post("/batches", json=self.batch)
        retry = self.client.post("/batches", json=self.batch)
        self.assertEqual(first.status_code, 201)
        self.assertEqual(retry.status_code, 200)
        self.assertEqual(retry.json()["status"], "already_landed")
        self.assertEqual(retry.json()["content_sha256"], first.json()["content_sha256"])
        self.assertEqual(list(self.landing_dir.iterdir()), [self.file])

    def test_conflicting_content_does_not_overwrite_batch(self):
        first = self.client.post("/batches", json=self.batch)
        self.assertEqual(first.status_code, 201)
        original = self.file.read_bytes()
        different = self.batch | {"records": [row.copy() for row in self.batch["records"]]}
        different["records"][0]["requested_amount_cents"] += 1
        different["records"][0]["max_requested_amount_cents"] += 1
        response = self.client.post("/batches", json=different)
        self.assertEqual(response.status_code, 409)
        self.assertEqual(self.file.read_bytes(), original)

    def test_rejects_malformed_manifest_and_types_without_writing(self):
        for changes in (
            {"row_count": self.batch["row_count"] - 1},
            {"authorization_count": self.batch["authorization_count"] + 1},
            {"format_version": True},
            {"format_version": 1},
            {"format_version": 3},
            {"batch_id": "authorizations-2026-01-03"},
            {"reference_date": "2026-02-30"},
            {"row_count": str(self.batch["row_count"])},
        ):
            with self.subTest(changes=changes):
                response = self.client.post("/batches", json=self.batch | changes)
                self.assertEqual(response.status_code, 422)
                self.assertFalse(self.landing_dir.exists())

    def test_preserves_operational_and_quality_scenarios_for_downstream_checks(self):
        for day, scenario in enumerate(("low_volume", "zero_amount", "high_declines"), 3):
            with self.subTest(scenario=scenario):
                batch = generate_batch(date(2026, 1, day), scenario=scenario)
                response = self.client.post("/batches", json=batch)
                self.assertEqual(response.status_code, 201)
                file_path = self.landing_dir / f"{batch['batch_id']}.json"
                self.assertEqual(json.loads(file_path.read_bytes()), batch)

    def test_concurrent_identical_requests_publish_only_one_file(self):
        def post():
            with TestClient(self.app) as client:
                return client.post("/batches", json=self.batch).status_code

        with ThreadPoolExecutor(max_workers=2) as pool:
            responses = [pool.submit(post) for _ in range(2)]
            self.assertEqual(sorted(response.result() for response in responses), [200, 201])
        self.assertEqual(list(self.landing_dir.iterdir()), [self.file])


class AirflowTriggerTest(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(TemporaryDirectory())
        self.landing_dir = Path(directory) / "landing"
        self.notifier = RecordingNotifier()
        self.client = self.enterContext(TestClient(create_app(self.landing_dir, self.notifier)))
        self.batch = generate_batch(date(2026, 1, 2))
        self.file = self.landing_dir / f"{self.batch['batch_id']}.json"

    def test_notifies_after_landing_and_again_on_identical_replay(self):
        first = self.client.post("/batches", json=self.batch)
        retry = self.client.post("/batches", json=self.batch)

        digest = first.json()["content_sha256"]
        expected = (self.batch["batch_id"], self.batch["reference_date"], digest)
        self.assertEqual(self.notifier.calls, [expected, expected])
        self.assertEqual(first.json()["pipeline_trigger"], "triggered")
        self.assertEqual(retry.status_code, 200)
        self.assertEqual(sha256(self.file.read_bytes()).hexdigest(), digest)

    def test_does_not_notify_for_rejected_or_conflicting_batches(self):
        self.assertEqual(
            self.client.post("/batches", json=self.batch | {"row_count": 1}).status_code, 422
        )
        self.assertEqual(self.notifier.calls, [])
        self.client.post("/batches", json=self.batch)
        different = self.batch | {"records": [row.copy() for row in self.batch["records"]]}
        different["records"][0]["requested_amount_cents"] += 1
        different["records"][0]["max_requested_amount_cents"] += 1
        self.assertEqual(self.client.post("/batches", json=different).status_code, 409)
        self.assertEqual(len(self.notifier.calls), 1)

    def test_failed_trigger_keeps_the_landed_batch(self):
        self.notifier.status = "failed"
        response = self.client.post("/batches", json=self.batch)
        self.assertEqual(response.status_code, 201)
        self.assertEqual(response.json()["pipeline_trigger"], "failed")
        self.assertTrue(self.file.exists())


if __name__ == "__main__":
    unittest.main()
