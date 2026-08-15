from __future__ import annotations

import base64
import io
import json
import os
import pathlib
import queue
import stat
import subprocess
import sys
import tempfile
import threading
import unittest
import zipfile
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Dict, Generator, final

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from model import JsonValue, decode_json


REQUESTS: queue.Queue[bytes] = queue.Queue()
RESPONSE_CODES: queue.Queue[int] = queue.Queue()


@final
class FeishuHandler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        length = int(self.headers["Content-Length"])
        REQUESTS.put(self.rfile.read(length))
        code = RESPONSE_CODES.get_nowait() if not RESPONSE_CODES.empty() else 0
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        _ = self.wfile.write(json.dumps({"code": code, "msg": "success" if code == 0 else "failed"}).encode("utf-8"))

@contextmanager
def feishu_server() -> Generator[str, None, None]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), FeishuHandler)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        yield "http://127.0.0.1:%d/hook" % server.server_port
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


def report_text(payload: bytes) -> str:
    decoded = decode_json(payload.decode("utf-8"))
    if not isinstance(decoded, dict):
        raise AssertionError("Feishu payload is not an object")
    content = decoded.get("content")
    if not isinstance(content, dict):
        raise AssertionError("Feishu content is not an object")
    text = content.get("text")
    if not isinstance(text, str):
        raise AssertionError("Feishu text is not a string")
    return text


def artifact_zip(xml: bytes) -> str:
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w") as archive:
        archive.writestr("junit.xml", xml)
    return base64.b64encode(output.getvalue()).decode("ascii")


def base_scenario() -> Dict[str, JsonValue]:
    xml = b'<testsuite><testcase classname="pkg::tests" name="case"><flakyFailure /></testcase></testsuite>'
    return {
        "repository": "owner/repo",
        "runs": [{
            "id": 7,
            "status": "completed",
            "run_attempt": 1,
            "event": "pull_request",
            "head_branch": "feature/do-not-use",
            "pull_requests": [{"base": {"ref": "main"}, "head": {"ref": "feature/do-not-use"}}],
            "updated_at": "2026-08-02T00:00:00Z",
            "created_at": "2026-08-01T00:00:00Z",
            "run_started_at": "2026-08-02T00:00:00Z",
            "html_url": "https://github.com/owner/repo/actions/runs/7",
            "name": "Unit Test",
            "path": ".github/workflows/unit-test.yml",
        }],
        "artifacts": [{"id": 11, "run_id": 7, "name": "unit-test-junit-attempt-1", "expired": False}],
        "artifact_zips": {"11": artifact_zip(xml)},
        "issues": [],
        "auth_ok": True,
        "fail_first_comment": False,
        "fail_first_reopen": False,
        "cap_first_query": False,
    }


def clear_requests() -> None:
    while not REQUESTS.empty():
        _ = REQUESTS.get_nowait()
    while not RESPONSE_CODES.empty():
        _ = RESPONSE_CODES.get_nowait()


@final
class FeishuTest(unittest.TestCase):
    def test_report_lists_every_governance_action(self):
        clear_requests()
        import feishu

        entries = [
            feishu.ReportEntry("create_case", "create"),
            feishu.ReportEntry("duplicate_case", "noop"),
            feishu.ReportEntry("reopen_case", "reopen"),
            feishu.ReportEntry("update_case", "comment"),
            feishu.ReportEntry("conflict_case", "conflict"),
        ]

        text = feishu.render_report(entries)

        self.assertIn("Flaky found: 5", text)
        self.assertIn("- create_case: create issue", text)
        self.assertIn("- duplicate_case: no action (duplicated)", text)
        self.assertIn("- reopen_case: reopen issue", text)
        self.assertIn("- update_case: comment issue", text)
        self.assertIn("- conflict_case: no action (conflict)", text)

    def test_plaintext_non_loopback_webhook_is_rejected(self):
        import feishu

        with self.assertRaises(feishu.FeishuError):
            feishu.send_report("http://open.feishu.cn/hook", [feishu.ReportEntry("case", "create")])

    def test_live_run_posts_report_to_configured_webhook(self):
        clear_requests()
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        directory = pathlib.Path(temporary.name)
        fake = ROOT / "tests" / "fixtures" / "gh"
        fake.chmod(fake.stat().st_mode | stat.S_IXUSR)
        _ = (directory / "scenario.json").write_text(json.dumps(base_scenario()), encoding="utf-8")
        env = os.environ.copy()
        env.update({
            "PATH": str(fake.parent) + os.pathsep + env["PATH"],
            "FAKE_GH_DIR": str(directory),
            "GITHUB_REPOSITORY": "owner/repo",
            "FLAKY_GOVERNANCE_LABELS": "flaky-test",
            "FLAKY_GOVERNANCE_STATE_DIR": str(directory / "state"),
            "FLAKY_GOVERNANCE_NOW": "2026-08-03T00:00:00Z",
        })

        with feishu_server() as webhook_url:
            env["FLAKY_GOVERNANCE_FEISHU_WEBHOOK_URL"] = webhook_url
            process = subprocess.run(
                [sys.executable, str(ROOT / "flaky_governance.py"), "--run-id", "7"],
                cwd=directory,
                env=env,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                check=False,
            )

        self.assertEqual(0, process.returncode, process.stderr)
        text = report_text(REQUESTS.get_nowait())
        self.assertIn("Flaky found: 1", text)
        self.assertIn("- case: create issue", text)
        self.assertTrue(REQUESTS.empty())

    def test_dry_run_does_not_post_report(self):
        clear_requests()
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        directory = pathlib.Path(temporary.name)
        fake = ROOT / "tests" / "fixtures" / "gh"
        fake.chmod(fake.stat().st_mode | stat.S_IXUSR)
        _ = (directory / "scenario.json").write_text(json.dumps(base_scenario()), encoding="utf-8")
        env = os.environ.copy()
        env.update({
            "PATH": str(fake.parent) + os.pathsep + env["PATH"],
            "FAKE_GH_DIR": str(directory),
            "GITHUB_REPOSITORY": "owner/repo",
            "FLAKY_GOVERNANCE_LABELS": "flaky-test",
            "FLAKY_GOVERNANCE_STATE_DIR": str(directory / "state"),
            "FLAKY_GOVERNANCE_NOW": "2026-08-03T00:00:00Z",
        })

        with feishu_server() as webhook_url:
            env["FLAKY_GOVERNANCE_FEISHU_WEBHOOK_URL"] = webhook_url
            process = subprocess.run(
                [sys.executable, str(ROOT / "flaky_governance.py"), "--run-id", "7", "--dry-run"],
                cwd=directory, env=env, text=True, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, check=False,
            )

        self.assertEqual(0, process.returncode, process.stderr)
        self.assertTrue(REQUESTS.empty())

    def test_oversized_report_is_split_without_omitting_cases(self):
        clear_requests()
        import feishu

        entries = [feishu.ReportEntry("case_%03d_%s" % (index, "x" * 500), "create") for index in range(100)]

        with feishu_server() as webhook_url:
            feishu.send_report(webhook_url, entries)

        payloads = [report_text(REQUESTS.get_nowait()) for _ in range(REQUESTS.qsize())]
        self.assertGreater(len(payloads), 1)
        self.assertTrue(all("Flaky found: 100" in text for text in payloads))
        for index in range(100):
            self.assertEqual(1, sum(("case_%03d_" % index) in text for text in payloads))

    def test_failed_delivery_replays_original_action(self):
        clear_requests()
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        directory = pathlib.Path(temporary.name)
        fake = ROOT / "tests" / "fixtures" / "gh"
        fake.chmod(fake.stat().st_mode | stat.S_IXUSR)
        _ = (directory / "scenario.json").write_text(json.dumps(base_scenario()), encoding="utf-8")
        env = os.environ.copy()
        env.update({
            "PATH": str(fake.parent) + os.pathsep + env["PATH"],
            "FAKE_GH_DIR": str(directory),
            "GITHUB_REPOSITORY": "owner/repo",
            "FLAKY_GOVERNANCE_LABELS": "flaky-test",
            "FLAKY_GOVERNANCE_STATE_DIR": str(directory / "state"),
            "FLAKY_GOVERNANCE_NOW": "2026-08-03T00:00:00Z",
        })
        RESPONSE_CODES.put(1)

        with feishu_server() as webhook_url:
            env["FLAKY_GOVERNANCE_FEISHU_WEBHOOK_URL"] = webhook_url
            first = subprocess.run(
                [sys.executable, str(ROOT / "flaky_governance.py"), "--run-id", "7"],
                cwd=directory, env=env, text=True, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, check=False,
            )
            second = subprocess.run(
                [sys.executable, str(ROOT / "flaky_governance.py"), "--run-id", "7"],
                cwd=directory, env=env, text=True, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, check=False,
            )

        self.assertEqual(1, first.returncode)
        self.assertEqual(0, second.returncode, second.stderr)
        payloads = [report_text(REQUESTS.get_nowait()) for _ in range(REQUESTS.qsize())]
        self.assertEqual(3, len(payloads))
        self.assertIn("- case: create issue", payloads[0])
        self.assertIn("- case: create issue", payloads[1])
        self.assertIn("- case: no action (duplicated)", payloads[2])

    def test_completed_pending_reopen_is_reported_once(self):
        clear_requests()
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        directory = pathlib.Path(temporary.name)
        fake = ROOT / "tests" / "fixtures" / "gh"
        fake.chmod(fake.stat().st_mode | stat.S_IXUSR)
        scenario = base_scenario()
        scenario["runs"] = []
        scenario["artifacts"] = []
        scenario["artifact_zips"] = {}
        scenario["issues"] = [{
            "number": 4,
            "state": "closed",
            "closed_at": "2026-08-01T00:00:00Z",
            "body": "",
            "labels": [],
            "pull_request": None,
            "comments_data": [],
        }]
        _ = (directory / "scenario.json").write_text(json.dumps(scenario), encoding="utf-8")
        state_dir = directory / "state"
        state_dir.mkdir()
        marker = "a" * 64
        chunk = "Automated reopen: flaky detected after this issue was closed.\n\nEvidence:\n- pending\n\n<!-- flaky-governance-occurrence:v1 %s -->" % marker
        state = {
            "schema_version": 1,
            "successful_scan_started_at": None,
            "pending_recurrences": [{
                "issue_number": 4,
                "previous_closed_at": "2026-08-01T00:00:00Z",
                "fingerprints": [marker],
                "chunks": [chunk],
                "case_name": "pending_case",
            }],
            "rejected_artifacts": [],
        }
        _ = (state_dir / "state.json").write_text(json.dumps(state), encoding="utf-8")
        env = os.environ.copy()
        env.update({
            "PATH": str(fake.parent) + os.pathsep + env["PATH"],
            "FAKE_GH_DIR": str(directory),
            "GITHUB_REPOSITORY": "owner/repo",
            "FLAKY_GOVERNANCE_LABELS": "flaky-test",
            "FLAKY_GOVERNANCE_STATE_DIR": str(state_dir),
            "FLAKY_GOVERNANCE_NOW": "2026-08-03T00:00:00Z",
        })

        with feishu_server() as webhook_url:
            env["FLAKY_GOVERNANCE_FEISHU_WEBHOOK_URL"] = webhook_url
            process = subprocess.run(
                [sys.executable, str(ROOT / "flaky_governance.py"), "--since", "2026-08-01T00:00:00Z"],
                cwd=directory, env=env, text=True, stdout=subprocess.PIPE,
                stderr=subprocess.PIPE, check=False,
            )

        self.assertEqual(0, process.returncode, process.stderr)
        text = report_text(REQUESTS.get_nowait())
        self.assertIn("Flaky found: 1", text)
        self.assertEqual(1, text.count("- pending_case: reopen issue"))
        self.assertTrue(REQUESTS.empty())


if __name__ == "__main__":
    _ = unittest.main()
