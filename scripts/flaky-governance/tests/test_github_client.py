# pyright: reportImplicitRelativeImport=false

import pathlib
import subprocess
import sys
import unittest
from unittest.mock import call, patch

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from github_client import GitHubClient, GitHubError


class GitHubClientTest(unittest.TestCase):
    def test_artifact_download_retries_transient_redirect_transport_error(self):
        command = ["gh", "api", "--hostname", "github.com", "repos/example/repo/actions/artifacts/42/zip"]
        failure = subprocess.CompletedProcess(
            command,
            1,
            b"",
            b'Get "https://productionresultssa4.blob.core.windows.net/actions-results/artifact": unexpected EOF\n',
        )
        success = subprocess.CompletedProcess(command, 0, b"artifact", b"")

        with patch("github_client.subprocess.run", side_effect=[failure, success]) as run, patch("github_client.time.sleep") as sleep:
            result = GitHubClient("example/repo").download_artifact(42)

        self.assertEqual(b"artifact", result)
        self.assertEqual(2, run.call_count)
        sleep.assert_called_once_with(1.0)

    def test_workflow_runs_retries_http2_stream_cancellation(self):
        command = ["gh", "api", "--hostname", "github.com", "repos/example/repo/actions/workflows/42/runs"]
        failure = subprocess.CompletedProcess(
            command,
            1,
            b"",
            b"stream error: stream ID 1; CANCEL; received from peer\n",
        )
        success = subprocess.CompletedProcess(command, 0, b'{"total_count": 0, "workflow_runs": []}', b"")

        with patch("github_client.subprocess.run", side_effect=[failure, success]) as run, patch("github_client.time.sleep") as sleep:
            result = GitHubClient("example/repo").workflow_runs(42, "2026-08-01T00:00:00Z", "2026-08-02T00:00:00Z")

        self.assertEqual(0, result.total_count)
        self.assertEqual(2, run.call_count)
        sleep.assert_called_once_with(1.0)

    def test_workflow_retries_unknown_read_failure(self):
        command = ["gh", "api", "--hostname", "github.com", "repos/example/repo/actions/workflows/unit-test.yml"]
        failure = subprocess.CompletedProcess(command, 1, b"", b"remote connection ended without a response\n")
        success = subprocess.CompletedProcess(command, 0, b'{"id": 0}', b"")

        with patch("github_client.subprocess.run", side_effect=[failure, success]) as run, patch("github_client.time.sleep") as sleep:
            result = GitHubClient("example/repo").workflow("unit-test.yml")

        self.assertEqual(0, result.id)
        self.assertEqual(2, run.call_count)
        sleep.assert_called_once_with(1.0)

    def test_workflow_retries_rate_limit_status(self):
        command = ["gh", "api", "--hostname", "github.com", "repos/example/repo/actions/workflows/unit-test.yml"]
        failure = subprocess.CompletedProcess(command, 1, b"", b"gh: HTTP 429: Too Many Requests\n")
        success = subprocess.CompletedProcess(command, 0, b'{"id": 0}', b"")

        with patch("github_client.subprocess.run", side_effect=[failure, success]) as run, patch("github_client.time.sleep") as sleep:
            result = GitHubClient("example/repo").workflow("unit-test.yml")

        self.assertEqual(0, result.id)
        self.assertEqual(2, run.call_count)
        sleep.assert_called_once_with(1.0)

    def test_workflow_retries_transient_gh_errors_for_hours(self):
        command = ["gh", "api", "--hostname", "github.com", "repos/example/repo/actions/workflows/unit-test.yml"]
        failure = subprocess.CompletedProcess(command, 1, b"", b"gh: Server Error (HTTP 502)\n")
        success = subprocess.CompletedProcess(command, 0, b'{"id": 0}', b"")

        with patch("github_client.subprocess.run", side_effect=[failure] * 239 + [success]) as run, patch("github_client.time.sleep") as sleep:
            result = GitHubClient("example/repo").workflow("unit-test.yml")

        self.assertEqual(0, result.id)
        self.assertEqual(240, run.call_count)
        self.assertEqual([call(1.0), call(2.0), call(4.0), call(8.0), call(16.0), call(32.0)], sleep.call_args_list[:6])
        self.assertEqual([call(60.0)] * 233, sleep.call_args_list[6:])
        self.assertGreaterEqual(sum(item.args[0] for item in sleep.call_args_list), 3 * 60 * 60)

    def test_workflow_stops_after_240_transient_gh_errors(self):
        command = ["gh", "api", "--hostname", "github.com", "repos/example/repo/actions/workflows/unit-test.yml"]
        failure = subprocess.CompletedProcess(command, 1, b"", b"gh: Server Error (HTTP 502)\n")

        with patch("github_client.subprocess.run", return_value=failure) as run, patch("github_client.time.sleep") as sleep:
            with self.assertRaisesRegex(GitHubError, "GitHub API request failed: gh: Server Error"):
                _ = GitHubClient("example/repo").workflow("unit-test.yml")

        self.assertEqual(240, run.call_count)
        self.assertEqual(239, sleep.call_count)

    def test_workflow_does_not_retry_permanent_gh_error(self):
        command = ["gh", "api", "--hostname", "github.com", "repos/example/repo/actions/workflows/unit-test.yml"]
        failure = subprocess.CompletedProcess(command, 1, b"", b"gh: HTTP 404: Not Found\n")

        with patch("github_client.subprocess.run", return_value=failure) as run, patch("github_client.time.sleep") as sleep:
            with self.assertRaisesRegex(GitHubError, "GitHub API request failed: gh: HTTP 404"):
                _ = GitHubClient("example/repo").workflow("unit-test.yml")

        self.assertEqual(1, run.call_count)
        sleep.assert_not_called()

    def test_create_issue_does_not_retry_unknown_failure(self):
        command = ["gh", "api", "--hostname", "github.com", "repos/example/repo/issues"]
        failure = subprocess.CompletedProcess(command, 1, b"", b"remote connection ended without a response\n")

        with patch("github_client.subprocess.run", return_value=failure) as run, patch("github_client.time.sleep") as sleep:
            with self.assertRaisesRegex(GitHubError, "GitHub API request failed"):
                _ = GitHubClient("example/repo").create_issue("title", "body", ())

        self.assertEqual(1, run.call_count)
        sleep.assert_not_called()


if __name__ == "__main__":
    _ = unittest.main()
