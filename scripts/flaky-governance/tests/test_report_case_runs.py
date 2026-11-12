# Copyright 2026 PingCAP, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import contextlib
import dataclasses
import io
import json
import os
import pathlib
import sys
import unittest
import urllib.error
import zipfile
from unittest.mock import Mock, patch

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from github_client import GitHubClient, GitHubError
from junit import ArtifactError
from model import Artifact, ArtifactPage, PullRequest, WorkflowRun
import report_case_runs as reporter


REPOSITORY = "tidbcloud/cloud-storage-engine"
ENDPOINT = "https://collector.example/events"
AUTHORIZATION = "Basic test-credential"
CASES = {"pkg::tests": {"new_flaky": [{"name": "recovers", "reason": "flaky"}]}}
FIXTURES = pathlib.Path(__file__).parent / "fixtures"


def archive(fixture="nextest_flaky.xml", xml=None):
    data = io.BytesIO()
    with zipfile.ZipFile(data, "w") as output:
        output.writestr("junit.xml", xml if xml is not None else (FIXTURES / fixture).read_bytes())
    return data.getvalue()


def client(attempt=1, conclusion="success", **changes):
    run = WorkflowRun(
        id=42, status="completed", run_attempt=attempt, event="pull_request",
        head_branch="feature/not-the-target", pull_requests=(PullRequest("release-nextgen-202609"),),
        updated_at="2026-11-12T01:00:00Z", run_started_at="2026-11-12T00:00:00Z",
        html_url="https://github.com/%s/actions/runs/42" % REPOSITORY,
        name="Unit test", path=".github/workflows/unit-test.yml",
    )
    result = Mock(spec=GitHubClient)
    result.run_attempt.return_value = dataclasses.replace(run, **changes), conclusion
    result.artifacts.return_value = ArtifactPage(1, (Artifact(7, "unit-test-junit-attempt-%d" % attempt, False),))
    result.download_artifact.return_value = archive()
    return result


class CollectCaseRunsTest(unittest.TestCase):
    def test_recovered_nextest_failure_uses_target_branch_and_receiver_contract(self):
        github = client()
        branch, cases = reporter.collect_case_runs(github, 42, 1)
        self.assertEqual("release-nextgen-202609", branch)
        self.assertEqual(CASES, cases)
        github.run_attempt.assert_called_once_with(42, 1)
        github.download_artifact.assert_called_once_with(7)

    def test_clean_and_persistent_failures_are_not_flaky(self):
        for fixture in ("pass.xml", "nextest_failed.xml", "failure.xml"):
            with self.subTest(fixture=fixture):
                github = client()
                github.download_artifact.return_value = archive(fixture)
                self.assertEqual({}, reporter.collect_case_runs(github, 42, 1)[1])

    def test_integration_artifact_and_dispatch_branch(self):
        github = client(path=".github/workflows/integrations.yml", event="workflow_dispatch", head_branch="cloud-engine", pull_requests=())
        github.artifacts.return_value = ArtifactPage(1, (Artifact(8, "integration-test-junit-attempt-1", False),))
        self.assertEqual(("cloud-engine", CASES), reporter.collect_case_runs(github, 42, 1))
        github.download_artifact.assert_called_once_with(8)

    def test_only_requested_attempt_is_read(self):
        github = client(attempt=2)
        github.artifacts.return_value = ArtifactPage(2, (
            Artifact(6, "unit-test-junit-attempt-1", False),
            Artifact(7, "unit-test-junit-attempt-2", False),
        ))
        github.download_artifact.return_value = archive("pass.xml")
        self.assertEqual({}, reporter.collect_case_runs(github, 42, 2)[1])
        github.download_artifact.assert_called_once_with(7)

    def test_invalid_workflow_metadata_is_rejected(self):
        for changes in ({"id": 43}, {"run_attempt": 2}, {"status": "in_progress"}, {"path": ".github/workflows/ci.yml"}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                reporter.collect_case_runs(client(**changes), 42, 1)

    def test_missing_target_branch_is_not_replaced_with_source_branch(self):
        with self.assertRaises(reporter.TransientBranchError):
            reporter.collect_case_runs(client(pull_requests=()), 42, 1)

    def test_no_artifact_before_test_execution_is_skipped(self):
        for conclusion in ("failure", "cancelled"):
            with self.subTest(conclusion=conclusion):
                github = client(conclusion=conclusion)
                github.artifacts.return_value = ArtifactPage(0, ())
                with contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual({}, reporter.collect_case_runs(github, 42, 1)[1])
                github.download_artifact.assert_not_called()

    def test_success_without_requested_artifact_fails(self):
        for artifacts in ((), (Artifact(7, "unit-test-junit-attempt-2", False),)):
            with self.subTest(artifacts=artifacts):
                github = client()
                github.artifacts.return_value = ArtifactPage(len(artifacts), artifacts)
                with self.assertRaisesRegex(ArtifactError, "successful attempt.*JUnit artifact"):
                    reporter.collect_case_runs(github, 42, 1)
                github.download_artifact.assert_not_called()

    def test_expired_or_ambiguous_artifacts_fail(self):
        for artifacts in ((Artifact(7, "unit-test-junit-attempt-1", True),),
                          (Artifact(7, "unit-test-junit-attempt-1", False), Artifact(8, "unit-test-junit-attempt-1", False))):
            with self.subTest(artifacts=artifacts), self.assertRaises(ArtifactError):
                github = client()
                github.artifacts.return_value = ArtifactPage(len(artifacts), artifacts)
                reporter.collect_case_runs(github, 42, 1)

    def test_untrusted_xml_is_only_parsed_and_rejected_when_ambiguous(self):
        for fixture in ("duplicate.xml",):
            with self.subTest(fixture=fixture), self.assertRaises(ArtifactError):
                github = client()
                github.download_artifact.return_value = archive(fixture)
                reporter.collect_case_runs(github, 42, 1)

    def test_multiple_suites_are_kept_separate_and_flaky_failure_with_failure_recovers(self):
        github = client()
        github.download_artifact.return_value = archive(xml=b'<testsuite><testcase classname="a" name="same"><failure/><flakyFailure/></testcase><testcase classname="b" name="same"><flakyError/></testcase></testsuite>')
        cases = reporter.collect_case_runs(github, 42, 1)[1]
        self.assertEqual({name: {"new_flaky": [{"name": "same", "reason": "flaky"}]} for name in ("a", "b")}, cases)


class SendCaseRunsTest(unittest.TestCase):
    def test_authenticated_cloudevent_headers_and_payload(self):
        opener = Mock()
        opener.open.return_value.__enter__ = Mock(return_value=Mock(status=202))
        opener.open.return_value.__exit__ = Mock(return_value=False)
        with patch.object(reporter.urllib.request, "build_opener", return_value=opener), contextlib.redirect_stdout(io.StringIO()):
            reporter.send_case_runs(ENDPOINT, AUTHORIZATION, REPOSITORY, 42, 2, "cloud-engine", CASES)
        request = opener.open.call_args.args[0]
        headers = {key.lower(): value for key, value in request.header_items()}
        self.assertEqual("POST", request.method)
        self.assertEqual(ENDPOINT, request.full_url)
        self.assertEqual(CASES, json.loads(request.data))
        self.assertEqual("1.0", headers["ce-specversion"])
        self.assertEqual("test-case-run-report", headers["ce-type"])
        self.assertEqual(REPOSITORY, headers["ce-repo"])
        self.assertEqual("cloud-engine", headers["ce-branch"])
        self.assertEqual("https://github.com/%s/actions/runs/42/attempts/2" % REPOSITORY, headers["ce-buildurl"])
        self.assertEqual(AUTHORIZATION, headers["authorization"])
        self.assertEqual(15, opener.open.call_args.kwargs["timeout"])
        opener.open.assert_called_once()

    def test_event_id_is_stable_for_the_same_attempt_and_distinct_across_attempts(self):
        with patch.object(reporter.urllib.request, "build_opener") as build, contextlib.redirect_stdout(io.StringIO()):
            build.return_value.open.return_value.__enter__.return_value.status = 202
            for attempt in (2, 2, 3):
                reporter.send_case_runs(ENDPOINT, AUTHORIZATION, REPOSITORY, 42, attempt, "cloud-engine", CASES)
        event_ids = [call.args[0].get_header("Ce-id") for call in build.return_value.open.call_args_list]
        self.assertTrue(event_ids[0])
        self.assertEqual(event_ids[0], event_ids[1])
        self.assertNotEqual(event_ids[0], event_ids[2])

    def test_empty_cases_do_not_post(self):
        with patch.object(reporter.urllib.request, "build_opener") as opener:
            reporter.send_case_runs(ENDPOINT, AUTHORIZATION, REPOSITORY, 42, 1, "cloud-engine", {})
        opener.assert_not_called()

    def test_credentials_are_not_sent_to_http_or_embedded_urls(self):
        for endpoint in ("http://collector.example/events", "https:///events", "https://user:pass@collector.example/events", ENDPOINT + "#fragment"):
            with self.subTest(endpoint=endpoint), self.assertRaises(ValueError):
                reporter.send_case_runs(endpoint, AUTHORIZATION, REPOSITORY, 42, 1, "cloud-engine", CASES)
        for authorization in ("", "Basic bad\r\nInjected: value"):
            with self.subTest(authorization=authorization), self.assertRaises(ValueError):
                reporter.send_case_runs(ENDPOINT, authorization, REPOSITORY, 42, 1, "cloud-engine", CASES)

    def test_redirects_are_not_followed(self):
        self.assertIsNone(reporter.NoRedirect().redirect_request(None, None, 302, "redirect", {}, "https://elsewhere.example"))

    def test_network_errors_do_not_retry_append_only_receiver(self):
        for error in (urllib.error.URLError("connection lost"), urllib.error.HTTPError(ENDPOINT, 500, "failed", {}, None)):
            with self.subTest(error=error), patch.object(reporter.urllib.request, "build_opener") as build:
                build.return_value.open.side_effect = error
                with self.assertRaises(urllib.error.URLError):
                    reporter.send_case_runs(ENDPOINT, AUTHORIZATION, REPOSITORY, 42, 1, "cloud-engine", CASES)
                build.return_value.open.assert_called_once()

    def test_non_success_response_is_rejected(self):
        response = Mock(status=300)
        with patch.object(reporter.urllib.request, "build_opener") as build, self.assertRaisesRegex(reporter.ReportingError, "HTTP 300"):
            build.return_value.open.return_value.__enter__ = Mock(return_value=response)
            build.return_value.open.return_value.__exit__ = Mock(return_value=False)
            reporter.send_case_runs(ENDPOINT, AUTHORIZATION, REPOSITORY, 42, 1, "cloud-engine", CASES)


class MainTest(unittest.TestCase):
    def test_complete_collection_to_event_without_database_or_issue_access(self):
        environment = {"GITHUB_REPOSITORY": REPOSITORY, "TEST_CASE_RUN_REPORT_URL": ENDPOINT, "TEST_CASE_RUN_REPORT_AUTHORIZATION": AUTHORIZATION}
        with patch.dict(os.environ, environment, clear=True), patch.object(reporter, "GitHubClient", return_value=client()), patch.object(reporter, "send_case_runs") as send:
            self.assertEqual(0, reporter.main(["--run-id", "42", "--run-attempt", "1"]))
        send.assert_called_once_with(ENDPOINT, AUTHORIZATION, REPOSITORY, 42, 1, "release-nextgen-202609", CASES)

    def test_no_artifact_main_skips_failed_attempt_but_rejects_success_without_post(self):
        environment = {"GITHUB_REPOSITORY": REPOSITORY, "TEST_CASE_RUN_REPORT_URL": ENDPOINT, "TEST_CASE_RUN_REPORT_AUTHORIZATION": AUTHORIZATION}
        for conclusion, expected in (("failure", 0), ("cancelled", 0), ("success", 1)):
            github = client(conclusion=conclusion)
            github.artifacts.return_value = ArtifactPage(0, ())
            with self.subTest(conclusion=conclusion), patch.dict(os.environ, environment, clear=True), patch.object(reporter, "GitHubClient", return_value=github), patch.object(reporter.urllib.request, "build_opener") as build, contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(expected, reporter.main(["--run-id", "42", "--run-attempt", "1"]))
            build.assert_not_called()
            github.download_artifact.assert_not_called()

    def test_invalid_configuration_and_input_fail_without_secret_logging(self):
        valid = {"GITHUB_REPOSITORY": REPOSITORY, "TEST_CASE_RUN_REPORT_URL": ENDPOINT, "TEST_CASE_RUN_REPORT_AUTHORIZATION": AUTHORIZATION}
        for missing in valid:
            environment = {key: value for key, value in valid.items() if key != missing}
            with self.subTest(missing=missing), patch.dict(os.environ, environment, clear=True), contextlib.redirect_stderr(io.StringIO()) as errors:
                self.assertEqual(1, reporter.main(["--run-id", "42", "--run-attempt", "1"]))
                self.assertIn(missing + " is required", errors.getvalue())
                self.assertNotIn(AUTHORIZATION, errors.getvalue())
                self.assertNotIn(ENDPOINT, errors.getvalue())
        for run_id, attempt in (("0", "1"), ("42", "0")):
            with self.subTest(run_id=run_id, attempt=attempt), contextlib.redirect_stderr(io.StringIO()) as errors:
                self.assertEqual(1, reporter.main(["--run-id", run_id, "--run-attempt", attempt]))
                self.assertIn("run ID and attempt must be positive", errors.getvalue())

    def test_operational_error_is_reported_without_endpoint_or_credentials(self):
        environment = {"GITHUB_REPOSITORY": REPOSITORY, "TEST_CASE_RUN_REPORT_URL": ENDPOINT, "TEST_CASE_RUN_REPORT_AUTHORIZATION": AUTHORIZATION}
        for error in (GitHubError("unavailable"), reporter.TransientBranchError("missing base"), urllib.error.URLError(ENDPOINT + AUTHORIZATION)):
            with self.subTest(error=error), patch.dict(os.environ, environment, clear=True), patch.object(reporter, "collect_case_runs", side_effect=error), patch.object(reporter.time, "sleep"), contextlib.redirect_stderr(io.StringIO()) as errors:
                self.assertEqual(1, reporter.main(["--run-id", "42", "--run-attempt", "1"]))
                self.assertNotIn(AUTHORIZATION, errors.getvalue())
                self.assertNotIn(ENDPOINT, errors.getvalue())
                if isinstance(error, reporter.TransientBranchError):
                    self.assertIn("no associated base branch", errors.getvalue())
                    self.assertIn("not recovered automatically", errors.getvalue())

    def test_github_read_failures_retry_before_a_single_post(self):
        environment = {"GITHUB_REPOSITORY": REPOSITORY, "TEST_CASE_RUN_REPORT_URL": ENDPOINT, "TEST_CASE_RUN_REPORT_AUTHORIZATION": AUTHORIZATION}
        for phase in ("run_attempt", "artifacts", "download_artifact"):
            github = client()
            read = getattr(github, phase)
            read.side_effect = [GitHubError("temporarily unavailable"), read.return_value]
            with self.subTest(phase=phase), patch.dict(os.environ, environment, clear=True), patch.object(reporter, "GitHubClient", return_value=github), patch.object(reporter.time, "sleep") as sleep, patch.object(reporter.urllib.request, "build_opener") as build, contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                build.return_value.open.return_value.__enter__.return_value.status = 202
                self.assertEqual(0, reporter.main(["--run-id", "42", "--run-attempt", "1"]))
            self.assertEqual(2, read.call_count)
            sleep.assert_called_once_with(1)
            build.return_value.open.assert_called_once()

    def test_github_read_retries_are_bounded_and_never_post_on_exhaustion(self):
        environment = {"GITHUB_REPOSITORY": REPOSITORY, "TEST_CASE_RUN_REPORT_URL": ENDPOINT, "TEST_CASE_RUN_REPORT_AUTHORIZATION": AUTHORIZATION}
        with patch.dict(os.environ, environment, clear=True), patch.object(reporter, "collect_case_runs", side_effect=GitHubError("unavailable")) as collect, patch.object(reporter.time, "sleep") as sleep, patch.object(reporter, "send_case_runs") as send, contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(1, reporter.main(["--run-id", "42", "--run-attempt", "1"]))
        self.assertEqual(3, collect.call_count)
        self.assertEqual([1, 2], [call.args[0] for call in sleep.call_args_list])
        send.assert_not_called()

    def test_collector_http_status_is_logged_without_url_or_secret_and_never_retried(self):
        environment = {"GITHUB_REPOSITORY": REPOSITORY, "TEST_CASE_RUN_REPORT_URL": ENDPOINT, "TEST_CASE_RUN_REPORT_AUTHORIZATION": AUTHORIZATION}
        for status in (401, 415, 500):
            error = urllib.error.HTTPError(ENDPOINT, status, AUTHORIZATION, {}, None)
            with self.subTest(status=status), patch.dict(os.environ, environment, clear=True), patch.object(reporter, "collect_case_runs", return_value=("cloud-engine", CASES)) as collect, patch.object(reporter, "send_case_runs", side_effect=error) as send, patch.object(reporter.time, "sleep") as sleep, contextlib.redirect_stderr(io.StringIO()) as errors:
                self.assertEqual(1, reporter.main(["--run-id", "42", "--run-attempt", "1"]))
            self.assertIn("collector returned HTTP %d" % status, errors.getvalue())
            self.assertNotIn(ENDPOINT, errors.getvalue())
            self.assertNotIn(AUTHORIZATION, errors.getvalue())
            collect.assert_called_once()
            send.assert_called_once()
            sleep.assert_not_called()

    def test_github_client_pins_attempt_in_api_path_and_keeps_conclusion(self):
        github = GitHubClient(REPOSITORY)
        for conclusion in ("success", "failure", "cancelled", None):
            with self.subTest(conclusion=conclusion), patch.object(github, "_call_json", return_value={"conclusion": conclusion}) as call, patch("github_client._workflow_run", return_value="parsed"):
                self.assertEqual(("parsed", conclusion), github.run_attempt(42, 2))
            call.assert_called_once_with("repos/%s/actions/runs/42/attempts/2" % REPOSITORY)


if __name__ == "__main__":
    unittest.main()
