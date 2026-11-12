#!/usr/bin/env python3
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

"""Send one completed nextest attempt to the shared problem_case_runs collector."""

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
import urllib.parse
import uuid

from flaky_governance import WORKFLOWS, TransientBranchError, branch_for
from github_client import GitHubClient, GitHubError
from junit import ArtifactError, read_junit_zip


class ReportingError(ValueError):
    """A reporting precondition failure whose message contains no secret values."""


class NoRedirect(urllib.request.HTTPRedirectHandler):
    """Never turn an event POST into a GET or forward it to a different host."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def collect_case_runs(client, run_id, attempt):
    """Read only this attempt's artifact; earlier attempts were already reported."""
    run, conclusion = client.run_attempt(run_id, attempt)
    prefix = dict(WORKFLOWS).get(run.path)
    if run.id != run_id or run.run_attempt != attempt or run.status != "completed" or not prefix:
        raise ReportingError("expected a completed unit/integration workflow attempt")
    branch = branch_for(run)
    name = "%s%d" % (prefix, attempt)
    artifacts = [item for item in client.artifacts(run_id).artifacts if item.name == name]
    if not artifacts:
        if conclusion == "success":
            raise ArtifactError("successful attempt is missing its expected JUnit artifact")
        # A build failure/cancellation can finish before nextest writes a report.
        print("No JUnit artifact for this attempt; no test results to report.")
        return branch, {}
    if len(artifacts) != 1 or artifacts[0].expired:
        raise ArtifactError("expected exactly one non-expired JUnit artifact")
    report = read_junit_zip(client.download_artifact(artifacts[0].id), attempt)
    if report.ambiguous:
        raise ArtifactError("duplicate testcase identities in JUnit artifact")
    cases = {}
    for testcase in report.testcases:
        if testcase.result == "pass" and testcase.flaky_retries:
            cases.setdefault(testcase.classname, {"new_flaky": []})["new_flaky"].append(
                {"name": testcase.name, "reason": "flaky"}
            )
    return branch, cases


def send_case_runs(endpoint, authorization, repository, run_id, attempt, branch, cases):
    """Publish the same CloudEvent contract as TiDB, without database credentials."""
    url = urllib.parse.urlsplit(endpoint)
    if url.scheme != "https" or not url.hostname or url.username or url.password or url.fragment:
        raise ReportingError("TEST_CASE_RUN_REPORT_URL must be HTTPS without embedded credentials or a fragment")
    if not authorization or "\r" in authorization or "\n" in authorization:
        raise ReportingError("TEST_CASE_RUN_REPORT_AUTHORIZATION must be a non-empty HTTP Authorization value")
    if not cases:
        return
    identity = "%s:%d:%d" % (repository, run_id, attempt)
    request = urllib.request.Request(
        endpoint,
        data=json.dumps(cases).encode("utf-8"),
        method="POST",
        headers={
            "Content-Type": "application/json; charset=UTF-8",
            "Authorization": authorization,
            "ce-specversion": "1.0",
            "ce-type": "test-case-run-report",
            "ce-id": str(uuid.uuid5(uuid.NAMESPACE_URL, identity)),
            "ce-source": "https://github.com/%s/actions" % repository,
            "ce-repo": repository,
            "ce-branch": branch,
            "ce-buildurl": "https://github.com/%s/actions/runs/%d/attempts/%d" % (repository, run_id, attempt),
        },
    )
    # The receiver appends rows and does not deduplicate ce-id. Do not retry a
    # POST automatically: a lost HTTP response may already have been accepted.
    with urllib.request.build_opener(NoRedirect()).open(request, timeout=15) as response:
        if not 200 <= response.status < 300:
            raise ReportingError("collector returned HTTP %d" % response.status)
    count = sum(len(suite["new_flaky"]) for suite in cases.values())
    print("Reported %d flaky case(s) for %s branch %s, run %d attempt %d." % (count, repository, branch, run_id, attempt))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True, type=int)
    parser.add_argument("--run-attempt", required=True, type=int)
    args = parser.parse_args(argv)
    try:
        if args.run_id <= 0 or args.run_attempt <= 0:
            raise ReportingError("run ID and attempt must be positive")
        repository = os.environ.get("GITHUB_REPOSITORY", "")
        endpoint = os.environ.get("TEST_CASE_RUN_REPORT_URL", "")
        authorization = os.environ.get("TEST_CASE_RUN_REPORT_AUTHORIZATION", "")
        for name, value in (("GITHUB_REPOSITORY", repository), ("TEST_CASE_RUN_REPORT_URL", endpoint), ("TEST_CASE_RUN_REPORT_AUTHORIZATION", authorization)):
            if not value:
                raise ReportingError("%s is required" % name)
        client = GitHubClient(repository)
        # Only GitHub reads are retried. Keep the append-only POST outside this loop.
        for retry in range(3):
            try:
                branch, cases = collect_case_runs(client, args.run_id, args.run_attempt)
                break
            except GitHubError:
                if retry == 2:
                    raise
                print("GitHub read failed; retrying collection (%d/3)." % (retry + 2), file=sys.stderr)
                time.sleep(retry + 1)
        send_case_runs(endpoint, authorization, repository, args.run_id, args.run_attempt, branch, cases)
        return 0
    except (GitHubError, ArtifactError, ValueError, RuntimeError, OSError, urllib.error.URLError, TransientBranchError) as error:
        # Network exceptions can include URLs or gateway response details. Only
        # log controlled messages and HTTP status codes, never arbitrary text.
        if isinstance(error, ReportingError):
            detail = str(error)
        elif isinstance(error, urllib.error.HTTPError):
            detail = "collector returned HTTP %d" % error.code
        elif isinstance(error, TransientBranchError):
            detail = "GitHub returned no associated base branch for this PR run; this attempt is not recovered automatically"
        elif isinstance(error, ArtifactError):
            detail = "invalid or missing JUnit artifact; check the source attempt's artifact upload"
        else:
            detail = "check artifact metadata and collector configuration"
        print("Unable to report flaky case runs (%s): %s." % (type(error).__name__, detail), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
