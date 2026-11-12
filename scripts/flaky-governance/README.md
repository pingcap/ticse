# Flaky Test Governance

This toolkit discovers recovered test failures in the repository's unit and
integration GitHub Actions JUnit artifacts, then idempotently reconciles one
GitHub issue per target branch and exact nextest testcase identity.

## CI collection into `problem_case_runs`

`.github/workflows/flaky-case-runs.yml` listens for completed **Unit test** and
**Integrations** runs. It explicitly checks out
`refs/heads/${{ github.event.repository.default_branch }}`, reads the completed
run attempt through the GitHub API, and downloads
only that attempt's existing JUnit artifact. It never checks out or executes
code from the triggering PR, and does not create, comment on, or reopen issues.

`report_case_runs.py` reuses the JUnit parser to report tests that recovered
within nextest retries (`flakyFailure` / `flakyError`). Clean, skipped, and
persistently failing tests are not reported as flaky. Failures recovered only
by rerunning a whole workflow are not included in this per-attempt collector.
The manual issue-governance toolkit below retains its existing behavior.

The payload matches TiDB's `test-case-run-report` CloudEvent contract:
`classname` becomes the suite, the exact testcase name becomes the case, and
`new_flaky` entries carry reason `flaky`. The shared `cloudevents-server`
consumer writes these entries to `problem_case_runs` with `flaky=true`.
Repository and target branch come from GitHub metadata, not artifact contents;
PRs use the base branch, while manual workflow runs use the selected branch.
The build link includes the source run ID and attempt.

### Enable reporting

Reporting is **disabled until configured**. Before setting the URL variable:

1. Provision and verify an authenticated HTTPS event endpoint reachable from
   GitHub-hosted runners. Confirm that its `test_case_run` handler is enabled
   and its database is the intended `problem_case_runs` database. An internal
   `http://cloudevents-server.cs.svc/events` address is not sufficient here.
2. Set repository Actions secret `TEST_CASE_RUN_REPORT_AUTHORIZATION` to the
   complete HTTP Authorization value, for example `Basic <base64(user:password)>`
   for a dedicated client credential. An htpasswd hash is not a client password.
3. Set repository Actions variable `TEST_CASE_RUN_REPORT_URL` to the endpoint.
   This enables the collector for subsequent completed UT/IT runs. Clear the
   variable to disable it. No database credentials are needed in GitHub Actions.

Only the trusted reporting step receives the credential. The GitHub token has
Actions/Contents read permissions, not Issues write permission. The sender
requires HTTPS and rejects redirects rather than forwarding authorization or
mistaking a redirected GET for an accepted event.

No JUnit artifact can be normal when compilation fails or a run is cancelled
before test execution; such attempts are skipped with a diagnostic. A successful
attempt without its expected JUnit artifact fails collection, as do expired,
ambiguous, or invalid artifacts. Check the source attempt's artifact name and
upload path if collection fails.

GitHub read failures are retried up to three collection attempts, with one- and
two-second delays; this never retries the event POST. If GitHub returns no PR
base-branch association (possible for fork or older runs), collection fails with
an explicit diagnostic rather than using the source branch. Such attempts are
not recovered automatically: after verifying the association is available,
manually rerun the failed collector. No POST was made for that attempt.

Errors name missing configuration variables and collector HTTP status codes
without logging endpoint or authorization values.

An HTTP success acknowledges event receipt, **not completed database ingestion**.
Check consumer logs and the target table during rollout. The existing receiver
is append-only and does not deduplicate CloudEvent IDs. The sender therefore
never automatically retries a POST; manually rerunning a successful collector
can insert duplicate rows, despite its stable event ID. Investigate an ambiguous
POST failure before replaying it. This change does not add exactly-once delivery
or alter the shared receiver's schema.

Run the local parser/transport tests without contacting GitHub or the database:

```bash
python3 -m unittest discover -s scripts/flaky-governance/tests
```

## Manual issue-governance setup

1. Copy `.env.example` to `.env` and configure the repository and existing
   labels.
2. Set `.env` to mode `0600` if it contains a token. The token needs Actions
   read and Issues read/write access. If no token is configured, authenticate
   `gh` for `github.com` first.
3. Run `./run.sh --dry-run` before enabling daily execution.

## Usage

```bash
./run.sh
./run.sh --dry-run
./run.sh --run-id 123456789 --dry-run
./run.sh --since 2026-08-01T00:00:00Z --dry-run
```

`--run-id` and `--since` are mutually exclusive. Selector runs and dry runs do
not advance the daily cursor. Every invocation ends with a one-line JSON
summary. Exit code `0` means success, `1` means an operational failure, and `2`
means valid inputs were processed but at least one permanent input was rejected.

The default state directory is `.state`. It must be on a filesystem with
reliable `flock` semantics and must not be shared by active reconcilers on
different hosts.
