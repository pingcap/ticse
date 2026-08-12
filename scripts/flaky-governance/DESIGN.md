# Flaky Test Governance Scripts Design

## Status

Design only. No scripts described here are implemented yet.

## Objective

Add a small, idempotent toolkit under `scripts/flaky-governance/` that can run
once per day from `crontab` or be invoked manually. It will inspect JUnit reports
from these GitHub Actions workflows:

- `.github/workflows/unit-test.yml`
- `.github/workflows/integrations.yml`

For every test that failed on at least one attempt and ultimately passed, the
toolkit will reconcile one GitHub issue. This includes both retry layers used by
the repository:

1. a test retried by `cargo nextest` within one workflow attempt; and
2. a test that failed in an earlier GitHub Actions workflow attempt and passed
   after the workflow was rerun.

The toolkit will not change either workflow. Both already upload the required
attempt-specific JUnit artifacts.

## Repository evidence

- The unit workflow runs `make test-cloud-engine` and always uploads
  `target/nextest/ci/junit.xml` as
  `unit-test-junit-attempt-${{ github.run_attempt }}`
  (`.github/workflows/unit-test.yml:51`, `.github/workflows/unit-test.yml:57`).
- The integration workflow runs `make test-cloud-engine-integration` and always
  uploads the same JUnit path as
  `integration-test-junit-attempt-${{ github.run_attempt }}`
  (`.github/workflows/integrations.yml:50`,
  `.github/workflows/integrations.yml:56`).
- Both Make targets use the `ci` nextest profile (`Makefile:552`,
  `Makefile:558`).
- The `ci` profile retries each failed test up to three times, does not stop at
  the first failure, and writes `junit.xml` (`.config/nextest.toml:5`,
  `.config/nextest.toml:11`).
- Existing cron-oriented scripts load a colocated `.env`, use
  `set -euo pipefail`, and resolve paths relative to the script directory
  (`scripts/coverage-site/cron-refresh.sh:1`). The new entrypoint will follow
  the same conventions.

## Scope

### In scope

- Discover completed runs of the two named workflows.
- Download every available attempt-specific JUnit artifact for each selected
  run.
- Detect within-run nextest retries and recovery across workflow reruns.
- Create one issue per stable test identity.
- Add one update comment batch when an open issue's test flakes again; split
  the batch into continuation comments only when GitHub's size limit requires
  it.
- Reopen a closed matching issue, then add one recurrence comment.
- Avoid duplicate issues and duplicate occurrence comments.
- Support unattended daily execution and manual dry-run or run-specific checks.
- Load operational configuration from `scripts/flaky-governance/.env`.
- Use a token from `.env` when present; otherwise use the authenticated GitHub
  CLI session.

### Out of scope

- Changing test retry counts or either GitHub Actions workflow.
- Detecting slow tests, time-threshold violations, or failures that never pass.
- Inferring a flake from workflow/job conclusions or log text without JUnit
  testcase evidence.
- Automatically closing resolved flaky-test issues.
- Assigning owners or severity.
- Repairing malformed JUnit XML.
- Supporting JUnit producers other than the nextest reports emitted by these
  two workflows.

## Proposed layout

The implementation should add the following files only:

```text
scripts/flaky-governance/
├── .env.example
├── README.md
├── run.sh
├── flaky_governance.py
├── github_client.py
├── junit.py
├── issues.py
├── model.py
└── tests/
    ├── fixtures/
    ├── test_cli.py
    ├── test_junit.py
    └── test_issues.py
```

The implementation must also add `scripts/flaky-governance/.env` and the
default state directory to the root `.gitignore`.

Responsibilities:

- `run.sh`: cron-safe entrypoint, `.env` loading, authentication preflight,
  process lock, and Python invocation.
- `flaky_governance.py`: command-line parsing and the discover, classify, plan,
  apply, and state-commit phases.
- `github_client.py`: the only boundary that invokes `gh api`.
- `junit.py`: secure XML parsing, nextest testcase normalization, and retry
  classification.
- `issues.py`: issue identity, templates, candidate matching, and idempotent
  create/comment/reopen planning.
- `model.py`: immutable data records shared by the parser and reconciler.
- `tests/`: fixture-based unit tests and an end-to-end test using a fake `gh`
  executable on `PATH`.

Python 3 standard library plus GitHub CLI are sufficient. No package manager or
third-party runtime dependency is needed. Shell remains orchestration-only, in
line with `scripts/MAINTAINER_GUIDE.md:73`.

## Operator interface

### Daily execution

```bash
0 2 * * * /absolute/path/to/scripts/flaky-governance/run.sh >> /var/log/flaky-governance.log 2>&1
```

`run.sh` must work from any current working directory and must acquire an
exclusive lock under the configured state directory. If another invocation
holds the lock, it exits successfully after logging that the run was skipped.

### Manual execution

```bash
# Normal reconciliation using the saved cursor.
./scripts/flaky-governance/run.sh

# Inspect the actions that would be taken without issue or state mutations.
./scripts/flaky-governance/run.sh --dry-run

# Inspect one workflow run and all of its available attempts.
./scripts/flaky-governance/run.sh --run-id 123456789 --dry-run

# Catch up from an explicit UTC timestamp.
./scripts/flaky-governance/run.sh --since 2026-08-01T00:00:00Z --dry-run
```

`--run-id` and `--since` are mutually exclusive. `--dry-run` may be combined
with either. A live `--run-id` invocation is allowed for deliberate manual
reconciliation. Selector-based invocations (`--run-id` or `--since`) never
advance or otherwise modify the default daily discovery cursor. A dry run never
modifies any local state.

### Exit codes

- `0`: scan and all requested reconciliations succeeded, or the lock was held.
- `1`: configuration, authentication, API, download, or issue mutation failed.
- `2`: the scan completed but one or more permanent inputs were rejected, such
  as malformed XML, an expired required artifact, or ambiguous testcase
  identity. The valid inputs are still reconciled.

Every invocation prints a final machine-readable JSON summary on one line in
addition to concise human-readable logs. The summary includes scanned runs,
downloaded/rejected artifacts, detected occurrences, creates, comments,
reopens, no-ops, and the exit code. Tokens, XML output, and failure text must
not be logged.

## Configuration and authentication

`run.sh` loads `scripts/flaky-governance/.env` with automatic export, matching
the existing coverage cron wrapper. `.env.example` documents these variables:

```dotenv
# Repository whose workflows and issues are managed.
GITHUB_REPOSITORY=pingcap/cloud-storage-engine

# Optional. When empty or absent, use credentials already stored by `gh auth`.
GITHUB_TOKEN=

# Labels must already exist and are applied to newly created issues.
FLAKY_GOVERNANCE_LABELS=flaky-test,component/test,type/enhancement

# Initial scan window when no state exists.
FLAKY_GOVERNANCE_INITIAL_LOOKBACK_HOURS=24

# GitHub's artifact retention horizon used to bound workflow-run discovery.
FLAKY_GOVERNANCE_ARTIFACT_RETENTION_DAYS=90

# Defaults to scripts/flaky-governance/.state when omitted.
FLAKY_GOVERNANCE_STATE_DIR=
```

Authentication precedence is explicit:

1. Before loading `.env`, `run.sh` unsets inherited `GH_TOKEN` and
   `GITHUB_TOKEN`; only the token explicitly configured in the colocated `.env`
   is eligible for token mode.
2. If `.env` supplies a non-empty `GITHUB_TOKEN`, `run.sh` exports that value as
   `GH_TOKEN` for the child process. `gh` gives `GH_TOKEN` precedence over
   stored credentials.
3. Otherwise, `run.sh` again unsets both token variables, requires
   `gh auth status --hostname github.com` to succeed, and uses the stored
   GitHub CLI credentials for `github.com`.
4. If neither source works, preflight fails before downloading artifacts or
   mutating issues.

All GitHub calls go through `gh api --hostname github.com`; the token never
appears in a command-line argument, and an inherited/default enterprise host
cannot redirect requests. The credential needs Actions read access and Issues
read/write access to the configured repository. Preflight also verifies that
every configured label exists. `.env` must be gitignored and operators should
restrict it to mode `0600` when it contains a token.

## Processing pipeline

The command has five ordered phases. State is committed only after the apply
phase finishes.

### Discover

For each workflow path, resolve its workflow ID and list workflow runs created
within a horizon equal to the greater of the configured artifact-retention
period and GitHub's 30-day workflow-rerun window. Paginate all results; do not
depend on undocumented result ordering.

GitHub caps a filtered workflow-run search at 1,000 results. Query the creation
horizon as closed-open UTC time partitions. If a partition reports 1,000 or
more results, bisect it and query both halves recursively until each partition
is below the cap, then deduplicate the union by workflow run ID. If a one-second
partition still reaches the cap, fail discovery rather than silently omit runs.

Select runs as follows:

- Default mode: `updated_at` is at or after the saved successful-scan cursor
  minus a one-hour overlap. If no state exists, use the current time minus
  `FLAKY_GOVERNANCE_INITIAL_LOOKBACK_HOURS`.
- `--since`: `updated_at` is at or after the supplied timestamp.
- `--run-id`: select exactly that run after verifying that its workflow path is
  one of the two allowed paths.

The discovery query's wider creation horizon is intentional: rerunning an old
workflow changes `updated_at` but not `created_at`. Restricting discovery to
runs first created in the last day would miss such reruns. The minimum 30-day
horizon preserves discovery of every run GitHub still permits operators to
rerun, even when artifact retention is configured lower; unavailable earlier
artifacts still constrain classification as described below.

Only runs whose `status` is `completed` are analyzed. For every selected run,
list all run artifacts and retain names matching exactly:

```text
unit-test-junit-attempt-<positive integer>
integration-test-junit-attempt-<positive integer>
```

The prefix must agree with the workflow path. The suffix is the trusted
workflow-attempt ordinal. Download each non-expired artifact ZIP, require
exactly one `junit.xml`, and reject unsafe archive paths, symlinks, multiple XML
matches, empty reports, or oversized uncompressed content.

### Parse and normalize

Parse XML with the Python standard library and disable any feature that could
resolve external entities. Accept `<testsuites>` or `<testsuite>` as the root.
For these nextest reports, a testcase identity is:

```text
(classname, name)
```

Comparison is case-sensitive and preserves Rust module separators and test
parameter suffixes. XML decoding is applied, but names are not lowercased or
otherwise rewritten for identity or hashing. Both fields must be non-empty.
These raw values are untrusted because pull-request code controls test names;
they must never be interpolated directly into Markdown or marker lines. The
issue renderer uses a separate escaped display representation described under
"Safe rendering and size limits."

If the same `(classname, name)` appears more than once in one report, mark that
identity ambiguous for that report and do not govern it. JUnit XML has no
universal uniqueness constraint, so duplicate elements cannot safely be
assumed to be retries. Nextest's retry history is represented inside one
testcase instead.

Normalize direct testcase children with this precedence:

| XML evidence | Normalized result |
|---|---|
| `<failure>` or `<error>` | final failure |
| `<skipped>` without failure/error | skipped |
| no failure/error/skipped | final pass |

Preserve the presence and count of nextest retry extensions separately:

- `<flakyFailure>` / `<flakyError>`: earlier failed attempts followed by a
  successful final attempt.
- `<rerunFailure>` / `<rerunError>`: retry history for a test that did not
  recover.

Suite counters, duration, timestamps, failure text, and XML order are evidence
only and never define identity or final status.

### Classify flaky occurrences

Only the following two classifications produce occurrences.

#### Within one nextest run

A testcase is flaky when all conditions hold:

- its normalized final result is `pass`;
- it contains at least one direct `<flakyFailure>` or `<flakyError>`; and
- it is not ambiguous in that report.

This is explicit nextest evidence of failure followed by eventual success.
`<rerunFailure>` or `<rerunError>` without a final pass does not qualify.

#### Across GitHub Actions workflow attempts

Group reports by workflow run ID and order them by the positive attempt number
encoded in the artifact name. A testcase is flaky across reruns when:

- a readable report exists whose artifact attempt number equals the workflow
  run's current `run_attempt` value, and that actual latest attempt contains an
  unambiguous final `pass` for the identity;
- at least one lower attempt contains an unambiguous final `failure` for the
  same identity.

A missing testcase is not a pass. A missing, expired, malformed, or ambiguous
latest-attempt report means final success cannot be proven, so no cross-rerun
occurrence is emitted. Missing or unreadable intermediate attempts do not
invalidate a transition once a readable lower failure and a readable actual
latest pass establish it. If no readable lower failure remains, recovery cannot
be proven. Because the pass is anchored to `run_attempt`, a later failure can
never be misclassified as recovered.

If the same final attempt proves both an internal nextest retry and recovery
across workflow reruns, merge the evidence into one occurrence with both
detection modes.

#### Occurrence identity

An occurrence fingerprint prevents duplicate comments when scans overlap or a
partially failed invocation is retried:

```text
sha256(repository + NUL + workflow_path + NUL + run_id + NUL
       + final_run_attempt + NUL + classname + NUL + testcase_name)
```

The fingerprint is independent of mutable fields such as timestamps and URLs.
Each occurrence also records the `run_started_at` of its final workflow attempt
from the attempt-specific workflow-run API. This is the authoritative
occurrence time for close/reopen ordering; testcase timestamps are retained
only as evidence.

### Plan issue reconciliation

Determine the issue branch as follows:

- For a pull-request run, use the single PR base branch from
  `pull_requests[].base.ref`. This is the branch the PR is targeting and is the
  branch recorded in the flaky issue and its deduplication key. Never use
  `head_branch`, `pull_requests[].head.ref`, or any other PR source-branch value.
- For `workflow_dispatch`, use `head_branch`.
- If a pull-request run has no associated base branch (GitHub intermittently
  reports an empty `pull_requests` array, for example for fork PRs or older
  runs), skip the run without counting it as a rejection; a later scan
  re-examines it once the association is visible. If multiple PRs disagree on
  the base branch, reject governance for that run as ambiguous.

The stable issue key is:

```text
sha256(repository + NUL + branch + NUL + classname + NUL + testcase_name)
```

This follows the referenced issue convention of one report per repository,
target branch, package, and testcase. For pull-request runs, "target branch"
always means the PR base branch. Testcase name alone is not sufficient.

Before planning mutations, search GitHub Issues for the exact deterministic key
marker. Treat search as an optimization only: accept a result only when exactly
one issue is returned, fetch that issue directly, and validate its complete body
with the matching rules below. If search returns zero or multiple results,
fails, or the fetched issue does not validate, enumerate and cursor-paginate all
repository issues in both states once for the run. The fallback excludes pull
requests and is the correctness path when search indexing is stale. Labels are
mutable and cannot be part of a correctness-critical lookup. Match candidates
in this order:

1. an exact hidden key marker in the issue body;
2. for legacy issues without a marker, exact structured `Repo`, `Branch`,
   `Package`, and `Case` fields matching the referenced issue format.

If multiple issues match one key, report a conflict and mutate none of them. An
unresolved conflict prevents advancement of the default daily discovery cursor,
so it remains visible on every run until an operator resolves it.

For each issue, inspect its body and all comments for occurrence markers. If
all fingerprints in the current observation batch already exist, the action is
a no-op.

### Apply and commit state

Apply a fully built action plan in deterministic issue-key order:

- No matching issue: create one issue containing all new occurrences.
- Matching open issue: add one update comment containing all new occurrences.
- Matching closed issue: retain only occurrences whose authoritative occurrence
  time is strictly later than the issue's `closed_at`. Historical occurrences
  at or before closure are no-ops. For at least one later occurrence, persist a
  pending recurrence record locally, reopen the issue, then add one recurrence
  comment containing the new occurrences and the previous `closed_at` value.

The pending recurrence record is written atomically before reopening and stores
the issue number, previous `closed_at`, occurrence fingerprints, and
deterministically rendered comment chunks. It is cleared only after every chunk
is present remotely. If reopening succeeds but commenting fails, the next
invocation completes the same recurrence template rather than downgrading it to
an open-issue update. If commenting succeeds but local state commit fails, the
hidden occurrence markers make the next invocation a no-op and allow the
pending record to be cleared safely.

`--dry-run` prints this plan and performs no issue or state mutation.

After all live mutations succeed, atomically replace `state.json`. The state
contains a schema version, the successful default-scan start timestamp,
pending recurrence records, and artifact IDs permanently rejected during
parsing. Rejected IDs are retained only for the configured artifact-retention
period. Transient API/download failures and unresolved issue conflicts prevent
default-cursor advancement. Selector-based invocations do not modify the
default cursor or rejected-artifact state.

## Issue format

The visible format follows
[pingcap/tidb#70424](https://github.com/pingcap/tidb/issues/70424), while hidden
markers make reconciliation exact and idempotent.

### New issue

```markdown
Flaky test: <testcase name> in <classname>

Automated flaky test report.

- Repo: <owner/repo>
- Package: <classname>
- Case: <testcase name>
- Branch: <target branch>
- Flaky Count: <new occurrences in this batch>
- Detection: <nextest retry, workflow rerun, or both>
- Latest Build: <workflow run URL>

Window: <earliest occurrence time> → <latest occurrence time>

Evidence:
- <workflow name>, run <id>, attempt <n>, <run URL>

Note: This issue is created for a specific branch; updates are posted as comments.

<!-- flaky-governance-key:v1 <issue-key> -->
<!-- flaky-governance-occurrence:v1 <occurrence-fingerprint> -->
```

Apply the labels in `FLAKY_GOVERNANCE_LABELS`. Unlike the referenced TiDB
report, this design intentionally omits time-threshold fields because latency
is outside the requested flaky definition.

### Open-issue update

```markdown
Automated flaky test report update.

- Repo: <owner/repo>
- Branch: <target branch>
- Package: <classname>
- Case: <testcase name>
- Flaky Count: <new occurrences in this batch>
- Detection: <modes>
- Latest Build: <workflow run URL>

Window: <earliest occurrence time> → <latest occurrence time>

Evidence:
- ...

<!-- one flaky-governance-occurrence marker per occurrence -->
```

### Closed-issue recurrence

Following the lifecycle demonstrated by
[pingcap/tidb#67421](https://github.com/pingcap/tidb/issues/67421), reopen the
issue before posting:

```markdown
Automated reopen: flaky detected after this issue was closed.

- Repo: <owner/repo>
- Branch: <target branch>
- Package: <classname>
- Case: <testcase name>
- Issue closed_at: <previous close timestamp>
- Flaky Count: <new occurrences in this batch>
- Detection: <modes>
- Latest Build: <workflow run URL>

Window: <earliest occurrence time> → <latest occurrence time>

Evidence:
- ...

<!-- one flaky-governance-occurrence marker per occurrence -->
```

### Safe rendering and size limits

Raw `classname` and testcase `name` values are used only for exact comparison
and hashes. Rendering produces a separate display value with these rules:

- Replace CR, LF, NUL, and other control characters with visible `\u{...}`
  escapes so every structured field remains one line.
- HTML-escape `<`, `>`, and `&`.
- Break `@` with a zero-width separator so a crafted test name cannot mention a
  user or team.
- Render values in Markdown code spans, choosing a delimiter longer than any
  backtick run in the value.

After escaping, bound the UTF-8 display representation of `classname` and
testcase `name` to 512 bytes each. Truncate only at a valid UTF-8 boundary and
append `… [sha256:<first 12 hex characters of the raw value hash>]`. Apply the
same algorithm with limits of 256 bytes for repository, branch, and workflow
names and 2,048 bytes for URLs. These limits affect display only; issue and
occurrence keys always hash complete raw values. With fixed template overhead,
these bounds guarantee that one complete evidence record plus its occurrence
marker and footer fits below the 60,000-byte payload budget.

The title is also forced to one line, has mentions neutralized, and is limited
to GitHub's 256-character maximum. If truncation is required, preserve the
`Flaky test:` prefix and append `… [<first 12 hex characters of issue key>]` so
different long identities remain distinguishable.

Generated markers appear on anchored lines matching one of these forms
exactly:

```text
<!-- flaky-governance-key:v1 [64 lowercase hexadecimal characters] -->
<!-- flaky-governance-occurrence:v1 [64 lowercase hexadecimal characters] -->
```

Markers are extracted only from documents the reconciler generated, identified
by a leading prefix line (`Automated flaky test report.` and its update,
reopen, and continuation variants). This tolerates maintainer edits elsewhere
in a generated document. Escaped user-controlled values stay on one line and
can never form an anchored marker line, and a hand-written document can only
pass the prefix gate by starting with visible bot-imitating text, so forgery
cannot hide in an invisible HTML comment. A marker-shaped line in any other
issue or comment is ordinary text and cannot affect deduplication.

Limit each issue body or comment to 60,000 UTF-8 bytes, below GitHub's content
limit. Sort occurrences by fingerprint and split only between complete evidence
records. A new issue body contains the key marker and the first chunk; remaining
chunks are follow-up comments. Update and recurrence batches use one or more
comments, with subsequent chunks beginning `Automated flaky test report
continuation.` Every occurrence marker is placed in the same chunk as its
evidence. Partial retries inspect remote markers and post only missing chunks.
If a new occurrence shifts the fingerprint-sorted chunk boundaries so a
re-rendered continuation would mix posted and fresh records, all missing
occurrences are posted as one ordinary update batch instead.

## State, concurrency, and idempotency

Four mechanisms address different duplicate risks:

1. `flock` prevents concurrent cron/manual invocations sharing one state
   directory.
2. The issue-key marker prevents duplicate issues and also permits exact
   matching after a title edit.
3. Occurrence markers prevent duplicate comments across overlapping windows,
   manual reruns, and partial failures.
4. Pending recurrence records preserve reopen-before-comment semantics across
   process failure.

The remote issue and comment markers are the source of truth for issue and
occurrence deduplication. The daily cursor and rejected-artifact records are
discovery optimizations, but a pending recurrence record is correctness-critical
between reopening and posting its recurrence comment. One state directory must
not be shared over a filesystem that does not provide reliable `flock`
semantics. Cross-host simultaneous execution is unsupported because GitHub
Issues has no atomic uniqueness constraint; operators must schedule one active
reconciler.

## Error handling

- Configuration, auth, missing labels, API pagination, or transient download
  errors fail before state advancement.
- An expired artifact is logged as permanently unavailable. Other available
  reports may still prove within-run flakiness, but the expired artifact cannot
  participate in cross-rerun classification.
- Malformed XML, unsafe ZIP contents, duplicate testcase identities, missing
  identity fields, and ambiguous branches are rejected rather than guessed.
- A run with no matching artifact is reported but produces no occurrence.
- Issue conflicts stop mutation only for the affected test identity; unrelated
  identities continue.
- Secondary rate-limit responses stop further mutations. The next daily or
  manual invocation safely resumes through remote occurrence markers.

## Verification design for implementation

Implementation must be test-driven with XML/API fixtures before live mutation.

### Required automated scenarios

| Scenario | Pass condition | Test surface |
|---|---|---|
| Nextest retry succeeds | A testcase with `<flakyFailure>` and no final failure produces exactly one occurrence | `tests/test_junit.py` |
| Nextest retries never recover | A testcase with `<failure>` plus `<rerunFailure>` produces no occurrence | `tests/test_junit.py` |
| Workflow rerun succeeds | Attempt 1 failure plus attempt 2 pass for the same identity produces one cross-rerun occurrence | `tests/test_junit.py` |
| Final workflow attempt fails | Attempt 1 pass plus attempt 2 failure produces no occurrence | `tests/test_junit.py` |
| Missing/expired earlier attempt | Final pass without readable earlier failure evidence produces no cross-rerun occurrence | `tests/test_junit.py` |
| Actual latest artifact missing | An older pass is not treated as final when no readable artifact matches `workflow_run.run_attempt` | `tests/test_junit.py` |
| Intermediate artifact missing | A readable lower failure and actual latest pass still produce one occurrence | `tests/test_junit.py` |
| Duplicate testcase identity | Two same-key testcase elements in one report are rejected as ambiguous | `tests/test_junit.py` |
| Existing open issue | A new fingerprint plans one update comment and no create | `tests/test_issues.py` |
| Existing closed issue | A new fingerprint plans reopen followed by one recurrence comment | `tests/test_issues.py` |
| Historical evidence after closure | An occurrence at or before `closed_at` does not reopen the issue | `tests/test_issues.py` |
| Repeated occurrence | A fingerprint already present in body or comments plans no mutation | `tests/test_issues.py` |
| Legacy issue | Exact Repo/Branch/Package/Case fields match without a hidden key | `tests/test_issues.py` |
| Unlabeled closed issue | A matching closed issue whose labels were removed is found and reopened rather than duplicated | `tests/test_issues.py` |
| Duplicate matching issues | Two exact matches produce a conflict and no mutation | `tests/test_issues.py` |
| PR branch selection | A run with different PR head and base branches uses only `pull_requests[].base.ref` in the issue key and rendered content | `tests/test_cli.py` with fake `gh` |
| Token precedence | `.env` token becomes `GH_TOKEN`; absent token clears inherited token variables and uses stored `gh` auth | `tests/test_cli.py` with fake `gh` |
| Dry run | Full discovery and reconciliation plan executes with zero issue/state writes | `tests/test_cli.py` with fake `gh` |
| Partial apply retry | A failed comment after reopen is added exactly once on the next invocation | `tests/test_cli.py` with fake `gh` |
| Manual cursor isolation | Live `--run-id` and `--since` reconciliation do not change the default daily cursor | `tests/test_cli.py` with fake `gh` |
| Discovery result cap | A 1,000-result creation interval is recursively partitioned with no missed or duplicate run IDs | `tests/test_cli.py` with fake `gh` |
| Untrusted test name | Newlines, HTML comments, mentions, and long names cannot inject markers or exceed body/title limits | `tests/test_issues.py` |

### Manual acceptance

Before enabling cron:

1. Run `--run-id <known-run> --dry-run` and verify the JSON summary against the
   downloaded JUnit report.
2. Run the same command twice and verify identical plans with no mutations.
3. In a disposable test repository, run once live to create an issue, repeat to
   observe a no-op, close the issue, then replay a distinct fixture occurrence
   and verify reopen-before-comment behavior.
4. Run the default command twice and verify the second run is idempotent.
5. Start two invocations against the same state directory and verify the second
   exits successfully because the lock is held.

## Operational rollout

1. Implement the files in the proposed layout and add the `.gitignore` entries.
2. Complete all fixture and fake-`gh` tests.
3. Validate `--run-id ... --dry-run` against real workflow artifacts.
4. Validate create, no-op, update, and reopen behavior in a disposable GitHub
   repository.
5. Install `.env` with restricted permissions on the cron host.
6. Run one live manual reconciliation and inspect its JSON summary.
7. Add the daily crontab entry and monitor exit code plus summary counts.

## References

- [cargo-nextest retries and flaky tests](https://nexte.st/docs/features/retries/)
- [cargo-nextest JUnit support](https://nexte.st/docs/machine-readable/junit/)
- [GitHub Actions workflow runs REST API](https://docs.github.com/en/rest/actions/workflow-runs)
- [GitHub Actions artifacts REST API](https://docs.github.com/en/rest/actions/artifacts)
- [GitHub Issues REST API](https://docs.github.com/en/rest/issues/issues)
- [GitHub issue comments REST API](https://docs.github.com/en/rest/issues/comments)
- [GitHub CLI authentication environment](https://cli.github.com/manual/gh_help_environment)
- [Reference new flaky issue: pingcap/tidb#70424](https://github.com/pingcap/tidb/issues/70424)
- [Reference reopened flaky issue: pingcap/tidb#67421](https://github.com/pingcap/tidb/issues/67421)
