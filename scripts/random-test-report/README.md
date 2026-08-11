# Random test Feishu delivery

Generate the random-test fatal report with the existing skill generator and
deliver it to a Feishu custom bot webhook as interactive Card messages. The
Summary goes first, then one independent stream of cards per Test Case, in
report order.

## Layout

- `cron-report.sh`: the entrypoint. Loads `.env` when needed, captures the
  runtime hostname once, then runs generation, payload construction, and
  delivery in order.
- `generate_report.sh`: resolves the time window and invokes the unchanged
  skill generator at
  `.agents/skills/random-test-report/scripts/generate_random_test_report.py`.
- `build_feishu_payloads.py`: splits the generated Markdown report into
  size-limited Card JSON payloads.
- `send_to_feishu.sh`: POSTs the payloads to the webhook in order, with
  pacing and stop-on-first-failure.
- `validate_feishu_response.py`: accepts only an HTTP 2xx response whose
  Feishu JSON `code` is the integer 0.
- `.env.example`: template for the two required variables.
- `test_*.py` and the `cron_report_*` helpers: test suites, not needed at
  runtime.

## Dependencies

- `bash` for the wrappers (they use `set -euo pipefail`, arrays, and `[[ ]]`)
- GNU `date`, used for `-d 'yesterday'` when no explicit window is given; BSD
  `date` does not support this
- `hostname` for the runtime hostname
- Python 3, standard library only: the generator, payload builder, response
  validator, and `.env` parsing all run on it
- `curl` for webhook delivery
- a `git` checkout of this repository with history, plus the `git` command.
  The generator runs `git rev-parse` and `git show` to turn commit hashes
  from run directory names into source lines and signatures, so run the
  scripts from inside a checkout that contains those commits

## Setup

1. Copy the template next to the scripts and restrict its permissions:

   ```bash
   cd scripts/random-test-report
   cp .env.example .env
   chmod 600 .env
   ```

2. Fill in both values:

   ```
   FEISHU_WEBHOOK_URL=<custom bot webhook URL>
   RANDOM_TEST_LOGS_PATH=<absolute path to the random-test logs root>
   ```

   The `.env` syntax is strict and data-only: exactly two lines, one per key,
   in any order, with no comments, no blank lines, no quoting, and no `$`,
   backtick, `;`, `<`, `>`, `|`, or control characters in the values.
   Anything else fails with `error: .env is invalid`. The path
   `scripts/random-test-report/.env` is in `.gitignore`, so the file cannot
   be committed by accident.

3. Precedence: when both variables are already exported, `.env` is not read
   at all. When at least one of them is unset and `.env` exists next to
   `cron-report.sh`, both values come from the file. Either way, both
   variables must be non-empty before anything runs.

## One-shot run

From any directory, with the environment set up:

```bash
scripts/random-test-report/cron-report.sh
scripts/random-test-report/cron-report.sh --since '2026-08-09 00:00:00' --until '2026-08-09 23:59:59'
scripts/random-test-report/cron-report.sh --since '2026-08-09'
```

- With no options, the window is the previous local day, `00:00:00` through
  `23:59:59`, in the host timezone reported by GNU `date`.
- `--since` and `--until` are independent overrides. Pass either one, both,
  or neither. Accepted absolute formats: `YYYY-MM-DD`,
  `YYYY-MM-DD HH:MM[:SS]`, `YYYY-MM-DDTHH:MM[:SS]`, `YYYYMMDD`, and
  `YYYYMMDDHHMMSS`.
- Bounds are inclusive and match run directories named
  `<test-case>-logs-<YYYYMMDD>-<HHMMSS>-<git-hash>` by their start time.
- A reversed window fails with
  `error: --since must be earlier than or equal to --until`. A window with no
  matching runs fails with
  `error: no matching run directories found under the provided logs root and time span`.
  Both exit nonzero, write no report, and send nothing.
- Unknown options or missing option values exit 2 with a usage line.
  `generate_report.sh --help` prints the same usage line; it still requires
  `RANDOM_TEST_LOGS_PATH` to be set.

On success, stdout shows `wrote N payloads` followed by one
`sent request i/N stream=... part=i/N` line per request. The exit code is 0.

## Hostname

The hostname is captured exactly once per run from the `hostname` command,
before anything is generated. It appears on every card: the title is
`Random Test Fatal Report - <hostname> - <Summary|Test Case name> (part i/N)`
and the body starts with `Hostname: <hostname>`. There is no environment
override. A failed lookup, an empty value, control characters, or a value
over 253 UTF-8 bytes aborts the run before any report is generated.

## Generated report artifact

The generated Markdown report stays at
`<logs-root>/random-report-<YYYYMMDD-HHMMSS>.md`. The generator never
overwrites an existing file; a colliding name gets a `-1`, `-2`, and so on
suffix. Report retention and cleanup are the operator's responsibility. The
pipeline only removes its own temporary payload, response, and curl config
files, on success and on failure.

## Delivery contract

- The Summary stream is delivered first, then each Test Case in report order.
  No request ever combines two Test Cases.
- Each stream numbers its parts independently as `part i/N`, starting at 1.
- Every serialized request is under 20,000 bytes, the Feishu per-request
  limit. Oversized sections are split into multiple parts.
- Successful requests are paced 0.7 seconds apart, including the transition
  between Test Cases.
- On the first transport or validation failure, the run exits nonzero before
  sending the next request, whether that request is another part or another
  Test Case. Cards already sent stay delivered. There are no retries, so a
  failed run leaves partial delivery; rerunning the same window sends the
  whole report again.
- Each request allows 10 seconds to connect and 30 seconds in total.

## Cron

```cron
CRON_TZ=Asia/Shanghai
7 9 * * * /path/to/cloud-storage-engine/scripts/random-test-report/cron-report.sh >> /var/log/random-test-feishu.log 2>&1
```

- Use an absolute path; cron does not inherit your shell setup.
- Schedule at minute 7, not 0 or 30. Whole and half-hour boundaries are the
  busiest times for shared Feishu infrastructure.
- Set `CRON_TZ` (or `TZ` on cron implementations without `CRON_TZ`) so the
  default previous-local-day window means the day you expect. The entrypoint
  exports `CRON_TZ` as `TZ` when `TZ` is unset; an explicit `TZ` takes
  precedence.
- Redirect stdout and stderr to a log file. Progress lines and error
  messages are the only record of each run.
- Never let schedules overlap. There is no locking and no deduplication, so
  two overlapping runs generate two reports and deliver every card twice.

## Troubleshooting

Successful progress (`wrote N payloads`, `sent request i/N ...`) goes to
stdout; every error message below goes to stderr. The webhook URL is never
printed on either stream; inspect it in `.env` if you need to check it.

- `error: FEISHU_WEBHOOK_URL is required` or
  `error: RANDOM_TEST_LOGS_PATH is required`: a variable is missing. Export
  both, or fix `.env`. Empty values in `.env` produce the same message.
- `error: .env is invalid`: the file broke the strict two-key data-only
  syntax described in Setup. Common causes: a comment, a blank line, a third
  key, a duplicated key, or a forbidden character in a value.
- `error: hostname lookup failed`: the `hostname` command exited nonzero.
- `error: hostname is invalid`: `hostname` printed an empty value, a control
  character, or more than 253 bytes. Both hostname failures abort before any
  report is generated or sent.
- `error: no matching run directories found under the provided logs root and time span`:
  the window matched nothing. The exit code is nonzero by design; decide per
  deployment whether that should page anyone.
- `error: request i/N stream=... part=i/N transport=failed`: curl could not
  complete the request (DNS, connection, or the 10/30 second timeouts).
  Earlier requests were delivered; later ones were not attempted. Fix
  connectivity and rerun.
- `error: request i/N stream=... part=i/N error: http_status=... code=... msg=...`:
  the webhook answered but was rejected. An `http_status` outside 200-299 is
  an HTTP-level failure. A nonzero `code` is Feishu's answer: 19021 means
  the bot has signature verification enabled (unsupported, see below), 9499
  is a bad request, 19024 is rate limiting. The `msg` field is sanitized and
  dropped if it looks like it contains a URL or secret.

## Unsupported

This pipeline deliberately does not provide:

- signature-enabled Feishu bots. The two-variable contract sends unsigned
  POSTs, and such bots reject them with code 19021
- locking or single-instance protection
- deduplication across runs
- retries or resume after a failed request
- hosting of reports or any web UI
- exactly-once delivery. Partial delivery is possible on failure, and
  already-delivered cards are not rolled back
