#!/usr/bin/env bash

set -euo pipefail
export LC_ALL=C

script_dir="$(dirname "$(realpath "$0")")"

if [[ -z "${FEISHU_WEBHOOK_URL:-}" || -z "${RANDOM_TEST_LOGS_PATH:-}" ]] && [[ -f "${script_dir}/.env" ]]; then
    if ! dotenv_assignments="$(python3 - "${script_dir}/.env" <<'PY'
import re
import shlex
import sys
from pathlib import Path


expected = ("FEISHU_WEBHOOK_URL", "RANDOM_TEST_LOGS_PATH")
try:
    lines = Path(sys.argv[1]).read_text(encoding="utf-8").splitlines()
except (OSError, UnicodeDecodeError):
    sys.exit(1)

values = {}
for line in lines:
    assignment = re.fullmatch(r"([A-Z_][A-Z0-9_]*)=(.*)", line)
    if assignment is None:
        sys.exit(1)
    key, value = assignment.groups()
    if key not in expected or key in values or any(character in value for character in "$`;<>|") or any(ord(character) < 32 or ord(character) == 127 for character in value):
        sys.exit(1)
    values[key] = value
if set(values) != set(expected):
    sys.exit(1)
for key in expected:
    print(f"{key}={shlex.quote(values[key])}")
PY
    )"; then
        printf '%s\n' 'error: .env is invalid' >&2
        exit 1
    fi
    set -a
    eval "${dotenv_assignments}"
    set +a
fi

if [[ -z "${FEISHU_WEBHOOK_URL:-}" ]]; then
    printf '%s\n' 'error: FEISHU_WEBHOOK_URL is required' >&2
    exit 1
fi
if [[ -z "${RANDOM_TEST_LOGS_PATH:-}" ]]; then
    printf '%s\n' 'error: RANDOM_TEST_LOGS_PATH is required' >&2
    exit 1
fi
if [[ -z "${TZ+x}" && -n "${CRON_TZ:-}" ]]; then
    export TZ="${CRON_TZ}"
fi

if ! hostname_output="$(
    hostname_status=0
    hostname || hostname_status=$?
    printf '\001'
    exit "${hostname_status}"
)"; then
    printf '%s\n' 'error: hostname lookup failed' >&2
    exit 1
fi
local_hostname="${hostname_output%$'\001'}"
local_hostname="${local_hostname%$'\n'}"
if [[ -z "${local_hostname}" || "${local_hostname}" == *$'\n'* || "${local_hostname}" == *[[:cntrl:]]* || ${#local_hostname} -gt 253 ]]; then
    printf '%s\n' 'error: hostname is invalid' >&2
    exit 1
fi

payload_dir="$(mktemp -d "${TMPDIR:-/tmp}/random-test-feishu-payloads.XXXXXX")"
active_child_pid=""
synthetic_report=""
cleanup() {
    rm -rf -- "${payload_dir}"
    if [[ -n "${synthetic_report}" ]]; then
        rm -f -- "${synthetic_report}"
    fi
}
forward_signal() {
    local signal_name="$1"
    trap - HUP INT TERM
    if [[ -n "${active_child_pid}" ]]; then
        kill "-${signal_name}" "${active_child_pid}" 2>/dev/null || true
        wait "${active_child_pid}" 2>/dev/null || true
    fi
    exit 130
}
trap cleanup EXIT
trap 'forward_signal HUP' HUP
trap 'forward_signal TERM' INT
trap 'forward_signal TERM' TERM

send_payloads() {
    local send_status

    "${script_dir}/send_to_feishu.sh" "${payload_dir}" &
    active_child_pid=$!
    if wait "${active_child_pid}"; then
        active_child_pid=""
    else
        send_status=$?
        active_child_pid=""
        return "${send_status}"
    fi
}

send_failure_notification() {
    local stage="$1"
    local failure_status="$2"
    local diagnostic="$3"

    synthetic_report="${payload_dir}.failure.md"
    {
        printf '# Random Test Cron Failure\n\n'
        printf -- '- Generated at: `%s`\n' "$(date '+%Y-%m-%d %H:%M:%S')"
        printf -- '- Stage: `%s`\n' "${stage}"
        printf -- '- Exit status: `%s`\n\n' "${failure_status}"
        printf '### Test Case `Cron Report Failed`\n\n'
        printf 'The scheduled random-test report failed before delivery completed.\n\n'
        printf '```text\n%s\n```\n' "${diagnostic}"
    } > "${synthetic_report}" || return 1
    python3 "${script_dir}/build_feishu_payloads.py" --hostname "${local_hostname}" "${synthetic_report}" "${payload_dir}" || return 1
    send_payloads
}

generate_stderr_file="$(mktemp "${TMPDIR:-/tmp}/random-test-generate-stderr.XXXXXX")"
if report_path="$("${script_dir}/generate_report.sh" "$@" 2>"${generate_stderr_file}")"; then
    rm -f "${generate_stderr_file}"
else
    generate_status=$?
    generate_stderr="$(<"${generate_stderr_file}")"
    rm -f "${generate_stderr_file}"
    if [[ "${generate_stderr}" == *"no matching run directories found"* ]]; then
        # Empty time window is expected for some cron runs. Skip the silent
        # abort and deliver a notification card so operators can see the job
        # is alive but had nothing to report.
        synthetic_report="$(mktemp "${TMPDIR:-/tmp}/random-test-no-runs.XXXXXX.md")"
        report_path="${synthetic_report}"
        {
            printf '# Random Test Fatal Report\n\n'
            printf -- '- Generated at: `%s`\n' "$(date '+%Y-%m-%d %H:%M:%S')"
            printf -- '- Notice: No matching run directories found under the configured logs root and time window.\n\n'
            printf '### Test Case `No Runs Found`\n\n'
            printf 'The cron job ran successfully but no random test run directories matched the requested time window.\n\n'
            printf 'Verify the cron schedule and the random-test pipeline:\n'
            printf -- '- `RANDOM_TEST_LOGS_PATH` points at the active logs root\n'
            printf -- '- The scheduled window covers actual test runs\n'
            printf -- '- Random tests are scheduled and producing logs\n'
        } > "${report_path}"
        printf 'notice: no matching run directories found; sending notification\n' >&2
    else
        printf '%s\n' "${generate_stderr}" >&2
        if send_failure_notification "Report generation" "${generate_status}" "${generate_stderr}"; then
            printf 'notice: sent cron failure notification\n' >&2
        else
            printf 'error: failed to send cron failure notification\n' >&2
        fi
        exit "${generate_status}"
    fi
fi
python3 "${script_dir}/build_feishu_payloads.py" --hostname "${local_hostname}" "${report_path}" "${payload_dir}"
send_payloads
