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
cleanup() {
    rm -rf -- "${payload_dir}"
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

report_path="$("${script_dir}/generate_report.sh" "$@")"
python3 "${script_dir}/build_feishu_payloads.py" --hostname "${local_hostname}" "${report_path}" "${payload_dir}"
"${script_dir}/send_to_feishu.sh" "${payload_dir}" &
active_child_pid=$!
if wait "${active_child_pid}"; then
    active_child_pid=""
else
    child_status=$?
    active_child_pid=""
    exit "${child_status}"
fi
