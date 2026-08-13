#!/usr/bin/env bash

set -euo pipefail
export LC_ALL=C

script_dir="$(dirname "$(realpath "$0")")"
validator="${script_dir}/validate_feishu_response.py"

cleanup_dir=""
active_request_pid=""
cleanup() {
    if [[ -n "${cleanup_dir}" ]]; then
        rm -rf -- "${cleanup_dir}"
    fi
}
forward_signal() {
    local signal_name="$1"
    trap - HUP INT TERM
    if [[ -n "${active_request_pid}" ]]; then
        kill "-${signal_name}" "${active_request_pid}" 2>/dev/null || true
        wait "${active_request_pid}" 2>/dev/null || true
    fi
    exit 130
}
trap cleanup EXIT
trap 'forward_signal HUP' HUP
trap 'forward_signal TERM' INT
trap 'forward_signal TERM' TERM

if [[ $# -ne 1 || ! -d "$1" ]]; then
    printf 'error: payload directory is required\n' >&2
    exit 1
fi
payload_dir="$(realpath "$1")"

if [[ -z "${FEISHU_WEBHOOK_URL:-}" ]]; then
    printf 'error: FEISHU_WEBHOOK_URL is required\n' >&2
    exit 1
fi
if [[ ! "${FEISHU_WEBHOOK_URL}" =~ ^https?://[^[:space:]]+$ ]] || [[ "${FEISHU_WEBHOOK_URL}" == *$'\r'* || "${FEISHU_WEBHOOK_URL}" == *$'\n'* ]]; then
    printf 'error: FEISHU_WEBHOOK_URL is invalid\n' >&2
    exit 1
fi

shopt -s nullglob
payloads=("${payload_dir}"/message-[0-9][0-9][0-9][0-9]-part-[0-9][0-9][0-9][0-9].json)
shopt -u nullglob
if [[ ${#payloads[@]} -eq 0 ]]; then
    printf 'error: payload directory contains no message payloads\n' >&2
    exit 1
fi
if ! payload_identities_text="$(python3 - "${payload_dir}" 2>/dev/null <<'PY'
import json
import re
import string
import sys
import unicodedata
from pathlib import Path


def invalid() -> None:
    raise SystemExit(1)


root = Path(sys.argv[1])
name_pattern = re.compile(r"message-(\d{4})-part-(\d{4})\.json")
part_pattern = re.compile(r" \(part ([1-9][0-9]*)/([1-9][0-9]*)\)$")
expected_message = 1
expected_part = 1
stream_total = 0
for path in sorted(root.iterdir(), key=lambda candidate: candidate.name):
    filename = name_pattern.fullmatch(path.name)
    if filename is None or not path.is_file() or path.is_symlink():
        invalid()
    try:
        payload = json.loads(path.read_bytes())
        card = payload["card"]
        title = card["header"]["title"]
        elements = card["body"]["elements"]
    except (KeyError, OSError, TypeError, UnicodeDecodeError, json.JSONDecodeError):
        invalid()
    if (
        type(payload) is not dict
        or set(payload) != {"msg_type", "card"}
        or payload["msg_type"] != "interactive"
        or type(card) is not dict
        or set(card) != {"schema", "header", "body"}
        or card["schema"] != "2.0"
        or type(card["header"]) is not dict
        or set(card["header"]) != {"title"}
        or type(title) is not dict
        or set(title) != {"tag", "content"}
        or title["tag"] != "plain_text"
        or type(title["content"]) is not str
        or not 0 < len(title["content"]) <= 1024
        or any(unicodedata.category(character).startswith("C") for character in title["content"])
        or type(card["body"]) is not dict
        or set(card["body"]) != {"elements"}
        or type(elements) is not list
        or len(elements) != 1
        or type(elements[0]) is not dict
        or set(elements[0]) != {"tag", "content"}
        or elements[0]["tag"] != "markdown"
        or type(elements[0]["content"]) is not str
    ):
        invalid()
    body = elements[0]["content"]
    hostname_prefix = "Hostname: "
    hostname_line, separator, _body = body.partition("\n\n")
    if not separator or not hostname_line.startswith(hostname_prefix):
        invalid()
    escaped_hostname = hostname_line[len(hostname_prefix) :]
    hostname = ""
    position = 0
    while position < len(escaped_hostname):
        character = escaped_hostname[position]
        if character == "\\":
            if position + 1 >= len(escaped_hostname) or escaped_hostname[position + 1] not in string.punctuation:
                invalid()
            hostname += escaped_hostname[position + 1]
            position += 2
        elif character in string.punctuation:
            invalid()
        else:
            hostname += character
            position += 1
    if not hostname or any(unicodedata.category(character).startswith("C") for character in hostname):
        invalid()
    header = part_pattern.search(title["content"])
    title_prefix = f"Random Test Fatal Report - {hostname} - "
    if header is None or not title["content"].startswith(title_prefix):
        invalid()
    section = title["content"][len(title_prefix) : header.start()]
    if not section:
        invalid()
    message, part = (int(value) for value in filename.groups())
    header_part, header_total = header.groups()
    header_part_number = int(header_part)
    header_total_number = int(header_total)
    if message != expected_message or part != expected_part or part != header_part_number or (message == 1 and section != "Summary"):
        invalid()
    if stream_total == 0:
        stream_total = header_total_number
    elif header_total_number != stream_total:
        invalid()
    print(f"stream={'Summary' if message == 1 else 'Test Case'} part={part}/{stream_total}")
    if part == stream_total:
        expected_message += 1
        expected_part = 1
        stream_total = 0
    else:
        expected_part += 1
if stream_total != 0:
    invalid()
PY
)"; then
    printf 'error: payload sequence is invalid\n' >&2
    exit 1
fi
readarray -t payload_identities <<< "${payload_identities_text}"
if [[ ${#payload_identities[@]} -ne ${#payloads[@]} ]]; then
    printf 'error: payload sequence is invalid\n' >&2
    exit 1
fi

cleanup_dir="$(mktemp -d "${TMPDIR:-/tmp}/send-to-feishu.XXXXXX")"
curl_config="${cleanup_dir}/curl.conf"
response_file="${cleanup_dir}/response.json"
status_file="${cleanup_dir}/status.txt"
curl_stderr="${cleanup_dir}/curl.stderr"
escaped_url="${FEISHU_WEBHOOK_URL//\\/\\\\}"
escaped_url="${escaped_url//\"/\\\"}"
umask 077
printf 'url = "%s"\n' "${escaped_url}" > "${curl_config}"
chmod 600 "${curl_config}"

# Validator exit codes (see validate_feishu_response.py): 0 accepted, 1 failure,
# 2 retryable rate-limit. We retry rate-limit responses with exponential backoff
# so a busy Feishu tenant recovers instead of leaving the delivery half-done.
validation_accepted=0
validation_failure=1
validation_rate_limited=2
max_rate_limit_retries=5
rate_limit_base_backoff=2

total="${#payloads[@]}"
for payload_index in "${!payloads[@]}"; do
    request_index=$((payload_index + 1))
    payload="${payloads[payload_index]}"
    payload_identity="${payload_identities[payload_index]}"

    attempt=0
    while true; do
        attempt=$((attempt + 1))

        curl \
            --config "${curl_config}" \
            --header 'Content-Type: application/json' \
            --data-binary "@${payload}" \
            --silent \
            --show-error \
            --retry 0 \
            --connect-timeout 10 \
            --max-time 30 \
            --output "${response_file}" \
            --write-out '%{http_code}' > "${status_file}" 2> "${curl_stderr}" &
        active_request_pid=$!
        if wait "${active_request_pid}"; then
            request_status=0
        else
            request_status=$?
        fi
        active_request_pid=""
        if [[ ${request_status} -ne 0 ]]; then
            printf 'error: request %d/%d %s transport=failed\n' "${request_index}" "${total}" "${payload_identity}" >&2
            exit 1
        fi
        http_status="$(<"${status_file}")"
        if validation_output="$(python3 "${validator}" --http-status "${http_status}" "${response_file}" 2>&1)"; then
            validation_status=${validation_accepted}
        else
            validation_status=$?
        fi

        if [[ ${validation_status} -eq ${validation_accepted} ]]; then
            break
        fi

        if [[ ${validation_status} -eq ${validation_rate_limited} && ${attempt} -le ${max_rate_limit_retries} ]]; then
            backoff=$((rate_limit_base_backoff * (1 << (attempt - 1))))
            printf 'rate limited on request %d/%d %s; retry %d/%d after %ds\n' \
                "${request_index}" "${total}" "${payload_identity}" "${attempt}" "${max_rate_limit_retries}" "${backoff}" >&2
            sleep "${backoff}"
            continue
        fi

        printf 'error: request %d/%d %s %s\n' "${request_index}" "${total}" "${payload_identity}" "${validation_output}" >&2
        exit 1
    done

    printf 'sent request %d/%d %s\n' "${request_index}" "${total}" "${payload_identity}"
    if [[ ${request_index} -lt ${total} ]]; then
        sleep 0.7
    fi
done
