#!/usr/bin/env python3
"""Update PR checklist Tests subsection(s) for TiKV/CSE PR bodies.

This script is automation-only:
- Update Unit test subsection when unit args are provided.
- Update Manual test subsection when Grafana args are provided.

At least one subsection update must be requested in each invocation.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path


def run(cmd: list[str]) -> str:
    proc = subprocess.run(cmd, check=False, text=True, capture_output=True)
    if proc.returncode != 0:
        raise RuntimeError(
            f"command failed: {' '.join(cmd)}\nstdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
        )
    return proc.stdout


def fetch_pr_snapshot(repo: str, pr: int) -> tuple[str, str]:
    raw = run(
        [
            "gh",
            "pr",
            "view",
            str(pr),
            "--repo",
            repo,
            "--json",
            "body,updatedAt",
        ]
    )
    payload = json.loads(raw)
    return payload.get("body", ""), payload.get("updatedAt", "")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Update PR Tests checklist subsection(s)")
    parser.add_argument("--repo", default="tidbcloud/cloud-storage-engine")
    parser.add_argument("--pr", required=True, type=int)

    parser.add_argument(
        "--unit-skill-command",
        help="Slash command line, e.g. '> /write-metrics-unit-tests 4723'",
    )
    parser.add_argument(
        "--unit-test-command",
        default="./scripts/test -p tikv --lib coprocessor::remote_dispatcher::tests:: -- --nocapture",
    )
    parser.add_argument(
        "--unit-test",
        action="append",
        default=[],
        help="Fully-qualified unit test name. Can be repeated.",
    )

    parser.add_argument(
        "--grafana-skill-command",
        help="Slash command line, e.g. '> /check-metrics-grafana 4723'",
    )
    parser.add_argument(
        "--grafana-screenshot-url",
        action="append",
        default=[],
        help="Uploaded image URL for checklist screenshot. Can be repeated.",
    )

    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument(
        "--strict-concurrency-check",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "Abort when PR Tests block changed concurrently between read and write. "
            "Use --no-strict-concurrency-check to force overwrite."
        ),
    )
    return parser.parse_args()


def validate_args(args: argparse.Namespace) -> None:
    if not args.unit_skill_command and not args.grafana_skill_command:
        raise RuntimeError(
            "at least one update target is required: --unit-skill-command or --grafana-skill-command"
        )


def extract_uploaded_images(body: str) -> list[str]:
    urls = re.findall(r"https://github\.com/user-attachments/assets/[0-9A-Za-z\-]+", body)
    seen = set()
    out: list[str] = []
    for url in urls:
        if url in seen:
            continue
        seen.add(url)
        out.append(url)
    return out


def locate_tests_block(lines: list[str]) -> tuple[int, int]:
    start = None
    for idx, line in enumerate(lines):
        if re.match(r"^- \[[ xX]\] Tests \(At least one of them must be included\.\)$", line):
            start = idx
            break
    if start is None:
        raise RuntimeError("cannot find tests checklist block start")

    end = None
    for idx in range(start + 1, len(lines)):
        if re.match(r"^- \[[ xX]\] ", lines[idx]):
            end = idx
            break
    if end is None:
        end = len(lines)
    return start, end


def extract_tests_block(body: str) -> list[str]:
    lines = body.replace("\r\n", "\n").split("\n")
    start, end = locate_tests_block(lines)
    return lines[start:end]


def replace_subsection(
    tests_block_lines: list[str],
    subsection_re: str,
    new_subsection_lines: list[str],
) -> list[str]:
    start = None
    for idx, line in enumerate(tests_block_lines):
        if re.match(subsection_re, line):
            start = idx
            break

    if start is None:
        insert_at = len(tests_block_lines)
        for idx, line in enumerate(tests_block_lines):
            if re.match(r"^  - \[[ xX]\] No code$", line):
                insert_at = idx
                break
        return tests_block_lines[:insert_at] + new_subsection_lines + tests_block_lines[insert_at:]

    end = len(tests_block_lines)
    for idx in range(start + 1, len(tests_block_lines)):
        if re.match(r"^  - \[[ xX]\] ", tests_block_lines[idx]):
            end = idx
            break
    return tests_block_lines[:start] + new_subsection_lines + tests_block_lines[end:]


def build_unit_subsection(unit_skill_cmd: str, unit_test_cmd: str, unit_tests: list[str]) -> list[str]:
    out = [
        "  - [x] Unit test",
        "    - Unit test command (write-metrics-unit-tests skill):",
        f"      `{unit_skill_cmd}`",
        "    - Unit test command:",
        f"      `{unit_test_cmd}`",
        "    - Unit test checklist:",
    ]
    if unit_tests:
        for test_name in unit_tests:
            out.append(f"      - [x] `{test_name}`")
    else:
        out.append("      - [x] `coprocessor::remote_dispatcher::tests::(covered by command output)`")
    return out


def build_manual_subsection(manual_skill_cmd: str, screenshot_urls: list[str]) -> list[str]:
    out = [
        "  - [x] Manual test (add detailed scripts or steps below)",
        "    - Manual test command (check-metrics-grafana skill):",
        f"      `{manual_skill_cmd}`",
        "    - Uploaded screenshots:",
    ]
    for idx, url in enumerate(screenshot_urls, 1):
        out.append(f"      - ![Grafana check screenshot {idx}]({url})")
    return out


def update_tests_block(
    body: str,
    unit_sub: list[str] | None,
    manual_sub: list[str] | None,
) -> str:
    lines = body.replace("\r\n", "\n").split("\n")
    start, end = locate_tests_block(lines)
    tests_block = lines[start:end]

    tests_block[0] = "- [x] Tests (At least one of them must be included.)"

    if unit_sub is not None:
        tests_block = replace_subsection(
            tests_block,
            r"^  - \[[ xX]\] Unit test$",
            unit_sub,
        )

    if manual_sub is not None:
        tests_block = replace_subsection(
            tests_block,
            r"^  - \[[ xX]\] Manual test \(add detailed scripts or steps below\)$",
            manual_sub,
        )

    out_lines = lines[:start] + tests_block + lines[end:]
    return "\n".join(out_lines).rstrip() + "\n"


def main() -> int:
    args = parse_args()
    validate_args(args)

    initial_body, initial_updated_at = fetch_pr_snapshot(args.repo, args.pr)
    latest_body, latest_updated_at = fetch_pr_snapshot(args.repo, args.pr)

    if args.strict_concurrency_check and initial_updated_at != latest_updated_at:
        initial_tests = extract_tests_block(initial_body)
        latest_tests = extract_tests_block(latest_body)
        if initial_tests != latest_tests:
            raise RuntimeError(
                "PR Tests block changed concurrently; rerun to avoid overwriting others' updates "
                "(or pass --no-strict-concurrency-check)"
            )

    unit_sub = None
    if args.unit_skill_command:
        unit_sub = build_unit_subsection(
            unit_skill_cmd=args.unit_skill_command,
            unit_test_cmd=args.unit_test_command,
            unit_tests=args.unit_test,
        )

    manual_sub = None
    screenshot_urls = list(args.grafana_screenshot_url)
    if args.grafana_skill_command:
        if not screenshot_urls:
            screenshot_urls = extract_uploaded_images(latest_body)
        if not screenshot_urls:
            raise RuntimeError(
                "grafana subsection update requires uploaded screenshots; pass --grafana-screenshot-url or pre-upload images to PR body"
            )
        manual_sub = build_manual_subsection(
            manual_skill_cmd=args.grafana_skill_command,
            screenshot_urls=screenshot_urls,
        )

    new_body = update_tests_block(
        body=latest_body,
        unit_sub=unit_sub,
        manual_sub=manual_sub,
    )

    if args.dry_run:
        sys.stdout.write(new_body)
        return 0

    with tempfile.NamedTemporaryFile("w", delete=False, encoding="utf-8") as temp_file:
        temp_file.write(new_body)
        tmp_path = Path(temp_file.name)

    run(
        [
            "gh",
            "pr",
            "edit",
            str(args.pr),
            "--repo",
            args.repo,
            "--body-file",
            str(tmp_path),
        ]
    )

    updated_sections: list[str] = []
    if unit_sub is not None:
        updated_sections.append("unit")
    if manual_sub is not None:
        updated_sections.append("grafana")

    print(f"Updated PR checklist tests subsection(s): {','.join(updated_sections)} for {args.repo}#{args.pr}")
    if screenshot_urls:
        print(f"Screenshot URLs used: {', '.join(screenshot_urls)}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as err:
        print(str(err), file=sys.stderr)
        raise SystemExit(2)
