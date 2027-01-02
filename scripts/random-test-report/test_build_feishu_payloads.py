#!/usr/bin/env python3

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import NamedTuple

from feishu_payload_test_support import parse_feishu_payload

SCRIPT = Path(__file__).with_name("build_feishu_payloads.py")
MAX_REQUEST_BYTES = 20_000
DEFAULT_HOST = "random-runner-01"
DEFAULT_HOST_PREFIX = "Hostname: random\\-runner\\-01\n\n"
FAULT_REPORT = "summary\n### Test Case `alpha`\na\n### Test Case `beta`\nb\n"
RACER_CONTENT = b"racer-owned-content"
FAULT_MODULE = """\
import os
from pathlib import Path

output_dir = Path(os.environ["FAIL_OUTPUT_DIR"]); event_file = Path(os.environ["EVENT_FILE"]); mode = os.environ["FAIL_MODE"]
operation_count = 0
original_link = os.link; original_replace = os.replace; original_write_bytes = Path.write_bytes

def write_bytes(path, data):
    global operation_count
    if mode == "write" and path.name.startswith("message-"):
        operation_count += 1
    if mode == "write" and operation_count == 2:
        raise OSError(f"injected second {mode} failure: {path.name}")
    return original_write_bytes(path, data)

def record(label):
    children = ",".join(sorted(path.name for path in output_dir.iterdir()))
    with event_file.open("a", encoding="utf-8") as stream:
        stream.write(f"{label}:{output_dir.stat().st_ino}:{children}\\n")

def replace(source, target):
    record("before")
    if mode.startswith("race-"):
        original_write_bytes(output_dir / mode[len("race-"):], b"racer-owned-content")
    if mode == "publication":
        raise OSError("injected directory publication failure")
    result = original_replace(source, target)
    record("after")
    return result

def link(source, target):
    global operation_count
    if mode == "legacy":
        operation_count += 1
        if operation_count == 2:
            original_write_bytes(Path(target), b"racer-owned-content")
    return original_link(source, target)

def legacy_hook(*args, **kwargs):
    raise AssertionError("legacy child rollback reached")

Path.write_bytes = write_bytes
os.link = link
os.replace = replace
if mode == "legacy":
    Path.unlink = legacy_hook
    os.lstat = legacy_hook
"""


class RunResult(NamedTuple):
    returncode: int
    stdout: str
    stderr: str
    files: tuple[tuple[str, bytes], ...]


class FaultResult(NamedTuple):
    process: RunResult
    events: tuple[str, ...]
    staging: tuple[str, ...]
    inodes: tuple[int, int]


def run_cli(report_bytes: bytes, hostname: str = DEFAULT_HOST, stale: bytes | None = None) -> RunResult:
    with tempfile.TemporaryDirectory() as temp_dir:
        root = Path(temp_dir)
        report = root / "report.md"
        output = root / "payloads"
        _ = report.write_bytes(report_bytes)
        output.mkdir()
        if stale is not None:
            _ = (output / "stale.json").write_bytes(stale)
        process = subprocess.run(
            [sys.executable, "-B", str(SCRIPT), "--hostname", hostname, str(report), str(output)],
            check=False,
            capture_output=True,
            text=True,
        )
        files = tuple((path.name, path.read_bytes()) for path in sorted(output.iterdir()))
        return RunResult(process.returncode, process.stdout, process.stderr, files)


def run_faulted_cli(mode: str) -> FaultResult:
    with tempfile.TemporaryDirectory() as temp_dir:
        root = Path(temp_dir)
        report = root / "report.md"
        output = root / "payloads"
        injection = root / "injection"
        event_file = root / "events"
        _ = report.write_text(FAULT_REPORT, encoding="utf-8")
        output.mkdir()
        initial_inode = output.stat().st_ino
        injection.mkdir()
        _ = (injection / "sitecustomize.py").write_text(FAULT_MODULE, encoding="utf-8")
        environment = os.environ.copy()
        environment.update({"FAIL_MODE": mode, "FAIL_OUTPUT_DIR": str(output), "EVENT_FILE": str(event_file), "PYTHONPATH": str(injection)})
        process = subprocess.run(
            [sys.executable, "-B", str(SCRIPT), "--hostname", DEFAULT_HOST, str(report), str(output)],
            check=False,
            capture_output=True,
            text=True,
            env=environment,
        )
        files = tuple((path.name, path.read_bytes()) for path in sorted(output.iterdir()))
        events = tuple(event_file.read_text(encoding="utf-8").splitlines()) if event_file.exists() else ()
        staging = tuple(path.name for path in root.glob(".feishu-payloads-*"))
        return FaultResult(RunResult(process.returncode, process.stdout, process.stderr, files), events, staging, (initial_inode, output.stat().st_ino))


def load_payload(payload_bytes: bytes):
    return parse_feishu_payload(payload_bytes)


def header(payload_bytes: bytes) -> str:
    return load_payload(payload_bytes)["card"]["header"]["title"]["content"]


def chunk(payload_bytes: bytes, hostname_prefix: str = DEFAULT_HOST_PREFIX) -> str:
    content = load_payload(payload_bytes)["card"]["body"]["elements"][0]["content"]
    if not content.startswith(hostname_prefix):
        raise AssertionError(content)
    return content[len(hostname_prefix) :]


def reconstruct_fenced(chunks: list[str], opener: str) -> str:
    delimiter = opener.split("text", 1)[0]
    recovered: list[str] = []
    for index, value in enumerate(chunks):
        if index:
            if not value.startswith(opener):
                raise AssertionError(value[:80])
            value = value[len(opener) :]
        if index + 1 < len(chunks):
            closer = f"\n{delimiter}\n"
            if not value.endswith(closer):
                raise AssertionError(value[-80:])
            value = value[: -len(closer)]
        recovered.append(value)
    return "".join(recovered)


class BuildFeishuPayloadsTest(unittest.TestCase):
    def test_exact_cards_preserve_order_isolation_and_escaping(self) -> None:
        # Given
        hostname = "runner_*[01]\\"
        summary = "# Summary Ω\n"
        alpha = (
            "### Test Case `alpha`\n```text\nquoted \"fatal\" \\ path\n"
            "### Test Case `fenced-decoy`\n```\n"
        )
        beta = "### Test Case `beta`\nemoji 🙂\n"

        # When
        result = run_cli((summary + alpha + beta).encode(), hostname)

        # Then
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual("wrote 3 payloads\n", result.stdout)
        self.assertEqual(
            ["message-0001-part-0001.json", "message-0002-part-0001.json", "message-0003-part-0001.json"],
            [name for name, _ in result.files],
        )
        host_prefix = "Hostname: runner\\_\\*\\[01\\]\\\\\n\n"
        expected_summary = {"msg_type": "interactive", "card": {"schema": "2.0", "header": {"title": {"tag": "plain_text", "content": f"Random Test Fatal Report - {hostname} - Summary (part 1/1)"}}, "body": {"elements": [{"tag": "markdown", "content": host_prefix + summary}]}}}
        self.assertEqual(json.dumps(expected_summary, ensure_ascii=False, separators=(",", ":")).encode(), result.files[0][1])
        self.assertEqual(alpha, chunk(result.files[1][1], host_prefix))
        self.assertEqual(beta, chunk(result.files[2][1], host_prefix))
        self.assertNotIn("fenced-decoy", " ".join(header(data) for _, data in result.files))

    def test_large_fenced_case_splits_losslessly_on_lines_and_unicode(self) -> None:
        # Given
        summary = "# Summary\n"
        lines = [("行" * 1_000) + "\n" for _ in range(6)]
        lines.insert(3, "### Test Case `inside-fence`\n")
        oversized_line = "界🙂\"\\" * 6_000
        large = "### Test Case `large`\n```text\n" + "".join(lines) + oversized_line + "\n```\n"
        small = "### Test Case `small`\nok\n"

        # When
        result = run_cli((summary + large + small).encode())

        # Then
        self.assertEqual(0, result.returncode, result.stderr)
        messages: dict[int, list[bytes]] = {}
        for name, data in result.files:
            message_index = int(name.split("-")[1])
            messages.setdefault(message_index, []).append(data)
            self.assertLess(len(data), MAX_REQUEST_BYTES)
            _ = load_payload(data)
        self.assertEqual([1, 2, 3], list(messages))
        self.assertEqual(1, len(messages[1]))
        self.assertGreater(len(messages[2]), 2)
        self.assertEqual(1, len(messages[3]))
        large_chunks = [chunk(data) for data in messages[2]]
        self.assertTrue(any(value.endswith("\n\n```\n") for value in large_chunks[:-1]))
        self.assertEqual(large, reconstruct_fenced(large_chunks, "```text\n"))
        self.assertEqual(small, chunk(messages[3][0]))
        self.assertEqual(summary, chunk(messages[1][0]))
        for index, data in enumerate(messages[2], 1):
            self.assertTrue(header(data).endswith(f"large (part {index}/{len(messages[2])})"))
        self.assertTrue(header(messages[1][0]).endswith("Summary (part 1/1)"))
        self.assertTrue(header(messages[3][0]).endswith("small (part 1/1)"))

    def test_rejects_malformed_duplicate_empty_missing_and_unclosed_cases(self) -> None:
        # Given
        reports = {
            "malformed": "summary\n### Test Case alpha\n### Test Case `ok`\n",
            "duplicate": "summary\n### Test Case `same`\na\n### Test Case `same`\nb\n",
            "empty": "summary\n### Test Case ``\n",
            "missing": "summary only\n",
            "unclosed": "summary\n```text\n### Test Case `hidden`\n",
        }

        # When / Then
        for name, report in reports.items():
            with self.subTest(name=name):
                result = run_cli(report.encode())
                self.assertEqual((1, (), ""), (result.returncode, result.files, result.stdout))

    def test_rejects_invalid_hostnames_without_output(self) -> None:
        # Given
        report = b"summary\n### Test Case `case`\nbody\n"

        # When / Then
        for hostname in ("", "two\nlines", "control\x01host", "界" * 85):
            with self.subTest(hostname=repr(hostname)):
                result = run_cli(report, hostname)
                self.assertEqual((1, ()), (result.returncode, result.files))

    def test_rejects_invalid_utf8_stale_output_and_late_preflight_failure(self) -> None:
        # Given / When
        invalid_utf8 = run_cli(b"summary\xff\n### Test Case `case`\n")
        stale = run_cli(b"summary\n### Test Case `case`\n", stale=b"keep")
        oversized_name = run_cli(("summary\n### Test Case `" + ("x" * 20_000) + "`\n").encode())

        # Then
        self.assertEqual((1, ()), (invalid_utf8.returncode, invalid_utf8.files))
        self.assertEqual((1, (("stale.json", b"keep"),)), (stale.returncode, stale.files))
        self.assertEqual((1, ()), (oversized_name.returncode, oversized_name.files))

    def test_rejects_missing_report_and_non_directory_output(self) -> None:
        # Given
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            missing_report = root / "missing.md"
            output_file = root / "output"
            _ = output_file.write_text("keep", encoding="utf-8")

            # When
            result = subprocess.run([sys.executable, "-B", str(SCRIPT), "--hostname", DEFAULT_HOST, str(missing_report), str(output_file)], check=False, capture_output=True, text=True)

            # Then
            self.assertEqual((1, "keep", ""), (result.returncode, output_file.read_text(encoding="utf-8"), result.stdout))

    def test_second_write_or_publication_failure_leaves_output_empty(self) -> None:
        # Given
        modes = ("write", "publication")

        # When / Then
        for mode in modes:
            with self.subTest(mode=mode):
                result = run_faulted_cli(mode)
                self.assertEqual(1, result.process.returncode)
                self.assertEqual((), result.process.files)
                self.assertEqual(result.inodes[0], result.inodes[1])
                self.assertEqual((), result.staging)

    def test_first_middle_last_child_racers_preserve_original_directory(self) -> None:
        # Given / When / Then
        for name in ("message-0001-part-0001.json", "message-0002-part-0001.json", "message-0003-part-0001.json"):
            with self.subTest(name=name):
                result = run_faulted_cli(f"race-{name}")
                self.assertEqual(1, result.process.returncode)
                self.assertEqual(((name, RACER_CONTENT),), result.process.files)
                self.assertEqual(result.inodes[0], result.inodes[1])
                self.assertEqual((), result.staging)

    def test_directory_replace_changes_inode_from_empty_to_complete(self) -> None:
        # Given / When
        result = run_faulted_cli("observe")

        # Then
        names = ",".join(name for name, _ in result.process.files)
        self.assertEqual((f"before:{result.inodes[0]}:", f"after:{result.inodes[1]}:{names}"), result.events)
        self.assertNotEqual(result.inodes[0], result.inodes[1])
        self.assertEqual((), result.staging)

    def test_legacy_child_rollback_hooks_are_unreachable(self) -> None:
        # Given / When
        result = run_faulted_cli("legacy")

        # Then
        self.assertEqual(0, result.process.returncode, result.process.stderr)
        self.assertNotIn("legacy child rollback reached", result.process.stderr)


if __name__ == "__main__":
    _ = unittest.main()
