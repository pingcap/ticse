#!/usr/bin/env python3

from __future__ import annotations

import json
import os
import socket
import subprocess
import tempfile
import threading
import unittest
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Generator, NamedTuple, final

from feishu_payload_test_support import parse_curl_receipt, parse_feishu_payload


SCRIPT = Path(__file__).with_name("send_to_feishu.sh")
SENTINEL_URL = "http://127.0.0.1/secret-webhook-sentinel"


class RunResult(NamedTuple):
    returncode: int
    stdout: str
    stderr: str


def payload(section: str, part: int = 1, total: int = 1) -> bytes:
    return json.dumps(
        {
            "msg_type": "interactive",
            "card": {
                "schema": "2.0",
                "header": {"title": {"tag": "plain_text", "content": f"Random Test Fatal Report - runner - {section} (part {part}/{total})"}},
                "body": {"elements": [{"tag": "markdown", "content": "Hostname: runner\n\nbody"}]},
            },
        }
    ).encode()


@contextmanager
def webhook(responses: list[tuple[int, bytes]]) -> Generator[tuple[str, list[bytes]], None, None]:
    received: list[bytes] = []

    @final
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            received.append(self.rfile.read(int(self.headers["Content-Length"])))
            status, body = responses[len(received) - 1]
            self.send_response(status)
            self.end_headers()
            _ = self.wfile.write(body)

        def _log_message(self: BaseHTTPRequestHandler, format: str, *arguments: object) -> None:
            del format, arguments

        log_message = _log_message

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/secret-webhook-sentinel", received
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


def run_cli(
    files: dict[str, bytes],
    url: str | None,
    path_prefix: Path | None = None,
    extra_environment: dict[str, str] | None = None,
) -> RunResult:
    with tempfile.TemporaryDirectory() as temp_dir:
        payload_dir = Path(temp_dir) / "payloads"
        payload_dir.mkdir()
        for name, content in files.items():
            _ = (payload_dir / name).write_bytes(content)
        environment = os.environ.copy()
        _ = environment.pop("FEISHU_WEBHOOK_URL", None)
        if url is not None:
            environment["FEISHU_WEBHOOK_URL"] = url
        if path_prefix is not None:
            environment["PATH"] = f"{path_prefix}:{environment['PATH']}"
        if extra_environment is not None:
            environment.update(extra_environment)
        process = subprocess.run([str(SCRIPT), str(payload_dir)], check=False, capture_output=True, text=True, env=environment)
        return RunResult(process.returncode, process.stdout, process.stderr)


def payload_files() -> dict[str, bytes]:
    return {
        "message-0001-part-0001.json": payload("Summary"),
        "message-0002-part-0001.json": payload("alpha"),
        "message-0003-part-0001.json": payload("beta"),
    }


class SendToFeishuTest(unittest.TestCase):
    def test_sends_payloads_in_global_order_with_pacing_and_safe_output(self) -> None:
        # Given
        with tempfile.TemporaryDirectory() as temp_dir, webhook([(200, b'{"code":0}')] * 3) as (url, received):
            sleep_log = Path(temp_dir) / "sleep.log"
            fake_sleep = Path(temp_dir) / "sleep"
            _ = fake_sleep.write_text('#!/usr/bin/env bash\nprintf "%s\\n" "$1" >> "$SLEEP_LOG"\n', encoding="utf-8")
            fake_sleep.chmod(0o755)

            # When
            result = run_cli(payload_files(), url, Path(temp_dir), {"SLEEP_LOG": str(sleep_log)})

            # Then
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual(list(payload_files().values()), received)
            self.assertEqual(["0.7", "0.7"], sleep_log.read_text(encoding="utf-8").splitlines())
            self.assertEqual(
                "sent request 1/3 stream=Summary part=1/1\n"
                +
                "sent request 2/3 stream=Test Case part=1/1\n"
                +
                "sent request 3/3 stream=Test Case part=1/1\n",
                result.stdout,
            )
            self.assertNotIn(url, result.stdout + result.stderr)

    def test_stops_globally_on_rejected_http_or_response(self) -> None:
        # Given / When / Then
        for response in ((500, b'{"code":0}'), (200, b'{"code":9499,"msg":"Bad Request"}'), (200, b"not json")):
            with self.subTest(response=response), webhook([(200, b'{"code":0}'), response, (200, b'{"code":0}')]) as (url, received):
                result = run_cli(payload_files(), url)
                self.assertEqual(1, result.returncode)
                self.assertEqual(list(payload_files().values())[:2], received)
                self.assertIn("request 2/3 stream=Test Case part=1/1", result.stderr)
                self.assertNotIn(url, result.stdout + result.stderr)

    def test_retries_rate_limited_payload_with_exponential_backoff_then_continues(self) -> None:
        # Given: payload 1 is rate-limited twice, then succeeds; payloads 2 and 3
        # succeed on the first attempt.
        rate_limited = (200, b'{"code":11232,"msg":"frequency limited psm[lark.oapi.app_platform_runtime]appID[1500]"}')
        responses = [rate_limited, rate_limited, (200, b'{"code":0}'), (200, b'{"code":0}'), (200, b'{"code":0}')]
        with tempfile.TemporaryDirectory() as temp_dir, webhook(responses) as (url, received):
            sleep_log = Path(temp_dir) / "sleep.log"
            fake_sleep = Path(temp_dir) / "sleep"
            _ = fake_sleep.write_text('#!/usr/bin/env bash\nprintf "%s\\n" "$1" >> "$SLEEP_LOG"\n', encoding="utf-8")
            fake_sleep.chmod(0o755)

            # When
            result = run_cli(payload_files(), url, Path(temp_dir), {"SLEEP_LOG": str(sleep_log)})

            # Then
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual(5, len(received))
            files = payload_files()
            summary_payload = files["message-0001-part-0001.json"]
            expected_received = [
                summary_payload,
                summary_payload,
                summary_payload,
                files["message-0002-part-0001.json"],
                files["message-0003-part-0001.json"],
            ]
            self.assertEqual(expected_received, received)
            self.assertEqual(["2", "4", "0.7", "0.7"], sleep_log.read_text(encoding="utf-8").splitlines())
            self.assertIn("rate limited on request 1/3 stream=Summary part=1/1; retry 1/5 after 2s", result.stderr)
            self.assertIn("rate limited on request 1/3 stream=Summary part=1/1; retry 2/5 after 4s", result.stderr)
            self.assertEqual(
                "sent request 1/3 stream=Summary part=1/1\n"
                +
                "sent request 2/3 stream=Test Case part=1/1\n"
                +
                "sent request 3/3 stream=Test Case part=1/1\n",
                result.stdout,
            )
            self.assertNotIn(url, result.stdout + result.stderr)

    def test_rate_limit_retries_exhausted_aborts_after_five_backoffs(self) -> None:
        # Given: every response rate-limits. The first payload burns all 5
        # retries (6 attempts total) and the script aborts.
        rate_limited = (200, b'{"code":11232,"msg":"frequency limited"}')
        with tempfile.TemporaryDirectory() as temp_dir, webhook([rate_limited] * 6) as (url, received):
            sleep_log = Path(temp_dir) / "sleep.log"
            fake_sleep = Path(temp_dir) / "sleep"
            _ = fake_sleep.write_text('#!/usr/bin/env bash\nprintf "%s\\n" "$1" >> "$SLEEP_LOG"\n', encoding="utf-8")
            fake_sleep.chmod(0o755)

            # When
            result = run_cli(payload_files(), url, Path(temp_dir), {"SLEEP_LOG": str(sleep_log)})

            # Then
            self.assertEqual(1, result.returncode)
            self.assertEqual(6, len(received))
            self.assertEqual(["2", "4", "8", "16", "32"], sleep_log.read_text(encoding="utf-8").splitlines())
            self.assertIn("retry 5/5 after 32s", result.stderr)
            self.assertIn("error: request 1/3 stream=Summary part=1/1", result.stderr)
            self.assertIn("code=11232", result.stderr)
            self.assertNotIn(url, result.stdout + result.stderr)

    def test_sends_summary_named_test_case_in_message_order(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir, webhook([(200, b'{"code":0}')] * 3) as (url, received):
            sleep_log = Path(temp_dir) / "sleep.log"
            fake_sleep = Path(temp_dir) / "sleep"
            _ = fake_sleep.write_text('#!/usr/bin/env bash\nprintf "%s\\n" "$1" >> "$SLEEP_LOG"\n', encoding="utf-8")
            fake_sleep.chmod(0o755)
            files = {
                "message-0001-part-0001.json": payload("Summary"),
                "message-0002-part-0001.json": payload("Summary"),
                "message-0003-part-0001.json": payload("alpha - Summary"),
            }
            result = run_cli(files, url, Path(temp_dir), {"SLEEP_LOG": str(sleep_log)})
            headers = [parse_feishu_payload(item)["card"]["header"]["title"]["content"] for item in received]
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual(
                [
                    "Random Test Fatal Report - runner - Summary (part 1/1)",
                    "Random Test Fatal Report - runner - Summary (part 1/1)",
                    "Random Test Fatal Report - runner - alpha - Summary (part 1/1)",
                ],
                headers,
            )
            self.assertEqual(["0.7", "0.7"], sleep_log.read_text(encoding="utf-8").splitlines())

    def test_preflight_rejects_incomplete_misaligned_and_unexpected_payloads_without_requests(self) -> None:
        # Given / When / Then
        invalid_sets = (
            {"message-0001-part-0002.json": payload("alpha", 2, 2)},
            {"message-0001-part-0001.json": payload("alpha")},
            {"message-0001-part-0001.json": payload("alpha - Summary")},
            {"message-0001-part-0001.json": payload("Summary", 1, 2), "message-0002-part-0001.json": payload("alpha")},
            {"message-0001-part-0001.json": payload("Summary", 2, 2)},
            {"message-0001-part-0001.json": b"{}"},
            {**payload_files(), "unexpected.json": payload("ignored")},
        )
        for files in invalid_sets:
            with self.subTest(files=files), webhook([(200, b'{"code":0}')] * 3) as (url, received):
                result = run_cli(files, url)
                self.assertEqual(1, result.returncode)
                self.assertEqual([], received)
                self.assertEqual("", result.stdout)
                self.assertIn("payload sequence is invalid", result.stderr)
                self.assertNotIn(url, result.stdout + result.stderr)

    def test_rejects_bad_inputs_and_connection_failure_without_secret(self) -> None:
        # Given / When / Then
        bad_cases: tuple[tuple[str | None, dict[str, bytes]], ...] = (
            (None, payload_files()),
            ("ftp://invalid", payload_files()),
            ("http://good\nretry = 99", payload_files()),
            (SENTINEL_URL, {}),
            (SENTINEL_URL, {"only.json": payload("bad")}),
        )
        for url, files in bad_cases:
            with self.subTest(url=url, files=files):
                result = run_cli(files, url)
                self.assertEqual(1, result.returncode)
                self.assertNotIn(SENTINEL_URL, result.stdout + result.stderr)
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            result = run_cli(payload_files(), f"http://127.0.0.1:{probe.getsockname()[1]}/secret-webhook-sentinel")
        self.assertEqual(1, result.returncode)
        self.assertIn("request 1/3", result.stderr)
        with tempfile.TemporaryDirectory() as temp_dir:
            fake_curl = Path(temp_dir) / "curl"
            _ = fake_curl.write_text("#!/usr/bin/env bash\nexit 7\n", encoding="utf-8")
            fake_curl.chmod(0o755)
            result = run_cli(payload_files(), SENTINEL_URL, Path(temp_dir))
        self.assertEqual(1, result.returncode)
        self.assertIn("request 1/3", result.stderr)
        self.assertNotIn(SENTINEL_URL, result.stdout + result.stderr)

    def test_uses_private_config_and_required_curl_flags(self) -> None:
        # Given
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            record = root / "curl-record.json"
            fake_curl = root / "curl"
            _ = fake_curl.write_text(
                "#!/usr/bin/env python3\nimport json, os, pathlib, sys\nargs = sys.argv[1:]\nconfig = pathlib.Path(args[args.index('--config') + 1])\noutput = pathlib.Path(args[args.index('--output') + 1])\npathlib.Path(os.environ['CURL_RECORD']).write_text(json.dumps({'args': args, 'mode': oct(config.stat().st_mode & 0o777), 'config': config.read_text(), 'parent': str(config.parent)}))\noutput.write_text('{\\\"code\\\":0}')\nprint('200', end='')\n",
                encoding="utf-8",
            )
            fake_curl.chmod(0o755)
            injected_url = 'http://example.test/"x'
            stale = root / "send-to-feishu.stale"
            stale.mkdir()

            # When
            result = run_cli({"message-0001-part-0001.json": payload("Summary")}, injected_url, root, {"CURL_RECORD": str(record), "TMPDIR": str(root)})

            # Then
            receipt = parse_curl_receipt(record.read_bytes())
            self.assertEqual(0, result.returncode, result.stderr)
            self.assertEqual("0o600", receipt.mode)
            self.assertEqual('url = "http://example.test/\\"x"\n', receipt.config)
            self.assertNotIn(injected_url, "\n".join(receipt.args))
            self.assertIn("--silent\n--show-error\n--retry\n0\n--connect-timeout\n10\n--max-time\n30", "\n".join(receipt.args))
            self.assertIn("Content-Type: application/json", receipt.args)
            self.assertIn("--data-binary", receipt.args)
            self.assertFalse(Path(receipt.parent).exists())
            self.assertTrue(stale.exists())

    def test_interrupt_cleans_temporary_curl_files(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            record = root / "curl-parent"
            fake_curl = root / "curl"
            _ = fake_curl.write_text(
                "#!/usr/bin/env bash\nwhile [[ $# -gt 0 ]]; do\n  if [[ $1 == --config ]]; then dirname \"$2\" > \"$CURL_PARENT\"; shift 2; continue; fi\n  shift\ndone\nkill -TERM \"$PPID\"\nexit 7\n",
                encoding="utf-8",
            )
            fake_curl.chmod(0o755)
            result = run_cli({"message-0001-part-0001.json": payload("Summary")}, SENTINEL_URL, root, {"CURL_PARENT": str(record), "TMPDIR": str(root)})
            self.assertNotEqual(0, result.returncode)
            self.assertFalse(Path(record.read_text(encoding="utf-8").strip()).exists())


if __name__ == "__main__":
    _ = unittest.main()
