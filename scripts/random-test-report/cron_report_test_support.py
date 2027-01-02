from __future__ import annotations

import os
import subprocess
import tempfile
import threading
import unittest
from collections.abc import Callable, Sequence
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Final, Generator, NamedTuple, Tuple, final


SCRIPT_DIR: Final = Path(__file__).resolve().parent
SCRIPT: Final = SCRIPT_DIR / "cron-report.sh"
ENV_FILE: Final = SCRIPT_DIR / ".env"
SUCCESS: Final = (200, b'{"code":0}')
WebhookResponse = Tuple[int, bytes]


class RunResult(NamedTuple):
    returncode: int
    stdout: str
    stderr: str


class BlockedWebhook(NamedTuple):
    url: str
    received: list[bytes]
    request_received: threading.Event
    release_response: threading.Event
    events: list[str]


@contextmanager
def webhook(
    responses: Sequence[WebhookResponse],
    observer: Callable[[bytes], None] | None = None,
) -> Generator[tuple[str, list[bytes]], None, None]:
    received: list[bytes] = []

    @final
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            body = self.rfile.read(int(self.headers["Content-Length"]))
            received.append(body)
            if observer is not None:
                observer(body)
            status, response = responses[len(received) - 1]
            self.send_response(status)
            self.end_headers()
            _ = self.wfile.write(response)

        def _log_message(self: BaseHTTPRequestHandler, format: str, *args: object) -> None:
            del format, args

        log_message = _log_message

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, name="cron-report-webhook")
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/webhook", received
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


@contextmanager
def blocked_webhook() -> Generator[BlockedWebhook, None, None]:
    received: list[bytes] = []
    request_received = threading.Event()
    release_response = threading.Event()
    events: list[str] = []

    @final
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            received.append(self.rfile.read(int(self.headers["Content-Length"])))
            events.append("request-recorded")
            _ = request_received.set()
            _ = release_response.wait()
            events.append("response-released")
            try:
                self.send_response(200)
                self.end_headers()
                _ = self.wfile.write(b'{"code":0}')
            except (BrokenPipeError, ConnectionResetError):
                return

        def _log_message(self: BaseHTTPRequestHandler, format: str, *args: object) -> None:
            del format, args

        log_message = _log_message

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, name="cron-report-webhook")
    thread.start()
    try:
        yield BlockedWebhook(
            f"http://127.0.0.1:{server.server_port}/webhook",
            received,
            request_received,
            release_response,
            events,
        )
    finally:
        release_response.set()
        server.shutdown()
        thread.join()
        server.server_close()


class CronReportTestCase(unittest.TestCase):
    @final
    def __init__(self, methodName: str = "runTest") -> None:
        super().__init__(methodName)
        self.temporary_directory: tempfile.TemporaryDirectory[str] = tempfile.TemporaryDirectory()
        self.root: Path = Path(self.temporary_directory.name)
        self.logs_root: Path = self.root
        self.bin_dir: Path = self.root
        self.unrelated_cwd: Path = self.root
        self.hostname_log: Path = self.root
        self.date_log: Path = self.root
        self.sleep_log: Path = self.root
        self.original_env: bytes | None = None

    @final
    def set_up(self: CronReportTestCase) -> None:
        self.temporary_directory.cleanup()
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary_directory.name)
        self.logs_root = self.root / "logs"
        self.logs_root.mkdir()
        self.bin_dir = self.root / "bin"
        self.bin_dir.mkdir()
        self.unrelated_cwd = self.root / "unrelated-cwd"
        self.unrelated_cwd.mkdir()
        self.hostname_log = self.root / "hostname.log"
        self.date_log = self.root / "date.log"
        self.sleep_log = self.root / "sleep.log"
        self.original_env = ENV_FILE.read_bytes() if ENV_FILE.exists() else None
        self.write_executable(
            "hostname",
            "#!/usr/bin/env bash\nprintf '%s\\n' \"$HOSTNAME_OUTPUT\"\nprintf 'called\\n' >> \"$HOSTNAME_LOG\"\n",
        )
        date_script = """#!/usr/bin/env bash
printf '%s\n' "$*" >> "$DATE_LOG"
if [[ "${TZ:-}" == 'Asia/Shanghai' ]]; then
    printf '2026-08-10\n'
else
    printf '2026-08-09\n'
fi
"""
        self.write_executable("date", date_script)
        self.write_executable(
            "sleep",
            "#!/usr/bin/env bash\nprintf '%s\\n' \"$1\" >> \"$SLEEP_LOG\"\n",
        )

    setUp: Callable[[CronReportTestCase], None] = set_up

    @final
    def tear_down(self: CronReportTestCase) -> None:
        if self.original_env is None:
            ENV_FILE.unlink(missing_ok=True)
        else:
            _ = ENV_FILE.write_bytes(self.original_env)
        self.temporary_directory.cleanup()

    tearDown: Callable[[CronReportTestCase], None] = tear_down

    def write_executable(self, name: str, content: str) -> None:
        path = self.bin_dir / name
        _ = path.write_text(content, encoding="utf-8")
        _ = path.chmod(0o755)

    def write_env(self, url: str, logs_root: Path | None = None) -> None:
        selected_root = logs_root if logs_root is not None else self.logs_root
        _ = ENV_FILE.write_text(
            f"FEISHU_WEBHOOK_URL={url}\nRANDOM_TEST_LOGS_PATH={selected_root}\n",
            encoding="utf-8",
        )

    def create_run(
        self,
        case: str,
        timestamp: str = "20260809-120000",
        error_text: str = "",
        logs_root: Path | None = None,
    ) -> Path:
        selected_root = logs_root if logs_root is not None else self.logs_root
        error_log = selected_root / f"{case}-logs-{timestamp}-deadbeef/error-logs/error.log"
        error_log.parent.mkdir(parents=True)
        _ = error_log.write_text(error_text, encoding="utf-8")
        return error_log

    def run_script(self, environment: dict[str, str] | None = None, *arguments: str) -> RunResult:
        variables = os.environ.copy()
        _ = variables.pop("FEISHU_WEBHOOK_URL", None)
        _ = variables.pop("RANDOM_TEST_LOGS_PATH", None)
        _ = variables.pop("CRON_TZ", None)
        _ = variables.pop("TZ", None)
        variables.update(
            {
                "DATE_LOG": str(self.date_log),
                "HOSTNAME_LOG": str(self.hostname_log),
                "HOSTNAME_OUTPUT": "random-runner-01",
                "PATH": f"{self.bin_dir}:{variables['PATH']}",
                "SLEEP_LOG": str(self.sleep_log),
                "TMPDIR": str(self.root),
            }
        )
        if environment is not None:
            variables.update(environment)
        process = subprocess.run(
            [str(SCRIPT), *arguments],
            cwd=self.unrelated_cwd,
            env=variables,
            check=False,
            capture_output=True,
            text=True,
        )
        return RunResult(process.returncode, process.stdout, process.stderr)

    def run_exported(self, url: str, *arguments: str, extra: dict[str, str] | None = None) -> RunResult:
        environment = {
            "FEISHU_WEBHOOK_URL": url,
            "RANDOM_TEST_LOGS_PATH": str(self.logs_root),
        }
        if extra is not None:
            environment.update(extra)
        return self.run_script(environment, *arguments)

    def start_exported(self, url: str, *arguments: str) -> subprocess.Popen[str]:
        variables = os.environ.copy()
        _ = variables.pop("CRON_TZ", None)
        _ = variables.pop("TZ", None)
        variables.update(
            {
                "DATE_LOG": str(self.date_log),
                "FEISHU_WEBHOOK_URL": url,
                "HOSTNAME_LOG": str(self.hostname_log),
                "HOSTNAME_OUTPUT": "random-runner-01",
                "PATH": f"{self.bin_dir}:{variables['PATH']}",
                "RANDOM_TEST_LOGS_PATH": str(self.logs_root),
                "SLEEP_LOG": str(self.sleep_log),
                "TMPDIR": str(self.root),
            }
        )
        return subprocess.Popen(
            [str(SCRIPT), *arguments],
            cwd=self.unrelated_cwd,
            env=variables,
            start_new_session=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    def reports(self) -> list[Path]:
        return sorted(self.logs_root.glob("random-report-*.md"))

    def hostname_lookups(self) -> int:
        if not self.hostname_log.exists():
            return 0
        return self.hostname_log.read_text(encoding="utf-8").count("called\n")

    def sleep_calls(self) -> list[str]:
        if not self.sleep_log.exists():
            return []
        return self.sleep_log.read_text(encoding="utf-8").splitlines()

    def assert_no_transients(self) -> None:
        self.assertEqual([], list(self.root.glob("random-test-feishu-payloads.*")))
        self.assertEqual([], list(self.root.glob("send-to-feishu.*")))

    def assert_runtime_teardown(self) -> None:
        self.assert_no_transients()
        self.assertFalse(any(thread.name == "cron-report-webhook" for thread in threading.enumerate()))
