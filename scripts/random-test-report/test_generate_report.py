from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from typing import final


SCRIPT = Path(__file__).resolve().with_name("generate_report.sh")


@final
class GenerateReportScriptTest(unittest.TestCase):
    def __init__(self, methodName: str = "runTest") -> None:
        super().__init__(methodName)
        self.temporary_directory: tempfile.TemporaryDirectory[str] = tempfile.TemporaryDirectory()
        self.logs_root: Path = Path(self.temporary_directory.name) / "logs"
        self.logs_root.mkdir()
        self.addCleanup(self.temporary_directory.cleanup)

    def create_run(self, case: str, timestamp: str) -> None:
        error_log = self.logs_root / f"{case}-logs-{timestamp}-deadbeef/error-logs/error.log"
        error_log.parent.mkdir(parents=True)
        error_log.touch()

    def run_script(self, *arguments: str, cwd: str | Path | None = None, path: str | None = None) -> subprocess.CompletedProcess[str]:
        environment = os.environ.copy()
        environment["RANDOM_TEST_LOGS_PATH"] = str(self.logs_root)
        if path is not None:
            environment["PATH"] = path
        return subprocess.run(
            [str(SCRIPT), *arguments],
            cwd=cwd,
            env=environment,
            capture_output=True,
            check=False,
            text=True,
        )

    def assert_report(self, result: subprocess.CompletedProcess[str]) -> str:
        self.assertEqual(0, result.returncode, result.stderr)
        report_path = Path(result.stdout.strip())
        self.assertEqual(f"{report_path}\n", result.stdout)
        self.assertTrue(report_path.is_file())
        return report_path.read_text(encoding="utf-8")

    def test_defaults_to_the_previous_local_day(self) -> None:
        self.create_run("case", "20260809-120000")
        self.create_run("case", "20260810-120000")
        fake_bin = Path(self.temporary_directory.name) / "bin"
        fake_bin.mkdir()
        fake_date = fake_bin / "date"
        _ = fake_date.write_text("#!/usr/bin/env bash\nprintf '2026-08-09\\n'\n", encoding="utf-8")
        fake_date.chmod(0o755)

        report = self.assert_report(self.run_script(path=f"{fake_bin}:{os.environ['PATH']}"))

        self.assertIn("`2026-08-09 00:00:00` ~ `2026-08-09 23:59:59`", report)
        self.assertIn("Total run directories parsed: `1`", report)

    def test_forwards_only_a_since_bound(self) -> None:
        self.create_run("case", "20260809-120000")

        report = self.assert_report(self.run_script("--since", "2026-08-09 00:00:00"))

        self.assertIn("`2026-08-09 00:00:00` ~ `latest`", report)

    def test_forwards_only_an_until_bound(self) -> None:
        self.create_run("case", "20260809-120000")

        report = self.assert_report(self.run_script("--until", "2026-08-09 23:59:59"))

        self.assertIn("`beginning` ~ `2026-08-09 23:59:59`", report)

    def test_forwards_two_explicit_bounds_from_an_unrelated_cwd(self) -> None:
        self.create_run("case", "20260809-120000")

        report = self.assert_report(
            self.run_script(
                "--since",
                "2026-08-09 00:00:00",
                "--until",
                "2026-08-09 23:59:59",
                cwd="/tmp",
            )
        )

        self.assertIn("`2026-08-09 00:00:00` ~ `2026-08-09 23:59:59`", report)

    def test_help_succeeds(self) -> None:
        result = self.run_script("--help")

        self.assertEqual(0, result.returncode)
        self.assertIn("Usage:", result.stdout)
        self.assertEqual("", result.stderr)

    def test_rejects_unknown_options_and_missing_values_before_generation(self) -> None:
        self.create_run("case", "20260809-120000")

        for arguments in (("--unknown",), ("--since",), ("--until",)):
            with self.subTest(arguments=arguments):
                result = self.run_script(*arguments)
                self.assertNotEqual(0, result.returncode)
                self.assertEqual("", result.stdout)
                self.assertEqual([], list(self.logs_root.glob("random-report-*.md")))

    def test_preserves_malformed_time_failure_without_a_report(self) -> None:
        self.create_run("case", "20260809-120000")

        result = self.run_script("--since", "not-a-time")

        self.assertNotEqual(0, result.returncode)
        self.assertIn("unsupported time format", result.stderr)
        self.assertEqual([], list(self.logs_root.glob("random-report-*.md")))

    def test_rejects_an_option_instead_of_a_missing_value_before_generation(self) -> None:
        self.create_run("case", "20260809-120000")

        result = self.run_script("--since", "--until", "2026-08-09 23:59:59")

        self.assertNotEqual(0, result.returncode)
        self.assertIn("--since requires an absolute time", result.stderr)
        self.assertEqual("", result.stdout)
        self.assertEqual([], list(self.logs_root.glob("random-report-*.md")))

    def test_rejects_an_empty_since_value_before_generation(self) -> None:
        self.create_run("case", "20260809-120000")

        result = self.run_script("--since", "")

        self.assertNotEqual(0, result.returncode)
        self.assertIn("--since requires an absolute time", result.stderr)
        self.assertEqual("", result.stdout)
        self.assertEqual([], list(self.logs_root.glob("random-report-*.md")))

    def test_rejects_an_empty_until_value_before_generation(self) -> None:
        self.create_run("case", "20260809-120000")

        result = self.run_script("--until", "")

        self.assertNotEqual(0, result.returncode)
        self.assertIn("--until requires an absolute time", result.stderr)
        self.assertEqual("", result.stdout)
        self.assertEqual([], list(self.logs_root.glob("random-report-*.md")))

    def test_preserves_reversed_range_failure_without_a_report(self) -> None:
        self.create_run("case", "20260809-120000")

        result = self.run_script(
            "--since",
            "2026-08-10 00:00:00",
            "--until",
            "2026-08-09 23:59:59",
        )

        self.assertNotEqual(0, result.returncode)
        self.assertIn("--since must be earlier", result.stderr)
        self.assertEqual([], list(self.logs_root.glob("random-report-*.md")))

    def test_preserves_no_matching_runs_failure_without_a_report(self) -> None:
        result = self.run_script("--since", "2026-08-09 00:00:00")

        self.assertNotEqual(0, result.returncode)
        self.assertIn("no matching run directories", result.stderr)
        self.assertEqual([], list(self.logs_root.glob("random-report-*.md")))

    def test_generator_failures_preserve_stderr_and_exit_status(self) -> None:
        self.create_run("case", "20260809-120000")
        fake_bin = Path(self.temporary_directory.name) / "bin"
        fake_bin.mkdir()
        fake_python = fake_bin / "python3"
        _ = fake_python.write_text("#!/usr/bin/env bash\nprintf 'interrupted generator\\n' >&2\nexit 47\n", encoding="utf-8")
        fake_python.chmod(0o755)

        result = self.run_script(
            "--since",
            "2026-08-09 00:00:00",
            path=f"{fake_bin}:{os.environ['PATH']}",
        )

        self.assertEqual(47, result.returncode)
        self.assertEqual("", result.stdout)
        self.assertEqual("interrupted generator\n", result.stderr)

    def test_generator_keeps_existing_reports_immutable(self) -> None:
        self.create_run("case", "20260809-120000")

        first_result = self.run_script("--since", "2026-08-09 00:00:00")
        _ = self.assert_report(first_result)
        first = Path(first_result.stdout.strip())
        existing_reports = set(self.logs_root.glob("random-report-*.md"))
        second_result = self.run_script("--since", "2026-08-09 00:00:00")
        _ = self.assert_report(second_result)
        second = Path(second_result.stdout.strip())

        self.assertNotEqual(first, second)
        self.assertTrue(existing_reports.issubset(set(self.logs_root.glob("random-report-*.md"))))


if __name__ == "__main__":
    _ = unittest.main()
