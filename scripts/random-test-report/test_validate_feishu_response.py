#!/usr/bin/env python3

from __future__ import annotations

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import NamedTuple


SCRIPT = Path(__file__).with_name("validate_feishu_response.py")
SENTINEL_URL = "https://sentinel.invalid/webhook/secret"
PROTOCOL_RELATIVE_SECRET = "//sentinel.invalid/webhook/secret"
MAILTO_SECRET = "mailto:secret@sentinel.invalid"
CUSTOM_SCHEME_SECRET = "ssh:secret@sentinel.invalid"


class RunResult(NamedTuple):
    returncode: int
    stdout: str
    stderr: str


def run_cli(http_status: int, response: bytes) -> RunResult:
    with tempfile.TemporaryDirectory() as temp_dir:
        response_path = Path(temp_dir) / "response.json"
        _ = response_path.write_bytes(response)
        process = subprocess.run(
            [sys.executable, "-B", str(SCRIPT), "--http-status", str(http_status), str(response_path)],
            check=False,
            capture_output=True,
            text=True,
        )
        return RunResult(process.returncode, process.stdout, process.stderr)


class ValidateFeishuResponseTest(unittest.TestCase):
    def test_accepts_only_2xx_with_integer_zero_code(self) -> None:
        # Given
        response = b'{"code":0,"msg":"success"}'

        # When / Then
        for http_status, expected_returncode in ((200, 0), (299, 0), (199, 1), (300, 1), (500, 1)):
            with self.subTest(http_status=http_status):
                result = run_cli(http_status, response)
                self.assertEqual(expected_returncode, result.returncode, result.stderr)
                self.assertEqual("", result.stdout)
                if expected_returncode:
                    self.assertEqual(f"error: http_status={http_status} code=0 msg=success\n", result.stderr)
                else:
                    self.assertEqual("", result.stderr)

    def test_rejects_missing_invalid_and_nonzero_codes(self) -> None:
        # Given
        cases = (
            (b"{}", "code=missing"),
            (b'{"StatusCode":0}', "code=missing"),
            (b'{"code":true}', "code=invalid"),
            (b'{"code":"0"}', "code=invalid"),
            (b'{"code":19021}', "code=19021"),
        )

        # When / Then
        for response, diagnostic in cases:
            with self.subTest(response=response):
                result = run_cli(200, response)
                self.assertEqual(1, result.returncode)
                self.assertEqual("", result.stdout)
                self.assertEqual(f"error: http_status=200 {diagnostic}\n", result.stderr)

    def test_rejects_empty_and_malformed_json(self) -> None:
        # Given
        responses = (b"", b"{", b"not json")

        # When / Then
        for response in responses:
            with self.subTest(response=response):
                result = run_cli(200, response)
                self.assertEqual(1, result.returncode)
                self.assertEqual("", result.stdout)
                self.assertEqual("error: http_status=200 response=malformed_json\n", result.stderr)

    def test_prints_only_safe_messages_and_never_a_url(self) -> None:
        # Given
        safe_response = b'{"code":19021,"msg":"sign match fail"}'
        unsafe_response = (
            b'{"code":19021,"msg":"webhook ' + SENTINEL_URL.encode() + b'\\nleak",'
            + b'"webhook":"'
            + SENTINEL_URL.encode()
            + b'"}'
        )

        # When
        safe_result = run_cli(200, safe_response)
        unsafe_result = run_cli(200, unsafe_response)

        # Then
        self.assertEqual("error: http_status=200 code=19021 msg=sign match fail\n", safe_result.stderr)
        self.assertEqual("error: http_status=200 code=19021\n", unsafe_result.stderr)
        self.assertNotIn(SENTINEL_URL, safe_result.stderr + unsafe_result.stderr)

    def test_omits_url_like_messages_and_oversized_values(self) -> None:
        # Given
        protocol_relative = b'{"code":19021,"msg":"' + PROTOCOL_RELATIVE_SECRET.encode() + b'"}'
        mailto = b'{"code":19021,"msg":"' + MAILTO_SECRET.encode() + b'"}'
        custom_scheme = b'{"code":19021,"msg":"' + CUSTOM_SCHEME_SECRET.encode() + b'"}'
        oversized_message = b'{"code":19021,"msg":"' + (b"x" * 1_000) + b'"}'
        oversized_code = b'{"code":' + (b"9" * 100_000) + b"}"

        # When
        results = (
            run_cli(200, protocol_relative),
            run_cli(200, mailto),
            run_cli(200, custom_scheme),
            run_cli(200, oversized_message),
            run_cli(200, oversized_code),
        )

        # Then
        for result in results[:4]:
            self.assertEqual(1, result.returncode)
            self.assertEqual("error: http_status=200 code=19021\n", result.stderr)
        self.assertEqual(1, results[4].returncode)
        self.assertEqual("error: http_status=200 code=omitted\n", results[4].stderr)
        self.assertLessEqual(len(results[4].stderr.encode()), 64)
        output = "".join(result.stderr for result in results)
        self.assertNotIn(PROTOCOL_RELATIVE_SECRET, output)
        self.assertNotIn(MAILTO_SECRET, output)
        self.assertNotIn(CUSTOM_SCHEME_SECRET, output)

    def test_rate_limit_responses_exit_two_to_signal_retryable(self) -> None:
        # Given: observed production reply (code 11232 with `frequency limited`
        # msg), the same code without a msg, and an unknown code whose msg still
        # clearly indicates rate limiting.
        cases = (
            (b'{"code":11232,"msg":"frequency limited psm[lark.oapi.app_platform_runtime]appID[1500]"}', "error: http_status=200 code=11232 msg=frequency limited psm[lark.oapi.app_platform_runtime]appID[1500]\n"),
            (b'{"code":11232}', "error: http_status=200 code=11232\n"),
            (b'{"code":99999,"msg":"request rate limit exceeded"}', "error: http_status=200 code=99999 msg=request rate limit exceeded\n"),
        )

        # When / Then
        for response, expected_stderr in cases:
            with self.subTest(response=response):
                result = run_cli(200, response)
                self.assertEqual(2, result.returncode, result.stderr)
                self.assertEqual("", result.stdout)
                self.assertEqual(expected_stderr, result.stderr)

    def test_non_rate_limit_failures_still_exit_one(self) -> None:
        # Given: 19024 with `Key Words Not Found` is Feishu's keyword-not-found
        # rejection, NOT rate limiting; 9499 is a generic bad request; non-2xx
        # statuses are never retryable.
        cases = (
            (200, b'{"code":19024,"msg":"Key Words Not Found"}'),
            (200, b'{"code":9499,"msg":"Bad Request"}'),
            (500, b'{"code":11232,"msg":"frequency limited"}'),
            (200, b"not json"),
        )

        # When / Then
        for http_status, response in cases:
            with self.subTest(http_status=http_status, response=response):
                result = run_cli(http_status, response)
                self.assertEqual(1, result.returncode)


if __name__ == "__main__":
    _ = unittest.main()
