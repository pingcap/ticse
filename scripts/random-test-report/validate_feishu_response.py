#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
import re
import sys
import unicodedata
from functools import partial
from pathlib import Path
from collections.abc import Callable
from typing import Dict, Final, NamedTuple


_UNSAFE_MESSAGE: Final = re.compile(
    r"//|\b[A-Za-z][A-Za-z0-9+.-]*:(?=\S)|"
    +
    r"\b(?:token|secret|password|passwd|api[_-]?key|authorization)\s*[=:]|\bbearer\s+\S+",
    re.IGNORECASE,
)
_MAX_MESSAGE_CHARS: Final = 256
_MAX_DISPLAYED_INTEGER: Final = 10**32 - 1

# Feishu rate-limit responses. The observed `frequency limited` reply carries
# code 11232 from `app_platform_runtime`; messages mentioning "frequency
# limited" or "rate limit" are also treated as retryable regardless of code,
# because Feishu surfaces several rate-limit codes depending on the path.
RETRYABLE_CODES: Final = frozenset({11232})
RETRYABLE_MESSAGE_MARKERS: Final = ("frequency limited", "rate limit")

EXIT_ACCEPTED: Final = 0
EXIT_FAILURE: Final = 1
EXIT_RATE_LIMITED: Final = 2


class Arguments(NamedTuple):
    http_status: int
    response_path: Path


class ParsedArguments(argparse.Namespace):
    def __init__(self) -> None:
        super().__init__()
        self.http_status: object = None
        self.response_path: object = None


class ResponseObject(Dict[str, object]):
    pass


class Response(NamedTuple):
    code: str
    is_success: bool
    message: str | None


def _load_json(value: bytes, parser: Callable[[bytes], object]) -> object:
    return parser(value)


def _parse_args() -> Arguments:
    parser = argparse.ArgumentParser(description="Validate a Feishu webhook response.")
    _ = parser.add_argument("--http-status", required=True)
    _ = parser.add_argument("response_path", type=Path)
    parsed_arguments = ParsedArguments()
    _ = parser.parse_args(namespace=parsed_arguments)
    raw_http_status = parsed_arguments.http_status
    if type(raw_http_status) is not str:
        parser.error("invalid arguments")
    response_path = parsed_arguments.response_path
    if not isinstance(response_path, Path):
        parser.error("invalid arguments")
    try:
        http_status = int(raw_http_status)
    except ValueError:
        parser.error("http status must be an integer")
    return Arguments(http_status, response_path)


def _safe_message(value: str) -> str | None:
    if not value or len(value) > _MAX_MESSAGE_CHARS or _UNSAFE_MESSAGE.search(value):
        return None
    if any(unicodedata.category(character).startswith("C") for character in value):
        return None
    return value


def _display_integer(value: int) -> str:
    if -_MAX_DISPLAYED_INTEGER <= value <= _MAX_DISPLAYED_INTEGER:
        return str(value)
    return "omitted"


def _parse_response(response_path: Path) -> Response | None:
    try:
        payload = _load_json(
            response_path.read_bytes(),
            partial(json.loads, object_pairs_hook=ResponseObject),
        )
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(payload, ResponseObject):
        return Response("missing", False, None)
    response = payload
    raw_message = response.get("msg")
    message = _safe_message(raw_message) if type(raw_message) is str else None
    if "code" not in response:
        return Response("missing", False, message)
    code = response["code"]
    if type(code) is int:
        return Response(_display_integer(code), code == 0, message)
    return Response("invalid", False, message)


def _failure_diagnostic(http_status: int, response: Response | None) -> str | None:
    if response is not None and 200 <= http_status < 300 and response.is_success:
        return None
    parts = [f"error: http_status={_display_integer(http_status)}"]
    if response is None:
        parts.append("response=malformed_json")
    else:
        parts.append(f"code={response.code}")
        if response.message is not None:
            parts.append(f"msg={response.message}")
    return " ".join(parts)


def _is_retryable_rate_limit(http_status: int, response: Response | None) -> bool:
    if response is None or not (200 <= http_status < 300):
        return False
    try:
        if int(response.code) in RETRYABLE_CODES:
            return True
    except ValueError:
        pass
    if response.message:
        lowered = response.message.lower()
        if any(marker in lowered for marker in RETRYABLE_MESSAGE_MARKERS):
            return True
    return False


def main() -> int:
    arguments = _parse_args()
    response = _parse_response(arguments.response_path)
    diagnostic = _failure_diagnostic(arguments.http_status, response)
    if diagnostic is None:
        return EXIT_ACCEPTED
    print(diagnostic, file=sys.stderr)
    return EXIT_RATE_LIMITED if _is_retryable_rate_limit(arguments.http_status, response) else EXIT_FAILURE


if __name__ == "__main__":
    sys.exit(main())
