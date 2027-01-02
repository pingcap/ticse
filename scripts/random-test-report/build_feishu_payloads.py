#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import string
import sys
import tempfile
import unicodedata
from collections import deque
from pathlib import Path
from typing import Deque, Final, NamedTuple, NewType, TypedDict
from urllib.parse import quote, unquote

from feishu_card_markdown import format_report_markdown


MAX_REQUEST_BYTES: Final = 20_000
Hostname = NewType("Hostname", str)
_CASE_HEADING: Final = re.compile(r"^### Test Case (?P<delimiter>`+)(?P<name>.*)(?P=delimiter)$")
_ENCODED_CASE_HEADING: Final = re.compile(r"^### Test Case urlencoded:(.+)$")
_FENCE_LINE: Final = re.compile(r"^( {0,3})(`{3,}|~{3,})([^\r\n]*)$")


class InputError(Exception):
    def __init__(self, detail: str) -> None:
        self.detail: str = detail
        super().__init__(detail)


class Arguments(NamedTuple):
    hostname: str
    report: Path
    output_dir: Path


class ParsedArguments(argparse.Namespace):
    def __init__(self) -> None:
        super().__init__()
        self.hostname: object = None
        self.report: object = None
        self.output_dir: object = None


class Section(NamedTuple):
    name: str
    content: str


class Fence(NamedTuple):
    opener: str
    delimiter: str
    indent: str
    newline: str


class CardPart(NamedTuple):
    hostname: Hostname
    section_name: str
    content: str
    number: int
    total: int


class OutputFile(NamedTuple):
    name: str
    content: bytes


class TextElement(TypedDict):
    tag: str
    content: str


class Header(TypedDict):
    title: TextElement


class Body(TypedDict):
    elements: list[TextElement]


class Card(TypedDict):
    schema: str
    header: Header
    body: Body


class Payload(TypedDict):
    msg_type: str
    card: Card


def _parse_args() -> Arguments:
    parser = argparse.ArgumentParser(description="Build size-limited Feishu Card payloads from a random-test report.")
    _ = parser.add_argument("--hostname", required=True)
    _ = parser.add_argument("report", type=Path)
    _ = parser.add_argument("output_dir", type=Path)
    namespace = ParsedArguments()
    _ = parser.parse_args(namespace=namespace)
    if type(namespace.hostname) is not str:
        parser.error("invalid arguments")
    if not isinstance(namespace.report, Path) or not isinstance(namespace.output_dir, Path):
        parser.error("invalid arguments")
    return Arguments(namespace.hostname, namespace.report, namespace.output_dir)


def _parse_hostname(value: str) -> Hostname:
    if not value:
        raise InputError("hostname is empty")
    if any(character in "\r\n\u2028\u2029" or unicodedata.category(character) == "Cc" for character in value):
        raise InputError("hostname contains a line break or control character")
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError as error:
        raise InputError("hostname is not valid UTF-8") from error
    if len(encoded) > 253:
        raise InputError("hostname exceeds 253 UTF-8 bytes")
    return Hostname(value)


def _advance_fence(active: Fence | None, line: str) -> Fence | None:
    text = line.rstrip("\r\n")
    match = _FENCE_LINE.fullmatch(text)
    if active is not None:
        if match and match.group(2)[0] == active.delimiter[0] and len(match.group(2)) >= len(active.delimiter) and not match.group(3).strip():
            return None
        return active
    if not match or (match.group(2)[0] == "`" and "`" in match.group(3)):
        return None
    newline = "\r\n" if line.endswith("\r\n") else "\n"
    return Fence(text, match.group(2), match.group(1), newline)


def _parse_sections(report: str) -> list[Section]:
    sections: list[Section] = []
    seen: set[str] = set()
    active: Fence | None = None
    current_name: str | None = None
    current_start = 0
    offset = 0
    for line in report.splitlines(keepends=True):
        text = line.rstrip("\r\n")
        if active is None:
            heading = _CASE_HEADING.fullmatch(text)
            encoded_heading = _ENCODED_CASE_HEADING.fullmatch(text)
            case_name: str | None = None
            if heading is not None:
                delimiter = heading.group("delimiter")
                encoded_name = heading.group("name")
                if delimiter not in encoded_name:
                    if (
                        len(encoded_name) >= 3
                        and encoded_name.startswith(" ")
                        and encoded_name.endswith(" ")
                        and (encoded_name[1] == "`" or encoded_name[-2] == "`")
                    ):
                        encoded_name = encoded_name[1:-1]
                    case_name = encoded_name
            elif encoded_heading is not None:
                encoded_name = encoded_heading.group(1)
                try:
                    decoded_name = unquote(encoded_name, errors="strict")
                except UnicodeDecodeError as error:
                    raise InputError(f"malformed test case heading: {text}") from error
                if quote(decoded_name, safe="") == encoded_name:
                    case_name = decoded_name
            if case_name is not None:
                if not case_name:
                    raise InputError("test case name is empty")
                if case_name in seen:
                    raise InputError(f"duplicate test case name: {case_name}")
                seen.add(case_name)
                if current_name is None:
                    sections.append(Section("Summary", report[:offset]))
                else:
                    sections.append(Section(current_name, report[current_start:offset]))
                current_name = case_name
                current_start = offset
            elif text.startswith("### Test Case"):
                raise InputError(f"malformed test case heading: {text}")
        active = _advance_fence(active, line)
        offset += len(line)
    if active is not None:
        raise InputError("report contains an unclosed Markdown fence")
    if current_name is None:
        raise InputError("report contains no test cases")
    sections.append(Section(current_name, report[current_start:]))
    return sections


def _escape_markdown(value: Hostname) -> str:
    return "".join(f"\\{character}" if character in string.punctuation else character for character in value)


def _payload(part: CardPart) -> Payload:
    title = f"Random Test Fatal Report - {part.hostname} - {part.section_name} (part {part.number}/{part.total})"
    content = f"Hostname: {_escape_markdown(part.hostname)}\n\n{part.content}"
    return {
        "msg_type": "interactive",
        "card": {
            "schema": "2.0",
            "header": {"title": {"tag": "plain_text", "content": title}},
            "body": {"elements": [{"tag": "markdown", "content": content}]},
        },
    }


def _encode(part: CardPart) -> bytes:
    return json.dumps(_payload(part), ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _close_fence(fence: Fence) -> str:
    return f"{fence.newline}{fence.indent}{fence.delimiter}{fence.newline}"


def _split_section(hostname: Hostname, section: Section, total: int) -> list[str]:
    empty = CardPart(hostname, section.name, "", 1, total)
    if len(_encode(empty)) >= MAX_REQUEST_BYTES:
        raise InputError(f"card metadata cannot fit for section: {section.name}")
    if not section.content:
        return [""]
    remaining: Deque[str] = deque(section.content.splitlines(keepends=True))
    chunks: list[str] = []
    active: Fence | None = None
    while remaining:
        prefix = f"{active.opener}{active.newline}" if active else ""
        original = ""
        rendered = ""
        while remaining:
            line = remaining[0]
            candidate_state = _advance_fence(active, line)
            candidate_original = original + line
            candidate = prefix + candidate_original
            if len(remaining) > 1 and candidate_state is not None:
                candidate += _close_fence(candidate_state)
            part = CardPart(hostname, section.name, candidate, len(chunks) + 1, total)
            if len(_encode(part)) < MAX_REQUEST_BYTES:
                original = candidate_original
                rendered = candidate
                active = candidate_state
                _ = remaining.popleft()
                continue
            if original:
                rendered = prefix + original + (_close_fence(active) if active else "")
                break
            low, high = 0, len(line)
            while low < high:
                middle = (low + high + 1) // 2
                fragment = prefix + line[:middle] + (_close_fence(active) if active else "")
                probe = CardPart(hostname, section.name, fragment, len(chunks) + 1, total)
                if len(_encode(probe)) < MAX_REQUEST_BYTES:
                    low = middle
                else:
                    high = middle - 1
            if low == 0:
                raise InputError(f"content cannot fit for section: {section.name}")
            piece = line[:low]
            _ = remaining.popleft()
            remaining.appendleft(line[low:])
            rendered = prefix + piece + (_close_fence(active) if active else "")
            break
        chunks.append(rendered)
    return chunks


def _encode_section(hostname: Hostname, section: Section) -> list[bytes]:
    total = 1
    while True:
        chunks = _split_section(hostname, section, total)
        if len(chunks) == total:
            payloads = [_encode(CardPart(hostname, section.name, chunk, index, total)) for index, chunk in enumerate(chunks, 1)]
            if any(len(payload) >= MAX_REQUEST_BYTES for payload in payloads):
                raise InputError(f"payload exceeds byte limit for section: {section.name}")
            return payloads
        total = len(chunks)


def _preflight(hostname: Hostname, sections: list[Section]) -> list[OutputFile]:
    outputs: list[OutputFile] = []
    for message_index, section in enumerate(sections, 1):
        for part_index, content in enumerate(_encode_section(hostname, section), 1):
            name = f"message-{message_index:04d}-part-{part_index:04d}.json"
            outputs.append(OutputFile(name, content))
    return outputs


def _publish(outputs: list[OutputFile], output_dir: Path) -> None:
    """Atomically commit payloads while the output path and its ancestors remain stable."""
    staging_dir = Path(tempfile.mkdtemp(prefix=".feishu-payloads-", dir=output_dir.parent))
    try:
        for output in outputs:
            _ = (staging_dir / output.name).write_bytes(output.content)
        os.replace(staging_dir, output_dir)
    except OSError:
        shutil.rmtree(staging_dir)
        raise


def main() -> int:
    arguments = _parse_args()
    try:
        hostname = _parse_hostname(arguments.hostname)
        if not arguments.report.is_file():
            raise InputError(f"report is not a file: {arguments.report}")
        if not arguments.output_dir.is_dir():
            raise InputError(f"output directory is not a directory: {arguments.output_dir}")
        if any(arguments.output_dir.iterdir()):
            raise InputError(f"output directory is not empty: {arguments.output_dir}")
        try:
            report = arguments.report.read_bytes().decode("utf-8")
        except UnicodeDecodeError as error:
            raise InputError("report is not valid UTF-8") from error
        outputs = _preflight(hostname, _parse_sections(format_report_markdown(report)))
        _publish(outputs, arguments.output_dir)
    except (InputError, OSError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    print(f"wrote {len(outputs)} payloads")
    return 0


if __name__ == "__main__":
    sys.exit(main())
