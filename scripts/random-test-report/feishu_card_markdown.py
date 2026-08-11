from __future__ import annotations

import re
from typing import Final, NamedTuple


_CALL_SITE_VARIANT: Final = re.compile(
    r"^  - commits `(?P<commits>[^`]*)`: `(?P<function>.*)` at `(?P<location>[^`]*)`$"
)
_SOURCE_LINE: Final = re.compile(r"^    source: `(?P<code>.*)`$")
_FENCE_LINE: Final = re.compile(r"^ {0,3}(`{3,}|~{3,})([^\r\n]*)$")
_FIRST_FATAL_LABEL: Final = "- Full fatal error line of first occurrence:"


class Fence(NamedTuple):
    character: str
    length: int


def format_report_markdown(report: str) -> str:
    lines = report.splitlines(keepends=True)
    formatted: list[str] = []
    active: Fence | None = None
    index = 0
    while index < len(lines):
        line = lines[index]
        text = line.rstrip("\r\n")
        if active is not None:
            formatted.append(line)
            active = _advance_fence(active, text)
            index += 1
            continue

        fatal_end = _first_fatal_end(lines, index)
        if text == _FIRST_FATAL_LABEL and fatal_end is not None:
            formatted.append(line)
            formatted.extend(_quote_lines(lines[index + 2 : fatal_end]))
            index = fatal_end + 1
            continue

        variant = _CALL_SITE_VARIANT.fullmatch(text)
        if variant is not None:
            newline = _newline(line)
            formatted.append(
                f"  - commits `{variant.group('commits')}` at `{variant.group('location')}`{newline}"
            )
            formatted.append(f"    - Function:{newline}")
            formatted.extend(_code_block(variant.group("function"), newline))
            source = _source_match(lines, index + 1)
            if source is not None:
                formatted.append(f"  - Code line:{newline}")
                formatted.extend(_code_block(source.group("code"), newline))
                index += 1
            index += 1
            continue

        formatted.append(line)
        active = _advance_fence(None, text)
        index += 1
    return "".join(formatted)


def _advance_fence(active: Fence | None, text: str) -> Fence | None:
    matched = _FENCE_LINE.fullmatch(text)
    if matched is None:
        return active
    delimiter = matched.group(1)
    if active is None:
        if delimiter[0] == "`" and "`" in matched.group(2):
            return None
        return Fence(delimiter[0], len(delimiter))
    if delimiter[0] == active.character and len(delimiter) >= active.length and not matched.group(2).strip():
        return None
    return active


def _first_fatal_end(lines: list[str], index: int) -> int | None:
    if index + 2 >= len(lines) or lines[index + 1].rstrip("\r\n") != "```text":
        return None
    for candidate in range(index + 2, len(lines)):
        if lines[candidate].rstrip("\r\n") == "```":
            return candidate
    return None


def _source_match(lines: list[str], index: int) -> re.Match[str] | None:
    if index >= len(lines):
        return None
    return _SOURCE_LINE.fullmatch(lines[index].rstrip("\r\n"))


def _code_block(value: str, newline: str) -> list[str]:
    longest_run = 0
    current_run = 0
    for character in value:
        if character == "`":
            current_run += 1
            longest_run = max(longest_run, current_run)
        else:
            current_run = 0
    delimiter = "`" * max(3, longest_run + 1)
    return [f"{delimiter}rust{newline}", f"{value}{newline}", f"{delimiter}{newline}", newline]


def _quote_lines(lines: list[str]) -> list[str]:
    quoted: list[str] = []
    for line in lines:
        text = line.rstrip("\r\n")
        quoted.append(f"{'> ' if text else '>'}{text}{_newline(line)}")
    return quoted


def _newline(line: str) -> str:
    return "\r\n" if line.endswith("\r\n") else "\n"
