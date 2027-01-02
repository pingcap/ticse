from __future__ import annotations

import re
import string
from pathlib import Path
from typing import NamedTuple

from feishu_payload_test_support import parse_feishu_payload

class CardView(NamedTuple):
    section: str
    part: int
    total: int
    hostname: str
    markdown: str
    request_bytes: int


class ReportSection(NamedTuple):
    name: str
    text: str


def _escaped_hostname(hostname: str) -> str:
    return "".join(f"\\{character}" if character in string.punctuation else character for character in hostname)


def decode_cards(bodies: list[bytes], hostname: str = "random-runner-01") -> list[CardView]:
    cards: list[CardView] = []
    title_prefix = f"Random Test Fatal Report - {hostname} - "
    body_prefix = f"Hostname: {_escaped_hostname(hostname)}\n\n"
    for raw in bodies:
        if len(raw) >= 20_000:
            raise AssertionError(len(raw))
        payload = parse_feishu_payload(raw)
        card = payload["card"]
        title = card["header"]
        elements = card["body"]
        element = elements["elements"][0]
        title_content = title["title"]["content"]
        if not title_content.startswith(title_prefix):
            raise AssertionError(title_content)
        matched = re.fullmatch(r"(.+) \(part ([1-9][0-9]*)/([1-9][0-9]*)\)", title_content[len(title_prefix) :])
        if matched is None or not element["content"].startswith(body_prefix):
            raise AssertionError((title_content, element["content"][:100]))
        cards.append(
            CardView(
                matched.group(1),
                int(matched.group(2)),
                int(matched.group(3)),
                hostname,
                element["content"][len(body_prefix) :],
                len(raw),
            )
        )
    return cards


def report_sections(report: str) -> list[ReportSection]:
    heading = re.compile(r"^### Test Case `([^`]*)`$")
    fence = re.compile(r"^ {0,3}(`{3,}|~{3,})([^\r\n]*)$")
    boundaries: list[tuple[str, int]] = []
    active: tuple[str, int] | None = None
    offset = 0
    for line in report.splitlines(keepends=True):
        text = line.rstrip("\r\n")
        if active is None:
            matched_heading = heading.fullmatch(text)
            if matched_heading is not None:
                boundaries.append((matched_heading.group(1), offset))
            matched_fence = fence.fullmatch(text)
            if matched_fence is not None:
                active = (matched_fence.group(1)[0], len(matched_fence.group(1)))
        else:
            matched_fence = fence.fullmatch(text)
            if matched_fence is not None and matched_fence.group(1)[0] == active[0] and len(matched_fence.group(1)) >= active[1] and not matched_fence.group(2).strip():
                active = None
        offset += len(line)
    sections = [ReportSection("Summary", report[: boundaries[0][1]])]
    for index, (name, start) in enumerate(boundaries):
        end = boundaries[index + 1][1] if index + 1 < len(boundaries) else len(report)
        sections.append(ReportSection(name, report[start:end]))
    return sections


def reconstruct_sections(cards: list[CardView]) -> list[ReportSection]:
    sections: list[ReportSection] = []
    for card in cards:
        if card.part == 1:
            sections.append(ReportSection(card.section, card.markdown))
            continue
        current = sections[-1]
        opener = re.match(r"^( {0,3})(`{3,}|~{3,})[^\r\n]*(\r?\n)", card.markdown)
        if opener is None:
            sections[-1] = ReportSection(current.name, current.text + card.markdown)
            continue
        synthetic_closer = f"\n{opener.group(1)}{opener.group(2)}{opener.group(3)}"
        if not current.text.endswith(synthetic_closer):
            raise AssertionError((current.text[-80:], card.markdown[:80]))
        sections[-1] = ReportSection(
            current.name,
            current.text[: -len(synthetic_closer)] + card.markdown[opener.end() :],
        )
    return sections


def scenario_summary(name: str, cards: list[CardView], hostname_lookups: int, reports: list[Path]) -> str:
    order = ",".join(f"{card.section}:{card.part}/{card.total}" for card in cards) or "none"
    sizes = ",".join(str(card.request_bytes) for card in cards) or "none"
    report_paths = ",".join(str(path) for path in reports) or "none"
    return (
        f"SCENARIO {name} hostname=random-runner-01 hostname-lookups={hostname_lookups} "
        f"requests={len(cards)} body-sizes={sizes} case-order={order} reports={report_paths}"
    )
