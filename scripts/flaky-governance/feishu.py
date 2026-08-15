from __future__ import annotations

import hashlib
import http.client
import json
import os
import pathlib
import tempfile
from dataclasses import dataclass
from typing import Dict, List, Optional, Sequence
from urllib.parse import urlsplit

from model import JsonValue, decode_json


PAYLOAD_LIMIT = 20 * 1024
ACTION_LABELS = {
    "create": "create issue",
    "comment": "comment issue",
    "reopen": "reopen issue",
    "noop": "no action (duplicated)",
    "conflict": "no action (conflict)",
}


class FeishuError(Exception):
    pass


@dataclass(frozen=True)
class ReportEntry:
    case_name: str
    action_kind: str


def _case_name(value: str) -> str:
    escaped = value.replace("\r", "\\r").replace("\n", "\\n").replace("@", "@\u200b")
    encoded = escaped.encode("utf-8")
    if len(encoded) <= 2048:
        return escaped
    suffix = "… [sha256:%s]" % hashlib.sha256(value.encode("utf-8")).hexdigest()[:12]
    shortened = encoded[:2048 - len(suffix.encode("utf-8"))]
    while True:
        try:
            return shortened.decode("utf-8") + suffix
        except UnicodeDecodeError:
            shortened = shortened[:-1]


def render_report(entries: Sequence[ReportEntry], total_count: Optional[int] = None) -> str:
    lines = ["Flaky Test Governance Report", "Flaky found: %d" % (len(entries) if total_count is None else total_count)]
    for entry in entries:
        action = ACTION_LABELS.get(entry.action_kind)
        if action is None:
            raise FeishuError("unsupported governance action: %s" % entry.action_kind)
        lines.append("- %s: %s" % (_case_name(entry.case_name), action))
    return "\n".join(lines)


def _mapping(value: JsonValue) -> Dict[str, JsonValue]:
    if not isinstance(value, dict):
        raise FeishuError("invalid Feishu response shape")
    return value


def _payload(entries: Sequence[ReportEntry], total_count: int) -> bytes:
    return json.dumps(
        {"msg_type": "text", "content": {"text": render_report(entries, total_count)}},
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")


def _payloads(entries: Sequence[ReportEntry]) -> List[bytes]:
    total_count = len(entries)
    chunks: List[bytes] = []
    current: List[ReportEntry] = []
    for entry in entries:
        candidate = current + [entry]
        payload = json.dumps(
            {"msg_type": "text", "content": {"text": render_report(candidate, total_count)}},
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
        if len(payload) <= PAYLOAD_LIMIT:
            current = candidate
            continue
        if not current:
            raise FeishuError("one Feishu report entry exceeds the 20 KB payload limit")
        chunks.append(_payload(current, total_count))
        current = [entry]
    chunks.append(_payload(current, total_count))
    return chunks


def _send_payload(webhook_url: str, payload: bytes) -> None:
    target = urlsplit(webhook_url)
    loopback = target.hostname in ("127.0.0.1", "::1", "localhost")
    if target.hostname is None or (target.scheme != "https" and not (target.scheme == "http" and loopback)):
        raise FeishuError("invalid Feishu webhook URL")
    connection_class = http.client.HTTPSConnection if target.scheme == "https" else http.client.HTTPConnection
    path = target.path or "/"
    if target.query:
        path += "?" + target.query
    connection = connection_class(target.hostname, target.port, timeout=10)
    try:
        connection.request("POST", path, body=payload, headers={"Content-Type": "application/json"})
        response = connection.getresponse()
        response_body = response.read()
        if response.status < 200 or response.status >= 300:
            raise FeishuError("Feishu webhook returned HTTP %d" % response.status)
    except (OSError, http.client.HTTPException, TimeoutError) as error:
        raise FeishuError("unable to send Feishu report") from error
    finally:
        connection.close()
    try:
        result = _mapping(decode_json(response_body.decode("utf-8")))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise FeishuError("invalid Feishu response") from error
    code = result.get("code")
    if isinstance(code, bool) or not isinstance(code, int) or code != 0:
        raise FeishuError("Feishu rejected report: %s" % result.get("msg", "unknown error"))


def send_report(webhook_url: str, entries: Sequence[ReportEntry]) -> None:
    for payload in _payloads(entries):
        _send_payload(webhook_url, payload)


def load_pending_report(path: pathlib.Path) -> List[ReportEntry]:
    try:
        decoded = decode_json(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise FeishuError("unable to read pending Feishu report") from error
    if not isinstance(decoded, list):
        raise FeishuError("invalid pending Feishu report shape")
    entries: List[ReportEntry] = []
    for value in decoded:
        item = _mapping(value)
        case_name = item.get("case_name")
        action_kind = item.get("action_kind")
        if not isinstance(case_name, str) or not isinstance(action_kind, str):
            raise FeishuError("invalid pending Feishu report entry")
        entries.append(ReportEntry(case_name, action_kind))
    return entries


def save_pending_report(path: pathlib.Path, entries: Sequence[ReportEntry]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix="feishu-report.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            json.dump([entry.__dict__ for entry in entries], stream, sort_keys=True)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, str(path))
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)
