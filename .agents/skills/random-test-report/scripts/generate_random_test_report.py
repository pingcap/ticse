#!/usr/bin/env python3

from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import subprocess
import sys
from collections import defaultdict
from pathlib import Path
from typing import NoReturn
from urllib.parse import quote


RUN_RE = re.compile(
    r"^(?P<case>.+)-logs-(?P<date>\d{8})-(?P<time>\d{6})-(?P<hash>[0-9a-f]+)$"
)
FATAL_KEYWORD_RE = re.compile(r"\b(?:CRIT|FATAL|panicked)\b", re.IGNORECASE)
STRUCTURED_PREFIX_RE = re.compile(r"\[\d{4}/\d{2}/\d{2} [^\]]+\] \[(?:CRIT|FATAL)\]")
THREAD_NAME_RE = re.compile(r"\[thread_name=.*?\]")
STRUCTURED_THREAD_RE = re.compile(r"\[thread_name=([^\]]+)\]")
PANIC_THREAD_RE = re.compile(r"thread '([^']+)' panicked")
STRUCTURED_MESSAGE_RE = re.compile(r'\["((?:[^"\\]|\\.)*)"\]')
PANIC_QUOTED_PAYLOAD_RE = re.compile(r"thread '[^']+' panicked at '(?P<payload>(?:[^'\\]|\\.)*)'(?:,|$)")
PANIC_INLINE_PAYLOAD_RE = re.compile(
    r"thread '[^']+' panicked at [^ ,]+\.rs:\d+(?::\d+)?: (?P<payload>.+)$"
)
LOCATION_RE = re.compile(r"\[location=([^\]:]+(?:/[^\]:]+)*):(\d+)\]")
BACKTRACE_RE = re.compile(r'\[backtrace="(.*?)"\](?:(?: \[location=)|$)', re.S)
FRAME_RE = re.compile(r"^\s*\d+:\s+(.*)$")
PANIC_LOC_RE = re.compile(r"(?: at |, )([^ ,]+\.rs):(\d+)(?::\d+)?")
SIGNATURE_START_RE = re.compile(
    r"^\s*(?:pub(?:\([^)]*\))?\s+)?(?:const\s+)?(?:unsafe\s+)?(?:async\s+)?fn\s+[A-Za-z_][A-Za-z0-9_]*"
)
FN_NAME_RE = re.compile(r"\bfn\s+([A-Za-z_][A-Za-z0-9_]*)")
LOG_COMMIT_RE = re.compile(r"Git Commit Hash:\s+([0-9a-f]{7,40})")
LOG_PREFIX_RE = re.compile(r"^\[\d{4}/\d{2}/\d{2} [^\]]+\] \[[A-Z]+\]")

IGNORE_FRAME_PREFIXES = (
    "tikv_util::set_panic_hook",
    "std::panicking",
    "std::sys::backtrace",
    "rust_begin_unwind",
    "core::panicking",
    "core::result::unwrap_failed",
    "core::ops::function",
    "core::future::",
    "<core::future::",
    "core::iter::",
    "<core::iter::",
    "alloc::",
    "<alloc::",
    "tokio::runtime",
    "<tokio::runtime",
    "yatp::",
    "<yatp::",
    "tracker::tls",
    "<tracker::tls",
    "test::",
    "<test::",
    "std::sys::pal::",
    "<std::sys::pal::",
    "std::thread::",
    "<std::thread::",
    "start_thread",
    "__clone",
)

TIME_FORMATS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y-%m-%dT%H:%M",
    "%Y-%m-%d",
    "%Y%m%d%H%M%S",
    "%Y%m%d",
)

MAX_CRASH_VIEW_GAP_LINES = 2


class GitResolver:
    def __init__(self, repo_root: Path) -> None:
        self.repo_root = repo_root
        self._commit_cache: dict[str, str | None] = {}
        self._file_cache: dict[tuple[str | None, str | None], list[str] | None] = {}
        self._source_cache: dict[tuple[str | None, str | None, int | None], tuple[str | None, str | None]] = {}

    def _run(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["git", *args],
            cwd=self.repo_root,
            capture_output=True,
            text=True,
        )

    def resolve_commit(self, value: str | None) -> str | None:
        if not value:
            return None
        if value in self._commit_cache:
            return self._commit_cache[value]
        proc = self._run("rev-parse", value)
        commit = proc.stdout.strip() if proc.returncode == 0 else None
        self._commit_cache[value] = commit
        return commit

    def get_file_lines(self, commit_hash: str | None, rel_path: str | None) -> list[str] | None:
        key = (commit_hash, rel_path)
        if key in self._file_cache:
            return self._file_cache[key]
        if not commit_hash or not rel_path:
            self._file_cache[key] = None
            return None
        proc = self._run("show", f"{commit_hash}:{rel_path}")
        self._file_cache[key] = proc.stdout.splitlines() if proc.returncode == 0 else None
        return self._file_cache[key]

    def resolve_source(
        self, commit_hash: str | None, rel_path: str | None, line_no: int | None
    ) -> tuple[str | None, str | None]:
        key = (commit_hash, rel_path, line_no)
        if key in self._source_cache:
            return self._source_cache[key]
        if not line_no or line_no < 1:
            self._source_cache[key] = (None, None)
            return self._source_cache[key]
        lines = self.get_file_lines(commit_hash, rel_path)
        if not lines or line_no > len(lines):
            self._source_cache[key] = (None, None)
            return self._source_cache[key]
        source_line = lines[line_no - 1].rstrip().strip()
        signature = find_signature(lines, line_no)
        self._source_cache[key] = (source_line, signature)
        return self._source_cache[key]


def die(message: str) -> NoReturn:
    print(f"error: {message}", file=sys.stderr)
    raise SystemExit(1)


def parse_time_arg(value: str | None) -> dt.datetime | None:
    if value is None:
        return None
    normalized = value.strip()
    if not normalized:
        return None
    for fmt in TIME_FORMATS:
        try:
            return dt.datetime.strptime(normalized, fmt)
        except ValueError:
            continue
    die(
        f"unsupported time format '{value}'. Use YYYY-MM-DD, YYYY-MM-DD HH:MM[:SS], "
        "YYYY-MM-DDTHH:MM[:SS], YYYYMMDD, or YYYYMMDDHHMMSS."
    )


def infer_repo_root(explicit: str | None) -> Path:
    if explicit:
        return Path(explicit).resolve()
    return Path(__file__).resolve().parents[4]


def find_signature(lines: list[str], line_no: int) -> str | None:
    idx = line_no - 1
    for start in range(idx, -1, -1):
        if not SIGNATURE_START_RE.search(lines[start]):
            continue
        parts: list[str] = []
        depth = 0
        for current in range(start, min(len(lines), start + 30)):
            piece = lines[current].strip()
            if not piece:
                continue
            parts.append(piece)
            depth += piece.count("(") - piece.count(")")
            if "{" in piece and depth <= 0:
                break
        return " ".join(parts).split("{", 1)[0].strip()
    return None


def parse_run(path: Path) -> dict[str, object] | None:
    matched = RUN_RE.match(path.name)
    if not matched:
        return None
    info = matched.groupdict()
    run_dt = dt.datetime.strptime(info["date"] + info["time"], "%Y%m%d%H%M%S")
    return {
        "path": path,
        "case": info["case"],
        "short_hash": info["hash"],
        "run_dt": run_dt,
    }


def sanitize_structured(text: str) -> str | None:
    matched = STRUCTURED_PREFIX_RE.search(text)
    if not matched:
        return None
    cleaned = text[matched.start() :].replace("\r", "").replace("\n", " ")
    cutoffs = []
    thread_match = THREAD_NAME_RE.search(cleaned)
    if thread_match:
        cutoffs.append(thread_match.end())
    location_match = LOCATION_RE.search(cleaned)
    if location_match:
        cutoffs.append(location_match.end())
    backtrace_start = cleaned.find('[backtrace="')
    if backtrace_start >= 0:
        backtrace_end = cleaned.find('"]', backtrace_start + len('[backtrace="'))
        if backtrace_end >= 0:
            cutoffs.append(backtrace_end + 2)
    if cutoffs:
        cleaned = cleaned[: max(cutoffs)]
    return re.sub(r" {2,}", " ", cleaned).strip()


def iter_structured_candidates(text: str):
    lines = text.splitlines()
    for index, line in enumerate(lines):
        matched = STRUCTURED_PREFIX_RE.search(line)
        if not matched:
            continue
        chunk = line[matched.start() :].rstrip()
        end_line = index + 1
        next_index = index + 1
        while "[thread_name=" not in chunk and next_index < len(lines) and next_index < index + 20:
            next_line = lines[next_index].rstrip()
            if STRUCTURED_PREFIX_RE.search(next_line):
                break
            chunk += " " + next_line
            end_line = next_index + 1
            if "[thread_name=" in next_line:
                break
            next_index += 1
        cleaned = sanitize_structured(chunk)
        if cleaned:
            yield {"type": "structured", "text": cleaned, "line": index + 1, "end_line": end_line}


def iter_panic_candidates(text: str):
    lines = text.splitlines()
    for index, line in enumerate(lines):
        stripped_line = line.lstrip()
        panic_header = PANIC_THREAD_RE.match(stripped_line)
        if panic_header is None:
            continue
        chunk = stripped_line.rstrip()
        suffix: list[str] = []
        end_line = index + 1
        next_index = index + 1
        while next_index < len(lines) and next_index < index + 30:
            next_line = lines[next_index].rstrip("\n")
            stripped = next_line.strip()
            if not stripped:
                if suffix:
                    suffix.append("")
                    end_line = next_index + 1
                next_index += 1
                continue
            if STRUCTURED_PREFIX_RE.search(next_line) or PANIC_THREAD_RE.match(stripped):
                break
            if LOG_PREFIX_RE.match(stripped):
                break
            suffix.append(next_line.rstrip())
            end_line = next_index + 1
            next_index += 1
        full = chunk if not suffix else chunk + "\n" + "\n".join(suffix)
        yield {"type": "panic", "text": full.strip(), "line": index + 1, "end_line": end_line}


def candidate_thread_name(candidate: dict[str, object]) -> str | None:
    text = str(candidate["text"])
    if candidate["type"] == "structured":
        matched = STRUCTURED_THREAD_RE.search(text)
    else:
        matched = PANIC_THREAD_RE.search(text.splitlines()[0])
    return matched.group(1) if matched else None


def candidate_end_line(candidate: dict[str, object]) -> int:
    return int(candidate.get("end_line", candidate["line"]))


def candidate_view_gap_lines(
    structured_candidate: dict[str, object], panic_candidate: dict[str, object]
) -> int:
    structured_line = int(structured_candidate["line"])
    panic_line = int(panic_candidate["line"])
    if structured_line <= panic_line:
        return max(0, panic_line - candidate_end_line(structured_candidate) - 1)
    return max(0, structured_line - candidate_end_line(panic_candidate) - 1)


def candidate_has_metadata(fields: dict[str, object]) -> bool:
    return (
        bool(fields["location_file"] and fields["location_line"] is not None)
        or bool(fields["frame"])
    )


def normalize_candidate_message(message: str | None) -> str | None:
    if not message:
        return None
    return re.sub(r"\s+", " ", message.strip()).lower() or None


def unescape_structured_message(message: str) -> str:
    try:
        return str(json.loads(f'"{message}"'))
    except json.JSONDecodeError:
        return message.replace('\\"', '"').replace("\\\\", "\\")


def candidate_message(candidate: dict[str, object]) -> str | None:
    text = str(candidate["text"])
    if candidate["type"] == "structured":
        matched = STRUCTURED_MESSAGE_RE.search(text)
        if not matched:
            return None
        return normalize_candidate_message(unescape_structured_message(matched.group(1)))

    lines = text.splitlines()
    first_line = lines[0]
    for pattern in (PANIC_QUOTED_PAYLOAD_RE, PANIC_INLINE_PAYLOAD_RE):
        matched = pattern.search(first_line)
        if matched:
            return normalize_candidate_message(matched.group("payload"))
    if len(lines) > 1:
        payload_lines: list[str] = []
        for line in lines[1:]:
            stripped = line.strip()
            if not stripped:
                if payload_lines:
                    payload_lines.append("")
                continue
            if stripped.startswith("stack backtrace:") or stripped.startswith("note:") or FRAME_RE.match(stripped):
                break
            payload_lines.append(stripped)
        if payload_lines:
            payload = "\n".join(payload_lines)
            return normalize_candidate_message(payload)
    return None


def structured_candidate_can_merge_panic(structured_candidate: dict[str, object]) -> bool:
    return "panic_text" not in structured_candidate


def candidates_describe_same_crash(
    structured_candidate: dict[str, object],
    panic_candidate: dict[str, object],
) -> bool:
    if candidate_view_gap_lines(structured_candidate, panic_candidate) > MAX_CRASH_VIEW_GAP_LINES:
        return False

    structured_fields = parse_candidate_fields(structured_candidate)
    panic_fields = parse_candidate_fields(panic_candidate)

    structured_location = (
        structured_fields["location_file"],
        structured_fields["location_line"],
    )
    panic_location = (panic_fields["location_file"], panic_fields["location_line"])
    structured_frame = normalize_frame(structured_fields["frame"])
    panic_frame = normalize_frame(panic_fields["frame"])
    structured_message = candidate_message(structured_candidate)
    panic_message = candidate_message(panic_candidate)
    structured_thread = candidate_thread_name(structured_candidate)
    panic_thread = candidate_thread_name(panic_candidate)

    if structured_thread is not None and panic_thread is not None and structured_thread != panic_thread:
        return False
    if structured_message is not None and panic_message is not None and structured_message != panic_message:
        return False

    structured_has_metadata = candidate_has_metadata(structured_fields)
    panic_has_metadata = candidate_has_metadata(panic_fields)
    if structured_has_metadata and panic_has_metadata:
        if structured_location[0] and panic_location[0]:
            return structured_location == panic_location

    if structured_location[0] and structured_location == panic_location:
        return True

    if structured_frame and structured_frame == panic_frame:
        return True

    if structured_has_metadata and panic_has_metadata:
        return False

    if structured_thread is None or structured_thread != panic_thread:
        return False

    return (
        structured_message is not None
        and panic_message is not None
        and structured_message == panic_message
    )


def merge_candidate_views(
    structured_candidate: dict[str, object], panic_candidate: dict[str, object]
) -> None:
    structured_candidate["panic_text"] = panic_candidate["text"]
    structured_candidate["panic_line"] = panic_candidate["line"]
    structured_candidate["end_line"] = max(
        candidate_end_line(structured_candidate),
        candidate_end_line(panic_candidate),
    )


def collect_candidates(text: str) -> list[dict[str, object]]:
    structured_candidates = list(iter_structured_candidates(text))
    candidates = list(structured_candidates)
    for panic_candidate in iter_panic_candidates(text):
        merged = False
        nearby_structured_candidates = sorted(
            structured_candidates,
            key=lambda candidate: (
                candidate_view_gap_lines(candidate, panic_candidate),
                abs(int(candidate["line"]) - int(panic_candidate["line"])),
            ),
        )
        for structured_candidate in nearby_structured_candidates:
            if not structured_candidate_can_merge_panic(structured_candidate):
                continue
            if candidate_view_gap_lines(structured_candidate, panic_candidate) > MAX_CRASH_VIEW_GAP_LINES:
                break
            if candidates_describe_same_crash(structured_candidate, panic_candidate):
                merge_candidate_views(structured_candidate, panic_candidate)
                merged = True
                break
        if not merged:
            candidates.append(panic_candidate)
    candidates.sort(key=lambda candidate: (int(candidate["line"]), candidate["type"] != "structured"))
    return candidates


def parse_timestamp(text: str) -> dt.datetime | None:
    if not text.startswith("["):
        return None
    end = text.find("]")
    if end <= 1:
        return None
    raw = text[1:end]
    for fmt in ("%Y/%m/%d %H:%M:%S.%f %z", "%Y/%m/%d %H:%M:%S %z"):
        try:
            value = dt.datetime.strptime(raw, fmt)
            return value.astimezone(dt.timezone.utc).replace(tzinfo=None)
        except ValueError:
            continue
    return None


def select_user_frame(backtrace: str) -> str | None:
    frames: list[str] = []
    for line in backtrace.splitlines():
        matched = FRAME_RE.match(line.strip())
        if matched:
            frames.append(matched.group(1).strip())
    for frame in frames:
        target = frame.split(" at ", 1)[0].strip()
        compare = target[1:] if target.startswith("<") else target
        if any(target.startswith(prefix) or compare.startswith(prefix) for prefix in IGNORE_FRAME_PREFIXES):
            continue
        return frame
    return frames[0] if frames else None


def normalize_frame(frame_name: str | None) -> str | None:
    if not frame_name:
        return None
    cleaned = frame_name.split(" at ", 1)[0].strip()
    return re.sub(r"(::\{\{closure\}\})+$", "", cleaned)


def parse_candidate_fields(candidate: dict[str, object]) -> dict[str, object]:
    text = str(candidate["text"])
    location_file = None
    location_line = None
    backtrace = ""
    if candidate["type"] == "structured":
        matched = LOCATION_RE.search(text)
        if matched:
            location_file = matched.group(1)
            location_line = int(matched.group(2))
        backtrace_match = BACKTRACE_RE.search(text)
        if backtrace_match:
            backtrace = backtrace_match.group(1).replace("\\n", "\n")
    else:
        first_line = text.splitlines()[0]
        matched = PANIC_LOC_RE.search(first_line)
        if matched:
            location_file = matched.group(1)
            location_line = int(matched.group(2))
        if "\n" in text:
            backtrace = text.split("\n", 1)[1]
    frame = select_user_frame(backtrace) if backtrace else None
    if candidate["type"] == "structured" and "panic_text" in candidate:
        if location_file is None or location_line is None or frame is None:
            panic_fields = parse_candidate_fields(
                {
                    "type": "panic",
                    "text": candidate["panic_text"],
                    "line": candidate.get("panic_line", candidate["line"]),
                }
            )
            if location_file is None:
                location_file = panic_fields["location_file"]
            if location_line is None:
                location_line = panic_fields["location_line"]
            if frame is None:
                frame = panic_fields["frame"]
    return {
        "fatal_text": text,
        "fatal_dt": parse_timestamp(text),
        "location_file": location_file,
        "location_line": location_line,
        "frame": frame,
        "candidate_line": int(candidate["line"]),
    }


def resolve_commit_from_detail_logs(run_path: Path, error_stem: str, git_resolver: GitResolver) -> str | None:
    detail_dir = run_path / "logs" / f"{error_stem}_tc"
    if not detail_dir.exists():
        return None
    for log_path in sorted(detail_dir.glob("tikv*.log")):
        commit = resolve_commit_from_log(log_path, git_resolver)
        if commit:
            return commit
    return None


def resolve_commit_from_log(log_path: Path, git_resolver: GitResolver) -> str | None:
    try:
        lines = log_path.read_text("utf-8", errors="replace").splitlines()
    except OSError:
        return None
    for line in lines[:300]:
        matched = LOG_COMMIT_RE.search(line)
        if not matched:
            continue
        commit = git_resolver.resolve_commit(matched.group(1))
        if commit:
            return commit
    return None


def source_key_fragment(location_file: str | None) -> str:
    return location_file or "<unknown-file>"


def normalized_source_line(source_line: str | None, location_line: int | None) -> str:
    if source_line:
        return re.sub(r"\s+", " ", source_line.strip())
    if location_line is not None:
        return f"<line:{location_line}>"
    return "<source-unavailable>"


def fn_name(signature: str | None, normalized_frame_value: str | None) -> str:
    if signature:
        matched = FN_NAME_RE.search(signature)
        if matched:
            return matched.group(1)
    if normalized_frame_value:
        return normalized_frame_value.split("::")[-1]
    return "unknown"


def short_commit(commit_hash: str | None, fallback: str) -> str:
    return commit_hash[:9] if commit_hash else fallback


def occurrence_reference(source_log: Path, candidate_line: int) -> tuple[str, tuple[str, int]]:
    source_log_text = str(source_log)
    return f"{source_log_text}:{candidate_line}", (source_log_text, candidate_line)


def determine_output_path(logs_root: Path, output: str | None) -> Path:
    timestamp = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    default_name = f"random-report-{timestamp}.md"
    if output is None:
        candidate = logs_root / default_name
    else:
        requested = Path(output)
        if requested.exists() and requested.is_dir():
            candidate = requested / default_name
        elif output.endswith("/") or output.endswith("\\"):
            candidate = requested / default_name
        else:
            candidate = requested
    candidate = candidate.resolve()
    candidate.parent.mkdir(parents=True, exist_ok=True)
    if candidate.exists():
        base = candidate.stem
        suffix = candidate.suffix or ".md"
        counter = 1
        while True:
            alternate = candidate.with_name(f"{base}-{counter}{suffix}")
            if not alternate.exists():
                return alternate
            counter += 1
    return candidate


def collect_runs(logs_root: Path, since: dt.datetime | None, until: dt.datetime | None) -> list[dict[str, object]]:
    runs: list[dict[str, object]] = []
    for path in sorted(logs_root.iterdir()):
        if not path.is_dir():
            continue
        run = parse_run(path)
        if not run:
            continue
        run_dt = run["run_dt"]
        assert isinstance(run_dt, dt.datetime)
        if since and run_dt < since:
            continue
        if until and run_dt > until:
            continue
        runs.append(run)
    return runs


def summarize_occurrence_paths(occ_paths: list[str]) -> tuple[str, list[str]]:
    total = len(occ_paths)
    label = f"{total} occurrence" if total == 1 else f"{total} occurrences"
    if total <= 6:
        return label, occ_paths
    omitted_occurrences = len(occ_paths) - 6
    displayed_paths = occ_paths[:3] + [f"<omitted {omitted_occurrences} occurrences>"] + occ_paths[-3:]
    return label, displayed_paths


def markdown_code_span(value: str) -> str:
    longest_run = max((len(match.group()) for match in re.finditer(r"`+", value)), default=0)
    delimiter = "`" * (longest_run + 1)
    padding = " " if value.startswith("`") or value.endswith("`") else ""
    return f"{delimiter}{padding}{value}{padding}{delimiter}"


def render_report(
    logs_root: Path,
    runs: list[dict[str, object]],
    case_groups: dict[str, dict[tuple[str, str, str], dict[str, object]]],
    output_path: Path,
    since: dt.datetime | None,
    until: dt.datetime | None,
) -> None:
    case_runs: dict[str, list[dict[str, object]]] = defaultdict(list)
    total_occurrences = 0
    for run in runs:
        case = str(run["case"])
        case_runs[case].append(run)
    for groups in case_groups.values():
        for group in groups.values():
            total_occurrences += int(group["count"])

    lines: list[str] = []
    append = lines.append
    now = dt.datetime.now()

    append("# Random Test Fatal Report")
    append("")
    append(f"- Generated at: `{now.strftime('%Y-%m-%d %H:%M:%S')}`")
    append(f"- Logs root parsed: {markdown_code_span(str(logs_root))}")
    if since or until:
        since_text = since.strftime("%Y-%m-%d %H:%M:%S") if since else "beginning"
        until_text = until.strftime("%Y-%m-%d %H:%M:%S") if until else "latest"
        append(f"- Time span requested: `{since_text}` ~ `{until_text}`")
    else:
        append("- Time span requested: `all logs under the input path`")
    append(f"- Total run directories parsed: `{len(runs)}`")
    append(f"- Total fatal occurrences found: `{total_occurrences}`")
    append("")
    append("## Parsed Log Paths")
    for run in sorted(runs, key=lambda item: item["run_dt"]):
        append(f"- {markdown_code_span(str(run['path']))}")
    append("")
    append("## Test Cases")

    for case_name in sorted(case_runs):
        run_list = sorted(case_runs[case_name], key=lambda item: item["run_dt"])
        groups = case_groups.get(case_name, {})
        ordered_groups = sorted(
            groups.values(),
            key=lambda group: (-int(group["count"]), group["first_dt"] or run_list[0]["run_dt"]),
        )
        append("")
        if case_name[0].isspace() or case_name[-1].isspace():
            append(f"### Test Case urlencoded:{quote(case_name, safe='')}")
        else:
            append(f"### Test Case {markdown_code_span(case_name)}")
        append(
            f"- Time span of logs: `{run_list[0]['run_dt'].strftime('%Y-%m-%d %H:%M:%S')}` ~ "
            f"`{run_list[-1]['run_dt'].strftime('%Y-%m-%d %H:%M:%S')}`"
        )
        append(f"- Number of test runs: `{len(run_list)}`")
        append(f"- Fatal error groups aggregated by call site: `{len(ordered_groups)}`")

        for index, group in enumerate(ordered_groups, 1):
            append("")
            append(f"#### Group {index}: `{group['title_name']}@{group['title_file']}`")
            append(f"- Number of occurrence: `{group['count']}`")
            append("- Call site:")
            variants = sorted(
                group["variants"].values(),
                key=lambda item: (item["file"] or "", item["line"] or 0, sorted(item["commits"])),
            )
            for variant in variants:
                commits = ", ".join(sorted(variant["commits"]))
                signature = variant["signature"] or variant["frame"] or "<unknown-signature>"
                file_name = variant["file"] or "<unknown-file>"
                line_no = variant["line"] if variant["line"] is not None else "?"
                append(f"  - commits `{commits}`: `{signature}` at `{file_name}:{line_no}`")
                if variant["source_line"]:
                    append(f"    source: `{variant['source_line']}`")
            if group["all_texts"] is not None:
                append("- Full fatal error lines of all occurrence:")
                for fatal_text in group["all_texts"]:
                    append("```text")
                    append(fatal_text)
                    append("```")
            else:
                append("- Full fatal error line of first occurrence:")
                append("```text")
                append(group["first_text"])
                append("```")
            occurrence_label, displayed_paths = summarize_occurrence_paths(group["occ_paths"])
            append(f"- Logs path of {occurrence_label}:")
            for occurrence_path in displayed_paths:
                append(f"  - {markdown_code_span(occurrence_path)}")

    output_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Parse random-test logs and generate a markdown fatal-error report."
    )
    parser.add_argument("logs_root", help="Directory that contains <test-case>-logs-<date>-<time>-<git-hash> runs")
    parser.add_argument(
        "--since",
        help="Optional lower bound on run start time. Use absolute time like '2026-03-09' or '2026-03-09 00:00:00'.",
    )
    parser.add_argument(
        "--until",
        help="Optional upper bound on run start time. Use absolute time like '2026-03-16 23:59:59'.",
    )
    parser.add_argument(
        "--output",
        help="Optional report path or directory. Default: write random-report-<timestamp>.md under logs_root.",
    )
    parser.add_argument(
        "--repo-root",
        help="Optional repository root for git source lookups. Default: infer from the script location.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    logs_root = Path(args.logs_root).resolve()
    if not logs_root.is_dir():
        die(f"logs root does not exist or is not a directory: {logs_root}")

    since = parse_time_arg(args.since)
    until = parse_time_arg(args.until)
    if since and until and since > until:
        die("--since must be earlier than or equal to --until")

    repo_root = infer_repo_root(args.repo_root)
    if not repo_root.is_dir():
        die(f"repo root does not exist: {repo_root}")

    git_resolver = GitResolver(repo_root)
    runs = collect_runs(logs_root, since, until)
    if not runs:
        die("no matching run directories found under the provided logs root and time span")

    case_groups: dict[str, dict[tuple[str, str, str], dict[str, object]]] = defaultdict(dict)

    for run in runs:
        run_path = Path(run["path"])
        run_commit = git_resolver.resolve_commit(str(run["short_hash"]))
        error_dir = run_path / "error-logs"
        if not error_dir.exists():
            continue
        for error_file in sorted(error_dir.rglob("*")):
            if not error_file.is_file():
                continue
            text = error_file.read_text("utf-8", errors="replace")
            occurrences = (
                [(error_file, candidate) for candidate in collect_candidates(text)]
                if FATAL_KEYWORD_RE.search(text)
                else []
            )
            if not occurrences:
                detail_dir = run_path / "logs" / f"{error_file.stem}_tc"
                if detail_dir.exists():
                    for detail_file in sorted(detail_dir.glob("tikv*.log")):
                        detail_text = detail_file.read_text("utf-8", errors="replace")
                        if not FATAL_KEYWORD_RE.search(detail_text):
                            continue
                        for candidate in collect_candidates(detail_text):
                            occurrences.append((detail_file, candidate))
            if not occurrences:
                continue
            source_log_commits: dict[Path, str | None] = {}
            error_log_commit = run_commit
            if error_log_commit is None:
                error_log_commit = resolve_commit_from_detail_logs(
                    run_path, error_file.stem, git_resolver
                )
            for source_log, _ in occurrences:
                if source_log in source_log_commits:
                    continue
                commit_hash = run_commit
                if source_log == error_file:
                    commit_hash = error_log_commit
                else:
                    detail_commit = resolve_commit_from_log(source_log, git_resolver)
                    if detail_commit is not None:
                        commit_hash = detail_commit
                source_log_commits[source_log] = commit_hash

            for source_log, candidate in occurrences:
                commit_hash = source_log_commits[source_log]
                parsed = parse_candidate_fields(candidate)

                source_line = None
                signature = None
                if parsed["location_file"] and parsed["location_line"]:
                    source_line, signature = git_resolver.resolve_source(
                        commit_hash,
                        str(parsed["location_file"]),
                        int(parsed["location_line"]),
                    )

                normalized_frame_value = normalize_frame(parsed["frame"])
                group_key = (
                    normalized_frame_value or signature or source_key_fragment(parsed["location_file"]),
                    source_key_fragment(parsed["location_file"]),
                    normalized_source_line(source_line, parsed["location_line"]),
                )

                case_name = str(run["case"])
                groups = case_groups[case_name]
                if group_key not in groups:
                    groups[group_key] = {
                        "count": 0,
                        "first_dt": None,
                        "first_path": None,
                        "first_occurrence_key": None,
                        "first_text": None,
                        "title_name": None,
                        "title_file": None,
                        "variants": {},
                        "occ_paths": [],
                        "all_texts": [] if "tpc" in case_name.lower() else None,
                    }
                group = groups[group_key]
                fatal_dt = parsed["fatal_dt"] or run["run_dt"]
                occurrence_path, occurrence_key = occurrence_reference(
                    source_log, int(parsed["candidate_line"])
                )
                group["count"] += 1
                group["occ_paths"].append(occurrence_path)
                if group["all_texts"] is not None:
                    group["all_texts"].append(parsed["fatal_text"])
                if (
                    group["first_dt"] is None
                    or fatal_dt < group["first_dt"]
                    or (
                        fatal_dt == group["first_dt"]
                        and (
                            group["first_occurrence_key"] is None
                            or occurrence_key < group["first_occurrence_key"]
                        )
                    )
                ):
                    group["first_dt"] = fatal_dt
                    group["first_path"] = occurrence_path
                    group["first_occurrence_key"] = occurrence_key
                    group["first_text"] = parsed["fatal_text"]
                    group["title_name"] = fn_name(signature, normalized_frame_value)
                    group["title_file"] = parsed["location_file"] or "<unknown-file>"

                variant_key = (
                    signature or normalized_frame_value or "<unknown-signature>",
                    parsed["location_file"] or "<unknown-file>",
                    parsed["location_line"] or 0,
                    normalized_source_line(source_line, parsed["location_line"]),
                )
                if variant_key not in group["variants"]:
                    group["variants"][variant_key] = {
                        "commits": set(),
                        "signature": signature,
                        "frame": normalized_frame_value,
                        "file": parsed["location_file"],
                        "line": parsed["location_line"],
                        "source_line": source_line,
                    }
                group["variants"][variant_key]["commits"].add(
                    short_commit(commit_hash, str(run["short_hash"]))
                )

    output_path = determine_output_path(logs_root, args.output)
    render_report(logs_root, runs, case_groups, output_path, since, until)
    print(output_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
