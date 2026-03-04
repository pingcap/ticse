#!/usr/bin/env python3
"""Shared utilities for the RBP (Rule-Based bug Patrol) pipeline."""

import json
import re
import subprocess
import time
from datetime import datetime, timezone


class PromptTooLongError(Exception):
    pass


def run_model(prompt: str, model: str, retries: int = 3) -> str:
    """Call an LLM CLI (claude or codex) with the given prompt."""
    if model not in ["claude", "codex"]:
        raise ValueError("model must be 'claude' or 'codex'")

    for attempt in range(retries):
        try:
            if model == "codex":
                proc = subprocess.run(
                    ["codex", "exec", "--skip-git-repo-check", "-o", "/dev/stdout", "-"],
                    input=prompt,
                    capture_output=True,
                    text=True,
                    timeout=300,
                    cwd="/tmp",
                )
            else:
                proc = subprocess.run(
                    [model, "-p", "--output-format", "json"],
                    input=prompt,
                    capture_output=True,
                    text=True,
                    timeout=300,
                    cwd="/tmp",
                )

            if model == "claude" and proc.stdout.strip():
                envelope = json.loads(proc.stdout.strip())
                if envelope.get("is_error"):
                    err_msg = envelope.get("result", "unknown error")
                    if "too long" in err_msg.lower():
                        raise PromptTooLongError(err_msg)
                    raise RuntimeError(err_msg)
                output = envelope.get("result", "")
            else:
                if proc.returncode != 0:
                    raise RuntimeError(
                        f"rc={proc.returncode} stderr={proc.stderr[:500]}"
                    )
                output = proc.stdout.strip()

            if not output:
                raise RuntimeError("Empty model output")

            return output

        except PromptTooLongError:
            raise
        except Exception:
            if attempt == retries - 1:
                raise
            time.sleep(1.5 * (2**attempt))

    return ""


def parse_json_loose(raw: str) -> dict:
    """Parse JSON, falling back to first {...} block from mixed output."""
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        m = re.search(r"\{[^{}]*\}", raw, re.DOTALL)
        if m:
            return json.loads(m.group())
        raise


def load_rules(rules_path: str) -> list:
    """Load all rules from a JSONL file."""
    rules = []
    with open(rules_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                rules.append(json.loads(line))
    return rules


def resolve_rule(rules: list, identifier: str) -> tuple:
    """Resolve a rule by index (number) or commit hash prefix.

    Returns (index, rule) where index is 1-based.
    """
    # Try as integer index
    try:
        idx = int(identifier)
        if 1 <= idx <= len(rules):
            return idx, rules[idx - 1]
        raise RuntimeError(f"Rule index {idx} out of range (1-{len(rules)})")
    except ValueError:
        pass

    # Try as commit hash prefix
    matches = []
    for i, rule in enumerate(rules):
        cid = rule.get("commit_id", "")
        if cid.startswith(identifier):
            matches.append((i + 1, rule))

    if len(matches) == 1:
        return matches[0]
    if len(matches) == 0:
        raise RuntimeError(f"No rule matches '{identifier}'")

    lines = [
        f"  #{idx}  {r.get('commit_id', '?')[:10]}  {r.get('subject', '?')[:60]}"
        for idx, r in matches
    ]
    raise RuntimeError(
        f"Ambiguous: '{identifier}' matches {len(matches)} rules:\n"
        + "\n".join(lines)
    )


def print_rule_summary(idx: int, rule: dict):
    """Print a confirmation line for the selected rule."""
    cid = rule.get("commit_id", "?")[:10]
    subject = rule.get("subject", "?")[:70]
    category = rule.get("bug_category", "?")
    general = rule.get("general_rule", "?")[:80]
    print(f'[RULE] #{idx}  {cid}  "{subject}"')
    print(f"  category: {category}")
    print(f'  rule: "{general}"')


def list_rules(rules: list):
    """Print all rules with index/id/summary."""
    for i, rule in enumerate(rules, start=1):
        cid = rule.get("commit_id", "?")[:10]
        category = rule.get("bug_category", "?")[:20]
        subject = rule.get("subject", "?")[:60]
        print(f'  #{i}  {cid}  {category:<20}  "{subject}"')


def rule_short_id(rule: dict) -> str:
    """Get short identifier for output file naming."""
    cid = rule.get("commit_id", "")
    return cid[:8] if cid else "unknown"


def load_history(history_path: str) -> list:
    """Load history records from JSONL file."""
    records = []
    try:
        with open(history_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    records.append(json.loads(line))
                except json.JSONDecodeError:
                    # Keep history robust even if one line is malformed.
                    continue
    except FileNotFoundError:
        return []
    return records


def build_latest_history_map(records: list) -> dict:
    """Build latest record map by commit_id from history records."""
    latest = {}
    for r in records:
        cid = r.get("commit_id")
        if cid:
            latest[cid] = r
    return latest


def parse_status_list(raw: str) -> set:
    return {s.strip() for s in raw.split(",") if s.strip()}


def should_skip_by_history(
    commit_id: str,
    latest_by_commit: dict,
    skip_statuses: set,
) -> tuple:
    """Return (should_skip, latest_record_or_none)."""
    rec = latest_by_commit.get(commit_id)
    if not rec:
        return False, None
    status = rec.get("status", "")
    return status in skip_statuses, rec


def append_history(history_path: str, record: dict):
    """Append one JSON record into history JSONL."""
    record = dict(record)
    record.setdefault("updated_at", datetime.now(timezone.utc).isoformat())
    with open(history_path, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


def add_rule_args(parser):
    """Add common --rules / --rule / --list-rules arguments to a parser."""
    parser.add_argument("--rules", default="s2_rules.jsonl", help="Rules JSONL file (default: s2_rules.jsonl)")
    parser.add_argument("--rule", required=False, help="Rule identifier: index number or commit hash prefix")
    parser.add_argument("--list-rules", action="store_true", help="List all rules and exit")


def require_rule(args) -> tuple:
    """Load rules, handle --list-rules, resolve --rule. Returns (rules, idx, rule, short_id)."""
    rules = load_rules(args.rules)
    if not rules:
        raise RuntimeError(f"No rules found in {args.rules}")

    if args.list_rules:
        list_rules(rules)
        raise SystemExit(0)

    if not args.rule:
        raise RuntimeError("--rule is required (use --list-rules to see available rules)")

    idx, rule = resolve_rule(rules, args.rule)
    print_rule_summary(idx, rule)
    sid = rule_short_id(rule)
    return rules, idx, rule, sid
