#!/usr/bin/env python3
import argparse
import concurrent.futures as cf
import hashlib
import json
import os
import re
import subprocess
import tempfile
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

REPO = "tidbcloud/cloud-storage-engine"
PATHS = [
    "components/kvengine",
    "components/rfengine",
    "components/rfstore",
    "components/tikv_kv/src/rfstore_impls.rs",
    "components/file_system",
]
KEYWORD_RE = re.compile(
    r"(fix|bug|panic|crash|data loss|corrupt|recovery|race|deadlock|hang|inconsist|lost|missing|error|fail|leak|wrong|overflow|underflow|regress|unsafe)",
    re.I,
)
PR_NUM_RE = re.compile(r"\(#(\d+)\)")
ISSUE_REF_RE = re.compile(r"#(\d+)")
MAX_TEXT_CHARS = 20000
MAX_DIFF_CHARS = 40000
CLEAN_VERSION = "v3"
DECIDE_VERSION = "v1"
CLAUDE_MODEL = "sonnet"
TRIVIAL_COMMENT_RE = re.compile(
    r"^(lgtm|looks good|approved|ok|sgtm|ptal|done|thanks|thank you|nit|nits|\+1|:?\+1)([\s.!:;\-)\]]+.*)?$",
    re.I,
)
LOG_EVERY_COMMITS = 200
LOG_EVERY_DECISIONS = 10
LOG_EVERY_PR_META = 25
SECTION_HEADERS = ["PR_BODY", "REVIEWS", "REVIEW_COMMENTS", "PR_COMMENTS", "DIFF"]
ISSUE_HEADER_RE = re.compile(r"^<<ISSUE #(\d+)(.*?)>>$")

@dataclass(frozen=True)
class Commit:
    sha: str
    date: str
    subject: str


def find_repo_root() -> Path:
    cur = Path(__file__).resolve()
    for parent in [cur] + list(cur.parents):
        if (parent / ".git").exists():
            return parent
    raise RuntimeError("repo root not found")


def log(msg: str) -> None:
    ts = time.strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def run(cmd, *, cwd=None, input_text=None, timeout=None, retries=1, allow_fail=False) -> str:
    last_err = ""
    for i in range(max(1, retries)):
        res = subprocess.run(
            cmd,
            cwd=cwd,
            input=input_text,
            text=True,
            capture_output=True,
            timeout=timeout,
        )
        if res.returncode == 0:
            return res.stdout.strip()
        last_err = res.stderr.strip()
        time.sleep(0.5 * (i + 1))
    if allow_fail:
        return ""
    raise RuntimeError(f"cmd failed: {' '.join(cmd)}\n{last_err}")


def git_candidates(repo_root: Path) -> list[Commit]:
    cmd = [
        "git",
        "log",
        "--date=short",
        "--pretty=format:%H|%ad|%s",
        "--",
        *PATHS,
    ]
    out = run(cmd, cwd=repo_root)
    commits: list[Commit] = []
    for line in out.splitlines():
        if not line.strip():
            continue
        sha, date, subject = line.split("|", 2)
        if not KEYWORD_RE.search(subject):
            continue
        commits.append(Commit(sha=sha, date=date, subject=subject))
    return commits


def load_cache(cache_path: Path) -> dict[str, dict]:
    if not cache_path.exists():
        return {}
    cache = {}
    for line in cache_path.read_text().splitlines():
        try:
            obj = json.loads(line)
            key = obj.get("key")
            if key:
                cache[key] = obj
        except Exception:
            continue
    return cache


def load_jsonl_list(path: Path) -> list[dict]:
    items: list[dict] = []
    if not path.exists():
        return items
    for line in path.read_text().splitlines():
        if not line.strip():
            continue
        try:
            obj = json.loads(line)
        except Exception:
            continue
        if isinstance(obj, dict):
            items.append(obj)
    return items


def load_meta_cache(cache_path: Path, watermark: str) -> tuple[dict[str, dict], bool, str]:
    if not cache_path.exists():
        return {}, False, ""
    cache = {}
    cached_watermark = ""
    for line in cache_path.read_text().splitlines():
        try:
            obj = json.loads(line)
            key = obj.get("key")
            if not key:
                continue
            if key == "meta:watermark":
                cached_watermark = obj.get("sha") or ""
                continue
            cache[key] = obj
        except Exception:
            continue
    valid = bool(watermark) and cached_watermark == watermark
    return cache, valid, cached_watermark


def append_meta_watermark(cache_path: Path, watermark: str) -> None:
    if not watermark:
        return
    obj = {
        "key": "meta:watermark",
        "sha": watermark,
        "fetched": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    append_cache(cache_path, obj)


def append_cache(cache_path: Path, obj: dict) -> None:
    with cache_path.open("a") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")


PROMPT_DIR = Path(__file__).resolve().parent / "prompts"
PROMPT_HASHES: dict[str, str] = {}


def _load_prompt(name: str, **kwargs: str) -> str:
    path = PROMPT_DIR / name
    template = path.read_text()
    for k, v in kwargs.items():
        template = template.replace(f"{{{k}}}", v)
    return template


def _prompt_file_hash(name: str) -> str:
    cached = PROMPT_HASHES.get(name)
    if cached:
        return cached
    path = PROMPT_DIR / name
    if not path.exists():
        raise FileNotFoundError(f"missing prompt: {path}")
    digest = hashlib.sha256(path.read_text().encode("utf-8")).hexdigest()[:12]
    PROMPT_HASHES[name] = digest
    return digest


def _combined_prompt_hash(names: list[str]) -> str:
    payload = "|".join(_prompt_file_hash(n) for n in names)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:12]


def _llm_run(repo_root: Path, prompt: str, model: str) -> str:
    if model == "claude":
        cmd = ["claude", "-p", "--model", CLAUDE_MODEL]
        res = subprocess.run(cmd, input=prompt, text=True, capture_output=True)
        if res.returncode != 0:
            log(f"claude error (rc={res.returncode}): {res.stderr[:200]}")
            return ""
        return res.stdout.strip()
    if model != "codex":
        return ""

    with tempfile.NamedTemporaryFile(prefix="codex_last_", suffix=".txt", delete=False) as tmp:
        last_path = tmp.name
    cmd = [
        "codex",
        "exec",
        "--sandbox",
        "read-only",
        "--color",
        "never",
        "-C",
        str(repo_root),
        "--output-last-message",
        last_path,
    ]
    try:
        res = subprocess.run(cmd, input=prompt, text=True, capture_output=True, check=False)
        if res.returncode != 0:
            log(f"codex error (rc={res.returncode}): {res.stderr[:200]}")
        return Path(last_path).read_text().strip()
    finally:
        try:
            os.remove(last_path)
        except Exception:
            pass


def _json_from_text(text: str) -> Optional[dict]:
    if not text:
        return None
    raw = text.strip()
    try:
        return json.loads(raw)
    except Exception:
        pass
    if "{" in raw and "}" in raw:
        try:
            sub = raw[raw.find("{") : raw.rfind("}") + 1]
            return json.loads(sub)
        except Exception:
            pass
    m = re.search(r"\{[^{}]*\"keep\"[^{}]*\}", raw, re.S)
    if m:
        try:
            return json.loads(m.group(0))
        except Exception:
            return None
    return None


def llm_decide(
    repo_root: Path,
    text: str,
    key: str,
    cache_path: Path,
    cache: dict[str, dict],
    cache_lock: threading.Lock,
    model: str,
) -> dict:
    cached = cache.get(key)
    if cached:
        return cached

    prompt = _load_prompt("phase1_decide.md", text=text)

    last_msg = _llm_run(repo_root, prompt, model)
    obj = _json_from_text(last_msg)

    if obj is None:
        retry_prompt = _load_prompt("phase1_decide_retry.md", text=text)
        last_msg2 = _llm_run(repo_root, retry_prompt, model)
        obj = _json_from_text(last_msg2)

    if obj is None:
        obj = {
            "keep": False,
            "label": "parse_fallback",
            "reason": f"{model}_non_json",
        }

    result = {
        "key": key,
        "keep": bool(obj.get("keep", False)),
        "label": obj.get("label", ""),
        "reason": obj.get("reason", ""),
    }
    with cache_lock:
        cache[key] = result
        append_cache(cache_path, result)
    return result


def llm_clean_text(
    repo_root: Path,
    text: str,
    key: str,
    cache_path: Path,
    cache: dict[str, dict],
    cache_lock: threading.Lock,
    model: str,
) -> str:
    cached = cache.get(key)
    if cached:
        return cached.get("text", "")
    if not text.strip():
        return ""
    if len(text) > MAX_TEXT_CHARS:
        text = text[:MAX_TEXT_CHARS] + "\n[TRUNCATED]"

    prompt = (
        "You are a storage engine development expert. Filter the following PR/issue text.\n"
        "Remove noise: conflict logs, stack traces, CI/build logs, test logs, monitoring/metrics-only text, repeated quoted text, trivial acknowledgements (e.g., LGTM/Approved/Thanks/+1/OK).\n"
        "Keep only bug-relevant info: problem, impact, repro, root cause, fix, tests, constraints.\n"
        "Output plain text only (no markdown), or 'EMPTY' if nothing relevant.\n\n"
        f"Text:\n{text}\n"
    )

    last_msg = _llm_run(repo_root, prompt, model)
    cleaned = last_msg.strip() if last_msg else ""
    if cleaned == "EMPTY":
        cleaned = ""

    result = {"key": key, "text": cleaned}
    with cache_lock:
        cache[key] = result
        append_cache(cache_path, result)
    return cleaned


def llm_clean_diff(
    repo_root: Path,
    diff_text: str,
    key: str,
    cache_path: Path,
    cache: dict[str, dict],
    cache_lock: threading.Lock,
    model: str,
) -> str:
    cached = cache.get(key)
    if cached:
        return cached.get("text", "")
    if not diff_text.strip():
        return ""
    if len(diff_text) > MAX_DIFF_CHARS:
        diff_text = diff_text[:MAX_DIFF_CHARS] + "\n[TRUNCATED]"

    prompt = (
        "You are a storage engine development expert. Filter the following PR diff.\n"
        "Keep only hunks that are likely related to correctness/reliability fixes (data loss, wrong answer, unavailability).\n"
        "Remove: test-only changes, refactors without behavior change, formatting, comments/logging/metrics/monitoring-only, renames.\n"
        "Output the remaining diff hunks only (still in diff format), or 'EMPTY' if nothing relevant.\n\n"
        f"Diff:\n{diff_text}\n"
    )

    last_msg = _llm_run(repo_root, prompt, model)
    cleaned = last_msg.strip() if last_msg else ""
    if cleaned == "EMPTY":
        cleaned = ""

    result = {"key": key, "text": cleaned}
    with cache_lock:
        cache[key] = result
        append_cache(cache_path, result)
    return cleaned


def _section_block(name: str, text: str, max_chars: int) -> str:
    if not text.strip():
        return f"<<{name}>>\n"
    if len(text) > max_chars:
        text = text[:max_chars] + "\n[TRUNCATED]"
    return f"<<{name}>>\n{text}\n"


def build_pr_bundle(details: dict) -> str:
    parts = []
    parts.append(_section_block("PR_BODY", details.get("body", ""), MAX_TEXT_CHARS))
    parts.append(_section_block("REVIEWS", combine_reviews(details.get("reviews") or []), MAX_TEXT_CHARS))
    parts.append(_section_block("REVIEW_COMMENTS", combine_review_comments(details.get("review_comments") or []), MAX_TEXT_CHARS))
    parts.append(_section_block("PR_COMMENTS", combine_issue_comments(details.get("pr_comments") or []), MAX_TEXT_CHARS))
    parts.append(_section_block("DIFF", details.get("diff", ""), MAX_DIFF_CHARS))

    for iss in details.get("issues") or []:
        num = iss.get("number")
        title = (iss.get("title") or "").strip()
        header = f"<<ISSUE #{num} {title}>>"
        combined = (iss.get("body") or "") + "\n\n" + combine_issue_comments(iss.get("comments") or [])
        if len(combined) > MAX_TEXT_CHARS:
            combined = combined[:MAX_TEXT_CHARS] + "\n[TRUNCATED]"
        parts.append(header + "\n" + combined + "\n")

    return "\n".join(parts).strip() + "\n"


def parse_clean_bundle(text: str) -> tuple[dict, dict]:
    sections = {name: "" for name in SECTION_HEADERS}
    issues: dict[int, str] = {}
    cur_section = None
    cur_issue = None
    for line in (text or "").splitlines():
        m_issue = ISSUE_HEADER_RE.match(line.strip())
        if m_issue:
            num = int(m_issue.group(1))
            issues.setdefault(num, "")
            cur_issue = num
            cur_section = None
            continue
        m_section = re.match(r"^<<([A-Z_]+)>>$", line.strip())
        if m_section:
            name = m_section.group(1)
            cur_section = name if name in sections else None
            cur_issue = None
            continue
        if cur_issue is not None:
            issues[cur_issue] += line + "\n"
        elif cur_section:
            sections[cur_section] += line + "\n"

    for k in list(sections.keys()):
        v = sections[k].strip()
        sections[k] = "" if v == "EMPTY" else v
    for k in list(issues.keys()):
        v = issues[k].strip()
        issues[k] = "" if v == "EMPTY" else v
    return sections, issues


def llm_clean_bundle(
    repo_root: Path,
    bundle_text: str,
    key: str,
    cache_path: Path,
    cache: dict[str, dict],
    cache_lock: threading.Lock,
    model: str,
) -> dict:
    cached = cache.get(key)
    if cached:
        return cached
    if not bundle_text.strip():
        return {"key": key, "text": ""}

    prompt = _load_prompt("phase1_clean_bundle.md", bundle_text=bundle_text)

    last_msg = _llm_run(repo_root, prompt, model)
    cleaned = last_msg.strip() if last_msg else ""
    result = {"key": key, "text": cleaned}
    with cache_lock:
        cache[key] = result
        append_cache(cache_path, result)
    return result


def pr_number_from_subject(subject: str) -> Optional[int]:
    m = PR_NUM_RE.search(subject or "")
    if not m:
        return None
    try:
        return int(m.group(1))
    except Exception:
        return None


def gh_prs_for_commit(sha: str) -> list[int]:
    try:
        out = run([
            "gh",
            "api",
            "-H",
            "Accept: application/vnd.github+json",
            f"repos/{REPO}/commits/{sha}/pulls",
        ], retries=3, allow_fail=True)
        if not out:
            return []
        prs = json.loads(out)
    except Exception:
        return []
    nums: list[int] = []
    for pr in prs:
        num = pr.get("number")
        if isinstance(num, int):
            nums.append(num)
    return nums


def gh_pr_details(num: int) -> dict:
    pr_raw = run(["gh", "api", f"repos/{REPO}/pulls/{num}"], retries=3, allow_fail=True)
    pr = json.loads(pr_raw) if pr_raw else {}
    reviews_raw = run(["gh", "api", f"repos/{REPO}/pulls/{num}/reviews"], retries=3, allow_fail=True)
    reviews = json.loads(reviews_raw) if reviews_raw else []
    review_comments_raw = run(["gh", "api", f"repos/{REPO}/pulls/{num}/comments"], retries=3, allow_fail=True)
    review_comments = json.loads(review_comments_raw) if review_comments_raw else []
    pr_comments_raw = run(["gh", "api", f"repos/{REPO}/issues/{num}/comments"], retries=3, allow_fail=True)
    pr_comments = json.loads(pr_comments_raw) if pr_comments_raw else []
    closing_raw = run([
        "gh",
        "pr",
        "view",
        str(num),
        "--json",
        "closingIssuesReferences",
    ], retries=3, allow_fail=True)
    closing = json.loads(closing_raw) if closing_raw else {}
    closing_issues = closing.get("closingIssuesReferences") or []

    issue_nums = set()
    for iss in closing_issues:
        inum = iss.get("number")
        if isinstance(inum, int):
            issue_nums.add(inum)
    body = pr.get("body") or ""
    for m in ISSUE_REF_RE.findall(body):
        try:
            issue_nums.add(int(m))
        except Exception:
            pass
    issue_nums.discard(num)

    issues = []
    for inum in sorted(issue_nums):
        issue_raw = run(["gh", "api", f"repos/{REPO}/issues/{inum}"], retries=3, allow_fail=True)
        if not issue_raw:
            continue
        issue = json.loads(issue_raw)
        if issue.get("pull_request"):
            continue
        comments_raw = run(["gh", "api", f"repos/{REPO}/issues/{inum}/comments"], retries=3, allow_fail=True)
        comments = json.loads(comments_raw) if comments_raw else []
        issues.append({
            "number": inum,
            "title": issue.get("title"),
            "url": issue.get("html_url"),
            "body": issue.get("body") or "",
            "comments": comments,
        })

    diff = ""
    try:
        diff = run(["gh", "pr", "diff", str(num), "--color", "never"], retries=3, allow_fail=True)
    except Exception:
        diff = ""

    return {
        "number": num,
        "title": pr.get("title"),
        "url": pr.get("html_url"),
        "body": body,
        "merge_commit": pr.get("merge_commit_sha"),
        "diff": diff,
        "reviews": reviews,
        "review_comments": review_comments,
        "pr_comments": pr_comments,
        "issues": issues,
    }

def fetch_pr_meta(
    pr_num: int,
    cache_path: Path,
    cache: dict[str, dict],
    cache_lock: threading.Lock,
    *,
    use_cache: bool,
) -> tuple[int, str, str]:
    key = f"meta:pr:{pr_num}"
    if use_cache:
        cached = cache.get(key)
        if cached:
            pr_title = cached.get("title") or f"PR #{pr_num}"
            pr_body = cached.get("body") or ""
            return pr_num, pr_title, pr_body

    pr_title = f"PR #{pr_num}"
    pr_body = ""
    head_sha = ""
    try:
        pr_meta_raw = run(["gh", "api", f"repos/{REPO}/pulls/{pr_num}"], retries=3, allow_fail=True)
        if pr_meta_raw:
            pr_meta = json.loads(pr_meta_raw)
            pr_title = pr_meta.get("title") or pr_title
            pr_body = pr_meta.get("body") or ""
            head_sha = (pr_meta.get("head") or {}).get("sha") or ""
    except Exception:
        pass

    result = {
        "key": key,
        "pr": pr_num,
        "title": pr_title,
        "body": pr_body,
        "head_sha": head_sha,
        "fetched": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    with cache_lock:
        cache[key] = result
        append_cache(cache_path, result)
    return pr_num, pr_title, pr_body


def combine_reviews(reviews: list[dict]) -> str:
    lines = []
    for r in reviews:
        body = (r.get("body") or "").strip()
        if not body:
            continue
        if TRIVIAL_COMMENT_RE.match(body.lower()):
            continue
        user = r.get("user", {}).get("login") or ""
        url = r.get("html_url") or ""
        state = r.get("state") or ""
        lines.append(f"{user} {state} {url}\n{body}")
    return "\n\n".join(lines)


def combine_review_comments(comments: list[dict]) -> str:
    lines = []
    for c in comments:
        body = (c.get("body") or "").strip()
        if not body:
            continue
        if TRIVIAL_COMMENT_RE.match(body.lower()):
            continue
        user = c.get("user", {}).get("login") or ""
        url = c.get("html_url") or ""
        path = c.get("path") or ""
        pos = c.get("line") or c.get("position") or ""
        lines.append(f"{user} {url} {path}:{pos}\n{body}")
    return "\n\n".join(lines)


def combine_issue_comments(comments: list[dict]) -> str:
    lines = []
    for c in comments:
        body = (c.get("body") or "").strip()
        if not body:
            continue
        if TRIVIAL_COMMENT_RE.match(body.lower()):
            continue
        user = c.get("user", {}).get("login") or ""
        url = c.get("html_url") or ""
        lines.append(f"{user} {url}\n{body}")
    return "\n\n".join(lines)


def process_one_pr(
    repo_root: Path,
    pr_num: int,
    filter_reason: str,
    clean_cache: Path,
    clean_cache_map: dict[str, dict],
    cache_lock: threading.Lock,
    model: str,
    clean_hash: str,
    ruleset_version: str,
) -> dict:
    details = gh_pr_details(pr_num)
    bundle = build_pr_bundle(details)
    bundle_res = llm_clean_bundle(
        repo_root,
        bundle,
        f"clean:{CLEAN_VERSION}:{clean_hash}:{model}:pr:{pr_num}:bundle",
        clean_cache,
        clean_cache_map,
        cache_lock,
        model,
    )
    sections, issues_filtered = parse_clean_bundle(bundle_res.get("text", ""))
    issues_out = []
    for iss in details.get("issues") or []:
        inum = iss.get("number")
        issues_out.append({
            "number": inum,
            "title": iss.get("title"),
            "url": iss.get("url"),
            "filtered": issues_filtered.get(inum, ""),
        })
    return {
        "key": f"output:pr:{pr_num}",
        "number": pr_num,
        "title": details.get("title"),
        "url": details.get("url"),
        "merge_commit": details.get("merge_commit"),
        "filter_reason": filter_reason,
        "ruleset_version": ruleset_version,
        "body_filtered": sections.get("PR_BODY", ""),
        "reviews_filtered": sections.get("REVIEWS", ""),
        "review_comments_filtered": sections.get("REVIEW_COMMENTS", ""),
        "pr_comments_filtered": sections.get("PR_COMMENTS", ""),
        "diff_filtered": sections.get("DIFF", ""),
        "issues": issues_out,
    }


def build_markdown(items: list[dict], summary: dict) -> str:
    lines = []
    lines.append("# Fix PR -> Issue Context")
    lines.append(f"Generated: {summary['generated']}")
    lines.append("## Summary")
    lines.append(f"- Total commits scanned: {summary['total_commits']}")
    lines.append(f"- Commits processed: {summary['processed_commits']}")
    lines.append(f"- PRs scanned: {summary['prs_scanned']}")
    lines.append(f"- PRs kept: {summary['prs_kept']}")
    lines.append("## PRs")
    for item in items:
        lines.append(f"### PR #{item['number']} {item.get('title') or ''}".rstrip())
        if item.get("url"):
            lines.append(f"- PR: {item['url']}")
        if item.get("merge_commit"):
            lines.append(f"- Merge commit: https://github.com/{REPO}/commit/{item['merge_commit']}")
        if item.get("filter_reason"):
            lines.append(f"- LLM: {item['filter_reason']}")
        lines.append("- Description (filtered):")
        lines.append("```text")
        lines.append(item.get("body_filtered", ""))
        lines.append("```")

        lines.append("- Reviews (filtered):")
        lines.append("```text")
        lines.append(item.get("reviews_filtered", ""))
        lines.append("```")

        lines.append("- Review comments (filtered):")
        lines.append("```text")
        lines.append(item.get("review_comments_filtered", ""))
        lines.append("```")

        lines.append("- PR comments (filtered):")
        lines.append("```text")
        lines.append(item.get("pr_comments_filtered", ""))
        lines.append("```")

        lines.append("- Diff (filtered):")
        lines.append("```text")
        lines.append(item.get("diff_filtered", ""))
        lines.append("```")

        issues = item.get("issues") or []
        lines.append("- Issues:")
        if not issues:
            lines.append("  - (none)")
        else:
            for iss in issues:
                lines.append(f"  - Issue #{iss.get('number')} {iss.get('title') or ''}".rstrip())
                if iss.get("url"):
                    lines.append(f"    - {iss.get('url')}")
                lines.append("    - Description+comments (filtered):")
                lines.append("    ```text")
                lines.append(iss.get("filtered", ""))
                lines.append("    ```")
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description="Collect fix -> issue -> PR context")
    parser.add_argument("--test", nargs="?", const=2, type=int, help="process N PRs (default 2)")
    parser.add_argument("--workers", type=int, default=4, help="codex workers")
    parser.add_argument("--meta-workers", type=int, default=8, help="parallel PR meta fetchers")
    parser.add_argument(
        "--model",
        choices=["claude", "codex"],
        default="claude",
        help="LLM backend for filtering (claude uses sonnet)",
    )
    parser.add_argument(
        "--no-decision-pr-body",
        action="store_true",
        help="do not use GH PR title/body when deciding keep (faster, less accurate)",
    )
    parser.add_argument(
        "--render-only",
        action="store_true",
        help="only generate markdown from existing output JSONL, skip processing",
    )
    args = parser.parse_args()

    repo_root = find_repo_root()
    out_dir = repo_root / "agent" / "test"
    out_dir.mkdir(parents=True, exist_ok=True)

    decision_cache = out_dir / "phase1_codex_filter.jsonl"
    clean_cache = out_dir / "phase1_codex_clean.jsonl"
    meta_cache = out_dir / "phase1_pr_meta.jsonl"
    out_path = out_dir / "phase1_report.md"
    output_jsonl = out_dir / "phase1_pr_details.jsonl"

    decide_hash = _combined_prompt_hash(["phase1_decide.md", "phase1_decide_retry.md"])
    clean_hash = _prompt_file_hash("phase1_clean_bundle.md")
    ruleset_version = f"decide:{DECIDE_VERSION}:{decide_hash}|clean:{CLEAN_VERSION}:{clean_hash}"

    if args.render_only:
        items = load_jsonl_list(output_jsonl)
        summary = {
            "generated": time.strftime("%Y-%m-%d"),
            "total_commits": 0,
            "processed_commits": 0,
            "prs_scanned": len(items),
            "prs_kept": len(items),
        }
        out_path.write_text(build_markdown(items, summary))
        log(f"wrote {out_path} ({len(items)} PRs)")
        return

    decision_cache_map = load_cache(decision_cache)
    clean_cache_map = load_cache(clean_cache)
    cache_lock = threading.Lock()

    log(
        f"repo={repo_root} workers={args.workers} meta_workers={args.meta_workers} "
        f"test_limit={args.test or 'all'} llm={args.model}{' (sonnet)' if args.model == 'claude' else ''}"
    )
    commits = git_candidates(repo_root)
    log(f"commit candidates: {len(commits)} (paths={len(PATHS)})")
    candidates = commits
    pr_limit = args.test
    scanned_commits = 0

    pr_numbers: list[int] = []
    pr_numbers_set: set[int] = set()
    pr_seed: dict[int, str] = {}
    for c in candidates:
        scanned_commits += 1
        pr_num = pr_number_from_subject(c.subject)
        if pr_num:
            if pr_num not in pr_numbers_set:
                pr_numbers_set.add(pr_num)
                pr_numbers.append(pr_num)
                pr_seed.setdefault(pr_num, c.subject)
        else:
            prs = gh_prs_for_commit(c.sha)
            if prs:
                pr_num = prs[0]
                if pr_num not in pr_numbers_set:
                    pr_numbers_set.add(pr_num)
                    pr_numbers.append(pr_num)
                    pr_seed.setdefault(pr_num, c.subject)
        if scanned_commits % LOG_EVERY_COMMITS == 0:
            log(f"scanned commits: {scanned_commits}/{len(commits)} prs_found={len(pr_numbers)}")
        if pr_limit and len(pr_numbers) >= pr_limit:
            break

    log(f"prs discovered: {len(pr_numbers)} (recent-first)")
    use_pr_body = not args.no_decision_pr_body
    log(f"decision mode: {'pr_body' if use_pr_body else 'commit_subjects'}")

    pr_texts: dict[int, str] = {}
    if use_pr_body:
        meta_watermark = commits[0].sha if commits else ""
        meta_cache_map, meta_cache_valid, cached_watermark = load_meta_cache(meta_cache, meta_watermark)
        if meta_cache_valid:
            log(f"meta cache hit: watermark={meta_watermark}")
            for pr_num in pr_numbers:
                cached = meta_cache_map.get(f"meta:pr:{pr_num}")
                if cached:
                    pr_title = cached.get("title") or f"PR #{pr_num}"
                    pr_body = cached.get("body") or ""
                    pr_texts[pr_num] = f"{pr_title}\n{pr_body}"
                else:
                    pr_texts[pr_num] = pr_seed.get(pr_num) or f"PR #{pr_num}"
        else:
            log(
                "meta cache miss: "
                f"cached={cached_watermark or 'none'} current={meta_watermark or 'none'}"
            )
            log(f"fetching PR meta in parallel: {len(pr_numbers)} prs")
            with cf.ThreadPoolExecutor(max_workers=args.meta_workers) as ex:
                futs = {
                    ex.submit(
                        fetch_pr_meta,
                        pr_num,
                        meta_cache,
                        meta_cache_map,
                        cache_lock,
                        use_cache=False,
                    ): pr_num
                    for pr_num in pr_numbers
                }
                done = 0
                for fut in cf.as_completed(futs):
                    pr_num, pr_title, pr_body = fut.result()
                    pr_texts[pr_num] = f"{pr_title}\n{pr_body}"
                    done += 1
                    if done % LOG_EVERY_PR_META == 0 or done == len(futs):
                        log(f"fetched PR meta: {done}/{len(futs)}")
            append_meta_watermark(meta_cache, meta_watermark)
    else:
        for pr_num in pr_numbers:
            pr_texts[pr_num] = pr_seed.get(pr_num) or f"PR #{pr_num}"

    decisions = {}
    with cf.ThreadPoolExecutor(max_workers=args.workers) as ex:
        futs = {}
        for idx, pr_num in enumerate(pr_numbers, start=1):
            text = pr_texts.get(pr_num) or f"PR #{pr_num}"
            key = f"decide:{DECIDE_VERSION}:{decide_hash}:{args.model}:pr:{pr_num}"
            futs[ex.submit(
                llm_decide,
                repo_root,
                text,
                key,
                decision_cache,
                decision_cache_map,
                cache_lock,
                args.model,
            )] = pr_num

        decided = 0
        kept = 0
        for fut in cf.as_completed(futs):
            pr_num = futs[fut]
            try:
                result = fut.result()
                decisions[pr_num] = result
                if result.get("keep"):
                    kept += 1
            except Exception as e:
                decisions[pr_num] = {"key": f"pr:{pr_num}", "keep": True, "label": "error", "reason": str(e)}
                kept += 1
            decided += 1
            if decided % LOG_EVERY_DECISIONS == 0 or decided == len(futs):
                log(f"decisions: {decided}/{len(futs)} kept={kept}")

    kept_prs = [n for n in pr_numbers if decisions.get(n, {}).get("keep")]
    log(f"prs kept: {len(kept_prs)}")

    output_cache = load_cache(output_jsonl)
    done_prs = {
        v["number"]
        for v in output_cache.values()
        if "number" in v and v.get("ruleset_version") == ruleset_version
    }
    todo_prs = [n for n in kept_prs if n not in done_prs]
    log(f"prs to process: {len(todo_prs)} (already done: {len(done_prs)})")

    output_lock = threading.Lock()

    def _process_and_save(pr_num: int) -> int:
        filter_reason = decisions.get(pr_num, {}).get("reason", "")
        record = process_one_pr(
            repo_root, pr_num, filter_reason,
            clean_cache, clean_cache_map, cache_lock, args.model,
            clean_hash, ruleset_version,
        )
        with output_lock:
            append_cache(output_jsonl, record)
        return len(record.get("issues") or [])

    with cf.ThreadPoolExecutor(max_workers=args.workers) as ex:
        futs = {ex.submit(_process_and_save, n): n for n in todo_prs}
        done_count = 0
        for fut in cf.as_completed(futs):
            pr_num = futs[fut]
            done_count += 1
            try:
                n_issues = fut.result()
                log(f"done PR #{pr_num} ({done_count}/{len(todo_prs)}) issues={n_issues}")
            except Exception as e:
                log(f"error PR #{pr_num} ({done_count}/{len(todo_prs)}): {e}")

    all_output = load_cache(output_jsonl)
    kept_index = {n: i for i, n in enumerate(kept_prs)}
    items = sorted(
        [
            v for v in all_output.values()
            if v.get("number") in set(kept_prs) and v.get("ruleset_version") == ruleset_version
        ],
        key=lambda x: kept_index.get(x.get("number"), 1_000_000),
    )
    summary = {
        "generated": time.strftime("%Y-%m-%d"),
        "total_commits": len(commits),
        "processed_commits": scanned_commits,
        "prs_scanned": len(pr_numbers),
        "prs_kept": len(kept_prs),
    }
    out_path.write_text(build_markdown(items, summary))
    log(f"wrote {out_path}")

    # Reorder output jsonl to match recent-first PR order for easier inspection.
    if pr_numbers and all_output:
        order_index = {n: i for i, n in enumerate(pr_numbers)}
        all_items = list(all_output.values())

        def _order_key(item: dict) -> tuple[int, int]:
            num = item.get("number", 0)
            idx = order_index.get(num)
            if idx is None:
                return (1, -num)
            return (0, idx)

        all_items.sort(key=_order_key)
        output_jsonl.write_text(
            "\n".join(json.dumps(item, ensure_ascii=False) for item in all_items) + "\n"
        )


if __name__ == "__main__":
    main()
