#!/usr/bin/env python3
import argparse
import json
import re
import subprocess
import time


class PromptTooLongError(Exception):
    pass


PROMPT_TEMPLATE = """You are verifying whether a candidate code snippet violates a known bug-fix rule.

========================
RULE
========================
General Rule:
{general_rule}

Bug Category:
{bug_category}

Historical Seed Diff:
{seed_diff}

========================
CANDIDATE
========================
File: {file}:{start_line}-{end_line}

{snippet}

========================
TASK
========================
Return STRICT JSON ONLY:

{{
  "file": "{file}",
  "violation": true/false,
  "reason": "...",
  "confidence": 0.0-1.0
}}

Constraints:
- Only mark violation=true if invariant is clearly broken.
- Prefer precision over recall.
- If context missing, lower confidence.
- No markdown.
"""


def run_model(prompt: str, model: str, retries: int = 3) -> str:
    if model not in ["claude", "codex"]:
        raise ValueError("model must be 'claude' or 'codex'")

    for attempt in range(retries):
        try:
            if model == "codex":
                # Pass prompt via stdin (-) to avoid argument list too long
                proc = subprocess.run(
                    ["codex", "exec", "--skip-git-repo-check", "-o", "/dev/stdout", "-"],
                    input=prompt,
                    capture_output=True,
                    text=True,
                    timeout=300,
                    cwd="/tmp"
                )
            else:
                # Pass prompt via stdin; run from /tmp to avoid loading
                # project CLAUDE.md/AGENTS.md as system prompt
                proc = subprocess.run(
                    [model, "-p", "--output-format", "json"],
                    input=prompt,
                    capture_output=True,
                    text=True,
                    timeout=300,
                    cwd="/tmp"
                )

            # claude --output-format json returns envelope even on error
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
            raise  # no point retrying
        except Exception:
            if attempt == retries - 1:
                raise
            time.sleep(1.5 * (2 ** attempt))

    return ""


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rules", required=True)
    parser.add_argument("--rule-index", type=int, required=True)
    parser.add_argument("--candidates", required=True)
    parser.add_argument("--out", default="findings.jsonl")
    parser.add_argument("--model", choices=["claude", "codex"], required=True)
    parser.add_argument("--max-candidates", type=int, default=0)
    args = parser.parse_args()

    # 读取指定 rule
    selected_rule = None
    with open(args.rules, "r", encoding="utf-8") as rf:
        for idx, line in enumerate(rf, start=1):
            if idx == args.rule_index:
                selected_rule = json.loads(line)
                break

    if not selected_rule:
        raise RuntimeError("rule-index out of range")

    general_rule = selected_rule.get("general_rule", "")
    bug_category = selected_rule.get("bug_category", "")
    seed_diff = selected_rule.get("seed_diff", "")

    written = 0

    with open(args.out, "a", encoding="utf-8") as fout:
        with open(args.candidates, "r", encoding="utf-8") as cf:
            for line in cf:

                if args.max_candidates and written >= args.max_candidates:
                    break

                candidate = json.loads(line)

                snippet = candidate["snippet"]
                # Skip candidates with huge snippets (likely generated files)
                if len(snippet) > 20000:
                    continue

                prompt = PROMPT_TEMPLATE.format(
                    general_rule=general_rule,
                    bug_category=bug_category,
                    seed_diff=seed_diff,
                    file=candidate["file"],
                    start_line=candidate["start_line"],
                    end_line=candidate["end_line"],
                    snippet=snippet,
                )

                try:
                    raw = run_model(prompt, args.model)
                except PromptTooLongError:
                    print(f"  [SKIP] prompt too long: {candidate['file']}")
                    continue

                try:
                    parsed = json.loads(raw)
                except json.JSONDecodeError:
                    m = re.search(r'\{[^{}]*\}', raw, re.DOTALL)
                    if m:
                        try:
                            parsed = json.loads(m.group())
                        except json.JSONDecodeError:
                            continue
                    else:
                        continue

                fout.write(json.dumps(parsed, ensure_ascii=False) + "\n")
                written += 1

    print(f"[DONE] Stage3 => Written {written} findings to {args.out}")


if __name__ == "__main__":
    main()
