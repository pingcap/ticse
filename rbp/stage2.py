#!/usr/bin/env python3
import argparse
import json
import re
import subprocess
import time

FILTER_PROMPT = """You are a senior engineer maintaining a storage engine.

Commit:
{commit_json}

Return STRICT JSON:
{{
  "is_real_bug_fix": true/false,
  "reason": "...",
  "confidence": 0.0-1.0
}}
"""

RULE_PROMPT = """You are a senior distributed storage engineer.

Commit:
{commit_json}

Return STRICT JSON:
{{
  "root_cause": "...",
  "violated_invariant": "...",
  "general_rule": "...",
  "bug_category": "...",
  "confidence": 0.0-1.0
}}
"""

def run_model(prompt: str, model: str, retries: int = 3) -> str:
    """
    model must be either 'claude' or 'codex'
    """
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
                    cwd="/tmp"
                )
            else:
                # Pass prompt via stdin to avoid OS argument list too long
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
                    raise RuntimeError(envelope.get("result", "unknown error"))
                output = envelope.get("result", "")
            else:
                if proc.returncode != 0:
                    raise RuntimeError(
                        f"rc={proc.returncode} stderr={proc.stderr[:500]}"
                    )
                output = proc.stdout.strip()

            if not output:
                raise RuntimeError("Empty output from model")

            return output

        except Exception as e:
            if attempt == retries - 1:
                raise
            time.sleep(1.5 * (2 ** attempt))

    return ""

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--in", required=True, help="Stage1 JSONL file")
    parser.add_argument("--out", default="rules.jsonl", help="Output rules JSONL")
    parser.add_argument("--model", choices=["claude","codex"], required=True,
                        help="Which CLI model to use")
    parser.add_argument("--max", type=int, default=0,
                        help="Max commits to process (0 = all)")
    args = parser.parse_args()

    processed = 0

    with open(args.out, "w", encoding="utf-8") as fout:
        with open(getattr(args, "in"), "r", encoding="utf-8") as fin:
            for line in fin:

                if args.max and processed >= args.max:
                    break

                commit = json.loads(line)

                # Step 1: Filter
                filter_prompt = FILTER_PROMPT.format(
                    commit_json=json.dumps(commit)
                )

                raw_filter = run_model(filter_prompt, args.model)
                try:
                    filter_result = json.loads(raw_filter)
                except json.JSONDecodeError:
                    m = re.search(r'\{[^{}]*\}', raw_filter, re.DOTALL)
                    if m:
                        filter_result = json.loads(m.group())
                    else:
                        continue

                if not filter_result.get("is_real_bug_fix", False):
                    continue

                # Step 2: Extract rule
                rule_prompt = RULE_PROMPT.format(
                    commit_json=json.dumps(commit)
                )

                raw_rule = run_model(rule_prompt, args.model)
                try:
                    rule_result = json.loads(raw_rule)
                except json.JSONDecodeError:
                    m = re.search(r'\{[^{}]*\}', raw_rule, re.DOTALL)
                    if m:
                        rule_result = json.loads(m.group())
                    else:
                        continue

                output = {
                    "commit_id": commit.get("commit_id",""),
                    "subject": commit.get("subject",""),
                    "committer_date": commit.get("committer_date",""),
                    "root_cause": rule_result.get("root_cause",""),
                    "violated_invariant": rule_result.get("violated_invariant",""),
                    "general_rule": rule_result.get("general_rule",""),
                    "bug_category": rule_result.get("bug_category",""),
                    "confidence": rule_result.get("confidence",0),
                    "seed_diff": commit.get("diff",""),
                }

                fout.write(json.dumps(output, ensure_ascii=False) + "\n")
                processed += 1

    print(f"[DONE] Stage2 => Written {processed} rules to {args.out}")

if __name__ == "__main__":
    main()
