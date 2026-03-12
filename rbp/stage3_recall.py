#!/usr/bin/env python3
import argparse
import json
import re
import subprocess
import time


PROMPT_RECALL = """You are generating static recall signals for a storage engine bug rule.

Bug Rule:
{general_rule}

Return STRICT JSON ONLY:

{{
  "recall_keywords": ["token1", "token2", "token3"]
}}

Constraints:
- Tokens must appear literally in source code.
- Prefer function names, method calls, type names, or operators.
- Maximum 5 tokens.
- No explanation.
"""


def run_model(prompt: str, model: str, retries: int = 3) -> str:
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
                raise RuntimeError("Empty model output")

            return output

        except Exception:
            if attempt == retries - 1:
                raise
            time.sleep(1.5 * (2 ** attempt))

    return ""


SOURCE_EXTS = {".rs", ".go", ".c", ".cc", ".cpp", ".h", ".hpp", ".py", ".java", ".toml"}

def run_rg(keyword, repo):
    cmd = ["rg", "-n", "--no-heading",
           "-g", "!*.jsonl", "-g", "!*.json", "-g", "!*.lock",
           "-g", "!target/", "-g", "!vendor/",
           keyword, repo]
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode not in [0, 1]:
        return []
    results = proc.stdout.strip().split("\n")
    return [r for r in results if r]


def extract_snippet(file_path, line_number, context=20):
    try:
        with open(file_path, "r", errors="ignore") as f:
            lines = f.readlines()
    except:
        return None

    start = max(0, line_number - context - 1)
    end = min(len(lines), line_number + context)

    snippet = "".join(lines[start:end])
    return snippet, start + 1, end


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rules", required=True)
    parser.add_argument("--rule-index", type=int, required=True)
    parser.add_argument("--repo", required=True)
    parser.add_argument("--out", default="candidates.jsonl")
    parser.add_argument("--model", choices=["claude", "codex"], required=True)
    parser.add_argument("--max-per-keyword", type=int, default=30)
    args = parser.parse_args()

    # 1️⃣ 读取 rule
    selected_rule = None
    with open(args.rules, "r", encoding="utf-8") as rf:
        for idx, line in enumerate(rf, start=1):
            if idx == args.rule_index:
                selected_rule = json.loads(line)
                break

    if not selected_rule:
        raise RuntimeError("rule-index out of range")

    general_rule = selected_rule.get("general_rule", "")
    rule_id = selected_rule.get("commit_id", f"rule_{args.rule_index}")

    # 2️⃣ 调用 LLM 生成 recall keywords
    prompt = PROMPT_RECALL.format(general_rule=general_rule)
    raw = run_model(prompt, args.model)

    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        # Extract first JSON object from mixed output (markdown fences, etc.)
        m = re.search(r'\{[^{}]*\}', raw, re.DOTALL)
        if m:
            parsed = json.loads(m.group())
        else:
            print("Raw model output:", repr(raw[:500]))
            raise RuntimeError("Failed to parse LLM recall output")
    keywords = parsed.get("recall_keywords", [])

    if not keywords:
        print("No recall keywords generated.")
        return

    print("Recall keywords:", keywords)

    written = 0

    with open(args.out, "w", encoding="utf-8") as fout:
        for kw in keywords:

            matches = run_rg(kw, args.repo)
            count = 0

            for m in matches:
                if count >= args.max_per_keyword:
                    break

                try:
                    file_path, line_str = m.split(":")[:2]
                    line_no = int(line_str)

                    snippet_data = extract_snippet(file_path, line_no)
                    if not snippet_data:
                        continue

                    snippet, start, end = snippet_data

                    obj = {
                        "rule_id": rule_id,
                        "file": file_path,
                        "start_line": start,
                        "end_line": end,
                        "snippet": snippet,
                        "matched_keyword": kw
                    }

                    fout.write(json.dumps(obj, ensure_ascii=False) + "\n")
                    written += 1
                    count += 1

                except:
                    continue

    print(f"[DONE] Generated {written} candidates -> {args.out}")


if __name__ == "__main__":
    main()
