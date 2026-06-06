# RBP (Rule-Based bug Patrol)

4-stage pipeline: extract bugfix commits → extract rules → recall candidates → verify violations.

## Pipeline

```
stage1_extract  →  stage2_rules  →  stage3_recall  →  stage4_verify
  (git)            (LLM)            (LLM + rg)        (LLM)
s1_commits.jsonl   s2_rules.jsonl   s3_candidates_*.jsonl  s4_findings_*.jsonl
```

## Usage

### Stage 1: Extract bugfix commits
```bash
python stage1_extract.py --repo /path/to/repo --since "2024-01-01"
python stage1_extract.py --repo /path/to/repo --max 50 --paths "src/,engine/"
```

### Stage 2: Filter and extract rules
```bash
python stage2_rules.py --model claude
python stage2_rules.py --in s1_commits.jsonl --model codex --limit 20
```

### Stage 3: Recall candidates
```bash
# List available rules
python stage3_recall.py --list-rules

# Run with rule index or commit hash prefix
python stage3_recall.py --rule 3 --repo /path/to/repo --model claude
python stage3_recall.py --rule abc123 --repo /path/to/repo --model claude
```

### Stage 4: Verify candidates
```bash
python stage4_verify.py --rule 3 --model claude
python stage4_verify.py --rule abc123 --candidates s3_candidates_abc123de.jsonl --model claude
```

### Full pipeline via run.py
```bash
# All stages (single rule)
python run.py --repo /path/to/repo --model claude --rule 1

# Stages 3-4 only
python run.py --stage 3,4 --rule abc123 --repo /path/to/repo --model claude

# Stage 1 only (no LLM needed)
python run.py --stage 1 --repo /path/to/repo --since "2024-01-01"

# Balanced validation (recommended first)
python run.py --repo /path/to/repo --model claude --rule 1 \
  --paths components/kvengine --profile balanced
```

## Balanced validation workflow

Use this first before any large run (better quality/cost balance):

```bash
# 1) Mid-size extraction + mid stage2 batch
python run.py --repo /path/to/repo --stage 1,2 --model claude \
  --max-commits 24 --s2-limit 8 --paths components/kvengine

# 2) Recall on one rule with moderate candidate breadth
python run.py --repo /path/to/repo --stage 3 --model claude --rule 1 \
  --s3-max-per-keyword 12 --paths components/kvengine

# 3) Verify first N candidates with moderate coverage
python run.py --stage 4 --model claude --rule 1 --s4-limit 36
```

Fast preset equivalent:
```bash
python run.py --repo /path/to/repo --model claude --rule 1 \
  --paths components/kvengine --profile balanced
```

For debugging only (minimal cost, lower coverage):
```bash
python run.py --repo /path/to/repo --model claude --rule 1 \
  --paths components/kvengine --profile smoke
```

After validating quality on the balanced run, gradually increase:
- `--max-commits`
- `--s2-limit`
- `--s3-max-per-keyword`
- `--s4-limit`

### Precision tuning (reduce false positives)

```bash
# Require candidate files to match at least 2 context signals.
python run.py --stage 3 --repo /path/to/repo --model claude --rule 1 \
  --s3-min-context-hits 2

# Keep only high-confidence positives and run second-pass confirmation.
python run.py --stage 4 --model claude --rule 1 \
  --s4-min-violation-confidence 0.80
```

Useful knobs:
- `--s3-max-signal-files`: drop very broad context/guard signals.
- `--s3-min-context-hits`: require stronger context overlap in each file.
- `--s4-min-violation-confidence`: downgrade low-confidence positives.
- `--s4-no-confirm-positives`: disable second-pass confirmation (faster, but noisier).

### History-based skipping (avoid reprocessing same commit)

By default, stages 2/3/4 read `history.jsonl` and skip commits/rules with statuses:
- `no_bug`
- `false_positive`
- `bug_found`

Use these options:
```bash
# Use custom history file.
python run.py --repo /path/to/repo --model claude --rule 1 \
  --history-file .ai/history.jsonl

# Force rerun even if history says this commit is done.
python run.py --stage 3,4 --repo /path/to/repo --model claude --rule 1 \
  --force-rerun
```

History records are appended in Stage 4 with status:
- `bug_found`: at least one final violation=true
- `no_bug`: full candidate scan completed and no violation
- `partial_review`: only a candidate slice was scanned (`offset/limit`)

## Rule selection
`--rule` accepts an index number (`--rule 3`) or a commit hash prefix (`--rule abc123`). It always prints a confirmation so you can verify you picked the right rule. Use `--list-rules` to browse.
