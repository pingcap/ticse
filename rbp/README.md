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
python stage2_rules.py --in s1_commits.jsonl --model codex --max 20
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
# All stages
python run.py --repo /path/to/repo --model claude --rule 1

# Stages 3-4 only
python run.py --stage 3,4 --rule abc123 --repo /path/to/repo --model claude

# Stage 1 only (no LLM needed)
python run.py --stage 1 --repo /path/to/repo --since "2024-01-01"
```

## Rule selection
`--rule` accepts an index number (`--rule 3`) or a commit hash prefix (`--rule abc123`). It always prints a confirmation so you can verify you picked the right rule. Use `--list-rules` to browse.
