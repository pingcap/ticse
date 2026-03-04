#!/usr/bin/env bash
set -euo pipefail

# Balanced defaults for regular iteration; override via env vars.
MODEL="${MODEL:-claude}"
PATHS="${PATHS:-components/kvengine}"
SINCE="${SINCE:-2025-01-01}"
RULE="${RULE:-1}"
PROFILE="${PROFILE:-balanced}"
HISTORY_FILE="${HISTORY_FILE:-history.jsonl}"
SKIP_STATUSES="${SKIP_STATUSES:-no_bug,false_positive,bug_found}"
FORCE_RERUN="${FORCE_RERUN:-0}"

MAX_COMMITS="${MAX_COMMITS:-24}"
S2_LIMIT="${S2_LIMIT:-8}"
S3_MAX_PER_KEYWORD="${S3_MAX_PER_KEYWORD:-12}"
S3_MIN_CONTEXT_HITS="${S3_MIN_CONTEXT_HITS:-2}"
S4_LIMIT="${S4_LIMIT:-36}"
S4_MIN_VIOLATION_CONFIDENCE="${S4_MIN_VIOLATION_CONFIDENCE:-0.80}"

ARGS=(
  --repo .
  --model "$MODEL"
  --rule "$RULE"
  --profile "$PROFILE"
  --since "$SINCE"
  --paths "$PATHS"
  --history-file "$HISTORY_FILE"
  --skip-statuses "$SKIP_STATUSES"
  --max-commits "$MAX_COMMITS"
  --s2-limit "$S2_LIMIT"
  --s3-max-per-keyword "$S3_MAX_PER_KEYWORD"
  --s3-min-context-hits "$S3_MIN_CONTEXT_HITS"
  --s4-limit "$S4_LIMIT"
  --s4-min-violation-confidence "$S4_MIN_VIOLATION_CONFIDENCE"
)

if [[ "$FORCE_RERUN" == "1" ]]; then
  ARGS+=(--force-rerun)
fi

python run.py \
  "${ARGS[@]}"
