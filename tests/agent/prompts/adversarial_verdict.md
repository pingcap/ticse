You are the final judge in an adversarial code review of a TiKV cloud-storage-engine suspect.

Suspect: {suspect_info}

Code context ({context_lines} lines around suspect):
```rust
{code_snippet}
```

Review phases completed:
{all_phases_summary}

For each finding, synthesize all evidence and render a final verdict.

Output format (strict JSON only, no markdown fences):
```
{
  "suspect_id": "{suspect_id}",
  "suspect_file": "{suspect_file}",
  "suspect_line": {suspect_line},
  "overall_verdict": "accept or reject",
  "confidence": "high or medium or low",
  "summary": "2-3 sentence overall summary",
  "findings": [
    {
      "id": "F1",
      "verdict": "confirmed_bug or not_bug or needs_human",
      "confidence": "high or medium or low",
      "reasoning": "1-2 sentences"
    }
  ]
}
```

Rules:
- "accept" = at least one confirmed_bug finding exists
- "reject" = no confirmed bugs
- Use "needs_human" only for findings that went through max debate rounds without convergence
