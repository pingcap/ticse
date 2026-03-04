You are a storage engine development expert. Validate whether a suspected bug ACTUALLY EXISTS in the code.

Use ONLY local repository files (read-only). Do not fetch from GitHub.

## Known Bug Pattern (from PR #{pr_number})
{bug_description}

## Suspect to Validate
File: {suspect_path}
Function: {suspect_function}
Initial reason: {suspect_reason}

## Your Task
1. Read the suspect file and function above.
2. Determine if this code ACTUALLY has the same class of bug described above.
3. Check if the code already handles this case correctly (guard, check, retry, etc.).

## Output STRICT JSON only:
{
  "verdict": "confirmed|rejected|unclear",
  "reason": "<2-4 sentences: why this suspect is or is not a real bug. Cite specific code.>",
  "severity": "high|medium|low",
  "confidence": 0.0
}

Rules:
- verdict confirmed: the code clearly has the same class of bug, no existing guard handles it.
- verdict rejected: the code already handles this case, or the pattern does not apply here.
- verdict unclear: cannot determine without runtime testing.
- reason: MUST cite specific variable names, conditions, or code lines. Generic answers are not acceptable.
- severity: high = data loss/corruption, medium = panic/hang, low = performance/minor.
- confidence: 0.0-1.0.
