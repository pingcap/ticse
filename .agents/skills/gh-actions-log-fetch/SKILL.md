---
name: gh-actions-log-fetch
description: Fetch GitHub Actions failed logs and full log artifacts from a run or job URL using the gh CLI. Use when given a GitHub Actions run/job URL and you need the failure log, or to download and unzip the full log artifact if it exists.
---

# GitHub Actions Log Fetch

## Quick Start

Run the script with a GitHub Actions run or job URL. It saves the failed log and downloads any full-log artifacts referenced in the output.

```bash
python3 skills/gh-actions-log-fetch/scripts/fetch_gha_log.py "https://github.com/OWNER/REPO/actions/runs/RUN_ID/job/JOB_ID"
```

Optional output directory:

```bash
python3 skills/gh-actions-log-fetch/scripts/fetch_gha_log.py "https://github.com/OWNER/REPO/actions/runs/RUN_ID" --out-dir /tmp/gh-run-RUN_ID
```

## Workflow

1. Provide a GitHub Actions run URL or job URL.
2. Run `fetch_gha_log.py` with the URL.
3. Read `failed.log` in the output directory.
4. If the log contains `Artifact download URL:` lines, the script downloads each artifact zip and extracts it.

## Notes

- Requires `gh` CLI with access to the target repo (`gh auth status` should be clean).
- The script uses `--repo OWNER/REPO` from the URL to avoid 404s.
- Job URLs use `--job JOB_ID` to scope logs; run URLs skip `--job`.

## Resources

- `scripts/fetch_gha_log.py`: Parse URL, fetch failed log, download artifacts, and unzip them.
