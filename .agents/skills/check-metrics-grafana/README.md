# check-metrics-grafana

## Quick Start

1. Bootstrap dependencies:
   `./.agents/skills/check-metrics-grafana/scripts/setup.sh`
2. Authenticate GitHub CLI and ensure Docker daemon is running:
   `gh auth status --hostname github.com`
3. Run the checker from repo root:
   `./.agents/skills/check-metrics-grafana/scripts/run-pr-check.sh <pr-number-or-url>`

## Notes

- Default dashboard path: `metrics/grafana/tikv_details.json`
- Artifacts are written to `/tmp/grafana-pr-<pr>-<timestamp>/` by default.
- Set `GRAFANA_SCREENSHOT_URLS` (space/comma separated) if you want automatic PR checklist update to use newly uploaded image URLs.
