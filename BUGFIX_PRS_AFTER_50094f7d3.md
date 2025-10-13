# Bug-Fix PRs After Commit 50094f7d3

This document lists all bug-fix PRs from the tikv/tikv repository merged after commit 50094f7d3 (2025-04-10T00:03:14Z).

## Commit Reference

- **Commit SHA**: 50094f7d3ad20b182753493439691029def99e5a
- **Commit Date**: 2025-04-10T00:03:14Z
- **Commit Message**: kvengine: fix columnar major comaction when has no data (#2585)
- **Commit URL**: https://github.com/tikv/tikv/commit/50094f7d3ad20b182753493439691029def99e5a
- **Author**: @yongman (Ray Yan)

---

## Bug-Fix PRs (Labeled with type/bug)

### 1. PR #18409 - metrics: fix the typos of metrics

- **Author**: @Leavrth
- **Created Date**: 2025-04-23T02:21:41Z
- **Merged Date**: 2025-04-24T01:27:52Z
- **URL**: https://github.com/tikv/tikv/pull/18409
- **Labels**: type/bug, severity/minor, size/XS, release-note, lgtm, approved, dco-signoff: yes, needs-cherry-pick-release-8.5, affects-8.5
- **Related Issue**: #15990
- **Milestone**: Pool
- **Release Note**: Fix the issue that metrics cannot shown in the Grafana.

**Description**: This PR fixes typos in metrics configuration that prevented metrics from being displayed in Grafana. The fix is specific to the 8.5.x (LTS) versions and has been approved for cherry-picking to the release-8.5 branch.

---

## Summary

**Total PRs with type/bug label**: 1

**Search Criteria**: 
- Repository: tikv/tikv
- Merged after: 2025-04-10T00:03:14Z (commit 50094f7d3)
- Label: type/bug
- Status: merged

**Note**: This list includes only PRs with the explicit "type/bug" label, which is the official way TiKV project marks bug-fix PRs. During the same period, there were 52 additional PRs with "fix" in the title that may also be bug fixes, but they were not explicitly labeled with "type/bug" and are therefore not included in this list.

## Additional Information

If you need a broader list that includes all PRs with "fix" in the title (regardless of labeling), there are 51 additional PRs merged during this period. The most notable categories include:

- **External storage cache fixes**: PRs #19001, #19002, #19012
- **CDC-related fixes**: PRs #19025, #19040  
- **Raftstore fixes**: PRs #18984, #18873, #19030
- **RocksDB fixes**: PR #18913
- **Security fixes**: PR #18928

To get the complete list of all "fix" PRs, run:
```bash
python3 scripts/list-bugfix-prs.py 50094f7d3
```
