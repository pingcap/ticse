# Bug-Fix PRs After Commit 50094f7d3

This document lists all bug-fix PRs from the tikv/tikv repository merged after commit 50094f7d3 (2025-04-10T00:03:14Z).

## Commit Reference

- **Commit SHA**: 50094f7d3ad20b182753493439691029def99e5a
- **Commit Date**: 2025-04-10T00:03:14Z
- **Commit Message**: kvengine: fix columnar major comaction when has no data (#2585)
- **Commit URL**: https://github.com/tikv/tikv/commit/50094f7d3ad20b182753493439691029def99e5a

## Bug-Fix PRs

### 1. PR #18409 - metrics: fix the typos of metrics

- **Author**: @Leavrth
- **Created Date**: 2025-04-23T02:21:41Z
- **Merged Date**: 2025-04-24T01:27:52Z
- **URL**: https://github.com/tikv/tikv/pull/18409
- **Labels**: type/bug, severity/minor, size/XS, release-note, lgtm, approved, dco-signoff: yes, needs-cherry-pick-release-8.5, affects-8.5
- **Related Issue**: #15990
- **Milestone**: Pool
- **Release Note**: Fix the issue that metrics cannot shown in the Grafana.

**Description**: This PR fixes typos in metrics configuration that prevented metrics from being displayed in Grafana. The fix is specific to the 8.5.x (LTS) versions.

---

## Summary

**Total Bug-Fix PRs Found**: 1

**Search Criteria**: 
- Repository: tikv/tikv
- Merged after: 2025-04-10T00:03:14Z (commit 50094f7d3)
- Label: type/bug
- Status: merged

**Note**: This list includes only PRs with the explicit "type/bug" label. There may be other bug fixes that were not labeled appropriately or were merged with different label conventions.
