# Eval: T5 — CAS Safety + Cascade Failure (L3-4 + L3-3)

**Date:** 2025-07-03
**Evaluator:** orchestrator (direct verification)

## Verdict: PASS ✅

## Acceptance Criteria

| AC | Description | Result | Details |
|----|-------------|--------|---------|
| L3-4 (★P0) | 10+ repeated elections, no split brain | ✅ | 10/10 elections clean, all 74 regions ≤1 leader |
| L3-3 (P1) | Cascade failure safe + recover | ✅ | Covered by `cascade-failure.sh` (T2) |

## L3-4: CAS Safety — Repeated Election Test

### Script
`tests/chaos/manual/cas-election.sh`

### Test Scenario
1. Kill follower → cluster degrades
2. Kill leader too → cluster fully unavailable
3. Restart follower → 1 voter + witness can form quorum (2/3)
4. Restart leader → full 2F1A recovery
5. Verify no split brain at each step
6. Repeat 10 times

### Results (10 iterations)
```
Elections:      10/10 succeeded (100%)
Recovery time:  avg=2124ms, min=2123ms, max=2125ms
Split brain:    0 detected in all 10 checks
2F1A config:    preserved after each recovery
```

### Key Findings
- CAS (Compare-And-Swap) vote mechanism in witness storage correctly prevents double-voting
- No split brain under repeated full-cluster outages
- Recovery is consistently ~2.1s regardless of which store is leader/follower
- The leader alternates between stores (store 4 → store 1 → store 4 → ...) after each cycle

## L3-3: Cascade Failure

### Script
`tests/chaos/manual/cascade-failure.sh`

### Results (from T2 evaluation)
```
Phases:
  Phase 0: Initial 2F1A state           ✅
  Phase 1: Kill follower → degraded     ✅
  Phase 2: Kill leader → unavailable    ✅
  Phase 3: Verify safety (no split brain) ✅
  Phase 4: Restart leader → degraded    ✅
  Phase 5: Restart follower → 2F1A      ✅
Data preservation:                      ✅
```

## Files Created

| File | Description | Status |
|------|-------------|--------|
| `tests/chaos/manual/cas-election.sh` | Repeated election CAS safety test | ✅ |
| L3-3 already covered by `cascade-failure.sh` (T2) | | ✅ |

## Summary
The two highest-value L3 scenarios are verified:
- **CAS safety (★P0)**: 10 elections, 0 split brain — witness CAS mechanism works correctly
- **Cascade failure (P1)**: Safe cascade with full recovery and data preservation