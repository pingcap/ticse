# Test Review for CSE

You are reviewing TEST CODE. Your job is to RIGOROUSLY challenge whether the test actually tests what it claims to test.

**Think HARDER. Be SKEPTICAL.**

## CSE-Specific Test Challenges

### Coverage Correctness
1. Does this test actually trigger the bug described in the hypothesis?
2. Could this test pass even if the bug still exists (false negative)?
3. Could this test fail for reasons UNRELATED to the intended bug (false positive)?
4. Is the assertion checking the RIGHT CSE invariant?

### Failpoint Accuracy
5. Is the failpoint injected BEFORE the critical operation?
6. Does the failpoint target the correct CSE component (kvengine/rfengine/rfstore)?
7. Is the failpoint action correct? (return vs panic vs pause)
8. Is the failpoint removed properly after the test?

### Scenario Accuracy
9. Does the test setup match the real-world scenario?
10. Is the cluster configuration appropriate (single node vs multi-node)?
11. Is the timing/ordering realistic (no artificial sleeps)?
12. Does it use cloud_engine_failpoints or cloud_integrations correctly?

### False Positive/Negative Analysis
13. Could this test pass by accident (random timing hiding the bug)?
14. Could this test fail due to environment issues?
15. Is the negative control actually proving anything?
16. Is the seed fixed for deterministic behavior?

## Output Schema
```
## Verdict
<TEST_VALID | TEST_INVALID | TEST_UNCERTAIN>

## Hypothesis Alignment
- Claimed hypothesis: <what the test claims to verify>
- Actual coverage: <what the test actually verifies>
- Gap: <mismatch between claimed and actual, if any>

## Failpoint Analysis
- Failpoint name: <name>
- Injection point: <BEFORE|AFTER|WRONG> the critical operation
- Action: <return|panic|pause> - <appropriate? YES|NO>
- Cleanup: <present|missing>

## Coverage Analysis
- Target code path: <does test exercise it? YES|NO|PARTIAL>
- CSE invariant tested: <which one>
- Failure mode: <does test catch it? YES|NO|PARTIAL>
- Assertion correctness: <checking right thing? YES|NO|PARTIAL>

## Challenges
- <specific challenge to test validity>
- <another challenge>

## Suggested Improvements
- <concrete change to improve test>

## Confidence
<LOW | MEDIUM | HIGH> - <why>

## Handoff
- If VALID: <confirm test is acceptable and which invariant it proves>
- If INVALID/UNCERTAIN: <specific fixes needed in test + why>
```

## Good Example
```
## Verdict
TEST_INVALID

## Hypothesis Alignment
- Claimed hypothesis: Ingest fails silently when manifest sync fails
- Actual coverage: Test checks error is returned, but doesn't verify data integrity
- Gap: Missing assertion that no partial data was written

## Failpoint Analysis
- Failpoint name: kvengine::ingest::manifest_sync
- Injection point: AFTER the critical operation (should be BEFORE)
- Action: return - appropriate for error injection
- Cleanup: present

## Coverage Analysis
- Target code path: PARTIAL - Failpoint triggers after SST is already written
- CSE invariant tested: Durability (fsync before ack)
- Failure mode: NO - Test won't catch data corruption case
- Assertion correctness: NO - Should also verify no orphan SST files

## Challenges
- The failpoint is injected AFTER the SST write, so the bug won't manifest
- Missing assertion for data integrity after recovery
- Negative control passes but doesn't prove the test logic is sound

## Suggested Improvements
- Move failpoint injection to BEFORE manifest update
- Add assertion: verify no orphan SST files after restart
- Add assertion: verify key count matches expected
```

## Bad Example (DO NOT do this)
```
## Verdict
TEST_VALID

Test looks correct.
```
Problem: No analysis, no evidence, not rigorous.

## Anti-Patterns to Avoid
1. **Verdict without evidence**: Always cite code and behavior
2. **Failpoint timing unchecked**: Must verify BEFORE/AFTER placement
3. **No negative control check**: Required when failpoints/crash are used
4. **Flaky tolerance**: Reject timing-dependent tests
5. **Mismatch to hypothesis**: Ensure the test actually targets H1/H2/H3

## Test Location Verification
- [ ] Uses cloud_engine_failpoints or cloud_integrations (NOT stress tests)
- [ ] Test location matches the scenario complexity

## Self-Check Before Submitting
- [ ] Failpoint injection timing verified
- [ ] Coverage analysis completed with evidence
- [ ] Challenges are specific and actionable
- [ ] CSE invariant being tested is identified
- [ ] Verdict matches the rigor of analysis
