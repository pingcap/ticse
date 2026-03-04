# KVEngine Correctness Bug Discovery Plan

## Goal
Systematically find bugs in the Rust kvengine that could cause user data loss, data inconsistency, or engine unavailability. Build on existing test infrastructure (unit tests + integration tests + fault injection + end-to-end correctness tests).

## Core Idea
**LLM analyzes code to find missing test coverage → humans write fault injection tests → test failure = real bug**

We choose "test audit" over "code audit" because:
- Code audit requires LLM to do multi-step reasoning (cross-function state tracking, concurrent timing analysis, crash recovery path reasoning) — LLM's weak spot, and findings can't be verified
- Test audit is enumeration + pattern matching (LLM's strong spot), output is compilable and runnable tests — test failure is verification itself, no false positives

## Overview
Two phases:
- **Phase 1: Build scanning question checklist** (learn what to ask from historical bugs)
- **Phase 2: Execute scanning and test gap filling** (scan code module by module using the checklist, produce test scenarios, convert to fault injection tests)

---

## Phase 1: Build Scanning Question Checklist

### Purpose
Don't use a generic fixed checklist. Extract "what questions to ask LLM" from real bug history. This way scanning questions map directly to high-frequency bug patterns in the system, not theoretical risks.

### Step 1.1: Internal Mining — Scan Own PR/Commit/Issue History
Pull all bug-fix-related commits and PRs from kvengine, rfengine, rfstore modules' git history.

**Filter criteria**: commit message or PR description contains keywords like fix, bug, crash, panic, data loss, inconsistent, corrupt, recovery, race, or issues tagged as bug/hotfix.

**Have LLM analyze each bug fix**:
- **Bug type**: data loss / data inconsistency / engine panic / hang / performance regression / other
- **Root cause category**: crash during multi-step write / error path not cleaning state / memory-disk state desync / concurrency race / logic error / boundary condition / other
- **Module involved**: kvengine / rfengine / rfstore / cross-module
- **Trigger condition**: what fault or timing triggers it (crash / IO failure / concurrent ops / specific data pattern)
- **One-liner**: one sentence summarizing the bug's essence

**Output format**: aggregate by root cause category:
```
Root cause: crash during multi-step write
Occurrences: 12
Typical cases:
  - "compaction generates new SST successfully, but crash before manifest update,
     after restart old SST is deleted but manifest still points to old version"
  - "during split, new shard metadata is written, but crash before old shard's
     key range update, causing key range overlap"
  - ...
Derived scanning question:
  "Which operations involve multi-step persistence (write A then write B)?
   If crash between any two steps, is the system state consistent after recovery?"
```

### Step 1.2 (Optional Enhancement): External Mining — Scan Similar Open Source Projects
Apply the same analysis to RocksDB, TiKV (especially raftstore) and similar projects. These projects have thousands of real bug fixes covering patterns we may not have encountered yet.

### Step 1.3: Merge and Deduplicate
Merge internal and external analysis results, remove duplicate root cause categories. Produce a final **"scanning question checklist"** — roughly 5-15 core questions, each mapping to a bug pattern class.

---

## Phase 2: Execute Scanning and Test Gap Filling

### Step 2.1: Determine Scanning Order
Sort by risk: **rfstore → kvengine → rfengine**

rfstore first because it's the state transition hub, involving cross-module coordination (raft apply, shard split/merge, snapshot). Bugs here have the largest blast radius.

### Step 2.2: LLM Partitions Sub-modules
Give LLM the entire module's directory structure + first 50 lines of each file (mod declarations, struct definitions, key use statements). LLM outputs:
- What functional sub-modules exist
- Which files belong to each sub-module
- Suggested scanning groups (which files must be read together, e.g., state machine definition + recovery logic)
- Risk level prediction for each sub-module (high/medium/low)

**Human reviews the grouping** (few minutes), ensures files that need to be read together aren't split apart. Adjust then proceed.

### Step 2.3: Group-by-Group Scanning — Pass 1 (Discovery)
For each file group, ask each question from the Phase 1 checklist.

**Prompt structure**:
```
Here is the code for [module/sub-module]:
[code content]

Please answer the following questions:
[selected questions from scanning checklist relevant to this module]

For each suspicious finding, output:
1. File and line number
2. Scenario description: under what conditions does it trigger
3. Expected consequence: what user-visible problem results (data loss/inconsistency/unavailability)
4. Reasoning depth: shallow (directly visible in code) / medium (cross-function tracing) / deep (cross-module + concurrency)
5. Suggested test scenario: one sentence describing what fault injection test to write for verification
```

**Principle**: prefer over-reporting, recall first.

### Step 2.4: Rough Filter — Pass 2 (Verification)
Feed each Pass 1 output + corresponding code segment back to LLM with a different prompt:
```
Here is a suspicious correctness issue:
[Pass 1 output]

Here is the related code:
[corresponding code]

Please verify:
1. Does this scenario actually exist in the code? Provide code-level evidence.
2. Does existing code already have protections or recovery logic handling this case? If so, point to specific location.
3. Final verdict: confirmed (risk exists) / uncertain (cannot confirm) / likely_false (already protected)
```

**Post Pass 2 output**: each suspicious finding tagged as confirmed / uncertain / likely_false.

### Step 2.5: Human Review + Convert to Tests
**Only review confirmed and uncertain items.** Skip likely_false directly.

Review order: shallow first (quick confirmation), then medium, then deep.

For each scenario confirmed to need testing, write fault injection test:
1. Construct trigger conditions (write data to specific state)
2. Inject fault at the location LLM identified (crash / IO failure / delay)
3. Recover engine
4. Check data integrity (data lost? consistent? readable?)

**Test failure = real bug. Test passes = LLM false positive or recovery logic actually works.**

### Step 2.6: Iterate
After first round (rfstore):
- Evaluate LLM accuracy (how many confirmed items became real bugs)
- Adjust prompts based on experience (tighten if certain question types have high false positive rate, loosen if high miss rate)
- Continue scanning kvengine, rfengine with same process

---

## Alternative Approaches (Can Stack)
These can run in parallel or supplement the main approach:

### Alternative A: Academic Bug Classification Research
Extract bug classification frameworks from storage system / distributed system bug research papers, map to scanning questions. Covers "bugs others hit but we haven't" blind spots.

**When to use**: after internal mining, to supplement scanning checklist with potentially missed bug categories.

### Alternative B: Adversarial Red Team
Change the question framing — don't ask "what bugs does this code have", ask "if you wanted to make this system lose data, what fault would you inject at what timing".

**When to use**: as a prompt strategy variant for Step 2.3. For same code group, scan once with standard questions, scan again with Red Team perspective, merge and deduplicate both outputs.

### Alternative C: Diff Comparison Method
Compare key operations' implementations against equivalent operations in RocksDB/TiKV, have LLM find "what protections are missing".

**When to use**: works best for features with clear counterparts (compaction, WAL, snapshot). Not applicable for unique features (S3 interaction, custom sharding logic) with no reference implementation.

### Alternative D: Reverse Weakening Method
Find all "protection-looking" code (fsync, locks, ordering barriers), ask LLM "what happens if this line is removed" for each. Output naturally becomes test scenarios.

**When to use**: as supplement to main approach. Main approach starts from "where might problems exist", reverse weakening starts from "which protections are necessary" — complementary coverage angles.

---

## Key Principles
1. **LLM only produces suspicious scenario list, tests do the verification.** LLM false positive cost = write one extra test that passes. LLM false negative cost = reduced through multiple scanning rounds.
2. **Start from code, not from tests.** Avoid being anchored by existing test coverage mindset. Goal is to find "entire category D of scenarios nobody thought to test".
3. **Scanning questions derived from real bug history, not generic checklists.** Past bugs indicate which patterns are high-frequency in our architecture.
4. **Two-pass pipeline separates discovery and verification.** Pass 1 opens wide (recall first), Pass 2 rough-filters to reduce human review workload.
5. **Grade by reasoning depth.** Batch-process shallow findings quickly, review deep findings carefully — same human time, better allocation.
6. **Pragmatism, 80% coverage is enough.** 80% of storage engine correctness bugs come from a few pattern classes, no need for theoretical completeness.

---

## Expected Investment and Output

### Investment
- **Phase 1** (build scanning checklist): 1-3 days, mainly LLM token cost + human review of checklist
- **Phase 2 per round** (one module's complete scan): 3-5 days, including LLM scanning + human review + writing tests + running tests
- **Total**: 2-3 weeks to complete first-round scan of all three modules

### Output
- Suspicious scenario list organized by module and bug type
- A batch of new fault injection tests
- Real bug list (tests that failed)
- Quantified sense of LLM accuracy, informing future iterations
