# Test Automation Framework (Simplified for 2h Bootstrap)

Build a minimal test automation CLI that finds bugs, generates tests, applies fixes. Focus on manual verification workflow, not automation.

## Goal: Working in 2 Hours

Implement 4 simple commands that can be run step-by-step manually:
1. `agent scan` - Find suspects
2. `agent test <suspect_id>` - Generate test
3. `agent fix` - Apply fix
4. `agent commit` - Create commit

## Directory Structure

Minimal structure:
```
tests/agent/
  bin/agent           # Python script, ~200 lines
  prompts/
    scan.md           # Scan prompt
    test.md           # Test generation prompt
    fix.md            # Fix prompt
  .gitignore          # Ignore work/
  work/               # Runtime artifacts (git-ignored)
    suspects.txt      # Plain text list
    test_output.txt   # LLM test generation output
    fix_output.txt    # LLM fix output
```

## Commands

### 1. `agent scan [query]`
**Input**: Optional natural-language query
**Output**: Print suspects to stdout AND save to `work/suspects.txt`

Example:
```bash
$ agent scan "race conditions in split/merge"
Scanning for: race conditions in split/merge

[1] components/raftstore/src/store/worker.rs:234 - No lock during region split
[2] components/raftstore/src/peer.rs:567 - Concurrent merge without barrier

Saved to work/suspects.txt
```

**Implementation**:
- Read `prompts/scan.md`
- Append repo file list (just `find . -name "*.rs"`)
- Call `claude --model opus-4.5 "<prompt>"`
- Parse output, number the suspects
- Save to `work/suspects.txt`

### 2. `agent test <suspect_id>`
**Input**: Suspect number from scan output
**Output**: Print test code to stdout AND save to `work/test_output.txt`

Example:
```bash
$ agent test 1
Reading suspect #1 from work/suspects.txt...

Generated test:

File: tests/cloud_engine/test_split_race.rs
---
#[test]
fn test_split_without_lock() {
    // test code...
}
---

Saved to work/test_output.txt
Now run: cargo test test_split_without_lock
```

**Implementation**:
- Read `work/suspects.txt`, extract suspect #N
- Read suspect file content
- Read `prompts/test.md`
- Call Claude
- Print output, save to `work/test_output.txt`
- User manually copies test code to appropriate file

### 3. `agent fix`
**Input**: Reads last test from `work/test_output.txt`
**Output**: Print fix instructions to stdout AND save to `work/fix_output.txt`

Example:
```bash
$ agent fix
Analyzing test failure...

Suggested fix:

File: components/raftstore/src/store/worker.rs
Line: 234
---
// Before:
fn handle_split(&mut self) {
    self.region_meta.split();
}

// After:
fn handle_split(&mut self) {
    let _guard = self.lock.lock();
    self.region_meta.split();
}
---

Saved to work/fix_output.txt
Apply fix manually, then run: cargo test test_split_without_lock
```

**Implementation**:
- Read `work/test_output.txt`
- Read suspect file
- Read `prompts/fix.md`
- Call Claude
- Print output, save to `work/fix_output.txt`
- User manually applies the fix

### 4. `agent commit`
**Input**: Reads `work/fix_output.txt`
**Output**: Create git commits (test + fix)

Example:
```bash
$ agent commit
Created 2 commits:
  abc123f test: add test for split race condition
  def456a fix: add lock during region split
```

**Implementation**:
- Parse `work/test_output.txt` and `work/fix_output.txt`
- Generate commit messages
- Run `git add` and `git commit -s`
- Add Co-Authored-By

## Prompt Files

### prompts/scan.md
```markdown
You are scanning a TiKV codebase for bugs.

Query: {query}

File list:
{file_list}

Find 3-5 suspicious code locations. For each, output:
[N] file:line - brief description

Keep it simple and direct.
```

### prompts/test.md
```markdown
Generate a failing test for this bug.

Suspect:
{suspect_info}

Code:
{code_snippet}

Output format:
File: tests/cloud_engine/test_<name>.rs
---
#[test]
fn test_<name>() {
    // test code
}
---

Test must fail on current code.
```

### prompts/fix.md
```markdown
Fix this bug with minimal changes.

Test:
{test_code}

Suspect code:
{code_snippet}

Output format:
File: <path>
Line: <line>
---
// Before:
<old_code>

// After:
<new_code>
---
```

## Implementation Checklist (2 hours)

### Phase 1: Bootstrap (30 min)
- [ ] Create `tests/agent/bin/agent` (Python)
- [ ] Create 3 prompt files
- [ ] Create `.gitignore` for `work/`
- [ ] Test `agent scan` manually

### Phase 2: Core Loop (60 min)
- [ ] Implement `agent test`
- [ ] Implement `agent fix`
- [ ] Test full loop: scan → test → fix

### Phase 3: Commit Helper (30 min)
- [ ] Implement `agent commit`
- [ ] Test end-to-end: scan → test → fix → commit

## Non-Goals (Skip These)

- ❌ No retry mechanism
- ❌ No artifact preservation (just latest output)
- ❌ No interactive selection (use suspect number)
- ❌ No automatic test execution
- ❌ No intelligent test placement (user decides)
- ❌ No review stage
- ❌ No PR generation
- ❌ No complex directory structure
- ❌ No separate `bin/llm` script

## Manual Workflow

```bash
# Step 1: Find bugs
$ agent scan "race conditions"
[1] worker.rs:234 - No lock during split
[2] peer.rs:567 - Merge without barrier

# Step 2: Generate test for suspect #1
$ agent test 1
# Output: test code → copy to tests/cloud_engine/test_split.rs

# Step 3: Run test manually
$ cargo test test_split_without_lock
# Should FAIL

# Step 4: Generate fix
$ agent fix
# Output: fix instructions → apply manually to worker.rs

# Step 5: Verify fix
$ cargo test test_split_without_lock
# Should PASS

# Step 6: Commit
$ agent commit
# Creates 2 commits automatically
```

## Success Criteria

After 2 hours, you should be able to:
1. Run `agent scan` and see suspects
2. Run `agent test N` and get test code
3. Manually copy test, verify it fails
4. Run `agent fix` and get fix code
5. Manually apply fix, verify test passes
6. Run `agent commit` to create commits

喵~
