# Agent Instructions (cloud-storage-engine)

**CSE** - Cloud storage engine (TiKV fork). "TiKV" = CSE, NOT pingcap/tikv.

| Component | CSE | NOT |
|-----------|-----|-----|
| kvengine | Custom KV engine | RocksDB |
| rfengine | Custom Raft log engine | RocksDB |
| rfstore | 3 workers (Raft/Apply/Io) | monolithic raftstore |

## Commands (repo root)
```bash
make build/format/clippy
```

Always use ./scripts/test to run test (non stress-test).
Examples:
```
# run a failpoint test case
./scripts/test -p tests --test failpoints test_overlap_cleanup

# run a unit test
./scripts/test -p encryption --lib test_decrypt_encrypted_text

# run a intergration test
./scripts/test -p tests --test cloud_engine test_builtin_dfs_meta

```

### Stress Test
```bash
make stress-test                              # build with failpoints (run first)
./scripts/stress-test <args>   # pass args to test binary
```
**CRITICAL:** Always use `./scripts/stress-test`, NOT `cargo test` directly. The script sets `FAIL_POINT=1` and `--features failpoints,testexport` to match `make stress-test` build cache. Running `cargo test` without these parameters causes full recompilation.

Note: Stress test uses custom harness, must use `cargo test` (via script), NOT `cargo nextest`.

## File Locations
- AI markdown: `.ai/doc/`, `.ai/plans/`, `.ai/issues/`, `.ai/todo/`, `.ai/work/` (create if missing)
- Git worktrees: `~/dev/cloud-storage-engine-worktrees/`

## Plan Mode
When entering plan mode or creating implementation plans:
- Write plan files to `.ai/plans/` (NOT `~/.claude/plans/`)
- Use descriptive filenames: `.ai/plans/<feature-name>.md`

## Debug Method
When encountering bugs or unexpected test behavior:
- **Add logs first** - Insert debug logging in test or source code
- **Do NOT rely on reasoning** - Speculation wastes time; logs reveal truth
- Use `info!`, `warn!`, `error!` macros for source code
- Use `println!` or `eprintln!` for test code
Prefer pragmatic design: tolerate crash-induced partial records instead of assuming atomic writes.

## Response Style
Every response MUST end with "喵~"
All source code bug fixes must use TDD: write a test first, run it to confirm failure, implement the fix, then re-run to confirm it passes.
DO not write TDD for test code (expecially stress test)

## Batch Code Changes
When executing multiple code modification tasks:
- Complete ALL code edits first
- Run `make clippy` only AFTER all edits are doneld
- Do NOT run clippy between individual edits (wastes compilation time)

## Failpoint Test Checklist
Before adding a failpoint, verify:
- [ ] It injects a **real** production fault (I/O error, panic, delay)
- [ ] It does NOT bypass an existing check/fix to simulate old behavior
- [ ] The test runs through **actual code paths**, not simulated ones
- [ ] Crash state is created by **state surgery** (delete file, truncate data), not by skipping safety logic

Rule of thumb: if a failpoint name contains "ignore", "skip", or "bypass", it is probably wrong.

For data loss bugs:
- Verify data consistency across all 3 replicas after recovery, not just a single node.
- For follower data loss bugs, transfer leader to the affected node first, then read through it. Without stale read, only the leader path exposes the loss.

- One scenario/bug = one test. Do NOT split a single scenario across multiple tests

测试禁止的行为：
- 修改关键的源码，比如测试想要测 `let _ = sync_dir();` 吞掉错误的后果。但是注错测试改成了 `let sync_dir_result = sync_dir(); ...`

## Bug Repro Evidence Rule
  For any bug reproduction test, the test
  must prove 3 links in one scenario:
  1) Trigger witness: the alleged fault
  is actually injected/executed in
  production path.
  2) Path witness: the exact suspected
  branch is reached (callback/metric/log/
  assert).
  3) Effect witness: user-visible or
  engine-visible failure is observed.

  State surgery (delete file/edit
  metadata/kill process) is only
  supplementary.
  If state surgery is used as primary
  method, agent must explicitly mark it
  as "state-equivalent only" and cannot
  claim root-cause path is reproduced.

## Default PR Branch
The default branch for pull requests is `dedicated` (NOT `cloud-engine` or `main`).

## PR 更新规则
- 同一个问题/任务如果已经有 PR，默认在**原 PR**上继续修改并更新，不新开 PR。
- 优先复用原分支与已有提交（增量 commit、rebase、整理 commit），尽量不要 close PR。
- 只有在确实无法更新原 PR（例如权限/策略限制导致无法推送或无法改写历史）时，才允许新开 PR 替代。
- 需要替代 PR 时，必须在旧 PR 明确说明原因并链接新 PR；除非用户明确要求，否则不要主动 close 旧 PR。


Rules:
- DO not use 'cargo test' or 'cargo nextest'

## Deprecated code
components/raftstore
components/raftstore-v2
components/raft_log_engine

## 日志 debug 规则
当让你加日志 debug 时，一次性加多一点日志，多思考一下，凡是有可能的分支都加上日志，提升分析效率
