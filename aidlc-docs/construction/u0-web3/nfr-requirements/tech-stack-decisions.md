# U0 Web3 Tech Stack Decisions

## Selected Stack

| Concern | Selection | Rationale |
| --- | --- | --- |
| Contract/evidence format | Canonical versioned JSON | Existing harness convention, hashable, language-neutral, reviewable |
| Offline validator | Python 3 standard library | Existing scripts pattern; no credential/network dependency; strong unit-test support |
| Benchmark client | Pinned hbx-web3 Go binary | User-selected client; prepared SQL, deterministic pools/seed, exact row compare |
| Hash | SHA-256 | Existing repository/evidence convention and artifact integrity requirement |
| Source identity | Git commit plus tracked-file hashes | Commit alone does not prove the bytes in a dirty worktree |
| Dataset listing | Sanitized local JSON input | Keeps AWS credentials/verbose errors outside the checked-in harness |
| Tests | Python `unittest` | Existing Table Group test suite and no new dependencies |
| Runtime metrics | Existing Rust Prometheus/evidence framework in later U0/U5 work | Fixed-cardinality labels and current status integration |

## Reproducible hbx-web3 Binary

- Go: `go1.26.2`.
- Environment: `GOOS=linux`, `GOARCH=amd64`, `CGO_ENABLED=0`.
- Flags: `-trimpath`, `-buildvcs=false`, `-ldflags=-buildid=`.
- Source commit is verified separately because VCS metadata is deliberately
  excluded to make the binary reproducible in a worktree containing untracked
  historical evidence.
- Two independent local builds produced identical SHA-256
  `29bbeb9008b0ad5017d0d92a18569320c3327984ca6482b77c9ef5ac8dba7ba3`.

The formal Linux control host must rebuild and verify the same bytes before
qualification. A different toolchain or dependency graph creates a new binary
contract rather than overwriting this one.

## Rejected Alternatives

- **Ad hoc shell parsing**: rejected for structured nested evidence and stable
  multi-error validation.
- **AWS SDK in the validator**: rejected because U0 offline validation should
  not own credentials or add a dependency; authenticated listing is a separate
  explicit collection step.
- **Copying Databend DDL**: rejected because cluster keys/FUSE types do not
  define a MySQL/TiDB local secondary-index schema.
- **Using hbx-web3 `keys` projection**: rejected because it changes production
  `SELECT *` semantics and hides row-lookup cost.
- **Using `both` as authoritative**: rejected because sequential combined runs
  make per-query warm/cold and profile boundaries less clear.
- **Using checked-in pass booleans**: rejected because qualification must
  recompute all gates from immutable numeric evidence.
- **Embedding source credentials in configs**: rejected by the security and
  redaction contract.
