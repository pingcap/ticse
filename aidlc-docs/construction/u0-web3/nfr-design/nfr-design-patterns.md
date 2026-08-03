# U0 Web3 NFR Design Patterns

## Functional Core and Imperative Shell

Pure validators consume decoded bounded entities and return a stable ordered
list of issue codes/messages. A narrow shell reads files, queries git, hashes
binaries, invokes explicitly selected collectors, and writes output. This keeps
AWS, SSH, MySQL, and process behavior out of contract logic and unit tests.

## Immutable Contract and Evidence

- Contract versions and hashes identify a qualification profile.
- Raw evidence directories are append-only and created per run identity.
- Sanitized summaries reference evidence by path and SHA-256.
- Existing evidence is never repaired or overwritten; a correction creates a
  new artifact linked to its predecessor.

## Bounded Validation

Before allocating or iterating deeply, readers enforce file bytes, object count,
key length, integrity-field length, issue count, summary size, and nesting/type
expectations. Hashing streams fixed chunks. Validation stops safely when the
issue cap is reached and reports truncation.

## Canonical Serialization and Hash Chaining

JSON uses UTF-8, sorted keys, compact separators, and a trailing newline.
Contracts, sanitized manifests, run evidence, and summaries each have a
canonical SHA-256. A child embeds parent hashes so source/profile/data/schema
drift cannot be mixed silently.

## Atomic Publish

Writers create a same-directory temporary regular file, write and `fsync`, set
bounded permissions, then atomically replace the target. The run directory is
new for each run, so replace is used only for finalizing a not-yet-published
artifact, not editing prior evidence.

## Fail-Closed Admission

Unknown major version, malformed JSON, symlink/path escape, source mismatch,
secret-shaped field, object mismatch, topology mismatch, compare mismatch,
health failure, missing profile, invalid metric, or failed threshold creates an
issue and prevents `passed=true`. No warning-only mode exists for authoritative
qualification.

## Recomputed Qualification

The qualifier ignores supplied aggregate ratios and pass flags. It computes
QPS/P99 ratios, counter consistency, and all rule outcomes from raw required
fields. This prevents forged or stale summaries from becoming authority.

## Secret Exclusion

- Contract schema has no DSN or credential field.
- Dataset manifest allows only key, size, and bounded integrity identity.
- Commands are represented as declared safe arguments or hashes, not full
  environment/process dumps.
- Errors are generic and paths are normalized/redacted for checked-in output.
- A recursive key-name scan rejects secret/token/password/credential/access-key
  fields in any accepted evidence document.

## Stable Bounded Telemetry

Metrics use fixed query (`q1`, `q2`, `flex`), topology (`baseline`,
`candidate`), operator, and outcome labels. Wallet/token values, Region IDs,
object keys, SQL text, table names, run IDs, and customer identities are not
labels. Detailed identities live only in authorized evidence.

## Capability Gap Reporting

Contract verification and qualification are separate commands/statuses.
Offline source/profile/schema contract success cannot become a performance
pass. Missing current CSE Web3 SQL support is emitted as a capability gap tied
to U4-U6, never bypassed by alternate SQL or projection.

## Security Pattern Coverage

- Encryption/access controls are infrastructure prerequisites for collectors.
- Input validation, bounded resources, and fail-closed errors are native to the
  validator.
- Least privilege is achieved by keeping the validator credential-free.
- Artifact integrity uses source pins and SHA-256; release adds signatures and
  SBOM.
- Audit/evidence is append-only and redacted.
- No HTML UI exists, so HTTP security headers are not applicable.
