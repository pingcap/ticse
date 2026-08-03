# U0 Web3 Deployment Architecture

## Data and Control Flow

```mermaid
flowchart LR
    S3["Private S3 dataset prefix"] --> Control["i4i-test-4 control and hbx-web3"]
    Control --> Proxy["TiProxy"]
    Proxy --> B1["Baseline TiDB 1"]
    Proxy --> B2["Baseline TiDB 2"]
    Proxy --> B3["Baseline TiDB 3"]
    B1 --> K1["TiKV i4i-test-1"]
    B2 --> K2["TiKV i4i-test-2"]
    B3 --> K3["TiKV i4i-test-3"]
    Proxy --> C1["Candidate CSE i4i-test-1"]
    Proxy --> C2["Candidate CSE i4i-test-2"]
    Proxy --> C3["Candidate CSE i4i-test-3"]
    PD["PD authority"] --> Proxy
    PD --> K1
    PD --> K2
    PD --> K3
    PD --> C1
    PD --> C2
    PD --> C3
    Control --> Evidence["Protected append-only evidence"]
```

Text alternative: the control host lists/restores the private S3 dataset,
drives hbx-web3 through TiProxy, and selects either a three-TiDB/three-TiKV
baseline or three-CSE candidate. PD supplies authority. Collection from every
process is sealed into a protected evidence root. The two topologies are
sequential alternatives, not simultaneous TiProxy backends during a matched
run.

## Deployment Sequence

1. Verify contract/source/binary offline.
2. Verify short-lived AWS identity without logging token-bearing errors.
3. List and sanitize exact S3 prefix; validate 303 objects and total bytes.
4. Restore/import to separate baseline/candidate staging and verify row/schema
   checksums.
5. Start baseline from fresh/retained immutable runtime identity, wait for all
   stores/peers/Regions/operators, and record pre-run state.
6. Execute correctness, Q1, Q2, flex, profiles, and post-run state; seal raw
   baseline evidence.
7. Stop and verify baseline; start candidate from its distinct runtime,
   validate all fragment/Region/store authority, and record pre-run state.
8. Execute the identical correctness and measurement sequence; seal candidate
   evidence.
9. Run offline matched qualification and publish a sanitized summary only if
   every contract/gate passes.

## Run Directory State

```text
CREATED -> COLLECTING -> VALIDATING -> SEALED
             |              |
             v              v
           FAILED         REJECTED
```

- `CREATED`: empty unique run root with contract hash.
- `COLLECTING`: raw immutable-by-name artifacts may be added.
- `VALIDATING`: collection closes; validators read the complete inventory.
- `SEALED`: file hash manifest and completion marker exist; no writes allowed.
- `FAILED`: collector failed before a complete inventory; retained for diagnosis.
- `REJECTED`: inventory is complete but one or more admission/qualification
  rules failed; evidence is sealed and retained.

No failed/rejected directory is resumed as a new run. A retry gets a new run
identity and may reference the predecessor.

## Failure Recovery

| Failure | Recovery |
| --- | --- |
| AWS credential expiry | stop before listing/restore; refresh externally; create a new collection attempt |
| Manifest mismatch | reject import; investigate source copy; never adjust expected values in-place |
| Host/process unreachable | reject topology/run; retain evidence; restart topology under a new run ID |
| Store/peer/Region unhealthy | do not warm/measure; repair or rebuild runtime, then recollect |
| hbx query error/mismatch | seal rejected evidence; fix product/contract, rebuild, create new run |
| Profile endpoint failure | reject run because required CPU evidence is missing |
| Disk pressure | stop before measurement; evidence and runtime roots have separate quota/cleanup ownership |
| Interrupted summary write | atomic temporary file is ignored; rerun offline validator on sealed raw evidence |
| Evidence hash drift | mark run tampered/invalid; never recompute and overwrite the sealed manifest |

## Production Boundary

U0 deployment scripts are experimental evidence tooling. U13/U14 must supply
reviewed production IaC, managed identities/secrets/keys, centralized logging,
alerts, backups, upgrade/rollback, and capacity policy before beta release.
