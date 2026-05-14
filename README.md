# Cloud Storage Engine

Cloud Storage Engine is PingCAP's Rust-based distributed storage engine codebase for cloud-oriented KV, transaction, and remote data paths.

This repository currently contains the internal product code, build scripts, tests, and operational tooling used to develop and validate the engine. The repository also contains third-party open source materials and preserved upstream project documents under [`doc/Original-Project`](doc/Original-Project).

## Repository Layout

- `cmd/`: binary entry points such as `tikv-server`, `tikv-worker`, and `cse-ctl`
- `components/`: core workspace crates
- `src/`: top-level server and storage code
- `tests/`: integration, failpoint, benchmark, and random test suites
- `doc/`: architecture notes, feature documents, and preserved upstream project documents

## Development

Common local workflows:

```bash
make build
make test
make format
make clippy
```

Repository-specific development rules and engineering guidance are documented in:

- [`AGENTS.md`](AGENTS.md)
- [`MAINTAINER_GUIDE.md`](MAINTAINER_GUIDE.md)
- component-level `MAINTAINER_GUIDE.md` files under `components/`

## Licensing

- The original top-level license text is preserved in [`LICENSE`](LICENSE).
- A copy of the preserved third-party/open-source license text is available in [`THIRD-PARTY-LICENSE.txt`](THIRD-PARTY-LICENSE.txt).
- The current commercial notice is available in [`COMMERCIAL-LICENSE.txt`](COMMERCIAL-LICENSE.txt).

## Preserved Upstream Project Documents

Original upstream community documents that are no longer directly applicable to this repository root have been moved to:

- [`doc/Original-Project`](doc/Original-Project)
