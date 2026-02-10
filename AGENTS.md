# TiKV Agent Development Guide

This file provides essential information for agentic coding agents working in the TiKV cloud-storage-engine repository.

## Build and Development Commands

### Core Build Commands
- `make build` - Development build (debug profile)
- `make release` - Optimized development build with thinLTO
- `make dist_release` - Full distribution build (used in CI/CD)
- `make clean` - Clean build artifacts

### Testing Commands
- `make test` - Run full test suite with multiple configurations
- `make test_with_nextest` - Run tests using nextest runner
- `cargo test` - Run basic tests with default features
- `cargo test <test_name>` - Run single test: `cargo test test_calculate_throttle`
- `cargo test -p <package> <test_name>` - Run specific package test: `cargo test -p kvengine test_calculate_throttle`
- `cargo nextest run <test_name>` - Run single test with nextest runner (faster)
- `cargo nextest run -p <package> <test_name>` - Run package-specific test with nextest
- `make test-cloud-engine` - Run cloud engine specific tests
- `make test-cloud-engine-integration` - Run integration tests

### Linting and Formatting
- `make format` - Format code with rustfmt and sort dependencies
- `make clippy` - Run clippy with TiKV-specific configuration
- `make dev` - Run format, clippy, and tests (PR validation)

### Specialized Builds
- `FAIL_POINT=1 make build` - Build with failpoints for chaos testing
- `make prof_release` - Build with memory profiling enabled
- `TCMALLOC=1 make build` - Build with tcmalloc allocator
- `ROCKSDB_SYS_PORTABLE=0 make release` - Build unportable binary

## Code Style and Conventions

### Rust Formatting (rustfmt.toml)
- **Version**: Two with unstable features enabled
- **Line width**: 100 characters max for comments
- **Comments**: Wrap comments, format code in doc comments
- **Macros**: Format macro bodies and matchers
- **Style**: Unix newlines, field init shorthand, try shorthand
- **Imports**: Crate-level granularity with StdExternalCrate grouping

### Clippy Configuration (clippy.toml)
- **Disallowed methods**: Use thread wrapper functions instead of direct spawning
- **Thread wrappers**: Required for tokio and futures thread management
- **API breaking**: Avoid breaking exported APIs
- **Acronyms**: Upper-case acronyms enabled aggressively

### Comment Style (CODE_COMMENT_STYLE.md)
- **Language**: American English with correct spelling and capitalization
- **Format**: 
  - Use `//` for line comments (avoid `/* */`)
  - Use `///` for item documentation
  - Use `//!` for module documentation
- **Content**: Descriptive rather than imperative, capitalize first letter, end with period
- **Usage**: Comment important/obscure/tricky code, APIs, TODOs, FIXMEs

### Project Structure
- **Main Components**: 
  - `components/kvengine` - Key-value engine implementation
  - `components/rfstore` - Raft-based storage engine
  - `cmd/` - Binary executables (server, ctl, worker)
  - `tests/` - Integration test suites
- **Workspace**: Cargo workspace with resolver = "2"
- **Features**: Extensive feature flag system for different configurations

### Error Handling
- Use `thiserror` for custom error types
- Prefer `Result<T, Error>` pattern
- Follow established error conventions in each component
- Use proper error propagation with `?` operator
- Check for `anyhow` usage for application-level error handling
- Review error handling patterns in `components/*/src/error.rs` files

### Performance Considerations
- Frame pointers enabled by default for profiling
- Custom allocators supported (jemalloc, tcmalloc, mimalloc, snmalloc)
- Memory profiling available with mem-profiling feature
- SSE4.2 optimizations enabled by default on x86
- High-performance requirements: >10K QPS gets, >30MB/s writes
- Performance critical paths require zero-copy operations and minimal allocations

### Testing Strategy
- Multiple test engines (RocksDB, Raft Engine)
- Failpoint testing for chaos scenarios
- Integration tests in `tests/` crate
- Nextest runner for better test performance
- Cloud engine specific test suites

## Development Workflow

### Before Submitting PR
1. Run `make dev` (format + clippy + tests)
2. Ensure all tests pass with relevant features
3. Run targeted tests: `cargo test -p kvengine <specific_test>`
4. Check for security vulnerabilities if applicable

### Common Patterns
- Use workspace dependencies for internal crates
- Feature gates for conditional compilation
- Extensive logging with structured logging
- Metrics integration with Prometheus
- Configuration through toml files

### Key Directories
- `components/kvengine/src/` - KV engine core logic
- `components/rfstore/src/` - Raft storage implementation
- `components/` - Modular library components
- `tests/` - Integration test suites

### Environment Variables
- `TIKV_FRAME_POINTER` - Enable/disable frame pointers
- `ROCKSDB_SYS_PORTABLE` - Portable vs unportable builds
- `FAIL_POINT` - Enable failpoint testing
- `RUST_LOG` - Configure logging levels
- `RUST_TEST_THREADS` - Control test parallelism

## Component-Specific Guidelines

### KvEngine Development
- Located in `components/kvengine/`
- Core KV operations: get, put, delete, scan
- Memory management with memtables and flush operations
- Rate limiting and throttling mechanisms
- Transaction support with MVCC

### RfStore Development  
- Located in `components/rfstore/`
- Raft consensus implementation
- Store and peer management
- Apply mechanisms for raft logs
- Region split/merge operations

### Performance Critical Paths
- See `PERFORMANCE_CRITICAL_PATH.md` if available
- Pay attention to memtable and write path performance
- Consider allocation patterns and zero-copy operations
- Monitor memory usage and implement proper throttling

## Troubleshooting
- Build issues: Check feature flags and allocator settings
- Test failures: Verify test engine configuration and features
- Performance issues: Check frame pointer and optimization settings
- Clippy warnings: Review disallowed methods and thread handling
