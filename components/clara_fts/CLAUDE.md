# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Architecture

This is `clara_fts`, a full-text search library built on top of Tantivy. It provides a simplified interface for indexing and searching text documents with support for multiple tokenizers.

### Core Components

**Index Management:**

- `IndexWriter` - Creates and writes to search indexes using Tantivy's SingleSegmentIndexWriter
- `IndexReader` - Reads from existing indexes, supports memory-mapped files and in-memory buffers
- Both support FFI-compatible interfaces with primitive types

**Directory System:**

- `MergedFileAsDirectory` - Read-only directory implementation that loads from a single merged file
- `MergedFileFromDirectory` - Writes multiple Tantivy files into a single merged file
- `TrackedDirectory` - Wrapper that tracks file operations for debugging/monitoring

**Tokenizers:**

- `StandardV1Tokenizer` - Basic text tokenization
- `MultilingualV1Tokenizer` - Supports Chinese segmentation via charabia library
- Tokenizer registry managed through lazy_static TOKENIZERS

**Query System:**

- Located in `src/query/` (new module)
- Provides query parsing and execution capabilities

**Compatibility:**

- `tantivy_compat` module handles compatibility with different Tantivy versions
- Includes field norm encoding utilities

### Key Design Patterns

- Uses a fixed field schema with single "body" field (FIELD_BODY constant)
- Protobuf code generation for directory serialization (build.rs compiles proto.proto)
- FFI-friendly APIs using primitive types for cross-language integration
- Memory-mapped file support for efficient large index handling

### Testing

Tests are embedded throughout the codebase using `#[cfg(test)]` and `#[test]` attributes. The library uses the standard Rust test framework with some benchmark tests using the nightly `test` crate feature.
