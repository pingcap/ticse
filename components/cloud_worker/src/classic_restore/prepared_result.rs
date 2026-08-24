// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{collections::HashSet, convert::TryFrom, fmt};

use bytes::Bytes;
use protobuf::Message;

/// Maximum accepted or produced size of one canonical `PreparedResultV1`.
pub const MAX_PREPARED_RESULT_BYTES: usize = 16 * 1024 * 1024;
/// Maximum number of ordered output references in one prepared result.
pub const MAX_PREPARED_RESULT_OUTPUTS: usize = 100_000;
/// Maximum byte length of either opaque restore or task identity.
pub const MAX_PREPARED_ID_BYTES: usize = 4 * 1024;
/// Byte length of every SHA-256 digest in the prepared-result protocol.
pub const PREPARED_RESULT_SHA256_LENGTH: usize = 32;

const PROTOCOL_VERSION_V1: u32 = 1;
// A canonical result has at most five non-output top-level fields plus one
// top-level message field and three nested fields for every output. This also
// caps allocations caused by parseable but non-canonical unknown fields.
const MAX_PREPARED_RESULT_WIRE_FIELDS: usize = 5 + 4 * MAX_PREPARED_RESULT_OUTPUTS;
const MAX_PROTOBUF_FIELD_NUMBER: u64 = (1 << 29) - 1;
const RESTORE_PATH_DOMAIN: &[u8] = b"tikv/classic-restore/restore-path/v1\0";
const TASK_PATH_DOMAIN: &[u8] = b"tikv/classic-restore/task-path/v1\0";
const PREPARE_EXECUTION_PATH_DOMAIN: &[u8] =
    b"tikv/classic-restore/prepare-execution-path/v1\0";
const PREPARED_RESULT_HASH_DOMAIN: &[u8] = b"tikv/classic-restore/prepared-result/v1\0";

#[allow(unknown_lints)]
#[allow(clippy::all)]
#[allow(renamed_and_removed_lints)]
#[allow(bare_trait_objects)]
#[allow(box_pointers)]
#[allow(dead_code)]
#[allow(missing_docs)]
#[allow(non_camel_case_types)]
#[allow(non_snake_case)]
#[allow(non_upper_case_globals)]
#[allow(static_mut_refs)]
#[allow(trivial_casts)]
#[allow(unsafe_code)]
#[allow(unused_imports)]
#[allow(unused_results)]
mod wire {
    include!(concat!(
        env!("OUT_DIR"),
        "/classic_restore_prepared_result.rs"
    ));
}

/// Errors produced while validating, encoding, or locating a prepared result.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum PreparedResultError {
    /// The manifest exceeds the protocol's whole-object resource limit.
    #[error("prepared result has {actual} bytes, exceeding the {max}-byte limit")]
    ManifestTooLarge { actual: usize, max: usize },
    /// One opaque task identity exceeds its resource limit.
    #[error("{field} has {actual} bytes, exceeding the {max}-byte limit")]
    IdentityTooLong {
        field: &'static str,
        actual: usize,
        max: usize,
    },
    /// A variable-length path input cannot be represented as protocol `u32be`.
    #[error("{field} length {actual} cannot be represented as u32")]
    IdentityLengthOverflow { field: &'static str, actual: usize },
    /// The manifest has more output references than the protocol accepts.
    #[error("prepared result has {actual} outputs, exceeding the {max}-output limit")]
    TooManyOutputs { actual: usize, max: usize },
    /// The raw wire contains too many field occurrences to parse safely.
    #[error("prepared result has {actual} wire fields, exceeding the {max}-field limit")]
    WireFieldBudgetExceeded { actual: usize, max: usize },
    /// V1 is the only accepted persistent protocol version.
    #[error("unsupported prepared result protocol version {0}")]
    InvalidProtocolVersion(u32),
    /// Zero is not a valid physical prepare execution identity.
    #[error("prepare_execution_id must be nonzero")]
    ZeroPrepareExecutionId,
    /// Zero is not a valid target CSE file identity.
    #[error("output {index} has zero file_id")]
    ZeroFileId { index: usize },
    /// A persisted CSE SST must contain at least one byte.
    #[error("output {index} has zero size")]
    ZeroFileSize { index: usize },
    /// Two ordinals must not refer to the same target CSE file.
    #[error("file_id {file_id} appears more than once")]
    DuplicateFileId { file_id: u64 },
    /// Every task or physical digest must be exactly SHA-256-sized.
    #[error("{field} has {actual} bytes, expected {expected}")]
    InvalidHashLength {
        field: &'static str,
        actual: usize,
        expected: usize,
    },
    /// Wire preflight or the protobuf parser rejected bytes before domain validation.
    #[error("cannot decode prepared result protobuf: {0}")]
    WireDecode(String),
    /// The protobuf runtime could not encode the private wire DTO.
    #[error("cannot encode prepared result protobuf: {0}")]
    WireEncode(String),
    /// The bytes have another protobuf spelling for the parsed domain value.
    #[error("prepared result is not in canonical protobuf encoding")]
    NonCanonicalEncoding,
    /// A self-described field differs from the caller's expected execution.
    #[error("prepared result {field} does not match the expected execution")]
    IdentityMismatch { field: &'static str },
    /// The repository's shared SHA-256 implementation failed.
    #[error("cannot calculate prepared result SHA-256: {0}")]
    Sha256(String),
}

/// Result type for the persistent prepared-result protocol.
pub type PreparedResultResult<T> = std::result::Result<T, PreparedResultError>;

/// Immutable identity of one physical prepare execution.
#[derive(Clone, PartialEq, Eq)]
pub struct PrepareExecutionIdentity {
    restore_id: Vec<u8>,
    task_id: Vec<u8>,
    prepare_execution_id: u64,
    task_spec_hash: [u8; PREPARED_RESULT_SHA256_LENGTH],
}

impl fmt::Debug for PrepareExecutionIdentity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PrepareExecutionIdentity")
            .field("restore_id_len", &self.restore_id.len())
            .field("task_id_len", &self.task_id.len())
            .field("prepare_execution_id", &self.prepare_execution_id)
            .finish_non_exhaustive()
    }
}

impl PrepareExecutionIdentity {
    /// Validates and constructs one expected execution identity.
    ///
    /// Empty opaque IDs remain legal until the TaskSpec codec freezes their
    /// semantics. The execution ID is always nonzero.
    pub fn new(
        restore_id: Vec<u8>,
        task_id: Vec<u8>,
        prepare_execution_id: u64,
        task_spec_hash: [u8; PREPARED_RESULT_SHA256_LENGTH],
    ) -> PreparedResultResult<Self> {
        validate_identity_bytes("restore_id", &restore_id)?;
        validate_identity_bytes("task_id", &task_id)?;
        if prepare_execution_id == 0 {
            return Err(PreparedResultError::ZeroPrepareExecutionId);
        }
        Ok(Self {
            restore_id,
            task_id,
            prepare_execution_id,
            task_spec_hash,
        })
    }

    /// Returns the opaque restore identity bytes.
    pub fn restore_id(&self) -> &[u8] {
        &self.restore_id
    }

    /// Returns the opaque task identity bytes.
    pub fn task_id(&self) -> &[u8] {
        &self.task_id
    }

    /// Returns this Task's physical prepare execution ID.
    pub fn prepare_execution_id(&self) -> u64 {
        self.prepare_execution_id
    }

    /// Returns the canonical TaskSpec digest expected by this execution.
    pub fn task_spec_hash(&self) -> &[u8; PREPARED_RESULT_SHA256_LENGTH] {
        &self.task_spec_hash
    }
}

/// Immutable physical reference to one ordered target CSE SST.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedSstV1 {
    file_id: u64,
    size: u64,
    physical_sha256: [u8; PREPARED_RESULT_SHA256_LENGTH],
}

impl PreparedSstV1 {
    /// Validates and constructs one target SST reference.
    pub fn new(
        file_id: u64,
        size: u64,
        physical_sha256: [u8; PREPARED_RESULT_SHA256_LENGTH],
    ) -> PreparedResultResult<Self> {
        validate_output(file_id, size, 0)?;
        Ok(Self {
            file_id,
            size,
            physical_sha256,
        })
    }

    /// Returns the target PD file ID.
    pub fn file_id(&self) -> u64 {
        self.file_id
    }

    /// Returns the exact physical object size.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Returns the SHA-256 of the exact persisted SST bytes.
    pub fn physical_sha256(&self) -> &[u8; PREPARED_RESULT_SHA256_LENGTH] {
        &self.physical_sha256
    }
}

/// Immutable V1 manifest describing one completely materialized execution.
#[derive(Clone, PartialEq, Eq)]
pub struct PreparedResultV1 {
    identity: PrepareExecutionIdentity,
    outputs: Vec<PreparedSstV1>,
}

impl fmt::Debug for PreparedResultV1 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PreparedResultV1")
            .field("restore_id_len", &self.identity.restore_id.len())
            .field("task_id_len", &self.identity.task_id.len())
            .field(
                "prepare_execution_id",
                &self.identity.prepare_execution_id,
            )
            .field("output_count", &self.outputs.len())
            .finish_non_exhaustive()
    }
}

impl PreparedResultV1 {
    /// Validates and constructs one manifest, preserving output ordinal order.
    pub fn new(
        identity: PrepareExecutionIdentity,
        outputs: Vec<PreparedSstV1>,
    ) -> PreparedResultResult<Self> {
        validate_outputs(&outputs)?;
        Ok(Self { identity, outputs })
    }

    /// Returns the complete self-described execution identity.
    pub fn identity(&self) -> &PrepareExecutionIdentity {
        &self.identity
    }

    /// Returns output references in their protocol ordinal order.
    pub fn outputs(&self) -> &[PreparedSstV1] {
        &self.outputs
    }
}

/// Frozen canonical protobuf bytes and their domain-separated digest.
#[derive(Clone, PartialEq, Eq)]
pub struct CanonicalPreparedResultV1 {
    bytes: Bytes,
    hash: [u8; PREPARED_RESULT_SHA256_LENGTH],
}

impl fmt::Debug for CanonicalPreparedResultV1 {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CanonicalPreparedResultV1")
            .field("byte_len", &self.bytes.len())
            .field("hash", &hex::encode(self.hash))
            .finish()
    }
}

impl CanonicalPreparedResultV1 {
    /// Borrows the canonical protobuf bytes.
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Clones the `Bytes` handle while sharing its immutable payload.
    pub fn bytes(&self) -> Bytes {
        self.bytes.clone()
    }

    /// Transfers the canonical bytes without copying their payload.
    pub fn into_bytes(self) -> Bytes {
        self.bytes
    }

    /// Returns the domain-separated digest of the canonical bytes.
    pub fn hash(&self) -> [u8; PREPARED_RESULT_SHA256_LENGTH] {
        self.hash
    }
}

/// Typed execution-scoped relative key for the prepared-result control object.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PreparedResultRelativePath(String);

impl PreparedResultRelativePath {
    /// Returns the relative path without a target DFS prefix.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Encodes a valid domain manifest into its sole accepted protobuf spelling.
pub fn encode_prepared_result(
    result: &PreparedResultV1,
) -> PreparedResultResult<CanonicalPreparedResultV1> {
    validate_outputs(&result.outputs)?;
    let bytes = wire_from_domain(result)
        .write_to_bytes()
        .map_err(|error| PreparedResultError::WireEncode(error.to_string()))?;
    if bytes.len() > MAX_PREPARED_RESULT_BYTES {
        return Err(PreparedResultError::ManifestTooLarge {
            actual: bytes.len(),
            max: MAX_PREPARED_RESULT_BYTES,
        });
    }
    let hash = digest_with_domain(PREPARED_RESULT_HASH_DOMAIN, &bytes)?;
    Ok(CanonicalPreparedResultV1 {
        bytes: Bytes::from(bytes),
        hash,
    })
}

/// Strictly decodes canonical bytes for one exact expected execution.
///
/// Parsing is followed by domain validation, exact identity comparison, and a
/// fresh wire rebuild. Byte-for-byte comparison with that rebuild rejects
/// unknown fields, repeated singular fields, reordered fields, explicit
/// defaults, non-minimal varints, and any otherwise parseable alternate wire.
pub fn decode_prepared_result(
    bytes: &[u8],
    expected: &PrepareExecutionIdentity,
) -> PreparedResultResult<PreparedResultV1> {
    if bytes.len() > MAX_PREPARED_RESULT_BYTES {
        return Err(PreparedResultError::ManifestTooLarge {
            actual: bytes.len(),
            max: MAX_PREPARED_RESULT_BYTES,
        });
    }

    preflight_prepared_result_wire(bytes)?;
    let parsed = protobuf::parse_from_bytes::<wire::PreparedResultV1>(bytes)
        .map_err(|error| PreparedResultError::WireDecode(error.to_string()))?;
    let result = domain_from_wire(&parsed)?;
    validate_expected_identity(&result.identity, expected)?;
    let canonical = wire_from_domain(&result)
        .write_to_bytes()
        .map_err(|error| PreparedResultError::WireEncode(error.to_string()))?;
    if canonical.as_slice() != bytes {
        return Err(PreparedResultError::NonCanonicalEncoding);
    }
    Ok(result)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WireMessage {
    PreparedResult,
    PreparedSst,
}

#[derive(Default)]
struct WireBudget {
    fields: usize,
    outputs: usize,
}

impl WireBudget {
    fn record_field(&mut self) -> PreparedResultResult<()> {
        self.fields = self.fields.checked_add(1).ok_or(
            PreparedResultError::WireFieldBudgetExceeded {
                actual: usize::MAX,
                max: MAX_PREPARED_RESULT_WIRE_FIELDS,
            },
        )?;
        if self.fields > MAX_PREPARED_RESULT_WIRE_FIELDS {
            return Err(PreparedResultError::WireFieldBudgetExceeded {
                actual: self.fields,
                max: MAX_PREPARED_RESULT_WIRE_FIELDS,
            });
        }
        Ok(())
    }

    fn record_output(&mut self) -> PreparedResultResult<()> {
        self.outputs = self.outputs.checked_add(1).ok_or(
            PreparedResultError::TooManyOutputs {
                actual: usize::MAX,
                max: MAX_PREPARED_RESULT_OUTPUTS,
            },
        )?;
        if self.outputs > MAX_PREPARED_RESULT_OUTPUTS {
            return Err(PreparedResultError::TooManyOutputs {
                actual: self.outputs,
                max: MAX_PREPARED_RESULT_OUTPUTS,
            });
        }
        Ok(())
    }
}

struct WireCursor<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> WireCursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    fn is_empty(&self) -> bool {
        self.position == self.bytes.len()
    }

    fn read_varint(&mut self) -> PreparedResultResult<u64> {
        let mut value = 0u64;
        for byte_index in 0..10 {
            let byte = *self.bytes.get(self.position).ok_or_else(|| {
                malformed_wire("truncated varint")
            })?;
            self.position += 1;
            if byte_index == 9 && byte > 1 {
                return Err(malformed_wire("varint overflows u64"));
            }
            value |= u64::from(byte & 0x7f) << (byte_index * 7);
            if byte & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err(malformed_wire("varint overflows u64"))
    }

    fn read_length_delimited(&mut self) -> PreparedResultResult<&'a [u8]> {
        let length = usize::try_from(self.read_varint()?)
            .map_err(|_| malformed_wire("length does not fit usize"))?;
        let end = self
            .position
            .checked_add(length)
            .filter(|end| *end <= self.bytes.len())
            .ok_or_else(|| malformed_wire("length exceeds remaining bytes"))?;
        let value = &self.bytes[self.position..end];
        self.position = end;
        Ok(value)
    }

    fn skip(&mut self, length: usize) -> PreparedResultResult<()> {
        self.position = self
            .position
            .checked_add(length)
            .filter(|end| *end <= self.bytes.len())
            .ok_or_else(|| malformed_wire("fixed-width field exceeds remaining bytes"))?;
        Ok(())
    }
}

fn preflight_prepared_result_wire(bytes: &[u8]) -> PreparedResultResult<()> {
    let mut budget = WireBudget::default();
    scan_wire_message(bytes, WireMessage::PreparedResult, &mut budget)
}

fn scan_wire_message(
    bytes: &[u8],
    message: WireMessage,
    budget: &mut WireBudget,
) -> PreparedResultResult<()> {
    let mut cursor = WireCursor::new(bytes);
    while !cursor.is_empty() {
        let tag = cursor.read_varint()?;
        let field_number = tag >> 3;
        if field_number == 0 || field_number > MAX_PROTOBUF_FIELD_NUMBER {
            return Err(malformed_wire("invalid field number"));
        }
        let wire_type = (tag & 0x07) as u8;
        budget.record_field()?;

        if message == WireMessage::PreparedResult && field_number == 6 {
            if wire_type != 2 {
                return Err(malformed_wire("outputs field has an invalid wire type"));
            }
            budget.record_output()?;
            let output = cursor.read_length_delimited()?;
            scan_wire_message(output, WireMessage::PreparedSst, budget)?;
            continue;
        }

        match wire_type {
            0 => {
                cursor.read_varint()?;
            }
            1 => cursor.skip(8)?,
            2 => {
                cursor.read_length_delimited()?;
            }
            3 | 4 => return Err(malformed_wire("protobuf groups are unsupported")),
            5 => cursor.skip(4)?,
            6 | 7 => return Err(malformed_wire("invalid wire type")),
            _ => unreachable!(),
        }
    }
    Ok(())
}

fn malformed_wire(reason: &'static str) -> PreparedResultError {
    PreparedResultError::WireDecode(format!("wire preflight failed: {reason}"))
}

/// Derives the fixed relative control-object path for one expected execution.
///
/// `task_spec_hash` is deliberately absent from the path input. Its exact
/// binding is carried by the payload and checked by `decode_prepared_result`.
pub fn prepared_result_relative_path(
    identity: &PrepareExecutionIdentity,
) -> PreparedResultResult<PreparedResultRelativePath> {
    let mut task_key = Vec::with_capacity(8 + identity.restore_id.len() + identity.task_id.len());
    append_length_prefixed(&mut task_key, "restore_id", &identity.restore_id)?;
    append_length_prefixed(&mut task_key, "task_id", &identity.task_id)?;

    let mut restore_key = Vec::with_capacity(4 + identity.restore_id.len());
    append_length_prefixed(&mut restore_key, "restore_id", &identity.restore_id)?;
    let restore_path_id = digest_hex_with_domain(RESTORE_PATH_DOMAIN, &restore_key)?;
    let task_path_id = digest_hex_with_domain(TASK_PATH_DOMAIN, &task_key)?;

    let mut execution_key = task_key;
    execution_key.extend_from_slice(&identity.prepare_execution_id.to_be_bytes());
    let execution_path_id =
        digest_hex_with_domain(PREPARE_EXECUTION_PATH_DOMAIN, &execution_key)?;

    Ok(PreparedResultRelativePath(format!(
        "restore-staging/v1/{restore_path_id}/{task_path_id}/executions/\
         {execution_path_id}/prepared.pb"
    )))
}

fn validate_identity_bytes(field: &'static str, value: &[u8]) -> PreparedResultResult<()> {
    if value.len() > MAX_PREPARED_ID_BYTES {
        return Err(PreparedResultError::IdentityTooLong {
            field,
            actual: value.len(),
            max: MAX_PREPARED_ID_BYTES,
        });
    }
    Ok(())
}

fn validate_output(file_id: u64, size: u64, index: usize) -> PreparedResultResult<()> {
    if file_id == 0 {
        return Err(PreparedResultError::ZeroFileId { index });
    }
    if size == 0 {
        return Err(PreparedResultError::ZeroFileSize { index });
    }
    Ok(())
}

fn validate_outputs(outputs: &[PreparedSstV1]) -> PreparedResultResult<()> {
    if outputs.len() > MAX_PREPARED_RESULT_OUTPUTS {
        return Err(PreparedResultError::TooManyOutputs {
            actual: outputs.len(),
            max: MAX_PREPARED_RESULT_OUTPUTS,
        });
    }
    let mut file_ids = HashSet::with_capacity(outputs.len());
    for (index, output) in outputs.iter().enumerate() {
        validate_output(output.file_id, output.size, index)?;
        if !file_ids.insert(output.file_id) {
            return Err(PreparedResultError::DuplicateFileId {
                file_id: output.file_id,
            });
        }
    }
    Ok(())
}

fn wire_from_domain(result: &PreparedResultV1) -> wire::PreparedResultV1 {
    let mut encoded = wire::PreparedResultV1::new();
    encoded.set_protocol_version(PROTOCOL_VERSION_V1);
    encoded.set_restore_id(result.identity.restore_id.clone());
    encoded.set_task_id(result.identity.task_id.clone());
    encoded.set_prepare_execution_id(result.identity.prepare_execution_id);
    encoded.set_task_spec_hash(result.identity.task_spec_hash.to_vec());
    for output in &result.outputs {
        let mut encoded_output = wire::PreparedSstV1::new();
        encoded_output.set_file_id(output.file_id);
        encoded_output.set_size(output.size);
        encoded_output.set_physical_sha256(output.physical_sha256.to_vec());
        encoded.mut_outputs().push(encoded_output);
    }
    encoded
}

fn domain_from_wire(parsed: &wire::PreparedResultV1) -> PreparedResultResult<PreparedResultV1> {
    if parsed.get_protocol_version() != PROTOCOL_VERSION_V1 {
        return Err(PreparedResultError::InvalidProtocolVersion(
            parsed.get_protocol_version(),
        ));
    }
    if parsed.get_outputs().len() > MAX_PREPARED_RESULT_OUTPUTS {
        return Err(PreparedResultError::TooManyOutputs {
            actual: parsed.get_outputs().len(),
            max: MAX_PREPARED_RESULT_OUTPUTS,
        });
    }
    let task_spec_hash = digest_from_bytes("task_spec_hash", parsed.get_task_spec_hash())?;
    let identity = PrepareExecutionIdentity::new(
        parsed.get_restore_id().to_vec(),
        parsed.get_task_id().to_vec(),
        parsed.get_prepare_execution_id(),
        task_spec_hash,
    )?;

    let mut outputs = Vec::with_capacity(parsed.get_outputs().len());
    for (index, output) in parsed.get_outputs().iter().enumerate() {
        validate_output(output.get_file_id(), output.get_size(), index)?;
        outputs.push(PreparedSstV1 {
            file_id: output.get_file_id(),
            size: output.get_size(),
            physical_sha256: digest_from_bytes(
                "outputs[].physical_sha256",
                output.get_physical_sha256(),
            )?,
        });
    }
    PreparedResultV1::new(identity, outputs)
}

fn digest_from_bytes(
    field: &'static str,
    bytes: &[u8],
) -> PreparedResultResult<[u8; PREPARED_RESULT_SHA256_LENGTH]> {
    if bytes.len() != PREPARED_RESULT_SHA256_LENGTH {
        return Err(PreparedResultError::InvalidHashLength {
            field,
            actual: bytes.len(),
            expected: PREPARED_RESULT_SHA256_LENGTH,
        });
    }
    let mut digest = [0; PREPARED_RESULT_SHA256_LENGTH];
    digest.copy_from_slice(bytes);
    Ok(digest)
}

fn validate_expected_identity(
    actual: &PrepareExecutionIdentity,
    expected: &PrepareExecutionIdentity,
) -> PreparedResultResult<()> {
    if actual.restore_id != expected.restore_id {
        return Err(PreparedResultError::IdentityMismatch {
            field: "restore_id",
        });
    }
    if actual.task_id != expected.task_id {
        return Err(PreparedResultError::IdentityMismatch { field: "task_id" });
    }
    if actual.prepare_execution_id != expected.prepare_execution_id {
        return Err(PreparedResultError::IdentityMismatch {
            field: "prepare_execution_id",
        });
    }
    if actual.task_spec_hash != expected.task_spec_hash {
        return Err(PreparedResultError::IdentityMismatch {
            field: "task_spec_hash",
        });
    }
    Ok(())
}

fn append_length_prefixed(
    target: &mut Vec<u8>,
    field: &'static str,
    value: &[u8],
) -> PreparedResultResult<()> {
    let length = u32::try_from(value.len()).map_err(|_| {
        PreparedResultError::IdentityLengthOverflow {
            field,
            actual: value.len(),
        }
    })?;
    target.extend_from_slice(&length.to_be_bytes());
    target.extend_from_slice(value);
    Ok(())
}

fn digest_hex_with_domain(domain: &[u8], value: &[u8]) -> PreparedResultResult<String> {
    digest_with_domain(domain, value).map(hex::encode)
}

fn digest_with_domain(
    domain: &[u8],
    value: &[u8],
) -> PreparedResultResult<[u8; PREPARED_RESULT_SHA256_LENGTH]> {
    let mut input = Vec::with_capacity(domain.len() + value.len());
    input.extend_from_slice(domain);
    input.extend_from_slice(value);
    let digest = file_system::sha256(&input)
        .map_err(|error| PreparedResultError::Sha256(error.to_string()))?;
    digest_from_bytes("sha256", &digest)
}

#[cfg(test)]
mod tests {
    use protobuf::Message;

    use super::*;

    const GOLDEN_CANONICAL_HEX: &str = concat!(
        "0801",
        "1204722f00ff",
        "1a027400",
        "2001",
        "2a20",
        "1111111111111111111111111111111111111111111111111111111111111111",
        "3226",
        "0807",
        "1009",
        "1a20",
        "2222222222222222222222222222222222222222222222222222222222222222",
    );
    const GOLDEN_RESULT_HASH: &str =
        "95617228262e880181da36c48bd8ac125d8945891864de29af94bd7840fc09fe";
    const GOLDEN_RELATIVE_PATH: &str = concat!(
        "restore-staging/v1/",
        "159542369d00c9c257b08c582b154222878a3893ddf9ace4f227d1eab22b9e23/",
        "684d6a018913c1a88ae3a662ea0ca5d9a69b1b12992464731ce1eb9b6b722708/",
        "executions/",
        "396a8895a71a5c835bfb7f1d74e3a2b6ab4e8f6de521ac47104cca55489bc051/",
        "prepared.pb",
    );
    const GOLDEN_BIG_ENDIAN_EXECUTION_RELATIVE_PATH: &str = concat!(
        "restore-staging/v1/",
        "159542369d00c9c257b08c582b154222878a3893ddf9ace4f227d1eab22b9e23/",
        "684d6a018913c1a88ae3a662ea0ca5d9a69b1b12992464731ce1eb9b6b722708/",
        "executions/",
        "882f683ba56def74db8b7878d20bebbcd2b70762bfce2ff1e138300c1c09b059/",
        "prepared.pb",
    );

    fn sample_identity() -> PrepareExecutionIdentity {
        PrepareExecutionIdentity::new(
            vec![b'r', b'/', 0, 0xff],
            vec![b't', 0],
            1,
            [0x11; PREPARED_RESULT_SHA256_LENGTH],
        )
        .unwrap()
    }

    fn sample_output(file_id: u64, byte: u8) -> PreparedSstV1 {
        PreparedSstV1::new(file_id, 9, [byte; PREPARED_RESULT_SHA256_LENGTH]).unwrap()
    }

    fn sample_result() -> PreparedResultV1 {
        PreparedResultV1::new(sample_identity(), vec![sample_output(7, 0x22)]).unwrap()
    }

    fn encode_wire(encoded: &wire::PreparedResultV1) -> Vec<u8> {
        encoded.write_to_bytes().unwrap()
    }

    fn append_test_varint(output: &mut Vec<u8>, mut value: u64) {
        while value >= 0x80 {
            output.push(((value as u8) & 0x7f) | 0x80);
            value >>= 7;
        }
        output.push(value as u8);
    }

    fn decode_error(bytes: &[u8]) -> PreparedResultError {
        decode_prepared_result(bytes, &sample_identity()).unwrap_err()
    }

    #[test]
    fn test_canonical_round_trip_hash_and_path_golden() {
        let result = sample_result();
        let canonical = encode_prepared_result(&result).unwrap();

        assert_eq!(hex::encode(canonical.as_bytes()), GOLDEN_CANONICAL_HEX);
        assert_eq!(hex::encode(canonical.hash()), GOLDEN_RESULT_HASH);
        assert_eq!(
            prepared_result_relative_path(result.identity())
                .unwrap()
                .as_str(),
            GOLDEN_RELATIVE_PATH
        );
        assert_eq!(
            decode_prepared_result(canonical.as_bytes(), result.identity()).unwrap(),
            result
        );
        let shared = canonical.bytes();
        assert_eq!(shared.as_ref(), canonical.as_bytes());
        assert_eq!(shared.as_ptr(), canonical.as_bytes().as_ptr());
        assert_eq!(canonical.clone().into_bytes().as_ref(), canonical.as_bytes());
    }

    #[test]
    fn test_zero_outputs_and_empty_opaque_ids_are_canonical() {
        let identity = PrepareExecutionIdentity::new(
            Vec::new(),
            Vec::new(),
            1,
            [3; PREPARED_RESULT_SHA256_LENGTH],
        )
        .unwrap();
        let result = PreparedResultV1::new(identity.clone(), Vec::new()).unwrap();
        let canonical = encode_prepared_result(&result).unwrap();

        assert!(result.outputs().is_empty());
        assert_eq!(
            decode_prepared_result(canonical.as_bytes(), &identity).unwrap(),
            result
        );
    }

    #[test]
    fn test_debug_output_is_bounded_and_omits_payloads() {
        let result = sample_result();
        let canonical = encode_prepared_result(&result).unwrap();

        let identity_debug = format!("{:?}", result.identity());
        let result_debug = format!("{result:?}");
        let canonical_debug = format!("{canonical:?}");
        assert!(identity_debug.len() < 160, "{}", identity_debug);
        assert!(result_debug.len() < 200, "{}", result_debug);
        assert!(canonical_debug.len() < 200, "{}", canonical_debug);
        assert!(!result_debug.contains("PreparedSstV1"));
        assert!(!canonical_debug.contains(GOLDEN_CANONICAL_HEX));
    }

    #[test]
    fn test_domain_constructors_reject_invalid_values_and_limits() {
        assert_eq!(
            PrepareExecutionIdentity::new(
                Vec::new(),
                Vec::new(),
                0,
                [0; PREPARED_RESULT_SHA256_LENGTH]
            )
            .unwrap_err(),
            PreparedResultError::ZeroPrepareExecutionId
        );
        assert!(matches!(
            PrepareExecutionIdentity::new(
                vec![0; MAX_PREPARED_ID_BYTES + 1],
                Vec::new(),
                1,
                [0; PREPARED_RESULT_SHA256_LENGTH]
            ),
            Err(PreparedResultError::IdentityTooLong {
                field: "restore_id",
                ..
            })
        ));
        assert_eq!(
            PreparedSstV1::new(0, 1, [0; PREPARED_RESULT_SHA256_LENGTH]).unwrap_err(),
            PreparedResultError::ZeroFileId { index: 0 }
        );
        assert_eq!(
            PreparedSstV1::new(1, 0, [0; PREPARED_RESULT_SHA256_LENGTH]).unwrap_err(),
            PreparedResultError::ZeroFileSize { index: 0 }
        );

        let duplicate = sample_output(7, 0x44);
        assert_eq!(
            PreparedResultV1::new(sample_identity(), vec![duplicate.clone(), duplicate])
                .unwrap_err(),
            PreparedResultError::DuplicateFileId { file_id: 7 }
        );
    }

    #[test]
    fn test_decoder_rejects_resource_limits_before_deeper_validation() {
        let oversized = vec![0; MAX_PREPARED_RESULT_BYTES + 1];
        assert_eq!(
            decode_error(&oversized),
            PreparedResultError::ManifestTooLarge {
                actual: MAX_PREPARED_RESULT_BYTES + 1,
                max: MAX_PREPARED_RESULT_BYTES,
            }
        );

        let mut encoded = wire_from_domain(&sample_result());
        encoded.clear_outputs();
        for _ in 0..=MAX_PREPARED_RESULT_OUTPUTS {
            encoded.mut_outputs().push(wire::PreparedSstV1::new());
        }
        assert_eq!(
            decode_error(&encode_wire(&encoded)),
            PreparedResultError::TooManyOutputs {
                actual: MAX_PREPARED_RESULT_OUTPUTS + 1,
                max: MAX_PREPARED_RESULT_OUTPUTS,
            }
        );

        let mut encoded = wire_from_domain(&sample_result());
        encoded.set_task_id(vec![0; MAX_PREPARED_ID_BYTES + 1]);
        assert!(matches!(
            decode_error(&encode_wire(&encoded)),
            PreparedResultError::IdentityTooLong {
                field: "task_id",
                ..
            }
        ));
    }

    #[test]
    fn test_wire_preflight_rejects_top_level_allocation_amplification() {
        let unknown_fields = [0x3a, 0x00].repeat(1_000_000);
        assert!(unknown_fields.len() < MAX_PREPARED_RESULT_BYTES);
        let expected = PreparedResultError::WireFieldBudgetExceeded {
            actual: MAX_PREPARED_RESULT_WIRE_FIELDS + 1,
            max: MAX_PREPARED_RESULT_WIRE_FIELDS,
        };
        assert_eq!(
            preflight_prepared_result_wire(&unknown_fields).unwrap_err(),
            expected
        );
        assert_eq!(decode_error(&unknown_fields), expected);

        let empty_outputs = [0x32, 0x00].repeat(MAX_PREPARED_RESULT_OUTPUTS + 1);
        let expected = PreparedResultError::TooManyOutputs {
            actual: MAX_PREPARED_RESULT_OUTPUTS + 1,
            max: MAX_PREPARED_RESULT_OUTPUTS,
        };
        assert_eq!(
            preflight_prepared_result_wire(&empty_outputs).unwrap_err(),
            expected
        );
        assert_eq!(decode_error(&empty_outputs), expected);
    }

    #[test]
    fn test_wire_preflight_limits_nested_unknown_field_occurrences() {
        // Field 4 is unknown inside PreparedSstV1. Empty length-delimited
        // values maximize parser-side allocation amplification per input byte.
        let nested = [0x22, 0x00].repeat(MAX_PREPARED_RESULT_WIRE_FIELDS);
        let mut bytes = Vec::with_capacity(1 + 10 + nested.len());
        bytes.push(0x32);
        append_test_varint(&mut bytes, nested.len() as u64);
        bytes.extend_from_slice(&nested);
        assert!(bytes.len() < MAX_PREPARED_RESULT_BYTES);

        let expected = PreparedResultError::WireFieldBudgetExceeded {
            actual: MAX_PREPARED_RESULT_WIRE_FIELDS + 1,
            max: MAX_PREPARED_RESULT_WIRE_FIELDS,
        };
        assert_eq!(
            preflight_prepared_result_wire(&bytes).unwrap_err(),
            expected
        );
        assert_eq!(decode_error(&bytes), expected);
    }

    #[test]
    fn test_wire_preflight_rejects_malformed_tags_and_lengths() {
        let malformed = vec![
            vec![0x00],                         // field number zero
            vec![0x0b],                         // start group
            vec![0x0c],                         // end group
            vec![0x0e],                         // reserved wire type 6
            vec![0x0f],                         // reserved wire type 7
            vec![0x30, 0x00],                   // outputs with varint wire type
            vec![0x80],                         // truncated varint
            vec![0x09, 0, 0, 0, 0, 0, 0, 0],   // truncated fixed64
            vec![0x12, 0x02, 0x00],             // truncated length-delimited
            vec![0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02],
        ];
        for bytes in malformed {
            assert!(matches!(
                preflight_prepared_result_wire(&bytes),
                Err(PreparedResultError::WireDecode(_))
            ));
            assert!(matches!(
                decode_error(&bytes),
                PreparedResultError::WireDecode(_)
            ));
        }
    }

    #[test]
    fn test_decoder_rejects_invalid_protocol_fields() {
        let mut encoded = wire_from_domain(&sample_result());
        encoded.set_protocol_version(2);
        assert_eq!(
            decode_error(&encode_wire(&encoded)),
            PreparedResultError::InvalidProtocolVersion(2)
        );

        let mut encoded = wire_from_domain(&sample_result());
        encoded.set_prepare_execution_id(0);
        assert_eq!(
            decode_error(&encode_wire(&encoded)),
            PreparedResultError::ZeroPrepareExecutionId
        );

        let mut encoded = wire_from_domain(&sample_result());
        encoded.set_task_spec_hash(vec![0; PREPARED_RESULT_SHA256_LENGTH - 1]);
        assert!(matches!(
            decode_error(&encode_wire(&encoded)),
            PreparedResultError::InvalidHashLength {
                field: "task_spec_hash",
                ..
            }
        ));

        let mut encoded = wire_from_domain(&sample_result());
        encoded.mut_outputs()[0].set_file_id(0);
        assert_eq!(
            decode_error(&encode_wire(&encoded)),
            PreparedResultError::ZeroFileId { index: 0 }
        );

        let mut encoded = wire_from_domain(&sample_result());
        encoded.mut_outputs()[0].set_size(0);
        assert_eq!(
            decode_error(&encode_wire(&encoded)),
            PreparedResultError::ZeroFileSize { index: 0 }
        );

        let mut encoded = wire_from_domain(&sample_result());
        encoded.mut_outputs()[0]
            .set_physical_sha256(vec![0; PREPARED_RESULT_SHA256_LENGTH - 1]);
        assert!(matches!(
            decode_error(&encode_wire(&encoded)),
            PreparedResultError::InvalidHashLength {
                field: "outputs[].physical_sha256",
                ..
            }
        ));

        let mut encoded = wire_from_domain(&sample_result());
        let duplicate = encoded.get_outputs()[0].clone();
        encoded.mut_outputs().push(duplicate);
        assert_eq!(
            decode_error(&encode_wire(&encoded)),
            PreparedResultError::DuplicateFileId { file_id: 7 }
        );
    }

    #[test]
    fn test_decoder_requires_exact_expected_identity() {
        let canonical = encode_prepared_result(&sample_result()).unwrap();

        let expected = PrepareExecutionIdentity::new(
            b"another restore".to_vec(),
            sample_identity().task_id().to_vec(),
            1,
            [0x11; PREPARED_RESULT_SHA256_LENGTH],
        )
        .unwrap();
        assert_eq!(
            decode_prepared_result(canonical.as_bytes(), &expected).unwrap_err(),
            PreparedResultError::IdentityMismatch {
                field: "restore_id"
            }
        );

        let expected = PrepareExecutionIdentity::new(
            sample_identity().restore_id().to_vec(),
            b"another task".to_vec(),
            1,
            [0x11; PREPARED_RESULT_SHA256_LENGTH],
        )
        .unwrap();
        assert_eq!(
            decode_prepared_result(canonical.as_bytes(), &expected).unwrap_err(),
            PreparedResultError::IdentityMismatch { field: "task_id" }
        );

        let expected = PrepareExecutionIdentity::new(
            sample_identity().restore_id().to_vec(),
            sample_identity().task_id().to_vec(),
            2,
            [0x11; PREPARED_RESULT_SHA256_LENGTH],
        )
        .unwrap();
        assert_eq!(
            decode_prepared_result(canonical.as_bytes(), &expected).unwrap_err(),
            PreparedResultError::IdentityMismatch {
                field: "prepare_execution_id"
            }
        );

        let expected = PrepareExecutionIdentity::new(
            sample_identity().restore_id().to_vec(),
            sample_identity().task_id().to_vec(),
            1,
            [0x77; PREPARED_RESULT_SHA256_LENGTH],
        )
        .unwrap();
        assert_eq!(
            decode_prepared_result(canonical.as_bytes(), &expected).unwrap_err(),
            PreparedResultError::IdentityMismatch {
                field: "task_spec_hash"
            }
        );
    }

    #[test]
    fn test_decoder_rejects_alternate_top_level_wire_spellings() {
        let canonical = encode_prepared_result(&sample_result()).unwrap();

        let mut unknown_field = canonical.as_bytes().to_vec();
        unknown_field.extend_from_slice(&[0x38, 0x01]);
        assert_eq!(
            decode_error(&unknown_field),
            PreparedResultError::NonCanonicalEncoding
        );

        let mut duplicate_scalar = canonical.as_bytes().to_vec();
        duplicate_scalar.extend_from_slice(&[0x08, 0x01]);
        assert_eq!(
            decode_error(&duplicate_scalar),
            PreparedResultError::NonCanonicalEncoding
        );

        let mut reordered = canonical.as_bytes()[2..].to_vec();
        reordered.extend_from_slice(&canonical.as_bytes()[..2]);
        assert_eq!(
            decode_error(&reordered),
            PreparedResultError::NonCanonicalEncoding
        );

        let mut non_minimal_varint = vec![0x08, 0x81, 0x00];
        non_minimal_varint.extend_from_slice(&canonical.as_bytes()[2..]);
        assert_eq!(
            decode_error(&non_minimal_varint),
            PreparedResultError::NonCanonicalEncoding
        );

        let empty_identity = PrepareExecutionIdentity::new(
            Vec::new(),
            Vec::new(),
            1,
            [0x11; PREPARED_RESULT_SHA256_LENGTH],
        )
        .unwrap();
        let empty = PreparedResultV1::new(empty_identity.clone(), Vec::new()).unwrap();
        let empty = encode_prepared_result(&empty).unwrap();
        let mut explicit_default = empty.as_bytes().to_vec();
        explicit_default.splice(2..2, [0x12, 0x00]);
        assert_eq!(
            decode_prepared_result(&explicit_default, &empty_identity).unwrap_err(),
            PreparedResultError::NonCanonicalEncoding
        );
    }

    #[test]
    fn test_decoder_rejects_nested_unknown_truncation_and_trailing_garbage() {
        let mut encoded = wire_from_domain(&sample_result());
        encoded.mut_outputs()[0]
            .mut_unknown_fields()
            .add_varint(4, 1);
        assert_eq!(
            decode_error(&encode_wire(&encoded)),
            PreparedResultError::NonCanonicalEncoding
        );

        let canonical = encode_prepared_result(&sample_result()).unwrap();
        let mut truncated = canonical.as_bytes().to_vec();
        truncated.pop();
        assert!(matches!(
            decode_error(&truncated),
            PreparedResultError::WireDecode(_)
        ));

        let mut trailing_garbage = canonical.as_bytes().to_vec();
        trailing_garbage.push(0xff);
        assert!(matches!(
            decode_error(&trailing_garbage),
            PreparedResultError::WireDecode(_)
        ));
    }

    #[test]
    fn test_output_order_changes_canonical_bytes_and_hash() {
        let first = sample_output(7, 0x22);
        let second = sample_output(8, 0x33);
        let forward = PreparedResultV1::new(
            sample_identity(),
            vec![first.clone(), second.clone()],
        )
        .unwrap();
        let reverse =
            PreparedResultV1::new(sample_identity(), vec![second, first]).unwrap();

        let forward = encode_prepared_result(&forward).unwrap();
        let reverse = encode_prepared_result(&reverse).unwrap();
        assert_ne!(forward.as_bytes(), reverse.as_bytes());
        assert_ne!(forward.hash(), reverse.hash());
    }

    #[test]
    fn test_path_binds_binary_restore_task_and_big_endian_execution_id() {
        let base = sample_identity();
        let base_path = prepared_result_relative_path(&base).unwrap();

        let changed_restore = PrepareExecutionIdentity::new(
            vec![b'r', b'/', 0, 0xfe],
            base.task_id().to_vec(),
            base.prepare_execution_id(),
            *base.task_spec_hash(),
        )
        .unwrap();
        assert_ne!(
            prepared_result_relative_path(&changed_restore).unwrap(),
            base_path
        );

        let changed_task = PrepareExecutionIdentity::new(
            base.restore_id().to_vec(),
            vec![b't', 1],
            base.prepare_execution_id(),
            *base.task_spec_hash(),
        )
        .unwrap();
        assert_ne!(
            prepared_result_relative_path(&changed_task).unwrap(),
            base_path
        );

        let changed_execution = PrepareExecutionIdentity::new(
            base.restore_id().to_vec(),
            base.task_id().to_vec(),
            0x0102_0304_0506_0708,
            *base.task_spec_hash(),
        )
        .unwrap();
        assert_eq!(
            prepared_result_relative_path(&changed_execution)
                .unwrap()
                .as_str(),
            GOLDEN_BIG_ENDIAN_EXECUTION_RELATIVE_PATH
        );

        let changed_task_spec = PrepareExecutionIdentity::new(
            base.restore_id().to_vec(),
            base.task_id().to_vec(),
            base.prepare_execution_id(),
            [0x99; PREPARED_RESULT_SHA256_LENGTH],
        )
        .unwrap();
        assert_eq!(
            prepared_result_relative_path(&changed_task_spec).unwrap(),
            base_path
        );
        assert_eq!(base_path.as_str(), GOLDEN_RELATIVE_PATH);
    }
}
