// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

#[cfg(feature = "api-v3-only")]
use std::convert::TryInto;

#[cfg(feature = "api-v3-only")]
use codec::number::NumberDecoder;
use engine_traits::{Code, Error, Result, Status};
use kvproto::kvrpcpb::{ApiVersion, Context};

#[cfg(not(feature = "api-v3-only"))]
use crate::ApiV2;
use crate::api_v2::{DEFAULT_KEYSPACE_ID, KEYSPACE_PREFIX_LEN, TXN_KEY_PREFIX};

const MAX_KEYSPACE_ID: u32 = (1 << 24) - 1;

/// A namespace component of a physical keyspace identity.
///
/// API V1/V2 callers use `DEFAULT_NAMESPACE_ID`; API V3 stores this value in
/// the physical key prefix.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct NamespaceId(u32);

impl NamespaceId {
    /// Creates a namespace id.
    #[inline]
    pub const fn new(value: u32) -> NamespaceId {
        NamespaceId(value)
    }

    /// Returns the raw namespace id value.
    #[inline]
    pub const fn get(self) -> u32 {
        self.0
    }
}

/// The default namespace used by API V1/V2-compatible layouts.
pub const DEFAULT_NAMESPACE_ID: NamespaceId = NamespaceId(0);

/// A 24-bit keyspace component of a physical keyspace identity.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct KeyspaceId(u32);

impl KeyspaceId {
    /// Creates a keyspace id after validating that it fits the physical 24-bit
    /// keyspace id field.
    #[inline]
    pub fn new(value: u32) -> Result<KeyspaceId> {
        if value > MAX_KEYSPACE_ID {
            return Err(Error::Engine(Status::with_error(
                Code::InvalidArgument,
                format!(
                    "keyspace id {} exceeds the 24-bit physical keyspace id limit {}",
                    value, MAX_KEYSPACE_ID
                ),
            )));
        }
        Ok(KeyspaceId(value))
    }

    /// Returns the raw keyspace id value.
    #[inline]
    pub const fn get(self) -> u32 {
        self.0
    }

    /// Returns whether this is the API V1/V2 default keyspace id.
    #[inline]
    pub const fn is_default(self) -> bool {
        self.0 == DEFAULT_KEYSPACE_ID
    }
}

/// The complete physical keyspace identity.
///
/// API V1/V2 use `DEFAULT_NAMESPACE_ID` and encode only the keyspace id. API V3
/// encodes both namespace and keyspace id in the fixed 8-byte prefix.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct KeyspaceIdentity {
    namespace_id: NamespaceId,
    keyspace_id: KeyspaceId,
}

impl KeyspaceIdentity {
    /// Creates a physical keyspace identity.
    #[inline]
    pub const fn new(namespace_id: NamespaceId, keyspace_id: KeyspaceId) -> KeyspaceIdentity {
        KeyspaceIdentity {
            namespace_id,
            keyspace_id,
        }
    }

    /// Creates a V1/V2-compatible identity in the default namespace.
    #[inline]
    pub fn from_keyspace_id(keyspace_id: u32) -> Result<KeyspaceIdentity> {
        Ok(KeyspaceIdentity::new(
            DEFAULT_NAMESPACE_ID,
            KeyspaceId::new(keyspace_id)?,
        ))
    }

    /// Returns the namespace component.
    #[inline]
    pub const fn namespace_id(self) -> NamespaceId {
        self.namespace_id
    }

    /// Returns the keyspace component.
    #[inline]
    pub const fn keyspace_id(self) -> KeyspaceId {
        self.keyspace_id
    }

    /// Returns whether this is the API V1/V2 default keyspace identity.
    #[inline]
    pub const fn is_default_keyspace(self) -> bool {
        self.namespace_id.0 == DEFAULT_NAMESPACE_ID.0 && self.keyspace_id.is_default()
    }
}

pub trait ApiLayout {
    /// The length (in bytes) of the encoded keyspace prefix for
    /// *keyspace-aware* keys (e.g. TxnKV keys in API V2, and all keys in
    /// API V3).
    ///
    /// This is a compile-time constant so callsites can be optimized (e.g.
    /// `inner_key_off`, prefix slicing).
    const PREFIX_LEN: usize;

    /// Scratch buffer type for rewriting RPC keys into physical keys.
    ///
    /// - API V2 layout: `()` (ZST) because RPC keys are already physical keys.
    /// - API V3 layout: `Vec<u8>` to materialize `prefix || user_key`.
    type KeyScratch: Default;

    /// Validate layout-specific request invariants.
    ///
    /// This intentionally only validates `Context` fields, so it can stay in
    /// `api_version` (no dependency on `Storage`).
    fn check_request(ctx: &Context) -> Result<()>;

    /// Extract the complete physical keyspace identity from an RPC context.
    fn identity_from_context(ctx: &Context) -> Result<KeyspaceIdentity>;

    /// Encode the physical key prefix for the given mode and keyspace identity.
    fn encode_prefix(mode: u8, identity: KeyspaceIdentity) -> Vec<u8>;

    /// Returns the *actual* prefix length used for keys in the given keyspace.
    ///
    /// - API V2: keyspace `0` uses empty prefix for compatibility.
    /// - API V3: always `PREFIX_LEN` (fixed 8-byte outer prefix).
    fn keyspace_prefix_len(identity: KeyspaceIdentity) -> usize;

    /// Returns the start key (outer key) of the whole keyspace range.
    fn keyspace_start_key(identity: KeyspaceIdentity) -> Vec<u8>;

    /// Returns the exclusive end key (outer key) of the whole keyspace range.
    fn keyspace_end_key(identity: KeyspaceIdentity) -> Vec<u8>;

    /// Returns `(start, end)` of the whole keyspace range.
    #[inline]
    fn keyspace_range(identity: KeyspaceIdentity) -> (Vec<u8>, Vec<u8>) {
        (
            Self::keyspace_start_key(identity),
            Self::keyspace_end_key(identity),
        )
    }

    /// Return `Some(identity)` when the key can be parsed as a keyspace-aware
    /// *TxnKV* outer key. Otherwise, return `None`.
    fn parse_keyspace_identity(key: &[u8]) -> Option<KeyspaceIdentity>;

    /// Returns the keyspace prefix slice if the key is keyspace-aware.
    fn get_keyspace_prefix(key: &[u8]) -> Option<&[u8]>;

    /// Parse `(identity, table_id)` from an outer key if it is a TiDB table key
    /// under the current layout.
    fn get_keyspace_table_id(key: &[u8]) -> Option<(KeyspaceIdentity, i64)>;

    /// Convert an RPC key (wire format) into a physical key slice.
    ///
    /// - API V2: `rpc_key` is already a physical key; this is a no-op.
    /// - API V3: `rpc_key` is a user key; the physical prefix must be
    ///   prepended.
    ///
    /// The physical key slice is only valid for the duration of `f`.
    fn with_physical_key<R>(
        mode: u8,
        identity: KeyspaceIdentity,
        rpc_key: &[u8],
        scratch: &mut Self::KeyScratch,
        f: impl FnOnce(&[u8]) -> R,
    ) -> R;
}

/// The active layout implementation selected at build time.
///
/// - Default build: API V2 layout (backward compatible behaviors preserved).
/// - `api-v3-only`: API V3 deterministic 8-byte layout.
#[derive(Clone, Copy, Default)]
pub struct ActiveLayout;

impl ActiveLayout {
    pub const PREFIX_LEN: usize = <Self as ApiLayout>::PREFIX_LEN;

    #[cfg(feature = "api-v3-only")]
    #[inline]
    fn parse_v3_whole_keyspace_range_bounds(start: &[u8], end: &[u8]) -> Option<(u32, u32)> {
        if start.len() != Self::PREFIX_LEN || end.len() != Self::PREFIX_LEN {
            return None;
        }
        if start[0] != TXN_KEY_PREFIX {
            return None;
        }
        if end[0] != TXN_KEY_PREFIX && end != [TXN_KEY_PREFIX + 1, 0, 0, 0].as_slice() {
            return None;
        }
        Some((
            u32::from_be_bytes(start.try_into().unwrap()),
            u32::from_be_bytes(end.try_into().unwrap()),
        ))
    }

    #[inline]
    pub fn check_request(ctx: &Context) -> Result<()> {
        <Self as ApiLayout>::check_request(ctx)
    }

    #[inline]
    pub fn identity_from_context(ctx: &Context) -> Result<KeyspaceIdentity> {
        <Self as ApiLayout>::identity_from_context(ctx)
    }

    #[inline]
    pub fn encode_prefix(mode: u8, identity: KeyspaceIdentity) -> Vec<u8> {
        <Self as ApiLayout>::encode_prefix(mode, identity)
    }

    #[inline]
    pub fn with_physical_key<R>(
        mode: u8,
        identity: KeyspaceIdentity,
        rpc_key: &[u8],
        scratch: &mut <Self as ApiLayout>::KeyScratch,
        f: impl FnOnce(&[u8]) -> R,
    ) -> R {
        <Self as ApiLayout>::with_physical_key(mode, identity, rpc_key, scratch, f)
    }

    #[inline]
    pub fn txn_keyspace_prefix(identity: KeyspaceIdentity) -> Vec<u8> {
        Self::encode_prefix(TXN_KEY_PREFIX, identity)
    }

    #[inline]
    pub fn txn_keyspace_range(identity: KeyspaceIdentity) -> (Vec<u8>, Vec<u8>) {
        #[cfg(not(feature = "api-v3-only"))]
        {
            ApiV2::get_txn_keyspace_range(identity.keyspace_id().get())
        }

        #[cfg(feature = "api-v3-only")]
        {
            Self::keyspace_range(identity)
        }
    }

    #[inline]
    pub fn keyspace_prefix_len(identity: KeyspaceIdentity) -> usize {
        <Self as ApiLayout>::keyspace_prefix_len(identity)
    }

    #[inline]
    pub fn keyspace_start_key(identity: KeyspaceIdentity) -> Vec<u8> {
        <Self as ApiLayout>::keyspace_start_key(identity)
    }

    #[inline]
    pub fn keyspace_end_key(identity: KeyspaceIdentity) -> Vec<u8> {
        <Self as ApiLayout>::keyspace_end_key(identity)
    }

    #[inline]
    pub fn keyspace_range(identity: KeyspaceIdentity) -> (Vec<u8>, Vec<u8>) {
        <Self as ApiLayout>::keyspace_range(identity)
    }

    #[inline]
    pub fn parse_keyspace_identity(key: &[u8]) -> Option<KeyspaceIdentity> {
        <Self as ApiLayout>::parse_keyspace_identity(key)
    }

    #[inline]
    pub fn is_txn_key(key: &[u8]) -> bool {
        #[cfg(not(feature = "api-v3-only"))]
        {
            ApiV2::is_txn_key(key)
        }

        #[cfg(feature = "api-v3-only")]
        {
            key.len() >= Self::PREFIX_LEN && key[0] == TXN_KEY_PREFIX
        }
    }

    #[inline]
    pub fn get_keyspace_prefix(key: &[u8]) -> Option<&[u8]> {
        <Self as ApiLayout>::get_keyspace_prefix(key)
    }

    #[inline]
    pub fn is_belongs_to_same_keyspace(first_key: &[u8], second_key: &[u8]) -> bool {
        match (
            Self::get_keyspace_prefix(first_key),
            Self::get_keyspace_prefix(second_key),
        ) {
            (Some(first_prefix), Some(second_prefix)) => first_prefix == second_prefix,
            (Some(_), None) | (None, Some(_)) => false,
            (None, None) => true,
        }
    }

    #[inline]
    pub fn get_keyspace_table_id(key: &[u8]) -> Option<(KeyspaceIdentity, i64)> {
        <Self as ApiLayout>::get_keyspace_table_id(key)
    }

    /// Returns whether `start..end` exactly covers one whole physical keyspace.
    #[inline]
    pub fn is_whole_keyspace_range(start: &[u8], end: &[u8]) -> bool {
        #[cfg(not(feature = "api-v3-only"))]
        {
            crate::api_v2::is_whole_keyspace_range(start, end)
        }

        #[cfg(feature = "api-v3-only")]
        {
            Self::parse_v3_whole_keyspace_range_bounds(start, end)
                .map(|(start, end)| start.wrapping_add(1) == end)
                .unwrap_or(false)
        }
    }

    /// Returns whether `start..end` covers one or more whole physical
    /// keyspaces. This helper compares raw prefix bytes and does not expose a
    /// partial keyspace identity.
    #[inline]
    pub fn is_one_or_multi_whole_keyspace_range(start: &[u8], end: &[u8]) -> bool {
        #[cfg(not(feature = "api-v3-only"))]
        {
            crate::api_v2::is_one_or_multi_whole_keyspace_range(start, end)
        }

        #[cfg(feature = "api-v3-only")]
        {
            Self::parse_v3_whole_keyspace_range_bounds(start, end)
                .map(|(start, end)| start < end)
                .unwrap_or(false)
        }
    }
}

#[cfg(not(feature = "api-v3-only"))]
impl ApiLayout for ActiveLayout {
    const PREFIX_LEN: usize = KEYSPACE_PREFIX_LEN;
    type KeyScratch = ();

    #[inline]
    fn check_request(ctx: &Context) -> Result<()> {
        if ctx.get_api_version() == ApiVersion::V3 {
            return Err(Error::Engine(Status::with_error(
                Code::InvalidArgument,
                "API V3 requests require an api-v3-only build".to_owned(),
            )));
        }
        Self::identity_from_context(ctx).map(|_| ())
    }

    #[inline]
    fn identity_from_context(ctx: &Context) -> Result<KeyspaceIdentity> {
        KeyspaceIdentity::from_keyspace_id(ctx.get_keyspace_id())
    }

    #[inline]
    fn encode_prefix(mode: u8, identity: KeyspaceIdentity) -> Vec<u8> {
        let mut buf = Vec::with_capacity(Self::PREFIX_LEN);
        buf.push(mode);
        buf.extend_from_slice(&identity.keyspace_id().get().to_be_bytes()[1..4]);
        buf
    }

    #[inline]
    fn keyspace_prefix_len(identity: KeyspaceIdentity) -> usize {
        if !identity.keyspace_id().is_default() {
            KEYSPACE_PREFIX_LEN
        } else {
            0
        }
    }

    #[inline]
    fn keyspace_start_key(identity: KeyspaceIdentity) -> Vec<u8> {
        ApiV2::get_keyspace_prefix_by_id(identity.keyspace_id().get())
    }

    #[inline]
    fn keyspace_end_key(identity: KeyspaceIdentity) -> Vec<u8> {
        ApiV2::get_keyspace_end_by_id(identity.keyspace_id().get())
    }

    #[inline]
    fn parse_keyspace_identity(key: &[u8]) -> Option<KeyspaceIdentity> {
        ApiV2::get_u32_keyspace_id_by_key(key)
            .and_then(|id| KeyspaceIdentity::from_keyspace_id(id).ok())
    }

    #[inline]
    fn get_keyspace_prefix(key: &[u8]) -> Option<&[u8]> {
        ApiV2::get_keyspace_prefix(key)
    }

    #[inline]
    fn get_keyspace_table_id(key: &[u8]) -> Option<(KeyspaceIdentity, i64)> {
        let (keyspace_id, table_id) = ApiV2::get_keyspace_table_id(key)?;
        Some((
            KeyspaceIdentity::from_keyspace_id(keyspace_id).ok()?,
            table_id,
        ))
    }

    #[inline]
    fn with_physical_key<R>(
        _mode: u8,
        _identity: KeyspaceIdentity,
        rpc_key: &[u8],
        _scratch: &mut Self::KeyScratch,
        f: impl FnOnce(&[u8]) -> R,
    ) -> R {
        f(rpc_key)
    }
}

#[cfg(feature = "api-v3-only")]
impl ApiLayout for ActiveLayout {
    const PREFIX_LEN: usize = KEYSPACE_PREFIX_LEN;
    type KeyScratch = Vec<u8>;

    #[inline]
    fn check_request(ctx: &Context) -> Result<()> {
        if ctx.get_api_version() != ApiVersion::V3 {
            return Err(Error::Engine(Status::with_error(
                Code::InvalidArgument,
                format!(
                    "API V3-only server rejects request with api_version {:?}",
                    ctx.get_api_version()
                ),
            )));
        }
        Self::identity_from_context(ctx).map(|_| ())
    }

    #[inline]
    fn identity_from_context(ctx: &Context) -> Result<KeyspaceIdentity> {
        if !ctx.has_keyspace_identity() {
            return Err(Error::Engine(Status::with_error(
                Code::InvalidArgument,
                "missing V3 keyspace identity".to_owned(),
            )));
        }
        let identity = ctx.get_keyspace_identity();
        let namespace_id = identity.get_namespace_id();
        if namespace_id == 0 {
            return Err(Error::Engine(Status::with_error(
                Code::InvalidArgument,
                "V3 keyspace identity namespace_id must be non-zero".to_owned(),
            )));
        }
        let keyspace_id = KeyspaceId::new(identity.get_keyspace_id())?;
        if keyspace_id.is_default() {
            return Err(Error::Engine(Status::with_error(
                Code::InvalidArgument,
                "V3 keyspace identity keyspace_id must be non-zero".to_owned(),
            )));
        }
        Ok(KeyspaceIdentity::new(
            NamespaceId::new(namespace_id),
            keyspace_id,
        ))
    }

    #[inline]
    fn encode_prefix(mode: u8, identity: KeyspaceIdentity) -> Vec<u8> {
        let mut buf = Vec::with_capacity(Self::PREFIX_LEN);
        buf.push(mode);
        buf.extend_from_slice(&identity.keyspace_id().get().to_be_bytes()[1..4]);
        buf
    }

    #[inline]
    fn keyspace_prefix_len(_identity: KeyspaceIdentity) -> usize {
        Self::PREFIX_LEN
    }

    #[inline]
    fn keyspace_start_key(identity: KeyspaceIdentity) -> Vec<u8> {
        Self::encode_prefix(TXN_KEY_PREFIX, identity)
    }

    #[inline]
    fn keyspace_end_key(identity: KeyspaceIdentity) -> Vec<u8> {
        // Prefix is `[mode(1) | keyspace(3)]` (Big Endian). A u32 add rolls
        // over from keyspace -> mode, matching the current keyspace-boundary
        // region layout.
        let start = u32::from_be_bytes(
            Self::encode_prefix(TXN_KEY_PREFIX, identity)
                .try_into()
                .expect("encode_prefix always returns PREFIX_LEN bytes"),
        );
        start.wrapping_add(1).to_be_bytes().to_vec()
    }

    #[inline]
    fn parse_keyspace_identity(key: &[u8]) -> Option<KeyspaceIdentity> {
        if key.len() < Self::PREFIX_LEN || key[0] != TXN_KEY_PREFIX {
            return None;
        }
        let namespace_id = DEFAULT_NAMESPACE_ID;
        let keyspace_id = KeyspaceId::new(u32::from_be_bytes([0, key[1], key[2], key[3]])).ok()?;
        Some(KeyspaceIdentity::new(namespace_id, keyspace_id))
    }

    #[inline]
    fn get_keyspace_prefix(key: &[u8]) -> Option<&[u8]> {
        (key.len() >= Self::PREFIX_LEN && key[0] == TXN_KEY_PREFIX)
            .then(|| &key[0..Self::PREFIX_LEN])
    }

    #[inline]
    fn get_keyspace_table_id(key: &[u8]) -> Option<(KeyspaceIdentity, i64)> {
        let identity = Self::parse_keyspace_identity(key)?;
        let mut buf = &key[Self::PREFIX_LEN..];
        if buf.is_empty() || buf[0] != b't' {
            return None;
        }
        buf = &buf[1..];
        let table_id = buf.read_i64().ok()?;
        Some((identity, table_id))
    }

    #[inline]
    fn with_physical_key<R>(
        mode: u8,
        identity: KeyspaceIdentity,
        user_key: &[u8],
        scratch: &mut Self::KeyScratch,
        f: impl FnOnce(&[u8]) -> R,
    ) -> R {
        let prefix = Self::encode_prefix(mode, identity);
        if user_key.starts_with(&prefix) {
            return f(user_key);
        }
        scratch.clear();
        scratch.reserve(Self::PREFIX_LEN + user_key.len());
        scratch.extend_from_slice(&prefix);
        scratch.extend_from_slice(user_key);
        f(scratch.as_slice())
    }
}

#[cfg(test)]
mod tests {
    use kvproto::kvrpcpb::Context;
    #[cfg(feature = "api-v3-only")]
    use tikv_util::codec::number::NumberEncoder;

    use super::*;
    #[cfg(not(feature = "api-v3-only"))]
    use crate::api_v2::KEYSPACE_PREFIX_LEN;
    use crate::api_v2::TXN_KEY_PREFIX;

    #[test]
    fn test_keyspace_identity_validation_and_ordering() {
        assert_eq!(DEFAULT_NAMESPACE_ID.get(), 0);
        assert_eq!(KeyspaceId::new(0x00ff_ffff).unwrap().get(), 0x00ff_ffff);
        KeyspaceId::new(0x0100_0000).unwrap_err();

        let ns_1_ks_7 = KeyspaceIdentity::new(NamespaceId::new(1), KeyspaceId::new(7).unwrap());
        let ns_2_ks_7 = KeyspaceIdentity::new(NamespaceId::new(2), KeyspaceId::new(7).unwrap());
        let ns_1_ks_8 = KeyspaceIdentity::new(NamespaceId::new(1), KeyspaceId::new(8).unwrap());

        assert_ne!(ns_1_ks_7, ns_2_ks_7);
        assert_ne!(ns_1_ks_7, ns_1_ks_8);
        assert!(ns_1_ks_7 < ns_1_ks_8);
        assert!(ns_1_ks_8 < ns_2_ks_7);
    }

    #[cfg(not(feature = "api-v3-only"))]
    #[test]
    fn test_default_layout_uses_default_namespace_identity() {
        let mut ctx = Context::default();
        ctx.set_keyspace_id(0x12_3456);

        let identity = ActiveLayout::identity_from_context(&ctx).unwrap();

        assert_eq!(identity.namespace_id(), DEFAULT_NAMESPACE_ID);
        assert_eq!(identity.keyspace_id().get(), 0x12_3456);
    }

    #[cfg(not(feature = "api-v3-only"))]
    #[test]
    fn test_default_layout_keeps_v2_prefix_bytes() {
        let default_identity = KeyspaceIdentity::from_keyspace_id(0).unwrap();
        let non_default_identity = KeyspaceIdentity::from_keyspace_id(0x12_3456).unwrap();

        assert_eq!(
            ActiveLayout::encode_prefix(TXN_KEY_PREFIX, non_default_identity),
            vec![TXN_KEY_PREFIX, 0x12, 0x34, 0x56]
        );
        assert_eq!(ActiveLayout::keyspace_prefix_len(default_identity), 0);
        assert_eq!(
            ActiveLayout::keyspace_prefix_len(non_default_identity),
            KEYSPACE_PREFIX_LEN
        );
        assert_eq!(
            ActiveLayout::parse_keyspace_identity(&[TXN_KEY_PREFIX, 0x12, 0x34, 0x56]).unwrap(),
            non_default_identity
        );
    }

    #[cfg(not(feature = "api-v3-only"))]
    #[test]
    fn test_default_layout_keeps_whole_keyspace_range_behavior() {
        let default_identity = KeyspaceIdentity::from_keyspace_id(0).unwrap();
        let non_default_identity = KeyspaceIdentity::from_keyspace_id(1).unwrap();

        assert_eq!(
            ActiveLayout::keyspace_range(default_identity),
            (vec![], vec![TXN_KEY_PREFIX, 0, 0, 0])
        );
        assert_eq!(
            ActiveLayout::keyspace_range(non_default_identity),
            (vec![TXN_KEY_PREFIX, 0, 0, 1], vec![TXN_KEY_PREFIX, 0, 0, 2])
        );
        assert!(!ActiveLayout::is_whole_keyspace_range(
            &ActiveLayout::keyspace_start_key(default_identity),
            &ActiveLayout::keyspace_end_key(default_identity)
        ));
        assert!(ActiveLayout::is_whole_keyspace_range(
            &ActiveLayout::keyspace_start_key(non_default_identity),
            &ActiveLayout::keyspace_end_key(non_default_identity)
        ));
    }

    #[cfg(not(feature = "api-v3-only"))]
    #[test]
    fn test_default_layout_rejects_v3_requests() {
        let mut ctx = Context::default();
        ctx.set_api_version(ApiVersion::V3);

        assert!(ActiveLayout::check_request(&ctx).is_err());
    }

    #[cfg(feature = "api-v3-only")]
    fn v3_context(namespace_id: u32, keyspace_id: u32) -> Context {
        let mut identity = kvproto::apipb::KeyspaceIdentity::default();
        identity.set_namespace_id(namespace_id);
        identity.set_keyspace_id(keyspace_id);

        let mut ctx = Context::default();
        ctx.set_api_version(ApiVersion::V3);
        ctx.set_keyspace_identity(identity);
        ctx
    }

    #[cfg(feature = "api-v3-only")]
    #[test]
    fn test_v3_layout_reads_identity_from_context_and_rejects_invalid_requests() {
        let ctx = v3_context(7, 42);
        let identity = ActiveLayout::identity_from_context(&ctx).unwrap();
        assert_eq!(identity.namespace_id().get(), 7);
        assert_eq!(identity.keyspace_id().get(), 42);
        ActiveLayout::check_request(&ctx).unwrap();

        let mut wrong_api_version = ctx.clone();
        wrong_api_version.set_api_version(ApiVersion::V2);
        assert!(ActiveLayout::check_request(&wrong_api_version).is_err());

        let mut missing_identity = Context::default();
        missing_identity.set_api_version(ApiVersion::V3);
        assert!(ActiveLayout::identity_from_context(&missing_identity).is_err());
        assert!(ActiveLayout::check_request(&missing_identity).is_err());

        assert!(ActiveLayout::identity_from_context(&v3_context(0, 42)).is_err());
        assert!(ActiveLayout::identity_from_context(&v3_context(7, 0)).is_err());
        assert!(ActiveLayout::identity_from_context(&v3_context(7, 0x0100_0000)).is_err());
    }

    #[cfg(feature = "api-v3-only")]
    #[test]
    fn test_v3_txn_range_uses_four_byte_physical_boundaries() {
        for (id, end) in [
            (7, vec![TXN_KEY_PREFIX, 0, 0, 8]),
            (0x00ff_ffff, vec![TXN_KEY_PREFIX + 1, 0, 0, 0]),
        ] {
            let identity =
                KeyspaceIdentity::new(NamespaceId::new(42), KeyspaceId::new(id).unwrap());
            let (start, actual_end) = ActiveLayout::txn_keyspace_range(identity);
            assert_eq!(
                start,
                vec![TXN_KEY_PREFIX, (id >> 16) as u8, (id >> 8) as u8, id as u8]
            );
            assert_eq!(actual_end, end);
        }
    }

    #[cfg(feature = "api-v3-only")]
    #[test]
    fn test_v3_layout_encodes_global_keyspace_boundary_prefix() {
        let identity = KeyspaceIdentity::new(
            NamespaceId::new(0x0102_0304),
            KeyspaceId::new(0x05_0607).unwrap(),
        );
        let prefix = ActiveLayout::encode_prefix(TXN_KEY_PREFIX, identity);

        assert_eq!(prefix, vec![TXN_KEY_PREFIX, 0x05, 0x06, 0x07]);

        let mut key = prefix.clone();
        key.extend_from_slice(b"user");
        assert_eq!(
            ActiveLayout::parse_keyspace_identity(&key),
            Some(KeyspaceIdentity::new(
                DEFAULT_NAMESPACE_ID,
                identity.keyspace_id()
            ))
        );
    }

    #[cfg(feature = "api-v3-only")]
    #[test]
    fn test_v3_layout_table_id_and_physical_key_rewrite_use_global_keyspace_boundary() {
        let identity = KeyspaceIdentity::new(
            NamespaceId::new(0x0102_0304),
            KeyspaceId::new(0x05_0607).unwrap(),
        );
        let mut key = ActiveLayout::encode_prefix(TXN_KEY_PREFIX, identity);
        key.push(b't');
        key.encode_i64(42).unwrap();

        assert_eq!(
            ActiveLayout::get_keyspace_table_id(&key),
            Some((
                KeyspaceIdentity::new(DEFAULT_NAMESPACE_ID, identity.keyspace_id()),
                42
            ))
        );

        let mut scratch = <ActiveLayout as ApiLayout>::KeyScratch::default();
        ActiveLayout::with_physical_key(TXN_KEY_PREFIX, identity, b"user", &mut scratch, |key| {
            assert_eq!(
                key,
                [TXN_KEY_PREFIX, 0x05, 0x06, 0x07, b'u', b's', b'e', b'r']
            );
        });

        ActiveLayout::with_physical_key(
            TXN_KEY_PREFIX,
            identity,
            &key,
            &mut scratch,
            |rewritten| {
                assert_eq!(rewritten, key.as_slice());
            },
        );
    }

    #[cfg(feature = "api-v3-only")]
    #[test]
    fn test_v3_layout_whole_range_and_same_keyspace_use_global_keyspace_boundary() {
        let ns_1_ks_42 = KeyspaceIdentity::new(NamespaceId::new(1), KeyspaceId::new(42).unwrap());
        let ns_2_ks_42 = KeyspaceIdentity::new(NamespaceId::new(2), KeyspaceId::new(42).unwrap());

        let ns_1_start = ActiveLayout::keyspace_start_key(ns_1_ks_42);
        let ns_1_end = ActiveLayout::keyspace_end_key(ns_1_ks_42);
        let ns_2_start = ActiveLayout::keyspace_start_key(ns_2_ks_42);

        assert!(ActiveLayout::is_whole_keyspace_range(
            &ns_1_start,
            &ns_1_end
        ));
        assert!(ActiveLayout::is_one_or_multi_whole_keyspace_range(
            &ns_1_start,
            &ns_1_end
        ));
        assert!(ActiveLayout::is_belongs_to_same_keyspace(
            &ns_1_start,
            &ns_2_start
        ));

        let last_identity = KeyspaceIdentity::new(
            NamespaceId::new(u32::MAX),
            KeyspaceId::new(0x00ff_ffff).unwrap(),
        );
        assert_eq!(
            ActiveLayout::keyspace_end_key(last_identity),
            vec![TXN_KEY_PREFIX + 1, 0, 0, 0]
        );
        assert!(ActiveLayout::is_whole_keyspace_range(
            &ActiveLayout::keyspace_start_key(last_identity),
            &ActiveLayout::keyspace_end_key(last_identity)
        ));
    }
}
