// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use kvproto::kvrpcpb::Context;
use txn_types::Key;

use crate::{
    ApiLayout, KeyspaceIdentity,
    api_v2::{RAW_KEY_PREFIX, TXN_KEY_PREFIX},
};

/// A helper to convert RPC key bytes into physical key bytes according to the
/// active `ApiLayout` implementation.
///
/// The rewriter holds scratch buffers so V3-style prefixing can be amortized
/// without allocating on every call. In the default (API V2) build the scratch
/// type is `()`, so the whole struct becomes a ZST and calls are optimized to
/// simple pass-through.
///
/// Callers that cannot propagate errors from the methods below must validate
/// request contexts with `ApiLayout::check_request` before constructing
/// commands that rewrite keys.
pub struct KeyRewriter<L: ApiLayout> {
    a: L::KeyScratch,
    b: L::KeyScratch,
}

impl<L: ApiLayout> Default for KeyRewriter<L> {
    #[inline]
    fn default() -> Self {
        Self {
            a: Default::default(),
            b: Default::default(),
        }
    }
}

impl<L: ApiLayout> KeyRewriter<L> {
    #[inline]
    fn identity_from_checked_context(ctx: &Context) -> KeyspaceIdentity {
        L::identity_from_context(ctx)
            .expect("keyspace identity validated by ActiveLayout::check_request")
    }

    #[cfg(feature = "api-v3-only")]
    #[inline]
    fn encode_key_with_identity(
        &mut self,
        mode: u8,
        identity: KeyspaceIdentity,
        rpc_key: &[u8],
    ) -> Key {
        L::with_physical_key(mode, identity, rpc_key, &mut self.a, Key::from_raw)
    }

    #[cfg(feature = "api-v3-only")]
    #[inline]
    fn keyspace_bound_key(identity: KeyspaceIdentity, is_start: bool) -> Key {
        let bound = if is_start {
            L::keyspace_start_key(identity)
        } else {
            L::keyspace_end_key(identity)
        };
        Key::from_raw(&bound)
    }

    #[inline]
    pub fn with_physical_key<R>(
        &mut self,
        mode: u8,
        ctx: &Context,
        rpc_key: &[u8],
        f: impl FnOnce(&[u8]) -> R,
    ) -> R {
        let identity = Self::identity_from_checked_context(ctx);
        L::with_physical_key(mode, identity, rpc_key, &mut self.a, f)
    }

    #[inline]
    pub fn with_physical_range<R>(
        &mut self,
        mode: u8,
        ctx: &Context,
        start_rpc: &[u8],
        end_rpc: &[u8],
        f: impl FnOnce(&[u8], &[u8]) -> R,
    ) -> R {
        let identity = Self::identity_from_checked_context(ctx);
        let a = &mut self.a;
        let b = &mut self.b;
        L::with_physical_key(mode, identity, start_rpc, a, |start| {
            L::with_physical_key(mode, identity, end_rpc, b, |end| f(start, end))
        })
    }

    #[inline]
    pub fn physical_key_bytes(&mut self, mode: u8, ctx: &Context, rpc_key: &[u8]) -> Vec<u8> {
        self.with_physical_key(mode, ctx, rpc_key, <[u8]>::to_vec)
    }

    #[inline]
    pub fn encode_key(&mut self, mode: u8, ctx: &Context, rpc_key: &[u8]) -> Key {
        self.with_physical_key(mode, ctx, rpc_key, Key::from_raw)
    }

    #[inline]
    pub fn encode_key_maybe_unbounded(
        &mut self,
        mode: u8,
        ctx: &Context,
        rpc_key: &[u8],
    ) -> Option<Key> {
        (!rpc_key.is_empty()).then(|| self.encode_key(mode, ctx, rpc_key))
    }

    #[inline]
    pub fn with_txn_key<R>(
        &mut self,
        ctx: &Context,
        rpc_key: &[u8],
        f: impl FnOnce(&[u8]) -> R,
    ) -> R {
        self.with_physical_key(TXN_KEY_PREFIX, ctx, rpc_key, f)
    }

    #[inline]
    pub fn with_txn_range<R>(
        &mut self,
        ctx: &Context,
        start_rpc: &[u8],
        end_rpc: &[u8],
        f: impl FnOnce(&[u8], &[u8]) -> R,
    ) -> R {
        self.with_physical_range(TXN_KEY_PREFIX, ctx, start_rpc, end_rpc, f)
    }

    #[inline]
    pub fn encode_txn_key(&mut self, ctx: &Context, rpc_key: &[u8]) -> Key {
        self.encode_key(TXN_KEY_PREFIX, ctx, rpc_key)
    }

    #[inline]
    pub fn encode_txn_key_maybe_unbounded(&mut self, ctx: &Context, rpc_key: &[u8]) -> Option<Key> {
        self.encode_key_maybe_unbounded(TXN_KEY_PREFIX, ctx, rpc_key)
    }

    /// Encodes a TxnKV range lower bound.
    ///
    /// In V3, an empty RPC bound is scoped to the start of the request
    /// keyspace. In V2-compatible builds this preserves the previous empty-key
    /// behavior.
    #[inline]
    pub fn encode_txn_range_start_key(&mut self, ctx: &Context, rpc_key: &[u8]) -> Key {
        #[cfg(feature = "api-v3-only")]
        if rpc_key.is_empty() {
            let identity = Self::identity_from_checked_context(ctx);
            return Self::keyspace_bound_key(identity, true);
        }

        self.encode_txn_key(ctx, rpc_key)
    }

    /// Encodes an optional TxnKV range lower bound.
    ///
    /// In V3, an empty RPC bound is returned as the start of the request
    /// keyspace instead of `None` so lower storage layers never see a global
    /// unbounded range.
    #[inline]
    pub fn encode_txn_range_start_key_maybe_unbounded(
        &mut self,
        ctx: &Context,
        rpc_key: &[u8],
    ) -> Option<Key> {
        #[cfg(feature = "api-v3-only")]
        if rpc_key.is_empty() {
            let identity = Self::identity_from_checked_context(ctx);
            return Some(Self::keyspace_bound_key(identity, true));
        }

        self.encode_txn_key_maybe_unbounded(ctx, rpc_key)
    }

    /// Encodes a TxnKV range upper bound.
    ///
    /// In V3, an empty RPC bound is scoped to the exclusive end of the request
    /// keyspace. In V2-compatible builds this preserves the previous empty-key
    /// behavior.
    #[inline]
    pub fn encode_txn_range_end_key(&mut self, ctx: &Context, rpc_key: &[u8]) -> Key {
        #[cfg(feature = "api-v3-only")]
        if rpc_key.is_empty() {
            let identity = Self::identity_from_checked_context(ctx);
            return Self::keyspace_bound_key(identity, false);
        }

        self.encode_txn_key(ctx, rpc_key)
    }

    /// Encodes an optional TxnKV range upper bound.
    ///
    /// In V3, an empty RPC bound is returned as the exclusive end of the
    /// request keyspace instead of `None` so lower storage layers never see a
    /// global unbounded range.
    #[inline]
    pub fn encode_txn_range_end_key_maybe_unbounded(
        &mut self,
        ctx: &Context,
        rpc_key: &[u8],
    ) -> Option<Key> {
        #[cfg(feature = "api-v3-only")]
        if rpc_key.is_empty() {
            let identity = Self::identity_from_checked_context(ctx);
            return Some(Self::keyspace_bound_key(identity, false));
        }

        self.encode_txn_key_maybe_unbounded(ctx, rpc_key)
    }

    /// Encodes scan bounds for `Storage::scan`.
    ///
    /// `Storage::scan` swaps bounds internally for reverse scans, so V3 maps an
    /// empty reverse start to the keyspace end and an empty reverse end to the
    /// keyspace start before handing the range to storage.
    #[inline]
    pub fn encode_txn_scan_range(
        &mut self,
        ctx: &Context,
        start_rpc: &[u8],
        end_rpc: &[u8],
        _reverse: bool,
    ) -> (Key, Option<Key>) {
        #[cfg(feature = "api-v3-only")]
        {
            let identity = Self::identity_from_checked_context(ctx);
            let start_key = if start_rpc.is_empty() {
                Self::keyspace_bound_key(identity, !_reverse)
            } else {
                self.encode_key_with_identity(TXN_KEY_PREFIX, identity, start_rpc)
            };
            let end_key = if end_rpc.is_empty() {
                Some(Self::keyspace_bound_key(identity, _reverse))
            } else {
                Some(self.encode_key_with_identity(TXN_KEY_PREFIX, identity, end_rpc))
            };
            return (start_key, end_key);
        }

        #[cfg(not(feature = "api-v3-only"))]
        {
            (
                self.encode_txn_key(ctx, start_rpc),
                self.encode_txn_key_maybe_unbounded(ctx, end_rpc),
            )
        }
    }

    #[inline]
    pub fn physical_txn_key_bytes(&mut self, ctx: &Context, rpc_key: &[u8]) -> Vec<u8> {
        self.physical_key_bytes(TXN_KEY_PREFIX, ctx, rpc_key)
    }

    #[inline]
    pub fn with_raw_key<R>(
        &mut self,
        ctx: &Context,
        rpc_key: &[u8],
        f: impl FnOnce(&[u8]) -> R,
    ) -> R {
        self.with_physical_key(RAW_KEY_PREFIX, ctx, rpc_key, f)
    }

    #[inline]
    pub fn encode_raw_key(&mut self, ctx: &Context, rpc_key: &[u8]) -> Key {
        self.encode_key(RAW_KEY_PREFIX, ctx, rpc_key)
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "api-v3-only")]
    use kvproto::kvrpcpb::ApiVersion;
    use kvproto::kvrpcpb::Context;

    use super::*;
    use crate::ActiveLayout;
    #[cfg(feature = "api-v3-only")]
    use crate::KeyspaceIdentity;

    #[cfg(not(feature = "api-v3-only"))]
    #[test]
    fn test_default_scan_range_preserves_unbounded_end() {
        let ctx = Context::default();
        let mut rewriter = KeyRewriter::<ActiveLayout>::default();

        let (start_key, end_key) = rewriter.encode_txn_scan_range(&ctx, b"", b"", false);

        assert_eq!(start_key.as_encoded(), Key::from_raw(b"").as_encoded());
        assert!(end_key.is_none());
    }

    #[cfg(feature = "api-v3-only")]
    #[test]
    fn test_v3_scan_range_scopes_empty_bounds_to_context_keyspace() {
        let mut pb_identity = kvproto::apipb::KeyspaceIdentity::default();
        pb_identity.set_namespace_id(1);
        pb_identity.set_keyspace_id(7);
        let mut ctx = Context::default();
        ctx.set_api_version(ApiVersion::V3);
        ctx.set_keyspace_identity(pb_identity);
        let identity = KeyspaceIdentity::new(
            crate::NamespaceId::new(1),
            crate::KeyspaceId::new(7).unwrap(),
        );
        let mut rewriter = KeyRewriter::<ActiveLayout>::default();

        let (start_key, end_key) = rewriter.encode_txn_scan_range(&ctx, b"", b"", false);
        assert_eq!(
            start_key.as_encoded(),
            Key::from_raw(&ActiveLayout::keyspace_start_key(identity)).as_encoded()
        );
        assert_eq!(
            end_key.unwrap().as_encoded(),
            Key::from_raw(&ActiveLayout::keyspace_end_key(identity)).as_encoded()
        );

        let (start_key, end_key) = rewriter.encode_txn_scan_range(&ctx, b"", b"", true);
        assert_eq!(
            start_key.as_encoded(),
            Key::from_raw(&ActiveLayout::keyspace_end_key(identity)).as_encoded()
        );
        assert_eq!(
            end_key.unwrap().as_encoded(),
            Key::from_raw(&ActiveLayout::keyspace_start_key(identity)).as_encoded()
        );
    }
}
