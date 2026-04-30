// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use super::*;

impl KvFormat for ApiV3 {
    const TAG: ApiVersion = ApiVersion::V3;
    #[cfg(any(test, feature = "testexport"))]
    const CLIENT_TAG: ApiVersion = ApiVersion::V3;
    const IS_TTL_ENABLED: bool = true;

    #[inline]
    fn parse_key_mode(_: &[u8]) -> KeyMode {
        KeyMode::Unknown
    }

    #[inline]
    fn parse_range_mode(_: (Option<&[u8]>, Option<&[u8]>)) -> KeyMode {
        KeyMode::Unknown
    }
}
