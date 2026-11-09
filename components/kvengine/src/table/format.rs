// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::{Error, Result};

/// Checks arithmetic and the u32 lengths/offsets shared by upload file formats.
pub(super) fn size(value: Option<usize>) -> Result<usize> {
    value
        .filter(|&v| v <= u32::MAX as usize)
        .ok_or(Error::FormatLimitExceeded)
}

pub(super) fn sum(values: &[usize]) -> Result<usize> {
    size(values.iter().try_fold(0usize, |n, &v| n.checked_add(v)))
}

pub(super) fn product(count: usize, width: usize) -> Result<usize> {
    size(count.checked_mul(width))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_size_boundaries() {
        let max = u32::MAX as usize;
        assert_eq!(sum(&[max - 1, 1]).unwrap(), max);
        sum(&[max, 1]).unwrap_err();
        sum(&[usize::MAX, 1]).unwrap_err();
        assert_eq!(product(max / 4, 4).unwrap(), max - 3);
        product(max / 4 + 1, 4).unwrap_err();
        product(usize::MAX, 12).unwrap_err();
    }
}
