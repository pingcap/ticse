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

/// Returns a size as usize for buffer calculations, rejecting arithmetic
/// overflow (`None`) and values above u32::MAX.
pub(super) fn checked_u32_size(value: Option<usize>) -> Result<usize> {
    value
        .filter(|&v| v <= u32::MAX as usize)
        .ok_or(Error::FormatLimitExceeded)
}

/// Returns the sum as usize, rejecting arithmetic overflow and values above
/// u32::MAX.
pub(super) fn checked_u32_sum(values: &[usize]) -> Result<usize> {
    checked_u32_size(values.iter().try_fold(0usize, |n, &v| n.checked_add(v)))
}

/// Returns the product as usize, rejecting arithmetic overflow and values above
/// u32::MAX.
pub(super) fn checked_u32_product(count: usize, width: usize) -> Result<usize> {
    checked_u32_size(count.checked_mul(width))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_checked_u32_arithmetic_boundaries() {
        let max = u32::MAX as usize;
        assert_eq!(checked_u32_sum(&[max - 1, 1]).unwrap(), max);
        checked_u32_sum(&[max, 1]).unwrap_err();
        checked_u32_sum(&[usize::MAX, 1]).unwrap_err();
        assert_eq!(checked_u32_product(max / 4, 4).unwrap(), max - 3);
        checked_u32_product(max / 4 + 1, 4).unwrap_err();
        checked_u32_product(usize::MAX, 12).unwrap_err();
    }
}
