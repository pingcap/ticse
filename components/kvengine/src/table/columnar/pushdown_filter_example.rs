// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

//! Example usage of the pushdown filter system
//!
//! This module demonstrates how to use the new pushdown filtering capabilities
//! to filter data at the block level and generate bitmaps for valid rows.

use cloud_encryption::EncryptionKey;

use crate::table::{
    columnar::{
        filter::{BlockBitmap, FilterOperator, TableScanCtx},
        reader::{ColumnarReader, ColumnarTableReader},
        Block, ColumnarFile,
    },
    schema_file::Schema,
};

/// Example function showing how to use pushdown filters with
/// ColumnarTableReader
pub async fn example_pushdown_filter_usage(
    columnar_file: &ColumnarFile,
    schema: Schema,
    table_scan_ctx: &TableScanCtx,
    encryption_key: Option<EncryptionKey>,
) -> crate::table::Result<()> {
    // Step 1: Create the filter operator from table scan context
    let filter_operator = table_scan_ctx.to_filter_operator();

    // Step 2: Create a pushdown filter (could be same as pack filter or different)
    let pushdown_filter = table_scan_ctx.to_pushed_down_filter_operator();

    // Step 3: Create the reader with both pack-level and block-level filters
    let mut reader = ColumnarTableReader::new_with_pushdown_filter(
        columnar_file,
        schema,
        Some(filter_operator),         // Pack-level filter for rough filtering
        Some(pushdown_filter.clone()), // Block-level pushdown filter
        encryption_key,
    );

    // Step 4: Read data with pushdown filtering
    let mut block = Block::new(reader.schema());
    let limit = 1024; // Read up to 1024 rows at a time

    loop {
        // Read with pushdown filter applied
        let (rows_read, bitmap) = reader
            .read_with_filter(&mut block, limit, &pushdown_filter)
            .await?;

        if rows_read == 0 {
            break; // No more data
        }

        println!(
            "Read {} rows, {} are valid after filtering",
            rows_read,
            bitmap.valid_count()
        );

        // Option 1: Use the bitmap to selectively process rows
        for row_idx in 0..rows_read {
            if bitmap.is_valid(row_idx) {
                // Process this valid row
                process_valid_row(&block, row_idx);
            }
        }

        // Option 2: Filter the block in place to remove invalid rows
        // This is more memory efficient but modifies the original block
        block.filter_in_place(&bitmap);
        println!(
            "After filtering in place, block has {} rows",
            block.length()
        );

        // Option 3: Create a new filtered block (preserves original)
        let filtered_block = block.apply_filter(&bitmap);
        println!("Filtered block has {} rows", filtered_block.length());

        // Reset block for next iteration
        block.reset();
    }

    Ok(())
}

/// Example function showing how to manually create and use block bitmaps
pub fn example_bitmap_operations(block: &Block, schema: &Schema) {
    // Create a filter operator manually (example: age > 18)
    let filter = create_example_filter();

    // Apply the filter to get a bitmap
    let bitmap = filter.filter_block(block, schema);

    println!("Block bitmap statistics:");
    println!("  Total rows: {}", bitmap.row_count());
    println!("  Valid rows: {}", bitmap.valid_count());
    println!(
        "  Invalid rows: {}",
        bitmap.row_count() - bitmap.valid_count()
    );
    println!("  All valid: {}", bitmap.all_valid());
    println!("  All invalid: {}", bitmap.all_invalid());

    // Combine multiple bitmaps
    let filter2 = create_another_example_filter();
    let bitmap2 = filter2.filter_block(block, schema);

    // AND operation (both conditions must be true)
    let mut combined_and = bitmap.clone();
    combined_and.and(&bitmap2);
    println!(
        "Combined AND bitmap has {} valid rows",
        combined_and.valid_count()
    );

    // OR operation (either condition can be true)
    let mut combined_or = bitmap.clone();
    combined_or.or(&bitmap2);
    println!(
        "Combined OR bitmap has {} valid rows",
        combined_or.valid_count()
    );

    // NOT operation (invert the bitmap)
    let mut inverted = bitmap.clone();
    inverted.not();
    println!("Inverted bitmap has {} valid rows", inverted.valid_count());

    // Demonstrate bitmap merging (appending)
    let mut small_bitmap1 = BlockBitmap::new_all_invalid(5);
    small_bitmap1.set_valid(1, true);
    small_bitmap1.set_valid(3, true);

    let mut small_bitmap2 = BlockBitmap::new_all_invalid(5);
    small_bitmap2.set_valid(0, true);
    small_bitmap2.set_valid(4, true);

    if small_bitmap1.merge(&small_bitmap2) {
        println!(
            "Merged bitmap has {} valid out of {} total rows",
            small_bitmap1.valid_count(),
            small_bitmap1.row_count()
        );
        println!("Valid positions: {:?}", {
            let mut positions = Vec::new();
            for i in 0..small_bitmap1.row_count() {
                if small_bitmap1.is_valid(i) {
                    positions.push(i);
                }
            }
            positions
        });
    }
}

/// Example of processing a valid row
fn process_valid_row(block: &Block, row_idx: usize) {
    // Access handle
    if let Some(handle) = block.handles.get_value(row_idx) {
        println!("Processing row {} with handle: {:?}", row_idx, handle);
    }

    // Access version
    let version = block.versions.get_version(row_idx);
    println!("  Version: {}", version);

    // Access column values
    for (col_idx, column) in block.columns.iter().enumerate() {
        if let Some(value) = column.get_value(row_idx) {
            println!("  Column {}: {:?}", col_idx, value);
        } else {
            println!("  Column {}: NULL", col_idx);
        }
    }
}

/// Create an example filter for demonstration
fn create_example_filter() -> FilterOperator {
    // This would typically be created from a SQL WHERE clause
    // For now, return a default filter that accepts all rows
    FilterOperator::default()
}

/// Create another example filter for demonstration
fn create_another_example_filter() -> FilterOperator {
    // Another example filter
    FilterOperator::default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table::columnar::filter::BlockBitmap;

    #[test]
    fn test_block_bitmap_operations() {
        // Test bitmap creation
        let mut bitmap1 = BlockBitmap::new_all_valid(10);
        assert_eq!(bitmap1.valid_count(), 10);
        assert_eq!(bitmap1.row_count(), 10);
        assert!(bitmap1.all_valid());

        let bitmap2 = BlockBitmap::new_all_invalid(10);
        assert_eq!(bitmap2.valid_count(), 0);
        assert_eq!(bitmap2.row_count(), 10);
        assert!(bitmap2.all_invalid());

        // Test setting individual bits
        let mut bitmap3 = BlockBitmap::new();
        bitmap3.set_valid(0, true);
        bitmap3.set_valid(1, false);
        bitmap3.set_valid(2, true);

        assert_eq!(bitmap3.valid_count(), 2);
        assert_eq!(bitmap3.row_count(), 3);
        assert!(bitmap3.is_valid(0));
        assert!(!bitmap3.is_valid(1));
        assert!(bitmap3.is_valid(2));

        // Test AND operation
        bitmap1.set_valid(5, false); // Make one row invalid
        let mut result = bitmap1.clone();
        result.and(&bitmap3);

        // Should only have rows that are valid in both bitmaps
        assert!(result.valid_count() <= bitmap1.valid_count().min(bitmap3.valid_count()));
    }

    #[test]
    fn test_bitmap_logical_operations() {
        let mut bitmap1 = BlockBitmap::new();
        bitmap1.set_valid(0, true);
        bitmap1.set_valid(1, false);
        bitmap1.set_valid(2, true);

        let mut bitmap2 = BlockBitmap::new();
        bitmap2.set_valid(0, false);
        bitmap2.set_valid(1, true);
        bitmap2.set_valid(2, true);

        // Test AND
        let mut and_result = bitmap1.clone();
        and_result.and(&bitmap2);
        assert!(!and_result.is_valid(0)); // true & false = false
        assert!(!and_result.is_valid(1)); // false & true = false
        assert!(and_result.is_valid(2)); // true & true = true
        assert_eq!(and_result.valid_count(), 1);

        // Test OR
        let mut or_result = bitmap1.clone();
        or_result.or(&bitmap2);
        assert!(or_result.is_valid(0)); // true | false = true
        assert!(or_result.is_valid(1)); // false | true = true
        assert!(or_result.is_valid(2)); // true | true = true
        assert_eq!(or_result.valid_count(), 3);

        // Test NOT
        let mut not_result = bitmap1.clone();
        not_result.not();
        assert!(!not_result.is_valid(0)); // !true = false
        assert!(not_result.is_valid(1)); // !false = true
        assert!(!not_result.is_valid(2)); // !true = false
        assert_eq!(not_result.valid_count(), 1);
    }

    #[test]
    fn test_bitmap_bit_packed_storage() {
        // Test that bit-packed storage works correctly across word boundaries
        let mut bitmap = BlockBitmap::new();

        // Set bits at various positions including across 64-bit word boundaries
        let test_positions = [0, 1, 63, 64, 65, 127, 128, 129, 200];

        for &pos in &test_positions {
            bitmap.set_valid(pos, true);
        }

        assert_eq!(bitmap.valid_count(), test_positions.len());
        assert_eq!(bitmap.row_count(), 201); // Should be max position + 1

        // Verify all set positions are valid
        for &pos in &test_positions {
            assert!(bitmap.is_valid(pos), "Position {} should be valid", pos);
        }

        // Verify some unset positions are invalid
        assert!(!bitmap.is_valid(2));
        assert!(!bitmap.is_valid(62));
        assert!(!bitmap.is_valid(66));
        assert!(!bitmap.is_valid(199));

        // Test clearing bits
        bitmap.set_valid(64, false);
        assert!(!bitmap.is_valid(64));
        assert_eq!(bitmap.valid_count(), test_positions.len() - 1);

        // Test NOT operation across word boundaries
        let original_count = bitmap.valid_count();
        bitmap.not();
        assert_eq!(bitmap.valid_count(), bitmap.row_count() - original_count);

        // Verify the previously set bits are now unset and vice versa
        for &pos in &test_positions {
            if pos == 64 {
                assert!(
                    bitmap.is_valid(pos),
                    "Position {} should now be valid after NOT",
                    pos
                );
            } else {
                assert!(
                    !bitmap.is_valid(pos),
                    "Position {} should now be invalid after NOT",
                    pos
                );
            }
        }
    }

    #[test]
    fn test_bitmap_large_size() {
        // Test with a large bitmap to ensure efficiency
        let large_size = 10000;
        let mut bitmap = BlockBitmap::new_all_invalid(large_size);

        assert_eq!(bitmap.row_count(), large_size);
        assert_eq!(bitmap.valid_count(), 0);
        assert!(bitmap.all_invalid());

        // Set every 100th bit
        for i in (0..large_size).step_by(100) {
            bitmap.set_valid(i, true);
        }

        let expected_valid = large_size / 100;
        assert_eq!(bitmap.valid_count(), expected_valid);

        // Verify the pattern
        for i in 0..large_size {
            if i % 100 == 0 {
                assert!(bitmap.is_valid(i), "Position {} should be valid", i);
            } else {
                assert!(!bitmap.is_valid(i), "Position {} should be invalid", i);
            }
        }

        // Test AND operation with another large bitmap
        let mut bitmap2 = BlockBitmap::new_all_invalid(large_size);
        for i in (50..large_size).step_by(200) {
            bitmap2.set_valid(i, true);
        }

        bitmap.and(&bitmap2);

        // After AND, only positions that are multiples of both 100 and 200 starting
        // from 50 should be valid But since we start from 0 for bitmap1 and 50
        // for bitmap2, there should be no overlap
        assert_eq!(bitmap.valid_count(), 0);
    }

    #[test]
    fn test_bitmap_merge_append() {
        // Test aligned merge (both bitmaps have lengths that are multiples of 64)
        let mut bitmap1 = BlockBitmap::new_all_invalid(64);
        bitmap1.set_valid(0, true);
        bitmap1.set_valid(63, true);

        let mut bitmap2 = BlockBitmap::new_all_invalid(64);
        bitmap2.set_valid(0, true);
        bitmap2.set_valid(32, true);

        assert!(bitmap1.merge(&bitmap2));
        assert_eq!(bitmap1.row_count(), 128);
        assert_eq!(bitmap1.valid_count(), 4);

        // Check original bits are preserved
        assert!(bitmap1.is_valid(0));
        assert!(bitmap1.is_valid(63));

        // Check appended bits are in correct positions
        assert!(bitmap1.is_valid(64)); // bitmap2's bit 0
        assert!(bitmap1.is_valid(96)); // bitmap2's bit 32

        // Test unaligned merge
        let mut bitmap3 = BlockBitmap::new_all_invalid(10);
        bitmap3.set_valid(5, true);

        let mut bitmap4 = BlockBitmap::new_all_invalid(10);
        bitmap4.set_valid(3, true);
        bitmap4.set_valid(7, true);

        assert!(bitmap3.merge(&bitmap4));
        assert_eq!(bitmap3.row_count(), 20);
        assert_eq!(bitmap3.valid_count(), 3);

        // Check original bit
        assert!(bitmap3.is_valid(5));

        // Check appended bits
        assert!(bitmap3.is_valid(13)); // bitmap4's bit 3 at position 10+3
        assert!(bitmap3.is_valid(17)); // bitmap4's bit 7 at position 10+7
    }

    #[test]
    fn test_bitmap_merge_size_limits() {
        let mut bitmap1 = BlockBitmap::new_all_invalid(1000);
        let bitmap2 = BlockBitmap::new_all_invalid(99_999_001); // This would exceed 100M limit

        // Should fail due to size limit
        assert!(!bitmap1.merge(&bitmap2));

        // Original bitmap should be unchanged
        assert_eq!(bitmap1.row_count(), 1000);
        assert_eq!(bitmap1.valid_count(), 0);
    }

    #[test]
    fn test_bitmap_merge_empty() {
        let mut bitmap1 = BlockBitmap::new_all_invalid(5);
        bitmap1.set_valid(2, true);

        let bitmap2 = BlockBitmap::new(); // Empty bitmap

        assert!(bitmap1.merge(&bitmap2));

        // Should remain unchanged
        assert_eq!(bitmap1.row_count(), 5);
        assert_eq!(bitmap1.valid_count(), 1);
        assert!(bitmap1.is_valid(2));
    }

    #[test]
    fn test_bitmap_merge_cross_word_boundaries() {
        // Test merging across 64-bit word boundaries
        let mut bitmap1 = BlockBitmap::new_all_invalid(65); // Spans 2 words
        bitmap1.set_valid(0, true);
        bitmap1.set_valid(64, true);

        let mut bitmap2 = BlockBitmap::new_all_invalid(65); // Spans 2 words
        bitmap2.set_valid(1, true);
        bitmap2.set_valid(63, true);

        assert!(bitmap1.merge(&bitmap2));
        assert_eq!(bitmap1.row_count(), 130);
        assert_eq!(bitmap1.valid_count(), 4);

        // Check original bits
        assert!(bitmap1.is_valid(0));
        assert!(bitmap1.is_valid(64));

        // Check merged bits at correct positions
        assert!(bitmap1.is_valid(66)); // bitmap2's bit 1 at position 65+1
        assert!(bitmap1.is_valid(128)); // bitmap2's bit 63 at position 65+63
    }

    #[test]
    fn test_bitmap_has_valid_rows_in_range() {
        // Create a bitmap with specific pattern: valid at positions 1, 5, 10, 15, 63,
        // 64, 127
        let mut bitmap = BlockBitmap::new_all_invalid(200);
        bitmap.set_valid(1, true);
        bitmap.set_valid(5, true);
        bitmap.set_valid(10, true);
        bitmap.set_valid(15, true);
        bitmap.set_valid(63, true); // Last bit of first word
        bitmap.set_valid(64, true); // First bit of second word
        bitmap.set_valid(127, true); // Last bit of second word

        // Test single word ranges
        assert_eq!(bitmap.has_valid_rows_in_range(0, 2), Some(true)); // Contains bit 1
        assert_eq!(bitmap.has_valid_rows_in_range(2, 5), Some(false)); // No valid bits
        assert_eq!(bitmap.has_valid_rows_in_range(5, 6), Some(true)); // Contains bit 5
        assert_eq!(bitmap.has_valid_rows_in_range(6, 10), Some(false)); // No valid bits
        assert_eq!(bitmap.has_valid_rows_in_range(10, 11), Some(true)); // Contains bit 10

        // Test cross-word boundaries
        assert_eq!(bitmap.has_valid_rows_in_range(60, 70), Some(true)); // Contains bits 63, 64
        assert_eq!(bitmap.has_valid_rows_in_range(65, 127), Some(false)); // No valid bits
        assert_eq!(bitmap.has_valid_rows_in_range(125, 130), Some(true)); // Contains bit 127

        // Test multi-word ranges
        assert_eq!(bitmap.has_valid_rows_in_range(0, 64), Some(true)); // Contains bits 1, 5, 10, 15, 63
        assert_eq!(bitmap.has_valid_rows_in_range(64, 128), Some(true)); // Contains bits 64, 127
        assert_eq!(bitmap.has_valid_rows_in_range(16, 63), Some(false)); // No valid bits in this range

        // Test edge cases
        assert_eq!(bitmap.has_valid_rows_in_range(0, 0), Some(false)); // Empty range
        assert_eq!(bitmap.has_valid_rows_in_range(200, 250), Some(false)); // Out of bounds
        assert_eq!(bitmap.has_valid_rows_in_range(150, 200), Some(false)); // Beyond valid data

        // Test full range
        assert_eq!(bitmap.has_valid_rows_in_range(0, 200), Some(true)); // Full range has valid bits
    }

    #[test]
    fn test_pack_skipping_optimization() {
        // Create a bitmap where only specific ranges have valid data
        let mut bitmap = BlockBitmap::new_all_invalid(1000);

        // Set valid data in ranges: [10-20), [100-110), [500-510)
        for i in 10..20 {
            bitmap.set_valid(i, true);
        }
        for i in 100..110 {
            bitmap.set_valid(i, true);
        }
        for i in 500..510 {
            bitmap.set_valid(i, true);
        }

        // Test pack ranges that should be skipped
        assert_eq!(bitmap.has_valid_rows_in_range(0, 10), Some(false)); // Before first valid range
        assert_eq!(bitmap.has_valid_rows_in_range(20, 100), Some(false)); // Between first and second
        assert_eq!(bitmap.has_valid_rows_in_range(110, 500), Some(false)); // Between second and third
        assert_eq!(bitmap.has_valid_rows_in_range(510, 1000), Some(false)); // After last valid range

        // Test pack ranges that should NOT be skipped
        assert_eq!(bitmap.has_valid_rows_in_range(5, 15), Some(true)); // Overlaps with first range
        assert_eq!(bitmap.has_valid_rows_in_range(15, 25), Some(true)); // Overlaps with first range
        assert_eq!(bitmap.has_valid_rows_in_range(95, 105), Some(true)); // Overlaps with second range
        assert_eq!(bitmap.has_valid_rows_in_range(505, 515), Some(true)); // Overlaps with third range

        // Test exact pack boundaries
        assert_eq!(bitmap.has_valid_rows_in_range(10, 20), Some(true)); // Exact first range
        assert_eq!(bitmap.has_valid_rows_in_range(100, 110), Some(true)); // Exact second range
        assert_eq!(bitmap.has_valid_rows_in_range(500, 510), Some(true)); // Exact third range
    }
}
