use super::*;
use parquet2::encoding::hybrid_rle::encode_u32;

#[test]
fn array_legacy_unpadded_level_boundaries() {
    for width in 1..=6 {
        let max = (1 << width) - 1;
        for n in 1usize..=16 {
            // All levels are max. The old writer stopped at the last byte
            // containing a level, even when the header declared two groups.
            let mut bytes = vec![0xff; 1 + (n * width).div_ceil(8)];
            bytes[0] = (n.div_ceil(8) * 2 + 1) as u8;
            let runs = LevelRuns::new(&bytes, max, n).unwrap();
            let levels = runs.collect::<ParquetResult<Vec<_>>>().unwrap();
            assert_eq!(levels, vec![max as u32; n]);

            bytes.pop();
            let err = LevelRuns::count_rows(&bytes, max, n).unwrap_err();
            assert_eq!(err.to_string(), "truncated array level run");
        }
    }
}

#[test]
fn array_skip_rows_across_blocks() {
    // Cross a packed group, an RLE block, repeated row starts, and a
    // final partial group. Then read the unskipped row via the iterator.
    let rep = [3, 0x88, 0xaa, 16, 2, 4, 0, 3, 0x26, 0];
    let def = [42, 4];
    let mut levels = LevelsIterator::try_new(21, 2, 4, &rep, &def).unwrap();
    assert_eq!(levels.skip_rows(3, 4).unwrap(), 17);
    let last = levels.next_levels().unwrap().unwrap();
    assert_eq!(last.rep_levels, [0, 2, 1, 2]);
    assert_eq!(last.def_levels, [4; 4]);
    assert!(levels.next_levels().is_none());

    let mut levels = LevelsIterator::try_new(4, 4, 6, &[2, 0, 4, 4, 2, 0], &[8, 6]).unwrap();
    assert_eq!(levels.skip_rows(1, 6).unwrap(), 3);
    assert_eq!(levels.next_levels().unwrap().unwrap().rep_levels, [0]);

    let mut levels = LevelsIterator::try_new(4, 2, 4, &[2, 0, 4, 2, 2, 0], &[8, 4]).unwrap();
    assert_eq!(levels.skip_rows(1, 4).unwrap(), 3);
    assert_eq!(levels.next_levels().unwrap().unwrap().rep_levels, [0]);

    // The last packed word ends exactly on the second skipped row.
    let mut rep = vec![17, 0xfe, 0xff, 0xff, 0xff, 0xfe, 0xff, 0xff, 0xff];
    rep.extend([2, 0]);
    let mut levels = LevelsIterator::try_new(65, 1, 3, &rep, &[0x82, 1, 3]).unwrap();
    assert_eq!(levels.skip_rows(1, 3).unwrap(), 32);
    assert_eq!(levels.skip_rows(1, 3).unwrap(), 32);
    assert_eq!(levels.next_levels().unwrap().unwrap().rep_levels, [0]);

    let mut runs = LevelRuns::new(&rep, 1, 65).unwrap();
    runs.load_block().unwrap();
    assert_eq!(runs.try_skip_packed_rows(2), None);
    assert_eq!(runs.remaining(), 65);
}

#[test]
fn array_skip_validates_first_level() {
    let mut runs = LevelRuns::new(&[3, 0x01], 1, 8).unwrap();
    runs.load_block().unwrap();
    assert_eq!(runs.try_skip_packed_rows(2), None);
    assert_eq!(runs.peek().unwrap(), Some(1));
    assert_eq!(runs.try_skip_packed_rows(2), None);
    assert_eq!(
        runs.skip_rows(1).unwrap_err().to_string(),
        "expected array row start"
    );

    // A caller can count a level other than the maximum.
    let mut defs = LevelRuns::new(&[3, 0b11_10_10_00, 0b01_11_00_10], 3, 8).unwrap();
    assert_eq!(defs.count_present(8, 2).unwrap(), 3);
    let mut defs = LevelRuns::new(&[3, 0xaa], 1, 8).unwrap();
    assert_eq!(defs.count_present(8, 1).unwrap(), 4);
    let mut defs = LevelRuns::new(&[3, 0x88, 0x88], 2, 8).unwrap();
    assert_eq!(defs.count_present(8, 2).unwrap(), 4);
}

#[test]
fn array_skip_packed_nesting_across_words() {
    // A single scan skips changes in nesting depth, stops at the next
    // row and ignores unused levels and any following block header.
    for max in 2..=32 {
        let width = get_bit_width(max as i16);
        for start in 0..8 {
            for n in 0..=64 {
                let mut levels = vec![0; start];
                if start == 7 {
                    // Avoid encoding eight row starts as an RLE block.
                    levels[0] = 1;
                }
                levels.extend((0..n).map(|i| (1 + i % max) as u32));
                levels.extend([0, 1, 2]);
                let mut input = Vec::new();
                encode_u32(&mut input, levels.iter().copied(), levels.len(), width).unwrap();
                let mut runs = LevelRuns::new(&input, max as i16, levels.len()).unwrap();
                runs.load_block().unwrap();
                // Start partway through the block at each possible bit offset.
                runs.bit = start * width as usize;
                runs.packed_left -= start;
                let count = runs.take_packed_continuations(&mut 0).unwrap();
                assert_eq!(count, n);
                assert_eq!(runs.remaining(), 3);
                assert_eq!(runs.next().unwrap().unwrap(), 0);
            }
        }
    }
    let mut runs = LevelRuns::new(&[3, 0x99, 0xff], 2, 4).unwrap();
    runs.load_block().unwrap();
    assert_eq!(runs.take_packed_continuations(&mut 0).unwrap(), 4);
    assert!(runs.next().is_none());

    // The illegal level 3 matters only when the scan actually reaches it.
    let mut runs = LevelRuns::new(&[3, 0xc9, 0], 2, 4).unwrap();
    runs.load_block().unwrap();
    assert_eq!(runs.take_packed_continuations(&mut 0).unwrap(), 2);
    runs.start_row().unwrap();
    let err = runs.take_packed_continuations(&mut 0).unwrap_err();
    assert_eq!(err.to_string(), "array level exceeds maximum");
}

#[test]
fn array_packed_rows_validate_only_consumed_levels() {
    for max in (4..=32).chain([127, 128, 255, 256, 511, 1023, 32_767]) {
        let width = get_bit_width(max as i16);
        for n in 1usize..=49 {
            let levels: Vec<_> = (0..n).map(|i| i as u32 % (max + 1)).collect();
            let mut bytes = vec![];
            encode_u32(&mut bytes, levels.iter().copied(), n, width).unwrap();
            // Older files stop at the byte containing the final level.
            bytes.truncate(1 + (n * width as usize).div_ceil(8));
            if !(n * width as usize).is_multiple_of(8) {
                *bytes.last_mut().unwrap() |= 0xff << (n * width as usize % 8);
            }
            let expected = levels.iter().filter(|&&r| r == 0).count();
            assert_eq!(
                LevelRuns::count_rows(&bytes, max as i16, n).unwrap(),
                expected
            );
        }
        for bad in max + 1..1 << width {
            let mut bytes = vec![];
            let levels = [0, max, 1, 0, max, bad, 0, 1];
            encode_u32(&mut bytes, levels.into_iter(), 8, width).unwrap();
            let mut reps = LevelRuns::new(&bytes, max as i16, 8).unwrap();
            assert_eq!(reps.skip_rows(1).unwrap(), 3);
            let error = reps.skip_rows(1).unwrap_err();
            assert_eq!(error.to_string(), "array level exceeds maximum");
            let error = LevelRuns::count_rows(&bytes, max as i16, 8).unwrap_err();
            assert_eq!(error.to_string(), "array level exceeds maximum");
        }
    }
}

#[test]
fn array_continuation_runs_leave_the_next_row_start() {
    let mut reps = LevelRuns::new(&[2, 0, 6, 2, 4, 1, 2, 0], 2, 7).unwrap();
    reps.start_row().unwrap();
    assert_eq!(reps.take_continuation_run().unwrap(), Some((2, 3)));
    assert_eq!(reps.take_continuation_run().unwrap(), Some((1, 2)));
    assert_eq!(reps.take_continuation_run().unwrap(), None);
    assert_eq!(reps.remaining(), 1);
    reps.start_row().unwrap();
    assert_eq!(reps.take_continuation_run().unwrap(), None);
    assert_eq!(reps.remaining(), 0);
}

#[test]
fn array_definitions_preserve_the_unread_suffix() {
    let mut defs = LevelRuns::new(&[6, 3, 2, 2], 3, 4).unwrap();
    assert_eq!(defs.take_definitions(2).unwrap(), (3, 2));
    assert_eq!(defs.take_definitions(2).unwrap(), (3, 1));
    assert_eq!(defs.take_definitions(1).unwrap(), (2, 1));
    assert_eq!(
        defs.take_definitions(1).unwrap_err().to_string(),
        "array levels exhausted"
    );
}

#[test]
fn array_packed_definitions_wait_for_pending_span() {
    // Two present levels followed by six nulls in the same packed group.
    let mut defs = LevelRuns::new(&[3, 0xaf, 0xaa], 3, 8).unwrap();
    assert_eq!(defs.next().unwrap().unwrap(), 3);
    assert!(!defs.has_packed_definitions(6));
    assert_eq!(defs.take_packed_definitions(6).unwrap(), None);
    assert_eq!(defs.remaining(), 7);
    assert_eq!(defs.next().unwrap().unwrap(), 3);
    assert_eq!(defs.take_packed_definitions(6).unwrap(), Some((6, 0, 2)));
    assert_eq!(defs.remaining(), 0);
}

#[test]
fn array_packed_definitions_stop_at_row_and_run_boundaries() {
    for max in 2..=65 {
        let width = get_bit_width(max as i16);
        let mut input = Vec::new();
        let levels = (0..32).map(|i| max - i % 2);
        encode_u32(&mut input, levels, 32, width).unwrap();
        input.extend([6, max as u8]);
        let mut defs = LevelRuns::new(&input, max as i16, 35).unwrap();
        assert_eq!(defs.next().unwrap().unwrap(), max);
        // These eight alternating levels should need only one mask.
        let (len, mask, stride) = defs.take_packed_definitions(8).unwrap().unwrap();
        assert_eq!((len, stride), (8, width as usize));
        assert_eq!(
            mask,
            (0..4).map(|i| 1u64 << ((2 * i + 1) * stride)).sum::<u64>()
        );
        assert_eq!(defs.remaining(), 26);
        assert_eq!(defs.next().unwrap().unwrap(), max - 1);
        assert_eq!(defs.count_present(14, max).unwrap(), 7);
        let (len, mask, _) = defs.take_packed_definitions(11).unwrap().unwrap();
        assert_eq!((len, mask.count_ones()), (8, 4));
        assert_eq!(defs.collect::<ParquetResult<Vec<_>>>().unwrap(), [max; 3]);
    }
}

#[test]
fn array_packed_presence_mask() {
    for max in [
        2, 3, 4, 5, 6, 7, 8, 9, 15, 16, 31, 32, 63, 64, 65, 255, 256, 1023, 32_767,
    ] {
        let width = get_bit_width(max as i16);
        let levels: Vec<_> = (0..48u32)
            .map(|i| if i % 2 == 0 { max } else { i % max })
            .collect();
        let mut input = Vec::new();
        encode_u32(&mut input, levels.iter().copied(), levels.len(), width).unwrap();
        let mut defs = LevelRuns::new(&input, max as i16, levels.len()).unwrap();
        defs.load_block().unwrap();
        for offset in 0..levels.len() {
            let (len, mask) = defs.present_mask(21).unwrap();
            let expected = levels[offset..offset + len]
                .iter()
                .enumerate()
                .fold(0u64, |bits, (i, &v)| {
                    bits | (u64::from(v == max) << (width as usize * i))
                });
            assert_eq!(mask, expected);
            defs.bit += width as usize;
            defs.packed_left -= 1;
        }
    }
}

#[test]
fn array_count_definitions_across_words() {
    for max in [2u32, 3, 4, 5, 6, 7, 8, 16, 32, 65] {
        let levels: Vec<_> = (0..100)
            .map(|i| if i % 3 == 0 { max } else { i % max })
            .collect();
        let mut input = Vec::new();
        encode_u32(
            &mut input,
            levels.iter().copied(),
            levels.len(),
            get_bit_width(max as i16),
        )
        .unwrap();
        for start in 0..8 {
            for end in start..=levels.len() {
                let mut defs = LevelRuns::new(&input, max as i16, levels.len()).unwrap();
                for &expected in &levels[..start] {
                    assert_eq!(defs.next().unwrap().unwrap(), expected);
                }
                let expected = levels[start..end].iter().filter(|&&d| d == max).count();
                assert_eq!(defs.count_present(end - start, max).unwrap(), expected);
                assert_eq!(defs.remaining(), levels.len() - end);
                assert_eq!(defs.peek().unwrap(), levels.get(end).copied());
            }
        }
    }
    // Stop before a bad definition at the end of the packed group.
    for max in [2, 4, 5, 6, 8, 16, 32, 65] {
        let width = get_bit_width(max as i16);
        for bad in max + 1..1 << width {
            let mut input = Vec::new();
            let levels = [0, max, max, 1, max, 2.min(max - 1), max, bad];
            encode_u32(&mut input, levels.into_iter(), 8, width).unwrap();
            let mut defs = LevelRuns::new(&input, max as i16, 8).unwrap();
            assert_eq!(defs.count_present(7, max).unwrap(), 4);
            assert_eq!(
                defs.count_present(1, max).unwrap_err().to_string(),
                "array level exceeds maximum"
            );
        }
    }
}

#[test]
fn array_skip_rows_across_repeated_starts() {
    // Three singletons, then [0,2,2,2], then another singleton.
    let input = [8, 0, 6, 2, 2, 0];
    let mut runs = LevelRuns::new(&input, 2, 8).unwrap();
    assert_eq!(runs.skip_rows(4).unwrap(), 7);
    assert_eq!(runs.next().unwrap().unwrap(), 0);
    assert_eq!(runs.remaining(), 0);

    let mut runs = LevelRuns::new(&input, 2, 8).unwrap();
    let err = runs.skip_rows(6).unwrap_err();
    assert_eq!(err.to_string(), "array levels exhausted");
}

#[test]
fn array_skip_ranges_across_mixed_blocks() {
    for max in [1, 2, 3, 4, 7, 8, 16, 32] {
        let width = get_bit_width(max as i16);
        let mut input = vec![];
        let first = [0, max].repeat(4);
        encode_u32(&mut input, first.iter().copied(), 8, width).unwrap();
        input.extend([22, max as u8, 6, 0]);
        let mut tail = vec![];
        encode_u32(&mut tail, [max, 0, max].into_iter(), 3, width).unwrap();
        // The final group ends with the byte containing its last level.
        input.extend_from_slice(&tail[..1 + (3 * width as usize).div_ceil(8)]);
        let offsets = [0, 2, 4, 6, 19, 20, 21, 23, 25];
        for lo in 0..offsets.len() {
            for hi in lo..offsets.len() {
                let mut runs = LevelRuns::new(&input, max as i16, 25).unwrap();
                assert_eq!(runs.skip_rows(lo).unwrap(), offsets[lo]);
                assert_eq!(runs.skip_rows(hi - lo).unwrap(), offsets[hi] - offsets[lo]);
                assert_eq!(runs.remaining(), 25 - offsets[hi]);
                assert_eq!(runs.peek().unwrap(), (offsets[hi] < 25).then_some(0));
            }
        }
    }
}

#[test]
fn array_skip_rows_from_peek_to_end() {
    let levels = [0, 1, 0, 2].repeat(12);
    let mut bytes = vec![];
    encode_u32(&mut bytes, levels.iter().copied(), levels.len(), 2).unwrap();
    assert_eq!(LevelRuns::count_rows(&bytes, 2, 48).unwrap(), 24);
    let mut runs = LevelRuns::new(&bytes, 2, 48).unwrap();
    assert_eq!(runs.peek().unwrap(), Some(0));
    assert_eq!(runs.skip_rows(3).unwrap(), 6);
    assert_eq!(runs.skip_rows(4).unwrap(), 8);
    assert_eq!(runs.skip_rows(17).unwrap(), 34);
    assert_eq!(runs.remaining(), 0);
    assert_eq!(
        runs.skip_rows(2).unwrap_err().to_string(),
        "array levels exhausted"
    );
}

#[test]
fn array_skip_multiple_nested_rows_per_block() {
    for max in [2, 3, 4, 6, 8, 16, 32] {
        let width = get_bit_width(max as i16);
        let mut input = Vec::new();
        let levels = [0, max, 1, max, 0, max, 0, 1].repeat(27);
        encode_u32(&mut input, levels.iter().copied(), levels.len(), width).unwrap();
        let starts: Vec<_> = (0..levels.len()).filter(|&i| levels[i] == 0).collect();
        for n in 1..=starts.len() {
            let mut runs = LevelRuns::new(&input, max as i16, levels.len()).unwrap();
            runs.load_block().unwrap();
            let offset = starts.get(n).copied();
            assert_eq!(runs.try_skip_packed_rows(n), offset);
            assert_eq!(runs.remaining(), levels.len() - offset.unwrap_or(0));
            assert_eq!(runs.peek().unwrap(), Some(0));
        }
    }
    // An invalid value after the target belongs to the next row.
    let mut runs = LevelRuns::new(&[3, 0x88, 0x0c], 2, 8).unwrap();
    runs.load_block().unwrap();
    assert_eq!(runs.try_skip_packed_rows(2), Some(4));
    assert_eq!(
        runs.skip_rows(1).unwrap_err().to_string(),
        "array level exceeds maximum"
    );
}

#[test]
fn array_skip_multiple_rows_per_word() {
    let levels: Vec<_> = (0..137).map(|i| u32::from(i % 4 != 0)).collect();
    let mut input = Vec::new();
    encode_u32(&mut input, levels.iter().copied(), levels.len(), 1).unwrap();
    for n in [2, 3, 7, 15, 16, 17, 33, 35, 36] {
        let mut runs = LevelRuns::new(&input, 1, levels.len()).unwrap();
        runs.load_block().unwrap();
        let mut left = n;
        assert_eq!(
            runs.packed_row_offset(&mut left, true),
            Some((4 * n).min(levels.len()))
        );
        assert_eq!(left, n.saturating_sub(35));
        let skipped = runs.try_skip_packed_rows(n);
        if n < 35 {
            assert_eq!(skipped, Some(4 * n));
            assert_eq!(runs.remaining(), levels.len() - 4 * n);
        } else {
            assert_eq!(skipped, None);
            assert_eq!(runs.remaining(), levels.len());
        }
        assert_eq!(runs.next().unwrap().unwrap(), 0);
    }
}

#[test]
fn array_skip_long_packed_rows_after_peek() {
    for size in [1, 2, 20, 63, 64, 65, 128, 129] {
        let levels: Vec<_> = (0..size * 8).map(|i| u32::from(i % size != 0)).collect();
        let mut input = Vec::new();
        encode_u32(&mut input, levels.iter().copied(), levels.len(), 1).unwrap();
        let mut runs = LevelRuns::new(&input, 1, levels.len()).unwrap();
        assert_eq!(runs.peek().unwrap(), Some(0));
        assert_eq!(runs.try_skip_packed_rows(3), Some(3 * size));
        assert_eq!(runs.remaining(), 5 * size);
        assert_eq!(runs.take_row_len().unwrap(), size);
        assert_eq!(runs.try_skip_packed_rows(3), Some(3 * size));
        assert_eq!(runs.take_row_len().unwrap(), size);
        assert!(runs.next().is_none());
    }
}

#[test]
fn array_count_two_bit_rows_skips_padding() {
    for max in [2, 3] {
        for n in [1, 7, 8, 9, 31, 32, 33, 63, 64, 65, 1031] {
            let levels: Vec<_> = (0..n).map(|i| (i % (max + 1)) as u32).collect();
            let mut bytes = vec![];
            encode_u32(&mut bytes, levels.iter().copied(), n, 2).unwrap();
            // Simulate non-zero padding, including values above the rank.
            if n % 4 != 0 {
                let last = bytes.len() - n.div_ceil(8) * 2 + n / 4;
                bytes[last] |= 0xff << (2 * (n % 4));
            }
            let mut runs = LevelRuns::new(&bytes, max as i16, n).unwrap();
            runs.load_block().unwrap();
            let expected = levels.iter().filter(|&&r| r == 0).count();
            assert_eq!(
                LevelRuns::count_rows(&bytes, max as i16, n).unwrap(),
                expected
            );
            assert_eq!(runs.count_packed(n, false).unwrap(), expected);
        }
    }
    let mut bytes = vec![17];
    bytes.extend([0x88; 16]);
    for i in [1, 8, 9, 16] {
        bytes[i] = 0xc8;
        let mut defs = LevelRuns::new(&bytes, 2, 64).unwrap();
        let error = defs.count_present(64, 2).unwrap_err();
        assert_eq!(error.to_string(), "array level exceeds maximum");
        let err = LevelRuns::count_rows(&bytes, 2, 64).unwrap_err();
        assert_eq!(err.to_string(), "array level exceeds maximum");
        assert_eq!(LevelRuns::count_rows(&bytes, 3, 64).unwrap(), 32);
        bytes[i] = 0x88;
    }
    let err = LevelRuns::count_rows(&[3, 0x30, 0], 2, 3).unwrap_err();
    assert_eq!(err.to_string(), "array level exceeds maximum");
}

#[test]
fn array_duckdb_padded_final_block() {
    // DuckDB 1.3.2 packs 256 levels even when only three remain. The
    // unused lanes can still contain values from the previous block.
    for max in [1, 2, 4, 33] {
        let width = get_bit_width(max) as usize;
        let mut bytes = vec![65];
        bytes.resize(1 + 32 * width, 0xff);
        // Repetition levels [0, 1, 1], followed by arbitrary padding.
        let bits = (1u32 << width) | (1 << (2 * width));
        bytes[1..5].copy_from_slice(&bits.to_le_bytes());
        assert_eq!(LevelRuns::count_rows(&bytes, max, 3).unwrap(), 1);
        let mut runs = LevelRuns::new(&bytes, max, 3).unwrap();
        assert_eq!(runs.take_row_len().unwrap(), 3);
        assert_eq!(runs.remaining(), 0);

        bytes.pop();
        let err = LevelRuns::count_rows(&bytes, max, 3).unwrap_err();
        assert_eq!(err.to_string(), "invalid array level run length");
    }
}

#[test]
fn array_rejects_missing_definition_depth() {
    let err = ArrayLevels::try_new(1, 1, 0, &[2, 0], &[]).err().unwrap();
    assert_eq!(err.to_string(), "invalid array level metadata");
}
