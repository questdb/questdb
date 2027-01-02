/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

//! Which rows of a dictionary-encoded page have an entry of a set, read from the
//! encoded indexes without the values.
//!
//! The rows are the bits of words, the first in the lowest bit of the first word.
//! A run of equal indexes sets its bits at once, and [`packed`] looks bit-packed ones
//! up in vector code.
//!
//! The indexes leave out the NULLs, whose rows the definition levels tell: the
//! bits of the values spread to the rows that have one.

mod packed;
mod row_bits;
mod set;
mod spread;

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::simd::Tier;
use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_read::page::{split_buffer, DataPage};
use packed::{Packing, STEP};
use parquet2::encoding::hybrid_rle::{Decoder, HybridEncoded};
pub use row_bits::RowBits;
pub use set::IndexSet;
use spread::spread_values;

/// The bits of a page between its encoding and its rows.
pub struct Scratch {
    /// The rows that hold a value.
    present: AcVec<u64>,
    /// The values whose index is in the set.
    values: AcVec<u64>,
    /// See [`Packing::test`].
    indexes: [u32; STEP],
}

impl Scratch {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            present: AcVec::new_in(allocator.clone()),
            values: AcVec::new_in(allocator.clone()),
            indexes: [0; STEP],
        }
    }
}

/// Appends to `out` a bit for each of the rows `[first, first + rows)` of `page`, a
/// page of dictionary indexes of a flat column: whether `set` has the entry of the
/// row, or, for a NULL, `has_null`.
#[allow(clippy::too_many_arguments)]
pub fn test_rows(
    tier: Tier,
    page: &DataPage,
    first: usize,
    rows: usize,
    set: &IndexSet,
    has_null: bool,
    scratch: &mut Scratch,
    out: &mut RowBits,
) -> ParquetResult<()> {
    let (_, levels, encoded) = split_buffer(page)?;
    let Scratch { present, values, indexes } = scratch;
    if page.header.null_count() == Some(0) || levels.is_empty() {
        return test_indexes(tier, encoded, first, rows, set, indexes, out);
    }
    present.clear();
    present.resize(rows.div_ceil(64), 0)?;
    let skipped = read_levels(levels, first, rows, &mut RowBits::new(present, 0))?;
    let count: usize = present.iter().map(|word| word.count_ones() as usize).sum();
    values.clear();
    values.resize(count.div_ceil(64), 0)?;
    test_indexes(
        tier,
        encoded,
        skipped,
        count,
        set,
        indexes,
        &mut RowBits::new(values, 0),
    )?;
    spread_values(tier, values, present, rows, has_null, out);
    Ok(())
}

/// The levels that [`bits_at`] reads at once.
const LEVELS: usize = 57;

/// Appends to `out` whether each of the rows `[first, first + rows)` of the
/// definition levels `levels` of a flat column has a value, and returns the number
/// of values before them.
fn read_levels(
    levels: &[u8],
    first: usize,
    rows: usize,
    out: &mut RowBits,
) -> ParquetResult<usize> {
    let mut skipped = 0;
    let mut to_skip = first;
    let mut left = rows;
    let mut runs = Decoder::new(levels, 1);
    while left > 0 {
        let run = runs.next().ok_or_else(|| {
            fmt_err!(
                Layout,
                "the definition levels of a page end before its rows"
            )
        })??;
        match run {
            HybridEncoded::Bitpacked(bytes) => {
                let before = to_skip.min(bytes.len() * 8);
                let mut at = 0;
                while at < before {
                    let some = (before - at).min(LEVELS);
                    let bits = bits_at(bytes, at) & (u64::MAX >> (64 - some));
                    skipped += bits.count_ones() as usize;
                    at += some;
                }
                let end = at + left.min(bytes.len() * 8 - before);
                left -= end - at;
                while at < end {
                    let some = (end - at).min(LEVELS);
                    out.push(bits_at(bytes, at), some);
                    at += some;
                }
                to_skip -= before;
            }
            HybridEncoded::Rle(value, length) => {
                let is_present = value.first().is_some_and(|value| value & 1 != 0);
                let before = to_skip.min(length);
                if is_present {
                    skipped += before;
                }
                let some = left.min(length - before);
                out.push_all(is_present, some);
                to_skip -= before;
                left -= some;
            }
        }
    }
    Ok(skipped)
}

/// At least [`LEVELS`] bits of `bytes` from bit `at` on; those past the end are 0. With the
/// append to the rows that takes under one instruction a row, by the estimates of llvm-mca.
#[inline(always)]
fn bits_at(bytes: &[u8], at: usize) -> u64 {
    let rest = bytes.get(at / 8..).unwrap_or_default();
    let word = match rest.first_chunk::<8>() {
        Some(word) => u64::from_le_bytes(*word),
        None => {
            let mut word = [0; 8];
            word[..rest.len()].copy_from_slice(rest);
            u64::from_le_bytes(word)
        }
    };
    word >> (at % 8)
}

/// Appends to `out` whether `set` has each of the indexes `[first, first + count)`
/// of `encoded`: their width in bits, then runs.
fn test_indexes(
    tier: Tier,
    encoded: &[u8],
    first: usize,
    count: usize,
    set: &IndexSet,
    indexes: &mut [u32; STEP],
    out: &mut RowBits,
) -> ParquetResult<()> {
    if count == 0 {
        return Ok(());
    }
    let (&width, encoded) = encoded.split_first().ok_or_else(|| {
        fmt_err!(
            Layout,
            "RLE dictionary page is missing the initial byte with bit width"
        )
    })?;
    let width = width as usize;
    if width == 0 {
        check_index(0, set)?;
        out.push_all(set.contains(0), count);
        return Ok(());
    }
    if width > 32 {
        return Err(fmt_err!(
            Layout,
            "RLE dictionary indexes of {} bits, more than 32",
            width
        ));
    }
    let packing = Packing::new(width);
    let mut to_skip = first;
    let mut left = count;
    let mut runs = Decoder::new(encoded, width);
    while left > 0 {
        let run = runs
            .next()
            .ok_or_else(|| fmt_err!(Layout, "Unexpected end of rle iterator"))??;
        match run {
            HybridEncoded::Bitpacked(bytes) => {
                let length = bytes.len() * 8 / width;
                if to_skip >= length {
                    to_skip -= length;
                    continue;
                }
                let some = left.min(length - to_skip);
                // a step that starts within the run may read what follows it
                let start = bytes.as_ptr().addr() - encoded.as_ptr().addr();
                let input = encoded.get(start..).unwrap_or(bytes);
                let range = to_skip..to_skip + some;
                let largest = packing.test(tier, input, range.clone(), set, indexes, out);
                if largest as usize >= set.count() {
                    // unless it is one before the range
                    for at in range {
                        check_index(packing.index_at(input, at), set)?;
                    }
                }
                to_skip = 0;
                left -= some;
            }
            HybridEncoded::Rle(value, length) => {
                if to_skip >= length {
                    to_skip -= length;
                    continue;
                }
                let some = left.min(length - to_skip);
                let mut index = [0; 4];
                for (to, from) in index.iter_mut().zip(value) {
                    *to = *from;
                }
                let index = u32::from_le_bytes(index);
                check_index(index, set)?;
                out.push_all(set.contains(index as usize), some);
                to_skip = 0;
                left -= some;
            }
        }
    }
    Ok(())
}

fn check_index(index: u32, set: &IndexSet) -> ParquetResult<()> {
    if (index as usize) < set.count() {
        Ok(())
    } else {
        Err(fmt_err!(
            Layout,
            "index {} is out of dict bounds {}",
            index,
            set.count()
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::simd::Isa;
    use parquet2::metadata::Descriptor;
    use parquet2::page::{DataPageHeader, DataPageHeaderV1, DataPageHeaderV2};
    use parquet2::schema::types::{PhysicalType, PrimitiveType};

    /// A linear congruential generator, whose seed the failures print.
    pub(super) struct Rnd(pub u64);

    impl Rnd {
        pub fn next(&mut self, bound: usize) -> usize {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (self.0 >> 33) as usize % bound
        }
    }

    pub(super) fn tiers() -> Vec<Tier> {
        Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
            .collect()
    }

    /// Appends `value` as ULEB128.
    fn put_header(out: &mut Vec<u8>, mut value: usize) {
        while value >= 128 {
            out.push(value as u8 | 128);
            value >>= 7;
        }
        out.push(value as u8);
    }

    /// Appends `values` as a bit-packed run, whose last group ends with `padding`.
    fn put_packed(out: &mut Vec<u8>, values: &[u32], width: usize, padding: u32) {
        let groups = values.len().div_ceil(8);
        put_header(out, groups << 1 | 1);
        let start = out.len();
        out.resize(start + groups * width, 0);
        for at in 0..groups * 8 {
            let value = values.get(at).copied().unwrap_or(padding);
            for bit in 0..width {
                let to = at * width + bit;
                out[start + to / 8] |= ((value >> bit & 1) as u8) << (to % 8);
            }
        }
    }

    fn put_repeated(out: &mut Vec<u8>, value: u32, length: usize, width: usize) {
        put_header(out, length << 1);
        out.extend_from_slice(&value.to_le_bytes()[..width.div_ceil(8)]);
    }

    /// Encodes `values` as runs of random kinds and lengths: only the last bit-packed
    /// one may end within a group.
    fn encode(out: &mut Vec<u8>, values: &[u32], width: usize, padding: u32, rnd: &mut Rnd) {
        let mut at = 0;
        while at < values.len() {
            let equal = values[at..]
                .iter()
                .take_while(|&&v| v == values[at])
                .count();
            if equal > 1 && rnd.next(3) > 0 {
                let length = 1 + rnd.next(equal);
                put_repeated(out, values[at], length, width);
                at += length;
            } else {
                let length = (8 * (1 + rnd.next(40))).min(values.len() - at);
                put_packed(out, &values[at..at + length], width, padding);
                at += length;
            }
        }
    }

    fn set_of(entries: usize, members: &[usize], allocator: &QdbAllocator) -> IndexSet {
        let mut set = IndexSet::new(allocator);
        set.reset(entries);
        for &member in members {
            set.insert(member).unwrap();
        }
        set
    }

    fn descriptor(max_def_level: i16) -> Descriptor {
        Descriptor {
            primitive_type: PrimitiveType::from_physical("v".to_string(), PhysicalType::Int32),
            max_def_level,
            max_rep_level: 0,
        }
    }

    const RLE_DICTIONARY: parquet_format_safe::Encoding = parquet_format_safe::Encoding(8);
    const RLE: parquet_format_safe::Encoding = parquet_format_safe::Encoding(3);

    /// The rows of a page, `None` for a NULL, encoded as a page of version 1 or 2.
    struct Page {
        header: DataPageHeader,
        descriptor: Descriptor,
        buffer: Vec<u8>,
    }

    impl Page {
        fn new(
            rows: &[Option<u32>],
            width: usize,
            is_v2: bool,
            padding: u32,
            rnd: &mut Rnd,
        ) -> Self {
            let mut levels = Vec::new();
            let present: Vec<u32> = rows.iter().map(|row| row.is_some() as u32).collect();
            encode(&mut levels, &present, 1, rnd.next(2) as u32, rnd);
            let values: Vec<u32> = rows.iter().flatten().copied().collect();
            let mut buffer = Vec::new();
            if !is_v2 {
                buffer.extend_from_slice(&(levels.len() as u32).to_le_bytes());
            }
            buffer.extend_from_slice(&levels);
            buffer.push(width as u8);
            encode(&mut buffer, &values, width, padding, rnd);
            let header = if is_v2 {
                DataPageHeader::V2(DataPageHeaderV2 {
                    num_values: rows.len() as i32,
                    num_nulls: (rows.len() - values.len()) as i32,
                    num_rows: rows.len() as i32,
                    encoding: RLE_DICTIONARY,
                    definition_levels_byte_length: levels.len() as i32,
                    repetition_levels_byte_length: 0,
                    is_compressed: Some(false),
                    statistics: None,
                })
            } else {
                DataPageHeader::V1(DataPageHeaderV1 {
                    num_values: rows.len() as i32,
                    encoding: RLE_DICTIONARY,
                    definition_level_encoding: RLE,
                    repetition_level_encoding: RLE,
                    statistics: None,
                })
            };
            Self { header, descriptor: descriptor(1), buffer }
        }

        fn page(&self) -> DataPage<'_> {
            DataPage {
                buffer: &self.buffer,
                header: &self.header,
                descriptor: &self.descriptor,
                position: None,
                delta_resume: None,
            }
        }
    }

    fn bits(words: &[u64], from: usize, rows: usize) -> Vec<bool> {
        (from..from + rows)
            .map(|at| words[at / 64] >> (at % 64) & 1 != 0)
            .collect()
    }

    /// Every width of the indexes, with sets of no, one, neighbouring, some and all entries,
    /// from any row on.
    #[test]
    fn tests_the_rows_of_a_page() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        for seed in 0..12 {
            let mut rnd = Rnd(seed);
            for width in 1..=32 {
                let most = if width > 12 { 5_000 } else { 1 << width };
                let entries = 1 + rnd.next(most);
                let rows = 1 + rnd.next(700);
                let nulls = rnd.next(4);
                let mut last = 0;
                let values: Vec<Option<u32>> = (0..rows)
                    .map(|_| {
                        if rnd.next(3) > 0 {
                            last = rnd.next(entries) as u32;
                        }
                        (nulls == 0 || rnd.next(1 + nulls) > 0).then_some(last)
                    })
                    .collect();
                let members: Vec<usize> = match rnd.next(5) {
                    0 => vec![],
                    1 => vec![values.iter().flatten().next().copied().unwrap_or(0) as usize],
                    2 => (0..entries).collect(),
                    3 => {
                        let least = rnd.next(entries);
                        (least..=least + rnd.next(entries - least)).collect()
                    }
                    _ => (0..entries).filter(|_| rnd.next(3) == 0).collect(),
                };
                let set = set_of(entries, &members, &allocator);
                assert_eq!(set.is_empty(), members.is_empty());
                assert_eq!(set.is_full(), members.len() == entries);
                // the padding of the last group is outside the dictionary
                let page = Page::new(&values, width, seed % 2 == 0, u32::MAX, &mut rnd);
                for tier in tiers() {
                    let has_null = rnd.next(2) == 0;
                    let first = rnd.next(rows);
                    let count = rnd.next(rows - first + 1);
                    let at = rnd.next(70);
                    let mut words = vec![0; (at + count).div_ceil(64) + 1];
                    let mut out = RowBits::new(&mut words, at);
                    let mut scratch = Scratch::new(&allocator);
                    test_rows(
                        tier,
                        &page.page(),
                        first,
                        count,
                        &set,
                        has_null,
                        &mut scratch,
                        &mut out,
                    )
                    .unwrap();
                    assert_eq!(out.next(), at + count);
                    let expected: Vec<bool> = values[first..first + count]
                        .iter()
                        .map(|v| v.map_or(has_null, |v| members.contains(&(v as usize))))
                        .collect();
                    let context = format!(
                        "seed={seed} width={width} entries={entries} rows={rows} first={first} \
                         count={count} tier={tier:?}"
                    );
                    assert_eq!(bits(&words, at, count), expected, "{context}");
                    // no other bit changes
                    let ones: u32 = words.iter().map(|word| word.count_ones()).sum();
                    let expected_ones = expected.iter().filter(|&&bit| bit).count();
                    assert_eq!(ones as usize, expected_ones, "{context}");
                }
            }
        }
    }

    #[test]
    fn reads_indexes_of_no_bits() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        for (members, expected) in [(vec![0], u64::MAX), (vec![], 0)] {
            let set = set_of(1, &members, &allocator);
            let mut words = [0; 2];
            let mut out = RowBits::new(&mut words, 0);
            let mut indexes = [0; STEP];
            test_indexes(Tier::detect(), &[0], 5, 100, &set, &mut indexes, &mut out).unwrap();
            assert_eq!(words, [expected, expected >> 28]);
        }
    }

    #[test]
    fn rejects_a_malformed_page() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let set = set_of(3, &[1, 2], &allocator);
        let mut words = [0; 8];
        let mut test = |encoded: &[u8], count| {
            words.fill(0);
            let mut out = RowBits::new(&mut words, 0);
            let mut indexes = [0; STEP];
            match test_indexes(
                Tier::detect(),
                encoded,
                0,
                count,
                &set,
                &mut indexes,
                &mut out,
            ) {
                Ok(()) => "ok".to_string(),
                Err(error) => error.to_string(),
            }
        };
        assert_eq!(test(&[], 0), "ok");
        assert_eq!(
            test(&[], 1),
            "RLE dictionary page is missing the initial byte with bit width"
        );
        assert_eq!(
            test(&[33, 3, 0], 1),
            "RLE dictionary indexes of 33 bits, more than 32"
        );
        assert_eq!(test(&[2], 1), "Unexpected end of rle iterator");
        // a run of 8 indexes, the last of which is 3
        let packed = [2, 3, 0b1001_0010, 0b1101_0010];
        assert_eq!(test(&packed, 7), "ok");
        assert_eq!(test(&packed, 8), "index 3 is out of dict bounds 3");
        assert_eq!(test(&packed, 9), "index 3 is out of dict bounds 3");
        assert_eq!(test(&[2, 8, 3], 4), "index 3 is out of dict bounds 3");
        assert_eq!(test(&[2, 8, 1], 5), "Unexpected end of rle iterator");
        // the dictionary of no entries
        let none = set_of(0, &[], &allocator);
        let mut out = RowBits::new(&mut words, 0);
        let mut indexes = [0; STEP];
        let error =
            test_indexes(Tier::detect(), &[0], 0, 1, &none, &mut indexes, &mut out).unwrap_err();
        assert_eq!(error.to_string(), "index 0 is out of dict bounds 0");
        let mut out = RowBits::new(&mut words, 0);
        let error = read_levels(&[6, 1], 0, 4, &mut out).unwrap_err();
        assert_eq!(
            error.to_string(),
            "the definition levels of a page end before its rows"
        );
    }
}
