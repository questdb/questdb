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

//! The ranks of symbols by their texts.
//!
//! The texts of a dictionary are a column like any other, so this module sorts them, with
//! their symbols as the references.
//!
//! Nanoseconds per symbol on an Apple M4 Pro, all symbols of a dictionary at once, against
//! a `sort_unstable_by` of the keys, whose every comparison looks up two texts:
//!
//! | texts               | 1,000     | 100,000    | 1,000,000  |
//! |---------------------|-----------|------------|------------|
//! | random              | 26 (12)   | 30 (37)    | 35 (98)    |
//! | sorted              | 20 (9)    | 15 (10)    | 18 (14)    |
//! | alike at the start  | 25 (63)   | 27 (149)   | 47 (248)   |
//!
//! The comparisons, in brackets, win by microseconds where the dictionary is small, and by 4
//! ms where one of a million texts is sorted already; they lose 200 ms where the texts begin
//! alike.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::SqlType;
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use crate::kernel::sort::driver::{Limit, Refs};
use crate::kernel::sort::encode::Input;
use crate::kernel::sort::keys::{flags, KeyDesc, SortKeys};
use crate::kernel::sort::{Output, Sort};
use crate::kernel::BATCH_ROWS;
use std::simd::Simd;
use std::slice;

/// The ranks of all symbols `0..symbols.count()` by their texts in `symbols`, avoiding the
/// temporary `distinct` key buffer and pre-marking pass needed for sparse key iterators.
///
/// # Safety
/// As for [`Symbols::text`].
unsafe fn ranks_all(symbols: &Symbols, allocator: &QdbAllocator) -> KernelResult<AcVec<u32>> {
    let count = symbols.count() as usize;
    let mut ranks: AcVec<u32> = AcVec::new_in(allocator.clone());
    ranks.resize(count, 0)?;
    if count == 0 {
        return Ok(ranks);
    }
    let by_text = KeyDesc {
        column: 0,
        ty: SqlType::SYMBOL.code(),
        flags: flags::HAS_NULL_ORDER | flags::NULLS_FIRST,
        symbol_count: 0,
    };
    let by_text = SortKeys::new(allocator.clone(), &[by_text], false)?;
    let mut sort = Sort::new(allocator.clone(), &by_text, 1, Limit::NONE, count as u64)?;
    let mut buf = [0i32; BATCH_ROWS];
    let sym_addr = symbols.desc() as *const _ as u64;
    let tier = Tier::detect();
    for from in (0..count).step_by(BATCH_ROWS) {
        let len = BATCH_ROWS.min(count - from);
        fill_iota_i32(tier, &mut buf[..len], from as i32);
        let column = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::SYMBOL.code(),
            data: buf.as_ptr() as u64,
            data_size: (len * size_of::<i32>()) as u64,
            identity_step: 1,
            symbols: sym_addr,
            ..ColumnDesc::default()
        };
        let input = Input {
            columns: slice::from_ref(&column),
            batch_rows: len,
            from: 0,
            rows: len,
            ordinals: None,
            ids: None,
            id_base: 0,
        };
        // SAFETY: `buf` holds `len` symbol keys and `symbols` lives through the push.
        unsafe { sort.push(&by_text, 0, &input, Refs::Rows(from as u64)) }?;
    }
    sort.mark_peers(&by_text, &[1])?;
    let order = sort.order(&by_text, 0..count, Output::Ints)?.cast::<u32>();
    let peers = sort.peers(0);
    let mut last = 0u32;
    for at in 0..count {
        // SAFETY: `order` holds each symbol key `0..count` in sorted text order.
        let key = unsafe { *order.add(at) } as i32;
        let is_peer = peers
            .get(at / 64)
            .is_some_and(|bits| bits >> (at % 64) & 1 != 0);
        // SAFETY: forwarded to the caller.
        if last > 0 || !unsafe { symbols.text(key) }?.is_null() {
            last += !is_peer as u32;
        }
        if let Some(rank) = ranks.get_mut(key as usize) {
            *rank = last;
        }
    }
    Ok(ranks)
}

struct FillIotaI32Task<'a> {
    dst: &'a mut [i32],
    start: i32,
}

impl SimdTask for FillIotaI32Task<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) {
        let Self { dst, start } = self;
        let mut cur = Simd::<i32, 8>::splat(start) + Simd::from_array([0, 1, 2, 3, 4, 5, 6, 7]);
        let step = Simd::<i32, 8>::splat(8);
        let (chunks, tail) = dst.as_chunks_mut::<8>();
        let chunk_count = chunks.len();
        for chunk in chunks {
            *chunk = cur.to_array();
            cur += step;
        }
        let tail_start = start + (chunk_count * 8) as i32;
        for (i, slot) in tail.iter_mut().enumerate() {
            *slot = tail_start + i as i32;
        }
    }
}

#[inline]
pub(crate) fn fill_iota_i32(tier: Tier, dst: &mut [i32], start: i32) {
    dispatch(tier, FillIotaI32Task { dst, start });
}

/// The ranks of `keys` by their texts in the dictionary `symbols`: at each of the keys, of
/// which any may come more than once, a number from 1 on, and 0 at every other key below the
/// count of the dictionary. Texts compare by their UTF-16 units, and equal ones have equal
/// ranks. A key without a text, as that of NULL, has none.
///
/// The work is that of the distinct keys: a sort that meets few keys of a large dictionary
/// ranks those only.
///
/// # Safety
/// As for [`Symbols::text`].
pub unsafe fn ranks(
    symbols: &Symbols,
    keys: impl IntoIterator<Item = i32>,
    allocator: &QdbAllocator,
) -> KernelResult<AcVec<u32>> {
    let mut ranks: AcVec<u32> = AcVec::new_in(allocator.clone());
    ranks.resize(symbols.count() as usize, 0)?;
    let mut distinct = AcVec::new_in(allocator.clone());
    for key in keys {
        if let Some(rank @ 0) = ranks.get_mut(key as u32 as usize) {
            *rank = 1;
            distinct.push(key)?;
        }
    }
    let by_text = KeyDesc {
        column: 0,
        ty: SqlType::SYMBOL.code(),
        flags: flags::HAS_NULL_ORDER | flags::NULLS_FIRST,
        symbol_count: 0,
    };
    let by_text = SortKeys::new(allocator.clone(), &[by_text], false)?;
    let count = distinct.len();
    let mut sort = Sort::new(allocator.clone(), &by_text, 1, Limit::NONE, count as u64)?;
    let column = ColumnDesc {
        layout: layout::FIXED,
        ty: SqlType::SYMBOL.code(),
        data: distinct.as_ptr() as u64,
        data_size: size_of_val(&distinct[..]) as u64,
        identity_step: 1,
        symbols: symbols.desc() as *const _ as u64,
        ..ColumnDesc::default()
    };
    for from in (0..count).step_by(BATCH_ROWS) {
        let input = Input {
            columns: slice::from_ref(&column),
            batch_rows: count,
            from,
            rows: BATCH_ROWS.min(count - from),
            ordinals: None,
            ids: None,
            id_base: 0,
        };
        // SAFETY: the column holds the keys, and its dictionary is that of the caller.
        unsafe { sort.push(&by_text, 0, &input, Refs::Rows(0)) }?;
    }
    sort.mark_peers(&by_text, &[1])?;
    let order = sort.order(&by_text, 0..count, Output::Ints)?.cast::<u32>();
    let peers = sort.peers(0);
    let mut last = 0;
    for at in 0..count {
        // SAFETY: the order holds the place of each key among the distinct ones.
        let key = unsafe { *distinct.get_unchecked(*order.add(at) as usize) };
        let is_peer = peers
            .get(at / 64)
            .is_some_and(|bits| bits >> (at % 64) & 1 != 0);
        // SAFETY: forwarded to the caller.
        if last > 0 || !unsafe { symbols.text(key) }?.is_null() {
            last += !is_peer as u32;
        }
        if let Some(rank) = ranks.get_mut(key as usize) {
            *rank = last;
        }
    }
    Ok(ranks)
}

/// Builds 1-based dense ranks directly from a pre-sorted permutation `sorted_keys` of `0..count`
/// (e.g., `SymbolMapReaderImpl.copySortedKeysTo`) in O(N) without touching any symbol text.
/// Returns `Ok(None)` if `sorted_keys` is not a valid permutation of `0..count`.
pub fn ranks_from_sorted_order(
    sorted_keys: &[i32],
    count: usize,
    allocator: &QdbAllocator,
) -> KernelResult<Option<AcVec<u32>>> {
    if sorted_keys.len() != count || count > i32::MAX as usize {
        return Ok(None);
    }
    let mut ranks: AcVec<u32> = AcVec::new_in(allocator.clone());
    ranks.resize(count, 0)?;
    for (pos, &key) in sorted_keys.iter().enumerate() {
        let Ok(idx) = usize::try_from(key) else {
            return Ok(None);
        };
        let Some(slot @ 0) = ranks.get_mut(idx) else {
            return Ok(None);
        };
        *slot = (pos + 1) as u32;
    }
    Ok(Some(ranks))
}

impl SortKeys {
    /// Ranks the symbols of the key at `index` by their texts in its dictionary
    /// `symbols`: all of them, or those that `occurring` lists, in any order.
    ///
    /// # Safety
    /// The dictionary holds what its descriptor says.
    pub unsafe fn rank(
        &mut self,
        index: usize,
        symbols: &Symbols,
        occurring: Option<&[u32]>,
    ) -> KernelResult<()> {
        let allocator = self.allocator();
        // SAFETY: forwarded to the caller.
        let ranks = unsafe {
            match occurring {
                Some(keys) => ranks(symbols, keys.iter().map(|&key| key as i32), allocator),
                None => ranks_all(symbols, allocator),
            }
        }?;
        self.set_ranks(index, ranks)
    }

    /// Ranks the symbols of the key at `index` directly from a cached ascending key permutation
    /// `sorted_keys` of `0..count`. Returns `false` without mutating ranks if `sorted_keys` is not
    /// a valid permutation of `0..count`.
    pub fn rank_from_sorted_order(
        &mut self,
        index: usize,
        sorted_keys: &[i32],
        count: usize,
    ) -> KernelResult<bool> {
        let allocator = self.allocator();
        let Some(ranks) = ranks_from_sorted_order(sorted_keys, count, allocator)? else {
            return Ok(false);
        };
        self.set_ranks(index, ranks)?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::dictionary::{Dictionary, Interner, NULL_KEY};
    use crate::kernel::expr::symbols::SymbolsDesc;

    fn bytes(units: &[u16]) -> Vec<u8> {
        units.iter().flat_map(|unit| unit.to_le_bytes()).collect()
    }

    /// Checks the ranks of `keys` in `symbols`, whose texts are `texts`, against their
    /// places in the sorted list of the texts that occur.
    fn check(
        symbols: &Symbols,
        texts: &[Option<&Vec<u16>>],
        keys: &[i32],
        tas: &TestAllocatorState,
    ) {
        let occurring = |key: usize| {
            let text = texts.get(key).copied().flatten();
            text.filter(|_| keys.contains(&(key as i32)))
        };
        let mut ordered: Vec<_> = (0..texts.len()).filter_map(occurring).collect();
        ordered.sort();
        ordered.dedup();
        // SAFETY: the dictionary lives.
        let ranks = unsafe { ranks(symbols, keys.iter().copied(), &tas.allocator()) }.unwrap();
        assert_eq!(ranks.len(), symbols.count() as usize);
        for (key, &rank) in ranks.iter().enumerate() {
            let expected = occurring(key).map(|text| ordered.binary_search(&text).unwrap() + 1);
            assert_eq!(rank as usize, expected.unwrap_or(0), "{key} of {keys:?}");
        }
    }

    #[test]
    fn ranks_follow_the_texts_of_the_keys_that_occur() {
        let tas = TestAllocatorState::new();
        let words = [
            "b",
            "",
            "abcd",
            "abc",
            "abcde",
            "abc\0",
            "a",
            "\u{e9}t\u{e9}",
            "\u{1F600}",
            "\u{FFFD}",
            "zebra",
            "abcdd",
        ];
        let texts: Vec<Vec<u16>> = words
            .iter()
            .map(|text| text.encode_utf16().collect())
            // halves of surrogate pairs, and texts that differ past the prefix of an entry
            .chain([vec![0xDC00], vec![0xD83D]])
            .chain((0..3_000).map(|i| {
                format!("a customer {}", i * 7 % 3_000)
                    .encode_utf16()
                    .collect()
            }))
            .collect();
        let dictionary = Dictionary::new(&tas.allocator()).unwrap();
        let mut interner = Interner::new(dictionary.clone());
        for text in &texts {
            interner.intern(&bytes(text)).unwrap();
        }
        let shared = Symbols::of(&dictionary);
        let ends = [-1, NULL_KEY, 5, 5, i32::MAX];
        let all: Vec<i32> = (0..shared.count() as i32).chain(ends).collect();
        let once: Vec<_> = texts.iter().map(Some).collect();
        for keys in [&all[..], &[3, NULL_KEY, 1, 3, 11, 1], &[1], &[]] {
            check(&shared, &once, keys, &tas);
        }

        // the texts in one piece, each twice, and NULL in between
        let twice: Vec<_> = once
            .iter()
            .copied()
            .chain([None, None])
            .chain(once.iter().copied())
            .collect();
        let (mut offsets, mut values) = (Vec::new(), Vec::new());
        for text in &twice {
            offsets.push(values.len() as u64);
            values.extend(text.map_or(-1, |text| text.len() as i32).to_le_bytes());
            values.extend(bytes(text.map_or(&[], |text| &text[..])));
        }
        let symbols = Symbols::new(SymbolsDesc {
            offsets: offsets.as_ptr() as u64,
            values: values.as_ptr() as u64,
            values_size: values.len() as u64,
            count: offsets.len() as i32,
            ..SymbolsDesc::default()
        })
        .unwrap();
        let count = texts.len() as i32;
        let all: Vec<i32> = (0..symbols.count() as i32).rev().collect();
        for keys in [
            &all[..],
            &[count, count + 4, 4, 2, count + 1],
            &[count, count + 1],
        ] {
            check(&symbols, &twice, keys, &tas);
        }
    }

    #[test]
    fn ranks_from_sorted_order_inverts_permutation_and_rejects_malformed() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        // Sorted keys [2, 0, 3, 1] -> key 2 has rank 1, key 0 rank 2, key 3 rank 3, key 1 rank 4.
        let ranks = ranks_from_sorted_order(&[2, 0, 3, 1], 4, &alloc)
            .unwrap()
            .unwrap();
        assert_eq!(&ranks[..], &[2, 4, 1, 3]);

        // Empty permutation succeeds.
        assert_eq!(
            &ranks_from_sorted_order(&[], 0, &alloc).unwrap().unwrap()[..],
            &[] as &[u32]
        );
        // Wrong length, duplicate key, negative key, and out-of-range key return Ok(None).
        assert!(ranks_from_sorted_order(&[0, 1], 3, &alloc)
            .unwrap()
            .is_none());
        assert!(ranks_from_sorted_order(&[0, 1, 1], 3, &alloc)
            .unwrap()
            .is_none());
        assert!(ranks_from_sorted_order(&[0, -1, 2], 3, &alloc)
            .unwrap()
            .is_none());
        assert!(ranks_from_sorted_order(&[0, 1, 3], 3, &alloc)
            .unwrap()
            .is_none());
        drop(ranks);
        drop(alloc);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn ranks_all_matches_ranks_on_duplicates_nulls_and_empty() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // Empty dictionary
        let empty = Symbols::new(SymbolsDesc::default()).unwrap();
        let r_empty = unsafe { ranks_all(&empty, &alloc) }.unwrap();
        assert!(r_empty.is_empty());

        // Duplicates + NULLs + surrogates + > BATCH_ROWS entries
        let mut texts: Vec<Option<Vec<u16>>> = vec![
            Some("zebra".encode_utf16().collect()),
            None,
            Some("".encode_utf16().collect()),
            Some("alpha".encode_utf16().collect()),
            Some(vec![0xDC00]),
            Some(vec![0xD83D]),
            Some("alpha".encode_utf16().collect()),
            None,
        ];
        for i in 0..2_500 {
            texts.push(Some(
                format!("sym_{:05}", (i * 97) % 1_200)
                    .encode_utf16()
                    .collect(),
            ));
        }
        let (mut offsets, mut values) = (Vec::new(), Vec::new());
        for text in &texts {
            offsets.push(values.len() as u64);
            values.extend(text.as_ref().map_or(-1, |t| t.len() as i32).to_le_bytes());
            if let Some(t) = text {
                values.extend(bytes(t));
            }
        }
        let symbols = Symbols::new(SymbolsDesc {
            offsets: offsets.as_ptr() as u64,
            values: values.as_ptr() as u64,
            values_size: values.len() as u64,
            count: offsets.len() as i32,
            ..SymbolsDesc::default()
        })
        .unwrap();
        let exp = unsafe { ranks(&symbols, 0..symbols.count() as i32, &alloc) }.unwrap();
        let got = unsafe { ranks_all(&symbols, &alloc) }.unwrap();
        assert_eq!(&got[..], &exp[..]);

        drop((r_empty, exp, got, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
