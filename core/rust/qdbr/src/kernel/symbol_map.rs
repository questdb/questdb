/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

//! The keys of the texts in the symbol map of a table, which the files of the map tell.
//!
//! Beside the texts, a symbol map has an index: for each hash of a text the keys that have it.
//! So a kernel that looks up the texts of another dictionary builds nothing and takes no memory,
//! however many keys the map has, and a query that needs one key reads what belongs to that one.

use crate::kernel::bitmap_index::{BitmapIndex, Direction, List};
use crate::kernel::boundary::assert_layout;
use crate::kernel::dictionary::{GROUP, NULL_KEY};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::view::{Encoding, Utf16};
use std::sync::atomic::{AtomicU64, Ordering};

/// The index has the place of a key's offset in the file of offsets, see
/// `SymbolMapWriter.keyToOffset`, which starts with a header of this size.
const HEADER_SIZE: u64 = 64;
/// The bits of a hash that count, see `Hash.boundedHash`.
const HASH_BITS: u32 = 0x0FFF_FFFF;

/// The dictionary of a SYMBOL column of a table and its index, as Java describes them.
#[repr(C)]
#[derive(Copy, Clone, Debug, Default)]
pub struct SymbolMapDesc {
    /// The address of the [`SymbolsDesc`](crate::kernel::expr::symbols::SymbolsDesc), or 0 for a
    /// column that is no SYMBOL.
    pub symbols: u64,
    /// The places of the keys of each hash.
    pub index: BitmapIndex,
    /// The largest hash, a power of 2 less one.
    pub last_hash: u64,
}

// NativeTimeJoins.java writes or reads it at these places.
assert_layout!(SymbolMapDesc, 64, symbols = 0, index = 8, last_hash = 56);

/// The symbol map of a table, by text.
pub struct SymbolMap {
    symbols: Symbols,
    index: BitmapIndex,
    last_hash: u32,
}

impl SymbolMap {
    /// The map that `desc` describes, or `None` for a column that is no SYMBOL.
    ///
    /// # Safety
    /// The descriptor describes mapped files, for as long as the map lives.
    pub unsafe fn at(desc: &SymbolMapDesc) -> KernelResult<Option<Self>> {
        // SAFETY: forwarded to the caller.
        let Some(symbols) = unsafe { Symbols::at(desc.symbols) }? else {
            return Ok(None);
        };
        if symbols.count() > 0 && (desc.index.key_count == 0 || desc.last_hash == 0) {
            return Err(KernelError::invalid("a symbol map without its index"));
        }
        desc.index.validate()?;
        if desc.last_hash > HASH_BITS as u64
            || (desc.last_hash > 0 && !(desc.last_hash + 1).is_power_of_two())
        {
            return Err(KernelError::invalid(
                "a symbol map with an invalid hash mask",
            ));
        }
        let (index, last_hash) = (desc.index, desc.last_hash as u32);
        Ok(Some(Self { symbols, index, last_hash }))
    }

    pub fn symbols(&self) -> &Symbols {
        &self.symbols
    }

    /// Writes the key of each text, given by its UTF-16 units: [`NULL_KEY`] for NULL, and
    /// `missing` for one that the map lacks. Each step of a search most likely misses the caches
    /// in a large map, so a group of texts goes through them together.
    pub fn find_all(
        &self,
        texts: &[Option<&[u8]>],
        keys: &mut [i32],
        missing: i32,
    ) -> KernelResult<()> {
        let count = self.symbols.count() as u64;
        for (texts, keys) in texts.chunks(GROUP).zip(keys.chunks_mut(GROUP)) {
            let n = texts.len();
            let mut lists = [0i32; GROUP];
            for (list, text) in lists.iter_mut().zip(texts) {
                *list = text.map_or(0, |units| self.list_of(units));
                self.index.prefetch_entry(*list);
            }
            let lists = &lists[..n];
            let mut heads = [List::default(); GROUP];
            let heads = &mut heads[..n];
            let mut firsts = [-1i32; GROUP];
            let firsts = &mut firsts[..n];
            // SAFETY: the files are mapped, here and below.
            unsafe {
                self.index.oldest_batch(lists, heads);
                for head in heads.iter() {
                    if head.count > 0 {
                        self.index.prefetch(head, Direction::OldestFirst);
                    }
                }
                for (first, head) in firsts.iter_mut().zip(heads.iter()) {
                    let key = self
                        .index
                        .rows(head, Direction::OldestFirst)
                        .and_then(<[AtomicU64]>::first)
                        .map_or(-1, |place| {
                            let k = key_at(place.load(Ordering::Relaxed));
                            if k < count {
                                k as i32
                            } else {
                                -1
                            }
                        });
                    *first = key;
                    self.symbols.prefetch(key);
                }
                for &key in firsts.iter() {
                    self.symbols.prefetch_text(key);
                }
            }
            for (((text, key), &head), &first) in
                texts.iter().zip(keys).zip(heads.iter()).zip(firsts.iter())
            {
                *key = match text {
                    None => NULL_KEY,
                    Some(_) if first < 0 => missing,
                    Some(units) => {
                        // SAFETY: `0 <= first < count` and the texts live as long as the map.
                        let text = unsafe { self.symbols.text(first)?.units::<Utf16>() };
                        if Utf16::bytes(text) == *units {
                            first
                        } else if head.count > 1 {
                            self.find_after_first(units, head)?.unwrap_or(missing)
                        } else {
                            missing
                        }
                    }
                };
            }
        }
        Ok(())
    }

    /// The list in the index with the keys that have the hash of a text.
    fn list_of(&self, units: &[u8]) -> i32 {
        (hash_of(units.as_chunks().0) & self.last_hash) as i32
    }

    /// Searches a hash bucket after its first entry has already been checked and did not match.
    #[cold]
    fn find_after_first(&self, units: &[u8], mut list: List) -> KernelResult<Option<i32>> {
        let Self { symbols, index, .. } = self;
        let direction = Direction::OldestFirst;
        let count = symbols.count() as u64;
        // SAFETY: the files are mapped, here and below.
        if let Some(places) = unsafe { index.rows(&list, direction) } {
            for place in places.iter().skip(1) {
                let key = key_at(place.load(Ordering::Relaxed));
                if key >= count {
                    return Ok(None);
                }
                // SAFETY: the texts are there as long as the map.
                let text = unsafe { symbols.text(key as i32)?.units::<Utf16>() };
                if Utf16::bytes(text) == units {
                    return Ok(Some(key as i32));
                }
            }
            unsafe { index.advance(&mut list, direction) };
        }
        while let Some(places) = unsafe { index.rows(&list, direction) } {
            for place in places {
                let key = key_at(place.load(Ordering::Relaxed));
                if key >= count {
                    // a writer added it, and those behind it, after the snapshot of the query
                    return Ok(None);
                }
                // SAFETY: the texts are there as long as the map.
                let text = unsafe { symbols.text(key as i32)?.units::<Utf16>() };
                if Utf16::bytes(text) == units {
                    return Ok(Some(key as i32));
                }
            }
            unsafe { index.advance(&mut list, direction) };
        }
        Ok(None)
    }
}

/// The key that the index has as `place`.
fn key_at(place: u64) -> u64 {
    place.wrapping_sub(HEADER_SIZE) / size_of::<u64>() as u64
}

/// `Hash.boundedHash` of a text, but for the size of the map.
fn hash_of(units: &[[u8; 2]]) -> u32 {
    let next = |hash: u32, &unit: &[u8; 2]| {
        let unit = u16::from_le_bytes(unit) as u32;
        hash.wrapping_mul(31).wrapping_add(unit)
    };
    units.iter().fold(0, next) & HASH_BITS
}

#[cfg(test)]
pub mod files {
    use super::{hash_of, SymbolMapDesc, HEADER_SIZE};
    use crate::kernel::bitmap_index::files::Files;
    use crate::kernel::bitmap_index::BitmapIndex;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    /// The index of a symbol map.
    pub struct Index {
        files: Files,
        last_hash: u32,
    }

    impl Index {
        /// The index of `texts`, the UTF-16 bytes of each key.
        pub fn new<'a>(texts: impl ExactSizeIterator<Item = &'a [u8]>, seed: u64) -> Self {
            let rng = &mut StdRng::seed_from_u64(seed);
            // from about one text per hash to many
            let hashes = (texts.len() >> rng.random_range(0..4)).next_power_of_two();
            let last_hash = hashes.max(2) as u32 - 1;
            let mut lists = vec![vec![]; last_hash as usize + 1];
            for (key, text) in (0..).zip(texts) {
                let hash = hash_of(text.as_chunks().0) & last_hash;
                lists[hash as usize].push(HEADER_SIZE + key * 8);
            }
            Self { files: Files::new(&lists, 4, rng), last_hash }
        }

        /// The map of the dictionary at `symbols`.
        pub fn desc(&self, symbols: u64) -> SymbolMapDesc {
            let index: BitmapIndex = self.files.index(0);
            SymbolMapDesc { symbols, index, last_hash: self.last_hash as u64 }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::expr::symbols::SymbolsDesc;
    use crate::kernel::expr::tests::layouts::utf16;
    use crate::kernel::fixtures::Dictionary;
    use crate::kernel::test_seed;

    /// The hashes are those of `String.hashCode()`.
    #[test]
    fn a_text_has_the_hash_that_java_gives_it() {
        let hash = |text: &str| hash_of(utf16(text).as_chunks().0);
        assert_eq!(hash(""), 0);
        assert_eq!(hash("a"), 97);
        assert_eq!(hash("AAPL"), 2_001_436 & HASH_BITS);
        assert_eq!(hash("\u{ffff}\u{ffff}\u{ffff}"), (65_535 * 993) & HASH_BITS);
        assert_eq!(
            hash("a longer text"),
            java_hash("a longer text") & HASH_BITS
        );
    }

    fn java_hash(text: &str) -> u32 {
        let units: Vec<u16> = text.encode_utf16().collect();
        let powers = (0..units.len() as u32).rev().map(|n| 31u32.wrapping_pow(n));
        let parts = units.iter().zip(powers);
        parts.fold(0, |sum: u32, (&unit, power)| {
            sum.wrapping_add(power.wrapping_mul(unit as u32))
        })
    }

    #[test]
    fn a_map_finds_the_keys_of_its_snapshot() {
        let texts: Vec<_> = (0..300).map(|n| utf16(&format!("text {n}"))).collect();
        let dictionary = Dictionary::new(texts.clone(), 1);
        for (seed, count) in (test_seed()..).zip([0, 1, 5, 299, 300]) {
            // the index has the keys that a writer added since
            let index = files::Index::new(texts.iter().map(Vec::as_slice), seed);
            let snapshot = SymbolsDesc { count, ..*dictionary.desc };
            // SAFETY: the dictionary and the index live to the end of the test.
            unsafe {
                let map = SymbolMap::at(&index.desc(&raw const snapshot as u64));
                let map = map.unwrap().unwrap();
                let all = Symbols::at(dictionary.address()).unwrap().unwrap();
                let keys: Vec<u32> = (0..=300).collect();
                let (mut texts, mut found) = ([None; 301], [0; 301]);
                all.units_of(&keys, &mut texts).unwrap();
                map.find_all(&texts, &mut found, -1).unwrap();
                let expected = (0..300).map(|key| if key < count { key } else { -1 });
                assert!(
                    found.into_iter().eq(expected.chain([NULL_KEY])),
                    "{seed} {count}"
                );
                let other = Dictionary::new(vec![utf16("no text"), utf16("")], 2);
                let other = Symbols::at(other.address()).unwrap().unwrap();
                let (mut texts, mut found) = ([None; 2], [0; 2]);
                other.units_of(&[0, 1], &mut texts).unwrap();
                map.find_all(&texts, &mut found, -7).unwrap();
                assert_eq!(found, [-7; 2]);
            }
        }
    }

    #[test]
    fn a_map_needs_its_index() {
        let dictionary = Dictionary::new(vec![utf16("a")], 1);
        let mut desc = SymbolMapDesc::default();
        // SAFETY: the dictionary lives to the end of the test.
        unsafe {
            assert!(SymbolMap::at(&desc).unwrap().is_none());
            desc.symbols = dictionary.address();
            let error = SymbolMap::at(&desc).err().unwrap();
            assert_eq!(error.message(), "a symbol map without its index");
        }
    }

    #[test]
    fn rejects_malformed_symbol_map_descriptors() {
        let texts = vec![utf16("alpha"), utf16("beta")];
        let dictionary = Dictionary::new(texts.clone(), 1);
        let index = files::Index::new(texts.iter().map(Vec::as_slice), 7);
        let valid = index.desc(dictionary.address());

        let cases = [
            (
                SymbolMapDesc {
                    index: BitmapIndex { entries: 0, ..valid.index },
                    ..valid
                },
                "a symbol map without index entries",
            ),
            (
                SymbolMapDesc {
                    index: BitmapIndex { blocks: 0, ..valid.index },
                    ..valid
                },
                "a symbol map without index blocks",
            ),
            (
                SymbolMapDesc { last_hash: HASH_BITS as u64 + 1, ..valid },
                "a symbol map with an invalid hash mask",
            ),
            (
                SymbolMapDesc { last_hash: 6, ..valid },
                "a symbol map with an invalid hash mask",
            ),
            (
                SymbolMapDesc {
                    index: BitmapIndex { block_mask: u64::MAX, ..valid.index },
                    ..valid
                },
                "a symbol map with an invalid block mask",
            ),
            (
                SymbolMapDesc {
                    index: BitmapIndex { block_mask: 5, ..valid.index },
                    ..valid
                },
                "a symbol map with an invalid block mask",
            ),
        ];
        // SAFETY: `dictionary` and `index` stay alive through the test.
        unsafe {
            assert!(SymbolMap::at(&valid).unwrap().is_some());
            for (bad, expected) in cases {
                let err = SymbolMap::at(&bad).err().unwrap();
                assert_eq!(err.message(), expected);
            }
        }
    }

    #[test]
    fn find_after_first_handles_collisions_multi_block_cutoff_unmapped_and_utf16_edges() {
        use crate::kernel::bitmap_index::files::Files;
        use rand::rngs::StdRng;
        use rand::SeedableRng;

        // Include empty string "", 4-byte UTF-16 surrogates, and enough texts to span 3 blocks
        // (block size = 2) inside a single colliding hash bucket (last_hash = 1 -> bucket 0 or 1).
        let raw_texts = [
            "",
            "\u{1F600}",
            "\u{10400}pair",
            "k0",
            "k2",
            "k4",
            "k6",
            "k8",
            "k10",
            "k12",
            "k14",
        ];
        let texts: Vec<Vec<u8>> = raw_texts.iter().map(|s| utf16(s)).collect();
        let dictionary = Dictionary::new(texts.clone(), 1);
        let last_hash = 1u32;
        let mut lists = vec![vec![]; last_hash as usize + 1];
        for (key, text) in texts.iter().enumerate() {
            let hash = (hash_of(text.as_chunks().0) & last_hash) as usize;
            lists[hash].push(HEADER_SIZE + key as u64 * 8);
        }
        // Ensure at least one bucket has >= 5 entries so block=2 spans 3+ blocks.
        assert!(lists.iter().any(|l| l.len() >= 5));
        let mut rng = StdRng::seed_from_u64(3);
        let files = Files::new(&lists, 2, &mut rng);

        // 1. Full snapshot: match every entry across all blocks + unmatched + NULL
        let full_desc = SymbolMapDesc {
            symbols: dictionary.address(),
            index: files.index(0),
            last_hash: last_hash as u64,
        };
        let unmatched = utf16("not-present-\u{1F680}");
        let mut query: Vec<Option<&[u8]>> = texts.iter().map(|t| Some(t.as_slice())).collect();
        query.push(Some(unmatched.as_slice()));
        query.push(None);
        let mut out = vec![0i32; query.len()];
        // SAFETY: `dictionary` and `files` live to the end of the test.
        unsafe {
            let map = SymbolMap::at(&full_desc).unwrap().unwrap();
            map.find_all(&query, &mut out, -9).unwrap();
        }
        let mut expected: Vec<i32> = (0..texts.len() as i32).collect();
        expected.push(-9);
        expected.push(NULL_KEY);
        assert_eq!(out, expected);

        // 2. Snapshot cutoff: only first 4 symbols visible; later keys in colliding blocks must return missing
        let cut = 4i32;
        let snapshot = SymbolsDesc { count: cut, ..*dictionary.desc };
        let cut_desc = SymbolMapDesc {
            symbols: &raw const snapshot as u64,
            index: files.index(0),
            last_hash: last_hash as u64,
        };
        // SAFETY: `snapshot`, `dictionary`, and `files` live to the end of the test.
        unsafe {
            let map = SymbolMap::at(&cut_desc).unwrap().unwrap();
            map.find_all(&query, &mut out, -5).unwrap();
        }
        for (i, &got) in out.iter().enumerate() {
            let want = if i < cut as usize {
                i as i32
            } else if i == query.len() - 1 {
                NULL_KEY
            } else {
                -5
            };
            assert_eq!(got, want, "cutoff index {i}");
        }

        // 3. Unmapped tail (`blocks_size` truncated to only first block): no OOB, later blocks return missing
        let one_block_bytes = (files.index(0).block_mask + 3) * 8;
        let trunc_desc = SymbolMapDesc {
            symbols: dictionary.address(),
            index: BitmapIndex { blocks_size: one_block_bytes, ..files.index(0) },
            last_hash: last_hash as u64,
        };
        // SAFETY: `dictionary` and `files` live to the end of the test.
        unsafe {
            let map = SymbolMap::at(&trunc_desc).unwrap().unwrap();
            map.find_all(&query, &mut out, -3).unwrap();
        }
        assert_eq!(out[query.len() - 1], NULL_KEY);
        assert_eq!(out[query.len() - 2], -3);
        assert!(out[..texts.len()].contains(&-3));
    }
}
