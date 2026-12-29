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

//! Rows that a PARTITION BY spreads: each driver writes what the calls read of its batches, or
//! the [entries](crate::kernel::window::operator::totals) of the keys, to a row store, by the
//! hash of their partition key.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::View;
use crate::kernel::key_columns::{is_pair, with_word, KeyForm, KeyReader, StoredWord};
use crate::kernel::key_spec::KeySpec;
use crate::kernel::partition::{Partitioning, Spread};
use crate::kernel::row_store::{pack_inline_text, scatter, MAX_INLINE_TEXT_BYTES};
use crate::kernel::simd::Tier;
use crate::kernel::window::operator::batches::Batch;
use crate::kernel::window::operator::spec::WindowSpec;

/// The rows of one driver.
pub(super) struct OwnRows {
    pub spread: Spread,
    /// The address of each entry, in the order in which they came.
    pub entries: AcVec<u64>,
}

impl OwnRows {
    pub fn new(allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            spread: Spread::new(allocator),
            entries: AcVec::new_in(allocator.clone()),
        })
    }

    /// Makes a row for each key of a batch, writes the keys and the tokens from `first_token` on,
    /// and sets `addresses` to those of the rows.
    ///
    /// # Safety
    /// `keys` has hashes and values that are still readable, of the keys `own`.
    pub unsafe fn add(
        &mut self,
        spec: &WindowSpec,
        own: &KeySpec,
        partitioning: Partitioning,
        keys: &mut KeyReader,
        first_token: u64,
        addresses: &mut [u64],
    ) -> KernelResult<()> {
        let stride = spec.layout.stride();
        self.spread
            .place(partitioning, keys.hashes(), stride, addresses)?;
        let field = spec.token();
        let field =
            field.ok_or_else(|| KernelError::invalid("a row of an input without tokens"))?;
        let offset = spec.layout.field(field)?.offset;
        with_word!(own.shape.form(), W => {
            let rows = keys.words().iter().zip(first_token..).zip(addresses.iter());
            for ((&word, token), &row) in rows {
                // SAFETY: the row starts with a `W`, has a token, and is the driver's own.
                unsafe {
                    (row as *mut W).write_unaligned(W::of(word));
                    ((row as usize + offset) as *mut u64).write_unaligned(token);
                }
            }
        });
        // SAFETY: the rows are the driver's own, and start as those of a table of the keys.
        unsafe { put_values(own, keys, addresses) }
    }

    /// Writes the values of a field of the rows at `addresses`.
    ///
    /// # Safety
    /// They are rows of the driver, one for each value.
    pub unsafe fn put(
        &mut self,
        spec: &WindowSpec,
        field: usize,
        values: &Vector,
        addresses: &[u64],
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { scatter(values, spec.layout.field(field)?, addresses) }
    }

    /// Makes an entry for each of `hashes`, those of their keys, and returns the addresses.
    pub fn add_entries(
        &mut self,
        spec: &WindowSpec,
        partitioning: Partitioning,
        hashes: &[u64],
    ) -> KernelResult<&[u64]> {
        let (known, stride) = (self.entries.len(), spec.layout.stride());
        self.entries.resize(known + hashes.len(), 0)?;
        let new = &mut self.entries[known..];
        self.spread.place(partitioning, hashes, stride, new)?;
        Ok(new)
    }

    /// Moves the rows, which are in one buffer, into those of their partitions. `batches` are
    /// all of the driver.
    pub fn split(
        &mut self,
        spec: &WindowSpec,
        partitioning: Partitioning,
        tier: Tier,
        batches: &[Batch],
    ) -> KernelResult<()> {
        let Some(own) = &spec.keys else {
            return Ok(());
        };
        // SAFETY: the batches of the driver have the addresses of its rows, and nobody else
        // knows them yet.
        let of_rows = batches
            .iter()
            .flat_map(|batch| unsafe { batch.addresses_mut() });
        let mut addresses = self.entries.iter_mut().chain(of_rows);
        let stride = spec.layout.stride();
        self.spread.split(
            partitioning,
            own.shape.form(),
            tier,
            stride,
            #[inline(always)]
            |_, to| {
                // the rows move in the order in which they came
                if let Some(address) = addresses.next() {
                    *address = to;
                }
                Ok(())
            },
        )
    }
}

/// Writes the values of the keys behind their words, to rows that start as those of a table of
/// such keys. The texts stay where they are.
///
/// # Safety
/// `keys` has read the keys `own` of a batch, and there is a row at each of `addresses` that
/// nobody else uses, one for each of its rows.
pub(super) unsafe fn put_values(
    own: &KeySpec,
    keys: &mut KeyReader,
    addresses: &[u64],
) -> KernelResult<()> {
    if own.shape.form() != KeyForm::Hash {
        return Ok(());
    }
    if is_pair(&own.layout) {
        // whoever compares such keys looks at the bytes that no value takes, too
        for &row in addresses {
            // SAFETY: the row starts with the word and 16 bytes for the values.
            unsafe { ((row + 8) as *mut [u64; 2]).write_unaligned([0; 2]) };
        }
    }
    for (at, key) in keys.columns_mut().iter().enumerate() {
        let field = own.layout.field(at)?;
        if own.layout.uses_inline_text(field.ty) {
            let views = key.vector().values::<View>()?;
            let offset = field.offset;
            for (&view, &row) in views.iter().zip(addresses) {
                let stored = if view.size(field.ty) <= MAX_INLINE_TEXT_BYTES {
                    // SAFETY: `view` is a readable text of `field.ty` with `size <= 12`.
                    unsafe { pack_inline_text(view, field.ty) }
                } else {
                    view
                };
                // SAFETY: `row + offset` is a writable `View` slot in the driver's own row.
                unsafe { ((row as usize + offset) as *mut View).write_unaligned(stored) };
            }
        } else {
            // SAFETY: forwarded to the caller.
            unsafe { scatter(key.vector(), field, addresses) }?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::tests::layouts::{utf16, Column};
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::key_columns::{StoredKeys, SymbolKeys};
    use crate::kernel::key_map::KeyMap;
    use crate::kernel::simd::Isa;

    /// Pins `put_values` inline-text packing across `NULL`, empty, `1..=4`, `5..=12`, and `>12`
    /// byte `VARCHAR` and `STRING` partition keys coming from distinct input buffer addresses.
    /// Without `pack_inline_text`, word 1 carries distinct pointers for `5..=12`-byte keys and
    /// `KeyMap::number` splits identical keys into distinct partitions.
    #[test]
    fn put_values_packs_inline_text_keys_across_distinct_batch_buffers() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        let varchar_keys: Vec<Option<Vec<u8>>> = [None, Some(Vec::new())]
            .into_iter()
            .chain((1..=13usize).map(|len| Some((0..len).map(|i| b'a' + (i as u8)).collect())))
            .chain([Some(b"longer_varchar_partition_key_12345".to_vec())])
            .collect();
        let string_keys: Vec<Option<Vec<u8>>> = [None, Some(utf16(""))]
            .into_iter()
            .chain((1..=8usize).map(|chars| {
                let s: String = (0..chars).map(|i| (b'a' + (i as u8)) as char).collect();
                Some(utf16(&s))
            }))
            .chain([Some(utf16("longer_string_partition_key"))])
            .collect();

        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else { continue };

            // VARCHAR (native + Parquet slice): NULL, "", 1..=13 bytes (1..=4, 5..=12 inline;
            // 13 and 34 bytes out-of-line) from distinct batch buffers.
            for (kind, batch_a, batch_b) in [
                (
                    "varchar",
                    Column::varchar(&varchar_keys),
                    Column::varchar(&varchar_keys),
                ),
                (
                    "varchar_slice",
                    Column::slices(&varchar_keys),
                    Column::slices(&varchar_keys),
                ),
            ] {
                let own = KeySpec::new(&[(0, SqlType::VARCHAR)], &alloc).unwrap();
                let mut reader = KeyReader::new(&own.shape, &alloc).unwrap();
                let mut map = KeyMap::new(&own.shape, tier, &alloc).unwrap();
                let mut stored = StoredKeys::new(own.shape.form(), &alloc);
                let stride = own.layout.stride();
                let rows = varchar_keys.len();

                let mut store_a = vec![0u64; (rows * stride).div_ceil(8)];
                let mut store_b = vec![0u64; (rows * stride).div_ceil(8)];
                let addrs_a: Vec<u64> = (0..rows)
                    .map(|r| store_a.as_mut_ptr() as u64 + (r * stride) as u64)
                    .collect();
                let addrs_b: Vec<u64> = (0..rows)
                    .map(|r| store_b.as_mut_ptr() as u64 + (r * stride) as u64)
                    .collect();

                for (col, addrs) in [(&batch_a, &addrs_a), (&batch_b, &addrs_b)] {
                    let descs = [col.desc()];
                    // SAFETY: `descs` and `addrs` are valid for the call.
                    unsafe {
                        let err = reader
                            .read(
                                &own.shape,
                                &descs,
                                &own.columns,
                                rows,
                                SymbolKeys::Own,
                                tier,
                            )
                            .unwrap();
                        assert!(err.is_none());
                        with_word!(own.shape.form(), W => {
                            for (&word, &row) in reader.words().iter().zip(addrs.iter()) {
                                (row as *mut W).write_unaligned(W::of(word));
                            }
                        });
                        put_values(&own, &mut reader, addrs).unwrap();
                    }
                }

                // Inline keys (NULL, "", 1..=12 bytes) must pack identical canonical slots
                // regardless of which batch buffer held the input bytes.
                let field_offset = own.layout.field(0).unwrap().offset;
                for (r, key) in varchar_keys.iter().enumerate() {
                    if key
                        .as_ref()
                        .is_none_or(|b| b.len() <= MAX_INLINE_TEXT_BYTES)
                    {
                        // SAFETY: `addrs_a[r]` and `addrs_b[r]` hold initialized rows.
                        let (va, vb) = unsafe {
                            (
                                ((addrs_a[r] as usize + field_offset) as *const View)
                                    .read_unaligned(),
                                ((addrs_b[r] as usize + field_offset) as *const View)
                                    .read_unaligned(),
                            )
                        };
                        assert_eq!(
                            (va.head(), va.address()),
                            (vb.head(), vb.address()),
                            "{kind} row {r} slot differs isa={}",
                            isa.name()
                        );
                    }
                }

                let mut nums_a = vec![0u32; rows];
                let mut nums_b = vec![0u32; rows];
                // SAFETY: `store_a` and `store_b` remain live and hold packed rows of `own.layout`.
                unsafe {
                    stored.read(store_a.as_ptr() as u64, stride, rows).unwrap();
                    map.number(&mut stored, &mut nums_a).unwrap();
                    stored.read(store_b.as_ptr() as u64, stride, rows).unwrap();
                    map.number(&mut stored, &mut nums_b).unwrap();
                }
                assert_eq!(map.len(), rows, "{kind} split isa={}", isa.name());
                assert_eq!(nums_a, nums_b, "{kind} numbers isa={}", isa.name());
            }

            // STRING (UTF-16LE: NULL, "", 2..=12 bytes inline; 14, 16, 54 bytes out-of-line)
            {
                let own = KeySpec::new(&[(0, SqlType::STRING)], &alloc).unwrap();
                let mut reader = KeyReader::new(&own.shape, &alloc).unwrap();
                let mut map = KeyMap::new(&own.shape, tier, &alloc).unwrap();
                let mut stored = StoredKeys::new(own.shape.form(), &alloc);
                let stride = own.layout.stride();
                let rows = string_keys.len();

                let batch_a = Column::strings(&string_keys);
                let batch_b = Column::strings(&string_keys);

                let mut store_a = vec![0u64; (rows * stride).div_ceil(8)];
                let mut store_b = vec![0u64; (rows * stride).div_ceil(8)];
                let addrs_a: Vec<u64> = (0..rows)
                    .map(|r| store_a.as_mut_ptr() as u64 + (r * stride) as u64)
                    .collect();
                let addrs_b: Vec<u64> = (0..rows)
                    .map(|r| store_b.as_mut_ptr() as u64 + (r * stride) as u64)
                    .collect();

                for (col, addrs) in [(&batch_a, &addrs_a), (&batch_b, &addrs_b)] {
                    let descs = [col.desc()];
                    // SAFETY: `descs` and `addrs` are valid for the call.
                    unsafe {
                        let err = reader
                            .read(
                                &own.shape,
                                &descs,
                                &own.columns,
                                rows,
                                SymbolKeys::Own,
                                tier,
                            )
                            .unwrap();
                        assert!(err.is_none());
                        with_word!(own.shape.form(), W => {
                            for (&word, &row) in reader.words().iter().zip(addrs.iter()) {
                                (row as *mut W).write_unaligned(W::of(word));
                            }
                        });
                        put_values(&own, &mut reader, addrs).unwrap();
                    }
                }

                let field_offset = own.layout.field(0).unwrap().offset;
                for (r, key) in string_keys.iter().enumerate() {
                    if key
                        .as_ref()
                        .is_none_or(|b| b.len() <= MAX_INLINE_TEXT_BYTES)
                    {
                        // SAFETY: `addrs_a[r]` and `addrs_b[r]` hold initialized rows.
                        let (va, vb) = unsafe {
                            (
                                ((addrs_a[r] as usize + field_offset) as *const View)
                                    .read_unaligned(),
                                ((addrs_b[r] as usize + field_offset) as *const View)
                                    .read_unaligned(),
                            )
                        };
                        assert_eq!(
                            (va.head(), va.address()),
                            (vb.head(), vb.address()),
                            "string row {r} slot differs isa={}",
                            isa.name()
                        );
                    }
                }

                let mut nums_a = vec![0u32; rows];
                let mut nums_b = vec![0u32; rows];
                // SAFETY: `store_a` and `store_b` remain live and hold packed rows of `own.layout`.
                unsafe {
                    stored.read(store_a.as_ptr() as u64, stride, rows).unwrap();
                    map.number(&mut stored, &mut nums_a).unwrap();
                    stored.read(store_b.as_ptr() as u64, stride, rows).unwrap();
                    map.number(&mut stored, &mut nums_b).unwrap();
                }
                assert_eq!(map.len(), rows, "string split isa={}", isa.name());
                assert_eq!(nums_a, nums_b, "string numbers isa={}", isa.name());
            }
        }
    }
}
