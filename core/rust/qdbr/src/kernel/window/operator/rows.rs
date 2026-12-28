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
use crate::kernel::key_columns::{is_pair, with_word, KeyForm, KeyReader, StoredWord};
use crate::kernel::key_spec::KeySpec;
use crate::kernel::partition::{Partitioning, Spread};
use crate::kernel::row_store::scatter;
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
        // SAFETY: forwarded to the caller.
        unsafe { scatter(key.vector(), own.layout.field(at)?, addresses) }?;
    }
    Ok(())
}
