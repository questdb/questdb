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

//! What one driver collects of the build side.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::pieces::columns_from;
use crate::kernel::expr::types::SqlType;
use crate::kernel::join::build::Build;
use crate::kernel::join::index::Index;
use crate::kernel::join::lay::Scratch;
use crate::kernel::join::places::PlacePartitions;
use crate::kernel::join::spec::JoinSpec;
use crate::kernel::key_columns::{
    with_word, FoldRange, KeyForm, KeyReader, Keys, StoredWord, SymbolKeys,
};
use crate::kernel::lists::{room_for, Excess, Renew};
use crate::kernel::partition::{Partitioning, Spread};
use crate::kernel::row_store::{scatter, ColumnReader, Failed, FailedCells, RowBuffer};
use crate::kernel::simd::{dispatch, KeyRange, Simd, SimdTask, Tier};
use crate::kernel::sort::run::Loop;
use crate::kernel::BATCH_ROWS;
use std::sync::Arc;

/// Out-of-line payload rows and their failed cells for wide builds (`JoinSpec::values`).
pub struct LinkedCollected {
    /// Payload rows, which never move.
    pub rows: RowBuffer,
    /// Failed cells keyed by payload row address.
    pub failed: FailedCells,
}

impl Renew for LinkedCollected {
    fn renew(&mut self, excess: &mut Excess) {
        self.rows.renew(excess);
        self.failed.renew(excess);
    }
}

/// The build rows of one driver.
pub struct Collected {
    pub rows: Spread,
    /// The texts of the rows.
    pub arena: Arena,
    /// The values that failed, by the address of their row, and the data of their
    /// errors.
    pub failed: FailedCells,
    pub errors: CellErrors,
    /// The rows whose key equals none, which no search finds, and their values that failed.
    pub apart: RowBuffer,
    pub apart_failed: FailedCells,
    /// Present only for wide builds (`JoinSpec::values.is_some()`) so narrow joins pay no size.
    pub values: Option<Box<LinkedCollected, QdbAllocator>>,
    /// The words of the keys, when they are integers.
    pub range: KeyRange,
    /// Whether all matchable keys collected by this driver arrived in non-decreasing `Ordered`
    /// place order (non-sentinel signed ascending, with sentinels if any appearing only at the
    /// end). Allows `Index::Ordered` builds to skip `split_by` (`join.md` F2).
    pub is_non_decreasing: bool,
    last_key: Option<i64>,
    has_seen_sentinel: bool,
    /// The keys of each SYMBOL key column that occurred, a bit for each.
    pub seen: AcVec<AcVec<u64>>,
}

/// It goes from its driver to the build, and from there to a driver of the next execution.
pub type Source = Box<Collected, QdbAllocator>;

impl Renew for Collected {
    fn renew(&mut self, excess: &mut Excess) {
        self.rows.renew(excess);
        self.arena.renew(excess);
        self.failed.renew(excess);
        self.errors.renew(excess);
        self.apart.renew(excess);
        self.apart_failed.renew(excess);
        if let Some(values) = &mut self.values {
            values.renew(excess);
        }
        self.range = KeyRange::EMPTY;
        self.is_non_decreasing = true;
        self.last_key = None;
        self.has_seen_sentinel = false;
        self.seen.iter_mut().for_each(|own| own.renew(excess));
    }
}

impl Collected {
    /// Total bulk memory currently held by this driver's collected rows, arena, and linked values.
    pub fn allocated_bytes(&self) -> usize {
        let linked = self.values.as_ref().map_or(0, |v| v.rows.allocated_bytes());
        self.rows.allocated_bytes() + self.arena.allocated() + self.apart.allocated_bytes() + linked
    }

    /// Releases all bulk row, arena, and linked-payload buffers held by this driver's collection.
    pub fn free(&mut self) {
        let mut excess = Excess::new(usize::MAX);
        self.renew(&mut excess);
    }

    pub fn boxed(spec: &JoinSpec, allocator: &QdbAllocator) -> KernelResult<Source> {
        let mut seen = AcVec::with_capacity_in(spec.keys.columns().len(), allocator.clone())?;
        seen.resize_with(spec.keys.columns().len(), || {
            AcVec::new_in(allocator.clone())
        })?;
        let values = if spec.values.is_some() {
            Some(Box::try_new_in(
                LinkedCollected {
                    rows: RowBuffer::new(allocator),
                    failed: FailedCells::new(allocator),
                },
                allocator.clone(),
            )?)
        } else {
            None
        };
        let collected = Self {
            rows: Spread::new(allocator),
            arena: Arena::new(allocator.clone()),
            failed: FailedCells::new(allocator),
            errors: CellErrors::new(allocator.clone()),
            apart: RowBuffer::new(allocator),
            apart_failed: FailedCells::new(allocator),
            values,
            range: KeyRange::EMPTY,
            is_non_decreasing: true,
            last_key: None,
            has_seen_sentinel: false,
            seen,
        };
        Ok(Box::try_new_in(collected, allocator.clone())?)
    }
}

/// What tells the partition of a row.
pub enum Split {
    ByHash(Partitioning),
    ByPlace(PlacePartitions),
}

/// Moves `rows` into the buffers of their partitions. Returns their failed values, which are
/// `failed`, sorted, by their new address.
pub fn split(
    spec: &JoinSpec,
    by: Split,
    rows: &mut Spread,
    failed: &FailedCells,
    tier: Tier,
) -> KernelResult<FailedCells> {
    let mut own = FailedCells::new(failed.allocator());
    let has_failed = !failed.is_empty();
    let moved = #[inline(always)]
    |from, to| {
        if has_failed {
            move_failed(failed, from, to, &mut own)
        } else {
            Ok(())
        }
    };
    let (form, stride) = (spec.keys.form(), spec.layout.stride());
    match by {
        Split::ByHash(partitioning) => rows.split(partitioning, form, tier, stride, moved)?,
        Split::ByPlace(parts) => with_word!(form, W => {
            // SAFETY: the rows are written and start with their word.
            let part_of = |start, len, own: &mut _| unsafe {
                dispatch(
                    tier,
                    Loop(
                        #[inline(always)]
                        || parts.of_rows::<W>(start, stride, len, own),
                    ),
                )
            };
            rows.split_by(parts.count(), stride, tier, part_of, moved)?
        }),
    }
    own.sort();
    Ok(own)
}

/// Adds the failed values of the row at `from`, which `failed` has sorted, to `target`
/// as those of the row at `to`.
#[cold]
pub fn move_failed(
    failed: &FailedCells,
    from: u64,
    to: u64,
    target: &mut FailedCells,
) -> KernelResult<()> {
    for cell in failed.of_row(from) {
        target.push(Failed { row: to, ..cell })?;
    }
    Ok(())
}

/// As [`move_failed`], for a row that any of `sources` collected.
#[inline(always)]
pub fn move_failures(
    sources: &[Source],
    from: u64,
    to: u64,
    target: &mut FailedCells,
) -> KernelResult<()> {
    for source in sources.iter().filter(|source| !source.failed.is_empty()) {
        move_failed(&source.failed, from, to, target)?;
    }
    Ok(())
}

/// Per-driver readers and scratch buffers for wide linked payload columns.
struct LinkedDriver {
    columns: AcVec<ColumnReader>,
    rows: AcVec<u64>,
    dump: AcVec<u64>,
}

impl Renew for LinkedDriver {
    fn renew(&mut self, excess: &mut Excess) {
        self.columns.iter_mut().for_each(|own| own.renew(excess));
        self.rows.renew(excess);
        self.dump.renew(excess);
    }
}

/// The state of one driver of the build side: it takes batches, keeps their rows, and
/// hands them to the [`Build`](crate::kernel::join::Build) when its input ends.
pub struct BuildDriver {
    spec: Arc<JoinSpec, QdbAllocator>,
    tier: Tier,
    keys: KeyReader,
    columns: AcVec<ColumnReader>,
    /// None before the first row, and once the build has it.
    collected: Option<Source>,
    /// Where each row of the batch goes.
    rows: AcVec<u64>,
    /// Where the rows go that the join never reads, once there is one.
    dump: AcVec<u64>,
    /// Present only for wide builds (`JoinSpec::values.is_some()`).
    linked: Option<Box<LinkedDriver, QdbAllocator>>,
    moved: AcVec<ColumnDesc>,
    /// Whether a push failed half way, which leaves rows without values.
    is_broken: bool,
    /// The error of the cell of a key that ended the build, and its data.
    failure: CellErrors,
    pub(super) scratch: Scratch,
}

impl BuildDriver {
    pub fn new(spec: Arc<JoinSpec, QdbAllocator>, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut columns = AcVec::with_capacity_in(spec.own.len(), allocator.clone())?;
        for &(_, ty) in spec.own.iter() {
            columns.push(ColumnReader::new(ty, allocator)?)?;
        }
        let linked = if let Some(values) = &spec.values {
            let mut value_columns = AcVec::with_capacity_in(values.own.len(), allocator.clone())?;
            for &(_, ty) in values.own.iter() {
                value_columns.push(ColumnReader::new(ty, allocator)?)?;
            }
            Some(Box::try_new_in(
                LinkedDriver {
                    columns: value_columns,
                    rows: AcVec::new_in(allocator.clone()),
                    dump: AcVec::new_in(allocator.clone()),
                },
                allocator.clone(),
            )?)
        } else {
            None
        };
        Ok(Self {
            tier: Tier::detect(),
            keys: KeyReader::new(&spec.keys, allocator)?,
            columns,
            collected: None,
            rows: AcVec::new_in(allocator.clone()),
            dump: AcVec::new_in(allocator.clone()),
            linked,
            moved: AcVec::new_in(allocator.clone()),
            is_broken: false,
            failure: CellErrors::new(allocator.clone()),
            scratch: Scratch::new(allocator),
            spec,
        })
    }

    /// Makes the driver as it was when it was new, for the next execution of `build`, which was
    /// [renewed](Build::renew) before.
    pub fn renew(&mut self, build: &mut Build, excess: &mut Excess) {
        match &mut self.collected {
            Some(own) => own.renew(excess),
            none if Arc::ptr_eq(&self.spec, build.spec())
                || self.spec.is_compatible_with(build.spec()) =>
            {
                *none = build.take_spare();
            }
            None => {}
        }
        self.keys.renew(excess);
        self.columns.iter_mut().for_each(|own| own.renew(excess));
        self.rows.renew(excess);
        self.dump.renew(excess);
        if let Some(linked) = &mut self.linked {
            linked.renew(excess);
        }
        self.moved.renew(excess);
        self.is_broken = false;
        self.failure.renew(excess);
        self.scratch.renew(excess);
    }

    pub(super) fn spec(&self) -> &Arc<JoinSpec, QdbAllocator> {
        &self.spec
    }

    pub fn allocator(&self) -> &QdbAllocator {
        self.rows.allocator()
    }

    pub(super) fn tier(&self) -> Tier {
        self.tier
    }

    /// The rows the driver keeps so far.
    pub fn rows(&self) -> usize {
        let stride = self.spec.layout.stride();
        let count = |own: &Source| own.rows.rows() + own.apart.count(stride);
        self.collected.as_ref().map_or(0, count)
    }

    /// The error of the key cell for which [`BuildDriver::push`] returned `false`.
    pub fn failure(&self) -> Option<&CellError> {
        self.failure.records().first()
    }

    /// Keeps the rows of a batch of any size, and returns whether it did: a key cell
    /// that failed ends the build, see [`BuildDriver::failure`].
    ///
    /// `lasting` has a byte for each column, or is empty. A byte that is not 0 promises
    /// that the memory of the column's texts lasts as long as the table, which then
    /// points into it instead of copying them.
    ///
    /// # Safety
    /// The columns describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load), for the call.
    pub unsafe fn push(
        &mut self,
        partitioning: Partitioning,
        columns: &[ColumnDesc],
        rows: usize,
        lasting: &[u8],
    ) -> KernelResult<bool> {
        if self.is_broken {
            return Err(broken());
        }
        self.is_broken = true;
        let empty = AcVec::new_in(self.allocator().clone());
        let mut moved = std::mem::replace(&mut self.moved, empty);
        let mut first = 0;
        while first < rows {
            let len = BATCH_ROWS.min(rows - first);
            let piece = if first == 0 {
                columns
            } else {
                columns_from(columns, first, &mut moved)?
            };
            // SAFETY: forwarded to the caller.
            if !unsafe { self.push_piece(partitioning, piece, len, lasting) }? {
                return Ok(false);
            }
            first += len;
        }
        self.moved = moved;
        self.is_broken = false;
        Ok(true)
    }

    /// # Safety
    /// As for [`BuildDriver::push`].
    unsafe fn push_piece(
        &mut self,
        partitioning: Partitioning,
        columns: &[ColumnDesc],
        rows: usize,
        lasting: &[u8],
    ) -> KernelResult<bool> {
        let Self {
            keys,
            columns: own,
            linked,
            collected,
            failure,
            dump,
            ..
        } = self;
        let (spec, tier) = (&*self.spec, self.tier);
        let collected = match collected {
            Some(own) => own,
            none => none.insert(Collected::boxed(spec, dump.allocator())?),
        };
        // SAFETY: forwarded to the caller.
        let failed = unsafe {
            keys.read(
                &spec.keys,
                columns,
                &spec.build_keys,
                rows,
                SymbolKeys::Own,
                tier,
            )
        }?;
        if let Some(error) = failed {
            failure.clear();
            // SAFETY: the data of the error lies in the batch.
            unsafe { failure.push(error) }?;
            return Ok(false);
        }
        collected.note_keys(spec, keys, rows, tier)?;
        let addresses = room_for(rows, &mut self.rows)?;
        collected.place(spec, partitioning, keys, dump, addresses, tier)?;
        let addresses = &*addresses;
        let words = keys.words();
        with_word!(spec.keys.form(), W => {
            for (&word, &row) in words.iter().zip(addresses) {
                // SAFETY: the row starts with a `W`, and is the driver's own.
                unsafe { (row as *mut W).write_unaligned(W::of(word)) };
            }
        });
        let is_lasting = |column: u32| lasting.get(column as usize).is_some_and(|&byte| byte != 0);
        if spec.keys.form() == KeyForm::Hash {
            for (at, key) in keys.columns_mut().iter_mut().enumerate() {
                let column = spec.build_keys.get(at).copied().unwrap_or(0);
                if key.ty().is_variable() && !is_lasting(column) {
                    // SAFETY: the batch is still there.
                    unsafe { key.keep_texts(&mut collected.arena) }?;
                }
                // SAFETY: the rows are the driver's own.
                unsafe { scatter(key.vector(), spec.layout.field(at)?, addresses) }?;
            }
        }
        for (at, reader) in own.iter_mut().enumerate() {
            let &(column, ty) = spec.own.get(at).ok_or_else(no_column)?;
            let desc = columns.get(column as usize).ok_or_else(no_column)?;
            // SAFETY: forwarded to the caller.
            unsafe { reader.read(desc, column, rows, tier) }?;
            if ty.is_variable() && !is_lasting(column) {
                // SAFETY: the batch is still there.
                unsafe { reader.keep_texts(&mut collected.arena) }?;
            }
            let field = spec.keys.columns().len() + at;
            // SAFETY: the rows are the driver's own.
            unsafe { scatter(reader.vector(), spec.layout.field(field)?, addresses) }?;
            let is_apart = keys.unequal().unwrap_or_default();
            for error in reader.errors() {
                let dump = dump.as_ptr() as u64;
                collected.keep_error(error, field, addresses, is_apart, dump)?;
            }
        }
        for &row in addresses {
            // SAFETY: the mark and the count lie in the row, which is the driver's own.
            unsafe {
                if let Some(mark) = spec.mark {
                    *((row as usize + mark) as *mut u8) = 0;
                }
                if let Some(count) = spec.count {
                    ((row as usize + count) as *mut u64).write_unaligned(1);
                }
            }
        }
        if let (Some(values), Some(linked)) = (&spec.values, linked.as_deref_mut()) {
            let collected_values = collected
                .values
                .as_deref_mut()
                .ok_or_else(|| KernelError::invalid("a build lacks linked values"))?;
            let value_stride = values.layout.stride();
            let value_rows = room_for(rows, &mut linked.rows)?;
            let value_dump_addr = match keys.unequal() {
                Some(unequal) if !spec.keeps_unequal_build() => {
                    let dump_ptr =
                        room_for(value_stride.div_ceil(8), &mut linked.dump)?.as_mut_ptr() as u64;
                    for (dst, &is_unequal) in value_rows.iter_mut().zip(unequal) {
                        *dst = if is_unequal {
                            dump_ptr
                        } else {
                            collected_values.rows.add(value_stride)? as u64
                        };
                    }
                    dump_ptr
                }
                _ => {
                    collected_values.rows.add_each(value_stride, value_rows)?;
                    0
                }
            };
            let value_rows = &*value_rows;
            for (&entry, &payload) in addresses.iter().zip(value_rows) {
                // SAFETY: `values.link` lies in each entry row, owned by this driver.
                unsafe { ((entry as usize + values.link) as *mut u64).write_unaligned(payload) };
            }
            for (at, reader) in linked.columns.iter_mut().enumerate() {
                let &(column, ty) = values.own.get(at).ok_or_else(no_column)?;
                let desc = columns.get(column as usize).ok_or_else(no_column)?;
                // SAFETY: forwarded to the caller.
                unsafe { reader.read(desc, column, rows, tier) }?;
                if ty.is_variable() && !is_lasting(column) {
                    // SAFETY: the batch is still there.
                    unsafe { reader.keep_texts(&mut collected.arena) }?;
                }
                // SAFETY: the payload rows are the driver's own.
                unsafe { scatter(reader.vector(), values.layout.field(at)?, value_rows) }?;
                for error in reader.errors() {
                    collected.keep_value_error(error, at, value_rows, value_dump_addr)?;
                }
            }
        }
        if collected.rows.is_due(partitioning) && !collected.may_be_near(spec) {
            let Collected { rows, failed, .. } = &mut **collected;
            failed.sort();
            let by = Split::ByHash(partitioning);
            *failed = split(spec, by, rows, failed, tier)?;
        }
        Ok(true)
    }

    /// Ends the input of the driver, and returns its rows, unless it got none.
    pub(super) fn finish(&mut self) -> KernelResult<Option<Source>> {
        if self.is_broken {
            return Err(broken());
        }
        if let Some(own) = &mut self.collected {
            own.failed.sort();
        }
        Ok(self.collected.take())
    }
}

impl Collected {
    /// Notes what decides on the index: the range of the keys of a batch, and their symbols.
    fn note_keys(
        &mut self,
        spec: &JoinSpec,
        keys: &mut KeyReader,
        rows: usize,
        tier: Tier,
    ) -> KernelResult<()> {
        if spec.keys.form() != KeyForm::Hash {
            let range = &mut self.range;
            let sentinel = spec.keys.sentinel();
            if let Some(unequal) = keys.unequal() {
                // Exclude unequal rows (e.g. sub-microsecond TIMESTAMP_NANO converted to
                // i64::MIN by `ToMicros`, or non-null-equal NULLs) so they neither poison
                // `range.has_sentinel` nor widen `[min, max]` with unmatchable rows.
                for (&word, &is_unequal) in keys.words().iter().zip(unequal).take(rows) {
                    if is_unequal {
                        continue;
                    }
                    let key = word as i64;
                    if key == sentinel {
                        range.has_sentinel = true;
                        self.has_seen_sentinel = true;
                    } else {
                        range.min = range.min.min(key);
                        range.max = range.max.max(key);
                        if self.is_non_decreasing {
                            if self.has_seen_sentinel
                                || self.last_key.is_some_and(|prev| key < prev)
                            {
                                self.is_non_decreasing = false;
                            }
                            self.last_key = Some(key);
                        }
                    }
                }
            } else {
                let words = keys.chunks();
                let limit = u64::MAX;
                dispatch(tier, FoldRange { words, rows, sentinel, limit, range });
                if self.is_non_decreasing && rows > 0 {
                    let word_slice = keys.words();
                    let len = rows.min(word_slice.len());
                    // SAFETY: `u64` and `i64` have identical size and alignment.
                    let signed = unsafe {
                        std::slice::from_raw_parts(word_slice.as_ptr().cast::<i64>(), len)
                    };
                    struct NonDecreasingTask<'a> {
                        values: &'a [i64],
                        sentinel: i64,
                        prev: &'a mut Option<i64>,
                        has_seen_sentinel: &'a mut bool,
                    }
                    impl SimdTask for NonDecreasingTask<'_> {
                        type Output = bool;
                        #[inline(always)]
                        fn run<S: Simd>(self, simd: S) -> bool {
                            simd.is_non_decreasing_i64(
                                self.values,
                                self.sentinel,
                                self.prev,
                                self.has_seen_sentinel,
                            )
                        }
                    }
                    if !dispatch(
                        tier,
                        NonDecreasingTask {
                            values: signed,
                            sentinel,
                            prev: &mut self.last_key,
                            has_seen_sentinel: &mut self.has_seen_sentinel,
                        },
                    ) {
                        self.is_non_decreasing = false;
                    }
                }
            }
        }
        for (reader, seen) in keys.columns_mut().iter().zip(self.seen.iter_mut()) {
            if reader.ty() == SqlType::SYMBOL {
                mark_symbols(reader.vector().values()?, seen)?;
            }
        }
        Ok(())
    }

    /// Makes room for the rows of the batch in `keys`, one for each of `targets`. Those that the
    /// join never reads go to `dump`.
    fn place(
        &mut self,
        spec: &JoinSpec,
        partitioning: Partitioning,
        keys: &mut KeyReader,
        dump: &mut AcVec<u64>,
        targets: &mut [u64],
        tier: Tier,
    ) -> KernelResult<()> {
        if self.rows.is_partitioned() {
            keys.hash(tier)?;
        }
        let (hashes, stride) = (keys.hashes(), spec.layout.stride());
        let Some(unequal) = keys.unequal() else {
            return self.rows.place(partitioning, hashes, stride, targets);
        };
        let dump = room_for(stride.div_ceil(8), dump)?.as_mut_ptr() as u64;
        self.rows
            .place_some(partitioning, hashes, stride, unequal, dump, targets)?;
        if spec.keeps_unequal_build() {
            for (target, &is_unequal) in targets.iter_mut().zip(unequal) {
                if is_unequal {
                    *target = self.apart.add(stride)? as u64;
                }
            }
        }
        Ok(())
    }

    /// Whether the keys may turn out to need no hash, which would split the rows otherwise.
    fn may_be_near(&self, spec: &JoinSpec) -> bool {
        spec.keys.form() != KeyForm::Hash
            && Index::may_be_near(&self.range, spec.keys.sentinel(), self.rows.rows())
    }

    /// Keeps the error of the value `field` of a row of the batch.
    #[cold]
    fn keep_error(
        &mut self,
        error: &CellError,
        field: usize,
        rows: &[u64],
        is_apart: &[bool],
        dump: u64,
    ) -> KernelResult<()> {
        let Some(&row) = rows.get(error.row as usize).filter(|&&row| row != dump) else {
            return Ok(());
        };
        let failed = match is_apart.get(error.row as usize) {
            Some(true) => &mut self.apart_failed,
            _ => &mut self.failed,
        };
        // SAFETY: the data of the error lies in the batch, which is still there.
        unsafe { failed.keep(&mut self.errors, row, field as u32, *error) }
    }

    /// Keeps the error of a linked payload value `field` of a row of the batch.
    #[cold]
    fn keep_value_error(
        &mut self,
        error: &CellError,
        field: usize,
        rows: &[u64],
        dump: u64,
    ) -> KernelResult<()> {
        let Some(&row) = rows.get(error.row as usize).filter(|&&row| row != dump) else {
            return Ok(());
        };
        if let Some(values) = &mut self.values {
            // SAFETY: the data of the error lies in the batch, which is still there.
            unsafe {
                values
                    .failed
                    .keep(&mut self.errors, row, field as u32, *error)?;
            }
        }
        Ok(())
    }
}

/// Marks the symbols among `keys` in `seen`, a bit for each.
fn mark_symbols(keys: &[i32], seen: &mut AcVec<u64>) -> KernelResult<()> {
    let last = keys.iter().fold(-1, |last, &key| last.max(key));
    let words = (last as i64 + 1) as usize / 64 + 1;
    if words > seen.len() {
        seen.resize(words.next_power_of_two(), 0)?;
    }
    for &key in keys {
        // NULL is no symbol
        if key >= 0 {
            // SAFETY: the words reach to the bit of the largest key.
            unsafe { *seen.get_unchecked_mut(key as usize / 64) |= 1 << (key % 64) };
        }
    }
    Ok(())
}

#[cold]
fn broken() -> KernelError {
    KernelError::invalid("a driver of a build goes on after it failed")
}

#[cold]
fn no_column() -> KernelError {
    KernelError::invalid("a batch lacks a column of the join")
}
