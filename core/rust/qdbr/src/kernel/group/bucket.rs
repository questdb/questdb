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

//! The ordered key that an expression computes from a column of the input, such as
//! `timestamp_floor('1h', ts)`, or the bucket of a SAMPLE BY whose rows start the grid.
//!
//! Along the rows the key never decreases, or never increases. So rows with equal keys have
//! it in common with all rows between them, and these need no key. The driver computes that of
//! the first and the last row of an input, and where their keys differ:
//!
//! - The key of a time bucket is mostly the least value of the bucket, and the buckets have
//!   the same width. Many a key knows so, and tells the buckets of the two rows and the width at
//!   once. For any other one the value before the last bucket tells the width, hence where each
//!   bucket starts, and two keys for each bucket prove it, see [`ComputedKey::prove_buckets`].
//!   Then the rows follow from comparisons of the column alone, see [`ComputedKey::cut`].
//! - For other keys the driver computes those of some rows between the two, and goes on so between
//!   any two neighbours of these whose keys differ, see [`STRIDES`]. A step computes the keys
//!   between all such neighbours at once, so this takes a few steps of about forty rows for
//!   each change.
//!
//! The keys of all rows, and the search for the changes among them, would take longer than
//! most aggregates.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::ops::time::buckets::FixedBuckets;
use crate::kernel::expr::output::OutputDesc;
use crate::kernel::expr::state::State;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::Value;
use crate::kernel::group::inputs::GroupInput;
use crate::kernel::key_spec::KeySpec;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::sample_by::Sampler;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::BATCH_ROWS;
use std::mem::{offset_of, swap};
use std::ops::{Range, RangeInclusive};
use std::slice;

/// The rows from one that a step of the search reads to the next.
const STRIDES: [usize; 4] = [BATCH_ROWS, 128, 8, 1];
/// A step may read one row in so many, and a bucket must have as many. With more to read, it
/// takes less time to compute the keys of all rows at once.
const SEARCHED_ROWS: usize = 4;
/// The rows around the expected end of a bucket that the search compares at once.
const NEAR_ROWS: usize = 32;
/// The rows of a bucket from which the search asks for the values around the expected end of
/// the bucket so many further on, as the processor sees no pattern in the ends.
const FAR_ROWS: usize = 64;
const BUCKETS_AHEAD: usize = 4;
/// The numbers of rows to search.
const INPUT_ROWS: RangeInclusive<usize> = 128..=BATCH_ROWS * BATCH_ROWS;

/// Rows with equal keys, one after the other.
#[repr(C)]
#[derive(Copy, Clone)]
pub(super) struct KeyRun {
    /// The first row, and the last one that the search read.
    pub first: u32,
    last: u32,
    pub key: u64,
}

/// Some runs of an input. All of them cover all its rows.
pub(super) struct KeyRuns<'a> {
    pub runs: &'a [KeyRun],
    /// The key of each run.
    pub keys: ColumnDesc,
}

/// What computes an ordered key from a column.
#[derive(Copy, Clone)]
pub(super) enum Source {
    /// The open state of an expression, which reads one column and does not fail.
    Expression(*mut State),
    /// The buckets of timestamps.
    Sampler(*mut Sampler),
}

/// An ordered key, and what a driver needs to compute it.
pub(super) struct ComputedKey {
    source: Option<Source>,
    /// The index of the column.
    column: u32,
    ty: SqlType,
    /// The bytes of a key.
    width: usize,
    tier: Tier,
    /// The columns of an expression, which are absent but for the one that it reads.
    columns: AcVec<ColumnDesc>,
    /// Width of the input batch column list, used to size `columns` lazily when evaluating.
    column_count: usize,
    /// The rows that a step of the search reads, and their keys.
    rows: AcVec<u32>,
    keys: AcVec<u64>,
    /// The physical rows of an evaluation.
    index: AcVec<i32>,
    /// The values of the column that prove where buckets start.
    values: AcVec<i64>,
    /// The runs that a step knows, and those of the step before.
    runs: AcVec<KeyRun>,
    known: AcVec<KeyRun>,
}

// SAFETY: the source goes from thread to thread with the driver that uses it.
unsafe impl Send for ComputedKey {}

impl Renew for ComputedKey {
    fn renew(&mut self, excess: &mut Excess) {
        self.source = None;
        self.column_count = 0;
        self.columns.renew(excess);
        self.rows.renew(excess);
        self.keys.renew(excess);
        self.index.renew(excess);
        self.values.renew(excess);
        self.runs.renew(excess);
        self.known.renew(excess);
    }
}

impl ComputedKey {
    /// The key `key`, which `source` computes from its column.
    ///
    /// # Safety
    /// The source is there for as long as this one is used, a state is open, and nobody else
    /// uses it during a call.
    pub unsafe fn new(
        source: Source,
        key: &KeySpec,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let (&[column], [part]) = (&key.columns[..], key.shape.columns()) else {
            return Err(KernelError::invalid("several computed keys"));
        };
        let width = part.ty.fixed_width().unwrap_or(0);
        if width != size_of::<u64>() && width != size_of::<u32>() {
            return Err(KernelError::invalid(format!("an ordered {}", part.ty)));
        }
        Ok(Self {
            source: Some(source),
            column,
            ty: part.ty,
            width,
            tier,
            columns: AcVec::new_in(allocator.clone()),
            column_count: 0,
            rows: AcVec::new_in(allocator.clone()),
            keys: AcVec::new_in(allocator.clone()),
            index: AcVec::new_in(allocator.clone()),
            values: AcVec::new_in(allocator.clone()),
            runs: AcVec::new_in(allocator.clone()),
            known: AcVec::new_in(allocator.clone()),
        })
    }

    /// Goes on with `source`, which computes the same key.
    ///
    /// # Safety
    /// As for [`ComputedKey::new`].
    pub unsafe fn set_source(&mut self, source: Source) {
        self.source = Some(source);
    }

    /// Whether the key source enforces strict ascending bucket order (`SAMPLE BY FILL(LINEAR)`).
    #[inline(always)]
    pub fn is_strict(&self) -> bool {
        match self.source {
            // SAFETY: nobody else uses the sampler (`ComputedKey::new`).
            Some(Source::Sampler(sampler)) => unsafe { (*sampler).is_strict() },
            Some(Source::Expression(_)) | None => false,
        }
    }

    /// The last bucket recorded by a strict sampler, or `nulls::LONG` otherwise.
    #[inline(always)]
    pub fn last_sample(&self) -> i64 {
        match self.source {
            // SAFETY: nobody else uses the sampler (`ComputedKey::new`).
            Some(Source::Sampler(sampler)) => unsafe { (*sampler).last() },
            Some(Source::Expression(_)) | None => nulls::LONG,
        }
    }

    /// Restores the last bucket recorded by a sampler (e.g. before replaying a batch or starting
    /// a new morsel whose boundary order is verified by `StreamGrouping::meet`).
    #[inline(always)]
    pub fn restore_sample(&mut self, last: i64) {
        if let Some(Source::Sampler(sampler)) = self.source {
            // SAFETY: nobody else uses the sampler (`ComputedKey::new`).
            unsafe { (*sampler).set_last(last) };
        }
    }

    /// Computes the key of each row of `input`, at most [`BATCH_ROWS`]. The keys last until the
    /// next call.
    ///
    /// # Safety
    /// As for [`input::load`](crate::kernel::expr::input::load).
    pub unsafe fn compute(&mut self, input: &GroupInput) -> KernelResult<ColumnDesc> {
        // SAFETY: forwarded to the caller.
        unsafe { self.compute_with_order(input, true) }
    }

    /// Computes the key of each row of `input`, enforcing strict ascending sampler order when
    /// `check_order` is true.
    ///
    /// # Safety
    /// As for [`ComputedKey::compute`].
    pub unsafe fn compute_with_order(
        &mut self,
        input: &GroupInput,
        check_order: bool,
    ) -> KernelResult<ColumnDesc> {
        let column = self.input_of(input)?;
        // SAFETY: forwarded to the caller.
        let keys = unsafe { self.evaluate(column, input.rows, check_order) }?;
        Ok(ColumnDesc {
            layout: keys.layout,
            ty: self.ty.code(),
            data: keys.data,
            data_size: keys.data_size,
            // one key may stand for all rows
            identity_step: (keys.rows as usize == input.rows) as i32,
            errors: keys.errors,
            error_count: keys.error_count,
            ..ColumnDesc::default()
        })
    }

    /// Finds the runs of `input`, which has any number of rows, for [`ComputedKey::runs`], and
    /// returns their number. Returns 0 when they are so short that it takes less time to
    /// compute the key of each row, when a cell of the column failed, when strict ascending
    /// order must be validated on every row, or for a number of rows out of [`INPUT_ROWS`].
    ///
    /// # Safety
    /// As for [`ComputedKey::compute`].
    pub unsafe fn find_runs(&mut self, input: &GroupInput) -> KernelResult<usize> {
        let column = self.input_of(input)?;
        if self.is_strict() || !INPUT_ROWS.contains(&input.rows) || column.error_count > 0 {
            return Ok(0);
        }
        // SAFETY: forwarded to the caller, in both arms, which read keys of that width.
        let is_found = unsafe {
            if self.width == size_of::<u64>() {
                self.search::<u64>(&column, input.rows)
            } else {
                self.search::<u32>(&column, input.rows)
            }
        }?;
        Ok(if is_found { self.runs.len() } else { 0 })
    }

    /// The runs `runs` of those that [`ComputedKey::find_runs`] found last.
    pub fn runs(&self, runs: Range<usize>) -> KeyRuns<'_> {
        let runs = self.runs.get(runs).unwrap_or_default();
        let keys = ColumnDesc {
            layout: layout::FIXED,
            ty: self.ty.code(),
            data: runs.as_ptr() as u64,
            data_size: size_of_val(runs) as u64,
            identity_start: (offset_of!(KeyRun, key) / self.width) as i32,
            identity_step: (size_of::<KeyRun>() / self.width) as i32,
            ..ColumnDesc::default()
        };
        KeyRuns { runs, keys }
    }

    /// Finds the runs among `rows` rows, or returns false when they are too short.
    ///
    /// # Safety
    /// As for [`ComputedKey::compute`], and a key is a `T`.
    unsafe fn search<T: Value + Into<u64>>(
        &mut self,
        column: &ColumnDesc,
        rows: usize,
    ) -> KernelResult<bool> {
        // SAFETY: forwarded to the caller, in the whole function.
        let known = unsafe { self.known_buckets(column, rows) };
        if let Some(buckets) = known {
            if unsafe { self.cut(column, rows, buckets) }? {
                return Ok(true);
            }
            self.runs.clear();
            add(&mut self.runs, 0, buckets.first as u64)?;
            add(&mut self.runs, rows as u32 - 1, buckets.last as u64)?;
            if self.runs.len() == 1 {
                return Ok(true);
            }
        } else {
            self.rows.clear();
            self.rows.extend([0, rows as u32 - 1])?;
            unsafe { self.read::<T>(column) }?;
            self.runs.clear();
            for (&row, &key) in self.rows.iter().zip(&self.keys[..]) {
                add(&mut self.runs, row, key)?;
            }
            if self.runs.len() == 1 {
                return Ok(true);
            }
            if let Some(buckets) = unsafe { self.prove_buckets(column, rows) }? {
                if unsafe { self.cut(column, rows, buckets) }? {
                    return Ok(true);
                }
            }
        }
        for stride in STRIDES {
            self.rows.clear();
            for pair in self.runs.windows(2) {
                if let [run, next] = pair {
                    let between = run.last + stride as u32..next.first;
                    self.rows.extend(between.step_by(stride))?;
                }
            }
            if self.rows.is_empty() {
                continue;
            }
            if self.rows.len() * SEARCHED_ROWS > rows {
                return Ok(false);
            }
            unsafe { self.read::<T>(column) }?;
            self.split()?;
        }
        Ok(true)
    }

    /// The buckets of the first and the last row, if the source knows that all between them have
    /// the same width: this takes no evaluation.
    ///
    /// # Safety
    /// As for [`ComputedKey::compute`].
    unsafe fn known_buckets(&self, column: &ColumnDesc, rows: usize) -> Option<FixedBuckets> {
        if !self.has_values(column) {
            return None;
        }
        // SAFETY: the column has a row for each one of the input, and nobody else uses the source
        // (`ComputedKey::new`), in the whole block.
        unsafe {
            let (first, last) = (value_at(column, 0)?, value_at(column, rows - 1)?);
            match self.source {
                Some(Source::Expression(state)) => (*state).fixed_buckets(self.column, first, last),
                Some(Source::Sampler(sampler)) => (*sampler).fixed_buckets(first, last),
                None => None,
            }
        }
    }

    /// Whether the key is a number, and `column` has one of its type for each row.
    fn has_values(&self, column: &ColumnDesc) -> bool {
        matches!(self.ty.tag(), tag::LONG | tag::DATE | tag::TIMESTAMP)
            && column.ty == self.ty.code()
            && column.layout == layout::FIXED
    }

    /// The buckets of the first and the last row, after the search read their keys, if the key is
    /// the least value of its bucket, and all buckets between them have the same width. None for
    /// other keys, and for buckets of few rows.
    ///
    /// # Safety
    /// As for [`ComputedKey::compute`].
    unsafe fn prove_buckets(
        &mut self,
        column: &ColumnDesc,
        rows: usize,
    ) -> KernelResult<Option<FixedBuckets>> {
        let &[first, last] = &self.keys[..] else {
            return Ok(None);
        };
        if !self.has_values(column) {
            return Ok(None);
        }
        let (first, last) = (first as i64, last as i64);
        let (least, most) = (first.min(last), first.max(last));
        if most.checked_sub(least).is_none() {
            return Ok(None);
        }
        self.values.clear();
        self.values.push(most - 1)?;
        // SAFETY: the values are there for the call, here and below.
        let &[before] = unsafe { self.evaluate_values() }? else {
            return Ok(None);
        };
        let width = most.checked_sub(before).unwrap_or(0);
        let Some(buckets) = FixedBuckets::new(first, last, width) else {
            return Ok(None);
        };
        if buckets.count().saturating_mul(SEARCHED_ROWS as u64) > rows as u64 {
            return Ok(None);
        }
        // the value before each bucket is in the one before it, and the first value is its key:
        // as the key never decreases, all values between them have that key
        let count = buckets.count() as i64;
        for from in (0..count).step_by(BATCH_ROWS / 2) {
            let to = count.min(from + BATCH_ROWS as i64 / 2);
            self.values.clear();
            self.values.resize(2 * (to - from) as usize, 0)?;
            let (pairs, _) = self.values.as_chunks_mut::<2>();
            for (pair, bucket) in pairs.iter_mut().zip(from + 1..) {
                let start = least + width * bucket;
                *pair = [start - 1, start];
            }
            let keys = unsafe { self.evaluate_values() }?;
            let (keys, _) = keys.as_chunks::<2>();
            let (values, _) = self.values.as_chunks::<2>();
            let is_proved = keys.len() == values.len()
                && keys
                    .iter()
                    .zip(values)
                    .fold(true, |is_proved, (key, value)| {
                        is_proved & (key[0] == value[1] - width) & (key[1] == value[1])
                    });
            if !is_proved {
                return Ok(None);
            }
        }
        Ok(Some(buckets))
    }

    /// Cuts the rows into the runs of `buckets`, those of the first and the last row. Returns
    /// false, and leaves the runs as they are, for buckets of few rows.
    ///
    /// # Safety
    /// As for [`ComputedKey::compute`].
    unsafe fn cut(
        &mut self,
        column: &ColumnDesc,
        rows: usize,
        buckets: FixedBuckets,
    ) -> KernelResult<bool> {
        let FixedBuckets { first, last, width } = buckets;
        let count = buckets.count();
        if count.saturating_mul(SEARCHED_ROWS as u64) > rows as u64 || column.data == 0 {
            return Ok(false);
        }
        let max_rows = column.data_size / size_of::<i64>() as u64;
        if column.index != 0 {
            if !(column.index as usize).is_multiple_of(align_of::<i32>()) {
                return Err(KernelError::invalid("unaligned column index"));
            }
            // SAFETY: caller guarantees `column.index` has `rows` i32 entries and alignment is checked.
            let indices = unsafe { std::slice::from_raw_parts(column.index as *const i32, rows) };
            for &idx in indices {
                if idx < 0 || (idx as u64) >= max_rows {
                    return Err(KernelError::invalid("an index outside its column"));
                }
            }
        } else if rows > 0 {
            let start = column.identity_start as i64;
            let step = column.identity_step as i64;
            let last = step
                .checked_mul((rows - 1) as i64)
                .and_then(|delta| start.checked_add(delta))
                .ok_or_else(|| KernelError::invalid("row index overflow"))?;
            if start < 0 || (start as u64) >= max_rows || last < 0 || (last as u64) >= max_rows {
                return Err(KernelError::invalid("an index outside its column"));
            }
        }
        if count == 0 {
            self.runs.clear();
            let (last, key) = (rows as u32 - 1, first as u64);
            self.runs.push(KeyRun { first: 0, last, key })?;
            return Ok(true);
        }
        self.runs.clear();
        self.runs.reserve(count as usize + 1)?;
        let runs = &mut self.runs;
        let cut = CutRuns { column, rows, first, last, width, runs };
        dispatch(self.tier, cut)?;
        Ok(true)
    }

    /// Computes the keys of [`ComputedKey::values`], which last until the next evaluation.
    ///
    /// # Safety
    /// The keys are `i64`s, as the values are.
    unsafe fn evaluate_values<'a>(&mut self) -> KernelResult<&'a [i64]> {
        let column = ColumnDesc {
            layout: layout::FIXED,
            ty: self.ty.code(),
            data: self.values.as_ptr() as u64,
            data_size: size_of_val(&self.values[..]) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        // SAFETY: the column has a value for each row; the rest is forwarded to the caller.
        Ok(unsafe { values::<i64>(&self.evaluate(column, self.values.len(), false)?) })
    }

    /// Computes the keys of [`ComputedKey::rows`] from `column`.
    ///
    /// # Safety
    /// As for [`ComputedKey::compute`], and a key is a `T`.
    unsafe fn read<T: Value + Into<u64>>(&mut self, column: &ColumnDesc) -> KernelResult<()> {
        self.keys.clear();
        for from in (0..self.rows.len()).step_by(BATCH_ROWS) {
            let to = self.rows.len().min(from + BATCH_ROWS);
            let rows = &self.rows[from..to];
            self.index.clear();
            if column.index == 0 {
                let (start, step) = (column.identity_start, column.identity_step);
                for &row in rows {
                    let row = i32::try_from(row)
                        .map_err(|_| KernelError::invalid("row index overflow"))?;
                    let physical = step
                        .checked_mul(row)
                        .and_then(|delta| start.checked_add(delta))
                        .ok_or_else(|| KernelError::invalid("row index overflow"))?;
                    self.index.push(physical)?;
                }
            } else {
                if !(column.index as usize).is_multiple_of(align_of::<i32>()) {
                    return Err(KernelError::invalid("unaligned column index"));
                }
                let index = column.index as *const i32;
                // SAFETY: the index has the physical row of each row of the input and alignment is checked.
                self.index
                    .extend(rows.iter().map(|&row| unsafe { *index.add(row as usize) }))?;
            }
            let own = ColumnDesc { index: self.index.as_ptr() as u64, ..*column };
            // SAFETY: forwarded to the caller.
            let keys = unsafe { values::<T>(&self.evaluate(own, to - from, false)?) };
            if keys.len() == to - from {
                self.keys.extend(keys.iter().map(|&key| key.into()))?;
            } else {
                // one key stands for all rows
                let key = keys.first().copied().unwrap_or_default();
                self.keys.resize(to, key.into())?;
            }
        }
        Ok(())
    }

    /// Splits the runs by [`ComputedKey::rows`], which lie between them, and their keys.
    fn split(&mut self) -> KernelResult<()> {
        swap(&mut self.runs, &mut self.known);
        self.runs.clear();
        let mut read = self.rows.iter().zip(&self.keys[..]).peekable();
        for run in self.known.iter() {
            while let Some((&row, &key)) = read.next_if(|&(&row, _)| row < run.first) {
                add(&mut self.runs, row, key)?;
            }
            add(&mut self.runs, run.first, run.key)?;
            add(&mut self.runs, run.last, run.key)?;
        }
        Ok(())
    }

    /// The column of `input` that the key comes from.
    fn input_of(&mut self, input: &GroupInput) -> KernelResult<ColumnDesc> {
        let index = self.column;
        let column = input.columns.get(index as usize).ok_or_else(|| {
            KernelError::invalid(format!("a batch without the column {index} of its key"))
        })?;
        self.column_count = input.columns.len();
        Ok(*column)
    }

    /// Computes the keys of `rows` rows from `column`.
    ///
    /// # Safety
    /// As for [`ComputedKey::compute`].
    unsafe fn evaluate(
        &mut self,
        column: ColumnDesc,
        rows: usize,
        check_order: bool,
    ) -> KernelResult<OutputDesc> {
        let state = match self.source {
            Some(Source::Expression(state)) => state,
            Some(Source::Sampler(sampler)) => {
                // SAFETY: nobody else uses the sampler (`ComputedKey::new`); the rest is
                // forwarded to the caller.
                let (keys, errors) = if check_order {
                    unsafe { (*sampler).read_ordered(&column, rows) }?
                } else {
                    unsafe { (*sampler).read(&column, rows) }?
                };
                return Ok(OutputDesc {
                    layout: layout::FIXED,
                    rows: keys.len() as i32,
                    data: keys.as_ptr() as u64,
                    data_size: size_of_val(keys) as u64,
                    errors: errors.as_ptr() as u64,
                    error_count: errors.len() as u64,
                    ..OutputDesc::default()
                });
            }
            None => return Err(KernelError::invalid("missing computed bucket key source")),
        };
        if self.columns.len() != self.column_count {
            self.columns.clear();
            self.columns
                .resize(self.column_count, ColumnDesc::default())?;
        }
        if let Some(own) = self.columns.get_mut(self.column as usize) {
            *own = column;
        }
        // SAFETY: nobody else uses the state (`ComputedKey::new`); the rest is forwarded to
        // the caller.
        let state = unsafe {
            let state = &mut *state;
            state.evaluate(&self.columns, rows)?;
            state
        };
        let keys = state.outputs().first();
        keys.copied()
            .ok_or_else(|| KernelError::invalid("a key without an expression"))
    }
}

/// Adds `row`, a row after all others, and its key to `runs`.
#[inline(always)]
fn add(runs: &mut AcVec<KeyRun>, row: u32, key: u64) -> KernelResult<()> {
    match runs.last_mut() {
        Some(run) if run.key == key => run.last = row,
        _ => runs.push(KeyRun { first: row, last: row, key })?,
    }
    Ok(())
}

/// Cuts rows into the runs of buckets of `width` values, from the one with the key `first` to
/// that with the key `last`.
struct CutRuns<'a> {
    /// The timestamps or numbers of the rows, in order.
    column: &'a ColumnDesc,
    rows: usize,
    first: i64,
    last: i64,
    width: i64,
    runs: &'a mut AcVec<KeyRun>,
}

impl SimdTask for CutRuns<'_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> KernelResult<()> {
        let data = self.column.data as *const i64;
        let start = self.column.identity_start as isize;
        let step = self.column.identity_step as isize;
        // SAFETY: the column has a value for each row of the input, in all arms.
        unsafe {
            if self.column.index != 0 {
                let index = self.column.index as *const i32;
                self.cut(|row| data.offset(*index.add(row) as isize))
            } else if step == 1 {
                self.cut(|row| data.offset(start + row as isize))
            } else {
                self.cut(|row| data.offset(start + step * row as isize))
            }
        }
    }
}

impl CutRuns<'_> {
    /// Expects as many rows in a bucket as the last ones had. When the rows come at random
    /// times, their mean is a better guess than the length of the last bucket, and saves a
    /// quarter of the time.
    ///
    /// # Safety
    /// `value_of` returns where the value of a row lies.
    #[inline(always)]
    unsafe fn cut(self, value_of: impl Fn(usize) -> *const i64) -> KernelResult<()> {
        let Self { first, last, width, .. } = self;
        // values that go down go up with all their bits turned
        let (step, turn) = if first < last {
            (width, 0)
        } else {
            (-width, -1)
        };
        let end = self.rows - 1;
        // SAFETY: forwarded to the caller.
        let span = unsafe { value_of(0).read_unaligned() }
            .abs_diff(unsafe { value_of(end).read_unaligned() });
        let mean = end as f64 * width as f64 / span as f64;
        // eight times the mean, in which a bucket has the weight of an eighth
        let mut lengths = 8 * (mean as usize).clamp(1, end);
        let (mut row, mut key) = (0, first);
        while key != last {
            // the least value behind the bucket
            let bound = if turn == 0 { key + width } else { !(key - 1) };
            let length = lengths / 8;
            if length >= FAR_ROWS {
                let near = row + (1 + BUCKETS_AHEAD) * length - NEAR_ROWS / 2;
                for ahead in (0..NEAR_ROWS).step_by(8) {
                    prefetch_read(value_of(end.min(near + ahead)));
                }
            }
            // SAFETY: forwarded to the caller.
            let is_behind = |row| unsafe { value_of(row).read_unaligned() } ^ turn >= bound;
            let next = first_from(row, end, row + length, is_behind);
            // a bucket may have no rows
            if next > row {
                // the first bucket may have begun before
                if row > 0 {
                    lengths += next - row;
                    lengths -= length;
                }
                self.runs.push(KeyRun {
                    first: row as u32,
                    last: next as u32 - 1,
                    key: key as u64,
                })?;
                row = next;
            }
            key += step;
        }
        self.runs.push(KeyRun {
            first: row as u32,
            last: end as u32,
            key: last as u64,
        })?;
        Ok(())
    }
}

/// The first row from `low` on that lies behind, as `high` and all rows after the first one
/// do. `near` is a guess: the search takes a few comparisons when it is right, and otherwise
/// the longer the further away the row is.
#[inline(always)]
fn first_from(
    mut low: usize,
    mut high: usize,
    near: usize,
    is_behind: impl Fn(usize) -> bool,
) -> usize {
    let near = near.min(high);
    if near > low && is_behind(near) && !is_behind(near - 1) {
        return near;
    }
    // all at once, as nothing tells how far away the row is, or on which side
    let from = near.saturating_sub(NEAR_ROWS / 2).max(low);
    let to = high.min(from + NEAR_ROWS);
    let before: usize = (from..to).map(|row| !is_behind(row) as usize).sum();
    let mut reach = NEAR_ROWS;
    if before == to - from {
        low = to;
        while low < high {
            let row = high.min(low + reach);
            if is_behind(row) {
                high = row;
                break;
            }
            low = row + 1;
            reach *= 2;
        }
    } else if before > 0 || from == low {
        return from + before;
    } else {
        high = from;
        while low < high {
            let row = high.saturating_sub(reach).max(low);
            if !is_behind(row) {
                low = row + 1;
                break;
            }
            high = row;
            reach *= 2;
        }
    }
    while low < high {
        let row = low.midpoint(high);
        if is_behind(row) {
            high = row;
        } else {
            low = row + 1;
        }
    }
    low
}

/// The value of the row `row` in `column`, which has an `i64` for each, or none for a row outside
/// of the column.
///
/// # Safety
/// The index of the column has an entry for the row.
unsafe fn value_at(column: &ColumnDesc, row: usize) -> Option<i64> {
    let physical = if column.index == 0 {
        let row = i64::try_from(row).ok()?;
        (column.identity_step as i64)
            .checked_mul(row)?
            .checked_add(column.identity_start as i64)?
    } else {
        if !(column.index as usize).is_multiple_of(align_of::<i32>()) {
            return None;
        }
        // SAFETY: forwarded to the caller, and alignment is checked.
        unsafe { *(column.index as *const i32).add(row) as i64 }
    };
    let rows = column.data_size / size_of::<i64>() as u64;
    let is_inside = column.data != 0 && physical >= 0 && (physical as u64) < rows;
    // SAFETY: the column has that many values.
    is_inside.then(|| unsafe {
        (column.data as *const i64)
            .add(physical as usize)
            .read_unaligned()
    })
}

/// The values that an evaluation wrote.
///
/// # Safety
/// They are `T`s, and nothing evaluates the state again for `'a`.
unsafe fn values<'a, T: Value>(output: &OutputDesc) -> &'a [T] {
    if output.rows <= 0 || output.data == 0 {
        return &[];
    }
    // SAFETY: the output has a value for each of its rows, aligned to its width.
    unsafe { slice::from_raw_parts(output.data as *const T, output.rows as usize) }
}
