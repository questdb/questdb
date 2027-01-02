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
//! The rows of a batch of output: the values that each of its keys has before the batch, and
//! those of the rows of data in it.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::haversine::{Way, WayStep};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::{nulls, SqlType};
use crate::kernel::expr::view::View;
use crate::kernel::fill::columns::{Column, Data, State};
use crate::kernel::fill::line::{way_of, EndValues, FromValues, LineTable};
use crate::kernel::fill::picks::{KeyRange, Lasting, Picks};
use crate::kernel::fill::shape::Grid;
use crate::kernel::fill::spec::{Constants, FillSpec, Source};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::{FailedCells, RowBatch};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use std::hint::select_unpredictable;
use std::ops::Range;
use std::simd::i64x8;

/// The dictionaries of the columns of the output, for a [`Writer`].
pub struct Dictionaries {
    /// The address of the dictionary of each value of a row, and of each column of the key,
    /// 0 for one that is no SYMBOL.
    pub(super) values: AcVec<u64>,
    pub(super) keys: AcVec<u64>,
}

impl Dictionaries {
    /// `symbols` has the address of the dictionary of each column of the output, or 0.
    pub fn new(spec: &FillSpec, symbols: &[u64], allocator: &QdbAllocator) -> KernelResult<Self> {
        let of = |columns: &[u32]| -> KernelResult<AcVec<u64>> {
            let mut own = AcVec::with_capacity_in(columns.len(), allocator.clone())?;
            let address = |&column: &u32| symbols.get(column as usize).copied().unwrap_or(0);
            own.extend(columns.iter().map(address))?;
            Ok(own)
        };
        let keys = spec.key.as_ref().map(|key| &*key.columns);
        Ok(Self {
            values: of(&spec.values)?,
            keys: of(keys.unwrap_or_default())?,
        })
    }
}

/// The values that a batch reads.
#[derive(Copy, Clone)]
pub(super) struct Values<'a> {
    pub spec: &'a FillSpec,
    pub constants: &'a Constants,
    /// `None` when no row reads those before it.
    pub state: Option<&'a State>,
    pub data: &'a Data,
    pub keys: KeyRange,
    /// Whether the first row of each key lies in the first bucket, for ways.
    pub is_joined: &'a [bool],
    /// By the token of its row each cell that failed.
    pub failed: &'a FailedCells,
    pub dictionaries: &'a Dictionaries,
}

/// What a thread writes batches with.
pub(super) struct Writer {
    tier: Tier,
    picks: Picks,
    /// By row the number of a value that does not last, or of one of another column.
    others: AcVec<u32>,
    /// The bucket of each row, for more than one key.
    buckets: AcVec<i64>,
    gaps: Gaps,
    lines: LineTable,
    /// By row of data the number of the value of its key before it, for ways.
    before: AcVec<u32>,
    last: AcVec<u32>,
}

/// The rows of a batch without data.
struct Gaps {
    buckets: AcVec<i64>,
    /// What they pick.
    picks: AcVec<u32>,
    /// By row of the batch the number of its value: the gaps have the first ones, and the rows
    /// of data the others.
    values: AcVec<u32>,
}

impl Renew for Gaps {
    fn renew(&mut self, excess: &mut Excess) {
        self.buckets.renew(excess);
        self.picks.renew(excess);
        self.values.renew(excess);
    }
}

impl Gaps {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            buckets: AcVec::new_in(allocator.clone()),
            picks: AcVec::new_in(allocator.clone()),
            values: AcVec::new_in(allocator.clone()),
        }
    }

    /// Finds the gaps among the rows of `buckets`.
    fn find(&mut self, buckets: &[i64], picks: &Picks) -> KernelResult<()> {
        const NO_VALUE: u32 = u32::MAX;
        let Self { buckets: own_buckets, picks: own_picks, values } = self;
        let gaps = buckets.len() - picks.rows.len();
        values.clear();
        values.resize(buckets.len(), NO_VALUE)?;
        set_all(values, &picks.rows, gaps as u32);
        // one more, as each row writes where the next gap goes
        own_buckets.resize(gaps + 1, 0)?;
        own_picks.resize(gaps + 1, 0)?;
        let mut gap = 0;
        if gaps > 0 {
            for ((value, &bucket), &pick) in values.iter_mut().zip(buckets).zip(picks.values.iter())
            {
                if let (Some(own_bucket), Some(own_pick)) =
                    (own_buckets.get_mut(gap), own_picks.get_mut(gap))
                {
                    (*own_bucket, *own_pick) = (bucket, pick);
                }
                let is_gap = *value == NO_VALUE;
                *value = select_unpredictable(is_gap, gap as u32, *value);
                gap += is_gap as usize;
            }
        }
        own_buckets.truncate(gaps);
        own_picks.truncate(gaps);
        Ok(())
    }
}

/// The token of no row.
const NO_TOKEN: [i64; 1] = [i64::MIN];

impl<'a> Values<'a> {
    fn lasting(&self) -> Lasting {
        match self.state {
            Some(_) => Lasting::PerKey,
            None => Lasting::Not,
        }
    }

    fn data(&self, column: usize, rows: &Range<usize>) -> KernelResult<&'a [u8]> {
        Ok(self.data.column(self.spec, column)?.bytes(rows.clone()))
    }

    /// The column with the value of each key before the batch.
    fn last(&self, column: usize, is_line: bool) -> KernelResult<&'a Column> {
        let place = self.spec.carried_at(column, is_line)?;
        let column = self.state.and_then(|state| state.columns.get(place));
        column.ok_or_else(|| KernelError::invalid("a batch without the values before it"))
    }

    /// The numbers of a base column for each key and for each of `rows`, by the number of a value.
    fn numbers(
        &self,
        column: usize,
        is_line: bool,
        rows: &Range<usize>,
    ) -> KernelResult<[&'a [i64]; 2]> {
        let own: &[i64] = self.data.column(self.spec, column)?.values()?;
        let own = own.get(rows.clone()).unwrap_or_default();
        Ok([self.last(column, is_line)?.values()?, own])
    }

    fn start_i64(
        &self,
        column: usize,
        is_line: bool,
        rows: &Range<usize>,
    ) -> KernelResult<FromValues<'a, i64>> {
        let [last, own] = self.numbers(column, is_line, rows)?;
        Ok(FromValues::new(last, own))
    }

    fn end_i64(&self, end_column: usize, rows: &Range<usize>) -> KernelResult<EndValues<'a, i64>> {
        let (own_base, tail_idx) = self
            .spec
            .end_source(end_column)
            .ok_or_else(|| KernelError::invalid(format!("no end column {end_column}")))?;
        Ok(EndValues::new(
            self.last(end_column, true)?.values()?,
            self.data.base(own_base)?.values()?,
            self.data.tail(tail_idx)?.values()?,
            &self.data.nexts,
            rows.start,
        ))
    }
}

/// Adds the error of each of `tokens`, by its number, in the value `field`.
fn find_errors<'a>(
    failed: &FailedCells,
    field: u32,
    tokens: impl Iterator<Item = &'a i64>,
    errors: &mut CellErrors,
) -> KernelResult<()> {
    for (row, &token) in (0..).zip(tokens) {
        if let Some(error) = failed.find(token as u64, field) {
            // SAFETY: the data of the error lasts as long as the cells.
            unsafe { errors.push(CellError { row, ..*error }) }?;
        }
    }
    Ok(())
}

/// Adds a column of which each row picks one of the values `pieces`.
///
/// # Safety
/// As for [`RowBatch::compute_picked`].
unsafe fn tabulate(
    batch: &mut RowBatch,
    (ty, symbols): (SqlType, u64),
    pieces: &[&[u8]],
    find_errors: impl FnOnce(&mut CellErrors) -> KernelResult<()>,
) -> KernelResult<()> {
    let size: usize = pieces.iter().map(|piece| piece.len()).sum();
    let count = size / ty.vector_width().unwrap_or(1);
    // SAFETY: forwarded to the caller.
    unsafe {
        batch.compute_picked((ty, symbols), count, |vector, errors| {
            let mut target = vector.dense_bytes(count)?;
            for piece in pieces {
                let (own, rest) = target.split_at_mut(piece.len());
                own.copy_from_slice(piece);
                target = rest;
            }
            find_errors(errors)
        })
    }
}

/// The number of the value that the row `row` in `bucket` picks, and whether that is its own.
fn picked(
    (picks, lines): (&Picks, &LineTable),
    (row, bucket): (usize, i64),
    keys: u32,
) -> (usize, bool) {
    let value = picks.values.get(row).copied().unwrap_or(0);
    let is_own = value >= keys && bucket == lines.ends(value as usize)[0];
    (value as usize, is_own)
}

/// Adds the error of each row whose line has an end that failed: the one of the earlier end.
#[cold]
fn find_line_errors(
    table: (&Picks, &LineTable),
    (failed, field): (&FailedCells, u32),
    buckets: &[i64],
    keys: u32,
    from: FromValues<'_, i64>,
    to: EndValues<'_, i64>,
    errors: &mut CellErrors,
) -> KernelResult<()> {
    for (row, &bucket) in buckets.iter().enumerate() {
        let (value, is_own) = picked(table, (row, bucket), keys);
        let [x1, x2] = table.1.ends(value);
        let from_err = failed.find(from.get(value as u32) as u64, field);
        let to_err = failed.find(to.get(value as u32) as u64, field);
        let error = match () {
            _ if is_own => from_err,
            // the value of its end: that of the last row of a FILL without a key, or NULL
            _ if x1 == x2 => to_err,
            _ if x1 < x2 => from_err.or(to_err),
            _ => to_err.or(from_err),
        };
        if let Some(error) = error {
            // SAFETY: as in `find_errors`.
            unsafe { errors.push(CellError { row: row as u32, ..*error }) }?;
        }
    }
    Ok(())
}

/// Has each of `rows` pick a value of its own, whose numbers start at `first`.
fn set_all(picks: &mut [u32], rows: &[u32], first: u32) {
    for (value, &row) in (first..).zip(rows) {
        if let Some(own) = picks.get_mut(row as usize) {
            *own = value;
        }
    }
}

impl Renew for Writer {
    fn renew(&mut self, excess: &mut Excess) {
        self.picks.renew(excess);
        self.others.renew(excess);
        self.buckets.renew(excess);
        self.gaps.renew(excess);
        self.lines.renew(excess);
        self.before.renew(excess);
        self.last.renew(excess);
    }
}

impl Writer {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            tier: Tier::detect(),
            picks: Picks::new(allocator),
            others: AcVec::new_in(allocator.clone()),
            buckets: AcVec::new_in(allocator.clone()),
            gaps: Gaps::new(allocator),
            lines: LineTable::new(allocator),
            before: AcVec::new_in(allocator.clone()),
            last: AcVec::new_in(allocator.clone()),
        }
    }

    /// Writes the rows of the buckets that `starts` lists, and behind them the next one or no
    /// instant. Their first row of data is `first` or comes later. Returns the number of rows, and
    /// that of the rows of data in them.
    pub fn write(
        &mut self,
        grid: &Grid,
        values: Values,
        first: usize,
        starts: &[i64],
        key_columns: &[ColumnDesc],
        batch: &mut RowBatch,
    ) -> KernelResult<(usize, usize)> {
        let Values {
            spec, constants, data, keys, failed, dictionaries, ..
        } = values;
        let lasting = values.lasting();
        let buckets: &[i64] = data.base(spec.bucket_at())?.values()?;
        let rest = buckets.get(first..).unwrap_or_default();
        let own = data.keys.get(first..).unwrap_or_default();
        let lines = starts.split_last().map_or(&[][..], |(_, lines)| lines);
        let fixed_width = match (keys.len, lines.first(), lines.last()) {
            (1, Some(&first), Some(&last)) => grid.buckets.fixed_width(first, last),
            _ => None,
        };
        let taken = self.picks.find(
            lines,
            keys,
            spec.is_data_first,
            lasting,
            fixed_width,
            (rest, own),
        )?;
        let rows = &(first..first + taken);
        let count = lines.len() * keys.len as usize;
        if spec.has_ways {
            self.find_before(data, keys, rows)?;
        }
        let buckets = match keys.len {
            1 => lines,
            _ => {
                self.buckets.resize(count, 0)?;
                dispatch(
                    self.tier,
                    FillBuckets {
                        lines,
                        key_count: keys.len as usize,
                        out: &mut self.buckets[..count],
                    },
                );
                &self.buckets[..count]
            }
        };
        let has_no_gaps = taken == count && failed.is_empty() && !spec.has_ways;
        // where most rows have data, only the others take a value from a line
        let has_few_gaps =
            !has_no_gaps && 2 * taken >= count && failed.is_empty() && !spec.has_ways;
        if spec.has_lines() && !has_no_gaps {
            let from = values.start_i64(spec.bucket_at(), true, rows)?;
            let to = values.end_i64(spec.end_at(), rows)?;
            if has_few_gaps {
                if spec.has_linear {
                    self.gaps.find(buckets, &self.picks)?;
                    self.lines
                        .weigh_direct(&self.gaps.buckets, &self.gaps.picks, from, to)?;
                }
            } else {
                self.lines
                    .begin_resolved(from, to, keys.len as usize + taken)?;
                if spec.has_linear {
                    let picks = self.picks.values.get(..count);
                    self.lines.weigh(buckets, picks.unwrap_or_default())?;
                }
            }
        }
        let token = spec.token_at();
        let symbols_of = |field: u32| dictionaries.values.get(field as usize).copied();
        let own_tokens = match failed.is_empty() {
            true => &[],
            false => data
                .column(spec, token)?
                .values()?
                .get(rows.clone())
                .unwrap_or_default(),
        };
        for columns in spec.output.iter() {
            let fields = columns.fields.clone().map(|field| field as u32);
            match columns.source {
                Source::Bucket => batch.compute(spec.bucket_type, 0, |vector, _| {
                    vector.dense(count)?.copy_from_slice(buckets);
                    Ok(())
                })?,
                Source::Key => {
                    batch.copy_rows(self.picks.keys.get(..count).unwrap_or_default())?;
                    let own = key_columns.get(columns.fields.clone()).unwrap_or_default();
                    for (column, at) in own.iter().zip(columns.fields.clone()) {
                        let symbols = dictionaries.keys.get(at).copied().unwrap_or(0);
                        // SAFETY: the columns have a row for each key.
                        unsafe { batch.select(&ColumnDesc { symbols, ..*column }) }?;
                    }
                }
                Source::Current => {
                    if lasting == Lasting::Not {
                        batch.copy_rows(self.picks.values.get(..count).unwrap_or_default())?;
                    } else {
                        self.others.clear();
                        self.others.resize(count, 0)?;
                        set_all(&mut self.others, &self.picks.rows, 1);
                        batch.copy_rows(&self.others)?;
                    }
                    for index in fields {
                        let pieces = [constants.value(index), values.data(index as usize, rows)?];
                        let ty = (spec.type_of(index)?, symbols_of(index).unwrap_or(0));
                        // SAFETY: a list has numbers of these values, here and below.
                        unsafe {
                            tabulate(batch, ty, &pieces, |errors| {
                                let tokens = NO_TOKEN.iter().chain(own_tokens);
                                find_errors(failed, index, tokens, errors)
                            })
                        }?;
                    }
                }
                Source::Previous => {
                    if has_no_gaps {
                        if self.picks.is_sequential {
                            for index in fields {
                                let at = index as usize;
                                let bytes = values.data(at, rows)?;
                                let ty = spec.type_of(index)?;
                                let symbols = symbols_of(index).unwrap_or(0);
                                batch.compute(ty, symbols, |vector, _| {
                                    vector.dense_bytes(count)?.copy_from_slice(bytes);
                                    Ok(())
                                })?;
                            }
                        } else {
                            self.others.clear();
                            self.others.resize(count, 0)?;
                            set_all(&mut self.others, &self.picks.rows, 0);
                            batch.copy_rows(&self.others)?;
                            for index in fields {
                                let at = index as usize;
                                let bytes = values.data(at, rows)?;
                                let ty = spec.type_of(index)?;
                                let symbols = symbols_of(index).unwrap_or(0);
                                // SAFETY: `self.others` holds data row indices in `0..taken`.
                                unsafe {
                                    batch.compute_picked((ty, symbols), taken, |vector, _| {
                                        vector.dense_bytes(taken)?.copy_from_slice(bytes);
                                        Ok(())
                                    })
                                }?;
                            }
                        }
                        continue;
                    }
                    batch.copy_rows(self.picks.values.get(..count).unwrap_or_default())?;
                    for index in fields {
                        let at = index as usize;
                        let last = values.last(at, false)?;
                        let pieces = [last.bytes(0..keys.len as usize), values.data(at, rows)?];
                        let ty = (last.ty, symbols_of(index).unwrap_or(0));
                        unsafe {
                            tabulate(batch, ty, &pieces, |errors| {
                                if failed.is_empty() {
                                    return Ok(());
                                }
                                let tokens = values.numbers(token, false, rows)?;
                                find_errors(failed, index, tokens.into_iter().flatten(), errors)
                            })
                        }?;
                    }
                }
                Source::PreviousOf(other) => {
                    self.others.clear();
                    let picked = self.picks.values.get(..count).unwrap_or_default();
                    self.others.extend_from_slice(picked)?;
                    set_all(&mut self.others, &self.picks.rows, keys.len + taken as u32);
                    batch.copy_rows(&self.others)?;
                    let other_at = other as usize;
                    let last = values.last(other_at, false)?;
                    let last_bytes = last.bytes(0..keys.len as usize);
                    let other_bytes = values.data(other_at, rows)?;
                    for own in fields {
                        let pieces = [last_bytes, other_bytes, values.data(own as usize, rows)?];
                        let ty = (last.ty, symbols_of(own).unwrap_or(0));
                        unsafe {
                            tabulate(batch, ty, &pieces, |errors| {
                                if failed.is_empty() {
                                    return Ok(());
                                }
                                let tokens = values.numbers(token, false, rows)?;
                                find_errors(failed, other, tokens.into_iter().flatten(), errors)?;
                                let before = keys.len + taken as u32;
                                for (row, &token) in (before..).zip(own_tokens) {
                                    if let Some(error) = failed.find(token as u64, own) {
                                        errors.push(CellError { row, ..*error })?;
                                    }
                                }
                                Ok(())
                            })
                        }?;
                    }
                }
                Source::Linear => {
                    if has_no_gaps {
                        if self.picks.is_sequential {
                            for index in fields {
                                let at = index as usize;
                                let ty = spec.type_of(index)?;
                                let bytes = values.data(at, rows)?;
                                batch.compute(ty, 0, |vector, _| {
                                    vector.dense_bytes(count)?.copy_from_slice(bytes);
                                    Ok(())
                                })?;
                            }
                        } else {
                            self.others.clear();
                            self.others.resize(count, 0)?;
                            set_all(&mut self.others, &self.picks.rows, 0);
                            batch.copy_rows(&self.others)?;
                            for index in fields {
                                let at = index as usize;
                                let ty = spec.type_of(index)?;
                                let bytes = values.data(at, rows)?;
                                // SAFETY: `self.others` holds data row indices in `0..taken`.
                                unsafe {
                                    batch.compute_picked((ty, 0), taken, |vector, _| {
                                        vector.dense_bytes(taken)?.copy_from_slice(bytes);
                                        Ok(())
                                    })
                                }?;
                            }
                        }
                        continue;
                    }
                    if has_few_gaps {
                        batch.copy_rows(&self.gaps.values)?;
                    }
                    for index in fields {
                        let (at, end) = (index as usize, spec.end_of(index)?);
                        let (_, tail_idx) = spec
                            .end_source(end)
                            .ok_or_else(|| KernelError::invalid(format!("no end column {end}")))?;
                        let ty = spec.type_of(index)?;
                        let last_from = values.last(at, true)?;
                        let last_to = values.last(end, true)?;
                        if has_few_gaps {
                            // SAFETY: the list has numbers of the gaps and of the rows of data.
                            unsafe {
                                batch.compute_picked((ty, 0), count, |vector, _| {
                                    self.lines.write(
                                        ty,
                                        last_from,
                                        last_to,
                                        data,
                                        at,
                                        tail_idx,
                                        rows,
                                        &self.gaps.picks,
                                        None,
                                        vector,
                                    )
                                })
                            }?;
                            continue;
                        }
                        batch.compute(ty, 0, |vector, errors| {
                            let picks = self.picks.values.get(..count).unwrap_or_default();
                            self.lines.write(
                                ty,
                                last_from,
                                last_to,
                                data,
                                at,
                                tail_idx,
                                rows,
                                picks,
                                Some(&self.picks.rows),
                                vector,
                            )?;
                            if failed.is_empty() {
                                return Ok(());
                            }
                            let from = values.start_i64(token, true, rows)?;
                            let to = values.end_i64(token + 1, rows)?;
                            let table = (&self.picks, &self.lines);
                            find_line_errors(
                                table,
                                (failed, index),
                                buckets,
                                keys.len,
                                from,
                                to,
                                errors,
                            )
                        })?;
                    }
                }
                Source::Way => {
                    for index in fields {
                        batch.compute(SqlType::DOUBLE, 0, |vector, errors| {
                            let lengths = vector.dense::<f64>(count)?;
                            // SAFETY: the values and the data last for the batch, whose texts
                            // are readable.
                            unsafe {
                                self.write_ways(grid, &values, index, starts, rows, lengths)
                            }?;
                            for (&row, &token) in self.picks.rows.iter().zip(own_tokens) {
                                if let Some(error) = failed.find(token as u64, index) {
                                    unsafe { errors.push(CellError { row, ..*error }) }?;
                                }
                            }
                            Ok(())
                        })?;
                    }
                }
            }
        }
        Ok((count, taken))
    }

    /// Finds the value of its key before each of `rows`.
    fn find_before(
        &mut self,
        data: &Data,
        keys: KeyRange,
        rows: &Range<usize>,
    ) -> KernelResult<()> {
        self.last.clear();
        self.last.extend(0..keys.len)?;
        self.before.clear();
        for (value, &key) in (keys.len..).zip(data.keys.get(rows.clone()).unwrap_or_default()) {
            let last = self.last.get_mut((key - keys.first) as usize);
            self.before
                .push(last.map_or(0, |last| std::mem::replace(last, value)))?;
        }
        Ok(())
    }

    /// Writes the length of the way that falls into the bucket of each row.
    ///
    /// # Safety
    /// The values `field` are readable.
    unsafe fn write_ways(
        &self,
        grid: &Grid,
        values: &Values,
        field: u32,
        starts: &[i64],
        rows: &Range<usize>,
        lengths: &mut [f64],
    ) -> KernelResult<()> {
        let (at, end) = (field as usize, values.spec.end_of(field)?);
        let (_, tail_idx) = values
            .spec
            .end_source(end)
            .ok_or_else(|| KernelError::invalid(format!("no end column {end}")))?;
        let count = values.keys.len as usize;
        let base_views: &[View] = values.data.base(at)?.values()?;
        let from = FromValues::new(
            values.last(at, true)?.values()?,
            base_views.get(rows.clone()).unwrap_or_default(),
        );
        let to = EndValues::new(
            values.last(end, true)?.values()?,
            base_views,
            values.data.tail(tail_idx)?.values()?,
            &values.data.nexts,
            rows.start,
        );
        let way_from = |value: usize| {
            // SAFETY: forwarded to the caller.
            unsafe { way_of(from.get(value as u32)) }
        };
        let way_to = |value: usize| {
            // SAFETY: forwarded to the caller.
            unsafe { way_of(to.get(value as u32)) }
        };
        const WAY_BATCH: usize = 256;
        let mut steps = [WayStep::ZERO; WAY_BATCH];
        let mut step_count = 0usize;
        let line_count = (lengths.len() / count.max(1)).min(starts.len().saturating_sub(1));
        let mut row = 0usize;
        for line_idx in 0..line_count {
            let bucket = starts[line_idx];
            let next = match starts[line_idx + 1] {
                nulls::LONG => grid.buckets.after(bucket),
                next => next,
            };
            for _ in 0..count {
                let table = (&self.picks, &self.lines);
                let (value, is_own) = picked(table, (row, bucket), count as u32);
                let [x1, x2] = self.lines.ends(value);
                lengths[row] = 0.0;
                if is_own {
                    if let Some(own) = way_from(value)? {
                        lengths[row] = own.length();
                        let key = self.picks.keys.get(row).map_or(0, |&key| key as usize);
                        if values.is_joined.get(key) == Some(&true) {
                            if step_count + 2 > WAY_BATCH {
                                Way::add_steps(self.tier, &steps[..step_count], lengths);
                                step_count = 0;
                            }
                            let before = self.before.get(value - count);
                            let before = before.map_or(0, |&before| before as usize);
                            if self.lines.ends(before)[0] < bucket {
                                if let Some(before) = way_from(before)? {
                                    steps[step_count] =
                                        own.previous_step(&before, bucket, row as u32);
                                    step_count += 1;
                                }
                            }
                            if x2 > x1 && next != nulls::LONG {
                                if let Some(after) = way_to(value)? {
                                    steps[step_count] = own.next_step(&after, next, row as u32);
                                    step_count += 1;
                                }
                            }
                        }
                    }
                } else if x1 != x2 && next != nulls::LONG {
                    if let (Some(from), Some(to)) = (way_from(value)?, way_to(value)?) {
                        if step_count == WAY_BATCH {
                            Way::add_steps(self.tier, &steps[..step_count], lengths);
                            step_count = 0;
                        }
                        let (from, to) = if x1 < x2 { (from, to) } else { (to, from) };
                        steps[step_count] =
                            from.part_step(&to, next as i128 - bucket as i128, row as u32);
                        step_count += 1;
                    }
                }
                row += 1;
            }
        }
        if step_count > 0 {
            Way::add_steps(self.tier, &steps[..step_count], lengths);
        }
        Ok(())
    }
}

struct FillBuckets<'a> {
    lines: &'a [i64],
    key_count: usize,
    out: &'a mut [i64],
}

impl SimdTask for FillBuckets<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { lines, key_count, out } = self;
        let ptr = out.as_mut_ptr();
        let mut offset = 0usize;
        for &bucket in lines {
            let v = i64x8::splat(bucket);
            let mut j = 0usize;
            while j + 8 <= key_count {
                // SAFETY: `offset + j + 8 <= lines.len() * key_count == out.len()`.
                unsafe {
                    ptr.add(offset + j).cast::<i64x8>().write_unaligned(v);
                }
                j += 8;
            }
            while j < key_count {
                // SAFETY: `offset + j < out.len()`.
                unsafe {
                    *ptr.add(offset + j) = bucket;
                }
                j += 1;
            }
            offset += key_count;
        }
    }
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use crate::kernel::simd::Isa;

    #[test]
    fn fill_buckets_simd_matches_scalar_all_tiers() {
        let lines = [i64::MIN + 1, -1_000, 0, 42, i64::MAX - 1, i64::MAX];
        for &key_count in &[1usize, 2, 7, 8, 9, 15, 16, 17] {
            let mut expected = Vec::with_capacity(lines.len() * key_count);
            for &b in &lines {
                expected.resize(expected.len() + key_count, b);
            }
            for &isa in Isa::ALL {
                let Ok(tier) = Tier::new(isa) else {
                    continue;
                };
                let mut out = vec![0i64; lines.len() * key_count];
                dispatch(
                    tier,
                    FillBuckets { lines: &lines, key_count, out: &mut out },
                );
                assert_eq!(out, expected, "isa={isa:?} key_count={key_count}");
            }
        }
    }
}
