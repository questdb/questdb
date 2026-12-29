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

//! The join without an equality: every row of one side meets every row of the other.
//!
//! The build side is a [`Side`]: its drivers copy the batches into pieces of
//! [`BATCH_ROWS`] rows, and the one that seals the side moves them into one run per column,
//! which costs no more than one row that meets them. No one writes it while threads join.
//! They stream the other side in batches, and a [`BlockDriver`] joins each with the side.
//!
//! # Pairs
//!
//! A batch meets the side in windows of as many rows, which the caches hold. One row of
//! the shorter of batch and window meets all rows of the longer at once. The pairs need no
//! list of rows: a column of the short side is a constant, one of the long side is as it
//! was. The residual so evaluates over the longest vectors there are, and a CROSS JOIN
//! returns columns without touching a value. The pairs that pass a residual are lists of
//! rows, which fill a batch over many tests.
//!
//! A SEMI or ANTI join drops each row of the batch at its first pair that passes.
//! It takes one build row at a time and pairs it with the rows still open, which wastes
//! no test. Once few rows are open, it takes one of them at a time instead, with more
//! build rows each time.
//!
//! A join whose output follows the rows of the batch pairs them the other way round: a row
//! meets the whole build side before the next one does. If the build side is short, many
//! rows meet it at once, and lists tell the rows of the pairs.
//!
//! # Rows without a match
//!
//! A batch knows which of its rows matched once it met the whole side. The rows of a
//! [`Side`] keep a byte each, which any thread sets; a [`SideReader`] reads the rows by it
//! once every probe ended.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::pieces::columns_from;
use crate::kernel::expr::state::{Options, State};
use crate::kernel::expr::types::{null_bytes, tag, SqlType};
use crate::kernel::join::fold::Rank;
use crate::kernel::join::lists::{is_enough, list_rows, TakeAt};
use crate::kernel::join::spec::{JoinKind, PairColumn};
use crate::kernel::lists::{copied, renew_swapped, room_for, Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::row_store::{ColumnBuffer, ColumnReader, RowBatch};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::BATCH_ROWS;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

/// The batches of pairs that one call tests at most.
const ROUNDS: usize = 16;
/// The open rows below which a join that looks for one pair per row takes them one at a
/// time, and the build rows that each meets first.
const FEW_ROWS: usize = 64;

/// At most [`BATCH_ROWS`] rows that a driver collected.
struct Piece {
    rows: usize,
    columns: AcVec<ColumnBuffer>,
}

impl Piece {
    fn new(types: &[SqlType], allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut columns = AcVec::with_capacity_in(types.len(), allocator.clone())?;
        for &ty in types {
            columns.push(ColumnBuffer::new(ty, allocator)?)?;
        }
        Ok(Self { rows: 0, columns })
    }
}

/// What a plan knows of the build side.
pub struct SideSpec {
    /// The columns of a batch that the join reads or returns.
    columns: AcVec<u32>,
    types: AcVec<SqlType>,
    /// Whether the join returns rows of the side by whether they matched.
    is_marked: bool,
    /// Optional `(stored_column, type)` for folding a keyless SEMI/ANTI inequality build side
    /// down to its at most 4 deciding rows (min, max, NULL, finite), see [`Fold::Extremes`].
    extremes: Option<(u32, SqlType)>,
}

impl SideSpec {
    pub fn new(
        columns: &[(u32, SqlType)],
        is_marked: bool,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Self::with_extremes(columns, is_marked, None, allocator)
    }

    pub fn with_extremes(
        columns: &[(u32, SqlType)],
        is_marked: bool,
        extremes: Option<(u32, SqlType)>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut spec = Self {
            columns: AcVec::with_capacity_in(columns.len(), allocator.clone())?,
            types: AcVec::with_capacity_in(columns.len(), allocator.clone())?,
            is_marked,
            extremes,
        };
        for &(column, ty) in columns {
            spec.columns.push(column)?;
            spec.types.push(ty)?;
        }
        Ok(spec)
    }

    pub(super) fn is_compatible_with(&self, other: &Self) -> bool {
        self.types[..] == other.types[..]
            && self.is_marked == other.is_marked
            && self.extremes == other.extremes
    }
}

/// The rows of a side that one driver collects.
pub struct SideDriver {
    spec: Arc<SideSpec, QdbAllocator>,
    tier: Tier,
    readers: AcVec<ColumnReader>,
    pieces: AcVec<Piece>,
    /// The texts of each column. None before the first row, as of the pieces.
    arenas: AcVec<Arena>,
    moved: AcVec<ColumnDesc>,
}

impl Renew for SideDriver {
    fn renew(&mut self, excess: &mut Excess) {
        self.readers.iter_mut().for_each(|own| own.renew(excess));
        self.pieces.renew(excess);
        self.arenas.renew(excess);
        self.moved.renew(excess);
    }
}

impl SideDriver {
    pub fn new(spec: Arc<SideSpec, QdbAllocator>, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut readers = AcVec::with_capacity_in(spec.types.len(), allocator.clone())?;
        for &ty in spec.types.iter() {
            readers.push(ColumnReader::new(ty, allocator)?)?;
        }
        Ok(Self {
            spec,
            tier: Tier::detect(),
            readers,
            pieces: AcVec::new_in(allocator.clone()),
            arenas: AcVec::new_in(allocator.clone()),
            moved: AcVec::new_in(allocator.clone()),
        })
    }

    pub(super) fn spec(&self) -> &Arc<SideSpec, QdbAllocator> {
        &self.spec
    }

    /// Keeps the rows of a batch of any size. `lasting` is as for
    /// [`BuildDriver::push`](crate::kernel::join::BuildDriver::push).
    ///
    /// # Safety
    /// The columns describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load), for the call.
    pub unsafe fn push(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
        lasting: &[u8],
    ) -> KernelResult<()> {
        let allocator = self.pieces.allocator().clone();
        self.arenas
            .resize_with(self.spec.types.len(), || Arena::new(allocator.clone()))?;
        let mut first = 0;
        while first < rows {
            let filled = match self.pieces.last() {
                Some(piece) if piece.rows < BATCH_ROWS => piece.rows,
                _ => {
                    self.pieces
                        .push(Piece::new(&self.spec.types, &allocator)?)?;
                    0
                }
            };
            let len = (BATCH_ROWS - filled).min(rows - first);
            let Self { spec, tier, readers, pieces, arenas, moved } = self;
            let input = columns_from(columns, first, moved)?;
            let Some(piece) = pieces.last_mut() else {
                break;
            };
            let targets = piece.columns.iter_mut().zip(arenas.iter_mut());
            for ((&column, reader), (target, arena)) in
                spec.columns.iter().zip(readers.iter_mut()).zip(targets)
            {
                let desc = input.get(column as usize).ok_or_else(no_column)?;
                // SAFETY: forwarded to the caller, in this block.
                unsafe {
                    reader.read(desc, column, len, *tier)?;
                    let is_lasting = lasting.get(column as usize).is_some_and(|&byte| byte != 0);
                    if reader.ty().is_variable() && !is_lasting {
                        reader.keep_texts(arena)?;
                    }
                    for error in reader.errors() {
                        let row = error.row + filled as u32;
                        target.errors.push(CellError { row, ..*error })?;
                    }
                }
                let bytes = reader.vector().bytes();
                let from = filled * target.vector.width();
                // the rows before stay when the vector grows
                target
                    .vector
                    .dense_bytes(filled + len)?
                    .get_mut(from..from + bytes.len())
                    .ok_or_else(no_column)?
                    .copy_from_slice(bytes);
            }
            piece.rows += len;
            first += len;
        }
        Ok(())
    }
}

/// The rows that the drivers of a side collected.
struct Collected {
    pieces: AcVec<Piece>,
    /// The texts of each column, by driver.
    arenas: AcVec<AcVec<Arena>>,
}

/// The build side of the join in one execution, which every thread reads.
pub struct Side {
    spec: Arc<SideSpec, QdbAllocator>,
    collected: Mutex<Collected>,
    sealed: OnceLock<Sealed>,
}

/// The rows of a side, and behind them one whose values are all NULL.
struct Sealed {
    rows: usize,
    /// The memory of the columns.
    _columns: AcVec<ColumnBuffer>,
    _arenas: AcVec<AcVec<Arena>>,
    descs: AcVec<ColumnDesc>,
    /// Whether each row matched, if the side has marks.
    marks: AcVec<AtomicU8>,
    /// Whether all of them are set.
    is_all_marked: AtomicBool,
}

// SAFETY: a sealed side changes only through the atomics of its marks, and the pointers of
// its columns lead into its own memory or into memory that lasts as long, see
// `SideDriver::push`.
unsafe impl Sync for Sealed {}
// SAFETY: as above.
unsafe impl Send for Sealed {}
// SAFETY: as above: what a driver collected leads into its own pieces and arenas.
unsafe impl Send for Collected {}

impl Sealed {
    /// The row whose values are all NULL.
    fn null_row(&self) -> u32 {
        self.rows as u32
    }

    fn is_marked(&self, row: usize) -> bool {
        self.marks
            .get(row)
            .is_some_and(|mark| mark.load(Ordering::Relaxed) != 0)
    }

    fn mark(&self, row: usize) {
        if let Some(mark) = self.marks.get(row) {
            if mark.load(Ordering::Relaxed) == 0 {
                mark.store(1, Ordering::Relaxed);
            }
        }
    }

    /// Marks all rows, which the first batch does that meets them without a residual.
    fn mark_all(&self) {
        if !self.marks.is_empty() && !self.is_all_marked.load(Ordering::Relaxed) {
            for mark in self.marks.iter() {
                mark.store(1, Ordering::Relaxed);
            }
            self.is_all_marked.store(true, Ordering::Relaxed);
        }
    }
}

impl Side {
    pub fn new(spec: Arc<SideSpec, QdbAllocator>, allocator: &QdbAllocator) -> Self {
        Self {
            spec,
            collected: Mutex::new(Collected {
                pieces: AcVec::new_in(allocator.clone()),
                arenas: AcVec::new_in(allocator.clone()),
            }),
            sealed: OnceLock::new(),
        }
    }

    /// Makes the side as it was when it was new, for the next execution.
    pub fn renew(&mut self, excess: &mut Excess) {
        self.sealed.take();
        let collected = self.collected.get_mut();
        let Collected { pieces, arenas } = collected.unwrap_or_else(PoisonError::into_inner);
        pieces.renew(excess);
        arenas.renew(excess);
    }

    pub(super) fn spec(&self) -> &Arc<SideSpec, QdbAllocator> {
        &self.spec
    }

    /// Takes the rows of a driver whose input ended. Drivers may finish at once.
    pub fn finish(&self, driver: &mut SideDriver) -> KernelResult<()> {
        if !Arc::ptr_eq(&driver.spec, &self.spec) && !driver.spec.is_compatible_with(&self.spec) {
            return Err(KernelError::invalid("a part of another join"));
        }
        let mut collected = self.collected.lock().map_err(|_| poisoned())?;
        if self.sealed.get().is_some() {
            return Err(KernelError::invalid("a driver finished after its side"));
        }
        let allocator = driver.pieces.allocator().clone();
        for piece in driver.pieces.iter_mut() {
            let empty = Piece::new(&[], &allocator)?;
            collected.pieces.push(std::mem::replace(piece, empty))?;
        }
        driver.pieces.clear();
        let arenas = std::mem::replace(&mut driver.arenas, AcVec::new_in(allocator));
        Ok(collected.arenas.push(arenas)?)
    }

    /// Ends the side once every driver finished. `symbols` has the address of the dictionary
    /// of each column of a batch, 0 for one that is no SYMBOL. Later calls do nothing.
    pub fn seal(&self, symbols: &[u64]) -> KernelResult<()> {
        let mut collected = self.collected.lock().map_err(|_| poisoned())?;
        if self.sealed.get().is_some() {
            return Ok(());
        }
        let Collected { pieces, arenas } = &mut *collected;
        let allocator = pieces.allocator().clone();
        let rows = pieces.iter().map(|piece| piece.rows).sum::<usize>();
        if rows >= i32::MAX as usize {
            return Err(KernelError::query(
                "a join without an equality builds too many rows",
            ));
        }
        let count = self.spec.types.len();
        let mut columns = AcVec::with_capacity_in(count, allocator.clone())?;
        let mut descs = AcVec::with_capacity_in(count, allocator.clone())?;
        let kept_rows = self.spec.extremes.and_then(|(col, ty)| {
            let has_errors = pieces
                .iter()
                .any(|p| p.columns.iter().any(|c| !c.errors.records().is_empty()));
            if rows > 4 && !has_errors && !self.spec.is_marked {
                select_extremes_rows(pieces, col as usize, ty)
            } else {
                None
            }
        });
        let rows = if let Some((kept, len)) = kept_rows {
            let kept = &kept[..len];
            for (at, (&ty, &column)) in self
                .spec
                .types
                .iter()
                .zip(self.spec.columns.iter())
                .enumerate()
            {
                let mut whole = gather_selected(pieces, at, ty, kept, &allocator)?;
                descs.push(ColumnDesc {
                    symbols: symbols.get(column as usize).copied().unwrap_or(0),
                    ..whole.describe(kept.len() + 1)?
                })?;
                columns.push(whole)?;
                if ty != SqlType::VARCHAR {
                    for arena in arenas.iter_mut().filter_map(|arenas| arenas.get_mut(at)) {
                        *arena = Arena::new(allocator.clone());
                    }
                }
            }
            kept.len()
        } else {
            for (at, (&ty, &column)) in self
                .spec
                .types
                .iter()
                .zip(self.spec.columns.iter())
                .enumerate()
            {
                let mut whole = gather(pieces, at, ty, rows, &allocator)?;
                descs.push(ColumnDesc {
                    symbols: symbols.get(column as usize).copied().unwrap_or(0),
                    ..whole.describe(rows + 1)?
                })?;
                columns.push(whole)?;
                if ty != SqlType::VARCHAR {
                    // the description copied the values, see `kernel::expr::output`
                    for arena in arenas.iter_mut().filter_map(|arenas| arenas.get_mut(at)) {
                        *arena = Arena::new(allocator.clone());
                    }
                }
            }
            rows
        };
        let mut marks = AcVec::new_in(allocator.clone());
        if self.spec.is_marked {
            marks.resize_with(rows, AtomicU8::default)?;
        }
        pieces.clear();
        let _arenas = std::mem::replace(arenas, AcVec::new_in(allocator));
        let _ = self.sealed.set(Sealed {
            rows,
            _columns: columns,
            _arenas,
            descs,
            marks,
            is_all_marked: AtomicBool::new(false),
        });
        Ok(())
    }

    fn sealed(&self) -> KernelResult<&Sealed> {
        self.sealed
            .get()
            .ok_or_else(|| KernelError::invalid("a join reads a side that is not sealed"))
    }

    pub fn rows(&self) -> KernelResult<usize> {
        Ok(self.sealed()?.rows)
    }

    /// The units of [`BATCH_ROWS`] rows that a [`SideReader`] reads one at a time.
    pub fn units(&self) -> KernelResult<usize> {
        Ok(self.rows()?.div_ceil(BATCH_ROWS))
    }
}

/// Moves column `at` of the pieces, of type `ty`, into one run of `rows` values and a NULL.
fn gather(
    pieces: &mut [Piece],
    at: usize,
    ty: SqlType,
    rows: usize,
    allocator: &QdbAllocator,
) -> KernelResult<ColumnBuffer> {
    let null =
        null_bytes(ty).ok_or_else(|| KernelError::invalid(format!("{ty} has no NULL value")))?;
    let mut whole = ColumnBuffer::new(ty, allocator)?;
    let width = whole.vector.width();
    let mut first = 0;
    for piece in pieces.iter_mut() {
        let column = piece.columns.get_mut(at).ok_or_else(no_column)?;
        let column = std::mem::replace(column, ColumnBuffer::new(ty, allocator)?);
        if first == 0 {
            whole = column;
            whole.vector.dense_bytes(rows + 1)?;
        } else {
            for error in column.errors.records() {
                let row = error.row + first as u32;
                // SAFETY: the data of the error lies in the side.
                unsafe { whole.errors.push(CellError { row, ..*error }) }?;
            }
            let bytes = column.vector.bytes();
            let values = whole.vector.dense_bytes(rows + 1)?;
            values
                .get_mut(first * width..)
                .and_then(|values| values.get_mut(..bytes.len()))
                .ok_or_else(no_column)?
                .copy_from_slice(bytes);
        }
        first += piece.rows;
    }
    let values = whole.vector.dense_bytes(rows + 1)?;
    let last = values.iter_mut().skip(rows * width);
    last.zip(null).for_each(|(byte, null)| *byte = null);
    Ok(whole)
}

/// Selects the at most 4 deciding row indices (min, max, NULL, and a finite value) from `pieces`
/// on column `at` of numeric/temporal type `ty`, matching [`Fold::Extremes`].
fn select_extremes_rows(pieces: &[Piece], at: usize, ty: SqlType) -> Option<([usize; 4], usize)> {
    fn scan<T: Rank>(pieces: &[Piece], at: usize) -> Option<([usize; 4], usize)> {
        let mut least = (0i64, 0usize);
        let mut greatest = (0i64, 0usize);
        let mut least_value = (0i64, 0usize);
        let mut finite = 0usize;
        let mut seen = false;
        let mut base = 0usize;
        let width = size_of::<T>();
        for piece in pieces {
            let col = piece.columns.get(at)?;
            let bytes = col.vector.bytes();
            if bytes.len() < piece.rows * width {
                return None;
            }
            for i in 0..piece.rows {
                let row = base + i;
                // SAFETY: `bytes` has at least `piece.rows * size_of::<T>()` readable bytes.
                let val = unsafe { (bytes.as_ptr().add(i * width) as *const T).read_unaligned() };
                let rank = val.rank();
                if !seen {
                    seen = true;
                    least = (rank, row);
                    greatest = (rank, row);
                    least_value = (rank.wrapping_sub(1), row);
                    finite = row;
                } else {
                    if rank < least.0 {
                        least = (rank, row);
                    }
                    if rank > greatest.0 {
                        greatest = (rank, row);
                    }
                    if T::is_finite(rank) {
                        finite = row;
                    }
                    let shifted = rank.wrapping_sub(1);
                    if shifted < least_value.0 {
                        least_value = (shifted, row);
                    }
                }
            }
            base += piece.rows;
        }
        if !seen {
            return None;
        }
        let has_finite = T::is_finite(least_value.0.wrapping_add(1)) || T::is_finite(greatest.0);
        let mut picked = [
            least.1,
            greatest.1,
            least_value.1,
            if has_finite { least.1 } else { finite },
        ];
        picked.sort_unstable();
        let mut out = [0usize; 4];
        let mut len = 0usize;
        for row in picked {
            if len == 0 || out[len - 1] != row {
                out[len] = row;
                len += 1;
            }
        }
        Some((out, len))
    }

    match ty.tag() {
        tag::BYTE => scan::<i8>(pieces, at),
        tag::SHORT => scan::<i16>(pieces, at),
        tag::INT => scan::<i32>(pieces, at),
        tag::LONG | tag::DATE | tag::TIMESTAMP => scan::<i64>(pieces, at),
        tag::FLOAT => scan::<f32>(pieces, at),
        tag::DOUBLE => scan::<f64>(pieces, at),
        _ => None,
    }
}

/// Copies only the selected `kept` global row indices (ascending) of column `at` across `pieces`,
/// plus a trailing NULL row.
fn gather_selected(
    pieces: &[Piece],
    at: usize,
    ty: SqlType,
    kept: &[usize],
    allocator: &QdbAllocator,
) -> KernelResult<ColumnBuffer> {
    let null =
        null_bytes(ty).ok_or_else(|| KernelError::invalid(format!("{ty} has no NULL value")))?;
    let mut whole = ColumnBuffer::new(ty, allocator)?;
    let width = whole.vector.width();
    let dst = whole.vector.dense_bytes(kept.len() + 1)?;
    let mut ki = 0usize;
    let mut base = 0usize;
    for piece in pieces {
        let end = base + piece.rows;
        if ki < kept.len() && kept[ki] < end {
            let col = piece.columns.get(at).ok_or_else(no_column)?;
            let src = col.vector.bytes();
            while ki < kept.len() && kept[ki] < end {
                let local = kept[ki] - base;
                let from = local * width;
                let to = ki * width;
                dst.get_mut(to..to + width)
                    .ok_or_else(no_column)?
                    .copy_from_slice(src.get(from..from + width).ok_or_else(no_column)?);
                ki += 1;
            }
        }
        base = end;
    }
    let last = dst.iter_mut().skip(kept.len() * width);
    last.zip(null).for_each(|(byte, null)| *byte = null);
    Ok(whole)
}

#[cold]
fn poisoned() -> KernelError {
    KernelError::invalid("a thread of the join panicked")
}

#[cold]
fn no_column() -> KernelError {
    KernelError::invalid("a batch lacks a column of the join")
}

/// What makes a [`BlockSpec`].
#[derive(Copy, Clone)]
pub struct BlockParts<'a> {
    pub kind: JoinKind,
    /// The build columns of the output, by their index in the build side.
    pub output: &'a [u32],
    /// The columns of the residual's program, or `None` without one.
    pub residual: Option<&'a [PairColumn]>,
    /// A BOOLEAN column of the probing batch. A row where it is false meets no build row,
    /// and the join returns it once, without one.
    pub paired: Option<u32>,
    /// As in [`SpecParts`](crate::kernel::join::SpecParts).
    pub is_marked: bool,
    /// Whether the join returns nothing but how many rows it would.
    pub is_counting: bool,
    /// Whether the output follows the rows of the probing batch, one without a match in its
    /// place, which costs a join that returns pairs some speed.
    pub is_ordered: bool,
}

/// A join without an equality as its plan knows it, which every execution shares.
pub struct BlockSpec {
    kind: JoinKind,
    output: AcVec<u32>,
    residual: Option<AcVec<PairColumn>>,
    paired: Option<u32>,
    is_marked: bool,
    is_counting: bool,
    /// Whether pairs come in the order of the batch: the other joins return its rows once,
    /// in order.
    is_ordered: bool,
}

impl BlockSpec {
    pub fn new(parts: BlockParts, allocator: &QdbAllocator) -> KernelResult<Self> {
        let is_pairs = matches!(parts.kind, JoinKind::Pairs { .. });
        if (parts.paired.is_some() || parts.is_counting) && !is_pairs {
            return Err(KernelError::invalid("a join that returns no pairs"));
        }
        let is_ordered = parts.is_ordered && is_pairs && !parts.is_counting;
        if is_ordered && parts.paired.is_some() {
            return Err(KernelError::invalid("an order of rows that pair with none"));
        }
        let output = copied(parts.output, allocator)?;
        let residual = parts
            .residual
            .map(|columns| copied(columns, allocator))
            .transpose()?;
        Ok(Self {
            kind: parts.kind,
            output,
            residual,
            paired: parts.paired,
            is_marked: parts.is_marked,
            is_counting: parts.is_counting,
            is_ordered,
        })
    }

    /// Whether a probing row is done at its first pair that passes.
    fn is_filter(&self) -> bool {
        matches!(self.kind, JoinKind::Semi | JoinKind::Anti)
    }

    fn keeps_probe(&self) -> bool {
        self.kind.keeps_probe()
    }

    /// Whether the join returns rows of a batch by whether they matched, or paired with none.
    fn returns_rest(&self) -> bool {
        self.is_filter() || self.keeps_probe() || self.paired.is_some()
    }

    pub fn is_counting(&self) -> bool {
        self.is_counting
    }
}

/// Which rows of a side the pairs have.
#[derive(Copy, Clone, Debug)]
enum Rows {
    /// One row for all pairs.
    One(u32),
    /// The rows from this one on.
    From(u32),
    /// The rows of a list, from this position on.
    List(u32),
}

/// The rows of the pairs of a join whose output follows the batch, if many of its rows meet
/// a short build side at once: each row as often as there are build rows, and these.
struct Product {
    probe: AcVec<u32>,
    build: AcVec<u32>,
}

impl Renew for Product {
    fn renew(&mut self, excess: &mut Excess) {
        self.probe.renew(excess);
        self.build.renew(excess);
    }
}

impl Product {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            probe: AcVec::new_in(allocator.clone()),
            build: AcVec::new_in(allocator.clone()),
        }
    }

    fn fill(&mut self, first: usize, rows: usize, build_rows: usize) -> KernelResult<()> {
        let len = rows * build_rows;
        self.probe.resize(len, 0)?;
        self.build.resize(len, 0)?;
        let probe = self.probe.chunks_exact_mut(build_rows);
        let build = self.build.chunks_exact_mut(build_rows);
        for ((row, probe), build) in (first as u32..).zip(probe).zip(build) {
            probe.fill(row);
            (0..).zip(build).for_each(|(at, build)| *build = at);
        }
        Ok(())
    }
}

impl Rows {
    #[inline(always)]
    fn at(self, list: &[u32], index: usize) -> u32 {
        match self {
            Rows::One(row) => row,
            Rows::From(first) => first + index as u32,
            Rows::List(first) => list.get(first as usize + index).copied().unwrap_or(0),
        }
    }

    /// Calls `f` with the row at each of the `positions`, or once if that is the same row.
    #[inline(always)]
    fn each(self, list: &[u32], positions: &[u32], mut f: impl FnMut(u32)) {
        let positions = match self {
            Rows::One(_) => positions.get(..1).unwrap_or_default(),
            _ => positions,
        };
        for &at in positions {
            f(self.at(list, at as usize));
        }
    }

    /// Adds these rows of `column` to `batch`, whose list has the rows of a [`Rows::List`].
    ///
    /// # Safety
    /// They are rows of the batch of `column`.
    unsafe fn select(self, column: &ColumnDesc, batch: &mut RowBatch) -> KernelResult<()> {
        let physical = |row: u32| -> KernelResult<i32> {
            match column.index {
                0 => {
                    let row = i32::try_from(row)
                        .map_err(|_| KernelError::invalid("row index overflow"))?;
                    column
                        .identity_step
                        .checked_mul(row)
                        .and_then(|delta| column.identity_start.checked_add(delta))
                        .ok_or_else(|| KernelError::invalid("row index overflow"))
                }
                // SAFETY: the index has an entry for each row (caller).
                index => Ok(unsafe { (index as *const i32).add(row as usize).read_unaligned() }),
            }
        };
        batch.add(match self {
            Rows::One(row) => ColumnDesc {
                index: 0,
                identity_start: physical(row)?,
                identity_step: 0,
                ..*column
            },
            Rows::From(first) if column.index != 0 => ColumnDesc {
                index: column
                    .index
                    .checked_add((first as u64) * size_of::<i32>() as u64)
                    .ok_or_else(|| KernelError::invalid("row index address overflow"))?,
                ..*column
            },
            Rows::From(first) => ColumnDesc { identity_start: physical(first)?, ..*column },
            // SAFETY: forwarded to the caller.
            Rows::List(_) => return unsafe { batch.select(column) },
        })
    }
}

/// Pairs of rows of the probing batch with rows of the side.
#[derive(Copy, Clone, Debug)]
struct Shape {
    probe: Rows,
    build: Rows,
    len: usize,
}

const NO_PAIRS: Shape = Shape { probe: Rows::One(0), build: Rows::One(0), len: 0 };

/// Where the rows of the output are.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Source {
    /// The open rows of the batch, with rows of the side.
    Pairs,
    /// Lists of the output, with rows of the side.
    Lists,
    /// Rows of the batch alone, in a list of the output.
    Unmatched,
}

/// What the driver does next for its batch.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Stage {
    Idle,
    /// Meets the side.
    Pair,
    /// Returns the rows of the batch by whether they matched.
    Rest,
    /// The batch is done, but for its output and its error.
    End,
}

/// The state of one driver of the join.
pub struct BlockDriver {
    spec: Arc<BlockSpec, QdbAllocator>,
    tier: Tier,
    paired: ColumnReader,
    batch: AcVec<ColumnDesc>,
    /// The rows of the batch, which ends before the first row that fails.
    rows: usize,
    failure: CellErrors,
    /// Whether each row of the batch is done, a byte: it matched, or the join does not
    /// return it by whether it did. Nothing if it returns none by that.
    matched: AcVec<u8>,
    /// Whether some rows of the batch no longer meet build rows, or never did. Those that do
    /// are then in `open`, in ascending order.
    is_listed: bool,
    open: AcVec<u32>,
    stage: Stage,
    /// The rows of the side that the batch meets now: all of them if the output follows the
    /// batch.
    window: Range<usize>,
    /// The next row of the shorter of batch and window, and the next one of the longer that
    /// it meets.
    turn: usize,
    along: usize,
    /// The rows of the longer.
    longer: usize,
    /// The build rows that an open row of a filter meets at once, if few rows are open.
    depth: usize,
    /// The pairs of the last proposal, if they come from lists of their own.
    product: Product,
    /// The rows of the batch that the output is done with, if it follows them.
    closed: usize,

    shape: Shape,
    /// See [`BlockDriver::limit_tests`].
    is_limited: bool,
    is_waiting: bool,
    /// Whether the next call adds to the rows of the output, which the last one returned none
    /// of.
    is_held: bool,
    /// The first of the pairs that a residual has yet to test, where they took too long for the
    /// call before, see [`State::evaluate_into`].
    untested: Option<usize>,
    /// The rounds since the output was empty.
    rounds: usize,
    /// The rows with which the consumer has enough.
    wanted: usize,
    /// The columns of the pairs that the residual reads.
    tested: RowBatch,
    passing: AcVec<u32>,
    passed: usize,

    output: Shape,
    output_probe: AcVec<u32>,
    output_build: AcVec<u32>,
    /// Whether each row of the output holds a build row, if the output follows the batch.
    output_marks: AcVec<u8>,
    source: Source,
    count: u64,
}

impl Renew for BlockDriver {
    fn renew(&mut self, excess: &mut Excess) {
        self.stage = Stage::Idle;
        self.is_waiting = false;
        self.is_held = false;
        self.untested = None;
        self.rows = 0;
        self.output = NO_PAIRS;
        self.count = 0;
        self.paired.renew(excess);
        self.batch.renew(excess);
        self.failure.renew(excess);
        self.matched.renew(excess);
        self.open.renew(excess);
        self.product.renew(excess);
        self.tested.renew(excess);
        self.passing.renew(excess);
        // see `RowBatch::take_rows`
        let allocator = self.passing.allocator();
        renew_swapped(&mut self.output_probe, allocator, excess);
        renew_swapped(&mut self.output_build, allocator, excess);
        self.output_marks.renew(excess);
    }
}

impl BlockDriver {
    pub fn new(spec: Arc<BlockSpec, QdbAllocator>, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            spec,
            tier: Tier::detect(),
            paired: ColumnReader::new(SqlType::BOOLEAN, allocator)?,
            batch: AcVec::new_in(allocator.clone()),
            rows: 0,
            failure: CellErrors::new(allocator.clone()),
            matched: AcVec::new_in(allocator.clone()),
            is_listed: false,
            open: AcVec::new_in(allocator.clone()),
            stage: Stage::Idle,
            window: 0..0,
            turn: 0,
            along: 0,
            longer: 0,
            depth: FEW_ROWS,
            product: Product::new(allocator),
            closed: 0,
            shape: NO_PAIRS,
            is_limited: false,
            is_waiting: false,
            is_held: false,
            untested: None,
            rounds: 0,
            wanted: usize::MAX,
            tested: RowBatch::new(allocator),
            passing: AcVec::new_in(allocator.clone()),
            passed: 0,
            output: NO_PAIRS,
            output_probe: AcVec::new_in(allocator.clone()),
            output_build: AcVec::new_in(allocator.clone()),
            output_marks: AcVec::new_in(allocator.clone()),
            source: Source::Unmatched,
            count: 0,
        })
    }

    /// The rows that a join which counts found since the last call of this method.
    pub fn take_count(&mut self) -> u64 {
        std::mem::take(&mut self.count)
    }

    /// As [`ProbeDriver::pairs`](crate::kernel::join::ProbeDriver::pairs).
    pub fn pairs(&self) -> &RowBatch {
        &self.tested
    }

    /// As [`ProbeDriver::limit_tests`](crate::kernel::join::ProbeDriver::limit_tests).
    pub fn limit_tests(&mut self) {
        self.is_limited = true;
    }

    /// Takes a batch of at most [`BATCH_ROWS`] rows, to join with `build`.
    ///
    /// # Safety
    /// As for [`ProbeDriver::begin`](crate::kernel::join::ProbeDriver::begin).
    pub unsafe fn begin(
        &mut self,
        build: &Side,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<()> {
        if rows > BATCH_ROWS {
            return Err(KernelError::invalid(format!("a batch of {rows} rows")));
        }
        self.stage = Stage::Idle;
        self.is_waiting = false;
        self.is_held = false;
        self.untested = None;
        self.failure.clear();
        self.batch.clear();
        self.batch.extend_from_slice(columns)?;
        self.rows = rows;
        self.matched.clear();
        if self.spec.returns_rest() {
            // only a join that asks whether a row matched starts with it open
            let is_done = !self.spec.is_filter() && !self.spec.keeps_probe();
            self.matched.resize(rows, is_done as u8)?;
        }
        self.is_listed = self.spec.is_filter() || self.spec.paired.is_some();
        self.open.clear();
        match self.spec.paired {
            None if self.is_listed => {
                self.open.resize(rows, 0)?;
                (0..)
                    .zip(self.open.iter_mut())
                    .for_each(|(row, open)| *open = row);
            }
            None => {}
            Some(column) => {
                let desc = columns.get(column as usize).ok_or_else(no_column)?;
                // SAFETY: forwarded to the caller, in this block.
                unsafe { self.paired.read(desc, column, rows, self.tier) }?;
                let is_paired = self.paired.vector().values::<u8>()?;
                for ((row, &is_paired), matched) in
                    (0..).zip(is_paired).zip(self.matched.iter_mut())
                {
                    if is_paired != 0 {
                        self.open.push(row)?;
                    } else {
                        *matched = 0;
                    }
                }
                let first = self.paired.errors().iter().min_by_key(|error| error.row);
                if let Some(&error) = first {
                    // SAFETY: the data of the error lies in the batch.
                    unsafe { self.fail(error, error.row) }?;
                }
            }
        }
        self.window = 0..0;
        self.move_window(build.rows()?);
        self.closed = 0;
        self.depth = FEW_ROWS;
        self.stage = Stage::Pair;
        Ok(())
    }

    /// Moves the window on over a side of `rows` rows, past which it is empty.
    fn move_window(&mut self, rows: usize) {
        let first = self.window.end;
        let len = if self.spec.is_ordered || self.is_limited {
            rows
        } else {
            BATCH_ROWS
        };
        self.window = first..(first + len).min(rows);
        self.turn = 0;
        self.along = 0;
    }

    /// Ends the batch before the row `row`, which fails with `error`.
    ///
    /// # Safety
    /// The data of the error is readable.
    unsafe fn fail(&mut self, error: CellError, row: u32) -> KernelResult<()> {
        self.rows = self.rows.min(row as usize);
        let open = self.open.partition_point(|&open| open < row);
        self.open.truncate(open);
        self.failure.clear();
        // SAFETY: forwarded to the caller.
        unsafe { self.failure.push(CellError { row, ..error }) }
    }

    /// Goes on with the batch that [`BlockDriver::begin`] took, as
    /// [`ProbeDriver::next`](crate::kernel::join::ProbeDriver::next) does.
    ///
    /// # Safety
    /// As for [`BlockDriver::begin`], whose batch is still there.
    pub unsafe fn next(
        &mut self,
        build: &Side,
        mut residual: Option<&mut State>,
        wanted: usize,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        self.wanted = wanted;
        batch.clear();
        if self.is_waiting {
            return Ok(Progress::Evaluate);
        }
        if !std::mem::take(&mut self.is_held) {
            self.output = NO_PAIRS;
            self.rounds = 0;
        }
        let side = build.sealed()?;
        for _ in 0..ROUNDS {
            let first = self.untested.take();
            if first.is_none() {
                self.end_pairs(side);
                if self.stage == Stage::Rest && self.output.len == 0 {
                    self.find_rest()?;
                }
                if self.stage != Stage::Pair || self.is_full() {
                    break;
                }
                if !self.propose(side)? {
                    self.move_window(side.rows);
                    continue;
                }
                self.rounds += 1;
            }
            if self.spec.residual.is_none() {
                self.passed = self.shape.len;
                let is_filter = self.spec.is_filter();
                if is_filter || matches!(self.shape.build, Rows::List(_)) {
                    // each pair passes
                    let passing = room_for(self.passed, &mut self.passing)?;
                    (0..).zip(passing).for_each(|(at, passing)| *passing = at);
                    self.source = if is_filter {
                        Source::Unmatched
                    } else {
                        Source::Lists
                    };
                    // SAFETY: there is no error.
                    unsafe { self.settle(side, &[]) }?;
                    if is_filter {
                        continue;
                    }
                } else {
                    self.output = self.shape;
                    self.source = Source::Pairs;
                    self.advance();
                }
                // the output is the last one if these pairs were and leave no row without one
                self.end_pairs(side);
                // the next pairs may have another shape, so these go out however few they are
                // SAFETY: forwarded to the caller.
                return unsafe { self.publish(build, batch) };
            }
            self.source = if self.spec.is_filter() {
                Source::Unmatched
            } else {
                Source::Lists
            };
            // SAFETY: forwarded to the caller, in this block.
            unsafe {
                if first.is_none() {
                    self.describe_pairs(side)?;
                }
                let Some(state) = residual.as_deref_mut() else {
                    self.is_waiting = true;
                    return Ok(Progress::Evaluate);
                };
                let rows = self.shape.len;
                let options = Options { first: first.unwrap_or(0), ..Options::default() };
                let next = state.evaluate_own(self.tested.columns(), rows, options)?;
                if next < rows {
                    self.untested = Some(next);
                    self.is_held = true;
                    batch.end(0, None)?;
                    return Ok(Progress::NotDone);
                }
                let passing = room_for(rows, &mut self.passing)?;
                self.passed = state.select(0, passing)?;
                self.settle(side, state.errors())?;
            }
        }
        if self.stage == Stage::Pair
            && (self.source == Source::Lists || self.spec.is_filter())
            && !self.is_full()
        {
            self.is_held = true;
            batch.end(0, None)?;
            return Ok(Progress::NotDone);
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.publish(build, batch) }
    }

    /// Ends the stage of the pairs once the open rows of the batch met the whole side.
    fn end_pairs(&mut self, side: &Sealed) {
        let is_last = self.window.end == side.rows;
        let is_limited_filter = self.spec.is_filter() && self.is_limited && !self.window.is_empty();
        let is_met = if self.window.is_empty() {
            true
        } else if is_limited_filter {
            self.turn >= self.open.len()
        } else if self.open_rows() == 0 {
            true
        } else if self.spec.is_ordered {
            self.turn >= self.rows
        } else {
            is_last
                && !self.spec.is_filter()
                && self.turn >= self.window.len().min(self.open_rows())
        };
        if self.stage == Stage::Pair && is_met {
            // every row matches a side with rows on no condition
            let has_all = matches!(self.spec.kind, JoinKind::Pairs { .. })
                && self.spec.residual.is_none()
                && self.spec.paired.is_none()
                && side.rows > 0;
            self.stage = if !is_limited_filter && self.spec.returns_rest() && !has_all {
                Stage::Rest
            } else {
                Stage::End
            };
        }
    }

    /// Appends one decided row of a limited filter join to the output list.
    fn emit_filter_row(&mut self, row: u32) -> KernelResult<()> {
        let len = self.output.len;
        let out = room_for(len + 1, &mut self.output_probe)?;
        out[len] = row;
        self.output.probe = Rows::List(0);
        self.output.len = len + 1;
        self.source = Source::Unmatched;
        Ok(())
    }

    /// Whether the output goes out before the driver tests more pairs.
    fn is_full(&self) -> bool {
        is_enough(self.output.len, self.wanted, self.rounds)
    }

    /// The most pairs of the next proposal of a join that is no filter.
    fn room(&self) -> usize {
        let room = BATCH_ROWS - self.output.len;
        match self.spec.kind {
            _ if !self.is_limited => room,
            JoinKind::Pairs { .. } => room.min(self.wanted.saturating_sub(self.output.len).max(1)),
            // a pair that passes decides others
            _ => 1,
        }
    }

    /// As [`ProbeDriver::resolve`](crate::kernel::join::ProbeDriver::resolve).
    ///
    /// # Safety
    /// As for [`BlockDriver::next`], and the data of the errors is readable.
    pub unsafe fn resolve(
        &mut self,
        build: &Side,
        passing: &[u32],
        errors: &[CellError],
    ) -> KernelResult<()> {
        let is_ascending = passing.windows(2).all(|pair| pair[0] < pair[1]);
        let is_inside = passing
            .last()
            .is_none_or(|&last| (last as usize) < self.shape.len);
        if !(self.is_waiting && is_ascending && is_inside) {
            return Err(KernelError::invalid("a test of other pairs"));
        }
        room_for(passing.len(), &mut self.passing)?.copy_from_slice(passing);
        self.passed = passing.len();
        self.is_waiting = false;
        self.is_held = true;
        // SAFETY: forwarded to the caller.
        unsafe { self.settle(build.sealed()?, errors) }
    }

    /// The number of rows of the batch that still meet build rows.
    fn open_rows(&self) -> usize {
        if self.is_listed {
            self.open.len()
        } else {
            self.rows
        }
    }

    /// The open row `at`, which comes after as many others.
    fn open_row(&self, at: usize) -> u32 {
        if self.is_listed {
            self.open.get(at).copied().unwrap_or(0)
        } else {
            at as u32
        }
    }

    /// The open rows from `first` on.
    fn open_from(&self, first: usize) -> Rows {
        if self.open_rows() == self.rows {
            Rows::From(first as u32)
        } else {
            Rows::List(first as u32)
        }
    }

    /// Chooses the next pairs of the window, and returns whether there are any.
    fn propose(&mut self, side: &Sealed) -> KernelResult<bool> {
        if self.spec.is_filter() {
            return Ok(self.propose_open());
        }
        let returns_pairs = matches!(self.spec.kind, JoinKind::Pairs { .. });
        let (open, rows) = (self.open_rows(), self.window.len());
        let is_first = (self.window.start, self.turn, self.along) == (0, 0, 0);
        if self.spec.residual.is_none() && is_first {
            // each open row matches every build row, which is enough to note once
            if self.spec.keeps_probe() {
                if self.is_listed {
                    set_each(&mut self.matched, self.open.iter().copied());
                } else {
                    self.matched.fill(1);
                }
            }
            side.mark_all();
            if self.spec.is_counting {
                self.count += open as u64 * side.rows as u64;
            }
            if self.spec.is_counting || !returns_pairs {
                self.window = side.rows..side.rows;
                return Ok(false);
            }
        }
        if self.spec.is_ordered {
            return self.propose_ordered();
        }
        let is_build_shorter = rows <= open;
        let (shorter, longer) = (open.min(rows), open.max(rows));
        if is_build_shorter && !returns_pairs {
            // nothing depends on a build row that matched
            while self.turn < shorter && side.is_marked(self.window.start + self.turn) {
                self.turn += 1;
                self.along = 0;
            }
        }
        if self.turn == shorter {
            return Ok(false);
        }
        self.longer = longer;
        let room = self.room();
        self.shape = Shape {
            probe: if is_build_shorter {
                self.open_from(self.along)
            } else {
                Rows::One(self.open_row(self.turn))
            },
            build: if is_build_shorter {
                Rows::One(self.build_row(self.turn))
            } else {
                Rows::From(self.build_row(self.along))
            },
            len: (longer - self.along).min(room),
        };
        Ok(true)
    }

    /// The row of the side that is row `row` of the window.
    #[inline(always)]
    fn build_row(&self, row: usize) -> u32 {
        (self.window.start + row) as u32
    }

    /// As [`BlockDriver::propose`], for a join whose output follows the rows of the batch: the
    /// row `turn` meets the side, or if that is short, as many rows from it on as there is
    /// room for.
    fn propose_ordered(&mut self) -> KernelResult<bool> {
        let room = self.room();
        let build_rows = self.window.len();
        let rows = (room / build_rows).min(self.rows - self.turn);
        self.shape = if build_rows == 1 {
            Shape {
                probe: Rows::From(self.turn as u32),
                build: Rows::One(0),
                len: rows,
            }
        } else if self.along == 0 && rows > 1 {
            self.product.fill(self.turn, rows, build_rows)?;
            Shape {
                probe: Rows::List(0),
                build: Rows::List(0),
                len: rows * build_rows,
            }
        } else {
            Shape {
                probe: Rows::One(self.turn as u32),
                build: Rows::From(self.along as u32),
                len: (build_rows - self.along).min(room),
            }
        };
        Ok(true)
    }

    /// Moves behind the pairs of the last proposal of a join that returns all.
    fn advance(&mut self) {
        self.along += self.shape.len;
        if self.spec.is_ordered {
            // the pairs of several rows are whole rows
            self.turn += self.along / self.window.len();
            self.along %= self.window.len();
        } else if self.along == self.longer {
            self.along = 0;
            self.turn += 1;
        }
    }

    /// As [`BlockDriver::propose`], for a join that looks for one pair of each open row.
    /// `along` counts the build rows that all of them met.
    fn propose_open(&mut self) -> bool {
        let left = self.window.len() - self.along;
        if left == 0 {
            return false;
        }
        if self.is_limited {
            if self.turn >= self.open.len() {
                return false;
            }
            self.shape = Shape {
                probe: Rows::One(self.open_row(self.turn)),
                build: Rows::From(self.build_row(self.along)),
                len: 1,
            };
            return true;
        }
        let is_one_build_row = self.open.len() >= FEW_ROWS.min(left);
        if is_one_build_row {
            self.shape = Shape {
                probe: self.open_from(0),
                build: Rows::One(self.build_row(self.along)),
                len: self.open.len(),
            };
            return true;
        }
        self.shape = Shape {
            probe: Rows::One(self.open_row(self.turn)),
            build: Rows::From(self.build_row(self.along)),
            // a pair that passes decides those of its row
            len: self.depth.min(left),
        };
        true
    }

    /// Notes the outcome of the test of the pairs that the last round proposed.
    ///
    /// # Safety
    /// The data of the errors is readable.
    unsafe fn settle(&mut self, side: &Sealed, errors: &[CellError]) -> KernelResult<()> {
        let error = errors.iter().min_by_key(|error| error.row).copied();
        if self.spec.is_filter() {
            let failed_at = error.map_or(u32::MAX, |error| error.row);
            let passing = self.passing.get(..self.passed).unwrap_or_default();
            // the pairs share a row, or each has another one that a later batch of pairs meets
            // again, so none behind the first that fails counts
            self.passed = passing.partition_point(|&at| at < failed_at);
            // SAFETY: forwarded to the caller.
            return unsafe { self.settle_open(error) };
        }
        let Shape { probe, build, len } = self.shape;
        let returns_pairs = matches!(self.spec.kind, JoinKind::Pairs { .. });
        // the output has a row that the join keeps without a match in its place
        let is_closing = self.spec.is_ordered && self.spec.keeps_probe();
        let null_row = side.null_row();
        if self.spec.is_counting {
            self.count += self.passed as u64;
        } else if returns_pairs {
            // each row that lacks a match has at least one of the pairs
            room_for(self.output.len + len, &mut self.output_probe)?;
            room_for(self.output.len + len, &mut self.output_build)?;
        }
        if !side.marks.is_empty() {
            let passing = self.passing.get(..self.passed).unwrap_or_default();
            build.each(&self.product.build, passing, |row| side.mark(row as usize));
        }
        if is_closing {
            // no one knows whether a row that fails has a match, so it does not count as one
            // without
            let failing = errors.iter().map(|error| error.row as usize);
            let rows = failing.map(|at| probe.at(&self.product.probe, at));
            set_each(&mut self.matched, rows);
            self.settle_kept(null_row);
        } else {
            self.settle_pairs();
        }
        self.output.probe = Rows::List(0);
        self.output.build = Rows::List(0);
        self.advance();
        if is_closing {
            self.close(self.turn, null_row);
        }
        if let Some(error) = error {
            // one pair that passes is enough for a build row
            let is_decided = !returns_pairs && self.passed > 0 && matches!(build, Rows::One(_));
            if !is_decided {
                // SAFETY: forwarded to the caller.
                unsafe { self.fail(error, 0) }?;
                self.stage = Stage::End;
            }
        }
        Ok(())
    }

    /// Notes the rows of the batch whose pairs passed, and adds the pairs to the output.
    fn settle_pairs(&mut self) {
        let Shape { probe, build, .. } = self.shape;
        let passing = self.passing.get(..self.passed).unwrap_or_default();
        let probe_list = if self.spec.is_ordered {
            &self.product.probe
        } else {
            &self.open
        };
        if self.spec.keeps_probe() {
            let matched = &mut self.matched;
            probe.each(probe_list, passing, |row| set_each(matched, [row]));
        }
        if matches!(self.spec.kind, JoinKind::Pairs { .. }) && !self.spec.is_counting {
            let end = self.output.len + passing.len();
            for (rows, list, output) in [
                (probe, probe_list, &mut self.output_probe),
                (build, &self.product.build, &mut self.output_build),
            ] {
                let output = output.get_mut(self.output.len..end).unwrap_or_default();
                dispatch(self.tier, TakeRows { rows, list, passing, output });
            }
            self.output.len = end;
        }
    }

    /// As [`BlockDriver::settle_pairs`], for a join whose output follows the batch, and has the
    /// rows without a match among the pairs.
    fn settle_kept(&mut self, null_row: u32) {
        let Shape { probe, build, .. } = self.shape;
        for at in 0..self.passed {
            let at = self.passing.get(at).copied().unwrap_or(0) as usize;
            let probe = probe.at(&self.product.probe, at);
            let build = build.at(&self.product.build, at);
            self.close(probe as usize, null_row);
            if let Some(matched) = self.matched.get_mut(probe as usize) {
                *matched = 1;
            }
            self.list(probe, build);
        }
    }

    /// Adds a pair to the output.
    #[inline(always)]
    fn list(&mut self, probe: u32, build: u32) {
        if let (Some(to_probe), Some(to_build)) = (
            self.output_probe.get_mut(self.output.len),
            self.output_build.get_mut(self.output.len),
        ) {
            *to_probe = probe;
            *to_build = build;
            self.output.len += 1;
        }
    }

    /// Ends the rows of the batch before `end`, all of whose pairs are in the output: one that
    /// the join returns without a match pairs with the build row `null_row`.
    #[inline(always)]
    fn close(&mut self, end: usize, null_row: u32) {
        while self.closed < end {
            let row = self.closed;
            self.closed += 1;
            match self.matched.get_mut(row) {
                Some(matched) if *matched == 0 => *matched = 1,
                _ => continue,
            }
            self.list(row as u32, null_row);
        }
    }

    /// Notes which open rows found their pair.
    ///
    /// # Safety
    /// As for [`BlockDriver::settle`].
    unsafe fn settle_open(&mut self, error: Option<CellError>) -> KernelResult<()> {
        if self.is_limited {
            let Rows::One(row) = self.shape.probe else {
                return Ok(());
            };
            if self.passed > 0 {
                if let Some(matched) = self.matched.get_mut(row as usize) {
                    *matched = 1;
                }
                self.turn += 1;
                self.along = 0;
                if self.spec.kind != JoinKind::Anti {
                    self.emit_filter_row(row)?;
                }
            } else if let Some(error) = error {
                // SAFETY: forwarded to the caller.
                unsafe { self.fail(error, row) }?;
            } else {
                self.along += 1;
                if self.along >= self.window.len() {
                    self.turn += 1;
                    self.along = 0;
                    if self.spec.kind != JoinKind::Semi {
                        self.emit_filter_row(row)?;
                    }
                }
            }
            return Ok(());
        }
        if let Rows::One(row) = self.shape.probe {
            let is_passed = self.passed > 0;
            if is_passed {
                // the first pair that passes or fails decides the row
                if let Some(matched) = self.matched.get_mut(row as usize) {
                    *matched = 1;
                }
                self.open.copy_within(self.turn + 1.., self.turn);
                self.open.truncate(self.open.len() - 1);
            } else if let Some(error) = error {
                // SAFETY: forwarded to the caller.
                unsafe { self.fail(error, row) }?;
            } else {
                self.turn += 1;
            }
            if self.turn >= self.open.len() {
                self.turn = 0;
                self.along += self.shape.len;
                self.depth = (self.depth * 2).min(BATCH_ROWS);
            }
            return Ok(());
        }
        // each pair has another row
        let failed_row = error.map(|error| self.shape.probe.at(&self.open, error.row as usize));
        let Self { passing, passed, matched, open, .. } = self;
        for &at in passing.iter().take(*passed) {
            let row = open.get(at as usize).copied().unwrap_or(0);
            if let Some(matched) = matched.get_mut(row as usize) {
                *matched = 1;
            }
        }
        if *passed > 0 {
            // no open row matched before
            let mut kept = 0;
            for at in 0..open.len() {
                let row = open.get(at).copied().unwrap_or(0);
                if let Some(target) = open.get_mut(kept) {
                    *target = row;
                }
                kept += matched
                    .get(row as usize)
                    .is_some_and(|&matched| matched == 0) as usize;
            }
            open.truncate(kept);
        }
        self.along += 1;
        if let (Some(error), Some(row)) = (error, failed_row) {
            // SAFETY: forwarded to the caller.
            unsafe { self.fail(error, row) }?;
        }
        Ok(())
    }

    /// Returns the rows of the batch by whether they matched.
    fn find_rest(&mut self) -> KernelResult<()> {
        self.stage = Stage::End;
        self.source = Source::Unmatched;
        let matched = self.matched.get_mut(..self.rows).unwrap_or_default();
        let wants_matched = self.spec.kind == JoinKind::Semi;
        self.output.probe = Rows::List(0);
        self.output.len = list_rows(self.tier, matched, wants_matched, &mut self.output_probe)?;
        if self.spec.is_counting {
            self.count += self.output.len as u64;
            self.output.len = 0;
        }
        Ok(())
    }

    /// Describes the columns that the residual reads of the pairs.
    ///
    /// # Safety
    /// The batch is still there.
    unsafe fn describe_pairs(&mut self, side: &Sealed) -> KernelResult<()> {
        let Self { spec, shape, open, product, batch, tested, .. } = self;
        let probe_list = if spec.is_ordered {
            &product.probe
        } else {
            open
        };
        tested.clear();
        let mut is_build_listed = None;
        for column in spec.residual.iter().flat_map(|columns| columns.iter()) {
            let (is_build, rows, list, columns, column): (_, _, &[u32], &[ColumnDesc], _) =
                match *column {
                    PairColumn::Probe(column) => (false, shape.probe, probe_list, batch, column),
                    PairColumn::Build(column) => {
                        (true, shape.build, &product.build, &side.descs, column)
                    }
                };
            if let (Rows::List(first), true) = (rows, is_build_listed != Some(is_build)) {
                let rows = list.get(first as usize..first as usize + shape.len);
                // SAFETY: the lists stay as they are until the test ends.
                unsafe { tested.borrow_rows(rows.ok_or_else(no_column)?) };
                is_build_listed = Some(is_build);
            }
            let column = columns.get(column as usize).ok_or_else(no_column)?;
            // SAFETY: the pairs hold rows of the batch and of the side, those of the last
            // list if they come from one.
            unsafe { rows.select(column, tested) }?;
        }
        tested.end(shape.len, None)
    }

    /// Writes the output to `batch`, and tells what comes next.
    ///
    /// # Safety
    /// The input is still there.
    unsafe fn publish(&mut self, build: &Side, batch: &mut RowBatch) -> KernelResult<Progress> {
        let rows = self.output.len;
        let failure = self.failure.records().first();
        let progress = match self.stage {
            Stage::Idle => Progress::NeedsInput,
            Stage::End if failure.is_none() => {
                self.stage = Stage::Idle;
                Progress::NeedsInput
            }
            Stage::End if rows == 0 => {
                self.stage = Stage::Idle;
                Progress::Failed
            }
            _ if rows > 0 => Progress::HasOutput,
            _ => Progress::NotDone,
        };
        let failure = failure.filter(|_| progress == Progress::Failed).copied();
        if rows > 0 {
            // SAFETY: forwarded to the caller.
            unsafe { self.write_output(build, batch) }?;
        }
        batch.end(rows, failure.as_ref())?;
        Ok(progress)
    }

    /// # Safety
    /// The input is still there.
    unsafe fn write_output(&mut self, build: &Side, batch: &mut RowBatch) -> KernelResult<()> {
        let Shape { probe, build: build_rows, len } = self.output;
        self.output_marks.clear();
        if let Rows::List(first) = probe {
            if self.source == Source::Pairs {
                // the driver goes on with the open rows
                let rows = self.open.get(first as usize..first as usize + len);
                room_for(len, &mut self.output_probe)?.copy_from_slice(rows.ok_or_else(no_column)?);
            }
            batch.take_rows(&mut self.output_probe, len)?;
        }
        for column in self.batch.iter() {
            // SAFETY: the output holds rows of the batch.
            unsafe { probe.select(column, batch) }?;
        }
        let side = match self.source {
            Source::Pairs | Source::Lists => Some(build.sealed()?),
            Source::Unmatched => None,
        };
        if let (Rows::List(_), Some(side)) = (build_rows, side) {
            if self.spec.is_marked {
                let null_row = side.null_row();
                self.output_marks.resize(len, 0)?;
                let marks = self.output_marks.iter_mut().zip(self.output_build.iter());
                marks.for_each(|(mark, &row)| *mark = (row != null_row) as u8);
            }
            batch.take_rows(&mut self.output_build, len)?;
        }
        for &column in self.spec.output.iter() {
            let types = &build.spec.types;
            let ty = types.get(column as usize).ok_or_else(no_column)?;
            match side {
                // a column that is not there reads as NULL
                None => batch.add(ColumnDesc { ty: ty.code(), ..ColumnDesc::default() })?,
                Some(side) => {
                    let column = side.descs.get(column as usize).ok_or_else(no_column)?;
                    // SAFETY: the output holds rows of the side.
                    unsafe { build_rows.select(column, batch) }?
                }
            }
        }
        if self.spec.is_marked {
            let marks = Some(&*self.output_marks).filter(|marks| !marks.is_empty());
            batch.compute(SqlType::BOOLEAN, 0, |column, _| match marks {
                Some(marks) => {
                    column.dense::<u8>(len)?.copy_from_slice(marks);
                    Ok(())
                }
                None => column.set_scalar(side.is_some() as u8),
            })?;
        }
        Ok(())
    }
}

/// Writes those of `rows`, whose list is `list`, at the positions `passing` to `output`.
struct TakeRows<'a> {
    rows: Rows,
    list: &'a [u32],
    passing: &'a [u32],
    output: &'a mut [u32],
}

impl SimdTask for TakeRows<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        let Self { rows, list, passing, output } = self;
        match rows {
            Rows::One(row) => output.fill(row),
            Rows::From(first) => {
                let rows = output.iter_mut().zip(passing);
                rows.for_each(|(row, &at)| *row = first + at)
            }
            Rows::List(first) => {
                let list = list.get(first as usize..).unwrap_or_default();
                TakeAt { list, positions: passing, target: output }.run(simd)
            }
        }
    }
}

/// Sets the flag of each of `rows`.
#[inline(always)]
fn set_each(flags: &mut [u8], rows: impl IntoIterator<Item = u32>) {
    for row in rows {
        if let Some(flag) = flags.get_mut(row as usize) {
            *flag = 1;
        }
    }
}

/// Reads the rows of a [`Side`] by whether they matched, once every probe ended. Each
/// driver takes units, see [`Side::units`].
pub struct SideReader {
    /// The columns of the output, by their index in the side.
    output: AcVec<u32>,
    wants_matched: bool,
    tier: Tier,
    /// Whether each row of the unit matched, and those that it returns.
    matched: AcVec<u8>,
    rows: AcVec<u32>,
}

impl Renew for SideReader {
    fn renew(&mut self, excess: &mut Excess) {
        self.matched.renew(excess);
        renew_swapped(&mut self.rows, self.matched.allocator(), excess);
    }
}

impl SideReader {
    pub fn new(
        output: &[u32],
        wants_matched: bool,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let own = copied(output, allocator)?;
        Ok(Self {
            output: own,
            wants_matched,
            tier: Tier::detect(),
            matched: AcVec::new_in(allocator.clone()),
            rows: AcVec::new_in(allocator.clone()),
        })
    }

    /// Writes the rows of the unit `unit` to `batch`.
    pub fn read(&mut self, side: &Side, unit: usize, batch: &mut RowBatch) -> KernelResult<()> {
        let side = side.sealed()?;
        let first = unit
            .checked_mul(BATCH_ROWS)
            .filter(|&first| first <= side.rows)
            .ok_or_else(|| KernelError::invalid("no such unit of build rows"))?;
        let end = first.saturating_add(BATCH_ROWS).min(side.rows);
        let matched = room_for(end.saturating_sub(first), &mut self.matched)?;
        for (row, matched) in (first..end).zip(matched.iter_mut()) {
            *matched = side.is_marked(row) as u8;
        }
        let found = list_rows(self.tier, matched, self.wants_matched, &mut self.rows)?;
        self.rows
            .iter_mut()
            .take(found)
            .for_each(|row| *row += first as u32);
        batch.clear();
        batch.take_rows(&mut self.rows, found)?;
        for &column in self.output.iter() {
            let column = side.descs.get(column as usize).ok_or_else(no_column)?;
            // SAFETY: the list holds rows of the side.
            unsafe { batch.select(column) }?;
        }
        batch.end(found, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    /// `SideReader::read` must reject `unit >= side.units()` (including `usize::MAX` overflow)
    /// and `Rows::select` must reject arithmetic overflows on `identity_start + identity_step * row`
    /// and `column.index + first * 4`.
    #[test]
    fn side_reader_unit_bounds_and_rows_select_overflow() {
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();

        // 1. `SideReader::read` rejects out-of-range units and overflow.
        let side_spec = Arc::try_new_in(
            SideSpec::new(&[(0, SqlType::LONG)], true, allocator).unwrap(),
            allocator.clone(),
        )
        .unwrap();
        let side = Side::new(Arc::clone(&side_spec), allocator);
        let mut driver = SideDriver::new(side_spec, allocator).unwrap();
        let values = [10i64, 20, 30];
        let desc = ColumnDesc {
            layout: crate::kernel::expr::input::layout::FIXED,
            ty: SqlType::LONG.code(),
            data: values.as_ptr() as u64,
            data_size: std::mem::size_of_val(&values) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        // SAFETY: `values` stays alive through `push`.
        unsafe { driver.push(&[desc], values.len(), &[0]).unwrap() };
        side.finish(&mut driver).unwrap();
        side.seal(&[0]).unwrap();
        assert_eq!(side.units().unwrap(), 1);

        let mut reader = SideReader::new(&[0], false, allocator).unwrap();
        let mut batch = RowBatch::new(allocator);
        for bad_unit in [1usize, 2, usize::MAX] {
            let err = reader.read(&side, bad_unit, &mut batch).unwrap_err();
            assert_eq!(err.message(), "no such unit of build rows");
        }
        reader.read(&side, 0, &mut batch).unwrap();
        assert_eq!(batch.rows(), 3);

        // 2. `Rows::select` catches arithmetic overflows cleanly.
        let base = ColumnDesc {
            layout: crate::kernel::expr::input::layout::FIXED,
            ty: SqlType::LONG.code(),
            data: values.as_ptr() as u64,
            data_size: std::mem::size_of_val(&values) as u64,
            identity_start: i32::MAX,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        // SAFETY: overflow checks fire before any memory dereference.
        unsafe {
            assert_eq!(
                Rows::One(1)
                    .select(&base, &mut batch)
                    .unwrap_err()
                    .message(),
                "row index overflow"
            );
            assert_eq!(
                Rows::One(u32::MAX)
                    .select(&base, &mut batch)
                    .unwrap_err()
                    .message(),
                "row index overflow"
            );
            assert_eq!(
                Rows::From(1)
                    .select(&base, &mut batch)
                    .unwrap_err()
                    .message(),
                "row index overflow"
            );
            let idx_overflow = ColumnDesc { index: u64::MAX, ..base };
            assert_eq!(
                Rows::From(1)
                    .select(&idx_overflow, &mut batch)
                    .unwrap_err()
                    .message(),
                "row index address overflow"
            );
        }
    }
}
