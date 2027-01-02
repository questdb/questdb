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

//! The value of an earlier row of a stream: `lag`, `first_value`, `last_value`,
//! `nth_value`.

use crate::allocator::QdbAllocator;
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::types::{Decimal128, Decimal256, Nullable};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::types::{null_bytes, tag, SqlType};
use crate::kernel::expr::vector::Value;
use crate::kernel::simd::{dispatch, Tier};
use crate::kernel::sort::run::Loop;
use crate::kernel::window::failures::Failures;
use crate::kernel::window::frame::{has_time_entered, has_time_left, Frame, FrameMode};
use crate::kernel::window::memory::{with_width, Buffer, Cells, Order};
use crate::kernel::window::stream::frames::Span;
use crate::kernel::window::stream::near::MOST_BYTES;
use crate::kernel::window::stream::queue::Queue;
use crate::kernel::window::stream::{size_of_state, Batch, Packed, States, Step};
use crate::kernel::window::values::{Missing, Pick};
use crate::kernel::BATCH_ROWS;

/// What a partition keeps of its values.
#[derive(Copy, Clone)]
enum Keep {
    /// Nothing: a row has its own value.
    Own,
    /// Nothing: every row evaluates to NULL.
    Null,
    /// The last value, NULL before the first one.
    Previous,
    /// The last values: in the state, after their number and in a ring with so much room, or in a
    /// queue.
    Near {
        place: Place,
        room: u64,
    },
    Far(Place),
    /// The value with so many others before it.
    Nth(u64),
    Last,
    /// The values of the frame, and those that wait to join it.
    Frame,
}

/// Which of the last values a row takes, for [`Keep::Near`] and [`Keep::Far`].
#[derive(Copy, Clone)]
enum Place {
    /// The one so many before it.
    Before(u64),
    /// The one with `number` others before it in the frame of ROWS `span`, which begins no earlier
    /// than the partition.
    InFrame { span: Span, number: u64 },
}

impl Place {
    /// How many of the last values the rows need.
    fn kept(self) -> u64 {
        match self {
            Place::Before(rows) => rows,
            Place::InFrame { span, number } => span.farthest.saturating_sub(number),
        }
    }

    /// The number of the value for a row with `count` values before it: that of its own is
    /// `count`.
    #[inline(always)]
    fn of(self, count: u64) -> Option<u64> {
        match self {
            Place::Before(rows) => count.checked_sub(rows),
            Place::InFrame { span, number } => {
                let taken = count.saturating_sub(span.farthest).saturating_add(number);
                (taken.saturating_add(span.nearest) <= count).then_some(taken)
            }
        }
    }
}

/// Copies the values of earlier rows.
pub struct Earlier {
    keep: Keep,
    pick: Pick,
    span: Span,
    is_range: bool,
    ty: SqlType,
    width: usize,
    /// What a row has for want of a value, unless there is a default.
    null: [u8; 32],
    is_ignoring_nulls: bool,
    missing: Missing,
    /// By row: whether the partition keeps its value.
    is_kept: [bool; BATCH_ROWS],
    /// The rows that took a value that failed.
    failures: Failures,
    tier: Tier,
    heap: Heap,
    values: Buffer,
    results: Buffer,
}

/// A value, and how many there were up to it.
#[derive(Copy, Clone)]
#[repr(C, packed(8))]
struct Kept<T> {
    count: u64,
    value: T,
}

/// The last values, in a queue that has them from the `count - n`th on.
#[derive(Copy, Clone)]
#[repr(C)]
struct LastValues<T> {
    count: u64,
    queue: Queue<T>,
}

/// A value in a queue, with the number of its row or the timestamp.
#[derive(Copy, Clone)]
struct Entry<T> {
    mark: i64,
    value: T,
}

#[derive(Copy, Clone)]
#[repr(C)]
struct FrameValues<T> {
    queue: Queue<Entry<T>>,
    /// The first entry of the frame, the one after its last, and the one after all.
    first: u64,
    end: u64,
    next: u64,
    rows: i64,
    /// Heap-allocated `CellError` (with trailing payload bytes) for the nth entry of an open
    /// `Pick::Nth` frame, deferred until an output row's frame actually consumes it (`taken < end`).
    error: u64,
}

/// Copies `error` and its payload bytes into `heap` so they outlive the current batch.
///
/// # Safety
/// The payload bytes of `error` are readable for the call.
#[cold]
unsafe fn store_error(heap: &mut Heap, error: &CellError) -> KernelResult<u64> {
    // SAFETY: forwarded to the caller.
    let data = unsafe { error.data() };
    let total = size_of::<CellError>()
        .checked_add(data.len())
        .ok_or_else(|| KernelError::invalid("an error is too large"))?;
    let ptr = heap.allocate(total)?;
    let mut stored = *error;
    if !data.is_empty() {
        // SAFETY: `ptr` holds `size_of::<CellError>() + data.len()` writable bytes.
        unsafe {
            let dst = ptr.add(size_of::<CellError>());
            std::ptr::copy_nonoverlapping(data.as_ptr(), dst, data.len());
            stored.data = dst as u64;
        }
    } else {
        stored.data = 0;
    }
    // SAFETY: `ptr` is 8-byte aligned with room for `CellError`.
    unsafe { (ptr as *mut CellError).write(stored) };
    Ok(ptr as u64)
}

impl Earlier {
    /// The function that takes the values of type `ty` from the rows that `pick` names, only
    /// counting those that are not NULL if `is_ignoring_nulls`. A row without such a row gets
    /// the default if the call `has_default`, else what `missing` says.
    pub fn new(
        pick: Pick,
        is_ignoring_nulls: bool,
        missing: Missing,
        has_default: bool,
        ty: SqlType,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let no_value = || KernelError::invalid("no window function takes values of the type");
        let width = ty.fixed_width().ok_or_else(no_value)?;
        let frame = match pick {
            Pick::Nth(_, frame) | Pick::Last(frame) if !frame.is_unexcluded_whole() => frame,
            _ => Frame::RUNNING,
        };
        let is_running = frame.is_running();
        // a value that does not stay is written before the next one, over none that counts
        let room = |rows: u64| {
            rows.saturating_add(is_ignoring_nulls as u64)
                .checked_next_power_of_two()
        };
        let last = |place: Place| match room(place.kept()) {
            Some(room) if room.saturating_mul(width as u64) <= MOST_BYTES as u64 => {
                Keep::Near { place, room }
            }
            _ => Keep::Far(place),
        };
        let span = Span::of(frame)?;
        let keep = match pick {
            Pick::Before(0) | Pick::After(0) => Keep::Own,
            Pick::Before(1) if !has_default => Keep::Previous,
            Pick::Before(rows) => last(Place::Before(rows as u64)),
            Pick::After(_) => {
                return Err(KernelError::invalid("a stream with values of later rows"))
            }
            Pick::Nth(number, _) if is_running => Keep::Nth(number as u64),
            Pick::Nth(1.., frame)
                if frame.is_current_row() && !has_default && matches!(missing, Missing::Null) =>
            {
                Keep::Null
            }
            Pick::Last(_) if is_ignoring_nulls && is_running => Keep::Last,
            Pick::Last(_) if !is_ignoring_nulls && frame.hi.is_current_row() => Keep::Own,
            // the row it ends at is in the frame, unless the partition has none there
            Pick::Last(_) if !is_ignoring_nulls && frame.mode == FrameMode::Rows => {
                last(Place::Before(span.nearest))
            }
            Pick::Nth(number, _)
                if !is_ignoring_nulls && frame.mode == FrameMode::Rows && !span.is_open =>
            {
                last(Place::InFrame { span, number: number as u64 })
            }
            Pick::Nth(..) | Pick::Last(_) => Keep::Frame,
        };
        Ok(Self {
            keep,
            pick,
            span,
            is_range: frame.mode == FrameMode::LegacyTimeRange,
            ty,
            width,
            null: null_bytes(ty).ok_or_else(no_value)?,
            is_ignoring_nulls,
            missing,
            is_kept: [true; BATCH_ROWS],
            failures: Failures::new(allocator),
            tier,
            heap: Heap::new(allocator.clone()),
            values: Buffer::new(allocator.clone()),
            results: Buffer::new(allocator.clone()),
        })
    }

    /// Notes which values are not NULL.
    ///
    /// # Safety
    /// As for [`Step::run`].
    #[inline(always)]
    unsafe fn mark(&mut self, values: Cells, rows: usize) -> KernelResult<()> {
        macro_rules! mark {
            ($ty:ty) => {{
                // SAFETY: forwarded to the caller.
                let values =
                    unsafe { values.values::<$ty>(Order::Same(rows), 0..rows, &mut self.values) }?;
                for (is_kept, value) in self.is_kept.iter_mut().zip(values) {
                    *is_kept = !value.is_null();
                }
            }};
        }
        match self.ty.tag() {
            tag::DOUBLE => mark!(f64),
            tag::FLOAT => mark!(f32),
            tag::INT | tag::SYMBOL | tag::DECIMAL32 => mark!(i32),
            tag::LONG | tag::DATE | tag::TIMESTAMP | tag::DECIMAL64 => mark!(i64),
            tag::DECIMAL8 => mark!(i8),
            tag::DECIMAL16 => mark!(i16),
            tag::DECIMAL128 => mark!(Decimal128),
            tag::DECIMAL256 => mark!(Decimal256),
            _ => {
                return Err(KernelError::invalid(
                    "no window function finds the NULLs of the type",
                ))
            }
        }
        Ok(())
    }

    /// # Safety
    /// As for [`Step::run`].
    unsafe fn run_as<T: Value>(&mut self, batch: &Batch) -> KernelResult<()> {
        let near_bytes = self.state_size();
        let Self {
            keep,
            pick,
            span,
            null,
            is_kept,
            failures,
            heap,
            values,
            results,
            ..
        } = self;
        let (rows, is_kept, or_else) = (batch.rows, &is_kept[..batch.rows], self.missing);
        let own = batch.arguments[0];
        let default = batch.arguments.get(1).copied();
        let times = if self.is_range { batch.times } else { None };
        // SAFETY: a value has at most 32 bytes, and any bits make one. The rest is forwarded
        // to the caller.
        unsafe {
            let null = (null.as_ptr() as *const T).read_unaligned();
            if matches!(*keep, Keep::Null) {
                return batch
                    .results
                    .write_all::<T>(Order::Same(rows), 0..rows, results, |out| {
                        out.fill(null);
                        Ok(())
                    });
            }
            let values = own.values::<T>(Order::Same(rows), 0..rows, values)?;
            // fails a row that takes its value in a column where that failed
            let take = |column: Cells, row: usize| match batch
                .failed
                .and_then(|failed| column.error(row, failed))
            {
                Some(error) => failures.push([row], *error),
                None => Ok(()),
            };
            let missing = |row: usize| match default {
                Some(default) => take(default, row).map(|()| default.read::<T>(row)),
                None => Ok(null),
            };
            batch
                .results
                .write_all::<T>(Order::Same(rows), 0..rows, results, |out| match *keep {
                    Keep::Own => {
                        out.copy_from_slice(values);
                        Ok(())
                    }
                    Keep::Null => {
                        out.fill(null);
                        Ok(())
                    }
                    Keep::Previous => {
                        if let (States::One(state), false) = (batch.states, self.is_ignoring_nulls)
                        {
                            let last = state as *mut T;
                            let before = last.read_unaligned();
                            shift(1, 1, values, out, missing, |_| before)?;
                            last.write_unaligned(values.last().copied().unwrap_or(before));
                            return Ok(());
                        }
                        let (values, is_keeping_all) = (&values[..rows], !self.is_ignoring_nulls);
                        batch.states.for_each(rows, #[inline(always)] |row, last: &mut Packed<T>| {
                            out[row] = last.0;
                            if is_keeping_all || is_kept[row] {
                                last.0 = values[row];
                            }
                            Ok(())
                        })
                    }
                    Keep::Near { place, room } => {
                        let ring = |state: usize, number: u64| {
                            let first = (state + size_of::<u64>()) as *mut T;
                            first.add((number & (room - 1)) as usize)
                        };
                        if let (States::One(state), false, Place::Before(rows)) =
                            (batch.states, self.is_ignoring_nulls, place)
                        {
                            let count = &mut *(state as *mut u64);
                            let read = |number| ring(state, number).read_unaligned();
                            let last = shift(rows, *count, values, out, missing, read)?;
                            let from = values.len() - last;
                            for (number, &value) in (*count + from as u64..).zip(&values[from..]) {
                                ring(state, number).write_unaligned(value);
                            }
                            *count += values.len() as u64;
                            return Ok(());
                        }
                        for (row, out) in out.iter_mut().enumerate() {
                            batch.states.prefetch_ahead(row, rows, near_bytes);
                            let state = batch.states.address(row);
                            let count = *(state as *mut u64);
                            *out = match place.of(count) {
                                Some(number) if number == count => values[row],
                                Some(number) => ring(state, number).read_unaligned(),
                                None => missing(row)?,
                            };
                            ring(state, count).write_unaligned(values[row]);
                            *(state as *mut u64) = count + is_kept[row] as u64;
                        }
                        Ok(())
                    }
                    Keep::Far(place) => {
                        let kept = place.kept();
                        let mut push = |state: &mut LastValues<T>, first: u64, value: T| {
                            let LastValues { count, queue } = state;
                            queue.reserve(first.max(count.saturating_sub(kept))..*count, heap)?;
                            queue.write(*count, value);
                            *count += 1;
                            Ok(())
                        };
                        if let (States::One(state), false, Place::Before(rows)) =
                            (batch.states, self.is_ignoring_nulls, place)
                        {
                            let state = &mut *(state as *mut LastValues<T>);
                            let LastValues { count, queue } = *state;
                            let last = shift(rows, count, values, out, missing, |number| {
                                queue.read(number)
                            })?;
                            // when some of them leave at once, so do all before them
                            let from = values.len() - last;
                            let first = if from > 0 { count + from as u64 } else { 0 };
                            state.count += from as u64;
                            return values[from..]
                                .iter()
                                .try_for_each(|&value| push(state, first, value));
                        }
                        batch
                            .states
                            .for_each(values.len(), |row, state: &mut LastValues<T>| {
                                let LastValues { count, queue } = *state;
                                out[row] = match place.of(count) {
                                    Some(number) if number == count => values[row],
                                    Some(number) => queue.read(number),
                                    None => missing(row)?,
                                };
                                if is_kept[row] {
                                    push(state, 0, values[row])
                                } else {
                                    Ok(())
                                }
                            })
                    }
                    Keep::Nth(number) => batch.states.for_each(rows, #[inline(always)] |row, state: &mut Kept<T>| {
                        if state.count <= number && is_kept[row] {
                            *state = Kept { count: state.count + 1, value: values[row] };
                            if state.count > number {
                                take(own, row)?;
                            }
                        }
                        out[row] = if state.count > number {
                            state.value
                        } else {
                            missing(row)?
                        };
                        Ok(())
                    }),
                    Keep::Last => batch.states.for_each(rows, #[inline(always)] |row, state: &mut Kept<T>| {
                        if is_kept[row] {
                            *state = Kept { count: 1, value: values[row] };
                        }
                        out[row] = if state.count > 0 {
                            state.value
                        } else {
                            missing(row)?
                        };
                        Ok(())
                    }),
                    Keep::Frame => {
                        batch
                            .states
                            .for_each(rows, #[inline(always)] |row, state: &mut FrameValues<T>| {
                                let Span { farthest, nearest, is_open } = *span;
                                let FrameValues { queue, first, end, next, rows, error } = state;
                                let now = times.map_or(*rows, |times| times.read(row));
                                let entered = |queue: Queue<Entry<T>>, number| {
                                    has_time_entered(queue.read(number).mark, now, nearest)
                                };
                                let left = |queue: Queue<Entry<T>>, number| {
                                    has_time_left(queue.read(number).mark, now, farthest)
                                };
                                // an open frame never loses the value that it has
                                let is_done =
                                    matches!(*pick, Pick::Nth(number, _) if *next > number as u64);
                                if is_kept[row] && !(is_open && is_done) {
                                    queue.reserve(*first..*next, heap)?;
                                    queue.write(*next, Entry { mark: now, value: values[row] });
                                    *next += 1;
                                    if matches!(*pick, Pick::Nth(number, _) if is_open && *next > number as u64) {
                                        if let Some(cell_error) = batch
                                            .failed
                                            .and_then(|failed| own.error(row, failed))
                                        {
                                            *error = store_error(heap, cell_error)?;
                                        }
                                    }
                                }
                                while *end < *next && entered(*queue, *end) {
                                    *end += 1;
                                }
                                while *first < *end && !is_open && left(*queue, *first) {
                                    *first += 1;
                                }
                                let taken = match *pick {
                                    Pick::Nth(number, _) => first.saturating_add(number as u64),
                                    _ => {
                                        // rows before the last one of an open frame are of no more use
                                        *first = if is_open {
                                            (*first).max(end.saturating_sub(1))
                                        } else {
                                            *first
                                        };
                                        end.wrapping_sub(1).max(*first)
                                    }
                                };
                                out[row] = match or_else {
                                    _ if taken < *end => {
                                        if *error != 0 {
                                            failures.push([row], *(*error as *const CellError))?;
                                        }
                                        queue.read(taken).value
                                    }
                                    Missing::Own => values[row],
                                    Missing::OwnAfterFirst if *rows > 0 => values[row],
                                    _ => missing(row)?,
                                };
                                *rows += 1;
                                Ok(())
                            })
                    }
                })
        }
    }
}

/// Writes the results of the rows `values` of a window without a PARTITION BY, each of which
/// takes the value `rows` rows before. `count` rows came before these, and `read` has the
/// last of them by number. Returns how many of `values` later rows take.
#[inline(always)]
fn shift<T: Value>(
    rows: u64,
    count: u64,
    values: &[T],
    out: &mut [T],
    missing: impl Fn(usize) -> KernelResult<T>,
    read: impl Fn(u64) -> T,
) -> KernelResult<usize> {
    let earlier = usize::try_from(rows)
        .unwrap_or(usize::MAX)
        .min(values.len());
    for (row, out) in out.iter_mut().take(earlier).enumerate() {
        let number = (count + row as u64).checked_sub(rows);
        *out = match number {
            Some(number) => read(number),
            None => missing(row)?,
        };
    }
    out[earlier..].copy_from_slice(&values[..values.len() - earlier]);
    Ok(earlier)
}

impl Step for Earlier {
    fn clear(&mut self) {
        self.heap.clear(true);
    }

    fn state_size(&self) -> usize {
        with_width!(self.width, T => match self.keep {
            Keep::Own | Keep::Null => 0,
            Keep::Previous => size_of_state::<Packed<T>>(),
            Keep::Near { room, .. } => {
                (size_of::<u64>() + room as usize * size_of::<T>()).next_multiple_of(8)
            }
            Keep::Far(_) => size_of_state::<LastValues<T>>(),
            Keep::Nth(_) | Keep::Last => size_of_state::<Kept<T>>(),
            Keep::Frame => size_of_state::<FrameValues<T>>(),
        })
    }

    unsafe fn begin(&self, state: *mut u8) {
        // SAFETY: forwarded to the caller. Zeros are a queue without memory, no values, and
        // any value. A `Keep::Previous` has room for the value.
        unsafe {
            state.write_bytes(0, self.state_size());
            if matches!(self.keep, Keep::Previous) {
                state.copy_from_nonoverlapping(self.null.as_ptr(), self.width);
            }
        }
    }

    unsafe fn run(&mut self, batch: &Batch) -> KernelResult<()> {
        let Some(&values) = batch.arguments.first() else {
            return Err(KernelError::invalid("a call without its arguments"));
        };
        let tier = self.tier;
        // SAFETY: forwarded to the caller, in both calls.
        unsafe {
            if self.is_ignoring_nulls && !matches!(self.keep, Keep::Null) {
                let mark = Loop(
                    #[inline(always)]
                    || self.mark(values, batch.rows),
                );
                dispatch(tier, mark)?;
                if let Some(failed) = batch.failed {
                    // a value that failed would be one
                    for (row, is_kept) in self.is_kept.iter_mut().enumerate().take(batch.rows) {
                        *is_kept |= values.error(row, failed).is_some();
                    }
                }
            }
            with_width!(self.width, T => self.run_as::<T>(batch))
        }
    }

    fn failures(&mut self) -> Option<&mut Failures> {
        Some(&mut self.failures)
    }

    fn has_heap_state(&self) -> bool {
        matches!(self.keep, Keep::Far(_) | Keep::Frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::agg::fail_cell;
    use crate::kernel::expr::errors::CellErrors;
    use crate::kernel::row_store::FailedCells;
    use crate::kernel::window::frame::{Bound, Exclusion, Frame};
    use crate::kernel::window::stream::States;

    #[test]
    fn delayed_frame_first_value_defers_cell_error_until_frame_opens() {
        // `first_value(x) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING)` uses
        // `Keep::Frame` and must not fail row 0 or row 1 when row 0 has a `CellError`, because
        // row 0 only enters the delayed frame at row 2 (`taken < *end`).
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let frame = Frame::rows(
            Bound::UNBOUNDED_PRECEDING,
            Bound::preceding(2),
            Exclusion::NoOthers,
        )
        .unwrap();
        let mut step = Earlier::new(
            Pick::Nth(0, frame),
            false,
            Missing::Null,
            false,
            SqlType::LONG,
            Tier::detect(),
            &alloc,
        )
        .unwrap();
        assert!(matches!(step.keep, Keep::Frame));
        let mut state = vec![0u64; step.state_size().div_ceil(8)];
        unsafe { step.begin(state.as_mut_ptr().cast()) };

        // Batch 1: rows 0 and 1. Row 0 has a CellError, but neither row 0 nor row 1's frame
        // includes row 0 (`ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING` is empty for rows 0..2).
        let vals1 = [10i64, 20];
        let arg_cells1 = Cells::column(vals1.as_ptr() as u64, 8);
        let mut out1 = [0i64; 2];
        let mut errors1 = CellErrors::new(alloc.clone());
        fail_cell(&mut errors1, 0, 7, "boom at row 0").unwrap();
        let mut failed1 = FailedCells::new(&alloc);
        failed1
            .push(arg_cells1.failed(0, errors1.records()[0]))
            .unwrap();
        let batch1 = Batch {
            rows: 2,
            states: States::One(state.as_mut_ptr() as usize),
            is_first_peer: &[],
            times: None,
            arguments: &[arg_cells1],
            results: Cells::column(out1.as_mut_ptr() as u64, 8),
            failed: Some(&failed1),
        };
        unsafe { step.run(&batch1).unwrap() };
        assert_eq!(out1, [i64::MIN, i64::MIN]);
        assert!(
            step.failures().unwrap().first(0..2).is_none(),
            "delayed frame must NOT emit CellError before row 0 enters any output frame"
        );

        // Batch 2: row 2 arrives (now row 0 enters `[0, 1)`!). Its stored CellError MUST fire on row 2!
        let vals2 = [30i64];
        let arg_cells2 = Cells::column(vals2.as_ptr() as u64, 8);
        let mut out2 = [0i64; 1];
        let batch2 = Batch {
            rows: 1,
            states: States::One(state.as_mut_ptr() as usize),
            is_first_peer: &[],
            times: None,
            arguments: &[arg_cells2],
            results: Cells::column(out2.as_mut_ptr() as u64, 8),
            failed: None,
        };
        unsafe { step.run(&batch2).unwrap() };
        let f = step
            .failures()
            .unwrap()
            .first(0..1)
            .expect("row 2 must surface deferred CellError from row 0");
        assert_eq!(f.row, 0);
        assert_eq!(f.error.position, 7);
        assert_eq!(f.error.kind, errors1.records()[0].kind);
        assert_eq!(f.error.data_size, errors1.records()[0].data_size);
    }

    #[test]
    fn earlier_current_row_nth_gt1_short_circuits_and_reports_heap_state() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let tier = Tier::detect();
        let current_row =
            Frame::rows(Bound::CURRENT_ROW, Bound::CURRENT_ROW, Exclusion::NoOthers).unwrap();

        for is_ignoring_nulls in [false, true] {
            let mut step = Earlier::new(
                Pick::Nth(1, current_row),
                is_ignoring_nulls,
                Missing::Null,
                false,
                SqlType::DOUBLE,
                tier,
                &alloc,
            )
            .unwrap();
            assert!(matches!(step.keep, Keep::Null));
            assert_eq!(step.state_size(), 0);
            assert!(!step.has_heap_state());

            let vals = [1.5f64, f64::NAN, 42.0];
            let arg_cells = Cells::column(vals.as_ptr() as u64, 8);
            let mut out = [0.0f64; 3];
            let batch = Batch {
                rows: vals.len(),
                states: States::One(0),
                is_first_peer: &[],
                times: None,
                arguments: &[arg_cells],
                results: Cells::column(out.as_mut_ptr() as u64, 8),
                failed: None,
            };
            unsafe { step.run(&batch) }.unwrap();
            assert!(out.iter().all(|v| v.is_nan()));
        }

        // Keep::Far and Keep::Frame must report heap-backed partition state.
        let far = Earlier::new(
            Pick::Before(64),
            false,
            Missing::Null,
            false,
            SqlType::DOUBLE,
            tier,
            &alloc,
        )
        .unwrap();
        assert!(matches!(far.keep, Keep::Far(_)));
        assert!(far.has_heap_state());

        let sliding =
            Frame::rows(Bound::preceding(5), Bound::CURRENT_ROW, Exclusion::NoOthers).unwrap();
        let frame_step = Earlier::new(
            Pick::Nth(1, sliding),
            true,
            Missing::Null,
            false,
            SqlType::DOUBLE,
            tier,
            &alloc,
        )
        .unwrap();
        assert!(matches!(frame_step.keep, Keep::Frame));
        assert!(frame_step.has_heap_state());

        drop((far, frame_step, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
