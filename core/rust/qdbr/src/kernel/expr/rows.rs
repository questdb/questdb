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

//! The row selections of the evaluator in vector code: which rows of a
//! selection a test keeps, the merge of the values of operands at their
//! rows, and the BOOLEAN logic of AND and OR.
//!
//! A selection lists rows of the batch in ascending order: the evaluator
//! derives every selection from the whole batch, or from another selection,
//! by a test. Vector code reads and writes the rows of a selection with
//! gathers and scatters, which AVX2 and AVX-512 run as instructions of their
//! own; a lane whose row lies outside a vector reads zero and writes nothing,
//! so even a malformed selection reaches no memory outside its vectors.
//!
//! A test maps the values of [`WORD`] rows to the bits of the rows it
//! keeps, and a [`RowList`] appends the rows of the bits without a branch per
//! row.

use std::cell::Cell as StdCell;
use std::marker::PhantomData;
use std::simd::cmp::SimdPartialEq;
use std::simd::num::{SimdFloat, SimdUint};
use std::simd::{u8x64, Mask, Select};

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::blocks::{equal, Cell as BlockCell};
use crate::kernel::expr::ops::kernels::{
    gather, lanes, map_bytes, scatter as scatter_lanes, splat, Lane, Operand, ALL_LANES, LANES, V,
};
use crate::kernel::expr::types::{null_of, nulls, tag, SqlType};
use crate::kernel::expr::vector::{Sel, Value, Vector, MAX_WIDTH};
use crate::kernel::simd::{dispatch, first_rows, RowList, Simd as Isa, SimdTask, Tier, WORD};
use crate::kernel::BATCH_ROWS;

/// Maximum number of 64-row bitmask words captured for a single `BATCH_ROWS` filter slice.
pub const MAX_MASK_WORDS: usize = BATCH_ROWS / WORD;

/// 64-row bitmask words captured alongside a `RowList` write during a pipeline filter step.
pub struct FilterMaskCapture {
    pub words: [u64; MAX_MASK_WORDS],
    pub total_rows: usize,
    pub kept_rows: usize,
    pub is_valid: bool,
}

impl Default for FilterMaskCapture {
    fn default() -> Self {
        Self::new()
    }
}

impl FilterMaskCapture {
    pub const fn new() -> Self {
        Self {
            words: [0; MAX_MASK_WORDS],
            total_rows: 0,
            kept_rows: 0,
            is_valid: true,
        }
    }

    /// Resets the capture for a fresh filter slice.
    #[inline(always)]
    pub fn reset(&mut self) {
        self.total_rows = 0;
        self.kept_rows = 0;
        self.is_valid = true;
    }

    #[inline(always)]
    fn can_append(&self, rows: usize) -> bool {
        self.is_valid
            && self.total_rows.is_multiple_of(WORD)
            && self
                .total_rows
                .checked_add(rows)
                .is_some_and(|end| end <= BATCH_ROWS)
    }

    #[inline(always)]
    fn push_word(&mut self, bits: u64, rows: usize) {
        let idx = self.total_rows / WORD;
        self.words[idx] = bits;
        self.total_rows += rows;
        self.kept_rows += bits.count_ones() as usize;
    }

    #[inline(always)]
    fn fill_const(&mut self, is_true: bool, rows: usize) {
        if !self.can_append(rows) {
            self.is_valid = false;
            return;
        }
        let full = rows / WORD;
        let rem = rows % WORD;
        let fill = if is_true { u64::MAX } else { 0 };
        for _ in 0..full {
            self.push_word(fill, WORD);
        }
        if rem > 0 {
            self.push_word(fill & first_rows(rem), rem);
        }
    }
}

#[derive(Copy, Clone)]
pub(crate) enum FilterMode {
    Normal,
    CountOnly,
    CaptureMask(*mut FilterMaskCapture),
}

thread_local! {
    static FILTER_MODE: StdCell<FilterMode> = const { StdCell::new(FilterMode::Normal) };
}

/// Returns the active filter mode on the current thread (read once per filter batch to avoid
/// repeated TLS lookups on hot filter paths).
#[inline(always)]
pub(crate) fn filter_mode() -> FilterMode {
    FILTER_MODE.with(StdCell::get)
}

/// Restores the previous thread-local filter capture mode on drop.
pub(crate) struct FilterModeGuard {
    prev: FilterMode,
}

impl Drop for FilterModeGuard {
    fn drop(&mut self) {
        FILTER_MODE.with(|mode| mode.set(self.prev));
    }
}

/// Enters count-only filter mode on the current thread so `filter::select` counts passing rows
/// via popcnt without materializing row index lists.
pub(crate) fn enter_count_only() -> FilterModeGuard {
    let prev = FILTER_MODE.with(|mode| mode.replace(FilterMode::CountOnly));
    FilterModeGuard { prev }
}

/// Enters 64-row bitmask capture mode on the current thread for the lifetime of the returned
/// guard.
///
/// # Safety
/// `capture` must remain valid and exclusively accessed by this thread until the returned guard
/// is dropped.
pub(crate) unsafe fn enter_capture_mask(capture: &mut FilterMaskCapture) -> FilterModeGuard {
    let prev = FILTER_MODE.with(|mode| mode.replace(FilterMode::CaptureMask(capture as *mut _)));
    FilterModeGuard { prev }
}

#[inline(always)]
fn active_capture_ptr() -> Option<*mut FilterMaskCapture> {
    FILTER_MODE.with(|mode| match mode.get() {
        FilterMode::CaptureMask(ptr) => Some(ptr),
        _ => None,
    })
}

/// Records an empty slice of `rows` rows in any active filter mask capture.
#[inline(always)]
pub fn capture_empty(rows: usize) {
    capture_empty_in_mode(filter_mode(), rows);
}

#[inline(always)]
pub(crate) fn capture_empty_in_mode(mode: FilterMode, rows: usize) {
    if let FilterMode::CaptureMask(capture_ptr) = mode {
        // SAFETY: caller of `enter_capture_mask` keeps `capture_ptr` live on this thread.
        unsafe { (*capture_ptr).fill_const(false, rows) };
    }
}

/// Emits surviving row numbers (offset by `first`) directly from 64-row bitmask `words` for
/// `0..rows` into `target`, handling count-only and bitmask-capture modes in one pass.
pub(crate) fn emit_mask_words(
    tier: Tier,
    words: &[u64],
    rows: usize,
    kept_count: usize,
    first: u32,
    target: &mut [u32],
    mode: FilterMode,
) -> KernelResult<usize> {
    if matches!(mode, FilterMode::CountOnly) {
        return Ok(kept_count);
    }
    if target.len() < rows {
        return Err(KernelError::invalid("no room for the rows of a selection"));
    }
    if kept_count == 0 {
        capture_empty_in_mode(mode, rows);
        return Ok(0);
    }
    if let FilterMode::CaptureMask(capture_ptr) = mode {
        // SAFETY: caller of `enter_capture_mask` keeps `capture_ptr` live on this thread.
        let capture = unsafe { &mut *capture_ptr };
        if capture.can_append(rows) {
            let full = rows / WORD;
            let rem = rows % WORD;
            for &word in &words[..full] {
                capture.push_word(word, WORD);
            }
            if rem > 0 {
                capture.push_word(words[full] & first_rows(rem), rem);
            }
        } else {
            capture.is_valid = false;
        }
    }
    Ok(dispatch(tier, EmitMaskWords { words, rows, first, target }))
}

struct EmitMaskWords<'a> {
    words: &'a [u64],
    rows: usize,
    first: u32,
    target: &'a mut [u32],
}

impl SimdTask for EmitMaskWords<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> usize {
        let Self { words, rows, first, target } = self;
        let mut list = RowList::from_row(first, target);
        let full = rows / WORD;
        for (at, &word) in words[..full].iter().enumerate() {
            if word != 0 {
                list.put(simd, word, at * WORD);
            }
        }
        let rem = rows % WORD;
        if rem > 0 {
            let word = words[full] & first_rows(rem);
            if word != 0 {
                list.put(simd, word, full * WORD);
            }
        }
        list.count()
    }
}

/// Appends the set bits of 64-row bitmask `words` for `0..rows` directly into `out`.
pub(crate) fn select_mask_words(
    tier: Tier,
    words: &[u64],
    rows: usize,
    kept_count: usize,
    out: &mut AcVec<u32>,
) -> KernelResult<()> {
    dispatch(tier, SelectMaskWords { words, rows, kept_count, out })
}

struct SelectMaskWords<'a> {
    words: &'a [u64],
    rows: usize,
    kept_count: usize,
    out: &'a mut AcVec<u32>,
}

impl SimdTask for SelectMaskWords<'_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> KernelResult<()> {
        let Self { words, rows, kept_count, out } = self;
        let mut list = RowList::behind(out, kept_count)?;
        let full = rows / WORD;
        for (at, &word) in words[..full].iter().enumerate() {
            if word != 0 {
                list.put(simd, word, at * WORD);
            }
        }
        let rem = rows % WORD;
        if rem > 0 {
            let word = words[full] & first_rows(rem);
            if word != 0 {
                list.put(simd, word, full * WORD);
            }
        }
        let added = list.count();
        // SAFETY: `RowList::behind` reserved `kept_count + WORD` and wrote `added` rows.
        unsafe { out.set_len(out.len() + added) };
        Ok(())
    }
}

/// Writes the rows of `sel` (offset by `first`) into `target`, reading `mode` without a TLS lookup.
pub(crate) fn copy_from_in_mode(
    sel: Sel,
    first: u32,
    target: &mut [u32],
    mode: FilterMode,
) -> KernelResult<usize> {
    if matches!(mode, FilterMode::CountOnly) {
        return Ok(sel.len());
    }
    if let FilterMode::CaptureMask(capture_ptr) = mode {
        // SAFETY: caller of `enter_capture_mask` keeps `capture_ptr` live on this thread.
        let capture = unsafe { &mut *capture_ptr };
        match sel {
            Sel::All(rows) => capture.fill_const(true, rows),
            Sel::Rows(_) => capture.is_valid = false,
        }
    }
    copy_from_raw(sel, first, target)
}

/// The test of a BOOLEAN condition: Java reads a BOOLEAN as `byte == 1`.
#[inline(always)]
pub fn holds(values: &[u8; WORD]) -> u64 {
    u8x64::from_array(*values)
        .simd_eq(u8x64::splat(1))
        .to_bitmask()
}

/// A test of the values of a word of rows from `test`, one of [`LANES`] rows.
#[inline(always)]
pub fn by_lanes<T: BlockCell>(
    test: impl Fn(T::Lanes) -> u64 + Copy,
) -> impl Fn(&[T; WORD]) -> u64 + Copy {
    #[inline(always)]
    move |values| {
        let mut bits = 0;
        for (at, values) in values.as_chunks::<LANES>().0.iter().enumerate() {
            bits |= (test(T::load(values)) & ALL_LANES) << (at * LANES);
        }
        bits
    }
}

/// A 64-row mask test that can use the active SIMD tier's primitives directly.
trait WordTest<T: BlockCell>: Copy {
    fn test<S: Isa>(self, simd: S, values: &[T; WORD]) -> u64;
}

#[derive(Copy, Clone)]
struct FnTest<F>(F);

impl<T: BlockCell, F: Fn(&[T; WORD]) -> u64 + Copy> WordTest<T> for FnTest<F> {
    #[inline(always)]
    fn test<S: Isa>(self, _simd: S, values: &[T; WORD]) -> u64 {
        (self.0)(values)
    }
}

/// Appends to `hit` the rows of `sel` whose value in `value` passes `test`,
/// and to `miss`, when given, the others, both in ascending order.
pub fn split<T: BlockCell, F: Fn(&[T; WORD]) -> u64 + Copy>(
    tier: Tier,
    value: &Vector,
    sel: Sel,
    test: F,
    hit: &mut AcVec<u32>,
    miss: Option<&mut AcVec<u32>>,
) -> KernelResult<()> {
    split_with::<T, _>(tier, value, sel, FnTest(test), hit, miss)
}

fn split_with<T: BlockCell, F: WordTest<T>>(
    tier: Tier,
    value: &Vector,
    sel: Sel,
    test: F,
    hit: &mut AcVec<u32>,
    miss: Option<&mut AcVec<u32>>,
) -> KernelResult<()> {
    dispatch(
        tier,
        Split {
            value,
            sel,
            test,
            hit,
            miss,
            types: PhantomData::<T>,
        },
    )
}

struct Split<'a, T, F> {
    value: &'a Vector,
    sel: Sel<'a>,
    test: F,
    hit: &'a mut AcVec<u32>,
    miss: Option<&'a mut AcVec<u32>>,
    types: PhantomData<T>,
}

/// Appends all rows of `sel` to `hit` when `is_kept`, else to `miss`, when
/// given.
fn append_all(
    is_kept: bool,
    sel: Sel,
    hit: &mut AcVec<u32>,
    miss: Option<&mut AcVec<u32>>,
) -> KernelResult<()> {
    if let Some(target) = if is_kept { Some(hit) } else { miss } {
        match sel {
            Sel::All(rows) => target.extend(0..rows as u32)?,
            Sel::Rows(rows) => target.extend_from_slice(rows)?,
        }
    }
    Ok(())
}

impl<T: BlockCell, F: WordTest<T>> SimdTask for Split<'_, T, F> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> KernelResult<()> {
        let Self { value, sel, test, hit, mut miss, .. } = self;
        if value.is_scalar() {
            // every row passes or none does
            let is_kept = test.test(simd, &[value.first::<T>()?; WORD]) & 1 != 0;
            return append_all(is_kept, sel, hit, miss);
        }
        let mut kept = RowList::behind(hit, sel.len())?;
        let mut dropped = match miss.as_deref_mut() {
            Some(miss) => Some(RowList::behind(miss, sel.len())?),
            None => None,
        };
        route(
            simd,
            value.values::<T>()?,
            sel,
            test,
            &mut kept,
            dropped.as_mut(),
        )?;
        let (hits, misses) = (kept.count(), dropped.map_or(0, |rows| rows.count()));
        // SAFETY: the lists hold the rows, behind those of the vectors.
        unsafe {
            hit.set_len(hit.len() + hits);
            if let Some(miss) = miss {
                miss.set_len(miss.len() + misses);
            }
        }
        Ok(())
    }
}

/// Appends the rows of `sel` whose values pass `test` to `kept`, and the others to
/// `dropped`, when given.
#[inline(always)]
fn route<S: Isa, T: BlockCell, F: WordTest<T>>(
    simd: S,
    values: &[T],
    sel: Sel,
    test: F,
    kept: &mut RowList,
    mut dropped: Option<&mut RowList>,
) -> KernelResult<()> {
    match sel {
        Sel::All(rows) => {
            let values = values
                .get(..rows)
                .ok_or_else(|| KernelError::invalid("a condition of fewer rows than the batch"))?;
            let (words, tail) = values.as_chunks::<WORD>();
            for (at, values) in words.iter().enumerate() {
                let bits = test.test(simd, values);
                kept.put(simd, bits, at * WORD);
                if let Some(dropped) = dropped.as_deref_mut() {
                    dropped.put(simd, !bits, at * WORD);
                }
            }
            if !tail.is_empty() {
                let mut last = [T::default(); WORD];
                last[..tail.len()].copy_from_slice(tail);
                let (bits, all) = (test.test(simd, &last), first_rows(tail.len()));
                let first = words.len() * WORD;
                kept.put(simd, bits & all, first);
                if let Some(dropped) = dropped {
                    dropped.put(simd, !bits & all, first);
                }
            }
        }
        Sel::Rows(selected) => {
            for rows in selected.chunks(WORD) {
                let bits = test.test(simd, &picked(values, rows));
                kept.put_kept(simd, bits, rows);
                if let Some(dropped) = dropped.as_deref_mut() {
                    dropped.put_kept(simd, !bits, rows);
                }
            }
        }
    }
    Ok(())
}

/// The values of `values` at `rows`, no more than a word of them, and zeros; a row outside
/// `values` reads zero.
#[inline(always)]
fn picked<T: Value>(values: &[T], rows: &[u32]) -> [T; WORD] {
    let mut picked = [T::default(); WORD];
    let last = rows.iter().fold(0, |last, &row| last.max(row));
    if (last as usize) < values.len() {
        for (slot, &row) in picked.iter_mut().zip(rows) {
            // SAFETY: no row is past the last one.
            *slot = unsafe { *values.get_unchecked(row as usize) };
        }
    } else {
        for (slot, &row) in picked.iter_mut().zip(rows) {
            *slot = values.get(row as usize).copied().unwrap_or_default();
        }
    }
    picked
}

/// Counts the rows of `sel` where the BOOLEAN `value` is true, without allocating or writing
/// any row index buffer.
pub fn count(tier: Tier, value: &Vector, sel: Sel) -> KernelResult<usize> {
    if value.is_scalar() {
        return Ok(if value.first::<u8>()? == 1 {
            sel.len()
        } else {
            0
        });
    }
    dispatch(tier, CountTrue { value, sel })
}

struct CountTrue<'a> {
    value: &'a Vector,
    sel: Sel<'a>,
}

impl SimdTask for CountTrue<'_> {
    type Output = KernelResult<usize>;

    #[inline(always)]
    fn run<S: Isa>(self, _simd: S) -> KernelResult<usize> {
        let Self { value, sel } = self;
        let values = value.values::<u8>()?;
        let mut total = 0usize;
        match sel {
            Sel::All(rows) => {
                let values = values.get(..rows).ok_or_else(|| {
                    KernelError::invalid("a condition of fewer rows than the batch")
                })?;
                let (words, tail) = values.as_chunks::<WORD>();
                let one = u8x64::splat(1);
                let zero = u8x64::splat(0);
                for block in words.chunks(255) {
                    let mut acc = zero;
                    for word in block {
                        acc += u8x64::from_array(*word).simd_eq(one).select(one, zero);
                    }
                    total += acc.cast::<u16>().reduce_sum() as usize;
                }
                for &v in tail {
                    total += usize::from(v == 1);
                }
            }
            Sel::Rows(selected) => {
                for rows in selected.chunks(WORD) {
                    let bits = holds(&picked(values, rows)) & first_rows(rows.len());
                    total += bits.count_ones() as usize;
                }
            }
        }
        Ok(total)
    }
}

/// Writes the rows of `sel` where the BOOLEAN `value` is true to the start of
/// `target`, which has room for each of them, in ascending order, and returns how
/// many there are.
pub fn select(tier: Tier, value: &Vector, sel: Sel, target: &mut [u32]) -> KernelResult<usize> {
    select_from(tier, value, sel, 0, target)
}

/// As [`select`], of rows whose numbers in `target` count from `first`.
pub fn select_from(
    tier: Tier,
    value: &Vector,
    sel: Sel,
    first: u32,
    target: &mut [u32],
) -> KernelResult<usize> {
    if target.len() < sel.len() {
        return Err(KernelError::invalid("no room for the rows of a selection"));
    }
    if value.is_scalar() {
        let is_true = value.first::<u8>()? == 1;
        if let Some(capture_ptr) = active_capture_ptr() {
            // SAFETY: caller of `enter_capture_mask` keeps `capture_ptr` live on this thread.
            let capture = unsafe { &mut *capture_ptr };
            match sel {
                Sel::All(rows) => capture.fill_const(is_true, rows),
                Sel::Rows(_) => capture.is_valid = false,
            }
        }
        return if is_true {
            copy_from_raw(sel, first, target)
        } else {
            Ok(0)
        };
    }
    dispatch(tier, TrueRows { value, sel, first, target })
}

/// Writes the rows of `sel`, whose numbers count from `first`, to the start of `target`, which
/// has room for them, and returns how many there are.
pub fn copy_from(sel: Sel, first: u32, target: &mut [u32]) -> KernelResult<usize> {
    if let Some(capture_ptr) = active_capture_ptr() {
        // SAFETY: caller of `enter_capture_mask` keeps `capture_ptr` live on this thread.
        let capture = unsafe { &mut *capture_ptr };
        match sel {
            Sel::All(rows) => capture.fill_const(true, rows),
            Sel::Rows(_) => capture.is_valid = false,
        }
    }
    copy_from_raw(sel, first, target)
}

fn copy_from_raw(sel: Sel, first: u32, target: &mut [u32]) -> KernelResult<usize> {
    let target = target
        .get_mut(..sel.len())
        .ok_or_else(|| KernelError::invalid("no room for the rows of a selection"))?;
    match sel {
        Sel::All(_) => {
            for (row, slot) in target.iter_mut().enumerate() {
                *slot = first.wrapping_add(row as u32);
            }
        }
        Sel::Rows(rows) => {
            for (slot, &row) in target.iter_mut().zip(rows) {
                *slot = first.wrapping_add(row);
            }
        }
    }
    Ok(target.len())
}

struct TrueRows<'a> {
    value: &'a Vector,
    sel: Sel<'a>,
    /// The number of the first row.
    first: u32,
    target: &'a mut [u32],
}

impl SimdTask for TrueRows<'_> {
    type Output = KernelResult<usize>;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> KernelResult<usize> {
        let Self { value, sel, first, target } = self;
        let mut kept = RowList::from_row(first, target);
        let values = value.values::<u8>()?;
        if let Some(capture_ptr) = active_capture_ptr() {
            // SAFETY: caller of `enter_capture_mask` keeps `capture_ptr` live on this thread.
            let capture = unsafe { &mut *capture_ptr };
            match sel {
                Sel::All(rows) if capture.can_append(rows) => {
                    let values = values.get(..rows).ok_or_else(|| {
                        KernelError::invalid("a condition of fewer rows than the batch")
                    })?;
                    let (words, tail) = values.as_chunks::<WORD>();
                    for (at, word_vals) in words.iter().enumerate() {
                        let bits = holds(word_vals);
                        capture.push_word(bits, WORD);
                        kept.put(simd, bits, at * WORD);
                    }
                    if !tail.is_empty() {
                        let mut last = [0u8; WORD];
                        last[..tail.len()].copy_from_slice(tail);
                        let bits = holds(&last) & first_rows(tail.len());
                        capture.push_word(bits, tail.len());
                        kept.put(simd, bits, words.len() * WORD);
                    }
                    return Ok(kept.count());
                }
                _ => {
                    capture.is_valid = false;
                }
            }
        }
        route(simd, values, sel, FnTest(holds), &mut kept, None)?;
        let count = kept.count();
        if matches!(sel, Sel::Rows(_)) && first > 0 {
            // the list of the selection has their numbers in the batch
            for row in target.iter_mut().take(count) {
                *row = row.wrapping_add(first);
            }
        }
        Ok(count)
    }
}

#[derive(Copy, Clone)]
struct PresentF32;
impl WordTest<f32> for PresentF32 {
    #[inline(always)]
    fn test<S: Isa>(self, simd: S, values: &[f32; WORD]) -> u64 {
        simd.non_null_mask_f32_64(values)
    }
}

#[derive(Copy, Clone)]
struct PresentF64;
impl WordTest<f64> for PresentF64 {
    #[inline(always)]
    fn test<S: Isa>(self, simd: S, values: &[f64; WORD]) -> u64 {
        simd.non_null_mask_f64_64(values)
    }
}

#[derive(Copy, Clone)]
struct NeU8(u8);
impl WordTest<u8> for NeU8 {
    #[inline(always)]
    fn test<S: Isa>(self, simd: S, values: &[u8; WORD]) -> u64 {
        simd.ne_mask_u8_64(values, self.0)
    }
}

#[derive(Copy, Clone)]
struct NeU16(u16);
impl WordTest<u16> for NeU16 {
    #[inline(always)]
    fn test<S: Isa>(self, simd: S, values: &[u16; WORD]) -> u64 {
        simd.ne_mask_u16_64(values, self.0)
    }
}

#[derive(Copy, Clone)]
struct NeU32(u32);
impl WordTest<u32> for NeU32 {
    #[inline(always)]
    fn test<S: Isa>(self, simd: S, values: &[u32; WORD]) -> u64 {
        simd.ne_mask_u32_64(values, self.0)
    }
}

#[derive(Copy, Clone)]
struct NeU64(u64);
impl WordTest<u64> for NeU64 {
    #[inline(always)]
    fn test<S: Isa>(self, simd: S, values: &[u64; WORD]) -> u64 {
        simd.ne_mask_u64_64(values, self.0)
    }
}

#[derive(Copy, Clone)]
struct IsNullI64;
impl WordTest<i64> for IsNullI64 {
    #[inline(always)]
    fn test<S: Isa>(self, simd: S, values: &[i64; WORD]) -> u64 {
        !simd.non_null_mask_i64_64(values)
    }
}

/// The test of the values COALESCE reads as present: a FLOAT or DOUBLE that
/// is finite, any other value that is not the NULL of its type `ty`.
/// Appends the rows of `sel` where `value` is present to `hit`, and the others
/// to `miss`, when given.
pub fn split_present(
    tier: Tier,
    value: &Vector,
    ty: SqlType,
    sel: Sel,
    hit: &mut AcVec<u32>,
    miss: Option<&mut AcVec<u32>>,
) -> KernelResult<()> {
    let ty = if value.is_compact() {
        SqlType::decimal_in(tag::DECIMAL64, 18, 0)
    } else {
        ty
    };
    macro_rules! by_null {
        (words $n:literal) => {{
            let null = null_value::<[u64; $n]>(ty)?.map(splat);
            split::<[u64; $n], _>(
                tier,
                value,
                sel,
                by_lanes(
                    #[inline(always)]
                    move |words| !equal(words, null).to_bitmask(),
                ),
                hit,
                miss,
            )
        }};
    }
    match ty.tag() {
        tag::FLOAT => split_with::<f32, _>(tier, value, sel, PresentF32, hit, miss),
        tag::DOUBLE => split_with::<f64, _>(tier, value, sel, PresentF64, hit, miss),
        // Java tests the start of an INTERVAL alone
        tag::INTERVAL => split::<[u64; 2], _>(
            tier,
            value,
            sel,
            by_lanes::<[u64; 2]>(
                #[inline(always)]
                |[start, _]| start.simd_ne(splat(nulls::LONG as u64)).to_bitmask(),
            ),
            hit,
            miss,
        ),
        _ => match ty.vector_width() {
            Some(1) => {
                split_with::<u8, _>(tier, value, sel, NeU8(null_value::<u8>(ty)?), hit, miss)
            }
            Some(2) => {
                split_with::<u16, _>(tier, value, sel, NeU16(null_value::<u16>(ty)?), hit, miss)
            }
            Some(4) => {
                split_with::<u32, _>(tier, value, sel, NeU32(null_value::<u32>(ty)?), hit, miss)
            }
            Some(8) => {
                split_with::<u64, _>(tier, value, sel, NeU64(null_value::<u64>(ty)?), hit, miss)
            }
            // the NULL views are all the same
            Some(16) => by_null!(words 2),
            Some(32) => by_null!(words 4),
            _ => Err(KernelError::invalid(format!("no presence of {ty}"))),
        },
    }
}

/// The [`GuardFn`](crate::kernel::expr::registry::GuardFn) of an operation
/// that reads its other operands only where its first, of the type with the
/// code `TYPE`, is present, see [`split_present`]. The type must have a NULL.
pub fn keep_present<const TYPE: i32>(
    tier: Tier,
    value: &Vector,
    sel: Sel,
    kept: &mut AcVec<u32>,
) -> KernelResult<()> {
    let ty = const {
        let ty = SqlType::of(TYPE);
        assert!(!matches!(ty.tag(), tag::BOOLEAN | tag::BYTE | tag::SHORT));
        ty
    };
    split_present(tier, value, ty, sel, kept, None)
}

/// The [`GuardFn`](crate::kernel::expr::registry::GuardFn) of an operation
/// that reads its other operands only where its first, a LONG, is NULL.
pub fn keep_null_long(
    tier: Tier,
    value: &Vector,
    sel: Sel,
    kept: &mut AcVec<u32>,
) -> KernelResult<()> {
    split_with::<i64, _>(tier, value, sel, IsNullI64, kept, None)
}

/// The NULL of `ty`, whose values are as wide as a `T`.
pub fn null_value<T: Value>(ty: SqlType) -> KernelResult<T> {
    const { assert!(size_of::<T>() <= MAX_WIDTH) };
    let null = null_of(ty)?;
    // SAFETY: `null` holds the bytes of a `T`, which any bytes are.
    Ok(unsafe { (null.as_ptr() as *const T).read_unaligned() })
}

/// Writes the BOOLEAN AND, or OR, of `left` and `right` for every row.
pub fn logic(
    tier: Tier,
    is_and: bool,
    rows: usize,
    left: &Vector,
    right: &Vector,
    out: &mut Vector,
) -> KernelResult<()> {
    // Java reads a BOOLEAN as `byte == 1`
    if is_and {
        map_bytes(tier, rows, [left, right], out, |a, b| {
            ((a == 1) & (b == 1)) as u8
        })
    } else {
        map_bytes(tier, rows, [left, right], out, |a, b| {
            ((a == 1) | (b == 1)) as u8
        })
    }
}

/// Writes the BOOLEAN AND of `left` and `right` for `rows` rows into `out` and returns the
/// number of rows where the result is true (`== 1`), in a single SIMD pass.
pub fn and_count(
    tier: Tier,
    rows: usize,
    left: &Vector,
    right: &Vector,
    out: &mut Vector,
) -> KernelResult<usize> {
    if left.is_scalar() && right.is_scalar() {
        let bit = ((left.first::<u8>()? == 1) & (right.first::<u8>()? == 1)) as u8;
        out.set_scalar(bit)?;
        return Ok(if bit == 1 { rows } else { 0 });
    }
    if left.is_scalar() {
        if left.first::<u8>()? != 1 {
            out.set_scalar(0u8)?;
            return Ok(0);
        }
        let src = right
            .values::<u8>()?
            .get(..rows)
            .ok_or_else(|| KernelError::invalid("a condition of fewer rows than the batch"))?;
        let dst = out.dense::<u8>(rows)?;
        return Ok(dispatch(tier, CopyCountTrue { src, dst }));
    }
    if right.is_scalar() {
        if right.first::<u8>()? != 1 {
            out.set_scalar(0u8)?;
            return Ok(0);
        }
        let src = left
            .values::<u8>()?
            .get(..rows)
            .ok_or_else(|| KernelError::invalid("a condition of fewer rows than the batch"))?;
        let dst = out.dense::<u8>(rows)?;
        return Ok(dispatch(tier, CopyCountTrue { src, dst }));
    }
    let left_vals = left
        .values::<u8>()?
        .get(..rows)
        .ok_or_else(|| KernelError::invalid("a condition of fewer rows than the batch"))?;
    let right_vals = right
        .values::<u8>()?
        .get(..rows)
        .ok_or_else(|| KernelError::invalid("a condition of fewer rows than the batch"))?;
    let dst = out.dense::<u8>(rows)?;
    Ok(dispatch(
        tier,
        AndCountTrue { left: left_vals, right: right_vals, dst },
    ))
}

struct CopyCountTrue<'a> {
    src: &'a [u8],
    dst: &'a mut [u8],
}

impl SimdTask for CopyCountTrue<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Isa>(self, _simd: S) -> usize {
        let Self { src, dst } = self;
        let one = u8x64::splat(1);
        let zero = u8x64::splat(0);
        let (s_chunks, s_tail) = src.as_chunks::<WORD>();
        let (d_chunks, d_tail) = dst.as_chunks_mut::<WORD>();
        let mut total = 0usize;
        for (s_block, d_block) in s_chunks.chunks(255).zip(d_chunks.chunks_mut(255)) {
            let mut acc = zero;
            for (sv, dv) in s_block.iter().zip(d_block.iter_mut()) {
                let bits = u8x64::from_array(*sv).simd_eq(one).select(one, zero);
                *dv = bits.to_array();
                acc += bits;
            }
            total += acc.cast::<u16>().reduce_sum() as usize;
        }
        for (&sv, dv) in s_tail.iter().zip(d_tail.iter_mut()) {
            let bit = u8::from(sv == 1);
            *dv = bit;
            total += bit as usize;
        }
        total
    }
}

struct AndCountTrue<'a> {
    left: &'a [u8],
    right: &'a [u8],
    dst: &'a mut [u8],
}

impl SimdTask for AndCountTrue<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Isa>(self, _simd: S) -> usize {
        let Self { left, right, dst } = self;
        let one = u8x64::splat(1);
        let zero = u8x64::splat(0);
        let (l_chunks, l_tail) = left.as_chunks::<WORD>();
        let (r_chunks, r_tail) = right.as_chunks::<WORD>();
        let (d_chunks, d_tail) = dst.as_chunks_mut::<WORD>();
        let mut total = 0usize;
        let mut at = 0usize;
        while at < d_chunks.len() {
            let end = (at + 255).min(d_chunks.len());
            let mut acc = zero;
            for ((lv, rv), dv) in l_chunks[at..end]
                .iter()
                .zip(&r_chunks[at..end])
                .zip(&mut d_chunks[at..end])
            {
                let mask =
                    u8x64::from_array(*lv).simd_eq(one) & u8x64::from_array(*rv).simd_eq(one);
                let bits = mask.select(one, zero);
                *dv = bits.to_array();
                acc += bits;
            }
            total += acc.cast::<u16>().reduce_sum() as usize;
            at = end;
        }
        for ((&lv, &rv), dv) in l_tail.iter().zip(r_tail).zip(d_tail.iter_mut()) {
            let bit = u8::from(lv == 1 && rv == 1);
            *dv = bit;
            total += bit as usize;
        }
        total
    }
}

/// Widens a compact 64-bit decimal into the big-endian word layout of DECIMAL128.
#[inline(always)]
pub fn widen_compact_128(value: i64) -> [u64; 2] {
    if value == i64::MIN {
        [i64::MIN as u64, 0]
    } else {
        [(value >> 63) as u64, value as u64]
    }
}

/// Widens a compact 64-bit decimal into the big-endian word layout of DECIMAL256.
#[inline(always)]
pub fn widen_compact_256(value: i64) -> [u64; 4] {
    if value == i64::MIN {
        [i64::MIN as u64, 0, 0, 0]
    } else {
        let sign = (value >> 63) as u64;
        [sign, sign, sign, value as u64]
    }
}

/// Extracts a compact 64-bit decimal value from a scalar `DECIMAL128` or `DECIMAL256` vector
/// if its value is NULL or fits in `i64::MIN + 1..=i64::MAX`. Returns `None` for non-scalar
/// vectors or scalar values that require more than 64 signed bits (including non-NULL `-2^63`).
#[inline]
pub fn try_compact_decimal_scalar(source: &Vector, ty: SqlType) -> KernelResult<Option<i64>> {
    if !source.is_scalar() {
        return Ok(None);
    }
    if source.is_compact() {
        return Ok(Some(source.first::<i64>()?));
    }
    match ty.tag() {
        tag::DECIMAL128 => {
            let [hi, lo] = source.first::<[u64; 2]>()?;
            if hi == i64::MIN as u64 && lo == 0 {
                return Ok(Some(i64::MIN));
            }
            let lo_i = lo as i64;
            if hi == (lo_i >> 63) as u64 && lo_i != i64::MIN {
                return Ok(Some(lo_i));
            }
            Ok(None)
        }
        tag::DECIMAL256 => {
            let [w0, w1, w2, w3] = source.first::<[u64; 4]>()?;
            if w0 == i64::MIN as u64 && w1 == 0 && w2 == 0 && w3 == 0 {
                return Ok(Some(i64::MIN));
            }
            let lo_i = w3 as i64;
            let sign = (lo_i >> 63) as u64;
            if w0 == sign && w1 == sign && w2 == sign && lo_i != i64::MIN {
                return Ok(Some(lo_i));
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

/// Returns whether `source` (of wide decimal type `ty`) can be read in compact 64-bit form:
/// either it is already compact, or it is a scalar whose value fits in compact 64-bit form.
#[inline]
pub fn is_compact_decimal_source(source: &Vector, ty: SqlType) -> KernelResult<bool> {
    Ok(source.is_compact() || try_compact_decimal_scalar(source, ty)?.is_some())
}

/// Scatters a `DECIMAL128` or `DECIMAL256` source (compact or wide) into `out` (compact or wide),
/// narrowing compact-fitting wide scalars or widening compact 64-bit lanes on the fly as needed.
pub fn scatter_decimal(
    tier: Tier,
    out: &mut Vector,
    ty: SqlType,
    source: &Vector,
    sel: Sel,
) -> KernelResult<()> {
    if out.is_compact() {
        if source.is_compact() {
            return scatter(tier, out, size_of::<i64>(), source, sel);
        }
        if let Some(value) = try_compact_decimal_scalar(source, ty)? {
            return fill(tier, out, size_of::<i64>(), &value.to_ne_bytes(), sel);
        }
        return Err(KernelError::invalid(
            "wide decimal source cannot scatter into compact output",
        ));
    }
    let width = out.width();
    if !source.is_compact() {
        return scatter(tier, out, width, source, sel);
    }
    match width {
        16 => scatter_widened(out, source, sel, widen_compact_128),
        32 => scatter_widened(out, source, sel, widen_compact_256),
        _ => Err(KernelError::invalid(format!(
            "unexpected wide decimal width {width}"
        ))),
    }
}

/// Widens compact 64-bit decimal rows from `source` into wide `T` slots of `out` for `sel`.
fn scatter_widened<T: Value>(
    out: &mut Vector,
    source: &Vector,
    sel: Sel,
    widen: impl Fn(i64) -> T + Copy,
) -> KernelResult<()> {
    let rows = out.rows();
    let values = source.values::<i64>()?;
    let is_scalar = source.is_scalar();
    let target = out.dense::<T>(rows)?;
    if is_scalar {
        let Some(&v) = values.first() else {
            return Err(KernelError::invalid("an empty scalar compact decimal"));
        };
        let wide_val = widen(v);
        match sel {
            Sel::All(count) => {
                let target = target
                    .get_mut(..count)
                    .ok_or_else(|| KernelError::invalid("a merge past the batch"))?;
                target.fill(wide_val);
                return Ok(());
            }
            Sel::Rows(selected) => {
                for &row in selected {
                    let slot = target.get_mut(row as usize).ok_or_else(|| {
                        KernelError::invalid(format!("row {row} outside the batch"))
                    })?;
                    *slot = wide_val;
                }
                return Ok(());
            }
        }
    }
    match sel {
        Sel::All(count) => {
            let src = values
                .get(..count)
                .ok_or_else(|| KernelError::invalid("a merge past the operand"))?;
            let dst = target
                .get_mut(..count)
                .ok_or_else(|| KernelError::invalid("a merge past the batch"))?;
            for (slot, &v) in dst.iter_mut().zip(src) {
                *slot = widen(v);
            }
        }
        Sel::Rows(selected) => {
            for &row in selected {
                let row = row as usize;
                match (values.get(row), target.get_mut(row)) {
                    (Some(&v), Some(slot)) => *slot = widen(v),
                    _ => return Err(KernelError::invalid(format!("row {row} outside the batch"))),
                }
            }
        }
    }
    Ok(())
}

/// Writes the value of `source` at each row of `sel` of `out`, a dense
/// vector of `width`-byte values: the merge of an operand of CASE or
/// COALESCE at the rows that read it.
pub fn scatter(
    tier: Tier,
    out: &mut Vector,
    width: usize,
    source: &Vector,
    sel: Sel,
) -> KernelResult<()> {
    fn typed<T: Lane>(tier: Tier, out: &mut Vector, source: &Vector, sel: Sel) -> KernelResult<()> {
        let rows = out.rows();
        let source = Operand::<T>::of_rows(source, rows)?;
        let target = out.dense::<T>(rows)?;
        dispatch(tier, Scatter { target, source, sel })
    }
    match width {
        1 => typed::<u8>(tier, out, source, sel),
        2 => typed::<u16>(tier, out, source, sel),
        4 => typed::<u32>(tier, out, source, sel),
        8 => typed::<u64>(tier, out, source, sel),
        16 => wide::<[u64; 2]>(out, source, sel),
        32 => wide::<[u64; 4]>(out, source, sel),
        _ => Err(KernelError::invalid(format!(
            "no value is {width} bytes wide"
        ))),
    }
}

struct Scatter<'a, T: Lane> {
    target: &'a mut [T],
    source: Operand<'a, T>,
    sel: Sel<'a>,
}

impl<T: Lane> SimdTask for Scatter<'_, T> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { target, source, sel } = self;
        match sel {
            Sel::All(rows) => {
                let target = target
                    .get_mut(..rows)
                    .ok_or_else(|| KernelError::invalid("a merge past the batch"))?;
                match source {
                    Operand::Scalar(value) => target.fill(value.as_array()[0]),
                    Operand::Dense(values) => target.copy_from_slice(
                        values
                            .get(..rows)
                            .ok_or_else(|| KernelError::invalid("a merge past the operand"))?,
                    ),
                }
            }
            Sel::Rows(selected) => {
                for chunk in selected.chunks(LANES) {
                    let (rows, enable) = lanes(chunk);
                    scatter_lanes(source.gather(rows, enable), target, rows, enable);
                }
            }
        }
        Ok(())
    }
}

/// [`scatter`] of values wider than a vector lane, row by row.
fn wide<T: Value>(out: &mut Vector, source: &Vector, sel: Sel) -> KernelResult<()> {
    let rows = out.rows();
    let values = source.values::<T>()?;
    let is_scalar = source.is_scalar();
    let target = out.dense::<T>(rows)?;
    sel.try_for_each(|row| {
        let value = if is_scalar {
            values.first()
        } else {
            values.get(row)
        };
        match (value, target.get_mut(row)) {
            (Some(&value), Some(slot)) => {
                *slot = value;
                Ok(())
            }
            _ => Err(KernelError::invalid(format!("row {row} outside the batch"))),
        }
    })
}

/// Writes `null` at the rows of `sel` where `out`, a dense FLOAT or DOUBLE
/// vector, holds a value that is not finite.
pub fn nullify_infinite<T: FloatLane>(
    tier: Tier,
    out: &mut Vector,
    sel: Sel,
    null: T,
) -> KernelResult<()> {
    let rows = out.rows();
    let values = out.dense::<T>(rows)?;
    dispatch(tier, Nullify { values, sel, null })
}

/// A FLOAT or a DOUBLE lane.
pub trait FloatLane: Lane {
    /// Each lane of `x`, or `null` where it is not finite.
    fn finite_or(x: V<Self>, null: Self) -> V<Self>;
}

impl FloatLane for f32 {
    #[inline(always)]
    fn finite_or(x: V<f32>, null: f32) -> V<f32> {
        x.is_finite().select(x, splat(null))
    }
}

impl FloatLane for f64 {
    #[inline(always)]
    fn finite_or(x: V<f64>, null: f64) -> V<f64> {
        x.is_finite().select(x, splat(null))
    }
}

struct Nullify<'a, T> {
    values: &'a mut [T],
    sel: Sel<'a>,
    null: T,
}

impl<T: FloatLane> SimdTask for Nullify<'_, T> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { values, sel, null } = self;
        let nullify = |x: V<T>| T::finite_or(x, null);
        match sel {
            Sel::All(rows) => {
                let values = values
                    .get_mut(..rows)
                    .ok_or_else(|| KernelError::invalid("a merge past the batch"))?;
                let (chunks, tail) = values.as_chunks_mut::<LANES>();
                for chunk in chunks {
                    *chunk = nullify(V::from_array(*chunk)).to_array();
                }
                nullify(V::load_or_default(tail)).store_select(tail, Mask::splat(true));
            }
            Sel::Rows(selected) => {
                for chunk in selected.chunks(LANES) {
                    let (rows, enable) = lanes(chunk);
                    scatter_lanes(nullify(gather(values, rows, enable)), values, rows, enable);
                }
            }
        }
        Ok(())
    }
}

/// Writes `constant`, `width` bytes, at the rows of `sel` of the dense
/// vector `out`.
pub fn fill(
    tier: Tier,
    out: &mut Vector,
    width: usize,
    constant: &[u8],
    sel: Sel,
) -> KernelResult<()> {
    fn typed<T: Lane>(tier: Tier, out: &mut Vector, constant: T, sel: Sel) -> KernelResult<()> {
        let rows = out.rows();
        let target = out.dense::<T>(rows)?;
        dispatch(
            tier,
            Scatter {
                target,
                source: Operand::Scalar(splat(constant)),
                sel,
            },
        )
    }
    let bytes = |n: usize| -> KernelResult<&[u8]> {
        constant
            .get(..n)
            .filter(|_| constant.len() == width)
            .ok_or_else(|| {
                KernelError::invalid(format!(
                    "a constant of {} bytes for {width}",
                    constant.len()
                ))
            })
    };
    match width {
        1 => typed(
            tier,
            out,
            u8::from_le_bytes(bytes(1)?.try_into().unwrap_or_default()),
            sel,
        ),
        2 => typed(
            tier,
            out,
            u16::from_le_bytes(bytes(2)?.try_into().unwrap_or_default()),
            sel,
        ),
        4 => typed(
            tier,
            out,
            u32::from_le_bytes(bytes(4)?.try_into().unwrap_or_default()),
            sel,
        ),
        8 => typed(
            tier,
            out,
            u64::from_le_bytes(bytes(8)?.try_into().unwrap_or_default()),
            sel,
        ),
        _ => {
            let target = out.dense_bytes(out.rows())?;
            sel.try_for_each(|row| {
                let at = row * width;
                let slot = target
                    .get_mut(at..at + width)
                    .ok_or_else(|| KernelError::invalid(format!("row {row} outside the batch")))?;
                slot.copy_from_slice(constant);
                Ok(())
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::ops::blocks::Cell;
    use crate::kernel::expr::registry::GuardFn;
    use crate::kernel::expr::vector::OwnedVector;
    use crate::kernel::expr::view::View;
    use crate::kernel::simd::Isa;

    /// The rows `guard` keeps of `values`, in vectors of every form: dense
    /// under the whole batch and under a selection, and one value for all.
    fn check<T: Value + PartialEq>(guard: GuardFn, values: &[T], is_present: impl Fn(&T) -> bool) {
        for rows in [3 * LANES + 5, WORD, 3 * WORD + 29] {
            check_rows(rows, guard, values, &is_present);
        }
    }

    fn check_rows<T: Value + PartialEq>(
        rows: usize,
        guard: GuardFn,
        values: &[T],
        is_present: impl Fn(&T) -> bool,
    ) {
        let tas = TestAllocatorState::new();
        let tier = Tier::detect();
        let mut vector = OwnedVector::new(size_of::<T>(), tas.allocator());
        for (slot, value) in vector
            .dense::<T>(rows)
            .unwrap()
            .iter_mut()
            .zip(values.iter().cycle())
        {
            *slot = *value;
        }
        let odd: Vec<u32> = (0..rows as u32).filter(|row| row % 2 == 1).collect();
        for sel in [Sel::All(rows), Sel::Rows(&odd), Sel::Rows(&[])] {
            let mut kept = AcVec::new_in(tas.allocator());
            guard(tier, &vector, sel, &mut kept).unwrap();
            let expected: Vec<u32> = (0..sel.len())
                .map(|index| sel.row(index) as u32)
                .filter(|&row| is_present(&values[row as usize % values.len()]))
                .collect();
            assert_eq!(kept.as_slice(), expected);
        }
        for value in values {
            vector.set_scalar(*value).unwrap();
            let mut kept = AcVec::new_in(tas.allocator());
            guard(tier, &vector, Sel::Rows(&odd), &mut kept).unwrap();
            let expected: &[u32] = if is_present(value) { &odd } else { &[] };
            assert_eq!(kept.as_slice(), expected);
        }
    }

    #[test]
    fn keep_present_drops_the_null_of_every_width() {
        const HIGH: u64 = 1 << 63;
        macro_rules! of {
            ($tag:ident) => {
                keep_present::<{ tag::$tag as i32 }>
            };
        }
        check(of!(DECIMAL8), &[i8::MIN, -1, 0, 1, i8::MAX], |&v| {
            v != i8::MIN
        });
        check(of!(DECIMAL16), &[0, i16::MIN, i16::MIN + 1], |&v| {
            v != i16::MIN
        });
        check(of!(INT), &[i32::MIN, i32::MIN + 1, 0], |&v| v != i32::MIN);
        check(of!(DECIMAL32), &[5, i32::MIN, 0, i32::MAX], |&v| {
            v != i32::MIN
        });
        check(of!(LONG), &[i64::MIN, 0, i64::MAX], |&v| v != i64::MIN);
        check(of!(DECIMAL64), &[i64::MIN + 1, i64::MIN], |&v| {
            v != i64::MIN
        });
        // a value that shares a word with NULL is none
        check(
            of!(DECIMAL128),
            &[[HIGH, 0], [HIGH, 1], [0, 0], [0, HIGH]],
            |&v| v != [HIGH, 0],
        );
        check(
            of!(DECIMAL256),
            &[
                [HIGH, 0, 0, 0],
                [HIGH, 0, 0, 1],
                [0; 4],
                [0, HIGH, 0, 0],
                [HIGH, 1, 0, 0],
            ],
            |&v| v != [HIGH, 0, 0, 0],
        );
        check(
            of!(LONG256),
            &[
                [HIGH; 4],
                [HIGH, HIGH, HIGH, 0],
                [0; 4],
                [0, HIGH, HIGH, HIGH],
            ],
            |&v| v != [HIGH; 4],
        );
        check(of!(UUID), &[[HIGH, HIGH], [HIGH, 0], [0, HIGH]], |&v| {
            v != [HIGH, HIGH]
        });
        // the start of an interval alone tells
        check(
            of!(INTERVAL),
            &[[HIGH, 5], [HIGH, HIGH], [0, HIGH], [5, 0]],
            |&v| v[0] != HIGH,
        );
        check(of!(IPV4), &[0, 1, -1, i32::MIN], |&v| v != 0);
        check(of!(GEOBYTE), &[-1i8, 0, i8::MAX], |&v| v != -1);
        check(of!(GEOLONG), &[-1i64, 0, i64::MAX], |&v| v != -1);
        // COALESCE and the roundings read an infinite DOUBLE as absent too
        check(
            of!(DOUBLE),
            &[f64::NAN, 0.0, f64::INFINITY, -1.5, f64::NEG_INFINITY],
            |v| v.is_finite(),
        );
        // an empty text is no NULL
        let empty = View::text::<crate::kernel::expr::view::Utf16>(&[], true).unwrap();
        check(of!(STRING), &[View::NULL, empty], |v| !v.is_null());
    }

    #[test]
    fn split_appends_the_rows_of_both_routes() {
        let tas = TestAllocatorState::new();
        let rows = 5 * WORD + 11;
        // Java reads any other byte than 1 as false
        let holds_at = |row: usize| row % 3 == 1 || (WORD..2 * WORD).contains(&row);
        let mut vector = OwnedVector::new(1, tas.allocator());
        for (row, slot) in vector.dense::<u8>(rows).unwrap().iter_mut().enumerate() {
            *slot = if holds_at(row) { 1 } else { row as u8 & 2 };
        }
        // a row past the values reads zero
        let some: Vec<u32> = (0..rows as u32)
            .filter(|row| row % 7 < 5)
            .chain([rows as u32, u32::MAX])
            .collect();
        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            for sel in [Sel::All(rows), Sel::Rows(&some), Sel::Rows(&some[..9])] {
                let (mut hit, mut miss) = (
                    AcVec::new_in(tas.allocator()),
                    AcVec::new_in(tas.allocator()),
                );
                hit.push(5).unwrap();
                split::<u8, _>(tier, &vector, sel, holds, &mut hit, Some(&mut miss)).unwrap();
                let selected = (0..sel.len()).map(|index| sel.row(index));
                let (kept, dropped): (Vec<usize>, Vec<usize>) =
                    selected.partition(|&row| row < rows && holds_at(row));
                assert_eq!(hit[0], 5);
                assert!(hit[1..].iter().map(|&row| row as usize).eq(kept));
                assert!(miss.iter().map(|&row| row as usize).eq(dropped));
            }
        }
    }

    #[test]
    fn keep_present_needs_a_type_with_a_null() {
        let tas = TestAllocatorState::new();
        let mut vector = OwnedVector::new(1, tas.allocator());
        vector.set_scalar(0u8).unwrap();
        let mut kept = AcVec::new_in(tas.allocator());
        let guard = keep_present::<{ tag::UNDEFINED as i32 }>;
        assert!(guard(Tier::detect(), &vector, Sel::All(1), &mut kept).is_err());
    }

    #[test]
    fn split_present_and_keep_null_long_match_scalar_across_tiers_and_sizes() {
        let tas = TestAllocatorState::new();
        let sizes = [
            0, 1, 7, 8, 15, 16, 31, 32, 63, 64, 65, 127, 128, 129, 255, 256, 257, 512, 513,
        ];

        fn verify_type<T: Cell>(
            tas: &TestAllocatorState,
            ty: SqlType,
            pattern: &[T],
            is_present: impl Fn(&T) -> bool,
            sizes: &[usize],
        ) {
            for &rows in sizes {
                let mut vec = OwnedVector::new(size_of::<T>(), tas.allocator());
                for (i, slot) in vec.dense::<T>(rows).unwrap().iter_mut().enumerate() {
                    *slot = pattern[(i + (i / 64)) % pattern.len()];
                }
                let sparse: Vec<u32> = (0..rows as u32).filter(|r| r % 3 != 1).collect();
                for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                    for sel in [Sel::All(rows), Sel::Rows(&sparse)] {
                        let mut hit = AcVec::new_in(tas.allocator());
                        let mut miss = AcVec::new_in(tas.allocator());
                        split_present(tier, &vec, ty, sel, &mut hit, Some(&mut miss)).unwrap();
                        let (exp_hit, exp_miss): (Vec<u32>, Vec<u32>) = (0..sel.len())
                            .map(|idx| sel.row(idx) as u32)
                            .partition(|&r| {
                                let i = r as usize;
                                is_present(&pattern[(i + (i / 64)) % pattern.len()])
                            });
                        assert_eq!(
                            hit.as_slice(),
                            exp_hit,
                            "{}: ty={ty} rows={rows}",
                            tier.isa().name()
                        );
                        assert_eq!(
                            miss.as_slice(),
                            exp_miss,
                            "{}: ty={ty} rows={rows}",
                            tier.isa().name()
                        );
                        let mut hit_only = AcVec::new_in(tas.allocator());
                        split_present(tier, &vec, ty, sel, &mut hit_only, None).unwrap();
                        assert_eq!(
                            hit_only.as_slice(),
                            exp_hit,
                            "{}: miss=None ty={ty} rows={rows}",
                            tier.isa().name()
                        );
                    }
                }
            }
            // Scalar vectors: present and null scalars with both `Some(miss)` and `None`
            let sample_sparse = [0u32, 2, 5, 19, 63, 64, 70];
            for value in pattern {
                let mut svec = OwnedVector::new(size_of::<T>(), tas.allocator());
                svec.set_scalar(*value).unwrap();
                for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                    for sel in [Sel::All(73), Sel::Rows(&sample_sparse)] {
                        let all_rows: Vec<u32> =
                            (0..sel.len()).map(|idx| sel.row(idx) as u32).collect();
                        let mut hit = AcVec::new_in(tas.allocator());
                        let mut miss = AcVec::new_in(tas.allocator());
                        split_present(tier, &svec, ty, sel, &mut hit, Some(&mut miss)).unwrap();
                        if is_present(value) {
                            assert_eq!(hit.as_slice(), all_rows);
                            assert!(miss.is_empty());
                        } else {
                            assert!(hit.is_empty());
                            assert_eq!(miss.as_slice(), all_rows);
                        }
                        let mut hit_only = AcVec::new_in(tas.allocator());
                        split_present(tier, &svec, ty, sel, &mut hit_only, None).unwrap();
                        if is_present(value) {
                            assert_eq!(hit_only.as_slice(), all_rows);
                        } else {
                            assert!(hit_only.is_empty());
                        }
                    }
                }
            }
        }

        verify_type(
            &tas,
            SqlType::FLOAT,
            &[
                f32::NAN,
                -f32::NAN,
                f32::INFINITY,
                f32::NEG_INFINITY,
                -0.0,
                0.0,
                1.5,
                f32::MIN_POSITIVE,
            ],
            |v| v.is_finite(),
            &sizes,
        );
        verify_type(
            &tas,
            SqlType::DOUBLE,
            &[
                f64::NAN,
                -f64::NAN,
                f64::INFINITY,
                f64::NEG_INFINITY,
                -0.0,
                0.0,
                -42.5,
                f64::MAX,
            ],
            |v| v.is_finite(),
            &sizes,
        );
        verify_type(
            &tas,
            SqlType::of(tag::DECIMAL8 as i32),
            &[i8::MIN, i8::MIN + 1, -1, 0, i8::MAX],
            |&v| v != i8::MIN,
            &sizes,
        );
        verify_type(
            &tas,
            SqlType::of(tag::GEOBYTE as i32),
            &[-1i8, 0, 1, i8::MIN, i8::MAX],
            |&v| v != -1,
            &sizes,
        );
        verify_type(
            &tas,
            SqlType::CHAR,
            &[0u16, 1, b'a' as u16, u16::MAX],
            |&v| v != 0,
            &sizes,
        );
        verify_type(
            &tas,
            SqlType::of(tag::DECIMAL16 as i32),
            &[i16::MIN, i16::MIN + 1, 0, i16::MAX],
            |&v| v != i16::MIN,
            &sizes,
        );
        verify_type(
            &tas,
            SqlType::INT,
            &[i32::MIN, i32::MIN + 1, 0, -1, i32::MAX],
            |&v| v != i32::MIN,
            &sizes,
        );
        verify_type(
            &tas,
            SqlType::SYMBOL,
            &[i32::MIN, 0, 1, 2, i32::MAX],
            |&v| v != i32::MIN,
            &sizes,
        );
        verify_type(
            &tas,
            SqlType::IPV4,
            &[0i32, 1, -1, i32::MIN, i32::MAX],
            |&v| v != 0,
            &sizes,
        );
        verify_type(
            &tas,
            SqlType::LONG,
            &[i64::MIN, i64::MIN + 1, 0, -1, i64::MAX],
            |&v| v != i64::MIN,
            &sizes,
        );
        verify_type(
            &tas,
            SqlType::of(tag::GEOLONG as i32),
            &[-1i64, 0, 1, i64::MIN, i64::MAX],
            |&v| v != -1,
            &sizes,
        );

        // Verify keep_null_long across sizes, dense + sparse selections, scalar vectors, and tiers
        let long_pat = [nulls::LONG, 0, 1, nulls::LONG + 1, i64::MAX, nulls::LONG];
        for &rows in &sizes {
            let mut vec = OwnedVector::new(8, tas.allocator());
            for (i, slot) in vec.dense::<i64>(rows).unwrap().iter_mut().enumerate() {
                *slot = long_pat[i % long_pat.len()];
            }
            let sparse: Vec<u32> = (0..rows as u32).filter(|r| r % 4 != 2).collect();
            for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                for sel in [Sel::All(rows), Sel::Rows(&sparse)] {
                    let mut kept = AcVec::new_in(tas.allocator());
                    keep_null_long(tier, &vec, sel, &mut kept).unwrap();
                    let exp: Vec<u32> = (0..sel.len())
                        .map(|idx| sel.row(idx) as u32)
                        .filter(|&r| long_pat[r as usize % long_pat.len()] == nulls::LONG)
                        .collect();
                    assert_eq!(
                        kept.as_slice(),
                        exp,
                        "{}: keep_null_long rows={rows}",
                        tier.isa().name()
                    );
                }
            }
        }
        let sample_sparse = [1u32, 3, 63, 64, 65];
        for &val in &[nulls::LONG, 0i64, 42i64] {
            let mut svec = OwnedVector::new(8, tas.allocator());
            svec.set_scalar(val).unwrap();
            for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                for sel in [Sel::All(70), Sel::Rows(&sample_sparse)] {
                    let mut kept = AcVec::new_in(tas.allocator());
                    keep_null_long(tier, &svec, sel, &mut kept).unwrap();
                    let expected: Vec<u32> = if val == nulls::LONG {
                        (0..sel.len()).map(|idx| sel.row(idx) as u32).collect()
                    } else {
                        vec![]
                    };
                    assert_eq!(
                        kept.as_slice(),
                        expected,
                        "{}: keep_null_long scalar={val}",
                        tier.isa().name()
                    );
                }
            }
        }
    }
}
