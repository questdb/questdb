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

//! The searches in a text: STARTS_WITH, POSITION and STRPOS.
//!
//! A position counts characters from 1, UTF-16 units in a STRING, and is 0
//! where the text does not hold the other.
//!
//! Java reads a VARCHAR as a STRING to search it for a STRING, as in
//! `strpos(v, 'a')`. For a constant, these kernels search the VARCHAR itself.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::Fault;
use crate::kernel::expr::input::{
    fail_column_errors, load_pattern_matches_cached, load_substring_matches_cached, ColumnDesc,
    DictBitCache, PatternHead, TextPred,
};
use crate::kernel::expr::ops::kernels::{boolean, splat, ALL_LANES, LANES};
use crate::kernel::expr::ops::pattern::search::{Needle, SearchEncoding};
use crate::kernel::expr::ops::text::find::find;
use crate::kernel::expr::ops::text::kernels::{
    heads, is_ascii, is_null, lengths, longer_than, map1_simd, map2_simd, settle, ViewMap1,
    ViewMap2, Views,
};
use crate::kernel::expr::ops::text::units::Units;
use crate::kernel::expr::ops::text::utf::{
    count_chars, equal_bytes, is_utf8_on, is_utf8_with, utf16_len,
};
use crate::kernel::expr::ops::text::{is_null_constant, text_arg};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::prepared::{
    PrepareFn, Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx,
};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{
    declared_type, Args, Conversion, Cx, Kernel, KernelFn, Op, Scope,
};
use crate::kernel::expr::rows::keep_present;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::{PerRow, Sel, Vector};
use crate::kernel::expr::view::{Utf16, Utf8, View, LEN_MASK};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};
use std::marker::PhantomData;
use std::mem::size_of;
use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::Mask;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let is_prefix = match raw.name {
        "STARTS_WITH" if raw.ty.tag() == tag::BOOLEAN => true,
        "POSITION" | "STRPOS" if raw.ty.tag() == tag::INT => false,
        _ => return Ok(None),
    };
    if raw.args.len() != 2 {
        return Ok(None);
    }
    let is_varchar = declared_type(raw, 0)?.tag() == tag::VARCHAR;
    if is_null_constant(raw, cx, 1)? && (is_varchar || !is_prefix) {
        let mut value = [0; 32];
        if !is_prefix {
            value[..4].copy_from_slice(&nulls::INT.to_le_bytes());
        }
        return Ok(Some(cx.fixed(value)?));
    }
    let is_as_string =
        !is_varchar && cx.arg_type(raw, 0)? == SqlType::VARCHAR && is_utf8_constant(raw, cx, 1)?;
    let encoding = if is_varchar || is_as_string {
        SqlType::VARCHAR
    } else {
        SqlType::STRING
    };
    if !is_prefix && cx.arg_type(raw, 1)?.tag() == tag::SHORT {
        let short_encoding = if is_varchar {
            SqlType::VARCHAR
        } else {
            SqlType::STRING
        };
        if !text_arg(raw, cx, 0, short_encoding, conversions)? {
            return Ok(None);
        }
        let run: KernelFn = if is_varchar {
            position_short::<Utf8>
        } else {
            position_short::<Utf16>
        };
        return Ok(Some(Op::Guarded {
            kernel: Kernel::new(run, false),
            first: 0,
            guard: keep_present::<{ SqlType::STRING.code() }>,
        }));
    }
    // a CHAR reads as the text of it, and 0 as NULL, as Java searches for one
    if !text_arg(raw, cx, 0, encoding, conversions)?
        || !text_arg(raw, cx, 1, encoding, conversions)?
    {
        return Ok(None);
    }
    Ok(Some(if is_prefix {
        if cx.arg(raw, 1)?.scope < Scope::Row && !cx.arg(raw, 1)?.can_fail {
            let prepare: PrepareFn = match (is_varchar, is_as_string) {
                (true, _) => prepare_starts_with::<Utf8, false>,
                (_, true) => prepare_starts_with::<Utf8, true>,
                _ => prepare_starts_with::<Utf16, false>,
            };
            Op::Prepared(Preparer::new(prepare, SetupArgs::at(1)).on_column(0))
        } else {
            let run: KernelFn = match (is_varchar, is_as_string) {
                (true, _) => starts_with::<Utf8, false>,
                (_, true) => starts_with::<Utf8, true>,
                _ => starts_with::<Utf16, false>,
            };
            Op::Kernel(Kernel::new(run, false))
        }
    } else {
        let run: KernelFn = match (is_varchar, is_as_string) {
            (true, _) => position::<Utf8, false>,
            (_, true) => position::<Utf8, true>,
            _ => position::<Utf16, false>,
        };
        Op::Guarded {
            kernel: Kernel::new(run, false),
            // Java searches a text that is not NULL for the other
            first: 0,
            guard: keep_present::<{ SqlType::STRING.code() }>,
        }
    }))
}

/// Whether argument `index` is a constant text, not NULL, that is the same in
/// UTF-8: one without half of a surrogate pair.
fn is_utf8_constant(raw: &RawInstr, cx: &Context, index: usize) -> KernelResult<bool> {
    let Some(value) = cx.constant(raw, index)? else {
        return Ok(false);
    };
    if is_null_constant(raw, cx, index)? {
        return Ok(false);
    }
    let ty = cx.arg_type(raw, index)?;
    let is_text = |bytes: &[u8]| {
        let units = bytes.as_chunks().0.iter();
        char::decode_utf16(units.map(|&unit| u16::from_le_bytes(unit))).all(|c| c.is_ok())
    };
    Ok(match ty.tag() {
        // SAFETY: the constant points into the pool of the program that
        // resolves the call.
        tag::STRING => is_text(unsafe { View::of_value_bytes(&value).bytes(ty) }),
        tag::CHAR => is_text(&value[..2]),
        _ => false,
    })
}

/// Whether `text` is one to Java, which reads a VARCHAR that is no UTF-8 as a
/// NULL STRING, using an already-dispatched SIMD tier token.
///
/// # Safety
/// `text` is a VARCHAR that is not NULL, of a selected row.
#[inline(always)]
unsafe fn is_string_on<S: Isa>(simd: S, text: View) -> bool {
    // SAFETY: forwarded to the caller.
    text.is_ascii() || is_utf8_on(simd, unsafe { text.units::<Utf8>() })
}

/// Prepared `STARTS_WITH(text, constant_or_bind)` kernel with direct-column prefix matching.
struct StartsWithConst<E: Units, const AS_STRING: bool> {
    /// `None` when the prefix argument is NULL (no row matches).
    prefix: Option<AcVec<E::Unit>>,
    /// Precomputed header/prefix filter for direct column scans (up to 6 bytes for VARCHAR, 4 for STRING).
    column_head: PatternHead,
    /// Precomputed 4-byte view-head filter for `run()` over computed vectors.
    view_prefix: u64,
    view_mask: u64,
}

fn prepare_starts_with<
    E: Units + crate::kernel::expr::input::PatternEncoding,
    const AS_STRING: bool,
>(
    cx: &SetupCx,
    args: &Args,
) -> Result<Prepared, Fault> {
    let view = args.get(1)?.first::<View>()?;
    let (prefix, column_head, view_prefix, view_mask) = if view.is_null() {
        (None, PatternHead::new(0, 0, 0, true, 0, 0), 0u64, 0u64)
    } else {
        // SAFETY: the preparation evaluated arg 1 in encoding `E`.
        let units = unsafe { view.units::<E>() };
        let mut owned = AcVec::with_capacity_in(units.len(), cx.allocator.clone())?;
        owned.extend(units.iter().copied())?;
        let bytes = E::bytes(&owned);
        let max_prefix = if E::TYPE.tag() == tag::VARCHAR { 6 } else { 4 };
        let prefix_bytes = bytes.len().min(max_prefix);
        let mut raw_prefix = [0u8; 8];
        for (dst, &byte) in raw_prefix.iter_mut().zip(bytes).take(prefix_bytes) {
            *dst = byte;
        }
        let prefix_word = u64::from_le_bytes(raw_prefix);
        let is_decided = bytes.len() <= max_prefix;
        let column_head = PatternHead::new(
            owned.len(),
            LEN_MASK as usize,
            prefix_bytes,
            is_decided,
            prefix_word,
            0,
        );
        let view_bytes = bytes.len().min(4);
        let view_mask = ((1u64 << (8 * view_bytes)) - 1) << 32;
        let view_prefix = (prefix_word << 32) & view_mask;
        (Some(owned), column_head, view_prefix, view_mask)
    };
    Ok(Prepared::new(
        StartsWithConst::<E, AS_STRING> { prefix, column_head, view_prefix, view_mask },
        cx.allocator,
    )?)
}

impl<E: Units + crate::kernel::expr::input::PatternEncoding, const AS_STRING: bool> PreparedKernel
    for StartsWithConst<E, AS_STRING>
{
    type Scratch = DictBitCache;

    fn scratch(&self, allocator: &QdbAllocator) -> KernelResult<DictBitCache> {
        Ok(DictBitCache::new(allocator.clone()))
    }

    fn open(
        &self,
        scratch: &mut DictBitCache,
        _services: &crate::kernel::expr::services::Services,
    ) -> KernelResult<()> {
        scratch.clear();
        Ok(())
    }

    fn renew(&self, scratch: &mut DictBitCache, excess: &mut crate::kernel::lists::Excess) -> bool {
        scratch.renew(excess)
    }

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        _: &mut DictBitCache,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let Some(prefix) = &self.prefix else {
            return out.set_scalar(0u8);
        };
        struct StartsWithConstMap<'a, E: Units, const AS_STRING: bool> {
            prefix_len: usize,
            prefix_bytes: &'a [u8],
            view_prefix: u64,
            view_mask: u64,
            is_short: bool,
            encoding: PhantomData<E>,
        }

        impl<E: Units, const AS_STRING: bool> Clone for StartsWithConstMap<'_, E, AS_STRING> {
            fn clone(&self) -> Self {
                *self
            }
        }

        impl<E: Units, const AS_STRING: bool> Copy for StartsWithConstMap<'_, E, AS_STRING> {}

        impl<E: Units, const AS_STRING: bool> ViewMap1<u8> for StartsWithConstMap<'_, E, AS_STRING> {
            #[inline(always)]
            fn apply<S: Isa>(
                self,
                simd: S,
                views: &Views,
            ) -> crate::kernel::expr::ops::kernels::V<u8> {
                let h = heads(views);
                let found = !is_null(h)
                    & lengths(h).simd_ge(splat(self.prefix_len as u64))
                    & (h & splat(self.view_mask)).simd_eq(splat(self.view_prefix));
                let bits = found.to_bitmask();
                if bits == 0 {
                    return splat(0u8);
                }
                let ascii = is_ascii(h).to_bitmask();
                let open = if !self.is_short {
                    bits
                } else if AS_STRING {
                    bits & !ascii
                } else {
                    0
                };
                let bits = settle(
                    bits,
                    open,
                    #[inline(always)]
                    |lane| {
                        // SAFETY: `map1_simd` hands over selected rows in encoding `E`.
                        let text = unsafe { views[lane].units::<E>() };
                        let ok = self.is_short
                            || text
                                .get(..self.prefix_len)
                                .is_some_and(|head| equal_bytes(E::bytes(head), self.prefix_bytes));
                        if !ok {
                            return false;
                        }
                        if AS_STRING && ascii >> lane & 1 == 0 {
                            is_utf8_on(simd, E::bytes(text))
                        } else {
                            true
                        }
                    },
                );
                boolean(Mask::<i64, _>::from_bitmask(bits & ALL_LANES))
            }
        }

        map1_simd(
            cx,
            args.get(0)?,
            out,
            StartsWithConstMap::<E, AS_STRING> {
                prefix_len: prefix.len(),
                prefix_bytes: E::bytes(prefix),
                view_prefix: self.view_prefix,
                view_mask: self.view_mask,
                is_short: prefix.len() <= E::PREFIX_UNITS,
                encoding: PhantomData,
            },
        )
    }

    unsafe fn run_on(
        &self,
        desc: &ColumnDesc,
        column: u32,
        cx: &mut Cx,
        cache: &mut DictBitCache,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let Some(prefix) = &self.prefix else {
            out.set_scalar(0u8)?;
            // SAFETY: forwarded to the caller.
            return unsafe { fail_column_errors(desc, column, cx) };
        };
        let tier = cx.tier;
        let prefix_len = prefix.len();
        let prefix_bytes = E::bytes(prefix);
        // SAFETY: forwarded to the caller.
        unsafe {
            load_pattern_matches_cached::<E, AS_STRING>(
                desc,
                column,
                cx,
                self.column_head,
                #[inline(always)]
                |text: &[E::Unit], _| {
                    text.get(..prefix_len)
                        .is_some_and(|head| equal_bytes(E::bytes(head), prefix_bytes))
                },
                #[inline(always)]
                |text| is_utf8_with(tier, E::bytes(text)),
                Some(cache),
                out,
            )
        }
    }
}

/// `Chars.startsWith` and `Utf8s.startsWith`; NULL starts with nothing, and
/// nothing with NULL. With `AS_STRING`, reads a VARCHAR as a STRING.
fn starts_with<E: Units, const AS_STRING: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    struct StartsWithMap<E, const AS_STRING: bool>(PhantomData<E>);

    impl<E, const AS_STRING: bool> Clone for StartsWithMap<E, AS_STRING> {
        fn clone(&self) -> Self {
            *self
        }
    }

    impl<E, const AS_STRING: bool> Copy for StartsWithMap<E, AS_STRING> {}

    impl<E: Units, const AS_STRING: bool> ViewMap2<View, View, u8> for StartsWithMap<E, AS_STRING> {
        #[inline(always)]
        fn apply<S: Isa>(
            self,
            simd: S,
            a: &Views,
            b: &Views,
        ) -> crate::kernel::expr::ops::kernels::V<u8> {
            let mut lanes = starting_lanes::<E>(a, b);
            if AS_STRING {
                lanes = settle(
                    lanes,
                    lanes,
                    #[inline(always)]
                    // SAFETY: the texts of these lanes are not NULL, and the
                    // loop hands over the views of selected rows.
                    |lane| unsafe { is_string_on(simd, a[lane]) },
                );
            }
            boolean(Mask::<i8, LANES>::from_bitmask(lanes))
        }
    }

    map2_simd(
        cx,
        args.get(0)?,
        args.get(1)?,
        out,
        StartsWithMap::<E, AS_STRING>(PhantomData),
    )
}

/// The lanes whose text in `a` starts with that in `b`.
#[inline(always)]
fn starting_lanes<E: Units>(a: &Views, b: &Views) -> u64 {
    let (x, y) = (heads(a), heads(b));
    let is_present = !(is_null(x) | is_null(y));
    // the bits of the prefix that the text in b has
    let prefix_bits =
        lengths(y).simd_min(splat(E::PREFIX_UNITS as u64)) * splat(8 * size_of::<E::Unit>() as u64);
    let mask = splat(u64::MAX >> 1) >> (splat(63) - prefix_bits) & splat(u32::MAX as u64);
    let is_same = ((x ^ y) >> splat(32) & mask).simd_eq(splat(0));
    let starts = is_present & is_same & lengths(x).simd_ge(lengths(y));
    let open = starts & longer_than(y, E::PREFIX_UNITS);
    settle(
        starts.to_bitmask(),
        open.to_bitmask(),
        #[inline(always)]
        |lane| {
            // SAFETY: the loop hands over the views of selected rows, in the
            // encoding the program converted the operands to.
            let (text, start) = unsafe { (a[lane].units::<E>(), b[lane].units::<E>()) };
            text.get(..start.len())
                .is_some_and(|text| equal_bytes(E::bytes(text), E::bytes(start)))
        },
    )
}

/// An encoding whose texts tell the position of a character.
trait Counted: Units {
    /// The position of the unit at `at`, from 1: with `AS_STRING`, in the units
    /// of the text as a STRING.
    fn position<const AS_STRING: bool>(text: &[Self::Unit], at: usize) -> usize;
}

impl Counted for Utf16 {
    #[inline(always)]
    fn position<const AS_STRING: bool>(_: &[[u8; 2]], at: usize) -> usize {
        at + 1
    }
}

impl Counted for Utf8 {
    /// `Utf8s.strpos`: the bytes up to this one that continue no character.
    #[inline(always)]
    fn position<const AS_STRING: bool>(text: &[u8], at: usize) -> usize {
        if AS_STRING {
            return utf16_len(text.get(..at).unwrap_or(text)) + 1;
        }
        count_chars(text.get(..=at).unwrap_or(text))
    }
}

#[cold]
#[inline(never)]
fn row_outside_batch(row: usize) -> KernelError {
    KernelError::invalid(format!("row {row} outside the batch"))
}

struct PositionTask<'a, E, const AS_STRING: bool> {
    texts: PerRow<'a, View>,
    needles: PerRow<'a, View>,
    sel: Sel<'a>,
    rows: usize,
    is_scalar: bool,
    out: &'a mut Vector,
    encoding: PhantomData<E>,
}

#[inline(always)]
fn eval_position_row<E: Counted, const AS_STRING: bool, S: Isa>(
    simd: S,
    texts: PerRow<'_, View>,
    needles: PerRow<'_, View>,
    row: usize,
) -> i32 {
    let text = texts.at(row);
    if text.is_null() {
        // its other operand is unread
        return nulls::INT;
    }
    let needle = needles.at(row);
    // SAFETY: `eval_position_row` runs only for selected rows, whose text is a VARCHAR here.
    if needle.is_null() || AS_STRING && !unsafe { is_string_on(simd, text) } {
        return nulls::INT;
    }
    if needle.is_empty() {
        return 1;
    }
    // SAFETY: `eval_position_row` runs only for selected rows, whose operands the program
    // converted to the encoding.
    let (text, needle) = unsafe { (text.units::<E>(), needle.units::<E>()) };
    find::<E>(text, needle).map_or(0, |at| E::position::<AS_STRING>(text, at) as i32)
}

impl<E: Counted, const AS_STRING: bool> SimdTask for PositionTask<'_, E, AS_STRING> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> KernelResult<()> {
        if self.is_scalar {
            let value = eval_position_row::<E, AS_STRING, _>(simd, self.texts, self.needles, 0);
            return self.out.set_scalar(value);
        }
        let values = self.out.dense::<i32>(self.rows)?;
        let (texts, needles) = (self.texts, self.needles);
        match self.sel {
            Sel::All(_) => {
                for (row, slot) in values.iter_mut().enumerate() {
                    *slot = eval_position_row::<E, AS_STRING, _>(simd, texts, needles, row);
                }
            }
            Sel::Rows(selected) => {
                for &row in selected {
                    let row = row as usize;
                    let slot = values.get_mut(row).ok_or_else(|| row_outside_batch(row))?;
                    *slot = eval_position_row::<E, AS_STRING, _>(simd, texts, needles, row);
                }
            }
        }
        Ok(())
    }
}

/// Returns `Some((is_utf8, as_string))` when `run` is a `POSITION`/`STRPOS` text-needle kernel.
pub(crate) fn is_position_kernel(run: KernelFn) -> Option<(bool, bool)> {
    if std::ptr::fn_addr_eq(run, position::<Utf8, false> as KernelFn) {
        Some((true, false))
    } else if std::ptr::fn_addr_eq(run, position::<Utf8, true> as KernelFn) {
        Some((true, true))
    } else if std::ptr::fn_addr_eq(run, position::<Utf16, false> as KernelFn) {
        Some((false, false))
    } else {
        None
    }
}

/// Prepared `STRPOS(col, const_or_bind) > 0` / `>= 1` kernel using the same SIMD contiguous
/// buffer scan as `LIKE '%needle%'`.
struct StrposPositive<E: SearchEncoding, const AS_STRING: bool> {
    needle: Option<Needle<E>>,
    is_empty_needle: bool,
}

pub(crate) fn prepare_strpos_positive<E: SearchEncoding + Units, const AS_STRING: bool>(
    cx: &SetupCx,
    args: &Args,
) -> Result<Prepared, Fault> {
    let view = args.get(1)?.first::<View>()?;
    let (needle, is_empty_needle) = if view.is_null() {
        (None, false)
    } else if view.is_empty() {
        (None, true)
    } else {
        // SAFETY: setup evaluated arg 1 in encoding `E`.
        let units = unsafe { view.units::<E>() };
        (Some(Needle::<E>::new::<false>(units, cx.allocator)?), false)
    };
    Ok(Prepared::new(
        StrposPositive::<E, AS_STRING> { needle, is_empty_needle },
        cx.allocator,
    )?)
}

struct NeedleContains<'a, E: SearchEncoding>(&'a Needle<E>);

impl<E: SearchEncoding> Clone for NeedleContains<'_, E> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<E: SearchEncoding> Copy for NeedleContains<'_, E> {}

impl<E: SearchEncoding> TextPred<E::Unit> for NeedleContains<'_, E> {
    #[inline(always)]
    fn test<S: Isa>(self, simd: S, text: &[E::Unit], _: bool) -> bool {
        self.0.find_with(simd, text, 0).is_some()
    }
}

impl<E: SearchEncoding + Units, const AS_STRING: bool> PreparedKernel
    for StrposPositive<E, AS_STRING>
{
    type Scratch = DictBitCache;

    fn reads_operands(&self) -> bool {
        self.needle.is_some() || self.is_empty_needle
    }

    fn scratch(&self, allocator: &QdbAllocator) -> KernelResult<DictBitCache> {
        Ok(DictBitCache::new(allocator.clone()))
    }

    fn open(
        &self,
        scratch: &mut DictBitCache,
        _services: &crate::kernel::expr::services::Services,
    ) -> KernelResult<()> {
        scratch.clear();
        Ok(())
    }

    fn renew(&self, scratch: &mut DictBitCache, excess: &mut crate::kernel::lists::Excess) -> bool {
        scratch.renew(excess)
    }

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        _: &mut DictBitCache,
        out: &mut Vector,
    ) -> KernelResult<()> {
        if self.needle.is_none() && !self.is_empty_needle {
            return out.set_scalar(0u8);
        }
        struct StrposPositiveTask<'a, E: SearchEncoding + Units, const AS_STRING: bool> {
            needle: Option<&'a Needle<E>>,
            views: PerRow<'a, View>,
            is_scalar: bool,
            rows: usize,
            sel: Sel<'a>,
            out: &'a mut Vector,
        }

        impl<E: SearchEncoding + Units, const AS_STRING: bool> SimdTask
            for StrposPositiveTask<'_, E, AS_STRING>
        {
            type Output = KernelResult<()>;

            #[inline(always)]
            fn run<S: Isa>(self, simd: S) -> KernelResult<()> {
                let Self { needle, views, is_scalar, rows, sel, out } = self;
                let test = #[inline(always)]
                |row: usize| -> u8 {
                    let text = views.at(row);
                    // SAFETY: selected row holds a valid view in encoding `E`.
                    if text.is_null() || (AS_STRING && !unsafe { is_string_on(simd, text) }) {
                        return 0;
                    }
                    let Some(needle) = needle else {
                        return 1;
                    };
                    // SAFETY: selected non-null view in encoding `E`.
                    let units = unsafe { text.units::<E>() };
                    needle.find_on(simd, units, 0).is_some() as u8
                };
                if is_scalar {
                    return out.set_scalar(test(0));
                }
                let dst = out.dense::<u8>(rows)?;
                sel.for_each(
                    #[inline(always)]
                    |row| dst[row] = test(row),
                );
                Ok(())
            }
        }

        let texts = args.get(0)?;
        let views = texts.per_row::<View>(cx.rows)?;
        dispatch(
            cx.tier,
            StrposPositiveTask::<E, AS_STRING> {
                needle: self.needle.as_ref(),
                views,
                is_scalar: texts.is_scalar(),
                rows: cx.rows,
                sel: cx.sel,
                out,
            },
        )
    }

    unsafe fn run_on(
        &self,
        desc: &ColumnDesc,
        column: u32,
        cx: &mut Cx,
        cache: &mut DictBitCache,
        out: &mut Vector,
    ) -> KernelResult<()> {
        if self.needle.is_none() && !self.is_empty_needle {
            out.set_scalar(0u8)?;
            // SAFETY: forwarded to the caller.
            return unsafe { fail_column_errors(desc, column, cx) };
        }
        let tier = cx.tier;
        let Some(needle) = &self.needle else {
            let head = PatternHead::new(0, LEN_MASK as usize, 0, true, 0, 0);
            // SAFETY: forwarded to the caller.
            return unsafe {
                load_pattern_matches_cached::<E, AS_STRING>(
                    desc,
                    column,
                    cx,
                    head,
                    #[inline(always)]
                    |_: &[E::Unit], _| true,
                    #[inline(always)]
                    |text: &[E::Unit]| is_utf8_with(tier, E::bytes(text)),
                    Some(cache),
                    out,
                )
            };
        };
        let head = PatternHead::new(needle.len(), LEN_MASK as usize, 0, false, 0, 0);
        // SAFETY: forwarded to the caller.
        unsafe {
            load_substring_matches_cached::<E, AS_STRING, true>(
                desc,
                column,
                cx,
                head,
                needle,
                NeedleContains(needle),
                #[inline(always)]
                |text: &[E::Unit]| is_utf8_with(tier, E::bytes(text)),
                Some(cache),
                out,
            )
        }
    }
}

/// `STRPOS(text, short_col)`: Java binds `strpos(S, A)` via `ShortFunction.getChar` -> `(char) short`.
fn position_short<E: Counted>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b) = (args.get(0)?, args.get(1)?);
    let (texts, shorts) = (a.per_row::<View>(cx.rows)?, b.per_row::<i16>(cx.rows)?);
    let eval_row = |row: usize| -> i32 {
        let text = texts.at(row);
        if text.is_null() {
            return nulls::INT;
        }
        let code = shorts.at(row) as u16;
        if code == 0 {
            return nulls::INT;
        }
        // SAFETY: selected row holds a valid view in encoding `E`.
        let units = unsafe { text.units::<E>() };
        if E::TYPE.tag() == tag::VARCHAR {
            let Some(ch) = char::from_u32(code as u32) else {
                return 0;
            };
            let mut buf = [0u8; 4];
            let encoded = ch.encode_utf8(&mut buf).as_bytes();
            let bytes = E::bytes(units);
            find::<Utf8>(bytes, encoded).map_or(0, |at| Utf8::position::<false>(bytes, at) as i32)
        } else {
            let utf16 = crate::kernel::expr::view::units_of::<Utf16>(E::bytes(units));
            let target = code.to_le_bytes();
            utf16
                .iter()
                .position(|&u| u == target)
                .map_or(0, |at| (at + 1) as i32)
        }
    };
    if a.is_scalar() && b.is_scalar() {
        return out.set_scalar(eval_row(0));
    }
    let values = out.dense::<i32>(cx.rows)?;
    match cx.sel {
        Sel::All(_) => {
            for (row, slot) in values.iter_mut().enumerate() {
                *slot = eval_row(row);
            }
        }
        Sel::Rows(selected) => {
            for &row in selected {
                let row = row as usize;
                let slot = values.get_mut(row).ok_or_else(|| row_outside_batch(row))?;
                *slot = eval_row(row);
            }
        }
    }
    Ok(())
}

/// `Chars.indexOf` and `Utf8s.strpos`: the position of the second text in the
/// first; that of an empty one is 1. With `AS_STRING`, reads a VARCHAR as a
/// STRING.
fn position<E: Counted, const AS_STRING: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    let (a, b) = (args.get(0)?, args.get(1)?);
    let (texts, needles) = (a.per_row::<View>(cx.rows)?, b.per_row::<View>(cx.rows)?);
    let is_scalar = a.is_scalar() && b.is_scalar();
    dispatch(
        cx.tier,
        PositionTask::<E, AS_STRING> {
            texts,
            needles,
            sel: cx.sel,
            rows: cx.rows,
            is_scalar,
            out,
            encoding: PhantomData,
        },
    )
}
