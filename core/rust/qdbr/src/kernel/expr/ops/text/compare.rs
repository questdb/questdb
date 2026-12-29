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

//! The equality and the order of two texts, and the
//! NULL test of a column.
//!
//! The heads of two views decide most rows, see
//! [`crate::kernel::expr::view`]: texts whose heads differ outside the ASCII
//! flag differ, and texts whose prefixes differ order as their prefixes do.
//! The kernels compare the heads of a vector of rows at once and read the
//! texts only of the lanes that stay open.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::Fault;
use crate::kernel::expr::input::{
    fail_column_errors, load_pattern_matches_cached, ColumnDesc, DictBitCache, PatternHead,
    TextPred,
};
use crate::kernel::expr::ops::kernels::{boolean, splat, LANES, V};
use crate::kernel::expr::ops::membership::{
    constant_varchar_equality, spelling_equality, text_equality,
};
use crate::kernel::expr::ops::pattern::search::{equals_folded, fold_of, SearchEncoding};
use crate::kernel::expr::ops::text::kernels::{
    binary_lengths, heads, is_ascii, is_null, keys, lengths, longer_than, map1, map2, settle, Views,
};
use crate::kernel::expr::ops::text::unicode::TO_LOWER;
use crate::kernel::expr::ops::text::units::Units;
use crate::kernel::expr::ops::text::utf::{
    compare_utf16, equal_ascii, equal_bytes, equal_encodings,
};
use crate::kernel::expr::ops::text::{
    constant_length, is_constant, is_null_constant, reads_as_text, text_arg,
};
use crate::kernel::expr::ops::{convert_arg, set_conversion, Family};
use crate::kernel::expr::prepared::{Prepared, PreparedKernel, SetupCx};
use crate::kernel::expr::program::{flags, Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op, Scope};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{Vector, MAX_WIDTH};
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View};
use crate::kernel::simd::Simd as Isa;
use std::cmp::Ordering;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::SimdUint;
use std::simd::Mask;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let is_equality = matches!(
        raw.name,
        "EQ_BINARY" | "EQ_STR" | "EQ_STR_CHAR" | "EQ_VARCHAR" | "EQ_VARCHAR_STR"
    );
    let is_order = matches!(
        raw.name,
        "LT_STR" | "LT_STR_VARCHAR" | "LT_VARCHAR" | "LT_VARCHAR_STR"
    );
    if !(is_equality || is_order) || raw.args.len() != 2 || raw.ty.tag() != tag::BOOLEAN {
        return Ok(None);
    }
    let is_negated = raw.flags & flags::NEGATED != 0;
    let kernel = |[run, negated]: [KernelFn; 2]| {
        let run = if is_negated { negated } else { run };
        Op::Kernel(Kernel::new(run, false))
    };
    if is_equality && raw.name != "EQ_BINARY" {
        for key in 0..2 {
            if let Some(op) = equal_to_shared(raw, cx, key, conversions)? {
                return Ok(Some(op));
            }
        }
    }
    if raw.name == "EQ_STR_CHAR" {
        if !text_arg(raw, cx, 0, SqlType::STRING, conversions)? {
            return Ok(None);
        }
        if constant_length(raw, cx, 0)?.is_some_and(|len| len != 1) {
            // no character equals the text: Java does not read it
            let mut value = [0; MAX_WIDTH];
            value[0] = is_negated as u8;
            return Ok(Some(cx.fixed(value)?));
        }
        convert_arg(raw, cx, 1, SqlType::CHAR, Mode::Implicit, conversions)?;
        return Ok(Some(kernel([equal_char::<false>, equal_char::<true>])));
    }
    if raw.name == "EQ_BINARY" {
        for (null, column) in [(0, 1), (1, 0)] {
            if cx.arg_type(raw, null)?.tag() == tag::NULL
                && matches!(cx.arg(raw, column)?.op, Op::Column { .. })
                && cx.arg_type(raw, column)? == SqlType::BINARY
            {
                return Ok(Some(kernel(if column == 0 {
                    [is_null_at::<0, false>, is_null_at::<0, true>]
                } else {
                    [is_null_at::<1, false>, is_null_at::<1, true>]
                })));
            }
        }
        for index in 0..2 {
            match cx.arg_type(raw, index)?.tag() {
                tag::BINARY => {}
                tag::NULL => {
                    convert_arg(raw, cx, index, SqlType::BINARY, Mode::Implicit, conversions)?
                }
                _ => return Ok(None),
            }
        }
        return Ok(Some(kernel([equal_binary::<false>, equal_binary::<true>])));
    }
    if raw.name == "EQ_VARCHAR_STR" {
        return Ok((text_arg(raw, cx, 0, SqlType::VARCHAR, conversions)?
            && text_arg(raw, cx, 1, SqlType::STRING, conversions)?)
        .then(|| kernel([equal_mixed::<false>, equal_mixed::<true>])));
    }
    let encoding = if is_equality {
        if raw.name == "EQ_VARCHAR" {
            SqlType::VARCHAR
        } else {
            SqlType::STRING
        }
    } else {
        order_encoding(raw, cx)?
    };
    if !text_arg(raw, cx, 0, encoding, conversions)?
        || !text_arg(raw, cx, 1, encoding, conversions)?
    {
        return Ok(None);
    }
    Ok(Some(match (is_equality, encoding) {
        (true, SqlType::VARCHAR) => kernel([equal::<Utf8, false>, equal::<Utf8, true>]),
        (true, _) => kernel([equal::<Utf16, false>, equal::<Utf16, true>]),
        (false, SqlType::VARCHAR) => kernel([less::<Utf8, false>, less::<Utf8, true>]),
        (false, _) => kernel([less::<Utf16, false>, less::<Utf16, true>]),
    }))
}

/// Returns `Some(true)` if `const_bytes` is a non-null lowercase-only ASCII constant suitable for
/// fusing `LOWER(col) = const` into a direct case-insensitive column scan.
pub(crate) fn is_lowercase_ascii_constant(ty: SqlType, bytes: &[u8]) -> bool {
    match ty.tag() {
        tag::VARCHAR => bytes.iter().all(|&b| b < 0x80 && !b.is_ascii_uppercase()),
        tag::STRING => bytes
            .as_chunks::<2>()
            .0
            .iter()
            .all(|&[lo, hi]| hi == 0 && lo < 0x80 && !lo.is_ascii_uppercase()),
        _ => false,
    }
}

/// Prepared `LOWER(col) = 'ascii_lower'` kernel avoiding per-row text lowercasing and arena writes.
///
/// Exact across all Unicode code points: handles `U+0130` (`'i'`) and `U+212A` (`'k'`) via full
/// `TO_LOWER` fallback whenever the target contains `'i'` or `'k'` and the row is non-ASCII.
struct LowerEqAscii<E: SearchEncoding> {
    target: Option<AcVec<u8>>,
    folds: AcVec<u8>,
    has_special: bool,
    column_head: PatternHead,
    _encoding: std::marker::PhantomData<fn() -> E>,
}

pub(crate) fn prepare_lower_eq_ascii<E: SearchEncoding + Units + 'static>(
    cx: &SetupCx,
    args: &Args,
) -> Result<Prepared, Fault> {
    let arg_ty = args.ty(1)?;
    let view = args.get(1)?.first::<View>()?;
    if view.is_null() {
        return Ok(Prepared::new(
            LowerEqAscii::<E> {
                target: None,
                folds: AcVec::new_in(cx.allocator.clone()),
                has_special: false,
                column_head: PatternHead::new(0, 0, 0, true, 0, 0),
                _encoding: std::marker::PhantomData,
            },
            cx.allocator,
        )?);
    }
    let mut target = AcVec::new_in(cx.allocator.clone());
    let mut folds = AcVec::new_in(cx.allocator.clone());
    let mut ok = true;
    let mut count_i = 0usize;
    let mut count_k = 0usize;
    if arg_ty.tag() == tag::VARCHAR {
        // SAFETY: setup evaluated arg 1 as `VARCHAR`.
        let bytes = unsafe { view.units::<Utf8>() };
        target.reserve(bytes.len())?;
        folds.reserve(bytes.len())?;
        for &b in bytes {
            if b >= 0x80 || b.is_ascii_uppercase() {
                ok = false;
                break;
            }
            count_i += usize::from(b == b'i');
            count_k += usize::from(b == b'k');
            target.push(b)?;
            folds.push(fold_of(b))?;
        }
    } else {
        // SAFETY: setup evaluated arg 1 as `STRING`.
        let units = unsafe { view.units::<Utf16>() };
        target.reserve(units.len())?;
        folds.reserve(units.len())?;
        for &[lo, hi] in units {
            if hi != 0 || lo >= 0x80 || lo.is_ascii_uppercase() {
                ok = false;
                break;
            }
            count_i += usize::from(lo == b'i');
            count_k += usize::from(lo == b'k');
            target.push(lo)?;
            folds.push(fold_of(lo))?;
        }
    }
    if !ok {
        return Ok(Prepared::new(
            LowerEqAscii::<E> {
                target: None,
                folds,
                has_special: false,
                column_head: PatternHead::new(0, 0, 0, true, 0, 0),
                _encoding: std::marker::PhantomData,
            },
            cx.allocator,
        )?);
    }
    let has_special = count_i > 0 || count_k > 0;
    let len = target.len();
    let is_utf8 = E::TYPE.tag() == tag::VARCHAR;
    let column_head = if is_utf8 {
        if !has_special {
            let prefix_bytes = len.min(6);
            let mut raw_p = [0u8; 8];
            let mut raw_f = [0u8; 8];
            for idx in 0..prefix_bytes {
                raw_p[idx] = target[idx];
                raw_f[idx] = folds[idx];
            }
            PatternHead::new(
                len,
                len,
                prefix_bytes,
                len <= 6,
                u64::from_le_bytes(raw_p),
                u64::from_le_bytes(raw_f),
            )
        } else {
            // U+0130 (Latin capital I with dot above) is 2 UTF-8 bytes (+1) and
            // U+212A (Kelvin sign) is 3 UTF-8 bytes (+2).
            let max_bytes = len.saturating_add(count_i).saturating_add(count_k * 2);
            PatternHead::new(len, max_bytes, 0, false, 0, 0)
        }
    } else if !has_special {
        let prefix_units = len.min(2);
        let mut raw_p = [0u8; 8];
        let mut raw_f = [0u8; 8];
        for idx in 0..prefix_units {
            raw_p[idx * 2] = target[idx];
            raw_f[idx * 2] = folds[idx];
        }
        PatternHead::new(
            len,
            len,
            prefix_units * 2,
            len <= 2,
            u64::from_le_bytes(raw_p),
            u64::from_le_bytes(raw_f),
        )
    } else {
        PatternHead::new(len, len, 0, false, 0, 0)
    };
    Ok(Prepared::new(
        LowerEqAscii::<E> {
            target: Some(target),
            folds,
            has_special,
            column_head,
            _encoding: std::marker::PhantomData,
        },
        cx.allocator,
    )?)
}

struct LowerEqPred<'a, E: SearchEncoding> {
    target: &'a [u8],
    folds: &'a [u8],
    has_special: bool,
    _encoding: std::marker::PhantomData<fn() -> E>,
}

impl<E: SearchEncoding> Clone for LowerEqPred<'_, E> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<E: SearchEncoding> Copy for LowerEqPred<'_, E> {}

impl<E: SearchEncoding> TextPred<E::Unit> for LowerEqPred<'_, E> {
    #[inline(always)]
    fn test<S: Isa>(self, simd: S, units: &[E::Unit], is_ascii: bool) -> bool {
        if E::TYPE.tag() == tag::VARCHAR {
            let bytes = E::bytes(units);
            if is_ascii {
                return bytes.len() == self.target.len()
                    && equals_folded(simd, bytes, self.target, self.folds);
            }
            if !self.has_special {
                return bytes.len() == self.target.len()
                    && equals_folded(simd, bytes, self.target, self.folds);
            }
            let Ok(text) = std::str::from_utf8(bytes) else {
                return false;
            };
            let mut idx = 0usize;
            for unit in text.encode_utf16() {
                if idx >= self.target.len() || TO_LOWER.map(unit) != self.target[idx] as u16 {
                    return false;
                }
                idx += 1;
            }
            idx == self.target.len()
        } else {
            let utf16 = crate::kernel::expr::view::units_of::<Utf16>(E::bytes(units));
            if utf16.len() != self.target.len() {
                return false;
            }
            if !self.has_special {
                for ((&u, &t), &f) in utf16.iter().zip(self.target).zip(self.folds) {
                    if u[1] != 0 || (u[0] | f) != t {
                        return false;
                    }
                }
                true
            } else {
                for (&u, &t) in utf16.iter().zip(self.target) {
                    if TO_LOWER.map(u16::from_le_bytes(u)) != t as u16 {
                        return false;
                    }
                }
                true
            }
        }
    }
}

impl<E: SearchEncoding + Units + 'static> PreparedKernel for LowerEqAscii<E> {
    type Scratch = DictBitCache;

    fn reads_operands(&self) -> bool {
        self.target.is_some()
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
        let Some(target) = self.target.as_deref() else {
            return out.set_scalar(0u8);
        };
        let texts = args.get(0)?;
        let views = texts.per_row::<View>(cx.rows)?;
        let eval_row = |row: usize| -> u8 {
            let view = views.at(row);
            if view.is_null() {
                return 0;
            }
            // SAFETY: selected row holds a valid view in encoding `E`.
            let units = unsafe { view.units::<E>() };
            if E::TYPE.tag() == tag::VARCHAR {
                let bytes = E::bytes(units);
                if view.is_ascii() || !self.has_special {
                    return (bytes.len() == target.len()
                        && bytes
                            .iter()
                            .zip(target)
                            .zip(self.folds.iter())
                            .all(|((&b, &t), &f)| (b | f) == t)) as u8;
                }
                let Ok(text) = std::str::from_utf8(bytes) else {
                    return 0;
                };
                let mut idx = 0usize;
                for u in text.encode_utf16() {
                    if idx >= target.len() || TO_LOWER.map(u) != target[idx] as u16 {
                        return 0;
                    }
                    idx += 1;
                }
                (idx == target.len()) as u8
            } else {
                let utf16 = crate::kernel::expr::view::units_of::<Utf16>(E::bytes(units));
                if utf16.len() != target.len() {
                    return 0;
                }
                if !self.has_special {
                    utf16
                        .iter()
                        .zip(target)
                        .zip(self.folds.iter())
                        .all(|((&u, &t), &f)| u[1] == 0 && (u[0] | f) == t)
                        as u8
                } else {
                    utf16
                        .iter()
                        .zip(target)
                        .all(|(&u, &t)| TO_LOWER.map(u16::from_le_bytes(u)) == t as u16)
                        as u8
                }
            }
        };
        if texts.is_scalar() {
            return out.set_scalar(eval_row(0));
        }
        let dst = out.dense::<u8>(cx.rows)?;
        cx.sel.for_each(|row| dst[row] = eval_row(row));
        Ok(())
    }

    unsafe fn run_on(
        &self,
        desc: &ColumnDesc,
        column: u32,
        cx: &mut Cx,
        cache: &mut DictBitCache,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let Some(target) = self.target.as_deref() else {
            out.set_scalar(0u8)?;
            // SAFETY: forwarded to the caller.
            return unsafe { fail_column_errors(desc, column, cx) };
        };
        let pred = LowerEqPred::<E> {
            target,
            folds: &self.folds,
            has_special: self.has_special,
            _encoding: std::marker::PhantomData,
        };
        // SAFETY: forwarded to the caller.
        unsafe {
            load_pattern_matches_cached::<E, false>(
                desc,
                column,
                cx,
                self.column_head,
                pred,
                #[inline(always)]
                |_: &[E::Unit]| true,
                Some(cache),
                out,
            )
        }
    }
}

/// The equality of argument `key` with the other one, if that is a text that no row changes.
/// The key reads in its own encoding where that decides the same.
fn equal_to_shared(
    raw: &RawInstr,
    cx: &Context,
    key: usize,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let at = 1 - key;
    let (text, shared) = (cx.arg(raw, key)?, cx.arg(raw, at)?);
    let (ty, shared_ty) = (cx.arg_type(raw, key)?, cx.arg_type(raw, at)?);
    if text.scope < Scope::Row
        || shared.scope == Scope::Row
        || shared.can_fail
        || !reads_as_text(ty)
        || !reads_as_text(shared_ty)
    {
        return Ok(None);
    }
    let is_null = is_null_constant(raw, cx, at)?;
    let has_text = is_constant(raw, cx, at)? && !is_null;
    if raw.name == "EQ_STR_CHAR" && !(key == 0 && has_text) {
        // NULL equals the CHAR 0, as does its text
        return Ok(None);
    }
    let is_varchar = match raw.name {
        "EQ_VARCHAR" => true,
        "EQ_VARCHAR_STR" => key == 0,
        _ => false,
    };
    // A VARCHAR that is no UTF-8 is NULL as a STRING, and equals no constant in either encoding.
    // Beside a NULL a column reads no text, so it is not NULL.
    let is_column = matches!(text.op, Op::Column { .. });
    let is_encoded = !is_varchar && has_text && cx.is_decoded(raw, key);
    let is_varchar =
        is_varchar || is_encoded || ty == SqlType::VARCHAR && (has_text || is_null && is_column);
    let encoding = if is_varchar {
        SqlType::VARCHAR
    } else {
        SqlType::STRING
    };
    if is_encoded {
        let conversion = Conversion { target: encoding, mode: Mode::Encoded };
        set_conversion(key, Some(conversion), conversions)?;
    } else {
        text_arg(raw, cx, key, encoding, conversions)?;
    }
    // the setup spells the other one in that encoding, or drops it, where a conversion
    // would replace what the encoding does not have
    let own = if shared_ty == SqlType::VARCHAR {
        SqlType::VARCHAR
    } else {
        SqlType::STRING
    };
    text_arg(raw, cx, at, own, conversions)?;
    // Java re-encodes a constant, and reads the characters of any other text
    let is_read = raw.name == "EQ_VARCHAR_STR" && shared.scope == Scope::Execution;
    let is_varchar_null = is_null
        && is_column
        && !is_encoded
        && ty == SqlType::VARCHAR
        && encoding == SqlType::VARCHAR;
    let op = if is_read && own != encoding {
        spelling_equality(encoding, key)
    } else if raw.name == "EQ_VARCHAR_STR"
        && shared.scope == Scope::Program
        && encoding == SqlType::VARCHAR
        && own == SqlType::STRING
    {
        constant_varchar_equality(key)
    } else {
        text_equality(encoding, key)
    };
    Ok(Some(match op {
        Op::Prepared(preparer) if is_varchar_null => Op::Prepared(preparer.varchar_null()),
        op => op,
    }))
}

/// The encoding Java reads both operands of an order in.
fn order_encoding(raw: &RawInstr, cx: &Context) -> KernelResult<SqlType> {
    let is_constant = [is_constant(raw, cx, 0)?, is_constant(raw, cx, 1)?];
    let is_utf8 = match raw.name {
        "LT_VARCHAR" => true,
        // a constant STRING takes the encoding of the VARCHAR
        "LT_STR_VARCHAR" => is_constant == [true, false],
        "LT_VARCHAR_STR" => is_constant == [false, true],
        _ => false,
    };
    Ok(if is_utf8 {
        SqlType::VARCHAR
    } else {
        SqlType::STRING
    })
}

/// An encoding whose texts have an order.
trait Ordered: Encoding {
    /// The first units of the texts as numbers that order as the texts do,
    /// where they differ, and the lanes where they do not tell.
    fn prefixes(heads: V<u64>) -> (V<u32>, Mask<i64, LANES>);

    fn compare(a: &[Self::Unit], b: &[Self::Unit]) -> Ordering;
}

impl Ordered for Utf8 {
    #[inline(always)]
    fn prefixes(heads: V<u64>) -> (V<u32>, Mask<i64, LANES>) {
        // the first byte becomes the most significant
        (
            (heads >> splat(32)).cast::<u32>().swap_bytes(),
            Mask::splat(false),
        )
    }

    #[inline(always)]
    fn compare(a: &[u8], b: &[u8]) -> Ordering {
        a.cmp(b)
    }
}

impl Ordered for Utf16 {
    #[inline(always)]
    fn prefixes(heads: V<u64>) -> (V<u32>, Mask<i64, LANES>) {
        // the first unit becomes the most significant; a surrogate orders by
        // the pair it belongs to
        let units = (heads >> splat(32)).cast::<u32>();
        let prefix = units << splat(16) | units >> splat(16);
        let is_surrogate = |unit: V<u32>| (unit & splat(0xF800)).simd_eq(splat(0xD800));
        let open = is_surrogate(prefix >> splat(16)) | is_surrogate(prefix & splat(0xFFFF));
        (prefix, open.cast::<i64>())
    }

    #[inline(always)]
    fn compare(a: &[[u8; 2]], b: &[[u8; 2]]) -> Ordering {
        compare_utf16(a, b)
    }
}

/// `Utf8s.equals` and `Chars.equalsNullable`: NULL equals NULL.
fn equal<E: Encoding, const NEGATED: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    map2(
        cx,
        args.get(0)?,
        args.get(1)?,
        out,
        #[inline(always)]
        |a, b| negated::<NEGATED>(equal_lanes::<E>(a, b)),
    )
}

/// `Utf8s.equalsUtf16Nc` of a VARCHAR and a STRING, which reads the VARCHAR as
/// it is, malformed or not: NULL equals NULL.
fn equal_mixed<const NEGATED: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    map2(
        cx,
        args.get(0)?,
        args.get(1)?,
        out,
        #[inline(always)]
        |a, b| negated::<NEGATED>(equal_mixed_lanes(a, b)),
    )
}

/// `BinarySequence.contentEquals`: NULL equals NULL.
fn equal_binary<const NEGATED: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    map2(
        cx,
        args.get(0)?,
        args.get(1)?,
        out,
        #[inline(always)]
        |a, b| {
            let (x, y) = (heads(a), heads(b));
            // the heads are the lengths, or NULL
            let equal = x.simd_eq(y);
            let open = equal & binary_lengths(x).simd_ne(splat(0));
            negated::<NEGATED>(settle(
                equal.to_bitmask(),
                open.to_bitmask(),
                #[inline(always)]
                |lane| {
                    // SAFETY: as for `units`.
                    let (a, b) = unsafe {
                        (
                            a[lane].bytes(SqlType::BINARY),
                            b[lane].bytes(SqlType::BINARY),
                        )
                    };
                    a.as_ptr() == b.as_ptr() || equal_bytes(a, b)
                },
            ))
        },
    )
}

/// `Chars.equalsNc` of a STRING and a CHAR: NULL equals the CHAR 0, as does
/// the text of that character.
fn equal_char<const NEGATED: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    map2(
        cx,
        args.get(0)?,
        args.get(1)?,
        out,
        #[inline(always)]
        |texts, chars: &[u16; LANES]| {
            let texts = heads(texts);
            let chars = V::from_array(*chars).cast::<u64>();
            // the head of a text of the one character
            let equal = keys(texts).simd_eq(chars << splat(32) | splat(1));
            let nulls = is_null(texts) & chars.simd_eq(splat(0));
            negated::<NEGATED>((equal | nulls).to_bitmask())
        },
    )
}

/// `Utf8s.lessThan` and `Chars.lessThan`: neither a comparison with NULL nor
/// its negation holds, except that NULL is not less than NULL.
fn less<E: Ordered, const NEGATED: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    map2(
        cx,
        args.get(0)?,
        args.get(1)?,
        out,
        #[inline(always)]
        |a, b| {
            let nulls = is_null(heads(a)).to_bitmask() | is_null(heads(b)).to_bitmask();
            let less = less_lanes::<E>(a, b);
            if NEGATED {
                // two NULLs are not less, and one is only when the other is
                let both = is_null(heads(a)).to_bitmask() & is_null(heads(b)).to_bitmask();
                negated::<false>(!less & !nulls | both)
            } else {
                negated::<false>(less & !nulls)
            }
        },
    )
}

/// Whether the BINARY value of argument `AT` is NULL.
fn is_null_at<const AT: usize, const NEGATED: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    map1(
        cx,
        args.get(AT)?,
        out,
        #[inline(always)]
        |a| negated::<NEGATED>(is_null(heads(a)).to_bitmask()),
    )
}

/// The BOOLEANs of `bits`, or of their negation.
#[inline(always)]
fn negated<const NEGATED: bool>(bits: u64) -> V<u8> {
    boolean(Mask::<i8, LANES>::from_bitmask(if NEGATED {
        !bits
    } else {
        bits
    }))
}

/// The lanes whose texts are equal.
#[inline(always)]
fn equal_lanes<E: Encoding>(a: &Views, b: &Views) -> u64 {
    let (x, y) = (heads(a), heads(b));
    let equal = keys(x).simd_eq(keys(y));
    // the prefixes of longer texts are equal, the rest may differ
    let open = equal & longer_than(x, E::PREFIX_UNITS);
    settle(
        equal.to_bitmask(),
        open.to_bitmask(),
        #[inline(always)]
        |lane| {
            a[lane].address() == b[lane].address()
                || equal_bytes(units::<E>(&a[lane]), units::<E>(&b[lane]))
        },
    )
}

/// The lanes whose UTF-8 text in `a` is the UTF-16 text in `b`.
#[inline(always)]
fn equal_mixed_lanes(a: &Views, b: &Views) -> u64 {
    let (x, y) = (heads(a), heads(b));
    let (nulls, others) = (is_null(x), is_null(y));
    // an ASCII text has a byte per unit, any other up to three
    let (bytes, units) = (lengths(x), lengths(y));
    let is_ascii = is_ascii(x);
    // the first two bytes, as the units they are in ASCII
    let start = x >> splat(32) & splat(0xFF) | x >> splat(24) & splat(0xFF_0000);
    let same_start = start.simd_eq(y >> splat(32));
    let is_open = is_ascii & bytes.simd_eq(units) & same_start
        | !is_ascii & bytes.simd_ge(units) & bytes.simd_le(units * splat(3));
    let open = (is_open & !nulls & !others).to_bitmask();
    let equal = open | (nulls & others).to_bitmask();
    settle(
        equal,
        open,
        #[inline(always)]
        |lane| {
            // SAFETY: as for `units`.
            let (text, bytes) = unsafe { (b[lane].units::<Utf16>(), a[lane].units::<Utf8>()) };
            if a[lane].is_ascii() {
                equal_ascii(text, bytes)
            } else {
                equal_encodings(text, bytes)
            }
        },
    )
}

/// The lanes whose text in `a` is less than that in `b`, anything where one is
/// NULL.
#[inline(always)]
fn less_lanes<E: Ordered>(a: &Views, b: &Views) -> u64 {
    let (x, y) = (heads(a), heads(b));
    let ((p, p_open), (q, q_open)) = (E::prefixes(x), E::prefixes(y));
    let same = p.simd_eq(q).cast::<i64>();
    // a text that ends within the prefix they share is a prefix of the other
    let shorter = lengths(x).simd_lt(lengths(y));
    let both_longer = longer_than(x, E::PREFIX_UNITS) & longer_than(y, E::PREFIX_UNITS);
    let less = p.simd_lt(q).cast::<i64>() | same & shorter;
    let open = (p_open | q_open | same & both_longer).to_bitmask();
    settle(
        less.to_bitmask() | open,
        open,
        #[inline(always)]
        |lane| {
            // SAFETY: as for `units`.
            let (a, b) = unsafe { (a[lane].units::<E>(), b[lane].units::<E>()) };
            E::compare(a, b) == Ordering::Less
        },
    )
}

/// The bytes of the text of a view a [`map2`] formula received, whose row is
/// selected.
#[inline(always)]
fn units<E: Encoding>(view: &View) -> &[u8] {
    // SAFETY: the loops hand a formula the views of selected rows alone, which
    // an instruction of this evaluation wrote, in the encoding the program
    // converted the operand to.
    E::bytes(unsafe { view.units::<E>() })
}
