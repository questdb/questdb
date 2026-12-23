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
//! SYMBOL values: their text, the casts to SYMBOL, and the comparisons, sets
//! and lengths of symbols.
//!
//! An operation over a SYMBOL is the operation over its text, which
//! [`SYMBOL_TO_STRING`] reads from the dictionary without a copy, so every
//! family that takes text takes symbols. Nothing here is about speed: what
//! depends on one column alone computes once per key, see
//! [`crate::kernel::expr::keyed`]. Only the equality of two SYMBOL columns and
//! the test for NULL are kernels over keys.
//!
//! A cast to SYMBOL interns the text of its argument in a dictionary of its
//! own, see [`Interner`]. An operation that reads the text of such a symbol
//! reads the argument's, see [`interns`], and nothing interns it: only a
//! reader of keys, an output, needs a dictionary.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::kernels::{boolean, map1, splat, LANES, V};
use crate::kernel::expr::ops::text::convert::to_utf8;
use crate::kernel::expr::ops::text::kernels::{compute, heads, is_null, keys, map2, Views};
use crate::kernel::expr::ops::text::{self, is_null_constant, reads_as_text, text_arg};
use crate::kernel::expr::ops::{self, convert_arg, membership, Family};
use crate::kernel::expr::prepared::{Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx};
use crate::kernel::expr::program::{flags, Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op};
use crate::kernel::expr::services::Services;
use crate::kernel::expr::symbols::{Interner, Symbols};
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::{PerRow, Vector};
use crate::kernel::expr::view::{Encoding, Utf16, View, KEY_MASK};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{Mask, Select};

pub(super) const FAMILY: Family = Family::new(resolve).with_conversions(conversion);

const SYMBOL_TO_STRING: Kernel = Kernel::new("SYMBOL_TO_STRING", symbol_to_string, false);
const SYMBOL_TO_VARCHAR: Kernel = Kernel::new("SYMBOL_TO_VARCHAR", symbol_to_varchar, false);

/// Gives the texts of a STRING the keys of a dictionary. A row no reader
/// selects gets no key, which a kernel that can fail guarantees.
const INTERN: Preparer = Preparer {
    name: "INTERN",
    prepare: |cx: &SetupCx, _: &Args| Ok(Prepared::new(Intern, cx.allocator)?),
    setup: SetupArgs::NONE,
    can_fail: true,
};

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.name == "LENGTH_SYMBOL" {
        return as_text("LENGTH_STR", text::length::FAMILY, raw, cx, conversions);
    }
    if matches!(raw.name, "IN_SYMBOL" | "IN_SYMBOL_CURSOR") {
        return as_text("IN_STR", membership::FAMILY, raw, cx, conversions);
    }
    if !raw.name.starts_with("EQ_SYMBOL") || raw.args.len() != 2 || raw.ty.tag() != tag::BOOLEAN {
        return Ok(None);
    }
    let is_negated = raw.flags & flags::NEGATED != 0;
    let kernel = |name, [run, negated]: [KernelFn; 2]| {
        let run = if is_negated { negated } else { run };
        Ok(Some(Op::Kernel(Kernel::new(name, run, false))))
    };
    match raw.name {
        "EQ_SYMBOL" | "EQ_SYMBOL_STR" => {
            // the columns, whose keys a kernel reads
            let is_column = |index| {
                cx.arg(raw, index)
                    .map(|arg| arg.ty == SqlType::SYMBOL && matches!(arg.op, Op::Column { .. }))
            };
            for (null, column) in [(0, 1), (1, 0)] {
                if is_column(column)? && is_null_constant(raw, cx, null)? {
                    return kernel(
                        "IS_NULL_SYMBOL",
                        if column == 0 {
                            [is_null_at::<0, false>, is_null_at::<0, true>]
                        } else {
                            [is_null_at::<1, false>, is_null_at::<1, true>]
                        },
                    );
                }
            }
            if is_column(0)? && is_column(1)? {
                return kernel("EQ_SYMBOL", [equal_symbols::<false>, equal_symbols::<true>]);
            }
            as_text("EQ_STR", text::compare::FAMILY, raw, cx, conversions)
        }
        "EQ_SYMBOL_CHAR" => {
            if !text_arg(raw, cx, 0, SqlType::STRING, conversions)?
                || !matches!(cx.arg_type(raw, 1)?.tag(), tag::CHAR | tag::NULL)
            {
                return Ok(None);
            }
            convert_arg(raw, cx, 1, SqlType::CHAR, Mode::Implicit, conversions)?;
            kernel("EQ_SYMBOL_CHAR", [equal_char::<false>, equal_char::<true>])
        }
        "EQ_SYMBOL_LONG" => {
            if !text_arg(raw, cx, 0, SqlType::STRING, conversions)?
                || cx.arg_type(raw, 1)?.is_text()
            {
                return Ok(None);
            }
            convert_arg(raw, cx, 1, SqlType::LONG, Mode::Implicit, conversions)?;
            kernel("EQ_SYMBOL_LONG", [equal_long::<false>, equal_long::<true>])
        }
        _ => Ok(None),
    }
}

/// Resolves `raw` as the operation `name` of `family` over text.
fn as_text(
    name: &str,
    family: Family,
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.args.is_empty() || !reads_as_text(cx.arg_type(raw, 0)?) {
        return Ok(None);
    }
    match family.resolve {
        Some(resolve) => resolve(&RawInstr { name, ..*raw }, cx, conversions),
        None => Ok(None),
    }
}

/// A SYMBOL reads as its text, and as any other type as its text does. A value
/// casts to SYMBOL through its text, a number other than a FLOAT or a DOUBLE
/// through the text of its LONG.
fn conversion(source: SqlType, conversion: Conversion) -> Option<Op> {
    let Conversion { target, mode } = conversion;
    let through = |target, mode| {
        let step = Conversion { target, mode };
        ops::conversion(source, step).map(|_| Op::Through(step))
    };
    match (source.tag(), target.tag()) {
        (tag::SYMBOL, tag::SYMBOL) | (tag::NULL, _) => None,
        (tag::SYMBOL, tag::STRING) => Some(Op::Kernel(SYMBOL_TO_STRING)),
        (tag::SYMBOL, tag::VARCHAR) => Some(Op::Kernel(SYMBOL_TO_VARCHAR)),
        (tag::SYMBOL, _) => {
            ops::conversion(SqlType::STRING, conversion)?;
            through(SqlType::STRING, Mode::Implicit)
        }
        _ if mode != Mode::Cast => None,
        (tag::STRING, tag::SYMBOL) => Some(Op::Prepared(INTERN)),
        (
            tag::BYTE | tag::SHORT | tag::INT | tag::DATE | tag::TIMESTAMP | tag::LONG256,
            tag::SYMBOL,
        ) => {
            ops::conversion(SqlType::LONG, conversion)?;
            // a LONG256 has no getter of a LONG
            let mode = if source.tag() == tag::LONG256 {
                Mode::Cast
            } else {
                Mode::Implicit
            };
            through(SqlType::LONG, mode)
        }
        (_, tag::SYMBOL) => through(SqlType::STRING, Mode::Cast),
        _ => None,
    }
}

/// Whether `op` interns a text: a reader of the text of its symbols reads the
/// argument of the instruction instead.
pub fn interns(op: &Op) -> bool {
    matches!(op, Op::Prepared(preparer) if preparer.name == INTERN.name)
}

/// The keys of an operand and their texts.
struct Texts<'a> {
    keys: PerRow<'a, i32>,
    symbols: Option<&'a Symbols>,
}

impl<'a> Texts<'a> {
    fn of(vector: &'a Vector, rows: usize) -> KernelResult<Self> {
        Ok(Self {
            keys: vector.per_row::<i32>(rows)?,
            symbols: vector.symbols(),
        })
    }

    /// The text of a selected row.
    #[inline(always)]
    fn at(&self, row: usize) -> KernelResult<View> {
        let key = self.keys.at(row);
        match self.symbols {
            // SAFETY: the vector holds the dictionary of the current batch.
            Some(symbols) => unsafe { symbols.text(key) },
            None if key == nulls::INT => Ok(View::NULL),
            None => Err(no_dictionary(key)),
        }
    }
}

#[cold]
#[inline(never)]
fn no_dictionary(key: i32) -> KernelError {
    KernelError::invalid(format!("symbol {key} has no dictionary"))
}

fn symbol_to_string(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = args.get(0)?;
    let texts = Texts::of(a, cx.rows)?;
    compute(
        cx,
        a.is_scalar(),
        out,
        #[inline(always)]
        |row, _| Ok(texts.at(row)?),
    )
}

fn symbol_to_varchar(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = args.get(0)?;
    let texts = Texts::of(a, cx.rows)?;
    compute(
        cx,
        a.is_scalar(),
        out,
        #[inline(always)]
        |row, arena| {
            let text = texts.at(row)?;
            if text.is_empty() {
                return Ok(text);
            }
            // SAFETY: the dictionary holds UTF-16, and is the current batch's.
            let units = unsafe { text.units::<Utf16>() };
            Ok(to_utf8(units, Utf16::is_ascii(units), arena)?)
        },
    )
}

/// A symbol is NULL when its dictionary has no text for its key: that of NULL,
/// and any key outside.
fn is_null_at<const COLUMN: usize, const NEGATED: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    let a = args.get(COLUMN)?;
    let count = a
        .symbols()
        .map_or(i32::MAX as u32, |symbols| symbols.count());
    map1(
        cx,
        a,
        out,
        #[inline(always)]
        |keys: V<i32>| boolean(is_present(keys, count) ^ Mask::splat(!NEGATED)),
    )
}

/// The keys a dictionary of `count` texts holds.
#[inline(always)]
fn is_present(keys: V<i32>, count: u32) -> Mask<i32, LANES> {
    keys.cast::<u32>().simd_lt(splat(count))
}

/// The key of a text, or that of NULL.
#[inline(always)]
fn known(keys: V<i32>, count: u32) -> V<i32> {
    is_present(keys, count).select(keys, splat(nulls::INT))
}

/// Two SYMBOL columns: by key when they share a dictionary that holds no text
/// twice, as the columns of one table's scan may, else by text.
fn equal_symbols<const NEGATED: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    let (a, b) = (args.get(0)?, args.get(1)?);
    let shared = match (a.symbols(), b.symbols()) {
        (Some(a), Some(b)) if a.is_same(b) && a.is_unique() => Some(a.count().max(b.count())),
        _ => None,
    };
    if let Some(count) = shared {
        return ops::kernels::map2(
            cx,
            a,
            b,
            out,
            #[inline(always)]
            |a: V<i32>, b: V<i32>| {
                boolean(known(a, count).simd_eq(known(b, count)) ^ Mask::splat(NEGATED))
            },
        );
    }
    let (a, b) = (Texts::of(a, cx.rows)?, Texts::of(b, cx.rows)?);
    let out = out.dense::<u8>(cx.rows)?;
    cx.sel.try_for_each(|row| {
        // SAFETY: the dictionaries hold UTF-16, and are the current batch's.
        let is_equal = unsafe { is_same_text(a.at(row)?, b.at(row)?) };
        if let Some(out) = out.get_mut(row) {
            *out = (is_equal != NEGATED) as u8;
        }
        Ok(())
    })
}

/// Whether two STRING values are equal, NULL to NULL included.
///
/// # Safety
/// As for [`View::units`].
#[inline(always)]
unsafe fn is_same_text(a: View, b: View) -> bool {
    if (a.head() ^ b.head()) & KEY_MASK != 0 {
        return false;
    }
    // SAFETY: forwarded to the caller.
    a.len() <= Utf16::PREFIX_UNITS || unsafe { a.units::<Utf16>() == b.units::<Utf16>() }
}

/// `Chars.equalsNc`: a text of that one character, and NULL for the CHAR 0,
/// which is NULL.
fn equal_char<const NEGATED: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    map2(
        cx,
        args.get(0)?,
        args.get(1)?,
        out,
        #[inline(always)]
        |texts: &Views, chars: &[u16; LANES]| {
            let heads = heads(texts);
            let chars = V::from_array(*chars).cast::<u64>();
            // the head of a text of one unit: its length, and the unit
            let is_unit = keys(heads).simd_eq(splat(1) | chars << splat(32));
            let are_null = chars.simd_eq(splat(0)) & is_null(heads);
            boolean((is_unit | are_null) ^ Mask::splat(NEGATED))
        },
    )
}

/// A symbol whose text is the number as `Long.toString` writes it.
fn equal_long<const NEGATED: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b) = (args.get(0)?, args.get(1)?);
    let is_shared = a.is_scalar() && b.is_scalar();
    let (texts, numbers) = (a.per_row::<View>(cx.rows)?, b.per_row::<i64>(cx.rows)?);
    let equal = |row| {
        let (text, number) = (texts.at(row), numbers.at(row));
        let is_equal = if number == nulls::LONG {
            text.is_null()
        } else {
            // SAFETY: `write` asks for selected rows, and the program
            // converted the operand to a STRING.
            !text.is_null() && written_long(unsafe { text.units::<Utf16>() }) == Some(number)
        };
        (is_equal != NEGATED) as u8
    };
    write(cx, is_shared, out, equal)
}

/// Writes `f` of each selected row, or of all rows at once when they share the
/// operands.
fn write(cx: &Cx, is_shared: bool, out: &mut Vector, f: impl Fn(usize) -> u8) -> KernelResult<()> {
    if is_shared {
        return out.set_scalar(f(0));
    }
    let out = out.dense::<u8>(cx.rows)?;
    cx.sel.for_each(|row| {
        if let Some(out) = out.get_mut(row) {
            *out = f(row);
        }
    });
    Ok(())
}

/// The number whose `Long.toString` is `units`, if any.
fn written_long(units: &[[u8; 2]]) -> Option<i64> {
    /// The digits of the widest LONG.
    const MAX_DIGITS: usize = 19;
    let (is_negative, digits) = match units {
        [[b'-', 0], digits @ ..] => (true, digits),
        digits => (false, digits),
    };
    match digits {
        [] => return None,
        [[b'0', 0]] => return (!is_negative).then_some(0),
        // a leading zero
        [[b'0', 0], ..] => return None,
        _ if digits.len() > MAX_DIGITS => return None,
        _ => {}
    }
    // 19 digits stay below 10^19, which a u64 holds
    let mut value = 0u64;
    for &unit in digits {
        let [digit @ b'0'..=b'9', 0] = unit else {
            return None;
        };
        value = value * 10 + (digit - b'0') as u64;
    }
    if is_negative {
        (value <= 1 << 63).then(|| (value as i64).wrapping_neg())
    } else {
        i64::try_from(value).ok()
    }
}

/// See [`INTERN`].
struct Intern;

impl PreparedKernel for Intern {
    type Scratch = Interner;

    fn scratch(&self, allocator: &QdbAllocator) -> KernelResult<Interner> {
        Interner::new(allocator)
    }

    fn open(&self, interner: &mut Interner, _services: &Services) -> KernelResult<()> {
        interner.clear();
        Ok(())
    }

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        interner: &mut Interner,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let a = args.get(0)?;
        let texts = a.per_row::<View>(cx.rows)?;
        if a.is_scalar() {
            if !cx.sel.is_empty() {
                // SAFETY: the operand is a STRING of the current batch.
                out.set_scalar(unsafe { interner.intern(texts.at(0)) }?)?;
            }
        } else {
            let failures = &*cx.failures;
            let out = out.dense::<i32>(cx.rows)?;
            cx.sel.try_for_each(|row| {
                if let Some(out) = out.get_mut(row) {
                    *out = if failures.is_failed(row) {
                        nulls::INT
                    } else {
                        // SAFETY: as above, for a selected row.
                        unsafe { interner.intern(texts.at(row)) }?
                    };
                }
                Ok(())
            })?;
        }
        out.set_symbols(Some(interner.symbols()?));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_is_written_one_way() {
        let units =
            |text: &str| -> Vec<[u8; 2]> { text.encode_utf16().map(u16::to_le_bytes).collect() };
        for value in [
            0,
            7,
            -7,
            10,
            -10,
            1_234_567_890_123,
            i64::MAX,
            i64::MAX - 1,
            i64::MIN,
            i64::MIN + 1,
        ] {
            assert_eq!(written_long(&units(&value.to_string())), Some(value));
        }
        for text in [
            "",
            "-",
            "-0",
            "00",
            "01",
            "-01",
            "+1",
            "1 ",
            " 1",
            "1a",
            "1_000",
            "9223372036854775808",
            "-9223372036854775809",
            "9999999999999999999",
            "10000000000000000000",
            "\u{661}",
            "\u{100}",
        ] {
            assert_eq!(written_long(&units(text)), None, "{text}");
        }
    }
}
