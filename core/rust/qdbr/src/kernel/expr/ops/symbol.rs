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
//! Two SYMBOL columns that share a dictionary compare their keys. Those of two
//! dictionaries compare numbers too, once that pays off: a state gives the texts
//! of both the keys of a dictionary of its own, each key once, see
//! [`Translation`].
//!
//! A cast to SYMBOL interns the text of its argument in a dictionary that the
//! states of an execution share, see [`Dictionary`]. An operation that reads the
//! text of such a symbol reads the argument's, see [`interns`], and nothing
//! interns it: only a reader of keys, an output, needs a dictionary.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::dictionary::{Dictionary, Interner, GROUP, NULL_KEY};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::keyed::{key_of, Progress};
use crate::kernel::expr::ops::kernels::{
    self, boolean, gather, map1_by_width, map2_by_width, splat, LANES, V,
};
use crate::kernel::expr::ops::ranges::{self, Integers, Test};
use crate::kernel::expr::ops::text::convert::to_utf8;
use crate::kernel::expr::ops::text::kernels::{compute, heads, is_null, keys, map2, Views};
use crate::kernel::expr::ops::text::{self, is_null_constant, reads_as_text, text_arg};
use crate::kernel::expr::ops::{self, convert_arg, membership, Family};
use crate::kernel::expr::prepared::{Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx};
use crate::kernel::expr::program::{flags, Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op};
use crate::kernel::expr::services::Services;
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::{PerRow, Sel, Vector};
use crate::kernel::expr::view::{Encoding, Utf16, View, KEY_MASK};
use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{Mask, Simd};

pub(super) const FAMILY: Family = Family::new(resolve).with_conversions(conversion);

/// The keys of two dictionaries that a state translates at most: past them it
/// compares the texts, which takes no memory.
const MAX_TRANSLATED: usize = 1 << 18;
/// The rows whose texts compare in the time the translation of one key takes.
const TRANSLATION_ROWS: usize = 4;

const SYMBOL_TO_STRING: Kernel = Kernel::new(symbol_to_string, false);
const SYMBOL_TO_VARCHAR: Kernel = Kernel::new(symbol_to_varchar, false);

const EQUAL: Preparer = equal_symbols::<false>();
const NOT_EQUAL: Preparer = equal_symbols::<true>();

/// Gives the texts of a STRING the keys of a dictionary. A row no reader
/// selects gets no key, which a kernel that can fail guarantees.
const INTERN: Preparer = Preparer {
    is_interning: true,
    ..Preparer::failing(
        |cx: &SetupCx, _: &Args| Ok(Prepared::new(Intern, cx.allocator)?),
        SetupArgs::NONE,
    )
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
    let kernel = |[run, negated]: [KernelFn; 2]| {
        let run = if is_negated { negated } else { run };
        Ok(Some(Op::Kernel(Kernel::new(run, false))))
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
                    return kernel(if column == 0 {
                        [is_null_at::<0, false>, is_null_at::<0, true>]
                    } else {
                        [is_null_at::<1, false>, is_null_at::<1, true>]
                    });
                }
            }
            if is_column(0)? && is_column(1)? {
                return Ok(Some(Op::Prepared(if is_negated {
                    NOT_EQUAL
                } else {
                    EQUAL
                })));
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
            kernel([equal_char::<false>, equal_char::<true>])
        }
        "EQ_SYMBOL_LONG" => {
            if !reads_as_text(cx.arg_type(raw, 0)?) || cx.arg_type(raw, 1)?.is_text() {
                return Ok(None);
            }
            if is_null_constant(raw, cx, 0)? {
                let run: KernelFn = match cx.arg_type(raw, 1)?.tag() {
                    tag::BYTE => is_null_number_fn::<{ tag::BYTE }>(is_negated),
                    tag::SHORT => is_null_number_fn::<{ tag::SHORT }>(is_negated),
                    tag::INT => is_null_number_fn::<{ tag::INT }>(is_negated),
                    tag::LONG | tag::DATE | tag::TIMESTAMP => {
                        is_null_number_fn::<{ tag::LONG }>(is_negated)
                    }
                    _ => {
                        convert_arg(raw, cx, 1, SqlType::LONG, Mode::Implicit, conversions)?;
                        is_null_number_fn::<{ tag::LONG }>(is_negated)
                    }
                };
                return Ok(Some(Op::Kernel(Kernel::new(run, false).light())));
            }
            text_arg(raw, cx, 0, SqlType::STRING, conversions)?;
            convert_arg(raw, cx, 1, SqlType::LONG, Mode::Implicit, conversions)?;
            kernel([equal_long::<false>, equal_long::<true>])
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

/// Whether `op` interns a text: a reader of the text of its symbols reads the argument of
/// the instruction instead.
pub fn interns(op: &Op) -> bool {
    matches!(op, Op::Prepared(preparer) if preparer.is_interning)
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
    map1_by_width!(i32 => u8, cx, a, out, |keys| {
        is_present(keys, count) ^ Mask::splat(!NEGATED)
    })
}

/// The keys a dictionary of `count` texts holds.
#[inline(always)]
fn is_present<const N: usize>(keys: Simd<i32, N>, count: u32) -> Mask<i32, N> {
    keys.cast::<u32>().simd_lt(splat(count))
}

/// The lanes with one key twice, or two that a dictionary of `count` texts does not
/// hold, which are NULL.
#[inline(always)]
fn is_same<const N: usize>(a: Simd<i32, N>, b: Simd<i32, N>, count: u32) -> Mask<i32, N> {
    let least = a.cast::<u32>().simd_min(b.cast::<u32>());
    a.simd_eq(b) | least.simd_ge(splat(count))
}

const fn equal_symbols<const NEGATED: bool>() -> Preparer {
    Preparer::new(
        |cx: &SetupCx, _: &Args| Ok(Prepared::new(EqualSymbols::<NEGATED>, cx.allocator)?),
        SetupArgs::NONE,
    )
}

/// Two SYMBOL columns: by key when they share a dictionary that holds no text
/// twice, as the columns of one table's scan may, by the keys a [`Translation`]
/// gives them, or by text.
struct EqualSymbols<const NEGATED: bool>;

/// The keys of the two dictionaries that a state compares, in a third one that has
/// the texts of both.
struct Translation {
    /// None until the state translates a key.
    interner: Option<Interner>,
    sides: [Side; 2],
}

/// The keys of one dictionary in the third one.
struct Side {
    progress: Progress,
    keys: AcVec<i32>,
}

impl Translation {
    fn new(allocator: &QdbAllocator) -> Self {
        let side = || Side {
            progress: Progress::new(allocator),
            keys: AcVec::new_in(allocator.clone()),
        };
        Self { interner: None, sides: [side(), side()] }
    }

    /// Brings the translation up to the dictionaries of a batch of `rows` rows, and
    /// tells whether it has all their keys: it waits until as many rows came by as
    /// make up for it, so that it at most doubles the time of a query that ends
    /// then.
    fn follow(&mut self, symbols: [&Symbols; 2], rows: usize) -> KernelResult<bool> {
        if !symbols.iter().all(|symbols| symbols.is_stable()) {
            return Ok(false);
        }
        let is_of = |(side, symbols): (&Side, &Symbols)| {
            side.progress.symbols.is_none() || side.progress.is_of(symbols, false)
        };
        if !self.sides.iter().zip(symbols).all(is_of) {
            let allocator = self.sides[0].keys.allocator().clone();
            *self = Self::new(&allocator);
        }
        let (mut missing, mut count) = (0, 0);
        for (side, symbols) in self.sides.iter_mut().zip(symbols) {
            side.progress.symbols = Some(*symbols);
            missing += side.progress.missing();
            count += side.progress.count;
        }
        if missing > 0
            && (count + missing > MAX_TRANSLATED
                || !self.sides[0]
                    .progress
                    .is_worth(rows, missing * TRANSLATION_ROWS))
        {
            return Ok(false);
        }
        let interner = match &mut self.interner {
            Some(interner) => interner,
            none => none.insert(Interner::new(Dictionary::new(
                self.sides[0].keys.allocator(),
            )?)),
        };
        for side in &mut self.sides {
            side.complete(interner)?;
        }
        Ok(true)
    }
}

impl Side {
    fn complete(&mut self, interner: &mut Interner) -> KernelResult<()> {
        let Self { progress, keys } = self;
        loop {
            // SAFETY: the dictionary is that of the current batch.
            let slots = unsafe { progress.next(GROUP) }?;
            let Some(symbols) = progress.symbols.filter(|_| !slots.is_empty()) else {
                return Ok(());
            };
            let mut texts = [None; GROUP];
            for (text, slot) in texts.iter_mut().zip(slots.clone()) {
                // SAFETY: as above; the dictionary holds UTF-16.
                *text = unsafe {
                    let view = symbols.text(key_of(slot))?;
                    (!view.is_null()).then(|| Utf16::bytes(view.units::<Utf16>()))
                };
            }
            let count = progress.count.max(slots.end);
            keys.resize(count, NULL_KEY)?;
            interner.intern_all(&texts[..slots.len()], &mut keys[slots])?;
            progress.count = count;
        }
    }
}

impl<const NEGATED: bool> PreparedKernel for EqualSymbols<NEGATED> {
    type Scratch = Translation;

    fn scratch(&self, allocator: &QdbAllocator) -> KernelResult<Translation> {
        Ok(Translation::new(allocator))
    }

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        translation: &mut Translation,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let (a, b) = (args.get(0)?, args.get(1)?);
        if let (Some(a_symbols), Some(b_symbols)) = (a.symbols(), b.symbols()) {
            if a_symbols.is_same(b_symbols) && a_symbols.is_unique() {
                let count = a_symbols.count().max(b_symbols.count());
                return map2_by_width!(i32, i32 => u8, cx, a, b, out, |a, b| {
                    is_same(a, b, count) ^ Mask::splat(NEGATED)
                });
            }
            if translation.follow([a_symbols, b_symbols], cx.rows)? {
                let [a_side, b_side] = &translation.sides;
                let (a_slots, b_slots) = (a_side.progress.slots(), b_side.progress.slots());
                let (a_keys, b_keys) = (a_side.keys.as_slice(), b_side.keys.as_slice());
                return kernels::map2(
                    cx,
                    a,
                    b,
                    out,
                    #[inline(always)]
                    |a: V<i32>, b: V<i32>| {
                        let all = Mask::splat(true);
                        let a: V<i32> = gather(a_keys, a_slots.of(a).cast::<usize>(), all);
                        let b: V<i32> = gather(b_keys, b_slots.of(b).cast::<usize>(), all);
                        boolean(a.simd_eq(b) ^ Mask::splat(NEGATED))
                    },
                );
            }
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

const fn is_null_number_fn<const TAG: u8>(is_negated: bool) -> KernelFn {
    if is_negated {
        is_null_number::<TAG, true>
    } else {
        is_null_number::<TAG, false>
    }
}

/// Vectorized NULL check for `EQ_SYMBOL_LONG` when the text operand is a constant NULL.
fn is_null_number<const TAG: u8, const NEGATED: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    let integers = match TAG {
        tag::BYTE => Integers::Byte { has_null: false },
        tag::SHORT => Integers::Short { has_null: false },
        tag::INT => Integers::Int,
        _ => Integers::Long,
    };
    let test = if NEGATED { Test::NotEqual } else { Test::Equal };
    ranges::compare(cx, args.get(1)?, integers, test, None, out)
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

/// The hand of a state on the dictionary of its execution.
struct Keys {
    /// None until the first batch of a state that shares no dictionary.
    interner: Option<Interner>,
    allocator: QdbAllocator,
}

impl PreparedKernel for Intern {
    type Scratch = Keys;

    fn scratch(&self, allocator: &QdbAllocator) -> KernelResult<Keys> {
        Ok(Keys { interner: None, allocator: allocator.clone() })
    }

    fn open(&self, keys: &mut Keys, services: &Services) -> KernelResult<()> {
        keys.interner = services.dictionary.cloned().map(Interner::new);
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, keys: &mut Keys, out: &mut Vector) -> KernelResult<()> {
        // the dictionary grows with the query's data, so a query that has no memory for it
        // learns which cast to blame
        let position = cx.failures.position();
        intern(cx, args, keys, out).map_err(|error| error.at(position))
    }
}

/// Writes the keys of the texts of the selected rows.
fn intern(cx: &mut Cx, args: &Args, keys: &mut Keys, out: &mut Vector) -> KernelResult<()> {
    let interner = match &mut keys.interner {
        Some(interner) => interner,
        none => none.insert(Interner::new(Dictionary::new(&keys.allocator)?)),
    };
    let a = args.get(0)?;
    let texts = a.per_row::<View>(cx.rows)?;
    let text_at = |row| {
        let text = texts.at(row);
        // SAFETY: the operand is a STRING of the current batch, and the row is
        // selected.
        (!text.is_null()).then(|| Utf16::bytes(unsafe { text.units::<Utf16>() }))
    };
    if a.is_scalar() {
        let failures = &*cx.failures;
        let has_live_row = match cx.sel {
            Sel::All(rows) => (0..rows).any(|row| !failures.is_failed(row)),
            Sel::Rows(rows) => rows.iter().any(|&row| !failures.is_failed(row as usize)),
        };
        if has_live_row {
            out.set_scalar(match text_at(0) {
                Some(units) => interner.intern(units)?,
                None => nulls::INT,
            })?;
        } else {
            out.set_scalar(nulls::INT)?;
        }
    } else {
        let failures = &*cx.failures;
        let text_at = |row| (!failures.is_failed(row)).then(|| text_at(row)).flatten();
        let out = out.dense::<i32>(cx.rows)?;
        match cx.sel {
            Sel::All(rows) => {
                for from in (0..rows).step_by(GROUP) {
                    let rows = from..rows.min(from + GROUP);
                    intern_rows(interner, rows, text_at, out)?;
                }
            }
            Sel::Rows(rows) => {
                for rows in rows.chunks(GROUP) {
                    let rows = rows.iter().map(|&row| row as usize);
                    intern_rows(interner, rows, text_at, out)?;
                }
            }
        }
    }
    out.set_symbols(Some(Symbols::of(interner.dictionary())));
    Ok(())
}

/// Writes the keys of the texts of `rows`, at most [`GROUP`] of them, to `out`.
#[inline(always)]
fn intern_rows<'a>(
    interner: &mut Interner,
    rows: impl Iterator<Item = usize> + Clone,
    text_at: impl Fn(usize) -> Option<&'a [u8]>,
    out: &mut [i32],
) -> KernelResult<()> {
    let mut texts = [None; GROUP];
    let mut count = 0;
    for (text, row) in texts.iter_mut().zip(rows.clone()) {
        *text = text_at(row);
        count += 1;
    }
    let mut keys = [NULL_KEY; GROUP];
    interner.intern_all(&texts[..count], &mut keys[..count])?;
    for (row, key) in rows.zip(keys) {
        if let Some(out) = out.get_mut(row) {
            *out = key;
        }
    }
    Ok(())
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

    #[test]
    fn scalar_intern_skips_dictionary_insert_when_all_rows_failed() {
        use crate::allocator::TestAllocatorState;
        use crate::kernel::expr::symbols::Dictionaries;
        use crate::kernel::expr::tests::layouts::utf16;
        use crate::kernel::expr::tests::{fixed, state_on, Writer};
        use crate::kernel::simd::Tier;
        use std::sync::Arc;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut w = Writer::default();
        let bad = w.column(0, SqlType::CHAR);
        let parsed = w.call("CAST", SqlType::LONG, &[bad]);
        let zero = w.long(0);
        let cond = w.call("EQ_LONG", SqlType::BOOLEAN, &[parsed, zero]);
        let ok_str = w.constant(SqlType::STRING, &utf16("ok"));
        let ok_sym = w.call("CAST", SqlType::SYMBOL, &[ok_str]);
        let poison_str = w.constant(SqlType::STRING, &utf16("poison"));
        let poison_sym = w.call("CAST", SqlType::SYMBOL, &[poison_str]);
        let case = w.call("CASE", SqlType::SYMBOL, &[cond, ok_sym, poison_sym]);
        w.root(case);

        let mut s = state_on(&w, Tier::detect(), &tas);
        let dicts = Arc::try_new_in(
            Dictionaries::new(s.program(), &alloc).unwrap(),
            alloc.clone(),
        )
        .unwrap();
        s.share(Arc::clone(&dicts));
        s.open().unwrap();

        // Every row fails `CAST(CHAR AS LONG)` before the ELSE arm runs scalar `INTERN`.
        let chars = [b'!' as u16; 3];
        // SAFETY: `chars` outlives `evaluate`.
        unsafe { s.evaluate(&[fixed(SqlType::CHAR, &chars)], chars.len()) }.unwrap();
        assert_eq!(s.errors().len(), 3);
        let dict = dicts.of_cast(poison_sym).unwrap();
        assert_eq!(
            dict.directory().count(),
            0,
            "all-failed rows must not pollute shared dictionary"
        );
    }
}
