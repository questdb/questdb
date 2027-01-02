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

//! `SWITCH`: CASE k WHEN v THEN ..,
//! which reads its key once and evaluates the arm of the key alone.
//!
//! The lowering writes it as `CHOOSE(SWITCH_KEY(k, v...), arms...)`:
//! `SWITCH_KEY` looks the key up among the WHEN values, constants of the key's
//! type, and returns the number of the first that equals it, or -1.
//!
//! A program stores a decimal key in the digits its values have, see
//! [`digits`](crate::kernel::expr::ops::decimal::digits), and the constants of its type in
//! those of the type. The preparation converts the constants, so that no row pays for it: the
//! key compares in its own storage, whatever the constants need.
//!
//! Two values are equal as `=` compares them: doubles within the tolerance are,
//! and every double that is not finite is NULL, a value like any other. The
//! lowering looks a FLOAT up as a DOUBLE.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::Fault;
use crate::kernel::expr::ops::blocks::{self, Cell, Words};
use crate::kernel::expr::ops::conditional::chosen_mode;
use crate::kernel::expr::ops::decimal::operand::{Cells, Class, Stored};
use crate::kernel::expr::ops::decimal::wide::I256;
use crate::kernel::expr::ops::kernels::{map1, splat, V};
use crate::kernel::expr::ops::membership::{filled, words, Word};
use crate::kernel::expr::ops::sets::{DoubleMap, TextMap, WideMap, WordMap, MAX_LISTED};
use crate::kernel::expr::ops::text::{kernels as text, text_arg};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::prepared::{
    PrepareFn, Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx,
};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Mode, Op, Scope};
use crate::kernel::expr::types::{null_bytes, tag, SqlType};
use crate::kernel::expr::vector::{Value, Vector};
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View};
use std::simd::cmp::SimdPartialEq;
use std::simd::Select;

pub(super) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    match raw.name {
        "CHOOSE" => choose(raw, cx, conversions),
        "SWITCH_KEY" => switch_key(raw, cx, conversions),
        _ => Ok(None),
    }
}

/// The arms convert to the type of the call as those of a CASE do.
fn choose(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let has_else = raw.imms.first() == Some(&1);
    if raw.args.len() < 2 + has_else as usize || cx.arg_type(raw, 0)? != SqlType::INT {
        return Err(KernelError::invalid("CHOOSE takes an INT and its values"));
    }
    if null_bytes(raw.ty).is_none() {
        return Ok(None);
    }
    convert_arg(raw, cx, 0, SqlType::INT, Mode::Implicit, conversions)?;
    for index in 1..raw.args.len() {
        let mode = chosen_mode(cx.arg_type(raw, index)?, raw.ty);
        convert_arg(raw, cx, index, raw.ty, mode, conversions)?;
    }
    Ok(Some(Op::Choose { has_else }))
}

fn switch_key(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.args.len() < 2 || raw.ty != SqlType::INT {
        return Ok(None);
    }
    let mut ty = cx.arg_type(raw, 0)?;
    let prepare: PrepareFn = match ty.tag() {
        tag::BOOLEAN => prepare_booleans,
        tag::BYTE | tag::GEOBYTE => prepare_words::<i8>,
        tag::SHORT | tag::GEOSHORT => prepare_words::<i16>,
        tag::CHAR => prepare_words::<u16>,
        tag::INT | tag::IPV4 | tag::GEOINT => prepare_words::<i32>,
        tag::LONG | tag::DATE | tag::TIMESTAMP | tag::GEOLONG => prepare_words::<i64>,
        tag::DOUBLE => prepare_doubles,
        tag::UUID | tag::LONG128 | tag::INTERVAL => prepare_wide::<2>,
        tag::LONG256 => prepare_wide::<4>,
        tag::DECIMAL8 => prepare_decimals::<i8>,
        tag::DECIMAL16 => prepare_decimals::<i16>,
        tag::DECIMAL32 => prepare_decimals::<i32>,
        tag::DECIMAL64 => prepare_decimals::<i64>,
        tag::DECIMAL128 => prepare_wide_decimals::<2>,
        tag::DECIMAL256 => prepare_wide_decimals::<4>,
        tag::STRING => prepare_texts::<Utf16>,
        tag::VARCHAR => prepare_texts::<Utf8>,
        tag::SYMBOL => {
            ty = SqlType::STRING;
            prepare_texts::<Utf16>
        }
        _ => return Ok(None),
    };
    for index in 0..raw.args.len() {
        let arg = cx.arg(raw, index)?;
        // the preparation converts a decimal of any digits
        let is_when = arg.ty.has_bits_of(ty)
            || ty.is_decimal()
                && arg.ty.is_decimal()
                && arg.ty.decimal_scale() == ty.decimal_scale();
        if index > 0 && (arg.scope == Scope::Row || !is_when) {
            return Ok(None);
        }
        if ty.is_text() && !text_arg(raw, cx, index, ty, conversions)? {
            return Ok(None);
        }
    }
    Ok(Some(Op::Prepared(Preparer::new(
        prepare,
        SetupArgs::from(1),
    ))))
}

/// The key of a BOOLEAN, where `== 1` is true and every other byte is false.
struct BooleanSwitch {
    on_false: i32,
    on_true: i32,
}

fn prepare_booleans(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let whens = whens::<u8>(cx, args)?;
    let on_false = whens
        .iter()
        .position(|&v| v != 1)
        .map_or(-1, |at| at as i32);
    let on_true = whens
        .iter()
        .position(|&v| v == 1)
        .map_or(-1, |at| at as i32);
    Ok(Prepared::new(
        BooleanSwitch { on_false, on_true },
        cx.allocator,
    )?)
}

impl PreparedKernel for BooleanSwitch {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let (on_false, on_true) = (self.on_false, self.on_true);
        map1(
            cx,
            args.get(0)?,
            out,
            #[inline(always)]
            move |keys: V<u8>| {
                keys.simd_eq(splat(1))
                    .cast::<i32>()
                    .select(splat(on_true), splat(on_false))
            },
        )
    }
}

/// The key of an integer type.
enum WordSwitch<T> {
    /// At most [`MAX_LISTED`] arms, whose values compare with every key.
    Few(AcVec<T>),
    Many(WordMap),
}

/// The WHEN values, which are of the key's type.
fn whens<T: Value>(cx: &SetupCx, args: &Args) -> KernelResult<AcVec<T>> {
    let mut whens = AcVec::with_capacity_in(args.len(), cx.allocator.clone())?;
    for index in 1..args.len() {
        whens.push(args.get(index)?.first::<T>()?)?;
    }
    Ok(whens)
}

/// The WHEN values, decimals of any digits, in the storage of the key. One that it does not
/// hold equals no key, as the smallest number with more digits than a key, which it holds.
fn decimal_whens<T: Stored>(cx: &SetupCx, args: &Args) -> KernelResult<AcVec<T>> {
    let beyond = T::of(I256::pow10(args.ty(0)?.decimal_precision()));
    let mut whens = AcVec::with_capacity_in(args.len(), cx.allocator.clone())?;
    for index in 1..args.len() {
        let value: I256 = Cells::of(args, index)?.at(0);
        let when = T::of(value);
        whens.push(if when.to::<I256>() == value {
            when
        } else {
            beyond
        })?;
    }
    Ok(whens)
}

fn prepare_words<T: Word>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    word_switch(cx, whens::<T>(cx, args)?)
}

fn prepare_decimals<T: Word + Stored>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    word_switch(cx, decimal_whens::<T>(cx, args)?)
}

fn word_switch<T: Word>(cx: &SetupCx, whens: AcVec<T>) -> Result<Prepared, Fault> {
    let kernel = if whens.len() <= MAX_LISTED {
        WordSwitch::Few(whens)
    } else {
        WordSwitch::Many(WordMap::new(words(&whens)?)?)
    };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

impl<T: Word> PreparedKernel for WordSwitch<T> {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let keys = args.get(0)?;
        match self {
            // `switch_key` takes no list without values
            Self::Few(whens) => match whens.len() {
                ..=4 => position::<T, 4>(cx, keys, filled(whens), out),
                5..=8 => position::<T, 8>(cx, keys, filled(whens), out),
                _ => position::<T, MAX_LISTED>(cx, keys, filled(whens), out),
            },
            Self::Many(arms) => map1(
                cx,
                keys,
                out,
                #[inline(always)]
                |keys: V<T>| arms.get(T::widen(keys)),
            ),
        }
    }
}

fn position<T: Word, const N: usize>(
    cx: &Cx,
    keys: &Vector,
    whens: [T; N],
    out: &mut Vector,
) -> KernelResult<()> {
    map1(
        cx,
        keys,
        out,
        #[inline(always)]
        move |keys| T::position(keys, whens),
    )
}

/// The key of a DOUBLE.
struct DoubleSwitch(DoubleMap);

fn prepare_doubles(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    Ok(Prepared::new(
        DoubleSwitch(DoubleMap::new(whens(cx, args)?)?),
        cx.allocator,
    )?)
}

impl PreparedKernel for DoubleSwitch {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let Self(arms) = self;
        map1(
            cx,
            args.get(0)?,
            out,
            #[inline(always)]
            |keys: V<f64>| arms.get(keys),
        )
    }
}

/// The key of `N` words.
struct WideSwitch<const N: usize>(WideMap<N>);

fn prepare_wide<const N: usize>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault>
where
    [u64; N]: Cell<Lanes = Words<N>>,
{
    Ok(Prepared::new(
        WideSwitch(WideMap::<N>::new(whens(cx, args)?)?),
        cx.allocator,
    )?)
}

fn prepare_wide_decimals<const N: usize>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault>
where
    [u64; N]: Cell<Lanes = Words<N>> + Stored,
{
    Ok(Prepared::new(
        WideSwitch(WideMap::<N>::new(decimal_whens(cx, args)?)?),
        cx.allocator,
    )?)
}

impl<const N: usize> PreparedKernel for WideSwitch<N>
where
    [u64; N]: Cell<Lanes = Words<N>>,
{
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let Self(arms) = self;
        blocks::map::<[u64; N], i32, 1>(
            cx,
            [args.get(0)?],
            out,
            #[inline(always)]
            |[keys]| arms.get(&keys),
        )
    }
}

/// The key of a text.
struct TextSwitch<E>(TextMap<E>);

fn prepare_texts<E: Encoding>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let whens = whens::<View>(cx, args)?;
    // SAFETY: the preparation evaluated the values, in the encoding the program
    // converted them to.
    let arms = unsafe { TextMap::<E>::new(&whens, cx.allocator) }?;
    Ok(Prepared::new(TextSwitch(arms), cx.allocator)?)
}

impl<E: Encoding> PreparedKernel for TextSwitch<E> {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let Self(arms) = self;
        text::map1(
            cx,
            args.get(0)?,
            out,
            #[inline(always)]
            // SAFETY: the loop hands over the views of selected rows, in the
            // encoding the program converted the key to.
            |views| unsafe { arms.get(views) },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::tests::{fixed, state_on, values, Writer};
    use crate::kernel::simd::Tier;

    #[test]
    fn boolean_switch_treats_only_one_as_true() {
        let tas = TestAllocatorState::new();
        let mut w = Writer::default();
        let col = w.column(0, SqlType::BOOLEAN);
        let when_true = w.constant(SqlType::BOOLEAN, &[1u8]);
        let when_false = w.constant(SqlType::BOOLEAN, &[0u8]);
        let key = w.call("SWITCH_KEY", SqlType::INT, &[col, when_true, when_false]);
        w.root(key);
        let mut s = state_on(&w, Tier::detect(), &tas);
        s.open().unwrap();
        // Non-canonical bytes `2` and `255` must be treated as false (arm 1), only `1` as true (arm 0).
        let input = [0u8, 1, 2, 255];
        // SAFETY: `input` outlives `evaluate`.
        unsafe { s.evaluate(&[fixed(SqlType::BOOLEAN, &input)], input.len()) }.unwrap();
        assert_eq!(
            values::<i32>(&s.outputs()[0], input.len()),
            vec![1, 0, 1, 1]
        );
    }
}
