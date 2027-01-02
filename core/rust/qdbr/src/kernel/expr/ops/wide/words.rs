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

//! The comparisons of values of several words, the operations that build a
//! value from words, and the equality of a UUID or a LONG256 with a text.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::Fault;
use crate::kernel::expr::ops::blocks::{self, each_word, equal, is_null, Cell, Lanes64, Words};
use crate::kernel::expr::ops::kernels::{boolean, splat, LANES, V};
use crate::kernel::expr::ops::text::number::inconvertible_text;
use crate::kernel::expr::ops::text::text_arg;
use crate::kernel::expr::ops::text::units::Units;
use crate::kernel::expr::ops::wide::text::{long256_words, read, units, uuid_words};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::prepared::{Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx};
use crate::kernel::expr::program::{flags, Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op, Scope};
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::{PerRow, Vector};
use crate::kernel::expr::view::{Utf16, Utf8, View};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::SimdInt;
use std::simd::{Mask, Select};

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

const NULL: u64 = nulls::LONG as u64;
/// NULL of UUID.
const NULL_UUID: [u64; 2] = [NULL; 2];

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let is_negated = raw.flags & flags::NEGATED != 0;
    let pick = |plain: KernelFn, complement: KernelFn| if is_negated { complement } else { plain };
    // the operands, all of one type
    let (ty, count, run) = match raw.name {
        "EQ_UUID" => (SqlType::UUID, 2, pick(eq::<2, false>, eq::<2, true>)),
        "EQ_LONG128" => (SqlType::LONG128, 2, pick(eq::<2, false>, eq::<2, true>)),
        "EQ_LONG256" => (SqlType::LONG256, 2, pick(eq::<4, false>, eq::<4, true>)),
        "LT_LONG256" => (SqlType::LONG256, 2, pick(lt::<false>, lt::<true>)),
        "ADD_LONG256" => (SqlType::LONG256, 2, add as KernelFn),
        "TO_UUID" | "TO_LONG128" => (SqlType::LONG, 2, of_words::<2> as KernelFn),
        "TO_LONG256" => (SqlType::LONG, 4, of_words::<4> as KernelFn),
        "EQ_UUID_STR" => return eq_uuid_text(raw, cx, is_negated, conversions),
        "EQ_LONG256_STR" => return eq_long256_text(raw, cx, conversions),
        _ => return Ok(None),
    };
    if raw.args.len() != count {
        return Ok(None);
    }
    for index in 0..count {
        convert_arg(raw, cx, index, ty, Mode::Implicit, conversions)?;
    }
    Ok(Some(Op::Kernel(Kernel::new(run, false))))
}

fn eq_uuid_text(
    raw: &RawInstr,
    cx: &Context,
    is_negated: bool,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.args.len() != 2 {
        return Ok(None);
    }
    convert_arg(raw, cx, 0, SqlType::UUID, Mode::Implicit, conversions)?;
    let is_utf8 = cx.arg_type(raw, 1)?.tag() == tag::VARCHAR;
    let encoding = if is_utf8 {
        SqlType::VARCHAR
    } else {
        SqlType::STRING
    };
    if !text_arg(raw, cx, 1, encoding, conversions)? {
        return Ok(None);
    }
    let run: KernelFn = match (is_utf8, is_negated) {
        (true, false) => eq_uuid::<Utf8, false>,
        (true, true) => eq_uuid::<Utf8, true>,
        (false, false) => eq_uuid::<Utf16, false>,
        (false, true) => eq_uuid::<Utf16, true>,
    };
    Ok(Some(Op::Kernel(Kernel::new(run, false))))
}

fn eq_long256_text(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    // the overload takes no text that changes from row to row
    if raw.args.len() != 2 || cx.arg(raw, 1)?.scope == Scope::Row {
        return Ok(None);
    }
    convert_arg(raw, cx, 0, SqlType::LONG256, Mode::Implicit, conversions)?;
    if !text_arg(raw, cx, 1, SqlType::STRING, conversions)? {
        return Ok(None);
    }
    Ok(Some(Op::Prepared(Preparer::new(
        prepare_long256,
        SetupArgs::at(1),
    ))))
}

/// The BOOLEAN of a comparison, or of its complement.
#[inline(always)]
fn result<const NEGATED: bool>(is_equal: Lanes64) -> V<u8> {
    boolean(is_equal ^ Mask::splat(NEGATED))
}

fn eq<const N: usize, const NEGATED: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()>
where
    [u64; N]: Cell<Lanes = Words<N>>,
{
    blocks::map::<[u64; N], u8, 2>(
        cx,
        [args.get(0)?, args.get(1)?],
        out,
        #[inline(always)]
        |[a, b]| result::<NEGATED>(equal(a, b)),
    )
}

/// `Long256Util.compare`: the words compare unsigned, the highest first. NULL
/// is neither less nor greater than any value, nor equal to it.
fn lt<const NEGATED: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    blocks::map::<[u64; 4], u8, 2>(
        cx,
        [args.get(0)?, args.get(1)?],
        out,
        #[inline(always)]
        |[a, b]| {
            let mut is_less = Mask::splat(false);
            for (&a, &b) in a.iter().zip(&b) {
                is_less = a.simd_lt(b) | a.simd_eq(b) & is_less;
            }
            boolean((is_less ^ Mask::splat(NEGATED)) & !is_null(a) & !is_null(b))
        },
    )
}

/// `Long256Impl.add`: the sum of 256 bits, which wraps, or NULL.
fn add(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    blocks::map::<[u64; 4], [u64; 4], 2>(
        cx,
        [args.get(0)?, args.get(1)?],
        out,
        #[inline(always)]
        |[a, b]| {
            let is_null = is_null(a) | is_null(b);
            let mut sum = a;
            let mut carries = Lanes64::splat(false);
            each_word::<4>(
                #[inline(always)]
                |word| {
                    // the lowest word is the first
                    let word = 3 - word;
                    let partial = a[word] + b[word];
                    // a mask is minus one in its lanes
                    let total = partial - carries.to_simd().cast::<u64>();
                    carries = partial.simd_lt(a[word]) | carries & partial.simd_eq(splat(u64::MAX));
                    sum[word] = is_null.select(splat(NULL), total);
                },
            );
            sum
        },
    )
}

/// The value of `N` words, the lowest first.
fn of_words<const N: usize>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()>
where
    [u64; N]: Cell<Lanes = Words<N>>,
{
    let mut words = [args.get(0)?; N];
    for (index, word) in words.iter_mut().enumerate() {
        *word = args.get(index)?;
    }
    blocks::map::<u64, [u64; N], N>(
        cx,
        words,
        out,
        #[inline(always)]
        |words| words,
    )
}

/// The words a text compares as with a UUID, or `None` when it is no UUID and
/// equals none, not even NULL. A NULL text is the NULL UUID, and so is a
/// VARCHAR that is no UTF-8, which Java reads as a NULL text.
#[inline(always)]
fn uuid_of<E: Units>(text: Option<&[E::Unit]>) -> Option<[u64; 2]> {
    let Some(text) = text else {
        return Some(NULL_UUID);
    };
    match uuid_words::<E>(text) {
        [Some(low), Some(high)] => Some([low, high]),
        _ if E::TYPE == SqlType::VARCHAR && !is_utf8(E::bytes(text)) => Some(NULL_UUID),
        _ => None,
    }
}

fn is_utf8(bytes: &[u8]) -> bool {
    std::str::from_utf8(bytes).is_ok()
}

fn eq_uuid<E: Units, const NEGATED: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    let (ids, text) = (args.get(0)?, args.get(1)?);
    if let PerRow::Shared(text) = text.per_row::<View>(cx.rows)? {
        // SAFETY: a value every row shares is a text of the encoding.
        let expected = uuid_of::<E>(unsafe { units::<E>(text) });
        let is_uuid = Lanes64::splat(expected.is_some());
        let expected = <[u64; 2]>::load(&[expected.unwrap_or_default(); LANES]);
        return blocks::map::<[u64; 2], u8, 1>(
            cx,
            [ids],
            out,
            #[inline(always)]
            |[id]| result::<NEGATED>(is_uuid & equal(id, expected)),
        );
    }
    let ids = ids.per_row::<[u64; 2]>(cx.rows)?;
    read::<E, u8>(
        cx,
        args,
        1,
        out,
        #[inline(always)]
        |row, text| Ok((NEGATED != (uuid_of::<E>(text) == Some(ids.at(row)))) as u8),
    )
}

/// The characters before the digits, `0x`, which Java skips without a look.
const PREFIX: usize = 2;

/// `Long256FromCharSequenceDecoder.decode`, which fails on a text that is no
/// number of at most 256 bits.
fn prepare_long256(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let view = args.get(1)?.first::<View>()?;
    // SAFETY: the setup evaluated the text, whose value does not outlive it.
    let expected = match unsafe { units::<Utf16>(view) } {
        None => [NULL; 4],
        Some(text) => {
            long256_words::<Utf16>(text.get(PREFIX..).unwrap_or_default()).ok_or_else(|| {
                inconvertible_text(view, SqlType::STRING, SqlType::STRING, SqlType::LONG256, 0)
            })?
        }
    };
    let is_negated = cx.flags & flags::NEGATED != 0;
    Ok(Prepared::new(
        EqualsLong256 { expected, is_negated },
        cx.allocator,
    )?)
}

struct EqualsLong256 {
    expected: [u64; 4],
    is_negated: bool,
}

impl PreparedKernel for EqualsLong256 {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let expected = <[u64; 4]>::load(&[self.expected; LANES]);
        let is_negated = Mask::splat(self.is_negated);
        blocks::map::<[u64; 4], u8, 1>(
            cx,
            [args.get(0)?],
            out,
            #[inline(always)]
            |[value]| boolean(equal(value, expected) ^ is_negated),
        )
    }
}
