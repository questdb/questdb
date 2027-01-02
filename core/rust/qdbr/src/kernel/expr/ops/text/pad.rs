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

//! LPAD and RPAD, which bring a text to a length: they
//! repeat a fill before or after a shorter one, and cut a longer one. LPAD
//! keeps the start of a longer text, RPAD its end.

use std::marker::PhantomData;

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::Fault;
use crate::kernel::expr::ops::text::kernels::{compute_on, RowView};
use crate::kernel::expr::ops::text::units::{copy_units, store, Units};
use crate::kernel::expr::ops::text::utf::{char_offset, count_chars, is_utf8_on};
use crate::kernel::expr::ops::text::{is_constant, limit_of, text_arg, LimitedFunction};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{PerRow, Vector};
use crate::kernel::expr::view::{Utf16, Utf8, View};
use crate::kernel::simd::Simd as Isa;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let is_left = match raw.name {
        "LPAD" => true,
        "RPAD" => false,
        _ => return Ok(None),
    };
    let has_fill = raw.args.len() == 3;
    if raw.args.len() != 2 && !has_fill {
        return Ok(None);
    }
    let is_utf8 = match raw.ty.tag() {
        tag::STRING => false,
        tag::VARCHAR => true,
        _ => return Ok(None),
    };
    if !text_arg(raw, cx, 0, raw.ty, conversions)? {
        return Ok(None);
    }
    convert_arg(raw, cx, 1, SqlType::INT, Mode::Implicit, conversions)?;
    if has_fill && !text_arg(raw, cx, 2, raw.ty, conversions)? {
        return Ok(None);
    }
    limit_of(raw.name, raw.imms, raw.args.len())?;
    let run: KernelFn = match (is_left, is_utf8) {
        (true, false) => pad::<Utf16, true>,
        (true, true) => pad::<Utf8, true>,
        (false, false) => pad::<Utf16, false>,
        (false, true) => pad::<Utf8, false>,
    };
    let kernel = Kernel::new(run, true);
    // Java reads the fill of a constant VARCHAR before the length
    let is_reversed = is_utf8 && has_fill && is_constant(raw, cx, 0)? && !is_constant(raw, cx, 2)?;
    Ok(Some(if is_reversed {
        Op::Reversed(kernel)
    } else {
        Op::Kernel(kernel)
    }))
}

/// An encoding whose texts a pad measures and cuts.
trait Padded: Units {
    const IS_UTF8: bool;

    /// The characters of `text`, or `None` when it is malformed.
    fn length<S: Isa>(simd: S, text: &[Self::Unit], is_ascii: bool) -> Option<usize>;

    /// The offset of character `index` of `text`, which is not malformed.
    fn offset(text: &[Self::Unit], is_ascii: bool, index: usize) -> usize;
}

impl Padded for Utf16 {
    const IS_UTF8: bool = false;

    #[inline(always)]
    fn length<S: Isa>(_: S, text: &[[u8; 2]], _: bool) -> Option<usize> {
        Some(text.len())
    }

    #[inline(always)]
    fn offset(_: &[[u8; 2]], _: bool, index: usize) -> usize {
        index
    }
}

impl Padded for Utf8 {
    const IS_UTF8: bool = true;

    /// `Utf8s.validateUtf8`: a character outside of the basic plane is one.
    #[inline(always)]
    fn length<S: Isa>(simd: S, text: &[u8], is_ascii: bool) -> Option<usize> {
        if is_ascii || text.is_ascii() {
            return Some(text.len());
        }
        is_utf8_on(simd, text).then(|| count_chars(text))
    }

    #[inline(always)]
    fn offset(text: &[u8], is_ascii: bool, index: usize) -> usize {
        if is_ascii {
            return index;
        }
        char_offset(text, index)
    }
}

struct PadRow<'a, E, const LEFT: bool> {
    texts: PerRow<'a, View>,
    lengths: PerRow<'a, i32>,
    fills: PerRow<'a, View>,
    limit: i32,
    function: LimitedFunction,
    encoding: PhantomData<E>,
}

impl<E: Padded, const LEFT: bool> RowView for PadRow<'_, E, LEFT> {
    #[inline(always)]
    fn view<S: Isa>(&mut self, simd: S, row: usize, arena: &mut Arena) -> Result<View, Fault> {
        let (text, length, fill) = (self.texts.at(row), self.lengths.at(row), self.fills.at(row));
        let Ok(target) = usize::try_from(length) else {
            return Ok(View::NULL);
        };
        if text.is_null() || fill.is_empty() {
            return Ok(View::NULL);
        }
        if length > self.limit {
            return Err(self.function.breach(self.limit, length));
        }
        // SAFETY: `compute_on` asks for selected rows, and the program
        // converted the operands to the encoding.
        let (units, fill_units) = unsafe { (text.units::<E>(), fill.units::<E>()) };
        let is_ascii = text.is_ascii();
        let characters = E::length(simd, units, is_ascii);
        if let Some(characters) = characters.filter(|&count| count >= target) {
            if LEFT {
                return Ok(text.first::<E>(E::offset(units, is_ascii, target)));
            }
            let from = E::offset(units, is_ascii, characters - target);
            return Ok(View::text::<E>(&units[from..], is_ascii)?);
        }
        // a malformed text counts as -1 characters, as does a malformed
        // fill, of which that leaves none
        let missing = characters.map_or(target + 1, |count| target - count);
        let fill_size = match E::length(simd, fill_units, fill.is_ascii()) {
            Some(1) => missing * fill_units.len(),
            Some(count) => {
                missing / count * fill_units.len()
                    + E::offset(fill_units, fill.is_ascii(), missing % count)
            }
            None => 0,
        };
        let size = units.len() + fill_size;
        Ok(store::<E>(
            arena,
            size + FILL,
            #[inline(always)]
            |to| {
                let (text_at, fill_at) = if LEFT {
                    (fill_size, 0)
                } else {
                    (0, units.len())
                };
                // the text goes over what the fill has too much
                repeat(fill_units, &mut to[fill_at..], fill_size);
                copy_units::<E>(units, &mut to[text_at..][..units.len()]);
                (size, is_ascii && fill.is_ascii())
            },
        )?)
    }
}

fn pad<E: Padded, const LEFT: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    let (a, b) = (args.get(0)?, args.get(1)?);
    let texts = a.per_row::<View>(cx.rows)?;
    let lengths = b.per_row::<i32>(cx.rows)?;
    let has_fill = args.len() == 3;
    let space = [E::of_ascii(b' ')];
    let (fills, is_fill_shared) = if has_fill {
        let c = args.get(2)?;
        (c.per_row::<View>(cx.rows)?, c.is_scalar())
    } else {
        (PerRow::Shared(View::text::<E>(&space, true)?), true)
    };
    let limit = limit_of("a pad", cx.imms, args.len())?;
    let function = LimitedFunction::pad(LEFT, E::IS_UTF8, has_fill);
    compute_on(
        cx,
        a.is_scalar() && b.is_scalar() && is_fill_shared,
        out,
        PadRow::<E, LEFT> {
            texts,
            lengths,
            fills,
            limit,
            function,
            encoding: PhantomData,
        },
    )
}

/// The units [`repeat`] writes at once.
const FILL: usize = 16;

/// Fills the first `len` units of `to` with `pattern`, over and over. `to` has
/// [`FILL`] units more, which then hold anything.
#[inline(always)]
fn repeat<U: Copy>(pattern: &[U], to: &mut [U], len: usize) {
    if let [unit] = pattern {
        let (blocks, _) = to.as_chunks_mut::<FILL>();
        for block in blocks.iter_mut().take(len.div_ceil(FILL)) {
            *block = [*unit; FILL];
        }
        return;
    }
    let to = &mut to[..len];
    let mut done = pattern.len().min(to.len());
    to[..done].copy_from_slice(&pattern[..done]);
    // each copy doubles what the next one copies
    while done > 0 && done < to.len() {
        let count = done.min(to.len() - done);
        to.copy_within(..count, done);
        done += count;
    }
}

impl LimitedFunction {
    /// The function with the signature of these operands.
    fn pad(is_left: bool, is_utf8: bool, has_fill: bool) -> Self {
        match (is_left, is_utf8, has_fill) {
            (true, false, false) => Self::Lpad,
            (true, false, true) => Self::LpadFill,
            (true, true, false) => Self::LpadVarchar,
            (true, true, true) => Self::LpadVarcharFill,
            (false, false, false) => Self::Rpad,
            (false, false, true) => Self::RpadFill,
            (false, true, false) => Self::RpadVarchar,
            (false, true, true) => Self::RpadVarcharFill,
        }
    }
}
