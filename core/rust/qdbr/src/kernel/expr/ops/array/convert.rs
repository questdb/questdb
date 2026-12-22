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

//! The conversions of arrays: from a number, from and to text, and to more
//! dimensions.

use std::marker::PhantomData;

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::array::{
    count, derive, int, to_int, write, write_found, Array, Extent, Int, MAX_DIMS,
};
use crate::kernel::expr::errors::{ErrorKind, RowError};
use crate::kernel::expr::ops::arith::is_finite;
use crate::kernel::expr::ops::array::kernels::{Arrays, Shape};
use crate::kernel::expr::ops::array::number::{self, Unit};
use crate::kernel::expr::ops::array::{check_call, extra};
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View};

pub(in crate::kernel::expr::ops) const FAMILY: Family =
    Family::new(resolve).with_conversions(conversion);

/// A CAST to an array. It reads its operand as Java does: a text as a
/// STRING, a number as a DOUBLE.
fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.name != "CAST" || raw.ty.tag() != tag::ARRAY || raw.args.len() != 1 {
        return Ok(None);
    }
    let source = cx.arg_type(raw, 0)?;
    let (name, run, target): (_, KernelFn, _) = match source.tag() {
        // a value of the type NULL converts as to any other type
        tag::NULL => return Ok(None),
        tag::ARRAY if source == raw.ty => return Ok(Some(Op::Forward)),
        tag::ARRAY => {
            check_call(raw, 1, 1)?;
            let can_fail = source.has_weak_dims() || source.array_dims() > raw.ty.array_dims();
            let kernel = Kernel::new("ARRAY_TO_ARRAY", add_dims, can_fail);
            return Ok(Some(Op::Kernel(kernel)));
        }
        tag::STRING | tag::VARCHAR | tag::SYMBOL | tag::CHAR => {
            ("TEXT_TO_ARRAY", text_to_array, SqlType::STRING)
        }
        _ => ("DOUBLE_TO_ARRAY", double_to_array, SqlType::DOUBLE),
    };
    convert_arg(raw, cx, 0, target, Mode::Implicit, conversions)?;
    Ok(Some(Op::Kernel(Kernel::new(name, run, false))))
}

fn conversion(source: SqlType, conversion: Conversion) -> Option<Op> {
    if source.tag() != tag::ARRAY || !matches!(conversion.mode, Mode::Implicit | Mode::Cast) {
        return None;
    }
    let run: KernelFn = match conversion.target.tag() {
        tag::STRING => array_to_text::<Utf16>,
        tag::VARCHAR => array_to_text::<Utf8>,
        _ => return None,
    };
    Some(Op::Kernel(Kernel::new("ARRAY_TO_TEXT", run, false)))
}

/// An array of one element, NULL for NULL.
fn double_to_array(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = args.get(0)?;
    let numbers = a.per_row::<f64>(cx.rows)?;
    let ty = cx.ty;
    let mut shape = Shape::new(ty.array_dims())?;
    shape.as_mut_slice().fill(to_int(1));
    compute(
        cx,
        a.is_scalar(),
        out,
        #[inline(always)]
        |row, arena| {
            let number = numbers.at(row);
            if !is_finite(number) {
                return Ok(View::NULL);
            }
            Ok(write(arena, ty, shape.as_slice(), |out| {
                out.fill(number);
                Ok(())
            })?)
        },
    )
}

/// The array with as many dimensions of length 1 before its own as the type of
/// the result has more: `DerivedArrayView.prependDimensions`.
fn add_dims(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let arrays = Arrays::of(args, 0, cx.rows)?;
    let position = extra(cx, 1, 0)?;
    let ty = cx.ty;
    let dims = ty.array_dims();
    compute(
        cx,
        args.get(0)?.is_scalar(),
        out,
        #[inline(always)]
        |row, arena| {
            let Some(array) = arrays.at(row)? else {
                return Ok(View::NULL);
            };
            let Some(added) = dims.checked_sub(array.dims()) else {
                let types = [position, array.ty().code() as i64, ty.code() as i64];
                return Err(RowError::new(ErrorKind::ArrayCast, types).into());
            };
            if added == 0 {
                return Ok(arrays.view(row));
            }
            let elements = array.elements_from(0)?;
            derive(
                arena,
                array.ty().with_array_dims(dims),
                #[inline(always)]
                |shape, strides| {
                    shape[..added].fill(to_int(1));
                    strides[..added].fill(to_int(0));
                    shape[added..].copy_from_slice(array.shape());
                    for (dim, stride) in strides[added..].iter_mut().enumerate() {
                        *stride = to_int(array.stride(dim));
                    }
                    let is_contiguous = array.contiguous().is_some();
                    Ok(Some(Extent { elements, is_contiguous }))
                },
            )
        },
    )
}

/// `DoubleArrayParser`: nested brackets or braces, with numbers between commas,
/// which may have quotes. NULL for a text that is no array of as many
/// dimensions as the result, but for an empty one, which may show fewer.
fn text_to_array(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = args.get(0)?;
    let texts = a.per_row::<View>(cx.rows)?;
    let ty = cx.ty;
    compute(
        cx,
        a.is_scalar(),
        out,
        #[inline(always)]
        |row, arena| {
            let text = texts.at(row);
            if text.is_empty() {
                return Ok(View::NULL);
            }
            // SAFETY: `compute` asks for selected rows, and the operand is a
            // STRING.
            let units = unsafe { text.units::<Utf16>() };
            // each number has an end of its own: a comma, a bracket or a quote
            Ok(write_found(
                arena,
                ty,
                units.len() / 2,
                |shape, elements| Ok(parse(units, shape, elements).is_some()),
            )?)
        },
    )
}

/// Where [`parse`] is.
#[derive(Copy, Clone)]
enum State {
    Idle,
    /// In a number that starts at a position.
    Number(usize),
    /// In a number between quotes.
    Quote(usize),
}

/// Reads the array in `text`. A number that nothing ends does not count, as in
/// Java, nor do the elements past those the lengths ask for. Returns `None`
/// for a text without an array of that many dimensions, and for one whose
/// brackets do not match so that Java's parser breaks.
fn parse(text: &[Unit], shape: &mut [Int], elements: &mut [f64]) -> Option<()> {
    let mut reader = Reader {
        text,
        shape,
        elements,
        dims: 0,
        len: 0,
        depth: 0,
        counts: [0; MAX_DIMS],
    };
    let mut state = State::Idle;
    for (at, unit) in text.iter().enumerate() {
        let byte = match *unit {
            [byte, 0] => byte,
            // a character of a number, which then does not parse
            _ => 0xFF,
        };
        state = match (state, byte) {
            (State::Quote(from), b'"') => {
                reader.number(from, at)?;
                State::Idle
            }
            (_, b'"') => State::Quote(at + 1),
            (State::Quote(_), _) => state,
            (_, b'[' | b'{') => {
                reader.open();
                state
            }
            (_, b']' | b'}' | b',') => {
                if let State::Number(from) = state {
                    reader.number(from, at)?;
                }
                if byte != b',' {
                    reader.close()?;
                }
                State::Idle
            }
            (_, b' ' | b'\t' | b'\n' | b'\r') => state,
            (State::Idle, _) => State::Number(at),
            (State::Number(_), _) => state,
        };
    }
    reader.finish()
}

struct Reader<'a> {
    text: &'a [Unit],
    shape: &'a mut [Int],
    elements: &'a mut [f64],
    /// How many of the lengths a closed bracket showed.
    dims: usize,
    /// The numbers so far.
    len: usize,
    /// The brackets that are open, and how many elements each has so far. A
    /// bracket too deep for the array has no count: the text is no array once
    /// it closes.
    depth: usize,
    counts: [usize; MAX_DIMS],
}

impl Reader<'_> {
    fn number(&mut self, from: usize, to: usize) -> Option<()> {
        let value = number::parse(self.text.get(from..to)?)?;
        *self.elements.get_mut(self.len)? = value;
        self.len += 1;
        // a number outside of all brackets breaks Java's parser
        self.count(self.depth.checked_sub(1)?);
        Some(())
    }

    fn count(&mut self, depth: usize) {
        if let Some(count) = self.counts.get_mut(depth) {
            *count += 1;
        }
    }

    fn open(&mut self) {
        if let Some(count) = self.counts.get_mut(self.depth) {
            *count = 0;
        }
        self.depth += 1;
    }

    fn close(&mut self) -> Option<()> {
        self.depth = self.depth.checked_sub(1)?;
        if self.depth > 0 {
            self.count(self.depth - 1);
        }
        let count = *self.counts.get(self.depth)?;
        let length = self.shape.get_mut(self.depth)?;
        // an empty sub-array fits any length, but only before another one
        // shows it
        match int(length) {
            0 => *length = to_int(count),
            observed if observed != count => return None,
            _ => {}
        }
        self.dims = self.dims.max(self.depth + 1);
        Some(())
    }

    fn finish(self) -> Option<()> {
        let is_empty = self.shape[..self.dims]
            .iter()
            .any(|length| int(length) == 0);
        if self.dims < self.shape.len() && !is_empty {
            return None;
        }
        // Java reads past the numbers of a text such as {{},{1}}
        (count(self.shape) <= self.len).then_some(())
    }
}

/// An encoding to write ASCII in.
trait FromAscii: Encoding {
    fn unit(byte: u8) -> Self::Unit;

    /// The units whose bytes are `bytes`.
    fn units(bytes: &[u8]) -> &[Self::Unit];
}

impl FromAscii for Utf8 {
    #[inline(always)]
    fn unit(byte: u8) -> u8 {
        byte
    }

    fn units(bytes: &[u8]) -> &[u8] {
        bytes
    }
}

impl FromAscii for Utf16 {
    #[inline(always)]
    fn unit(byte: u8) -> [u8; 2] {
        [byte, 0]
    }

    fn units(bytes: &[u8]) -> &[[u8; 2]] {
        bytes.as_chunks().0
    }
}

/// Writes ASCII to memory with room for all of it.
struct Printer<'a, E> {
    room: &'a mut [u8],
    /// The bytes so far.
    len: usize,
    encoding: PhantomData<E>,
}

impl<E: FromAscii> Printer<'_, E> {
    #[inline(always)]
    fn put(&mut self, byte: u8) {
        let unit = [E::unit(byte)];
        let bytes = E::bytes(&unit);
        let end = self.len + bytes.len();
        if let Some(room) = self.room.get_mut(self.len..end) {
            room.copy_from_slice(bytes);
            self.len = end;
        }
    }

    fn repeat(&mut self, byte: u8, count: usize) {
        (0..count).for_each(|_| self.put(byte));
    }

    fn array(&mut self, array: &Array) -> KernelResult<()> {
        if array.is_empty() {
            self.put(b'[');
            self.put(b']');
            return Ok(());
        }
        let dims = array.dims();
        self.repeat(b'[', dims);
        let mut row = 0;
        array.for_each_row(|run| {
            if row > 0 {
                let ended = 1 + ended_dims(array, row);
                self.repeat(b']', ended);
                self.put(b',');
                self.repeat(b'[', ended);
            }
            row += 1;
            let mut is_first = true;
            run.for_each(|value| {
                if !is_first {
                    self.put(b',');
                }
                is_first = false;
                if is_finite(value) {
                    number::print(value, |byte| self.put(byte));
                } else {
                    b"null".iter().for_each(|&byte| self.put(byte));
                }
            });
            Ok(())
        })?;
        self.repeat(b']', dims);
        Ok(())
    }
}

/// How many of the dimensions before the last one start again at row `row`,
/// not the first, of the rows along the last one.
fn ended_dims(array: &Array, row: usize) -> usize {
    let mut rest = row;
    let mut ended = 0;
    for dim in (0..array.dims().saturating_sub(1)).rev() {
        let length = array.length(dim).max(1);
        if !rest.is_multiple_of(length) {
            break;
        }
        rest /= length;
        ended += 1;
    }
    ended
}

/// `ArrayTypeDriver.arrayToJson`: the elements between nested brackets, with
/// `null` for one that is not finite. An empty array is `[]`, whatever its
/// lengths.
fn array_to_text<E: FromAscii>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let arrays = Arrays::of(args, 0, cx.rows)?;
    compute(
        cx,
        args.get(0)?.is_scalar(),
        out,
        #[inline(always)]
        |row, arena| {
            let Some(array) = arrays.at(row)? else {
                return Ok(View::NULL);
            };
            let width = size_of::<E::Unit>();
            let max = 2 + array
                .len()
                .saturating_mul(number::MAX_LEN + 1 + 2 * array.dims());
            let room = arena.reserve(max.saturating_mul(width), 1)?;
            let mut text = Printer::<E> { room, len: 0, encoding: PhantomData };
            text.array(&array)?;
            let size = text.len;
            Ok(View::text::<E>(E::units(arena.commit(size)?), true)?)
        },
    )
}
