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

//! IN over a list of values that do not change from row to row, which a kernel
//! prepares as a set.
//!
//! The list is the arguments after the key, each one value, constant or of the
//! execution, or a `BIND_LIST` of many. NULL is a value like any other: a NULL
//! key is in a list that holds a NULL.
//!
//! The lowering converts an element that is no number of an IN_LONG and no text
//! with the function of the operation's factory, which raises the errors of a
//! list, so the kernels receive elements of the key's type. An IN whose
//! elements change from row to row is a disjunction of these sets and of
//! equalities.
//!
//! `NOT_EQ_ALL`, `text <> ALL(array)`, is no negated IN: every key passes an
//! empty array, and NULL no other.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::Fault;
use crate::kernel::expr::ops::blocks::{self, Cell, Words};
use crate::kernel::expr::ops::kernels::{boolean, map1, splat, Lane, V};
use crate::kernel::expr::ops::sets::{DoubleSet, TextSet, WideSet, WordSet};
use crate::kernel::expr::ops::text::kernels::{self as text, heads, is_null};
use crate::kernel::expr::ops::text::text_arg;
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::prepared::{
    PrepareFn, Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx,
};
use crate::kernel::expr::program::{flags, Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Mode, Op, Scope};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{Value, Vector};
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View};
use std::marker::PhantomData;
use std::simd::num::SimdFloat;
use std::simd::Mask;

/// The elements of the list: every argument but the key.
const ELEMENTS: SetupArgs = SetupArgs::from(1);

pub(super) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let count = raw.args.len();
    // the lowering writes the negation as a NOT
    if raw.ty.tag() != tag::BOOLEAN || count == 0 || raw.flags & flags::NEGATED != 0 {
        return Ok(None);
    }
    let (prepare, ty): (PrepareFn, _) = match raw.name {
        "IN_LONG" => (prepare_longs, SqlType::LONG),
        "IN_CHAR" => (prepare_words::<u16>, SqlType::CHAR),
        "IN_IPV4" => (prepare_words::<i32>, SqlType::IPV4),
        "IN_DOUBLE" => (prepare_doubles, SqlType::DOUBLE),
        "IN_UUID" => (prepare_wide::<2>, SqlType::of(tag::UUID as i32)),
        "IN_LONG256" => (prepare_wide::<4>, SqlType::of(tag::LONG256 as i32)),
        "IN_STR" => (prepare_texts::<Utf16>, SqlType::STRING),
        "IN_VARCHAR" => (prepare_texts::<Utf8>, SqlType::VARCHAR),
        "NOT_EQ_ALL" if cx.arg_type(raw, 0)? == SqlType::VARCHAR => {
            (prepare_exclusion::<Utf8>, SqlType::VARCHAR)
        }
        "NOT_EQ_ALL" => (prepare_exclusion::<Utf16>, SqlType::STRING),
        _ => return Ok(None),
    };
    if count == 1 {
        // no key is in an empty list, and Java does not read it
        let mut value = [0; _];
        value[0] = (raw.name == "NOT_EQ_ALL") as u8;
        return Ok(Some(Op::Fixed { value }));
    }
    for index in 1..count {
        let arg = cx.arg(raw, index)?;
        // `InLongFunctionFactory.parseValue` reads no other number
        let is_element = match ty.tag() {
            tag::LONG => matches!(
                arg.ty.tag(),
                tag::BYTE | tag::SHORT | tag::INT | tag::LONG | tag::TIMESTAMP | tag::NULL
            ),
            _ if ty.is_text() => true,
            _ => arg.ty == ty,
        };
        if arg.scope == Scope::Row || !is_element {
            return Ok(None);
        }
    }
    for index in 0..count {
        if !ty.is_text() {
            convert_arg(raw, cx, index, ty, Mode::Implicit, conversions)?;
        } else if !text_arg(raw, cx, index, ty, conversions)? {
            return Ok(None);
        }
    }
    Ok(Some(Op::Prepared(Preparer {
        name: "IN",
        prepare,
        setup: ELEMENTS,
        can_fail: false,
    })))
}

/// The elements of the list, in the order of the arguments.
fn elements<T: Value>(cx: &SetupCx, args: &Args) -> KernelResult<AcVec<T>> {
    let mut values = AcVec::new_in(cx.allocator.clone());
    for index in 1..args.len() {
        for &value in args.get(index)?.values::<T>()? {
            values.push(value)?;
        }
    }
    Ok(values)
}

fn prepare_longs(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let set = WordSet::new(elements::<i64>(cx, args)?)?;
    let kernel = WordIn::<i64> { set, key: PhantomData };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

fn prepare_words<T: Word>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let elements = elements::<T>(cx, args)?;
    let mut words = AcVec::with_capacity_in(elements.len(), cx.allocator.clone())?;
    for &element in elements.iter() {
        words.push(T::widen(splat(element)).as_array()[0])?;
    }
    let kernel = WordIn::<T> { set: WordSet::new(words)?, key: PhantomData };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

/// A value of at most 64 bits, which is equal to another of the same bits.
pub trait Word: Lane {
    fn widen(values: V<Self>) -> V<i64>;
}

macro_rules! word {
    ($trait:ident: $($ty:ty),*) => {$(
        impl Word for $ty {
            #[inline(always)]
            fn widen(values: V<Self>) -> V<i64> {
                std::simd::num::$trait::cast(values)
            }
        }
    )*};
}

word!(SimdInt: i8, i16, i32, i64);
word!(SimdUint: u8, u16);

/// IN over values of at most 64 bits.
struct WordIn<T> {
    set: WordSet,
    key: PhantomData<fn() -> T>,
}

impl<T: Word> PreparedKernel for WordIn<T> {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        map1(
            cx,
            args.get(0)?,
            out,
            #[inline(always)]
            |keys: V<T>| boolean(self.set.contains(T::widen(keys))),
        )
    }
}

/// IN over doubles.
struct DoubleIn(DoubleSet);

fn prepare_doubles(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let set = DoubleSet::new(elements(cx, args)?);
    Ok(Prepared::new(DoubleIn(set), cx.allocator)?)
}

impl PreparedKernel for DoubleIn {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let Self(set) = self;
        map1(
            cx,
            args.get(0)?,
            out,
            #[inline(always)]
            |keys: V<f64>| {
                let (found, _) = set.find(keys);
                boolean(found | Mask::splat(set.has_null) & !keys.is_finite())
            },
        )
    }
}

/// IN over values of `N` words.
struct WideIn<const N: usize>(WideSet<N>);

fn prepare_wide<const N: usize>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault>
where
    [u64; N]: Cell<Lanes = Words<N>>,
{
    let set = WideSet::new(elements::<[u64; N]>(cx, args)?)?;
    Ok(Prepared::new(WideIn(set), cx.allocator)?)
}

impl<const N: usize> PreparedKernel for WideIn<N>
where
    [u64; N]: Cell<Lanes = Words<N>>,
{
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let Self(set) = self;
        blocks::map::<[u64; N], u8, 1>(
            cx,
            [args.get(0)?],
            out,
            #[inline(always)]
            |[keys]| boolean(set.contains(&keys)),
        )
    }
}

/// IN over texts of the encoding `E`.
struct TextIn<E>(TextSet<E>);

fn text_set<E: Encoding>(cx: &SetupCx, args: &Args) -> KernelResult<TextSet<E>> {
    let texts = elements::<View>(cx, args)?;
    // SAFETY: the preparation evaluated the elements, in the encoding the
    // program converted them to.
    unsafe { TextSet::new(&texts, cx.allocator) }
}

fn prepare_texts<E: Encoding>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let kernel = TextIn(text_set::<E>(cx, args)?);
    Ok(Prepared::new(kernel, cx.allocator)?)
}

impl<E: Encoding> PreparedKernel for TextIn<E> {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let Self(set) = self;
        text::map1(
            cx,
            args.get(0)?,
            out,
            #[inline(always)]
            // SAFETY: the loop hands over the views of selected rows, in the
            // encoding the program converted the key to.
            |views| boolean(unsafe { set.contains(views) }),
        )
    }
}

/// `text <> ALL(array)`.
struct TextExclusion<E> {
    set: TextSet<E>,
    is_empty: bool,
}

fn prepare_exclusion<E: Encoding>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let mut is_empty = true;
    for index in 1..args.len() {
        is_empty &= args.get(index)?.values::<View>()?.is_empty();
    }
    let kernel = TextExclusion { set: text_set::<E>(cx, args)?, is_empty };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

impl<E: Encoding> PreparedKernel for TextExclusion<E> {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let is_empty = Mask::splat(self.is_empty);
        text::map1(
            cx,
            args.get(0)?,
            out,
            #[inline(always)]
            |views| {
                // SAFETY: the loop hands over the views of selected rows, in
                // the encoding the program converted the key to.
                let is_listed = unsafe { self.set.contains(views) };
                boolean(is_empty | !(is_listed | is_null(heads(views)).cast::<i8>()))
            },
        )
    }
}
