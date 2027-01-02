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
//! `NOT_EQ_ALL`, `text <> ALL(array)`, is the negated IN over the array, and over NULL if the
//! array has an element: every key passes an empty one, and NULL no other.
//!
//! The equality of a text with one that no row changes is an IN over that one, see
//! [`text_equality`]. A key that is a column of texts tells most rows apart by what stores
//! them, see [`load_matches_cached`].

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::Fault;
use crate::kernel::expr::input::{load_matches_cached, ColumnDesc, DictBitCache};
#[cfg(target_arch = "x86_64")]
use crate::kernel::expr::ops::arith::hide_mask64x8;
use crate::kernel::expr::ops::blocks::{self, Cell, Words};
use crate::kernel::expr::ops::kernels::{
    boolean, halves1, map1, map1_by_width, map1_byte, map1_short, run_map1, splat, Lane, V,
};
use crate::kernel::expr::ops::sets::{
    ByteSet, DoubleSet, IntSet, LongSet, ShortSet, TextSet, WideSet, ABSENT, MAX_LISTED,
};
use crate::kernel::expr::ops::text::convert::{respelled, spelled, to_utf8_replacing};
use crate::kernel::expr::ops::text::kernels as text;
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
#[cfg(target_arch = "x86_64")]
use crate::kernel::simd::Isa;
use std::simd::cmp::SimdPartialEq;
use std::simd::num::{SimdFloat, SimdInt};
use std::simd::{Mask, Select, Simd};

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
    let key = cx.arg_type(raw, 0)?;
    let (prepare, ty): (PrepareFn, _) = match raw.name {
        "IN_LONG" => (prepare_longs::<i64>, SqlType::LONG),
        "IN_CHAR" => (prepare_words::<u16>, SqlType::CHAR),
        "IN_IPV4" => (prepare_words::<i32>, SqlType::IPV4),
        "IN_DOUBLE" => (prepare_doubles, SqlType::DOUBLE),
        "IN_UUID" => (prepare_wide::<2>, SqlType::of(tag::UUID as i32)),
        "IN_LONG256" => (prepare_wide::<4>, SqlType::of(tag::LONG256 as i32)),
        "IN_STR" => (prepare_texts::<Utf16, 0>, SqlType::STRING),
        "IN_VARCHAR" => (prepare_texts::<Utf8, 0>, SqlType::VARCHAR),
        "NOT_EQ_ALL" if key == SqlType::VARCHAR => (prepare_exclusion::<Utf8>, SqlType::VARCHAR),
        "NOT_EQ_ALL" => (prepare_exclusion::<Utf16>, SqlType::STRING),
        _ => return Ok(None),
    };
    if count == 1 {
        // no key is in an empty list, and Java does not read it
        let mut value = [0; _];
        value[0] = (raw.name == "NOT_EQ_ALL") as u8;
        return Ok(Some(cx.fixed(value)?));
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
    // Match narrower integer keys directly without widening `BYTE` or `SHORT` to `INT`
    // (`expr.md` sec. 4 & 5): an element out of the key's type range equals no key.
    let (prepare, key_ty): (PrepareFn, SqlType) = if ty == SqlType::LONG {
        match key.tag() {
            tag::BYTE => (prepare_longs::<i8>, SqlType::BYTE),
            tag::SHORT => (prepare_longs::<i16>, SqlType::SHORT),
            tag::INT => (prepare_longs::<i32>, SqlType::INT),
            _ => (prepare, ty),
        }
    } else {
        (prepare, ty)
    };
    for index in 0..count {
        if !ty.is_text() {
            let arg_ty = if index == 0 { key_ty } else { ty };
            convert_arg(raw, cx, index, arg_ty, Mode::Implicit, conversions)?;
        } else if !text_arg(raw, cx, index, ty, conversions)? {
            return Ok(None);
        }
    }
    let preparer = Preparer::new(prepare, ELEMENTS);
    Ok(Some(Op::Prepared(if ty.is_text() {
        preparer.on_column(0)
    } else {
        preparer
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

/// The elements are LONG, the keys of the type `T`.
fn prepare_longs<T: Integer>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let longs = elements::<i64>(cx, args)?;
    let mut elements = AcVec::with_capacity_in(longs.len(), cx.allocator.clone())?;
    for &long in longs.iter() {
        if let Some(element) = T::of_long(long) {
            elements.push(element)?;
        }
    }
    word_in(cx, elements)
}

fn prepare_words<T: Word>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    word_in(cx, elements::<T>(cx, args)?)
}

fn word_in<T: Word>(cx: &SetupCx, mut elements: AcVec<T>) -> Result<Prepared, Fault> {
    T::sort_dedup(&mut elements);
    let kernel = if elements.len() <= MAX_LISTED {
        WordIn::Few(elements)
    } else {
        WordIn::Many(T::build_set(elements)?)
    };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

/// `values` as the words of a set or a map.
pub fn words<T: Word>(values: &AcVec<T>) -> KernelResult<AcVec<i64>> {
    let mut words = AcVec::with_capacity_in(values.len(), values.allocator().clone())?;
    for &value in values.iter() {
        words.push(T::widen(splat(value)).as_array()[0])?;
    }
    Ok(words)
}

/// A value of at most 64 bits, which is equal to another of the same bits.
pub trait Word: Lane + Ord + Send + Sync {
    /// Set representation for `> MAX_LISTED` elements (compact per-width bitmap or hash table).
    type Set: Send + Sync;

    fn widen(values: V<Self>) -> V<i64>;

    fn sort_dedup(elements: &mut AcVec<Self>) {
        elements.sort_unstable();
        let mut count = 0usize;
        for i in 0..elements.len() {
            if i == 0 || elements[i] != elements[count - 1] {
                elements[count] = elements[i];
                count += 1;
            }
        }
        elements.truncate(count);
    }

    fn build_set(elements: AcVec<Self>) -> KernelResult<Self::Set>;

    fn is_in_set(set: &Self::Set, cx: &Cx, keys: &Vector, out: &mut Vector) -> KernelResult<()>;

    /// The BOOLEAN of each selected row: whether its value of `keys` is one of `elements`.
    fn is_one_of<const N: usize>(
        cx: &Cx,
        keys: &Vector,
        elements: [Self; N],
        out: &mut Vector,
    ) -> KernelResult<()>;

    /// The position of each of `values` in `elements`, the first of several,
    /// or [`ABSENT`].
    fn position<const N: usize>(values: V<Self>, elements: [Self; N]) -> V<i32>;
}

/// Whether each of `values` is one of `elements`, as a mask.
#[inline(always)]
fn equal_to_one_of<T: Lane, const LANES: usize, const N: usize>(
    values: Simd<T, LANES>,
    elements: [T; N],
) -> Mask<T::Mask, LANES>
where
    Simd<T, LANES>: SimdPartialEq<Mask = Mask<T::Mask, LANES>>,
{
    let mut found = Mask::splat(false);
    for element in elements {
        found |= values.simd_eq(Simd::splat(element));
    }
    found
}

macro_rules! map_one_of {
    (byte $ty:ty, $cx:ident, $keys:ident, $elements:ident, $out:ident) => {
        map1_byte!($ty => u8, $cx, $keys, $out, |values| equal_to_one_of(values, $elements))
    };
    (short $ty:ty, $cx:ident, $keys:ident, $elements:ident, $out:ident) => {
        map1_short!($ty => u8, $cx, $keys, $out, |values| equal_to_one_of(values, $elements))
    };
    (narrow $ty:ty, $cx:ident, $keys:ident, $elements:ident, $out:ident) => {
        map1_by_width!($ty => u8, $cx, $keys, $out, |values| equal_to_one_of(values, $elements))
    };
    // On AVX2, hide each 64-bit equality mask behind `hide_mask64x8` so LLVM ORs the 256-bit
    // masks before narrowing 32 rows to bytes. On AVX-512, evaluate 8 lanes directly into a
    // single k-register per vector. Other tiers keep the 4-lane split via `halves1`.
    (long $ty:ty, $cx:ident, $keys:ident, $elements:ident, $out:ident) => {{
        #[cfg(target_arch = "x86_64")]
        match $cx.tier.isa() {
            Isa::Avx2 if N >= 2 => {
                return run_map1::<$ty, u8, _, _, true>(
                    $cx,
                    $keys,
                    $out,
                    #[inline(always)]
                    move |values| {
                        // SAFETY: `$cx.tier.isa() == Isa::Avx2` proves AVX2 support; every lane
                        // of `hide_mask64x8` is all-0 or all-1 so bitwise `|` produces a valid
                        // mask.
                        unsafe {
                            let mut found = hide_mask64x8(values.simd_eq(splat($elements[0])));
                            for &element in &$elements[1..] {
                                found |= hide_mask64x8(values.simd_eq(splat(element)));
                            }
                            Mask::from_simd_unchecked(found)
                        }
                    },
                );
            }
            Isa::Avx512 => {
                return run_map1::<$ty, u8, _, _, true>(
                    $cx,
                    $keys,
                    $out,
                    #[inline(always)]
                    move |values| equal_to_one_of(values, $elements),
                );
            }
            _ => {}
        }
        run_map1::<$ty, u8, _, _, true>(
            $cx,
            $keys,
            $out,
            #[inline(always)]
            move |values| {
                halves1(
                    values,
                    #[inline(always)]
                    |values| equal_to_one_of(values, $elements),
                )
            },
        )
    }};
}

macro_rules! word {
    ($trait:ident, $lanes:ident, $set:ty, $build:expr, $probe:expr => $ty:ty) => {
        impl Word for $ty {
            type Set = $set;

            #[inline(always)]
            fn widen(values: V<Self>) -> V<i64> {
                std::simd::num::$trait::cast(values)
            }

            fn build_set(elements: AcVec<Self>) -> KernelResult<Self::Set> {
                ($build)(elements)
            }

            fn is_in_set(
                set: &Self::Set,
                cx: &Cx,
                keys: &Vector,
                out: &mut Vector,
            ) -> KernelResult<()> {
                ($probe)(set, cx, keys, out)
            }

            fn is_one_of<const N: usize>(
                cx: &Cx,
                keys: &Vector,
                elements: [Self; N],
                out: &mut Vector,
            ) -> KernelResult<()> {
                map_one_of!($lanes $ty, cx, keys, elements, out)
            }

            #[inline(always)]
            fn position<const N: usize>(values: V<Self>, elements: [Self; N]) -> V<i32> {
                let mut position = splat(ABSENT);
                for (index, element) in elements.into_iter().enumerate().rev() {
                    let is_equal = values.simd_eq(splat(element)).cast::<i32>();
                    position = is_equal.select(splat(index as i32), position);
                }
                position
            }
        }
    };
}

word!(
    SimdInt,
    byte,
    ByteSet,
    |elements: AcVec<i8>| Ok(ByteSet::from_bytes(elements.iter().map(|&e| e as u8))),
    |set: &ByteSet, cx: &Cx, keys: &Vector, out: &mut Vector| {
        if set.try_probe_reg_bitset(cx, keys, out)? {
            return Ok(());
        }
        map1_byte!(i8 => u8, cx, keys, out, |k| set.contains_u8(k.cast::<u8>()))
    } => i8
);
word!(
    SimdUint,
    byte,
    ByteSet,
    |elements: AcVec<u8>| Ok(ByteSet::from_bytes(elements.iter().copied())),
    |set: &ByteSet, cx: &Cx, keys: &Vector, out: &mut Vector| {
        if set.try_probe_reg_bitset(cx, keys, out)? {
            return Ok(());
        }
        map1_byte!(u8 => u8, cx, keys, out, |k| set.contains_u8(k))
    } => u8
);
word!(
    SimdInt,
    short,
    ShortSet,
    ShortSet::from_i16,
    |set: &ShortSet, cx: &Cx, keys: &Vector, out: &mut Vector| {
        if set.try_probe_reg_bitset(cx, keys, out)? {
            return Ok(());
        }
        map1_short!(i16 => u8, cx, keys, out, |k| set.contains_u16(k.cast::<u16>()))
    } => i16
);
word!(
    SimdUint,
    short,
    ShortSet,
    ShortSet::from_u16,
    |set: &ShortSet, cx: &Cx, keys: &Vector, out: &mut Vector| {
        if set.try_probe_reg_bitset(cx, keys, out)? {
            return Ok(());
        }
        map1_short!(u16 => u8, cx, keys, out, |k| set.contains_u16(k))
    } => u16
);
word!(
    SimdInt,
    narrow,
    IntSet,
    IntSet::new,
    |set: &IntSet, cx: &Cx, keys: &Vector, out: &mut Vector| {
        if set.try_probe_reg_bitset(cx, keys, out)? {
            return Ok(());
        }
        map1_by_width!(i32 => u8, cx, keys, out, |k| set.contains(k))
    } => i32
);
word!(
    SimdInt,
    long,
    LongSet,
    LongSet::new,
    |set: &LongSet, cx: &Cx, keys: &Vector, out: &mut Vector| {
        if set.try_probe_reg_bitset(cx, keys, out)? {
            return Ok(());
        }
        run_map1::<i64, u8, _, _, false>(
            cx,
            keys,
            out,
            #[inline(always)]
            move |k| set.contains(k),
        )
    } => i64
);

/// A key of an IN over LONG elements.
trait Integer: Word {
    /// The key that equals `long`, if there is one.
    fn of_long(long: i64) -> Option<Self>;
}

impl Integer for i8 {
    fn of_long(long: i64) -> Option<Self> {
        // QuestDB BYTE has no NULL sentinel; `i64::MIN` is out of `i8` range.
        i8::try_from(long).ok()
    }
}

impl Integer for i16 {
    fn of_long(long: i64) -> Option<Self> {
        // QuestDB SHORT has no NULL sentinel; `i64::MIN` is out of `i16` range.
        i16::try_from(long).ok()
    }
}

impl Integer for i32 {
    fn of_long(long: i64) -> Option<Self> {
        if long == i64::MIN {
            return Some(i32::MIN);
        }
        // the smallest INT is NULL and no number
        i32::try_from(long).ok().filter(|&int| int != i32::MIN)
    }
}

impl Integer for i64 {
    fn of_long(long: i64) -> Option<Self> {
        Some(long)
    }
}

/// `values`, at least one and at most `N` of them, and copies of the last one.
/// The compiler keeps an array in registers, where it reads each value of a list
/// again for every vector.
pub fn filled<T: Lane, const N: usize>(values: &[T]) -> [T; N] {
    let last = values.last().copied().unwrap_or_default();
    std::array::from_fn(|index| values.get(index).copied().unwrap_or(last))
}

/// IN over values of at most 64 bits.
enum WordIn<T: Word> {
    /// At most [`MAX_LISTED`] elements, which compare with every key.
    Few(AcVec<T>),
    Many(T::Set),
}

impl<T: Word> PreparedKernel for WordIn<T> {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let keys = args.get(0)?;
        match self {
            Self::Few(elements) => match elements.len() {
                0 => out.set_scalar(0u8),
                1 => T::is_one_of::<1>(cx, keys, filled(elements), out),
                2 => T::is_one_of::<2>(cx, keys, filled(elements), out),
                3 => T::is_one_of::<3>(cx, keys, filled(elements), out),
                4 => T::is_one_of::<4>(cx, keys, filled(elements), out),
                5..=8 => T::is_one_of::<8>(cx, keys, filled(elements), out),
                _ => T::is_one_of::<MAX_LISTED>(cx, keys, filled(elements), out),
            },
            Self::Many(set) => T::is_in_set(set, cx, keys, out),
        }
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

/// IN over texts of the encoding `E`, or its negation.
struct TextIn<E> {
    set: TextSet<E>,
    /// The argument that is the key.
    key: usize,
    is_negated: bool,
}

/// The equality of argument `key` of a call of two, which reads as a text of the type `ty`,
/// with the other one, a text that no row changes, or its negation.
pub fn text_equality(ty: SqlType, key: usize) -> Op {
    let prepare = match (ty == SqlType::VARCHAR, key) {
        (true, 0) => prepare_texts::<Utf8, 0>,
        (true, _) => prepare_texts::<Utf8, 1>,
        (false, 0) => prepare_texts::<Utf16, 0>,
        (false, _) => prepare_texts::<Utf16, 1>,
    };
    Op::Prepared(Preparer::new(prepare, SetupArgs::at(1 - key)).on_column(key as u8))
}

/// As [`text_equality`], when a VARCHAR column compares against a constant STRING: Java encodes
/// the constant with `new Utf8String(CharSequence)` (UTF-8 replacing lone surrogates with `?`).
pub fn constant_varchar_equality(key: usize) -> Op {
    let prepare = match key {
        0 => prepare_constant_varchar::<0>,
        _ => prepare_constant_varchar::<1>,
    };
    Op::Prepared(Preparer::new(prepare, SetupArgs::at(1 - key)).on_column(key as u8))
}

/// As [`text_equality`], for two texts of different encodings that Java compares character by
/// character: the VARCHAR of them that is no UTF-8 spells what `Utf8s.equalsUtf16` reads.
pub fn spelling_equality(ty: SqlType, key: usize) -> Op {
    let prepare = match (ty == SqlType::VARCHAR, key) {
        (true, 0) => prepare_spelling::<Utf8, 0>,
        (true, _) => prepare_spelling::<Utf8, 1>,
        (false, 0) => prepare_spelling::<Utf16, 0>,
        (false, _) => prepare_spelling::<Utf16, 1>,
    };
    Op::Prepared(Preparer::new(prepare, SetupArgs::at(1 - key)).on_column(key as u8))
}

/// The arguments but the `key`, in the encoding `E`, without those that it does not spell:
/// they equal no key.
fn texts<E: Encoding>(cx: &SetupCx, args: &Args, key: usize) -> KernelResult<AcVec<View>> {
    let mut texts = AcVec::new_in(cx.allocator.clone());
    for index in (0..args.len()).filter(|&index| index != key) {
        let is_spelled = args.ty(index)? == E::TYPE;
        for &text in args.get(index)?.values::<View>()? {
            if is_spelled {
                texts.push(text)?;
            // SAFETY: the preparation evaluated the elements.
            } else if let Some(text) = unsafe { respelled::<E>(text, &mut cx.data.borrow_mut()) }? {
                texts.push(text)?;
            }
        }
    }
    Ok(texts)
}

fn text_in<E: Encoding>(
    cx: &SetupCx,
    texts: &[View],
    key: usize,
    is_negated: bool,
) -> Result<Prepared, Fault> {
    // SAFETY: the preparation evaluated the elements, in the encoding `texts` gave them.
    let set = unsafe { TextSet::<E>::new(texts, cx.allocator) }?;
    let kernel = TextIn { set, key, is_negated };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

fn prepare_texts<E: Encoding, const KEY: usize>(
    cx: &SetupCx,
    args: &Args,
) -> Result<Prepared, Fault> {
    let texts = texts::<E>(cx, args, KEY)?;
    text_in::<E>(cx, &texts, KEY, cx.flags & flags::NEGATED != 0)
}

fn prepare_constant_varchar<const KEY: usize>(
    cx: &SetupCx,
    args: &Args,
) -> Result<Prepared, Fault> {
    let is_negated = cx.flags & flags::NEGATED != 0;
    let texts = args.get(1 - KEY)?.values::<View>()?;
    let Some(&text) = texts.first().filter(|text| !text.is_null()) else {
        return text_in::<Utf8>(cx, texts, KEY, is_negated);
    };
    // SAFETY: the preparation evaluated the constant STRING.
    let encoded = unsafe { to_utf8_replacing(text, &mut cx.data.borrow_mut()) }?;
    text_in::<Utf8>(cx, &[encoded], KEY, is_negated)
}

fn prepare_spelling<E: Encoding, const KEY: usize>(
    cx: &SetupCx,
    args: &Args,
) -> Result<Prepared, Fault> {
    let is_negated = cx.flags & flags::NEGATED != 0;
    let texts = args.get(1 - KEY)?.values::<View>()?;
    let Some(&text) = texts
        .first()
        .filter(|text| !text.is_null() && !text.is_empty())
    else {
        return text_in::<E>(cx, texts, KEY, is_negated);
    };
    // SAFETY: the preparation evaluated the text, which has the other encoding.
    let Some(spelled) = unsafe { spelled::<E>(text, &mut cx.data.borrow_mut()) }? else {
        return text_in::<E>(cx, &[], KEY, is_negated);
    };
    if E::TYPE != SqlType::VARCHAR {
        return text_in::<E>(cx, &[spelled], KEY, is_negated);
    }
    // SAFETY: as above.
    let set = unsafe { TextSet::<E>::of_spellings(spelled, text, cx.allocator) }?;
    let kernel = TextIn { set, key: KEY, is_negated };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

/// `text <> ALL(array)`: a key that is neither NULL nor listed, or any key for an empty array.
fn prepare_exclusion<E: Encoding>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let mut texts = texts::<E>(cx, args, 0)?;
    if !texts.is_empty() {
        texts.push(View::NULL)?;
    }
    text_in::<E>(cx, &texts, 0, true)
}

impl<E: Encoding> PreparedKernel for TextIn<E> {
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
        let is_negated = Mask::splat(self.is_negated);
        text::map1(
            cx,
            args.get(self.key)?,
            out,
            #[inline(always)]
            // SAFETY: the loop hands over the views of selected rows, in the
            // encoding the program converted the key to.
            |views| boolean(unsafe { self.set.contains(views) } ^ is_negated),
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
        // SAFETY: forwarded to the caller.
        unsafe {
            load_matches_cached(
                desc,
                column,
                cx,
                &self.set,
                self.is_negated,
                Some(cache),
                out,
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::output::Values;
    use crate::kernel::expr::state::Options;
    use crate::kernel::expr::tests::{fixed, state_on, tiers, values, Writer};
    use crate::kernel::expr::types::{nulls, SqlType};

    fn run_in_long<T: Copy>(
        key_ty: SqlType,
        keys: &[T],
        list: &[i64],
        tier: crate::kernel::simd::Tier,
        tas: &TestAllocatorState,
    ) -> Vec<u8> {
        let mut w = Writer::default();
        let mut args = Vec::with_capacity(1 + list.len());
        args.push(w.column(0, key_ty));
        for &v in list {
            args.push(w.long(v));
        }
        let call = w.call("IN_LONG", SqlType::BOOLEAN, &args);
        w.root(call);
        let mut st = state_on(&w, tier, tas);
        st.open().unwrap();
        let cols = [fixed(key_ty, keys)];
        let mut out = Values::new(&tas.allocator());
        // SAFETY: `cols` points into `keys` for `keys.len()` rows.
        let done =
            unsafe { st.evaluate_into(&mut out, &cols, keys.len(), Options::default()) }.unwrap();
        assert_eq!(done, keys.len());
        values::<u8>(&out.outputs()[0], keys.len())
    }

    #[test]
    fn wave4a_word_in_end_to_end_resolve_and_prepare() {
        let tas = TestAllocatorState::new();
        for tier in tiers() {
            // 1. BYTE key via `IN_LONG` (`prepare_longs::<i8>` + `WordIn::Many` `ByteSet`)
            //    Includes out-of-range LONG literals (40_000, -40_000, 128, -129, LONG_NULL)
            //    that must never alias via truncation!
            let byte_list: Vec<i64> = (-100..=100)
                .step_by(8)
                .chain([
                    i8::MIN as i64,
                    i8::MAX as i64,
                    128,
                    -129,
                    40_000,
                    -40_000,
                    nulls::LONG,
                    i64::MAX,
                ])
                .collect();
            assert!(byte_list.len() > 24);
            let byte_keys: Vec<i8> = (i8::MIN..=i8::MAX).collect();
            let got = run_in_long(SqlType::BYTE, &byte_keys, &byte_list, tier, &tas);
            let expected: Vec<u8> = byte_keys
                .iter()
                .map(|&k| byte_list.contains(&(k as i64)) as u8)
                .collect();
            assert_eq!(got, expected, "BYTE Many tier={}", tier.isa().name());

            // 2. SHORT key via `IN_LONG` (`prepare_longs::<i16>` + `WordIn::Many` `ShortSet`)
            //    with out-of-range LONGs (`40_000`, `32_768`, `-32_769`, `LONG_NULL`).
            let short_list: Vec<i64> = (-20_000..=20_000)
                .step_by(1_500)
                .chain([
                    i16::MIN as i64,
                    i16::MAX as i64,
                    32_768,
                    -32_769,
                    40_000,
                    -40_000,
                    nulls::LONG,
                ])
                .collect();
            assert!(short_list.len() > 24);
            let mut short_keys: Vec<i16> = (-20_500..=20_500).step_by(250).collect();
            short_keys.extend([
                i16::MIN,
                i16::MIN + 1,
                -1,
                0,
                1,
                i16::MAX - 1,
                i16::MAX,
                40_000i64 as i16,  // wraps to -25536; must NOT match 40_000
                32_768i64 as i16,  // wraps to i16::MIN (which IS in list)
                -32_769i64 as i16, // wraps to i16::MAX
                (40_001i64 as i16),
            ]);
            let got = run_in_long(SqlType::SHORT, &short_keys, &short_list, tier, &tas);
            let expected: Vec<u8> = short_keys
                .iter()
                .map(|&k| short_list.contains(&(k as i64)) as u8)
                .collect();
            assert_eq!(got, expected, "SHORT Many tier={}", tier.isa().name());

            // 3. INT key via `IN_LONG` (`WordIn::Many` both tight bitmap and sparse hash table,
            //    with `LONG_NULL` matching `INT_NULL`, out-of-range `i32::MIN as i64` rejected,
            //    and `>16` duplicate list collapsing to `<=16` `WordIn::Few`).
            let int_sparse_with_null: Vec<i64> = (0..24)
                .map(|i| i * 1_000_003 - 10_000_000)
                .chain([
                    nulls::LONG,
                    i32::MAX as i64,
                    (i32::MIN + 1) as i64,
                    (i32::MAX as i64) + 1,
                    (i32::MIN as i64) - 1,
                ])
                .collect();
            let int_sparse_no_null: Vec<i64> = (0..24)
                .map(|i| i * 1_000_003 - 10_000_000)
                .chain([i32::MIN as i64]) // numeric -2^31 != INT_NULL (out of non-null INT range!)
                .collect();
            let mut int_keys: Vec<i32> = (-12..25).map(|i| i * 1_000_003 - 10_000_000).collect();
            int_keys.extend([
                nulls::INT,
                i32::MIN + 1,
                -1,
                0,
                1,
                i32::MAX - 1,
                i32::MAX,
                ((i32::MAX as i64) + 1) as i32,
            ]);
            let got = run_in_long(SqlType::INT, &int_keys, &int_sparse_with_null, tier, &tas);
            let expected: Vec<u8> = int_keys
                .iter()
                .map(|&k| {
                    let target = if k == nulls::INT {
                        nulls::LONG
                    } else {
                        k as i64
                    };
                    int_sparse_with_null.contains(&target) as u8
                })
                .collect();
            assert_eq!(got, expected, "INT Many+NULL tier={}", tier.isa().name());

            let got_no_null = run_in_long(SqlType::INT, &int_keys, &int_sparse_no_null, tier, &tas);
            let expected_no_null: Vec<u8> = int_keys
                .iter()
                .map(|&k| {
                    if k == nulls::INT {
                        0u8
                    } else {
                        int_sparse_no_null.contains(&(k as i64)) as u8
                    }
                })
                .collect();
            assert_eq!(
                got_no_null,
                expected_no_null,
                "INT Many no-NULL tier={}",
                tier.isa().name()
            );

            // >16 elements with duplicates collapsing to <= 16 (`WordIn::Few`)
            let dup_list: Vec<i64> = (0..30).map(|i| (i % 5) * 100).collect();
            let got_dup = run_in_long(SqlType::INT, &int_keys, &dup_list, tier, &tas);
            let exp_dup: Vec<u8> = int_keys
                .iter()
                .map(|&k| (k != nulls::INT && dup_list.contains(&(k as i64))) as u8)
                .collect();
            assert_eq!(
                got_dup,
                exp_dup,
                "INT dedup->Few tier={}",
                tier.isa().name()
            );

            // 4. LONG key via `IN_LONG` (`WordIn::Many` `LongSet` with `LONG_NULL`)
            let long_list: Vec<i64> = (0..25)
                .map(|i| i * 1_000_000_007 - 10_000_000_000)
                .chain([nulls::LONG, i64::MIN + 1, i64::MAX])
                .collect();
            let mut long_keys: Vec<i64> =
                (0..40).map(|i| i * 500_000_000 - 10_000_000_000).collect();
            long_keys.extend([nulls::LONG, i64::MIN + 1, -1, 0, 1, i64::MAX - 1, i64::MAX]);
            let got_l = run_in_long(SqlType::LONG, &long_keys, &long_list, tier, &tas);
            let exp_l: Vec<u8> = long_keys
                .iter()
                .map(|&k| long_list.contains(&k) as u8)
                .collect();
            assert_eq!(got_l, exp_l, "LONG Many tier={}", tier.isa().name());

            // 5. CHAR key via `IN_CHAR` (`WordIn::Many` `ShortSet` over `u16`, including CHAR 0 NULL)
            let char_list: Vec<u16> = (0u16..24)
                .map(|i| b'A' as u16 + i * 2)
                .chain([0u16, u16::MAX])
                .collect();
            let mut char_keys: Vec<u16> = (0u16..96).collect();
            char_keys.extend([u16::MAX - 1, u16::MAX]);
            let mut cw = Writer::default();
            let mut cargs = Vec::with_capacity(1 + char_list.len());
            cargs.push(cw.column(0, SqlType::CHAR));
            for &ch in &char_list {
                cargs.push(cw.constant(SqlType::CHAR, &ch.to_le_bytes()));
            }
            let ccall = cw.call("IN_CHAR", SqlType::BOOLEAN, &cargs);
            cw.root(ccall);
            let mut cst = state_on(&cw, tier, &tas);
            cst.open().unwrap();
            let ccols = [fixed(SqlType::CHAR, &char_keys)];
            let mut cout = Values::new(&tas.allocator());
            // SAFETY: `ccols` points into `char_keys`.
            let done = unsafe {
                cst.evaluate_into(&mut cout, &ccols, char_keys.len(), Options::default())
            }
            .unwrap();
            assert_eq!(done, char_keys.len());
            let got_c = values::<u8>(&cout.outputs()[0], char_keys.len());
            let exp_c: Vec<u8> = char_keys
                .iter()
                .map(|&k| char_list.contains(&k) as u8)
                .collect();
            assert_eq!(got_c, exp_c, "CHAR Many tier={}", tier.isa().name());
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
