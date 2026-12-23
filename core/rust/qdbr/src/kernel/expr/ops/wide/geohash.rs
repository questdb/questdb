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

//! GEOHASH: the comparisons, WITHIN, and the casts.
//!
//! A geohash of `n` bits is a number of `n` bits in the narrowest storage that
//! leaves its sign bit free, so NULL, -1, is no geohash of any precision, and
//! widening the storage keeps it NULL. A kernel computes in the storage of its
//! type.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::arith::{EQ_LONG, NE_LONG};
use crate::kernel::expr::ops::blocks::{self, Source};
use crate::kernel::expr::ops::cast::small_d2l;
use crate::kernel::expr::ops::compare::{EQ_BYTE, EQ_IPV4, EQ_SHORT, NE_BYTE, NE_IPV4, NE_SHORT};
use crate::kernel::expr::ops::kernels::{boolean, map1, map2, splat, Lane, LANES, V};
use crate::kernel::expr::ops::text::is_constant;
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::text::units::{store_ascii, Units};
use crate::kernel::expr::ops::wide::text::read;
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::prepared::{Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx};
use crate::kernel::expr::program::{flags, Context, RawInstr};
use crate::kernel::expr::registry::{
    argument_position, Args, Conversion, Cx, Kernel, KernelFn, Mode, Op, Scope,
};
use crate::kernel::expr::types::{null_bytes, nulls, tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{Mask, Select};

pub(in crate::kernel::expr::ops) const FAMILY: Family =
    Family::new(resolve).with_conversions(conversion);

/// NULL, as the LONG that every storage widens it to.
const NULL: i64 = -1;

/// A storage of geohashes.
trait Storage: Lane + Send + Sync {
    fn to_long(self) -> i64;
    /// The low bits of `hash`.
    fn of_long(hash: i64) -> Self;
    fn widen(hashes: V<Self>) -> V<i64>;
    fn narrow(hashes: V<i64>) -> V<Self>;
    /// The lanes of `hashes` that equal one of the `prefixes` under its mask.
    fn matches(hashes: V<Self>, prefixes: &[(Self, Self)]) -> V<u8>;
}

macro_rules! storage {
    ($($ty:ty),*) => {$(
        impl Storage for $ty {
            #[inline(always)]
            fn to_long(self) -> i64 {
                self as i64
            }

            #[inline(always)]
            fn of_long(hash: i64) -> Self {
                hash as Self
            }

            #[inline(always)]
            fn widen(hashes: V<Self>) -> V<i64> {
                hashes.cast()
            }

            #[inline(always)]
            fn narrow(hashes: V<i64>) -> V<Self> {
                hashes.cast()
            }

            #[inline(always)]
            fn matches(hashes: V<Self>, prefixes: &[(Self, Self)]) -> V<u8> {
                let mut is_within = Mask::splat(false);
                for &(prefix, mask) in prefixes {
                    is_within |= (hashes & splat(mask)).simd_eq(splat(prefix));
                }
                boolean(is_within)
            }
        }
    )*};
}
storage!(i8, i16, i32, i64);

/// `$body` with `$T` standing for the storage of the geohash `$ty`, or `None`
/// for another type.
macro_rules! with_storage {
    ($ty:expr, $T:ident => $body:expr) => {
        match $ty.tag() {
            tag::GEOBYTE => {
                type $T = i8;
                Some($body)
            }
            tag::GEOSHORT => {
                type $T = i16;
                Some($body)
            }
            tag::GEOINT => {
                type $T = i32;
                Some($body)
            }
            tag::GEOLONG => {
                type $T = i64;
                Some($body)
            }
            _ => None,
        }
    };
}

fn conversion(source: SqlType, conversion: Conversion) -> Option<Op> {
    let Conversion { target, mode } = conversion;
    let (from, to) = (source.geohash_bits(), target.geohash_bits());
    if source == target || !matches!(mode, Mode::Cast | Mode::Compare) {
        return None;
    }
    let is_cast = mode == Mode::Cast;
    let run: KernelFn = match (from, to) {
        // a geohash has no more bits than it has
        (Some(from), Some(to)) if is_cast && to <= from => {
            with_storage!(source, S => with_storage!(target, T => shorten::<S, T> as KernelFn))??
        }
        (None, Some(_)) => match source.tag() {
            tag::STRING => with_storage!(target, T => parse::<Utf16, T> as KernelFn)?,
            tag::VARCHAR => with_storage!(target, T => parse::<Utf8, T> as KernelFn)?,
            tag::CHAR => with_storage!(target, T => parse_char::<T> as KernelFn)?,
            tag::BYTE if is_cast => with_storage!(target, T => of_number::<i8, T> as KernelFn)?,
            tag::SHORT if is_cast => with_storage!(target, T => of_number::<i16, T> as KernelFn)?,
            tag::INT if is_cast => with_storage!(target, T => of_number::<i32, T> as KernelFn)?,
            tag::LONG | tag::DATE | tag::TIMESTAMP if is_cast => {
                with_storage!(target, T => of_number::<i64, T> as KernelFn)?
            }
            _ => return None,
        },
        (Some(_), None) if is_cast => match target.tag() {
            tag::STRING => with_storage!(source, S => to_text::<S, Utf16> as KernelFn)?,
            tag::VARCHAR => with_storage!(source, S => to_text::<S, Utf8> as KernelFn)?,
            _ => return None,
        },
        _ => return None,
    };
    Some(Op::Kernel(Kernel::new("GEOHASH_CAST", run, false)))
}

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    match raw.name {
        "CAST" => widen_null(raw, cx),
        "EQ_GEOHASH" => eq(raw, cx, conversions),
        "EQ_GEOHASH_STR" => eq_text(raw, cx, conversions),
        "MAKE_GEOHASH" => make(raw, cx, conversions),
        "WITHIN_GEOHASH" => within(raw, cx),
        _ => Ok(None),
    }
}

/// A CAST to a higher precision, which the binder admits for the constant NULL
/// alone.
fn widen_null(raw: &RawInstr, cx: &Context) -> KernelResult<Option<Op>> {
    let is_wider = raw.args.len() == 1
        && cx.arg_type(raw, 0)?.geohash_bits() < raw.ty.geohash_bits()
        && is_null_constant(raw, cx, 0)?;
    Ok(null_bytes(raw.ty)
        .filter(|_| is_wider)
        .map(|value| Op::Fixed { value }))
}

/// Whether argument `index` is a constant GEOHASH that is NULL.
fn is_null_constant(raw: &RawInstr, cx: &Context, index: usize) -> KernelResult<bool> {
    let arg = cx.arg(raw, index)?;
    if arg.ty.geohash_bits().is_none() || !is_constant(raw, cx, index)? {
        return Ok(false);
    }
    let Op::Constant { offset } = arg.op else {
        return Ok(false);
    };
    let width = arg.ty.vector_width().unwrap_or(0);
    let value = cx.pool().get(offset as usize..).unwrap_or_default();
    Ok(value.len() >= width && value[..width].iter().all(|&byte| byte == 0xFF))
}

fn eq(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.args.len() != 2 {
        return Ok(None);
    }
    let is_negated = raw.flags & flags::NEGATED != 0;
    let types = [cx.arg_type(raw, 0)?, cx.arg_type(raw, 1)?];
    let Some(at) = types.iter().position(|ty| ty.geohash_bits().is_some()) else {
        return Ok(None);
    };
    let (ty, other) = (types[at], types[1 - at]);
    if other != ty && other.tag() != tag::NULL {
        // geohashes of two precisions differ, but NULL is the same in both
        let test = match () {
            _ if is_null_constant(raw, cx, 0)? => 1,
            _ if is_null_constant(raw, cx, 1)? => 0,
            _ => {
                let mut value = [0; 32];
                value[0] = is_negated as u8;
                return Ok(Some(Op::Fixed { value }));
            }
        };
        let run = with_storage!(types[test], T => match (test, is_negated) {
            (0, false) => is_null::<T, 0, false> as KernelFn,
            (0, true) => is_null::<T, 0, true>,
            (_, false) => is_null::<T, 1, false>,
            (_, true) => is_null::<T, 1, true>,
        });
        return Ok(run.map(|run| Op::Kernel(Kernel::new("IS_NULL_GEOHASH", run, false))));
    }
    convert_arg(raw, cx, 1 - at, ty, Mode::Implicit, conversions)?;
    Ok(equality(ty, is_negated).map(Op::Kernel))
}

/// The equality of two geohashes of the type `ty`, or its complement.
fn equality(ty: SqlType, is_negated: bool) -> Option<Kernel> {
    let (plain, complement) = match ty.tag() {
        tag::GEOBYTE => (EQ_BYTE, NE_BYTE),
        tag::GEOSHORT => (EQ_SHORT, NE_SHORT),
        tag::GEOINT => (EQ_IPV4, NE_IPV4),
        tag::GEOLONG => (EQ_LONG, NE_LONG),
        _ => return None,
    };
    Some(if is_negated { complement } else { plain })
}

/// The equality with a text, which reads as a geohash of the same precision.
fn eq_text(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.args.len() != 2 {
        return Ok(None);
    }
    let ty = cx.arg_type(raw, 0)?;
    let is_negated = raw.flags & flags::NEGATED != 0;
    let kernel = equality(ty, is_negated).filter(|_| ty.geohash_bits().is_some());
    convert_arg(raw, cx, 1, ty, Mode::Compare, conversions)?;
    Ok(kernel.map(Op::Kernel))
}

fn make(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    // the last argument is the precision, which the type of the call holds
    if raw.args.len() != 3 || raw.ty.geohash_bits().is_none() {
        return Ok(None);
    }
    convert_arg(raw, cx, 0, SqlType::DOUBLE, Mode::Implicit, conversions)?;
    convert_arg(raw, cx, 1, SqlType::DOUBLE, Mode::Implicit, conversions)?;
    let run = with_storage!(raw.ty, T => of_place::<T> as KernelFn);
    Ok(run.map(|run| Op::Kernel(Kernel::new("MAKE_GEOHASH", run, false))))
}

fn within(raw: &RawInstr, cx: &Context) -> KernelResult<Option<Op>> {
    let count = raw.args.len();
    if count == 0 {
        return Ok(None);
    }
    let ty = cx.arg_type(raw, 0)?;
    if count == 1 || ty.tag() == tag::NULL {
        return Ok(Some(Op::Fixed { value: Default::default() }));
    }
    if ty.geohash_bits().is_none() {
        return Ok(None);
    }
    let mut scope = Scope::Program;
    for index in 1..count {
        let arg = cx.arg(raw, index)?;
        if arg.ty.geohash_bits().is_none() {
            return Ok(None);
        }
        scope = scope.max(arg.scope);
    }
    Ok(if scope == Scope::Row {
        let run = with_storage!(ty, T => within_rows::<T> as KernelFn);
        run.map(|run| Op::Kernel(Kernel::new("WITHIN_GEOHASH", run, false)))
    } else {
        with_storage!(ty, T => if scope == Scope::Program {
            prepare::<T, true>
        } else {
            prepare::<T, false>
        })
        .map(|prepare| {
            Op::Prepared(Preparer {
                name: "WITHIN_GEOHASH",
                prepare,
                setup: SetupArgs::from(1),
                can_fail: false,
            })
        })
    })
}

/// The bits of a geohash of type `ty`.
fn bits_of(ty: SqlType) -> KernelResult<u32> {
    ty.geohash_bits()
        .ok_or_else(|| KernelError::invalid(format!("{ty} is no geohash")))
}

/// The type a conversion reads.
fn source_type(cx: &Cx) -> SqlType {
    SqlType::of(cx.imms.first().map_or(0, |&code| code as i32))
}

fn is_null<T: Storage, const AT: usize, const NEGATED: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    map1(
        cx,
        args.get(AT)?,
        out,
        #[inline(always)]
        |hashes: V<T>| boolean(T::widen(hashes).simd_eq(splat(NULL)) ^ Mask::splat(NEGATED)),
    )
}

/// `SqlUtil.implicitCastGeoHashAsGeoHash`: the first bits of a geohash. NULL
/// stays NULL, as the shift repeats the sign.
fn shorten<S: Storage, T: Storage>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let shift = bits_of(source_type(cx))?.saturating_sub(bits_of(cx.ty)?) as i64;
    map1(
        cx,
        args.get(0)?,
        out,
        #[inline(always)]
        |hashes: V<S>| T::narrow(S::widen(hashes) >> splat(shift)),
    )
}

/// A number whose bits are the geohash, NULL for the NULL of its type.
fn of_number<A: Storage, T: Storage>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    // a BYTE and a SHORT have no NULL
    let null = match source_type(cx).tag() {
        tag::BYTE | tag::SHORT => None,
        tag::INT => Some(nulls::INT as i64),
        _ => Some(nulls::LONG),
    };
    map1(
        cx,
        args.get(0)?,
        out,
        #[inline(always)]
        |numbers: V<A>| {
            let hashes = A::widen(numbers);
            let is_null = match null {
                Some(null) => hashes.simd_eq(splat(null)),
                None => Mask::splat(false),
            };
            T::narrow(is_null.select(splat(NULL), hashes))
        },
    )
}

/// What no character of a geohash decodes to.
const NO_DIGIT: u8 = 0xFF;
/// The characters of the base 32 of geohashes, by digit.
const BASE32: &[u8; 32] = b"0123456789bcdefghjkmnpqrstuvwxyz";
/// The digit of each character, in either case.
const DIGITS: [u8; 256] = {
    let mut digits = [NO_DIGIT; 256];
    let mut digit = 0;
    while digit < BASE32.len() {
        digits[BASE32[digit] as usize] = digit as u8;
        digits[BASE32[digit].to_ascii_uppercase() as usize] = digit as u8;
        digit += 1;
    }
    digits
};
/// At least the bits of any geohash, `ColumnType.GEOLONG_MAX_BITS`.
const MAX_BITS: usize = 64;
/// The bits of a character.
const CHAR_BITS: u32 = 5;

/// `CastStrToGeoHashFunctionFactory.parseGeoHash`: the first `bits` bits of a
/// geohash in base 32, or `None` when the text is too short or one of the
/// characters that hold them is none of base 32.
#[inline(always)]
fn hash_of<E: Units>(text: &[E::Unit], bits: u32) -> Option<i64> {
    let count = bits.div_ceil(CHAR_BITS);
    let mut hash = 0;
    let mut seen = 0;
    for unit in text.get(..count as usize)? {
        let digit = DIGITS[E::ascii(*unit) as usize];
        seen |= digit;
        hash = hash << CHAR_BITS | (digit & 31) as i64;
    }
    (seen != NO_DIGIT).then_some(hash >> (count * CHAR_BITS - bits))
}

/// A geohash from text. NULL for a text that is none; and in a comparison,
/// which reads a VARCHAR as UTF-16, also for one that is no UTF-8.
fn parse<E: Units, T: Storage>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let bits = bits_of(cx.ty)?;
    let decodes =
        E::TYPE == SqlType::VARCHAR && cx.imms.get(1).copied() == Some(Mode::Compare as i64);
    read::<E, T>(
        cx,
        args,
        0,
        out,
        #[inline(always)]
        |_, text| {
            let hash = text.and_then(
                #[inline(always)]
                |text| hash_of::<E>(text, bits).filter(|_| !decodes || is_utf8::<E>(text)),
            );
            Ok(T::of_long(hash.unwrap_or(NULL)))
        },
    )
}

fn is_utf8<E: Encoding>(text: &[E::Unit]) -> bool {
    E::is_ascii(text) || std::str::from_utf8(E::bytes(text)).is_ok()
}

/// A geohash from a CHAR, which reads as a text of one character. The CHAR 0
/// is NULL, and no character of base 32.
fn parse_char<T: Storage>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let bits = bits_of(cx.ty)?;
    let a = args.get(0)?;
    let chars = a.per_row::<u16>(cx.rows)?;
    crate::kernel::expr::ops::kernels::rows(
        cx,
        out,
        a.is_scalar(),
        #[inline(always)]
        |row| {
            let text = [chars.at(row).to_le_bytes()];
            Ok(T::of_long(hash_of::<Utf16>(&text, bits).unwrap_or(NULL)))
        },
    )
}

/// A geohash as text: in base 32 when its bits fill the characters, else in
/// binary. NULL shows as the empty text.
fn to_text<S: Storage, E: Units>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let bits = bits_of(source_type(cx))?;
    // the bits of a character, and the characters of a geohash
    let (step, count) = if bits.is_multiple_of(CHAR_BITS) {
        (CHAR_BITS, (bits / CHAR_BITS) as usize)
    } else {
        (1, bits as usize)
    };
    let a = args.get(0)?;
    let hashes = a.per_row::<S>(cx.rows)?;
    compute(
        cx,
        a.is_scalar(),
        out,
        #[inline(always)]
        |row, arena| {
            let mut hash = hashes.at(row).to_long();
            if hash == NULL {
                return Ok(View::text::<E>(&[], true)?);
            }
            let mut text = [0; MAX_BITS];
            for slot in text[..count].iter_mut().rev() {
                *slot = BASE32[(hash & ((1 << step) - 1)) as usize];
                hash >>= step;
            }
            Ok(store_ascii::<E>(&text[..count], arena)?)
        },
    )
}

/// The bits of `x` in the even places.
#[inline(always)]
fn spread(x: V<u64>) -> V<u64> {
    let x = (x | x << splat(16)) & splat(0x0000_FFFF_0000_FFFF);
    let x = (x | x << splat(8)) & splat(0x00FF_00FF_00FF_00FF);
    let x = (x | x << splat(4)) & splat(0x0F0F_0F0F_0F0F_0F0F);
    let x = (x | x << splat(2)) & splat(0x3333_3333_3333_3333);
    (x | x << splat(1)) & splat(0x5555_5555_5555_5555)
}

/// `GeoHashes.fromCoordinatesDeg` of a longitude and a latitude: NULL out of
/// their ranges, though a NULL coordinate is in every range and reads as 0.
fn of_place<T: Storage>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    /// The step of `share`, from 0 to 1 in the lanes inside the ranges, out of
    /// 2^32, as Java's cast to LONG: that of NULL is 0.
    #[inline(always)]
    fn step(share: V<f64>) -> V<u64> {
        small_d2l(share * splat((1u64 << 32) as f64)).cast()
    }
    let unused = 64 - bits_of(cx.ty)? as u64;
    map2(
        cx,
        args.get(0)?,
        args.get(1)?,
        out,
        #[inline(always)]
        |lon: V<f64>, lat: V<f64>| {
            let is_outside = lat.abs().simd_gt(splat(90.0)) | lon.abs().simd_gt(splat(180.0));
            let latitude = step((lat + splat(90.0)) / splat(180.0));
            let longitude = step((lon + splat(180.0)) / splat(360.0));
            let hash = spread(latitude) | spread(longitude) << splat(1);
            let hash = (hash >> splat(unused)).cast::<i64>();
            T::narrow(is_outside.select(splat(NULL), hash))
        },
    )
}

/// The prefixes of a WITHIN that do not change from row to row, each in the
/// place of the first bits of a geohash of the type `T` stores, and the mask of
/// these bits and of the sign, which only NULL sets.
///
/// In a list of constants a NULL is the prefix of NULL alone, and one more
/// precise than the geohashes is the prefix of none; in another list both fail.
fn prepare<T: Storage, const CONSTANT: bool>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let bits = bits_of(args.ty(0)?)?;
    let sign = 1i64 << (8 * size_of::<T>() - 1);
    let mut prefixes = AcVec::with_capacity_in(args.len() - 1, cx.allocator.clone())?;
    for index in 1..args.len() {
        let ty = args.ty(index)?;
        let hash = first_long(args.get(index)?, ty)?;
        let shift = bits.checked_sub(bits_of(ty)?);
        prefixes.push(match shift {
            _ if hash == NULL && CONSTANT => (T::of_long(NULL), T::of_long(NULL)),
            Some(shift) if hash != NULL => {
                let mask = ((1i64 << (bits - shift)) - 1) << shift | sign;
                (T::of_long(hash << shift), T::of_long(mask))
            }
            None if CONSTANT => continue,
            _ => {
                let position = argument_position(cx.imms, args.len(), 0);
                return Err(RowError::new(
                    ErrorKind::InvalidGeohashPrefix,
                    [hash, ty.code() as i64, position],
                )
                .into());
            }
        })?;
    }
    Ok(Prepared::new(Within { prefixes }, cx.allocator)?)
}

/// The value of a vector of geohashes of type `ty` that every row shares.
fn first_long(vector: &Vector, ty: SqlType) -> KernelResult<i64> {
    with_storage!(ty, T => vector.first::<T>()?.to_long())
        .ok_or_else(|| KernelError::invalid(format!("{ty} is no geohash")))
}

struct Within<T> {
    prefixes: AcVec<(T, T)>,
}

impl<T: Storage> PreparedKernel for Within<T> {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let prefixes = self.prefixes.as_slice();
        map1(
            cx,
            args.get(0)?,
            out,
            #[inline(always)]
            |hashes: V<T>| T::matches(hashes, prefixes),
        )
    }
}

/// WITHIN of prefixes that change from row to row: the geohash, shortened to
/// each prefix's precision, equals the prefix. NULL is a prefix of NULL, and a
/// prefix more precise than the geohash one of none.
fn within_rows<T: Storage>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let bits = bits_of(args.ty(0)?)?;
    let values = out.dense::<u8>(cx.rows)?;
    values.fill(0);
    let hashes = args.get(0)?;
    for index in 1..args.len() {
        let ty = args.ty(index)?;
        // the shift by 63 keeps NULL, and no prefix has the bit 62
        let (shift, unmatched) = match bits.checked_sub(bits_of(ty)?) {
            Some(shift) => (shift, 0),
            None => (63, 1 << 62),
        };
        let prefixes = args.get(index)?;
        with_storage!(ty, P => {
            let hashes = blocks::Operand::<T>::of(hashes, cx.rows)?;
            let prefixes = blocks::Operand::<P>::of(prefixes, cx.rows)?;
            dispatch(cx.tier, Matches { hashes, prefixes, shift, unmatched, values: &mut *values })
        });
    }
    Ok(())
}

/// Sets the BOOLEAN of each row whose geohash starts with its prefix.
struct Matches<'a, T: Storage, P: Storage> {
    hashes: blocks::Operand<'a, T>,
    prefixes: blocks::Operand<'a, P>,
    shift: u32,
    /// Bits that every geohash gets, to match no prefix but NULL.
    unmatched: i64,
    values: &'a mut [u8],
}

impl<T: Storage, P: Storage> SimdTask for Matches<'_, T, P> {
    type Output = ();

    #[inline(always)]
    fn run<S: Isa>(self, _: S) {
        let Self { hashes, prefixes, shift, unmatched, values } = self;
        let shift = splat(shift as i64);
        for (block, values) in values.chunks_mut(LANES).enumerate() {
            let hash = T::widen(hashes.block(block)) >> shift | splat(unmatched);
            let is_within = boolean(hash.simd_eq(P::widen(prefixes.block(block)))).to_array();
            for (value, is_within) in values.iter_mut().zip(is_within) {
                *value |= is_within;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::expr::tests::layouts::utf16;

    fn hash(text: &str, bits: u32) -> Option<i64> {
        let wide = utf16(text);
        let hash = hash_of::<Utf8>(text.as_bytes(), bits);
        assert_eq!(hash_of::<Utf16>(wide.as_chunks().0, bits), hash, "{text}");
        hash
    }

    #[test]
    fn a_geohash_reads_the_characters_its_bits_need() {
        // s = 24, p = 21, 2 = 2
        assert_eq!(hash("sp2", 15), Some(24 << 10 | 21 << 5 | 2));
        assert_eq!(hash("SP2", 15), Some(24 << 10 | 21 << 5 | 2));
        assert_eq!(hash("sp2", 14), Some((24 << 10 | 21 << 5 | 2) >> 1));
        assert_eq!(hash("sp2", 11), Some((24 << 10 | 21 << 5 | 2) >> 4));
        assert_eq!(hash("sp2", 10), Some(24 << 5 | 21));
        assert_eq!(hash("sp2", 1), Some(1));
        assert_eq!(hash("sp2", 16), None);
        // no character after those the bits need is looked at
        assert_eq!(hash("spa", 10), Some(24 << 5 | 21));
        assert_eq!(hash("spa", 11), None);
        assert_eq!(hash("zzzzzzzzzzzz", 60), Some((1 << 60) - 1));
        assert_eq!(hash("", 1), None);
    }

    #[test]
    fn four_letters_are_no_digits() {
        for c in 0..=255u8 {
            let is_digit = c.is_ascii_digit()
                || c.is_ascii_alphabetic() && !b"ailo".contains(&c.to_ascii_lowercase());
            assert_eq!(DIGITS[c as usize] != NO_DIGIT, is_digit, "{}", c as char);
        }
    }

    #[test]
    fn spread_puts_a_zero_between_the_bits() {
        for x in [0u32, 1, 2, 0x8000_0000, 0xFFFF_FFFF, 0x1234_5678] {
            let expected = (0..32).fold(0, |out, bit| out | (x as u64 >> bit & 1) << (2 * bit));
            assert_eq!(spread(splat(x as u64)).to_array(), [expected; LANES]);
        }
    }

    #[test]
    fn a_shared_prefix_and_one_per_row_match_alike() {
        let hashes = [
            0b1011i8, 0b1000, -1, 0b0011, 0b1010, 0b1111, 0, 0b1001, 0b1011,
        ];
        let prefixes = [0b10i8; 9];
        for shared in [true, false] {
            let mut values = [0; 9];
            let task = Matches {
                hashes: blocks::Operand::Each(&hashes),
                prefixes: if shared {
                    blocks::Operand::Shared(0b10i8, splat(0b10))
                } else {
                    blocks::Operand::Each(&prefixes)
                },
                shift: 2,
                unmatched: 0,
                values: &mut values,
            };
            dispatch(crate::kernel::simd::Tier::detect(), task);
            assert_eq!(values, [1, 1, 0, 0, 1, 0, 0, 1, 1]);
        }
    }
}
