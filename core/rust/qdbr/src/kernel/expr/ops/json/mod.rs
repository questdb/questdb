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

//! JSON_EXTRACT, the value at a path of a document, as the type
//! of the call.
//!
//! The parser is Java's ([`api`]), which also converts a path such as
//! `$.a[0]` to a JSON pointer, once per execution. A document that is no JSON,
//! a path that leads nowhere and a value the type cannot hold are NULL, or the
//! zero of a type without NULL.

mod api;

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::Fault;
use crate::kernel::expr::ops::kernels::Lane;
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::text::text_arg;
use crate::kernel::expr::ops::time::calendar::{Micros, Nanos};
use crate::kernel::expr::ops::time::literal::{
    parse_implicit, parse_literal, postgres_dates, LiteralScale,
};
use crate::kernel::expr::ops::time::scalar::Millis;
use crate::kernel::expr::ops::wide::network::parse_ipv4;
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::prepared::{Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Op, Scope};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::{Utf8, View};
use api::{JsonApi, Lookup, Outcome, Reader};
use std::marker::PhantomData;

pub use api::{link, JsonApi as ParserApi};

pub(super) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    // a call the query casts carries the type of the cast as a third operand,
    // which the type of the result already tells
    if raw.name != "JSON_EXTRACT" || !matches!(raw.args.len(), 2 | 3) {
        return Ok(None);
    }
    let prepare = match raw.ty.tag() {
        tag::BOOLEAN => prepare::<Booleans>,
        tag::SHORT => prepare::<Shorts>,
        tag::INT => prepare::<Ints>,
        tag::LONG => prepare::<Longs>,
        tag::FLOAT => prepare::<Floats>,
        tag::DOUBLE => prepare::<Doubles>,
        tag::DATE => prepare::<Dates>,
        tag::TIMESTAMP if raw.ty == SqlType::TIMESTAMP_NANO => prepare::<Timestamps<Nanos>>,
        tag::TIMESTAMP => prepare::<Timestamps<Micros>>,
        tag::IPV4 => prepare::<Addresses>,
        tag::VARCHAR => prepare_texts,
        _ => return Ok(None),
    };
    if cx.arg(raw, 1)?.scope == Scope::Row {
        return Ok(None);
    }
    for index in 0..2 {
        if !text_arg(raw, cx, index, SqlType::VARCHAR, conversions)? {
            return Ok(None);
        }
    }
    Ok(Some(Op::Prepared(Preparer {
        name: "JSON_EXTRACT",
        prepare,
        setup: SetupArgs::at(1),
        can_fail: false,
    })))
}

/// What an extraction needs of its call.
struct Path {
    api: JsonApi,
    /// The JSON pointer, or `None` when the path is NULL.
    pointer: Option<AcVec<u8>>,
    /// The most bytes of a value that is a text.
    max_size: usize,
}

impl Path {
    fn new(cx: &SetupCx, args: &Args) -> KernelResult<Self> {
        let api = api::api()?;
        let path = args.get(1)?.first::<View>()?;
        let pointer = if path.is_null() {
            None
        } else {
            // SAFETY: the preparation evaluated the path, a VARCHAR.
            Some(api.pointer(unsafe { path.units::<Utf8>() }, cx.allocator)?)
        };
        // `CairoConfiguration.getStrFunctionMaxBufferLength` follows the declared
        // types of the arguments
        let max_size = cx.imm(args.len())?.max(0) as usize;
        Ok(Self { api, pointer, max_size })
    }
}

fn prepare<T: Target>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let kernel = Extract::<T> { path: Path::new(cx, args)?, target: PhantomData };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

fn prepare_texts(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let kernel = ExtractText { path: Path::new(cx, args)? };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

/// `INITIAL_DEST_SINK_CAPACITY` of `JsonExtractFunction`: the most bytes of a
/// string that spells an instant or an address.
const SPELLED: usize = 128;

/// The value of a JSON scalar that a type spells as a number or a string.
enum Scalar<'a> {
    /// A number in a type of 64 bits; `None` when it has no such value.
    Integer(i64),
    Float(f64),
    Text(&'a [u8]),
    None,
}

/// The scalar at the path, as `SimdJsonParser.queryPointerValue` reads it.
fn scalar<'a>(lookup: &mut Lookup, max_size: usize, buffer: &'a mut [u8; SPELLED]) -> Scalar<'a> {
    // of `SimdJsonType` and `SimdJsonNumberType`
    const NUMBER: i32 = 3;
    const STRING: i32 = 4;
    const FLOATING: i32 = 1;
    const SIGNED: i32 = 2;
    let size = max_size.min(SPELLED);
    let (value, len, outcome) = lookup.value(&mut buffer[..size]);
    match outcome {
        Outcome { ty: STRING, truncated: 0, .. } => Scalar::Text(&buffer[..len]),
        Outcome { ty: NUMBER, number_type: SIGNED, .. } => Scalar::Integer(value),
        Outcome { ty: NUMBER, number_type: FLOATING, .. } => {
            Scalar::Float(f64::from_bits(value as u64))
        }
        _ => Scalar::None,
    }
}

/// The whole part of a JSON number, NULL when it is out of the range of a LONG.
fn whole(value: f64) -> i64 {
    if value >= i64::MIN as f64 && value <= i64::MAX as f64 {
        value as i64
    } else {
        i64::MIN
    }
}

/// How a type of fixed width reads its value.
trait Target: 'static {
    type Value: Lane;
    const NULL: Self::Value;

    fn read(lookup: &mut Lookup, max_size: usize) -> KernelResult<Self::Value>;
}

macro_rules! target {
    ($name:ident, $value:ty, $null:expr, |$lookup:ident| $read:expr) => {
        struct $name;

        impl Target for $name {
            type Value = $value;
            const NULL: $value = $null;

            fn read($lookup: &mut Lookup, _: usize) -> KernelResult<$value> {
                Ok($read)
            }
        }
    };
}

target!(Booleans, u8, 0, |lookup| lookup.boolean() as u8);
target!(Shorts, i16, 0, |lookup| lookup.short());
target!(Ints, i32, i32::MIN, |lookup| lookup.int());
target!(Longs, i64, i64::MIN, |lookup| lookup.long());
target!(Doubles, f64, f64::NAN, |lookup| match lookup.double() {
    (value, Outcome { error: 0, .. }) => value,
    _ => Self::NULL,
});
target!(Floats, f32, f32::NAN, |lookup| match lookup.double() {
    (value, Outcome { error: 0, .. }) => value as f32,
    _ => Self::NULL,
});

struct Dates;

impl Target for Dates {
    type Value = i64;
    const NULL: i64 = i64::MIN;

    fn read(lookup: &mut Lookup, max_size: usize) -> KernelResult<i64> {
        Ok(match scalar(lookup, max_size, &mut [0; SPELLED]) {
            Scalar::Integer(value) => value,
            Scalar::Float(value) => whole(value),
            Scalar::Text(text) => {
                parse_implicit::<Millis>(text, postgres_dates()?).unwrap_or(Self::NULL)
            }
            Scalar::None => Self::NULL,
        })
    }
}

/// A TIMESTAMP of the precision `S`.
struct Timestamps<S>(PhantomData<S>);

impl<S: LiteralScale> Target for Timestamps<S> {
    type Value = i64;
    const NULL: i64 = i64::MIN;

    fn read(lookup: &mut Lookup, max_size: usize) -> KernelResult<i64> {
        Ok(match scalar(lookup, max_size, &mut [0; SPELLED]) {
            Scalar::Integer(value) => value,
            Scalar::Float(value) => whole(value),
            Scalar::Text(text) => parse_literal::<S>(text).unwrap_or(Self::NULL),
            Scalar::None => Self::NULL,
        })
    }
}

struct Addresses;

impl Target for Addresses {
    type Value = i32;
    const NULL: i32 = 0;

    fn read(lookup: &mut Lookup, max_size: usize) -> KernelResult<i32> {
        Ok(match scalar(lookup, max_size, &mut [0; SPELLED]) {
            Scalar::Integer(value) => i32::try_from(value).unwrap_or(Self::NULL),
            Scalar::Text(text) => parse_ipv4::<Utf8>(text).unwrap_or(Self::NULL),
            _ => Self::NULL,
        })
    }
}

/// JSON_EXTRACT as a type of fixed width.
struct Extract<T> {
    path: Path,
    target: PhantomData<fn() -> T>,
}

impl<T: Target> Extract<T> {
    fn read(&self, view: View, reader: &mut Reader) -> KernelResult<T::Value> {
        let Some(pointer) = self.path.pointer.as_ref().filter(|_| !view.is_null()) else {
            return Ok(T::NULL);
        };
        // SAFETY: the caller hands over the view of a selected row, a VARCHAR.
        let json = unsafe { view.units::<Utf8>() };
        let max_size = json.len().min(self.path.max_size);
        T::read(&mut reader.open(json, pointer)?, max_size)
    }
}

impl<T: Target> PreparedKernel for Extract<T> {
    type Scratch = Reader;

    fn scratch(&self, allocator: &QdbAllocator) -> KernelResult<Reader> {
        Reader::new(self.path.api, allocator)
    }

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        reader: &mut Reader,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let json = args.get(0)?;
        let views = json.per_row::<View>(cx.rows)?;
        if json.is_scalar() {
            return out.set_scalar(self.read(views.at(0), reader)?);
        }
        let values = out.dense::<T::Value>(cx.rows)?;
        cx.sel.try_for_each(|row| {
            let value = self.read(views.at(row), reader)?;
            if let Some(out) = values.get_mut(row) {
                *out = value;
            }
            Ok(())
        })
    }
}

/// JSON_EXTRACT as a VARCHAR: the text of a string, or the JSON of another
/// value.
struct ExtractText {
    path: Path,
}

impl PreparedKernel for ExtractText {
    type Scratch = Reader;

    fn scratch(&self, allocator: &QdbAllocator) -> KernelResult<Reader> {
        Reader::new(self.path.api, allocator)
    }

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        reader: &mut Reader,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let json = args.get(0)?;
        let views = json.per_row::<View>(cx.rows)?;
        compute(
            cx,
            json.is_scalar(),
            out,
            #[inline(always)]
            |row, arena| {
                let view = views.at(row);
                let Some(pointer) = self.path.pointer.as_ref().filter(|_| !view.is_null()) else {
                    return Ok(View::NULL);
                };
                // SAFETY: the loop hands over the selected rows, whose views
                // are VARCHAR.
                let json = unsafe { view.units::<Utf8>() };
                let bytes = arena.reserve(json.len().min(self.path.max_size), 1)?;
                let (len, outcome) = reader.open(json, pointer)?.text(bytes);
                // the text of a JSON null is empty, as it is in Java
                if outcome.error != 0 {
                    return Ok(View::NULL);
                }
                let text = arena.commit(len)?;
                Ok(View::text::<Utf8>(text, text.is_ascii())?)
            },
        )
    }
}
