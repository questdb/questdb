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

//! CONCAT, the texts of its operands one after another, as
//! a STRING. A NULL text adds nothing; a NULL number adds `null`.
//!
//! The kernel takes an operand at a time, so each has a loop of its own type.
//! A first pass sums the room every row takes at most, which finds all texts a
//! place in one value of the arena; each operand then appends its text to every
//! row, straight from the value, without a text of its own in between. Each row
//! has room for [`SHORT`] units more, so that a short text writes a vector of them.

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::decimal::text::{DecimalTexts, WIDE_ROOM};
use crate::kernel::expr::ops::text::format::{float, integer, ipv4, ReadTexts, NUMBER_ROOM};
use crate::kernel::expr::ops::text::number::boolean_text;
use crate::kernel::expr::ops::text::units::{copy_units, Ascii, Short, SHORT};
use crate::kernel::expr::ops::text::utf::{decode_on, widen};
use crate::kernel::expr::ops::{conversion, convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, Mode, Op, Scope};
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::{PerRow, Sel, Value, Vector};
use crate::kernel::expr::view::{Utf16, Utf8, View, MAX_TEXT_LEN};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask, Tier};

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.name != "CONCAT" || raw.ty.tag() != tag::STRING {
        return Ok(None);
    }
    for index in 0..raw.args.len() {
        let source = cx.arg_type(raw, index)?;
        let target = match source.tag() {
            tag::SYMBOL => SqlType::STRING,
            // one text for every row decodes once
            tag::VARCHAR if cx.arg(raw, index)?.scope != Scope::Row => SqlType::STRING,
            tag::TIMESTAMP | tag::UUID | tag::LONG256 => SqlType::VARCHAR,
            _ if room_of(source).is_some() => source,
            _ => return Ok(None),
        };
        let mode = if source.is_text() {
            Mode::Implicit
        } else {
            Mode::Cast
        };
        if source != target && conversion(source, Conversion { target, mode }).is_none() {
            return Ok(None);
        }
        convert_arg(raw, cx, index, target, mode, conversions)?;
    }
    Ok(Some(Op::Kernel(Kernel::new(concat, true))))
}

/// What a value of a type adds to a row at most.
#[derive(Copy, Clone, PartialEq, Eq)]
enum Room {
    Units(usize),
    /// A unit for each of the text.
    Text,
}

/// The room of the values of an operand of type `ty`, or `None` for one the
/// kernel does not print itself.
fn room_of(ty: SqlType) -> Option<Room> {
    Some(match ty.tag() {
        tag::STRING | tag::VARCHAR => Room::Text,
        tag::NULL => Room::Units(0),
        tag::CHAR => Room::Units(1),
        tag::BINARY => Room::Units(BINARY.len()),
        tag::BOOLEAN => Room::Units(8),
        tag::BYTE | tag::SHORT | tag::INT | tag::LONG | tag::DATE | tag::FLOAT | tag::DOUBLE => {
            Room::Units(NUMBER_ROOM)
        }
        tag::IPV4 => Room::Units(16),
        _ if ty.is_decimal() => Room::Units(WIDE_ROOM),
        _ => return None,
    })
}

/// What a BINARY value prints as, NULL included.
const BINARY: &[u8] = b"[]";

fn concat(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let mut is_shared = true;
    for index in 0..args.len() {
        is_shared &= args.get(index)?.is_scalar();
    }
    let (rows, sel) = if is_shared {
        (1, Sel::All(1))
    } else {
        (cx.rows, cx.sel)
    };
    let views = out.dense::<View>(rows)?;
    let (cx, arena) = cx.split()?;

    // the room of each row, in place of the address of its text
    let mut room = 0;
    for index in 0..args.len() {
        let a = args.get(index)?;
        let ty = args.ty(index)?;
        room += match room_of(ty) {
            Some(Room::Units(units)) => units,
            Some(Room::Text) if a.is_scalar() => a.first::<View>()?.len(),
            Some(Room::Text) => 0,
            None => return Err(KernelError::invalid(format!("CONCAT prints no {ty}"))),
        };
    }
    sel.for_each(|row| views[row] = empty_at(room));
    for index in 0..args.len() {
        let a = args.get(index)?;
        if room_of(args.ty(index)?) == Some(Room::Text) && !a.is_scalar() {
            let texts = a.values::<View>()?;
            sel.for_each(|row| {
                let len = texts.get(row).map_or(0, |text| text.len());
                views[row] = empty_at(views[row].address() as usize + len);
            });
        }
    }

    // the place of each row, and its text so far
    let mut total = 0;
    sel.try_for_each(|row| {
        let room = views[row].address() as usize;
        if room > MAX_TEXT_LEN {
            return Err(KernelError::query(format!(
                "a CONCAT of up to {room} characters is too long"
            )));
        }
        views[row] = empty_at(total);
        total += room + SHORT;
        Ok(())
    })?;
    let units = arena.reserve(2 * total, 1)?.as_chunks_mut::<2>().0;
    for index in 0..args.len() {
        let rows = Rows {
            tier: cx.tier,
            sel,
            views: &mut *views,
            units: &mut *units,
        };
        append(rows, &cx, args, index)?;
    }

    let units = arena.commit(2 * total)?.as_chunks::<2>().0;
    sel.try_for_each(|row| {
        let text = views[row];
        let from = text.address() as usize;
        let units = units.get(from..from + text.len()).unwrap_or_default();
        views[row] = View::text::<Utf16>(units, text.is_ascii())?;
        Ok(())
    })?;
    if is_shared {
        out.share_first()?;
    }
    Ok(())
}

/// An empty text at unit `at`.
#[inline(always)]
fn empty_at(at: usize) -> View {
    View::from_parts(0, true, 0, at as u64)
}

/// The selected rows of a CONCAT: the address of a view is the unit in `units`
/// its text starts at.
struct Rows<'a> {
    tier: Tier,
    sel: Sel<'a>,
    views: &'a mut [View],
    units: &'a mut [[u8; 2]],
}

/// Writes one operand's contribution for a row inside [`Append`]'s `SimdTask`.
trait RowWrite {
    fn write<S: Isa>(&self, simd: S, row: usize, to: &mut [[u8; 2]]) -> (usize, bool);
}

impl<F: Fn(usize, &mut [[u8; 2]]) -> (usize, bool)> RowWrite for F {
    #[inline(always)]
    fn write<S: Isa>(&self, _: S, row: usize, to: &mut [[u8; 2]]) -> (usize, bool) {
        self(row, to)
    }
}

struct WriteVarchar<'a> {
    texts: PerRow<'a, View>,
}

impl RowWrite for WriteVarchar<'_> {
    #[inline(always)]
    fn write<S: Isa>(&self, simd: S, row: usize, to: &mut [[u8; 2]]) -> (usize, bool) {
        let text = self.texts.at(row);
        // SAFETY: the loop asks for selected rows of a VARCHAR.
        let bytes = unsafe { text.units::<Utf8>() };
        if let Some(short) = Short::of::<Utf8>(bytes, text.is_ascii()) {
            short.write::<Utf16>(to);
            return (bytes.len(), true);
        }
        let Some(to) = to.get_mut(..bytes.len()) else {
            return (0, true);
        };
        if text.is_ascii() || bytes.is_ascii() {
            widen(bytes, to);
            return (bytes.len(), true);
        }
        // a text that is no UTF-8 is NULL as a STRING
        (decode_on(simd, bytes, to).unwrap_or(0), false)
    }
}

impl Rows<'_> {
    /// Appends to each row the text `write` writes for it into the slice it
    /// gets, which starts at the end of the row's text and holds its room and
    /// [`SHORT`] units at least. `write` returns the units and whether they are
    /// ASCII for certain.
    fn append(self, write: impl Fn(usize, &mut [[u8; 2]]) -> (usize, bool)) -> KernelResult<()> {
        self.append_on(write)
    }

    fn append_on(self, write: impl RowWrite) -> KernelResult<()> {
        dispatch(self.tier, Append { rows: self, write })
    }
}

struct Append<'a, W> {
    rows: Rows<'a>,
    write: W,
}

impl<W: RowWrite> SimdTask for Append<'_, W> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> KernelResult<()> {
        let Self { rows: Rows { sel, views, units, .. }, write } = self;
        sel.for_each(
            #[inline(always)]
            |row| {
                let text = views[row];
                let end = text.address() as usize + text.len();
                if let Some(to) = units.get_mut(end..) {
                    let (len, is_ascii) = write.write(simd, row, to);
                    views[row] = View::from_parts(
                        text.len() + len,
                        text.is_ascii() & is_ascii,
                        0,
                        text.address(),
                    );
                }
            },
        );
        Ok(())
    }
}

/// Appends the values of argument `index` to `rows`.
fn append(rows: Rows, cx: &Cx, args: &Args, index: usize) -> KernelResult<()> {
    let a = args.get(index)?;
    let ty = args.ty(index)?;
    match ty.tag() {
        tag::NULL => Ok(()),
        tag::STRING => {
            if a.is_scalar() {
                let text = a.first::<View>()?;
                // SAFETY: the program evaluated the one text of the operand.
                let units = unsafe { text.units::<Utf16>() };
                if units.is_empty() {
                    return Ok(());
                }
                if let Some(short) = Short::of::<Utf16>(units, text.is_ascii()) {
                    return rows.append(
                        #[inline(always)]
                        |_, to| {
                            short.write::<Utf16>(to);
                            (units.len(), true)
                        },
                    );
                }
            }
            let texts = a.per_row::<View>(cx.rows)?;
            rows.append(
                #[inline(always)]
                |row, to| {
                    let text = texts.at(row);
                    // SAFETY: the loop asks for selected rows of a STRING.
                    let units = unsafe { text.units::<Utf16>() };
                    if let Some(to) = to.get_mut(..units.len()) {
                        copy_units::<Utf16>(units, to);
                    }
                    (units.len(), text.is_ascii() | text.is_empty())
                },
            )
        }
        tag::VARCHAR => {
            let texts = a.per_row::<View>(cx.rows)?;
            rows.append_on(WriteVarchar { texts })
        }
        tag::CHAR => {
            let chars = a.per_row::<u16>(cx.rows)?;
            rows.append(
                #[inline(always)]
                |row, to| {
                    let char = chars.at(row);
                    if let Some(to) = to.first_mut() {
                        *to = char.to_le_bytes();
                    }
                    (1, char < 0x80)
                },
            )
        }
        tag::BINARY => rows.append(
            #[inline(always)]
            |_, to| {
                if let Some(to) = to.get_mut(..BINARY.len()) {
                    widen(BINARY, to);
                }
                (BINARY.len(), true)
            },
        ),
        tag::BOOLEAN => append_values(
            rows,
            cx,
            a,
            #[inline(always)]
            |value: u8| Some(boolean_text(value == 1)),
        ),
        tag::BYTE => append_values(
            rows,
            cx,
            a,
            #[inline(always)]
            |value: i8| Some(integer(value as i64)),
        ),
        tag::SHORT => append_values(
            rows,
            cx,
            a,
            #[inline(always)]
            |value: i16| Some(integer(value as i64)),
        ),
        tag::INT => append_values(
            rows,
            cx,
            a,
            #[inline(always)]
            |value: i32| {
                if value != nulls::INT {
                    Some(integer(value as i64))
                } else {
                    None
                }
            },
        ),
        tag::LONG | tag::DATE => append_values(
            rows,
            cx,
            a,
            #[inline(always)]
            |value: i64| {
                if value != nulls::LONG {
                    Some(integer(value))
                } else {
                    None
                }
            },
        ),
        tag::FLOAT => append_values(
            rows,
            cx,
            a,
            #[inline(always)]
            |value: f32| Some(float(value, value.is_sign_negative())),
        ),
        tag::DOUBLE => append_values(
            rows,
            cx,
            a,
            #[inline(always)]
            |value: f64| Some(float(value, value.is_sign_negative())),
        ),
        tag::IPV4 => append_values(
            rows,
            cx,
            a,
            #[inline(always)]
            |value: i32| Some(ipv4(value as u32)),
        ),
        _ if ty.is_decimal() => {
            let texts = DecimalTexts::of(cx, args, index)?;
            let is_scalar = texts.is_scalar();
            texts.read(AppendTexts { rows, is_scalar })
        }
        _ => Err(KernelError::invalid(format!("CONCAT prints no {ty}"))),
    }
}

/// Appends the text `print` prints for the value of each row, or `null`.
#[inline(always)]
fn append_values<T: Value, const N: usize>(
    rows: Rows,
    cx: &Cx,
    a: &Vector,
    print: impl Fn(T) -> Option<Ascii<N>> + Copy,
) -> KernelResult<()> {
    let values = a.per_row::<T>(cx.rows)?;
    let is_scalar = a.is_scalar();
    AppendTexts { rows, is_scalar }.read(
        #[inline(always)]
        |row| print(values.at(row)),
    )
}

/// Appends texts of ASCII, and `null` for a NULL.
struct AppendTexts<'a> {
    rows: Rows<'a>,
    /// Whether every row has the same text.
    is_scalar: bool,
}

impl ReadTexts for AppendTexts<'_> {
    #[inline(always)]
    fn read<const N: usize>(
        self,
        text: impl Fn(usize) -> Option<Ascii<N>> + Copy,
    ) -> KernelResult<()> {
        let null = Ascii::<N>::of(b"null");
        if self.is_scalar {
            // it prints once
            let text = text(0).unwrap_or(null);
            return self.rows.append(
                #[inline(always)]
                |_, to| (text.write::<Utf16>(to), true),
            );
        }
        self.rows.append(
            #[inline(always)]
            |row, to| (text(row).unwrap_or(null).write::<Utf16>(to), true),
        )
    }
}
