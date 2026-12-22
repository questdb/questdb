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

//! IPv4 addresses from and to text, and whether a network
//! holds an address.
//!
//! The syntax is that of `Numbers.parseIPv4_0` and `Numbers.getIPv4Subnet`,
//! with what they allow beyond four numbers and three dots: dots before and
//! after the address, a sign and underscores in a number, and a negative
//! number, whose bits spill into the numbers before it.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::{ErrorKind, Fault};
use crate::kernel::expr::ops::kernels::{boolean, map1, splat, V};
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::text::text_arg;
use crate::kernel::expr::ops::wide::text::{read, text_error, units, Ascii};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::prepared::{Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{
    argument_position, Args, Conversion, Cx, GuardFn, Kernel, KernelFn, Mode, Op, Scope,
};
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::expr::view::{Utf16, Utf8, View};
use crate::kernel::simd::Tier;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::Simd;

pub(in crate::kernel::expr::ops) const FAMILY: Family =
    Family::new(resolve).with_conversions(conversion);

const NULL: i32 = nulls::IPV4;

fn conversion(source: SqlType, conversion: Conversion) -> Option<Op> {
    let is_cast = conversion.mode == Mode::Cast;
    if conversion.mode == Mode::Compare && conversion.target == SqlType::IPV4 {
        let prepare = match source.tag() {
            tag::STRING => prepare_address::<Utf16>,
            tag::VARCHAR => prepare_address::<Utf8>,
            _ => return None,
        };
        return Some(Op::Prepared(Preparer {
            name: "COMPARED_IPV4",
            prepare,
            setup: SetupArgs::at(0),
            can_fail: false,
        }));
    }
    let (name, run, can_fail): (_, KernelFn, _) = match (source.tag(), conversion.target.tag()) {
        (_, tag::IPV4) if conversion.mode == Mode::Candidate => return None,
        (tag::STRING, tag::IPV4) if is_cast => ("CAST_IPV4", cast_text::<Utf16>, false),
        (tag::VARCHAR, tag::IPV4) if is_cast => ("CAST_IPV4", cast_text::<Utf8>, false),
        (tag::STRING, tag::IPV4) => ("READ_IPV4", read_text::<Utf16>, true),
        (tag::VARCHAR, tag::IPV4) => ("READ_IPV4", read_text::<Utf8>, true),
        (tag::IPV4, tag::STRING) if is_cast => ("SHOW_IPV4", to_text::<Utf16>, false),
        (tag::IPV4, tag::VARCHAR) if is_cast => ("SHOW_IPV4", to_text::<Utf8>, false),
        _ => return None,
    };
    Some(Op::Kernel(Kernel::new(name, run, can_fail)))
}

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    // the argument that holds the network, and whether a network of one
    // address holds it
    let (network, is_inclusive) = match raw.name {
        "NETMASK" => return netmask(raw, cx, conversions),
        "IPV4_CONTAINED_BY" => (1, false),
        "IPV4_CONTAINED_BY_OR_EQUAL" => (1, true),
        "IPV4_CONTAINS" => (0, false),
        "IPV4_CONTAINS_OR_EQUAL" => (0, true),
        _ => return Ok(None),
    };
    if raw.args.len() != 2 {
        return Ok(None);
    }
    let encoding = encoding_of(raw, cx, network)?;
    convert_arg(
        raw,
        cx,
        1 - network,
        SqlType::IPV4,
        Mode::Implicit,
        conversions,
    )?;
    if !text_arg(raw, cx, network, encoding, conversions)? {
        return Ok(None);
    }
    let is_utf8 = encoding == SqlType::VARCHAR;
    if cx.arg(raw, network)?.scope != Scope::Row {
        let prepare = match (is_utf8, network, is_inclusive) {
            (true, 0, false) => prepare::<Utf8, 0, false>,
            (true, 0, true) => prepare::<Utf8, 0, true>,
            (true, _, false) => prepare::<Utf8, 1, false>,
            (true, _, true) => prepare::<Utf8, 1, true>,
            (false, 0, false) => prepare::<Utf16, 0, false>,
            (false, 0, true) => prepare::<Utf16, 0, true>,
            (false, _, false) => prepare::<Utf16, 1, false>,
            (false, _, true) => prepare::<Utf16, 1, true>,
        };
        return Ok(Some(Op::Prepared(Preparer {
            name: "IPV4_NETWORK",
            prepare,
            setup: SetupArgs::at(network),
            can_fail: false,
        })));
    }
    let (run, guard): (KernelFn, GuardFn) = match (is_utf8, network, is_inclusive) {
        (true, 0, false) => (holds::<Utf8, 0, false>, keep_networks::<Utf8, false>),
        (true, 0, true) => (holds::<Utf8, 0, true>, keep_networks::<Utf8, true>),
        (true, _, false) => (holds::<Utf8, 1, false>, keep_networks::<Utf8, false>),
        (true, _, true) => (holds::<Utf8, 1, true>, keep_networks::<Utf8, true>),
        (false, 0, false) => (holds::<Utf16, 0, false>, keep_networks::<Utf16, false>),
        (false, 0, true) => (holds::<Utf16, 0, true>, keep_networks::<Utf16, true>),
        (false, _, false) => (holds::<Utf16, 1, false>, keep_networks::<Utf16, false>),
        (false, _, true) => (holds::<Utf16, 1, true>, keep_networks::<Utf16, true>),
    };
    Ok(Some(Op::Guarded {
        kernel: Kernel::new("IPV4_NETWORK", run, false),
        // Java reads the address where the text is a network
        first: network as u8,
        guard,
    }))
}

fn netmask(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.args.len() != 1 {
        return Ok(None);
    }
    let encoding = encoding_of(raw, cx, 0)?;
    if !text_arg(raw, cx, 0, encoding, conversions)? {
        return Ok(None);
    }
    let run: KernelFn = if encoding == SqlType::VARCHAR {
        netmask_of::<Utf8>
    } else {
        netmask_of::<Utf16>
    };
    Ok(Some(Op::Kernel(Kernel::new("NETMASK", run, false))))
}

/// The encoding a kernel reads argument `index` in: its own, as either reads
/// the same bytes.
fn encoding_of(raw: &RawInstr, cx: &Context, index: usize) -> KernelResult<SqlType> {
    Ok(if cx.arg_type(raw, index)?.tag() == tag::VARCHAR {
        SqlType::VARCHAR
    } else {
        SqlType::STRING
    })
}

/// `Numbers.parseInt0`: digits after an optional sign, with an underscore
/// anywhere after a digit and before another; `None` when the text is no INT.
#[inline(always)]
fn parse_int<E: Ascii>(text: &[E::Unit]) -> Option<i32> {
    let first = E::byte(*text.first()?);
    let is_negative = first == b'-';
    let digits = if is_negative || first == b'+' {
        &text[1..]
    } else {
        text
    };
    let mut value = 0i32;
    let mut is_after_digit = false;
    for unit in digits {
        let c = E::byte(*unit);
        if c == b'_' && is_after_digit {
            is_after_digit = false;
            continue;
        }
        let digit = c.wrapping_sub(b'0');
        if digit > 9 {
            return None;
        }
        // negative, as the smallest INT has no positive counterpart
        value = value.checked_mul(10)?.checked_sub(digit as i32)?;
        is_after_digit = true;
    }
    if !is_after_digit {
        return None;
    }
    if is_negative {
        Some(value)
    } else {
        value.checked_neg()
    }
}

/// A number between two dots: at most 255, though it may be negative.
#[inline(always)]
fn octet<E: Ascii>(text: &[E::Unit]) -> Option<i32> {
    parse_int::<E>(text).filter(|&value| value <= 255)
}

/// The place of the first `c` in `text`.
#[inline(always)]
fn find<E: Ascii>(text: &[E::Unit], c: u8) -> Option<usize> {
    text.iter().position(
        #[inline(always)]
        |unit| E::byte(*unit) == c,
    )
}

/// `Numbers.parseIPv4_0` over the whole of `text`; `None` when it is no
/// address.
#[inline(always)]
fn parse_address<E: Ascii>(text: &[E::Unit]) -> Option<i32> {
    let first = E::byte(*text.first()?);
    let mut rest = text;
    if first == b'.' {
        while let [dot, others @ ..] = rest {
            if E::byte(*dot) != b'.' {
                break;
            }
            rest = others;
        }
    } else if !first.is_ascii_digit() {
        return None;
    }
    let mut address = 0i32;
    for _ in 0..3 {
        let dot = find::<E>(rest, b'.')?;
        address = address << 8 | octet::<E>(&rest[..dot])?;
        rest = &rest[dot + 1..];
    }
    let last = match find::<E>(rest, b'.') {
        Some(dot) => {
            if rest[dot..].iter().any(|unit| E::byte(*unit) != b'.') {
                return None;
            }
            &rest[..dot]
        }
        None => rest,
    };
    Some(address << 8 | octet::<E>(last)?)
}

/// The address of a text of four numbers of up to 3 digits and three dots, as
/// nearly every address is written; `None` for any other text, which may still
/// be an address. No branch depends on the lengths of the numbers.
#[inline(always)]
fn parse_plain<E: Ascii>(text: &[E::Unit]) -> Option<i32> {
    /// The characters before the text, so that 4 end wherever a number does.
    const BEFORE: usize = 4;
    const LEN: usize = 16;
    if text.len() >= LEN {
        return None;
    }
    // the dots after the text end the last number
    let mut chars = [b'.'; BEFORE + LEN];
    for (slot, unit) in chars[BEFORE..].iter_mut().zip(text) {
        *slot = E::byte(*unit);
    }
    let block = Simd::<u8, LEN>::from_slice(&chars[BEFORE..]);
    let is_dot = block.simd_eq(Simd::splat(b'.'));
    let is_digit = (block - Simd::splat(b'0')).simd_le(Simd::splat(9));
    let mut is_plain = (is_dot | is_digit).all();
    let mut dots = is_dot.to_bitmask() as u32;
    let mut address = 0;
    let mut start = 0;
    for _ in 0..4 {
        let end = (dots.trailing_zeros() as usize).min(LEN);
        dots &= dots.wrapping_sub(1);
        let len = end.wrapping_sub(start);
        is_plain &= matches!(len, 1..=3);
        let last = chars.get(end..)?.first_chunk::<BEFORE>()?;
        // the digits of this number alone, the last in the highest byte
        let digits = u32::from_le_bytes(*last) & 0x0F0F_0F0F & !(u32::MAX >> (8 * (len & 3)));
        let [_, hundreds, tens, ones] = digits.to_le_bytes().map(u32::from);
        let number = hundreds * 100 + tens * 10 + ones;
        is_plain &= number <= 255;
        address = address << 8 | number;
        start = end + 1;
    }
    (is_plain && start == text.len() + 1).then_some(address as i32)
}

/// `Numbers.parseIPv4`: also `null`, in any case, is the NULL address.
#[inline(always)]
pub fn parse_ipv4<E: Ascii>(text: &[E::Unit]) -> Option<i32> {
    match parse_plain::<E>(text) {
        None => parse_unusual::<E>(text),
        address => address,
    }
}

#[cold]
#[inline(never)]
fn parse_unusual<E: Ascii>(text: &[E::Unit]) -> Option<i32> {
    if text.len() == 4 {
        let mut word = [0; 4];
        for (byte, unit) in word.iter_mut().zip(text) {
            *byte = E::byte(*unit).to_ascii_lowercase();
        }
        if word == *b"null" {
            return Some(NULL);
        }
    }
    parse_address::<E>(text)
}

/// The addresses of a network: those whose bits under `mask` are `address`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
struct Network {
    address: i32,
    mask: i32,
}

/// `Numbers.getIPv4Netmask`: the mask of the length after the `/`, all bits
/// without one, or `None` when it is no length.
#[inline(always)]
fn parse_netmask<E: Ascii>(text: &[E::Unit]) -> Option<i32> {
    let Some(slash) = find::<E>(text, b'/') else {
        return Some(-1);
    };
    match parse_int::<E>(&text[slash + 1..])? {
        0 => Some(0),
        length @ 1..=32 => Some(-1 << (32 - length)),
        _ => None,
    }
}

impl Network {
    /// `Numbers.getIPv4Subnet`, with the address under the mask.
    #[inline(always)]
    fn parse<E: Ascii>(text: &[E::Unit]) -> Option<Self> {
        let mask = parse_netmask::<E>(text)?;
        let address = match find::<E>(text, b'/') {
            None => parse_ipv4::<E>(text)?,
            Some(slash) => {
                let address = &text[..slash];
                match parse_address::<E>(address) {
                    Some(address) => address,
                    None => Self::parse_short::<E>(address, 32 - mask.trailing_zeros())?,
                }
            }
        };
        Some(Self { address: address & mask, mask })
    }

    /// `Numbers.parseSubnet0`: an address without its last numbers, unless the
    /// mask of `length` bits covers one of them.
    #[inline(always)]
    fn parse_short<E: Ascii>(text: &[E::Unit], length: u32) -> Option<i32> {
        if !E::byte(*text.first()?).is_ascii_digit() {
            return None;
        }
        let mut address = 0i32;
        let mut rest = text;
        let mut count = 0;
        while let Some(dot) = find::<E>(rest, b'.') {
            let number = octet::<E>(&rest[..dot])?;
            if count == 3 {
                return None;
            }
            address |= number << (24 - 8 * count);
            count += 1;
            rest = &rest[dot + 1..];
        }
        address |= octet::<E>(rest)? << (24 - 8 * count);
        // Java shifts by the bits modulo 32, so a length of 0 keeps them all;
        // the mask of the network then drops them
        let longest = [15, 23, 31, 32][count];
        (length <= longest).then_some(address)
    }

    /// The network of a text, `None` where it is none, or one address and not
    /// `INCLUSIVE`: Java tells by the mask, and takes the mask of a
    /// length of 0 for a network.
    #[inline(always)]
    fn find<E: Ascii, const INCLUSIVE: bool>(text: Option<&[E::Unit]>) -> Option<Self> {
        Self::parse::<E>(text?).filter(
            #[inline(always)]
            |network| network.is_searched::<INCLUSIVE>(),
        )
    }

    /// Whether an operator looks for addresses in the network.
    #[inline(always)]
    fn is_searched<const INCLUSIVE: bool>(self) -> bool {
        INCLUSIVE || self.mask != -1 && self.mask != 32
    }

    #[inline(always)]
    fn holds(self, address: i32) -> bool {
        address & self.mask == self.address
    }
}

fn cast_text<E: Ascii>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    read::<E, i32>(
        cx,
        args,
        0,
        out,
        #[inline(always)]
        |_, text| Ok(text.and_then(parse_ipv4::<E>).unwrap_or(NULL)),
    )
}

/// `SqlUtil.implicitCastStrAsIPv4`: a text that is no address fails.
fn read_text<E: Ascii>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    read::<E, i32>(
        cx,
        args,
        0,
        out,
        #[inline(always)]
        |_, text| match text {
            None => Ok(NULL),
            Some(text) => parse_ipv4::<E>(text)
                .ok_or_else(|| text_error::<E>(ErrorKind::InvalidIpv4, text, 0)),
        },
    )
}

/// The address of a text an address compares with, which does not change from
/// row to row: one that is none fails before any row is read.
fn prepare_address<E: Ascii>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let view = args.get(0)?.first::<View>()?;
    // SAFETY: the setup evaluated the text, which the address does not keep.
    let address = match unsafe { units::<E>(view) } {
        None => NULL,
        Some(text) => {
            parse_ipv4::<E>(text).ok_or_else(|| text_error::<E>(ErrorKind::InvalidIpv4, text, 0))?
        }
    };
    Ok(Prepared::new(Address(address), cx.allocator)?)
}

struct Address(i32);

impl PreparedKernel for Address {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, _cx: &mut Cx, _args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        out.set_scalar(self.0)
    }
}

fn netmask_of<E: Ascii>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    read::<E, i32>(
        cx,
        args,
        0,
        out,
        #[inline(always)]
        |_, text| Ok(text.and_then(parse_netmask::<E>).unwrap_or(NULL)),
    )
}

/// The most characters of an address: four numbers of three digits, each with
/// a dot after it.
const MAX_ADDRESS: usize = 16;

/// The digits of every octet with a dot after them, and their count.
const OCTETS: [([u8; 4], u8); 256] = {
    let mut octets = [([b'.'; 4], 0); 256];
    let mut octet = 0;
    while octet < octets.len() {
        let digits = [octet / 100, octet / 10 % 10, octet % 10];
        let len = 1 + (octet > 9) as usize + (octet > 99) as usize;
        let mut index = 0;
        while index < len {
            octets[octet].0[index] = b'0' + digits[3 - len + index] as u8;
            index += 1;
        }
        octets[octet].1 = len as u8;
        octet += 1;
    }
    octets
};

/// Writes the dotted form of `address` into `out`, and returns its length.
#[inline(always)]
fn show(address: i32, out: &mut [u8; MAX_ADDRESS]) -> usize {
    let mut end = 0;
    for octet in address.to_be_bytes() {
        let (digits, len) = OCTETS[octet as usize];
        // writes 4 characters whatever the length, so that no branch depends
        // on it: what a short number leaves behind the next one overwrites
        if let Some(slot) = out.get_mut(end..end + digits.len()) {
            slot.copy_from_slice(&digits);
        }
        end += len as usize + 1;
    }
    // the last number has no dot
    end - 1
}

fn to_text<E: Ascii>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = args.get(0)?;
    let addresses = a.per_row::<i32>(cx.rows)?;
    compute(
        cx,
        a.is_scalar(),
        out,
        #[inline(always)]
        |row, arena| match addresses.at(row) {
            NULL => Ok(View::NULL),
            address => {
                let mut text = [0; MAX_ADDRESS];
                let len = show(address, &mut text);
                Ok(E::store(&text[..len], arena)?)
            }
        },
    )
}

/// Keeps the rows whose text is a network an address may be in.
fn keep_networks<E: Ascii, const INCLUSIVE: bool>(
    _: Tier,
    networks: &Vector,
    sel: Sel,
    kept: &mut AcVec<u32>,
) -> KernelResult<()> {
    let views = networks.values::<View>()?;
    sel.try_for_each(|row| {
        let at = if networks.is_scalar() { 0 } else { row };
        let view = views.get(at).copied().unwrap_or(View::NULL);
        // SAFETY: the row is selected, and the operand a text of `E`.
        if Network::find::<E, INCLUSIVE>(unsafe { units::<E>(view) }).is_some() {
            kept.push(row as u32)?;
        }
        Ok(())
    })
}

/// Whether the network of argument `AT`, which changes from row to row, holds
/// the address of the other: a text that is no network holds none.
fn holds<E: Ascii, const AT: usize, const INCLUSIVE: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    let addresses = args.get(1 - AT)?.per_row::<i32>(cx.rows)?;
    read::<E, u8>(
        cx,
        args,
        AT,
        out,
        #[inline(always)]
        |row, text| {
            let is_held = Network::find::<E, INCLUSIVE>(text).is_some_and(
                #[inline(always)]
                |network| network.holds(addresses.at(row)),
            );
            Ok(is_held as u8)
        },
    )
}

/// The network of a text that does not change from row to row; NULL holds no
/// address, and any other text that is no network fails.
fn prepare<E: Ascii, const AT: usize, const INCLUSIVE: bool>(
    cx: &SetupCx,
    args: &Args,
) -> Result<Prepared, Fault> {
    let view = args.get(AT)?.first::<View>()?;
    // SAFETY: the setup evaluated the text, whose network does not point at it.
    let network = match unsafe { units::<E>(view) } {
        None => None,
        Some(text) => {
            let network = Network::parse::<E>(text).ok_or_else(|| {
                let position = argument_position(cx.imms, args.len(), AT);
                text_error::<E>(ErrorKind::InvalidNetwork, text, position)
            })?;
            Some(network).filter(|network| network.is_searched::<INCLUSIVE>())
        }
    };
    Ok(Prepared::new(Holds::<AT> { network }, cx.allocator)?)
}

/// Whether a network holds the address of the argument other than `AT`.
struct Holds<const AT: usize> {
    /// `None` for one that holds no address.
    network: Option<Network>,
}

impl<const AT: usize> PreparedKernel for Holds<AT> {
    type Scratch = ();

    fn reads_operands(&self) -> bool {
        self.network.is_some()
    }

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let Some(Network { address, mask }) = self.network else {
            return out.set_scalar(0u8);
        };
        map1(
            cx,
            args.get(1 - AT)?,
            out,
            #[inline(always)]
            |v: V<i32>| boolean((v & splat(mask)).simd_eq(splat(address))),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::expr::tests::layouts::utf16;

    /// The result of `f` over `text` in both encodings, which agree.
    macro_rules! both {
        ($f:ident, $text:expr) => {{
            let text: &str = $text;
            let wide = utf16(text);
            let result = $f::<Utf8>(text.as_bytes());
            assert_eq!($f::<Utf16>(wide.as_chunks().0), result, "{text}");
            result
        }};
    }

    fn network<E: Ascii>(text: &[E::Unit]) -> Option<(u32, u32)> {
        Network::parse::<E>(text).map(|network| (network.address as u32, network.mask as u32))
    }

    #[test]
    fn numbers_read_as_java_reads_an_int() {
        for (text, expected) in [
            ("0", Some(0)),
            ("+7", Some(7)),
            ("-7", Some(-7)),
            ("1_000", Some(1_000)),
            ("0000000000001", Some(1)),
            ("2147483647", Some(i32::MAX)),
            ("2147483648", None),
            ("-2147483648", Some(i32::MIN)),
            ("-2147483649", None),
            ("99999999999", None),
            ("", None),
            ("-", None),
            ("+", None),
            ("_1", None),
            ("-_1", None),
            ("1_", None),
            ("1__0", None),
            ("1 ", None),
            ("1/", None),
            ("1:", None),
            ("٣", None),
        ] {
            assert_eq!(both!(parse_int, text), expected, "{text}");
        }
    }

    #[test]
    fn addresses_read_with_dots_around_them() {
        const ONE: Option<i32> = Some(0x0102_0304);
        for (text, expected) in [
            ("1.2.3.4", ONE),
            ("...1.2.3.4", ONE),
            ("1.2.3.4..", ONE),
            ("01.002.3.+4", ONE),
            ("0.0.0.0", Some(NULL)),
            ("255.255.255.255", Some(-1)),
            ("null", Some(NULL)),
            ("NuLL", Some(NULL)),
            // the bits of a negative number spill into those before it
            ("1.2.3.-1", Some(-1)),
            ("1.-1.3.4", Some(0xFFFF_0304_u32 as i32)),
            ("", None),
            (".", None),
            ("....", None),
            ("nul", None),
            ("nulls", None),
            ("1.2.3", None),
            ("1.2.3.", None),
            ("1.2.3.4.5", None),
            ("1.2.3.4. ", None),
            ("1..2.3", None),
            ("1.2.3.256", None),
            ("256.2.3.4", None),
            ("+1.2.3.4", None),
            (" 1.2.3.4", None),
            ("1.2.3.4 ", None),
            ("a.b.c.d", None),
        ] {
            assert_eq!(both!(parse_ipv4, text), expected, "{text}");
        }
    }

    #[test]
    fn a_plain_address_reads_as_any_other() {
        let mut texts = vec![
            "0.0.0.0".to_string(),
            "255.255.255.255".into(),
            "001.010.099.100".into(),
        ];
        let numbers = ["0", "7", "10", "99", "100", "199", "200", "249", "255"];
        for (index, number) in numbers.iter().enumerate() {
            let other = numbers[(index * 5 + 2) % numbers.len()];
            texts.push(format!("{number}.{other}.{other}.{number}"));
            texts.push(format!("{other}.{number}.{number}.{other}"));
        }
        for text in &texts {
            let expected = both!(parse_address, text);
            assert!(expected.is_some(), "{text}");
            assert_eq!(both!(parse_plain, text), expected, "{text}");
        }
        for text in [
            "",
            ".",
            "1.2.3",
            "1.2.3.",
            "1..2.3",
            ".1.2.3.4",
            "1.2.3.4.",
            "1.2.3.4.5",
            "1.2.3.256",
            "256.1.2.3",
            "1.999.2.3",
            "0001.2.3.4",
            "1.2.3.0004",
            "1.2.3.+4",
            "1.2.3.-4",
            "1_1.2.3.4",
            "1.2.3.4 ",
            "1.2.3.a",
            "1.2.3.\u{0664}",
            "255.255.255.2555",
            "255.255.255.255.",
        ] {
            assert_eq!(both!(parse_plain, text), None, "{text}");
        }
    }

    #[test]
    fn networks_read_with_fewer_numbers_than_an_address() {
        for (text, expected) in [
            ("1.2.3.4", Some((0x0102_0304, u32::MAX))),
            ("1.2.3.4/32", Some((0x0102_0304, u32::MAX))),
            ("1.2.3.4/24", Some((0x0102_0300, 0xFFFF_FF00))),
            ("1.2.3.4/1", Some((0, 0x8000_0000))),
            ("200.2.3.4/0", Some((0, 0))),
            ("1.2.3/24", Some((0x0102_0300, 0xFFFF_FF00))),
            ("1.2.3/31", Some((0x0102_0300, 0xFFFF_FFFE))),
            ("1.2.3/32", None),
            ("1.2/23", Some((0x0102_0000, 0xFFFF_FE00))),
            ("1.2/24", None),
            ("12/15", Some((0x0C00_0000, 0xFFFE_0000))),
            ("12/16", None),
            ("12/0", Some((0, 0))),
            ("null", Some((0, u32::MAX))),
            ("null/8", None),
            ("1.2.3", None),
            ("1.2.3.4.5/8", None),
            ("1.2.3.4/33", None),
            ("1.2.3.4/-1", None),
            ("1.2.3.4/", None),
            ("1.2.3.4/8/8", None),
            ("/8", None),
            (".1/8", None),
            ("1.2.300/8", None),
            ("1..2/8", None),
            ("", None),
        ] {
            assert_eq!(both!(network, text), expected, "{text}");
        }
    }

    #[test]
    fn addresses_show_without_leading_zeros() {
        for (address, expected) in [
            (0x0102_0304u32, "1.2.3.4"),
            (0x0A63_64FF, "10.99.100.255"),
            (0xFFFF_FFFF, "255.255.255.255"),
            (0x0000_0001, "0.0.0.1"),
            (0xC8C8_0009, "200.200.0.9"),
        ] {
            let mut text = [0; MAX_ADDRESS];
            let len = show(address as i32, &mut text);
            assert_eq!(std::str::from_utf8(&text[..len]).unwrap(), expected);
        }
    }
}
