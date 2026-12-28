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

//! Views of the values whose size varies: VARCHAR, STRING, BINARY and ARRAY.
//!
//! A vector of such a type holds one [`View`] per row: the address of the
//! value's bytes, their number, and what most operations need to decide a row
//! without following the address. A view is 16 bytes, a plain
//! [`Value`](crate::kernel::expr::vector::Value), so the selections, the
//! merges of CASE and COALESCE and every other operation that only moves
//! values move views with the code that moves DECIMAL128 or UUID.
//!
//! ```text
//! head u64 : bits 0..=29  the length: UTF-8 bytes, or UTF-16 units
//!            bit 30       the text is ASCII, for certain; clear: unknown
//!            bit 31       NULL
//!            bits 32..=63 the first 4 bytes of the text, zero-padded
//! address u64
//! ```
//!
//! - **Two texts of one encoding whose heads differ outside the ASCII bit
//!   differ**, so equality rejects most rows on the head, and decides on the
//!   head alone a text that fits in the prefix. The order of two texts whose
//!   prefixes differ is the order of their prefixes.
//! - **NULL is a flag**, so an empty text differs from NULL. A NULL view has
//!   length 0, no prefix and no address: every NULL view has the same bytes,
//!   [`View::NULL`], and equality of heads makes NULL equal to NULL alone.
//! - Zeroed memory is a view of the empty text.
//!
//! A BINARY value has no prefix: its head holds a 62-bit length in the bits
//! but the two flags, the low 30 of them in place. An ARRAY's head holds the
//! size of the value's data entry in 31 bits, as an array is never ASCII, and
//! in place of the prefix the type code of the value, or 0 for the type of
//! its column. No type code has a sign, so bit 63 marks an array that reads
//! the elements of another one, such as a slice: its bytes are not a data
//! entry, but the shape and the strides [`crate::kernel::expr::array`] wrote.
//!
//! # What a view points at
//!
//! A view borrows, and its type does not say from where: from a column of the
//! batch, the program's pool, an execution value or the arena of a vector
//! ([`crate::kernel::expr::arena`]). Each of them stays valid until the
//! state's next evaluation starts, so **a view an instruction wrote for a row
//! of its selection stays valid until the next evaluation, however many
//! instructions read it and however often its own instruction runs again**.
//! Reading through a view is `unsafe` for the other half of the rule: a
//! vector holds a view of an earlier batch, whose memory may be gone, at each
//! row no evaluation of the batch selected. A kernel therefore
//! - reads the text of a row only when its selection holds the row; it may
//!   read the head of any row;
//! - writes a view for every row of its selection, [`View::NULL`] for one
//!   that fails, since readers do not look at the failures.

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::array;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{Value, MAX_WIDTH};
use std::hint::select_unpredictable;
use std::mem::{offset_of, size_of, transmute};
use std::simd::{simd_swizzle, Simd};
use std::slice;

const NULL_FLAG: u64 = 1 << 31;
/// The bit of a text that is ASCII for certain.
pub const ASCII_FLAG: u64 = 1 << 30;
/// The bits of a text's length.
pub const LEN_MASK: u64 = ASCII_FLAG - 1;
/// The bits of a head that tell two texts apart: all but the ASCII flag,
/// which two equal texts may differ in.
pub const KEY_MASK: u64 = !ASCII_FLAG;
/// The bit of an array that reads the elements of another one.
const DERIVED_FLAG: u64 = 1 << 63;
/// The head of a NULL.
pub const NULL_HEAD: u64 = NULL_FLAG;

/// The longest text a view holds, in units of its encoding.
pub const MAX_TEXT_LEN: usize = LEN_MASK as usize;

/// A value of a type whose values vary in size, see the
/// [module](crate::kernel::expr::view).
#[repr(C)]
#[derive(Copy, Clone, Default, Debug, PartialEq, Eq)]
pub struct View {
    head: u64,
    address: u64,
}

const _: () = {
    assert!(size_of::<View>() == 16);
    assert!(offset_of!(View, head) == 0);
};

// SAFETY: two integers without padding; no bits of them are invalid, as
// reading through the address is unsafe.
unsafe impl Value for View {}

/// The encoding of a text type: what a view's length counts and how its
/// prefix packs.
pub trait Encoding: 'static {
    /// One unit of a text. UTF-16 units are pairs of bytes, as nothing
    /// aligns a STRING in its column.
    type Unit: Copy + Eq + Send + Sync + 'static;
    /// The type of the texts.
    const TYPE: SqlType;
    /// The units a view's prefix holds.
    const PREFIX_UNITS: usize = 4 / size_of::<Self::Unit>();

    /// The bytes of `units`.
    fn bytes(units: &[Self::Unit]) -> &[u8];

    /// Whether every unit is ASCII.
    fn is_ascii(units: &[Self::Unit]) -> bool;
}

/// The units whose bytes are `bytes`.
pub fn units_of<E: Encoding>(bytes: &[u8]) -> &[E::Unit] {
    let len = bytes.len() / size_of::<E::Unit>();
    // SAFETY: the bytes are those of as many units, which have no alignment.
    unsafe { slice::from_raw_parts(bytes.as_ptr() as *const E::Unit, len) }
}

/// The encoding of VARCHAR.
pub struct Utf8;

/// The encoding of STRING.
pub struct Utf16;

impl Encoding for Utf8 {
    type Unit = u8;
    const TYPE: SqlType = SqlType::VARCHAR;

    #[inline(always)]
    fn bytes(units: &[u8]) -> &[u8] {
        units
    }

    #[inline(always)]
    fn is_ascii(units: &[u8]) -> bool {
        units.is_ascii()
    }
}

impl Encoding for Utf16 {
    type Unit = [u8; 2];
    const TYPE: SqlType = SqlType::STRING;

    #[inline(always)]
    fn bytes(units: &[[u8; 2]]) -> &[u8] {
        units.as_flattened()
    }

    #[inline(always)]
    fn is_ascii(units: &[[u8; 2]]) -> bool {
        /// The bits that the units have, in one vector where they fill it.
        #[inline(always)]
        fn bits<const N: usize>(units: &[[u8; 2]]) -> Option<u16> {
            let or = |bits: [u16; N], units: &[[u8; 2]; N]| {
                std::array::from_fn(|at| bits[at] | u16::from_le_bytes(units[at]))
            };
            // the last vector overlaps the one before
            let last = or([0; N], units.last_chunk::<N>()?);
            let bits = units.as_chunks::<N>().0.iter().fold(last, or);
            Some(bits.iter().fold(0, |or, bits| or | bits))
        }
        let bits = bits::<16>(units)
            .or_else(|| bits::<8>(units))
            .or_else(|| bits::<4>(units))
            .unwrap_or_else(|| {
                units
                    .iter()
                    .fold(0, |or, unit| or | u16::from_le_bytes(*unit))
            });
        bits < 0x80
    }
}

/// The first 4 bytes of `bytes`, zero-padded, as the prefix of a view.
#[inline(always)]
pub(crate) fn prefix_of(bytes: &[u8]) -> u32 {
    if let Some(prefix) = bytes.first_chunk::<4>() {
        return u32::from_le_bytes(*prefix);
    }
    // the first, the middle and the last byte cover up to 3
    let len = bytes.len();
    let byte = |at: usize| (bytes[at] as u32) << (8 * at);
    if len == 0 {
        0
    } else {
        byte(0) | byte(len / 2) | byte(len - 1)
    }
}

/// `prefix`, the first 4 bytes of a text of `size` bytes and of whatever
/// follows it, with zeros in place of what follows.
#[inline(always)]
pub(crate) fn padded(prefix: u32, size: usize) -> u32 {
    prefix & (u32::MAX as u64 >> (32 - 8 * size.min(4))) as u32
}

impl View {
    pub const NULL: Self = Self { head: NULL_HEAD, address: 0 };

    /// The view of a text. `is_ascii` claims that every unit is ASCII.
    #[inline(always)]
    pub fn text<E: Encoding>(units: &[E::Unit], is_ascii: bool) -> KernelResult<Self> {
        if units.len() > MAX_TEXT_LEN {
            return Err(too_long(units.len()));
        }
        let bytes = E::bytes(units);
        Ok(Self::from_parts(
            units.len(),
            is_ascii,
            prefix_of(bytes),
            bytes.as_ptr() as u64,
        ))
    }

    /// The view of the text of `len` units, at most [`MAX_TEXT_LEN`], at
    /// `address`, whose first bytes, zero-padded, are `prefix`.
    #[inline(always)]
    pub(crate) fn from_parts(len: usize, is_ascii: bool, prefix: u32, address: u64) -> Self {
        Self {
            head: len as u64 & LEN_MASK
                | if is_ascii { ASCII_FLAG } else { 0 }
                | (prefix as u64) << 32,
            address,
        }
    }

    /// The view of a text whose units are `bytes`.
    pub(crate) fn of_encoded<E: Encoding>(bytes: &[u8], is_ascii: bool) -> KernelResult<Self> {
        Self::text::<E>(units_of::<E>(bytes), is_ascii)
    }

    /// The view of the value at `address` whose view had `head` where it was before.
    #[inline(always)]
    pub(crate) fn of_head(head: u64, address: u64) -> Self {
        Self { head, address }
    }

    /// The words of `views`: the head and the address of each in turn.
    #[inline(always)]
    pub fn words<const N: usize>(views: &[Self; N]) -> &[[u64; 2]; N] {
        // SAFETY: a view is its head and its address, two u64 without padding.
        unsafe { &*(views as *const [Self; N]).cast() }
    }

    /// The views of the `heads`, which are those of texts or
    /// [`NULL_HEAD`], and their `addresses`.
    #[inline(always)]
    pub fn of_words(heads: Simd<u64, 8>, addresses: Simd<u64, 8>) -> [Self; 8] {
        let low = simd_swizzle!(heads, addresses, [0, 8, 1, 9, 2, 10, 3, 11]);
        let high = simd_swizzle!(heads, addresses, [4, 12, 5, 13, 6, 14, 7, 15]);
        // SAFETY: `View` is `#[repr(C)] { head: u64, address: u64 }` (size 16,
        // checked by const asserts above), so `[[u64; 8]; 2]` has identical layout
        // to `[View; 8]`.
        unsafe { transmute([low.to_array(), high.to_array()]) }
    }

    /// The first `len` units of this text, which has as many or more. It reads
    /// nothing through the address.
    #[inline(always)]
    pub fn first<E: Encoding>(self, len: usize) -> Self {
        let size = len.min(E::PREFIX_UNITS) * size_of::<E::Unit>();
        Self {
            head: self.head & ASCII_FLAG
                | len as u64 & LEN_MASK
                | (padded(self.prefix(), size) as u64) << 32,
            address: self.address,
        }
    }

    /// The view of a BINARY value.
    pub fn binary(bytes: &[u8]) -> Self {
        let len = bytes.len() as u64;
        Self {
            head: len & LEN_MASK | (len >> 30) << 32,
            address: bytes.as_ptr() as u64,
        }
    }

    /// The head word of an ARRAY view whose entry has `size` bytes and type code `ty`.
    #[inline(always)]
    pub fn array_head(size: usize, ty: i32) -> KernelResult<u64> {
        if size as u64 >= NULL_FLAG {
            return Err(too_long(size));
        }
        Ok(size as u64 | (ty as u32 as u64) << 32)
    }

    /// The view of an ARRAY value: its data entry, in the encoding of Java's
    /// `ArrayTypeDriver`, and its type code, or 0 for the type of its
    /// column.
    pub fn array(entry: &[u8], ty: i32) -> KernelResult<Self> {
        Ok(Self {
            head: Self::array_head(entry.len(), ty)?,
            address: entry.as_ptr() as u64,
        })
    }

    /// The view of an ARRAY of type `ty` that reads the elements of another
    /// one, as `header` says, which [`crate::kernel::expr::array`] wrote.
    pub fn derived_array(header: &[u8], ty: SqlType) -> KernelResult<Self> {
        let view = Self::array(header, ty.code())?;
        Ok(Self { head: view.head | DERIVED_FLAG, ..view })
    }

    /// The view of a value of the variable-width type `ty` whose units, or
    /// data entry, are `bytes`: how Java hands over a constant.
    pub fn of_bytes(ty: SqlType, bytes: &[u8]) -> KernelResult<Self> {
        match ty.tag() {
            tag::VARCHAR => Self::text::<Utf8>(bytes, bytes.is_ascii()),
            tag::STRING => match bytes.as_chunks::<2>() {
                (units, []) => Self::text::<Utf16>(units, Utf16::is_ascii(units)),
                _ => Err(KernelError::invalid(format!(
                    "a STRING of {} bytes, half a character over",
                    bytes.len()
                ))),
            },
            tag::BINARY => Ok(Self::binary(bytes)),
            tag::ARRAY => Self::array(bytes, 0),
            _ => Err(KernelError::invalid(format!("{ty} has no views"))),
        }
    }

    #[inline(always)]
    pub fn head(self) -> u64 {
        self.head
    }

    #[inline(always)]
    pub fn address(self) -> u64 {
        self.address
    }

    #[inline(always)]
    pub fn is_null(self) -> bool {
        self.head & NULL_FLAG != 0
    }

    /// Whether the text is known to be ASCII.
    #[inline(always)]
    pub fn is_ascii(self) -> bool {
        self.head & ASCII_FLAG != 0
    }

    /// The length of a text, in units of its encoding; 0 for NULL.
    #[inline(always)]
    pub fn len(self) -> usize {
        (self.head & LEN_MASK) as usize
    }

    /// Whether a text has no units: it is empty, or NULL.
    #[inline(always)]
    pub fn is_empty(self) -> bool {
        self.len() == 0
    }

    /// The first bytes of a text, zero-padded.
    #[inline(always)]
    pub fn prefix(self) -> u32 {
        (self.head >> 32) as u32
    }

    /// Where those bytes lie in a view at `at`.
    #[inline(always)]
    pub fn prefix_at(at: *const Self) -> *const u8 {
        const { assert!(offset_of!(Self, head) == 0 && cfg!(target_endian = "little")) };
        at.cast::<u8>().wrapping_add(4)
    }

    /// The type code of an ARRAY value, or 0 for the type of its column.
    #[inline(always)]
    pub fn array_type(self) -> i32 {
        ((self.head & !DERIVED_FLAG) >> 32) as i32
    }

    /// Whether an ARRAY value reads the elements of another one, so that its
    /// bytes are no data entry.
    #[inline(always)]
    pub fn is_derived_array(self) -> bool {
        self.head & DERIVED_FLAG != 0
    }

    /// The size in bytes of a value of type `ty`; 0 for NULL.
    #[inline(always)]
    pub fn size(self, ty: SqlType) -> usize {
        match ty.tag() {
            tag::STRING => self.len() * 2,
            tag::BINARY => self.len() | ((self.head >> 32) << 30) as usize,
            tag::ARRAY => (self.head & (NULL_FLAG - 1)) as usize,
            _ => self.len(),
        }
    }

    /// The units of a text; none for NULL.
    ///
    /// # Safety
    /// The view is a text in the encoding `E` that an evaluation of the
    /// current batch wrote, see the [module](crate::kernel::expr::view); the
    /// caller drops the units before the next evaluation.
    #[inline(always)]
    pub unsafe fn units<'a, E: Encoding>(self) -> &'a [E::Unit] {
        // SAFETY: units are bytes, or arrays of bytes, of alignment 1; the
        // rest forwards to the caller.
        unsafe { read(self.address, self.len()) }
    }

    /// The bytes of a value of type `ty`; none for NULL.
    ///
    /// # Safety
    /// As for [`View::units`].
    #[inline(always)]
    pub unsafe fn bytes<'a>(self, ty: SqlType) -> &'a [u8] {
        // SAFETY: forwarded to the caller.
        unsafe { read(self.address, self.size(ty)) }
    }

    /// The view as the first bytes of a value of any width, the form in which
    /// an operation carries a constant.
    pub fn to_value_bytes(self) -> [u8; MAX_WIDTH] {
        let mut out = [0; MAX_WIDTH];
        out[..8].copy_from_slice(&self.head.to_le_bytes());
        out[8..16].copy_from_slice(&self.address.to_le_bytes());
        out
    }

    /// The view whose bytes [`View::to_value_bytes`] wrote.
    pub fn of_value_bytes(bytes: &[u8; MAX_WIDTH]) -> Self {
        let word = |at: usize| {
            bytes
                .as_chunks::<8>()
                .0
                .get(at)
                .copied()
                .unwrap_or_default()
        };
        Self {
            head: u64::from_le_bytes(word(0)),
            address: u64::from_le_bytes(word(1)),
        }
    }

    /// A copy of a text in place of `old`, or in `arena` if it is longer. An ARRAY always goes
    /// there, for its alignment.
    ///
    /// # Safety
    /// As for [`View::units`], `old` is the caller's to write, and unless
    /// `self.address == old.address` with `self.size(ty) <= old.size(ty)`, the byte ranges
    /// of `self` and `old` must not overlap.
    pub unsafe fn copy_over(self, ty: SqlType, old: Self, arena: &mut Arena) -> KernelResult<Self> {
        let size = self.size(ty);
        if size == 0 || size > old.size(ty) || ty.tag() == tag::ARRAY {
            // SAFETY: forwarded to the caller, here and below.
            return unsafe { self.copy_to(ty, arena) };
        }
        if self.address == old.address {
            return Ok(self);
        }
        let room = unsafe { slice::from_raw_parts_mut(old.address as *mut u8, size) };
        copy_bytes(unsafe { self.bytes(ty) }, room);
        Ok(Self { address: old.address, ..self })
    }

    /// The bytes of `old` that are unused once this, the copy that [`View::copy_over`] made,
    /// replaced it.
    #[inline]
    pub fn garbage_over(self, ty: SqlType, old: Self) -> usize {
        let in_place = select_unpredictable(self.address == old.address, self.size(ty), 0);
        old.size(ty).saturating_sub(in_place)
    }

    /// A copy of a value of type `ty` in `arena`, at an address the readers of
    /// the type accept: the elements of an ARRAY keep their alignment. The copy
    /// of an ARRAY that reads the elements of another one holds its own.
    ///
    /// # Safety
    /// As for [`View::units`].
    #[inline]
    pub unsafe fn copy_to(self, ty: SqlType, arena: &mut Arena) -> KernelResult<Self> {
        let size = match ty.tag() {
            // SAFETY: forwarded to the caller, here and below.
            tag::BINARY | tag::ARRAY => return unsafe { self.copy_long(ty, arena) },
            tag::STRING => self.len() * 2,
            _ => self.len(),
        };
        if size == 0 {
            // as a NULL
            return Ok(Self { address: 0, ..self });
        }
        match arena.store_short(unsafe { read(self.address, size) }, 1) {
            Some(address) => Ok(Self { address: address as u64, ..self }),
            None => unsafe { self.copy_long(ty, arena) },
        }
    }

    /// As [`View::copy_to`], for the values that it does not copy itself.
    ///
    /// # Safety
    /// As for [`View::units`].
    #[inline(never)]
    unsafe fn copy_long(self, ty: SqlType, arena: &mut Arena) -> KernelResult<Self> {
        if self.is_null() {
            return Ok(Self::NULL);
        }
        if ty.tag() == tag::ARRAY && self.is_derived_array() {
            // SAFETY: forwarded to the caller.
            return match unsafe { array::Array::read(self, ty) }? {
                Some(value) => value.store(arena),
                None => Ok(Self::NULL),
            };
        }
        // SAFETY: forwarded to the caller.
        let bytes = unsafe { self.bytes(ty) };
        if bytes.is_empty() {
            return Ok(Self { address: 0, ..self });
        }
        let (align, lead) = if ty.tag() == tag::ARRAY {
            (8, self.address as usize % 8)
        } else {
            (1, 0)
        };
        copy_bytes(
            bytes,
            &mut arena.reserve(lead + bytes.len(), align)?[lead..],
        );
        let copy = arena.commit(lead + bytes.len())?;
        Ok(Self {
            address: copy.as_ptr() as u64 + lead as u64,
            ..self
        })
    }
}

/// Writes `f` of each unit of `from` into `to`, which is as long: whole
/// vectors, the last of which overlaps the one before, so that only a text of
/// up to 3 units takes a loop over units.
#[inline(always)]
pub fn map_units<A: Copy, B: Copy>(from: &[A], to: &mut [B], f: impl Fn(A) -> B + Copy) {
    /// Whether `from` has `N` units or more, and the chunks wrote them all.
    #[inline(always)]
    fn chunks<A: Copy, B: Copy, const N: usize>(
        from: &[A],
        to: &mut [B],
        f: impl Fn(A) -> B,
    ) -> bool {
        #[inline(always)]
        fn chunk<A: Copy, B: Copy, const N: usize>(
            from: &[A; N],
            to: &mut [B; N],
            f: &impl Fn(A) -> B,
        ) {
            // an array by value: nothing tells the compiler that the texts do
            // not overlap
            *to = from.map(f);
        }
        for (from, to) in from.as_chunks().0.iter().zip(to.as_chunks_mut().0) {
            chunk::<A, B, N>(from, to, &f);
        }
        match (from.last_chunk(), to.last_chunk_mut()) {
            (Some(from), Some(to)) => {
                chunk::<A, B, N>(from, to, &f);
                true
            }
            _ => false,
        }
    }
    let is_done = chunks::<A, B, 16>(from, to, f)
        || chunks::<A, B, 8>(from, to, f)
        || chunks::<A, B, 4>(from, to, f);
    if !is_done {
        for (to, &from) in to.iter_mut().zip(from) {
            *to = f(from);
        }
    }
}

/// Where four blocks of `N` bytes start that cover a text of `len` bytes, of `N`
/// to `4 * N`: the inner two are the outer ones when those cover it alone. A
/// loop or a branch over the length of a text costs more than the blocks, as the
/// next text has another length.
#[inline(always)]
pub fn covering<const N: usize>(len: usize) -> [usize; 4] {
    let inner = if len > 2 * N { N } else { 0 };
    [0, inner, len - N - inner, len - N]
}

/// The bytes up to which [`copy_bytes`] takes no call.
pub const COPIED_INLINE: usize = 64;

/// Copies `from` into `to`, which is as long, without a call for the short
/// texts most columns hold.
#[inline(always)]
pub fn copy_bytes(from: &[u8], to: &mut [u8]) {
    #[derive(Copy, Clone)]
    struct Same;
    impl MapBytes for Same {
        #[inline(always)]
        fn map<const N: usize>(self, bytes: [u8; N]) -> [u8; N] {
            bytes
        }
    }
    if from.len() <= COPIED_INLINE {
        map_bytes(from, to, Same);
    } else {
        to.copy_from_slice(from);
    }
}

/// What [`map_bytes`] makes of the bytes of a block, each by itself.
pub trait MapBytes: Copy {
    fn map<const N: usize>(self, bytes: [u8; N]) -> [u8; N];
}

/// Writes `map` of each byte of `from` into `to`, which is as long, with few branches
/// on the length: for texts of the same length [`map_units`] is faster.
#[inline(always)]
pub fn map_bytes(from: &[u8], to: &mut [u8], map: impl MapBytes) {
    /// # Safety
    /// Both have `N` bytes at each of `starts`.
    #[inline(always)]
    unsafe fn blocks<const N: usize>(
        from: *const u8,
        to: *mut u8,
        map: impl MapBytes,
        starts: impl IntoIterator<Item = usize>,
    ) {
        for at in starts {
            // SAFETY: forwarded to the caller, and an array of bytes has no alignment.
            unsafe { *to.add(at).cast() = map.map::<N>(*from.add(at).cast()) };
        }
    }
    debug_assert!(from.len() <= to.len());
    let len = from.len().min(to.len());
    let (from, to) = (from.as_ptr(), to.as_mut_ptr());
    // SAFETY: both have `len` bytes, and no block ends behind them.
    unsafe {
        match len {
            0 => {}
            1..4 => blocks::<1>(from, to, map, [0, len / 2, len - 1]),
            4..=16 => blocks::<4>(from, to, map, covering::<4>(len)),
            17..=64 => blocks::<16>(from, to, map, covering::<16>(len)),
            _ => blocks::<16>(from, to, map, (0..len - 16).step_by(16).chain([len - 16])),
        }
    }
}

/// The `len` values at `address`, or none when there are none, as an empty
/// value may have no address.
///
/// # Safety
/// `address` is that of `len` readable values that stay valid and unchanged
/// for `'a`, unless `len` is 0.
#[inline(always)]
unsafe fn read<'a, T>(address: u64, len: usize) -> &'a [T] {
    if len == 0 {
        return &[];
    }
    // SAFETY: forwarded to the caller.
    unsafe { slice::from_raw_parts(address as *const T, len) }
}

#[cold]
#[inline(never)]
fn too_long(len: usize) -> KernelError {
    KernelError::query(format!(
        "a value is too long [length={len}, max={MAX_TEXT_LEN}]"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copies_and_prefixes_cover_every_length() {
        #[derive(Copy, Clone)]
        struct Not;
        impl MapBytes for Not {
            fn map<const N: usize>(self, bytes: [u8; N]) -> [u8; N] {
                bytes.map(|byte| !byte)
            }
        }
        for len in 0..100 {
            let text: Vec<u8> = (1..=len as u8).collect();
            let mut copy = vec![0xFF; len];
            copy_bytes(&text, &mut copy);
            assert_eq!(copy, text);
            map_bytes(&text, &mut copy, Not);
            assert_eq!(copy, text.iter().map(|byte| !byte).collect::<Vec<_>>());
            let mut prefix = [0; 4];
            for (to, from) in prefix.iter_mut().zip(&text) {
                *to = *from;
            }
            let view = View::text::<Utf8>(&text, true).unwrap();
            assert_eq!(view.prefix(), u32::from_le_bytes(prefix));
            for taken in 0..=len {
                assert_eq!(
                    view.first::<Utf8>(taken),
                    View::text::<Utf8>(&text[..taken], true).unwrap(),
                );
            }
        }
    }

    #[test]
    fn copy_over_handles_self_aliasing() {
        use crate::allocator::TestAllocatorState;
        let tas = TestAllocatorState::new();
        let mut arena = Arena::new(tas.allocator());
        let stored = arena.store(b"hello world", 1).unwrap();
        let old = View::text::<Utf8>(stored, true).unwrap();
        let taken_before = arena.taken();

        // Identical view: returns `old` in place without aliasing UB or extra allocation.
        // SAFETY: `old` points to writable bytes owned by `arena`.
        let same = unsafe { old.copy_over(SqlType::VARCHAR, old, &mut arena) }.unwrap();
        assert_eq!(same, old);
        assert_eq!(arena.taken(), taken_before);
        assert_eq!(same.garbage_over(SqlType::VARCHAR, old), 0);
        // SAFETY: `same` points into `arena` which is still live.
        assert_eq!(unsafe { same.bytes(SqlType::VARCHAR) }, b"hello world");

        // Shorter prefix sharing the same start address: stays in place without aliasing UB.
        let prefix = old.first::<Utf8>(5);
        // SAFETY: `prefix` and `old` share the same start address in `arena`.
        let kept = unsafe { prefix.copy_over(SqlType::VARCHAR, old, &mut arena) }.unwrap();
        assert_eq!(kept, prefix);
        assert_eq!(arena.taken(), taken_before);
        assert_eq!(kept.garbage_over(SqlType::VARCHAR, old), 6);
        // SAFETY: `kept` points into `arena` which is still live.
        assert_eq!(unsafe { kept.bytes(SqlType::VARCHAR) }, b"hello");
    }
}
