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

//! The digests MD5 (RFC 1321), SHA1 and SHA256
//! (FIPS 180-4) of a BINARY or of the UTF-8 of a text, as lower-case
//! hexadecimal digits.
//!
//! A digest is a chain: each block of 64 bytes depends on the one before, so
//! one value offers a vector nothing to compute at once. Processors have
//! instructions for the rounds of SHA1 and SHA256, which the `sha1` and `sha2`
//! crates find when the program runs, so these digest one value after another.
//! None has any for MD5: its kernel digests the values of [`LANES`] rows side
//! by side, one per lane, and a lane whose value ends takes the next row at
//! once, so values of any length keep the lanes busy.

use std::array;

use sha1::Sha1;
use sha2::{Digest, Sha256};

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::ops::kernels::{splat, LANES, V};
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::text::text_arg;
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{
    declared_type, text_arena, Args, Conversion, Cx, Kernel, KernelFn, Mode, Op,
};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::expr::view::{Utf8, View};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};

/// The bytes a digest takes in at once.
const BLOCK: usize = 64;
/// The words of a block.
const WORDS: usize = BLOCK / 4;
/// The bytes of the length at the end of the last block.
const LENGTH: usize = 8;

type Words<const N: usize> = [V<u32>; N];

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let (binary, text): (KernelFn, KernelFn) = match raw.name {
        "MD5" => (md5::<true>, md5::<false>),
        "SHA1" => (sha::<Sha1, true>, sha::<Sha1, false>),
        "SHA256" => (sha::<Sha256, true>, sha::<Sha256, false>),
        _ => return Ok(None),
    };
    if raw.ty != SqlType::VARCHAR || raw.args.len() != 1 {
        return Ok(None);
    }
    if declared_type(raw, 0)?.tag() == tag::BINARY {
        convert_arg(raw, cx, 0, SqlType::BINARY, Mode::Implicit, conversions)?;
        return Ok(Some(Op::Kernel(Kernel::new(binary, false))));
    }
    // a STRING digests as its UTF-8
    if !text_arg(raw, cx, 0, SqlType::VARCHAR, conversions)? {
        return Ok(None);
    }
    Ok(Some(Op::Kernel(Kernel::new(text, false))))
}

#[inline(always)]
fn rotate(x: V<u32>, bits: u32) -> V<u32> {
    x << splat(bits) | x >> splat(32 - bits)
}

/// The bits of `y` where `x` is set, of `z` where it is not.
#[inline(always)]
fn choose(x: V<u32>, y: V<u32>, z: V<u32>) -> V<u32> {
    z ^ (x & (y ^ z))
}

/// The words MD5 starts from.
const START: [u32; 4] = [0x6745_2301, 0xEFCD_AB89, 0x98BA_DCFE, 0x1032_5476];

/// The words of MD5 after `block`.
#[inline(always)]
fn compress(state: Words<4>, block: Words<WORDS>) -> Words<4> {
    /// The whole part of `2^32 * |sin(i + 1)|`, by which RFC 1321 defines
        /// its table.
        #[rustfmt::skip]
        const SINES: [u32; 64] = [
            0xD76A_A478, 0xE8C7_B756, 0x2420_70DB, 0xC1BD_CEEE, 0xF57C_0FAF, 0x4787_C62A, 0xA830_4613, 0xFD46_9501,
            0x6980_98D8, 0x8B44_F7AF, 0xFFFF_5BB1, 0x895C_D7BE, 0x6B90_1122, 0xFD98_7193, 0xA679_438E, 0x49B4_0821,
            0xF61E_2562, 0xC040_B340, 0x265E_5A51, 0xE9B6_C7AA, 0xD62F_105D, 0x0244_1453, 0xD8A1_E681, 0xE7D3_FBC8,
            0x21E1_CDE6, 0xC337_07D6, 0xF4D5_0D87, 0x455A_14ED, 0xA9E3_E905, 0xFCEF_A3F8, 0x676F_02D9, 0x8D2A_4C8A,
            0xFFFA_3942, 0x8771_F681, 0x6D9D_6122, 0xFDE5_380C, 0xA4BE_EA44, 0x4BDE_CFA9, 0xF6BB_4B60, 0xBEBF_BC70,
            0x289B_7EC6, 0xEAA1_27FA, 0xD4EF_3085, 0x0488_1D05, 0xD9D4_D039, 0xE6DB_99E5, 0x1FA2_7CF8, 0xC4AC_5665,
            0xF429_2244, 0x432A_FF97, 0xAB94_23A7, 0xFC93_A039, 0x655B_59C3, 0x8F0C_CC92, 0xFFEF_F47D, 0x8584_5DD1,
            0x6FA8_7E4F, 0xFE2C_E6E0, 0xA301_4314, 0x4E08_11A1, 0xF753_7E82, 0xBD3A_F235, 0x2AD7_D2BB, 0xEB86_D391,
        ];
    const SHIFTS: [[u32; 4]; 4] = [
        [7, 12, 17, 22],
        [5, 9, 14, 20],
        [4, 11, 16, 23],
        [6, 10, 15, 21],
    ];
    let [mut a, mut b, mut c, mut d] = state;
    for step in 0..64 {
        let (mixed, word) = match step / 16 {
            0 => (choose(b, c, d), step),
            1 => (choose(d, b, c), 5 * step + 1),
            2 => (b ^ c ^ d, 3 * step + 5),
            _ => (c ^ (b | !d), 7 * step),
        };
        let sum = a + mixed + splat(SINES[step]) + block[word % WORDS];
        let next = b + rotate(sum, SHIFTS[step / 16][step % 4]);
        (a, b, c, d) = (d, next, b, c);
    }
    let [a0, b0, c0, d0] = state;
    [a0 + a, b0 + b, c0 + c, d0 + d]
}

/// The bytes of a value, a BINARY or a VARCHAR, or `None` for NULL.
///
/// # Safety
/// The view is one of a row the kernel computes, of an operand of the type.
#[inline(always)]
unsafe fn bytes<'a, const BINARY: bool>(view: View) -> Option<&'a [u8]> {
    if view.is_null() {
        return None;
    }
    // SAFETY: forwarded to the caller.
    Some(unsafe {
        if BINARY {
            view.bytes(SqlType::BINARY)
        } else {
            view.units::<Utf8>()
        }
    })
}

/// The SHA digest of each value.
fn sha<D: Digest, const BINARY: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    let a = args.get(0)?;
    let values = a.per_row::<View>(cx.rows)?;
    compute(cx, a.is_scalar(), out, |row, arena| {
        // SAFETY: `compute` asks for selected rows.
        let Some(value) = (unsafe { bytes::<BINARY>(values.at(row)) }) else {
            return Ok(View::NULL);
        };
        let digest = D::digest(value);
        Ok(write(
            arena,
            digest
                .as_chunks::<4>()
                .0
                .iter()
                .map(|word| u32::from_be_bytes(*word)),
        )?)
    })
}

/// Writes the digits of `words`, each from the highest.
#[inline(always)]
fn write(arena: &mut Arena, words: impl ExactSizeIterator<Item = u32>) -> KernelResult<View> {
    let len = words.len() * 8;
    let digits = arena.reserve(len, 1)?.as_chunks_mut::<8>().0;
    for (digits, word) in digits.iter_mut().zip(words) {
        *digits = hexadecimal(word);
    }
    View::text::<Utf8>(arena.commit(len)?, true)
}

/// The MD5 of each value.
fn md5<const BINARY: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let values = args.get(0)?;
    let views = values.values::<View>()?;
    let (rows, sel) = if values.is_scalar() {
        (1, Sel::All(1))
    } else {
        (cx.rows, cx.sel)
    };
    // SAFETY: the task reads the selected rows alone.
    let bytes = |row: usize| unsafe { bytes::<BINARY>(*views.get(row)?) };
    let tier = cx.tier;
    let arena = text_arena(&mut cx.texts)?;
    dispatch(tier, Md5 { bytes, rows, sel, arena, out })?;
    if values.is_scalar() {
        out.share_first()?;
    }
    Ok(())
}

struct Md5<'a, B> {
    bytes: B,
    rows: usize,
    sel: Sel<'a>,
    arena: &'a mut Arena,
    out: &'a mut Vector,
}

/// The value a lane digests.
#[derive(Copy, Clone)]
struct Lane<'a> {
    row: usize,
    /// The whole blocks to come.
    blocks: &'a [[u8; BLOCK]],
    /// The last blocks, which hold what is left of the value and its length,
    /// and how many of them there are.
    tail: [[u8; BLOCK]; 2],
    tail_len: usize,
    /// How many of them the lane took in.
    tail_at: usize,
}

impl<'a> Lane<'a> {
    #[inline(always)]
    fn new(row: usize, value: &'a [u8]) -> Self {
        let (blocks, rest) = value.as_chunks::<BLOCK>();
        let mut tail = [[0; BLOCK]; 2];
        tail[0][..rest.len()].copy_from_slice(rest);
        tail[0][rest.len()] = 0x80;
        let tail_len = 1 + (rest.len() + 1 + LENGTH > BLOCK) as usize;
        let bits = value.len() as u64 * 8;
        tail[tail_len - 1][BLOCK - LENGTH..].copy_from_slice(&bits.to_le_bytes());
        Self { row, blocks, tail, tail_len, tail_at: 0 }
    }

    /// The next block, or `None` when the lane took in the last.
    #[inline(always)]
    fn next(&mut self) -> Option<&[u8; BLOCK]> {
        if let Some((block, blocks)) = self.blocks.split_first() {
            self.blocks = blocks;
            return Some(block);
        }
        let block = self.tail[..self.tail_len].get(self.tail_at)?;
        self.tail_at += 1;
        Some(block)
    }

    #[inline(always)]
    fn is_done(&self) -> bool {
        self.blocks.is_empty() && self.tail_at == self.tail_len
    }
}

impl<'v, B: Fn(usize) -> Option<&'v [u8]>> SimdTask for Md5<'_, B> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { bytes, rows, sel, arena, out } = self;
        let views = out.dense::<View>(rows)?;
        let mut selected = (0..sel.len()).map(|index| sel.row(index));
        let mut lanes: [Option<Lane>; LANES] = [None; LANES];
        let mut state = START.map(splat);
        loop {
            let mut blocks = [[0u8; BLOCK]; LANES];
            let mut is_idle = true;
            for (index, (slot, block)) in lanes.iter_mut().zip(&mut blocks).enumerate() {
                while slot.is_none() {
                    let Some(row) = selected.next() else {
                        break;
                    };
                    match bytes(row) {
                        Some(value) => {
                            *slot = Some(Lane::new(row, value));
                            for (word, start) in state.iter_mut().zip(START) {
                                word.as_mut_array()[index] = start;
                            }
                        }
                        None => views[row] = View::NULL,
                    }
                }
                if let Some(next) = slot.as_mut().and_then(Lane::next) {
                    *block = *next;
                    is_idle = false;
                }
            }
            if is_idle {
                return Ok(());
            }
            state = compress(state, transpose(&blocks));
            for (index, slot) in lanes.iter_mut().enumerate() {
                let Some(lane) = slot.filter(Lane::is_done) else {
                    continue;
                };
                let words = state.iter().map(|word| word.as_array()[index].swap_bytes());
                views[lane.row] = write(arena, words)?;
                *slot = None;
            }
        }
    }
}

/// The words of the blocks, by lane.
#[inline(always)]
fn transpose(blocks: &[[u8; BLOCK]; LANES]) -> Words<WORDS> {
    array::from_fn(|word| {
        V::from_array(array::from_fn(|lane| {
            u32::from_le_bytes(blocks[lane].as_chunks::<4>().0[word])
        }))
    })
}

/// The digits of `word`, the highest first.
#[inline(always)]
fn hexadecimal(word: u32) -> [u8; 8] {
    // a digit per byte, the first lowest
    let mut digits = word.swap_bytes() as u64;
    digits = (digits | digits << 16) & 0x0000_FFFF_0000_FFFF;
    digits = (digits | digits << 8) & 0x00FF_00FF_00FF_00FF;
    digits = (digits >> 4 | digits << 8) & 0x0F0F_0F0F_0F0F_0F0F;
    let letters = (digits + 0x0606_0606_0606_0606) >> 4 & 0x0101_0101_0101_0101;
    // 'a' is 39 above the character after '9'
    (digits + 0x3030_3030_3030_3030 + letters * 39).to_le_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_the_digits_of_a_word() {
        for word in [0, 0x0123_4567, 0x89AB_CDEF, u32::MAX, 0xF00A_9009] {
            assert_eq!(hexadecimal(word), *format!("{word:08x}").as_bytes());
        }
    }
}
