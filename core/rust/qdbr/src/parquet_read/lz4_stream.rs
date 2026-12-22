//! Resumable LZ4 block decoder.
//!
//! `LZ4_decompress_safe` decodes a whole block at once. A page of 100k strings decodes to
//! megabytes, which overflow the CPU caches: every byte travels to DRAM and back before a filter
//! or an aggregate reads it, and a few cores decoding this way use up the memory bandwidth of the
//! machine. This decoder stops after any number of bytes and resumes where it stopped, so that the
//! caller consumes a block piece by piece in a buffer that stays in the cache. The buffer has to
//! keep only the last [`HISTORY_SIZE`] bytes, the farthest an LZ4 match reaches back.

use crate::allocator::AcVec;
use crate::parquet::error::{fmt_err, ParquetError, ParquetResult};
use std::ffi::{c_char, c_int};
use std::ptr;

unsafe extern "C" {
    /// Part of `liblz4`, which the `lz4` crate links but does not declare this function of.
    fn LZ4_decompress_safe_usingDict(
        source: *const c_char,
        dest: *mut c_char,
        compressed_size: c_int,
        max_output_size: c_int,
        dict_start: *const c_char,
        dict_size: c_int,
    ) -> c_int;
}

/// The most preceding output a match can refer to.
pub(crate) const HISTORY_SIZE: usize = 64 * 1024;

/// Bytes one copy step moves.
const STEP: usize = 32;

/// The fast loop decodes the sequences whose lengths take at most one extension byte. Such a
/// sequence has up to 15 + 254 literals and a match of up to 4 + 15 + 254 bytes.
const FAST_LITERALS: usize = 15 + 254;
const FAST_MATCH: usize = MIN_MATCH + 15 + 254;

/// The distances to the end of the block and to the end of the output from which the fast loop
/// decodes one more sequence without checks: a token, two extension bytes, the literals in whole
/// steps and an offset; the literals and the match in whole steps.
const INPUT_MARGIN: usize = 1 + 2 + FAST_LITERALS + STEP + 2;
const OUTPUT_MARGIN: usize = FAST_LITERALS + FAST_MATCH + STEP;

const MIN_MATCH: usize = 4;

/// Most sequences are short: their token holds both lengths. Such a sequence reads at most 17 bytes,
/// and writes at most 14 literals and a match of 18 bytes.
const SHORT_LITERALS: usize = 14;
const SHORT_MATCH: usize = MIN_MATCH + 14;
const SHORT_SEQUENCE: usize = SHORT_LITERALS + SHORT_MATCH;

/// The position of the decoder in a block. A pause can split a sequence: `literals` and
/// `match_len` hold what is left of it, and a non-zero `offset` tells that its match has started.
#[derive(Debug, Default)]
pub(crate) struct Lz4Stream {
    input_pos: usize,
    literals: usize,
    match_len: usize,
    offset: usize,
    is_finished: bool,
}

impl Lz4Stream {
    /// Whether the decoder consumed the whole block. A block may end with an empty sequence, which
    /// decodes to nothing and so stays unread when the output ends before it.
    pub(crate) fn is_finished(&self, block: &[u8]) -> bool {
        self.is_finished
            || (self.literals == 0
                && self.match_len == 0
                && matches!(block.get(self.input_pos..), Some([token]) if token >> 4 == 0))
    }

    /// Decodes the next `count` bytes of `block` and appends them to `output`, which ends with the
    /// bytes this stream decoded before, all of them or the last [`HISTORY_SIZE`]. Appends zeros
    /// after the end of a block that holds fewer bytes, as `decompress_append` does.
    ///
    /// Each call takes the same `block`. After an error the stream must not be used again.
    pub(crate) fn decode_append(
        &mut self,
        block: &[u8],
        output: &mut AcVec<u8>,
        count: usize,
    ) -> ParquetResult<()> {
        self.decode_append_at(block, output, 0, count)
    }

    /// As [`Self::decode_append`], but finishes the sequence in which the `count` bytes end, as long
    /// as that takes no more than `max_count` bytes. A pause inside a sequence costs as much as
    /// decoding dozens of them. Returns the number of appended bytes.
    pub(crate) fn decode_append_ahead(
        &mut self,
        block: &[u8],
        output: &mut AcVec<u8>,
        count: usize,
        max_count: usize,
    ) -> ParquetResult<usize> {
        let max_count = max_count.min(count + OUTPUT_MARGIN);
        self.decode_range(block, output, 0, count, max_count)
    }

    /// As [`Self::decode_append`], for an `output` in which the bytes of this stream start at
    /// `block_start`.
    pub(crate) fn decode_append_at(
        &mut self,
        block: &[u8],
        output: &mut AcVec<u8>,
        block_start: usize,
        count: usize,
    ) -> ParquetResult<()> {
        self.decode_range(block, output, block_start, count, count)?;
        Ok(())
    }

    fn decode_range(
        &mut self,
        block: &[u8],
        output: &mut AcVec<u8>,
        block_start: usize,
        count: usize,
        max_count: usize,
    ) -> ParquetResult<usize> {
        assert!(block_start <= output.len() && count <= max_count);
        output.reserve(max_count)?;
        let start = output.len() - block_start;
        let target = start + count;
        let limit = start + max_count;
        // SAFETY: `block_start` is in `output`.
        let to = unsafe { output.as_mut_ptr().add(block_start) };
        // SAFETY: `to` has capacity for `limit` bytes, and its first `start` bytes are initialized.
        let end = unsafe { self.decode_dispatch(block, to, start, target, limit) }
            .ok_or_else(corrupt_block)?;
        debug_assert!(end <= limit);
        let filled = end.max(target);
        // SAFETY: the decoder initialized `[start, end)`, and this fills the rest up to `target`.
        unsafe {
            ptr::write_bytes(to.add(end), 0, filled - end);
            output.set_len(block_start + filled);
        }
        Ok(filled - start)
    }

    /// Decodes all that is left of `block`, which must be the `count` bytes that the page has left,
    /// and appends them to `output` as [`Self::decode_append_at`] does. The bytes of this stream in
    /// `output` must be all it decoded before, or at least the last [`HISTORY_SIZE`].
    ///
    /// Every sequence boundary splits a block in two valid ones, so `liblz4` can take over there. It
    /// is up to a third faster on fixed-size values, which have shorter matches than strings.
    pub(crate) fn decode_rest_at(
        &mut self,
        block: &[u8],
        output: &mut AcVec<u8>,
        block_start: usize,
        count: usize,
    ) -> ParquetResult<()> {
        assert!(block_start <= output.len());
        output.reserve(count)?;
        let start = output.len() - block_start;
        let limit = start + count;
        // SAFETY: `block_start` is in `output`.
        let to = unsafe { output.as_mut_ptr().add(block_start) };
        // SAFETY: `to` has capacity for `limit` bytes, and its first `start` bytes are initialized.
        let end = unsafe { self.decode_rest(block, to, start, limit) }.ok_or_else(corrupt_block)?;
        debug_assert!(end <= limit);
        // SAFETY: the decoder initialized `[start, end)`, and this fills the rest up to `limit`.
        unsafe {
            ptr::write_bytes(to.add(end), 0, limit - end);
            output.set_len(block_start + limit);
        }
        Ok(())
    }

    /// # Safety
    /// As for [`Self::decode`].
    unsafe fn decode_rest(
        &mut self,
        block: &[u8],
        output: *mut u8,
        mut pos: usize,
        limit: usize,
    ) -> Option<usize> {
        if self.literals > 0 || self.match_len > 0 {
            pos = unsafe { self.finish_sequence(block, output, pos, limit) }?;
        }
        if pos == limit || self.is_finished {
            return Some(pos);
        }
        let input = block.get(self.input_pos..)?;
        let history = pos.min(HISTORY_SIZE);
        // SAFETY: LZ4_decompress_safe_usingDict reads `input` and the initialized bytes before
        // `pos`, and writes at most `limit - pos` bytes from there.
        let written = unsafe {
            LZ4_decompress_safe_usingDict(
                input.as_ptr().cast(),
                output.add(pos).cast(),
                c_int::try_from(input.len()).ok()?,
                c_int::try_from(limit - pos).ok()?,
                output.add(pos - history).cast(),
                history as c_int,
            )
        };
        // A negative count reports a corrupt block, or one that decompresses past `limit`.
        pos += usize::try_from(written).ok()?;
        self.input_pos = block.len();
        self.is_finished = true;
        Some(pos)
    }

    #[inline]
    unsafe fn decode_dispatch(
        &mut self,
        block: &[u8],
        output: *mut u8,
        pos: usize,
        target: usize,
        limit: usize,
    ) -> Option<usize> {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx2") {
            return unsafe { self.decode_avx2(block, output, pos, target, limit) };
        }
        unsafe { self.decode(block, output, pos, target, limit) }
    }

    #[cfg(target_arch = "x86_64")]
    #[target_feature(enable = "avx2")]
    unsafe fn decode_avx2(
        &mut self,
        block: &[u8],
        output: *mut u8,
        pos: usize,
        target: usize,
        limit: usize,
    ) -> Option<usize> {
        unsafe { self.decode(block, output, pos, target, limit) }
    }

    /// Decodes at least up to `target` and at most up to `limit`, or to the end of the block, and
    /// returns the output position, or `None` when the block is corrupt.
    ///
    /// # Safety
    /// `output` must be valid for writes up to `limit` and initialized up to `pos`.
    #[inline(always)]
    unsafe fn decode(
        &mut self,
        block: &[u8],
        output: *mut u8,
        mut pos: usize,
        target: usize,
        limit: usize,
    ) -> Option<usize> {
        if self.literals > 0 || self.match_len > 0 {
            pos = unsafe { self.finish_sequence(block, output, pos, limit) }?;
        }
        while pos < target && !self.is_finished {
            // No sequence is pending here.
            if pos < HISTORY_SIZE {
                // Up to where every offset is valid.
                let history_limit = limit.min(HISTORY_SIZE + OUTPUT_MARGIN);
                pos = unsafe { self.decode_fast::<true>(block, output, pos, history_limit) }?;
            }
            if pos >= HISTORY_SIZE {
                pos = unsafe { self.decode_fast::<false>(block, output, pos, limit) }?;
            }
            if pos >= target {
                break;
            }

            // A sequence the fast loop does not take: a long one, or one near the end of the block
            // or of the output.
            let mut input_pos = self.input_pos;
            let token = *block.get(input_pos)? as usize;
            input_pos += 1;
            let mut literals = token >> 4;
            if literals == 15 {
                literals = read_length(block, &mut input_pos, literals)?;
            }
            self.input_pos = input_pos;
            self.literals = literals;
            self.match_len = token & 15;
            self.offset = 0;
            pos = unsafe { self.finish_sequence(block, output, pos, limit) }?;
        }
        Some(pos)
    }

    /// Decodes whole sequences while it can do so without bounds checks, and returns the output
    /// position, or `None` when an offset is invalid. Checks that offsets do not reach before the
    /// output only when `CHECK_OFFSET` is set; the caller clears it once no 16-bit offset can.
    ///
    /// Two hyperthreads that decode on one core compete for its execution slots, and a sequence is 8
    /// to 16 bytes long on average, so every instruction of this loop counts: the offset check alone
    /// takes 15% of their throughput.
    ///
    /// A thread that has the core to itself waits for latency instead: a token holds the address of
    /// the next one, so a sequence takes at least as long as the way from token to token. That way
    /// is a load, a shift and a load whose address is a sum, see [`read_next_token`]. The loop
    /// branches on the rare long lengths, because computing them would make the way longer. It also
    /// leaves the rare short offsets to the code after it, because with more code in the loop the
    /// compiler runs out of registers and keeps the token on the stack.
    ///
    /// # Safety
    /// As for [`Self::decode`], and `pos >= HISTORY_SIZE` when `CHECK_OFFSET` is not set.
    #[inline(always)]
    unsafe fn decode_fast<const CHECK_OFFSET: bool>(
        &mut self,
        block: &[u8],
        output: *mut u8,
        pos: usize,
        limit: usize,
    ) -> Option<usize> {
        if block.len() - self.input_pos < INPUT_MARGIN || limit.saturating_sub(pos) < OUTPUT_MARGIN
        {
            return Some(pos);
        }
        // SAFETY: a sequence that this loop decodes reads less than INPUT_MARGIN bytes and writes
        // less than OUTPUT_MARGIN bytes, also where the last step runs past its end, and the loop
        // starts one only with both margins ahead. Before every match copy the offset is known not
        // to reach before the output.
        unsafe {
            let input_start = block.as_ptr();
            let input_end = input_start.add(block.len() - INPUT_MARGIN);
            let output_end = output.add(limit - OUTPUT_MARGIN);
            let mut input = input_start.add(self.input_pos);
            let mut to = output.add(pos);
            'batches: while input <= input_end && to <= output_end {
                // This many short sequences start with both margins ahead, so that one counter
                // replaces both checks. A long sequence ends the batch.
                let input_left = input_end.offset_from(input) as usize;
                let output_left = output_end.offset_from(to) as usize;
                let mut batch = input_left.min(output_left) / SHORT_SEQUENCE + 1;
                let mut token = *input as usize;
                loop {
                    let literals = token >> 4;
                    let match_code = token & 15;
                    if literals == 15 || match_code == 15 {
                        break;
                    }
                    ptr::copy_nonoverlapping(input.add(1), to, STEP / 2);
                    let offset = read_u16(input.add(literals + 1));
                    let next_token = read_next_token(input, literals);
                    if offset < SHORT_MATCH {
                        break;
                    }
                    let match_to = to.add(literals);
                    if CHECK_OFFSET && offset > match_to.offset_from(output) as usize {
                        return None;
                    }
                    // The step may overlap its source, but only past the match.
                    ptr::copy(match_to.sub(offset), match_to, STEP);
                    token = next_token;
                    input = input.add(literals + 3);
                    to = match_to.add(match_code + MIN_MATCH);
                    batch -= 1;
                    if batch == 0 {
                        continue 'batches;
                    }
                }

                let mut from = input.add(1);
                let mut literals = token >> 4;
                if literals == 15 {
                    let extension = *from as usize;
                    if extension == 255 {
                        break;
                    }
                    from = from.add(1);
                    literals += extension;
                }
                copy_long(to, from, literals);
                from = from.add(literals);
                let match_to = to.add(literals);
                let offset = read_u16(from);
                from = from.add(2);
                if CHECK_OFFSET && offset > match_to.offset_from(output) as usize {
                    return None;
                }
                let mut match_len = token & 15;
                if match_len == 15 {
                    let extension = *from as usize;
                    if extension == 255 {
                        break;
                    }
                    from = from.add(1);
                    match_len += extension;
                }
                match_len += MIN_MATCH;
                if offset >= STEP {
                    copy_long(match_to, match_to.sub(offset), match_len);
                } else if offset > 0 {
                    copy_overlapping(match_to, offset, match_len);
                } else {
                    return None;
                }
                to = match_to.add(match_len);
                input = from;
            }
            self.input_pos = input.offset_from(input_start) as usize;
            Some(to.offset_from(output) as usize)
        }
    }

    /// Copies what is left of the pending sequence, as far as `limit`, and checks every access.
    ///
    /// # Safety
    /// As for [`Self::decode`].
    #[inline(never)]
    unsafe fn finish_sequence(
        &mut self,
        block: &[u8],
        output: *mut u8,
        mut pos: usize,
        limit: usize,
    ) -> Option<usize> {
        if self.offset == 0 {
            let count = self.literals.min(limit - pos);
            let literals = block.get(self.input_pos..self.input_pos.checked_add(self.literals)?)?;
            unsafe { ptr::copy_nonoverlapping(literals.as_ptr(), output.add(pos), count) };
            self.input_pos += count;
            self.literals -= count;
            pos += count;
            if self.literals > 0 {
                return Some(pos);
            }
            if self.input_pos == block.len() {
                // The last sequence of a block has no match.
                self.is_finished = true;
                self.match_len = 0;
                return Some(pos);
            }
            let offset = block.get(self.input_pos..self.input_pos + 2)?;
            self.offset = u16::from_le_bytes([offset[0], offset[1]]) as usize;
            self.input_pos += 2;
            if self.match_len == 15 {
                self.match_len = read_length(block, &mut self.input_pos, 15)?;
            }
            self.match_len += MIN_MATCH;
        }
        if self.offset == 0 || self.offset > pos {
            return None;
        }
        let count = self.match_len.min(limit - pos);
        // Whole steps, as long as they end before `limit`.
        let stepped = count.min((limit - pos).saturating_sub(STEP));
        unsafe {
            if stepped > 0 {
                copy_match(output.add(pos), self.offset, stepped);
            }
            for i in pos + stepped..pos + count {
                *output.add(i) = *output.add(i - self.offset);
            }
        }
        self.match_len -= count;
        if self.match_len == 0 {
            self.offset = 0;
        }
        Some(pos + count)
    }
}

/// # Safety
/// `from` must be valid for a read of two bytes.
#[inline(always)]
unsafe fn read_u16(from: *const u8) -> usize {
    u16::from_le(unsafe { ptr::read_unaligned(from.cast::<u16>()) }) as usize
}

/// Reads the token after a short sequence with this number of literals, whose own token is at
/// `input`: the literals and a two-byte offset lie between the two.
///
/// The compiler also needs the address for `input`, so it would add it up first and then load from
/// there. The CPU adds it up as a part of the load for free, which saves up to two of the seven
/// cycles from token to token.
///
/// # Safety
/// `input + literals + 3` must be valid for a read.
#[inline(always)]
unsafe fn read_next_token(input: *const u8, literals: usize) -> usize {
    #[cfg(target_arch = "x86_64")]
    {
        let token: usize;
        // SAFETY: only reads the byte that the caller vouches for. A write to a 32-bit register
        // clears the upper half of the 64-bit one.
        unsafe {
            std::arch::asm!(
                "movzx {token:e}, byte ptr [{input} + {literals} + 3]",
                input = in(reg) input,
                literals = in(reg) literals,
                token = lateout(reg) token,
                options(pure, readonly, nostack, preserves_flags),
            )
        };
        token
    }
    #[cfg(not(target_arch = "x86_64"))]
    unsafe {
        *input.add(literals + 3) as usize
    }
}

fn corrupt_block() -> ParquetError {
    fmt_err!(
        Layout,
        "could not decompress LZ4_RAW page: its data is corrupt"
    )
}

/// Reads the bytes that extend a literal or match length.
#[inline(always)]
fn read_length(block: &[u8], pos: &mut usize, mut length: usize) -> Option<usize> {
    loop {
        let byte = *block.get(*pos)?;
        *pos += 1;
        // At most 255 per input byte, so the sum cannot overflow.
        length += byte as usize;
        if byte != 255 {
            return Some(length);
        }
    }
}

/// Copies `count` bytes as [`copy_steps`] does, and a whole step when `count` is zero. The compiler
/// would turn a plain loop into one that computes and unrolls its steps first, which takes longer
/// than the one or two steps that nearly all lengths need.
#[inline(always)]
unsafe fn copy_long(to: *mut u8, from: *const u8, count: usize) {
    unsafe {
        ptr::copy_nonoverlapping(from, to, STEP);
        if count > STEP {
            ptr::copy_nonoverlapping(from.add(STEP), to.add(STEP), STEP);
            if count > 2 * STEP {
                copy_steps(to.add(2 * STEP), from.add(2 * STEP), count - 2 * STEP);
            }
        }
    }
}

/// Copies `count > 0` bytes in whole steps, so it writes less than a step past them.
#[inline(always)]
unsafe fn copy_steps(to: *mut u8, from: *const u8, count: usize) {
    let mut copied = 0;
    loop {
        // A step that overlaps its source by less than a step would break the pattern of a match;
        // the callers pass a distance of at least a step.
        unsafe { ptr::copy_nonoverlapping(from.add(copied), to.add(copied), STEP) };
        copied += STEP;
        if copied >= count {
            break;
        }
    }
}

/// Copies a match of `count > 0` bytes that starts `offset > 0` bytes before `to`, and less than a
/// step past them. A match longer than its offset repeats the bytes between the two.
#[inline(always)]
unsafe fn copy_match(to: *mut u8, offset: usize, count: usize) {
    unsafe {
        if offset >= STEP {
            copy_steps(to, to.sub(offset), count);
        } else {
            copy_overlapping(to, offset, count);
        }
    }
}

/// Copies a match with an offset shorter than a step, see [`copy_match`].
#[inline(always)]
unsafe fn copy_overlapping(to: *mut u8, offset: usize, count: usize) {
    const HALF: usize = STEP / 2;
    unsafe {
        let from = to.cast_const().sub(offset);
        let mut copied = 0;
        if offset >= HALF {
            while copied < count {
                ptr::copy_nonoverlapping(from.add(copied), to.add(copied), HALF);
                copied += HALF;
            }
            return;
        }
        let pattern = repeat_pattern(from, offset);
        // The longest stride that keeps the pattern in phase.
        let stride = HALF / offset * offset;
        while copied < count {
            ptr::copy_nonoverlapping(pattern.as_ptr(), to.add(copied), HALF);
            copied += stride;
        }
    }
}

/// Returns 16 bytes that repeat the first `length < 16` bytes at `from`.
///
/// # Safety
/// The `length` bytes at `from` must be initialized, and 16 bytes there valid for reads.
#[inline(always)]
unsafe fn repeat_pattern(from: *const u8, length: usize) -> [u8; 16] {
    #[cfg(target_arch = "x86_64")]
    {
        use std::arch::x86_64::{__m128i, _mm_loadu_si128, _mm_shuffle_epi8, _mm_storeu_si128};
        #[target_feature(enable = "ssse3")]
        #[inline]
        unsafe fn shuffle(from: *const u8, indexes: &[u8; 16]) -> [u8; 16] {
            let mut result = [0; 16];
            unsafe {
                let bytes = _mm_loadu_si128(from.cast::<__m128i>());
                let indexes = _mm_loadu_si128(indexes.as_ptr().cast::<__m128i>());
                let shuffled = _mm_shuffle_epi8(bytes, indexes);
                _mm_storeu_si128(result.as_mut_ptr().cast::<__m128i>(), shuffled);
            }
            result
        }
        if is_x86_feature_detected!("ssse3") {
            return unsafe { shuffle(from, &REPEAT_INDEXES[length]) };
        }
    }
    let mut result = [0; 16];
    for (byte, &index) in result.iter_mut().zip(&REPEAT_INDEXES[length]) {
        *byte = unsafe { *from.add(index as usize) };
    }
    result
}

/// For each pattern length, the byte of the pattern at each position of 16 bytes that repeat it.
static REPEAT_INDEXES: [[u8; 16]; 16] = {
    let mut indexes = [[0; 16]; 16];
    let mut length = 1;
    while length < 16 {
        let mut i = 0;
        while i < 16 {
            indexes[length][i] = (i % length) as u8;
            i += 1;
        }
        length += 1;
    }
    indexes
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    fn compress(data: &[u8]) -> Vec<u8> {
        lz4::block::compress(data, None, false).expect("compress")
    }

    /// Decodes `block` in pieces of the sizes `next_piece` gives, keeping only the history a match
    /// can reach between them.
    fn decode_in_pieces(
        block: &[u8],
        size: usize,
        mut next_piece: impl FnMut() -> usize,
    ) -> ParquetResult<Vec<u8>> {
        let tas = TestAllocatorState::new();
        let mut window = AcVec::new_in(tas.allocator());
        let mut stream = Lz4Stream::default();
        let mut result = Vec::with_capacity(size);
        while result.len() < size {
            if window.len() > HISTORY_SIZE {
                let from = window.len() - HISTORY_SIZE;
                window.copy_within(from.., 0);
                window.truncate(HISTORY_SIZE);
            }
            let count = next_piece().clamp(1, size - result.len());
            let start = window.len();
            stream.decode_append(block, &mut window, count)?;
            assert_eq!(window.len(), start + count);
            result.extend_from_slice(&window[start..]);
        }
        assert!(stream.is_finished(block));
        Ok(result)
    }

    /// Bytes with literal runs, matches at short and far offsets, and long runs of one byte.
    fn random_data(rnd: &mut StdRng, size: usize) -> Vec<u8> {
        let mut data: Vec<u8> = Vec::with_capacity(size + 1024);
        while data.len() < size {
            match rnd.random_range(0..5) {
                0 => {
                    let count = rnd.random_range(1..600);
                    data.extend((0..count).map(|_| rnd.random::<u8>()));
                }
                1 => {
                    let byte = rnd.random::<u8>();
                    data.extend(std::iter::repeat_n(byte, rnd.random_range(1..3000)));
                }
                _ if data.is_empty() => {}
                kind => {
                    let far = if kind == 2 { 70 } else { 70_000 };
                    let offset = rnd.random_range(1..=data.len().min(far));
                    for _ in 0..rnd.random_range(1..400) {
                        data.push(data[data.len() - offset]);
                    }
                }
            }
        }
        data.truncate(size);
        data
    }

    #[test]
    fn decoding_ahead_splits_only_long_sequences() {
        let mut rng = StdRng::seed_from_u64(5);
        let tas = TestAllocatorState::new();
        for has_long_sequences in [false, true] {
            let mut data = Vec::new();
            while data.len() < 400_000 {
                match rng.random_range(0..40) {
                    // Longer than the fast loop takes.
                    0 if has_long_sequences => {
                        data.extend((0..rng.random_range(300..3_000)).map(|_| rng.random::<u8>()));
                        data.resize(data.len() + rng.random_range(300..3_000), b'x');
                    }
                    _ => data.extend(format!("/path/{}?q=", rng.random_range(0..5_000)).bytes()),
                }
            }
            let block = compress(&data);
            for max_step in [1, 100, 5_000, 200_000] {
                let mut stream = Lz4Stream::default();
                let mut output = AcVec::new_in(tas.allocator());
                let mut split_count = 0;
                while output.len() < data.len() {
                    let left = data.len() - output.len();
                    let count = rng.random_range(1..=max_step).min(left);
                    let before = output.len();
                    let appended = stream
                        .decode_append_ahead(&block, &mut output, count, left)
                        .expect("decode");
                    assert_eq!(output.len(), before + appended);
                    assert!((count..=left.min(count + OUTPUT_MARGIN)).contains(&appended));
                    assert!(output[before..] == data[before..before + appended]);
                    // The fast loop stops ahead of the end of the page and of its block.
                    let is_near_end = left - appended < 2 * (INPUT_MARGIN + OUTPUT_MARGIN);
                    let is_split = stream.literals > 0 || stream.match_len > 0;
                    split_count += (is_split && !is_near_end) as usize;
                }
                assert!(stream.is_finished(&block));
                if !has_long_sequences {
                    assert_eq!(split_count, 0, "steps of up to {max_step} bytes");
                }
            }
        }
    }

    #[test]
    fn decodes_random_blocks_in_random_pieces() {
        for seed in 0..300u64 {
            let mut rnd = StdRng::seed_from_u64(seed);
            let size = rnd.random_range(1..400_000);
            let data = random_data(&mut rnd, size);
            let block = compress(&data);
            let most = *[1usize, 40, 1000, 70_000, 1_000_000]
                .get(rnd.random_range(0..5))
                .unwrap();
            let size = if most == 1 { size.min(20_000) } else { size };
            let (data, block) = if size < data.len() {
                (data[..size].to_vec(), compress(&data[..size]))
            } else {
                (data, block)
            };
            let decoded = decode_in_pieces(&block, data.len(), || rnd.random_range(1..=most))
                .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
            assert!(decoded == data, "seed {seed}");
        }
    }

    #[test]
    fn decodes_every_split_of_a_small_block() {
        let mut data = b"abcabcabcabcabcabcabcabcabc-0123456789-".to_vec();
        data.extend(std::iter::repeat_n(b'x', 90));
        data.extend_from_slice(b"0123456789-the end of the block");
        let block = compress(&data);
        for split in 1..data.len() {
            let mut pieces = [split, usize::MAX].into_iter();
            let decoded = decode_in_pieces(&block, data.len(), || pieces.next().unwrap()).unwrap();
            assert_eq!(decoded, data, "split {split}");
        }
    }

    #[test]
    fn fills_zeros_after_a_short_block() -> ParquetResult<()> {
        let data = b"a short block a short block a short block";
        let block = compress(data);
        let tas = TestAllocatorState::new();
        let mut output = AcVec::new_in(tas.allocator());
        let mut stream = Lz4Stream::default();
        stream.decode_append(&block, &mut output, data.len() + 100)?;
        assert!(stream.is_finished(&block));
        assert_eq!(&output[..data.len()], data);
        assert_eq!(&output[data.len()..], [0u8; 100]);
        stream.decode_append(&block, &mut output, 5)?;
        assert_eq!(&output[data.len() + 100..], [0u8; 5]);
        Ok(())
    }

    #[test]
    fn rejects_corrupt_blocks() {
        let decode = |block: &[u8], count: usize| {
            let tas = TestAllocatorState::new();
            let mut output = AcVec::new_in(tas.allocator());
            Lz4Stream::default()
                .decode_append(block, &mut output, count)
                .map(|_| output.to_vec())
        };
        // The block ends inside a token's literals, before an offset, inside it, and inside a length.
        for block in [
            &[][..],
            &[0x50, b'a'],
            &[0x14, b'a', 1],
            &[0xf0, 255],
            &[0x1f, b'a', 1, 0, 255],
        ] {
            let error = decode(block, 1000).expect_err("corrupt");
            assert!(
                error
                    .to_string()
                    .contains("could not decompress LZ4_RAW page: its data is corrupt"),
                "{error}"
            );
        }
        // Matches with offset 0 and from before the start of the block.
        assert!(decode(&[0x14, b'a', 0, 0, 0], 1000).is_err());
        assert!(decode(&[0x14, b'a', 2, 0, 0], 1000).is_err());
        assert_eq!(decode(&[0x14, b'a', 1, 0, 0], 9).unwrap(), b"aaaaaaaaa");
    }

    #[test]
    fn rejects_invalid_offsets_far_from_the_ends() {
        // Sequences of a literal and a match: a short match, and one with a length byte.
        for (tail, match_len) in [(&[][..], 8), (&[3][..], 22)] {
            let sequence_len = 1 + match_len;
            let token = if tail.is_empty() { 0x14 } else { 0x1f };
            let decode = |index: usize, offset: usize| {
                let mut block = vec![];
                for i in 0..500 {
                    let offset = if i == index { offset } else { 1 };
                    block.extend([token, b'a', offset as u8, (offset >> 8) as u8]);
                    block.extend(tail);
                }
                block.push(0);
                let tas = TestAllocatorState::new();
                let mut output = AcVec::new_in(tas.allocator());
                Lz4Stream::default()
                    .decode_append(&block, &mut output, 500 * sequence_len)
                    .map(|_| output.to_vec())
            };
            for index in [0, 1, 5, 100] {
                let farthest = index * sequence_len + 1;
                for offset in [1, farthest] {
                    let output = decode(index, offset).expect("valid");
                    assert_eq!(output, vec![b'a'; 500 * sequence_len], "{index} {offset}");
                }
                for offset in [0, farthest + 1, farthest + 1_000] {
                    let error = decode(index, offset).expect_err("invalid offset");
                    assert!(
                        error
                            .to_string()
                            .contains("could not decompress LZ4_RAW page: its data is corrupt"),
                        "{index} {offset} {error}"
                    );
                }
            }
        }
    }

    #[test]
    fn decodes_the_rest_after_every_split() -> ParquetResult<()> {
        let tas = TestAllocatorState::new();
        let mut rnd = StdRng::seed_from_u64(0x2e57);
        for round in 0..200 {
            // Runs of a few symbols give short and overlapping matches, long ones and literals.
            let size = if round < 100 { 300 } else { 200_000 };
            let mut data = Vec::new();
            while data.len() < size {
                let run = rnd.random_range(1..100);
                match rnd.random_range(0..3) {
                    0 => data.extend((0..run).map(|_| rnd.random::<u8>())),
                    1 => data.extend(std::iter::repeat_n(b'x', run)),
                    _ => data
                        .extend_from_within(data.len() / 2..data.len().min(data.len() / 2 + run)),
                }
            }
            let block = compress(&data);
            let split = rnd.random_range(0..=data.len());
            let block_start = rnd.random_range(0..100);
            let mut output = AcVec::new_in(tas.allocator());
            output.resize(block_start, 7)?;
            let mut stream = Lz4Stream::default();
            stream.decode_append_at(&block, &mut output, block_start, split)?;
            // Bytes past the end of the block read as zeros.
            let excess = rnd.random_range(0..2) * 50;
            stream.decode_rest_at(
                &block,
                &mut output,
                block_start,
                data.len() - split + excess,
            )?;
            assert!(stream.is_finished(&block));
            assert!(output[..block_start].iter().all(|&byte| byte == 7));
            assert!(output[block_start..block_start + data.len()] == data);
            assert!(output[block_start + data.len()..]
                .iter()
                .all(|&byte| byte == 0));

            if split < data.len() {
                // The block holds more than the page declares.
                output.truncate(block_start);
                let mut stream = Lz4Stream::default();
                stream.decode_append_at(&block, &mut output, block_start, split)?;
                let missing = data.len() - split - 1;
                let result = stream.decode_rest_at(&block, &mut output, block_start, missing);
                assert!(result.is_err() || !stream.is_finished(&block));
            }
        }
        Ok(())
    }

    #[test]
    fn survives_random_corruption() {
        // Checks that corrupt input neither panics nor writes past the buffer, which the bytes after
        // the output reveal; AddressSanitizer checks the reads when the test runs with it.
        for seed in 0..2_000u64 {
            let mut rnd = StdRng::seed_from_u64(seed);
            let size = rnd.random_range(1..20_000);
            let data = random_data(&mut rnd, size);
            let mut block = compress(&data);
            for _ in 0..rnd.random_range(1..8) {
                let at = rnd.random_range(0..block.len());
                block[at] = if rnd.random() { 255 } else { rnd.random() };
            }
            block.truncate(rnd.random_range(1..=block.len()));
            let tas = TestAllocatorState::new();
            let mut output = AcVec::new_in(tas.allocator());
            let mut stream = Lz4Stream::default();
            let mut left = size;
            while left > 0 {
                let count = rnd.random_range(1..=left);
                if stream.decode_append(&block, &mut output, count).is_err() {
                    break;
                }
                left -= count;
            }
        }
    }
}
