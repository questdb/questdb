use crate::parquet::error::{fmt_err, ParquetResult};
use parquet2::encoding::uleb128;
use parquet2::read::levels::get_bit_width;

// Tests use the row-at-a-time iterator as an independent reading of the levels.
#[cfg(test)]
mod iterator;
#[cfg(test)]
pub use iterator::LevelsIterator;

pub(super) struct ArrayLevels<'a> {
    pub(super) reps: LevelRuns<'a>,
    pub(super) defs: LevelRuns<'a>,
}

impl<'a> ArrayLevels<'a> {
    pub(super) fn try_new(
        num_values: usize,
        max_rep: i16,
        max_def: i16,
        reps: &'a [u8],
        defs: &'a [u8],
    ) -> ParquetResult<Self> {
        Ok(Self {
            reps: LevelRuns::new(reps, max_rep, num_values)?,
            defs: LevelRuns::new(defs, max_def, num_values)?,
        })
    }

    pub(super) fn dims(&self) -> usize {
        self.reps.max as usize
    }

    pub(super) fn max_def(&self) -> u32 {
        self.defs.max
    }

    pub(super) fn skip_rows(&mut self, rows: usize) -> ParquetResult<usize> {
        let count = self.reps.skip_rows(rows)?;
        self.defs.count_present(count, self.defs.max)
    }
}

// Only the low bit of each level matters. Callers mask off incomplete
// levels, padding and anything beyond the requested prefix.
struct LevelMasks {
    starts: u64,
    present: u64,
    invalid: u64,
}

/// A cursor over Parquet hybrid levels. Expose equal levels as a span so callers
/// can stop partway through a run without unpacking or buffering a whole row.
pub(super) struct LevelRuns<'a> {
    input: &'a [u8],
    // Values in blocks we have not read yet. The active block contributes
    // packed_left unread levels and len copies of the current level.
    remaining: usize,
    max: u32,
    width: usize,
    packed: &'a [u8],
    bit: usize,
    packed_left: usize,
    level: u32,
    len: usize,
}

impl<'a> LevelRuns<'a> {
    fn new(input: &'a [u8], max: i16, count: usize) -> ParquetResult<Self> {
        if max <= 0 || count > i32::MAX as usize {
            return Err(fmt_err!(Layout, "invalid array level metadata"));
        }
        let width = get_bit_width(max) as usize;
        Ok(Self {
            input,
            remaining: count,
            max: max as u32,
            width,
            packed: &[],
            bit: 0,
            packed_left: 0,
            level: 0,
            len: 0,
        })
    }

    /// V1 headers count values, so the reader must count row starts before
    /// selecting pages. For a 1D LIST the packed stream is already a bitmap.
    pub(super) fn count_rows(input: &[u8], max: i16, count: usize) -> ParquetResult<usize> {
        let mut reps = LevelRuns::new(input, max, count)?;
        let mut rows = 0;
        while reps.remaining != 0 {
            reps.load_next_block()?;
            if reps.len > 0 {
                if reps.level == 0 {
                    rows += reps.len;
                }
            } else if reps.width == 1 {
                let whole = reps.packed_left / 8;
                let tail = reps.packed_left % 8;
                rows += reps.packed[..whole]
                    .iter()
                    .map(|b| b.count_zeros() as usize)
                    .sum::<usize>();
                if tail != 0 {
                    rows += ((!reps.packed[whole]) & ((1 << tail) - 1)).count_ones() as usize;
                }
            } else if reps.width == 2 {
                rows += reps.count_packed_pairs()?;
            } else {
                rows += reps.count_packed(reps.packed_left, false)?;
            }
            reps.len = 0;
            reps.packed_left = 0;
        }
        Ok(rows)
    }

    // Two-bit levels fill a word exactly. Combine the invalid bits across
    // complete words so the row-count pass can scan them independently.
    #[inline]
    fn count_packed_pairs(&self) -> ParquetResult<usize> {
        let lanes = Self::lane_bits(2);
        let whole = self.packed_left / 32;
        let mut rows = 0;
        let mut invalid = 0;
        for chunk in self.packed[..whole * 8].as_chunks::<8>().0 {
            let masks = self.level_masks(u64::from_le_bytes(*chunk), 2);
            rows += (masks.starts & lanes).count_ones() as usize;
            invalid |= masks.invalid;
        }
        if invalid & lanes != 0 {
            return Err(fmt_err!(Layout, "array level exceeds maximum"));
        }
        let tail = self.packed_left % 32;
        if tail != 0 {
            let (_, starts) = self.packed_mask(64 * whole, tail, 2, false)?;
            rows += starts.count_ones() as usize;
        }
        Ok(rows)
    }

    #[inline]
    fn lane_bits(width: usize) -> u64 {
        // One low bit per complete level. Level maxima are positive i16s.
        const LANES: [u64; 16] = {
            let mut lanes = [0; 16];
            let mut w = 1;
            while w < lanes.len() {
                lanes[w] = (u64::MAX >> (64 % w)) / ((1 << w) - 1);
                w += 1;
            }
            lanes
        };
        LANES[width]
    }

    // Align the bit planes directly for two- and three-bit levels.
    #[inline]
    fn level_masks(&self, bits: u64, width: usize) -> LevelMasks {
        if width == 2 {
            let high = bits >> 1;
            let both = bits & high;
            return LevelMasks {
                starts: !(bits | high),
                present: if self.max == 2 { high } else { both },
                invalid: if self.max == 2 { both } else { 0 },
            };
        }
        if width == 3 {
            let middle = bits >> 1;
            let high = bits >> 2;
            let (present, invalid) = match self.max {
                4 => (high, high & (middle | bits)),
                5 => (high & bits, high & middle),
                6 => (high & middle, high & middle & bits),
                _ => (high & middle & bits, 0),
            };
            return LevelMasks { starts: !(bits | middle | high), present, invalid };
        }
        // For wider levels the high bit guards each lane against a
        // borrow from the neighboring lane during subtraction.
        let ones = Self::lane_bits(width);
        let shift = width - 1;
        let high = ones << shift;
        let low = bits & (high - ones);
        // The maximum has its high bit set. For levels with that bit set,
        // diff retains it iff the level is <= max. Only equality clears
        // it when we subtract one more from every lane.
        let diff = ones * self.max as u64 - low;
        LevelMasks {
            starts: ((high - low) & !bits) >> shift,
            present: (bits & diff & !(diff - ones)) >> shift,
            invalid: (bits & !diff) >> shift,
        }
    }

    // Dispatch once per block so the common two- and three-bit scans
    // use constant strides even when a selection skips thousands of levels.
    #[inline]
    fn count_packed(&self, len: usize, is_definition: bool) -> ParquetResult<usize> {
        match self.width {
            2 => self.count_matches(len, is_definition, 2),
            3 => self.count_matches(len, is_definition, 3),
            width => self.count_matches(len, is_definition, width),
        }
    }

    #[inline(always)]
    fn count_matches(&self, len: usize, is_definition: bool, width: usize) -> ParquetResult<usize> {
        // V1 row counting always starts at the beginning of a block.
        debug_assert!(is_definition || self.bit == 0);
        let start = if is_definition { self.bit } else { 0 };
        let mut total = 0;
        let mut offset = 0;
        while offset < len {
            let bit = start + offset * width;
            let (n, mask) = self.packed_mask(bit, len - offset, width, is_definition)?;
            total += mask.count_ones() as usize;
            offset += n;
        }
        Ok(total)
    }

    #[inline(always)]
    fn packed_mask(
        &self,
        bit: usize,
        limit: usize,
        width: usize,
        is_definition: bool,
    ) -> ParquetResult<(usize, u64)> {
        let shift = bit % 8;
        let bits = self.word_at(bit) >> shift;
        let len = limit.min((64 - shift) / width);
        let lanes = Self::lane_bits(width) & (u64::MAX >> (64 - len * width));
        let masks = self.level_masks(bits, width);
        if masks.invalid & lanes != 0 {
            return Err(fmt_err!(Layout, "array level exceeds maximum"));
        }
        let matches = if is_definition {
            masks.present
        } else {
            masks.starts
        };
        Ok((len, matches & lanes))
    }

    /// Count physical DOUBLEs under the skipped levels. A partial definition
    /// run stays in the cursor for the next selected row.
    #[inline]
    fn count_present(&mut self, mut count: usize, max_def: u32) -> ParquetResult<usize> {
        let mut present = 0;
        while count > 0 {
            if self.len == 0 {
                if self.packed_left == 0 {
                    self.load_block()?;
                }
                if self.packed_left != 0 {
                    if max_def == self.max && max_def >= 2 {
                        let len = count.min(self.packed_left);
                        present += self.count_packed(len, true)?;
                        self.bit += len * self.width;
                        self.packed_left -= len;
                        count -= len;
                        continue;
                    }
                    self.unpack()?;
                }
            }
            let len = self.len.min(count);
            if self.level == max_def {
                present += len;
            }
            self.len -= len;
            count -= len;
        }
        Ok(present)
    }

    #[inline(always)]
    pub(super) fn take_definitions(&mut self, limit: usize) -> ParquetResult<(u32, usize)> {
        let level = self.required()?;
        let len = self.len.min(limit);
        self.len -= len;
        Ok((level, len))
    }

    // A row that starts with empty lists may still contain elements. Merge
    // the leading markers into one span, leaving the first leaf unread.
    pub(super) fn take_list_markers(
        &mut self,
        mut deepest: u32,
        mut len: usize,
        count: usize,
    ) -> ParquetResult<(u32, usize)> {
        while len < count {
            let level = self.required()?;
            if level + 1 >= self.max {
                break;
            }
            deepest = deepest.max(level);
            let take = self.len.min(count - len);
            len += take;
            self.len -= take;
        }
        Ok((deepest, len))
    }

    // A partial group followed by another run is typical of sparse
    // nulls. Keep copying spans unless we can batch a group or finish the row.
    #[inline]
    pub(super) fn has_packed_definitions(&self, count: usize) -> bool {
        count > 0 && self.packed_left >= count.min(8) && self.len == 0 && self.max >= 2
    }

    // Consume up to a word of packed definitions after the first span.
    #[inline]
    pub(super) fn take_packed_definitions(
        &mut self,
        limit: usize,
    ) -> ParquetResult<Option<(usize, u64, usize)>> {
        if !self.has_packed_definitions(limit) {
            return Ok(None);
        }
        let (len, mask) = self.present_mask(limit)?;
        self.bit += len * self.width;
        self.packed_left -= len;
        Ok(Some((len, mask, self.width)))
    }

    // One bit per present value. Each mask uses the low bit of a lane
    // and excludes both padding and levels beyond the requested prefix.
    #[inline]
    fn present_mask(&self, count: usize) -> ParquetResult<(usize, u64)> {
        let limit = count.min(self.packed_left);
        match self.width {
            2 => self.packed_mask(self.bit, limit, 2, true),
            3 => self.packed_mask(self.bit, limit, 3, true),
            width => self.packed_mask(self.bit, limit, width, true),
        }
    }

    pub(super) fn remaining(&self) -> usize {
        self.remaining + self.packed_left + self.len
    }

    #[inline(always)]
    pub(super) fn take_row_len(&mut self) -> ParquetResult<usize> {
        if let Some(len) = self.take_packed_row()? {
            return Ok(len);
        }
        self.start_row()?;
        Ok(1 + self.take_continuations()?)
    }

    #[inline]
    fn skip_rows(&mut self, n: usize) -> ParquetResult<usize> {
        if n > 1 {
            if self.len == 0 && self.packed_left == 0 && self.remaining > 0 {
                self.load_block()?;
            }
            // Avoid searching a packed block twice when a skip crosses
            // from packed levels into another run.
            if self.remaining == 0 {
                if let Some(count) = self.try_skip_packed_rows(n) {
                    return Ok(count);
                }
            }
        }
        if n == 0 {
            return Ok(0);
        }
        if n == 1 && self.width == 1 {
            return self.take_row_len();
        }
        self.skip_across_blocks(n)
    }

    // Only the first skipped level must start a row. Thereafter consume
    // complete RLE spans and packed words until the next selected start.
    fn skip_across_blocks(&mut self, n: usize) -> ParquetResult<usize> {
        let before = self.remaining();
        self.start_row()?;
        let mut left = n - 1;
        loop {
            if self.len != 0 {
                if self.level == 0 {
                    if left < self.len {
                        self.len -= left;
                        break;
                    }
                    left -= self.len;
                }
                self.len = 0;
            } else if self.packed_left != 0 {
                self.take_packed_continuations(&mut left)?;
                if self.packed_left != 0 {
                    break;
                }
            } else if self.remaining != 0 {
                self.load_block()?;
            } else if left == 0 {
                break;
            } else {
                return Err(fmt_err!(Layout, "array levels exhausted"));
            }
        }
        Ok(before - self.remaining())
    }

    /// Find the selected row in the current block. On a block boundary or
    /// invalid level leave the cursor untouched for the checked row loop.
    #[inline]
    fn try_skip_packed_rows(&mut self, n: usize) -> Option<usize> {
        if self.len > 0 && self.level != 0 {
            return None;
        }
        if n < self.len {
            self.len -= n;
            return Some(n);
        }
        let mut left = n - self.len;
        // Keep the 1D bitmap scan inline for short gaps between selected rows.
        let offset = if self.width == 1 {
            self.scan_starts(&mut left, self.len == 0, 1)
        } else {
            self.packed_row_offset(&mut left, self.len == 0)
        }?;
        if offset == self.packed_left {
            return None;
        }
        self.bit += offset * self.width;
        self.packed_left -= offset;
        let count = self.len + offset;
        self.len = 0;
        Some(count)
    }

    #[inline(always)]
    pub(super) fn start_row(&mut self) -> ParquetResult<()> {
        if self.required()? != 0 {
            return Err(fmt_err!(Layout, "expected array row start"));
        }
        self.len -= 1;
        Ok(())
    }

    #[inline(always)]
    pub(super) fn take_continuation_run(&mut self) -> ParquetResult<Option<(u32, usize)>> {
        let Some(level @ 1..) = self.peek()? else {
            return Ok(None);
        };
        Ok(Some((level, std::mem::take(&mut self.len))))
    }

    #[inline]
    fn take_continuations(&mut self) -> ParquetResult<usize> {
        let mut count = 0;
        while let Some((_, len)) = self.take_continuation_run()? {
            count += len;
        }
        Ok(count)
    }

    #[inline]
    fn take_packed_continuations(&mut self, left: &mut usize) -> ParquetResult<usize> {
        let count = self
            .packed_row_offset(left, false)
            .ok_or_else(|| fmt_err!(Layout, "array level exceeds maximum"))?;
        self.bit += count * self.width;
        self.packed_left -= count;
        Ok(count)
    }

    // Return the offset of the next selected start, or the end of the
    // block and the number of row starts still to skip. An invalid level
    // matters only if it precedes the target.
    #[inline]
    fn packed_row_offset(&self, n: &mut usize, is_row_start: bool) -> Option<usize> {
        match self.width {
            1 => self.scan_starts(n, is_row_start, 1),
            2 => self.scan_starts(n, is_row_start, 2),
            3 => self.scan_starts(n, is_row_start, 3),
            width => self.scan_starts(n, is_row_start, width),
        }
    }

    #[inline(always)]
    fn scan_starts(&self, left: &mut usize, is_row_start: bool, width: usize) -> Option<usize> {
        let mut n = *left;
        let mut offset = 0;
        let ones = Self::lane_bits(width);
        while offset < self.packed_left {
            let bit = self.bit + offset * width;
            let shift = bit % 8;
            let bits = self.word_at(bit);
            let available = (self.packed_left - offset).min((64 - shift) / width);
            let (mut starts, invalid) = if width == 1 {
                ((!bits >> shift) & (u64::MAX >> (64 - available)), 0)
            } else {
                // Exclude the incomplete level at the end of the word.
                let masks = self.level_masks(bits >> shift, width);
                let lanes = ones & (u64::MAX >> (64 - available * width));
                (masks.starts & lanes, masks.invalid & lanes)
            };
            if is_row_start && offset == 0 && starts & 1 == 0 {
                return None;
            }
            while n != 0 && starts != 0 {
                starts &= starts - 1;
                n -= 1;
            }
            let stop = (starts | invalid).trailing_zeros() as usize / width;
            if stop < available {
                if invalid >> (stop * width) & 1 != 0 {
                    return None;
                }
                *left = 0;
                return Some(offset + stop);
            }
            offset += available;
        }
        *left = n;
        Some(offset)
    }

    /// One zero followed by ones describes a 1D row. When both row boundaries
    /// fit in the current word, consume the whole row with one bit scan.
    #[inline]
    fn take_packed_row(&mut self) -> ParquetResult<Option<usize>> {
        if self.len != 0 || self.width != 1 {
            return Ok(None);
        }
        if self.packed_left == 0 {
            if self.remaining == 0 {
                return Ok(None);
            }
            self.load_block()?;
            if self.packed_left == 0 {
                return Ok(None);
            }
        }
        let shift = self.bit % 8;
        let bits = self.word_at(self.bit) >> shift;
        let count = (bits | 1).trailing_ones() as usize;
        if bits & 1 == 0 && count < self.packed_left.min(64 - shift) {
            self.bit += count;
            self.packed_left -= count;
            return Ok(Some(count));
        }
        Ok(None)
    }

    #[inline(always)]
    fn required(&mut self) -> ParquetResult<u32> {
        self.peek()?
            .ok_or_else(|| fmt_err!(Layout, "array levels exhausted"))
    }

    #[inline(always)]
    fn peek(&mut self) -> ParquetResult<Option<u32>> {
        if self.len == 0 {
            if self.packed_left == 0 {
                if self.remaining == 0 {
                    return Ok(None);
                }
                self.load_block()?;
            }
            if self.packed_left != 0 {
                self.unpack()?;
            }
        }
        Ok(Some(self.level))
    }

    // Keep a single copy for the row decoder, where peek() has many
    // callers. The V1 counting pass reads every block in one tight loop.
    #[inline(never)]
    fn load_block(&mut self) -> ParquetResult<()> {
        self.load_next_block()
    }

    #[inline(always)]
    fn load_next_block(&mut self) -> ParquetResult<()> {
        // Short packed blocks alternating with RLE are common for nested
        // lists. Keep multi-byte headers, padding and errors out of this path.
        if let [header @ 2..=127, value, rest @ ..] = self.input {
            let count = (header >> 1) as usize;
            if header & 1 == 0 {
                if self.width <= 8 && u32::from(*value) <= self.max && count <= self.remaining {
                    self.level = u32::from(*value);
                    self.len = count;
                    self.input = rest;
                    self.remaining -= count;
                    return Ok(());
                }
            } else if count * 8 <= self.remaining {
                if let Some(next) = self.input.get(1 + count * self.width..) {
                    self.packed = &self.input[1..];
                    self.input = next;
                    self.packed_left = count * 8;
                    self.remaining -= self.packed_left;
                    self.bit = 0;
                    return Ok(());
                }
            }
        }
        self.load_block_slow()
    }

    // Inlining this fallback makes every short run pay for a large stack frame.
    #[inline(never)]
    fn load_block_slow(&mut self) -> ParquetResult<()> {
        let Some(&first) = self.input.first() else {
            return Err(fmt_err!(Layout, "missing array level run"));
        };
        let (header, bytes) = if first < 128 {
            (first as u64, 1)
        } else {
            uleb128::decode(self.input)?
        };
        self.input = &self.input[bytes..];
        let count = (header >> 1) as usize;
        if self.input.is_empty() {
            return Err(fmt_err!(Layout, "truncated array level run"));
        }
        if count == 0 {
            return Err(fmt_err!(Layout, "invalid array level run length"));
        }
        if header & 1 == 0 {
            if count > self.remaining {
                return Err(fmt_err!(Layout, "invalid array level run length"));
            }
            let (value, rest) = self
                .input
                .split_at_checked(self.width.div_ceil(8))
                .ok_or_else(|| fmt_err!(Layout, "truncated array level run"))?;
            self.input = rest;
            self.level = u32::from(value[0]) | (u32::from(value.get(1).copied().unwrap_or(0)) << 8);
            if self.level > self.max {
                return Err(fmt_err!(Layout, "array level exceeds maximum"));
            }
            self.len = count;
            self.remaining -= self.len;
            return Ok(());
        }
        // DuckDB 1.3 writes a full 256-level block even for the final
        // partial run. Accept the extra groups only for a complete block
        // at the end of the stream. Never count its padding as levels.
        const DUCKDB_GROUPS: usize = 256 / 8;
        if count > self.remaining.div_ceil(8)
            && (count != DUCKDB_GROUPS || self.input.len() != DUCKDB_GROUPS * self.width)
        {
            return Err(fmt_err!(Layout, "invalid array level run length"));
        }
        // Older QuestDB writers omitted whole padding bytes from the final
        // group. Require every logical level, including its last partial byte.
        // Non-final blocks still need all eight levels per group.
        let levels = (count * 8).min(self.remaining);
        let bytes = (levels * self.width).div_ceil(8);
        // Word loads can span runs. packed_left fences off the next header.
        self.packed = self.input;
        self.input = self
            .input
            .get(bytes..)
            .ok_or_else(|| fmt_err!(Layout, "truncated array level run"))?;
        self.packed_left = levels;
        self.remaining -= levels;
        self.bit = 0;
        Ok(())
    }

    #[inline(always)]
    fn unpack(&mut self) -> ParquetResult<()> {
        let (level, len) = match self.width {
            1 => self.packed_span::<1>(),
            2 => self.packed_span::<2>(),
            3 => self.packed_span::<3>(),
            _ => (self.packed_level(), 1),
        };
        if level > self.max {
            return Err(fmt_err!(Layout, "array level exceeds maximum"));
        }
        self.level = level;
        self.len = len;
        self.bit += len * self.width;
        self.packed_left -= len;
        Ok(())
    }

    #[inline]
    fn packed_span<const WIDTH: usize>(&self) -> (u32, usize) {
        let word = self.word_at(self.bit);
        let shift = self.bit % 8;
        let word = word >> shift;
        let mask = (1 << WIDTH) - 1;
        let level = word & mask;
        // XOR with the first level repeated in every lane. The first differing
        // bit ends the span. Only count complete levels in this word and page.
        let lanes = Self::lane_bits(WIDTH);
        let diff = word ^ (level * lanes);
        let bits = (diff.trailing_zeros() as usize).min(64 - shift);
        (level as u32, (bits / WIDTH).min(self.packed_left))
    }

    #[inline]
    fn word_at(&self, bit: usize) -> u64 {
        let bytes = &self.packed[bit / 8..];
        if let Some(chunk) = bytes.first_chunk::<8>() {
            u64::from_le_bytes(*chunk)
        } else {
            let mut tail = [0; 8];
            tail[..bytes.len()].copy_from_slice(bytes);
            u64::from_le_bytes(tail)
        }
    }

    #[inline]
    fn packed_level(&self) -> u32 {
        // A positive i16 maximum needs at most 15 bits, spanning at most three bytes.
        let bytes = &self.packed[self.bit / 8..];
        let word = u32::from(bytes[0])
            | (u32::from(bytes.get(1).copied().unwrap_or(0)) << 8)
            | (u32::from(bytes.get(2).copied().unwrap_or(0)) << 16);
        (word >> (self.bit % 8)) & ((1 << self.width) - 1)
    }
}

impl Iterator for LevelRuns<'_> {
    type Item = ParquetResult<u32>;

    fn next(&mut self) -> Option<Self::Item> {
        self.peek().transpose().map(|value| {
            let level = value?;
            self.len -= 1;
            Ok(level)
        })
    }
}

#[cfg(test)]
mod tests;
