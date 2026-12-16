use crate::parquet::error::{fmt_err, ParquetResult};
use parquet2::encoding::uleb128;
use parquet2::read::levels::get_bit_width;

/// A cursor over Parquet hybrid levels. Expose equal levels as a span so callers
/// can stop partway through a run without unpacking or buffering a whole row.
pub(crate) struct LevelRuns<'a> {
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
    pub(crate) len: usize,
}

impl<'a> LevelRuns<'a> {
    pub(crate) fn new(input: &'a [u8], max: i16, count: usize) -> ParquetResult<Self> {
        if max <= 0 || count > i32::MAX as usize {
            return Err(fmt_err!(Layout, "invalid array level metadata"));
        }
        Ok(Self {
            input,
            remaining: count,
            max: max as u32,
            width: get_bit_width(max) as usize,
            packed: &[],
            bit: 0,
            packed_left: 0,
            level: 0,
            len: 0,
        })
    }

    /// V1 headers count values, so the reader must count row starts before
    /// selecting pages. For a 1D LIST the packed stream is already a bitmap.
    pub(crate) fn count_rows(input: &[u8], max: i16, count: usize) -> ParquetResult<usize> {
        let mut reps = LevelRuns::new(input, max, count)?;
        let mut rows = 0;
        while reps.remaining != 0 {
            reps.load_block()?;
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
                while reps.packed_left > 0 {
                    reps.unpack()?;
                    if reps.level == 0 {
                        rows += reps.len;
                    }
                }
            }
            reps.len = 0;
            reps.packed_left = 0;
        }
        Ok(rows)
    }

    // Each two-bit level of 00 starts a row. Check for 11 (invalid
    // for rank two) only inside the logical block, excluding padding.
    fn count_packed_pairs(&self) -> ParquetResult<usize> {
        let mut rows = 0;
        for offset in (0..self.packed_left).step_by(32) {
            let word = self.word_at(2 * offset);
            let len = (self.packed_left - offset).min(32);
            let lanes = 0x5555_5555_5555_5555u64 >> (64 - 2 * len);
            if self.max == 2 && word & (word >> 1) & lanes != 0 {
                return Err(fmt_err!(Layout, "array level exceeds maximum"));
            }
            rows += (!(word | (word >> 1)) & lanes).count_ones() as usize;
        }
        Ok(rows)
    }

    /// Count physical DOUBLEs under the skipped levels. A partial definition
    /// run stays in the cursor for the next selected row.
    #[inline]
    pub(crate) fn count_present(&mut self, mut count: usize, max_def: u32) -> ParquetResult<usize> {
        let mut present = 0;
        while count > 0 {
            if self.len == 0 {
                if self.packed_left == 0 {
                    self.load_block()?;
                }
                if self.packed_left != 0 {
                    if max_def == self.max && matches!(max_def, 3..=5) {
                        let (len, matches) = self.present_mask(count)?;
                        present += matches.count_ones() as usize;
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

    // One bit per present value. Each mask uses the low bit of a lane
    // and excludes both padding and levels beyond the requested prefix.
    #[inline]
    fn present_mask(&self, count: usize) -> ParquetResult<(usize, u64)> {
        let shift = self.bit % 8;
        let bits = self.word_at(self.bit) >> shift;
        let limit = count.min(self.packed_left);
        if self.max == 3 {
            let len = limit.min((64 - shift) / 2);
            let lanes = 0x5555_5555_5555_5555u64 >> (64 - 2 * len);
            return Ok((len, bits & (bits >> 1) & lanes));
        }
        // Three-bit maxima 4 and 5 are 100 and 101. In both cases the
        // high bit distinguishes candidates and 110 and 111 are invalid.
        let len = limit.min((64 - shift) / 3);
        let lanes = 0x1249_2492_4924_9249u64 >> (63 - 3 * len);
        let high = (bits >> 2) & lanes;
        let invalid = if self.max == 4 {
            bits | (bits >> 1)
        } else {
            bits >> 1
        };
        if high & invalid != 0 {
            return Err(fmt_err!(Layout, "array level exceeds maximum"));
        }
        Ok((len, if self.max == 4 { high } else { high & bits }))
    }

    pub(crate) fn remaining(&self) -> usize {
        self.remaining + self.packed_left + self.len
    }

    #[inline(always)]
    pub(crate) fn take_row_len(&mut self) -> ParquetResult<usize> {
        if let Some(len) = self.take_packed_row()? {
            return Ok(len);
        }
        self.start_row()?;
        Ok(1 + self.take_continuations()?)
    }

    /// Find the next selected row in a 1D bitmap. Each zero starts a row.
    /// Leave the cursor untouched if the selection crosses a block boundary.
    #[inline]
    pub(crate) fn try_skip_packed_rows(&mut self, n: usize) -> Option<usize> {
        if self.width != 1 {
            return None;
        }
        // A previous peek may already have unpacked one or more row starts.
        if self.len > 0 && self.level != 0 {
            return None;
        }
        if n < self.len {
            self.len -= n;
            return Some(n);
        }
        if self.packed_left == 0 {
            return None;
        }
        let mut left = n - self.len;
        let mut offset = 0;
        loop {
            let bit = self.bit + offset;
            let shift = bit % 8;
            let mut starts = !self.word_at(bit) >> shift;
            if offset == 0 && self.len == 0 && starts & 1 == 0 {
                return None;
            }
            while left != 0 && starts != 0 {
                starts &= starts - 1;
                left -= 1;
            }
            if starts != 0 {
                offset += starts.trailing_zeros() as usize;
                if offset >= self.packed_left {
                    return None;
                }
                self.bit += offset;
                self.packed_left -= offset;
                let count = self.len + offset;
                self.len = 0;
                return Some(count);
            }
            offset += 64 - shift;
            if offset >= self.packed_left {
                return None;
            }
        }
    }

    #[inline(always)]
    pub(crate) fn start_row(&mut self) -> ParquetResult<()> {
        if self.required()? != 0 {
            return Err(fmt_err!(Layout, "expected array row start"));
        }
        self.len -= 1;
        Ok(())
    }

    #[inline]
    pub(crate) fn take_continuations(&mut self) -> ParquetResult<usize> {
        let mut count = 0;
        while let Some(1..) = self.peek()? {
            count += self.len;
            self.len = 0;
        }
        Ok(count)
    }

    #[inline]
    pub(crate) fn skip_row(&mut self) -> ParquetResult<usize> {
        if self.width != 2 {
            return self.take_row_len();
        }
        self.start_row()?;
        let mut count = 1;
        if self.len == 0 && self.packed_left != 0 {
            count += self.take_packed_continuations()?;
            if self.packed_left != 0 {
                return Ok(count);
            }
        }
        Ok(count + self.take_continuations()?)
    }

    /// Skipping a row needs only the next zero, regardless of nesting depth.
    /// Collapse each two-bit repetition level into its low bit. For rank two
    /// XOR also stops at the illegal level 3, which we must reject.
    #[inline]
    fn take_packed_continuations(&mut self) -> ParquetResult<usize> {
        let start = self.packed_left;
        loop {
            let shift = self.bit % 8;
            let bits = self.word_at(self.bit) >> shift;
            let present = if self.max == 2 {
                bits ^ (bits >> 1)
            } else {
                bits | (bits >> 1)
            };
            let stop = (!present & 0x5555_5555_5555_5555).trailing_zeros() as usize / 2;
            let available = self.packed_left.min((64 - shift) / 2);
            let len = stop.min(available);
            self.bit += 2 * len;
            self.packed_left -= len;
            if stop < available {
                if bits >> (stop * 2) & 1 != 0 {
                    return Err(fmt_err!(Layout, "array level exceeds maximum"));
                }
                break;
            }
            if self.packed_left == 0 {
                break;
            }
        }
        Ok(start - self.packed_left)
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
    pub(crate) fn required(&mut self) -> ParquetResult<u32> {
        self.peek()?
            .ok_or_else(|| fmt_err!(Layout, "array levels exhausted"))
    }

    #[inline(always)]
    pub(crate) fn peek(&mut self) -> ParquetResult<Option<u32>> {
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

    #[inline(never)]
    fn load_block(&mut self) -> ParquetResult<()> {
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
        let limit = if header & 1 == 0 {
            self.remaining
        } else {
            self.remaining.div_ceil(8)
        };
        if count == 0 || count > limit {
            return Err(fmt_err!(Layout, "invalid array level run length"));
        }
        if header & 1 == 0 {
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
        let lanes = (u64::MAX >> (64 % WIDTH)) / mask;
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
mod tests {
    use super::*;
    use crate::parquet_write::array::LevelsIterator;
    use parquet2::encoding::hybrid_rle::encode_u32;

    #[test]
    fn array_legacy_unpadded_level_boundaries() {
        for width in 1..=6 {
            let max = (1 << width) - 1;
            for n in 1usize..=16 {
                // All levels are max. The old writer stopped at the last byte
                // containing a level, even when the header declared two groups.
                let mut bytes = vec![0xff; 1 + (n * width).div_ceil(8)];
                bytes[0] = (n.div_ceil(8) * 2 + 1) as u8;
                let runs = LevelRuns::new(&bytes, max, n).unwrap();
                let levels = runs.collect::<ParquetResult<Vec<_>>>().unwrap();
                assert_eq!(levels, vec![max as u32; n]);

                bytes.pop();
                let err = LevelRuns::count_rows(&bytes, max, n).unwrap_err();
                assert_eq!(err.to_string(), "truncated array level run");
            }
        }
    }

    #[test]
    fn array_skip_rows_across_blocks() {
        // Cross a packed group, an RLE block, repeated row starts, and a
        // final partial group. Then read the unskipped row via the iterator.
        let rep = [3, 0x88, 0xaa, 16, 2, 4, 0, 3, 0x26, 0];
        let def = [42, 4];
        let mut levels = LevelsIterator::try_new(21, 2, 4, &rep, &def).unwrap();
        assert_eq!(levels.skip_rows(3, 4).unwrap(), 17);
        let last = levels.next_levels().unwrap().unwrap();
        assert_eq!(last.rep_levels, [0, 2, 1, 2]);
        assert_eq!(last.def_levels, [4; 4]);
        assert!(levels.next_levels().is_none());

        let mut levels = LevelsIterator::try_new(4, 4, 6, &[2, 0, 4, 4, 2, 0], &[8, 6]).unwrap();
        assert_eq!(levels.skip_rows(1, 6).unwrap(), 3);
        assert_eq!(levels.next_levels().unwrap().unwrap().rep_levels, [0]);

        let mut levels = LevelsIterator::try_new(4, 2, 4, &[2, 0, 4, 2, 2, 0], &[8, 4]).unwrap();
        assert_eq!(levels.skip_rows(1, 4).unwrap(), 3);
        assert_eq!(levels.next_levels().unwrap().unwrap().rep_levels, [0]);

        // The last packed word ends exactly on the second skipped row.
        let mut rep = vec![17, 0xfe, 0xff, 0xff, 0xff, 0xfe, 0xff, 0xff, 0xff];
        rep.extend([2, 0]);
        let mut levels = LevelsIterator::try_new(65, 1, 3, &rep, &[0x82, 1, 3]).unwrap();
        assert_eq!(levels.skip_rows(1, 3).unwrap(), 32);
        assert_eq!(levels.skip_rows(1, 3).unwrap(), 32);
        assert_eq!(levels.next_levels().unwrap().unwrap().rep_levels, [0]);

        let mut runs = LevelRuns::new(&rep, 1, 65).unwrap();
        runs.load_block().unwrap();
        assert_eq!(runs.try_skip_packed_rows(2), None);
        assert_eq!(runs.remaining(), 65);
    }

    #[test]
    fn array_skip_validates_first_level() {
        let mut runs = LevelRuns::new(&[3, 0x01], 1, 8).unwrap();
        runs.load_block().unwrap();
        assert_eq!(runs.try_skip_packed_rows(2), None);
        assert_eq!(runs.peek().unwrap(), Some(1));
        assert_eq!(runs.try_skip_packed_rows(2), None);
        assert_eq!(
            runs.skip_row().unwrap_err().to_string(),
            "expected array row start"
        );

        // A caller can count a level other than the maximum.
        let mut defs = LevelRuns::new(&[3, 0b11_10_10_00, 0b01_11_00_10], 3, 8).unwrap();
        assert_eq!(defs.count_present(8, 2).unwrap(), 3);
    }

    #[test]
    fn array_skip_packed_nesting_in_one_word() {
        // A single scan skips changes in nesting depth, stops at the next
        // row and ignores unused levels and any following block header.
        for max in [2, 3] {
            for start in 0..4 {
                for n in 0..=32 - start {
                    let mut levels = vec![0; start];
                    levels.extend((0..n).map(|i| (1 + i % max) as u32));
                    levels.extend([0, 1, 2]);
                    let mut input = Vec::new();
                    encode_u32(&mut input, levels.iter().copied(), levels.len(), 2).unwrap();
                    let mut runs = LevelRuns::new(&input, max as i16, levels.len()).unwrap();
                    runs.load_block().unwrap();
                    // Start partway through the block at each possible bit offset.
                    runs.bit = start * 2;
                    runs.packed_left -= start;
                    let count = runs.take_packed_continuations().unwrap();
                    assert_eq!(count, n);
                    assert_eq!(runs.remaining(), 3);
                    assert_eq!(runs.next().unwrap().unwrap(), 0);
                }
            }
        }
        let mut runs = LevelRuns::new(&[3, 0x99, 0xff], 2, 4).unwrap();
        runs.load_block().unwrap();
        assert_eq!(runs.take_packed_continuations().unwrap(), 4);
        assert!(runs.next().is_none());

        // The illegal level 3 matters only when the scan actually reaches it.
        let mut runs = LevelRuns::new(&[3, 0xc9, 0], 2, 4).unwrap();
        runs.load_block().unwrap();
        assert_eq!(runs.take_packed_continuations().unwrap(), 2);
        runs.start_row().unwrap();
        let err = runs.take_packed_continuations().unwrap_err();
        assert_eq!(err.to_string(), "array level exceeds maximum");
    }

    #[test]
    fn array_count_definitions_across_words() {
        for max in [3u32, 4, 5, 6, 8] {
            let levels: Vec<_> = (0..100)
                .map(|i| if i % 3 == 0 { max } else { i % max })
                .collect();
            let mut input = Vec::new();
            encode_u32(
                &mut input,
                levels.iter().copied(),
                levels.len(),
                get_bit_width(max as i16),
            )
            .unwrap();
            for start in 0..8 {
                for end in start..=levels.len() {
                    let mut defs = LevelRuns::new(&input, max as i16, levels.len()).unwrap();
                    for &expected in &levels[..start] {
                        assert_eq!(defs.next().unwrap().unwrap(), expected);
                    }
                    let expected = levels[start..end].iter().filter(|&&d| d == max).count();
                    assert_eq!(defs.count_present(end - start, max).unwrap(), expected);
                    assert_eq!(defs.remaining(), levels.len() - end);
                    assert_eq!(defs.peek().unwrap(), levels.get(end).copied());
                }
            }
        }
        // Stop before a bad definition at the end of the packed group.
        for max in [4, 5] {
            for bad in max + 1..8 {
                let mut input = Vec::new();
                let levels = [0, max, max, 1, max, 2, max, bad];
                encode_u32(&mut input, levels.into_iter(), 8, 3).unwrap();
                let mut defs = LevelRuns::new(&input, max as i16, 8).unwrap();
                assert_eq!(defs.count_present(7, max).unwrap(), 4);
                assert_eq!(
                    defs.count_present(1, max).unwrap_err().to_string(),
                    "array level exceeds maximum"
                );
            }
        }
    }

    #[test]
    fn array_skip_multiple_rows_per_word() {
        let levels: Vec<_> = (0..137).map(|i| u32::from(i % 4 != 0)).collect();
        let mut input = Vec::new();
        encode_u32(&mut input, levels.iter().copied(), levels.len(), 1).unwrap();
        for n in [2, 3, 7, 15, 16, 17, 33, 35, 36] {
            let mut runs = LevelRuns::new(&input, 1, levels.len()).unwrap();
            runs.load_block().unwrap();
            let skipped = runs.try_skip_packed_rows(n);
            if n < 35 {
                assert_eq!(skipped, Some(4 * n));
                assert_eq!(runs.remaining(), levels.len() - 4 * n);
            } else {
                assert_eq!(skipped, None);
                assert_eq!(runs.remaining(), levels.len());
            }
            assert_eq!(runs.next().unwrap().unwrap(), 0);
        }
    }

    #[test]
    fn array_skip_long_packed_rows_after_peek() {
        for size in [1, 2, 20, 63, 64, 65, 128, 129] {
            let levels: Vec<_> = (0..size * 8).map(|i| u32::from(i % size != 0)).collect();
            let mut input = Vec::new();
            encode_u32(&mut input, levels.iter().copied(), levels.len(), 1).unwrap();
            let mut runs = LevelRuns::new(&input, 1, levels.len()).unwrap();
            assert_eq!(runs.peek().unwrap(), Some(0));
            assert_eq!(runs.try_skip_packed_rows(3), Some(3 * size));
            assert_eq!(runs.remaining(), 5 * size);
            assert_eq!(runs.take_row_len().unwrap(), size);
            assert_eq!(runs.try_skip_packed_rows(3), Some(3 * size));
            assert_eq!(runs.take_row_len().unwrap(), size);
            assert!(runs.next().is_none());
        }
    }

    #[test]
    fn array_count_two_bit_rows_skips_padding() {
        for max in [2, 3] {
            for n in [1, 7, 8, 9, 31, 32, 33, 63, 64, 65, 1031] {
                let levels: Vec<_> = (0..n).map(|i| (i % (max + 1)) as u32).collect();
                let mut bytes = vec![];
                encode_u32(&mut bytes, levels.iter().copied(), n, 2).unwrap();
                // Simulate non-zero padding, including values above the rank.
                if n % 4 != 0 {
                    let last = bytes.len() - n.div_ceil(8) * 2 + n / 4;
                    bytes[last] |= 0xff << (2 * (n % 4));
                }
                let mut runs = LevelRuns::new(&bytes, max as i16, n).unwrap();
                runs.load_block().unwrap();
                let expected = levels.iter().filter(|&&r| r == 0).count();
                assert_eq!(runs.count_packed_pairs().unwrap(), expected);
            }
        }
        let err = LevelRuns::count_rows(&[3, 0x30, 0], 2, 3).unwrap_err();
        assert_eq!(err.to_string(), "array level exceeds maximum");
    }
}
