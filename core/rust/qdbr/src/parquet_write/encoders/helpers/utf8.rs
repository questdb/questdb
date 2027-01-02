use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};

struct NarrowAsciiUtf16Task<'a> {
    src: &'a [u8],
    dst: *mut u8,
    char_count: usize,
}

impl SimdTask for NarrowAsciiUtf16Task<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, _: S) -> usize {
        use std::simd::cmp::SimdPartialEq;
        use std::simd::num::SimdUint;
        use std::simd::{u16x16, u16x32, u8x16, u8x32, u8x64, ToBytes};

        let src = self.src.as_ptr();
        let dst = self.dst;
        let char_count = self.char_count;
        let mask32 = u16x32::splat(0xFF80);
        let zero32 = u16x32::splat(0);
        let mut i = 0usize;

        while i + 32 <= char_count {
            // SAFETY: `2 * (i + 32) <= 2 * char_count <= self.src.len()`.
            let raw = unsafe { src.add(i * 2).cast::<[u8; 64]>().read_unaligned() };
            let units = u16x32::from_le_bytes(u8x64::from_array(raw));
            if (units & mask32).simd_ne(zero32).any() {
                break;
            }
            let narrowed: u8x32 = units.cast();
            // SAFETY: caller reserved at least `char_count` bytes at `dst`.
            unsafe { dst.add(i).cast::<u8x32>().write_unaligned(narrowed) };
            i += 32;
        }

        if i + 16 <= char_count {
            let mask16 = u16x16::splat(0xFF80);
            let zero16 = u16x16::splat(0);
            // SAFETY: `2 * (i + 16) <= 2 * char_count <= self.src.len()`.
            let raw = unsafe { src.add(i * 2).cast::<[u8; 32]>().read_unaligned() };
            let units = u16x16::from_le_bytes(u8x32::from_array(raw));
            if (units & mask16).simd_eq(zero16).all() {
                let narrowed: u8x16 = units.cast();
                // SAFETY: caller reserved at least `char_count` bytes at `dst`.
                unsafe { dst.add(i).cast::<u8x16>().write_unaligned(narrowed) };
                i += 16;
            }
        }

        while i < char_count {
            // SAFETY: `2 * i + 1 < 2 * char_count <= self.src.len()`.
            let lo = unsafe { *src.add(i * 2) };
            let hi = unsafe { *src.add(i * 2 + 1) };
            if (hi != 0) | (lo >= 0x80) {
                break;
            }
            // SAFETY: caller reserved at least `char_count` bytes at `dst`.
            unsafe { *dst.add(i) = lo };
            i += 1;
        }
        i
    }
}

/// Inline ASCII prefix narrowing for `< 32` UTF-16LE code units, avoiding `#[target_feature]`
/// dispatch and `vzeroupper` overhead on short and medium strings.
///
/// # Safety
/// `src` must be readable for `2 * char_count` bytes and `dst` writable for `char_count` bytes.
#[inline(always)]
unsafe fn narrow_ascii_utf16_short(src: *const u8, dst: *mut u8, char_count: usize) -> usize {
    debug_assert!(char_count < 32);
    let mut i = 0usize;
    if char_count >= 16 {
        // SAFETY: `2 * 16 <= 2 * char_count`.
        let raw = unsafe { src.cast::<[u8; 32]>().read_unaligned() };
        let mut out = [0u8; 16];
        let mut non_ascii = 0u8;
        for (slot, &[lo, hi]) in out.iter_mut().zip(raw.as_chunks::<2>().0) {
            non_ascii |= hi | (lo & 0x80);
            *slot = lo;
        }
        if non_ascii == 0 {
            // SAFETY: `16 <= char_count` and `dst` has room for `char_count` bytes.
            unsafe { dst.cast::<[u8; 16]>().write_unaligned(out) };
            i = 16;
        }
    }
    while i < char_count {
        // SAFETY: `2 * i + 1 < 2 * char_count`.
        let lo = unsafe { *src.add(i * 2) };
        let hi = unsafe { *src.add(i * 2 + 1) };
        if (hi != 0) | (lo >= 0x80) {
            break;
        }
        // SAFETY: `i < char_count`.
        unsafe { *dst.add(i) = lo };
        i += 1;
    }
    i
}

/// Decode little-endian UTF-16 bytes (`utf16_le.len()` must be even) and append the resulting
/// UTF-8 bytes to `dest`. Unpaired UTF-16 surrogates are replaced with U+FFFD
/// (`char::REPLACEMENT_CHARACTER`). Returns the number of UTF-8 bytes written.
///
/// Handles `< 32` UTF-16 code units inline and dispatches `>= 32` code units through
/// `crate::kernel::simd::dispatch`, falling back to `char::decode_utf16` from the first
/// non-ASCII code unit.
pub fn write_utf8_from_utf16_le_bytes(dest: &mut Vec<u8>, utf16_le: &[u8]) -> usize {
    write_utf8_from_utf16_le_bytes_inner(dest, utf16_le, None)
}

#[cfg(test)]
#[inline]
fn write_utf8_from_utf16_le_bytes_with_tier(
    dest: &mut Vec<u8>,
    utf16_le: &[u8],
    tier: Tier,
) -> usize {
    write_utf8_from_utf16_le_bytes_inner(dest, utf16_le, Some(tier))
}

#[inline]
fn write_utf8_from_utf16_le_bytes_inner(
    dest: &mut Vec<u8>,
    utf16_le: &[u8],
    tier: Option<Tier>,
) -> usize {
    debug_assert_eq!(utf16_le.len() % 2, 0);
    let char_count = utf16_le.len() / 2;
    if char_count == 0 {
        return 0;
    }

    let start_len = dest.len();
    dest.reserve(char_count);
    // SAFETY: `dest.reserve(char_count)` guarantees `char_count` writable spare bytes.
    let dst = unsafe { dest.as_mut_ptr().add(start_len) };
    let ascii_chars = if char_count >= 32 {
        dispatch(
            tier.unwrap_or_else(Tier::detect),
            NarrowAsciiUtf16Task { src: utf16_le, dst, char_count },
        )
    } else {
        // SAFETY: `utf16_le.len() >= 2 * char_count` and `dst` has `char_count` writable bytes.
        unsafe { narrow_ascii_utf16_short(utf16_le.as_ptr(), dst, char_count) }
    };
    // SAFETY: `ascii_chars <= char_count` bytes were initialized in reserved spare capacity.
    unsafe { dest.set_len(start_len + ascii_chars) };

    if ascii_chars < char_count {
        let rest_iter = utf16_le[ascii_chars * 2..]
            .as_chunks::<2>()
            .0
            .iter()
            .map(|b| u16::from_le_bytes(*b));
        write_utf8_from_utf16_iter(dest, rest_iter);
    }

    dest.len() - start_len
}

/// Decode a UTF-16 iterator and append the resulting UTF-8 bytes to `dest`.
/// Unpaired UTF-16 surrogates are replaced with U+FFFD (`char::REPLACEMENT_CHARACTER`).
/// Returns the number of UTF-8 bytes written.
pub fn write_utf8_from_utf16_iter(dest: &mut Vec<u8>, src: impl Iterator<Item = u16>) -> usize {
    let start_count = dest.len();
    for c in char::decode_utf16(src) {
        let c = c.unwrap_or(char::REPLACEMENT_CHARACTER);
        match c.len_utf8() {
            1 => dest.push(c as u8),
            _ => dest.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes()),
        }
    }
    dest.len() - start_count
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::simd::Isa;

    #[test]
    fn utf16_le_simd_ascii_fast_path_matches_scalar_across_tiers_and_boundaries() {
        let tiers: Vec<Tier> = Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
            .collect();

        // Pure ASCII lengths around 0, 15, 16, 17, 31, 32, 33, 48, 64, 65, 97, plus unaligned input.
        for &len in &[0, 1, 7, 15, 16, 17, 31, 32, 33, 47, 48, 63, 64, 65, 97] {
            let units: Vec<u16> = (0..len).map(|i| (b'a' + (i % 26) as u8) as u16).collect();
            let mut raw = vec![0xEEu8]; // force odd address alignment
            for u in &units {
                raw.extend_from_slice(&u.to_le_bytes());
            }
            let unaligned = &raw[1..];
            let mut expected = Vec::new();
            let exp_len = write_utf8_from_utf16_iter(&mut expected, units.iter().copied());

            for &tier in &tiers {
                let mut actual = Vec::new();
                let act_len =
                    write_utf8_from_utf16_le_bytes_with_tier(&mut actual, unaligned, tier);
                assert_eq!(act_len, exp_len, "len={len} tier={tier:?}");
                assert_eq!(actual, expected, "len={len} tier={tier:?}");
            }
        }

        // Mixed ASCII prefixes + 2-byte, 3-byte, surrogate pairs, and unpaired surrogates.
        let mut mixed_units: Vec<u16> = "a".repeat(35).encode_utf16().collect();
        mixed_units.extend("\u{00E9}\u{6F22}\u{1F600}".encode_utf16());
        mixed_units.push(0xD800); // lone high surrogate -> U+FFFD
        mixed_units.extend("tail".encode_utf16());
        let mut raw = vec![0xAAu8];
        for u in &mixed_units {
            raw.extend_from_slice(&u.to_le_bytes());
        }
        let unaligned = &raw[1..];
        let mut expected = Vec::new();
        let exp_len = write_utf8_from_utf16_iter(&mut expected, mixed_units.iter().copied());
        for &tier in &tiers {
            let mut actual = Vec::new();
            let act_len = write_utf8_from_utf16_le_bytes_with_tier(&mut actual, unaligned, tier);
            assert_eq!(act_len, exp_len, "mixed tier={tier:?}");
            assert_eq!(actual, expected, "mixed tier={tier:?}");
        }

        // Non-ASCII inside the inline 16..31 range at positions before, on, and after byte 16.
        for non_ascii_pos in [0usize, 5, 15, 16, 19, 30] {
            let mut units = vec![b'x' as u16; 31];
            units[non_ascii_pos] = 0x00E9;
            let mut raw = Vec::with_capacity(units.len() * 2);
            for u in &units {
                raw.extend_from_slice(&u.to_le_bytes());
            }
            let mut expected = Vec::new();
            let exp_len = write_utf8_from_utf16_iter(&mut expected, units.iter().copied());
            let mut actual = Vec::new();
            let act_len = write_utf8_from_utf16_le_bytes(&mut actual, &raw);
            assert_eq!(act_len, exp_len, "non_ascii_pos={non_ascii_pos}");
            assert_eq!(actual, expected, "non_ascii_pos={non_ascii_pos}");
        }
    }
}
