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

//! The search for a text in another.
//!
//! A place the needle starts at has the needle's first unit there and its last
//! unit where the needle would end. The search tests a block of places for both
//! at once and compares the needle only where both match, which few places of
//! a text do: see W. Muła, "SIMD-friendly algorithms for substring searching".

use crate::kernel::expr::ops::text::units::Units;
use crate::kernel::expr::ops::text::utf::equal_bytes;

/// The places of a block.
const BLOCK: usize = 16;

/// The first place of `needle` in `text`; an empty one starts at 0.
#[inline]
pub fn find<E: Units>(text: &[E::Unit], needle: &[E::Unit]) -> Option<usize> {
    search::<E, false>(text, needle)
}

/// The last place of `needle` in `text`; an empty one starts at its end.
#[inline]
pub fn rfind<E: Units>(text: &[E::Unit], needle: &[E::Unit]) -> Option<usize> {
    search::<E, true>(text, needle)
}

#[inline(always)]
fn search<E: Units, const LAST: bool>(text: &[E::Unit], needle: &[E::Unit]) -> Option<usize> {
    let places = text.len().checked_sub(needle.len())? + 1;
    if needle.is_empty() {
        return Some(if LAST { text.len() } else { 0 });
    }
    match places {
        BLOCK.. => blocks::<E, LAST, BLOCK>(text, needle, places),
        8.. => blocks::<E, LAST, 8>(text, needle, places),
        4.. => blocks::<E, LAST, 4>(text, needle, places),
        _ => blocks::<E, LAST, 1>(text, needle, places),
    }
}

/// Searches `places`, `N` or more of them, in blocks of `N`, the last of which
/// overlaps the one before.
#[inline(always)]
fn blocks<E: Units, const LAST: bool, const N: usize>(
    text: &[E::Unit],
    needle: &[E::Unit],
    places: usize,
) -> Option<usize> {
    let mut done = 0;
    while done < places {
        let done_before = done;
        done = (done + N).min(places);
        // where a block overlaps the one before, that one found nothing
        let at = match (LAST, places - done_before >= N) {
            (false, true) => done_before,
            (false, false) => places - N,
            (true, _) => places.saturating_sub(done_before + N),
        };
        let mut bits = candidates::<E, N>(text, needle, at)?;
        while bits != 0 {
            let place = if LAST {
                bits.ilog2()
            } else {
                bits.trailing_zeros()
            };
            bits &= !(1 << place);
            let place = at + place as usize;
            if is_at::<E>(text, needle, place) {
                return Some(place);
            }
        }
    }
    None
}

/// The places of a needle, which is not empty, in a text, from its start on. It
/// tests a block of places once, however many of them it returns.
pub struct Places<'a, E: Units> {
    text: &'a [E::Unit],
    needle: &'a [E::Unit],
    /// The candidates of the last block that are left, and where it starts.
    candidates: u64,
    at: usize,
    /// The first place after that block.
    end: usize,
}

impl<'a, E: Units> Places<'a, E> {
    #[inline(always)]
    pub fn new(text: &'a [E::Unit], needle: &'a [E::Unit]) -> Self {
        Self { text, needle, candidates: 0, at: 0, end: 0 }
    }

    /// The first place from `least` on, which must not decrease from call to
    /// call and must pass the place of the call before.
    #[inline(always)]
    pub fn next(&mut self, least: usize) -> Option<usize> {
        loop {
            while self.candidates != 0 {
                let place = self.at + self.candidates.trailing_zeros() as usize;
                self.candidates &= self.candidates - 1;
                if place >= least && is_at::<E>(self.text, self.needle, place) {
                    return Some(place);
                }
            }
            self.at = self.end.max(least);
            let Some(bits) = candidates::<E, BLOCK>(self.text, self.needle, self.at) else {
                // the text ends within the block
                let rest = self.text.get(self.at..)?;
                return find::<E>(rest, self.needle).map(|place| self.at + place);
            };
            self.candidates = bits;
            self.end = self.at + BLOCK;
        }
    }
}

/// Whether `needle` is at `place` of `text`, one of its [`candidates`].
#[inline(always)]
fn is_at<E: Units>(text: &[E::Unit], needle: &[E::Unit], place: usize) -> bool {
    // the first and the last unit matched
    needle.len() <= 2
        || text
            .get(place..place + needle.len())
            .is_some_and(|found| equal_bytes(E::bytes(found), E::bytes(needle)))
}

/// The places of the block at `at` with the first and the last unit of
/// `needle`, a bit for each.
#[inline(always)]
fn candidates<E: Units, const N: usize>(
    text: &[E::Unit],
    needle: &[E::Unit],
    at: usize,
) -> Option<u64> {
    let (first, last) = (*needle.first()?, *needle.last()?);
    let firsts = text.get(at..)?.first_chunk::<N>()?;
    let lasts = text.get(at + needle.len() - 1..)?.first_chunk::<N>()?;
    Some(E::equal_bits(firsts, first) & E::equal_bits(lasts, last))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::expr::view::{Utf16, Utf8};
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    fn utf16(text: &str) -> Vec<[u8; 2]> {
        text.encode_utf16().map(u16::to_le_bytes).collect()
    }

    fn check(text: &str, needle: &str) {
        let (found, last) = (text.find(needle), text.rfind(needle));
        let (a, b) = (text.as_bytes(), needle.as_bytes());
        assert_eq!(find::<Utf8>(a, b), found, "{needle:?} in {text:?}");
        assert_eq!(rfind::<Utf8>(a, b), last, "{needle:?} in {text:?}");
        let (a, b) = (utf16(text), utf16(needle));
        let units = |at: usize| text[..at].encode_utf16().count();
        assert_eq!(find::<Utf16>(&a, &b), found.map(units), "{needle:?}");
        assert_eq!(rfind::<Utf16>(&a, &b), last.map(units), "{needle:?}");
        if needle.is_empty() {
            return;
        }
        let all: Vec<usize> = text.match_indices(needle).map(|(at, _)| at).collect();
        let found = places::<Utf8>(text.as_bytes(), needle.as_bytes());
        assert_eq!(found, all, "{needle:?} in {text:?}");
        let all: Vec<usize> = all.into_iter().map(units).collect();
        assert_eq!(places::<Utf16>(&a, &b), all, "{needle:?} in {text:?}");
    }

    /// The places of a needle that do not overlap.
    fn places<E: Units>(text: &[E::Unit], needle: &[E::Unit]) -> Vec<usize> {
        let mut places = Places::<E>::new(text, needle);
        let (mut out, mut least) = (vec![], 0);
        while let Some(place) = places.next(least) {
            out.push(place);
            least = place + needle.len();
        }
        assert_eq!(places.next(text.len()), None);
        out
    }

    #[test]
    fn a_needle_is_found_at_every_place() {
        for len in 0..70 {
            for size in 0..=len.min(20) {
                let needle: String = ('a'..).take(size).collect();
                for at in 0..=len - size {
                    let mut text = "-".repeat(len);
                    text.replace_range(at..at + size, &needle);
                    check(&text, &needle);
                }
                check(&"-".repeat(len), &needle);
                check(&needle, &"-".repeat(len));
            }
        }
    }

    #[test]
    fn a_needle_of_few_letters_is_found_as_the_standard_library_finds_it() {
        let mut random = StdRng::seed_from_u64(0x5EED);
        let mut text = |max| {
            let letters = ['a', 'b', '\u{e9}', '\u{20ac}'];
            let len = random.random_range(0..max);
            (0..len)
                .map(|_| letters[random.random_range(0..4usize) & random.random_range(0..4usize)])
                .collect::<String>()
        };
        for _ in 0..200_000 {
            let (text, needle) = (text(60), text(6));
            check(&text, &needle);
        }
    }
}
