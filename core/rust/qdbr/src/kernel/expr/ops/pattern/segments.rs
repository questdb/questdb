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

//! A pattern of literals and wildcards, compiled into its segments.
//!
//! The wildcard that matches any text cuts a pattern into segments. The first
//! segment is anchored at the start of the text and the last at its end. Each
//! of the others matches at the leftmost place after the one before it: a
//! later place leaves less text for the rest, so no match needs to go back.
//!
//! A segment is a row of pieces: literals, wildcards of one character and
//! sets of bytes. A wildcard next to the cut moves to the other side of it,
//! where it only says how many characters lie between two segments, so that a
//! segment starts with a literal or a set and the search for its first literal
//! finds the places worth a comparison.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::pattern::search::{Needle, SearchEncoding};
use crate::kernel::expr::view::{Encoding, Utf16, Utf8};
use crate::kernel::simd::Simd as Isa;

/// What a wildcard of one character steps over.
pub trait Steps<E: Encoding>: 'static {
    /// The place `count` characters after `at`, when the text has them.
    fn forward(text: &[E::Unit], at: usize, count: usize) -> Option<usize>;

    /// The place `count` characters before `at`, when the text has them.
    fn backward(text: &[E::Unit], at: usize, count: usize) -> Option<usize>;
}

/// Characters, whatever units encode them.
pub struct Chars;

/// Units, which are characters in an ASCII text.
pub struct Units;

impl<E: Encoding> Steps<E> for Units {
    #[inline(always)]
    fn forward(text: &[E::Unit], at: usize, count: usize) -> Option<usize> {
        at.checked_add(count).filter(|&at| at <= text.len())
    }

    #[inline(always)]
    fn backward(_text: &[E::Unit], at: usize, count: usize) -> Option<usize> {
        at.checked_sub(count)
    }
}

impl Steps<Utf8> for Chars {
    #[inline(always)]
    fn forward(text: &[u8], mut at: usize, count: usize) -> Option<usize> {
        for _ in 0..count {
            text.get(at)?;
            at += 1;
            while text.get(at).is_some_and(|&byte| continues(byte)) {
                at += 1;
            }
        }
        Some(at)
    }

    #[inline(always)]
    fn backward(text: &[u8], mut at: usize, count: usize) -> Option<usize> {
        for _ in 0..count {
            at = at.checked_sub(1)?;
            while at > 0 && text.get(at).is_some_and(|&byte| continues(byte)) {
                at -= 1;
            }
        }
        Some(at)
    }
}

impl Steps<Utf16> for Chars {
    #[inline(always)]
    fn forward(text: &[[u8; 2]], mut at: usize, count: usize) -> Option<usize> {
        for _ in 0..count {
            text.get(at)?;
            at += 1 + Utf16::splits_char(text, at + 1) as usize;
        }
        Some(at)
    }

    #[inline(always)]
    fn backward(text: &[[u8; 2]], mut at: usize, count: usize) -> Option<usize> {
        for _ in 0..count {
            at = at.checked_sub(1)?;
            at -= Utf16::splits_char(text, at) as usize;
        }
        Some(at)
    }
}

/// Whether `byte` continues a character of UTF-8.
#[inline(always)]
fn continues(byte: u8) -> bool {
    byte & 0xC0 == 0x80
}

/// The bytes a set holds, by value.
pub type ByteSet = [u64; 4];

/// A part of a segment.
enum Piece<E: Encoding> {
    Literal {
        needle: Needle<E>,
        /// Whether the literal starts or ends with half a character, which
        /// matches no half of a whole one.
        has_half: bool,
    },
    /// A number of characters, whatever they are.
    Any(usize),
    /// A byte of the set, in a pattern over bytes.
    Set(ByteSet),
}

/// The pieces between two cuts of the pattern.
struct Segment<E: Encoding> {
    pieces: AcVec<Piece<E>>,
    /// The characters the text has at least between the segment before this
    /// one and this one.
    gap: usize,
    /// The first literal, and the units before it, when they are the same in
    /// every match.
    key: Option<(usize, usize)>,
}

/// How a pattern matches: the shapes most patterns have need less than the
/// general one.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum Shape {
    /// No text matches.
    Never,
    /// Every text matches.
    Always,
    /// The text is the literal.
    Equal,
    /// The text starts with the literal.
    Prefix,
    /// The text ends with the literal.
    Suffix,
    /// The text holds the literal.
    Contains,
    General,
}

/// Location of a preselected mandatory literal inside [`Segments`].
#[derive(Copy, Clone)]
enum LiteralLoc {
    First(usize),
    Middle(usize, usize),
    Last(usize),
}

/// A compiled pattern.
pub struct Segments<E: Encoding> {
    shape: Shape,
    first: Segment<E>,
    middle: AcVec<Segment<E>>,
    /// The segment after the last cut, or `None` when nothing cuts the
    /// pattern.
    last: Option<Segment<E>>,
    /// The units of the shortest text that matches.
    min_len: usize,
    /// The literal of a shape that has one.
    nothing: Needle<E>,
    /// Precomputed location of the highest-scoring mandatory non-empty literal.
    best_literal: Option<LiteralLoc>,
}

impl<E: SearchEncoding> Segment<E> {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            pieces: AcVec::new_in(allocator.clone()),
            gap: 0,
            key: None,
        }
    }

    /// The end of the segment in `text` when it matches from `at` on.
    #[inline(always)]
    fn match_from<S: Steps<E>, T: Isa>(
        &self,
        simd: T,
        text: &[E::Unit],
        mut at: usize,
    ) -> Option<usize> {
        for piece in self.pieces.iter() {
            at = match piece {
                Piece::Literal { needle, has_half } => {
                    let end = at + needle.len();
                    if !needle.is_at(simd, text, at) || *has_half && !is_whole::<E>(text, at, end) {
                        return None;
                    }
                    end
                }
                Piece::Any(count) => S::forward(text, at, *count)?,
                Piece::Set(set) => {
                    if !contains::<E>(set, *text.get(at)?) {
                        return None;
                    }
                    at + 1
                }
            }
        }
        Some(at)
    }

    /// The start of the segment in `text` when it matches up to `at`.
    #[inline(always)]
    fn match_to<S: Steps<E>, T: Isa>(
        &self,
        simd: T,
        text: &[E::Unit],
        mut at: usize,
    ) -> Option<usize> {
        for piece in self.pieces.iter().rev() {
            at = match piece {
                Piece::Literal { needle, has_half } => {
                    let start = at.checked_sub(needle.len())?;
                    if !needle.is_at(simd, text, start)
                        || *has_half && !is_whole::<E>(text, start, at)
                    {
                        return None;
                    }
                    start
                }
                Piece::Any(count) => S::backward(text, at, *count)?,
                Piece::Set(set) => {
                    let start = at.checked_sub(1)?;
                    if !contains::<E>(set, *text.get(start)?) {
                        return None;
                    }
                    start
                }
            }
        }
        Some(at)
    }

    /// The end of the leftmost match in `text` from `from` on, using the active SIMD tier.
    #[inline(always)]
    fn find_with<S: Steps<E>, T: Isa>(
        &self,
        simd: T,
        text: &[E::Unit],
        from: usize,
    ) -> Option<usize> {
        let Some((needle, before)) = self.key.and_then(|(at, before)| match self.pieces.get(at) {
            Some(Piece::Literal { needle, .. }) => Some((needle, before)),
            _ => None,
        }) else {
            for at in from..=text.len() {
                if let Some(end) = self.match_from::<S, T>(simd, text, at) {
                    return Some(end);
                }
            }
            return None;
        };
        let mut from = from + before;
        loop {
            let found = needle.find_with(simd, text, from)?;
            if let Some(end) = self.match_from::<S, T>(simd, text, found - before) {
                return Some(end);
            }
            from = found + 1;
        }
    }

    /// The literal, when the segment is one or empty.
    fn literal<'a>(&'a self, nothing: &'a Needle<E>) -> Option<&'a Needle<E>> {
        match self.pieces.as_slice() {
            [] => Some(nothing),
            [Piece::Literal { needle, has_half: false }] => Some(needle),
            _ => None,
        }
    }
}

/// Whether neither end of `text[from..to]` is inside a character.
#[inline(always)]
fn is_whole<E: SearchEncoding>(text: &[E::Unit], from: usize, to: usize) -> bool {
    !E::splits_char(text, from) && !E::splits_char(text, to)
}

#[inline(always)]
fn contains<E: Encoding>(set: &ByteSet, unit: E::Unit) -> bool {
    let byte = E::bytes(std::slice::from_ref(&unit))[0];
    set[byte as usize / 64] >> (byte % 64) & 1 != 0
}

impl<E: SearchEncoding> Segments<E> {
    #[inline(always)]
    pub fn shape(&self) -> Shape {
        self.shape
    }

    /// The units of the shortest text that matches.
    #[inline(always)]
    pub fn min_len(&self) -> usize {
        self.min_len
    }

    /// The literal of a shape that has one, or the literal every match starts
    /// with, which may be empty.
    #[inline(always)]
    pub fn literal(&self) -> &Needle<E> {
        let segment = match self.shape {
            Shape::Suffix => self.last.as_ref().unwrap_or(&self.first),
            Shape::Contains => self.middle.first().unwrap_or(&self.first),
            _ => &self.first,
        };
        match segment.pieces.first() {
            Some(Piece::Literal { needle, .. }) => needle,
            _ => &self.nothing,
        }
    }

    /// Up to 4 distinct non-empty literals that every matching text must contain, ranked by
    /// static selectivity score (best first). Used by adaptive literal selection for patterns
    /// such as `'%a%b%'`.
    pub fn required_literals(&self) -> ([Option<&Needle<E>>; 4], usize) {
        let mut out: [Option<&Needle<E>>; 4] = [None; 4];
        let mut scores = [(0usize, 0u8, 0usize); 4];
        let mut count = 0usize;
        match self.shape {
            Shape::Never | Shape::Always => return (out, 0),
            Shape::Contains => {
                let lit = self.literal();
                if !lit.is_empty() {
                    out[0] = Some(lit);
                    count = 1;
                }
                return (out, count);
            }
            _ => {}
        }
        let all_segments = std::iter::once(&self.first)
            .chain(self.middle.iter())
            .chain(self.last.iter());
        for segment in all_segments {
            for piece in segment.pieces.iter() {
                let Piece::Literal { needle, .. } = piece else {
                    continue;
                };
                if needle.is_empty() {
                    continue;
                }
                // Deduplicate identical literals so adaptive probing does not test twice.
                let is_dup = out[..count].iter().flatten().any(|existing| {
                    existing.units() == needle.units() && existing.folds() == needle.folds()
                });
                if is_dup {
                    continue;
                }
                let score = Self::literal_score(needle);
                let mut insert_at = count;
                while insert_at > 0 && score > scores[insert_at - 1] {
                    insert_at -= 1;
                }
                if insert_at < 4 {
                    let shift_end = count.min(3);
                    for j in (insert_at..shift_end).rev() {
                        out[j + 1] = out[j];
                        scores[j + 1] = scores[j];
                    }
                    out[insert_at] = Some(needle);
                    scores[insert_at] = score;
                    if count < 4 {
                        count += 1;
                    }
                }
            }
        }
        (out, count)
    }

    #[inline]
    fn literal_score(needle: &Needle<E>) -> (usize, u8, usize) {
        (
            needle.len().min(4),
            u8::MAX - needle.rarest_frequency(),
            needle.len(),
        )
    }

    fn find_best_literal(&self) -> Option<LiteralLoc> {
        match self.shape {
            Shape::Never | Shape::Always => return None,
            Shape::Contains => {
                let (segment, is_middle) = match self.middle.first() {
                    Some(seg) => (seg, true),
                    None => (&self.first, false),
                };
                return match segment.pieces.first() {
                    Some(Piece::Literal { needle, .. }) if !needle.is_empty() => {
                        Some(if is_middle {
                            LiteralLoc::Middle(0, 0)
                        } else {
                            LiteralLoc::First(0)
                        })
                    }
                    _ => None,
                };
            }
            _ => {}
        }
        let mut best: Option<(LiteralLoc, (usize, u8, usize))> = None;
        let mut consider = |loc: LiteralLoc, piece: &Piece<E>| {
            let Piece::Literal { needle, .. } = piece else {
                return;
            };
            if needle.is_empty() {
                return;
            }
            let score = Self::literal_score(needle);
            if best.is_none_or(|(_, best_score)| score > best_score) {
                best = Some((loc, score));
            }
        };
        for (p, piece) in self.first.pieces.iter().enumerate() {
            consider(LiteralLoc::First(p), piece);
        }
        for (m, segment) in self.middle.iter().enumerate() {
            for (p, piece) in segment.pieces.iter().enumerate() {
                consider(LiteralLoc::Middle(m, p), piece);
            }
        }
        if let Some(last) = &self.last {
            for (p, piece) in last.pieces.iter().enumerate() {
                consider(LiteralLoc::Last(p), piece);
            }
        }
        best.map(|(loc, _)| loc)
    }

    /// The highest-scoring non-empty literal that every matching text must contain, or `None`
    /// when the pattern has no mandatory non-empty literal.
    #[inline(always)]
    pub fn best_required_literal(&self) -> Option<&Needle<E>> {
        let piece = match self.best_literal? {
            LiteralLoc::First(p) => self.first.pieces.get(p),
            LiteralLoc::Middle(m, p) => self.middle.get(m).and_then(|s| s.pieces.get(p)),
            LiteralLoc::Last(p) => self.last.as_ref().and_then(|s| s.pieces.get(p)),
        };
        match piece {
            Some(Piece::Literal { needle, .. }) => Some(needle),
            _ => None,
        }
    }

    /// Whether `text` matches the pattern, using the active SIMD tier.
    #[inline(always)]
    pub fn is_match_with<S: Steps<E>, T: Isa>(&self, simd: T, text: &[E::Unit]) -> bool {
        self.try_match_with::<S, T>(simd, text).is_some()
    }

    /// [`Segments::is_match_with`], `Some` when it is true.
    #[inline(always)]
    fn try_match_with<S: Steps<E>, T: Isa>(&self, simd: T, text: &[E::Unit]) -> Option<()> {
        let mut at = self.first.match_from::<S, T>(simd, text, 0)?;
        let Some(last) = &self.last else {
            return (at == text.len()).then_some(());
        };
        let end = last.match_to::<S, T>(simd, text, text.len())?;
        let text = text.get(..end)?;
        for segment in self.middle.iter() {
            at = segment.find_with::<S, T>(simd, text, S::forward(text, at, segment.gap)?)?;
        }
        (at <= end).then_some(())?;
        S::forward(text, at, last.gap).map(|_| ())
    }

    /// Whether `text` matches the pattern.
    #[cfg(test)]
    pub fn is_match<S: Steps<E>>(&self, text: &[E::Unit]) -> bool {
        use crate::kernel::simd::{dispatch, SimdTask, Tier};

        struct IsMatch<'a, E: SearchEncoding, S> {
            segments: &'a Segments<E>,
            text: &'a [E::Unit],
            steps: std::marker::PhantomData<S>,
        }

        impl<E: SearchEncoding, S: Steps<E>> SimdTask for IsMatch<'_, E, S> {
            type Output = bool;

            #[inline(always)]
            fn run<T: Isa>(self, simd: T) -> bool {
                self.segments.is_match_with::<S, T>(simd, self.text)
            }
        }

        dispatch(
            Tier::detect(),
            IsMatch::<E, S> {
                segments: self,
                text,
                steps: std::marker::PhantomData,
            },
        )
    }
}

/// Builds [`Segments`] from the parts of a pattern, in order.
pub struct Builder<E: SearchEncoding> {
    allocator: QdbAllocator,
    /// Whether the search folds the case of ASCII letters.
    folds: bool,
    /// The literal that ends the current segment.
    literal: AcVec<E::Unit>,
    first: Option<Segment<E>>,
    middle: AcVec<Segment<E>>,
    current: Segment<E>,
    min_len: usize,
    is_never: bool,
    /// Whether half a character in a literal matches half of a whole one.
    is_by_units: bool,
}

impl<E: SearchEncoding> Builder<E> {
    /// A pattern whose literals fold the case of ASCII letters, theirs being
    /// lower, when `folds` is set.
    pub fn new(folds: bool, allocator: &QdbAllocator) -> Self {
        Self {
            allocator: allocator.clone(),
            folds,
            literal: AcVec::new_in(allocator.clone()),
            first: None,
            middle: AcVec::new_in(allocator.clone()),
            current: Segment::new(allocator),
            min_len: 0,
            is_never: false,
            is_by_units: false,
        }
    }

    /// Makes literals match units, not characters.
    pub fn match_units(&mut self) {
        self.is_by_units = true;
    }

    pub fn literal(&mut self, units: &[E::Unit]) -> KernelResult<()> {
        Ok(self.literal.extend(units.iter().copied())?)
    }

    /// Adds a wildcard of one character.
    pub fn any(&mut self) -> KernelResult<()> {
        self.flush()?;
        self.min_len += 1;
        if let Some(Piece::Any(count)) = self.current.pieces.last_mut() {
            *count += 1;
        } else if self.first.is_some() && self.current.pieces.is_empty() {
            self.current.gap += 1;
        } else {
            self.current.pieces.push(Piece::Any(1))?;
        }
        Ok(())
    }

    /// Adds a byte of a set.
    pub fn set(&mut self, set: ByteSet) -> KernelResult<()> {
        self.flush()?;
        self.min_len += 1;
        Ok(self.current.pieces.push(Piece::Set(set))?)
    }

    /// Adds a wildcard of any text, which cuts the pattern.
    pub fn cut(&mut self) -> KernelResult<()> {
        self.flush()?;
        let mut segment = std::mem::replace(&mut self.current, Segment::new(&self.allocator));
        if self.first.is_none() {
            self.first = Some(segment);
            return Ok(());
        }
        if let Some(&Piece::Any(count)) = segment.pieces.last() {
            // these characters may as well follow the cut
            self.current.gap = count;
            segment.pieces.truncate(segment.pieces.len() - 1);
        }
        if segment.pieces.is_empty() {
            self.current.gap += segment.gap;
            return Ok(());
        }
        let is_literal = |piece: &Piece<E>| matches!(piece, Piece::Literal { .. });
        segment.key = segment.pieces.iter().position(is_literal).map(|key| {
            // a set comes first here, so the pattern is over bytes, and a
            // wildcard one of them
            let before = segment.pieces[..key].iter().map(|piece| match piece {
                Piece::Any(count) => *count,
                Piece::Set(_) | Piece::Literal { .. } => 1,
            });
            (key, before.sum())
        });
        Ok(self.middle.push(segment)?)
    }

    /// Makes the pattern match no text.
    pub fn never(&mut self) {
        self.is_never = true;
    }

    /// Ends the literal.
    fn flush(&mut self) -> KernelResult<()> {
        if self.literal.is_empty() {
            return Ok(());
        }
        let needle = if self.folds {
            Needle::new::<true>(&self.literal, &self.allocator)?
        } else {
            Needle::new::<false>(&self.literal, &self.allocator)?
        };
        self.min_len += needle.len();
        let has_half = !self.is_by_units && E::has_half(&self.literal);
        self.literal.clear();
        Ok(self
            .current
            .pieces
            .push(Piece::Literal { needle, has_half })?)
    }

    pub fn finish(mut self) -> KernelResult<Segments<E>> {
        self.flush()?;
        let (first, last) = match self.first {
            Some(first) => (first, Some(self.current)),
            None => (self.current, None),
        };
        let mut segments = Segments {
            shape: Shape::Never,
            first,
            middle: self.middle,
            last,
            min_len: self.min_len,
            nothing: Needle::new::<false>(&[], &self.allocator)?,
            best_literal: None,
        };
        if !self.is_never {
            segments.shape = segments.find_shape();
            segments.best_literal = segments.find_best_literal();
        }
        Ok(segments)
    }
}

impl<E: SearchEncoding> Segments<E> {
    fn find_shape(&self) -> Shape {
        let nothing = &self.nothing;
        let gaps = self.middle.iter().chain(&self.last).map(|s| s.gap);
        let has_gap = gaps.sum::<usize>() > 0;
        let middle = match self.middle.as_slice() {
            [] => Some(nothing),
            [segment] => segment.literal(nothing),
            _ => None,
        };
        let last = self.last.as_ref().map(|segment| segment.literal(nothing));
        let (Some(first), Some(middle), false) = (self.first.literal(nothing), middle, has_gap)
        else {
            return Shape::General;
        };
        match (
            first.is_empty(),
            middle.is_empty(),
            last.map(|last| last.map(Needle::is_empty)),
        ) {
            (_, true, None) => Shape::Equal,
            (true, true, Some(Some(true))) => Shape::Always,
            (false, true, Some(Some(true))) => Shape::Prefix,
            (true, true, Some(Some(false))) => Shape::Suffix,
            (true, false, Some(Some(true))) => Shape::Contains,
            _ => Shape::General,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    /// A pattern of `%`, `_`, `[ab]` and letters.
    fn compile<E: SearchEncoding>(
        pattern: &str,
        units: impl Fn(char) -> Vec<E::Unit>,
        tas: &TestAllocatorState,
    ) -> Segments<E> {
        let mut builder = Builder::<E>::new(false, &tas.allocator());
        for c in pattern.chars() {
            match c {
                '%' => builder.cut().unwrap(),
                '_' => builder.any().unwrap(),
                '#' => builder
                    .set([0, 1 << (b'a' - 64) | 1 << (b'b' - 64), 0, 0])
                    .unwrap(),
                c => builder.literal(&units(c)).unwrap(),
            }
        }
        builder.finish().unwrap()
    }

    fn utf8(c: char) -> Vec<u8> {
        c.to_string().into_bytes()
    }

    fn utf16(c: char) -> Vec<[u8; 2]> {
        let mut pair = [0; 2];
        let units = c.encode_utf16(&mut pair).iter();
        units.map(|unit| unit.to_le_bytes()).collect()
    }

    /// The definition of a match, by trying every length of `%`.
    fn model(pattern: &[char], text: &[char]) -> bool {
        match pattern {
            [] => text.is_empty(),
            ['%', rest @ ..] => (0..=text.len()).any(|at| model(rest, &text[at..])),
            [c, rest @ ..] => text.split_first().is_some_and(|(first, more)| {
                let is_match = match c {
                    '_' => true,
                    '#' => matches!(first, 'a' | 'b'),
                    c => c == first,
                };
                is_match && model(rest, more)
            }),
        }
    }

    #[test]
    fn matches_what_the_definition_matches() {
        let mut random = crate::kernel::test_seed();
        let mut next = |bound: usize| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random as usize % bound
        };
        let tas = TestAllocatorState::new();
        let mut matched = 0;
        for round in 0..60_000 {
            // letters of 1 to 4 bytes, and of one unit and two
            let is_wide = round % 2 == 0;
            let letters: &[char] = if is_wide {
                &['a', '\u{E9}', '\u{20AC}', '\u{1F600}', '\u{1F601}']
            } else {
                &['a', 'b', 'c']
            };
            let wildcards: &[char] = if is_wide {
                &['%', '%', '_']
            } else {
                &['%', '_', '#']
            };
            let pattern: Vec<char> = (0..next(9))
                .map(|_| match next(2) {
                    0 => wildcards[next(wildcards.len())],
                    _ => letters[next(letters.len())],
                })
                .collect();
            let text: Vec<char> = (0..next(12))
                .map(|_| letters[next(letters.len())])
                .collect();
            let is_match = model(&pattern, &text);
            matched += is_match as usize;
            let own: String = pattern.iter().collect();
            let bytes: Vec<u8> = text.iter().flat_map(|&c| utf8(c)).collect();
            let units: Vec<[u8; 2]> = text.iter().flat_map(|&c| utf16(c)).collect();
            let segments = compile::<Utf8>(&own, utf8, &tas);
            assert_eq!(
                segments.is_match::<Chars>(&bytes),
                is_match,
                "{own} {text:?}"
            );
            if !is_wide {
                assert_eq!(
                    segments.is_match::<Units>(&bytes),
                    is_match,
                    "{own} {text:?}"
                );
            }
            assert!(!is_match || bytes.len() >= segments.min_len());
            let segments = compile::<Utf16>(&own, utf16, &tas);
            assert_eq!(
                segments.is_match::<Chars>(&units),
                is_match,
                "{own} {text:?}"
            );
        }
        assert!(matched > 5_000, "{matched}");
    }

    #[test]
    fn a_shape_is_the_least_a_pattern_needs() {
        let tas = TestAllocatorState::new();
        for (pattern, shape, literal) in [
            ("", Shape::Equal, ""),
            ("abc", Shape::Equal, "abc"),
            ("%", Shape::Always, ""),
            ("%%%", Shape::Always, ""),
            ("abc%", Shape::Prefix, "abc"),
            ("abc%%", Shape::Prefix, "abc"),
            ("%abc", Shape::Suffix, "abc"),
            ("%abc%", Shape::Contains, "abc"),
            ("a%b", Shape::General, "a"),
            ("%a%b%", Shape::General, ""),
            ("_", Shape::General, ""),
            ("%_", Shape::General, ""),
            ("%_%", Shape::General, ""),
            ("a_%", Shape::General, "a"),
            ("%a_", Shape::General, ""),
            ("#%", Shape::General, ""),
        ] {
            let segments = compile::<Utf8>(pattern, utf8, &tas);
            assert_eq!(segments.shape(), shape, "{pattern}");
            assert_eq!(segments.literal().units(), literal.as_bytes(), "{pattern}");
        }
        let mut builder = Builder::<Utf8>::new(false, &tas.allocator());
        builder.never();
        let never_segments = builder.finish().unwrap();
        assert_eq!(never_segments.shape(), Shape::Never);
        assert!(never_segments.best_required_literal().is_none());
    }

    #[test]
    fn best_required_literal_matches_required_literals_first() {
        let tas = TestAllocatorState::new();
        for pattern in [
            "",
            "abc",
            "%",
            "%%%",
            "abc%",
            "%abc",
            "%abc%",
            "a%b",
            "%a%b%",
            "%aa%zzzz%bb%",
            "%ee%qq%",
            "%qq%ee%",
            "%abcd%abcd%wxyz%",
            "pre_mid%suf",
            "_%_",
            "#%",
        ] {
            let segments = compile::<Utf8>(pattern, utf8, &tas);
            let (lits, count) = segments.required_literals();
            let expected = if count > 0 {
                lits[0].map(Needle::units)
            } else {
                None
            };
            let actual = segments.best_required_literal().map(Needle::units);
            assert_eq!(actual, expected, "{pattern}");
        }
    }

    #[test]
    fn half_a_character_matches_no_half_of_a_whole_one() {
        let tas = TestAllocatorState::new();
        let (high, low, a) = ([0x3D, 0xD8], [0x00, 0xDE], [b'a', 0]);
        for (half, texts) in [
            (high, [(vec![high, low], false), (vec![a, high], true)]),
            (low, [(vec![high, low], false), (vec![low, a], true)]),
        ] {
            let mut builder = Builder::<Utf16>::new(false, &tas.allocator());
            builder.cut().unwrap();
            builder.literal(&[half]).unwrap();
            builder.cut().unwrap();
            let segments = builder.finish().unwrap();
            assert_eq!(segments.shape(), Shape::General);
            for (text, is_match) in texts {
                assert_eq!(segments.is_match::<Chars>(&text), is_match, "{text:?}");
            }
        }
    }
}
