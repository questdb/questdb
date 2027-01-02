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

//! The characters a reader sees as one, by the rules of Java's `\X`.

use crate::kernel::expr::ops::regex::set::{is_in, Set};
use crate::kernel::expr::ops::regex::text::Text;
use crate::kernel::expr::ops::regex::unicode;
use std::sync::LazyLock;

/// `Grapheme.getType`: what a character is to the rules.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Type {
    Other,
    Cr,
    Lf,
    Control,
    Extend,
    Joiner,
    RegionalIndicator,
    Prepend,
    SpacingMark,
    /// The parts of a Hangul syllable, and syllables without and with the
    /// last part.
    Leading,
    Vowel,
    Trailing,
    LeadingVowel,
    Syllable,
    Pictograph,
}

/// The types of the characters that are neither of another type by their number
/// alone nor `Other`: ranges in order.
static TYPES: LazyLock<Vec<(u32, u32, Type)>> = LazyLock::new(|| {
    // the first set that holds a character decides
    let sets = [
        (unicode::pictographs(), Type::Pictograph),
        (Set::of(&[(0x378, 0x378)]), Type::Other),
        (
            Set::of(&[
                (0x200C, 0x200C),
                (0xFF9E, 0xFF9F),
                (0x1_F3FB, 0x1_F3FF),
                (0xE_0020, 0xE_007F),
            ]),
            Type::Extend,
        ),
        (Set::of(&[(0x200D, 0x200D)]), Type::Joiner),
        (Set::of(&[(0x1_F1E6, 0x1_F1FF)]), Type::RegionalIndicator),
        (
            Set::of(&[
                (0x600, 0x605),
                (0x6DD, 0x6DD),
                (0x70F, 0x70F),
                (0x890, 0x891),
                (0x8E2, 0x8E2),
                (0xD4E, 0xD4E),
                (0x1_10BD, 0x1_10BD),
                (0x1_10CD, 0x1_10CD),
                (0x1_11C2, 0x1_11C3),
                (0x1_13D1, 0x1_13D1),
                (0x1_193F, 0x1_193F),
                (0x1_1941, 0x1_1941),
                (0x1_1A3A, 0x1_1A3A),
                (0x1_1A84, 0x1_1A89),
                (0x1_1D46, 0x1_1D46),
                (0x1_1F02, 0x1_1F02),
            ]),
            Type::Prepend,
        ),
        // marks that do not join the character before them
        (
            Set::of(&[
                (0x102B, 0x102C),
                (0x1038, 0x1038),
                (0x1062, 0x1064),
                (0x1067, 0x106D),
                (0x1083, 0x1083),
                (0x1087, 0x108C),
                (0x108F, 0x108F),
                (0x109A, 0x109C),
                (0x1A61, 0x1A61),
                (0x1A63, 0x1A64),
                (0xAA7B, 0xAA7B),
                (0xAA7D, 0xAA7D),
            ]),
            Type::Other,
        ),
        (unicode::controls(), Type::Control),
        (unicode::attached_marks(), Type::Extend),
        (
            unicode::spacing_marks().union(&Set::of(&[(0xE33, 0xE33), (0xEB3, 0xEB3)])),
            Type::SpacingMark,
        ),
        (
            Set::of(&[(0x1100, 0x115F), (0xA960, 0xA97C)]),
            Type::Leading,
        ),
        (
            Set::of(&[
                (0x1160, 0x11A7),
                (0xD7B0, 0xD7C6),
                (0x1_6D63, 0x1_6D63),
                (0x1_6D67, 0x1_6D6A),
            ]),
            Type::Vowel,
        ),
        (
            Set::of(&[(0x11A8, 0x11FF), (0xD7CB, 0xD7FB)]),
            Type::Trailing,
        ),
    ];
    let mut types = Vec::new();
    let mut rest = Set::all();
    for (set, ty) in sets {
        let ranges = rest.clone().intersect(set.clone()).into_ranges();
        types.extend(ranges.into_iter().map(|(from, to)| (from, to, ty)));
        rest = rest.intersect(set.negate());
    }
    types.sort_unstable_by_key(|&(from, _, _)| from);
    types
});

fn type_of(code: u32) -> Type {
    const SYLLABLES: std::ops::Range<u32> = 0xAC00..0xAC00 + 19 * 21 * 28;
    match code {
        0x0D => Type::Cr,
        0x0A => Type::Lf,
        0..0x20 => Type::Control,
        0x20..0x7F => Type::Other,
        _ if SYLLABLES.contains(&code) => {
            if (code - SYLLABLES.start).is_multiple_of(28) {
                Type::LeadingVowel
            } else {
                Type::Syllable
            }
        }
        _ => {
            let after = TYPES.partition_point(|&(from, _, _)| from <= code);
            match after.checked_sub(1).map(|at| TYPES[at]) {
                Some((_, to, ty)) if code <= to => ty,
                _ => Type::Other,
            }
        }
    }
}

/// Whether a boundary is between characters of the types `a` and `b`, but for
/// those of flags and pictographs, which depend on more characters.
fn is_boundary(a: Type, b: Type) -> bool {
    use Type::*;
    match (a, b) {
        (Cr, Lf) => false,
        (Cr | Lf | Control, _) | (_, Cr | Lf | Control) => true,
        (Prepend, _) | (_, Extend | Joiner | SpacingMark) => false,
        (Leading, Leading | Vowel | LeadingVowel | Syllable)
        | (LeadingVowel | Vowel, Vowel | Trailing)
        | (Syllable | Trailing, Trailing) => false,
        _ => true,
    }
}

/// `IndicConjunctBreak`: the letters of the scripts that join two consonants.
const CONSONANTS: &[(u32, u32)] = &[
    (0x0915, 0x0939),
    (0x0958, 0x095F),
    (0x0978, 0x097F),
    (0x0995, 0x09A8),
    (0x09AA, 0x09B0),
    (0x09B2, 0x09B2),
    (0x09B6, 0x09B9),
    (0x09DC, 0x09DD),
    (0x09DF, 0x09DF),
    (0x09F0, 0x09F1),
    (0x0A95, 0x0AA8),
    (0x0AAA, 0x0AB0),
    (0x0AB2, 0x0AB3),
    (0x0AB5, 0x0AB9),
    (0x0AF9, 0x0AF9),
    (0x0B15, 0x0B28),
    (0x0B2A, 0x0B30),
    (0x0B32, 0x0B33),
    (0x0B35, 0x0B39),
    (0x0B5C, 0x0B5D),
    (0x0B5F, 0x0B5F),
    (0x0B71, 0x0B71),
    (0x0C15, 0x0C28),
    (0x0C2A, 0x0C39),
    (0x0C58, 0x0C5A),
    (0x0D15, 0x0D3A),
];

/// The signs that join a consonant to the next.
const LINKERS: &[(u32, u32)] = &[
    (0x094D, 0x094D),
    (0x09CD, 0x09CD),
    (0x0ACD, 0x0ACD),
    (0x0B4D, 0x0B4D),
    (0x0C4D, 0x0C4D),
    (0x0D4D, 0x0D4D),
];

/// The marks that can be between a consonant and its linker.
static CONJUNCT_MARKS: LazyLock<Vec<(u32, u32)>> = LazyLock::new(|| {
    let others = Set::of(LINKERS).union(&Set::of(&[(0x200C, 0x200C)]));
    unicode::grapheme_marks()
        .union(&Set::of(&[(0x200D, 0x200D)]))
        .intersect(others.negate())
        .into_ranges()
});

/// The position after a consonant that a linker joins to the one before `at`.
fn after_conjunct(text: impl Text, mut at: usize) -> Option<usize> {
    let mut has_linker = false;
    while at < text.len() {
        let (code, len) = text.code_at(at);
        at += len;
        if is_in(LINKERS, code) {
            has_linker = true;
        } else if is_in(CONSONANTS, code) {
            return has_linker.then_some(at);
        } else if !is_in(&CONJUNCT_MARKS, code) {
            return None;
        }
    }
    None
}

/// `Grapheme.nextBoundary`: the end of the first character a reader sees from
/// `start` on, which is not the end of the text.
pub fn next_boundary(text: impl Text, start: usize) -> usize {
    let (mut before, len) = text.code_at(start);
    let mut at = start + len;
    let mut before_type = type_of(before);
    let is_pictograph = before_type == Type::Pictograph;
    let mut flags = (before_type == Type::RegionalIndicator) as u32;
    while at < text.len() {
        if is_in(CONSONANTS, before) {
            if let Some(after) = after_conjunct(text, at) {
                at = after;
                continue;
            }
        }
        let (code, len) = text.code_at(at);
        let ty = type_of(code);
        let is_joined = match (before_type, ty) {
            (Type::Joiner, Type::Pictograph) => is_pictograph,
            (Type::RegionalIndicator, Type::RegionalIndicator) => flags % 2 == 1,
            _ => false,
        };
        if !is_joined && is_boundary(before_type, ty) {
            break;
        }
        flags += (ty == Type::RegionalIndicator) as u32;
        (before, before_type) = (code, ty);
        at += len;
    }
    at
}

#[cfg(test)]
mod tests {
    use super::*;

    /// How many characters have each type in Java's `Grapheme`, and a hash of
    /// the bounds of their ranges.
    #[test]
    fn characters_have_the_types_of_java() {
        let mut types = [(0u32, 0u64); 15];
        let mut joins = [(0u32, 0u64); 3];
        let count = |(count, hash): &mut (u32, u64), code: u32, is_in: bool, was_in: bool| {
            *count += is_in as u32;
            if is_in != was_in {
                *hash = hash.wrapping_mul(31).wrapping_add(code as u64);
            }
        };
        let mut before = (usize::MAX, [false; 3]);
        for code in 0..=char::MAX as u32 + 1 {
            let mut now = (usize::MAX, [false; 3]);
            if code <= char::MAX as u32 {
                now.0 = type_of(code) as usize;
                now.1 = [
                    is_in(LINKERS, code),
                    is_in(CONSONANTS, code),
                    is_in(&CONJUNCT_MARKS, code),
                ];
            }
            for (ty, result) in types.iter_mut().enumerate() {
                count(result, code, now.0 == ty, before.0 == ty);
            }
            for (join, result) in joins.iter_mut().enumerate() {
                count(result, code, now.1[join], before.1[join]);
            }
            before = now;
        }
        let expected = [
            (Type::Other, 276179, 0xefef29197d264e13),
            (Type::Cr, 1, 0x1a1),
            (Type::Lf, 1, 0x141),
            (Type::Control, 820227, 0x86d62eca7a5dc1a3),
            (Type::Extend, 2137, 0xcbaadc6eadc84719),
            (Type::Joiner, 1, 0x401a1),
            (Type::RegionalIndicator, 26, 0x3e3cda),
            (Type::Prepend, 28, 0x230aac0c7f7b49fc),
            (Type::SpacingMark, 441, 0x1cdc6f9905856a99),
            (Type::Leading, 125, 0x810b47d),
            (Type::Vowel, 100, 0x746f8407ade4),
            (Type::Trailing, 137, 0x86538e9),
            (Type::LeadingVowel, 399, 0xf3d266f2d2857acf),
            (Type::Syllable, 10773, 0x6378b7e3801f0ab5),
            (Type::Pictograph, 3537, 0xdb6a0939ffb979b1),
        ];
        for (ty, count, hash) in expected {
            assert_eq!(types[ty as usize], (count, hash), "{ty:?}");
        }
        let expected = [
            (6, 0x639e4f775a673a06),
            (240, 0xbf9b49b570989ef0),
            (2192, 0x7273d946d273b5b0),
        ];
        assert_eq!(joins, expected);
    }
}
