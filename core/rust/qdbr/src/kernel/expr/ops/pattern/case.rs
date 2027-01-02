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

//! The lower case of characters as Java's `Character` and `String` define it,
//! without a locale.
//!
//! The tables are those of the Rust library, less what Unicode added after the
//! version of the JDK QuestDB runs on.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::regex::unicode::is_newer;
use crate::kernel::expr::view::{Encoding, Utf16};
use std::sync::LazyLock;

type Unit16 = <Utf16 as Encoding>::Unit;

/// `Character.toLowerCase(char)`: the one unit the lower case of a unit is; a
/// surrogate is its own.
#[inline(always)]
pub fn lower_unit(unit: u16) -> u16 {
    if unit < 0x80 {
        return unit | ((unit.wrapping_sub(b'A' as u16) < 26) as u16) << 5;
    }
    let pages = &*LOWER;
    let page = pages.index[unit as usize >> 8] as usize;
    // a page adds to its units what makes them lower
    unit.wrapping_add(pages.pages[page % PAGES][unit as usize & 0xFF])
}

/// The most pages of the table, of which 17 differ.
const PAGES: usize = 24;

struct Pages {
    /// The page of the units with each high byte.
    index: [u8; 256],
    /// What the lower case of each unit is above the unit. The first page is
    /// all 0.
    pages: [[u16; 256]; PAGES],
}

static LOWER: LazyLock<Pages> = LazyLock::new(|| {
    let mut table = Pages { index: [0; 256], pages: [[0; 256]; PAGES] };
    let mut used = 1;
    for high in 0..256usize {
        let page = std::array::from_fn(|low| {
            let unit = (high << 8 | low) as u16;
            lower_of(unit).wrapping_sub(unit)
        });
        if page != [0; 256] && used < PAGES {
            table.index[high] = used as u8;
            table.pages[used] = page;
            used += 1;
        }
    }
    table
});

fn lower_of(unit: u16) -> u16 {
    match char::from_u32(unit as u32) {
        // the capital dotted I alone has a lower case of two characters, of
        // which `Character` knows the first
        Some(c) if !is_newer(c) => c.to_lowercase().next().map_or(unit, |lower| lower as u16),
        _ => unit,
    }
}

/// Appends `String.toLowerCase` of `text` to `out`.
pub fn lower_text(text: &[Unit16], out: &mut AcVec<Unit16>) -> KernelResult<()> {
    let mut pair = [0; 2];
    let mut chars = char::decode_utf16(text.iter().map(|unit| u16::from_le_bytes(*unit)));
    // whether the word so far has a letter with a case, and whether a mark
    // that a word goes on after was the last character
    let (mut is_cased_word, mut is_mark) = (false, false);
    while let Some(next) = chars.next() {
        let c = match next {
            Ok(c) => c,
            Err(lone) => {
                out.push(lone.unpaired_surrogate().to_le_bytes())?;
                (is_cased_word, is_mark) = (false, false);
                continue;
            }
        };
        if c == '\u{3A3}' {
            // the sigma that ends a word has a form of its own
            let is_last = is_cased_word && !goes_on_cased(chars.clone().map_while(Result::ok));
            let sigma = if is_last { 0x3C2u16 } else { 0x3C3 };
            out.push(sigma.to_le_bytes())?;
        } else {
            let lower = c.to_lowercase();
            let same = [c];
            let lower: &mut dyn Iterator<Item = char> = if c >= '\u{80}' && is_newer(c) {
                &mut same.into_iter()
            } else {
                &mut lower.into_iter()
            };
            for c in lower {
                let units = c.encode_utf16(&mut pair);
                out.extend(units.iter().map(|unit| unit.to_le_bytes()))?;
            }
        }
        if is_in_word(c) {
            is_cased_word |= is_cased(c);
            is_mark = false;
        } else {
            is_cased_word &= joins_words(c) && !is_mark;
            is_mark = true;
        }
    }
    Ok(())
}

/// Whether the word that `rest` continues has a letter with a case.
fn goes_on_cased(rest: impl Iterator<Item = char>) -> bool {
    let mut is_mark = false;
    for c in rest {
        if is_in_word(c) {
            if is_cased(c) {
                return true;
            }
            is_mark = false;
        } else if joins_words(c) && !is_mark {
            is_mark = true;
        } else {
            return false;
        }
    }
    false
}

/// Whether `c` has a case.
fn is_cased(c: char) -> bool {
    (c.is_lowercase() || c.is_uppercase()) && !is_newer(c)
}

/// Whether `c` is part of a word, as the `BreakIterator` that Java's lower
/// case of a sigma asks sees words.
fn is_in_word(c: char) -> bool {
    c.is_alphanumeric() || c == '_' || matches!(c, '\u{300}'..='\u{36F}')
}

/// Whether `c` between two characters of a word belongs to the word.
fn joins_words(c: char) -> bool {
    matches!(
        c,
        '-' | '.' | '\'' | '"' | '\u{AD}' | '\u{2010}'..='\u{2015}' | '\u{2027}'
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    #[test]
    fn units_have_the_simple_lower_case() {
        for (unit, lower) in [
            ('A', 'a'),
            ('Z', 'z'),
            ('@', '@'),
            ('[', '['),
            ('\u{C9}', '\u{E9}'),
            ('\u{130}', 'i'),
            ('\u{212A}', 'k'),
            ('\u{3A3}', '\u{3C3}'),
            ('\u{A7CE}', '\u{A7CE}'),
        ] {
            assert_eq!(lower_unit(unit as u16), lower as u16, "{unit}");
        }
        for unit in 0..=u16::MAX {
            assert_eq!(lower_unit(unit), lower_of(unit), "{unit:04X}");
        }
        assert_eq!(lower_unit(0xD801), 0xD801);
        // FoldedMatch relies on U+0130 ('İ' -> 'i') and U+212A ('K' -> 'k') being the
        // ONLY non-ASCII BMP units that lowercase into ASCII.
        let mut non_ascii_to_ascii = Vec::new();
        for unit in 0x80u16..=u16::MAX {
            if lower_unit(unit) < 0x80 {
                non_ascii_to_ascii.push((unit, lower_unit(unit)));
            }
        }
        assert_eq!(
            non_ascii_to_ascii,
            vec![(0x0130, b'i' as u16), (0x212A, b'k' as u16)]
        );
    }

    #[test]
    fn texts_have_the_full_lower_case() {
        let tas = TestAllocatorState::new();
        let units = |text: &str| -> Vec<Unit16> {
            text.encode_utf16().map(|unit| unit.to_le_bytes()).collect()
        };
        for (text, lower) in [
            ("ABC %_", "abc %_"),
            ("\u{130}X", "i\u{307}x"),
            ("\u{391}\u{3A3}", "\u{3B1}\u{3C2}"),
            ("\u{391}\u{3A3}\u{391}", "\u{3B1}\u{3C3}\u{3B1}"),
            ("\u{3A3}", "\u{3C3}"),
            ("\u{391}\u{3A3}%\u{391}", "\u{3B1}\u{3C2}%\u{3B1}"),
            ("\u{391}\u{3A3}-\u{391}", "\u{3B1}\u{3C3}-\u{3B1}"),
            ("\u{391}\u{3A3}\\.\u{391}", "\u{3B1}\u{3C2}\\.\u{3B1}"),
            ("\u{391} \u{3A3}", "\u{3B1} \u{3C3}"),
            ("\u{391}.\u{3A3}", "\u{3B1}.\u{3C2}"),
            ("\u{10400}", "\u{10428}"),
        ] {
            let mut out = AcVec::new_in(tas.allocator());
            lower_text(&units(text), &mut out).unwrap();
            assert_eq!(out.as_slice(), units(lower), "{text}");
        }
        let lone = [[0x3D, 0xD8], [b'A', 0]];
        let mut out = AcVec::new_in(tas.allocator());
        lower_text(&lone, &mut out).unwrap();
        assert_eq!(out.as_slice(), [[0x3D, 0xD8], [b'a', 0]]);
    }
}
