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

//! The characters as `java.util.regex` classifies them: `Character` of a JDK
//! that knows Unicode 16, and the names a pattern can call its classes.
//!
//! The tables are those of the crate `regex-syntax`, also of Unicode 16, and
//! for the cases of letters those of the Rust library, less what a later
//! version of Unicode added.

use crate::kernel::expr::ops::regex::blocks::block;
use crate::kernel::expr::ops::regex::set::{is_in, Set};
use regex_syntax::hir::{Class, HirKind};
use std::sync::LazyLock;

/// A set that a pattern names.
#[derive(Clone, Debug)]
pub struct Named {
    pub set: Set,
    /// Whether Java knows that the set has no character above the basic plane
    /// and no surrogate: its `BmpCharPredicate`.
    pub is_basic: bool,
}

impl Named {
    pub fn new(set: Set) -> Self {
        Self { set, is_basic: false }
    }

    /// A set that Java tests as `BmpCharPredicate`.
    pub fn basic(ranges: &[(u32, u32)]) -> Self {
        Self { set: Set::of(ranges), is_basic: true }
    }

    pub fn negate(self) -> Self {
        Self::new(self.set.negate())
    }
}

pub const DIGIT: &[(u32, u32)] = &[(0x30, 0x39)];
pub const WORD: &[(u32, u32)] = &[(0x30, 0x39), (0x41, 0x5A), (0x5F, 0x5F), (0x61, 0x7A)];
pub const SPACE: &[(u32, u32)] = &[(0x09, 0x0D), (0x20, 0x20)];
pub const VERTICAL_SPACE: &[(u32, u32)] = &[(0x0A, 0x0D), (0x85, 0x85), (0x2028, 0x2029)];
pub const HORIZONTAL_SPACE: &[(u32, u32)] = &[
    (0x09, 0x09),
    (0x20, 0x20),
    (0xA0, 0xA0),
    (0x1680, 0x1680),
    (0x180E, 0x180E),
    (0x2000, 0x200A),
    (0x202F, 0x202F),
    (0x205F, 0x205F),
    (0x3000, 0x3000),
];
/// The characters that end a line, but for the pair of a carriage return and a
/// line feed.
pub const LINE_ENDS: &[(u32, u32)] = &[(0x0A, 0x0A), (0x0D, 0x0D), (0x85, 0x85), (0x2028, 0x2029)];

const SURROGATES: (u32, u32) = (0xD800, 0xDFFF);

/// The code points `expression` matches, a property in the syntax of
/// `regex-syntax`, whose tables have no surrogate.
fn table(expression: &str) -> Option<Set> {
    let class = regex_syntax::parse(expression).ok()?;
    let mut set = Set::default();
    match class.kind() {
        HirKind::Class(Class::Unicode(class)) => {
            for range in class.ranges() {
                set.add(range.start() as u32, range.end() as u32);
            }
        }
        // a class of one character
        HirKind::Literal(literal) => {
            let c = std::str::from_utf8(&literal.0).ok()?.chars().next()?;
            set.add(c as u32, c as u32);
        }
        _ => return None,
    }
    Some(set)
}

fn property(name: &str) -> Set {
    let set = table(&format!(r"\p{{{name}}}"));
    debug_assert!(set.is_some(), "{name}");
    set.unwrap_or_default()
}

/// The code points of the general categories `names`, separated by spaces.
fn categories(names: &str) -> Set {
    let mut set = Set::default();
    for name in names.split(' ') {
        if name == "Cs" {
            set.add(SURROGATES.0, SURROGATES.1);
        } else {
            set.add_all(&property(&format!("gc={name}")));
        }
    }
    set
}

pub fn unicode_digit() -> Set {
    categories("Nd")
}

/// `CharPredicates.WHITE_SPACE`.
pub fn unicode_space() -> Set {
    categories("Zs Zl Zp").union(&Set::of(&[(0x09, 0x0D), (0x85, 0x85)]))
}

/// `CharPredicates.WORD`.
pub fn unicode_word() -> Set {
    categories("Mn Me Mc Nd Pc")
        .union(&property("Alphabetic"))
        .union(&join_controls())
}

fn join_controls() -> Set {
    Set::of(&[(0x200C, 0x200D)])
}

fn hex_digits() -> Set {
    unicode_digit().union(&Set::of(&[
        (0x41, 0x46),
        (0x61, 0x66),
        (0xFF10, 0xFF19),
        (0xFF21, 0xFF26),
        (0xFF41, 0xFF46),
    ]))
}

/// The letters of the case `name`, or of any case when the pattern ignores it.
fn cased(name: &str, ignores_case: bool) -> Set {
    if ignores_case {
        return property("Lowercase")
            .union(&property("Uppercase"))
            .union(&categories("Lt"));
    }
    match name {
        "Lt" => categories("Lt"),
        _ => property(name),
    }
}

/// `CharPredicates.getPosixPredicate` of a name in upper case.
fn posix(name: &str, ignores_case: bool) -> Option<Set> {
    Some(match name {
        "ALPHA" => property("Alphabetic"),
        "LOWER" => cased("Lowercase", ignores_case),
        "UPPER" => cased("Uppercase", ignores_case),
        "SPACE" => unicode_space(),
        "PUNCT" => categories("Pc Pd Ps Pe Po Pi Pf"),
        "XDIGIT" => hex_digits(),
        "ALNUM" => property("Alphabetic").union(&unicode_digit()),
        "CNTRL" => categories("Cc"),
        "DIGIT" => unicode_digit(),
        "BLANK" => blanks(),
        "GRAPH" => graphs(),
        "PRINT" => graphs()
            .union(&blanks())
            .intersect(categories("Cc").negate()),
        _ => return None,
    })
}

fn blanks() -> Set {
    categories("Zs").union(&Set::of(&[(0x09, 0x09)]))
}

fn graphs() -> Set {
    categories("Zs Zl Zp Cc Cs Cn").negate()
}

/// `CharPredicates.forPOSIXName`.
pub fn posix_class(name: &str, ignores_case: bool) -> Option<Set> {
    posix(&name.to_uppercase(), ignores_case)
}

/// `CharPredicates.forUnicodeProperty`.
pub fn unicode_property(name: &str, ignores_case: bool) -> Option<Set> {
    let name = name.to_uppercase();
    Some(match name.as_str() {
        "ALPHABETIC" => property("Alphabetic"),
        "ASSIGNED" => categories("Cn").negate(),
        "CONTROL" => categories("Cc"),
        "EMOJI" => property("Emoji"),
        "EMOJI_PRESENTATION" => property("Emoji_Presentation"),
        "EMOJI_MODIFIER" => property("Emoji_Modifier"),
        "EMOJI_MODIFIER_BASE" => property("Emoji_Modifier_Base"),
        "EMOJI_COMPONENT" => property("Emoji_Component"),
        "EXTENDED_PICTOGRAPHIC" => property("Extended_Pictographic"),
        "HEXDIGIT" | "HEX_DIGIT" => hex_digits(),
        "IDEOGRAPHIC" => property("Ideographic"),
        "JOINCONTROL" | "JOIN_CONTROL" => join_controls(),
        "LETTER" => categories("L"),
        "LOWERCASE" => cased("Lowercase", ignores_case),
        "NONCHARACTERCODEPOINT" | "NONCHARACTER_CODE_POINT" => non_characters(),
        "TITLECASE" => cased("Lt", ignores_case),
        "PUNCTUATION" => categories("Pc Pd Ps Pe Po Pi Pf"),
        "UPPERCASE" => cased("Uppercase", ignores_case),
        "WHITESPACE" | "WHITE_SPACE" => unicode_space(),
        "WORD" => unicode_word(),
        name => return posix(name, ignores_case),
    })
}

fn non_characters() -> Set {
    let mut set = Set::of(&[(0xFDD0, 0xFDEF)]);
    for plane in 0..=0x10 {
        set.add(plane << 16 | 0xFFFE, plane << 16 | 0xFFFF);
    }
    set
}

/// `Character.UnicodeScript.forName`: the code points of a script, by its name
/// or its ISO 15924 code.
pub fn script(name: &str) -> Option<Set> {
    let name = name.to_uppercase();
    let script = match SCRIPTS
        .iter()
        .find(|(official, code)| *official == name || *code == name)?
    {
        ("UNKNOWN", _) => {
            let known = SCRIPTS
                .iter()
                .filter(|(name, _)| *name != "UNKNOWN")
                .fold(Set::default(), |known, (name, _)| {
                    known.union(&property(&format!("sc={name}")))
                });
            known.negate()
        }
        (name, _) => property(&format!("sc={name}")),
    };
    Some(script)
}

/// `Character.UnicodeBlock.forName`: the code points of a block.
pub fn block_set(name: &str) -> Option<Set> {
    block(&name.to_uppercase()).map(|range| Set::of(&[range]))
}

/// `CharPredicates.forProperty`: a general category, a POSIX class of ASCII
/// characters, or a method of `Character`.
pub fn java_property(name: &str, ignores_case: bool) -> Option<Named> {
    let ascii = |ranges| Some(Named::basic(ranges));
    let set = match name {
        "Lu" | "Ll" | "Lt" if ignores_case => categories("Lu Ll Lt"),
        "Cn" | "Lu" | "Ll" | "Lt" | "Lm" | "Lo" | "Mn" | "Me" | "Mc" | "Nd" | "Nl" | "No"
        | "Zs" | "Zl" | "Zp" | "Cc" | "Cf" | "Co" | "Cs" | "Pd" | "Ps" | "Pe" | "Pc" | "Po"
        | "Sm" | "Sc" | "Sk" | "So" | "Pi" | "Pf" => categories(name),
        "L" => categories("Lu Ll Lt Lm Lo"),
        "M" => categories("Mn Me Mc"),
        "N" => categories("Nd Nl No"),
        "Z" => categories("Zs Zl Zp"),
        "C" => categories("Cc Cf Co Cs Cn"),
        "P" => categories("Pd Ps Pe Pc Po Pi Pf"),
        "S" => categories("Sm Sc Sk So"),
        "LC" => categories("Lu Ll Lt"),
        "LD" => categories("Lu Ll Lt Lm Lo Nd"),
        "L1" => return ascii(&[(0, 0xFF)]),
        "all" => Set::all(),
        "ASCII" => return ascii(&[(0, 0x7F)]),
        "Alnum" => return ascii(&[(0x30, 0x39), (0x41, 0x5A), (0x61, 0x7A)]),
        "Alpha" => return ascii(ASCII_LETTERS),
        "Blank" => return ascii(&[(0x09, 0x09), (0x20, 0x20)]),
        "Cntrl" => return ascii(&[(0, 0x1F), (0x7F, 0x7F)]),
        "Digit" => return ascii(DIGIT),
        "Graph" => return ascii(&[(0x21, 0x7E)]),
        "Lower" if !ignores_case => return ascii(&[(0x61, 0x7A)]),
        "Upper" if !ignores_case => return ascii(&[(0x41, 0x5A)]),
        "Lower" | "Upper" => return ascii(ASCII_LETTERS),
        "Print" => return ascii(&[(0x20, 0x7E)]),
        "Punct" => return ascii(&[(0x21, 0x2F), (0x3A, 0x40), (0x5B, 0x60), (0x7B, 0x7E)]),
        "Space" => return ascii(SPACE),
        "XDigit" => return ascii(&[(0x30, 0x39), (0x41, 0x46), (0x61, 0x66)]),
        "javaLowerCase" => cased("Lowercase", ignores_case),
        "javaUpperCase" => cased("Uppercase", ignores_case),
        "javaAlphabetic" => property("Alphabetic"),
        "javaIdeographic" => property("Ideographic"),
        "javaTitleCase" => cased("Lt", ignores_case),
        "javaDigit" => unicode_digit(),
        "javaDefined" => categories("Cn").negate(),
        "javaLetter" => categories("L"),
        "javaLetterOrDigit" => letters_or_digits(),
        "javaJavaIdentifierStart" => categories("L Nl Sc Pc"),
        "javaJavaIdentifierPart" => {
            categories("L Nl Sc Pc Nd Mc Mn").union(&ignorable_in_identifiers())
        }
        "javaUnicodeIdentifierStart" => property("ID_Start").union(&tilde()),
        "javaUnicodeIdentifierPart" => property("ID_Continue")
            .union(&tilde())
            .union(&ignorable_in_identifiers()),
        "javaIdentifierIgnorable" => ignorable_in_identifiers(),
        "javaSpaceChar" => categories("Zs Zl Zp"),
        "javaWhitespace" => categories("Zs Zl Zp")
            .intersect(Set::of(&[(0xA0, 0xA0), (0x2007, 0x2007), (0x202F, 0x202F)]).negate())
            .union(&Set::of(&[(0x09, 0x0D), (0x1C, 0x1F)])),
        "javaISOControl" => Set::of(&[(0, 0x1F), (0x7F, 0x9F)]),
        "javaMirrored" => property("Bidi_Mirrored"),
        _ => return None,
    };
    Some(Named::new(set))
}

const ASCII_LETTERS: &[(u32, u32)] = &[(0x41, 0x5A), (0x61, 0x7A)];

fn letters_or_digits() -> Set {
    categories("L Nd")
}

fn ignorable_in_identifiers() -> Set {
    categories("Cf").union(&Set::of(&[(0, 8), (0x0E, 0x1B), (0x7F, 0x9F)]))
}

/// The characters of emojis and other pictures.
pub fn pictographs() -> Set {
    property("Extended_Pictographic")
}

/// The characters that are their own line to a reader: controls, formats, and
/// what has no meaning.
pub fn controls() -> Set {
    categories("Cc Zl Zp Cs Cf Cn")
}

pub fn attached_marks() -> Set {
    categories("Mn Me")
}

pub fn spacing_marks() -> Set {
    categories("Mc")
}

/// The marks that continue the character before them.
pub fn grapheme_marks() -> Set {
    property("Grapheme_Extend").union(&property("Emoji_Modifier"))
}

/// The one letter that Unicode keeps out of the starts of identifiers, as part
/// of its syntax, and Java does not.
fn tilde() -> Set {
    Set::of(&[(0x2E2F, 0x2E2F)])
}

/// The marks that take no space of their own, which `\b` counts to the word of
/// the letter or digit before them.
pub static MARKS: LazyLock<Vec<(u32, u32)>> = LazyLock::new(|| categories("Mn").into_ranges());

/// `Character.isLetterOrDigit`.
pub fn is_letter_or_digit(code: u32) -> bool {
    static RANGES: LazyLock<Vec<(u32, u32)>> = LazyLock::new(|| letters_or_digits().into_ranges());
    is_in(&RANGES, code)
}

/// Whether a version after Unicode 16 added the character. The library may know
/// a later version, but no version changes the case of two letters it finds.
pub fn is_newer(c: char) -> bool {
    static UNASSIGNED: LazyLock<Vec<(u32, u32)>> = LazyLock::new(|| categories("Cn").into_ranges());
    is_in(&UNASSIGNED, c as u32)
}

/// `Character.toUpperCase(int)`.
pub fn upper(code: u32) -> u32 {
    let Some(c) = char::from_u32(code) else {
        return code;
    };
    let mut upper = c.to_uppercase();
    match (upper.next(), upper.next()) {
        (Some(upper), None) if upper != c && (is_newer(c) || is_newer(upper)) => code,
        (Some(upper), None) => upper as u32,
        // of the characters whose upper case is several, these alone have one
        // that is a single character too
        _ => match code {
            0x1F80..=0x1F87 | 0x1F90..=0x1F97 | 0x1FA0..=0x1FA7 => code + 8,
            0x1FB3 | 0x1FC3 | 0x1FF3 => code + 9,
            _ => code,
        },
    }
}

/// `Character.toLowerCase(int)`.
pub fn lower(code: u32) -> u32 {
    let Some(c) = char::from_u32(code) else {
        return code;
    };
    match c.to_lowercase().next() {
        // the capital dotted I alone has a lower case of two characters, of
        // which `Character` knows the first
        Some(lower) if lower != c && !is_newer(c) => lower as u32,
        _ => code,
    }
}

/// The letter that stands for all that differ by their case: Java compares
/// letters by the lower case of their upper case.
pub fn fold(code: u32) -> u32 {
    if code < 0x80 {
        return lower_ascii(code);
    }
    lower(upper(code))
}

/// `ASCII.toLower`.
#[inline]
pub fn lower_ascii(code: u32) -> u32 {
    if code.wrapping_sub('A' as u32) < 26 {
        code + 0x20
    } else {
        code
    }
}

/// Every character that is not its own upper case, or whose [`fold`] is
/// another, with the two, in order.
pub static CASES: LazyLock<Vec<(u32, u32, u32)>> = LazyLock::new(|| {
    // no letter with a case is beyond this plane
    (0..0x2_0000)
        .map(|code| (code, upper(code), lower(upper(code))))
        .filter(|&(code, upper, fold)| code != upper || code != fold)
        .collect()
});

#[cfg(test)]
pub fn script_names() -> impl Iterator<Item = &'static str> {
    SCRIPTS.iter().map(|&(name, _)| name)
}

/// The names of `Character.UnicodeScript` and their ISO 15924 codes.
#[rustfmt::skip]
const SCRIPTS: &[(&str, &str)] = &[
    ("COMMON", "ZYYY"), ("LATIN", "LATN"), ("GREEK", "GREK"), ("CYRILLIC", "CYRL"),
    ("ARMENIAN", "ARMN"), ("HEBREW", "HEBR"), ("ARABIC", "ARAB"), ("SYRIAC", "SYRC"),
    ("THAANA", "THAA"), ("DEVANAGARI", "DEVA"), ("BENGALI", "BENG"), ("GURMUKHI", "GURU"),
    ("GUJARATI", "GUJR"), ("ORIYA", "ORYA"), ("TAMIL", "TAML"), ("TELUGU", "TELU"),
    ("KANNADA", "KNDA"), ("MALAYALAM", "MLYM"), ("SINHALA", "SINH"), ("THAI", "THAI"),
    ("LAO", "LAOO"), ("TIBETAN", "TIBT"), ("MYANMAR", "MYMR"), ("GEORGIAN", "GEOR"),
    ("HANGUL", "HANG"), ("ETHIOPIC", "ETHI"), ("CHEROKEE", "CHER"), ("CANADIAN_ABORIGINAL", "CANS"),
    ("OGHAM", "OGAM"), ("RUNIC", "RUNR"), ("KHMER", "KHMR"), ("MONGOLIAN", "MONG"),
    ("HIRAGANA", "HIRA"), ("KATAKANA", "KANA"), ("BOPOMOFO", "BOPO"), ("HAN", "HANI"),
    ("YI", "YIII"), ("OLD_ITALIC", "ITAL"), ("GOTHIC", "GOTH"), ("DESERET", "DSRT"),
    ("INHERITED", "ZINH"), ("TAGALOG", "TGLG"), ("HANUNOO", "HANO"), ("BUHID", "BUHD"),
    ("TAGBANWA", "TAGB"), ("LIMBU", "LIMB"), ("TAI_LE", "TALE"), ("LINEAR_B", "LINB"),
    ("UGARITIC", "UGAR"), ("SHAVIAN", "SHAW"), ("OSMANYA", "OSMA"), ("CYPRIOT", "CPRT"),
    ("BRAILLE", "BRAI"), ("BUGINESE", "BUGI"), ("COPTIC", "COPT"), ("NEW_TAI_LUE", "TALU"),
    ("GLAGOLITIC", "GLAG"), ("TIFINAGH", "TFNG"), ("SYLOTI_NAGRI", "SYLO"), ("OLD_PERSIAN", "XPEO"),
    ("KHAROSHTHI", "KHAR"), ("BALINESE", "BALI"), ("CUNEIFORM", "XSUX"), ("PHOENICIAN", "PHNX"),
    ("PHAGS_PA", "PHAG"), ("NKO", "NKOO"), ("SUNDANESE", "SUND"), ("BATAK", "BATK"),
    ("LEPCHA", "LEPC"), ("OL_CHIKI", "OLCK"), ("VAI", "VAII"), ("SAURASHTRA", "SAUR"),
    ("KAYAH_LI", "KALI"), ("REJANG", "RJNG"), ("LYCIAN", "LYCI"), ("CARIAN", "CARI"),
    ("LYDIAN", "LYDI"), ("CHAM", "CHAM"), ("TAI_THAM", "LANA"), ("TAI_VIET", "TAVT"),
    ("AVESTAN", "AVST"), ("EGYPTIAN_HIEROGLYPHS", "EGYP"), ("SAMARITAN", "SAMR"),
    ("MANDAIC", "MAND"), ("LISU", "LISU"), ("BAMUM", "BAMU"), ("JAVANESE", "JAVA"),
    ("MEETEI_MAYEK", "MTEI"), ("IMPERIAL_ARAMAIC", "ARMI"), ("OLD_SOUTH_ARABIAN", "SARB"),
    ("INSCRIPTIONAL_PARTHIAN", "PRTI"), ("INSCRIPTIONAL_PAHLAVI", "PHLI"), ("OLD_TURKIC", "ORKH"),
    ("BRAHMI", "BRAH"), ("KAITHI", "KTHI"), ("MEROITIC_HIEROGLYPHS", "MERO"),
    ("MEROITIC_CURSIVE", "MERC"), ("SORA_SOMPENG", "SORA"), ("CHAKMA", "CAKM"), ("SHARADA", "SHRD"),
    ("TAKRI", "TAKR"), ("MIAO", "PLRD"), ("CAUCASIAN_ALBANIAN", "AGHB"), ("BASSA_VAH", "BASS"),
    ("DUPLOYAN", "DUPL"), ("ELBASAN", "ELBA"), ("GRANTHA", "GRAN"), ("PAHAWH_HMONG", "HMNG"),
    ("KHOJKI", "KHOJ"), ("LINEAR_A", "LINA"), ("MAHAJANI", "MAHJ"), ("MANICHAEAN", "MANI"),
    ("MENDE_KIKAKUI", "MEND"), ("MODI", "MODI"), ("MRO", "MROO"), ("OLD_NORTH_ARABIAN", "NARB"),
    ("NABATAEAN", "NBAT"), ("PALMYRENE", "PALM"), ("PAU_CIN_HAU", "PAUC"), ("OLD_PERMIC", "PERM"),
    ("PSALTER_PAHLAVI", "PHLP"), ("SIDDHAM", "SIDD"), ("KHUDAWADI", "SIND"), ("TIRHUTA", "TIRH"),
    ("WARANG_CITI", "WARA"), ("AHOM", "AHOM"), ("ANATOLIAN_HIEROGLYPHS", "HLUW"),
    ("HATRAN", "HATR"), ("MULTANI", "MULT"), ("OLD_HUNGARIAN", "HUNG"), ("SIGNWRITING", "SGNW"),
    ("ADLAM", "ADLM"), ("BHAIKSUKI", "BHKS"), ("MARCHEN", "MARC"), ("NEWA", "NEWA"),
    ("OSAGE", "OSGE"), ("TANGUT", "TANG"), ("MASARAM_GONDI", "GONM"), ("NUSHU", "NSHU"),
    ("SOYOMBO", "SOYO"), ("ZANABAZAR_SQUARE", "ZANB"), ("HANIFI_ROHINGYA", "ROHG"),
    ("OLD_SOGDIAN", "SOGO"), ("SOGDIAN", "SOGD"), ("DOGRA", "DOGR"), ("GUNJALA_GONDI", "GONG"),
    ("MAKASAR", "MAKA"), ("MEDEFAIDRIN", "MEDF"), ("ELYMAIC", "ELYM"), ("NANDINAGARI", "NAND"),
    ("NYIAKENG_PUACHUE_HMONG", "HMNP"), ("WANCHO", "WCHO"), ("YEZIDI", "YEZI"),
    ("CHORASMIAN", "CHRS"), ("DIVES_AKURU", "DIAK"), ("KHITAN_SMALL_SCRIPT", "KITS"),
    ("VITHKUQI", "VITH"), ("OLD_UYGHUR", "OUGR"), ("CYPRO_MINOAN", "CPMN"), ("TANGSA", "TNSA"),
    ("TOTO", "TOTO"), ("KAWI", "KAWI"), ("NAG_MUNDARI", "NAGM"), ("TODHRI", "TODR"),
    ("GARAY", "GARA"), ("TULU_TIGALARI", "TUTG"), ("SUNUWAR", "SUNU"), ("GURUNG_KHEMA", "GUKH"),
    ("KIRAT_RAI", "KRAI"), ("OL_ONAL", "ONAO"), ("UNKNOWN", "ZZZZ"),
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_name_has_a_table() {
        for (name, code) in SCRIPTS {
            assert!(!script(code).unwrap().into_ranges().is_empty(), "{name}");
        }
        for name in ["Latin", "LATN", "latin", "Old_Italic"] {
            assert!(script(name).is_some(), "{name}");
        }
        for name in ["OldItalic", "Old Italic", "Latn ", ""] {
            assert!(script(name).is_none(), "{name}");
        }
    }

    #[test]
    fn letters_have_the_simple_cases() {
        for (code, up, folded) in [
            ('a', 'A', 'a'),
            ('Z', 'Z', 'z'),
            ('[', '[', '['),
            ('\u{B5}', '\u{39C}', '\u{3BC}'),
            ('\u{DF}', '\u{DF}', '\u{DF}'),
            ('\u{1E9E}', '\u{1E9E}', '\u{DF}'),
            ('\u{130}', '\u{130}', 'i'),
            ('\u{131}', 'I', 'i'),
            ('\u{17F}', 'S', 's'),
            ('\u{1C5}', '\u{1C4}', '\u{1C6}'),
            ('\u{1F80}', '\u{1F88}', '\u{1F80}'),
            ('\u{1F88}', '\u{1F88}', '\u{1F80}'),
            ('\u{1FB3}', '\u{1FBC}', '\u{1FB3}'),
            ('\u{212A}', '\u{212A}', 'k'),
            ('\u{10428}', '\u{10400}', '\u{10428}'),
            ('\u{A7CF}', '\u{A7CF}', '\u{A7CF}'),
            ('\u{277}', '\u{277}', '\u{277}'),
            ('\u{A7D2}', '\u{A7D2}', '\u{A7D2}'),
        ] {
            assert_eq!(upper(code as u32), up as u32, "{code:?}");
            assert_eq!(fold(code as u32), folded as u32, "{code:?}");
        }
        assert_eq!((upper(0xD800), fold(0xDFFF)), (0xD800, 0xDFFF));
        assert!((0x2_0000..=char::MAX as u32).all(|code| upper(code) == code && fold(code) == code));
    }
}
