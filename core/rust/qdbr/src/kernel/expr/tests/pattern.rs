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

//! LIKE, ILIKE and GLOB against the definition of a match, on every tier.
//! Java's differential test compares them with its own kernels.

use super::layouts::{utf16, Bytes, Column};
use super::text::{state_on, tiers};
use super::*;

/// Whether `text` matches `pattern`, with `%`, `_` and `\` as LIKE has them,
/// by trying every length of `%`.
fn is_like(pattern: &[char], text: &[char]) -> bool {
    match pattern {
        [] => text.is_empty(),
        ['%', rest @ ..] => (0..=text.len()).any(|at| is_like(rest, &text[at..])),
        ['_', rest @ ..] => !text.is_empty() && is_like(rest, &text[1..]),
        ['\\', c, rest @ ..] | [c, rest @ ..] => {
            text.first() == Some(c) && is_like(rest, &text[1..])
        }
    }
}

/// Texts that hold the literals of [`PATTERNS`], and nearly hold them, at
/// their start, end and middle.
fn texts() -> Vec<Option<String>> {
    let mut out = vec![None, Some(String::new())];
    let long = "The quick brown fox jumps over the lazy dog, 0123456789";
    for part in [
        "a",
        "A",
        "ab",
        "abc",
        "ABC",
        "abcd",
        "abcde",
        "abcdefgh",
        "xbc",
        "a%b",
        "a_b",
        "a\\b",
        "\u{e9}t\u{e9}",
        "\u{c9}T\u{c9}",
        "\u{1f600}",
        "\u{1f600}\u{1f601}",
        "a.c",
        "fox",
        "FOX",
        "fo",
        "[",
        "\n",
    ] {
        for text in [
            part.to_string(),
            format!("{part}xyz"),
            format!("xyz{part}"),
            format!("{long}{part}{long}"),
            format!("{part}{part}"),
        ] {
            out.push(Some(text));
        }
    }
    out
}

const PATTERNS: [&str; 34] = [
    "%",
    "%%",
    "a",
    "abc",
    "abcde",
    "a%",
    "abc%",
    "abcde%",
    "%c",
    "%abc",
    "%abcdefgh",
    "%b%",
    "%abc%",
    "%fox%",
    "%lazy dog, 0123456789abc%",
    "a%c",
    "a%b%c",
    "%a%c%",
    "_",
    "_%",
    "%_",
    "__",
    "_b%",
    "%_b_%",
    "a\\%b",
    "%\\_%",
    "\\a\\b%",
    "a\\\\b",
    "%\u{e9}",
    "\u{e9}_\u{e9}",
    "%\u{1f600}%",
    "\u{1f600}_",
    "a.c",
    "%[%",
];

fn like(name: &str, ty: SqlType, pattern: &str, is_bind: bool) -> Writer {
    let mut w = Writer::default();
    let value = w.column(0, ty);
    let pattern = if is_bind {
        w.bind(0, SqlType::STRING)
    } else {
        w.constant(SqlType::STRING, &utf16(pattern))
    };
    let root = w.call(name, SqlType::BOOLEAN, &[value, pattern]);
    w.root(root);
    w
}

#[test]
fn like_agrees_with_its_definition() {
    let tas = TestAllocatorState::new();
    let texts = texts();
    let utf8: Vec<Bytes> = texts
        .iter()
        .map(|text| text.as_ref().map(|text| text.as_bytes().to_vec()))
        .collect();
    let units: Vec<Bytes> = texts
        .iter()
        .map(|text| text.as_deref().map(utf16))
        .collect();
    let columns = [
        (SqlType::VARCHAR, Column::varchar(&utf8)),
        (SqlType::STRING, Column::strings(&units)),
    ];
    let mut matches = 0;
    for pattern in PATTERNS {
        for (name, is_insensitive) in [("LIKE", false), ("ILIKE", true)] {
            // the texts hold no character whose case ILIKE folds in one way
            // for a constant and another for a bind variable, but the E acute
            if is_insensitive && pattern.contains('\u{e9}') {
                continue;
            }
            let fold = |text: &str| -> Vec<char> {
                if is_insensitive {
                    text.to_ascii_lowercase().chars().collect()
                } else {
                    text.chars().collect()
                }
            };
            let expected: Vec<u8> = texts
                .iter()
                .map(|text| {
                    let is_match = |text: &String| is_like(&fold(pattern), &fold(text));
                    text.as_ref().is_some_and(is_match) as u8
                })
                .collect();
            matches += expected.iter().filter(|&&found| found == 1).count();
            for (ty, column) in &columns {
                for (tier, is_bind) in tiers().into_iter().flat_map(|t| [(t, false), (t, true)]) {
                    let mut s = state_on(&like(name, *ty, pattern, is_bind), tier, &tas);
                    if is_bind {
                        s.set_bind(0, Some(&utf16(pattern))).unwrap();
                    }
                    s.open().unwrap();
                    let out = evaluate::<u8>(&mut s, &[column.desc()], texts.len());
                    assert_eq!(out[0], expected, "{ty} {name} {pattern} {is_bind}");
                }
            }
        }
    }
    assert!(matches > 500, "{matches}");
}

#[test]
fn like_reads_the_value_only_when_it_has_a_pattern() {
    let tas = TestAllocatorState::new();
    // the value fails on every row it is read for
    let failing = |pattern: &mut dyn FnMut(&mut Writer) -> u16| {
        let mut w = Writer::default();
        let (text, from, len) = (w.column(0, SqlType::STRING), w.int(5), w.int(-1));
        let value = w.call("SUBSTRING", SqlType::STRING, &[text, from, len]);
        let pattern = pattern(&mut w);
        let root = w.call("LIKE", SqlType::BOOLEAN, &[value, pattern]);
        w.root(root);
        w
    };
    let texts = Column::strings(&[Some(utf16("a")), Some(utf16("b"))]);
    for w in [
        failing(&mut |w| w.null(SqlType::STRING)),
        failing(&mut |w| w.constant(SqlType::STRING, &[])),
    ] {
        let mut s = state(&w, &tas);
        s.open().unwrap();
        assert_eq!(evaluate::<u8>(&mut s, &[texts.desc()], 2), [[0, 0]]);
        assert!(s.errors().is_empty());
    }
    let mut s = state(&failing(&mut |w| w.bind(0, SqlType::STRING)), &tas);
    for (pattern, failures) in [(None, 0), (Some("a%"), 2), (Some(""), 0)] {
        s.set_bind(0, pattern.map(utf16).as_deref()).unwrap();
        s.open().unwrap();
        evaluate::<u8>(&mut s, &[texts.desc()], 2);
        assert_eq!(s.errors().len(), failures, "{pattern:?}");
    }
}

#[test]
fn a_pattern_that_ends_with_its_escape_is_an_error() {
    let tas = TestAllocatorState::new();
    let pattern = "ab\\\\\\";
    for is_bind in [false, true] {
        let mut s = state(&like("LIKE", SqlType::VARCHAR, pattern, is_bind), &tas);
        if is_bind {
            s.set_bind(0, Some(&utf16(pattern))).unwrap();
        }
        s.open().unwrap();
        let [error] = s.errors() else {
            panic!("{:?}", s.errors())
        };
        assert_eq!(error.kind, ErrorKind::LikeEscape as u16);
        assert_eq!((error.a, error.c), (4, 5));
        // SAFETY: the error points at the pattern the state holds.
        let text = unsafe { std::slice::from_raw_parts(error.b as *const u8, 10) };
        assert_eq!(text, utf16(pattern));
    }
}

#[test]
fn a_regular_expression_reads_no_text_that_is_not_valid() {
    let tas = TestAllocatorState::new();
    let texts = Column::varchar(&[Some(b"ab\xff".to_vec()), Some(b"ab".to_vec())]);
    for (pattern, is_bind, expected) in [
        // units
        ("ab%", false, [1, 1]),
        ("%b%", false, [1, 1]),
        ("%", false, [1, 1]),
        ("%%", false, [1, 1]),
        // a regular expression
        ("%", true, [0, 1]),
        ("%%%", false, [0, 1]),
        ("ab%", true, [0, 1]),
        ("a%b%", false, [0, 1]),
        ("_b%", false, [0, 1]),
        ("%b%", true, [0, 1]),
    ] {
        let mut s = state(&like("LIKE", SqlType::VARCHAR, pattern, is_bind), &tas);
        if is_bind {
            s.set_bind(0, Some(&utf16(pattern))).unwrap();
        }
        s.open().unwrap();
        let out = evaluate::<u8>(&mut s, &[texts.desc()], 2);
        assert_eq!(out, [expected], "{pattern} {is_bind}");
    }
}

#[test]
fn a_pattern_of_one_char_is_the_text_of_it() {
    let tas = TestAllocatorState::new();
    let texts = [
        None,
        Some(b"".to_vec()),
        Some(b"a".to_vec()),
        Some(b"ab".to_vec()),
        Some(b"a\xff".to_vec()),
    ];
    let texts = Column::varchar(&texts);
    for name in ["LIKE", "ILIKE"] {
        for (pattern, expected) in [
            // reads no text, and so does not find that one is malformed
            ('%', [0, 1, 1, 1, 1]),
            ('_', [0, 0, 1, 0, 0]),
            ('a', [0, 0, 1, 0, 0]),
            ('\0', [0; 5]),
        ] {
            let mut w = Writer::default();
            let args = [
                w.column(0, SqlType::VARCHAR),
                w.constant(SqlType::CHAR, &(pattern as u16).to_le_bytes()),
            ];
            let root = w.call(name, SqlType::BOOLEAN, &args);
            w.root(root);
            let mut s = state(&w, &tas);
            s.open().unwrap();
            let out = evaluate::<u8>(&mut s, &[texts.desc()], 5);
            assert_eq!(out, [expected], "{name} {pattern:?}");
        }
    }
}

#[test]
fn ilike_folds_the_characters_of_a_constant_literal_alone() {
    let tas = TestAllocatorState::new();
    let sample = [
        "\u{c9}T\u{c9}",
        "\u{212a}",
        "x\u{c9}t\u{e9}x",
        "\u{e9}t\u{e9}",
        // longer than the window that folds
        &format!("{}\u{c9}T\u{c9}{}", "\u{c9}".repeat(1_020), "y".repeat(600)),
    ];
    let long = "\u{e9}".repeat(400);
    for ty in [SqlType::STRING, SqlType::VARCHAR] {
        let texts = if ty == SqlType::STRING {
            Column::strings(&sample.map(|text| Some(utf16(text))))
        } else {
            Column::varchar(&sample.map(|text| Some(text.as_bytes().to_vec())))
        };
        for (pattern, is_bind, expected) in [
            ("%\u{e9}T\u{e9}%", false, [1, 0, 1, 1, 1]),
            ("%\u{e9}T\u{e9}%", true, [0, 0, 0, 1, 0]),
            ("\u{c9}T\u{e9}%", false, [1, 0, 0, 1, 0]),
            ("%\u{e9}T\u{e9}", false, [1, 0, 0, 1, 0]),
            // an ASCII literal compares bytes in a VARCHAR
            ("k%", false, [0, (ty == SqlType::STRING) as u8, 0, 0, 0]),
            ("k%", true, [0; 5]),
            ("%", false, [1; 5]),
            ("%%", false, [1; 5]),
            (&format!("%{long}%"), false, [0, 0, 0, 0, 1]),
        ] {
            let mut s = state(&like("ILIKE", ty, pattern, is_bind), &tas);
            if is_bind {
                s.set_bind(0, Some(&utf16(pattern))).unwrap();
            }
            s.open().unwrap();
            let out = evaluate::<u8>(&mut s, &[texts.desc()], 5);
            assert_eq!(out, [expected], "{ty} {pattern} {is_bind}");
        }
    }
}

#[test]
fn glob_matches_bytes() {
    let tas = TestAllocatorState::new();
    for (pattern, matches, others) in [
        ("*", &["", "a", "\u{e9}"][..], &[][..]),
        ("a?c", &["abc"], &["ac", "a\u{e9}c", "abcd"]),
        ("a??c", &["a\u{e9}c", "abbc"], &["abc"]),
        ("*.t[xs]t", &["a.txt", ".tst"], &["a.tat", "txt", "a.txt "]),
        ("[!a-c]*", &["d", "D", "\u{e9}"], &["a", "bx", "", "c"]),
        ("[]a]", &["]", "a"], &["b", ""]),
        ("[a-]", &["a", "-"], &["b"]),
        ("[a", &[], &["a", "[a", ""]),
        ("x*[", &[], &["x", "x["]),
        ("/a/*/b", &["/a/x/b", "\\a\\x\\b", "/a//b"], &["/a/b"]),
        ("\\*a\\", &["*a\\"], &["ba\\", "*a/"]),
        ("**a**b", &["ab", "xaxb"], &["a", "b", "ba"]),
        // the bytes of a range are signed
        ("[\u{80}-z]", &["a", "z", "\0"], &["{"]),
    ] {
        let mut w = Writer::default();
        let value = w.column(0, SqlType::VARCHAR);
        let glob = w.constant(SqlType::STRING, &utf16(pattern));
        let root = w.call("GLOB", SqlType::BOOLEAN, &[value, glob]);
        w.root(root);
        for tier in tiers() {
            let mut s = state_on(&w, tier, &tas);
            s.open().unwrap();
            let texts = [None]
                .into_iter()
                .chain(matches.iter().chain(others).map(Some));
            let texts: Vec<Bytes> = texts
                .map(|text| text.map(|text| text.as_bytes().to_vec()))
                .collect();
            let column = Column::varchar(&texts);
            let out = evaluate::<u8>(&mut s, &[column.desc()], texts.len());
            let expected: Vec<u8> = (0..texts.len())
                .map(|row| (1..=matches.len()).contains(&row) as u8)
                .collect();
            assert_eq!(out, [expected], "{pattern}");
        }
    }
}
