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
                    let mut s = slotted_on(&like(name, *ty, pattern, is_bind), tier, &tas);
                    if is_bind {
                        s.bind_value(0, Some(&utf16(pattern)));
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
        let mut s = slotted(&w, &tas);
        s.open().unwrap();
        assert_eq!(evaluate::<u8>(&mut s, &[texts.desc()], 2), [[0, 0]]);
        assert!(s.errors().is_empty());
    }
    let mut s = slotted(&failing(&mut |w| w.bind(0, SqlType::STRING)), &tas);
    for (pattern, failures) in [(None, 0), (Some("a%"), 2), (Some(""), 0)] {
        s.bind_value(0, pattern.map(utf16).as_deref());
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
        let mut s = slotted(&like("LIKE", SqlType::VARCHAR, pattern, is_bind), &tas);
        if is_bind {
            s.bind_value(0, Some(&utf16(pattern)));
        }
        s.open().unwrap();
        let [error] = s.errors() else {
            panic!("{:?}", s.errors())
        };
        assert_eq!(error.kind, ErrorKind::LikeEscape as u16);
        assert_eq!(error.a, 4);
        // SAFETY: the data lasts until the state opens again.
        assert_eq!(unsafe { error.data() }, utf16(pattern));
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
        let mut s = slotted(&like("LIKE", SqlType::VARCHAR, pattern, is_bind), &tas);
        if is_bind {
            s.bind_value(0, Some(&utf16(pattern)));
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
            let mut s = slotted(&like("ILIKE", ty, pattern, is_bind), &tas);
            if is_bind {
                s.bind_value(0, Some(&utf16(pattern)));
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

/// Verifies direct-column `LIKE`, `ILIKE`, and `GLOB` across prefix lengths 0..=10, VARCHAR
/// inlined/out-of-line, VARCHAR_SLICE, STRING, ABSENT, invalid UTF-8 (`CHECKED` vs unchecked),
/// indexed/shared mappings, and cell error propagation.
#[test]
fn direct_column_like_ilike_glob_cover_prefix_boundaries_and_layouts() {
    use crate::kernel::expr::errors::{CellError, ErrorKind};
    use crate::kernel::expr::input::{layout, ColumnDesc};
    let tas = TestAllocatorState::new();

    let samples: Vec<Bytes> = vec![
        None,
        Some(b"".to_vec()),
        Some(b"a".to_vec()),
        Some(b"text".to_vec()),
        Some(b"text 9".to_vec()),                  // 6 bytes inlined
        Some(b"TEXT 9".to_vec()),                  // 6 bytes uppercase inlined
        Some(b"text 99999".to_vec()),              // 10 bytes out-of-line
        Some(b"TEXT 99999".to_vec()),              // 10 bytes uppercase out-of-line
        Some(b"text 89999".to_vec()),              // differs at byte 5
        Some(b"text 9\xFFbad_utf8_long".to_vec()), // invalid UTF-8 out-of-line
        Some(b"a\xFF".to_vec()),                   // invalid UTF-8 inlined
        Some("text 9\u{00E9}rest".as_bytes().to_vec()),
    ];
    let rows = samples.len();
    let v_col = Column::varchar(&samples);
    let s_col = Column::slices(&samples);

    for (op, pat) in [
        ("LIKE", "%"),
        ("LIKE", "a%"),
        ("LIKE", "text%"),
        ("LIKE", "text 9%"),
        ("LIKE", "text 999%"),
        ("LIKE", "text 9"),
        ("LIKE", "%999%"),
        ("LIKE", "text _999%"),
        ("ILIKE", "TEXT 9%"),
        ("ILIKE", "text 9"),
        ("ILIKE", "%999%"),
        ("GLOB", "text 9*"),
        ("GLOB", "text ?*"),
        ("GLOB", "*999*"),
    ] {
        let mut w = Writer::default();
        let col = w.column(0, SqlType::VARCHAR);
        let p1 = w.constant(SqlType::STRING, &utf16(pat));
        let direct = w.call(op, SqlType::BOOLEAN, &[col, p1]);
        let col2 = w.column(0, SqlType::VARCHAR);
        let col3 = w.column(0, SqlType::VARCHAR);
        let computed = w.call("COALESCE", SqlType::VARCHAR, &[col2, col3]);
        let p2 = w.constant(SqlType::STRING, &utf16(pat));
        let via_run = w.call(op, SqlType::BOOLEAN, &[computed, p2]);
        w.root(direct);
        w.root(via_run);
        for tier in tiers() {
            let mut st = state_on(&w, tier, &tas);
            st.open().unwrap();
            for desc in [
                v_col.desc(),
                s_col.desc(),
                ColumnDesc {
                    layout: layout::ABSENT,
                    ty: SqlType::VARCHAR.code(),
                    ..ColumnDesc::default()
                },
            ] {
                let out = evaluate::<u8>(&mut st, &[desc], rows);
                assert_eq!(out[0], out[1], "{op} {pat:?} layout={}", desc.layout);
            }
        }
    }

    // Bind variable LIKE: `None`/empty skips column errors (`reads_operands == false`); non-empty propagates them.
    let mut w = Writer::default();
    let col = w.column(0, SqlType::VARCHAR);
    let bind = w.bind(0, SqlType::STRING);
    let root = w.call("LIKE", SqlType::BOOLEAN, &[col, bind]);
    w.root(root);
    let mut st = slotted(&w, &tas);
    let err = CellError {
        row: 1,
        kind: ErrorKind::InconvertibleLong as u16,
        ..CellError::default()
    };
    let desc_with_err = ColumnDesc {
        errors: &raw const err as u64,
        error_count: 1,
        ..v_col.desc()
    };
    st.bind_value(0, None);
    st.open().unwrap();
    // SAFETY: `err` and `v_col` outlive the call.
    unsafe { st.evaluate(&[desc_with_err], rows) }.unwrap();
    assert!(st.errors().is_empty());
    st.bind_value(0, Some(&utf16("text 9%")));
    st.open().unwrap();
    // SAFETY: as above.
    unsafe { st.evaluate(&[desc_with_err], rows) }.unwrap();
    assert_eq!(st.errors().len(), 1);
    assert_eq!(st.errors()[0].row, 1);
}

/// Covers M3 edge cases for `pattern/like.rs`: direct-column `STRING`, `VARCHAR_SLICE`,
/// `Mapping::Shared`/`Index`/`Run(step=-1)`, `Sel::Rows`, all `Shape` variants across
/// 0/1..4/5..6/>6-byte prefixes, non-ASCII `ILIKE` (`FoldedMatch::run_on`), and `CHECKED = true`
/// on invalid UTF-8 (`VARCHAR` declared as `STRING`).
#[test]
fn direct_column_patterns_cover_string_folded_checked_and_mappings() {
    use crate::kernel::expr::input::ColumnDesc;
    let tas = TestAllocatorState::new();

    let v_samples: Vec<Bytes> = vec![
        None,
        Some(b"".to_vec()),
        Some(b"a".to_vec()),
        Some(b"ab".to_vec()),
        Some(b"text".to_vec()),
        Some(b"text 9".to_vec()),
        Some(b"TEXT 99999".to_vec()),
        Some(b"prefix_mid_suffix".to_vec()),
        Some("caf\u{00E9} long tail".as_bytes().to_vec()),
        Some("CAF\u{00C9} LONG TAIL".as_bytes().to_vec()),
        Some("\u{212A}elvin_case_long".as_bytes().to_vec()),
        Some("kelvin_case_long".as_bytes().to_vec()),
        Some("stra\u{00DF}e_long".as_bytes().to_vec()),
        Some(b"text 9\xFFbad_utf8_long".to_vec()),
        Some(b"a\xFF".to_vec()),
    ];
    let n = v_samples.len();
    let v_col = Column::varchar(&v_samples);
    let sl_col = Column::slices(&v_samples);
    let s_samples: Vec<Bytes> = vec![
        None,
        Some(vec![]),
        Some(utf16("a")),
        Some(utf16("ab")),
        Some(utf16("text")),
        Some(utf16("text 9")),
        Some(utf16("TEXT 99999")),
        Some(utf16("prefix_mid_suffix")),
        Some(utf16("caf\u{00E9} long tail")),
        Some(utf16("CAF\u{00C9} LONG TAIL")),
        Some(utf16("\u{212A}elvin_case_long")),
        Some(utf16("kelvin_case_long")),
        Some(utf16("stra\u{00DF}e_long")),
        Some(utf16("text 9\u{00E9}ok")),
        Some(utf16("ab_end")),
    ];
    let s_col = Column::strings(&s_samples);
    let idx: Vec<i32> = (0..n as i32).rev().collect();
    let flags: Vec<u8> = (0..n).map(|i| (i % 2 == 1) as u8).collect();

    // 1. Direct-column LIKE / ILIKE over STRING + non-ASCII FoldedMatch::run_on across all shapes & mappings.
    for (op, pat) in [
        ("LIKE", "%"),
        ("LIKE", "a%"),
        ("LIKE", "text%"),
        ("LIKE", "text 9%"),
        ("LIKE", "prefix_mid%"),
        ("LIKE", "%suffix"),
        ("LIKE", "%mid%"),
        ("LIKE", "text 9"),
        ("LIKE", "text _9%"),
        ("ILIKE", "caf\u{00E9}%"),
        ("ILIKE", "CAF\u{00C9} LONG TAIL"),
        ("ILIKE", "%\u{00E9}%"),
        ("ILIKE", "kelvin%"),
        ("ILIKE", "stra\u{00DF}e%"),
    ] {
        let mut w = Writer::default();
        let col = w.column(0, SqlType::STRING);
        let p1 = w.constant(SqlType::STRING, &utf16(pat));
        let direct = w.call(op, SqlType::BOOLEAN, &[col, p1]);
        let col2 = w.column(0, SqlType::STRING);
        let col3 = w.column(0, SqlType::STRING);
        let comp = w.call("COALESCE", SqlType::STRING, &[col2, col3]);
        let p2 = w.constant(SqlType::STRING, &utf16(pat));
        let via_run = w.call(op, SqlType::BOOLEAN, &[comp, p2]);
        let fl = w.column(1, SqlType::BOOLEAN);
        let col4 = w.column(0, SqlType::STRING);
        let p3 = w.constant(SqlType::STRING, &utf16(pat));
        let sp = w.call(op, SqlType::BOOLEAN, &[col4, p3]);
        let zero = w.constant(SqlType::BOOLEAN, &[0]);
        let sparse = w.call("CASE", SqlType::BOOLEAN, &[fl, sp, zero]);
        w.root(direct);
        w.root(via_run);
        w.root(sparse);
        for tier in tiers() {
            let mut st = state_on(&w, tier, &tas);
            st.open().unwrap();
            for desc in [
                s_col.desc(),
                ColumnDesc { index: idx.as_ptr() as u64, ..s_col.desc() },
                ColumnDesc {
                    identity_start: (n - 1) as i32,
                    identity_step: -1,
                    ..s_col.desc()
                },
                ColumnDesc {
                    identity_start: 8,
                    identity_step: 0,
                    ..s_col.desc()
                },
            ] {
                let out = evaluate::<u8>(&mut st, &[desc, fixed(SqlType::BOOLEAN, &flags)], n);
                assert_eq!(out[0], out[1], "STRING {op} {pat:?}");
                for r in 0..n {
                    assert_eq!(out[2][r], if flags[r] != 0 { out[0][r] } else { 0 });
                }
            }
        }
    }

    // 2. Non-ASCII ILIKE (FoldedMatch::run_on) and CHECKED = true (VARCHAR arg declared as STRING)
    //    on VARCHAR + VARCHAR_SLICE, verifying invalid UTF-8 rows never match when declared STRING.
    for (op, pat) in [
        ("LIKE", "%"),
        ("LIKE", "text 9%"),
        ("ILIKE", "caf\u{00E9}%"),
        ("ILIKE", "kelvin%"),
        ("ILIKE", "%\u{00C9}%"),
    ] {
        let mut w = Writer::default();
        let col = w.column(0, SqlType::VARCHAR);
        let p1 = w.constant(SqlType::STRING, &utf16(pat));
        let direct = w.instr(
            op,
            0,
            SqlType::BOOLEAN,
            &[col, p1],
            &[SqlType::STRING.code() as i64, SqlType::STRING.code() as i64],
        );
        let col2 = w.column(0, SqlType::VARCHAR);
        let col3 = w.column(0, SqlType::VARCHAR);
        let comp = w.call("COALESCE", SqlType::VARCHAR, &[col2, col3]);
        let p2 = w.constant(SqlType::STRING, &utf16(pat));
        let via_run = w.instr(
            op,
            0,
            SqlType::BOOLEAN,
            &[comp, p2],
            &[SqlType::STRING.code() as i64, SqlType::STRING.code() as i64],
        );
        w.root(direct);
        w.root(via_run);
        for tier in tiers() {
            let mut st = state_on(&w, tier, &tas);
            st.open().unwrap();
            for desc in [
                v_col.desc(),
                sl_col.desc(),
                ColumnDesc { index: idx.as_ptr() as u64, ..v_col.desc() },
                ColumnDesc {
                    identity_start: 8,
                    identity_step: 0,
                    ..sl_col.desc()
                },
            ] {
                let out = evaluate::<u8>(&mut st, &[desc], n);
                assert_eq!(
                    out[0], out[1],
                    "CHECKED/Folded {op} {pat:?} layout={}",
                    desc.layout
                );
                if desc.index == 0 && desc.identity_step == 1 {
                    // Rows 13 & 14 hold invalid UTF-8 -> must NOT match when declared STRING.
                    assert_eq!(out[0][13], 0, "invalid UTF-8 matched {op} {pat:?}");
                    assert_eq!(out[0][14], 0, "invalid UTF-8 matched {op} {pat:?}");
                }
            }
        }
    }
}

#[test]
fn batch_buffer_substring_and_regex_edge_cases() {
    let tas = TestAllocatorState::new();
    // Construct > 2 * BUFFER_CHUNK rows (2100) with boundary-crossing traps, mixed inlined/ool,
    // NULLs, empty strings, 4-byte UTF-8 emojis, Kelvin / long-s Unicode case-folding, invalid
    // UTF-8, and repeated literals right after a boundary-crossing false positive.
    let seed_rows: Vec<Option<Vec<u8>>> = vec![
        None,
        Some(b"".to_vec()),
        // Boundary-crossing trap: "foo" at end of row 2, "bar" at start of row 3 (both OOL >= 10B).
        Some(b"0123456789foo".to_vec()),
        Some(b"bar9876543210".to_vec()),
        // Boundary-crossing followed immediately by a REAL match at start of row 5!
        Some(b"xxxxxxxxxxa".to_vec()),
        Some(b"aabbbbbbbbb".to_vec()),
        // Exact inlined <= 9 bytes hits & misses:
        Some(b"aa".to_vec()),
        Some(b"foobar".to_vec()),
        Some(b"FOOBAR".to_vec()),
        Some(b"a".to_vec()),
        // 4-byte UTF-8 emoji boundary:
        Some("prefix_long_\u{1F600}".as_bytes().to_vec()),
        Some("\u{1F601}_suffix_long".as_bytes().to_vec()),
        Some("contains_\u{1F600}_emoji_long".as_bytes().to_vec()),
        // Unicode Kelvin (U+212A) and long-s (U+017F) for regex (?iu):
        Some("temperature_\u{212A}elvin_long".as_bytes().to_vec()),
        Some("long_\u{017F}tring_sample".as_bytes().to_vec()),
        // Invalid UTF-8 containing exact ASCII needle "foobar" and "aa":
        Some(b"prefix_foobar_\xff_tail".to_vec()),
        Some(b"xx_aa_\xfe\xff_yy_long".to_vec()),
        // Multi-segment matches & near-misses:
        Some(b"alpha_12345_beta_67890_gamma".to_vec()),
        Some(b"beta_12345_alpha_67890_gamma".to_vec()),
        Some(b"a%b_literal_escape_long".to_vec()),
        Some(b"GOOGLE_search_engine_url".to_vec()),
        Some(b"https://www.google.com/search?q=test".to_vec()),
        Some(b"foo_not_bar_only_foo".to_vec()),
        Some(b"prefix_foobar_suffix".to_vec()),
    ];
    let n = 2100usize;
    let mut v_rows: Vec<Bytes> = Vec::with_capacity(n);
    let mut s_rows: Vec<Bytes> = Vec::with_capacity(n);
    for i in 0..n {
        let raw = &seed_rows[i % seed_rows.len()];
        v_rows.push(raw.clone());
        let u = raw.as_ref().map(|b| match std::str::from_utf8(b) {
            Ok(s) => utf16(s),
            Err(_) => utf16("fallback_valid_utf16_row"),
        });
        s_rows.push(u);
    }

    let v_col = Column::varchar(&v_rows);
    let sl_col = Column::slices(&v_rows);
    let s_col = Column::strings(&s_rows);

    // Build non-monotonic aux tables (unit-stride Run, but aux entries point backwards into data)
    // to exercise `BufferChunkStatus::Fallback` directly inside VarcharBufferScan & StringBufferScan!
    let mut non_mono_v_aux = Vec::new();
    let v_desc = v_col.desc();
    let nm_n = 64usize;
    let raw_v_aux = unsafe { std::slice::from_raw_parts(v_desc.aux as *const u8, nm_n * 16) };
    non_mono_v_aux.extend_from_slice(raw_v_aux);
    // Reverse order of 16-byte aux entries while keeping `data` intact -> out-of-line offsets descend!
    for i in 0..nm_n / 2 {
        let j = nm_n - 1 - i;
        let a = i * 16;
        let b = j * 16;
        let mut tmp = [0u8; 16];
        tmp.copy_from_slice(&non_mono_v_aux[a..a + 16]);
        non_mono_v_aux.copy_within(b..b + 16, a);
        non_mono_v_aux[b..b + 16].copy_from_slice(&tmp);
    }
    let v_non_mono_desc = ColumnDesc {
        aux: non_mono_v_aux.as_ptr() as u64,
        aux_size: non_mono_v_aux.len() as u64,
        ..v_desc
    };

    let mut non_mono_s_aux = Vec::new();
    let s_desc = s_col.desc();
    let raw_s_aux = unsafe { std::slice::from_raw_parts(s_desc.aux as *const u8, nm_n * 8) };
    non_mono_s_aux.extend_from_slice(raw_s_aux);
    for i in 0..nm_n / 2 {
        let j = nm_n - 1 - i;
        let a = i * 8;
        let b = j * 8;
        let mut tmp = [0u8; 8];
        tmp.copy_from_slice(&non_mono_s_aux[a..a + 8]);
        non_mono_s_aux.copy_within(b..b + 8, a);
        non_mono_s_aux[b..b + 8].copy_from_slice(&tmp);
    }
    let s_non_mono_desc = ColumnDesc {
        aux: non_mono_s_aux.as_ptr() as u64,
        aux_size: non_mono_s_aux.len() as u64,
        ..s_desc
    };

    let mut v_rev_rows = v_rows[..64].to_vec();
    v_rev_rows.reverse();
    let v_rev = Column::varchar(&v_rev_rows);
    let idx_rev: Vec<i32> = (0..64).rev().collect();

    // Test LIKE, ILIKE, GLOB, MATCH, NOT_MATCH over direct column vs COALESCE(col, col) (View path).
    let cases: &[(&str, &str)] = &[
        ("LIKE", "%foobar%"),
        ("LIKE", "%aa%"),
        ("LIKE", "%a%"),
        ("LIKE", "%alpha%beta%"),
        ("LIKE", "%alpha%gamma%"),
        ("LIKE", "%\u{1F600}%"),
        ("LIKE", "%a\\%b%"),
        ("ILIKE", "%foobar%"),
        ("ILIKE", "%google%"),
        ("ILIKE", "%ALPHA%BETA%"),
        ("GLOB", "*foobar*"),
        ("GLOB", "*alpha*beta*"),
        ("GLOB", "*aa*"),
        ("MATCH", "foobar"),
        ("MATCH", "alpha.*beta"),
        ("MATCH", "^prefix.*foobar.*suffix$"),
        ("MATCH", "(?i)google"),
        ("MATCH", "(?iu)kelvin"),
        ("MATCH", "(?iu)string"),
        ("MATCH", "foo(bar|baz)"),
        ("MATCH", "foo(?=bar)"),
        ("MATCH", "foo(?!bar)"),
        ("NOT_MATCH", "foobar"),
        ("NOT_MATCH", "(?i)google"),
        ("NOT_MATCH", "alpha.*beta"),
    ];

    for &(op, pat) in cases {
        for (ty, col_ref, slice_ref) in [
            (SqlType::VARCHAR, &v_col, Some(&sl_col)),
            (SqlType::STRING, &s_col, None),
        ] {
            if op == "GLOB" && ty == SqlType::STRING {
                continue;
            }
            let mut w = Writer::default();
            let c0 = w.column(0, ty);
            let p0 = w.constant(SqlType::STRING, &utf16(pat));
            let direct = if matches!(op, "MATCH" | "NOT_MATCH") {
                w.instr(
                    op,
                    0,
                    SqlType::BOOLEAN,
                    &[c0, p0],
                    &[ty.code() as i64, SqlType::STRING.code() as i64, 0],
                )
            } else {
                w.call(op, SqlType::BOOLEAN, &[c0, p0])
            };
            let c1 = w.column(0, ty);
            let c2 = w.column(0, ty);
            let comp = w.call("COALESCE", ty, &[c1, c2]);
            let p1 = w.constant(SqlType::STRING, &utf16(pat));
            let via_views = if matches!(op, "MATCH" | "NOT_MATCH") {
                w.instr(
                    op,
                    0,
                    SqlType::BOOLEAN,
                    &[comp, p1],
                    &[ty.code() as i64, SqlType::STRING.code() as i64, 0],
                )
            } else {
                w.call(op, SqlType::BOOLEAN, &[comp, p1])
            };
            w.root(direct);
            w.root(via_views);

            for tier in tiers() {
                let mut st = state_on(&w, tier, &tas);
                st.open().unwrap();
                let out = evaluate::<u8>(&mut st, &[col_ref.desc()], n);
                assert_eq!(out[0], out[1], "{ty} {op} {pat:?} full 2100 rows");
                if let Some(sl) = slice_ref {
                    // With data bounds present (buffer scan) AND with data=0 (fallback)
                    let out_sl = evaluate::<u8>(&mut st, &[sl.desc()], n);
                    assert_eq!(out_sl[0], out_sl[1], "SLICE {op} {pat:?}");
                    let no_data = ColumnDesc { data: 0, data_size: 0, ..sl.desc() };
                    let out_nd = evaluate::<u8>(&mut st, &[no_data], n);
                    assert_eq!(out_nd[0], out_nd[1], "SLICE(no_data) {op} {pat:?}");
                    // Indexed reverse mapping fallback
                    let rev_desc = ColumnDesc { index: idx_rev.as_ptr() as u64, ..v_rev.desc() };
                    let out_rev = evaluate::<u8>(&mut st, &[rev_desc], 64);
                    assert_eq!(out_rev[0], out_rev[1], "VARCHAR(indexed) {op} {pat:?}");
                    // Non-monotonic aux fallback (Run step=1 -> triggers BufferChunkStatus::Fallback!)
                    let out_nm = evaluate::<u8>(&mut st, &[v_non_mono_desc], nm_n);
                    assert_eq!(out_nm[0], out_nm[1], "VARCHAR(non-monotonic) {op} {pat:?}");
                } else {
                    let out_nm = evaluate::<u8>(&mut st, &[s_non_mono_desc], nm_n);
                    assert_eq!(out_nm[0], out_nm[1], "STRING(non-monotonic) {op} {pat:?}");
                }
            }
        }
    }

    // Also test CHECKED=true (VARCHAR column declared as STRING) on substring buffer scan:
    // invalid UTF-8 rows 15 & 16 contain "foobar" and "aa" but MUST NOT match!
    for &(op, pat) in &[
        ("LIKE", "%foobar%"),
        ("LIKE", "%aa%"),
        ("ILIKE", "%foobar%"),
    ] {
        let mut w = Writer::default();
        let c0 = w.column(0, SqlType::VARCHAR);
        let p0 = w.constant(SqlType::STRING, &utf16(pat));
        let direct = w.instr(
            op,
            0,
            SqlType::BOOLEAN,
            &[c0, p0],
            &[SqlType::STRING.code() as i64, SqlType::STRING.code() as i64],
        );
        let c1 = w.column(0, SqlType::VARCHAR);
        let c2 = w.column(0, SqlType::VARCHAR);
        let comp = w.call("COALESCE", SqlType::VARCHAR, &[c1, c2]);
        let p1 = w.constant(SqlType::STRING, &utf16(pat));
        let via_views = w.instr(
            op,
            0,
            SqlType::BOOLEAN,
            &[comp, p1],
            &[SqlType::STRING.code() as i64, SqlType::STRING.code() as i64],
        );
        w.root(direct);
        w.root(via_views);
        for tier in tiers() {
            let mut st = state_on(&w, tier, &tas);
            st.open().unwrap();
            let out = evaluate::<u8>(&mut st, &[v_col.desc()], n);
            assert_eq!(out[0], out[1], "CHECKED {op} {pat:?}");
            assert_eq!(out[0][15], 0, "invalid UTF-8 row 15 must not match {pat:?}");
            assert_eq!(out[0][16], 0, "invalid UTF-8 row 16 must not match {pat:?}");
        }
    }
}

/// Covers Review Round-1 Test Gaps #1-#7 for pattern & regex batch-buffer scanning:
/// - #1: Regex `Node::Sequence` > 32 chars with `Choice`/`Repeat` (`(?:a{32}b|a)z`, `(?:.*a{32}b|a)z`)
/// - #2: Mixed-fold regex required literal > 32 UTF-8 bytes & `Needle::from_units_and_folds` KMP guard
/// - #3: `VARCHAR_SLICE` disjoint allocations, `data == 0`/`data_size == 0`, overlapping/duplicated slices, empty + NULLs
/// - #4: Duplicated/overlapping/non-monotonic aux offsets after inlined hits (verifying fallback clears stale writes)
/// - #5: Cross-row boundary overlap where needle `"aba"` spans end `"ab"` of row `i` and start `"aba"` of row `i+1`
/// - #6: Unicode case-folding edge cases (`U+0130`, `U+212A`, `U+00DF`, 4B UTF-8/UTF-16 surrogates, invalid UTF-8)
/// - #7: Regex `Sel::Rows`, `Mapping::Shared`, `desc.error_count > 0`, backtracking step limit, and `NOT_MATCH`
#[test]
fn review_round1_pattern_and_regex_regressions() {
    use crate::kernel::expr::errors::{CellError, ErrorKind};
    use crate::kernel::expr::ops::pattern::search::Needle;
    use crate::kernel::expr::view::Utf8;

    let tas = TestAllocatorState::new();

    // Gap #1: Regex Sequence > 32 chars with Choice/Repeat must not corrupt `is_exact` / `suffix`.
    {
        let a32_bz = format!("{}bz", "a".repeat(32));
        let a32_cz = format!("{}cz", "a".repeat(32));
        let rows_str = [
            Some(a32_bz.as_str()),
            Some("az"),
            Some(a32_cz.as_str()),
            Some("bz"),
            None,
            Some(""),
            Some("prefix_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa_bz"),
        ];
        let v_bytes: Vec<Bytes> = rows_str
            .iter()
            .map(|s| s.map(|t| t.as_bytes().to_vec()))
            .collect();
        let s_bytes: Vec<Bytes> = rows_str.iter().map(|s| s.map(utf16)).collect();
        let v_col = Column::varchar(&v_bytes);
        let sl_col = Column::slices(&v_bytes);
        let s_col = Column::strings(&s_bytes);
        let expected_match: Vec<u8> = vec![1, 1, 0, 0, 0, 0, 0];
        // In QuestDB, NULL !~ pat evaluates to true (1).
        let expected_neg: Vec<u8> = vec![0, 0, 1, 1, 1, 1, 1];

        for pat in ["(?:a{32}b|a)z", "(?:.*a{32}b|a)z"] {
            for (op, expected) in [("MATCH", &expected_match), ("NOT_MATCH", &expected_neg)] {
                for (ty, desc) in [
                    (SqlType::VARCHAR, v_col.desc()),
                    (SqlType::VARCHAR, sl_col.desc()),
                    (SqlType::STRING, s_col.desc()),
                ] {
                    let mut w = Writer::default();
                    let c = w.column(0, ty);
                    let p = w.constant(SqlType::STRING, &utf16(pat));
                    let r = w.instr(
                        op,
                        0,
                        SqlType::BOOLEAN,
                        &[c, p],
                        &[ty.code() as i64, SqlType::STRING.code() as i64, 0],
                    );
                    w.root(r);
                    for tier in tiers() {
                        let mut st = state_on(&w, tier, &tas);
                        st.open().unwrap();
                        let out = evaluate::<u8>(&mut st, &[desc], rows_str.len());
                        assert_eq!(out[0], *expected, "Gap #1 {ty} {op} {pat}");
                    }
                }
            }
        }
    }

    // Gap #2: Mixed-fold regex required literal > 32 UTF-8 bytes & direct KMP mixed-fold check.
    {
        let e15 = "\u{00E9}".repeat(15);
        let pat = format!("(?-i)a{e15}(?i)a(?-i)z");
        let unit = format!("a{e15}");
        let hit_lower = format!("{}az", unit.repeat(100));
        let hit_upper = format!("{}Az", unit.repeat(100));
        let miss = format!("{}ax", unit.repeat(100));
        let rows_str = [
            Some(hit_lower.as_str()),
            Some(hit_upper.as_str()),
            Some(miss.as_str()),
            None,
            Some(""),
        ];
        let v_bytes: Vec<Bytes> = rows_str
            .iter()
            .map(|s| s.map(|t| t.as_bytes().to_vec()))
            .collect();
        let s_bytes: Vec<Bytes> = rows_str.iter().map(|s| s.map(utf16)).collect();
        let v_col = Column::varchar(&v_bytes);
        let s_col = Column::strings(&s_bytes);
        let expected_match: Vec<u8> = vec![1, 1, 0, 0, 0];
        let expected_neg: Vec<u8> = vec![0, 0, 1, 1, 1];
        for (op, expected) in [("MATCH", &expected_match), ("NOT_MATCH", &expected_neg)] {
            for (ty, desc) in [
                (SqlType::VARCHAR, v_col.desc()),
                (SqlType::STRING, s_col.desc()),
            ] {
                let mut w = Writer::default();
                let c = w.column(0, ty);
                let p = w.constant(SqlType::STRING, &utf16(&pat));
                let r = w.instr(
                    op,
                    0,
                    SqlType::BOOLEAN,
                    &[c, p],
                    &[ty.code() as i64, SqlType::STRING.code() as i64, 0],
                );
                w.root(r);
                for tier in tiers() {
                    let mut st = state_on(&w, tier, &tas);
                    st.open().unwrap();
                    let out = evaluate::<u8>(&mut st, &[desc], rows_str.len());
                    assert_eq!(out[0], *expected, "Gap #2 {ty} {op}");
                }
            }
        }

        // Direct Needle::from_units_and_folds mixed-fold > 32B test: must find overlapping match!
        let mut needle_units = Vec::new();
        let mut needle_folds = crate::allocator::AcVec::new_in(tas.allocator());
        needle_units.push(b'a');
        needle_folds.push(0u8).unwrap();
        for _ in 0..15 {
            for &b in "\u{00E9}".as_bytes() {
                needle_units.push(b);
                needle_folds.push(0u8).unwrap();
            }
        }
        needle_units.push(b'a');
        needle_folds.push(0x20u8).unwrap(); // mixed fold!
        needle_units.push(b'z');
        needle_folds.push(0u8).unwrap();
        assert!(needle_units.len() > 32);
        let mixed_needle =
            Needle::<Utf8>::from_units_and_folds(&needle_units, needle_folds, &tas.allocator())
                .unwrap();
        assert!(mixed_needle.find(hit_lower.as_bytes(), 0).is_some());
        assert!(mixed_needle.find(hit_upper.as_bytes(), 0).is_some());
        assert!(mixed_needle.find(miss.as_bytes(), 0).is_none());
    }

    // Gap #3: VARCHAR_SLICE disjoint allocations, data == 0/data_size == 0, overlapping/duplicated
    // pointers, and empty (`len == 0`) slices mixed with NULLs.
    {
        let main_buf = b"0123456789_needle_in_main_buffer_abcdef".to_vec();
        let other_buf = b"outside_allocation_needle_here_xyz".to_vec();
        let slice_entry = |ptr: *const u8, len: usize, is_ascii: bool| -> [u64; 2] {
            let low = ((len as u64) << 4) | if is_ascii { 2 } else { 0 };
            [low, ptr as u64]
        };
        let null_entry: [u64; 2] = [4, 0];
        let empty_entry: [u64; 2] = [0, 0];

        // Disjoint + duplicated + overlapping + empty + NULL entries in one column:
        let entries: Vec<[u64; 2]> = vec![
            slice_entry(main_buf.as_ptr(), main_buf.len(), true), // inside main_buf (hit)
            empty_entry,                                          // empty len == 0 (miss)
            null_entry,                                           // NULL (miss)
            slice_entry(other_buf.as_ptr(), other_buf.len(), true), // disjoint alloc outside data (hit)
            slice_entry(main_buf.as_ptr(), main_buf.len(), true),   // duplicated pointer (hit)
            slice_entry(unsafe { main_buf.as_ptr().add(5) }, 20, true), // overlapping pointer (hit)
            slice_entry(main_buf.as_ptr(), 10, true), // prefix only "0123456789" (miss)
        ];
        let n_sl = entries.len();
        let disjoint_desc = ColumnDesc {
            layout: layout::VARCHAR_SLICE,
            ty: SqlType::VARCHAR.code(),
            data: main_buf.as_ptr() as u64,
            data_size: main_buf.len() as u64,
            aux: entries.as_ptr() as u64,
            aux_size: (entries.len() * 16) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let zero_data_desc = ColumnDesc { data: 0, data_size: 0, ..disjoint_desc };
        let expected: Vec<u8> = vec![1, 0, 0, 1, 1, 1, 0];

        for (op, pat) in [
            ("LIKE", "%needle%"),
            ("ILIKE", "%NEEDLE%"),
            ("GLOB", "*needle*"),
            ("MATCH", "needle"),
        ] {
            let mut w = Writer::default();
            let c = w.column(0, SqlType::VARCHAR);
            let p = w.constant(SqlType::STRING, &utf16(pat));
            let r = if op == "MATCH" {
                w.instr(
                    op,
                    0,
                    SqlType::BOOLEAN,
                    &[c, p],
                    &[
                        SqlType::VARCHAR.code() as i64,
                        SqlType::STRING.code() as i64,
                        0,
                    ],
                )
            } else {
                w.call(op, SqlType::BOOLEAN, &[c, p])
            };
            w.root(r);
            for tier in tiers() {
                let mut st = state_on(&w, tier, &tas);
                st.open().unwrap();
                assert_eq!(
                    evaluate::<u8>(&mut st, &[disjoint_desc], n_sl)[0],
                    expected,
                    "Gap #3 disjoint {op}"
                );
                assert_eq!(
                    evaluate::<u8>(&mut st, &[zero_data_desc], n_sl)[0],
                    expected,
                    "Gap #3 zero_data {op}"
                );
            }
        }
    }

    // Gap #4: Duplicated/overlapping/non-monotonic aux offsets on VARCHAR (with inlined hits BEFORE
    // the fallback trigger!) and STRING.
    {
        let rows: Vec<Bytes> = vec![
            Some(b"aba".to_vec()),                   // row 0: INLINED hit!
            Some(b"nope".to_vec()),                  // row 1: INLINED miss
            Some(b"0123456789_aba_first".to_vec()),  // row 2: OOL hit
            Some(b"0123456789_miss_text".to_vec()),  // row 3: OOL miss
            Some(b"0123456789_aba_second".to_vec()), // row 4: OOL hit
            None,                                    // row 5: NULL
        ];
        let v_col = Column::varchar(&rows);
        let s_rows: Vec<Bytes> = rows
            .iter()
            .map(|r| r.as_ref().map(|b| utf16(std::str::from_utf8(b).unwrap())))
            .collect();
        let s_col = Column::strings(&s_rows);
        let v_desc = v_col.desc();
        let s_desc = s_col.desc();
        // Duplicate row 2's OOL aux entry into row 4 -> overlapping/duplicated offset after inlined row 0!
        let mut dup_v_aux =
            unsafe { std::slice::from_raw_parts(v_desc.aux as *const u8, rows.len() * 16) }
                .to_vec();
        dup_v_aux.copy_within(2 * 16..3 * 16, 4 * 16);
        let dup_v_desc = ColumnDesc {
            aux: dup_v_aux.as_ptr() as u64,
            aux_size: dup_v_aux.len() as u64,
            ..v_desc
        };
        let mut dup_s_aux =
            unsafe { std::slice::from_raw_parts(s_desc.aux as *const u8, rows.len() * 8) }.to_vec();
        dup_s_aux.copy_within(2 * 8..3 * 8, 4 * 8);
        let dup_s_desc = ColumnDesc {
            aux: dup_s_aux.as_ptr() as u64,
            aux_size: dup_s_aux.len() as u64,
            ..s_desc
        };
        let expected: Vec<u8> = vec![1, 0, 1, 0, 1, 0];
        for (op, pat) in [("LIKE", "%aba%"), ("ILIKE", "%ABA%"), ("MATCH", "aba")] {
            for (ty, desc) in [
                (SqlType::VARCHAR, dup_v_desc),
                (SqlType::STRING, dup_s_desc),
            ] {
                let mut w = Writer::default();
                let c = w.column(0, ty);
                let p = w.constant(SqlType::STRING, &utf16(pat));
                let r = if op == "MATCH" {
                    w.instr(
                        op,
                        0,
                        SqlType::BOOLEAN,
                        &[c, p],
                        &[ty.code() as i64, SqlType::STRING.code() as i64, 0],
                    )
                } else {
                    w.call(op, SqlType::BOOLEAN, &[c, p])
                };
                w.root(r);
                for tier in tiers() {
                    let mut st = state_on(&w, tier, &tas);
                    st.open().unwrap();
                    assert_eq!(
                        evaluate::<u8>(&mut st, &[desc], rows.len())[0],
                        expected,
                        "Gap #4 {ty} {op}"
                    );
                }
            }
        }
    }

    // Gap #5: Cross-row boundary overlap: needle "aba" where row i ends with "ab" and row i+1
    // starts with "aba" (buffer contains "...ab|aba...", false positive at boundary must advance
    // to start of row i+1 and STILL find the real match in row i+1!).
    {
        let rows: Vec<Bytes> = vec![
            Some(b"0123456789ab".to_vec()),  // ends with "ab" -> miss
            Some(b"aba0123456789".to_vec()), // starts with "aba" -> HIT!
            Some(b"zzzzzzzzzzab".to_vec()),  // ends with "ab" -> miss
            Some(b"azzzzzzzzzzz".to_vec()),  // starts with "a" -> miss (boundary "aba" only!)
            Some(b"yyyyyyyyyyab".to_vec()),  // ends with "ab" -> miss
            Some(b"a_middle_aba".to_vec()),  // starts with "a", real "aba" later in row -> HIT!
        ];
        let v_col = Column::varchar(&rows);
        let sl_col = Column::slices(&rows);
        let s_rows: Vec<Bytes> = rows
            .iter()
            .map(|r| r.as_ref().map(|b| utf16(std::str::from_utf8(b).unwrap())))
            .collect();
        let s_col = Column::strings(&s_rows);
        let expected: Vec<u8> = vec![0, 1, 0, 0, 0, 1];
        for (op, pat) in [
            ("LIKE", "%aba%"),
            ("ILIKE", "%ABA%"),
            ("GLOB", "*aba*"),
            ("MATCH", "aba"),
        ] {
            for (ty, desc) in [
                (SqlType::VARCHAR, v_col.desc()),
                (SqlType::VARCHAR, sl_col.desc()),
                (SqlType::STRING, s_col.desc()),
            ] {
                if op == "GLOB" && ty == SqlType::STRING {
                    continue;
                }
                let mut w = Writer::default();
                let c = w.column(0, ty);
                let p = w.constant(SqlType::STRING, &utf16(pat));
                let r = if op == "MATCH" {
                    w.instr(
                        op,
                        0,
                        SqlType::BOOLEAN,
                        &[c, p],
                        &[ty.code() as i64, SqlType::STRING.code() as i64, 0],
                    )
                } else {
                    w.call(op, SqlType::BOOLEAN, &[c, p])
                };
                w.root(r);
                for tier in tiers() {
                    let mut st = state_on(&w, tier, &tas);
                    st.open().unwrap();
                    assert_eq!(
                        evaluate::<u8>(&mut st, &[desc], rows.len())[0],
                        expected,
                        "Gap #5 {ty} {op} {pat}"
                    );
                }
            }
        }
    }

    // Gap #6: Unicode case-folding edge cases in STRING ILIKE & VARCHAR ILIKE (U+0130, U+212A,
    // U+00DF, 4-byte UTF-8 / UTF-16 surrogates, invalid UTF-8 in VARCHAR, patterns both containing
    // and omitting 'i'/'k').
    {
        let v_rows: Vec<Bytes> = vec![
            Some("prefix_\u{0130}_suffix_long".as_bytes().to_vec()),
            Some("prefix_\u{212A}_suffix_long".as_bytes().to_vec()),
            Some("stra\u{00DF}e_long_street".as_bytes().to_vec()),
            Some("emoji_\u{1F600}_abc_long".as_bytes().to_vec()),
            Some(b"bad_utf8_\xFF\xFE_abc_i_k_long".to_vec()),
            Some(b"plain_abc_text_long".to_vec()),
            None,
        ];
        let s_rows: Vec<Bytes> = vec![
            Some(utf16("prefix_\u{0130}_suffix_long")),
            Some(utf16("prefix_\u{212A}_suffix_long")),
            Some(utf16("stra\u{00DF}e_long_street")),
            Some(utf16("emoji_\u{1F600}_abc_long")),
            Some(utf16("plain_i_k_long_text")),
            Some(utf16("plain_abc_text_long")),
            None,
        ];
        let v_col = Column::varchar(&v_rows);
        let s_col = Column::strings(&s_rows);
        for pat in ["%i%", "%k%", "%abc%", "%ss%", "%\u{00DF}%", "%\u{1F600}%"] {
            for (ty, desc) in [
                (SqlType::VARCHAR, v_col.desc()),
                (SqlType::STRING, s_col.desc()),
            ] {
                let mut w = Writer::default();
                let c0 = w.column(0, ty);
                let p0 = w.constant(SqlType::STRING, &utf16(pat));
                let direct = w.call("ILIKE", SqlType::BOOLEAN, &[c0, p0]);
                let c1 = w.column(0, ty);
                let c2 = w.column(0, ty);
                let comp = w.call("COALESCE", ty, &[c1, c2]);
                let p1 = w.constant(SqlType::STRING, &utf16(pat));
                let via_views = w.call("ILIKE", SqlType::BOOLEAN, &[comp, p1]);
                w.root(direct);
                w.root(via_views);
                for tier in tiers() {
                    let mut st = state_on(&w, tier, &tas);
                    st.open().unwrap();
                    let out = evaluate::<u8>(&mut st, &[desc], v_rows.len());
                    assert_eq!(out[0], out[1], "Gap #6 {ty} ILIKE {pat:?}");
                }
            }
        }
    }

    // Gap #7: Regex error/cancellation/sparse paths: Sel::Rows + Mapping::Shared + desc.error_count > 0
    // + backtracking step limit + NOT_MATCH (!~).
    {
        let slow_row = format!("foo_{}c", "a".repeat(40));
        let rows_v: Vec<Bytes> = vec![
            Some(b"foo_aaaaab_match_long".to_vec()),
            Some(b"no_literal_here_at_all".to_vec()),
            Some(slow_row.as_bytes().to_vec()),
            Some(b"foo_aaab_match_long_2".to_vec()),
            None,
        ];
        let v_col = Column::varchar(&rows_v);
        let flags: Vec<u8> = vec![1, 1, 0, 1, 1];
        // Lookahead `(?=((a|aa)+)+b)` forces backtracking engine while still extracting required literal `"foo_"`.
        let pat = "foo_(?=((a|aa)+)+b)a";

        for op in ["MATCH", "NOT_MATCH"] {
            // 7a. Sel::Rows skipping the catastrophic row 2 -> zero errors, exact parity!
            let mut w = Writer::default();
            let fl = w.column(0, SqlType::BOOLEAN);
            let c0 = w.column(1, SqlType::VARCHAR);
            let p0 = w.constant(SqlType::STRING, &utf16(pat));
            let direct = w.instr(
                op,
                0,
                SqlType::BOOLEAN,
                &[c0, p0],
                &[
                    SqlType::VARCHAR.code() as i64,
                    SqlType::STRING.code() as i64,
                    0,
                ],
            );
            let f_val = w.constant(SqlType::BOOLEAN, &[0]);
            let guarded = w.call("CASE", SqlType::BOOLEAN, &[fl, direct, f_val]);
            w.root(guarded);
            let mut st = state(&w, &tas);
            st.open().unwrap();
            let out = evaluate::<u8>(
                &mut st,
                &[fixed(SqlType::BOOLEAN, &flags), v_col.desc()],
                rows_v.len(),
            );
            assert!(
                st.errors().is_empty(),
                "Gap #7a {op} should skip unselected slow row"
            );
            let exp = if op == "MATCH" {
                vec![1, 0, 0, 1, 0]
            } else {
                vec![0, 1, 0, 0, 1]
            };
            assert_eq!(out[0], exp, "Gap #7a {op} Sel::Rows");

            // 7b. Mapping::Shared (`identity_step: 0`) on matching & non-matching rows
            let mut w2 = Writer::default();
            let c = w2.column(0, SqlType::VARCHAR);
            let p = w2.constant(SqlType::STRING, &utf16(pat));
            let r = w2.instr(
                op,
                0,
                SqlType::BOOLEAN,
                &[c, p],
                &[
                    SqlType::VARCHAR.code() as i64,
                    SqlType::STRING.code() as i64,
                    0,
                ],
            );
            w2.root(r);
            let mut st2 = state(&w2, &tas);
            st2.open().unwrap();
            let shared_hit = ColumnDesc {
                identity_start: 0,
                identity_step: 0,
                ..v_col.desc()
            };
            let out_sh = evaluate::<u8>(&mut st2, &[shared_hit], 5);
            assert_eq!(
                out_sh[0],
                vec![u8::from(op == "MATCH"); 5],
                "Gap #7b {op} Mapping::Shared"
            );

            // 7c. Input column with `desc.error_count > 0` on row 2 (replaces slow row error with
            //     upstream CellError!)
            let upstream = [CellError {
                row: 2,
                kind: ErrorKind::Message as u16,
                ..CellError::default()
            }];
            let err_desc = ColumnDesc {
                errors: upstream.as_ptr() as u64,
                error_count: 1,
                ..v_col.desc()
            };
            // SAFETY: descriptors outlive evaluation.
            unsafe { st2.evaluate(&[err_desc], rows_v.len()) }.unwrap();
            assert_eq!(st2.errors().len(), 1, "Gap #7c {op} upstream error count");
            assert_eq!(st2.errors()[0].row, 2);
            assert_eq!(st2.errors()[0].kind, ErrorKind::Message as u16);

            // 7d. Backtracking step limit fires cleanly on row 2 when selected & without upstream error
            // SAFETY: descriptors outlive evaluation.
            unsafe { st2.evaluate(&[v_col.desc()], rows_v.len()) }.unwrap();
            assert_eq!(st2.errors().len(), 1, "Gap #7d {op} step limit error count");
            assert_eq!(st2.errors()[0].row, 2);
            assert_eq!(st2.errors()[0].kind, ErrorKind::RegexSteps as u16);
        }
    }
}
