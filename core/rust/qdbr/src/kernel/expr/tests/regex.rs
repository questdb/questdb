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

//! MATCH, NOT_MATCH and REGEXP_REPLACE: operands, selections and failures.
//! `ops/regex/tests.rs` has the matches themselves, and Java's differential
//! test compares both with its kernels.

use super::layouts::{read, utf16, Bytes, Column};
use super::*;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

const CALL: i64 = 7;
const PATTERN: i64 = 25;
const REPLACEMENT: i64 = 31;

/// A constant or a bind variable of `slot` that holds `text`.
fn argument(w: &mut Writer, text: Option<&str>, slot: Option<u32>) -> u16 {
    match (text, slot) {
        (_, Some(slot)) => w.bind(slot, SqlType::STRING),
        (Some(text), None) => w.constant(SqlType::STRING, &utf16(text)),
        (None, None) => w.null(SqlType::STRING),
    }
}

/// `COLUMN name pattern` of a column of `ty`.
fn matches(name: &str, ty: SqlType, pattern: Option<&str>, is_bind: bool) -> Writer {
    let mut w = Writer::default();
    let value = w.column(0, ty);
    let pattern = argument(&mut w, pattern, is_bind.then_some(0));
    let imms = [ty.code() as i64, SqlType::STRING.code() as i64, PATTERN];
    let root = w.instr(name, 0, SqlType::BOOLEAN, &[value, pattern], &imms);
    w.root(root);
    w
}

/// `REGEXP_REPLACE(column, pattern, replacement)`, whose results may have
/// `max_length` units before a match.
fn replace(
    (ty, result): (SqlType, SqlType),
    pattern: Option<&str>,
    replacement: Option<&str>,
    is_bind: bool,
    max_length: i64,
) -> Writer {
    let mut w = Writer::default();
    let value = w.column(0, ty);
    let pattern = argument(&mut w, pattern, is_bind.then_some(0));
    let replacement = argument(&mut w, replacement, is_bind.then_some(1));
    let string = SqlType::STRING.code() as i64;
    let imms = [
        ty.code() as i64,
        string,
        string,
        max_length,
        CALL,
        PATTERN,
        REPLACEMENT,
    ];
    let root = w.instr(
        "REGEXP_REPLACE",
        0,
        result,
        &[value, pattern, replacement],
        &imms,
    );
    w.root(root);
    w
}

fn encode(text: Option<&str>, ty: SqlType) -> Bytes {
    text.map(|text| {
        if ty == SqlType::VARCHAR {
            text.as_bytes().to_vec()
        } else {
            utf16(text)
        }
    })
}

fn column(texts: &[Option<&str>], ty: SqlType) -> Column {
    let texts: Vec<Bytes> = texts.iter().map(|&text| encode(text, ty)).collect();
    if ty == SqlType::VARCHAR {
        Column::varchar(&texts)
    } else {
        Column::strings(&texts)
    }
}

/// A pattern, and what a text has when it matches.
type Rule = (&'static str, fn(&str) -> bool);

#[test]
fn a_match_is_that_of_the_rule_it_stands_for() {
    let rules: [Rule; 7] = [
        ("^ab", |text| text.starts_with("ab")),
        ("ab$", |text| text.ends_with("ab")),
        ("b.*a", |text| {
            text.find('b').is_some_and(|at| text[at..].contains('a'))
        }),
        ("^[^b\u{e9}]*$", |text| !text.contains(['b', '\u{e9}'])),
        // these take the other matcher
        ("^(?!ab)", |text| !text.starts_with("ab")),
        (r"(.)\1", |text| {
            let chars: Vec<char> = text.chars().collect();
            chars.windows(2).any(|pair| pair[0] == pair[1])
        }),
        (r"^a*+[^a]", |text| !text.trim_start_matches('a').is_empty()),
    ];
    let mut texts = vec![None, Some(String::new())];
    for a in ["a", "ab", "b", "\u{e9}", "\u{1f600}"] {
        for b in ["", "a", "bb", "\u{e9}", "\u{1f600}b"] {
            for c in ["", "ab", "ba", "\u{1f600}"] {
                texts.push(Some(format!("{a}{b}{c}")));
            }
        }
    }
    let texts: Vec<Option<&str>> = texts.iter().map(Option::as_deref).collect();
    let tas = TestAllocatorState::new();
    for ty in [SqlType::VARCHAR, SqlType::STRING] {
        let column = column(&texts, ty);
        for (pattern, rule) in rules {
            for (name, is_negated) in [("MATCH", false), ("NOT_MATCH", true)] {
                // a NULL is no match
                let expected: Vec<u8> = texts
                    .iter()
                    .map(|text| (text.is_some_and(rule) != is_negated) as u8)
                    .collect();
                for (tier, is_bind) in tiers().into_iter().flat_map(|t| [(t, false), (t, true)]) {
                    let mut s = slotted_on(&matches(name, ty, Some(pattern), is_bind), tier, &tas);
                    if is_bind {
                        s.bind_value(0, Some(&utf16(pattern)));
                    }
                    s.open().unwrap();
                    let out = evaluate::<u8>(&mut s, &[column.desc()], texts.len());
                    assert_eq!(out, [&*expected], "{ty} {name} {pattern} {is_bind}");
                }
            }
        }
    }
}

#[test]
fn a_char_matches_a_text_that_has_it() {
    let tas = TestAllocatorState::new();
    let long = "x".repeat(40);
    let texts = [
        None,
        Some(""),
        Some("a"),
        Some("\u{161}"),
        Some(&*long),
        Some(&*format!("{long}a")),
        Some(&*format!("{}a{long}", &long[..15])),
    ];
    for (name, expected) in [
        ("MATCH", [0, 0, 1, 0, 0, 1, 1]),
        ("NOT_MATCH", [0, 1, 0, 1, 1, 0, 0]),
    ] {
        let mut w = Writer::default();
        let value = w.column(0, SqlType::STRING);
        // U+0161 has the low byte of the letter
        let char = w.constant(SqlType::CHAR, &(b'a' as u16).to_le_bytes());
        let root = w.call(name, SqlType::BOOLEAN, &[value, char]);
        w.root(root);
        for tier in tiers() {
            let mut s = state_on(&w, tier, &tas);
            s.open().unwrap();
            let column = column(&texts, SqlType::STRING);
            let out = evaluate::<u8>(&mut s, &[column.desc()], texts.len());
            assert_eq!(out, [expected], "{name}");
        }
    }
}

#[test]
fn a_null_pattern_matches_nothing_and_reads_no_value() {
    let tas = TestAllocatorState::new();
    let texts = Column::strings(&[Some(utf16("a")), None]);
    for name in ["MATCH", "NOT_MATCH"] {
        let mut w = Writer::default();
        let (text, from, len) = (w.column(0, SqlType::STRING), w.int(5), w.int(-1));
        // fails on every row that has a text
        let value = w.call("SUBSTRING", SqlType::STRING, &[text, from, len]);
        let pattern = w.bind(0, SqlType::STRING);
        let string = SqlType::STRING.code() as i64;
        let imms = [string, string, PATTERN];
        let root = w.instr(name, 0, SqlType::BOOLEAN, &[value, pattern], &imms);
        w.root(root);
        let mut s = slotted(&w, &tas);
        for (pattern, failures) in [(None, 0), (Some(""), 1), (None, 0)] {
            s.bind_value(0, pattern.map(utf16).as_deref());
            s.open().unwrap();
            let out = evaluate::<u8>(&mut s, &[texts.desc()], 2);
            assert_eq!(s.errors().len(), failures, "{name} {pattern:?}");
            let is_negated = name == "NOT_MATCH" && pattern.is_some();
            assert_eq!(out[0][1], is_negated as u8, "{name} {pattern:?}");
        }
    }
}

#[test]
fn a_malformed_pattern_fails_the_execution() {
    let tas = TestAllocatorState::new();
    let pattern = "\u{e9}(a";
    let string = (SqlType::STRING, SqlType::STRING);
    for is_bind in [false, true] {
        for w in [
            matches("MATCH", SqlType::VARCHAR, Some(pattern), is_bind),
            replace(string, Some(pattern), Some("$9"), is_bind, 100),
            // Java compiles the pattern before it looks at the replacement
            replace(string, Some(pattern), None, true, 100),
        ] {
            let mut s = slotted(&w, &tas);
            // the replacement is NULL, or the pattern of the last one was
            s.bind_value(0, Some(&utf16(pattern)));
            s.bind_value(1, None);
            s.open().unwrap();
            let [error] = s.errors() else {
                panic!("{:?}", s.errors())
            };
            assert_eq!(error.kind, ErrorKind::RegexSyntax as u16);
            assert_eq!((error.a, error.b), (PATTERN, 3));
            assert_eq!(error.c, "Unclosed group".len() as i64);
            let told = format!("Unclosed group{pattern}");
            // SAFETY: the data lasts until the state opens again.
            assert_eq!(unsafe { error.data() }, utf16(&told));
        }
    }
}

#[test]
fn replacements_put_groups_and_literals_together() {
    let texts = [
        None,
        Some(""),
        Some("ab-ab"),
        Some("\u{1f600}ab"),
        Some("b"),
    ];
    let tas = TestAllocatorState::new();
    for (pattern, replacement, expected) in [
        ("(a)(b)?", "[$2$1]", ["", "[ba]-[ba]", "\u{1f600}[ba]", "b"]),
        ("(a)|b", "<$1>", ["", "<a><>-<a><>", "\u{1f600}<a><>", "<>"]),
        // an empty match
        ("$", ".", [".", "ab-ab.", "\u{1f600}ab.", "b."]),
        ("b", "", ["", "a-a", "\u{1f600}a", ""]),
        ("ab$", r"\$0\\", ["", r"ab-$0\", "\u{1f600}$0\\", "b"]),
        ("(?<x>a)b", "${x}$0", ["", "aab-aab", "\u{1f600}aab", "b"]),
        // the longest number that is a group
        ("(a)", "$12", ["", "a2b-a2b", "\u{1f600}a2b", "b"]),
        // the other matcher
        ("(?=(a))a", "$1$1", ["", "aab-aab", "\u{1f600}aab", "b"]),
        // the group that stands for the whole text
        ("^(.*)b$", "$1", ["", "ab-a", "\u{1f600}a", ""]),
        ("^(x)?.*$", "$1", ["", "", "", ""]),
    ] {
        let expected: Vec<Bytes> = std::iter::once(None)
            .chain(expected.map(Some))
            .map(|text| encode(text, SqlType::STRING))
            .collect();
        for ty in [SqlType::VARCHAR, SqlType::STRING] {
            for is_bind in [false, true] {
                let types = (ty, SqlType::STRING);
                let w = replace(types, Some(pattern), Some(replacement), is_bind, 1_000);
                let mut s = slotted(&w, &tas);
                if is_bind {
                    s.bind_value(0, Some(&utf16(pattern)));
                    s.bind_value(1, Some(&utf16(replacement)));
                }
                s.open().unwrap();
                let column = column(&texts, ty);
                // SAFETY: the column outlives the evaluation.
                unsafe { s.evaluate(&[column.desc()], texts.len()) }.unwrap();
                assert!(s.errors().is_empty());
                let out = read(&s.outputs()[0], texts.len());
                assert_eq!(out, expected, "{ty} {pattern} {replacement} {is_bind}");
            }
        }
    }
}

#[test]
fn a_group_of_bytes_is_a_varchar() {
    let tas = TestAllocatorState::new();
    // the pattern sees each byte as a character, so it can cut one
    let texts = ["\u{e9}a", "ab", "\u{e9}"].map(|text| Some(text.as_bytes().to_vec()));
    for (pattern, expected) in [
        ("^.(.*)$", [&b"\xa9a"[..], b"b", b"\xa9"]),
        ("^([^a]+)a$", [b"\xc3\xa9", b"ab", b"\xc3\xa9"]),
        // the other matcher
        ("^(?>(.)).*$", [b"\xc3", b"a", b"\xc3"]),
    ] {
        let types = (SqlType::VARCHAR, SqlType::VARCHAR);
        let mut s = state(&replace(types, Some(pattern), Some("$1"), false, 100), &tas);
        s.open().unwrap();
        let column = Column::varchar(&texts);
        // SAFETY: the column outlives the evaluation.
        unsafe { s.evaluate(&[column.desc()], 3) }.unwrap();
        let out = read(&s.outputs()[0], 3);
        assert_eq!(out, expected.map(|text| Some(text.to_vec())), "{pattern}");
    }
}

#[test]
fn a_missing_group_fails_the_execution() {
    let tas = TestAllocatorState::new();
    for result in [SqlType::VARCHAR, SqlType::STRING] {
        let types = (SqlType::VARCHAR, result);
        let mut s = state(&replace(types, Some("^(a)$"), Some("$2"), false, 100), &tas);
        s.open().unwrap();
        assert_eq!(s.errors().len(), 1);
        let error = s.errors()[0];
        assert_eq!(error.kind, ErrorKind::RegexGroup as u16);
        assert_eq!((error.a, error.b), (REPLACEMENT, 2));
    }
}

#[test]
fn a_malformed_replacement_fails_the_rows_that_match() {
    let tas = TestAllocatorState::new();
    let texts = column(&[Some("b"), Some("a"), None, Some("ba")], SqlType::STRING);
    for (replacement, message) in [
        ("$", "Illegal group reference: group index is missing"),
        ("$x", "Illegal group reference"),
        ("$2", "No group 2"),
        ("x\\", "character to be escaped is missing"),
        ("${", "named capturing group has 0 length name"),
        ("${g", "named capturing group is missing trailing '}'"),
        (
            "${1}",
            "capturing group name {1} starts with digit character",
        ),
        ("${h}", "No group with name {h}"),
    ] {
        let types = (SqlType::STRING, SqlType::STRING);
        let w = replace(types, Some("(?<g>a)"), Some(replacement), false, 100);
        let mut s = state(&w, &tas);
        s.open().unwrap();
        // SAFETY: the column outlives the evaluation.
        unsafe { s.evaluate(&[texts.desc()], 4) }.unwrap();
        let rows: Vec<u32> = s.errors().iter().map(|error| error.row).collect();
        assert_eq!(rows, [1, 3], "{replacement}");
        for error in s.errors() {
            assert_eq!(error.kind, ErrorKind::ReplaceFailed as u16);
            assert_eq!(error.a, CALL);
            // SAFETY: the data lasts until the next evaluation.
            assert_eq!(unsafe { error.data() }, utf16(message));
        }
        assert_eq!(read(&s.outputs()[0], 4)[0], Some(utf16("b")));
    }
}

#[test]
fn a_result_may_pass_its_limit_with_the_last_match_alone() {
    let tas = TestAllocatorState::new();
    let texts = column(&[Some("aa"), Some("aaa"), Some("aaaa")], SqlType::VARCHAR);
    let types = (SqlType::VARCHAR, SqlType::STRING);
    let mut s = state(&replace(types, Some("a"), Some("xyz"), false, 6), &tas);
    s.open().unwrap();
    // SAFETY: the column outlives the evaluation.
    unsafe { s.evaluate(&[texts.desc()], 3) }.unwrap();
    assert_eq!(s.errors().len(), 1);
    let error = s.errors()[0];
    assert_eq!((error.row, error.a), (2, 6));
    assert_eq!(error.kind, ErrorKind::ReplaceLength as u16);
    let out = read(&s.outputs()[0], 3);
    assert_eq!(out[1], Some(utf16("xyzxyzxyz")));
    // the limit itself is no error, one more is
    let texts = column(&[Some("aaaaaaa"), Some("aaaaaaaa")], SqlType::VARCHAR);
    let mut s = state(&replace(types, Some("a"), Some("x"), false, 6), &tas);
    s.open().unwrap();
    // SAFETY: the column outlives the evaluation.
    unsafe { s.evaluate(&[texts.desc()], 2) }.unwrap();
    let rows: Vec<_> = s.errors().iter().map(|error| error.row).collect();
    assert_eq!(rows, [1]);
    assert_eq!(read(&s.outputs()[0], 2)[0], Some(utf16("xxxxxxx")));
}

#[test]
fn a_match_without_an_end_ends_the_batch() {
    let tas = TestAllocatorState::new();
    let hostile = "a".repeat(40);
    // each a doubles the ways to match
    let pattern = "(?=((a|aa)+)+b)a";
    let texts = [Some("aab"), Some(&*hostile), Some("b"), Some("ab")];
    for ty in [SqlType::VARCHAR, SqlType::STRING] {
        let texts = column(&texts, ty);
        let mut s = state(&matches("MATCH", ty, Some(pattern), false), &tas);
        s.open().unwrap();
        // each text has steps of its own
        for _ in 0..2 {
            let out = evaluate::<u8>(&mut s, &[texts.desc()], 4);
            assert_eq!(s.errors().len(), 1);
            let error = s.errors()[0];
            assert_eq!((error.row, error.kind), (1, ErrorKind::RegexSteps as u16));
            assert_eq!(s.values().completed_rows(4), 1);
            assert_eq!(out[0][0], 1);
        }
        let types = (ty, SqlType::STRING);
        let mut s = state(&replace(types, Some(pattern), Some("x"), false, 100), &tas);
        s.open().unwrap();
        // SAFETY: the column outlives the evaluation.
        unsafe { s.evaluate(&[texts.desc()], 4) }.unwrap();
        assert_eq!(s.errors().len(), 1);
        assert_eq!(s.errors()[0].kind, ErrorKind::RegexSteps as u16);
        assert_eq!(read(&s.outputs()[0], 4)[0], Some(utf16("xxb")));
    }
}

/// Backtracking takes a time exponential in the length of the text here, and an
/// automaton a linear one.
#[test]
fn a_text_that_backtracks_for_long_goes_to_the_automaton() {
    let xs = "x".repeat(64);
    let long = format!("\u{e9}{xs}y-");
    for ty in [SqlType::STRING, SqlType::VARCHAR] {
        let texts = [Some("xxy"), Some(&*xs), Some("axxxxyb"), None, Some(&*long)];
        let texts = column(&texts, ty);
        for (pattern, with, expected) in [
            (
                "(?:x+x+)+(y)",
                "<$1>",
                ["<y>", &*xs, "a<y>b", "", "\u{e9}<y>-"],
            ),
            ("^(?:x+x+)+(y)$", "$1", ["y", &*xs, "axxxxyb", "", &*long]),
        ] {
            let tas = TestAllocatorState::new();
            let w = replace(
                (ty, SqlType::STRING),
                Some(pattern),
                Some(with),
                false,
                1 << 20,
            );
            let mut s = state(&w, &tas);
            s.open().unwrap();
            // each batch starts anew
            for _ in 0..2 {
                // SAFETY: the column outlives the evaluation.
                unsafe { s.evaluate(&[texts.desc()], 5) }.unwrap();
                assert_eq!(s.errors().len(), 0, "{pattern}");
                let mut expected = expected.map(|text| Some(utf16(text)));
                expected[3] = None;
                assert_eq!(read(&s.outputs()[0], 5), expected, "{pattern}");
            }
        }
    }
}

#[test]
fn a_match_reads_the_selected_rows_alone() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let condition = w.column(0, SqlType::BOOLEAN);
    let text = w.column(1, SqlType::VARCHAR);
    // where the condition fails, the vector holds views of an earlier batch
    let text = w.call("CAST", SqlType::STRING, &[text]);
    let pattern = w.constant(SqlType::STRING, &utf16("prefix [0-6]$"));
    let string = SqlType::STRING.code() as i64;
    let imms = [string, string, PATTERN];
    let is_match = w.instr("MATCH", 0, SqlType::BOOLEAN, &[text, pattern], &imms);
    let case = w.call("CASE", SqlType::BOOLEAN, &[condition, is_match]);
    w.root(case);
    let mut s = state(&w, &tas);
    for (batch, step) in [1, 2, 7, 64, 3].into_iter().enumerate() {
        let rows = 200;
        let texts: Vec<Bytes> = (0..rows)
            .map(|row| Some(format!("a text past the prefix {}", (row + batch) % 10).into_bytes()))
            .collect();
        let column = Column::varchar(&texts);
        let flags: Vec<u8> = (0..rows).map(|row| (row % step == 0) as u8).collect();
        let columns = [fixed(SqlType::BOOLEAN, &flags), column.desc()];
        let expected: Vec<u8> = (0..rows)
            .map(|row| (row % step == 0 && (row + batch) % 10 < 7) as u8)
            .collect();
        assert_eq!(evaluate::<u8>(&mut s, &columns, rows), [expected]);
    }
}

#[test]
fn a_text_that_is_no_utf8_does_not_match() {
    let tas = TestAllocatorState::new();
    let texts = Column::varchar(&[Some(b"ab\xff".to_vec()), Some(b"ab".to_vec())]);
    // an automaton, and the other matcher
    for pattern in ["ab", "(?=ab)", "", "(?=)"] {
        for (name, expected) in [("MATCH", [0, 1]), ("NOT_MATCH", [1, 0])] {
            let mut s = state(&matches(name, SqlType::VARCHAR, Some(pattern), false), &tas);
            s.open().unwrap();
            let out = evaluate::<u8>(&mut s, &[texts.desc()], 2);
            assert_eq!(out, [expected], "{name} {pattern}");
        }
        let types = (SqlType::VARCHAR, SqlType::STRING);
        let mut s = state(&replace(types, Some(pattern), Some("x"), false, 100), &tas);
        s.open().unwrap();
        // SAFETY: the column outlives the evaluation.
        unsafe { s.evaluate(&[texts.desc()], 2) }.unwrap();
        assert!(s.errors().is_empty());
        let out = read(&s.outputs()[0], 2);
        assert!(out[0].is_none() && out[1].is_some(), "{pattern}");
    }
}

/// What `^https?://(?:www\.)?([^/]+)/.*$` takes out of the bytes of a text, or all of them.
fn host_of(text: &[u8]) -> &[u8] {
    let is_line = |rest: &[u8]| {
        let rest = rest
            .strip_suffix(b"\r\n")
            .or(rest.strip_suffix(b"\n"))
            .or(rest.strip_suffix(b"\r"))
            .unwrap_or(rest);
        !rest.contains(&b'\n') && !rest.contains(&b'\r')
    };
    let end_of = |text: &[u8]| {
        let end = text.iter().position(|&byte| byte == b'/')?;
        (end > 0 && is_line(&text[end + 1..])).then_some(end)
    };
    let Some(rest) = text
        .strip_prefix(b"https://")
        .or(text.strip_prefix(b"http://"))
    else {
        return text;
    };
    [rest.strip_prefix(b"www."), Some(rest)]
        .into_iter()
        .flatten()
        .find_map(|rest| Some(&rest[..end_of(rest)?]))
        .unwrap_or(text)
}

#[test]
fn a_host_is_what_a_plain_split_finds() {
    const PARTS: [&[u8]; 20] = [
        b"http://",
        b"https://",
        b"www.",
        b"example.com",
        b"/",
        b"/",
        b"/",
        b"a",
        b"a/path?with=a%20query&and=more#than-32-bytes",
        b"\n",
        b"\r",
        b"\r\n",
        b" ",
        b"\0",
        b"\x0B",
        "\u{e9}".as_bytes(),
        "\u{85}".as_bytes(),
        "\u{2028}".as_bytes(),
        "\u{1F600}".as_bytes(),
        b"\xFF",
    ];
    assert_eq!(host_of(b"http://www.a.b/c"), b"a.b");
    assert_eq!(host_of(b"https://www./c"), b"www.");
    assert_eq!(host_of(b"https:///c"), b"https:///c");
    let tas = TestAllocatorState::new();
    let mut random = StdRng::seed_from_u64(crate::kernel::test_seed());
    let mut texts: Vec<Bytes> = vec![None, Some(Vec::new())];
    while texts.len() < 3_000 {
        let mut text = PARTS[random.random_range(0..2)].to_vec();
        for _ in 0..random.random_range(0..7) {
            text.extend(PARTS[random.random_range(2..PARTS.len())]);
        }
        match random.random_range(0..10) {
            0 => texts.push(None),
            1 => texts.push(Some(text[random.random_range(0..=text.len())..].to_vec())),
            _ => texts.push(Some(text)),
        }
    }
    let expected: Vec<Bytes> = texts
        .iter()
        .map(|text| text.as_deref().map(|text| host_of(text).to_vec()))
        .collect();
    let types = (SqlType::VARCHAR, SqlType::VARCHAR);
    let pattern = r"^https?://(?:www\.)?([^/]+)/.*$";
    let w = replace(types, Some(pattern), Some("$1"), false, 1 << 20);
    for column in [Column::varchar(&texts), Column::slices(&texts)] {
        for tier in tiers() {
            let mut s = state_on(&w, tier, &tas);
            s.open().unwrap();
            // SAFETY: the column outlives the evaluation.
            unsafe { s.evaluate(&[column.desc()], texts.len()) }.unwrap();
            assert!(s.errors().is_empty());
            let out = read(&s.outputs()[0], texts.len());
            for (row, (out, expected)) in out.iter().zip(&expected).enumerate() {
                assert_eq!(out, expected, "{:?} on {}", texts[row], tier.isa().name());
            }
        }
    }
}

/// #9: Multi-needle Teddy prefilter (`~ 'a|b|c'`, exact & non-exact, negated `!~`, 1-char common
/// suffix like `alpha|beta|gamma`, invalid UTF-8) and `ByteSet::members` class-run prefilter
/// (`[0-9]{6}`, across 64-byte SIMD block & row boundaries) match the View-path oracle across all
/// SIMD tiers.
#[test]
fn wave4b_regex_multi_needle_and_class_run_all_tiers() {
    let tas = TestAllocatorState::new();
    let pad60 = "x".repeat(60);
    let pad61 = "x".repeat(61);
    let pad62 = "x".repeat(62);
    let pad63 = "x".repeat(63);
    let rows: Vec<Bytes> = vec![
        None,
        Some(Vec::new()),
        Some(b"alpha".to_vec()),                          // inlined exact hit
        Some(b"beta".to_vec()),                           // inlined
        Some(b"123456".to_vec()),                         // inlined 6-digit class run
        Some(b"12345".to_vec()),                          // inlined 5-digit miss
        Some(b"contains_special_and_more_text".to_vec()), // OOL multi hit
        Some(b"contains_requests_in_comment".to_vec()),   // OOL multi hit
        Some(b"contains_pending_flag_value".to_vec()),    // OOL multi hit
        Some(b"contains_alpha_gamma_beta".to_vec()),      // OOL 1-char suffix choice hit
        Some(b"ends_with_foo".to_vec()),                  // prefix overlap test
        Some(b"bar_starts_here".to_vec()),                // boundary foobar
        Some(b"only_fo".to_vec()),
        Some(b"obar_cross_row".to_vec()), // cross-row foobar -> miss
        Some(b"three_digits_123".to_vec()),
        Some(b"456_cross_row_digits".to_vec()), // 123 + 456 crosses row -> miss!
        Some(format!("{pad60}123456_tail").into_bytes()), // crosses 64B boundary at 60..66
        Some(format!("{pad61}987654_tail").into_bytes()), // crosses 64B boundary at 61..67
        Some(format!("{pad62}000000_tail").into_bytes()), // crosses 64B boundary at 62..68
        Some(format!("{pad63}555555_tail").into_bytes()), // crosses 64B boundary at 63..69
        Some(b"https://example.com/item/042719/view".to_vec()), // 6-digit run
        Some(b"https://example.com/item/04271/view".to_vec()), // 5-digit miss
        Some(b"abcdef1234_hex_run".to_vec()),
        Some(b"foobaz_seq_choice_hit".to_vec()), // `(foo|bar)baz`
        Some(b"bad_\xFF_special_123456_alpha".to_vec()), // invalid UTF-8 -> MUST NOT match!
        Some("utf8_\u{1F600}_alpha_123456".as_bytes().to_vec()), // valid UTF-8 non-ASCII -> MUST match!
    ];
    let col = Column::varchar(&rows);
    let sl_col = Column::slices(&rows);

    let cases: &[(&str, &str)] = &[
        ("MATCH", "special|requests|pending"),
        ("NOT_MATCH", "special|requests|pending"),
        ("MATCH", "alpha|beta|gamma"),
        ("NOT_MATCH", "alpha|beta|gamma"),
        ("MATCH", "foobar|foo"),
        ("MATCH", "(foo|bar)baz"),
        ("MATCH", "a|b"),
        ("MATCH", "[0-9]{6}"),
        ("NOT_MATCH", "[0-9]{6}"),
        ("MATCH", "[0-9]{6}_tail"),
        ("MATCH", "[a-f]{4}"),
    ];

    for &(op, pat) in cases {
        let mut w = Writer::default();
        let c0 = w.column(0, SqlType::VARCHAR);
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
        let c1 = w.column(0, SqlType::VARCHAR);
        let c2 = w.column(0, SqlType::VARCHAR);
        let comp = w.call("COALESCE", SqlType::VARCHAR, &[c1, c2]);
        let p1 = w.constant(SqlType::STRING, &utf16(pat));
        let oracle = w.instr(
            op,
            0,
            SqlType::BOOLEAN,
            &[comp, p1],
            &[
                SqlType::VARCHAR.code() as i64,
                SqlType::STRING.code() as i64,
                0,
            ],
        );
        w.root(direct);
        w.root(oracle);

        for tier in tiers() {
            let mut st = state_on(&w, tier, &tas);
            st.open().unwrap();
            let out = evaluate::<u8>(&mut st, &[col.desc()], rows.len());
            assert_eq!(out[0], out[1], "VARCHAR {op} {pat:?} on {tier:?}");
            // Invalid UTF-8 row (index 24) must match nothing (treated as NULL -> miss_val).
            let miss = u8::from(op == "NOT_MATCH");
            assert_eq!(
                out[0][24], miss,
                "invalid UTF-8 row must yield miss={miss} for {op} {pat:?}"
            );
            // Cross-row digit boundary rows (14 & 15) must NOT match `[0-9]{6}`.
            if pat == "[0-9]{6}" {
                assert_eq!(out[0][14], miss);
                assert_eq!(out[0][15], miss);
                assert_eq!(out[0][16], 1 - miss);
                assert_eq!(out[0][17], 1 - miss);
                assert_eq!(out[0][18], 1 - miss);
                assert_eq!(out[0][19], 1 - miss);
            }
            let out_sl = evaluate::<u8>(&mut st, &[sl_col.desc()], rows.len());
            assert_eq!(out_sl[0], out_sl[1], "SLICE {op} {pat:?} on {tier:?}");
        }
    }
}

/// P1-4 (`\D{2}` / `\W{2}` / `\S{2}` / `[^,]{2}` / lookaround on 2/3/4-byte UTF-8 emojis),
/// C5 (`^foo^bar`, `^foo\A`), and M2 (`^https?://www`, `^https`, `final$`, `final\z`,
/// `[0-9]{6}`, `/[0-9]{7}` across VARCHAR, SLICE, and STRING including invalid UTF-8 and `\n`).
#[test]
fn round2_regex_counted_emoji_anchored_and_class_run_layouts() {
    let tas = TestAllocatorState::new();

    // 1. P1-4: counted character classes must count Unicode codepoints, never UTF-16 code units.
    //    Single 4-byte emoji `'😔'` (2 UTF-16 units) must NOT match `\D{2}` / `\W{2}` / `\S{2}`.
    let emoji_rows: Vec<Bytes> = vec![
        Some("😔".as_bytes().to_vec()),
        Some("d丰😔".as_bytes().to_vec()),
        Some("😔😔".as_bytes().to_vec()),
        Some("a😔".as_bytes().to_vec()),
        Some("é😔".as_bytes().to_vec()),
        Some("a,😔".as_bytes().to_vec()),
        None,
    ];
    let vc_emoji = Column::varchar(&emoji_rows);
    let str_emoji = Column::strings(
        &emoji_rows
            .iter()
            .map(|r| r.as_deref().map(|b| utf16(std::str::from_utf8(b).unwrap())))
            .collect::<Vec<_>>(),
    );

    // `regexp_replace` tests (`REGEX_REPLACE`).
    let replace_cases: &[(&str, &[Option<&str>])] = &[
        (
            r"\D{2}",
            &[
                Some("😔"),
                Some("X😔"),
                Some("X"),
                Some("X"),
                Some("X"),
                Some("X😔"),
                None,
            ],
        ),
        (
            r"\W{2}",
            &[
                Some("😔"),
                Some("dX"),
                Some("X"),
                Some("a😔"),
                Some("X"),
                Some("aX"),
                None,
            ],
        ),
        (
            r"\S{2}",
            &[
                Some("😔"),
                Some("X😔"),
                Some("X"),
                Some("X"),
                Some("X"),
                Some("X😔"),
                None,
            ],
        ),
        (
            r"[^,]{2}",
            &[
                Some("😔"),
                Some("X😔"),
                Some("X"),
                Some("X"),
                Some("X"),
                Some("a,😔"),
                None,
            ],
        ),
    ];
    for &(pat, expected_strs) in replace_cases {
        let expected: Vec<Bytes> = expected_strs.iter().map(|opt| opt.map(utf16)).collect();
        for &(col_ty, desc) in &[
            (SqlType::VARCHAR, vc_emoji.desc()),
            (SqlType::STRING, str_emoji.desc()),
        ] {
            let w = replace((col_ty, SqlType::STRING), Some(pat), Some("X"), false, 1024);
            for tier in tiers() {
                let mut st = state_on(&w, tier, &tas);
                st.open().unwrap();
                // SAFETY: `vc_emoji`/`str_emoji` stay alive through `evaluate`.
                unsafe { st.evaluate(&[desc], emoji_rows.len()) }.unwrap();
                let actual = read(&st.outputs()[0], emoji_rows.len());
                assert_eq!(
                    actual, expected,
                    "REGEXP_REPLACE({col_ty:?}) {pat:?} on {tier:?}"
                );
            }
        }
    }

    // Lookaround match (`~ '^\D{2}(?!x)'`) on `'😔'` must be false, on `'😔😔'` true.
    {
        let mut w = Writer::default();
        let c = w.column(0, SqlType::VARCHAR);
        let p = w.constant(SqlType::STRING, &utf16(r"^\D{2}(?!x)"));
        let expr = w.instr(
            "MATCH",
            0,
            SqlType::BOOLEAN,
            &[c, p],
            &[
                SqlType::VARCHAR.code() as i64,
                SqlType::STRING.code() as i64,
                0,
            ],
        );
        w.root(expr);
        for tier in tiers() {
            let mut st = state_on(&w, tier, &tas);
            st.open().unwrap();
            let out = evaluate::<u8>(&mut st, &[vc_emoji.desc()], emoji_rows.len());
            assert_eq!(out[0], [0, 1, 1, 1, 1, 1, 0], "lookaround on {tier:?}");
        }
    }
    let _ = str_emoji;

    // 2. C5 (`^foo^bar`, `^foo\A`) and M2 (`^https?://www`, `^https`, `final$`, `final\z`,
    //    `[0-9]{6}`, `/[0-9]{7}`) across VARCHAR, VARCHAR_SLICE, and STRING.
    let m2_rows: Vec<Bytes> = vec![
        None,
        Some(b"".to_vec()),
        Some(b"http://www.example.com/1234567".to_vec()),
        Some(b"https://www.example.com/item/7654321/view".to_vec()),
        Some(b"https://api.example.com/final".to_vec()),
        Some(b"https://api.example.com/final\n".to_vec()),
        Some(b"prefix_https://www.example.com".to_vec()),
        Some(b"foo".to_vec()),
        Some(b"foobar".to_vec()),
        Some(b"no_slash_1234567".to_vec()),
        Some(b"has_slash_/1234567_ok".to_vec()),
        Some(b"short_slash_/123456_no".to_vec()),
        Some(b"bad_\xFF_https://www_1234567_final".to_vec()), // invalid UTF-8 -> miss
        Some("https://www.utf8_é_/9876543_final".as_bytes().to_vec()),
    ];
    let vc_m2 = Column::varchar(&m2_rows);
    let sl_m2 = Column::slices(&m2_rows);
    let str_m2_vals: Vec<Bytes> = m2_rows
        .iter()
        .map(|r| {
            r.as_deref()
                .and_then(|b| std::str::from_utf8(b).ok())
                .map(utf16)
        })
        .collect();
    let str_m2 = Column::strings(&str_m2_vals);

    let m2_cases: &[(&str, &str)] = &[
        ("MATCH", "^foo^bar"),
        ("MATCH", r"^foo\A"),
        ("MATCH", "^https?://www"),
        ("NOT_MATCH", "^https?://www"),
        ("MATCH", "^https"),
        ("MATCH", "^http://|^https://"),
        ("MATCH", "final$"),
        ("MATCH", r"final\z"),
        ("MATCH", "[0-9]{6}"),
        ("MATCH", "/[0-9]{7}"),
        ("NOT_MATCH", "/[0-9]{7}"),
    ];
    for &(op, pat) in m2_cases {
        for &(col_ty, desc) in &[
            (SqlType::VARCHAR, vc_m2.desc()),
            (SqlType::VARCHAR, sl_m2.desc()),
            (SqlType::STRING, str_m2.desc()),
        ] {
            let mut w = Writer::default();
            let c0 = w.column(0, col_ty);
            let p0 = w.constant(SqlType::STRING, &utf16(pat));
            let direct = w.instr(
                op,
                0,
                SqlType::BOOLEAN,
                &[c0, p0],
                &[col_ty.code() as i64, SqlType::STRING.code() as i64, 0],
            );
            // Force computed non-direct oracle via COALESCE(col, col).
            let c1 = w.column(0, col_ty);
            let c2 = w.column(0, col_ty);
            let comp = w.call("COALESCE", col_ty, &[c1, c2]);
            let p1 = w.constant(SqlType::STRING, &utf16(pat));
            let oracle = w.instr(
                op,
                0,
                SqlType::BOOLEAN,
                &[comp, p1],
                &[col_ty.code() as i64, SqlType::STRING.code() as i64, 0],
            );
            w.root(direct);
            w.root(oracle);
            for tier in tiers() {
                let mut st = state_on(&w, tier, &tas);
                st.open().unwrap();
                let out = evaluate::<u8>(&mut st, &[desc], m2_rows.len());
                assert_eq!(out[0], out[1], "{col_ty:?} {op} {pat:?} on {tier:?}");
                if pat == "^foo^bar" || pat == r"^foo\A" {
                    assert!(
                        out[0].iter().all(|&b| b == 0),
                        "C5 {pat:?} must match zero rows, got {:?}",
                        out[0]
                    );
                }
            }
        }
    }
}
