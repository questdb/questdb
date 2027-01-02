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

//! The regular expressions against tables that Java printed: `java.util.regex`
//! of JDK 25 is what the matchers imitate. A differential test on the Java side
//! compares random patterns and texts.

use super::automaton::{Form, Goal};
use super::machine::{Machine, OutOfSteps};
use super::matcher::{compile, Group, Matcher, Regex, Source, Subject};
use super::program::Program;
use super::scan::ByteSet;
use super::syntax::{Names, Node, ParseError, Tree};
use super::text::{Bytes, Text, Units};
use crate::allocator::TestAllocatorState;
use crate::kernel::expr::services::Services;
#[cfg(unix)]
use crate::kernel::fixtures::Guarded;
use crate::kernel::simd::{dispatch, Isa, Simd, SimdTask, Tier};
use crate::kernel::test_seed;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

type Unit = [u8; 2];

fn units(text: &str) -> Vec<Unit> {
    text.encode_utf16().map(u16::to_le_bytes).collect()
}

fn tree(pattern: &str) -> Tree {
    compile(&units(pattern), &Names::new()).unwrap_or_else(|e| panic!("{pattern}: {e:?}"))
}

/// The matches of a pattern in a text, each with its groups, as [`MATCHES`]
/// has them.
#[derive(Default)]
struct Spans(String);

impl Spans {
    fn push(&mut self, groups: impl Iterator<Item = Option<(usize, usize)>>) {
        if !self.0.is_empty() {
            self.0.push(' ');
        }
        for (index, group) in groups.enumerate() {
            if index > 0 {
                self.0.push(',');
            }
            if let Some((start, end)) = group {
                self.0.push_str(&format!("{start}-{end}"));
            }
        }
    }
}

fn tiers() -> impl Iterator<Item = Tier> {
    Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok())
}

/// The matches that the machine finds on every tier, and also with its stack for a pattern
/// that needs none.
fn run_machine(tree: &Tree, text: impl Text, steps: u64) -> Result<String, OutOfSteps> {
    let mut program = Program::new(tree);
    let expected = find_all(tree, &program, text, steps, Tier::detect());
    let check = |program: &Program| {
        for tier in tiers() {
            let actual = find_all(tree, program, text, steps, tier);
            assert_eq!(actual, expected, "{}", tier.isa().name());
        }
    };
    check(&program);
    if program.direct.take().is_some() {
        check(&program);
    }
    expected
}

fn find_all(
    tree: &Tree,
    program: &Program,
    text: impl Text,
    steps: u64,
    tier: Tier,
) -> Result<String, OutOfSteps> {
    let tas = TestAllocatorState::new();
    let mut machine = Machine::new(&tas.allocator());
    machine.allow(steps);
    machine.reset(text.len(), false);
    let mut spans = Spans::default();
    let mut from = 0;
    while machine.find(tier, program, text, from).unwrap()? {
        spans.push((0..=tree.group_count).map(|group| machine.group(group)));
        let (start, end) = machine.group(0).unwrap();
        from = end + (start == end) as usize;
    }
    Ok(spans.0)
}

/// The matches that a batch finds with the engine it starts with, or with the
/// automaton, where the pattern and the text allow one, and whether it ran. The
/// positions are those of units.
fn run_matcher(
    tree: &Tree,
    subject: Subject,
    groups: &[u32],
    runs_automaton: bool,
) -> Result<(String, bool), OutOfSteps> {
    let tas = TestAllocatorState::new();
    let regex = Regex::new(tree, Goal::Find(groups), Form::Chars, &tas.allocator()).unwrap();
    let mut matcher = Matcher::new(&regex);
    matcher.begin(&regex, Tier::detect());
    let is_automaton = runs_automaton && matcher.run_automaton(&regex);
    let mut matches = matcher.open(&regex, subject).unwrap().unwrap();
    let source = matches.source();
    let unit = |at: usize| match source {
        Source::Units(_) => at,
        Source::Bytes(text) => units(std::str::from_utf8(&text[..at]).unwrap()).len(),
    };
    let mut spans = Spans::default();
    while matches.next().unwrap()? {
        let whole = Group { index: 0, place: 0 };
        let groups = groups
            .iter()
            .zip(1..)
            .map(|(&index, place)| Group { index, place });
        let groups = std::iter::once(whole).chain(groups);
        spans.push(groups.map(|group| {
            let (start, end) = matches.span(group)?;
            Some((unit(start), unit(end)))
        }));
    }
    Ok((spans.0, is_automaton && matches!(source, Source::Bytes(_))))
}

fn test(tree: &Tree, text: &[Unit]) -> bool {
    let tas = TestAllocatorState::new();
    let regex = Regex::new(tree, Goal::Test, Form::Chars, &tas.allocator()).unwrap();
    let mut matcher = Matcher::new(&regex);
    matcher.begin(&regex, Tier::detect());
    let mut test = |subject| {
        let is_match = matcher.test(&regex, subject).unwrap().unwrap();
        // the table of a small pattern agrees with the other engines
        let expected = matcher.open_and_test(&regex, subject).unwrap().unwrap();
        assert_eq!(is_match, expected, "{subject:?}");
        is_match
    };
    let is_match = test(Subject::Utf16(text, false));
    let chars = char::decode_utf16(text.iter().map(|&unit| u16::from_le_bytes(unit)));
    if let Ok(text) = chars.collect::<Result<String, _>>() {
        assert_eq!(test(Subject::Utf8(text.as_bytes(), false)), is_match);
    }
    is_match
}

#[test]
fn matches_are_those_of_java() {
    let mut automatons = 0;
    for (pattern, text, expected) in MATCHES {
        let tree = tree(pattern);
        let text = units(text);
        let groups: Vec<u32> = (1..=tree.group_count).collect();
        assert_eq!(
            run_machine(&tree, Units(&text), 1 << 20).unwrap(),
            expected,
            "machine {pattern}"
        );
        let wholes: Vec<&str> = expected
            .split(' ')
            .map(|groups| groups.split(',').next().unwrap())
            .collect();
        let wholes = wholes.join(" ");
        let subject = Subject::Utf16(&text, false);
        for runs_automaton in [false, true] {
            // an automaton runs more patterns when nobody asks for the groups
            for (groups, expected) in [(&*groups, expected), (&[], &*wholes)] {
                match run_matcher(&tree, subject, groups, runs_automaton) {
                    Ok((actual, is_automaton)) => {
                        assert_eq!(actual, expected, "{groups:?} of {pattern}");
                        automatons += is_automaton as usize;
                    }
                    // the few steps of a trial
                    Err(OutOfSteps) => assert!(!runs_automaton, "{pattern}"),
                }
            }
        }
        assert_eq!(
            test(&tree, &text),
            !expected.is_empty(),
            "test of {pattern}"
        );
    }
    assert!(automatons > MATCHES.len() / 3, "{automatons}");
}

/// The automaton steps through each character, and the machine through blocks
/// of them, so they check each other.
#[test]
fn engines_agree_on_long_texts() {
    const PATTERNS: [&str; 27] = [
        r"^https?://(?:www\.)?([^/]+)/.*$",
        "([a-m]+)([n-z]*)",
        "([^/]*)/",
        "(.*)/(.*)",
        "(.*?)/(.*?)a",
        r"(\w+)\W+(\w+)",
        "[0-9]+",
        "/[^/]*$",
        "([a-c]{2,20})([a-z]{0,17})",
        "(www|com|/)(.?)",
        "[^a-z/.:]+",
        "ab|/a",
        "([a-z/]+)a([a-z/]+)",
        "\u{e9}+",
        "[a-z\u{e9}]+/",
        // the ranges of the first are too many for a vector
        "[acegikmoqsuwy]+(/|\u{20ac})",
        "([!-/:-@a-z]*)[0-9]",
        "(a)(?:b|c)*(/)?",
        // one run, whose set has all the other characters, or none
        "([^/]+)",
        "([a-z9]+)",
        r"\w+",
        // one character, whose set is the same, or has some of the others
        "a",
        "[0-9]",
        "([^a-z])",
        ".",
        "\u{e9}",
        "[a\u{20ac}]",
    ];
    const PARTS: [&str; 13] = [
        "https://",
        "http://",
        "www.",
        "/",
        "a",
        "abcabcabc",
        "defghijklmnopqrstuvwxyz",
        "9",
        "0123456789",
        ".com",
        "\u{e9}",
        "\u{20ac}",
        "\u{1F600}",
    ];
    let mut seed = 42u64;
    let mut next = |bound: usize| {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (seed >> 33) as usize % bound
    };
    for pattern in PATTERNS {
        let tree = tree(pattern);
        let groups: Vec<u32> = (1..=tree.group_count).collect();
        for round in 0..200 {
            // half of the texts are ASCII
            let parts = if round % 2 == 0 {
                PARTS.len()
            } else {
                PARTS.len() - 3
            };
            let text: String = (0..next(12)).map(|_| PARTS[next(parts)]).collect();
            let of_units = units(&text);
            let subject = Subject::Utf16(&of_units, false);
            let (expected, is_automaton) = run_matcher(&tree, subject, &groups, true).unwrap();
            assert!(is_automaton);
            let actual = run_machine(&tree, Units(&of_units), 1 << 20).unwrap();
            assert_eq!(actual, expected, "{pattern} in {text}");
            if text.is_ascii() {
                let actual = run_machine(&tree, Bytes(text.as_bytes()), 1 << 20).unwrap();
                assert_eq!(actual, expected, "{pattern} in the bytes of {text}");
            }
        }
    }
}

/// The matcher without a stack finds what the machine finds with one, which the table of
/// Java checks.
#[test]
fn patterns_that_need_no_stack_match_as_with_one() {
    // with a text that each matches
    const DIRECT: [(&str, &str); 29] = [
        (
            r"^https?://(?:www\.)?([^/]+)/.*$",
            "https://www.example.com/a/b?c=d&e=f",
        ),
        (r"^https?://(?:www\.)?([^/]+)/.*", "http://www./"),
        (r"^(https?)://([^/]+)(/.*)$", "https://a.b/"),
        (r"^(?:https?|ftp)://([^/:]+)", "ftp://example.com:80"),
        (r"^(?:(?:www|m)\.)?([^/.]+)\.com", "m.example.com/a"),
        (r"^(?:a|ab|)([^b]*)b", "aab"),
        (r"^(?:a|ab)(?:b|bc)c*$", "abccc"),
        (r"^(?:ab)??([a-c]*)$", "abcab"),
        (r"^(?:a|b|c|ab)(?:x|y)([^\n]*)\z", "aby123"),
        (r"^(?:a|ab)a?b([/w]*)$", "ababww/"),
        (
            r"^https://www\.example\.com/a?b(\w+)",
            "https://www.example.com/abcd",
        ),
        (r"^[^/]*/([^/]*)/", "/a/"),
        (r"^(\w+)\W*\z", "Az09_ -\u{e9}-"),
        (r"^(\d*)", "0123456789"),
        (r"^([^a-z0-9.]*)\z", "--ABC--"),
        (r"^([acegikmoqsuwy]+)\W", "ace-"),
        (r"^(\S+)\s", "abc\u{e9}/\t"),
        (r"^[a-z][0-9]", "a1"),
        (r"^([\x{80}-\x{10FFFF}]*)a", "\u{e9}\u{20ac}\u{1F600}a"),
        ("^([\u{e9}a-z]*)$", "a\u{e9}b"),
        (r"^((?s).*)\z", "a\nb"),
        (r"(?d)^(\w*)([\r,]*)$", "aa,\r,\n"),
        (r"(?m)\A(.*)$", "a\r\nb"),
        (r"^(.*)$", "a\u{85}"),
        (r"(?d)^(.*)$", "a\r\n"),
        (r"^()a?$", "a"),
        (r"^", "b"),
        (r"^$", "\r\n"),
        (r"^(.*)\z", "abc\u{e9}"),
    ];
    // runs that may give back, three of them line ends, two choices that may, a zero, a run
    // and a group in a choice, a run and a choice that never give back, a run with another
    // limit, and too many literals
    const OTHERS: [&str; 13] = [
        "^(.*)/(.*)$",
        "^((?s).*)$",
        r"^(\w+)\W*$",
        r"^(\w+)[\r,]*$",
        r"^(?:https?|ftp)://([^/:]+)(?::\d+)?",
        "^(?:a|ab)()(?:b|bc)c*$",
        r"^\x00a$",
        "^(www)?a",
        "^s?+s",
        "^(?:a|b)?+$",
        "^a{2,3}$",
        "^(?:a|b|c|d|e)$",
        "a",
    ];
    const PARTS: [&[u8]; 24] = [
        b"https://",
        b"http://",
        b"www.",
        b"m.",
        b"example.com",
        b"/",
        b"/",
        b"a",
        b"b",
        b"ab",
        b"x",
        b"abcabcabcdefghijklmnopqrstuvw0123456789",
        b" ",
        b"\n",
        b"\r",
        b"\r\n",
        b"\t",
        b"\0",
        b"\x7F",
        b"\xC2\x85",
        b"\xE2\x80\xA8",
        b"\xC3\xA9",
        b"\xF0\x9F\x98\x80",
        b"\xFF",
    ];
    for pattern in OTHERS {
        assert!(Program::new(&tree(pattern)).direct.is_none(), "{pattern}");
    }
    let mut random = StdRng::seed_from_u64(test_seed());
    for (pattern, sample) in DIRECT {
        let tree = tree(pattern);
        assert!(Program::new(&tree).direct.is_some(), "{pattern}");
        let found = run_machine(&tree, Units(&units(sample)), 1 << 20).unwrap();
        assert!(!found.is_empty(), "{pattern}");
        let sample = sample.as_bytes();
        for _ in 0..400 {
            // parts between the start of a match and the end of one
            let mut text = sample[..random.random_range(0..=sample.len())].to_vec();
            for _ in 0..random.random_range(0..5) {
                text.extend(PARTS[random.random_range(0..PARTS.len())]);
            }
            text.extend(&sample[random.random_range(0..=sample.len())..]);
            run_machine(&tree, Bytes(&text), 1 << 20).unwrap();
            let of_units = units(&String::from_utf8_lossy(&text));
            run_machine(&tree, Units(&of_units), 1 << 20).unwrap();
        }
    }
}

struct Search<'a, T> {
    set: &'a ByteSet,
    text: T,
    from: usize,
    to: usize,
}

impl<T: Text> SimdTask for Search<'_, T> {
    type Output = (usize, usize, u64);

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> Self::Output {
        let Self { set, text, from, to } = self;
        let members = if from < text.len() {
            set.members(simd, text, from)
        } else {
            0
        };
        (
            set.first(simd, text, from),
            set.last(simd, text, from, to),
            members,
        )
    }
}

fn search_as_unit_by_unit(
    set: &ByteSet,
    text: impl Text,
    is_in: impl Fn(u32) -> bool,
    from: usize,
    to: usize,
) {
    let is_in = |&at: &usize| is_in(text.unit(at));
    let expected = (
        (from..text.len()).find(is_in).unwrap_or(text.len()),
        (from..to).rev().find(is_in).map_or(from, |at| at + 1),
        (from..text.len().min(from + 64))
            .filter(is_in)
            .fold(0, |bits, at| bits | 1 << (at - from)),
    );
    for tier in tiers() {
        let actual = dispatch(tier, Search { set, text, from, to });
        let name = tier.isa().name();
        assert_eq!(
            actual,
            expected,
            "{set:?} {from}..{to} of {} on {name}",
            text.len()
        );
    }
}

/// Each kind of set, in texts of all lengths around the blocks, which end where the memory
/// does.
#[cfg(unix)]
#[test]
fn a_search_finds_what_a_look_at_each_unit_finds() {
    let bit = |text: &str| text.bytes().fold(0u128, |bits, byte| bits | 1 << byte);
    let letters = bit("abcdefghijklmnopqrstuvwxyz");
    let capitals = letters >> 32;
    let digits = bit("0123456789");
    let sets = [
        0,
        u128::MAX,
        bit("/"),
        !bit("/"),
        bit("\n\r"),
        bit("ab"),
        !bit("\n\r"),
        digits,
        !digits,
        letters | capitals | digits | bit("_"),
        !(letters | capitals | digits | bit("_")),
        letters | capitals | digits | bit("_.%+-"),
        bit("acegikmoqsuwy"),
        1,
        1 | 1 << 127,
        u128::MAX - 1,
    ];
    let mut guarded = Guarded::new();
    let mut random = StdRng::seed_from_u64(test_seed());
    for ascii in sets {
        for has_others in [false, true] {
            let set = ByteSet::new([ascii as u64, (ascii >> 64) as u64], has_others);
            let is_in = |unit: u32| {
                if unit < 0x80 {
                    ascii >> unit & 1 != 0
                } else {
                    has_others
                }
            };
            for len in (0..140).chain([255, 256, 257]) {
                // units in the set, or not in it, are rare, or neither
                let share = [0.02, 0.5, 0.98][random.random_range(0..3)];
                let mut unit = |bound: u32| loop {
                    let unit = random.random_range(0..bound);
                    if is_in(unit) == random.random_bool(share) || random.random_bool(0.01) {
                        break unit;
                    }
                };
                let bytes: Vec<u8> = (0..len).map(|_| unit(0x100) as u8).collect();
                let wide: Vec<Unit> = (0..len)
                    .map(|at| {
                        (unit(if at % 2 == 0 { 0x1_0000 } else { 0x100 }) as u16).to_le_bytes()
                    })
                    .collect();
                for _ in 0..4 {
                    let from = random.random_range(0..=len);
                    let to = random.random_range(from..=len);
                    for text in guarded.copies(&bytes) {
                        search_as_unit_by_unit(&set, Bytes(text), is_in, from, to);
                    }
                    for text in guarded.copies(wide.as_flattened()) {
                        search_as_unit_by_unit(&set, Units(text.as_chunks().0), is_in, from, to);
                    }
                }
            }
        }
    }
}

#[test]
fn malformed_patterns_fail_as_in_java() {
    let name = |name: &str| name.chars().map(u32::from).collect::<Vec<_>>();
    let letter = name("LATIN SMALL LETTER A");
    let names = Names::from([(letter.clone(), Some('a' as u32)), (name("NOPE"), None)]);
    for (pattern, index, description) in ERRORS {
        let Err(ParseError::Syntax(e)) = compile(&units(pattern), &names) else {
            panic!("{pattern}")
        };
        assert_eq!(
            (e.index, &*e.description),
            (index, description),
            "{pattern}"
        );
    }
    for pattern in VALID {
        tree(pattern);
    }
    let pattern = units(r"\N{LATIN SMALL LETTER A}");
    assert_eq!(
        run_machine(
            &compile(&pattern, &names).unwrap(),
            Units(&units("ba")),
            100
        ),
        Ok("1-2".to_string())
    );
    // Java has yet to tell the character
    assert_eq!(
        compile(&pattern, &Names::new()).err(),
        Some(ParseError::Name(letter))
    );
}

/// The hash that the table of Java has for ranges in order.
fn hash(ranges: &[(u32, u32)]) -> (u32, u64) {
    let count = ranges.iter().map(|&(from, to)| to - from + 1).sum();
    let bounds = ranges.iter().flat_map(|&(from, to)| [from, to + 1]);
    let hash = bounds.fold(0u64, |hash, bound| {
        hash.wrapping_mul(31).wrapping_add(bound as u64)
    });
    (count, hash)
}

/// The characters of a pattern that is one of them, after its flags.
fn characters(pattern: &str) -> Vec<(u32, u32)> {
    let tree = tree(pattern);
    let mut node = &tree.nodes[tree.root as usize];
    while let Node::Sequence(nodes) = node {
        node = &tree.nodes[*nodes.last().unwrap() as usize];
    }
    match node {
        &Node::Char(code) => vec![(code, code)],
        &Node::Set(set) => tree.sets[set as usize].clone(),
        node => panic!("{pattern}: {node:?}"),
    }
}

#[test]
fn classes_have_the_characters_of_java() {
    for (pattern, count, expected) in CLASSES {
        assert_eq!(hash(&characters(pattern)), (count, expected), "{pattern}");
    }
    // every character has one script
    let scripts: Vec<(u32, u64)> = super::unicode::script_names()
        .map(|name| hash(&characters(&format!(r"\p{{Is{name}}}"))))
        .collect();
    assert_eq!(
        scripts.iter().map(|&(count, _)| count).sum::<u32>(),
        0x11_0000
    );
    let sum = scripts
        .iter()
        .fold(0u64, |sum, &(_, hash)| sum.wrapping_add(hash));
    assert_eq!(sum, SCRIPTS_HASH);
}

#[test]
fn a_match_ends_with_its_steps() {
    // an iteration ends at each a, or takes two
    let tree = tree("(?=((a|aa)+)+b)c");
    let text = units(&"a".repeat(64));
    assert_eq!(run_machine(&tree, Units(&text), 100_000), Err(OutOfSteps));
    // a short text needs no more steps than it comes with
    assert_eq!(
        run_machine(&tree, Units(&units("aaab")), 0),
        Ok(String::new())
    );
}

#[test]
fn the_table_of_a_small_pattern_answers_short_texts_alone() {
    let tas = TestAllocatorState::new().with_memory_tracker();
    let tree = tree("9.*1.*2.*3");
    let regex = Regex::new(&tree, Goal::Test, Form::Chars, &tas.allocator()).unwrap();
    let pattern = tas.tracker_used();
    let mut matcher = Matcher::new(&regex);
    let mut test = |text: &str| {
        matcher.begin(&regex, Tier::detect());
        let is_match = matcher.test(&regex, Subject::Utf8(text.as_bytes(), true));
        matcher.end(&Services::NONE).unwrap();
        (is_match.unwrap().unwrap(), tas.tracker_used() - pattern)
    };
    assert_eq!(test("8 9 123"), (true, 0));
    assert_eq!(test("1 9"), (false, 0));
    let (is_match, memory) = test(&format!("9{}123", " ".repeat(1000)));
    assert!(is_match);
    assert_ne!(memory, 0);
}

#[test]
fn a_long_text_does_not_nest() {
    let text = units(&"ab".repeat(100_000));
    for (pattern, expected) in [
        ("(a|b)*", "0-200000,199999-200000 200000-200000,"),
        (
            r"(?:(a|b)*)(?=\1|$)",
            "0-200000,199999-200000 200000-200000,",
        ),
        ("(?:a|b)*?$(?=)", "0-200000 200000-200000"),
        (
            "(?=((?:ab)*))\\1(?!.)",
            "0-200000,0-200000 200000-200000,200000-200000",
        ),
    ] {
        assert_eq!(
            run_machine(&tree(pattern), Units(&text), 1 << 24).unwrap(),
            expected,
            "{pattern}"
        );
    }
}

/// Patterns, texts, and the matches: the start and the end of the whole match
/// and of each group.
#[rustfmt::skip]
const MATCHES: [(&str, &str, &str); 168] = [
    ("abc", "xabcabc", "1-4 4-7"),
    ("a|ab", "abab", "0-1 2-3"),
    ("(a|ab)(c|bcd)(d*)", "abcd", "0-4,0-1,1-4,4-4"),
    ("a*", "baac", "0-0 1-3 3-3 4-4"),
    ("", "ab", "0-0 1-1 2-2"),
    ("a*?", "aa", "0-0 1-1 2-2"),
    ("(a*?)(a*)", "aa", "0-2,0-0,0-2 2-2,2-2,2-2"),
    ("a{2,3}", "aaaaaaa", "0-3 3-6"),
    ("a{2,3}?", "aaaaaaa", "0-2 2-4 4-6"),
    ("[^a]b", "ab\nb", "2-4"),
    ("(?s)a.b", "a\nb", "0-3"),
    ("a.b", "a\nbaxb", "3-6"),
    ("a+b??a|a+a*.?", "aaabbc", "0-3"),
    ("(?:.b*c|)c", "abccb", "0-4"),
    (r"(?:\w\w\w\wfoo|\w)foo", "a1cdfoofoo", "0-10"),
    ("(?:ab|ab+c)d", "abbcdabd", "0-5 5-8"),
    ("(?<=a|bc)b", "abbcb", "1-2 4-5"),
    ("(?<!a)b", "abb", "2-3"),
    (r"(?<=(a))b\1", "aba", "1-3,0-1"),
    ("(?!ab)a", "abaa", "2-3 3-4"),
    ("a(?=b(?=c))", "ababc", "2-3"),
    ("(?<=^a)b", "abab", "1-2"),
    ("(?<=a{1,2})b", "aabab", "2-3 4-5"),
    (r"(?=(a+))a*b\1", "baaabac", "3-6,3-4"),
    ("(?<=\u{1F600})a", "\u{1F600}a", "2-3"),
    ("(?<!\u{1F600}|b)a", "\u{1F600}abac", ""),
    ("(?=(a)|b)c", "ac", ""),
    ("(?!(a)b)a?", "acab", "0-1, 1-1, 3-3,2-3 4-4,"),
    ("(?<=a+c+)b", "aacb", ""),
    ("(?<=a*)b", "aab", "2-3"),
    ("((a)|b)+", "ab", "0-2,1-2,0-1"),
    ("((a)*b?){2}", "abab", "0-4,2-4,0-1 4-4,4-4,"),
    ("((a)*b){2}", "abab", "0-4,2-4,0-1"),
    ("((a)*?b){2}", "aabaab", "0-6,3-6,4-5"),
    ("(a|b)*?c", "abc", "0-3,1-2"),
    ("(?:(a)|b)*", "ab", "0-2,0-1 2-2,"),
    ("((a)?b)*", "abb", "0-3,2-3,0-1 3-3,,"),
    ("(a*)*", "aab", "0-2,2-2 2-2,2-2 3-3,3-3"),
    ("(a*)+", "aab", "0-2,2-2 2-2,2-2 3-3,3-3"),
    ("(a*)*?b", "aab", "0-3,0-2"),
    ("(a|(b))*c", "abac", "0-4,2-3,1-2"),
    ("(?:(a)?b)*+", "abb", "0-3,0-1 3-3,"),
    ("((.)*b){2}", "\u{1F600}abaab", "0-7,4-7,2-3"),
    ("(?>(a)|b)+", "ab", "0-2,0-1"),
    ("()*a", "a", "0-1,"),
    ("(?:()|b)*a", "ba", "0-2,1-1"),
    ("a*+a", "aaa", ""),
    ("(?>a|ab)c", "abcac", "3-5"),
    ("[ab]++b", "aabb", ""),
    ("(?:a|b)++c", "abc", "0-3"),
    ("(?>a*)b", "aab", "0-3"),
    ("(ab)?+a", "aba", "0-3,0-2"),
    ("((((.))+(()+)){2})", "bcc", "0-3,0-3,2-3,1-2,2-3,3-3,3-3"),
    ("(((.)+)){2}", "\u{1F600}a\u{1F600}a", "0-6,5-6,5-6,5-6"),
    ("(?:(a)+(.){0,2}+b){2}", "aaa\u{1F600}babbb", "0-10,1-2,8-9"),
    (r"(?:a?.\b{g})*", "a\u{1F600}ab", "0-5 5-5"),
    (r"(?:.\b{g})*", "a\u{1F600}ab", "0-1 1-3 3-5 5-5"),
    (r"((.)\b{g})*", "a\u{1F600}ab", "0-1,0-1,1-3 1-3,1-3,3-4 3-5,4-5,4-5 5-5,,"),
    (r"((?!\2)(.))*", "a\u{1F600}ab", "0-1,0-1,1-3 1-3,1-3,3-4 3-5,4-5,4-5 5-5,,"),
    ("(?:(?>a|)*(ba())+bc)+y|", "ababcbabc", "0-0,,3-3 1-1,,7-7 2-2,, 3-3,, 4-4,, 5-5,,7-7 6-6,, 7-7,, 8-8,, 9-9,,"),
    ("(?:(.)*(ba())+bc)+y|", "\u{1F600}babcbabc", "0-0,,,4-4 1-1,,,8-8 2-2,,,8-8 3-3,,,8-8 4-4,,,8-8 5-5,,,8-8 6-6,,,8-8 7-7,,, 8-8,,, 9-9,,, 10-10,,,"),
    (r"(?:\B?([b-k]a(()))*b)+b|", "aaaaababca", "0-0,,, 1-1,,, 2-2,,, 3-3,,, 4-4,,, 5-5,,7-7,7-7 6-6,,, 7-7,,10-10,10-10 8-8,,10-10,10-10 9-9,,, 10-10,,,"),
    (r"(?=(a)|){0,1}?\1{1,2}", "bcaabcba", "2-4,2-3 7-8,7-8"),
    (r"\b*(a((?>)?(?>)*(?>(a)|))+c++)|", "caaababa", "0-0,,, 1-1,,,2-3 2-2,,,3-4 3-3,,, 4-4,,, 5-5,,, 6-6,,, 7-7,,, 8-8,,,"),
    (r"(?>(.\1|)a?)*", "abb", "0-3,3-3 3-3,3-3"),
    (r"(?>(.\1|)a?){0,3}", "abb", "0-2,2-2 2-2,2-2 3-3,3-3"),
    (r"(?>(.\1|)a?){2,}", "aabb", "0-2,2-2 2-3,3-3 3-4,4-4 4-4,4-4"),
    (r"(?>(.\1|)a?)*", "aabbcc", "0-6,6-6 6-6,6-6"),
    ("(a){1,2}+a", "aaaa", "0-3,1-2"),
    ("a?+b", "ab", "0-2"),
    (r"(a)\1", "aaa", "0-2,0-1"),
    (r"\1(a)", "aa", ""),
    (r"(a)?\1", "aab", "0-2,0-1"),
    (r"(?<n>a|b)\k<n>", "abba", "1-3,1-2"),
    (r"(a)\11", "aa1", "0-3,0-1"),
    (r"(?i)(a)\1", "aA", "0-2,0-1"),
    (r"(?iu)(.)\1", "\u{E9}\u{C9}\u{130}i\u{10428}\u{10400}", "0-2,0-1 2-4,2-3 4-8,4-6"),
    (r"(?i)(.)\1", "\u{E9}\u{C9}kK", "2-4,2-3"),
    (r"(.*)\1", "abab", "0-4,0-2 4-4,4-4"),
    (r"(a)(b)(c)(d)(e)(f)(g)(h)(i)(j)\10", "abcdefghijj", "0-11,0-1,1-2,2-3,3-4,4-5,5-6,6-7,7-8,8-9,9-10"),
    ("a$", "aa\n", "1-2"),
    ("a$", "a\r\n", "0-1"),
    ("a$", "a\n\r", ""),
    ("a$", "a\u{85}", "0-1"),
    ("(?d)a$", "a\r\n", ""),
    ("(?d)a$", "a\n", "0-1"),
    ("(?m)^.", "a\nb\r\nc\rd\u{2028}e\n", "0-1 2-3 5-6 7-8 9-10"),
    ("(?m)a$", "a\na\r\na\ra\u{85}a", "0-1 2-3 5-6 7-8 9-10"),
    ("(?md)a$", "a\na\ra", "0-1 4-5"),
    ("(?md)^a", "a\ra\na", "0-1 4-5"),
    (r"a\Z", "a\n", "0-1"),
    (r"a\z", "a\na", "2-3"),
    ("(?m)$", "a\r\nb", "1-1 4-4"),
    ("^", "ab", "0-0"),
    (r"\Aa", "aa", "0-1"),
    ("(?m)^", "\n", "0-0"),
    ("(?m)^$", "", ""),
    (r"\Ga", "aaba", "0-1 1-2"),
    (r"(?<=\G.)a", "aaaa", "1-2 3-4"),
    (r"\b", "ab c", "0-0 2-2 3-3 4-4"),
    (r"\B", "ab c", "1-1"),
    ("\\B|a\u{85}", "a\u{85}a", "0-2"),
    ("\\B|\u{E9}b", "\u{E9}b", "0-0"),
    (r"\ba", "\u{E9}a a", "1-2 3-4"),
    (r"(?U)\ba", "\u{E9}a a", "3-4"),
    (r"a\b", "a\u{301} b\u{301}", ""),
    ("\\b\u{301}", "a\u{301} \u{301}", ""),
    ("a*", "\u{1F600}a", "0-0 1-1 2-3 3-3"),
    (r"\b", "\u{1F600}a", "2-2 3-3"),
    (r"\R", "\r\n\n\r\u{2028}", "0-2 2-3 3-4 4-5"),
    (r"\R{2}", "\r\n\r\n", "0-4"),
    (r"\r\R", "\r\n", "0-2"),
    (r"(\R)*\n", "\r\n", "1-2,"),
    (r"(?:\R|a)+\n", "a\r\n", "0-3"),
    (r"\X", "e\u{301}\r\n\u{1F1E9}\u{1F1EA}\u{1F1E9}a\u{1100}\u{1161}\u{11A8}", "0-2 2-4 4-8 8-10 10-11 11-14"),
    (r"\X", "\u{1F468}\u{200D}\u{1F469}x\u{915}\u{94D}\u{937}", "0-5 5-6 6-9"),
    (r"\X+a", "xya", "0-3"),
    (r"\b{g}", "e\u{301}a", "0-0 2-2 3-3"),
    (r"\X\b{g}", "e\u{301}a", "0-2 2-3"),
    (r".\b{g}", "e\u{301}a", "1-2 2-3"),
    (r"b++\b{g}c+?", "abbc", ""),
    (r"b+\b{g}c+?", "abbc", "1-4"),
    ("[a-c&&[^b]]+", "abcacb", "0-1 2-5"),
    ("[^a-c&&b]+", "abcx", "0-1 2-4"),
    ("[a&&b]", "ab", ""),
    ("[a-c&&[ab]&&[b]]", "abc", "1-2"),
    ("[]a]+", "]a", "0-2"),
    ("[a-]+", "a-b", "0-2"),
    ("[a-c-e]+", "ac-de", "0-3 4-5"),
    (r"[^\W_]+", "a_b1", "0-1 2-4"),
    ("[[ab][^c]]+", "abcd", "0-2 3-4"),
    (r"[\Qa]\E]+", "a]b", "0-2"),
    ("[&&a]", "&a", "1-2"),
    ("[a&&]", "&a", "1-2"),
    ("[a&]+", "a&b", "0-2"),
    (r"[\d\-x]+", "1-x", "0-3"),
    (r"[^\n]+", "a\r\nb", "0-2 3-4"),
    (r"[\x{1F600}-\x{1F64F}]", "\u{1F600}a", "0-2"),
    ("(?i)k", "kK\u{212A}", "0-1 1-2"),
    ("(?iu)k", "kK\u{212A}", "0-1 1-2 2-3"),
    ("(?i)[a-z]+", "aZ\u{212A}\u{17F}", "0-2"),
    ("(?iu)[a-z]+", "aZ\u{212A}\u{17F}\u{E9}", "0-4"),
    ("a(?i)b(?-i)c", "aBcaBC", "0-3"),
    ("(?i:a)b", "AbAB", "0-2"),
    ("(?i)\u{E9}", "\u{E9}\u{C9}", "0-1"),
    ("(?iu)\u{E9}", "\u{E9}\u{C9}", "0-1 1-2"),
    ("(?iu)\u{DF}", "\u{DF}\u{1E9E}", "0-1"),
    (r"(?iu)\p{Lu}+", "aB\u{1C5}", "0-3"),
    ("(?i)a|(?-i)b", "AB", "0-1"),
    ("((?i)a)b", "Abab", "0-2,0-1 2-4,2-3"),
    (r"\Qa.b\E+", "a.bba", "0-4"),
    ("(?x) a b # c\n c", "abc", "0-3"),
    ("(?x)[a b]+", "a b", "0-1 2-3"),
    (r"\x61\u0062\0143\t\cJ", "abc\t\n", "0-5"),
    (r"\ud83d\ude00", "\u{1F600}", "0-2"),
    ("\u{1F600}{2}", "\u{1F600}\u{1F600}", "0-4"),
    ("a{0}b", "ab", "1-2"),
    ("(?:){3}a", "a", "0-1"),
    // one run, only at the start of the text
    (r"^a", "baca", ""),
    (r"^a", "aba", "0-1"),
    (r"(?d)^a", "baca", ""),
    (r"^[ab]+", "cab", ""),
    (r"^[ab]+", "abcab", "0-2"),
    (r"^(\s+)", "a  b", ""),
    (r"^(\s+)", "  a  b", "0-2,0-2"),
    (r"^(a)", "ba", ""),
    (r"^.", "ab", "0-1"),
    (r"\Aa+", "baa", ""),
];

/// Patterns, and the index and the description of their
/// `PatternSyntaxException`.
#[rustfmt::skip]
const ERRORS: [(&str, i64, &str); 98] = [
    (r"a\", 2, "Unescaped trailing backslash"),
    (r"\c", 1, "Illegal control escape sequence"),
    (r"\08", 2, "Illegal octal escape sequence"),
    (r"\0", 2, "Illegal octal escape sequence"),
    (r"\x", 2, "Illegal hexadecimal escape sequence"),
    (r"\x4", 3, "Illegal hexadecimal escape sequence"),
    (r"\xg1", 2, "Illegal hexadecimal escape sequence"),
    (r"\x{", 2, "Illegal hexadecimal escape sequence"),
    (r"\x{41", 5, "Unclosed hexadecimal escape sequence"),
    (r"\x{110000}", 8, "Hexadecimal codepoint is too big"),
    (r"\x{}", 2, "Illegal hexadecimal escape sequence"),
    (r"\u", 2, "Illegal Unicode escape sequence"),
    (r"\u12", 4, "Illegal Unicode escape sequence"),
    (r"\u12g4", 4, "Illegal Unicode escape sequence"),
    (r"\y", 1, "Illegal/unsupported escape sequence"),
    (r"\g", 1, "Illegal/unsupported escape sequence"),
    (r"\k", 2, r"\k is not followed by '<' for named capturing group"),
    (r"\k<", 3, "capturing group name does not start with a Latin letter"),
    (r"\k<a>", 4, "named capturing group <a> does not exist"),
    (r"\k<a", 4, "named capturing group is missing trailing '>'"),
    (r"\k<1>", 3, "capturing group name does not start with a Latin letter"),
    (r"\k<>", 3, "capturing group name does not start with a Latin letter"),
    (r"\N", 2, "Illegal character name escape sequence"),
    (r"\N{", 3, "Unclosed character name escape sequence"),
    (r"\N{A", 3, "Unclosed character name escape sequence"),
    (r"\N{NOPE}", 7, "Unknown character name [NOPE]"),
    (r"\p", 2, "Unknown character property name {\u{0}}"),
    (r"\p{", 3, "Unclosed character family"),
    (r"\p{L", 4, "Unclosed character family"),
    (r"\p{}", 3, "Empty character family"),
    (r"\p{Foo}", 6, "Unknown character property name {Foo}"),
    (r"\p{IsFoo}", 8, "Unknown character property name {IsFoo}"),
    (r"\p{InFoo}", 8, "Unknown character property name {InFoo}"),
    (r"\p{javaFoo}", 10, "Unknown character property name {javaFoo}"),
    (r"\p{sc=Foo}", 9, "Unknown Unicode property {name=<sc>, value=<Foo>}"),
    (r"\p{blk=Foo}", 10, "Unknown Unicode property {name=<blk>, value=<Foo>}"),
    (r"\p{gc=Foo}", 9, "Unknown Unicode property {name=<gc>, value=<Foo>}"),
    (r"\p{foo=Bar}", 10, "Unknown Unicode property {name=<foo>, value=<Bar>}"),
    (r"\pX", 2, "Unknown character property name {X}"),
    (r"\P{Foo}", 6, "Unknown character property name {Foo}"),
    ("(", 1, "Unclosed group"),
    ("(a", 2, "Unclosed group"),
    ("a)", 0, "Unmatched closing ')'"),
    ("(?", 2, "Unknown inline modifier"),
    ("(?:", 3, "Unclosed group"),
    ("(?<", 3, "capturing group name does not start with a Latin letter"),
    ("(?<a", 4, "named capturing group is missing trailing '>'"),
    ("(?<a>", 5, "Unclosed group"),
    ("(?<1>a)", 3, "capturing group name does not start with a Latin letter"),
    ("(?<a>b)(?<a>c)", 11, "Named capturing group <a> is already defined"),
    ("(?<a b>c)", 4, "named capturing group is missing trailing '>'"),
    ("(?<=", 4, "Unclosed group"),
    (r"(?<=(a)\1)b", 8, "Look-behind group does not have an obvious maximum length"),
    ("(?>", 3, "Unclosed group"),
    ("(?=", 3, "Unclosed group"),
    ("(?!", 3, "Unclosed group"),
    ("(?y)", 2, "Unknown inline modifier"),
    ("(?i", 3, "Unknown inline modifier"),
    ("(?i-", 4, "Unknown inline modifier"),
    ("(?ix", 4, "Unknown inline modifier"),
    ("(?$a)", 2, "Unknown group type"),
    ("(?@a)", 2, "Unknown group type"),
    ("(?#a)", 2, "Unknown inline modifier"),
    ("(?iy:a)", 3, "Unknown inline modifier"),
    ("[", 0, "Unclosed character class"),
    ("[a", 1, "Unclosed character class"),
    ("[^", 1, "Unclosed character class"),
    ("[]", 1, "Unclosed character class"),
    ("[^]", 2, "Unclosed character class"),
    ("[a-", 3, "Illegal character range"),
    ("[b-a]", 3, "Illegal character range"),
    ("[a&&", 3, "Unclosed character class"),
    ("[[a]", 3, "Unclosed character class"),
    (r"[a-\d]", 4, "Illegal character range"),
    ("[a[b]", 4, "Unclosed character class"),
    (r"[\", 2, "Unclosed character class"),
    (r"[\E]", 2, "Illegal/unsupported escape sequence"),
    ("*", 0, "Dangling meta character '*'"),
    ("+a", 0, "Dangling meta character '+'"),
    ("?", 0, "Dangling meta character '?'"),
    ("a**", 2, "Dangling meta character '*'"),
    ("a+*", 2, "Dangling meta character '*'"),
    ("a{", 2, "Illegal repetition"),
    ("a{b}", 2, "Illegal repetition"),
    ("a{1", 3, "Unclosed counted closure"),
    ("a{1,", 4, "Unclosed counted closure"),
    ("a{1,2", 5, "Unclosed counted closure"),
    ("a{2,1}", 5, "Illegal repetition range"),
    ("a{99999999999}", 11, "Illegal repetition range"),
    ("a{1x}", 3, "Unclosed counted closure"),
    ("|*", 1, "Dangling meta character '*'"),
    ("(*a)", 1, "Dangling meta character '*'"),
    ("a???", 3, "Dangling meta character '?'"),
    (r"\b{", 3, "Illegal repetition"),
    (r"\b{g", 4, "Illegal/unsupported escape sequence"),
    (r"\b{x}", 3, "Illegal repetition"),
    (r"\b{gx}", 4, "Illegal/unsupported escape sequence"),
    (r"a\E", 2, "Illegal/unsupported escape sequence"),
];

/// Patterns that look malformed, and are not.
const VALID: [&str; 17] = [
    r"\_",
    r"[\_]",
    r"\p{InBasicLatin}",
    "(?<=a*b+)c",
    "(?<=a*)c",
    r"(?<=\X)b",
    r"(?<=\R)b",
    r"[\d-a]",
    "[a-[b]]",
    "{1}",
    "^*",
    "$*a",
    "(?x)a #b",
    r"\Qa",
    "a]",
    "a}",
    "-",
];

/// Patterns that match one character, how many match, and the [`hash`] of
/// those.
#[rustfmt::skip]
const CLASSES: [(&str, u32, u64); 211] = [
    (r"\d", 10, 0x60a), (r"\w", 63, 0x13fea7bd59f), (r"\s", 6, 0x44fe6),
    (r"\h", 19, 0x1ba7b17619f5ac33), (r"\v", 7, 0x121830a7), (r".", 1114107, 0x80b110ad99b),
    (r"(?s).", 1114112, 0x110000), (r"(?d).", 1114111, 0x1126df),
    (r"(?U)\d", 760, 0x83bf81961de0798), (r"(?U)\w", 144667, 0xb593f816bba7449b),
    (r"(?U)\s", 25, 0xd8ccb7373d6e8999), (r"(?U)\D", 1113352, 0xff430b12d9f3eb68),
    (r"(?U)\W", 969445, 0xfceb0ac0b9524ec5), (r"(?U)\S", 1114087, 0x40ca2fb07073a987),
    (r"\p{Lower}", 26, 0xc3a), (r"\p{Upper}", 26, 0x83a), (r"\p{ASCII}", 128, 0x80),
    (r"\p{Alpha}", 52, 0x1eedf4), (r"\p{Digit}", 10, 0x60a), (r"\p{Alnum}", 62, 0x5538defe),
    (r"\p{Punct}", 32, 0xddb5e9ca00), (r"\p{Graph}", 94, 0x47e), (r"\p{Print}", 95, 0x45f),
    (r"\p{Blank}", 2, 0x440e2), (r"\p{Cntrl}", 33, 0x8801), (r"\p{XDigit}", 22, 0x553893d6),
    (r"\p{Space}", 6, 0x44fe6), (r"(?U)\p{Lower}", 2569, 0xa7b9490d1b00ebc9),
    (r"(?U)\p{Upper}", 1978, 0x2a72120e5b5dfd1a), (r"(?U)\p{ASCII}", 128, 0x80),
    (r"(?U)\p{Alpha}", 142759, 0xf186deb3864e427), (r"(?U)\p{Digit}", 760, 0x83bf81961de0798),
    (r"(?U)\p{Alnum}", 143519, 0xf88c405202a5155f), (r"(?U)\p{Punct}", 855, 0x61a3745c9d9d3737),
    (r"(?U)\p{Graph}", 292447, 0x77b25ea6be75c33f), (r"(?U)\p{Print}", 292464, 0xff5bb2f1d08aa5f0),
    (r"(?U)\p{Blank}", 18, 0xd524136edd9e5472), (r"(?U)\p{Cntrl}", 65, 0x8821),
    (r"(?U)\p{XDigit}", 784, 0xfb75ab81b70b4930), (r"(?U)\p{Space}", 25, 0xd8ccb7373d6e8999),
    (r"\p{Cn}", 819533, 0x94739295181ba42d), (r"\p{Lu}", 1858, 0xf5aa8fe71e082f22),
    (r"\p{Ll}", 2258, 0x7a648cdb196d6252), (r"\p{Lt}", 31, 0xd422fdff875e169f),
    (r"\p{Lm}", 404, 0xf935dc39fa629374), (r"\p{Lo}", 136477, 0xdc8b256061b1ad7d),
    (r"\p{Mn}", 2020, 0xb0a52fbb5c3163e4), (r"\p{Me}", 13, 0x712c96afe9c12d),
    (r"\p{Mc}", 468, 0x4bcca388f8106714), (r"\p{Nd}", 760, 0x83bf81961de0798),
    (r"\p{Nl}", 236, 0x5179a22ac3a8248c), (r"\p{No}", 915, 0x5a9c43ab21b38b33),
    (r"\p{Zs}", 17, 0xba0d8a6ceb6111), (r"\p{Zl}", 1, 0x40501), (r"\p{Zp}", 1, 0x40521),
    (r"\p{Cc}", 65, 0x8821), (r"\p{Cf}", 170, 0x507babbfacda5dea),
    (r"\p{Co}", 137468, 0x1930209917c), (r"\p{Cs}", 2048, 0x1b0800),
    (r"\p{Pd}", 27, 0x3604c7a09852057b), (r"\p{Ps}", 79, 0x96d678166ab061ef),
    (r"\p{Pe}", 77, 0x9029ccefef29796d), (r"\p{Pc}", 10, 0x25b8600dff246c6a),
    (r"\p{Po}", 640, 0x60166b5e524e5760), (r"\p{Sm}", 950, 0x9f6160b2d9de2b36),
    (r"\p{Sc}", 63, 0xc999daf7e5a61a9f), (r"\p{Sk}", 125, 0xaaf25bda7330e6fd),
    (r"\p{So}", 7376, 0xd0a1df6376d70e50), (r"\p{Pi}", 12, 0xb3674e206508fdec),
    (r"\p{Pf}", 10, 0xb5d671949d8809ca), (r"\p{L}", 141028, 0x685523081f3e8ba4),
    (r"\p{M}", 2501, 0x50c0381b43fc5685), (r"\p{N}", 1911, 0xa47a8f586ef6c4d7),
    (r"\p{Z}", 19, 0xba6cd4746f2d5113), (r"\p{C}", 959284, 0xf1adc30ca1e2f034),
    (r"\p{P}", 855, 0x61a3745c9d9d3737), (r"\p{S}", 8514, 0xc0fea94a9fa18e02),
    (r"\p{LC}", 4147, 0x673b8d088f18f693), (r"\p{LD}", 141788, 0x3c25437e6bcb89c),
    (r"\p{L1}", 256, 0x100), (r"\p{all}", 1114112, 0x110000),
    (r"\p{IsAlphabetic}", 142759, 0xf186deb3864e427),
    (r"\p{IsIdeographic}", 106477, 0xc0eb5d5a51ed1a6d),
    (r"\p{IsLetter}", 141028, 0x685523081f3e8ba4), (r"\p{IsLowercase}", 2569, 0xa7b9490d1b00ebc9),
    (r"\p{IsUppercase}", 1978, 0x2a72120e5b5dfd1a), (r"\p{IsTitlecase}", 31, 0xd422fdff875e169f),
    (r"\p{IsWhite_Space}", 25, 0xd8ccb7373d6e8999), (r"\p{IsControl}", 65, 0x8821),
    (r"\p{IsPunctuation}", 855, 0x61a3745c9d9d3737), (r"\p{IsHex_Digit}", 784, 0xfb75ab81b70b4930),
    (r"\p{IsAssigned}", 294579, 0x154e0cfc8d29a233),
    (r"\p{IsNoncharacter_Code_Point}", 66, 0xc70da17a0122aa02),
    (r"\p{IsDigit}", 760, 0x83bf81961de0798), (r"\p{IsAlnum}", 143519, 0xf88c405202a5155f),
    (r"\p{IsBlank}", 18, 0xd524136edd9e5472), (r"\p{IsGraph}", 292447, 0x77b25ea6be75c33f),
    (r"\p{IsPrint}", 292464, 0xff5bb2f1d08aa5f0), (r"\p{IsWord}", 144667, 0xb593f816bba7449b),
    (r"\p{IsJoin_Control}", 2, 0x40182), (r"\p{IsEmoji}", 1431, 0x11e7b2147727dbd7),
    (r"\p{IsEmoji_Presentation}", 1212, 0x74eb72ddfdb1ce3c),
    (r"\p{IsEmoji_Modifier}", 5, 0x3e7f65), (r"\p{IsEmoji_Modifier_Base}", 134, 0xb6c3b4a57f994e6),
    (r"\p{IsEmoji_Component}", 146, 0x60ea7a6396b9db2),
    (r"\p{IsExtended_Pictographic}", 3537, 0xdb6a0939ffb979b1),
    (r"\p{javaLowerCase}", 2569, 0xa7b9490d1b00ebc9),
    (r"\p{javaUpperCase}", 1978, 0x2a72120e5b5dfd1a),
    (r"\p{javaAlphabetic}", 142759, 0xf186deb3864e427),
    (r"\p{javaIdeographic}", 106477, 0xc0eb5d5a51ed1a6d),
    (r"\p{javaTitleCase}", 31, 0xd422fdff875e169f), (r"\p{javaDigit}", 760, 0x83bf81961de0798),
    (r"\p{javaDefined}", 294579, 0x154e0cfc8d29a233),
    (r"\p{javaLetter}", 141028, 0x685523081f3e8ba4),
    (r"\p{javaLetterOrDigit}", 141788, 0x3c25437e6bcb89c),
    (r"\p{javaJavaIdentifierStart}", 141337, 0x4636916019d15df9),
    (r"\p{javaJavaIdentifierPart}", 144811, 0x2a2eace35b79f42b),
    (r"\p{javaUnicodeIdentifierStart}", 141270, 0xd321e988d6eb9a56),
    (r"\p{javaUnicodeIdentifierPart}", 144766, 0xf044422b9508d2de),
    (r"\p{javaIdentifierIgnorable}", 226, 0xf62db9fd87239c2),
    (r"\p{javaSpaceChar}", 19, 0xba6cd4746f2d5113),
    (r"\p{javaWhitespace}", 25, 0xa3c74e06068b4a99), (r"\p{javaISOControl}", 65, 0x8821),
    (r"\p{javaMirrored}", 554, 0xf127e02305cfbf2a), (r"(?iu)k", 3, 0x8460cf43),
    (r"(?i)k", 2, 0x234282), (r"(?iu)[k]", 3, 0x8460cf43), (r"(?i)[k]", 2, 0x234282),
    ("(?iu)\u{e5}", 3, 0x15b807de3), ("(?i)\u{e5}", 1, 0x1ca1), ("(?iu)[\u{e5}]", 3, 0x15b807de3),
    ("(?i)[\u{e5}]", 1, 0x1ca1), ("(?iu)\u{b5}", 3, 0x14093ece3), ("(?i)\u{b5}", 1, 0x16a1),
    ("(?iu)[\u{b5}]", 3, 0x14093ece3), ("(?i)[\u{b5}]", 1, 0x16a1), (r"(?iu)i", 4, 0x80d5ff84),
    (r"(?i)i", 2, 0x225202), (r"(?iu)[i]", 4, 0x80d5ff84), (r"(?i)[i]", 2, 0x225202),
    ("(?iu)\u{130}", 4, 0x80d5ff84), ("(?i)\u{130}", 1, 0x2601), ("(?iu)[\u{130}]", 4, 0x80d5ff84),
    ("(?i)[\u{130}]", 1, 0x2601), ("(?iu)\u{131}", 4, 0x80d5ff84), ("(?i)\u{131}", 1, 0x2621),
    ("(?iu)[\u{131}]", 4, 0x80d5ff84), ("(?i)[\u{131}]", 1, 0x2621), (r"(?iu)s", 3, 0x92781be3),
    (r"(?i)s", 2, 0x270482), (r"(?iu)[s]", 3, 0x92781be3), (r"(?i)[s]", 2, 0x270482),
    ("(?iu)\u{df}", 1, 0x1be1), ("(?i)\u{df}", 1, 0x1be1), ("(?iu)[\u{df}]", 1, 0x1be1),
    ("(?i)[\u{df}]", 1, 0x1be1), ("(?iu)\u{1e9e}", 2, 0x6c7b62), ("(?i)\u{1e9e}", 1, 0x3d3c1),
    ("(?iu)[\u{1e9e}]", 2, 0x6c7b62), ("(?i)[\u{1e9e}]", 1, 0x3d3c1), ("(?iu)\u{1c5}", 3, 0x3883),
    ("(?i)\u{1c5}", 1, 0x38a1), ("(?iu)[\u{1c5}]", 3, 0x3883), ("(?i)[\u{1c5}]", 1, 0x38a1),
    ("(?iu)\u{390}", 1, 0x7201), ("(?i)\u{390}", 1, 0x7201), ("(?iu)[\u{390}]", 1, 0x7201),
    ("(?i)[\u{390}]", 1, 0x7201), ("(?iu)\u{1fd3}", 1, 0x3fa61), ("(?i)\u{1fd3}", 1, 0x3fa61),
    ("(?iu)[\u{1fd3}]", 1, 0x3fa61), ("(?i)[\u{1fd3}]", 1, 0x3fa61),
    ("(?iu)\u{10400}", 2, 0x7a2108c2), ("(?i)\u{10400}", 1, 0x208001),
    ("(?iu)[\u{10400}]", 2, 0x7a2108c2), ("(?i)[\u{10400}]", 1, 0x208001),
    ("(?iu)\u{fb05}", 1, 0x1f60a1), ("(?i)\u{fb05}", 1, 0x1f60a1),
    ("(?iu)[\u{fb05}]", 1, 0x1f60a1), ("(?i)[\u{fb05}]", 1, 0x1f60a1),
    ("(?iu)\u{1c80}", 3, 0x72d7f03c3), ("(?i)\u{1c80}", 1, 0x39001),
    ("(?iu)[\u{1c80}]", 3, 0x72d7f03c3), ("(?i)[\u{1c80}]", 1, 0x39001),
    (r"(?iu)[a-z]", 56, 0x664289a3adcd8), (r"(?i)[a-z]", 52, 0x1eedf4),
    ("(?iu)[\u{100}-\u{17f}]", 129, 0x2061), ("(?i)[\u{100}-\u{17f}]", 128, 0x2080),
    ("(?iu)[\u{e0}-\u{ff}]", 64, 0x12b55504232f20), ("(?i)[\u{e0}-\u{ff}]", 32, 0x1c20),
    (r"(?iu)[I-K]", 7, 0x80f23627), (r"(?i)[I-K]", 6, 0x225986),
    ("(?iu)[\u{370}-\u{3ff}]", 148, 0x11a34612616854), ("(?i)[\u{370}-\u{3ff}]", 144, 0x6e90),
    ("(?iu)[\u{1e00}-\u{1fff}]", 512, 0x3c200), ("(?i)[\u{1e00}-\u{1fff}]", 512, 0x3c200),
    ("(?iu)[\u{10400}-\u{10410}]", 34, 0x7a2144e2), ("(?i)[\u{10400}-\u{10410}]", 17, 0x208011),
    ("(?iu)[\u{a640}-\u{ab70}]", 1345, 0x9efe247a09f62521),
    ("(?i)[\u{a640}-\u{ab70}]", 1329, 0x14cd31), (r"(?iu)\p{Lu}", 4147, 0x673b8d088f18f693),
    (r"(?i)\p{Lu}", 4147, 0x673b8d088f18f693), (r"(?i)\p{Ll}", 4147, 0x673b8d088f18f693),
    (r"(?i)\p{Lt}", 4147, 0x673b8d088f18f693), (r"(?i)\p{IsUppercase}", 4578, 0xe74c1dd3b8671322),
    (r"(?i)\p{Lower}", 52, 0x1eedf4), (r"(?i)\p{javaUpperCase}", 4578, 0xe74c1dd3b8671322),
    (r"(?iU)\p{Lower}", 4578, 0xe74c1dd3b8671322),
    (r"(?i)\p{IsTitlecase}", 4578, 0xe74c1dd3b8671322),
    (r"(?i)\p{javaTitleCase}", 4578, 0xe74c1dd3b8671322),
    (r"(?i)\p{javaLowerCase}", 4578, 0xe74c1dd3b8671322),
];

/// The sum of the hashes of the scripts.
const SCRIPTS_HASH: u64 = 0x39d49057e428c1c0;
