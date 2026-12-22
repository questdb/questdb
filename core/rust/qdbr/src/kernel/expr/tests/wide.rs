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

//! The operations over wide types against definitions in plain Rust, over
//! values that reach every path of the vector code, in every shape of operand,
//! over all rows and over selections, on every tier.

use super::layouts::{read, utf16, Bytes, Column};
use super::*;
use crate::kernel::expr::ops::fdlibm;
use crate::kernel::expr::types::tag;
use crate::kernel::simd::Isa;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::collections::HashSet;
use std::net::Ipv4Addr;

use SqlType as T;

/// The operand of a test: its type, and its cells, the bytes of each value. A
/// fixed-width value has bytes when it is NULL too.
struct Operand {
    ty: T,
    cells: Vec<Bytes>,
}

/// Why a row fails: the kind of its error, the arguments of the kind, and the
/// text at the address `a` holds, if it holds one.
#[derive(Debug, PartialEq)]
struct Failure {
    kind: ErrorKind,
    args: [i64; 5],
    text: Bytes,
}

type Outcome = Result<Bytes, Failure>;

/// The call a test checks, and its result on the operands of a row.
struct Call<'a> {
    name: &'a str,
    flags: u16,
    ty: T,
    operands: Vec<Operand>,
    /// The immediates after the declared types.
    imms: Vec<i64>,
    /// The operands that do not change from row to row, for an operation that
    /// takes no others.
    fixed: &'a [usize],
}

impl<'a> Call<'a> {
    fn new(name: &'a str, ty: T, operands: Vec<Operand>) -> Self {
        Self {
            name,
            flags: 0,
            ty,
            operands,
            imms: vec![],
            fixed: &[],
        }
    }

    fn negated(mut self, is_negated: bool) -> Self {
        self.flags = if is_negated { flags::NEGATED } else { 0 };
        self
    }
}

impl Operand {
    fn of<const N: usize>(ty: T, values: impl IntoIterator<Item = [u8; N]>) -> Self {
        assert_eq!(ty.fixed_width(), Some(N), "{ty}");
        let cells = values.into_iter().map(|value| Some(value.to_vec()));
        Self { ty, cells: cells.collect() }
    }

    fn words<const N: usize>(ty: T, values: &[[u64; N]]) -> Self {
        assert_eq!(ty.fixed_width(), Some(8 * N), "{ty}");
        let cells = values.iter().map(|value| Some(words_bytes(value)));
        Self { ty, cells: cells.collect() }
    }

    fn doubles(values: &[f64]) -> Self {
        Self::of(T::DOUBLE, values.iter().map(|value| value.to_le_bytes()))
    }

    fn texts<S: AsRef<str>>(ty: T, values: &[Option<S>]) -> Self {
        let encode = |text: &str| match ty {
            T::VARCHAR => text.as_bytes().to_vec(),
            _ => utf16(text),
        };
        let cells = values
            .iter()
            .map(|text| text.as_ref().map(|text| encode(text.as_ref())));
        Self { ty, cells: cells.collect() }
    }

    fn column(&self) -> Column {
        match self.ty {
            T::VARCHAR => Column::varchar(&self.cells),
            T::STRING => Column::strings(&self.cells),
            ty => {
                let bytes: Vec<u8> = self.cells.iter().flatten().flatten().copied().collect();
                let mut column = Column::strings(&[]);
                column.layout = layout::FIXED;
                column.ty = ty;
                column.data = bytes;
                // `Column::desc` checks the alignment
                column
            }
        }
    }

    fn constant(&self, w: &mut Writer, row: usize) -> u16 {
        match &self.cells[row] {
            Some(bytes) => w.constant(self.ty, bytes),
            None => w.null(self.ty),
        }
    }
}

fn words_bytes(words: &[u64]) -> Vec<u8> {
    words.iter().flat_map(|word| word.to_le_bytes()).collect()
}

/// Every combination of the values of `operands`, a row each.
fn cross(operands: Vec<Operand>) -> Vec<Operand> {
    let rows: usize = operands.iter().map(|operand| operand.cells.len()).product();
    let mut stride = rows;
    operands
        .into_iter()
        .map(|Operand { ty, cells }| {
            stride /= cells.len();
            let cells = (0..rows)
                .map(|row| cells[row / stride % cells.len()].clone())
                .collect();
            Operand { ty, cells }
        })
        .collect()
}

fn tiers() -> Vec<Tier> {
    Isa::ALL
        .iter()
        .filter_map(|&isa| Tier::new(isa).ok())
        .collect()
}

/// The value of a fixed-width type, as `f` returns it.
fn done<const N: usize>(value: [u8; N]) -> Outcome {
    Ok(Some(value.to_vec()))
}

fn is(value: bool) -> Outcome {
    done([value as u8])
}

fn fails(kind: ErrorKind, args: &[i64], text: Option<&Bytes>) -> Outcome {
    let mut all = [0; 5];
    all[..args.len()].copy_from_slice(args);
    Err(Failure { kind, args: all, text: text.cloned().flatten() })
}

/// Checks `call` on every tier: over columns, with each operand in turn, and
/// all of them, constant; over all rows, and over the rows a CASE selects.
fn check(call: &Call, expected: impl Fn(&[&Bytes]) -> Outcome) {
    let Call {
        name,
        flags,
        ty,
        operands,
        imms,
        fixed: always_fixed,
    } = call;
    let rows = operands[0].cells.len();
    let columns: Vec<Column> = operands.iter().map(Operand::column).collect();
    let selections: [&dyn Fn(usize) -> bool; 3] =
        [&|_| true, &|row| row % 7 == 3, &|row| row % 5 != 2];
    let flag_columns: Vec<Vec<u8>> = selections
        .iter()
        .map(|selected| (0..rows).map(|row| selected(row) as u8).collect())
        .collect();
    let mut descs: Vec<ColumnDesc> = columns.iter().map(Column::desc).collect();
    descs.extend(flag_columns.iter().map(|flags| fixed(T::BOOLEAN, flags)));
    // the operands that read the value of row `at` on every row
    let mut shapes: Vec<(Vec<usize>, usize)> = vec![];
    let some_rows = [0, 1, rows / 3, rows / 2, rows - 1];
    if always_fixed.is_empty() {
        shapes.push((vec![], 0));
        for constant in 0..operands.len() {
            shapes.extend(some_rows.map(|at| (vec![constant], at)));
        }
    } else {
        // every combination of their values, once
        let mut seen = HashSet::new();
        let values = |row: usize| -> Vec<&Bytes> {
            let cells = always_fixed.iter().map(|&at| &operands[at].cells[row]);
            cells.collect()
        };
        let firsts = (0..rows).filter(|&row| seen.insert(values(row)));
        shapes.extend(firsts.map(|at| (always_fixed.to_vec(), at)));
    }
    shapes.extend(some_rows.map(|at| ((0..operands.len()).collect(), at)));
    let tas = TestAllocatorState::new();
    for (constants, at) in shapes {
        let row_of = |operand: usize, row: usize| {
            if constants.contains(&operand) {
                at
            } else {
                row
            }
        };
        let mut w = Writer::default();
        for selection in 0..selections.len() {
            let when =
                (selection > 0).then(|| w.column((operands.len() + selection) as u32, T::BOOLEAN));
            let args: Vec<u16> = operands
                .iter()
                .enumerate()
                .map(|(index, operand)| {
                    if constants.contains(&index) {
                        operand.constant(&mut w, at)
                    } else {
                        w.column(index as u32, operand.ty)
                    }
                })
                .collect();
            let mut declared: Vec<i64> = operands
                .iter()
                .map(|operand| operand.ty.code() as i64)
                .collect();
            declared.extend(imms);
            let result = w.instr(name, *flags, *ty, &args, &declared);
            let root = match when {
                Some(when) => w.call("CASE", *ty, &[when, result]),
                None => result,
            };
            w.root(root);
        }
        let case = |tier: Tier| {
            format!(
                "{name} {flags} [{}] -> {ty}, constants {constants:?} of row {at}, {:?}",
                operands
                    .iter()
                    .map(|operand| operand.ty.to_string())
                    .collect::<Vec<_>>()
                    .join(", "),
                tier.isa()
            )
        };
        for tier in tiers() {
            let program = parse(&w, &tas).unwrap_or_else(|e| panic!("{e}: {}", case(tier)));
            let mut s = State::new(shared(program, &tas), tier, tas.allocator()).unwrap();
            s.open().unwrap();
            if let [error] = s.errors() {
                // the setup of a prepared kernel failed
                let row: Vec<&Bytes> = operands
                    .iter()
                    .enumerate()
                    .map(|(index, operand)| &operand.cells[row_of(index, 0)])
                    .collect();
                let failure = expected(&row).expect_err(&case(tier));
                assert_eq!(failure_of(error), failure, "{}", case(tier));
                continue;
            }
            let mut allocations = 0;
            for batch in 0..4 {
                // SAFETY: the columns outlive the evaluation.
                unsafe { s.evaluate(&descs, rows) }.unwrap();
                let last =
                    std::mem::replace(&mut allocations, tas.malloc_count() + tas.realloc_count());
                // the first batch evaluates in pieces, the second as a whole
                if batch > 1 {
                    assert_eq!(allocations, last, "a warm state allocates: {}", case(tier));
                }
            }
            let null = null_of(*ty);
            let mut failures = Vec::new();
            for (selection, output) in s.outputs().iter().enumerate() {
                let values = cells(output, *ty, rows);
                for (row, value) in values.iter().enumerate() {
                    let cells: Vec<&Bytes> = operands
                        .iter()
                        .enumerate()
                        .map(|(index, operand)| &operand.cells[row_of(index, row)])
                        .collect();
                    let expected = if selections[selection](row) {
                        expected(&cells).unwrap_or_else(|failure| {
                            failures.push((selection as u16, row as u32, failure));
                            null.clone()
                        })
                    } else {
                        null.clone()
                    };
                    assert_eq!(
                        *value,
                        expected,
                        "row {row} of selection {selection}, {cells:?}: {}",
                        case(tier)
                    );
                }
            }
            let errors: Vec<_> = s
                .errors()
                .iter()
                .map(|error| (error.root, error.row, failure_of(error)))
                .collect();
            assert_eq!(errors, failures, "{}", case(tier));
        }
    }
}

fn null_of(ty: T) -> Bytes {
    let width = ty.fixed_width()?;
    crate::kernel::expr::types::null_bytes(ty).map(|bytes| bytes[..width].to_vec())
}

/// The cells of an output of the type `ty`.
fn cells(output: &OutputDesc, ty: T, rows: usize) -> Vec<Bytes> {
    let Some(width) = ty.fixed_width() else {
        return read(output, rows);
    };
    assert_eq!(output.layout, layout::FIXED);
    let held = output.rows as usize;
    assert!(held == rows || held == 1);
    // SAFETY: the output holds its bytes until the next evaluation.
    let bytes = unsafe { std::slice::from_raw_parts(output.data as *const u8, held * width) };
    let one = |row: usize| Some(bytes[row % held * width..][..width].to_vec());
    match ty {
        T::DOUBLE => (0..rows).map(|row| known(double(&one(row)))).collect(),
        _ => (0..rows).map(one).collect(),
    }
}

/// The bytes of a DOUBLE; the CPU chooses the sign of a NaN it computes.
fn known(value: f64) -> Bytes {
    let value = if value.is_nan() { f64::NAN } else { value };
    Some(value.to_le_bytes().to_vec())
}

/// The failure an error records, with the text it points at.
fn failure_of(error: &CellError) -> Failure {
    const KINDS: [ErrorKind; 6] = [
        ErrorKind::InconvertibleChar,
        ErrorKind::InvalidIpv4,
        ErrorKind::InconvertibleText,
        ErrorKind::InvalidNetwork,
        ErrorKind::InvalidCoordinate,
        ErrorKind::InvalidGeohashPrefix,
    ];
    let kind = KINDS
        .into_iter()
        .find(|&kind| kind as u16 == error.kind)
        .unwrap_or_else(|| panic!("{error:?}"));
    let &CellError { a, b, c, d, e, .. } = error;
    let has_text = matches!(
        kind,
        ErrorKind::InvalidIpv4 | ErrorKind::InconvertibleText | ErrorKind::InvalidNetwork
    );
    if !has_text {
        return Failure { kind, args: [a, b, c, d, e], text: None };
    }
    let unit = if c as i32 == T::VARCHAR.code() { 1 } else { 2 };
    // SAFETY: the text of a record lasts until the next evaluation; an empty
    // one is not read.
    let text = match b {
        0 => vec![],
        _ => unsafe { std::slice::from_raw_parts(a as *const u8, b as usize * unit) }.to_vec(),
    };
    Failure { kind, args: [0, b, c, d, e], text: Some(text) }
}

fn array<const N: usize>(cell: &Bytes) -> [u8; N] {
    cell.as_deref().unwrap().try_into().unwrap()
}

fn double(cell: &Bytes) -> f64 {
    f64::from_le_bytes(array(cell))
}

/// The text of a cell, `None` for NULL and for a VARCHAR that is no UTF-8.
fn text(ty: T, cell: &Bytes) -> Option<String> {
    let bytes = cell.as_ref()?;
    match ty {
        T::VARCHAR => String::from_utf8(bytes.clone()).ok(),
        _ => {
            let units: Vec<u16> = bytes
                .as_chunks::<2>()
                .0
                .iter()
                .map(|&unit| u16::from_le_bytes(unit))
                .collect();
            Some(String::from_utf16_lossy(&units))
        }
    }
}

fn encoded(ty: T, text: &str) -> Outcome {
    Ok(Some(match ty {
        T::VARCHAR => text.as_bytes().to_vec(),
        _ => utf16(text),
    }))
}

const TEXTS: [T; 2] = [T::VARCHAR, T::STRING];
const NULL: u64 = 1 << 63;
/// INTERVAL of microseconds, as Java encodes it.
const INTERVAL: T = T::of(tag::INTERVAL as i32 | 1 << 17);

/// Values of `N` words around those that decide a comparison or a carry, and
/// NULL, whose words appear in others too.
fn wide_samples<const N: usize>(rng: &mut StdRng) -> Vec<[u64; N]> {
    let words = [0, 1, NULL, NULL - 1, NULL + 1, u64::MAX, 0xFF];
    let mut out = vec![[NULL; N], [0; N], [u64::MAX; N], [1; N]];
    for at in 0..N {
        for word in words {
            for rest in [0, u64::MAX, NULL] {
                let mut value = [rest; N];
                value[at] = word;
                out.push(value);
            }
        }
    }
    out.extend((0..9).map(|_| std::array::from_fn(|_| rng.random::<u64>())));
    out
}

/// The bytes of a number, the highest first, which order as the number does.
fn descending(cell: &Bytes) -> Vec<u8> {
    cell.as_ref().unwrap().iter().rev().copied().collect()
}

#[test]
fn words_compare_add_and_build() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let pairs = wide_samples::<2>(&mut rng);
    let quads = wide_samples::<4>(&mut rng);
    let null = words_bytes(&[NULL; 4]);
    for is_negated in [false, true] {
        for (name, ty) in [("EQ_UUID", T::UUID), ("EQ_LONG128", T::LONG128)] {
            let operands = cross(vec![Operand::words(ty, &pairs), Operand::words(ty, &pairs)]);
            let call = Call::new(name, T::BOOLEAN, operands).negated(is_negated);
            check(&call, |row| is((row[0] == row[1]) != is_negated));
        }
        let operands = || {
            cross(vec![
                Operand::words(T::LONG256, &quads),
                Operand::words(T::LONG256, &quads),
            ])
        };
        let call = Call::new("EQ_LONG256", T::BOOLEAN, operands()).negated(is_negated);
        check(&call, |row| is((row[0] == row[1]) != is_negated));
        let call = Call::new("LT_LONG256", T::BOOLEAN, operands()).negated(is_negated);
        check(&call, |row| {
            let has_null = row.iter().any(|cell| cell.as_ref() == Some(&null));
            is(!has_null && (descending(row[0]) < descending(row[1])) != is_negated)
        });
    }
    let operands = cross(vec![
        Operand::words(T::LONG256, &quads),
        Operand::words(T::LONG256, &quads),
    ]);
    check(&Call::new("ADD_LONG256", T::LONG256, operands), |row| {
        if row.iter().any(|cell| cell.as_ref() == Some(&null)) {
            return Ok(Some(null.clone()));
        }
        // byte by byte, as on paper
        let mut carry = 0;
        let numbers = array::<32>(row[0]).into_iter().zip(array::<32>(row[1]));
        let sum = numbers.map(|(a, b)| {
            let total = a as u32 + b as u32 + carry;
            carry = total >> 8;
            total as u8
        });
        Ok(Some(sum.collect()))
    });
    let longs = |count: usize| {
        let values = [0i64, 1, -1, i64::MIN, i64::MAX];
        let operand = || Operand::of(T::LONG, values.map(i64::to_le_bytes));
        cross((0..count).map(|_| operand()).collect())
    };
    let joined = |row: &[&Bytes]| Ok(Some(row.iter().flat_map(|cell| array::<8>(cell)).collect()));
    check(&Call::new("TO_UUID", T::UUID, longs(2)), joined);
    check(&Call::new("TO_LONG128", T::LONG128, longs(2)), joined);
    check(&Call::new("TO_LONG256", T::LONG256, longs(4)), joined);
}

/// The canonical text of a UUID, as the standard library formats its words.
fn uuid_text(low: u64, high: u64) -> String {
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        high >> 32,
        high >> 16 & 0xFFFF,
        high & 0xFFFF,
        low >> 48,
        low & 0xFFFF_FFFF_FFFF
    )
}

/// Texts that spell a UUID, and some that nearly do.
fn uuid_samples(rng: &mut StdRng) -> Vec<Option<String>> {
    let mut out = vec![None, Some(String::new()), Some("a".into())];
    for value in [[0, 0], [NULL, NULL], [u64::MAX, 1]] {
        out.push(Some(uuid_text(value[0], value[1])));
    }
    for _ in 0..6 {
        let text = uuid_text(rng.random(), rng.random());
        out.push(Some(text.to_uppercase()));
        // a dash too few, one too many, and one in place of a digit
        out.push(Some(text.replacen('-', "", 1)));
        out.push(Some(format!("{text}-")));
        out.push(Some(text.replacen(|c: char| c != '-', "-", 1)));
        // a character that is no digit in either half, and one past ASCII
        for (at, bad) in [(3, "g"), (30, "g"), (20, "\u{e9}"), (0, "\u{130}")] {
            let mut text = text.clone();
            text.replace_range(at..at + bad.len(), bad);
            out.push(Some(text));
        }
        out.push(Some(text));
    }
    out
}

/// The words of a UUID, each `None` when its half of `text` has another
/// character than a digit.
fn uuid_words(text: &str) -> [Option<u64>; 2] {
    let chars: Vec<char> = text.chars().collect();
    if chars.len() != 36 || text.len() != 36 {
        // a character past ASCII takes two bytes of a VARCHAR
        if chars.len() != 36 {
            return [None; 2];
        }
    }
    if [8, 13, 18, 23].iter().any(|&at| chars[at] != '-') {
        return [None; 2];
    }
    let half = |range: std::ops::Range<usize>| {
        let digits: String = range
            .filter(|at| ![8, 13, 18, 23].contains(at))
            .map(|at| chars[at])
            .collect();
        u64::from_str_radix(&digits, 16).ok()
    };
    [half(19..36), half(0..18)]
}

#[test]
fn a_uuid_reads_from_text_and_shows_as_text() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let mut ids = wide_samples::<2>(&mut rng);
    let texts = uuid_samples(&mut rng);
    ids.extend(texts.iter().flatten().filter_map(|text| {
        let [low, high] = uuid_words(text);
        Some([low?, high?])
    }));
    for ty in TEXTS {
        let operands = vec![Operand::words(T::UUID, &ids)];
        check(&Call::new("CAST", ty, operands), |row| {
            let [low, high] = [0, 8]
                .map(|at| u64::from_le_bytes(array::<16>(row[0])[at..at + 8].try_into().unwrap()));
            if low == NULL && high == NULL {
                return Ok(None);
            }
            encoded(ty, &uuid_text(low, high))
        });
        let operands = vec![Operand::texts(ty, &texts)];
        check(&Call::new("CAST", T::UUID, operands), |row| {
            let words = match text(ty, row[0]) {
                // of a VARCHAR, Java counts the bytes
                Some(text) if ty == T::VARCHAR && text.len() != 36 => [None; 2],
                Some(text) if ty == T::VARCHAR => byte_words(&text),
                Some(text) => uuid_words(&text),
                None => [None; 2],
            };
            Ok(Some(words_bytes(&words.map(|word| word.unwrap_or(NULL)))))
        });
        for is_negated in [false, true] {
            let operands = cross(vec![
                Operand::words(T::UUID, &ids),
                Operand::texts(ty, &texts),
            ]);
            let call = Call::new("EQ_UUID_STR", T::BOOLEAN, operands).negated(is_negated);
            check(&call, |row| {
                let expected = match text(ty, row[1]) {
                    None => Some(vec![[NULL; 2]]),
                    Some(text) => match uuid_words(&text) {
                        [Some(low), Some(high)] => Some(vec![[low, high]]),
                        _ => None,
                    },
                };
                let expected = expected.map(|words| words_bytes(&words[0]));
                is((expected.is_some() && *row[0] == expected) != is_negated)
            });
        }
    }
}

/// [`uuid_words`] of the bytes of `text`, each a character.
fn byte_words(text: &str) -> [Option<u64>; 2] {
    uuid_words(&text.bytes().map(|byte| byte as char).collect::<String>())
}

/// The decimal digits of an unsigned number, whose bytes are `bytes`, the
/// highest first.
fn decimal_digits(bytes: &[u8]) -> String {
    let mut digits = vec![0u32];
    for &byte in bytes {
        let mut carry = byte as u32;
        for digit in digits.iter_mut() {
            let total = *digit * 256 + carry;
            *digit = total % 10;
            carry = total / 10;
        }
        while carry > 0 {
            digits.push(carry % 10);
            carry /= 10;
        }
    }
    digits
        .iter()
        .rev()
        .map(|&digit| char::from_digit(digit, 10).unwrap())
        .collect()
}

/// Only an INT casts to an address. A CHAR or a narrower integer would convert
/// as another type than the overload of the cast reads it, which the lowering
/// has to state.
#[test]
fn an_int_alone_casts_to_an_address() {
    let tas = TestAllocatorState::new();
    for source in [T::BOOLEAN, T::BYTE, T::SHORT, T::CHAR, T::LONG, T::DOUBLE] {
        let mut w = Writer::default();
        let a = w.column(0, source);
        let root = w.call("CAST", T::IPV4, &[a]);
        w.root(root);
        assert!(parse(&w, &tas).is_err(), "{source}");
    }
    let ints = Operand::of(T::INT, [INT_NULL, 0, 1, -1, i32::MAX].map(i32::to_le_bytes));
    check(&Call::new("CAST", T::IPV4, vec![ints]), |row| {
        let int = i32::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
        done((if int == INT_NULL { 0 } else { int }).to_le_bytes())
    });
}

/// The text of a character is no UUID.
#[test]
fn a_character_casts_to_no_uuid() {
    let chars = Operand::of(T::CHAR, [0u16, b'a' as u16, 0xD800].map(u16::to_le_bytes));
    check(&Call::new("CAST", T::UUID, vec![chars]), |_| {
        Ok(null_of(T::UUID))
    });
}

#[test]
fn a_long256_casts_from_and_to_numbers() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let null = words_bytes(&[NULL; 4]);
    let of = |value: Option<i64>| {
        Ok(Some(match value {
            Some(value) => words_bytes(&[value as u64, 0, 0, 0]),
            None => null.clone(),
        }))
    };
    let to = |operand: Operand| Call::new("CAST", T::LONG256, vec![operand]);
    let bytes = (i8::MIN..=i8::MAX).map(i8::to_le_bytes);
    check(&to(Operand::of(T::BYTE, bytes)), |row| {
        of(Some(i8::from_le_bytes(array(row[0])) as i64))
    });
    let shorts = [i16::MIN, -1, 0, 1, i16::MAX].repeat(4);
    let shorts = shorts.iter().map(|value| value.to_le_bytes());
    check(&to(Operand::of(T::SHORT, shorts)), |row| {
        of(Some(i16::from_le_bytes(array(row[0])) as i64))
    });
    let flags = [0u8, 1, 1, 0, 1, 0, 0, 0, 1].map(|value| [value]);
    check(&to(Operand::of(T::BOOLEAN, flags)), |row| {
        of(Some(array::<1>(row[0])[0] as i64))
    });
    let ints = [i32::MIN, i32::MIN + 1, -1, 0, 1, 77, i32::MAX].repeat(3);
    let ints = ints.iter().map(|value| value.to_le_bytes());
    check(&to(Operand::of(T::INT, ints)), |row| {
        let value = i32::from_le_bytes(array(row[0]));
        of((value != i32::MIN).then_some(value as i64))
    });
    let longs = [i64::MIN, i64::MIN + 1, -1, 0, 1, 77, i64::MAX].repeat(3);
    for ty in [T::LONG, T::DATE, T::TIMESTAMP_MICRO, T::TIMESTAMP_NANO] {
        let longs = longs.iter().map(|value| value.to_le_bytes());
        check(&to(Operand::of(ty, longs)), |row| {
            let value = i64::from_le_bytes(array(row[0]));
            of((value != i64::MIN).then_some(value))
        });
    }
    let doubles = [
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
        0.0,
        -0.0,
        0.99,
        -1.99,
        1e18,
        -1e18,
        9_223_372_036_854_775_807.0,
        1e19,
        -1e19,
        -9_223_372_036_854_775_808.0,
        f64::MAX,
        f64::MIN_POSITIVE,
    ];
    // Java casts a number past a LONG to the nearest LONG, whose smallest is
    // no NULL here
    check(&to(Operand::doubles(&doubles)), |row| {
        let value = double(row[0]);
        of(value.is_finite().then_some(value as i64))
    });
    let floats = doubles.map(|value| (value as f32).to_le_bytes());
    check(&to(Operand::of(T::FLOAT, floats)), |row| {
        let value = f32::from_le_bytes(array(row[0]));
        of(value.is_finite().then_some(value as i64))
    });
    let chars: Vec<[u8; 2]> = ['0', '9', '5', '/', ':', '\0', 'a', '\u{660}']
        .map(|c| (c as u16).to_le_bytes())
        .repeat(3);
    check(&to(Operand::of(T::CHAR, chars)), |row| {
        let c = u16::from_le_bytes(array(row[0]));
        match char::from_u32(c as u32).and_then(|c| c.to_digit(10)) {
            Some(digit) => of(Some(digit as i64)),
            None => fails(
                ErrorKind::InconvertibleChar,
                &[c as i64, T::CHAR.code() as i64, T::LONG.code() as i64],
                None,
            ),
        }
    });

    let mut values = wide_samples::<4>(&mut rng);
    // numbers of every size
    values.extend((0..64).map(|_| {
        let bits = rng.random_range(0..=256);
        std::array::from_fn(|word: usize| match bits - 64 * word as i32 {
            65.. => rng.random(),
            kept if kept > 0 => rng.random::<u64>() >> (64 - kept.min(64)),
            _ => 0,
        })
    }));
    // halfway between two DOUBLE or FLOAT, unless a lower word holds a bit
    for half in [
        0x8000_0000_0000_0400,
        0x8000_0000_0000_0C00,
        0x8000_0080_0000_0000,
        0x8000_0180_0000_0000,
    ] {
        values.extend([
            [half, 0, 0, 0],
            [0, 0, half, 0],
            [0, 2, half, 0],
            [2, 0, half, 0],
        ]);
    }
    let from = |ty: T| Call::new("CAST", ty, vec![Operand::words(T::LONG256, &values)]);
    let low = |row: &[&Bytes]| i64::from_le_bytes(array::<32>(row[0])[..8].try_into().unwrap());
    check(&from(T::BOOLEAN), |row| {
        is(![0, i64::MIN].contains(&low(row)))
    });
    check(&from(T::BYTE), |row| done((low(row) as i8).to_le_bytes()));
    check(&from(T::SHORT), |row| done((low(row) as i16).to_le_bytes()));
    check(&from(T::CHAR), |row| done((low(row) as u16).to_le_bytes()));
    check(&from(T::INT), |row| {
        done(match low(row) {
            i64::MIN => i32::MIN.to_le_bytes(),
            value => (value as i32).to_le_bytes(),
        })
    });
    for ty in [T::LONG, T::DATE, T::TIMESTAMP_MICRO] {
        check(&from(ty), |row| done(low(row).to_le_bytes()));
    }
    // the standard library rounds the decimal digits of the number
    let digits = |row: &[&Bytes]| {
        (row[0].as_ref() != Some(&null)).then(|| decimal_digits(&descending(row[0])))
    };
    check(&from(T::DOUBLE), |row| {
        let value = digits(row).map_or(f64::NAN, |digits| digits.parse().unwrap());
        done(value.to_le_bytes())
    });
    check(&from(T::FLOAT), |row| {
        let value = digits(row).map_or(f32::NAN, |digits| digits.parse().unwrap());
        done(value.to_le_bytes())
    });
}

/// The digits of `cell`, a LONG256, by whole bytes and without leading zeros.
fn long256_digits(cell: &Bytes) -> String {
    let bytes = descending(cell);
    let from = bytes.iter().position(|&byte| byte != 0).unwrap_or(31);
    bytes[from..]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// The bytes of the number of at most 64 hexadecimal `digits`.
fn long256_bytes(digits: &str) -> Bytes {
    let padded = format!("{digits:0>64}");
    let mut bytes = Vec::new();
    for at in (0..64).step_by(2) {
        bytes.push(u8::from_str_radix(&padded[at..at + 2], 16).ok()?);
    }
    bytes.reverse();
    Some(bytes)
}

#[test]
fn a_long256_reads_from_text_and_shows_as_text() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let null: Bytes = Some(words_bytes(&[NULL; 4]));
    let values = wide_samples::<4>(&mut rng);
    let numbers = Operand::words(T::LONG256, &values);
    // the texts a cast reads, and those only a comparison reads
    let mut texts: Vec<Option<String>> = [
        "",
        "0",
        "0x",
        "0x0",
        "0X12",
        "0x12",
        "0xff",
        "0xFF",
        "ff",
        "0xfg",
        "zz12",
        "0x 1",
        "0x\u{e9}",
        "0x\u{661}1",
    ]
    .iter()
    .map(|text| Some(text.to_string()))
    .collect();
    texts.push(None);
    for count in [2, 15, 16, 17, 32, 34, 63, 64, 65, 66] {
        texts.push(Some(format!("0x{}", "a7".repeat(33)[..count].to_owned())));
    }
    texts.extend(
        numbers
            .cells
            .iter()
            .step_by(5)
            .map(|cell| Some(format!("0x{}", long256_digits(cell)))),
    );
    for ty in TEXTS {
        let operands = vec![Operand::words(T::LONG256, &values)];
        check(&Call::new("CAST", ty, operands), |row| {
            if *row[0] == null {
                return Ok(None);
            }
            encoded(ty, &format!("0x{}", long256_digits(row[0])))
        });
        let operands = vec![Operand::texts(ty, &texts)];
        check(&Call::new("CAST", T::LONG256, operands), |row| {
            let text = text(ty, row[0]).unwrap_or_default();
            let digits = text.strip_prefix("0x").filter(|digits| {
                !digits.is_empty()
                    && digits.len() <= 64
                    && digits.len() % 2 == 0
                    && digits.bytes().all(|c| c.is_ascii_hexdigit())
            });
            Ok(digits.map_or(null.clone(), long256_bytes))
        });
    }
    for is_negated in [false, true] {
        let mut call = Call::new(
            "EQ_LONG256_STR",
            T::BOOLEAN,
            cross(vec![
                numbers_every(&values, 9),
                Operand::texts(T::STRING, &texts),
            ]),
        )
        .negated(is_negated);
        call.fixed = &[1];
        check(&call, |row| {
            let Some(text) = text(T::STRING, row[1]) else {
                return is((*row[0] == null) != is_negated);
            };
            // whatever the first two characters are
            let digits: String = text.chars().skip(2).collect();
            if digits.chars().count() > 64 || !digits.chars().all(|c| c.is_ascii_hexdigit()) {
                let units = text.encode_utf16().count() as i64;
                let (string, long256) = (T::STRING.code() as i64, T::LONG256.code() as i64);
                return fails(
                    ErrorKind::InconvertibleText,
                    &[0, units, string, string | long256 << 32],
                    Some(row[1]),
                );
            }
            is((*row[0] == long256_bytes(&digits)) != is_negated)
        });
    }
}

fn numbers_every(values: &[[u64; 4]], step: usize) -> Operand {
    let values: Vec<_> = values.iter().copied().step_by(step).collect();
    Operand::words(T::LONG256, &values)
}

/// Geohashes of `bits` bits, NULL among them, in their storage.
fn geohashes(bits: u32) -> Operand {
    let ty = T::geohash(bits);
    let max = (1i64 << bits) - 1;
    let values = [-1, 0, 1, max, max / 2, max / 3, max / 5, max - 1, max / 7];
    let width = ty.fixed_width().unwrap();
    let cells = values
        .iter()
        .map(|value| Some(value.min(&max).to_le_bytes()[..width].to_vec()));
    Operand { ty, cells: cells.collect() }
}

/// The geohash of a cell, sign-extended.
fn hash(cell: &Bytes) -> i64 {
    let bytes = cell.as_ref().unwrap();
    let fill = if bytes[bytes.len() - 1] & 0x80 != 0 {
        0xFF
    } else {
        0
    };
    let mut word = [fill; 8];
    word[..bytes.len()].copy_from_slice(bytes);
    i64::from_le_bytes(word)
}

/// `hash` in the storage of `ty`.
fn stored(ty: T, hash: i64) -> Outcome {
    Ok(Some(
        hash.to_le_bytes()[..ty.fixed_width().unwrap()].to_vec(),
    ))
}

/// The first `bits` bits of `text` in the base 32 of geohashes, as a text of
/// binary digits.
fn hash_bits(text: &str, bits: u32) -> Option<i64> {
    const ALPHABET: &str = "0123456789bcdefghjkmnpqrstuvwxyz";
    let mut binary = String::new();
    for c in text.chars().take(bits.div_ceil(5) as usize) {
        let digit = ALPHABET
            .find(c.to_ascii_lowercase())
            .filter(|_| c.is_ascii())?;
        binary += &format!("{digit:05b}");
    }
    let binary = binary.get(..bits as usize)?;
    i64::from_str_radix(binary, 2).ok()
}

/// Precisions at both ends of each storage, and some in its middle.
const PRECISIONS: [u32; 12] = [1, 3, 5, 7, 8, 10, 15, 16, 31, 32, 45, 60];

#[test]
fn geohashes_compare_shorten_and_show() {
    for (index, bits) in PRECISIONS.into_iter().enumerate() {
        let ty = T::geohash(bits);
        assert_eq!(ty.geohash_bits(), Some(bits));
        for is_negated in [false, true] {
            let operands = cross(vec![geohashes(bits), geohashes(bits)]);
            let call = Call::new("EQ_GEOHASH", T::BOOLEAN, operands).negated(is_negated);
            check(
                &call,
                |row| is((hash(row[0]) == hash(row[1])) != is_negated),
            );
            // another precision: they differ, unless one is the constant NULL
            let other = PRECISIONS[(index + 5) % PRECISIONS.len()];
            for (is_first, is_null) in [(false, false), (false, true), (true, false), (true, true)]
            {
                let mut w = Writer::default();
                let hashes = geohashes(bits);
                let column = w.column(0, ty);
                let ty = T::geohash(other);
                let hash = if is_null { [0xFF; 8] } else { [0; 8] };
                let constant = w.constant(ty, &hash[..ty.fixed_width().unwrap()]);
                let args = if is_first {
                    [constant, column]
                } else {
                    [column, constant]
                };
                let flags = if is_negated { flags::NEGATED } else { 0 };
                let eq = w.call_flags("EQ_GEOHASH", flags, T::BOOLEAN, &args);
                w.root(eq);
                let tas = TestAllocatorState::new();
                let rows = hashes.cells.len();
                let column = hashes.column();
                let out = evaluate::<u8>(&mut state(&w, &tas), &[column.desc()], rows);
                let expected = |row: usize| (is_null && row == 0) != is_negated;
                let expected: Vec<u8> = (0..rows).map(|row| expected(row) as u8).collect();
                assert_eq!(out, [expected], "{bits} {other} {is_first} {is_null}");
            }
        }
        for shorter in PRECISIONS.into_iter().filter(|&shorter| shorter < bits) {
            let ty = T::geohash(shorter);
            check(
                &Call::new("CAST", ty, vec![geohashes(bits)]),
                |row| match hash(row[0]) {
                    -1 => stored(ty, -1),
                    hash => stored(ty, hash / (1 << (bits - shorter))),
                },
            );
        }
        for ty in TEXTS {
            check(&Call::new("CAST", ty, vec![geohashes(bits)]), |row| {
                let hash = hash(row[0]);
                if hash == -1 {
                    return encoded(ty, "");
                }
                let binary = format!("{hash:0width$b}", width = bits as usize);
                if bits % 5 != 0 {
                    return encoded(ty, &binary);
                }
                let chars: Vec<u8> = binary
                    .as_bytes()
                    .chunks(5)
                    .map(|digit| {
                        let digit = std::str::from_utf8(digit).unwrap();
                        let digit = usize::from_str_radix(digit, 2).unwrap();
                        b"0123456789bcdefghjkmnpqrstuvwxyz"[digit]
                    })
                    .collect();
                encoded(ty, std::str::from_utf8(&chars).unwrap())
            });
        }
    }
}

#[test]
fn a_cast_to_more_bits_takes_null_alone() {
    let tas = TestAllocatorState::new();
    let (from, to) = (T::geohash(5), T::geohash(20));
    let program = |hash: Option<u8>| {
        let mut w = Writer::default();
        let a = match hash {
            Some(hash) => w.constant(from, &[hash]),
            None => w.column(0, from),
        };
        let cast = w.call("CAST", to, &[a]);
        w.root(cast);
        w
    };
    let mut s = state(&program(Some(0xFF)), &tas);
    assert_eq!(evaluate::<i32>(&mut s, &[], 3), [[-1; 3]]);
    for hash in [Some(7), None] {
        assert!(parse_error(&program(hash), &tas).contains("unsupported operation"));
    }
}

#[test]
fn a_geohash_reads_from_text_and_from_numbers() {
    let texts: Vec<Option<String>> = [
        "",
        "s",
        "S",
        "a",
        "sp",
        "sp05",
        "spa",
        "SP052W92P1XT",
        "sp052w92p1xt9999",
        "9v1s8hm7wpkssv1h",
        "zzzzzzzzzzzz",
        "000000000000",
        "spi52w92p1x",
        "\u{e9}sp052w92p1",
        "sp052w92p1x\u{e9}",
        "sp052 ",
        "spl",
        "spo",
        "s\u{212a}",
    ]
    .iter()
    .map(|text| Some(text.to_string()))
    .chain([None])
    .collect();
    for bits in PRECISIONS {
        let ty = T::geohash(bits);
        for encoding in TEXTS {
            // of a VARCHAR, Java counts the bytes, but finds a wrong character
            // in either
            let parsed = |cell: &Bytes| {
                let text = text(encoding, cell).unwrap_or_default();
                hash_bits(&text, bits).unwrap_or(-1)
            };
            let operands = vec![Operand::texts(encoding, &texts)];
            check(&Call::new("CAST", ty, operands), |row| {
                stored(ty, parsed(row[0]))
            });
            for is_negated in [false, true] {
                let mut hashes = geohashes(bits);
                let more = texts
                    .iter()
                    .flatten()
                    .filter_map(|text| hash_bits(text, bits));
                hashes
                    .cells
                    .extend(more.map(|hash| stored(ty, hash).unwrap()));
                let operands = cross(vec![hashes, Operand::texts(encoding, &texts)]);
                let call = Call::new("EQ_GEOHASH_STR", T::BOOLEAN, operands).negated(is_negated);
                check(&call, |row| {
                    is((hash(row[0]) == parsed(row[1])) != is_negated)
                });
            }
        }
        let chars = ['s', 'S', 'a', '\0', '0', 'z', '\u{e9}', 'K', '\u{212a}'];
        let operands = vec![Operand::of(
            T::CHAR,
            chars.map(|c| (c as u16).to_le_bytes()),
        )];
        check(&Call::new("CAST", ty, operands), |row| {
            let c = u16::from_le_bytes(array(row[0]));
            let text: String = char::from_u32(c as u32).into_iter().collect();
            stored(ty, hash_bits(&text, bits).unwrap_or(-1))
        });
        // a number is the bits of the geohash, cut to its storage
        let bytes = [0i8, 1, -1, i8::MIN, i8::MAX].map(i8::to_le_bytes);
        let operands = vec![Operand::of(T::BYTE, bytes)];
        check(&Call::new("CAST", ty, operands), |row| {
            stored(ty, i8::from_le_bytes(array(row[0])) as i64)
        });
        let shorts = [0i16, 1, -1, i16::MIN, i16::MAX].map(i16::to_le_bytes);
        let operands = vec![Operand::of(T::SHORT, shorts)];
        check(&Call::new("CAST", ty, operands), |row| {
            stored(ty, i16::from_le_bytes(array(row[0])) as i64)
        });
        let ints = [0, 1, -1, i32::MIN, i32::MIN + 1, i32::MAX, 77].map(i32::to_le_bytes);
        let operands = vec![Operand::of(T::INT, ints)];
        check(
            &Call::new("CAST", ty, operands),
            |row| match i32::from_le_bytes(array(row[0])) {
                i32::MIN => stored(ty, -1),
                value => stored(ty, value as i64),
            },
        );
        for number in [T::LONG, T::DATE, T::TIMESTAMP_MICRO] {
            let longs = [0, 1, -1, i64::MIN, i64::MIN + 1, i64::MAX, 77].map(i64::to_le_bytes);
            let operands = vec![Operand::of(number, longs)];
            check(
                &Call::new("CAST", ty, operands),
                |row| match i64::from_le_bytes(array(row[0])) {
                    i64::MIN => stored(ty, -1),
                    value => stored(ty, value),
                },
            );
        }
    }
}

#[test]
fn a_comparison_reads_a_malformed_varchar_as_null() {
    let tas = TestAllocatorState::new();
    let hash = T::geohash(10);
    let id = [7u64, 9];
    let mut w = Writer::default();
    for name in ["EQ_GEOHASH_STR", "EQ_UUID_STR"] {
        let ty = if name == "EQ_UUID_STR" { T::UUID } else { hash };
        let a = w.column((ty == T::UUID) as u32, ty);
        let text = w.column(2, T::VARCHAR);
        let eq = w.call(name, T::BOOLEAN, &[a, text]);
        w.root(eq);
    }
    let text = w.column(2, T::VARCHAR);
    let cast = w.call("CAST", hash, &[text]);
    w.root(cast);
    let mut s = state(&w, &tas);
    let malformed = [b"sp".as_slice(), &[0xFF]].concat();
    let column = Column::varchar(&[Some(malformed.clone()), Some(malformed), Some(vec![0xC3])]);
    let hashes = [-1i16, 24 << 5 | 21, -1];
    let ids = [[NULL; 2], id, [NULL; 2]];
    // SAFETY: the columns outlive the evaluation.
    unsafe {
        s.evaluate(
            &[fixed(hash, &hashes), fixed(T::UUID, &ids), column.desc()],
            3,
        )
    }
    .unwrap();
    let outputs = s.outputs();
    assert_eq!(values::<u8>(&outputs[0], 3), [1, 0, 1]);
    assert_eq!(values::<u8>(&outputs[1], 3), [1, 0, 1]);
    // a cast looks at the bytes it needs alone
    assert_eq!(
        values::<i16>(&outputs[2], 3),
        [24 << 5 | 21, 24 << 5 | 21, -1]
    );
}

#[test]
fn a_place_has_the_geohash_of_its_cell() {
    // halves the ranges in turn, the longitude first, as the definition does
    let cell_of = |lon: f64, lat: f64, bits: u32| {
        let mut ranges = [(-180.0, 180.0), (-90.0, 90.0)];
        let mut hash = 0i64;
        for bit in 0..bits {
            let axis = bit as usize % 2;
            let (min, max) = ranges[axis];
            let middle = (min + max) / 2.0;
            let is_above = [lon, lat][axis] >= middle;
            ranges[axis] = if is_above {
                (middle, max)
            } else {
                (min, middle)
            };
            hash = hash << 1 | is_above as i64;
        }
        hash
    };
    let lons = [
        -180.0,
        -122.41875,
        -0.0,
        0.0,
        11.25,
        179.99,
        180.1,
        -181.0,
        f64::INFINITY,
    ];
    let lats = [
        -90.0,
        -45.5,
        0.0,
        37.75,
        89.99,
        90.5,
        -90.5,
        f64::NEG_INFINITY,
    ];
    for bits in PRECISIONS {
        let ty = T::geohash(bits);
        let precision = Operand::of(T::INT, [(bits as i32).to_le_bytes()]);
        let operands = cross(vec![
            Operand::doubles(&lons),
            Operand::doubles(&lats),
            precision,
        ]);
        check(&Call::new("MAKE_GEOHASH", ty, operands), |row| {
            let (lon, lat) = (double(row[0]), double(row[1]));
            if lon.abs() > 180.0 || lat.abs() > 90.0 {
                return stored(ty, -1);
            }
            stored(ty, cell_of(lon, lat, bits))
        });
        // no range excludes NULL, which counts as the start of the range
        let operands = cross(vec![
            Operand::doubles(&[f64::NAN, 11.25]),
            Operand::doubles(&[f64::NAN, 37.75, 91.0]),
            Operand::of(T::INT, [(bits as i32).to_le_bytes()]),
        ]);
        check(&Call::new("MAKE_GEOHASH", ty, operands), |row| {
            let or = |value: f64, start: f64| if value.is_nan() { start } else { value };
            let (lon, lat) = (or(double(row[0]), -180.0), or(double(row[1]), -90.0));
            if lat > 90.0 {
                return stored(ty, -1);
            }
            stored(ty, cell_of(lon, lat, bits))
        });
    }
}

/// Whether the first bits of `value`, a geohash of `bits`, are `prefix`.
fn starts_with(value: i64, bits: u32, prefix: i64, prefix_bits: u32) -> bool {
    match (value, prefix) {
        (-1, _) | (_, -1) => value == prefix,
        _ if prefix_bits > bits => false,
        _ => value / (1 << (bits - prefix_bits)) == prefix,
    }
}

#[test]
fn a_geohash_lies_within_its_prefixes() {
    for bits in [5u32, 7, 8, 15, 16, 31, 32, 60] {
        for (first, second) in [(1, bits), (bits.div_ceil(2), bits / 3 + 1), (60, 6)] {
            let within = |row: &[&Bytes]| {
                let value = hash(row[0]);
                is(starts_with(value, bits, hash(row[1]), first)
                    || starts_with(value, bits, hash(row[2]), second))
            };
            // prefixes that change from row to row, or one that does
            let operands = || cross(vec![geohashes(bits), geohashes(first), geohashes(second)]);
            check(&Call::new("WITHIN_GEOHASH", T::BOOLEAN, operands()), within);
            // constants: a NULL is the prefix of NULL
            let mut call = Call::new("WITHIN_GEOHASH", T::BOOLEAN, operands());
            call.fixed = &[1, 2];
            check(&call, within);
        }
    }
}

#[test]
fn an_execution_value_that_is_no_prefix_fails() {
    let tas = TestAllocatorState::new();
    let (hash, short, long) = (T::geohash(10), T::geohash(5), T::geohash(15));
    for (ty, value, failure) in [
        (short, 24i64, None),
        (short, -1, Some(short)),
        (long, 24, Some(long)),
    ] {
        let mut w = Writer::default();
        let a = w.column(0, hash);
        let prefix = w.bind(0, ty);
        let within = w.instr(
            "WITHIN_GEOHASH",
            0,
            T::BOOLEAN,
            &[a, prefix],
            &[hash.code() as i64, ty.code() as i64, 41, 42],
        );
        w.root(within);
        let mut s = state(&w, &tas);
        s.set_bind(0, Some(&value.to_le_bytes()[..ty.fixed_width().unwrap()]))
            .unwrap();
        s.open().unwrap();
        match failure {
            None => {
                assert!(s.errors().is_empty());
                let hashes = [24i16 << 5 | 1, 23 << 5, -1];
                assert_eq!(
                    evaluate::<u8>(&mut s, &[fixed(hash, &hashes)], 3),
                    [[1, 0, 0]]
                );
            }
            Some(ty) => {
                let failure = failure_of(&s.errors()[0]);
                assert_eq!(failure.kind, ErrorKind::InvalidGeohashPrefix);
                assert_eq!(failure.args, [value, ty.code() as i64, 41, 0, 0]);
            }
        }
    }
    // nothing is within no prefix, nor NULL without a type within any
    for args in [vec![T::geohash(10)], vec![T::of(tag::NULL as i32), short]] {
        let mut w = Writer::default();
        let args: Vec<u16> = args
            .iter()
            .map(|&ty| w.constant(ty, &[0; 2][..ty.vector_width().unwrap()]))
            .collect();
        let within = w.call("WITHIN_GEOHASH", T::BOOLEAN, &args);
        w.root(within);
        assert_eq!(evaluate::<u8>(&mut state(&w, &tas), &[], 2), [[0; 2]]);
    }
}

#[test]
fn an_ipv4_reads_from_text_and_shows_as_text() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let mut addresses = vec![
        0u32,
        1,
        0xFF,
        0x0102_0304,
        u32::MAX,
        0x7FFF_FFFF,
        0x8000_0000,
    ];
    addresses.extend((0..40).map(|_| rng.random::<u32>()));
    let shown: Vec<Option<String>> = addresses
        .iter()
        .map(|&address| Some(Ipv4Addr::from(address).to_string()))
        .chain(
            [
                "null",
                "",
                "1.2.3",
                "1.2.3.4.",
                ".1.2.3.4",
                "1.2.3.256",
                "x",
                "1.2.3.4\u{e9}",
            ]
            .map(|text| Some(text.to_string())),
        )
        .chain([None])
        .collect();
    let parsed = |text: &str| match text {
        "null" => Some(0),
        _ => text
            .trim_matches('.')
            .parse::<Ipv4Addr>()
            .ok()
            .map(u32::from),
    };
    for ty in TEXTS {
        let operands = vec![Operand::of(
            T::IPV4,
            addresses.iter().map(|a| a.to_le_bytes()),
        )];
        check(
            &Call::new("CAST", ty, operands),
            |row| match u32::from_le_bytes(array(row[0])) {
                0 => Ok(None),
                address => encoded(ty, &Ipv4Addr::from(address).to_string()),
            },
        );
        check(
            &Call::new("CAST", T::IPV4, vec![Operand::texts(ty, &shown)]),
            |row| {
                let address = text(ty, row[0]).and_then(|text| parsed(&text));
                done(address.unwrap_or(0).to_le_bytes())
            },
        );
        // every operation but a cast fails on a text it cannot read
        let read = |cell: &Bytes| match text(ty, cell) {
            None => Ok(0),
            Some(text) => parsed(&text).ok_or_else(|| {
                let units = if ty == T::VARCHAR {
                    text.len()
                } else {
                    text.encode_utf16().count()
                };
                let args = [0, units as i64, ty.code() as i64];
                fails(ErrorKind::InvalidIpv4, &args, Some(cell)).unwrap_err()
            }),
        };
        let some = || {
            let addresses = addresses.iter().step_by(6).map(|a| a.to_le_bytes());
            Operand::of(T::IPV4, addresses)
        };
        for is_negated in [false, true] {
            let operands = cross(vec![some(), Operand::texts(ty, &shown)]);
            let mut call = Call::new("EQ_IPV4", T::BOOLEAN, operands).negated(is_negated);
            // a comparison reads its text once
            call.fixed = &[1];
            check(&call, |row| {
                let address = u32::from_le_bytes(array(row[0]));
                is((address == read(row[1])?) != is_negated)
            });
            let operands = cross(vec![Operand::texts(ty, &shown), some()]);
            let mut call = Call::new("LT_IPV4", T::BOOLEAN, operands).negated(is_negated);
            call.fixed = &[0];
            check(&call, |row| {
                let (a, b) = (read(row[0])?, u32::from_le_bytes(array(row[1])));
                // NULL equals NULL, and has no order otherwise
                is(match (a, b) {
                    (0, 0) => is_negated,
                    (0, _) | (_, 0) => false,
                    _ => (a < b) != is_negated,
                })
            });
        }
        let operands = cross(vec![some(), Operand::texts(ty, &shown)]);
        check(&Call::new("NULLIF", T::IPV4, operands), |row| {
            let address = u32::from_le_bytes(array(row[0]));
            done(if address == read(row[1])? { 0 } else { address }.to_le_bytes())
        });
    }
}

/// Texts of networks: the network each names, if it does.
const NETWORKS: [(&str, Option<(u32, u32)>); 14] = [
    ("1.2.3.4", Some((0x0102_0304, 32))),
    ("1.2.3.4/32", Some((0x0102_0304, 32))),
    ("1.2.3.4/24", Some((0x0102_0304, 24))),
    ("1.2.3/24", Some((0x0102_0300, 24))),
    ("1.2/9", Some((0x0102_0000, 9))),
    ("1/8", Some((0x0100_0000, 8))),
    ("0.0.0.0/0", Some((0, 0))),
    ("200.1.1.1/1", Some((0xC801_0101, 1))),
    ("1.2.3/32", None),
    ("1.2.3.4/33", None),
    ("1.2.3.4/a", None),
    ("1.2.3.256/8", None),
    ("", None),
    ("\u{e9}", None),
];

/// Java reads the address only where the text is a network an address may be in,
/// so the error of a malformed one shows there alone.
#[test]
fn a_network_no_address_is_in_reads_no_address() {
    let tas = TestAllocatorState::new();
    let networks = [
        Some("1.2.3.0/24"),
        Some("bad/200"),
        None,
        Some("1.2.3.4"),
        Some("1.2.3.4/32"),
    ];
    let malformed = Operand::texts(T::STRING, &[Some("no address"); 5]).column();
    let failed = |s: &State| -> Vec<u32> {
        let errors = s.errors().iter();
        errors
            .map(|error| {
                assert_eq!(error.kind, ErrorKind::InvalidIpv4 as u16);
                error.row
            })
            .collect()
    };
    for ty in TEXTS {
        for (name, at, is_inclusive) in [
            ("IPV4_CONTAINED_BY", 1, false),
            ("IPV4_CONTAINED_BY_OR_EQUAL", 1, true),
            ("IPV4_CONTAINS", 0, false),
            ("IPV4_CONTAINS_OR_EQUAL", 0, true),
        ] {
            let call = |network: &dyn Fn(&mut Writer) -> u16| {
                let mut w = Writer::default();
                let mut args = [w.column(0, T::STRING), network(&mut w)];
                if at == 0 {
                    args.reverse();
                }
                // the positions of the arguments follow their declared types
                let declared = |arg: u16| w.types[arg as usize].code() as i64;
                let imms = [declared(args[0]), declared(args[1]), 17, 18];
                let root = w.instr(name, 0, T::BOOLEAN, &args, &imms);
                w.root(root);
                state(&w, &tas)
            };
            let read = if is_inclusive { vec![0, 3, 4] } else { vec![0] };
            let mut s = call(&|w| w.column(1, ty));
            let texts = Operand::texts(ty, &networks).column();
            // SAFETY: the columns outlive the evaluation.
            unsafe { s.evaluate(&[malformed.desc(), texts.desc()], 5) }.unwrap();
            assert_eq!(failed(&s), read, "{name}");
            // a network of the execution, but for the one that fails it
            for (row, network) in networks.iter().enumerate().filter(|(row, _)| *row != 1) {
                let mut s = call(&|w| w.bind(0, ty));
                let network = Operand::texts(ty, &[*network]).cells.remove(0);
                s.set_bind(0, network.as_deref()).unwrap();
                s.open().unwrap();
                assert!(s.errors().is_empty());
                // SAFETY: the column outlives the evaluation.
                unsafe { s.evaluate(&[malformed.desc()], 1) }.unwrap();
                assert_eq!(
                    !failed(&s).is_empty(),
                    read.contains(&(row as u32)),
                    "{name} {row}"
                );
            }
        }
    }
}

#[test]
fn a_network_holds_the_addresses_under_its_mask() {
    let addresses = [
        0u32,
        0x0102_0304,
        0x0102_0305,
        0x0102_0380,
        0x0103_0304,
        0x017F_0000,
    ];
    let more = [0xC801_0102, 0x8000_0000, 0x7FFF_FFFF, u32::MAX, 0x0102_0300];
    let addresses = || {
        let all = addresses.into_iter().chain(more);
        Operand::of(T::IPV4, all.map(u32::to_le_bytes))
    };
    let texts: Vec<Option<&str>> = NETWORKS
        .iter()
        .map(|(text, _)| Some(*text))
        .chain([None])
        .collect();
    for ty in TEXTS {
        for (name, at, is_inclusive) in [
            ("IPV4_CONTAINED_BY", 1, false),
            ("IPV4_CONTAINED_BY_OR_EQUAL", 1, true),
            ("IPV4_CONTAINS", 0, false),
            ("IPV4_CONTAINS_OR_EQUAL", 0, true),
        ] {
            let operands = || {
                let mut operands = vec![addresses(), Operand::texts(ty, &texts)];
                if at == 0 {
                    operands.reverse();
                }
                cross(operands)
            };
            let network = |row: &[&Bytes]| {
                let text = text(ty, row[at])?;
                NETWORKS.iter().find(|(network, _)| *network == text)?.1
            };
            let holds = |row: &[&Bytes]| {
                let address = u32::from_le_bytes(array(row[1 - at]));
                network(row).is_some_and(|(first, length)| {
                    let kept = |address: u32| (address as u64) >> (32 - length);
                    (is_inclusive || length < 32) && kept(address) == kept(first)
                })
            };
            // a text that changes from row to row, and is no network, holds none
            let tas = TestAllocatorState::new();
            let mut w = Writer::default();
            let operands_of = operands();
            let columns: Vec<Column> = operands_of.iter().map(Operand::column).collect();
            let rows = operands_of[0].cells.len();
            let args = [0, 1].map(|index| w.column(index, operands_of[index as usize].ty));
            let result = w.call(name, T::BOOLEAN, &args);
            w.root(result);
            let expected: Vec<u8> = (0..rows)
                .map(|row| {
                    let cells: Vec<&Bytes> = operands_of.iter().map(|o| &o.cells[row]).collect();
                    holds(&cells) as u8
                })
                .collect();
            for tier in tiers() {
                let program = shared(parse(&w, &tas).unwrap(), &tas);
                let mut s = State::new(program, tier, tas.allocator()).unwrap();
                let descs: Vec<ColumnDesc> = columns.iter().map(Column::desc).collect();
                assert_eq!(
                    evaluate::<u8>(&mut s, &descs, rows),
                    std::slice::from_ref(&expected),
                    "{name}"
                );
            }
            // one that does not, and is none, fails the query
            let mut call = Call::new(name, T::BOOLEAN, operands());
            let fixed = [at];
            call.fixed = &fixed;
            call.imms = vec![17, 18];
            check(&call, |row| {
                if let (Some(cell), None) = (row[at], network(row)) {
                    let units = if ty == T::VARCHAR {
                        cell.len()
                    } else {
                        cell.len() / 2
                    };
                    let args = [0, units as i64, ty.code() as i64, 17 + at as i64];
                    return fails(ErrorKind::InvalidNetwork, &args, Some(row[at]));
                }
                is(holds(row))
            });
        }
        let texts = [
            Some("1.2.3.4"),
            Some("anything"),
            Some("anything/1"),
            Some("/32"),
            Some("x/0"),
            Some("x/33"),
            Some("x/-1"),
            Some("x/"),
            Some("x/8/8"),
            None,
        ];
        let masks = [u32::MAX, u32::MAX, 1 << 31, u32::MAX, 0, 0, 0, 0, 0, 0];
        let operands = vec![Operand::texts(ty, &texts)];
        check(&Call::new("NETMASK", T::IPV4, operands), |row| {
            let text = text(ty, row[0]);
            let at = texts.iter().position(|t| *t == text.as_deref()).unwrap();
            done(masks[at].to_le_bytes())
        });
    }
}

/// `count` operands of random coordinates, some of them odd.
fn coordinates(rng: &mut StdRng, count: usize, odd: &[f64], range: f64) -> Vec<Operand> {
    (0..count)
        .map(|_| {
            let values: Vec<f64> = (0..300)
                .map(|_| {
                    if rng.random_ratio(1, 8) {
                        odd[rng.random_range(0..odd.len())]
                    } else {
                        rng.random_range(-range..range)
                    }
                })
                .collect();
            Operand::doubles(&values)
        })
        .collect()
}

/// Java tests the sign bit of a difference that is no NaN.
fn is_inside(difference: f64) -> bool {
    difference.is_sign_positive() && !difference.is_nan()
}

#[test]
fn boxes_and_circles_hold_points() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let odd = [
        0.0,
        -0.0,
        1.0,
        -1.0,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ];
    let mut operands = coordinates(&mut rng, 6, &odd, 3.0);
    // boxes that are not empty
    for at in [4, 5] {
        for cell in &mut operands[at].cells {
            *cell = Some((double(cell) + 2.0).to_le_bytes().to_vec());
        }
    }
    let mut hits = std::cell::Cell::new(0);
    check(&Call::new("WITHIN_BOX", T::BOOLEAN, operands), |row| {
        let [x, y, min_x, min_y, max_x, max_y] = [0, 1, 2, 3, 4, 5].map(|at| double(row[at]));
        let is_in = [x - min_x, max_x - x, y - min_y, max_y - y]
            .into_iter()
            .all(is_inside);
        hits.set(hits.get() + is_in as usize);
        is(is_in)
    });
    assert!(*hits.get_mut() > 0);
    let operands = coordinates(&mut rng, 5, &odd, 3.0);
    check(&Call::new("WITHIN_RADIUS", T::BOOLEAN, operands), |row| {
        let [x, y, center_x, center_y, radius] = [0, 1, 2, 3, 4].map(|at| double(row[at]));
        let (dx, dy) = (x - center_x, y - center_y);
        is(radius >= 0.0 && is_inside(radius * radius - (dx * dx + dy * dy)))
    });
}

/// The error of the first of `points`, a latitude and a longitude each, out of
/// its range: the arguments that hold it are at `points`.
fn check_places(row: &[&Bytes], points: &[usize]) -> Result<(), Failure> {
    for &point in points {
        for (at, max, is_longitude) in [(point, 90.0, 0), (point + 1, 180.0, 1)] {
            let value = double(row[at]);
            if value < -max || value > max {
                let args = [value.to_bits() as i64, is_longitude, 100 + at as i64];
                fails(ErrorKind::InvalidCoordinate, &args, None)?;
            }
        }
    }
    Ok(())
}

fn scale(latitude: f64) -> f64 {
    111_320.0 * fdlibm::cos(latitude * (std::f64::consts::PI / 180.0))
}

#[test]
fn distances_on_the_globe() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let odd = [
        0.0,
        -0.0,
        90.0,
        -90.0,
        91.0,
        -180.5,
        f64::NAN,
        f64::INFINITY,
    ];
    let mut call = Call::new(
        "GEO_DISTANCE_METERS",
        T::DOUBLE,
        coordinates(&mut rng, 4, &odd, 60.0),
    );
    call.imms = vec![100, 101, 102, 103];
    // over columns, and with a constant first point, which nothing checks
    for (is_fixed, points) in [(false, &[0, 2][..]), (true, &[2])] {
        let distance = |row: &[&Bytes]| {
            let [lat1, lon1, lat2, lon2] = [0, 1, 2, 3].map(|at| double(row[at]));
            // an infinite value is NULL
            if [lat1, lon1, lat2, lon2]
                .iter()
                .any(|value| !value.is_finite())
            {
                return Ok(known(f64::NAN));
            }
            check_places(row, points)?;
            let scale = scale(if is_fixed { lat1 } else { (lat1 + lat2) * 0.5 });
            let (dx, dy) = ((lon2 - lon1) * scale, (lat2 - lat1) * 111_320.0);
            Ok(known((dx * dx + dy * dy).sqrt()))
        };
        check_shape(&call, if is_fixed { &[0, 1] } else { &[] }, distance);
    }
    let mut operands = coordinates(&mut rng, 5, &odd, 60.0);
    for cell in &mut operands[4].cells {
        *cell = Some((double(cell) * 50_000.0).to_le_bytes().to_vec());
    }
    let mut call = Call::new("GEO_WITHIN_RADIUS_LATLON", T::BOOLEAN, operands);
    call.imms = vec![100, 101, 102, 103, 104];
    for (is_fixed, points) in [(false, &[2, 0][..]), (true, &[0])] {
        let within = |row: &[&Bytes]| {
            let [lat, lon, center_lat, center_lon, radius] =
                [0, 1, 2, 3, 4].map(|at| double(row[at]));
            if [lat, lon, center_lat, center_lon, radius]
                .iter()
                .any(|value| !value.is_finite())
                || radius < 0.0
            {
                return is(false);
            }
            check_places(row, points)?;
            let dx = (lon - center_lon) * scale(center_lat);
            let dy = (lat - center_lat) * 111_320.0;
            is(is_inside(radius * radius - (dx * dx + dy * dy)))
        };
        check_shape(&call, if is_fixed { &[2, 3, 4] } else { &[] }, within);
    }
}

/// [`check`] of `call` with the operands `constants` constant, each of them
/// the value of the same row, and the others in columns.
fn check_shape(call: &Call, constants: &[usize], expected: impl Fn(&[&Bytes]) -> Outcome) {
    let rows = call.operands[0].cells.len();
    let every = if constants.is_empty() { rows } else { 7 };
    for at in (0..rows).step_by(every) {
        let operands = call
            .operands
            .iter()
            .map(|operand| Operand { ty: operand.ty, cells: operand.cells.clone() })
            .collect();
        let columns: Vec<Column> = call.operands.iter().map(Operand::column).collect();
        let descs: Vec<ColumnDesc> = columns.iter().map(Column::desc).collect();
        let shape = Call { operands, ..Call::new(call.name, call.ty, vec![]) };
        let mut w = Writer::default();
        let args: Vec<u16> = (0..shape.operands.len())
            .map(|index| {
                if constants.contains(&index) {
                    shape.operands[index].constant(&mut w, at)
                } else {
                    w.column(index as u32, shape.operands[index].ty)
                }
            })
            .collect();
        let mut imms = vec![T::DOUBLE.code() as i64; args.len()];
        imms.extend(&call.imms);
        let result = w.instr(call.name, call.flags, call.ty, &args, &imms);
        w.root(result);
        let tas = TestAllocatorState::new();
        for tier in tiers() {
            let program = shared(parse(&w, &tas).unwrap(), &tas);
            let mut s = State::new(program, tier, tas.allocator()).unwrap();
            // SAFETY: the columns outlive the evaluation.
            unsafe { s.evaluate(&descs, rows) }.unwrap();
            let out = cells(&s.outputs()[0], call.ty, rows);
            let mut failures = Vec::new();
            for (row, value) in out.iter().enumerate() {
                let row_cells: Vec<&Bytes> = shape
                    .operands
                    .iter()
                    .enumerate()
                    .map(|(index, operand)| {
                        &operand.cells[if constants.contains(&index) { at } else { row }]
                    })
                    .collect();
                let expected = expected(&row_cells).unwrap_or_else(|failure| {
                    failures.push((row as u32, failure));
                    null_of(call.ty)
                });
                assert_eq!(
                    *value,
                    expected,
                    "{} {row_cells:?} {:?}",
                    call.name,
                    tier.isa()
                );
            }
            let errors: Vec<_> = s
                .errors()
                .iter()
                .map(|error| (error.row, failure_of(error)))
                .collect();
            assert_eq!(errors, failures);
        }
    }
}

#[test]
fn a_call_reads_what_the_operands_before_leave_open() {
    // '?' is no digit: the cast fails wherever the operation reads it
    let tas = TestAllocatorState::new();
    let failed =
        |name: &str, ty: T, columns: &[Vec<f64>], failing: &[usize], constants: &[usize]| {
            let mut w = Writer::default();
            let bad = [b'?' as u16; 16];
            let args: Vec<u16> = (0..columns.len())
                .map(|index| {
                    if failing.contains(&index) {
                        let c = w.column(index as u32, T::CHAR);
                        w.call("CAST", T::DOUBLE, &[c])
                    } else if constants.contains(&index) {
                        w.constant(T::DOUBLE, &columns[index][0].to_le_bytes())
                    } else {
                        w.column(index as u32, T::DOUBLE)
                    }
                })
                .collect();
            let call = w.call(name, ty, &args);
            w.root(call);
            let rows = columns[0].len();
            let descs: Vec<ColumnDesc> = columns
                .iter()
                .enumerate()
                .map(|(index, values)| {
                    if failing.contains(&index) {
                        fixed(T::CHAR, &bad[..rows])
                    } else {
                        fixed(T::DOUBLE, values)
                    }
                })
                .collect();
            let mut s = state(&w, &tas);
            // SAFETY: the columns outlive the evaluation.
            unsafe { s.evaluate(&descs, rows) }.unwrap();
            s.errors().iter().map(|error| error.row).collect::<Vec<_>>()
        };
    let one = || vec![1.0; 5];
    let radius = vec![-1.0, 2.0, f64::NAN, 0.0, f64::INFINITY];
    let circle = vec![one(), one(), one(), one(), radius];
    // a circle in the plane reads the point unless the radius is negative
    assert_eq!(
        failed("WITHIN_RADIUS", T::BOOLEAN, &circle, &[0], &[]),
        [1, 2, 3, 4]
    );
    // one on the globe also not when it is NULL
    assert_eq!(
        failed("GEO_WITHIN_RADIUS_LATLON", T::BOOLEAN, &circle, &[2], &[]),
        [1, 3]
    );
    // a distance from a constant NULL reads no other point
    let from = |lat: f64| vec![vec![lat; 2], vec![1.0; 2], vec![1.0; 2], vec![1.0; 2]];
    for (lat, constants, expected) in [
        (1.0, &[0, 1][..], &[0, 1][..]),
        (f64::NAN, &[0, 1], &[]),
        (f64::INFINITY, &[0, 1], &[]),
        (f64::NAN, &[], &[0, 1]),
    ] {
        let rows = failed(
            "GEO_DISTANCE_METERS",
            T::DOUBLE,
            &from(lat),
            &[3],
            constants,
        );
        assert_eq!(rows, expected);
    }
    // a price reads the levels until one fills the target
    let book = vec![
        // the first level fills the first target exactly, the second the next
        vec![2.0, 6.0, 9.0, f64::NAN],
        vec![2.0; 4],
        vec![1.0; 4],
        vec![4.0; 4],
        vec![1.0; 4],
        vec![1.0; 4],
        vec![1.0; 4],
    ];
    assert_eq!(failed("L2PRICE", T::DOUBLE, &book, &[3], &[]), [1, 2, 3]);
    assert_eq!(failed("L2PRICE", T::DOUBLE, &book, &[6], &[]), [2, 3]);
    assert_eq!(failed("L2PRICE", T::DOUBLE, &book, &[2], &[]), [0, 1, 2, 3]);
}

#[test]
fn prices_of_an_order_book() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let odd = [0.0, -0.0, f64::NAN, f64::INFINITY, f64::MAX, 1e-300];
    let is_known = |values: &[f64]| values.iter().all(|value| value.is_finite());
    let price =
        |inputs: &[f64], value: f64| Ok(known(if is_known(inputs) { value } else { f64::NAN }));
    let call = |name, count, rng: &mut StdRng| {
        Call::new(name, T::DOUBLE, coordinates(rng, count, &odd, 100.0))
    };
    check(&call("MID_PRICE", 2, &mut rng), |row| {
        let (bid, ask) = (double(row[0]), double(row[1]));
        price(&[bid, ask], (ask + bid) / 2.0)
    });
    check(&call("SPREAD", 2, &mut rng), |row| {
        let (bid, ask) = (double(row[0]), double(row[1]));
        price(&[bid, ask], ask - bid)
    });
    check(&call("SPREAD_BPS", 2, &mut rng), |row| {
        let (bid, ask) = (double(row[0]), double(row[1]));
        price(&[bid, ask], (ask - bid) / ((ask + bid) / 2.0) * 10_000.0)
    });
    check(&call("WEIGHTED_MID_PRICE", 4, &mut rng), |row| {
        let values = [0, 1, 2, 3].map(|at| double(row[at]));
        let [bid_size, bid, ask, ask_size] = values;
        let imbalance = bid_size / (bid_size + ask_size);
        price(&values, ask * imbalance + bid * (1.0 - imbalance))
    });
    let level_two = |row: &[&Bytes]| {
        let target = double(row[0]);
        let (mut size, mut left) = (0.0, target);
        // Java starts the cost of up to 5 levels with the first product
        let mut cost = if row.len() <= 11 { -0.0 } else { 0.0 };
        for (level, of) in row[1..].chunks(2).enumerate() {
            let (next, price) = (double(of[0]), double(of[1]));
            size += next;
            if size >= target {
                let average = (cost + left * price) / target;
                return Ok(known(if level == 0 { price } else { average }));
            }
            cost += next * price;
            left -= next;
        }
        Ok(known(f64::NAN))
    };
    for levels in [0, 1, 2, 5, 6, 40] {
        let mut call = call("L2PRICE", 1 + 2 * levels, &mut rng);
        for cell in &mut call.operands[0].cells {
            *cell = Some(
                (double(cell).abs() * levels as f64 / 3.0)
                    .to_le_bytes()
                    .to_vec(),
            );
        }
        check(&call, level_two);
    }
    // the sign of a price of zero, after a first level of no size
    for levels in [2, 6] {
        let mut operands = vec![
            Operand::doubles(&[5.0]),
            Operand::doubles(&[0.0, 1.0]),
            Operand::doubles(&[-1.0, -0.0, 1.0]),
        ];
        for _ in 1..levels {
            operands.push(Operand::doubles(&[5.0]));
            operands.push(Operand::doubles(&[-0.0]));
        }
        check(&Call::new("L2PRICE", T::DOUBLE, cross(operands)), level_two);
    }
}

#[test]
fn a_choice_finds_the_null_of_its_type() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let null = |cell: &Bytes, ty: T| match ty {
        // the start of an interval alone tells
        INTERVAL => cell.as_ref().unwrap()[..8] == NULL.to_le_bytes(),
        _ => *cell == null_of(ty),
    };
    let pairs = wide_samples::<2>(&mut rng);
    let quads: Vec<[u64; 4]> = wide_samples::<4>(&mut rng).into_iter().step_by(4).collect();
    let addresses = [0u32, 1, u32::MAX, 7, 0x8000_0000].map(u32::to_le_bytes);
    for (ty, operand) in [
        (T::UUID, Operand::words(T::UUID, &pairs)),
        (T::LONG128, Operand::words(T::LONG128, &pairs)),
        (INTERVAL, Operand::words(INTERVAL, &pairs)),
        (T::LONG256, Operand::words(T::LONG256, &quads)),
        (T::IPV4, Operand::of(T::IPV4, addresses)),
        (T::geohash(7), geohashes(7)),
        (T::geohash(12), geohashes(12)),
        (T::geohash(20), geohashes(20)),
        (T::geohash(60), geohashes(60)),
    ] {
        let again = Operand { ty, cells: operand.cells.clone() };
        let operands = cross(vec![operand, again]);
        check(&Call::new("COALESCE", ty, operands), |row| {
            let at = null(row[0], ty) as usize;
            Ok(row[at].clone())
        });
    }
    let operands = cross(vec![
        Operand::words(T::LONG256, &quads),
        Operand::words(T::LONG256, &quads),
    ]);
    check(&Call::new("NULLIF", T::LONG256, operands), |row| {
        Ok(if row[0] == row[1] {
            null_of(T::LONG256)
        } else {
            row[0].clone()
        })
    });
}
