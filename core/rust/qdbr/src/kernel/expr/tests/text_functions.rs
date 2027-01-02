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
//! The functions that return texts or parse them, in every shape of operand
//! and on every tier. The values stand against models in plain Rust and
//! against literals, and `NativeTextExpressionTest` compares them with Java.
//! The other tests prove that a function has one result for its arguments,
//! whether it reads them from columns, constants or bind variables, for all
//! rows or for those of a selection.

use super::layouts::{read, utf16, Bytes, Column};
use super::*;
use crate::kernel::simd::Isa;

/// The batches of the tests: no multiple of a vector's lanes.
const BATCH: usize = 509;

fn tiers() -> Vec<Tier> {
    Isa::ALL
        .iter()
        .filter_map(|&isa| Tier::new(isa).ok())
        .collect()
}

/// An argument: its type, and the values the rows combine.
struct Param {
    ty: SqlType,
    values: Vec<Bytes>,
}

fn text(ty: SqlType, value: &str) -> Bytes {
    Some(match ty {
        SqlType::VARCHAR => value.as_bytes().to_vec(),
        _ => utf16(value),
    })
}

fn texts(ty: SqlType, values: &[Option<&str>]) -> Param {
    let values = values
        .iter()
        .map(|value| value.and_then(|value| text(ty, value)));
    Param { ty, values: values.collect() }
}

fn ints(values: &[i32]) -> Param {
    let values = values
        .iter()
        .map(|value| Some(value.to_le_bytes().to_vec()));
    Param { ty: SqlType::INT, values: values.collect() }
}

fn longs(values: &[i64]) -> Param {
    let values = values
        .iter()
        .map(|value| Some(value.to_le_bytes().to_vec()));
    Param { ty: SqlType::LONG, values: values.collect() }
}

fn doubles(values: &[f64]) -> Param {
    let values = values
        .iter()
        .map(|value| Some(value.to_le_bytes().to_vec()));
    Param { ty: SqlType::DOUBLE, values: values.collect() }
}

/// A call of one function.
struct Call {
    name: &'static str,
    ty: SqlType,
    params: Vec<Param>,
    /// The immediates after the declared types.
    extras: Vec<i64>,
    /// An INT constant after the other arguments.
    last: Option<i32>,
}

impl Call {
    fn new(name: &'static str, ty: SqlType, params: Vec<Param>) -> Self {
        Self { name, ty, params, extras: vec![], last: None }
    }

    fn with(mut self, extras: &[i64]) -> Self {
        self.extras = extras.to_vec();
        self
    }

    /// Every combination of the values, one list per argument.
    fn rows(&self) -> Vec<Vec<Bytes>> {
        let count: usize = self.params.iter().map(|param| param.values.len()).product();
        let mut step = count;
        self.params
            .iter()
            .map(|param| {
                step /= param.values.len();
                (0..count)
                    .map(|row| param.values[row / step % param.values.len()].clone())
                    .collect()
            })
            .collect()
    }

    fn write(&self, w: &mut Writer, args: &[u16]) -> u16 {
        let mut args = args.to_vec();
        let mut imms: Vec<i64> = self.params.iter().map(|p| p.ty.code() as i64).collect();
        if let Some(last) = self.last {
            args.push(w.int(last));
            imms.push(SqlType::INT.code() as i64);
        }
        imms.extend(&self.extras);
        w.instr(self.name, 0, self.ty, &args, &imms)
    }
}

const TEXTS: [Option<&str>; 18] = [
    None,
    Some(""),
    Some(" "),
    Some("a"),
    Some("Ab,c"),
    // texts that differ past the prefix of a view alone
    Some("Ab,d"),
    Some("abcdef"),
    Some("abcdeg"),
    Some("  pad ed  "),
    Some("abcabcabc,ab"),
    Some("a text of more units than a view holds, and than a vector: Z"),
    Some("\u{e9}t\u{c9} \u{20ac}"),
    Some("\u{1f600}ab\u{1f600}, a longer one"),
    Some("12"),
    Some("-7.5e1"),
    Some("a \"quoted\" one"),
    // many places of a term, and characters across the blocks of a loop
    Some("abab,a\u{e9}b\u{20ac}ABab,ab\u{e9}ab\u{1f600}ab,b,a"),
    Some("\u{4e2d}\u{6587}\u{5b57}\u{4e2d}\u{6587}\u{5b57}\u{4e2d}\u{6587}a\u{4e2d}\u{e9}\u{4e2d}\u{6587}Zab"),
];
const TERMS: [Option<&str>; 8] = [
    None,
    Some(""),
    Some("a"),
    Some("ab"),
    Some(","),
    Some("\u{e9}"),
    Some(" than a v"),
    Some("a longer term than any prefix"),
];

/// Every function over texts, with values that reach its branches.
fn calls() -> Vec<Call> {
    use SqlType as T;
    let limit = 40;
    let mut calls = vec![];
    for ty in [T::VARCHAR, T::STRING] {
        for name in ["TRIM", "LTRIM", "RTRIM", "QUOTE_IDENT"] {
            calls.push(Call::new(name, ty, vec![texts(ty, &TEXTS)]));
        }
        for name in ["LOWER", "UPPER"] {
            calls.push(Call::new(name, T::STRING, vec![texts(ty, &TEXTS)]));
        }
        for name in ["LPAD", "RPAD"] {
            let lengths = || ints(&[INT_NULL, -1, 0, 1, 3, 12, 40, 41]);
            calls.push(Call::new(name, ty, vec![texts(ty, &TEXTS), lengths()]).with(&[limit]));
            let fills = texts(ty, &TERMS);
            let params = vec![texts(ty, &TEXTS), lengths(), fills];
            calls.push(Call::new(name, ty, params).with(&[limit]));
        }
        let with = texts(ty, &[None, Some(""), Some("x"), Some("a longer one")]);
        // Java has two results of an empty text or term beside a NULL: a
        // constant decides for all rows before the kernel sees the others
        let [mut from, mut terms] = [texts(ty, &TEXTS), texts(ty, &TERMS)];
        from.values.remove(1);
        terms.values.remove(1);
        let params = vec![from, terms, with];
        calls.push(Call::new("REPLACE", ty, params).with(&[limit]));
        let terms = || vec![texts(ty, &TEXTS), texts(ty, &TERMS)];
        calls.push(Call::new("STARTS_WITH", T::BOOLEAN, terms()));
        calls.push(Call::new("POSITION", T::INT, terms()));
        calls.push(Call::new("STRPOS", T::INT, terms()));
        for field in [INT_NULL, 1, 2, 3, -1, -2, i32::MAX, -i32::MAX] {
            let mut call = Call::new("SPLIT_PART", ty, terms()).with(&[17]);
            call.last = Some(field);
            calls.push(call);
        }
        calls.push(Call::new(
            "NULLIF",
            ty,
            vec![texts(ty, &TEXTS), texts(ty, &TEXTS)],
        ));
        for target in [T::BOOLEAN, T::INT, T::LONG, T::DOUBLE, T::FLOAT] {
            calls.push(Call::new("CAST", target, vec![texts(ty, &TEXTS)]));
        }
        let numbers = longs(&[LONG_NULL, 0, -7, i64::MAX]);
        calls.push(Call::new("CAST", ty, vec![numbers]));
        let numbers = doubles(&[f64::NAN, 0.0, -0.5, 1e300, 123.25]);
        calls.push(Call::new("CAST", ty, vec![numbers]));
        let numbers = ints(&[INT_NULL, 5, -77]);
        let params = vec![texts(ty, &TEXTS), numbers, texts(T::VARCHAR, &TERMS)];
        calls.push(Call::new("CONCAT", T::STRING, params));
        // the conversion of an argument fails some rows
        let params = vec![texts(ty, &TEXTS), texts(ty, &[None, Some("3"), Some("x")])];
        calls.push(Call::new("RPAD", ty, params).with(&[limit]));
    }
    let sizes = longs(&[LONG_NULL, 0, -1, 1023, 1024, 1536, i64::MAX]);
    calls.push(Call::new("SIZE_PRETTY", T::STRING, vec![sizes]));
    let params = vec![
        doubles(&[f64::NAN, 0.0, 33.3, 100.0, f64::INFINITY]),
        doubles(&[f64::NAN, 0.0, 50.0]),
        doubles(&[0.0, 50.0, 100.0]),
        ints(&[INT_NULL, 0, 1, 9, 13, 14]),
    ];
    calls.push(Call::new("BAR", T::VARCHAR, params).with(&[13, 5]));
    let bytes = [
        None,
        Some(vec![]),
        Some(vec![0xAB]),
        Some((0..40).collect()),
    ];
    let param = Param { ty: T::BINARY, values: bytes.to_vec() };
    calls.push(Call::new("TO_CHAR_BINARY", T::STRING, vec![param]));
    calls
}

fn column(ty: SqlType, values: &[Bytes]) -> Column {
    match ty {
        SqlType::VARCHAR => Column::varchar(values),
        SqlType::STRING => Column::strings(values),
        SqlType::BINARY => Column::binary(values),
        _ => Column::fixed(ty, values),
    }
}

/// The bytes of the cells of an output.
fn cells(output: &OutputDesc, rows: usize) -> Vec<Bytes> {
    if output.layout != layout::FIXED {
        return read(output, rows);
    }
    let held = output.rows as usize;
    let width = output.data_size as usize / held;
    // SAFETY: the output holds `data_size` bytes until the next evaluation.
    let bytes =
        unsafe { std::slice::from_raw_parts(output.data as *const u8, output.data_size as usize) };
    (0..rows)
        .map(|row| Some(bytes[row % held * width..][..width].to_vec()))
        .collect()
}

/// A failed row, without what it says of addresses.
type Failure = (usize, u16);

/// The one output of `s` over the columns of `args`, batch by batch.
fn run(s: &mut State, args: &[(SqlType, &[Bytes])], rows: usize) -> (Vec<Bytes>, Vec<Failure>) {
    let (mut values, mut failures) = (vec![], vec![]);
    for start in (0..rows).step_by(BATCH) {
        let count = BATCH.min(rows - start);
        let columns: Vec<Column> = args
            .iter()
            .map(|(ty, values)| column(*ty, &values[start..start + count]))
            .collect();
        let descs: Vec<ColumnDesc> = columns.iter().map(Column::desc).collect();
        // SAFETY: the columns outlive the evaluation.
        unsafe { s.evaluate(&descs, count) }.unwrap();
        values.extend(cells(&s.outputs()[0], count));
        let batch: Vec<Failure> = s
            .errors()
            .iter()
            .map(|error| (start + error.row as usize, error.kind))
            .collect();
        failures.extend(batch);
    }
    failures.sort();
    (values, failures)
}

/// The result of a call that reads every argument from a column, and that
/// result on every other tier.
fn dense(call: &Call, rows: &[Vec<Bytes>], tas: &TestAllocatorState) -> (Vec<Bytes>, Vec<Failure>) {
    let mut w = Writer::default();
    let args: Vec<u16> = (0..rows.len())
        .map(|i| w.column(i as u32, call.params[i].ty))
        .collect();
    let root = call.write(&mut w, &args);
    w.root(root);
    let columns: Vec<(SqlType, &[Bytes])> = (0..rows.len())
        .map(|i| (call.params[i].ty, rows[i].as_slice()))
        .collect();
    let mut result = None;
    for tier in tiers() {
        let program = parse(&w, tas).unwrap_or_else(|e| panic!("{}: {e}", call.name));
        let mut s = State::new(shared(program, tas), tier, tas.allocator()).unwrap();
        let values = run(&mut s, &columns, rows[0].len());
        let expected = result.get_or_insert_with(|| values.clone());
        assert!(*expected == values, "{} on {tier:?}", call.name);
    }
    result.unwrap()
}

#[test]
fn a_function_has_one_result_in_every_shape_of_its_arguments() {
    let tas = TestAllocatorState::new();
    for call in calls() {
        let rows = call.rows();
        let count = rows[0].len();
        let (expected, failures) = dense(&call, &rows, &tas);
        // every set of arguments that are one value for all rows
        for shared_args in 1..1usize << rows.len() {
            // the rows of one combination of those values, by its first row
            let mut groups: Vec<Vec<usize>> = vec![];
            for row in 0..count {
                let is_same = |group: &&mut Vec<usize>| {
                    (0..rows.len())
                        .filter(|i| shared_args >> i & 1 == 1)
                        .all(|i| rows[i][group[0]] == rows[i][row])
                };
                match groups.iter_mut().find(is_same) {
                    Some(group) => group.push(row),
                    None => groups.push(vec![row]),
                }
            }
            for (at, group) in groups.iter().enumerate() {
                // constants and bind variables in turns
                let is_constant = |i: usize| (at + i).is_multiple_of(2);
                let mut w = Writer::default();
                let (mut args, mut columns, mut binds) = (vec![], vec![], vec![]);
                for (i, param) in call.params.iter().enumerate() {
                    let value = &rows[i][group[0]];
                    args.push(if shared_args >> i & 1 == 0 {
                        columns.push(i);
                        w.column(columns.len() as u32 - 1, param.ty)
                    } else if is_constant(i) {
                        match value {
                            Some(value) => w.constant(param.ty, value),
                            None => w.null(param.ty),
                        }
                    } else {
                        binds.push(value);
                        w.bind(binds.len() as u32 - 1, param.ty)
                    });
                }
                let root = call.write(&mut w, &args);
                w.root(root);
                let mut s = slotted(&w, &tas);
                for (slot, value) in binds.iter().enumerate() {
                    s.bind_value(slot as u32, value.as_deref());
                }
                s.open().unwrap();
                let picked: Vec<Vec<Bytes>> = columns
                    .iter()
                    .map(|&i| group.iter().map(|&row| rows[i][row].clone()).collect())
                    .collect();
                let picked: Vec<(SqlType, &[Bytes])> = columns
                    .iter()
                    .zip(&picked)
                    .map(|(&i, values)| (call.params[i].ty, values.as_slice()))
                    .collect();
                let (values, failed) = run(&mut s, &picked, group.len());
                for (at, &row) in group.iter().enumerate() {
                    let of = |failures: &[Failure], row: usize| {
                        failures.iter().find(|f| f.0 == row).map(|f| f.1)
                    };
                    let label = || {
                        let row: Vec<&Bytes> = rows.iter().map(|values| &values[row]).collect();
                        format!("{} of {row:?}, shared {shared_args:b}", call.name)
                    };
                    assert_eq!(of(&failed, at), of(&failures, row), "{}", label());
                    if of(&failures, row).is_none() {
                        assert_eq!(values[at], expected[row], "{}", label());
                    }
                }
            }
        }
    }
}

#[test]
fn a_function_reads_the_selected_rows_alone() {
    let tas = TestAllocatorState::new();
    for call in calls() {
        let rows = call.rows();
        let count = rows[0].len();
        let (expected, failures) = dense(&call, &rows, &tas);
        let mut w = Writer::default();
        let condition = w.column(0, SqlType::BOOLEAN);
        let args: Vec<u16> = (0..rows.len())
            .map(|i| w.column(i as u32 + 1, call.params[i].ty))
            .collect();
        let value = call.write(&mut w, &args);
        // the rows the condition leaves out are NULL, or false
        let case = w.call("CASE", call.ty, &[condition, value]);
        w.root(case);
        for tier in tiers() {
            let program = parse(&w, &tas).unwrap_or_else(|e| panic!("{e}"));
            let mut s = State::new(shared(program, &tas), tier, tas.allocator()).unwrap();
            // a state keeps its vectors between the selections
            for selected in [
                |_: usize| true,
                |row: usize| row.is_multiple_of(3),
                |row: usize| row % 64 == 63,
                |_: usize| false,
                |row: usize| row % 100 < 70,
            ] {
                let flags: Vec<Bytes> = (0..count)
                    .map(|row| Some(vec![selected(row) as u8]))
                    .collect();
                let mut columns = vec![(SqlType::BOOLEAN, flags.as_slice())];
                columns.extend((0..rows.len()).map(|i| (call.params[i].ty, rows[i].as_slice())));
                let (values, failed) = run(&mut s, &columns, count);
                let picked: Vec<Failure> =
                    failures.iter().copied().filter(|f| selected(f.0)).collect();
                assert_eq!(failed, picked, "{} on {tier:?}", call.name);
                for row in (0..count).filter(|&row| selected(row)) {
                    if picked.iter().all(|f| f.0 != row) {
                        assert_eq!(values[row], expected[row], "{} on {tier:?}", call.name);
                    }
                }
            }
        }
    }
}

#[test]
fn a_warm_state_allocates_nothing() {
    let tas = TestAllocatorState::new();
    for call in calls() {
        let rows = call.rows();
        let count = rows[0].len().min(BATCH);
        let mut w = Writer::default();
        let args: Vec<u16> = (0..rows.len())
            .map(|i| w.column(i as u32, call.params[i].ty))
            .collect();
        let root = call.write(&mut w, &args);
        w.root(root);
        let mut s = state(&w, &tas);
        let columns: Vec<Column> = (0..rows.len())
            .map(|i| column(call.params[i].ty, &rows[i][..count]))
            .collect();
        let descs: Vec<ColumnDesc> = columns.iter().map(Column::desc).collect();
        // the first batches tell what the pieces of the later ones take
        for _ in 0..16 {
            // SAFETY: the columns outlive the evaluation.
            unsafe { s.evaluate(&descs, count) }.unwrap();
        }
        let allocated = (tas.malloc_count(), tas.realloc_count());
        for _ in 0..3 {
            // SAFETY: the columns outlive the evaluation.
            unsafe { s.evaluate(&descs, count) }.unwrap();
        }
        let counts = (tas.malloc_count(), tas.realloc_count());
        assert_eq!(counts, allocated, "{}", call.name);
    }
}

/// The text of a value of type `ty`.
fn decoded(ty: SqlType, value: &Bytes) -> Option<String> {
    let bytes = value.as_ref()?;
    Some(if ty == SqlType::VARCHAR {
        String::from_utf8(bytes.clone()).unwrap()
    } else {
        let units: Vec<u16> = bytes
            .as_chunks::<2>()
            .0
            .iter()
            .map(|unit| u16::from_le_bytes(*unit))
            .collect();
        String::from_utf16(&units).unwrap()
    })
}

fn decoded_int(value: &Bytes) -> i32 {
    i32::from_le_bytes(value.as_deref().unwrap().try_into().unwrap())
}

/// `text` in `length` units, of which `fill` gives the missing ones.
fn padded<T: Copy>(text: &[T], length: usize, fill: &[T], is_left: bool) -> Vec<T> {
    if text.len() >= length {
        return if is_left {
            text[..length].to_vec()
        } else {
            text[text.len() - length..].to_vec()
        };
    }
    let missing = fill.iter().copied().cycle().take(length - text.len());
    if is_left {
        missing.chain(text.iter().copied()).collect()
    } else {
        text.iter().copied().chain(missing).collect()
    }
}

/// What a call returns for the arguments of a row, or an error, by a
/// definition in terms of the standard library; `None`: no definition here.
fn model(call: &Call, args: &[&Bytes]) -> Option<Result<Bytes, ()>> {
    let ty = call.params[0].ty;
    let is_utf8 = ty == SqlType::VARCHAR;
    let string = |i: usize| decoded(call.params[i].ty, args[i]);
    let out = |value: Option<String>| Ok(value.and_then(|value| text(call.ty, &value)));
    let int = |value: i32| Ok(Some(value.to_le_bytes().to_vec()));
    let limit = 40;
    Some(match call.name {
        "LOWER" => out(string(0).map(|text| text.to_lowercase())),
        "UPPER" => out(string(0).map(|text| text.to_uppercase())),
        "TRIM" => out(string(0).map(|text| text.trim_matches(' ').to_string())),
        "LTRIM" => out(string(0).map(|text| text.trim_start_matches(' ').to_string())),
        "RTRIM" => out(string(0).map(|text| text.trim_end_matches(' ').to_string())),
        "NULLIF" => out(string(0).filter(|text| Some(text) != string(1).as_ref())),
        "STARTS_WITH" => {
            let starts = match (string(0), string(1)) {
                (Some(text), Some(start)) => text.starts_with(&start),
                _ => false,
            };
            Ok(Some(vec![starts as u8]))
        }
        "POSITION" | "STRPOS" => match (string(0), string(1)) {
            (Some(text), Some(term)) => int(text.find(&term).map_or(0, |at| {
                let before = &text[..at];
                1 + if is_utf8 {
                    before.chars().count() as i32
                } else {
                    before.encode_utf16().count() as i32
                }
            })),
            _ => int(INT_NULL),
        },
        "LPAD" | "RPAD" if call.params[1].ty == SqlType::INT => {
            let fill = if args.len() == 3 {
                string(2)
            } else {
                Some(" ".to_string())
            };
            let (Some(text), Some(fill)) = (string(0), fill.filter(|fill| !fill.is_empty())) else {
                return Some(Ok(None));
            };
            let length = decoded_int(args[1]);
            if length > limit {
                return Some(Err(()));
            }
            let Ok(length) = usize::try_from(length) else {
                return Some(Ok(None));
            };
            let is_left = call.name == "LPAD";
            Ok(Some(if is_utf8 {
                let [text, fill] = [text, fill].map(|text| text.chars().collect::<Vec<char>>());
                let text: String = padded(&text, length, &fill, is_left).iter().collect();
                text.into_bytes()
            } else {
                let [text, fill] =
                    [text, fill].map(|text| text.encode_utf16().collect::<Vec<u16>>());
                padded(&text, length, &fill, is_left)
                    .iter()
                    .flat_map(|unit| unit.to_le_bytes())
                    .collect()
            }))
        }
        "REPLACE" => {
            let (Some(text), Some(term), Some(with)) = (string(0), string(1), string(2)) else {
                return Some(Ok(None));
            };
            let replaced = text.replace(&term, &with);
            let len = |text: &str| {
                if is_utf8 {
                    text.len()
                } else {
                    text.encode_utf16().count()
                }
            };
            if len(&text).max(len(&replaced)) > limit as usize {
                return Some(Err(()));
            }
            out(Some(replaced))
        }
        "SPLIT_PART" => {
            let index = call.last.unwrap_or(INT_NULL);
            let (Some(text), Some(term)) = (string(0), string(1)) else {
                return Some(Ok(None));
            };
            let nth = index.unsigned_abs() as usize - 1;
            // no term of the test overlaps itself
            let field = match index {
                INT_NULL => return Some(Ok(None)),
                // Java finds an empty delimiter at the start, wherever it looks
                _ if term.is_empty() => (index == -1).then_some(text.as_str()),
                1.. => text.split(&term).nth(nth),
                _ => text.rsplit(&term).nth(nth),
            };
            out(Some(field.unwrap_or_default().to_string()))
        }
        "CONCAT" => {
            let number = match decoded_int(args[1]) {
                INT_NULL => "null".to_string(),
                number => number.to_string(),
            };
            let [first, last] = [string(0), string(2)].map(Option::unwrap_or_default);
            out(Some(format!("{first}{number}{last}")))
        }
        _ => return None,
    })
}

#[test]
fn functions_agree_with_the_standard_library() {
    let tas = TestAllocatorState::new();
    let mut modelled = std::collections::BTreeSet::new();
    for call in calls() {
        let rows = call.rows();
        let (values, failures) = dense(&call, &rows, &tas);
        for (row, value) in values.iter().enumerate() {
            let args: Vec<&Bytes> = rows.iter().map(|values| &values[row]).collect();
            let Some(expected) = model(&call, &args) else {
                break;
            };
            modelled.insert(call.name);
            let is_failed = failures.iter().any(|failure| failure.0 == row);
            let result = if is_failed {
                Err(())
            } else {
                Ok(value.clone())
            };
            assert_eq!(result, expected, "{} of {args:?}", call.name);
        }
    }
    assert_eq!(modelled.len(), 14, "{modelled:?}");
}

/// The length a call has for the values of its arguments.
type Length<'a> = &'a dyn Fn(&[i32]) -> i32;

/// The lengths Java computes without the text, against what the text would have:
/// the characters of the range that exist, the length asked for, and the number
/// of characters of the dump itself.
#[test]
fn a_length_needs_no_text() {
    let tas = TestAllocatorState::new();
    let chars = [-1, 0, 1, 5, 40];
    let bounds = [INT_NULL, -3, -1, 0, 1, 2, 5, 6, 40, 41, 1_000];
    let is_null = |values: &[i32]| values[0] < 0 || values.contains(&INT_NULL);
    let calls: [(Call, Length); 3] = [
        (
            Call::new(
                "SUBSTRING_LENGTH",
                SqlType::INT,
                vec![ints(&chars), ints(&bounds), ints(&bounds)],
            ),
            &|values| {
                let [chars, start, length] = values.try_into().unwrap();
                if is_null(values) {
                    return -1;
                }
                (1..=chars)
                    .filter(|at| (start..start + length).contains(at))
                    .count() as i32
            },
        ),
        (
            Call::new(
                "PAD_LENGTH",
                SqlType::INT,
                vec![ints(&chars), ints(&bounds)],
            ),
            &|values| {
                if is_null(values) {
                    -1
                } else {
                    values[1].max(-1)
                }
            },
        ),
        (
            Call::new(
                "PAD_LENGTH",
                SqlType::INT,
                vec![ints(&chars), ints(&bounds), ints(&chars)],
            ),
            // no fill pads nothing
            &|values| {
                if is_null(values) || values[2] < 1 {
                    -1
                } else {
                    values[1].max(-1)
                }
            },
        ),
    ];
    for (call, expected) in calls {
        let rows = call.rows();
        let (values, failures) = dense(&call, &rows, &tas);
        assert!(failures.is_empty());
        for (row, value) in values.iter().enumerate() {
            let args: Vec<i32> = rows
                .iter()
                .map(|values| decoded_int(&values[row]))
                .collect();
            assert_eq!(
                decoded_int(value),
                expected(&args),
                "{} of {args:?}",
                call.name
            );
        }
    }
    let dumps: Vec<Bytes> = (0..70)
        .map(|size| Some(vec![0xAB; size]))
        .chain([None])
        .collect();
    let sizes: Vec<i32> = (0..70).chain([-1]).collect();
    let dump = Call::new(
        "TO_CHAR_BINARY",
        SqlType::STRING,
        vec![Param { ty: SqlType::BINARY, values: dumps }],
    );
    let length = Call::new("TO_CHAR_BINARY_LENGTH", SqlType::INT, vec![ints(&sizes)]);
    let texts = dense(&dump, &dump.rows(), &tas).0;
    let lengths = dense(&length, &length.rows(), &tas).0;
    for ((text, length), size) in texts.iter().zip(&lengths).zip(&sizes) {
        // `ToCharBinFunctionFactory.lengthOf` takes the line end off the dump of
        // no bytes too, which has none
        let units = match size {
            0 => -1,
            _ => text.as_ref().map_or(-1, |text| text.len() as i32 / 2),
        };
        assert_eq!(decoded_int(length), units, "{size} bytes");
    }
}

/// The value of a call whose arguments are constants.
fn value_of(name: &str, ty: SqlType, args: &[(SqlType, Bytes)], extras: &[i64]) -> Bytes {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let ids: Vec<u16> = args
        .iter()
        .map(|(ty, value)| match value {
            Some(value) => w.constant(*ty, value),
            None => w.null(*ty),
        })
        .collect();
    let mut imms: Vec<i64> = args.iter().map(|(ty, _)| ty.code() as i64).collect();
    imms.extend(extras);
    let root = w.instr(name, 0, ty, &ids, &imms);
    w.root(root);
    let mut s = state(&w, &tas);
    // SAFETY: the program reads no column.
    unsafe { s.evaluate(&[], 2) }.unwrap();
    assert!(s.errors().is_empty(), "{name}: {:?}", s.errors());
    cells(&s.outputs()[0], 2).remove(1)
}

#[test]
fn functions_of_literals() {
    use SqlType as T;
    let int = |value: i32| (T::INT, Some(value.to_le_bytes().to_vec()));
    for ty in [T::VARCHAR, T::STRING] {
        let t = |value: &str| (ty, text(ty, value));
        for (name, args, extras, expected) in [
            ("TRIM", vec![t("  a b ")], vec![], Some("a b")),
            ("LTRIM", vec![t("  a b ")], vec![], Some("a b ")),
            ("RTRIM", vec![t("  a b ")], vec![], Some("  a b")),
            ("QUOTE_IDENT", vec![t("a\"b")], vec![], Some("\"a\"\"b\"")),
            ("QUOTE_IDENT", vec![t("ab")], vec![], Some("ab")),
            ("LPAD", vec![t("ab"), int(5)], vec![99], Some("   ab")),
            (
                "LPAD",
                vec![t("ab"), int(7), t("xyz")],
                vec![99],
                Some("xyzxyab"),
            ),
            (
                "RPAD",
                vec![t("ab"), int(7), t("\u{e9}y")],
                vec![99],
                Some("ab\u{e9}y\u{e9}y\u{e9}"),
            ),
            // it keeps the end of a text that is too long, unlike LPAD
            (
                "RPAD",
                vec![t("abcdef"), int(2), t("x")],
                vec![99],
                Some("ef"),
            ),
            ("LPAD", vec![t("ab"), int(-1)], vec![99], None),
            (
                "REPLACE",
                vec![t("aXbXX"), t("X"), t("--")],
                vec![99],
                Some("a--b----"),
            ),
            (
                "REPLACE",
                vec![t("aaa"), t("aa"), t("")],
                vec![99],
                Some("a"),
            ),
            (
                "SPLIT_PART",
                vec![t("a,b,,d"), t(","), int(2)],
                vec![0],
                Some("b"),
            ),
            (
                "SPLIT_PART",
                vec![t("a,b,,d"), t(","), int(-1)],
                vec![0],
                Some("d"),
            ),
            (
                "SPLIT_PART",
                vec![t("a,b,,d"), t(","), int(3)],
                vec![0],
                Some(""),
            ),
            (
                "SPLIT_PART",
                vec![t("a,b,,d"), t(","), int(5)],
                vec![0],
                Some(""),
            ),
            ("NULLIF", vec![t("a"), t("a")], vec![], None),
            ("NULLIF", vec![t("a"), t("b")], vec![], Some("a")),
        ] {
            let expected = expected.and_then(|expected| text(ty, expected));
            assert_eq!(
                value_of(name, ty, &args, &extras),
                expected,
                "{name} {args:?}"
            );
        }
        for (name, a, expected) in [
            ("LOWER", "A\u{c9}Z[", "a\u{e9}z["),
            ("UPPER", "a\u{e9}z{", "A\u{c9}Z{"),
        ] {
            assert_eq!(
                value_of(name, T::STRING, &[t(a)], &[]),
                text(T::STRING, expected)
            );
        }
        for (a, b, expected) in [
            ("ab", "b", 2),
            ("ab", "", 1),
            ("ab", "c", 0),
            ("\u{e9}b", "b", 2),
        ] {
            let expected = Some(i32::to_le_bytes(expected).to_vec());
            assert_eq!(
                value_of("STRPOS", T::INT, &[t(a), t(b)], &[]),
                expected,
                "{a} {b}"
            );
        }
    }
    let long = |value: i64| (T::LONG, Some(value.to_le_bytes().to_vec()));
    let double = |value: f64| (T::DOUBLE, Some(value.to_le_bytes().to_vec()));
    let string = |value: &str| (T::STRING, text(T::STRING, value));
    let varchar = |value: &str| (T::VARCHAR, text(T::VARCHAR, value));
    assert_eq!(
        value_of("SIZE_PRETTY", T::STRING, &[long(1536)], &[]),
        text(T::STRING, "1.5 KiB")
    );
    for (value, width, expected) in [
        (50.0, 3, "\u{2588}\u{258c}"),
        // an eighth of a block, and less
        (12.5, 1, "\u{258f}"),
        (12.4, 1, ""),
        (-1.0, 9, ""),
        // the limit itself is no failure
        (
            1000.0,
            9,
            "\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}\u{2588}",
        ),
    ] {
        let args = [double(value), double(0.0), double(100.0), int(width)];
        let bar = value_of("BAR", T::VARCHAR, &args, &[9, 0]);
        assert_eq!(bar, text(T::VARCHAR, expected), "{value}");
    }
    assert_eq!(
        value_of(
            "TO_CHAR_BINARY",
            T::STRING,
            &[(T::BINARY, Some(vec![0x0A, 0xFF]))],
            &[]
        ),
        text(T::STRING, "00000000 0a ff")
    );
    let args = [
        string("a"),
        double(1.5),
        (T::STRING, None),
        long(LONG_NULL),
        varchar("\u{20ac}"),
    ];
    assert_eq!(
        value_of("CONCAT", T::STRING, &args, &[]),
        text(T::STRING, "a1.5null\u{20ac}")
    );
}

#[test]
fn a_result_past_the_limit_names_its_function_and_size() {
    use SqlType as T;
    let tas = TestAllocatorState::new();
    let kind = ErrorKind::TextLimit as u16;
    // the functions by their number in `NativeExpressions.LIMITED_*`
    for (ty, name, function) in [
        (T::STRING, "LPAD", 0),
        (T::VARCHAR, "LPAD", 2),
        (T::STRING, "RPAD", 4),
        (T::VARCHAR, "RPAD", 6),
    ] {
        let mut w = Writer::default();
        let args = [w.column(0, ty), w.int(11)];
        let imms = [ty.code() as i64, T::INT.code() as i64, 10];
        let root = w.instr(name, 0, ty, &args, &imms);
        w.root(root);
        let mut s = state(&w, &tas);
        let column = column(ty, &[None, text(ty, "ab")]);
        // SAFETY: the column outlives the evaluation.
        unsafe { s.evaluate(&[column.desc()], 2) }.unwrap();
        let errors: Vec<_> = s
            .errors()
            .iter()
            .map(|e| (e.row, e.kind, e.a, e.b, e.c))
            .collect();
        assert_eq!(errors, [(1, kind, function, 10, 11)], "{name}");
    }
    // the limit itself is no failure
    let args = [
        (T::STRING, text(T::STRING, "ab")),
        (T::INT, Some(vec![10, 0, 0, 0])),
    ];
    let padded = value_of("LPAD", T::STRING, &args, &[10]);
    assert_eq!(padded, text(T::STRING, "        ab"));
}

#[test]
fn a_field_of_0_fails_as_the_execution_opens() {
    let tas = TestAllocatorState::new();
    let ty = SqlType::STRING;
    let mut w = Writer::default();
    let args = [
        w.column(0, ty),
        w.constant(ty, &utf16(",")),
        w.bind(0, SqlType::INT),
    ];
    let code = ty.code() as i64;
    let imms = [code, code, SqlType::INT.code() as i64, 23];
    let root = w.instr("SPLIT_PART", 0, ty, &args, &imms);
    w.root(root);
    let mut s = slotted(&w, &tas);
    for (index, expected) in [(0i32, None), (2, text(ty, "b")), (0, None)] {
        s.bind_value(0, Some(&index.to_le_bytes()));
        s.open().unwrap();
        let errors: Vec<_> = s.errors().iter().map(|e| (e.row, e.kind, e.a)).collect();
        if index == 0 {
            assert_eq!(errors, [(0, ErrorKind::ZeroField as u16, 23)]);
        } else {
            assert_eq!(errors, []);
            let column = column(ty, &[text(ty, "a,b")]);
            // SAFETY: the column outlives the evaluation.
            unsafe { s.evaluate(&[column.desc()], 1) }.unwrap();
            assert_eq!(read(&s.outputs()[0], 1), [expected]);
        }
    }
}

#[test]
fn a_field_that_differs_by_row_is_no_program() {
    let tas = TestAllocatorState::new();
    let ty = SqlType::STRING;
    let mut w = Writer::default();
    let args = [
        w.column(0, ty),
        w.constant(ty, &utf16(",")),
        w.column(1, SqlType::INT),
    ];
    let root = w.call("SPLIT_PART", ty, &args);
    w.root(root);
    assert!(parse_error(&w, &tas).contains("SPLIT_PART"));
}

#[test]
fn a_concatenation_of_a_type_it_cannot_print_is_no_program() {
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let array = w.column(0, SqlType::ARRAY);
    let root = w.call("CONCAT", SqlType::STRING, &[array]);
    w.root(root);
    assert!(parse_error(&w, &tas).contains("CONCAT"));
}

/// `strpos(v, 'a')`: Java searches the STRING of a VARCHAR for a STRING or a
/// CHAR, so it counts units of UTF-16 and reads what is no UTF-8 as NULL.
#[test]
fn a_varchar_is_searched_as_the_string_it_reads_as() {
    use SqlType as T;
    let tas = TestAllocatorState::new();
    let mut values = texts(T::VARCHAR, &TEXTS).values;
    values.extend(
        [
            &b"\xFF\xFF"[..],
            b"ab\xE9",
            b"\x80ab",
            b"ab,a longer text\xC3,ab",
        ]
        .map(|bytes| Some(bytes.to_vec())),
    );
    let units = |bytes: &Bytes| {
        let text = std::str::from_utf8(bytes.as_ref()?).ok()?;
        Some(text.encode_utf16().collect::<Vec<u16>>())
    };
    let mut terms: Vec<(SqlType, Vec<u16>)> = TERMS
        .iter()
        .flatten()
        .chain(&["\u{1f600}ab", "\u{6587}"])
        .map(|term| (T::STRING, term.encode_utf16().collect()))
        .collect();
    // halves of a pair are in the STRING of a text, and in no VARCHAR
    terms.extend([
        (T::STRING, vec![0xD83D]),
        (T::STRING, vec![0xDE00, 0x61]),
        (T::CHAR, vec![0x61]),
        (T::CHAR, vec![0xE9]),
        (T::CHAR, vec![0xD83D]),
    ]);
    for (ty, term) in terms {
        let constant: Vec<u8> = term.iter().flat_map(|unit| unit.to_le_bytes()).collect();
        for (name, result) in [
            ("STRPOS", T::INT),
            ("POSITION", T::INT),
            ("STARTS_WITH", T::BOOLEAN),
        ] {
            let mut w = Writer::default();
            let args = [w.column(0, T::VARCHAR), w.constant(ty, &constant)];
            let declared = [T::STRING.code() as i64, ty.code() as i64];
            let root = w.instr(name, 0, result, &args, &declared);
            w.root(root);
            let expected: Vec<Bytes> = values
                .iter()
                .map(|value| {
                    let text = units(value);
                    if result == T::BOOLEAN {
                        return Some(vec![text.is_some_and(|text| text.starts_with(&term)) as u8]);
                    }
                    let position = text.map_or(INT_NULL, |text| {
                        let at = (0..=text.len()).find(|&at| text[at..].starts_with(&term));
                        at.map_or(0, |at| at as i32 + 1)
                    });
                    Some(position.to_le_bytes().to_vec())
                })
                .collect();
            for tier in tiers() {
                let program = shared(parse(&w, &tas).unwrap(), &tas);
                let mut s = State::new(program, tier, tas.allocator()).unwrap();
                let (actual, failures) = run(&mut s, &[(T::VARCHAR, &values)], values.len());
                assert!(failures.is_empty());
                assert_eq!(actual, expected, "{name} {term:x?} on {tier:?}");
            }
        }
    }
}

/// P3: `strpos(text, short_col)`, fused `strpos(col, const) > 0` / `>= 1`, and fused
/// `lower(col) = 'ascii_lower'` including `U+0130` (`İ` -> `'i'`) and `U+212A` (`K` -> `'k'`).
#[test]
fn round2_strpos_short_fused_positive_and_lower_eq_ascii() {
    use SqlType as T;
    let tas = TestAllocatorState::new();

    // 1. `strpos(s, short_col)` and `strpos(v, short_col)` (0 -> INT_NULL, ASCII + Unicode).
    let texts: Vec<Bytes> = vec![
        Some(b"abc".to_vec()),
        None,
        Some(b"7".to_vec()),
        Some("éx".as_bytes().to_vec()),
        Some(b"".to_vec()),
    ];
    let str_texts: Vec<Bytes> = texts
        .iter()
        .map(|b| b.as_deref().map(|s| utf16(std::str::from_utf8(s).unwrap())))
        .collect();
    let shorts = [99i16, 0, 55, 0x00E9, 97]; // 'c', 0 (NULL), '7', 'é', 'a'
    let expected_pos = [3i32, INT_NULL, 1, 1, 0];
    for (col_ty, col_desc) in [
        (T::VARCHAR, Column::varchar(&texts).desc()),
        (T::STRING, Column::strings(&str_texts).desc()),
    ] {
        let mut w = Writer::default();
        let c0 = w.column(0, col_ty);
        let c1 = w.column(1, T::SHORT);
        let root = w.instr(
            "STRPOS",
            0,
            T::INT,
            &[c0, c1],
            &[T::STRING.code() as i64, T::CHAR.code() as i64],
        );
        w.root(root);
        for tier in tiers() {
            let mut st = state_on(&w, tier, &tas);
            st.open().unwrap();
            let out = evaluate::<i32>(&mut st, &[col_desc, fixed(T::SHORT, &shorts)], texts.len());
            assert_eq!(
                out[0], expected_pos,
                "strpos({col_ty:?}, SHORT) on {tier:?}"
            );
        }
    }

    // 2. Fused `strpos(col, 'abc') > 0` (`LT_INT(0, strpos)`) and `>= 1` (`GE_INT(strpos, 1)`).
    let pos_rows: Vec<Bytes> = vec![
        None,
        Some(b"".to_vec()),
        Some(b"abc".to_vec()),
        Some(b"xx_abc_yy".to_vec()),
        Some(b"xx_ab_yy".to_vec()),
        Some(b"bad_\xFF_abc".to_vec()), // invalid UTF-8
    ];
    let vc_pos = Column::varchar(&pos_rows);
    let sl_pos = Column::slices(&pos_rows);
    for (label, lhs_zero) in [("gt_zero", true), ("ge_one", false)] {
        let mut w = Writer::default();
        let c0 = w.column(0, T::VARCHAR);
        let needle = w.constant(T::VARCHAR, b"abc");
        let pos = w.instr(
            "STRPOS",
            0,
            T::INT,
            &[c0, needle],
            &[T::VARCHAR.code() as i64, T::VARCHAR.code() as i64],
        );
        let cmp = if lhs_zero {
            let zero = w.constant(T::INT, &0i32.to_le_bytes());
            w.instr("LT_INT", 0, T::BOOLEAN, &[zero, pos], &[])
        } else {
            let one = w.constant(T::INT, &1i32.to_le_bytes());
            w.instr(
                "LT_INT",
                crate::kernel::expr::program::flags::NEGATED,
                T::BOOLEAN,
                &[pos, one],
                &[],
            )
        };
        w.root(cmp);
        for tier in tiers() {
            let mut st = state_on(&w, tier, &tas);
            st.open().unwrap();
            let out_vc = evaluate::<u8>(&mut st, &[vc_pos.desc()], pos_rows.len());
            let out_sl = evaluate::<u8>(&mut st, &[sl_pos.desc()], pos_rows.len());
            // Native VARCHAR `strpos(Ø, Ø)` operates on raw UTF-8 bytes (`bad_\xFF_abc` contains `abc`).
            assert_eq!(out_vc[0], [0, 0, 1, 1, 0, 1], "VARCHAR {label} on {tier:?}");
            assert_eq!(out_sl[0], out_vc[0], "SLICE {label} on {tier:?}");
        }
    }

    // 2b. Fused `strpos(v, 'abc'::STRING) > 0` where needle is converted from STRING -> VARCHAR
    //     (so the conversion instruction is `is_held`), plus a STRING bind variable re-bound
    //     across two executions.
    {
        let mut w = Writer::default();
        let c0 = w.column(0, T::VARCHAR);
        let needle = w.constant(T::STRING, &utf16("abc"));
        let pos = w.instr(
            "STRPOS",
            0,
            T::INT,
            &[c0, needle],
            &[T::STRING.code() as i64, T::STRING.code() as i64],
        );
        let zero = w.constant(T::INT, &0i32.to_le_bytes());
        let cmp = w.instr("LT_INT", 0, T::BOOLEAN, &[zero, pos], &[]);
        w.root(cmp);
        for tier in tiers() {
            let mut st = state_on(&w, tier, &tas);
            st.open().unwrap();
            let (out_vc, fails) = run(&mut st, &[(T::VARCHAR, &pos_rows)], pos_rows.len());
            assert!(fails.is_empty());
            // AS_STRING mode rejects invalid UTF-8 (`bad_\xFF_abc`).
            let bools: Vec<u8> = out_vc.iter().map(|b| b.as_ref().unwrap()[0]).collect();
            assert_eq!(
                bools,
                [0, 0, 1, 1, 0, 0],
                "AS_STRING fused bool on {tier:?}"
            );
        }
    }
    {
        let mut w = Writer::default();
        let c0 = w.column(0, T::VARCHAR);
        let slot = w.bind(0, T::STRING);
        let pos = w.instr(
            "STRPOS",
            0,
            T::INT,
            &[c0, slot],
            &[T::VARCHAR.code() as i64, T::VARCHAR.code() as i64],
        );
        let zero = w.constant(T::INT, &0i32.to_le_bytes());
        let cmp = w.instr("LT_INT", 0, T::BOOLEAN, &[zero, pos], &[]);
        w.root(cmp);
        let mut st = slotted(&w, &tas);
        let b1 = utf16("abc");
        let b2 = utf16("yy");
        st.bind_value(0, Some(&b1));
        st.open().unwrap();
        let out1 = evaluate::<u8>(&mut st, &[vc_pos.desc()], pos_rows.len());
        assert_eq!(out1[0], [0, 0, 1, 1, 0, 1]);
        st.bind_value(0, Some(&b2));
        st.open().unwrap();
        let out2 = evaluate::<u8>(&mut st, &[vc_pos.desc()], pos_rows.len());
        assert_eq!(out2[0], [0, 0, 0, 1, 1, 0]);
    }

    // 3. Fused `lower(col) = 'kilo'` and `lower(col) = 'id'` including U+0130 (`\u{0130}` -> 'i')
    //    and U+212A (`\u{212A}` -> 'k') on VARCHAR, SLICE, and STRING.
    let lower_rows: Vec<Bytes> = vec![
        None,
        Some(b"kilo".to_vec()),
        Some(b"KILO".to_vec()),
        Some("\u{212A}ilo".as_bytes().to_vec()), // Kelvin sign + "ilo" -> lower = "kilo"!
        Some("\u{212A}\u{0130}LO".as_bytes().to_vec()), // Kelvin + dotted I + "LO" -> "kilo"!
        Some(b"id".to_vec()),
        Some("\u{0130}D".as_bytes().to_vec()), // dotted I + "D" -> "id"!
        Some(b"other".to_vec()),
        Some(b"bad_\xFF".to_vec()),
    ];
    let vc_low = Column::varchar(&lower_rows);
    let sl_low = Column::slices(&lower_rows);
    let str_low_vals: Vec<Bytes> = lower_rows
        .iter()
        .map(|b| {
            b.as_deref()
                .and_then(|s| std::str::from_utf8(s).ok())
                .map(utf16)
        })
        .collect();
    let str_low = Column::strings(&str_low_vals);

    for &(target, exp) in &[
        ("kilo", [0u8, 1, 1, 1, 1, 0, 0, 0, 0]),
        ("id", [0u8, 0, 0, 0, 0, 1, 1, 0, 0]),
    ] {
        for &(col_ty, desc) in &[
            (T::VARCHAR, vc_low.desc()),
            (T::VARCHAR, sl_low.desc()),
            (T::STRING, str_low.desc()),
        ] {
            let mut w = Writer::default();
            let c = w.column(0, col_ty);
            let low = w.call("LOWER", T::STRING, &[c]);
            let cst = w.constant(T::STRING, &utf16(target));
            let eq = w.call("EQ_STR", T::BOOLEAN, &[low, cst]);
            w.root(eq);
            for tier in tiers() {
                let mut st = state_on(&w, tier, &tas);
                st.open().unwrap();
                let out = evaluate::<u8>(&mut st, &[desc], lower_rows.len());
                assert_eq!(out[0], exp, "lower({col_ty:?}) = {target:?} on {tier:?}");
            }
        }
    }
}
