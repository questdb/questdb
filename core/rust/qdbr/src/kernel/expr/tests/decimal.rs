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
//! Tests of the decimal operations against decimal arithmetic on paper: the
//! oracle, [`Paper`], computes with vectors of decimal digits, and states the
//! rules of Java's `Decimal256` in their terms. Every operation runs over
//! every pair of a list of types, on every instruction set, over columns,
//! over a constant for each operand, and over a sparse selection.

use super::{evaluate_on, fixed, Writer};
use crate::allocator::TestAllocatorState;
use crate::kernel::expr::errors::{CellError, ErrorKind};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::program::flags;
use crate::kernel::expr::types::{null_bytes, tag, SqlType};
use crate::kernel::simd::{Isa, Tier};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::cmp::Ordering;
use std::collections::HashMap;

const MAX_DIGITS: usize = 76;

/// An integer as decimal digits, the least significant first, without
/// leading zeros; zero has none and no sign.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Paper {
    is_negative: bool,
    digits: Vec<u8>,
}

impl Paper {
    fn new(is_negative: bool, mut digits: Vec<u8>) -> Self {
        while digits.last() == Some(&0) {
            digits.pop();
        }
        Self {
            is_negative: is_negative && !digits.is_empty(),
            digits,
        }
    }

    pub fn of(value: i128) -> Self {
        let digits = value.unsigned_abs().to_string();
        Self::new(value < 0, digits.bytes().rev().map(|b| b - b'0').collect())
    }

    /// `10^k`.
    pub fn power(k: usize) -> Self {
        Self::of(1).shifted(k)
    }

    /// The integer whose two's complement words are `words`, the most
    /// significant first.
    pub fn of_words(words: &[u64]) -> Self {
        let is_negative = (words[0] as i64) < 0;
        let mut limbs = words.to_vec();
        if is_negative {
            negate(&mut limbs);
        }
        let mut digits = Vec::new();
        while limbs.iter().any(|&limb| limb != 0) {
            let mut rest = 0u128;
            for limb in &mut limbs {
                let value = rest << 64 | *limb as u128;
                *limb = (value / 10) as u64;
                rest = value % 10;
            }
            digits.push(rest as u8);
        }
        Self::new(is_negative, digits)
    }

    /// The two's complement words of the integer, the most significant first.
    pub fn words<const N: usize>(&self) -> [u64; N] {
        let mut limbs = [0u64; N];
        for &digit in self.digits.iter().rev() {
            let mut carry = digit as u128;
            for limb in limbs.iter_mut().rev() {
                let value = *limb as u128 * 10 + carry;
                *limb = value as u64;
                carry = value >> 64;
            }
        }
        if self.is_negative {
            negate(&mut limbs);
        }
        limbs
    }

    fn is_zero(&self) -> bool {
        self.digits.is_empty()
    }

    pub fn len(&self) -> usize {
        self.digits.len()
    }

    pub fn abs(&self) -> Self {
        Self::new(false, self.digits.clone())
    }

    pub fn negated(&self) -> Self {
        Self::new(!self.is_negative, self.digits.clone())
    }

    /// `self * 10^k`.
    pub fn shifted(&self, k: usize) -> Self {
        let mut digits = vec![0; k];
        digits.extend_from_slice(&self.digits);
        Self::new(self.is_negative, digits)
    }

    fn digit(&self, at: usize) -> i32 {
        self.digits.get(at).copied().unwrap_or(0) as i32
    }

    fn sign(&self) -> i32 {
        if self.is_negative {
            -1
        } else {
            1
        }
    }

    pub fn plus(&self, other: &Self) -> Self {
        let size = self.len().max(other.len()) + 1;
        let is_negative = if self.abs().compare(&other.abs()).is_ge() {
            self.is_negative
        } else {
            other.is_negative
        };
        let sign = if is_negative { -1 } else { 1 };
        let mut carry = 0;
        let mut digits = Vec::new();
        for at in 0..size {
            let sum =
                sign * (self.sign() * self.digit(at) + other.sign() * other.digit(at)) + carry;
            digits.push(sum.rem_euclid(10) as u8);
            carry = sum.div_euclid(10);
        }
        assert_eq!(carry, 0);
        Self::new(is_negative, digits)
    }

    pub fn minus(&self, other: &Self) -> Self {
        self.plus(&other.negated())
    }

    pub fn times(&self, other: &Self) -> Self {
        let mut cells = vec![0u32; self.len() + other.len() + 1];
        for (i, &a) in self.digits.iter().enumerate() {
            for (j, &b) in other.digits.iter().enumerate() {
                cells[i + j] += a as u32 * b as u32;
            }
        }
        let mut carry = 0;
        let digits = cells
            .iter()
            .map(|cell| {
                let value = cell + carry;
                carry = value / 10;
                (value % 10) as u8
            })
            .collect();
        Self::new(self.is_negative != other.is_negative, digits)
    }

    /// The quotient, truncated, and the remainder, which has the sign of the
    /// dividend: long division.
    pub fn divided(&self, divisor: &Self) -> (Self, Self) {
        assert!(!divisor.is_zero());
        let by = divisor.abs();
        let mut rest = Self::default();
        let mut quotient = vec![0; self.len()];
        for (at, &digit) in self.digits.iter().enumerate().rev() {
            rest = rest.shifted(1).plus(&Self::of(digit as i128));
            while rest.compare(&by).is_ge() {
                rest = rest.minus(&by);
                quotient[at] += 1;
            }
        }
        (
            Self::new(self.is_negative != divisor.is_negative, quotient),
            Self::new(self.is_negative, rest.digits),
        )
    }

    pub fn compare(&self, other: &Self) -> Ordering {
        match (self.is_negative, other.is_negative) {
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            (is_negative, _) => {
                let order = self
                    .len()
                    .cmp(&other.len())
                    .then_with(|| self.digits.iter().rev().cmp(other.digits.iter().rev()));
                if is_negative {
                    order.reverse()
                } else {
                    order
                }
            }
        }
    }

    /// `self / divisor` rounded as `mode` names it.
    fn rounded(&self, divisor: &Self, mode: &str) -> Self {
        let (quotient, rest) = self.divided(divisor);
        let is_negative = self.is_negative != divisor.is_negative;
        let half = rest.abs().plus(&rest.abs()).compare(&divisor.abs());
        let is_odd = quotient.digit(0) % 2 == 1;
        let is_up = !rest.is_zero()
            && match mode {
                "HALF_UP" => half.is_ge(),
                "HALF_EVEN" => half.is_gt() || half.is_eq() && is_odd,
                "DOWN" => false,
                "UP" => true,
                "CEILING" => !is_negative,
                "FLOOR" => is_negative,
                _ => panic!("no mode {mode}"),
            };
        if is_up {
            quotient.plus(&Self::of(if is_negative { -1 } else { 1 }))
        } else {
            quotient
        }
    }

    fn to_i64(&self) -> i64 {
        self.words::<1>()[0] as i64
    }

    fn random(rng: &mut StdRng, length: usize) -> Self {
        Self::new(
            rng.random_range(0..2) == 0,
            (0..length).map(|_| rng.random_range(0..10)).collect(),
        )
    }
}

fn negate(words: &mut [u64]) {
    let mut carry = true;
    for word in words.iter_mut().rev() {
        let (value, overflow) = (!*word).overflowing_add(carry as u64);
        *word = value;
        carry = overflow;
    }
}

/// A value, or NULL.
type Cell = Option<Paper>;

/// Where the query has the operations.
const POSITION: i32 = 7;

/// What a row fails with.
type Fault = (ErrorKind, [i64; 5]);

/// The bytes of a row, or its failure.
type Row = Result<Vec<u8>, Fault>;

const SCALE_ADJUSTMENT: i64 = 1;
const SUM_PRECISION: i64 = 2;
const PRODUCT_PRECISION: i64 = 3;
const PRODUCT_CAPACITY: i64 = 4;
const DIVISION_SCALE: i64 = 5;
const DIVISION_BY_ZERO: i64 = 6;
const INVALID_SCALE: i64 = 7;

fn failure<T>(operator: u8, message: i64, number: i64) -> Result<T, Fault> {
    Err((
        ErrorKind::DecimalOperation,
        [operator as i64, message, number, 0, 0],
    ))
}

fn decimal(precision: usize, scale: usize) -> SqlType {
    SqlType::decimal(precision as u32, scale as u32)
}

/// The digits and the scale of the values of a type.
fn shape(ty: SqlType) -> (usize, usize) {
    match ty.tag() {
        tag::BYTE => (3, 0),
        tag::SHORT => (5, 0),
        tag::INT => (10, 0),
        tag::LONG => (19, 0),
        _ => (ty.decimal_precision() as usize, ty.decimal_scale() as usize),
    }
}

fn scale_of(ty: SqlType) -> usize {
    shape(ty).1
}

/// The bytes a column of `ty` stores a cell in.
fn stored(ty: SqlType, cell: &Cell) -> Vec<u8> {
    let Some(value) = cell else {
        return null_bytes(ty).unwrap()[..ty.fixed_width().unwrap()].to_vec();
    };
    let native = |words: &[u64]| words.iter().flat_map(|w| w.to_le_bytes()).collect();
    match ty.fixed_width().unwrap() {
        16 => native(&value.words::<2>()),
        32 => native(&value.words::<4>()),
        width => value.words::<1>()[0].to_le_bytes()[..width].to_vec(),
    }
}

/// Values of `ty` of at most `most` digits: NULL, zero, the largest and the
/// smallest values, ones with many zeros, halves, those around the end of the
/// integers the kernels compute as doubles, and random ones of every length.
fn sample(rng: &mut StdRng, ty: SqlType, most: usize) -> Cell {
    let is_integer = !ty.is_decimal();
    let (digits, _) = shape(ty);
    let sign = |rng: &mut StdRng, value: Paper| {
        if rng.random_range(0..2) == 0 {
            value
        } else {
            value.negated()
        }
    };
    if is_integer && most >= digits && rng.random_range(0..4) == 0 {
        let width = ty.fixed_width().unwrap() as u32 * 8;
        let max = (1i128 << (width - 1)) - 1;
        let has_null = width >= 32;
        return Some(Paper::of(
            [max, max - 1, -max, if has_null { -max } else { -max - 1 }][rng.random_range(0..4)],
        ));
    }
    // every integer of fewer digits than the type's fits it
    let digits = if is_integer { digits - 1 } else { digits }.min(most);
    match rng.random_range(0..13) {
        0 if !matches!(ty.tag(), tag::BYTE | tag::SHORT) => None,
        0 | 1 => Some(Paper::default()),
        2 => {
            let max = Paper::power(digits).minus(&Paper::of(1));
            Some(sign(rng, max))
        }
        3 => {
            let power = Paper::power(rng.random_range(0..digits));
            Some(sign(rng, power))
        }
        4 | 5 => {
            // a number that ends in zeros, or half way between two
            let zeros = rng.random_range(0..digits);
            let head = Paper::random(rng, digits - zeros).shifted(zeros);
            let half = Paper::of(5).shifted(zeros.saturating_sub(1));
            Some(if zeros > 0 && rng.random_range(0..2) == 0 {
                head.plus(&if head.is_negative {
                    half.negated()
                } else {
                    half
                })
            } else {
                head
            })
        }
        6 | 7 => {
            let length = rng.random_range(1..=digits.min(3));
            Some(Paper::random(rng, length))
        }
        8 if digits >= 16 => {
            let limit = Paper::of((1 << 51) + rng.random_range(-1..=1));
            Some(sign(rng, limit))
        }
        _ => {
            let length = rng.random_range(1..=digits);
            Some(Paper::random(rng, length))
        }
    }
}

/// `value * 10^k`, as `Decimal256` rescales it.
fn rescaled(value: &Paper, k: usize, operator: u8) -> Result<Paper, Fault> {
    if k == 0 || value.is_zero() {
        return Ok(value.clone());
    }
    if value.len() + k > MAX_DIGITS {
        return failure(operator, SCALE_ADJUSTMENT, k as i64);
    }
    Ok(value.shifted(k))
}

/// The result type and the result of an arithmetic operation.
fn arithmetic_type(name: &str, a: SqlType, b: SqlType) -> SqlType {
    let ((p1, s1), (p2, s2)) = (shape(a), shape(b));
    let scale = s1.max(s2);
    let union = (p1 - s1).max(p2 - s2) + scale;
    match name {
        "ADD_DECIMAL" | "SUB_DECIMAL" => decimal((union + 1).min(MAX_DIGITS), scale),
        "MUL_DECIMAL" | "DIV_DECIMAL" => decimal(MAX_DIGITS, (s1 + s2).min(MAX_DIGITS)),
        _ => decimal(union.min(MAX_DIGITS), scale),
    }
}

fn arithmetic(name: &str, a: SqlType, b: SqlType, x: &Paper, y: &Paper) -> Result<Paper, Fault> {
    let (s1, s2) = (scale_of(a), scale_of(b));
    let scale = s1.max(s2);
    let out = arithmetic_type(name, a, b);
    match name {
        "ADD_DECIMAL" | "SUB_DECIMAL" => {
            let is_sub = name == "SUB_DECIMAL";
            let operator = if is_sub { b'-' } else { b'+' };
            let x = rescaled(x, scale - s1, operator)?;
            let y = rescaled(y, scale - s2, operator)?;
            let sum = if is_sub { x.minus(&y) } else { x.plus(&y) };
            if sum.len() > MAX_DIGITS {
                return failure(operator, SUM_PRECISION, 0);
            }
            Ok(sum)
        }
        "MUL_DECIMAL" => {
            if s1 + s2 > MAX_DIGITS {
                return failure(b'*', INVALID_SCALE, (s1 + s2) as i64);
            }
            let product = x.times(y);
            let bits = |k: u32| Paper::of(1i128 << 120).times(&Paper::of(1i128 << (k - 120)));
            if product
                .abs()
                .compare(&bits(240).times(&Paper::of(1 << 15)))
                .is_ge()
            {
                let y = y.abs();
                let widths = if y.compare(&bits(191)).is_ge() {
                    256_256
                } else if y.compare(&bits(127)).is_ge() {
                    256_128
                } else if y.compare(&Paper::of(1 << 63)).is_ge() {
                    128_128
                } else {
                    256_064
                };
                return failure(b'*', PRODUCT_CAPACITY, widths);
            }
            if product.len() > MAX_DIGITS {
                return failure(b'*', PRODUCT_PRECISION, 0);
            }
            Ok(product)
        }
        "DIV_DECIMAL" => {
            let target = scale_of(out) + s2;
            if target > s1 && target >= MAX_DIGITS || s1 > target && s1 >= MAX_DIGITS {
                return failure(b'/', DIVISION_SCALE, 0);
            }
            let x = rescaled(x, target.saturating_sub(s1), b'/')?;
            let y = rescaled(y, s1.saturating_sub(target), b'/')?;
            if y.is_zero() {
                return failure(b'/', DIVISION_BY_ZERO, 0);
            }
            Ok(x.rounded(&y, "HALF_EVEN"))
        }
        "REM_DECIMAL" => {
            if y.is_zero() {
                return failure(b'%', DIVISION_BY_ZERO, 0);
            }
            if s1 != s2 && scale >= MAX_DIGITS {
                return failure(b'%', DIVISION_SCALE, 0);
            }
            let x = rescaled(x, scale - s1, b'%')?;
            let y = rescaled(y, scale - s2, b'%')?;
            Ok(x.divided(&y).1)
        }
        _ => panic!("no operation {name}"),
    }
}

/// The order of two values at their common scale.
fn order(a: SqlType, b: SqlType, x: &Paper, y: &Paper) -> Ordering {
    let scale = scale_of(a).max(scale_of(b));
    x.shifted(scale - scale_of(a))
        .compare(&y.shifted(scale - scale_of(b)))
}

/// The type codes an inconvertible decimal carries.
fn types(from: SqlType, to: SqlType) -> i64 {
    (to.code() as i64) << 32 | from.code() as i64
}

fn inconvertible<T>(from: SqlType, to: SqlType, value: &Paper) -> Result<T, Fault> {
    if from.is_decimal() {
        let [a, b, c, d] = value.words::<4>().map(|word| word as i64);
        Err((
            ErrorKind::InconvertibleDecimal,
            [a, b, c, d, types(from, to)],
        ))
    } else {
        let codes = [from.code() as i64, to.code() as i64];
        Err((
            ErrorKind::InconvertibleLong,
            [value.to_i64(), codes[0], codes[1], 0, 0],
        ))
    }
}

/// The cast of a decimal or an integer to a decimal: exact, or none.
fn cast(from: SqlType, to: SqlType, value: &Paper) -> Result<Paper, Fault> {
    let ((_, s1), (p2, s2)) = (shape(from), shape(to));
    if value.is_zero() {
        return Ok(value.clone());
    }
    let result = if s2 >= s1 {
        value.shifted(s2 - s1)
    } else {
        if s1 - s2 >= MAX_DIGITS {
            return inconvertible(from, to, value);
        }
        let (quotient, rest) = value.divided(&Paper::power(s1 - s2));
        if !rest.is_zero() {
            return inconvertible(from, to, value);
        }
        quotient
    };
    if result.len() > p2 {
        return inconvertible(from, to, value);
    }
    Ok(result)
}

/// The cast of a decimal to an integer: truncated, in the range of the type.
fn cast_to_integer(from: SqlType, to: SqlType, value: &Paper) -> Result<Paper, Fault> {
    let scale = scale_of(from);
    if scale >= MAX_DIGITS && !value.is_zero() {
        return failure(0, DIVISION_SCALE, 0);
    }
    let (quotient, _) = value.divided(&Paper::power(scale));
    let bits = to.fixed_width().unwrap() * 8;
    let max = Paper::of((1i128 << (bits - 1)) - 1);
    let min = Paper::of(-(1i128 << (bits - 1)));
    if quotient.compare(&max).is_gt() || quotient.compare(&min).is_lt() {
        return inconvertible(from, to, value);
    }
    Ok(quotient)
}

/// The rounding of `value` to `places`, at the scale of the result.
fn round(
    from: SqlType,
    to: SqlType,
    mode: &str,
    value: &Paper,
    places: i32,
) -> Result<Paper, Fault> {
    let (precision, scale) = shape(from);
    let (p, s, places) = (precision as i64, scale as i64, places as i64);
    if places >= s || value.is_zero() {
        return Ok(value.clone());
    }
    let overflow = Err((ErrorKind::DecimalRounding, [to.code() as i64, 0, 0, 0, 0]));
    if places < s - p {
        let is_away = match mode {
            "UP" => true,
            "CEILING" => !value.is_negative,
            "FLOOR" => value.is_negative,
            _ => false,
        };
        return if is_away {
            overflow
        } else {
            Ok(Paper::default())
        };
    }
    let removed = (s - places) as usize;
    if removed >= MAX_DIGITS {
        return failure(0, DIVISION_SCALE, 0);
    }
    let rounded = value.rounded(&Paper::power(removed), mode);
    // the digits the result's scale has past the places read zero
    let result = rounded.shifted((scale_of(to) as i64 - places) as usize);
    if result.len() > MAX_DIGITS {
        return overflow;
    }
    Ok(result)
}

/// How a program reads an argument.
#[derive(Copy, Clone, PartialEq, Debug)]
enum Source {
    Column,
    Constant,
}

/// An operation of a test: its call, and its result on a row.
struct Case<'a> {
    name: &'static str,
    flags: u16,
    ty: SqlType,
    /// The arguments, as indexes of the columns of the test.
    args: &'a [usize],
    #[allow(clippy::type_complexity)]
    expected: Box<dyn Fn(&[&Cell]) -> Row + 'a>,
}

/// A column of a test: its type, and its cells with their bytes.
struct Column {
    ty: SqlType,
    cells: Vec<Cell>,
    bytes: Vec<u8>,
}

impl Column {
    fn new(ty: SqlType, cells: Vec<Cell>) -> Self {
        let mut bytes = Vec::new();
        for cell in &cells {
            bytes.extend_from_slice(&stored(ty, cell));
        }
        Self { ty, cells, bytes }
    }

    /// Values of any length, or short ones, as most columns of users hold,
    /// all of them or all but a few.
    fn random(rng: &mut StdRng, ty: SqlType, rows: usize) -> Self {
        let most = [2, 6, 9, 13, 16, MAX_DIGITS][rng.random_range(0..6)];
        let has_long = rng.random_range(0..2) == 0;
        let cells = (0..rows).map(|_| {
            let is_long = has_long && rng.random_range(0..16) == 0;
            sample(rng, ty, if is_long { MAX_DIGITS } else { most })
        });
        Self::new(ty, cells.collect())
    }

    fn at(&self, row: usize) -> &[u8] {
        let width = self.ty.fixed_width().unwrap();
        &self.bytes[row * width..(row + 1) * width]
    }
}

/// The tiers of this CPU, the scalar one aside, which no user runs.
fn tiers() -> Vec<Tier> {
    Isa::ALL
        .iter()
        .filter(|isa| isa.is_supported() && **isa != Isa::Scalar)
        .map(|&isa| Tier::new(isa).unwrap())
        .collect()
}

/// Evaluates `cases` over `columns`, those at `constants` read as the value
/// of their first row on every row, over all rows and over the rows a CASE
/// selects, on every tier, and checks each row and each failure.
fn check(cases: &[Case], columns: &[Column], constants: &[usize], failures: &mut usize) {
    let rows = columns[0].cells.len();
    let source = |column: usize| {
        if constants.contains(&column) {
            Source::Constant
        } else {
            Source::Column
        }
    };
    // aligned copies of the columns
    let storage: Vec<Vec<u64>> = columns
        .iter()
        .map(|column| {
            let mut words = vec![0u64; column.bytes.len().div_ceil(8)];
            for (at, &byte) in column.bytes.iter().enumerate() {
                words[at / 8] |= (byte as u64) << (at % 8 * 8);
            }
            words
        })
        .collect();
    // no selection, a sparse one, and one of most rows
    let every = [0usize, 7, 1];
    let flag_columns: Vec<Vec<u8>> = every
        .iter()
        .map(|&every| {
            (0..rows)
                .map(|row| match every {
                    0 => 1,
                    1 => (row % 5 != 2) as u8,
                    _ => (row % every == 3) as u8,
                })
                .collect()
        })
        .collect();
    let mut descs: Vec<ColumnDesc> = columns
        .iter()
        .zip(&storage)
        .map(|(column, words)| ColumnDesc {
            layout: layout::FIXED,
            ty: column.ty.code(),
            data: words.as_ptr() as u64,
            data_size: column.bytes.len() as u64,
            ..fixed::<u64>(column.ty, &[])
        })
        .collect();
    descs.extend(
        flag_columns
            .iter()
            .map(|flags| fixed(SqlType::BOOLEAN, flags)),
    );
    let mut w = Writer { position: POSITION, ..Writer::default() };
    for selection in 0..every.len() {
        for case in cases {
            let when = (selection > 0)
                .then(|| w.column((columns.len() + selection) as u32, SqlType::BOOLEAN));
            let args: Vec<u16> = case
                .args
                .iter()
                .map(|&at| match source(at) {
                    Source::Column => w.column(at as u32, columns[at].ty),
                    Source::Constant => w.constant(columns[at].ty, columns[at].at(0)),
                })
                .collect();
            let call = w.call_flags(case.name, case.flags, case.ty, &args);
            let root = match when {
                Some(when) => w.call("CASE", case.ty, &[when, call]),
                None => call,
            };
            w.root(root);
        }
    }
    let mut expected_errors = Vec::new();
    let mut expected_rows: Vec<Vec<Vec<u8>>> = Vec::new();
    for (selection, flags) in flag_columns.iter().enumerate() {
        for (index, case) in cases.iter().enumerate() {
            let null = stored(case.ty, &None);
            let mut values = Vec::new();
            for row in 0..rows {
                if flags[row] == 0 {
                    values.push(null.clone());
                    continue;
                }
                let args: Vec<&Cell> = case
                    .args
                    .iter()
                    .map(|&at| match source(at) {
                        Source::Column => &columns[at].cells[row],
                        Source::Constant => &columns[at].cells[0],
                    })
                    .collect();
                match (case.expected)(&args) {
                    Ok(value) => values.push(value),
                    Err((kind, [a, b, c, d, e])) => {
                        values.push(null.clone());
                        expected_errors.push(CellError {
                            row: row as u32,
                            root: (selection * cases.len() + index) as u16,
                            kind: kind as u16,
                            position: POSITION,
                            a,
                            b,
                            c,
                            d,
                            e,
                            ..CellError::default()
                        });
                    }
                }
            }
            expected_rows.push(values);
        }
    }
    *failures += expected_errors.len();
    let tas = TestAllocatorState::new();
    for tier in tiers() {
        let (outputs, errors) = evaluate_on(tier, &w, &tas, &descs, rows);
        for (root, ((held, bytes), expected)) in outputs.iter().zip(&expected_rows).enumerate() {
            let case = &cases[root % cases.len()];
            let held = *held as usize;
            assert!(held == rows || held == 1);
            let width = case.ty.fixed_width().unwrap();
            for (row, expected) in expected.iter().enumerate() {
                let at = (row % held) * width;
                if bytes[at..at + width] != expected[..] {
                    panic!(
                        "{} [{}] -> {} of {:?} at row {row} of selection {}, constants {constants:?}, {:?}: {:?} is not {expected:?}",
                        case.name,
                        case.args
                            .iter()
                            .map(|&at| shape_name(columns[at].ty))
                            .collect::<Vec<_>>()
                            .join(", "),
                        shape_name(case.ty),
                        case.args
                            .iter()
                            .map(|&at| {
                                let row = if source(at) == Source::Constant { 0 } else { row };
                                text(&columns[at].cells[row])
                            })
                            .collect::<Vec<_>>(),
                        root / cases.len(),
                        tier.isa(),
                        &bytes[at..at + width],
                    );
                }
            }
        }
        for (actual, expected) in errors.iter().zip(&expected_errors) {
            assert_eq!(
                actual,
                expected,
                "{} of {:?}, constants {constants:?}",
                cases[expected.root as usize % cases.len()].name,
                columns.iter().map(|c| shape_name(c.ty)).collect::<Vec<_>>(),
            );
        }
        assert_eq!(errors.len(), expected_errors.len());
    }
}

fn shape_name(ty: SqlType) -> String {
    if ty.is_decimal() {
        format!("DECIMAL({},{})", ty.decimal_precision(), ty.decimal_scale())
    } else {
        ty.to_string()
    }
}

fn text(cell: &Cell) -> String {
    match cell {
        None => "NULL".to_string(),
        Some(value) => {
            let digits: String = value
                .digits
                .iter()
                .rev()
                .map(|d| (b'0' + d) as char)
                .collect();
            let sign = if value.is_negative { "-" } else { "" };
            format!("{sign}{}", if digits.is_empty() { "0" } else { &digits })
        }
    }
}

/// The types the tests pair: each storage, at its fewest and its most digits,
/// with scales from none to all of them.
fn operand_types() -> Vec<SqlType> {
    let mut types = vec![SqlType::BYTE, SqlType::SHORT, SqlType::INT, SqlType::LONG];
    for (precision, scale) in [
        (1, 0),
        (2, 2),
        (4, 1),
        (9, 3),
        (9, 9),
        (12, 0),
        (18, 0),
        (18, 9),
        (18, 18),
        (19, 0),
        (30, 4),
        (38, 0),
        (38, 10),
        (38, 38),
        (39, 5),
        (50, 50),
        (60, 20),
        (76, 0),
        (76, 38),
        (76, 76),
    ] {
        types.push(decimal(precision, scale));
    }
    types
}

/// Rows of a batch: whole vectors of lanes and a tail.
const ROWS: usize = 8 * 5 + 3;

fn value(ty: SqlType, result: Result<Option<Paper>, Fault>) -> Row {
    result.map(|cell| stored(ty, &cell))
}

fn boolean(value: bool) -> Row {
    Ok(vec![value as u8])
}

#[test]
fn arithmetic_matches_paper() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let mut failures = 0;
    for &a in &operand_types() {
        for &b in &operand_types() {
            if !a.is_decimal() && !b.is_decimal() {
                continue;
            }
            let columns = [
                Column::random(&mut rng, a, ROWS),
                Column::random(&mut rng, b, ROWS),
            ];
            let cases: Vec<Case> = [
                "ADD_DECIMAL",
                "SUB_DECIMAL",
                "MUL_DECIMAL",
                "DIV_DECIMAL",
                "REM_DECIMAL",
            ]
            .map(|name| {
                let ty = arithmetic_type(name, a, b);
                Case {
                    name,
                    flags: 0,
                    ty,
                    args: &[0, 1],
                    expected: Box::new(move |cells: &[&Cell]| match cells {
                        [Some(x), Some(y)] => value(ty, arithmetic(name, a, b, x, y).map(Some)),
                        _ => value(ty, Ok(None)),
                    }),
                }
            })
            .into();
            for constants in [&[][..], &[0], &[1], &[0, 1]] {
                check(&cases, &columns, constants, &mut failures);
            }
        }
    }
    assert!(failures > 0, "no row failed");
}

#[test]
fn comparisons_match_paper() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let mut failures = 0;
    for &a in &operand_types() {
        for &b in &operand_types() {
            if !a.is_decimal() && !b.is_decimal() {
                continue;
            }
            // pairs of random values are rarely equal: repeat some of the
            // first operand's in the second
            let first = Column::random(&mut rng, a, ROWS);
            let mut second = Column::random(&mut rng, b, ROWS).cells;
            for (x, y) in first.cells.iter().zip(&mut second) {
                if let (Some(x), true) = (x, rng.random_range(0..2) == 0) {
                    if let Ok(same) = cast(a, decimal(shape(b).0, shape(b).1), x) {
                        if b.is_decimal() || same.len() < shape(b).0 {
                            *y = Some(same);
                        }
                    }
                }
            }
            let columns = [first, Column::new(b, second)];
            let case = |name, flags, expected: fn(Option<Ordering>, bool) -> bool| Case {
                name,
                flags,
                ty: SqlType::BOOLEAN,
                args: &[0, 1],
                expected: Box::new(move |cells: &[&Cell]| {
                    let are_null = cells.iter().all(|cell| cell.is_none());
                    let order = match cells {
                        [Some(x), Some(y)] => Some(order(a, b, x, y)),
                        _ => None,
                    };
                    boolean(expected(order, are_null))
                }),
            };
            let mut cases = vec![
                case("EQ_DECIMAL", 0, |order, are_null| {
                    order.map_or(are_null, |order| order.is_eq())
                }),
                case("EQ_DECIMAL", flags::NEGATED, |order, are_null| {
                    order.map_or(!are_null, |order| order.is_ne())
                }),
                case("LT_DECIMAL", 0, |order, _| {
                    order.is_some_and(|order| order.is_lt())
                }),
                case("LT_DECIMAL", flags::NEGATED, |order, are_null| {
                    order.map_or(are_null, |order| order.is_ge())
                }),
            ];
            if a.is_decimal() {
                cases.push(Case {
                    name: "NULLIF",
                    flags: 0,
                    ty: a,
                    args: &[0, 1],
                    expected: Box::new(move |cells: &[&Cell]| {
                        let result = match cells {
                            [Some(x), Some(y)] if order(a, b, x, y).is_eq() => None,
                            _ => cells[0].clone(),
                        };
                        value(a, Ok(result))
                    }),
                });
            }
            let ((p1, s1), (p2, s2)) = (shape(a), shape(b));
            let scale = s1.max(s2);
            let union = decimal(((p1 - s1).max(p2 - s2) + scale).min(MAX_DIGITS), scale);
            for (name, is_greatest) in [("GREATEST", true), ("LEAST", false)] {
                cases.push(Case {
                    name,
                    flags: 0,
                    ty: union,
                    args: &[0, 1],
                    expected: Box::new(move |cells: &[&Cell]| {
                        let mut best: Option<Paper> = None;
                        for (&ty, cell) in [a, b].iter().zip(cells) {
                            let Some(value) = cell else {
                                continue;
                            };
                            // Java shows the magnitude of the value it fails
                            let value = cast(ty, union, value)
                                .or_else(|_| inconvertible(ty, union, &value.abs()))?;
                            best = Some(match best {
                                Some(best) if (value.compare(&best).is_gt()) != is_greatest => best,
                                _ => value,
                            });
                        }
                        value(union, Ok(best))
                    }),
                });
            }
            for constants in [&[][..], &[0], &[1], &[0, 1]] {
                check(&cases, &columns, constants, &mut failures);
            }
        }
    }
    // GREATEST and LEAST at the most digits
    assert!(failures > 0, "no row failed");
}

#[test]
fn between_matches_paper() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let types = operand_types();
    let mut failures = 0;
    for &ty in &types {
        for _ in 0..12 {
            let [low, high] = [0, 0].map(|_| types[rng.random_range(0..types.len())]);
            let columns = [ty, low, high].map(|ty| Column::random(&mut rng, ty, ROWS));
            let case = Case {
                name: "BETWEEN_DECIMAL",
                flags: 0,
                ty: SqlType::BOOLEAN,
                args: &[0, 1, 2],
                expected: Box::new(move |cells: &[&Cell]| match cells {
                    [Some(x), Some(a), Some(b)] => {
                        let (to_a, to_b) = (order(ty, low, x, a), order(ty, high, x, b));
                        boolean(to_a.is_ge() && to_b.is_le() || to_a.is_le() && to_b.is_ge())
                    }
                    _ => boolean(false),
                }),
            };
            for constants in [&[][..], &[1, 2], &[0], &[2], &[0, 1, 2]] {
                check(
                    std::slice::from_ref(&case),
                    &columns,
                    constants,
                    &mut failures,
                );
            }
        }
    }
    assert_eq!(failures, 0);
}

#[test]
fn signs_match_paper() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let mut failures = 0;
    for ty in operand_types() {
        if !ty.is_decimal() {
            continue;
        }
        let columns = [Column::random(&mut rng, ty, ROWS)];
        let case = |name, to: SqlType, f: fn(&Paper) -> Paper| Case {
            name,
            flags: 0,
            ty: to,
            args: &[0],
            expected: Box::new(move |cells: &[&Cell]| value(to, Ok(cells[0].as_ref().map(f)))),
        };
        let cases = [
            case("ABS_DECIMAL", ty, Paper::abs),
            case("NEG_DECIMAL", ty, Paper::negated),
            case("SIGN_DECIMAL", decimal(1, 0), |x| {
                Paper::of(x.compare(&Paper::default()) as i128)
            }),
        ];
        for constants in [&[][..], &[0]] {
            check(&cases, &columns, constants, &mut failures);
        }
    }
    assert_eq!(failures, 0);
}

#[test]
fn casts_match_paper() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let mut failures = 0;
    for from in operand_types() {
        let columns = [Column::random(&mut rng, from, ROWS)];
        let mut cases = Vec::new();
        for to in operand_types() {
            if !from.is_decimal() && !to.is_decimal() || from == to {
                continue;
            }
            cases.push(Case {
                name: "CAST",
                flags: 0,
                ty: to,
                args: &[0],
                expected: Box::new(move |cells: &[&Cell]| match cells[0] {
                    Some(x) if to.is_decimal() => value(to, cast(from, to, x).map(Some)),
                    Some(x) => value(to, cast_to_integer(from, to, x).map(Some)),
                    // BYTE and SHORT have no NULL
                    None if to.fixed_width() <= Some(2) && !to.is_decimal() => {
                        value(to, Ok(Some(Paper::default())))
                    }
                    None => value(to, Ok(None)),
                }),
            });
        }
        for constants in [&[][..], &[0]] {
            check(&cases, &columns, constants, &mut failures);
        }
    }
    assert!(failures > 0, "no row failed");
}

#[test]
fn roundings_match_paper() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let mut failures = 0;
    let modes = [
        ("CEIL_DECIMAL", "CEILING"),
        ("FLOOR_DECIMAL", "FLOOR"),
        ("ROUND_DECIMAL", "HALF_UP"),
        ("ROUND_DOWN_DECIMAL", "DOWN"),
        ("ROUND_HALF_EVEN_DECIMAL", "HALF_EVEN"),
        ("ROUND_UP_DECIMAL", "UP"),
    ];
    for from in operand_types() {
        if !from.is_decimal() {
            continue;
        }
        let (precision, scale) = shape(from);
        let (p, s) = (precision as i32, scale as i32);
        let data = Column::random(&mut rng, from, ROWS);
        let carry = |mode: &str| (mode != "DOWN") as usize;
        // the places of every row
        let places = |rng: &mut StdRng| match rng.random_range(0..8) {
            0 => None,
            1 => Some(Paper::of(
                [i32::MAX, -i32::MAX, 0, 1][rng.random_range(0..4)] as i128,
            )),
            _ => Some(Paper::of(rng.random_range(s - p - 2..s + 2) as i128)),
        };
        let cells = (0..ROWS).map(|_| places(&mut rng)).collect();
        let columns = [data, Column::new(SqlType::INT, cells)];
        let to_dynamic = |mode| decimal((precision + carry(mode)).min(MAX_DIGITS), scale);
        let cases: Vec<Case> = modes
            .iter()
            .map(|&(name, mode)| {
                let to = to_dynamic(mode);
                Case {
                    name,
                    flags: 0,
                    ty: to,
                    args: &[0, 1],
                    expected: Box::new(move |cells: &[&Cell]| match cells {
                        [Some(x), Some(places)] => {
                            let places = places.to_i64() as i32;
                            value(to, round(from, to, mode, x, places).map(Some))
                        }
                        _ => value(to, Ok(None)),
                    }),
                }
            })
            .collect();
        check(&cases, &columns, &[], &mut failures);
        // around the ends of the digits and the point, and one in between
        let mut constants = vec![
            s - p - 2,
            s - p - 1,
            s - p,
            s - p + 1,
            -1,
            0,
            1,
            s - 1,
            s,
            s + 1,
        ];
        constants.extend([rng.random_range(s - p..=s), i32::MAX, -i32::MAX]);
        constants.sort_unstable();
        constants.dedup();
        let constants = constants.into_iter().map(Some).chain([None]);
        for places in constants {
            let cell = places.map(|places| Paper::of(places as i128));
            let columns = [
                Column::new(from, columns[0].cells.clone()),
                Column::new(SqlType::INT, vec![cell; ROWS]),
            ];
            let to_constant = |mode: &str| match places {
                Some(places) if places < s => {
                    let digits = p - s + places.max(0) + carry(mode) as i32;
                    decimal(
                        digits.clamp(1, MAX_DIGITS as i32) as usize,
                        places.max(0) as usize,
                    )
                }
                _ => from,
            };
            let mut cases: Vec<Case> = Vec::new();
            for (name, mode) in modes {
                let to = to_constant(mode);
                let expected = move |cells: &[&Cell]| match (cells[0], places) {
                    (Some(x), Some(places)) => {
                        value(to, round(from, to, mode, x, places).map(Some))
                    }
                    _ => value(to, Ok(None)),
                };
                cases.push(Case {
                    name,
                    flags: 0,
                    ty: to,
                    args: &[0, 1],
                    expected: Box::new(expected),
                });
                if places == Some(0) {
                    // the places of a call that names none
                    cases.push(Case {
                        name,
                        flags: 0,
                        ty: to,
                        args: &[0],
                        expected: Box::new(expected),
                    });
                }
            }
            check(&cases, &columns, &[1], &mut failures);
            check(&cases, &columns, &[0, 1], &mut failures);
        }
    }
    assert!(failures > 0, "no row failed");
}

/// The digits and the exponent of the shortest decimal that reads as
/// `mantissa * 2^exponent`, whose neighbours are `below` quarters and two
/// quarters of a unit away: of the decimals in the rounding interval, those
/// of the fewest digits, at least `min`, the closest, and of two as close,
/// the even one.
fn shortest(mantissa: u64, exponent: i32, below: i128, min: usize) -> (Paper, i32) {
    // every number below times 4 / 2^exponent * 10^places is an integer
    let places = (2 - exponent).max(0);
    let mut unit = Paper::of(1);
    if exponent >= 2 {
        for _ in 2..exponent {
            unit = unit.plus(&unit);
        }
    } else {
        // 10^places / 2^places = 5^places
        for _ in 0..places {
            unit = unit.times(&Paper::of(5));
        }
    }
    let quarters = Paper::of(mantissa as i128 * 4);
    let exact = quarters.times(&unit);
    let low = quarters.minus(&Paper::of(below)).times(&unit);
    let high = quarters.plus(&Paper::of(2)).times(&unit);
    let is_inclusive = mantissa.is_multiple_of(2);
    for length in min.. {
        let dropped = exact.len().saturating_sub(length);
        let power = Paper::power(dropped);
        let floor = exact.divided(&power).0;
        let mut best: Option<(Paper, Paper)> = None;
        for candidate in [floor.clone(), floor.plus(&Paper::of(1))] {
            let value = candidate.times(&power);
            let (to_low, to_high) = (value.compare(&low), value.compare(&high));
            let is_inside = if is_inclusive {
                to_low.is_ge() && to_high.is_le()
            } else {
                to_low.is_gt() && to_high.is_lt()
            };
            if !is_inside {
                continue;
            }
            let distance = value.minus(&exact).abs();
            let is_better = best.as_ref().is_none_or(|(_, other)| {
                let order = distance.compare(other);
                order.is_lt() || order.is_eq() && candidate.digit(0) % 2 == 0
            });
            if is_better {
                best = Some((candidate, distance));
            }
        }
        if let Some((digits, _)) = best {
            return (digits, dropped as i32 - places);
        }
    }
    unreachable!()
}

/// [`shortest`] of the magnitude of a DOUBLE.
fn shortest_double(value: f64) -> (Paper, i32) {
    let bits = value.abs().to_bits();
    let (biased, fraction) = ((bits >> 52) as i32, bits & ((1 << 52) - 1));
    match biased {
        0 if fraction == 0 => (Paper::default(), 0),
        0 => shortest(fraction, -1074, 2, 1),
        // the neighbour below a power of two is half as far
        _ if fraction == 0 && biased > 1 => shortest(1 << 52, biased - 1075, 1, 1),
        _ => shortest(fraction | 1 << 52, biased - 1075, 2, 1),
    }
}

/// [`shortest`] of the magnitude of a FLOAT, of which Java prints at least
/// two digits.
fn shortest_float(value: f32) -> (Paper, i32) {
    let bits = value.abs().to_bits();
    let (biased, fraction) = ((bits >> 23) as i32, (bits & ((1 << 23) - 1)) as u64);
    let of = |min| match biased {
        0 if fraction == 0 => (Paper::default(), 0),
        0 => shortest(fraction, -149, 2, min),
        _ if fraction == 0 && biased > 1 => shortest(1 << 23, biased - 150, 1, min),
        _ => shortest(fraction | 1 << 23, biased - 150, 2, min),
    };
    match of(1) {
        (digits, _) if digits.len() == 1 => of(2),
        shortest => shortest,
    }
}

/// `digits * 10^exponent` at `scale`, truncated.
fn at_scale((digits, exponent): &(Paper, i32), scale: usize, is_negative: bool) -> Paper {
    let shift = exponent + scale as i32;
    let value = if shift < 0 {
        digits
            .divided(&Paper::power(shift.unsigned_abs() as usize))
            .0
    } else {
        digits.shifted(shift as usize)
    };
    if is_negative {
        value.negated()
    } else {
        value
    }
}

/// Numbers whose decimals are short, long, half way between two others, and
/// beyond the digits of a type.
fn sample_double(rng: &mut StdRng) -> f64 {
    let sign = if rng.random_range(0..2) == 0 {
        1.0
    } else {
        -1.0
    };
    sign * match rng.random_range(0..9) {
        0 => [
            0.0,
            f64::MIN_POSITIVE,
            5e-324,
            f64::MAX,
            2e-3,
            9_007_199_254_740_993.0,
            1e22,
            1e23,
            0.3,
        ][rng.random_range(0..9)],
        // a few digits after the point, as prices have
        1..=3 => rng.random_range(0..10_000_000) as f64 / 10f64.powi(rng.random_range(0..7)),
        // an exact binary fraction, whose decimal ends in 5
        4 | 5 => {
            let bits = rng.random_range(1..54);
            let mantissa: u64 = rng.random_range(0..1 << bits);
            mantissa as f64 / 2f64.powi(rng.random_range(0..40))
        }
        6 => rng.random::<f64>() * 10f64.powi(rng.random_range(-10..30)),
        7 => rng.random_range(0..i64::MAX) as f64,
        _ => 10f64.powi(rng.random_range(-30..30)),
    }
}

#[test]
fn doubles_and_floats_cast_as_their_shortest_text() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let mut failures = 0;
    let rows = 803;
    let doubles: Vec<f64> = (0..rows)
        .map(|row| match row {
            1 => f64::NAN,
            2 => f64::INFINITY,
            3 => f64::NEG_INFINITY,
            // at 76 digits after the point, below 2^255, between it and
            // 2^256, and above
            4 => 5.5,
            5 => 8.25,
            6 => -11.527423977851868,
            7 => -11.75,
            _ => sample_double(&mut rng),
        })
        .collect();
    let floats: Vec<f32> = doubles
        .iter()
        .map(|&value| {
            let float = value as f32;
            if value.is_finite() && !float.is_finite() {
                f32::MAX
            } else {
                float
            }
        })
        .collect();
    let columns = [
        Column::new(
            SqlType::DOUBLE,
            doubles
                .iter()
                .map(|value| Some(Paper::of(value.to_bits() as i64 as i128)))
                .collect(),
        ),
        Column::new(
            SqlType::FLOAT,
            floats
                .iter()
                .map(|value| Some(Paper::of(value.to_bits() as i32 as i128)))
                .collect(),
        ),
    ];
    // every case reads the same few numbers
    let double_texts: HashMap<u64, _> = doubles
        .iter()
        .filter(|value| value.is_finite())
        .map(|value| (value.to_bits(), shortest_double(*value)))
        .collect();
    let float_texts: HashMap<u32, _> = floats
        .iter()
        .filter(|value| value.is_finite())
        .map(|value| (value.to_bits(), shortest_float(*value)))
        .collect();
    let (double_texts, float_texts) = (&double_texts, &float_texts);
    let mut cases = Vec::new();
    for to in operand_types() {
        if !to.is_decimal() {
            continue;
        }
        let (precision, scale) = shape(to);
        let of = move |bits: i64, from: SqlType, kind, result: Option<Paper>| match result {
            Some(result) if result.len() > precision => {
                Err((kind, [bits, from.code() as i64, to.code() as i64, 0, 0]))
            }
            result => value(to, Ok(result)),
        };
        cases.push(Case {
            name: "CAST",
            flags: 0,
            ty: to,
            args: &[0],
            expected: Box::new(move |cells: &[&Cell]| {
                let bits = cells[0].as_ref().unwrap().to_i64();
                let value = f64::from_bits(bits as u64);
                let text = double_texts.get(&value.to_bits());
                let result = text.map(|text| at_scale(text, scale, value < 0.0));
                of(
                    bits,
                    SqlType::DOUBLE,
                    ErrorKind::InconvertibleDouble,
                    result,
                )
            }),
        });
        cases.push(Case {
            name: "CAST",
            flags: 0,
            ty: to,
            args: &[1],
            expected: Box::new(move |cells: &[&Cell]| {
                let bits = cells[0].as_ref().unwrap().to_i64();
                let value = f32::from_bits(bits as u32);
                let text = float_texts.get(&value.to_bits());
                let result = text.map(|text| at_scale(text, scale, value < 0.0));
                of(bits, SqlType::FLOAT, ErrorKind::InconvertibleFloat, result)
            }),
        });
    }
    for constants in [&[][..], &[0, 1]] {
        check(&cases, &columns, constants, &mut failures);
    }
    assert!(failures > 0, "no row failed");
}

#[test]
fn decimals_cast_to_the_closest_double_and_float() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let mut failures = 0;
    for from in operand_types() {
        if !from.is_decimal() {
            continue;
        }
        let mut cells = Column::random(&mut rng, from, 203).cells;
        let (precision, scale) = shape(from);
        for cell in cells.iter_mut().step_by(3) {
            // a decimal next to the middle of two floats
            let float = f32::from_bits(rng.random_range(0x3000_0000..0x5000_0000));
            let middle = float as f64 + (float.next_up() as f64 - float as f64) / 2.0;
            let near = at_scale(&shortest_double(middle), scale, false)
                .plus(&Paper::of(rng.random_range(-1..=1)));
            if near.len() <= precision {
                *cell = Some(near);
            }
        }
        let columns = [Column::new(from, cells)];
        let number = move |cell: &Paper| format!("{}e-{scale}", text(&Some(cell.clone())));
        let cases = [
            Case {
                name: "CAST",
                flags: 0,
                ty: SqlType::DOUBLE,
                args: &[0],
                expected: Box::new(move |cells: &[&Cell]| {
                    let value = cells[0]
                        .as_ref()
                        .map_or(f64::NAN, |x| number(x).parse().unwrap());
                    Ok(value.to_le_bytes().to_vec())
                }),
            },
            Case {
                name: "CAST",
                flags: 0,
                ty: SqlType::FLOAT,
                args: &[0],
                expected: Box::new(move |cells: &[&Cell]| {
                    let float = cells[0].as_ref().map_or(f32::NAN, |x| {
                        let (float, double): (f32, f64) =
                            (number(x).parse().unwrap(), number(x).parse().unwrap());
                        // Java has no FLOAT past the largest
                        if double.abs() > f32::MAX as f64 && float.abs() >= f32::MAX {
                            f32::NAN
                        } else {
                            float
                        }
                    });
                    Ok(float.to_le_bytes().to_vec())
                }),
            },
        ];
        for constants in [&[][..], &[0]] {
            check(&cases, &columns, constants, &mut failures);
        }
    }
    assert_eq!(failures, 0);
}

#[test]
fn chosen_decimals_rescale_to_the_type_of_the_call() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let mut failures = 0;
    let types = operand_types();
    for &to in &types {
        if !to.is_decimal() {
            continue;
        }
        for _ in 0..6 {
            let [a, b] = [0, 0].map(|_| types[rng.random_range(0..types.len())]);
            let flags = (0..ROWS)
                .map(|_| Some(Paper::of(rng.random_range(0..2))))
                .collect();
            let columns = [
                Column::new(SqlType::BOOLEAN, flags),
                Column::random(&mut rng, a, ROWS),
                Column::random(&mut rng, b, ROWS),
            ];
            let of = move |from: SqlType, cell: &Cell| {
                let cell = cell.as_ref().map(|x| cast(from, to, x));
                value(to, cell.transpose())
            };
            let cases = [
                Case {
                    name: "CASE",
                    flags: 0,
                    ty: to,
                    args: &[0, 1, 2],
                    expected: Box::new(move |cells: &[&Cell]| {
                        if cells[0].as_ref().unwrap().is_zero() {
                            of(b, cells[2])
                        } else {
                            of(a, cells[1])
                        }
                    }),
                },
                Case {
                    name: "COALESCE",
                    flags: 0,
                    ty: to,
                    args: &[1, 2],
                    expected: Box::new(move |cells: &[&Cell]| match cells[0] {
                        Some(_) => of(a, cells[0]),
                        None => of(b, cells[1]),
                    }),
                },
            ];
            for constants in [&[][..], &[1], &[2]] {
                check(&cases, &columns, constants, &mut failures);
            }
        }
    }
    assert!(failures > 0, "no row failed");
}

/// The rows of the errors of the one root of `w`.
fn failed_rows(w: &Writer, columns: &[ColumnDesc], rows: usize) -> Vec<u32> {
    let tas = TestAllocatorState::new();
    let (_, errors) = evaluate_on(Tier::detect(), w, &tas, columns, rows);
    errors.iter().map(|error| error.row).collect()
}

#[test]
fn a_null_leaves_the_operands_java_skips_unread() {
    let ty = decimal(5, 2);
    let value = [150i32, i32::MIN, 150];
    // casts that fail on every row
    let wide = [999_999i32; 3];
    let columns = [fixed(ty, &value), fixed(decimal(9, 0), &wide)];
    let failing = |w: &mut Writer, to: SqlType| {
        let wide = w.column(1, decimal(9, 0));
        w.call("CAST", to, &[wide])
    };
    let mut w = Writer::default();
    let (x, low) = (w.column(0, ty), w.column(0, ty));
    let high = failing(&mut w, ty);
    let root = w.call("BETWEEN_DECIMAL", SqlType::BOOLEAN, &[x, low, high]);
    w.root(root);
    assert_eq!(failed_rows(&w, &columns, 3), [0, 2]);

    // NULLIF reads the second value of a NULL first one at the same scale
    for (right, expected) in [(ty, &[0, 1, 2][..]), (decimal(5, 1), &[0, 2])] {
        let mut w = Writer::default();
        let x = w.column(0, ty);
        let y = failing(&mut w, right);
        let root = w.call("NULLIF", ty, &[x, y]);
        w.root(root);
        assert_eq!(failed_rows(&w, &columns, 3), expected);
    }

    // a rounding reads the places of a value, and the value of its places
    let mut w = Writer::default();
    let x = w.column(0, ty);
    let places = failing(&mut w, ty);
    let places = w.call("CAST", SqlType::INT, &[places]);
    let root = w.call("ROUND_DECIMAL", decimal(6, 2), &[x, places]);
    w.root(root);
    assert_eq!(failed_rows(&w, &columns, 3), [0, 2]);
    for (places, expected) in [(i32::MIN, &[][..]), (1, &[0, 1, 2])] {
        let mut w = Writer::default();
        let x = failing(&mut w, ty);
        let places = w.int(places);
        let root = w.call("ROUND_DECIMAL", ty, &[x, places]);
        w.root(root);
        assert_eq!(failed_rows(&w, &columns, 3), expected);
    }

    for (name, to) in [
        ("ADD_DECIMAL", decimal(6, 2)),
        ("SUB_DECIMAL", decimal(6, 2)),
        ("MUL_DECIMAL", decimal(76, 4)),
        ("DIV_DECIMAL", decimal(76, 4)),
        ("REM_DECIMAL", ty),
    ] {
        // the left operand decides, not the right one
        for (is_left_null, expected) in [(true, &[0, 2][..]), (false, &[0, 1, 2])] {
            let mut w = Writer::default();
            let args = if is_left_null {
                [w.column(0, ty), failing(&mut w, ty)]
            } else {
                [failing(&mut w, ty), w.column(0, ty)]
            };
            let root = w.call(name, to, &args);
            w.root(root);
            assert_eq!(failed_rows(&w, &columns, 3), expected, "{name}");
        }
    }

    // a bare NULL leaves every row of the others unread
    let null = SqlType::of(tag::NULL as i32);
    for name in ["ADD_DECIMAL", "BETWEEN_DECIMAL"] {
        let mut w = Writer::default();
        let x = w.constant(null, &[0]);
        let y = failing(&mut w, ty);
        let root = if name == "ADD_DECIMAL" {
            w.call(name, decimal(6, 2), &[x, y])
        } else {
            let z = failing(&mut w, ty);
            w.call(name, SqlType::BOOLEAN, &[x, y, z])
        };
        w.root(root);
        assert!(failed_rows(&w, &columns, 3).is_empty(), "{name}");
    }
}

#[test]
fn a_bare_null_makes_the_result_null() {
    let ty = decimal(5, 2);
    let column = [150i32, i32::MIN, 0];
    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let null = SqlType::of(tag::NULL as i32);
    for (name, to) in [
        ("ADD_DECIMAL", decimal(6, 2)),
        ("MUL_DECIMAL", decimal(76, 2)),
        ("DIV_DECIMAL", decimal(76, 2)),
        ("REM_DECIMAL", ty),
        ("GREATEST", ty),
        ("LEAST", ty),
        ("NULLIF", ty),
        ("COALESCE", ty),
        ("LT_DECIMAL", SqlType::BOOLEAN),
        ("EQ_DECIMAL", SqlType::BOOLEAN),
    ] {
        let x = w.column(0, ty);
        let y = w.constant(null, &[0]);
        let root = w.call(name, to, &[x, y]);
        w.root(root);
    }
    let (outputs, errors) = evaluate_on(Tier::detect(), &w, &tas, &[fixed(ty, &column)], 3);
    assert!(errors.is_empty());
    let nulls = |ty: SqlType, held: usize| stored(ty, &None).repeat(held);
    let same: Vec<u8> = column.iter().flat_map(|v| v.to_le_bytes()).collect();
    for (at, ty) in [
        (0, decimal(6, 2)),
        (1, decimal(76, 2)),
        (2, decimal(76, 2)),
        (3, ty),
    ] {
        let (held, bytes) = &outputs[at];
        assert_eq!(*bytes, nulls(ty, *held as usize), "root {at}");
    }
    for (_, bytes) in &outputs[4..8] {
        assert_eq!(*bytes, same);
    }
    assert_eq!(outputs[8].1, [0, 0, 0]);
    assert_eq!(outputs[9].1, [0, 1, 0]);
}

#[test]
fn rejects_the_calls_java_has_no_kernel_for() {
    let tas = TestAllocatorState::new();
    let (ty, date) = (decimal(5, 2), SqlType::DATE);
    let calls: [(&str, u16, SqlType, &[SqlType]); 11] = [
        // a type other than the one the binder gives
        ("ADD_DECIMAL", 0, decimal(5, 2), &[ty, ty]),
        ("ADD_DECIMAL", 0, decimal(6, 1), &[ty, ty]),
        ("MUL_DECIMAL", 0, decimal(10, 4), &[ty, ty]),
        ("REM_DECIMAL", 0, decimal(4, 2), &[ty, ty]),
        ("ABS_DECIMAL", 0, decimal(6, 2), &[ty]),
        ("ADD_DECIMAL", 0, decimal(22, 2), &[ty, date]),
        ("LT_DECIMAL", 0, SqlType::BOOLEAN, &[ty, SqlType::DOUBLE]),
        (
            "BETWEEN_DECIMAL",
            flags::NEGATED,
            SqlType::BOOLEAN,
            &[ty, ty, ty],
        ),
        ("GREATEST", 0, decimal(4, 2), &[ty, ty]),
        ("NULLIF", 0, decimal(6, 2), &[ty, ty]),
        ("ROUND_DECIMAL", 0, ty, &[SqlType::INT, SqlType::INT]),
    ];
    for (name, flags, to, args) in calls {
        let mut w = Writer::default();
        let args: Vec<u16> = args
            .iter()
            .zip(0..)
            .map(|(&ty, at)| w.column(at, ty))
            .collect();
        let root = w.call_flags(name, flags, to, &args);
        w.root(root);
        let message = super::parse_error(&w, &tas);
        assert!(
            message.starts_with("unsupported operation"),
            "{name}: {message}"
        );
    }
}
