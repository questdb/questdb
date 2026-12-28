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

use super::{evaluate, evaluate_on, fixed, state_on, Writer};
use crate::allocator::TestAllocatorState;
use crate::kernel::expr::errors::{CellError, ErrorKind};
use crate::kernel::expr::eval::BLENDED_WORK;
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::program::{flags, Program};
use crate::kernel::expr::registry::Op;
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
    pub fn rounded(&self, divisor: &Self, mode: &str) -> Self {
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

    pub fn random(rng: &mut StdRng, length: usize) -> Self {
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

/// GREATEST or LEAST of the values of `operands`, each with its type, as
/// values of `ty`.
fn greatest(
    ty: SqlType,
    operands: [(SqlType, Result<Cell, Fault>); 2],
    is_greatest: bool,
) -> Result<Cell, Fault> {
    let mut best: Cell = None;
    for (from, cell) in operands {
        let Some(value) = cell? else {
            continue;
        };
        // Java shows the magnitude of the value it fails
        let value = cast(from, ty, &value).or_else(|_| inconvertible(from, ty, &value.abs()))?;
        best = Some(match best {
            Some(best) if (value.compare(&best).is_gt()) != is_greatest => best,
            _ => value,
        });
    }
    Ok(best)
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
    name: &'a str,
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
pub(super) fn tiers() -> Vec<Tier> {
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
    check_calls(cases, columns, constants, failures, &|w, case| {
        let case = &cases[case];
        let args: Vec<u16> = case
            .args
            .iter()
            .map(|&at| {
                if constants.contains(&at) {
                    w.constant(columns[at].ty, columns[at].at(0))
                } else {
                    w.column(at as u32, columns[at].ty)
                }
            })
            .collect();
        w.call_flags(case.name, case.flags, case.ty, &args)
    });
}

/// [`check`] of cases whose calls `call` writes.
fn check_calls(
    cases: &[Case],
    columns: &[Column],
    constants: &[usize],
    failures: &mut usize,
    call: &dyn Fn(&mut Writer, usize) -> u16,
) {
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
        for (index, case) in cases.iter().enumerate() {
            let when = (selection > 0)
                .then(|| w.column((columns.len() + selection) as u32, SqlType::BOOLEAN));
            let call = call(&mut w, index);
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
                            .map(|&at| columns[at].ty.to_string())
                            .collect::<Vec<_>>()
                            .join(", "),
                        case.ty,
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
                columns.iter().map(|c| c.ty.to_string()).collect::<Vec<_>>(),
            );
        }
        assert_eq!(errors.len(), expected_errors.len());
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
                        let operands =
                            [(a, cells[0]), (b, cells[1])].map(|(ty, cell)| (ty, Ok(cell.clone())));
                        value(union, greatest(union, operands, is_greatest))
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

/// The roundings, and their modes in Java's `RoundingMode`.
const ROUNDINGS: [(&str, &str); 6] = [
    ("CEIL_DECIMAL", "CEILING"),
    ("FLOOR_DECIMAL", "FLOOR"),
    ("ROUND_DECIMAL", "HALF_UP"),
    ("ROUND_DOWN_DECIMAL", "DOWN"),
    ("ROUND_HALF_EVEN_DECIMAL", "HALF_EVEN"),
    ("ROUND_UP_DECIMAL", "UP"),
];

#[test]
fn roundings_match_paper() {
    let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
    let mut failures = 0;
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
        let cases: Vec<Case> = ROUNDINGS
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
            for (name, mode) in ROUNDINGS {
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

/// The numbers that a vector computes as doubles end at 2^51, and a rounding can pass
/// that end: each of the modes, to each place, of the integers next to it.
#[test]
fn roundings_past_the_last_small_integer_match_paper() {
    const LAST: i128 = 1 << 51;
    let mut failures = 0;
    for from in [
        decimal(18, 0),
        decimal(18, 2),
        decimal(38, 0),
        decimal(76, 0),
    ] {
        let (precision, scale) = shape(from);
        let values = [LAST - 1, LAST, LAST + 1]
            .into_iter()
            .flat_map(|value| [value, -value]);
        let cells = values
            .cycle()
            .take(ROWS)
            .map(|value| Some(Paper::of(value)));
        let cells: Vec<Cell> = cells.collect();
        for places in -15..0 {
            let columns = [
                Column::new(from, cells.clone()),
                Column::new(SqlType::INT, vec![Some(Paper::of(places)); ROWS]),
            ];
            let cases: Vec<Case> = ROUNDINGS
                .iter()
                .map(|&(name, mode)| {
                    let carry = (mode != "DOWN") as usize;
                    let to = decimal((precision - scale + carry).min(MAX_DIGITS), 0);
                    Case {
                        name,
                        flags: 0,
                        ty: to,
                        args: &[0, 1],
                        expected: Box::new(move |cells: &[&Cell]| {
                            let x = cells[0].as_ref().unwrap();
                            value(to, round(from, to, mode, x, places as i32).map(Some))
                        }),
                    }
                })
                .collect();
            check(&cases, &columns, &[1], &mut failures);
        }
    }
    assert_eq!(failures, 0);
}

/// An expression of a test.
#[derive(Clone, Debug)]
enum Node {
    Column(usize),
    Constant(SqlType, Cell),
    /// The value of the LET around it.
    Value,
    Call(&'static str, SqlType, Vec<Node>),
}

impl Node {
    fn call(name: &'static str, ty: SqlType, args: impl Into<Vec<Node>>) -> Self {
        Node::Call(name, ty, args.into())
    }

    /// Writes the expression; `value` is the instruction [`Node::Value`] names.
    fn write(&self, w: &mut Writer, types: &[SqlType], value: Option<(u16, SqlType)>) -> u16 {
        match self {
            Node::Column(at) => w.column(*at as u32, types[*at]),
            Node::Constant(ty, cell) => w.constant(*ty, &stored(*ty, cell)),
            Node::Value => {
                let (value, ty) = value.unwrap();
                w.instr("REF", 0, ty, &[value], &[])
            }
            Node::Call("LET", ty, args) => {
                let first = args[0].write(w, types, value);
                let named = Some((first, args[0].ty(types, None)));
                let body = args[1].write(w, types, named);
                w.instr("LET", 0, *ty, &[first, body], &[])
            }
            Node::Call(name, ty, args) => {
                let args: Vec<u16> = args.iter().map(|arg| arg.write(w, types, value)).collect();
                w.call(name, *ty, &args)
            }
        }
    }

    fn ty(&self, types: &[SqlType], value: Option<SqlType>) -> SqlType {
        match self {
            Node::Column(at) => types[*at],
            Node::Constant(ty, _) | Node::Call(_, ty, _) => *ty,
            Node::Value => value.unwrap(),
        }
    }

    /// The value on a row of `cells`, as SQL defines it: `value` is that of
    /// [`Node::Value`].
    fn eval(
        &self,
        types: &[SqlType],
        cells: &[&Cell],
        value: Option<(&Cell, SqlType)>,
    ) -> Result<Cell, Fault> {
        let (name, ty, args) = match self {
            Node::Column(at) => return Ok(cells[*at].clone()),
            Node::Constant(_, cell) => return Ok(cell.clone()),
            Node::Value => return Ok(value.unwrap().0.clone()),
            Node::Call(name, ty, args) => (*name, *ty, args),
        };
        let type_of = |at: usize| args[at].ty(types, value.map(|(_, ty)| ty));
        let eval = |at: usize| args[at].eval(types, cells, value);
        // an operand of the decimal type `ty`
        let converted = |at: usize| match eval(at)? {
            Some(cell) => cast(type_of(at), ty, &cell).map(Some),
            None => Ok(None),
        };
        match name {
            "LET" => {
                let first = eval(0)?;
                args[1].eval(types, cells, Some((&first, type_of(0))))
            }
            "CASE" => match eval(0)? {
                Some(when) if !when.is_zero() => converted(1),
                _ => converted(2),
            },
            "COALESCE" => match converted(0)? {
                None => converted(1),
                cell => Ok(cell),
            },
            "CAST" => converted(0),
            "GREATEST" => greatest(ty, [0, 1].map(|at| (type_of(at), eval(at))), true),
            "ABS_DECIMAL" => Ok(eval(0)?.map(|cell| cell.abs())),
            "NEG_DECIMAL" => Ok(eval(0)?.map(|cell| cell.negated())),
            "ROUND_DECIMAL" => match (eval(0)?, eval(1)?) {
                (Some(cell), Some(places)) => {
                    let places = places.to_i64() as i32;
                    round(type_of(0), ty, "HALF_UP", &cell, places).map(Some)
                }
                _ => Ok(None),
            },
            _ => {
                let (a, b) = (type_of(0), type_of(1));
                // Java leaves the second operand unread where the first is NULL
                let Some(x) = eval(0)? else {
                    return Ok(match name {
                        "LT_DECIMAL" => Some(Paper::default()),
                        _ => None,
                    });
                };
                let Some(y) = eval(1)? else {
                    return Ok(match name {
                        "LT_DECIMAL" => Some(Paper::default()),
                        "NULLIF" => Some(x),
                        _ => None,
                    });
                };
                match name {
                    "NULLIF" => Ok((!order(a, b, &x, &y).is_eq()).then_some(x)),
                    "LT_DECIMAL" => Ok(Some(Paper::of(order(a, b, &x, &y).is_lt() as i128))),
                    _ => arithmetic(name, a, b, &x, &y).map(Some),
                }
            }
        }
    }
}

/// A program computes in the digits of its values: every operation over the
/// result of another, with the digits of both sides of each storage.
#[test]
fn nested_expressions_match_paper() {
    check_nested_expressions(crate::kernel::test_seed());
}

/// The seed has a row whose first factor is NULL and whose second one overflows.
#[test]
fn nested_expressions_of_a_known_seed_match_paper() {
    check_nested_expressions(1_798_107_610_797_515_000);
}

fn check_nested_expressions(seed: u64) {
    let mut rng = StdRng::seed_from_u64(seed);
    let types = [
        (1, 0),
        (4, 1),
        (8, 2),
        (9, 2),
        (9, 9),
        (10, 2),
        (15, 2),
        (18, 0),
        (18, 9),
        (19, 4),
        (20, 2),
        (29, 3),
        (38, 10),
        (38, 38),
        (47, 5),
    ]
    .map(|(precision, scale)| decimal(precision, scale));
    let mut failures = 0;
    for &a in &types {
        for &b in &types {
            let c = types[rng.random_range(0..types.len())];
            let mut columns: Vec<Column> = [a, b, c]
                .map(|ty| Column::random(&mut rng, ty, ROWS))
                .into();
            let flags = (0..ROWS).map(|_| Some(Paper::of(rng.random_range(0..2))));
            columns.push(Column::new(SqlType::BOOLEAN, flags.collect()));
            let column_types: Vec<SqlType> = columns.iter().map(|column| column.ty).collect();
            let of_columns = &column_types[..];
            let of = |name: &'static str, x: Node, y: Node| {
                let ty = arithmetic_type(name, x.ty(of_columns, None), y.ty(of_columns, None));
                Node::call(name, ty, [x, y])
            };
            let int = |value: i128| Node::Constant(SqlType::INT, Some(Paper::of(value)));
            let one = || Node::Constant(decimal(1, 0), Some(Paper::of(1)));
            let null = |ty| Node::Constant(ty, None);
            let (x, y, z) = (Node::Column(0), Node::Column(1), Node::Column(2));
            let product = of("MUL_DECIMAL", x.clone(), y.clone());
            let ty = product.ty(of_columns, None);
            // the type of a choice between `a` and `b`
            let union = |a: SqlType, b: SqlType| {
                let ((p1, s1), (p2, s2)) = (shape(a), shape(b));
                let scale = s1.max(s2);
                decimal(((p1 - s1).max(p2 - s2) + scale).min(MAX_DIGITS), scale)
            };
            let discounted = of(
                "MUL_DECIMAL",
                x.clone(),
                of("SUB_DECIMAL", one(), y.clone()),
            );
            let when = |then: Node, other: Node| {
                let ty = union(then.ty(of_columns, None), other.ty(of_columns, None));
                Node::call("CASE", ty, [Node::Column(3), then, other])
            };
            let greatest = |a: Node, b: Node| {
                let ty = union(a.ty(of_columns, None), b.ty(of_columns, None));
                Node::call("GREATEST", ty, [a, b])
            };
            let places = scale_of(ty).saturating_sub(1).min(3);
            let rounded = if places < scale_of(ty) {
                decimal(MAX_DIGITS - scale_of(ty) + places + 1, places)
            } else {
                ty
            };
            let left_of_point = decimal(MAX_DIGITS - scale_of(ty) + 1, 0);
            let mut trees = vec![
                product.clone(),
                discounted.clone(),
                Node::call("ABS_DECIMAL", ty, [product.clone()]),
                Node::call("NEG_DECIMAL", ty, [product.clone()]),
                Node::call("LT_DECIMAL", SqlType::BOOLEAN, [product.clone(), z.clone()]),
                Node::call("NULLIF", ty, [product.clone(), int(0)]),
                Node::call("NULLIF", ty, [product.clone(), z.clone()]),
                Node::call("COALESCE", ty, [product.clone(), int(0)]),
                Node::call("COALESCE", ty, [null(ty), product.clone()]),
                Node::call("LET", ty, [product.clone(), Node::Value]),
                Node::call(
                    "ROUND_DECIMAL",
                    rounded,
                    [product.clone(), int(places as i128)],
                ),
                when(product.clone(), int(0)),
                when(int(-12), product.clone()),
                when(product.clone(), null(ty)),
                when(z.clone(), product.clone()),
                when(x.clone(), one()),
                greatest(product.clone(), z.clone()),
                greatest(discounted.clone(), product.clone()),
                Node::call("CAST", SqlType::decimal(38, 4), [product.clone()]),
                Node::call("CAST", SqlType::decimal(9, 2), [product.clone()]),
                Node::call("CAST", SqlType::decimal(76, 40), [product.clone()]),
                of("ADD_DECIMAL", product.clone(), z.clone()),
                of("ADD_DECIMAL", product.clone(), int(7)),
                of("ADD_DECIMAL", x.clone(), int(i32::MAX as i128)),
                of("SUB_DECIMAL", discounted.clone(), product.clone()),
                of("MUL_DECIMAL", product.clone(), z.clone()),
                of("MUL_DECIMAL", z.clone(), when(product.clone(), int(0))),
                of("MUL_DECIMAL", x.clone(), int(-100)),
                of("DIV_DECIMAL", product.clone(), z.clone()),
                of("REM_DECIMAL", product.clone(), z.clone()),
                of("ADD_DECIMAL", int(5), null(b)),
            ];
            if shape(rounded).0 < MAX_DIGITS && places < scale_of(ty) {
                trees.push(Node::call(
                    "ROUND_DECIMAL",
                    left_of_point,
                    [product.clone(), int(-2)],
                ));
            }
            let sum_of_value = {
                let sum = arithmetic_type("ADD_DECIMAL", ty, a);
                Node::call(
                    "LET",
                    sum,
                    [
                        product.clone(),
                        Node::call("ADD_DECIMAL", sum, [Node::Value, x.clone()]),
                    ],
                )
            };
            trees.push(sum_of_value);
            let names: Vec<String> = trees.iter().map(|tree| format!("{tree:?}")).collect();
            let cases: Vec<Case> = trees
                .iter()
                .zip(&names)
                .map(|(tree, name)| {
                    let ty = tree.ty(of_columns, None);
                    let expected =
                        move |cells: &[&Cell]| value(ty, tree.eval(of_columns, cells, None));
                    Case {
                        name,
                        flags: 0,
                        ty,
                        args: &[0, 1, 2, 3],
                        expected: Box::new(expected),
                    }
                })
                .collect();
            check_calls(&cases, &columns, &[], &mut failures, &|w, case| {
                trees[case].write(w, of_columns, None)
            });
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
    // 18 digits hold the middle of two doubles with up to 2 decimal places
    for from in operand_types().into_iter().chain([decimal(18, 2)]) {
        if !from.is_decimal() {
            continue;
        }
        let mut cells = Column::random(&mut rng, from, 203).cells;
        let (precision, scale) = shape(from);
        for cell in cells.iter_mut().step_by(3) {
            // a decimal in the middle of two floats or of two doubles, or next
            // to it
            let middle = if rng.random_range(0..2) == 0 {
                let float = f32::from_bits(rng.random_range(0x3000_0000..0x5000_0000));
                let middle = float as f64 + (float.next_up() as f64 - float as f64) / 2.0;
                at_scale(&shortest_double(middle), scale, false)
            } else {
                // 54 bits, the last of which is set, times 2^-halves
                let odd = rng.random_range(1i128 << 53..1 << 54) | 1;
                let halves = rng.random_range(0..=scale.min(3));
                Paper::of(odd * 5i128.pow(halves as u32)).shifted(scale - halves)
            };
            let near = middle.plus(&Paper::of(rng.random_range(-1..=1)));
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

/// A NULL factor leaves the other one unread, a product that overflows included, as
/// `ArithmeticDecimal256Function.calc` does.
#[test]
fn a_null_factor_leaves_a_product_that_overflows_unread() {
    let (a, b, c) = (decimal(38, 10), decimal(47, 5), decimal(9, 2));
    let bytes = |ty, digits: [Option<i128>; 4]| {
        let cells = digits.map(|value| stored(ty, &value.map(Paper::of)));
        cells.concat()
    };
    let words = |bytes: Vec<u8>| -> Vec<u64> {
        let words = bytes.chunks(8).map(|word| {
            let mut padded = [0; 8];
            padded[..word.len()].copy_from_slice(word);
            u64::from_le_bytes(padded)
        });
        words.collect()
    };
    let x = words(bytes(
        a,
        [Some(25_167_917_564_903_321_096 * 10i128.pow(17)); 4],
    ));
    let y = words(stored(b, &Some(Paper::power(45))).repeat(4));
    // the third row takes the other arm
    let z = words(bytes(c, [None, Some(100), Some(100), None]));
    let when = [1u8, 1, 0, 0];
    let columns = [
        fixed(a, &x),
        fixed(b, &y),
        fixed(c, &z),
        fixed(SqlType::BOOLEAN, &when),
    ];
    for (is_first, expected) in [(true, &[1][..]), (false, &[0, 1])] {
        let mut w = Writer::default();
        let z = w.column(2, c);
        let when = w.column(3, SqlType::BOOLEAN);
        let (x, y) = (w.column(0, a), w.column(1, b));
        let product = w.call("MUL_DECIMAL", decimal(76, 15), &[x, y]);
        let zero = w.int(0);
        let value = w.call("CASE", decimal(76, 15), &[when, product, zero]);
        let args = if is_first { [z, value] } else { [value, z] };
        let root = w.call("MUL_DECIMAL", decimal(76, 17), &args);
        w.root(root);
        assert_eq!(failed_rows(&w, &columns, 4), expected, "{is_first}");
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
    // no value is less than NULL, which is one value for every row
    assert_eq!(outputs[8], (1, vec![0]));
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

/// The arms of a CASE that cost less than leaving out the rows of the others compute
/// every row: decimals of up to 128 bits that cannot fail. A constant arm computes one.
#[test]
fn a_case_computes_narrow_decimals_at_every_row() {
    let tas = TestAllocatorState::new();
    let work_of_arms = |a: SqlType, b: SqlType| {
        let mut w = Writer::default();
        let when = w.column(0, SqlType::BOOLEAN);
        let (x, y) = (w.column(1, a), w.column(2, b));
        let one = w.constant(decimal(1, 0), &stored(decimal(1, 0), &Some(Paper::of(1))));
        let rest_type = arithmetic_type("SUB_DECIMAL", decimal(1, 0), b);
        let rest = w.call("SUB_DECIMAL", rest_type, &[one, y]);
        let product_type = arithmetic_type("MUL_DECIMAL", a, rest_type);
        let product = w.call("MUL_DECIMAL", product_type, &[x, rest]);
        let zero = w.int(0);
        let case = w.call("CASE", product_type, &[when, product, zero]);
        w.root(case);
        let program = Program::parse(&w.bytes(), tas.allocator()).unwrap();
        let case = program
            .instrs()
            .iter()
            .find(|instr| matches!(instr.op, Op::Case { .. }))
            .unwrap();
        let args = program.args(case);
        let work = |arg: u16| program.instr(arg as usize).unwrap().work;
        (work(args[1]), work(args[2]))
    };
    assert_eq!(work_of_arms(decimal(8, 2), decimal(4, 2)), (2, 0));
    // a product of two factors of 64 bits has 128
    let (product, zero) = work_of_arms(decimal(15, 2), decimal(15, 2));
    assert_eq!((product, zero), (5, 0));
    assert!(product <= BLENDED_WORK);
    // 256 bits, and a product that can overflow them
    for (a, b) in [
        (decimal(30, 2), decimal(15, 2)),
        (decimal(60, 2), decimal(30, 2)),
    ] {
        assert!(work_of_arms(a, b).0 > BLENDED_WORK, "{a} * {b}");
    }
}

/// Two strips of the loops that watch their values, and a vector that is not full.
const WATCHED_ROWS: usize = 2 * 512 + 5;

/// Whether each of some calls of a program computes compact decimals, see
/// [`Vector::try_compact`](crate::kernel::expr::vector::Vector::try_compact).
type Compact = Vec<bool>;

/// Evaluates `x * y` and then `(x * y) name z`, whose argument types are `types`, in a new state
/// for each tier. The rows have `values`, those that all rows share at `constants`. Checks the
/// result of each row, and returns whether the product was compact, and whether the sum was.
fn watch_sum(
    name: &str,
    types: [SqlType; 3],
    values: &[[Cell; 3]],
    constants: &[usize],
) -> Vec<Compact> {
    let columns = [0, 1, 2].map(|at| {
        Column::new(
            types[at],
            values.iter().map(|row| row[at].clone()).collect(),
        )
    });
    let mut w = Writer { position: POSITION, ..Writer::default() };
    let [x, y, z] = [0, 1, 2].map(|at| match constants.contains(&at) {
        true => w.constant(types[at], columns[at].at(0)),
        false => w.column(at as u32, types[at]),
    });
    let product_type = arithmetic_type("MUL_DECIMAL", types[0], types[1]);
    let product = w.call("MUL_DECIMAL", product_type, &[x, y]);
    let sum_type = arithmetic_type(name, product_type, types[2]);
    let sum = w.call(name, sum_type, &[product, z]);
    // a reader of the sum: what a root computes is never compact
    let zero = w.constant(decimal(1, 0), &[0]);
    let root_type = arithmetic_type("ADD_DECIMAL", sum_type, decimal(1, 0));
    let root = w.call("ADD_DECIMAL", root_type, &[sum, zero]);
    w.root(root);
    let expected: Vec<Vec<u8>> = values
        .iter()
        .map(|[x, y, z]| {
            let (Some(x), Some(y), Some(z)) = (x, y, z) else {
                return stored(root_type, &None);
            };
            let product = arithmetic("MUL_DECIMAL", types[0], types[1], x, y).unwrap();
            let sum = arithmetic(name, product_type, types[2], &product, z).unwrap();
            stored(root_type, &Some(sum))
        })
        .collect();
    let storage: Vec<Vec<i64>> = columns
        .iter()
        .map(|column| {
            let (words, _) = column.bytes.as_chunks::<8>();
            words.iter().map(|&word| i64::from_le_bytes(word)).collect()
        })
        .collect();
    let descs: Vec<ColumnDesc> = columns
        .iter()
        .zip(&storage)
        .map(|(column, words)| fixed(column.ty, words))
        .collect();
    let tas = TestAllocatorState::new();
    super::tiers()
        .into_iter()
        .map(|tier| {
            let mut s = state_on(&w, tier, &tas);
            // SAFETY: the columns outlive the evaluation.
            unsafe { s.evaluate(&descs, values.len()) }.unwrap();
            let output = &s.outputs()[0];
            assert_eq!(output.rows as usize, values.len());
            // SAFETY: the output holds `data_size` bytes until the next evaluation.
            let bytes = unsafe {
                std::slice::from_raw_parts(output.data as *const u8, output.data_size as usize)
            };
            let width = root_type.fixed_width().unwrap();
            for (row, (actual, expected)) in bytes.chunks(width).zip(&expected).enumerate() {
                assert_eq!(actual, expected, "row {row}: {:?}", values[row]);
            }
            vec![s.vector(product).is_compact(), s.vector(sum).is_compact()]
        })
        .collect()
}

/// A decimal of many digits computes in 64 bits while every value has room there, whatever its
/// type says, and in the bits of its type from the first value on that has none.
#[test]
fn a_decimal_is_compact_as_long_as_its_values_have_room() {
    let long = decimal(18, 0);
    let bit = |at: u32| 1i128 << at;
    let max = 10i128.pow(18) - 1;
    // the factors, whether the product is compact, terms, and whether the sum with each is
    #[rustfmt::skip]
    type Border<'a> = (i128, i128, bool, &'a [(i128, bool)]);
    let borders: [Border<'_>; 16] = [
        (7, 11, true, &[(-77, true), (max, true), (-max, true)]),
        // 32 and 30 bits, the most that one instruction multiplies; compact_sum checks full
        // signed 64-bit overflow so sums up to i64::MAX stay compact.
        (
            bit(32) - 1,
            bit(30) - 1,
            true,
            &[(bit(32) + bit(30) - 2, true), (bit(32) + bit(30) - 1, true)],
        ),
        (bit(30) - 1, bit(32) - 1, true, &[(0, true)]),
        (bit(32) - 1, bit(30), false, &[(0, false)]),
        (
            bit(31) - 1,
            bit(31) - 1,
            true,
            &[(bit(32) - 2, true), (bit(32) - 1, true)],
        ),
        (bit(31), bit(31), false, &[(0, false)]),
        // a factor of more than 32 bits
        (bit(32), bit(29) - 1, true, &[(0, true)]),
        (bit(32), bit(29), false, &[(0, false)]),
        (max, 3, true, &[(max, true)]),
        (max, 4, false, &[(0, false)]),
        // 2^62 fits in both compact products and full-range compact sums
        (
            -bit(31),
            -bit(31),
            true,
            &[(-1, true), (0, true), (1, true)],
        ),
        (-bit(31), bit(31), false, &[(0, false)]),
        (
            -bit(31),
            bit(31) - 1,
            true,
            &[(-bit(31), true), (-bit(31) - 1, true)],
        ),
        (-bit(31) - 1, bit(31) - 1, false, &[(0, false)]),
        (-max, 3, true, &[(-max, true)]),
        (3, -max, true, &[(max, true)]),
    ];
    let paper = |value: i128| Some(Paper::of(value));
    let check = |special: [Cell; 3], expected: [bool; 2]| {
        let negated = [
            special[0].clone(),
            special[1].clone(),
            special[2].as_ref().map(Paper::negated),
        ];
        for at in [0, 512, WATCHED_ROWS - 1] {
            for constants in [&[][..], &[0], &[1], &[2], &[0, 2]] {
                for (name, special) in [("ADD_DECIMAL", &special), ("SUB_DECIMAL", &negated)] {
                    let values: Vec<[Cell; 3]> = (0..WATCHED_ROWS)
                        .map(|row| {
                            [0, 1, 2].map(|column| match row == at || constants.contains(&column) {
                                true => special[column].clone(),
                                false => paper((row % 3) as i128),
                            })
                        })
                        .collect();
                    for actual in watch_sum(name, [long; 3], &values, constants) {
                        assert_eq!(
                            actual, expected,
                            "{name} {special:?} at {at}, {constants:?}"
                        );
                    }
                }
            }
        }
    };
    for (x, y, is_compact, sums) in borders {
        for &(z, is_sum_compact) in sums {
            check([paper(x), paper(y), paper(z)], [is_compact, is_sum_compact]);
        }
    }
    // NULL takes no room
    check([None, paper(max), paper(max)], [true, true]);
    check([paper(max), None, paper(max)], [true, true]);
    check([paper(max), paper(3), None], [true, true]);
}

/// A sum of compact decimals multiplies a term of few digits by a power of ten, and no other.
#[test]
fn a_compact_sum_rescales_the_term_of_the_smaller_scale() {
    let rows = |z: usize| -> Vec<[Cell; 3]> {
        (0..WATCHED_ROWS)
            .map(|row| {
                let largest = Paper::power(z).minus(&Paper::of(1));
                let z = if row % 2 == 0 {
                    largest
                } else {
                    largest.negated()
                };
                let is_null = row % 7 == 6;
                [
                    Some(Paper::of(row as i128 - 100)),
                    Some(Paper::of(12_345)),
                    (!is_null).then_some(z),
                ]
            })
            .collect()
    };
    let factor = decimal(18, 2);
    for (term, is_compact) in [
        (decimal(18, 4), true),
        (decimal(16, 2), true),
        (decimal(15, 1), true),
        // 19 digits at the scale of the product
        (decimal(17, 2), false),
        (decimal(18, 0), false),
        // the product would multiply
        (decimal(18, 5), false),
    ] {
        let values = rows(term.decimal_precision() as usize);
        for constants in [&[][..], &[1]] {
            for name in ["ADD_DECIMAL", "SUB_DECIMAL"] {
                for actual in watch_sum(name, [factor, factor, term], &values, constants) {
                    assert_eq!(actual, [true, is_compact], "{name} {term}");
                }
            }
        }
    }
}

/// Every reader of a decimal decides whether it can be compact: an operation of decimals, or a
/// name of the value that has such readers alone.
#[test]
fn a_decimal_is_compact_where_every_reader_takes_it() {
    let (long, mid, wide) = (decimal(18, 2), decimal(36, 4), decimal(MAX_DIGITS, 4));
    let cells: Vec<i64> = (0..100).map(|row| row * 31 - 500).collect();
    let descs = [fixed(long, &cells)];
    let product = |w: &mut Writer| {
        let a = w.column(0, long);
        let b = w.column(0, long);
        w.call("MUL_DECIMAL", wide, &[a, b])
    };
    let zero = |w: &mut Writer| w.constant(decimal(1, 0), &[0]);
    type Read<'a> = &'a dyn Fn(&mut Writer, u16) -> u16;
    let test = |w: &mut Writer, value: u16| {
        let zero = zero(w);
        w.call("LT_DECIMAL", SqlType::BOOLEAN, &[value, zero])
    };
    let readers: [(Read, bool); 12] = [
        (&test, true),
        (
            &|w, value| {
                let negated = w.call("NEG_DECIMAL", wide, &[value]);
                test(w, negated)
            },
            true,
        ),
        (
            &|w, value| {
                let two = w.constant(decimal(1, 0), &[2]);
                w.call("DIV_DECIMAL", decimal(MAX_DIGITS, 8), &[value, two])
            },
            true,
        ),
        (
            &|w, value| w.call("CAST", decimal(MAX_DIGITS, 5), &[value]),
            true,
        ),
        (
            &|w, value| {
                let name = w.instr("REF", 0, wide, &[value], &[]);
                let body = test(w, name);
                w.instr("LET", 0, SqlType::BOOLEAN, &[value, body], &[])
            },
            true,
        ),
        // the value of the LET itself
        (
            &|w, value| {
                let name = w.instr("REF", 0, wide, &[value], &[]);
                let zero = zero(w);
                let body = w.call("ADD_DECIMAL", wide, &[name, zero]);
                let named = w.instr("LET", 0, wide, &[value, body], &[]);
                test(w, named)
            },
            true,
        ),
        // read_as widens DECIMAL128 -> DECIMAL256 through of_decimal, which accepts compact
        (
            &|w, value| {
                let name = w.instr("REF", 0, wide, &[value], &[]);
                w.instr("LET", 0, wide, &[value, name], &[])
            },
            true,
        ),
        // LET at the exact narrowed storage width is the root itself (no read_as cast)
        (
            &|w, value| {
                let name = w.instr("REF", 0, mid, &[value], &[]);
                w.instr("LET", 0, mid, &[value, name], &[])
            },
            false,
        ),
        (&|_, value| value, false),
        (&|w, value| w.call("CAST", SqlType::DOUBLE, &[value]), false),
        (
            &|w, value| {
                let zero = zero(w);
                let present = w.call("COALESCE", wide, &[value, zero]);
                test(w, present)
            },
            true,
        ),
        (
            &|w, value| {
                let cond = w.constant(SqlType::BOOLEAN, &[1]);
                let zero = zero(w);
                let chosen = w.call("CASE", wide, &[cond, value, zero]);
                test(w, chosen)
            },
            true,
        ),
    ];
    let tas = TestAllocatorState::new();
    for (index, (read, is_compact)) in readers.into_iter().enumerate() {
        let mut w = Writer::default();
        let value = product(&mut w);
        let root = read(&mut w, value);
        w.root(root);
        let mut s = state_on(&w, Tier::detect(), &tas);
        // SAFETY: the column outlives the evaluation.
        unsafe { s.evaluate(&descs, cells.len()) }.unwrap();
        assert_eq!(s.vector(value).is_compact(), is_compact, "reader {index}");
    }
}

/// After a batch with a value that has no room, some batches do not look for one: they likely
/// have another, and the search would cost them time.
#[test]
fn some_batches_after_a_long_decimal_are_not_compact() {
    let long = decimal(18, 0);
    let wide = decimal(MAX_DIGITS, 0);
    let mut w = Writer::default();
    let a = w.column(0, long);
    let b = w.column(0, long);
    let product = w.call("MUL_DECIMAL", wide, &[a, b]);
    let limit = w.constant(long, &5i64.to_le_bytes());
    let root = w.call("LT_DECIMAL", SqlType::BOOLEAN, &[product, limit]);
    w.root(root);
    let tas = TestAllocatorState::new();
    let mut s = state_on(&w, Tier::detect(), &tas);
    let compact: Vec<bool> = (0..40)
        .map(|batch| {
            let mut cells: Vec<i64> = (0..100).collect();
            if batch == 3 {
                cells[50] = 1 << 40;
            }
            let found: Vec<Vec<u8>> = evaluate(&mut s, &[fixed(long, &cells)], cells.len());
            let expected: Vec<u8> = cells
                .iter()
                .map(|&x| (x as i128 * (x as i128) < 5) as u8)
                .collect();
            assert_eq!(found, [expected]);
            s.vector(product).is_compact()
        })
        .collect();
    let expected: Vec<bool> = (0..40).map(|batch| !(3..19).contains(&batch)).collect();
    assert_eq!(compact, expected);
}

/// A root flagged with `flags::COMPACT` emits `layout::COMPACT` (8-byte signed integers) when
/// values fit, falls back to `layout::FIXED` on overflow, handles error cells as compact NULL,
/// and disables compact on multi-piece evaluations.
#[test]
fn compact_root_outputs_and_inputs_match_wide() {
    use crate::kernel::expr::state::Options;

    let long = decimal(15, 2);
    let wide = decimal(MAX_DIGITS, 4);
    let tas = TestAllocatorState::new();

    // 1. Compact root emits layout::COMPACT when values fit, layout::FIXED when they overflow
    let mut w = Writer::default();
    let a = w.column(0, long);
    let b = w.column(1, long);
    let prod = w.instr(
        "MUL_DECIMAL",
        flags::COMPACT,
        wide,
        &[a, b],
        &[long.code() as i64, long.code() as i64],
    );
    w.root(prod);
    let mut s = state_on(&w, Tier::detect(), &tas);

    let xs: Vec<i64> = vec![0, 1, -1, 12345, -99999, i64::MIN, 1 << 20, -(1 << 20)];
    let ys: Vec<i64> = vec![0, 2, 3, -456, 789, 10, 1 << 20, 1 << 19];
    let descs = [fixed(long, &xs), fixed(long, &ys)];
    // SAFETY: columns outlive the evaluation.
    unsafe { s.evaluate(&descs, xs.len()) }.unwrap();
    let output = s.outputs()[0];
    assert_eq!(output.layout, layout::COMPACT);
    assert_eq!(output.rows, xs.len() as i32);
    assert_eq!(output.data_size, (xs.len() * 8) as u64);
    // SAFETY: output points at `xs.len()` i64s.
    let compact_out = unsafe { std::slice::from_raw_parts(output.data as *const i64, xs.len()) };
    let expected_i64: Vec<i64> = xs
        .iter()
        .zip(&ys)
        .map(|(&x, &y)| {
            if x == i64::MIN || y == i64::MIN {
                i64::MIN
            } else {
                x * y
            }
        })
        .collect();
    assert_eq!(compact_out, expected_i64.as_slice());

    // 2. Reading that layout::COMPACT column into a non-compact reader widens every row accurately
    let mut w_read = Writer::default();
    let col = w_read.column(0, wide);
    w_read.root(col);
    let mut s_read = state_on(&w_read, Tier::detect(), &tas);
    let compact_col = output.column(wide);
    // SAFETY: `output` stays valid until the next evaluation of `s`.
    unsafe { s_read.evaluate(&[compact_col], xs.len()) }.unwrap();
    assert_eq!(s_read.outputs()[0].layout, layout::FIXED);
    assert_eq!(s_read.outputs()[0].data_size, (xs.len() * 32) as u64);
    // SAFETY: output points at `xs.len()` DECIMAL256 values.
    let wide_out = unsafe {
        std::slice::from_raw_parts(s_read.outputs()[0].data as *const [u64; 4], xs.len())
    };
    for (&actual, &exp) in wide_out.iter().zip(&expected_i64) {
        let exp_words = if exp == i64::MIN {
            [i64::MIN as u64, 0, 0, 0]
        } else {
            let sign = (exp >> 63) as u64;
            [sign, sign, sign, exp as u64]
        };
        assert_eq!(actual, exp_words);
    }

    // Indexed gather on layout::COMPACT into non-compact reader
    let index: Vec<i32> = vec![5, 2, 0, 7, 3];
    let indexed_col = ColumnDesc { index: index.as_ptr() as u64, ..compact_col };
    // SAFETY: `index` and `output` outlive the evaluation.
    unsafe { s_read.evaluate(&[indexed_col], index.len()) }.unwrap();
    assert_eq!(s_read.outputs()[0].layout, layout::FIXED);
    let gathered_out = unsafe {
        std::slice::from_raw_parts(s_read.outputs()[0].data as *const [u64; 4], index.len())
    };
    for (&actual, &row) in gathered_out.iter().zip(&index) {
        let exp = expected_i64[row as usize];
        let exp_words = if exp == i64::MIN {
            [i64::MIN as u64, 0, 0, 0]
        } else {
            let sign = (exp >> 63) as u64;
            [sign, sign, sign, exp as u64]
        };
        assert_eq!(actual, exp_words);
    }

    // 3. Overflow batch refuses compact and emits layout::FIXED
    let big_x = vec![1i64 << 35; 8];
    let big_y = vec![1i64 << 35; 8];
    let big_descs = [fixed(long, &big_x), fixed(long, &big_y)];
    // SAFETY: columns outlive evaluation.
    unsafe { s.evaluate(&big_descs, big_x.len()) }.unwrap();
    assert_eq!(s.outputs()[0].layout, layout::FIXED);
    assert_eq!(s.outputs()[0].data_size, (big_x.len() * 32) as u64);

    // 4. Error cell in compact root writes i64::MIN (compact NULL)
    let mut w_err = Writer::default();
    let a = w_err.column(0, long);
    let b = w_err.column(1, long);
    let prod = w_err.instr(
        "MUL_DECIMAL",
        flags::COMPACT,
        wide,
        &[a, b],
        &[long.code() as i64, long.code() as i64],
    );
    w_err.root(prod);
    let mut s_err = state_on(&w_err, Tier::detect(), &tas);
    let cell_error = [CellError {
        row: 2,
        kind: ErrorKind::Message as u16,
        ..CellError::default()
    }];
    let err_descs = [
        ColumnDesc {
            errors: cell_error.as_ptr() as u64,
            error_count: 1,
            ..fixed(long, &xs)
        },
        fixed(long, &ys),
    ];
    // SAFETY: columns and error record outlive evaluation.
    unsafe { s_err.evaluate(&err_descs, xs.len()) }.unwrap();
    assert_eq!(s_err.outputs()[0].layout, layout::COMPACT);
    let err_out =
        unsafe { std::slice::from_raw_parts(s_err.outputs()[0].data as *const i64, xs.len()) };
    assert_eq!(err_out[2], i64::MIN);
    assert_eq!(err_out[3], xs[3] * ys[3]);

    // 5. Multi-piece evaluation disables compact on roots and recovers on next whole batch
    let mut w_mp = Writer::default();
    let a = w_mp.column(0, long);
    let b = w_mp.column(1, long);
    let inner = w_mp.call("MUL_DECIMAL", wide, &[a, b]);
    let c = w_mp.column(0, long);
    let sum = w_mp.instr(
        "ADD_DECIMAL",
        flags::COMPACT,
        wide,
        &[inner, c],
        &[wide.code() as i64, long.code() as i64],
    );
    w_mp.root(sum);
    let mut s_mp = state_on(&w_mp, Tier::detect(), &tas);
    let big_n = 2048;
    let mp_x: Vec<i64> = (0..big_n as i64).collect();
    let mp_y: Vec<i64> = (0..big_n as i64).map(|v| v + 1).collect();
    let mp_descs = [fixed(long, &mp_x), fixed(long, &mp_y)];
    let mut opts = Options { share: 256, ..Options::default() };
    let mut pieces = 0;
    loop {
        // SAFETY: columns outlive evaluation.
        opts.first = unsafe { s_mp.evaluate_own(&mp_descs, big_n, opts) }.unwrap();
        pieces += 1;
        if opts.first >= big_n {
            break;
        }
    }
    assert!(pieces >= 1);
    assert_eq!(s_mp.outputs()[0].layout, layout::FIXED);
    // Subsequent whole-piece batch re-enables compact
    // SAFETY: columns outlive evaluation.
    unsafe { s_mp.evaluate(&descs, xs.len()) }.unwrap();
    assert_eq!(s_mp.outputs()[0].layout, layout::COMPACT);
}

/// Covers M3 decimal compact boundary edge cases:
/// - `(-2^31) * (-2^31) = +2^62` and `ABS(-2^62)` / `NEG(-2^62)` feeding `compact_sum` / `compact_product`,
/// - `of_decimal` rescale `by.down > 18` with 0 (succeeds) and non-0 (fails cleanly),
/// - `of_decimal` rescale `by.up > 18` via `raise_wide`,
/// - `BETWEEN` on compact vectors (boundaries, NULLs, and overflow fallback).
#[test]
fn compact_decimal_boundary_and_rescale_edge_cases() {
    let tas = TestAllocatorState::new();
    let d18_0 = decimal(18, 0);
    let d76_0 = decimal(MAX_DIGITS, 0);
    let bit31 = 1i64 << 31;

    // 1. (-2^31)*(-2^31) = +2^62, then NEG -> -2^62, then ABS -> +2^62, feeding ADD_DECIMAL & MUL_DECIMAL.
    let xs = vec![-bit31, -bit31, -bit31, 0, i64::MIN, 1 << 20, -(1 << 20), 7];
    let ys = vec![-bit31, -bit31, bit31 - 1, 5, 10, 1 << 20, 1 << 19, -3];
    let zs = vec![-1i64, 0, -bit31, 0, 1, 100, -100, 1];
    let mk_prod = |w: &mut Writer| {
        let a = w.column(0, d18_0);
        let b = w.column(1, d18_0);
        w.call("MUL_DECIMAL", d76_0, &[a, b])
    };
    let mut w = Writer::default();
    let prod = mk_prod(&mut w);
    let p1 = mk_prod(&mut w);
    let neg_p = w.call("NEG_DECIMAL", d76_0, &[p1]);
    let p2 = mk_prod(&mut w);
    let np2 = w.call("NEG_DECIMAL", d76_0, &[p2]);
    let abs_neg = w.call("ABS_DECIMAL", d76_0, &[np2]);
    let p3 = mk_prod(&mut w);
    let np3 = w.call("NEG_DECIMAL", d76_0, &[p3]);
    let c3 = w.column(2, d18_0);
    let sum_neg = w.call("ADD_DECIMAL", d76_0, &[np3, c3]);
    let p4 = mk_prod(&mut w);
    let np4 = w.call("NEG_DECIMAL", d76_0, &[p4]);
    let an4 = w.call("ABS_DECIMAL", d76_0, &[np4]);
    let c4 = w.column(2, d18_0);
    let sum_abs = w.call("ADD_DECIMAL", d76_0, &[an4, c4]);
    let p5 = mk_prod(&mut w);
    let np5 = w.call("NEG_DECIMAL", d76_0, &[p5]);
    let c5 = w.column(2, d18_0);
    let prod_neg = w.call("MUL_DECIMAL", d76_0, &[np5, c5]);
    for r in [prod, neg_p, abs_neg, sum_neg, sum_abs, prod_neg] {
        w.root(r);
    }
    let descs = [fixed(d18_0, &xs), fixed(d18_0, &ys), fixed(d18_0, &zs)];
    for tier in tiers() {
        let mut st = state_on(&w, tier, &tas);
        // SAFETY: columns outlive evaluation.
        unsafe { st.evaluate(&descs, xs.len()) }.unwrap();
        let read_i256 = |root: usize, row: usize| -> Option<i128> {
            let out = st.outputs()[root];
            // SAFETY: root is non-compact DECIMAL256 (32 bytes per row).
            let words =
                unsafe { std::slice::from_raw_parts(out.data as *const [u64; 4], xs.len()) }[row];
            if words == [i64::MIN as u64, 0, 0, 0] {
                None
            } else {
                assert!(
                    (words[0] == 0 && words[1] == 0)
                        || (words[0] == u64::MAX && words[1] == u64::MAX),
                    "unexpected >128-bit result {words:?}"
                );
                Some(((words[2] as i128) << 64) | words[3] as u128 as i128)
            }
        };
        for r in 0..xs.len() {
            let (x, y, z) = (xs[r], ys[r], zs[r]);
            let exp_p = (x != i64::MIN && y != i64::MIN).then(|| x as i128 * y as i128);
            let exp_neg = exp_p.map(|v| -v);
            let exp_abs = exp_neg.map(i128::abs);
            let exp_sn = exp_neg.and_then(|v| (z != i64::MIN).then(|| v + z as i128));
            let exp_sa = exp_abs.and_then(|v| (z != i64::MIN).then(|| v + z as i128));
            let exp_pn = exp_neg.and_then(|v| (z != i64::MIN).then(|| v * z as i128));
            assert_eq!(read_i256(0, r), exp_p, "prod row {r}");
            assert_eq!(read_i256(1, r), exp_neg, "neg row {r}");
            assert_eq!(read_i256(2, r), exp_abs, "abs row {r}");
            assert_eq!(read_i256(3, r), exp_sn, "sum_neg row {r}");
            assert_eq!(read_i256(4, r), exp_sa, "sum_abs row {r}");
            assert_eq!(read_i256(5, r), exp_pn, "prod_neg row {r}");
        }
    }

    // 2. of_decimal rescale `by.down > 18` on compact vector: 0 succeeds, non-0 fails cleanly.
    let d18_10 = decimal(18, 10);
    let d76_20 = decimal(MAX_DIGITS, 20);
    let d38_1 = decimal(38, 1); // by.down = 19 > DIGITS_64 (18)
    let mut w_down = Writer::default();
    let a = w_down.column(0, d18_10);
    let b = w_down.column(1, d18_10);
    let prod = w_down.call("MUL_DECIMAL", d76_20, &[a, b]);
    let cast_down = w_down.call("CAST", d38_1, &[prod]);
    w_down.root(cast_down);
    let dx = vec![0i64, 5, i64::MIN, 0, -7];
    let dy = vec![123i64, 2, 10, 0, 3];
    for tier in tiers() {
        let mut st = state_on(&w_down, tier, &tas);
        // SAFETY: columns outlive evaluation.
        unsafe { st.evaluate(&[fixed(d18_10, &dx), fixed(d18_10, &dy)], dx.len()) }.unwrap();
        assert!(st.vector(prod).is_compact());
        let out = st.outputs()[0];
        let words = unsafe { std::slice::from_raw_parts(out.data as *const [u64; 2], dx.len()) };
        assert_eq!(words[0], [0, 0]);
        assert_eq!(words[2], [i64::MIN as u64, 0]);
        assert_eq!(words[3], [0, 0]);
        let failed: Vec<u32> = st.errors().iter().map(|e| e.row).collect();
        assert_eq!(failed, vec![1, 4]);
    }

    // 3. of_decimal upscale on compact vectors: `by.up = 23 > 18` routes to `rescale::<I256>`,
    //    while `by.up = 10 <= 18` with `!is_long` routes to `raise_wide` (cast.rs:334).
    let d18_1 = decimal(18, 1);
    let d76_2 = decimal(MAX_DIGITS, 2);
    let ux = vec![0i64, 1, -1, 123, -456, i64::MIN, 1 << 20, -(1 << 20)];
    let uy = vec![9i64, 7, 5, -2, 3, 1, 1 << 20, 1 << 19];
    for (target_scale, label) in [(25u32, "rescale::<I256>"), (12u32, "raise_wide")] {
        let target_ty = decimal(MAX_DIGITS, target_scale as usize);
        let mut w_up = Writer::default();
        let a = w_up.column(0, d18_1);
        let b = w_up.column(1, d18_1);
        let prod = w_up.call("MUL_DECIMAL", d76_2, &[a, b]);
        let cast_up = w_up.call("CAST", target_ty, &[prod]);
        w_up.root(cast_up);
        let scale_factor = 10i128.pow(target_scale - 2);
        for tier in tiers() {
            let mut st = state_on(&w_up, tier, &tas);
            // SAFETY: columns outlive evaluation.
            unsafe { st.evaluate(&[fixed(d18_1, &ux), fixed(d18_1, &uy)], ux.len()) }.unwrap();
            assert!(st.vector(prod).is_compact(), "{label}");
            let out = st.outputs()[0];
            let words =
                unsafe { std::slice::from_raw_parts(out.data as *const [u64; 4], ux.len()) };
            for r in 0..ux.len() {
                if ux[r] == i64::MIN || uy[r] == i64::MIN {
                    assert_eq!(words[r], [i64::MIN as u64, 0, 0, 0], "{label} row {r}");
                } else {
                    let want = (ux[r] as i128 * uy[r] as i128) * scale_factor;
                    let sign = if want < 0 { u64::MAX } else { 0 };
                    assert_eq!(
                        words[r],
                        [sign, sign, (want >> 64) as u64, want as u64],
                        "{label} row {r}"
                    );
                }
            }
        }
    }

    // 4. BETWEEN on compact vector (boundaries +/-2^62, NULLs, and overflow fallback).
    let mut w_btw = Writer::default();
    let a = w_btw.column(0, d18_0);
    let b = w_btw.column(1, d18_0);
    let prod = w_btw.call("MUL_DECIMAL", d76_0, &[a, b]);
    let lo = w_btw.constant(d18_0, &(-1000i64).to_le_bytes());
    let hi = w_btw.constant(d18_0, &(1000i64).to_le_bytes());
    let btw = w_btw.call("BETWEEN_DECIMAL", SqlType::BOOLEAN, &[prod, lo, hi]);
    w_btw.root(btw);
    let bx = vec![-1000i64, -1001, 0, 1000, 1001, i64::MIN, -bit31, bit31 - 1];
    let by = vec![1i64, 1, 5, 1, 1, 2, -bit31, 0];
    for tier in tiers() {
        let mut st = state_on(&w_btw, tier, &tas);
        let actual = evaluate::<u8>(&mut st, &[fixed(d18_0, &bx), fixed(d18_0, &by)], bx.len());
        assert!(st.vector(prod).is_compact());
        let expected: Vec<u8> = bx
            .iter()
            .zip(&by)
            .map(|(&x, &y)| {
                (x != i64::MIN
                    && y != i64::MIN
                    && (-1000..=1000).contains(&(x as i128 * y as i128))) as u8
            })
            .collect();
        assert_eq!(actual, [expected]);
        // Overflow batch falls back to wide and still matches BETWEEN.
        let ov_x = vec![1i64 << 35; 8];
        let ov_y = vec![1i64 << 35; 8];
        let ov_actual = evaluate::<u8>(&mut st, &[fixed(d18_0, &ov_x), fixed(d18_0, &ov_y)], 8);
        assert!(!st.vector(prod).is_compact());
        assert_eq!(ov_actual, [vec![0u8; 8]]);
    }
}

#[test]
fn forwarded_decimal_cast_keeps_outer_position_on_implicit_conversion() {
    let tas = TestAllocatorState::new();
    let d76_76 = decimal(76, 76);
    let d30_2 = decimal(30, 2);
    let d18_2 = decimal(18, 2);
    let d18_0 = decimal(18, 0);

    // 1. COALESCE(a_76_76, b_18_2::DECIMAL(30,2)): the explicit cast forwards to b_18_2 (pos 194),
    //    but COALESCE's implicit conversion to DECIMAL(76,76) must report the cast's position 200.
    let mut w = Writer { position: 100, ..Default::default() };
    let a = w.column(0, d76_76);
    w.position = 194;
    let b = w.column(1, d18_2);
    w.position = 200;
    let widened = w.call("CAST", d30_2, &[b]);
    w.position = 10;
    let coal = w.call("COALESCE", d76_76, &[a, widened]);
    w.root(coal);

    let a_null: [[u64; 4]; 2] = [[i64::MIN as u64, 0, 0, 0]; 2];
    let b_vals: [i64; 2] = [0, 1234]; // row 0 fits in DECIMAL(76,76), row 1 overflows (12.34)
    for tier in tiers() {
        let mut st = state_on(&w, tier, &tas);
        // SAFETY: input arrays outlive evaluation.
        unsafe { st.evaluate(&[fixed(d76_76, &a_null), fixed(d18_2, &b_vals)], 2) }.unwrap();
        assert_eq!(st.errors().len(), 1);
        assert_eq!(st.errors()[0].row, 1);
        assert_eq!(st.errors()[0].position, 200);
    }

    // 2. COALESCE(a_76_76, (b_18_2 / d_18_0)::DECIMAL(76,2)): inner division keeps its own error
    //    position 150 on divide-by-zero (row 0), while COALESCE's implicit conversion reports the
    //    outer cast position 200 on overflow (row 1).
    let d76_2 = decimal(76, 2);
    let mut w2 = Writer { position: 100, ..Default::default() };
    let a2 = w2.column(0, d76_76);
    w2.position = 140;
    let b2 = w2.column(1, d18_2);
    w2.position = 160;
    let d2 = w2.column(2, d18_0);
    w2.position = 150;
    let quot = w2.call("DIV_DECIMAL", d76_2, &[b2, d2]);
    w2.position = 200;
    let widened2 = w2.call("CAST", d76_2, &[quot]);
    w2.position = 10;
    let coal2 = w2.call("COALESCE", d76_76, &[a2, widened2]);
    w2.root(coal2);

    let b2_vals: [i64; 2] = [100, 1234];
    let d2_vals: [i64; 2] = [0, 1]; // row 0 divides by zero at 150, row 1 overflows implicit cast at 200
    for tier in tiers() {
        let mut st = state_on(&w2, tier, &tas);
        // SAFETY: input arrays outlive evaluation.
        unsafe {
            st.evaluate(
                &[
                    fixed(d76_76, &a_null),
                    fixed(d18_2, &b2_vals),
                    fixed(d18_0, &d2_vals),
                ],
                2,
            )
        }
        .unwrap();
        assert_eq!(st.errors().len(), 2);
        assert_eq!((st.errors()[0].row, st.errors()[0].position), (0, 150));
        assert_eq!((st.errors()[1].row, st.errors()[1].position), (1, 200));
    }
}

/// Gap #16: `Op::Forward` (e.g. `(a / b)::DECIMAL(30, 2)` forwarding a DECIMAL128 division) must
/// preserve BOTH the inner division-by-zero position AND the outer declared position when a
/// downstream consumer inserts an implicit conversion on the forwarded result.
#[test]
fn op_forward_preserves_inner_and_outer_error_positions() {
    use crate::kernel::expr::errors::ErrorKind;
    use crate::kernel::expr::tests::{state, values};

    let tas = TestAllocatorState::new();
    let d10_2 = decimal(10, 2);
    let d18_2 = decimal(18, 2);
    let d76_2 = decimal(MAX_DIGITS, 2);

    // Program: `COALESCE( (a / b)::DECIMAL(76, 2) [pos=29], 0.00m )` returning `DECIMAL(10, 2)`
    // where `a / b` has `pos=11`.
    // `DIV_DECIMAL(d18_2, d18_2) -> d76_2` (32B) is forwarded by `CAST -> d76_2` (`Op::Forward`,
    // `position=29`), then `COALESCE` inserts a `Mode::Implicit` conversion `d76_2 -> d10_2`
    // using `arg_positions` (`position=29`)!
    let mut w = Writer::default();
    let a = w.column(0, d18_2);
    let b = w.column(1, d18_2);
    w.position = 11;
    let div = w.instr(
        "DIV_DECIMAL",
        0,
        d76_2,
        &[a, b],
        &[d18_2.code() as i64, d18_2.code() as i64],
    );
    w.position = 29;
    let fwd = w.instr("CAST", 0, d76_2, &[div], &[d76_2.code() as i64]);
    let zero = w.constant(d10_2, &0i64.to_le_bytes());
    w.position = 45;
    let coal = w.instr(
        "COALESCE",
        0,
        d10_2,
        &[fwd, zero],
        &[d76_2.code() as i64, d10_2.code() as i64],
    );
    w.root(coal);

    // Row 0: 10.00 (1000) / 2.00 (200) = 5.00 -> fits DECIMAL(10, 2) as 500
    // Row 1: 10.00 (1000) / 0.00 (0) -> DecimalOperation (division by zero) at position 11
    // Row 2: 10^13.00 / 1.00 = 10^13.00 -> overflows DECIMAL(10, 2) implicit conversion at position 29!
    let a_vals: [i64; 3] = [1000, 1000, 1_000_000_000_000_000];
    let b_vals: [i64; 3] = [200, 0, 100];
    let mut st = state(&w, &tas);
    st.open().unwrap();
    // SAFETY: columns outlive evaluation.
    unsafe { st.evaluate(&[fixed(d18_2, &a_vals), fixed(d18_2, &b_vals)], 3) }.unwrap();
    let out = values::<i64>(&st.outputs()[0], 3);
    assert_eq!(out[0], 500);
    assert_eq!(st.errors().len(), 2, "errors: {:?}", st.errors());
    // Row 1: inner DIV_DECIMAL error at position 11
    assert_eq!(st.errors()[0].row, 1);
    assert_eq!(st.errors()[0].kind, ErrorKind::DecimalOperation as u16);
    assert_eq!(st.errors()[0].position, 11);
    // Row 2: outer implicit conversion on forwarded result at position 29
    assert_eq!(st.errors()[1].row, 2);
    assert_eq!(st.errors()[1].kind, ErrorKind::InconvertibleDecimal as u16);
    assert_eq!(st.errors()[1].position, 29);
}

/// Precision narrowing for rounding operations must not underflow when given a malformed
/// `DECIMAL` whose precision is smaller than its scale or whose source scale is smaller than
/// the target scale, falling back cleanly to the declared target type.
#[test]
fn rounding_precision_narrowing_handles_malformed_decimal_without_underflow() {
    use crate::kernel::expr::types::tag;
    let tas = TestAllocatorState::new();

    // Case 1: `digits < own - scale` (precision 2 < scale 5, target scale 0).
    let malformed = SqlType::decimal_in(tag::DECIMAL64, 2, 5);
    let target = SqlType::decimal_in(tag::DECIMAL64, 2, 0);
    let mut w = Writer::default();
    let col = w.column(0, malformed);
    let rounded = w.call("ROUND_DECIMAL", target, &[col]);
    w.root(rounded);
    let program = super::parse(&w, &tas).unwrap();
    assert_eq!(program.instr(rounded as usize).unwrap().ty, target);

    // Case 2: `own < scale` (source scale 1 < target scale 3).
    let narrower_scale = SqlType::decimal_in(tag::DECIMAL64, 6, 1);
    let wider_target = SqlType::decimal_in(tag::DECIMAL64, 6, 3);
    let mut w = Writer::default();
    let col = w.column(0, narrower_scale);
    let rounded = w.call("ROUND_DECIMAL", wider_target, &[col]);
    w.root(rounded);
    let program = super::parse(&w, &tas).unwrap();
    assert_eq!(program.instr(rounded as usize).unwrap().ty, wider_target);
}

/// Regression test for M7-C1: `compact_sum` must use true signed 64-bit overflow detection
/// (plus `sum == NULL`) so `layout::COMPACT` values spanning the full `(i64::MIN + 1)..=i64::MAX`
/// range (such as `8e18 + 8e18` or `-8e18 - 8e18` or `-2^62 + -2^62`) never silently corrupt.
#[test]
fn compact_sum_detects_full_i64_overflow_without_corruption() {
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::expr::types::nulls;

    let tas = TestAllocatorState::new();
    let e18: i64 = 8_000_000_000_000_000_000;
    let half_min: i64 = -(1i64 << 62);
    let pairs: [(i64, i64, i128, i128); 10] = [
        // 8e18 + 8e18 overflows i64 -> must spill to wide 16e18, NOT wrap negative
        (e18, e18, 16_000_000_000_000_000_000i128, 0i128),
        // -8e18 + -8e18 overflows i64 -> -16e18
        (-e18, -e18, -16_000_000_000_000_000_000i128, 0i128),
        // 8e18 - (-8e18) overflows i64 -> +16e18
        (e18, -e18, 0i128, 16_000_000_000_000_000_000i128),
        // -8e18 - 8e18 overflows i64 -> -16e18
        (-e18, e18, 0i128, -16_000_000_000_000_000_000i128),
        // (-2^62) + (-2^62) == i64::MIN (NULL sentinel!) -> must spill to wide -2^63, NOT NULL
        (half_min, half_min, -(1i128 << 63), 0i128),
        // (-2^62) - (2^62) == i64::MIN (NULL sentinel!) -> must spill to wide -2^63, NOT NULL
        (half_min, -half_min, 0i128, -(1i128 << 63)),
        // Exact i64::MAX stays valid; +1 overflows cleanly
        (i64::MAX, 0, i64::MAX as i128, i64::MAX as i128),
        (i64::MAX, 1, i64::MAX as i128 + 1, i64::MAX as i128 - 1),
        // Exact i64::MIN + 1 stays valid; -1 hits NULL sentinel and spills cleanly
        (
            i64::MIN + 1,
            0,
            (i64::MIN + 1) as i128,
            (i64::MIN + 1) as i128,
        ),
        (i64::MIN + 1, 1, (i64::MIN + 2) as i128, i64::MIN as i128),
    ];
    let mut a_col = Vec::with_capacity(pairs.len() + 2);
    let mut b_col = Vec::with_capacity(pairs.len() + 2);
    for &(a, b, _, _) in &pairs {
        a_col.push(a);
        b_col.push(b);
    }
    // NULL propagation rows
    a_col.push(nulls::LONG);
    b_col.push(e18);
    a_col.push(e18);
    b_col.push(nulls::LONG);

    let rows = a_col.len();
    for (in_ty, out_ty) in [
        (decimal(20, 0), decimal(21, 0)),
        (decimal(40, 0), decimal(41, 0)),
    ] {
        let compact_desc = |data: &[i64]| ColumnDesc {
            layout: layout::COMPACT,
            ty: in_ty.code(),
            data: data.as_ptr() as u64,
            data_size: std::mem::size_of_val(data) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let descs = [compact_desc(&a_col), compact_desc(&b_col)];

        for (op, is_sub) in [("ADD_DECIMAL", false), ("SUB_DECIMAL", true)] {
            let mut w = Writer::default();
            let a = w.column(0, in_ty);
            let b = w.column(1, in_ty);
            let sum = w.call(op, out_ty, &[a, b]);
            w.root(sum);
            for tier in tiers() {
                let mut st = state_on(&w, tier, &tas);
                st.open().unwrap();
                // SAFETY: columns outlive evaluation.
                unsafe { st.evaluate(&descs, rows) }.unwrap();
                assert!(st.errors().is_empty(), "{op} {in_ty} {tier:?}");
                let out = &st.outputs()[0];
                assert_eq!(out.layout, layout::FIXED, "{op} {in_ty} {tier:?}");
                for (row, &(_, _, exp_add, exp_sub)) in pairs.iter().enumerate() {
                    let expected = if is_sub { exp_sub } else { exp_add };
                    if out_ty.vector_width() == Some(16) {
                        let [hi, lo] = super::values::<[u64; 2]>(out, rows)[row];
                        let got = ((hi as i128) << 64) | (lo as u128 as i128);
                        assert_eq!(got, expected, "{op} d128 row {row} tier {tier:?}");
                    } else {
                        let [hh, hl, lh, ll] = super::values::<[u64; 4]>(out, rows)[row];
                        let sign_ext = if expected < 0 { u64::MAX } else { 0 };
                        assert_eq!(hh, sign_ext, "{op} d256 hh row {row} tier {tier:?}");
                        assert_eq!(hl, sign_ext, "{op} d256 hl row {row} tier {tier:?}");
                        let got = ((lh as i128) << 64) | (ll as u128 as i128);
                        assert_eq!(got, expected, "{op} d256 row {row} tier {tier:?}");
                    }
                }
                // Last 2 rows must be NULL
                let d128_null: [u64; 2] = [i64::MIN as u64, 0];
                let d256_null: [u64; 4] = [i64::MIN as u64, 0, 0, 0];
                for null_row in pairs.len()..rows {
                    if out_ty.vector_width() == Some(16) {
                        assert_eq!(super::values::<[u64; 2]>(out, rows)[null_row], d128_null);
                    } else {
                        assert_eq!(super::values::<[u64; 4]>(out, rows)[null_row], d256_null);
                    }
                }
            }
        }
    }
}

/// Tests compact decimal `CASE`, `CHOOSE`, and `COALESCE` (both blended and sparse paths):
/// stays compact (8-byte `layout::COMPACT`) when all active arms fit in 64 bits (including held
/// wide constants like `ELSE 0`), retries/widens cleanly on overflow and mixed compact+wide arms,
/// suppresses fallible arms on inactive rows, preserves non-NULL `-2^63` in wide form, and keeps
/// multi-piece roots in uniform `layout::FIXED`.
#[test]
fn compact_decimal_case_choose_coalesce_and_overflow_retry() {
    use crate::kernel::expr::state::Options;

    let tas = TestAllocatorState::new();
    let d64 = decimal(12, 2);
    let d256 = decimal(MAX_DIGITS, 4);

    let decode_wide = |out: &crate::kernel::expr::output::OutputDesc, row: usize| -> Option<i128> {
        if out.layout == layout::COMPACT {
            let held = out.rows as usize;
            let vals = unsafe { std::slice::from_raw_parts(out.data as *const i64, held) };
            let v = vals[row % held];
            if v == i64::MIN {
                None
            } else {
                Some(v as i128)
            }
        } else if out.data_size as usize == out.rows as usize * 16 {
            let [hi, lo] = super::values::<[u64; 2]>(out, out.rows as usize)[row];
            if hi == i64::MIN as u64 && lo == 0 {
                None
            } else {
                Some(((hi as i128) << 64) | (lo as u128 as i128))
            }
        } else {
            let [hh, hl, lh, ll] = super::values::<[u64; 4]>(out, out.rows as usize)[row];
            if hh == i64::MIN as u64 && hl == 0 && lh == 0 && ll == 0 {
                None
            } else {
                Some(((lh as i128) << 64) | (ll as u128 as i128))
            }
        }
    };

    // 1. Blended CASE WHEN cond THEN a * b ELSE 0 END (narrowed to DECIMAL128 internally,
    //    flags::COMPACT root):
    //    - Compact batch emits `layout::COMPACT`
    //    - Overflow on active OR inactive row emits `layout::FIXED` with exact values.
    {
        let mut w = Writer::default();
        let cond = w.column(0, SqlType::BOOLEAN);
        let a = w.column(1, d64);
        let b = w.column(2, d64);
        let prod = w.call("MUL_DECIMAL", d256, &[a, b]);
        let zero = w.constant(d256, &[0u8; 32]);
        let case = w.instr("CASE", flags::COMPACT, d256, &[cond, prod, zero], &[]);
        w.root(case);

        let rows = 37usize;
        let conds: Vec<u8> = (0..rows).map(|r| (r % 3 == 0) as u8).collect();
        let xs: Vec<i64> = (0..rows)
            .map(|r| match r {
                0 => 0,
                3 => i64::MIN, // NULL
                6 => -12345,
                _ => (r as i64) * 100 - 500,
            })
            .collect();
        let ys: Vec<i64> = (0..rows)
            .map(|r| {
                if r == 9 {
                    i64::MIN
                } else {
                    95 - (r as i64 % 11)
                }
            })
            .collect();

        for tier in tiers() {
            let mut st = state_on(&w, tier, &tas);
            st.open().unwrap();
            let descs = [
                fixed(SqlType::BOOLEAN, &conds),
                fixed(d64, &xs),
                fixed(d64, &ys),
            ];
            unsafe { st.evaluate(&descs, rows) }.unwrap();
            let out = &st.outputs()[0];
            assert_eq!(
                out.layout,
                layout::COMPACT,
                "must emit compact tier={tier:?}"
            );
            for r in 0..rows {
                let exp = if conds[r] == 1 {
                    if xs[r] == i64::MIN || ys[r] == i64::MIN {
                        None
                    } else {
                        Some(xs[r] as i128 * ys[r] as i128)
                    }
                } else {
                    Some(0)
                };
                assert_eq!(
                    decode_wide(out, r),
                    exp,
                    "compact case row {r} tier={tier:?}"
                );
            }

            // Overflow on an active row AND on an inactive row both produce exact wide results.
            for &ov_row in &[3usize, 1usize] {
                let mut xs_ov = xs.clone();
                let mut ys_ov = ys.clone();
                xs_ov[ov_row] = 999_999_999_999; // 12 digits
                ys_ov[ov_row] = 999_999_999_999; // product = ~10^24 > i64::MAX
                let descs_ov = [
                    fixed(SqlType::BOOLEAN, &conds),
                    fixed(d64, &xs_ov),
                    fixed(d64, &ys_ov),
                ];
                unsafe { st.evaluate(&descs_ov, rows) }.unwrap();
                let out = &st.outputs()[0];
                assert_eq!(
                    out.layout,
                    layout::FIXED,
                    "overflow row {ov_row} must fall back to wide"
                );
                for r in 0..rows {
                    let exp = if conds[r] == 1 {
                        if xs_ov[r] == i64::MIN || ys_ov[r] == i64::MIN {
                            None
                        } else {
                            Some(xs_ov[r] as i128 * ys_ov[r] as i128)
                        }
                    } else {
                        Some(0)
                    };
                    assert_eq!(decode_wide(out, r), exp, "ov_row={ov_row} row={r}");
                }
            }
        }
    }

    // 2. Non-NULL `-2^63` (`i64::MIN` as a wide decimal constant) MUST NOT compact to NULL!
    {
        let neg_2_63_words: [u64; 4] = [u64::MAX, u64::MAX, u64::MAX, i64::MIN as u64]; // -2^63 in big-endian 2's complement
        let mut neg_bytes = [0u8; 32];
        for (i, w) in neg_2_63_words.iter().enumerate() {
            neg_bytes[i * 8..(i + 1) * 8].copy_from_slice(&w.to_ne_bytes());
        }

        let mut w = Writer::default();
        let cond = w.column(0, SqlType::BOOLEAN);
        let a = w.column(1, d64);
        let b = w.column(2, d64);
        let prod = w.call("MUL_DECIMAL", d256, &[a, b]);
        let else_c = w.constant(d256, &neg_bytes);
        let case = w.instr("CASE", flags::COMPACT, d256, &[cond, prod, else_c], &[]);
        w.root(case);

        let conds = [1u8, 0, 1, 0];
        let xs = [10i64, 20, i64::MIN, 40];
        let ys = [5i64, 6, 7, 8];
        let mut st = state_on(&w, Tier::detect(), &tas);
        st.open().unwrap();
        let descs = [
            fixed(SqlType::BOOLEAN, &conds),
            fixed(d64, &xs),
            fixed(d64, &ys),
        ];
        unsafe { st.evaluate(&descs, 4) }.unwrap();
        let out = &st.outputs()[0];
        assert_eq!(
            out.layout,
            layout::FIXED,
            "-2^63 sentinel collision must stay wide"
        );
        assert_eq!(decode_wide(out, 0), Some(50));
        assert_eq!(decode_wide(out, 1), Some(i64::MIN as i128));
        assert_eq!(decode_wide(out, 2), None);
        assert_eq!(decode_wide(out, 3), Some(i64::MIN as i128));
    }

    // 3. Mixed compact + wide branches in 2-arm CASE + nested CASE + piecewise multi-piece eval.
    {
        let mut w = Writer::default();
        let c1 = w.column(0, SqlType::BOOLEAN);
        let c2 = w.column(1, SqlType::BOOLEAN);
        let a = w.column(2, d64);
        let b = w.column(3, d64);
        let a2 = w.column(2, d64);
        let d = w.column(4, d64);
        let p1 = w.call("MUL_DECIMAL", d256, &[a, b]);
        let p2 = w.call("MUL_DECIMAL", d256, &[a2, d]);
        let zero = w.constant(d256, &[0u8; 32]);
        let inner = w.instr("CASE", 0, d256, &[c2, p2, zero], &[]);
        let outer = w.instr("CASE", flags::COMPACT, d256, &[c1, p1, inner], &[]);
        w.root(outer);

        let rows = 25usize;
        let cond1: Vec<u8> = (0..rows).map(|r| (r % 3 == 0) as u8).collect();
        let cond2: Vec<u8> = (0..rows).map(|r| (r % 3 == 1) as u8).collect();
        let xs: Vec<i64> = (0..rows).map(|r| (r as i64 + 1) * 100).collect();
        let ys: Vec<i64> = (0..rows).map(|r| (r as i64) * 3 - 20).collect();
        let zs: Vec<i64> = (0..rows).map(|r| (r as i64) * 7 + 5).collect();

        let mut st = state_on(&w, Tier::detect(), &tas);
        st.open().unwrap();
        let descs = [
            fixed(SqlType::BOOLEAN, &cond1),
            fixed(SqlType::BOOLEAN, &cond2),
            fixed(d64, &xs),
            fixed(d64, &ys),
            fixed(d64, &zs),
        ];
        // Compact nested CASE
        unsafe { st.evaluate(&descs, rows) }.unwrap();
        assert_eq!(st.outputs()[0].layout, layout::COMPACT);
        for r in 0..rows {
            let exp = if cond1[r] == 1 {
                Some(xs[r] as i128 * ys[r] as i128)
            } else if cond2[r] == 1 {
                Some(xs[r] as i128 * zs[r] as i128)
            } else {
                Some(0)
            };
            assert_eq!(
                decode_wide(&st.outputs()[0], r),
                exp,
                "nested compact row {r}"
            );
        }

        // Now overflow ONLY arm 2 (p2 wide, p1 still compact!) -> mixed branch widening
        let mut xs_mix = xs.clone();
        let mut zs_mix = zs.clone();
        xs_mix[1] = 999_999_999_999;
        zs_mix[1] = 999_999_999_999;
        let descs_mix = [
            fixed(SqlType::BOOLEAN, &cond1),
            fixed(SqlType::BOOLEAN, &cond2),
            fixed(d64, &xs_mix),
            fixed(d64, &ys),
            fixed(d64, &zs_mix),
        ];
        unsafe { st.evaluate(&descs_mix, rows) }.unwrap();
        assert_eq!(st.outputs()[0].layout, layout::FIXED);
        for r in 0..rows {
            let exp = if cond1[r] == 1 {
                Some(xs_mix[r] as i128 * ys[r] as i128)
            } else if cond2[r] == 1 {
                Some(xs_mix[r] as i128 * zs_mix[r] as i128)
            } else {
                Some(0)
            };
            assert_eq!(decode_wide(&st.outputs()[0], r), exp, "mixed row {r}");
        }

        // H2 regression: after an overflow batch sets wide_batches = 15, running 15 compact
        // batches stays wide without re-poisoning the counter, and batch 16 recovers COMPACT!
        for backoff_batch in 0..15 {
            unsafe { st.evaluate(&descs, rows) }.unwrap();
            assert_eq!(
                st.outputs()[0].layout,
                layout::FIXED,
                "backoff batch {backoff_batch} should stay wide"
            );
            for r in 0..rows {
                let exp = if cond1[r] == 1 {
                    Some(xs[r] as i128 * ys[r] as i128)
                } else if cond2[r] == 1 {
                    Some(xs[r] as i128 * zs[r] as i128)
                } else {
                    Some(0)
                };
                assert_eq!(decode_wide(&st.outputs()[0], r), exp);
            }
        }
        unsafe { st.evaluate(&descs, rows) }.unwrap();
        assert_eq!(
            st.outputs()[0].layout,
            layout::COMPACT,
            "16th compact batch after overflow must recover layout::COMPACT"
        );
        let recovered =
            unsafe { std::slice::from_raw_parts(st.outputs()[0].data as *const i64, rows) };
        for r in 0..rows {
            let exp = if cond1[r] == 1 {
                xs[r] * ys[r]
            } else if cond2[r] == 1 {
                xs[r] * zs[r]
            } else {
                0
            };
            assert_eq!(recovered[r], exp, "recovered row {r}");
        }

        // Piecewise evaluation on a fresh state (no overflow backoff) with small `share`: root
        // emits uniform `layout::FIXED`, and the VERY NEXT whole-piece batch returns immediately
        // to `layout::COMPACT` (multi-piece must NOT poison `wide_batches`).
        let mut st_mp = state_on(&w, Tier::detect(), &tas);
        st_mp.open().unwrap();
        let big_n = 2048usize;
        let big_c1: Vec<u8> = (0..big_n).map(|r| (r % 3 == 0) as u8).collect();
        let big_c2: Vec<u8> = (0..big_n).map(|r| (r % 3 == 1) as u8).collect();
        let big_x: Vec<i64> = (0..big_n).map(|r| (r as i64 + 1) * 100).collect();
        let big_y: Vec<i64> = (0..big_n).map(|r| (r as i64) * 3 - 20).collect();
        let big_z: Vec<i64> = (0..big_n).map(|r| (r as i64) * 7 + 5).collect();
        let big_descs = [
            fixed(SqlType::BOOLEAN, &big_c1),
            fixed(SqlType::BOOLEAN, &big_c2),
            fixed(d64, &big_x),
            fixed(d64, &big_y),
            fixed(d64, &big_z),
        ];
        let mut opts = Options { share: 256, ..Options::default() };
        loop {
            opts.first = unsafe { st_mp.evaluate_own(&big_descs, big_n, opts) }.unwrap();
            if opts.first >= big_n {
                break;
            }
        }
        assert_eq!(
            st_mp.outputs()[0].layout,
            layout::FIXED,
            "multi-piece root must emit uniform layout::FIXED"
        );
        for r in 0..big_n {
            let exp = if big_c1[r] == 1 {
                Some(big_x[r] as i128 * big_y[r] as i128)
            } else if big_c2[r] == 1 {
                Some(big_x[r] as i128 * big_z[r] as i128)
            } else {
                Some(0)
            };
            assert_eq!(
                decode_wide(&st_mp.outputs()[0], r),
                exp,
                "piecewise row {r}"
            );
        }
        // Very next whole-piece batch immediately re-enables compact root output.
        unsafe { st_mp.evaluate(&descs, rows) }.unwrap();
        assert_eq!(st_mp.outputs()[0].layout, layout::COMPACT);

        // Multi-call (`calls > 1`) piecewise evaluation driven by regex effort budget, verifying
        // `calls > 1`, uniform `layout::FIXED` across calls, and immediate recovery to
        // `layout::COMPACT` on the next whole-piece batch.
        {
            let mut we = Writer::default();
            let txt_col = we.column(0, SqlType::VARCHAR);
            let ax = we.column(1, d64);
            let ay = we.column(2, d64);
            let pat = we.constant(SqlType::STRING, &super::layouts::utf16(".*b(?!c)"));
            let imms = [
                SqlType::VARCHAR.code() as i64,
                SqlType::STRING.code() as i64,
                1,
            ];
            let cond_m = we.instr("MATCH", 0, SqlType::BOOLEAN, &[txt_col, pat], &imms);
            let prod = we.instr("MUL_DECIMAL", flags::COMPACT, d256, &[ax, ay], &[]);
            let z0 = we.constant(d256, &[0u8; 32]);
            let case = we.instr("CASE", flags::COMPACT, d256, &[cond_m, prod, z0], &[]);
            we.root(case);

            let mn = 90usize;
            let raw_texts: Vec<Option<Vec<u8>>> = (0..mn)
                .map(|r| {
                    if r % 9 == 1 {
                        Some(b"aab".to_vec())
                    } else {
                        Some(vec![b'a'; r + 8])
                    }
                })
                .collect();
            let txt_vec = super::layouts::Column::varchar(&raw_texts);
            let mx: Vec<i64> = (0..mn).map(|r| (r as i64 + 1) * 10).collect();
            let my: Vec<i64> = (0..mn).map(|r| (r as i64 + 2) * 3).collect();
            let mdescs = [txt_vec.desc(), fixed(d64, &mx), fixed(d64, &my)];
            let mut st_mc = state_on(&we, Tier::detect(), &tas);
            st_mc.open().unwrap();
            let mut mopts = Options::default();
            let mut calls = 0usize;
            loop {
                mopts.first = unsafe { st_mc.evaluate_own(&mdescs, mn, mopts) }.unwrap();
                calls += 1;
                if mopts.first >= mn {
                    break;
                }
            }
            assert!(
                calls > 1,
                "expected multi-call piecewise execution, got {calls}"
            );
            assert_eq!(st_mc.outputs()[0].layout, layout::FIXED);
            for r in 0..mn {
                let exp = if r % 9 == 1 {
                    Some(mx[r] as i128 * my[r] as i128)
                } else {
                    Some(0)
                };
                assert_eq!(
                    decode_wide(&st_mc.outputs()[0], r),
                    exp,
                    "multi-call row {r}"
                );
            }
            // Next whole-piece batch (1 row, so `piece.is_whole()` holds even under elevated regex
            // effort estimate) must immediately recover COMPACT (no wide_batches poison).
            let short_texts = vec![Some(b"aab".to_vec())];
            let short_col = super::layouts::Column::varchar(&short_texts);
            let sx = [10i64];
            let sy = [3i64];
            let sdescs = [short_col.desc(), fixed(d64, &sx), fixed(d64, &sy)];
            unsafe { st_mc.evaluate(&sdescs, 1) }.unwrap();
            assert_eq!(
                st_mc.outputs()[0].layout,
                layout::COMPACT,
                "first whole-piece batch after multi-call must immediately recover COMPACT"
            );
            let got =
                unsafe { std::slice::from_raw_parts(st_mc.outputs()[0].data as *const i64, 1) };
            assert_eq!(got, &[30]);
        }
    }

    // 4. Sparse CASE with fallible branch (division by zero on inactive rows) + compact COALESCE
    //    on DECIMAL256: tests both wide DIV_DECIMAL and compact MUL_DECIMAL(a, CAST(DIV_INT(...)))
    //    with explicit `layout::COMPACT` and H2 sparse recovery after overflow.
    {
        // 4a. Fallible wide DIV_DECIMAL on inactive rows must not fail.
        let mut w = Writer::default();
        let cond = w.column(0, SqlType::BOOLEAN);
        let a = w.column(1, d64);
        let b = w.column(2, d64);
        let div = w.call("DIV_DECIMAL", d256, &[a, b]);
        let zero = w.constant(d256, &[0u8; 32]);
        let zero2 = w.constant(d256, &[0u8; 32]);
        let case = w.instr("CASE", flags::COMPACT, d256, &[cond, div, zero], &[]);
        let coal = w.instr("COALESCE", flags::COMPACT, d256, &[case, zero2], &[]);
        w.root(coal);

        let conds = [1u8, 0, 1, 0];
        let xs = [1000i64, 2000, i64::MIN, 4000];
        let ys = [10i64, 0, 5, 0]; // 0 on inactive rows 1 and 3 MUST NOT fail!
        let mut st = state_on(&w, Tier::detect(), &tas);
        st.open().unwrap();
        let descs = [
            fixed(SqlType::BOOLEAN, &conds),
            fixed(d64, &xs),
            fixed(d64, &ys),
        ];
        unsafe { st.evaluate(&descs, 4) }.unwrap();
        assert!(
            st.errors().is_empty(),
            "inactive fallible arm must not fail: {:?}",
            st.errors()
        );
        let out = &st.outputs()[0];
        assert_eq!(out.rows, 4);
        let expected = [1_000_000i64, 0, 0, 0]; // 10.00 / 0.10 = 100.0000 -> 1_000_000 at scale 4
        for (r, &exp) in expected.iter().enumerate() {
            assert_eq!(decode_wide(out, r), Some(exp as i128), "div row {r}");
        }

        // 4b. Sparse CASE + COALESCE (via eval::merge & eval::coalesce) with a fallible
        //     CAST(VARCHAR -> DECIMAL64) feeding compact MUL_DECIMAL: inactive bad-text rows MUST
        //     NOT fail, explicit layout::COMPACT, overflow widening to layout::FIXED, and H2
        //     recovery on batch 16!
        let mut ws = Writer::default();
        let sc = ws.column(0, SqlType::BOOLEAN);
        let sa = ws.column(1, d64);
        let stxt = ws.column(2, SqlType::VARCHAR);
        let q_dec = ws.call("CAST", d64, &[stxt]);
        let prod = ws.instr("MUL_DECIMAL", flags::COMPACT, d256, &[sa, q_dec], &[]);
        let sz0 = ws.constant(d256, &[0u8; 32]);
        let sz1 = ws.constant(d256, &[0u8; 32]);
        let scase = ws.instr("CASE", flags::COMPACT, d256, &[sc, prod, sz0], &[]);
        // Second sparse COALESCE with fallible CAST(VARCHAR -> DECIMAL64) feeding compact
        // MUL_DECIMAL: rows where `scase` is non-null MUST NOT evaluate `stxt2` ("bad_dec").
        let stxt2 = ws.column(2, SqlType::VARCHAR);
        let q_dec2 = ws.call("CAST", d64, &[stxt2]);
        let one_d64 = ws.constant(d64, &100i64.to_le_bytes());
        let prod2 = ws.instr("MUL_DECIMAL", flags::COMPACT, d256, &[q_dec2, one_d64], &[]);
        let scoal = ws.instr("COALESCE", flags::COMPACT, d256, &[scase, prod2, sz1], &[]);
        ws.root(scoal);

        let scond = [1u8, 0, 1, 0];
        let sxs = [1000i64, 2000, i64::MIN, 4000];
        let stxts_raw = vec![
            Some(b"10.00".to_vec()),
            Some(b"bad_dec".to_vec()), // inactive in both CASE and COALESCE -> MUST NOT fail!
            Some(b"10.00".to_vec()),
            Some(b"bad_dec".to_vec()), // inactive in both CASE and COALESCE -> MUST NOT fail!
        ];
        let stxt_col = super::layouts::Column::varchar(&stxts_raw);
        let sdescs = [
            fixed(SqlType::BOOLEAN, &scond),
            fixed(d64, &sxs),
            stxt_col.desc(),
        ];
        let mut sts = state_on(&ws, Tier::detect(), &tas);
        sts.open().unwrap();
        unsafe { sts.evaluate(&sdescs, 4) }.unwrap();
        assert!(
            sts.errors().is_empty(),
            "sparse compact CASE+COALESCE inactive fallible arm must not fail: {:?}",
            sts.errors()
        );
        assert_eq!(
            sts.outputs()[0].layout,
            layout::COMPACT,
            "sparse CASE + COALESCE on compact DECIMAL256 must emit layout::COMPACT"
        );
        let svals = unsafe { std::slice::from_raw_parts(sts.outputs()[0].data as *const i64, 4) };
        // Row 0: 10.00 * 10.00 = 100.0000 (1_000_000); Row 1: else 0; Row 2: NULL -> 10.00 * 1.00 = 10.0000 (100_000); Row 3: else 0
        assert_eq!(svals, &[1_000_000, 0, 100_000, 0]);

        // Overflow active MUL_DECIMAL -> widens to layout::FIXED, stays wide for 15 batches,
        // and recovers layout::COMPACT on batch 16!
        let sxs_ovf = [90_000_000_000_000_000i64, 2000, i64::MIN, 4000];
        let stxts_ovf_raw = vec![
            Some(b"50000.00".to_vec()),
            Some(b"bad_dec".to_vec()),
            Some(b"10.00".to_vec()),
            Some(b"bad_dec".to_vec()),
        ];
        let stxt_ovf_col = super::layouts::Column::varchar(&stxts_ovf_raw);
        let sdescs_ovf = [
            fixed(SqlType::BOOLEAN, &scond),
            fixed(d64, &sxs_ovf),
            stxt_ovf_col.desc(),
        ];
        unsafe { sts.evaluate(&sdescs_ovf, 4) }.unwrap();
        assert!(sts.errors().is_empty());
        assert_eq!(sts.outputs()[0].layout, layout::FIXED);
        assert_eq!(
            decode_wide(&sts.outputs()[0], 0),
            Some(90_000_000_000_000_000i128 * 5_000_000i128)
        );
        for backoff_batch in 0..15 {
            unsafe { sts.evaluate(&sdescs, 4) }.unwrap();
            assert_eq!(
                sts.outputs()[0].layout,
                layout::FIXED,
                "sparse backoff batch {backoff_batch} should stay wide"
            );
        }
        unsafe { sts.evaluate(&sdescs, 4) }.unwrap();
        assert_eq!(
            sts.outputs()[0].layout,
            layout::COMPACT,
            "16th compact batch after sparse overflow must recover layout::COMPACT"
        );
        let recovered =
            unsafe { std::slice::from_raw_parts(sts.outputs()[0].data as *const i64, 4) };
        assert_eq!(recovered, &[1_000_000, 0, 100_000, 0]);
    }

    // 5. Compact CHOOSE on DECIMAL256: explicit `layout::COMPACT`, overflow retry, and H2 recovery.
    {
        let mut w = Writer::default();
        let key = w.column(0, SqlType::INT);
        let a0 = w.column(1, d64);
        let b0 = w.column(2, d64);
        let a1 = w.column(1, d64);
        let k2 = w.constant(d64, &200i64.to_le_bytes()); // 2.00
        let p0 = w.instr("MUL_DECIMAL", flags::COMPACT, d256, &[a0, b0], &[]);
        let p1 = w.instr("MUL_DECIMAL", flags::COMPACT, d256, &[a1, k2], &[]);
        let zero = w.constant(d256, &[0u8; 32]);
        let choose = w.instr("CHOOSE", flags::COMPACT, d256, &[key, p0, p1, zero], &[1]);
        w.root(choose);

        let keys = [0i32, 1, 2, -1, i32::MIN, 0, 1, 0];
        let xs = [100i64, 200, 300, 400, 500, i64::MIN, 700, -50];
        let ys = [25i64, 50, 75, 100, 125, 10, 30, 40];
        let descs = [fixed(SqlType::INT, &keys), fixed(d64, &xs), fixed(d64, &ys)];
        let mut st = state_on(&w, Tier::detect(), &tas);
        st.open().unwrap();
        unsafe { st.evaluate(&descs, keys.len()) }.unwrap();
        assert_eq!(
            st.outputs()[0].layout,
            layout::COMPACT,
            "CHOOSE on compact DECIMAL256 must emit layout::COMPACT"
        );
        let got =
            unsafe { std::slice::from_raw_parts(st.outputs()[0].data as *const i64, keys.len()) };
        assert_eq!(got, &[2500, 40_000, 0, 0, 0, i64::MIN, 140_000, -2000]);

        // Overflow arm 0 -> widens cleanly to layout::FIXED, then recovers on batch 16.
        let mut xs_ovf = xs;
        let mut ys_ovf = ys;
        xs_ovf[0] = 999_999_999_999;
        ys_ovf[0] = 999_999_999_999;
        let descs_ovf = [
            fixed(SqlType::INT, &keys),
            fixed(d64, &xs_ovf),
            fixed(d64, &ys_ovf),
        ];
        unsafe { st.evaluate(&descs_ovf, keys.len()) }.unwrap();
        assert_eq!(st.outputs()[0].layout, layout::FIXED);
        assert_eq!(
            decode_wide(&st.outputs()[0], 0),
            Some(999_999_999_999i128 * 999_999_999_999i128)
        );
        for _ in 0..15 {
            unsafe { st.evaluate(&descs, keys.len()) }.unwrap();
            assert_eq!(st.outputs()[0].layout, layout::FIXED);
        }
        unsafe { st.evaluate(&descs, keys.len()) }.unwrap();
        assert_eq!(st.outputs()[0].layout, layout::COMPACT);
    }
}
