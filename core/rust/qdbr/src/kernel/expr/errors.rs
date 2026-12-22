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

//! The cells of a batch that failed, and why.
//!
//! A kernel that fails on a row records a [`CellError`] and leaves the row's
//! value as anything; the evaluator then writes the type's NULL into the
//! root's output at that row. Java reads the records after the evaluation
//! and builds, for each, the exception its own kernel throws for that row,
//! from the record's kind and arguments, so the messages match.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use std::alloc::AllocError;
use std::collections::TryReserveError;

/// Why a cell failed, and how Java builds its exception from a
/// [`CellError`]'s arguments.
///
/// Java reads the numbers, `NativeExpressions.ERROR_*`. Each family
/// numbers its kinds in a block of its own, so that families developed side by
/// side never collide: below 16 the framework and the decimals, from 16 time,
/// from 32 text, from 48 the wide types, from 64 arrays, from 80 patterns, from
/// 96 symbols, and from 112 the values of an execution.
#[repr(u16)]
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum ErrorKind {
    /// The cell reads a cell of an input column that holds an error: `a` is
    /// the input column, `b` the physical row. Java rethrows that cell's
    /// own exception.
    Input = 1,
    /// `ImplicitCastException.inconvertibleValue(char a, int b, int c)`: a
    /// CHAR that is no digit, or no BOOLEAN letter.
    InconvertibleChar = 2,
    /// `ImplicitCastException.inconvertibleValue(long a, int b, int c)`: a
    /// DATE or a timestamp out of the range of a nanosecond timestamp, or an
    /// integer with more digits than its decimal.
    InconvertibleLong = 3,
    /// `ImplicitCastException.inconvertibleValue(double a, int b, int c)`: `a`
    /// holds the bits of a DOUBLE beyond the range of its decimal.
    InconvertibleDouble = 4,
    /// `ImplicitCastException.inconvertibleValue(CharSequence, int b, int c)`
    /// of the text of the FLOAT whose bits `a` holds, which is beyond the
    /// range of its decimal.
    InconvertibleFloat = 5,
    /// `ImplicitCastException.inconvertibleValue(Sinkable, int, int)`: a
    /// decimal, whose words `a` to `d` hold, the most significant first, out
    /// of the range of its target. The low half of `e` is the source type,
    /// the high half the target.
    InconvertibleDecimal = 6,
    /// A decimal operation whose `NumericException` Java wraps with the name
    /// of the operation: `a` is the character that names it, or 0 where Java
    /// throws the exception as it is, `b` the message, one of
    /// `NativeExpressions.DECIMAL_*`, and `c` the number in the message.
    DecimalOperation = 7,
    /// A rounded decimal with more digits than its type, `a`.
    DecimalRounding = 8,
    /// The stride of a DATEADD is NULL; `a` is its position.
    NullStride = 16,
    /// A time zone is NULL: `a` is its position, `b` the message, one of
    /// `NativeExpressions.ZONE_*`.
    NullZone = 17,
    /// The text `a`, `b`, `c`, as [`ErrorKind::InconvertibleText`] has it,
    /// names no time zone; `e` is its position.
    InvalidZone = 18,
    /// The text `a`, `b`, `c`, at the position `e`, is no offset from UTC.
    InvalidOffset = 19,
    /// The unit of a DATEADD, the character `a` at position `b`, is none.
    InvalidPeriod = 20,
    /// An interval ends before it starts; `a` is its position.
    IntervalBoundaries = 21,
    /// The length of a SUBSTRING is negative.
    NegativeSubstringLength = 32,
    /// `ImplicitCastException.inconvertibleValue(text, int, int)`: a text that
    /// spells no value of its target. `a` is its address, valid until the next
    /// evaluation, `b` its length in units and `c` the type that tells its
    /// encoding, VARCHAR or STRING. The low half of `d` is the type of the
    /// operand, the high half the target, and `e` the position of the text.
    InconvertibleText = 33,
    /// The result of the function `a`, one of `NativeExpressions.LIMITED_*`,
    /// takes `c` units, more than its limit `b`.
    TextLimit = 34,
    /// A BAR of `c` characters, more than its limit `b`, at the position `a`
    /// of the query.
    BarLimit = 35,
    /// The field of a SPLIT_PART is 0, at the position `a` of the query.
    ZeroField = 36,
    /// A text that is no IPv4 address: `a` is the address of the text, `b` its
    /// length in units and `c` its type, VARCHAR or STRING. As every text of a
    /// record, it lasts until the state evaluates or opens again.
    InvalidIpv4 = 48,
    /// The text `a`, `b`, `c` is no IPv4 network, at the position `d`.
    InvalidNetwork = 49,
    /// The DOUBLE of the bits `a` is no latitude, or with `b` no longitude; `c`
    /// is the position of the argument.
    InvalidCoordinate = 50,
    /// The geohash `a` of type `b`, a value of the execution, is no prefix of
    /// the geohashes a WITHIN tests: it is NULL or more precise; `c` is the
    /// position of the geohash argument.
    InvalidGeohashPrefix = 51,
    /// An array has more elements than the server allows: `a` is the position
    /// of the error, `b` the address of the array's lengths, INTs, `c` their
    /// number and `d` the limit. An address in a record is that of memory of
    /// the evaluation, which Java reads before the next one starts.
    ArrayTooLarge = 64,
    /// Two arrays have shapes no broadcast makes equal: `a` is the position,
    /// `b` and `c` the address and the number of the lengths of the left
    /// array, `d` and `e` those of the right one.
    ArrayShapesIncompatible = 65,
    /// The arrays of a dot product differ in shape: the arguments are those of
    /// [`ErrorKind::ArrayShapesIncompatible`].
    ArrayShapesDiffer = 66,
    /// The index of dimension `b`, at position `a`, is 0.
    ArrayIndexZero = 67,
    /// The index `c` of subscript `b`, at position `a`, is no INT.
    ArrayIndexOverflow = 68,
    /// A bound of the slice of dimension `b`, at position `a`, is 0: the lower
    /// one when `c` is 0, else the upper one.
    ArraySliceBoundZero = 69,
    /// The dimension `b`, at position `a`, is none of the `c` of an array, or
    /// of an unknown number when `c` is not positive.
    ArrayDimension = 70,
    /// The size `b`, at position `a`, of the arrays to build is negative, or
    /// past the longest dimension.
    ArrayBuildSize = 71,
    /// An operand of a matrix product, at position `a`, has more than two
    /// dimensions: the left one when `b` is 0, else the right one.
    ArrayNotMatrix = 72,
    /// The rows of the left matrix have `b` elements, the columns of the right
    /// one `c`; `a` is the position.
    ArrayMatrixLengths = 73,
    /// The sub-array at position `a` differs in shape from the first one.
    ArraySubShape = 74,
    /// The arrays at position `a` differ in the number of dimensions from one
    /// another, or from their operation.
    ArrayDimensionsDiffer = 75,
    /// The array at position `a` is not one-dimensional; `b` picks the words
    /// of the operation.
    ArrayNotOneDimensional = 76,
    /// The sizes, at position `a`, and the prices of an order book differ in
    /// number.
    ArrayPriceCount = 77,
    /// An array of type `b` casts to the type `c` of fewer dimensions; `a` is
    /// the position.
    ArrayCast = 78,
    /// The `ArithmeticException` of a division by 0 of integers: a random
    /// number from a range whose size wraps to 0.
    DivisionByZero = 112,
    /// A row the host threw on: `a` is what the host set as the error of its
    /// [`HostCall`](crate::kernel::expr::host::HostCall).
    Host = 113,
    /// The limit of a correlated lateral sub-query is negative: `a`.
    NegativeLimit = 114,
    /// A random array has more elements than the server allows: `a` is the
    /// position of the call, `b` the address of the array's lengths, INTs that
    /// stay until the next evaluation, `c` their number and `d` the limit.
    RandomArraySize = 115,
    /// `SqlException.parserErr(int, CharSequence, CharSequence)`: the pattern
    /// of a LIKE ends with the escape character, at index `a`. The pattern is
    /// the `c` UTF-16 units at address `b`, which stay until the state opens
    /// again or evaluates.
    LikeEscape = 80,
    /// The `PatternSyntaxException` of a regular expression: `a` is its
    /// position in the query, `b` the index of the error, and `c` the address
    /// of UTF-16 units, the `d` of the description and the `e` of the pattern,
    /// which stay until the state opens again or evaluates.
    RegexSyntax = 81,
    /// `SqlException`: REGEXP_REPLACE takes the group `b`, which the pattern
    /// lacks; `a` is the position of the replacement in the query.
    RegexGroup = 82,
    /// A regular expression took more than its steps, `a` for a batch.
    RegexSteps = 83,
    /// The result of REGEXP_REPLACE is longer than `a` units before a match.
    ReplaceLength = 84,
    /// `Matcher.appendReplacement` rejects the replacement of a REGEXP_REPLACE
    /// at the position `a`, with a message of `c` UTF-16 units at address `b`,
    /// which stay as long as the state.
    ReplaceFailed = 85,
    /// `SqlException`: BASE64 encodes less than a byte; `a` is the position of
    /// the limit in the query.
    Base64Limit = 86,
    /// FROM_BASE64 of a text with the UTF-16 unit `a`, which is no digit.
    Base64Character = 87,
    /// FROM_BASE64 of a text with a digit too few or too many: the `b` UTF-16
    /// units at address `a`, which stay until the state evaluates again.
    Base64Length = 88,
}

/// One failed cell, as Java reads it.
#[repr(C)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct CellError {
    /// The row of the batch.
    pub row: u32,
    /// The root whose output the cell belongs to.
    pub root: u16,
    /// The [`ErrorKind`].
    pub kind: u16,
    /// Where the query has the expression that failed.
    pub position: i64,
    pub a: i64,
    pub b: i64,
    pub c: i64,
    pub d: i64,
    pub e: i64,
}

/// Why a kernel has no value for a row: the kind of the row's record and the
/// arguments `a` to `e` of the kind.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct RowError {
    pub kind: ErrorKind,
    pub args: [i64; 5],
}

impl RowError {
    /// The error of `kind` with its first arguments; the others are 0.
    pub const fn new<const N: usize>(kind: ErrorKind, first: [i64; N]) -> Self {
        const { assert!(N <= 5) };
        let mut args = [0; 5];
        let mut at = 0;
        while at < N {
            args[at] = first[at];
            at += 1;
        }
        Self { kind, args }
    }
}

/// Why a kernel that computes value by value has no value for a row, or a
/// preparation no kernel.
#[derive(Debug)]
pub enum Fault {
    /// The program is malformed, or memory ran out: the evaluation ends.
    Kernel(KernelError),
    /// The operands have no result, such as a malformed pattern: an error of
    /// the cell.
    Value(RowError),
}

impl From<KernelError> for Fault {
    fn from(error: KernelError) -> Self {
        Self::Kernel(error)
    }
}

impl From<AllocError> for Fault {
    fn from(error: AllocError) -> Self {
        Self::Kernel(error.into())
    }
}

impl From<TryReserveError> for Fault {
    fn from(error: TryReserveError) -> Self {
        Self::Kernel(error.into())
    }
}

impl From<RowError> for Fault {
    fn from(error: RowError) -> Self {
        Self::Value(error)
    }
}

/// The failures of an evaluation: the records of every root, and the rows of
/// the current root that failed, which no other instruction of the root
/// evaluates.
pub struct Failures {
    records: AcVec<CellError>,
    failed: AcVec<u64>,
    /// Whether `failed` holds a set bit, which the next root clears.
    is_dirty: bool,
    root: u16,
    root_start: usize,
    /// The end of the records of the root, once they are sorted.
    root_end: usize,
    /// Failures of rows before their root evaluates, by root.
    held: AcVec<CellError>,
    /// The texts that records point to.
    texts: Arena,
    /// See [`Failures::locate`].
    position: i32,
}

impl Failures {
    pub fn new(allocator: QdbAllocator) -> Self {
        Self {
            records: AcVec::new_in(allocator.clone()),
            failed: AcVec::new_in(allocator.clone()),
            held: AcVec::new_in(allocator.clone()),
            is_dirty: false,
            root: 0,
            root_start: 0,
            root_end: usize::MAX,
            texts: Arena::new(allocator),
            position: 0,
        }
    }

    /// Forgets the records of the previous evaluation.
    pub fn clear(&mut self) {
        self.begin_piece();
        self.texts.clear();
    }

    /// Forgets the records of the previous piece of the batch, but not the texts
    /// they point to.
    pub fn begin_piece(&mut self) {
        self.records.clear();
        self.held.clear();
        self.root_start = 0;
        self.root_end = usize::MAX;
    }

    /// Where the texts of records are, which stay as long as these.
    pub fn texts(&mut self) -> &mut Arena {
        &mut self.texts
    }

    /// Starts the root `root` of a batch of `rows` rows.
    pub fn begin_root(&mut self, root: u16, rows: usize) -> KernelResult<()> {
        if self.is_dirty {
            self.failed.iter_mut().for_each(|word| *word = 0);
            self.is_dirty = false;
        }
        let words = rows.div_ceil(64);
        if self.failed.len() < words {
            self.failed.resize(words, 0)?;
        }
        self.root = root;
        self.root_start = self.records.len();
        self.root_end = usize::MAX;
        let from = self.held.partition_point(|record| record.root < root);
        for at in from..self.held.len() {
            let record = self.held[at];
            if record.root != root {
                break;
            }
            self.repeat(record.row as usize, &record)?;
        }
        Ok(())
    }

    /// Ends the records so far, which fail their rows again when their roots
    /// start.
    pub fn hold(&mut self) {
        if !self.records.is_empty() {
            self.sort();
            std::mem::swap(&mut self.records, &mut self.held);
            self.records.clear();
        }
    }

    /// Orders the records by root, and within a root by row, after roots that
    /// evaluated in turns.
    pub fn sort(&mut self) {
        self.records
            .sort_unstable_by_key(|record| (record.root, record.row));
    }

    /// Goes back to the root `root`, which evaluated, for its sorted records.
    pub fn reenter_root(&mut self, root: u16) {
        self.root = root;
        self.root_start = self.records.partition_point(|record| record.root < root);
        self.root_end = self.records.partition_point(|record| record.root <= root);
    }

    /// Whether a row of the current root failed.
    pub fn has_root_failures(&self) -> bool {
        self.records.len().min(self.root_end) > self.root_start
    }

    /// Whether `row` of the current root failed.
    #[inline(always)]
    pub fn is_failed(&self, row: usize) -> bool {
        self.is_dirty
            && self
                .failed
                .get(row / 64)
                .is_some_and(|word| word & (1u64 << (row % 64)) != 0)
    }

    /// Records the failure of `row` of the current root, unless the row
    /// failed before: the exception Java throws first is the cell's.
    #[cold]
    pub fn fail(&mut self, row: usize, error: RowError) -> KernelResult<()> {
        let [a, b, c, d, e] = error.args;
        let record = CellError {
            row: 0,
            root: 0,
            kind: error.kind as u16,
            position: self.position as i64,
            a,
            b,
            c,
            d,
            e,
        };
        self.repeat(row, &record)
    }

    /// Tells where the query has the expression whose rows fail from now on.
    #[inline(always)]
    pub fn locate(&mut self, position: i32) {
        self.position = position;
    }

    /// Records the failure `record` holds as that of `row`, as
    /// [`Failures::fail`] does.
    fn repeat(&mut self, row: usize, record: &CellError) -> KernelResult<()> {
        if self.is_failed(row) {
            return Ok(());
        }
        if let Some(word) = self.failed.get_mut(row / 64) {
            *word |= 1u64 << (row % 64);
            self.is_dirty = true;
        }
        self.records
            .push(CellError { row: row as u32, root: self.root, ..*record })?;
        Ok(())
    }

    /// The rows of the current root that failed, ascending.
    pub fn root_rows(&mut self) -> impl Iterator<Item = usize> + '_ {
        let end = self.root_end.min(self.records.len());
        let records = self
            .records
            .get_mut(self.root_start..end)
            .unwrap_or_default();
        // A row fails at most once, see `fail`. Kernels record in row order, but one instruction after
        // another, so the rows of a root need sorting; they are distinct, so
        // an unstable sort, which allocates nothing, keeps their order.
        records.sort_unstable_by_key(|record| record.row);
        records.iter().map(|record| record.row as usize)
    }

    /// Every record of the evaluation, by root, and within a root by row.
    pub fn records(&self) -> &[CellError] {
        &self.records
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    #[test]
    fn a_row_fails_once_per_root_with_its_first_error() {
        let tas = TestAllocatorState::new();
        let mut failures = Failures::new(tas.allocator());
        failures.locate(9);
        let first = RowError::new(ErrorKind::InconvertibleLong, [7, 8]);
        assert_eq!(first.args, [7, 8, 0, 0, 0]);
        let second = RowError::new(ErrorKind::DecimalOperation, [1, 2, 3, 4, 5]);
        for root in 0..2 {
            failures.begin_root(root, 100).unwrap();
            assert!(!failures.has_root_failures());
            // a kernel after another, so the rows are out of order
            for (row, error) in [(70, first), (3, second), (70, second), (3, first)] {
                failures.fail(row, error).unwrap();
            }
            assert!(failures.is_failed(3) && failures.is_failed(70) && !failures.is_failed(4));
            assert!(failures.root_rows().eq([3, 70]));
        }
        let record = |root, row, error: RowError| {
            let [a, b, c, d, e] = error.args;
            CellError {
                row,
                root,
                kind: error.kind as u16,
                position: 9,
                a,
                b,
                c,
                d,
                e,
            }
        };
        assert_eq!(
            failures.records(),
            [
                record(0, 3, second),
                record(0, 70, first),
                record(1, 3, second),
                record(1, 70, first)
            ]
        );
    }
}
