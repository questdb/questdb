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
//! root's output at that row. The records leave the evaluation with the outputs,
//! as [`CellErrors`]: they last as long as the column they belong to, and a
//! program that reads the column fails with them in turn. Java builds the
//! exception of a record, from its kind, arguments and data, only when a reader
//! raises it.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::boundary::assert_layout;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::types::SqlType;
use crate::kernel::lists::{Excess, Renew};
use std::alloc::AllocError;
use std::collections::TryReserveError;
use std::mem::size_of;
use std::ptr::copy_nonoverlapping;
use std::slice;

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
    /// A function that Java computes failed, and not with an error of its
    /// value. Java holds the exception.
    Server = 1,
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
    /// The error of a value that Java computed: the data is its message, UTF-16,
    /// and `a` the class of its exception, one of `NativeExpressions.MESSAGE_*`.
    Message = 9,
    /// The stride of a DATEADD is NULL; `a` is its position.
    NullStride = 16,
    /// A time zone is NULL: `a` is its position, `b` the message, one of
    /// `NativeExpressions.ZONE_*`.
    NullZone = 17,
    /// The data, a text as [`ErrorKind::InconvertibleText`] has it, names no time
    /// zone; `c` is its position.
    InvalidZone = 18,
    /// The data, a text at the position `c`, is no offset from UTC.
    InvalidOffset = 19,
    /// The unit of a DATEADD, the character `a` at position `b`, is none.
    InvalidPeriod = 20,
    /// An interval ends before it starts; `a` is its position.
    IntervalBoundaries = 21,
    /// The length of a SUBSTRING is negative.
    NegativeSubstringLength = 32,
    /// `ImplicitCastException.inconvertibleValue(text, int, int)`: a text that
    /// spells no value of its target. The data is the text, and `a` the type that
    /// tells its encoding, VARCHAR or STRING, as for every kind with a text of
    /// the query's data. The low half of `b` is the type of the operand, the high
    /// half the target, and `c` the position of the text.
    InconvertibleText = 33,
    /// The result of the function `a`, one of `NativeExpressions.LIMITED_*`,
    /// takes `c` units, more than its limit `b`.
    TextLimit = 34,
    /// A BAR of `c` characters, more than its limit `b`, at the position `a`
    /// of the query.
    BarLimit = 35,
    /// The field of a SPLIT_PART is 0, at the position `a` of the query.
    ZeroField = 36,
    /// UNNEST of a JSON array whose element `b` has a value of more than `a` bytes in the
    /// column that the data names, UTF-8.
    JsonValueSize = 37,
    /// The data, a text of the type `a`, is no IPv4 address.
    InvalidIpv4 = 48,
    /// The data, a text of the type `a` at the position `c`, is no IPv4 network.
    InvalidNetwork = 49,
    /// The DOUBLE of the bits `a` is no latitude, or with `b` no longitude; `c`
    /// is the position of the argument.
    InvalidCoordinate = 50,
    /// The geohash `a` of type `b`, a value of the execution, is no prefix of
    /// the geohashes a WITHIN tests: it is NULL or more precise; `c` is the
    /// position of the geohash argument.
    InvalidGeohashPrefix = 51,
    /// An array has more elements than the server allows: `a` is the position
    /// of the error, `b` the limit, and the data the array's lengths, INTs.
    ArrayTooLarge = 64,
    /// Two arrays have shapes no broadcast makes equal: `a` is the position, and
    /// the data the lengths of the left array, `b` INTs, and those of the right.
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
    /// The limit of a correlated lateral sub-query is negative: `a`.
    NegativeLimit = 114,
    /// A random array has more elements than the server allows: the arguments and
    /// the data are those of [`ErrorKind::ArrayTooLarge`].
    RandomArraySize = 115,
    /// `SqlException.parserErr(int, CharSequence, CharSequence)`: the pattern
    /// of a LIKE ends with the escape character, at index `a`. The data is the
    /// pattern, UTF-16.
    LikeEscape = 80,
    /// The `PatternSyntaxException` of a regular expression: `a` is its
    /// position in the query, `b` the index of the error, and the data, UTF-16,
    /// the description, of `c` units, and the pattern.
    RegexSyntax = 81,
    /// `SqlException`: REGEXP_REPLACE takes the group `b`, which the pattern
    /// lacks; `a` is the position of the replacement in the query.
    RegexGroup = 82,
    /// A regular expression took more than its steps, `a` for a batch.
    RegexSteps = 83,
    /// The result of REGEXP_REPLACE is longer than `a` units before a match.
    ReplaceLength = 84,
    /// `Matcher.appendReplacement` rejects the replacement of a REGEXP_REPLACE
    /// at the position `a`, with the message in the data, UTF-16.
    ReplaceFailed = 85,
    /// `SqlException`: BASE64 encodes less than a byte; `a` is the position of
    /// the limit in the query.
    Base64Limit = 86,
    /// FROM_BASE64 of a text with the UTF-16 unit `a`, which is no digit.
    Base64Character = 87,
    /// FROM_BASE64 of a text with a digit too few or too many: the data, UTF-16.
    Base64Length = 88,
    /// A pattern names a character that Java has to tell the state, see
    /// [`State::name_character`](crate::kernel::expr::state::State::name_character):
    /// the data, UTF-16.
    RegexName = 89,
}

/// One failed cell, as Java reads it. Whoever keeps a record keeps its data too,
/// whatever its kind, see [`CellErrors::push`].
#[repr(C)]
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct CellError {
    /// The row of the batch, or of the column's storage once the record belongs to
    /// a column.
    pub row: u32,
    /// The root whose output the cell belongs to.
    pub root: u16,
    /// The [`ErrorKind`].
    pub kind: u16,
    /// Where the query has the expression that failed.
    pub position: i32,
    pub data_size: u32,
    /// The address of the `data_size` bytes that the error tells besides its
    /// arguments, such as a text, at a multiple of [`DATA_ALIGNMENT`] once they
    /// left the evaluation, or 0 without any.
    pub data: u64,
    pub a: i64,
    pub b: i64,
    pub c: i64,
    pub d: i64,
    pub e: i64,
}

// NativeExpressions.java writes or reads it at these places.
assert_layout!(
    CellError,
    64,
    row = 0,
    root = 4,
    kind = 6,
    position = 8,
    data_size = 12,
    data = 16,
    a = 24,
    b = 32,
    c = 40,
    d = 48,
    e = 56
);

/// The size Java reads for each [`CellError`].
pub const CELL_ERROR_SIZE: usize = size_of::<CellError>();
/// The alignment of the data of a record: that of the INTs of a shape.
const DATA_ALIGNMENT: usize = 4;

impl CellError {
    /// Whether the error is not that of a value, which only a reader of the cell
    /// raises: the batch then ends before its row.
    pub fn ends_batch(&self) -> bool {
        [
            ErrorKind::DivisionByZero,
            ErrorKind::RegexSteps,
            ErrorKind::Server,
        ]
        .iter()
        .any(|&kind| self.kind == kind as u16)
    }

    /// The bytes that the error tells besides its arguments.
    ///
    /// # Safety
    /// The memory that the record points at lasts for `'a`.
    pub unsafe fn data<'a>(&self) -> &'a [u8] {
        if self.data_size == 0 {
            return &[];
        }
        // SAFETY: forwarded to the caller.
        unsafe { slice::from_raw_parts(self.data as *const u8, self.data_size as usize) }
    }
}

/// What Java reads of [`CellErrors`].
#[repr(C)]
#[derive(Copy, Clone, Debug, Default)]
pub struct CellErrorsDesc {
    /// The address of the records, by root, and within a root by row.
    pub records: u64,
    pub count: u64,
}

// NativeExpressions.java writes or reads it at these places.
assert_layout!(CellErrorsDesc, 16, records = 0, count = 8);

/// The errors of the cells of a column, or of the outputs of an evaluation, with
/// the data they point at.
#[repr(C)]
pub struct CellErrors {
    /// Java reads it at the address of the errors.
    desc: CellErrorsDesc,
    records: AcVec<CellError>,
    data: Arena,
}

impl Renew for CellErrors {
    fn renew(&mut self, excess: &mut Excess) {
        self.records.renew(excess);
        self.data.renew(excess);
        self.describe();
    }
}

impl CellErrors {
    pub fn new(allocator: QdbAllocator) -> Self {
        Self {
            desc: CellErrorsDesc::default(),
            records: AcVec::new_in(allocator.clone()),
            data: Arena::new(allocator),
        }
    }

    pub fn allocator(&self) -> &QdbAllocator {
        self.records.allocator()
    }

    /// The bytes that the errors allocated.
    pub fn allocated(&self) -> usize {
        self.records.capacity() * CELL_ERROR_SIZE + self.data.allocated()
    }

    pub fn clear(&mut self) {
        self.records.clear();
        self.data.clear();
        self.describe();
    }

    /// Adds a copy of `error` and of its data.
    ///
    /// # Safety
    /// The data of `error` is readable for the call.
    pub unsafe fn push(&mut self, error: CellError) -> KernelResult<()> {
        let address = self.push_unwritten(error)?;
        // SAFETY: the record has room for its data; the rest is the caller's.
        unsafe {
            let data = error.data();
            copy_nonoverlapping(data.as_ptr(), address as *mut u8, data.len());
        }
        Ok(())
    }

    /// Adds `error`, whose data its caller writes: returns where, room for the
    /// `data_size` bytes the record tells.
    pub fn push_unwritten(&mut self, error: CellError) -> KernelResult<u64> {
        let size = error.data_size as usize;
        self.data.reserve(size, DATA_ALIGNMENT)?;
        let data = match self.data.commit(size)? {
            [] => 0,
            data => data.as_ptr() as u64,
        };
        self.records.push(CellError { data, ..error })?;
        self.describe();
        Ok(data)
    }

    /// Orders the records by root, and within a root by row, after several pieces
    /// of a batch.
    pub fn sort(&mut self) {
        self.records
            .sort_unstable_by_key(|record| (record.root, record.row));
    }

    /// Forgets the errors of the rows from `row` on, of a column.
    pub fn truncate(&mut self, row: u32) {
        if row == 0 {
            return self.clear();
        }
        let count = self.records.partition_point(|record| record.row < row);
        self.records.truncate(count);
        self.describe();
    }

    pub fn records(&self) -> &[CellError] {
        &self.records
    }

    fn describe(&mut self) {
        self.desc = CellErrorsDesc {
            records: self.records.as_ptr() as u64,
            count: self.records.len() as u64,
        };
    }
}

/// Why a kernel has no value for a row: the kind of the row's record, the
/// arguments `a` to `e` of the kind, and its data.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct RowError {
    pub kind: ErrorKind,
    data_size: u32,
    data: u64,
    pub args: [i64; 5],
}

impl RowError {
    /// The error of `kind` with its first arguments; the others are 0, and it has
    /// no data.
    pub const fn new<const N: usize>(kind: ErrorKind, first: [i64; N]) -> Self {
        const { assert!(N <= 5) };
        let mut args = [0; 5];
        let mut at = 0;
        while at < N {
            args[at] = first[at];
            at += 1;
        }
        Self { kind, data_size: 0, data: 0, args }
    }

    /// The error with `data`, which stays where it is until the evaluation ends:
    /// memory of the batch, of a kernel or of an arena.
    pub fn with_data(self, data: &[u8]) -> Self {
        Self {
            data_size: data.len() as u32,
            data: data.as_ptr() as u64,
            ..self
        }
    }

    /// The error of `kind` over `text`, in the encoding of the type `encoding`, at
    /// `position` of the query: `types` is the argument `b` of the kind.
    #[cold]
    pub fn of_text(
        kind: ErrorKind,
        text: &[u8],
        encoding: SqlType,
        types: i64,
        position: i64,
    ) -> Self {
        Self::new(kind, [encoding.code() as i64, types, position]).with_data(text)
    }

    /// The record of the error of the expression at `position`, for row 0 of root
    /// 0.
    fn at(self, position: i32) -> CellError {
        let [a, b, c, d, e] = self.args;
        CellError {
            row: 0,
            root: 0,
            kind: self.kind as u16,
            position,
            data_size: self.data_size,
            data: self.data,
            a,
            b,
            c,
            d,
            e,
        }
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
    /// A bit for each row up to the last that failed, set for those of the root.
    failed: AcVec<u64>,
    /// Whether `failed` holds a set bit, which the next root clears.
    is_dirty: bool,
    root: u16,
    root_start: usize,
    /// Failures of rows before their root evaluates, by root.
    held: AcVec<CellError>,
    /// The data of records that no other memory holds.
    data: Arena,
    /// See [`Failures::locate`].
    position: i32,
}

impl Renew for Failures {
    fn renew(&mut self, excess: &mut Excess) {
        self.records.renew(excess);
        self.failed.renew(excess);
        self.held.renew(excess);
        self.data.renew(excess);
        (self.is_dirty, self.position) = (false, 0);
        (self.root, self.root_start) = (0, 0);
    }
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
            data: Arena::new(allocator),
            position: 0,
        }
    }

    /// Forgets the records of the previous evaluation, or piece of a batch.
    pub fn clear(&mut self) {
        if self.is_dirty {
            self.failed.iter_mut().for_each(|word| *word = 0);
            self.is_dirty = false;
        }
        self.data.clear();
        self.records.clear();
        self.held.clear();
        self.root = 0;
        self.root_start = 0;
        self.position = 0;
    }

    /// Where the data of a record lies that no other memory holds, as long as the
    /// record.
    pub fn data(&mut self) -> &mut Arena {
        &mut self.data
    }

    /// Starts the root `root`.
    pub fn begin_root(&mut self, root: u16) -> KernelResult<()> {
        if self.is_dirty {
            self.failed.iter_mut().for_each(|word| *word = 0);
            self.is_dirty = false;
        }
        self.root = root;
        self.root_start = self.records.len();
        let from = self.held.partition_point(|record| record.root < root);
        for at in from..self.held.len() {
            let record = self.held[at];
            if record.root != root {
                break;
            }
            self.repeat(record.row as usize, record)?;
        }
        Ok(())
    }

    /// Ends the records so far, which fail their rows again when their roots
    /// start.
    pub fn hold(&mut self) {
        if !self.records.is_empty() {
            self.records
                .sort_unstable_by_key(|record| (record.root, record.row));
            std::mem::swap(&mut self.records, &mut self.held);
            self.records.clear();
        }
    }

    /// Whether a row of the current root failed.
    pub fn has_root_failures(&self) -> bool {
        self.records.len() > self.root_start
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
        self.repeat(row, error.at(self.position))
    }

    /// Tells where the query has the expression whose rows fail from now on.
    #[inline(always)]
    pub fn locate(&mut self, position: i32) {
        self.position = position;
    }

    /// Where the query has the expression that is being computed.
    pub fn position(&self) -> i32 {
        self.position
    }

    /// Records the failure `record` holds as that of `row`, as
    /// [`Failures::fail`] does: that of a cell which the row reads, say.
    pub fn repeat(&mut self, row: usize, record: CellError) -> KernelResult<()> {
        if self.is_failed(row) {
            return Ok(());
        }
        if self.failed.len() <= row / 64 {
            self.failed.resize(row / 64 + 1, 0)?;
        }
        if let Some(word) = self.failed.get_mut(row / 64) {
            *word |= 1u64 << (row % 64);
            self.is_dirty = true;
        }
        self.records
            .push(CellError { row: row as u32, root: self.root, ..record })?;
        Ok(())
    }

    /// The rows of the current root that failed, ascending.
    pub fn root_rows(&mut self) -> impl Iterator<Item = usize> + '_ {
        let records = self.records.get_mut(self.root_start..).unwrap_or_default();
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
            failures.begin_root(root).unwrap();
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
                ..CellError::default()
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

    /// The rows of `errors`, and the data of each.
    fn read(errors: &CellErrors) -> Vec<(u32, String)> {
        assert_eq!(errors.desc.records, errors.records().as_ptr() as u64);
        assert_eq!(errors.desc.count, errors.records().len() as u64);
        errors
            .records()
            .iter()
            .map(|error| {
                assert!(error.data.is_multiple_of(DATA_ALIGNMENT as u64));
                // SAFETY: the errors keep the data of their records.
                let data = unsafe { error.data() };
                (error.row, String::from_utf8(data.to_vec()).unwrap())
            })
            .collect()
    }

    #[test]
    fn errors_keep_the_data_of_their_records() {
        let tas = TestAllocatorState::new();
        let mut errors = CellErrors::new(tas.allocator());
        assert_eq!(errors.allocated(), 0);
        let mut expected = Vec::new();
        for row in 0..500u32 {
            // among them one without data
            let text = "x".repeat(row as usize % 7) + &row.to_string()[(row == 7) as usize..];
            let error = RowError::of_text(
                ErrorKind::InconvertibleText,
                text.as_bytes(),
                SqlType::VARCHAR,
                0,
                0,
            );
            let error = CellError { row: 2 * row, ..error.at(9) };
            if row % 2 == 0 {
                // SAFETY: the text lives here.
                unsafe { errors.push(error) }.unwrap();
            } else {
                let address = errors.push_unwritten(error).unwrap();
                // SAFETY: there is room for the text.
                unsafe { std::ptr::copy(text.as_ptr(), address as *mut u8, text.len()) };
            }
            expected.push((2 * row, text));
        }
        assert_eq!(read(&errors), expected);
        // between two rows, and at one
        for (row, count) in [(401, 201), (400, 200), (1_000, 200)] {
            errors.truncate(row);
            assert_eq!(read(&errors), expected[..count]);
        }
        let allocated = errors.allocated();
        for _ in 0..2 {
            errors.truncate(0);
            assert_eq!(read(&errors), []);
            for (row, text) in &expected[..200] {
                let error = RowError::new(ErrorKind::RegexName, []).with_data(text.as_bytes());
                // SAFETY: the text lives here.
                unsafe { errors.push(CellError { row: *row, ..error.at(0) }) }.unwrap();
            }
            assert_eq!(read(&errors), expected[..200]);
        }
        // the memory serves one batch after another
        assert_eq!(errors.allocated(), allocated);
    }

    #[test]
    fn clear_resets_failed_bitset_for_row_zero() {
        let tas = TestAllocatorState::new();
        let mut failures = Failures::new(tas.allocator());
        let first = RowError::new(ErrorKind::InconvertibleLong, [1, 2]);
        let second = RowError::new(ErrorKind::DecimalOperation, [3, 4]);
        failures.begin_root(0).unwrap();
        failures.fail(0, first).unwrap();
        assert!(failures.is_failed(0));
        assert_eq!(failures.records().len(), 1);

        // Clearing must reset the failed bitset so reusing without `begin_root` does not
        // silently drop a subsequent error on row 0 (e.g. during `State::open`).
        failures.clear();
        assert!(!failures.is_failed(0));
        failures.fail(0, second).unwrap();
        assert!(failures.is_failed(0));
        assert_eq!(failures.records().len(), 1);
        assert_eq!(
            failures.records()[0].kind,
            ErrorKind::DecimalOperation as u16
        );
    }

    #[test]
    fn clear_resets_root_and_position() {
        let tas = TestAllocatorState::new();
        let mut failures = Failures::new(tas.allocator());
        let first = RowError::new(ErrorKind::InconvertibleLong, [1, 2]);
        let second = RowError::new(ErrorKind::DecimalOperation, [3, 4]);
        failures.begin_root(2).unwrap();
        failures.locate(42);
        failures.fail(0, first).unwrap();
        assert_eq!(failures.records()[0].root, 2);
        assert_eq!(failures.records()[0].position, 42);

        failures.clear();
        assert_eq!(failures.position(), 0);
        failures.fail(0, second).unwrap();
        assert_eq!(failures.records().len(), 1);
        assert_eq!(failures.records()[0].root, 0);
        assert_eq!(failures.records()[0].position, 0);
    }
}
