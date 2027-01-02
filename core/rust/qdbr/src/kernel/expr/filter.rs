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

//! The filter of a program: the conjuncts of its BOOLEAN root, each evaluated
//! for the rows that those before it kept.
//!
//! A conjunct that costs little and cannot fail evaluates the rows of its
//! predecessor again, in vector code over neighbouring rows, and the results
//! merge: finding the rows that are left takes longer than that. Any other one
//! evaluates the rows that are left, so that it fails for none that an earlier
//! conjunct drops. A batch ends with the conjunct that leaves no row.
//!
//! The conjuncts evaluate in the order that proved fastest, see
//! [`crate::kernel::expr::adaptive`]. Their tree is that of the program, so a
//! filter reads the same values and raises the same errors as its root does.
//!
//! A test before the filter, such as that of the entries of a dictionary (see
//! [`crate::parquet_read::dictionary_filter`]), may decide some of the conjuncts
//! and drop rows: the filter then evaluates the others, for the [`Candidates`]
//! that the test left.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::adaptive::{Adaptive, Traits};
use crate::kernel::expr::eval::{arg_at, Batch, Evaluator, Memory, SelId, BLENDED_WORK};
use crate::kernel::expr::input::{self, ColumnDesc, VARCHAR_NULL};
use crate::kernel::expr::keyed;
pub(crate) use crate::kernel::expr::ops::pattern::like::{extract_page_pattern, PageTextMatcher};
use crate::kernel::expr::ops::ranges::{self, BoundSpec, DirectIntTest, DirectTest, Test};
use crate::kernel::expr::program::{flags, volatility, Program};
use crate::kernel::expr::registers;
use crate::kernel::expr::registry::{Cx, Op, Role, Scope};
use crate::kernel::expr::rows::{self, FilterMode, MAX_MASK_WORDS};
use crate::kernel::expr::state::Known;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::simd::{dispatch, first_rows, RowList, Simd, SimdTask, Tier, WORD};
use crate::kernel::BATCH_ROWS;
use alloc_checked::claim::Claim;
use std::mem::{align_of, size_of};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::{mask8x64, simd_swizzle, u8x64, Select, Simd as StdSimd};
use std::slice;
use std::time::Instant;

/// The rows that measure a conjunct which no row of its batch reaches.
const PROBED_ROWS: usize = 64;
/// Candidates that are fewer than one row in so many evaluate by row, rather than all
/// rows in vector code over neighbouring ones.
const FEW: usize = 4;
/// Switch non-narrowing conjuncts from dense `Sel::All` to `Sel::Rows` when survivors drop to
/// at most one row in `SPARSE_NARROW` (<= 6.25%, e.g. <= 128 of 2,048 rows), guaranteeing
/// downstream sparse gather/scatter activation (`kept * 4 < rows`) with room to spare.
const SPARSE_NARROW: usize = 16;
/// The conjuncts that a set of them can name, and that change places.
const MAX_NAMED: usize = u64::BITS as usize;
/// Maximum range bounds merged into one column range test (stack-allocated, zero heap allocs).
const MAX_MERGED_GROUP: usize = 8;

/// A single-column range bound that can merge with other bounds on the same column within a
/// movable segment.
#[derive(Copy, Clone)]
struct RangeBound {
    spec: BoundSpec,
    column: u32,
    col_ty: SqlType,
    column_instr: u16,
    shared_instr: u16,
    /// Bitmask of conjunct places in the mergeable group (>= 2 bits set), or `0` when ungrouped.
    group_mask: u64,
}

/// Compile-time recognized single-column predicate eligible for direct single-pass SIMD bitmask
/// (on dense `Sel::All`) and in-place sparse compaction (on `Sel::Rows`) without intermediate
/// BOOLEAN vector materialization.
#[derive(Copy, Clone)]
enum DirectPred {
    /// Integer `ranges::BoundSpec` comparison against a held shared scalar.
    Range {
        spec: BoundSpec,
        column: u32,
        col_ty: SqlType,
        shared_instr: u16,
    },
    /// Same-width fixed-size equality/inequality (`Role::DirectEq`) against a held scalar.
    SameEq {
        width: u8,
        column: u32,
        col_ty: SqlType,
        shared_instr: u16,
        is_negated: bool,
    },
    /// `VARCHAR` column `IS NULL` (`is_negated = false`) or `IS NOT NULL` (`is_negated = true`).
    VarcharNull { column: u32, is_negated: bool },
}

/// A conjunct of a filter.
#[derive(Copy, Clone)]
pub struct Conjunct {
    pub instr: u16,
    /// Its index among the operands of the ANDs of the query. One that a table
    /// holds by symbol key may be several of them.
    pub index: usize,
    pub traits: Traits,
    /// Whether a row can fail.
    pub can_fail: bool,
    /// Whether a row has a value that no other evaluation of it need have.
    pub is_volatile: bool,
    /// The column that alone decides what the conjunct is for a row, and its type.
    pub column: Option<(u32, SqlType)>,
    /// The highest column index read by this conjunct, if it reads any column.
    pub max_column: Option<u32>,
    /// Bitmask of columns with index `< 64` read by this conjunct.
    pub columns_mask: u64,
    /// Whether this conjunct reads any column with index `>= 64`.
    pub reads_high_column: bool,
    bound: Option<RangeBound>,
    direct: Option<DirectPred>,
}

impl Claim for Conjunct {}

impl Conjunct {
    /// The bit of the conjunct in a set of them, if it has one.
    pub fn bit(&self) -> Option<u64> {
        (self.index < MAX_NAMED).then(|| 1 << self.index)
    }

    /// Returns whether this conjunct may read `column`. Exact for all columns `< 64` and for
    /// single-column conjuncts; conservatively `true` for multi-column conjuncts touching `>= 64`.
    #[inline]
    pub fn may_read_column(&self, column: u32) -> bool {
        if column < 64 {
            (self.columns_mask & (1u64 << column)) != 0
        } else if let Some((c, _)) = self.column {
            c == column
        } else {
            self.reads_high_column
        }
    }
}

/// What a conjunct is for a row.
#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq, Eq, Default)]
pub enum Outcome {
    /// It is false.
    #[default]
    Drops,
    Holds,
    Fails,
}

/// The rows of a batch that a test before the filter left: the bits of words, in the
/// order of the rows of the batch or against it.
#[derive(Copy, Clone)]
pub struct Candidates<'a> {
    words: &'a [u64],
    /// The bit of the first row of the batch.
    first: usize,
    is_backward: bool,
}

impl<'a> Candidates<'a> {
    pub fn new(words: &'a [u64], first: usize, is_backward: bool) -> Self {
        Self { words, first, is_backward }
    }

    /// Whether `first` covers `rows` rows in this direction without underflowing.
    pub fn is_valid_for(&self, rows: usize) -> bool {
        !self.is_backward || rows == 0 || self.first >= rows - 1
    }

    /// The candidates among the rows from `row` on.
    pub fn starting_at(self, row: usize) -> Self {
        let first = if self.is_backward {
            self.first.saturating_sub(row)
        } else {
            self.first + row
        };
        Self { first, ..self }
    }

    /// The bits of the 64 rows from `row` on.
    #[inline(always)]
    fn word(&self, row: usize) -> u64 {
        if !self.is_backward {
            return word_at(self.words, self.first + row);
        }
        // the first row is the highest bit of the word that ends with it
        match (self.first + 1).checked_sub(row + 64) {
            Some(from) => word_at(self.words, from).reverse_bits(),
            None if self.first < row => 0,
            None => (word_at(self.words, 0) << (63 - (self.first - row))).reverse_bits(),
        }
    }

    /// Counts the candidate bits in `0..rows` directly via popcnt.
    fn count(&self, rows: usize) -> usize {
        let mut count = 0;
        let mut row = 0;
        while row + WORD <= rows {
            count += self.word(row).count_ones() as usize;
            row += WORD;
        }
        let rem = rows - row;
        if rem > 0 {
            count += (self.word(row) & first_rows(rem)).count_ones() as usize;
        }
        count
    }

    /// Emits sparse candidate row indices in `0..rows` directly into `out` via `RowList::put`,
    /// avoiding expansion into a byte vector.
    fn select(
        self,
        tier: Tier,
        rows: usize,
        count: usize,
        out: &mut AcVec<u32>,
    ) -> KernelResult<()> {
        dispatch(
            tier,
            SelectCandidates { candidates: self, rows, count, out },
        )
    }

    /// Writes for each of `rows` rows whether it is a candidate, as a BOOLEAN, and
    /// returns how many are.
    fn write(self, tier: Tier, rows: usize, out: &mut Vector) -> KernelResult<usize> {
        let target = out.dense::<u8>(rows)?;
        Ok(dispatch(tier, WriteCandidates { candidates: self, target }))
    }
}

/// Emits sparse candidate row indices directly from bitmask words via [`RowList::put`].
struct SelectCandidates<'a> {
    candidates: Candidates<'a>,
    rows: usize,
    count: usize,
    out: &'a mut AcVec<u32>,
}

impl SimdTask for SelectCandidates<'_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self { candidates, rows, count, out } = self;
        let mut list = RowList::behind(out, count)?;
        let mut row = 0;
        while row + WORD <= rows {
            list.put(simd, candidates.word(row), row);
            row += WORD;
        }
        let rem = rows - row;
        if rem > 0 {
            list.put(simd, candidates.word(row) & first_rows(rem), row);
        }
        let added = list.count();
        // SAFETY: `RowList::behind` reserved room for `count + WORD` and wrote `added` rows.
        unsafe { out.set_len(out.len() + added) };
        Ok(())
    }
}

/// See [`Candidates::write`]. By the estimates of llvm-mca a row takes 0.48 instructions with
/// AVX2 and 0.34 with AVX-512, of which 0.25 cut the word out of the bits.
struct WriteCandidates<'a> {
    candidates: Candidates<'a>,
    target: &'a mut [u8],
}

impl SimdTask for WriteCandidates<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, _: S) -> usize {
        let Self { candidates, target } = self;
        let mut count = 0;
        let mut row = 0;
        let (chunks, last) = target.as_chunks_mut::<64>();
        for chunk in chunks {
            let word = candidates.word(row);
            *chunk = booleans(word);
            count += word.count_ones() as usize;
            row += 64;
        }
        if !last.is_empty() {
            let word = candidates.word(row) & (u64::MAX >> (64 - last.len()));
            last.copy_from_slice(&booleans(word)[..last.len()]);
            count += word.count_ones() as usize;
        }
        count
    }
}

/// The bits of `word` as BOOLEANs.
#[inline(always)]
fn booleans(word: u64) -> [u8; 64] {
    let is_set = mask8x64::from_bitmask(word);
    is_set.select(u8x64::splat(1), u8x64::splat(0)).to_array()
}

/// The 64 bits of `words` from bit `at` on. Those past the last word are 0.
pub use crate::kernel::simd::word_at;

/// Where the rows stand that every conjunct since the last selection keeps.
#[derive(Copy, Clone)]
enum Kept {
    All,
    /// In the vector of an instruction.
    Instr(u16),
    /// In one of the registers that merge them, see [`Registers::merged`](crate::kernel::expr::registers::Registers::merged).
    Merged(usize),
}

/// Calls `f` with each operand of the ANDs at the top of the tree of `root`, in
/// the order in which a row evaluates them. An AND that `is_whole` accepts is an
/// operand itself.
pub fn for_each_conjunct(
    program: &Program,
    root: u16,
    allocator: &QdbAllocator,
    is_whole: impl Fn(u16) -> bool,
    mut f: impl FnMut(u16) -> KernelResult<()>,
) -> KernelResult<()> {
    let mut open = AcVec::new_in(allocator.clone());
    open.push(root)?;
    while let Some(&at) = open.as_slice().last() {
        open.truncate(open.len() - 1);
        let instr = program.instr(at as usize)?;
        match (instr.op, program.args(instr)) {
            (Op::And, &[left, right]) if !is_whole(at) => {
                open.push(right)?;
                open.push(left)?;
            }
            _ => f(at)?,
        }
    }
    Ok(())
}

/// A conjunct that the distinct values of one column decide.
pub struct Testable<'a> {
    pub conjunct: &'a Conjunct,
    /// Its place in the filter.
    pub at: usize,
    /// See [`Conjunct::bit`].
    pub bit: u64,
    pub column: u32,
    pub ty: SqlType,
}

/// The conjuncts of `program` that a test before the filter can decide by the distinct
/// values of a column, up to the first that such a test may not go past. The columns of the
/// program before `columns` are those of a scan. A batch computes the others, whose values
/// may be errors. A SYMBOL has a dictionary of its own.
pub fn testable<'a>(
    program: &Program,
    conjuncts: &'a [Conjunct],
    columns: u32,
) -> impl Iterator<Item = Testable<'a>> {
    // the order of the rows decides the numbers that a filter draws
    let is_ordered = !program.order().calls().is_empty();
    let find = move |(at, conjunct): (usize, &'a Conjunct)| {
        let (column, ty) = conjunct
            .column
            .filter(|&(column, ty)| column < columns && ty != SqlType::SYMBOL)?;
        let bit = conjunct.bit()?;
        Some(Testable { conjunct, at, bit, column, ty })
    };
    conjuncts
        .iter()
        .enumerate()
        .take_while(move |&(at, conjunct)| {
            // Infallible conjuncts that read only scan columns (`< columns`, e.g. multi-column
            // scan comparisons, SYMBOL nullability checks, or conjunct index >= 64) cannot
            // surface batch-computed cell errors, so a later dictionary test may proceed.
            let is_safe = !conjunct.can_fail && conjunct.max_column.is_none_or(|c| c < columns);
            !is_ordered && !conjunct.is_volatile && (is_safe || find((at, conjunct)).is_some())
        })
        .filter_map(find)
}

/// Writes the column whose distinct values decide each conjunct of `program`, or a
/// negative number, to `target`, by the place of the conjunct among the operands of the
/// ANDs of the query. See [`testable`].
pub fn testable_columns(program: &Program, columns: u32, target: &mut [i32]) -> KernelResult<()> {
    target.fill(-1);
    for test in testable(program, program.conjuncts(), columns) {
        if let Some(target) = target.get_mut(test.conjunct.index) {
            *target = test.column as i32;
        }
    }
    Ok(())
}

/// What the tree of a conjunct reads.
struct Reads {
    /// Whether a row has a value that no other evaluation of it need have.
    is_volatile: bool,
    /// See [`Conjunct::column`].
    column: Option<(u32, SqlType)>,
    /// Highest column index read by this conjunct, if any.
    max_column: Option<u32>,
    /// Bitmask of columns `< 64` read by this conjunct.
    columns_mask: u64,
    /// Whether this conjunct reads any column `>= 64`.
    reads_high_column: bool,
}

impl Reads {
    fn of(program: &Program, instr: u16, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut is_volatile = false;
        let mut column = None;
        let mut max_column: Option<u32> = None;
        let mut columns_mask = 0u64;
        let mut reads_high_column = false;
        // a value of a table by symbol key is not that of a column
        let mut is_single = true;
        let mut open = AcVec::new_in(allocator.clone());
        open.push(instr)?;
        while let Some(&at) = open.as_slice().last() {
            open.truncate(open.len() - 1);
            let instr = program.instr(at as usize)?;
            is_volatile |=
                matches!(instr.op, Op::Ordered(_)) || volatility(instr.flags) == Scope::Row;
            is_single &= instr.site.is_none();
            if let Op::Column { index } = instr.op {
                is_single &= column.is_none_or(|(other, _)| other == index);
                column = Some((index, instr.ty));
                max_column = Some(max_column.map_or(index, |m| m.max(index)));
                if index < 64 {
                    columns_mask |= 1u64 << index;
                } else {
                    reads_high_column = true;
                }
            }
            // the LET of a REF leads to the value it names
            if !matches!(instr.op, Op::Ref) {
                open.extend_from_slice(program.args(instr))?;
            }
        }
        let column = column.filter(|_| is_single && !is_volatile);
        Ok(Self {
            is_volatile,
            column,
            max_column,
            columns_mask,
            reads_high_column,
        })
    }
}

/// The root of `program` when that of a filter: its only one, a BOOLEAN.
fn root_of(program: &Program) -> Option<u16> {
    let &[root] = program.roots() else {
        return None;
    };
    let instr = program.instrs().get(root as usize)?;
    (instr.ty == SqlType::BOOLEAN).then_some(root)
}

/// The conjuncts of the root of `program` in the order of the query, or none when the
/// program computes anything but a filter.
pub fn conjuncts(program: &Program, allocator: &QdbAllocator) -> KernelResult<AcVec<Conjunct>> {
    let mut conjuncts = AcVec::new_in(allocator.clone());
    let Some(root) = root_of(program) else {
        return Ok(conjuncts);
    };
    // several calls that draw keep the order of the rows over the whole tree
    let is_drawing = program.order().calls().len() > 1;
    let is_site_or_held = |at: u16| {
        let instr = program.instrs().get(at as usize);
        instr.is_some_and(|instr| instr.site.is_some() || instr.is_held)
    };
    let mut index = 0;
    for_each_conjunct(
        program,
        root,
        allocator,
        |at| is_drawing || is_site_or_held(at),
        |at| {
            let instr = program.instr(at as usize)?;
            let Reads {
                is_volatile,
                column,
                max_column,
                columns_mask,
                reads_high_column,
            } = Reads::of(program, at, allocator)?;
            let width = column
                .map(|(_, ty)| {
                    if ty.is_variable() {
                        16u8
                    } else {
                        ty.vector_width().unwrap_or(8).min(32) as u8
                    }
                })
                .unwrap_or(8);
            let mut traits = Traits {
                is_movable: index < MAX_NAMED && !is_volatile && !instr.can_fail,
                is_narrowing: is_volatile || instr.can_fail || instr.work > BLENDED_WORK,
                width,
            };
            let place = conjuncts.len();
            let bound = detect_bound(program, place, at, traits)?;
            let direct = detect_direct(program, at, traits, bound)?;
            if matches!(direct, Some(DirectPred::VarcharNull { .. })) {
                traits.is_narrowing = false;
            }
            conjuncts.push(Conjunct {
                instr: at,
                index,
                traits,
                can_fail: instr.can_fail,
                is_volatile,
                column,
                max_column,
                columns_mask,
                reads_high_column,
                bound,
                direct,
            })?;
            for_each_conjunct(
                program,
                at,
                allocator,
                |_| false,
                |_| {
                    index += 1;
                    Ok(())
                },
            )
        },
    )?;
    group_bounds(&mut conjuncts);
    Ok(conjuncts)
}

/// Recognizes a movable single-column range bound whose shared operand is already held.
fn detect_bound(
    program: &Program,
    place: usize,
    instr_at: u16,
    traits: Traits,
) -> KernelResult<Option<RangeBound>> {
    if place >= MAX_NAMED || !traits.is_movable {
        return Ok(None);
    }
    let instr = program.instr(instr_at as usize)?;
    if instr.site.is_some() {
        return Ok(None);
    }
    let Op::Kernel(kernel) = instr.op else {
        return Ok(None);
    };
    let Some(spec) = ranges::bound_spec(kernel.run) else {
        return Ok(None);
    };
    if spec.test == Test::NotEqual {
        return Ok(None);
    }
    let args = program.args(instr);
    if args.len() != 2 {
        return Ok(None);
    }
    let column_instr = args[spec.column];
    let shared_instr = args[1 - spec.column];
    let col = program.instr(column_instr as usize)?;
    let Op::Column { index: column } = col.op else {
        return Ok(None);
    };
    if !program.instr(shared_instr as usize)?.is_held {
        return Ok(None);
    }
    Ok(Some(RangeBound {
        spec,
        column,
        col_ty: col.ty,
        column_instr,
        shared_instr,
        group_mask: 0,
    }))
}

/// Recognizes a single-column infallible non-volatile predicate eligible for direct bitmask /
/// in-place sparse evaluation.
fn detect_direct(
    program: &Program,
    instr_at: u16,
    traits: Traits,
    bound: Option<RangeBound>,
) -> KernelResult<Option<DirectPred>> {
    if !traits.is_movable {
        return Ok(None);
    }
    let instr = program.instr(instr_at as usize)?;
    if instr.site.is_some() {
        return Ok(None);
    }
    if let Some(bound) = bound {
        if !matches!(
            bound.spec.stored(),
            ranges::StoredKind::Float | ranges::StoredKind::Double
        ) {
            return Ok(Some(DirectPred::Range {
                spec: bound.spec,
                column: bound.column,
                col_ty: bound.col_ty,
                shared_instr: bound.shared_instr,
            }));
        }
        return Ok(None);
    }
    match instr.op {
        Op::Kernel(kernel) => {
            if let Some(spec) = ranges::bound_spec(kernel.run) {
                if !matches!(
                    spec.stored(),
                    ranges::StoredKind::Float | ranges::StoredKind::Double
                ) {
                    let args = program.args(instr);
                    if args.len() == 2 {
                        let col = program.instr(args[spec.column] as usize)?;
                        let shared_instr = args[1 - spec.column];
                        if let Op::Column { index: column } = col.op {
                            if program.instr(shared_instr as usize)?.is_held {
                                return Ok(Some(DirectPred::Range {
                                    spec,
                                    column,
                                    col_ty: col.ty,
                                    shared_instr,
                                }));
                            }
                        }
                    }
                }
                return Ok(None);
            }
            if let Role::DirectEq { width, is_negated } = kernel.role {
                let args = program.args(instr);
                if args.len() == 2 {
                    for col_side in 0..2 {
                        let col = program.instr(args[col_side] as usize)?;
                        let shared_instr = args[1 - col_side];
                        let shared = program.instr(shared_instr as usize)?;
                        if let Op::Column { index: column } = col.op {
                            if shared.is_held
                                && !col.ty.is_variable()
                                && col.ty.vector_width() == Some(width as usize)
                                && !shared.ty.is_variable()
                                && shared.ty.vector_width() == Some(width as usize)
                            {
                                return Ok(Some(DirectPred::SameEq {
                                    width,
                                    column,
                                    col_ty: col.ty,
                                    shared_instr,
                                    is_negated,
                                }));
                            }
                        }
                    }
                }
            }
            Ok(None)
        }
        Op::Prepared(preparer) if preparer.is_varchar_null => {
            if let Some(key) = preparer.column {
                let args = program.args(instr);
                if let Some(&col_at) = args.get(key as usize) {
                    let col = program.instr(col_at as usize)?;
                    if let Op::Column { index: column } = col.op {
                        if col.ty == SqlType::VARCHAR {
                            return Ok(Some(DirectPred::VarcharNull {
                                column,
                                is_negated: instr.flags & flags::NEGATED != 0,
                            }));
                        }
                    }
                }
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

/// Groups mergeable bounds on the same column and stored type within each contiguous movable
/// segment (never crossing an immovable barrier such as a fallible or volatile predicate).
fn group_bounds(conjuncts: &mut [Conjunct]) {
    let mut start = 0;
    while start < conjuncts.len() {
        if !conjuncts[start].traits.is_movable {
            start += 1;
            continue;
        }
        let mut end = start + 1;
        while end < conjuncts.len() && conjuncts[end].traits.is_movable {
            end += 1;
        }
        for i in start..end {
            let Some(first) = conjuncts[i].bound else {
                continue;
            };
            if first.group_mask != 0 {
                continue;
            }
            let mut members = [0usize; MAX_MERGED_GROUP];
            let mut count = 0;
            for (j, conjunct) in conjuncts.iter().enumerate().take(end).skip(i) {
                if let Some(other) = conjunct.bound {
                    if other.group_mask == 0
                        && other.column == first.column
                        && other.spec.stored() == first.spec.stored()
                    {
                        members[count] = j;
                        count += 1;
                        if count == MAX_MERGED_GROUP {
                            break;
                        }
                    }
                }
            }
            if count >= 2 {
                let mut mask = 0u64;
                for &m in &members[..count] {
                    mask |= 1u64 << m;
                }
                for &m in &members[..count] {
                    if let Some(bound) = &mut conjuncts[m].bound {
                        bound.group_mask = mask;
                    }
                }
            }
        }
        start = end;
    }
}

/// Writes what conjunct `at` of the program of `batch` is for each of its rows to `target`.
///
/// # Safety
/// As for [`Evaluator::evaluate`].
pub unsafe fn test(
    at: usize,
    evaluator: &mut Evaluator,
    batch: &Batch,
    memory: &mut Memory,
    target: &mut [Outcome],
) -> KernelResult<()> {
    let conjunct = conjunct(batch.program.conjuncts(), at)?;
    evaluator.clear_selections();
    // SAFETY: forwarded to the caller.
    unsafe { evaluator.evaluate_on(conjunct.instr, SelId::All, batch, memory) }?;
    let values = memory.vector(conjunct.instr)?.per_row::<u8>(batch.rows)?;
    for (row, outcome) in target.iter_mut().enumerate().take(batch.rows) {
        *outcome = if values.at(row) == 1 {
            Outcome::Holds
        } else {
            Outcome::Drops
        };
    }
    for error in memory.failures.records() {
        if let Some(outcome) = target.get_mut(error.row as usize) {
            *outcome = Outcome::Fails;
        }
    }
    Ok(())
}

/// Writes the rows of `batch` that pass the filter of its program to the start of `target`, a
/// slot for each row, and returns how many there are. Of what is `known`, the first row of the
/// batch counts as `first`. Only the rows of `candidates` can pass, or all without any. A conjunct
/// of `proven`, a bit for each of the first 64, holds for each of them, and does not evaluate. The
/// rows from the first in `memory` that failed on are of no meaning.
///
/// # Safety
/// As for [`Evaluator::evaluate`].
pub unsafe fn select(
    adaptive: &mut Adaptive,
    known: Known,
    evaluator: &mut Evaluator,
    batch: &Batch,
    memory: &mut Memory,
    target: &mut [u32],
) -> KernelResult<usize> {
    let Known { proven, candidates, first } = known;
    let mode = rows::filter_mode();
    let conjuncts = batch.program.conjuncts();
    let rows = batch.rows;
    if batch.program.order().has_conditions() && rows > 0 {
        if candidates.is_some() {
            return Err(KernelError::invalid("a filter by row takes no candidates"));
        }
        // the conjuncts in the order of the query
        let root = arg_at(batch.program.roots(), 0)?;
        // SAFETY: forwarded to the caller.
        unsafe { evaluator.evaluate(root, batch, memory) }?;
        let root = memory.vector(root)?;
        if matches!(mode, FilterMode::CountOnly) {
            return rows::count(evaluator.tier(), root, Sel::All(rows));
        }
        return rows::select_from(evaluator.tier(), root, Sel::All(rows), first, target);
    }
    // a cell with an error makes the conjuncts fail that read it, and each row
    // raises the error of the first of them
    let is_written_order = batch.has_input_errors();
    let proven_mask = if proven == 0 {
        0
    } else {
        let places = (0..).zip(conjuncts);
        places.fold(0u64, |mask, (at, conjunct)| {
            let is_proven = is_proven(proven, conjunct) as u64;
            mask | is_proven.checked_shl(at).unwrap_or(0)
        })
    };
    let (merged_leaders, merged_followers) = if is_written_order {
        (0, 0)
    } else {
        active_bound_groups(conjuncts, batch, proven_mask)
    };
    let skipped = proven_mask | merged_followers;
    let timed = if is_written_order || rows == 0 {
        None
    } else {
        adaptive.next(skipped)
    };
    evaluator.clear_selections();
    let mut merged = memory.registers.merged(batch.program)?;
    let mut sel = SelId::All;
    let mut kept = Kept::All;
    let mut mask_words = [0u64; MAX_MASK_WORDS];
    let mut has_mask = false;
    let mut mask_count = rows;
    if let Some(candidates) = candidates {
        let count = candidates.count(rows);
        if count == 0 {
            rows::capture_empty_in_mode(mode, rows);
            return Ok(0);
        }
        if count * FEW < rows {
            sel = evaluator
                .narrow_with(|tier, buffer| candidates.select(tier, rows, count, buffer))?;
        } else if count < rows {
            if rows <= BATCH_ROWS {
                let full = rows / WORD;
                for (w, slot) in mask_words[..full].iter_mut().enumerate() {
                    *slot = candidates.word(w * WORD);
                }
                let rem = rows % WORD;
                if rem > 0 {
                    mask_words[full] = candidates.word(full * WORD) & first_rows(rem);
                }
                has_mask = true;
                mask_count = count;
            } else {
                let [left, _] = &mut merged;
                candidates.write(evaluator.tier(), rows, left)?;
                kept = Kept::Merged(0);
            }
        }
    }
    let mut remaining = 0usize;
    for (place, &at) in adaptive.order().iter().enumerate() {
        let at = if is_written_order { place } else { at as usize };
        let conjunct = conjunct(conjuncts, at)?;
        if is_proven(proven, conjunct) {
            continue;
        }
        let bit = 1u64.checked_shl(at as u32).unwrap_or(0);
        if merged_followers & bit != 0 {
            continue;
        }
        remaining += 1;
    }
    let mut sample: Option<Sample> = None;
    for (place, &at) in adaptive.order().iter().enumerate() {
        let at = if is_written_order { place } else { at as usize };
        let conjunct = conjunct(conjuncts, at)?;
        if is_proven(proven, conjunct) {
            continue;
        }
        let bit = 1u64.checked_shl(at as u32).unwrap_or(0);
        if merged_followers & bit != 0 {
            continue;
        }
        remaining -= 1;
        let instr = conjunct.instr;
        let is_narrowing = conjunct.traits.is_narrowing || batch.is_fallible(instr);
        if is_narrowing {
            if has_mask {
                if mask_count < rows {
                    sel = evaluator.narrow_with(|tier, buffer| {
                        rows::select_mask_words(tier, &mask_words, rows, mask_count, buffer)
                    })?;
                    sel = evaluator.compact_selection(sel)?;
                }
                has_mask = false;
                kept = Kept::All;
            } else if !matches!(kept, Kept::All) {
                let left = kept.rows(&merged, memory)?;
                sel = evaluator.narrow(sel, rows, left)?;
                kept = Kept::All;
                debug_assert!(!evaluator.sel(sel, rows)?.is_empty());
                sel = evaluator.compact_selection(sel)?;
            }
        }
        let is_merged = merged_leaders & bit != 0;
        let can_try_direct = !is_written_order
            && rows > 0
            && rows <= BATCH_ROWS
            && matches!(kept, Kept::All)
            && !batch.has_ready_dict_table(instr);
        if can_try_direct {
            let direct_op = if is_merged {
                let group_mask = conjunct.bound.map_or(0, |b| b.group_mask);
                let members = bit | (group_mask & merged_followers);
                resolve_direct_merged(conjuncts, members, batch, memory)?
            } else if let Some(pred) = conjunct.direct {
                resolve_direct_pred(pred, batch, memory)?
            } else {
                None
            };
            if let Some(op) = direct_op {
                let is_timed = timed == Some(place);
                let preserve_before = timed.is_some_and(|t| t > place);
                match sel {
                    SelId::All => {
                        let before_mask = (has_mask && preserve_before).then_some(mask_words);
                        let start = is_timed.then(Instant::now);
                        // SAFETY: `resolve_direct_*` validated every pointer, alignment, and bound.
                        let (new_count, own_kept) = unsafe {
                            eval_direct_dense(
                                evaluator.tier(),
                                op,
                                rows,
                                has_mask,
                                is_timed,
                                &mut mask_words,
                            )
                        };
                        if let Some(start) = start {
                            let nanos = start.elapsed().as_nanos() as u64;
                            sample = Some(Sample { rows, kept: own_kept, nanos });
                        }
                        if new_count == 0 {
                            let before_sel = if let Some(prev_words) = before_mask {
                                evaluator.narrow_with(|tier, buf| {
                                    rows::select_mask_words(
                                        tier,
                                        &prev_words,
                                        rows,
                                        mask_count,
                                        buf,
                                    )
                                })?
                            } else {
                                SelId::All
                            };
                            // SAFETY: forwarded to the caller.
                            return unsafe {
                                exit_empty(
                                    adaptive,
                                    &mut sample,
                                    timed,
                                    place + 1,
                                    before_sel,
                                    rows,
                                    mode,
                                    conjuncts,
                                    merged_leaders,
                                    merged_followers,
                                    evaluator,
                                    batch,
                                    memory,
                                )
                            };
                        }
                        if new_count == rows {
                            has_mask = false;
                            mask_count = rows;
                        } else if remaining > 0 && new_count * SPARSE_NARROW <= rows {
                            sel = evaluator.narrow_with(|tier, buf| {
                                rows::select_mask_words(tier, &mask_words, rows, new_count, buf)
                            })?;
                            sel = evaluator.compact_selection(sel)?;
                            has_mask = false;
                        } else {
                            has_mask = true;
                            mask_count = new_count;
                        }
                        continue;
                    }
                    SelId::Pool(pool_id) => {
                        let before_len = evaluator.sel(sel, rows)?.len();
                        let start = is_timed.then(Instant::now);
                        let (new_sel, new_count) = if preserve_before {
                            let mut kept_n = 0usize;
                            let next = evaluator.narrow_from_pool(pool_id, |src, dst| {
                                dst.reserve(src.len())?;
                                // SAFETY: `resolve_direct_*` validated bounds for all `row < rows`.
                                kept_n = unsafe { eval_direct_sparse_copy(op, src, dst) };
                                Ok(())
                            })?;
                            (next, kept_n)
                        } else {
                            let buf = evaluator.sel_mut(pool_id)?;
                            // SAFETY: `resolve_direct_*` validated bounds for all `row < rows`.
                            let kept_n = unsafe { eval_direct_sparse_in_place(op, buf) };
                            (sel, kept_n)
                        };
                        if let Some(start) = start {
                            let nanos = start.elapsed().as_nanos() as u64;
                            sample = Some(Sample { rows: before_len, kept: new_count, nanos });
                        }
                        if new_count == 0 {
                            // SAFETY: forwarded to the caller.
                            return unsafe {
                                exit_empty(
                                    adaptive,
                                    &mut sample,
                                    timed,
                                    place + 1,
                                    sel,
                                    rows,
                                    mode,
                                    conjuncts,
                                    merged_leaders,
                                    merged_followers,
                                    evaluator,
                                    batch,
                                    memory,
                                )
                            };
                        }
                        if preserve_before {
                            sel = evaluator.compact_selection(new_sel)?;
                        }
                        continue;
                    }
                }
            }
        }
        if has_mask {
            flush_mask(
                evaluator,
                rows,
                &mask_words,
                mask_count,
                &mut sel,
                &mut kept,
                &mut merged,
                &mut has_mask,
            )?;
        }
        let kept_count: Option<usize> = if is_merged {
            let group_mask = conjunct.bound.map_or(0, |b| b.group_mask);
            let members = bit | (group_mask & merged_followers);
            let start = (timed == Some(place)).then(Instant::now);
            // SAFETY: forwarded to the caller.
            let merged_out =
                unsafe { evaluate_merged(conjuncts, members, sel, evaluator, batch, memory) }?;
            match merged_out {
                Some(out_instr) => {
                    let timed_kept = if let Some(start) = start {
                        let nanos = start.elapsed().as_nanos() as u64;
                        let own_kept = evaluator.count(sel, rows, memory.vector(out_instr)?)?;
                        sample = Some(Sample {
                            rows: evaluator.sel(sel, rows)?.len(),
                            kept: own_kept,
                            nanos,
                        });
                        Some(own_kept)
                    } else {
                        None
                    };
                    merge_result(
                        evaluator,
                        sel,
                        rows,
                        out_instr,
                        remaining > 0,
                        timed_kept,
                        &mut kept,
                        &mut merged,
                        memory,
                    )?
                }
                None => {
                    // Fallback when a runtime bound cannot fold (e.g. `DOUBLE >= NaN`).
                    // SAFETY: forwarded to the caller.
                    let (member_instrs, member_count) = unsafe {
                        evaluate_merged_fallback(conjuncts, members, sel, evaluator, batch, memory)
                    }?;
                    let timed_kept = if let Some(start) = start {
                        let nanos = start.elapsed().as_nanos() as u64;
                        let sel_rows = evaluator.sel(sel, rows)?;
                        let own_kept =
                            count_all_true(sel_rows, &member_instrs[..member_count], rows, memory)?;
                        sample = Some(Sample { rows: sel_rows.len(), kept: own_kept, nanos });
                        Some(own_kept)
                    } else {
                        None
                    };
                    if remaining > 0 && matches!(sel, SelId::All) {
                        let mut last_count = evaluator.sel(sel, rows)?.len();
                        for (idx, &member_instr) in member_instrs[..member_count].iter().enumerate()
                        {
                            if idx + 1 == member_count {
                                last_count = merge_and_count_into_kept(
                                    evaluator.tier(),
                                    rows,
                                    member_instr,
                                    &mut kept,
                                    &mut merged,
                                    memory,
                                )?;
                            } else {
                                merge_into_kept(
                                    evaluator.tier(),
                                    rows,
                                    member_instr,
                                    &mut kept,
                                    &mut merged,
                                    memory,
                                )?;
                            }
                        }
                        Some(last_count)
                    } else {
                        let was_all = matches!(kept, Kept::All);
                        for &member_instr in &member_instrs[..member_count] {
                            merge_into_kept(
                                evaluator.tier(),
                                rows,
                                member_instr,
                                &mut kept,
                                &mut merged,
                                memory,
                            )?;
                        }
                        if remaining > 0 {
                            Some(if was_all {
                                match timed_kept {
                                    Some(n) => n,
                                    None => {
                                        evaluator.count(sel, rows, kept.rows(&merged, memory)?)?
                                    }
                                }
                            } else {
                                evaluator.count(sel, rows, kept.rows(&merged, memory)?)?
                            })
                        } else {
                            None
                        }
                    }
                }
            }
        } else {
            let timed_kept = if timed == Some(place) {
                // SAFETY: forwarded to the caller.
                let s = unsafe { time(evaluator, instr, sel, batch, memory) }?;
                let own_kept = s.kept;
                sample = Some(s);
                Some(own_kept)
            } else {
                // SAFETY: forwarded to the caller.
                unsafe { evaluator.evaluate_on(instr, sel, batch, memory) }?;
                None
            };
            merge_result(
                evaluator,
                sel,
                rows,
                instr,
                remaining > 0,
                timed_kept,
                &mut kept,
                &mut merged,
                memory,
            )?
        };
        if let Some(kept_count) = kept_count {
            let sel_len = evaluator.sel(sel, rows)?.len();
            if kept_count == 0 {
                // SAFETY: forwarded to the caller.
                return unsafe {
                    exit_empty(
                        adaptive,
                        &mut sample,
                        timed,
                        place + 1,
                        sel,
                        rows,
                        mode,
                        conjuncts,
                        merged_leaders,
                        merged_followers,
                        evaluator,
                        batch,
                        memory,
                    )
                };
            }
            if kept_count == sel_len {
                kept = Kept::All;
            } else if matches!(sel, SelId::Pool(_)) || kept_count * SPARSE_NARROW <= rows {
                let left = kept.rows(&merged, memory)?;
                sel = evaluator.narrow(sel, rows, left)?;
                sel = evaluator.compact_selection(sel)?;
                kept = Kept::All;
            }
        }
    }
    if let Some(sample) = sample {
        adaptive.record(sample.rows, sample.kept, sample.nanos);
    }
    if has_mask {
        return rows::emit_mask_words(
            evaluator.tier(),
            &mask_words,
            rows,
            mask_count,
            first,
            target,
            mode,
        );
    }
    let sel = evaluator.sel(sel, rows)?;
    if matches!(mode, FilterMode::CountOnly) {
        return match kept {
            Kept::All => Ok(sel.len()),
            _ => rows::count(evaluator.tier(), kept.rows(&merged, memory)?, sel),
        };
    }
    match kept {
        // no conjunct had anything to drop
        Kept::All => rows::copy_from_in_mode(sel, first, target, mode),
        _ => rows::select_from(
            evaluator.tier(),
            kept.rows(&merged, memory)?,
            sel,
            first,
            target,
        ),
    }
}

impl Kept {
    fn rows<'a>(self, merged: &'a [Vector; 2], memory: &'a Memory) -> KernelResult<&'a Vector> {
        match self {
            Kept::All => Err(KernelError::invalid("no conjunct evaluated")),
            Kept::Instr(instr) => memory.vector(instr),
            Kept::Merged(at) => merged
                .get(at)
                .ok_or_else(|| KernelError::invalid("no rows to merge")),
        }
    }
}

fn conjunct(conjuncts: &[Conjunct], at: usize) -> KernelResult<&Conjunct> {
    conjuncts
        .get(at)
        .ok_or_else(|| KernelError::invalid(format!("no conjunct {at}")))
}

/// What a conjunct took for `rows` rows, of which it keeps `kept`.
struct Sample {
    rows: usize,
    kept: usize,
    nanos: u64,
}

/// Evaluates `instr` for the rows `sel`, and times it.
///
/// # Safety
/// As for [`Evaluator::evaluate`].
unsafe fn time(
    evaluator: &mut Evaluator,
    instr: u16,
    sel: SelId,
    batch: &Batch,
    memory: &mut Memory,
) -> KernelResult<Sample> {
    let start = Instant::now();
    // SAFETY: forwarded to the caller.
    unsafe { evaluator.evaluate_on(instr, sel, batch, memory) }?;
    let nanos = start.elapsed().as_nanos() as u64;
    Ok(Sample {
        rows: evaluator.sel(sel, batch.rows)?.len(),
        kept: evaluator.count(sel, batch.rows, memory.vector(instr)?)?,
        nanos,
    })
}

/// Computes `(merged_leaders, merged_followers)` bitmasks for the current batch after removing
/// already-proven conjuncts and any conjunct with a ready dictionary lookup table.
fn active_bound_groups(conjuncts: &[Conjunct], batch: &Batch, proven_mask: u64) -> (u64, u64) {
    let mut leaders = 0u64;
    let mut followers = 0u64;
    let mut visited = 0u64;
    for (at, c) in conjuncts.iter().enumerate() {
        let Some(bound) = c.bound else {
            continue;
        };
        if bound.group_mask == 0 || (visited & (1u64 << at)) != 0 {
            continue;
        }
        visited |= bound.group_mask;
        let mut active = bound.group_mask & !proven_mask;
        if let (Some(tables), Some(sites), Some(desc)) = (
            batch.dict_keyed,
            batch.program.found_dict_sites(),
            batch.columns.get(bound.column as usize),
        ) {
            if desc.layout == input::layout::DICT {
                let mut bits = active;
                while bits != 0 {
                    let m = bits.trailing_zeros() as usize;
                    bits &= bits - 1;
                    if let Some(member) = conjuncts.get(m) {
                        let has_ready_dict = sites
                            .of_instr(member.instr)
                            .and_then(|(index, _)| keyed::dict_ready(tables, index))
                            .is_some_and(|table| table.matches_desc(desc));
                        if has_ready_dict {
                            active &= !(1u64 << m);
                        }
                    }
                }
            }
        }
        if active.count_ones() >= 2 {
            let leader = active.trailing_zeros();
            leaders |= 1u64 << leader;
            followers |= active & !(1u64 << leader);
        }
    }
    (leaders, followers)
}

/// Counts rows in `sel` where every BOOLEAN instruction in `instrs` holds (`== 1`), measuring
/// a fallback merged group's own selectivity without mixing in earlier conjuncts from `kept`.
fn count_all_true(sel: Sel, instrs: &[u16], rows: usize, memory: &Memory) -> KernelResult<usize> {
    let mut views = [None; MAX_MERGED_GROUP];
    for (slot, &instr) in views.iter_mut().zip(instrs) {
        *slot = Some(memory.vector(instr)?.per_row::<u8>(rows)?);
    }
    let active = &views[..instrs.len()];
    let mut count = 0usize;
    sel.for_each(|row| {
        if active.iter().all(|v| v.is_some_and(|v| v.at(row) == 1)) {
            count += 1;
        }
    });
    Ok(count)
}

/// Merges the BOOLEAN vector of `instr` into `kept`.
fn merge_into_kept(
    tier: Tier,
    rows: usize,
    instr: u16,
    kept: &mut Kept,
    merged: &mut [Vector; 2],
    memory: &Memory,
) -> KernelResult<()> {
    let [first, second] = merged;
    let (left, out, to) = match *kept {
        Kept::All => {
            *kept = Kept::Instr(instr);
            return Ok(());
        }
        Kept::Instr(left) => (memory.vector(left)?, first, 0),
        Kept::Merged(0) => (&*first, second, 1),
        Kept::Merged(_) => (&*second, first, 0),
    };
    let right = memory.vector(instr)?;
    rows::logic(tier, true, rows, left, right, out)?;
    *kept = Kept::Merged(to);
    Ok(())
}

/// Merges `instr` into `kept` over `Sel::All(rows)` and returns the count of true rows in one pass.
fn merge_and_count_into_kept(
    tier: Tier,
    rows: usize,
    instr: u16,
    kept: &mut Kept,
    merged: &mut [Vector; 2],
    memory: &Memory,
) -> KernelResult<usize> {
    let [first, second] = merged;
    let (left, out, to) = match *kept {
        Kept::All => {
            *kept = Kept::Instr(instr);
            return rows::count(tier, memory.vector(instr)?, Sel::All(rows));
        }
        Kept::Instr(left) => (memory.vector(left)?, first, 0),
        Kept::Merged(0) => (&*first, second, 1),
        Kept::Merged(_) => (&*second, first, 0),
    };
    let right = memory.vector(instr)?;
    let count = rows::and_count(tier, rows, left, right, out)?;
    *kept = Kept::Merged(to);
    Ok(count)
}

/// Merges a single evaluated conjunct `instr` into `kept` and, when `needs_count`, returns the
/// surviving row count on `sel`.
#[allow(clippy::too_many_arguments)]
fn merge_result(
    evaluator: &Evaluator,
    sel: SelId,
    rows: usize,
    instr: u16,
    needs_count: bool,
    timed_kept: Option<usize>,
    kept: &mut Kept,
    merged: &mut [Vector; 2],
    memory: &Memory,
) -> KernelResult<Option<usize>> {
    if !needs_count {
        merge_into_kept(evaluator.tier(), rows, instr, kept, merged, memory)?;
        return Ok(None);
    }
    if matches!(*kept, Kept::All) {
        *kept = Kept::Instr(instr);
        let count = match timed_kept {
            Some(n) => n,
            None => evaluator.count(sel, rows, memory.vector(instr)?)?,
        };
        return Ok(Some(count));
    }
    let count = if matches!(sel, SelId::All) {
        merge_and_count_into_kept(evaluator.tier(), rows, instr, kept, merged, memory)?
    } else {
        merge_into_kept(evaluator.tier(), rows, instr, kept, merged, memory)?;
        evaluator.count(sel, rows, kept.rows(merged, memory)?)?
    };
    Ok(Some(count))
}

/// Records any active sample (or probes an unreached timed conjunct at or after `unreached_from`)
/// and terminates an empty filter batch cleanly.
///
/// # Safety
/// As for [`Evaluator::evaluate`].
#[allow(clippy::too_many_arguments)]
unsafe fn exit_empty(
    adaptive: &mut Adaptive,
    sample: &mut Option<Sample>,
    timed: Option<usize>,
    unreached_from: usize,
    before_sel: SelId,
    rows: usize,
    mode: FilterMode,
    conjuncts: &[Conjunct],
    merged_leaders: u64,
    merged_followers: u64,
    evaluator: &mut Evaluator,
    batch: &Batch,
    memory: &mut Memory,
) -> KernelResult<usize> {
    if let Some(sample) = sample.take() {
        adaptive.record(sample.rows, sample.kept, sample.nanos);
    } else {
        let unreached = timed
            .filter(|&timed| timed >= unreached_from)
            .and_then(|timed| adaptive.order().get(timed))
            .copied()
            .and_then(|at| {
                let at = at as usize;
                conjuncts.get(at).map(|c| (at, c))
            });
        if let Some((unreached_at, conjunct)) = unreached {
            let probed = evaluator.head(before_sel, rows, PROBED_ROWS)?;
            let unreached_bit = 1u64.checked_shl(unreached_at as u32).unwrap_or(0);
            let members = if merged_leaders & unreached_bit != 0 {
                conjunct
                    .bound
                    .map(|b| unreached_bit | (b.group_mask & merged_followers))
            } else {
                None
            };
            let sample = match members {
                Some(members) => {
                    // SAFETY: forwarded to the caller.
                    unsafe { time_merged(conjuncts, members, probed, evaluator, batch, memory) }?
                }
                None => {
                    // SAFETY: forwarded to the caller.
                    unsafe { time(evaluator, conjunct.instr, probed, batch, memory) }?
                }
            };
            adaptive.record(sample.rows, sample.kept, sample.nanos);
        }
    }
    rows::capture_empty_in_mode(mode, rows);
    Ok(0)
}

/// Evaluates all bounds in `members` (same column and stored type) in one range test, writing
/// the BOOLEAN result into the pinned register of the highest-numbered member instruction.
/// Returns `Ok(None)` when a runtime bound cannot fold into a single range (e.g. `DOUBLE >= NaN`).
///
/// # Safety
/// As for [`Evaluator::evaluate`].
unsafe fn evaluate_merged(
    conjuncts: &[Conjunct],
    members: u64,
    sel: SelId,
    evaluator: &mut Evaluator,
    batch: &Batch,
    memory: &mut Memory,
) -> KernelResult<Option<u16>> {
    let mut specs = [None; MAX_MERGED_GROUP];
    let mut count = 0usize;
    let mut col_instr = 0u16;
    let mut out_instr = 0u16;
    let mut stored = None;
    let mut bits = members;
    while bits != 0 {
        let m = bits.trailing_zeros() as usize;
        bits &= bits - 1;
        let c = conjunct(conjuncts, m)?;
        let bound = c
            .bound
            .ok_or_else(|| KernelError::invalid("merged conjunct has no range bound"))?;
        if count == 0 {
            col_instr = bound.column_instr;
            stored = Some(bound.spec.stored());
        }
        out_instr = out_instr.max(c.instr);
        specs[count] = Some((bound.spec, bound.shared_instr));
        count += 1;
    }
    let stored = stored.ok_or_else(|| KernelError::invalid("empty merged bound group"))?;
    // Load the column once for the whole group; every `shared_instr` is already held.
    // SAFETY: forwarded to the caller.
    unsafe { evaluator.evaluate_on(col_instr, sel, batch, memory) }?;
    let Memory { registers, texts, failures, .. } = memory;
    let sel_rows = evaluator.sel(sel, batch.rows)?;
    let cx = Cx {
        tier: evaluator.tier(),
        rows: batch.rows,
        sel: sel_rows,
        failures,
        ty: SqlType::BOOLEAN,
        imms: &[],
        services: batch.services,
        texts: Some(texts),
    };
    let (before, out) = registers::split_at(&mut registers.vectors, out_instr)?;
    let column = registers::vector(before, col_instr)?;
    let first_spec = specs[0]
        .ok_or_else(|| KernelError::invalid("empty merged bound group"))?
        .0;
    let mut bounds_buf = [(first_spec, column); MAX_MERGED_GROUP];
    for (slot, entry) in bounds_buf.iter_mut().zip(specs[..count].iter()) {
        let (spec, shared_instr) = entry.ok_or_else(|| KernelError::invalid("missing bound"))?;
        *slot = (spec, registers::vector(before, shared_instr)?);
    }
    out.begin_write();
    if ranges::test_merged(&cx, column, stored, &bounds_buf[..count], out)? {
        Ok(Some(out_instr))
    } else {
        Ok(None)
    }
}

/// Evaluates each conjunct in `members` individually as a fallback when a runtime bound cannot
/// fold into one range, returning `(member_instrs, member_count)`.
///
/// # Safety
/// As for [`Evaluator::evaluate`].
unsafe fn evaluate_merged_fallback(
    conjuncts: &[Conjunct],
    members: u64,
    sel: SelId,
    evaluator: &mut Evaluator,
    batch: &Batch,
    memory: &mut Memory,
) -> KernelResult<([u16; MAX_MERGED_GROUP], usize)> {
    let mut member_instrs = [0u16; MAX_MERGED_GROUP];
    let mut member_count = 0usize;
    let mut bits = members;
    while bits != 0 {
        let m = bits.trailing_zeros() as usize;
        bits &= bits - 1;
        let member_instr = conjunct(conjuncts, m)?.instr;
        // SAFETY: forwarded to the caller.
        unsafe { evaluator.evaluate_on(member_instr, sel, batch, memory) }?;
        member_instrs[member_count] = member_instr;
        member_count += 1;
    }
    Ok((member_instrs, member_count))
}

/// Times a merged group on `sel`, falling back to evaluating every member individually when a
/// runtime bound cannot fold.
///
/// # Safety
/// As for [`Evaluator::evaluate`].
unsafe fn time_merged(
    conjuncts: &[Conjunct],
    members: u64,
    sel: SelId,
    evaluator: &mut Evaluator,
    batch: &Batch,
    memory: &mut Memory,
) -> KernelResult<Sample> {
    let start = Instant::now();
    // SAFETY: forwarded to the caller.
    if let Some(out_instr) =
        unsafe { evaluate_merged(conjuncts, members, sel, evaluator, batch, memory) }?
    {
        let nanos = start.elapsed().as_nanos() as u64;
        return Ok(Sample {
            rows: evaluator.sel(sel, batch.rows)?.len(),
            kept: evaluator.count(sel, batch.rows, memory.vector(out_instr)?)?,
            nanos,
        });
    }
    // SAFETY: forwarded to the caller.
    let (member_instrs, member_count) =
        unsafe { evaluate_merged_fallback(conjuncts, members, sel, evaluator, batch, memory) }?;
    let nanos = start.elapsed().as_nanos() as u64;
    let sel_rows = evaluator.sel(sel, batch.rows)?;
    let kept = count_all_true(sel_rows, &member_instrs[..member_count], batch.rows, memory)?;
    Ok(Sample { rows: sel_rows.len(), kept, nanos })
}

/// Whether every operand of the ANDs in `conjunct` is in `proven`.
fn is_proven(proven: u64, conjunct: &Conjunct) -> bool {
    conjunct.bit().is_some_and(|bit| proven & bit != 0)
}

/// Validated runtime column pointer and resolved test ready for direct evaluation.
#[derive(Copy, Clone)]
enum DirectOp {
    Always(bool),
    I8 {
        ptr: *const i8,
        test: DirectIntTest<i8>,
    },
    I16 {
        ptr: *const i16,
        test: DirectIntTest<i16>,
    },
    I32 {
        ptr: *const i32,
        test: DirectIntTest<i32>,
    },
    I64 {
        ptr: *const i64,
        test: DirectIntTest<i64>,
    },
    VarcharNull {
        aux: *const u8,
        is_negated: bool,
    },
}

/// Validates a forward contiguous (`identity_step == 1`, `index == 0`, `error_count == 0`)
/// fixed-width column descriptor for `rows` rows and returns its typed base pointer.
#[inline(always)]
fn direct_fixed_ptr<T>(desc: &ColumnDesc, col_ty: SqlType, rows: usize) -> Option<*const T> {
    let width = size_of::<T>();
    if desc.layout != input::layout::FIXED
        || desc.ty != col_ty.code()
        || desc.index != 0
        || desc.identity_step != 1
        || desc.identity_start < 0
        || desc.data == 0
        || desc.error_count != 0
    {
        return None;
    }
    let width_u64 = width as u64;
    let from = (desc.identity_start as u64).checked_mul(width_u64)?;
    let bytes = (rows as u64).checked_mul(width_u64)?;
    let end = from.checked_add(bytes)?;
    if end > desc.data_size {
        return None;
    }
    let ptr = desc.data.checked_add(from)?;
    ptr.checked_add(bytes)?;
    if !ptr.is_multiple_of(align_of::<T>() as u64) {
        return None;
    }
    Some(ptr as *const T)
}

/// Validates a forward contiguous `layout::VARCHAR` column descriptor's aux (`.i`) buffer for
/// `rows` rows without touching `.d` data.
#[inline(always)]
fn direct_varchar_aux_ptr(desc: &ColumnDesc, rows: usize) -> Option<*const u8> {
    const AUX_ENTRY_BYTES: u64 = 16;
    if !matches!(
        desc.layout,
        input::layout::VARCHAR | input::layout::VARCHAR_SLICE
    ) || desc.ty != SqlType::VARCHAR.code()
        || desc.index != 0
        || desc.identity_step != 1
        || desc.identity_start < 0
        || desc.aux == 0
        || desc.error_count != 0
    {
        return None;
    }
    let from = (desc.identity_start as u64).checked_mul(AUX_ENTRY_BYTES)?;
    let bytes = (rows as u64).checked_mul(AUX_ENTRY_BYTES)?;
    let end = from.checked_add(bytes)?;
    if end > desc.aux_size {
        return None;
    }
    let ptr = desc.aux.checked_add(from)?;
    ptr.checked_add(bytes)?;
    if !ptr.is_multiple_of(align_of::<u32>() as u64) {
        return None;
    }
    Some(ptr as *const u8)
}

#[inline(always)]
fn bind_direct_test(
    test: DirectTest,
    desc: &ColumnDesc,
    col_ty: SqlType,
    rows: usize,
) -> Option<DirectOp> {
    match test {
        DirectTest::I8(t) => {
            let ptr = direct_fixed_ptr::<i8>(desc, col_ty, rows)?;
            Some(match t {
                DirectIntTest::Always(v) => DirectOp::Always(v),
                other => DirectOp::I8 { ptr, test: other },
            })
        }
        DirectTest::I16(t) => {
            let ptr = direct_fixed_ptr::<i16>(desc, col_ty, rows)?;
            Some(match t {
                DirectIntTest::Always(v) => DirectOp::Always(v),
                other => DirectOp::I16 { ptr, test: other },
            })
        }
        DirectTest::I32(t) => {
            let ptr = direct_fixed_ptr::<i32>(desc, col_ty, rows)?;
            Some(match t {
                DirectIntTest::Always(v) => DirectOp::Always(v),
                other => DirectOp::I32 { ptr, test: other },
            })
        }
        DirectTest::I64(t) => {
            let ptr = direct_fixed_ptr::<i64>(desc, col_ty, rows)?;
            Some(match t {
                DirectIntTest::Always(v) => DirectOp::Always(v),
                other => DirectOp::I64 { ptr, test: other },
            })
        }
    }
}

fn resolve_direct_pred(
    pred: DirectPred,
    batch: &Batch,
    memory: &Memory,
) -> KernelResult<Option<DirectOp>> {
    match pred {
        DirectPred::Range { spec, column, col_ty, shared_instr } => {
            let Some(desc) = batch.columns.get(column as usize) else {
                return Ok(None);
            };
            let shared_vec = memory.vector(shared_instr)?;
            let Some(test) = ranges::direct_test(spec, shared_vec)? else {
                return Ok(None);
            };
            Ok(bind_direct_test(test, desc, col_ty, batch.rows))
        }
        DirectPred::SameEq { width, column, col_ty, shared_instr, is_negated } => {
            let Some(desc) = batch.columns.get(column as usize) else {
                return Ok(None);
            };
            let shared_vec = memory.vector(shared_instr)?;
            if !shared_vec.is_scalar() {
                return Ok(None);
            }
            let test = match width {
                1 => {
                    let v = shared_vec.first::<i8>()?;
                    DirectTest::I8(if is_negated {
                        DirectIntTest::Ne(v)
                    } else {
                        DirectIntTest::Eq(v)
                    })
                }
                2 => {
                    let v = shared_vec.first::<i16>()?;
                    DirectTest::I16(if is_negated {
                        DirectIntTest::Ne(v)
                    } else {
                        DirectIntTest::Eq(v)
                    })
                }
                4 => {
                    let v = shared_vec.first::<i32>()?;
                    DirectTest::I32(if is_negated {
                        DirectIntTest::Ne(v)
                    } else {
                        DirectIntTest::Eq(v)
                    })
                }
                8 => {
                    let v = shared_vec.first::<i64>()?;
                    DirectTest::I64(if is_negated {
                        DirectIntTest::Ne(v)
                    } else {
                        DirectIntTest::Eq(v)
                    })
                }
                _ => return Ok(None),
            };
            Ok(bind_direct_test(test, desc, col_ty, batch.rows))
        }
        DirectPred::VarcharNull { column, is_negated } => {
            let Some(desc) = batch.columns.get(column as usize) else {
                return Ok(None);
            };
            let Some(aux) = direct_varchar_aux_ptr(desc, batch.rows) else {
                return Ok(None);
            };
            Ok(Some(DirectOp::VarcharNull { aux, is_negated }))
        }
    }
}

fn resolve_direct_merged(
    conjuncts: &[Conjunct],
    members: u64,
    batch: &Batch,
    memory: &Memory,
) -> KernelResult<Option<DirectOp>> {
    let mut specs = [None; MAX_MERGED_GROUP];
    let mut count = 0usize;
    let mut column = 0u32;
    let mut col_ty = SqlType::INT;
    let mut stored = None;
    let mut bits = members;
    while bits != 0 {
        let m = bits.trailing_zeros() as usize;
        bits &= bits - 1;
        let c = conjunct(conjuncts, m)?;
        let Some(bound) = c.bound else {
            return Ok(None);
        };
        if matches!(
            bound.spec.stored(),
            ranges::StoredKind::Float | ranges::StoredKind::Double
        ) {
            return Ok(None);
        }
        if count == 0 {
            column = bound.column;
            col_ty = bound.col_ty;
            stored = Some(bound.spec.stored());
        }
        specs[count] = Some((bound.spec, bound.shared_instr));
        count += 1;
    }
    let Some(stored) = stored else {
        return Ok(None);
    };
    let Some(desc) = batch.columns.get(column as usize) else {
        return Ok(None);
    };
    let first_spec = specs[0]
        .ok_or_else(|| KernelError::invalid("empty bound"))?
        .0;
    let first_vec = memory.vector(specs[0].unwrap().1)?;
    let mut bounds_buf = [(first_spec, first_vec); MAX_MERGED_GROUP];
    for (slot, entry) in bounds_buf.iter_mut().zip(specs[..count].iter()) {
        let (spec, shared_instr) = entry.ok_or_else(|| KernelError::invalid("missing bound"))?;
        *slot = (spec, memory.vector(shared_instr)?);
    }
    let Some(test) = ranges::direct_test_merged(stored, &bounds_buf[..count])? else {
        return Ok(None);
    };
    Ok(bind_direct_test(test, desc, col_ty, batch.rows))
}

#[allow(clippy::too_many_arguments)]
fn flush_mask(
    evaluator: &mut Evaluator,
    rows: usize,
    mask_words: &[u64; MAX_MASK_WORDS],
    mask_count: usize,
    sel: &mut SelId,
    kept: &mut Kept,
    merged: &mut [Vector; 2],
    has_mask: &mut bool,
) -> KernelResult<()> {
    *has_mask = false;
    if mask_count == rows {
        *sel = SelId::All;
        *kept = Kept::All;
        return Ok(());
    }
    if mask_count * FEW < rows {
        let narrowed = evaluator.narrow_with(|tier, buf| {
            rows::select_mask_words(tier, mask_words, rows, mask_count, buf)
        })?;
        *sel = evaluator.compact_selection(narrowed)?;
        *kept = Kept::All;
        return Ok(());
    }
    let [left, _] = merged;
    let target = left.dense::<u8>(rows)?;
    dispatch(evaluator.tier(), WriteMaskBooleans { mask_words, target });
    *sel = SelId::All;
    *kept = Kept::Merged(0);
    Ok(())
}

struct WriteMaskBooleans<'a> {
    mask_words: &'a [u64; MAX_MASK_WORDS],
    target: &'a mut [u8],
}

impl SimdTask for WriteMaskBooleans<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _: S) {
        let Self { mask_words, target } = self;
        let (chunks, tail) = target.as_chunks_mut::<64>();
        for (w, chunk) in chunks.iter_mut().enumerate() {
            *chunk = booleans(mask_words[w]);
        }
        if !tail.is_empty() {
            let word = mask_words[chunks.len()] & first_rows(tail.len());
            tail.copy_from_slice(&booleans(word)[..tail.len()]);
        }
    }
}

/// Extracts the 8-bit `VARCHAR_NULL` bitmask from 8 consecutive 16-byte VARCHAR aux entries.
///
/// # Safety
/// `p` points to at least `8 * 16 = 128` readable bytes.
#[inline(always)]
unsafe fn varchar_null_mask_8(p: *const u8) -> u64 {
    // SAFETY: caller guarantees 128 readable bytes at `p`.
    let lo = unsafe { (p as *const StdSimd<u64, 8>).read_unaligned() };
    let hi = unsafe { (p.add(64) as *const StdSimd<u64, 8>).read_unaligned() };
    let headers = simd_swizzle!(lo, hi, [0, 2, 4, 6, 8, 10, 12, 14]);
    (headers & StdSimd::splat(VARCHAR_NULL as u32 as u64))
        .simd_ne(StdSimd::splat(0))
        .to_bitmask()
}

/// Evaluates `op` directly over `0..rows` into 64-row bitmask `mask_words` (ANDing with existing
/// bits when `has_mask` is true), returning `(new_kept_count, own_kept_count)`.
///
/// # Safety
/// `op` pointers are aligned and valid for `rows` elements.
unsafe fn eval_direct_dense(
    tier: Tier,
    op: DirectOp,
    rows: usize,
    has_mask: bool,
    need_own_count: bool,
    mask_words: &mut [u64; MAX_MASK_WORDS],
) -> (usize, usize) {
    if let DirectOp::Always(val) = op {
        if !val {
            return (0, 0);
        }
        if has_mask {
            let full = rows / WORD;
            let rem = rows % WORD;
            let mut count = 0usize;
            for &w in &mask_words[..full] {
                count += w.count_ones() as usize;
            }
            if rem > 0 {
                count += (mask_words[full] & first_rows(rem)).count_ones() as usize;
            }
            return (count, rows);
        }
        return (rows, rows);
    }
    dispatch(
        tier,
        DirectDenseTask { op, rows, has_mask, need_own_count, mask_words },
    )
}

struct DirectDenseTask<'a> {
    op: DirectOp,
    rows: usize,
    has_mask: bool,
    need_own_count: bool,
    mask_words: &'a mut [u64; MAX_MASK_WORDS],
}

/// Direct fixed-width integer predicate evaluation shared across `i8`/`i16`/`i32`/`i64`.
trait DirectInt: Copy {
    const PREFETCH: bool = false;
    fn ne_mask_64<S: Simd>(simd: S, chunk: &[Self; 64], val: Self) -> u64;
    fn gt_mask_64(chunk: &[Self; 64], below: Self) -> u64;
    fn range_mask_64(chunk: &[Self; 64], start: Self, end: Self) -> u64;
    fn test_scalar(self, test: DirectIntTest<Self>) -> bool;
}

macro_rules! impl_direct_int {
    ($signed:ty, $unsigned:ty, $lanes:literal, $ne_mask:ident, $prefetch:expr) => {
        impl DirectInt for $signed {
            const PREFETCH: bool = $prefetch;

            #[inline(always)]
            fn ne_mask_64<S: Simd>(simd: S, chunk: &[Self; 64], val: Self) -> u64 {
                // SAFETY: `[$signed; 64]` and `[$unsigned; 64]` have identical layout.
                let uchunk = unsafe { &*(chunk as *const [Self; 64] as *const [$unsigned; 64]) };
                simd.$ne_mask(uchunk, val as $unsigned)
            }

            #[inline(always)]
            fn gt_mask_64(chunk: &[Self; 64], below: Self) -> u64 {
                let bound = StdSimd::<$signed, $lanes>::splat(below);
                let mut m = 0u64;
                for i in 0..(64 / $lanes) {
                    let v = StdSimd::<$signed, $lanes>::from_slice(&chunk[i * $lanes..]);
                    m |= v.simd_gt(bound).to_bitmask() << (i * $lanes);
                }
                m
            }

            #[inline(always)]
            fn range_mask_64(chunk: &[Self; 64], start: Self, end: Self) -> u64 {
                let s = StdSimd::<$signed, $lanes>::splat(start);
                let e = StdSimd::<$signed, $lanes>::splat(end);
                let mut m = 0u64;
                for i in 0..(64 / $lanes) {
                    let v = StdSimd::<$signed, $lanes>::from_slice(&chunk[i * $lanes..]);
                    m |= (v - s).simd_lt(e).to_bitmask() << (i * $lanes);
                }
                m
            }

            #[inline(always)]
            fn test_scalar(self, test: DirectIntTest<Self>) -> bool {
                match test {
                    DirectIntTest::Always(v) => v,
                    DirectIntTest::Eq(v) => self == v,
                    DirectIntTest::Ne(v) => self != v,
                    DirectIntTest::Gt { below, is_inside } => (self > below) == is_inside,
                    DirectIntTest::Range { start, end, is_inside } => {
                        (self.wrapping_sub(start) < end) == is_inside
                    }
                }
            }
        }
    };
}

impl_direct_int!(i8, u8, 32, ne_mask_u8_64, false);
impl_direct_int!(i16, u16, 16, ne_mask_u16_64, false);
impl_direct_int!(i32, u32, 8, ne_mask_u32_64, false);
impl_direct_int!(i64, u64, 4, ne_mask_u64_64, true);

#[inline(always)]
fn eval_int_word<T: DirectInt, S: Simd>(simd: S, chunk: &[T; 64], test: DirectIntTest<T>) -> u64 {
    match test {
        DirectIntTest::Always(v) => {
            if v {
                u64::MAX
            } else {
                0
            }
        }
        DirectIntTest::Eq(v) => !T::ne_mask_64(simd, chunk, v),
        DirectIntTest::Ne(v) => T::ne_mask_64(simd, chunk, v),
        DirectIntTest::Gt { below, is_inside } => {
            let m = T::gt_mask_64(chunk, below);
            if is_inside {
                m
            } else {
                !m
            }
        }
        DirectIntTest::Range { start, end, is_inside } => {
            let m = T::range_mask_64(chunk, start, end);
            if is_inside {
                m
            } else {
                !m
            }
        }
    }
}

#[inline(always)]
fn eval_int_tail<T: DirectInt>(tail: &[T], test: DirectIntTest<T>) -> u64 {
    let mut bits = 0u64;
    for (k, &v) in tail.iter().enumerate() {
        bits |= u64::from(v.test_scalar(test)) << k;
    }
    bits
}

#[inline(always)]
unsafe fn run_direct_dense_int<T: DirectInt, S: Simd>(
    simd: S,
    ptr: *const T,
    test: DirectIntTest<T>,
    rows: usize,
    has_mask: bool,
    need_own: bool,
    mask_words: &mut [u64; MAX_MASK_WORDS],
) -> (usize, usize) {
    // SAFETY: caller validated `ptr` for `rows` aligned elements.
    let slice = unsafe { slice::from_raw_parts(ptr, rows) };
    let (chunks, tail) = slice.as_chunks::<64>();
    let mut count = 0usize;
    let mut own = 0usize;
    if !has_mask {
        for (w, chunk) in chunks.iter().enumerate() {
            let bits = eval_int_word(simd, chunk, test);
            mask_words[w] = bits;
            count += bits.count_ones() as usize;
        }
        if !tail.is_empty() {
            let bits = eval_int_tail(tail, test);
            mask_words[chunks.len()] = bits;
            count += bits.count_ones() as usize;
        }
        (count, count)
    } else if !need_own {
        for (w, chunk) in chunks.iter().enumerate() {
            let prev = mask_words[w];
            if prev == 0 {
                continue;
            }
            let bits = prev & eval_int_word(simd, chunk, test);
            mask_words[w] = bits;
            count += bits.count_ones() as usize;
        }
        if !tail.is_empty() {
            let prev = mask_words[chunks.len()] & first_rows(tail.len());
            if prev != 0 {
                let merged = prev & eval_int_tail(tail, test);
                mask_words[chunks.len()] = merged;
                count += merged.count_ones() as usize;
            }
        }
        (count, 0)
    } else {
        for (w, chunk) in chunks.iter().enumerate() {
            let bits = eval_int_word(simd, chunk, test);
            own += bits.count_ones() as usize;
            let merged = mask_words[w] & bits;
            mask_words[w] = merged;
            count += merged.count_ones() as usize;
        }
        if !tail.is_empty() {
            let bits = eval_int_tail(tail, test);
            own += bits.count_ones() as usize;
            let merged = mask_words[chunks.len()] & bits;
            mask_words[chunks.len()] = merged;
            count += merged.count_ones() as usize;
        }
        (count, own)
    }
}

impl SimdTask for DirectDenseTask<'_> {
    type Output = (usize, usize);

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> (usize, usize) {
        let Self { op, rows, has_mask, need_own_count, mask_words } = self;
        // SAFETY: `DirectOp` pointers were validated for `rows` aligned elements.
        unsafe {
            match op {
                DirectOp::Always(_) => unreachable!(),
                DirectOp::I8 { ptr, test } => run_direct_dense_int(
                    simd,
                    ptr,
                    test,
                    rows,
                    has_mask,
                    need_own_count,
                    mask_words,
                ),
                DirectOp::I16 { ptr, test } => run_direct_dense_int(
                    simd,
                    ptr,
                    test,
                    rows,
                    has_mask,
                    need_own_count,
                    mask_words,
                ),
                DirectOp::I32 { ptr, test } => run_direct_dense_int(
                    simd,
                    ptr,
                    test,
                    rows,
                    has_mask,
                    need_own_count,
                    mask_words,
                ),
                DirectOp::I64 { ptr, test } => run_direct_dense_int(
                    simd,
                    ptr,
                    test,
                    rows,
                    has_mask,
                    need_own_count,
                    mask_words,
                ),
                DirectOp::VarcharNull { aux, is_negated } => {
                    let full = rows / WORD;
                    let rem = rows % WORD;
                    let mut count = 0usize;
                    let mut own = 0usize;
                    for (w, slot) in mask_words.iter_mut().enumerate().take(full) {
                        if has_mask && !need_own_count && *slot == 0 {
                            continue;
                        }
                        let base = aux.add(w * WORD * 16);
                        let mut bits = 0u64;
                        for g in 0..8 {
                            bits |= varchar_null_mask_8(base.add(g * 128)) << (g * 8);
                        }
                        if is_negated {
                            bits = !bits;
                        }
                        if has_mask {
                            if need_own_count {
                                own += bits.count_ones() as usize;
                            }
                            let merged = *slot & bits;
                            *slot = merged;
                            count += merged.count_ones() as usize;
                        } else {
                            *slot = bits;
                            count += bits.count_ones() as usize;
                        }
                    }
                    if rem > 0 {
                        let base = aux.add(full * WORD * 16);
                        let mut bits = 0u64;
                        let groups = rem / 8;
                        for g in 0..groups {
                            bits |= varchar_null_mask_8(base.add(g * 128)) << (g * 8);
                        }
                        for k in (groups * 8)..rem {
                            let header = *(base.add(k * 16) as *const u32);
                            bits |= u64::from((header & VARCHAR_NULL as u32) != 0) << k;
                        }
                        if is_negated {
                            bits = (!bits) & first_rows(rem);
                        }
                        if has_mask {
                            if need_own_count {
                                own += bits.count_ones() as usize;
                            }
                            let merged = mask_words[full] & bits;
                            mask_words[full] = merged;
                            count += merged.count_ones() as usize;
                        } else {
                            mask_words[full] = bits;
                            count += bits.count_ones() as usize;
                        }
                    }
                    if !has_mask {
                        own = count;
                    }
                    (count, own)
                }
            }
        }
    }
}

#[inline(always)]
unsafe fn compact_sparse_int<T: DirectInt>(
    col: *const T,
    test: DirectIntTest<T>,
    ptr: *mut u32,
    len: usize,
) -> usize {
    const PREFETCH_DIST: usize = 8;
    let mut out = 0usize;
    for i in 0..len {
        if T::PREFETCH && i + PREFETCH_DIST < len {
            let pf_row = unsafe { *ptr.add(i + PREFETCH_DIST) };
            prefetch_read(col.wrapping_add(pf_row as usize) as *const u8);
        }
        let row = unsafe { *ptr.add(i) };
        if unsafe { *col.add(row as usize) }.test_scalar(test) {
            unsafe { *ptr.add(out) = row };
            out += 1;
        }
    }
    out
}

#[inline(always)]
unsafe fn copy_sparse_int<T: DirectInt>(
    col: *const T,
    test: DirectIntTest<T>,
    src: &[u32],
    out_ptr: *mut u32,
) -> usize {
    let mut out = 0usize;
    for &row in src {
        if unsafe { *col.add(row as usize) }.test_scalar(test) {
            unsafe { *out_ptr.add(out) = row };
            out += 1;
        }
    }
    out
}

/// Compacts `sel` in place keeping only rows passing `op`, returning the new length.
///
/// # Safety
/// Every index in `sel` is `< rows` validated by `resolve_direct_*`.
unsafe fn eval_direct_sparse_in_place(op: DirectOp, sel: &mut AcVec<u32>) -> usize {
    const PREFETCH_DIST: usize = 8;
    let len = sel.len();
    let ptr = sel.as_mut_ptr();
    let out = match op {
        DirectOp::Always(true) => return len,
        DirectOp::Always(false) => {
            sel.clear();
            return 0;
        }
        DirectOp::I8 { ptr: col, test } => unsafe { compact_sparse_int(col, test, ptr, len) },
        DirectOp::I16 { ptr: col, test } => unsafe { compact_sparse_int(col, test, ptr, len) },
        DirectOp::I32 { ptr: col, test } => unsafe { compact_sparse_int(col, test, ptr, len) },
        DirectOp::I64 { ptr: col, test } => unsafe { compact_sparse_int(col, test, ptr, len) },
        DirectOp::VarcharNull { aux, is_negated } => {
            let mut out = 0usize;
            for i in 0..len {
                if i + PREFETCH_DIST < len {
                    let pf_row = unsafe { *ptr.add(i + PREFETCH_DIST) };
                    prefetch_read(aux.wrapping_add(pf_row as usize * 16));
                }
                let row = unsafe { *ptr.add(i) };
                let header = unsafe { *(aux.add(row as usize * 16) as *const u32) };
                if ((header & VARCHAR_NULL as u32) != 0) != is_negated {
                    unsafe { *ptr.add(out) = row };
                    out += 1;
                }
            }
            out
        }
    };
    sel.truncate(out);
    out
}

/// Copies rows from `src` that pass `op` into pre-reserved empty `dst`, returning the count written.
///
/// # Safety
/// Every index in `src` is `< rows` validated by `resolve_direct_*`, and `dst` has capacity >= `src.len()`.
unsafe fn eval_direct_sparse_copy(op: DirectOp, src: &[u32], dst: &mut AcVec<u32>) -> usize {
    let out_ptr = dst.as_mut_ptr();
    let out = match op {
        DirectOp::Always(true) => {
            unsafe {
                std::ptr::copy_nonoverlapping(src.as_ptr(), out_ptr, src.len());
                dst.set_len(src.len());
            }
            return src.len();
        }
        DirectOp::Always(false) => return 0,
        DirectOp::I8 { ptr: col, test } => unsafe { copy_sparse_int(col, test, src, out_ptr) },
        DirectOp::I16 { ptr: col, test } => unsafe { copy_sparse_int(col, test, src, out_ptr) },
        DirectOp::I32 { ptr: col, test } => unsafe { copy_sparse_int(col, test, src, out_ptr) },
        DirectOp::I64 { ptr: col, test } => unsafe { copy_sparse_int(col, test, src, out_ptr) },
        DirectOp::VarcharNull { aux, is_negated } => {
            let mut out = 0usize;
            for &row in src {
                let header = unsafe { *(aux.add(row as usize * 16) as *const u32) };
                if ((header & VARCHAR_NULL as u32) != 0) != is_negated {
                    unsafe { *out_ptr.add(out) = row };
                    out += 1;
                }
            }
            out
        }
    };
    // SAFETY: `dst` had capacity >= `src.len() >= out` and `0..out` were initialized.
    unsafe { dst.set_len(out) };
    out
}

#[cfg(test)]
mod direct_varchar_null_tests {
    use super::*;
    use crate::kernel::simd::Isa;

    #[test]
    fn direct_varchar_null_simd_matches_scalar_across_tiers() {
        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else { continue };
            for rows in [0usize, 1, 7, 8, 9, 15, 63, 64, 65, 135] {
                let mut aux = vec![0u8; rows * 16 + 16];
                let mut is_null = vec![false; rows];
                for r in 0..rows {
                    let null = (r % 3 == 0) ^ (r % 11 == 0);
                    is_null[r] = null;
                    // Put non-zero upper header bits on every row so we verify only VARCHAR_NULL is tested.
                    let header: u32 = if null {
                        0xABCD_0000 | (VARCHAR_NULL as u32)
                    } else {
                        0xABCD_0000 & !(VARCHAR_NULL as u32)
                    };
                    aux[r * 16..r * 16 + 4].copy_from_slice(&header.to_le_bytes());
                    aux[r * 16 + 8..r * 16 + 16].copy_from_slice(&(r as u64).to_le_bytes());
                }
                for is_negated in [false, true] {
                    for has_mask in [false, true] {
                        for need_own_count in [false, true] {
                            let mut mask_words = [0u64; MAX_MASK_WORDS];
                            let mut prior = vec![true; rows];
                            if has_mask {
                                for r in 0..rows {
                                    // Clear word 0 completely on rows >= 64 to exercise the zero-slot skip.
                                    let keep = if rows >= 64 && r < 64 {
                                        false
                                    } else {
                                        r % 2 == 0
                                    };
                                    prior[r] = keep;
                                    if keep {
                                        mask_words[r / WORD] |= 1u64 << (r % WORD);
                                    }
                                }
                            }
                            let op = DirectOp::VarcharNull { aux: aux.as_ptr(), is_negated };
                            // SAFETY: `aux` holds `rows * 16` readable bytes.
                            let (count, own) = unsafe {
                                eval_direct_dense(
                                    tier,
                                    op,
                                    rows,
                                    has_mask,
                                    need_own_count,
                                    &mut mask_words,
                                )
                            };
                            let mut expected_count = 0usize;
                            let mut expected_own = 0usize;
                            for r in 0..rows {
                                let matched = is_null[r] != is_negated;
                                if matched {
                                    expected_own += 1;
                                }
                                let kept = matched && (!has_mask || prior[r]);
                                if kept {
                                    expected_count += 1;
                                }
                                let bit = (mask_words[r / WORD] >> (r % WORD)) & 1 != 0;
                                assert_eq!(
                                    bit,
                                    kept,
                                    "isa={} rows={rows} neg={is_negated} has_mask={has_mask} r={r}",
                                    isa.name()
                                );
                            }
                            assert_eq!(count, expected_count);
                            if !has_mask || need_own_count {
                                assert_eq!(own, expected_own);
                            }

                            // Also verify `WriteMaskBooleans` expands `mask_words` to exact 0/1 bytes.
                            let mut bools = vec![0xFFu8; rows];
                            dispatch(
                                tier,
                                WriteMaskBooleans { mask_words: &mask_words, target: &mut bools },
                            );
                            for r in 0..rows {
                                let expected_b =
                                    u8::from((mask_words[r / WORD] >> (r % WORD)) & 1 != 0);
                                assert_eq!(bools[r], expected_b);
                            }
                        }
                    }
                }
            }
        }
    }
}
