/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

//! The probe of a join: one driver looks the rows of its batches up in the table.
//!
//! [`ProbeDriver::begin`] takes a batch and searches all of its keys at once.
//! [`ProbeDriver::next`] then returns the output in batches of at most
//! [`BATCH_ROWS`] rows, and does a bounded amount of work per call, however many rows
//! a key has and however few pass the residual.
//!
//! # Pairs
//!
//! A search finds the rows with a key, each with the first build row of it: the *heads*. When
//! no key repeats, these are the output. Otherwise the driver walks the rows of each key,
//! which lie back to back, into pairs. A SEMI or ANTI join without a residual has the search
//! list the rows that it returns, and no pairs.
//!
//! A join with a residual tests pairs a batch at a time, and keeps those that pass. So
//! does one whose table has two keys with the same hash, whose pairs the driver then
//! compares by their keys.
//!
//! A SEMI, ANTI or mark join needs one pair of a row that passes. It tests the first
//! candidate of each row, then the next two of those left, then four, and so on: a
//! batch of tests is large when many rows need another one, and a row that passes
//! early costs few. A caller that tests the pairs itself may say that others observe which
//! ones, see [`ProbeDriver::limit_tests`]: then no pair is tested in advance.
//!
//! # Order
//!
//! The rows of the output follow the rows of their batch, also those that the join keeps
//! without a match. A round of tests decides every row before the one where the walk
//! stopped, so the driver puts these rows among the pairs that passed, see
//! [`Stage::Return`].
//!
//! # Errors
//!
//! A pair that fails ends the batch with the test that found it. The other pairs of that test
//! still come out, and then the error, so it does not fail a query whose LIMIT ends before.
//! A SEMI, ANTI or mark join returns the rows before the one that fails; a pair that fails
//! after the pair that decides its row fails nothing.
//!
//! # Marks
//!
//! A join that returns build rows by whether they matched keeps a byte in each. Probes
//! set it with a relaxed store when it is not set, so rows that match often stay in the
//! caches of every core. [`BuildReader`] reads them once every probe ended.

use crate::allocator::{take_last_alloc_error, AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::{layout, ColumnDesc, DictInput};
use crate::kernel::expr::state::{Options, State};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{OwnedVector, Sel};
use crate::kernel::group::dict_cache::{synthetic_dict_desc, MAX_DICT_CACHE_ENTRIES};
use crate::kernel::join::build::Build;
use crate::kernel::join::by_symbol::{Finder, RowsBySymbol};
use crate::kernel::join::dict_cache::{CacheMode, DictJoinProbeCache};
use crate::kernel::join::found::{Count, Firsts, Found, Kept, Matches};
use crate::kernel::join::index::{following, head_address, head_count, pack_head, Index};
use crate::kernel::join::lists::{flags, is_enough, list_rows, TakeAt};
use crate::kernel::join::spec::{
    Extension, JoinKind, JoinSpec, PairColumn, ResidualReads, StoredField,
};
use crate::kernel::join::table::Table;
use crate::kernel::key_columns::{with_word, KeyForm, KeyReader, Keys, StoredWord, SymbolKeys};
use crate::kernel::lists::{renew_swapped, room_for, Excess, Renew};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::progress::Progress;
use crate::kernel::row_store::{RowBatch, RowRun};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier, CHUNK};
use crate::kernel::BATCH_ROWS;
use std::hint::select_unpredictable;
use std::marker::PhantomData;
use std::simd::{u32x4, u64x4};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;

/// The batches of pairs that one call tests at most.
const ROUNDS: usize = 4;
/// How many keys ahead a walk asks for the rows of a key in a table larger than the caches,
/// and the lines of each that it asks for at most: the processor sees where a longer read
/// goes.
const KEYS_AHEAD: usize = 32;
const LINES_AHEAD: usize = 4;
const LINE: usize = 64;

/// Trailing slack allocated on every [`PairList`] so SIMD 4-at-a-time `walk` / `deepen` stores
/// never branch on 1..=4 row tails while staying strictly inside the `AcVec` allocation.
const WALK_SLACK: usize = 4;

/// Rows of a batch, each with a row of the table.
struct PairList {
    probe: AcVec<u32>,
    build: AcVec<u64>,
    /// How many of the places are taken.
    len: usize,
    /// Logical room requested by the last [`PairList::make_room`] call (`<= probe.len() - WALK_SLACK`).
    room: usize,
}

impl PairList {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            probe: AcVec::new_in(allocator.clone()),
            build: AcVec::new_in(allocator.clone()),
            len: 0,
            room: 0,
        }
    }

    /// See [`Renew`]. The list may have one of a batch, see [`RowBatch::take_rows`], which goes.
    fn renew(&mut self, excess: &mut Excess) {
        let allocator = self.build.allocator();
        renew_swapped(&mut self.probe, allocator, excess);
        self.build.renew(excess);
        self.len = 0;
        self.room = 0;
    }

    /// Makes it have `pairs` logical places (plus [`WALK_SLACK`] trailing elements for SIMD stores).
    fn make_room(&mut self, pairs: usize) -> KernelResult<()> {
        room_for(pairs + WALK_SLACK, &mut self.probe)?;
        room_for(pairs + WALK_SLACK, &mut self.build)?;
        self.room = pairs;
        Ok(())
    }

    fn probe(&self) -> &[u32] {
        self.probe.get(..self.len).unwrap_or_default()
    }

    fn build(&self) -> &[u64] {
        self.build.get(..self.len).unwrap_or_default()
    }

    #[inline(always)]
    fn at(&self, index: usize) -> (u32, u64) {
        let probe = self.probe.get(index).copied().unwrap_or(0);
        (probe, self.build.get(index).copied().unwrap_or(0))
    }

    /// Writes a pair to the next place, if there is one, and takes the place when
    /// `is_kept`.
    #[inline(always)]
    fn put(&mut self, probe: u32, build: u64, is_kept: bool) {
        if let (Some(to_probe), Some(to_build)) =
            (self.probe.get_mut(self.len), self.build.get_mut(self.len))
        {
            *to_probe = probe;
            *to_build = build;
            self.len += is_kept as usize;
        }
    }

    /// Adds each of `rows` with the row `build`, for which there is room.
    fn add(&mut self, rows: &[u32], build: u64) {
        let places = self.len..self.len + rows.len();
        let to_probe = self.probe.get_mut(places.clone());
        let to_build = self.build.get_mut(places);
        if let (Some(to_probe), Some(to_build)) = (to_probe, to_build) {
            to_probe.copy_from_slice(rows);
            to_build.fill(build);
            self.len += rows.len();
        }
    }

    /// Asks for `lines` lines from the build rows of [`KEYS_AHEAD`] pairs on, starting with
    /// the pair `first`.
    fn prefetch(&self, first: usize, lines: usize) {
        for &row in self.build().iter().skip(first).take(KEYS_AHEAD) {
            let addr = head_address(row);
            for line in 0..lines {
                prefetch_read((addr as usize + line * LINE) as *const u8);
            }
        }
    }

    /// Keeps the pairs that `is_kept` tells.
    fn retain(&mut self, mut is_kept: impl FnMut(usize, u64) -> bool) {
        let len = std::mem::take(&mut self.len);
        for i in 0..len {
            let (probe, build) = self.at(i);
            self.put(probe, build, is_kept(i, build));
        }
    }
}

/// What the driver does next for its batch.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Stage {
    /// It has no batch.
    Idle,
    /// Returns the heads, each with all it has.
    Heads,
    /// Walks the rows of the keys, which all pass.
    Walk,
    /// Marks the rows of the keys, which all pass.
    MarkKeys,
    /// Tests the rows with a NULL key against every build row, for a join that keeps by
    /// its residual the rows without a match.
    Extend,
    /// Walks the rows of the keys, and tests the pairs.
    Test,
    /// Returns the pairs of the last test that passed, and among them the rows that the
    /// join keeps without one.
    Return,
    /// Looks for one pair of each row that passes.
    Decide,
    /// Returns the rows by whether they matched.
    Select,
    /// Tests the build rows with a NULL key against every row.
    MatchNullKey,
    /// The batch is done, but for its output and its error.
    End,
}

/// The state of one driver of the probing side.
pub struct ProbeDriver {
    spec: Arc<JoinSpec, QdbAllocator>,
    tier: Tier,
    keys: KeyReader,
    /// The table that the driver last probed, and its rows by the symbols of the batch, if the
    /// last search went by them.
    build_id: u64,
    by_symbol: Option<Arc<RowsBySymbol, QdbAllocator>>,
    /// Lazily allocated per-RG `code -> presence/head_row` cache for single-key `layout::DICT`
    /// probe columns.
    dict_cache: Option<Box<DictJoinProbeCache, QdbAllocator>>,

    /// The batch, which ends early if a row fails.
    batch: AcVec<ColumnDesc>,
    rows: usize,
    failure: CellErrors,
    /// Whether each row matched, or the join drops it without a match, a byte.
    matched: OwnedVector,

    stage: Stage,
    /// The rows with a build row left to look at, and that row.
    heads: PairList,
    /// The next head.
    head: usize,
    /// Where the walk goes on for this head, or 0 at its first row.
    row: u64,
    /// The lines that the rows of a key and the row after them took in the last walk.
    lines: usize,
    /// The heads of [`Stage::Decide`] that need more pairs, the first head of the last
    /// batch of pairs, the pairs per head, and whether some head of the batch has more.
    kept: usize,
    turn: usize,
    depth: usize,
    has_more: bool,

    /// The rows of [`Stage::Extend`], and the next one.
    extended: AcVec<u32>,
    next_extended: usize,
    /// The probe rows whose keys are NOT all NULL, used by [`Stage::MatchNullKey`] so it skips
    /// NULL-key probe rows already paired with NULL-key build rows in [`Stage::Test`].
    non_null_probes: AcVec<u32>,
    /// The next build row to test against it: a run of rows, and a row of it.
    next_build: (usize, usize),
    /// Whether some build row passes a residual that reads no other column.
    is_passed_by_build: Option<bool>,
    /// The next build row of [`Stage::MatchNullKey`], or 0.
    null_key_row: u64,
    /// Under an observed LIMIT, the build row currently being tested one probe row at a time,
    /// and the next probe row index for [`Stage::MatchNullKey`].
    null_key_current: u64,
    null_key_probe: usize,
    /// The first build row with a NULL key that may still lack a match, or 0: the marks of
    /// those before it stay.
    null_key_open: u64,
    /// Whether a residual that reads the build side alone tested the build rows with a
    /// NULL key.
    is_null_key_tested: bool,

    pairs: PairList,
    /// See [`ProbeDriver::limit_tests`].
    is_limited: bool,
    /// Whether the pairs wait for the caller's test.
    is_waiting: bool,
    /// Whether the next call adds to the rows of the output, which the last one returned none
    /// of.
    is_held: bool,
    /// The first of the pairs that a residual has yet to test, where they took too long for the
    /// call before, see [`State::evaluate_into`].
    untested: Option<usize>,
    /// The batches of pairs tested since the output was empty.
    rounds: usize,
    /// The rows with which the consumer has enough.
    wanted: usize,
    /// The columns of the pairs that the residual reads.
    tested: RowBatch,
    /// The positions of the pairs that passed, in the first `passed` places.
    passing: AcVec<u32>,
    passed: usize,
    /// How many of them [`Stage::Return`] returned.
    returned: usize,
    /// The rows that the last test left without a match, in the first `lone_count` places, how many
    /// of them [`Stage::Return`] returned, and the first row of the batch that no test decided.
    lone: AcVec<u32>,
    lone_count: usize,
    returned_lone: usize,
    next_row: usize,
    /// The pairs that failed, each a position and the index of its error, by position.
    failing: AcVec<(u32, u32)>,
    is_equal: AcVec<bool>,

    output: PairList,
    /// Resolved payload row addresses for wide linked builds (`JoinSpec::values.is_some()`).
    links: Option<Box<AcVec<u64>, QdbAllocator>>,
    /// Whether the output has every row of the batch once, in order. The list of the rows of
    /// the batch then holds anything.
    is_identity: bool,
    count: u64,
}

impl Renew for ProbeDriver {
    fn renew(&mut self, excess: &mut Excess) {
        self.build_id = 0;
        self.by_symbol = None;
        if let Some(cache) = &mut self.dict_cache {
            cache.renew(excess);
            if excess.takes(size_of::<DictJoinProbeCache>()) {
                self.dict_cache = None;
            }
        }
        self.stage = Stage::Idle;
        self.is_waiting = false;
        self.is_held = false;
        self.untested = None;
        self.null_key_row = 0;
        self.null_key_current = 0;
        self.null_key_probe = 0;
        self.rows = 0;
        self.count = 0;
        self.keys.renew(excess);
        self.batch.renew(excess);
        self.failure.renew(excess);
        self.matched.renew(excess);
        self.heads.renew(excess);
        self.extended.renew(excess);
        self.non_null_probes.renew(excess);
        self.pairs.renew(excess);
        self.tested.renew(excess);
        self.passing.renew(excess);
        self.lone.renew(excess);
        self.failing.renew(excess);
        self.is_equal.renew(excess);
        self.output.renew(excess);
        if let Some(links) = &mut self.links {
            links.renew(excess);
        }
    }
}

impl ProbeDriver {
    pub fn new(spec: Arc<JoinSpec, QdbAllocator>, allocator: &QdbAllocator) -> KernelResult<Self> {
        let links = if spec.values.is_some() {
            Some(Box::try_new_in(
                AcVec::new_in(allocator.clone()),
                allocator.clone(),
            )?)
        } else {
            None
        };
        Ok(Self {
            tier: Tier::detect(),
            keys: KeyReader::new(&spec.keys, allocator)?,
            build_id: 0,
            by_symbol: None,
            dict_cache: None,
            batch: AcVec::new_in(allocator.clone()),
            rows: 0,
            failure: CellErrors::new(allocator.clone()),
            matched: OwnedVector::new(1, allocator.clone()),
            stage: Stage::Idle,
            heads: PairList::new(allocator),
            head: 0,
            row: 0,
            lines: 1,
            kept: 0,
            turn: 0,
            depth: 1,
            has_more: false,
            extended: AcVec::new_in(allocator.clone()),
            next_extended: 0,
            non_null_probes: AcVec::new_in(allocator.clone()),
            next_build: (0, 0),
            is_passed_by_build: None,
            null_key_row: 0,
            null_key_current: 0,
            null_key_probe: 0,
            null_key_open: 0,
            is_null_key_tested: false,
            pairs: PairList::new(allocator),
            is_limited: false,
            is_waiting: false,
            is_held: false,
            untested: None,
            rounds: 0,
            wanted: usize::MAX,
            tested: RowBatch::new(allocator),
            passing: AcVec::new_in(allocator.clone()),
            passed: 0,
            returned: 0,
            lone: AcVec::new_in(allocator.clone()),
            lone_count: 0,
            returned_lone: 0,
            next_row: 0,
            failing: AcVec::new_in(allocator.clone()),
            is_equal: AcVec::new_in(allocator.clone()),
            output: PairList::new(allocator),
            links,
            is_identity: false,
            count: 0,
            spec,
        })
    }

    /// The rows that a join which counts found since the last call of this method.
    pub fn take_count(&mut self) -> u64 {
        std::mem::take(&mut self.count)
    }

    /// The pairs that [`Progress::Evaluate`] asks the caller to test, with the columns that
    /// the residual reads.
    pub fn pairs(&self) -> &RowBatch {
        &self.tested
    }

    /// The rows of the batch in [`ProbeDriver::pairs`].
    #[cfg(test)]
    pub fn tested_rows(&self) -> &[u32] {
        self.pairs.probe()
    }

    /// Has the driver ask the caller for no test that could turn out needless, for a caller whose
    /// tests others observe. Else it asks for many tests at once.
    pub fn limit_tests(&mut self) {
        self.is_limited = true;
    }

    fn has_failed(&self) -> bool {
        !self.failure.records().is_empty()
    }

    /// Takes a batch of at most [`BATCH_ROWS`] rows and looks up its keys.
    ///
    /// # Safety
    /// The columns describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load), until the batch is done and its
    /// output read. The texts and dictionaries of the build side are still there.
    pub unsafe fn begin(
        &mut self,
        build: &Build,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<()> {
        if !Arc::ptr_eq(&self.spec, build.spec()) && !self.spec.is_compatible_with(build.spec()) {
            return Err(KernelError::invalid("a part of another join"));
        }
        let table = build.table()?;
        if rows > BATCH_ROWS {
            return Err(KernelError::invalid(format!(
                "a probe with a batch of {rows} rows"
            )));
        }
        if self.build_id != build.id {
            self.build_id = build.id;
            self.keys.forget_symbols();
            self.by_symbol = None;
            if let Some(cache) = &mut self.dict_cache {
                cache.invalidate();
            }
            self.is_passed_by_build = None;
            self.is_null_key_tested = false;
            self.null_key_open = table.null_key.first;
        }
        self.stage = Stage::Idle;
        self.is_waiting = false;
        self.is_held = false;
        self.untested = None;
        self.output.len = 0;
        self.batch.clear();
        self.batch.extend_from_slice(columns)?;
        self.failure.clear();
        self.rows = rows;
        // Single-key `layout::DICT` probe fast path via per-RG `DictJoinProbeCache`.
        if !table.has_collisions && self.spec.extension == Extension::ByKeys {
            if let (&[probe_col], &[key_part]) =
                (self.spec.probe_keys.as_slice(), self.spec.keys.columns())
            {
                if let Some(&desc) = columns.get(probe_col as usize) {
                    if DictInput::is_cache_eligible(&desc, key_part.ty, MAX_DICT_CACHE_ENTRIES) {
                        // SAFETY: forwarded to the caller.
                        match unsafe {
                            self.begin_dict(
                                build.id,
                                table,
                                desc,
                                probe_col,
                                key_part.ty,
                                key_part.is_null_equal,
                                rows,
                            )
                        } {
                            Ok(()) => return Ok(()),
                            Err(e) if e.is_out_of_memory() => {
                                let _ = take_last_alloc_error();
                                self.dict_cache = None;
                                self.heads.len = 0;
                                self.stage = Stage::Idle;
                            }
                            Err(e) => return Err(e),
                        }
                    }
                }
            }
        }
        // SAFETY: forwarded to the caller.
        let own = unsafe { self.find_symbols(table) }?;
        let symbols = match own {
            Some(_) => SymbolKeys::Own,
            None => SymbolKeys::Indexed(&table.key_symbols),
        };
        // SAFETY: forwarded to the caller.
        let failure = unsafe {
            self.keys.read(
                &self.spec.keys,
                columns,
                &self.spec.probe_keys,
                rows,
                symbols,
                self.tier,
            )
        }?;
        if let Some(error) = failure {
            // SAFETY: the data of the error lies in the batch.
            unsafe { self.fail(error, error.row) }?;
        }
        // SAFETY: the table is built.
        unsafe { self.find(table, own) }
    }

    /// The dictionary of the batch, when a search goes by its symbols: the key is one SYMBOL, and
    /// the build side has another dictionary.
    ///
    /// # Safety
    /// As for [`ProbeDriver::begin`], which took the batch.
    unsafe fn find_symbols(&mut self, table: &Table) -> KernelResult<Option<Symbols>> {
        let ([Some(keys)], [column]) = (&*table.key_symbols, &*self.spec.probe_keys) else {
            return Ok(None);
        };
        let address = self
            .batch
            .get(*column as usize)
            .filter(|column| column.layout != layout::DICT && column.ty == SqlType::SYMBOL.code())
            .map_or(0, |column| column.symbols);
        // SAFETY: forwarded to the caller.
        let own = unsafe { Symbols::at(address) }?;
        let Some(own) = own.filter(|own| !own.has_name_of(keys.symbols())) else {
            return Ok(None);
        };
        if !self
            .by_symbol
            .as_ref()
            .is_some_and(|rows| rows.is_for(&own))
        {
            self.by_symbol = table.by_symbol.of(&own)?;
        }
        Ok(self.by_symbol.is_some().then_some(own))
    }

    /// Ends the batch before the row `row`, with `error`.
    ///
    /// # Safety
    /// The data of the error is readable.
    unsafe fn fail(&mut self, error: CellError, row: u32) -> KernelResult<()> {
        self.rows = self.rows.min(row as usize);
        self.failure.clear();
        // SAFETY: forwarded to the caller.
        unsafe { self.failure.push(CellError { row, ..error }) }
    }

    /// Looks up the keys of the batch, by the symbols of `own` if it is there, and chooses how
    /// the driver turns what it finds into output.
    ///
    /// # Safety
    /// The table is built, and `keys` holds the batch.
    unsafe fn find(&mut self, table: &Table, own: Option<Symbols>) -> KernelResult<()> {
        let Self { spec, keys, by_symbol, heads, is_equal, tier, .. } = self;
        let (kind, rows) = (spec.kind, self.rows);
        let is_tested = spec.residual.is_some() || table.has_collisions;
        let is_hash = spec.keys.form() == KeyForm::Hash;
        if matches!(table.index, Index::Hashed(_)) && own.is_none() {
            keys.hash(*tier)?;
        }
        let by_symbol = by_symbol.as_deref().zip(own.as_ref());
        let search = Search { spec, table, keys, by_symbol, rows, tier: *tier };
        // the table has no row with a NULL that equals none, so its keys need no look at the
        // rows that have one, but the times that no microsecond equals read as NULL
        let unequal = keys.unequal().filter(|_| spec.keys.has_equal_nulls());
        let has_exact_words = !is_hash && unequal.is_none();
        // the table then has no rows, but for the NULL row
        let counts_keys = spec.count.is_some() && matches!(table.index, Index::Set(_));
        heads.len = 0;
        self.stage = Stage::Heads;
        // SAFETY: the table is built (caller), in all calls.
        unsafe {
            match kind {
                _ if counts_keys && kind.keeps_probe() => {
                    // a row without a match counts once, as the others do
                    self.count += rows as u64;
                    self.stage = Stage::End;
                    return Ok(());
                }
                _ if is_tested || !has_exact_words => {}
                JoinKind::Semi => {
                    let probe = room_for(rows, &mut heads.probe)?;
                    heads.len = search.run(Kept::<true> { rows: probe, len: 0 })?.len;
                    return Ok(());
                }
                JoinKind::Anti => {
                    let probe = room_for(rows, &mut heads.probe)?;
                    heads.len = search.run(Kept::<false> { rows: probe, len: 0 })?.len;
                    return Ok(());
                }
                _ if counts_keys => {
                    self.count += search.run(Count::default())?.0 as u64;
                    self.stage = Stage::End;
                    return Ok(());
                }
                _ => {}
            }
        }

        heads.make_room(rows)?;
        let is_found = kind == JoinKind::Semi && !is_tested;
        let packs_count = !table.is_unique && !is_found && matches!(table.index, Index::Ordered(_));
        let other = if packs_count {
            pack_head(table.null_row(), 1)
        } else {
            table.null_row()
        };
        let (probe, build) = (&mut *heads.probe, &mut *heads.build);
        let keeps_others = kind.keeps_probe() && !is_tested;
        // SAFETY: as above.
        heads.len = unsafe {
            match (keeps_others, packs_count) {
                (true, true) => {
                    let found = Matches::<true, true> { probe, build, len: 0, other };
                    search.run(found)?.len
                }
                (false, true) => {
                    let found = Matches::<false, true> { probe, build, len: 0, other };
                    search.run(found)?.len
                }
                (true, false) => {
                    let found = Matches::<true, false> { probe, build, len: 0, other };
                    search.run(found)?.len
                }
                (false, false) => {
                    let found = Matches::<false, false> { probe, build, len: 0, other };
                    search.run(found)?.len
                }
            }
        };
        // the table has one key with this word, which need not be the wanted one. Where it may have
        // two, the driver compares the keys of the pairs
        let is_compared = is_hash && !table.has_collisions;
        if is_compared || unequal.is_some() {
            is_equal.clear();
            is_equal.resize(heads.len, true)?;
            if is_compared {
                let (at, rows) = (heads.probe(), heads.build());
                // SAFETY: forwarded to the caller. The NULL row has the layout of the others.
                unsafe { compare(keys, spec, table, *tier, at, rows, is_equal) }?;
            }
            if let Some(unequal) = unequal {
                for (is_equal, &at) in is_equal.iter_mut().zip(heads.probe()) {
                    *is_equal &= unequal.get(at as usize) == Some(&false);
                }
            }
            if keeps_others {
                dispatch(*tier, KeepEqual { is_equal, rows: &mut heads.build, other });
            } else {
                heads.retain(|at, _| is_equal.get(at).copied().unwrap_or(false));
            }
        }
        if counts_keys {
            self.count += heads.len as u64;
            self.stage = Stage::End;
            return Ok(());
        }
        self.finish_heads(table, is_tested)
    }

    /// Probes a single-key [`layout::DICT`] column via [`DictJoinProbeCache`], caching each
    /// unique dictionary code's presence or verified build head row address per row group.
    ///
    /// # Safety
    /// As for [`ProbeDriver::begin`]. Caller ensures `!table.has_collisions` and
    /// `self.spec.extension == Extension::ByKeys`.
    #[allow(clippy::too_many_arguments)]
    unsafe fn begin_dict(
        &mut self,
        build_id: u64,
        table: &Table,
        desc: ColumnDesc,
        probe_col: u32,
        key_ty: SqlType,
        is_null_equal: bool,
        rows: usize,
    ) -> KernelResult<()> {
        debug_assert!(!table.has_collisions && self.spec.extension == Extension::ByKeys);
        // SAFETY: forwarded to the caller.
        let dict = unsafe { DictInput::parse(&desc, probe_col, key_ty, rows, Sel::All(rows)) }?;

        let kind = self.spec.kind;
        let is_tested = self.spec.residual.is_some();
        let is_filter = matches!(kind, JoinKind::Semi | JoinKind::Anti);
        let is_set_index = matches!(table.index, Index::Set(_));
        let counts_keys = self.spec.count.is_some() && is_set_index;
        let keeps_others = kind.keeps_probe() && !is_tested;
        let is_direct_filter = is_filter && !is_tested;

        self.heads.len = 0;

        if rows == 0 {
            if counts_keys {
                self.stage = Stage::End;
                return Ok(());
            }
            if is_direct_filter {
                self.stage = Stage::Heads;
                return Ok(());
            }
            return self.finish_heads(table, is_tested);
        }

        let mode = if is_set_index || is_direct_filter {
            CacheMode::Presence
        } else {
            CacheMode::Address
        };
        let allocator = self.heads.build.allocator().clone();
        let cache = match &mut self.dict_cache {
            Some(cache) => cache,
            none => none.insert(Box::try_new_in(
                DictJoinProbeCache::new(&allocator),
                allocator,
            )?),
        };
        // Types without a SQL NULL decode `code == -1` to zero, so it can match build key `0`
        // even when `!is_null_equal`.
        let null_may_match =
            is_null_equal || matches!(key_ty.tag(), tag::BOOLEAN | tag::BYTE | tag::SHORT);
        cache.prepare(
            build_id,
            dict.dict_id,
            dict.dict_len,
            dict.aux_size,
            mode,
            null_may_match,
        )?;

        if counts_keys {
            let out = cache.probe_presence_count_pass1(&dict, probe_col, rows)?;
            let found_count = if out.has_misses {
                // SAFETY: forwarded to the caller.
                unsafe {
                    Self::resolve_dict_misses(
                        &self.spec,
                        self.tier,
                        &mut self.keys,
                        &mut self.is_equal,
                        cache,
                        table,
                        &desc,
                        probe_col,
                        out.null_missed,
                    )?;
                }
                if kind.keeps_probe() {
                    rows
                } else {
                    // SAFETY: Pass 1 validated all codes in `dict` and Pass 2 resolved all misses.
                    unsafe { cache.gather_presence_count_pass3(&dict, rows) }
                }
            } else if kind.keeps_probe() {
                rows
            } else {
                out.written
            };
            self.count += found_count as u64;
            self.stage = Stage::End;
            return Ok(());
        }

        if is_direct_filter {
            let probe = room_for(rows, &mut self.heads.probe)?;
            let out = if kind == JoinKind::Semi {
                cache.probe_presence_filter_pass1::<true>(&dict, probe_col, rows, probe)?
            } else {
                cache.probe_presence_filter_pass1::<false>(&dict, probe_col, rows, probe)?
            };
            self.heads.len = if out.has_misses {
                // SAFETY: forwarded to the caller.
                unsafe {
                    Self::resolve_dict_misses(
                        &self.spec,
                        self.tier,
                        &mut self.keys,
                        &mut self.is_equal,
                        cache,
                        table,
                        &desc,
                        probe_col,
                        out.null_missed,
                    )?;
                }
                let probe = self.heads.probe.get_mut(..rows).unwrap_or_default();
                // SAFETY: Pass 1 validated all codes in `dict` and Pass 2 resolved all misses.
                unsafe {
                    if kind == JoinKind::Semi {
                        cache.gather_presence_filter_pass3::<true>(&dict, rows, probe)
                    } else {
                        cache.gather_presence_filter_pass3::<false>(&dict, rows, probe)
                    }
                }
            } else {
                out.written
            };
            self.stage = Stage::Heads;
            return Ok(());
        }

        self.heads.make_room(rows)?;
        let other = table.null_row();
        let (probe, build) = (&mut *self.heads.probe, &mut *self.heads.build);
        let out = match (mode, keeps_others) {
            (CacheMode::Presence, true) => cache
                .probe_presence_heads_pass1::<true>(&dict, probe_col, rows, other, probe, build)?,
            (CacheMode::Presence, false) => cache
                .probe_presence_heads_pass1::<false>(&dict, probe_col, rows, other, probe, build)?,
            (CacheMode::Address, true) => {
                cache.probe_address_pass1::<true>(&dict, probe_col, rows, other, probe, build)?
            }
            (CacheMode::Address, false) => {
                cache.probe_address_pass1::<false>(&dict, probe_col, rows, other, probe, build)?
            }
        };
        self.heads.len =
            if out.has_misses {
                // SAFETY: forwarded to the caller.
                unsafe {
                    Self::resolve_dict_misses(
                        &self.spec,
                        self.tier,
                        &mut self.keys,
                        &mut self.is_equal,
                        cache,
                        table,
                        &desc,
                        probe_col,
                        out.null_missed,
                    )?;
                }
                let (probe, build) = (&mut *self.heads.probe, &mut *self.heads.build);
                // SAFETY: Pass 1 validated all codes in `dict` and Pass 2 resolved all misses.
                unsafe {
                    match (mode, keeps_others) {
                        (CacheMode::Presence, true) => cache
                            .gather_presence_heads_pass3::<true>(&dict, rows, other, probe, build),
                        (CacheMode::Presence, false) => cache
                            .gather_presence_heads_pass3::<false>(&dict, rows, other, probe, build),
                        (CacheMode::Address, true) => {
                            cache.gather_address_pass3::<true>(&dict, rows, other, probe, build)
                        }
                        (CacheMode::Address, false) => {
                            cache.gather_address_pass3::<false>(&dict, rows, other, probe, build)
                        }
                    }
                }
            } else {
                out.written
            };
        self.finish_heads(table, is_tested)
    }

    /// Pass 2 for [`ProbeDriver::begin_dict`]: decodes, hashes, probes, and (for `KeyForm::Hash`)
    /// verifies exact key equality for only the unique missed dictionary codes, then commits them
    /// into `cache`. Rolls back all `PENDING` slots on any error.
    ///
    /// # Safety
    /// `table` is built, `orig_desc` points at live dictionary storage, and `!table.has_collisions`.
    #[allow(clippy::too_many_arguments)]
    unsafe fn resolve_dict_misses(
        spec: &JoinSpec,
        tier: Tier,
        keys: &mut KeyReader,
        is_equal: &mut AcVec<bool>,
        cache: &mut DictJoinProbeCache,
        table: &Table,
        orig_desc: &ColumnDesc,
        probe_col: u32,
        null_missed: bool,
    ) -> KernelResult<()> {
        let resolved = (|| -> KernelResult<()> {
            let miss_desc = {
                let missed_i32 = cache.build_missed_i32(null_missed)?;
                synthetic_dict_desc(orig_desc, missed_i32)
            };
            let miss_count = (miss_desc.data_size / size_of::<i32>() as u64) as usize;
            debug_assert!(miss_count > 0 && miss_count <= BATCH_ROWS);
            // SAFETY: `miss_desc` points into `cache.missed_i32` and `orig_desc.aux`, both live
            // for this call.
            unsafe { keys.read_single_dict(&miss_desc, probe_col, miss_count, tier) }?;
            if matches!(table.index, Index::Hashed(_)) {
                keys.hash(tier)?;
            }
            let missed_rows = cache.missed_rows_mut(miss_count)?;
            let words = keys.words().get(..miss_count).unwrap_or_default();
            let hashes = keys.hashes().get(..miss_count).unwrap_or_default();
            let stride = spec.layout.stride();
            with_word!(spec.keys.form(), W => {
                // SAFETY: `table` is built and `missed_rows` has length `miss_count`.
                unsafe {
                    table.index.search::<W, _>(
                        tier,
                        words,
                        hashes,
                        stride,
                        table.is_large,
                        Firsts(missed_rows),
                    )
                }
            })?;
            if spec.keys.form() == KeyForm::Hash {
                let (missed_rows, cmp_at, cmp_build) = cache.cmp_scratch();
                cmp_at.clear();
                cmp_build.clear();
                for (i, &addr) in missed_rows.iter().take(miss_count).enumerate() {
                    if addr != 0 {
                        cmp_at.push(i as u32)?;
                        cmp_build.push(addr)?;
                    }
                }
                if !cmp_at.is_empty() {
                    is_equal.clear();
                    is_equal.resize(cmp_at.len(), true)?;
                    // SAFETY: `keys` holds the `miss_count` decoded keys; every `addr` in
                    // `cmp_build` is a built table row whose texts remain readable.
                    unsafe { compare(keys, spec, table, tier, cmp_at, cmp_build, is_equal) }?;
                    for (&idx, &eq) in cmp_at.iter().zip(is_equal.iter()) {
                        if !eq {
                            missed_rows[idx as usize] = 0;
                        }
                    }
                }
            }
            Ok(())
        })();
        if let Err(err) = resolved {
            cache.clear_pending();
            return Err(err);
        }
        cache.commit_misses(null_missed);
        Ok(())
    }

    /// Initializes probe iteration cursors and stage from populated `self.heads`.
    fn finish_heads(&mut self, table: &Table, is_tested: bool) -> KernelResult<()> {
        let Self { spec, matched, heads, .. } = self;
        let (kind, rows) = (spec.kind, self.rows);
        let is_filter = matches!(kind, JoinKind::Semi | JoinKind::Anti);
        // the heads are the rows with a match, each once
        let is_found = kind == JoinKind::Semi && !is_tested;
        if (is_filter && !is_found) || (is_tested && kind.keeps_probe()) {
            let matched = matched.dense::<u8>(rows)?;
            matched.fill(0);
            for &at in heads.probe().iter().filter(|_| !is_tested) {
                if let Some(matched) = matched.get_mut(at as usize) {
                    *matched = 1;
                }
            }
        }
        self.head = 0;
        self.row = 0;
        self.kept = 0;
        self.turn = 0;
        self.depth = 1;
        self.next_row = 0;
        self.null_key_row = self.null_key_open;
        self.null_key_current = 0;
        self.null_key_probe = 0;
        self.stage = if is_found {
            Stage::Heads
        } else if is_filter && is_tested {
            Stage::Decide
        } else if is_filter {
            Stage::Select
        } else if is_tested && kind.keeps_probe() && spec.extension != Extension::ByKeys {
            Stage::Extend
        } else if is_tested {
            Stage::Test
        } else if !matches!(kind, JoinKind::Pairs { .. }) {
            Stage::MarkKeys
        } else if table.is_unique {
            Stage::Heads
        } else {
            Stage::Walk
        };
        if is_tested
            && spec.extension != Extension::ByKeys
            && (kind.keeps_probe() || kind.keeps_build())
        {
            self.find_extended(table)?;
            if self.stage == Stage::Extend && self.is_limited {
                self.stage = self.next_stage();
            }
        }
        Ok(())
    }

    /// Goes on with the input, and writes the output to `batch`: the columns of the input,
    /// the build columns, and the mark if the join has one. `residual` is the state of the
    /// residual's program, whose columns are those of the [`JoinSpec`]; without one
    /// [`Progress::Evaluate`] asks the caller for the test. The consumer has enough with `wanted`
    /// rows, so the driver tests no more pairs once it has as many.
    ///
    /// # Safety
    /// The input of [`ProbeDriver::begin`] and what the table points at are still there.
    pub unsafe fn next(
        &mut self,
        build: &Build,
        mut residual: Option<&mut State>,
        wanted: usize,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        let table = build.table()?;
        self.wanted = wanted;
        batch.clear();
        if self.stage != Stage::Idle && self.build_id != build.id {
            return Err(KernelError::invalid("a probe that changes its table"));
        }
        if self.is_waiting {
            return Ok(Progress::Evaluate);
        }
        if !std::mem::take(&mut self.is_held) {
            self.output.len = 0;
            self.rounds = 0;
        }
        self.is_identity = false;
        for _ in 0..ROUNDS {
            let first = self.untested.take();
            let is_done = matches!(self.stage, Stage::Idle | Stage::End) || self.is_full();
            if first.is_none() && is_done {
                break;
            }
            // SAFETY: forwarded to the caller, in this block.
            unsafe {
                if first.is_some() || self.propose(table)? {
                    self.rounds += first.is_none() as usize;
                    let mut errors: &[CellError] = &[];
                    if self.spec.residual.is_none() || self.pairs.len == 0 {
                        self.pass_all()?;
                    } else {
                        if first.is_none() {
                            self.describe_pairs(table)?;
                        }
                        let Some(state) = residual.as_deref_mut() else {
                            self.is_waiting = true;
                            return Ok(Progress::Evaluate);
                        };
                        let rows = self.pairs.len;
                        let options = Options { first: first.unwrap_or(0), ..Options::default() };
                        let next = state.evaluate_own(self.tested.columns(), rows, options)?;
                        if next < rows {
                            self.untested = Some(next);
                            self.is_held = true;
                            batch.end(0, None)?;
                            return Ok(Progress::NotDone);
                        }
                        let passing = room_for(rows, &mut self.passing)?;
                        self.passed = state.select(0, passing)?;
                        errors = state.errors();
                    }
                    self.settle(table, errors)?;
                }
                self.add_counts();
            }
        }
        if self.stage == Stage::Test && self.output.len > 0 && !self.is_full() {
            // the next pairs may fill the output
            self.is_held = true;
            batch.end(0, None)?;
            return Ok(Progress::NotDone);
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.publish(table, batch) }
    }

    /// Whether the output goes out before the driver tests more pairs.
    fn is_full(&self) -> bool {
        is_enough(self.output.len, self.wanted, self.rounds)
    }

    /// Tells which of [`ProbeDriver::pairs`] pass, by ascending position, and the errors of
    /// those that fail, whose rows are their positions.
    ///
    /// # Safety
    /// As for [`ProbeDriver::next`], and the data of the errors is readable.
    pub unsafe fn resolve(
        &mut self,
        build: &Build,
        passing: &[u32],
        errors: &[CellError],
    ) -> KernelResult<()> {
        if !self.is_waiting {
            return Err(KernelError::invalid("a test of other pairs"));
        }
        if self.build_id != build.id {
            return Err(KernelError::invalid("a probe that changes its table"));
        }
        let is_ascending = passing.windows(2).all(|pair| pair[0] < pair[1]);
        let is_inside = passing
            .last()
            .is_none_or(|&last| (last as usize) < self.pairs.len);
        if !(is_ascending && is_inside) {
            return Err(KernelError::invalid("a test of other pairs"));
        }
        room_for(passing.len(), &mut self.passing)?.copy_from_slice(passing);
        self.passed = passing.len();
        self.is_waiting = false;
        self.is_held = true;
        // SAFETY: forwarded to the caller.
        unsafe { self.settle(build.table()?, errors) }
    }

    fn pass_all(&mut self) -> KernelResult<()> {
        self.passed = self.pairs.len;
        let passing = room_for(self.passed, &mut self.passing)?;
        (0..).zip(passing).for_each(|(at, passing)| *passing = at);
        Ok(())
    }

    /// The most pairs that a list needs room for: those of a batch of output, or of all rows of
    /// the batch and the table when these are fewer. The row at which an error ended the batch
    /// may have pairs before it.
    fn most_pairs(&self, table: &Table) -> usize {
        let rows = self.rows + self.has_failed() as usize;
        BATCH_ROWS.min(rows.saturating_mul(table.rows.max(1)))
    }

    /// How many of the next pairs the consumer needs, whichever of them pass. A row of the batch
    /// brings a row for each pair that passes, or one without a match. So before a pair come no
    /// more rows than there are pairs before it and rows without any.
    fn needed_pairs(&self) -> usize {
        let unpaired = if self.spec.kind.keeps_probe() && self.spec.extension == Extension::ByKeys {
            let rows = self.rows.saturating_sub(self.next_row);
            rows.saturating_sub(self.heads.len - self.head)
        } else {
            0
        };
        let wanted = self.wanted.saturating_sub(self.output.len);
        wanted.saturating_sub(unpaired).max(1)
    }

    /// The next stage once the current pairs or extended row have been emitted.
    fn next_stage(&self) -> Stage {
        if self.has_failed() {
            return Stage::End;
        }
        let next_head = self.heads.probe().get(self.head).copied();
        let next_ext = self.extended.get(self.next_extended).copied();
        if next_ext.is_some_and(|ext| next_head.is_none_or(|head| ext < head)) {
            Stage::Extend
        } else if next_head.is_some() {
            Stage::Test
        } else if self.spec.kind.keeps_build() && self.spec.extension != Extension::ByKeys {
            Stage::MatchNullKey
        } else {
            Stage::End
        }
    }

    /// Does one round of the stage, and returns whether it left pairs to test, of which
    /// there may be none.
    ///
    /// # Safety
    /// As for [`ProbeDriver::next`].
    unsafe fn propose(&mut self, table: &Table) -> KernelResult<bool> {
        let stride = self.spec.layout.stride();
        let form = self.spec.keys.form();
        let is_unique = table.is_unique;
        let is_far = table.is_large && !is_unique;
        if self.stage == Stage::Return {
            // of the pairs that are there
            self.return_pairs(table)?;
            return Ok(false);
        }
        self.pairs.len = 0;
        let most = self.most_pairs(table);
        match self.stage {
            Stage::Walk => self.output.make_room(most)?,
            // the heads are the pairs
            Stage::Test if is_unique && !self.is_limited => {}
            Stage::Test | Stage::Decide | Stage::Extend | Stage::MatchNullKey => {
                self.pairs.make_room(most)?;
            }
            _ => {}
        }
        match self.stage {
            Stage::Idle | Stage::End | Stage::Return => {}
            Stage::Heads => {
                std::mem::swap(&mut self.heads, &mut self.output);
                self.is_identity = self.output.len == self.rows;
                self.mark_output();
                self.stage = Stage::End;
            }
            Stage::Walk => {
                let Self { heads, head, row, lines, output, tier, .. } = self;
                let cursor = Cursor { head, row, lines, is_far, limit: usize::MAX };
                with_word!(form, W => {
                    // SAFETY: the heads are rows of the built table, or its NULL row.
                    unsafe { walk::<W>(*tier, heads, cursor, stride, output) };
                });
                self.mark_output();
                if self.head == self.heads.len {
                    self.stage = Stage::End;
                }
            }
            Stage::MarkKeys => {
                if let Some(mark) = self.spec.mark {
                    with_word!(form, W => {
                        // SAFETY: as above.
                        unsafe { mark_keys::<W>(&self.heads, stride, mark) };
                    });
                }
                self.stage = Stage::End;
            }
            Stage::Test => {
                if self.is_limited && self.spec.kind.keeps_probe() {
                    self.emit_leading_unmatched(table)?;
                    if self.is_full() {
                        return Ok(false);
                    }
                }
                let returns_pairs = matches!(self.spec.kind, JoinKind::Pairs { .. });
                let limit = match (self.is_limited, returns_pairs) {
                    (false, _) => usize::MAX,
                    (true, true) => self.needed_pairs(),
                    // a pair that passes decides others
                    (true, false) => 1,
                };
                let Self {
                    spec,
                    heads,
                    head,
                    row,
                    lines,
                    pairs,
                    extended,
                    next_extended,
                    is_limited,
                    tier,
                    ..
                } = self;
                if is_unique && !*is_limited {
                    std::mem::swap(heads, pairs);
                    heads.len = 0;
                } else {
                    // Under an observed LIMIT, stop after any key-matched row at or before the
                    // next undecided NULL-key probe row so key matches test first.
                    let saved_len = heads.len;
                    if *is_limited {
                        if let Some(&ext_row) = extended.get(*next_extended) {
                            let before = heads.probe()[*head..].partition_point(|&p| p <= ext_row);
                            heads.len = *head + before;
                        }
                    }
                    let cursor = Cursor { head, row, lines, is_far, limit };
                    with_word!(form, W => {
                        // SAFETY: as above.
                        unsafe { walk::<W>(*tier, heads, cursor, stride, pairs) };
                    });
                    heads.len = saved_len;
                }
                if let Some(mark) = spec.mark.filter(|_| !returns_pairs) {
                    // SAFETY: the rows of the pairs are the table's.
                    pairs.retain(|_, row| !unsafe { is_marked(row, mark) });
                }
                // SAFETY: as above.
                unsafe { self.drop_other_keys(table) }?;
                return Ok(true);
            }
            Stage::Decide => {
                if self.is_limited {
                    return unsafe { self.propose_limited_decide(table, stride, form, is_unique) };
                }
                // a pair that passes decides those of its row
                let Self { heads, head, lines, pairs, turn, tier, .. } = self;
                *turn = *head;
                let steps = Steps {
                    stride,
                    depth: self.depth,
                    is_unique,
                    lines,
                    is_far,
                };
                self.has_more = with_word!(form, W => {
                    // SAFETY: as above.
                    unsafe { deepen::<W>(*tier, heads, head, steps, pairs) }
                });
                // SAFETY: as above.
                unsafe { self.drop_other_keys(table) }?;
                return Ok(true);
            }
            Stage::Select => self.select()?,
            Stage::Extend => {
                if self.is_limited && self.spec.kind.keeps_probe() {
                    self.emit_leading_unmatched(table)?;
                    if self.is_full() {
                        return Ok(false);
                    }
                }
                // SAFETY: forwarded to the caller.
                return unsafe { self.pair_extended(table) };
            }
            // SAFETY: forwarded to the caller.
            Stage::MatchNullKey => return unsafe { self.pair_null_key(table) },
        }
        Ok(false)
    }

    /// Notes whether each pair has equal keys.
    ///
    /// # Safety
    /// As for [`compare`].
    unsafe fn compare_pairs(&mut self, table: &Table) -> KernelResult<()> {
        let Self { spec, keys, pairs, is_equal, tier, .. } = self;
        is_equal.clear();
        is_equal.resize(pairs.len, true)?;
        // SAFETY: forwarded to the caller.
        unsafe {
            compare(
                keys,
                spec,
                table,
                *tier,
                pairs.probe(),
                pairs.build(),
                is_equal,
            )
        }
    }

    /// Drops the pairs whose keys differ, which a table with two keys of one hash brings
    /// up.
    ///
    /// # Safety
    /// As for [`ProbeDriver::next`].
    unsafe fn drop_other_keys(&mut self, table: &Table) -> KernelResult<()> {
        if table.has_collisions {
            // SAFETY: forwarded to the caller.
            unsafe { self.compare_pairs(table) }?;
            let is_equal = &self.is_equal;
            self.pairs
                .retain(|at, _| is_equal.get(at).copied().unwrap_or(false));
        }
        Ok(())
    }

    /// Notes the outcome of the test of the pairs that the last round proposed.
    ///
    /// # Safety
    /// As for [`ProbeDriver::next`], and the data of the errors is readable.
    unsafe fn settle(&mut self, table: &Table, errors: &[CellError]) -> KernelResult<()> {
        self.failing.clear();
        for (at, error) in errors.iter().enumerate() {
            self.failing.push((error.row, at as u32))?;
        }
        self.failing.sort_unstable();
        if self.stage == Stage::Decide {
            // SAFETY: forwarded to the caller.
            return unsafe { self.settle_heads(errors) };
        }
        let first = self.failing.first();
        let error = first.and_then(|&(_, at)| errors.get(at as usize)).copied();
        if self.stage == Stage::Test {
            // SAFETY: forwarded to the caller.
            return unsafe { self.settle_pairs(table, error) };
        }
        let failed_at = error.map_or(u32::MAX, |error| error.row);
        let passing = self.passing.get(..self.passed).unwrap_or_default();
        // those behind the failing pair do not count
        self.passed = passing.partition_point(|&at| at < failed_at);
        match self.stage {
            // SAFETY: forwarded to the caller, in both calls.
            Stage::Extend => unsafe { self.settle_extended(table, error) },
            Stage::MatchNullKey => unsafe { self.settle_null_key(table, error) },
            _ => Err(KernelError::invalid("a test that no one asked for")),
        }
    }

    /// Notes the rows of the pairs that passed, and returns these. If a pair failed, with
    /// `error`, the batch ends with the rows that the walk is past.
    ///
    /// # Safety
    /// As for [`ProbeDriver::settle`].
    unsafe fn settle_pairs(&mut self, table: &Table, error: Option<CellError>) -> KernelResult<()> {
        let Self { spec, passing, passed, failing, pairs, matched, .. } = self;
        let passing = passing.get(..*passed).unwrap_or_default();
        if let Some(mark) = spec.mark {
            for &at in passing {
                // SAFETY: the rows of the pairs are the table's.
                unsafe { set_mark(pairs.at(at as usize).1, mark) };
            }
        }
        if spec.kind.keeps_probe() {
            let matched = flags(matched)?;
            // no one knows whether a row that fails has a match, so it does not count as one
            // without
            let failing = failing.iter().map(|(at, _)| at);
            for &at in passing.iter().chain(failing) {
                if let Some(matched) = matched.get_mut(pairs.at(at as usize).0 as usize) {
                    *matched = 1;
                }
            }
        }
        if let Some(error) = error {
            let open = self.heads.probe().get(self.head).copied();
            // SAFETY: forwarded to the caller.
            unsafe { self.fail(error, open.unwrap_or(self.rows as u32)) }?;
            self.head = self.heads.len;
        }
        if self.spec.kind.keeps_probe() {
            self.list_lone()?;
        }
        self.returned = 0;
        self.stage = Stage::Return;
        self.return_pairs(table)
    }

    /// Lists the rows without a match among those whose pairs are all tested, from the last such
    /// row before this test on.
    fn list_lone(&mut self) -> KernelResult<()> {
        // the row where the walk stopped (or the next undecided NULL-key row) may match later
        let open = self
            .heads
            .probe()
            .get(self.head)
            .copied()
            .map_or(self.rows, |row| row as usize);
        let ext = self
            .extended
            .get(self.next_extended)
            .copied()
            .map_or(self.rows, |row| row as usize);
        let end = open.min(ext);
        let first = std::mem::replace(&mut self.next_row, end);
        // no one asks again whether these rows matched
        let matched = flags(&mut self.matched)?.get_mut(first..end);
        let matched = matched.unwrap_or_default();
        self.lone_count = list_rows(self.tier, matched, false, &mut self.lone)?;
        for row in self.lone.iter_mut().take(self.lone_count) {
            *row += first as u32;
        }
        self.returned_lone = 0;
        Ok(())
    }

    /// Emits decided unmatched probe rows before the next open key-matched or extended row when
    /// running under an observed LIMIT, stopping once the output satisfies `wanted`.
    fn emit_leading_unmatched(&mut self, table: &Table) -> KernelResult<()> {
        let open = self
            .heads
            .probe()
            .get(self.head)
            .copied()
            .map_or(self.rows, |row| row as usize);
        let ext = self
            .extended
            .get(self.next_extended)
            .copied()
            .map_or(self.rows, |row| row as usize);
        let end = open.min(ext);
        if self.next_row >= end {
            return Ok(());
        }
        let limit = self.wanted.clamp(1, BATCH_ROWS);
        if self.output.len >= limit {
            return Ok(());
        }
        self.output.make_room(self.most_pairs(table))?;
        let null_row = table.null_row();
        let matched = flags(&mut self.matched)?;
        while self.next_row < end && self.output.len < limit {
            let row = self.next_row;
            self.next_row += 1;
            if matched.get(row).copied() == Some(0) {
                self.output.put(row as u32, null_row, true);
            }
        }
        Ok(())
    }

    /// Proposes at most one pair of the next undecided probe row for a limited SEMI, ANTI, or
    /// MARK join, emitting decided unmatched rows before it in probe-row order.
    ///
    /// # Safety
    /// As for [`ProbeDriver::next`].
    unsafe fn propose_limited_decide(
        &mut self,
        table: &Table,
        stride: usize,
        form: KeyForm,
        is_unique: bool,
    ) -> KernelResult<bool> {
        let limit = self.wanted.clamp(1, BATCH_ROWS);
        loop {
            let next_head = self
                .heads
                .probe()
                .get(self.head)
                .copied()
                .map_or(self.rows, |row| row as usize);
            if self.next_row < next_head {
                if self.spec.kind == JoinKind::Semi {
                    self.next_row = next_head;
                } else {
                    self.output.make_room(self.rows.min(BATCH_ROWS))?;
                    while self.next_row < next_head && self.output.len < limit {
                        let row = self.next_row as u32;
                        self.next_row += 1;
                        self.output.put(row, 0, true);
                    }
                    if self.output.len >= limit {
                        return Ok(false);
                    }
                }
            }
            if self.head >= self.heads.len {
                self.stage = Stage::End;
                return Ok(false);
            }
            let (probe, head_val) = self.heads.at(self.head);
            if head_val == 0 {
                self.head += 1;
                self.next_row = probe as usize + 1;
                if self.spec.kind != JoinKind::Semi {
                    self.output.make_room(self.rows.min(BATCH_ROWS))?;
                    self.output.put(probe, 0, true);
                    if self.output.len >= limit {
                        return Ok(false);
                    }
                }
                continue;
            }
            let build = head_address(head_val);
            let count = head_count(head_val);
            let next_build = if is_unique {
                0
            } else if count > 1 {
                pack_head(build + stride as u64, (count - 1) as u64)
            } else if count == 1 {
                0
            } else {
                // SAFETY: `build` is a row of the built table, `stride` bytes apart.
                with_word!(form, W => unsafe { following::<W>(build, stride) })
            };
            if let Some(slot) = self.heads.build.get_mut(self.head) {
                *slot = next_build;
            }
            self.pairs.put(probe, build, true);
            // SAFETY: forwarded to the caller.
            unsafe { self.drop_other_keys(table) }?;
            if self.pairs.len == 0 {
                continue;
            }
            return Ok(true);
        }
    }

    /// Settles the single pair proposed by [`ProbeDriver::propose_limited_decide`].
    ///
    /// # Safety
    /// As for [`ProbeDriver::settle`].
    unsafe fn settle_limited_decide(&mut self, errors: &[CellError]) -> KernelResult<()> {
        let (probe, next_build) = self.heads.at(self.head);
        if self.passed > 0 {
            if let Some(flag) = flags(&mut self.matched)?.get_mut(probe as usize) {
                *flag = 1;
            }
            self.head += 1;
            self.next_row = probe as usize + 1;
            if self.spec.kind != JoinKind::Anti {
                self.output.make_room(self.rows.min(BATCH_ROWS))?;
                self.output.put(probe, 1, true);
            }
        } else if let Some(&error) = self
            .failing
            .first()
            .and_then(|&(_, at)| errors.get(at as usize))
        {
            self.head = self.heads.len;
            // SAFETY: forwarded to the caller.
            unsafe { self.fail(error, probe) }?;
            self.stage = Stage::End;
        } else if next_build == 0 {
            self.head += 1;
            self.next_row = probe as usize + 1;
            if self.spec.kind != JoinKind::Semi {
                self.output.make_room(self.rows.min(BATCH_ROWS))?;
                self.output.put(probe, 0, true);
            }
        }
        if self.head == self.heads.len && self.next_row >= self.rows {
            self.stage = Stage::End;
        }
        Ok(())
    }

    /// Notes which rows found their pair, and keeps the heads of those with pairs left.
    ///
    /// # Safety
    /// As for [`ProbeDriver::settle`].
    unsafe fn settle_heads(&mut self, errors: &[CellError]) -> KernelResult<()> {
        if self.is_limited {
            // SAFETY: forwarded to the caller.
            return unsafe { self.settle_limited_decide(errors) };
        }
        let Self {
            heads, pairs, passing, passed, failing, matched, ..
        } = self;
        let passing = passing.get(..*passed).unwrap_or_default();
        let row_of = |at: u32| pairs.at(at as usize).0;
        // the first pair of a row that passes, or else fails, decides it
        let failed = failing.iter().find(|&&(at, _)| {
            let before = passing.partition_point(|&passing| passing < at);
            let last = before.checked_sub(1).and_then(|last| passing.get(last));
            last.is_none_or(|&last| row_of(last) != row_of(at))
        });
        let failed = failed.map(|&(at, error)| (row_of(at), error));
        let matched = flags(matched)?;
        for &at in passing {
            if let Some(matched) = matched.get_mut(row_of(at) as usize) {
                *matched = 1;
            }
        }
        let count = std::mem::replace(&mut heads.len, self.kept);
        if self.has_more {
            for turn in self.turn..self.head {
                let (probe, next) = heads.at(turn);
                let is_matched = matched.get(probe as usize).is_some_and(|&flag| flag != 0);
                heads.put(probe, next, (next != 0) & !is_matched);
            }
        }
        self.kept = std::mem::replace(&mut heads.len, count);
        if let Some((row, error)) = failed {
            // no later row counts any more
            self.head = self.heads.len;
            let kept = self.heads.probe().get(..self.kept).unwrap_or_default();
            self.kept = kept.partition_point(|&probe| probe < row);
            let error = errors.get(error as usize).copied().unwrap_or_default();
            // SAFETY: forwarded to the caller.
            unsafe { self.fail(error, row) }?;
        }
        if self.head == self.heads.len {
            self.heads.len = self.kept;
            self.kept = 0;
            self.head = 0;
            self.depth = (self.depth * 2).min(BATCH_ROWS);
            if self.heads.len == 0 {
                self.stage = Stage::Select;
            }
        }
        Ok(())
    }

    /// Returns the rows of the batch by whether they matched.
    fn select(&mut self) -> KernelResult<()> {
        self.stage = Stage::End;
        let wants_matched = self.spec.kind == JoinKind::Semi;
        let target = &mut self.output.probe;
        let rows = list_rows(self.tier, flags(&mut self.matched)?, wants_matched, target)?;
        // the batch may end before some of them
        let rows = self.output.probe.get(..rows).unwrap_or_default();
        self.output.len = rows.partition_point(|&row| (row as usize) < self.rows);
        self.is_identity = self.output.len == self.rows;
        Ok(())
    }

    /// Returns the pairs that passed the last test, and in their place the rows of the batch
    /// that it left without a match, until the output is full.
    fn return_pairs(&mut self, table: &Table) -> KernelResult<()> {
        let kind = self.spec.kind;
        let has_all = match kind {
            JoinKind::Pairs { .. } if kind.keeps_probe() => self.return_kept(table)?,
            JoinKind::Pairs { .. } => self.return_passing(table)?,
            _ => true,
        };
        if !has_all {
            return Ok(());
        }
        self.stage = self.next_stage();
        Ok(())
    }

    /// Adds the pairs that passed to the output, and in their place the rows of the batch without
    /// a match, as far as it has room. Returns whether it has all of them.
    fn return_kept(&mut self, table: &Table) -> KernelResult<bool> {
        self.output.make_room(self.most_pairs(table))?;
        let Self {
            passing,
            passed,
            pairs,
            output,
            returned,
            lone,
            lone_count,
            returned_lone,
            ..
        } = self;
        let passing = passing.get(..*passed).unwrap_or_default();
        let lone = lone.get(..*lone_count).unwrap_or_default();
        let null_row = table.null_row();
        while let (Some(&at), Some(&row)) = (passing.get(*returned), lone.get(*returned_lone)) {
            if output.len == BATCH_ROWS {
                return Ok(false);
            }
            let (probe, build) = pairs.at(at as usize);
            let is_pair = probe < row;
            let build = select_unpredictable(is_pair, build, null_row);
            output.put(probe.min(row), build, true);
            *returned += is_pair as usize;
            *returned_lone += !is_pair as usize;
        }
        let left = lone.get(*returned_lone..).unwrap_or_default();
        if left.is_empty() {
            return self.return_passing(table);
        }
        let count = left.len().min(BATCH_ROWS - output.len);
        output.add(left.get(..count).unwrap_or_default(), null_row);
        *returned_lone += count;
        Ok(count == left.len())
    }

    /// Adds the pairs that passed to the output, as far as it has room. Returns whether it has
    /// all of them.
    fn return_passing(&mut self, table: &Table) -> KernelResult<bool> {
        if self.output.len == 0 && self.returned == 0 && self.passed == self.pairs.len {
            std::mem::swap(&mut self.output, &mut self.pairs);
            self.is_identity = table.is_unique && self.output.len == self.rows;
            return Ok(true);
        }
        self.output.make_room(self.most_pairs(table))?;
        let Self { passing, passed, pairs, output, returned, tier, .. } = self;
        let left = passing.get(*returned..*passed).unwrap_or_default();
        let count = left.len().min(BATCH_ROWS - output.len);
        let positions = left.get(..count).unwrap_or_default();
        let places = output.len..output.len + count;
        let probe = output.probe.get_mut(places.clone()).unwrap_or_default();
        dispatch(
            *tier,
            TakeAt { list: pairs.probe(), positions, target: probe },
        );
        let build = output.build.get_mut(places).unwrap_or_default();
        dispatch(
            *tier,
            TakeAt { list: pairs.build(), positions, target: build },
        );
        output.len += count;
        *returned += count;
        Ok(count == left.len())
    }

    /// Finds the rows whose keys are all NULL, for a join that keeps no other row without a
    /// match, and these if no build row passes the residual. When the join also keeps unmatched
    /// build rows, records the complement (`non_null_probes`) so [`Stage::MatchNullKey`] never
    /// re-evaluates `(null_probe, null_build)` pairs already tested in [`Stage::Test`].
    fn find_extended(&mut self, table: &Table) -> KernelResult<()> {
        let keeps_probe = self.spec.kind.keeps_probe();
        if keeps_probe {
            flags(&mut self.matched)?.fill(1);
        }
        self.pairs.len = 0;
        self.pairs.make_room(self.rows)?;
        let unequal = self.keys.unequal().unwrap_or_default();
        for (at, &word) in self.keys.words().iter().take(self.rows).enumerate() {
            // a key that equals none may read as NULL
            let is_null = word == table.null_key.word && unequal.get(at) != Some(&true);
            self.pairs.put(at as u32, table.null_row(), is_null);
        }
        if self.spec.keys.form() == KeyForm::Hash {
            // SAFETY: the NULL row holds the NULL of each key column.
            unsafe { self.compare_pairs(table) }?;
            let is_equal = &self.is_equal;
            self.pairs
                .retain(|at, _| is_equal.get(at).copied().unwrap_or(false));
        }
        self.extended.clear();
        self.extended.extend_from_slice(self.pairs.probe())?;
        if keeps_probe {
            note(&mut self.matched, &self.extended, false)?;
            self.next_extended = 0;
            self.next_build = (0, 0);
        } else {
            self.next_extended = self.extended.len();
        }
        if self.spec.kind.keeps_build() {
            self.non_null_probes.clear();
            let non_null_len = self.rows.saturating_sub(self.extended.len());
            self.non_null_probes.reserve(non_null_len)?;
            let mut ext_idx = 0usize;
            for at in 0..self.rows as u32 {
                if self.extended.get(ext_idx) == Some(&at) {
                    ext_idx += 1;
                } else {
                    self.non_null_probes.push(at)?;
                }
            }
        }
        Ok(())
    }

    fn reads(&self) -> ResidualReads {
        match self.spec.extension {
            Extension::ByResidual(reads) => reads,
            Extension::ByKeys => ResidualReads::Both,
        }
    }

    /// Advances `self.next_build` to the next build row in `table.runs` whose key is NOT all-NULL,
    /// returning its address, or `None` when no non-NULL-key build rows remain.
    ///
    /// # Safety
    /// The rows of `table` are readable.
    unsafe fn next_non_null_build(&mut self, table: &Table) -> KernelResult<Option<u64>> {
        let stride = self.spec.layout.stride() as u64;
        while let Some(run) = table.runs.get(self.next_build.0) {
            if self.next_build.1 >= run.rows {
                self.next_build = (self.next_build.0 + 1, 0);
                continue;
            }
            let addr = run.start as u64 + self.next_build.1 as u64 * stride;
            if addr >= table.null_key.first && addr < table.null_key.end {
                if !table.has_collisions {
                    // Skip the entire contiguous NULL-key run in O(1).
                    let run_end = run.start as u64 + run.rows as u64 * stride;
                    let skip_end = table.null_key.end.min(run_end);
                    self.next_build.1 = ((skip_end - run.start as u64) / stride) as usize;
                    continue;
                }
                // SAFETY: `addr` is a row of `table`, and `null_row` has the same layout.
                if unsafe { self.spec.has_same_key(table.null_row(), addr) }? {
                    self.next_build.1 += 1;
                    continue;
                }
            }
            self.next_build.1 += 1;
            return Ok(Some(addr));
        }
        Ok(None)
    }

    /// Emits any newly decided unmatched rows after an extended row finishes under an observed
    /// LIMIT, then advances to the next stage in probe-row order.
    fn finish_extended_row(&mut self, table: &Table) -> KernelResult<()> {
        self.list_lone()?;
        self.passed = 0;
        self.returned = 0;
        self.stage = Stage::Return;
        self.return_pairs(table)
    }

    /// Pairs the next row with a NULL key with non-NULL-key build rows (skipping NULL-key build
    /// rows so `(null_probe, null_build)` pairs evaluate strictly once in [`Stage::Test`]), and
    /// returns whether there are pairs to test.
    ///
    /// # Safety
    /// As for [`ProbeDriver::next`].
    unsafe fn pair_extended(&mut self, table: &Table) -> KernelResult<bool> {
        let left = self.extended.get(self.next_extended..).unwrap_or_default();
        let Some(&row) = left.first() else {
            self.stage = if self.is_limited {
                self.next_stage()
            } else {
                Stage::Test
            };
            return Ok(false);
        };
        if self.is_limited && flags(&mut self.matched)?.get(row as usize) == Some(&1) {
            // A NULL-key probe row that already matched in Stage::Test needs no extension test.
            self.next_extended += 1;
            self.next_build = (0, 0);
            self.finish_extended_row(table)?;
            return Ok(false);
        }
        let known = match table.rows {
            0 => Some(false),
            _ => self.is_passed_by_build,
        };
        if let Some(is_passed) = known {
            if self.is_limited {
                note(&mut self.matched, &[row], is_passed)?;
                self.next_extended += 1;
                self.next_build = (0, 0);
                self.finish_extended_row(table)?;
                return Ok(false);
            }
            // the same for every row
            note(&mut self.matched, left, is_passed)?;
            self.next_extended = self.extended.len();
            self.stage = Stage::Test;
            return Ok(false);
        }
        let is_probe_read = self.reads() == ResidualReads::Probe;
        // a pair that passes decides the row
        let most = if self.is_limited { 1 } else { BATCH_ROWS };
        let start_build = self.next_build;
        if is_probe_read {
            // SAFETY: forwarded to the caller.
            if let Some(build_row) = unsafe { self.next_non_null_build(table) }? {
                // any non-NULL-key build row stands for all; under LIMIT test only the current row
                if self.is_limited {
                    self.pairs.put(row, build_row, true);
                } else {
                    for &ext_row in self.extended.get(self.next_extended..).unwrap_or_default() {
                        self.pairs.put(ext_row, build_row, true);
                    }
                }
                return Ok(true);
            }
            self.is_passed_by_build = Some(false);
            if self.is_limited {
                note(&mut self.matched, &[row], false)?;
                self.next_extended += 1;
                self.next_build = (0, 0);
                self.finish_extended_row(table)?;
            } else {
                let left = self.extended.get(self.next_extended..).unwrap_or_default();
                note(&mut self.matched, left, false)?;
                self.next_extended = self.extended.len();
                self.stage = Stage::Test;
            }
            return Ok(false);
        }
        while self.pairs.len < most {
            // SAFETY: forwarded to the caller.
            let Some(build_row) = unsafe { self.next_non_null_build(table) }? else {
                break;
            };
            self.pairs.put(row, build_row, true);
        }
        if self.pairs.len == 0 {
            if start_build == (0, 0) {
                // No non-NULL-key build rows exist in the entire table.
                self.is_passed_by_build = Some(false);
                if self.is_limited {
                    note(&mut self.matched, &[row], false)?;
                    self.next_extended += 1;
                    self.next_build = (0, 0);
                    self.finish_extended_row(table)?;
                } else {
                    let left = self.extended.get(self.next_extended..).unwrap_or_default();
                    note(&mut self.matched, left, false)?;
                    self.next_extended = self.extended.len();
                    self.stage = Stage::Test;
                }
            } else {
                if self.reads() == ResidualReads::Build {
                    self.is_passed_by_build = Some(false);
                }
                note(&mut self.matched, &[row], false)?;
                self.next_extended += 1;
                self.next_build = (0, 0);
                if self.is_limited {
                    self.finish_extended_row(table)?;
                }
            }
            return Ok(false);
        }
        Ok(true)
    }

    /// # Safety
    /// As for [`ProbeDriver::settle`].
    unsafe fn settle_extended(
        &mut self,
        table: &Table,
        error: Option<CellError>,
    ) -> KernelResult<()> {
        let reads = self.reads();
        let is_limited = self.is_limited;
        let Self { matched, pairs, passing, extended, .. } = self;
        if reads == ResidualReads::Probe {
            if is_limited {
                if error.is_none() {
                    let row = extended.get(self.next_extended).copied().unwrap_or(0);
                    note(matched, &[row], self.passed > 0)?;
                    self.next_extended += 1;
                    self.next_build = (0, 0);
                    return self.finish_extended_row(table);
                }
            } else {
                // a pair for each row, up to the one that fails
                note(matched, pairs.probe(), false)?;
                for &at in passing.iter().take(self.passed) {
                    note(matched, &[pairs.at(at as usize).0], true)?;
                }
                self.next_extended = extended.len();
            }
        } else {
            let is_passed = self.passed > 0;
            let is_last = table.runs.get(self.next_build.0).is_none();
            if !is_passed && error.is_none() && !is_last {
                return Ok(());
            }
            if is_passed || error.is_none() {
                let row = extended.get(self.next_extended).copied().unwrap_or(0);
                note(matched, &[row], is_passed)?;
                self.next_extended += 1;
                self.next_build = (0, 0);
                if reads == ResidualReads::Build {
                    self.is_passed_by_build = Some(is_passed);
                }
                if is_limited {
                    return self.finish_extended_row(table);
                }
                return Ok(());
            }
        }
        if let Some(error) = error {
            let (row, _) = self.pairs.at(error.row as usize);
            // SAFETY: forwarded to the caller.
            unsafe { self.fail(error, row) }?;
            self.heads.len = self.heads.probe().partition_point(|&head| head < row);
            self.next_extended = self.extended.len();
            if is_limited {
                return self.finish_extended_row(table);
            }
            self.stage = Stage::Test;
        }
        Ok(())
    }

    /// Pairs the build rows with a NULL key with non-NULL-key probe rows of the batch (skipping
    /// NULL-key probe rows already paired in [`Stage::Test`]), and returns whether there are pairs
    /// to test.
    ///
    /// # Safety
    /// As for [`ProbeDriver::next`].
    unsafe fn pair_null_key(&mut self, table: &Table) -> KernelResult<bool> {
        let Some(mark) = self.spec.mark else {
            return Err(KernelError::invalid("a table without marks"));
        };
        let is_matched = &table.is_null_key_matched;
        let is_done = match self.reads() {
            ResidualReads::Both => false,
            ResidualReads::Probe => is_matched.load(Ordering::Relaxed),
            ResidualReads::Build => self.is_null_key_tested,
        };
        if self.non_null_probes.is_empty()
            || is_done
            || (self.null_key_row == 0 && self.null_key_current == 0)
        {
            self.stage = Stage::End;
            return Ok(false);
        }
        if self.reads() == ResidualReads::Probe {
            if self.null_key_current == 0 {
                let stride = self.spec.layout.stride();
                for _ in 0..BATCH_ROWS {
                    let row = self.null_key_row;
                    if row == 0 {
                        self.stage = Stage::End;
                        return Ok(false);
                    }
                    // SAFETY: the row is one of the table, and so is the NULL row by its layout.
                    let is_open = unsafe {
                        with_word!(self.spec.keys.form(), W => {
                            self.null_key_row = following::<W>(row, stride);
                        });
                        !is_marked(row, mark) && self.spec.has_same_key(table.null_row(), row)?
                    };
                    if !is_open && row == self.null_key_open {
                        self.null_key_open = self.null_key_row;
                    }
                    if is_open {
                        self.null_key_current = row;
                        break;
                    }
                }
                if self.null_key_current == 0 {
                    if self.null_key_row == 0 {
                        self.stage = Stage::End;
                    }
                    return Ok(false);
                }
            }
            if self.is_limited {
                let Some(&probe_row) = self.non_null_probes.get(self.null_key_probe) else {
                    self.null_key_current = 0;
                    self.null_key_probe = 0;
                    self.stage = Stage::End;
                    return Ok(false);
                };
                self.pairs.put(probe_row, self.null_key_current, true);
            } else {
                for &probe_row in self.non_null_probes.iter() {
                    self.pairs.put(probe_row, self.null_key_current, true);
                }
            }
            return Ok(true);
        }
        let stride = self.spec.layout.stride();
        let is_build_read = self.reads() == ResidualReads::Build;
        if !is_build_read && self.is_limited && self.null_key_current != 0 {
            if let Some(&probe_row) = self.non_null_probes.get(self.null_key_probe) {
                self.pairs.put(probe_row, self.null_key_current, true);
                return Ok(true);
            }
            self.null_key_current = 0;
            self.null_key_probe = 0;
        }
        let most = if self.is_limited {
            self.wanted.clamp(1, BATCH_ROWS)
        } else {
            BATCH_ROWS
        };
        let first_probe = self.non_null_probes[0];
        // a call looks at a bounded number of rows, however many have a match
        for _ in 0..BATCH_ROWS {
            let row = self.null_key_row;
            if row == 0 || self.pairs.len == most {
                break;
            }
            // SAFETY: the row is one of the table, and so is the NULL row by its layout.
            let is_open = unsafe {
                with_word!(self.spec.keys.form(), W => {
                    self.null_key_row = following::<W>(row, stride);
                });
                !is_marked(row, mark) && self.spec.has_same_key(table.null_row(), row)?
            };
            if !is_open && row == self.null_key_open {
                self.null_key_open = self.null_key_row;
            }
            if is_build_read {
                self.pairs.put(first_probe, row, is_open);
            } else if is_open {
                if self.is_limited {
                    self.null_key_current = row;
                    self.null_key_probe = 0;
                    self.pairs.put(first_probe, row, true);
                } else {
                    for &probe_row in self.non_null_probes.iter() {
                        self.pairs.put(probe_row, row, true);
                    }
                }
                break;
            }
        }
        // with the last row the stage ends, whatever it paired
        Ok(self.pairs.len > 0 || (self.null_key_row == 0 && self.null_key_current == 0))
    }

    /// # Safety
    /// As for [`ProbeDriver::settle`].
    unsafe fn settle_null_key(
        &mut self,
        table: &Table,
        error: Option<CellError>,
    ) -> KernelResult<()> {
        let mark = self.spec.mark.unwrap_or(0);
        let passing = self.passing.get(..self.passed).unwrap_or_default();
        let mut is_failed = error.is_some();
        match self.reads() {
            ResidualReads::Both => {
                if let Some(&first) = passing.first() {
                    // SAFETY: the rows of the pairs are the table's.
                    unsafe { set_mark(self.pairs.at(first as usize).1, mark) };
                    // one row is enough, whatever fails behind it
                    is_failed = false;
                    self.null_key_current = 0;
                    self.null_key_probe = 0;
                } else if self.is_limited && self.null_key_current != 0 {
                    self.null_key_probe += 1;
                    if self.null_key_probe >= self.non_null_probes.len() {
                        self.null_key_current = 0;
                        self.null_key_probe = 0;
                    }
                }
            }
            ResidualReads::Build => {
                for &at in passing {
                    // SAFETY: as above.
                    unsafe { set_mark(self.pairs.at(at as usize).1, mark) };
                }
                self.is_null_key_tested = self.null_key_row == 0;
            }
            ResidualReads::Probe => {
                if !passing.is_empty() {
                    let is_matched = &table.is_null_key_matched;
                    is_matched.store(true, Ordering::Relaxed);
                    is_failed = false;
                    self.null_key_current = 0;
                    self.null_key_probe = 0;
                    self.stage = Stage::End;
                } else if self.is_limited {
                    self.null_key_probe += 1;
                    if self.null_key_probe >= self.non_null_probes.len() {
                        self.null_key_current = 0;
                        self.null_key_probe = 0;
                        self.stage = Stage::End;
                    }
                } else {
                    self.null_key_current = 0;
                    self.null_key_probe = 0;
                    self.stage = Stage::End;
                }
            }
        }
        if let Some(error) = error.filter(|_| is_failed) {
            let (row, _) = self.pairs.at(error.row as usize);
            // SAFETY: forwarded to the caller.
            unsafe { self.fail(error, row) }?;
            self.null_key_current = 0;
            self.null_key_probe = 0;
            self.stage = Stage::End;
        }
        Ok(())
    }

    /// Marks the build rows of the output, if the join returns some without a match.
    fn mark_output(&mut self) {
        if let Some(mark) = self.spec.mark {
            for &row in self.output.build() {
                // SAFETY: the rows of the output are the table's, or its NULL row, whose mark
                // no one reads.
                unsafe { set_mark(row, mark) };
            }
        }
    }

    /// Turns the output of a join that counts into the number of its rows.
    ///
    /// # Safety
    /// As for [`ProbeDriver::next`].
    unsafe fn add_counts(&mut self) {
        if let Some(count) = self.spec.count {
            for &row in self.output.build() {
                // SAFETY: the count lies in the row, which nothing writes any more.
                self.count += unsafe { ((row as usize + count) as *const u64).read_unaligned() };
            }
            self.output.len = 0;
        }
    }

    /// Describes the columns that the residual reads of the pairs.
    ///
    /// # Safety
    /// As for [`ProbeDriver::next`].
    unsafe fn describe_pairs(&mut self, table: &Table) -> KernelResult<()> {
        let Self { spec, pairs, tested, batch, .. } = self;
        tested.clear();
        // SAFETY: the pairs hold rows of the table and of the batch, and stay as they are
        // until their test ends, in this block.
        unsafe {
            tested.borrow_rows(pairs.probe());
            for column in spec.residual.iter().flat_map(|columns| columns.iter()) {
                match column {
                    PairColumn::Probe(column) => {
                        tested.select(batch.get(*column as usize).ok_or_else(no_column)?)?
                    }
                    PairColumn::Build(field) => tested.gather(
                        &spec.layout,
                        std::slice::from_ref(field),
                        pairs.build(),
                        &table.symbols,
                        &table.failed,
                        table.is_large,
                    )?,
                }
            }
        }
        tested.end(pairs.len, None)
    }

    /// Writes the output to `batch`, and tells what comes next.
    ///
    /// # Safety
    /// As for [`ProbeDriver::next`].
    unsafe fn publish(&mut self, table: &Table, batch: &mut RowBatch) -> KernelResult<Progress> {
        let rows = self.output.len;
        let progress = match self.stage {
            Stage::Idle => Progress::NeedsInput,
            Stage::End if !self.has_failed() => {
                self.stage = Stage::Idle;
                Progress::NeedsInput
            }
            Stage::End if rows == 0 => {
                self.stage = Stage::Idle;
                Progress::Failed
            }
            _ if rows > 0 => Progress::HasOutput,
            _ => Progress::NotDone,
        };
        if rows > 0 {
            // SAFETY: forwarded to the caller.
            unsafe { self.write_output(table, batch) }?;
        }
        let failure = self.failure.records().first();
        batch.end(rows, failure.filter(|_| progress == Progress::Failed))?;
        Ok(progress)
    }

    /// # Safety
    /// As for [`ProbeDriver::next`].
    unsafe fn write_output(&mut self, table: &Table, batch: &mut RowBatch) -> KernelResult<()> {
        let Self { spec, output, links, tier, .. } = self;
        if !self.is_identity {
            batch.take_rows(&mut output.probe, output.len)?;
        }
        for column in self.batch.iter() {
            if self.is_identity {
                batch.add(*column)?;
            } else {
                // SAFETY: the output holds rows of the batch.
                unsafe { batch.select(column) }?;
            }
        }
        // SAFETY: the output holds rows of the table, which is built.
        unsafe {
            write_build(
                spec,
                table,
                output.build(),
                links.as_deref_mut(),
                table.is_large,
                table.is_large,
                *tier,
                batch,
            )
        }?;
        Ok(())
    }
}

/// Resolves linked payload row addresses from `rows` into `links`.
///
/// # Safety
/// Every address in `rows` points to an entry row of `spec` (or `table.null_row`), which holds a
/// valid payload row address at `link_offset`.
#[inline]
unsafe fn resolve_links(
    rows: &[u64],
    link_offset: usize,
    links: &mut AcVec<u64>,
) -> KernelResult<()> {
    let dst = room_for(rows.len(), links)?;
    for (to, &row) in dst.iter_mut().zip(rows) {
        // SAFETY: forwarded to the caller.
        *to = unsafe { ((row as usize + link_offset) as *const u64).read_unaligned() };
    }
    Ok(())
}

/// Gathers `fields` (inline and/or linked) from `rows` into `batch`, preserving exact column order.
/// When `links_ready` is false and a linked field is encountered, resolves `links` once.
///
/// # Safety
/// The addresses in `rows` are entry rows of `table` (or `table.null_row`), and what they point at
/// is still there.
#[allow(clippy::too_many_arguments)]
pub(super) unsafe fn gather_stored(
    spec: &JoinSpec,
    table: &Table,
    fields: &[StoredField],
    rows: &[u64],
    mut links: Option<&mut AcVec<u64>>,
    links_ready: &mut bool,
    is_far_inline: bool,
    is_far_linked: bool,
    batch: &mut RowBatch,
) -> KernelResult<()> {
    const RUN_CAP: usize = 64;
    let mut run = [0u32; RUN_CAP];
    let mut at = 0;
    while at < fields.len() {
        let is_linked = matches!(fields[at], StoredField::Linked(_));
        let mut len = 0;
        while at < fields.len() && len < RUN_CAP {
            match (is_linked, fields[at]) {
                (false, StoredField::Inline(field)) | (true, StoredField::Linked(field)) => {
                    run[len] = field;
                    len += 1;
                    at += 1;
                }
                _ => break,
            }
        }
        if !is_linked {
            // SAFETY: forwarded to the caller.
            unsafe {
                batch.gather(
                    &spec.layout,
                    &run[..len],
                    rows,
                    &table.symbols,
                    &table.failed,
                    is_far_inline,
                )
            }?;
        } else {
            let values = spec
                .values
                .as_ref()
                .ok_or_else(|| KernelError::invalid("a join has no linked values"))?;
            let table_values = table
                .values
                .as_deref()
                .ok_or_else(|| KernelError::invalid("a table has no linked values"))?;
            let links = links
                .as_deref_mut()
                .ok_or_else(|| KernelError::invalid("a probe has no links buffer"))?;
            if !*links_ready {
                // SAFETY: forwarded to the caller.
                unsafe { resolve_links(rows, values.link, links) }?;
                *links_ready = true;
            }
            let payload_rows = links.get(..rows.len()).unwrap_or_default();
            // SAFETY: each resolved link points at a payload row in `table.sources` or `table.values._null_values`.
            unsafe {
                batch.gather(
                    &values.layout,
                    &run[..len],
                    payload_rows,
                    &table_values.symbols,
                    &table_values.failed,
                    is_far_linked,
                )
            }?;
        }
    }
    Ok(())
}

/// Adds the build columns of the output for `rows` to `batch`.
///
/// # Safety
/// The addresses are those of rows of the table, or of its NULL row, and what they point at is
/// still there.
#[allow(clippy::too_many_arguments)]
unsafe fn write_build(
    spec: &JoinSpec,
    table: &Table,
    rows: &[u64],
    mut links: Option<&mut AcVec<u64>>,
    is_far_inline: bool,
    is_far_linked: bool,
    tier: Tier,
    batch: &mut RowBatch,
) -> KernelResult<()> {
    let mut links_ready = false;
    // SAFETY: forwarded to the caller.
    unsafe {
        gather_stored(
            spec,
            table,
            &spec.output,
            rows,
            links.as_deref_mut(),
            &mut links_ready,
            is_far_inline,
            is_far_linked,
            batch,
        )
    }?;
    let Some(deferred) = &spec.deferred else {
        return Ok(());
    };
    let absent = |ty: SqlType| ColumnDesc {
        layout: layout::ABSENT,
        ty: ty.code(),
        ..ColumnDesc::default()
    };
    let Some(numbers) = table.returned_numbers() else {
        // SAFETY: forwarded to the caller.
        unsafe {
            gather_stored(
                spec,
                table,
                deferred,
                rows,
                links,
                &mut links_ready,
                is_far_inline,
                is_far_linked,
                batch,
            )
        }?;
        return batch.add(absent(SqlType::INT));
    };
    for &field in deferred.iter() {
        batch.add(absent(spec.field_type(field)?))?;
    }
    batch.compute(SqlType::INT, 0, |column, _| {
        numbers.number_all(tier, rows, column.dense(rows.len())?);
        Ok(())
    })
}

/// Notes of each row in `rows` whether it matched.
fn note(matched: &mut OwnedVector, rows: &[u32], is_matched: bool) -> KernelResult<()> {
    let matched = flags(matched)?;
    for &row in rows {
        if let Some(matched) = matched.get_mut(row as usize) {
            *matched = is_matched as u8;
        }
    }
    Ok(())
}

#[cold]
fn no_column() -> KernelError {
    KernelError::invalid("a batch lacks a column of the join")
}

/// Puts the row `other` in the place of each of `rows` whose key differs.
struct KeepEqual<'a> {
    is_equal: &'a [bool],
    rows: &'a mut [u64],
    other: u64,
}

impl SimdTask for KeepEqual<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        for (row, &is_equal) in self.rows.iter_mut().zip(self.is_equal) {
            *row = select_unpredictable(is_equal, *row, self.other);
        }
    }
}

/// The search for the keys of the first `rows` rows of a batch in a table.
struct Search<'a> {
    spec: &'a JoinSpec,
    table: &'a Table,
    keys: &'a KeyReader,
    /// The rows by the symbols of the batch, and their dictionary, when the search goes by them.
    by_symbol: Option<(&'a RowsBySymbol, &'a Symbols)>,
    rows: usize,
    tier: Tier,
}

impl Search<'_> {
    /// Tells `found` what the table has for the key of each row, and returns it.
    ///
    /// # Safety
    /// The table is built, and `keys` has the hashes that its index needs, or those of the
    /// symbols of the batch.
    unsafe fn run<F: Found>(&self, found: F) -> KernelResult<F> {
        let Self { spec, table, keys, by_symbol, rows, tier } = *self;
        let words = keys.words().get(..rows).unwrap_or_default();
        let stride = spec.layout.stride();
        if let (Some((by_symbol, own)), [Some(keys)]) = (by_symbol, &*table.key_symbols) {
            let finder = Finder { table, keys, own, stride, tier };
            // SAFETY: forwarded to the caller.
            return unsafe { by_symbol.search(words, finder, found) };
        }
        let hashes = keys.hashes().get(..rows).unwrap_or_default();
        let (index, is_large) = (&table.index, table.is_large);
        with_word!(spec.keys.form(), W => {
            // SAFETY: forwarded to the caller.
            unsafe { index.search::<W, F>(tier, words, hashes, stride, is_large, found) }
        })
    }
}

/// Clears `is_equal[i]` where the key of the row `at[i]` of the batch differs from that of the
/// table's row at `rows[i]`.
///
/// # Safety
/// `keys` holds the batch, whose texts are readable, and so are those of the table's rows.
unsafe fn compare(
    keys: &KeyReader,
    spec: &JoinSpec,
    table: &Table,
    tier: Tier,
    at: &[u32],
    rows: &[u64],
    is_equal: &mut [bool],
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller, in both calls.
    unsafe {
        if table.is_large {
            keys.compare_far(&spec.layout, tier, at, rows, is_equal)
        } else {
            keys.compare(&spec.layout, tier, at, rows, is_equal)
        }
    }
}

/// Where a walk over the rows of the keys that a batch found goes on.
struct Cursor<'a> {
    /// The next head, and the next row of its key, or 0 at the first one.
    head: &'a mut usize,
    row: &'a mut u64,
    /// See [`ProbeDriver::lines`].
    lines: &'a mut usize,
    /// Whether the walk asks for the rows ahead.
    is_far: bool,
    /// The most pairs that the list is to hold.
    limit: usize,
}

struct WalkTask<'a, W> {
    heads: &'a PairList,
    cursor: Cursor<'a>,
    stride: usize,
    pairs: &'a mut PairList,
    _word: PhantomData<W>,
}

impl<W: StoredWord> SimdTask for WalkTask<'_, W> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { heads, cursor, stride, pairs, .. } = self;
        let Cursor { head, row, lines, is_far, limit } = cursor;
        let max_room = pairs
            .room
            .min(pairs.probe.len().saturating_sub(WALK_SLACK))
            .min(pairs.build.len().saturating_sub(WALK_SLACK));
        let limit = limit.min(max_room);
        let (to_probe, to_build) = (pairs.probe.as_mut_ptr(), pairs.build.as_mut_ptr());
        let (first_head, first_len) = (*head, pairs.len);
        let mut len = pairs.len;
        let mut next = *row;
        let stride64 = stride as u64;
        let strides = u64x4::from_array([0, stride64, stride64 * 2, stride64 * 3]);
        let step4 = u64x4::splat(stride64 * 4);
        let mut next_prefetch = *head;
        while *head < heads.len && len < limit {
            let (probe, first) = heads.at(*head);
            let cur = if next == 0 { first } else { next };
            let count = head_count(cur);
            if count != 0 {
                if is_far && *head >= next_prefetch {
                    // `WalkTask` skips touching build rows when the packed count is known;
                    // prefetch the lines of the upcoming keys once per cache line so the
                    // immediately following `RowBatch::gather` finds them warm in cache.
                    heads.prefetch(*head, *lines);
                    next_prefetch = *head + KEYS_AHEAD;
                }
                let addr = head_address(cur);
                let avail = limit - len;
                let take = count.min(avail);
                let probes4 = u32x4::splat(probe);
                let mut builds4 = u64x4::splat(addr) + strides;
                let mut rem = take;
                while rem > 4 {
                    // SAFETY: `len < limit <= max_room <= probe.len() - WALK_SLACK`.
                    unsafe {
                        (to_probe.add(len) as *mut u32x4).write_unaligned(probes4);
                        (to_build.add(len) as *mut u64x4).write_unaligned(builds4);
                    }
                    len += 4;
                    builds4 += step4;
                    rem -= 4;
                }
                // Emit the final 1..=4 pairs in one branch-free 4-lane vector store using the
                // `+WALK_SLACK` tail on `pairs`.
                // SAFETY: `rem >= 1` and `len < limit <= max_room <= probe.len() - 4`.
                unsafe {
                    (to_probe.add(len) as *mut u32x4).write_unaligned(probes4);
                    (to_build.add(len) as *mut u64x4).write_unaligned(builds4);
                }
                len += rem;
                if take == count {
                    *head += 1;
                    next = 0;
                } else {
                    next = pack_head(addr + (take as u64) * stride64, (count - take) as u64);
                }
                continue;
            }
            if is_far && head.is_multiple_of(KEYS_AHEAD) {
                heads.prefetch(*head + KEYS_AHEAD, *lines);
            }
            let mut build = head_address(cur);
            loop {
                // SAFETY: `len` is below the limit, for which both lists have room, and the row is
                // the table's (caller).
                unsafe {
                    *to_probe.add(len) = probe;
                    *to_build.add(len) = build;
                    build = following::<W>(build, stride);
                }
                len += 1;
                if build == 0 {
                    *head += 1;
                    break;
                }
                if len == limit {
                    break;
                }
            }
            next = build;
        }
        *lines = lines_of(len - first_len, *head - first_head, stride);
        *row = next;
        pairs.len = len;
    }
}

/// Appends each head with every row of its key to `pairs`, from `cursor` on, until `pairs`
/// is full.
///
/// # Safety
/// The heads are rows of a built table, `stride` bytes apart, that start with a `W`.
unsafe fn walk<W: StoredWord>(
    tier: Tier,
    heads: &PairList,
    cursor: Cursor,
    stride: usize,
    pairs: &mut PairList,
) {
    dispatch(
        tier,
        WalkTask::<W> { heads, cursor, stride, pairs, _word: PhantomData },
    );
}

/// The lines to ask for per key after `rows` rows of `keys` keys: those of a key and the row
/// after them.
fn lines_of(rows: usize, keys: usize, stride: usize) -> usize {
    ((rows / keys.max(1) + 1) * stride)
        .div_ceil(LINE)
        .min(LINES_AHEAD)
}

/// How [`deepen`] steps from row to row.
struct Steps<'a> {
    stride: usize,
    /// The rows of a key that it takes at most, 1 to [`BATCH_ROWS`].
    depth: usize,
    is_unique: bool,
    /// See [`ProbeDriver::lines`].
    lines: &'a mut usize,
    /// Whether it asks for the rows ahead.
    is_far: bool,
}

struct DeepenTask<'a, W> {
    heads: &'a mut PairList,
    head: &'a mut usize,
    steps: Steps<'a>,
    pairs: &'a mut PairList,
    _word: PhantomData<W>,
}

impl<W: StoredWord> SimdTask for DeepenTask<'_, W> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> bool {
        let Self { heads, head, steps, pairs, .. } = self;
        let Steps { stride, depth, is_unique, lines, is_far } = steps;
        let (first_head, first_len) = (*head, pairs.len);
        let limit = pairs
            .room
            .min(pairs.probe.len().saturating_sub(WALK_SLACK))
            .min(pairs.build.len().saturating_sub(WALK_SLACK));
        let (to_probe, to_build) = (pairs.probe.as_mut_ptr(), pairs.build.as_mut_ptr());
        let mut len = pairs.len;
        let mut left = 0u64;
        let stride64 = stride as u64;
        let strides = u64x4::from_array([0, stride64, stride64 * 2, stride64 * 3]);
        let step4 = u64x4::splat(stride64 * 4);
        while *head < heads.len && len + depth <= limit {
            let (probe, head_val) = heads.at(*head);
            let count = head_count(head_val);
            if count != 0 {
                let addr = head_address(head_val);
                let take = if is_unique { 1 } else { count.min(depth) };
                let probes4 = u32x4::splat(probe);
                let mut builds4 = u64x4::splat(addr) + strides;
                let mut rem = take;
                while rem > 4 {
                    // SAFETY: `len + rem <= len + depth <= limit <= probe.len() - WALK_SLACK`.
                    unsafe {
                        (to_probe.add(len) as *mut u32x4).write_unaligned(probes4);
                        (to_build.add(len) as *mut u64x4).write_unaligned(builds4);
                    }
                    len += 4;
                    builds4 += step4;
                    rem -= 4;
                }
                // SAFETY: `rem >= 1` and `len < limit <= probe.len() - 4`.
                unsafe {
                    (to_probe.add(len) as *mut u32x4).write_unaligned(probes4);
                    (to_build.add(len) as *mut u64x4).write_unaligned(builds4);
                }
                len += rem;
                let next_head = if !is_unique && count > take {
                    pack_head(addr + (take as u64) * stride64, (count - take) as u64)
                } else {
                    0
                };
                left |= next_head;
                if let Some(next) = heads.build.get_mut(*head) {
                    *next = next_head;
                }
                *head += 1;
                continue;
            }
            if is_far && head.is_multiple_of(KEYS_AHEAD) {
                heads.prefetch(*head + KEYS_AHEAD, *lines);
            }
            let mut row = head_address(head_val);
            let end = len + depth;
            loop {
                // SAFETY: `len` is below the limit, for which both lists have room, and the row is
                // the table's (caller).
                unsafe {
                    *to_probe.add(len) = probe;
                    *to_build.add(len) = row;
                    row = if is_unique {
                        0
                    } else {
                        following::<W>(row, stride)
                    };
                }
                len += 1;
                if row == 0 || len == end {
                    break;
                }
            }
            left |= row;
            if let Some(next) = heads.build.get_mut(*head) {
                *next = row;
            }
            *head += 1;
        }
        *lines = lines_of(len - first_len, *head - first_head, stride);
        pairs.len = len;
        left != 0
    }
}

/// Appends each head from `head` on with the next rows of its key to `pairs`, as long as
/// there is room for one more, and leaves the row after those in the head, or 0. Returns
/// whether some head has rows left.
///
/// # Safety
/// As for [`walk`].
unsafe fn deepen<W: StoredWord>(
    tier: Tier,
    heads: &mut PairList,
    head: &mut usize,
    steps: Steps,
    pairs: &mut PairList,
) -> bool {
    dispatch(
        tier,
        DeepenTask::<W> { heads, head, steps, pairs, _word: PhantomData },
    )
}

/// Marks every row of the key of each head. One whose first row has the mark is left out:
/// another head, of this driver or of one that runs, marks the others.
///
/// # Safety
/// As for [`walk`], and the rows have a mark at `mark`.
unsafe fn mark_keys<W: StoredWord>(heads: &PairList, stride: usize, mark: usize) {
    for &head in heads.build() {
        let first = head_address(head);
        let count = head_count(head);
        // SAFETY: forwarded to the caller.
        unsafe {
            if is_marked(first, mark) {
                continue;
            }
            if count != 0 {
                for k in 0..count {
                    set_mark(first + (k * stride) as u64, mark);
                }
            } else {
                let mut row = first;
                while row != 0 {
                    set_mark(row, mark);
                    row = following::<W>(row, stride);
                }
            }
        }
    }
}

/// # Safety
/// `row` is a row of a built table, with a mark at `mark`.
#[inline(always)]
unsafe fn is_marked(row: u64, mark: usize) -> bool {
    // SAFETY: probes only touch the byte through atomics (caller).
    unsafe { AtomicU8::from_ptr((row as usize + mark) as *mut u8) }.load(Ordering::Relaxed) != 0
}

/// Sets the mark of a row, unless it is set.
///
/// # Safety
/// As for [`is_marked`].
#[inline(always)]
unsafe fn set_mark(row: u64, mark: usize) {
    // SAFETY: forwarded to the caller.
    unsafe {
        if !is_marked(row, mark) {
            AtomicU8::from_ptr((row as usize + mark) as *mut u8).store(1, Ordering::Relaxed);
        }
    }
}

/// Writes the address of each row of `run` whose mark is set, or with `wants_marked` false of those
/// whose mark is not, to the start of `target`, and returns how many there are.
///
/// # Safety
/// As for [`is_marked`], for each row of the run, `stride` bytes apart.
unsafe fn list_by_mark(
    run: RowRun,
    stride: usize,
    mark: usize,
    wants_marked: bool,
    target: &mut [u64],
) -> usize {
    assert!(run.rows <= target.len());
    let mut found = 0;
    for at in 0..run.rows {
        let row = run.start as u64 + (at * stride) as u64;
        // SAFETY: the list has no more entries than the rows before this one. The rest is forwarded
        // to the caller.
        unsafe {
            *target.get_unchecked_mut(found) = row;
            found += (is_marked(row, mark) == wants_marked) as usize;
        }
    }
    found
}

/// Reads the build rows that a join returns by whether they matched, once every probe
/// ended. Each driver takes units of them, see [`Build::units`].
pub struct BuildReader {
    spec: Arc<JoinSpec, QdbAllocator>,
    tier: Tier,
    unit: RowRun,
    rows: AcVec<u64>,
    links: Option<Box<AcVec<u64>, QdbAllocator>>,
    count: u64,
}

impl Renew for BuildReader {
    fn renew(&mut self, excess: &mut Excess) {
        self.unit = RowRun { start: std::ptr::null(), rows: 0 };
        self.rows.renew(excess);
        if let Some(links) = &mut self.links {
            links.renew(excess);
        }
        self.count = 0;
    }
}

impl BuildReader {
    pub fn new(spec: Arc<JoinSpec, QdbAllocator>, allocator: &QdbAllocator) -> KernelResult<Self> {
        if spec.mark.is_none() {
            return Err(KernelError::invalid("a join that marks no build rows"));
        }
        let links = if spec.values.is_some() {
            Some(Box::try_new_in(
                AcVec::new_in(allocator.clone()),
                allocator.clone(),
            )?)
        } else {
            None
        };
        Ok(Self {
            tier: Tier::detect(),
            unit: RowRun { start: std::ptr::null(), rows: 0 },
            rows: AcVec::new_in(allocator.clone()),
            links,
            count: 0,
            spec,
        })
    }

    /// The rows that a join which counts found since the last call of this method.
    pub fn take_count(&mut self) -> u64 {
        std::mem::take(&mut self.count)
    }

    /// Takes the unit `unit`.
    pub fn begin(&mut self, build: &Build, unit: usize) -> KernelResult<()> {
        if !Arc::ptr_eq(&self.spec, build.spec()) && !self.spec.is_compatible_with(build.spec()) {
            return Err(KernelError::invalid("a part of another join"));
        }
        let table = build.table()?;
        let unit = table.units.get(unit);
        self.unit = *unit.ok_or_else(|| KernelError::invalid("no such unit of build rows"))?;
        let is_all_matched = table.is_null_key_matched.load(Ordering::Relaxed);
        if self.spec.extension != Extension::ByKeys && is_all_matched {
            self.unit.rows = 0;
        }
        Ok(())
    }

    /// Writes the build columns of the next rows of the unit to `batch`:
    /// [`Progress::NeedsInput`] when they are the last.
    ///
    /// # Safety
    /// Every probe of the table ended, and what its rows point at is still there.
    pub unsafe fn next(&mut self, build: &Build, batch: &mut RowBatch) -> KernelResult<Progress> {
        if !Arc::ptr_eq(&self.spec, build.spec()) && !self.spec.is_compatible_with(build.spec()) {
            return Err(KernelError::invalid("a part of another join"));
        }
        let table = build.table()?;
        let stride = self.spec.layout.stride();
        let mark = self.spec.mark.unwrap_or(0);
        let wants_marked = self.spec.kind == JoinKind::BuildSemi;
        // a table with collisions may have rows of another key among those of the NULL key
        let is_mixed = self.spec.extension != Extension::ByKeys && table.has_collisions;
        let room = room_for(self.unit.rows.min(BATCH_ROWS), &mut self.rows)?;
        let mut found = 0;
        while self.unit.rows > 0 && (found == 0 || room.len() - found >= CHUNK) {
            let target = &mut room[found..];
            let run = RowRun {
                rows: self.unit.rows.min(target.len()),
                ..self.unit
            };
            self.unit.start = (self.unit.start as usize + run.rows * stride) as *const u8;
            self.unit.rows -= run.rows;
            // SAFETY: the unit is rows of the table.
            let mut len = unsafe { list_by_mark(run, stride, mark, wants_marked, target) };
            if is_mixed {
                let mut kept = 0;
                for at in 0..len {
                    let row = target[at];
                    target[kept] = row;
                    // SAFETY: as above.
                    kept += unsafe { self.spec.has_same_key(table.null_row(), row) }? as usize;
                }
                len = kept;
            }
            if let Some(count) = self.spec.count {
                // SAFETY: as above, each with its count.
                let count =
                    |&row| unsafe { ((row as usize + count) as *const u64).read_unaligned() };
                self.count += target[..len].iter().map(count).sum::<u64>();
                len = 0;
            }
            found += len;
        }
        let rows = &room[..found];
        batch.clear();
        // SAFETY: as above. Entry rows lie one after another, while linked payload rows may lie apart.
        unsafe {
            write_build(
                &self.spec,
                table,
                rows,
                self.links.as_deref_mut(),
                false,
                table.is_large,
                self.tier,
                batch,
            )
        }?;
        batch.end(found, None)?;
        Ok(if self.unit.rows == 0 {
            Progress::NeedsInput
        } else {
            Progress::HasOutput
        })
    }
}
