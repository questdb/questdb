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

//! The order of rows by a key, which many threads sort in rounds.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::row_store::{FailedCells, RowBatch, RowRun};
use crate::kernel::sort::driver::{Limit, Refs};
use crate::kernel::sort::encode::Input;
use crate::kernel::sort::keys::{flags, KeyDesc, RankNeed, SortKeys};
use crate::kernel::sort::{Output, Sort};
use crate::kernel::window::memory::{with_rows, Buffer, Cells, Order, Shared};
use crate::kernel::window::operator::batches::Batches;
use crate::kernel::window::operator::columns::Table;
use crate::kernel::window::operator::spec::{partition_key, WindowSpec};
use crate::kernel::window::{pieces, task_positions, tasks_of, PIECE};
use crate::kernel::BATCH_ROWS;
use alloc_checked::claim::Claim;
use std::ops::Range;
use std::ptr::null;
use std::simd::Simd;
use std::slice;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering::Relaxed;

/// Where the values of rows are.
#[derive(Copy, Clone)]
pub(super) enum Storage<'a> {
    /// In rows, whose references are their addresses.
    Rows,
    /// In columns, by the number of a row.
    Columns(&'a Table),
}

impl Storage<'_> {
    pub fn cells(self, spec: &WindowSpec, field: usize) -> KernelResult<Cells> {
        match self {
            Self::Rows => spec.cells(field),
            Self::Columns(table) => table.cells(field - spec.first_field()),
        }
    }
}

/// The rows of a group where the drivers left them.
pub(super) struct Sources {
    parts: AcVec<Part>,
    /// The first part of each buffer. The rows of a buffer lie in the order in which its
    /// driver took them.
    buffers: AcVec<usize>,
    rows: usize,
    stride: usize,
}

#[derive(Copy, Clone)]
struct Part {
    /// The rows of the parts before.
    first: usize,
    rows: usize,
    start: *const u8,
}

impl Claim for Part {}
// SAFETY: the memory of a part does not change while threads read it.
unsafe impl Send for Part {}
// SAFETY: as above.
unsafe impl Sync for Part {}

/// The next row of a buffer in a merge.
#[derive(Copy, Clone)]
struct Head {
    part: usize,
    /// The end of the parts of the buffer.
    end: usize,
    /// The row in the part.
    row: usize,
    token: u64,
}

impl Claim for Head {}

impl Sources {
    pub fn new(stride: usize, allocator: &QdbAllocator) -> Self {
        let (parts, buffers) = (
            AcVec::new_in(allocator.clone()),
            AcVec::new_in(allocator.clone()),
        );
        Self { parts, buffers, rows: 0, stride }
    }

    /// Ends a buffer. The runs added next are those of another one.
    pub fn begin_buffer(&mut self) -> KernelResult<()> {
        Ok(self.buffers.push(self.parts.len())?)
    }

    /// Puts the rows into the order of the tokens that they have at `offset`. The rows that a
    /// driver took one after another stay together, so this looks at few of the tokens.
    ///
    /// # Safety
    /// The rows are written, and the tokens of a buffer rise.
    pub unsafe fn merge(&mut self, offset: usize) -> KernelResult<()> {
        if self.buffers.len() < 2 {
            return Ok(());
        }
        // SAFETY: a row of a part has a token.
        let token = |part: &Part, row: usize| unsafe {
            part.start
                .add(row * self.stride + offset)
                .cast::<u64>()
                .read_unaligned()
        };
        let ends = self
            .buffers
            .iter()
            .skip(1)
            .copied()
            .chain([self.parts.len()]);
        let mut heads = AcVec::new_in(self.parts.allocator().clone());
        for (part, end) in self
            .buffers
            .iter()
            .copied()
            .zip(ends)
            .filter(|(part, end)| part < end)
        {
            heads.push(Head {
                part,
                end,
                row: 0,
                token: token(&self.parts[part], 0),
            })?;
        }
        let mut merged = AcVec::with_capacity_in(self.parts.len(), self.parts.allocator().clone())?;
        let mut first = 0;
        while !heads.is_empty() {
            // the buffer that goes on, and the token at which another one does
            let (mut at, mut bound) = (0, u64::MAX);
            for index in 1..heads.len() {
                let (least, other) = (heads[at].token, heads[index].token);
                bound = bound.min(least.max(other));
                at = if other < least { index } else { at };
            }
            let head = &mut heads[at];
            let part = self.parts[head.part];
            let rows = 1 + count_below(part.rows - head.row - 1, |row| {
                token(&part, head.row + 1 + row) < bound
            });
            // SAFETY: the row is one of the part.
            let start = unsafe { part.start.add(head.row * self.stride) };
            merged.push(Part { first, rows, start })?;
            first += rows;
            head.row += rows;
            if head.row == part.rows {
                (head.part, head.row) = (head.part + 1, 0);
            }
            if head.part < head.end {
                head.token = token(&self.parts[head.part], head.row);
            } else {
                let last = heads.len() - 1;
                heads.swap(at, last);
                heads.truncate(last);
            }
        }
        self.parts = merged;
        self.buffers.clear();
        Ok(())
    }

    pub fn len(&self) -> usize {
        self.rows
    }

    /// The address of the first row when the group holds row-store rows, or `None` when empty.
    pub fn first_row(&self) -> Option<u64> {
        self.parts
            .iter()
            .find(|part| part.rows > 0)
            .map(|part| part.start as u64)
    }

    /// The distance between two rows of a run.
    pub fn stride(&self) -> usize {
        self.stride
    }

    /// Adds rows that lie one after another.
    pub fn add_run(&mut self, run: RowRun) -> KernelResult<()> {
        let RowRun { start, rows } = run;
        self.parts.push(Part { first: self.rows, rows, start })?;
        self.rows += rows;
        Ok(())
    }

    /// Calls `f` with the address of the first of some rows one after another, and how many
    /// they are, for all of `rows`.
    pub fn for_each_run(
        &self,
        rows: Range<usize>,
        mut f: impl FnMut(u64, usize) -> KernelResult<()>,
    ) -> KernelResult<()> {
        let first = self
            .parts
            .partition_point(|part| part.first + part.rows <= rows.start);
        for part in self.parts[first..]
            .iter()
            .take_while(|part| part.first < rows.end)
        {
            let from = rows.start.max(part.first) - part.first;
            let own = from..part.rows.min(rows.end - part.first);
            f(part.start as u64 + (from * self.stride) as u64, own.len())?;
        }
        Ok(())
    }

    /// Writes the addresses of the rows from row `from` on, as many as `out` has room for.
    pub fn read(&self, from: usize, out: &mut [u64]) -> KernelResult<()> {
        let end = from + out.len();
        if end > self.rows {
            return Err(KernelError::invalid("rows past the last one"));
        }
        let mut read = 0;
        self.for_each_run(from..end, |start, rows| {
            for (row, address) in out[read..read + rows].iter_mut().enumerate() {
                *address = start + (row * self.stride) as u64;
            }
            read += rows;
            Ok(())
        })
    }
}

/// The first of `rows` rows for which `is_below` does not hold, where it holds for all before
/// that one. Looks at rows near the start first.
fn count_below(rows: usize, is_below: impl Fn(usize) -> bool) -> usize {
    let mut step = 1;
    while step <= rows && is_below(step - 1) {
        step *= 2;
    }
    let (mut low, mut high) = (step / 2, step.min(rows + 1) - 1);
    while low < high {
        let middle = (low + high) / 2;
        (low, high) = if is_below(middle) {
            (middle + 1, high)
        } else {
            (low, middle)
        };
    }
    low
}

/// The rows that a sort takes, and where their keys are.
#[derive(Copy, Clone)]
pub(super) struct Unsorted<'a> {
    pub spec: &'a WindowSpec,
    pub storage: Storage<'a>,
    pub sources: &'a Sources,
    /// By row: the number of its partition, or none without a PARTITION BY.
    pub numbers: &'a [u32],
}

#[derive(Copy, Clone)]
struct PeerSlot {
    order: usize,
    slot: usize,
}

impl Claim for PeerSlot {}

/// A pending symbol column that requires ranking before sorting can begin.
#[derive(Copy, Clone)]
pub(super) struct PendingRank {
    pub key_index: usize,
    pub field: usize,
    pub symbols: Symbols,
    pub need: RankNeed,
}

impl Claim for PendingRank {}

/// What a sort of rows goes by: the number of their partition, the ORDER BY, and their
/// token, so that rows equal in all others keep the order of the input. Rows that come in
/// that order need no token: a sort breaks ties by their place.
pub(super) struct Sorting {
    keys: SortKeys,
    /// Whether the first key is the number of the partition.
    has_number: bool,
    /// Whether the last key is the token.
    has_token: bool,
    /// The fields of the other keys.
    fields: AcVec<u32>,
    /// By field: the type as which the sort reads its values.
    types: AcVec<SqlType>,
    /// By field: the dictionary of a key that needs ranks. The key has the count of its
    /// symbols, so both come from one reading: a dictionary that threads share may grow.
    symbols: AcVec<Option<Symbols>>,
    /// By field index (for `RowBatch::gather`): symbol dictionary addresses for unranked SYMBOLs.
    field_symbols: AcVec<u64>,
    /// By sort key index (parallel to `fields`): symbol dictionary address for `Table::read`.
    key_symbols: AcVec<u64>,
    /// The numbers of first keys that rows have in common: those of a partition, if no number
    /// tells it, and those of peers (for the host and any exact-peer guest orders sharing it).
    alike: AcVec<usize>,
    /// By order index (host and any guests sharing it): the slot in `alike` holding its exact
    /// peer bitmask, if `Sort` computes it.
    peer_slots: AcVec<PeerSlot>,
    /// Whether the first of these are those of a partition.
    finds_partitions: bool,
}

impl Sorting {
    pub fn keys(&self) -> &SortKeys {
        &self.keys
    }

    pub fn fields(&self) -> &[u32] {
        &self.fields
    }

    pub fn types(&self) -> &[SqlType] {
        &self.types
    }

    pub fn field_symbols(&self) -> &[u64] {
        &self.field_symbols
    }

    pub fn key_symbols(&self) -> &[u64] {
        &self.key_symbols
    }

    pub fn peer_slot(&self, order: usize) -> Option<usize> {
        self.peer_slots
            .iter()
            .find(|entry| entry.order == order)
            .map(|entry| entry.slot)
    }

    /// The sort into order `order` of the operator, or `None` for rows that have it once those
    /// of each partition are together. `is_rising`: the rows are in the order of the input.
    /// `symbols` has the address of the dictionary of each field that is a SYMBOL.
    ///
    /// # Safety
    /// The addresses are those of readable dictionaries.
    pub unsafe fn by_order(
        spec: &WindowSpec,
        order_index: usize,
        is_rising: bool,
        symbols: &[u64],
        allocator: &QdbAllocator,
    ) -> KernelResult<Option<Self>> {
        let has_peers = spec.has_peers(order_index);
        let order = &spec.orders[order_index];
        let sorted: &[KeyDesc] = if order.is_presorted() {
            &[]
        } else {
            &order.keys
        };
        let finds_partitions = !spec.sorted_keys.is_empty();
        if is_rising && sorted.is_empty() && !finds_partitions {
            return Ok(None);
        }
        let mut keys = AcVec::new_in(allocator.clone());
        let mut ranked = AcVec::new_in(allocator.clone());
        for &column in spec.sorted_keys.iter() {
            let field = spec.field_of_kept(column as usize)?;
            keys.push((field, partition_key(spec.layout.field(field)?.ty)))?;
            ranked.push(None)?;
        }
        let mut alike = AcVec::new_in(allocator.clone());
        let mut peer_slots = AcVec::new_in(allocator.clone());
        if finds_partitions {
            alike.push(keys.len())?;
        }
        // Track whether each prefix `0..k` of `sorted` has no floating point keys (exact peers).
        let mut prefix_exact = AcVec::with_capacity_in(sorted.len() + 1, allocator.clone())?;
        prefix_exact.push(!order.is_presorted())?;
        let mut is_exact = !order.is_presorted();
        for key in sorted {
            let field = spec.field_of_kept(key.column as usize)?;
            let ty = spec.layout.field(field)?.ty;
            is_exact &= !matches!(ty.tag(), tag::DOUBLE | tag::FLOAT);
            prefix_exact.push(is_exact)?;
            let address = symbols.get(field).copied().unwrap_or(0);
            // SAFETY: forwarded to the caller.
            let symbols = match key.flags & flags::IS_RANKED != 0 {
                true => unsafe { Symbols::at(address) }?,
                false => None,
            };
            let symbol_count = symbols.map_or(0, |symbols| symbols.count() as i32);
            keys.push((field, KeyDesc { ty: ty.code(), symbol_count, ..*key }))?;
            ranked.push(symbols)?;
        }
        let has_number = spec.keys.is_some();
        let prefix_base = has_number as usize + spec.sorted_keys.len();
        if has_peers && is_exact {
            let slot = alike.len();
            alike.push(prefix_base + sorted.len())?;
            peer_slots.push(PeerSlot { order: order_index, slot })?;
        }
        // Register exact peer masks for any guest orders sharing this host sort (T213(c)).
        if !sorted.is_empty() {
            for (guest, own) in spec.orders.iter().enumerate() {
                if own.shared_with != Some(order_index) || !spec.has_peers(guest) {
                    continue;
                }
                let guest_len = own.keys.len();
                if guest_len <= sorted.len() && prefix_exact[guest_len] {
                    let slot = alike.len();
                    alike.push(prefix_base + guest_len)?;
                    peer_slots.push(PeerSlot { order: guest, slot })?;
                }
            }
        }
        if let Some(token) = spec.token().filter(|_| !is_rising) {
            keys.push((token, partition_key(SqlType::LONG)))?;
            ranked.push(None)?;
        }
        let mut descs = AcVec::new_in(allocator.clone());
        if has_number {
            descs.push(partition_key(SqlType::INT))?;
        }
        let (mut fields, mut types, mut key_symbols) = (
            AcVec::new_in(allocator.clone()),
            AcVec::new_in(allocator.clone()),
            AcVec::new_in(allocator.clone()),
        );
        for &(field, key) in keys.iter() {
            descs.push(KeyDesc { column: descs.len() as i32, ..key })?;
            fields.push(field as u32)?;
            types.push(SqlType::of(key.ty))?;
            key_symbols.push(symbols.get(field).copied().unwrap_or(0))?;
        }
        let mut field_symbols = AcVec::with_capacity_in(symbols.len(), allocator.clone())?;
        field_symbols.extend_from_slice(symbols)?;
        Ok(Some(Self {
            keys: SortKeys::new(allocator.clone(), &descs, false)?,
            has_number,
            has_token: !is_rising,
            fields,
            types,
            symbols: ranked,
            field_symbols,
            key_symbols,
            alike,
            peer_slots,
            finds_partitions,
        }))
    }

    /// Builds a suffix-only sort for `order.keys[prefix_len..]` (used by `T213(b)` within runs of
    /// equal prefix keys inside one partition, so neither partition number nor token is needed).
    ///
    /// # Safety
    /// The addresses in `symbols` are those of readable dictionaries.
    pub unsafe fn for_suffix(
        spec: &WindowSpec,
        order_index: usize,
        prefix_len: usize,
        symbols: &[u64],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let suffix_keys = &spec.orders[order_index].keys[prefix_len..];
        let mut descs = AcVec::with_capacity_in(suffix_keys.len(), allocator.clone())?;
        let mut fields = AcVec::with_capacity_in(suffix_keys.len(), allocator.clone())?;
        let mut types = AcVec::with_capacity_in(suffix_keys.len(), allocator.clone())?;
        let mut ranked = AcVec::with_capacity_in(suffix_keys.len(), allocator.clone())?;
        let mut key_symbols = AcVec::with_capacity_in(suffix_keys.len(), allocator.clone())?;
        for key in suffix_keys {
            let field = spec.field_of_kept(key.column as usize)?;
            let ty = spec.layout.field(field)?.ty;
            let address = symbols.get(field).copied().unwrap_or(0);
            // SAFETY: forwarded to the caller.
            let symbols = match key.flags & flags::IS_RANKED != 0 {
                true => unsafe { Symbols::at(address) }?,
                false => None,
            };
            let symbol_count = symbols.map_or(0, |symbols| symbols.count() as i32);
            descs.push(KeyDesc {
                column: descs.len() as i32,
                ty: ty.code(),
                symbol_count,
                ..*key
            })?;
            fields.push(field as u32)?;
            types.push(ty)?;
            ranked.push(symbols)?;
            key_symbols.push(address)?;
        }
        let mut field_symbols = AcVec::with_capacity_in(symbols.len(), allocator.clone())?;
        field_symbols.extend_from_slice(symbols)?;
        Ok(Self {
            keys: SortKeys::new(allocator.clone(), &descs, false)?,
            has_number: false,
            has_token: false,
            fields,
            types,
            symbols: ranked,
            field_symbols,
            key_symbols,
            alike: AcVec::new_in(allocator.clone()),
            peer_slots: AcVec::new_in(allocator.clone()),
            finds_partitions: false,
        })
    }

    /// Ranks the symbols by which the rows of `batches` sort, all rows.
    ///
    /// # Safety
    /// The dictionaries that [`Sorting::by_order`] read, and the rows, are readable.
    pub unsafe fn rank(
        &mut self,
        spec: &WindowSpec,
        storage: Storage,
        batches: &Batches,
    ) -> KernelResult<()> {
        let keys = self.fields.iter().zip(self.symbols.iter());
        for (index, (&field, symbols)) in (self.has_number as usize..).zip(keys) {
            let need = self.keys.rank_need(index, batches.rows() as u64);
            let Some(symbols) = symbols.filter(|_| need != RankNeed::Nothing) else {
                continue;
            };
            let allocator = self.fields.allocator();
            let mut occurring = AcVec::new_in(allocator.clone());
            let is_sparse = matches!(need, RankNeed::Occurring);
            if is_sparse {
                let cells = storage.cells(spec, field as usize)?;
                let mut buffer = Buffer::new(allocator.clone());
                let mut add = |rows: Order| -> KernelResult<()> {
                    for piece in pieces(0..rows.len()) {
                        // a SYMBOL is an INT
                        let values = unsafe { cells.values::<u32>(rows, piece, &mut buffer) }?;
                        occurring.extend_from_slice(values)?;
                    }
                    Ok(())
                };
                match storage {
                    Storage::Columns(_) => add(Order::Same(batches.rows()))?,
                    Storage::Rows => {
                        let mut addresses = AcVec::new_in(allocator.clone());
                        for placed in batches.iter() {
                            // a driver wrote the addresses with its rows
                            add(Order::Wide(unsafe {
                                batches.addresses(placed, &mut addresses)
                            }?))?;
                        }
                    }
                }
            }
            let occurring = is_sparse.then_some(&*occurring);
            unsafe { self.keys.rank(index, &symbols, occurring) }?;
        }
        Ok(())
    }

    /// Appends every key in this sorting plan that requires symbol ranking for `rows` input rows.
    pub fn pending_ranks(&self, rows: usize, out: &mut AcVec<PendingRank>) -> KernelResult<()> {
        let keys = self.fields.iter().zip(self.symbols.iter());
        for (key_index, (&field, symbols)) in (self.has_number as usize..).zip(keys) {
            let need = self.keys.rank_need(key_index, rows as u64);
            let Some(symbols) = symbols.filter(|_| need != RankNeed::Nothing) else {
                continue;
            };
            out.push(PendingRank { key_index, field: field as usize, symbols, need })?;
        }
        Ok(())
    }

    /// Installs dense 1-based symbol `ranks` on key `index`.
    pub fn set_ranks(&mut self, index: usize, ranks: AcVec<u32>) -> KernelResult<()> {
        self.keys.set_ranks(index, ranks)
    }
}

/// Scans `range` of input rows for SYMBOL column `field`, setting bits for occurring symbol keys
/// `< sym_count` in the shared atomic bitset `bits`.
///
/// # Safety
/// Input storage and batch addresses remain readable for the duration of the scan.
pub(super) unsafe fn scan_occurring_chunk(
    spec: &WindowSpec,
    storage: Storage,
    batches: &Batches,
    field: usize,
    range: Range<usize>,
    target: (&[AtomicU64], usize),
    allocator: &QdbAllocator,
) -> KernelResult<()> {
    let (bits, sym_count) = target;
    if range.is_empty() || sym_count == 0 {
        return Ok(());
    }
    let cells = storage.cells(spec, field)?;
    let mut buffer = Buffer::new(allocator.clone());
    match storage {
        Storage::Columns(_) => {
            for piece in pieces(range) {
                // SAFETY: a SYMBOL is stored as a 4-byte integer.
                let values = unsafe {
                    cells.values::<u32>(Order::Same(batches.rows()), piece, &mut buffer)
                }?;
                mark_symbol_bits(values, sym_count, bits);
            }
        }
        Storage::Rows => {
            let mut addresses = AcVec::new_in(allocator.clone());
            for (placed, own) in batches.of(range) {
                // SAFETY: a driver wrote the addresses with its rows.
                let all = unsafe { batches.addresses(placed, &mut addresses) }?;
                let slice = &all[own];
                for piece in pieces(0..slice.len()) {
                    // SAFETY: a SYMBOL is stored as a 4-byte integer.
                    let values =
                        unsafe { cells.values::<u32>(Order::Wide(slice), piece, &mut buffer) }?;
                    mark_symbol_bits(values, sym_count, bits);
                }
            }
        }
    }
    Ok(())
}

#[inline]
fn mark_symbol_bits(values: &[u32], sym_count: usize, bits: &[AtomicU64]) {
    for &raw in values {
        let key = raw as usize;
        if key < sym_count {
            let word = &bits[key >> 6];
            let mask = 1u64 << (key & 63);
            if (word.load(Relaxed) & mask) == 0 {
                word.fetch_or(mask, Relaxed);
            }
        }
    }
}

/// Minimum distinct symbol keys before parallel multi-driver ranking activates. Below this
/// threshold a single driver keeps ranking overhead near zero.
pub(super) const PARALLEL_RANK_MIN: usize = if cfg!(test) { 256 } else { 16_384 };
/// Target minimum distinct symbol keys per parallel ranking worker.
const MIN_KEYS_PER_WORKER: usize = if cfg!(test) { 128 } else { 4_096 };

/// Bounded worker count for ranking `count` distinct symbol keys.
pub(super) fn rank_workers(count: usize, workers: usize) -> usize {
    if workers <= 1 || count < PARALLEL_RANK_MIN {
        1
    } else {
        workers.min((count / MIN_KEYS_PER_WORKER).max(1)).max(1)
    }
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum RankStage {
    Push,
    Sort,
    Done,
}

/// Round-driven parallel symbol ranker backed by multi-driver [`Sort`].
///
/// Both symbol-text encoding (`Push`) and sorting (`Sort`) run in parallel across `rank_workers`
/// drivers, producing dense 1-based ranks bit-for-bit identical to [`SortKeys::rank`].
pub(super) struct SymbolRanker {
    symbols: Symbols,
    by_text: SortKeys,
    sort: Sort,
    /// Distinct symbol keys to rank when sparse (`Occurring`), or `None` for the full dictionary
    /// `0..symbols.count()` (avoiding a `4 * count` key buffer allocation).
    distinct: Option<AcVec<i32>>,
    count: usize,
    /// Bounded worker count for parallel `Push` and `Sort::begin` partitioning (`1..=sort_drivers`).
    workers: usize,
    stage: RankStage,
}

// SAFETY: `SymbolRanker` owns `by_text`, `sort`, and `distinct`; `Symbols` carries read-only
// dictionary descriptors guaranteed readable by the caller for the lifetime of ranking rounds.
unsafe impl Send for SymbolRanker {}
// SAFETY: `run` accesses only disjoint drivers (`Push`) or disjoint sort calls (`Sort`).
unsafe impl Sync for SymbolRanker {}

impl SymbolRanker {
    /// Creates a ranker over all `0..symbols.count()` keys in `symbols` using up to `workers`
    /// parallel sort drivers.
    pub fn for_all(
        symbols: Symbols,
        workers: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let count = symbols.count() as usize;
        Self::new(symbols, None, count, workers, allocator)
    }

    /// Creates a ranker over a deduplicated slice of valid keys `distinct` (each in
    /// `0..symbols.count()`) using up to `workers` parallel sort drivers.
    pub fn for_distinct(
        symbols: Symbols,
        distinct: AcVec<i32>,
        workers: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let count = distinct.len();
        Self::new(symbols, Some(distinct), count, workers, allocator)
    }

    fn new(
        symbols: Symbols,
        distinct: Option<AcVec<i32>>,
        count: usize,
        workers: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let by_text = KeyDesc {
            column: 0,
            ty: SqlType::SYMBOL.code(),
            flags: flags::HAS_NULL_ORDER | flags::NULLS_FIRST,
            symbol_count: 0,
        };
        let by_text = SortKeys::new(allocator.clone(), &[by_text], false)?;
        let sort_drivers = workers.max(1);
        let rank_w = rank_workers(count, sort_drivers);
        let expected_per_driver = count.div_ceil(rank_w) as u64;
        // Allocate `sort_drivers` driver slots so all concurrent `WindowExecution` worker threads
        // may safely run `Sort::run` tasks even when `rank_w < sort_drivers` (e.g. multiple
        // concurrent rank jobs in the same round).
        let mut sort = Sort::new(
            allocator.clone(),
            &by_text,
            sort_drivers,
            Limit::NONE,
            expected_per_driver,
        )?;
        if count > 0 {
            sort.mark_peers(&by_text, &[1])?;
        }
        let stage = if count == 0 {
            RankStage::Done
        } else {
            RankStage::Push
        };
        Ok(Self {
            symbols,
            by_text,
            sort,
            distinct,
            count,
            workers: rank_w,
            stage,
        })
    }

    /// Number of parallel calls for the initial `Push` round (`0` if empty).
    pub fn initial_calls(&self) -> usize {
        if self.stage == RankStage::Done {
            0
        } else {
            self.workers
        }
    }

    /// Executes call `call` of the active round (`Push` or `Sort`).
    ///
    /// # Safety
    /// No other call runs `call` concurrently; the symbol dictionary remains readable as for
    /// [`Symbols::text`].
    pub unsafe fn run(&self, call: usize) -> KernelResult<()> {
        match self.stage {
            RankStage::Push => {
                let lo = ((call as u128 * self.count as u128) / self.workers as u128) as usize;
                let hi =
                    (((call + 1) as u128 * self.count as u128) / self.workers as u128) as usize;
                if lo >= hi {
                    return Ok(());
                }
                let sym_addr = self.symbols.desc() as *const _ as u64;
                if let Some(distinct) = &self.distinct {
                    let column = ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::SYMBOL.code(),
                        data: distinct.as_ptr() as u64,
                        data_size: size_of_val(&distinct[..]) as u64,
                        identity_step: 1,
                        symbols: sym_addr,
                        ..ColumnDesc::default()
                    };
                    let mut pos = lo;
                    while pos < hi {
                        let len = BATCH_ROWS.min(hi - pos);
                        let input = Input {
                            columns: slice::from_ref(&column),
                            batch_rows: self.count,
                            from: pos,
                            rows: len,
                            ordinals: None,
                            ids: None,
                            id_base: 0,
                        };
                        // SAFETY: `distinct` holds `self.count` keys; driver `call` is exclusive.
                        unsafe { self.sort.push(&self.by_text, call, &input, Refs::Rows(0)) }?;
                        pos += len;
                    }
                } else {
                    let mut buf = [0i32; BATCH_ROWS];
                    let mut pos = lo;
                    while pos < hi {
                        let len = BATCH_ROWS.min(hi - pos);
                        fill_iota_i32(&mut buf[..len], pos as i32);
                        let column = ColumnDesc {
                            layout: layout::FIXED,
                            ty: SqlType::SYMBOL.code(),
                            data: buf.as_ptr() as u64,
                            data_size: (len * size_of::<i32>()) as u64,
                            identity_step: 1,
                            symbols: sym_addr,
                            ..ColumnDesc::default()
                        };
                        let input = Input {
                            columns: slice::from_ref(&column),
                            batch_rows: len,
                            from: 0,
                            rows: len,
                            ordinals: None,
                            ids: None,
                            id_base: 0,
                        };
                        // SAFETY: `buf` holds `len` keys; driver `call` is exclusive.
                        unsafe {
                            self.sort
                                .push(&self.by_text, call, &input, Refs::Rows(pos as u64))
                        }?;
                        pos += len;
                    }
                }
                Ok(())
            }
            RankStage::Sort => {
                // SAFETY: forwarded to the caller.
                unsafe { self.sort.run(&self.by_text, call) }
            }
            RankStage::Done => Ok(()),
        }
    }

    /// Completes the current round and returns the task count for the next round, or `0` once
    /// sorting finished and [`Self::finish`] may be called.
    pub fn advance(&mut self) -> KernelResult<usize> {
        match self.stage {
            RankStage::Push => {
                let calls =
                    self.sort
                        .begin(&self.by_text, 0..self.count, self.workers, Output::Ints)?;
                if calls > 0 {
                    self.stage = RankStage::Sort;
                    Ok(calls)
                } else {
                    self.stage = RankStage::Done;
                    Ok(0)
                }
            }
            RankStage::Sort => {
                let calls = self.sort.next_round()?;
                if calls > 0 {
                    Ok(calls)
                } else {
                    self.stage = RankStage::Done;
                    Ok(0)
                }
            }
            RankStage::Done => Ok(0),
        }
    }

    /// Assigns dense 1-based ranks from the completed sort order, bit-for-bit identical to
    /// [`SortKeys::rank`].
    ///
    /// # Safety
    /// All rounds completed (`advance()` returned `0`), and `self.symbols` remains readable as for
    /// [`Symbols::text`].
    pub unsafe fn finish(mut self) -> KernelResult<AcVec<u32>> {
        let allocator = self.sort.allocator().clone();
        let mut ranks: AcVec<u32> = AcVec::new_in(allocator);
        ranks.resize(self.symbols.count() as usize, 0)?;
        if self.count == 0 {
            return Ok(ranks);
        }
        let order = self.sort.finish()?.cast::<u32>();
        let peers = self.sort.peers(0);
        let mut last = 0u32;
        for at in 0..self.count {
            // SAFETY: `order` holds `self.count` indices (`distinct` indices or raw keys).
            let raw = unsafe { *order.add(at) } as usize;
            let key = match &self.distinct {
                // SAFETY: `raw < distinct.len()`.
                Some(distinct) => unsafe { *distinct.get_unchecked(raw) },
                None => raw as i32,
            };
            let is_peer = peers
                .get(at / 64)
                .is_some_and(|bits| bits >> (at % 64) & 1 != 0);
            // SAFETY: forwarded to the caller.
            if last > 0 || !unsafe { self.symbols.text(key) }?.is_null() {
                last += !is_peer as u32;
            }
            if let Some(rank) = ranks.get_mut(key as usize) {
                *rank = last;
            }
        }
        Ok(ranks)
    }
}

#[inline]
fn fill_iota_i32(dst: &mut [i32], start: i32) {
    let mut cur = Simd::<i32, 8>::splat(start) + Simd::from_array([0, 1, 2, 3, 4, 5, 6, 7]);
    let step = Simd::<i32, 8>::splat(8);
    let (chunks, tail) = dst.as_chunks_mut::<8>();
    let chunk_count = chunks.len();
    for chunk in chunks {
        *chunk = cur.to_array();
        cur += step;
    }
    let tail_start = start + (chunk_count * 8) as i32;
    for (i, slot) in tail.iter_mut().enumerate() {
        *slot = tail_start + i as i32;
    }
}

/// The rounds of a sort. The calls of one round may overlap.
#[derive(Copy, Clone, PartialEq, Eq)]
enum Round {
    Push,
    /// The rounds of the sort.
    Sort,
    /// Replace the places of rows by their addresses.
    Address,
    End,
}

/// The addresses of rows that a sort knows by the places at which it took them.
struct Addresses {
    taken: Shared<u64>,
    sorted: Shared<u64>,
}

/// A sort of the references of rows.
pub(super) struct Sorted {
    sort: Sort,
    round: Round,
    /// What the sort refers to rows by: longs with `is_wide`, else ints.
    refs: *const u8,
    len: usize,
    is_wide: bool,
    /// For rows that are not in columns, and have no token among their keys.
    addresses: Option<Addresses>,
    /// A bit for each row that is of the partition of the one before it, or null for rows with
    /// the number of theirs.
    partitions: *const u64,
    /// Raw pointer addresses (`*const u64 as usize`) to all peer bitmasks returned by
    /// [`Sort::peers`], indexed by `Sorting::alike`.
    alike_bits: AcVec<usize>,
}

// SAFETY: the rows and the bits are those of the sort.
unsafe impl Send for Sorted {}
// SAFETY: as above.
unsafe impl Sync for Sorted {}

impl Sorted {
    pub fn new(sorting: &Sorting, workers: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        let all = Limit {
            rows: u64::MAX,
            is_first: true,
            is_presorted: false,
        };
        let mut sort = Sort::new(allocator.clone(), &sorting.keys, workers, all, 0)?;
        sort.mark_peers(&sorting.keys, &sorting.alike)?;
        let none = || Shared::new(0, allocator);
        Ok(Self {
            sort,
            round: Round::Push,
            refs: null(),
            len: 0,
            is_wide: false,
            // rows in columns have no number of a partition
            addresses: match sorting.has_number && !sorting.has_token {
                true => Some(Addresses { taken: none()?, sorted: none()? }),
                false => None,
            },
            partitions: null(),
            alike_bits: AcVec::with_capacity_in(sorting.alike.len(), allocator.clone())?,
        })
    }

    /// Begins with `rows` rows. Those of a sort with a token go by references of 8 bytes, the
    /// others by their places.
    pub fn begin(&mut self, sorting: &Sorting, rows: usize) -> KernelResult<()> {
        self.sort.clear();
        self.round = Round::Push;
        self.is_wide = sorting.has_token || rows > u32::MAX as usize;
        if let Some(Addresses { taken, sorted }) = &mut self.addresses {
            taken.reserve(rows, self.sort.allocator())?;
            sorted.reserve(rows, self.sort.allocator())?;
        }
        Ok(())
    }

    /// Ends a round, and returns the calls of the next one, or 0 when the rows are sorted. In
    /// the first round, before which nobody calls this, the sort takes the rows.
    pub fn advance(&mut self, sorting: &Sorting, workers: usize) -> KernelResult<usize> {
        let calls = match self.round {
            Round::Push => {
                self.round = Round::Sort;
                self.len = self.sort.row_count();
                let output = if self.is_wide {
                    Output::Longs
                } else {
                    Output::Ints
                };
                self.sort
                    .begin(&sorting.keys, 0..self.len, workers, output)?
            }
            Round::Sort => self.sort.next_round()?,
            Round::Address | Round::End => 0,
        };
        if calls > 0 {
            return Ok(calls);
        }
        if self.round == Round::Sort {
            self.refs = self.sort.finish()?;
            self.alike_bits.clear();
            for index in 0..sorting.alike.len() {
                let ptr = match self.sort.peers(index) {
                    [] => 0usize,
                    bits => bits.as_ptr() as usize,
                };
                self.alike_bits.push(ptr)?;
            }
            self.partitions = if sorting.finds_partitions {
                self.alike_bits.first().copied().unwrap_or(0) as *const u64
            } else {
                null()
            };
            if self.addresses.is_some() {
                self.round = Round::Address;
                return Ok(tasks_of(self.len));
            }
        }
        self.round = Round::End;
        Ok(0)
    }

    /// Runs call `at` of a round. In the first one that has a task of `rows`.
    ///
    /// # Safety
    /// No other call has the driver or the number of this one. The rows are readable.
    pub unsafe fn run(
        &self,
        sorting: &Sorting,
        unsorted: Unsorted,
        driver: usize,
        keys: &mut RowBatch,
        at: usize,
    ) -> KernelResult<()> {
        if self.round != Round::Push {
            // SAFETY: forwarded to the caller, here and below.
            return unsafe { self.run_round(sorting, at) };
        }
        let Unsorted { spec, storage, sources, numbers } = unsorted;
        let none = FailedCells::new(self.sort.allocator());
        for piece in pieces(task_positions(at, sources.len())) {
            keys.clear();
            match storage {
                Storage::Rows => {
                    let mut rows = [0; PIECE];
                    let rows = match &self.addresses {
                        // SAFETY: no two calls have the same piece.
                        Some(addresses) => unsafe { addresses.taken.write(piece.clone()) }?,
                        None => &mut rows[..piece.len()],
                    };
                    sources.read(piece.start, rows)?;
                    if sorting.has_number {
                        keys.add(ints(&numbers[piece.clone()]))?;
                    }
                    unsafe {
                        keys.gather(
                            &spec.layout,
                            &sorting.fields,
                            rows,
                            &sorting.field_symbols,
                            &none,
                            false,
                        )
                    }?;
                    keys.end(rows.len(), None)?;
                    let ids = longs(rows);
                    let (ids, refs) = match sorting.has_token {
                        true => (Some(&ids), Refs::Ids(0)),
                        false => (None, Refs::Rows(piece.start as u64)),
                    };
                    unsafe { self.push(sorting, driver, keys.columns(), piece.len(), ids, refs) }?;
                }
                Storage::Columns(table) => {
                    for ((&field, &ty), &sym) in sorting
                        .fields
                        .iter()
                        .zip(sorting.types.iter())
                        .zip(sorting.key_symbols.iter())
                    {
                        let column = field as usize - spec.first_field();
                        unsafe { table.read(column, piece.clone(), (ty, sym), (&none, 0), keys) }?;
                    }
                    keys.end(piece.len(), None)?;
                    let refs = Refs::Rows(piece.start as u64);
                    unsafe { self.push(sorting, driver, keys.columns(), piece.len(), None, refs) }?;
                }
            }
        }
        Ok(())
    }

    /// Takes `rows` rows, which have the keys `columns` and the references `refs`.
    ///
    /// # Safety
    /// No other call has the driver, and the sort takes rows. The columns are readable.
    unsafe fn push(
        &self,
        sorting: &Sorting,
        driver: usize,
        columns: &[ColumnDesc],
        rows: usize,
        ids: Option<&ColumnDesc>,
        refs: Refs,
    ) -> KernelResult<()> {
        let input = Input {
            columns,
            batch_rows: rows,
            from: 0,
            rows,
            ordinals: None,
            ids,
            id_base: 0,
        };
        // SAFETY: forwarded to the caller.
        unsafe { self.sort.push(&sorting.keys, driver, &input, refs) }?;
        Ok(())
    }

    /// Runs call `at` of a round after the first.
    ///
    /// # Safety
    /// No other call has the number of this one, and each has a driver of its own.
    unsafe fn run_round(&self, sorting: &Sorting, at: usize) -> KernelResult<()> {
        match self.round {
            // SAFETY: forwarded to the caller.
            Round::Sort => unsafe { self.sort.run(&sorting.keys, at) },
            Round::Address => {
                let addresses = self.addresses.as_ref();
                let Addresses { taken, sorted } =
                    addresses.ok_or_else(|| KernelError::invalid("rows without addresses"))?;
                let positions = task_positions(at, self.len);
                // SAFETY: the calls that took rows ended, and no other one has the positions.
                let (taken, sorted) = unsafe { (taken.read(), sorted.write(positions.clone())?) };
                with_rows!(self.refs(), positions, rows => {
                    for (sorted, row) in sorted.iter_mut().zip(rows) {
                        *sorted = taken[row];
                    }
                });
                Ok(())
            }
            Round::Push | Round::End => Err(KernelError::invalid("a call outside of a round")),
        }
    }

    /// What the sort refers to the rows by, in their order, once it ended.
    fn refs(&self) -> Order<'_> {
        let len = if self.refs.is_null() { 0 } else { self.len };
        // SAFETY: the sort keeps the references of all rows until it is cleared.
        unsafe {
            match self.is_wide {
                _ if len == 0 => Order::Wide(&[]),
                true => Order::Wide(slice::from_raw_parts(self.refs.cast(), len)),
                false => Order::Narrow(slice::from_raw_parts(self.refs.cast(), len)),
            }
        }
    }

    /// The rows in their order, once the rounds ended: their addresses, or their numbers in
    /// columns.
    pub fn order(&self) -> Order<'_> {
        match &self.addresses {
            _ if self.round != Round::End => Order::Wide(&[]),
            // SAFETY: the calls that wrote the addresses ended.
            Some(addresses) => Order::Wide(unsafe { addresses.sorted.first(self.len) }),
            None => self.refs(),
        }
    }

    /// A bit for each of the rows that is of the partition of the row before it, from the lowest
    /// one of the first word on, once the rounds ended. `None` for rows with the number of theirs.
    pub fn partitions(&self) -> Option<&[u64]> {
        self.bits(self.partitions)
    }

    /// The peers at `slot` of `Sorting::alike`, or `None` if unavailable.
    pub fn alike(&self, slot: usize) -> Option<&[u64]> {
        let ptr = self.alike_bits.get(slot).copied().unwrap_or(0) as *const u64;
        self.bits(ptr)
    }

    fn bits(&self, bits: *const u64) -> Option<&[u64]> {
        let is_told = self.round == Round::End && !bits.is_null();
        // SAFETY: the sort keeps a bit for each row until it is cleared.
        is_told.then(|| unsafe { slice::from_raw_parts(bits, self.len.div_ceil(64)) })
    }
}

/// The column of `values`.
fn longs(values: &[u64]) -> ColumnDesc {
    fixed(values, SqlType::LONG)
}

/// The column of `values`.
fn ints(values: &[u32]) -> ColumnDesc {
    fixed(values, SqlType::INT)
}

fn fixed<T>(values: &[T], ty: SqlType) -> ColumnDesc {
    ColumnDesc {
        layout: layout::FIXED,
        ty: ty.code(),
        data: values.as_ptr() as u64,
        data_size: size_of_val(values) as u64,
        identity_step: 1,
        ..ColumnDesc::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::symbols::SymbolsDesc;

    fn run_ranker(mut ranker: SymbolRanker, threads: usize) -> AcVec<u32> {
        use std::sync::atomic::AtomicUsize;

        let mut calls = ranker.initial_calls();
        while calls > 0 {
            if threads <= 1 || calls == 1 {
                for c in 0..calls {
                    unsafe { ranker.run(c) }.unwrap();
                }
            } else {
                let next = AtomicUsize::new(0);
                std::thread::scope(|s| {
                    let ranker_ref = &ranker;
                    let next_ref = &next;
                    for _ in 0..threads {
                        s.spawn(move || loop {
                            let c = next_ref.fetch_add(1, Relaxed);
                            if c >= calls {
                                break;
                            }
                            unsafe { ranker_ref.run(c) }.unwrap();
                        });
                    }
                });
            }
            calls = ranker.advance().unwrap();
        }
        unsafe { ranker.finish() }.unwrap()
    }

    #[test]
    fn symbol_ranker_parallel_matches_sort_keys_rank_oracle() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // Build dictionary > PARALLEL_RANK_MIN (256 in test) with duplicates, NULLs, surrogates.
        let mut texts: Vec<Option<Vec<u16>>> = vec![
            Some("z".encode_utf16().collect()),
            None,
            Some("".encode_utf16().collect()),
            Some(vec![0xDC00]),
            Some(vec![0xD83D]),
            Some("dup".encode_utf16().collect()),
            Some("dup".encode_utf16().collect()),
            None,
        ];
        for i in 0..1_200 {
            texts.push(Some(
                format!("sym_{:05}", (i * 131) % 700)
                    .encode_utf16()
                    .collect(),
            ));
        }
        let (mut offsets, mut values) = (Vec::new(), Vec::new());
        for text in &texts {
            offsets.push(values.len() as u64);
            values.extend(text.as_ref().map_or(-1, |t| t.len() as i32).to_le_bytes());
            if let Some(t) = text {
                for u in t {
                    values.extend(u.to_le_bytes());
                }
            }
        }
        let symbols = Symbols::new(SymbolsDesc {
            offsets: offsets.as_ptr() as u64,
            values: values.as_ptr() as u64,
            values_size: values.len() as u64,
            count: offsets.len() as i32,
            ..SymbolsDesc::default()
        })
        .unwrap();

        let desc = KeyDesc {
            column: 0,
            ty: SqlType::SYMBOL.code(),
            flags: flags::IS_RANKED,
            symbol_count: symbols.count() as i32,
        };
        let mut oracle_all = SortKeys::new(alloc.clone(), &[desc], false).unwrap();
        unsafe { oracle_all.rank(0, &symbols, None) }.unwrap();
        let exp_all = oracle_all.keys()[0].ranks().to_vec();

        for workers in [1, 2, 4, 8] {
            let ranker = SymbolRanker::for_all(symbols, workers, &alloc).unwrap();
            let got = run_ranker(ranker, workers);
            assert_eq!(&got[..], &exp_all[..], "for_all workers={workers}");
        }

        // Sparse distinct subset (> PARALLEL_RANK_MIN entries + NULL key entries in dict).
        let distinct_raw: Vec<u32> = (0..symbols.count()).step_by(3).collect();
        let mut oracle_sparse = SortKeys::new(alloc.clone(), &[desc], false).unwrap();
        unsafe { oracle_sparse.rank(0, &symbols, Some(&distinct_raw)) }.unwrap();
        let exp_sparse = oracle_sparse.keys()[0].ranks().to_vec();

        for workers in [1, 2, 4, 8] {
            let mut d = AcVec::new_in(alloc.clone());
            for &k in &distinct_raw {
                d.push(k as i32).unwrap();
            }
            let ranker = SymbolRanker::for_distinct(symbols, d, workers, &alloc).unwrap();
            let got = run_ranker(ranker, workers);
            assert_eq!(&got[..], &exp_sparse[..], "for_distinct workers={workers}");
        }

        // Empty dictionary edge case
        let empty = Symbols::new(SymbolsDesc::default()).unwrap();
        let got_empty = run_ranker(SymbolRanker::for_all(empty, 4, &alloc).unwrap(), 4);
        assert!(got_empty.is_empty());

        drop((got_empty, oracle_all, oracle_sparse, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
