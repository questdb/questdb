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

//! Values that depend on one SYMBOL column: computed once per key of its
//! dictionary, and read by key.
//!
//! The program finds the largest trees of instructions whose rows differ in
//! nothing but one SYMBOL column, [`sites`]: `sym = 'a'`, `sym IN (...)`,
//! `length(upper(sym)) > 3`, a CASE over such conditions. No operation takes
//! part in it: whatever a tree computes, the state evaluates it over the keys
//! of the dictionary as if they were the rows of a batch, keeps the values in a
//! [`KeyTable`], and gives each row the value of its key. A BOOLEAN is a bit
//! per key, and one that holds for a single key, or for all but one, is a
//! comparison of integers.
//!
//! The table pays off once the rows outnumber the keys, which nobody knows
//! beforehand, so a state computes rows the plain way until it met as many as
//! the dictionary has keys, and builds the table then. Either way it does at
//! most twice the work of the better choice, a query of a few rows never pays
//! for a large dictionary, and a small one has its table from the first batch.
//!
//! A table belongs to one state, so the drivers of a scan share none. It
//! follows its dictionary, see [`crate::kernel::expr::symbols`]: more keys
//! extend it, another identity or generation discards it, and so does another
//! value of a slot the tree reads. A dictionary whose texts may change under
//! its keys has none.
//!
//! A dictionary with a key whose value fails, such as a text that spells no
//! number, has no table either: the error of a row may show a text its own
//! evaluation computed, and only the rows that are selected fail.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::eval::{Batch, Evaluator, Memory};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::ops::kernels::{boolean, gather, map1, splat, Lane, V};
use crate::kernel::expr::pieces::Pieces;
use crate::kernel::expr::program::{volatility, Program};
use crate::kernel::expr::registry::{Cx, Op, Scope};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::{Value, Vector};
use crate::kernel::expr::view::View;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{Mask, Select};

/// The most keys a state evaluates at a time while it builds a table.
const CHUNK: usize = 4 << 10;
/// The largest table: past this size a lookup misses the caches as reading the
/// text of a key does. Under a memory limit a table is no larger than the share
/// of the values between the columns and the outputs.
const MAX_TABLE_SIZE: usize = 64 << 20;
/// The slot of the NULL key, and of every key the dictionary does not hold;
/// the slot of key `k` is `k + 1`, so that a dictionary grows at the end.
const NULL_SLOT: usize = 0;

/// A tree of instructions that depends on one SYMBOL column.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Site {
    /// The root of the tree.
    pub instr: u16,
    /// An instruction of the tree that reads the column.
    pub keys: u16,
    /// The column of the batch.
    pub column: u32,
    /// How long the values of the keys hold: the scope of everything else the
    /// tree reads.
    pub scope: Scope,
}

/// What the rows of an instruction depend on.
#[derive(Copy, Clone)]
enum Reads {
    /// Nothing that changes from row to row.
    Nothing,
    /// One SYMBOL column, which `keys` reads.
    Symbol {
        column: u32,
        keys: u16,
    },
    Anything,
}

/// The sites of `program`, in no order.
pub fn sites(program: &Program, allocator: &QdbAllocator) -> KernelResult<AcVec<Site>> {
    let mut sites = AcVec::new_in(allocator.clone());
    let instrs = program.instrs();
    if !instrs
        .iter()
        .any(|instr| matches!(instr.op, Op::Column { .. }) && instr.ty.tag() == tag::SYMBOL)
    {
        return Ok(sites);
    }
    // per instruction the value outside of its tree that it names, if any: the
    // outermost, as the LET of an inner one is part of the tree
    let mut names = AcVec::with_capacity_in(instrs.len(), allocator.clone())?;
    // per instruction what it reads, and the scope of all but the symbol
    let mut reads = AcVec::with_capacity_in(instrs.len(), allocator.clone())?;
    for (index, instr) in instrs.iter().enumerate() {
        let args = program.args(instr);
        names.push(match (instr.op, args) {
            (Op::Ref, &[value]) => Some(value),
            (Op::Let, &[value, body]) => {
                let inner: Option<u16> = names[body as usize];
                least(names[value as usize], inner.filter(|&name| name != value))
            }
            _ => args
                .iter()
                .fold(None, |all, &arg| least(all, names[arg as usize])),
        })?;
        let is_symbol = instr.ty.tag() == tag::SYMBOL;
        let scope = volatility(instr.flags);
        reads.push(match instr.op {
            Op::Column { index: column } if is_symbol => {
                (Reads::Symbol { column, keys: index as u16 }, Scope::Program)
            }
            // an ordered call shows which rows it computed
            Op::Column { .. } | Op::Ordered(_) => (Reads::Anything, Scope::Row),
            Op::Bind { .. } | Op::BindList { .. } => (Reads::Nothing, Scope::Execution),
            Op::Ref => reads[args[0] as usize],
            // a computed SYMBOL counts its keys in the order of the rows
            _ if is_symbol || scope == Scope::Row => (Reads::Anything, Scope::Row),
            _ => args.iter().fold(
                (Reads::Nothing, scope),
                |(all, scope): (Reads, Scope), &arg| {
                    let (one, arg_scope) = reads[arg as usize];
                    let both = match (all, one) {
                        (Reads::Nothing, other) | (other, Reads::Nothing) => other,
                        (Reads::Symbol { column: a, .. }, Reads::Symbol { column: b, .. })
                            if a == b =>
                        {
                            all
                        }
                        _ => Reads::Anything,
                    };
                    (both, scope.max(arg_scope))
                },
            ),
        })?;
    }
    let mut open = AcVec::with_capacity_in(program.roots().len(), allocator.clone())?;
    open.extend_from_slice(program.roots())?;
    while let Some(&at) = open.as_slice().last() {
        open.truncate(open.len() - 1);
        let instr = &instrs[at as usize];
        match reads[at as usize] {
            (Reads::Symbol { column, keys }, scope)
                if keys != at && names[at as usize].is_none() =>
            {
                sites.push(Site { instr: at, keys, column, scope })?
            }
            // the LET of a REF leads to the value it names
            _ if matches!(instr.op, Op::Ref) => {}
            _ => open.extend_from_slice(program.args(instr))?,
        }
    }
    Ok(sites)
}

/// The outermost of two values that trees name, which comes first.
fn least(a: Option<u16>, b: Option<u16>) -> Option<u16> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The tables of the sites of a program, for one state.
pub struct KeyTables {
    tables: AcVec<KeyTable>,
    /// The batch of keys a table is built from: every column but that of the
    /// site is absent.
    columns: AcVec<ColumnDesc>,
    keys: AcVec<i32>,
}

impl KeyTables {
    /// The tables of `program`, which take the memory of their values from
    /// `allocator`.
    pub fn new(program: &Program, allocator: &QdbAllocator) -> KernelResult<Self> {
        let kept = program.allocator();
        let sites = program.sites();
        let mut tables = AcVec::with_capacity_in(sites.len(), kept.clone())?;
        for site in sites {
            tables.push(KeyTable::new(
                program.instr(site.instr as usize)?.ty,
                Pieces::new(program, &[], kept)?,
                allocator,
            )?)?;
        }
        Ok(Self {
            tables,
            columns: AcVec::new_in(allocator.clone()),
            keys: AcVec::new_in(allocator.clone()),
        })
    }

    /// Frees the values, and takes the memory of the next ones from `allocator`.
    pub fn renew(&mut self, allocator: &QdbAllocator) {
        self.tables
            .iter_mut()
            .for_each(|table| table.renew(allocator));
        self.columns = AcVec::new_in(allocator.clone());
        self.keys = AcVec::new_in(allocator.clone());
    }

    /// The table of the site `site`, when it holds every key of the current
    /// batch.
    #[inline]
    pub fn ready(&self, site: u16) -> Option<&KeyTable> {
        self.tables
            .get(site as usize)
            .filter(|table| table.is_ready)
    }

    /// Forgets the values that hold for one execution.
    pub fn end_execution(&mut self, program: &Program) {
        for (site, table) in program.sites().iter().zip(self.tables.iter_mut()) {
            if site.scope != Scope::Program {
                table.symbols = None;
            }
        }
    }

    /// Brings the table of every site up to the dictionary of its column in
    /// `batch`, where that pays off. Runs before the evaluation of the batch,
    /// whose vectors it uses, within `share` bytes, or any with 0.
    pub fn refresh(
        &mut self,
        batch: &Batch,
        share: usize,
        evaluator: &mut Evaluator,
        memory: &mut Memory,
    ) -> KernelResult<()> {
        let Self { tables, columns, keys } = self;
        for (site, table) in batch.program.sites().iter().zip(tables.iter_mut()) {
            table.is_ready = false;
            let Some(desc) = batch.columns.get(site.column as usize) else {
                continue;
            };
            // SAFETY: the caller describes the batch.
            let symbols = unsafe { Symbols::at(desc.symbols) }?;
            let Some(symbols) = symbols.filter(Symbols::is_stable) else {
                continue;
            };
            // a cell with an error fails its row, not its key
            let max_size = if share == 0 { MAX_TABLE_SIZE } else { share };
            if desc.error_count > 0 || !table.follow(&symbols, batch.rows, max_size) {
                continue;
            }
            let count = symbols.count() as usize + 1;
            if columns.is_empty() {
                columns.resize_with(batch.program.column_count() as usize, ColumnDesc::default)?;
            }
            while table.count < count {
                let from = table.count;
                keys.clear();
                let piece = table.pieces.first(share, (count - from).min(CHUNK));
                for slot in from..from + piece.rows {
                    keys.push(if slot == NULL_SLOT {
                        nulls::INT
                    } else {
                        slot as i32 - 1
                    })?;
                }
                columns[site.column as usize] = ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::SYMBOL.code(),
                    data: keys.as_ptr() as u64,
                    data_size: size_of_val(keys.as_slice()) as u64,
                    identity_step: 1,
                    symbols: desc.symbols,
                    ..ColumnDesc::default()
                };
                memory.begin();
                memory.failures.begin_root(0)?;
                let batch = Batch {
                    columns,
                    rows: keys.len(),
                    keyed: None,
                    is_drawn: false,
                    ..*batch
                };
                // SAFETY: the columns hold the keys and the dictionary.
                unsafe { evaluator.evaluate(site.instr, &batch, memory) }?;
                if !memory.failures.records().is_empty() {
                    table.give_up();
                    break;
                }
                let values = memory.vectors.get(site.instr as usize).ok_or_else(|| {
                    KernelError::invalid(format!("no vector for instruction {}", site.instr))
                })?;
                table.append(values, keys.len())?;
                table.pieces.measure(keys.len(), &memory.vectors);
                if table.values.arena_bytes() > max_size {
                    table.give_up();
                    break;
                }
            }
            table.is_ready = !table.is_given_up;
        }
        Ok(())
    }
}

/// The value of a site for each key of a dictionary.
pub struct KeyTable {
    ty: SqlType,
    /// The dictionary, or none before the first and after a reset.
    symbols: Option<Symbols>,
    /// Whether the table holds the keys of the current batch.
    is_ready: bool,
    /// Whether the values of the dictionary take more than a table may hold, or
    /// one of them failed.
    is_given_up: bool,
    /// Sizes the keys that evaluate at once.
    pieces: Pieces,
    /// The rows computed without the table since it last grew.
    seen: usize,
    /// The slots the table holds.
    count: usize,
    /// The value of each slot; none for a BOOLEAN.
    values: Vector,
    /// Whether views of `values` point into the dictionary.
    is_borrowing: bool,
    bits: Bits,
}

impl KeyTable {
    fn new(ty: SqlType, pieces: Pieces, allocator: &QdbAllocator) -> KernelResult<Self> {
        let width = ty
            .vector_width()
            .ok_or_else(|| KernelError::invalid(format!("{ty} has no values")))?;
        Ok(Self {
            ty,
            symbols: None,
            is_ready: false,
            is_given_up: false,
            pieces,
            seen: 0,
            count: 0,
            values: Vector::new(width, allocator.clone()),
            is_borrowing: false,
            bits: Bits::new(allocator),
        })
    }

    fn renew(&mut self, allocator: &QdbAllocator) {
        self.reset();
        self.symbols = None;
        self.is_ready = false;
        self.pieces.renew();
        self.values = Vector::new(self.values.width(), allocator.clone());
        self.bits = Bits::new(allocator);
    }

    /// Follows the dictionary of a batch of `rows` rows, and tells whether the
    /// table, which may lack keys, is worth completing and fits in `max_size`
    /// bytes.
    fn follow(&mut self, symbols: &Symbols, rows: usize, max_size: usize) -> bool {
        let count = symbols.count() as usize + 1;
        let is_same = self.symbols.as_ref().is_some_and(|known| {
            known.is_same(symbols)
                && count >= self.count
                && (!self.is_borrowing || known.is_at(symbols))
        });
        if !is_same {
            self.reset();
        }
        self.symbols = Some(*symbols);
        if self.is_given_up {
            return false;
        }
        if self.count == count {
            return true;
        }
        self.seen = self.seen.saturating_add(rows);
        let size = if self.ty == SqlType::BOOLEAN {
            count / 8
        } else {
            count.saturating_mul(self.values.width())
        };
        let is_worth = count - self.count <= self.seen && size <= max_size;
        if is_worth {
            self.seen = 0;
        }
        is_worth
    }

    /// Frees the values, which the rows of this dictionary compute from now on.
    fn give_up(&mut self) {
        let allocator = self.bits.words.allocator().clone();
        self.reset();
        self.values = Vector::new(self.values.width(), allocator);
        self.is_given_up = true;
    }

    fn reset(&mut self) {
        self.is_given_up = false;
        self.seen = 0;
        self.count = 0;
        self.values.begin();
        self.is_borrowing = false;
        self.bits.words.clear();
        self.bits.ones = 0;
    }

    /// Appends the values of the next `rows` slots.
    fn append(&mut self, from: &Vector, rows: usize) -> KernelResult<()> {
        let count = self.count + rows;
        if self.ty == SqlType::BOOLEAN {
            let values = from.per_row::<u8>(rows)?;
            self.bits
                .append(self.count, rows, |row| values.at(row) == 1)?;
        } else if self.ty.is_variable() {
            let views = from.per_row::<View>(rows)?;
            let (slots, arena) = self.values.views(count)?;
            for (row, slot) in slots[self.count..].iter_mut().enumerate() {
                let view = views.at(row);
                let is_borrowed = self.symbols.is_some_and(|symbols| symbols.holds(&view));
                self.is_borrowing |= is_borrowed;
                *slot = if view.is_null() || is_borrowed {
                    view
                } else {
                    // SAFETY: the evaluation of the keys wrote the view of
                    // every row, and is the last one so far.
                    unsafe { view.copy_to(self.ty, arena) }?
                };
            }
        } else {
            let width = self.values.width();
            let bytes = from.bytes();
            let slots = self.values.dense_bytes(count)?;
            let target = slots
                .get_mut(self.count * width..)
                .ok_or_else(|| KernelError::invalid("a table past its slots"))?;
            if from.is_scalar() {
                target
                    .chunks_exact_mut(width)
                    .for_each(|slot| slot.copy_from_slice(bytes));
            } else if bytes.len() == target.len() {
                target.copy_from_slice(bytes);
            } else {
                return Err(KernelError::invalid("a table of another number of keys"));
            }
        }
        self.count = count;
        Ok(())
    }

    /// Computes the value of each selected row from its key in `keys`.
    pub fn read(&self, cx: &mut Cx, keys: &Vector, out: &mut Vector) -> KernelResult<()> {
        let slots = Slots { count: self.count as u32 - 1 };
        if self.ty == SqlType::BOOLEAN {
            return self.bits.read(cx, slots, self.count, keys, out);
        }
        match self.values.width() {
            1 => self.read_lanes::<u8>(cx, slots, keys, out),
            2 => self.read_lanes::<u16>(cx, slots, keys, out),
            4 => self.read_lanes::<u32>(cx, slots, keys, out),
            8 => self.read_lanes::<u64>(cx, slots, keys, out),
            16 => self.read_wide::<[u64; 2]>(cx, slots, keys, out),
            32 => self.read_wide::<[u64; 4]>(cx, slots, keys, out),
            width => Err(KernelError::invalid(format!(
                "no value is {width} bytes wide"
            ))),
        }
    }

    fn read_lanes<T: Lane>(
        &self,
        cx: &Cx,
        slots: Slots,
        keys: &Vector,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let values = self.values.values::<T>()?;
        map1(
            cx,
            keys,
            out,
            #[inline(always)]
            |keys: V<i32>| gather(values, slots.of(keys).cast::<usize>(), Mask::splat(true)),
        )
    }

    fn read_wide<T: Value>(
        &self,
        cx: &Cx,
        slots: Slots,
        keys: &Vector,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let values = self.values.values::<T>()?;
        let value = |key| {
            values
                .get(slots.one(key))
                .copied()
                .ok_or_else(|| KernelError::invalid("a key past its table"))
        };
        if keys.is_scalar() {
            return out.set_scalar(value(keys.first::<i32>()?)?);
        }
        let keys = keys.values::<i32>()?;
        let out = out.dense::<T>(cx.rows)?;
        cx.sel.try_for_each(|row| {
            if let (Some(&key), Some(out)) = (keys.get(row), out.get_mut(row)) {
                *out = value(key)?;
            }
            Ok(())
        })
    }
}

/// Maps the keys of a dictionary of `count` keys to slots.
#[derive(Copy, Clone)]
struct Slots {
    count: u32,
}

impl Slots {
    #[inline(always)]
    fn of(self, keys: V<i32>) -> V<u32> {
        let keys = keys.cast::<u32>();
        keys.simd_lt(splat(self.count))
            .select(keys + splat(1), splat(NULL_SLOT as u32))
    }

    #[inline(always)]
    fn one(self, key: i32) -> usize {
        if (key as u32) < self.count {
            key as usize + 1
        } else {
            NULL_SLOT
        }
    }
}

/// A BOOLEAN per slot.
struct Bits {
    words: AcVec<u64>,
    /// The number of slots where the value holds.
    ones: usize,
    /// The slot that differs from all others, when a single one does.
    odd: usize,
}

impl Bits {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            words: AcVec::new_in(allocator.clone()),
            ones: 0,
            odd: 0,
        }
    }

    /// Appends the values of the slots `from` to `from + rows`, of which
    /// `holds` tells the value of each.
    fn append(
        &mut self,
        from: usize,
        rows: usize,
        holds: impl Fn(usize) -> bool,
    ) -> KernelResult<()> {
        let count = from + rows;
        self.words.resize(count.div_ceil(64), 0)?;
        for row in 0..rows {
            let slot = from + row;
            let bit = holds(row);
            self.words[slot / 64] |= (bit as u64) << (slot % 64);
            self.ones += bit as usize;
        }
        let odd_bits = if self.ones == 1 { 0 } else { u64::MAX };
        if self.ones == 1 || self.ones + 1 == count {
            self.odd = self
                .words
                .iter()
                .enumerate()
                .find_map(|(at, &word)| {
                    let odd = word ^ odd_bits;
                    (odd != 0).then(|| at * 64 + odd.trailing_zeros() as usize)
                })
                .unwrap_or(NULL_SLOT);
        }
        Ok(())
    }

    /// Computes the value of each selected row from its key; `count` is the
    /// number of slots.
    fn read(
        &self,
        cx: &Cx,
        slots: Slots,
        count: usize,
        keys: &Vector,
        out: &mut Vector,
    ) -> KernelResult<()> {
        if self.ones == 0 || self.ones == count {
            return out.set_scalar((self.ones > 0) as u8);
        }
        if self.ones == 1 || self.ones + 1 == count {
            let is_one = self.ones == 1;
            let odd = splat(self.odd as u32);
            return map1(
                cx,
                keys,
                out,
                #[inline(always)]
                |keys: V<i32>| {
                    let is_odd = slots.of(keys).simd_eq(odd);
                    boolean(if is_one { is_odd } else { !is_odd })
                },
            );
        }
        let words = self.words.as_slice();
        map1(
            cx,
            keys,
            out,
            #[inline(always)]
            |keys: V<i32>| {
                let slots = slots.of(keys);
                let at = (slots >> splat(6)).cast::<usize>();
                let word = gather(words, at, Mask::splat(true));
                let bit = word >> (slots & splat(63)).cast::<u64>() & splat(1);
                bit.cast::<u8>()
            },
        )
    }
}
