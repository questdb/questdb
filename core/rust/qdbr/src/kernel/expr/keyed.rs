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
//! A comparison of the column with values of the execution, `sym = $1` or `sym IN
//! ('a', 'b')`, needs neither: Java looks their keys up in the dictionary, see
//! [`Lookup`], and the rows compare keys from the first one on. Such a comparison
//! is a site inside of a larger tree too, whose rows and keys then compare keys;
//! where Java finds none, only the larger tree has a table.
//!
//! A table belongs to one state, so the drivers of a scan share none. It
//! follows its dictionary, see [`crate::kernel::expr::symbols`]: more keys
//! extend it, another identity or generation discards it, and so does another
//! value of a slot the tree reads. A dictionary whose texts may change under
//! its keys has none. The threads that share a dictionary take keys before they
//! have texts for them, so a table keeps in mind which keys had none when it
//! computed them, and computes those again that got one since, see [`Progress`].
//!
//! A dictionary with a key whose value fails, such as a text that spells no
//! number, has no table either: the error of a row may show a text its own
//! evaluation computed, and only the rows that are selected fail.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::dictionary::KEY_BLOCK;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Texts;
use crate::kernel::expr::eval::{Batch, Evaluator, Memory};
use crate::kernel::expr::input::{
    find_invalid_dict_code, layout, validate_dict_codes, ColumnDesc, DictBitCache, DictInput,
    Mapping,
};
use crate::kernel::expr::ops;
use crate::kernel::expr::ops::kernels::{gather, map1, map1_by_width, splat, Lane, LANES, V};
use crate::kernel::expr::ops::membership::filled;
use crate::kernel::expr::ops::sets::MAX_LISTED;
use crate::kernel::expr::pieces::Pieces;
use crate::kernel::expr::program::{flags, volatility, Instr, Program};
use crate::kernel::expr::registers::Room;
use crate::kernel::expr::registry::{Cx, Op, Scope};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::{OwnedVector, Sel, Value, Vector};
use crate::kernel::expr::view::View;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};
use std::ops::{Deref, Range};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{Mask, Select, Simd};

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
    /// The keys for which the tree holds, if Java looks them up.
    pub lookup: Option<Lookup>,
    /// Whether the tree is part of the one of another site, whose table has all that
    /// this one could compute. Threads that add keys to the dictionary meanwhile would
    /// also have the two know different ones.
    is_inside: bool,
}

/// The keys that Java looks up for a comparison of a SYMBOL column, see
/// [`flags::LOOKED_UP`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Lookup {
    /// See [`Symbols::looked_up`].
    id: i64,
    /// Whether the comparison holds for all other keys instead.
    is_negated: bool,
}

impl Lookup {
    /// That of the tree of `instr`, if it is one.
    fn of(program: &Program, instr: &Instr) -> Option<Self> {
        if instr.flags & flags::LOOKED_UP != 0 {
            let &id = program.imms(instr).last()?;
            let is_negated = instr.flags & flags::NEGATED != 0;
            return Some(Self { id, is_negated });
        }
        // a NOT IN is the NOT of an IN
        match (instr.op, program.args(instr)) {
            (op, &[set]) if ops::negates(&op) => {
                let Self { id, is_negated } = Self::of(program, program.instr(set as usize).ok()?)?;
                Some(Self { id, is_negated: !is_negated })
            }
            _ => None,
        }
    }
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

/// The sites of `program`, each after those inside of its tree.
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
            // no other call that computes a SYMBOL has a dictionary of the execution
            _ if is_symbol && !ops::interns(&instr.op) || scope == Scope::Row => {
                (Reads::Anything, Scope::Row)
            }
            _ => args.iter().fold(
                // the keys of a cast to SYMBOL hold for one execution
                (
                    Reads::Nothing,
                    if is_symbol { Scope::Execution } else { scope },
                ),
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
    // the trees to visit, and whether each is part of a site
    let mut open = AcVec::with_capacity_in(program.roots().len(), allocator.clone())?;
    for &root in program.roots() {
        open.push((root, false))?;
    }
    while let Some(&(at, mut is_inside)) = open.as_slice().last() {
        open.truncate(open.len() - 1);
        let instr = &instrs[at as usize];
        if let (Reads::Symbol { column, keys }, scope) = reads[at as usize] {
            let lookup = Lookup::of(program, instr);
            if keys != at && names[at as usize].is_none() && (!is_inside || lookup.is_some()) {
                sites.push(Site { instr: at, keys, column, scope, lookup, is_inside })?;
                if lookup.is_some() {
                    continue;
                }
                is_inside = true;
            }
        }
        // the LET of a REF leads to the value it names
        if !matches!(instr.op, Op::Ref) {
            for &arg in program.args(instr) {
                open.push((arg, is_inside))?;
            }
        }
    }
    sites.reverse();
    Ok(sites)
}

/// The outermost of two values that trees name, which comes first.
fn least(a: Option<u16>, b: Option<u16>) -> Option<u16> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// A tree of instructions that depends on one `layout::DICT`-eligible column (non-SYMBOL).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct DictSite {
    /// The root of the tree.
    pub instr: u16,
    /// The column of the batch.
    pub column: u32,
    /// The column's SQL type.
    pub col_ty: SqlType,
    /// Scope of everything else the tree reads.
    pub scope: Scope,
}

/// The [`DictSite`]s of a program.
pub struct DictSites {
    sites: AcVec<DictSite>,
    /// By instruction the place of the one it is the root of, or [`DictSites::NONE`].
    by_instr: AcVec<u16>,
}

impl DictSites {
    const NONE: u16 = u16::MAX;

    /// Those of `program`, whose instructions are planned.
    pub fn of(program: &Program, allocator: &QdbAllocator) -> KernelResult<Self> {
        let sites = dict_sites(program, allocator)?;
        let mut by_instr = AcVec::new_in(allocator.clone());
        if !sites.is_empty() {
            by_instr.resize(program.instrs().len(), Self::NONE)?;
        }
        for (place, &DictSite { instr, .. }) in (0..Self::NONE).zip(sites.iter()) {
            by_instr[instr as usize] = place;
        }
        Ok(Self { sites, by_instr })
    }

    /// The one that instruction `instr` is the root of, and its place.
    #[inline(always)]
    pub fn of_instr(&self, instr: u16) -> Option<(u16, &DictSite)> {
        let place = *self.by_instr.get(instr as usize)?;
        // none has the place NONE
        Some((place, self.sites.get(place as usize)?))
    }
}

impl Deref for DictSites {
    type Target = [DictSite];

    fn deref(&self) -> &[DictSite] {
        &self.sites
    }
}

#[derive(Copy, Clone)]
enum DictReads {
    Nothing,
    Column {
        column: u32,
        col_ty: SqlType,
        node: u16,
    },
    Anything,
}

fn is_dict_eligible_col(ty: SqlType) -> bool {
    ty.tag() == tag::VARCHAR
        || (!ty.is_variable() && !matches!(ty.tag(), tag::SYMBOL | tag::RECORD | tag::NULL))
}

/// Finds maximal single-column expression trees over `layout::DICT`-eligible columns so Parquet
/// dictionary-encoded batches can evaluate arbitrary expressions (comparisons, functions, CASE)
/// once per `dict_id` over `0..dict_len` and answer rows via SIMD code lookup.
fn dict_sites(program: &Program, allocator: &QdbAllocator) -> KernelResult<AcVec<DictSite>> {
    let mut sites = AcVec::new_in(allocator.clone());
    let instrs = program.instrs();
    if !instrs
        .iter()
        .any(|instr| matches!(instr.op, Op::Column { .. }) && is_dict_eligible_col(instr.ty))
    {
        return Ok(sites);
    }
    let mut names = AcVec::with_capacity_in(instrs.len(), allocator.clone())?;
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
            Op::Column { index: column } if is_dict_eligible_col(instr.ty) => (
                DictReads::Column { column, col_ty: instr.ty, node: index as u16 },
                Scope::Program,
            ),
            Op::Column { .. } | Op::Ordered(_) => (DictReads::Anything, Scope::Row),
            // Regex predicates carry their own lazy-promoting `DictRegexCache` to avoid burning
            // steps or cutting on unreferenced dictionary entries.
            Op::Prepared(p) if p.may_cut => (DictReads::Anything, Scope::Row),
            Op::Bind { .. } | Op::BindList { .. } => (DictReads::Nothing, Scope::Execution),
            Op::Ref => reads[args[0] as usize],
            _ if is_symbol && !ops::interns(&instr.op)
                || scope == Scope::Row
                || instr.is_compactable =>
            {
                (DictReads::Anything, Scope::Row)
            }
            _ => args.iter().fold(
                (
                    DictReads::Nothing,
                    if is_symbol { Scope::Execution } else { scope },
                ),
                |(all, scope): (DictReads, Scope), &arg| {
                    let (one, arg_scope) = reads[arg as usize];
                    let both = match (all, one) {
                        (DictReads::Nothing, other) | (other, DictReads::Nothing) => other,
                        (
                            DictReads::Column { column: a, .. },
                            DictReads::Column { column: b, .. },
                        ) if a == b => all,
                        _ => DictReads::Anything,
                    };
                    (both, scope.max(arg_scope))
                },
            ),
        })?;
    }
    let mut open = AcVec::with_capacity_in(program.roots().len(), allocator.clone())?;
    for &root in program.roots() {
        open.push(root)?;
    }
    while let Some(&at) = open.as_slice().last() {
        open.truncate(open.len() - 1);
        let instr = &instrs[at as usize];
        if let (DictReads::Column { column, col_ty, node }, scope) = reads[at as usize] {
            // Standalone `.on_column` VARCHAR prepared kernels (`IN`, `LIKE`, `ILIKE`, `GLOB`,
            // `STARTS_WITH`, `LENGTH`, regex `~`) have dedicated direct `layout::DICT` caches.
            // Skip hoisting them as standalone sites so they execute directly, while keeping
            // `reads[at]` as `DictReads::Column` so composite outer expressions still fuse.
            let is_direct_dict_kernel = col_ty.tag() == tag::VARCHAR
                && matches!(
                    &instr.op,
                    Op::Prepared(p)
                        if p.column.is_some_and(|c| program.args(instr).get(c as usize) == Some(&node))
                );
            // `DictKeyTable::read_dict` writes into `instr`'s vector and `KeyTables::refresh`
            // builds tables without output buffers lent, so only instructions with a batch
            // register (`Room::Register`) can be `DictSite`s. Skipping `Room::None` instructions
            // (such as non-root/filter `Op::Let` or fixed-width `is_output` roots) lets the walk
            // descend and still cache eligible `Room::Register` subtrees.
            if node != at
                && !is_direct_dict_kernel
                && names[at as usize].is_none()
                && matches!(instr.room, Room::Register(_))
            {
                if !sites.iter().any(|s: &DictSite| s.instr == at) {
                    sites.push(DictSite { instr: at, column, col_ty, scope })?;
                }
                continue;
            }
        }
        if !matches!(instr.op, Op::Ref) {
            for &arg in program.args(instr) {
                open.push(arg)?;
            }
        }
    }
    sites.reverse();
    Ok(sites)
}

/// The tables of the sites of a program, for one state.
pub struct KeyTables {
    tables: AcVec<KeyTable>,
    /// Lazily populated tables for `Program::dict_sites()` when a `layout::DICT` column arrives.
    dict_tables: AcVec<DictKeyTable>,
    /// The batch of keys a table is built from: every column but that of the
    /// site is absent.
    columns: AcVec<ColumnDesc>,
    keys: AcVec<i32>,
}

/// The table of the site `site` among `tables`, when it holds every key of the
/// current batch.
#[inline]
pub fn ready(tables: &[KeyTable], site: u16) -> Option<&KeyTable> {
    tables.get(site as usize).filter(|table| table.is_ready)
}

/// The table of a `layout::DICT` site when it holds every entry of the current batch's dictionary.
#[inline]
pub fn dict_ready(tables: &[DictKeyTable], site: u16) -> Option<&DictKeyTable> {
    tables.get(site as usize).filter(|table| table.is_ready)
}

impl Deref for KeyTables {
    type Target = [KeyTable];

    fn deref(&self) -> &[KeyTable] {
        &self.tables
    }
}

impl Renew for KeyTables {
    fn renew(&mut self, excess: &mut Excess) {
        self.tables.iter_mut().for_each(|table| table.renew(excess));
        self.dict_tables
            .iter_mut()
            .for_each(|table| table.renew(excess));
        self.columns.renew(excess);
        self.keys.renew(excess);
    }
}

impl KeyTables {
    /// The tables of `program`.
    pub fn new(program: &Program, allocator: &QdbAllocator) -> KernelResult<Self> {
        let sites = program.sites();
        let mut tables = AcVec::with_capacity_in(sites.len(), allocator.clone())?;
        for site in sites {
            tables.push(KeyTable::new(
                program.instr(site.instr as usize)?.ty,
                Pieces::new(program.scratch().without_outputs()),
                allocator,
            )?)?;
        }
        Ok(Self {
            tables,
            dict_tables: AcVec::new_in(allocator.clone()),
            columns: AcVec::new_in(allocator.clone()),
            keys: AcVec::new_in(allocator.clone()),
        })
    }

    #[inline(always)]
    pub fn active_dict_tables(&self) -> Option<&[DictKeyTable]> {
        self.dict_tables
            .iter()
            .any(|t| t.is_ready)
            .then_some(self.dict_tables.as_slice())
    }

    /// Whether any ready dictionary table stores `VARCHAR` texts in state-owned arena memory.
    #[inline(always)]
    pub fn has_active_varchar_dict_tables(&self) -> bool {
        self.dict_tables
            .iter()
            .any(|t| t.is_ready && t.ty == SqlType::VARCHAR)
    }

    pub fn deactivate_dict_tables(&mut self) {
        self.dict_tables
            .iter_mut()
            .for_each(|table| table.is_ready = false);
    }

    /// Forgets the values that hold for one execution.
    pub fn end_execution(&mut self, program: &Program) {
        for (site, table) in program.sites().iter().zip(self.tables.iter_mut()) {
            if site.scope != Scope::Program {
                table.progress.symbols = None;
            }
        }
        let dict_sites = program.found_dict_sites().map_or(&[][..], |sites| sites);
        for (site, table) in dict_sites.iter().zip(self.dict_tables.iter_mut()) {
            if site.scope != Scope::Program {
                table.reset();
            }
        }
    }

    /// Brings the table of every site up to the dictionary of its column in
    /// `batch`, where that pays off. Runs before the evaluation of the batch,
    /// whose vectors it uses, within `share` bytes, or any with 0. Returns whether it is done:
    /// where the keys take long, it goes on with the next call for the batch.
    pub fn refresh(
        &mut self,
        batch: &Batch,
        share: usize,
        evaluator: &mut Evaluator,
        memory: &mut Memory,
    ) -> KernelResult<bool> {
        let Self { tables, dict_tables, columns, keys } = self;
        if batch.rows == 0 {
            tables.iter_mut().for_each(|table| table.is_ready = false);
            dict_tables
                .iter_mut()
                .for_each(|table| table.is_ready = false);
            return Ok(true);
        }
        for (at, site) in batch.program.sites().iter().enumerate() {
            // the keys read the tables of the sites inside of the tree
            let (inside, others) = tables.split_at_mut(at);
            let Some(table) = others.first_mut() else {
                break;
            };
            table.is_ready = false;
            let Some(desc) = batch.columns.get(site.column as usize) else {
                continue;
            };
            // `layout::DICT` stores a dictionary id in `desc.symbols`, not a `Symbols` pointer.
            if desc.layout == layout::DICT || desc.ty != SqlType::SYMBOL.code() {
                continue;
            }
            // SAFETY: the caller describes the batch.
            let Some(symbols) = unsafe { Symbols::at(desc.symbols) }? else {
                continue;
            };
            // a cell with an error fails its row, not its key
            if desc.error_count > 0 {
                continue;
            }
            let max_size = if share == 0 { MAX_TABLE_SIZE } else { share };
            if let Some(Lookup { id, is_negated }) = site.lookup {
                // SAFETY: as above.
                if let Some(found) = unsafe { symbols.looked_up(id) }? {
                    table.look_up(&symbols, found, is_negated, max_size)?;
                    continue;
                }
            }
            if site.is_inside
                || !symbols.is_stable()
                || !table.follow(&symbols, batch.rows, max_size)
            {
                continue;
            }
            if columns.is_empty() {
                columns.resize_with(batch.program.column_count() as usize, ColumnDesc::default)?;
            }
            let mut is_changed = false;
            let mut is_done = true;
            // the keys that evaluate again, once a kernel cut the last ones
            let mut cut = None;
            loop {
                if table.open.is_empty() {
                    // SAFETY: the dictionary is the current batch's.
                    table.open = unsafe { table.progress.next(CHUNK) }?;
                }
                if table.open.is_empty() {
                    break;
                }
                if cut.is_none() && batch.services.is_spent() {
                    table.progress.pause();
                    is_done = false;
                    break;
                }
                let start = table.open.start;
                let most = table.pieces.from(0, share, table.open.len()).rows;
                let slots = start..start + cut.take().unwrap_or(most);
                keys.clear();
                for slot in slots.clone() {
                    keys.push(key_of(slot))?;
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
                memory.begin(batch.program, keys.len())?;
                memory.failures.begin_root(0)?;
                let batch = Batch {
                    columns,
                    rows: keys.len(),
                    keyed: Some(&*inside),
                    dict_keyed: None,
                    is_drawn: false,
                    ..*batch
                };
                let effort = batch.services.effort();
                // SAFETY: the columns hold the keys and the dictionary.
                let result = unsafe { evaluator.evaluate(site.instr, &batch, memory) };
                if let Err(error) = result {
                    cut = error.cuts(keys.len());
                    if cut.is_none() {
                        if error.is_query() {
                            table.give_up();
                            break;
                        }
                        return Err(error);
                    }
                    continue;
                }
                if !memory.failures.records().is_empty() {
                    table.give_up();
                    break;
                }
                let values = memory.vector(site.instr)?;
                table.open.start = slots.end;
                // SAFETY: as above.
                unsafe { table.write(slots, values) }?;
                is_changed = true;
                let effort = batch.services.effort() - effort;
                table
                    .pieces
                    .measure(keys.len(), memory.texts.taken(), effort);
                if table.values.arena_bytes() > max_size {
                    table.give_up();
                    break;
                }
            }
            if is_changed {
                table.bits.list(table.progress.count)?;
            }
            if !is_done {
                return Ok(false);
            }
            table.is_ready = !table.is_given_up;
        }
        // Evaluate `layout::DICT` sites once per `dict_id` when any column in `batch` uses DICT.
        let dict_sites = match batch.columns.iter().any(|c| c.layout == layout::DICT) {
            true => batch.program.dict_sites()?,
            false => &[][..],
        };
        if !dict_sites.is_empty() {
            if dict_tables.len() < dict_sites.len() {
                let allocator = columns.allocator().clone();
                let start = dict_tables.len();
                if dict_tables.reserve(dict_sites.len() - start).is_ok() {
                    for site in &dict_sites[start..] {
                        let ty = batch.program.instr(site.instr as usize)?.ty;
                        match DictKeyTable::new(
                            ty,
                            Pieces::new(batch.program.scratch().without_outputs()),
                            &allocator,
                        ) {
                            Ok(table) => {
                                if dict_tables.push(table).is_err() {
                                    break;
                                }
                            }
                            Err(err) if err.is_out_of_memory() => break,
                            Err(err) => return Err(err),
                        }
                    }
                }
            }
            let max_size = if share == 0 { MAX_TABLE_SIZE } else { share };
            enum BuildStep {
                Ok,
                GiveUp,
                Cut(usize),
            }
            for (site, table) in dict_sites.iter().zip(dict_tables.iter_mut()) {
                table.is_ready = false;
                let Some(desc) = batch.columns.get(site.column as usize) else {
                    continue;
                };
                if desc.layout != layout::DICT
                    || desc.ty != site.col_ty.code()
                    || desc.error_count > 0
                {
                    continue;
                }
                if !DictInput::is_cache_eligible(desc, site.col_ty, MAX_DICT_TABLE_ENTRIES) {
                    continue;
                }
                // SAFETY: caller describes the batch.
                let Ok(dict) = (unsafe {
                    DictInput::parse(
                        desc,
                        site.column,
                        site.col_ty,
                        batch.rows,
                        Sel::All(batch.rows),
                    )
                }) else {
                    continue;
                };
                if table.is_cached(&dict) {
                    table.is_ready = true;
                    continue;
                }
                if !table.follow(&dict, batch.rows, max_size) {
                    continue;
                }
                if batch.services.is_spent() {
                    table.abort_build();
                    continue;
                }
                if columns.is_empty()
                    && columns
                        .resize_with(batch.program.column_count() as usize, ColumnDesc::default)
                        .is_err()
                {
                    table.give_up(dict.dict_id);
                    continue;
                }
                // Clear all columns to ABSENT before populating `site.column`.
                columns.fill(ColumnDesc::default());
                let mut bit_summary = if table.ty == SqlType::BOOLEAN {
                    match table.bits.begin_words(dict.dict_len) {
                        Ok(summary) => Some(summary),
                        Err(err) if err.is_out_of_memory() => {
                            table.give_up(dict.dict_id);
                            continue;
                        }
                        Err(err) => return Err(err),
                    }
                } else {
                    table.values.begin();
                    None
                };
                let mut eval_chunk =
                    |col_desc: ColumnDesc,
                     slot_start: usize,
                     count: usize,
                     table: &mut DictKeyTable,
                     memory: &mut Memory,
                     bit_summary: &mut Option<crate::kernel::expr::input::DictBitSummary>|
                     -> KernelResult<BuildStep> {
                        columns[site.column as usize] = col_desc;
                        if let Err(err) = memory.begin(batch.program, count) {
                            return if err.is_out_of_memory() {
                                Ok(BuildStep::GiveUp)
                            } else {
                                Err(err)
                            };
                        }
                        if let Err(err) = memory.failures.begin_root(0) {
                            return if err.is_out_of_memory() {
                                Ok(BuildStep::GiveUp)
                            } else {
                                Err(err)
                            };
                        }
                        let sub_batch = Batch {
                            columns,
                            rows: count,
                            keyed: None,
                            dict_keyed: None,
                            is_drawn: false,
                            ..*batch
                        };
                        let effort = batch.services.effort();
                        // SAFETY: `col_desc` points to `ABSENT` or `dict.aux` validated by `DictInput::parse`.
                        match unsafe { evaluator.evaluate(site.instr, &sub_batch, memory) } {
                            Ok(()) => {}
                            Err(err) if err.is_out_of_memory() => return Ok(BuildStep::GiveUp),
                            Err(err) => {
                                return if let Some(smaller) = err.cuts(count) {
                                    Ok(BuildStep::Cut(smaller))
                                } else {
                                    Ok(BuildStep::GiveUp)
                                };
                            }
                        }
                        if !memory.failures.records().is_empty() {
                            return Ok(BuildStep::GiveUp);
                        }
                        let from = memory.vector(site.instr)?;
                        if let Some(summary) = bit_summary.as_mut() {
                            let vals = from.per_row::<u8>(count)?;
                            for i in 0..count {
                                table.bits.record_bit(
                                    summary,
                                    (slot_start + i) as u32,
                                    vals.at(i) == 1,
                                );
                            }
                        } else {
                            // SAFETY: `from` holds the computed values of `count` rows.
                            match unsafe {
                                table.write_values(
                                    slot_start..slot_start + count,
                                    dict.dict_len as usize + 1,
                                    from,
                                )
                            } {
                                Ok(()) => {}
                                Err(err) if err.is_out_of_memory() => {
                                    return Ok(BuildStep::GiveUp);
                                }
                                Err(err) => return Err(err),
                            }
                        }
                        let delta_effort = batch.services.effort().saturating_sub(effort);
                        let texts_taken = memory.texts.taken();
                        table.pieces.measure(count, texts_taken, delta_effort);
                        if table.values.arena_bytes() > max_size
                            || (share > 0 && texts_taken > max_size)
                        {
                            return Ok(BuildStep::GiveUp);
                        }
                        Ok(BuildStep::Ok)
                    };
                let release_build_memory = |memory: &mut Memory| {
                    let mut all = Excess::new(usize::MAX);
                    if let Ok(scratch) = memory.texts.arena_mut(Texts::SCRATCH) {
                        scratch.renew(&mut all);
                    }
                    for out_idx in 0..batch.program.text_outputs() {
                        if let Ok(arena) = memory.texts.arena_mut(Texts::OUTPUTS + out_idx as u16) {
                            arena.renew(&mut all);
                        }
                    }
                    memory.texts.select(Texts::SCRATCH);
                };
                let absent_desc = ColumnDesc {
                    layout: layout::ABSENT,
                    ty: desc.ty,
                    ..ColumnDesc::default()
                };
                let mut ok = match eval_chunk(absent_desc, 0, 1, table, memory, &mut bit_summary)? {
                    BuildStep::Ok => true,
                    BuildStep::GiveUp | BuildStep::Cut(_) => {
                        table.give_up(dict.dict_id);
                        release_build_memory(memory);
                        false
                    }
                };
                if ok && dict.dict_len > 0 {
                    let mut code = 0usize;
                    let total = dict.dict_len as usize;
                    let mut cut = None;
                    while code < total {
                        if cut.is_none() && batch.services.is_spent() {
                            table.abort_build();
                            release_build_memory(memory);
                            ok = false;
                            break;
                        }
                        let remaining = (total - code).min(CHUNK);
                        let most = table.pieces.from(0, share, remaining).rows.max(1);
                        let count = cut.take().unwrap_or(most).min(remaining).max(1);
                        let entry_desc = if site.col_ty.tag() == tag::VARCHAR {
                            ColumnDesc {
                                layout: layout::VARCHAR_SLICE,
                                ty: desc.ty,
                                aux: dict.aux,
                                aux_size: desc.aux_size,
                                identity_start: code as i32,
                                identity_step: 1,
                                ..ColumnDesc::default()
                            }
                        } else {
                            ColumnDesc {
                                layout: layout::FIXED,
                                ty: desc.ty,
                                data: dict.aux,
                                data_size: desc.aux_size,
                                identity_start: code as i32,
                                identity_step: 1,
                                ..ColumnDesc::default()
                            }
                        };
                        match eval_chunk(
                            entry_desc,
                            code + 1,
                            count,
                            table,
                            memory,
                            &mut bit_summary,
                        )? {
                            BuildStep::Ok => {
                                code += count;
                            }
                            BuildStep::Cut(smaller) if smaller > 0 && smaller < count => {
                                cut = Some(smaller);
                            }
                            BuildStep::Cut(_) | BuildStep::GiveUp => {
                                table.give_up(dict.dict_id);
                                release_build_memory(memory);
                                ok = false;
                                break;
                            }
                        }
                    }
                }
                if ok {
                    if let Some(summary) = bit_summary {
                        table.bits.finish_words(&dict, summary);
                    }
                    table.mark_ready(&dict);
                }
            }
        } else {
            dict_tables
                .iter_mut()
                .for_each(|table| table.is_ready = false);
        }
        Ok(true)
    }
}

/// Maximum dictionary entries cached in a [`DictKeyTable`] (256K entries).
const MAX_DICT_TABLE_ENTRIES: u32 = 1 << 18;
/// Small `layout::DICT` dictionaries at or below this count build their [`DictKeyTable`] eagerly
/// on the first batch.
const EAGER_DICT_TABLE_ENTRIES: u32 = 64;

/// Cached per-`dict_id` evaluation table for a [`DictSite`].
/// Slot `0` stores the NULL result (`code == -1`), and slot `code + 1` stores entry `code`.
pub struct DictKeyTable {
    ty: SqlType,
    dict_id: u64,
    dict_len: u32,
    aux: u64,
    aux_size: u64,
    seen_rows: usize,
    given_up_id: u64,
    is_built: bool,
    is_ready: bool,
    pieces: Pieces,
    values: OwnedVector,
    computed: Option<Symbols>,
    bits: DictBitCache,
}

impl DictKeyTable {
    fn new(ty: SqlType, pieces: Pieces, allocator: &QdbAllocator) -> KernelResult<Self> {
        let width = ty
            .vector_width()
            .ok_or_else(|| KernelError::invalid(format!("{ty} has no values")))?;
        Ok(Self {
            ty,
            dict_id: 0,
            dict_len: 0,
            aux: 0,
            aux_size: 0,
            seen_rows: 0,
            given_up_id: 0,
            is_built: false,
            is_ready: false,
            pieces,
            values: OwnedVector::new(width, allocator.clone()),
            computed: None,
            bits: DictBitCache::new(allocator.clone()),
        })
    }

    fn renew(&mut self, excess: &mut Excess) {
        self.reset();
        self.values.renew(excess);
        self.bits.renew(excess);
    }

    /// Whether `desc` is a live `layout::DICT` batch matching this ready table.
    #[inline(always)]
    pub fn matches_desc(&self, desc: &ColumnDesc) -> bool {
        self.is_ready
            && desc.layout == layout::DICT
            && desc.error_count == 0
            && desc.symbols != 0
            && desc.symbols == self.dict_id
            && desc.aux == self.aux
            && desc.aux_size == self.aux_size
    }

    fn reset(&mut self) {
        self.dict_id = 0;
        self.dict_len = 0;
        self.aux = 0;
        self.aux_size = 0;
        self.seen_rows = 0;
        self.given_up_id = 0;
        self.is_built = false;
        self.is_ready = false;
        self.pieces.renew();
        self.values.begin();
        self.computed = None;
        self.bits.clear();
    }

    /// Discards an incomplete build without marking `given_up_id` (used when effort budget is spent).
    fn abort_build(&mut self) {
        self.is_built = false;
        self.is_ready = false;
        self.values.begin();
        self.computed = None;
        self.bits.clear();
    }

    fn give_up(&mut self, dict_id: u64) {
        self.reset();
        let mut all = Excess::new(usize::MAX);
        self.values.renew(&mut all);
        self.bits.renew(&mut all);
        self.given_up_id = dict_id;
    }

    #[inline(always)]
    fn is_cached(&self, dict: &DictInput) -> bool {
        self.is_built
            && self.dict_id == dict.dict_id
            && self.dict_len == dict.dict_len
            && self.aux == dict.aux
            && self.aux_size == dict.aux_size
    }

    fn follow(&mut self, dict: &DictInput, rows: usize, max_size: usize) -> bool {
        if self.given_up_id == dict.dict_id {
            return false;
        }
        if self.dict_id != dict.dict_id
            || self.dict_len != dict.dict_len
            || self.aux != dict.aux
            || self.aux_size != dict.aux_size
        {
            self.reset();
            self.dict_id = dict.dict_id;
            self.dict_len = dict.dict_len;
            self.aux = dict.aux;
            self.aux_size = dict.aux_size;
        }
        self.seen_rows = self.seen_rows.saturating_add(rows);
        let count = dict.dict_len as usize + 1;
        let size = if self.ty == SqlType::BOOLEAN {
            count / 8
        } else {
            count.saturating_mul(self.values.width())
        };
        (dict.dict_len <= EAGER_DICT_TABLE_ENTRIES || self.seen_rows >= count) && size <= max_size
    }

    fn mark_ready(&mut self, dict: &DictInput) {
        self.dict_id = dict.dict_id;
        self.dict_len = dict.dict_len;
        self.aux = dict.aux;
        self.aux_size = dict.aux_size;
        self.is_built = true;
        self.is_ready = true;
    }

    /// # Safety
    /// `from` holds computed values for `slots.len()` rows.
    unsafe fn write_values(
        &mut self,
        slots: Range<usize>,
        total: usize,
        from: &Vector,
    ) -> KernelResult<()> {
        let rows = slots.len();
        if self.ty.is_variable() {
            let views = from.per_row::<View>(rows)?;
            let (all, arena) = self.values.views(total)?;
            let targets = all.get_mut(slots).ok_or_else(no_slots)?;
            for (row, target) in targets.iter_mut().enumerate() {
                let view = views.at(row);
                *target = if view.is_null() {
                    view
                } else {
                    // Always copy views into `table.values`'s own arena so cached views never
                    // depend on transient batch/dict buffers across batches.
                    // SAFETY: `from` holds live views for this evaluation.
                    unsafe { view.copy_to(self.ty, arena) }?
                };
            }
        } else {
            let width = self.values.width();
            let bytes = from.bytes();
            let all = self.values.dense_bytes(total)?;
            let target = all
                .get_mut(slots.start * width..slots.end * width)
                .ok_or_else(no_slots)?;
            if from.is_scalar() {
                target
                    .chunks_exact_mut(width)
                    .for_each(|slot| slot.copy_from_slice(bytes));
            } else if bytes.len() == target.len() {
                target.copy_from_slice(bytes);
            } else {
                return Err(KernelError::invalid(
                    "a dict table of another number of keys",
                ));
            }
            self.computed = from.symbols().copied();
        }
        Ok(())
    }

    /// Reads the cached result for every selected row of `desc` (`layout::DICT`) using SIMD code
    /// validation and bitset / gather lookup.
    ///
    /// # Safety
    /// As for [`crate::kernel::expr::input::load`].
    pub unsafe fn read_dict(
        &self,
        cx: &Cx,
        desc: &ColumnDesc,
        column: u32,
        col_ty: SqlType,
        out: &mut Vector,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        let dict = unsafe { DictInput::parse(desc, column, col_ty, cx.rows, cx.sel) }?;
        if dict.dict_len != self.dict_len {
            return Err(KernelError::invalid(format!(
                "column {column} dict table length mismatch [expected={}, actual={}]",
                self.dict_len, dict.dict_len
            )));
        }
        out.set_symbols(self.computed);
        if self.ty == SqlType::BOOLEAN {
            return self.bits.lookup(&dict, column, cx, out);
        }
        match self.values.width() {
            1 => self.read_lanes::<u8>(cx, &dict, column, out),
            2 => self.read_lanes::<u16>(cx, &dict, column, out),
            4 => self.read_lanes::<u32>(cx, &dict, column, out),
            8 => self.read_lanes::<u64>(cx, &dict, column, out),
            16 => self.read_wide::<[u64; 2]>(cx, &dict, column, out),
            32 => self.read_wide::<[u64; 4]>(cx, &dict, column, out),
            width => Err(KernelError::invalid(format!(
                "no value is {width} bytes wide"
            ))),
        }
    }

    fn read_lanes<T: Lane>(
        &self,
        cx: &Cx,
        dict: &DictInput,
        column: u32,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let values = self.values.values::<T>()?;
        if values.len() <= dict.dict_len as usize {
            return Err(KernelError::invalid(format!(
                "column {column} dict table storage truncated [values={}, dictLen={}]",
                values.len(),
                dict.dict_len
            )));
        }
        match &dict.mapping {
            Mapping::Empty => {
                out.dense::<T>(0)?;
                Ok(())
            }
            &Mapping::Shared(physical) => {
                let code = dict.code_at_physical(physical);
                let slot = code.wrapping_add(1) as u32;
                if slot > dict.dict_len {
                    return Err(DictInput::invalid_code(
                        column,
                        physical,
                        code,
                        dict.dict_len,
                    ));
                }
                out.set_scalar(values[slot as usize])
            }
            _ => {
                let target = out.dense::<T>(cx.rows)?;
                if !dispatch(
                    cx.tier,
                    DictTableGather::<T> { dict, sel: cx.sel, values, target },
                ) {
                    return Err(find_invalid_dict_code(dict, column, cx.sel));
                }
                Ok(())
            }
        }
    }

    fn read_wide<T: Value>(
        &self,
        cx: &Cx,
        dict: &DictInput,
        column: u32,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let values = self.values.values::<T>()?;
        if values.len() <= dict.dict_len as usize {
            return Err(KernelError::invalid(format!(
                "column {column} dict table storage truncated [values={}, dictLen={}]",
                values.len(),
                dict.dict_len
            )));
        }
        match &dict.mapping {
            Mapping::Empty => {
                out.dense::<T>(0)?;
                Ok(())
            }
            &Mapping::Shared(physical) => {
                let code = dict.code_at_physical(physical);
                let slot = code.wrapping_add(1) as u32;
                if slot > dict.dict_len {
                    return Err(DictInput::invalid_code(
                        column,
                        physical,
                        code,
                        dict.dict_len,
                    ));
                }
                out.set_scalar(values[slot as usize])
            }
            _ => {
                validate_dict_codes(dict, column, cx)?;
                let target = out.dense::<T>(cx.rows)?;
                match (cx.sel, &dict.mapping) {
                    (Sel::All(rows), &Mapping::Run { start, step: 1 }) => {
                        let codes = dict.codes_slice(start as usize, rows);
                        for (dst, &code) in target.iter_mut().zip(codes) {
                            *dst = values[code.wrapping_add(1) as u32 as usize];
                        }
                    }
                    _ => {
                        cx.sel.for_each(|row| {
                            let code = dict.code_at_physical(dict.mapping.physical(row));
                            target[row] = values[code.wrapping_add(1) as u32 as usize];
                        });
                    }
                }
                Ok(())
            }
        }
    }
}

struct DictTableGather<'a, 'b, T> {
    dict: &'a DictInput<'b>,
    sel: Sel<'a>,
    values: &'a [T],
    target: &'a mut [T],
}

impl<T: Lane> SimdTask for DictTableGather<'_, '_, T> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> bool {
        let Self { dict, sel, values, target } = self;
        let limit = splat(dict.dict_len);
        match (sel, &dict.mapping) {
            (Sel::All(rows), &Mapping::Run { start, step: 1 }) => {
                let codes = dict.codes_slice(start as usize, rows);
                let (code_chunks, code_tail) = codes.as_chunks::<LANES>();
                let (out_chunks, out_tail) = target.as_chunks_mut::<LANES>();
                for (chunk, out) in code_chunks.iter().zip(out_chunks) {
                    let slots = (V::from_array(*chunk) + splat(1)).cast::<u32>();
                    if !slots.simd_le(limit).all() {
                        return false;
                    }
                    *out = gather(values, slots.cast::<usize>(), Mask::splat(true)).to_array();
                }
                for (&code, out) in code_tail.iter().zip(out_tail) {
                    let slot = code.wrapping_add(1) as u32;
                    if slot > dict.dict_len {
                        return false;
                    }
                    *out = values[slot as usize];
                }
                true
            }
            (Sel::All(_), &Mapping::Index(index)) => {
                let (idx_chunks, idx_tail) = index.as_chunks::<LANES>();
                let (out_chunks, out_tail) = target.as_chunks_mut::<LANES>();
                for (chunk, out) in idx_chunks.iter().zip(out_chunks) {
                    let mut c = [0i32; LANES];
                    for lane in 0..LANES {
                        c[lane] = dict.code_at_physical(chunk[lane] as usize);
                    }
                    let slots = (V::from_array(c) + splat(1)).cast::<u32>();
                    if !slots.simd_le(limit).all() {
                        return false;
                    }
                    *out = gather(values, slots.cast::<usize>(), Mask::splat(true)).to_array();
                }
                for (&idx, out) in idx_tail.iter().zip(out_tail) {
                    let slot = dict.code_at_physical(idx as usize).wrapping_add(1) as u32;
                    if slot > dict.dict_len {
                        return false;
                    }
                    *out = values[slot as usize];
                }
                true
            }
            _ => {
                let mut ok = true;
                sel.for_each(|row| {
                    let slot = dict
                        .code_at_physical(dict.mapping.physical(row))
                        .wrapping_add(1) as u32;
                    if slot > dict.dict_len {
                        ok = false;
                    } else {
                        target[row] = values[slot as usize];
                    }
                });
                ok
            }
        }
    }
}

/// The value of a site for each key of a dictionary.
pub struct KeyTable {
    ty: SqlType,
    progress: Progress,
    /// The slots that the table is about to compute: the rest of what [`Progress::next`] told
    /// last.
    open: Range<usize>,
    /// Whether the table holds the keys of the current batch.
    is_ready: bool,
    /// Whether the keys are those that Java looked up in the dictionary.
    is_looked_up: bool,
    /// Whether the values of the dictionary take more than a table may hold, or
    /// one of them failed.
    is_given_up: bool,
    /// Sizes the keys that evaluate at once.
    pieces: Pieces,
    /// The value of each slot; none for a BOOLEAN.
    values: OwnedVector,
    /// The dictionary of the values, when they are the keys of a cast to SYMBOL.
    computed: Option<Symbols>,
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
            progress: Progress::new(allocator),
            open: 0..0,
            is_ready: false,
            is_looked_up: false,
            is_given_up: false,
            pieces,
            values: OwnedVector::new(width, allocator.clone()),
            computed: None,
            is_borrowing: false,
            bits: Bits::new(allocator),
        })
    }

    fn renew(&mut self, excess: &mut Excess) {
        self.reset();
        self.progress.symbols = None;
        self.progress.gaps.renew(excess);
        self.is_ready = false;
        self.pieces.renew();
        self.values.renew(excess);
        self.bits.words.renew(excess);
        self.bits.listed.renew(excess);
    }

    /// Takes the keys `found` that Java looked up in the dictionary of a batch, for
    /// which the BOOLEAN of the site holds, or for all others with `is_negated`,
    /// unless the table takes more than `max_size` bytes.
    fn look_up(
        &mut self,
        symbols: &Symbols,
        found: &[i32],
        is_negated: bool,
        max_size: usize,
    ) -> KernelResult<()> {
        // a dictionary with more keys may have the key of a text it had none for
        let is_known =
            self.is_looked_up
                && self.progress.symbols.as_ref().is_some_and(|known| {
                    known.is_same(symbols) && known.count() == symbols.count()
                });
        if !is_known {
            self.reset();
            let count = symbols.count() as usize + 1;
            if found.len() > MAX_LISTED && count / 8 > max_size {
                return Ok(());
            }
            self.bits.look_up(found, count, is_negated)?;
            self.progress.symbols = Some(*symbols);
            self.progress.count = count;
            self.is_looked_up = true;
        }
        self.is_ready = true;
        Ok(())
    }

    /// Follows the dictionary of a batch of `rows` rows, and tells whether the
    /// table, which may lack keys, is worth completing and fits in `max_size`
    /// bytes.
    fn follow(&mut self, symbols: &Symbols, rows: usize, max_size: usize) -> bool {
        if self.is_looked_up || !self.progress.is_of(symbols, self.is_borrowing) {
            self.reset();
        }
        self.progress.symbols = Some(*symbols);
        if self.is_given_up {
            return false;
        }
        let missing = self.progress.missing();
        if missing == 0 {
            return true;
        }
        let count = self.progress.count + missing;
        let size = if self.ty == SqlType::BOOLEAN {
            count / 8
        } else {
            count.saturating_mul(self.values.width())
        };
        self.progress.is_worth(rows, missing) && size <= max_size
    }

    /// Frees the values, which the rows of this dictionary compute from now on.
    fn give_up(&mut self) {
        let allocator = self.bits.words.allocator().clone();
        self.reset();
        self.values = OwnedVector::new(self.values.width(), allocator);
        self.is_given_up = true;
    }

    fn reset(&mut self) {
        self.is_given_up = false;
        self.open = 0..0;
        self.progress.reset();
        self.values.begin();
        self.computed = None;
        self.is_borrowing = false;
        self.is_looked_up = false;
        self.bits.clear();
    }

    /// Writes the values of the slots `slots`, which `from` holds one after the
    /// other.
    ///
    /// # Safety
    /// The dictionary the table follows is that of the current batch.
    unsafe fn write(&mut self, slots: Range<usize>, from: &Vector) -> KernelResult<()> {
        let count = self.progress.count.max(slots.end);
        let rows = slots.len();
        if self.ty == SqlType::BOOLEAN {
            let values = from.per_row::<u8>(rows)?;
            self.bits.write(slots, count, |row| values.at(row) == 1)?;
        } else if self.ty.is_variable() {
            let views = from.per_row::<View>(rows)?;
            let (all, arena) = self.values.views(count)?;
            let targets = all.get_mut(slots.clone()).ok_or_else(no_slots)?;
            for (row, (slot, target)) in slots.zip(targets).enumerate() {
                let view = views.at(row);
                let is_borrowed = match &self.progress.symbols {
                    // SAFETY: forwarded to the caller.
                    Some(symbols) => unsafe { symbols.holds(key_of(slot), &view) }?,
                    None => false,
                };
                self.is_borrowing |= is_borrowed;
                *target = if view.is_null() || is_borrowed {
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
            let all = self.values.dense_bytes(count)?;
            let target = all
                .get_mut(slots.start * width..slots.end * width)
                .ok_or_else(no_slots)?;
            if from.is_scalar() {
                target
                    .chunks_exact_mut(width)
                    .for_each(|slot| slot.copy_from_slice(bytes));
            } else if bytes.len() == target.len() {
                target.copy_from_slice(bytes);
            } else {
                return Err(KernelError::invalid("a table of another number of keys"));
            }
            self.computed = from.symbols().copied();
        }
        self.progress.count = count;
        Ok(())
    }

    /// Computes the value of each selected row from its key in `keys`.
    pub fn read(&self, cx: &mut Cx, keys: &Vector, out: &mut Vector) -> KernelResult<()> {
        let slots = self.progress.slots();
        out.set_symbols(self.computed);
        if self.ty == SqlType::BOOLEAN {
            return self.bits.read(cx, slots, keys, out);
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

#[cold]
fn no_slots() -> KernelError {
    KernelError::invalid("a table past its slots")
}

/// How far a table with a value per key of a dictionary, whatever the values are,
/// has followed the dictionary.
pub struct Progress {
    /// The dictionary, or none before the first and after an execution.
    pub symbols: Option<Symbols>,
    /// The rows computed without the table since it last grew.
    seen: usize,
    /// The slots the table holds.
    pub count: usize,
    /// The slots whose keys had no text when their values were computed, as runs
    /// of keys that one thread took: it gives them texts from the first on.
    gaps: AcVec<Range<usize>>,
}

impl Progress {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            symbols: None,
            seen: 0,
            count: 0,
            gaps: AcVec::new_in(allocator.clone()),
        }
    }

    /// Whether the slots so far are keys of `symbols`, at the same address if the
    /// values point into the dictionary.
    pub fn is_of(&self, symbols: &Symbols, is_borrowing: bool) -> bool {
        self.symbols.as_ref().is_some_and(|known| {
            known.is_same(symbols)
                && symbols.count() as usize + 1 >= self.count
                && (!is_borrowing || known.is_at(symbols))
        })
    }

    /// Whether to compute `cost` values now, after another `rows` rows came by:
    /// once the rows since the last time are as many.
    pub fn is_worth(&mut self, rows: usize, cost: usize) -> bool {
        self.seen = self.seen.saturating_add(rows);
        let is_worth = cost <= self.seen;
        if is_worth {
            self.seen = 0;
        }
        is_worth
    }

    /// Leaves the values that are missing to the next batch, for which they are worth it.
    fn pause(&mut self) {
        self.seen = self.missing();
    }

    /// The number of slots the dictionary has and the table does not.
    pub fn missing(&self) -> usize {
        match &self.symbols {
            Some(symbols) => (symbols.count() as usize + 1).saturating_sub(self.count),
            None => 0,
        }
    }

    /// The next slots whose values the table lacks, at most `most`; none when it
    /// is complete. The caller writes them, and counts those past the end.
    ///
    /// # Safety
    /// The dictionary is that of the current batch.
    pub unsafe fn next(&mut self, most: usize) -> KernelResult<Range<usize>> {
        let Some(symbols) = &self.symbols else {
            return Ok(0..0);
        };
        // a text that arrives after the check is that of a gap, computed twice
        // SAFETY: forwarded to the caller.
        let has_text = |slot: usize| unsafe { symbols.has_text(key_of(slot)) };
        let mut at = 0;
        while let Some(gap) = self.gaps.get_mut(at) {
            let start = gap.start;
            let end = gap.end.min(start + most);
            gap.start = (start..end).find(|&slot| !has_text(slot)).unwrap_or(end);
            let filled = start..gap.start;
            if gap.start == gap.end {
                let last = self.gaps.len() - 1;
                self.gaps.swap(at, last);
                self.gaps.truncate(last);
            } else {
                at += 1;
            }
            if !filled.is_empty() {
                return Ok(filled);
            }
        }
        let slots = self.count..(self.count + most).min(symbols.count() as usize + 1);
        if symbols.is_shared() {
            for slot in slots.clone().filter(|&slot| slot != NULL_SLOT) {
                if has_text(slot) {
                    continue;
                }
                let is_first = (slot - 1) % KEY_BLOCK as usize == 0;
                match self.gaps.last_mut() {
                    Some(gap) if gap.end == slot && !is_first => gap.end += 1,
                    _ => self.gaps.push(slot..slot + 1)?,
                }
            }
        }
        Ok(slots)
    }

    pub fn reset(&mut self) {
        self.seen = 0;
        self.count = 0;
        self.gaps.clear();
    }

    /// Maps keys to the slots of the table.
    pub fn slots(&self) -> Slots {
        Slots { count: self.count as u32 - 1 }
    }
}

/// The key of a slot.
pub fn key_of(slot: usize) -> i32 {
    if slot == NULL_SLOT {
        nulls::INT
    } else {
        slot as i32 - 1
    }
}

/// Maps the keys of a dictionary of `count` keys to slots.
#[derive(Copy, Clone)]
pub struct Slots {
    count: u32,
}

impl Slots {
    #[inline(always)]
    pub fn of(self, keys: V<i32>) -> V<u32> {
        let keys = keys.cast::<u32>();
        keys.simd_lt(splat(self.count))
            .select(keys + splat(1), splat(NULL_SLOT as u32))
    }

    /// The keys that the dictionary holds, and that of NULL for any other.
    #[inline(always)]
    fn known<const N: usize>(self, keys: Simd<i32, N>) -> Simd<i32, N> {
        keys.cast::<u32>()
            .simd_lt(splat(self.count))
            .select(keys, splat(nulls::INT))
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

/// The slots for which a BOOLEAN holds.
struct Bits {
    /// A bit per slot; none where Java looked up a list of keys.
    words: AcVec<u64>,
    /// The number of slots of `words` where the value holds.
    ones: usize,
    /// The keys whose value differs from that of all others, in no order, when they
    /// are at most [`MAX_LISTED`], see `is_listed`: comparing them with the key of a
    /// row takes less than finding the bit of the row. The key of NULL stands for
    /// every key that the dictionary does not hold.
    listed: AcVec<i32>,
    is_listed: bool,
    /// Whether the value holds for the keys that `listed` does not have.
    are_others: bool,
}

impl Bits {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            words: AcVec::new_in(allocator.clone()),
            ones: 0,
            listed: AcVec::new_in(allocator.clone()),
            is_listed: false,
            are_others: false,
        }
    }

    fn clear(&mut self) {
        self.words.clear();
        self.ones = 0;
        self.listed.clear();
        self.is_listed = false;
    }

    /// Writes the values of the slots `slots`, of which `holds` tells the value of
    /// each; `count` is the number of slots from then on.
    fn write(
        &mut self,
        slots: Range<usize>,
        count: usize,
        holds: impl Fn(usize) -> bool,
    ) -> KernelResult<()> {
        self.words.resize(count.div_ceil(64), 0)?;
        for (row, slot) in slots.enumerate() {
            let word = &mut self.words[slot / 64];
            let bit = 1 << (slot % 64);
            self.ones -= (*word & bit != 0) as usize;
            if holds(row) {
                *word |= bit;
                self.ones += 1;
            } else {
                *word &= !bit;
            }
        }
        Ok(())
    }

    /// Lists the keys whose value differs from that of the others, if they are few,
    /// once each of the `count` slots has its value.
    fn list(&mut self, count: usize) -> KernelResult<()> {
        let zeros = count - self.ones;
        self.listed.clear();
        self.is_listed = self.ones.min(zeros) <= MAX_LISTED;
        self.are_others = self.ones > zeros;
        if !self.is_listed {
            return Ok(());
        }
        let others = if self.are_others { u64::MAX } else { 0 };
        for (at, &word) in self.words.iter().enumerate() {
            let mut listed = word ^ others;
            while listed != 0 {
                let slot = at * 64 + listed.trailing_zeros() as usize;
                // the last word may have more bits than slots
                if slot < count {
                    self.listed.push(key_of(slot))?;
                }
                listed &= listed - 1;
            }
        }
        Ok(())
    }

    /// Has the value hold for the keys `found`, or for all others with `is_negated`,
    /// of a dictionary of `count` slots.
    fn look_up(&mut self, found: &[i32], count: usize, is_negated: bool) -> KernelResult<()> {
        self.are_others = is_negated;
        self.is_listed = found.len() <= MAX_LISTED;
        if self.is_listed {
            self.listed.extend_from_slice(found)?;
            return Ok(());
        }
        let others = if is_negated { u64::MAX } else { 0 };
        self.words.resize(count.div_ceil(64), others)?;
        for &key in found {
            let slot = if key == nulls::INT {
                NULL_SLOT
            } else {
                key as u32 as usize + 1
            };
            // no row has a key past the ones that Java described
            if let Some(word) = self.words.get_mut(slot / 64) {
                let bit = 1 << (slot % 64);
                *word = if is_negated {
                    *word & !bit
                } else {
                    *word | bit
                };
            }
        }
        Ok(())
    }

    /// Computes the value of each selected row from its key.
    fn read(&self, cx: &Cx, slots: Slots, keys: &Vector, out: &mut Vector) -> KernelResult<()> {
        if self.is_listed {
            let listed = self.listed.as_slice();
            return match listed.len() {
                0 => out.set_scalar(self.are_others as u8),
                1 => self.compare::<1>(cx, slots, keys, out),
                2..=4 => self.compare::<4>(cx, slots, keys, out),
                5..=8 => self.compare::<8>(cx, slots, keys, out),
                _ => self.compare::<MAX_LISTED>(cx, slots, keys, out),
            };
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

    /// As [`Bits::read`], for at most `N` listed keys.
    fn compare<const N: usize>(
        &self,
        cx: &Cx,
        slots: Slots,
        keys: &Vector,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let listed: [i32; N] = filled(&self.listed);
        let are_others = self.are_others;
        if listed.contains(&nulls::INT) {
            return map1_by_width!(i32 => u8, cx, keys, out, |keys| {
                is_one_of(slots.known(keys), listed) ^ Mask::splat(are_others)
            });
        }
        map1_by_width!(i32 => u8, cx, keys, out, |keys| {
            is_one_of(keys, listed) ^ Mask::splat(are_others)
        })
    }
}

/// Whether each of `keys` is one of `listed`.
#[inline(always)]
fn is_one_of<const N: usize, const L: usize>(keys: Simd<i32, L>, listed: [i32; N]) -> Mask<i32, L> {
    let mut is_listed = Mask::splat(false);
    for key in listed {
        is_listed |= keys.simd_eq(splat(key));
    }
    is_listed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::input::{layout, ColumnDesc, DictInput};
    use crate::kernel::expr::tests::Writer;
    use crate::kernel::expr::vector::Sel;

    #[test]
    fn dict_key_table_resets_pieces_on_renew_and_dict_switch() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // Program with text scratch (`upper(col) = 'A'`), so `Pieces` tracks `most_rows`,
        // `text_bytes`, and `effort`.
        let mut w = Writer::default();
        let c = w.column(0, SqlType::VARCHAR);
        let up = w.call("UPPER", SqlType::STRING, &[c]);
        let rhs = w.constant(
            SqlType::STRING,
            &crate::kernel::expr::tests::layouts::utf16("A"),
        );
        let eq = w.call("EQ_STR", SqlType::BOOLEAN, &[up, rhs]);
        w.root(eq);
        let program = Program::parse(&w.bytes(), alloc.clone()).unwrap();
        let mut table = DictKeyTable::new(
            SqlType::BOOLEAN,
            Pieces::new(program.scratch().without_outputs()),
            &alloc,
        )
        .unwrap();

        let a1 = [b"a".as_slice()];
        let a2 = [b"b".as_slice()];
        let aux1 = [[((a1[0].len() as u64) << 4) | 2, a1[0].as_ptr() as u64]];
        let aux2 = [[((a2[0].len() as u64) << 4) | 2, a2[0].as_ptr() as u64]];
        let codes = [0i32; 4];
        let desc1 = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: codes.as_ptr() as u64,
            data_size: (codes.len() * 4) as u64,
            aux: aux1.as_ptr() as u64,
            aux_size: 16,
            identity_step: 1,
            symbols: 11,
            ..ColumnDesc::default()
        };
        let desc2 = ColumnDesc { aux: aux2.as_ptr() as u64, symbols: 22, ..desc1 };
        let dict1 = unsafe {
            DictInput::parse(
                &desc1,
                0,
                SqlType::VARCHAR,
                codes.len(),
                Sel::All(codes.len()),
            )
        }
        .unwrap();
        let dict2 = unsafe {
            DictInput::parse(
                &desc2,
                0,
                SqlType::VARCHAR,
                codes.len(),
                Sel::All(codes.len()),
            )
        }
        .unwrap();

        // 1. Short-entry dict grows `most_rows`; switching to `dict2` must reset `pieces` back to
        // conservative 1-row start so a short->long switch does not overshoot `share`.
        assert!(table.follow(&dict1, 4, MAX_TABLE_SIZE));
        assert_eq!(table.pieces.from(0, 4096, 256).rows, 1);
        table.pieces.measure(64, 64, 1);
        assert!(table.pieces.from(0, 4096, 256).rows >= 64);

        assert!(table.follow(&dict2, 4, MAX_TABLE_SIZE));
        assert_eq!(table.pieces.from(0, 4096, 256).rows, 1);

        // 2. Heavy-entry dict drives `text_bytes` and `effort` high (throttling chunks to 1);
        // `renew` must clear both so the next execution ramps up normally on short entries.
        table.pieces.measure(1, 65_536, 100_000);
        assert_eq!(table.pieces.from(0, 4096, 256).rows, 1);
        table.pieces.measure(1, 16, 1);
        // Still throttled by decayed heavy `text_bytes`/`effort` before renew.
        assert_eq!(table.pieces.from(0, 4096, 256).rows, 1);

        table.renew(&mut Excess::new(0));
        assert_eq!(table.pieces.from(0, 4096, 256).rows, 1);
        table.pieces.measure(1, 16, 1);
        assert_eq!(table.pieces.from(0, 4096, 256).rows, 8);
    }
}
