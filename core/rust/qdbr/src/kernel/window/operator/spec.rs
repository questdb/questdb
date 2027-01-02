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

//! What the rows of a window operator have, and what it computes over them.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::Value;
use crate::kernel::expr::view::View;
use crate::kernel::key_columns::is_same_value;
use crate::kernel::key_spec::KeySpec;
use crate::kernel::lists::copied;
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::{Field, RowLayout};
use crate::kernel::simd::Tier;
use crate::kernel::sort::keys::{flags, KeyDesc, SortKeys, GROWING};
use crate::kernel::window::create::{create_total, Call, Family};
use crate::kernel::window::frame::{Exclusion, Frame, FrameMode};
use crate::kernel::window::least::TOLERANCE;
use crate::kernel::window::marks::bits_of;
use crate::kernel::window::memory::{with_width, Cells, Order as RowOrder};
use crate::kernel::window::operator::reorder::SortKey;
use crate::kernel::window::stream::{States, STATE_PREFETCH_DISTANCE};
use crate::kernel::window::RangeColumn;
use alloc_checked::claim::Claim;
use std::ops::Range;

/// A column of the input that the operator keeps: for a call, for an order, or for the output.
#[derive(Copy, Clone, Debug)]
pub struct Kept {
    pub column: u32,
    pub ty: SqlType,
    pub is_output: bool,
}

/// The arguments and results up to which calls read and write them faster by the place of a row in
/// the order than in rows that the driver moved to their partition.
///
/// Measured (`THIN=1`, 1M rows, 1 thread, M4 Pro, `v = sum(args.len() + 1)`):
/// - `v <= 6`: sort-partitions wins 70/72 cases across `ii`/`il`/`ll` keys, 10/10k/1M partitions,
///   random/rising inputs (up to 4.5x faster and 30-100x fewer native allocations);
/// - `v = 8`: `ii random 10` regresses by +33% cycles (205 vs 154) due to random gather/scatter
///   across 8 separate 8 MB column arrays;
/// - `v >= 10`: hash-spread wins all random 10 and 10k partition cases by up to 1.69x because
///   256 KiB hash partitions keep all row fields in L2 cache.
const MOST_SORTED_VALUES: usize = 6;

/// [`Kept`], and what for.
#[derive(Copy, Clone, Debug)]
pub(super) struct OwnKept {
    pub column: u32,
    pub ty: SqlType,
    pub is_output: bool,
    /// Whether a call or an order reads the column in each row. A cell of it that failed ends the
    /// query, where one of the output, or that a call [takes](Call::takes) from some rows, only
    /// fails what reads it there.
    pub is_read: bool,
    /// The field of a column that calls and orders read once all rows are there.
    pub field: Option<usize>,
}

/// In which rows calls and orders read a kept column.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Read {
    Never,
    /// Where a result takes it, see [`Call::takes`].
    Taken,
    Always,
}

/// An order of the rows of each partition, for the calls that name it.
#[derive(Copy, Clone)]
pub struct Order<'a> {
    /// The ORDER BY, whose columns are indexes of kept ones. Empty for the order of the input.
    pub keys: &'a [KeyDesc],
    /// How many leading keys of `keys` the input already delivers: `0` for none, `+n` for the
    /// first `n` keys in the requested direction (`n == keys.len()` means fully presorted), `-n`
    /// for the first `n` keys in the exact reverse of the requested direction.
    pub delivered_keys: i32,
    /// Whether floating point keys that differ are never peers. Else those within the
    /// tolerance of a comparison in SQL are.
    pub has_exact_peers: bool,
}

impl Order<'_> {
    pub fn is_presorted(&self) -> bool {
        self.delivered_keys >= 0 && self.delivered_keys as usize == self.keys.len()
    }
}

/// A call of a window function over one of the orders.
#[derive(Copy, Clone)]
pub struct CallOver<'a> {
    pub family: Family,
    /// The kept columns that it reads, see [`Call::args`].
    pub args: &'a [u32],
    pub result: SqlType,
    pub frame: Frame,
    pub is_ignoring_nulls: bool,
    pub params: &'a [i64],
    pub position: i32,
    pub order: u32,
}

/// [`Order`], with memory of its own.
pub(super) struct OwnOrder {
    pub keys: AcVec<KeyDesc>,
    pub delivered_keys: i32,
    pub has_exact_peers: bool,
    /// The strictly longer compatible host order whose sort this order shares (`T213(c)`), if any.
    pub shared_with: Option<usize>,
}

impl OwnOrder {
    pub fn is_presorted(&self) -> bool {
        self.delivered_keys >= 0 && self.delivered_keys as usize == self.keys.len()
    }

    pub fn delivered_count(&self) -> usize {
        self.delivered_keys.unsigned_abs() as usize
    }

    pub fn is_delivered_reverse(&self) -> bool {
        self.delivered_keys < 0
    }
}

/// [`CallOver`], with memory of its own.
pub(super) struct OwnCall {
    family: Family,
    pub args: AcVec<u32>,
    types: AcVec<SqlType>,
    pub result: SqlType,
    frame: Frame,
    is_partitioned: bool,
    is_ignoring_nulls: bool,
    params: AcVec<i64>,
    position: i32,
    pub order: usize,
    /// Where an entry has the state of the call, for a window of totals.
    state: usize,
}

impl OwnCall {
    fn call(&self) -> Call<'_> {
        Call {
            family: self.family,
            args: &self.types,
            result: self.result,
            frame: self.frame,
            is_partitioned: self.is_partitioned,
            is_ignoring_nulls: self.is_ignoring_nulls,
            params: &self.params,
            position: self.position,
        }
    }
}

impl Claim for Kept {}
impl Claim for OwnKept {}
impl Claim for Read {}
impl Claim for KeyDesc {}

/// The operator of a plan. All windows have the same PARTITION BY.
///
/// With a PARTITION BY, a row starts as one of a [`KeyMap`](crate::kernel::key_map::KeyMap),
/// with the word of its key and the values of its columns. Then it has
/// - its token, which has the order of the input,
/// - the values of the kept columns that a call or an order reads,
/// - and the results.
///
/// Without one, these stay columns, and only their fields count, as when the sort by the ORDER BY
/// [finds the partitions](finds_partitions), too. For a window of
/// [totals](crate::kernel::window::totals) there is a row for each key that a driver met: the
/// key, a state for each call, and the results.
pub struct WindowSpec {
    pub(super) keys: Option<KeySpec>,
    /// The kept columns of a PARTITION BY that the sort finds the partitions by, instead of `keys`.
    pub(super) sorted_keys: AcVec<u32>,
    /// The number of the first result among the outputs, which follow the kept columns that the
    /// caller named.
    pub(super) first_result: usize,
    /// Whether each driver adds its rows up, as all calls are [totals](Call::is_total).
    pub(super) is_total: bool,
    /// Whether this partitioned stored window delivers every used order in input order, allowing
    /// dense counting-sort grouping into columnar storage up to `MAX_COUNTED_KEYS` partitions.
    pub(super) is_counted_eligible: bool,
    pub(super) kept: AcVec<OwnKept>,
    pub(super) orders: AcVec<OwnOrder>,
    /// Execution schedule of orders: every non-shared host order followed immediately by the guest
    /// orders that share its permutation (`T213(c)`).
    pub(super) order_runs: AcVec<usize>,
    pub(super) calls: AcVec<OwnCall>,
    /// The kept column with the timestamps that RANGE frames and averages over time count.
    time: Option<u32>,
    pub(super) layout: RowLayout,
}

impl WindowSpec {
    pub fn new(
        keys: &[(u32, SqlType)],
        kept: &[Kept],
        orders: &[Order],
        calls: &[CallOver],
        time: Option<u32>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Self::with_tier(keys, kept, orders, calls, time, Tier::detect(), allocator)
    }

    pub fn with_tier(
        keys: &[(u32, SqlType)],
        kept: &[Kept],
        orders: &[Order],
        calls: &[CallOver],
        time: Option<u32>,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut reads = AcVec::new_in(allocator.clone());
        reads.resize(kept.len(), Read::Never)?;
        let mut own_calls = AcVec::new_in(allocator.clone());
        for call in calls {
            if call.order as usize >= orders.len() {
                return Err(KernelError::invalid("a call over no order"));
            }
            let mut types = AcVec::new_in(allocator.clone());
            for &column in call.args {
                let kept = kept.get(column as usize);
                types.push(kept.ok_or_else(|| not_kept("a call"))?.ty)?;
            }
            let frame = if call.frame.needs_range_column() {
                let order_keys = orders[call.order as usize].keys;
                let [key] = order_keys else {
                    return Err(KernelError::invalid(
                        "RANGE frame with offset requires a single ORDER BY expression",
                    ));
                };
                let key_ty = kept
                    .get(key.column as usize)
                    .ok_or_else(|| not_kept("an ORDER BY"))?
                    .ty;
                call.frame.validate_for_type(Some(key_ty))?
            } else {
                call.frame
            };
            let own_call = OwnCall {
                family: call.family,
                args: copied(call.args, allocator)?,
                types,
                result: call.result,
                frame,
                is_partitioned: !keys.is_empty(),
                is_ignoring_nulls: call.is_ignoring_nulls,
                params: copied(call.params, allocator)?,
                position: call.position,
                order: call.order as usize,
                state: 0,
            };
            for (argument, &column) in call.args.iter().enumerate() {
                let rows = match own_call.call().takes(argument) {
                    true => Read::Taken,
                    false => Read::Always,
                };
                if !read(&mut reads, column, rows) {
                    return Err(not_kept("a call"));
                }
            }
            own_calls.push(own_call)?;
        }
        let mut is_total = !own_calls.is_empty();
        for call in own_calls.iter() {
            is_total &= call.call().is_total(tier, allocator)?;
        }
        let first_result = kept.len();
        let (mut keys, mut kept) = (keys, copied(kept, allocator)?);
        let mut effective_delivered = AcVec::with_capacity_in(orders.len(), allocator.clone())?;
        for order in orders {
            let count = order.delivered_keys.unsigned_abs() as usize;
            if count > order.keys.len() {
                return Err(KernelError::invalid(
                    "more delivered keys than ORDER BY keys",
                ));
            }
            let mut delivered = order.delivered_keys;
            if delivered < 0 {
                // Reversing an input order reverses NULLS FIRST <-> NULLS LAST; stop before any
                // key that explicitly moves NULLs away from the natural default for its direction.
                let mut usable = count;
                for (i, key) in order.keys.iter().take(count).enumerate() {
                    let ty = kept
                        .get(key.column as usize)
                        .ok_or_else(|| not_kept("an ORDER BY"))?
                        .ty;
                    let has_null = !matches!(ty.tag(), tag::BOOLEAN | tag::BYTE | tag::SHORT);
                    let is_desc = key.flags & flags::DESC != 0;
                    let has_null_order = key.flags & flags::HAS_NULL_ORDER != 0;
                    let is_null_moved = has_null_order
                        && (ty.tag() == tag::LONG128
                            || (has_null && ((key.flags & flags::NULLS_FIRST != 0) == is_desc)));
                    if is_null_moved {
                        usable = i;
                        break;
                    }
                }
                delivered = -(usable as i32);
            }
            effective_delivered.push(if is_total {
                order.keys.len() as i32
            } else {
                delivered
            })?;
        }
        // Track orders referenced by at least one call so unused orders never participate in sort
        // planning, sharing, or finds_partitions.
        let mut is_used = AcVec::with_capacity_in(orders.len(), allocator.clone())?;
        for i in 0..orders.len() {
            is_used.push(own_calls.iter().any(|c| c.order == i))?;
        }
        // T213(c): link shorter orders whose calls are all tie-order-insensitive to the longest
        // compatible host order so one sort serves both.
        let mut shared_with = AcVec::new_in(allocator.clone());
        shared_with.resize(orders.len(), None)?;
        if !is_total && orders.len() > 1 {
            for g in 0..orders.len() {
                if !is_used[g] {
                    continue;
                }
                let guest = &orders[g];
                let guest_presorted = effective_delivered[g] >= 0
                    && effective_delivered[g] as usize == guest.keys.len();
                let guest_exact_float = guest.has_exact_peers
                    && guest.keys.iter().any(|key| {
                        kept.get(key.column as usize)
                            .is_some_and(|k| matches!(k.ty.tag(), tag::FLOAT | tag::DOUBLE))
                    });
                if guest.keys.is_empty() || guest_presorted || guest_exact_float {
                    continue;
                }
                let is_eligible = own_calls
                    .iter()
                    .filter(|call| call.order == g)
                    .all(|call| call.call().is_tie_order_insensitive());
                if !is_eligible {
                    continue;
                }
                let mut best: Option<(usize, usize)> = None;
                for (h, host) in orders.iter().enumerate() {
                    if h == g || !is_used[h] || host.keys.len() <= guest.keys.len() {
                        continue;
                    }
                    let is_prefix = guest
                        .keys
                        .iter()
                        .zip(host.keys.iter())
                        .all(|(a, b)| a.column == b.column && a.flags == b.flags);
                    if is_prefix && best.is_none_or(|(len, _)| host.keys.len() > len) {
                        best = Some((host.keys.len(), h));
                    }
                }
                if let Some((_, h)) = best {
                    shared_with[g] = Some(h);
                }
            }
        }
        let mut order_runs = AcVec::with_capacity_in(orders.len(), allocator.clone())?;
        for h in 0..orders.len() {
            if is_used[h] && shared_with[h].is_none() {
                order_runs.push(h)?;
                for g in 0..orders.len() {
                    if shared_with[g] == Some(h) {
                        order_runs.push(g)?;
                    }
                }
            }
        }
        let mut sorted_keys = AcVec::new_in(allocator.clone());
        if !is_total
            && finds_partitions(
                keys,
                &kept,
                orders,
                &effective_delivered,
                &is_used,
                &shared_with,
                calls,
                allocator,
            )?
        {
            for &(column, ty) in keys {
                let at = kept.iter().position(|kept| kept.column == column);
                let at = at.unwrap_or(kept.len());
                if at == kept.len() {
                    kept.push(Kept { column, ty, is_output: false })?;
                    reads.push(Read::Never)?;
                }
                read(&mut reads, at as u32, Read::Always);
                sorted_keys.push(at as u32)?;
            }
            keys = &[];
        }
        let mut own_orders = AcVec::new_in(allocator.clone());
        for (at, order) in orders.iter().enumerate() {
            let mut order_calls = own_calls.iter().filter(|call| call.order == at);
            // no total depends on the order, and nothing compares the rows of an input that has
            // it except to find peers or evaluate SQL RANGE value offsets
            let delivered = effective_delivered[at];
            let is_sorted = is_total || (delivered >= 0 && delivered as usize == order.keys.len());
            let is_compared = !is_sorted
                || order_calls.any(|call| {
                    call.family.has_peers()
                        || call.frame.needs_peers()
                        || call.frame.needs_range_column()
                });
            for key in order.keys {
                if kept.get(key.column as usize).is_none()
                    || is_compared && !read(&mut reads, key.column as u32, Read::Always)
                {
                    return Err(not_kept("an ORDER BY"));
                }
            }
            own_orders.push(OwnOrder {
                keys: copied(order.keys, allocator)?,
                delivered_keys: delivered,
                has_exact_peers: order.has_exact_peers,
                shared_with: shared_with[at],
            })?;
        }
        if let Some(column) = time {
            if !read(&mut reads, column, Read::Always) {
                return Err(not_kept("a RANGE frame"));
            }
            let ty = kept[column as usize].ty;
            if !matches!(ty.tag(), tag::TIMESTAMP | tag::DATE | tag::LONG) {
                return Err(KernelError::invalid(format!(
                    "a RANGE frame time column must be TIMESTAMP, DATE, or LONG, got {ty}"
                )));
            }
        }

        let keys = match keys.is_empty() {
            true => None,
            false => Some(KeySpec::new(keys, allocator)?),
        };
        let mut types = AcVec::new_in(allocator.clone());
        let mut head = 0;
        if let Some(KeySpec { layout, .. }) = &keys {
            head = layout.stride();
            types.extend(layout.fields().iter().map(|key| (key.ty, Some(key.offset))))?;
        }
        if is_total {
            for call in own_calls.iter_mut() {
                let total = create_total(call.call(), tier, allocator)?;
                call.state = head;
                head += total.aggregate().state_size().next_multiple_of(8);
            }
        } else {
            types.push((SqlType::LONG, None))?;
        }
        let mut own_kept = AcVec::with_capacity_in(kept.len(), allocator.clone())?;
        for (&Kept { column, ty, is_output }, &read) in kept.iter().zip(reads.iter()) {
            let is_read = read == Read::Always;
            let field = (read != Read::Never && !is_total).then_some(types.len());
            own_kept.push(OwnKept { column, ty, is_output, is_read, field })?;
            if field.is_some() {
                types.push((ty, None))?;
            }
        }
        for call in calls {
            types.push((call.result, None))?;
        }
        let layout = RowLayout::new(head, types.iter().copied(), allocator)?;
        let is_counted_eligible = keys.is_some()
            && !is_total
            && sorted_keys.is_empty()
            && !own_calls.is_empty()
            && order_runs.iter().all(|&order| {
                let own = &own_orders[order];
                own.is_presorted() || own.keys.is_empty()
            });
        Ok(Self {
            keys,
            sorted_keys,
            first_result,
            is_total,
            is_counted_eligible,
            kept: own_kept,
            orders: own_orders,
            order_runs,
            calls: own_calls,
            time,
            layout,
        })
    }

    pub fn allocator(&self) -> &QdbAllocator {
        self.kept.allocator()
    }

    #[cfg(test)]
    pub fn is_total(&self) -> bool {
        self.is_total
    }

    /// The columns of the PARTITION BY, whose fields are the first ones.
    fn key_count(&self) -> usize {
        self.keys.as_ref().map_or(0, |keys| keys.columns.len())
    }

    /// The field of the token, which entries lack.
    pub(super) fn token(&self) -> Option<usize> {
        (!self.is_total).then(|| self.key_count())
    }

    /// The first field that a call reads or writes: those behind it are the others.
    pub(super) fn first_field(&self) -> usize {
        self.key_count() + !self.is_total as usize
    }

    /// By call of a window of totals: where an entry has its state.
    pub(super) fn states(&self) -> impl Iterator<Item = u64> + '_ {
        self.calls.iter().map(|call| call.state as u64)
    }

    /// The field of a kept column that a call or an order reads.
    pub(super) fn field_of_kept(&self, column: usize) -> KernelResult<usize> {
        let field = self.kept.get(column).and_then(|kept| kept.field);
        field.ok_or_else(|| KernelError::invalid("a column that no field has"))
    }

    /// The field of the result of a call.
    pub(super) fn field_of_result(&self, call: usize) -> usize {
        self.layout.fields().len() - self.calls.len() + call
    }

    /// The calls that return a SYMBOL, each with the kept column whose dictionary it has.
    pub(super) fn symbol_calls(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        let calls = self.calls.iter().enumerate();
        let calls = calls.filter(|(_, call)| call.result.tag() == tag::SYMBOL);
        calls.filter_map(|(at, call)| Some((at, *call.args.first()? as usize)))
    }

    /// The cells of a field of the rows. The methods below take these, or the cells that
    /// hold the values of the field elsewhere.
    pub(super) fn cells(&self, field: usize) -> KernelResult<Cells> {
        Ok(Cells::field(self.layout.field(field)?.offset))
    }

    pub(super) fn times(
        &self,
        cells: impl Fn(usize) -> KernelResult<Cells>,
    ) -> KernelResult<Option<Cells>> {
        self.time
            .map(|column| cells(self.field_of_kept(column as usize)?))
            .transpose()
    }

    pub(super) fn is_time_descending(&self, order: usize) -> Option<bool> {
        let time_col = self.time?;
        self.orders[order]
            .keys
            .iter()
            .find(|key| key.column == time_col as i32)
            .map(|key| (key.flags & flags::DESC) != 0)
    }

    /// Returns the single ORDER BY column backing SQL:2011 value-offset `RANGE` frames over
    /// `order`, or `None` when no call on `order` needs one.
    pub(super) fn range_column(
        &self,
        order: usize,
        cells: impl Fn(usize) -> KernelResult<Cells>,
    ) -> KernelResult<Option<RangeColumn>> {
        let needs = self
            .calls
            .iter()
            .any(|call| call.order == order && call.frame.needs_range_column());
        if !needs {
            return Ok(None);
        }
        let [key] = &self.orders[order].keys[..] else {
            return Err(KernelError::invalid(
                "RANGE frame with offset requires a single ORDER BY expression",
            ));
        };
        let field = self.field_of_kept(key.column as usize)?;
        let ty = self.layout.field(field)?.ty;
        let is_desc = (key.flags & flags::DESC) != 0;
        let has_null_order = (key.flags & flags::HAS_NULL_ORDER) != 0;
        let is_nulls_first = if has_null_order {
            (key.flags & flags::NULLS_FIRST) != 0
        } else {
            !is_desc
        };
        Ok(Some(RangeColumn {
            cells: cells(field)?,
            ty,
            is_desc,
            is_nulls_first,
        }))
    }

    pub(super) fn call(&self, index: usize) -> Call<'_> {
        self.calls[index].call()
    }

    /// The cells of the arguments of call `index`.
    pub(super) fn arguments<'a>(
        &'a self,
        index: usize,
        cells: impl Fn(usize) -> KernelResult<Cells> + 'a,
    ) -> impl Iterator<Item = KernelResult<Cells>> + 'a {
        let columns = self.calls[index].args.iter();
        columns.map(move |&column| cells(self.field_of_kept(column as usize)?))
    }

    /// Whether a [`WindowStream`](super::WindowStream) computes the windows: all calls are over
    /// the order of the input, and no result depends on a later row.
    pub fn is_stream(&self) -> bool {
        let [order] = &self.orders[..] else {
            return false;
        };
        // the texts of the rows that passed are gone
        let has_text = order
            .keys
            .iter()
            .any(|key| self.kept[key.column as usize].ty.is_variable());
        let has_decaying_without_time = self.time.is_none()
            && self.calls.iter().any(|call| {
                matches!(call.family, Family::Ema | Family::Vwema)
                    && call.params.get(1).copied().unwrap_or(0) != 0
            });
        (order.is_presorted() || order.keys.is_empty())
            && !(has_text && self.has_peers(0))
            && !has_decaying_without_time
            && self
                .calls
                .iter()
                .all(|call| call.call().is_stream(self.has_order(0)))
    }

    /// Whether a call has frames that slide or keep `Heap`-backed queues: a row costs it several
    /// times what it costs one whose frames only grow, and starting split avoids pinning pre-split
    /// `Heap` blocks across lane splits.
    pub(super) fn has_sliding_frames(&self) -> bool {
        self.calls.iter().any(|call| {
            if call.family == Family::Lag {
                let offset = call.params.first().copied().unwrap_or(1);
                let width = call
                    .args
                    .first()
                    .and_then(|&c| self.kept.get(c as usize))
                    .and_then(|k| k.ty.fixed_width())
                    .or_else(|| call.result.fixed_width())
                    .unwrap_or(0) as u64;
                let room = (offset.max(0) as u64)
                    .saturating_add(call.is_ignoring_nulls as u64)
                    .checked_next_power_of_two();
                if offset > 1 && room.is_none_or(|r| r.saturating_mul(width) > 256) {
                    return true;
                }
            }
            let frame = call.frame;
            (!frame.lo.is_unbounded_preceding()
                || frame.hi.is_preceding()
                || !matches!(frame.exclusion, Exclusion::NoOthers)
                || matches!(
                    frame.mode,
                    FrameMode::Groups | FrameMode::Range | FrameMode::LegacyTimeRange
                ))
                && !frame.is_current_row()
                && !frame.is_statically_empty()
        })
    }

    /// Whether the windows over `order` have an ORDER BY.
    pub(super) fn has_order(&self, order: usize) -> bool {
        !self.orders[order].keys.is_empty()
    }

    /// Whether a call over `order` asks for peers.
    pub(crate) fn has_peers(&self, order: usize) -> bool {
        let mut calls = self.calls.iter().filter(|call| call.order == order);
        self.has_order(order)
            && calls.any(|call| call.family.has_peers() || call.frame.needs_peers())
    }

    /// The values of the ORDER BY of `order`, and how they compare.
    pub(super) fn peer_keys<'a>(
        &'a self,
        order: usize,
        cells: impl Fn(usize) -> KernelResult<Cells> + 'a,
    ) -> impl Iterator<Item = KernelResult<PeerKey>> + 'a {
        let order = &self.orders[order];
        order.keys.iter().map(move |key| {
            let field = self.field_of_kept(key.column as usize)?;
            let Field { ty, width, .. } = *self.layout.field(field)?;
            Ok(PeerKey {
                cells: cells(field)?,
                ty,
                width,
                is_exact: order.has_exact_peers,
            })
        })
    }
    /// The first `count` keys of `order`, compared by exact sort equality.
    ///
    /// # Safety
    /// Any dictionary address in `symbols` is readable.
    pub(super) unsafe fn sort_keys<'a>(
        &'a self,
        order: usize,
        count: usize,
        symbols: &'a [u64],
        cells: impl Fn(usize) -> KernelResult<Cells> + 'a,
    ) -> impl Iterator<Item = KernelResult<SortKey>> + 'a {
        let order = &self.orders[order];
        order.keys[..count].iter().map(move |key| {
            let field = self.field_of_kept(key.column as usize)?;
            let Field { ty, width, .. } = *self.layout.field(field)?;
            let sym = if ty.tag() == tag::SYMBOL {
                let address = symbols.get(field).copied().unwrap_or(0);
                // SAFETY: forwarded to the caller.
                unsafe { Symbols::at(address) }?
            } else {
                None
            };
            Ok(SortKey::new(cells(field)?, ty, width, sym))
        })
    }
}

/// Notes that `rows` read a kept column. Returns whether there is one.
fn read(reads: &mut [Read], column: u32, rows: Read) -> bool {
    let read = reads.get_mut(column as usize);
    read.map(|read| *read = rows.max(*read)).is_some()
}

/// Whether the sort of the rows of a window finds the partitions too, by `keys` in front of the
/// ORDER BY: when its entries hold all of them.
#[allow(clippy::too_many_arguments)]
fn finds_partitions(
    keys: &[(u32, SqlType)],
    kept: &[Kept],
    orders: &[Order],
    delivered: &[i32],
    is_used: &[bool],
    shared_with: &[Option<usize>],
    calls: &[CallOver],
    allocator: &QdbAllocator,
) -> KernelResult<bool> {
    let mut hosts = (0..orders.len()).filter(|&i| is_used[i] && shared_with[i].is_none());
    let (Some(host), None) = (hosts.next(), hosts.next()) else {
        return Ok(false);
    };
    let order = &orders[host];
    // doubles that are equal in a sort may differ in their bits, by which partitions differ
    let is_float = |ty: SqlType| matches!(ty.tag(), tag::DOUBLE | tag::FLOAT);
    if keys.is_empty()
        || delivered[host] != 0
        || order.keys.is_empty()
        || keys.iter().any(|&(_, ty)| is_float(ty))
        || calls.iter().map(|call| call.args.len() + 1).sum::<usize>() > MOST_SORTED_VALUES
    {
        return Ok(false);
    }
    let mut descs = AcVec::new_in(allocator.clone());
    for &(_, ty) in keys {
        descs.push(partition_key(ty))?;
    }
    for key in order.keys {
        let ty = kept
            .get(key.column as usize)
            .ok_or_else(|| not_kept("an ORDER BY"))?
            .ty
            .code();
        // the longest ranks, as the dictionary comes later
        descs.push(KeyDesc { ty, symbol_count: GROWING, ..*key })?;
    }
    let sort_keys = SortKeys::new(allocator.clone(), &descs, false);
    Ok(sort_keys.is_ok_and(|keys| keys.words().is_some()))
}

/// The key of a sort that brings the rows with the same value of type `ty` together, in any order
/// of the values: a SYMBOL sorts by its number.
pub(super) fn partition_key(ty: SqlType) -> KeyDesc {
    let ty = if ty.tag() == tag::SYMBOL {
        SqlType::INT
    } else {
        ty
    };
    KeyDesc { ty: ty.code(), ..KeyDesc::default() }
}

/// A value of an ORDER BY that peers have in common.
#[derive(Copy, Clone)]
pub(super) struct PeerKey {
    cells: Cells,
    ty: SqlType,
    pub width: usize,
    is_exact: bool,
}

/// Runs `$body` with `$T` as the type of the values of `$key`, none of which vary in size, and
/// `$is_same` telling whether peers have two of them.
macro_rules! with_key {
    ($key:expr, $T:ident, $is_same:ident => $body:expr) => {
        match $key.ty.tag() {
            tag::DOUBLE if !$key.is_exact => {
                type $T = f64;
                let $is_same = is_near;
                $body
            }
            tag::DOUBLE => {
                type $T = f64;
                let $is_same = |a: f64, b: f64| (!a.is_finite() && !b.is_finite()) || a == b;
                $body
            }
            tag::FLOAT if !$key.is_exact => {
                type $T = f32;
                let $is_same = |a: f32, b: f32| is_near(a as f64, b as f64);
                $body
            }
            tag::FLOAT => {
                type $T = f32;
                let $is_same = |a: f32, b: f32| (!a.is_finite() && !b.is_finite()) || a == b;
                $body
            }
            _ => with_width!($key.width, $T => {
                let $is_same = |a: $T, b: $T| a == b;
                $body
            }),
        }
    };
}

impl PeerKey {
    /// A bit for each of up to 64 `positions`, that of the first in the lowest: whether its row
    /// has another value than the row before it, which each of them has.
    ///
    /// # Safety
    /// The rows of `order` have cells, whose texts are readable.
    #[inline(always)]
    pub unsafe fn borders(&self, order: RowOrder, positions: Range<usize>) -> u64 {
        // SAFETY: forwarded to the caller, in all calls.
        unsafe {
            if self.ty.is_variable() {
                return self.borders_as(
                    order,
                    positions,
                    #[inline(always)]
                    |a: View, b: View| is_same_value(a, b, self.ty),
                );
            }
            with_key!(self, T, is_same => self.borders_as::<T>(order, positions, is_same))
        }
    }

    /// # Safety
    /// As for [`PeerKey::borders`].
    #[inline(always)]
    unsafe fn borders_as<T: Value>(
        &self,
        order: RowOrder,
        positions: Range<usize>,
        is_same: impl Fn(T, T) -> bool,
    ) -> u64 {
        let mut values = [T::default(); 65];
        let values = &mut values[..positions.len() + 1];
        // SAFETY: forwarded to the caller.
        unsafe {
            self.cells
                .gather(order, positions.start - 1..positions.end, values)
        };
        borders_between(values, is_same)
    }

    /// Sets the bits of the rows whose value differs from that of the row before in their
    /// partition, in words of 64 rows. `last` is where each partition keeps the value of its last
    /// row.
    ///
    /// # Safety
    /// The `rows` rows have cells and a partition. The values at `last`, none of which vary in
    /// size, are this call's alone.
    #[inline(always)]
    pub unsafe fn mark_firsts(&self, rows: usize, last: States, is_first: &mut [u64]) {
        let words = (0..rows).step_by(64).zip(is_first);
        // SAFETY: forwarded to the caller.
        unsafe {
            with_key!(self, T, is_same => {
                match last {
                    States::One(last) => {
                        let last = last as *mut T;
                        // that of the row before, and those of the next rows
                        let mut values = [last.read_unaligned(); 65];
                        for (first, word) in words {
                            let values = &mut values[..(rows - first).min(64) + 1];
                            let next = first..first + values.len() - 1;
                            self.cells.gather(RowOrder::Same(rows), next, &mut values[1..]);
                            *word |= borders_between(values, is_same);
                            values[0] = values[values.len() - 1];
                        }
                        last.write_unaligned(values[0]);
                    }
                    States::Each(states, offset) => {
                        for ((first, word), states) in words.zip(states[..rows].chunks(64)) {
                            let differs = #[inline(always)]
                            |(&state, row)| {
                                let last = (state as usize + offset) as *mut T;
                                let value = self.cells.read::<T>(row);
                                !is_same(last.replace(value), value)
                            };
                            *word |= bits_of(states.iter().zip(first..).map(differs));
                        }
                    }
                    States::EachFar(states, offset) => {
                        let all = &states[..rows];
                        for ((first, word), chunk) in words.zip(all.chunks(64)) {
                            let differs = #[inline(always)]
                            |(&state, row)| {
                                if let Some(&ahead) = all.get(row + STATE_PREFETCH_DISTANCE) {
                                    prefetch_read((ahead as usize + offset) as *const u8);
                                }
                                let last = (state as usize + offset) as *mut T;
                                let value = self.cells.read::<T>(row);
                                !is_same(last.replace(value), value)
                            };
                            *word |= bits_of(chunk.iter().zip(first..).map(differs));
                        }
                    }
                }
            })
        }
    }
}

/// A bit for each of up to 64 pairs of neighbours, that of the first in the lowest: whether their
/// values differ.
#[inline(always)]
fn borders_between<T: Copy>(values: &[T], is_same: impl Fn(T, T) -> bool) -> u64 {
    bits_of(
        values
            .iter()
            .zip(&values[1..])
            .map(|(&a, &b)| !is_same(a, b)),
    )
}

/// Whether two values are equal to a comparison in SQL, for which no finite value is NULL.
#[inline(always)]
fn is_near(a: f64, b: f64) -> bool {
    !a.is_finite() && !b.is_finite() || (a - b).abs() <= TOLERANCE
}

#[cold]
fn not_kept(what: &str) -> KernelError {
    KernelError::invalid(format!("{what} of a column that the rows do not keep"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::window::frame::Bound;

    fn spec_with_call(
        alloc: &QdbAllocator,
        family: Family,
        frame: Frame,
        params: &[i64],
    ) -> WindowSpec {
        let kept = [
            Kept { column: 0, ty: SqlType::LONG, is_output: false },
            Kept { column: 1, ty: SqlType::DOUBLE, is_output: false },
        ];
        let orders = [Order {
            keys: &[],
            delivered_keys: 0,
            has_exact_peers: false,
        }];
        let calls = [CallOver {
            family,
            args: &[1],
            result: SqlType::DOUBLE,
            frame,
            is_ignoring_nulls: false,
            params,
            position: 0,
            order: 0,
        }];
        WindowSpec::new(&[], &kept, &orders, &calls, Some(0), alloc).unwrap()
    }

    #[test]
    fn has_sliding_frames_covers_lag_far_legacy_time_range_and_preceding_hi() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // Plain running frame without LAG Far is not sliding.
        let running = spec_with_call(&alloc, Family::Sum, Frame::RUNNING, &[]);
        assert!(!running.has_sliding_frames());

        // LAG with small offset (<= 256 bytes ring: offset=4, width=8 -> room=4*8=32 <= 256) is not Far.
        let lag_near = spec_with_call(&alloc, Family::Lag, Frame::RUNNING, &[4]);
        assert!(!lag_near.has_sliding_frames());

        // LAG with large offset (> 256 bytes: offset=64, width=8 -> room=64*8=512 > 256) uses Queue (`Keep::Far`).
        let lag_far = spec_with_call(&alloc, Family::Lag, Frame::RUNNING, &[64]);
        assert!(lag_far.has_sliding_frames());

        // `ROWS BETWEEN UNBOUNDED PRECEDING AND 2 PRECEDING` (`hi < 0`) keeps a delay Queue.
        let delayed_hi = spec_with_call(
            &alloc,
            Family::Sum,
            Frame::rows(
                Bound::UNBOUNDED_PRECEDING,
                Bound::preceding(2),
                Exclusion::NoOthers,
            )
            .unwrap(),
            &[],
        );
        assert!(delayed_hi.has_sliding_frames());

        // LegacyTimeRange with `UNBOUNDED PRECEDING AND 10 PRECEDING` keeps a time-indexed Queue.
        let legacy_range = spec_with_call(
            &alloc,
            Family::Sum,
            Frame::new(
                FrameMode::LegacyTimeRange,
                Bound::UNBOUNDED_PRECEDING,
                Bound::preceding(10),
                Exclusion::NoOthers,
            )
            .unwrap(),
            &[],
        );
        assert!(legacy_range.has_sliding_frames());
    }
}
