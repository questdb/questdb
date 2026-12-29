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
//! What a GROUP BY is, as its plan knows it: the keys, the aggregates and where the parts
//! of a group lie.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::create::{aggregate, results, Call, Function};
use crate::kernel::agg::types::Views;
use crate::kernel::agg::{Aggregate, Finish, States};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::is_lent_for;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::group::inputs::GroupInput;
use crate::kernel::key_columns::{is_pair, KeyForm};
use crate::kernel::key_spec::KeySpec;
use crate::kernel::row_store::{ColumnReader, Field, NULL_FLAG};
use crate::kernel::simd::Tier;
use std::ops::Range;

/// A call of an aggregate function.
#[derive(Copy, Clone)]
pub struct AggregateCall<'a> {
    pub function: Function,
    /// The columns of a batch that hold the arguments, and their types, which are those
    /// the kernel of the function reads.
    pub args: &'a [(u32, SqlType)],
    pub result: SqlType,
    /// The constants of the call, see [`aggregate`].
    pub params: &'a [i64],
    /// The BOOLEAN column of a batch that has the condition of the FILTER, for a call with
    /// one: it adds the rows where this is true.
    pub condition: Option<u32>,
    /// The place of the call in the text of the query, which its failures point at.
    pub position: i32,
}

impl AggregateCall<'_> {
    /// Whether the call reads the same values of the same rows as this one.
    fn reads_as(&self, other: &AggregateCall) -> bool {
        self.args == other.args && self.condition == other.condition
    }
}

/// An aggregate, and where its state lies among those of a group. Several calls may read it.
pub(super) struct Aggregation {
    pub aggregate: Box<dyn Aggregate>,
    /// The arguments, by their place in [`GroupSpec::inputs`].
    pub args: AcVec<u32>,
    /// The number of arguments and order tokens of the aggregates before.
    pub first_arg: usize,
    pub reads_tokens: bool,
    /// See [`Call::end`].
    pub end: Option<bool>,
    /// Whether the first argument is a value of varying size.
    pub has_variable_value: bool,
    /// Whether this aggregation is an exact `COUNT(DISTINCT)` (`Function::CountDistinct`).
    pub is_count_distinct: bool,
    /// Whether this aggregation is `COUNT(*)` or `COUNT(expr)` (non-NULL `i64` state at `offset`).
    pub is_non_null_count: bool,
    /// Whether this aggregation supports cooperative bounded `merge_step` (e.g., `mode()`).
    pub is_stepped_merge: bool,
    /// The condition, by its place in [`GroupSpec::conditions`].
    pub condition: Option<u32>,
    pub offset: u64,
    /// The place of its first call in the text of the query.
    pub position: i32,
    /// See [`Call::shared_states`].
    shared: Option<(Function, i64)>,
}

/// The results of a call.
pub(super) struct Results {
    /// The aggregation with the states of the call, by its place in [`GroupSpec::aggregations`].
    pub aggregation: u32,
    /// What makes them of the states, unless the aggregation itself does.
    pub finish: Option<Box<dyn Finish>>,
    pub ty: SqlType,
    pub position: i32,
}

/// A column of a batch that aggregates read.
#[derive(Copy, Clone, PartialEq, Eq)]
pub(super) struct InputColumn {
    pub column: u32,
    pub ty: SqlType,
    /// Whether they only ask which values are NULL.
    pub is_null_only: bool,
    /// Whether every aggregate reading this column accepts compact 64-bit decimals.
    pub is_compactable: bool,
}

impl InputColumn {
    pub fn reader(&self, allocator: &QdbAllocator) -> KernelResult<ColumnReader> {
        match (self.is_null_only, self.is_compactable) {
            (true, _) => Ok(ColumnReader::of_nulls(self.ty, allocator)),
            (false, true) => ColumnReader::compactable(self.ty, allocator),
            (false, false) => ColumnReader::new(self.ty, allocator),
        }
    }

    /// Whether the aggregates read its values where they are, without a copy.
    pub fn is_lent(&self, input: &GroupInput) -> bool {
        let (desc, width) = (
            input.columns.get(self.column as usize),
            self.ty.vector_width(),
        );
        match (desc, width, self.is_null_only) {
            (Some(desc), Some(width), false) => {
                is_lent_for(desc, self.ty, width, input.rows, self.is_compactable)
            }
            _ => false,
        }
    }
}

impl Aggregation {
    /// The places of the arguments and of the order tokens among those of all aggregates.
    pub fn arg_range(&self) -> Range<usize> {
        let count = self.args.len() + self.reads_tokens as usize;
        self.first_arg..self.first_arg + count
    }

    /// Whether the aggregate adds up the rows of many groups in one call when those of each
    /// follow each other.
    pub fn takes_ranges(&self) -> bool {
        self.aggregate.over_ranges().is_some() && !self.has_variable_value
    }

    /// Points the failure of a call of the aggregate at its place in the query.
    pub fn located<T>(&self, result: KernelResult<T>) -> KernelResult<T> {
        result.map_err(|error| error.at(self.position))
    }
}

impl Results {
    /// Points a failure of the call at its place in the query.
    pub fn located<T>(&self, result: KernelResult<T>) -> KernelResult<T> {
        result.map_err(|error| error.at(self.position))
    }
}

/// Compact argument-row layout for `Pass::Skip` when every aggregate is commutative/associative,
/// heap-free, order-independent, and reads only fixed-width scalar columns, and storing
/// `(key, deduplicated args [, deduplicated FILTER conditions])` is strictly smaller than
/// `(key, aggregate states)`.
pub(super) struct ArgRowSpec {
    /// Total byte stride of an argument row, aligned to 8 bytes and strictly less than
    /// [`GroupSpec::row_size`].
    pub row_size: usize,
    /// Packed payload fields behind `key_size`: `0..spec.inputs.len()` correspond 1-to-1 with
    /// [`GroupSpec::inputs`], followed by `spec.conditions.len()` 1-byte `BOOLEAN` fields
    /// corresponding 1-to-1 with [`GroupSpec::conditions`].
    pub fields: AcVec<Field>,
}

impl ArgRowSpec {
    /// Returns whether `function` is a proven commutative/associative, order-independent,
    /// fixed-state aggregate safe for argument-row partitioning on `Pass::Skip`.
    fn is_eligible_function(function: Function) -> bool {
        matches!(
            function,
            Function::CountStar
                | Function::Count
                | Function::Sum
                | Function::SumCounted
                | Function::Avg
                | Function::AvgRescale
                | Function::Min
                | Function::Max
                | Function::BitAnd
                | Function::BitOr
                | Function::BitXor
                | Function::BoolAnd
                | Function::BoolOr
                | Function::StddevPop
                | Function::StddevSamp
                | Function::VarPop
                | Function::VarSamp
                | Function::CovarPop
                | Function::CovarSamp
                | Function::Corr
                | Function::RegrIntercept
                | Function::RegrR2
                | Function::RegrSlope
                | Function::SkewnessPop
                | Function::SkewnessSamp
                | Function::KurtosisPop
                | Function::KurtosisSamp
                | Function::WeightedAvg
                | Function::Vwap
                | Function::WeightedStddevFreq
                | Function::WeightedStddevRel
                | Function::Geomean
        )
    }

    fn try_new(spec: &GroupSpec, allocator: &QdbAllocator) -> KernelResult<Option<Self>> {
        if spec.keys.is_none()
            || spec.aggregations.is_empty()
            || spec.merges_in_order
            || spec.can_fail_update
        {
            return Ok(None);
        }
        for aggregation in spec.aggregations.iter() {
            if aggregation.aggregate.grows()
                || aggregation.aggregate.can_fail_update()
                || aggregation.reads_tokens
                || aggregation.end.is_some()
                || aggregation.has_variable_value
            {
                return Ok(None);
            }
        }
        let input_count = spec.inputs.len();
        let total_fields = input_count + spec.conditions.len();
        let mut order: AcVec<(usize, bool, usize, SqlType)> =
            AcVec::with_capacity_in(total_fields, allocator.clone())?;
        for (idx, input) in spec.inputs.iter().enumerate() {
            if input.is_null_only || input.ty.is_variable() || input.ty.tag() == tag::NULL {
                return Ok(None);
            }
            let Some(width) = input.ty.fixed_width() else {
                return Ok(None);
            };
            if input.ty.vector_width() != Some(width) {
                return Ok(None);
            }
            order.push((width, false, idx, input.ty))?;
        }
        for idx in 0..spec.conditions.len() {
            order.push((1, true, idx, SqlType::BOOLEAN))?;
        }
        // Place widest fields first so all 8-byte columns sit contiguously (enabling 4x8 SIMD
        // transpose) with zero internal alignment padding.
        order.sort_unstable_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2)));

        let mut fields = AcVec::with_capacity_in(total_fields, allocator.clone())?;
        fields.resize_with(total_fields, || Field {
            ty: SqlType::UNDEFINED,
            width: 0,
            offset: 0,
        })?;
        // Pair keys (`[hash: 8B, pair: 16B]`) have `RowLayout::stride() == 32` only because of
        // power-of-2 padding: bytes `24..32` are unused by `KeyMap` and `GroupColumns`, so pack
        // compact arg fields starting at offset `24` while keeping `row_size >= spec.key_size()`
        // (sound even if `KeyMap` degrades to `Held::Tag` and copies `layout.stride()` bytes).
        let is_pair_padded = spec
            .keys
            .as_ref()
            .is_some_and(|key| spec.form() == KeyForm::Hash && is_pair(&key.layout))
            && spec.key_size() == 32;
        let mut end = if is_pair_padded { 24 } else { spec.key_size() };
        for &(width, is_cond, idx, ty) in order.iter() {
            end = end.next_multiple_of(width.min(8));
            let slot = if is_cond { input_count + idx } else { idx };
            fields[slot] = Field { ty, width, offset: end };
            end += width;
        }
        let row_size = end.next_multiple_of(8).max(spec.key_size());
        if row_size >= spec.row_size() {
            return Ok(None);
        }
        Ok(Some(Self { row_size, fields }))
    }
}

/// Value encoding of an eligible fixed-width `COUNT(DISTINCT d)` column for single-stage
/// partitioned distinct execution.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum DistinctValueKind {
    /// `i32` (`INT`, `SYMBOL`), NULL = `i32::MIN`.
    I32,
    /// `Ipv4` (`u32`), NULL = `0`.
    Ipv4,
    /// `Short` (`i16`), no NULL; stored via zigzag `(v << 1) ^ (v >> 31)` as `u32`.
    Short,
    /// `i64` (`LONG`, `DATE`, `TIMESTAMP`, `TIMESTAMP_NS`), NULL = `i64::MIN`.
    I64,
}

impl DistinctValueKind {
    #[inline(always)]
    pub(super) const fn free_val(self) -> u64 {
        match self {
            Self::I32 | Self::Short => i32::MIN as u32 as u64,
            Self::Ipv4 => 0,
            Self::I64 => i64::MIN as u64,
        }
    }

    #[inline(always)]
    pub(super) const fn is_32bit(self) -> bool {
        matches!(self, Self::I32 | Self::Ipv4 | Self::Short)
    }
}

/// Compact pair layout for single-stage partitioned `GROUP BY + COUNT(DISTINCT d)` when
/// grouping keys fit in a single word (`Word32` or `Word64`) and `d` is fixed-width.
#[derive(Copy, Clone, Debug)]
pub(super) struct PartDistinctSpec {
    /// Index of the sole `COUNT(DISTINCT)` aggregation in [`GroupSpec::aggregations`].
    pub agg_index: usize,
    /// Index of the distinct argument column in [`GroupSpec::inputs`].
    pub input_index: usize,
    /// Optional index of the `FILTER (WHERE ...)` condition in [`GroupSpec::conditions`].
    pub condition_index: Option<u32>,
    /// Byte offset of this `Set<S>` state within each group's state row.
    pub state_offset: u64,
    /// Value encoding of the distinct column.
    pub value_kind: DistinctValueKind,
    /// Form of the grouping key (`Word32` or `Word64`).
    pub key_form: KeyForm,
    /// Packed scatter stride: 8 (`Word32`+32b), 12 (`Word32`+64b or `Word64`+32b), or 16 (`Word64`+64b).
    pub pair_stride: usize,
}

impl PartDistinctSpec {
    fn try_new(spec: &GroupSpec) -> Option<Self> {
        let key = spec.keys.as_ref()?;
        let key_form = key.shape.form();
        if !matches!(key_form, KeyForm::Word32 | KeyForm::Word64) || spec.merges_in_order {
            return None;
        }
        let mut found: Option<usize> = None;
        for (idx, agg) in spec.aggregations.iter().enumerate() {
            if agg.is_count_distinct {
                if found.is_some() {
                    return None;
                }
                found = Some(idx);
            }
        }
        let agg_index = found?;
        let agg = &spec.aggregations[agg_index];
        // Skip BOOLEAN / BYTE which already use O(1) inline bitsets (`grows() == false`).
        if !agg.aggregate.grows() || agg.args.len() != 1 {
            return None;
        }
        let input_index = agg.args[0] as usize;
        let input = spec.inputs.get(input_index)?;
        if input.is_null_only {
            return None;
        }
        let value_kind = match input.ty.tag() {
            tag::INT | tag::SYMBOL => DistinctValueKind::I32,
            tag::IPV4 => DistinctValueKind::Ipv4,
            tag::SHORT => DistinctValueKind::Short,
            tag::LONG | tag::DATE | tag::TIMESTAMP => DistinctValueKind::I64,
            _ => return None,
        };
        let pair_stride = match (key_form, value_kind.is_32bit()) {
            (KeyForm::Word32, true) => 8,
            (KeyForm::Word32, false) | (KeyForm::Word64, true) => 12,
            (KeyForm::Word64, false) => 16,
            (KeyForm::Hash, _) => return None,
        };
        Some(Self {
            agg_index,
            input_index,
            condition_index: agg.condition,
            state_offset: agg.offset,
            value_kind,
            key_form,
            pair_stride,
        })
    }
}

/// The keys and the aggregates of a GROUP BY. One per plan, for any number of executions.
pub struct GroupSpec {
    /// None without a key: all rows are one group.
    pub(super) keys: Option<KeySpec>,
    /// The columns that aggregates read, each once.
    pub(super) inputs: AcVec<InputColumn>,
    /// The columns that have the conditions of a FILTER, each once.
    pub(super) conditions: AcVec<u32>,
    pub(super) aggregations: AcVec<Aggregation>,
    /// Of each call.
    pub(super) results: AcVec<Results>,
    /// The places of the aggregations, those that read the same rows one after the other: first
    /// the ones without a condition.
    pub(super) by_condition: AcVec<u32>,
    /// The bytes of the states of a group, a multiple of 8.
    pub(super) state_size: usize,
    /// The states of a group with no rows.
    pub(super) empty: AcVec<u64>,
    /// Whether states merge in the order of their rows alone, see [`Call::merges_in_order`].
    pub(super) merges_in_order: bool,
    /// Whether any aggregate can fail with a query error during row updates.
    pub(super) can_fail_update: bool,
    /// Compact argument-row layout for `Pass::Skip` when strictly smaller than `row_size()`.
    pub(super) arg_row: Option<ArgRowSpec>,
    /// Single-stage partitioned `COUNT(DISTINCT)` plan when eligible.
    pub(super) part_distinct: Option<PartDistinctSpec>,
    /// Whether any aggregate enforces a text-size limit (`string_agg` / `string_distinct_agg`).
    pub(super) has_text_limits: bool,
    /// Whether any aggregate allocates per-group heap state (`aggregate.grows()`).
    pub(super) has_growing_aggs: bool,
    /// Whether any aggregate OTHER than [`GroupSpec::part_distinct`] allocates per-group heap state.
    pub(super) has_other_growing_aggs: bool,
    /// Whether this spec has a sole unfiltered `COUNT(*)` aggregation (`state_size == 8`).
    pub(super) is_sole_count_star: bool,
}

impl GroupSpec {
    /// The groups of rows with equal values in the columns `keys`, where NULL equals NULL.
    /// `calls` may be empty: the groups are then the distinct keys.
    pub fn new(
        keys: &[(u32, SqlType)],
        calls: &[AggregateCall],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Self::with_own(None, keys, calls, allocator)
    }

    /// Like [`GroupSpec::new`]. The states of a group begin with that of `own`, an aggregate over
    /// the order tokens of all rows that the operator reads itself.
    pub(super) fn with_own(
        own: Option<Box<dyn Aggregate>>,
        keys: &[(u32, SqlType)],
        calls: &[AggregateCall],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let keys = if keys.is_empty() {
            None
        } else {
            Some(KeySpec::new(keys, allocator)?)
        };
        let mut is_arg_row_eligible = own.is_none() && keys.is_some() && !calls.is_empty();
        let mut spec = Self {
            keys,
            inputs: AcVec::new_in(allocator.clone()),
            conditions: AcVec::new_in(allocator.clone()),
            aggregations: AcVec::with_capacity_in(
                calls.len() + own.is_some() as usize,
                allocator.clone(),
            )?,
            results: AcVec::with_capacity_in(calls.len(), allocator.clone())?,
            by_condition: AcVec::with_capacity_in(calls.len(), allocator.clone())?,
            state_size: 0,
            empty: AcVec::new_in(allocator.clone()),
            merges_in_order: false,
            can_fail_update: false,
            arg_row: None,
            part_distinct: None,
            has_text_limits: false,
            has_growing_aggs: false,
            has_other_growing_aggs: false,
            is_sole_count_star: false,
        };
        let has_own = own.is_some();
        if let Some(aggregate) = own {
            spec.state_size = aggregate.state_size();
            spec.has_growing_aggs |= aggregate.grows();
            spec.aggregations.push(Aggregation {
                aggregate,
                args: AcVec::new_in(allocator.clone()),
                first_arg: 0,
                reads_tokens: true,
                end: None,
                has_variable_value: false,
                is_count_distinct: false,
                is_non_null_count: false,
                is_stepped_merge: false,
                condition: None,
                offset: 0,
                position: 0,
                shared: None,
            })?;
        }
        for call in calls {
            is_arg_row_eligible &= ArgRowSpec::is_eligible_function(call.function);
            spec.add(call, calls, allocator)?;
        }
        spec.is_sole_count_star = !has_own
            && spec.aggregations.len() == 1
            && spec.conditions.is_empty()
            && spec.inputs.is_empty()
            && calls.iter().all(|c| c.function == Function::CountStar);
        for (index, input) in spec.inputs.iter_mut().enumerate() {
            if input.is_null_only || !matches!(input.ty.tag(), tag::DECIMAL128 | tag::DECIMAL256) {
                continue;
            }
            let mut is_used = false;
            let mut all_take_compact = true;
            for aggregation in spec.aggregations.iter() {
                if aggregation.args.contains(&(index as u32)) {
                    is_used = true;
                    if !aggregation.aggregate.takes_compact() {
                        all_take_compact = false;
                        break;
                    }
                }
            }
            input.is_compactable = is_used && all_take_compact;
        }
        let Self { aggregations, by_condition, .. } = &mut spec;
        by_condition.extend(0..aggregations.len() as u32)?;
        by_condition.sort_unstable_by_key(|&at| (aggregations[at as usize].condition, at));
        spec.state_size = spec.state_size.next_multiple_of(8);
        spec.empty.resize(spec.state_size / 8, 0)?;
        let empty = [spec.empty.as_mut_ptr() as u64];
        for aggregation in spec.aggregations.iter() {
            // SAFETY: the states lie in `empty`, which no one else uses.
            let states = unsafe { States::new(&empty, aggregation.offset) };
            aggregation.aggregate.init(states);
        }
        if is_arg_row_eligible {
            spec.arg_row = ArgRowSpec::try_new(&spec, allocator)?;
        }
        if !has_own {
            spec.part_distinct = PartDistinctSpec::try_new(&spec);
        }
        spec.has_other_growing_aggs = match spec.part_distinct {
            Some(pd) => spec
                .aggregations
                .iter()
                .enumerate()
                .any(|(idx, agg)| idx != pd.agg_index && agg.aggregate.grows()),
            None => spec.has_growing_aggs,
        };
        Ok(spec)
    }

    /// Adds `call`, one of `calls`. Those that can share states do.
    fn add(
        &mut self,
        call: &AggregateCall,
        calls: &[AggregateCall],
        allocator: &QdbAllocator,
    ) -> KernelResult<()> {
        let mut args = AcVec::with_capacity_in(call.args.len(), allocator.clone())?;
        let mut types = AcVec::with_capacity_in(call.args.len(), allocator.clone())?;
        for &(column, ty) in call.args {
            // a text takes much longer to read than to tell whether there is one
            let is_null_only = call.function == Function::Count && ty.is_variable();
            let input = InputColumn { column, ty, is_null_only, is_compactable: false };
            let known = self.inputs.iter().position(|&known| known == input);
            args.push(known.unwrap_or(self.inputs.len()) as u32)?;
            if known.is_none() {
                self.inputs.push(input)?;
            }
            types.push(if is_null_only { NULL_FLAG } else { ty })?;
        }
        let condition = match call.condition {
            None => None,
            Some(column) => {
                let known = self.conditions.iter().position(|&known| known == column);
                if known.is_none() {
                    self.conditions.push(column)?;
                }
                Some(known.unwrap_or(self.conditions.len() - 1) as u32)
            }
        };
        let kernel = Call {
            function: call.function,
            args: &types,
            result: call.result,
            params: call.params,
            allocator,
        };
        let shared = kernel.shared_states(|function| {
            let is_other = |other: &AggregateCall| other.function == function;
            calls
                .iter()
                .any(|other| is_other(other) && other.reads_as(call))
        });
        let known = self.aggregations.iter().position(|known| {
            shared.is_some()
                && known.shared == shared
                && known.condition == condition
                && known.args[..] == args[..]
        });
        let states = shared.map_or(call.function, |(function, _)| function);
        let finish = match known.is_none() && states == call.function {
            true => None,
            false => Some(results::<Views>(&kernel, states, Tier::detect())?),
        };
        self.results.push(Results {
            aggregation: known.unwrap_or(self.aggregations.len()) as u32,
            finish,
            ty: call.result,
            position: call.position,
        })?;
        if known.is_some() {
            return Ok(());
        }
        let kernel = Call { function: states, ..kernel };
        let aggregate = aggregate::<Views>(&kernel, Tier::detect())?;
        let size = aggregate.state_size();
        // a state at a multiple of its size, up to 8, rarely spans two cache lines
        let offset = self
            .state_size
            .next_multiple_of(size.next_power_of_two().min(8));
        self.state_size = offset + size;
        self.merges_in_order |= kernel.merges_in_order();
        self.can_fail_update |= aggregate.can_fail_update();
        let grows = aggregate.grows();
        self.has_growing_aggs |= grows;
        self.has_text_limits |= matches!(
            call.function,
            Function::StringAgg | Function::StringDistinctAgg
        );
        self.aggregations.push(Aggregation {
            aggregate,
            args,
            first_arg: self.arg_count(),
            reads_tokens: kernel.reads_tokens(),
            end: kernel.end(),
            has_variable_value: call.args.first().is_some_and(|(_, ty)| ty.is_variable()),
            is_count_distinct: states == Function::CountDistinct,
            is_non_null_count: matches!(states, Function::CountStar | Function::Count),
            is_stepped_merge: grows && states == Function::Mode,
            condition,
            offset: offset as u64,
            position: call.position,
            shared,
        })?;
        Ok(())
    }

    /// The number of arguments of all aggregates, see [`Aggregation::arg_range`].
    pub(super) fn arg_count(&self) -> usize {
        self.aggregations
            .last()
            .map_or(0, |last| last.arg_range().end)
    }

    /// The number of columns of the result: the keys, then the aggregates.
    pub fn columns(&self) -> usize {
        self.keys.as_ref().map_or(0, |key| key.columns.len()) + self.results.len()
    }

    /// The key, which the caller knows it has.
    pub(super) fn key(&self) -> KernelResult<&KeySpec> {
        let key = self.keys.as_ref();
        key.ok_or_else(|| KernelError::invalid("groups by a key without one"))
    }

    /// The form of the words that tell groups apart.
    pub(super) fn form(&self) -> KeyForm {
        let keys = self.keys.as_ref();
        keys.map_or(KeyForm::Word64, |key| key.shape.form())
    }

    /// The bytes of the key of a group in a table, 0 without one.
    pub(super) fn key_size(&self) -> usize {
        self.keys.as_ref().map_or(0, |key| key.layout.stride())
    }

    /// The bytes of a group on its way to its partition: the key, then the states.
    pub(super) fn row_size(&self) -> usize {
        self.key_size() + self.state_size
    }

    /// The bytes of a compact argument row on `Pass::Skip`, if eligible.
    #[cfg(test)]
    pub(super) fn arg_row_size(&self) -> Option<usize> {
        self.arg_row.as_ref().map(|arg_row| arg_row.row_size)
    }

    /// Whether it reads more of the rows than their number.
    pub(super) fn reads_columns(&self) -> bool {
        self.keys.is_some() || !self.inputs.is_empty() || !self.conditions.is_empty()
    }

    /// Whether finalizing output column `inner_col` is costly (an aggregate that grows per-group
    /// heap state such as `mode`, `percentile_cont`, `string_distinct_agg`, `count_distinct`, or
    /// produces variable-width output).
    pub(super) fn is_output_costly(&self, inner_col: usize) -> bool {
        let key_cols = self.keys.as_ref().map_or(0, |key| key.fields.len());
        let Some(res_idx) = inner_col.checked_sub(key_cols) else {
            return false;
        };
        let Some(results) = self.results.get(res_idx) else {
            return false;
        };
        let Some(aggregation) = self.aggregations.get(results.aggregation as usize) else {
            return false;
        };
        aggregation.aggregate.grows() || results.ty.is_variable()
    }

    /// If output column `inner_col` reads a non-NULL `i64` count state (`COUNT(*)` or `COUNT(x)`)
    /// directly from group state memory without a separate `Finish` transform, returns its byte
    /// offset inside the group's state row.
    pub(super) fn direct_i64_count_offset(&self, inner_col: usize) -> Option<u64> {
        let key_cols = self.keys.as_ref().map_or(0, |key| key.fields.len());
        let res_idx = inner_col.checked_sub(key_cols)?;
        let results = self.results.get(res_idx)?;
        if results.finish.is_some() || results.ty != SqlType::LONG {
            return None;
        }
        let aggregation = self.aggregations.get(results.aggregation as usize)?;
        (aggregation.is_non_null_count && aggregation.aggregate.state_size() == size_of::<i64>())
            .then_some(aggregation.offset)
    }
}
