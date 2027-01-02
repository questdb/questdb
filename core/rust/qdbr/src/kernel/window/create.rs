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

//! The function of a call: which kernel computes a window function over the types of its
//! arguments and its frame.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg;
use crate::kernel::agg::count::{Count, CountRows};
use crate::kernel::agg::create as groups;
use crate::kernel::agg::decimal::{Decimal, DecimalMean, StoredTotal};
use crate::kernel::agg::extreme::{Extremal, Max, Min};
use crate::kernel::agg::percentile::Percentiles;
use crate::kernel::agg::statistics::{Bivariate, Covariance, Statistic, Variance};
use crate::kernel::agg::sum::{SumCompensated, WindowKahan};
use crate::kernel::agg::types::{
    Char, Decimal128, Decimal256, GeoByte, GeoInt, GeoLong, GeoShort, Ipv4, Long256, Uuid, Views,
};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::Value;
use crate::kernel::expr::view::View;
use crate::kernel::simd::Tier;
use crate::kernel::window::aggregate::{
    Aggregate, AggregateOfSums, Counted, Plain, Results, Sliding, SlidingSums, WindowFold,
};
use crate::kernel::window::arguments::Argument;
use crate::kernel::window::decimal::{DecimalSum, DecimalUndo, Finished, Mean, Sum};
use crate::kernel::window::folds::{
    Corr, CovarPop, CovarSamp, OfAll, OfPairs, OfSquares, Powers, StddevPop, StddevSamp, VarPop,
    VarSamp,
};
use crate::kernel::window::frame::{Exclusion, Frame, FrameMode};
use crate::kernel::window::least::{Least, LeastOfOthers};
use crate::kernel::window::memory::{Buffer, Cells};
use crate::kernel::window::moving::{Alpha, MovingAverage, MovingStep};
use crate::kernel::window::percentile::{ParallelPercentile, RadixKey};
use crate::kernel::window::ranking::{Place, Ranking};
use crate::kernel::window::stream::frames::{InRows, InTime, Running, Slid, Span};
use crate::kernel::window::stream::limit::TextLimit;
use crate::kernel::window::stream::near::{Apart, Near, Together};
use crate::kernel::window::stream::places::Places;
use crate::kernel::window::stream::single::{AdaptiveRange, Single};
use crate::kernel::window::stream::values::Earlier;
use crate::kernel::window::stream::Step;
use crate::kernel::window::subsample::buckets::Buckets;
use crate::kernel::window::subsample::lttb::Lttb;
use crate::kernel::window::subsample::ordinals::{Ordinals, Rule};
use crate::kernel::window::subsample::sdt::Sdt;
use crate::kernel::window::subsample::{Limit, Measure, Series};
use crate::kernel::window::sums::{FiniteSum, StartingAt};
use crate::kernel::window::totals::{FoldTotal, GroupTotal, Total};
use crate::kernel::window::values::{Pick, Values};
use crate::kernel::window::whole::WholePartition;
use crate::kernel::window::{Function, Rows, PIECE};

macro_rules! families {
    ($($family:ident $name:literal,)+) => {
        /// The window functions of SQL, and [`Group`](Self::Group), any aggregate function of a
        /// GROUP BY over whole partitions. Its results are those of the groups that the
        /// partitions make, where a window function may have others: `sum` and `avg` leave out
        /// infinities, and `min` takes values that lie close together for the same.
        /// [`TextLimit`](Self::TextLimit) is that of the results of a `string_agg`.
        #[derive(Copy, Clone, Debug, PartialEq, Eq)]
        #[repr(i32)]
        pub enum Family {
            $($family,)+
        }

        impl Family {
            /// Each family with its name.
            pub const ALL: &[(Self, &str)] = &[$((Self::$family, $name),)+];
        }
    };
}

families! {
    Avg "AVG",
    Cadence "CADENCE",
    Corr "CORR",
    Count "COUNT",
    CovarPop "COVAR_POP",
    CovarSamp "COVAR_SAMP",
    CumeDist "CUME_DIST",
    DenseRank "DENSE_RANK",
    Ema "EMA",
    FirstValue "FIRST_VALUE",
    Group "GROUP",
    Ksum "KSUM",
    Lag "LAG",
    LastValue "LAST_VALUE",
    Lead "LEAD",
    Lttb "LTTB",
    M4 "M4",
    Max "MAX",
    Min "MIN",
    MinMax "MINMAX",
    MultiPercentileCont "MULTI_PERCENTILE_CONT",
    MultiPercentileDisc "MULTI_PERCENTILE_DISC",
    NthValue "NTH_VALUE",
    Ntile "NTILE",
    PercentileCont "PERCENTILE_CONT",
    PercentileDisc "PERCENTILE_DISC",
    PercentRank "PERCENT_RANK",
    Rank "RANK",
    RowNumber "ROW_NUMBER",
    Sdt "SDT",
    StddevPop "STDDEV_POP",
    StddevSamp "STDDEV_SAMP",
    Sum "SUM",
    TextLimit "TEXT_LIMIT",
    Uniform "UNIFORM",
    VarPop "VAR_POP",
    VarSamp "VAR_SAMP",
    Vwema "VWEMA",
}

impl Family {
    pub fn of_name(name: &str) -> Option<Self> {
        let mut all = Self::ALL.iter();
        all.find(|(_, known)| *known == name)
            .map(|&(family, _)| family)
    }

    pub fn of_code(code: i32) -> Option<Self> {
        let index = usize::try_from(code).ok()?;
        Self::ALL.get(index).map(|&(family, _)| family)
    }

    /// Whether the function asks for the groups of peers, see [`Rows::peers`].
    pub fn has_peers(self) -> bool {
        matches!(
            self,
            Self::CumeDist | Self::DenseRank | Self::PercentRank | Self::Rank
        )
    }
}

/// A call of a window function.
#[derive(Copy, Clone, Debug)]
pub struct Call<'a> {
    pub family: Family,
    /// The types of the values that it reads per row: none for `count(*)`, the default
    /// after the value of `lag` and `lead`, the volume after the price of a VWEMA.
    pub args: &'a [SqlType],
    pub result: SqlType,
    pub frame: Frame,
    /// Whether the window has a PARTITION BY.
    pub is_partitioned: bool,
    pub is_ignoring_nulls: bool,
    /// The constants of the call: the offset, the number of the row or of the buckets; the
    /// bits of the fixed alpha and the time constant, or 0, of a moving average; the
    /// percentiles as [`Percentiles::new`] takes them; the bits of the deviation of `sdt`;
    /// the points or the stride of the other functions of SUBSAMPLE, their [`Limit`], and
    /// the gap of `lttb` or the offset of `cadence`; the most bytes of texts; the
    /// [`groups::Function`] of [`Family::Group`], and what [`groups::Call::params`] has.
    pub params: &'a [i64],
    /// Where an error of the call points at in the query.
    pub position: i32,
}

impl Call<'_> {
    /// Whether states of some rows each, whichever they are, make the result of a partition: for
    /// aggregates over whole partitions. `min(DOUBLE)` depends on the order of the rows, see
    /// [`least`](crate::kernel::window::least), and percentiles and the states of a GROUP BY that
    /// grow with their groups keep values.
    pub fn is_total(&self, tier: Tier, allocator: &QdbAllocator) -> KernelResult<bool> {
        if !self.is_partitioned || !self.frame.is_unexcluded_whole() {
            return Ok(false);
        }
        Ok(match self.family {
            Family::Min => self.args.first() != Some(&SqlType::DOUBLE),
            Family::Avg | Family::Count | Family::Ksum | Family::Max | Family::Sum => true,
            Family::VarPop | Family::VarSamp | Family::StddevPop | Family::StddevSamp => true,
            Family::Corr | Family::CovarPop | Family::CovarSamp => true,
            Family::Group => !self.group(tier, allocator)?.grows(),
            _ => false,
        })
    }

    /// The aggregate of [`Family::Group`].
    fn group(&self, tier: Tier, allocator: &QdbAllocator) -> KernelResult<Box<dyn agg::Aggregate>> {
        let function = self
            .params
            .first()
            .and_then(|&code| i32::try_from(code).ok());
        let function = function.and_then(groups::Function::of_code);
        let call = groups::Call {
            function: function.ok_or_else(|| KernelError::invalid("no function of a GROUP BY"))?,
            args: self.args,
            result: self.result,
            params: &self.params[1..],
            allocator,
        };
        if call.reads_tokens() || call.merges_in_order() || !self.frame.is_unexcluded_whole() {
            return Err(KernelError::invalid(
                "a GROUP BY over a frame, or one that reads the order of the rows",
            ));
        }
        groups::aggregate::<Views>(&call, tier)
    }

    /// Whether a result takes argument number `argument` from one row at most, and the call finds
    /// that row without the values of others. A value that failed then fails the results that take
    /// it, where one that a call reads in each row ends the query.
    pub fn takes(&self, argument: usize) -> bool {
        match self.family {
            // the default
            Family::Lag | Family::Lead if argument == 1 => true,
            // it counts the values up to the one that it takes
            Family::Lag | Family::Lead | Family::NthValue
                if self.is_ignoring_nulls && self.params.first() > Some(&1) =>
            {
                false
            }
            Family::FirstValue | Family::NthValue
                if self.frame.lo.is_unbounded_preceding()
                    && self.frame.exclusion == Exclusion::NoOthers =>
            {
                true
            }
            // a stream keeps the values for later rows, and not which of them failed
            Family::FirstValue | Family::LastValue | Family::NthValue => !self.is_stream(true),
            Family::Lag | Family::Lead => !self.is_stream(true),
            _ => false,
        }
    }

    /// Whether the function runs over a stream, as no result depends on a later row.
    /// `has_order` tells whether the window has an ORDER BY.
    pub fn is_stream(&self, has_order: bool) -> bool {
        let Self { family, frame, .. } = *self;
        match family {
            Family::DenseRank | Family::Rank | Family::RowNumber => true,
            Family::Ema | Family::Lag | Family::TextLimit | Family::Vwema => true,
            // all rows are peers
            Family::CumeDist | Family::PercentRank => !has_order,
            Family::Lead => self.params.first() == Some(&0),
            Family::Group => false,
            Family::PercentileCont | Family::PercentileDisc | Family::Ntile => false,
            Family::MultiPercentileCont | Family::MultiPercentileDisc => false,
            Family::Cadence | Family::Uniform => false,
            Family::Lttb | Family::M4 | Family::MinMax | Family::Sdt => false,
            Family::FirstValue if frame.is_unexcluded_whole() => !self.is_ignoring_nulls,
            _ => frame.is_stream(),
        }
    }

    /// Whether the result of the call is unchanged if rows that compare equal in its ORDER BY are
    /// reordered (as happens when sharing a strictly longer compatible sort, e.g. `(v)` sharing
    /// `(v, id)`).
    ///
    /// Calls that depend on row position within ties (`row_number`, `ntile`, `first_value`,
    /// `last_value`, `nth_value`, `lag`, `lead`, `ema`, `vwema`, SUBSAMPLE, non-whole `ROWS` and
    /// `RANGE` frames, floating-point `sum`/`avg`/`min`) MUST return `false`. Note that in QuestDB
    /// `RANGE ... AND CURRENT ROW` ends at the current row position rather than the last peer, so
    /// even `RANGE` frames depend on tie order.
    pub fn is_tie_order_insensitive(&self) -> bool {
        let Self { family, frame, .. } = *self;
        if family.has_peers() {
            return true;
        }
        if !frame.is_unexcluded_whole() {
            return false;
        }
        match family {
            Family::Count | Family::Max => true,
            Family::Min => self.args.first() != Some(&SqlType::DOUBLE),
            Family::Sum | Family::Avg => self.args.first().is_some_and(|ty| ty.is_decimal()),
            Family::PercentileCont
            | Family::PercentileDisc
            | Family::MultiPercentileCont
            | Family::MultiPercentileDisc => true,
            _ => false,
        }
    }
}

/// What a call becomes: a [`Function`] over the rows of a window, a [`Step`] over a stream, or
/// a [`Total`] of the rows of a driver.
pub(super) trait Target {
    type Kernel: ?Sized;

    /// # Safety
    /// As for [`create`], here and below.
    unsafe fn aggregate<F: WindowFold>(
        &self,
        fold: F,
        frame: Frame,
        widths: &[usize],
        results: impl Results<F::Out> + 'static,
    ) -> KernelResult<Box<Self::Kernel>>;

    /// The same, which may have the sums apart from the number of rows.
    unsafe fn counted<F: Counted<Out: Value>>(
        &self,
        fold: F,
        frame: Frame,
        widths: &[usize],
    ) -> KernelResult<Box<Self::Kernel>> {
        // SAFETY: forwarded to the caller.
        unsafe { self.aggregate(fold, frame, widths, Plain) }
    }

    unsafe fn values(&self, pick: Pick, call: &Call) -> KernelResult<Box<Self::Kernel>>;

    unsafe fn places(&self, place: Place) -> KernelResult<Box<Self::Kernel>>;

    /// `aggregate` over whole partitions.
    unsafe fn whole(
        &self,
        aggregate: Box<dyn agg::Aggregate>,
        call: &Call,
    ) -> KernelResult<Box<Self::Kernel>>;

    unsafe fn moving(&self, alpha: Alpha, is_weighted: bool) -> KernelResult<Box<Self::Kernel>>;

    /// A function that no stream has.
    unsafe fn over_rows(
        &self,
        make: impl FnOnce(&OverRows) -> KernelResult<Box<dyn Function>>,
    ) -> KernelResult<Box<Self::Kernel>>;
}

pub(super) struct OverRows<'a, 'r> {
    arguments: &'a [Cells],
    results: Cells,
    rows: &'a Rows<'r>,
    tier: Tier,
    workers: usize,
    allocator: &'a QdbAllocator,
}

pub(super) struct OverStream<'a> {
    pub(super) is_partitioned: bool,
    pub(super) has_order: bool,
    pub(super) tier: Tier,
    pub(super) allocator: &'a QdbAllocator,
}

impl OverRows<'_, '_> {
    /// # Safety
    /// As for [`create`].
    unsafe fn over_frames<F: WindowFold, R: Results<F::Out>>(
        &self,
        fold: F,
        frame: Frame,
        widths: &[usize],
        results: R,
    ) -> KernelResult<Aggregate<F, R>> {
        let arguments = self.arguments(widths.iter().copied())?;
        let Self { rows, tier, .. } = *self;
        // SAFETY: forwarded to the caller.
        unsafe { Aggregate::new(fold, frame, arguments, self.results, results, rows, tier) }
    }

    fn cells(&self, index: usize) -> KernelResult<Cells> {
        let cells = self.arguments.get(index).copied();
        cells.ok_or_else(|| KernelError::invalid("a call without its arguments"))
    }

    /// The first arguments, whose values are as wide as `widths` says.
    fn arguments(&self, widths: impl Iterator<Item = usize>) -> KernelResult<AcVec<Argument>> {
        let mut arguments = AcVec::new_in(self.allocator.clone());
        for (index, width) in widths.enumerate() {
            arguments.push(Argument { cells: self.cells(index)?, width })?;
        }
        Ok(arguments)
    }
}

impl Target for OverRows<'_, '_> {
    type Kernel = dyn Function;

    unsafe fn aggregate<F: WindowFold>(
        &self,
        fold: F,
        frame: Frame,
        widths: &[usize],
        results: impl Results<F::Out> + 'static,
    ) -> KernelResult<Box<dyn Function>> {
        // SAFETY: forwarded to the caller, here and below.
        Ok(Box::new(unsafe {
            self.over_frames(fold, frame, widths, results)
        }?))
    }

    unsafe fn counted<F: Counted<Out: Value>>(
        &self,
        fold: F,
        frame: Frame,
        widths: &[usize],
    ) -> KernelResult<Box<dyn Function>> {
        // SAFETY: as above.
        let aggregate = unsafe { self.over_frames(fold, frame, widths, Plain) }?;
        Ok(Box::new(AggregateOfSums(aggregate)))
    }

    unsafe fn values(&self, pick: Pick, call: &Call) -> KernelResult<Box<dyn Function>> {
        let Self { results, rows, tier, allocator, .. } = *self;
        let values = self.cells(0)?;
        // SAFETY: as above.
        let mut values = unsafe {
            let missing = pick.missing(call.is_ignoring_nulls, call.is_partitioned);
            Values::new(
                pick,
                call.is_ignoring_nulls,
                missing,
                call.args[0],
                values,
                results,
                rows,
                tier,
                allocator,
            )
        }?;
        if call.args.len() > 1 {
            // SAFETY: as above.
            unsafe { values.set_default(self.cells(1)?) };
        }
        Ok(Box::new(values))
    }

    unsafe fn places(&self, place: Place) -> KernelResult<Box<dyn Function>> {
        // SAFETY: as above.
        Ok(Box::new(unsafe {
            Ranking::new(place, self.results, self.tier, self.allocator)
        }?))
    }

    unsafe fn whole(
        &self,
        aggregate: Box<dyn agg::Aggregate>,
        call: &Call,
    ) -> KernelResult<Box<dyn Function>> {
        let widths = call.args.iter().map(|ty| ty.vector_width().unwrap_or(0));
        let arguments = self.arguments(widths)?;
        let Self { results, rows, tier, workers, allocator, .. } = *self;
        // SAFETY: as above.
        Ok(Box::new(unsafe {
            WholePartition::new(
                aggregate,
                arguments,
                call.result,
                results,
                rows,
                tier,
                workers,
                allocator,
            )
        }?))
    }

    unsafe fn moving(&self, alpha: Alpha, is_weighted: bool) -> KernelResult<Box<dyn Function>> {
        if matches!(alpha, Alpha::Decaying(_)) && self.rows.times.is_none() {
            return Err(KernelError::invalid(
                "a decaying average without timestamps",
            ));
        }
        let Self { results, rows, allocator, .. } = *self;
        let volumes = if is_weighted {
            Some(self.cells(1)?)
        } else {
            None
        };
        let prices = self.cells(0)?;
        // SAFETY: as above.
        let average =
            unsafe { MovingAverage::new(prices, volumes, alpha, results, rows, allocator) }?;
        Ok(Box::new(average))
    }

    unsafe fn over_rows(
        &self,
        make: impl FnOnce(&OverRows) -> KernelResult<Box<dyn Function>>,
    ) -> KernelResult<Box<dyn Function>> {
        make(self)
    }
}

impl OverStream<'_> {
    /// Arguments of `widths` bytes, whose values come with the batches.
    fn arguments(&self, widths: &[usize]) -> KernelResult<AcVec<Argument>> {
        let mut arguments = AcVec::new_in(self.allocator.clone());
        for &width in widths {
            arguments.push(Argument { cells: Cells::NONE, width })?;
        }
        Ok(arguments)
    }

    /// Whether `frame` of `F` runs piece by piece in [`Single`]: bounded ROWS frames of 16 to
    /// `2 * PIECE` rows of a fold that vectorizes or undoes rows, without a PARTITION BY.
    fn is_single<F: WindowFold>(&self, frame: Frame, span: Span) -> bool {
        !self.is_partitioned
            && F::SLIDES_BY_PIECE
            && frame.mode == FrameMode::Rows
            && !span.is_open
            && (16..=2 * PIECE as u64).contains(&span.farthest)
    }

    /// Whether `frame` of `F` starts in piece-by-piece `Single` and switches adaptively to `Slid`
    /// based on observed RANGE frame length.
    fn is_adaptive_range<F: WindowFold>(&self, frame: Frame, span: Span) -> bool {
        !self.is_partitioned
            && F::SLIDES_BY_PIECE
            && frame.mode == FrameMode::LegacyTimeRange
            && !span.is_open
    }
}

impl Target for OverStream<'_> {
    type Kernel = dyn Step;

    unsafe fn aggregate<F: WindowFold>(
        &self,
        fold: F,
        frame: Frame,
        widths: &[usize],
        results: impl Results<F::Out> + 'static,
    ) -> KernelResult<Box<dyn Step>> {
        let allocator = self.allocator;
        if frame.is_running() {
            return Ok(Box::new(Running::new(
                fold, widths, results, self.tier, allocator,
            )?));
        }
        let span = Span::of(frame)?;
        if self.is_single::<F>(frame, span) {
            let arguments = self.arguments(widths)?;
            let scan = Sliding::of_stream(fold, frame, &arguments)?;
            let single = Single::new(frame, scan, &arguments, results, self.tier)?;
            return Ok(Box::new(single));
        }
        if self.is_adaptive_range::<F>(frame, span) {
            let arguments = self.arguments(widths)?;
            let scan = Sliding::of_stream(fold, frame, &arguments)?;
            let adaptive = AdaptiveRange::new(
                fold, frame, span, scan, &arguments, widths, results, self.tier, allocator,
            )?;
            return Ok(Box::new(adaptive));
        }
        Ok(match frame.mode == FrameMode::LegacyTimeRange {
            true => Box::new(Slid::<_, _, InTime>::new(
                fold, span, widths, results, allocator,
            )?),
            false if Near::<Together<F>, ()>::holds(span) => {
                Box::new(Near::new(Together(fold), span, widths, results, allocator)?)
            }
            false => Box::new(Slid::<_, _, InRows>::new(
                fold, span, widths, results, allocator,
            )?),
        })
    }

    unsafe fn counted<F: Counted<Out: Value>>(
        &self,
        fold: F,
        frame: Frame,
        widths: &[usize],
    ) -> KernelResult<Box<dyn Step>> {
        if !frame.is_running() {
            let span = Span::of(frame)?;
            if self.is_single::<F>(frame, span) {
                let arguments = self.arguments(widths)?;
                let scan = SlidingSums::of_stream(fold, frame, &arguments)?;
                let single = Single::new(frame, scan, &arguments, Plain, self.tier)?;
                return Ok(Box::new(single));
            }
            if self.is_adaptive_range::<F>(frame, span) {
                let arguments = self.arguments(widths)?;
                let scan = SlidingSums::of_stream(fold, frame, &arguments)?;
                let adaptive = AdaptiveRange::new(
                    fold,
                    frame,
                    span,
                    scan,
                    &arguments,
                    widths,
                    Plain,
                    self.tier,
                    self.allocator,
                )?;
                return Ok(Box::new(adaptive));
            }
            if frame.mode == FrameMode::Rows && Near::<Apart<F>, ()>::holds(span) {
                let near = Near::new(Apart(fold), span, widths, Plain, self.allocator)?;
                return Ok(Box::new(near));
            }
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.aggregate(fold, frame, widths, Plain) }
    }

    unsafe fn values(&self, pick: Pick, call: &Call) -> KernelResult<Box<dyn Step>> {
        let missing = pick.missing(call.is_ignoring_nulls, call.is_partitioned);
        let earlier = Earlier::new(
            pick,
            call.is_ignoring_nulls,
            missing,
            call.args.len() > 1,
            call.args[0],
            self.tier,
            self.allocator,
        )?;
        Ok(Box::new(earlier))
    }

    unsafe fn places(&self, place: Place) -> KernelResult<Box<dyn Step>> {
        let buffer = Buffer::new(self.allocator.clone());
        Ok(Box::new(Places::new(
            place,
            self.has_order,
            self.tier,
            buffer,
        )?))
    }

    unsafe fn whole(
        &self,
        _aggregate: Box<dyn agg::Aggregate>,
        _call: &Call,
    ) -> KernelResult<Box<dyn Step>> {
        Self::none()
    }

    unsafe fn moving(&self, alpha: Alpha, is_weighted: bool) -> KernelResult<Box<dyn Step>> {
        Ok(Box::new(MovingStep::new(
            alpha,
            is_weighted,
            Buffer::new(self.allocator.clone()),
        )))
    }

    unsafe fn over_rows(
        &self,
        _make: impl FnOnce(&OverRows) -> KernelResult<Box<dyn Function>>,
    ) -> KernelResult<Box<dyn Step>> {
        Self::none()
    }
}

impl OverStream<'_> {
    #[cold]
    fn none<T>() -> KernelResult<T> {
        Err(KernelError::invalid(
            "a stream of a function that needs later rows",
        ))
    }
}

/// The states of a driver.
struct OverStates<'a> {
    tier: Tier,
    allocator: &'a QdbAllocator,
}

impl OverStates<'_> {
    #[cold]
    fn none<T>() -> KernelResult<T> {
        Err(KernelError::invalid(
            "a total of a function that needs all rows",
        ))
    }
}

impl Target for OverStates<'_> {
    type Kernel = dyn Total;

    unsafe fn aggregate<F: WindowFold>(
        &self,
        fold: F,
        _frame: Frame,
        _widths: &[usize],
        results: impl Results<F::Out> + 'static,
    ) -> KernelResult<Box<dyn Total>> {
        Ok(Box::new(FoldTotal::new(fold, results, self.tier)))
    }

    unsafe fn values(&self, _pick: Pick, _call: &Call) -> KernelResult<Box<dyn Total>> {
        Self::none()
    }

    unsafe fn places(&self, _place: Place) -> KernelResult<Box<dyn Total>> {
        Self::none()
    }

    unsafe fn whole(
        &self,
        aggregate: Box<dyn agg::Aggregate>,
        call: &Call,
    ) -> KernelResult<Box<dyn Total>> {
        let total = GroupTotal::new(aggregate, call.result, self.allocator)?;
        Ok(Box::new(total))
    }

    unsafe fn moving(&self, _alpha: Alpha, _is_weighted: bool) -> KernelResult<Box<dyn Total>> {
        Self::none()
    }

    unsafe fn over_rows(
        &self,
        _make: impl FnOnce(&OverRows) -> KernelResult<Box<dyn Function>>,
    ) -> KernelResult<Box<dyn Total>> {
        Self::none()
    }
}

/// The function that `call` names, which reads `arguments` and writes `results`.
///
/// # Safety
/// The function runs over `rows` alone. Each of them has a readable value of its type in
/// the cells of each argument, a cell for its result, and a timestamp when the frame or
/// the average counts time.
#[cfg(test)]
pub unsafe fn create(
    call: Call,
    arguments: &[Cells],
    results: Cells,
    rows: &Rows,
    tier: Tier,
    allocator: &QdbAllocator,
) -> KernelResult<Box<dyn Function>> {
    let workers = if cfg!(test) { 4 } else { 1 };
    // SAFETY: forwarded to the caller.
    unsafe { create_for_workers(call, arguments, results, rows, tier, workers, allocator) }
}

/// As [`create`], with `workers` parallel workers available for spanning partitions.
///
/// # Safety
/// As for [`create`].
pub unsafe fn create_for_workers(
    call: Call,
    arguments: &[Cells],
    results: Cells,
    rows: &Rows,
    tier: Tier,
    workers: usize,
    allocator: &QdbAllocator,
) -> KernelResult<Box<dyn Function>> {
    let target = OverRows { arguments, results, rows, tier, workers, allocator };
    // SAFETY: forwarded to the caller.
    unsafe { Creation { call, target, tier, allocator }.create() }
}

/// The function that `call` names over a stream, for one that [`Call::is_stream`].
pub fn create_step(
    call: Call,
    has_order: bool,
    tier: Tier,
    allocator: &QdbAllocator,
) -> KernelResult<Box<dyn Step>> {
    if call.family == Family::TextLimit {
        return Ok(Box::new(TextLimit::new(&call, allocator)?));
    }
    let target = OverStream {
        is_partitioned: call.is_partitioned,
        has_order,
        tier,
        allocator,
    };
    // SAFETY: a step gets its rows when it runs.
    unsafe { Creation { call, target, tier, allocator }.create() }
}

/// The aggregate that `call` names, for one that [`Call::is_total`].
pub fn create_total(
    call: Call,
    tier: Tier,
    allocator: &QdbAllocator,
) -> KernelResult<Box<dyn Total>> {
    if !call.is_total(tier, allocator)? {
        return OverStates::none();
    }
    let target = OverStates { tier, allocator };
    // SAFETY: a total gets its states when it runs.
    unsafe { Creation { call, target, tier, allocator }.create() }
}

struct Creation<'a, T> {
    call: Call<'a>,
    target: T,
    tier: Tier,
    allocator: &'a QdbAllocator,
}

type Created<T> = KernelResult<Box<<T as Target>::Kernel>>;

impl<T: Target> Creation<'_, T> {
    /// # Safety
    /// As for [`create`], here and below.
    unsafe fn create(&self) -> Created<T> {
        let Call { family, frame, .. } = self.call;
        // a frame that only grows needs no sums that it can merge fast
        let slides = !frame.is_running() && !frame.is_whole();
        macro_rules! statistic {
            ($family:ident, $result:ident, $products:ident, $of_powers:expr, $arguments:expr) => {
                if slides {
                    self.counted(Powers::new($products, $of_powers), $arguments)
                } else {
                    self.aggregate(Statistic::new($family, $family::$result), $arguments)
                }
            };
        }
        // SAFETY: forwarded to the caller, in all calls.
        unsafe {
            match family {
                Family::Avg => match self.arg(0)?.tag() {
                    tag::DOUBLE => self.finite_sum(FiniteSum::<true>),
                    tag::DECIMAL8 => self.mean::<i8>(),
                    tag::DECIMAL16 => self.mean::<i16>(),
                    tag::DECIMAL32 => self.mean::<i32>(),
                    tag::DECIMAL64 => self.mean::<i64>(),
                    tag::DECIMAL128 => self.mean::<Decimal128>(),
                    tag::DECIMAL256 => self.mean::<Decimal256>(),
                    _ => Err(self.unsupported()),
                },
                Family::Sum => match self.arg(0)?.tag() {
                    tag::DOUBLE => self.finite_sum(FiniteSum::<false>),
                    tag::DECIMAL8 => self.sum::<i8>(),
                    tag::DECIMAL16 => self.sum::<i16>(),
                    tag::DECIMAL32 => self.sum::<i32>(),
                    tag::DECIMAL64 => self.sum::<i64>(),
                    tag::DECIMAL128 => self.sum::<Decimal128>(),
                    tag::DECIMAL256 => self.wide_sum(),
                    _ => Err(self.unsupported()),
                },
                Family::Ksum if self.call.frame.is_current_row() => self.value(Pick::Before(0)),
                Family::Ksum => self.aggregate(self.starting(SumCompensated(WindowKahan)), 1),
                Family::Count => self.count(),
                Family::Max => match self.arg(0)?.tag() {
                    tag::DOUBLE => self.aggregate(Max::<f64>::default(), 1),
                    tag::LONG | tag::DATE | tag::TIMESTAMP | tag::DECIMAL64 => {
                        self.extreme::<i64>(true)
                    }
                    tag::DECIMAL8 => self.extreme::<i8>(true),
                    tag::DECIMAL16 => self.extreme::<i16>(true),
                    tag::DECIMAL32 => self.extreme::<i32>(true),
                    tag::DECIMAL128 => self.extreme::<Decimal128>(true),
                    tag::DECIMAL256 => self.extreme::<Decimal256>(true),
                    _ => Err(self.unsupported()),
                },
                Family::Min => match self.arg(0)?.tag() {
                    tag::DOUBLE if frame.is_whole() && frame.exclusion == Exclusion::CurrentRow => {
                        self.least_of_others()
                    }
                    tag::DOUBLE
                        if frame.lo.is_unbounded_preceding()
                            && frame.exclusion == Exclusion::NoOthers =>
                    {
                        self.aggregate(Least::<false>, 1)
                    }
                    tag::DOUBLE => self.aggregate(Least::<true>, 1),
                    tag::LONG | tag::DATE | tag::TIMESTAMP | tag::DECIMAL64 => {
                        self.extreme::<i64>(false)
                    }
                    tag::DECIMAL8 => self.extreme::<i8>(false),
                    tag::DECIMAL16 => self.extreme::<i16>(false),
                    tag::DECIMAL32 => self.extreme::<i32>(false),
                    tag::DECIMAL128 => self.extreme::<Decimal128>(false),
                    tag::DECIMAL256 => self.extreme::<Decimal256>(false),
                    _ => Err(self.unsupported()),
                },
                Family::VarPop => statistic!(Variance, population, OfSquares, VarPop, 1),
                Family::VarSamp => statistic!(Variance, sample, OfSquares, VarSamp, 1),
                Family::StddevPop => {
                    statistic!(Variance, population_deviation, OfSquares, StddevPop, 1)
                }
                Family::StddevSamp => {
                    statistic!(Variance, sample_deviation, OfSquares, StddevSamp, 1)
                }
                Family::CovarPop => statistic!(Covariance, population, OfPairs, CovarPop, 2),
                Family::CovarSamp => statistic!(Covariance, sample, OfPairs, CovarSamp, 2),
                Family::Corr => statistic!(Bivariate, correlation, OfAll, Corr, 2),
                Family::FirstValue => self.value(Pick::Nth(0, frame)),
                Family::Group => self.group(),
                Family::LastValue => self.value(Pick::Last(frame)),
                Family::NthValue => match self.param(0)? {
                    0 => Err(KernelError::invalid("nth_value() counts from 1")),
                    number => self.value(Pick::Nth(number - 1, frame)),
                },
                Family::Lag => self.value(Pick::Before(self.param(0)?)),
                Family::Lead => self.value(Pick::After(self.param(0)?)),
                Family::RowNumber => self.place(Place::RowNumber),
                Family::Rank => self.place(Place::Rank),
                Family::DenseRank => self.place(Place::DenseRank),
                Family::PercentRank => self.place(Place::PercentRank),
                Family::CumeDist => self.place(Place::CumeDist),
                Family::Ntile => self.place(Place::Ntile(self.param(0)? as u64)),
                Family::Ema => self.moving(false),
                Family::Vwema => self.moving(true),
                Family::PercentileCont => match self.arg(0)?.tag() {
                    tag::DOUBLE => {
                        self.parallel_percentile::<f64, true>(self.call.params, Some(false))
                    }
                    _ => Err(self.unsupported()),
                },
                Family::MultiPercentileCont => match self.arg(0)?.tag() {
                    tag::DOUBLE => {
                        self.parallel_percentile::<f64, true>(self.call.params, Some(true))
                    }
                    _ => Err(self.unsupported()),
                },
                Family::PercentileDisc => match self.arg(0)?.tag() {
                    tag::LONG => {
                        self.parallel_percentile::<i64, false>(self.call.params, Some(false))
                    }
                    tag::DOUBLE => {
                        self.parallel_percentile::<f64, false>(self.call.params, Some(false))
                    }
                    _ => Err(self.unsupported()),
                },
                Family::MultiPercentileDisc => match self.arg(0)?.tag() {
                    tag::DOUBLE => {
                        self.parallel_percentile::<f64, false>(self.call.params, Some(true))
                    }
                    _ => Err(self.unsupported()),
                },
                Family::Cadence => match (self.param(0)?, self.param(2)?) {
                    (0, _) => Err(KernelError::invalid("a stride of 0")),
                    (stride, offset) => self.ordinals(Rule::Cadence { stride, offset }),
                },
                Family::Uniform => self.ordinals(Rule::Uniform { target: self.target()? }),
                Family::M4 => match self.arg(1)?.tag() {
                    tag::LONG => self.buckets::<i64, true>(),
                    tag::DOUBLE => self.buckets::<f64, true>(),
                    _ => Err(self.unsupported()),
                },
                Family::MinMax => match self.arg(1)?.tag() {
                    tag::LONG => self.buckets::<i64, false>(),
                    tag::DOUBLE => self.buckets::<f64, false>(),
                    _ => Err(self.unsupported()),
                },
                Family::Lttb => match self.arg(1)?.tag() {
                    tag::LONG => self.lttb::<i64>(),
                    tag::DOUBLE => self.lttb::<f64>(),
                    _ => Err(self.unsupported()),
                },
                Family::Sdt if self.arg(1)?.tag() == tag::DOUBLE => {
                    self.returns::<u8>()?;
                    let deviation = self.call.params.first().copied().unwrap_or_default();
                    let deviation = f64::from_bits(deviation as u64);
                    if !deviation.is_finite() || deviation < 0.0 {
                        return Err(KernelError::invalid(
                            "sdt deviation must be finite and non-negative",
                        ));
                    }
                    let is_ignoring_nulls = self.call.is_ignoring_nulls;
                    self.target.over_rows(|rows| {
                        let series = self.series(rows)?;
                        Ok(Box::new(Sdt::new(
                            series,
                            deviation,
                            is_ignoring_nulls,
                            rows.results,
                            rows.allocator,
                        )))
                    })
                }
                // a stream alone has the limit
                Family::Sdt | Family::TextLimit => Err(self.unsupported()),
            }
        }
    }

    fn arg(&self, index: usize) -> KernelResult<SqlType> {
        let arg = self.call.args.get(index).copied();
        arg.ok_or_else(|| self.unsupported())
    }

    fn param(&self, index: usize) -> KernelResult<usize> {
        let param = self.call.params.get(index).copied();
        let param = param.and_then(|param| usize::try_from(param).ok());
        param.ok_or_else(|| {
            KernelError::invalid(format!("no such parameter of {:?}", self.call.family))
        })
    }

    #[cold]
    fn unsupported(&self) -> KernelError {
        let types: Vec<String> = self.call.args.iter().map(|ty| ty.to_string()).collect();
        let family = self.call.family;
        KernelError::invalid(format!(
            "no window kernel of {family:?} takes ({})",
            types.join(", ")
        ))
    }

    /// Checks that a result has the width of `T`.
    fn returns<V>(&self) -> KernelResult<()> {
        if self.call.result.vector_width() != Some(size_of::<V>()) {
            let Call { family, result, .. } = self.call;
            return Err(KernelError::invalid(format!(
                "{family:?} does not return a {result}"
            )));
        }
        Ok(())
    }

    /// The aggregate of the first `count` arguments.
    unsafe fn aggregate<F: WindowFold<Out: Value>>(&self, fold: F, count: usize) -> Created<T> {
        self.returns::<F::Out>()?;
        // SAFETY: forwarded to the caller.
        unsafe { self.aggregate_into(fold, count, Plain) }
    }

    unsafe fn aggregate_into<F: WindowFold>(
        &self,
        fold: F,
        count: usize,
        results: impl Results<F::Out> + 'static,
    ) -> Created<T> {
        let widths = self.widths(count)?;
        // SAFETY: forwarded to the caller.
        unsafe {
            self.target
                .aggregate(fold, self.call.frame, &widths, results)
        }
    }

    /// The aggregate `fold` of the first `count` arguments.
    unsafe fn counted<F: Counted<Out: Value>>(&self, fold: F, count: usize) -> Created<T> {
        self.returns::<F::Out>()?;
        let widths = self.widths(count)?;
        // SAFETY: forwarded to the caller.
        unsafe { self.target.counted(fold, self.call.frame, &widths) }
    }

    /// The widths of the values of the first `count` arguments.
    fn widths(&self, count: usize) -> KernelResult<AcVec<usize>> {
        let mut widths = AcVec::new_in(self.allocator.clone());
        for index in 0..count {
            let width = self.arg(index)?.vector_width();
            widths.push(width.ok_or_else(|| self.unsupported())?)?;
        }
        Ok(widths)
    }

    /// A sum of the first argument, or its mean. That of the current row alone is its value, an
    /// infinity too.
    unsafe fn finite_sum<const IS_MEAN: bool>(&self, sum: FiniteSum<IS_MEAN>) -> Created<T> {
        // SAFETY: forwarded to the caller.
        unsafe {
            if self.call.frame.is_current_row() {
                self.value(Pick::Before(0))
            } else {
                self.counted(self.starting(sum), 1)
            }
        }
    }

    /// A sum starts at 0.0, and so loses the sign of -0.0, but for these frames, which start with
    /// their first value: a whole partition, and one that slides up to the current row, until the
    /// first row of its partition leaves. Both only with a PARTITION BY.
    fn starting<F>(&self, sum: F) -> StartingAt<F> {
        let Call { frame, is_partitioned, .. } = self.call;
        let is_sliding = !frame.lo.is_unbounded_preceding()
            && frame.hi.is_current_row()
            && frame.exclusion == Exclusion::NoOthers;
        let is_first = is_partitioned && (frame.is_whole() || is_sliding);
        let start = if is_first { -0.0 } else { 0.0 };
        StartingAt { start, later: 0.0, sum }
    }

    unsafe fn extreme<V: Extremal<Out: Value>>(&self, is_max: bool) -> Created<T>
    where
        Min<V>: WindowFold<Out = V::Out>,
        Max<V>: WindowFold<Out = V::Out>,
    {
        // SAFETY: forwarded to the caller.
        unsafe {
            match is_max {
                true => self.aggregate(Max::<V>::default(), 1),
                false => self.aggregate(Min::<V>::default(), 1),
            }
        }
    }

    unsafe fn least_of_others(&self) -> Created<T> {
        self.returns::<f64>()?;
        // SAFETY: forwarded to the caller.
        unsafe {
            self.target.over_rows(|rows| {
                let least = LeastOfOthers::new(rows.cells(0)?, rows.results, rows.allocator);
                Ok(Box::new(least))
            })
        }
    }

    unsafe fn count(&self) -> Created<T> {
        let Some(ty) = self.call.args.first() else {
            // SAFETY: forwarded to the caller, here and below.
            return unsafe { self.aggregate(CountRows, 0) };
        };
        macro_rules! count {
            ($ty:ty) => {
                // SAFETY: as above.
                unsafe { self.aggregate(Count::<$ty>::default(), 1) }
            };
        }
        match ty.tag() {
            // no value of these is NULL
            // SAFETY: as above.
            tag::BOOLEAN | tag::BYTE | tag::SHORT => unsafe { self.aggregate(CountRows, 0) },
            tag::CHAR => count!(Char),
            tag::INT | tag::SYMBOL | tag::DECIMAL32 => count!(i32),
            tag::LONG | tag::DATE | tag::TIMESTAMP | tag::DECIMAL64 => count!(i64),
            tag::FLOAT => count!(f32),
            tag::DOUBLE => count!(f64),
            tag::GEOBYTE => count!(GeoByte),
            tag::GEOSHORT => count!(GeoShort),
            tag::GEOINT => count!(GeoInt),
            tag::GEOLONG => count!(GeoLong),
            tag::IPV4 => count!(Ipv4),
            tag::UUID => count!(Uuid),
            tag::LONG256 => count!(Long256),
            tag::DECIMAL8 => count!(i8),
            tag::DECIMAL16 => count!(i16),
            tag::DECIMAL128 => count!(Decimal128),
            tag::DECIMAL256 => count!(Decimal256),
            _ if ty.is_variable() => count!(View),
            _ => Err(self.unsupported()),
        }
    }

    /// The `sum` of decimals of up to 128 bits.
    unsafe fn sum<D>(&self) -> Created<T>
    where
        D: Decimal<Total: StoredTotal<Out: Value>> + DecimalUndo,
    {
        // SAFETY: forwarded to the caller.
        unsafe { self.aggregate(DecimalSum::<D, Sum>::default(), 1) }
    }

    /// The `sum` of 256-bit decimals, which may have too many digits.
    unsafe fn wide_sum(&self) -> Created<T> {
        let Self { call: Call { result, position, .. }, allocator, .. } = *self;
        let results = Finished::sum::<Decimal256>(result, position, allocator)?;
        // SAFETY: forwarded to the caller.
        unsafe { self.aggregate_into(DecimalSum::<Decimal256, Mean>::default(), 1, results) }
    }

    unsafe fn mean<D>(&self) -> Created<T>
    where
        D: Decimal + DecimalUndo,
        DecimalMean<D::Total>: Value,
    {
        let Self {
            call: Call { frame, result, position, .. },
            allocator,
            ..
        } = *self;
        let ty = self.arg(0)?;
        let is_sliding =
            !frame.lo.is_unbounded_preceding() || frame.exclusion != Exclusion::NoOthers;
        let results = Finished::mean::<D>(ty, result, is_sliding, position, allocator)?;
        // SAFETY: forwarded to the caller.
        unsafe { self.aggregate_into(DecimalSum::<D, Mean>::default(), 1, results) }
    }

    unsafe fn value(&self, pick: Pick) -> Created<T> {
        let pick = match pick {
            // NULL or not
            Pick::Nth(0, frame) | Pick::Last(frame) if frame.is_current_row() => Pick::Before(0),
            pick => pick,
        };
        let ty = self.arg(0)?;
        if ty.vector_width() != self.call.result.vector_width() {
            return Err(self.unsupported());
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.target.values(pick, &self.call) }
    }

    unsafe fn place(&self, place: Place) -> Created<T> {
        self.returns::<u64>()?;
        // SAFETY: forwarded to the caller.
        unsafe { self.target.places(place) }
    }

    unsafe fn moving(&self, is_weighted: bool) -> Created<T> {
        self.returns::<f64>()?;
        if self.arg(0)?.tag() != tag::DOUBLE {
            return Err(self.unsupported());
        }
        if is_weighted && self.arg(1)?.tag() != tag::DOUBLE {
            return Err(self.unsupported());
        }
        let alpha = match self.param(1)? {
            0 => {
                let bits = self.call.params.first().copied().unwrap_or_default();
                let fixed = f64::from_bits(bits as u64);
                if !fixed.is_finite() {
                    return Err(KernelError::invalid("moving average alpha must be finite"));
                }
                Alpha::Fixed(fixed)
            }
            tau => Alpha::Decaying(tau as f64),
        };
        // SAFETY: forwarded to the caller.
        unsafe { self.target.moving(alpha, is_weighted) }
    }

    unsafe fn group(&self) -> Created<T> {
        let func = self
            .call
            .params
            .first()
            .and_then(|&code| i32::try_from(code).ok())
            .and_then(groups::Function::of_code);
        if self.call.frame.is_unexcluded_whole() {
            match func {
                Some(groups::Function::PercentileCont)
                    if self.arg(0).is_ok_and(|ty| ty.tag() == tag::DOUBLE) =>
                {
                    // SAFETY: forwarded to the caller.
                    return unsafe {
                        self.parallel_percentile::<f64, true>(&self.call.params[1..], None)
                    };
                }
                Some(groups::Function::PercentileDisc)
                    if self.arg(0).is_ok_and(|ty| ty.tag() == tag::DOUBLE) =>
                {
                    // SAFETY: forwarded to the caller.
                    return unsafe {
                        self.parallel_percentile::<f64, false>(&self.call.params[1..], None)
                    };
                }
                Some(groups::Function::PercentileDisc)
                    if self.arg(0).is_ok_and(|ty| ty.tag() == tag::LONG) =>
                {
                    let percentiles =
                        Percentiles::new(&self.call.params[1..], self.call.result, self.allocator)?;
                    if percentiles.list.is_none() {
                        // SAFETY: forwarded to the caller.
                        return unsafe { self.parallel_percentile_with::<i64, false>(percentiles) };
                    }
                }
                _ => {}
            }
        }
        let aggregate = self.call.group(self.tier, self.allocator)?;
        // SAFETY: forwarded to the caller.
        unsafe { self.target.whole(aggregate, &self.call) }
    }

    unsafe fn parallel_percentile<K: RadixKey, const IS_CONTINUOUS: bool>(
        &self,
        params: &[i64],
        expect_list: Option<bool>,
    ) -> Created<T> {
        if !self.call.frame.is_unexcluded_whole() {
            return Err(KernelError::invalid(
                "percentile window functions only support whole partition frames",
            ));
        }
        let percentiles = Percentiles::new(params, self.call.result, self.allocator)?;
        if let Some(expected) = expect_list {
            if percentiles.list.is_some() != expected {
                return Err(self.unsupported());
            }
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.parallel_percentile_with::<K, IS_CONTINUOUS>(percentiles) }
    }

    unsafe fn parallel_percentile_with<K: RadixKey, const IS_CONTINUOUS: bool>(
        &self,
        percentiles: Percentiles,
    ) -> Created<T> {
        if self.arg(0)?.tag() != K::EXPECTED_TAG {
            return Err(self.unsupported());
        }
        if percentiles.list.is_some() {
            if self.call.result.tag() != tag::ARRAY
                || self.call.result.array_element() != tag::DOUBLE
                || self.call.result.array_dims() != 1
                || self.call.result.vector_width() != Some(size_of::<View>())
            {
                return Err(self.unsupported());
            }
        } else if self.call.result.tag() != K::EXPECTED_TAG {
            return Err(self.unsupported());
        }
        // SAFETY: forwarded to the caller.
        unsafe {
            self.target.over_rows(|over| {
                let values = over.cells(0)?;
                let func = ParallelPercentile::<K, IS_CONTINUOUS>::new(
                    percentiles,
                    values,
                    over.results,
                    over.rows,
                    over.workers,
                    over.allocator,
                )?;
                Ok(Box::new(func))
            })
        }
    }

    fn series(&self, rows: &OverRows) -> KernelResult<Series> {
        if self.arg(0)?.tag() != tag::TIMESTAMP {
            return Err(self.unsupported());
        }
        Ok(Series { times: rows.cells(0)?, values: rows.cells(1)? })
    }

    /// The points that stay.
    fn target(&self) -> KernelResult<usize> {
        match self.param(0)? {
            0 | 1 => Err(KernelError::invalid("less than two points to stay")),
            target => Ok(target),
        }
    }

    fn limit(&self) -> KernelResult<Limit> {
        Ok(Limit { rows: self.param(1)?, position: self.call.position })
    }

    unsafe fn ordinals(&self, rule: Rule) -> Created<T> {
        self.returns::<u8>()?;
        let limit = self.limit()?;
        // SAFETY: forwarded to the caller.
        unsafe {
            self.target
                .over_rows(|rows| Ok(Box::new(Ordinals::new(rule, limit, rows.results))))
        }
    }

    unsafe fn buckets<V: Measure, const IS_M4: bool>(&self) -> Created<T> {
        self.returns::<u8>()?;
        let (target, limit) = (self.target()?, self.limit()?);
        // SAFETY: forwarded to the caller.
        unsafe {
            self.target.over_rows(|over| {
                let OverRows { results, rows, tier, allocator, .. } = *over;
                let series = self.series(over)?;
                let buckets = Buckets::<V, IS_M4>::new(
                    series, target, limit, results, rows, tier, allocator,
                )?;
                Ok(Box::new(buckets))
            })
        }
    }

    unsafe fn lttb<V: Measure>(&self) -> Created<T> {
        self.returns::<u8>()?;
        let (target, limit) = (self.target()?, self.limit()?);
        // the gap takes all 64 bits
        let gap = self.call.params.get(2).copied().unwrap_or_default() as u64;
        // SAFETY: forwarded to the caller.
        unsafe {
            self.target.over_rows(|over| {
                let OverRows { results, rows, tier, allocator, .. } = *over;
                let series = self.series(over)?;
                Ok(Box::new(Lttb::<V>::new(
                    series, target, gap, limit, results, rows, tier, allocator,
                )?))
            })
        }
    }
}
