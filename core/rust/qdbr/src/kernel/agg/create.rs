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

//! The aggregate of a call: which kernel computes a function over the types of its
//! arguments.

use crate::allocator::QdbAllocator;
use crate::kernel::agg::arrays::{self, Elementwise, Mean, Position, Sum};
use crate::kernel::agg::bits::{And, BitOp, Bools, NullableBits, Or, PlainAnd, PlainBits, Xor};
use crate::kernel::agg::count::{ConstantGeomean, Count, CountRows};
use crate::kernel::agg::decimal::{
    with_decimal, CheckedSum, DecimalKernel, Quotient, Results, Stored, SumAndCount, SumDecimal,
};
use crate::kernel::agg::distinct::{
    Distinct, DistinctBool, DistinctByte, DistinctText, JoinDistinct,
};
use crate::kernel::agg::extreme::{Max, Min};
use crate::kernel::agg::fold::{Fold, FoldKernel, ResultsOf};
use crate::kernel::agg::haversine::Haversine;
use crate::kernel::agg::histogram::ApproxPercentile;
use crate::kernel::agg::hll::ApproxCountDistinct;
use crate::kernel::agg::lists::Lists;
use crate::kernel::agg::mode::{self, ModeBool};
use crate::kernel::agg::ordered::IsOrdered;
use crate::kernel::agg::percentile::{Percentile, Percentiles};
use crate::kernel::agg::place::{ByKey, ByToken, Choice, NotNull, Place};
use crate::kernel::agg::sequence::{ArrayAgg, ArrayAggArrays, StringAgg, Twap};
use crate::kernel::agg::sparkline::Sparkline;
use crate::kernel::agg::statistics::{
    Bivariate, Covariance, Kurtosis, Skewness, Statistic, Variance, Vwap, WeightedAverage,
    WeightedDeviation,
};
use crate::kernel::agg::sum::{
    AvgDouble, AvgNarrow, AvgWhole, Counted, Geomean, Kahan, Mean as MeanOfSum, MeanLong, Neumaier,
    SumCompensated, SumCounted, SumFloat, SumLong256, SumNarrow,
};
use crate::kernel::agg::text::{ByChoice, Extreme, HasValue, Pick, Texts};
use crate::kernel::agg::types::{
    Bool, Byte, Char, Decimal128, Decimal256, GeoByte, GeoInt, GeoLong, GeoShort, Ipv4, Layout,
    Long256, Short, Source, Uuid,
};
use crate::kernel::agg::{Aggregate, Finish};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::view::{Utf16, Utf8};
use crate::kernel::simd::Tier;

macro_rules! functions {
    ($($function:ident $name:literal,)+) => {
        /// The aggregate functions of SQL.
        #[derive(Copy, Clone, Debug, PartialEq, Eq)]
        #[repr(i32)]
        pub enum Function {
            $($function,)+
        }

        impl Function {
            /// Each function with its name.
            pub const ALL: &[(Self, &str)] = &[$((Self::$function, $name),)+];
        }
    };
}

functions! {
    ApproxCountDistinct "APPROX_COUNT_DISTINCT",
    ApproxMedian "APPROX_MEDIAN",
    ApproxPercentile "APPROX_PERCENTILE",
    ArgMax "ARG_MAX",
    ArgMin "ARG_MIN",
    ArrayAgg "ARRAY_AGG",
    ArrayElemAvg "ARRAY_ELEM_AVG",
    ArrayElemMax "ARRAY_ELEM_MAX",
    ArrayElemMin "ARRAY_ELEM_MIN",
    ArrayElemSum "ARRAY_ELEM_SUM",
    Avg "AVG",
    AvgRescale "AVG_RESCALE",
    BitAnd "BIT_AND",
    BitOr "BIT_OR",
    BitXor "BIT_XOR",
    BoolAnd "BOOL_AND",
    BoolOr "BOOL_OR",
    Corr "CORR",
    Count "COUNT",
    CountDistinct "COUNT_DISTINCT",
    CountStar "COUNT_STAR",
    CovarPop "COVAR_POP",
    CovarSamp "COVAR_SAMP",
    First "FIRST",
    FirstNotNull "FIRST_NOT_NULL",
    Geomean "GEOMEAN",
    HaversineDistDeg "HAVERSINE_DIST_DEG",
    IsOrdered "IS_ORDERED",
    Ksum "KSUM",
    KurtosisPop "KURTOSIS_POP",
    KurtosisSamp "KURTOSIS_SAMP",
    Last "LAST",
    LastNotNull "LAST_NOT_NULL",
    Max "MAX",
    Min "MIN",
    Mode "MODE",
    Nsum "NSUM",
    PercentileCont "PERCENTILE_CONT",
    PercentileDisc "PERCENTILE_DISC",
    RegrIntercept "REGR_INTERCEPT",
    RegrR2 "REGR_R2",
    RegrSlope "REGR_SLOPE",
    SkewnessPop "SKEWNESS_POP",
    SkewnessSamp "SKEWNESS_SAMP",
    Sparkline "SPARKLINE",
    StddevPop "STDDEV_POP",
    StddevSamp "STDDEV_SAMP",
    StringAgg "STRING_AGG",
    StringDistinctAgg "STRING_DISTINCT_AGG",
    Sum "SUM",
    SumCounted "SUM_COUNTED",
    Twap "TWAP",
    VarPop "VAR_POP",
    VarSamp "VAR_SAMP",
    Vwap "VWAP",
    WeightedAvg "WEIGHTED_AVG",
    WeightedStddevFreq "WEIGHTED_STDDEV_FREQ",
    WeightedStddevRel "WEIGHTED_STDDEV_REL",
}

impl Function {
    pub fn of_name(name: &str) -> Option<Self> {
        Self::ALL
            .iter()
            .find(|(_, known)| *known == name)
            .map(|&(function, _)| function)
    }

    pub fn of_code(code: i32) -> Option<Self> {
        let index = usize::try_from(code).ok()?;
        Self::ALL.get(index).map(|&(function, _)| function)
    }
}

/// A call of an aggregate function: the function, the types of the arguments its
/// kernel reads per row, the type of its result, and the constants that shape the
/// kernel, whose meaning each function gives in [`aggregate`].
#[derive(Copy, Clone)]
pub struct Call<'a> {
    pub function: Function,
    pub args: &'a [SqlType],
    pub result: SqlType,
    pub params: &'a [i64],
    /// Where the kernel keeps the parameters it needs.
    pub allocator: &'a QdbAllocator,
}

impl Call<'_> {
    fn arg(&self, index: usize) -> SqlType {
        self.args.get(index).copied().unwrap_or(SqlType::UNDEFINED)
    }

    /// The function whose states this call reads, which other calls for the same values and rows may
    /// read as well, and the parameter that shapes them. `None` when no other call does.
    /// `is_called` tells which functions there are calls of for these values and rows, this one
    /// among them.
    ///
    /// Rows then change one state for all of these calls, and each finishes it its own way.
    pub fn shared_states(&self, is_called: impl Fn(Function) -> bool) -> Option<(Function, i64)> {
        let function = match self.function {
            // the digits that a value keeps
            Function::ApproxMedian | Function::ApproxPercentile => {
                return Some((Function::ApproxPercentile, self.param(0)))
            }
            Function::Avg | Function::AvgRescale => Function::Avg,
            Function::Corr | Function::RegrIntercept | Function::RegrR2 | Function::RegrSlope => {
                Function::Corr
            }
            Function::Count | Function::Sum => {
                let ty = self.arg(0);
                let is_count = self.function == Function::Count;
                let has_mean = is_called(Function::Avg) || is_called(Function::AvgRescale);
                let has_both = is_called(Function::Count) && is_called(Function::Sum);
                match ty.tag() {
                    // `count` leaves out infinite values, which the others add up
                    tag::DOUBLE if has_mean && !is_count => Function::Avg,
                    // `avg` adds up doubles, whose sum is not that of the integers
                    tag::INT | tag::LONG if has_mean && is_count => Function::Avg,
                    tag::INT | tag::LONG if has_both && !has_mean => Function::SumCounted,
                    tag::BOOLEAN | tag::SHORT if has_mean || has_both => Function::Avg,
                    _ if ty.is_decimal() && (has_mean || has_both) => Function::Avg,
                    _ => return None,
                }
            }
            Function::CovarPop | Function::CovarSamp => Function::CovarPop,
            Function::KurtosisPop | Function::KurtosisSamp => Function::KurtosisPop,
            // the values of a group, in any order
            Function::PercentileCont | Function::PercentileDisc => Function::PercentileDisc,
            Function::SkewnessPop | Function::SkewnessSamp => Function::SkewnessPop,
            Function::StddevPop | Function::StddevSamp | Function::VarPop | Function::VarSamp => {
                Function::VarPop
            }
            _ => return None,
        };
        Some((function, 0))
    }

    /// Whether the kernel reads the order token of each row, after its arguments.
    pub fn reads_tokens(&self) -> bool {
        matches!(
            self.function,
            Function::ArgMax
                | Function::ArgMin
                | Function::ArrayAgg
                | Function::ArrayElemAvg
                | Function::ArrayElemMax
                | Function::ArrayElemMin
                | Function::ArrayElemSum
                | Function::First
                | Function::FirstNotNull
                | Function::Last
                | Function::LastNotNull
                | Function::Sparkline
                | Function::StringAgg
                | Function::StringDistinctAgg
                | Function::Twap
        ) || self.function == Function::Mode && self.arg(0).tag() != tag::BOOLEAN
    }

    /// For a function that keeps the value of the row nearest to one end of the input, whether
    /// that is the last one. The tokens of the rows and their values alone decide.
    pub fn end(&self) -> Option<bool> {
        match self.function {
            Function::First | Function::FirstNotNull => Some(false),
            Function::Last | Function::LastNotNull => Some(true),
            _ => None,
        }
    }

    /// Whether the rows of a state that merges into another one must come after those of the
    /// other one: these functions read no tokens that would tell the order.
    pub fn merges_in_order(&self) -> bool {
        matches!(
            self.function,
            Function::HaversineDistDeg | Function::IsOrdered
        )
    }

    /// The parameter at `index`, or 0 when there is none.
    fn param(&self, index: usize) -> i64 {
        self.params.get(index).copied().unwrap_or_default()
    }

    /// The percentiles that the parameters from `index` on describe.
    fn percentiles(&self, index: usize) -> KernelResult<Percentiles> {
        let params = self.params.get(index..).unwrap_or_default();
        Percentiles::new(params, self.result, self.allocator)
    }

    fn unsupported(&self) -> KernelError {
        let types: Vec<String> = self.args.iter().map(|ty| ty.to_string()).collect();
        KernelError::invalid(format!(
            "no kernel of {:?} takes ({}) for {}",
            self.function,
            types.join(", "),
            self.result
        ))
    }
}

/// Runs `$body` with `$T` as the type that holds the values of `$ty`, one of the listed
/// types of SQL.
macro_rules! with_type {
    (
        $ty:expr, $T:ident => $body:expr, $otherwise:expr;
        $($($tag:ident)|+ => $type:ty,)+
    ) => {
        match $ty.tag() {
            $($(tag::$tag)|+ => {
                type $T = $type;
                $body
            })+
            _ => $otherwise,
        }
    };
}

/// [`with_type`] of any type of a fixed size.
macro_rules! with_fixed {
    ($ty:expr, $T:ident => $body:expr, $otherwise:expr) => {
        with_type! {
            $ty, $T => $body, $otherwise;
            BOOLEAN => Bool,
            BYTE => Byte,
            SHORT => Short,
            CHAR => Char,
            INT | SYMBOL | DECIMAL32 => i32,
            LONG | DATE | TIMESTAMP | DECIMAL64 => i64,
            FLOAT => f32,
            DOUBLE => f64,
            GEOBYTE => GeoByte,
            GEOSHORT => GeoShort,
            GEOINT => GeoInt,
            GEOLONG => GeoLong,
            IPV4 => Ipv4,
            UUID => Uuid,
            LONG256 => Long256,
            DECIMAL8 => i8,
            DECIMAL16 => i16,
            DECIMAL128 => Decimal128,
            DECIMAL256 => Decimal256,
        }
    };
}

/// [`with_type`] of a type of a fixed size that `min` and `max` compare, decimals aside.
macro_rules! with_ordered {
    ($ty:expr, $T:ident => $body:expr, $otherwise:expr) => {
        with_type! {
            $ty, $T => $body, $otherwise;
            BOOLEAN => Bool,
            SHORT => Short,
            CHAR => Char,
            INT => i32,
            LONG | DATE | TIMESTAMP => i64,
            FLOAT => f32,
            DOUBLE => f64,
            IPV4 => Ipv4,
        }
    };
}

/// The aggregate that computes `call` with the SIMD instructions of `tier`, over texts and
/// arrays in the layout `L`.
pub fn aggregate<L: Layout + Send + Sync + 'static>(
    call: &Call,
    tier: Tier,
) -> KernelResult<Box<dyn Aggregate>> {
    let unsupported = || Err(call.unsupported());
    let ty = call.arg(0);
    match call.function {
        // the digits of the registers' number, binary
        Function::ApproxCountDistinct => match ty.tag() {
            // the set of the values is exact and takes no more memory than a sketch
            tag::BYTE => Ok(Box::new(DistinctByte::new(tier))),
            tag::INT | tag::SYMBOL => Ok(Box::new(ApproxCountDistinct::<i32>::new(
                call.param(0),
                tier,
            )?)),
            tag::IPV4 => Ok(Box::new(ApproxCountDistinct::<Ipv4>::new(
                call.param(0),
                tier,
            )?)),
            tag::LONG => Ok(Box::new(ApproxCountDistinct::<i64>::new(
                call.param(0),
                tier,
            )?)),
            _ => unsupported(),
        },
        // the digits a value keeps, and the percentiles
        Function::ApproxMedian | Function::ApproxPercentile => {
            let (precision, percentiles) = (call.param(0), call.percentiles(1)?);
            match ty.tag() {
                tag::DOUBLE => Ok(Box::new(ApproxPercentile::<f64>::new(
                    precision,
                    percentiles,
                    tier,
                )?)),
                tag::LONG => Ok(Box::new(ApproxPercentile::<i64>::new(
                    precision,
                    percentiles,
                    tier,
                )?)),
                _ => unsupported(),
            }
        }
        Function::ArgMax => by_key::<L, true>(call, tier),
        Function::ArgMin => by_key::<L, false>(call, tier),
        // the elements that an array may have
        Function::ArrayAgg => {
            let max = call.param(0) as usize;
            match ty.tag() {
                tag::DOUBLE => Ok(Box::new(Lists(ArrayAgg::new(call.result, max)))),
                tag::ARRAY => Ok(Box::new(ArrayAggArrays::<L::Array>::new(
                    ty,
                    call.result,
                    max,
                ))),
                _ => unsupported(),
            }
        }
        Function::ArrayElemAvg => by_position::<Mean, 3, L::Array>(call, tier),
        Function::ArrayElemMax => by_position::<arrays::Extreme<true>, 1, L::Array>(call, tier),
        Function::ArrayElemMin => by_position::<arrays::Extreme<false>, 1, L::Array>(call, tier),
        Function::ArrayElemSum => by_position::<Sum, 2, L::Array>(call, tier),
        Function::Avg => match ty.tag() {
            tag::BOOLEAN => fold(AvgNarrow::<Bool>::default(), tier),
            tag::SHORT => fold(AvgNarrow::<Short>::default(), tier),
            tag::INT => fold(AvgWhole::<i32>::default(), tier),
            tag::LONG => fold(AvgWhole::<i64>::default(), tier),
            tag::DOUBLE => fold(AvgDouble, tier),
            _ => decimal_average(call, tier),
        },
        Function::AvgRescale => decimal_average(call, tier),
        Function::BitAnd => bits::<And, PlainAnd<Byte>, PlainAnd<Short>>(call, tier),
        Function::BitOr => bits::<Or, PlainBits<Byte, Or>, PlainBits<Short, Or>>(call, tier),
        Function::BitXor => bits::<Xor, PlainBits<Byte, Xor>, PlainBits<Short, Xor>>(call, tier),
        Function::BoolAnd => fold(Bools::<false>, tier),
        Function::BoolOr => fold(Bools::<true>, tier),
        Function::Corr => fold(Statistic::new(Bivariate, Bivariate::correlation), tier),
        Function::Count => match ty.tag() {
            tag::STRING => fold(Count::<L::Str>::default(), tier),
            tag::VARCHAR => fold(Count::<L::Varchar>::default(), tier),
            _ => with_fixed!(ty, T => fold(Count::<T>::default(), tier), unsupported()),
        },
        Function::CountDistinct => match ty.tag() {
            tag::BOOLEAN => fold(DistinctBool, tier),
            tag::BYTE => Ok(Box::new(DistinctByte::new(tier))),
            tag::SHORT => Ok(Box::new(Distinct::<Short>::new(tier))),
            tag::INT => Ok(Box::new(Distinct::<i32, false>::new(tier))),
            tag::SYMBOL => Ok(Box::new(Distinct::<i32, true>::new(tier))),
            tag::IPV4 => Ok(Box::new(Distinct::<Ipv4>::new(tier))),
            tag::LONG | tag::DATE | tag::TIMESTAMP => Ok(Box::new(Distinct::<i64>::new(tier))),
            tag::UUID => Ok(Box::new(Distinct::<Uuid>::new(tier))),
            tag::LONG256 => Ok(Box::new(Distinct::<Long256>::new(tier))),
            tag::STRING => Ok(Box::new(DistinctText::<Utf16, L::Str>::new(tier))),
            tag::VARCHAR => Ok(Box::new(DistinctText::<Utf8, L::Varchar>::new(tier))),
            _ => unsupported(),
        },
        Function::CountStar => fold(CountRows, tier),
        Function::CovarPop => fold(Statistic::new(Covariance, Covariance::population), tier),
        Function::CovarSamp => fold(Statistic::new(Covariance, Covariance::sample), tier),
        Function::First => first_or_last::<L, false>(call, tier),
        Function::FirstNotNull => first_or_last_not_null::<L, false>(call, tier),
        // the constant it takes the mean of, or an argument
        Function::Geomean => match call.params {
            [constant] => fold(ConstantGeomean(f64::from_bits(*constant as u64)), tier),
            _ => Ok(Box::new(Geomean::new(tier))),
        },
        Function::HaversineDistDeg => match call.result.tag() {
            tag::DOUBLE => Ok(Box::new(Haversine::new(tier))),
            tag::BINARY => Ok(Box::new(Haversine::of_ways(tier))),
            _ => unsupported(),
        },
        Function::IsOrdered => match ty.tag() {
            tag::IPV4 => fold(IsOrdered::<Ipv4>::default(), tier),
            tag::LONG | tag::DATE | tag::TIMESTAMP => fold(IsOrdered::<i64>::default(), tier),
            _ => unsupported(),
        },
        Function::Ksum => fold(SumCompensated(Kahan), tier),
        Function::KurtosisPop => fold(Statistic::new(Kurtosis, Kurtosis::population), tier),
        Function::KurtosisSamp => fold(Statistic::new(Kurtosis, Kurtosis::sample), tier),
        Function::Last => first_or_last::<L, true>(call, tier),
        Function::LastNotNull => first_or_last_not_null::<L, true>(call, tier),
        Function::Max => match ty.tag() {
            tag::STRING => Ok(Box::new(Texts::<Extreme<Utf16, true>, L::Str>::new(
                ty, tier,
            ))),
            tag::VARCHAR => Ok(Box::new(Texts::<Extreme<Utf8, true>, L::Varchar>::new(
                ty, tier,
            ))),
            _ if ty.is_decimal() => with_decimal!(
                ty,
                D => decimal(Max::<D>::default(), "max", call, tier),
                unsupported()
            ),
            _ => with_ordered!(ty, T => fold(Max::<T>::default(), tier), unsupported()),
        },
        Function::Min => match ty.tag() {
            tag::STRING => Ok(Box::new(Texts::<Extreme<Utf16, false>, L::Str>::new(
                ty, tier,
            ))),
            tag::VARCHAR => Ok(Box::new(Texts::<Extreme<Utf8, false>, L::Varchar>::new(
                ty, tier,
            ))),
            _ if ty.is_decimal() => with_decimal!(
                ty,
                D => decimal(Min::<D>::default(), "min", call, tier),
                unsupported()
            ),
            _ => with_ordered!(ty, T => fold(Min::<T>::default(), tier), unsupported()),
        },
        Function::Mode => {
            // how full the map of the row-by-row engine gets, and whether the keys of a SYMBOL
            // depend on the threads
            let load_factor = f64::from_bits(call.param(0) as u64);
            let is_computed = call.param(1) != 0;
            match ty.tag() {
                tag::BOOLEAN => fold(ModeBool, tier),
                tag::SYMBOL if is_computed => Ok(Box::new(mode::of_computed_keys_with_tier(tier))),
                tag::SYMBOL => Ok(Box::new(mode::of_numbers_with_tier::<i32>(
                    load_factor,
                    tier,
                )?)),
                tag::LONG => Ok(Box::new(mode::of_numbers_with_tier::<i64>(
                    load_factor,
                    tier,
                )?)),
                tag::DOUBLE => Ok(Box::new(mode::of_numbers_with_tier::<f64>(
                    load_factor,
                    tier,
                )?)),
                tag::STRING => Ok(Box::new(mode::of_texts_with_tier::<Utf16, L::Str>(
                    load_factor,
                    tier,
                )?)),
                tag::VARCHAR => Ok(Box::new(mode::of_texts_with_tier::<Utf8, L::Varchar>(
                    load_factor,
                    tier,
                )?)),
                _ => unsupported(),
            }
        }
        Function::Nsum => fold(SumCompensated(Neumaier), tier),
        Function::PercentileCont => match ty.tag() {
            tag::DOUBLE => {
                let percentile = Percentile::<f64, true>::new(call.percentiles(0)?);
                Ok(Box::new(Lists(percentile)))
            }
            _ => unsupported(),
        },
        Function::PercentileDisc => {
            let percentiles = call.percentiles(0)?;
            match ty.tag() {
                tag::DOUBLE => Ok(Box::new(Lists(Percentile::<f64, false>::new(percentiles)))),
                tag::LONG if percentiles.list.is_none() => {
                    Ok(Box::new(Lists(Percentile::<i64, false>::new(percentiles))))
                }
                _ => unsupported(),
            }
        }
        Function::RegrIntercept => fold(Statistic::new(Bivariate, Bivariate::intercept), tier),
        Function::RegrR2 => fold(Statistic::new(Bivariate, Bivariate::r2), tier),
        Function::RegrSlope => fold(Statistic::new(Bivariate, Bivariate::slope), tier),
        Function::SkewnessPop => fold(Statistic::new(Skewness, Skewness::population), tier),
        Function::SkewnessSamp => fold(Statistic::new(Skewness, Skewness::sample), tier),
        // the bits of the bounds, whether there is a width, the width, the places of the
        // call and of the width in the query, and the values that a group may have
        Function::Sparkline => Ok(Box::new(Lists(Sparkline {
            min: f64::from_bits(call.param(0) as u64),
            max: f64::from_bits(call.param(1) as u64),
            width: (call.param(2) != 0).then_some(call.param(3) as i32),
            position: call.param(4) as i32,
            width_position: call.param(5) as i32,
            max_values: call.param(6) as usize,
        }))),
        Function::StddevPop => fold(
            Statistic::new(Variance, Variance::population_deviation),
            tier,
        ),
        Function::StddevSamp => fold(Statistic::new(Variance, Variance::sample_deviation), tier),
        // the delimiter, a UTF-16 unit, the bytes that all results may take, and the position of an
        // error
        Function::StringAgg => {
            let (delimiter, max) = (call.param(0) as u16, call.param(1));
            let position = call.param(2) as i32;
            match ty.tag() {
                tag::STRING => Ok(Box::new(StringAgg::<Utf16, L::Str>::new(
                    delimiter, max, position,
                ))),
                tag::VARCHAR => Ok(Box::new(StringAgg::<Utf8, L::Varchar>::new(
                    delimiter, max, position,
                ))),
                _ => unsupported(),
            }
        }
        // the delimiter, a UTF-16 unit
        Function::StringDistinctAgg => {
            match ty.tag() {
                tag::STRING | tag::SYMBOL | tag::VARCHAR => Ok(Box::new(
                    JoinDistinct::<L>::with_tier(ty, call.param(0) as u16, tier),
                )),
                _ => unsupported(),
            }
        }
        Function::Sum => match ty.tag() {
            tag::SHORT => fold(SumNarrow::<Short>::default(), tier),
            tag::INT => fold(SumNarrow::<i32>::default(), tier),
            tag::LONG => fold(SumCounted::<i64>::default(), tier),
            tag::FLOAT => fold(SumFloat::<f32>::default(), tier),
            tag::DOUBLE => fold(SumFloat::<f64>::default(), tier),
            tag::LONG256 => fold(SumLong256, tier),
            tag::DECIMAL8 => decimal(SumDecimal::<i8>::default(), "sum", call, tier),
            tag::DECIMAL16 => decimal(SumDecimal::<i16>::default(), "sum", call, tier),
            tag::DECIMAL32 => decimal(SumDecimal::<i32>::default(), "sum", call, tier),
            tag::DECIMAL64 => decimal(SumDecimal::<i64>::default(), "sum", call, tier),
            tag::DECIMAL128 => decimal(SumDecimal::<Decimal128>::default(), "sum", call, tier),
            tag::DECIMAL256 => decimal_results(
                SumAndCount::<Decimal256>::default(),
                CheckedSum,
                "sum",
                call,
                tier,
            ),
            _ => unsupported(),
        },
        // no function of SQL: the states of `sum` and `count` of the same integers
        Function::SumCounted => match ty.tag() {
            tag::INT => fold(SumCounted::<i32>::default(), tier),
            tag::LONG => fold(SumCounted::<i64>::default(), tier),
            _ => unsupported(),
        },
        Function::Twap => Ok(Box::new(Twap::new(tier))),
        Function::VarPop => fold(Statistic::new(Variance, Variance::population), tier),
        Function::VarSamp => fold(Statistic::new(Variance, Variance::sample), tier),
        Function::Vwap => fold(Vwap, tier),
        Function::WeightedAvg => fold(WeightedAverage, tier),
        Function::WeightedStddevFreq => fold(WeightedDeviation::<false>, tier),
        Function::WeightedStddevRel => fold(WeightedDeviation::<true>, tier),
    }
}

fn fold(fold: impl Fold, tier: Tier) -> KernelResult<Box<dyn Aggregate>> {
    Ok(Box::new(FoldKernel::new(fold, tier)))
}

/// What makes the results of `call` of the states of `function`, see [`Call::shared_states`].
pub fn results<L: Layout + Send + Sync + 'static>(
    call: &Call,
    function: Function,
    tier: Tier,
) -> KernelResult<Box<dyn Finish>> {
    let ty = call.arg(0);
    Ok(match (call.function, function) {
        (Function::Count, Function::Avg) => match ty.tag() {
            tag::BOOLEAN | tag::SHORT => Box::new(ResultsOf::new(Counted::count)),
            tag::INT => Box::new(ResultsOf::new(MeanOfSum::count)),
            tag::LONG => Box::new(ResultsOf::new(MeanLong::count)),
            _ => with_decimal!(
                ty,
                D => fold(SumAndCount::<D>::default(), tier)?,
                return Err(call.unsupported())
            ),
        },
        (Function::Sum, Function::Avg) => match ty.tag() {
            tag::SHORT => Box::new(ResultsOf::new(Counted::sum)),
            tag::DOUBLE => Box::new(ResultsOf::new(MeanOfSum::sum)),
            _ if keeps_scale(call) => with_decimal!(
                ty,
                D => decimal_results(SumAndCount::<D>::default(), CheckedSum, "sum", call, tier)?,
                return Err(call.unsupported())
            ),
            _ => return Err(call.unsupported()),
        },
        (Function::Count, Function::SumCounted) => Box::new(ResultsOf::new(Counted::count)),
        (Function::Sum, Function::SumCounted) => Box::new(ResultsOf::new(Counted::sum)),
        // the kernels of the others have the same states
        _ => aggregate::<L>(call, tier)?,
    })
}

/// `bit_and`, `bit_or` or `bit_xor`, with the folds of BYTE and SHORT values.
fn bits<O: BitOp, OfByte: Fold + Default, OfShort: Fold + Default>(
    call: &Call,
    tier: Tier,
) -> KernelResult<Box<dyn Aggregate>> {
    match call.arg(0).tag() {
        tag::BYTE => fold(OfByte::default(), tier),
        tag::SHORT => fold(OfShort::default(), tier),
        tag::INT => fold(NullableBits::<i32, O>::default(), tier),
        tag::LONG => fold(NullableBits::<i64, O>::default(), tier),
        _ => Err(call.unsupported()),
    }
}

/// `array_elem_*`, with the elements that an array may have.
fn by_position<O: Position<P>, const P: usize, V: Source>(
    call: &Call,
    tier: Tier,
) -> KernelResult<Box<dyn Aggregate>> {
    let max = call.param(0) as usize;
    match call.arg(0).tag() {
        tag::ARRAY => Ok(Box::new(Elementwise::<O, P, V>::new(
            call.arg(0),
            max,
            tier,
        )?)),
        _ => Err(call.unsupported()),
    }
}

/// `sum`, `min` or `max` of a decimal: a result of another type than the one the function
/// needs for the values has room for it, and the same scale.
fn decimal<F: Fold<Out: Stored>>(
    f: F,
    name: &'static str,
    call: &Call,
    tier: Tier,
) -> KernelResult<Box<dyn Aggregate>> {
    match call.result.fixed_width() {
        Some(width) if keeps_scale(call) && width == size_of::<F::Out>() => fold(f, tier),
        Some(width) if keeps_scale(call) && width > size_of::<F::Out>() => {
            decimal_results(f, f, name, call, tier)
        }
        _ => Err(call.unsupported()),
    }
}

/// Whether the result is a decimal of the scale of the values.
fn keeps_scale(call: &Call) -> bool {
    call.result.is_decimal() && call.result.decimal_scale() == call.arg(0).decimal_scale()
}

/// `avg` of a decimal, at its own scale or another one.
fn decimal_average(call: &Call, tier: Tier) -> KernelResult<Box<dyn Aggregate>> {
    let mean = Quotient::new(call.arg(0), call.result);
    macro_rules! average {
        ($D:ty) => {
            decimal_results(SumAndCount::<$D>::default(), mean, "avg", call, tier)
        };
    }
    match call.arg(0).tag() {
        tag::DECIMAL8 => average!(i8),
        tag::DECIMAL16 => average!(i16),
        tag::DECIMAL32 => average!(i32),
        tag::DECIMAL64 => average!(i64),
        tag::DECIMAL128 => average!(Decimal128),
        tag::DECIMAL256 => average!(Decimal256),
        _ => Err(call.unsupported()),
    }
}

/// The aggregate of `fold` whose `results` have the type of the call. The parameter of the
/// call is the place that errors point at in the query.
fn decimal_results<F: Fold>(
    fold: F,
    results: impl Results<F>,
    name: &'static str,
    call: &Call,
    tier: Tier,
) -> KernelResult<Box<dyn Aggregate>> {
    let source = (name, call.param(0) as i32);
    Ok(Box::new(DecimalKernel::new(
        fold,
        results,
        call.result,
        source,
        tier,
    )))
}

/// `first`, or `last` for `IS_LAST`.
fn first_or_last<L: Layout, const IS_LAST: bool>(
    call: &Call,
    tier: Tier,
) -> KernelResult<Box<dyn Aggregate>> {
    placed::<L, ByToken<IS_LAST>, ByChoice<ByToken<IS_LAST>>>(call, tier)
}

/// `first_not_null`, or `last_not_null` for `IS_LAST`.
fn first_or_last_not_null<L: Layout, const IS_LAST: bool>(
    call: &Call,
    tier: Tier,
) -> KernelResult<Box<dyn Aggregate>> {
    placed::<L, NotNull<IS_LAST>, HasValue<IS_LAST>>(call, tier)
}

/// The aggregate that keeps the value of the row that `C` chooses of values of a fixed
/// size, and `P` of texts and arrays.
fn placed<L: Layout, C: Choice, P: Pick>(
    call: &Call,
    tier: Tier,
) -> KernelResult<Box<dyn Aggregate>> {
    let ty = call.arg(0);
    match ty.tag() {
        tag::STRING => Ok(Box::new(Texts::<P, L::Str>::new(ty, tier))),
        tag::VARCHAR => Ok(Box::new(Texts::<P, L::Varchar>::new(ty, tier))),
        tag::ARRAY => Ok(Box::new(Texts::<P, L::Array>::new(ty, tier))),
        _ => with_fixed!(
            ty,
            T => Ok(Box::new(Place::<T, C>::new(tier))),
            Err(call.unsupported())
        ),
    }
}

/// `arg_max` or `arg_min` of a value by a key.
fn by_key<L: Layout, const IS_MAX: bool>(
    call: &Call,
    tier: Tier,
) -> KernelResult<Box<dyn Aggregate>> {
    macro_rules! place {
        ($K:ty) => {
            match call.arg(0).tag() {
                tag::VARCHAR => Ok(Box::new(
                    Texts::<ByChoice<ByKey<$K, IS_MAX>>, L::Varchar>::new(call.arg(0), tier),
                )),
                tag::CHAR => Ok(Box::new(Place::<Char, ByKey<$K, IS_MAX>>::new(tier))),
                tag::DOUBLE => Ok(Box::new(Place::<f64, ByKey<$K, IS_MAX>>::new(tier))),
                tag::LONG | tag::TIMESTAMP | tag::DATE => {
                    Ok(Box::new(Place::<i64, ByKey<$K, IS_MAX>>::new(tier)))
                }
                tag::UUID => Ok(Box::new(Place::<Uuid, ByKey<$K, IS_MAX>>::new(tier))),
                _ => Err(call.unsupported()),
            }
        };
    }
    match call.arg(1).tag() {
        tag::DOUBLE => place!(f64),
        tag::INT => place!(i32),
        tag::LONG | tag::TIMESTAMP | tag::DATE => place!(i64),
        tag::UUID => place!(Uuid),
        _ => Err(call.unsupported()),
    }
}
