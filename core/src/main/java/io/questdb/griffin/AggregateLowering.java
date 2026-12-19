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

package io.questdb.griffin;

/**
 * Names the aggregate algorithm a concrete factory implements, so the batch engine binds a native aggregate kernel
 * to the resolved overload rather than updating the factory's function row by row. Argument types come from the
 * overload and constants from the bound call. The family determines the argument demand of its kernel. An extension
 * with its own algorithm can supply a kernel through {@link io.questdb.griffin.batch.AggregateKernelFactory}.
 *
 * <p>Built-in factories are registered in {@link BuiltinFunctionLowerings}; custom factories may override
 * {@link FunctionFactory#getAggregateLowering()}.
 */
public final class AggregateLowering {
    private AggregateLowering() {
    }

    public enum Family {
        APPROX_COUNT_DISTINCT,
        APPROX_MEDIAN,
        APPROX_PERCENTILE,
        ARG_MAX,
        ARG_MIN,
        ARRAY_AGG,
        ARRAY_ELEM_AVG,
        ARRAY_ELEM_MAX,
        ARRAY_ELEM_MIN,
        ARRAY_ELEM_SUM,
        AVG,
        /** avg(value, scale) over a DECIMAL, which divides at the constant scale. */
        AVG_RESCALE,
        BIT_AND,
        BIT_OR,
        BIT_XOR,
        BOOL_AND,
        BOOL_OR,
        CORR,
        COUNT,
        COUNT_DISTINCT,
        COUNT_STAR,
        COVAR_POP,
        COVAR_SAMP,
        FIRST,
        FIRST_NOT_NULL,
        GEOMEAN,
        GROUPING,
        HAVERSINE_DIST_DEG,
        IS_ORDERED,
        KSUM,
        KURTOSIS_POP,
        KURTOSIS_SAMP,
        LAST,
        LAST_NOT_NULL,
        MAX,
        MIN,
        MODE,
        NSUM,
        PERCENTILE_CONT,
        PERCENTILE_DISC,
        REGR_INTERCEPT,
        REGR_R2,
        REGR_SLOPE,
        SKEWNESS_POP,
        SKEWNESS_SAMP,
        SPARKLINE,
        STDDEV_POP,
        STDDEV_SAMP,
        STRING_AGG,
        STRING_DISTINCT_AGG,
        SUM,
        TWAP,
        VAR_POP,
        VAR_SAMP,
        VWAP,
        WEIGHTED_AVG,
        WEIGHTED_STDDEV_FREQ,
        WEIGHTED_STDDEV_REL
    }
}
