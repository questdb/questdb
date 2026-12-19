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
 * Names the window algorithm a concrete factory implements, so the batch engine binds a native window kernel to
 * the resolved overload rather than updating the factory's function row by row. Argument types come from the overload,
 * constants from the bound call and the frame from the window's specification. A factory that declares no family has
 * no kernel yet: a window that calls it runs every call of its node through the legacy functions.
 *
 * <p>Built-in factories are registered in {@link BuiltinFunctionLowerings}; custom factories may override
 * {@link FunctionFactory#getWindowLowering()}.
 */
public final class WindowLowering {
    private WindowLowering() {
    }

    public enum Family {
        AVG,
        CADENCE,
        CORR,
        COUNT,
        COVAR_POP,
        COVAR_SAMP,
        CUME_DIST,
        DENSE_RANK,
        EMA,
        FIRST_VALUE,
        KSUM,
        LAG,
        LAST_VALUE,
        LEAD,
        LTTB,
        M4,
        MAX,
        MIN,
        MINMAX,
        MULTI_PERCENTILE_CONT,
        MULTI_PERCENTILE_DISC,
        NTH_VALUE,
        NTILE,
        PERCENTILE_CONT,
        PERCENTILE_DISC,
        PERCENT_RANK,
        RANK,
        ROW_NUMBER,
        SDT,
        STDDEV_POP,
        STDDEV_SAMP,
        SUM,
        UNIFORM,
        VAR_POP,
        VAR_SAMP,
        VWEMA
    }
}
