/*******************************************************************************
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

package io.questdb.griffin.engine.functions.groupby;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.Nullable;

/**
 * Factory for the GROUPING(col) function. Accepts a single column argument
 * and returns 0 (actively grouped) or 1 (rolled up) for the current
 * grouping set. For multi-column bitmasks, use GROUPING_ID(col1, col2, ...).
 *
 * <p>This function is only valid in queries that use GROUPING SETS, ROLLUP,
 * or CUBE. The {@link io.questdb.griffin.engine.groupby.GroupingSetsRecordCursorFactory} wires up the function
 * at construction time with the actual grouping set layout.</p>
 */
public class GroupingFunctionFactory implements FunctionFactory {

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        if (args == null || args.size() == 0) {
            throw SqlException.$(position, "GROUPING() requires exactly one column argument");
        }
        if (args.size() > 1) {
            throw SqlException.$(position, "GROUPING() accepts a single column; use GROUPING_ID() for multiple columns");
        }
        return null;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.INT;
    }

    @Override
    public int getSampleByFlags() {
        return GroupByFunction.SAMPLE_BY_FILL_VALUE
                | GroupByFunction.SAMPLE_BY_FILL_NONE
                | GroupByFunction.SAMPLE_BY_FILL_NULL
                | GroupByFunction.SAMPLE_BY_FILL_PREVIOUS;
    }

    @Override
    public boolean ignoresArgParallelism() {
        return true;
    }

    @Override
    public String getSignature() {
        return "grouping(V)";
    }

    @Override
    public boolean isGroupBy() {
        return true;
    }

    @Override
    public boolean isGroupingSetIndicator() {
        return true;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        if (args == null || args.size() == 0) {
            throw SqlException.$(position, "GROUPING() requires exactly one column argument");
        }
        if (args.size() > 1) {
            throw SqlException.$(position, "GROUPING() accepts a single column; use GROUPING_ID() for multiple columns");
        }

        return new GroupingFunction(args);
    }
}
