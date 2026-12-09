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
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

public class ApproxPercentileDoubleGroupByFunctionFactory implements FunctionFactory {

    public static int checkAndReturnPrecision(@NotNull BoundExpression precisionExpr, int precisionPos) throws SqlException {
        if (!precisionExpr.isConstant()) {
            throw SqlException.$(precisionPos, "precision must be a constant");
        }
        final int precision = ((ConstantExpression) precisionExpr).getIntValue();
        if (precision < 0 || precision > 5) {
            throw SqlException.$(precisionPos, "precision must be between 0 and 5");
        }
        return precision;
    }

    public static void checkPercentile(@NotNull BoundExpression percentileExpr, int percentilePos) throws SqlException {
        if (!percentileExpr.isConstantOrRuntimeConstant()) {
            throw SqlException.$(percentilePos, "percentile must be a constant or runtime constant");
        }
    }

    public static void checkPercentileArray(@NotNull BoundExpression percentileExpr, int percentilePos) throws SqlException {
        checkPercentile(percentileExpr, percentilePos);
        // a bind variable may carry weak dimensionality; SqlUtil.getPercentileCount() checks it at runtime
        if (ColumnType.decodeWeakArrayDimensionality(percentileExpr.getDataType()) > 1) {
            throw SqlException.$(percentilePos, "array is not one-dimensional");
        }
    }

    public static int checkAndReturnPrecision(@NotNull Function precisionFunc, int precisionPos) throws SqlException {
        if (!precisionFunc.isConstant()) {
            throw SqlException.$(precisionPos, "precision must be a constant");
        }
        final int precision = precisionFunc.getInt(null);
        if (precision < 0 || precision > 5) {
            throw SqlException.$(precisionPos, "precision must be between 0 and 5");
        }
        return precision;
    }

    public static void checkPercentile(@NotNull Function percentileFunc, int percentilePos) throws SqlException {
        if (!percentileFunc.isConstant() && !percentileFunc.isRuntimeConstant()) {
            throw SqlException.$(percentilePos, "percentile must be a constant or runtime constant");
        }
    }

    public static void checkPercentileArray(@NotNull Function percentileFunc, int percentilePos) throws SqlException {
        checkPercentile(percentileFunc, percentilePos);
        // a bind variable may carry weak dimensionality; SqlUtil.getPercentileCount() checks it at runtime
        if (ColumnType.decodeWeakArrayDimensionality(percentileFunc.getType()) > 1) {
            throw SqlException.$(percentilePos, "array is not one-dimensional");
        }
    }

    @Override
    public @Nullable BoundExpression bindCall(
            int position,
            @Transient ObjList<BoundExpression> args,
            @Transient IntList argPositions,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        checkPercentile(args.getQuick(1), argPositions.getQuick(1));
        checkAndReturnPrecision(args.getQuick(2), argPositions.getQuick(2));
        return null;
    }

    @Override
    public int getSampleByFlags() {
        return GroupByFunction.SAMPLE_BY_FILL_VALUE
                | GroupByFunction.SAMPLE_BY_FILL_NONE
                | GroupByFunction.SAMPLE_BY_FILL_NULL
                | GroupByFunction.SAMPLE_BY_FILL_PREVIOUS;
    }

    @Override
    public boolean supportsParallelism() {
        return false;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.DOUBLE;
    }

    @Override
    public String getSignature() {
        return "approx_percentile(DDi)";
    }

    @Override
    public boolean isGroupBy() {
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
        final Function exprFunc = args.getQuick(0);
        final Function percentileFunc = args.getQuick(1);
        final Function precisionFunc = args.getQuick(2);

        checkPercentile(percentileFunc, argPositions.getQuick(1));
        final int precision = checkAndReturnPrecision(precisionFunc, argPositions.getQuick(2));
        Misc.free(precisionFunc);

        if (precision > 2) {
            return new ApproxPercentileDoublePackedGroupByFunction(exprFunc, percentileFunc, precision, position);
        }
        return new ApproxPercentileDoubleGroupByFunction(exprFunc, percentileFunc, precision, position);
    }
}
