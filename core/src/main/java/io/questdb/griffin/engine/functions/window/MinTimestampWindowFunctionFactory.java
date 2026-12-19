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

package io.questdb.griffin.engine.functions.window;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.window.MaxMinWindowFunctionFactoryHelper.TimestampComparator;
import io.questdb.griffin.engine.window.WindowAccumulatorDescriptor;
import io.questdb.griffin.engine.window.WindowContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

/**
 * min() over a TIMESTAMP argument. Registers the {@code min(N)} signature and reuses the TIMESTAMP
 * subclasses of {@link MaxTimestampWindowFunctionFactory} with a {@code LESS_THAN} comparator.
 */
public class MinTimestampWindowFunctionFactory extends AbstractWindowFunctionFactory.ResumableArguments implements AbstractWindowFunctionFactory.RowsFrames {
    public static final TimestampComparator LESS_THAN = (a, b) -> a < b;
    public static final String NAME = "min";
    private static final String SIGNATURE = NAME + "(N)";

    @Override
    public int bindWindow(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            WindowContext windowContext,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        checkTimestampArg(NAME, args.getQuick(0), argPositions.getQuick(0));
        return bindStandardFrameWindow(position, windowContext, supportNullsDesc());
    }

    @Override
    public int getResultType(IntList argTypes) {
        return argTypes.getQuick(0);
    }

    @Override
    public String getSignature() {
        return SIGNATURE;
    }

    @Override
    public boolean isFrameAggregate() {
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
        checkTimestampArg(NAME, args.getQuick(0), argPositions.getQuick(0));
        return MaxMinWindowFunctionFactoryHelper.newInstance(
                position,
                args,
                configuration,
                sqlExecutionContext,
                supportNullsDesc(),
                LESS_THAN,
                NAME,
                WindowAccumulatorDescriptor.FAMILY_LONG_MIN,
                MaxTimestampWindowFunctionFactory.CurrentRowTimestamp::new,
                MaxTimestampWindowFunctionFactory.PartitionTimestamp::new,
                MaxTimestampWindowFunctionFactory.PartitionRangeTimestamp::new,
                MaxTimestampWindowFunctionFactory.PartitionRowsTimestamp::new,
                MaxTimestampWindowFunctionFactory.UnboundedPartitionRowsTimestamp::new,
                MaxTimestampWindowFunctionFactory.RangeTimestamp::new,
                MaxTimestampWindowFunctionFactory.RowsTimestamp::new,
                MaxTimestampWindowFunctionFactory.UnboundedRowsTimestamp::new,
                MaxTimestampWindowFunctionFactory.WholeResultSetTimestamp::new
        );
    }
}
