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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.window.WindowContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;

public class LeadSymbolFunctionFactory extends AbstractWindowFunctionFactory.ResumableArguments {

    private static final String SIGNATURE = LeadLagWindowFunctionFactoryHelper.LEAD_NAME + "(KV)";

    @Override
    public int bindWindow(
            int position,
            ObjList<BoundExpression> args,
            IntList argPositions,
            WindowContext windowContext,
            CairoConfiguration configuration,
            BindCallContext bindContext
    ) throws SqlException {
        final long offset = LeadLagWindowFunctionFactoryHelper.validateBindWindow(position, args, argPositions, windowContext);
        if (args.size() == 3 && !isNullConstant(args.getQuick(2))) {
            throw SqlException.$(argPositions.getQuick(2), "non-null default value is not supported for symbol ")
                    .put(LeadLagWindowFunctionFactoryHelper.LEAD_NAME);
        }
        return (offset == 0 ? 0 : BoundExpression.MULTI_PASS)
                | BoundExpression.NO_PARALLELISM
                | (bindContext.isSymbolTableStatic(args.getQuick(0)) ? BoundExpression.STATIC_SYMBOL_TABLE : 0);
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.SYMBOL;
    }

    @Override
    public String getSignature() {
        return SIGNATURE;
    }

    @Override
    public boolean isLookingAhead() {
        return true;
    }

    @Override
    public boolean supportsParallelism() {
        return false;
    }

    @Override
    public Function newInstance(
            int position,
            ObjList<Function> args,
            IntList argPositions,
            CairoConfiguration configuration,
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        return LeadLagWindowFunctionFactoryHelper.newInstance(
                position,
                args,
                argPositions,
                configuration,
                sqlExecutionContext,
                defaultValue -> LeadLagSymbolFunctionFactoryHelper.checkDefaultValue(
                        defaultValue,
                        argPositions.getQuick(2),
                        LeadLagWindowFunctionFactoryHelper.LEAD_NAME
                ),
                LeadLagSymbolFunctionFactoryHelper.LeadFunction::new,
                LeadLagSymbolFunctionFactoryHelper.LeadLagCurrentRowFunction::new,
                LeadLagSymbolFunctionFactoryHelper.LeadOverPartitionFunction::new
        );
    }
}
