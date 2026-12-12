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
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.BindCallContext;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import org.jetbrains.annotations.NotNull;

public class SkewnessSampleGroupByFunctionFactory implements FunctionFactory {
    @Override
    public int getGroupByFlags(@Transient ObjList<BoundExpression> args, BindCallContext bindContext) {
        return BoundExpression.SCALAR_STATE | BoundExpression.SELF_CONTAINED_STATE | HashJoinGroupByAggregates.fusibleOver(args, ColumnType.DOUBLE);
    }

    @Override
    public int getSampleByFlags() {
        return GroupByFunction.SAMPLE_BY_FILL_ALL;
    }

    @Override
    public int getResultType(IntList argTypes) {
        return ColumnType.DOUBLE;
    }

    @Override
    public String getSignature() {
        return "skewness_samp(D)";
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
    ) {
        return new SkewnessSampleGroupByFunction(args.getQuick(0));
    }

    static class SkewnessSampleGroupByFunction extends AbstractSkewnessGroupByFunction {

        public SkewnessSampleGroupByFunction(@NotNull Function arg) {
            super(arg);
        }

        @Override
        public double getDouble(Record rec) {
            long n = rec.getLong(valueIndex + 3);
            if (n < 3) {
                return Double.NaN;
            }
            double m2 = rec.getDouble(valueIndex + 1);
            if (m2 == 0.0) {
                // all observations equal: skewness is undefined
                return Double.NaN;
            }
            double m3 = rec.getDouble(valueIndex + 2);
            double nd = n;
            // sample skewness (Fisher-Pearson)
            return (nd * Math.sqrt(nd - 1.0) / (nd - 2.0)) * m3 / (m2 * Math.sqrt(m2));
        }

        @Override
        public String getName() {
            return "skewness_samp";
        }

        @Override
        public int getSampleByFlags() {
            return GroupByFunction.SAMPLE_BY_FILL_ALL;
        }
    }
}
