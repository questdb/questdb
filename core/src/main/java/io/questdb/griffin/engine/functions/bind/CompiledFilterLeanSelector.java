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

package io.questdb.griffin.engine.functions.bind;

import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * The last bind variable slot of a JIT filter with an IN over a date variable expression that the
 * filter checks with more ranges than its normal-day count: 1 when each such expression yields at
 * most its lean interval limit at this execution, and 0 otherwise. Where it holds 1, the ranges
 * after each IN's lean limit hold the padding of {@link CompiledFilterTickBounds}, which matches no
 * row, so {@link io.questdb.jit.CompiledFilter} runs its lean function, see
 * {@link io.questdb.jit.CompiledFilterIRSerializer#compactToLeanFilter}. The IR reads no slot of it.
 */
public class CompiledFilterLeanSelector extends LongFunction {
    private final ObjList<CompiledFilterTickBounds> bounds;
    private final IntList limits;

    /**
     * @param bounds the bounds of each IN whose lean filter leaves out trailing padded ranges
     * @param limits the maximum live interval count each corresponding IN allows in the lean filter
     */
    public CompiledFilterLeanSelector(ObjList<CompiledFilterTickBounds> bounds, IntList limits) {
        assert bounds.size() > 0 && bounds.size() == limits.size();
        this.bounds = new ObjList<>(bounds);
        this.limits = new IntList(limits);
    }

    @Override
    public void close() {
        Misc.freeObjListAndKeepObjects(bounds);
    }

    @Override
    public long getLong(Record rec) {
        for (int i = 0, n = bounds.size(); i < n; i++) {
            if (bounds.getQuick(i).getIntervalCount() > limits.getQuick(i)) {
                return 0;
            }
        }
        return 1;
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) {
        // the bound slots evaluated the expressions for this execution already, unless the
        // factory initializes the slots in another order
        for (int i = 0, n = bounds.size(); i < n; i++) {
            bounds.getQuick(i).init(executionContext);
        }
    }

    @Override
    public boolean isNonDeterministic() {
        return true;
    }

    @Override
    public boolean isRuntimeConstant() {
        return true;
    }

    @Override
    public boolean isStableWithinExecution() {
        // init() resolves the selection before execution starts, and it does not change while it runs
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val("lean filter selector");
    }
}
