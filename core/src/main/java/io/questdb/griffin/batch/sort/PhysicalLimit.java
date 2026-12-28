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


package io.questdb.griffin.batch.sort;

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.expr.NativeExpressionLowering;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * The description of a {@link BatchLimit}: each execution builds the functions of its bounds. The copier of the rows
 * reads no state, so every execution shares the plan's.
 */
public final class PhysicalLimit extends PhysicalOperator<BatchOperator> {
    public static final BatchTraits TRAITS = BatchTraits.subsetRows().selection().demandTransparent().earlyEnd();
    private final int columnCount;
    private final BatchCopier copier;
    private final boolean isScanRowCount;
    private final LimitPlan limit;

    /**
     * With {@code isScanRowCount}, every row of the scan of the driver segment the LIMIT reads reaches the LIMIT, see
     * {@link BatchLimit}.
     */
    public PhysicalLimit(LimitPlan limit, BatchCopier copier, int columnCount, boolean isScanRowCount) throws SqlException {
        super(TRAITS);
        checkBounds(limit);
        this.limit = limit;
        this.copier = copier;
        this.columnCount = columnCount;
        this.isScanRowCount = isScanRowCount;
    }

    /**
     * Checks that every scalar function inside the bounds of {@code limit} declares a batch route.
     */
    public static void checkBounds(LimitPlan limit) throws SqlException {
        NativeExpressionLowering.checkBatchRoutes(limit.getLo());
        if (limit.getHi() != null) {
            NativeExpressionLowering.checkBatchRoutes(limit.getHi());
        }
    }

    /**
     * A function an open evaluates. {@code isWaiting}: the open evaluates it in a step that can suspend, see
     * {@link BatchOpen#await}, so its waits register with the open and the values it computed before a wait stay
     * memoized for the evaluation that resumes it.
     */
    private static Function openFunction(BoundExpression expression, OutputSchema input, boolean isWaiting, FunctionInstantiator instantiator,
                                         SqlExecutionContext context) throws SqlException {
        NativeExpressionLowering.checkBatchRoutes(expression);
        return instantiator.instantiateBatchExpression(expression, input, null, context, isWaiting ? new ObjList<>() : null);
    }

    /**
     * The bounds of {@code limit} over rows of {@code input}, which an open whose bounds wait for WAL progress reads in a
     * step that can suspend.
     */
    public static LimitBounds bounds(LimitPlan limit, OutputSchema input, FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        checkBounds(limit);
        final boolean isWaiting = BatchOpen.canSuspend(limit.getLo(), limit.getHi());
        final Function lo = openFunction(limit.getLo(), input, isWaiting, instantiator, context);
        try {
            final Function hi = limit.getHi() == null ? null : openFunction(limit.getHi(), input, isWaiting, instantiator, context);
            return new LimitBounds(lo, hi, limit.getPosition(), isWaiting);
        } catch (Throwable th) {
            Misc.free(lo, th);
            throw th;
        }
    }

    @Override
    public boolean hasDeferredProjection(boolean hasDeferredInput) {
        return hasDeferredInput;
    }

    @Override
    protected BatchLimit build(ExecutionScope scope, int driver) throws SqlException {
        final LimitBounds bounds = bounds(limit, limit.getChild().getOutput(), scope.getFunctionInstantiator(), scope.getExecutionContext());
        try {
            return new BatchLimit(bounds, copier, columnCount, isScanRowCount);
        } catch (Throwable th) {
            Misc.free(bounds, th);
            throw th;
        }
    }
}
