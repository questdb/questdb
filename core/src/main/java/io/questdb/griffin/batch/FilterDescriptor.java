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

package io.questdb.griffin.batch;

import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntHashSet;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link BatchFilter}: its predicate over the input it reads, the program that evaluates it, which
 * the planner creates as it constructs the descriptor, see {@link ExecutionScope#planProgram}, and the compiled filter the
 * plan runs it through, if any. Each execution builds the filter of each driver over the code of both, with bindings of
 * its own. The descriptor holds one reference on that code until it closes. The filters of the drivers of a segment share
 * what one of them computes, see {@link DriverReads}.
 */
final class FilterDescriptor extends OperatorDescriptor<BatchFilter> {
    private final int columnCount;
    private final DriverReads driverReads;
    private final OutputSchema input;
    // null where the plan runs the predicate through its program alone
    private final @Nullable BatchCompiledFilter.Template jit;
    private final RecordMetadata metadata;
    private final BoundExpression predicate;

    private FilterDescriptor(ExpressionPlanData planData, boolean canReadAhead, BoundExpression predicate, OutputSchema input, RecordMetadata metadata,
                             int columnCount, @Nullable BatchCompiledFilter.Template jit, DriverReads driverReads) {
        super(planData, BatchFilter.traits(canReadAhead));
        this.predicate = predicate;
        this.input = input;
        this.metadata = metadata;
        this.columnCount = columnCount;
        this.jit = jit;
        this.driverReads = driverReads;
    }

    /**
     * A filter of rows of {@code rowMetadata}, whose leading columns {@code metadata} describes the predicate over, which
     * the planner lowers in {@code scope}. {@code isJitAllowed}: the plan may run the predicate through a compiled filter.
     */
    static FilterDescriptor of(BoundExpression predicate, boolean isJitAllowed, OutputSchema input, RecordMetadata metadata,
                               RecordMetadata rowMetadata, DriverReads driverReads, ExecutionScope scope) throws SqlException {
        final ExpressionPlanData planData = new ExpressionPlanData();
        BatchCompiledFilter.Template jit = null;
        try {
            if (SqlExecutionRequirements.requiresLiveWalProgress(predicate)) {
                return new FilterDescriptor(planData, false, predicate, input, metadata, rowMetadata.getColumnCount(), null, driverReads);
            }
            final NativeExpression program = scope.planProgram(planData, NativePredicate.expressions(predicate), null, input);
            // a BOOLEAN column writes matching indexes directly; the compiled filter would copy them through a long
            // scratch buffer. The value of a sub-query and the calls of functions only the program reads
            if (isJitAllowed && !(predicate instanceof ColumnExpression) && !program.getBindings().hasServerColumns()
                    && !PlanRules.readsSubquery(predicate)) {
                jit = scope.compileFilter(predicate, input, metadata);
            }
            return new FilterDescriptor(planData, program.canReadAhead(), predicate, input, metadata, rowMetadata.getColumnCount(), jit, driverReads);
        } catch (Throwable th) {
            Misc.free(jit, th);
            Misc.free(planData, th);
            throw th;
        }
    }

    @Override
    void freeOwned() {
        Misc.free(jit);
    }

    /**
     * The input columns the filter reads to choose its rows, which its input may read before its other columns, or null.
     */
    @Nullable IntHashSet getLateColumns() {
        return driverReads.lateColumns;
    }

    @Override
    BatchFilter build(ExecutionScope scope, int driver) throws SqlException {
        final SqlExecutionContext context = scope.getExecutionContext();
        final BatchPredicate evaluated = BatchPredicate.of(predicate, input, metadata, scope.getFunctionInstantiator(), context);
        BatchCompiledFilter compiled = null;
        try {
            if (jit != null) {
                compiled = jit.newFilter(context.getCairoEngine().getConfiguration());
            }
            return new BatchFilter(columnCount, traits(), evaluated, compiled, driverReads.lateColumns);
        } catch (Throwable th) {
            Misc.free(compiled, th);
            Misc.free(evaluated, th);
            throw th;
        }
    }

    @Override
    ExpressionPlanData.@Nullable ScalarResults scalarResults(ExecutionScope scope) throws SqlException {
        return driverReads.sharedScalars != null ? scope.shared(driverReads.sharedScalars, ExpressionPlanData.ScalarResults::new) : null;
    }

    /**
     * What the filter of a driver of a segment reads besides its rows. The drivers of a predicate that reads scalar
     * sub-queries read the values that the first of them loads, through the results they share under
     * {@code sharedScalars}, see {@link ExecutionScope#shared}. {@code lateColumns} are the input columns the filter reads
     * to choose its rows, which its input may read before its other columns, see {@link LateFilterSource}. Each is null
     * where the filter shares or defers nothing.
     */
    record DriverReads(@Nullable Handle<ExpressionPlanData.ScalarResults> sharedScalars, @Nullable IntHashSet lateColumns) {
        static final DriverReads NONE = new DriverReads(null, null);
    }

    /**
     * The compiled filter of {@code predicate} over rows of {@code metadata}, whose leading columns {@code input}
     * describes, which the caller owns, or null when the predicate does not compile, see {@link CompiledPredicates}.
     */
    @FunctionalInterface
    interface JitSource {
        @Nullable BatchCompiledFilter.Template compile(BoundExpression predicate, OutputSchema input, RecordMetadata metadata) throws SqlException;
    }
}
