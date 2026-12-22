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
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;

/**
 * The candidate predicate of a latest read through the index as one driver evaluates it: over a batch of candidates at a
 * time, or, for a predicate that shows which rows it evaluated, see {@link RowPredicate}, row by row up to the first row
 * that passes.
 */
final class BatchLatestPredicate implements QuietCloseable {
    final IntHashSet columns = new IntHashSet();
    private final BatchPredicate predicate;
    private int next;

    /**
     * {@code observesInput}: the predicate calls a function that may read any column of the row.
     */
    private BatchLatestPredicate(BatchPredicate evaluated, BoundExpression predicate, boolean observesInput, OutputSchema input, RecordMetadata metadata) {
        this.predicate = evaluated;
        if (observesInput) {
            for (int i = 0; i < metadata.getColumnCount(); i++) {
                columns.add(i);
            }
        } else {
            final IntList ids = new IntList();
            LogicalPlans.collectInputColumnIds(predicate, input, ids);
            for (int i = 0; i < ids.size(); i++) {
                columns.add(input.getColumnIndexById(ids.getQuick(i)));
            }
        }
    }

    @Override
    public void close() {
        predicate.close();
    }

    /**
     * The first row of {@code batch} that passes, or -1. A row that fails raises its error unless one before it passes. A
     * wait leaves the search at the row that waits, which the next call evaluates again.
     */
    int first(BatchView batch) {
        predicate.prepare(batch);
        for (int n = batch.getRowCount(); next < n; next++) {
            if (predicate.holds(next)) {
                final int winner = next;
                next = 0;
                return winner;
            }
        }
        next = 0;
        return -1;
    }

    void open(SymbolTableSource input, SqlExecutionContext context) throws SqlException {
        predicate.open(input, context);
        next = 0;
    }

    Throwable release(Throwable failure) {
        return predicate.release(failure);
    }

    /**
     * The description of the candidate predicate of a latest read through the index, which the source of each driver
     * of the read's segment evaluates: each execution builds one for each driver. The scan declares the candidate
     * predicate's sub-queries before the drivers build it.
     */
    static final class Descriptor extends Described<BatchLatestPredicate> {
        private final OutputSchema input;
        private final boolean isByRow;
        private final RecordMetadata metadata;
        // see BatchLatestPredicate
        private final boolean observesInput;
        private final BoundExpression predicate;

        private Descriptor(ExpressionPlanData planData, BoundExpression predicate, boolean observesInput, boolean isByRow, OutputSchema input,
                           RecordMetadata metadata) {
            super(planData);
            this.predicate = predicate;
            this.observesInput = observesInput;
            this.isByRow = isByRow;
            this.input = input;
            this.metadata = metadata;
        }

        /**
         * The predicate over {@code input}, the columns of the rows of {@code metadata} the scan reads, which the planner
         * lowers in {@code scope}.
         */
        static Descriptor of(BoundExpression predicate, OutputSchema input, RecordMetadata metadata, ExecutionScope scope) throws SqlException {
            final ExpressionPlanData planData = new ExpressionPlanData();
            try {
                if (SqlExecutionRequirements.requiresLiveWalProgress(predicate)) {
                    // no program tells whether the predicate also calls a function that may read any column
                    return new Descriptor(planData, predicate, true, true, input, metadata);
                }
                final boolean observesInput = scope.planProgram(planData, NativePredicate.expressions(predicate), null, input).getBindings().getHostCalls().size() > 0;
                return new Descriptor(planData, predicate, observesInput, observesInput || predicate.isVolatile(), input, metadata);
            } catch (Throwable th) {
                Misc.free(planData, th);
                throw th;
            }
        }

        @Override
        BatchLatestPredicate build(ExecutionScope scope, int driver) throws SqlException {
            final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
            final SqlExecutionContext context = scope.getExecutionContext();
            final BatchPredicate evaluated = isByRow ? RowPredicate.of(predicate, input, metadata, instantiator, context)
                    : NativePredicate.of(predicate, input, instantiator, context);
            return new BatchLatestPredicate(evaluated, predicate, observesInput, input, metadata);
        }
    }
}
