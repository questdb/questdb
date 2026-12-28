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

package io.questdb.griffin.batch.scan;

import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.expr.BatchPredicate;
import io.questdb.griffin.batch.expr.ExpressionPlanData;
import io.questdb.griffin.batch.expr.NativeExpressionLowering;
import io.questdb.griffin.batch.expr.NativePredicate;
import io.questdb.griffin.batch.expr.RowPredicate;
import io.questdb.griffin.batch.plan.PhysicalNode;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Misc;

/**
 * The physical node of the candidate predicate of a latest read through the index, which the source of each driver
 * of the read's segment evaluates: each execution builds one for each driver. The scan declares the candidate
 * predicate's sub-queries before the drivers build it.
 */
public final class PhysicalLatestPredicate extends PhysicalNode<BatchLatestPredicate> {
    private final OutputSchema input;
    private final boolean isByRow;
    private final RecordMetadata metadata;
    // see BatchLatestPredicate
    private final boolean observesInput;
    private final BoundExpression predicate;

    private PhysicalLatestPredicate(ExpressionPlanData planData, BoundExpression predicate, boolean observesInput, boolean isByRow, OutputSchema input,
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
    public static PhysicalLatestPredicate of(BoundExpression predicate, OutputSchema input, RecordMetadata metadata, ExecutionScope scope) throws SqlException {
        final ExpressionPlanData planData = new ExpressionPlanData();
        try {
            if (SqlExecutionRequirements.requiresLiveWalProgress(predicate)) {
                NativeExpressionLowering.checkBatchRoutes(predicate);
                // no program tells whether the predicate also calls a function that may read any column
                return new PhysicalLatestPredicate(planData, predicate, true, true, input, metadata);
            }
            final boolean observesInput = scope.planProgram(planData, NativePredicate.expressions(predicate), null, input).getBindings().hasServerColumns();
            return new PhysicalLatestPredicate(planData, predicate, observesInput, observesInput || predicate.isVolatile(), input, metadata);
        } catch (Throwable th) {
            Misc.free(planData, th);
            throw th;
        }
    }

    @Override
    protected BatchLatestPredicate build(ExecutionScope scope, int driver) throws SqlException {
        final BatchPredicate evaluated = isByRow
                ? RowPredicate.of(predicate, input, metadata, scope.getFunctionInstantiator(), scope.getExecutionContext())
                : NativePredicate.of(predicate, input, scope);
        return new BatchLatestPredicate(evaluated, predicate, observesInput, input, metadata);
    }
}
