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

package io.questdb.griffin.batch.expr;

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * Immutable physical operator for {@link BatchMatchedProjection}: holds the pre-planned right-side
 * {@link ExpressionPlanData} and column mapping so each driver instantiates an independent
 * {@link BatchMatchedProjection} without re-planning.
 */
public final class PhysicalMatchedProjection extends PhysicalOperator<BatchOperator> {
    private final ObjList<BoundExpression> computed;
    private final IntList computedExprIndex;
    private final IntList computedTypes;
    private final int masterColumnCount;
    private final int matchTsColumnIndex;
    private final int scanColumnCount;
    private final OutputSchema scanSchema;
    private final IntList slavePassColumns;

    private PhysicalMatchedProjection(
            ExpressionPlanData planData,
            BatchTraits traits,
            int masterColumnCount,
            int scanColumnCount,
            int matchTsColumnIndex,
            IntList slavePassColumns,
            IntList computedExprIndex,
            ObjList<BoundExpression> computed,
            IntList computedTypes,
            OutputSchema scanSchema
    ) {
        super(planData, traits);
        this.masterColumnCount = masterColumnCount;
        this.scanColumnCount = scanColumnCount;
        this.matchTsColumnIndex = matchTsColumnIndex;
        this.slavePassColumns = slavePassColumns;
        this.computedExprIndex = computedExprIndex;
        this.computed = computed;
        this.computedTypes = computedTypes;
        this.scanSchema = scanSchema;
    }

    public static PhysicalMatchedProjection of(
            int masterColumnCount,
            int scanColumnCount,
            int matchTsColumnIndex,
            IntList slavePassColumns,
            IntList computedExprIndex,
            ObjList<BoundExpression> computed,
            IntList computedTypes,
            OutputSchema scanSchema,
            ExecutionScope scope
    ) throws SqlException {
        assert computed.size() > 0 && computed.size() == computedTypes.size();
        final IntList outputInputIndexes = new IntList(masterColumnCount + slavePassColumns.size());
        for (int i = 0; i < masterColumnCount; i++) {
            outputInputIndexes.add(i);
        }
        for (int j = 0, n = slavePassColumns.size(); j < n; j++) {
            outputInputIndexes.add(slavePassColumns.getQuick(j));
        }
        final ExpressionPlanData planData = new ExpressionPlanData();
        try {
            final BatchTraits.Evaluation evaluation = scope.planProgram(planData, computed, computedTypes, null, scanSchema).evaluation();
            final BatchTraits traits = BatchMatchedProjection.traits(outputInputIndexes, computedTypes, evaluation);
            return new PhysicalMatchedProjection(
                    planData,
                    traits,
                    masterColumnCount,
                    scanColumnCount,
                    matchTsColumnIndex,
                    slavePassColumns,
                    computedExprIndex,
                    computed,
                    computedTypes,
                    scanSchema
            );
        } catch (Throwable th) {
            Misc.free(planData, th);
            throw th;
        }
    }

    @Override
    protected BatchMatchedProjection build(ExecutionScope scope, int driver) throws SqlException {
        final NativeExpressionState state = NativeExpression.newState(
                computed,
                computedTypes,
                null,
                scanSchema,
                scope.getFunctionInstantiator(),
                scope.getExecutionContext(),
                scope.getDriverMemory()
        );
        return new BatchMatchedProjection(
                masterColumnCount,
                scanColumnCount,
                matchTsColumnIndex,
                slavePassColumns,
                computedExprIndex,
                computedTypes,
                state,
                traits()
        );
    }
}
