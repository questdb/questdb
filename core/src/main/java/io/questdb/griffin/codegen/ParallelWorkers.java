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

package io.questdb.griffin.codegen;

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.table.AsyncFilterResources;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Shared helpers for parallel worker function cloning and stolen filter preparation in codegen.
 */
final class ParallelWorkers {

    private ParallelWorkers() {
    }

    static @Nullable ObjList<ObjList<GroupByFunction>> cloneAggregates(
            FunctionInstantiator instantiator,
            ObjList<FunctionExpression> aggregates,
            OutputSchema scope,
            RecordMetadata metadata,
            ObjList<GroupByFunction> owners,
            int workerCount,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (workerCount <= 0) {
            return null;
        }
        return instantiator.instantiateWorkerAggregates(aggregates, scope, metadata, owners, workerCount, executionContext);
    }

    static @Nullable ObjList<ObjList<Function>> cloneComputedKeys(
            GenerationFrame frame,
            AggregatePlan plan,
            ObjList<Function> keyFunctions,
            RecordMetadata inputMetadata,
            FunctionInstantiator instantiator,
            int workerCount,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (workerCount <= 0) {
            return null;
        }
        final ObjList<BoundExpression> keys = plan.getGroupingExpressions();
        final ObjList<BoundExpression> functionKeys = frame.expressions;
        functionKeys.clear();
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (!LogicalPlans.isColumnKey(plan, keys.getQuick(i))) {
                functionKeys.add(keys.getQuick(i));
            }
        }
        return instantiator.instantiateWorkerFunctions(
                functionKeys,
                plan.getChild().getOutput(),
                inputMetadata,
                keyFunctions,
                workerCount,
                executionContext
        );
    }

    static @Nullable ObjList<Function> cloneFunction(
            FunctionInstantiator instantiator,
            @Nullable BoundExpression expression,
            OutputSchema scope,
            RecordMetadata metadata,
            @Nullable Function owner,
            int workerCount,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (owner == null || workerCount <= 0) {
            return null;
        }
        return instantiator.instantiateWorkers(expression, scope, metadata, owner, workerCount, executionContext);
    }

    static int count(SqlExecutionContext executionContext) {
        return executionContext.getSharedQueryWorkerCount();
    }

    static AsyncFilterResources prepareFilter(
            GenerationFrame frame,
            FilterFactoryGenerator filterGenerator,
            @Nullable PreparedFilter stolen,
            RecordCursorFactory base,
            boolean isParallel,
            int extraColumnIndex,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (!isParallel || stolen == null) {
            return new AsyncFilterResources();
        }
        filterGenerator.prepareParallel(frame, stolen, base, executionContext);
        if (extraColumnIndex >= 0) {
            stolen.getColumns().add(extraColumnIndex);
        }
        return stolen.adopt();
    }
}
