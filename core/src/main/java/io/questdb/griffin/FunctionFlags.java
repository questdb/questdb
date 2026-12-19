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

package io.questdb.griffin;

import io.questdb.cairo.sql.Function;
import io.questdb.griffin.engine.functions.DeferredScalarBooleanFunction;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.groupby.HashJoinGroupByAggregates;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.griffin.plan.logical.BoundExpression;

/**
 * Reads the {@link BoundExpression} flags off a built {@link Function}. The binder records the flags of a call without
 * building it; the layers that build functions read the flags of what they built, to fold a constant call and to check,
 * under plan paranoia, that a built function agrees with the call it was built for.
 */
public final class FunctionFlags {

    private FunctionFlags() {
    }

    /**
     * The flags of a bound expression whose function is {@code function}.
     */
    public static int of(Function function) {
        return (function.isConstant() ? BoundExpression.CONSTANT : 0)
                | (function.isRuntimeConstant() ? BoundExpression.RUNTIME_CONSTANT : 0)
                | (function.isNonDeterministic() ? BoundExpression.NON_DETERMINISTIC : 0)
                | (function.isStableWithinExecution() ? BoundExpression.STABLE_WITHIN_EXECUTION : 0)
                | (function.isRandom() ? BoundExpression.RANDOM : 0)
                | (function instanceof DeferredScalarBooleanFunction.Scalar ? BoundExpression.SCALAR_SUBQUERY : 0)
                | (function.supportsRandomAccess() ? 0 : BoundExpression.NO_RANDOM_ACCESS)
                | (function instanceof WindowFunction window ? windowFlags(window) : 0)
                | (function.supportsParallelism() ? 0 : BoundExpression.NO_PARALLELISM)
                | (function instanceof GroupByFunction aggregate ? aggregateFlags(aggregate) : 0);
    }

    private static int aggregateFlags(GroupByFunction aggregate) {
        final int order = switch (aggregate.getAccumulationOrder()) {
            case ANY -> 0;
            case PER_GROUP -> BoundExpression.ORDER_SENSITIVE_MERGE;
            case INPUT -> BoundExpression.ORDER_SENSITIVE_ACCUMULATION;
        };
        return order
                | (aggregate.isEarlyExitSupported() ? BoundExpression.EARLY_EXIT : 0)
                | (aggregate.isAscendingTimestampRequired() ? BoundExpression.ASCENDING_TIMESTAMP : 0)
                | (aggregate.isTimestampArgumentRequired() ? BoundExpression.TIMESTAMP_ARGUMENT : 0)
                | (aggregate.isStateSelfContained() ? BoundExpression.SELF_CONTAINED_STATE : 0)
                | (aggregate.isScalar() ? BoundExpression.SCALAR_STATE : 0)
                | (aggregate.supportsBatchComputation() ? BoundExpression.BATCH_COMPUTATION : 0)
                | (HashJoinGroupByAggregates.isFusible(aggregate) ? BoundExpression.HASH_JOIN_FUSIBLE : 0)
                | staticSymbolTableFlag(aggregate);
    }

    private static int staticSymbolTableFlag(Function function) {
        return function instanceof SymbolFunction symbol && symbol.isSymbolTableStatic() ? BoundExpression.STATIC_SYMBOL_TABLE : 0;
    }

    private static int windowFlags(WindowFunction window) {
        return (window.getPassCount() != WindowFunction.ZERO_PASS ? BoundExpression.MULTI_PASS : 0)
                | (window.isRowSelecting() ? BoundExpression.ROW_SELECTING : 0)
                | staticSymbolTableFlag(window);
    }
}
