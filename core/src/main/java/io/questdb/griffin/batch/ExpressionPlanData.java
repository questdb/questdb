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

import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import org.jetbrains.annotations.Nullable;

/**
 * What a described expression reads as it compiles, besides its plan nodes: the overloads its kernels select, the cast
 * of an argument or the equality of a CASE key with a value. The first build of the descriptor records them, and every
 * later build reads them, so that an instantiation selects no overload. The calls are plan data: the plan freezes them
 * when its generation publishes it, see {@link BatchPlan}, and executions then read them concurrently. A build compiles
 * its expressions inside the scope it enters the data with, see {@link ExecutionScope#enter}, which also carries the
 * {@link ScalarCopies} the drivers of one stage of an execution share.
 */
public final class ExpressionPlanData {
    static final int CAST = 0;
    static final int EQUALITY = 1;
    // null before the first selection: most descriptors select none
    private @Nullable ObjList<Selected> selections;
    private boolean isFrozen;

    /**
     * The call the build that described the expression selected for {@code argument} at {@code type}, of {@code kind},
     * or null.
     */
    @Nullable FunctionExpression find(BoundExpression argument, int type, int kind) {
        if (selections != null) {
            for (int i = 0, n = selections.size(); i < n; i++) {
                final Selected selected = selections.getQuick(i);
                if (selected.argument == argument && selected.type == type && selected.kind == kind) {
                    return selected.call;
                }
            }
        }
        return null;
    }

    /**
     * Ends the recording: the plan that holds the data is published, and builds on several threads read it.
     */
    void freeze() {
        isFrozen = true;
    }

    boolean isFrozen() {
        return isFrozen;
    }

    /**
     * Records {@code call}, the overload a build selected for {@code argument} at {@code type}, of {@code kind}: only a
     * build of the plan's generation selects one, which no other build reads concurrently.
     */
    void record(BoundExpression argument, int type, int kind, FunctionExpression call) {
        assert !isFrozen : "an execution of a published plan selected an overload its generation did not record";
        if (!isFrozen) {
            if (selections == null) {
                selections = new ObjList<>();
            }
            selections.add(new Selected(argument, type, kind, call));
        }
    }

    @FunctionalInterface
    interface Selection {
        FunctionExpression select() throws SqlException;
    }

    private record Selected(BoundExpression argument, int type, int kind, FunctionExpression call) {
    }

    /**
     * The scalar sub-query results of one stage of an execution as the build of one of its drivers shares them, see
     * {@link ScalarResults}.
     */
    public static final class ScalarCopies {
        private final int driver;
        private final ScalarResults results;

        ScalarCopies(ScalarResults results, int driver) {
            this.results = results;
            this.driver = driver;
        }

        /** The result of {@code call} that {@code cursor}, the driver's cursor of the call, shares. */
        BatchScalarCursor.Shared share(FunctionExpression call, BatchScalarCursor cursor) {
            BatchScalarCursor.Shared shared = results.results.get(call);
            if (shared == null) {
                shared = new BatchScalarCursor.Shared();
                results.results.put(call, shared);
            }
            shared.add(driver, cursor);
            return shared;
        }
    }

    /**
     * The results of the scalar sub-queries the drivers of one stage of an execution share, keyed by the call each
     * driver compiles: the cursor of the first driver, which every execution opens, reads each, whatever the order the
     * execution builds the drivers in.
     */
    public static final class ScalarResults {
        private final ObjObjHashMap<FunctionExpression, BatchScalarCursor.Shared> results = new ObjObjHashMap<>();
    }
}
