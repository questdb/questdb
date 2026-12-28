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

import io.questdb.griffin.batch.expr.NativeExpressionLowering;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalSegmentRows;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/**
 * The description of a {@link GuardedInput}, of a {@code GuardedReadPlan}: its two reads and the guard that chooses
 * between them.
 */
public final class PhysicalGuardedInput extends PhysicalEitherInput {
    private final int drivers;
    private final BoundExpression guard;
    private final boolean isGuardWaiting;

    /**
     * The rows of {@code filtered} or {@code unfiltered}, on {@code drivers} drivers, by the value of {@code guard}, which
     * reads no row. Takes both.
     */
    public PhysicalGuardedInput(PhysicalSegmentRows filtered, PhysicalSegmentRows unfiltered, BoundExpression guard, int drivers) throws SqlException {
        super(filtered, unfiltered);
        try {
            NativeExpressionLowering.checkBatchRoutes(guard);
        } catch (Throwable th) {
            Misc.free(filtered, th);
            Misc.free(unfiltered, th);
            throw th;
        }
        this.guard = guard;
        this.isGuardWaiting = BatchOpen.canSuspend(guard, null);
        this.drivers = drivers;
    }

    @Override
    public void addTo(PipelineGraph graph, int reader, boolean isCollected) {
        graph.addOptional(first, reader);
        graph.addOptional(second, reader);
    }

    @Override
    protected SegmentInput build(ExecutionScope scope, SegmentRows filtered, SegmentRows unfiltered) throws SqlException {
        final Function guardFn = scope.getFunctionInstantiator().instantiateBatchExpression(
                guard, new OutputSchema(), null, scope.getExecutionContext(), isGuardWaiting ? new ObjList<>() : null);
        try {
            return new GuardedInput(filtered, unfiltered, guardFn, isGuardWaiting);
        } catch (Throwable th) {
            Misc.free(guardFn, th);
            throw th;
        }
    }

    @Override
    public boolean countsRows() {
        return first.countsRows() && second.countsRows();
    }

    /**
     * What EXPLAIN shows of the read: its labels over the filtered read, then the other one.
     */
    @Override
    public ExplainNode explain() {
        return explainOver(first.explain(), second.explain(), drivers);
    }

    @Override
    public boolean fixMorsels() {
        return first.getInput().fixMorsels() && second.getInput().fixMorsels();
    }
}
