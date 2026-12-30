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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;

/**
 * The slave of a WINDOW JOIN step, as the planner describes it: a build of its rows, or the table that they are of, of which
 * each driver reads the slices that the windows of its master rows hold.
 */
public sealed interface WindowSide extends QuietCloseable {

    /**
     * What EXPLAIN shows of the side of a join that {@code workers} drivers run, or 0 where its labels show their own. The
     * drivers read a table themselves, and a build has its own.
     */
    ExplainNode explain(int workers);

    /**
     * The side for a driver of the execution of {@code scope}, which the caller owns.
     */
    WindowSlave newSlave(ExecutionScope scope) throws SqlException;

    /**
     * The rows of {@code build}, which the join inputs of the master rows own.
     */
    record Build(PhysicalTimeBuild build) implements WindowSide {

        @Override
        public void close() {
        }

        @Override
        public ExplainNode explain(int workers) {
            return build.explain();
        }

        @Override
        public WindowSlave newSlave(ExecutionScope scope) {
            return scope.get(build.getHandle()).newReader();
        }
    }

    /**
     * The rows of {@code table} that go through {@code stages}, the filter and the projections of the slave, as
     * {@code right} describes them. {@code layout}: what the step reads. The side owns the table and the stages.
     */
    record Slices(TimeSide.Table table, ObjList<PhysicalOperator<?>> stages, TimeRight right,
                  WindowJoinLayout layout) implements WindowSide {

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeObjListBestEffort(null, stages), table));
        }

        @Override
        public ExplainNode explain(int workers) {
            return table.explain(workers);
        }

        @Override
        public WindowSlave newSlave(ExecutionScope scope) throws SqlException {
            final ObjList<BatchOperator> operators = new ObjList<>(stages.size());
            WindowJoinSpec window = null;
            try {
                for (int i = 0, n = stages.size(); i < n; i++) {
                    operators.add(stages.getQuick(i).instantiate(scope));
                }
                window = new WindowJoinSpec(layout, scope);
                return new WindowSlices(table.newReader(scope), operators, right, window, scope.getDriverMemory());
            } catch (Throwable th) {
                Misc.free(window, th);
                Misc.freeObjList(operators, th);
                throw th;
            }
        }
    }
}
