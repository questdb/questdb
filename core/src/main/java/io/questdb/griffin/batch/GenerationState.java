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

import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;

/** State shared by the planners. The scope owns the operators kept for the first execution. */
final class GenerationState {
    // Owned by the plan once published. Each generation starts a fresh list.
    ObjList<Handle<TableScan>> adaptiveIndexes;
    final ObjList<LogicalPlan> chain = new ObjList<>();
    // First stage of the subplan currently being lowered.
    int chainBase;
    private Parallelism parallelism;
    private ExecutionScope scope;

    /**
     * Starts the build of an execution in {@code scope}, which the state owns until {@link #end}.
     */
    void begin(ExecutionScope scope) {
        this.scope = scope;
    }

    SqlExecutionContext context() {
        return scope.getExecutionContext();
    }

    void end() {
        final ExecutionScope completed = scope;
        scope = null;
        parallelism = null;
        adaptiveIndexes = null;
        Misc.free(completed);
    }

    Parallelism parallelism() {
        return parallelism;
    }

    void plan(Parallelism parallelism) {
        this.parallelism = parallelism;
        adaptiveIndexes = new ObjList<>();
    }

    ExecutionScope scope() {
        return scope;
    }
}
