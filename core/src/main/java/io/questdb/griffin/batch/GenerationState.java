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

import io.questdb.cairo.TableToken;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The state of one generation, which the planners share: the facts of the plan's root, fixed before the planners
 * describe a node, what they record of the plan as they describe it, and the scope of the plan's first execution, which
 * they describe the plan in.
 */
final class GenerationState {
    // Owned by the plan once published. Each generation starts a fresh list.
    ObjList<Handle<TableScan>> adaptiveIndexes;
    final ObjList<LogicalPlan> chain = new ObjList<>();
    // First stage of the subplan currently being lowered.
    int chainBase;
    // the assignments of the UPDATE, see BatchPlanGenerator#update, or null
    @Nullable UpdateAssignments assignments;
    // the stage whose rows are the result, whose projection the result computes as it reads each row, or null
    @Nullable LogicalPlan deferredResultStage;
    // the plan or one of its sub-queries runs a JIT-compiled filter
    boolean hasCompiledFilter;
    // the plan or one of its sub-queries reads data other than tables
    boolean hasExternalDataSource;
    // the scan that keeps the row ids the result reports, or null
    @Nullable ScanPlan requiredRowIdScan;
    // the SET of the UPDATE computes a value that varies by evaluation
    private boolean hasUnstableUpdateSet;
    private Parallelism parallelism;
    private ExecutionScope scope;
    // the table the UPDATE writes, whose filters compile only under WAL application, or null
    private @Nullable TableToken updateTable;

    /**
     * Starts the build of an execution in {@code scope}, which the state owns until {@link #end}.
     */
    void begin(ExecutionScope scope) {
        clear();
        this.scope = scope;
    }

    SqlExecutionContext context() {
        return scope.getExecutionContext();
    }

    void end() {
        clear();
    }

    /**
     * The table the UPDATE that the generation describes writes, or null.
     */
    @Nullable TableToken getUpdateTable() {
        return updateTable;
    }

    /**
     * Whether the SET of the UPDATE that the generation describes computes a value that varies by evaluation.
     */
    boolean hasUnstableUpdateSet() {
        return hasUnstableUpdateSet;
    }

    Parallelism parallelism() {
        return parallelism;
    }

    /**
     * Starts the description of a plan, of the UPDATE that assigns {@code set} over the rows of {@code updated} unless
     * null.
     */
    void plan(Parallelism parallelism, @Nullable ProjectPlan set, @Nullable ScanPlan updated) {
        this.parallelism = parallelism;
        adaptiveIndexes = new ObjList<>();
        chain.clear();
        hasUnstableUpdateSet = set != null && PlanRules.firstUnstable(set.getExpressions()) != null;
        updateTable = updated != null ? updated.getTableToken() : null;
    }

    ExecutionScope scope() {
        return scope;
    }

    private void clear() {
        adaptiveIndexes = null;
        assignments = null;
        chain.clear();
        deferredResultStage = null;
        hasCompiledFilter = false;
        hasExternalDataSource = false;
        hasUnstableUpdateSet = false;
        parallelism = null;
        requiredRowIdScan = null;
        scope = null;
        updateTable = null;
    }
}
