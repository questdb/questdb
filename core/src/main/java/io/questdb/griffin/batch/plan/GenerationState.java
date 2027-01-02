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

package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.expr.SharedDictionaries;
import io.questdb.griffin.batch.join.BuildRowNumbers;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.TableToken;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.std.Misc;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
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
    // the first stage of the chain above the rows being lowered that their consumer's demand can pass: that of the subplan,
    // or of the plan above the joins that drive by those rows
    int demandBase;
    // the assignments of the UPDATE, see BatchPlanGenerator#update, or null
    @Nullable UpdateAssignments assignments;
    // the stage whose rows are the result, whose projection the result computes as it reads each row, or null
    @Nullable LogicalPlan deferredResultStage;
    // the plan or one of its sub-queries reads data other than tables
    boolean hasExternalDataSource;
    // the scan that keeps the row ids the result reports, or null
    @Nullable ScanPlan requiredRowIdScan;
    // plan-scoped dynamic runtime filter registry, or null when no runtime filters are planned
    @Nullable RuntimeFilterRegistry runtimeFilters;
    // memoized JoinStepRules.hasObservedDrivingPlan results for the plan being generated (0=false, 1=true)
    final ObjIntHashMap<LogicalPlan> observedDrivingPlans = new ObjIntHashMap<>();
    // ordered UNION ALL roots already proven ineligible for PhysicalParallelMerge in this generation
    final ObjHashSet<SetOperationPlan> parallelMergeDeclined = new ObjHashSet<>();
    // by GROUP BY above a join, and by projection between them, the numbers that end the rows it reads
    final ObjObjHashMap<LogicalPlan, BuildRowNumbers> rowNumbers = new ObjObjHashMap<>();
    // the drivers of a join read the rows of the subplan being lowered, see BatchPlanGenerator#fansOut
    boolean isReadInDrivers;
    // by filter that drivers and one driver evaluate, the filter that is left to the one, see BatchPlanGenerator#serialFilter
    final ObjObjHashMap<LogicalPlan, FilterPlan> serialFilters = new ObjObjHashMap<>();
    // by UNION, the dictionaries of the SYMBOL columns it carries, see BatchSetPlanner#dictionaries
    final ObjObjHashMap<LogicalPlan, ObjList<Handle<SharedDictionaries.Common>>> unionDictionaries = new ObjObjHashMap<>();
    // the SET of the UPDATE computes a value that varies by evaluation
    private boolean hasUnstableUpdateSet;
    private Parallelism parallelism;
    private ExecutionScope scope;
    // the table the UPDATE writes, or null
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

    boolean hasLevel4RuntimeFilters(LogicalPlan plan) {
        return runtimeFilters != null && runtimeFilters.hasLevel4Targets(plan);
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
        observedDrivingPlans.clear();
        parallelMergeDeclined.clear();
        hasUnstableUpdateSet = set != null && PlanRules.firstUnstable(set.getExpressions()) != null;
        updateTable = updated != null ? updated.getTableToken() : null;
    }

    ExecutionScope scope() {
        return scope;
    }

    private void clear() {
        adaptiveIndexes = null;
        final UpdateAssignments ownedAssignments = assignments;
        assignments = null;
        chain.clear();
        deferredResultStage = null;
        hasExternalDataSource = false;
        hasUnstableUpdateSet = false;
        observedDrivingPlans.clear();
        parallelMergeDeclined.clear();
        parallelism = null;
        requiredRowIdScan = null;
        rowNumbers.clear();
        runtimeFilters = null;
        scope = null;
        serialFilters.clear();
        unionDictionaries.clear();
        updateTable = null;
        Misc.free(ownedAssignments);
    }
}
