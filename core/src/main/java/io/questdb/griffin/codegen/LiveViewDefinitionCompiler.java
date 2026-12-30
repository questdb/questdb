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

import io.questdb.cairo.lv.BatchLiveViewWindowFactory;
import io.questdb.cairo.lv.LiveViewCompiledPlan;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.plan.BatchPlanGenerator;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.Misc;

public final class LiveViewDefinitionCompiler {
    private final SqlCodeGenerator frames;
    private final FunctionInstantiator functionInstantiator;
    private final ProjectionFactoryGenerator projectionGenerator;
    private final ScanFactoryGenerator scanGenerator;
    private final WindowFactoryGenerator windowGenerator;

    LiveViewDefinitionCompiler(SqlCodeGenerator frames, FunctionInstantiator functionInstantiator, ProjectionFactoryGenerator projectionGenerator,
                               ScanFactoryGenerator scanGenerator, WindowFactoryGenerator windowGenerator) {
        this.frames = frames;
        this.functionInstantiator = functionInstantiator;
        this.projectionGenerator = projectionGenerator;
        this.scanGenerator = scanGenerator;
        this.windowGenerator = windowGenerator;
    }

    public RecordCursorFactory bind(LogicalPlan root, SqlExecutionContext context, BatchPlanGenerator generator) throws SqlException {
        return frames.withFrame(root, frame -> bindLiveViewDefinition(frame, root, context, generator));
    }

    private RecordCursorFactory bindLiveViewDefinition(GenerationFrame frame, LogicalPlan root, SqlExecutionContext context,
                                                       BatchPlanGenerator generator) throws SqlException {
        final int position = context.getLiveViewCompilePosition();
        LogicalPlan plan = PlanToFactoryRules.generatedPlan(root);
        while (plan instanceof SortPlan sort && sort.getAlgorithm() == SortPlan.Algorithm.INPUT_ORDER) {
            plan = PlanToFactoryRules.generatedPlan(sort.getChild());
        }
        final ProjectPlan output = plan instanceof ProjectPlan p && PlanToFactoryRules.isPeelableProjection(p) ? p : null;
        final boolean isComputedOutput = output != null && LogicalPlans.isComputedProjection(output);
        final LogicalPlan projected = output == null ? plan : PlanToFactoryRules.generatedPlan(output.getChild());
        final WindowPlan window = PlanToFactoryRules.generatedWindow(projected);
        if (window == null) {
            LogicalPlan child = plan;
            while (child.inputCount() == 1 && !(child instanceof WindowPlan)) {
                child = child.inputAt(0);
            }
            if (child instanceof WindowPlan) {
                final String clause = switch (plan) {
                    case SortPlan _ -> "ORDER BY over a window function";
                    case LimitPlan _ -> "LIMIT over a window function";
                    case AggregatePlan _ -> "GROUP BY over a window function";
                    case DistinctPlan _ -> "DISTINCT over a window function";
                    default -> "this query shape";
                };
                throw SqlException.$(position, "live view select must be a plain windowed scan of the base table; ")
                        .put(clause).put(" is not supported yet");
            }
            throw SqlException.$(position, "live view select must contain at least one window function");
        }
        final RecordCursorFactory base = bindLiveViewInput(frame, window.getChild(), context);
        final BatchLiveViewWindowFactory stage = (BatchLiveViewWindowFactory) windowGenerator.generateWindow(frame, window,
                projected instanceof ProjectPlan p ? p : null, base, context, true);
        try {
            generator.compileLiveViewStages(window, isComputedOutput ? output : null, stage, context);
        } catch (Throwable th) {
            Misc.free(stage, th);
            throw th;
        }
        if (output == null) {
            return stage;
        }
        final RecordCursorFactory projectedFactory = projectionGenerator.generateProjection(frame, output, stage, context);
        return isComputedOutput ? new LiveViewCompiledPlan.BatchOutput(projectedFactory, stage) : projectedFactory;
    }

    private RecordCursorFactory bindLiveViewInput(GenerationFrame frame, LogicalPlan plan, SqlExecutionContext context) throws SqlException {
        if (plan instanceof ProjectPlan project) {
            return projectionGenerator.generateProjection(frame, project, bindLiveViewInput(frame, project.getChild(), context), context);
        }
        if (plan instanceof FilterPlan filter && PlanToFactoryRules.fusedScan(filter) instanceof ScanPlan scan) {
            return scanGenerator.generateFiltered(frame, scan, filter.getPredicate(), null, context);
        }
        if (plan instanceof FilterPlan filter && PlanToFactoryRules.generatedPlan(filter) != filter) {
            return bindLiveViewInput(frame, filter.getChild(), context);
        }
        if (plan instanceof FilterPlan filter && filter.getChild() instanceof ScanPlan scan) {
            final RecordCursorFactory base = scanGenerator.generateScan(frame, scan, context);
            try {
                final Function predicate = functionInstantiator.instantiate(filter.getPredicate(), scan.getOutput(), base.getMetadata(), context);
                return new LiveViewCompiledPlan.Filter(base, predicate);
            } catch (Throwable th) {
                Misc.free(base, th);
                throw th;
            }
        }
        if (plan instanceof ScanPlan scan) {
            return scanGenerator.generateScan(frame, scan, context);
        }
        throw SqlException.$(context.getLiveViewCompilePosition(),
                "live view select must be a simple scan of a single WAL base table; joins, subqueries, GROUP BY, ORDER BY and LIMIT are not supported yet");
    }
}
