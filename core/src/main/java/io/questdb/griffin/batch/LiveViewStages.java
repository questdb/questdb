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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.lv.BatchLiveViewWindowFactory;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.PlanRules.hasWalWait;
import static io.questdb.griffin.batch.PlanRules.isSerial;

/**
 * Builds the stages of a live view on the batch engine, which belong to no plan and build at once: the filter and the
 * projections of the view's base rows for each driver of a read of its applied base, see {@link LiveViewInputProjection},
 * and the projection of its output. It describes each stage once and builds it for each driver from that description,
 * through the scope the generator opens for the stages, as a segment's descriptor builds the stages of its drivers.
 */
final class LiveViewStages {
    private final BatchPlanGenerator generator;
    private final GenerationState state;

    LiveViewStages(BatchPlanGenerator generator) {
        this.generator = generator;
        this.state = generator.state;
    }

    /**
     * Builds the input of the live view's window stage, see {@link LiveViewInputProjection}: the filter and the input
     * projections of its base rows, compiled for each driver of the reads of its applied base. Those run on one driver
     * when the filter or a projection must, see {@link PlanRules#isSerial}, or when the view's refresh has a memory limit of its
     * own, which the batches an ordered gather keeps would count against; otherwise on the drivers the context offers.
     */
    private void compileInput(WindowPlan window, BatchLiveViewWindowFactory stage) throws SqlException {
        LogicalPlan node = window.getChild();
        final ObjList<ProjectPlan> projections = new ObjList<>();
        boolean isSerial = generator.configuration.getLiveViewRefreshMemoryLimitBytes() > 0;
        while (node instanceof ProjectPlan project) {
            isSerial |= isSerial(project.getExpressions()) || hasWalWait(project);
            projections.add(project);
            node = project.getChild();
        }
        final ScanPlan scan = node instanceof ScanPlan leaf ? leaf
                : node instanceof FilterPlan filter && filter.getChild() instanceof ScanPlan leaf ? leaf : null;
        if (scan == null) {
            throw new IllegalStateException("live view input has no base scan");
        }
        final BoundExpression predicate = node instanceof FilterPlan filter && PlanRules.predicateScan(filter) != scan
                ? filter.getPredicate() : scan.getResidual();
        isSerial |= predicate != null && isSerial(predicate);
        RecordCursorFactory base = stage.getBaseFactory();
        while (base.getBaseFactory() != null) {
            base = base.getBaseFactory();
        }
        final RecordMetadata raw = base.getMetadata();
        final RecordMetadata output = stage.getBaseFactory().getMetadata();
        assert scan.getOutput().hasColumnTypesOf(raw);
        assert window.getChild().getOutput().hasColumnTypesOf(output);
        final ObjList<OperatorDescriptor<?>> stages = new ObjList<>(projections.size() + 1);
        try {
            if (predicate != null) {
                stages.add(generator.describeFilter(predicate, null, scan.getOutput(), raw, raw, null, null, null));
            }
            RecordMetadata metadata = raw;
            for (int i = projections.size() - 1; i >= 0; i--) {
                metadata = generator.lowering.lower(projections.getQuick(i), null, null, metadata, stages, null);
            }
        } catch (Throwable th) {
            Misc.freeObjList(stages, th);
            throw th;
        }
        final ObjList<ObjList<BatchOperator>> drivers = instances(stages, isSerial ? 1 : state.scope().getDriverCount());
        stage.setInputProjection(new LiveViewInputProjection(generator.configuration, raw, output, predicate != null, drivers));
    }

    /**
     * Refreshes the live view of {@code window} on kernels when every call has one and a checkpoint codec, see
     * {@link LiveViewWindowKernels#isRouted}; otherwise the view's stage keeps the calls' functions.
     */
    private void compileWindow(WindowPlan window, BatchLiveViewWindowFactory stage) throws SqlException {
        final RecordMetadata input = stage.getBaseFactory().getMetadata();
        if (LiveViewWindowKernels.isRouted(window, input, stage)) {
            stage.setWindowKernels(generator.configuration, LiveViewWindowKernels.compile(generator.configuration, window, input, state.scope()));
            return;
        }
        final BatchTestHooks.CompileObserver observer = state.context().getCairoEngine().getBatchTestHooks().getCompileObserver();
        if (observer != null) {
            for (int i = 0, n = window.getFunctions().size(); i < n; i++) {
                observer.onLegacyWindow();
            }
        }
    }

    /**
     * The operators {@code stages} describe for each of {@code driverCount} drivers, the first driver's those the
     * description built, see {@link Described#describe}. Consumes the descriptors, also on failure.
     */
    private ObjList<ObjList<BatchOperator>> instances(ObjList<OperatorDescriptor<?>> stages, int driverCount) throws SqlException {
        final ObjList<ObjList<BatchOperator>> drivers = new ObjList<>(driverCount);
        try {
            for (int driver = 0; driver < driverCount; driver++) {
                final ObjList<BatchOperator> operators = new ObjList<>(stages.size());
                drivers.add(operators);
                for (int i = 0, n = stages.size(); i < n; i++) {
                    operators.add(stages.getQuick(i).instantiate(state.scope(), driver));
                }
            }
            CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, stages));
            return drivers;
        } catch (Throwable th) {
            BatchRuntime.freeDriverOperators(drivers, th);
            Misc.freeObjList(stages, th);
            throw th;
        }
    }

    /**
     * Builds the stages of a live view, which belong to no plan and build at once in the scope the generator opens for
     * them, see {@link BatchPlanGenerator#compileLiveViewStages}: the input of its window stage, and the projection of
     * its output, if any.
     */
    void compile(WindowPlan window, @Nullable ProjectPlan output, BatchLiveViewWindowFactory stage) throws SqlException {
        try {
            compileInput(window, stage);
        } finally {
            generator.compiledPredicates.clear();
        }
        compileWindow(window, stage);
        if (output != null) {
            final ObjList<OperatorDescriptor<?>> stages = new ObjList<>(1);
            final RecordMetadata metadata = generator.lowering.lower(output, null, null, stage.getMetadata(), stages, null);
            assert stages.size() == 1;
            stage.setOutputProjection(instances(stages, 1).getQuick(0).getQuick(0), metadata);
        }
    }
}
