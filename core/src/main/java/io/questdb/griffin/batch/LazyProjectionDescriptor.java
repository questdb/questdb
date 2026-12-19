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

import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link BatchLazyProjection} over rows of {@code input}: its steps bottom up, each a projection,
 * which becomes a level unless it passes the level below on unchanged, or a filter over the level below it, and what
 * the build of the plan's first execution found out as the plan was described, the output metadata and the overloads
 * its kernels select. Each execution builds the levels' functions and the filters' predicates again.
 */
final class LazyProjectionDescriptor extends OperatorDescriptor<BatchLazyProjection> {
    private final boolean emitOneRow;
    private final RecordMetadata input;
    // the output's readers compute the projection from the input rows, see BatchLazyProjection#deferOutput
    private final boolean isDeferringOutput;
    // the computed values of the first level compute once a row
    private final boolean isMemoized;
    private final boolean isOpenWaiting;
    private final ObjList<LogicalPlan> steps;
    private RecordMetadata metadata;
    // told of each step the first build evaluates, once it built the step, or null
    private @Nullable StepObserver observer;

    /**
     * {@code steps}: the projections and filters bottom up, each a {@link ProjectPlan} or a {@link FilterPlan}.
     * {@code emitOneRow} and {@code isOpenWaiting}: see {@link BatchLazyProjection}. {@code observer}: told of each step
     * the first build evaluates, once it built the step, or null.
     */
    LazyProjectionDescriptor(ObjList<LogicalPlan> steps, RecordMetadata input, boolean isMemoized, boolean emitOneRow, boolean isOpenWaiting,
                             boolean isDeferringOutput, @Nullable StepObserver observer) {
        super(null);
        this.observer = observer;
        this.steps = steps;
        this.input = input;
        this.isMemoized = isMemoized;
        this.emitOneRow = emitOneRow;
        this.isOpenWaiting = isOpenWaiting;
        this.isDeferringOutput = isDeferringOutput;
    }

    @Override
    boolean hasDeferredProjection(boolean hasDeferredInput) {
        return isDeferringOutput;
    }

    RecordMetadata getMetadata() {
        return metadata;
    }

    @Override
    BatchLazyProjection build(ExecutionScope scope, int driver) throws SqlException {
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        final ObjList<BatchLazyProjection.Level> levels = new ObjList<>(steps.size());
        final ObjList<Function> predicates = new ObjList<>();
        final IntList predicateLevels = new IntList();
        final ObjList<MemoizerFunction> memoizers = new ObjList<>();
        BatchLazyProjection projection = null;
        try {
            RecordMetadata columns = input;
            for (int i = 0, n = steps.size(); i < n; i++) {
                final LogicalPlan step = steps.getQuick(i);
                if (step instanceof ProjectPlan project) {
                    if (levels.size() > 0 && BatchOperatorLowering.isElided(project, columns)) {
                        continue;
                    }
                    columns = BatchOperatorLowering.lazyLevel(project, levels, memoizers, columns, isMemoized, instantiator, context);
                } else {
                    final FilterPlan filter = (FilterPlan) step;
                    predicates.add(BatchExpression.recordFunction(filter.getPredicate(), filter.getChild().getOutput(), columns, instantiator, context, memoizers));
                    predicateLevels.add(levels.size() - 1);
                }
                if (observer != null) {
                    observer.onStep(step);
                }
            }
            if (levels.size() == 0) {
                final ObjList<Function> functions = new ObjList<>(columns.getColumnCount());
                final IntList indexes = new IntList(columns.getColumnCount());
                for (int i = 0, n = columns.getColumnCount(); i < n; i++) {
                    functions.add(FunctionResolver.createColumn(0, i, columns));
                    indexes.add(i);
                }
                levels.add(new BatchLazyProjection.Level(columns, functions, indexes, false));
            }
            projection = new BatchLazyProjection(levels, predicates, predicateLevels, memoizers, emitOneRow, isOpenWaiting);
            if (isDeferringOutput) {
                projection.deferOutput(input);
            }
            if (!isDescribed()) {
                metadata = columns;
            }
            return projection;
        } catch (Throwable th) {
            if (projection != null) {
                Misc.free(projection, th);
            } else {
                for (int i = 0, n = levels.size(); i < n; i++) {
                    Misc.freeObjList(levels.getQuick(i).getFunctions(), th);
                }
                Misc.freeObjList(predicates, th);
            }
            throw th;
        }
    }

    @Override
    void learn(BatchLazyProjection first) {
        super.learn(first);
        observer = null;
    }

    /**
     * Told of each step of the projection that its build evaluates, once it built the step.
     */
    @FunctionalInterface
    interface StepObserver {
        void onStep(LogicalPlan step);
    }
}
