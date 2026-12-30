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

package io.questdb.griffin.batch.expr;

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.RekeyedSymbols;
import io.questdb.griffin.batch.plan.BatchOperatorLowering;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.plan.PlanMetadata;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.codegen.ProjectionScope;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link BatchLazyProjection} over rows of {@code input}: its steps bottom up, each a projection,
 * which becomes a level unless it passes the level below on unchanged, or a filter over the level below it, and the
 * columns of each level, which the planner lays out from the steps. Each execution builds the levels' functions and the
 * filters' predicates again.
 */
public final class PhysicalLazyProjection extends PhysicalOperator<BatchOperator> {
    private final boolean emitOneRow;
    private final RecordMetadata input;
    // the output's readers compute the projection from the input rows, see BatchLazyProjection#deferOutput
    private final boolean isDeferringOutput;
    // the computed values of the first level compute once a row
    private final boolean isMemoized;
    private final boolean isOpenWaiting;
    // the columns of each level, bottom up
    private final ObjList<LevelLayout> levels = new ObjList<>();
    private final RecordMetadata metadata;
    // the steps the projection evaluates, without the projections that pass the level below on unchanged
    private final ObjList<LogicalPlan> steps;

    /**
     * {@code steps}: the projections and filters bottom up, each a {@link ProjectPlan} or a {@link FilterPlan}.
     * {@code emitOneRow} and {@code isOpenWaiting}: see {@link BatchLazyProjection}. {@code observer}: told of each step
     * the projection evaluates, as the planner lays the steps out, or null.
     */
    public PhysicalLazyProjection(ObjList<LogicalPlan> steps, RecordMetadata input, boolean isMemoized, boolean emitOneRow, boolean isOpenWaiting,
                                  boolean isDeferringOutput, @Nullable StepObserver observer) throws SqlException {
        super(BatchLazyProjection.traits(hasFilter(steps)));
        checkRoutes(steps);
        this.steps = new ObjList<>(steps.size());
        this.input = input;
        this.isMemoized = isMemoized;
        this.emitOneRow = emitOneRow;
        this.isOpenWaiting = isOpenWaiting;
        this.isDeferringOutput = isDeferringOutput;
        this.metadata = layOut(steps, observer);
    }

    private static void checkRoutes(ObjList<LogicalPlan> steps) throws SqlException {
        for (int i = 0, n = steps.size(); i < n; i++) {
            final LogicalPlan step = steps.getQuick(i);
            if (step instanceof ProjectPlan project) {
                final ObjList<BoundExpression> expressions = project.getExpressions();
                for (int j = 0, m = expressions.size(); j < m; j++) {
                    NativeExpressionLowering.checkBatchRoutes(expressions.getQuick(j));
                }
            } else if (step instanceof FilterPlan filter) {
                NativeExpressionLowering.checkBatchRoutes(filter.getPredicate());
            }
        }
    }

    private static boolean hasFilter(ObjList<LogicalPlan> steps) {
        for (int i = 0, n = steps.size(); i < n; i++) {
            if (steps.getQuick(i) instanceof FilterPlan) {
                return true;
            }
        }
        return false;
    }

    /**
     * Lays out the levels of the projection over its input, whose columns the top level puts out, and tells
     * {@code observer} of each step the projection evaluates.
     */
    private RecordMetadata layOut(ObjList<LogicalPlan> described, @Nullable StepObserver observer) {
        RecordMetadata columns = input;
        for (int i = 0, n = described.size(); i < n; i++) {
            final LogicalPlan step = described.getQuick(i);
            if (step instanceof ProjectPlan project) {
                final LevelLayout below = levels.size() > 0 ? levels.getLast() : null;
                if (below != null && BatchOperatorLowering.isElided(project, columns)) {
                    continue;
                }
                final IntList belowIndexes = new IntList(project.getExpressions().size());
                columns = BatchOperatorLowering.projectionLayout(project, columns, belowIndexes);
                IntList inputIndexes = belowIndexes;
                if (below != null) {
                    inputIndexes = new IntList(belowIndexes.size());
                    for (int j = 0, m = belowIndexes.size(); j < m; j++) {
                        final int index = belowIndexes.getQuick(j);
                        inputIndexes.add(index >= 0 ? below.inputIndexes.getQuick(index) : -1);
                    }
                }
                levels.add(new LevelLayout(columns, belowIndexes, inputIndexes, BatchOperatorLowering.isReferencing(project)));
            }
            steps.add(step);
            if (observer != null) {
                observer.onStep(step);
            }
        }
        return columns;
    }

    /**
     * Builds the functions of the columns of a level that computes {@code project} over rows of {@code base}. The
     * computed values of a level compute once a row with {@code isMemoized}, and those of a level whose columns read one
     * another always.
     */
    private static BatchLazyProjection.Level newLevel(ProjectPlan project, LevelLayout layout, RecordMetadata base, boolean isMemoized,
                                                      ObjList<MemoizerFunction> memoizers, @Nullable ObjList<Function> waitingFunctions,
                                                      FunctionInstantiator instantiator, SqlExecutionContext context)
            throws SqlException {
        final int count = project.getExpressions().size();
        OutputSchema schema = project.getChild().getOutput();
        RecordMetadata row = base;
        int slotCount = 0;
        if (layout.isReferencing) {
            // the columns of the level, which its expressions read too, come before those of the level below
            final ProjectionScope scope = new ProjectionScope();
            scope.of(project, base);
            schema = scope.schema;
            row = scope.metadata;
            slotCount = count;
        }
        final ObjList<Function> functions = new ObjList<>(count);
        try {
            for (int i = 0; i < count; i++) {
                final BoundExpression expression = project.getExpressions().getQuick(i);
                final int index = layout.belowIndexes.getQuick(i);
                if (index >= 0) {
                    functions.add(FunctionResolver.createColumn(expression.getPosition(), slotCount + index, row));
                    continue;
                }
                Function function = instantiator.instantiateBatchExpression(expression, schema, row, context, memoizers, waitingFunctions);
                assert (expression instanceof FunctionExpression call
                        && call.getOverload().getImplementation() instanceof HostFunctionFactory
                        && ColumnType.tagOf(expression.getDataType()) == ColumnType.RECORD
                        && layout.metadata.getMetadata(i) == null)
                        || PlanMetadata.hasFieldsOf(layout.metadata, i, function)
                        : "lazy projection built other columns than it declares";
                functions.add(RekeyedSymbols.wrapDynamic(expression, function));
            }
        } catch (Throwable th) {
            Misc.freeObjList(functions, th);
            throw th;
        }
        if (isMemoized || layout.isReferencing) {
            for (int i = 0; i < count; i++) {
                final MemoizerFunction memoizer = layout.belowIndexes.getQuick(i) < 0 ? MemoizerFunction.newInstance(functions.getQuick(i)) : null;
                if (memoizer != null) {
                    functions.setQuick(i, memoizer);
                    memoizers.add(memoizer);
                }
            }
        }
        return new BatchLazyProjection.Level(layout.metadata, functions, layout.inputIndexes, layout.isReferencing);
    }

    @Override
    public boolean hasDeferredProjection(boolean hasDeferredInput) {
        return isDeferringOutput;
    }

    public RecordMetadata getMetadata() {
        return metadata;
    }

    @Override
    protected BatchLazyProjection build(ExecutionScope scope, int driver) throws SqlException {
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        final ObjList<BatchLazyProjection.Level> built = new ObjList<>(steps.size());
        final ObjList<Function> predicates = new ObjList<>();
        final IntList predicateLevels = new IntList();
        final ObjList<MemoizerFunction> memoizers = new ObjList<>();
        final ObjList<Function> waitingFunctions = isOpenWaiting ? new ObjList<>() : null;
        BatchLazyProjection projection = null;
        try {
            RecordMetadata columns = input;
            for (int i = 0, n = steps.size(); i < n; i++) {
                final LogicalPlan step = steps.getQuick(i);
                if (step instanceof ProjectPlan project) {
                    final LevelLayout layout = levels.getQuick(built.size());
                    built.add(newLevel(project, layout, columns, isMemoized && built.size() == 0, memoizers, waitingFunctions, instantiator, context));
                    columns = layout.metadata;
                } else {
                    final FilterPlan filter = (FilterPlan) step;
                    predicates.add(instantiator.instantiateBatchExpression(filter.getPredicate(), filter.getChild().getOutput(), columns, context, memoizers, waitingFunctions));
                    predicateLevels.add(built.size() - 1);
                }
            }
            if (built.size() == 0) {
                final ObjList<Function> functions = new ObjList<>(columns.getColumnCount());
                final IntList indexes = new IntList(columns.getColumnCount());
                for (int i = 0, n = columns.getColumnCount(); i < n; i++) {
                    functions.add(FunctionResolver.createColumn(0, i, columns));
                    indexes.add(i);
                }
                built.add(new BatchLazyProjection.Level(columns, functions, indexes, false));
            }
            projection = new BatchLazyProjection(
                    built,
                    predicates,
                    predicateLevels,
                    memoizers,
                    emitOneRow,
                    isOpenWaiting,
                    waitingFunctions != null && waitingFunctions.size() > 0 ? waitingFunctions : null
            );
            if (isDeferringOutput) {
                projection.deferOutput(input);
            } else if (!emitOneRow) {
                projection.followDemand();
            }
            return projection;
        } catch (Throwable th) {
            if (projection != null) {
                Misc.free(projection, th);
            } else {
                for (int i = 0, n = built.size(); i < n; i++) {
                    Misc.freeObjList(built.getQuick(i).getFunctions(), th);
                }
                Misc.freeObjList(predicates, th);
            }
            throw th;
        }
    }

    /**
     * Told of each step of the projection that it evaluates, as the planner lays the steps out.
     */
    @FunctionalInterface
    public interface StepObserver {
        void onStep(LogicalPlan step);
    }

    /**
     * The columns of a level: their metadata, the column of the level below and of the projection's input that each
     * passes on, or -1 for a computed column. {@code isReferencing}: a column of the level reads another one.
     */
    private record LevelLayout(RecordMetadata metadata, IntList belowIndexes, IntList inputIndexes,
                               boolean isReferencing) {
    }
}
