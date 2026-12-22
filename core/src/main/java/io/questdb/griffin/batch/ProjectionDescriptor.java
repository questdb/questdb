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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.std.BitSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link BatchProjection} over rows of {@code base}: the projection, its output metadata, the input
 * column each output column passes on, and what lowering its computed columns decides, see
 * {@link BatchExpression.Facts}: whether the projection reads ahead and which casts to SYMBOL write their text. Each
 * execution builds the kernels of each driver's projection again.
 */
final class ProjectionDescriptor extends OperatorDescriptor<BatchProjection> {
    private final RecordMetadata base;
    // the input column each output column passes on, -1 for a computed column
    private final IntList inputIndexes;
    // a call can see what an earlier call did, so the kernels are called row by row, see BatchProjection
    private final boolean isRowByRow;
    private final RecordMetadata metadata;
    private final ProjectPlan project;
    // the casts to SYMBOL the projection writes the text of, see #of; null for none
    private final @Nullable BitSet textColumns;

    private ProjectionDescriptor(ExpressionPlanData planData, ProjectPlan project, RecordMetadata base, RecordMetadata metadata,
                                 IntList inputIndexes, boolean canReadAhead, @Nullable BitSet textColumns) {
        super(planData, BatchProjection.traits(metadata, inputIndexes, !inputIndexes.contains(-1), canReadAhead, textColumns));
        this.project = project;
        this.base = base;
        this.metadata = metadata;
        this.inputIndexes = inputIndexes;
        this.textColumns = textColumns;
        this.isRowByRow = PlanRules.firstUnstable(project.getExpressions()) != null;
    }

    /**
     * The projection of {@code project} over rows of {@code base}, whose computed columns the planner lowers in
     * {@code scope}, see {@link ExecutionScope#planColumn}. With {@code isTextResult}, the result feeds a table writer,
     * which reads the text of the casts to SYMBOL the projection computes: legacy's writer reads the text of a cast to
     * SYMBOL, so its dictionary mints no key, and the projection writes the text.
     */
    static ProjectionDescriptor of(ProjectPlan project, RecordMetadata base, boolean isTextResult, ExecutionScope scope) throws SqlException {
        assert !BatchOperatorLowering.isReferencing(project);
        final ObjList<BoundExpression> expressions = project.getExpressions();
        final IntList inputIndexes = new IntList(expressions.size());
        final RecordMetadata metadata = BatchOperatorLowering.projectionLayout(project, base, inputIndexes);
        final ExpressionPlanData planData = new ExpressionPlanData();
        final OutputSchema input = project.getChild().getOutput();
        boolean canReadAhead = true;
        BitSet textColumns = null;
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (inputIndexes.getQuick(i) < 0) {
                final BoundExpression expression = expressions.getQuick(i);
                final BatchExpression.Facts facts = scope.planColumn(planData, expression, input, base);
                // a constant's kernel writes one row, which it can evaluate ahead
                canReadAhead &= (expression.getFunctionFlags() & BoundExpression.CONSTANT) != 0 || facts.canReadAhead();
                if (isTextResult && facts.isSymbolCast() && ColumnType.isSymbol(metadata.getColumnType(i))) {
                    if (textColumns == null) {
                        textColumns = new BitSet();
                    }
                    textColumns.set(i);
                }
            }
        }
        return new ProjectionDescriptor(planData, project, base, metadata, inputIndexes, canReadAhead, textColumns);
    }

    RecordMetadata getMetadata() {
        return metadata;
    }

    @Override
    BatchProjection build(ExecutionScope scope, int driver) throws SqlException {
        // a projection of input columns alone is a selection
        if (!inputIndexes.contains(-1)) {
            return new BatchProjection(metadata, inputIndexes);
        }
        final ObjList<BoundExpression> expressions = project.getExpressions();
        final OutputSchema input = project.getChild().getOutput();
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        final ObjList<BatchExpression> kernels = new ObjList<>(expressions.size());
        try {
            for (int i = 0, n = expressions.size(); i < n; i++) {
                kernels.add(inputIndexes.getQuick(i) < 0 ? BatchExpression.compileColumn(expressions.getQuick(i), input, base, instantiator, context) : null);
            }
            return new BatchProjection(metadata, inputIndexes, kernels, isRowByRow, textColumns);
        } catch (Throwable th) {
            Misc.freeObjList(kernels, th);
            throw th;
        }
    }
}
