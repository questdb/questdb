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
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.join.BuildRowNumbers;
import io.questdb.griffin.batch.plan.BatchOperatorLowering;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.plan.PlanMetadata;
import io.questdb.griffin.batch.plan.PlanRules;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.std.BitSet;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * The description of a projection, a {@link NativeProjection} or, where it computes no column, a {@link BatchProjection}:
 * its output metadata, the input column each output column passes on, and the expressions of the other columns, which one
 * program computes, see {@link ExecutionScope#planProgram}.
 */
public final class PhysicalProjection extends PhysicalOperator<BatchOperator> {
    private final boolean canFailMergeOrder;
    // the expressions of the computed columns, in the order of the columns, and the types they are computed as
    private final ObjList<BoundExpression> computed;
    private final IntList computedTypes;
    private final @Nullable BitSet compactRoots;
    private final OutputSchema input;
    // optional per-output input index for bit-identical order-preserving casts (or null when none exist)
    private final @Nullable IntList identityOrderInputs;
    // the input column each output column passes on, -1 for a computed column
    private final IntList inputIndexes;
    private final RecordMetadata metadata;

    private PhysicalProjection(ExpressionPlanData planData, BatchTraits traits, boolean canFailMergeOrder, ObjList<BoundExpression> computed,
                               IntList computedTypes, @Nullable BitSet compactRoots, OutputSchema input, RecordMetadata metadata,
                               IntList inputIndexes, @Nullable IntList identityOrderInputs) {
        super(planData, traits);
        this.canFailMergeOrder = canFailMergeOrder;
        this.computed = computed;
        this.computedTypes = computedTypes;
        this.compactRoots = compactRoots;
        this.input = input;
        this.metadata = metadata;
        this.inputIndexes = inputIndexes;
        this.identityOrderInputs = identityOrderInputs;
    }

    /**
     * The projection of {@code project} over rows of {@code base}, which the planner lowers in {@code scope}. With
     * {@code isTextResult}, the result feeds a table writer, which reads the text of the SYMBOL columns the projection
     * computes, so the projection writes the text and its dictionaries mint no key. {@code numbers}: those of build rows that
     * columns of {@code base} have, which pass behind the columns of the plan, or null.
     */
    public static PhysicalProjection of(ProjectPlan project, RecordMetadata base, boolean isTextResult, @Nullable BuildRowNumbers numbers,
                                        @Nullable BitSet compactRoots, ExecutionScope scope) throws SqlException {
        assert !BatchOperatorLowering.isReferencing(project);
        final IntList inputIndexes = new IntList(project.getExpressions().size() + 1);
        final GenericRecordMetadata metadata = BatchOperatorLowering.projectionLayout(project, base, inputIndexes);
        final int number = numbers != null ? numbers.columnBelow(project) : -1;
        if (number > -1) {
            final int first = metadata.getColumnCount();
            for (int i = number, n = number + numbers.getColumnCount(); i < n; i++) {
                inputIndexes.add(i);
                metadata.add(TableColumnMetadata.copyOf(base, i, PlanRules.uniqueName(metadata, base.getColumnName(i))));
            }
            numbers.carry(project, first, numbers.getColumnCount());
        }
        return of(project.getExpressions(), project.getChild().getOutput(), metadata, inputIndexes, isTextResult, compactRoots, scope);
    }

    /**
     * Adds to {@code operators} the projections that compute {@code project}, whose columns read one another, over rows
     * of {@code base}, and returns its metadata. A stage computes the columns that read only columns of the input and of
     * the stages below it, and passes those on; the last one puts the columns of {@code project} out. The columns read
     * no clock or random value, so that nobody sees whether a value was computed that no reader reads.
     * {@code isTextResult}: see {@link #of}.
     */
    public static RecordMetadata addStages(ProjectPlan project, RecordMetadata base, boolean isTextResult, ExecutionScope scope,
                                           ObjList<PhysicalOperator<?>> operators) throws SqlException {
        final ObjList<BoundExpression> rawExpressions = project.getExpressions();
        final OutputSchema output = project.getOutput();
        final int count = rawExpressions.size();
        final IntList outputIndexes = new IntList(count);
        final RecordMetadata metadata = BatchOperatorLowering.projectionLayout(project, base, outputIndexes);
        // Resolve alias chains (e.g. "a + 1 AS x, x AS y, y + 2 AS z" or "a AS x, x + 1 AS y") to the underlying
        // non-alias column ID so later stages never look up a skipped pure-alias column ID. Allocate non-pooled
        // nodes only along paths that reference a remapped alias because cached plans retain computed expressions.
        final IntList canonicalIds = new IntList(count);
        IntIntHashMap aliases = null;
        for (int i = 0; i < count; i++) {
            int canonicalId = output.getColumnId(i);
            if (rawExpressions.getQuick(i) instanceof ColumnExpression col
                    && col.getDataType() == output.getColumnType(i)) {
                final int ref = output.getColumnIndexById(col.getColumnId());
                final int resolved = ref >= 0 && ref < i ? canonicalIds.getQuick(ref) : col.getColumnId();
                if (resolved != canonicalId) {
                    if (aliases == null) {
                        aliases = new IntIntHashMap(4, 0.5, -1);
                    }
                    aliases.put(canonicalId, resolved);
                    canonicalId = resolved;
                }
            }
            canonicalIds.add(canonicalId);
        }
        final ObjList<BoundExpression> expressions;
        if (aliases == null) {
            expressions = rawExpressions;
        } else {
            expressions = new ObjList<>(count);
            for (int i = 0; i < count; i++) {
                expressions.add(resolveAliases(rawExpressions.getQuick(i), aliases));
            }
        }
        OutputSchema input = project.getChild().getOutput();
        passColumns(expressions, input, outputIndexes);
        final IntList stages = new IntList(count);
        int last = 0;
        for (int i = 0; i < count; i++) {
            // a column the projection passes on is one of the input, which comes before every stage
            final int stage = outputIndexes.getQuick(i) < 0 ? stageOf(expressions.getQuick(i), output, stages) : -1;
            stages.add(stage);
            last = Math.max(last, stage);
        }
        RecordMetadata row = base;
        for (int stage = 0; stage < last; stage++) {
            final OutputSchema stageOutput = new OutputSchema();
            stageOutput.copyFrom(input);
            final GenericRecordMetadata stageRow = GenericRecordMetadata.copyOfNew(row);
            final ObjList<BoundExpression> stageExpressions = new ObjList<>();
            final IntList stageIndexes = new IntList();
            for (int i = 0, n = row.getColumnCount(); i < n; i++) {
                stageExpressions.add(null);
                stageIndexes.add(i);
            }
            passColumns(expressions, input, outputIndexes);
            for (int i = 0; i < count; i++) {
                if (stages.getQuick(i) == stage && outputIndexes.getQuick(i) < 0) {
                    stageOutput.addColumnFrom(output, i);
                    stageRow.add(PlanMetadata.computedColumn(PlanRules.uniqueName(stageRow, output.getColumnName(i)), output.getColumnType(i), output, i));
                    stageExpressions.add(expressions.getQuick(i));
                    stageIndexes.add(-1);
                    // the later stages pass the column on
                    outputIndexes.setQuick(i, stageRow.getColumnCount() - 1);
                }
            }
            if (stageRow.getColumnCount() == row.getColumnCount()) {
                // the stage only renames columns
                continue;
            }
            // the executions of the plan read the schema concurrently
            stageOutput.freeze();
            operators.add(of(stageExpressions, input, stageRow, stageIndexes, false, scope));
            input = stageOutput;
            row = stageRow;
        }
        passColumns(expressions, input, outputIndexes);
        operators.add(of(expressions, input, metadata, outputIndexes, isTextResult, scope));
        return metadata;
    }

    /**
     * Replaces column references in {@code aliases} with fresh non-pooled nodes pointing at their canonical column ID.
     */
    private static BoundExpression resolveAliases(BoundExpression expr, IntIntHashMap aliases) {
        if (expr instanceof ColumnExpression col) {
            final int resolved = aliases.get(col.getColumnId());
            if (resolved != -1) {
                return new ColumnExpression().of(resolved, col.getDataType(), col.getPosition(), col.isDirectReference(), col.isCast());
            }
            return expr;
        }
        if (expr instanceof FunctionExpression call) {
            ObjList<BoundExpression> args = null;
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                final BoundExpression arg = call.argumentAt(i);
                final BoundExpression resolved = resolveAliases(arg, aliases);
                if (resolved != arg && args == null) {
                    args = new ObjList<>(n);
                    for (int j = 0; j < i; j++) {
                        args.add(call.argumentAt(j));
                    }
                }
                if (args != null) {
                    args.add(resolved);
                }
            }
            if (args != null) {
                return new FunctionExpression().of(call, args, call.getFunctionFlags());
            }
        }
        return expr;
    }

    /**
     * Sets in {@code inputIndexes} the columns of {@code input} that {@code expressions} pass on.
     */
    private static void passColumns(ObjList<BoundExpression> expressions, OutputSchema input, IntList inputIndexes) {
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (inputIndexes.getQuick(i) < 0 && expressions.getQuick(i) instanceof ColumnExpression column) {
                inputIndexes.setQuick(i, input.getColumnIndexById(column.getColumnId()));
            }
        }
    }

    /**
     * The projection of the columns of {@code metadata}: those {@code inputIndexes} passes on, and those one program
     * computes from {@code expressions}, if any.
     */
    public static PhysicalProjection of(ObjList<BoundExpression> expressions, OutputSchema input, RecordMetadata metadata, IntList inputIndexes,
                                        boolean isTextResult, ExecutionScope scope) throws SqlException {
        return of(expressions, input, metadata, inputIndexes, isTextResult, null, scope);
    }

    public static PhysicalProjection of(ObjList<BoundExpression> expressions, OutputSchema input, RecordMetadata metadata, IntList inputIndexes,
                                        boolean isTextResult, @Nullable BitSet compactRoots, ExecutionScope scope) throws SqlException {
        final ObjList<BoundExpression> computed = new ObjList<>();
        final IntList computedTypes = new IntList();
        BitSet textColumns = null;
        IntList identityOrderInputs = null;
        for (int i = 0, n = expressions.size(); i < n; i++) {
            final int passThrough = inputIndexes.getQuick(i);
            if (passThrough < 0) {
                final int type = metadata.getColumnType(i);
                final BoundExpression expr = expressions.getQuick(i);
                computed.add(expr);
                if (isTextResult && ColumnType.isSymbol(type)) {
                    textColumns = textColumns != null ? textColumns : new BitSet();
                    textColumns.set(i);
                    computedTypes.add(ColumnType.STRING);
                } else {
                    computedTypes.add(type);
                }
                final int identityInput = identityOrderCastInput(expr, input, type);
                if (identityInput >= 0) {
                    if (identityOrderInputs == null) {
                        identityOrderInputs = new IntList(n);
                        for (int j = 0; j < n; j++) {
                            final int prev = inputIndexes.getQuick(j);
                            identityOrderInputs.add(prev >= 0 ? prev : BatchTraits.COMPUTED);
                        }
                    }
                    identityOrderInputs.setQuick(i, identityInput);
                }
            }
        }
        final ExpressionPlanData planData = new ExpressionPlanData();
        try {
            final BatchTraits.Evaluation evaluation;
            final boolean canFailMergeOrder;
            if (computed.size() == 0) {
                evaluation = BatchTraits.Evaluation.AHEAD;
                canFailMergeOrder = false;
            } else {
                final NativeExpression program = scope.planProgram(planData, computed, computedTypes, compactRoots, input);
                evaluation = program.evaluation();
                canFailMergeOrder = program.canFailRows();
            }
            return new PhysicalProjection(planData, BatchProjection.traits(metadata, inputIndexes, evaluation, textColumns), canFailMergeOrder,
                    computed, computedTypes, compactRoots, input, metadata, inputIndexes, identityOrderInputs);
        } catch (Throwable th) {
            Misc.free(planData, th);
            throw th;
        }
    }

    /**
     * Returns the input column index when {@code expr} is a bit-identical 64-bit cast ({@code LONG <-> TIMESTAMP},
     * {@code LONG <-> DATE}, or same-type cast) over a direct input column, or {@link BatchTraits#COMPUTED}.
     */
    private static int identityOrderCastInput(BoundExpression expr, OutputSchema input, int outputType) {
        if (expr instanceof FunctionExpression call
                && call.isCast()
                && call.getArgumentCount() == 2
                && call.argumentAt(0) instanceof ColumnExpression col) {
            final int inputIdx = input.getColumnIndexById(col.getColumnId());
            if (inputIdx < 0) {
                return BatchTraits.COMPUTED;
            }
            final int inputType = input.getColumnType(inputIdx);
            if (col.isCast()
                    || ColumnType.setDesignatedTimestampBit(call.getDataType(), false) != ColumnType.setDesignatedTimestampBit(outputType, false)
                    || ColumnType.setDesignatedTimestampBit(col.getDataType(), false) != ColumnType.setDesignatedTimestampBit(inputType, false)) {
                return BatchTraits.COMPUTED;
            }
            if (ColumnType.setDesignatedTimestampBit(inputType, false) == ColumnType.setDesignatedTimestampBit(outputType, false)) {
                return inputIdx;
            }
            final int inputTag = ColumnType.tagOf(inputType);
            final int outputTag = ColumnType.tagOf(outputType);
            final boolean isBitIdentical64 = (inputTag == ColumnType.LONG && (outputTag == ColumnType.TIMESTAMP || outputTag == ColumnType.DATE))
                    || ((inputTag == ColumnType.TIMESTAMP || inputTag == ColumnType.DATE) && outputTag == ColumnType.LONG);
            if (isBitIdentical64) {
                return inputIdx;
            }
        }
        return BatchTraits.COMPUTED;
    }

    /**
     * The stage that computes {@code expression}: the one after the last of the {@code stages} of the columns of
     * {@code output} before it that it reads, or the first one.
     */
    private static int stageOf(BoundExpression expression, OutputSchema output, IntList stages) {
        int stage = 0;
        if (expression instanceof ColumnExpression column) {
            final int index = output.getColumnIndexById(column.getColumnId());
            if (index >= 0 && index < stages.size()) {
                stage = stages.getQuick(index) + 1;
            }
        } else if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                stage = Math.max(stage, stageOf(call.argumentAt(i), output, stages));
            }
        }
        return stage;
    }

    @Override
    public boolean canFailMergeOrder() {
        return canFailMergeOrder;
    }

    @TestOnly
    public ObjList<BoundExpression> getComputed() {
        return computed;
    }

    @TestOnly
    public OutputSchema getInput() {
        return input;
    }

    public RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * Whether every reader of output column {@code column}, which the projection computes, accepts compact 64-bit decimals.
     */
    @TestOnly
    public boolean isCompact(int column) {
        int root = 0;
        for (int i = 0; i < column; i++) {
            if (inputIndexes.getQuick(i) < 0) {
                root++;
            }
        }
        return inputIndexes.getQuick(column) < 0 && compactRoots != null && compactRoots.get(root);
    }

    @Override
    protected BatchOperator build(ExecutionScope scope, int driver) throws SqlException {
        if (computed.size() == 0) {
            return new BatchProjection(inputIndexes, traits());
        }
        final NativeExpressionState state = NativeExpression.newState(computed, computedTypes, compactRoots, input, scope.getFunctionInstantiator(),
                scope.getExecutionContext(), scope.getDriverMemory());
        return new NativeProjection(inputIndexes, identityOrderInputs, state, traits());
    }
}
