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

import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.plan.PlanRules;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.BitSet;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The rows an operator reads: the columns of its input, then values that it needs of each row, such as the keys and the
 * arguments of its functions, which a projection ahead of the operator computes for a batch at once. The columns of the
 * input keep their places and symbol tables.
 */
public final class InputProjection {
    private final RecordMetadata base;
    // by column, null for one of the input
    private final ObjList<BoundExpression> expressions = new ObjList<>();
    private final OutputSchema input;
    private final int inputColumnCount;
    private final GenericRecordMetadata metadata;
    // computed root indexes (column - inputColumnCount) whose readers accept compact 64-bit decimals, or null
    private @Nullable BitSet compactRoots;

    /**
     * Over rows of {@code input}, which {@code base} describes.
     */
    public InputProjection(OutputSchema input, RecordMetadata base) {
        this.input = input;
        this.base = base;
        this.inputColumnCount = base.getColumnCount();
        this.metadata = GenericRecordMetadata.copyOfNew(base);
        expressions.setPos(inputColumnCount);
    }

    /**
     * The columns of {@code input}, by their ids, then those that rows of {@code metadata} have behind them.
     */
    public static OutputSchema schemaOf(OutputSchema input, RecordMetadata metadata) {
        final int inputCount = input.getColumnCount();
        final int columnCount = metadata.getColumnCount();
        if (inputCount == columnCount) {
            return input;
        }
        final OutputSchema schema = new OutputSchema();
        schema.copyFrom(input);
        int id = 0;
        for (int i = 0; i < inputCount; i++) {
            id = Math.max(id, input.getColumnId(i) + 1);
        }
        for (int i = inputCount; i < columnCount; i++) {
            schema.addColumnFrom(metadata, i, id++);
        }
        // the executions of the plan read the schema concurrently
        schema.freeze();
        return schema;
    }

    /**
     * Adds the value of {@code expression}, which a reader of {@code type} reads, as a column named after {@code name},
     * and returns its place.
     */
    public int add(BoundExpression expression, int type, CharSequence name) {
        metadata.add(new TableColumnMetadata(PlanRules.uniqueName(metadata, name), type, IndexType.NONE, 0, false, null));
        expressions.add(expression);
        return metadata.getColumnCount() - 1;
    }

    /**
     * Adds the columns of the input that the computed values read to {@code columns}.
     */
    public void addReadColumns(IntHashSet columns) {
        final IntList ids = new IntList();
        for (int i = inputColumnCount, n = expressions.size(); i < n; i++) {
            LogicalPlans.collectInputColumnIds(expressions.getQuick(i), input, ids);
        }
        for (int i = 0, n = ids.size(); i < n; i++) {
            columns.add(input.getColumnIndexById(ids.getQuick(i)));
        }
    }

    /**
     * As {@link #add}, or the place of an equal value that the rows have. Each place of the query that states a value that
     * changes within the execution gets one of its own, which the calls of one named window share.
     */
    public int addDistinct(BoundExpression expression, int type, CharSequence name) {
        for (int i = inputColumnCount, n = expressions.size(); i < n; i++) {
            final BoundExpression other = expressions.getQuick(i);
            if (metadata.getColumnType(i) == type && LogicalPlans.isSameExpression(other, expression)
                    && (!expression.isVolatile() || other.getPosition() == expression.getPosition())) {
                return i;
            }
        }
        return add(expression, type, name);
    }

    /**
     * Adds the projection, if it computes a value, to {@code operators}, as part of the operation after it.
     */
    public void addTo(ObjList<PhysicalOperator<?>> operators, ExecutionScope scope) throws SqlException {
        if (isEmpty()) {
            return;
        }
        final PhysicalOperator<?> operator = isByRow() ? describeStage() : describe(scope);
        try {
            operator.joinNext();
            operators.add(operator);
        } catch (Throwable th) {
            Misc.free(operator, th);
            throw th;
        }
    }

    /**
     * The place of the values of {@code expression} as a reader of {@code type} reads them: a column of the input that has
     * them, or one that the projection computes, see {@link #addDistinct}.
     */
    public int columnOf(BoundExpression expression, int type, CharSequence name) {
        if (expression instanceof ColumnExpression column && !column.isCast()) {
            final int index = input.getColumnIndexById(column.getColumnId());
            if (index >= 0 && metadata.getColumnType(index) == type) {
                return index;
            }
        }
        return addDistinct(expression, type, name);
    }

    /**
     * Marks computed column {@code column} as allowing compact 64-bit decimal output.
     */
    public void markCompact(int column) {
        assert column >= inputColumnCount;
        if (compactRoots == null) {
            compactRoots = new BitSet();
        }
        compactRoots.set(column - inputColumnCount);
    }

    private PhysicalProjection describe(ExecutionScope scope) throws SqlException {
        final IntList inputIndexes = new IntList(expressions.size());
        for (int i = 0, n = expressions.size(); i < n; i++) {
            inputIndexes.add(i < inputColumnCount ? i : -1);
        }
        return PhysicalProjection.of(expressions, input, metadata, inputIndexes, false, compactRoots, scope);
    }

    /**
     * The projection by functions, a value after another.
     */
    private PreEvaluation describeStage() throws SqlException {
        final PreEvaluation stage = new PreEvaluation(input, base);
        for (int i = inputColumnCount, n = expressions.size(); i < n; i++) {
            final BoundExpression expression = expressions.getQuick(i);
            NativeExpressionLowering.checkBatchRoutes(expression);
            stage.append(expression, metadata.getColumnMetadata(i));
        }
        return stage;
    }

    /**
     * See {@link SqlExecutionRequirements#isObserved}.
     */
    private boolean isByRow() {
        for (int i = inputColumnCount, n = expressions.size(); i < n; i++) {
            if (SqlExecutionRequirements.isObserved(expressions.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * The rows, once every value is added.
     */
    public RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * What an expression over the rows reads: the columns of the input, by their ids, then the others.
     */
    public OutputSchema getSchema() {
        return schemaOf(input, metadata);
    }

    public boolean isEmpty() {
        return expressions.size() == inputColumnCount;
    }

    /**
     * Whether the projection computes a value that {@link PlanRules#isSerial one thread} computes.
     */
    public boolean isSerial() {
        for (int i = inputColumnCount, n = expressions.size(); i < n; i++) {
            if (PlanRules.isSerial(expressions.getQuick(i))) {
                return true;
            }
        }
        return false;
    }
}
