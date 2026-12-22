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

import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.PlanRules.uniqueName;

/**
 * The description of the resumable pre-evaluation stage of an operator that cannot repeat a call that waits. A
 * {@link BatchLazyProjection} ahead of the operator computes, row by row and in the order the operator would compute
 * them, the expressions the operator computes once for each of its input rows, and appends their values to the row. A
 * wait stops the stage at the row and expression it reached, the values the row computed before it memoized, and the
 * stage resumes there. The operator compiles each pre-evaluated expression as a read of its column, so it reads
 * completed values only and never waits.
 * <p>
 * A value fixed for the execution that waits the stage settles instead: it computes the value for each row as the
 * operator would, and the operator keeps computing it with its own functions, which wait for the same WAL targets the
 * stage's waits have reached, so they no longer wait.
 * <p>
 * The description holds the expressions and the columns the stage appends, which the planner lays out as it adds the
 * expressions; each execution builds the stage's functions again.
 */
final class PreEvaluation extends OperatorDescriptor<BatchLazyProjection> {
    private final RecordMetadata base;
    private final ObjList<BoundExpression> expressions = new ObjList<>();
    private final OutputSchema input;
    // the stage passes on each row as it computes it, so it computes no row beyond those a consumer that streams the
    // rows reads
    private final boolean isRowByRow;
    private final boolean usesDemand;
    private final GenericRecordMetadata metadata;
    private final RecordMetadata rows;
    private final ObjList<BoundExpression> settled = new ObjList<>();

    /**
     * The stage compiles its expressions over {@code input}, the columns of {@code base}, and reads {@code rows}: the
     * same columns, possibly followed by columns an earlier stage appended. It passes the rows on in place.
     */
    PreEvaluation(OutputSchema input, RecordMetadata base, RecordMetadata rows, boolean isRowByRow, boolean usesDemand) {
        // the stage drops no row
        super(BatchLazyProjection.traits(false));
        this.input = input;
        this.base = base;
        this.rows = rows;
        this.isRowByRow = isRowByRow;
        this.usesDemand = usesDemand;
        metadata = GenericRecordMetadata.copyOfNew(rows);
    }

    /**
     * Whether an operator computes the expression for each row, which the stage then can: a column read, a constant
     * and a value fixed for the execution compute nothing per row, and a function can require the latter two.
     */
    static boolean isComputed(BoundExpression expression) {
        return !(expression instanceof ColumnExpression column && !column.isCast())
                && (expression.getFunctionFlags() & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) == 0;
    }

    /**
     * Pre-evaluates the expression, which the operator computes once for each of its input rows, unless the stage
     * already does. Call it in the order the operator computes the expressions.
     */
    void add(BoundExpression expression) {
        assert isComputed(expression);
        if (indexOf(expression) < 0) {
            append(expression);
        }
    }

    /**
     * The read of the column of the pre-evaluated expression, or null when the stage does not compute it or settles it.
     */
    @Nullable Function column(BoundExpression expression) throws SqlException {
        final int index = indexOf(expression);
        return index < 0 || isSettled(expression) ? null : FunctionResolver.createColumn(expression.getPosition(), rows.getColumnCount() + index, metadata);
    }

    /** The input of a window kernel, followed by the physical columns computed by this stage. */
    OutputSchema windowInput() {
        final OutputSchema result = new OutputSchema();
        result.copyFrom(input);
        int nextId = 0;
        for (int i = 0; i < input.getColumnCount(); i++) {
            nextId = Math.max(nextId, input.getColumnId(i) + 1);
        }
        for (int i = input.getColumnCount(), n = metadata.getColumnCount(); i < n; i++) {
            result.addColumnFrom(metadata, i, nextId++);
        }
        return result;
    }

    /** The input expression the kernel reads, with a completed WAL expression replaced by its physical column. */
    BoundExpression windowArgument(BoundExpression expression, OutputSchema schema) {
        final int index = indexOf(expression);
        if (index < 0 || isSettled(expression)) {
            return expression;
        }
        return new ColumnExpression().of(schema.getColumnId(rows.getColumnCount() + index), expression.getDataType(), expression.getPosition());
    }

    /**
     * The rows the operator reads: the input columns, then the pre-evaluated expressions.
     */
    RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * Whether the stage pre-evaluates no expression.
     */
    boolean isEmpty() {
        return expressions.size() == 0;
    }

    boolean isPreEvaluated(BoundExpression expression) {
        return indexOf(expression) >= 0 && !isSettled(expression);
    }

    /**
     * Whether the stage settles the expression: the operator computes it with functions that wait for the WAL targets
     * of the stage's, see {@link FunctionInstantiator#bindWalWait}.
     */
    boolean isSettled(BoundExpression expression) {
        for (int i = 0, n = settled.size(); i < n; i++) {
            if (settled.getQuick(i) == expression) {
                return true;
            }
        }
        return false;
    }

    /**
     * Settles the expression, a value fixed for the execution that waits and that the operator computes for its rows,
     * see {@link #isSettled}. Call it in the order the operator computes the expressions.
     */
    void settle(BoundExpression expression) {
        assert !isComputed(expression) && SqlExecutionRequirements.requiresLiveWalProgress(expression);
        if (indexOf(expression) < 0) {
            append(expression);
            settled.add(expression);
        }
    }

    /**
     * Appends the column of {@code expression}, which the stage computes as a function's value.
     */
    private void append(BoundExpression expression) {
        expressions.add(expression);
        metadata.add(new TableColumnMetadata(uniqueName(metadata, "pre_evaluated"), expression.getDataType(), IndexType.NONE, 0, false, null));
    }

    @Override
    BatchLazyProjection build(ExecutionScope scope, int driver) throws SqlException {
        assert expressions.size() > 0;
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        final int rowColumnCount = rows.getColumnCount();
        final ObjList<Function> functions = new ObjList<>(rowColumnCount + expressions.size());
        final ObjList<MemoizerFunction> memoizers = new ObjList<>();
        try {
            final IntList inputIndexes = new IntList(rowColumnCount + expressions.size());
            for (int i = 0; i < rowColumnCount; i++) {
                functions.add(FunctionResolver.createColumn(0, i, rows));
                inputIndexes.add(i);
            }
            for (int i = 0, n = expressions.size(); i < n; i++) {
                final BoundExpression expression = expressions.getQuick(i);
                final Function function = BatchExpression.recordFunction(expression, input, base, instantiator, context, memoizers);
                functions.add(function);
                inputIndexes.add(-1);
                // the value of a computed expression has no fields of its own
                assert function.getMetadata() == null : "pre-evaluated expression of a RECORD column";
            }
            final ObjList<BatchLazyProjection.Level> levels = new ObjList<>(1);
            levels.add(new BatchLazyProjection.Level(metadata, functions, inputIndexes, false));
            final BatchLazyProjection projection = new BatchLazyProjection(levels, new ObjList<>(), new IntList(), memoizers, isRowByRow, BatchOpen.canSuspend(expressions));
            if (usesDemand) {
                projection.followDemand();
            }
            return projection;
        } catch (Throwable th) {
            Misc.freeObjList(functions, th);
            throw th;
        }
    }

    private int indexOf(BoundExpression expression) {
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (expressions.getQuick(i) == expression) {
                return i;
            }
        }
        return -1;
    }
}
