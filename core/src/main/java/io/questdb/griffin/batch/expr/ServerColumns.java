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

import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The expressions of a program that call functions of the server, such as {@code cancel_query()}, whose work is with
 * objects of Java. Rust calls no Java, so Java computes these expressions, row by row as the LEGACY engine does, before
 * the program evaluates a batch, and the program reads them as columns of its input, see
 * {@link NativeBindings#findServerExpressions}.
 */
final class ServerColumns implements QuietCloseable {
    private final ObjList<ColumnView> columns;
    private final ObjList<Function> functions;
    private final BatchRecord row = new BatchRecord();
    // of the columns: the expressions belong to the plan, which may not outlive the compilation
    private final IntList types;
    // the values of the last batch, by expression, once an execution computed some
    private final ObjList<ColumnBuffer> values = new ObjList<>();
    private @Nullable SqlExecutionContext context;
    // why the last batch ended before a row, see NativeExpressions#ERROR_SERVER
    private @Nullable RuntimeException failure;
    // the functions the execution has started, one that failed to start included
    private int startedCount;

    ServerColumns(ObjList<BoundExpression> expressions, FunctionInstantiator instantiator, OutputSchema input, SqlExecutionContext context) throws SqlException {
        final int count = expressions.size();
        columns = new ObjList<>(count);
        functions = new ObjList<>(count);
        types = new IntList(count);
        try {
            for (int i = 0; i < count; i++) {
                final int type = expressions.getQuick(i).getDataType();
                types.add(ColumnType.isSymbol(type) ? ColumnType.STRING : type);
                columns.add(new ColumnView());
                functions.add(instantiator.instantiateBatchExpression(expressions.getQuick(i), input, null, context, null));
            }
        } catch (Throwable th) {
            Misc.freeObjList(functions, th);
            throw th;
        }
    }

    /** The type of the column of an expression of {@code type}: that of its text for a SYMBOL. */
    static int typeOf(int type) {
        return ColumnType.isSymbol(type) ? ColumnType.STRING : NativeExpressionLowering.valueType(type);
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeObjListBestEffort(release(null), functions);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, row));
    }

    /**
     * Computes the columns for the first {@code rowCount} rows of {@code input} and returns the number of rows that have
     * their values. A value that fails is an error of its cell. Any other failure is one too, of the last row that this
     * method counts: it computes no row after it.
     */
    int compute(BatchView input, int rowCount) {
        failure = null;
        final int count = functions.size();
        if (count == 0) {
            return rowCount;
        }
        row.of(input);
        for (int i = 0; i < count; i++) {
            ColumnBuffer buffer = values.getQuiet(i);
            if (buffer == null) {
                assert context != null;
                buffer = new ColumnBuffer(types.getQuick(i), context.getMemoryTracker(), rowCount);
                values.extendAndSet(i, buffer);
            }
            buffer.clear();
        }
        int computed = 0;
        for (boolean isStopped = false; computed < rowCount && !isStopped; computed++) {
            row.setRow(computed);
            for (int i = 0; i < count; i++) {
                final ColumnBuffer buffer = values.getQuick(i);
                if (isStopped) {
                    buffer.appendNull();
                    continue;
                }
                try {
                    buffer.appendValue(functions.getQuick(i), row, computed);
                } catch (RuntimeException e) {
                    failure = e;
                    buffer.truncate(computed);
                    buffer.appendServerFailure(computed);
                    isStopped = true;
                }
            }
        }
        for (int i = 0; i < count; i++) {
            values.getQuick(i).publish(columns.getQuick(i), null);
        }
        return computed;
    }

    /** The column of expression {@code index} for the last batch. */
    ColumnView getColumn(int index) {
        return columns.getQuick(index);
    }

    /** The failure of the last row that the last batch computed, when it is not that of a value. */
    @Nullable RuntimeException getFailure() {
        return failure;
    }

    /** Starts an execution: the functions check the permissions of its principal. */
    void open(SymbolTableSource source, SqlExecutionContext context) throws SqlException {
        this.context = context;
        while (startedCount < functions.size()) {
            functions.getQuick(startedCount++).init(source, context);
        }
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        for (int i = 0; i < startedCount; i++) {
            failure = Function.cursorClosed(failure, functions.getQuick(i));
        }
        startedCount = 0;
        failure = Misc.freeObjListBestEffort(failure, values);
        values.clear();
        for (int i = 0, n = columns.size(); i < n; i++) {
            columns.getQuick(i).ofAbsent();
        }
        row.of(null);
        context = null;
        this.failure = null;
        return failure;
    }

    void toTop() {
        for (int i = 0, n = functions.size(); i < n; i++) {
            functions.getQuick(i).toTop();
        }
    }
}
