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
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.IntHashSet;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * A text value IN a set of values: a SYMBOL column by the keys of the values in the batch's dictionary, see
 * {@link DictionaryKeys}, any other text by value.
 */
final class BatchSymbolIn implements FixedWidthKernel, BatchKernel.Bound, BatchKernel.State {
    private final DictionaryKeys dictionaryKeys = new DictionaryKeys(this::translate);
    private final boolean isExcluded;
    private final IntHashSet keys = new IntHashSet();
    private final TextKernel left;
    private final @Nullable TextOperands.SymbolColumn symbol;
    private final CharSequenceHashSet values;
    private boolean isKeyed;

    BatchSymbolIn(TextKernel left, CharSequenceHashSet values, BatchExpressionCompiler owner) {
        this(left, values, false, owner);
    }

    private BatchSymbolIn(TextKernel left, CharSequenceHashSet values, boolean isExcluded, BatchExpressionCompiler owner) {
        this.left = left;
        this.symbol = left instanceof TextOperands.SymbolColumn column ? column : null;
        this.values = values;
        this.isExcluded = isExcluded;
        owner.register(this);
    }

    /**
     * Evaluates {@code left <> ALL(values)} for a SYMBOL operand: returns false for NULL and excludes every value in
     * {@code values}, translating {@code values} to static dictionary keys where available.
     */
    static BatchSymbolIn excludes(TextKernel left, CharSequenceHashSet values, BatchExpressionCompiler owner) {
        return new BatchSymbolIn(left, values, true, owner);
    }

    @Override
    public void bind(BatchView input) {
        bindKeys();
    }

    @Override
    public void cursorClosed() {
        isKeyed = false;
        dictionaryKeys.forget();
    }

    @Override
    public long get(int row) {
        if (isExcluded) {
            if (isKeyed) {
                final int key = symbol.key(row);
                return key != SymbolTable.VALUE_IS_NULL && keys.excludes(key) ? 1 : 0;
            }
            final CharSequence value = left.string(row, false);
            return value != null && values.excludes(value) ? 1 : 0;
        }
        return (isKeyed ? keys.contains(symbol.key(row)) : values.contains(left.string(row, false))) ? 1 : 0;
    }

    @Override
    public void open(SymbolTableSource input, SqlExecutionContext context) {
        cursorClosed();
    }

    static FixedWidthKernel cursor(FunctionExpression call, OutputSchema input, BatchExpressionCompiler owner) throws SqlException {
        final TextKernel left = owner.text(call.argumentAt(0), input);
        final BoundExpression right = call.argumentAt(1);
        if (right.getDataType() == ColumnType.NULL) {
            return row -> left.string(row, false) == null ? 1 : 0;
        }
        return new CursorSet(left, right, owner);
    }

    private void bindKeys() {
        isKeyed = symbol != null && dictionaryKeys.bind(symbol.dictionary());
    }

    private void translate(StaticSymbolTable dictionary) {
        keys.clear();
        for (int i = 0, n = values.size(); i < n; i++) {
            final CharSequence value = values.get(i);
            final int key = value == null ? SymbolTable.VALUE_IS_NULL : dictionary.keyOf(value);
            if (key != SymbolTable.VALUE_NOT_FOUND) {
                keys.add(key);
            }
        }
    }

    private static final class CursorSet implements FixedWidthKernel, BatchKernel.State {
        private final BatchOperands.FunctionInput argument;
        private final BatchSymbolIn predicate;
        private final CharSequenceHashSet values = new CharSequenceHashSet();
        private final boolean waitsForWal;
        private SqlExecutionCircuitBreaker breaker;
        private TextOperands.Column column;
        // opened for the execution until cursorClosed: an open that runs again after a wait keeps the read
        private boolean isOpen;
        private SubqueryRows result;
        private RecordCursor pending;

        CursorSet(TextKernel left, BoundExpression right, BatchExpressionCompiler owner) {
            argument = owner.bindInput(right);
            predicate = new BatchSymbolIn(left, values, owner);
            waitsForWal = SqlExecutionRequirements.requiresLiveWalProgress(right);
            owner.register(this);
        }

        @Override
        public void cursorClosed() {
            isOpen = false;
            closeCursor();
            predicate.cursorClosed();
        }

        private void closeCursor() {
            final RecordCursor cursor = pending;
            pending = null;
            column = null;
            result = null;
            breaker = null;
            Misc.free(cursor);
        }

        @Override
        public long get(int row) {
            if (pending != null) {
                load();
            }
            return predicate.get(row);
        }

        /**
         * Opens the sub-query and, unless it waits for WAL progress, reads its values. A wait of the read passes to the
         * thread's task-wait sink; the open that runs again after it continues the read.
         */
        @Override
        public void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
            if (isOpen) {
                if (pending == null) {
                    // the values are read, and the predicate's open dropped their keys
                    predicate.bindKeys();
                } else if (!waitsForWal) {
                    load();
                }
                return;
            }
            cursorClosed();
            isOpen = true;
            values.clear();
            final RecordCursorFactory factory = argument.function.getRecordCursorFactory();
            final int type = factory.getMetadata().getColumnType(0);
            if (type == ColumnType.NULL) {
                values.addNull();
                return;
            }
            column = TextOperands.keyColumn(type);
            breaker = context.getCircuitBreaker();
            pending = factory.getCursor(context);
            result = SubqueryRows.of(pending, type);
            if (!waitsForWal) {
                load();
            }
        }

        private void load() {
            try {
                while (result.ensureRows()) {
                    breaker.statefulThrowExceptionIfTripped();
                    values.add(result.nextText(column));
                }
            } catch (QueryPendingException suspended) {
                throw suspended;
            } catch (Throwable th) {
                final RecordCursor cursor = pending;
                pending = null;
                Misc.free(cursor, th);
                throw th;
            }
            closeCursor();
            predicate.cursorClosed();
            predicate.bindKeys();
        }
    }
}
