/*******************************************************************************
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

package io.questdb.griffin.engine.functions;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

public final class DeferredScalarBooleanFunction extends BooleanFunction implements UnaryFunction {
    private final Scalar scalar;
    private RecordCursor pending;
    private boolean hasFirstRow;
    private boolean hasValue;

    public DeferredScalarBooleanFunction(Scalar scalar) {
        this.scalar = scalar;
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeBestEffort(null, pending);
        pending = null;
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, scalar));
    }

    @Override
    public void cursorClosed() {
        final Throwable failure = Misc.freeBestEffort(null, pending);
        pending = null;
        CairoException.rethrowCleanupFailure(Function.cursorClosed(failure, scalar));
    }

    @Override
    public Function getArg() {
        return scalar;
    }

    @Override
    public boolean getBool(Record rec) {
        if (pending != null) {
            try {
                if (!hasFirstRow && !hasValue) {
                    hasFirstRow = pending.hasNext();
                }
                if (!hasValue) {
                    try {
                        scalar.readScalarValue(hasFirstRow ? pending.getRecord() : null);
                    } catch (SqlException e) {
                        throw CairoException.nonCritical().position(e.getPosition()).put(e.getFlyweightMessage());
                    }
                    hasValue = true;
                }
                if (hasFirstRow && pending.hasNext()) {
                    throw CairoException.nonCritical().position(scalar.getScalarPosition()).put("scalar sub-query returned more than one row");
                }
            } catch (QueryPendingException suspended) {
                throw suspended;
            } catch (Throwable th) {
                Misc.free(pending, th);
                pending = null;
                throw th;
            }
            final RecordCursor completed = pending;
            pending = null;
            completed.close();
        }
        return scalar.getBool(rec);
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        final RecordCursor old = pending;
        pending = null;
        Misc.free(old);
        hasFirstRow = false;
        hasValue = false;
        pending = scalar.openScalar(symbolTableSource, executionContext);
    }

    @Override
    public boolean isThreadSafe() {
        return false;
    }

    @Override
    public void offerStateTo(Function that) {
        // The cursor and its scalar belong to this serial execution.
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val(scalar);
    }

    public interface Scalar extends Function {
        @Override
        default void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
            try (RecordCursor cursor = openScalar(symbolTableSource, executionContext)) {
                if (cursor != null) {
                    if (cursor.hasNext()) {
                        readScalarValue(cursor.getRecord());
                        ScalarSubQueryUtils.assertNoMoreRows(cursor, getScalarPosition());
                    } else {
                        readScalarValue(null);
                    }
                }
            }
        }

        @Nullable RecordCursor openScalar(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException;

        int getScalarPosition();

        void readScalarValue(@Nullable Record record) throws SqlException;
    }
}
