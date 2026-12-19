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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.functions.ScalarSubQueryBoundRefFunction;
import io.questdb.griffin.engine.functions.ScalarSubQueryUtils;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

abstract class BatchScalarCursor implements BatchKernel.State {
    protected final int position;
    protected Shared shared;
    protected int rightTag;
    protected int rightType;
    private final BatchOperands.FunctionInput argument;
    private final boolean waitsForWal;
    private Record first;
    // the wait of a driver for the driver that reads the shared sub-query
    private ProgressWait sharedWait;
    // opened for the execution until cursorClosed: an open that runs again after a wait keeps the read
    private boolean isOpen;
    private SubqueryRows result;
    private boolean loaded;
    private RecordCursor pending;
    private PublishedValue published;

    BatchScalarCursor(BoundExpression right, BatchExpressionCompiler owner) {
        this.argument = owner.bindInput(right);
        this.position = right.getPosition();
        this.waitsForWal = SqlExecutionRequirements.requiresLiveWalProgress(right);
        owner.register(this);
    }

    @Override
    public final void cursorClosed() {
        isOpen = false;
        closeCursor();
        if (sharedWait != null) {
            sharedWait.close();
        }
        if (shared != null && shared.source() == this) {
            shared.context = null;
            shared.reader = null;
            shared.failure.clear();
        }
    }

    private void closeCursor() {
        final RecordCursor cursor = pending;
        pending = null;
        first = null;
        result = null;
        Misc.free(cursor);
    }

    /**
     * Opens the sub-query and, unless it waits for WAL progress, reads its value. A wait of the read passes to the
     * thread's task-wait sink; the open that runs again after it continues the read. A sub-query that bounds the
     * intervals of the scan has no cursor here: the intervals read it once for the execution and publish its value,
     * which the bound's reference function returns, as legacy's filter reads it, see
     * {@code FunctionInstantiator.shareScalarBound}.
     */
    @Override
    public final void open(SymbolTableSource symbols, SqlExecutionContext context) throws SqlException {
        if (isOpen) {
            if (pending != null && !waitsForWal) {
                loadShared();
            }
            return;
        }
        cursorClosed();
        isOpen = true;
        final Function function = argument.function;
        final boolean isPublished = function instanceof ScalarSubQueryBoundRefFunction;
        final RecordCursorFactory factory = isPublished ? null : function.getRecordCursorFactory();
        rightType = isPublished ? function.getType() : ScalarSubQueryUtils.assertSingleColumn(factory, position).getColumnType(0);
        rightTag = ColumnType.tagOf(rightType);
        configure();
        first = null;
        loaded = false;
        if (shared != null) {
            if (shared.source() != this) {
                return;
            }
            shared.context = context;
            shared.complete = false;
        }
        if (isPublished) {
            if (published == null) {
                published = new PublishedValue(function);
            }
            read(published);
            return;
        }
        pending = factory.getCursor(context);
        result = SubqueryRows.of(pending, rightType);
        if (!waitsForWal) {
            loadShared();
        }
    }

    private void loadShared() throws SqlException {
        load();
        if (shared != null) {
            shared.complete = true;
        }
    }

    protected void configure() {
    }

    protected final void ensureLoaded() {
        if (shared != null) {
            shared.read(this);
            return;
        }
        loadPending();
    }

    private void loadPending() {
        if (pending != null) {
            try {
                load();
            } catch (SqlException e) {
                throw CairoException.nonCritical().position(e.getPosition()).put(e.getFlyweightMessage());
            }
        }
    }

    protected abstract void read(@Nullable Record record) throws SqlException;

    private void load() throws SqlException {
        try {
            if (!loaded) {
                if (first == null && result.ensureRows()) {
                    first = result.nextRow();
                }
                read(first);
                loaded = true;
            }
            if (first != null && result.ensureRows()) {
                throw SqlException.$(position, "scalar sub-query returned more than one row");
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
    }

    /**
     * The read of a scalar sub-query the cursors of the drivers of a stage share: the cursor of the first driver, which
     * every execution opens, opens the sub-query, and the driver that reads first loads it, see {@link #read}.
     */
    static final class Shared {
        // the cursor of each driver, by driver
        private final ObjList<BatchScalarCursor> cursors = new ObjList<>();
        private final AsyncQueryErrorState failure = new AsyncQueryErrorState();
        private final AsyncQueryProgressState progress = new AsyncQueryProgressState();
        private volatile boolean complete;
        private SqlExecutionContext context;
        private BatchScalarCursor reader;

        /** Lists {@code cursor} as the cursor of driver {@code driver}, whichever driver the execution builds first. */
        void add(int driver, BatchScalarCursor cursor) {
            cursors.extendAndSet(driver, cursor);
        }

        /**
         * The cursor that opens the sub-query and holds its value: the first driver's, which the execution builds before
         * any driver opens.
         */
        BatchScalarCursor source() {
            return cursors.getQuick(0);
        }

        /**
         * Loads the sub-query once for every driver. {@code reader} is the driver that loads it, and stays the reader
         * while it is suspended, since the sub-query's pending wait belongs to it. Another driver waits for its
         * progress, see {@link ProgressWait}: through a task wait when one is in scope, and otherwise in place.
         */
        private void read(BatchScalarCursor caller) {
            while (!complete) {
                ProgressWait wait;
                synchronized (this) {
                    if (complete) {
                        return;
                    }
                    if (failure.hasError()) {
                        failure.throwError();
                    }
                    if (reader == null || reader == caller) {
                        reader = caller;
                        break;
                    }
                    wait = caller.sharedWait;
                    if (wait == null) {
                        caller.sharedWait = wait = new ProgressWait(progress);
                    }
                    wait.resume();
                    wait.of(context);
                    // the reader signals its completion under the monitor
                    wait.observe();
                }
                wait.await();
            }
            if (complete) {
                return;
            }
            try {
                source().loadPending();
                synchronized (this) {
                    complete = true;
                    progress.signalProgress();
                }
            } catch (QueryPendingException suspended) {
                throw suspended;
            } catch (Throwable th) {
                synchronized (this) {
                    failure.setError(th);
                    progress.signalProgress();
                }
                throw th;
            }
        }
    }

    /**
     * The record of the one TIMESTAMP value that the intervals of the scan published.
     */
    private static final class PublishedValue implements Record {
        private final Function function;

        private PublishedValue(Function function) {
            this.function = function;
        }

        @Override
        public long getTimestamp(int col) {
            return function.getTimestamp(null);
        }
    }
}
