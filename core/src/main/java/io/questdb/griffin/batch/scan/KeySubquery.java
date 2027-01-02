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
package io.questdb.griffin.batch.scan;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.SubqueryRows;
import io.questdb.griffin.batch.plan.SubqueryPlan;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

/**
 * The sub-query whose first column holds the symbol values a scan selects, read once per execution as text. It keeps
 * no key it read, so it reads its rows in place, once its open has completed: in a waiting step of an open the
 * sub-query's open suspends that open, see {@link BatchOpen#openSubquery}. Its reader reads the keys as the last part of
 * the step that can wait, so a step that runs again after a wait does not read them again.
 */
public final class KeySubquery implements QuietCloseable {
    private final RecordCursorFactory factory;
    // the sub-query's open can wait for WAL progress, which its reader then reads in a step that can suspend
    private final boolean isOpenWaiting;
    private final StringSink sink = new StringSink();
    private final Record.CharSequenceFunction text;
    private RecordCursor cursor;
    private ResultBatch result;
    private CharSequence value;

    private KeySubquery(RecordCursorFactory factory, boolean isOpenWaiting) {
        this.factory = factory;
        this.isOpenWaiting = isOpenWaiting;
        this.text = SubqueryRows.textGetter(factory.getMetadata().getColumnType(0));
    }

    /**
     * The sub-query {@code keys}, which an instantiation of a plan builds from the plan of the sub-query, see
     * {@link SubqueryPlan}.
     */
    public static KeySubquery of(CursorExpression keys, FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        final RecordCursorFactory factory = instantiator.generateSubquery(keys, context);
        try {
            return new KeySubquery(factory, BatchOpen.canSuspend(keys, null));
        } catch (Throwable th) {
            Misc.free(factory, th);
            throw th;
        }
    }

    @Override
    public void close() {
        release();
        Misc.free(factory);
    }

    public boolean next() {
        final TaskWait.Sink previous = TaskWait.enter(null);
        try {
            if (!result.ensureRows()) {
                return false;
            }
        } finally {
            TaskWait.enter(previous);
        }
        value = text.get(result.nextRow(), 0, sink);
        return true;
    }

    public void open(SqlExecutionContext executionContext) throws SqlException {
        cursor = BatchOpen.openSubquery(factory, executionContext);
        result = ResultBatch.of(cursor);
        if (result == null) {
            release();
            throw new AssertionError("compiled key sub-query returned a row cursor");
        }
    }

    public void release() {
        result = null;
        value = null;
        cursor = Misc.free(cursor);
    }

    @Nullable
    public CharSequence value() {
        return value;
    }

    /**
     * Whether the sub-query's open can wait for WAL progress: its reader then reads it in a step of the open that can
     * suspend, see {@link BatchOpen#await}.
     */
    public boolean waitsAtOpen() {
        return isOpenWaiting;
    }
}
