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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.model.ScalarTimestampBoundHolder;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.Nullable;

public final class ScalarSubQueryTimestampFunction extends TimestampFunction implements ScalarTimestampBoundHolder.Owner {

    // Not final: releaseCursorFunction() hands the compiled sub-query to a declined bound's residual
    // filter so it does not have to be generated twice.
    private Function cursorFunction;
    private final RecordCursorFactory factory;
    private final boolean isFactoryDeterminismReported;
    private final int position;
    private boolean isStateInherited;
    private ScalarTimestampBoundHolder publishHolder;
    // the batch open whose waiting step read the value, which keeps it for the step that runs again after a wait
    private @Nullable BatchOpen readOpen;
    private long readOpenGeneration;
    private long value = Numbers.LONG_NULL;

    public ScalarSubQueryTimestampFunction(Function cursorFunction, int position) {
        this(cursorFunction, position, getTimestampType(cursorFunction), true);
    }

    /**
     * Reads the single-column sub-query as {@code timestampType}, converting the column the way a constant of its
     * type converts. Like {@link CursorFunction}, it reports the sub-query as deterministic, so a call over it keeps
     * the semantics it was bound with when the generated factory replaces the binding-time one.
     */
    public ScalarSubQueryTimestampFunction(Function cursorFunction, int position, int timestampType) {
        this(cursorFunction, position, timestampType, false);
    }

    private ScalarSubQueryTimestampFunction(Function cursorFunction, int position, int timestampType, boolean isFactoryDeterminismReported) {
        super(timestampType);
        this.cursorFunction = cursorFunction;
        this.factory = cursorFunction.getRecordCursorFactory();
        this.position = position;
        this.isFactoryDeterminismReported = isFactoryDeterminismReported;
        assert factory != null;
    }

    @Override
    public void close() {
        cursorFunction = Misc.free(cursorFunction);
    }

    @Override
    public void cursorClosed() {
        readOpen = null;
        if (cursorFunction != null) {
            cursorFunction.cursorClosed();
        }
    }

    /**
     * Detaches the compiled sub-query and transfers ownership to the caller, leaving this wrapper
     * empty. Used when the pruning bound is declined: rather than freeing a sub-query that the
     * retained residual filter is about to generate again, the compile is handed over.
     * <p>
     * The wrapper is dead once this returns - {@code factory} still points at the released function's
     * factory - so the caller must free the shell immediately and never init() or evaluate it.
     */
    public Function releaseCursorFunction() {
        final Function f = cursorFunction;
        cursorFunction = null;
        return f;
    }

    @Override
    public int getOwnComplexity() {
        return cursorFunction.getComplexity();
    }

    @Override
    public long getTimestamp(Record rec) {
        return value;
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        final BatchOpen open = BatchOpen.current();
        if (isStateInherited || open != null && open == readOpen && open.getGeneration() == readOpenGeneration) {
            return;
        }
        // Disarm before re-opening the sub-query, so the residual-side assertion is live on every
        // execution rather than only the first one, and so a readTimestamp() failure below leaves the
        // holder unpublished instead of silently retaining the previous execution's bound.
        if (publishHolder != null) {
            publishHolder.reset();
        }
        cursorFunction.init(symbolTableSource, executionContext);
        final int columnType = factory.getMetadata().getColumnType(0);
        // in a waiting step of a batch open the sub-query's own open completes first, under that open
        value = ScalarSubQueryUtils.readTimestamp(BatchOpen.openSubquery(factory, executionContext), columnType, position, getType());
        // Publish the single per-execution value so the retained residual filter (and its per-worker
        // clones) read the exact same frozen bound instead of opening the sub-query a second time.
        if (publishHolder != null) {
            publishHolder.publish(value);
        }
        readOpen = open;
        readOpenGeneration = open != null ? open.getGeneration() : 0;
    }

    @Override
    public boolean isNonDeterministic() {
        return isFactoryDeterminismReported && factory.isNonDeterministic();
    }

    @Override
    public boolean isRuntimeConstant() {
        return true;
    }

    // The generator evaluates a sub-query at most once per execution and shares its rows between consumers.
    @Override
    public boolean isStableWithinExecution() {
        return true;
    }

    @Override
    public void offerStateTo(Function that) {
        if (that instanceof ScalarSubQueryTimestampFunction thatF) {
            thatF.value = value;
            thatF.isStateInherited = true;
        }
    }

    @Override
    public void setPublishHolder(ScalarTimestampBoundHolder publishHolder) {
        this.publishHolder = publishHolder;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val(cursorFunction);
    }

    private static int getTimestampType(Function cursorFunction) {
        final RecordCursorFactory factory = cursorFunction.getRecordCursorFactory();
        assert factory != null;
        final RecordMetadata metadata = factory.getMetadata();
        assert metadata.getColumnCount() == 1;
        final int timestampType = metadata.getColumnType(0);
        assert ColumnType.isTimestamp(timestampType);
        return timestampType;
    }
}
