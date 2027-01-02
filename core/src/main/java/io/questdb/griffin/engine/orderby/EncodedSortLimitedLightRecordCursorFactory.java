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

package io.questdb.griffin.engine.orderby;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Encoded-key top-K replacement for {@link LimitedSizeSortedLightRecordCursorFactory}.
 * <p>
 * The build phase encodes each scanned row's sort key into a flat native
 * buffer and never calls {@code recordAt} on the base cursor, which is what
 * makes the consumer-side Parquet decode cache work-set independent of K.
 * The base record stays bound to whichever frame {@code hasNext()} advanced
 * into; comparisons happen as native byte compares on the encoded keys.
 * After the scan, {@link io.questdb.std.Vect#sortEncodedEntries} sorts the
 * full buffer and emit yields the requested slice. The partial-sort variant
 * bounds the scan via timestamp-group early stop, keeping the buffer size
 * close to {@code limit}.
 * <p>
 * Used only when {@link SortKeyEncoder#isSupported(RecordMetadata,
 * io.questdb.std.IntList)} accepts the sort key. The legacy tree-chain
 * factory remains the fallback for unsupported keys.
 * <p>
 * Given a record sink, the factory serves a base without random access: the
 * cursor copies only the rows that enter the top-K and emits from the copies,
 * replacing a full sort of the base followed by a limit.
 */
public class EncodedSortLimitedLightRecordCursorFactory extends AbstractRecordCursorFactory {
    private final LimitBounds bounds;
    private final boolean isCopying;
    private final ListColumnFilter sortColumnFilter;
    private final int timestampIndex;
    private RecordCursorFactory base;
    private EncodedSortLimitedLightRecordCursor cursor;

    public EncodedSortLimitedLightRecordCursorFactory(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            RecordCursorFactory base,
            LimitBounds bounds,
            ListColumnFilter sortColumnFilter,
            int timestampIndex, // the first sort key, which the base emits in order, or -1
            boolean isScanAgainstOrder, // the base emits the first sort key against the sort's order
            @Nullable RecordSink recordSink, // copies the kept rows of a base without random access
            long valueMaxBytes
    ) {
        super(metadata);
        // The build phase never calls recordAt, but without copies emit re-fetches the kept rows from the base.
        assert recordSink != null || base.recordCursorSupportsRandomAccess();
        assert timestampIndex != -1 || !isScanAgainstOrder;
        this.base = base;
        this.bounds = bounds;
        this.sortColumnFilter = sortColumnFilter;
        this.timestampIndex = timestampIndex;
        this.isCopying = recordSink != null;
        try {
            this.cursor = new EncodedSortLimitedLightRecordCursor(
                    configuration,
                    metadata,
                    sortColumnFilter,
                    timestampIndex,
                    isScanAgainstOrder,
                    recordSink,
                    valueMaxBytes
            );
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    @TestOnly
    public long getCompactionCount() {
        return cursor.getCompactionCount();
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        final RecordCursor baseCursor = base.getCursor(executionContext);
        try {
            initialize(executionContext, baseCursor);
        } catch (Throwable th) {
            Misc.free(baseCursor);
            throw th;
        }

        try {
            cursor.of(baseCursor, executionContext);
            return cursor;
        } catch (Throwable th) {
            Misc.free(cursor);
            throw th;
        }
    }

    @Override
    public int getScanDirection() {
        return SortedRecordCursorFactory.getScanDirection(sortColumnFilter);
    }

    @Override
    public boolean hasNonNullTimestamp() {
        return SortedRecordCursorFactory.hasNonNullTimestamp(getMetadata(), sortColumnFilter, base);
    }

    @Override
    public boolean hasTableScanTimestamp() {
        return SortedRecordCursorFactory.hasTableScanTimestamp(getMetadata(), sortColumnFilter, base);
    }

    @Override
    public boolean implementsLimit() {
        return true;
    }

    @Override
    public boolean isNonDeterministic() {
        return bounds.isNonDeterministic() || base.isNonDeterministic();
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return RecordCursorFactory.isFunctionStableWithinExecution(bounds.getLoFunction())
                && RecordCursorFactory.isFunctionStableWithinExecution(bounds.getHiFunction())
                && base.isStableAcrossRewinds();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type(isCopying ? "Encode sort" : "Encode sort light");
        bounds.toPlan(sink);
        if (timestampIndex != -1) {
            sink.meta("partiallySorted").val(true);
        }
        SortedLightRecordCursorFactory.addSortKeys(sink, sortColumnFilter);
        sink.child(base);
    }

    @Override
    public boolean usesCompiledFilter() {
        return base.usesCompiledFilter();
    }

    @Override
    public boolean usesIndex() {
        return base.usesIndex();
    }

    /**
     * Re-reads the limit functions, derives the selection window, and binds it to
     * the cursor's selection. Runs on every execution so that bind-variable
     * limits re-bind on cached plans.
     */
    private void initialize(SqlExecutionContext executionContext, RecordCursor baseCursor) throws SqlException {
        bounds.init(baseCursor, executionContext);
        final LimitBounds.Values values = bounds.getValues();
        cursor.setSelection(values.isFirstN(), values.getLimit(), values.getSkipFirst(), values.getSkipLast());
    }

    @Override
    protected void _close() {
        final RecordCursorFactory base = this.base;
        this.base = null;
        final EncodedSortLimitedLightRecordCursor cursor = this.cursor;
        this.cursor = null;
        Throwable failure = Misc.freeBestEffort(null, base);
        failure = Misc.freeBestEffort(failure, cursor);
        failure = bounds.close(failure);
        CairoException.rethrowCleanupFailure(failure);
    }
}
