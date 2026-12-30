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

import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.SubqueryRows;
import io.questdb.griffin.batch.scan.PooledStorage;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableReaderSnapshot;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.expr.NativeSlot.Rounding;
import io.questdb.griffin.engine.functions.ScalarSubQueryBoundRefFunction;
import io.questdb.griffin.engine.functions.ScalarSubQueryUtils;
import io.questdb.griffin.engine.functions.bool.BetweenTimestampCursorFunctionFactory.CursorBound;
import io.questdb.griffin.model.ComparedInstant;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;

import java.util.function.IntConsumer;

/**
 * Reads the values of a slot from a column of a sub-query. A sub-query that waits suspends the read, which goes on with the open cursor.
 */
abstract class NativeCursorReader implements NativeSlot.Reader {
    protected final int position;
    protected SubqueryRows rows;
    protected int type;
    private RecordCursor cursor;
    private boolean isOpen;

    private NativeCursorReader(int position) {
        this.position = position;
    }

    /**
     * The INTERVAL of the values of {@code timestampType} around the instant of a scalar sub-query, from the first one
     * not before it to the last one not after it; NULL without a row.
     */
    static NativeCursorReader bounds(int position, int timestampType) {
        return new Bounds(position, timestampType);
    }

    /**
     * The value of a scalar sub-query to compare with, in the type {@code slotType} of the comparison. {@code rounding}:
     * how a text becomes a timestamp.
     */
    static NativeCursorReader scalar(int position, int slotType, Rounding rounding) {
        return new Scalar(position, slotType, rounding);
    }

    /**
     * The texts that the sub-query of an IN returns in its first column.
     */
    static NativeCursorReader texts(int position) {
        return new Texts(position);
    }

    @Override
    public final int read(ObjList<Function> operands, SqlExecutionContext context, ColumnBuffer values) throws SqlException {
        try {
            if (!isOpen) {
                final Function function = operands.getQuick(0);
                if (function instanceof ScalarSubQueryBoundRefFunction) {
                    // the intervals of the scan read the sub-query, and publish its value
                    return published(function, values);
                }
                final RecordCursorFactory factory = function.getRecordCursorFactory();
                type = typeOf(factory);
                start(context);
                cursor = factory.getCursor(context);
                rows = SubqueryRows.of(cursor);
                isOpen = true;
            }
            final int count = load(values);
            closeCursor();
            return count;
        } catch (QueryPendingException suspended) {
            throw suspended;
        } catch (Throwable th) {
            release(th);
            throw th;
        }
    }

    @Override
    public final @Nullable Throwable release(@Nullable Throwable failure) {
        failure = releaseState(failure);
        isOpen = false;
        rows = null;
        final RecordCursor open = cursor;
        cursor = null;
        return Misc.freeBestEffort(failure, open);
    }

    protected final void closeCursor() {
        isOpen = false;
        rows = null;
        final RecordCursor open = cursor;
        cursor = null;
        Misc.free(open);
    }

    protected final boolean isOpen() {
        return isOpen;
    }

    /**
     * Appends the values of the rows, those after the ones it appended before a wait, and returns their number.
     */
    protected abstract int load(ColumnBuffer values) throws SqlException;

    protected final void openCursor(ObjList<Function> operands, SqlExecutionContext context) throws SqlException {
        final RecordCursorFactory factory = operands.getQuick(0).getRecordCursorFactory();
        type = typeOf(factory);
        start(context);
        cursor = factory.getCursor(context);
        rows = SubqueryRows.of(cursor);
        isOpen = true;
    }

    protected abstract int published(Function function, ColumnBuffer values) throws SqlException;

    /**
     * Releases subclass-held state (such as zero-copy pins) before closing the open cursor.
     */
    protected @Nullable Throwable releaseState(@Nullable Throwable failure) {
        return failure;
    }

    protected abstract void start(SqlExecutionContext context);

    /**
     * The type of the first column of the sub-query of {@code factory}, the one that the reader takes.
     */
    protected abstract int typeOf(RecordCursorFactory factory) throws SqlException;

    /**
     * The first value not before the instant of the row, and the last one not after it.
     */
    private static final class Bounds extends Row {
        private final CursorBound bound = new CursorBound();
        private final TimestampDriver driver;

        private Bounds(int position, int timestampType) {
            super(position);
            driver = ColumnType.getTimestampDriver(timestampType);
        }

        @Override
        protected int append(@Nullable Record record, ColumnBuffer values) throws SqlException {
            bound.readValue(record, type, driver, position);
            values.append128(bound.getCeil(), bound.getFloor());
            return 1;
        }
    }

    /**
     * Reads the one row of a scalar sub-query.
     */
    private static abstract class Row extends NativeCursorReader {
        private final PublishedTimestampRecord publishedRecord = new PublishedTimestampRecord();
        private int count;
        private boolean isLoaded;

        private Row(int position) {
            super(position);
        }

        /**
         * Appends what {@code record} holds, or what a sub-query without a row stands for, and returns the number of values.
         */
        protected abstract int append(@Nullable Record record, ColumnBuffer values) throws SqlException;

        @Override
        protected final int load(ColumnBuffer values) throws SqlException {
            if (!isLoaded) {
                count = append(rows.ensureRows() ? rows.nextRow() : null, values);
                isLoaded = true;
            }
            if (rows.ensureRows()) {
                throw SqlException.$(position, "scalar sub-query returned more than one row");
            }
            return count;
        }

        @Override
        protected final int published(Function function, ColumnBuffer values) throws SqlException {
            type = function.getType();
            try {
                return append(publishedRecord.of(function), values);
            } finally {
                publishedRecord.of(null);
            }
        }

        @Override
        protected final void start(SqlExecutionContext context) {
            isLoaded = false;
        }

        @Override
        protected final int typeOf(RecordCursorFactory factory) throws SqlException {
            return ScalarSubQueryUtils.assertSingleColumn(factory, position).getColumnType(0);
        }

        private static final class PublishedTimestampRecord implements Record {
            private @Nullable Function function;

            @Override
            public long getTimestamp(int col) {
                return function.getTimestamp(null);
            }

            PublishedTimestampRecord of(@Nullable Function function) {
                this.function = function;
                return this;
            }
        }
    }

    private static final class Scalar extends Row {
        private final ComparedInstant instant = new ComparedInstant();
        private final Rounding rounding;
        private final StringSink sink = new StringSink();
        private final int slotType;

        private Scalar(int position, int slotType, Rounding rounding) {
            super(position);
            this.slotType = slotType;
            this.rounding = rounding;
        }

        @Override
        protected int append(@Nullable Record record, ColumnBuffer values) throws SqlException {
            final int tag = ColumnType.tagOf(type);
            switch (ColumnType.tagOf(slotType)) {
                case ColumnType.STRING -> {
                    sink.clear();
                    values.appendStr(record == null ? null : ScalarSubQueryUtils.readTextValue(record, tag, sink));
                }
                case ColumnType.DOUBLE ->
                        values.appendDouble(record == null ? Double.NaN : ScalarSubQueryUtils.readDoubleValue(record, tag));
                case ColumnType.LONG ->
                        values.appendLong(record == null ? Numbers.LONG_NULL : ScalarSubQueryUtils.readLongValue(record, tag));
                default -> {
                    final TimestampDriver driver = ColumnType.getTimestampDriver(slotType);
                    if (record == null || tag == ColumnType.NULL) {
                        values.appendLong(Numbers.LONG_NULL);
                    } else if (tag == ColumnType.TIMESTAMP) {
                        values.appendLong(driver.from(record.getTimestamp(0), type));
                    } else {
                        return appendInstant(record, driver, tag == ColumnType.VARCHAR, values);
                    }
                }
            }
            return 1;
        }

        private int appendInstant(Record record, TimestampDriver driver, boolean isUtf8, ColumnBuffer values) throws SqlException {
            final Utf8Sequence utf8 = isUtf8 ? record.getVarcharA(0) : null;
            final CharSequence text = isUtf8 ? null : record.getStrA(0);
            try {
                if (isUtf8) {
                    instant.ofText(driver, utf8);
                } else {
                    instant.ofText(driver, text);
                }
                if (rounding == Rounding.DOWN) {
                    values.appendLong(instant.getFloor(driver));
                    return 1;
                }
                final long value = instant.getCeil(driver);
                if (rounding == Rounding.EXACT && value != instant.getFloor(driver)) {
                    return 0;
                }
                values.appendLong(value);
                return 1;
            } catch (NumericException e) {
                final SqlException error = SqlException.$(position, "the cursor selected invalid timestamp value: ");
                throw isUtf8 ? error.put(utf8) : error.put(text);
            }
        }
    }

    private static final class Texts extends NativeCursorReader {
        private final IntList pinnedCounts = new IntList(8);
        private final ObjList<BufferOwner> pinnedOwners = new ObjList<>(8);
        private final ObjList<TableReaderSnapshot> pinnedSnapshots = new ObjList<>(4);
        private final ObjList<ColumnView> pinnedViews = new ObjList<>(8);
        private final StringSink sink = new StringSink();
        private final Utf8SplitString utf8 = new Utf8SplitString();
        private SqlExecutionCircuitBreaker breaker;
        private int count;
        private boolean isSpilled;
        private int pinnedChunkCount;
        private long pinnedDirectPooledBytes;
        private long pinnedPayloadBytes;
        private long pinnedTotalPooledBytes;
        private int pinnedTotalRows;
        // null for a sub-query that selects NULL
        private @Nullable Record.CharSequenceFunction text;

        private Texts(int position) {
            super(position);
        }

        @Override
        public int readInto(ObjList<Function> operands, SqlExecutionContext context, SlotValue target) throws SqlException {
            try {
                if (!isOpen()) {
                    openCursor(operands, context);
                }
                final int result = loadTexts(target, context);
                closeCursor();
                if (context.getCairoEngine() != null) {
                    final IntConsumer observer = context.getCairoEngine().getBatchTestHooks().getTextSlotZeroCopyObserver();
                    if (observer != null) {
                        observer.accept(target.isBufferOpen() ? 0 : 1);
                    }
                }
                return result;
            } catch (QueryPendingException suspended) {
                throw suspended;
            } catch (Throwable th) {
                release(th);
                throw th;
            }
        }

        @Override
        protected int load(ColumnBuffer values) {
            throw new UnsupportedOperationException();
        }

        @Override
        protected int published(Function function, ColumnBuffer values) {
            throw new UnsupportedOperationException();
        }

        @Override
        protected @Nullable Throwable releaseState(@Nullable Throwable failure) {
            isSpilled = false;
            pinnedChunkCount = 0;
            pinnedDirectPooledBytes = 0;
            pinnedPayloadBytes = 0;
            pinnedTotalPooledBytes = 0;
            pinnedTotalRows = 0;
            count = 0;
            breaker = null;
            text = null;
            clearPinnedViews();
            return unpinAll(failure);
        }

        @Override
        protected void start(SqlExecutionContext context) {
            count = 0;
            isSpilled = false;
            pinnedChunkCount = 0;
            pinnedDirectPooledBytes = 0;
            pinnedPayloadBytes = 0;
            pinnedTotalPooledBytes = 0;
            pinnedTotalRows = 0;
            clearPinnedViews();
            breaker = context.getCircuitBreaker();
            text = type == ColumnType.NULL ? null : SubqueryRows.textGetter(type);
        }

        /**
         * The other columns decide nothing.
         */
        @Override
        protected int typeOf(RecordCursorFactory factory) {
            return factory.getMetadata().getColumnType(0);
        }

        private static long estimateStringPayloadBytes(ColumnView col, int rows) {
            if (rows <= 0 || col.getLayout() == ColumnView.LAYOUT_ABSENT) {
                return 0L;
            }
            final long auxAddr = col.getAuxAddress();
            if (auxAddr == 0) {
                return 0L;
            }
            final long auxBytes = (long) (rows + 1) * Long.BYTES;
            if (col.isConstant()) {
                final long r = col.mappedRow(0);
                return auxBytes + Math.max(0L, Unsafe.getLong(auxAddr + ((r + 1) << 3)) - Unsafe.getLong(auxAddr + (r << 3)));
            }
            if (col.isIdentity()) {
                final int step = col.getIdentityStep();
                final long start = col.getIdentityStart();
                if (step == 1) {
                    return auxBytes + Math.max(0L, Unsafe.getLong(auxAddr + ((start + rows) << 3)) - Unsafe.getLong(auxAddr + (start << 3)));
                }
                if (step == -1) {
                    final long lo = start - (rows - 1);
                    return auxBytes + Math.max(0L, Unsafe.getLong(auxAddr + ((start + 1) << 3)) - Unsafe.getLong(auxAddr + (lo << 3)));
                }
            }
            return BatchCopier.copyBytes(col, ColumnType.STRING, 0, rows);
        }

        private static boolean isBackedByPooledStorage(@Nullable BufferOwner owner) {
            for (BufferOwner cur = owner; cur != null; cur = cur.getPages()) {
                if (cur instanceof PooledStorage) {
                    return true;
                }
            }
            return false;
        }

        private static boolean isWindowRatioExceeded(long pooledBytes, long payloadBytes) {
            if (pooledBytes <= 0) {
                return false;
            }
            final long maxPooled = payloadBytes <= (Long.MAX_VALUE >>> 2) ? (payloadBytes << 2) : Long.MAX_VALUE;
            return pooledBytes > maxPooled;
        }

        private static boolean isMemoryTight(long pooledBytes, @Nullable MemoryTracker tracker) {
            if (pooledBytes <= 0 || tracker == null || !tracker.hasLimit()) {
                return false;
            }
            final long limit = tracker.getLimit();
            return pooledBytes > (limit >>> 2) || tracker.getUsed() > limit - (limit >>> 2);
        }

        private void appendBatch(ResultBatch batch, ColumnBuffer values) {
            final int rem = batch.remaining();
            assert rem > 0;
            final ColumnView col = batch.mappedColumn(0);
            if (col != null && !col.hasRowErrors()) {
                final int layout = col.getLayout();
                if (layout == ColumnView.LAYOUT_ABSENT) {
                    values.appendStr(null);
                    count += 1;
                    batch.skip(rem);
                    return;
                }
                if (layout == ColumnView.LAYOUT_STRING) {
                    final int n = col.isConstant() ? 1 : rem;
                    values.appendColumn(col, 0, n);
                    count += n;
                    batch.skip(rem);
                    return;
                }
                if (layout == ColumnView.LAYOUT_VARCHAR || layout == ColumnView.LAYOUT_VARCHAR_SLICE || layout == ColumnView.LAYOUT_DICT) {
                    final int n = col.isConstant() ? 1 : rem;
                    for (int i = 0; i < n; i++) {
                        final Utf8Sequence value = col.varchar(i, utf8);
                        values.appendStr(value != null ? Utf8s.utf8ToUtf16OrView(value, sink) : null);
                    }
                    count += n;
                    batch.skip(rem);
                    return;
                }
                if (layout == ColumnView.LAYOUT_FIXED && ColumnType.tagOf(type) == ColumnType.SYMBOL) {
                    final SymbolTable symbols = col.getSymbolTable();
                    if (symbols != null) {
                        final int n = col.isConstant() ? 1 : rem;
                        for (int i = 0; i < n; i++) {
                            final int key = Unsafe.getInt(col.fixedAddress(i, 2));
                            values.appendStr(key != SymbolTable.VALUE_IS_NULL ? symbols.valueOf(key) : null);
                        }
                        count += n;
                        batch.skip(rem);
                        return;
                    }
                }
            }
            for (int i = 0; i < rem; i++) {
                values.appendStr(text.get(batch.nextRow(), 0, sink));
                count++;
            }
        }

        private void clearPinnedViews() {
            for (int i = 0, n = pinnedViews.size(); i < n; i++) {
                pinnedViews.getQuick(i).ofAbsent();
            }
            pinnedCounts.clear();
        }

        private int loadBatch(ResultBatch batch, SlotValue target, SqlExecutionContext context) {
            final MemoryTracker tracker = context.getMemoryTracker();
            if (!isSpilled) {
                while (true) {
                    breaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    if (!batch.ensureRows()) {
                        if (pinnedChunkCount == 0) {
                            target.publishEmptyString();
                            return 0;
                        }
                        // Final 4x window-ratio check: release oversized PooledStorage windows
                        // (e.g. wide Parquet/direct_io tables returning narrow text) before
                        // handing the slot to the outer query. SnapshotPages (mmap) has
                        // pinnedTotalPooledBytes == 0 and never copies.
                        if (isWindowRatioExceeded(pinnedTotalPooledBytes, pinnedPayloadBytes)) {
                            spillPinnedToBuffer(target, context);
                            target.publishBuffer();
                            return count;
                        }
                        target.publishChunks(pinnedViews, pinnedCounts, pinnedChunkCount, context);
                        return pinnedTotalRows;
                    }
                    if (!tryPinBatch(batch, tracker)) {
                        if (pinnedChunkCount > 0) {
                            spillPinnedToBuffer(target, context);
                        }
                        isSpilled = true;
                        final ColumnBuffer values = target.openBuffer(context);
                        appendBatch(batch, values);
                        break;
                    }
                    batch.skip(batch.remaining());
                }
            }

            final ColumnBuffer values = target.openBuffer(context);
            while (batch.ensureRows()) {
                breaker.statefulThrowExceptionIfTrippedTimeThrottled();
                appendBatch(batch, values);
            }
            target.publishBuffer();
            return count;
        }

        private int loadRows(SlotValue target, SqlExecutionContext context) {
            if (!isSpilled) {
                if (!rows.ensureRows()) {
                    target.publishEmptyString();
                    return 0;
                }
                isSpilled = true;
            }
            final ColumnBuffer values = target.openBuffer(context);
            while (rows.ensureRows()) {
                breaker.statefulThrowExceptionIfTripped();
                values.appendStr(text.get(rows.nextRow(), 0, sink));
                count++;
            }
            target.publishBuffer();
            return count;
        }

        private int loadTexts(SlotValue target, SqlExecutionContext context) {
            if (text == null) {
                // one NULL stands for those of all rows
                if (!rows.ensureRows()) {
                    target.publishEmptyString();
                    return 0;
                }
                target.publishAbsent();
                return 1;
            }
            return rows instanceof ResultBatch batch ? loadBatch(batch, target, context) : loadRows(target, context);
        }

        private void recordPinnedChunk(ColumnView col, int chunkRows, long payloadBytes) {
            ColumnView dst = pinnedViews.getQuiet(pinnedChunkCount);
            if (dst == null) {
                dst = new ColumnView();
                pinnedViews.extendAndSet(pinnedChunkCount, dst);
            }
            dst.copyFrom(col);
            pinnedCounts.add(chunkRows);
            pinnedChunkCount++;
            pinnedTotalRows += chunkRows;
            pinnedPayloadBytes += payloadBytes;
        }

        private void rollbackNewPins(int ownersMark, int snapshotsMark, long directMark, long totalMark) {
            Throwable failure = null;
            for (int i = pinnedOwners.size() - 1; i >= ownersMark; i--) {
                final BufferOwner owner = pinnedOwners.getQuick(i);
                try {
                    failure = owner.unpin(failure);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            pinnedOwners.setPos(ownersMark);
            for (int i = pinnedSnapshots.size() - 1; i >= snapshotsMark; i--) {
                failure = Misc.freeBestEffort(failure, pinnedSnapshots.getQuick(i));
            }
            pinnedSnapshots.setPos(snapshotsMark);
            pinnedDirectPooledBytes = directMark;
            pinnedTotalPooledBytes = totalMark;
            CairoException.rethrowCleanupFailure(failure);
        }

        private void spillPinnedToBuffer(SlotValue target, SqlExecutionContext context) {
            Throwable primary = null;
            try {
                final ColumnBuffer values = target.openBuffer(context);
                for (int i = 0; i < pinnedChunkCount; i++) {
                    final ColumnView chunk = pinnedViews.getQuick(i);
                    final int chunkRows = pinnedCounts.getQuick(i);
                    if (chunk.getLayout() == ColumnView.LAYOUT_ABSENT) {
                        values.appendStr(null);
                        count += 1;
                    } else {
                        values.appendColumn(chunk, 0, chunkRows);
                        count += chunkRows;
                    }
                }
            } catch (Throwable th) {
                primary = th;
                throw th;
            } finally {
                clearPinnedViews();
                pinnedChunkCount = 0;
                pinnedDirectPooledBytes = 0;
                pinnedPayloadBytes = 0;
                pinnedTotalPooledBytes = 0;
                pinnedTotalRows = 0;
                final Throwable cleanup = unpinAll(primary);
                if (primary == null) {
                    CairoException.rethrowCleanupFailure(cleanup);
                }
            }
        }

        private boolean tryPinBatch(ResultBatch batch, @Nullable MemoryTracker tracker) {
            final int rem = batch.remaining();
            assert rem > 0;
            final ColumnView col = batch.mappedColumn(0);
            if (col == null || col.hasRowErrors()) {
                return false;
            }
            final int layout = col.getLayout();
            if (layout == ColumnView.LAYOUT_ABSENT) {
                if (pinnedTotalRows == Integer.MAX_VALUE) {
                    return false;
                }
                ColumnView dst = pinnedViews.getQuiet(pinnedChunkCount);
                if (dst == null) {
                    dst = new ColumnView();
                    pinnedViews.extendAndSet(pinnedChunkCount, dst);
                }
                dst.ofAbsent();
                pinnedCounts.add(1);
                pinnedChunkCount++;
                pinnedTotalRows += 1;
                return true;
            }
            if (layout != ColumnView.LAYOUT_STRING) {
                return false;
            }
            final int chunkRows = col.isConstant() ? 1 : rem;
            if (chunkRows > Integer.MAX_VALUE - pinnedTotalRows) {
                return false;
            }
            if (col.getDataOwner() != null && col.canRetain()) {
                final int ownersMark = pinnedOwners.size();
                final int snapshotsMark = pinnedSnapshots.size();
                final long prevDirectPooled = pinnedDirectPooledBytes;
                final long prevTotalPooled = pinnedTotalPooledBytes;
                final long prevPayload = pinnedPayloadBytes;
                if (!tryPinOwner(col.getDataOwner(), true) || !tryPinOwner(col.getMappingOwner(), true)) {
                    rollbackNewPins(ownersMark, snapshotsMark, prevDirectPooled, prevTotalPooled);
                    return false;
                }
                final boolean isPooledChunk = isBackedByPooledStorage(col.getDataOwner()) || isBackedByPooledStorage(col.getMappingOwner());
                final long payloadBytes = isPooledChunk ? estimateStringPayloadBytes(col, chunkRows) : 0L;
                final boolean isNewDirectPooled = pinnedDirectPooledBytes > prevDirectPooled;
                final boolean isNewPagePooled = (pinnedTotalPooledBytes - pinnedDirectPooledBytes) > (prevTotalPooled - prevDirectPooled);
                // Guard 1: tight MemoryTracker budget -> spill immediately so window buffers return to the pool.
                // Guard 2: 4x window-ratio check on completed prior windows whenever a new window/chunk arrives.
                if (isMemoryTight(pinnedTotalPooledBytes, tracker)
                        || (isNewDirectPooled && isWindowRatioExceeded(prevDirectPooled, prevPayload))
                        || (isNewPagePooled && isWindowRatioExceeded(prevTotalPooled, prevPayload))) {
                    rollbackNewPins(ownersMark, snapshotsMark, prevDirectPooled, prevTotalPooled);
                    return false;
                }
                recordPinnedChunk(col, chunkRows, payloadBytes);
                return true;
            }
            if (col.isNativePage() && col.getDataOwner() == null && col.isIdentity()) {
                final TableScan scan = batch.getProjectionScan();
                final TableReaderSnapshot snapshot = scan != null ? scan.getSnapshot() : null;
                if (snapshot != null) {
                    if (pinnedSnapshots.indexOf(snapshot) < 0) {
                        pinnedSnapshots.checkCapacity(pinnedSnapshots.size() + 1);
                        snapshot.retain();
                        pinnedSnapshots.add(snapshot);
                    }
                    recordPinnedChunk(col, chunkRows, 0L);
                    return true;
                }
            }
            return false;
        }

        private boolean tryPinOwner(@Nullable BufferOwner owner, boolean isDirect) {
            if (owner == null || pinnedOwners.indexOf(owner) >= 0) {
                return true;
            }
            pinnedOwners.checkCapacity(pinnedOwners.size() + 1);
            if (!owner.tryPin()) {
                return false;
            }
            pinnedOwners.add(owner);
            if (owner instanceof PooledStorage ps) {
                final long cap = Math.max(ps.getCapacity(), ps.getRowBytes());
                pinnedTotalPooledBytes += cap;
                if (isDirect) {
                    pinnedDirectPooledBytes += cap;
                }
            }
            return tryPinOwner(owner.getPages(), false);
        }

        private @Nullable Throwable unpinAll(@Nullable Throwable failure) {
            for (int i = pinnedOwners.size() - 1; i >= 0; i--) {
                final BufferOwner owner = pinnedOwners.getQuick(i);
                try {
                    failure = owner.unpin(failure);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            pinnedOwners.clear();
            for (int i = pinnedSnapshots.size() - 1; i >= 0; i--) {
                failure = Misc.freeBestEffort(failure, pinnedSnapshots.getQuick(i));
            }
            pinnedSnapshots.clear();
            return failure;
        }
    }
}
