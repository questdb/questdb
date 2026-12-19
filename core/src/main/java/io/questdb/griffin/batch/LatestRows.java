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
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of an input a join may pair again, or a LATEST ON emits, the latest of each key slot among them, which the
 * owner names by handles. Over the rows of a table scan of native partitions, which keeps its frames for them, a handle
 * is the row's frame row id and nothing else is kept: an output gathers the values of its rows from the frames when it
 * publishes them, see {@link FrameRows}. So it is over a table with Parquet partitions for an owner that publishes each
 * row once, whose publishes decode the rows' frames once more, unless an index read selects the rows, which decodes only
 * them. Over any other input, and over Parquet partitions for a join, whose rows would decode again for each output, a
 * handle is a row the owner appended to {@link BatchPageRows}, which holds the storage of the row's batch where the
 * batch's owners let it and a copy otherwise, and superseded rows stay until a compaction, which the owner calls while
 * no output maps the rows, see {@link CopiedRows}. Each execution takes one of the two. A key map numbers the slots
 * densely in the order its keys arrive, see {@link #slotOf}.
 * <p>
 * The copies of the rows of a scan of explicit reads with columns of variable size, which a join pairs again, pin the
 * storage of their batches up to their share of the query's limit, and keep the rows past it by the locators of the
 * scan's rows, whose located columns a publish reads back, see {@link BatchPageRows.Policy#PIN_THEN_LOCATE}.
 */
final class LatestRows implements QuietCloseable {
    static final long NULL_ROW = Numbers.LONG_NULL;
    private final CopiedRows copiedRows;
    // the fetcher of the copies that keep rows by locator past their share, see isDemoting, or null
    private final BatchPageRows.@Nullable Fetcher fetcher;
    // over a scan that keeps its frames, or null
    private final @Nullable FrameRows frameRows;
    // the copies keep the rows of frameRows past their share by locator, as the scan reads explicitly
    private final boolean isDemoting;
    // the owner publishes each row once, so the scan keeps the rows of Parquet frames too
    private final boolean isPublishedOnce;
    private final RecordMetadata metadata;
    // per slot, the handle of its latest row, NULL_ROW while it has none
    private final DirectLongList slotRows = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT, true);
    private int liveCount;
    // the rows of the execution
    private Store store;

    private LatestRows(RecordMetadata metadata, @Nullable RetainedRows scanRows, boolean isPublishedOnce) throws SqlException {
        this(metadata, scanRows, isPublishedOnce, false);
    }

    private LatestRows(RecordMetadata metadata, @Nullable RetainedRows scanRows, boolean isPublishedOnce, boolean isDemoting) throws SqlException {
        assert !isDemoting || scanRows != null && !isPublishedOnce;
        this.isPublishedOnce = isPublishedOnce;
        this.isDemoting = isDemoting;
        this.metadata = metadata;
        copiedRows = new CopiedRows(metadata);
        frameRows = scanRows != null ? new FrameRows(scanRows, metadata.getColumnCount()) : null;
        fetcher = isDemoting ? new BatchPageRows.Fetcher(frameRows.fetch, metadata.getColumnCount()) : null;
        store = copiedRows;
    }

    /**
     * The latest rows of {@code input}, whose rows {@code metadata} describes, see {@link LatestRows}. Over a scan that
     * the input delivers unchanged, see {@link BatchPipeline#retainScanRows}, the scan keeps its rows; the input's
     * batches are kept in place for the executions that copy.
     */
    static LatestRows of(RecordMetadata metadata, BatchPipeline input) throws SqlException {
        // over explicit reads only rows with columns of variable size pin storage, which the copies keep by locator
        final boolean isExplicitRead = !input.retainsNativePages();
        final RetainedRows scanRows = !isExplicitRead || BatchPageRows.hasWideColumns(metadata) ? input.retainScanRows(null) : null;
        input.retainOutput();
        return new LatestRows(metadata, scanRows, false, isExplicitRead && scanRows != null);
    }

    /**
     * The latest rows of the input of an operator that publishes each of them once, whose rows {@code metadata}
     * describes, see {@link LatestRows}: {@code segment} is the driver segment the operator is the first stage over, or
     * null. Where its drivers deliver the rows of its scan unchanged, the rows an index read selects included, see
     * {@link DriverSegment#retainSelectedRows}, the scan keeps its rows: a scan that keeps its pages mapped every column of
     * them, and a scan of explicit reads the columns it locates, whose rows the copies keep by locator, see
     * {@link CopiedRows}. A scan of explicit reads reads first the columns the operator chooses the rows by, its key
     * columns {@code keyColumns}, its timestamp {@code timestampIndex}, -1 for an operator that reads none, and those
     * the stages before it read, and leaves the others it locates to the publishes, see
     * {@link RowRetention#retainRows}. A scan that keeps its pages mapped decodes every column of a Parquet frame
     * first, as the copies of the rows an index read selects in one take every column from the batches. The operator
     * keeps its input batches in place for the executions that copy, see {@link BatchOperator#retainsInput}.
     */
    static LatestRows of(RecordMetadata metadata, @Nullable DriverSegment segment, IntList keyColumns, int timestampIndex) throws SqlException {
        if (segment == null) {
            return new LatestRows(metadata, null, true);
        }
        if (segment.retainsNativePages()) {
            return new LatestRows(metadata, segment.retainSelectedRows(null), true);
        }
        final IntHashSet earlyColumns = new IntHashSet();
        for (int i = 0, n = keyColumns.size(); i < n; i++) {
            earlyColumns.add(keyColumns.getQuick(i));
        }
        if (timestampIndex >= 0) {
            earlyColumns.add(timestampIndex);
        }
        return new LatestRows(metadata, segment.retainSelectedRows(earlyColumns), true);
    }

    /**
     * The slot of the key of the record's row, or -1 when the map lacks the key.
     */
    static int findSlot(Map map, Record record, RecordSink sink) {
        final MapKey key = map.withKey();
        sink.copy(record, key);
        final MapValue value = key.findValue();
        return value == null ? -1 : value.getInt(0);
    }

    /**
     * The slot of the key of the record's row; a new key takes the slot after the last.
     */
    static int slotOf(Map map, Record record, RecordSink sink) {
        final MapKey key = map.withKey();
        sink.copy(record, key);
        final MapValue value = key.createValue();
        if (value.isNew()) {
            value.putInt(0, (int) map.size() - 1);
        }
        return value.getInt(0);
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(release(null));
        Misc.free(slotRows);
        Misc.free(copiedRows);
        Misc.free(frameRows);
        Misc.free(fetcher);
    }

    /**
     * Keeps row {@code row} of the batch and returns its handle. The stage before keeps the batch's storage unwritten
     * for the rows that hold it. A row whose deferred projection fails is not kept.
     */
    long append(BatchView batch, int row) {
        return store.append(batch, row);
    }

    /**
     * Keeps rows {@code [rowLo, rowHi)} of the batch, as {@link #append(BatchView, int)} does, and adds their handles to
     * {@code handles} in order. A row whose deferred projection fails keeps none of them.
     */
    void append(BatchView batch, int rowLo, int rowHi, DirectLongList handles) {
        store.append(batch, rowLo, rowHi, handles);
    }

    /**
     * Keeps the latest row of each slot.
     */
    void compact() {
        compact(null, 0);
    }

    /**
     * Keeps the latest row of each slot and the rows of the handles of {@code retained} from {@code retainedLo} on,
     * which follow each other and which it renumbers in place.
     */
    void compact(@Nullable DirectLongList retained, int retainedLo) {
        store.compact(retained, retainedLo, null);
    }

    /**
     * Keeps the latest row of each slot that {@code slotMap} keeps. The map gives each slot its new one, or -1 to drop
     * it; the slots it keeps keep their order.
     */
    void compact(DirectIntList slotMap) {
        store.compact(null, 0, slotMap);
        int slotCount = 0;
        liveCount = 0;
        for (int slot = 0, n = (int) slotRows.size(); slot < n; slot++) {
            final int target = slotMap.get(slot);
            if (target >= 0) {
                assert target <= slot;
                final long row = slotRows.get(slot);
                slotRows.set(target, row);
                if (row != NULL_ROW) {
                    liveCount++;
                }
                slotCount = target + 1;
            }
        }
        slotRows.setPos(slotCount);
    }

    /**
     * Makes room for the slots below {@code slotCount} at once, for an owner that sets the slots of a batch next, rather
     * than slot by slot.
     */
    void ensureSlots(int slotCount) {
        slotRows.ensureCapacity(slotCount - slotRows.size());
    }

    /**
     * The handle of the latest row of the slot, or {@link #NULL_ROW} while the slot has none.
     */
    long get(int slot) {
        return slot < slotRows.size() ? slotRows.get(slot) : NULL_ROW;
    }

    /**
     * Whether enough superseded rows have accumulated to pay for a compaction.
     */
    boolean isCompactionDue() {
        return isCompactionDue(0);
    }

    /**
     * Whether to compact, keeping the latest rows and the {@code retained} rows the owner holds beside them.
     */
    boolean isCompactionDue(int retained) {
        return store.isCompactionDue(retained);
    }

    /**
     * Whether the publishes of an owner that publishes each row once read the values of the rows of the open execution
     * back, from the files of a scan of explicit reads or from Parquet frames, rather than map native pages and copies.
     */
    boolean isReadingBack() {
        return store == frameRows ? !frameRows.rows.isRepublishCheap() : copiedRows.isLocating;
    }

    /**
     * Records the batch of the {@code count} rows the owner published last into the output, from its first column on,
     * with {@code batches}, where the publishes read their rows back: the values of the columns the publish read back,
     * and the memory its fetch keeps, see {@link EmittedBatches#measure}.
     */
    void measure(EmittedBatches batches, BatchView output, int count) {
        if (isReadingBack()) {
            batches.measure(count, EmittedBatches.valueBytes(output, 0, metadata, count, frameRows.rows), frameRows.fetch.getHeldBytes());
        }
    }

    /**
     * Binds the execution, once the input the rows come from is open, and takes the rows of its scan's frames where the
     * scan reads native partitions alone.
     */
    void open(SqlExecutionContext executionContext) {
        slotRows.setMemoryTracker(executionContext.getMemoryTracker());
        slotRows.reopen();
        slotRows.clear();
        liveCount = 0;
        // a join's row of a Parquet frame would decode again for each output that publishes it, and the rows an index
        // read selects in a Parquet frame are all the frame decodes for them
        store = frameRows != null && (frameRows.rows.isRepublishCheap() || isPublishedOnce && frameRows.isEveryColumnLocated()) ? frameRows : copiedRows;
        store.open(executionContext);
    }

    /**
     * Publishes the rows of the {@code count} handles of {@code rows} from {@code lo} on, {@link #NULL_ROW} for a NULL
     * row, into the output from column {@code offset} on, through the output's index lists {@code mappingSlot} and the
     * one after it. Either keeps the error of a row for its reader.
     */
    void publish(DirectLongList rows, int lo, int count, BatchView output, int offset, int mappingSlot) {
        store.publish(rows, lo, count, output, offset, mappingSlot);
    }

    /**
     * Adds what the rows of the open execution keep to {@code sink}: the scan row ids of their rows, and the decodes of
     * Parquet frames their publishes made, or the locators and copies of the rows they appended, and the times those
     * moved to the copy from the storage of their batches.
     */
    void readEvidence(ExchangeEvidence sink) {
        sink.addLatestRows(store == frameRows, store == frameRows ? 0 : copiedRows.rows.getOwnerCompactions());
        if (store == frameRows || copiedRows.isLocating) {
            frameRows.rows.readEvidence(sink);
        } else if (isDemoting) {
            sink.addRowStoreShare(copiedRows.rows.getPeakPinnedCapacity(), copiedRows.rows.getDemotedRows());
            frameRows.rows.readEvidence(sink);
        }
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        slotRows.close();
        return store.release(failure);
    }

    /**
     * Tells the publishes that follow that they return to each other's frames, as an emission of every kept row in an
     * order of the owner's does: the Parquet frames of the scan's rows stay decoded for them while they take at most
     * half the memory the query's limit leaves, see {@link RetainedRows#revisit}.
     */
    void revisitFrames() {
        if (store == frameRows && !frameRows.rows.isRepublishCheap()) {
            frameRows.revisitFrames();
        }
    }

    /**
     * Makes {@code row}, a handle of these rows, the latest row of the slot.
     */
    void set(int slot, long row) {
        assert row != NULL_ROW;
        while (slotRows.size() <= slot) {
            slotRows.add(NULL_ROW);
        }
        if (slotRows.get(slot) == NULL_ROW) {
            liveCount++;
        }
        slotRows.set(slot, row);
    }

    /**
     * Keeps rows {@code [rowLo, rowHi)} of the batch, which {@code record} reads, as the latest rows of their key
     * slots, a later row of a slot replacing an earlier one, and adds the slot of each row kept to {@code upsertSlots}
     * when given. Without a map only the last row is kept, in slot 0.
     */
    void upsert(BatchView batch, BatchRecord record, int rowLo, int rowHi, @Nullable Map map, @Nullable RecordSink sink,
                @Nullable DirectIntList upsertSlots) {
        store.upsert(batch, record, rowLo, rowHi, map, sink, upsertSlots);
    }

    private abstract static class Store implements QuietCloseable {
        abstract long append(BatchView batch, int row);

        abstract void append(BatchView batch, int rowLo, int rowHi, DirectLongList handles);

        /**
         * Compacts the rows to the latest of each slot, of those {@code slotMap} keeps when given, and those of
         * {@code retained} from {@code retainedLo} on, renumbering the handles of the slots and of {@code retained}.
         */
        abstract void compact(@Nullable DirectLongList retained, int retainedLo, @Nullable DirectIntList slotMap);

        abstract boolean isCompactionDue(int retained);

        abstract void open(SqlExecutionContext executionContext);

        abstract void publish(DirectLongList handles, int lo, int count, BatchView output, int offset, int mappingSlot);

        abstract @Nullable Throwable release(@Nullable Throwable failure);

        abstract void upsert(BatchView batch, BatchRecord record, int rowLo, int rowHi, @Nullable Map map, @Nullable RecordSink sink,
                             @Nullable DirectIntList upsertSlots);
    }

    /**
     * Latest rows as locators of the rows appended to {@link BatchPageRows}, which publish {@link BatchPageRows#NULL_ROW}
     * for {@link #NULL_ROW}. For an owner that publishes each row once, over a scan that locates some of the columns of
     * its rows, such as a scan of explicit reads, the rows keep those columns by locator and a copy of the others, and a
     * publish reads them back, see {@link BatchPageRows.Policy#LOCATE}.
     */
    private final class CopiedRows extends Store {
        private final BatchCopier copier;
        // the rows of a publish, by their index among the rows
        private final DirectIntList indexes = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
        // per row, whether a compaction keeps it, and then its index after the compaction
        private final DirectIntList kept = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
        private final BatchPageRows rows;
        private boolean compactEarly;
        private BatchView copy;
        // the rows of the execution keep the columns the scan's rows locate by locator, see frameRows
        private boolean isLocating;
        private BatchView spare;

        private CopiedRows(RecordMetadata metadata) throws SqlException {
            final int columnCount = metadata.getColumnCount();
            copier = BatchCopier.forExecution(metadata);
            rows = new BatchPageRows(metadata);
            copy = new BatchView(columnCount);
            spare = new BatchView(columnCount);
        }

        @Override
        public void close() {
            Misc.free(rows);
            Misc.free(copy);
            Misc.free(spare);
            Misc.free(kept);
            Misc.free(indexes);
        }

        @Override
        long append(BatchView batch, int row) {
            final int index = rows.size();
            rows.append(batch, row, row + 1, copier, copy);
            return index;
        }

        @Override
        void append(BatchView batch, int rowLo, int rowHi, DirectLongList handles) {
            final int first = rows.size();
            rows.append(batch, rowLo, rowHi, copier, copy);
            for (int row = first, n = rows.size(); row < n; row++) {
                handles.add(row);
            }
        }

        @Override
        void compact(@Nullable DirectLongList retained, int retainedLo, @Nullable DirectIntList slotMap) {
            final int size = rows.size();
            if (kept.getCapacity() < size) {
                kept.setCapacity(size);
            }
            kept.setPos(size);
            kept.zero(-1);
            for (int slot = 0, n = (int) slotRows.size(); slot < n; slot++) {
                final long row = slotRows.get(slot);
                if (row != NULL_ROW && (slotMap == null || slotMap.get(slot) >= 0)) {
                    kept.set(row, 0);
                }
            }
            final long retainedHi = retained != null ? retained.size() : 0;
            for (long i = retainedLo; i < retainedHi; i++) {
                kept.set(retained.get(i), 0);
            }
            rows.compact(kept, copier, copy, spare);
            final BatchView compacted = spare;
            spare = copy;
            copy = compacted;
            for (int slot = 0, n = (int) slotRows.size(); slot < n; slot++) {
                final long row = slotRows.get(slot);
                if (row != NULL_ROW && (slotMap == null || slotMap.get(slot) >= 0)) {
                    slotRows.set(slot, kept.get(row));
                }
            }
            for (long i = retainedLo; i < retainedHi; i++) {
                retained.set(i, kept.get(retained.get(i)));
            }
        }

        @Override
        boolean isCompactionDue(int retained) {
            final int live = liveCount + retained;
            final int superseded = rows.size() - live;
            // Under a limit LATEST ON competes with the drivers producing the next batches. Drop pages held by
            // superseded rows before another batch can double the retained payload. Waiting for at least half
            // the live set and a full batch still amortizes each pass over the slots and rows.
            if (compactEarly) {
                return superseded >= Math.max(live / 2, BatchRuntime.BATCH_ROW_COUNT);
            }
            return superseded > Math.max(live, BatchRuntime.BATCH_ROW_COUNT);
        }

        @Override
        void open(SqlExecutionContext executionContext) {
            final MemoryTracker memoryTracker = executionContext.getMemoryTracker();
            compactEarly = isPublishedOnce && memoryTracker != null && memoryTracker.hasLimit();
            copy.open(memoryTracker);
            spare.open(memoryTracker);
            kept.setMemoryTracker(memoryTracker);
            indexes.setMemoryTracker(memoryTracker);
            isLocating = isPublishedOnce && frameRows != null && frameRows.hasLocatedColumns();
            if (isDemoting) {
                frameRows.rows.open(executionContext);
                fetcher.open(memoryTracker);
                rows.open(executionContext, false, frameRows.rows, BatchPageRows.Policy.PIN_THEN_LOCATE, copier, copy);
            } else if (isLocating) {
                rows.open(executionContext, false, frameRows.rows, BatchPageRows.Policy.LOCATE, copier, copy);
                frameRows.rows.open(executionContext);
            } else {
                rows.open(executionContext, false, copier, copy);
            }
        }

        /**
         * Publishes the rows of the handles, as {@link LatestRows#publish} does; one whose read back waits throws
         * {@link io.questdb.griffin.QueryPendingException} under a task-wait sink, and the owner publishes the same
         * handles again once the wait fires, changing no rows meanwhile.
         */
        @Override
        void publish(DirectLongList handles, int lo, int count, BatchView output, int offset, int mappingSlot) {
            indexes.clear();
            if (indexes.getCapacity() < count) {
                indexes.setCapacity(count);
            }
            for (int i = 0; i < count; i++) {
                final long row = handles.get(lo + i);
                indexes.add(row == NULL_ROW ? BatchPageRows.NULL_ROW : (int) row);
            }
            if (isDemoting) {
                rows.publishAll(indexes.getAddress(), count, copy, output, offset, mappingSlot, fetcher);
            } else {
                // a fetch that waits leaves the publish to the owner's retry, which publishes the same handles; every row
                // of a scan that serves row ids is located, so the rows of a publish are of one kind
                final int published = rows.publish(indexes.getAddress(), count, copy, output, offset, mappingSlot, isLocating ? frameRows.fetch : null);
                assert published == count;
            }
        }

        @Override
        @Nullable Throwable release(@Nullable Throwable failure) {
            if (isLocating) {
                failure = frameRows.rows.release(failure);
            }
            try {
                rows.release();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            failure = copy.release(failure);
            failure = spare.release(failure);
            kept.close();
            indexes.close();
            if (isDemoting) {
                failure = fetcher.release(failure);
                failure = frameRows.rows.release(failure);
            }
            return failure;
        }

        @Override
        void upsert(BatchView batch, BatchRecord record, int rowLo, int rowHi, @Nullable Map map, @Nullable RecordSink sink,
                    @Nullable DirectIntList upsertSlots) {
            if (map == null) {
                set(0, append(batch, rowHi - 1));
                if (upsertSlots != null) {
                    upsertSlots.add(0);
                }
                return;
            }
            final int first = rows.size();
            rows.append(batch, rowLo, rowHi, copier, copy);
            for (int row = rowLo; row < rowHi; row++) {
                final int slot = slotOf(map, record.at(row), sink);
                set(slot, first + row - rowLo);
                if (upsertSlots != null) {
                    upsertSlots.add(slot);
                }
            }
        }
    }

    /**
     * Latest rows as the frame row ids of rows of a table scan that keeps its rows: a slot holds the frame row id of its
     * latest row and nothing else, and a publish reads the values of its rows from the scan's frames, mapping their
     * native pages, see {@link RowFetch#fetch}.
     */
    private final class FrameRows extends Store {
        private final int columnCount;
        private final RowFetch fetch;
        private final RetainedRows rows;
        private @Nullable MemoryTracker memoryTracker;

        private FrameRows(RetainedRows rows, int columnCount) {
            this.rows = rows;
            this.columnCount = columnCount;
            this.fetch = rows.newFetch();
        }

        @Override
        public void close() {
            // the scan owns its rows
        }

        @Override
        long append(BatchView batch, int row) {
            return RetainedRows.locator(batch, row);
        }

        @Override
        void append(BatchView batch, int rowLo, int rowHi, DirectLongList handles) {
            for (int row = rowLo; row < rowHi; row++) {
                handles.add(RetainedRows.locator(batch, row));
            }
        }

        @Override
        void compact(@Nullable DirectLongList retained, int retainedLo, @Nullable DirectIntList slotMap) {
        }

        /**
         * Whether a publish by locator reads a column, see {@link RetainedRows#isLocated}.
         */
        boolean hasLocatedColumns() {
            for (int i = 0; i < columnCount; i++) {
                if (rows.isLocated(i)) {
                    return true;
                }
            }
            return false;
        }

        @Override
        boolean isCompactionDue(int retained) {
            return false;
        }

        /**
         * Whether a publish by locator reads every column, see {@link RetainedRows#isLocated}: the rows keep nothing
         * but the locators of their rows.
         */
        boolean isEveryColumnLocated() {
            for (int i = 0; i < columnCount; i++) {
                if (!rows.isLocated(i)) {
                    return false;
                }
            }
            return true;
        }

        @Override
        void open(SqlExecutionContext executionContext) {
            memoryTracker = executionContext.getMemoryTracker();
            rows.open(executionContext);
        }

        @Override
        void publish(DirectLongList handles, int lo, int count, BatchView output, int offset, int mappingSlot) {
            // every output of a join that keeps latest rows has rows
            assert count > 0;
            fetch.fetch(handles, lo, count, output, offset, mappingSlot);
        }

        @Override
        @Nullable Throwable release(@Nullable Throwable failure) {
            memoryTracker = null;
            return rows.release(failure);
        }

        void revisitFrames() {
            final long available = memoryTracker != null ? memoryTracker.getAvailableBytes() : Long.MAX_VALUE;
            rows.revisit(available == Long.MAX_VALUE ? Long.MAX_VALUE : Math.max(available, 0) / 2);
        }

        @Override
        void upsert(BatchView batch, BatchRecord record, int rowLo, int rowHi, @Nullable Map map, @Nullable RecordSink sink,
                    @Nullable DirectIntList upsertSlots) {
            if (map == null) {
                set(0, RetainedRows.locator(batch, rowHi - 1));
                if (upsertSlots != null) {
                    upsertSlots.add(0);
                }
                return;
            }
            for (int row = rowLo; row < rowHi; row++) {
                final int slot = slotOf(map, record.at(row), sink);
                set(slot, RetainedRows.locator(batch, row));
                if (upsertSlots != null) {
                    upsertSlots.add(slot);
                }
            }
        }
    }
}
