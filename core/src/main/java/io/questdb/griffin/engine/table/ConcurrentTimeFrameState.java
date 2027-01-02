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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.continuation.FiberEventWaitQueue;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.engine.table.ConcurrentTimeFrameCursor.populatePartitionTimestamps;

import java.util.concurrent.locks.ReentrantLock;

/**
 * Shared state across all concurrent time frame cursors for a query.
 * <p>
 * Pre-computes exact page frame boundaries from table metadata (column tops,
 * row counts, partition formats) WITHOUT opening partitions. Builds an
 * uninitialized flat {@link PageFrameAddressCache} with zero column addresses.
 * Column addresses are patched lazily per partition on first access via
 * {@link #ensurePartitionOpened(int)}.
 * <p>
 * The flat cache preserves the master branch's "1 time frame = 1 page frame"
 * model so that per-row operations in the cursor are trivial
 * ({@code record.setRowIndex(rowIndex)}).
 * <p>
 * Thread safety: {@link #ensurePartitionOpened(int)} uses double-checked
 * locking with acquire/release fences via {@link IntList#getVolatile(int)}
 * and {@link IntList#setOrdered(int, int)}.
 */
public class ConcurrentTimeFrameState implements Mutable, QuietCloseable {
    private final PageFrameAddressCache addressCache = new PageFrameAddressCache();
    private final IntList columnIndexes = new IntList();
    private final NativeFrameBoundaries frameBoundaries = new NativeFrameBoundaries();
    private final DirectIntList framePartitionIndexes;
    private final DirectLongList frameRowCounts;
    private final ReentrantLock openLock = new ReentrantLock();
    private final FiberEventWaitQueue openWaiters = new FiberEventWaitQueue(FiberWaitCoordinator.REASON_PROGRESS);
    private SqlExecutionContext waitContext;
    private final LongList partitionCeilings = new LongList();
    // Per-partition: first global frame index.
    // Only populated in the non-eager (lazy) path. Not valid after
    // buildFrameCacheEagerly(); safe to read only when partitionOpened is unset.
    private final IntList partitionFirstFrame = new IntList();
    // IntList (not BitSet) because we need getVolatile()/setOrdered() for
    // thread-safe double-checked locking in ensurePartitionOpened().
    private final IntList partitionOpened = new IntList();
    private final LongList partitionTimestamps = new LongList();
    private final UninitializedPageFrame uninitializedFrame = new UninitializedPageFrame();
    private int frameCount;
    private TablePageFrameCursor frameCursor;
    // Index of the pseudo-partition the frame cursor's LEAD frames are filed under, or -1
    // when it has none. See addLeadFrames().
    private int leadPartitionIndex = -1;
    private MemoryTracker memoryTracker;
    private @Nullable MemoryTracker metadataMemoryTracker;
    private int partitionCount;

    public ConcurrentTimeFrameState() {
        try {
            this.framePartitionIndexes = new DirectIntList(64, MemoryTag.NATIVE_DEFAULT, true);
            this.frameRowCounts = new DirectLongList(64, MemoryTag.NATIVE_DEFAULT, true);
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    /**
     * Drops the frames and what belongs to the query, but not the memory of the lists.
     */
    @Override
    public void clear() {
        waitContext = null;
        addressCache.clear();
        framePartitionIndexes.clear();
        frameRowCounts.clear();
        frameCursor = null;
    }

    @Override
    public void close() {
        waitContext = null;
        Misc.free(addressCache);
        Misc.free(framePartitionIndexes);
        Misc.free(frameRowCounts);
        frameCursor = null;
    }

    /**
     * Opens a partition lazily if not already opened, patching the
     * uninitialized cache entries with real column addresses.
     */
    public void ensurePartitionOpened(int partitionIndex) {
        if (partitionOpened.getVolatile(partitionIndex) == 0) {
            openLock.lock();
            try {
                openPartitionLocked(partitionIndex);
            } finally {
                openLock.unlock();
                openWaiters.fireAll();
            }
        }
    }

    /**
     * Charges the frame metadata of the state and of its cursors to {@code tracker} as well. Call it before
     * {@link #of}, which allocates the metadata; without it only the decoded frames count against the query, see
     * {@link #getMemoryTracker()}.
     */
    public void setMetadataMemoryTracker(@Nullable MemoryTracker tracker) {
        metadataMemoryTracker = tracker;
        framePartitionIndexes.setMemoryTracker(tracker);
        frameRowCounts.setMemoryTracker(tracker);
        addressCache.setMemoryTracker(tracker);
    }

    public void setWaitContext(SqlExecutionContext context) {
        waitContext = context;
    }

    public boolean isPartitionOpened(int partitionIndex) {
        return partitionOpened.getVolatile(partitionIndex) != 0;
    }

    public boolean tryEnsurePartitionOpened(int partitionIndex) {
        if (partitionOpened.getVolatile(partitionIndex) != 0) {
            return true;
        }
        if (!openLock.tryLock()) {
            final TaskWait.Sink sink = waitContext == null ? null : TaskWait.current();
            if (sink != null) {
                sink.accept(waitContext.createTaskWait((coordinator, token) -> {
                    if (!coordinator.armEvent(token, openWaiters)) {
                        return false;
                    }
                    if (!openLock.isLocked() || partitionOpened.getVolatile(partitionIndex) != 0) {
                        coordinator.fire(token, FiberWaitCoordinator.REASON_PROGRESS);
                    }
                    return true;
                }));
                return false;
            }
            openLock.lock();
        }
        try {
            openPartitionLocked(partitionIndex);
            return true;
        } finally {
            openLock.unlock();
            openWaiters.fireAll();
        }
    }

    private void openPartitionLocked(int partitionIndex) {
        if (partitionOpened.getVolatile(partitionIndex) != 0) {
            return;
        }
        frameCursor.toPartition(partitionIndex);
        int globalFrame = partitionFirstFrame.getQuick(partitionIndex);
        PageFrame frame;
        while ((frame = frameCursor.next()) != null) {
            addressCache.updateAddresses(globalFrame, frame);
            globalFrame++;
        }
        int expectedEnd = (partitionIndex + 1 < partitionCount) ? partitionFirstFrame.getQuick(partitionIndex + 1) : frameCount;
        assert globalFrame == expectedEnd : "frame count mismatch for partition " + partitionIndex + ": expected " + expectedEnd + " but got " + globalFrame;
        partitionOpened.setOrdered(partitionIndex, 1); // release
    }

    public PageFrameAddressCache getAddressCache() {
        return addressCache;
    }

    public int getFrameCount() {
        return frameCount;
    }

    public DirectIntList getFramePartitionIndexes() {
        return framePartitionIndexes;
    }

    public DirectLongList getFrameRowCounts() {
        return frameRowCounts;
    }

    /**
     * Per-query tracker captured at {@link #of} for the slave time-frame
     * cursors to charge their decoded parquet buffers; {@code null} leaves them
     * on global-only accounting.
     */
    public MemoryTracker getMemoryTracker() {
        return memoryTracker;
    }

    /**
     * The bytes that {@link #setMetadataMemoryTracker} has a tracker pay for.
     */
    public long getMetadataBytes() {
        return addressCache.getNativeBytes() + framePartitionIndexes.getCapacity() * Integer.BYTES + frameRowCounts.getCapacity() * Long.BYTES;
    }

    /**
     * The tracker the frame metadata counts against, see {@link #setMetadataMemoryTracker}, or null for none.
     */
    public @Nullable MemoryTracker getMetadataMemoryTracker() {
        return metadataMemoryTracker;
    }

    public LongList getPartitionCeilings() {
        return partitionCeilings;
    }

    public int getPartitionCount() {
        return partitionCount;
    }

    public LongList getPartitionTimestamps() {
        return partitionTimestamps;
    }

    /**
     * Initializes the state by pre-computing page frame boundaries from table
     * metadata and building an uninitialized flat address cache with zero
     * column addresses.
     *
     * @param frameCursor      page frame cursor (used for lazy partition opening)
     * @param metadata         slave table metadata
     * @param columnMapping    column mapping (column indexes + writer indexes)
     * @param pageFrameMinRows min rows per page frame (from SqlExecutionContext)
     * @param pageFrameMaxRows max rows per page frame (from SqlExecutionContext)
     * @param workerCount      shared query worker count
     */
    public ConcurrentTimeFrameState of(
            TablePageFrameCursor frameCursor,
            RecordMetadata metadata,
            ColumnMapping columnMapping,
            int pageFrameMinRows,
            int pageFrameMaxRows,
            int workerCount,
            MemoryTracker memoryTracker
    ) {
        this.frameCursor = frameCursor;
        this.memoryTracker = memoryTracker;

        populatePartitionTimestamps(frameCursor, partitionTimestamps, partitionCeilings);
        partitionCount = partitionTimestamps.size();

        // Build column indexes from the mapping for native frame boundary calculation
        columnIndexes.clear();
        for (int i = 0, n = columnMapping.getColumnCount(); i < n; i++) {
            columnIndexes.add(columnMapping.getColumnIndex(i));
        }

        // Initialize the address cache structure (no frames added yet)
        addressCache.of(metadata, frameCursor);
        framePartitionIndexes.reopen();
        framePartitionIndexes.clear();
        frameRowCounts.reopen();
        frameRowCounts.clear();

        partitionFirstFrame.setAll(partitionCount, 0);
        partitionOpened.setAll(partitionCount, 0);

        final TableReader tableReader = frameCursor.getTableReader();
        frameCount = 0;

        if (frameCursor.hasIntervalFilter() || tableReader.hasAnyDelta()) {
            // Interval filters and delta merges make logical frame counts unpredictable from base metadata.
            // Fall back to eager enumeration of all page frames.
            buildFrameCacheEagerly();
        } else {
            // Pre-compute frame boundaries for all partitions.
            // If a partition is already open in the table reader, iterate its
            // page frames eagerly (zero contention, no lazy open overhead).
            // Otherwise, pre-compute from metadata and add uninitialized entries.
            final ColumnVersionReader columnVersionReader = tableReader.getColumnVersionReader();
            final int columnCount = columnIndexes.size();

            for (int partitionIndex = 0; partitionIndex < partitionCount; partitionIndex++) {
                partitionFirstFrame.setQuick(partitionIndex, frameCount);

                final long partitionRowCount = tableReader.getPartitionRowCountFromMetadata(partitionIndex);
                if (partitionRowCount <= 0) {
                    continue;
                }

                if (tableReader.getPartitionRowCount(partitionIndex) != -1) {
                    // Partition is already open — iterate page frames eagerly
                    addOpenPartitionFrames(partitionIndex);
                } else {
                    final byte format = tableReader.getPartitionFormatFromMetadata(partitionIndex);
                    if (format == PartitionFormat.NATIVE) {
                        addNativePartitionFrames(
                                tableReader,
                                columnVersionReader,
                                columnIndexes,
                                columnCount,
                                partitionIndex,
                                tableReader.getPartitionTimestampByIndex(partitionIndex),
                                partitionRowCount,
                                pageFrameMinRows,
                                pageFrameMaxRows,
                                workerCount
                        );
                    } else {
                        // TODO(puzpuzpuz): read row group count from table metadata instead of
                        //  opening the parquet file. This will be addressed in a follow-up PR.
                        addParquetPartitionFrames(tableReader, partitionIndex);
                    }
                }
            }
        }

        addLeadFrames();
        return this;
    }

    /**
     * Appends the frame cursor's LEAD frames - rows no partition of the table holds, sorting
     * at or above every row that a partition does hold (see
     * {@link TablePageFrameCursor#hasLeadFrames()}) - under a pseudo-partition one past the
     * reader's last. The twin of {@code TimeFrameCursorImpl.addLeadFrames()}, whose javadoc
     * carries the reasoning for the pseudo-partition, the widest-legal estimates and the
     * up-front opened mark; the two models must agree, since the same query shape can reach
     * either.
     * <p>
     * Runs single-threaded at build time, before any slave cursor reads the state, so it
     * needs none of {@link #ensurePartitionOpened(int)}'s ordering care.
     */
    private void addLeadFrames() {
        leadPartitionIndex = -1;
        if (!frameCursor.hasLeadFrames()) {
            return;
        }
        leadPartitionIndex = partitionCount;
        partitionTimestamps.add(Long.MIN_VALUE);
        partitionCeilings.add(Long.MAX_VALUE);
        partitionFirstFrame.extendAndSet(leadPartitionIndex, frameCount);
        partitionOpened.extendAndSet(leadPartitionIndex, 1);
        partitionCount++;

        frameCursor.toLeadFrames();
        PageFrame frame;
        while ((frame = frameCursor.next()) != null) {
            addressCache.add(frameCount, frame);
            framePartitionIndexes.add(leadPartitionIndex);
            frameRowCounts.add(frame.getPartitionHi() - frame.getPartitionLo());
            frameCount++;
        }
    }

    /**
     * Pre-computes and adds uninitialized frame entries for a native partition.
     * Replicates the column-top-aware splitting logic from
     * FwdTableReaderPageFrameCursor#computeNativeFrame().
     */
    private void addNativePartitionFrames(
            TableReader tableReader,
            ColumnVersionReader columnVersionReader,
            IntList columnIndexes,
            int columnCount,
            int partitionIndex,
            long partitionTimestamp,
            long partitionRowCount,
            int pageFrameMinRows,
            int pageFrameMaxRows,
            int workerCount
    ) {
        frameBoundaries.of(
                tableReader,
                columnVersionReader,
                columnIndexes,
                columnCount,
                partitionIndex,
                partitionTimestamp,
                partitionRowCount,
                pageFrameMinRows,
                pageFrameMaxRows,
                workerCount
        );

        long lo = 0;
        for (int i = 0, n = frameBoundaries.size(); i < n; i++) {
            final long hi = frameBoundaries.getQuick(i);
            addUninitializedFrame(partitionIndex, lo, hi);
            lo = hi;
        }
    }

    /**
     * Adds fully initialized frame entries for a partition that is already open
     * in the table reader. Iterates the page frame cursor to get real column
     * addresses directly. Marks the partition as opened so that
     * {@link #ensurePartitionOpened(int)} becomes a no-op.
     */
    private void addOpenPartitionFrames(int partitionIndex) {
        frameCursor.toPartition(partitionIndex);
        PageFrame frame;
        while ((frame = frameCursor.next()) != null) {
            addressCache.add(frameCount, frame);
            framePartitionIndexes.add(frame.getPartitionIndex());
            frameRowCounts.add(frame.getPartitionHi() - frame.getPartitionLo());
            frameCount++;
        }
        partitionOpened.setQuick(partitionIndex, 1);
    }

    /**
     * Opens a parquet partition and adds fully initialized frame entries.
     * <p>
     * TODO(puzpuzpuz): read row group count from table metadata instead of opening the
     *  parquet file. Once available, pre-compute uninitialized frames like native partitions.
     */
    private void addParquetPartitionFrames(TableReader reader, int partitionIndex) {
        reader.openPartition(partitionIndex);
        addOpenPartitionFrames(partitionIndex);
    }

    /**
     * Adds an uninitialized frame entry to the flat cache with zero column
     * addresses. The frame structure (format, size, rowIdOffset) is correct;
     * column addresses will be patched by {@link #ensurePartitionOpened(int)}.
     */
    private void addUninitializedFrame(int partitionIndex, long lo, long hi) {
        addressCache.add(frameCount, uninitializedFrame.of(partitionIndex, lo, hi, PartitionFormat.NATIVE));
        framePartitionIndexes.add(partitionIndex);
        frameRowCounts.add(hi - lo);
        frameCount++;
    }

    /**
     * Eagerly iterates all page frames and adds them with real column
     * addresses. Used when the cursor has interval filtering, which
     * makes frame counts unpredictable from metadata alone.
     */
    private void buildFrameCacheEagerly() {
        frameCursor.toTop();
        PageFrame frame;
        while ((frame = frameCursor.next()) != null) {
            if (frame.getPartitionIndex() >= partitionCount) {
                // Not a partition of this reader, so it has no place in a model indexed by
                // them - ensurePartitionOpened() and the whole time-frame API address frames
                // through partitionIndex. A frame source may sit over the table and add rows
                // of its own (a live view's in-memory tier does exactly that, and reserves a
                // partition index ABOVE the table's to say so); this walk models the table,
                // so it takes the table's frames alone. The lazy branch above reaches the
                // same place by walking one partition at a time.
                //
                // Those rows are not dropped from the read: addLeadFrames() takes them back
                // from the cursor's own lead-scoped walk once this one is done, under a
                // pseudo-partition index this model CAN address. Skipping them here rather
                // than filing them as they arrive is what lets both branches share that one
                // step - the lazy branch never sees such a frame at all.
                continue;
            }
            addressCache.add(frameCount, frame);
            framePartitionIndexes.add(frame.getPartitionIndex());
            frameRowCounts.add(frame.getPartitionHi() - frame.getPartitionLo());
            frameCount++;
        }
        // Mark all partitions as opened so ensurePartitionOpened is a no-op
        for (int i = 0; i < partitionCount; i++) {
            partitionOpened.setQuick(i, 1);
        }
    }

}
