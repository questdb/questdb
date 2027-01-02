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

import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.read.FileWindow;
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.LongObjHashMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rows;
import org.jetbrains.annotations.Nullable;

/**
 * The row groups of Parquet partitions that an {@link IoRowFetch} reads rows of back. The first fetch of rows of a row group
 * decodes those rows alone. A row group that a later fetch returns to decodes whole, once, for that fetch and for those after
 * it, as rows published in scan order, or in no order, return to the same pages batch after batch; it reads the bytes that the
 * first fetch left.
 * <p>
 * The row groups take a bounded number of bytes, see {@link #setMaxBytes}: a fetch reads as many at once as these hold, at
 * least one, and lets go of those that no fetch used for longest. When its rows lie in more row groups than these hold whole,
 * the fetch decodes its rows of the others alone, and keeps no bytes of their files.
 */
final class IoFetchedRowGroups implements QuietCloseable {
    private final ColumnView column = new ColumnView();
    private final FetchedRows fetched;
    // the row groups held, in no order, and each by its partition and its index there
    private final ObjList<RowGroup> held = new ObjList<>();
    private final LongObjHashMap<RowGroup> heldById = new LongObjHashMap<>();
    // the row groups of the pending fetch, in the order it numbers them
    private final ObjList<RowGroup> pending = new ObjList<>();
    private final IoRetainedRows rows;
    // the rows of a row group that holds all of them
    private final DirectIntList selectedOfWhole = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    // the row groups let go of, which keep no memory
    private final ObjList<RowGroup> spare = new ObjList<>();
    // the uses of row groups that the fetches before the pending one made
    private long endedUses;
    // the bytes that the held row groups take
    private long heldBytes;
    private long maxBytes;
    private @Nullable PlanAnalysis metrics;
    private long readBytes;
    private @Nullable MemoryTracker tracker;
    // counts the uses of row groups
    private long uses;
    // what the row groups that the pending fetch reads whole take
    private long wholeBytes;

    IoFetchedRowGroups(IoRetainedRows rows, FetchedRows fetched) {
        this.rows = rows;
        this.fetched = fetched;
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(release(null));
        Misc.freeObjList(spare);
        spare.clear();
    }

    long getReadBytes() {
        long read = readBytes;
        for (int i = 0, n = held.size(); i < n; i++) {
            final ChunkStorage storage = held.getQuick(i).reader.getStorage();
            if (storage != null) {
                read += storage.window.getReadBytes();
            }
        }
        return read;
    }

    /**
     * Reads and decodes the rows of the fetch as far as their bytes are there; whether it has them all. Throws what failed a
     * read.
     */
    boolean advance(FileWindow.Listener listener) {
        boolean isReady = true;
        for (int i = 0, n = pending.size(); i < n; i++) {
            final RowGroup rowGroup = pending.getQuick(i);
            if (rowGroup.isReady) {
                continue;
            }
            makeRoom(rowGroup.isWhole ? rowGroup.expectedBytes - rowGroup.bytes : 0);
            if (rowGroup.reader.getStorage() == null) {
                if (!isReady && heldBytes >= maxBytes) {
                    // one before it reads, and makes room
                    return false;
                }
                rowGroup.open(listener);
            }
            isReady &= rowGroup.advance();
        }
        return isReady;
    }

    /**
     * Ends the pending fetch. The row groups stay for the next one, as many as the allowed bytes hold, at least one.
     */
    @Nullable Throwable endFetch(@Nullable Throwable failure) {
        for (int i = 0, n = pending.size(); i < n; i++) {
            final RowGroup rowGroup = pending.getQuick(i);
            // one whose fetch failed or was cancelled may still read
            if (rowGroup.isReady) {
                rowGroup.measure();
            } else {
                failure = letGo(rowGroup, failure);
            }
        }
        pending.clear();
        wholeBytes = 0;
        endedUses = uses;
        try {
            makeRoom(0);
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return failure;
    }

    /**
     * Lets go of the row groups of {@code partition}, whose file closes, that still read it.
     */
    @Nullable Throwable forget(IoPartition partition, @Nullable Throwable failure) {
        for (int i = held.size() - 1; i >= 0; i--) {
            final RowGroup rowGroup = held.getQuick(i);
            if (rowGroup.partition == partition) {
                if (!rowGroup.isWhole || !rowGroup.isReady) {
                    failure = letGo(rowGroup, failure);
                } else {
                    final ChunkStorage storage = rowGroup.reader.getStorage();
                    if (storage != null) {
                        failure = storage.detachDecoders(failure);
                    }
                    rowGroup.partition = null;
                }
            }
        }
        return failure;
    }

    /**
     * Binds the row groups to an execution, whose memory {@code tracker} charges.
     */
    void open(@Nullable MemoryTracker tracker, @Nullable PlanAnalysis metrics) {
        this.tracker = tracker;
        this.metrics = metrics;
        selectedOfWhole.setMemoryTracker(tracker);
        readBytes = 0;
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        pending.clear();
        wholeBytes = 0;
        for (int i = held.size() - 1; i >= 0; i--) {
            failure = letGo(held.getQuick(i), failure);
        }
        for (int i = 0, n = spare.size(); i < n; i++) {
            failure = spare.getQuick(i).reader.release(failure);
        }
        selectedOfWhole.close();
        metrics = null;
        tracker = null;
        return failure;
    }

    /**
     * Has the batch of the fetch take the values of its rows from {@code place} on that lie in the row group that
     * {@link #take} numbered {@code index}, and returns their number.
     */
    int read(int index, int place, boolean isLasting) {
        return pending.getQuick(index).read(place, isLasting);
    }

    /**
     * Gives the row group that {@link #take} numbered {@code index} the rows of the fetch that lie in it, which start at
     * {@code place} and are at most those before {@code placeHi}, and returns their number.
     */
    int select(int index, int place, int placeHi) {
        return pending.getQuick(index).select(place, placeHi);
    }

    /**
     * Sets the bytes that the row groups take at most, but for a single one.
     */
    void setMaxBytes(long bytes) {
        maxBytes = bytes;
    }

    /**
     * Takes row group {@code rowGroup}, of {@code rowCount} rows from row {@code rowLo} of {@code partition} on, whose file is
     * open, for the pending fetch, and returns the number that the fetch knows it by.
     */
    int take(IoPartition partition, int rowGroup, long rowLo, int rowCount) {
        final long id = Rows.toRowID(partition.getPartitionIndex(), rowGroup);
        RowGroup taken = heldById.get(id);
        if (taken == null) {
            final int spareCount = spare.size();
            if (spareCount == 0) {
                taken = new RowGroup(rows);
            } else {
                taken = spare.getQuick(spareCount - 1);
                spare.setPos(spareCount - 1);
            }
            taken.of(id, partition, rowGroup, rowLo, rowCount, tracker);
            taken.position = held.size();
            held.add(taken);
            heldById.put(id, taken);
        } else {
            taken.returnTo();
        }
        taken.lastUse = ++uses;
        pending.add(taken);
        return pending.size() - 1;
    }

    /**
     * Lets go of row group {@code released}, whose reads in flight keep what they read into.
     */
    private @Nullable Throwable letGo(RowGroup released, @Nullable Throwable failure) {
        final RowGroup last = held.getLast();
        held.setQuick(released.position, last);
        last.position = released.position;
        held.setPos(held.size() - 1);
        heldById.remove(released.id);
        spare.add(released);
        failure = released.closeStorage(failure);
        failure = released.clear(failure);
        heldBytes -= released.bytes;
        released.bytes = 0;
        return failure;
    }

    /**
     * Lets go of the row groups that no fetch used for longest, but for those of the pending fetch, until the others leave room
     * for {@code bytes} more within the allowed ones or one is left.
     */
    private void makeRoom(long bytes) {
        while (heldBytes + bytes >= maxBytes && held.size() > 1) {
            RowGroup oldest = null;
            for (int i = 0, n = held.size(); i < n; i++) {
                final RowGroup rowGroup = held.getQuick(i);
                if (rowGroup.lastUse <= endedUses && (oldest == null || rowGroup.lastUse < oldest.lastUse)) {
                    oldest = rowGroup;
                }
            }
            if (oldest == null) {
                return;
            }
            CairoException.rethrowCleanupFailure(letGo(oldest, null));
        }
    }

    /**
     * A row group, and the rows of it that the pending fetch reads.
     */
    private final class RowGroup implements QuietCloseable {
        private final ConvertedColumns conversions = new ConvertedColumns();
        private final RowGroupReader reader;
        // the rows of the row group that the first fetch reads, ascending
        private final DirectLongList selected = new DirectLongList(0, MemoryTag.NATIVE_TABLE_READER, true);
        // what the row group takes of the bytes held
        private long bytes;
        // the bytes that hold the chunks of the row group
        private long chunkBytes;
        // what the row group takes once it has decoded whole, at most
        private long expectedBytes;
        private long id;
        // whether the row group holds the values of the pending fetch
        private boolean isReady;
        // whether the row group decodes whole, as a second fetch returned to it
        private boolean isWhole;
        private long lastUse;
        private @Nullable PageFrameMemory memory;
        private @Nullable IoPartition partition;
        // the place of the row group among those held
        private int position;
        private int rowCount;
        private int rowGroup;
        // the first row, by its number in the partition
        private long rowLo;
        // the rows of the pending fetch
        private int selectedCount;

        private RowGroup(IoRetainedRows rows) {
            reader = rows.newRowGroupReader();
        }

        @Override
        public void close() {
            Misc.free(reader);
            Misc.free(conversions);
            Misc.free(selected);
        }

        private boolean advance() {
            isReady = reader.read(0, rowCount, isWhole ? null : selected);
            if (isReady) {
                memory = isWhole ? reader.decodeWhole() : reader.decodeRows(selected);
                if (metrics != null) {
                    metrics.addMetric(PlanAnalysis.Metric.FETCH_DECODES, 1);
                }
            }
            measure();
            // nothing reads the bytes of the file again, or the next fetch does, as there is no room for them
            if (isReady && (isWhole ? !reader.getStorage().window.isReferenced() : heldBytes > maxBytes)) {
                CairoException.rethrowCleanupFailure(closeStorage(null));
                measure();
            } else if (isReady && isWhole) {
                // Whole row group stays cached only for borrowed chunk buffers; detach metadata bindings now.
                CairoException.rethrowCleanupFailure(reader.getStorage().detachDecoders(null));
            }
            return isReady;
        }

        private @Nullable Throwable clear(@Nullable Throwable failure) {
            memory = null;
            partition = null;
            selected.close();
            conversions.close();
            return reader.release(failure);
        }

        private @Nullable Throwable closeStorage(@Nullable Throwable failure) {
            final ChunkStorage storage = reader.takeStorage();
            if (storage == null) {
                return failure;
            }
            // the reads taken back read no bytes
            storage.window.dropQueuedReads();
            final long read = storage.window.getReadBytes();
            readBytes += read;
            if (metrics != null) {
                metrics.addMetric(PlanAnalysis.Metric.REFETCH_BYTES, read);
                metrics.addMetric(PlanAnalysis.Metric.REFETCH_NEEDED_BYTES, storage.window.getNeededBytes());
            }
            return storage.letGo(failure);
        }

        private void measure() {
            final ChunkStorage storage = reader.getStorage();
            final long measured = (storage != null ? storage.getCapacity() : 0) + reader.getCapacity() + conversions.getCapacity()
                    + selected.getCapacity() * Long.BYTES;
            heldBytes += measured - bytes;
            bytes = measured;
        }

        private void of(long id, IoPartition partition, int rowGroup, long rowLo, int rowCount, @Nullable MemoryTracker tracker) {
            this.id = id;
            this.partition = partition;
            this.rowGroup = rowGroup;
            this.rowLo = rowLo;
            this.rowCount = rowCount;
            isReady = false;
            isWhole = false;
            selected.setMemoryTracker(tracker);
            conversions.of(rows.getReader().getColumnCount(), tracker);
            reader.open(tracker);
        }

        private void open(FileWindow.Listener listener) {
            reader.of(rows.openRowGroup(listener, partition, rowGroup, reader.getColumnResolver()), rowCount);
            chunkBytes = reader.getStorage().getCapacity();
            measure();
        }

        private int read(int place, boolean isLasting) {
            final int count = isWhole ? take(place, place + selectedCount) : selectedCount;
            for (int i = 0, n = fetched.getColumnCount(); i < n; i++) {
                final int located = fetched.getSourceColumn(i);
                if (!conversions.publish(memory, isWhole ? rowCount : count, located, fetched.getType(i), column)) {
                    column.ofPage(memory, located, fetched.getType(i), true, null);
                }
                if (isWhole) {
                    column.mapIndexed(selectedOfWhole.getAddress());
                } else {
                    column.mapIdentity(0);
                }
                fetched.bind(i, column);
            }
            fetched.read(place, count, isLasting);
            return count;
        }

        /**
         * A later fetch reads the row group: whole, once, where the allowed bytes hold it beside the others that the fetch reads
         * whole, or it is the first of them, and otherwise its rows alone again.
         */
        private void returnTo() {
            if (!isWhole) {
                // the rows decoded last tell what the others take
                expectedBytes = chunkBytes + reader.getRowBytes() * rowCount / selected.size();
                isWhole = wholeBytes == 0 || wholeBytes + expectedBytes <= maxBytes;
                isReady = false;
                selected.clear();
                reader.rewind();
            }
            if (isWhole) {
                wholeBytes += isReady ? bytes : expectedBytes;
            }
        }

        private int select(int place, int placeHi) {
            selectedCount = isWhole ? take(place, placeHi) : fetched.take(place, placeHi, rowLo, rowLo + rowCount, selected);
            return selectedCount;
        }

        /**
         * Lists the rows of the fetch in a row group that holds all of its rows.
         */
        private int take(int place, int placeHi) {
            return fetched.take(place, placeHi, rowLo, rowLo + rowCount, selectedOfWhole);
        }
    }
}
