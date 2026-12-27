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

package io.questdb.griffin.engine.join;

import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.engine.CompressedOffsets;
import io.questdb.std.DirectLongList;
import io.questdb.std.Hash;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.ObjList;
import io.questdb.std.Rows;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;
import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_DESC;
import static io.questdb.griffin.engine.join.IntHashJoinKeyTable.SLOT_SIZE;

/**
 * INT lookup for fused hash join aggregation, built by the owner, or, for a large build, by
 * the workers one hash partition at a time (see the last paragraph). No native memory is
 * allocated by construction. {@link #open} binds the execution's tracker before
 * allocation; any append/build failure closes the entire partial build.
 * <p>
 * Linear probing at a maximum load of 1/2. An eight-byte slot holds an INT key
 * and an unsigned compressed payload offset. References encode an eight-byte
 * aligned row offset divided by eight plus one; zero marks an unused slot.
 * Zero, negative and INT_NULL keys need no special representation and null keys
 * match each other. Widening a slot head only scales its unsigned value; duplicate
 * advances need no offset decoding.
 * <p>
 * The rows themselves, their links and the ids of their build rows live in
 * {@link HashJoinRowHeap}, which {@link MapHashJoinBuild} shares; see there for the
 * row layout and the heap bound. Probes read payload columns through the build's
 * {@link HashJoinPayloadSource}. A SYMBOL join key is stored as the build's own symbol key;
 * the probe translates its key into that domain through {@link SymbolKeyTranslator}.
 * <p>
 * Hash tables and rows use tracked native buffers. Growth accounts for both old and
 * new allocations and is cancellable. Frozen views borrow these buffers until close;
 * see {@link FrozenHashJoinBuild}.
 * <p>
 * The key table doubles from its initial size, rehashing every key it holds, unless the
 * caller bounds the distinct keys up front; a key count hint buys the whole table before
 * the first row. Only the caller can bound them: a row count bounds them too, but a table
 * sized by the rows of a key that repeats holds mostly empty slots, costs memory and scatters
 * every lookup over them. A build with key lists also lists the keys of each table that a hint
 * grows before its first row, up to one per 16 slots, at 1/32 of the table's bytes, so that a walk
 * of the keys, see {@link #newKeyCursor()}, reads the keys of a table that the hint left mostly
 * empty rather than its slots.
 * <p>
 * A parallel build splits the rows by the top bits of their key's hash into up to
 * {@link #MAX_PARTITIONS} partitions, each with a key table of its own, so that each worker
 * fills one table alone and a table small enough fits the caches. It runs in two rounds over
 * the build input, which the caller dispatches. First, one task per page frame sorts the rows
 * the frame keeps into a chunk of its own, grouped by bucket: the key and the row within the
 * frame of each. Buckets are the partitions at their finest, chosen from the frames' row count
 * before any filter; the owner then groups them into partitions by the exact count of kept
 * rows, and sizes the row heap for exactly those rows. Second, one task per partition copies
 * the partition's bucket runs from every chunk, frame by frame, into the partition's
 * contiguous region of the heap, and inserts each row into the partition's table. A key's
 * rows land in one partition in input order, so its chain is the one a serial build makes.
 * The owner frees the chunks once the partitions are built. A probe of such a build takes
 * the partition from the key's hash, then the partition's table; see {@link #freezePartitioned}.
 * <p>
 * Either build meets each frame's rows in the order of the build input's scan, which the caller
 * passes as the frame's row order: {@code ORDER_ASC} from the frame's first row, {@code ORDER_DESC}
 * from its last, as a backward scan meets them. A descending build walks a frame's filtered row
 * list from its end too. The caller hands the frames over in the scan's order, so each key's chain
 * lists its rows as the serial hash join's {@link LongChain} lists them for the same cursor: from
 * the row the cursor meets last to the one it meets first. The counts of a parallel build's frame
 * task do not depend on the order; only the loops that place the rows walk them in it.
 * <p>
 * A parallel build whose frames keep every row skips the chunks: the owner knows each frame's
 * rows before the first round, so it sizes the heap for all of them up front and gives each frame
 * a region of its own, frame after frame. The frame task sorts its rows by bucket straight into
 * that region, each row's key in the row's link, and the partition task links the rows of its
 * buckets where they lie, frame by frame, replacing each key with the link. A partition's rows
 * then run through every frame's region rather than filling one region of their own; see
 * {@link #beginUnfilteredPartitioning}.
 * <p>
 * Either way, a key's rows link only to each other, so a query that counts the key rows of a
 * frozen parallel build counts ranges of its partitions apart, on any thread; see
 * {@link #countPartitionKeyRows}. A partition's rows that run through every frame's region make one
 * short run per frame, which costs a task more to walk than one region does, so such a build counts
 * in fewer tasks, or on the owner alone; see {@link #getKeyRowCountTaskCount()}.
 */
public final class IntHashJoinBuild implements Closeable {
    public static final int MAX_PARTITIONS = HashJoinPartitions.MAX_PARTITIONS;
    // Each partition's table address and slot mask, which a partitioned probe reads per lookup.
    private static final int DIRECTORY_ENTRY_SIZE = 2 * Long.BYTES;
    private static final long MAX_BUFFER_SIZE = 1L << 48;
    // A partition task checks the breaker once per this many rows; a power of two.
    private static final int ROWS_PER_CHECK = 64 * 1024;
    private final HashJoinBuffer directory = new HashJoinBuffer(MAX_BUFFER_SIZE);
    // True when a presized table lists its keys, for a key cursor that walks them.
    private final boolean hasKeyLists;
    private final HashJoinRowHeap heap;
    private final int initialSlots;
    // The serial build's table, and a parallel build's first partition.
    private final IntHashJoinKeyTable keys = new IntHashJoinKeyTable();
    private final HashJoinPartitions partitions = new HashJoinPartitions();
    private final Frozen reusableFrozen;
    private final PartitionedFrozen reusablePartitionedFrozen;
    // One key table per partition of a parallel build; the first is the serial build's.
    private final ObjList<IntHashJoinKeyTable> tables = new ObjList<>();
    private SqlExecutionCircuitBreaker circuitBreaker;
    private AbstractFrozen frozen;
    private boolean isOpen;
    @Nullable
    private MemoryTracker memoryTracker;

    /**
     * A build with payload columns stores row ids for probes to read them through; see the class docs.
     */
    @TestOnly
    public IntHashJoinBuild(boolean hasPayload, int initialSlots, long initialRowCapacity) {
        this(hasPayload, initialSlots, initialRowCapacity, false);
    }

    /**
     * A build whose presized tables list no keys.
     */
    @TestOnly
    public IntHashJoinBuild(boolean hasPayload, int initialSlots, long initialRowCapacity, boolean isReusable) {
        this(hasPayload, initialSlots, initialRowCapacity, isReusable, false);
    }

    /**
     * Reusable mode is for a factory that drains all consumers before reopening.
     * Its snapshot is a flyweight; retained probes must explicitly reopen for each
     * execution. The ordinary constructor keeps execution-specific snapshots.
     *
     * @param hasKeyLists true when each table that a key count hint grows before its first key lists
     *                    its keys, so that {@link #newKeyCursor()} reads the list of a table that holds
     *                    few keys in many slots rather than its slots; see the class docs
     */
    public IntHashJoinBuild(boolean hasPayload, int initialSlots, long initialRowCapacity, boolean isReusable, boolean hasKeyLists) {
        if (initialSlots < 2 || initialSlots > IntHashJoinKeyTable.MAX_SLOTS || Integer.bitCount(initialSlots) != 1) {
            throw new IllegalArgumentException("invalid hash join build capacity");
        }
        this.hasKeyLists = hasKeyLists;
        this.initialSlots = initialSlots;
        heap = new HashJoinRowHeap(hasPayload, initialRowCapacity);
        reusableFrozen = isReusable ? new Frozen() : null;
        reusablePartitionedFrozen = isReusable ? new PartitionedFrozen() : null;
        tables.add(keys);
    }

    /**
     * Appends one row. On failure all execution allocations are released.
     */
    public void append(int key, long rowId) {
        requireBuilding();
        try {
            appendRow(key, rowId);
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    /**
     * Appends every row of the page frame the record is bound to, keyed by the INT key column, in
     * the given row order: {@code ORDER_ASC} from the frame's first row, {@code ORDER_DESC} from its
     * last; see the class docs. The caller checks cancellation at frame boundaries. On failure all
     * execution allocations are released.
     */
    public void appendFrame(PageFrameMemoryRecord record, int keyColumn, long rowCount, int order) {
        requireBuilding();
        try {
            final long step = rowStep(order);
            for (long i = 0, r = firstRow(rowCount, order); i < rowCount; i++, r += step) {
                record.setRowIndex(r);
                appendRow(record.getInt(keyColumn), record.getRowId());
            }
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    /**
     * The filtered twin of {@link #appendFrame(PageFrameMemoryRecord, int, long, int)}: appends the
     * listed rows only, the list walked from its end in {@code ORDER_DESC}.
     */
    public void appendFrame(PageFrameMemoryRecord record, int keyColumn, DirectLongList rows, int order) {
        requireBuilding();
        try {
            final long n = rows.size();
            final long step = rowStep(order);
            for (long i = 0, p = firstRow(n, order); i < n; i++, p += step) {
                record.setRowIndex(rows.get(p));
                appendRow(record.getInt(keyColumn), record.getRowId());
            }
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    /**
     * Starts a parallel build over the build input's page frames; see the class docs. Call it after
     * {@link #open} instead of appending. Every frame then goes once to a {@code partitionFrame()}
     * method, on any thread, followed by {@link #planPartitions}, {@link #buildPartition} once per
     * partition, on any thread, and {@link #freezePartitioned}. The frames' row count before any
     * filter and the rows the caller wants per partition set how many buckets a frame sorts its
     * rows into; the bucket table costs four bytes per bucket per frame, so the frames' average row
     * count bounds the bucket count too. On failure all execution allocations are released.
     */
    public void beginPartitioning(int frameCount, long rowCountBound, long rowsPerPartition) {
        requireBuilding();
        try {
            if (heap.getRowCount() != 0 || keys.keyCount != 0) {
                throw new IllegalStateException("hash join build cannot start partitioning");
            }
            // Each partition's table opens on the thread that builds it, the first partition's too.
            keys.close();
            partitions.begin(frameCount, rowCountBound, rowsPerPartition);
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    /**
     * Starts a parallel build over page frames that keep every row, of the given row counts, as
     * {@link #beginPartitioning} starts one over frames that a filter may thin. The frames' rows are
     * known here, so the heap takes them all at once and each frame task places its frame's rows in
     * the frame's region of it; see the class docs. Only
     * {@link #partitionFrame(int, PageFrameMemoryRecord, int, long)} then partitions a frame, with
     * the frame's row count as given here. On failure all execution allocations are released.
     */
    public void beginUnfilteredPartitioning(LongList frameRowCounts, long rowsPerPartition) {
        requireBuilding();
        try {
            if (heap.getRowCount() != 0 || keys.keyCount != 0) {
                throw new IllegalStateException("hash join build cannot start partitioning");
            }
            keys.close();
            heap.allocateRows(partitions.beginFrameRegions(frameRowCounts, rowsPerPartition));
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    /**
     * Consumes a borrowed cursor once, keeping the id of each row, and freezes. Probes read payload
     * columns through the source, so the caller keeps whatever the source reads open until close.
     * The hints are those of {@link #reserve(long, long)}. A SYMBOL key column keeps its own key,
     * which is the domain the probe translates into.
     */
    public FrozenHashJoinBuild.IntKeyed build(
            RecordCursor cursor,
            int keyColumn,
            long rowCountHint,
            long keyCountHint,
            @Nullable HashJoinPayloadSource payloads
    ) {
        reserve(rowCountHint, keyCountHint);
        try {
            final Record record = cursor.getRecord();
            final boolean hasRowId = heap.hasRowId();
            // The source cursor checks the breaker at its frame boundaries.
            while (cursor.hasNext()) {
                appendRow(record.getInt(keyColumn), hasRowId ? record.getRowId() : 0);
            }
        } catch (Throwable th) {
            close();
            throw th;
        }
        return freeze(payloads);
    }

    /**
     * Builds one partition of a parallel build: copies the partition's rows out of every frame's
     * chunk into the partition's region of the heap, or finds them in the frames' regions, and
     * inserts them into the partition's table, which opens here with the calling thread's circuit
     * breaker. Runs on any thread, once per partition, concurrently with the other partitions. On
     * failure the caller closes the build once every partition task has stopped.
     */
    public void buildPartition(int partition, SqlExecutionCircuitBreaker circuitBreaker) {
        assert isOpen && frozen == null && partitions.isPartitioning() && partition >= 0 && partition < partitions.getPartitionCount();
        final IntHashJoinKeyTable table = tables.getQuick(partition);
        table.open(memoryTracker, circuitBreaker, initialSlots);
        final long keyCountHint = partitions.getPartitionKeyHint(partition);
        if (keyCountHint > 0) {
            table.reserve(keyCountHint, hasKeyLists);
        }
        final long bucketLo = partitions.getPartitionBucketLo(partition);
        final long bucketHi = partitions.getPartitionBucketLo(partition + 1);
        final boolean hasFrameRegions = partitions.hasFrameRegions();
        final int entrySize = getChunkEntrySize();
        final boolean hasRowId = heap.hasRowId();
        final int rowSize = heap.getRowSize();
        long ordinal = partitions.getPartitionStart(partition);
        long rowCount = 0;
        for (int frame = 0, frameCount = partitions.getFrameCount(); frame < frameCount; frame++) {
            final long counts = partitions.getBucketStarts(frame);
            final int lo = Unsafe.getInt(counts + bucketLo);
            final int hi = Unsafe.getInt(counts + bucketHi);
            if (hasFrameRegions) {
                ordinal = partitions.getFrameRegionStart(frame) + lo;
            }
            partitions.setSegmentStart(frame, partition, ordinal);
            if (hasFrameRegions) {
                // The frame task left each row in place, its key in its link.
                for (int e = lo; e < hi; e++, ordinal++, rowCount++) {
                    if ((rowCount & (ROWS_PER_CHECK - 1)) == 0) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                    final long offset = ordinal * rowSize;
                    final long link = heap.getLinkAddress(offset);
                    final int key = Unsafe.getInt(link);
                    final long slot = table.claim(key);
                    final int previous = Unsafe.getInt(slot + 4);
                    Unsafe.putLong(link, toRowLink(previous));
                    Unsafe.putInt(slot, key);
                    Unsafe.putInt(slot + 4, CompressedOffsets.compressBiased8(offset));
                    if (previous == 0) {
                        table.addKey(key);
                    }
                }
                continue;
            }
            final long chunk = partitions.getChunk(frame);
            for (int e = lo; e < hi; e++, ordinal++, rowCount++) {
                if ((rowCount & (ROWS_PER_CHECK - 1)) == 0) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                final long entry = chunk + (long) e * entrySize;
                final int key = Unsafe.getInt(entry);
                final long slot = table.claim(key);
                final int previous = Unsafe.getInt(slot + 4);
                final long offset = ordinal * rowSize;
                heap.put(offset, toRowLink(previous), hasRowId ? Rows.toRowID(frame, Unsafe.getInt(entry + Integer.BYTES)) : 0);
                Unsafe.putInt(slot, key);
                Unsafe.putInt(slot + 4, CompressedOffsets.compressBiased8(offset));
                if (previous == 0) {
                    table.addKey(key);
                }
            }
        }
    }

    /**
     * Only call after every probe is drained and aggregate output is finished.
     */
    @Override
    public void close() {
        if (frozen != null) {
            // Do not retain the borrowed source past its execution.
            frozen.payloads = null;
            frozen = null;
        }
        isOpen = false;
        partitions.close();
        directory.close();
        for (int i = 0, n = tables.size(); i < n; i++) {
            tables.getQuick(i).close();
        }
        heap.close();
        circuitBreaker = null;
        memoryTracker = null;
    }

    /**
     * Counts the key rows of the partitions from {@code partitionLo} to {@code partitionHi},
     * exclusive, of a frozen parallel build: their share of {@link FrozenHashJoinBuild#countKeyRows()}.
     * Runs on any thread, concurrently with the counts of other ranges, after the build froze and
     * before the owner publishes it to the probes' threads; the calling thread's circuit breaker
     * cancels it. Once ranges covering every partition once have returned, the owner ends the count
     * through {@link #endPartitionedKeyRowCount()}. On failure the caller closes the build once every
     * task of the count has stopped, as a failed {@link FrozenHashJoinBuild#countKeyRows()} closes it.
     * {@link #getKeyRowCountTaskCount()} says how many ranges to count apart.
     */
    public void countPartitionKeyRows(int partitionLo, int partitionHi, SqlExecutionCircuitBreaker circuitBreaker) {
        assert frozen != null && partitions.isPartitioning();
        heap.countChains(partitions, partitionLo, partitionHi, circuitBreaker);
    }

    /**
     * Ends a count of a frozen parallel build's key rows that ran {@link #countPartitionKeyRows}
     * over ranges that cover every partition once, every one of which returned: the probes then
     * answer the row count lookups, as after {@link FrozenHashJoinBuild#countKeyRows()}. The owner
     * calls it once no task of the count still runs, and before it publishes the build to the
     * probes' threads. On failure all execution allocations are released.
     */
    public void endPartitionedKeyRowCount() {
        try {
            if (frozen == null || !partitions.isPartitioning()) {
                throw new IllegalStateException("hash join build is not a frozen parallel build");
            }
            heap.endPartitionedChainCount();
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    /**
     * Ends mutation of a build without payload columns.
     */
    public FrozenHashJoinBuild.IntKeyed freeze() {
        return freeze(null);
    }

    /**
     * Ends mutation. Probes read payload columns through the borrowed source until close.
     * Publication to probe workers is the caller's responsibility.
     */
    public FrozenHashJoinBuild.IntKeyed freeze(@Nullable HashJoinPayloadSource payloads) {
        requireBuilding();
        try {
            if (partitions.isPartitioning()) {
                throw new IllegalStateException("partitioned hash join build freezes through freezePartitioned()");
            }
            return freezeSerial(payloads);
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    /**
     * Ends a parallel build once every partition is built, and frees the frames' chunks. A build
     * of one partition freezes as a serial build does, since its one table is the serial build's;
     * probes of any other build take their partition from the key's hash first. Probes read
     * payload columns through the borrowed source until close. On failure all execution
     * allocations are released.
     */
    public FrozenHashJoinBuild.IntKeyed freezePartitioned(@Nullable HashJoinPayloadSource payloads) {
        requireBuilding();
        try {
            if (!partitions.isPartitioning()) {
                throw new IllegalStateException("hash join build is not partitioned");
            }
            // The rows hold everything the chunks held.
            partitions.freeChunks();
            final int partitionCount = partitions.getPartitionCount();
            if (partitionCount == 1) {
                return freezeSerial(payloads);
            }
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            checkPayloadSource(payloads);
            directory.allocate((long) partitionCount * DIRECTORY_ENTRY_SIZE, false);
            long keyCount = 0;
            for (int p = 0; p < partitionCount; p++) {
                final IntHashJoinKeyTable table = tables.getQuick(p);
                final long entry = directory.address + (long) p * DIRECTORY_ENTRY_SIZE;
                Unsafe.putLong(entry, table.slots.address);
                Unsafe.putLong(entry + Long.BYTES, table.slotCount - 1);
                keyCount += table.keyCount;
            }
            final PartitionedFrozen partitioned = reusablePartitionedFrozen != null ? reusablePartitionedFrozen : new PartitionedFrozen();
            partitioned.of(payloads, keyCount);
            frozen = partitioned;
            return partitioned;
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    /**
     * How many tasks count the key rows of this frozen parallel build, each over as many consecutive
     * partitions, through {@link #countPartitionKeyRows}; one when a single pass on the owner,
     * {@link FrozenHashJoinBuild#countKeyRows()}, costs less. It divides the partition count. A build
     * whose partitions fill one region of the heap each takes a task per partition; one whose frames
     * have regions takes fewer, or none, the smaller its frames; see {@link #beginUnfilteredPartitioning}.
     */
    public int getKeyRowCountTaskCount() {
        assert frozen != null && partitions.isPartitioning();
        return heap.getChainCountTaskCount(partitions);
    }

    /**
     * Partitions of the last parallel build, or one for a serial build. The heap holds each
     * partition's rows in one region, frame after frame; see {@link #getSegmentStart(int, int)}.
     */
    public int getPartitionCount() {
        return partitions.getPartitionCount();
    }

    /**
     * Rows of this partition of a parallel build, once the partitions are planned.
     */
    public long getPartitionRowCount(int partition) {
        return partitions.getPartitionRowCount(partition);
    }

    /**
     * Rows the frames of a parallel build kept, once every frame is partitioned.
     */
    public long getPartitionedRowCount() {
        return partitions.getPartitionedRowCount();
    }

    /**
     * Rows that this frame of a parallel build keeps in this partition.
     */
    public long getSegmentRowCount(int frameIndex, int partition) {
        return partitions.getSegmentRowCount(frameIndex, partition);
    }

    /**
     * Heap ordinal of the first row that this frame of a parallel build keeps in this partition.
     * The frame's rows of the partition follow it in the row order its frame task walked; see
     * {@link #getSegmentRowCount(int, int)}. Valid from the partition's build until close.
     */
    public long getSegmentStart(int frameIndex, int partition) {
        return partitions.getSegmentStart(frameIndex, partition);
    }

    /**
     * Times the open build's key tables grew as keys filled them, past the size that the build's
     * key count hint gave them, each a rehash of every key the table held.
     */
    @TestOnly
    public int getKeyTableGrowCount() {
        int growCount = 0;
        for (int i = 0, n = tables.size(); i < n; i++) {
            growCount += tables.getQuick(i).growCount;
        }
        return growCount;
    }

    /**
     * Keys of the open build's tables whose list holds every key of the table, which a walk of the
     * build's keys reads from the list rather than from the slots; see {@link #newKeyCursor()}.
     */
    @TestOnly
    public long getListedKeyCount() {
        long listedKeyCount = 0;
        for (int i = 0, n = tables.size(); i < n; i++) {
            final IntHashJoinKeyTable table = tables.getQuick(i);
            if (table.isEveryKeyListed()) {
                listedKeyCount += table.keyCount;
            }
        }
        return listedKeyCount;
    }

    public long getSizeInBytes() {
        long size = heap.getSizeInBytes() + partitions.getSizeInBytes() + directory.capacity;
        for (int i = 0, n = tables.size(); i < n; i++) {
            size += tables.getQuick(i).getSizeInBytes();
        }
        return size;
    }

    /**
     * True while a parallel build's frames have regions of the heap, which their rows fill; see
     * {@link #beginUnfilteredPartitioning}.
     */
    @TestOnly
    public boolean hasFrameRegions() {
        return partitions.hasFrameRegions();
    }

    /**
     * A cursor over the distinct keys of the frozen build, each once, for a SYMBOL key's translation;
     * see {@link SymbolKeyTranslator.BuildKeyCursor}. It reads each table's list of keys when the list
     * holds them all, in the order the keys took their slots, and the table's slots otherwise. It reads
     * the frozen build of whichever execution is open when it rewinds, so the caller keeps one for the
     * build's life. It allocates no native memory.
     */
    public SymbolKeyTranslator.BuildKeyCursor newKeyCursor() {
        return new KeyCursor();
    }

    /**
     * Reopens a closed skeleton for a fresh execution. The tracker charges every allocation of the
     * execution, and the breaker cancels the build, on the thread that opens it; a step on the frozen
     * build that may run on another thread, such as
     * {@link FrozenHashJoinBuild#indexChainLengths(SqlExecutionCircuitBreaker)}, checks its caller's.
     */
    public void open(@Nullable MemoryTracker memoryTracker, SqlExecutionCircuitBreaker circuitBreaker) {
        if (isOpen) {
            throw new IllegalStateException("hash join build is already open");
        }
        this.circuitBreaker = circuitBreaker;
        this.memoryTracker = memoryTracker;
        heap.of(memoryTracker, circuitBreaker);
        partitions.of(memoryTracker, circuitBreaker);
        directory.of(memoryTracker, circuitBreaker);
        try {
            keys.open(memoryTracker, circuitBreaker, initialSlots);
            isOpen = true;
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    /**
     * {@link #partitionFrame(int, PageFrameMemoryRecord, int, long, int)} in {@code ORDER_ASC}.
     */
    @TestOnly
    public void partitionFrame(int frameIndex, PageFrameMemoryRecord record, int keyColumn, long rowCount) {
        partitionFrame(frameIndex, record, keyColumn, rowCount, ORDER_ASC);
    }

    /**
     * Sorts the rows of one page frame of a parallel build into the frame's chunk, or its region of
     * the heap, grouped by bucket: every row of the frame, keyed by the INT key column, each bucket's
     * rows in the given row order, see {@link #appendFrame(PageFrameMemoryRecord, int, long, int)}.
     * Runs on any thread, once per frame, concurrently with the other frames. On failure the caller
     * closes the build once every frame task has stopped.
     */
    public void partitionFrame(int frameIndex, PageFrameMemoryRecord record, int keyColumn, long rowCount, int order) {
        if (partitions.hasFrameRegions() && rowCount != partitions.getFrameRegionRowCount(frameIndex)) {
            throw new IllegalStateException("hash join build frame does not match its region");
        }
        partitionFrame(frameIndex, record, keyColumn, null, rowCount, order);
    }

    /**
     * {@link #partitionFrame(int, PageFrameMemoryRecord, int, DirectLongList, int)} in {@code ORDER_ASC}.
     */
    @TestOnly
    public void partitionFrame(int frameIndex, PageFrameMemoryRecord record, int keyColumn, DirectLongList rows) {
        partitionFrame(frameIndex, record, keyColumn, rows, ORDER_ASC);
    }

    /**
     * The filtered twin of {@link #partitionFrame(int, PageFrameMemoryRecord, int, long, int)}: sorts
     * the listed rows only, the list walked from its end in {@code ORDER_DESC}. A build that
     * {@link #beginUnfilteredPartitioning} started rejects it.
     */
    public void partitionFrame(int frameIndex, PageFrameMemoryRecord record, int keyColumn, DirectLongList rows, int order) {
        if (partitions.hasFrameRegions()) {
            throw new IllegalStateException("hash join build keeps every row of its frames");
        }
        partitionFrame(frameIndex, record, keyColumn, rows, rows.size(), order);
    }

    /**
     * Sizes the row heap for exactly the rows the frames kept and groups the buckets into
     * partitions of about {@code rowsPerPartition} rows each, a power of two of them. A positive
     * key hint bounds the distinct keys and presizes each partition's table by its share, as
     * {@link #reserve(long, long)} presizes the serial one; -1 lets the tables grow. Returns the
     * partition count. On failure all execution allocations are released.
     */
    public int planPartitions(long rowsPerPartition, long keyCountHint) {
        requireBuilding();
        try {
            final int partitionCount = partitions.plan(rowsPerPartition, keyCountHint);
            if (!partitions.hasFrameRegions()) {
                heap.allocateRows(partitions.getPartitionedRowCount());
            }
            while (tables.size() < partitionCount) {
                tables.add(new IntHashJoinKeyTable());
            }
            return partitionCount;
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    /**
     * Presizes the execution's storage. A positive row hint is the number of rows the build will
     * append and presizes the row heap. A positive key hint bounds the distinct keys among them and
     * presizes the key table for that many, so that no rehash runs below it; -1 leaves the table to
     * grow. On failure all execution allocations are released.
     */
    public void reserve(long rowCountHint, long keyCountHint) {
        requireBuilding();
        try {
            if (rowCountHint > 0) {
                heap.reserve(rowCountHint);
            }
            if (keyCountHint > 0) {
                keys.reserve(keyCountHint, hasKeyLists);
            }
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    // The index a walk of this many rows in this row order starts at; see rowStep().
    private static long firstRow(long rowCount, int order) {
        return order == ORDER_DESC ? rowCount - 1 : 0;
    }

    // What a walk in this row order adds to the index of each row to reach the next one.
    private static long rowStep(int order) {
        assert order == ORDER_ASC || order == ORDER_DESC;
        return order == ORDER_DESC ? -1 : 1;
    }

    private static long toRowLink(int head) {
        return CompressedOffsets.uncompressAligned8(head);
    }

    // The caller owns failure cleanup. Growth checks the breaker per MiB of rehashed or copied memory.
    private void appendRow(int key, long rowId) {
        final long slot = keys.claim(key);
        final int previous = Unsafe.getInt(slot + 4);
        final long offset = heap.append(rowId, toRowLink(previous));
        Unsafe.putInt(slot, key);
        Unsafe.putInt(slot + 4, CompressedOffsets.compressBiased8(offset));
        if (previous == 0) {
            keys.addKey(key);
        }
    }

    private void checkPayloadSource(@Nullable HashJoinPayloadSource payloads) {
        if (payloads == null && heap.hasRowId()) {
            throw new IllegalArgumentException("hash join build with payload columns requires a payload source");
        }
    }

    private FrozenHashJoinBuild.IntKeyed freezeSerial(@Nullable HashJoinPayloadSource payloads) {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        checkPayloadSource(payloads);
        final Frozen serial = reusableFrozen != null ? reusableFrozen : new Frozen();
        serial.of(payloads);
        frozen = serial;
        return serial;
    }

    // Bytes of a chunk entry: the key, and the row within its frame when the heap keeps row ids.
    private int getChunkEntrySize() {
        return heap.hasRowId() ? 2 * Integer.BYTES : Integer.BYTES;
    }

    private void partitionFrame(
            int frameIndex,
            PageFrameMemoryRecord record,
            int keyColumn,
            @Nullable DirectLongList rows,
            long rowCount,
            int order
    ) {
        assert isOpen && frozen == null && frameIndex >= 0 && frameIndex < partitions.getFrameCount();
        final long counts = partitions.getBucketStarts(frameIndex);
        final int bucketCount = partitions.getBucketCount();
        final int shift = partitions.getBucketShift();
        // Each bucket counts one int to the right of its own, so that the running sums leave each
        // bucket's start in its own int and the frame's row count in the last one. The counts do not
        // depend on the row order, so this pass walks the rows from the first.
        for (long i = 0; i < rowCount; i++) {
            record.setRowIndex(rows != null ? rows.get(i) : i);
            final long counter = counts + (long) Integer.BYTES * (HashJoinPartitions.bucketOf(Hash.hashInt64(record.getInt(keyColumn)), shift) + 1);
            Unsafe.putInt(counter, Unsafe.getInt(counter) + 1);
        }
        for (int b = 1; b <= bucketCount; b++) {
            final long counter = counts + (long) Integer.BYTES * b;
            Unsafe.putInt(counter, Unsafe.getInt(counter) + Unsafe.getInt(counter - Integer.BYTES));
        }
        final int keptCount = Unsafe.getInt(counts + (long) Integer.BYTES * bucketCount);
        if (keptCount == 0) {
            return;
        }
        // Each bucket's start serves as its write cursor, which leaves it at the next bucket's start.
        // The rows go in in the given order, which each bucket's rows keep.
        final long first = firstRow(rowCount, order);
        final long step = rowStep(order);
        if (partitions.hasFrameRegions()) {
            // Every row is kept, and goes straight to the heap, with its key in its link.
            final long regionStart = partitions.getFrameRegionStart(frameIndex);
            final int rowSize = heap.getRowSize();
            for (long i = 0, row = first; i < rowCount; i++, row += step) {
                record.setRowIndex(row);
                final int key = record.getInt(keyColumn);
                final long cursor = counts + (long) Integer.BYTES * HashJoinPartitions.bucketOf(Hash.hashInt64(key), shift);
                final int position = Unsafe.getInt(cursor);
                Unsafe.putInt(cursor, position + 1);
                final long offset = (regionStart + position) * rowSize;
                Unsafe.putInt(heap.getLinkAddress(offset), key);
                heap.putRowId(offset, Rows.toRowID(frameIndex, row));
            }
        } else {
            final int entrySize = getChunkEntrySize();
            final long chunk = partitions.allocateChunk(frameIndex, (long) keptCount * entrySize);
            final boolean hasRowId = heap.hasRowId();
            for (long i = 0, p = first; i < rowCount; i++, p += step) {
                final long row = rows != null ? rows.get(p) : p;
                assert row <= Integer.MAX_VALUE;
                record.setRowIndex(row);
                final int key = record.getInt(keyColumn);
                final long cursor = counts + (long) Integer.BYTES * HashJoinPartitions.bucketOf(Hash.hashInt64(key), shift);
                final int position = Unsafe.getInt(cursor);
                Unsafe.putInt(cursor, position + 1);
                final long entry = chunk + (long) position * entrySize;
                Unsafe.putInt(entry, key);
                if (hasRowId) {
                    Unsafe.putInt(entry + Integer.BYTES, (int) row);
                }
            }
        }
        // Shift the cursors back to the starts.
        for (int b = bucketCount - 1; b > 0; b--) {
            final long counter = counts + (long) Integer.BYTES * b;
            Unsafe.putInt(counter, Unsafe.getInt(counter - Integer.BYTES));
        }
        Unsafe.putInt(counts, 0);
    }

    private void requireBuilding() {
        if (!isOpen || frozen != null) {
            throw new IllegalStateException("hash join build is not mutable");
        }
    }

    /**
     * What both kinds of snapshot share: the frozen heap and the source its probes read payloads through.
     */
    private abstract class AbstractFrozen implements FrozenHashJoinBuild.IntKeyed {
        long generation;
        long handleBase;
        long keysCount;
        HashJoinPayloadSource payloads;
        long rowsAddress;
        long rowsCount;
        long size;

        @Override
        public void countKeyRows() {
            if (frozen != this) {
                throw new IllegalStateException("hash join build has expired");
            }
            try {
                heap.countChains();
            } catch (Throwable th) {
                IntHashJoinBuild.this.close();
                throw th;
            }
        }

        @Override
        public long getKeyCount() {
            return keysCount;
        }

        @Override
        public long getMaxChainHead() {
            return heap.getMaxLink(rowsCount);
        }

        @Override
        public long getRowCount() {
            return rowsCount;
        }

        @Override
        public long getRowId(long ordinal) {
            assert heap.hasRowId() && ordinal >= 0 && ordinal < rowsCount && generation == heap.getGeneration();
            return HashJoinRowHeap.getRowIdAt(rowsAddress, ordinal);
        }

        @Override
        public long getSizeInBytes() {
            return size;
        }

        @Override
        public boolean hasChainLengthIndex() {
            return heap.hasChainLengthIndex();
        }

        @Override
        public void indexChainLengths(SqlExecutionCircuitBreaker circuitBreaker) {
            if (frozen != this) {
                throw new IllegalStateException("hash join build has expired");
            }
            // A failure leaves the links as they are, and the build to its owner to close.
            heap.indexChainLengths(circuitBreaker);
        }

        void ofHeap(HashJoinPayloadSource payloads, long keysCount) {
            handleBase = heap.nextHandleBase();
            this.keysCount = keysCount;
            rowsAddress = heap.getAddress();
            rowsCount = heap.getRowCount();
            size = IntHashJoinBuild.this.getSizeInBytes();
            this.payloads = payloads;
            generation = heap.freeze();
        }
    }

    private class Frozen extends AbstractFrozen {
        private long keysAddress;
        private int slots;

        @Override
        public FrozenHashJoinBuild.IntProbe newProbe() {
            if (frozen != this) {
                throw new IllegalStateException("hash join build has expired");
            }
            return new View();
        }

        private void of(HashJoinPayloadSource payloads) {
            keysAddress = keys.slots.address;
            slots = keys.slotCount;
            ofHeap(payloads, keys.keyCount);
        }

        private class View extends AbstractHashJoinProbe implements FrozenHashJoinBuild.IntProbe {
            private long lookupKeysAddress;
            private int lookupMask;

            private View() {
                super(heap);
                try {
                    reopen();
                } catch (Throwable th) {
                    close();
                    throw th;
                }
            }

            @Override
            public void find(int key) {
                assert isCurrent();
                long slot = IntHashJoinKeyTable.findSlot(keysAddress, slots, key);
                next = toRowLink(Unsafe.getInt(slot + 4));
            }

            @Override
            public long findRowCountUnchecked(int key) {
                return getKeyRowCount(findHead(key));
            }

            @Override
            public boolean findSingleUnchecked(int key) {
                assert keysCount == rowsCount;
                if (rowsCount == 0) {
                    assert isCurrent();
                    next = 0;
                    return false;
                }
                final int head = findHead(key);
                next = 0;
                if (head == 0) {
                    return false;
                }
                positionAt(CompressedOffsets.uncompressBiased8(head));
                return true;
            }

            @Override
            public void findUnchecked(int key) {
                next = toRowLink(findHead(key));
            }

            @Override
            public void reopen() {
                if (frozen != Frozen.this) {
                    throw new IllegalStateException("hash join build has expired");
                }
                // This view is rebound after the previous execution drains. Cache the
                // immutable native lookup metadata for its entire acquired lifetime.
                lookupMask = slots - 1;
                lookupKeysAddress = keysAddress;
                ofSnapshot(payloads, handleBase, rowsAddress, rowsCount, generation);
            }

            private int findCollision(int key, long address) {
                final long base = lookupKeysAddress;
                final long limit = base + ((long) lookupMask + 1) * SLOT_SIZE;
                int head;
                do {
                    address += SLOT_SIZE;
                    if (address == limit) {
                        address = base;
                    }
                } while ((head = Unsafe.getInt(address + 4)) != 0 && Unsafe.getInt(address) != key);
                return head;
            }

            private int findHead(int key) {
                assert isCurrent();
                final int mask = lookupMask;
                final long base = lookupKeysAddress;
                long address = base + ((long) ((int) Hash.hashInt64(key) & mask)) * SLOT_SIZE;
                int head = Unsafe.getInt(address + 4);
                if (head != 0 && Unsafe.getInt(address) != key) {
                    head = findCollision(key, address);
                }
                return head;
            }
        }
    }

    // Walks the keys of each partition's key table, a parallel build's, or the serial build's one
    // table: the table's list, when it holds every key of the table, see IntHashJoinKeyTable, and its
    // used slots otherwise. A slot holds its key once, and its chain head, which counting the key rows
    // leaves in place, is non-zero. A build with key lists walks the slots of a table that outgrew its
    // list, more than one key per 16 slots, or that no presize grew before its first key, which only
    // its keys grew, but a build without them may walk few keys in the many slots of a presized
    // table, so either walk checks the breaker once per MiB it reads, as a rehash does.
    private final class KeyCursor implements SymbolKeyTranslator.BuildKeyCursor {
        private SqlExecutionCircuitBreaker circuitBreaker;
        private int key;
        private long keyListAddress;
        private int listedKeyCount;
        private int partition;
        private int position;
        private int slot;
        private int slotCount;
        private long slotsAddress;

        @Override
        public long getKeyCount() {
            assert frozen != null;
            return frozen.getKeyCount();
        }

        @Override
        public boolean hasNext() {
            while (true) {
                if (position < listedKeyCount) {
                    if ((position & (IntHashJoinKeyTable.LISTED_KEYS_PER_CHECK - 1)) == 0) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                    key = Unsafe.getInt(keyListAddress + (long) position++ * Integer.BYTES);
                    return true;
                }
                while (slot < slotCount) {
                    if ((slot & (IntHashJoinKeyTable.KEY_SLOTS_PER_CHECK - 1)) == 0) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                    final long address = slotsAddress + (long) slot++ * SLOT_SIZE;
                    if (Unsafe.getInt(address + 4) != 0) {
                        key = Unsafe.getInt(address);
                        return true;
                    }
                }
                if (partition + 1 >= partitions.getPartitionCount()) {
                    return false;
                }
                final IntHashJoinKeyTable table = tables.getQuick(++partition);
                position = slot = 0;
                if (table.isEveryKeyListed()) {
                    keyListAddress = table.keyList.address;
                    listedKeyCount = table.keyCount;
                    slotCount = 0;
                } else {
                    listedKeyCount = 0;
                    slotsAddress = table.slots.address;
                    slotCount = table.slotCount;
                }
            }
        }

        @Override
        public int next() {
            return key;
        }

        @Override
        public void toTop(SqlExecutionCircuitBreaker circuitBreaker) {
            assert frozen != null;
            this.circuitBreaker = circuitBreaker;
            partition = -1;
            position = slot = 0;
            listedKeyCount = slotCount = 0;
        }
    }

    /**
     * The snapshot of a parallel build of more than one partition. Its probes are a class of their
     * own, so that a reducer loop over a serial build's probes keeps one receiver class at each call
     * site, and one over these keeps another.
     */
    private class PartitionedFrozen extends AbstractFrozen {
        private long directoryAddress;
        private int partitionShift;

        @Override
        public FrozenHashJoinBuild.IntProbe newProbe() {
            if (frozen != this) {
                throw new IllegalStateException("hash join build has expired");
            }
            return new View();
        }

        private void of(HashJoinPayloadSource payloads, long keyCount) {
            directoryAddress = directory.address;
            partitionShift = partitions.getPartitionShift();
            ofHeap(payloads, keyCount);
        }

        private class View extends AbstractHashJoinProbe implements FrozenHashJoinBuild.IntProbe {
            private long lookupDirectory;
            private int lookupShift;

            private View() {
                super(heap);
                try {
                    reopen();
                } catch (Throwable th) {
                    close();
                    throw th;
                }
            }

            @Override
            public void find(int key) {
                next = toRowLink(findHead(key));
            }

            @Override
            public long findRowCountUnchecked(int key) {
                return getKeyRowCount(findHead(key));
            }

            @Override
            public boolean findSingleUnchecked(int key) {
                assert keysCount == rowsCount;
                if (rowsCount == 0) {
                    assert isCurrent();
                    next = 0;
                    return false;
                }
                final int head = findHead(key);
                next = 0;
                if (head == 0) {
                    return false;
                }
                positionAt(CompressedOffsets.uncompressBiased8(head));
                return true;
            }

            @Override
            public void findUnchecked(int key) {
                next = toRowLink(findHead(key));
            }

            @Override
            public void reopen() {
                if (frozen != PartitionedFrozen.this) {
                    throw new IllegalStateException("hash join build has expired");
                }
                lookupDirectory = directoryAddress;
                lookupShift = partitionShift;
                ofSnapshot(payloads, handleBase, rowsAddress, rowsCount, generation);
            }

            private int findHead(int key) {
                assert isCurrent();
                final long hash = Hash.hashInt64(key);
                final long entry = lookupDirectory + ((hash >>> 32) >>> lookupShift) * DIRECTORY_ENTRY_SIZE;
                final long base = Unsafe.getLong(entry);
                final int mask = (int) Unsafe.getLong(entry + Long.BYTES);
                long address = base + ((long) ((int) hash & mask)) * SLOT_SIZE;
                int head = Unsafe.getInt(address + 4);
                if (head != 0 && Unsafe.getInt(address) != key) {
                    final long limit = base + ((long) mask + 1) * SLOT_SIZE;
                    do {
                        address += SLOT_SIZE;
                        if (address == limit) {
                            address = base;
                        }
                    } while ((head = Unsafe.getInt(address + 4)) != 0 && Unsafe.getInt(address) != key);
                }
                return head;
            }
        }
    }
}
