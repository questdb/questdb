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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.KeptLists;
import io.questdb.griffin.batch.SharedOpen;
import io.questdb.griffin.batch.expr.NativeDictionary;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.idx.AbstractBitmapIndexReader;
import io.questdb.cairo.idx.BitmapIndexUtils;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeTimeJoins;
import io.questdb.griffin.engine.table.ConcurrentTimeFrameState;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * A table on the right of a join by time, which the drivers of an execution search in place, see {@link FrameReader}: the
 * scan of the table, open while any of them holds it, see {@link SharedOpen}, the frames of its snapshot, and what the
 * kernel knows of them, see {@link NativeTimeJoins#createTable}, both of which the first of them to ask for builds. The
 * readers own the table, and the last one to close frees it.
 */
public final class FrameTable implements ExecutionMemory.Kept, QuietCloseable, SymbolTableSource {
    private final KeptBlock description;
    private final ObjList<NativeDictionary> dictionaries = new ObjList<>();
    private final ObjList<MorselWait> morselWaiters = new ObjList<>(4);
    private final @Nullable ExecutionMemory memory;
    private final SharedOpen<SqlExecutionContext> opens = new SharedOpen<>(this::open, this::release);
    private final TimeRight right;
    // the frames, which each execution builds again, see #open
    private final ConcurrentTimeFrameState state = new ConcurrentTimeFrameState();
    private final KeptLists stateLists = new KeptLists() {
        @Override
        protected void clear() {
            state.clear();
        }

        @Override
        protected void free() {
            state.close();
        }

        @Override
        protected long getBytes() {
            return state.getMetadataBytes();
        }

        @Override
        protected void setTracker(@Nullable MemoryTracker tracker) {
            state.setMetadataMemoryTracker(tracker);
        }
    };
    private SqlExecutionContext context;
    // the decompressed pages the decode of the largest Parquet frame holds in this execution, or -1 before it is measured
    private long decodePageBytes = -1;
    // the most native bytes the decoded frames of one reader took at once in this execution, 0 before measured
    private long frameBytes;
    private boolean hasFrames;
    private boolean isClosed;
    private boolean isDesignatedTs;
    private boolean isTableDirty;
    private boolean isTableKept;
    private boolean isTableLoaded;
    private int maxRows;
    private int minRows;
    private int readerCount;
    private TableScan scan;
    private long spec;
    // the frames as the kernel knows them, kept across executions when `memory != null`
    private long table;
    private MemoryTracker tracker;
    private int workerCount;

    /**
     * The table of {@code scan}, whose rows {@code right} describes. {@code isFiltered}: the readers filter its rows. Takes
     * {@code scan}, unless it fails. {@code memory}: that of the descriptions of the dictionaries and the native table,
     * which stay for the next execution then, or null.
     */
    FrameTable(TableScan scan, TimeRight right, boolean isFiltered, @Nullable ExecutionMemory memory) {
        this.memory = memory;
        this.description = new KeptBlock(memory);
        this.scan = scan;
        this.right = right;
        final JoinKeyColumns keys = right.keys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final int type = right.metadata().getColumnType(keys.getRightColumn(i));
            dictionaries.add(ColumnType.isSymbol(type) ? new NativeDictionary(memory) : null);
        }
        this.spec = right.createTableSpec(isFiltered);
    }

    @Override
    public void close() {
        synchronized (this) {
            if (readerCount != 0 || isClosed) {
                return;
            }
            isClosed = true;
        }
        CairoException.rethrowCleanupFailure(closeInternal(null));
    }

    synchronized void retainReader() {
        assert !isClosed : "retained closed FrameTable";
        readerCount++;
    }

    @Nullable Throwable releaseReader(@Nullable Throwable failure) {
        synchronized (this) {
            assert readerCount > 0 : "FrameTable released more times than retained";
            if (--readerCount != 0 || isClosed) {
                return failure;
            }
            isClosed = true;
        }
        return closeInternal(failure);
    }

    @Override
    public synchronized void destroy() {
        if (table != 0) {
            NativeTimeJoins.destroyTable(table);
            table = 0;
            isTableLoaded = false;
            isTableDirty = false;
            if (isTableKept && memory != null) {
                memory.remove(this);
                isTableKept = false;
            }
        }
    }

    @Override
    public int getMemoryTag() {
        return MemoryTag.NATIVE_JOIN_MAP;
    }

    @Override
    public synchronized void renew() {
        if (table != 0) {
            NativeTimeJoins.renewTable(table, memory.getExcessBytes());
        }
    }

    private @Nullable Throwable closeInternal(@Nullable Throwable failure) {
        assert !opens.isOpen() : "FrameTable closed while a reader still holds it open";
        destroy();
        failure = Misc.freeBestEffort(failure, stateLists);
        failure = Misc.freeBestEffort(failure, scan);
        scan = null;
        failure = Misc.freeBestEffort(failure, description);
        failure = Misc.freeObjListBestEffort(failure, dictionaries);
        dictionaries.clear();
        if (spec != 0) {
            NativeTimeJoins.destroyTableSpec(spec);
            spec = 0;
        }
        return failure;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return scan.getPageFrameCursor().getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return scan.newSymbolTable(columnIndex);
    }

    public synchronized ConcurrentTimeFrameState frames() {
        if (!hasFrames) {
            try {
                final TablePageFrameCursor cursor = (TablePageFrameCursor) scan.getPageFrameCursor();
                stateLists.open(memory, tracker);
                state.of(cursor, scan.getMetadata(), cursor.getColumnMapping(), minRows, maxRows, workerCount, tracker);
                state.setWaitContext(context);
                isDesignatedTs = computeIsDesignatedTimestamp(state.getAddressCache());
                hasFrames = true;
            } catch (Throwable th) {
                Misc.free(stateLists, th);
                throw th;
            }
        }
        return state;
    }

    /**
     * The addresses of the frames, which {@link #frames()} builds in each execution.
     */
    PageFrameAddressCache getAddressCache() {
        return state.getAddressCache();
    }

    /**
     * The decompressed pages that the decode of the largest Parquet frame holds while it decodes, measured once an
     * execution through {@code pool}, which a reader bound to the execution's frames; 0 for native frames, which decode
     * nothing.
     */
    synchronized long getDecodePageBytes(PageFrameMemoryPool pool) {
        if (decodePageBytes < 0) {
            final PageFrameAddressCache frames = frames().getAddressCache();
            long most = 0;
            if (frames.hasDecodedFrames()) {
                try (ParquetDecodeProgress progress = new ParquetDecodeProgress()) {
                    for (int i = 0, n = frames.getFrameCount(); i < n; i++) {
                        if (frames.getFrameFormat(i) == PartitionFormat.PARQUET) {
                            progress.forget();
                            most = Math.max(most, pool.windowPageBytes(i, 0, (int) frames.getFrameSize(i), progress));
                        }
                    }
                }
            }
            decodePageBytes = most;
        }
        return decodePageBytes;
    }

    /**
     * The most native bytes the decoded frames of one reader took at once in this execution, as the readers measured them,
     * see {@link #observeFrameBytes}, or 0 before any did.
     */
    synchronized long getFrameBytes() {
        return frameBytes;
    }

    RecordMetadata getMetadata() {
        return right.metadata();
    }

    public TableScan getScan() {
        return scan;
    }

    /**
     * The rows of the frames, or as many as they have at most.
     */
    public long getRowCount() {
        final DirectLongList rowCounts = frames().getFrameRowCounts();
        long rowCount = 0;
        for (long i = 0, n = rowCounts.size(); i < n; i++) {
            rowCount += rowCounts.get(i);
        }
        return rowCount;
    }

    int getWorkerCount() {
        return workerCount;
    }

    MorselWait newMorselWait() {
        return new MorselWait();
    }

    void wakeMorselWaiters() {
        while (true) {
            final Runnable wake;
            synchronized (this) {
                wake = popReadyMorselWaiterLocked(false);
            }
            if (wake == null) {
                return;
            }
            wake.run();
        }
    }

    private @Nullable Runnable popReadyMorselWaiterLocked(boolean isWakeAll) {
        for (int i = 0, n = morselWaiters.size(); i < n; i++) {
            final MorselWait waiter = morselWaiters.getQuick(i);
            if (isWakeAll || table == 0 || NativeTimeJoins.isAsofMorselReady(table, waiter.ordinal)) {
                morselWaiters.remove(i);
                return waiter.fireLocked();
            }
        }
        return null;
    }

    /**
     * The specification of the search, for the drivers of the join.
     */
    long getSpec() {
        return spec;
    }

    /**
     * The table as the kernel searches it, see {@link NativeTimeJoins#createTable}.
     */
    synchronized long getTable() {
        if (!isTableLoaded) {
            final ConcurrentTimeFrameState frames = frames();
            final int frameCount = frames.getFrameCount();
            final int keyCount = dictionaries.size();
            final long framesSize = (long) frameCount * NativeTimeJoins.FRAME_SIZE;
            final long size = framesSize + (long) keyCount * NativeTimeJoins.SYMBOL_MAP_SIZE;
            final long address = size > 0 ? description.get(size, tracker) : 0;
            final DirectIntList partitions = frames.getFramePartitionIndexes();
            final DirectLongList rowCounts = frames.getFrameRowCounts();
            final LongList partitionTimestamps = frames.getPartitionTimestamps();
            final PageFrameAddressCache addresses = frames.getAddressCache();
            for (int i = 0; i < frameCount; i++) {
                final long frame = address + (long) i * NativeTimeJoins.FRAME_SIZE;
                final long rowCount = rowCounts.get(i);
                long firstTime = isDesignatedTs ? partitionTimestamps.getQuick(partitions.get(i)) : Long.MIN_VALUE;
                long lastTime = Long.MAX_VALUE;
                long isExact = 0;
                if (isDesignatedTs
                        && rowCount > 0
                        && addresses.getFrameFormat(i) == PartitionFormat.PARQUET
                        && addresses.getPartitionFrameState(i) == 0
                        && addresses.getParquetDecoder(i) instanceof ParquetPartitionDecoder decoder) {
                    final int tsCol = decoder.metadata().getDesignatedTimestampColumnIndex();
                    final int rg = addresses.getParquetRowGroup(i);
                    if (tsCol >= 0 && rg >= 0 && rg < decoder.metadata().getRowGroupCount()) {
                        final long rgMin = decoder.rowGroupMinTimestamp(rg, tsCol);
                        final long rgMax = decoder.rowGroupMaxTimestamp(rg, tsCol);
                        if (rgMin != Numbers.LONG_NULL && rgMax != Numbers.LONG_NULL && rgMin <= rgMax) {
                            if (rgMin >= firstTime) {
                                firstTime = rgMin;
                            }
                            lastTime = rgMax;
                            if (addresses.isFrameRowCountExact(i)
                                    && addresses.getParquetRowGroupLo(i) == 0
                                    && addresses.getParquetRowGroupHi(i) == decoder.metadata().getRowGroupSize(rg)
                                    && firstTime == rgMin) {
                                isExact = 1;
                            }
                        }
                    }
                }
                Unsafe.putLong(frame + NativeTimeJoins.FRAME_TIME_OFFSET, firstTime);
                Unsafe.putLong(frame + NativeTimeJoins.FRAME_LAST_TIME_OFFSET, lastTime);
                Unsafe.putLong(frame + NativeTimeJoins.FRAME_ROWS_OFFSET, rowCount);
                Unsafe.putLong(frame + NativeTimeJoins.FRAME_IS_EXACT_OFFSET, isExact);
            }
            if (keyCount > 0) {
                Unsafe.getUnsafe().setMemory(address + framesSize, (long) keyCount * NativeTimeJoins.SYMBOL_MAP_SIZE, (byte) 0);
                for (int i = 0; i < keyCount; i++) {
                    final NativeDictionary dictionary = dictionaries.getQuick(i);
                    if (dictionary != null) {
                        describe(getSymbolTable(right.keys().getRightColumn(i)), dictionary, address + framesSize + (long) i * NativeTimeJoins.SYMBOL_MAP_SIZE);
                    }
                }
            }
            if (table == 0) {
                table = NativeTimeJoins.createTable(spec, ExecutionMemory.allocator(memory, MemoryTag.NATIVE_JOIN_MAP, tracker),
                        address, frameCount, address + framesSize, keyCount);
                if (memory != null) {
                    memory.add(this);
                    isTableKept = true;
                }
            } else {
                isTableDirty = true;
                NativeTimeJoins.resetTable(table, spec, address, frameCount, address + framesSize, keyCount);
                isTableDirty = false;
            }
            isTableLoaded = true;
        }
        return table;
    }

    /**
     * Whether every frame is a Parquet frame whose row-group timestamp statistics are directly readable without opening
     * native partitions.
     */
    boolean isAllParquet() {
        final ConcurrentTimeFrameState frames = frames();
        final int frameCount = frames.getFrameCount();
        if (frameCount == 0) {
            return false;
        }
        final PageFrameAddressCache addresses = frames.getAddressCache();
        if (!addresses.hasDecodedFrames() || !isDesignatedTs) {
            return false;
        }
        for (int i = 0; i < frameCount; i++) {
            if (addresses.getFrameFormat(i) != PartitionFormat.PARQUET
                    || addresses.getPartitionFrameState(i) != 0
                    || !(addresses.getParquetDecoder(i) instanceof ParquetPartitionDecoder decoder)) {
                return false;
            }
            final int tsCol = decoder.metadata().getDesignatedTimestampColumnIndex();
            final int rg = addresses.getParquetRowGroup(i);
            if (tsCol < 0 || rg < 0 || rg >= decoder.metadata().getRowGroupCount()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the join's timestamp column is the table's designated timestamp column (so partition timestamps and
     * Parquet designated-timestamp row-group statistics bound frame timestamps). Caller must have already called
     * {@link #frames()}.
     */
    public boolean isDesignatedTimestamp() {
        return isDesignatedTs;
    }

    /**
     * Whether the times of the table count nanoseconds, rather than microseconds.
     */
    public boolean isNano() {
        return ColumnType.isTimestampNano(getMetadata().getColumnType(getMetadata().getTimestampIndex()));
    }

    /**
     * The maximum timestamp of Parquet frame {@code frame} from its row-group metadata, or {@link Long#MAX_VALUE} when
     * unavailable. Does not open unopened native partitions. Caller must have already called {@link #frames()}.
     */
    public long parquetMaxTime(PageFrameAddressCache addresses, int frame) {
        if (isDesignatedTs
                && addresses.getFrameFormat(frame) == PartitionFormat.PARQUET
                && addresses.getPartitionFrameState(frame) == 0
                && addresses.getParquetDecoder(frame) instanceof ParquetPartitionDecoder decoder) {
            final int tsCol = decoder.metadata().getDesignatedTimestampColumnIndex();
            final int rg = addresses.getParquetRowGroup(frame);
            if (tsCol >= 0 && rg >= 0 && rg < decoder.metadata().getRowGroupCount()) {
                final long rgMin = decoder.rowGroupMinTimestamp(rg, tsCol);
                final long rgMax = decoder.rowGroupMaxTimestamp(rg, tsCol);
                if (rgMin != Numbers.LONG_NULL && rgMax != Numbers.LONG_NULL && rgMin <= rgMax) {
                    return rgMax;
                }
            }
        }
        return Long.MAX_VALUE;
    }

    /**
     * The minimum timestamp of Parquet frame {@code frame} from its row-group metadata, or {@link Numbers#LONG_NULL} when
     * unavailable. Does not open unopened native partitions. Caller must have already called {@link #frames()}.
     */
    public long parquetMinTime(PageFrameAddressCache addresses, int frame) {
        if (isDesignatedTs
                && addresses.getFrameFormat(frame) == PartitionFormat.PARQUET
                && addresses.getPartitionFrameState(frame) == 0
                && addresses.getParquetDecoder(frame) instanceof ParquetPartitionDecoder decoder) {
            final int tsCol = decoder.metadata().getDesignatedTimestampColumnIndex();
            final int rg = addresses.getParquetRowGroup(frame);
            if (tsCol >= 0 && rg >= 0 && rg < decoder.metadata().getRowGroupCount()) {
                final long rgMin = decoder.rowGroupMinTimestamp(rg, tsCol);
                final long rgMax = decoder.rowGroupMaxTimestamp(rg, tsCol);
                if (rgMin != Numbers.LONG_NULL && rgMax != Numbers.LONG_NULL && rgMin <= rgMax) {
                    return rgMin;
                }
            }
        }
        return Numbers.LONG_NULL;
    }

    /**
     * The largest Parquet frame row count not exceeding {@code maxRows}, or 0 when the table has no such Parquet frame.
     */
    long parquetRowGroupRows(long maxRows) {
        final ConcurrentTimeFrameState frames = frames();
        final PageFrameAddressCache addresses = frames.getAddressCache();
        if (!addresses.hasDecodedFrames()) {
            return 0;
        }
        final DirectLongList rowCounts = frames.getFrameRowCounts();
        long best = 0;
        for (int i = 0, n = frames.getFrameCount(); i < n; i++) {
            if (addresses.getFrameFormat(i) == PartitionFormat.PARQUET) {
                final long rows = rowCounts.get(i);
                if (rows > best && rows <= maxRows) {
                    best = rows;
                }
            }
        }
        return best;
    }

    private boolean computeIsDesignatedTimestamp(PageFrameAddressCache addresses) {
        final int tableTsIndex = ((TablePageFrameCursor) scan.getPageFrameCursor()).getTableReader().getMetadata().getTimestampIndex();
        final int tsIndex = getMetadata().getTimestampIndex();
        return tableTsIndex >= 0 && tsIndex >= 0 && tableTsIndex == addresses.getColumnMapping().getColumnIndex(tsIndex);
    }

    /**
     * A hold of one more reader of the table, through which it holds the table open in each execution.
     */
    public SharedOpen.Hold<SqlExecutionContext> newHold() {
        return opens.newHold();
    }

    /**
     * Whether opening the underlying table scan can suspend waiting for WAL progress.
     */
    public boolean waitsAtOpen() {
        return scan.waitsAtOpen();
    }

    /**
     * Records that the decoded frames of a reader took {@code bytes} at once.
     */
    synchronized void observeFrameBytes(long bytes) {
        frameBytes = Math.max(frameBytes, bytes);
    }

    /**
     * The time of row {@code row} of frame {@code frame}, or where the frame lies on no pages of the table the first one of
     * its row group or its partition. A wait for the partition raises its exception, and the call comes again.
     */
    public long timeNear(int frame, long row) {
        final ConcurrentTimeFrameState frames = frames();
        final PageFrameAddressCache addresses = frames.getAddressCache();
        if (addresses.getFrameFormat(frame) == PartitionFormat.PARQUET) {
            final long rgMin = parquetMinTime(addresses, frame);
            if (rgMin != Numbers.LONG_NULL) {
                return rgMin;
            }
            return isDesignatedTs ? frames.getPartitionTimestamps().getQuick(frames.getFramePartitionIndexes().get(frame)) : Long.MIN_VALUE;
        }
        final int partition = frames.getFramePartitionIndexes().get(frame);
        if (!frames.tryEnsurePartitionOpened(partition)) {
            throw QueryPendingException.INSTANCE;
        }
        if (addresses.getFrameFormat(frame) == PartitionFormat.NATIVE) {
            final long page = addresses.getPageAddresses().get(addresses.toColumnOffset(frame) + getMetadata().getTimestampIndex());
            if (page != 0) {
                return Unsafe.getLong(page + row * Long.BYTES);
            }
        }
        return isDesignatedTs ? frames.getPartitionTimestamps().getQuick(partition) : Long.MIN_VALUE;
    }

    /**
     * Describes {@code symbols}, those of a column of the table, at {@code address}, see
     * {@link NativeTimeJoins#SYMBOL_MAP_SIZE}. A column that no row of the table has keys of has no index.
     */
    private void describe(SymbolTable symbols, NativeDictionary dictionary, long address) {
        Unsafe.putLong(address + NativeTimeJoins.SYMBOL_MAP_DICTIONARY_OFFSET, dictionary.describe(symbols.getStaticSymbolTable(), tracker));
        if (symbols.getBackingSymbolMapReader() instanceof SymbolMapReaderImpl map) {
            final AbstractBitmapIndexReader index = map.getIndexReader();
            Unsafe.putLong(address + NativeTimeJoins.SYMBOL_MAP_ENTRIES_OFFSET, index.getKeyBaseAddress() + BitmapIndexUtils.getKeyEntryOffset(0));
            Unsafe.putLong(address + NativeTimeJoins.SYMBOL_MAP_ENTRY_COUNT_OFFSET, index.getKeyCount());
            Unsafe.putLong(address + NativeTimeJoins.SYMBOL_MAP_BLOCKS_OFFSET, index.getValueBaseAddress());
            Unsafe.putLong(address + NativeTimeJoins.SYMBOL_MAP_BLOCKS_SIZE_OFFSET, index.getValueMemorySize());
            Unsafe.putLong(address + NativeTimeJoins.SYMBOL_MAP_BLOCK_MASK_OFFSET, index.getValueBlockCapacity());
            Unsafe.putLong(address + NativeTimeJoins.SYMBOL_MAP_MAX_HASH_OFFSET, map.getMaxHash());
        }
    }

    private void open(SqlExecutionContext context) throws SqlException {
        scan.open(context);
        this.context = context;
        minRows = context.getPageFrameMinRows();
        maxRows = context.getPageFrameMaxRows();
        workerCount = BatchRuntime.executionDriverCount(context);
        tracker = context.getMemoryTracker();
    }

    private @Nullable Throwable release(@Nullable Throwable failure) {
        while (true) {
            final Runnable wake;
            synchronized (this) {
                wake = popReadyMorselWaiterLocked(true);
            }
            if (wake == null) {
                break;
            }
            wake.run();
        }
        if (table != 0) {
            if (memory == null || failure != null || isTableDirty) {
                destroy();
            } else {
                try {
                    NativeTimeJoins.clearTable(table);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                    destroy();
                }
            }
        }
        isTableLoaded = false;
        isTableDirty = false;
        description.release();
        failure = NativeDictionary.releaseAll(dictionaries, failure);
        decodePageBytes = -1;
        frameBytes = 0;
        hasFrames = false;
        isDesignatedTs = false;
        stateLists.release();
        try {
            if (scan != null) {
                scan.release();
            }
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        tracker = null;
        context = null;
        return failure;
    }

    final class MorselWait extends TaskWait {
        private boolean isArmed;
        private int ordinal;
        private volatile int reason;
        private @Nullable Runnable wake;

        @Override
        public void arm(Runnable wake) {
            final boolean isReady;
            synchronized (FrameTable.this) {
                isReady = table == 0 || NativeTimeJoins.isAsofMorselReady(table, ordinal);
                if (isReady) {
                    reason = FiberWaitCoordinator.REASON_PROGRESS;
                } else {
                    this.wake = wake;
                    this.isArmed = true;
                    morselWaiters.add(this);
                }
            }
            if (isReady) {
                wake.run();
            }
        }

        @Override
        public void close() {
            synchronized (FrameTable.this) {
                if (isArmed) {
                    morselWaiters.remove(this);
                    isArmed = false;
                }
                wake = null;
            }
        }

        @Override
        public int getReason() {
            return reason;
        }

        void prepare(int ordinal) {
            this.ordinal = ordinal;
            this.reason = FiberWaitCoordinator.REASON_NONE;
            this.wake = null;
            this.isArmed = false;
        }

        private @Nullable Runnable fireLocked() {
            isArmed = false;
            reason = FiberWaitCoordinator.REASON_PROGRESS;
            final Runnable callback = wake;
            wake = null;
            return callback;
        }
    }
}
