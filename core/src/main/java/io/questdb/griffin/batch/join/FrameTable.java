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
import io.questdb.cairo.TableReader;
import io.questdb.cairo.idx.AbstractBitmapIndexReader;
import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.cairo.idx.BitmapIndexUtils;
import io.questdb.cairo.idx.IndexBwdNullReader;
import io.questdb.cairo.idx.IndexReader;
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
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A table on the right of a join by time, which the drivers of an execution search in place, see {@link FrameReader}: the
 * scan of the table, open while any of them holds it, see {@link SharedOpen}, the frames of its snapshot, and what the
 * kernel knows of them, see {@link NativeTimeJoins#createTable}, both of which the first of them to ask for builds. The
 * readers own the table, and the last one to close frees it.
 */
public final class FrameTable implements ExecutionMemory.Kept, QuietCloseable, SymbolTableSource {
    static final int BITMAP_SNAPSHOT_SIZE = 6;
    static final int FRAME_EMPTY = 2;
    static final int FRAME_KNOWN = 1;
    static final int FRAME_NOWHERE = Integer.MIN_VALUE;
    static final int FRAME_UNKNOWN = 0;
    static final int INDEX_ALL_NULL = 3;
    static final int INDEX_BITMAP = 2;
    static final int INDEX_FALLBACK_SCAN = 4;
    static final int INDEX_POSTING = 1;
    static final int INDEX_UNINIT = 0;
    private static final int[] EMPTY_INT_ARRAY = new int[0];
    private static final int MAX_COVERING_PRIME_KEYS = 262_144;
    private final LongList bwdBitmapSnapshots = new LongList();
    private final ObjList<AbstractPostingIndexReader> bwdPostingReaders = new ObjList<>();
    private final KeptBlock description;
    private final ObjList<NativeDictionary> dictionaries = new ObjList<>();
    private final IntList indexFrameStates = new IntList();
    private final ReentrantLock indexLock = new ReentrantLock();
    private final FiberEventWaitQueue indexWaiters = new FiberEventWaitQueue(FiberWaitCoordinator.REASON_PROGRESS);
    private final ObjList<MorselWait> morselWaiters = new ObjList<>(4);
    private final @Nullable ExecutionMemory memory;
    private final SharedOpen<SqlExecutionContext> opens = new SharedOpen<>(this::open, this::release);
    private final IntList partitionCovered = new IntList();
    private final IntList partitionIndexKind = new IntList();
    private final IntList partitionOpenedCache = new IntList();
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
    private int @Nullable [] coveringPrimeScratch;
    // the decompressed pages the decode of the largest Parquet frame holds in this execution, or -1 before it is measured
    private long decodePageBytes = -1;
    // the most native bytes the decoded frames of one reader took at once in this execution, 0 before measured
    private long frameBytes;
    private boolean hasFrames;
    private @Nullable AtomicLongArray indexFrameFirstTimes;
    private @Nullable AtomicLongArray indexFrameLastTimes;
    private boolean isClosed;
    private boolean isDesignatedTs;
    private volatile boolean isIndexStateReady;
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
        failure = releaseIndexState(failure);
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

    /**
     * Initializes the shared per-partition backward index cache and monotonic frame timestamp
     * bounds for indexed {@code ASOF}/{@code LT} joins once per execution.
     */
    void ensureIndexStateInitialized() {
        if (isIndexStateReady) {
            return;
        }
        if (!tryAcquireIndexLock()) {
            throw QueryPendingException.INSTANCE;
        }
        try {
            if (isIndexStateReady) {
                return;
            }
            final ConcurrentTimeFrameState frames = frames();
            final int partitionCount = frames.getPartitionCount();
            final int frameCount = frames.getFrameCount();
            partitionIndexKind.setAll(partitionCount, INDEX_UNINIT);
            partitionCovered.setAll(partitionCount, 0);
            partitionOpenedCache.setAll(partitionCount, 0);
            bwdPostingReaders.clear();
            bwdPostingReaders.setPos(partitionCount);
            bwdBitmapSnapshots.setAll(partitionCount * BITMAP_SNAPSHOT_SIZE, 0L);

            final AtomicLongArray firsts = new AtomicLongArray(frameCount);
            final AtomicLongArray lasts = new AtomicLongArray(frameCount);
            indexFrameStates.setAll(frameCount, FRAME_UNKNOWN);

            final DirectIntList partitions = frames.getFramePartitionIndexes();
            final DirectLongList rowCounts = frames.getFrameRowCounts();
            final LongList partitionTimestamps = frames.getPartitionTimestamps();
            final LongList partitionCeilings = frames.getPartitionCeilings();
            final PageFrameAddressCache addresses = frames.getAddressCache();
            long prevFirst = Long.MIN_VALUE;
            for (int i = 0; i < frameCount; i++) {
                final int pIdx = partitions.get(i);
                final long rows = rowCounts.get(i);
                long rawFirst = isDesignatedTs ? partitionTimestamps.getQuick(pIdx) : Long.MIN_VALUE;
                final long ceiling = isDesignatedTs ? partitionCeilings.getQuick(pIdx) : Long.MAX_VALUE;
                long rawLast = ceiling == Long.MAX_VALUE || ceiling == Long.MIN_VALUE ? Long.MAX_VALUE : ceiling - 1L;
                boolean isExact = false;
                if (isDesignatedTs
                        && rows > 0
                        && addresses.getFrameFormat(i) == PartitionFormat.PARQUET
                        && addresses.getPartitionFrameState(i) == 0
                        && addresses.getParquetDecoder(i) instanceof ParquetPartitionDecoder decoder) {
                    final int tsCol = decoder.metadata().getDesignatedTimestampColumnIndex();
                    final int rg = addresses.getParquetRowGroup(i);
                    if (tsCol >= 0 && rg >= 0 && rg < decoder.metadata().getRowGroupCount()) {
                        final long rgMin = decoder.rowGroupMinTimestamp(rg, tsCol);
                        final long rgMax = decoder.rowGroupMaxTimestamp(rg, tsCol);
                        if (rgMin != Numbers.LONG_NULL && rgMax != Numbers.LONG_NULL && rgMin <= rgMax) {
                            if (rgMin >= rawFirst) {
                                rawFirst = rgMin;
                            }
                            rawLast = rgMax;
                            if (addresses.isFrameRowCountExact(i)
                                    && addresses.getParquetRowGroupLo(i) == 0
                                    && addresses.getParquetRowGroupHi(i) == decoder.metadata().getRowGroupSize(rg)
                                    && rawFirst == rgMin
                                    && rawFirst >= prevFirst) {
                                isExact = true;
                            }
                        }
                    }
                }
                final long firstTime = Math.max(rawFirst, prevFirst);
                prevFirst = firstTime;
                final long lastTime = rawLast >= firstTime ? rawLast : Long.MAX_VALUE;
                firsts.set(i, firstTime);
                lasts.set(i, lastTime);
                indexFrameStates.setQuick(i, rows == 0 ? FRAME_EMPTY : isExact ? FRAME_KNOWN : FRAME_UNKNOWN);
            }
            indexFrameFirstTimes = firsts;
            indexFrameLastTimes = lasts;
            isIndexStateReady = true;
        } finally {
            indexLock.unlock();
            indexWaiters.fireAll();
        }
    }

    /**
     * Ensures {@code partitionIndex} is opened in {@link ConcurrentTimeFrameState}, serializing
     * cold-path {@link TableReader} mutations with {@link #ensurePartitionIndex} under {@link #indexLock}.
     * Throws {@link QueryPendingException} if another fiber holds the lock.
     */
    void ensurePartitionOpenedForIndex(int partitionIndex) {
        if (partitionOpenedCache.getVolatile(partitionIndex) != 0) {
            return;
        }
        if (!tryAcquireIndexLock()) {
            throw QueryPendingException.INSTANCE;
        }
        try {
            if (partitionOpenedCache.getVolatile(partitionIndex) != 0) {
                return;
            }
            state.ensurePartitionOpened(partitionIndex);
            partitionOpenedCache.setOrdered(partitionIndex, 1);
        } finally {
            indexLock.unlock();
            indexWaiters.fireAll();
        }
    }

    /**
     * Lazily initializes and returns the backward index kind for {@code partitionIndex}
     * ({@link #INDEX_POSTING}, {@link #INDEX_BITMAP}, {@link #INDEX_ALL_NULL}, or
     * {@link #INDEX_FALLBACK_SCAN}). Hot path after first touch per partition is lock-free.
     * Also ensures the partition is opened before reading its index or frame addresses.
     */
    int ensurePartitionIndex(int partitionIndex, int rightKeyTableCol, @Nullable int[] requiredIncludes) {
        final int cached = partitionIndexKind.getVolatile(partitionIndex);
        if (cached != INDEX_UNINIT) {
            return cached;
        }
        if (!tryAcquireIndexLock()) {
            throw QueryPendingException.INSTANCE;
        }
        try {
            final int rechecked = partitionIndexKind.getVolatile(partitionIndex);
            if (rechecked != INDEX_UNINIT) {
                return rechecked;
            }
            if (partitionOpenedCache.getVolatile(partitionIndex) == 0) {
                state.ensurePartitionOpened(partitionIndex);
                partitionOpenedCache.setOrdered(partitionIndex, 1);
            }
            final TableReader reader = ((TablePageFrameCursor) scan.getPageFrameCursor()).getTableReader();
            assert !reader.hasSharedPartitions() : "indexed ASOF lookup requires a private TableReader";
            if (reader.hasSharedPartitions()
                    || partitionIndex >= reader.getPartitionCount()
                    || !reader.getMetadata().isColumnIndexed(rightKeyTableCol)) {
                partitionIndexKind.setOrdered(partitionIndex, INDEX_FALLBACK_SCAN);
                return INDEX_FALLBACK_SCAN;
            }
            final IndexReader idxReader = reader.getIndexReader(partitionIndex, rightKeyTableCol, IndexReader.DIR_BACKWARD);
            final AbstractPostingIndexReader posting = idxReader != null ? idxReader.unwrapBasePostingReader() : null;
            if (posting != null) {
                posting.reloadConditionally();
                final boolean isCovered;
                if (requiredIncludes != null) {
                    if (requiredIncludes.length == 0) {
                        posting.prepareForDetachedReads(EMPTY_INT_ARRAY, 0, null);
                        isCovered = true;
                    } else {
                        final int keyCount = posting.getKeyCount();
                        if (keyCount <= MAX_COVERING_PRIME_KEYS) {
                            final int[] allKeys = ensureCoveringPrimeScratch(keyCount);
                            posting.prepareForDetachedReads(allKeys, keyCount, requiredIncludes);
                            isCovered = posting.hasPreparedCoveringColumns(requiredIncludes);
                        } else {
                            posting.prepareForDetachedReads(EMPTY_INT_ARRAY, 0, null);
                            isCovered = false;
                        }
                    }
                } else {
                    posting.prepareForDetachedReads(EMPTY_INT_ARRAY, 0, null);
                    isCovered = false;
                }
                bwdPostingReaders.setQuick(partitionIndex, posting);
                partitionCovered.setQuick(partitionIndex, isCovered ? 1 : 0);
                posting.setFrozen(true);
                partitionIndexKind.setOrdered(partitionIndex, INDEX_POSTING);
                return INDEX_POSTING;
            }
            if (idxReader instanceof IndexBwdNullReader) {
                partitionIndexKind.setOrdered(partitionIndex, INDEX_ALL_NULL);
                return INDEX_ALL_NULL;
            }
            if (idxReader instanceof AbstractBitmapIndexReader bitmap) {
                final int slot = partitionIndex * BITMAP_SNAPSHOT_SIZE;
                final long columnTop = bitmap.getColumnTop();
                final long rawKeyCount = bitmap.getKeyCount() - (columnTop > 0 ? 1 : 0);
                final long mappedKeys = Math.max(0L, (bitmap.getKeyMemorySize() - BitmapIndexUtils.KEY_FILE_RESERVED) / BitmapIndexUtils.KEY_ENTRY_SIZE);
                bwdBitmapSnapshots.setQuick(slot, bitmap.getKeyBaseAddress() + BitmapIndexUtils.getKeyEntryOffset(0));
                bwdBitmapSnapshots.setQuick(slot + 1, Math.min(rawKeyCount, mappedKeys));
                bwdBitmapSnapshots.setQuick(slot + 2, bitmap.getValueBaseAddress());
                bwdBitmapSnapshots.setQuick(slot + 3, bitmap.getValueMemorySize());
                bwdBitmapSnapshots.setQuick(slot + 4, bitmap.getValueBlockCapacity());
                bwdBitmapSnapshots.setQuick(slot + 5, columnTop);
                partitionIndexKind.setOrdered(partitionIndex, INDEX_BITMAP);
                return INDEX_BITMAP;
            }
            partitionIndexKind.setOrdered(partitionIndex, INDEX_FALLBACK_SCAN);
            return INDEX_FALLBACK_SCAN;
        } finally {
            indexLock.unlock();
            indexWaiters.fireAll();
        }
    }

    /**
     * Finds the last frame whose first row is not after {@code targetTime}, returning:
     * <ul>
     *     <li>{@code >= 0}: the {@link #FRAME_KNOWN} frame index to search;</li>
     *     <li>{@code < 0} and {@code != FRAME_NOWHERE}: {@code ~askFrame}, an {@link #FRAME_UNKNOWN}
     *         frame whose timestamp bounds should be probed next;</li>
     *     <li>{@link #FRAME_NOWHERE}: no frame can contain a row {@code <= targetTime}.</li>
     * </ul>
     */
    int findIndexFrame(long targetTime) {
        final AtomicLongArray firsts = indexFrameFirstTimes;
        assert firsts != null;
        final int frameCount = firsts.length();
        if (frameCount == 0) {
            return FRAME_NOWHERE;
        }
        int lo = 0;
        int hi = frameCount;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (firsts.get(mid) <= targetTime) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        for (int frame = lo - 1; frame >= 0; frame--) {
            final int st = indexFrameStates.getVolatile(frame);
            if (st == FRAME_KNOWN) {
                if (firsts.get(frame) <= targetTime) {
                    return frame;
                }
            } else if (st == FRAME_UNKNOWN) {
                final long shared = firsts.get(frame);
                int count = 0;
                int at = frame;
                while (at >= 0) {
                    final int s = indexFrameStates.getVolatile(at);
                    if (s == FRAME_KNOWN || firsts.get(at) != shared) {
                        break;
                    }
                    if (s == FRAME_UNKNOWN) {
                        count++;
                    }
                    at--;
                }
                int targetIdx = (count - 1) >>> 1;
                int ask = frame;
                for (int i = frame; i > at; i--) {
                    if (indexFrameStates.getVolatile(i) == FRAME_UNKNOWN) {
                        if (targetIdx == 0) {
                            ask = i;
                            break;
                        }
                        targetIdx--;
                    }
                }
                return ~ask;
            }
        }
        return FRAME_NOWHERE;
    }

    LongList getBwdBitmapSnapshots() {
        return bwdBitmapSnapshots;
    }

    AbstractPostingIndexReader getBwdPostingReader(int partitionIndex) {
        return bwdPostingReaders.getQuick(partitionIndex);
    }

    long getIndexFrameFirstTime(int frame) {
        assert indexFrameFirstTimes != null;
        return indexFrameFirstTimes.get(frame);
    }

    long getIndexFrameLastTime(int frame) {
        assert indexFrameLastTimes != null;
        return indexFrameLastTimes.get(frame);
    }

    int getIndexFrameState(int frame) {
        return indexFrameStates.getVolatile(frame);
    }

    boolean isPartitionCovered(int partitionIndex) {
        return partitionCovered.getQuick(partitionIndex) != 0;
    }

    void learnIndexFrameBounds(int frame, long firstTime, long lastTime) {
        if (indexFrameStates.getVolatile(frame) == FRAME_EMPTY) {
            return;
        }
        final AtomicLongArray firsts = indexFrameFirstTimes;
        final AtomicLongArray lasts = indexFrameLastTimes;
        assert firsts != null && lasts != null;
        final int n = firsts.length();
        for (int i = frame; i < n; i++) {
            long prev = firsts.get(i);
            while (prev < firstTime) {
                if (firsts.compareAndSet(i, prev, firstTime)) {
                    break;
                }
                prev = firsts.get(i);
            }
            if (prev >= firstTime) {
                break;
            }
        }
        final long effectiveLast = Math.max(firstTime, lastTime);
        long prevLast = lasts.get(frame);
        while (prevLast > effectiveLast) {
            if (lasts.compareAndSet(frame, prevLast, effectiveLast)) {
                break;
            }
            prevLast = lasts.get(frame);
        }
        indexFrameStates.setOrdered(frame, FRAME_KNOWN);
    }

    void markIndexFrameEmpty(int frame) {
        indexFrameStates.setOrdered(frame, FRAME_EMPTY);
    }

    private int[] ensureCoveringPrimeScratch(int keyCount) {
        int[] scratch = coveringPrimeScratch;
        if (scratch == null || scratch.length < keyCount) {
            final int oldLen = scratch != null ? scratch.length : 0;
            final int newLen = Math.max(keyCount, Math.min(MAX_COVERING_PRIME_KEYS, Math.max(64, oldLen << 1)));
            final int[] grown = new int[newLen];
            for (int i = 0; i < newLen; i++) {
                grown[i] = i;
            }
            coveringPrimeScratch = grown;
            return grown;
        }
        return scratch;
    }

    private @Nullable Throwable releaseIndexState(@Nullable Throwable failure) {
        for (int i = 0, n = bwdPostingReaders.size(); i < n; i++) {
            final AbstractPostingIndexReader posting = bwdPostingReaders.getQuick(i);
            if (posting != null) {
                bwdPostingReaders.setQuick(i, null);
                try {
                    posting.setFrozen(false);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
        }
        bwdPostingReaders.clear();
        bwdBitmapSnapshots.clear();
        partitionIndexKind.clear();
        partitionCovered.clear();
        partitionOpenedCache.clear();
        indexFrameStates.clear();
        indexFrameFirstTimes = null;
        indexFrameLastTimes = null;
        isIndexStateReady = false;
        indexWaiters.fireAll();
        return failure;
    }

    private boolean tryAcquireIndexLock() {
        if (indexLock.tryLock()) {
            return true;
        }
        final TaskWait.Sink sink = context == null ? null : TaskWait.current();
        if (sink != null) {
            sink.accept(context.createTaskWait((coordinator, token) -> {
                if (!coordinator.armEvent(token, indexWaiters)) {
                    return false;
                }
                if (!indexLock.isLocked()) {
                    coordinator.fire(token, FiberWaitCoordinator.REASON_PROGRESS);
                }
                return true;
            }));
            return false;
        }
        indexLock.lock();
        return true;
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
