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

import io.questdb.griffin.batch.BatchDelivery;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.cairo.AbstractFullPartitionFrameCursor;
import io.questdb.cairo.AbstractIntervalPartitionFrameCursor;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.PartitionGeometry;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.idx.AbstractBitmapIndexReader;
import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.cairo.idx.IndexBwdNullReader;
import io.questdb.cairo.idx.IndexFwdNullReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.idx.SourceRowCursor;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrame;
import io.questdb.cairo.sql.PartitionFrameCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeKeyRows;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.functions.regex.SymbolKeySetProvider;
import io.questdb.griffin.engine.table.CoveringIndexRecordCursorFactory;
import io.questdb.griffin.engine.table.ListedSymbolKeyFunction;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.std.ByteList;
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

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The index read of a table scan over a SYMBOL column: the key set, resolved for each execution against the snapshot,
 * and the order it delivers. Keys are index keys, the symbol key plus one, with 0 for NULL. A frame is the unit of
 * work, or a frame of one key in key order, whose keys rank by their values. Where the order is that of the table and
 * the keys select a large share of the rows, a probe of the first frames decides to filter the frames by the key set
 * instead, which returns the same rows in the same order. A latest read delivers, for each frame from the newest, the
 * latest candidate of each key that no newer frame has found, which ends the read once every key is found. Its unit is a
 * frame and some of the keys where the consumer of the scan orders the rows by their ids, so that several drivers look
 * for the keys of one frame, and no driver looks for keys that all have a row. A frame that they would decode is one unit.
 */
public final class IndexScan implements QuietCloseable {
    // the rows of a key for which a driver searches a covering index again where its consumer reads a few rows: a part of a
    // block of the index
    private static final int BRIEF_ROWS_PER_KEY = PostingIndexUtils.BLOCK_CAPACITY / 4;
    // the same for a consumer that reads all rows: some blocks
    private static final int COVERED_ROWS_PER_KEY = 4 * PostingIndexUtils.BLOCK_CAPACITY;
    // the partitions whose rows of the keys decide whether to read them by the index
    // (partition, rowLo, rowHi, matches) counted in countRows(), reused in openFrame()
    private static final int COUNTED_ENTRY_LONGS = 4;
    private static final int ESTIMATE_PARTITION_COUNT = 8;
    public static final int KEYS_ALL = 0;
    private static final int KEYS_BOUND = 5;
    public static final int KEYS_EXCLUDED = 1;
    public static final int KEYS_PATTERN = 2;
    public static final int KEYS_SUBQUERY = 3;
    public static final int KEYS_VALUES = 4;
    // the keys of a unit of a latest read, a power of two
    static final int LATEST_UNIT_SHIFT = 10;
    static final int LATEST_REJECTED = 0;
    static final int LATEST_NEWER = 1;
    static final int LATEST_FIRST = 2;
    private static final int LATEST_UNIT_KEYS = 1 << LATEST_UNIT_SHIFT;
    // the partitions, and the rows in them, after which an open no longer counts the rows of the keys
    private static final int MAX_COUNTED_PARTITIONS = 64;
    private static final int MAX_COUNTED_ROWS = 64 * BatchRuntime.BATCH_ROW_COUNT;
    private static final int MAX_COUNT_PROBES_PER_RANGE = 4096;
    private static final int MAX_ESTIMATE_PROBES = 256;
    private static final int SAMPLE_ESTIMATE_KEYS = 64;
    private static final int BITMAP_KEY_PROBE_COST = 8;
    private static final int PARQUET_COVERING_KEY_PROBE_COST = 8;
    private static final int POSTING_KEY_PROBE_COST = 16;
    private static final int POSTING_WINDOW_SHIFT = 17;
    private static final int MULTI_KEY_SHARE_DIVISOR = 20;
    private static final int SINGLE_KEY_SHARE_DIVISOR = 4;
    // Adaptive covering literal (= / IN) selectivity threshold (denominator of row share)
    private static final int COVERING_LITERAL_SHARE_DIVISOR = 2;
    // Adaptive covering SYMBOL_PATTERN selectivity thresholds (denominator of row share)
    private static final int COVERING_PATTERN_SINGLE_KEY_SHARE_DIVISOR = 2;
    private static final int COVERING_PATTERN_SINGLE_KEY_WIDE_DIVISOR = 3;
    private static final int COVERING_PATTERN_PARQUET_MULTI_DIVISOR = 5;
    private static final int COVERING_PATTERN_NATIVE_MULTI_DIVISOR = 10;
    private static final int COVERING_PATTERN_NATIVE_MULTI_WIDE_DIVISOR = 20;
    private static final int HEAP_KEY_BITS_MAX_KEYS = 4096;
    private static final byte PARTITION_UNINIT = 0;
    private static final byte PARTITION_READY = 1;
    private static final byte PARTITION_DELTA_COVERED = 2;
    private static final byte PARTITION_KEY_FILTER_FALLBACK = 3;
    private final IntList complementKeys = new IntList(0);
    private LongList countedFrames = new LongList();
    private final @Nullable int[] coveringMapping;
    private final AtomicInteger foundCount = new AtomicInteger();
    // the serial of the newest frame that found the key of each position of a latest read, or Integer.MAX_VALUE
    private final DirectIntList foundSerials = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final ObjList<AbstractPostingIndexReader> frozenPostingReaders = new ObjList<>();
    private final ByteList partitionModes = new ByteList(0);
    private final AtomicInteger singleUnitMissing = new AtomicInteger();
    private @Nullable SourceRowCursor activeSourceCursor;
    private boolean hasActiveSourceRow;
    private int complementSymbolCount = -1;
    private int @Nullable [] deltaKeysScratch;
    private @Nullable long[] heapKeyBits;
    private int heapKeyBitWords;
    // reusable heap storage for posting-indexed latest reads with few keys, avoiding per-execution native malloc/free
    private @Nullable int[] heapKeys;
    private @Nullable int[] heapFoundSerials;
    private int heapKeyCount;
    private boolean isCountRowsDone;
    private boolean isDeltaCoveredActive;
    private boolean isListedKeyOrder;
    private boolean isUsingHeapLatest;
    private final boolean isCoveringForced;
    private final boolean isKeyOrder;
    private final boolean isLatest;
    private final boolean isNegated;
    private final boolean isPostingCountable;
    private final boolean isRankDescending;
    private final boolean isRowBackward;
    // a bit for each key, where the values of the query are more than the kernel compares symbols with
    private final DirectLongList keyBits = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final int keyColumnIndex;
    private final DirectIntList keys = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final int kind;
    private final @Nullable LimitBounds limit;
    // the keys of each unit of a latest read that have no row yet
    private final DirectIntList missingKeys = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final @Nullable Function pattern;
    private final @Nullable int[] requiredIncludes;
    // the bitmap indexes of the partitions, see BitmapSnapshot
    private final LongList snapshots = new LongList();
    private final @Nullable KeySubquery subquery;
    private final ObjList<Function> values;
    // the symbol key(s) of a read of KEYS_BOUND
    private int boundKey;
    private @Nullable int[] boundKeys;
    private int countedCursor;
    // the upper bound of a first-N LIMIT attached to the index scan, or -1
    private long firstNLimit = -1;
    // the rows of the keys in the claimed frame, or -1 unless the index tells, and the rows of the frame
    private long frameMatches;
    private long frameRows;
    private boolean hasNullKey;
    private boolean isIndexRead;
    private int keyRank;
    private int lastDeltaPartition = -1;
    private long lastDeltaTsHi = Long.MAX_VALUE;
    private long lastDeltaTsLo = Long.MIN_VALUE;
    private int lastEffectiveDivisor;
    private int lastMaxProbes;
    // the first key of the next unit of a latest read over the claimed frame
    private int latestKeyLo;
    private @Nullable PlanAnalysis metrics;
    private @Nullable SqlExecutionCircuitBreaker openCircuitBreaker;
    private @Nullable MemoryTracker openMemoryTracker;
    // the symbols of the listed keys, where a consumer asked for them, see #trackListedKeys
    private @Nullable IntList listedKeys;
    // the rows of the Parquet partitions that have rows of the keys, once these are counted
    private long parquetRows;
    // the rows of the keys at most, or -1 unless they were counted
    private long rowBound;
    private long sampledMatches;
    private long sampledProbeCost;
    private long sampledRows;
    private int tableKeyColumnIndex = -1;

    IndexScan(int keyColumnIndex, boolean isCoveringForced, @Nullable int[] coveringMapping, int kind, ObjList<Function> values, @Nullable Function pattern, boolean isNegated,
              @Nullable KeySubquery subquery, boolean isKeyOrder, boolean isRankDescending, boolean isRowBackward, boolean isLatest,
              @Nullable LimitBounds limit) {
        this(keyColumnIndex, isCoveringForced, false, coveringMapping, kind, values, pattern, isNegated, subquery, isKeyOrder,
                isRankDescending, isRowBackward, isLatest, limit);
    }

    /**
     * Owns {@code values}, {@code pattern} and {@code subquery}, the sources of the keys of {@code kind}: the key
     * values or the excluded ones, the pattern that matches them, of its negation when {@code isNegated}, and the
     * sub-query whose first column holds them. {@code isLatest}: a latest read, which reads backward. Owns
     * {@code limit} too, the bounds of the LIMIT that most likely ends the read early, see {@link BatchDelivery}, or null.
     */
    IndexScan(int keyColumnIndex, boolean isCoveringForced, boolean isPostingCountable, @Nullable int[] coveringMapping, int kind, ObjList<Function> values,
              @Nullable Function pattern, boolean isNegated, @Nullable KeySubquery subquery, boolean isKeyOrder, boolean isRankDescending,
              boolean isRowBackward, boolean isLatest, @Nullable LimitBounds limit) {
        assert !isLatest || !isKeyOrder && isRowBackward;
        this.keyColumnIndex = keyColumnIndex;
        this.coveringMapping = coveringMapping;
        this.requiredIncludes = coveringMapping == null ? null : CoveringIndexRecordCursorFactory.buildRequiredIncludeIndices(coveringMapping);
        this.isCoveringForced = isCoveringForced;
        this.isPostingCountable = isPostingCountable;
        this.kind = kind;
        this.values = values;
        this.pattern = pattern;
        this.isNegated = isNegated;
        this.subquery = subquery;
        this.isKeyOrder = isKeyOrder;
        this.isRankDescending = isRankDescending;
        this.isRowBackward = isRowBackward;
        this.isLatest = isLatest;
        this.limit = limit;
    }

    @Override
    public void close() {
        release();
        Misc.freeObjList(values);
        Misc.free(pattern);
        Misc.free(subquery);
        Misc.free(limit);
        Misc.free(keyBits);
        Misc.free(foundSerials);
        Misc.free(keys);
        Misc.free(missingKeys);
    }

    /**
     * The preceding rows of one partition key, already resolved against the applied-base snapshot.
     */
    public static IndexScan backwardKey(int columnIndex, int symbolKey) {
        final IndexScan index = new IndexScan(columnIndex, false, null, KEYS_BOUND, new ObjList<>(0), null,
                false, null, false, false, true, false, null);
        index.boundKey = symbolKey;
        return index;
    }

    /**
     * The rows of the given partition keys in forward table order, already resolved against the applied-base snapshot.
     */
    public static IndexScan forwardKeys(int columnIndex, IntList symbolKeys) {
        final IndexScan index = new IndexScan(columnIndex, false, null, KEYS_BOUND, new ObjList<>(0), null,
                false, null, false, false, false, false, null);
        final int count = symbolKeys.size();
        final int[] sorted = new int[count];
        for (int i = 0; i < count; i++) {
            final int symbolKey = symbolKeys.getQuick(i);
            if ((symbolKey < 0 && symbolKey != SymbolTable.VALUE_IS_NULL) || symbolKey == Integer.MAX_VALUE) {
                throw CairoException.nonCritical()
                        .put("invalid symbol key for indexed forward scan [columnIndex=")
                        .put(columnIndex)
                        .put(", symbolKey=")
                        .put(symbolKey)
                        .put(']');
            }
            sorted[i] = TableUtils.toIndexKey(symbolKey);
        }
        Arrays.sort(sorted);
        index.boundKeys = sorted;
        return index;
    }

    /**
     * Hands the unit of {@code frame}, which {@code target} has just claimed, to {@code target}: the keys to read and
     * the partition's published bitmap or frozen posting reader, or rows read here when a cursor needs a single owner.
     * Returns whether another unit reads the same rows, for other keys, which only a latest read may have and only when
     * {@code isDivisible}: its consumer orders the rows by their ids, and each unit reads its rows alone.
     */
    boolean claim(PageFrame frame, MorselSource target, @Nullable AbstractPostingIndexReader coveredReader, boolean isDivisible, int maxRows) {
        if (isLatest) {
            return claimLatest(frame, target, coveredReader, isDivisible, maxRows);
        }
        return claimRows(frame, target, coveredReader, maxRows);
    }

    /**
     * Whether this index scan can serve a negative {@code LIMIT -N} tail scan in reverse frame order.
     */
    boolean canOpenTail(boolean scanBackward) {
        return !isLatest && !isKeyOrder && isRowBackward == scanBackward;
    }

    /**
     * Whether the current open frame is served via a residual Delta covering {@link SourceRowCursor}.
     */
    boolean isDeltaCoveredFrame() {
        return isDeltaCoveredActive;
    }

    boolean isCountRowsDone() {
        return isCountRowsDone;
    }

    boolean isPostingCountable() {
        return isPostingCountable;
    }

    /**
     * Finds the position of {@code indexKey} in the active latest key list, or -1 if absent.
     */
    int findKeyPosition(int indexKey) {
        if (isUsingHeapLatest) {
            if (isListedKeyOrder) {
                for (int i = 0; i < heapKeyCount; i++) {
                    if (heapKeys[i] == indexKey) {
                        return i;
                    }
                }
                return -1;
            }
            return Arrays.binarySearch(heapKeys, 0, heapKeyCount, indexKey);
        }
        long lo = 0;
        long hi = keys.size() - 1;
        while (lo <= hi) {
            final long mid = (lo + hi) >>> 1;
            final int v = keys.get(mid);
            if (v < indexKey) {
                lo = mid + 1;
            } else if (v > indexKey) {
                hi = mid - 1;
            } else {
                return (int) mid;
            }
        }
        return -1;
    }

    /**
     * Exact O(genCount) metadata-only row count across all partitions and intervals of {@code cursor}, or {@code -1}
     * when any partition requires a full scan fallback (e.g., residual Delta or clipped legacy unranked EF).
     */
    long calculateSize(TablePageFrameCursor cursor, @Nullable SqlExecutionCircuitBreaker cb) {
        if (isLatest || !isPostingCountable) {
            return -1;
        }
        if (isEmpty()) {
            return 0;
        }
        final TableReader reader = cursor.getTableReader();
        if (reader == null) {
            return -1;
        }
        final int tableKeyCol = tableKeyColumnIndex >= 0
                ? tableKeyColumnIndex
                : cursor.getColumnMapping().getColumnIndex(keyColumnIndex);
        if (tableKeyCol < 0) {
            return -1;
        }
        final int symbolCount = reader.getSymbolMapReader(tableKeyCol).getSymbolCount();
        final PartitionFrameCursor pfc = cursor.getWholePartitionCursorAtBoundary();
        if (pfc instanceof AbstractFullPartitionFrameCursor) {
            long total = 0;
            for (int pIdx = 0, partCount = reader.getPartitionCount(); pIdx < partCount; pIdx++) {
                if (cb != null) {
                    cb.statefulThrowExceptionIfTripped();
                }
                final boolean isDelta = reader.getTxFile().getPartitionHasDelta(pIdx);
                final long partRows = isDelta
                        ? reader.getExactDeltaPartitionRowCount(pIdx)
                        : reader.getPartitionRowCountFromMetadata(pIdx);
                if (partRows < 0) {
                    return -1;
                }
                if (partRows == 0) {
                    continue;
                }
                final long count = countPartitionRange(reader, pIdx, tableKeyCol, 0, partRows, symbolCount);
                if (count < 0) {
                    return -1;
                }
                total += count;
            }
            return total;
        }
        if (pfc instanceof AbstractIntervalPartitionFrameCursor) {
            long total = 0;
            try {
                PartitionFrame pf;
                while ((pf = pfc.next()) != null) {
                    if (cb != null) {
                        cb.statefulThrowExceptionIfTripped();
                    }
                    final long lo = pf.getRowLo();
                    final long hi = pf.getRowHi();
                    if (hi <= lo) {
                        continue;
                    }
                    final long count = countPartitionRange(reader, pf.getPartitionIndex(), tableKeyCol, lo, hi, symbolCount);
                    if (count < 0) {
                        return -1;
                    }
                    total += count;
                }
                return total;
            } finally {
                pfc.toTop();
                cursor.toTop();
            }
        }
        // Fallback for non-standard TablePageFrameCursor implementations
        long total = 0;
        try {
            PageFrame frame = cursor.next();
            while (frame != null) {
                if (cb != null) {
                    cb.statefulThrowExceptionIfTripped();
                }
                if (frame.getPartitionFrameState() != 0 || !frame.isExactRowCount() || frame.isSkipSkeleton()) {
                    return -1;
                }
                final int pIdx = frame.getPartitionIndex();
                final IndexReader r = frame.getIndexReader(keyColumnIndex, IndexReader.DIR_FORWARD);
                if (!(r instanceof IndexFwdNullReader) && !(r instanceof IndexBwdNullReader)
                        && !(r instanceof AbstractBitmapIndexReader) && r.isCoveringFrameMaterializationRequired()) {
                    return -1;
                }
                long rowLo = frame.getIndexRowLo();
                long rowHi = frame.getIndexRowHi();
                while ((frame = cursor.next()) != null
                        && frame.getPartitionIndex() == pIdx
                        && frame.getPartitionFrameState() == 0
                        && frame.isExactRowCount()
                        && !frame.isSkipSkeleton()
                        && (frame.getIndexRowLo() == rowHi || frame.getIndexRowHi() == rowLo)) {
                    rowLo = Math.min(rowLo, frame.getIndexRowLo());
                    rowHi = Math.max(rowHi, frame.getIndexRowHi());
                }
                final long count = countIndexRange(r, rowLo, rowHi, symbolCount);
                if (count < 0) {
                    return -1;
                }
                total += count;
            }
            return total;
        } finally {
            cursor.toTop();
        }
    }

    /**
     * The frozen reader whose covering sidecar holds the values of the rows of {@code frame}, which {@link #openFrame}
     * opened, or null when the frame's columns hold them.
     */
    @Nullable AbstractPostingIndexReader coveringReader(PageFrame frame) {
        if (requiredIncludes == null) {
            return null;
        }
        final AbstractPostingIndexReader posting = frozenPostingReaders.getQuiet(frame.getPartitionIndex());
        return posting != null && (!hasNullKey || posting.getColumnTop() <= frame.getIndexRowLo())
                && posting.hasPreparedCoveringColumns(requiredIncludes) ? posting : null;
    }

    /**
     * About how many of the {@code rowCount} rows of the scan have one of the keys.
     */
    long estimateRows(long rowCount) {
        return rowBound >= 0 ? rowBound
                : isIndexRead && sampledMatches >= 0 && sampledRows > 0 ? (long) ((double) sampledMatches / sampledRows * rowCount) : rowCount;
    }

    /**
     * Atomically lowers {@code foundSerials[position]} to {@code serial} when {@code serial} is strictly
     * newer (smaller) than the current value. Returns {@link #LATEST_REJECTED} if an equal or newer
     * serial already won, {@link #LATEST_NEWER} if an older serial was superseded (caller must still emit
     * the newer row without re-incrementing {@code foundCount}), or {@link #LATEST_FIRST} on the first win
     * (caller must emit the row and report it via {@link #addFound}).
     */
    int claimFound(int position, int serial) {
        if (isUsingHeapLatest) {
            final int[] serials = heapFoundSerials;
            while (true) {
                final int current = Unsafe.arrayGetVolatile(serials, position);
                if (current <= serial) {
                    return LATEST_REJECTED;
                }
                if (Unsafe.cas(serials, position, current, serial)) {
                    return current == Integer.MAX_VALUE ? LATEST_FIRST : LATEST_NEWER;
                }
            }
        }
        final long address = foundSerials.getAddress() + ((long) position << 2);
        while (true) {
            final int current = Unsafe.getIntVolatile(null, address);
            if (current <= serial) {
                return LATEST_REJECTED;
            }
            if (Unsafe.cas(null, address, current, serial)) {
                return current == Integer.MAX_VALUE ? LATEST_FIRST : LATEST_NEWER;
            }
        }
    }

    /**
     * Records that the frame of {@code serial} found the key at {@code position} of a latest read, returning whether
     * this key had not been found by any frame yet. Callers must report the count of {@code true} returns via
     * {@link #addFound}.
     */
    boolean markFound(int position, int serial) {
        return claimFound(position, serial) == LATEST_FIRST;
    }

    /**
     * Records that the frame of {@code serial} found the key at {@code position} of a latest read, which frames older
     * than it then no longer read.
     */
    void found(int position, int serial) {
        if (markFound(position, serial)) {
            addFound(position, 1);
        }
    }

    @Nullable String frameScanReason() {
        if (isIndexRead) {
            return null;
        }
        if (sampledRows == 0) {
            final int probeLimit = lastMaxProbes > 0 ? lastMaxProbes : MAX_ESTIMATE_PROBES;
            return keys.size() + " keys exceed the index estimate limit of " + probeLimit;
        }
        if (sampledMatches < 0) {
            return "index count unavailable within the sample budget";
        }
        final int divisor = lastEffectiveDivisor > 0
                ? lastEffectiveDivisor
                : (keys.size() == 1 ? SINGLE_KEY_SHARE_DIVISOR : MULTI_KEY_SHARE_DIVISOR);
        if (sampledProbeCost > 0 && sampledMatches <= sampledRows / divisor) {
            return "at least " + sampledMatches + " of " + sampledRows + " sampled rows, threshold 1/" + divisor
                    + " (" + keys.size() + " key probes)";
        }
        return "at least " + sampledMatches + " of " + sampledRows + " sampled rows, threshold 1/" + divisor;
    }

    /**
     * The rows of the keys that a morsel takes from a covering index, at most {@code maxRows}. The batches of one key read
     * its rows as they come. Those of several keys are in order once a driver has all of them, so a morsel has a batch of
     * them, {@code batchRows}, or some rows for each key, as the read of a key begins with a search.
     */
    int coveredRowLimit(int maxRows, int batchRows) {
        final long keyCount = keyHi() - keyLo();
        if (keyCount == 1) {
            return maxRows;
        }
        final int keyRows = batchRows < BatchRuntime.BATCH_ROW_COUNT ? BRIEF_ROWS_PER_KEY : COVERED_ROWS_PER_KEY;
        return (int) Math.min(maxRows, Math.max(batchRows, keyCount * keyRows));
    }

    @Nullable int[] getCoveringMapping() {
        return coveringMapping;
    }

    /**
     * The upper row bound of a first-N LIMIT attached to this index scan, or -1 when unlimited or not a first-N LIMIT.
     */
    long getFirstNLimit() {
        return firstNLimit;
    }

    /**
     * The rows of the keys at most, or -1 when the open did not count all of them.
     */
    long getRowBound() {
        return rowBound;
    }

    /**
     * The rows that a read of the keys has work for at most, or -1 as for {@link #getRowBound}: a Parquet partition decodes
     * whole pages for the rows of the keys, wherever these are.
     */
    long getWorkBound() {
        return rowBound < 0 ? -1 : rowBound + parquetRows;
    }

    /**
     * Whether a latest read has found every key, so that no older frame can add one.
     */
    boolean isComplete() {
        return isLatest && foundCount.get() == getKeyCount();
    }

    boolean isListedLatestOrder() {
        return isLatest && (isListedKeyOrder || getKeyCount() == 1);
    }

    boolean isEmpty() {
        return getKeyCount() == 0;
    }

    long getKeyCount() {
        return isUsingHeapLatest ? heapKeyCount : keys.size();
    }

    DirectIntList getKeys() {
        return keys;
    }

    IndexReader indexReaderForFrame(PageFrame frame) {
        return indexReader(frame);
    }

    /**
     * Whether a frame newer than the one of {@code serial} found the key at {@code position} of a latest read.
     */
    boolean isFoundBefore(int position, int serial) {
        if (isUsingHeapLatest) {
            return Unsafe.arrayGetVolatile(heapFoundSerials, position) < serial;
        }
        return Unsafe.getIntVolatile(null, foundSerials.getAddress() + ((long) position << 2)) < serial;
    }

    boolean isIndexRead() {
        return isIndexRead;
    }

    /**
     * Whether the read delivers the rows of each key after all rows of the one before, rather than in table order.
     */
    boolean isKeyOrder() {
        return isKeyOrder;
    }

    boolean isLatest() {
        return isLatest;
    }

    /**
     * Whether a unit delivers its rows from the last to the first.
     */
    boolean isRowBackward() {
        return isRowBackward;
    }

    /**
     * Moves a read in key order to its next key; false when it has read every key, or reads in table order.
     */
    boolean nextKey() {
        if (isKeyOrder && ++keyRank < keys.size()) {
            closeActiveSourceCursor();
            lastDeltaPartition = -1;
            lastDeltaTsLo = Long.MIN_VALUE;
            lastDeltaTsHi = Long.MAX_VALUE;
            isDeltaCoveredActive = false;
            return true;
        }
        return false;
    }

    /**
     * Resolves the key set against the snapshot of {@code cursor} and decides how to read it.
     */
    void open(TablePageFrameCursor cursor, SqlExecutionContext executionContext) throws SqlException {
        openKeys(cursor, executionContext);
        if (isLatest) {
            initLatestState(executionContext);
            return;
        }
        finishCountRows(cursor, executionContext);
    }

    /**
     * Resolves the key set without sampling partition rows, allowing metadata-only {@link #calculateSize} to execute
     * without opening base column files or double-counting partitions.
     */
    void openKeysOnly(TablePageFrameCursor cursor, SqlExecutionContext executionContext) throws SqlException {
        assert !isLatest;
        openKeys(cursor, executionContext);
        isCountRowsDone = false;
        isIndexRead = true;
    }

    /**
     * Runs deferred row-count sampling if {@link #openKeysOnly} was used and the query falls back to scanning frames.
     */
    void finishCountRows(TablePageFrameCursor cursor, SqlExecutionContext executionContext) throws SqlException {
        if (isCountRowsDone || isLatest) {
            return;
        }
        isCountRowsDone = true;
        countRows(cursor, executionContext, isIndexForced());
    }

    private boolean isIndexForced() {
        return isKeyOrder
                || kind == KEYS_SUBQUERY
                || (coveringMapping != null && isCoveringForced);
    }

    private void openKeys(TablePageFrameCursor cursor, SqlExecutionContext executionContext) throws SqlException {
        begin(executionContext);
        final StaticSymbolTable symbols = cursor.getSymbolTable(keyColumnIndex);
        if (listedKeys != null) {
            listedKeys.clear();
        }
        final int tableCol = cursor.getColumnMapping().getColumnIndex(keyColumnIndex);
        this.tableKeyColumnIndex = tableCol;
        final byte indexType = cursor.getTableReader().getMetadata().getIndexType(tableCol);
        final boolean isPosting = IndexType.isPosting(indexType);
        isUsingHeapLatest = isLatest && isPosting && !isKeyOrder && symbols.getSymbolCount() + 1 <= HEAP_KEY_BITS_MAX_KEYS;
        heapKeyCount = 0;
        if (kind == KEYS_VALUES && !isKeyOrder && values.size() <= NativeKeyRows.MAX_COMPARED_KEYS) {
            if (isUsingHeapLatest) {
                ensureHeapKeysCapacity(values.size());
                for (int i = 0, n = values.size(); i < n; i++) {
                    final int symbolKey = symbolKey(values.getQuick(i), symbols, cursor, executionContext);
                    if (symbolKey != SymbolTable.VALUE_NOT_FOUND) {
                        if (insertHeapKey(TableUtils.toIndexKey(symbolKey)) && listedKeys != null) {
                            listedKeys.add(symbolKey);
                        }
                    }
                }
                hasNullKey = heapKeyCount > 0 && heapKeys[0] == 0;
            } else {
                keys.ensureCapacity(values.size());
                for (int i = 0, n = values.size(); i < n; i++) {
                    final int symbolKey = symbolKey(values.getQuick(i), symbols, cursor, executionContext);
                    if (symbolKey != SymbolTable.VALUE_NOT_FOUND) {
                        if (insertKey(TableUtils.toIndexKey(symbolKey)) && listedKeys != null) {
                            listedKeys.add(symbolKey);
                        }
                    }
                }
                hasNullKey = keys.size() > 0 && keys.get(0) == 0;
            }
        } else {
            collectKeys(cursor, symbols, executionContext);
        }
        // throws where a query that forces the index asks for a NULL that it cannot serve
        if ((isCoveringForced || listedKeys != null) && hasNullKey && CoveringIndexRecordCursorFactory.requiresNullKeyBackup(
                cursor.getTableReader(), tableCol,
                cursor.hasIntervalFilter() ? cursor.getIntervals() : null, isCoveringForced)) {
            assert listedKeys != null;
            listedKeys.clear();
        }
        if (isUsingHeapLatest && listedKeys != null && listedKeys.size() > 0) {
            final int n = listedKeys.size();
            ensureHeapKeysCapacity(n);
            for (int i = 0; i < n; i++) {
                heapKeys[i] = TableUtils.toIndexKey(listedKeys.getQuick(i));
            }
            heapKeyCount = n;
            isListedKeyOrder = true;
        } else {
            isListedKeyOrder = false;
        }
    }

    private void initLatestState(SqlExecutionContext executionContext) {
        final long count = getKeyCount();
        if (isUsingHeapLatest) {
            if (heapFoundSerials == null || heapFoundSerials.length < heapKeyCount) {
                heapFoundSerials = new int[Math.max(16, heapKeyCount)];
            }
            java.util.Arrays.fill(heapFoundSerials, 0, heapKeyCount, Integer.MAX_VALUE);
        } else {
            foundSerials.setMemoryTracker(executionContext.getMemoryTracker());
            foundSerials.reopen();
            foundSerials.clear();
            foundSerials.ensureCapacity(count);
            for (long i = 0; i < count; i++) {
                foundSerials.add(Integer.MAX_VALUE);
            }
        }
        foundCount.set(0);
        if (count <= LATEST_UNIT_KEYS) {
            singleUnitMissing.set((int) count);
        } else {
            missingKeys.setMemoryTracker(executionContext.getMemoryTracker());
            missingKeys.reopen();
            missingKeys.clear();
            missingKeys.ensureCapacity(Numbers.ceilDiv(count, LATEST_UNIT_KEYS));
            for (long lo = 0; lo < count; lo += LATEST_UNIT_KEYS) {
                missingKeys.add((int) Math.min(LATEST_UNIT_KEYS, count - lo));
            }
        }
        latestKeyLo = 0;
        isIndexRead = true;
        isCountRowsDone = true;
    }

    /**
     * Opens a read of frames that something else opened, whose key(s) {@link #backwardKey} or
     * {@link #forwardKeys} bound.
     */
    void openBound(SqlExecutionContext executionContext) {
        assert kind == KEYS_BOUND;
        begin(executionContext);
        if (boundKeys != null) {
            final int n = boundKeys.length;
            if (n > 0) {
                keys.ensureCapacity(n);
                int prev = -1;
                for (int i = 0; i < n; i++) {
                    final int key = boundKeys[i];
                    if (key < 0) {
                        throw CairoException.nonCritical()
                                .put("invalid index key for bound index scan [columnIndex=")
                                .put(keyColumnIndex)
                                .put(", indexKey=")
                                .put(key)
                                .put(']');
                    }
                    if (key != prev) {
                        keys.add(key);
                        prev = key;
                    }
                }
                hasNullKey = keys.size() > 0 && keys.get(0) == 0;
            } else {
                hasNullKey = false;
            }
        } else {
            if ((boundKey < 0 && boundKey != SymbolTable.VALUE_IS_NULL) || boundKey == Integer.MAX_VALUE) {
                throw CairoException.nonCritical()
                        .put("invalid symbol key for bound index scan [columnIndex=")
                        .put(keyColumnIndex)
                        .put(", symbolKey=")
                        .put(boundKey)
                        .put(']');
            }
            final int key = TableUtils.toIndexKey(boundKey);
            keys.add(key);
            hasNullKey = key == 0;
        }
        isIndexRead = true;
        isCountRowsDone = true;
    }

    /**
     * Makes the index of the partition of {@code frame} ready for the drivers that claim rows of the frame. Returns whether
     * the frame may have a row of the keys. {@code partitionRows}: the rows of the partition, or fewer when nothing tells.
     */
    boolean openFrame(PageFrame frame, long partitionRows) {
        frameRows = frame.getPartitionHi() - frame.getPartitionLo();
        frameMatches = -1;
        isDeltaCoveredActive = false;
        if (!isIndexRead) {
            return true;
        }
        if (isEmpty()) {
            frameMatches = 0;
            return false;
        }
        final int partition = frame.getPartitionIndex();
        if (isLatest) {
            if (!openPartition(frame)) {
                return openNonParallelFrame(frame, partition);
            }
            return true;
        }
        final int openKeyLo = keyLo();
        final int openKeyHi = keyHi();
        final int openKeyCount = openKeyHi - openKeyLo;
        final boolean isSampled = openKeyCount > MAX_ESTIMATE_PROBES;
        final long frameLo = frame.getIndexRowLo();
        final long frameHi = frame.getIndexRowHi();
        final int cached = findCountedFrame(partition, frameLo, frameHi);
        if (cached >= 0) {
            final long cachedMatches = countedFrames.getQuick(cached + 3);
            if (cachedMatches == 0 && !isSampled) {
                frameMatches = 0;
                return false;
            }
            if (!isKeyOrder || keys.size() == 1) {
                if (!openPartition(frame)) {
                    return openNonParallelFrame(frame, partition);
                }
                final long cachedLo = countedFrames.getQuick(cached + 1);
                final long cachedHi = countedFrames.getQuick(cached + 2);
                if (cachedLo == frameLo && cachedHi == frameHi) {
                    frameMatches = isSampled ? Math.max(1L, cachedMatches) : cachedMatches;
                    return true;
                }
                if (frozenPostingReaders.getQuiet(partition) == null) {
                    final long span = cachedHi - cachedLo;
                    final long scaled = span > 0
                            ? Math.min(frameRows, Math.max(1L, (long) Math.ceil((double) cachedMatches * frameRows / span)))
                            : 0;
                    frameMatches = isSampled ? Math.max(1L, scaled) : scaled;
                    return frameMatches > 0;
                }
            } else if (!openPartition(frame)) {
                return openNonParallelFrame(frame, partition);
            }
        } else if (!openPartition(frame)) {
            return openNonParallelFrame(frame, partition);
        }
        final int slot = partition * BitmapSnapshot.SIZE;
        final AbstractPostingIndexReader posting = frozenPostingReaders.getQuiet(partition);
        if (isSampled) {
            final int sampleCount = SAMPLE_ESTIMATE_KEYS;
            long sampleMatches = 0;
            if (posting != null) {
                for (int s = 0; s < sampleCount; s++) {
                    if (metrics != null) {
                        metrics.addMetric(PlanAnalysis.Metric.INDEX_MATCH_COUNTS, 1);
                    }
                    final int keyIdx = openKeyLo + (int) ((long) s * openKeyCount / sampleCount);
                    final long matches = countMatches(posting, keys.get(keyIdx), frameLo, frameHi - 1);
                    if (matches < 0) {
                        frameMatches = -1;
                        return true;
                    }
                    sampleMatches += matches;
                }
                final long est = (long) Math.ceil((double) sampleMatches * openKeyCount / sampleCount);
                frameMatches = Math.min(frameRows, Math.max(1L, est));
            } else {
                if (metrics != null) {
                    metrics.addMetric(PlanAnalysis.Metric.INDEX_MATCH_COUNTS, sampleCount);
                }
                for (int s = 0; s < sampleCount; s++) {
                    final int keyIdx = openKeyLo + (int) ((long) s * openKeyCount / sampleCount);
                    sampleMatches += BitmapSnapshot.countRows(snapshots, slot, keys, keyIdx, keyIdx + 1);
                }
                final long estPartitionMatches = Math.min(partitionRows, (long) Math.ceil((double) sampleMatches * openKeyCount / sampleCount));
                final long denom = Math.max(frameRows, partitionRows);
                final long scaled = estPartitionMatches > 0
                        ? Math.min(frameRows, Math.max(1L, (long) Math.ceil((double) estPartitionMatches * frameRows / denom)))
                        : 1L;
                frameMatches = Math.min(frameRows, Math.max(1L, scaled));
            }
            return true;
        }
        if (posting != null) {
            frameMatches = 0;
            for (int i = openKeyLo; i < openKeyHi; i++) {
                if (metrics != null) {
                    metrics.addMetric(PlanAnalysis.Metric.INDEX_MATCH_COUNTS, 1);
                }
                final long matches = countMatches(posting, keys.get(i), frameLo, frameHi - 1);
                if (matches < 0) {
                    frameMatches = -1;
                    return true;
                }
                frameMatches += matches;
            }
        } else {
            // the index counts the rows of the partition alone
            if (metrics != null) {
                metrics.addMetric(PlanAnalysis.Metric.INDEX_MATCH_COUNTS, openKeyCount);
            }
            final long matches = Math.min(partitionRows, BitmapSnapshot.countRows(snapshots, slot, keys, openKeyLo, openKeyHi));
            final long denom = Math.max(frameRows, partitionRows);
            frameMatches = matches > 0
                    ? Math.min(frameRows, Math.max(1L, (long) Math.ceil((double) matches * frameRows / denom)))
                    : 0;
        }
        return frameMatches > 0;
    }

    /**
     * Adds to {@code rows} the newest row of each of the keys at positions {@code [keyLo, keyHi)} of a latest read that no
     * frame newer than {@code serial} has a row of, by the bitmap index {@code index} of its partition: a row below row
     * {@code rowHi} of the frame.
     */
    void readLatest(BitmapSnapshot index, int keyLo, int keyHi, int serial, int rowHi, DirectIntList rows) {
        for (int lo = keyLo; lo < keyHi; lo += LATEST_UNIT_KEYS) {
            final long offset = (long) lo << 2;
            final int count = Math.min(LATEST_UNIT_KEYS, keyHi - lo);
            addFound(lo, index.readLatest(keys.getAddress() + offset, foundSerials.getAddress() + offset, count, serial, rowHi, rows));
        }
    }

    void release() {
        closeActiveSourceCursor();
        for (int i = 0, n = frozenPostingReaders.size(); i < n; i++) {
            final AbstractPostingIndexReader reader = frozenPostingReaders.getQuick(i);
            if (reader != null) {
                reader.setFrozen(false);
            }
        }
        frozenPostingReaders.clear();
        partitionModes.clear();
        isDeltaCoveredActive = false;
        lastDeltaPartition = -1;
        lastDeltaTsLo = Long.MIN_VALUE;
        lastDeltaTsHi = Long.MAX_VALUE;
        isUsingHeapLatest = false;
        isListedKeyOrder = false;
        isCountRowsDone = false;
        metrics = null;
        openCircuitBreaker = null;
        openMemoryTracker = null;
        tableKeyColumnIndex = -1;
        complementKeys.clear();
        complementSymbolCount = -1;
        heapKeyCount = 0;
        Misc.free(keyBits);
        Misc.free(foundSerials);
        Misc.free(keys);
        Misc.free(missingKeys);
        if (countedFrames.size() > MAX_COUNTED_PARTITIONS * COUNTED_ENTRY_LONGS) {
            countedFrames = new LongList();
        } else {
            countedFrames.clear();
        }
        countedCursor = 0;
        snapshots.clear();
        isIndexRead = false;
        parquetRows = 0;
        rowBound = -1;
        sampledMatches = 0;
        sampledProbeCost = 0;
        sampledRows = 0;
        lastEffectiveDivisor = 0;
        lastMaxProbes = 0;
    }

    /**
     * Releases any per-partition reader/snapshot caches before switching to a reverse {@code tailCursor}.
     */
    void resetPartitionState() {
        closeActiveSourceCursor();
        for (int i = 0, n = frozenPostingReaders.size(); i < n; i++) {
            final AbstractPostingIndexReader reader = frozenPostingReaders.getQuick(i);
            if (reader != null) {
                reader.setFrozen(false);
            }
        }
        frozenPostingReaders.clear();
        snapshots.clear();
        partitionModes.clear();
        lastDeltaPartition = -1;
        lastDeltaTsLo = Long.MIN_VALUE;
        lastDeltaTsHi = Long.MAX_VALUE;
        isDeltaCoveredActive = false;
        countedCursor = Math.max(0, countedFrames.size() - COUNTED_ENTRY_LONGS);
    }

    void recount(TablePageFrameCursor cursor, SqlExecutionContext executionContext) throws SqlException {
        assert !isLatest;
        closeActiveSourceCursor();
        for (int i = 0, n = frozenPostingReaders.size(); i < n; i++) {
            final AbstractPostingIndexReader reader = frozenPostingReaders.getQuick(i);
            if (reader != null) {
                reader.setFrozen(false);
            }
        }
        frozenPostingReaders.clear();
        lastDeltaPartition = -1;
        lastDeltaTsLo = Long.MIN_VALUE;
        lastDeltaTsHi = Long.MAX_VALUE;
        isDeltaCoveredActive = false;
        if (countedFrames.size() > MAX_COUNTED_PARTITIONS * COUNTED_ENTRY_LONGS) {
            countedFrames = new LongList();
        } else {
            countedFrames.clear();
        }
        countedCursor = 0;
        snapshots.clear();
        partitionModes.clear();
        parquetRows = 0;
        rowBound = -1;
        sampledMatches = 0;
        sampledProbeCost = 0;
        sampledRows = 0;
        lastEffectiveDivisor = 0;
        lastMaxProbes = 0;
        isCountRowsDone = true;
        countRows(cursor, executionContext, isIndexForced());
    }

    void rewind() {
        assert !isLatest;
        closeActiveSourceCursor();
        lastDeltaPartition = -1;
        lastDeltaTsLo = Long.MIN_VALUE;
        lastDeltaTsHi = Long.MAX_VALUE;
        isDeltaCoveredActive = false;
        keyRank = 0;
        countedCursor = 0;
    }

    /**
     * The rows of the claimed frame that hold about {@code rowCount} rows of the keys, as far as the index tells.
     */
    long rowLimit(int rowCount) {
        return frameMatches > 0 ? Math.max(rowCount, rowCount * frameRows / frameMatches) : rowCount;
    }

    /**
     * The list that every open fills with the symbols of the keys that a covered latest read asks for, in the order of the
     * query, or leaves empty where legacy reads a NULL from the rows, in the order of the table.
     */
    IntList trackListedKeys() {
        assert isLatest && kind == KEYS_VALUES && listedKeys == null;
        listedKeys = new IntList();
        return listedKeys;
    }

    /**
     * Sizes {@code bits} to {@code bitCount} bits, all clear, and returns their address.
     */
    private static long clearBits(DirectLongList bits, long bitCount) {
        final long words = (bitCount + 63) >>> 6;
        bits.clear();
        bits.ensureCapacity(words);
        bits.setPos(words);
        bits.zero();
        return bits.getAddress();
    }

    /**
     * The rows of {@code key} in index rows {@code [lo, hi]}, or a negative number when the index does not tell.
     */
    private static long countMatches(AbstractPostingIndexReader posting, int key, long lo, long hi) {
        final long max = posting.getEntryMaxValue();
        return posting.estimateMatchesClamped(key, lo, hi, max < 0 ? hi : Math.min(hi, max));
    }

    private static boolean hasBit(long address, long bit) {
        return (Unsafe.getLong(address + ((bit >>> 6) << 3)) & (1L << bit)) != 0;
    }

    private static void setBit(long address, long bit) {
        final long wordAddress = address + ((bit >>> 6) << 3);
        Unsafe.putLong(wordAddress, Unsafe.getLong(wordAddress) | (1L << bit));
    }

    private static int symbolKey(Function value, StaticSymbolTable symbols, TablePageFrameCursor cursor, SqlExecutionContext executionContext) throws SqlException {
        value.init(cursor, executionContext);
        return ListedSymbolKeyFunction.keyOf(symbols, value, SymbolTable.VALUE_NOT_FOUND);
    }

    /**
     * Counts {@code count} keys of the unit of the key at {@code position} that had no row before.
     */
    void addFound(int position, int count) {
        if (count > 0) {
            foundCount.addAndGet(count);
            if (getKeyCount() <= LATEST_UNIT_KEYS) {
                singleUnitMissing.addAndGet(-count);
            } else {
                Unsafe.getAndAddInt(null, missingKeys.getAddress() + ((long) (position / LATEST_UNIT_KEYS) << 2), -count);
            }
        }
    }

    private void begin(SqlExecutionContext executionContext) {
        closeActiveSourceCursor();
        if (countedFrames.size() > MAX_COUNTED_PARTITIONS * COUNTED_ENTRY_LONGS) {
            countedFrames = new LongList();
        } else {
            countedFrames.clear();
        }
        countedCursor = 0;
        snapshots.clear();
        partitionModes.clear();
        complementKeys.clear();
        complementSymbolCount = -1;
        lastDeltaPartition = -1;
        lastDeltaTsLo = Long.MIN_VALUE;
        lastDeltaTsHi = Long.MAX_VALUE;
        isDeltaCoveredActive = false;
        isCountRowsDone = false;
        openCircuitBreaker = executionContext.getCircuitBreaker();
        openMemoryTracker = executionContext.getMemoryTracker();
        keys.setMemoryTracker(openMemoryTracker);
        keys.clear();
        hasNullKey = false;
        metrics = PlanAnalysis.metricsOf(executionContext);
        keyRank = 0;
        parquetRows = 0;
        firstNLimit = -1;
        rowBound = -1;
        sampledMatches = 0;
        sampledProbeCost = 0;
        sampledRows = 0;
        lastEffectiveDivisor = 0;
        lastMaxProbes = 0;
    }

    private void closeActiveSourceCursor() {
        hasActiveSourceRow = false;
        activeSourceCursor = Misc.free(activeSourceCursor);
    }

    private boolean claimLatest(PageFrame frame, MorselSource target, @Nullable AbstractPostingIndexReader coveredReader, boolean isDivisible, int maxRows) {
        if (isDeltaCoveredActive && activeSourceCursor != null) {
            final int drainLimit = Math.max(1, Math.min(maxRows, target.getBatchRows()));
            final boolean hasMore = target.ofDeltaCoveredLatest(activeSourceCursor, drainLimit, hasActiveSourceRow, openCircuitBreaker, this);
            hasActiveSourceRow = hasMore;
            if (!hasMore) {
                closeActiveSourceCursor();
            }
            return hasMore;
        }
        final int partition = frame.getPartitionIndex();
        final int slot = partition * BitmapSnapshot.SIZE;
        final long indexRowLo = frame.getIndexRowLo();
        final AbstractPostingIndexReader posting = frozenPostingReaders.getQuiet(partition);
        assert coveredReader == null || coveredReader == posting;
        if (posting == null && !BitmapSnapshot.isPublished(snapshots, slot)) {
            if (isUsingHeapLatest) {
                target.readLatest(indexReader(frame), heapKeys, heapKeyCount, indexRowLo, this);
            } else {
                target.readLatest(indexReader(frame), keys, indexRowLo, this);
            }
            return false;
        }
        final int keyLo = isDivisible ? nextLatestUnit(latestKeyLo) : 0;
        final int keyCount = (int) getKeyCount();
        final int keyHi = isDivisible ? Math.min(keyLo + LATEST_UNIT_KEYS, keyCount) : keyCount;
        if (posting != null) {
            if (isUsingHeapLatest) {
                target.ofPosting(posting, heapKeys, keyLo, keyHi, indexRowLo, coveredReader != null ? requiredIncludes : null, this);
            } else {
                target.ofPosting(posting, keys, keyLo, keyHi, indexRowLo, coveredReader != null ? requiredIncludes : null, this);
            }
        } else {
            assert !isUsingHeapLatest;
            target.ofLatestBitmap(snapshots, slot, keys, keyLo, keyHi, indexRowLo, this);
        }
        final int nextLo = nextLatestUnit(keyHi);
        latestKeyLo = nextLo < keyCount ? nextLo : 0;
        return latestKeyLo > 0;
    }

    private boolean claimRows(PageFrame frame, MorselSource target, @Nullable AbstractPostingIndexReader coveredReader, int maxRows) {
        if (!isIndexRead) {
            target.ofKeyFilter(keyColumnIndex, keys, keyBits);
            return false;
        }
        if (isDeltaCoveredActive && activeSourceCursor != null) {
            final int drainLimit = Math.max(1, Math.min(maxRows, target.getBatchRows()));
            final boolean hasMore = target.ofDeltaCovered(activeSourceCursor, drainLimit, hasActiveSourceRow, openCircuitBreaker);
            hasActiveSourceRow = hasMore;
            if (!hasMore) {
                closeActiveSourceCursor();
            }
            return hasMore;
        }
        final int partition = frame.getPartitionIndex();
        if (partition < partitionModes.size() && partitionModes.getQuick(partition) == PARTITION_KEY_FILTER_FALLBACK) {
            if (isKeyOrder) {
                target.ofKeyFilter(keyColumnIndex, keys, keyRank, keyRank + 1, keyBits);
            } else {
                ensureKeyBitsForFallback();
                target.ofKeyFilter(keyColumnIndex, keys, keyBits);
            }
            return false;
        }
        final int slot = partition * BitmapSnapshot.SIZE;
        final AbstractPostingIndexReader posting = frozenPostingReaders.getQuiet(partition);
        assert coveredReader == null || coveredReader == posting;
        if (posting != null) {
            target.ofPosting(posting, keys, keyLo(), keyHi(), frame.getIndexRowLo(), coveredReader != null ? requiredIncludes : null, null);
        } else if (BitmapSnapshot.isPublished(snapshots, slot)) {
            target.ofBitmap(snapshots, slot, keys, keyLo(), keyHi(), frame.getIndexRowLo());
        } else {
            target.readRows(indexReader(frame), keys, keyLo(), keyHi(), frame.getIndexRowLo());
        }
        return false;
    }

    private void ensureKeyBitsForFallback() {
        final long keyCount = keys.size();
        if (keyCount <= NativeKeyRows.MAX_COMPARED_KEYS || keyBits.size() > 0) {
            return;
        }
        int maxKey = 0;
        for (long i = 0; i < keyCount; i++) {
            final int k = keys.get(i);
            if (k > maxKey) {
                maxKey = k;
            }
        }
        keyBits.setMemoryTracker(openMemoryTracker);
        clearBits(keyBits, maxKey + 1L);
        for (long i = 0; i < keyCount; i++) {
            setBit(keyBits.getAddress(), keys.get(i));
        }
    }

    private void clearKey(int key) {
        if (heapKeyBitWords > 0) {
            heapKeyBits[key >>> 6] &= ~(1L << key);
            return;
        }
        final long address = keyBits.getAddress() + ((long) (key >>> 6) << 3);
        Unsafe.putLong(address, Unsafe.getLong(address) & ~(1L << key));
    }

    /**
     * Collects the keys of a read of many values, each once: in the order of their values in key order, else ascending.
     */
    private void collectKeys(TablePageFrameCursor cursor, StaticSymbolTable symbols, SqlExecutionContext executionContext) throws SqlException {
        final int keyCount = symbols.getSymbolCount() + 1;
        if (isLatest && keyCount <= HEAP_KEY_BITS_MAX_KEYS) {
            final int words = (keyCount + 63) >>> 6;
            if (heapKeyBits == null || heapKeyBits.length < words) {
                heapKeyBits = new long[words];
            } else {
                java.util.Arrays.fill(heapKeyBits, 0, words, 0L);
            }
            heapKeyBitWords = words;
        } else {
            heapKeyBitWords = 0;
            keyBits.setMemoryTracker(executionContext.getMemoryTracker());
            clearBits(keyBits, keyCount);
        }
        switch (kind) {
            case KEYS_ALL -> setKeys(keyCount, true);
            case KEYS_EXCLUDED -> {
                // planning reads the excluded keys in key order below the limit only, as a sort would cost less past it
                if (isKeyOrder && keyCount - 1 > executionContext.getCairoEngine().getConfiguration().getMaxSymbolNotEqualsCount()) {
                    throw TableReferenceOutOfDateException.of(cursor.getTableReader().getTableToken());
                }
                setKeys(keyCount, symbols.containsNullValue());
                for (int i = 0, n = values.size(); i < n; i++) {
                    final int symbolKey = symbolKey(values.getQuick(i), symbols, cursor, executionContext);
                    if (symbolKey != SymbolTable.VALUE_NOT_FOUND) {
                        clearKey(TableUtils.toIndexKey(symbolKey));
                    }
                }
            }
            case KEYS_PATTERN -> {
                assert pattern != null;
                pattern.init(cursor, executionContext);
                final IntList matched = ((SymbolKeySetProvider) pattern).getMatchedSymbolKeys();
                if (isNegated) {
                    setKeys(keyCount, symbols.containsNullValue());
                    for (int i = 0, n = matched.size(); i < n; i++) {
                        clearKey(matched.getQuick(i) + 1);
                    }
                } else {
                    for (int i = 0, n = matched.size(); i < n; i++) {
                        setKey(matched.getQuick(i) + 1);
                    }
                }
            }
            case KEYS_SUBQUERY -> readSubquery(symbols, executionContext);
            default -> {
                for (int i = 0, n = values.size(); i < n; i++) {
                    final int symbolKey = symbolKey(values.getQuick(i), symbols, cursor, executionContext);
                    if (symbolKey != SymbolTable.VALUE_NOT_FOUND) {
                        final int indexKey = TableUtils.toIndexKey(symbolKey);
                        if (listedKeys != null && !hasKey(indexKey)) {
                            listedKeys.add(symbolKey);
                        }
                        setKey(indexKey);
                    }
                }
            }
        }
        hasNullKey = hasKey(0);
        if (!isKeyOrder) {
            if (heapKeyBitWords > 0) {
                int size = 0;
                for (int word = 0; word < heapKeyBitWords; word++) {
                    size += Long.bitCount(heapKeyBits[word]);
                }
                if (isUsingHeapLatest) {
                    ensureHeapKeysCapacity(size);
                    int pos = 0;
                    for (int word = 0; word < heapKeyBitWords; word++) {
                        for (long bits = heapKeyBits[word]; bits != 0; bits &= bits - 1) {
                            heapKeys[pos++] = (word << 6) + Long.numberOfTrailingZeros(bits);
                        }
                    }
                    heapKeyCount = pos;
                } else {
                    keys.ensureCapacity(size);
                    for (int word = 0; word < heapKeyBitWords; word++) {
                        for (long bits = heapKeyBits[word]; bits != 0; bits &= bits - 1) {
                            keys.add((word << 6) + Long.numberOfTrailingZeros(bits));
                        }
                    }
                }
                heapKeyBitWords = 0;
                return;
            }
            final int wordCount = (int) keyBits.size();
            long size = 0;
            for (int word = 0; word < wordCount; word++) {
                size += Long.bitCount(keyBits.get(word));
            }
            keys.ensureCapacity(size);
            for (int word = 0; word < wordCount; word++) {
                for (long bits = keyBits.get(word); bits != 0; bits &= bits - 1) {
                    keys.add((word << 6) + Long.numberOfTrailingZeros(bits));
                }
            }
            return;
        }
        if (hasNullKey) {
            keys.add(0);
        }
        long size = keys.size();
        keys.ensureCapacity(keyCount);
        ((SymbolMapReader) symbols).copySortedKeysTo(keys);
        for (long i = size, n = keys.size(); i < n; i++) {
            final int key = keys.get(i) + 1;
            if (hasKey(key)) {
                keys.set(size++, key);
            }
        }
        keys.setPos(size);
        if (isRankDescending) {
            keys.reverse();
        }
        heapKeyBitWords = 0;
    }

    /**
     * Counts the rows of the keys, one partition after another. The first of them decide whether to read the keys by the
     * index, unless {@code isIndexForced}: each count stops once the index can no longer be cheaper than the rows of the
     * frames. Merging several keys costs more per row than reading one, so a single key keeps the index to a larger share.
     * The count goes on until it has every row, for a read that is too small to share between drivers, or enough of them
     * to tell how many a morsel takes. A read that {@code isBrief} ends before it needs either, so the first frame alone
     * decides.
     */
    private void countRows(TablePageFrameCursor cursor, SqlExecutionContext executionContext, boolean isIndexForced) throws SqlException {
        isIndexRead = true;
        final int keyCount = (int) keys.size();
        if (keyCount == 0) {
            rowBound = 0;
            return;
        }
        final int maxProbes = kind == KEYS_PATTERN
                ? Math.max(1, executionContext.getCairoEngine().getConfiguration().getSymbolPatternIndexThreshold())
                : MAX_ESTIMATE_PROBES;
        lastMaxProbes = maxProbes;
        final boolean isBriefFirst;
        final boolean isBriefTail;
        if (limit != null) {
            limit.init(cursor, executionContext);
            final LimitBounds.Values bounds = limit.getValues();
            firstNLimit = bounds.isFirstN() ? bounds.getHi() : -1;
            isBriefFirst = bounds.isFirstN() && BatchRuntime.isSmall(bounds.getHi());
            final long lastRows = bounds.getLastRowCount();
            isBriefTail = !isKeyOrder && lastRows >= 0 && BatchRuntime.isSmall(lastRows);
        } else {
            firstNLimit = -1;
            isBriefFirst = false;
            isBriefTail = false;
        }
        if (kind == KEYS_PATTERN && keyCount > maxProbes) {
            isIndexRead = isIndexForced;
            return;
        }
        final boolean isSampledKeys = keyCount > maxProbes;
        final int probeKeyCount = isSampledKeys ? Math.min(SAMPLE_ESTIMATE_KEYS, maxProbes) : keyCount;
        final boolean isAdaptiveCovering = coveringMapping != null && !isCoveringForced;
        final boolean isBrief = isBriefFirst || isBriefTail;
        if ((isBrief && isIndexForced) || isBriefTail || (isBriefFirst && isAdaptiveCovering)) {
            isIndexRead = true;
            return;
        }
        final int tableCols = cursor.getTableReader() != null ? cursor.getTableReader().getMetadata().getColumnCount() : 0;
        final int projCols = coveringMapping != null ? coveringMapping.length : tableCols;
        final boolean isWideProjection = tableCols > 0 && projCols > tableCols / 2;
        boolean hasNativeSampled = false;
        int remainingBlockHops = maxProbes;
        try {
            PageFrame frame = cursor.next();
            for (int partitions = 0; frame != null; partitions++) {
                if (partitions >= ESTIMATE_PARTITION_COUNT
                        && (isSampledKeys
                        || (!BatchRuntime.isSmall(sampledMatches)
                        && (sampledMatches > MAX_COUNTED_ROWS || partitions >= MAX_COUNTED_PARTITIONS)))) {
                    return;
                }
                final IndexReader reader = indexReader(frame);
                final int partition = frame.getPartitionIndex();
                final boolean isParquet = frame.getFormat() == PartitionFormat.PARQUET;
                if (!isParquet) {
                    hasNativeSampled = true;
                }
                final int divisor;
                if (isAdaptiveCovering) {
                    if (kind != KEYS_PATTERN) {
                        divisor = COVERING_LITERAL_SHARE_DIVISOR;
                    } else if (keyCount == 1) {
                        divisor = hasNativeSampled && isWideProjection
                                ? COVERING_PATTERN_SINGLE_KEY_WIDE_DIVISOR
                                : COVERING_PATTERN_SINGLE_KEY_SHARE_DIVISOR;
                    } else {
                        divisor = !hasNativeSampled
                                ? COVERING_PATTERN_PARQUET_MULTI_DIVISOR
                                : isWideProjection
                                  ? COVERING_PATTERN_NATIVE_MULTI_WIDE_DIVISOR
                                  : COVERING_PATTERN_NATIVE_MULTI_DIVISOR;
                    }
                } else {
                    divisor = keyCount == 1 ? SINGLE_KEY_SHARE_DIVISOR : MULTI_KEY_SHARE_DIVISOR;
                }
                final boolean isAdaptiveLiteralCovering = isAdaptiveCovering && kind != KEYS_PATTERN;
                lastEffectiveDivisor = divisor;
                final long earlierMatches = sampledMatches;
                if (!(reader instanceof AbstractBitmapIndexReader)
                        && !(reader instanceof IndexFwdNullReader)
                        && !(reader instanceof IndexBwdNullReader)
                        && reader.isCoveringFrameMaterializationRequired()) {
                    final long tsLo = frame.getPartitionTimestampLo();
                    final long tsHi = frame.getPartitionTimestampHi();
                    long deltaRows = frame.getPartitionHi() - frame.getPartitionLo();
                    final long exactDeltaRows = isBrief && tsLo == Long.MIN_VALUE && tsHi == Long.MAX_VALUE && cursor.getTableReader() != null
                            ? cursor.getTableReader().getExactDeltaPartitionRowCount(partition)
                            : -1;
                    if (exactDeltaRows > 0) {
                        deltaRows = exactDeltaRows;
                    } else {
                        while ((frame = cursor.next()) != null
                                && frame.getPartitionIndex() == partition
                                && frame.getPartitionTimestampLo() == tsLo
                                && frame.getPartitionTimestampHi() == tsHi) {
                            deltaRows += frame.getPartitionHi() - frame.getPartitionLo();
                        }
                    }
                    sampledRows += deltaRows;
                    sampledProbeCost += partitionProbeCost(keyCount, deltaRows, isParquet, true, coveringMapping != null);
                    if (!isIndexForced && partitions < ESTIMATE_PARTITION_COUNT && exceedsIndexCost(sampledMatches, sampledProbeCost, sampledRows, divisor, isAdaptiveLiteralCovering)) {
                        isIndexRead = false;
                        return;
                    }
                    final int[] keysArr = isSampledKeys
                            ? copySampledKeysToScratch(keyCount, probeKeyCount)
                            : copyKeysToScratch(0, keyCount);
                    final long remainingRowBudget = sampledProbeCost >= sampledRows
                            ? 0L
                            : Math.max(1L, (sampledRows - sampledProbeCost) / divisor - sampledMatches);
                    final long maxMatches = isIndexForced || (isAdaptiveLiteralCovering && sampledRows < BatchRuntime.BATCH_ROW_COUNT)
                            ? Long.MAX_VALUE
                            : isSampledKeys
                              ? Math.max(1L, (long) Math.ceil((double) remainingRowBudget * probeKeyCount / keyCount)) + 1L
                              : remainingRowBudget + 1L;
                    if (metrics != null) {
                        metrics.addMetric(PlanAnalysis.Metric.INDEX_MATCH_COUNTS, probeKeyCount);
                    }
                    final long rawMatches = reader.estimateMatches(
                            keysArr,
                            probeKeyCount,
                            tsLo,
                            tsHi,
                            maxMatches,
                            remainingBlockHops,
                            maxProbes,
                            executionContext.getCircuitBreaker()
                    );
                    remainingBlockHops -= reader.getLastEstimateBlockHops();
                    if (rawMatches < 0) {
                        sampledMatches = -1;
                        isIndexRead = isIndexForced || (isAdaptiveCovering && keyCount == 1);
                        return;
                    }
                    final long matches = isSampledKeys
                            ? Math.min(deltaRows, (long) Math.ceil((double) rawMatches * keyCount / probeKeyCount))
                            : rawMatches;
                    sampledMatches += matches;
                    if (!isIndexForced && partitions < ESTIMATE_PARTITION_COUNT && exceedsIndexCost(sampledMatches, sampledProbeCost, sampledRows, divisor, isAdaptiveLiteralCovering)) {
                        isIndexRead = false;
                        return;
                    }
                    if (isParquet && sampledMatches > earlierMatches) {
                        parquetRows += deltaRows;
                    }
                    if (isBrief) {
                        return;
                    }
                    continue;
                }
                long rowLo = frame.getIndexRowLo();
                long rowHi = frame.getIndexRowHi();
                // the frames that follow each other in a partition count as one, which costs least
                while (!isBrief && (frame = cursor.next()) != null && frame.getPartitionIndex() == partition
                        && (frame.getIndexRowLo() == rowHi || frame.getIndexRowHi() == rowLo)) {
                    rowLo = Math.min(rowLo, frame.getIndexRowLo());
                    rowHi = Math.max(rowHi, frame.getIndexRowHi());
                }
                final long partRows = rowHi - rowLo;
                sampledRows += partRows;
                final AbstractPostingIndexReader posting = reader.unwrapBasePostingReader();
                if (!(reader instanceof IndexFwdNullReader) && !(reader instanceof IndexBwdNullReader)) {
                    sampledProbeCost += partitionProbeCost(keyCount, partRows, isParquet, posting != null, coveringMapping != null);
                }
                if (!isIndexForced && partitions < ESTIMATE_PARTITION_COUNT && exceedsIndexCost(sampledMatches, sampledProbeCost, sampledRows, divisor, isAdaptiveLiteralCovering)) {
                    isIndexRead = false;
                    return;
                }
                long partSampleMatches = 0;
                for (int i = 0; i < probeKeyCount; i++) {
                    final int keyIdx = isSampledKeys ? (int) ((long) i * keyCount / probeKeyCount) : i;
                    final int key = keys.get(keyIdx);
                    if (metrics != null) {
                        metrics.addMetric(PlanAnalysis.Metric.INDEX_MATCH_COUNTS, 1);
                    }
                    final long matches;
                    if (posting != null) {
                        matches = countMatches(posting, key, rowLo, rowHi - 1);
                    } else if (reader instanceof AbstractBitmapIndexReader bitmap) {
                        matches = bitmap.countMatchesInRange(key, rowLo, rowHi - 1, remainingBlockHops);
                        remainingBlockHops -= bitmap.getLastRangeCountBlockHops();
                    } else if (reader instanceof IndexFwdNullReader || reader instanceof IndexBwdNullReader) {
                        matches = key == 0 ? partRows : 0;
                    } else {
                        matches = -1;
                    }
                    if (matches < 0) {
                        sampledMatches = -1;
                        isIndexRead = isIndexForced || (isAdaptiveCovering && keyCount == 1);
                        return;
                    }
                    if (isSampledKeys) {
                        partSampleMatches += matches;
                    } else {
                        sampledMatches += matches;
                        // later partitions could dilute the share, so this may reject an index that would have won, never the
                        // reverse
                        if (!isIndexForced && partitions < ESTIMATE_PARTITION_COUNT && exceedsIndexCost(sampledMatches, sampledProbeCost, sampledRows, divisor, isAdaptiveLiteralCovering)) {
                            isIndexRead = false;
                            return;
                        }
                    }
                }
                final long partMatches;
                if (isSampledKeys) {
                    partMatches = Math.min(partRows, (long) Math.ceil((double) partSampleMatches * keyCount / probeKeyCount));
                    sampledMatches += partMatches;
                    if (!isIndexForced && partitions < ESTIMATE_PARTITION_COUNT && exceedsIndexCost(sampledMatches, sampledProbeCost, sampledRows, divisor, isAdaptiveLiteralCovering)) {
                        isIndexRead = false;
                        return;
                    }
                } else {
                    partMatches = sampledMatches - earlierMatches;
                }
                if (!isSampledKeys || partMatches > 0) {
                    countedFrames.add(partition);
                    countedFrames.add(rowLo);
                    countedFrames.add(rowHi);
                    countedFrames.add(partMatches);
                }
                if (isParquet && sampledMatches > earlierMatches) {
                    parquetRows += partRows;
                }
                if (isBrief) {
                    return;
                }
            }
            if (!isSampledKeys) {
                rowBound = sampledMatches;
            }
        } finally {
            cursor.toTop();
        }
    }

    private static boolean exceedsIndexCost(long sampledMatches, long sampledProbeCost, long sampledRows, int divisor, boolean isAdaptiveLiteralCovering) {
        if (isAdaptiveLiteralCovering && sampledRows < BatchRuntime.BATCH_ROW_COUNT) {
            return false;
        }
        return sampledProbeCost >= sampledRows || sampledMatches > (sampledRows - sampledProbeCost) / divisor;
    }

    private static long partitionProbeCost(int keyCount, long partRows, boolean isParquet, boolean isPosting, boolean isCovering) {
        if (keyCount <= MAX_ESTIMATE_PROBES) {
            return 0;
        }
        if (isParquet) {
            return (long) keyCount * (isCovering ? PARQUET_COVERING_KEY_PROBE_COST : BITMAP_KEY_PROBE_COST);
        }
        if (isPosting) {
            final long windows = isCovering ? 1L : Math.max(1L, partRows >>> POSTING_WINDOW_SHIFT);
            return (long) keyCount * POSTING_KEY_PROBE_COST * windows;
        }
        return (long) keyCount * BITMAP_KEY_PROBE_COST;
    }

    private long countPartitionRange(
            TableReader reader,
            int partitionIndex,
            int tableKeyCol,
            long lo,
            long hi,
            int symbolCount
    ) {
        if (hi <= lo) {
            return 0;
        }
        final boolean isDelta = reader.getTxFile().getPartitionHasDelta(partitionIndex);
        final IndexReader r;
        if (isDelta) {
            if (reader.getExactDeltaPartitionRowCount(partitionIndex) < 0) {
                return -1;
            }
            r = reader.getIndexReader(partitionIndex, tableKeyCol, IndexReader.DIR_FORWARD);
            if (r.isCoveringFrameMaterializationRequired()) {
                return -1;
            }
        } else {
            r = reader.getIndexReaderMetadataOnly(partitionIndex, tableKeyCol, IndexReader.DIR_FORWARD);
        }
        final byte format = reader.getPartitionFormat(partitionIndex);
        if (format == PartitionFormat.NATIVE) {
            if (!reader.getTxFile().isPartitionComposite(partitionIndex)) {
                return countIndexRange(r, lo, hi, symbolCount);
            }
            final PartitionGeometry geometry = reader.getGeometry(partitionIndex);
            long total = 0;
            long curRow = lo;
            int piece = geometry.findPieceByRow(partitionIndex, curRow);
            long spanLo = -1;
            long spanHi = -1;
            while (curRow < hi) {
                final long pieceCumLo = geometry.getPieceCumulativeLo(partitionIndex, piece);
                final long pieceCumHi = pieceCumLo + geometry.getPieceRowCount(partitionIndex, piece);
                final long pieceEnd = Math.min(hi, pieceCumHi);
                final long shift = geometry.getPieceShift(partitionIndex, piece);
                final long iLo = curRow + shift;
                final long iHi = pieceEnd + shift;
                if (spanLo < 0) {
                    spanLo = iLo;
                    spanHi = iHi;
                } else if (iLo == spanHi) {
                    spanHi = iHi;
                } else {
                    final long c = countIndexRange(r, spanLo, spanHi, symbolCount);
                    if (c < 0) {
                        return -1;
                    }
                    total += c;
                    spanLo = iLo;
                    spanHi = iHi;
                }
                curRow = pieceEnd;
                piece++;
            }
            if (spanLo >= 0) {
                final long c = countIndexRange(r, spanLo, spanHi, symbolCount);
                if (c < 0) {
                    return -1;
                }
                total += c;
            }
            return total;
        }
        if (format == PartitionFormat.PARQUET) {
            final ParquetPartitionDecoder decoder = reader.getAndInitParquetPartitionDecoder(partitionIndex);
            if (decoder == null) {
                return -1;
            }
            final ParquetMetaFileReader meta = decoder.metadata();
            if (!meta.hasIndexRowMap()) {
                return countIndexRange(r, lo, hi, symbolCount);
            }
            final int rgCount = meta.getRowGroupCount();
            long rgStart = 0;
            long spanLo = -1;
            long spanHi = -1;
            long total = 0;
            for (int rg = 0; rg < rgCount && rgStart < hi; rg++) {
                final long rgSize = meta.getRowGroupSize(rg);
                final long rgEnd = rgStart + rgSize;
                if (rgEnd > lo) {
                    final long rLo = Math.max(lo, rgStart);
                    final long rHi = Math.min(hi, rgEnd);
                    final long shift = meta.getRowGroupIndexRowLo(rg, rgStart) - rgStart;
                    final long iLo = rLo + shift;
                    final long iHi = rHi + shift;
                    if (spanLo < 0) {
                        spanLo = iLo;
                        spanHi = iHi;
                    } else if (iLo == spanHi) {
                        spanHi = iHi;
                    } else {
                        final long c = countIndexRange(r, spanLo, spanHi, symbolCount);
                        if (c < 0) {
                            return -1;
                        }
                        total += c;
                        spanLo = iLo;
                        spanHi = iHi;
                    }
                }
                rgStart = rgEnd;
            }
            if (spanLo >= 0) {
                final long c = countIndexRange(r, spanLo, spanHi, symbolCount);
                if (c < 0) {
                    return -1;
                }
                total += c;
            }
            return total;
        }
        return -1;
    }

    private long countIndexRange(IndexReader reader, long rowLo, long rowHi, int symbolCount) {
        final long frameRows = rowHi - rowLo;
        if (frameRows <= 0) {
            return 0;
        }
        if (kind == KEYS_ALL) {
            return frameRows;
        }
        if (reader instanceof IndexFwdNullReader || reader instanceof IndexBwdNullReader) {
            return hasNullKey ? frameRows : 0;
        }
        final AbstractPostingIndexReader posting = reader.unwrapBasePostingReader();
        if (posting == null) {
            return -1;
        }
        final long callerHiInclusive = rowHi - 1;
        final long entryMax = posting.getEntryMaxValue();
        final long clampedMax = entryMax >= 0 ? Math.min(callerHiInclusive, entryMax) : callerHiInclusive;
        final int totalKeys = symbolCount + 1;
        final int included = (int) keys.size();
        final int excluded = totalKeys - included;
        final boolean canUseComplement = !isKeyOrder
                && (entryMax < 0 ? posting.getColumnTop() >= rowHi : entryMax >= callerHiInclusive)
                && posting.getKeyCount() <= totalKeys;
        if (canUseComplement && included > excluded) {
            if (excluded > MAX_COUNT_PROBES_PER_RANGE) {
                return -1;
            }
            ensureComplementKeys(symbolCount);
            long excludedSum = 0;
            for (int i = 0, n = complementKeys.size(); i < n; i++) {
                final long c = posting.countMatchesClamped(complementKeys.getQuick(i), rowLo, callerHiInclusive, clampedMax);
                if (c < 0) {
                    return -1;
                }
                excludedSum += c;
            }
            return frameRows - excludedSum;
        }
        if (included > MAX_COUNT_PROBES_PER_RANGE) {
            return -1;
        }
        long total = 0;
        for (int i = 0; i < included; i++) {
            final long c = posting.countMatchesClamped(keys.get(i), rowLo, callerHiInclusive, clampedMax);
            if (c < 0) {
                return -1;
            }
            total += c;
        }
        return total;
    }

    private void ensureComplementKeys(int symbolCount) {
        if (complementSymbolCount == symbolCount) {
            return;
        }
        complementKeys.clear();
        final int totalKeys = symbolCount + 1;
        final long keyCount = keys.size();
        long ki = 0;
        for (int k = 0; k < totalKeys; k++) {
            while (ki < keyCount && keys.get(ki) < k) {
                ki++;
            }
            if (ki < keyCount && keys.get(ki) == k) {
                ki++;
            } else {
                complementKeys.add(k);
            }
        }
        complementSymbolCount = symbolCount;
    }

    private int[] copyKeysToScratch(int lo, int count) {
        if (deltaKeysScratch == null || deltaKeysScratch.length < count) {
            deltaKeysScratch = new int[Math.max(16, count)];
        }
        for (int i = 0; i < count; i++) {
            deltaKeysScratch[i] = keys.get(lo + i);
        }
        return deltaKeysScratch;
    }

    private int[] copySampledKeysToScratch(int keyCount, int sampleCount) {
        if (deltaKeysScratch == null || deltaKeysScratch.length < sampleCount) {
            deltaKeysScratch = new int[Math.max(16, sampleCount)];
        }
        for (int i = 0; i < sampleCount; i++) {
            deltaKeysScratch[i] = keys.get((int) ((long) i * keyCount / sampleCount));
        }
        return deltaKeysScratch;
    }

    private @Nullable SourceRowCursor openDeltaSourceCursor(IndexReader reader, long tsLo, long tsHi) {
        if (isLatest && isUsingHeapLatest) {
            if (heapKeyCount == 1) {
                return reader.getSourceRowCursor(heapKeys[0], requiredIncludes, tsLo, tsHi, openCircuitBreaker);
            }
            return reader.getSourceRowCursor(heapKeys, heapKeyCount, requiredIncludes, tsLo, tsHi, openCircuitBreaker);
        }
        final int lo = isLatest ? 0 : keyLo();
        final int hi = isLatest ? (int) keys.size() : keyHi();
        final int count = hi - lo;
        if (count == 1) {
            return reader.getSourceRowCursor(keys.get(lo), requiredIncludes, tsLo, tsHi, openCircuitBreaker);
        }
        final int[] keysArr = copyKeysToScratch(lo, count);
        return reader.getSourceRowCursor(keysArr, count, requiredIncludes, tsLo, tsHi, openCircuitBreaker);
    }

    private boolean openNonParallelFrame(PageFrame frame, int partition) {
        if (partition < partitionModes.size() && partitionModes.getQuick(partition) == PARTITION_DELTA_COVERED) {
            final long tsLo = frame.getPartitionTimestampLo();
            final long tsHi = frame.getPartitionTimestampHi();
            if (partition == lastDeltaPartition && tsLo == lastDeltaTsLo && tsHi == lastDeltaTsHi) {
                frameMatches = 0;
                return false;
            }
            closeActiveSourceCursor();
            lastDeltaPartition = partition;
            lastDeltaTsLo = tsLo;
            lastDeltaTsHi = tsHi;
            final IndexReader reader = indexReader(frame);
            activeSourceCursor = openDeltaSourceCursor(reader, tsLo, tsHi);
            if (activeSourceCursor == null || !activeSourceCursor.hasNext()) {
                closeActiveSourceCursor();
                frameMatches = 0;
                return false;
            }
            hasActiveSourceRow = true;
            isDeltaCoveredActive = true;
            return true;
        }
        return true;
    }

    private void setPartitionMode(int partition, byte mode) {
        final int prevSize = partitionModes.size();
        if (partition >= prevSize) {
            partitionModes.extendAndSet(partition, mode);
            for (int i = prevSize; i < partition; i++) {
                partitionModes.setQuick(i, PARTITION_UNINIT);
            }
        } else {
            partitionModes.setQuick(partition, mode);
        }
    }

    private int findCountedFrame(int partition, long frameLo, long frameHi) {
        final int size = countedFrames.size();
        if (size == 0) {
            return -1;
        }
        // O(1) fast path for sequential forward, backward, and reversed (openTail) scans.
        if (countedCursor < size && matchesCountedEntry(countedCursor, partition, frameLo, frameHi)) {
            return countedCursor;
        }
        final int next = countedCursor + COUNTED_ENTRY_LONGS;
        if (next < size && matchesCountedEntry(next, partition, frameLo, frameHi)) {
            countedCursor = next;
            return next;
        }
        final int prev = countedCursor - COUNTED_ENTRY_LONGS;
        if (prev >= 0 && matchesCountedEntry(prev, partition, frameLo, frameHi)) {
            countedCursor = prev;
            return prev;
        }
        // Binary search on (partition, rowLo) using the actual order in which countRows populated countedFrames
        // (tableCursor iteration order, which may differ from isRowBackward).
        final int entries = size / COUNTED_ENTRY_LONGS;
        final boolean isDescending;
        if (entries > 1) {
            final long firstPart = countedFrames.getQuick(0);
            final long lastPart = countedFrames.getQuick((entries - 1) * COUNTED_ENTRY_LONGS);
            isDescending = firstPart != lastPart
                    ? firstPart > lastPart
                    : countedFrames.getQuick(1) > countedFrames.getQuick((entries - 1) * COUNTED_ENTRY_LONGS + 1);
        } else {
            isDescending = false;
        }
        int lo = 0;
        int hi = entries - 1;
        while (lo <= hi) {
            final int mid = (lo + hi) >>> 1;
            final int idx = mid * COUNTED_ENTRY_LONGS;
            final long entryPartition = countedFrames.getQuick(idx);
            final long entryLo = countedFrames.getQuick(idx + 1);
            final long entryHi = countedFrames.getQuick(idx + 2);
            if (entryPartition == partition && entryLo <= frameLo && frameHi <= entryHi) {
                countedCursor = idx;
                return idx;
            }
            final int cmp = entryPartition != partition
                    ? Long.compare(entryPartition, partition)
                    : Long.compare(entryLo, frameLo);
            final boolean isEntryBefore = isDescending ? cmp > 0 : cmp < 0;
            if (isEntryBefore) {
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        return -1;
    }

    private boolean matchesCountedEntry(int idx, int partition, long frameLo, long frameHi) {
        return countedFrames.getQuick(idx) == partition
                && countedFrames.getQuick(idx + 1) <= frameLo
                && frameHi <= countedFrames.getQuick(idx + 2);
    }

    private boolean hasKey(int key) {
        if (heapKeyBitWords > 0) {
            return (heapKeyBits[key >>> 6] & (1L << key)) != 0;
        }
        return hasBit(keyBits.getAddress(), key);
    }

    private IndexReader indexReader(PageFrame frame) {
        return frame.getIndexReader(keyColumnIndex, isRowBackward ? IndexReader.DIR_BACKWARD : IndexReader.DIR_FORWARD);
    }

    private void ensureHeapKeysCapacity(int size) {
        if (heapKeys == null || heapKeys.length < size) {
            heapKeys = new int[Math.max(16, size)];
        }
    }

    private boolean insertHeapKey(int key) {
        int at = heapKeyCount;
        while (at > 0 && heapKeys[at - 1] > key) {
            at--;
        }
        if (at > 0 && heapKeys[at - 1] == key) {
            return false;
        }
        for (int i = heapKeyCount; i > at; i--) {
            heapKeys[i] = heapKeys[i - 1];
        }
        heapKeys[at] = key;
        heapKeyCount++;
        return true;
    }

    /**
     * Adds {@code key} to the few keys of the read, which ascend, unless they have it; returns whether it was added.
     */
    private boolean insertKey(int key) {
        long at = keys.size();
        while (at > 0 && keys.get(at - 1) > key) {
            at--;
        }
        if (at > 0 && keys.get(at - 1) == key) {
            return false;
        }
        keys.add(key);
        for (long i = keys.size() - 1; i > at; i--) {
            keys.set(i, keys.get(i - 1));
        }
        keys.set(at, key);
        return true;
    }

    /**
     * The keys of a unit of a read, by their positions: all, or in key order one.
     */
    private int keyHi() {
        return isKeyOrder ? keyRank + 1 : (int) keys.size();
    }

    private int keyLo() {
        return isKeyOrder ? keyRank : 0;
    }

    /**
     * The first key of the first unit of a latest read from {@code keyLo} on that has keys without a row, or the number of
     * keys.
     */
    private int nextLatestUnit(int keyLo) {
        final int keyCount = (int) getKeyCount();
        if (keyCount <= LATEST_UNIT_KEYS) {
            return keyLo == 0 && singleUnitMissing.get() > 0 ? 0 : keyCount;
        }
        while (keyLo < keyCount && missingKeys.get(keyLo / LATEST_UNIT_KEYS) == 0) {
            keyLo += LATEST_UNIT_KEYS;
        }
        return Math.min(keyLo, keyCount);
    }

    /**
     * Makes the index of the partition of {@code frame} readable by several drivers, once. Returns false for a reader that
     * needs a single owner: that of a delta partition of Enterprise, which merges two sources.
     */
    private boolean openPartition(PageFrame frame) {
        final int partition = frame.getPartitionIndex();
        final byte mode = partition < partitionModes.size() ? partitionModes.getQuick(partition) : PARTITION_UNINIT;
        if (mode != PARTITION_UNINIT) {
            return mode == PARTITION_READY;
        }
        final int slot = partition * BitmapSnapshot.SIZE;
        final IndexReader reader = indexReader(frame);
        final AbstractPostingIndexReader posting = reader.unwrapBasePostingReader();
        if (posting != null) {
            if (isUsingHeapLatest) {
                posting.prepareForDetachedReads(heapKeys, heapKeyCount, requiredIncludes);
            } else {
                posting.prepareForDetachedReads(keys, requiredIncludes);
            }
            frozenPostingReaders.extendAndSet(partition, posting);
            posting.setFrozen(true);
            setPartitionMode(partition, PARTITION_READY);
            return true;
        }
        if (reader instanceof AbstractBitmapIndexReader bitmap) {
            if (isUsingHeapLatest) {
                return false;
            }
            BitmapSnapshot.publish(bitmap, snapshots, slot);
            setPartitionMode(partition, PARTITION_READY);
            return true;
        }
        if (reader instanceof IndexFwdNullReader || reader instanceof IndexBwdNullReader) {
            if (isUsingHeapLatest) {
                // Null reader on a posting-indexed table: handle in Java via readNow without native bitmap snapshot
                return false;
            }
            BitmapSnapshot.publish(null, snapshots, slot);
            setPartitionMode(partition, PARTITION_READY);
            return true;
        }
        if (reader.isCoveringFrameMaterializationRequired()) {
            setPartitionMode(partition, coveringMapping != null ? PARTITION_DELTA_COVERED : PARTITION_KEY_FILTER_FALLBACK);
            return false;
        }
        return false;
    }

    private void readSubquery(StaticSymbolTable symbols, SqlExecutionContext executionContext) throws SqlException {
        assert subquery != null;
        subquery.open(executionContext);
        try {
            while (subquery.next()) {
                final int symbolKey = symbols.keyOf(subquery.value());
                if (symbolKey != SymbolTable.VALUE_NOT_FOUND) {
                    setKey(TableUtils.toIndexKey(symbolKey));
                }
            }
        } finally {
            subquery.release();
        }
    }

    private void setKey(int key) {
        if (heapKeyBitWords > 0) {
            heapKeyBits[key >>> 6] |= 1L << key;
            return;
        }
        setBit(keyBits.getAddress(), key);
    }

    /**
     * Sets the bit of each of {@code keyCount} keys, but for NULL, the first one, unless {@code hasNull}.
     */
    private void setKeys(int keyCount, boolean hasNull) {
        if (heapKeyBitWords > 0) {
            final int last = heapKeyBitWords - 1;
            java.util.Arrays.fill(heapKeyBits, 0, last, -1L);
            heapKeyBits[last] = -1L >>> -keyCount;
            if (!hasNull) {
                heapKeyBits[0] &= ~1L;
            }
            return;
        }
        final long last = keyBits.size() - 1;
        keyBits.fill(-1);
        keyBits.set(last, -1L >>> -keyCount);
        if (!hasNull) {
            clearKey(0);
        }
    }
}
