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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.idx.AbstractBitmapIndexReader;
import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.cairo.idx.IndexBwdNullReader;
import io.questdb.cairo.idx.IndexFwdNullReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.idx.PostingIndexUtils;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PartitionFormat;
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
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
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
    private static final int LATEST_UNIT_KEYS = 1 << LATEST_UNIT_SHIFT;
    // the partitions, and the rows in them, after which an open no longer counts the rows of the keys
    private static final int MAX_COUNTED_PARTITIONS = 64;
    private static final int MAX_COUNTED_ROWS = 64 * BatchRuntime.BATCH_ROW_COUNT;
    private static final int MAX_ESTIMATE_PROBES = 256;
    private static final int MULTI_KEY_SHARE_DIVISOR = 20;
    private static final int SINGLE_KEY_SHARE_DIVISOR = 4;
    private static final int HEAP_KEY_BITS_MAX_KEYS = 4096;
    private LongList countedFrames = new LongList();
    private final @Nullable int[] coveringMapping;
    private final AtomicInteger foundCount = new AtomicInteger();
    // the serial of the newest frame that found the key of each position of a latest read, or Integer.MAX_VALUE
    private final DirectIntList foundSerials = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final ObjList<AbstractPostingIndexReader> frozenPostingReaders = new ObjList<>();
    private final AtomicInteger singleUnitMissing = new AtomicInteger();
    private @Nullable long[] heapKeyBits;
    private int heapKeyBitWords;
    // reusable heap storage for posting-indexed latest reads with few keys, avoiding per-execution native malloc/free
    private @Nullable int[] heapKeys;
    private @Nullable int[] heapFoundSerials;
    private int heapKeyCount;
    private boolean isListedKeyOrder;
    private boolean isUsingHeapLatest;
    private final boolean isCoveringForced;
    private final boolean isKeyOrder;
    private final boolean isLatest;
    private final boolean isNegated;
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
    // the rows of the keys in the claimed frame, or -1 unless the index tells, and the rows of the frame
    private long frameMatches;
    private long frameRows;
    private boolean hasNullKey;
    private boolean isIndexRead;
    private int keyRank;
    // the first key of the next unit of a latest read over the claimed frame
    private int latestKeyLo;
    private @Nullable PlanAnalysis metrics;
    // the symbols of the listed keys, where a consumer asked for them, see #trackListedKeys
    private @Nullable IntList listedKeys;
    // the rows of the Parquet partitions that have rows of the keys, once these are counted
    private long parquetRows;
    // the rows of the keys at most, or -1 unless they were counted
    private long rowBound;
    private long sampledMatches;
    private long sampledRows;

    /**
     * Owns {@code values}, {@code pattern} and {@code subquery}, the sources of the keys of {@code kind}: the key
     * values or the excluded ones, the pattern that matches them, of its negation when {@code isNegated}, and the
     * sub-query whose first column holds them. {@code isLatest}: a latest read, which reads backward. Owns
     * {@code limit} too, the bounds of the LIMIT that most likely ends the read early, see {@link BatchDelivery}, or null.
     */
    IndexScan(int keyColumnIndex, boolean isCoveringForced, @Nullable int[] coveringMapping, int kind, ObjList<Function> values, @Nullable Function pattern, boolean isNegated,
              @Nullable KeySubquery subquery, boolean isKeyOrder, boolean isRankDescending, boolean isRowBackward, boolean isLatest,
              @Nullable LimitBounds limit) {
        assert !isLatest || !isKeyOrder && isRowBackward;
        this.keyColumnIndex = keyColumnIndex;
        this.coveringMapping = coveringMapping;
        this.requiredIncludes = coveringMapping == null ? null : CoveringIndexRecordCursorFactory.buildRequiredIncludeIndices(coveringMapping);
        this.isCoveringForced = isCoveringForced;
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
    boolean claim(PageFrame frame, MorselSource target, @Nullable AbstractPostingIndexReader coveredReader, boolean isDivisible) {
        if (isLatest) {
            return claimLatest(frame, target, coveredReader, isDivisible);
        }
        claimRows(frame, target, coveredReader);
        return false;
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
     * Records that the frame of {@code serial} found the key at {@code position} of a latest read, returning whether
     * this key had not been found by any frame yet. Callers must report the count of {@code true} returns via
     * {@link #addFound}.
     */
    boolean markFound(int position, int serial) {
        if (isUsingHeapLatest) {
            final int[] serials = heapFoundSerials;
            while (true) {
                final int current = Unsafe.arrayGetVolatile(serials, position);
                if (current <= serial) {
                    return false;
                }
                if (Unsafe.cas(serials, position, current, serial)) {
                    return current == Integer.MAX_VALUE;
                }
            }
        }
        final long address = foundSerials.getAddress() + ((long) position << 2);
        while (true) {
            final int current = Unsafe.getIntVolatile(null, address);
            if (current <= serial) {
                return false;
            }
            if (Unsafe.cas(null, address, current, serial)) {
                return current == Integer.MAX_VALUE;
            }
        }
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
            return keys.size() + " keys exceed the index estimate limit of " + MAX_ESTIMATE_PROBES;
        }
        if (sampledMatches < 0) {
            return "index count unavailable within the sample budget";
        }
        final int divisor = keys.size() == 1 ? SINGLE_KEY_SHARE_DIVISOR : MULTI_KEY_SHARE_DIVISOR;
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
        return isKeyOrder && ++keyRank < keys.size();
    }

    /**
     * Resolves the key set against the snapshot of {@code cursor} and decides how to read it.
     */
    void open(TablePageFrameCursor cursor, SqlExecutionContext executionContext) throws SqlException {
        begin(executionContext);
        final StaticSymbolTable symbols = cursor.getSymbolTable(keyColumnIndex);
        if (listedKeys != null) {
            listedKeys.clear();
        }
        final int tableCol = cursor.getColumnMapping().getColumnIndex(keyColumnIndex);
        final byte indexType = cursor.getTableReader().getMetadata().getIndexType(tableCol);
        final boolean isPosting = indexType == IndexType.POSTING
                || indexType == IndexType.POSTING_DELTA
                || indexType == IndexType.POSTING_EF;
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
        if (isLatest) {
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
            return;
        }
        countRows(cursor, executionContext, coveringMapping != null || isKeyOrder || kind == KEYS_SUBQUERY);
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
    }

    /**
     * Makes the index of the partition of {@code frame} ready for the drivers that claim rows of the frame. Returns whether
     * the frame may have a row of the keys. {@code partitionRows}: the rows of the partition, or fewer when nothing tells.
     */
    boolean openFrame(PageFrame frame, long partitionRows) {
        frameRows = frame.getPartitionHi() - frame.getPartitionLo();
        frameMatches = -1;
        if (!isIndexRead) {
            return true;
        }
        if (isEmpty()) {
            frameMatches = 0;
            return false;
        }
        if (isLatest || keyHi() - keyLo() > MAX_ESTIMATE_PROBES) {
            openPartition(frame);
            return true;
        }
        final int partition = frame.getPartitionIndex();
        final long frameLo = frame.getIndexRowLo();
        final long frameHi = frame.getIndexRowHi();
        final int cached = findCountedFrame(partition, frameLo, frameHi);
        if (cached >= 0) {
            final long cachedMatches = countedFrames.getQuick(cached + 3);
            if (cachedMatches == 0) {
                frameMatches = 0;
                return false;
            }
            if (!isKeyOrder || keys.size() == 1) {
                if (!openPartition(frame)) {
                    return true;
                }
                final long cachedLo = countedFrames.getQuick(cached + 1);
                final long cachedHi = countedFrames.getQuick(cached + 2);
                if (cachedLo == frameLo && cachedHi == frameHi) {
                    frameMatches = cachedMatches;
                    return true;
                }
                if (frozenPostingReaders.getQuiet(partition) == null) {
                    final long span = cachedHi - cachedLo;
                    frameMatches = span > 0
                            ? Math.min(frameRows, Math.max(1L, (long) Math.ceil((double) cachedMatches * frameRows / span)))
                            : 0;
                    return frameMatches > 0;
                }
            } else if (!openPartition(frame)) {
                return true;
            }
        } else if (!openPartition(frame)) {
            return true;
        }
        final int slot = partition * BitmapSnapshot.SIZE;
        final AbstractPostingIndexReader posting = frozenPostingReaders.getQuiet(partition);
        if (posting != null) {
            frameMatches = 0;
            for (int i = keyLo(); i < keyHi(); i++) {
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
                metrics.addMetric(PlanAnalysis.Metric.INDEX_MATCH_COUNTS, keyHi() - keyLo());
            }
            final long matches = Math.min(partitionRows, BitmapSnapshot.countRows(snapshots, slot, keys, keyLo(), keyHi()));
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
        for (int i = 0, n = frozenPostingReaders.size(); i < n; i++) {
            final AbstractPostingIndexReader reader = frozenPostingReaders.getQuick(i);
            if (reader != null) {
                reader.setFrozen(false);
            }
        }
        frozenPostingReaders.clear();
        isUsingHeapLatest = false;
        isListedKeyOrder = false;
        metrics = null;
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
        sampledRows = 0;
    }

    void recount(TablePageFrameCursor cursor, SqlExecutionContext executionContext) throws SqlException {
        assert !isLatest;
        if (countedFrames.size() > MAX_COUNTED_PARTITIONS * COUNTED_ENTRY_LONGS) {
            countedFrames = new LongList();
        } else {
            countedFrames.clear();
        }
        countedCursor = 0;
        snapshots.clear();
        parquetRows = 0;
        rowBound = -1;
        sampledMatches = 0;
        sampledRows = 0;
        countRows(cursor, executionContext, coveringMapping != null || isKeyOrder || kind == KEYS_SUBQUERY);
    }

    void rewind() {
        assert !isLatest;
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
        if (countedFrames.size() > MAX_COUNTED_PARTITIONS * COUNTED_ENTRY_LONGS) {
            countedFrames = new LongList();
        } else {
            countedFrames.clear();
        }
        countedCursor = 0;
        snapshots.clear();
        keys.setMemoryTracker(executionContext.getMemoryTracker());
        keys.clear();
        hasNullKey = false;
        metrics = PlanAnalysis.metricsOf(executionContext);
        keyRank = 0;
        parquetRows = 0;
        rowBound = -1;
        sampledMatches = 0;
        sampledRows = 0;
    }

    /**
     * Hands a unit of a latest read of {@code frame} to {@code target}: some of the keys, or all, from the published
     * bitmap index, read by the driver, or from its frozen backward posting reader. Other readers require a single owner.
     * Returns whether the frame has another unit, see {@link #claim}.
     */
    private boolean claimLatest(PageFrame frame, MorselSource target, @Nullable AbstractPostingIndexReader coveredReader, boolean isDivisible) {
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

    private void claimRows(PageFrame frame, MorselSource target, @Nullable AbstractPostingIndexReader coveredReader) {
        if (!isIndexRead) {
            target.ofKeyFilter(keyColumnIndex, keys, keyBits);
            return;
        }
        final int partition = frame.getPartitionIndex();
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
        if (keyCount > maxProbes) {
            isIndexRead = isIndexForced;
            return;
        }
        final boolean isBrief = isBrief(cursor, executionContext);
        if (isBrief && isIndexForced) {
            isIndexRead = true;
            return;
        }
        final long divisor = keyCount == 1 ? SINGLE_KEY_SHARE_DIVISOR : MULTI_KEY_SHARE_DIVISOR;
        int remainingBlockHops = maxProbes;
        try {
            PageFrame frame = cursor.next();
            for (int partitions = 0; frame != null; partitions++) {
                if (partitions >= ESTIMATE_PARTITION_COUNT && !BatchRuntime.isSmall(sampledMatches)
                        && (sampledMatches > MAX_COUNTED_ROWS || partitions >= MAX_COUNTED_PARTITIONS)) {
                    return;
                }
                final IndexReader reader = indexReader(frame);
                final int partition = frame.getPartitionIndex();
                final boolean isParquet = frame.getFormat() == PartitionFormat.PARQUET;
                final long earlierMatches = sampledMatches;
                long rowLo = frame.getIndexRowLo();
                long rowHi = frame.getIndexRowHi();
                // the frames that follow each other in a partition count as one, which costs least
                while (!isBrief && (frame = cursor.next()) != null && frame.getPartitionIndex() == partition
                        && (frame.getIndexRowLo() == rowHi || frame.getIndexRowHi() == rowLo)) {
                    rowLo = Math.min(rowLo, frame.getIndexRowLo());
                    rowHi = Math.max(rowHi, frame.getIndexRowHi());
                }
                sampledRows += rowHi - rowLo;
                for (int i = 0; i < keyCount; i++) {
                    final int key = keys.get(i);
                    if (metrics != null) {
                        metrics.addMetric(PlanAnalysis.Metric.INDEX_MATCH_COUNTS, 1);
                    }
                    final long matches;
                    if (reader instanceof AbstractPostingIndexReader posting) {
                        matches = countMatches(posting, key, rowLo, rowHi - 1);
                    } else if (reader instanceof AbstractBitmapIndexReader bitmap) {
                        matches = bitmap.countMatchesInRange(key, rowLo, rowHi - 1, remainingBlockHops);
                        remainingBlockHops -= bitmap.getLastRangeCountBlockHops();
                    } else if (reader instanceof IndexFwdNullReader || reader instanceof IndexBwdNullReader) {
                        matches = key == 0 ? rowHi - rowLo : 0;
                    } else {
                        matches = -1;
                    }
                    if (matches < 0) {
                        sampledMatches = -1;
                        isIndexRead = isIndexForced;
                        return;
                    }
                    sampledMatches += matches;
                    // later partitions could dilute the share, so this may reject an index that would have won, never the
                    // reverse
                    if (!isIndexForced && partitions < ESTIMATE_PARTITION_COUNT && sampledMatches > sampledRows / divisor) {
                        isIndexRead = false;
                        return;
                    }
                }
                countedFrames.add(partition);
                countedFrames.add(rowLo);
                countedFrames.add(rowHi);
                countedFrames.add(sampledMatches - earlierMatches);
                if (isParquet && sampledMatches > earlierMatches) {
                    parquetRows += rowHi - rowLo;
                }
                if (isBrief) {
                    return;
                }
            }
            rowBound = sampledMatches;
        } finally {
            cursor.toTop();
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
     * Whether the LIMIT over the read ends it within a batch of rows, those it skips included.
     */
    private boolean isBrief(TablePageFrameCursor cursor, SqlExecutionContext executionContext) throws SqlException {
        if (limit == null) {
            return false;
        }
        limit.init(cursor, executionContext);
        final LimitBounds.Values bounds = limit.getValues();
        return bounds.isFirstN() && BatchRuntime.isSmall(bounds.getHi());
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
        final int slot = partition * BitmapSnapshot.SIZE;
        if (frozenPostingReaders.getQuiet(partition) != null || BitmapSnapshot.isPublished(snapshots, slot)) {
            return true;
        }
        final IndexReader reader = indexReader(frame);
        if (reader instanceof AbstractPostingIndexReader posting) {
            if (isUsingHeapLatest) {
                posting.prepareForDetachedReads(heapKeys, heapKeyCount, requiredIncludes);
            } else {
                posting.prepareForDetachedReads(keys, requiredIncludes);
            }
            frozenPostingReaders.extendAndSet(partition, posting);
            posting.setFrozen(true);
        } else if (reader instanceof AbstractBitmapIndexReader bitmap) {
            if (isUsingHeapLatest) {
                return false;
            }
            BitmapSnapshot.publish(bitmap, snapshots, slot);
        } else if (reader instanceof IndexFwdNullReader || reader instanceof IndexBwdNullReader) {
            if (isUsingHeapLatest) {
                // Null reader on a posting-indexed table: handle in Java via readNow without native bitmap snapshot
                return false;
            }
            BitmapSnapshot.publish(null, snapshots, slot);
        } else {
            return false;
        }
        return true;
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
