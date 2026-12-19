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

import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.idx.AbstractBitmapIndexReader;
import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.cairo.idx.BitmapIndexFwdReader;
import io.questdb.cairo.idx.BitmapIndexUtils;
import io.questdb.cairo.idx.IndexBwdNullReader;
import io.questdb.cairo.idx.IndexFwdNullReader;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.idx.PostingIndexBwdReader;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.regex.SymbolKeySetProvider;
import io.questdb.griffin.engine.table.CoveringIndexRecordCursorFactory;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * The index read of a table scan over a SYMBOL column: the key set, resolved for each execution against the snapshot,
 * and the order it delivers. Keys are index keys, the symbol key plus one, with 0 for NULL. A frame is the unit of
 * work, or a frame of one key in key order, whose keys rank by their values. Where the order is that of the table and
 * the keys select a large share of the rows, a probe of the first frames decides to filter the frames by the key set
 * instead, which returns the same rows in the same order. A latest read delivers, for each frame from the newest, the
 * latest candidate of each key that no newer frame has found, which ends the read once every key is found.
 */
final class IndexScan implements QuietCloseable {
    static final int KEYS_ALL = 0;
    private static final int BOUND_KEY = 5;
    static final int KEYS_EXCLUDED = 1;
    static final int KEYS_PATTERN = 2;
    static final int KEYS_SUBQUERY = 3;
    static final int KEYS_VALUES = 4;
    private static final int ESTIMATE_FRAME_COUNT = 8;
    private static final int MAX_ESTIMATE_PROBES = 256;
    private static final int MULTI_KEY_SHARE_DIVISOR = 20;
    private static final int SINGLE_KEY_SHARE_DIVISOR = 4;
    // key base address, key limit, value base address, value size, values per block less one, column top
    private static final int SNAPSHOT_SIZE = 6;
    private final @Nullable int[] coveringMapping;
    private final @Nullable int[] requiredIncludes;
    private final AtomicInteger foundCount = new AtomicInteger();
    // the serial of the newest frame that found the key of each position of a latest read, or Integer.MAX_VALUE
    private final DirectIntList foundSerials = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final ObjList<AbstractPostingIndexReader> frozenPostingReaders = new ObjList<>();
    private final boolean isCoveringForced;
    private final boolean isKeyOrder;
    private final boolean isLatest;
    private final boolean isNegated;
    private final boolean isRankDescending;
    private final boolean isRowBackward;
    private final DirectLongList keyBits = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final int keyColumnIndex;
    private final IntList keys = new IntList();
    private final int kind;
    private final @Nullable Function pattern;
    private final LongList snapshots = new LongList();
    private final IntList sortedKeys = new IntList();
    private final @Nullable KeySubquery subquery;
    private final ObjList<Function> values;
    private boolean isIndexRead;
    private long sampledMatches;
    private long sampledRows;
    private @Nullable IntList latestKeyOrder;
    private int keyBitCount;
    private int keyRank;

    /**
     * Owns {@code values}, {@code pattern} and {@code subquery}, the sources of the keys of {@code kind}: the key
     * values or the excluded ones, the pattern that matches them, of its negation when {@code isNegated}, and the
     * sub-query whose first column holds them. {@code isLatest}: a latest read, which reads backward.
     */
    IndexScan(int keyColumnIndex, boolean isCoveringForced, @Nullable int[] coveringMapping, int kind, ObjList<Function> values, @Nullable Function pattern, boolean isNegated,
              @Nullable KeySubquery subquery, boolean isKeyOrder, boolean isRankDescending, boolean isRowBackward, boolean isLatest) {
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
    }

    /** The preceding rows of one partition key, already resolved against the applied-base snapshot. */
    static IndexScan backwardKey(int columnIndex, int symbolKey) {
        final IndexScan index = new IndexScan(columnIndex, false, null, BOUND_KEY, new ObjList<>(0), null,
                false, null, false, false, true, false);
        index.keys.add(TableUtils.toIndexKey(symbolKey));
        index.isIndexRead = true;
        return index;
    }

    @Override
    public void close() {
        release();
        Misc.freeObjList(values);
        Misc.free(pattern);
        Misc.free(subquery);
        Misc.free(keyBits);
        Misc.free(foundSerials);
    }

    /**
     * Hands the unit of {@code frame}, which {@code target} has just claimed, to {@code target}: the keys to read and
     * the partition's published bitmap or frozen posting reader, or rows read here when a cursor needs a single owner.
     */
    void claim(PageFrame frame, MorselSource target, @Nullable IndexReader coveredReader) {
        if (kind == BOUND_KEY) {
            final IndexReader reader = frame.getIndexReader(keyColumnIndex, IndexReader.DIR_BACKWARD);
            target.ofKeyCursor(reader, keys.getQuick(0), frame.getIndexRowLo());
            return;
        }
        final int partition = frame.getPartitionIndex();
        final AbstractPostingIndexReader frozen = frozenPostingReaders.getQuiet(partition);
        final int keyLo = isKeyOrder ? keyRank : 0;
        final int keyHi = isKeyOrder ? keyRank + 1 : keys.size();
        if (frozen != null) {
            assert coveredReader == null || coveredReader == frozen;
            target.ofPosting(frozen, keys, keyLo, keyHi, frame.getIndexRowLo(), coveredReader != null ? requiredIncludes : null, isLatest ? this : null);
            return;
        }
        assert coveredReader == null;
        if (isLatest) {
            claimLatest(frame, target);
            return;
        }
        if (!isIndexRead) {
            target.ofKeyFilter(keyColumnIndex, keyBits.getAddress(), keyBitCount);
            return;
        }
        final int slot = partition * SNAPSHOT_SIZE;
        if (slot < snapshots.size() && snapshots.getQuick(slot) != 0) {
            target.ofBitmap(snapshots, slot, keys, keyLo, keyHi, frame.getIndexRowLo());
            return;
        }
        final IndexReader reader = frame.getIndexReader(keyColumnIndex, isRowBackward ? IndexReader.DIR_BACKWARD : IndexReader.DIR_FORWARD);
        if (reader instanceof AbstractBitmapIndexReader bitmap) {
            publish(bitmap, slot);
            target.ofBitmap(snapshots, slot, keys, keyLo, keyHi, frame.getIndexRowLo());
        } else if (reader instanceof AbstractPostingIndexReader posting) {
            freezePosting(partition, posting, null);
            target.ofPosting(posting, keys, keyLo, keyHi, frame.getIndexRowLo(), null, null);
        } else if (reader instanceof IndexFwdNullReader || reader instanceof IndexBwdNullReader) {
            target.ofImplicitNulls(keys, keyLo, keyHi, null);
        } else {
            target.readRows(reader, keys, keyLo, keyHi, frame.getIndexRowLo());
        }
    }

    /**
     * Records that the frame of {@code serial} found the key at {@code position} of a latest read, which frames older
     * than it then no longer read.
     */
    void found(int position, int serial) {
        final long address = foundSerials.getAddress() + ((long) position << 2);
        while (true) {
            final int current = Unsafe.getIntVolatile(null, address);
            if (current <= serial) {
                return;
            }
            if (Unsafe.cas(null, address, current, serial)) {
                if (current == Integer.MAX_VALUE) {
                    foundCount.incrementAndGet();
                }
                return;
            }
        }
    }

    /**
     * Whether a latest read has found every key, so that no older frame can add one.
     */
    boolean isComplete() {
        return isLatest && foundCount.get() == keys.size();
    }

    @Nullable IndexReader coveringReader(PageFrame frame) {
        if (requiredIncludes != null) {
            final int partition = frame.getPartitionIndex();
            AbstractPostingIndexReader frozen = frozenPostingReaders.getQuiet(partition);
            if (frozen == null) {
                final IndexReader reader = frame.getIndexReader(keyColumnIndex, isRowBackward ? IndexReader.DIR_BACKWARD : IndexReader.DIR_FORWARD);
                if (!(reader instanceof AbstractPostingIndexReader posting)) {
                    return null;
                }
                frozen = posting;
                freezePosting(partition, frozen, requiredIncludes);
            }
            return (!hasKey(0) || frozen.getColumnTop() <= frame.getIndexRowLo()) && frozen.hasPreparedCoveringColumns(requiredIncludes)
                    ? frozen : null;
        }
        return null;
    }

    @Nullable int[] getCoveringMapping() {
        return coveringMapping;
    }

    boolean isEmpty() {
        return keys.size() == 0;
    }

    /**
     * Whether a frame newer than the one of {@code serial} found the key at {@code position} of a latest read.
     */
    boolean isFoundBefore(int position, int serial) {
        return Unsafe.getIntVolatile(null, foundSerials.getAddress() + ((long) position << 2)) < serial;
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

    boolean requiresWholeNativeFrame() {
        return isLatest || kind == BOUND_KEY;
    }

    boolean isIndexRead() {
        return isIndexRead;
    }

    /**
     * Whether a unit delivers its rows from the last to the first.
     */
    boolean isRowBackward() {
        return isRowBackward;
    }

    boolean isLatest() {
        return isLatest;
    }

    void rewind() {
        assert !isLatest;
        keyRank = 0;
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
        snapshots.clear();
        keyRank = 0;
        final StaticSymbolTable symbols = cursor.getSymbolTable(keyColumnIndex);
        final int symbolCount = symbols.getSymbolCount();
        keyBitCount = symbolCount + 1;
        keyBits.setMemoryTracker(executionContext.getMemoryTracker());
        clearBits(keyBits, keyBitCount);
        if (latestKeyOrder != null) {
            latestKeyOrder.clear();
        }
        switch (kind) {
            case KEYS_ALL -> {
                for (int key = 0; key < keyBitCount; key++) {
                    setKey(key);
                }
            }
            case KEYS_EXCLUDED -> {
                // planning reads the excluded keys in key order below the limit only, as a sort would cost less past it
                if (isKeyOrder && symbolCount > executionContext.getCairoEngine().getConfiguration().getMaxSymbolNotEqualsCount()) {
                    throw TableReferenceOutOfDateException.of(cursor.getTableReader().getTableToken());
                }
                for (int key = 1; key < keyBitCount; key++) {
                    setKey(key);
                }
                if (symbols.containsNullValue()) {
                    setKey(0);
                }
                for (int i = 0, n = values.size(); i < n; i++) {
                    final Function value = values.getQuick(i);
                    value.init(cursor, executionContext);
                    final int symbolKey = symbols.keyOf(value.getStrA(null));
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
                    for (int key = 1; key < keyBitCount; key++) {
                        setKey(key);
                    }
                    if (symbols.containsNullValue()) {
                        setKey(0);
                    }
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
                    final Function value = values.getQuick(i);
                    value.init(cursor, executionContext);
                    final int symbolKey = symbols.keyOf(value.getStrA(null));
                    if (symbolKey != SymbolTable.VALUE_NOT_FOUND) {
                        final int indexKey = TableUtils.toIndexKey(symbolKey);
                        if (latestKeyOrder != null && !hasKey(indexKey)) {
                            latestKeyOrder.add(symbolKey);
                        }
                        setKey(indexKey);
                    }
                }
            }
        }
        if ((isCoveringForced || latestKeyOrder != null) && hasKey(0)) {
            final boolean useBackup = CoveringIndexRecordCursorFactory.requiresNullKeyBackup(
                    cursor.getTableReader(), cursor.getColumnMapping().getColumnIndex(keyColumnIndex),
                    cursor.hasIntervalFilter() ? cursor.getIntervals() : null, isCoveringForced);
            if (useBackup) {
                assert latestKeyOrder != null;
                latestKeyOrder.clear();
            }
        }
        keys.clear();
        if (isKeyOrder) {
            if (hasKey(0)) {
                keys.add(0);
            }
            sortedKeys.clear();
            ((SymbolMapReader) symbols).copySortedKeysTo(sortedKeys);
            for (int i = 0, n = sortedKeys.size(); i < n; i++) {
                final int key = sortedKeys.getQuick(i) + 1;
                if (hasKey(key)) {
                    keys.add(key);
                }
            }
            if (isRankDescending) {
                keys.reverse();
            }
        } else {
            for (int key = 0; key < keyBitCount; key++) {
                if (hasKey(key)) {
                    keys.add(key);
                }
            }
        }
        if (isLatest) {
            foundSerials.setMemoryTracker(executionContext.getMemoryTracker());
            foundSerials.reopen();
            foundSerials.clear();
            for (int i = 0, n = keys.size(); i < n; i++) {
                foundSerials.add(Integer.MAX_VALUE);
            }
            foundCount.set(0);
        }
        isIndexRead = coveringMapping != null || isLatest || isKeyOrder || kind == KEYS_SUBQUERY || isIndexCheaper(cursor);
    }

    IntList trackLatestKeyOrder() {
        assert isLatest && kind == KEYS_VALUES && latestKeyOrder == null;
        latestKeyOrder = new IntList();
        return latestKeyOrder;
    }

    private void freezePosting(int partition, AbstractPostingIndexReader reader, @Nullable int[] requiredIncludes) {
        reader.prepareForDetachedReads(keys, requiredIncludes);
        frozenPostingReaders.extendAndSet(partition, reader);
        reader.setFrozen(true);
    }

    void release() {
        for (int i = 0, n = frozenPostingReaders.size(); i < n; i++) {
            final AbstractPostingIndexReader reader = frozenPostingReaders.getQuick(i);
            if (reader != null) {
                reader.setFrozen(false);
            }
        }
        frozenPostingReaders.clear();
        Misc.free(keyBits);
        Misc.free(foundSerials);
        snapshots.clear();
    }

    /**
     * Sizes {@code bits} to {@code bitCount} bits, all clear.
     */
    static void clearBits(DirectLongList bits, long bitCount) {
        final long words = (bitCount + 63) >>> 6;
        bits.clear();
        bits.ensureCapacity(words);
        bits.setPos(words);
        bits.zero();
    }

    static boolean hasBit(long address, long bit) {
        return (Unsafe.getLong(address + ((bit >>> 6) << 3)) & (1L << bit)) != 0;
    }

    static void setBit(long address, long bit) {
        final long wordAddress = address + ((bit >>> 6) << 3);
        Unsafe.putLong(wordAddress, Unsafe.getLong(wordAddress) | (1L << bit));
    }

    /**
     * Hands a latest read of {@code frame} to {@code target}: every key from the published bitmap index, read by the
     * driver, or from its frozen backward posting reader. Other readers require a single owner.
     */
    private void claimLatest(PageFrame frame, MorselSource target) {
        final int slot = frame.getPartitionIndex() * SNAPSHOT_SIZE;
        if (slot >= snapshots.size() || snapshots.getQuick(slot) == 0) {
            final IndexReader reader = frame.getIndexReader(keyColumnIndex, IndexReader.DIR_BACKWARD);
            if (reader instanceof PostingIndexBwdReader posting) {
                freezePosting(frame.getPartitionIndex(), posting, null);
                target.ofPosting(posting, keys, 0, keys.size(), frame.getIndexRowLo(), null, this);
                return;
            }
            if (reader instanceof IndexBwdNullReader) {
                target.ofImplicitNulls(keys, 0, keys.size(), this);
                return;
            }
            if (!(reader instanceof AbstractBitmapIndexReader bitmap)) {
                target.readLatest(reader, keys, frame.getIndexRowLo(), this);
                return;
            }
            publish(bitmap, slot);
        }
        target.ofLatestBitmap(snapshots, slot, keys, frame.getIndexRowLo(), this);
    }

    private void clearKey(int key) {
        final long address = keyBits.getAddress() + ((long) (key >>> 6) << 3);
        Unsafe.putLong(address, Unsafe.getLong(address) & ~(1L << key));
    }

    private boolean hasKey(int key) {
        return hasBit(keyBits.getAddress(), key);
    }

    /**
     * Counts the rows of the keys in the first frames, stopping each count once the index can no longer be cheaper.
     * Merging several keys costs more per row than reading one, so a single key keeps the index to a larger share.
     */
    private boolean isIndexCheaper(TablePageFrameCursor cursor) {
        sampledMatches = 0;
        sampledRows = 0;
        final int keyCount = keys.size();
        if (keyCount == 0) {
            return true;
        }
        if (keyCount > MAX_ESTIMATE_PROBES) {
            return false;
        }
        final long divisor = keyCount == 1 ? SINGLE_KEY_SHARE_DIVISOR : MULTI_KEY_SHARE_DIVISOR;

        int remainingBlockHops = MAX_ESTIMATE_PROBES;
        try {
            PageFrame frame;
            for (int i = 0; i < ESTIMATE_FRAME_COUNT && (frame = cursor.next()) != null; i++) {
                sampledRows += frame.getPartitionHi() - frame.getPartitionLo();
                final IndexReader reader = frame.getIndexReader(keyColumnIndex, IndexReader.DIR_FORWARD);
                final long rowLo = frame.getIndexRowLo();
                final long rowHi = frame.getIndexRowHi() - 1;
                for (int k = 0; k < keyCount; k++) {
                    final int key = keys.getQuick(k);
                    final long matches;
                    if (reader instanceof AbstractPostingIndexReader posting) {
                        final long max = posting.getEntryMaxValue();
                        matches = posting.estimateMatchesClamped(key, rowLo, rowHi, max < 0 ? rowHi : Math.min(rowHi, max));
                    } else if (reader instanceof BitmapIndexFwdReader bitmap) {
                        matches = bitmap.countMatchesInRange(key, rowLo, rowHi, remainingBlockHops);
                        remainingBlockHops -= bitmap.getLastRangeCountBlockHops();
                    } else if (reader instanceof IndexFwdNullReader absent) {
                        matches = absent.estimateMatches(key, rowLo, rowHi);
                    } else {
                        matches = -1;
                    }
                    if (matches < 0) {
                        sampledMatches = -1;
                        return false;
                    }
                    sampledMatches += matches;
                    // later frames could dilute the share, so this may reject an index that would have won, never the reverse
                    if (sampledMatches > sampledRows / divisor) {
                        return false;
                    }
                }
            }
            return true;
        } finally {
            cursor.toTop();
        }
    }

    /**
     * Publishes the memory of the bitmap index of a partition at {@code slot} of the snapshots.
     */
    private void publish(AbstractBitmapIndexReader bitmap, int slot) {
        if (snapshots.size() < slot + SNAPSHOT_SIZE) {
            snapshots.setAll(slot + SNAPSHOT_SIZE, 0);
        }
        final long columnTop = bitmap.getColumnTop();
        final long keyCount = bitmap.getKeyCount() - (columnTop > 0 ? 1 : 0);
        snapshots.setQuick(slot, bitmap.getKeyBaseAddress());
        snapshots.setQuick(slot + 1, Math.min(keyCount, (bitmap.getKeyMemorySize() - BitmapIndexUtils.KEY_FILE_RESERVED) / BitmapIndexUtils.KEY_ENTRY_SIZE));
        snapshots.setQuick(slot + 2, bitmap.getValueBaseAddress());
        snapshots.setQuick(slot + 3, bitmap.getValueMemorySize());
        snapshots.setQuick(slot + 4, bitmap.getValueBlockCapacity());
        snapshots.setQuick(slot + 5, columnTop);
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
        setBit(keyBits.getAddress(), key);
    }

}
