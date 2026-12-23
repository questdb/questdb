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

package io.questdb.cairo.mv;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.NativeMemoryBudget;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Per-view off-heap cache that maps base-table symbol keys directly to committed
 * materialized-view symbol keys across refreshes.
 * <p>
 * Owned by {@link MatViewState} and accessed strictly under {@link MatViewState}'s latch.
 * Each cached view column holds a growable 8-way set-associative off-heap LRU table
 * (64 bytes per set = 1 CPU cache line, 8 bytes per entry) keyed by the base table's
 * integer symbol ID and storing only committed view symbol IDs strictly below the writer's
 * {@code initialSymbolCount} watermark. Any base or view dictionary identity change
 * (different table id, table dir, column name, column name txn, truncate version, or
 * shrunken base symbol count) clears and reinitializes that column's cache.
 * <p>
 * Native allocations are view-lived (not charged to per-refresh {@code MemoryTracker}),
 * start lazily on first insert, and are bounded by both a per-column byte cap and a
 * shared global {@link NativeMemoryBudget}. Once either cap or OS/RSS OOM is reached,
 * the table stops growing and evicts least-recently-used entries in place per 8-way set.
 * Memory is released back to the global budget when {@link MatViewState} closes,
 * invalidates, or stops translating a view column.
 */
public final class MatViewSymbolTranslationCache implements QuietCloseable {
    static final long DEFAULT_COLUMN_MAX_BYTES = 64L * Numbers.SIZE_1MB;
    private static final Log LOG = LogFactory.getLog(MatViewSymbolTranslationCache.class);
    private final DirectString baseValueView = new DirectString();
    private final ObjList<ColumnCache> columnCaches = new ObjList<>();
    private final long columnMaxBytes;
    private final @Nullable NativeMemoryBudget globalBudget;
    private long hits;
    private long misses;
    private long resets;

    public MatViewSymbolTranslationCache() {
        this(null, DEFAULT_COLUMN_MAX_BYTES);
    }

    public MatViewSymbolTranslationCache(@Nullable NativeMemoryBudget globalBudget, long columnMaxBytes) {
        this.globalBudget = globalBudget;
        this.columnMaxBytes = Math.max(0, columnMaxBytes);
    }

    @Override
    public void close() {
        Misc.freeObjListAndClear(columnCaches);
    }

    @TestOnly
    public long getAllocatedBytes() {
        long total = 0;
        for (int i = 0, n = columnCaches.size(); i < n; i++) {
            final ColumnCache cache = columnCaches.getQuick(i);
            if (cache != null) {
                total += cache.getAllocatedBytes();
            }
        }
        return total;
    }

    @TestOnly
    public long getAllocatedBytes(int viewColumnIndex) {
        if (viewColumnIndex < 0 || viewColumnIndex >= columnCaches.size()) {
            return 0;
        }
        final ColumnCache cache = columnCaches.getQuick(viewColumnIndex);
        return cache != null ? cache.getAllocatedBytes() : 0;
    }

    @TestOnly
    public int getCachedSymbolCount(int viewColumnIndex) {
        if (viewColumnIndex < 0 || viewColumnIndex >= columnCaches.size()) {
            return 0;
        }
        final ColumnCache cache = columnCaches.getQuick(viewColumnIndex);
        return cache != null ? cache.size() : 0;
    }

    @TestOnly
    public long getEvictionCount() {
        long total = 0;
        for (int i = 0, n = columnCaches.size(); i < n; i++) {
            final ColumnCache cache = columnCaches.getQuick(i);
            if (cache != null) {
                total += cache.getEvictionCount();
            }
        }
        return total;
    }

    @TestOnly
    public long getHitCount() {
        return hits;
    }

    @TestOnly
    public long getMissCount() {
        return misses;
    }

    @TestOnly
    public long getResetCount() {
        return resets;
    }

    @TestOnly
    public void resetStats() {
        hits = 0;
        misses = 0;
        resets = 0;
        for (int i = 0, n = columnCaches.size(); i < n; i++) {
            final ColumnCache cache = columnCaches.getQuick(i);
            if (cache != null) {
                cache.resetEvictionCount();
            }
        }
    }

    private static boolean contains(int[] values, int target) {
        for (int value : values) {
            if (value == target) {
                return true;
            }
        }
        return false;
    }

    boolean hasColumnCaches() {
        return columnCaches.size() > 0;
    }

    boolean isEnabled() {
        return columnMaxBytes >= ColumnCache.SET_BYTES
                && (globalBudget == null || globalBudget.getLimit() >= ColumnCache.SET_BYTES);
    }

    ColumnCache prepareColumn(
            int viewWriterColIndex,
            SymbolMapReaderImpl baseReader,
            WalWriter walWriter
    ) {
        ColumnCache cache = viewWriterColIndex < columnCaches.size() ? columnCaches.getQuick(viewWriterColIndex) : null;
        if (cache == null) {
            cache = new ColumnCache(globalBudget, columnMaxBytes);
            columnCaches.extendAndSet(viewWriterColIndex, cache);
        }
        if (cache.prepare(baseReader, walWriter, viewWriterColIndex)) {
            resets++;
        }
        return cache;
    }

    void pruneUnusedColumns(int[] activeViewWriterCols) {
        for (int i = 0, n = columnCaches.size(); i < n; i++) {
            final ColumnCache cache = columnCaches.getQuick(i);
            if (cache != null && !contains(activeViewWriterCols, i)) {
                cache.close();
                columnCaches.setQuick(i, null);
            }
        }
    }

    void recordHit() {
        hits++;
    }

    void translateAndPutSlow(
            SymbolMapReaderImpl baseReader,
            int baseKey,
            WalWriter walWriter,
            int viewWriterColIndex,
            int viewInitialSymbolCount,
            ColumnCache colCache
    ) {
        misses++;
        final CharSequence value = baseReader.valueOf(baseKey, baseValueView);
        final int viewKey = walWriter.putSymResolved(viewWriterColIndex, value);
        if (viewKey >= 0 && viewKey < viewInitialSymbolCount) {
            colCache.put(baseKey, viewKey);
        }
    }

    /**
     * Growable 8-way set-associative off-heap LRU cache for one translated SYMBOL column.
     * <p>
     * Each 64-byte set holds 8 packed {@code long} entries ({@code ((long) baseKey << 32) | (~viewKey & 0xFFFFFFFFL)}).
     * Because {@code ~viewKey} is always negative (non-zero) for {@code viewKey >= 0}, {@code 0L} uniquely marks
     * an empty slot. Occupied slots stay packed at {@code 0..count-1} in MRU-to-LRU order, so lookups stop at the
     * first empty slot and evictions overwrite slot {@code WAYS - 1}.
     */
    static final class ColumnCache implements QuietCloseable {
        static final int NO_ENTRY_VALUE = -1;
        static final int SET_BYTES_SHIFT = 6;
        static final int SET_BYTES = 1 << SET_BYTES_SHIFT;
        // Full-set puts to skip before re-checking the global budget / RSS limit after growth stops.
        private static final int GROWTH_RETRY_INTERVAL = 4_096;
        // 32 sets * 64 bytes = 2 KB (256 entries) initial allocation.
        private static final int INITIAL_SETS = 32;
        private static final long KEY_MASK = 0xFFFF_FFFF_0000_0000L;
        // 2^27 sets = 8 GiB max per column (1B entries), avoiding int/long overflow in shifts.
        private static final int MAX_SETS = 1 << 27;
        private static final int WAYS = 8;

        private final StringSink baseColumnName = new StringSink();
        private final Utf8StringSink baseTableDir = new Utf8StringSink();
        private final @Nullable NativeMemoryBudget globalBudget;
        private final int maxSets;
        private final StringSink viewColumnName = new StringSink();
        private long allocatedBytes;
        private long baseColumnNameTxn = TableUtils.COLUMN_NAME_TXN_NONE;
        private int baseTableId = -1;
        private long baseTruncateVersion = -1;
        private long evictions;
        private int growthRetryCountdown;
        private boolean hasLoggedGrowthStopped;
        private boolean isInitialized;
        private int maxCachedBaseKey = -1;
        private int numSets;
        private int setMask;
        private int size;
        private long tablePtr;
        private long viewSymbolTableNameTxn = TableUtils.COLUMN_NAME_TXN_NONE;

        ColumnCache(@Nullable NativeMemoryBudget globalBudget, long columnMaxBytes) {
            this.globalBudget = globalBudget;
            this.maxSets = clampSets(columnMaxBytes);
        }

        @Override
        public void close() {
            freeTable();
            growthRetryCountdown = 0;
            hasLoggedGrowthStopped = false;
            isInitialized = false;
            maxCachedBaseKey = -1;
        }

        private static int clampSets(long maxBytes) {
            if (maxBytes < SET_BYTES) {
                return 0;
            }
            final long sets = maxBytes >>> SET_BYTES_SHIFT;
            final long pow2 = Long.highestOneBit(sets);
            return (int) Math.min(pow2, MAX_SETS);
        }

        private static long encodeEntry(int baseKey, int viewKey) {
            return ((long) baseKey << 32) | (~viewKey & 0xFFFF_FFFFL);
        }

        // Murmur3 32-bit finalizer: mixes sequential and strided symbol keys uniformly across sets.
        private static int hashKey(int key) {
            int h = key;
            h ^= h >>> 16;
            h *= 0x85EB_CA6B;
            h ^= h >>> 13;
            h *= 0xC2B2_AE35;
            h ^= h >>> 16;
            return h;
        }

        private static void promoteSlot(long setAddr, int slot, long entry) {
            for (int j = slot; j > 0; j--) {
                Unsafe.getUnsafe().putLong(
                        setAddr + ((long) j << 3),
                        Unsafe.getUnsafe().getLong(setAddr + ((long) (j - 1) << 3))
                );
            }
            Unsafe.getUnsafe().putLong(setAddr, entry);
        }

        int get(int baseKey) {
            assert baseKey >= 0;
            if (tablePtr == 0) {
                return NO_ENTRY_VALUE;
            }
            final long setAddr = tablePtr + ((long) (hashKey(baseKey) & setMask) << SET_BYTES_SHIFT);
            final long keyPrefix = (long) baseKey << 32;
            for (int i = 0; i < WAYS; i++) {
                final long entry = Unsafe.getUnsafe().getLong(setAddr + ((long) i << 3));
                if (entry == 0) {
                    return NO_ENTRY_VALUE;
                }
                if ((entry & KEY_MASK) == keyPrefix) {
                    if (i > 0) {
                        promoteSlot(setAddr, i, entry);
                    }
                    return ~(int) entry;
                }
            }
            return NO_ENTRY_VALUE;
        }

        long getAllocatedBytes() {
            return allocatedBytes;
        }

        long getEvictionCount() {
            return evictions;
        }

        boolean prepare(SymbolMapReaderImpl baseReader, WalWriter walWriter, int viewWriterColIndex) {
            final int currentBaseTableId = baseReader.getTableId();
            final Utf8Sequence currentBaseDir = baseReader.getTableDir();
            final CharSequence currentBaseCol = baseReader.getColumnName();
            final long currentBaseTxn = baseReader.getColumnNameTxn();
            final long currentBaseTrunc = baseReader.getTruncateVersion();
            final int currentBaseCount = baseReader.getSymbolCount();

            final CharSequence currentViewCol = walWriter.getMetadata().getColumnName(viewWriterColIndex);
            final long currentViewTxn = walWriter.getSymbolTableNameTxn(viewWriterColIndex);

            if (isInitialized
                    && baseTableId == currentBaseTableId
                    && baseColumnNameTxn == currentBaseTxn
                    && baseTruncateVersion == currentBaseTrunc
                    && viewSymbolTableNameTxn == currentViewTxn
                    && currentBaseCount > maxCachedBaseKey
                    && Utf8s.equals(baseTableDir, currentBaseDir)
                    && Chars.equals(baseColumnName, currentBaseCol)
                    && Chars.equals(viewColumnName, currentViewCol)) {
                return false;
            }

            final boolean wasInitialized = isInitialized;
            freeTable();
            baseTableId = currentBaseTableId;
            baseTableDir.clear();
            baseTableDir.put(currentBaseDir);
            baseColumnName.clear();
            baseColumnName.put(currentBaseCol);
            baseColumnNameTxn = currentBaseTxn;
            baseTruncateVersion = currentBaseTrunc;

            viewColumnName.clear();
            viewColumnName.put(currentViewCol);
            viewSymbolTableNameTxn = currentViewTxn;

            growthRetryCountdown = 0;
            hasLoggedGrowthStopped = false;
            maxCachedBaseKey = -1;
            isInitialized = true;
            return wasInitialized;
        }

        void put(int baseKey, int viewKey) {
            assert baseKey >= 0 && viewKey >= 0;
            if (tablePtr == 0 && !tryAllocateInitialTable()) {
                return;
            }
            final long newEntry = encodeEntry(baseKey, viewKey);
            final long keyPrefix = (long) baseKey << 32;
            long setAddr = tablePtr + ((long) (hashKey(baseKey) & setMask) << SET_BYTES_SHIFT);

            for (int i = 0; i < WAYS; i++) {
                final long entry = Unsafe.getUnsafe().getLong(setAddr + ((long) i << 3));
                if (entry == 0) {
                    promoteSlot(setAddr, i, newEntry);
                    size++;
                    if (baseKey > maxCachedBaseKey) {
                        maxCachedBaseKey = baseKey;
                    }
                    return;
                }
                if ((entry & KEY_MASK) == keyPrefix) {
                    promoteSlot(setAddr, i, newEntry);
                    return;
                }
            }

            // All 8 ways in this set are occupied. Double the table while under both caps.
            while (tryGrow()) {
                setAddr = tablePtr + ((long) (hashKey(baseKey) & setMask) << SET_BYTES_SHIFT);
                for (int i = 0; i < WAYS; i++) {
                    final long entry = Unsafe.getUnsafe().getLong(setAddr + ((long) i << 3));
                    if (entry == 0) {
                        promoteSlot(setAddr, i, newEntry);
                        size++;
                        if (baseKey > maxCachedBaseKey) {
                            maxCachedBaseKey = baseKey;
                        }
                        return;
                    }
                }
            }

            // At cap (column limit, global budget, or OOM): evict LRU slot (WAYS - 1).
            promoteSlot(setAddr, WAYS - 1, newEntry);
            evictions++;
            if (baseKey > maxCachedBaseKey) {
                maxCachedBaseKey = baseKey;
            }
        }

        void resetEvictionCount() {
            evictions = 0;
        }

        int size() {
            return size;
        }

        private boolean checkGrowthRetryReady() {
            if (growthRetryCountdown > 0) {
                growthRetryCountdown--;
                return false;
            }
            return true;
        }

        private void freeTable() {
            if (tablePtr != 0) {
                Unsafe.free(tablePtr, allocatedBytes, MemoryTag.NATIVE_SYMBOL_CACHE);
                if (globalBudget != null) {
                    globalBudget.release(allocatedBytes);
                }
                tablePtr = 0;
                numSets = 0;
                setMask = 0;
                allocatedBytes = 0;
            }
            size = 0;
        }

        private int getEffectiveMaxSets() {
            if (globalBudget == null) {
                return maxSets;
            }
            return Math.min(maxSets, clampSets(globalBudget.getLimit()));
        }

        private void onGrowthStopped(String reason) {
            growthRetryCountdown = GROWTH_RETRY_INTERVAL;
            if (!hasLoggedGrowthStopped) {
                hasLoggedGrowthStopped = true;
                final long budgetUsed = globalBudget != null ? globalBudget.getUsedBytes() : 0;
                final long budgetLimit = globalBudget != null ? globalBudget.getLimit() : 0;
                LOG.info().$("materialized view symbol translation cache stopped growing [column=")
                        .$safe(viewColumnName)
                        .$(", reason=").$(reason)
                        .$(", size=").$(size)
                        .$(", allocatedBytes=").$(allocatedBytes)
                        .$(", budgetUsed=").$(budgetUsed)
                        .$(", budgetLimit=").$(budgetLimit).I$();
            }
        }

        private void rehashInto(long newPtr, int newNumSets) {
            final int oldNumSets = numSets;
            assert newNumSets == (oldNumSets << 1);
            for (int s = 0; s < oldNumSets; s++) {
                final long oldSetAddr = tablePtr + ((long) s << SET_BYTES_SHIFT);
                final long newLoAddr = newPtr + ((long) s << SET_BYTES_SHIFT);
                final long newHiAddr = newPtr + ((long) (s + oldNumSets) << SET_BYTES_SHIFT);
                int loCount = 0;
                int hiCount = 0;
                for (int i = 0; i < WAYS; i++) {
                    final long entry = Unsafe.getUnsafe().getLong(oldSetAddr + ((long) i << 3));
                    if (entry == 0) {
                        break;
                    }
                    final int baseKey = (int) (entry >>> 32);
                    if ((hashKey(baseKey) & oldNumSets) == 0) {
                        Unsafe.getUnsafe().putLong(newLoAddr + ((long) loCount++ << 3), entry);
                    } else {
                        Unsafe.getUnsafe().putLong(newHiAddr + ((long) hiCount++ << 3), entry);
                    }
                }
            }
        }

        private boolean tryAllocateInitialTable() {
            final int effectiveMaxSets = getEffectiveMaxSets();
            if (effectiveMaxSets <= 0) {
                return false;
            }
            final int initialSets = Math.min(INITIAL_SETS, effectiveMaxSets);
            final long bytes = (long) initialSets << SET_BYTES_SHIFT;
            if (!checkGrowthRetryReady()) {
                return false;
            }
            if (globalBudget != null && !globalBudget.tryReserve(bytes)) {
                onGrowthStopped("budget");
                return false;
            }
            final long ptr;
            try {
                ptr = Unsafe.calloc(bytes, MemoryTag.NATIVE_SYMBOL_CACHE);
            } catch (Throwable th) {
                if (globalBudget != null) {
                    globalBudget.release(bytes);
                }
                if (th instanceof CairoException e && CairoException.isCairoOomError(e)) {
                    onGrowthStopped("oom");
                    return false;
                }
                throw th;
            }
            tablePtr = ptr;
            numSets = initialSets;
            setMask = initialSets - 1;
            allocatedBytes = bytes;
            hasLoggedGrowthStopped = false;
            return true;
        }

        private boolean tryGrow() {
            final int effectiveMaxSets = getEffectiveMaxSets();
            if (numSets >= effectiveMaxSets) {
                return false;
            }
            final int newNumSets = numSets << 1;
            final long newBytes = (long) newNumSets << SET_BYTES_SHIFT;
            final long deltaBytes = newBytes - allocatedBytes;
            if (!checkGrowthRetryReady()) {
                return false;
            }
            if (globalBudget != null && !globalBudget.tryReserve(deltaBytes)) {
                onGrowthStopped("budget");
                return false;
            }
            final long newPtr;
            try {
                newPtr = Unsafe.calloc(newBytes, MemoryTag.NATIVE_SYMBOL_CACHE);
            } catch (Throwable th) {
                if (globalBudget != null) {
                    globalBudget.release(deltaBytes);
                }
                if (th instanceof CairoException e && CairoException.isCairoOomError(e)) {
                    onGrowthStopped("oom");
                    return false;
                }
                throw th;
            }
            rehashInto(newPtr, newNumSets);
            Unsafe.free(tablePtr, allocatedBytes, MemoryTag.NATIVE_SYMBOL_CACHE);
            tablePtr = newPtr;
            numSets = newNumSets;
            setMask = newNumSets - 1;
            allocatedBytes = newBytes;
            hasLoggedGrowthStopped = false;
            return true;
        }
    }
}
