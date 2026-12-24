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
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.Hash;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.NativeMemoryBudget;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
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
 * Each cached view column holds a growable 32-way set-associative off-heap table
 * (256 bytes per bucket, 8 bytes per entry) placed by the top bits of
 * {@link Hash#hashInt64(int)} to match {@code StreamGroupByMap}'s shard iteration order.
 * Keys map base symbol IDs to committed view symbol IDs strictly below the writer's
 * {@code initialSymbolCount} watermark. Any base or view dictionary identity change
 * (different table id, table dir, column name, column name txn, base data version, or
 * shrunken base symbol count) clears and reinitializes that column's cache. The base data
 * version moves on a TRUNCATE that removes rows or symbol values and on FORCE DROP PARTITION
 * of every remaining partition. DROP, DETACH and ATTACH PARTITION and TTL eviction otherwise
 * keep every base symbol key and leave the data version, and the cache, as they are.
 * <p>
 * Native allocations are view-lived (not charged to per-refresh {@code MemoryTracker}),
 * start lazily on first insert, grow in place via {@link Unsafe#realloc} driven by a
 * committed-admission countdown so collision pressure still triggers growth, and are
 * bounded by both a per-column byte cap and a shared global {@link NativeMemoryBudget}.
 * Hits in the younger half of a bucket ({@code 0..15}) are read-only; hits in the older
 * half ({@code 16..31}) promote to the front, and full buckets evict a pseudo-random slot
 * from the older half to avoid cyclic scan lockstep on rotating working sets. If even
 * initial allocation cannot obtain budget, misses fall back to
 * {@link TableWriter.Row#putSym(int, CharSequence)} so {@link WalWriter}'s per-transaction
 * symbol map still deduplicates repeated symbols. Memory is released back to the global
 * budget when {@link MatViewState} closes, invalidates, or stops translating a view column.
 */
public final class MatViewSymbolTranslationCache implements QuietCloseable {
    static final long DEFAULT_COLUMN_MAX_BYTES = 64L * Numbers.SIZE_1MB;
    private static final Log LOG = LogFactory.getLog(MatViewSymbolTranslationCache.class);
    private long closedHits;
    private final ObjList<ColumnCache> columnCaches = new ObjList<>();
    private final long columnMaxBytes;
    private final @Nullable NativeMemoryBudget globalBudget;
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
        long total = closedHits;
        for (int i = 0, n = columnCaches.size(); i < n; i++) {
            final ColumnCache cache = columnCaches.getQuick(i);
            if (cache != null) {
                total += cache.getHitCount();
            }
        }
        return total;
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
        closedHits = 0;
        misses = 0;
        resets = 0;
        for (int i = 0, n = columnCaches.size(); i < n; i++) {
            final ColumnCache cache = columnCaches.getQuick(i);
            if (cache != null) {
                cache.resetStats();
            }
        }
    }

    void closeColumn(int viewWriterColIndex) {
        if (viewWriterColIndex >= 0 && viewWriterColIndex < columnCaches.size()) {
            final ColumnCache cache = columnCaches.getQuick(viewWriterColIndex);
            if (cache != null) {
                closedHits += cache.getHitCount();
                cache.close();
                columnCaches.setQuick(viewWriterColIndex, null);
            }
        }
    }

    boolean hasColumnCaches() {
        return columnCaches.size() > 0;
    }

    boolean isEnabled() {
        return columnMaxBytes >= ColumnCache.BUCKET_BYTES
                && (globalBudget == null || globalBudget.getLimit() >= ColumnCache.BUCKET_BYTES);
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

    void pruneUnusedColumns(IntList activeViewWriterCols) {
        for (int i = 0, n = columnCaches.size(); i < n; i++) {
            final ColumnCache cache = columnCaches.getQuick(i);
            if (cache != null && !contains(activeViewWriterCols, i)) {
                closedHits += cache.getHitCount();
                cache.close();
                columnCaches.setQuick(i, null);
            }
        }
    }

    void translateAndPutSlow(
            SymbolMapReaderImpl baseReader,
            int baseKey,
            long hash,
            WalWriter walWriter,
            TableWriter.Row row,
            int viewWriterColIndex,
            int viewInitialSymbolCount,
            ColumnCache colCache,
            DirectString baseValueView
    ) {
        misses++;
        final CharSequence value = baseReader.valueOf(baseKey, baseValueView);
        if (!colCache.ensureAllocated()) {
            // Budget or OOM prevented allocating even the initial table: use Row.putSym() so
            // WalWriter's per-transaction symbolMaps still deduplicates repeated symbols within this batch.
            row.putSym(viewWriterColIndex, value);
            return;
        }
        final int viewKey = walWriter.putSymResolved(viewWriterColIndex, value);
        if (viewKey >= 0 && viewKey < viewInitialSymbolCount) {
            colCache.put(baseKey, viewKey, hash);
        }
    }

    private static boolean contains(IntList values, int target) {
        for (int i = 0, n = values.size(); i < n; i++) {
            if (values.getQuick(i) == target) {
                return true;
            }
        }
        return false;
    }

    /**
     * Growable 32-way set-associative off-heap cache for one translated SYMBOL column.
     * <p>
     * Each 256-byte bucket holds 32 packed {@code long} entries
     * ({@code ((long) baseKey << 32) | (~viewKey & 0xFFFFFFFFL)}).
     * Because {@code ~viewKey} is always negative (non-zero) for {@code viewKey >= 0}, {@code 0L} uniquely marks
     * an empty slot. Occupied slots stay packed at {@code 0..count-1}, so lookups stop at the first empty slot.
     * Buckets are indexed by the top bits of {@link Hash#hashInt64(int)} so shards produced by
     * {@code StreamGroupByMap} stay localized to contiguous sub-regions of the table.
     */
    static final class ColumnCache implements QuietCloseable {
        static final int GROWTH_RETRY_INTERVAL = 4_096;
        static final int NO_ENTRY_VALUE = -1;
        static final int WAYS_SHIFT = 5;
        static final int WAYS = 1 << WAYS_SHIFT;
        static final int BUCKET_BYTES_SHIFT = WAYS_SHIFT + 3;
        static final int BUCKET_BYTES = 1 << BUCKET_BYTES_SHIFT;
        // Slots [0..15] form the protected younger half (read-only hits); slots [16..31] are the eviction zone.
        private static final int EVICT_START = WAYS >>> 1;
        private static final int EVICT_MASK = (WAYS - EVICT_START) - 1;
        // 8 buckets * 256 bytes = 2 KiB (256 entries) initial allocation.
        private static final int INITIAL_BUCKETS = 8;
        private static final long KEY_MASK = 0xFFFF_FFFF_0000_0000L;
        // 2^25 buckets = 8 GiB max per column (1B entries), avoiding int/long overflow in shifts.
        private static final int MAX_BUCKETS = 1 << 25;

        private final StringSink baseColumnName = new StringSink();
        private final Utf8StringSink baseTableDir = new Utf8StringSink();
        private final @Nullable NativeMemoryBudget globalBudget;
        private final int maxBuckets;
        private final StringSink viewColumnName = new StringSink();
        private long allocatedBytes;
        private long baseColumnNameTxn = TableUtils.COLUMN_NAME_TXN_NONE;
        private long baseDataVersion = -1;
        private int baseTableId = -1;
        private int bucketMask;
        private int bucketShift;
        private int effectiveMaxBuckets;
        private int evictionHand;
        private long evictions;
        private int growthRetryCountdown;
        private boolean hasGrowthFailed;
        private boolean hasLoggedGrowthStopped;
        private long hits;
        private int insertsUntilGrowth;
        private boolean isInitialized;
        private int maxCachedBaseKey = -1;
        private int numBuckets;
        private int size;
        private long tablePtr;
        private long viewSymbolTableNameTxn = TableUtils.COLUMN_NAME_TXN_NONE;

        ColumnCache(@Nullable NativeMemoryBudget globalBudget, long columnMaxBytes) {
            this.globalBudget = globalBudget;
            this.maxBuckets = clampBuckets(columnMaxBytes);
            this.effectiveMaxBuckets = computeEffectiveMaxBuckets();
            this.bucketShift = computeBucketShift(effectiveMaxBuckets);
        }

        @Override
        public void close() {
            freeTable();
            growthRetryCountdown = 0;
            hasGrowthFailed = false;
            hasLoggedGrowthStopped = false;
            evictionHand = 0;
            isInitialized = false;
            maxCachedBaseKey = -1;
        }

        boolean ensureAllocated() {
            return tablePtr != 0 || tryAllocateInitialTable();
        }

        int get(int baseKey, long hash, int initialSymCount) {
            assert baseKey >= 0;
            final long ptr = tablePtr;
            if (ptr == 0) {
                return NO_ENTRY_VALUE;
            }
            final long bucketAddr = ptr + (((hash >>> bucketShift) & bucketMask) << BUCKET_BYTES_SHIFT);
            final long keyPrefix = (long) baseKey << 32;
            for (int i = 0; i < WAYS; i++) {
                final long entry = Unsafe.getUnsafe().getLong(bucketAddr + ((long) i << 3));
                if (entry == 0) {
                    return NO_ENTRY_VALUE;
                }
                if ((entry & KEY_MASK) == keyPrefix) {
                    final int viewKey = ~(int) entry;
                    if (viewKey < initialSymCount) {
                        if (i >= EVICT_START) {
                            promoteToFront(bucketAddr, i, entry);
                        }
                        return viewKey;
                    }
                    return NO_ENTRY_VALUE;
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

        long getHitCount() {
            return hits;
        }

        boolean prepare(SymbolMapReaderImpl baseReader, WalWriter walWriter, int viewWriterColIndex) {
            final int newEffectiveMaxBuckets = computeEffectiveMaxBuckets();
            final boolean isBudgetCapChanged = effectiveMaxBuckets != newEffectiveMaxBuckets;

            final int currentBaseTableId = baseReader.getTableId();
            final Utf8Sequence currentBaseDir = baseReader.getTableDir();
            final CharSequence currentBaseCol = baseReader.getColumnName();
            final long currentBaseTxn = baseReader.getColumnNameTxn();
            final long currentBaseDataVersion = baseReader.getDataVersion();
            final int currentBaseCount = baseReader.getSymbolCount();

            final CharSequence currentViewCol = walWriter.getMetadata().getColumnName(viewWriterColIndex);
            final long currentViewTxn = walWriter.getSymbolTableNameTxn(viewWriterColIndex);

            if (isInitialized
                    && !isBudgetCapChanged
                    && baseTableId == currentBaseTableId
                    && baseColumnNameTxn == currentBaseTxn
                    && baseDataVersion == currentBaseDataVersion
                    && viewSymbolTableNameTxn == currentViewTxn
                    && currentBaseCount > maxCachedBaseKey
                    && Utf8s.equals(baseTableDir, currentBaseDir)
                    && Chars.equals(baseColumnName, currentBaseCol)
                    && Chars.equals(viewColumnName, currentViewCol)) {
                // Retry budget-blocked allocation/growth once on the next refresh in case budget freed up.
                if (tablePtr == 0) {
                    growthRetryCountdown = 0;
                } else if (hasGrowthFailed && numBuckets < effectiveMaxBuckets) {
                    insertsUntilGrowth = 1;
                    hasGrowthFailed = false;
                }
                return false;
            }

            final boolean isPreviouslyInitialized = isInitialized;
            freeTable();
            effectiveMaxBuckets = newEffectiveMaxBuckets;
            bucketShift = computeBucketShift(newEffectiveMaxBuckets);
            baseTableId = currentBaseTableId;
            baseTableDir.clear();
            baseTableDir.put(currentBaseDir);
            baseColumnName.clear();
            baseColumnName.put(currentBaseCol);
            baseColumnNameTxn = currentBaseTxn;
            baseDataVersion = currentBaseDataVersion;

            viewColumnName.clear();
            viewColumnName.put(currentViewCol);
            viewSymbolTableNameTxn = currentViewTxn;

            growthRetryCountdown = 0;
            hasGrowthFailed = false;
            hasLoggedGrowthStopped = false;
            evictionHand = 0;
            maxCachedBaseKey = -1;
            isInitialized = true;
            return isPreviouslyInitialized;
        }

        void put(int baseKey, int viewKey, long hash) {
            assert baseKey >= 0 && viewKey >= 0 && tablePtr != 0;
            final long newEntry = encodeEntry(baseKey, viewKey);
            final long keyPrefix = (long) baseKey << 32;
            final long bucketAddr = tablePtr + (((hash >>> bucketShift) & bucketMask) << BUCKET_BYTES_SHIFT);

            for (int i = 0; i < WAYS; i++) {
                final long entry = Unsafe.getUnsafe().getLong(bucketAddr + ((long) i << 3));
                if (entry == 0) {
                    promoteToFront(bucketAddr, i, newEntry);
                    size++;
                    if (baseKey > maxCachedBaseKey) {
                        maxCachedBaseKey = baseKey;
                    }
                    onAdmission();
                    return;
                }
                if ((entry & KEY_MASK) == keyPrefix) {
                    promoteToFront(bucketAddr, i, newEntry);
                    return;
                }
            }

            // Bucket is full: evict a pseudo-random slot from the older half [EVICT_START .. WAYS-1]
            // to break cyclic scan lockstep while keeping the younger half [0 .. EVICT_START-1] protected.
            final int victim = EVICT_START + ((int) (hash ^ evictionHand++) & EVICT_MASK);
            promoteToFront(bucketAddr, victim, newEntry);
            evictions++;
            if (baseKey > maxCachedBaseKey) {
                maxCachedBaseKey = baseKey;
            }
            onAdmission();
        }

        void recordHit() {
            hits++;
        }

        void resetStats() {
            evictions = 0;
            hits = 0;
        }

        int size() {
            return size;
        }

        private static int clampBuckets(long maxBytes) {
            if (maxBytes < BUCKET_BYTES) {
                return 0;
            }
            final long buckets = maxBytes >>> BUCKET_BYTES_SHIFT;
            final long pow2 = Long.highestOneBit(buckets);
            return (int) Math.min(pow2, MAX_BUCKETS);
        }

        private static int computeBucketShift(int effectiveMaxBuckets) {
            return effectiveMaxBuckets > 1
                    ? 64 - Integer.numberOfTrailingZeros(effectiveMaxBuckets)
                    : 63;
        }

        private int computeEffectiveMaxBuckets() {
            return globalBudget == null
                    ? maxBuckets
                    : Math.min(maxBuckets, clampBuckets(globalBudget.getLimit()));
        }

        private static long encodeEntry(int baseKey, int viewKey) {
            return ((long) baseKey << 32) | (~viewKey & 0xFFFF_FFFFL);
        }

        private static void promoteToFront(long bucketAddr, int slot, long entry) {
            for (int j = slot; j > 0; j--) {
                Unsafe.getUnsafe().putLong(
                        bucketAddr + ((long) j << 3),
                        Unsafe.getUnsafe().getLong(bucketAddr + ((long) (j - 1) << 3))
                );
            }
            Unsafe.getUnsafe().putLong(bucketAddr, entry);
        }

        private boolean checkInitialRetryReady() {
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
                numBuckets = 0;
                bucketMask = 0;
                allocatedBytes = 0;
            }
            size = 0;
            insertsUntilGrowth = 0;
        }

        private void onAdmission() {
            if (numBuckets < effectiveMaxBuckets && --insertsUntilGrowth <= 0) {
                tryGrow();
            }
        }

        private void onGrowthStopped(String reason) {
            if (tablePtr == 0) {
                growthRetryCountdown = GROWTH_RETRY_INTERVAL;
            } else {
                hasGrowthFailed = true;
                insertsUntilGrowth = GROWTH_RETRY_INTERVAL;
            }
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

        private void splitBucketsInPlace(int oldNumBuckets) {
            final long basePtr = tablePtr;
            final int shift = bucketShift;
            final long splitBit = oldNumBuckets;
            for (int b = 0; b < oldNumBuckets; b++) {
                final long loAddr = basePtr + ((long) b << BUCKET_BYTES_SHIFT);
                final long hiAddr = basePtr + ((long) (b + oldNumBuckets) << BUCKET_BYTES_SHIFT);
                int loCount = 0;
                int hiCount = 0;
                int oldCount = 0;
                for (int i = 0; i < WAYS; i++) {
                    final long entry = Unsafe.getUnsafe().getLong(loAddr + ((long) i << 3));
                    if (entry == 0) {
                        break;
                    }
                    oldCount++;
                    final int baseKey = (int) (entry >>> 32);
                    if (((Hash.hashInt64(baseKey) >>> shift) & splitBit) == 0) {
                        if (loCount != i) {
                            Unsafe.getUnsafe().putLong(loAddr + ((long) loCount << 3), entry);
                        }
                        loCount++;
                    } else {
                        Unsafe.getUnsafe().putLong(hiAddr + ((long) hiCount << 3), entry);
                        hiCount++;
                    }
                }
                for (int j = loCount; j < oldCount; j++) {
                    Unsafe.getUnsafe().putLong(loAddr + ((long) j << 3), 0L);
                }
            }
        }

        private boolean tryAllocateInitialTable() {
            if (effectiveMaxBuckets <= 0 || !checkInitialRetryReady()) {
                return false;
            }
            final int initialBuckets = Math.min(INITIAL_BUCKETS, effectiveMaxBuckets);
            final long tableBytes = (long) initialBuckets << BUCKET_BYTES_SHIFT;
            if (globalBudget != null && !globalBudget.tryReserve(tableBytes)) {
                onGrowthStopped("budget");
                return false;
            }
            final long ptr;
            try {
                ptr = Unsafe.calloc(tableBytes, MemoryTag.NATIVE_SYMBOL_CACHE);
            } catch (Throwable th) {
                if (globalBudget != null) {
                    globalBudget.release(tableBytes);
                }
                if (th instanceof CairoException e && CairoException.isCairoOomError(e)) {
                    onGrowthStopped("oom");
                    return false;
                }
                throw th;
            }
            tablePtr = ptr;
            numBuckets = initialBuckets;
            bucketMask = initialBuckets - 1;
            allocatedBytes = tableBytes;
            insertsUntilGrowth = initialBuckets < effectiveMaxBuckets
                    ? initialBuckets << (WAYS_SHIFT - 1)
                    : Integer.MAX_VALUE;
            hasGrowthFailed = false;
            hasLoggedGrowthStopped = false;
            return true;
        }

        private void tryGrow() {
            assert numBuckets < effectiveMaxBuckets;
            final int oldNumBuckets = numBuckets;
            final int newNumBuckets = oldNumBuckets << 1;
            final long oldBytes = allocatedBytes;
            final long newBytes = (long) newNumBuckets << BUCKET_BYTES_SHIFT;
            final long deltaBytes = newBytes - oldBytes;
            if (globalBudget != null && !globalBudget.tryReserve(deltaBytes)) {
                onGrowthStopped("budget");
                return;
            }
            final long newPtr;
            try {
                newPtr = Unsafe.realloc(tablePtr, oldBytes, newBytes, MemoryTag.NATIVE_SYMBOL_CACHE);
            } catch (Throwable th) {
                if (globalBudget != null) {
                    globalBudget.release(deltaBytes);
                }
                if (th instanceof CairoException e && CairoException.isCairoOomError(e)) {
                    onGrowthStopped("oom");
                    return;
                }
                throw th;
            }
            Vect.memset(newPtr + oldBytes, oldBytes, 0);
            tablePtr = newPtr;
            splitBucketsInPlace(oldNumBuckets);
            numBuckets = newNumBuckets;
            bucketMask = newNumBuckets - 1;
            allocatedBytes = newBytes;
            insertsUntilGrowth = newNumBuckets < effectiveMaxBuckets
                    ? oldNumBuckets << (WAYS_SHIFT - 1)
                    : Integer.MAX_VALUE;
            hasGrowthFailed = false;
            hasLoggedGrowthStopped = false;
        }
    }
}
