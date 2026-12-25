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
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.BitSet;
import io.questdb.std.Chars;
import io.questdb.std.DirectIntIntPagedMap;
import io.questdb.std.Hash;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.NativeMemoryBudget;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.HashCachingDirectString;
import io.questdb.std.str.StringSink;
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
 * from the older half to avoid cyclic scan lockstep on rotating working sets. Memory is
 * released back to the global budget when {@link MatViewState} closes, invalidates, or stops
 * translating a view column.
 * <p>
 * A column cache cannot hold the key of a symbol that the view has not committed yet, and holds nothing while caching
 * is disabled or the budget has no room for its first table. {@link TransactionKeys} remembers the keys of these
 * symbols for the current WAL transaction, and of those that compete for the slots of a full column cache. A
 * transaction that reads symbols repeatedly then usually reads and hashes the text of a symbol once or twice rather
 * than once per row. These keys live until the transaction commits or the refresh ends. The shared budget does not
 * charge them, as it does not charge the symbol map of {@link WalWriter}, which holds the text of the symbols that the
 * view has not committed yet. They do charge the per-refresh {@link MemoryTracker} and register as a
 * {@link MemoryTracker.Reclaimer}, so they stay within per-refresh and Resource Group memory limits and free their
 * memory if a refresh query needs it.
 */
public final class MatViewSymbolTranslationCache implements QuietCloseable {
    static final long DEFAULT_COLUMN_MAX_BYTES = 64L * Numbers.SIZE_1MB;
    // About the rows of a refresh transaction at the default batch size. The keys of a column take 4 to 8 MiB at the
    // limit when they are dense, about 16 to 32 MiB when they are sparse, and up to about 40 MiB (about 48 MiB
    // briefly while the hash table grows to its last size) in an unfavorable mixed order: one more key would double
    // the hash table.
    static final int DEFAULT_MAX_TRANSACTION_KEYS = (1 << 20) - 1;
    private static final Log LOG = LogFactory.getLog(MatViewSymbolTranslationCache.class);
    final Object transactionKeysLock = new Object();
    private final ObjList<ColumnCache> columnCaches = new ObjList<>();
    private final long columnMaxBytes;
    private final @Nullable NativeMemoryBudget globalBudget;
    private final int maxTransactionKeys;
    // Indexed by the view's writer column index, as columnCaches is.
    private final ObjList<TransactionKeys> transactionKeys = new ObjList<>();
    private final MemoryTracker.Reclaimer transactionKeysReclaimer = this::reclaimTransactionKeys;
    private long closedHits;
    private boolean isOwnerUsingTransactionKeys;
    private volatile boolean isTransactionKeysReclaimable;
    private boolean isTransactionKeysReclaimed;
    private long misses;
    private long resets;
    private long textLookups;
    private @Nullable MemoryTracker transactionKeysTracker;

    public MatViewSymbolTranslationCache() {
        this(null, DEFAULT_COLUMN_MAX_BYTES);
    }

    public MatViewSymbolTranslationCache(@Nullable NativeMemoryBudget globalBudget, long columnMaxBytes) {
        this(globalBudget, columnMaxBytes, DEFAULT_MAX_TRANSACTION_KEYS);
    }

    /**
     * @param maxTransactionKeys the number of keys per column at which {@link TransactionKeys} stops taking memory;
     *                           {@code <= 0} disables allocating memory for transaction keys
     */
    public MatViewSymbolTranslationCache(
            @Nullable NativeMemoryBudget globalBudget,
            long columnMaxBytes,
            int maxTransactionKeys
    ) {
        this.globalBudget = globalBudget;
        this.columnMaxBytes = Math.max(0, columnMaxBytes);
        this.maxTransactionKeys = Math.max(0, maxTransactionKeys);
    }

    @Override
    public void close() {
        Misc.freeObjListAndClear(columnCaches);
        releaseTransactionKeys();
        transactionKeys.clear();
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

    /**
     * Returns the number of misses that searched a bucket for the key. The other misses cost no search.
     */
    @TestOnly
    public long getBucketMissCount(int viewColumnIndex) {
        final ColumnCache cache = columnCaches.getQuiet(viewColumnIndex);
        return cache != null ? cache.getBucketMissCount() : 0;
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

    /**
     * Returns how often a translated column resolved a symbol key from the symbol text. Values that the fallback path
     * copies as text do not count.
     */
    @TestOnly
    public long getTextLookupCount() {
        return textLookups;
    }

    @TestOnly
    public int getTransactionKeyCount(int viewColumnIndex) {
        final TransactionKeys keys = transactionKeys.getQuiet(viewColumnIndex);
        return keys != null ? keys.size() : 0;
    }

    @TestOnly
    public void resetStats() {
        closedHits = 0;
        misses = 0;
        resets = 0;
        textLookups = 0;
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

    boolean isTransactionKeysReclaimable() {
        return isTransactionKeysReclaimable;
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

    TransactionKeys prepareTransactionKeys(
            int viewWriterColIndex,
            SymbolMapReaderImpl baseReader,
            WalWriter walWriter,
            @Nullable MemoryTracker memoryTracker
    ) {
        if (memoryTracker != transactionKeysTracker) {
            releaseTransactionKeys();
            if (memoryTracker != null) {
                synchronized (transactionKeysLock) {
                    transactionKeysTracker = memoryTracker;
                    isTransactionKeysReclaimed = false;
                    if (memoryTracker.addReclaimer(transactionKeysReclaimer)) {
                        isTransactionKeysReclaimable = true;
                    }
                    return prepareTransactionKeys0(viewWriterColIndex, baseReader, walWriter, memoryTracker, false);
                }
            }
        }
        if (isTransactionKeysReclaimable) {
            synchronized (transactionKeysLock) {
                return prepareTransactionKeys0(viewWriterColIndex, baseReader, walWriter, memoryTracker, isTransactionKeysReclaimed);
            }
        }
        return prepareTransactionKeys0(viewWriterColIndex, baseReader, walWriter, memoryTracker, isTransactionKeysReclaimed);
    }

    void pruneUnusedColumns(BitSet activeViewWriterCols) {
        for (int i = 0, n = columnCaches.size(); i < n; i++) {
            final ColumnCache cache = columnCaches.getQuick(i);
            if (cache != null && !activeViewWriterCols.get(i)) {
                closedHits += cache.getHitCount();
                cache.close();
                columnCaches.setQuick(i, null);
            }
        }
    }

    /**
     * Frees the keys that the refresh resolved from the symbol text and detaches any bound {@link MemoryTracker}.
     */
    void releaseTransactionKeys() {
        final MemoryTracker tracker = transactionKeysTracker;
        if (tracker != null) {
            tracker.removeReclaimer(transactionKeysReclaimer);
            synchronized (transactionKeysLock) {
                isTransactionKeysReclaimable = false;
                isTransactionKeysReclaimed = false;
                Misc.freeObjListAndKeepObjects(transactionKeys);
                MemoryTracker.publishResourceMemoryCurrentThread();
                transactionKeysTracker = null;
            }
        } else {
            Misc.freeObjListAndKeepObjects(transactionKeys);
        }
    }

    // Must be called while holding transactionKeysLock.
    void setOwnerUsingTransactionKeys(boolean isUsing) {
        isOwnerUsingTransactionKeys = isUsing;
    }

    /**
     * Writes the view key of a base symbol to the row when no column cache takes part in the translation.
     */
    void translateAndPut(
            SymbolMapReaderImpl baseReader,
            int baseKey,
            WalWriter walWriter,
            TableWriter.Row row,
            int viewWriterColIndex,
            TransactionKeys transactionKeys,
            HashCachingDirectString baseValueView
    ) {
        if (isTransactionKeysReclaimable) {
            synchronized (transactionKeysLock) {
                isOwnerUsingTransactionKeys = true;
                try {
                    translateAndPutUnlocked(baseReader, baseKey, walWriter, row, viewWriterColIndex, transactionKeys, baseValueView);
                } finally {
                    isOwnerUsingTransactionKeys = false;
                }
            }
            return;
        }
        translateAndPutUnlocked(baseReader, baseKey, walWriter, row, viewWriterColIndex, transactionKeys, baseValueView);
    }

    /**
     * Writes the view key of a base symbol that {@code colCache} does not hold to the row, and caches the key: in
     * {@code colCache} when the view has committed it, unless the bucket is full and the transaction holds the key, and
     * for the transaction when {@code colCache} cannot hold it or had to evict another key for it.
     */
    void translateAndPutSlow(
            SymbolMapReaderImpl baseReader,
            int baseKey,
            long hash,
            WalWriter walWriter,
            TableWriter.Row row,
            int viewWriterColIndex,
            int viewInitialSymbolCount,
            ColumnCache colCache,
            TransactionKeys transactionKeys,
            HashCachingDirectString baseValueView
    ) {
        misses++;
        // Every miss counts towards the next attempt to allocate the first table after the budget or OOM prevented it.
        // Growth counts only the symbols that the view has committed, see onAdmission().
        final boolean isColumnCacheAllocated = colCache.ensureAllocated();
        int viewKey = getTransactionKey(transactionKeys, baseKey);
        final boolean isTransactionKey = viewKey >= 0;
        if (isTransactionKey) {
            row.putSymIndex(viewWriterColIndex, viewKey);
        } else {
            viewKey = putText(baseReader, baseKey, walWriter, viewWriterColIndex, baseValueView);
        }
        if (isColumnCacheAllocated && viewKey >= 0 && viewKey < viewInitialSymbolCount) {
            if (isTransactionKey) {
                // The transaction holds the key already, so another key keeps its place in a full bucket.
                colCache.putIfRoom(baseKey, viewKey, hash);
            } else if (colCache.put(baseKey, viewKey, hash)) {
                // The bucket was full, so it is likely to evict this key before the transaction reads it again.
                putTransactionKey(transactionKeys, baseKey, viewKey);
            }
        } else if (!isTransactionKey) {
            putTransactionKey(transactionKeys, baseKey, viewKey);
        }
    }

    void translateAndPutUnlocked(
            SymbolMapReaderImpl baseReader,
            int baseKey,
            WalWriter walWriter,
            TableWriter.Row row,
            int viewWriterColIndex,
            TransactionKeys transactionKeys,
            HashCachingDirectString baseValueView
    ) {
        final int viewKey = transactionKeys.get(baseKey);
        if (viewKey >= 0) {
            row.putSymIndex(viewWriterColIndex, viewKey);
        } else {
            transactionKeys.put(baseKey, putText(baseReader, baseKey, walWriter, viewWriterColIndex, baseValueView));
        }
    }

    private int getTransactionKey(TransactionKeys transactionKeys, int baseKey) {
        if (isTransactionKeysReclaimable) {
            synchronized (transactionKeysLock) {
                return transactionKeys.get(baseKey);
            }
        }
        return transactionKeys.get(baseKey);
    }

    private TransactionKeys prepareTransactionKeys0(
            int viewWriterColIndex,
            SymbolMapReaderImpl baseReader,
            WalWriter walWriter,
            @Nullable MemoryTracker memoryTracker,
            boolean isReclaimed
    ) {
        TransactionKeys keys = transactionKeys.getQuiet(viewWriterColIndex);
        if (keys == null) {
            keys = new TransactionKeys(maxTransactionKeys);
            transactionKeys.extendAndSet(viewWriterColIndex, keys);
        }
        keys.prepare(baseReader, walWriter, memoryTracker, isReclaimed);
        return keys;
    }

    // Resolves the view key from the symbol text, writes it to the current row and returns it.
    private int putText(
            SymbolMapReaderImpl baseReader,
            int baseKey,
            WalWriter walWriter,
            int viewWriterColIndex,
            HashCachingDirectString baseValueView
    ) {
        textLookups++;
        return walWriter.putSymResolved(viewWriterColIndex, baseReader.valueOf(baseKey, baseValueView));
    }

    private void putTransactionKey(TransactionKeys transactionKeys, int baseKey, int viewKey) {
        if (isTransactionKeysReclaimable) {
            synchronized (transactionKeysLock) {
                isOwnerUsingTransactionKeys = true;
                try {
                    transactionKeys.put(baseKey, viewKey);
                } finally {
                    isOwnerUsingTransactionKeys = false;
                }
            }
            return;
        }
        transactionKeys.put(baseKey, viewKey);
    }

    // Frees all transaction key maps for a thread whose allocation would pass a MemoryTracker limit.
    private void reclaimTransactionKeys() {
        synchronized (transactionKeysLock) {
            if (!isOwnerUsingTransactionKeys && isTransactionKeysReclaimable) {
                for (int i = 0, n = transactionKeys.size(); i < n; i++) {
                    final TransactionKeys keys = transactionKeys.getQuick(i);
                    if (keys != null) {
                        keys.reclaim();
                    }
                }
                MemoryTracker.publishResourceMemoryCurrentThread();
                assert transactionKeysTracker != null;
                transactionKeysTracker.removeReclaimer(transactionKeysReclaimer);
                isTransactionKeysReclaimed = true;
                isTransactionKeysReclaimable = false;
            }
        }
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

        private final DictionaryIdentity baseIdentity = new DictionaryIdentity();
        private final @Nullable NativeMemoryBudget globalBudget;
        private final int maxBuckets;
        private final StringSink viewColumnName = new StringSink();
        private long allocatedBytes;
        private int bucketMask;
        private long bucketMisses;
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
        private TableToken viewToken;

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
            // Symbols that are new to the base table have larger keys than all cached ones, so they need no lookup.
            // Without a table, no key passes.
            if (baseKey > maxCachedBaseKey) {
                return NO_ENTRY_VALUE;
            }
            assert tablePtr != 0;
            final long bucketAddr = tablePtr + (((hash >>> bucketShift) & bucketMask) << BUCKET_BYTES_SHIFT);
            final long keyPrefix = (long) baseKey << 32;
            for (int i = 0; i < WAYS; i++) {
                final long entry = Unsafe.getUnsafe().getLong(bucketAddr + ((long) i << 3));
                if (entry == 0) {
                    break;
                }
                if ((entry & KEY_MASK) == keyPrefix) {
                    final int viewKey = ~(int) entry;
                    if (viewKey < initialSymCount) {
                        if (i >= EVICT_START) {
                            promoteToFront(bucketAddr, i, entry);
                        }
                        return viewKey;
                    }
                    break;
                }
            }
            bucketMisses++;
            return NO_ENTRY_VALUE;
        }

        long getAllocatedBytes() {
            return allocatedBytes;
        }

        long getBucketMissCount() {
            return bucketMisses;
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

            final CharSequence currentViewCol = walWriter.getMetadata().getColumnName(viewWriterColIndex);
            final long currentViewTxn = walWriter.getSymbolTableNameTxn(viewWriterColIndex);
            viewToken = walWriter.getTableToken();

            if (isInitialized
                    && !isBudgetCapChanged
                    && viewSymbolTableNameTxn == currentViewTxn
                    && baseReader.getSymbolCount() > maxCachedBaseKey
                    && baseIdentity.isSame(baseReader)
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
            baseIdentity.of(baseReader);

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

        /**
         * Returns true when the cache evicted another key to make room.
         */
        boolean put(int baseKey, int viewKey, long hash) {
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
                    return false;
                }
                if ((entry & KEY_MASK) == keyPrefix) {
                    promoteToFront(bucketAddr, i, newEntry);
                    return false;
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
            return true;
        }

        /**
         * Caches the key unless this would evict another one. The attempt counts towards the growth of the table either
         * way.
         */
        void putIfRoom(int baseKey, int viewKey, long hash) {
            // Occupied slots stay packed, so the last one tells whether the bucket is full.
            final long lastSlotAddr = tablePtr
                    + (((hash >>> bucketShift) & bucketMask) << BUCKET_BYTES_SHIFT)
                    + BUCKET_BYTES - Long.BYTES;
            if (Unsafe.getUnsafe().getLong(lastSlotAddr) == 0) {
                put(baseKey, viewKey, hash);
            } else {
                onAdmission();
            }
        }

        void recordHit() {
            hits++;
        }

        void resetStats() {
            bucketMisses = 0;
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
                LOG.info().$("materialized view symbol translation cache stopped growing [view=").$(viewToken)
                        .$(", column=").$safe(viewColumnName)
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

    /**
     * Identifies the dictionary of a base symbol column, in which a symbol key keeps its value while the table only
     * gains symbols. Two readers with the same identity read the same dictionary. The reverse does not hold: a TRUNCATE
     * that keeps the symbols, FORCE DROP PARTITION of every partition and a rename of a non-WAL table change the
     * identity too, which only costs another lookup of each symbol.
     */
    private static final class DictionaryIdentity {
        private final StringSink columnName = new StringSink();
        private final Utf8StringSink tableDir = new Utf8StringSink();
        private long columnNameTxn = TableUtils.COLUMN_NAME_TXN_NONE;
        private long dataVersion = -1;
        private int tableId = -1;

        boolean isSame(SymbolMapReaderImpl reader) {
            return tableId == reader.getTableId()
                    && columnNameTxn == reader.getColumnNameTxn()
                    && dataVersion == reader.getDataVersion()
                    && Utf8s.equals(tableDir, reader.getTableDir())
                    && Chars.equals(columnName, reader.getColumnName());
        }

        void of(SymbolMapReaderImpl reader) {
            tableId = reader.getTableId();
            columnNameTxn = reader.getColumnNameTxn();
            dataVersion = reader.getDataVersion();
            tableDir.clear();
            tableDir.put(reader.getTableDir());
            columnName.clear();
            columnName.put(reader.getColumnName());
        }
    }

    /**
     * Maps the base symbol keys of one translated SYMBOL column to the view keys that {@link WalWriter} resolved from
     * the symbol text, including the keys of symbols that the view has not committed yet. The map outlives the
     * cursors of a refresh, since a refresh can read the base table in many small steps that see each symbol once.
     * It starts over when the writer drops its local symbol keys, see {@link WalWriter#getLocalSymbolEpoch()}, and
     * when the base dictionary changes.
     * <p>
     * The map is of no use to a transaction that reads each symbol once, and must not slow it down. So once it holds
     * {@link #UNSAMPLED_KEYS} keys and the transaction has read none of them again, it takes and looks up only a
     * sample, one key in {@link #SAMPLE_SIZE}. When the transaction reads one of these again, the map goes back to all
     * keys, and the next transaction starts with all keys and stays with them. The few symbols that repeat may all lie
     * outside of the sample, so the map also takes and looks up one in {@link #SAMPLE_SIZE} of the other reads.
     * <p>
     * The map only saves work, so it never fails the refresh: once it holds {@code maxKeys} keys, or an allocation
     * runs out of memory, it stores only the keys that cost no memory, and the refresh resolves the other symbols from
     * the text on every row.
     */
    static final class TransactionKeys implements QuietCloseable {
        private static final int INITIAL_HASH_CAPACITY = 16;
        private static final int INITIAL_PAGE_TABLE_CAPACITY = 32;
        private static final double LOAD_FACTOR = 0.5;
        private static final int NO_ENTRY_VALUE = -1;
        // A power of two. The smaller it is, the sooner the map notices a repeat, and the more a transaction without
        // repeats pays.
        private static final int SAMPLE_SIZE = 32;
        private static final int UNSAMPLED_KEYS = 1_024;
        private final DictionaryIdentity baseIdentity = new DictionaryIdentity();
        // Closed until the first put().
        private final DirectIntIntPagedMap keys = new DirectIntIntPagedMap(
                INITIAL_PAGE_TABLE_CAPACITY,
                INITIAL_HASH_CAPACITY,
                LOAD_FACTOR,
                SymbolTable.VALUE_IS_NULL,
                NO_ENTRY_VALUE,
                MemoryTag.NATIVE_SYMBOL_CACHE
        );
        private final int maxKeys;
        private boolean hasRepeats;
        private boolean isEveryKeyTaken;
        private boolean isFull;
        private boolean isSampling;
        // The last get() did not look its key up, so put() does not store the key either.
        private boolean isSkipped;
        private long localSymbolEpoch;
        private int unsampledReads;
        // Null when the map holds no keys of any transaction.
        private @Nullable WalWriter walWriter;

        TransactionKeys(int maxKeys) {
            this.maxKeys = maxKeys;
        }

        @Override
        public void close() {
            keys.close();
            // The next prepare() starts over.
            walWriter = null;
        }

        /**
         * Returns the view key, or a negative number when the map does not hold the base key, or skipped the read
         * because it samples. The caller passes a key that this method did not find to {@link #put(int, int)} before it
         * asks for another one, or drops it.
         */
        int get(int baseKey) {
            if (isSampling) {
                isSkipped = !isInSample(baseKey) && (++unsampledReads & (SAMPLE_SIZE - 1)) != 0;
                if (isSkipped) {
                    return NO_ENTRY_VALUE;
                }
            }
            final int viewKey = keys.get(baseKey);
            if (viewKey >= 0 && !hasRepeats) {
                hasRepeats = true;
                isEveryKeyTaken = true;
                isSampling = false;
            }
            return viewKey;
        }

        void prepare(
                SymbolMapReaderImpl baseReader,
                WalWriter walWriter,
                @Nullable MemoryTracker memoryTracker,
                boolean isReclaimed
        ) {
            final long localSymbolEpoch = walWriter.getLocalSymbolEpoch();
            if (this.walWriter == walWriter
                    && this.localSymbolEpoch == localSymbolEpoch
                    && baseIdentity.isSame(baseReader)) {
                assert !isReclaimed || isFull;
                return;
            }
            // The keys of this transaction can lie elsewhere, so the pages of the previous one must not stay.
            final boolean isOpen = keys.isOpen();
            keys.close();
            if (isOpen) {
                MemoryTracker.publishResourceMemoryCurrentThread();
            }
            keys.setMemoryTracker(memoryTracker);
            // The previous transaction tells what to expect of this one. close() keeps the flags for this reason.
            isEveryKeyTaken = hasRepeats;
            hasRepeats = false;
            isFull = isReclaimed || maxKeys <= 0;
            isSampling = false;
            isSkipped = false;
            unsampledReads = 0;
            this.walWriter = walWriter;
            this.localSymbolEpoch = localSymbolEpoch;
            baseIdentity.of(baseReader);
        }

        void put(int baseKey, int viewKey) {
            if (isSampling && isSkipped) {
                return;
            }
            if (isFull) {
                keys.putIfPageExists(baseKey, viewKey);
                return;
            }
            try {
                keys.reopen();
                keys.put(baseKey, viewKey);
                final int size = keys.size();
                isFull = size >= maxKeys;
                isSampling = !isEveryKeyTaken && size >= UNSAMPLED_KEYS;
            } catch (CairoException e) {
                if (!CairoException.isCairoOomError(e)) {
                    throw e;
                }
                isFull = true;
            }
        }

        void reclaim() {
            keys.close();
            isFull = true;
        }

        int size() {
            return keys.size();
        }

        private static boolean isInSample(int baseKey) {
            // Use middle bits so sampled keys stay independent of both DirectIntIntHashMap's low bits
            // and ColumnCache's top bits.
            return ((Hash.hashInt64(baseKey) >>> 32) & (SAMPLE_SIZE - 1)) == 0;
        }
    }
}
