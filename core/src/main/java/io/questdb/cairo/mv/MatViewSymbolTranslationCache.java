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
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.TestOnly;

/**
 * Per-view off-heap cache that maps base-table symbol keys directly to committed
 * materialized-view symbol keys across refreshes.
 * <p>
 * Owned by {@link MatViewState} and accessed strictly under {@link MatViewState}'s latch.
 * Each cached view column holds a two-level off-heap paged int array indexed by the base
 * table's integer symbol ID and storing only committed view symbol IDs strictly below the
 * writer's {@code initialSymbolCount} watermark. Any base or view dictionary identity change
 * (different table id, table dir, column name, column name txn, truncate version, or shrunken
 * base symbol count) clears and reinitializes that column's cache.
 * <p>
 * Native allocations are view-lived (not charged to per-refresh {@code MemoryTracker}), are
 * created lazily on first insert, and are released when {@link MatViewState} closes, invalidates,
 * or stops translating a view column. If an off-heap allocation hits OOM, the column cache stops
 * allocating new pages and continues serving already-cached entries while falling back to
 * standard text lookup for misses.
 */
public final class MatViewSymbolTranslationCache implements QuietCloseable {
    private static final Log LOG = LogFactory.getLog(MatViewSymbolTranslationCache.class);
    private final DirectString baseValueView = new DirectString();
    private final ObjList<ColumnCache> columnCaches = new ObjList<>();
    private long hits;
    private long misses;
    private long resets;

    @Override
    public void close() {
        Misc.freeObjListAndClear(columnCaches);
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

    ColumnCache prepareColumn(
            int viewWriterColIndex,
            SymbolMapReaderImpl baseReader,
            WalWriter walWriter
    ) {
        ColumnCache cache = viewWriterColIndex < columnCaches.size() ? columnCaches.getQuick(viewWriterColIndex) : null;
        if (cache == null) {
            cache = new ColumnCache();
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
     * Two-level off-heap paged int array for one translated SYMBOL column.
     * Each 1 KB page holds 256 slots; unset slots are zero-initialized and populated
     * slots store {@code ~viewKey} (always negative for {@code viewKey >= 0}).
     */
    static final class ColumnCache implements QuietCloseable {
        static final int NO_ENTRY_VALUE = -1;
        // 32 page-table slots = 256 bytes, covering keys 0..8,191 before growth.
        private static final int INITIAL_PAGE_TABLE_CAPACITY = 32;
        private static final int PAGE_BITS = 8;
        private static final int PAGE_SIZE = 1 << PAGE_BITS;
        private static final int PAGE_MASK = PAGE_SIZE - 1;
        private static final long PAGE_BYTES = (long) PAGE_SIZE * Integer.BYTES;

        private final StringSink baseColumnName = new StringSink();
        private final Utf8StringSink baseTableDir = new Utf8StringSink();
        private final StringSink viewColumnName = new StringSink();
        private long baseColumnNameTxn = TableUtils.COLUMN_NAME_TXN_NONE;
        private int baseTableId = -1;
        private long baseTruncateVersion = -1;
        private boolean isInitialized;
        private boolean isOomStopped;
        private int maxCachedBaseKey = -1;
        private int maxPageIndex = -1;
        private int pageTableCapacity;
        private long pageTablePtr;
        private int size;
        private long viewSymbolTableNameTxn = TableUtils.COLUMN_NAME_TXN_NONE;

        @Override
        public void close() {
            freePages();
            isInitialized = false;
            isOomStopped = false;
            maxCachedBaseKey = -1;
        }

        int get(int baseKey) {
            assert baseKey >= 0;
            final int pageIndex = baseKey >>> PAGE_BITS;
            if (pageIndex >= pageTableCapacity) {
                return NO_ENTRY_VALUE;
            }
            final long pageAddr = Unsafe.getUnsafe().getLong(pageTablePtr + ((long) pageIndex << 3));
            if (pageAddr == 0) {
                return NO_ENTRY_VALUE;
            }
            final int encoded = Unsafe.getUnsafe().getInt(pageAddr + ((long) (baseKey & PAGE_MASK) << 2));
            return encoded == 0 ? NO_ENTRY_VALUE : ~encoded;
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
            freePages();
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

            maxCachedBaseKey = -1;
            isOomStopped = false;
            isInitialized = true;
            return wasInitialized;
        }

        void put(int baseKey, int viewKey) {
            assert baseKey >= 0 && viewKey >= 0;
            final int pageIndex = baseKey >>> PAGE_BITS;
            final long pageAddr;
            if (pageIndex < pageTableCapacity) {
                final long existing = Unsafe.getUnsafe().getLong(pageTablePtr + ((long) pageIndex << 3));
                if (existing != 0) {
                    pageAddr = existing;
                } else {
                    if (isOomStopped) {
                        return;
                    }
                    pageAddr = allocPage(pageIndex);
                    if (pageAddr == 0) {
                        return;
                    }
                }
            } else {
                if (isOomStopped) {
                    return;
                }
                if (!ensurePageTableCapacity(pageIndex + 1)) {
                    return;
                }
                pageAddr = allocPage(pageIndex);
                if (pageAddr == 0) {
                    return;
                }
            }
            final long slotAddr = pageAddr + ((long) (baseKey & PAGE_MASK) << 2);
            if (Unsafe.getUnsafe().getInt(slotAddr) == 0) {
                size++;
            }
            Unsafe.getUnsafe().putInt(slotAddr, ~viewKey);
            if (baseKey > maxCachedBaseKey) {
                maxCachedBaseKey = baseKey;
            }
        }

        int size() {
            return size;
        }

        private long allocPage(int pageIndex) {
            try {
                final long pageAddr = Unsafe.calloc(PAGE_BYTES, MemoryTag.NATIVE_SYMBOL_CACHE);
                Unsafe.getUnsafe().putLong(pageTablePtr + ((long) pageIndex << 3), pageAddr);
                if (pageIndex > maxPageIndex) {
                    maxPageIndex = pageIndex;
                }
                return pageAddr;
            } catch (CairoException e) {
                if (CairoException.isCairoOomError(e)) {
                    markOomStopped();
                    return 0;
                }
                throw e;
            }
        }

        private boolean ensurePageTableCapacity(int requiredCapacity) {
            int newCapacity = pageTableCapacity == 0 ? INITIAL_PAGE_TABLE_CAPACITY : pageTableCapacity;
            while (newCapacity < requiredCapacity) {
                newCapacity <<= 1;
            }
            final long oldBytes = (long) pageTableCapacity << 3;
            final long newBytes = (long) newCapacity << 3;
            try {
                final long newPtr;
                if (pageTablePtr == 0) {
                    newPtr = Unsafe.calloc(newBytes, MemoryTag.NATIVE_SYMBOL_CACHE);
                } else {
                    newPtr = Unsafe.realloc(pageTablePtr, oldBytes, newBytes, MemoryTag.NATIVE_SYMBOL_CACHE);
                    Vect.memset(newPtr + oldBytes, newBytes - oldBytes, 0);
                }
                pageTablePtr = newPtr;
                pageTableCapacity = newCapacity;
                return true;
            } catch (CairoException e) {
                if (CairoException.isCairoOomError(e)) {
                    markOomStopped();
                    return false;
                }
                throw e;
            }
        }

        private void freePages() {
            if (pageTablePtr != 0) {
                for (int i = 0; i <= maxPageIndex; i++) {
                    final long pageAddr = Unsafe.getUnsafe().getLong(pageTablePtr + ((long) i << 3));
                    if (pageAddr != 0) {
                        Unsafe.free(pageAddr, PAGE_BYTES, MemoryTag.NATIVE_SYMBOL_CACHE);
                    }
                }
                Unsafe.free(pageTablePtr, (long) pageTableCapacity << 3, MemoryTag.NATIVE_SYMBOL_CACHE);
                pageTablePtr = 0;
                pageTableCapacity = 0;
                maxPageIndex = -1;
            }
            size = 0;
        }

        private void markOomStopped() {
            isOomStopped = true;
            LOG.info().$("materialized view symbol translation cache stopped growing due to OOM [column=")
                    .$safe(viewColumnName)
                    .$(", size=").$(size).I$();
        }
    }
}
