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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Chars;
import io.questdb.std.DirectIntIntPagedMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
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
 * Each cached view column holds a {@link DirectIntIntPagedMap} keyed by the base table's
 * integer symbol ID and storing only committed view symbol IDs strictly below the writer's
 * {@code initialSymbolCount} watermark. Any base or view dictionary identity change
 * (different table dir, column name, column name txn, truncate version, or shrunken base
 * symbol count) clears and reinitializes that column's cache.
 * <p>
 * Native allocations are view-lived (not charged to per-refresh {@code MemoryTracker}) and
 * are released when {@link MatViewState} closes or when a view column is dropped. If an
 * off-heap cache allocation hits OOM, the column cache stops growing and continues serving
 * already-cached entries while falling back to standard text lookup for misses.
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

    boolean hasColumnCaches() {
        return columnCaches.size() > 0;
    }

    @Nullable ColumnCache prepareColumn(
            int viewWriterColIndex,
            SymbolMapReaderImpl baseReader,
            WalWriter walWriter
    ) {
        ColumnCache cache = viewWriterColIndex < columnCaches.size() ? columnCaches.getQuick(viewWriterColIndex) : null;
        if (cache == null) {
            cache = new ColumnCache();
            columnCaches.extendAndSet(viewWriterColIndex, cache);
        }
        final int outcome = cache.prepare(baseReader, walWriter, viewWriterColIndex);
        if (outcome == ColumnCache.PREPARE_FAILED_OOM) {
            return null;
        }
        if (outcome == ColumnCache.PREPARE_RESET) {
            resets++;
        }
        return cache;
    }

    void pruneDroppedColumns(RecordMetadata viewMetadata) {
        for (int i = 0, n = columnCaches.size(); i < n; i++) {
            final ColumnCache cache = columnCaches.getQuick(i);
            if (cache != null && (i >= viewMetadata.getColumnCount() || !ColumnType.isSymbol(viewMetadata.getColumnType(i)))) {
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

    static final class ColumnCache implements QuietCloseable {
        static final int NO_ENTRY_VALUE = -1;
        static final int PREPARE_FAILED_OOM = -1;
        static final int PREPARE_KEPT = 0;
        static final int PREPARE_RESET = 1;
        private static final int INITIAL_HASH_CAPACITY = 16;
        // 32 page table slots of 8 bytes take 256 bytes, matching the initial hash map.
        private static final int INITIAL_PAGE_TABLE_CAPACITY = 32;
        private static final double LOAD_FACTOR = 0.5;
        private static final int NO_ENTRY_KEY = SymbolTable.VALUE_IS_NULL;

        private final StringSink baseColumnName = new StringSink();
        private final Utf8StringSink baseTableDir = new Utf8StringSink();
        private final DirectIntIntPagedMap baseToViewKey = new DirectIntIntPagedMap(
                INITIAL_PAGE_TABLE_CAPACITY,
                INITIAL_HASH_CAPACITY,
                LOAD_FACTOR,
                NO_ENTRY_KEY,
                NO_ENTRY_VALUE,
                MemoryTag.NATIVE_SYMBOL_CACHE
        );
        private final StringSink viewColumnName = new StringSink();
        private long baseColumnNameTxn = TableUtils.COLUMN_NAME_TXN_NONE;
        private long baseTruncateVersion = -1;
        private boolean isInitialized;
        private boolean isOomStopped;
        private int maxCachedBaseKey = -1;
        private long viewSymbolTableNameTxn = TableUtils.COLUMN_NAME_TXN_NONE;

        @Override
        public void close() {
            baseToViewKey.close();
            isInitialized = false;
            isOomStopped = false;
            maxCachedBaseKey = -1;
        }

        int get(int baseKey) {
            return baseToViewKey.get(baseKey);
        }

        int prepare(SymbolMapReaderImpl baseReader, WalWriter walWriter, int viewWriterColIndex) {
            final Utf8Sequence currentBaseDir = baseReader.getTableDir();
            final CharSequence currentBaseCol = baseReader.getColumnName();
            final long currentBaseTxn = baseReader.getColumnNameTxn();
            final long currentBaseTrunc = baseReader.getTruncateVersion();
            final int currentBaseCount = baseReader.getSymbolCount();

            final CharSequence currentViewCol = walWriter.getMetadata().getColumnName(viewWriterColIndex);
            final long currentViewTxn = walWriter.getSymbolTableNameTxn(viewWriterColIndex);

            if (isInitialized
                    && baseColumnNameTxn == currentBaseTxn
                    && baseTruncateVersion == currentBaseTrunc
                    && viewSymbolTableNameTxn == currentViewTxn
                    && currentBaseCount > maxCachedBaseKey
                    && Utf8s.equals(baseTableDir, currentBaseDir)
                    && Chars.equals(baseColumnName, currentBaseCol)
                    && Chars.equals(viewColumnName, currentViewCol)) {
                assert baseToViewKey.isOpen();
                return PREPARE_KEPT;
            }

            final boolean wasInitialized = isInitialized;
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
            isInitialized = false;
            try {
                baseToViewKey.restoreInitialCapacity();
                isInitialized = true;
            } catch (CairoException e) {
                if (CairoException.isCairoOomError(e)) {
                    close();
                    LOG.info().$("materialized view symbol translation cache disabled due to OOM [column=")
                            .$safe(currentViewCol).I$();
                    return PREPARE_FAILED_OOM;
                }
                throw e;
            }
            return wasInitialized ? PREPARE_RESET : PREPARE_KEPT;
        }

        void put(int baseKey, int viewKey) {
            assert baseKey >= 0 && viewKey >= 0;
            if (isOomStopped) {
                if (baseToViewKey.putIfPageExists(baseKey, viewKey) && baseKey > maxCachedBaseKey) {
                    maxCachedBaseKey = baseKey;
                }
                return;
            }
            try {
                baseToViewKey.put(baseKey, viewKey);
                if (baseKey > maxCachedBaseKey) {
                    maxCachedBaseKey = baseKey;
                }
            } catch (CairoException e) {
                if (CairoException.isCairoOomError(e)) {
                    isOomStopped = true;
                    LOG.info().$("materialized view symbol translation cache stopped growing due to OOM [column=")
                            .$safe(viewColumnName)
                            .$(", size=").$(baseToViewKey.size()).I$();
                    return;
                }
                throw e;
            }
        }

        int size() {
            return isInitialized ? baseToViewKey.size() : 0;
        }
    }
}
