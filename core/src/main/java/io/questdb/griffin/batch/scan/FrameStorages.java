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

import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The storage one driver's {@link MorselSource} decodes its morsels into, which their batches retain: the storage the
 * source writes, and the storages back from their last batch, which a {@link MorselStoragePool} keeps for the next
 * decodes. Storage that published batches still read when the source moves on stays with them, and its last release
 * returns it to the pool: a storage of a window keeps the memory of its decode while the source has morsels to read and
 * the warm storages fit the window budget, so the source keeps at most a window budget of memory beyond what its
 * batches hold. The end of an execution frees the memory of every storage, also of one its batches return later, and
 * keeps the storages for the next execution of the source, which binds them and their decoders to its tracker rather
 * than building them again.
 */
final class FrameStorages {
    private final int columnCount;
    // the query columns of the scan and their types, which the decoders of the storages map, borrowed from the source
    private final ColumnMapping columnMapping;
    private final IntList columnTypes;
    private final CairoConfiguration configuration;
    private final MorselStoragePool<FrameStorage> pool = new MorselStoragePool<>(() -> new FrameStorage(this));
    // the query columns that may decode in aux-only mode (16-byte aux headers without payload), or null
    private @Nullable IntHashSet auxOnlyColumns;
    // the query columns that may decode directly into dictionary codes (LAYOUT_DICT), or null
    private @Nullable IntHashSet dictColumns;
    // whether a storage holds values apart from its decode: the covered values of an index read, or the copies of the
    // candidate columns of a latest read
    private boolean hasValues;
    private boolean isExternal;
    private @Nullable PlanAnalysis metrics;
    private @Nullable FrameStorage storage;
    private MemoryTracker tracker;

    FrameStorages(CairoConfiguration configuration, ColumnMapping columnMapping, IntList columnTypes) {
        this.configuration = configuration;
        this.columnMapping = columnMapping;
        this.columnTypes = columnTypes;
        this.columnCount = columnTypes.size();
    }

    /**
     * Makes the storage the source writes one that no batch reads: storage a published batch still reads stays with it,
     * and a spare takes its place.
     */
    void ensureWritable() {
        if (storage != null && storage.isShared()) {
            detachStorage();
        } else {
            openStorage();
            if (storage != null) {
                storage.resetCopiedBytes();
            }
        }
    }

    /**
     * Ends the current morsel, whose storage held a window of a frame, or of the rows an index read selected, when
     * {@code isWindowed}. Storage that published batches still read stays with them while the source goes on with a spare,
     * so ending a morsel copies nothing. When {@code isWindowed} and the storage is unshared, unique decompressed page
     * buffers recycle into {@code progress} so the next row group avoids re-allocating and zero-faulting fresh pages.
     */
    void finish(boolean isWindowed, @Nullable ParquetDecodeProgress progress) {
        storage.isWindow = isWindowed;
        if (storage.isShared()) {
            detachStorage();
            return;
        }
        // the next morsel decodes into the memory of a window
        CairoException.rethrowCleanupFailure(isWindowed ? storage.park(null, progress) : storage.clear(null));
    }

    @Nullable IntHashSet getAuxOnlyColumns() {
        return auxOnlyColumns;
    }

    /**
     * Keeps the memory of the storages back from their batches for the next decodes, until
     * {@link #releaseSpareMemory()}.
     */
    void keepMemory() {
        pool.keepMemory();
    }

    /**
     * Opens the storages of an execution; {@code hasValues}: whether a storage holds values apart from its decode.
     */
    void open(MemoryTracker tracker, boolean hasValues, boolean isExternal, @Nullable IntHashSet dictColumns, @Nullable IntHashSet auxOnlyColumns, @Nullable PlanAnalysis metrics) {
        this.tracker = tracker;
        this.hasValues = hasValues;
        this.isExternal = isExternal;
        this.dictColumns = dictColumns;
        this.auxOnlyColumns = auxOnlyColumns;
        this.metrics = metrics;
        pool.open(tracker, metrics);
        openStorage();
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        if (storage != null) {
            final FrameStorage released = storage;
            storage = null;
            failure = released.release(failure);
        }
        failure = pool.release(failure);
        metrics = null;
        tracker = null;
        return failure;
    }

    /**
     * Frees idle warm storages in the pool without touching the active morsel's storage.
     */
    void freeWarmStorages() {
        CairoException.rethrowCleanupFailure(pool.freeWarm(null));
    }

    /**
     * Frees the memory the source keeps for its next decodes: the warm storages and the storage of the last morsel when no
     * batch reads it. The source keeps the memory of those that its batches release from now on.
     */
    void freeSpareMemory() {
        CairoException.rethrowCleanupFailure(clearUnshared(pool.freeWarm(null)));
    }

    /**
     * As {@link #freeSpareMemory()}, once the source has no more morsels to read: it keeps no memory from now on.
     */
    void releaseSpareMemory() {
        CairoException.rethrowCleanupFailure(clearUnshared(pool.stopKeepingMemory(null)));
    }

    void setWarmByteLimit(long bytes) {
        pool.setByteLimit(bytes);
    }

    FrameStorage storage() {
        return storage;
    }

    /**
     * Takes a storage no batch reads, one that keeps the memory of an earlier decode when {@code isWarmTaken} and the
     * source has one.
     */
    FrameStorage takeSpare(boolean isWarmTaken) {
        final FrameStorage spare = pool.take(isWarmTaken);
        spare.acquire();
        spare.open(tracker);
        return spare;
    }

    /**
     * Makes the storage the source writes one that no batch reads, for a window of a frame or a batch of rows: the
     * storage of the window before it, which its batches may still read, keeps the memory of its decode once released.
     */
    FrameStorage takeWindow() {
        if (storage != null) {
            storage.isWindow = true;
        }
        ensureWritable();
        return storage;
    }

    private @Nullable Throwable clearUnshared(@Nullable Throwable failure) {
        return storage != null && !storage.isShared() ? storage.clear(failure) : failure;
    }

    private void detachStorage() {
        final FrameStorage detached = storage;
        storage = null;
        openStorage();
        CairoException.rethrowCleanupFailure(detached.release(null));
    }

    private void openStorage() {
        if (storage == null) {
            storage = takeSpare(true);
        }
    }

    /**
     * The storage of a morsel: its decoded pages, its converted values, the values it holds apart from its decode, and
     * its rows, which the morsel's batches retain. The source holds a reference while it writes the storage.
     */
    public static final class FrameStorage extends PooledStorage {
        private final FrameStorages home;
        // see getSharedPages
        private final LongList sharedPages = new LongList();
        ConvertedColumns convertedColumns;
        @Nullable DirectLongList deferredRowIds;
        DirectIntList rows;
        // the values the storage holds apart from its decode: the covered values of an index read, or the copies of the
        // candidate columns of a packed window of a latest read; null for a source that holds none
        @Nullable BatchView values;
        // whether the storage holds a window of a frame, which the window budget bounds, rather than a whole frame
        boolean isWindow;
        // decodes the Parquet frames of the morsels of the storage, built with the first decode
        private @Nullable ParquetMorselDecoder decoder;
        // whether the storage holds no memory and serves no execution, see forgetExecution()
        private boolean isShell;
        // the capacity the storage kept when it was parked, which a warm storage counts in the warm bytes of the pool
        private long keptBytes;
        // the pages of the file that the decoded values point into (ChunkStorage in explicit IO mode or SnapshotPages in mmap mode), or null
        private @Nullable BufferOwner pages;

        private FrameStorage(FrameStorages home) {
            this.home = home;
        }

        @Override
        public long getCapacity() {
            return (decoder != null ? decoder.getCapacity(false) : 0) + getOwnedCapacity();
        }

        /**
         * The decompressed pages that the values of the window point into, which hold rows of the windows beside it or a
         * dictionary.
         */
        @Override
        protected LongList getSharedPages() {
            return sharedPages;
        }

        /**
         * The pages of the file that the values of the window point into, which the windows of a row group share, or null.
         */
        @Override
        public @Nullable BufferOwner getPages() {
            return pages;
        }

        /**
         * Lazily allocates the per-morsel deferred row-id buffer used by key-ordered index scans over Parquet tables.
         */
        DirectLongList deferredRowIds() {
            if (deferredRowIds == null) {
                deferredRowIds = new DirectLongList(64, MemoryTag.NATIVE_DEFAULT, true);
            }
            deferredRowIds.setMemoryTracker(tracker);
            deferredRowIds.reopen();
            return deferredRowIds;
        }

        /**
         * The decoder of the Parquet frames of the morsels of the storage, built with the first decode.
         */
        ParquetMorselDecoder decoder() {
            if (decoder == null) {
                decoder = new ParquetMorselDecoder(home.configuration, home.columnMapping, home.columnTypes, tracker, home.isExternal, home.dictColumns, home.auxOnlyColumns);
                if (home.metrics != null) {
                    home.metrics.addMetric(PlanAnalysis.Metric.FRAME_DECODERS, 1);
                }
            }
            return decoder;
        }

        /**
         * Forgets what the storage decoded, so that its next decode starts afresh.
         */
        void forgetDecodes() {
            if (decoder != null) {
                decoder.clear();
            }
            convertedColumns.invalidate();
            CairoException.rethrowCleanupFailure(releasePages(null));
        }

        /**
         * The bytes that grow with the rows the storage holds, see {@link ParquetMorselDecoder#getRowBytes()}.
         */
        @Override
        public long getRowBytes() {
            return (decoder != null ? decoder.getRowBytes() : 0) + getOwnedCapacity();
        }

        @Override
        public boolean isPacked() {
            return decoder != null && decoder.isRowFiltered();
        }

        /**
         * Keeps the pages that the values of the window it decoded point into, in place of those of the last one:
         * {@code pages}, unless null, are those of the file.
         */
        void retainPages(@Nullable BufferOwner pages) {
            if (pages != null) {
                pages.retain();
            }
            final Throwable failure = releasePages(null);
            this.pages = pages;
            decoder.listSharedPages(sharedPages);
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        public @Nullable Throwable free(@Nullable Throwable failure) {
            return home.pool.recycle(this, failure);
        }

        /**
         * Frees the memory of the morsel and keeps the storage for the next one.
         */
        @Override
        @Nullable Throwable clear(@Nullable Throwable failure) {
            resetCopiedBytes();
            if (decoder != null) {
                try {
                    decoder.clear();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            failure = releasePages(forgetOwned(failure));
            failure = Misc.freeBestEffort(failure, deferredRowIds);
            return Misc.freeBestEffort(failure, rows);
        }

        /**
         * Frees the memory the storage holds and lets go of the execution it served, its tracker and the decoders of the
         * files its decoder read, and keeps the storage for a later execution, which {@link #open} binds it to.
         */
        @Override
        @Nullable Throwable forgetExecution(@Nullable Throwable failure) {
            resetCopiedBytes();
            isShell = true;
            if (decoder != null) {
                try {
                    decoder.releaseQueryResources();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            convertedColumns.close();
            if (values != null) {
                failure = values.release(failure);
            }
            failure = Misc.freeBestEffort(failure, deferredRowIds);
            if (deferredRowIds != null) {
                deferredRowIds.setMemoryTracker(null);
            }
            failure = releasePages(Misc.freeBestEffort(failure, rows));
            tracker = null;
            return failure;
        }

        @Override
        long getKeptBytes() {
            return keptBytes;
        }

        @Override
        boolean isParkable() {
            return isWindow;
        }

        /**
         * Forgets the morsel and keeps the storage, and the memory of the decoded frame and its rows, for the next one.
         */
        @Override
        @Nullable Throwable park(@Nullable Throwable failure) {
            return park(failure, null);
        }

        @Nullable Throwable park(@Nullable Throwable failure, @Nullable ParquetDecodeProgress progress) {
            resetCopiedBytes();
            keptBytes = 0;
            try {
                keptBytes = decoder != null ? decoder.park(progress) : 0;
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            rows.clear();
            if (deferredRowIds != null) {
                deferredRowIds.clear();
            }
            failure = releasePages(forgetOwned(failure));
            keptBytes += getOwnedCapacity();
            return failure;
        }

        private @Nullable Throwable forgetOwned(@Nullable Throwable failure) {
            if (convertedColumns.getCapacity() > 0) {
                try {
                    convertedColumns.of(home.columnCount, tracker);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            if (values != null) {
                failure = values.release(failure);
                values.open(tracker);
            }
            return failure;
        }

        private long getOwnedCapacity() {
            return convertedColumns.getCapacity()
                    + (values != null ? values.getOwnedSize() : 0)
                    + rows.getCapacity() * Integer.BYTES
                    + (deferredRowIds != null ? deferredRowIds.getCapacity() * Long.BYTES : 0);
        }

        private void open(MemoryTracker tracker) {
            resetCopiedBytes();
            this.tracker = tracker;
            if (convertedColumns == null) {
                convertedColumns = new ConvertedColumns();
                convertedColumns.of(home.columnCount, tracker);
                rows = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
                rows.setMemoryTracker(tracker);
            } else if (isShell) {
                isShell = false;
                if (decoder != null) {
                    decoder.setMemoryTracker(tracker);
                    decoder.setExternal(home.isExternal);
                    decoder.setAuxOnlyColumns(home.auxOnlyColumns);
                    decoder.setDictColumns(home.dictColumns);
                }
                convertedColumns.of(home.columnCount, tracker);
                rows.setMemoryTracker(tracker);
                if (deferredRowIds != null) {
                    deferredRowIds.setMemoryTracker(tracker);
                }
                if (values != null) {
                    values.open(tracker);
                }
            }
            if (values == null && home.hasValues) {
                values = new BatchView(home.columnCount);
                values.open(tracker);
            }
        }

        private @Nullable Throwable releasePages(@Nullable Throwable failure) {
            final BufferOwner released = pages;
            pages = null;
            sharedPages.clear();
            return released != null ? released.release(failure) : failure;
        }
    }
}
