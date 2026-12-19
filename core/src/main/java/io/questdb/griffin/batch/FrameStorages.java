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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntList;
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
    // the Parquet decoders the storages built in this execution, which only the thread that reads the source builds
    private long builtDecoders;
    // whether a storage holds values apart from its decode: the covered values of an index read, or the copies of the
    // candidate columns of a latest read
    private boolean hasValues;
    private boolean isExternal;
    private @Nullable FrameStorage storage;
    private MemoryTracker tracker;

    FrameStorages(CairoConfiguration configuration, ColumnMapping columnMapping, IntList columnTypes) {
        this.configuration = configuration;
        this.columnMapping = columnMapping;
        this.columnTypes = columnTypes;
        this.columnCount = columnTypes.size();
    }

    long builtDecoders() {
        return builtDecoders;
    }

    long builtStorages() {
        return pool.getBuiltStorages();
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
        }
    }

    /**
     * Ends the current morsel, whose storage held a window of a frame when {@code isWindowed}. Storage that published
     * batches still read stays with them while the source goes on with a spare, so ending a morsel copies nothing.
     */
    void finish(boolean isWindowed) {
        storage.isWindow = isWindowed;
        if (storage.isShared()) {
            detachStorage();
            return;
        }
        // the next morsel decodes into the memory of a window
        CairoException.rethrowCleanupFailure(isWindowed ? storage.park(null) : storage.clear(null));
    }

    long freshStorages() {
        return pool.getFreshStorages();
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
    void open(MemoryTracker tracker, boolean hasValues, boolean isExternal) {
        this.tracker = tracker;
        this.hasValues = hasValues;
        this.isExternal = isExternal;
        builtDecoders = 0;
        pool.open(tracker);
        openStorage();
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        if (storage != null) {
            final FrameStorage released = storage;
            storage = null;
            failure = released.release(failure);
        }
        failure = pool.release(failure);
        tracker = null;
        return failure;
    }

    /**
     * Frees the memory the source keeps for its next decodes once it has no more morsels to read: the warm storages and
     * the storage of the last morsel when no batch reads it.
     */
    void releaseSpareMemory() {
        Throwable failure = pool.freeWarm(null);
        if (storage != null && !storage.isShared()) {
            failure = storage.clear(failure);
        }
        CairoException.rethrowCleanupFailure(failure);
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
    static final class FrameStorage extends PooledStorage {
        private final FrameStorages home;
        ConvertedColumns convertedColumns;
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

        private FrameStorage(FrameStorages home) {
            this.home = home;
        }

        @Override
        public long getCapacity() {
            return (decoder != null ? decoder.getCapacity(false) : 0) + getOwnedCapacity();
        }

        /**
         * The decoder of the Parquet frames of the morsels of the storage, built with the first decode.
         */
        ParquetMorselDecoder decoder() {
            if (decoder == null) {
                decoder = new ParquetMorselDecoder(home.configuration, home.columnMapping, home.columnTypes, tracker, home.isExternal);
                home.builtDecoders++;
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
        }

        /**
         * The bytes that grow with the rows the storage holds, see {@link ParquetMorselDecoder#getRowBytes()}.
         */
        long getRowBytes() {
            return (decoder != null ? decoder.getRowBytes() : 0) + getOwnedCapacity();
        }

        @Override
        protected @Nullable Throwable free(@Nullable Throwable failure) {
            return home.pool.recycle(this, failure);
        }

        /**
         * Frees the memory of the morsel and keeps the storage for the next one.
         */
        @Override
        @Nullable Throwable clear(@Nullable Throwable failure) {
            if (decoder != null) {
                try {
                    decoder.clear();
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            failure = forgetOwned(failure);
            return Misc.freeBestEffort(failure, rows);
        }

        /**
         * Frees the memory the storage holds and lets go of the execution it served, its tracker and the decoders of the
         * files its decoder read, and keeps the storage for a later execution, which {@link #open} binds it to.
         */
        @Override
        @Nullable Throwable forgetExecution(@Nullable Throwable failure) {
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
            failure = Misc.freeBestEffort(failure, rows);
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
            keptBytes = 0;
            try {
                keptBytes = decoder != null ? decoder.park() : 0;
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            rows.clear();
            failure = forgetOwned(failure);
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
            return convertedColumns.getCapacity() + (values != null ? values.getOwnedSize() : 0) + rows.getCapacity() * Integer.BYTES;
        }

        private void open(MemoryTracker tracker) {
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
                }
                convertedColumns.of(home.columnCount, tracker);
                rows.setMemoryTracker(tracker);
                if (values != null) {
                    values.open(tracker);
                }
            }
            if (values == null && home.hasValues) {
                values = new BatchView(home.columnCount);
                values.open(tracker);
            }
        }
    }
}
