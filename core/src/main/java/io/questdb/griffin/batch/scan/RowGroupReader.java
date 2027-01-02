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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Reads and decodes a few rows of a row group of a Parquet partition, apart from the windows of a morsel: the timestamps
 * that the search of an interval compares, see {@link IoRowGroups}, or the rows a consumer kept by locator, see
 * {@link IoFetchedRowGroups}. It decodes the columns of its mapping from the {@link ChunkStorage} it is given.
 */
final class RowGroupReader implements QuietCloseable {
    // the query columns the reader decodes and their types, borrowed from its owner
    private final ColumnMapping columnMapping;
    private final IntList columnTypes;
    private final ParquetMorselDecoder decoder;
    private final MorselFrame frame;
    private final ParquetDecodeProgress progress = new ParquetDecodeProgress();
    private final ParquetColumnResolver resolver;
    private int serial;
    private @Nullable ChunkStorage storage;

    /**
     * {@code metadata}: that of the scan whose rows the reader reads.
     */
    RowGroupReader(CairoConfiguration configuration, RecordMetadata metadata, ColumnMapping columnMapping, IntList columnTypes) {
        this.columnMapping = columnMapping;
        this.columnTypes = columnTypes;
        this.decoder = new ParquetMorselDecoder(configuration, columnMapping, columnTypes, null, false);
        this.frame = new MorselFrame(metadata);
        this.resolver = new ParquetColumnResolver(configuration);
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(release(null));
        Misc.free(decoder);
        Misc.free(progress);
    }

    /**
     * Decodes rows {@code [rowLo, rowHi)} of the row group, whose bytes {@link #read} has read.
     */
    PageFrameMemory decode(int rowLo, int rowHi) {
        return decoder.decode(frame, null, rowLo, rowHi, progress);
    }

    /**
     * Decodes the {@code rows} of the row group, which ascend and whose bytes {@link #read} has read, one after the other.
     * The values do not point into the storage, and the reader keeps no decompressed page.
     */
    PageFrameMemory decodeRows(DirectLongList rows) {
        final PageFrameMemory memory = decoder.decodePacked(frame, null, true, rows.getAddress(), (int) rows.size(), true, progress);
        progress.forget();
        return memory;
    }

    /**
     * Decodes every row of the row group, whose bytes {@link #read} has read. The storage tells whether the values point into
     * it, see {@link io.questdb.cairo.read.ChunkWindow#isReferenced()}.
     */
    PageFrameMemory decodeWhole() {
        storage.window.resetReferenced();
        final PageFrameMemory memory = decode(0, (int) frame.getFrameSize());
        progress.forget();
        return memory;
    }

    long getCapacity() {
        return decoder.getCapacity(true);
    }

    /**
     * Resolves the columns of the mapping in the file of the row group.
     */
    ParquetColumnResolver getColumnResolver() {
        return resolver;
    }

    /**
     * The bytes that the rows of the last decode take.
     */
    long getRowBytes() {
        return decoder.getRowBytes();
    }

    @Nullable ChunkStorage getStorage() {
        return storage;
    }

    /**
     * Makes the reader read the row group of {@code rowCount} rows that {@code storage} holds, whose reference it takes.
     */
    void of(ChunkStorage storage, int rowCount) {
        assert this.storage == null;
        this.storage = storage;
        rewind();
        frame.of(storage.getDecoder(), storage.window.getRowGroup(), rowCount, 0, ++serial);
    }

    /**
     * Binds the reader to an execution, whose memory {@code tracker} charges, and to the columns its owner maps for it.
     */
    void open(@Nullable MemoryTracker tracker) {
        decoder.setMemoryTracker(tracker);
        resolver.of(columnMapping, columnTypes, null);
    }

    /**
     * Whether the storage holds what a decode of rows {@code [rowLo, rowHi)}, or of the {@code rows} among them unless null,
     * needs, see {@link ChunkStorage#read}.
     */
    boolean read(int rowLo, int rowHi, @Nullable DirectLongList rows) {
        final boolean hasRows = rows != null;
        return storage.read(resolver, null, true, rowLo, rowHi, hasRows ? rows.getAddress() : 0, hasRows ? rows.size() : 0, progress);
    }

    /**
     * Lets go of the row group and of the execution.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        final ChunkStorage released = takeStorage();
        if (released != null) {
            failure = released.letGo(failure);
        }
        try {
            decoder.releaseQueryResources();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        return Misc.freeBestEffort(failure, resolver);
    }

    /**
     * Has the next decode start over in the row group.
     */
    void rewind() {
        progress.begin(false);
    }

    boolean hasStorage() {
        return storage != null;
    }

    /**
     * Gives the storage of the row group back, or null when the reader holds none. The last decode stays readable.
     */
    @Nullable ChunkStorage takeStorage() {
        final ChunkStorage taken = storage;
        storage = null;
        progress.forget();
        return taken;
    }
}
