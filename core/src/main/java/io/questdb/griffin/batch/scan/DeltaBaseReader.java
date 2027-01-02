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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypeDriver;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.read.ColumnWindow;
import io.questdb.cairo.read.FileReadQueue;
import io.questdb.cairo.read.FileWindow;
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.read.IoTableReader;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.cairo.sql.PartitionFrameDecoder;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Poolable base-partition reader for {@link IoDeltaMorselSource}, unifying Native
 * ({@link ColumnWindow}, contiguous or selected-survivor with compaction) and Parquet
 * ({@link ChunkStorage} + {@link RowGroupBuffers}, full or filtered decode) Delta base reads
 * across Phase 1, Phase 2, and preceding dedup windows with zero steady-state allocations.
 */
final class DeltaBaseReader {
    static final int BASE_VIEW_LONGS = 7;

    private final CairoConfiguration configuration;
    private final IntList colIds = new IntList();
    private final IntList colReaderIndexes = new IntList();
    private final IntList colTypes = new IntList();
    private final IntList colWindowIndexes = new IntList();
    private final LongList compactAllocAddrs = new LongList();
    private final LongList compactAllocSizes = new LongList();
    private final IoDeltaMorselSource owner;
    private final IntHashSet tmpColSet = new IntHashSet();
    private final LongList windowRelativeTops = new LongList();
    private final LongList windowRowLos = new LongList();
    private final ObjList<NativeWindowOwner> windows = new ObjList<>();

    // Parquet-mode state; ensureParquetState() allocates these lazily on the first Parquet read and reuses them across pooled windows.
    private @Nullable RowGroupBuffers buffers;
    private @Nullable ColumnMapping customMapping;
    private @Nullable IntList customTypes;
    private @Nullable DirectIntList decodeCols;
    private @Nullable DirectLongList dictColumnWords;
    private @Nullable ParquetDecodeProgress progress;
    private @Nullable ParquetColumnResolver resolver;

    private @Nullable MemoryTracker compactTracker;
    private long dedupSortVersion = ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET;
    private @Nullable DirectLongList filteredRows;
    private boolean hasDictColumns;
    private boolean isFiltered;
    private boolean isParquet;
    private boolean isSelectedMode;
    private @Nullable MemoryTracker memTracker;
    private int rowCount;
    private int selectedSurvivorCount;
    private @Nullable ChunkStorage storage;
    private long trackedNeededBytes;
    private long trackedReadBytes;

    DeltaBaseReader(CairoConfiguration configuration, IoDeltaMorselSource owner) {
        this.configuration = configuration;
        this.owner = owner;
    }

    static void addBaseView(DirectLongList out, int colId, int colType, long dataAddr, long dataSize, long auxAddr, long auxSize, long top) {
        out.add(colId);
        out.add(colType);
        out.add(dataAddr);
        out.add(dataSize);
        out.add(auxAddr);
        out.add(auxSize);
        out.add(top);
    }

    static int findDeltaReaderColumn(TableReaderMetadata tableMeta, IntList deltaColumnIndexes, int colId, int colType) {
        final int normalizedType = normalizeType(colType);
        for (int i = 0, n = deltaColumnIndexes.size(); i < n; i++) {
            final int tableCol = deltaColumnIndexes.getQuick(i);
            if (tableMeta.getOriginalWriterIndex(tableCol) == colId
                    && normalizeType(tableMeta.getColumnType(tableCol)) == normalizedType) {
                return i;
            }
        }
        return -1;
    }

    // Thread-safe read-only lookup over shared ParquetMetaFileReader (avoids its non-thread-safe lazy id map).
    static int findParquetColumn(ParquetMetaFileReader pqMeta, int colId) {
        if (colId < 0) {
            return -1;
        }
        for (int c = 0, n = pqMeta.getColumnCount(); c < n; c++) {
            final int id = pqMeta.getColumnId(c);
            if ((id < 0 ? c : id) == colId) {
                return c;
            }
        }
        return -1;
    }

    static int normalizeType(int colType) {
        return ColumnType.tagOf(colType) == ColumnType.VARCHAR_SLICE ? ColumnType.VARCHAR : colType;
    }

    boolean advance() {
        if (isParquet) {
            if (storage == null) {
                return true;
            }
            final boolean isReady = storage.read(resolver, null, true, 0, rowCount,
                    isFiltered ? filteredRows.getAddress() : 0, isFiltered ? filteredRows.size() : 0, progress);
            if (isReady) {
                trackedReadBytes = storage.window.getReadBytes();
                trackedNeededBytes = storage.window.getNeededBytes();
            }
            return isReady;
        }
        boolean isReady = true;
        for (int i = 0, n = windows.size(); i < n; i++) {
            isReady &= windows.getQuick(i).window.advance();
        }
        return isReady;
    }

    int bindSelectedColumnView(
            MorselReaderBase reader,
            ColumnView view,
            int colId,
            int scanCol,
            int startSlot,
            int count,
            boolean isBackward,
            BatchView output,
            int mappingSlot,
            @Nullable BufferOwner pinOwner
    ) {
        assert !isParquet && isSelectedMode;
        for (int i = 0, n = colIds.size(); i < n; i++) {
            if (colIds.getQuick(i) == colId) {
                final int readerCol = colReaderIndexes.getQuick(i);
                final ColumnWindow win = windows.getQuick(colWindowIndexes.getQuick(i)).window;
                if (win.isAbsent(readerCol)) {
                    MorselReaderBase.clearAbsentView(view);
                    return 0;
                }
                reader.bindColumnView(view, scanCol, false, win.getDataAddress(readerCol), win.getDataSize(readerCol),
                        win.getAuxAddress(readerCol), win.getAuxSize(readerCol), pinOwner);
                final long slots = win.getSlotAddress(readerCol) + (long) startSlot * Integer.BYTES;
                return MorselReaderBase.mapBackwardSlots(view, slots, count, isBackward, pinOwner, output, mappingSlot);
            }
        }
        return -1;
    }

    int buildPhase2Views(int rg, int rgRows, DirectLongList survivorLongs, DirectLongList outViews, @Nullable LongList outDictIds, @Nullable MemoryTracker tracker) {
        if (isParquet) {
            Throwable primary = null;
            try {
                decodeParquet(rg, rgRows, -1, survivorLongs, outViews, outDictIds);
            } catch (Throwable th) {
                primary = th;
                throw th;
            } finally {
                final Throwable err = detachParquetDecoder(primary);
                if (primary == null) {
                    CairoException.rethrowCleanupFailure(err);
                }
            }
            return PartitionFrameDecoder.REMAINING_BASE_LAYOUT_COMPACT_SURVIVORS;
        }
        if (outDictIds != null) {
            outDictIds.clear();
        }
        if (!isSelectedMode) {
            buildNativeBaseViews(-1, outViews);
            return PartitionFrameDecoder.REMAINING_BASE_LAYOUT_WINDOW_INDEXED;
        }
        compactTracker = tracker;
        outViews.reopen();
        outViews.clear();
        for (int i = 0, n = colIds.size(); i < n; i++) {
            final int readerCol = colReaderIndexes.getQuick(i);
            final ColumnWindow win = windows.getQuick(colWindowIndexes.getQuick(i)).window;
            if (!win.isAbsent(readerCol)) {
                compactSelectedColumn(colIds.getQuick(i), colTypes.getQuick(i), win, readerCol, outViews);
            }
        }
        return PartitionFrameDecoder.REMAINING_BASE_LAYOUT_COMPACT_SURVIVORS;
    }

    @Nullable Throwable close(@Nullable Throwable failure) {
        failure = resetForPool(failure);
        return closeProgress(failure);
    }

    @Nullable Throwable closeProgress(@Nullable Throwable failure) {
        final ParquetDecodeProgress released = progress;
        progress = null;
        return Misc.freeBestEffort(failure, released);
    }

    void decodeOrBuildViews(int rg, int rgRows, int tsColId, DirectLongList outViews, @Nullable LongList outDictIds) {
        if (isParquet) {
            decodeParquet(rg, rgRows, tsColId, null, outViews, outDictIds);
            return;
        }
        if (outDictIds != null) {
            outDictIds.clear();
        }
        dedupSortVersion = ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET;
        buildNativeBaseViews(tsColId, outViews);
    }

    /**
     * Detaches the Parquet decoder's metadata binding while keeping {@link #storage}'s window
     * chunk buffers alive for borrowed downstream batches. Must run before the owning
     * {@link IoPartition} is released.
     */
    @Nullable Throwable detachParquetDecoder(@Nullable Throwable failure) {
        return storage != null ? storage.detachDecoders(failure) : failure;
    }

    long getCapacity() {
        if (isParquet) {
            return (buffers != null ? buffers.getRetainedCapacity(true) : 0)
                    + (storage != null ? storage.getCapacity() : 0)
                    + (decodeCols != null ? decodeCols.getCapacity() * Integer.BYTES : 0)
                    + (dictColumnWords != null ? dictColumnWords.getCapacity() * Long.BYTES : 0);
        }
        long total = 0;
        for (int i = 0, n = windows.size(); i < n; i++) {
            total += windows.getQuick(i).getCapacity();
        }
        for (int i = 0, n = compactAllocSizes.size(); i < n; i++) {
            total += compactAllocSizes.getQuick(i);
        }
        return total;
    }

    long getDedupSortVersion() {
        return dedupSortVersion;
    }

    long getNeededBytes() {
        if (isParquet) {
            return trackedNeededBytes;
        }
        long total = 0;
        for (int i = 0, n = windows.size(); i < n; i++) {
            total += windows.getQuick(i).window.getNeededBytes();
        }
        return total;
    }

    @Nullable ParquetDecodeProgress getParquetProgress() {
        return isParquet ? progress : null;
    }

    @Nullable ChunkStorage getParquetStorage() {
        return isParquet ? storage : null;
    }

    long getReadBytes() {
        if (isParquet) {
            return trackedReadBytes;
        }
        long total = 0;
        for (int i = 0, n = windows.size(); i < n; i++) {
            total += windows.getQuick(i).window.getReadBytes();
        }
        return total;
    }

    boolean isNativeSelectedMode() {
        return !isParquet && isSelectedMode;
    }

    @Nullable Throwable resetForPool(@Nullable Throwable failure) {
        for (int i = 0, n = windows.size(); i < n; i++) {
            try {
                failure = windows.getQuick(i).letGo(failure);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        windows.clear();
        for (int i = 0, n = compactAllocAddrs.size(); i < n; i++) {
            final long addr = compactAllocAddrs.getQuick(i);
            if (addr != 0) {
                try {
                    Unsafe.free(addr, compactAllocSizes.getQuick(i), MemoryTag.NATIVE_TABLE_READER, compactTracker);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
        }
        compactAllocAddrs.clear();
        compactAllocSizes.clear();
        clearNativeColumns();
        compactTracker = null;
        isParquet = false;
        isSelectedMode = false;
        selectedSurvivorCount = 0;

        if (buffers != null) {
            failure = Misc.freeBestEffort(failure, buffers);
            try {
                buffers.setMemoryTracker(null);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        if (decodeCols != null) {
            failure = Misc.freeBestEffort(failure, decodeCols);
            try {
                decodeCols.setMemoryTracker(null);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        if (dictColumnWords != null) {
            failure = Misc.freeBestEffort(failure, dictColumnWords);
            try {
                dictColumnWords.setMemoryTracker(null);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        if (progress != null) {
            try {
                progress.forget();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        if (resolver != null) {
            failure = Misc.freeBestEffort(failure, resolver);
        }
        if (storage != null) {
            final ChunkStorage released = storage;
            storage = null;
            try {
                released.window.dropQueuedReads();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            try {
                failure = released.letGo(failure);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        filteredRows = null;
        hasDictColumns = false;
        isFiltered = false;
        rowCount = 0;
        trackedReadBytes = 0;
        trackedNeededBytes = 0;
        dedupSortVersion = ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET;
        memTracker = null;
        return failure;
    }

    void startFull(IoTableScan scan, RecordMetadata scanMeta, IoPartition part, int rg, long rowLo, long rowHi,
                   DirectIntList requiredCols, int rgRows, boolean isDictAllowed, FileWindow.Listener listener, @Nullable MemoryTracker tracker) {
        memTracker = tracker;
        if (part.isParquet()) {
            startParquet(scan, scanMeta, part, rg, requiredCols, rgRows, null, isDictAllowed, listener);
        } else {
            startNative(scan, part, rowLo, rowHi, requiredCols, null, listener);
        }
    }

    void startPhase2(IoTableScan scan, RecordMetadata scanMeta, IoPartition part, int rg, long rowLo, long rowHi,
                     DirectIntList requiredCols, int rgRows, DirectIntList survivors, DirectLongList survivorLongs,
                     boolean isDictAllowed, FileWindow.Listener listener, @Nullable MemoryTracker tracker) {
        memTracker = tracker;
        if (part.isParquet()) {
            final long survivorCount = survivors.size();
            survivorLongs.setMemoryTracker(tracker);
            survivorLongs.reopen();
            survivorLongs.clear();
            survivorLongs.ensureCapacity(survivorCount);
            for (long i = 0; i < survivorCount; i++) {
                survivorLongs.add(Integer.toUnsignedLong(survivors.get(i)));
            }
            startParquet(scan, scanMeta, part, rg, requiredCols, rgRows, survivorLongs, isDictAllowed, listener);
            return;
        }
        // Sparse (< 50% survivors): read only hit disk blocks via ColumnWindow.readRows and compact.
        // Dense (>= 50% survivors): read contiguous range once with zero copy.
        startNative(scan, part, rowLo, rowHi, requiredCols, survivors.size() * 2L < (rowHi - rowLo) ? survivors : null, listener);
    }

    private static boolean isScanDictColumnId(RecordMetadata scanMeta, ColumnMapping scanMapping, IntHashSet scanDictCols, int colId) {
        for (int q = 0, n = scanMeta.getColumnCount(); q < n; q++) {
            if (scanDictCols.contains(q) && scanMapping.getOriginalWriterIndex(q) == colId) {
                return true;
            }
        }
        return false;
    }

    private long allocCompact(long size) {
        final long actual = Math.max(1L, size);
        final long addr = Unsafe.malloc(actual, MemoryTag.NATIVE_TABLE_READER, compactTracker);
        compactAllocAddrs.add(addr);
        compactAllocSizes.add(actual);
        return addr;
    }

    private void buildNativeBaseViews(int tsColId, DirectLongList outViews) {
        outViews.reopen();
        outViews.clear();
        for (int i = 0, n = colIds.size(); i < n; i++) {
            final int colId = colIds.getQuick(i);
            final int colType = colTypes.getQuick(i);
            final int readerCol = colReaderIndexes.getQuick(i);
            final int winIdx = colWindowIndexes.getQuick(i);
            final ColumnWindow win = windows.getQuick(winIdx).window;
            final long top = windowRelativeTops.getQuick(winIdx);
            if (win.isAbsent(readerCol)) {
                if (colId == tsColId) {
                    addBaseView(outViews, colId, colType, 0, 0, 0, 0, top);
                }
                continue;
            }
            addBaseView(outViews, colId, colType, win.getDataAddress(readerCol), win.getDataSize(readerCol),
                    win.getAuxAddress(readerCol), win.getAuxSize(readerCol), top);
        }
    }

    private void clearNativeColumns() {
        colIds.clear();
        colReaderIndexes.clear();
        colTypes.clear();
        colWindowIndexes.clear();
        windowRelativeTops.clear();
        windowRowLos.clear();
    }

    private void compactSelectedColumn(int colId, int colType, ColumnWindow win, int readerCol, DirectLongList outViews) {
        final int count = selectedSurvivorCount;
        final long slotsAddr = win.getSlotAddress(readerCol);
        final long srcData = win.getDataAddress(readerCol);
        if (!ColumnType.isVarSize(colType)) {
            final int width = ColumnType.sizeOf(colType);
            final long outSize = (long) count * width;
            final long outAddr = allocCompact(outSize);
            switch (width) {
                case Long.BYTES -> {
                    for (int i = 0; i < count; i++) {
                        Unsafe.putLong(outAddr + (long) i * Long.BYTES, Unsafe.getLong(srcData + (long) Unsafe.getInt(slotsAddr + (long) i * Integer.BYTES) * Long.BYTES));
                    }
                }
                case Integer.BYTES -> {
                    for (int i = 0; i < count; i++) {
                        Unsafe.putInt(outAddr + (long) i * Integer.BYTES, Unsafe.getInt(srcData + (long) Unsafe.getInt(slotsAddr + (long) i * Integer.BYTES) * Integer.BYTES));
                    }
                }
                case Short.BYTES -> {
                    for (int i = 0; i < count; i++) {
                        Unsafe.putShort(outAddr + (long) i * Short.BYTES, Unsafe.getShort(srcData + (long) Unsafe.getInt(slotsAddr + (long) i * Integer.BYTES) * Short.BYTES));
                    }
                }
                case Byte.BYTES -> {
                    for (int i = 0; i < count; i++) {
                        Unsafe.putByte(outAddr + i, Unsafe.getByte(srcData + Unsafe.getInt(slotsAddr + (long) i * Integer.BYTES)));
                    }
                }
                case 16 -> {
                    for (int i = 0; i < count; i++) {
                        final long s = srcData + (long) Unsafe.getInt(slotsAddr + (long) i * Integer.BYTES) * 16L;
                        final long d = outAddr + (long) i * 16L;
                        Unsafe.putLong(d, Unsafe.getLong(s));
                        Unsafe.putLong(d + Long.BYTES, Unsafe.getLong(s + Long.BYTES));
                    }
                }
                case 32 -> {
                    for (int i = 0; i < count; i++) {
                        final long s = srcData + (long) Unsafe.getInt(slotsAddr + (long) i * Integer.BYTES) * 32L;
                        final long d = outAddr + (long) i * 32L;
                        Unsafe.putLong(d, Unsafe.getLong(s));
                        Unsafe.putLong(d + 8L, Unsafe.getLong(s + 8L));
                        Unsafe.putLong(d + 16L, Unsafe.getLong(s + 16L));
                        Unsafe.putLong(d + 24L, Unsafe.getLong(s + 24L));
                    }
                }
                default -> {
                    for (int i = 0; i < count; i++) {
                        Unsafe.copyMemory(srcData + (long) Unsafe.getInt(slotsAddr + (long) i * Integer.BYTES) * width, outAddr + (long) i * width, width);
                    }
                }
            }
            addBaseView(outViews, colId, colType, outAddr, outSize, 0, 0, 0);
            return;
        }
        // Variable-size column: VARCHAR and ARRAY rebase 16-byte aux entries in place over pinned srcData;
        // STRING / BINARY copy payload into dense (N + 1) offset table.
        final long srcAux = win.getAuxAddress(readerCol);
        final long srcDataSize = win.getDataSize(readerCol);
        final int tag = ColumnType.tagOf(colType);
        if (tag == ColumnType.VARCHAR || tag == ColumnType.ARRAY) {
            final long outAuxSize = (long) count * 16L;
            final long outAux = allocCompact(outAuxSize);
            long origin = 0;
            if (count > 0) {
                final long e0 = srcAux + (long) Unsafe.getInt(slotsAddr) * 16L;
                if (tag == ColumnType.VARCHAR) {
                    final long w00 = Unsafe.getLong(e0);
                    if ((w00 & 5L) == 0) {
                        origin = Unsafe.getLong(e0 + Long.BYTES) >>> 16;
                    }
                } else if ((Unsafe.getLong(e0 + Long.BYTES) & 0xFFFF_FFFFL) > 0) {
                    origin = Unsafe.getLong(e0) & 0xFFFF_FFFF_FFFFL;
                }
            }
            long lastOff = 0;
            for (int i = 0; i < count; i++) {
                final long srcEntry = srcAux + (long) Unsafe.getInt(slotsAddr + (long) i * Integer.BYTES) * 16L;
                final long dstEntry = outAux + (long) i * 16L;
                final long w0 = Unsafe.getLong(srcEntry);
                final long w1 = Unsafe.getLong(srcEntry + Long.BYTES);
                if (tag == ColumnType.VARCHAR) {
                    Unsafe.putLong(dstEntry, w0);
                    if ((w0 & 5L) != 0) {
                        Unsafe.putLong(dstEntry + Long.BYTES, (w1 & 0xFFFFL) | (lastOff << 16));
                    } else {
                        final long rebasedOff = (w1 >>> 16) - origin;
                        Unsafe.putLong(dstEntry + Long.BYTES, (w1 & 0xFFFFL) | (rebasedOff << 16));
                        lastOff = rebasedOff + ((w0 >>> 4) & 0x0FFF_FFFFL);
                    }
                } else {
                    final long len = w1 & 0xFFFF_FFFFL;
                    final long off = len == 0 ? lastOff : (w0 & 0xFFFF_FFFF_FFFFL) - origin;
                    Unsafe.putLong(dstEntry, (w0 & ~0xFFFF_FFFF_FFFFL) | (off & 0xFFFF_FFFF_FFFFL));
                    Unsafe.putLong(dstEntry + Long.BYTES, w1);
                    if (len > 0) {
                        lastOff = off + len;
                    }
                }
            }
            final long outDataSize = srcDataSize - origin;
            addBaseView(outViews, colId, colType, outDataSize > 0 ? srcData + origin : 0, outDataSize, outAux, outAuxSize, 0);
        } else {
            final ColumnTypeDriver driver = ColumnType.getDriver(colType);
            final long outAuxSize = driver.getAuxVectorSize(count);
            final long outAux = allocCompact(outAuxSize);
            long totalData = 0;
            for (int i = 0; i < count; i++) {
                final int slot = Unsafe.getInt(slotsAddr + (long) i * Integer.BYTES);
                totalData += Math.max(0L, driver.getDataVectorSizeAt(srcAux, slot) - driver.getDataVectorOffset(srcAux, slot));
            }
            final long outData = totalData > 0 ? allocCompact(totalData) : 0;
            long writeOff = 0;
            Unsafe.putLong(outAux, 0L);
            for (int i = 0; i < count; i++) {
                final int slot = Unsafe.getInt(slotsAddr + (long) i * Integer.BYTES);
                final long dLo = driver.getDataVectorOffset(srcAux, slot);
                final long len = Math.max(0L, driver.getDataVectorSizeAt(srcAux, slot) - dLo);
                if (len > 0) {
                    Unsafe.copyMemory(srcData + dLo, outData + writeOff, len);
                }
                writeOff += len;
                Unsafe.putLong(outAux + (long) (i + 1) * Long.BYTES, writeOff);
            }
            addBaseView(outViews, colId, colType, outData, totalData, outAux, outAuxSize, 0);
        }
    }

    private void decodeParquet(int rg, int rgRows, int tsColId, @Nullable DirectLongList survivorLongs, DirectLongList outViews, @Nullable LongList outDictIds) {
        outViews.reopen();
        outViews.clear();
        if (outDictIds != null) {
            outDictIds.clear();
        }
        if (storage == null || decodeCols == null || decodeCols.size() == 0) {
            return;
        }
        final ParquetPartitionDecoder pqDecoder = storage.getPartitionDecoder();
        if (survivorLongs == null) {
            dedupSortVersion = pqDecoder.metadata().getRowGroupDedupSortVersion(rg);
        }
        buffers.setMemoryTracker(memTracker);
        buffers.reopen();
        if (hasDictColumns) {
            pqDecoder.setDictColumns(dictColumnWords);
        }
        try {
            if (survivorLongs != null) {
                pqDecoder.decodeRowGroupWithRowFilter(buffers, 0, decodeCols, rg, 0, rgRows, survivorLongs.getAddress(), survivorLongs.size(), true);
            } else {
                pqDecoder.decodeRowGroup(buffers, decodeCols, rg, 0, rgRows, progress, true);
            }
        } finally {
            if (hasDictColumns) {
                pqDecoder.setDictColumns(null);
            }
        }
        for (int slot = 0, count = (int) (decodeCols.size() >>> 1); slot < count; slot++) {
            final int colId = pqDecoder.getColumnId(decodeCols.get(2L * slot));
            final int colType = decodeCols.get(2L * slot + 1);
            final long dataSize = buffers.getChunkDataSize(slot);
            final long auxSize = buffers.getChunkAuxSize(slot);
            if (dataSize != 0 || auxSize != 0 || (survivorLongs == null && colId == tsColId)) {
                addBaseView(outViews, colId, colType, buffers.getChunkDataPtr(slot), dataSize, buffers.getChunkAuxPtr(slot), auxSize, 0);
                if (outDictIds != null) {
                    outDictIds.add(buffers.getChunkDictId(slot));
                }
            }
        }
    }

    private void ensureParquetState() {
        if (buffers == null) {
            buffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
            customMapping = new ColumnMapping();
            customTypes = new IntList();
            decodeCols = new DirectIntList(32, MemoryTag.NATIVE_TABLE_READER, true);
            dictColumnWords = new DirectLongList(1, MemoryTag.NATIVE_TABLE_READER, true);
            resolver = new ParquetColumnResolver(configuration);
        }
        if (progress == null) {
            progress = new ParquetDecodeProgress();
        }
    }

    private void startNative(IoTableScan scan, IoPartition part, long rowLo, long rowHi, DirectIntList requiredCols,
                             @Nullable DirectIntList windowSurvivors, FileWindow.Listener listener) {
        isParquet = false;
        isSelectedMode = windowSurvivors != null;
        selectedSurvivorCount = isSelectedMode ? (int) windowSurvivors.size() : 0;
        final IoTableReader deltaReader = scan.getDeltaIoReader();
        final TableReaderMetadata tableMeta = deltaReader.getTableReader().getMetadata();
        final IntList deltaCols = scan.getDeltaColumnIndexes();
        final FileReadQueue q = scan.getQueue();
        for (long i = 0, n = requiredCols.size(); i < n; i += 2) {
            final int colId = requiredCols.get(i);
            final int colType = requiredCols.get(i + 1);
            final int readerCol = findDeltaReaderColumn(tableMeta, deltaCols, colId, colType);
            if (readerCol < 0) {
                continue;
            }
            final long top = part.getTop(readerCol);
            if (top >= rowHi) {
                continue;
            }
            if (isSelectedMode && top > rowLo) {
                // Column top falls inside (rowLo, rowHi): fall back to contiguous read for exactness.
                clearNativeColumns();
                startNative(scan, part, rowLo, rowHi, requiredCols, null, listener);
                return;
            }
            final int winIdx;
            if (isSelectedMode) {
                winIdx = 0;
            } else {
                final long effectiveLo = Math.max(rowLo, top);
                final int existing = windowRowLos.indexOf(effectiveLo);
                if (existing < 0) {
                    winIdx = windows.size();
                    windowRowLos.add(effectiveLo);
                    windowRelativeTops.add(effectiveLo - rowLo);
                    windows.add(owner.takeNativeWindowOwner(deltaReader, q, memTracker, listener, false));
                } else {
                    winIdx = existing;
                }
            }
            colIds.add(colId);
            colTypes.add(colType);
            colReaderIndexes.add(readerCol);
            colWindowIndexes.add(winIdx);
        }
        if (isSelectedMode) {
            if (colIds.size() == 0) {
                return;
            }
            final NativeWindowOwner winOwner = owner.takeNativeWindowOwner(deltaReader, q, memTracker, listener, true);
            windows.add(winOwner);
            windowRowLos.add(rowLo);
            windowRelativeTops.add(0L);
            winOwner.rows.reopen();
            winOwner.rows.clear();
            winOwner.rows.ensureCapacity(selectedSurvivorCount);
            for (int i = 0; i < selectedSurvivorCount; i++) {
                winOwner.rows.add(windowSurvivors.get(i));
            }
            tmpColSet.clear();
            for (int c = 0, cn = colReaderIndexes.size(); c < cn; c++) {
                tmpColSet.add(colReaderIndexes.getQuick(c));
            }
            winOwner.window.readRows(part, rowLo, rowHi, tmpColSet, winOwner.rows);
            return;
        }
        for (int w = 0, wn = windows.size(); w < wn; w++) {
            tmpColSet.clear();
            for (int c = 0, cn = colWindowIndexes.size(); c < cn; c++) {
                if (colWindowIndexes.getQuick(c) == w) {
                    tmpColSet.add(colReaderIndexes.getQuick(c));
                }
            }
            final ColumnWindow cw = windows.getQuick(w).window;
            cw.read(part, windowRowLos.getQuick(w), rowHi, tmpColSet, null);
        }
    }

    private void startParquet(IoTableScan scan, RecordMetadata scanMeta, IoPartition part, int rg, DirectIntList requiredCols,
                              int rgRows, @Nullable DirectLongList survivorLongs, boolean isDictAllowed, FileWindow.Listener listener) {
        ensureParquetState();
        isParquet = true;
        isSelectedMode = false;
        isFiltered = survivorLongs != null;
        filteredRows = survivorLongs;
        rowCount = rgRows;
        trackedReadBytes = 0;
        trackedNeededBytes = 0;
        hasDictColumns = false;
        final ParquetMetaFileReader pqMeta = part.getParquetFile().getMetadata();
        final @Nullable IntHashSet scanDictCols = isDictAllowed ? scan.dictColumns() : null;
        final ColumnMapping scanMapping = scan.getColumnMapping();
        customMapping.clear();
        customTypes.clear();
        decodeCols.setMemoryTracker(memTracker);
        decodeCols.reopen();
        decodeCols.clear();
        for (long i = 0, n = requiredCols.size(); i < n; i += 2) {
            final int colId = requiredCols.get(i);
            final int colType = requiredCols.get(i + 1);
            final int pqCol = findParquetColumn(pqMeta, colId);
            if (pqCol >= 0) {
                customMapping.addColumn(customTypes.size(), colId, colId);
                customTypes.add(colType);
                decodeCols.add(pqCol);
                decodeCols.add(ColumnType.tagOf(colType) == ColumnType.VARCHAR ? ColumnType.VARCHAR_SLICE : colType);
            }
        }
        final int slotCount = (int) (decodeCols.size() >>> 1);
        if (slotCount == 0) {
            return;
        }
        if (scanDictCols != null && scanDictCols.size() > 0) {
            final int words = (slotCount + 63) >>> 6;
            for (int slot = 0; slot < slotCount; slot++) {
                if (decodeCols.get(2L * slot + 1) != ColumnType.VARCHAR_SLICE) {
                    continue;
                }
                final int pqCol = decodeCols.get(2L * slot);
                if (ColumnType.tagOf(pqMeta.getColumnType(pqCol)) == ColumnType.VARCHAR
                        && isScanDictColumnId(scanMeta, scanMapping, scanDictCols, customMapping.getOriginalWriterIndex(slot))) {
                    if (!hasDictColumns) {
                        dictColumnWords.setMemoryTracker(memTracker);
                        dictColumnWords.reopen();
                        dictColumnWords.setCapacity(words);
                        dictColumnWords.zero();
                        dictColumnWords.setPos(words);
                        hasDictColumns = true;
                    }
                    final int wordIdx = slot >>> 6;
                    dictColumnWords.set(wordIdx, dictColumnWords.get(wordIdx) | (1L << (slot & 63)));
                }
            }
        }
        resolver.of(customMapping, customTypes, null);
        progress.begin(false);
        storage = scan.openRowGroup(scan.getDeltaIoReader(), listener, part, rg, resolver, null, -1);
    }

    static final class NativeWindowOwner extends ReadStorage<ColumnWindow> {
        private final IoDeltaMorselSource home;

        NativeWindowOwner(IoDeltaMorselSource home) {
            super(new ColumnWindow());
            this.home = home;
        }

        @Override
        public @Nullable Throwable free(@Nullable Throwable failure) {
            Throwable clearErr = null;
            try {
                clearErr = clear(null);
            } catch (Throwable th) {
                clearErr = th;
            }
            try {
                rows.setMemoryTracker(null);
            } catch (Throwable th) {
                clearErr = Misc.foldCleanupFailure(clearErr, th);
            }
            if (clearErr == null) {
                home.recycleNativeWindowOwner(this);
            } else {
                failure = Misc.foldCleanupFailure(failure, clearErr);
            }
            return failure;
        }
    }
}
