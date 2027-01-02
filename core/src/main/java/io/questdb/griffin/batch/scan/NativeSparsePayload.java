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
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TxReader;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.read.ExtentPlan;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.engine.table.TablePageFrameCursor;
import io.questdb.std.DirectLongList;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntHashSet;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Rows;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;

/**
 * Materializes sparse variable-size native column payloads ({@code VARCHAR}, {@code STRING}, {@code BINARY},
 * {@code ARRAY}) via coalesced {@code pread}s over private {@code POSIX_FADV_RANDOM} file descriptors instead
 * of faulting on shared {@code MADV_NORMAL} mappings.
 * <p>
 * On Linux with large default readahead (e.g. 4 MiB), touching scattered strings in a cold {@code .d} mapping
 * amplifies sparse reads into full-column reads. Reading only coalesced extents through a separate file handle
 * advised with {@code POSIX_FADV_RANDOM} eliminates readahead amplification without altering shared mappings
 * used by sequential scans.
 * <p>
 * Emitted columns use their native layouts ({@code LAYOUT_VARCHAR}, {@code LAYOUT_STRING}, {@code LAYOUT_BINARY},
 * {@code LAYOUT_ARRAY}) backed by a pooled {@link SparseStorage} so every downstream Java and Rust operator
 * reads them with zero extra copies and full lease safety.
 */
final class NativeSparsePayload {
    // Minimum .d file size worth avoiding mmap readahead on (64 KiB = 16 OS pages).
    static final long MIN_DATA_FILE_BYTES = 64L << 10;
    // Coalesce adjacent sparse .d byte ranges separated by at most 16 KiB into one pread.
    private static final long COALESCE_GAP_BYTES = 16L << 10;
    // Hard cap per column per window so outlier multi-MiB values fall back to mmap.
    private static final long MAX_COLUMN_READ_BYTES = 16L << 20;
    private static final long OS_PAGE_BYTES = 4096L;
    private static final long SIZE_GRANULARITY = 4096L;
    private static final long SHRINK_MIN_BYTES = 64L << 10;
    private static final int SHRINK_RATIO = 4;
    // Activate pread only when 4 KiB page-aligned reads cover at most 25% of reference .d bytes.
    private static final int SPARSITY_DENOMINATOR = 4;
    // For ultra-sparse windows (<= 64 non-empty kept rows), compare against the full partition .d size
    // so even a 1-row lookup in a small window avoids 4 MiB synchronous mmap readahead.
    private static final int ULTRA_SPARSE_ROW_LIMIT = 64;
    private static final int VARCHAR_HEADER_FLAGS_WIDTH = 4;
    private static final int VARCHAR_HEADER_FLAG_INLINED = 1;
    private static final int VARCHAR_HEADER_NULL_OR_INLINED = VarcharTypeDriver.VARCHAR_HEADER_FLAG_NULL | VARCHAR_HEADER_FLAG_INLINED;
    private static final int VARCHAR_DATA_LENGTH_MASK = (1 << 28) - 1;
    // Per-driver warm buffer cap for SparseStorage pooling across windows.
    private static final long WARM_POOL_BYTE_LIMIT = 8L << 20;

    private final long[] cachedFds;
    private final int columnCount;
    private final CairoConfiguration configuration;
    private final ExtentPlan extentPlan = new ExtentPlan();
    // Per coalesced extent: [extLo, extHi, extBufOff]
    private final LongList extentLayout = new LongList();
    private final RecordMetadata metadata;
    private final MorselStoragePool<SparseStorage> pool = new MorselStoragePool<>(() -> new SparseStorage(this));
    // Non-empty [lo, hi) byte ranges for kept rows of the column currently being planned.
    private final LongList rangeBounds = new LongList();
    private final RangeView rangeView = new RangeView(rangeBounds);

    private int cachedPartitionIndex = -1;
    private @Nullable TableReader cachedReader;
    private @Nullable SparseStorage current;
    private FilesFacade ff;
    private boolean isPoolOpen;
    private @Nullable Path path;
    private @Nullable MemoryTracker tracker;

    NativeSparsePayload(CairoConfiguration configuration, RecordMetadata metadata) {
        this.configuration = configuration;
        this.ff = configuration.getFilesFacade();
        this.metadata = metadata;
        this.columnCount = metadata.getColumnCount();
        this.cachedFds = new long[columnCount];
        Arrays.fill(this.cachedFds, -1L);
    }

    /**
     * Whether {@code source}'s current native frame belongs to a plain on-disk native table partition
     * whose {@code .d} column files can be opened directly for sparse {@code pread}.
     */
    static boolean canOpen(MorselSource source) {
        final TableReader reader = resolveReader(source);
        if (reader == null || reader.hasCatalogPartitions()) {
            return false;
        }
        final int partitionIndex = Rows.toPartitionIndex(source.morselFrame.getRowIdOffset());
        if (partitionIndex < 0 || partitionIndex >= reader.getPartitionCount()) {
            return false;
        }
        if (reader.getPartitionFormat(partitionIndex) != PartitionFormat.NATIVE) {
            return false;
        }
        final TxReader txFile = reader.getTxFile();
        return !txFile.getPartitionHasDelta(partitionIndex) && !txFile.isPartitionDeltaActive(partitionIndex);
    }

    void ensureOpen(@Nullable MemoryTracker tracker) {
        if (!isPoolOpen) {
            openExecution(tracker);
        }
    }

    void freeSpareMemory() {
        Throwable failure = isPoolOpen ? pool.freeWarm(null) : null;
        if (current != null && !current.isShared()) {
            failure = releaseCurrent(failure);
        }
        failure = closeCachedFds(failure);
        CairoException.rethrowCleanupFailure(failure);
    }

    void freeWarmStorages() {
        if (isPoolOpen) {
            CairoException.rethrowCleanupFailure(pool.freeWarm(null));
        }
    }

    boolean hasCurrent() {
        return current != null;
    }

    boolean hasSpareMemory() {
        return isPoolOpen || current != null || cachedPartitionIndex != -1;
    }

    void keepMemory() {
        if (isPoolOpen) {
            pool.keepMemory();
        }
    }

    /**
     * Materializes sparse variable-size payload columns for {@code keptRows} (strictly ascending frame row
     * indexes within {@code [winLo, winHi)}) via coalesced {@code pread}s. Columns that are dense, all-inlined,
     * all-NULL, absent, or fail to allocate under a tight {@link MemoryTracker} limit are left unmaterialized
     * so the caller falls back cleanly to {@code morselFrame}.
     */
    void materialize(
            MorselSource source,
            LateFilterRows filter,
            IntHashSet auxOnlyPayloadCols,
            DirectLongList keptRows,
            int winLo,
            int winHi
    ) {
        releaseCurrent();
        final int keptCount = (int) keptRows.size();
        if (keptCount == 0 || winLo >= winHi) {
            return;
        }
        final TableReader reader = resolveReader(source);
        if (reader == null || reader.hasCatalogPartitions()) {
            return;
        }
        final int partitionIndex = Rows.toPartitionIndex(source.morselFrame.getRowIdOffset());
        if (partitionIndex < 0 || partitionIndex >= reader.getPartitionCount()
                || reader.getPartitionFormat(partitionIndex) != PartitionFormat.NATIVE) {
            return;
        }
        final TxReader txFile = reader.getTxFile();
        if (txFile.getPartitionHasDelta(partitionIndex) || txFile.isPartitionDeltaActive(partitionIndex)) {
            return;
        }

        final IntHashSet filterCols = filter.columns;
        final @Nullable IntHashSet early = source.scan.earlyColumns();
        final @Nullable IntHashSet scanAuxOnly = source.scan.auxOnlyColumns();
        final ColumnMapping columnMapping = source.columnMapping();
        final MorselFrame frame = source.morselFrame;

        for (int col = 0; col < columnCount; col++) {
            final int type = metadata.getColumnType(col);
            if (!ColumnType.isVarSize(type)) {
                continue;
            }
            if (early != null && !early.contains(col)) {
                continue;
            }
            if (!filter.isConsumed(col)) {
                continue;
            }
            if (scanAuxOnly != null && scanAuxOnly.contains(col)) {
                continue;
            }
            if (filterCols.contains(col) && !auxOnlyPayloadCols.contains(col)) {
                continue;
            }
            final long srcAux = frame.getAuxPageAddress(col);
            final long srcData = frame.getPageAddress(col);
            final long srcDataSize = frame.getPageSize(col);
            if (srcAux == 0 || srcData == 0 || srcDataSize < MIN_DATA_FILE_BYTES) {
                continue;
            }
            materializeColumn(
                    reader,
                    columnMapping,
                    partitionIndex,
                    col,
                    ColumnType.tagOf(type),
                    srcAux,
                    srcDataSize,
                    keptRows,
                    keptCount,
                    winLo,
                    winHi
            );
        }
    }

    void openExecution(@Nullable MemoryTracker tracker) {
        assert cachedPartitionIndex == -1 : "cached fds must be closed between executions";
        this.ff = configuration.getFilesFacade();
        this.tracker = tracker;
        pool.open(tracker);
        pool.setByteLimit(WARM_POOL_BYTE_LIMIT);
        isPoolOpen = true;
    }

    boolean publish(int col, ColumnView view) {
        final SparseStorage storage = current;
        if (storage == null || !storage.isMaterialized(col)) {
            return false;
        }
        view.of(
                storage.getLayout(col),
                storage.getDataAddress(col),
                storage.getDataUsed(col),
                storage.getAuxAddress(col),
                storage.getAuxUsed(col),
                null
        );
        view.setDataOwner(storage);
        return true;
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        failure = releaseCurrent(failure);
        if (isPoolOpen) {
            isPoolOpen = false;
            failure = pool.release(failure);
        }
        failure = closeCachedFds(failure);
        failure = Misc.freeBestEffort(failure, path);
        path = null;
        tracker = null;
        return failure;
    }

    void releaseCurrent() {
        CairoException.rethrowCleanupFailure(releaseCurrent(null));
    }

    void releaseSpareMemory() {
        Throwable failure = null;
        if (isPoolOpen) {
            failure = pool.stopKeepingMemory(null);
        }
        failure = releaseCurrent(failure);
        failure = closeCachedFds(failure);
        CairoException.rethrowCleanupFailure(failure);
    }

    private static @Nullable TableReader resolveReader(MorselSource source) {
        if (!(source.scan instanceof TableScan tableScan) || tableScan.getSnapshot() == null) {
            return null;
        }
        if (!(tableScan.getPageFrameCursor() instanceof TablePageFrameCursor tc)
                || tc.isExternal()
                || tc.hasLeadFrames()
                || tc.hasCustomFrames()) {
            return null;
        }
        return tc.getTableReader();
    }

    private SparseStorage acquireStorage() {
        if (current != null) {
            return current;
        }
        final SparseStorage s = pool.take(true);
        s.open(tracker);
        s.acquire();
        current = s;
        return s;
    }

    private @Nullable Throwable closeCachedFds(@Nullable Throwable failure) {
        for (int i = 0; i < columnCount; i++) {
            final long fd = cachedFds[i];
            if (fd != -1L) {
                cachedFds[i] = -1L;
                try {
                    ff.close(fd);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
        }
        cachedPartitionIndex = -1;
        cachedReader = null;
        return failure;
    }

    private long getOrOpenDataFd(TableReader reader, ColumnMapping columnMapping, int partitionIndex, int scanCol) {
        if (cachedReader != reader || cachedPartitionIndex != partitionIndex) {
            CairoException.rethrowCleanupFailure(closeCachedFds(null));
            cachedReader = reader;
            cachedPartitionIndex = partitionIndex;
        }
        final long existing = cachedFds[scanCol];
        if (existing != -1L) {
            return existing;
        }
        if (scanCol >= columnMapping.getColumnCount()) {
            return -1L;
        }
        final int tableColIdx = columnMapping.getColumnIndex(scanCol);
        if (tableColIdx < 0 || tableColIdx >= reader.getMetadata().getColumnCount()) {
            return -1L;
        }
        if (path == null) {
            path = new Path();
        }
        final long partTs = reader.getPartitionTimestampByIndex(partitionIndex);
        final long partNameTxn = reader.getTxFile().getPartitionNameTxn(partitionIndex);
        final long colTxn = reader.getColumnFileTxn(partTs, tableColIdx);
        path.of(configuration.getDbRoot()).concat(reader.getTableToken().getDirName());
        TableUtils.setPathForNativePartition(
                path,
                reader.getMetadata().getTimestampType(),
                reader.getPartitionedBy(),
                partTs,
                partNameTxn
        );
        TableUtils.dFile(path, reader.getMetadata().getColumnName(tableColIdx), colTxn);
        final long fd = ff.openRONoCache(path.$());
        if (fd < 0) {
            return -1L;
        }
        try {
            if (Files.POSIX_FADV_RANDOM >= 0) {
                ff.fadvise(fd, 0, 0, Files.POSIX_FADV_RANDOM);
            }
        } catch (Throwable th) {
            Throwable failure = th;
            try {
                ff.close(fd);
            } catch (Throwable closeTh) {
                failure = Misc.foldCleanupFailure(failure, closeTh);
            }
            CairoException.rethrowCleanupFailure(failure);
        }
        cachedFds[scanCol] = fd;
        return fd;
    }

    private void materializeColumn(
            TableReader reader,
            ColumnMapping columnMapping,
            int partitionIndex,
            int scanCol,
            int tag,
            long srcAux,
            long srcDataSize,
            DirectLongList keptRows,
            int keptCount,
            int winLo,
            int winHi
    ) {
        final long winDataBytes;
        final int layout;
        final long dstAuxBytes;
        switch (tag) {
            case ColumnType.VARCHAR -> {
                final long winStart = VarcharTypeDriver.INSTANCE.getDataVectorOffset(srcAux, winLo);
                final long winEnd = VarcharTypeDriver.INSTANCE.getDataVectorSizeAt(srcAux, winHi - 1);
                winDataBytes = Math.max(0L, winEnd - winStart);
                layout = ColumnView.LAYOUT_VARCHAR;
                dstAuxBytes = (long) keptCount << 4;
            }
            case ColumnType.STRING -> {
                final long winStart = Unsafe.getLong(srcAux + ((long) winLo << 3));
                final long winEnd = Unsafe.getLong(srcAux + ((long) winHi << 3));
                winDataBytes = Math.max(0L, winEnd - winStart);
                layout = ColumnView.LAYOUT_STRING;
                dstAuxBytes = ((long) keptCount + 1L) << 3;
            }
            case ColumnType.BINARY -> {
                final long winStart = Unsafe.getLong(srcAux + ((long) winLo << 3));
                final long winEnd = Unsafe.getLong(srcAux + ((long) winHi << 3));
                winDataBytes = Math.max(0L, winEnd - winStart);
                layout = ColumnView.LAYOUT_BINARY;
                dstAuxBytes = ((long) keptCount + 1L) << 3;
            }
            case ColumnType.ARRAY -> {
                final long winStart = ArrayTypeDriver.INSTANCE.getDataVectorOffset(srcAux, winLo);
                final long winEnd = ArrayTypeDriver.INSTANCE.getDataVectorSizeAt(srcAux, winHi - 1);
                winDataBytes = Math.max(0L, winEnd - winStart);
                layout = ColumnView.LAYOUT_ARRAY;
                dstAuxBytes = (long) keptCount << 4;
            }
            default -> {
                return;
            }
        }

        // Collect ascending, non-overlapping non-empty .d byte ranges for the surviving rows.
        rangeBounds.clear();
        long prevHi = 0L;
        switch (tag) {
            case ColumnType.VARCHAR -> {
                for (int i = 0; i < keptCount; i++) {
                    final long srcEntry = srcAux + (keptRows.get(i) << 4);
                    final int header = Unsafe.getInt(srcEntry);
                    if ((header & VARCHAR_HEADER_NULL_OR_INLINED) != 0) {
                        continue;
                    }
                    final int len = (header >>> VARCHAR_HEADER_FLAGS_WIDTH) & VARCHAR_DATA_LENGTH_MASK;
                    if (len <= 0) {
                        continue;
                    }
                    final long lo = Unsafe.getLong(srcEntry + Long.BYTES) >>> 16;
                    final long hi = lo + len;
                    if (lo < prevHi || hi > srcDataSize) {
                        return;
                    }
                    rangeBounds.add(lo, hi);
                    prevHi = hi;
                }
            }
            case ColumnType.STRING, ColumnType.BINARY -> {
                for (int i = 0; i < keptCount; i++) {
                    final long r = keptRows.get(i);
                    final long lo = Unsafe.getLong(srcAux + (r << 3));
                    final long hi = Unsafe.getLong(srcAux + ((r + 1L) << 3));
                    if (hi == lo) {
                        continue;
                    }
                    if (lo < prevHi || hi < lo || hi > srcDataSize) {
                        return;
                    }
                    rangeBounds.add(lo, hi);
                    prevHi = hi;
                }
            }
            case ColumnType.ARRAY -> {
                for (int i = 0; i < keptCount; i++) {
                    final long srcEntry = srcAux + (keptRows.get(i) << 4);
                    final int size = Unsafe.getInt(srcEntry + Long.BYTES);
                    if (size <= 0) {
                        continue;
                    }
                    final long lo = Unsafe.getLong(srcEntry) & ArrayTypeDriver.OFFSET_MAX;
                    final long hi = lo + size;
                    if (lo < prevHi || hi > srcDataSize) {
                        return;
                    }
                    rangeBounds.add(lo, hi);
                    prevHi = hi;
                }
            }
        }

        final int nonEmptyCount = rangeBounds.size() >>> 1;
        if (nonEmptyCount == 0) {
            // Every kept row is NULL or inlined: reading from mmap touches zero .d pages.
            return;
        }

        extentPlan.of(rangeView, Long.BYTES, COALESCE_GAP_BYTES);
        final int extentCount = extentPlan.getExtentCount();
        if (extentCount == 0) {
            return;
        }

        // Compute EOF-clamped extent buffer layout and 4 KiB OS-page-aligned read footprint.
        extentLayout.clear();
        long dataBufBytes = 0L;
        long pageAlignedBytes = 0L;
        long prevPageHi = -1L;
        for (int e = 0; e < extentCount; e++) {
            final long extLo = extentPlan.getAlignedLo(e);
            final long extHi = Math.min(extentPlan.getAlignedHi(e), srcDataSize);
            if (extHi <= extLo) {
                return;
            }
            // Keep each extent start 8-byte aligned in dataBuf so bufOff % 8 == fileOff % 8 (required by DOUBLE arrays).
            final long extBufOff = (dataBufBytes + 7L) & -8L;
            extentLayout.add(extLo);
            extentLayout.add(extHi);
            extentLayout.add(extBufOff);
            dataBufBytes = extBufOff + (extHi - extLo);

            final long pageLo = extLo & -OS_PAGE_BYTES;
            final long pageHi = (extHi + OS_PAGE_BYTES - 1L) & -OS_PAGE_BYTES;
            if (pageHi > prevPageHi) {
                pageAlignedBytes += pageHi - Math.max(pageLo, prevPageHi);
                prevPageHi = pageHi;
            }
        }

        final long referenceBytes = Math.max(winDataBytes, nonEmptyCount <= ULTRA_SPARSE_ROW_LIMIT ? srcDataSize : 0L);
        if (referenceBytes < MIN_DATA_FILE_BYTES
                || pageAlignedBytes * SPARSITY_DENOMINATOR > referenceBytes
                || dataBufBytes <= 0L
                || dataBufBytes > MAX_COLUMN_READ_BYTES) {
            return;
        }

        final long fd = getOrOpenDataFd(reader, columnMapping, partitionIndex, scanCol);
        if (fd < 0) {
            return;
        }

        final SparseStorage storage = acquireStorage();
        final long dstAux;
        final long dstData;
        try {
            dstAux = storage.allocateAux(scanCol, dstAuxBytes);
            dstData = storage.allocateData(scanCol, dataBufBytes);
        } catch (CairoException e) {
            if (e.isOutOfMemory()) {
                storage.freeColumn(scanCol);
                return;
            }
            throw e;
        }

        // Execute coalesced preads directly into dstData.
        for (int e = 0; e < extentCount; e++) {
            final long extLo = extentLayout.getQuick(e * 3);
            final long extHi = extentLayout.getQuick(e * 3 + 1);
            final long extBufOff = extentLayout.getQuick(e * 3 + 2);
            long remaining = extHi - extLo;
            long dst = dstData + extBufOff;
            long fileOff = extLo;
            while (remaining > 0) {
                final long n = ff.read(fd, dst, remaining, fileOff);
                if (n <= 0) {
                    storage.freeColumn(scanCol);
                    throw CairoException.critical(n < 0 ? ff.errno() : 0)
                            .put("could not read sparse native column data [fd=").put(fd)
                            .put(", offset=").put(fileOff)
                            .put(", len=").put(remaining)
                            .put(", read=").put(n)
                            .put(']');
                }
                dst += n;
                fileOff += n;
                remaining -= n;
            }
        }

        // Compact kept row bytes densely in-place inside dstData (stripping coalesced inter-row gaps and
        // zeroing any array alignment padding) and rewrite packed aux entries in native layout.
        final long compactedDataBytes = switch (tag) {
            case ColumnType.VARCHAR ->
                    compactAndRewriteVarcharAux(srcAux, dstAux, dstData, keptRows, keptCount, extentCount);
            case ColumnType.STRING, ColumnType.BINARY ->
                    compactAndRewriteLegacyVarAux(srcAux, dstAux, dstData, keptRows, keptCount, extentCount);
            case ColumnType.ARRAY ->
                    compactAndRewriteArrayAux(srcAux, dstAux, dstData, keptRows, keptCount, extentCount);
            default -> 0L;
        };
        assert compactedDataBytes <= dataBufBytes;
        storage.markMaterialized(scanCol, layout, dstAuxBytes, compactedDataBytes);
    }

    private @Nullable Throwable releaseCurrent(@Nullable Throwable failure) {
        if (current != null) {
            final SparseStorage released = current;
            current = null;
            failure = released.release(failure);
        }
        return failure;
    }

    private long compactAndRewriteArrayAux(
            long srcAux,
            long dstAux,
            long dstData,
            DirectLongList keptRows,
            int keptCount,
            int extentCount
    ) {
        int e = 0;
        long writePos = 0L;
        for (int i = 0; i < keptCount; i++) {
            final long srcEntry = srcAux + (keptRows.get(i) << 4);
            final long dstEntry = dstAux + ((long) i << 4);
            final long word0 = Unsafe.getLong(srcEntry);
            final long word1 = Unsafe.getLong(srcEntry + Long.BYTES);
            final int size = (int) word1;
            final long bufOff;
            if (size <= 0) {
                bufOff = writePos;
            } else {
                final long fileOff = word0 & ArrayTypeDriver.OFFSET_MAX;
                while (e + 1 < extentCount && fileOff >= extentLayout.getQuick(e * 3 + 1)) {
                    e++;
                }
                final long extLo = extentLayout.getQuick(e * 3);
                final long extBufOff = extentLayout.getQuick(e * 3 + 2);
                assert fileOff >= extLo && fileOff + size <= extentLayout.getQuick(e * 3 + 1);
                final long srcOff = extBufOff + (fileOff - extLo);
                // Preserve fileOff % 8 alignment (required for DOUBLE[]/LONG[] and 4-byte aligned arrays)
                // while explicitly zeroing any <= 7-byte alignment pad so uninitialized bytes never leak.
                final long pad = (fileOff - writePos) & 7L;
                bufOff = writePos + pad;
                assert bufOff <= srcOff;
                for (long p = writePos; p < bufOff; p++) {
                    Unsafe.putByte(dstData + p, (byte) 0);
                }
                if (bufOff != srcOff) {
                    Vect.memmove(dstData + bufOff, dstData + srcOff, size);
                }
                writePos = bufOff + size;
            }
            Unsafe.putLong(dstEntry, (word0 & ~ArrayTypeDriver.OFFSET_MAX) | (bufOff & ArrayTypeDriver.OFFSET_MAX));
            Unsafe.putLong(dstEntry + Long.BYTES, word1);
        }
        return writePos;
    }

    private long compactAndRewriteLegacyVarAux(
            long srcAux,
            long dstAux,
            long dstData,
            DirectLongList keptRows,
            int keptCount,
            int extentCount
    ) {
        int e = 0;
        long writePos = 0L;
        for (int i = 0; i < keptCount; i++) {
            final long r = keptRows.get(i);
            final long lo = Unsafe.getLong(srcAux + (r << 3));
            final long hi = Unsafe.getLong(srcAux + ((r + 1L) << 3));
            if (hi == lo) {
                Unsafe.putLong(dstAux + ((long) i << 3), writePos);
            } else {
                while (e + 1 < extentCount && lo >= extentLayout.getQuick(e * 3 + 1)) {
                    e++;
                }
                final long extLo = extentLayout.getQuick(e * 3);
                final long extBufOff = extentLayout.getQuick(e * 3 + 2);
                assert lo >= extLo && hi <= extentLayout.getQuick(e * 3 + 1);
                final long len = hi - lo;
                final long srcOff = extBufOff + (lo - extLo);
                final long bufOff = writePos;
                assert bufOff <= srcOff;
                if (bufOff != srcOff) {
                    Vect.memmove(dstData + bufOff, dstData + srcOff, len);
                }
                Unsafe.putLong(dstAux + ((long) i << 3), bufOff);
                writePos = bufOff + len;
            }
        }
        Unsafe.putLong(dstAux + ((long) keptCount << 3), writePos);
        return writePos;
    }

    private long compactAndRewriteVarcharAux(
            long srcAux,
            long dstAux,
            long dstData,
            DirectLongList keptRows,
            int keptCount,
            int extentCount
    ) {
        int e = 0;
        long writePos = 0L;
        for (int i = 0; i < keptCount; i++) {
            final long srcEntry = srcAux + (keptRows.get(i) << 4);
            final long dstEntry = dstAux + ((long) i << 4);
            final long word0 = Unsafe.getLong(srcEntry);
            final long word1 = Unsafe.getLong(srcEntry + Long.BYTES);
            final int header = (int) word0;
            final long bufOff;
            if ((header & VARCHAR_HEADER_NULL_OR_INLINED) != 0) {
                bufOff = writePos;
            } else {
                final int len = (header >>> VARCHAR_HEADER_FLAGS_WIDTH) & VARCHAR_DATA_LENGTH_MASK;
                if (len <= 0) {
                    bufOff = writePos;
                } else {
                    final long fileOff = word1 >>> 16;
                    while (e + 1 < extentCount && fileOff >= extentLayout.getQuick(e * 3 + 1)) {
                        e++;
                    }
                    final long extLo = extentLayout.getQuick(e * 3);
                    final long extBufOff = extentLayout.getQuick(e * 3 + 2);
                    assert fileOff >= extLo && fileOff + len <= extentLayout.getQuick(e * 3 + 1);
                    final long srcOff = extBufOff + (fileOff - extLo);
                    bufOff = writePos;
                    assert bufOff <= srcOff;
                    if (bufOff != srcOff) {
                        Vect.memmove(dstData + bufOff, dstData + srcOff, len);
                    }
                    writePos = bufOff + len;
                }
            }
            Unsafe.putLong(dstEntry, word0);
            Unsafe.putLong(dstEntry + Long.BYTES, (word1 & 0xFFFFL) | (bufOff << 16));
        }
        return writePos;
    }

    private static final class RangeView implements ExtentPlan.Ranges {
        private final LongList bounds;

        private RangeView(LongList bounds) {
            this.bounds = bounds;
        }

        @Override
        public int count() {
            return bounds.size() >>> 1;
        }

        @Override
        public long hi(int index) {
            return bounds.getQuick((index << 1) + 1);
        }

        @Override
        public long lo(int index) {
            return bounds.getQuick(index << 1);
        }
    }

    private static final class SparseStorage extends PooledStorage {
        private final long[] auxAddrs;
        private final long[] auxCaps;
        private final long[] auxUsed;
        private final int columnCount;
        private final long[] dataAddrs;
        private final long[] dataCaps;
        private final long[] dataUsed;
        private final int[] layouts;
        private final boolean[] materialized;
        private final NativeSparsePayload home;
        private long keptBytes;
        private long totalCapacity;

        private SparseStorage(NativeSparsePayload home) {
            this.home = home;
            this.columnCount = home.columnCount;
            this.auxAddrs = new long[columnCount];
            this.auxCaps = new long[columnCount];
            this.auxUsed = new long[columnCount];
            this.dataAddrs = new long[columnCount];
            this.dataCaps = new long[columnCount];
            this.dataUsed = new long[columnCount];
            this.layouts = new int[columnCount];
            this.materialized = new boolean[columnCount];
        }

        @Override
        public long getCapacity() {
            return totalCapacity;
        }

        @Override
        public boolean isPacked() {
            return true;
        }

        long allocateAux(int col, long bytes) {
            final long aligned = alignSize(bytes);
            final long cap = auxCaps[col];
            if (cap < aligned || (cap > SHRINK_MIN_BYTES && cap > SHRINK_RATIO * aligned)) {
                freeAux(col);
                auxAddrs[col] = Unsafe.malloc(aligned, MemoryTag.NATIVE_TABLE_READER, tracker);
                auxCaps[col] = aligned;
                totalCapacity += aligned;
            }
            return auxAddrs[col];
        }

        long allocateData(int col, long bytes) {
            final long aligned = alignSize(bytes);
            final long cap = dataCaps[col];
            if (cap < aligned || (cap > SHRINK_MIN_BYTES && cap > SHRINK_RATIO * aligned)) {
                freeData(col);
                dataAddrs[col] = Unsafe.malloc(aligned, MemoryTag.NATIVE_TABLE_READER, tracker);
                dataCaps[col] = aligned;
                totalCapacity += aligned;
            }
            return dataAddrs[col];
        }

        @Override
        @Nullable Throwable clear(@Nullable Throwable failure) {
            resetCopiedBytes();
            for (int i = 0; i < columnCount; i++) {
                materialized[i] = false;
                auxUsed[i] = 0L;
                dataUsed[i] = 0L;
                try {
                    freeAux(i);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
                try {
                    freeData(i);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            assert totalCapacity == 0L;
            keptBytes = 0L;
            return failure;
        }

        @Override
        @Nullable Throwable forgetExecution(@Nullable Throwable failure) {
            failure = clear(failure);
            tracker = null;
            return failure;
        }

        @Override
        protected @Nullable Throwable free(@Nullable Throwable failure) {
            return home.pool.recycle(this, failure);
        }

        void freeColumn(int col) {
            materialized[col] = false;
            auxUsed[col] = 0L;
            dataUsed[col] = 0L;
            freeAux(col);
            freeData(col);
        }

        long getAuxAddress(int col) {
            return auxAddrs[col];
        }

        long getAuxUsed(int col) {
            return auxUsed[col];
        }

        long getDataAddress(int col) {
            return dataAddrs[col];
        }

        long getDataUsed(int col) {
            return dataUsed[col];
        }

        @Override
        long getKeptBytes() {
            return keptBytes;
        }

        int getLayout(int col) {
            return layouts[col];
        }

        boolean isMaterialized(int col) {
            return materialized[col];
        }

        @Override
        boolean isParkable() {
            return totalCapacity > 0L && totalCapacity <= WARM_POOL_BYTE_LIMIT;
        }

        void markMaterialized(int col, int layout, long auxBytes, long dataBytes) {
            layouts[col] = layout;
            auxUsed[col] = auxBytes;
            dataUsed[col] = dataBytes;
            materialized[col] = true;
        }

        void open(@Nullable MemoryTracker tracker) {
            if (this.tracker != tracker) {
                assert totalCapacity == 0L : "storage holds memory of another tracker";
                this.tracker = tracker;
            }
            resetCopiedBytes();
            Arrays.fill(materialized, false);
            Arrays.fill(auxUsed, 0L);
            Arrays.fill(dataUsed, 0L);
        }

        @Override
        @Nullable Throwable park(@Nullable Throwable failure) {
            resetCopiedBytes();
            Arrays.fill(materialized, false);
            Arrays.fill(auxUsed, 0L);
            Arrays.fill(dataUsed, 0L);
            keptBytes = totalCapacity;
            return failure;
        }

        private static long alignSize(long bytes) {
            final long min = Math.max(bytes, SIZE_GRANULARITY);
            return (min + SIZE_GRANULARITY - 1L) & -SIZE_GRANULARITY;
        }

        private void freeAux(int col) {
            final long addr = auxAddrs[col];
            if (addr != 0L) {
                final long cap = auxCaps[col];
                auxAddrs[col] = 0L;
                auxCaps[col] = 0L;
                totalCapacity -= cap;
                Unsafe.free(addr, cap, MemoryTag.NATIVE_TABLE_READER, tracker);
            }
        }

        private void freeData(int col) {
            final long addr = dataAddrs[col];
            if (addr != 0L) {
                final long cap = dataCaps[col];
                dataAddrs[col] = 0L;
                dataCaps[col] = 0L;
                totalCapacity -= cap;
                Unsafe.free(addr, cap, MemoryTag.NATIVE_TABLE_READER, tracker);
            }
        }
    }
}
