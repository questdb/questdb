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

package io.questdb.test.cairo.sql;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.PartitionDeltaStats;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.sql.PartitionFrameDecoder;
import io.questdb.cairo.sql.PartitionFrameSource;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.cairo.sql.PartitionFrameStateFactory;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import io.questdb.std.str.Utf8s;
import org.jetbrains.annotations.Nullable;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Realistic on-disk Delta partition harness for OSS Phase B-2 tests.
 * <p>
 * Combines real QuestDB native or local Parquet base partitions with real on-disk
 * Run column files, exposing full {@link PartitionFrameStateFactory} and
 * {@link PartitionFrameDecoder} contracts (extent planning, async external extent
 * installation, lazy Phase 1/Phase 2 base view split, adaptive selectivity
 * coalescing, zero-copy borrowed base views, cross-window dedup, and O(K) Run
 * locator fetch).
 */
public final class TestDeltaHarness {
    public static final int BASE_VIEW_LONGS = 7;
    public static final int OUTPUT_VIEW_LONGS = 4;
    private static final long SOURCE_REF_RUN_ROW_MASK = 0xFFFF_FFFF_FFFFL;
    private static final int SOURCE_REF_RUN_SLOT_SHIFT = 48;

    private final AtomicLong activeDecoders = new AtomicLong();
    private final AtomicLong activePlans = new AtomicLong();
    private final AtomicLong activeResources = new AtomicLong();
    private final AtomicLong activeStates = new AtomicLong();
    private final AtomicLong borrowedBaseOutputCount = new AtomicLong();
    private final AtomicLong coalescedPlansCount = new AtomicLong();
    private final AtomicLong fetchRunRowsCalls = new AtomicLong();
    private final AtomicLong fetchRunRowsExtentsPlanned = new AtomicLong();
    private final AtomicLong fetchRunRowsTotalRefs = new AtomicLong();
    private final AtomicLong installExtentsCalls = new AtomicLong();
    private final AtomicLong materializeRemainingWithBaseCalls = new AtomicLong();
    private final ConcurrentHashMap<Long, PartitionSpec> partitionsByTimestamp = new ConcurrentHashMap<>();
    private final AtomicLong remainingExtentsPlanned = new AtomicLong();
    private final AtomicLong remainingPlansCount = new AtomicLong();
    private final AtomicLong requiredBaseWindowCalls = new AtomicLong();
    private final ConcurrentHashMap<Long, StateRecord> statesByHandle = new ConcurrentHashMap<>();
    private final AtomicLong windowExtentsPlanned = new AtomicLong();
    private final AtomicLong windowPlansCount = new AtomicLong();

    private volatile int coalescePermilleOverride = -1;
    private volatile long corruptExtentPathOffLen = Long.MIN_VALUE;
    private volatile boolean isDirectIo;
    private volatile boolean isExplicitIo;
    private volatile boolean isExplicitIoSupported = true;
    private volatile boolean isLazyRemainingBaseEnabled = true;
    private volatile boolean isPreinstalledExtentsRequired;
    private volatile boolean isSkipParquetMmapInExplicitIo = true;

    public static long makeRunSourceRef(int runSlot, long runRow) {
        return Long.MIN_VALUE | ((long) (runSlot & 0x7FFF) << SOURCE_REF_RUN_SLOT_SHIFT) | (runRow & SOURCE_REF_RUN_ROW_MASK);
    }

    public static byte[] packDoubleColumn(double[] values) {
        final byte[] out = new byte[values.length * Double.BYTES];
        for (int i = 0; i < values.length; i++) {
            putLeLong(out, i * Double.BYTES, Double.doubleToRawLongBits(values[i]));
        }
        return out;
    }

    public static byte[] packIntColumn(int[] values) {
        final byte[] out = new byte[values.length * Integer.BYTES];
        for (int i = 0; i < values.length; i++) {
            putLeInt(out, i * Integer.BYTES, values[i]);
        }
        return out;
    }

    public static byte[] packLongColumn(long[] values) {
        final byte[] out = new byte[values.length * Long.BYTES];
        for (int i = 0; i < values.length; i++) {
            putLeLong(out, i * Long.BYTES, values[i]);
        }
        return out;
    }

    public static byte[] packVarcharColumn(@Nullable String[] values) {
        final int n = values.length;
        int totalData = 0;
        final byte[][] utf8 = new byte[n][];
        for (int i = 0; i < n; i++) {
            if (values[i] != null) {
                utf8[i] = values[i].getBytes(StandardCharsets.UTF_8);
                if (utf8[i].length > VarcharTypeDriver.VARCHAR_MAX_BYTES_FULLY_INLINED) {
                    totalData += utf8[i].length;
                }
            }
        }
        final int auxBytes = n * 16;
        final byte[] out = new byte[16 + auxBytes + totalData];
        putLeLong(out, 0, auxBytes);
        putLeLong(out, 8, totalData);
        final long auxAddr = Unsafe.calloc(Math.max(1, auxBytes), MemoryTag.NATIVE_DEFAULT);
        final long dataAddr = Unsafe.calloc(Math.max(1, totalData), MemoryTag.NATIVE_DEFAULT);
        try {
            long dataOff = 0;
            for (int i = 0; i < n; i++) {
                final long entry = auxAddr + (long) i * 16L;
                final byte[] b = utf8[i];
                if (b == null) {
                    // NULL marker: bit 2 set (flags = 4).
                    Unsafe.putLong(entry, 4L);
                    Unsafe.putLong(entry + 8L, dataOff << 16);
                } else if (b.length <= VarcharTypeDriver.VARCHAR_MAX_BYTES_FULLY_INLINED) {
                    final boolean isAscii = isAscii(b);
                    // Inline header byte: (len << 4) | (isAscii ? 2 : 0) | 1
                    final int header = (b.length << 4) | (isAscii ? 2 : 0) | 1;
                    Unsafe.putByte(entry, (byte) header);
                    for (int k = 0; k < b.length; k++) {
                        Unsafe.putByte(entry + 1L + k, b[k]);
                    }
                    // Upper 6 bytes of second qword hold dataOffset << 16 for scan consistency.
                    final long hi = (Unsafe.getLong(entry + 8L) & 0xFFFFL) | (dataOff << 16);
                    Unsafe.putLong(entry + 8L, hi);
                } else {
                    final boolean isAscii = isAscii(b);
                    // Split header: size in bits [4..31], ascii in bit 1, inline=0, null=0.
                    final int header = (b.length << 4) | (isAscii ? 2 : 0);
                    Unsafe.putInt(entry, header);
                    final int prefixLen = Math.min(6, b.length);
                    for (int k = 0; k < prefixLen; k++) {
                        Unsafe.putByte(entry + 4L + k, b[k]);
                    }
                    final long hi = (Unsafe.getLong(entry + 8L) & 0xFFFFL) | (dataOff << 16);
                    Unsafe.putLong(entry + 8L, hi);
                    for (int k = 0; k < b.length; k++) {
                        Unsafe.putByte(dataAddr + dataOff + k, b[k]);
                    }
                    dataOff += b.length;
                }
            }
            for (int i = 0; i < auxBytes; i++) {
                out[16 + i] = Unsafe.getByte(auxAddr + i);
            }
            for (int i = 0; i < totalData; i++) {
                out[16 + auxBytes + i] = Unsafe.getByte(dataAddr + i);
            }
            return out;
        } finally {
            Unsafe.free(auxAddr, Math.max(1, auxBytes), MemoryTag.NATIVE_DEFAULT);
            Unsafe.free(dataAddr, Math.max(1, totalData), MemoryTag.NATIVE_DEFAULT);
        }
    }

    public static RunFileSpec writeRunFile(
            java.nio.file.Path filePath,
            int runSlot,
            int rowCount,
            int[] colIds,
            int[] colTypes,
            byte[][] colPayloads
    ) throws Exception {
        final int colCount = colIds.length;
        final long[] offsets = new long[colCount];
        final long[] lengths = new long[colCount];
        // Pad each column extent to 4096-byte boundary so direct_io extents are crisp and separate.
        final int stride = 4096;
        int totalLen = 0;
        for (int c = 0; c < colCount; c++) {
            offsets[c] = totalLen;
            lengths[c] = colPayloads[c].length;
            final int aligned = ((colPayloads[c].length + stride - 1) / stride) * stride;
            totalLen += Math.max(stride, aligned);
        }
        final byte[] fileBytes = new byte[Math.max(stride, totalLen)];
        for (int c = 0; c < colCount; c++) {
            System.arraycopy(colPayloads[c], 0, fileBytes, (int) offsets[c], colPayloads[c].length);
        }
        Files.createDirectories(filePath.getParent());
        Files.write(filePath, fileBytes, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
        return new RunFileSpec(runSlot, filePath.toAbsolutePath().toString(), rowCount, colIds, colTypes, offsets, lengths);
    }

    public void assertNoLeaks() {
        if (activeStates.get() != 0) {
            throw new AssertionError("leaked PartitionFrameStates: " + activeStates.get());
        }
        if (activeDecoders.get() != 0) {
            throw new AssertionError("leaked PartitionFrameDecoders: " + activeDecoders.get());
        }
        if (activeResources.get() != 0) {
            throw new AssertionError("leaked DecodeResources: " + activeResources.get());
        }
        if (activePlans.get() != 0) {
            throw new AssertionError("leaked ExtentPlans: " + activePlans.get());
        }
    }

    public long getBorrowedBaseOutputCount() {
        return borrowedBaseOutputCount.get();
    }

    public long getCoalescedPlansCount() {
        return coalescedPlansCount.get();
    }

    public long getFetchRunRowsCalls() {
        return fetchRunRowsCalls.get();
    }

    public long getFetchRunRowsExtentsPlanned() {
        return fetchRunRowsExtentsPlanned.get();
    }

    public long getFetchRunRowsTotalRefs() {
        return fetchRunRowsTotalRefs.get();
    }

    public long getInstallExtentsCalls() {
        return installExtentsCalls.get();
    }

    public long getMaterializeRemainingWithBaseCalls() {
        return materializeRemainingWithBaseCalls.get();
    }

    public long getRemainingExtentsPlanned() {
        return remainingExtentsPlanned.get();
    }

    public long getRemainingPlansCount() {
        return remainingPlansCount.get();
    }

    public long getRequiredBaseWindowCalls() {
        return requiredBaseWindowCalls.get();
    }

    public long getWindowExtentsPlanned() {
        return windowExtentsPlanned.get();
    }

    public long getWindowPlansCount() {
        return windowPlansCount.get();
    }

    public PartitionFrameDecoder newDecoder(CairoConfiguration configuration) {
        activeDecoders.incrementAndGet();
        return new HarnessDecoder(configuration.getFilesFacade());
    }

    public PartitionFrameStateFactory newStateFactory(CairoConfiguration configuration, TableToken tableToken) {
        return new HarnessStateFactory(configuration, tableToken);
    }

    public void registerPartition(PartitionSpec spec) {
        partitionsByTimestamp.put(spec.partitionTimestamp, spec);
    }

    public void resetMetrics() {
        borrowedBaseOutputCount.set(0);
        coalescedPlansCount.set(0);
        fetchRunRowsCalls.set(0);
        fetchRunRowsExtentsPlanned.set(0);
        fetchRunRowsTotalRefs.set(0);
        installExtentsCalls.set(0);
        materializeRemainingWithBaseCalls.set(0);
        remainingExtentsPlanned.set(0);
        remainingPlansCount.set(0);
        requiredBaseWindowCalls.set(0);
        windowExtentsPlanned.set(0);
        windowPlansCount.set(0);
    }

    public TestDeltaHarness setCoalescePermilleOverride(int permille) {
        this.coalescePermilleOverride = permille;
        return this;
    }

    public TestDeltaHarness setCorruptExtentPathOffLen(long rawOffLen) {
        this.corruptExtentPathOffLen = rawOffLen;
        return this;
    }

    public TestDeltaHarness setDirectIo(boolean directIo) {
        this.isDirectIo = directIo;
        return this;
    }

    public TestDeltaHarness setExplicitIo(boolean explicitIo) {
        this.isExplicitIo = explicitIo;
        return this;
    }

    public TestDeltaHarness setExplicitIoSupported(boolean explicitIoSupported) {
        this.isExplicitIoSupported = explicitIoSupported;
        return this;
    }

    public TestDeltaHarness setLazyRemainingBaseEnabled(boolean lazyRemainingBaseEnabled) {
        this.isLazyRemainingBaseEnabled = lazyRemainingBaseEnabled;
        return this;
    }

    public TestDeltaHarness setPreinstalledExtentsRequired(boolean preinstalledExtentsRequired) {
        this.isPreinstalledExtentsRequired = preinstalledExtentsRequired;
        return this;
    }

    public TestDeltaHarness setSkipParquetMmapInExplicitIo(boolean skipParquetMmapInExplicitIo) {
        this.isSkipParquetMmapInExplicitIo = skipParquetMmapInExplicitIo;
        return this;
    }

    private static int binarySearchIntList(IntList list, int value) {
        int lo = 0;
        int hi = list.size() - 1;
        while (lo <= hi) {
            final int mid = (lo + hi) >>> 1;
            final int v = list.getQuick(mid);
            if (v < value) {
                lo = mid + 1;
            } else if (v > value) {
                hi = mid - 1;
            } else {
                return mid;
            }
        }
        return -1;
    }

    private static boolean containsInt(IntList list, int value) {
        for (int i = 0, n = list.size(); i < n; i++) {
            if (list.getQuick(i) == value) {
                return true;
            }
        }
        return false;
    }

    private static void sortIntList(IntList list) {
        for (int i = 1, n = list.size(); i < n; i++) {
            final int v = list.getQuick(i);
            int j = i - 1;
            while (j >= 0 && list.getQuick(j) > v) {
                list.setQuick(j + 1, list.getQuick(j));
                j--;
            }
            list.setQuick(j + 1, v);
        }
    }

    private static boolean isAscii(byte[] bytes) {
        for (byte b : bytes) {
            if (b < 0) {
                return false;
            }
        }
        return true;
    }

    private static void putLeInt(byte[] dst, int off, int value) {
        dst[off] = (byte) value;
        dst[off + 1] = (byte) (value >>> 8);
        dst[off + 2] = (byte) (value >>> 16);
        dst[off + 3] = (byte) (value >>> 24);
    }

    private static void putLeLong(byte[] dst, int off, long value) {
        for (int b = 0; b < 8; b++) {
            dst[off + b] = (byte) (value >>> (b * 8));
        }
    }

    private static void readFileExact(FilesFacade ff, String filePath, long offset, long len, long dstAddr) {
        try (Path p = new Path().of(filePath)) {
            final long fd = ff.openRO(p.$());
            if (fd < 0) {
                throw CairoException.critical(ff.errno()).put("cannot open test delta run file [path=").put(filePath).put(']');
            }
            try {
                long done = 0;
                while (done < len) {
                    final long n = ff.read(fd, dstAddr + done, len - done, offset + done);
                    if (n <= 0) {
                        throw CairoException.critical(ff.errno()).put("short read on test delta run file [path=").put(filePath).put(']');
                    }
                    done += n;
                }
            } finally {
                ff.close(fd);
            }
        }
    }

    private static long trackAlloc(long memoryTrackerAddr, long size) {
        if (size <= 0) {
            return 0;
        }
        if (memoryTrackerAddr != 0) {
            final long limit = Unsafe.getLongVolatile(memoryTrackerAddr + Unsafe.MEMORY_TRACKER_LIMIT_OFFSET);
            if (limit > 0) {
                while (true) {
                    final long current = Unsafe.getLongVolatile(memoryTrackerAddr + Unsafe.MEMORY_TRACKER_USED_OFFSET);
                    final long effective = Math.max(current, 0L);
                    if (size > limit - effective) {
                        throw CairoException.nonCritical().setOutOfMemory(true)
                                .put("query memory limit exceeded [used=").put(current)
                                .put(", size=").put(size)
                                .put(", limit=").put(limit).put(']');
                    }
                    if (Unsafe.cas(null, memoryTrackerAddr + Unsafe.MEMORY_TRACKER_USED_OFFSET, current, current + size)) {
                        break;
                    }
                }
            } else {
                Unsafe.getUnsafe().getAndAddLong(null, memoryTrackerAddr + Unsafe.MEMORY_TRACKER_USED_OFFSET, size);
            }
        }
        try {
            return Unsafe.calloc(size, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
        } catch (Throwable th) {
            if (memoryTrackerAddr != 0) {
                Unsafe.getUnsafe().getAndAddLong(null, memoryTrackerAddr + Unsafe.MEMORY_TRACKER_USED_OFFSET, -size);
            }
            throw th;
        }
    }

    private static void trackFree(long memoryTrackerAddr, long addr, long size) {
        if (addr != 0 && size > 0) {
            Unsafe.free(addr, size, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
            if (memoryTrackerAddr != 0) {
                Unsafe.getUnsafe().getAndAddLong(null, memoryTrackerAddr + Unsafe.MEMORY_TRACKER_USED_OFFSET, -size);
            }
        }
    }

    public static final class PartitionSpec {
        public final int baseKind;
        public final long baseNameTxn;
        public final long baseRowCount;
        public final long columnVersion;
        public final int[] dedupKeyColIds;
        public final int[] dedupKeyTypes;
        public final int metadataSlot;
        public final int partitionBy;
        public final long partitionTimestamp;
        public final int subframeSize;
        public final int timestampColId;
        public final int timestampType;
        public final ObjList<WindowSpec> windows;

        public PartitionSpec(
                long partitionTimestamp,
                int partitionBy,
                int timestampType,
                int timestampColId,
                int baseKind,
                long baseNameTxn,
                long columnVersion,
                int metadataSlot,
                long baseRowCount,
                int subframeSize,
                int[] dedupKeyColIds,
                int[] dedupKeyTypes,
                ObjList<WindowSpec> windows
        ) {
            this.partitionTimestamp = partitionTimestamp;
            this.partitionBy = partitionBy;
            this.timestampType = timestampType;
            this.timestampColId = timestampColId;
            this.baseKind = baseKind;
            this.baseNameTxn = baseNameTxn;
            this.columnVersion = columnVersion;
            this.metadataSlot = metadataSlot;
            this.baseRowCount = baseRowCount;
            this.subframeSize = subframeSize;
            this.dedupKeyColIds = dedupKeyColIds;
            this.dedupKeyTypes = dedupKeyTypes;
            this.windows = windows;
        }
    }

    public static final class RunFileSpec {
        public final int[] colIds;
        public final long[] colLengths;
        public final long[] colOffsets;
        public final int[] colTypes;
        public final String filePath;
        public final int rowCount;
        public final int runSlot;

        RunFileSpec(int runSlot, String filePath, int rowCount, int[] colIds, int[] colTypes, long[] colOffsets, long[] colLengths) {
            this.runSlot = runSlot;
            this.filePath = filePath;
            this.rowCount = rowCount;
            this.colIds = colIds;
            this.colTypes = colTypes;
            this.colOffsets = colOffsets;
            this.colLengths = colLengths;
        }

        int findCol(int colId) {
            for (int i = 0; i < colIds.length; i++) {
                if (colIds[i] == colId) {
                    return i;
                }
            }
            return -1;
        }
    }

    public static final class WindowSpec {
        public final long baseRowOffset;
        public final long baseRows;
        public final boolean isInexact;
        public final boolean requiresPreviousWindow;
        public final ObjList<RunFileSpec> runs;

        public WindowSpec(long baseRowOffset, long baseRows, boolean isInexact, boolean requiresPreviousWindow, ObjList<RunFileSpec> runs) {
            this.baseRowOffset = baseRowOffset;
            this.baseRows = baseRows;
            this.isInexact = isInexact;
            this.requiresPreviousWindow = requiresPreviousWindow;
            this.runs = runs;
        }

        public long logicalRowCount() {
            long total = baseRows;
            for (int i = 0, n = runs.size(); i < n; i++) {
                total += runs.getQuick(i).rowCount;
            }
            return total;
        }
    }

    private record BaseView(int colId, int colType, long dataAddr, long dataSize, long auxAddr, long auxSize,
                            long top) {
    }

    private record ExtentItem(int runSlot, int colId, String filePath, long fileOffset, long readLen) {
    }

    private static final class ExtentPlanObj {
        final IntList baseSurvivors = new IntList();
        final ObjList<ExtentItem> extents = new ObjList<>();
        final boolean includesRemaining;
        final boolean isDirectIo;
        final byte[] packedPaths;
        final long[] pathOffLen;

        ExtentPlanObj(ObjList<ExtentItem> extents, IntList baseSurvivors, boolean includesRemaining, boolean isDirectIo) {
            this.extents.addAll(extents);
            this.baseSurvivors.addAll(baseSurvivors);
            this.includesRemaining = includesRemaining;
            this.isDirectIo = isDirectIo;
            this.pathOffLen = new long[extents.size()];
            int totalPathBytes = 0;
            final byte[][] encoded = new byte[extents.size()][];
            for (int i = 0, n = extents.size(); i < n; i++) {
                encoded[i] = extents.getQuick(i).filePath.getBytes(StandardCharsets.UTF_8);
                this.pathOffLen[i] = ((long) totalPathBytes << 32) | (encoded[i].length & 0xffff_ffffL);
                totalPathBytes += encoded[i].length;
            }
            this.packedPaths = new byte[totalPathBytes];
            int pos = 0;
            for (int i = 0, n = encoded.length; i < n; i++) {
                System.arraycopy(encoded[i], 0, packedPaths, pos, encoded[i].length);
                pos += encoded[i].length;
            }
        }
    }

    private record ExternalSlice(long addr, long validLen) {
    }

    private record MergedRow(long ts, long dedupKey, long sourceRef, int orderSeq) {
    }

    private static final class ResourceObj {
        final LongList allocAddrs = new LongList();
        final LongList allocSizes = new LongList();
        final int decodedRows;
        final long memoryTrackerAddr;
        final long refsAddr;
        final long refsSize;
        final long tsAddr;
        final long tsSize;

        ResourceObj(int decodedRows, long memoryTrackerAddr, long refsAddr, long refsSize, long tsAddr, long tsSize) {
            this.decodedRows = decodedRows;
            this.memoryTrackerAddr = memoryTrackerAddr;
            this.refsAddr = refsAddr;
            this.refsSize = refsSize;
            this.tsAddr = tsAddr;
            this.tsSize = tsSize;
        }

        void addAlloc(long addr, long size) {
            if (addr != 0 && size > 0) {
                allocAddrs.add(addr);
                allocSizes.add(size);
            }
        }

        void free() {
            for (int i = 0, n = allocAddrs.size(); i < n; i++) {
                trackFree(memoryTrackerAddr, allocAddrs.getQuick(i), allocSizes.getQuick(i));
            }
            allocAddrs.clear();
            allocSizes.clear();
            trackFree(memoryTrackerAddr, refsAddr, refsSize);
            trackFree(memoryTrackerAddr, tsAddr, tsSize);
        }
    }

    private static final class StateRecord {
        final long allocSize;
        final long dedupKeysAddr;
        final long dedupKeysSize;
        final FilesFacade ff;
        final long handle;
        final long parquetAddr;
        final long parquetFileSize;
        final long parquetMetaAddr;
        final long parquetMetaSize;
        final PartitionSpec spec;

        StateRecord(
                long handle,
                long allocSize,
                long dedupKeysAddr,
                long dedupKeysSize,
                long parquetMetaAddr,
                long parquetMetaSize,
                long parquetAddr,
                long parquetFileSize,
                FilesFacade ff,
                PartitionSpec spec
        ) {
            this.handle = handle;
            this.allocSize = allocSize;
            this.dedupKeysAddr = dedupKeysAddr;
            this.dedupKeysSize = dedupKeysSize;
            this.parquetMetaAddr = parquetMetaAddr;
            this.parquetMetaSize = parquetMetaSize;
            this.parquetAddr = parquetAddr;
            this.parquetFileSize = parquetFileSize;
            this.ff = ff;
            this.spec = spec;
        }

        @Nullable RunFileSpec findRun(int runSlot) {
            for (int w = 0, wn = spec.windows.size(); w < wn; w++) {
                final ObjList<RunFileSpec> runs = spec.windows.getQuick(w).runs;
                for (int r = 0, rn = runs.size(); r < rn; r++) {
                    if (runs.getQuick(r).runSlot == runSlot) {
                        return runs.getQuick(r);
                    }
                }
            }
            return null;
        }
    }

    private final class HarnessDecoder implements PartitionFrameDecoder {
        private final FilesFacade ff;
        private final ConcurrentHashMap<Long, ExternalSlice> installedExtents = new ConcurrentHashMap<>();
        private final AtomicLong nextPlanId = new AtomicLong(1);
        private final AtomicLong nextResourceId = new AtomicLong(1);
        private final ConcurrentHashMap<Long, ExtentPlanObj> plans = new ConcurrentHashMap<>();
        private final ObjList<BaseView> primaryBaseViews = new ObjList<>();
        private final IntList projectionColIds = new IntList();
        private final IntList projectionColTypes = new IntList();
        private final ConcurrentHashMap<Long, ResourceObj> resources = new ConcurrentHashMap<>();
        private final ObjList<BaseView> tempBaseViews = new ObjList<>();

        private boolean allowBorrowedBase;
        private int baseRowHi = -1;
        private int baseRowLo;
        private StateRecord boundState;
        private boolean closed;
        private int coalesceSelectivityPermille = DEFAULT_COALESCE_SELECTIVITY_PERMILLE;
        private boolean isWindowPrepared;
        private MergedRow[] mergedRows;
        private long memoryTrackerAddr;
        private long observedInputRows;
        private long observedSurvivorRows;
        private DirectLongList outputViews;
        private int preparedWindowIndex = -1;
        private int primaryColumnCount;
        private int requiredBaseWindow = -1;

        HarnessDecoder(FilesFacade ff) {
            this.ff = ff;
        }

        @Override
        public void addBaseWindow(int windowIndex, long baseViewsAddress, int baseViewCount) {
            if (windowIndex != requiredBaseWindow) {
                throw CairoException.critical(0).put("unexpected preceding base window [expected=")
                        .put(requiredBaseWindow).put(", actual=").put(windowIndex).put(']');
            }
            tempBaseViews.clear();
            parseBaseViews(baseViewsAddress, baseViewCount, tempBaseViews);
            validateBaseViewsAbi(boundState.spec.windows.getQuick(windowIndex), tempBaseViews);
            requiredBaseWindow = -1;
        }

        @Override
        public void bind(long state) {
            releaseWindow();
            boundState = statesByHandle.get(state);
            if (boundState == null) {
                throw CairoException.critical(0).put("unknown test delta state handle [state=").put(state).put(']');
            }
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            releaseWindow();
            for (Long id : resources.keySet()) {
                releaseDecodeResource(id);
            }
            for (Long id : plans.keySet()) {
                releaseExtentPlan(id);
            }
            outputViews = Misc.free(outputViews);
            boundState = null;
            activeDecoders.decrementAndGet();
        }

        @Override
        public long decodeFilteredSubframe(
                RowGroupBuffers buffers,
                int columnOffset,
                int rowLo,
                int rowHi,
                long survivorRowsAddress,
                long survivorRowCount,
                boolean fillNulls
        ) {
            ensureMergedRows();
            final int clampedLo = Math.max(0, Math.min(rowLo, mergedRows.length));
            final int clampedHi = Math.max(clampedLo, Math.min(rowHi, mergedRows.length));
            final int inputRows = clampedHi - clampedLo;
            observedInputRows += inputRows;
            observedSurvivorRows += survivorRowCount;
            final IntList colIds = new IntList(primaryColumnCount);
            final IntList colTypes = new IntList(primaryColumnCount);
            for (int c = 0; c < primaryColumnCount; c++) {
                colIds.add(projectionColIds.getQuick(c));
                colTypes.add(projectionColTypes.getQuick(c));
            }
            return materializeColumns(
                    buffers,
                    columnOffset,
                    colIds,
                    colTypes,
                    clampedLo,
                    clampedHi,
                    survivorRowsAddress,
                    survivorRowCount,
                    fillNulls,
                    primaryBaseViews,
                    REMAINING_BASE_LAYOUT_WINDOW_INDEXED,
                    null,
                    false
            );
        }

        @Override
        public long decodeSubframe(RowGroupBuffers buffers, int rowLo, int rowHi) {
            return decodeSubframe(buffers, rowLo, rowHi, Integer.MAX_VALUE);
        }

        @Override
        public long decodeSubframe(RowGroupBuffers buffers, int rowLo, int rowHi, int maxRows) {
            ensureMergedRows();
            final int clampedLo = Math.max(0, Math.min(rowLo, mergedRows.length));
            final int clampedHi = Math.max(clampedLo, Math.min(rowHi, mergedRows.length));
            final int count = Math.min(Math.max(0, maxRows), clampedHi - clampedLo);
            final IntList colIds = new IntList(primaryColumnCount);
            final IntList colTypes = new IntList(primaryColumnCount);
            for (int c = 0; c < primaryColumnCount; c++) {
                colIds.add(projectionColIds.getQuick(c));
                colTypes.add(projectionColTypes.getQuick(c));
            }
            return materializeColumns(
                    buffers,
                    0,
                    colIds,
                    colTypes,
                    clampedLo,
                    clampedLo + count,
                    0,
                    -1,
                    false,
                    primaryBaseViews,
                    REMAINING_BASE_LAYOUT_WINDOW_INDEXED,
                    null,
                    true
            );
        }

        @Override
        public long decodeTrailingSubframe(RowGroupBuffers buffers, int rowLo, int rowHi, int maxRows, boolean retainRuns) {
            ensureMergedRows();
            final int clampedLo = Math.max(0, Math.min(rowLo, mergedRows.length));
            final int clampedHi = Math.max(clampedLo, Math.min(rowHi, mergedRows.length));
            final int count = Math.min(Math.max(0, maxRows), clampedHi - clampedLo);
            final int start = clampedHi - count;
            final IntList colIds = new IntList(primaryColumnCount);
            final IntList colTypes = new IntList(primaryColumnCount);
            for (int c = 0; c < primaryColumnCount; c++) {
                colIds.add(projectionColIds.getQuick(c));
                colTypes.add(projectionColTypes.getQuick(c));
            }
            return materializeColumns(
                    buffers,
                    0,
                    colIds,
                    colTypes,
                    start,
                    clampedHi,
                    0,
                    -1,
                    false,
                    primaryBaseViews,
                    REMAINING_BASE_LAYOUT_WINDOW_INDEXED,
                    null,
                    true
            );
        }

        @Override
        public long decodedRowCount(long resource) {
            final ResourceObj obj = resources.get(resource);
            return obj == null ? -1 : obj.decodedRows;
        }

        @Override
        public long fetchRunRowsWithExtents(
                RowGroupBuffers buffers,
                int columnOffset,
                long plan,
                DirectLongList externalBuffers,
                DirectLongList refs,
                DirectIntList projectionPairs,
                long trackerAddr
        ) {
            fetchRunRowsCalls.incrementAndGet();
            final int refCount = (int) refs.size();
            fetchRunRowsTotalRefs.addAndGet(refCount);
            final ExtentPlanObj planObj = plans.get(plan);
            if (planObj == null) {
                throw CairoException.critical(0).put("unknown fetch extent plan handle [plan=").put(plan).put(']');
            }
            final int extCount = planObj.extents.size();
            if (externalBuffers.size() != (long) extCount * EXTERNAL_BUFFER_LONGS) {
                throw CairoException.critical(0).put("externalBuffers count mismatch [expected=")
                        .put(extCount).put(", actual=").put(externalBuffers.size() / EXTERNAL_BUFFER_LONGS).put(']');
            }
            final ConcurrentHashMap<Long, ExternalSlice> fetchSlices = new ConcurrentHashMap<>();
            for (int i = 0; i < extCount; i++) {
                final ExtentItem item = planObj.extents.getQuick(i);
                final long addr = externalBuffers.get((long) i * EXTERNAL_BUFFER_LONGS);
                final long validLen = externalBuffers.get((long) i * EXTERNAL_BUFFER_LONGS + 1);
                fetchSlices.put(extentKey(item.runSlot, item.colId), new ExternalSlice(addr, validLen));
            }

            final int colCount = (int) (projectionPairs.size() >>> 1);
            ensureOutputViews(colCount);
            final ResourceObj res = new ResourceObj(refCount, trackerAddr, 0, 0, 0, 0);
            try {
                for (int c = 0; c < colCount; c++) {
                    final int colId = projectionPairs.get(2L * c);
                    final int colType = projectionPairs.get(2L * c + 1);
                    materializeRunRefColumn(res, c, colId, colType, refs, refCount, fetchSlices);
                }
                buffers.installExternalColumnViews(columnOffset, colCount == 0 ? 0 : outputViews.getAddress(), colCount);
                final long handle = nextResourceId.getAndIncrement();
                resources.put(handle, res);
                activeResources.incrementAndGet();
                return handle;
            } catch (Throwable th) {
                res.free();
                throw th;
            }
        }

        @Override
        public int getExtentPlanBaseSurvivorCount(long plan) {
            final ExtentPlanObj obj = plans.get(plan);
            return obj == null ? 0 : obj.baseSurvivors.size();
        }

        @Override
        public int getExtentPlanCount(long plan) {
            final ExtentPlanObj obj = plans.get(plan);
            return obj == null ? 0 : obj.extents.size();
        }

        @Override
        public int getExtentPlanPathsSize(long plan) {
            final ExtentPlanObj obj = plans.get(plan);
            return obj == null ? 0 : obj.packedPaths.length;
        }

        @Override
        public void installExtents(long plan, DirectLongList externalBuffers) {
            installExtentsCalls.incrementAndGet();
            final ExtentPlanObj planObj = plans.get(plan);
            if (planObj == null) {
                throw CairoException.critical(0).put("unknown extent plan [plan=").put(plan).put(']');
            }
            final int extCount = planObj.extents.size();
            if (externalBuffers.size() != (long) extCount * EXTERNAL_BUFFER_LONGS) {
                throw CairoException.critical(0).put("external buffer count mismatch");
            }
            for (int i = 0; i < extCount; i++) {
                final ExtentItem item = planObj.extents.getQuick(i);
                final long addr = externalBuffers.get((long) i * EXTERNAL_BUFFER_LONGS);
                final long validLen = externalBuffers.get((long) i * EXTERNAL_BUFFER_LONGS + 1);
                if (validLen < item.readLen) {
                    throw CairoException.critical(0).put("truncated external extent buffer [expected=")
                            .put(item.readLen).put(", actual=").put(validLen).put(']');
                }
                installedExtents.put(extentKey(item.runSlot, item.colId), new ExternalSlice(addr, validLen));
            }
        }

        @Override
        public boolean isExtentPlanIncludingRemaining(long plan) {
            final ExtentPlanObj obj = plans.get(plan);
            return obj != null && obj.includesRemaining;
        }

        @Override
        public long materializeRemaining(
                RowGroupBuffers buffers,
                int columnOffset,
                DirectIntList columns,
                int rowLo,
                int rowHi,
                long survivorRowsAddress,
                long survivorRowCount,
                boolean fillNulls
        ) {
            return materializeRemainingWithBase(
                    buffers,
                    columnOffset,
                    columns,
                    rowLo,
                    rowHi,
                    survivorRowsAddress,
                    survivorRowCount,
                    fillNulls,
                    0,
                    0,
                    REMAINING_BASE_LAYOUT_WINDOW_INDEXED
            );
        }

        @Override
        public long materializeRemainingWithBase(
                RowGroupBuffers buffers,
                int columnOffset,
                DirectIntList columns,
                int rowLo,
                int rowHi,
                long survivorRowsAddress,
                long survivorRowCount,
                boolean fillNulls,
                long remainingBaseViewsAddress,
                int remainingBaseViewCount,
                int remainingBaseLayout
        ) {
            materializeRemainingWithBaseCalls.incrementAndGet();
            ensureMergedRows();
            final int clampedLo = Math.max(0, Math.min(rowLo, mergedRows.length));
            final int clampedHi = Math.max(clampedLo, Math.min(rowHi, mergedRows.length));
            observedInputRows += (clampedHi - clampedLo);
            observedSurvivorRows += survivorRowCount;

            tempBaseViews.clear();
            parseBaseViews(remainingBaseViewsAddress, remainingBaseViewCount, tempBaseViews);
            if (remainingBaseLayout == REMAINING_BASE_LAYOUT_WINDOW_INDEXED) {
                validateBaseViewsAbi(boundState.spec.windows.getQuick(preparedWindowIndex), tempBaseViews);
            }
            validateVarcharAuxBounds(tempBaseViews);

            final int colCount = (int) (columns.size() >>> 1);
            final IntList colIds = new IntList(colCount);
            final IntList colTypes = new IntList(colCount);
            for (int c = 0; c < colCount; c++) {
                colIds.add(columns.get(2L * c));
                colTypes.add(columns.get(2L * c + 1));
            }
            // Build base-row-to-compact-slot lookup if layout is COMPACT_SURVIVORS.
            final IntList baseRowList = remainingBaseLayout == REMAINING_BASE_LAYOUT_COMPACT_SURVIVORS
                    ? collectBaseSurvivors(clampedLo, clampedHi, survivorRowsAddress, survivorRowCount)
                    : null;

            return materializeColumns(
                    buffers,
                    columnOffset,
                    colIds,
                    colTypes,
                    clampedLo,
                    clampedHi,
                    survivorRowsAddress,
                    survivorRowCount,
                    fillNulls,
                    tempBaseViews,
                    remainingBaseLayout,
                    baseRowList,
                    false
            );
        }

        @Override
        public int observedSelectivityPermille() {
            if (observedInputRows <= 0) {
                return -1;
            }
            return (int) Math.min(1000L, (observedSurvivorRows * 1000L) / observedInputRows);
        }

        @Override
        public long planFetchRunRowsExtents(DirectLongList refs, DirectIntList projectionPairs) {
            final ObjList<ExtentItem> items = new ObjList<>();
            final IntList seenRunSlots = new IntList();
            for (long i = 0, n = refs.size(); i < n; i++) {
                final long ref = refs.get(i);
                if (ref >= 0) {
                    throw CairoException.critical(0).put("fetchRunRows expects Run ref < 0 [ref=").put(ref).put(']');
                }
                final int runSlot = (int) ((ref >>> SOURCE_REF_RUN_SLOT_SHIFT) & 0x7FFFL);
                if (!containsInt(seenRunSlots, runSlot)) {
                    seenRunSlots.add(runSlot);
                }
            }
            final int colCount = (int) (projectionPairs.size() >>> 1);
            for (int r = 0, rn = seenRunSlots.size(); r < rn; r++) {
                final int runSlot = seenRunSlots.getQuick(r);
                final RunFileSpec run = boundState.findRun(runSlot);
                if (run == null) {
                    continue;
                }
                for (int c = 0; c < colCount; c++) {
                    final int colId = projectionPairs.get(2L * c);
                    final int idx = run.findCol(colId);
                    if (idx >= 0 && run.colLengths[idx] > 0) {
                        items.add(new ExtentItem(runSlot, colId, run.filePath, run.colOffsets[idx], run.colLengths[idx]));
                    }
                }
            }
            fetchRunRowsExtentsPlanned.addAndGet(items.size());
            return registerPlan(new ExtentPlanObj(items, new IntList(), false, isDirectIo));
        }

        @Override
        public long planRemainingExtents(
                DirectIntList columns,
                int rowLo,
                int rowHi,
                long survivorRowsAddress,
                long survivorRowCount
        ) {
            remainingPlansCount.incrementAndGet();
            ensureMergedRows();
            final int clampedLo = Math.max(0, Math.min(rowLo, mergedRows.length));
            final int clampedHi = Math.max(clampedLo, Math.min(rowHi, mergedRows.length));
            final WindowSpec ws = boundState.spec.windows.getQuick(preparedWindowIndex);

            final IntList baseSurvivors = new IntList();
            final IntList hitRunSlots = new IntList();
            for (long i = 0; i < survivorRowCount; i++) {
                final int rel = (int) Unsafe.getLong(survivorRowsAddress + i * Long.BYTES);
                final int idx = clampedLo + rel;
                if (idx < clampedLo || idx >= clampedHi) {
                    continue;
                }
                final long ref = mergedRows[idx].sourceRef;
                if (ref >= 0) {
                    final int localBaseRow = (int) (ref - ws.baseRowOffset);
                    if (!containsInt(baseSurvivors, localBaseRow)) {
                        baseSurvivors.add(localBaseRow);
                    }
                } else {
                    final int runSlot = (int) ((ref >>> SOURCE_REF_RUN_SLOT_SHIFT) & 0x7FFFL);
                    if (!containsInt(hitRunSlots, runSlot)) {
                        hitRunSlots.add(runSlot);
                    }
                }
            }
            sortIntList(baseSurvivors);

            final ObjList<ExtentItem> items = new ObjList<>();
            final int colCount = (int) (columns.size() >>> 1);
            for (int r = 0, rn = hitRunSlots.size(); r < rn; r++) {
                final int runSlot = hitRunSlots.getQuick(r);
                final RunFileSpec run = boundState.findRun(runSlot);
                if (run == null) {
                    continue;
                }
                for (int c = 0; c < colCount; c++) {
                    final int colId = columns.get(2L * c);
                    if (installedExtents.containsKey(extentKey(runSlot, colId))) {
                        continue;
                    }
                    final int idx = run.findCol(colId);
                    if (idx >= 0 && run.colLengths[idx] > 0) {
                        items.add(new ExtentItem(runSlot, colId, run.filePath, run.colOffsets[idx], run.colLengths[idx]));
                    }
                }
            }
            remainingExtentsPlanned.addAndGet(items.size());
            return registerPlan(new ExtentPlanObj(items, baseSurvivors, false, isDirectIo));
        }

        @Override
        public long planWindowExtents(boolean includeRemaining) {
            windowPlansCount.incrementAndGet();
            if (includeRemaining) {
                coalescedPlansCount.incrementAndGet();
            }
            final WindowSpec ws = boundState.spec.windows.getQuick(preparedWindowIndex);
            final IntList neededCols = new IntList();
            final int colLimit = includeRemaining ? projectionColIds.size() : primaryColumnCount;
            for (int c = 0; c < colLimit; c++) {
                final int colId = projectionColIds.getQuick(c);
                if (!containsInt(neededCols, colId)) {
                    neededCols.add(colId);
                }
            }
            if (!containsInt(neededCols, boundState.spec.timestampColId)) {
                neededCols.add(boundState.spec.timestampColId);
            }
            if (ws.isInexact) {
                for (int dk : boundState.spec.dedupKeyColIds) {
                    if (!containsInt(neededCols, dk)) {
                        neededCols.add(dk);
                    }
                }
            }
            final ObjList<ExtentItem> items = new ObjList<>();
            for (int r = 0, rn = ws.runs.size(); r < rn; r++) {
                final RunFileSpec run = ws.runs.getQuick(r);
                for (int c = 0, cn = neededCols.size(); c < cn; c++) {
                    final int colId = neededCols.getQuick(c);
                    if (installedExtents.containsKey(extentKey(run.runSlot, colId))) {
                        continue;
                    }
                    final int idx = run.findCol(colId);
                    if (idx >= 0 && run.colLengths[idx] > 0) {
                        items.add(new ExtentItem(run.runSlot, colId, run.filePath, run.colOffsets[idx], run.colLengths[idx]));
                    }
                }
            }
            windowExtentsPlanned.addAndGet(items.size());
            return registerPlan(new ExtentPlanObj(items, new IntList(), includeRemaining, isDirectIo));
        }

        @Override
        public long planWindowExtentsAdaptive(int selectivityHintPermille) {
            final int effectiveThreshold = coalescePermilleOverride >= 0 ? coalescePermilleOverride : coalesceSelectivityPermille;
            final boolean hasRemaining = projectionColIds.size() > primaryColumnCount;
            final int sel = selectivityHintPermille >= 0 ? selectivityHintPermille : observedSelectivityPermille();
            final boolean includeRemaining = !hasRemaining || (sel >= 0 && sel >= effectiveThreshold);
            return planWindowExtents(includeRemaining);
        }

        @Override
        public void prepareWindow(
                int windowIndex,
                DirectIntList projectionPairs,
                int primaryColumnCount,
                long baseViewsAddress,
                int baseViewCount,
                long baseDedupSortVersion,
                long memoryTrackerAddress
        ) {
            prepareWindow(windowIndex, projectionPairs, primaryColumnCount, baseViewsAddress, baseViewCount, baseDedupSortVersion, memoryTrackerAddress, 0, -1);
        }

        @Override
        public void prepareWindow(
                int windowIndex,
                DirectIntList projectionPairs,
                int primaryColumnCount,
                long baseViewsAddress,
                int baseViewCount,
                long baseDedupSortVersion,
                long memoryTrackerAddress,
                int baseRowLo,
                int baseRowHi
        ) {
            releaseWindow();
            if (boundState == null) {
                throw CairoException.critical(0).put("test delta decoder not bound");
            }
            if (windowIndex < 0 || windowIndex >= boundState.spec.windows.size()) {
                throw CairoException.critical(0).put("window index out of bounds [window=").put(windowIndex).put(']');
            }
            if (!PartitionFrameState.requiresMaterialization(boundState.handle, windowIndex)) {
                throw CairoException.critical(0)
                        .put("prepareWindow called on base-only window without delta [window=").put(windowIndex).put(']');
            }
            this.preparedWindowIndex = windowIndex;
            this.primaryColumnCount = primaryColumnCount;
            this.memoryTrackerAddr = memoryTrackerAddress;
            this.baseRowLo = baseRowLo;
            this.baseRowHi = baseRowHi;
            this.projectionColIds.clear();
            this.projectionColTypes.clear();
            for (long i = 0, n = projectionPairs.size(); i < n; i += 2) {
                projectionColIds.add(projectionPairs.get(i));
                projectionColTypes.add(projectionPairs.get(i + 1));
            }
            this.primaryBaseViews.clear();
            parseBaseViews(baseViewsAddress, baseViewCount, this.primaryBaseViews);
            final WindowSpec ws = boundState.spec.windows.getQuick(windowIndex);
            validateBaseViewsAbi(ws, this.primaryBaseViews);
            this.installedExtents.clear();
            this.mergedRows = null;
            this.isWindowPrepared = true;
            if (ws.requiresPreviousWindow && windowIndex > 0) {
                this.requiredBaseWindow = windowIndex - 1;
                requiredBaseWindowCalls.incrementAndGet();
            } else {
                this.requiredBaseWindow = -1;
            }
        }

        @Override
        public void releaseDecodeResource(long resource) {
            if (resource != 0) {
                final ResourceObj obj = resources.remove(resource);
                if (obj != null) {
                    obj.free();
                    activeResources.decrementAndGet();
                }
            }
        }

        @Override
        public void releaseExtentPlan(long plan) {
            if (plan != 0) {
                if (plans.remove(plan) != null) {
                    activePlans.decrementAndGet();
                }
            }
        }

        @Override
        public void releaseWindow() {
            isWindowPrepared = false;
            preparedWindowIndex = -1;
            primaryBaseViews.clear();
            installedExtents.clear();
            mergedRows = null;
            requiredBaseWindow = -1;
            allowBorrowedBase = false;
        }

        @Override
        public int requiredBaseWindow() {
            return requiredBaseWindow;
        }

        @Override
        public void setAllowBorrowedBase(boolean allow) {
            this.allowBorrowedBase = allow;
        }

        @Override
        public void setCoalesceSelectivityPermille(int permille) {
            this.coalesceSelectivityPermille = permille;
        }

        @Override
        public long sourceRowRefsAddress(long resource) {
            final ResourceObj obj = resources.get(resource);
            return obj == null ? 0 : obj.refsAddr;
        }

        @Override
        public long sourceRowTimestampsAddress(long resource) {
            final ResourceObj obj = resources.get(resource);
            return obj == null ? 0 : obj.tsAddr;
        }

        @Override
        public boolean supportsExplicitExtents() {
            return isExplicitIoSupported;
        }

        @Override
        public boolean supportsLazyRemainingBase() {
            return isLazyRemainingBaseEnabled;
        }

        @Override
        public void writeExtentPlanBaseSurvivors(long plan, DirectIntList out) {
            out.clear();
            final ExtentPlanObj obj = plans.get(plan);
            if (obj != null) {
                for (int i = 0, n = obj.baseSurvivors.size(); i < n; i++) {
                    out.add(obj.baseSurvivors.getQuick(i));
                }
            }
        }

        @Override
        public void writeExtentPlanDescriptors(long plan, DirectLongList out) {
            out.clear();
            final ExtentPlanObj obj = plans.get(plan);
            if (obj == null) {
                return;
            }
            final long flags = obj.isDirectIo ? EXTENT_FLAG_DIRECT_IO : 0L;
            final long corruptOffLen = corruptExtentPathOffLen;
            for (int i = 0, n = obj.extents.size(); i < n; i++) {
                final ExtentItem item = obj.extents.getQuick(i);
                out.add((i == 0 && corruptOffLen != Long.MIN_VALUE) ? corruptOffLen : obj.pathOffLen[i]);
                out.add(item.fileOffset);
                out.add(item.readLen);
                out.add(flags);
            }
        }

        @Override
        public int writeExtentPlanPaths(long plan, long outAddr, int cap) {
            final ExtentPlanObj obj = plans.get(plan);
            if (obj == null || obj.packedPaths.length == 0) {
                return 0;
            }
            if (cap < obj.packedPaths.length) {
                throw CairoException.critical(0).put("path buffer too small");
            }
            for (int i = 0; i < obj.packedPaths.length; i++) {
                Unsafe.putByte(outAddr + i, obj.packedPaths[i]);
            }
            return obj.packedPaths.length;
        }

        private IntList collectBaseSurvivors(int lo, int hi, long survAddr, long survCount) {
            final WindowSpec ws = boundState.spec.windows.getQuick(preparedWindowIndex);
            final IntList out = new IntList();
            for (long i = 0; i < survCount; i++) {
                final int rel = (int) Unsafe.getLong(survAddr + i * Long.BYTES);
                final int idx = lo + rel;
                if (idx >= lo && idx < hi) {
                    final long ref = mergedRows[idx].sourceRef;
                    if (ref >= 0) {
                        final int localBaseRow = (int) (ref - ws.baseRowOffset);
                        if (!containsInt(out, localBaseRow)) {
                            out.add(localBaseRow);
                        }
                    }
                }
            }
            sortIntList(out);
            return out;
        }

        private void ensureMergedRows() {
            if (mergedRows != null) {
                return;
            }
            if (!isWindowPrepared) {
                throw CairoException.critical(0).put("window not prepared");
            }
            final WindowSpec ws = boundState.spec.windows.getQuick(preparedWindowIndex);
            final int effBaseLo = Math.max(0, baseRowLo);
            final int effBaseHi = baseRowHi < 0 ? (int) ws.baseRows : Math.min((int) ws.baseRows, baseRowHi);
            final int baseCount = Math.max(0, effBaseHi - effBaseLo);

            final BaseView tsView = findBaseView(primaryBaseViews, boundState.spec.timestampColId);
            final int dedupColId = ws.isInexact && boundState.spec.dedupKeyColIds.length > 0 ? boundState.spec.dedupKeyColIds[0] : -1;
            final BaseView dkView = dedupColId >= 0 ? findBaseView(primaryBaseViews, dedupColId) : null;

            int total = baseCount;
            for (int r = 0, rn = ws.runs.size(); r < rn; r++) {
                total += ws.runs.getQuick(r).rowCount;
            }
            final MergedRow[] rows = new MergedRow[total];
            int pos = 0;
            int seq = 0;
            for (int i = effBaseLo; i < effBaseHi; i++) {
                final long physRow = ws.baseRowOffset + i;
                final long ts = readBaseLong(tsView, physRow, ws);
                final long dk = dkView != null ? readBaseLong(dkView, physRow, ws) : Numbers.LONG_NULL;
                rows[pos++] = new MergedRow(ts, dk, physRow, seq++);
            }
            for (int r = 0, rn = ws.runs.size(); r < rn; r++) {
                final RunFileSpec run = ws.runs.getQuick(r);
                final long tsBuf = resolveRunExtentPtr(run, boundState.spec.timestampColId);
                final long dkBuf = dedupColId >= 0 ? resolveRunExtentPtr(run, dedupColId) : 0;
                final long tsTempSize = tsBuf < 0 ? run.colLengths[run.findCol(boundState.spec.timestampColId)] : 0;
                final long dkTempSize = dkBuf < 0 ? run.colLengths[run.findCol(dedupColId)] : 0;
                final long tsAddr = tsBuf < 0 ? -tsBuf : tsBuf;
                final long dkAddr = dkBuf < 0 ? -dkBuf : dkBuf;
                try {
                    for (int row = 0; row < run.rowCount; row++) {
                        final long ts = Unsafe.getLong(tsAddr + (long) row * Long.BYTES);
                        final long dk = dkAddr != 0 ? Unsafe.getLong(dkAddr + (long) row * Long.BYTES) : Numbers.LONG_NULL;
                        rows[pos++] = new MergedRow(ts, dk, makeRunSourceRef(run.runSlot, row), seq++);
                    }
                } finally {
                    if (tsTempSize > 0) {
                        Unsafe.free(tsAddr, tsTempSize, MemoryTag.NATIVE_DEFAULT);
                    }
                    if (dkTempSize > 0) {
                        Unsafe.free(dkAddr, dkTempSize, MemoryTag.NATIVE_DEFAULT);
                    }
                }
            }
            Arrays.sort(rows, (a, b) -> {
                int cmp = Long.compare(a.ts, b.ts);
                if (cmp != 0) {
                    return cmp;
                }
                if (ws.isInexact) {
                    cmp = Long.compare(a.dedupKey, b.dedupKey);
                    if (cmp != 0) {
                        return cmp;
                    }
                }
                return Integer.compare(a.orderSeq, b.orderSeq);
            });
            if (!ws.isInexact || rows.length <= 1) {
                mergedRows = rows;
            } else {
                // Keep last-write-wins (highest orderSeq) per (ts, dedupKey).
                int outLen = 0;
                final MergedRow[] deduped = new MergedRow[rows.length];
                for (int i = 0; i < rows.length; i++) {
                    if (i + 1 < rows.length && rows[i].ts == rows[i + 1].ts && rows[i].dedupKey == rows[i + 1].dedupKey) {
                        continue;
                    }
                    deduped[outLen++] = rows[i];
                }
                mergedRows = Arrays.copyOf(deduped, outLen);
            }
        }

        private void ensureOutputViews(int colCount) {
            if (outputViews == null) {
                outputViews = new DirectLongList(Math.max(16, (long) colCount * OUTPUT_VIEW_LONGS), MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
            }
            final long cells = (long) colCount * OUTPUT_VIEW_LONGS;
            outputViews.clear();
            if (cells > 0) {
                outputViews.ensureCapacity(cells);
                outputViews.setPos(cells);
            }
        }

        private long extentKey(int runSlot, int colId) {
            return ((long) runSlot << 32) | (colId & 0xffff_ffffL);
        }

        private @Nullable BaseView findBaseView(ObjList<BaseView> list, int colId) {
            for (int i = 0, n = list.size(); i < n; i++) {
                final BaseView v = list.getQuick(i);
                if (v.colId == colId) {
                    return v;
                }
            }
            return null;
        }

        private long materializeColumns(
                RowGroupBuffers buffers,
                int columnOffset,
                IntList colIds,
                IntList colTypes,
                int lo,
                int hi,
                long survivorRowsAddr,
                long survivorRowCount,
                boolean fillNulls,
                ObjList<BaseView> suppliedBaseViews,
                int baseLayout,
                @Nullable IntList compactBaseRowIds,
                boolean emitSidecars
        ) {
            final WindowSpec ws = boundState.spec.windows.getQuick(preparedWindowIndex);
            final int inputRows = hi - lo;
            final boolean isFiltered = survivorRowCount >= 0;
            final int outRows = isFiltered ? (fillNulls ? inputRows : (int) survivorRowCount) : inputRows;

            // Build per-output-row MergedRow (null entry means fill-null hole).
            final MergedRow[] outMerged = new MergedRow[outRows];
            boolean allPureBase = outRows > 0;
            if (!isFiltered) {
                for (int r = 0; r < outRows; r++) {
                    outMerged[r] = mergedRows[lo + r];
                    if (outMerged[r].sourceRef < 0) {
                        allPureBase = false;
                    }
                }
            } else if (!fillNulls) {
                for (int r = 0; r < outRows; r++) {
                    final int rel = (int) Unsafe.getLong(survivorRowsAddr + (long) r * Long.BYTES);
                    outMerged[r] = mergedRows[lo + rel];
                    if (outMerged[r].sourceRef < 0) {
                        allPureBase = false;
                    }
                }
            } else {
                allPureBase = false;
                for (long i = 0; i < survivorRowCount; i++) {
                    final int rel = (int) Unsafe.getLong(survivorRowsAddr + i * Long.BYTES);
                    if (rel >= 0 && rel < outRows) {
                        outMerged[rel] = mergedRows[lo + rel];
                    }
                }
            }

            long refsAddr = 0;
            long refsSize = 0;
            long tsAddr = 0;
            long tsSize = 0;
            if (emitSidecars && outRows > 0) {
                refsSize = (long) outRows * Long.BYTES;
                tsSize = (long) outRows * Long.BYTES;
                refsAddr = trackAlloc(memoryTrackerAddr, refsSize);
                try {
                    tsAddr = trackAlloc(memoryTrackerAddr, tsSize);
                } catch (Throwable th) {
                    trackFree(memoryTrackerAddr, refsAddr, refsSize);
                    throw th;
                }
                for (int r = 0; r < outRows; r++) {
                    Unsafe.putLong(refsAddr + (long) r * Long.BYTES, outMerged[r].sourceRef);
                    Unsafe.putLong(tsAddr + (long) r * Long.BYTES, outMerged[r].ts);
                }
            }

            final int colCount = colIds.size();
            ensureOutputViews(colCount);
            final ResourceObj res = new ResourceObj(outRows, memoryTrackerAddr, refsAddr, refsSize, tsAddr, tsSize);
            try {
                for (int c = 0; c < colCount; c++) {
                    final int colId = colIds.getQuick(c);
                    final int colType = colTypes.getQuick(c);
                    BaseView baseView = findBaseView(suppliedBaseViews, colId);
                    int effectiveLayout = baseLayout;
                    if (baseView == null && suppliedBaseViews != primaryBaseViews) {
                        baseView = findBaseView(primaryBaseViews, colId);
                        effectiveLayout = REMAINING_BASE_LAYOUT_WINDOW_INDEXED;
                    }

                    // Zero-copy borrowed base fast path when opted in and survivors match compact base buffers 1:1.
                    if (allowBorrowedBase && allPureBase && baseView != null && baseView.dataAddr != 0
                            && effectiveLayout == REMAINING_BASE_LAYOUT_COMPACT_SURVIVORS
                            && compactBaseRowIds != null && compactBaseRowIds.size() == outRows
                            && !ColumnType.isVarSize(colType)) {
                        boolean matchesCompactOrder = true;
                        for (int r = 0; r < outRows; r++) {
                            if ((int) (outMerged[r].sourceRef - ws.baseRowOffset) != compactBaseRowIds.getQuick(r)) {
                                matchesCompactOrder = false;
                                break;
                            }
                        }
                        if (matchesCompactOrder) {
                            setOutputView(c, baseView.dataAddr, baseView.dataSize, baseView.auxAddr, baseView.auxSize);
                            borrowedBaseOutputCount.incrementAndGet();
                            continue;
                        }
                    }

                    materializeOneColumn(res, c, colId, colType, outMerged, outRows, ws, baseView, effectiveLayout, compactBaseRowIds);
                }
                buffers.installExternalColumnViews(columnOffset, colCount == 0 ? 0 : outputViews.getAddress(), colCount);
                final long handle = nextResourceId.getAndIncrement();
                resources.put(handle, res);
                activeResources.incrementAndGet();
                return handle;
            } catch (Throwable th) {
                res.free();
                throw th;
            }
        }

        private void materializeOneColumn(
                ResourceObj res,
                int outSlot,
                int colId,
                int colType,
                MergedRow[] outMerged,
                int outRows,
                WindowSpec ws,
                @Nullable BaseView baseView,
                int baseLayout,
                @Nullable IntList compactBaseRowIds
        ) {
            if (outRows == 0) {
                setOutputView(outSlot, 0, 0, 0, 0);
                return;
            }
            final int tag = ColumnType.tagOf(colType);
            if (tag == ColumnType.VARCHAR || tag == ColumnType.VARCHAR_SLICE) {
                materializeVarcharColumn(res, outSlot, colId, colType, outMerged, outRows, ws, baseView, baseLayout, compactBaseRowIds);
                return;
            }
            if (tag == ColumnType.ARRAY) {
                materializeArrayColumn(res, outSlot, outMerged, outRows, ws, baseView, baseLayout, compactBaseRowIds);
                return;
            }
            final int elemBytes = ColumnType.sizeOf(colType);
            final long totalBytes = (long) outRows * elemBytes;
            final long dst = trackAlloc(res.memoryTrackerAddr, totalBytes);
            res.addAlloc(dst, totalBytes);
            for (int r = 0; r < outRows; r++) {
                final MergedRow mr = outMerged[r];
                if (mr == null) {
                    writeNullFixed(dst + (long) r * elemBytes, colType);
                } else if (mr.sourceRef >= 0) {
                    writeBaseFixed(dst + (long) r * elemBytes, colType, baseView, mr.sourceRef, ws, baseLayout, compactBaseRowIds);
                } else {
                    writeRunFixed(dst + (long) r * elemBytes, colType, colId, mr.sourceRef, null);
                }
            }
            setOutputView(outSlot, dst, totalBytes, 0, 0);
        }

        private void materializeRunRefColumn(
                ResourceObj res,
                int outSlot,
                int colId,
                int colType,
                DirectLongList refs,
                int refCount,
                ConcurrentHashMap<Long, ExternalSlice> fetchSlices
        ) {
            if (refCount == 0) {
                setOutputView(outSlot, 0, 0, 0, 0);
                return;
            }
            final int tag = ColumnType.tagOf(colType);
            if (tag == ColumnType.VARCHAR || tag == ColumnType.VARCHAR_SLICE) {
                final String[] values = new String[refCount];
                for (int r = 0; r < refCount; r++) {
                    values[r] = readRunVarchar(colId, refs.get(r), fetchSlices);
                }
                if (tag == ColumnType.VARCHAR_SLICE) {
                    installVarcharSlice(res, outSlot, values);
                } else {
                    installPackedVarchar(res, outSlot, values);
                }
                return;
            }
            final int elemBytes = ColumnType.sizeOf(colType);
            final long totalBytes = (long) refCount * elemBytes;
            final long dst = trackAlloc(res.memoryTrackerAddr, totalBytes);
            res.addAlloc(dst, totalBytes);
            for (int r = 0; r < refCount; r++) {
                writeRunFixed(dst + (long) r * elemBytes, colType, colId, refs.get(r), fetchSlices);
            }
            setOutputView(outSlot, dst, totalBytes, 0, 0);
        }

        private void installVarcharSlice(ResourceObj res, int outSlot, @Nullable String[] values) {
            final int n = values.length;
            final byte[][] utf8 = new byte[n][];
            long totalData = 0;
            for (int i = 0; i < n; i++) {
                if (values[i] != null) {
                    utf8[i] = values[i].getBytes(StandardCharsets.UTF_8);
                    totalData += utf8[i].length;
                }
            }
            final long auxLen = (long) n * 16L;
            final long auxAddr = auxLen > 0 ? trackAlloc(res.memoryTrackerAddr, auxLen) : 0;
            if (auxAddr != 0) {
                res.addAlloc(auxAddr, auxLen);
            }
            final long dataAddr = totalData > 0 ? trackAlloc(res.memoryTrackerAddr, totalData) : 0;
            if (dataAddr != 0) {
                res.addAlloc(dataAddr, totalData);
            }
            long dataOff = 0;
            for (int i = 0; i < n; i++) {
                final long entry = auxAddr + (long) i * 16L;
                final byte[] b = utf8[i];
                if (b == null) {
                    Unsafe.putInt(entry, VarcharTypeDriver.VARCHAR_HEADER_FLAG_NULL);
                    Unsafe.putInt(entry + 4L, 0);
                    Unsafe.putLong(entry + 8L, 0L);
                } else {
                    final boolean ascii = isAscii(b);
                    final int header = (b.length << 4) | (ascii ? 2 : 0);
                    final long ptr = dataAddr + dataOff;
                    for (int k = 0; k < b.length; k++) {
                        Unsafe.putByte(ptr + k, b[k]);
                    }
                    Unsafe.putInt(entry, header);
                    Unsafe.putInt(entry + 4L, 0);
                    Unsafe.putLong(entry + 8L, ptr);
                    dataOff += b.length;
                }
            }
            // VARCHAR_SLICE puts 16-byte [header, ptr] entries in aux and dataSize == 0 (pointers live in ResourceObj).
            setOutputView(outSlot, 0, 0, auxAddr, auxLen);
        }

        private void materializeArrayColumn(
                ResourceObj res,
                int outSlot,
                MergedRow[] outMerged,
                int outRows,
                WindowSpec ws,
                @Nullable BaseView baseView,
                int baseLayout,
                @Nullable IntList compactBaseRowIds
        ) {
            final long auxLen = (long) outRows * 16L;
            final long auxAddr = auxLen > 0 ? trackAlloc(res.memoryTrackerAddr, auxLen) : 0;
            if (auxAddr != 0) {
                res.addAlloc(auxAddr, auxLen);
            }
            // Mirror Enterprise Rust's origin = offset(entries[0]) indexing into baseView.dataAddr.
            final long baseOrigin = (baseView != null && baseView.auxAddr != 0 && baseView.auxSize >= 16L)
                    ? (Unsafe.getLong(baseView.auxAddr) & 0xFFFF_FFFF_FFFFL)
                    : 0L;
            long totalData = 0;
            for (int r = 0; r < outRows; r++) {
                final MergedRow mr = outMerged[r];
                if (mr != null && mr.sourceRef >= 0 && baseView != null && baseView.auxAddr != 0) {
                    final long srcRow = resolveBaseRow(baseView, mr.sourceRef, ws, baseLayout, compactBaseRowIds);
                    if (srcRow >= 0 && (srcRow + 1) * 16L <= baseView.auxSize) {
                        totalData += Unsafe.getLong(baseView.auxAddr + (srcRow << 4) + Long.BYTES) & 0xFFFF_FFFFL;
                    }
                }
            }
            final long dataAddr = totalData > 0 ? trackAlloc(res.memoryTrackerAddr, totalData) : 0;
            if (dataAddr != 0) {
                res.addAlloc(dataAddr, totalData);
            }
            long writeOff = 0;
            for (int r = 0; r < outRows; r++) {
                final long dstEntry = auxAddr + ((long) r << 4);
                final MergedRow mr = outMerged[r];
                if (mr != null && mr.sourceRef >= 0 && baseView != null && baseView.auxAddr != 0) {
                    final long srcRow = resolveBaseRow(baseView, mr.sourceRef, ws, baseLayout, compactBaseRowIds);
                    if (srcRow >= 0 && (srcRow + 1) * 16L <= baseView.auxSize) {
                        final long srcEntry = baseView.auxAddr + (srcRow << 4);
                        final long srcW0 = Unsafe.getLong(srcEntry);
                        final long srcW1 = Unsafe.getLong(srcEntry + Long.BYTES);
                        final long len = srcW1 & 0xFFFF_FFFFL;
                        if (len > 0) {
                            final long relOff = (srcW0 & 0xFFFF_FFFF_FFFFL) - baseOrigin;
                            if (relOff < 0 || relOff + len > baseView.dataSize) {
                                throw CairoException.critical(0)
                                        .put("ARRAY base payload out of bounds [relOff=").put(relOff)
                                        .put(", len=").put(len)
                                        .put(", dataSize=").put(baseView.dataSize).put(']');
                            }
                            Unsafe.copyMemory(baseView.dataAddr + relOff, dataAddr + writeOff, len);
                            Unsafe.putLong(dstEntry, (srcW0 & ~0xFFFF_FFFF_FFFFL) | (writeOff & 0xFFFF_FFFF_FFFFL));
                            Unsafe.putLong(dstEntry + Long.BYTES, srcW1);
                            writeOff += len;
                            continue;
                        }
                    }
                }
                Unsafe.putLong(dstEntry, writeOff & 0xFFFF_FFFF_FFFFL);
                Unsafe.putLong(dstEntry + Long.BYTES, 0L);
            }
            setOutputView(outSlot, dataAddr, totalData, auxAddr, auxLen);
        }

        private void materializeVarcharColumn(
                ResourceObj res,
                int outSlot,
                int colId,
                int colType,
                MergedRow[] outMerged,
                int outRows,
                WindowSpec ws,
                @Nullable BaseView baseView,
                int baseLayout,
                @Nullable IntList compactBaseRowIds
        ) {
            final String[] values = new String[outRows];
            final Utf8SplitString view = new Utf8SplitString();
            for (int r = 0; r < outRows; r++) {
                final MergedRow mr = outMerged[r];
                if (mr == null) {
                    values[r] = null;
                } else if (mr.sourceRef >= 0) {
                    values[r] = readBaseVarchar(baseView, mr.sourceRef, ws, baseLayout, compactBaseRowIds, view);
                } else {
                    values[r] = readRunVarchar(colId, mr.sourceRef, null);
                }
            }
            if (ColumnType.tagOf(colType) == ColumnType.VARCHAR_SLICE) {
                installVarcharSlice(res, outSlot, values);
            } else {
                installPackedVarchar(res, outSlot, values);
            }
        }

        private void installPackedVarchar(ResourceObj res, int outSlot, @Nullable String[] values) {
            final byte[] packed = packVarcharColumn(values);
            final long auxLen = getLeLong(packed, 0);
            final long dataLen = getLeLong(packed, 8);
            final long auxAddr = auxLen > 0 ? trackAlloc(res.memoryTrackerAddr, auxLen) : 0;
            if (auxAddr != 0) {
                res.addAlloc(auxAddr, auxLen);
                for (int i = 0; i < auxLen; i++) {
                    Unsafe.putByte(auxAddr + i, packed[16 + i]);
                }
            }
            final long dataAddr = dataLen > 0 ? trackAlloc(res.memoryTrackerAddr, dataLen) : 0;
            if (dataAddr != 0) {
                res.addAlloc(dataAddr, dataLen);
                for (int i = 0; i < dataLen; i++) {
                    Unsafe.putByte(dataAddr + i, packed[(int) (16 + auxLen + i)]);
                }
            }
            setOutputView(outSlot, dataAddr, dataLen, auxAddr, auxLen);
        }

        private void parseBaseViews(long addr, int count, ObjList<BaseView> target) {
            if (addr == 0 || count <= 0) {
                return;
            }
            for (int i = 0; i < count; i++) {
                final long off = addr + (long) i * BASE_VIEW_LONGS * Long.BYTES;
                target.add(new BaseView(
                        (int) Unsafe.getLong(off),
                        (int) Unsafe.getLong(off + 8L),
                        Unsafe.getLong(off + 16L),
                        Unsafe.getLong(off + 24L),
                        Unsafe.getLong(off + 32L),
                        Unsafe.getLong(off + 40L),
                        Unsafe.getLong(off + 48L)
                ));
            }
        }

        private long readBaseLong(@Nullable BaseView view, long physRow, WindowSpec ws) {
            if (view == null || view.dataAddr == 0) {
                return Numbers.LONG_NULL;
            }
            final long srcRow = resolveBaseRow(view, physRow, ws, REMAINING_BASE_LAYOUT_WINDOW_INDEXED, null);
            if (srcRow < 0 || (srcRow + 1) * Long.BYTES > view.dataSize) {
                return Numbers.LONG_NULL;
            }
            return Unsafe.getLong(view.dataAddr + srcRow * Long.BYTES);
        }

        private @Nullable String readBaseVarchar(
                @Nullable BaseView view,
                long physRow,
                WindowSpec ws,
                int baseLayout,
                @Nullable IntList compactBaseRowIds,
                Utf8SplitString splitView
        ) {
            if (view == null || view.auxAddr == 0) {
                return null;
            }
            final long srcRow = resolveBaseRow(view, physRow, ws, baseLayout, compactBaseRowIds);
            if (srcRow < 0 || (srcRow + 1) * 16L > view.auxSize) {
                return null;
            }
            if (ColumnType.tagOf(view.colType) == ColumnType.VARCHAR_SLICE) {
                final Utf8Sequence seq = VarcharTypeDriver.getSliceValue(view.auxAddr, srcRow, splitView);
                return seq == null ? null : Utf8s.toString(seq);
            }
            final Utf8Sequence seq = VarcharTypeDriver.getSplitValue(
                    view.auxAddr,
                    view.auxAddr + view.auxSize,
                    view.dataAddr,
                    view.dataAddr + view.dataSize,
                    srcRow,
                    splitView
            );
            return seq == null ? null : Utf8s.toString(seq);
        }

        private @Nullable String readRunVarchar(int colId, long runRef, @Nullable ConcurrentHashMap<Long, ExternalSlice> overrideSlices) {
            final int runSlot = (int) ((runRef >>> SOURCE_REF_RUN_SLOT_SHIFT) & 0x7FFFL);
            final long runRow = runRef & SOURCE_REF_RUN_ROW_MASK;
            final RunFileSpec run = boundState.findRun(runSlot);
            if (run == null || run.findCol(colId) < 0) {
                return null;
            }
            final long buf = resolveRunExtentPtr(run, colId, overrideSlices);
            final long tempSize = buf < 0 ? run.colLengths[run.findCol(colId)] : 0;
            final long ptr = buf < 0 ? -buf : buf;
            try {
                final long auxLen = Unsafe.getLong(ptr);
                final long dataLen = Unsafe.getLong(ptr + 8L);
                final long auxPtr = ptr + 16L;
                final long dataPtr = auxPtr + auxLen;
                final Utf8SplitString view = new Utf8SplitString();
                final Utf8Sequence seq = VarcharTypeDriver.getSplitValue(auxPtr, auxPtr + auxLen, dataPtr, dataPtr + dataLen, runRow, view);
                return seq == null ? null : Utf8s.toString(seq);
            } finally {
                if (tempSize > 0) {
                    Unsafe.free(ptr, tempSize, MemoryTag.NATIVE_DEFAULT);
                }
            }
        }

        private long registerPlan(ExtentPlanObj plan) {
            final long id = nextPlanId.getAndIncrement();
            plans.put(id, plan);
            activePlans.incrementAndGet();
            return id;
        }

        private void validateBaseViewsAbi(WindowSpec ws, ObjList<BaseView> views) {
            for (int i = 0, n = views.size(); i < n; i++) {
                final BaseView v = views.getQuick(i);
                if (v.top < 0 || v.top > ws.baseRows) {
                    throw CairoException.critical(0)
                            .put("base view top out of window bounds [colId=").put(v.colId)
                            .put(", top=").put(v.top)
                            .put(", baseRows=").put(ws.baseRows).put(']');
                }
                if (v.colId == boundState.spec.timestampColId && ws.baseRows > 0 && v.top != 0) {
                    throw CairoException.critical(0)
                            .put("designated timestamp base view top must be 0 [top=").put(v.top).put(']');
                }
            }
            validateVarcharAuxBounds(views);
        }

        private void validateVarcharAuxBounds(ObjList<BaseView> views) {
            for (int i = 0, n = views.size(); i < n; i++) {
                final BaseView v = views.getQuick(i);
                final int tag = ColumnType.tagOf(v.colType);
                if (v.auxAddr == 0 || v.auxSize <= 0) {
                    continue;
                }
                if (tag == ColumnType.VARCHAR) {
                    final long rows = v.auxSize >>> 4;
                    long prevOff = 0;
                    for (long r = 0; r < rows; r++) {
                        final long entry = v.auxAddr + (r << 4);
                        final long w0 = Unsafe.getLong(entry);
                        final long w1 = Unsafe.getLong(entry + Long.BYTES);
                        final long off = w1 >>> 16;
                        if (r == 0 && off != 0) {
                            throw CairoException.critical(0)
                                    .put("M6-R2-C1 VARCHAR row 0 aux offset must be 0 [off=").put(off)
                                    .put(", dataSize=").put(v.dataSize).put(']');
                        }
                        final boolean isInlined = (w0 & 1L) != 0;
                        final boolean isNull = (w0 & 4L) != 0;
                        if (isInlined || isNull) {
                            if (off < prevOff || off > v.dataSize) {
                                throw CairoException.critical(0)
                                        .put("M6-C2 unrebased VARCHAR NULL/inlined aux offset [row=").put(r)
                                        .put(", off=").put(off)
                                        .put(", prevOff=").put(prevOff)
                                        .put(", dataSize=").put(v.dataSize).put(']');
                            }
                            prevOff = off;
                        } else {
                            final long len = (w0 >>> 4) & 0x0FFF_FFFFL;
                            if (off < prevOff || off + len > v.dataSize) {
                                throw CairoException.critical(0)
                                        .put("VARCHAR split aux offset out of bounds [row=").put(r)
                                        .put(", off=").put(off)
                                        .put(", len=").put(len)
                                        .put(", prevOff=").put(prevOff)
                                        .put(", dataSize=").put(v.dataSize).put(']');
                            }
                            prevOff = off + len;
                        }
                    }
                } else if (tag == ColumnType.ARRAY) {
                    final long rows = v.auxSize >>> 4;
                    long prevOff = 0;
                    for (long r = 0; r < rows; r++) {
                        final long entry = v.auxAddr + (r << 4);
                        final long w0 = Unsafe.getLong(entry);
                        final long w1 = Unsafe.getLong(entry + Long.BYTES);
                        final long off = w0 & 0xFFFF_FFFF_FFFFL;
                        if (r == 0 && off != 0) {
                            throw CairoException.critical(0)
                                    .put("M6-R2-C1 ARRAY row 0 aux offset must be 0 [off=").put(off)
                                    .put(", dataSize=").put(v.dataSize).put(']');
                        }
                        final long len = w1 & 0xFFFF_FFFFL;
                        if (len == 0) {
                            if (off < prevOff || off > v.dataSize) {
                                throw CairoException.critical(0)
                                        .put("ARRAY empty/null aux offset out of bounds [row=").put(r)
                                        .put(", off=").put(off)
                                        .put(", prevOff=").put(prevOff)
                                        .put(", dataSize=").put(v.dataSize).put(']');
                            }
                            prevOff = off;
                        } else {
                            if (off < prevOff || off + len > v.dataSize) {
                                throw CairoException.critical(0)
                                        .put("ARRAY aux offset out of bounds [row=").put(r)
                                        .put(", off=").put(off)
                                        .put(", len=").put(len)
                                        .put(", prevOff=").put(prevOff)
                                        .put(", dataSize=").put(v.dataSize).put(']');
                            }
                            prevOff = off + len;
                        }
                    }
                }
            }
        }

        private long resolveBaseRow(BaseView view, long physRow, WindowSpec ws, int baseLayout, @Nullable IntList compactBaseRowIds) {
            if (baseLayout == REMAINING_BASE_LAYOUT_COMPACT_SURVIVORS) {
                if (compactBaseRowIds == null) {
                    return -1;
                }
                final int local = (int) (physRow - ws.baseRowOffset);
                return binarySearchIntList(compactBaseRowIds, local);
            }
            return (physRow - ws.baseRowOffset) - view.top;
        }

        private long resolveRunExtentPtr(RunFileSpec run, int colId) {
            return resolveRunExtentPtr(run, colId, null);
        }

        /**
         * Returns positive address if backed by an installed external slice, or negative
         * address if temporarily read from disk (caller must free {@code -ptr}).
         */
        private long resolveRunExtentPtr(RunFileSpec run, int colId, @Nullable ConcurrentHashMap<Long, ExternalSlice> overrideSlices) {
            final long key = extentKey(run.runSlot, colId);
            final ExternalSlice slice = overrideSlices != null ? overrideSlices.get(key) : installedExtents.get(key);
            if (slice != null) {
                return slice.addr;
            }
            if (isPreinstalledExtentsRequired) {
                throw CairoException.critical(0)
                        .put("sync disk read attempted on fiber without installed extent [runSlot=").put(run.runSlot)
                        .put(", colId=").put(colId).put(']');
            }
            final int idx = run.findCol(colId);
            if (idx < 0) {
                return 0;
            }
            final long len = run.colLengths[idx];
            final long addr = Unsafe.malloc(len, MemoryTag.NATIVE_DEFAULT);
            try {
                readFileExact(ff, run.filePath, run.colOffsets[idx], len, addr);
                return -addr;
            } catch (Throwable th) {
                Unsafe.free(addr, len, MemoryTag.NATIVE_DEFAULT);
                throw th;
            }
        }

        private void setOutputView(int slot, long dataPtr, long dataSize, long auxPtr, long auxSize) {
            final long base = (long) slot * OUTPUT_VIEW_LONGS;
            outputViews.set(base, dataPtr);
            outputViews.set(base + 1, dataSize);
            outputViews.set(base + 2, auxPtr);
            outputViews.set(base + 3, auxSize);
        }

        private void writeBaseFixed(
                long dstAddr,
                int colType,
                @Nullable BaseView view,
                long physRow,
                WindowSpec ws,
                int baseLayout,
                @Nullable IntList compactBaseRowIds
        ) {
            if (view == null || view.dataAddr == 0) {
                writeNullFixed(dstAddr, colType);
                return;
            }
            final long srcRow = resolveBaseRow(view, physRow, ws, baseLayout, compactBaseRowIds);
            final int elemBytes = ColumnType.sizeOf(colType);
            if (srcRow < 0 || (srcRow + 1) * elemBytes > view.dataSize) {
                writeNullFixed(dstAddr, colType);
                return;
            }
            Vect.memcpy(dstAddr, view.dataAddr + srcRow * elemBytes, elemBytes);
        }

        private void writeNullFixed(long dstAddr, int colType) {
            switch (ColumnType.tagOf(colType)) {
                case ColumnType.INT, ColumnType.SYMBOL -> Unsafe.putInt(dstAddr, Numbers.INT_NULL);
                case ColumnType.LONG, ColumnType.TIMESTAMP, ColumnType.DATE ->
                        Unsafe.putLong(dstAddr, Numbers.LONG_NULL);
                case ColumnType.DOUBLE -> Unsafe.putDouble(dstAddr, Double.NaN);
                case ColumnType.FLOAT -> Unsafe.putFloat(dstAddr, Float.NaN);
                case ColumnType.UUID, ColumnType.LONG128 -> {
                    Unsafe.putLong(dstAddr, Numbers.LONG_NULL);
                    Unsafe.putLong(dstAddr + Long.BYTES, Numbers.LONG_NULL);
                }
                case ColumnType.LONG256 -> {
                    Unsafe.putLong(dstAddr, Numbers.LONG_NULL);
                    Unsafe.putLong(dstAddr + Long.BYTES, Numbers.LONG_NULL);
                    Unsafe.putLong(dstAddr + 2L * Long.BYTES, Numbers.LONG_NULL);
                    Unsafe.putLong(dstAddr + 3L * Long.BYTES, Numbers.LONG_NULL);
                }
                default -> Vect.memset(dstAddr, ColumnType.sizeOf(colType), 0);
            }
        }

        private void writeRunFixed(
                long dstAddr,
                int colType,
                int colId,
                long runRef,
                @Nullable ConcurrentHashMap<Long, ExternalSlice> overrideSlices
        ) {
            final int runSlot = (int) ((runRef >>> SOURCE_REF_RUN_SLOT_SHIFT) & 0x7FFFL);
            final long runRow = runRef & SOURCE_REF_RUN_ROW_MASK;
            final RunFileSpec run = boundState.findRun(runSlot);
            if (run == null || run.findCol(colId) < 0) {
                writeNullFixed(dstAddr, colType);
                return;
            }
            final long buf = resolveRunExtentPtr(run, colId, overrideSlices);
            final long tempSize = buf < 0 ? run.colLengths[run.findCol(colId)] : 0;
            final long ptr = buf < 0 ? -buf : buf;
            try {
                final int elemBytes = ColumnType.sizeOf(colType);
                Vect.memcpy(dstAddr, ptr + runRow * elemBytes, elemBytes);
            } finally {
                if (tempSize > 0) {
                    Unsafe.free(ptr, tempSize, MemoryTag.NATIVE_DEFAULT);
                }
            }
        }

        private static long getLeLong(byte[] src, int off) {
            long v = 0;
            for (int b = 0; b < 8; b++) {
                v |= (src[off + b] & 0xFFL) << (b * 8);
            }
            return v;
        }
    }

    private final class HarnessStateFactory implements PartitionFrameStateFactory {
        private final CairoConfiguration configuration;
        private final TableToken tableToken;

        HarnessStateFactory(CairoConfiguration configuration, TableToken tableToken) {
            this.configuration = configuration;
            this.tableToken = tableToken;
        }

        @Override
        public void bind(long state) {
        }

        @Override
        public void close() {
        }

        @Override
        public void destroy(long state) {
            final StateRecord rec = statesByHandle.remove(state);
            if (rec == null) {
                return;
            }
            if (rec.parquetAddr != 0) {
                rec.ff.munmap(rec.parquetAddr, rec.parquetFileSize, MemoryTag.MMAP_DEFAULT);
            }
            if (rec.parquetMetaAddr != 0) {
                rec.ff.munmap(rec.parquetMetaAddr, rec.parquetMetaSize, MemoryTag.MMAP_DEFAULT);
            }
            if (rec.dedupKeysAddr != 0) {
                Unsafe.free(rec.dedupKeysAddr, rec.dedupKeysSize, MemoryTag.NATIVE_DEFAULT);
            }
            Unsafe.free(rec.handle, rec.allocSize, MemoryTag.NATIVE_DEFAULT);
            activeStates.decrementAndGet();
        }

        @Override
        public long getLogicalRowCount(long state) {
            return PartitionFrameState.getLogicalPartitionRowCount(state);
        }

        @Override
        public boolean isDirectIo(long state) {
            return isDirectIo;
        }

        @Override
        public boolean isExplicitIo(long state) {
            return isExplicitIo;
        }

        @Override
        public void mapParquet(long state) {
        }

        @Override
        public long open(TableReader reader, int partitionIndex, long readerSeqTxn) {
            final long partitionTs = reader.getPartitionTimestampByIndex(partitionIndex);
            final PartitionSpec spec = partitionsByTimestamp.get(partitionTs);
            if (spec == null) {
                throw CairoException.critical(0).put("no TestDeltaHarness PartitionSpec for partitionTs=").put(partitionTs);
            }
            final int windowCount = spec.windows.size();
            final long allocSize = PartitionFrameState.HEADER_BYTES + (long) windowCount * PartitionFrameState.SUMMARY_LONGS * Long.BYTES;
            final long state = Unsafe.calloc(allocSize, MemoryTag.NATIVE_DEFAULT);
            long dedupKeysAddr = 0;
            long dedupKeysSize = 0;
            long pqMetaAddr = 0;
            long pqMetaSize = 0;
            long pqAddr = 0;
            long pqFileSize = 0;
            final FilesFacade ff = configuration.getFilesFacade();
            try {
                final long summariesAddr = state + PartitionFrameState.HEADER_BYTES;
                long totalLogical = 0;
                for (int w = 0; w < windowCount; w++) {
                    final WindowSpec ws = spec.windows.getQuick(w);
                    final long logical = ws.logicalRowCount();
                    totalLogical += logical;
                    final long sOff = summariesAddr + (long) w * PartitionFrameState.SUMMARY_LONGS * Long.BYTES;
                    Unsafe.putLong(sOff + (long) PartitionFrameState.SUMMARY_BASE_ROWS * Long.BYTES, ws.baseRows);
                    Unsafe.putLong(sOff + (long) PartitionFrameState.SUMMARY_LOGICAL_ROWS * Long.BYTES, logical);
                    long flags = ws.runs.size() > 0 ? PartitionFrameState.WINDOW_HAS_DELTA : 0L;
                    if (ws.isInexact) {
                        flags |= PartitionFrameState.WINDOW_ROW_COUNT_INEXACT;
                    }
                    Unsafe.putLong(sOff + (long) PartitionFrameState.SUMMARY_FLAGS * Long.BYTES, flags);
                    Unsafe.putLong(sOff + (long) PartitionFrameState.SUMMARY_RESOLVED_ROWS * Long.BYTES, -1L);
                }
                if (spec.dedupKeyColIds.length > 0) {
                    dedupKeysSize = (long) spec.dedupKeyColIds.length * 2L * Long.BYTES;
                    dedupKeysAddr = Unsafe.calloc(dedupKeysSize, MemoryTag.NATIVE_DEFAULT);
                    for (int k = 0; k < spec.dedupKeyColIds.length; k++) {
                        Unsafe.putLong(dedupKeysAddr + (long) k * 16L, spec.dedupKeyColIds[k]);
                        Unsafe.putLong(dedupKeysAddr + (long) k * 16L + 8L, spec.dedupKeyTypes[k]);
                    }
                }
                if (spec.baseKind == PartitionFrameSource.PARQUET && spec.baseRowCount > 0) {
                    try (Path p = new Path().of(configuration.getDbRoot()).concat(tableToken)) {
                        TableUtils.setPathForNativePartition(p, spec.timestampType, spec.partitionBy, spec.partitionTimestamp, spec.baseNameTxn);
                        final int dirLen = p.size();
                        p.concat(spec.metadataSlot == 0 ? TableUtils.PARQUET_METADATA_FILE_NAME : TableUtils.PARQUET_METADATA_B_FILE_NAME);
                        final long pmFd = ff.openRO(p.$());
                        if (pmFd < 0) {
                            throw CairoException.critical(ff.errno()).put("cannot open _pm [path=").put(p).put(']');
                        }
                        try {
                            pqMetaSize = ff.length(pmFd);
                            pqMetaAddr = TableUtils.mapRO(ff, pmFd, pqMetaSize, 0, MemoryTag.MMAP_DEFAULT);
                        } finally {
                            ff.close(pmFd);
                        }
                        p.trimTo(dirLen).concat(TableUtils.PARQUET_PARTITION_NAME);
                        final long txPqSize = reader.getTxFile().getPartitionParquetFileSize(partitionIndex);
                        pqFileSize = txPqSize > 0 ? txPqSize : ff.length(p.$());
                        final boolean shouldMmapData = !(isExplicitIo && isSkipParquetMmapInExplicitIo);
                        final long actualLen = ff.length(p.$());
                        if (shouldMmapData && pqFileSize > 0 && actualLen >= pqFileSize) {
                            final long pqFd = ff.openRO(p.$());
                            if (pqFd >= 0) {
                                try {
                                    pqAddr = TableUtils.mapRO(ff, pqFd, pqFileSize, 0, MemoryTag.MMAP_DEFAULT);
                                } finally {
                                    ff.close(pqFd);
                                }
                            }
                        }
                    }
                }
                // Fill PartitionFrameState header cells (0..12).
                Unsafe.putLong(state, summariesAddr);                              // 0: SUMMARIES_ADDR
                Unsafe.putLong(state + Long.BYTES, windowCount);                   // 1: WINDOW_COUNT
                Unsafe.putLong(state + 2L * Long.BYTES, totalLogical);             // 2: LOGICAL_ROWS
                Unsafe.putLong(state + 3L * Long.BYTES, 1L);                       // 3: HAS_CUSTOM_FRAMES
                Unsafe.putLong(state + 4L * Long.BYTES, spec.subframeSize);        // 4: SUBFRAME_SIZE
                Unsafe.putLong(state + 5L * Long.BYTES, spec.baseRowCount);        // 5: BASE_ROWS
                Unsafe.putLong(state + 6L * Long.BYTES, spec.baseNameTxn);         // 6: BASE_ID
                Unsafe.putLong(state + 7L * Long.BYTES, pqMetaAddr);               // 7: PARQUET_METADATA_ADDR
                Unsafe.putLong(state + 8L * Long.BYTES, pqMetaSize);               // 8: PARQUET_METADATA_SIZE
                Unsafe.putLong(state + 9L * Long.BYTES, pqAddr);                   // 9: PARQUET_ADDR
                Unsafe.putLong(state + 10L * Long.BYTES, pqFileSize);              // 10: PARQUET_FILE_SIZE
                Unsafe.putLong(state + 11L * Long.BYTES, dedupKeysAddr);           // 11: DEDUP_KEYS_ADDR
                Unsafe.putLong(state + 12L * Long.BYTES, spec.dedupKeyColIds.length); // 12: DEDUP_KEY_COUNT

                final StateRecord rec = new StateRecord(
                        state, allocSize, dedupKeysAddr, dedupKeysSize,
                        pqMetaAddr, pqMetaSize, pqAddr, pqFileSize, ff, spec
                );
                statesByHandle.put(state, rec);
                activeStates.incrementAndGet();
                return state;
            } catch (Throwable th) {
                if (pqAddr != 0) {
                    ff.munmap(pqAddr, pqFileSize, MemoryTag.MMAP_DEFAULT);
                }
                if (pqMetaAddr != 0) {
                    ff.munmap(pqMetaAddr, pqMetaSize, MemoryTag.MMAP_DEFAULT);
                }
                if (dedupKeysAddr != 0) {
                    Unsafe.free(dedupKeysAddr, dedupKeysSize, MemoryTag.NATIVE_DEFAULT);
                }
                Unsafe.free(state, allocSize, MemoryTag.NATIVE_DEFAULT);
                throw th;
            }
        }

        @Override
        public void readSource(long state, PartitionFrameSource target) {
            final StateRecord rec = statesByHandle.get(state);
            if (rec == null) {
                throw CairoException.critical(0).put("unknown test delta state");
            }
            target.of(rec.spec.baseKind, rec.spec.baseNameTxn, rec.spec.columnVersion, rec.parquetMetaSize, rec.spec.metadataSlot);
        }

        @Override
        public void readStats(long state, PartitionDeltaStats target) {
            target.of(getLogicalRowCount(state), Long.MAX_VALUE, Long.MIN_VALUE);
        }

        @Override
        public boolean supportsExplicitIo() {
            return isExplicitIoSupported;
        }
    }
}
