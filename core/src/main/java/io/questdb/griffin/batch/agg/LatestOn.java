/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.EmittedBatches;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.KeptDriver;
import io.questdb.griffin.batch.KeptRecords;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.RetainedRows;
import io.questdb.griffin.batch.scan.KeySubquery;
import io.questdb.griffin.batch.scan.RowFetch;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeLatestOn;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;

import static io.questdb.griffin.batch.expr.NativeExpressionLowering.valueType;

/**
 * A LATEST ON, see {@link NativeLatestOn}. Over a table that its drivers read newest first, the first row of a key is its
 * latest one, and the read ends once every key that the table can hold has a row. Where the scan keeps its rows, see
 * {@link DriverSegment#retainSelectedRows}, it reads the keys, and the other columns of the latest rows alone, as they
 * come out.
 */
final class LatestOn implements ExecutionMemory.Kept, RoundsKernel {
    // The most places of the array by which symbols of several keys find their rows. Without it they go through a hash.
    private static final int MAX_PLACES = 1 << 20;
    private static final int MAX_DIRECT_SYMBOLS = 4096;
    // the columns whose values the kernel keeps
    private final IntList copiedColumns = new IntList();
    private final int[] colWidths;
    private final Object directLock = new Object();
    private final KeptBlock directSlab;
    private final long[] directAddrs;
    private final long[] directPresent = new long[BatchRuntime.BATCH_ROW_COUNT >>> 6];
    private final long[] directSrcAddrs;
    private final long[] directSrcIndices;
    private final int[] directSrcStarts;
    private final int[] directSrcSteps;
    private final boolean[] directSrcAbsent;
    private final RecordMetadata input;
    private final boolean isAllFixed;
    private final boolean isKeyOrder;
    private final IntList keyColumns;
    private final KeptBlock keysDesc;
    // the symbols that the index read of the segment asks for, in whose order the latest rows come out, see
    // IndexScan#trackListedKeys, or null
    private final @Nullable IntList listedOrder;
    private final @Nullable ExecutionMemory memory;
    private final RecordMetadata output;
    private final ObjList<Reader> readers = new ObjList<>();
    // the values of the RECORD columns of the input, or null when none is
    private final @Nullable KeptRecords records;
    // the columns that the kernel reads
    private final IntHashSet readColumns = new IntHashSet();
    // the bytes of the values of a row, or -1 where these vary
    private final long rowBytes;
    private final @Nullable RetainedRows scanRows;
    // the columns and, below, the order that the spec has
    private final IntList specColumns = new IntList();
    private final @Nullable LatestByKeys tableKeys;
    // the column that tells the latest row of a key, or -1 where the order of the input does
    private final int timestampIndex;
    private long address;
    // the number of keys of the table is known, and an array finds their rows
    private boolean canEndInput;
    private @Nullable SqlExecutionContext context;
    private @Nullable Driver firstDriver;
    // the bits of the scan row ids that change places for these to count up from the oldest row: they count the frames as
    // the scan reads them, and the rows of a frame as the table has them
    private long flippedIdBits;
    // the drivers share an array that finds the rows of the keys, so none keeps the rows of another
    private boolean hasSharedKeys;
    // the ids of the rows tell their order: the scan has them for the columns that it reads later, or several drivers read
    // the keys of a frame
    private boolean isIdOrder;
    // whether the open execution actually opened the native kernel (false when 0 table keys)
    private boolean isActive;
    // whether the execution collects fixed-width listed-order results directly in directSlab without Rust (synchronized across drivers via directLock)
    private boolean isDirectListed;
    private boolean isDirectCompacted;
    private int directSlots;
    private int directExpected;
    private int directCount;
    private long directMaxWinToken;
    private int directSymLimit;
    private @Nullable int[] directSymRank;
    private @Nullable long[] directWinToken;
    // whether execution memory holds the native kernel across executions
    private boolean isKept;
    // the scan reads some columns of the latest rows as they come out, in the last execution that opened
    private boolean isLocating;
    private long rowBound;
    // what the drivers and the merge follow, which the executions share until one of them needs another one
    private long spec;
    private long specFlip;
    private boolean isSpecIdOrder;
    private int specOrder;
    private @Nullable MemoryTracker tracker;

    /**
     * Over the rows of {@code segment}. {@code tableKeys}: the keys of the table that it reads newest first, which this
     * takes, or null for another input. The latest rows of that are those with the greatest value in {@code timestampIndex},
     * or, where that is -1, the last ones, as it comes oldest first. {@code isKeyOrder}: the output has the order in which
     * the keys first came, rather than that of the rows. {@code listedOrder}: the symbols that give the output their order
     * in each execution that finds any there, or null. {@code memory}: see {@link ExecutionScope#getMemory}.
     */
    LatestOn(RecordMetadata input, RecordMetadata output, IntList keyColumns, int timestampIndex, boolean isKeyOrder,
             @Nullable IntList listedOrder, @Nullable LatestByKeys tableKeys, @Nullable DriverSegment segment, @Nullable ExecutionMemory memory) {
        this.input = input;
        this.output = output;
        this.keyColumns = keyColumns;
        this.timestampIndex = timestampIndex;
        this.isKeyOrder = isKeyOrder;
        this.listedOrder = listedOrder;
        this.tableKeys = tableKeys;
        this.memory = memory;
        this.keysDesc = new KeptBlock(memory);
        this.directSlab = new KeptBlock(memory);
        final int colCount = input.getColumnCount();
        this.colWidths = new int[colCount];
        this.directAddrs = new long[colCount];
        this.directSrcAddrs = new long[colCount];
        this.directSrcIndices = new long[colCount];
        this.directSrcStarts = new int[colCount];
        this.directSrcSteps = new int[colCount];
        this.directSrcAbsent = new boolean[colCount];
        boolean allFixed = true;
        for (int i = 0; i < colCount; i++) {
            final int type = input.getColumnType(i);
            final int width = ColumnType.tagOf(type) != ColumnType.RECORD && ColumnView.layoutOf(type, false) == ColumnView.LAYOUT_FIXED
                    ? ColumnType.sizeOf(type) : 0;
            if (width <= 0) {
                allFixed = false;
                colWidths[i] = 0;
            } else {
                colWidths[i] = width;
            }
        }
        this.isAllFixed = allFixed;
        this.records = KeptRecords.of(input);
        if (segment != null) {
            IntHashSet earlyColumns = null;
            if (!segment.retainsNativePages()) {
                earlyColumns = new IntHashSet();
                addChoosingColumns(earlyColumns);
            }
            this.scanRows = segment.retainSelectedRows(earlyColumns);
        } else {
            this.scanRows = null;
        }
        this.rowBytes = BatchCopier.forExecution(input).fixedRowBytes();
    }

    @Override
    public boolean canEndInput() {
        return canEndInput;
    }

    @Override
    public long enoughRows() {
        return canEndInput && rowBound > 0 ? rowBound : Long.MAX_VALUE;
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeBestEffort(Misc.freeBestEffort(release(null), keysDesc), directSlab);
        destroy();
        destroySpec();
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, tableKeys));
    }

    @Override
    public void destroy() {
        if (address != 0) {
            NativeLatestOn.destroy(address, 0);
            address = 0;
            if (isKept) {
                isKept = false;
                memory.remove(this);
            }
        }
        isActive = false;
    }

    @Override
    public int getMemoryTag() {
        return MemoryTag.NATIVE_LATEST_BY_LONG_LIST;
    }

    @Override
    public void renew() {
        if (address != 0) {
            NativeLatestOn.renew(address, memory.getExcessBytes());
        }
    }

    @Override
    public int countParts() {
        if (!isActive) {
            return 0;
        }
        if (isDirectListed) {
            return directCount > 0 ? 1 : 0;
        }
        if (isReadingBack()) {
            // the rows come out in an order that the frames of the scan need not follow
            final long available = tracker != null ? tracker.getAvailableBytes() : Long.MAX_VALUE;
            scanRows.revisit(available == Long.MAX_VALUE ? available : Math.max(available, 0) / 2);
        }
        return (int) NativeLatestOn.countParts(address);
    }

    @Override
    public RecordMetadata getMetadata() {
        return output;
    }

    /**
     * False when the table holds none of the keys that the query asks for.
     */
    @Override
    public boolean needsInput() {
        return isActive;
    }

    @Override
    public RoundsKernel.Driver newDriver() {
        final Driver driver = new Driver(firstDriver == null ? memory : null);
        if (firstDriver == null) {
            firstDriver = driver;
        }
        return driver;
    }

    @Override
    public RoundsKernel.Reader newReader() {
        final Reader reader = new Reader(readers.size() == 0 ? memory : null);
        readers.add(reader);
        return reader;
    }

    @Override
    public int nextRound() {
        if (isDirectListed) {
            return 0;
        }
        return (int) NativeLatestOn.nextRound(address);
    }

    @Override
    public void open(SymbolTableSource symbols, long inputSize, @Nullable DriverSegment rows, SqlExecutionContext executionContext) throws SqlException {
        isActive = false;
        isLocating = false;
        isDirectListed = false;
        isDirectCompacted = false;
        directCount = 0;
        directSlots = 0;
        final long indexKeyCount = rows != null ? rows.latestKeyCount() : -1;
        rowBound = indexKeyCount >= 0 ? indexKeyCount : rows != null ? rows.rowBound() : inputSize;
        final PlanAnalysis metrics = PlanAnalysis.metricsOf(executionContext);
        if (tableKeys != null) {
            // first: an open that waits opens again, see #waitsAtOpen
            tableKeys.open(symbols, executionContext);
            final long keyCount = tableKeys.getCount();
            if (keyCount < Long.MAX_VALUE && (rowBound < 0 || keyCount < rowBound)) {
                rowBound = keyCount;
            }
            if (keyCount == 0) {
                if (metrics != null) {
                    metrics.addMetric(PlanAnalysis.Metric.COPIED_LATEST_ROWS, 1);
                }
                return;
            }
        }
        context = executionContext;
        tracker = executionContext.getMemoryTracker();
        if (records != null) {
            records.open(tracker);
        }
        copiedColumns.clear();
        for (int i = 0, n = input.getColumnCount(); i < n; i++) {
            if (scanRows == null || !scanRows.isLocated(i)) {
                copiedColumns.add(i);
            }
        }
        isLocating = copiedColumns.size() < input.getColumnCount();
        if (metrics != null) {
            metrics.addMetric(
                    isLocating && copiedColumns.size() == 0
                            ? PlanAnalysis.Metric.FRAME_LATEST_ROWS
                            : PlanAnalysis.Metric.COPIED_LATEST_ROWS,
                    1
            );
        }
        if (isLocating) {
            scanRows.open(executionContext);
        }
        final boolean hasFrameIds = rows != null && rows.hasFrameRowIds();
        final boolean hasTableIds = rows != null && rows.hasTableRowIds();
        final long fallingBits = rows != null ? rows.fallingRowIdBits() : 0L;
        flippedIdBits = rows == null ? 0L
                : hasTableIds ? (tableKeys != null ? 0L : fallingBits)
                : (tableKeys != null ? ~fallingBits : fallingBits);
        isIdOrder = isLocating || rows != null && rows.isUsingIndex() && hasFrameIds;
        readColumns.clear();
        readColumns.addAll(copiedColumns);
        addChoosingColumns(readColumns);
        final int order = isKeyOrder ? NativeLatestOn.ORDER_KEYS
                : isListedOrder() ? NativeLatestOn.ORDER_LISTED : NativeLatestOn.ORDER_ROWS;
        hasSharedKeys = hasSymbolArray(symbols);
        canEndInput = hasSharedKeys && tableKeys.getCount() < Long.MAX_VALUE;
        final int driverCount = rows != null ? Math.max(1, rows.getActiveDriverCount()) : 1;
        final int slotCount = isListedOrder() ? listedOrder.size() : (indexKeyCount == 1 ? 1 : 0);
        if (driverCount == 1 && isAllFixed && !isKeyOrder && !isLocating && hasSharedKeys && keyColumns.size() == 1
                && (!isListedOrder() || !tableKeys.isExcluded())
                && slotCount > 0 && slotCount <= BatchRuntime.BATCH_ROW_COUNT
                && rows != null && rows.canPassthroughListedLatest()) {
            final StaticSymbolTable keySymbols = (StaticSymbolTable) symbols.getSymbolTable(keyColumns.getQuick(0));
            final int symLimit = keySymbols.getSymbolCount() + 1;
            if (symLimit <= MAX_DIRECT_SYMBOLS) {
                openDirectListed(slotCount, symLimit, keySymbols.containsNullValue());
                return;
            }
        }
        if (spec == 0 || specOrder != order || isSpecIdOrder != isIdOrder || specFlip != flippedIdBits || !specColumns.equals(copiedColumns)) {
            destroySpec();
            createSpec(order);
        }
        createKernel(symbols, driverCount);
    }

    private void openDirectListed(int slotCount, int symLimit, boolean containsNull) {
        directSlots = slotCount;
        directCount = 0;
        directMaxWinToken = Long.MAX_VALUE;
        isDirectCompacted = false;
        directSymLimit = symLimit;
        Arrays.fill(directPresent, 0, (slotCount + 63) >>> 6, 0L);
        if (directWinToken == null || directWinToken.length < slotCount) {
            directWinToken = new long[Math.max(16, slotCount)];
        }
        Arrays.fill(directWinToken, 0, slotCount, Long.MAX_VALUE);
        int expected = slotCount;
        if (isListedOrder()) {
            if (directSymRank == null || directSymRank.length < symLimit) {
                directSymRank = new int[Math.max(16, symLimit)];
            }
            Arrays.fill(directSymRank, 0, symLimit, -1);
            expected = 0;
            for (int i = 0; i < slotCount; i++) {
                final int sym = listedOrder.getQuick(i);
                if (sym < 0 && !containsNull) {
                    continue;
                }
                final int idx = sym < 0 ? 0 : sym + 1;
                if (idx >= 0 && idx < symLimit && directSymRank[idx] < 0) {
                    directSymRank[idx] = i;
                    expected++;
                }
            }
        }
        directExpected = (int) Math.min(expected, tableKeys.getCount());
        long total = 0;
        final int colCount = colWidths.length;
        for (int i = 0; i < colCount; i++) {
            directAddrs[i] = total;
            total += ((long) slotCount * colWidths[i] + 7L) & ~7L;
        }
        final long base = directSlab.get(total, tracker);
        for (int i = 0; i < colCount; i++) {
            directAddrs[i] += base;
        }
        isDirectListed = true;
        isActive = true;
    }

    private int pushDirectListed(BatchView batch, long firstToken) {
        final int rows = batch.getRowCount();
        if (rows == 0) {
            return Integer.MAX_VALUE;
        }
        synchronized (directLock) {
            if (directExpected > 0 && directCount >= directExpected && firstToken >= directMaxWinToken) {
                return (int) (directMaxWinToken >>> 32) + 1;
            }
            final int slots = directSlots;
            final int colCount = colWidths.length;
            boolean allIdentity = true;
            for (int c = 0; c < colCount; c++) {
                final ColumnView col = batch.getColumn(c);
                final boolean absent = col.getLayout() == ColumnView.LAYOUT_ABSENT;
                directSrcAbsent[c] = absent;
                if (absent) {
                    directSrcAddrs[c] = 0;
                    directSrcIndices[c] = 0;
                    directSrcStarts[c] = 0;
                    directSrcSteps[c] = 1;
                    allIdentity = false;
                } else {
                    directSrcAddrs[c] = col.getDataAddress();
                    final long idxAddr = col.getIndexAddress();
                    directSrcIndices[c] = idxAddr;
                    final int start = col.getIdentityStart();
                    final int step = col.getIdentityStep();
                    directSrcStarts[c] = start;
                    directSrcSteps[c] = step;
                    if (idxAddr != 0 || start != 0 || step != 1) {
                        allIdentity = false;
                    }
                }
            }
            final int keyCol = keyColumns.getQuick(0);
            final boolean listed = isListedOrder();
            final int[] symRank = directSymRank;
            final int symLimit = directSymLimit;
            final long[] present = directPresent;
            final long[] winToken = directWinToken;
            final long[] dstAddrs = directAddrs;
            final int[] widths = colWidths;
            final long[] srcAddrs = directSrcAddrs;
            boolean updated = false;
            if (allIdentity) {
                final long keyBase = srcAddrs[keyCol];
                for (int r = 0; r < rows; r++) {
                    final int slot;
                    if (listed) {
                        final int sym = Unsafe.getInt(keyBase + ((long) r << 2));
                        final int idx = sym < 0 ? 0 : sym + 1;
                        slot = idx >= 0 && idx < symLimit ? symRank[idx] : -1;
                        if (slot < 0) {
                            continue;
                        }
                    } else {
                        slot = 0;
                    }
                    final long rowToken = firstToken + r;
                    final long prevToken = winToken[slot];
                    if (rowToken >= prevToken) {
                        continue;
                    }
                    winToken[slot] = rowToken;
                    if (prevToken == Long.MAX_VALUE) {
                        present[slot >>> 6] |= 1L << slot;
                        directCount++;
                    }
                    updated = true;
                    for (int c = 0; c < colCount; c++) {
                        final int width = widths[c];
                        final long dst = dstAddrs[c] + (long) slot * width;
                        final long src = srcAddrs[c] + (long) r * width;
                        copyFixedCell(src, dst, width);
                    }
                }
            } else {
                final long[] srcIndices = directSrcIndices;
                final int[] srcStarts = directSrcStarts;
                final int[] srcSteps = directSrcSteps;
                final boolean[] srcAbsent = directSrcAbsent;
                for (int r = 0; r < rows; r++) {
                    final int slot;
                    if (listed) {
                        final int sym;
                        if (srcAbsent[keyCol]) {
                            sym = SymbolTable.VALUE_IS_NULL;
                        } else {
                            final long keyRow = srcIndices[keyCol] != 0
                                    ? Unsafe.getInt(srcIndices[keyCol] + ((long) r << 2))
                                    : srcStarts[keyCol] + (long) r * srcSteps[keyCol];
                            sym = Unsafe.getInt(srcAddrs[keyCol] + (keyRow << 2));
                        }
                        final int idx = sym < 0 ? 0 : sym + 1;
                        slot = idx >= 0 && idx < symLimit ? symRank[idx] : -1;
                        if (slot < 0) {
                            continue;
                        }
                    } else {
                        slot = 0;
                    }
                    final long rowToken = firstToken + r;
                    final long prevToken = winToken[slot];
                    if (rowToken >= prevToken) {
                        continue;
                    }
                    winToken[slot] = rowToken;
                    if (prevToken == Long.MAX_VALUE) {
                        present[slot >>> 6] |= 1L << slot;
                        directCount++;
                    }
                    updated = true;
                    for (int c = 0; c < colCount; c++) {
                        final int width = widths[c];
                        final long dst = dstAddrs[c] + (long) slot * width;
                        if (srcAbsent[c]) {
                            TableUtils.setNull(input.getColumnType(c), dst, 1);
                        } else {
                            final long srcRow = srcIndices[c] != 0
                                    ? Unsafe.getInt(srcIndices[c] + ((long) r << 2))
                                    : srcStarts[c] + (long) r * srcSteps[c];
                            copyFixedCell(srcAddrs[c] + srcRow * width, dst, width);
                        }
                    }
                }
            }
            if (directExpected > 0 && directCount >= directExpected) {
                if (updated) {
                    long maxTok = 0;
                    for (int i = 0; i < slots; i++) {
                        final long tok = winToken[i];
                        if (tok != Long.MAX_VALUE && tok > maxTok) {
                            maxTok = tok;
                        }
                    }
                    directMaxWinToken = maxTok;
                }
                return (int) (directMaxWinToken >>> 32) + 1;
            }
            return Integer.MAX_VALUE;
        }
    }

    private static void copyFixedCell(long src, long dst, int width) {
        switch (width) {
            case 8 -> Unsafe.putLong(dst, Unsafe.getLong(src));
            case 4 -> Unsafe.putInt(dst, Unsafe.getInt(src));
            case 2 -> Unsafe.putShort(dst, Unsafe.getShort(src));
            case 1 -> Unsafe.putByte(dst, Unsafe.getByte(src));
            case 16 -> {
                Unsafe.putLong(dst, Unsafe.getLong(src));
                Unsafe.putLong(dst + 8, Unsafe.getLong(src + 8));
            }
            case 32 -> {
                Unsafe.putLong(dst, Unsafe.getLong(src));
                Unsafe.putLong(dst + 8, Unsafe.getLong(src + 8));
                Unsafe.putLong(dst + 16, Unsafe.getLong(src + 16));
                Unsafe.putLong(dst + 24, Unsafe.getLong(src + 24));
            }
            default -> Unsafe.copyMemory(src, dst, width);
        }
    }

    private void compactDirectListed() {
        final int colCount = colWidths.length;
        final int words = (directSlots + 63) >>> 6;
        int out = 0;
        for (int w = 0; w < words; w++) {
            for (long bits = directPresent[w]; bits != 0; bits &= bits - 1) {
                final int slot = (w << 6) + Long.numberOfTrailingZeros(bits);
                if (slot != out) {
                    for (int c = 0; c < colCount; c++) {
                        final int width = colWidths[c];
                        copyFixedCell(directAddrs[c] + (long) slot * width, directAddrs[c] + (long) out * width, width);
                    }
                }
                out++;
            }
        }
        assert out == directCount;
        isDirectCompacted = true;
    }

    @Override
    public boolean readsLongBatches() {
        // the kernel cuts a batch into parts, each for less than a call of its own costs
        return true;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        try {
            if (address != 0) {
                if (memory == null) {
                    NativeLatestOn.destroy(address, 0);
                    address = 0;
                } else if (isActive && !isDirectListed) {
                    // the first driver gets its state back before ExecutionMemory#end renews both
                    final long driverAddr = firstDriver != null ? firstDriver.state.getAddress() : 0;
                    NativeLatestOn.recycle(address, driverAddr);
                    if (memory.getBytes(MemoryTag.NATIVE_LATEST_BY_LONG_LIST) > ExecutionMemory.MAX_IDLE_BYTES) {
                        trimExcess(driverAddr);
                    }
                }
            }
            keysDesc.release();
            directSlab.release();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        } finally {
            isActive = false;
            isDirectListed = false;
            isDirectCompacted = false;
            directCount = 0;
            directSlots = 0;
            directExpected = 0;
            context = null;
            tracker = null;
        }
        if (tableKeys != null) {
            failure = tableKeys.release(failure);
        }
        if (records != null) {
            failure = records.release(failure);
        }
        return isLocating ? scanRows.release(failure) : failure;
    }

    private void trimExcess(long driverAddr) {
        long excess = memory.getBytes(MemoryTag.NATIVE_LATEST_BY_LONG_LIST) - ExecutionMemory.MAX_IDLE_BYTES;
        if (excess > 0 && driverAddr != 0 && !firstDriver.state.isBusy()) {
            NativeLatestOn.renewDriver(driverAddr, excess);
            excess = memory.getBytes(MemoryTag.NATIVE_LATEST_BY_LONG_LIST) - ExecutionMemory.MAX_IDLE_BYTES;
        }
        if (excess > 0) {
            NativeLatestOn.renew(address, excess);
            excess = memory.getBytes(MemoryTag.NATIVE_LATEST_BY_LONG_LIST) - ExecutionMemory.MAX_IDLE_BYTES;
        }
        if (excess > 0 && readers.size() > 0) {
            final KeptDriver firstReader = readers.getQuick(0).state;
            final long readerAddr = firstReader.getAddress();
            if (readerAddr != 0 && !firstReader.isBusy()) {
                NativeLatestOn.renewReader(readerAddr, excess);
            }
        }
    }

    @Override
    public long rowBound() {
        return rowBound;
    }

    /**
     * Whether the keys come from a sub-query whose open can wait, see {@link KeySubquery#waitsAtOpen}.
     */
    @Override
    public boolean waitsAtOpen() {
        return tableKeys != null && tableKeys.waitsAtOpen();
    }

    /**
     * Adds the columns that tell the latest rows.
     */
    private void addChoosingColumns(IntHashSet columns) {
        columns.addAll(keyColumns);
        if (timestampIndex >= 0) {
            columns.add(timestampIndex);
        }
    }

    private void createKernel(SymbolTableSource symbolSource, int driverCount) {
        final int keyCount = keyColumns.size();
        hasSharedKeys = hasSymbolArray(symbolSource);
        canEndInput = hasSharedKeys && tableKeys.getCount() < Long.MAX_VALUE;
        final long keys;
        if (!hasSharedKeys) {
            keys = 0;
        } else {
            final IntHashSet listedKeys = tableKeys.getListedKeys();
            final int listedCount = isListedOrder() ? listedOrder.size() : listedKeys != null ? listedKeys.size() : 0;
            final long size = NativeLatestOn.KEYS_SIZE + (long) (keyCount + listedCount) * Integer.BYTES;
            keys = keysDesc.get(size, tracker);
            final long symbols = keys + NativeLatestOn.KEYS_SIZE;
            for (int i = 0; i < keyCount; i++) {
                Unsafe.putInt(symbols + (long) i * Integer.BYTES, symbolCount(symbolSource, i));
            }
            final long listed = symbols + (long) keyCount * Integer.BYTES;
            for (int i = 0; i < listedCount; i++) {
                Unsafe.putInt(listed + (long) i * Integer.BYTES, isListedOrder() ? listedOrder.getQuick(i) : listedKeys.get(i));
            }
            Unsafe.putLong(keys + NativeLatestOn.KEYS_SYMBOLS_OFFSET, symbols);
            Unsafe.putLong(keys + NativeLatestOn.KEYS_COLUMN_COUNT_OFFSET, keyCount);
            Unsafe.putLong(keys + NativeLatestOn.KEYS_COUNT_OFFSET, tableKeys.getCount());
            Unsafe.putLong(keys + NativeLatestOn.KEYS_LISTED_OFFSET, isListedOrder() || listedKeys != null ? listed : 0);
            Unsafe.putLong(keys + NativeLatestOn.KEYS_LISTED_COUNT_OFFSET, listedCount);
            Unsafe.putLong(keys + NativeLatestOn.KEYS_IS_EXCLUDED_OFFSET, tableKeys.isExcluded() ? 1 : 0);
        }
        if (address == 0) {
            address = NativeLatestOn.create(spec, getAllocator(), keys, driverCount);
            if (memory != null) {
                memory.add(this);
                isKept = true;
            }
        } else {
            try {
                NativeLatestOn.reopen(address, spec, keys, driverCount);
            } catch (Throwable th) {
                destroy();
                throw th;
            }
        }
        isActive = true;
    }

    private void createSpec(int order) {
        final int keyCount = keyColumns.size();
        final int copiedCount = copiedColumns.size();
        final long size = NativeLatestOn.SPEC_SIZE + NativeColumns.columnsSize(keyCount + copiedCount);
        final long desc = Unsafe.calloc(size, MemoryTag.NATIVE_DEFAULT);
        try {
            final long keys = desc + NativeLatestOn.SPEC_SIZE;
            final long copied = keys + NativeColumns.columnsSize(keyCount);
            NativeColumns.putValueColumns(keys, input, keyColumns);
            NativeColumns.putValueColumns(copied, input, copiedColumns);
            Unsafe.putLong(desc + NativeLatestOn.SPEC_KEYS_OFFSET, keys);
            Unsafe.putLong(desc + NativeLatestOn.SPEC_KEY_COUNT_OFFSET, keyCount);
            Unsafe.putLong(desc + NativeLatestOn.SPEC_KEPT_OFFSET, copied);
            Unsafe.putLong(desc + NativeLatestOn.SPEC_KEPT_COUNT_OFFSET, copiedCount);
            if (timestampIndex >= 0) {
                NativeColumns.putValueColumn(desc + NativeLatestOn.SPEC_TIME_OFFSET, input, timestampIndex);
            }
            Unsafe.putInt(desc + NativeLatestOn.SPEC_NEWNESS_OFFSET, tableKeys != null ? NativeLatestOn.NEWNESS_FIRST
                    : timestampIndex >= 0 ? NativeLatestOn.NEWNESS_TIME : NativeLatestOn.NEWNESS_LAST);
            Unsafe.putInt(desc + NativeLatestOn.SPEC_ORDER_OFFSET, order);
            Unsafe.putInt(desc + NativeLatestOn.SPEC_IS_ID_ORDER_OFFSET, isIdOrder ? 1 : 0);
            Unsafe.putLong(desc + NativeLatestOn.SPEC_FLIP_OFFSET, flippedIdBits);
            Unsafe.putInt(desc + NativeLatestOn.SPEC_HAS_IDS_OFFSET, isLocating ? 1 : 0);
            spec = NativeLatestOn.createSpec(desc, Unsafe.getNativeAllocator(MemoryTag.NATIVE_QUERY_PROGRAM));
        } finally {
            Unsafe.free(desc, size, MemoryTag.NATIVE_DEFAULT);
        }
        specColumns.clear();
        specColumns.addAll(copiedColumns);
        specOrder = order;
        isSpecIdOrder = isIdOrder;
        specFlip = flippedIdBits;
    }

    private void destroySpec() {
        if (spec != 0) {
            NativeLatestOn.destroySpec(spec);
            spec = 0;
        }
    }

    /**
     * What the kernel takes its memory from.
     */
    private long getAllocator() {
        return ExecutionMemory.allocator(memory, MemoryTag.NATIVE_LATEST_BY_LONG_LIST, tracker);
    }

    /**
     * Whether an array finds the rows of the keys, by the keys of their symbols: they are symbols of the table that the
     * drivers read newest first, few enough where several columns make a key.
     */
    private boolean hasSymbolArray(SymbolTableSource symbolSource) {
        if (tableKeys == null || isKeyOrder) {
            return false;
        }
        final int keyCount = keyColumns.size();
        long places = 1;
        for (int i = 0; i < keyCount; i++) {
            final int column = keyColumns.getQuick(i);
            if (!ColumnType.isSymbol(input.getColumnType(column))) {
                return false;
            }
            if (keyCount > 1) {
                places *= symbolCount(symbolSource, i) + 1L;
                if (places > MAX_PLACES) {
                    return false;
                }
            }
        }
        return true;
    }

    private boolean isListedOrder() {
        return listedOrder != null && listedOrder.size() > 0;
    }

    /**
     * Whether the scan reads or decodes the columns of a row that comes out, rather than have them in mapped pages.
     */
    private boolean isReadingBack() {
        return isLocating && !scanRows.isRepublishCheap();
    }

    /**
     * The number of symbols of the key column {@code key} of a table.
     */
    private int symbolCount(SymbolTableSource symbolSource, int key) {
        return ((StaticSymbolTable) symbolSource.getSymbolTable(keyColumns.getQuick(key))).getSymbolCount();
    }

    private final class Driver implements RoundsKernel.Driver {
        // the description of a batch, and of its columns and the ids of its rows
        private final KeptBlock batchDesc;
        private final KeptDriver state;
        // the address of the description, or 0 before the first batch of an execution
        private long desc;
        // the driver of the kernel, or 0 before it has something to do in an execution
        private long driver;

        private Driver(@Nullable ExecutionMemory memory) {
            this.batchDesc = new KeptBlock(memory);
            this.state = new KeptDriver(memory, MemoryTag.NATIVE_LATEST_BY_LONG_LIST) {
                @Override
                public long create(long allocator) {
                    return NativeLatestOn.createDriver(allocator);
                }

                @Override
                public void destroy(long address) {
                    NativeLatestOn.destroyDriver(address);
                }

                @Override
                public void renew(long address, long excess) {
                    NativeLatestOn.renewDriver(address, excess);
                }
            };
        }

        @Override
        public void close() {
            desc = 0;
            driver = 0;
            batchDesc.release();
            state.release();
        }

        @Override
        public void finish() {
            if (driver != 0) {
                state.setBusy(true);
                NativeLatestOn.finish(driver);
                state.setBusy(false);
            }
        }

        @Override
        public void merge(int task) {
            final long driver = getDriver();
            state.setBusy(true);
            NativeLatestOn.merge(address, driver, task);
            state.setBusy(false);
        }

        @Override
        public int push(BatchView batch, long firstToken) {
            if (isDirectListed) {
                return pushDirectListed(batch, firstToken);
            }
            final long driver = getDriver();
            state.setBusy(true);
            final int progress;
            if (records != null) {
                synchronized (records) {
                    final long inputDesc = describe(batch, firstToken);
                    records.append(batch, inputDesc + NativeLatestOn.INPUT_SIZE);
                    progress = NativeLatestOn.push(address, driver, inputDesc);
                }
            } else {
                progress = NativeLatestOn.push(address, driver, describe(batch, firstToken));
            }
            if (progress == NativeRowBatch.PROGRESS_FAILED) {
                throw NativeExpressions.cellError(NativeLatestOn.failure(driver));
            }
            final int end = progress == NativeRowBatch.PROGRESS_DONE_EARLY ? NativeLatestOn.end(driver) : Integer.MAX_VALUE;
            state.setBusy(false);
            return end;
        }

        private long describe(BatchView batch, long firstToken) {
            assert batch.deferredProjection == null : "a LATEST ON reads values that its input computed";
            final int columnCount = input.getColumnCount();
            if (desc == 0) {
                final long size = NativeLatestOn.INPUT_SIZE + (long) (columnCount + 1) * NativeExpressions.COLUMN_DESC_SIZE;
                desc = batchDesc.get(size, tracker);
                // the kernel looks at all columns, also at those that an earlier execution described and this one does not
                Vect.memset(desc, size, 0);
            }
            final long columns = desc + NativeLatestOn.INPUT_SIZE;
            for (int i = 0, n = readColumns.size(); i < n; i++) {
                final int column = readColumns.get(i);
                batch.getColumn(column).describe(columns + (long) column * NativeExpressions.COLUMN_DESC_SIZE, valueType(input.getColumnType(column)));
            }
            final long ids = columns + (long) columnCount * NativeExpressions.COLUMN_DESC_SIZE;
            Unsafe.putLong(desc + NativeLatestOn.INPUT_COLUMNS_OFFSET, columns);
            Unsafe.putLong(desc + NativeLatestOn.INPUT_COLUMN_COUNT_OFFSET, columnCount);
            Unsafe.putLong(desc + NativeLatestOn.INPUT_ROWS_OFFSET, batch.getRowCount());
            Unsafe.putLong(desc + NativeLatestOn.INPUT_FIRST_TOKEN_OFFSET, firstToken);
            if (isIdOrder) {
                batch.getRowIds().describe(ids, ColumnType.LONG);
                Unsafe.putInt(ids + NativeExpressions.COLUMN_DESC_LAYOUT_OFFSET, NativeExpressions.COLUMN_LAYOUT_ROW_ID);
                Unsafe.putLong(ids + NativeExpressions.COLUMN_DESC_AUX_OFFSET, RetainedRows.locatorOffset(batch));
            }
            Unsafe.putLong(desc + NativeLatestOn.INPUT_IDS_OFFSET, isIdOrder ? ids : 0);
            return desc;
        }

        private long getDriver() {
            if (driver == 0) {
                driver = state.open(context);
            }
            return driver;
        }
    }

    private final class Reader implements RoundsKernel.Reader {
        private final EmittedBatches batches = new EmittedBatches();
        private final @Nullable RowFetch fetch;
        // the locators of the rows of a batch
        private final ColumnView ids = new ColumnView();
        private final KeptDriver state;
        private boolean hasMore;
        // the reader of the kernel, or 0 before the first part of an execution
        private long reader;

        private Reader(@Nullable ExecutionMemory memory) {
            this.fetch = scanRows != null ? scanRows.newFetch(true, memory) : null;
            this.state = new KeptDriver(memory, MemoryTag.NATIVE_LATEST_BY_LONG_LIST) {
                @Override
                public long create(long allocator) {
                    return NativeLatestOn.createReader(allocator);
                }

                @Override
                public void destroy(long address) {
                    NativeLatestOn.destroyReader(address);
                }

                @Override
                public void renew(long address, long excess) {
                    NativeLatestOn.renewReader(address, excess);
                }
            };
        }

        @Override
        public void begin(int part) {
            if (isDirectListed) {
                return;
            }
            if (reader == 0) {
                reader = state.open(context);
                batches.open(tracker, isReadingBack() ? -1 : rowBytes, null, PlanAnalysis.metricsOf(context));
            }
            state.setBusy(true);
            NativeLatestOn.beginPart(reader, address, part);
            state.setBusy(false);
        }

        @Override
        public void close() {
            reader = 0;
            state.release();
        }

        @Override
        public boolean next(BatchView output, ObjList<SymbolTable> symbols) {
            if (isDirectListed) {
                if (!isDirectCompacted && directCount < directSlots) {
                    compactDirectListed();
                }
                final int colCount = colWidths.length;
                for (int c = 0; c < colCount; c++) {
                    final ColumnView col = output.getColumn(c);
                    col.of(ColumnView.LAYOUT_FIXED, directAddrs[c], (long) directCount * colWidths[c], 0, 0, symbols.getQuick(c));
                    col.markLasting();
                    col.mapIdentity(0);
                }
                output.setRowCount(directCount);
                hasMore = false;
                return false;
            }
            // a fetch that waited for its reads goes on with the same rows
            if (!isLocating || !fetch.isPending()) {
                final NativeOutputs outputs = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
                state.setBusy(true);
                hasMore = NativeLatestOn.read(reader, address, batches.getRows(), outputs.getAddress()) == NativeRowBatch.PROGRESS_HAS_OUTPUT;
                state.setBusy(false);
                publishCopied(outputs, output, symbols);
            }
            final int rowCount = output.getRowCount();
            if (rowCount > 0) {
                if (isLocating) {
                    fetchLocated(output, symbols);
                }
                batches.measure(rowCount, output.getNativeOutputs(NativeOutputs.Kind.ROWS).getWrittenBytes(), isLocating ? fetch : null);
            }
            return hasMore;
        }

        private void fetchLocated(BatchView output, ObjList<SymbolTable> symbols) {
            fetch.fetch(output);
            for (int i = 0, n = input.getColumnCount(); i < n; i++) {
                if (scanRows.isLocated(i)) {
                    fetch.publish(i, output.getColumn(i));
                    if (symbols.getQuick(i) != null) {
                        output.getColumn(i).setSymbolTable(symbols.getQuick(i));
                    }
                }
            }
        }

        /**
         * Makes the rows that the kernel wrote to {@code outputs} those of {@code output}, with the columns that it kept,
         * and has the fetch read the others.
         */
        private void publishCopied(NativeOutputs outputs, BatchView output, ObjList<SymbolTable> symbols) {
            final long address = outputs.getAddress();
            final int rowCount = NativeRowBatch.rowCount(address);
            output.setRowCount(rowCount);
            if (rowCount == 0) {
                return;
            }
            final int copiedCount = copiedColumns.size();
            for (int i = 0; i < copiedCount; i++) {
                final int index = copiedColumns.getQuick(i);
                final int type = input.getColumnType(index);
                final ColumnView column = output.getColumn(index);
                column.ofDescriptor(NativeRowBatch.column(address, i), outputs.allocation, symbols.getQuick(index));
                if (ColumnView.layoutOf(type, false) != ColumnView.LAYOUT_FIXED) {
                    column.markExternalPayload();
                }
                if (records != null) {
                    records.publish(index, column);
                }
                column.setHasRowArrayTypes(ColumnType.isArray(type));
            }
            if (isLocating) {
                ids.ofDescriptor(NativeRowBatch.column(address, copiedCount), null, null);
                fetch.add(ids, 0, 0, rowCount);
            }
        }
    }
}
