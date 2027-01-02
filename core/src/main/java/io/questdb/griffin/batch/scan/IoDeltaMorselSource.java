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

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.read.FileReadQueue;
import io.questdb.cairo.read.FileWindow;
import io.questdb.cairo.read.IoPartition;
import io.questdb.cairo.read.IoTableReader;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.DecodeResourceReleaser;
import io.questdb.cairo.sql.ParquetColumnResolver;
import io.questdb.cairo.sql.PartitionFrameDecoder;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rows;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Fiber-safe asynchronous explicit-IO morsel source for Delta partitions inside {@link IoMorselReader}.
 * <p>
 * Executes each claimed Delta window without blocking worker fibers on disk I/O:
 * <ol>
 *     <li>Waits asynchronously for the partition's local base files (Native or Parquet) to open.</li>
 *     <li>Phase 1: asynchronously reads ONLY early base columns (filter columns + designated timestamp
 *         + dedup keys for inexact windows) via {@link io.questdb.cairo.read.ColumnWindow} or {@link ChunkStorage}, and
 *         asynchronously reads Run/Part extents from {@link PartitionFrameDecoder#planWindowExtentsAdaptive(int)}
 *         via {@link DeltaExtentReads} on {@link FileReadQueue}.</li>
 *     <li>Installs zero-copy external extent buffers ({@link PartitionFrameDecoder#installExtents})
 *         and decodes subframes synchronously on the worker fiber with {@code setAllowBorrowedBase(true)},
 *         pinning base and extent memory behind a {@link BufferOwner} chain so retained {@link BatchView}s
 *         stay valid across operators and threads.</li>
 *     <li>Phase 2 ({@link LateFilterSource}): skipped completely when 0 rows survive. Otherwise plans
 *         minimal hit Run/Part extents and surviving base rows via
 *         {@link PartitionFrameDecoder#planRemainingExtents}, reads hit Run extents and lazy
 *         {@code remainingBaseLease} (0% base read when 0 base rows survive!) asynchronously on
 *         {@link FileReadQueue}, and invokes {@link PartitionFrameDecoder#materializeRemainingWithBase}.</li>
 * </ol>
 */
public final class IoDeltaMorselSource extends MorselReaderBase implements FileWindow.Listener {
    private static final int BASE_VIEW_LONGS = DeltaBaseReader.BASE_VIEW_LONGS;
    private static final int MAX_POOLED_BASE_READERS = 16;
    private static final int MAX_POOLED_EXTENTS = 16;
    private static final int MAX_POOLED_NATIVE_WINDOWS = 64;
    private static final int PHASE_DECODE = 6;
    private static final int PHASE_DONE = 7;
    private static final int PHASE_IDLE = 0;
    private static final int PHASE_OPEN_PARTITION = 1;
    private static final int PHASE_PREPARE_WINDOW = 4;
    private static final int PHASE_READ_BASE = 2;
    private static final int PHASE_READ_EXTENTS = 5;
    private static final int PHASE_READ_PRECEDING = 3;
    private final DirectIntList allBaseColumns = new DirectIntList(32, MemoryTag.NATIVE_TABLE_READER, true);
    private final LongList baseOnlyPayloadDictIds = new LongList();
    private final DirectLongList baseOnlyPayloadViews = new DirectLongList(64, MemoryTag.NATIVE_TABLE_READER, true);
    private final LongList baseOnlyPrimaryDictIds = new LongList();
    private final DirectLongList baseOnlyPrimaryViews = new DirectLongList(64, MemoryTag.NATIVE_TABLE_READER, true);
    private final LongList baseSliceBounds = new LongList();
    private final BatchView batch;
    private final WindowBudget budget = new WindowBudget(2L);
    private final CairoConfiguration configuration;
    private final DirectLongList emptyExternalBuffers = new DirectLongList(0, MemoryTag.NATIVE_TABLE_READER, true);
    private final FilesFacade ff;
    private final DirectIntList keysOnlyColumns = new DirectIntList(16, MemoryTag.NATIVE_TABLE_READER, true);
    private final IntList payloadColumnToSlot = new IntList();
    private final IntHashSet payloadColumns = new IntHashSet();
    private final DirectIntList phase2BaseSurvivors = new DirectIntList(64, MemoryTag.NATIVE_TABLE_READER, true);
    private final DirectLongList phase2BaseSurvivorLongs = new DirectLongList(64, MemoryTag.NATIVE_TABLE_READER, true);
    private final DirectIntList phase2MissingBaseColumns = new DirectIntList(32, MemoryTag.NATIVE_TABLE_READER, true);
    private final DirectLongList phase2SurvivorOffsets = new DirectLongList(64, MemoryTag.NATIVE_TABLE_READER, true);
    private final Object poolLock = new Object();
    private final DirectLongList precedingViews = new DirectLongList(32, MemoryTag.NATIVE_TABLE_READER, true);
    private final DirectIntList primaryBaseColumns = new DirectIntList(32, MemoryTag.NATIVE_TABLE_READER, true);
    private final IntList primaryColumnToSlot = new IntList();
    private final DirectIntList projectionPairs = new DirectIntList(32, MemoryTag.NATIVE_TABLE_READER, true);
    private final ExplicitReadWait readWait;
    private final DirectIntList remainingPairs = new DirectIntList(32, MemoryTag.NATIVE_TABLE_READER, true);
    private final IoTableScan scan;
    private final ObjList<DeltaBaseReader> spareBaseReaders = new ObjList<>();
    private final ObjList<DeltaExtentReads> spareExtents = new ObjList<>();
    private final ObjList<DeltaBaseReader.NativeWindowOwner> spareNativeWindows = new ObjList<>();
    private final MorselStoragePool<SubframeLease> subframeLeases = new MorselStoragePool<>(() -> new SubframeLease(this));
    private final DirectLongList tmpBaseViews = new DirectLongList(64, MemoryTag.NATIVE_TABLE_READER, true);
    private final LongList tmpSliceBounds = new LongList();
    private final MorselStoragePool<WindowPin> windowPins = new MorselStoragePool<>(() -> new WindowPin(this));
    private @Nullable ParquetColumnResolver baseOnlyDictResolver;
    private int baseOnlyDictSerial;
    private @Nullable MorselFrame baseOnlyMorselFrame;
    private int baseOnlyPayloadLayout = PartitionFrameDecoder.REMAINING_BASE_LAYOUT_WINDOW_INDEXED;
    private @Nullable DeltaBaseReader baseOnlyPhase2Selected;
    private long baseRowOffset;
    private long baseRows;
    private int baseSliceCursor;
    private int baseSliceCursorHi;
    private long baseSliceHi;
    private long baseSliceLo;
    private SqlExecutionContext context;
    private @Nullable SubframeLease currentPayloadLease;
    private @Nullable SubframeLease currentSubframeLease;
    private @Nullable WindowPin currentWindowPin;
    private @Nullable PartitionFrameDecoder decoder;
    private @Nullable DictionaryConjuncts dictionaries;
    private long fallbackTrackerAddr;
    private long heldWindowBytes;
    private long intervalHi = Long.MAX_VALUE;
    private long intervalLo = Long.MIN_VALUE;
    private boolean isBaseOnlyDictApplied;
    private boolean isBaseOnlySliceReady;
    private boolean isBaseOnlyWindow;
    private boolean isClosed;
    private boolean isCoalescedPhase1;
    private boolean isPhase1PlanCoalesced;
    private boolean isPhase2Ready;
    private boolean isPhase2Started;
    private boolean isPoolMemoryLimited = true;
    private boolean isPoolOpen;
    private int lastObservedSelectivityPermille = -1;
    private long logicalRows;
    private @Nullable PlanAnalysis metrics;
    private @Nullable IoPartition partition;
    private long phase1Plan;
    private int phase = PHASE_IDLE;
    private @Nullable DeltaBaseReader phase2Base;
    private @Nullable DeltaExtentReads phase2ExtentReads;
    private long phase2Plan;
    private @Nullable MemoryTracker poolTracker;
    private @Nullable DeltaBaseReader precedingBase;
    private int precedingWindow = -1;
    private int primaryColumnCount;
    private long readBytes;
    private int servedInSlice;
    private int sliceHi;
    private int sliceLo;
    private long state;
    private int subHi;
    private int subLo;
    private long subframeSize;
    private @Nullable MemoryTracker tracker;
    private int tsSlotInPrimary = -1;
    private int windowIndex = -1;

    IoDeltaMorselSource(CairoConfiguration configuration, IoTableScan scan, ExplicitReadWait readWait, int batchRowCount) {
        this(configuration, scan.getMetadata(), scan, readWait, batchRowCount);
    }

    private IoDeltaMorselSource(
            CairoConfiguration configuration,
            RecordMetadata metadata,
            @Nullable IoTableScan scan,
            @Nullable ExplicitReadWait readWait,
            int batchRowCount
    ) {
        super(metadata, batchRowCount);
        this.configuration = configuration;
        this.ff = configuration.getFilesFacade();
        this.scan = scan;
        this.readWait = readWait;
        this.batch = new BatchView(metadata.getColumnCount());
        this.budget.configure(0L, configuration.getBatchReadWindowByteLimit());
    }

    /**
     * Test hook constructing a standalone {@link IoDeltaMorselSource} to verify window byte-limit
     * backpressure and native base-only slice capping without reflection.
     */
    public static IoDeltaMorselSource createForTest(CairoConfiguration configuration, RecordMetadata metadata, int batchRowCount) {
        return new IoDeltaMorselSource(configuration, metadata, null, null, batchRowCount);
    }

    @Override
    public long aheadWindowBytes() {
        return 0;
    }

    @Override
    public void beginOpen(BatchOpen batchOpen) {
        context = batchOpen.getExecutionContext();
        metrics = PlanAnalysis.metricsOf(context);
        tracker = context.getMemoryTracker();
        synchronized (poolLock) {
            isPoolOpen = true;
            poolTracker = tracker;
            isPoolMemoryLimited = tracker != null && tracker.getEffectiveLimit() > 0;
        }
        windowPins.open(tracker);
        subframeLeases.open(tracker);
        if (isPoolMemoryLimited) {
            CairoException.rethrowCleanupFailure(subframeLeases.stopKeepingMemory(null));
        } else {
            subframeLeases.setByteLimit(budget.effective() > 0 ? budget.effective() : 16L << 20);
        }
        readBytes = 0;
        lastObservedSelectivityPermille = -1;
        openReader(scan.getTableReader().getSharedPartitions());
    }

    @Override
    public boolean claimNext(int phase, int maxRows) {
        throw new UnsupportedOperationException("the reader of the scan claims for its sources");
    }

    @Override
    public int claimedRows() {
        return (int) Math.min(Integer.MAX_VALUE, logicalRows);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = closePools(failure);
        failure = Misc.freeBestEffort(failure, decoder);
        decoder = null;
        failure = Misc.freeBestEffort(failure, baseOnlyDictResolver);
        baseOnlyDictResolver = null;
        baseOnlyMorselFrame = null;
        closeScratchLists();
        batch.close();
        if (fallbackTrackerAddr != 0) {
            fallbackTrackerAddr = Unsafe.free(fallbackTrackerAddr, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_TABLE_READER);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public int emitFilterRows(BatchView output, DirectLongList rows, int offset) {
        final boolean isBackward = scan.isBackward();
        final int size = (int) rows.size();
        if (payloadColumns.size() > 0) {
            while (true) {
                readWait.observe();
                if (advancePhase2(rows)) {
                    break;
                }
                readWait.await(context);
            }
        }
        final int count = Math.min(batchRows, size - offset);
        final int first = isBackward ? size - 1 - offset : offset;
        final int step = isBackward ? -1 : 1;
        final long copied = lateFilter.mapFilterColumns(
                output,
                batch,
                metadata,
                first,
                step,
                count,
                LateFilterRows.isSparseWindow(size, sliceHi - sliceLo)
        );
        if (copied > 0 && metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.PACKED_COPIED_BYTES, copied);
        }
        if (payloadColumns.size() > 0) {
            final int startSlot = isBackward ? size - 1 - offset : offset;
            if (isBaseOnlyWindow) {
                final ColumnMapping mapping = scan.getColumnMapping();
                int mappings = 1;
                for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                    if (!payloadColumns.contains(i)) {
                        continue;
                    }
                    final ColumnView view = output.getColumn(i);
                    final int colId = mapping.getOriginalWriterIndex(i);
                    final int selectedRes = baseOnlyPhase2Selected != null && payloadColumnToSlot.getQuick(i) >= 0
                            ? baseOnlyPhase2Selected.bindSelectedColumnView(this, view, colId, i, startSlot, count, isBackward, output, mappings, currentWindowPin)
                            : -1;
                    if (selectedRes >= 0) {
                        mappings += selectedRes;
                    } else if (payloadColumnToSlot.getQuick(i) >= 0
                            && bindBaseViewByColId(view, baseOnlyPayloadViews, baseOnlyPayloadDictIds, colId, i, currentWindowPin)) {
                        if (baseOnlyPayloadLayout == PartitionFrameDecoder.REMAINING_BASE_LAYOUT_COMPACT_SURVIVORS) {
                            view.mapIdentity(startSlot, step);
                        } else {
                            view.mapIndexed(output.getIntList(0));
                        }
                    } else if (bindBaseViewByColId(view, baseOnlyPrimaryViews, baseOnlyPrimaryDictIds, colId, i, currentWindowPin)) {
                        view.mapIndexed(output.getIntList(0));
                    } else {
                        clearAbsentView(view);
                    }
                }
            } else {
                for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                    if (!payloadColumns.contains(i)) {
                        continue;
                    }
                    final int paySlot = payloadColumnToSlot.getQuick(i);
                    final ColumnView view = output.getColumn(i);
                    if (paySlot >= 0 && currentPayloadLease != null) {
                        bindDecodedColumn(view, currentPayloadLease.buffers, paySlot, i, currentPayloadLease);
                        view.mapIdentity(startSlot, step);
                    } else {
                        final int primSlot = primaryColumnToSlot.getQuick(i);
                        if (primSlot >= 0 && currentSubframeLease != null) {
                            bindDecodedColumn(view, currentSubframeLease.buffers, primSlot, i, currentSubframeLease);
                            view.mapIndexed(output.getIntList(0));
                        } else {
                            clearAbsentView(view);
                        }
                    }
                }
            }
        }
        clearUnreadColumns(output, scan.earlyColumns());
        if (scan.isServingRowIds()) {
            final DirectLongList idList = isBaseOnlyWindow
                    ? (currentWindowPin != null ? currentWindowPin.baseOnlyRowIds : null)
                    : (currentSubframeLease != null ? currentSubframeLease.encodedRowIds : null);
            final BufferOwner idOwner = isBaseOnlyWindow ? currentWindowPin : currentSubframeLease;
            final ColumnView idView = bindEncodedRowIdsView(output, idList, idOwner);
            if (idView != null) {
                idView.mapIndexed(output.getIntList(0));
            }
        } else {
            output.clearRowIds();
        }
        output.setRowCount(count);
        return count;
    }

    @Override
    public void finishFrame() {
        CairoException.rethrowCleanupFailure(endWindow(null));
    }

    @Override
    public void forgetPages() {
    }

    long getReadBytes() {
        return readBytes;
    }

    private void addReadBytes(long read, long needed) {
        readBytes += read;
        if (metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.READ_BYTES, read);
            metrics.addMetric(PlanAnalysis.Metric.NEEDED_READ_BYTES, needed);
        }
    }

    @Override
    public boolean isHeld() {
        return partition != null;
    }

    @Override
    public boolean isLastFilterInput() {
        return servedInSlice >= sliceHi - sliceLo;
    }

    @Override
    public boolean isSamplingFilterRows() {
        return false;
    }

    @Override
    public void sampleFilterRows(BatchView input, DirectIntList selection, boolean isFailed) {
    }

    @Override
    public void limitWindow(int rows) {
    }

    @Override
    public void limitWindowBytes(long bytes) {
        budget.forceLimit(bytes);
        if (!isPoolMemoryLimited) {
            subframeLeases.setByteLimit(budget.effective() > 0 ? budget.effective() : 16L << 20);
        }
    }

    public long capNativeBaseSliceRows(long subframeRows, long rowBytes) {
        long maxSliceRows = subframeRows;
        if (budget.isLimited()) {
            maxSliceRows = Math.min(maxSliceRows, budget.alignedRowsLong(rowBytes, batchRows));
        }
        return Math.max(batchRows, maxSliceRows);
    }

    @Override
    public void openDictionaries(DictionaryConjuncts conjuncts) {
        this.dictionaries = conjuncts;
    }

    void freeSpareMemory() {
        Throwable failure = drainSpareExtents(null);
        failure = subframeLeases.freeWarm(failure);
        if (partition == null) {
            closeScratchLists();
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void freeWarmStorages() {
        Throwable failure = drainSpareExtents(null);
        failure = subframeLeases.freeWarm(failure);
        if (partition == null) {
            closeScratchLists();
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public boolean hasSpareMemory() {
        return true;
    }

    @Override
    public void releaseSpareMemory() {
        Throwable failure = drainSpareExtents(null);
        failure = subframeLeases.stopKeepingMemory(failure);
        if (partition == null) {
            closeScratchLists();
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return scan.newSymbolTable(columnIndex);
    }

    @Override
    public @Nullable BatchView next() {
        while (true) {
            if ((currentSubframeLease != null || isBaseOnlySliceReady) && servedInSlice < sliceHi - sliceLo) {
                final int count = Math.min(batchRows, (sliceHi - sliceLo) - servedInSlice);
                publishPrimaryBatch(count);
                return batch;
            }
            if (isBaseOnlyWindow && isBaseOnlySliceReady) {
                isBaseOnlySliceReady = false;
                if (!startNextBaseOnlySlice()) {
                    return null;
                }
            }
            if (phase == PHASE_DONE || phase == PHASE_IDLE) {
                releaseCurrentSubframe();
                return null;
            }
            readWait.observe();
            if (!advancePhase1()) {
                readWait.await(context);
            }
        }
    }

    @Override
    public void onReadsComplete(FileWindow window) {
        readWait.wake();
    }

    @Override
    public void openLateFilter(LateFilterRows filter, @Nullable MemoryTracker memoryTracker) {
        lateFilter = filter;
        buildPayloadColumns(filter.columns, scan.earlyColumns(), payloadColumns);
    }

    @Override
    public void openMorsel(int ordinal) {
    }

    @Override
    public long pendingPageBytes(int rows) {
        return 0;
    }

    @Override
    public int pendingWindowRows() {
        return 0;
    }

    @Override
    public void readFilterPayload(DirectLongList rows) {
        assert !isPhase2Started : "phase 2 payload started twice for same subframe";
        if (payloadColumns.size() == 0 || rows.size() == 0) {
            isPhase2Started = true;
            isPhase2Ready = true;
            return;
        }
        if (metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.PAYLOAD_WINDOWS, 1);
        }
        isPhase2Started = true;
        isPhase2Ready = false;

        final long survivorCount = rows.size();
        if (isBaseOnlyWindow) {
            final int totalSliceRows = Math.max(1, sliceHi - sliceLo);
            lastObservedSelectivityPermille = (int) Math.min(1_000L, (survivorCount * 1_000L) / totalSliceRows);
            if (isCoalescedPhase1 || phase2MissingBaseColumns.size() == 0) {
                isPhase2Ready = true;
                return;
            }
            phase2BaseSurvivors.setMemoryTracker(tracker);
            phase2BaseSurvivors.reopen();
            phase2BaseSurvivors.clear();
            phase2BaseSurvivors.ensureCapacity(survivorCount);
            for (long i = 0; i < survivorCount; i++) {
                phase2BaseSurvivors.add(Math.toIntExact(rows.get(i)));
            }
            startPhase2Base(baseRowOffset + baseSliceLo, baseRowOffset + baseSliceHi, true);
            return;
        }

        phase2SurvivorOffsets.setMemoryTracker(tracker);
        phase2SurvivorOffsets.reopen();
        phase2SurvivorOffsets.clear();
        phase2SurvivorOffsets.ensureCapacity(survivorCount);
        for (long i = 0; i < survivorCount; i++) {
            phase2SurvivorOffsets.add(rows.get(i));
        }

        if (isCoalescedPhase1 || !decoder.supportsLazyRemainingBase()) {
            // All base columns and Run extents were already loaded in Phase 1.
            materializePhase2Sync(phase2SurvivorOffsets, 0, 0, PartitionFrameDecoder.REMAINING_BASE_LAYOUT_WINDOW_INDEXED);
            isPhase2Ready = true;
            return;
        }

        phase2Plan = decoder.planRemainingExtents(
                remainingPairs,
                subLo,
                subHi,
                phase2SurvivorOffsets.getAddress(),
                survivorCount
        );

        // Start async Phase 2 Run extent reads if not already coalesced in Phase 1.
        if (!isPhase1PlanCoalesced && decoder.supportsExplicitExtents() && decoder.getExtentPlanCount(phase2Plan) > 0) {
            phase2ExtentReads = takeExtentReads();
            phase2ExtentReads.start(decoder, phase2Plan, scan.getQueue(), tracker);
        }

        // Start lazy Phase 2 base payload reads ONLY when baseSurvivorCount > 0 and columns are missing.
        final int baseSurvivorCount = decoder.getExtentPlanBaseSurvivorCount(phase2Plan);
        if (baseSurvivorCount > 0 && baseRows > 0 && phase2MissingBaseColumns.size() > 0) {
            phase2BaseSurvivors.setMemoryTracker(tracker);
            phase2BaseSurvivors.reopen();
            decoder.writeExtentPlanBaseSurvivors(phase2Plan, phase2BaseSurvivors);
            startPhase2Base(baseRowOffset, baseRowOffset + baseRows, false);
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        failure = endWindow(failure);
        failure = releasePoolsForExecution(failure);
        failure = releaseReader(failure);
        if (baseOnlyDictResolver != null) {
            baseOnlyDictResolver.close();
        }
        if (baseOnlyMorselFrame != null) {
            baseOnlyMorselFrame.forget();
        }
        closeScratchLists();
        context = null;
        tracker = null;
        dictionaries = null;
        lastObservedSelectivityPermille = -1;
        return failure;
    }

    @Override
    public void setBatchRows(int rows) {
        assert rows > 0;
        batchRows = Math.min(rows, batchRowCount);
    }

    @Override
    public void setWindowByteLimit(long bytes) {
        budget.setBase(bytes > 0 ? bytes : configuration.getBatchReadWindowByteLimit());
        if (!isPoolMemoryLimited) {
            subframeLeases.setByteLimit(budget.effective() > 0 ? budget.effective() : 16L << 20);
        }
    }

    @Override
    public long windowByteLimit(BufferOwner owner) {
        if (owner == null) {
            return scan == null ? budget.effective() : 0;
        }
        return (owner == currentSubframeLease || owner == currentPayloadLease || owner == currentWindowPin)
                ? budget.effective()
                : 0;
    }

    @Override
    public long windowRowBytes() {
        return estimateWindowRowBytes();
    }

    void claim(IoPartition partition, long state, int windowIndex, long baseRowOffset, long intervalLo, long intervalHi) {
        assert this.partition == null : "delta window claimed before previous finished";
        this.partition = partition;
        this.state = state;
        this.windowIndex = windowIndex;
        this.baseRowOffset = baseRowOffset;
        this.baseRows = PartitionFrameState.getBaseRowCount(state, windowIndex);
        this.isBaseOnlyWindow = !PartitionFrameState.requiresMaterialization(state, windowIndex);
        this.isBaseOnlySliceReady = false;
        this.isBaseOnlyDictApplied = false;
        this.baseOnlyPhase2Selected = null;
        this.logicalRows = this.isBaseOnlyWindow
                ? this.baseRows
                : PartitionFrameState.getLogicalRowCount(state, windowIndex);
        this.subframeSize = Math.max(1L, PartitionFrameState.getSubframeSize(state));
        this.intervalLo = intervalLo;
        this.intervalHi = intervalHi;
        this.subLo = scan.isBackward() ? Math.toIntExact(logicalRows) : 0;
        this.subHi = this.subLo;
        this.sliceLo = 0;
        this.sliceHi = 0;
        this.servedInSlice = 0;
        this.isPhase1PlanCoalesced = false;
        this.isPhase2Started = false;
        this.isPhase2Ready = false;
        if (dictionaries != null) {
            dictionaries.forget();
        }
        if (!this.isBaseOnlyWindow && decoder == null) {
            decoder = configuration.newPartitionFrameDecoder();
            if (decoder == null) {
                throw CairoException.critical(0).put("partition frame decoder factory returned null");
            }
        }
        buildWindowProjection();
        if (logicalRows > 0 && scan.isMemoryLimited()) {
            heldWindowBytes = scan.holdRowGroup(estimateClaimedWindowBytes());
        } else {
            heldWindowBytes = 0;
        }
        this.phase = logicalRows == 0 ? PHASE_DONE : PHASE_OPEN_PARTITION;
    }

    @Override
    protected void forgetLateDecision() {
        lastObservedSelectivityPermille = -1;
    }

    private static void addUniqueSortedPair(DirectIntList target, int colId, int colType) {
        if (colId < 0 || colType <= 0) {
            return;
        }
        final int normalized = ColumnType.tagOf(colType) == ColumnType.VARCHAR_SLICE ? ColumnType.VARCHAR : colType;
        for (long i = 0, n = target.size(); i < n; i += 2) {
            if (target.get(i) == colId) {
                return;
            }
        }
        target.add(colId);
        target.add(normalized);
        for (long i = target.size() - 2; i >= 2; i -= 2) {
            if (target.get(i - 2) > target.get(i)) {
                final int a = target.get(i - 2);
                final int b = target.get(i - 1);
                target.set(i - 2, target.get(i));
                target.set(i - 1, target.get(i + 1));
                target.set(i, a);
                target.set(i + 1, b);
            } else {
                break;
            }
        }
    }

    private static @Nullable ColumnView bindEncodedRowIdsView(
            BatchView target,
            @Nullable DirectLongList idList,
            @Nullable BufferOwner owner
    ) {
        if (idList == null || owner == null) {
            target.clearRowIds();
            return null;
        }
        final ColumnView idView = target.setRowIds(0, -1);
        idView.of(ColumnView.LAYOUT_FIXED, idList.getAddress(), idList.size() * Long.BYTES, 0, 0, null);
        idView.setDataOwner(owner);
        return idView;
    }

    private static boolean hasColumnId(DirectIntList pairs, int colId) {
        for (long i = 0, n = pairs.size(); i < n; i += 2) {
            if (pairs.get(i) == colId) {
                return true;
            }
        }
        return false;
    }

    private static int lowerBound(long tsAddr, int count, long target) {
        int lo = 0;
        int hi = count;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (Unsafe.getLong(tsAddr + (long) mid * Long.BYTES) < target) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private static int upperBound(long tsAddr, int count, long target) {
        int lo = 0;
        int hi = count;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (Unsafe.getLong(tsAddr + (long) mid * Long.BYTES) <= target) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    private static void closeList(DirectIntList list) {
        list.close();
        list.setMemoryTracker(null);
    }

    private static void closeList(DirectLongList list) {
        list.close();
        list.setMemoryTracker(null);
    }

    private void closeScratchLists() {
        closeList(allBaseColumns);
        closeList(baseOnlyPayloadViews);
        closeList(baseOnlyPrimaryViews);
        baseOnlyPrimaryDictIds.clear();
        baseOnlyPayloadDictIds.clear();
        closeList(emptyExternalBuffers);
        closeList(keysOnlyColumns);
        closeList(phase2BaseSurvivors);
        closeList(phase2BaseSurvivorLongs);
        closeList(phase2MissingBaseColumns);
        closeList(phase2SurvivorOffsets);
        closeList(precedingViews);
        closeList(primaryBaseColumns);
        closeList(projectionPairs);
        closeList(remainingPairs);
        closeList(tmpBaseViews);
    }

    private boolean advancePhase1() {
        while (true) {
            switch (phase) {
                case PHASE_OPEN_PARTITION -> {
                    if (partition.getPendingOpen() != null) {
                        return false;
                    }
                    partition.checkFiles();
                    if (isBaseOnlyWindow) {
                        initBaseOnlySlices();
                        if (!startNextBaseOnlySlice()) {
                            return true;
                        }
                        continue;
                    }
                    currentWindowPin = takeWindowPin();
                    if (baseRows == 0) {
                        tmpBaseViews.reopen();
                        tmpBaseViews.clear();
                        phase = PHASE_PREPARE_WINDOW;
                        continue;
                    }
                    final DirectIntList neededBase = isCoalescedPhase1 ? allBaseColumns : primaryBaseColumns;
                    currentWindowPin.phase1Base = takeBaseReader();
                    currentWindowPin.phase1Base.startFull(scan, metadata, partition, windowIndex, baseRowOffset,
                            baseRowOffset + baseRows, neededBase, Math.toIntExact(baseRows), false, this, tracker);
                    phase = PHASE_READ_BASE;
                }
                case PHASE_READ_BASE -> {
                    final int tsColId = scan.getTableReader().getMetadata().getOriginalWriterIndex(
                            scan.getTableReader().getMetadata().getTimestampIndex()
                    );
                    final DeltaBaseReader base = currentWindowPin.phase1Base;
                    if (!base.advance()) {
                        return false;
                    }
                    addReadBytes(base.getReadBytes(), base.getNeededBytes());
                    if (isBaseOnlyWindow) {
                        final int sliceLen = Math.toIntExact(baseSliceHi - baseSliceLo);
                        isBaseOnlyDictApplied = false;
                        if (dictionaries != null) {
                            dictionaries.forget();
                        }
                        if (partition.isParquet()) {
                            final boolean hasInterval = intervalLo != Long.MIN_VALUE || intervalHi != Long.MAX_VALUE;
                            if (!hasInterval && testBaseOnlyParquetDictionaries(0, sliceLen)) {
                                if (dictionaries.getKeptRowCount() == 0) {
                                    if (!startNextBaseOnlySlice()) {
                                        return true;
                                    }
                                    continue;
                                }
                                isBaseOnlyDictApplied = true;
                            }
                        }
                        base.decodeOrBuildViews(windowIndex, sliceLen, tsColId, baseOnlyPrimaryViews, baseOnlyPrimaryDictIds);
                        currentWindowPin.refreshCapacity();
                        int sLo = 0;
                        int sHi = sliceLen;
                        if (intervalLo != Long.MIN_VALUE || intervalHi != Long.MAX_VALUE) {
                            final long tsAddr = findBaseViewDataAddr(baseOnlyPrimaryViews, tsColId);
                            if (tsAddr != 0) {
                                if (intervalLo != Long.MIN_VALUE) {
                                    sLo = lowerBound(tsAddr, sliceLen, intervalLo);
                                }
                                if (intervalHi != Long.MAX_VALUE) {
                                    sHi = upperBound(tsAddr, sliceLen, intervalHi);
                                }
                            }
                            if (sLo < sHi && partition.isParquet() && testBaseOnlyParquetDictionaries(sLo, sHi)) {
                                if (dictionaries.getKeptRowCount() == 0) {
                                    if (!startNextBaseOnlySlice()) {
                                        return true;
                                    }
                                    continue;
                                }
                                isBaseOnlyDictApplied = true;
                            }
                        }
                        if (sLo >= sHi) {
                            if (!startNextBaseOnlySlice()) {
                                return true;
                            }
                            continue;
                        }
                        // Dictionary testing is complete for this base-only slice; detach Parquet
                        // decoder metadata now so currentWindowPin never retains it past partition release.
                        CairoException.rethrowCleanupFailure(base.detachParquetDecoder(null));
                        if (scan.isServingRowIds()) {
                            final DirectLongList ids = currentWindowPin.acquireBaseOnlyRowIds(sliceLen);
                            final int partIdx = partition.getPartitionIndex();
                            for (int r = 0; r < sliceLen; r++) {
                                ids.add(DeltaLocators.encodeRowId(partIdx, baseRowOffset + baseSliceLo + r));
                            }
                            currentWindowPin.refreshCapacity();
                        }
                        beginReadySlice(sLo, sHi);
                        isBaseOnlySliceReady = true;
                        phase = PHASE_DECODE;
                        return true;
                    }
                    base.decodeOrBuildViews(windowIndex, Math.toIntExact(baseRows), tsColId, tmpBaseViews, null);
                    currentWindowPin.dedupSortVersion = base.getDedupSortVersion();
                    CairoException.rethrowCleanupFailure(base.detachParquetDecoder(null));
                    currentWindowPin.refreshCapacity();
                    phase = PHASE_PREPARE_WINDOW;
                }
                case PHASE_READ_PRECEDING -> {
                    if (!advancePrecedingBase()) {
                        return false;
                    }
                    decoder.addBaseWindow(
                            precedingWindow,
                            precedingViews.size() == 0 ? 0 : precedingViews.getAddress(),
                            (int) (precedingViews.size() / BASE_VIEW_LONGS)
                    );
                    releasePrecedingBase();
                    final int nextPrev = decoder.requiredBaseWindow();
                    if (nextPrev >= 0) {
                        startPrecedingBase(nextPrev);
                        continue;
                    }
                    finishPrepareAfterPreceding();
                }
                case PHASE_PREPARE_WINDOW -> {
                    decoder.bind(state);
                    decoder.prepareWindow(
                            windowIndex,
                            projectionPairs,
                            primaryColumnCount,
                            tmpBaseViews.size() == 0 ? 0 : tmpBaseViews.getAddress(),
                            (int) (tmpBaseViews.size() / BASE_VIEW_LONGS),
                            currentWindowPin.dedupSortVersion,
                            trackerAddress()
                    );
                    final int prev = decoder.requiredBaseWindow();
                    if (prev >= 0) {
                        startPrecedingBase(prev);
                        phase = PHASE_READ_PRECEDING;
                        continue;
                    }
                    finishPrepareAfterPreceding();
                }
                case PHASE_READ_EXTENTS -> {
                    if (currentWindowPin.phase1Extents != null) {
                        if (!currentWindowPin.phase1Extents.advance()) {
                            return false;
                        }
                        addReadBytes(currentWindowPin.phase1Extents.getReadBytes(), currentWindowPin.phase1Extents.getNeededBytes());
                        currentWindowPin.refreshCapacity();
                        decoder.installExtents(phase1Plan, currentWindowPin.phase1Extents.getExternalBuffers());
                        decoder.releaseExtentPlan(phase1Plan);
                        phase1Plan = 0;
                    }
                    phase = PHASE_DECODE;
                }
                case PHASE_DECODE -> {
                    if (decodeNextSubframe()) {
                        return true;
                    }
                    phase = PHASE_DONE;
                    return true;
                }
                default -> {
                    return true;
                }
            }
        }
    }

    private boolean advancePhase2(DirectLongList rows) {
        if (isPhase2Ready) {
            return true;
        }
        if (phase2ExtentReads != null && !phase2ExtentReads.advance()) {
            return false;
        }
        if (phase2Base != null && !phase2Base.advance()) {
            return false;
        }

        if (isBaseOnlyWindow) {
            baseOnlyPayloadViews.reopen();
            baseOnlyPayloadViews.clear();
            baseOnlyPayloadDictIds.clear();
            baseOnlyPhase2Selected = null;
            baseOnlyPayloadLayout = PartitionFrameDecoder.REMAINING_BASE_LAYOUT_WINDOW_INDEXED;
            if (phase2Base != null) {
                addReadBytes(phase2Base.getReadBytes(), phase2Base.getNeededBytes());
                if (phase2Base.isNativeSelectedMode()) {
                    baseOnlyPhase2Selected = phase2Base;
                } else {
                    baseOnlyPayloadLayout = phase2Base.buildPhase2Views(windowIndex, Math.toIntExact(baseRows),
                            phase2BaseSurvivorLongs, baseOnlyPayloadViews, baseOnlyPayloadDictIds, tracker);
                }
                currentWindowPin.adoptPhase2Base(phase2Base);
                phase2Base = null;
            }
            isPhase2Ready = true;
            return true;
        }

        if (phase2ExtentReads != null) {
            addReadBytes(phase2ExtentReads.getReadBytes(), phase2ExtentReads.getNeededBytes());
            decoder.installExtents(phase2Plan, phase2ExtentReads.getExternalBuffers());
            currentWindowPin.adoptPhase2Extents(phase2ExtentReads);
            phase2ExtentReads = null;
        }

        tmpBaseViews.reopen();
        tmpBaseViews.clear();
        int layout = PartitionFrameDecoder.REMAINING_BASE_LAYOUT_WINDOW_INDEXED;
        if (phase2Base != null) {
            addReadBytes(phase2Base.getReadBytes(), phase2Base.getNeededBytes());
            layout = phase2Base.buildPhase2Views(windowIndex, Math.toIntExact(baseRows),
                    phase2BaseSurvivorLongs, tmpBaseViews, null, tracker);
            currentWindowPin.adoptPhase2Base(phase2Base);
            phase2Base = null;
        }

        if (phase2Plan != 0) {
            decoder.releaseExtentPlan(phase2Plan);
            phase2Plan = 0;
        }
        materializePhase2Sync(phase2SurvivorOffsets, tmpBaseViews.size() == 0 ? 0 : tmpBaseViews.getAddress(),
                (int) (tmpBaseViews.size() / BASE_VIEW_LONGS), layout);
        isPhase2Ready = true;
        return true;
    }

    private boolean advancePrecedingBase() {
        if (precedingBase != null) {
            if (!precedingBase.advance()) {
                return false;
            }
            final int tsColId = scan.getTableReader().getMetadata().getOriginalWriterIndex(
                    scan.getTableReader().getMetadata().getTimestampIndex()
            );
            addReadBytes(precedingBase.getReadBytes(), precedingBase.getNeededBytes());
            final int prevBaseRows = Math.toIntExact(PartitionFrameState.getBaseRowCount(state, precedingWindow));
            precedingBase.decodeOrBuildViews(precedingWindow, prevBaseRows, tsColId, precedingViews, null);
            return true;
        }
        precedingViews.reopen();
        precedingViews.clear();
        return true;
    }

    private void bindDecodedColumn(ColumnView view, RowGroupBuffers buffers, int slot, int scanCol, BufferOwner owner) {
        final long dataAddr = buffers.getChunkDataPtr(slot);
        final long auxAddr = buffers.getChunkAuxPtr(slot);
        if (dataAddr == 0 && auxAddr == 0) {
            view.ofAbsent();
            return;
        }
        final int type = metadata.getColumnType(scanCol);
        final boolean isVarchar = ColumnType.tagOf(type) == ColumnType.VARCHAR;
        // Delta window materialization emits zero-copy VARCHAR_SLICE when requested.
        bindColumnView(
                view,
                scanCol,
                isVarchar,
                dataAddr,
                buffers.getChunkDataSize(slot),
                auxAddr,
                buffers.getChunkAuxSize(slot),
                owner
        );
        if (isVarchar) {
            view.setSlicePages(buffers.getChunkSlicePagesPtr(slot), buffers.getChunkSlicePagesCount(slot));
        }
    }

    private boolean bindBaseViewByColId(
            ColumnView view,
            DirectLongList baseViews,
            @Nullable LongList dictIds,
            int colId,
            int scanCol,
            @Nullable BufferOwner owner
    ) {
        for (long i = 0, n = baseViews.size(); i < n; i += BASE_VIEW_LONGS) {
            if ((int) baseViews.get(i) == colId) {
                final int viewColType = (int) baseViews.get(i + 1);
                final long dataAddr = baseViews.get(i + 2);
                final long dataSize = baseViews.get(i + 3);
                final long auxAddr = baseViews.get(i + 4);
                final long auxSize = baseViews.get(i + 5);
                if (dataAddr == 0 && auxAddr == 0) {
                    view.ofAbsent();
                    return true;
                }
                final int type = metadata.getColumnType(scanCol);
                final int viewIdx = (int) (i / BASE_VIEW_LONGS);
                final long dictId = dictIds != null && viewIdx < dictIds.size() ? dictIds.getQuick(viewIdx) : 0;
                if (dictId != 0 && ColumnType.tagOf(type) == ColumnType.VARCHAR) {
                    view.ofDict(dataAddr, dataSize, auxAddr, auxSize, dictId);
                    view.isNativePage = false;
                    view.setDataOwner(owner);
                    return true;
                }
                bindColumnView(
                        view,
                        scanCol,
                        ColumnType.tagOf(viewColType) == ColumnType.VARCHAR_SLICE,
                        dataAddr,
                        dataSize,
                        auxAddr,
                        auxSize,
                        owner
                );
                return true;
            }
        }
        return false;
    }

    private static long findBaseViewDataAddr(DirectLongList baseViews, int colId) {
        for (long i = 0, n = baseViews.size(); i < n; i += BASE_VIEW_LONGS) {
            if ((int) baseViews.get(i) == colId) {
                return baseViews.get(i + 2);
            }
        }
        return 0;
    }

    private void initBaseOnlySlices() {
        baseSliceBounds.clear();
        if (!partition.isParquet()) {
            tmpSliceBounds.clear();
            tmpSliceBounds.add(0L);
            final TableReaderMetadata tableMeta = scan.getTableReader().getMetadata();
            final IntList deltaCols = scan.getDeltaColumnIndexes();
            final long winHi = baseRowOffset + baseRows;
            for (long i = 0, n = allBaseColumns.size(); i < n; i += 2) {
                final int colId = allBaseColumns.get(i);
                final int colType = allBaseColumns.get(i + 1);
                final int readerCol = DeltaBaseReader.findDeltaReaderColumn(tableMeta, deltaCols, colId, colType);
                if (readerCol < 0) {
                    continue;
                }
                final long top = partition.getTop(readerCol);
                if (top > baseRowOffset && top < winHi) {
                    final long rel = top - baseRowOffset;
                    if (tmpSliceBounds.indexOf(rel) < 0) {
                        tmpSliceBounds.add(rel);
                    }
                }
            }
            for (int i = 1, n = tmpSliceBounds.size(); i < n; i++) {
                final long v = tmpSliceBounds.getQuick(i);
                int j = i - 1;
                while (j >= 0 && tmpSliceBounds.getQuick(j) > v) {
                    tmpSliceBounds.setQuick(j + 1, tmpSliceBounds.getQuick(j));
                    j--;
                }
                tmpSliceBounds.setQuick(j + 1, v);
            }
            tmpSliceBounds.add(baseRows);

            // Cap native base-only slices to subframeSize and windowByteLimit so a large base-only
            // native window never allocates an unbounded ColumnWindow buffer.
            final long maxSliceRows = capNativeBaseSliceRows(subframeSize, estimateWindowRowBytes());

            baseSliceBounds.add(0L);
            for (int i = 0, n = tmpSliceBounds.size() - 1; i < n; i++) {
                long segLo = tmpSliceBounds.getQuick(i);
                final long segHi = tmpSliceBounds.getQuick(i + 1);
                while (segHi - segLo > maxSliceRows) {
                    segLo += maxSliceRows;
                    baseSliceBounds.add(segLo);
                }
                baseSliceBounds.add(segHi);
            }
        } else {
            baseSliceBounds.add(0L);
            baseSliceBounds.add(baseRows);
        }
        final int sliceCount = baseSliceBounds.size() - 1;
        baseSliceCursor = scan.isBackward() ? sliceCount - 1 : 0;
        baseSliceCursorHi = scan.isBackward() ? -1 : sliceCount;
    }

    private boolean startNextBaseOnlySlice() {
        CairoException.rethrowCleanupFailure(releasePhase2InFlight(null));
        baseOnlyPrimaryViews.clear();
        baseOnlyPayloadViews.clear();
        baseOnlyPrimaryDictIds.clear();
        baseOnlyPayloadDictIds.clear();
        baseOnlyPhase2Selected = null;
        isBaseOnlyDictApplied = false;
        if (dictionaries != null) {
            dictionaries.forget();
        }
        isPhase2Started = false;
        isPhase2Ready = false;
        isBaseOnlySliceReady = false;
        if (currentWindowPin != null) {
            final WindowPin prevPin = currentWindowPin;
            currentWindowPin = null;
            final Throwable detachErr = prevPin.detachParquetDecoders(null);
            CairoException.rethrowCleanupFailure(prevPin.release(detachErr));
        }
        if (baseSliceCursor == baseSliceCursorHi) {
            phase = PHASE_DONE;
            return false;
        }
        final int sliceIdx = baseSliceCursor;
        baseSliceCursor += scan.isBackward() ? -1 : 1;
        baseSliceLo = baseSliceBounds.getQuick(sliceIdx);
        baseSliceHi = baseSliceBounds.getQuick(sliceIdx + 1);
        final int sliceLen = Math.toIntExact(baseSliceHi - baseSliceLo);
        currentWindowPin = takeWindowPin();
        final DirectIntList neededBase = isCoalescedPhase1 ? allBaseColumns : primaryBaseColumns;
        currentWindowPin.phase1Base = takeBaseReader();
        currentWindowPin.phase1Base.startFull(scan, metadata, partition, windowIndex, baseRowOffset + baseSliceLo,
                baseRowOffset + baseSliceHi, neededBase, sliceLen, true, this, tracker);
        phase = PHASE_READ_BASE;
        return true;
    }

    private void buildWindowProjection() {
        final TableReaderMetadata tableMeta = scan.getTableReader().getMetadata();
        final ColumnMapping mapping = scan.getColumnMapping();
        final IntHashSet early = scan.earlyColumns();
        final boolean hasFilterLate = lateFilter != null && payloadColumns.size() > 0;
        isCoalescedPhase1 = !hasFilterLate
                || (!isBaseOnlyWindow && !decoder.supportsLazyRemainingBase())
                || lastObservedSelectivityPermille >= PartitionFrameDecoder.DEFAULT_COALESCE_SELECTIVITY_PERMILLE;

        final int tsReaderIdx = tableMeta.getTimestampIndex();
        final int tsColId = tableMeta.getOriginalWriterIndex(tsReaderIdx);
        final int tsColType = tableMeta.getColumnType(tsReaderIdx);

        projectionPairs.reopen();
        projectionPairs.clear();
        remainingPairs.reopen();
        remainingPairs.clear();
        primaryBaseColumns.reopen();
        primaryBaseColumns.clear();
        allBaseColumns.reopen();
        allBaseColumns.clear();
        phase2MissingBaseColumns.reopen();
        phase2MissingBaseColumns.clear();

        final int scanColCount = metadata.getColumnCount();
        primaryColumnToSlot.setAll(scanColCount, -1);
        payloadColumnToSlot.setAll(scanColCount, -1);
        tsSlotInPrimary = -1;

        int primarySlots = 0;
        int tsScanCol = -1;
        final boolean isTsNeededForInterval = intervalLo != Long.MIN_VALUE || intervalHi != Long.MAX_VALUE;
        for (int i = 0; i < scanColCount; i++) {
            final int colId = mapping.getOriginalWriterIndex(i);
            if (colId == tsColId) {
                tsScanCol = i;
            }
            if (early != null && !early.contains(i)) {
                continue;
            }
            if (!isCoalescedPhase1 && payloadColumns.contains(i)) {
                continue;
            }
            final int type = metadata.getColumnType(i);
            final int wireType = ColumnType.tagOf(type) == ColumnType.VARCHAR ? ColumnType.VARCHAR_SLICE : type;
            projectionPairs.add(colId);
            projectionPairs.add(wireType);
            primaryColumnToSlot.setQuick(i, primarySlots);
            if (colId == tsColId) {
                tsSlotInPrimary = primarySlots;
            }
            primarySlots++;
            addUniqueSortedPair(primaryBaseColumns, colId, type);
            addUniqueSortedPair(allBaseColumns, colId, type);
        }
        if (isTsNeededForInterval && tsSlotInPrimary < 0) {
            projectionPairs.add(tsColId);
            projectionPairs.add(tsColType);
            tsSlotInPrimary = primarySlots++;
            if (tsScanCol >= 0) {
                primaryColumnToSlot.setQuick(tsScanCol, tsSlotInPrimary);
            }
        }
        primaryColumnCount = primarySlots;

        int payloadSlots = 0;
        if (!isCoalescedPhase1) {
            for (int i = 0; i < scanColCount; i++) {
                if (!payloadColumns.contains(i) || primaryColumnToSlot.getQuick(i) >= 0) {
                    continue;
                }
                final int colId = mapping.getOriginalWriterIndex(i);
                final int type = metadata.getColumnType(i);
                final int wireType = ColumnType.tagOf(type) == ColumnType.VARCHAR ? ColumnType.VARCHAR_SLICE : type;
                projectionPairs.add(colId);
                projectionPairs.add(wireType);
                remainingPairs.add(colId);
                remainingPairs.add(wireType);
                payloadColumnToSlot.setQuick(i, payloadSlots++);
                addUniqueSortedPair(allBaseColumns, colId, type);
            }
        }

        // Always include designated timestamp (and dedup keys if inexact Delta window) in Phase 1 base views.
        if (!isBaseOnlyWindow || isTsNeededForInterval) {
            addUniqueSortedPair(primaryBaseColumns, tsColId, tsColType);
            addUniqueSortedPair(allBaseColumns, tsColId, tsColType);
        }
        if (!isBaseOnlyWindow) {
            final int keyCount = PartitionFrameState.getDedupKeyCount(state);
            if (keyCount > 0 && !PartitionFrameState.isExactRowCount(state, windowIndex)) {
                for (int k = 0; k < keyCount; k++) {
                    final int kId = PartitionFrameState.getDedupKeyColumnId(state, k);
                    final int kType = PartitionFrameState.getDedupKeyType(state, k);
                    addUniqueSortedPair(primaryBaseColumns, kId, kType);
                    addUniqueSortedPair(allBaseColumns, kId, kType);
                }
            }
        }

        for (long i = 0, n = remainingPairs.size(); i < n; i += 2) {
            final int colId = remainingPairs.get(i);
            final int colType = remainingPairs.get(i + 1);
            if (!hasColumnId(primaryBaseColumns, colId)) {
                addUniqueSortedPair(phase2MissingBaseColumns, colId, colType);
            }
        }
    }

    private boolean decodeNextSubframe() {
        final boolean isBackward = scan.isBackward();
        while (true) {
            releaseCurrentSubframe();
            if (isBackward) {
                if (subLo <= 0) {
                    return false;
                }
                subHi = subLo;
                // subframes start at multiples of their size in either direction, so the first one read may be short
                subLo = (int) ((subHi - 1) / subframeSize * subframeSize);
            } else {
                if (subHi >= logicalRows) {
                    return false;
                }
                subLo = subHi;
                subHi = (int) Math.min(logicalRows, subLo + subframeSize);
            }

            final SubframeLease lease = takeSubframeLease(decoder, currentWindowPin);
            try {
                lease.buffers.reopen();
                lease.resource = decoder.decodeSubframe(lease.buffers, subLo, subHi);
                final long reportedRows = decoder.decodedRowCount(lease.resource);
                final int decodedCount = reportedRows >= 0 ? Math.toIntExact(reportedRows) : (subHi - subLo);
                if (decodedCount == 0) {
                    CairoException.rethrowCleanupFailure(lease.release(null));
                    continue;
                }

                int sLo = 0;
                int sHi = decodedCount;
                if (intervalLo != Long.MIN_VALUE || intervalHi != Long.MAX_VALUE) {
                    long tsAddr = decoder.sourceRowTimestampsAddress(lease.resource);
                    if (tsAddr == 0 && tsSlotInPrimary >= 0) {
                        tsAddr = lease.buffers.getChunkDataPtr(tsSlotInPrimary);
                    }
                    if (tsAddr != 0) {
                        if (intervalLo != Long.MIN_VALUE) {
                            sLo = lowerBound(tsAddr, decodedCount, intervalLo);
                        }
                        if (intervalHi != Long.MAX_VALUE) {
                            sHi = upperBound(tsAddr, decodedCount, intervalHi);
                        }
                    }
                    if (sLo >= sHi) {
                        CairoException.rethrowCleanupFailure(lease.release(null));
                        continue;
                    }
                }

                if (scan.isServingRowIds()) {
                    final long refsAddr = decoder.sourceRowRefsAddress(lease.resource);
                    if (refsAddr == 0) {
                        throw CairoException.critical(0).put("delta subframe decode did not provide source row refs for retained rows");
                    }
                    final DirectLongList ids = lease.acquireEncodedRowIds(decodedCount);
                    final int partIdx = partition.getPartitionIndex();
                    for (int r = 0; r < decodedCount; r++) {
                        ids.add(DeltaLocators.encodeRowId(partIdx, Unsafe.getLong(refsAddr + (long) r * Long.BYTES)));
                    }
                }

                currentSubframeLease = lease;
                beginReadySlice(sLo, sHi);
                return true;
            } catch (Throwable th) {
                CairoException.rethrowCleanupFailure(lease.release(th));
                throw th;
            }
        }
    }

    private @Nullable Throwable endWindow(@Nullable Throwable failure) {
        failure = releasePhase2InFlight(failure);
        failure = releasePrecedingBase(failure);
        if (phase1Plan != 0 && decoder != null) {
            final long p = phase1Plan;
            phase1Plan = 0;
            try {
                decoder.releaseExtentPlan(p);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        if (decoder != null && !isBaseOnlyWindow) {
            try {
                decoder.releaseWindow();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        baseOnlyPrimaryViews.clear();
        baseOnlyPayloadViews.clear();
        baseOnlyPrimaryDictIds.clear();
        baseOnlyPayloadDictIds.clear();
        baseOnlyPhase2Selected = null;
        isBaseOnlySliceReady = false;
        isBaseOnlyDictApplied = false;
        if (dictionaries != null) {
            dictionaries.forget();
        }
        isBaseOnlyWindow = false;
        failure = releaseCurrentSubframe(failure);
        if (currentWindowPin != null) {
            final WindowPin pin = currentWindowPin;
            currentWindowPin = null;
            failure = pin.detachParquetDecoders(failure);
            failure = pin.release(failure);
        }
        if (heldWindowBytes > 0) {
            final long releasedBytes = heldWindowBytes;
            heldWindowBytes = 0;
            scan.leaveRowGroup(releasedBytes);
        }
        if (partition != null) {
            final IoPartition released = partition;
            partition = null;
            try {
                released.release();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        state = 0;
        windowIndex = -1;
        baseRows = 0;
        logicalRows = 0;
        phase = PHASE_IDLE;
        return failure;
    }

    private void finishPrepareAfterPreceding() {
        // Zero-copy base borrowing is safe because WindowPin keeps base buffers alive until all
        // SubframeLeases (and their DecodeResources) are released.
        decoder.setAllowBorrowedBase(true);
        if (decoder.supportsExplicitExtents()) {
            phase1Plan = decoder.planWindowExtentsAdaptive(lastObservedSelectivityPermille);
            isPhase1PlanCoalesced = decoder.isExtentPlanIncludingRemaining(phase1Plan);
            if (decoder.getExtentPlanCount(phase1Plan) > 0) {
                currentWindowPin.phase1Extents = takeExtentReads();
                currentWindowPin.phase1Extents.start(decoder, phase1Plan, scan.getQueue(), tracker);
                phase = PHASE_READ_EXTENTS;
                return;
            }
            // Install even 0-extent plans so native WindowCursor marks phase1_preinstalled = true.
            emptyExternalBuffers.setMemoryTracker(tracker);
            emptyExternalBuffers.reopen();
            emptyExternalBuffers.clear();
            decoder.installExtents(phase1Plan, emptyExternalBuffers);
            decoder.releaseExtentPlan(phase1Plan);
            phase1Plan = 0;
        }
        phase = PHASE_DECODE;
    }

    private void beginReadySlice(int sLo, int sHi) {
        sliceLo = sLo;
        sliceHi = sHi;
        servedInSlice = 0;
        if (metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.DECODE_WINDOWS, 1);
        }
        if (lateFilter != null) {
            final boolean isCollectingLate = !isCoalescedPhase1 && payloadColumns.size() > 0;
            if (isCollectingLate && metrics != null) {
                metrics.addMetric(PlanAnalysis.Metric.LATE_WINDOWS, 1);
            }
            lateFilter.beginWindow(isCollectingLate, sHi - sLo);
        }
    }

    private void materializePhase2Sync(DirectLongList survivors, long remainingBaseViewsAddr, int remainingBaseViewsCount, int remainingBaseLayout) {
        final SubframeLease payLease = takeSubframeLease(decoder, currentWindowPin);
        try {
            payLease.buffers.reopen();
            payLease.resource = decoder.supportsLazyRemainingBase()
                    ? decoder.materializeRemainingWithBase(payLease.buffers, 0, remainingPairs, subLo, subHi,
                    survivors.getAddress(), survivors.size(), false, remainingBaseViewsAddr, remainingBaseViewsCount, remainingBaseLayout)
                    : decoder.materializeRemaining(payLease.buffers, 0, remainingPairs, subLo, subHi,
                    survivors.getAddress(), survivors.size(), false);
            final int observed = decoder.observedSelectivityPermille();
            if (observed >= 0) {
                lastObservedSelectivityPermille = observed;
            }
            currentPayloadLease = payLease;
        } catch (Throwable th) {
            CairoException.rethrowCleanupFailure(payLease.release(th));
            throw th;
        }
    }

    private void publishPrimaryBatch(int count) {
        final boolean isBackward = scan.isBackward();
        final int start = isBackward ? sliceHi - 1 - servedInSlice : sliceLo + servedInSlice;
        final int step = isBackward ? -1 : 1;
        final ColumnMapping mapping = isBaseOnlyWindow ? scan.getColumnMapping() : null;
        final RowGroupBuffers bufs = isBaseOnlyWindow ? null : currentSubframeLease.buffers;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            final int slot = primaryColumnToSlot.getQuick(i);
            final ColumnView view = batch.getColumn(i);
            if (slot < 0) {
                view.ofUnread();
                continue;
            } else if (isBaseOnlyWindow) {
                if (!bindBaseViewByColId(view, baseOnlyPrimaryViews, baseOnlyPrimaryDictIds, mapping.getOriginalWriterIndex(i), i, currentWindowPin)) {
                    view.ofAbsent();
                }
            } else {
                bindDecodedColumn(view, bufs, slot, i, currentSubframeLease);
            }
            view.mapIdentity(start, step);
        }
        if (isBaseOnlyWindow && isBaseOnlyDictApplied && dictionaries != null) {
            dictionaries.setRangeBatch(start - sliceLo, isBackward);
        }
        final DirectLongList idList = !scan.isServingRowIds() ? null
                : isBaseOnlyWindow ? (currentWindowPin != null ? currentWindowPin.baseOnlyRowIds : null)
                  : currentSubframeLease.encodedRowIds;
        final ColumnView idView = bindEncodedRowIdsView(batch, idList, isBaseOnlyWindow ? currentWindowPin : currentSubframeLease);
        if (idView != null) {
            idView.mapIdentity(start, step);
        }
        batch.setRowCount(count);
        servedInSlice += count;
    }

    private void releaseCurrentSubframe() {
        CairoException.rethrowCleanupFailure(releaseCurrentSubframe(null));
    }

    private @Nullable Throwable releaseCurrentSubframe(@Nullable Throwable failure) {
        failure = releasePhase2InFlight(failure);
        if (currentPayloadLease != null) {
            final SubframeLease lease = currentPayloadLease;
            currentPayloadLease = null;
            failure = lease.release(failure);
        }
        if (currentSubframeLease != null) {
            final SubframeLease lease = currentSubframeLease;
            currentSubframeLease = null;
            failure = lease.release(failure);
        }
        isPhase2Started = false;
        isPhase2Ready = false;
        return failure;
    }

    private @Nullable Throwable releasePhase2InFlight(@Nullable Throwable failure) {
        if (phase2Plan != 0 && decoder != null) {
            final long p = phase2Plan;
            phase2Plan = 0;
            try {
                decoder.releaseExtentPlan(p);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        if (phase2ExtentReads != null) {
            final DeltaExtentReads extents = phase2ExtentReads;
            phase2ExtentReads = null;
            failure = recycleExtentReads(extents, failure);
        }
        if (phase2Base != null) {
            final DeltaBaseReader base = phase2Base;
            phase2Base = null;
            failure = recycleBaseReader(base, failure);
        }
        return failure;
    }

    private void releasePrecedingBase() {
        CairoException.rethrowCleanupFailure(releasePrecedingBase(null));
    }

    private @Nullable Throwable releasePrecedingBase(@Nullable Throwable failure) {
        if (precedingBase != null) {
            final DeltaBaseReader base = precedingBase;
            precedingBase = null;
            failure = recycleBaseReader(base, failure);
        }
        precedingWindow = -1;
        return failure;
    }

    private void startPhase2Base(long rowLo, long rowHi, boolean isDictAllowed) {
        phase2Base = takeBaseReader();
        phase2Base.startPhase2(scan, metadata, partition, windowIndex, rowLo, rowHi, phase2MissingBaseColumns,
                Math.toIntExact(baseRows), phase2BaseSurvivors, phase2BaseSurvivorLongs, isDictAllowed, this, tracker);
    }

    private void startPrecedingBase(int prevWindow) {
        precedingWindow = prevWindow;
        final TableReaderMetadata tableMeta = scan.getTableReader().getMetadata();
        final int tsReaderIdx = tableMeta.getTimestampIndex();
        keysOnlyColumns.reopen();
        keysOnlyColumns.clear();
        addUniqueSortedPair(keysOnlyColumns, tableMeta.getOriginalWriterIndex(tsReaderIdx), tableMeta.getColumnType(tsReaderIdx));
        for (int k = 0, n = PartitionFrameState.getDedupKeyCount(state); k < n; k++) {
            addUniqueSortedPair(keysOnlyColumns, PartitionFrameState.getDedupKeyColumnId(state, k), PartitionFrameState.getDedupKeyType(state, k));
        }
        final long prevBaseRows = PartitionFrameState.getBaseRowCount(state, prevWindow);
        if (prevBaseRows == 0) {
            return;
        }
        long prevOffset = 0;
        if (!partition.isParquet()) {
            for (int w = 0; w < prevWindow; w++) {
                prevOffset += PartitionFrameState.getBaseRowCount(state, w);
            }
        }
        precedingBase = takeBaseReader();
        precedingBase.startFull(scan, metadata, partition, prevWindow, prevOffset, prevOffset + prevBaseRows,
                keysOnlyColumns, Math.toIntExact(prevBaseRows), false, this, tracker);
    }

    private long estimateClaimedWindowBytes() {
        if (partition != null && partition.isParquet()) {
            final ParquetMetaFileReader pqMeta = partition.getParquetFile().getMetadata();
            if (windowIndex >= 0 && windowIndex < pqMeta.getRowGroupCount()) {
                long bytes = 0;
                for (long i = 0, n = allBaseColumns.size(); i < n; i += 2) {
                    final int pqCol = DeltaBaseReader.findParquetColumn(pqMeta, allBaseColumns.get(i));
                    if (pqCol >= 0) {
                        final long sz = pqMeta.getChunkSize(windowIndex, pqCol);
                        if (sz > 0) {
                            bytes += sz;
                        }
                    }
                }
                if (bytes > 0) {
                    return bytes;
                }
            }
        }
        return Math.max(64L << 10, Math.min(logicalRows, subframeSize) * estimateWindowRowBytes());
    }

    private long estimateWindowRowBytes() {
        final IntHashSet early = scan.earlyColumns();
        long bytes = 0;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (early == null || early.contains(i)) {
                final int size = ColumnType.sizeOf(metadata.getColumnType(i));
                bytes += size > 0 ? size : VAR_VALUE_BYTES;
            }
        }
        return Math.max(1L, bytes);
    }

    private boolean testBaseOnlyParquetDictionaries(int rowLo, int rowHi) {
        if (dictionaries == null || scan.earlyColumns() != null || currentWindowPin == null
                || currentWindowPin.phase1Base == null || currentWindowPin.phase1Base.getParquetStorage() == null
                || rowLo >= rowHi) {
            return false;
        }
        final ChunkStorage storage = currentWindowPin.phase1Base.getParquetStorage();
        final ParquetPartitionDecoder pqDecoder = storage.getPartitionDecoder();
        if (!pqDecoder.isDecodeProgressSupported()) {
            return false;
        }
        if (baseOnlyDictResolver == null) {
            final IntList scanTypes = new IntList(metadata.getColumnCount());
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                scanTypes.add(metadata.getColumnType(i));
            }
            baseOnlyDictResolver = new ParquetColumnResolver(configuration);
            baseOnlyDictResolver.of(scan.getColumnMapping(), scanTypes, null);
        }
        if (baseOnlyMorselFrame == null) {
            baseOnlyMorselFrame = new MorselFrame(metadata);
        }
        baseOnlyMorselFrame.of(
                pqDecoder,
                windowIndex,
                0,
                Math.toIntExact(baseSliceHi - baseSliceLo),
                Rows.toRowID(partition.getPartitionIndex() + 1, baseRowOffset + baseSliceLo),
                ++baseOnlyDictSerial
        );
        return dictionaries.test(
                baseOnlyDictResolver,
                baseOnlyMorselFrame,
                rowLo,
                rowHi,
                currentWindowPin.phase1Base.getParquetProgress(),
                null
        );
    }

    private long trackerAddress() {
        if (tracker != null) {
            return tracker.nativeAddress();
        }
        if (fallbackTrackerAddr == 0) {
            fallbackTrackerAddr = Unsafe.malloc(Unsafe.MEMORY_TRACKER_BLOCK_SIZE, MemoryTag.NATIVE_TABLE_READER);
            Vect.memset(fallbackTrackerAddr, Unsafe.MEMORY_TRACKER_BLOCK_SIZE, 0);
        }
        return fallbackTrackerAddr;
    }

    private @Nullable Throwable closePools(@Nullable Throwable failure) {
        failure = subframeLeases.release(failure);
        failure = windowPins.release(failure);
        synchronized (poolLock) {
            isClosed = true;
            isPoolOpen = false;
            isPoolMemoryLimited = true;
            poolTracker = null;
            spareNativeWindows.clear();
        }
        failure = drainSpareExtents(failure);
        while (true) {
            final DeltaBaseReader reader = popPooled(spareBaseReaders);
            if (reader == null) {
                return failure;
            }
            try {
                failure = reader.close(failure);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
    }

    private @Nullable Throwable drainSpareExtents(@Nullable Throwable failure) {
        while (true) {
            final DeltaExtentReads ext = popPooled(spareExtents);
            if (ext == null) {
                return failure;
            }
            try {
                failure = ext.letGo(failure);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
    }

    private <T> @Nullable T popPooled(ObjList<T> list) {
        synchronized (poolLock) {
            final int n = list.size();
            if (n == 0) {
                return null;
            }
            final T item = list.getQuick(n - 1);
            list.setPos(n - 1);
            return item;
        }
    }

    private @Nullable Throwable recycleBaseReader(DeltaBaseReader reader, @Nullable Throwable failure) {
        Throwable resetErr = null;
        try {
            resetErr = reader.resetForPool(null);
        } catch (Throwable th) {
            resetErr = th;
        }
        if (resetErr == null) {
            synchronized (poolLock) {
                if (!isClosed && spareBaseReaders.size() < MAX_POOLED_BASE_READERS) {
                    if (!isPoolOpen) {
                        resetErr = reader.closeProgress(null);
                    }
                    if (resetErr == null) {
                        spareBaseReaders.add(reader);
                        return failure;
                    }
                }
            }
        }
        if (resetErr != null) {
            failure = Misc.foldCleanupFailure(failure, resetErr);
        }
        try {
            return reader.close(failure);
        } catch (Throwable th) {
            return Misc.foldCleanupFailure(failure, th);
        }
    }

    private @Nullable Throwable recycleExtentReads(DeltaExtentReads ext, @Nullable Throwable failure) {
        final boolean isReuseCandidate;
        synchronized (poolLock) {
            isReuseCandidate = isPoolOpen && !isClosed && !isPoolMemoryLimited
                    && ext.getMemoryTracker() == poolTracker
                    && spareExtents.size() < MAX_POOLED_EXTENTS;
        }
        if (isReuseCandidate) {
            boolean isReusable = false;
            try {
                isReusable = ext.tryResetForReuse();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            if (isReusable) {
                synchronized (poolLock) {
                    if (isPoolOpen && !isClosed && !isPoolMemoryLimited
                            && ext.getMemoryTracker() == poolTracker
                            && spareExtents.size() < MAX_POOLED_EXTENTS) {
                        spareExtents.add(ext);
                        return failure;
                    }
                }
            }
        }
        try {
            return ext.letGo(failure);
        } catch (Throwable th) {
            return Misc.foldCleanupFailure(failure, th);
        }
    }

    void recycleNativeWindowOwner(DeltaBaseReader.NativeWindowOwner owner) {
        synchronized (poolLock) {
            if (!isClosed && spareNativeWindows.size() < MAX_POOLED_NATIVE_WINDOWS) {
                spareNativeWindows.add(owner);
            }
        }
    }

    private @Nullable Throwable releasePoolsForExecution(@Nullable Throwable failure) {
        failure = subframeLeases.release(failure);
        failure = windowPins.release(failure);
        synchronized (poolLock) {
            isPoolOpen = false;
            isPoolMemoryLimited = true;
            poolTracker = null;
            for (int i = 0, n = spareBaseReaders.size(); i < n; i++) {
                failure = spareBaseReaders.getQuick(i).closeProgress(failure);
            }
        }
        return drainSpareExtents(failure);
    }

    private SubframeLease takeSubframeLease(DecodeResourceReleaser releaser, WindowPin pin) {
        final SubframeLease lease = subframeLeases.take(!isPoolMemoryLimited);
        lease.open(releaser, pin, tracker);
        lease.acquire();
        return lease;
    }

    private WindowPin takeWindowPin() {
        final WindowPin pin = windowPins.take(false);
        pin.open(tracker);
        pin.acquire();
        return pin;
    }

    private DeltaBaseReader takeBaseReader() {
        final DeltaBaseReader reader = popPooled(spareBaseReaders);
        return reader != null ? reader : new DeltaBaseReader(configuration, this);
    }

    private DeltaExtentReads takeExtentReads() {
        final DeltaExtentReads ext = popPooled(spareExtents);
        return ext != null ? ext : new DeltaExtentReads(ff, readWait::wake);
    }

    DeltaBaseReader.NativeWindowOwner takeNativeWindowOwner(
            IoTableReader deltaReader,
            FileReadQueue queue,
            @Nullable MemoryTracker memTracker,
            FileWindow.Listener listener,
            boolean isGapOfRows
    ) {
        DeltaBaseReader.NativeWindowOwner owner = popPooled(spareNativeWindows);
        if (owner == null) {
            owner = new DeltaBaseReader.NativeWindowOwner(this);
        }
        owner.open(memTracker);
        owner.acquire();
        owner.window.of(deltaReader, queue, memTracker, listener, false, 0, 1, isGapOfRows);
        return owner;
    }

    /**
     * Owns one decoded subframe's {@link RowGroupBuffers}, native {@code DecodeResource},
     * optional encoded locator vector, and a pin on its enclosing {@link WindowPin}.
     * Pooled via {@link MorselStoragePool} to avoid per-subframe allocations.
     * Always releases {@code DecodeResource} BEFORE releasing {@link WindowPin}.
     */
    private static final class SubframeLease extends PooledStorage {
        final RowGroupBuffers buffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
        private final IoDeltaMorselSource home;
        @Nullable DirectLongList encodedRowIds;
        private @Nullable DecodeResourceReleaser releaser;
        long resource;
        private @Nullable WindowPin windowPin;

        SubframeLease(IoDeltaMorselSource home) {
            this.home = home;
        }

        DirectLongList acquireEncodedRowIds(int count) {
            if (encodedRowIds == null) {
                encodedRowIds = new DirectLongList(0, MemoryTag.NATIVE_TABLE_READER, true);
            }
            encodedRowIds.setMemoryTracker(tracker);
            encodedRowIds.reopen();
            encodedRowIds.clear();
            encodedRowIds.ensureCapacity(count);
            return encodedRowIds;
        }

        @Override
        public @Nullable Throwable free(@Nullable Throwable failure) {
            return home.subframeLeases.recycle(this, failure);
        }

        @Override
        public long getCapacity() {
            return buffers.getRetainedCapacity(true)
                    + (encodedRowIds != null ? encodedRowIds.getCapacity() * Long.BYTES : 0);
        }

        @Override
        public @Nullable BufferOwner getPages() {
            return windowPin;
        }

        void open(DecodeResourceReleaser releaser, WindowPin windowPin, @Nullable MemoryTracker tracker) {
            resetCopiedBytes();
            this.tracker = tracker;
            this.releaser = releaser;
            this.windowPin = windowPin;
            this.resource = 0;
            this.buffers.setMemoryTracker(tracker);
            if (encodedRowIds != null) {
                encodedRowIds.clear();
            }
            windowPin.retain();
        }

        @Override
        @Nullable Throwable clear(@Nullable Throwable failure) {
            failure = releaseDecodeResourceOnly(failure);
            failure = Misc.freeBestEffort(failure, buffers);
            try {
                buffers.setMemoryTracker(null);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            if (encodedRowIds != null) {
                failure = Misc.freeBestEffort(failure, encodedRowIds);
                try {
                    encodedRowIds.setMemoryTracker(null);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            return releaseWindowPinOnly(failure);
        }

        @Override
        @Nullable Throwable forgetExecution(@Nullable Throwable failure) {
            failure = clear(failure);
            tracker = null;
            return failure;
        }

        @Override
        long getKeptBytes() {
            return getCapacity();
        }

        @Override
        boolean isParkable() {
            return true;
        }

        @Override
        @Nullable Throwable park(@Nullable Throwable failure) {
            failure = releaseDecodeResourceOnly(failure);
            try {
                buffers.reset();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            if (encodedRowIds != null) {
                encodedRowIds.clear();
            }
            return releaseWindowPinOnly(failure);
        }

        private @Nullable Throwable releaseDecodeResourceOnly(@Nullable Throwable failure) {
            final long res = resource;
            final DecodeResourceReleaser rel = releaser;
            resource = 0;
            releaser = null;
            if (res != 0 && rel != null) {
                try {
                    rel.releaseDecodeResource(res);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            return failure;
        }

        private @Nullable Throwable releaseWindowPinOnly(@Nullable Throwable failure) {
            final WindowPin pin = windowPin;
            windowPin = null;
            if (pin != null) {
                failure = pin.release(failure);
            }
            return failure;
        }
    }

    /**
     * Keeps a Delta window's base buffers and zero-copy external Run extents alive until every
     * {@link SubframeLease} (and retained downstream {@link BatchView}) has released its
     * {@code DecodeResource}. Pooled via {@link MorselStoragePool} to avoid per-window allocations.
     */
    private static final class WindowPin extends PooledStorage {
        private final IoDeltaMorselSource home;
        private final ObjList<DeltaBaseReader> phase2Bases = new ObjList<>();
        private final ObjList<DeltaExtentReads> phase2Extents = new ObjList<>();
        private final AtomicLong trackedCapacity = new AtomicLong();
        @Nullable DirectLongList baseOnlyRowIds;
        long dedupSortVersion = ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET;
        @Nullable DeltaBaseReader phase1Base;
        @Nullable DeltaExtentReads phase1Extents;

        WindowPin(IoDeltaMorselSource home) {
            this.home = home;
        }

        DirectLongList acquireBaseOnlyRowIds(int count) {
            if (baseOnlyRowIds == null) {
                baseOnlyRowIds = new DirectLongList(0, MemoryTag.NATIVE_TABLE_READER, true);
            }
            baseOnlyRowIds.setMemoryTracker(tracker);
            baseOnlyRowIds.reopen();
            baseOnlyRowIds.clear();
            baseOnlyRowIds.ensureCapacity(count);
            return baseOnlyRowIds;
        }

        void adoptPhase2Base(DeltaBaseReader base) {
            phase2Bases.add(base);
            refreshCapacity();
        }

        void adoptPhase2Extents(DeltaExtentReads extents) {
            phase2Extents.add(extents);
            refreshCapacity();
        }

        @Nullable Throwable detachParquetDecoders(@Nullable Throwable failure) {
            if (phase1Base != null) {
                failure = phase1Base.detachParquetDecoder(failure);
            }
            for (int i = 0, n = phase2Bases.size(); i < n; i++) {
                failure = phase2Bases.getQuick(i).detachParquetDecoder(failure);
            }
            return failure;
        }

        @Override
        public @Nullable Throwable free(@Nullable Throwable failure) {
            return home.windowPins.recycle(this, failure);
        }

        @Override
        public long getCapacity() {
            return trackedCapacity.get();
        }

        void open(@Nullable MemoryTracker tracker) {
            resetCopiedBytes();
            this.tracker = tracker;
            this.dedupSortVersion = ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET;
            this.trackedCapacity.set(0);
        }

        void refreshCapacity() {
            long total = phase1Extents != null ? phase1Extents.getCapacity() : 0;
            for (int i = 0, n = phase2Extents.size(); i < n; i++) {
                total += phase2Extents.getQuick(i).getCapacity();
            }
            if (phase1Base != null) {
                total += phase1Base.getCapacity();
            }
            for (int i = 0, n = phase2Bases.size(); i < n; i++) {
                total += phase2Bases.getQuick(i).getCapacity();
            }
            if (baseOnlyRowIds != null) {
                total += baseOnlyRowIds.getCapacity() * Long.BYTES;
            }
            trackedCapacity.set(total);
        }

        @Override
        @Nullable Throwable clear(@Nullable Throwable failure) {
            if (phase1Extents != null) {
                final DeltaExtentReads ext = phase1Extents;
                phase1Extents = null;
                failure = home.recycleExtentReads(ext, failure);
            }
            for (int i = 0, n = phase2Extents.size(); i < n; i++) {
                failure = home.recycleExtentReads(phase2Extents.getQuick(i), failure);
            }
            phase2Extents.clear();
            if (phase1Base != null) {
                final DeltaBaseReader base = phase1Base;
                phase1Base = null;
                failure = home.recycleBaseReader(base, failure);
            }
            for (int i = 0, n = phase2Bases.size(); i < n; i++) {
                failure = home.recycleBaseReader(phase2Bases.getQuick(i), failure);
            }
            phase2Bases.clear();
            if (baseOnlyRowIds != null) {
                failure = Misc.freeBestEffort(failure, baseOnlyRowIds);
                try {
                    baseOnlyRowIds.setMemoryTracker(null);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
            dedupSortVersion = ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET;
            trackedCapacity.set(0);
            return failure;
        }

        @Override
        @Nullable Throwable forgetExecution(@Nullable Throwable failure) {
            failure = clear(failure);
            tracker = null;
            return failure;
        }

        @Override
        long getKeptBytes() {
            return 0;
        }

        @Override
        boolean isParkable() {
            return false;
        }

        @Override
        @Nullable Throwable park(@Nullable Throwable failure) {
            return failure;
        }
    }
}
