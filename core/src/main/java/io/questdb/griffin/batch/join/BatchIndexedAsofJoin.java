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

package io.questdb.griffin.batch.join;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.idx.AbstractPostingIndexReader;
import io.questdb.cairo.idx.CoveredValues;
import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.cairo.sql.CoveredColumnDecoder;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchMapping;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeTimeJoins;
import io.questdb.griffin.batch.scan.PostingCursor;
import io.questdb.griffin.engine.functions.constants.ArrayConstant;
import io.questdb.griffin.engine.table.ConcurrentTimeFrameState;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Parallel, zero-lock indexed {@code ASOF} / {@code LT JOIN} operator ({@code ASOF_INDEX} hint)
 * for the batch engine.
 * <p>
 * Executes each master batch in two phases:
 * <ol>
 *     <li><b>Phase A (Index Probe):</b> For each master row, resolves the right symbol index key,
 *         locates the starting right frame via lock-free monotonic timestamp bounds, and walks
 *         backward through per-partition frozen posting indexes, lock-free bitmap snapshots, or
 *         all-NULL partitions. For Parquet partitions, row-group min/max statistics skip
 *         out-of-tolerance frames and avoid decoding timestamps on full-frame matches; when a
 *         covering posting index covers all projected right columns (and timestamp), matched values
 *         are written directly from the sidecar with zero Parquet decodes.</li>
 *     <li><b>Phase B (Batched Column Gather):</b> Groups non-covered matched rows by frame index so
 *         each matched Parquet row group is decoded at most once per batch, appends all fixed- and
 *         variable-size right columns into output buffers, shares a single NULL slot for unmatched
 *         rows, and attaches a {@link BatchMapping} permutation when rows are out of order.</li>
 * </ol>
 */
final class BatchIndexedAsofJoin implements BatchOperator {
    private static final int CIRCUIT_BREAKER_MASK = 63;
    private static final int MATCHED_COVERED = -2;
    private static final int MATCHED_NONE = -1;
    private static final int MAX_SYM_KEY_CACHE_SIZE = 1 << 20;
    private static final int PHASE_GATHER = 2;
    private static final int PHASE_IDLE = 0;
    private static final int PHASE_PROBE = 1;
    private static final int PHASE_THROW_DEFERRED_ERROR = 3;
    private static final int PRED_ERROR = FrameReader.ROW_EVAL_ERROR;
    private static final int SYM_KEY_UNCACHED = Integer.MIN_VALUE;

    private final CoveredValues coveredValues = new CoveredValues();
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private final AsyncQueryErrorState slaveFilterError = new AsyncQueryErrorState();
    private final ColumnView frameColView = new ColumnView();
    private final FrameReader frameReader;
    private final FrameTable frameTable;
    private final boolean hasSlaveFilter;
    private final boolean isLeftNano;
    private final boolean isRightNano;
    private final IntList masterColumns;
    private final PostingCursor postingCursor = new PostingCursor();
    private final IntHashSet primeKeySet = new IntHashSet(16);
    private final IntList rightOutputColumns;
    private final int[] rightOutputTags;
    private final int[] rightOutputTypes;
    private final JoinedColumns slaveColumns;
    private final AsofIndexSpec spec;
    private final IntList symKeyCache = new IntList();
    private final IntHashSet tsColSet = new IntHashSet(1);

    private int batchPrimeKeyCount = -1;
    private int[] batchPrimeKeys = new int[0];
    private @Nullable BitmapBwdProber bitmapProber;
    private @Nullable SymbolTable cachedLeftSymbols;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private int completedRows;
    private @Nullable CairoConfiguration configuration;
    private int denseCount;
    private boolean hasDeferredError;
    private SymbolTableSource input;
    private boolean isTsPoolOpen;
    private int[] matchedDensePos = new int[0];
    private int[] matchedFrame = new int[0];
    private int[] matchedRow = new int[0];
    private @Nullable PlanAnalysis metrics;
    private int[] nonCoveredOrder = new int[0];
    private long openFrameColsDesc;
    private boolean openFrameIsDecided;
    private long openFramePassingBits;
    private int openFrameRowCount;
    private int openPredicateFrame = -1;
    private int phase = PHASE_IDLE;
    private int phaseBCount;
    private boolean phaseBHasUnmatched;
    private int phaseBIndex;
    private long reportedTsDecodes;
    private int resumeRow;
    private @Nullable SymbolTable rightKeyOwnedSymbols;
    private @Nullable StaticSymbolTable rightKeySymbols;
    private @Nullable MemoryTracker tracker;
    private @Nullable PageFrameMemoryPool tsPool;

    BatchIndexedAsofJoin(
            FrameTable frameTable,
            FrameReader frameReader,
            AsofIndexSpec spec,
            IntList masterColumns,
            JoinedColumns slaveColumns
    ) {
        this.frameTable = frameTable;
        this.frameReader = frameReader;
        this.spec = spec;
        this.hasSlaveFilter = spec.hasSlaveFilter();
        this.masterColumns = masterColumns;
        this.slaveColumns = slaveColumns;
        this.isLeftNano = ColumnType.isTimestampNano(spec.leftTimeType());
        this.isRightNano = ColumnType.isTimestampNano(spec.rightTimeType());
        this.rightOutputColumns = spec.rightOutputColumns();
        final int outCount = rightOutputColumns.size();
        this.rightOutputTypes = new int[outCount];
        this.rightOutputTags = new int[outCount];
        final RecordMetadata rightMeta = spec.rightMetadata();
        for (int i = 0; i < outCount; i++) {
            final int type = rightMeta.getColumnType(rightOutputColumns.getQuick(i));
            rightOutputTypes[i] = type;
            rightOutputTags[i] = ColumnType.tagOf(type);
        }
        this.tsColSet.add(spec.rightTimeCol());
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        this.input = input;
        this.circuitBreaker = executionContext.getCircuitBreaker();
        this.tracker = executionContext.getMemoryTracker();
        this.metrics = PlanAnalysis.metricsOf(executionContext);
        this.configuration = executionContext.getCairoEngine().getConfiguration();
        this.cachedLeftSymbols = null;
        this.symKeyCache.clear();
        this.batchPrimeKeyCount = -1;
        this.phase = PHASE_IDLE;
        this.resumeRow = 0;
        this.completedRows = 0;
        this.phaseBCount = 0;
        this.phaseBIndex = 0;
        this.phaseBHasUnmatched = false;
        this.hasDeferredError = false;
        this.denseCount = 0;
        this.openPredicateFrame = -1;
        this.isTsPoolOpen = false;
        this.reportedTsDecodes = 0;
        this.error.clear();
        this.slaveFilterError.clear();
        frameReader.open(open);
        assert !hasSlaveFilter || frameReader.hasFilter() : "expected compiled filter on FrameReader";
        slaveColumns.open(frameReader.getSymbols(), frameReader.getRecords(), input);
        assert !slaveColumns.hasWrappedKeys() : "indexed SYMBOL right key must be static";
        rightKeyOwnedSymbols = frameTable.newSymbolTable(spec.rightKeyScanCol());
        rightKeySymbols = rightKeyOwnedSymbols.getStaticSymbolTable();
        assert rightKeySymbols != null : "indexed SYMBOL column must expose a StaticSymbolTable";
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, tsPool);
        tsPool = null;
        failure = Misc.freeBestEffort(failure, postingCursor);
        failure = Misc.freeBestEffort(failure, frameReader);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public Progress execute(BatchView batch, BatchView output) {
        if (phase == PHASE_THROW_DEFERRED_ERROR) {
            phase = PHASE_IDLE;
            hasDeferredError = false;
            error.throwError();
        }
        final int rowCount = batch.getRowCount();
        final int masterCount = masterColumns.size();
        final int rightOutCount = rightOutputTypes.length;
        if (rowCount == 0) {
            assert phase == PHASE_IDLE;
            publishEmptyBatch(batch, output, masterCount, rightOutCount);
            return Progress.NEED_INPUT;
        }
        if (phase == PHASE_IDLE) {
            ensureBatchScratch(rowCount);
            for (int c = 0; c < rightOutCount; c++) {
                output.getBuffer(masterCount + c, rightOutputTypes[c], rowCount).clear();
            }
            denseCount = 0;
            resumeRow = 0;
            completedRows = rowCount;
            hasDeferredError = false;
            batchPrimeKeyCount = -1;
            phase = PHASE_PROBE;
        }

        frameReader.enterStep();
        try {
            if (frameReader.takeReleased()) {
                if (tsPool != null) {
                    tsPool.releaseDecodedFrameBuffers();
                }
                openPredicateFrame = -1;
            }
            frameTable.ensureIndexStateInitialized();
            final ConcurrentTimeFrameState frames = frameTable.frames();
            final int frameCount = frames.getFrameCount();
            final PageFrameAddressCache addresses = frames.getAddressCache();
            final DirectIntList framePartitions = frames.getFramePartitionIndexes();
            final DirectLongList frameRowCounts = frames.getFrameRowCounts();

            if (phase == PHASE_PROBE) {
                final ColumnView leftTimeCol = batch.getColumn(spec.leftTimeCol());
                final ColumnView leftKeyCol = batch.getColumn(spec.leftKeyCol());
                final ColumnView checkCol = spec.checkColumn() >= 0 ? batch.getColumn(spec.checkColumn()) : null;
                final boolean hasLeftTimeErrors = leftTimeCol.hasRowErrors();
                final boolean hasLeftKeyErrors = leftKeyCol.hasRowErrors();
                final boolean hasCheckErrors = checkCol != null && checkCol.hasRowErrors();

                final SymbolTable batchLeftSymbols = leftKeyCol.getSymbolTable();
                if (batchLeftSymbols != cachedLeftSymbols) {
                    cachedLeftSymbols = batchLeftSymbols;
                    symKeyCache.clear();
                }
                final boolean isLeftStaticSym = batchLeftSymbols instanceof StaticSymbolTable;

                // Phase A: resolve each master row to either MATCHED_COVERED, a non-covered (frame, row), or MATCHED_NONE.
                for (int r = resumeRow; r < rowCount; r++) {
                    resumeRow = r;
                    if ((r & CIRCUIT_BREAKER_MASK) == 0) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                    if (hasLeftTimeErrors) {
                        final long err = leftTimeCol.errorAddress(r);
                        if (err != 0) {
                            BatchOperator.deferRowError(error, r, NativeExpressions.cellError(err));
                            completedRows = r;
                            hasDeferredError = true;
                            break;
                        }
                    }
                    final long leftTs = leftTimeCol.getLayout() == ColumnView.LAYOUT_ABSENT
                            ? Numbers.LONG_NULL
                            : Unsafe.getLong(leftTimeCol.fixedAddress(r, 3));

                    boolean isCheckPassed = true;
                    if (checkCol != null) {
                        if (hasCheckErrors) {
                            final long err = checkCol.errorAddress(r);
                            if (err != 0) {
                                BatchOperator.deferRowError(error, r, NativeExpressions.cellError(err));
                                completedRows = r;
                                hasDeferredError = true;
                                break;
                            }
                        }
                        isCheckPassed = checkCol.getLayout() != ColumnView.LAYOUT_ABSENT
                                && Unsafe.getByte(checkCol.fixedAddress(r, 0)) != 0;
                    }

                    if (hasLeftKeyErrors) {
                        final long err = leftKeyCol.errorAddress(r);
                        if (err != 0) {
                            BatchOperator.deferRowError(error, r, NativeExpressions.cellError(err));
                            completedRows = r;
                            hasDeferredError = true;
                            break;
                        }
                    }

                    if (leftTs == Numbers.LONG_NULL || !isCheckPassed || frameCount == 0) {
                        matchedFrame[r] = MATCHED_NONE;
                        resumeRow = r + 1;
                        continue;
                    }

                    final int slaveIndexKey = resolveSlaveIndexKey(leftKeyCol, batchLeftSymbols, isLeftStaticSym, r);
                    if (slaveIndexKey < 0) {
                        matchedFrame[r] = MATCHED_NONE;
                        resumeRow = r + 1;
                        continue;
                    }

                    final long targetRightTs = computeTargetRightTs(leftTs);
                    final long afterRightTs = computeAfterRightTs(leftTs);
                    if (targetRightTs == Numbers.LONG_NULL || targetRightTs <= afterRightTs) {
                        matchedFrame[r] = MATCHED_NONE;
                        resumeRow = r + 1;
                        continue;
                    }

                    if (!findMatchForRow(
                            r,
                            slaveIndexKey,
                            targetRightTs,
                            afterRightTs,
                            addresses,
                            framePartitions,
                            frameRowCounts,
                            batch,
                            output,
                            masterCount
                    )) {
                        if (r == 0) {
                            slaveFilterError.throwError();
                        }
                        error.copyFrom(slaveFilterError);
                        slaveFilterError.clear();
                        completedRows = r;
                        hasDeferredError = true;
                        break;
                    }
                    resumeRow = r + 1;
                }

                // Transition once from Phase A to Phase B: partition & sort non-covered matched rows by (frame, row).
                int nonCoveredCount = 0;
                boolean hasUnmatched = false;
                for (int r = 0; r < completedRows; r++) {
                    final int mf = matchedFrame[r];
                    if (mf >= 0) {
                        nonCoveredOrder[nonCoveredCount++] = r;
                    } else if (mf == MATCHED_NONE) {
                        hasUnmatched = true;
                    }
                }
                if (nonCoveredCount > 1 && rightOutCount > 0) {
                    sortByMatchedFrameAndRow(nonCoveredOrder, 0, nonCoveredCount - 1);
                }
                phaseBCount = nonCoveredCount;
                phaseBIndex = 0;
                phaseBHasUnmatched = hasUnmatched;
                phase = PHASE_GATHER;
            }

            // Phase B: gather projected right columns once per frame group (resumable at phaseBIndex on QueryPendingException).
            if (phaseBCount > 0) {
                if (rightOutCount > 0) {
                    while (phaseBIndex < phaseBCount) {
                        final int g = phaseBIndex;
                        final int frameIdx = matchedFrame[nonCoveredOrder[g]];
                        int gEnd = g + 1;
                        while (gEnd < phaseBCount && matchedFrame[nonCoveredOrder[gEnd]] == frameIdx) {
                            gEnd++;
                        }
                        frameTable.ensurePartitionOpenedForIndex(framePartitions.get(frameIdx));
                        final long openAddr = frameReader.openFrame(frameIdx);
                        openPredicateFrame = -1;
                        final long colsDesc = Unsafe.getLong(openAddr + NativeTimeJoins.OPEN_FRAME_COLUMNS_OFFSET);
                        for (int c = 0; c < rightOutCount; c++) {
                            final int scanCol = rightOutputColumns.getQuick(c);
                            final ColumnBuffer buf = output.getBuffer(masterCount + c, rightOutputTypes[c], completedRows);
                            frameColView.ofDescriptor(
                                    colsDesc + (long) scanCol * NativeExpressions.COLUMN_DESC_SIZE,
                                    null,
                                    slaveColumns.getSymbolTable(c)
                            );
                            for (int i = g; i < gEnd; i++) {
                                final int localRow = matchedRow[nonCoveredOrder[i]];
                                buf.appendColumn(frameColView, localRow, localRow + 1);
                            }
                        }
                        for (int i = g; i < gEnd; i++) {
                            matchedDensePos[nonCoveredOrder[i]] = denseCount++;
                        }
                        phaseBIndex = gEnd;
                    }
                } else {
                    for (int i = phaseBIndex; i < phaseBCount; i++) {
                        matchedDensePos[nonCoveredOrder[i]] = denseCount++;
                    }
                    phaseBIndex = phaseBCount;
                }
            }

            if (phaseBHasUnmatched && rightOutCount > 0) {
                final int nullDensePos = denseCount++;
                for (int c = 0; c < rightOutCount; c++) {
                    output.getBuffer(masterCount + c, rightOutputTypes[c], completedRows).appendNull();
                }
                for (int r = 0; r < completedRows; r++) {
                    if (matchedFrame[r] == MATCHED_NONE) {
                        matchedDensePos[r] = nullDensePos;
                    }
                }
            }

            BatchMapping mapping = null;
            if (rightOutCount > 0) {
                boolean isIdentity = true;
                for (int r = 0; r < completedRows; r++) {
                    if (matchedDensePos[r] != r) {
                        isIdentity = false;
                        break;
                    }
                }
                if (!isIdentity) {
                    mapping = output.getIntList(0, completedRows);
                    mapping.clear();
                    if (mapping.getCapacity() < completedRows) {
                        mapping.setCapacity(completedRows);
                    }
                    for (int r = 0; r < completedRows; r++) {
                        mapping.add(matchedDensePos[r]);
                    }
                }
                final BufferOwner rightSymbolOwner = frameReader.getSymbolOwner();
                for (int c = 0; c < rightOutCount; c++) {
                    final ColumnView outCol = output.getColumn(masterCount + c);
                    final SymbolTable symTab = slaveColumns.getSymbolTable(c);
                    output.getBuffer(masterCount + c, rightOutputTypes[c], completedRows).publish(outCol, symTab);
                    if (symTab != null) {
                        outCol.setSymbolOwner(rightSymbolOwner);
                    }
                    if (mapping != null && outCol.getLayout() != ColumnView.LAYOUT_ABSENT) {
                        outCol.mapIndexed(mapping);
                    }
                }
            }

            for (int i = 0; i < masterCount; i++) {
                output.getColumn(i).copyFrom(batch.getColumn(masterColumns.getQuick(i)));
            }
            output.setRowCount(completedRows);
            reportTsDecodes();
            final boolean emitThenError = hasDeferredError;
            resumeRow = 0;
            phaseBCount = 0;
            phaseBIndex = 0;
            phaseBHasUnmatched = false;
            phase = emitThenError ? PHASE_THROW_DEFERRED_ERROR : PHASE_IDLE;
            return emitThenError ? Progress.HAVE_MORE_OUTPUT : Progress.NEED_INPUT;
        } finally {
            frameReader.exitStep();
        }
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return masterColumns.size() + slaveColumns.getColumnCount();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        final int masterCount = masterColumns.size();
        return columnIndex < masterCount
                ? input.getSymbolTable(masterColumns.getQuick(columnIndex))
                : slaveColumns.getSymbolTable(columnIndex - masterCount);
    }

    @Override
    public boolean hasSmallSecondInput() {
        return true;
    }

    @Override
    public boolean looksUpFrames() {
        return true;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        final int masterCount = masterColumns.size();
        return columnIndex < masterCount
                ? input.newSymbolTable(masterColumns.getQuick(columnIndex))
                : slaveColumns.newSymbolTable(columnIndex - masterCount);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        reportTsDecodes();
        phase = PHASE_IDLE;
        resumeRow = 0;
        completedRows = 0;
        phaseBCount = 0;
        phaseBIndex = 0;
        phaseBHasUnmatched = false;
        hasDeferredError = false;
        denseCount = 0;
        openPredicateFrame = -1;
        isTsPoolOpen = false;
        reportedTsDecodes = 0;
        cachedLeftSymbols = null;
        symKeyCache.clear();
        batchPrimeKeyCount = -1;
        primeKeySet.clear();
        error.clear();
        slaveFilterError.clear();
        input = null;
        tracker = null;
        metrics = null;
        configuration = null;
        rightKeySymbols = null;
        failure = Misc.freeIfCloseableBestEffort(failure, rightKeyOwnedSymbols);
        rightKeyOwnedSymbols = null;
        failure = Misc.freeBestEffort(failure, postingCursor);
        frameReader.attachExtraPool(null);
        if (tsPool != null) {
            try {
                tsPool.clear();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        failure = slaveColumns.release(failure);
        return frameReader.release(failure);
    }

    @Override
    public BatchTraits traits() {
        return BatchAsofJoin.TRAITS;
    }

    private static int binarySearchLastLe(long tsAddr, int rowCount, long targetTs) {
        if (rowCount <= 0 || Unsafe.getLong(tsAddr) > targetTs) {
            return -1;
        }
        int lo = 0;
        int hi = rowCount - 1;
        while (lo < hi) {
            final int mid = (lo + hi + 1) >>> 1;
            if (Unsafe.getLong(tsAddr + (long) mid * Long.BYTES) <= targetTs) {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        return lo;
    }

    /**
     * Computes exact clamped signed 128-bit {@code (a * 1000L) - sub1 - sub2} where {@code sub1 >= 0}
     * and {@code sub2 >= 0}, clamped to {@code [Long.MIN_VALUE, Long.MAX_VALUE]}.
     */
    private static long mul1000Sub2Clamped(long a, long sub1, long sub2) {
        long lo = a * 1000L;
        long hi = Math.multiplyHigh(a, 1000L);
        if (sub1 > 0) {
            if (Long.compareUnsigned(lo, sub1) < 0) {
                hi--;
            }
            lo -= sub1;
        }
        if (sub2 > 0) {
            if (Long.compareUnsigned(lo, sub2) < 0) {
                hi--;
            }
            lo -= sub2;
        }
        final long sign = lo >> 63;
        if (hi > sign) {
            return Long.MAX_VALUE;
        }
        if (hi < sign) {
            return Long.MIN_VALUE;
        }
        return lo;
    }

    private static int toSymbolKey(int indexKey) {
        return indexKey == 0 ? SymbolTable.VALUE_IS_NULL : indexKey - 1;
    }

    private void appendCoveredRow(BatchView output, int masterCount, int expectedRows, CoveringRowCursor cursor, int slaveIndexKey) {
        final int[] coveringMapping = spec.outputCoveringMapping();
        assert coveringMapping != null;
        final int symbolKey = toSymbolKey(slaveIndexKey);
        for (int c = 0, n = coveringMapping.length; c < n; c++) {
            final ColumnBuffer buf = output.getBuffer(masterCount + c, rightOutputTypes[c], expectedRows);
            final int include = coveringMapping[c];
            final int type = rightOutputTypes[c];
            if (include == -1) {
                buf.appendSymbolKey(symbolKey);
            } else if (ColumnType.isArray(type)) {
                cursor.positionInRun(0);
                final ArrayView val = cursor.getCoveredArray(include, type);
                buf.appendArray(val == null ? ArrayConstant.NULL : val);
            } else if (ColumnType.isVarSize(type)) {
                cursor.locateTexts(include, 0, 1, coveredValues);
                buf.appendTexts(coveredValues, true);
            } else {
                final long addr = buf.appendFixedRows(1);
                cursor.positionInRun(0);
                if (!CoveredColumnDecoder.writeFixedWidthCovered(addr, 0, rightOutputTags[c], cursor, include)) {
                    throw CairoException.critical(0).put("unsupported fixed-width covered type: ").put(ColumnType.nameOf(type));
                }
            }
        }
    }

    /**
     * Strict lower bound in right timestamp units: a right row passes tolerance iff
     * {@code slaveTs > afterRightTs}. Returns {@link Long#MIN_VALUE} when every non-NULL right
     * timestamp passes.
     */
    private long computeAfterRightTs(long leftTs) {
        final long tolerance = spec.tolerance();
        if (tolerance == Numbers.LONG_NULL) {
            return Long.MIN_VALUE;
        }
        if (!isLeftNano && isRightNano) {
            // Left is micro, right is nano (finer unit = nano, tolerance is in nano).
            // Need slaveNs >= leftUs * 1000 - tolerance  <=>  slaveNs > leftUs * 1000 - tolerance - 1.
            return mul1000Sub2Clamped(leftTs, tolerance, 1L);
        }
        if (isLeftNano && !isRightNano) {
            // Left is nano, right is micro (finer unit = nano, tolerance is in nano).
            // Need slaveUs * 1000 >= leftNs - tolerance  <=>  slaveUs > floor((leftNs - tolerance - 1) / 1000).
            // Split into quotient and non-negative remainder to compute exact 128-bit floor division without 64-bit underflow.
            final long q1 = Math.floorDiv(leftTs, 1000L);
            final long r1 = Math.floorMod(leftTs, 1000L);
            final long q2 = Math.floorDiv(tolerance, 1000L);
            final long r2 = Math.floorMod(tolerance, 1000L);
            return (q1 - q2) + (r1 <= r2 ? -1L : 0L);
        }
        // Same unit (both micro or both nano).
        if (leftTs <= Long.MIN_VALUE + tolerance) {
            return Long.MIN_VALUE;
        }
        return leftTs - tolerance - 1L;
    }

    /**
     * Inclusive upper bound in right timestamp units: a right row is eligible iff
     * {@code slaveTs <= targetRightTs}. Returns {@link Numbers#LONG_NULL} when no non-NULL right
     * timestamp can satisfy the join condition.
     */
    private long computeTargetRightTs(long leftTs) {
        final boolean isLt = spec.isLt();
        if (!isLeftNano && isRightNano) {
            return mul1000Sub2Clamped(leftTs, isLt ? 1L : 0L, 0L);
        }
        if (isLeftNano && !isRightNano) {
            if (!isLt) {
                return Math.floorDiv(leftTs, 1000L);
            }
            // leftTs > Long.MIN_VALUE is guaranteed here (NULL checked by caller).
            return Math.floorDiv(leftTs - 1L, 1000L);
        }
        return isLt ? leftTs - 1L : leftTs;
    }

    private void ensureBatchScratch(int rowCount) {
        if (matchedFrame.length < rowCount) {
            final int newCap = Math.max(rowCount, Math.max(64, matchedFrame.length << 1));
            matchedFrame = new int[newCap];
            matchedRow = new int[newCap];
            matchedDensePos = new int[newCap];
            nonCoveredOrder = new int[newCap];
        }
    }

    private BitmapBwdProber ensureBitmapProber() {
        if (bitmapProber == null) {
            assert configuration != null;
            bitmapProber = new BitmapBwdProber(configuration);
        }
        return bitmapProber;
    }

    private PageFrameMemoryPool ensureTsPool(PageFrameAddressCache addresses) {
        if (tsPool == null) {
            assert configuration != null;
            tsPool = new PageFrameMemoryPool(configuration);
            tsPool.releaseUnreadFrames();
        }
        if (!isTsPoolOpen) {
            tsPool.setMemoryTracker(tracker);
            tsPool.of(addresses, ParquetDecodeHint.SCATTERED, tsColSet);
            if (frameReader.isLimited()) {
                tsPool.setParquetDecodeHint(ParquetDecodeHint.SCATTERED, 0);
            }
            frameReader.attachExtraPool(tsPool);
            isTsPoolOpen = true;
            reportedTsDecodes = 0;
        }
        return tsPool;
    }

    /**
     * Evaluates the optional right-side residual predicate on candidate row {@code (frameIdx, localRow)}.
     * Returns {@code 1} if the row passes, {@code 0} if it fails, {@code -1} if Parquet dictionary
     * filtering eliminated the entire frame so the caller can skip the rest of {@code frameIdx}, or
     * {@link #PRED_ERROR} if a cell error was recorded in {@link #slaveFilterError}.
     */
    private int evaluateSlavePredicate(int frameIdx, int localRow) {
        assert hasSlaveFilter;
        if (openPredicateFrame != frameIdx) {
            final long openAddr = frameReader.openFrame(frameIdx);
            openFrameRowCount = Unsafe.getInt(openAddr + NativeTimeJoins.OPEN_FRAME_ROWS_OFFSET);
            openFrameColsDesc = Unsafe.getLong(openAddr + NativeTimeJoins.OPEN_FRAME_COLUMNS_OFFSET);
            openFramePassingBits = Unsafe.getLong(openAddr + NativeTimeJoins.OPEN_FRAME_PASSING_OFFSET);
            openFrameIsDecided = Unsafe.getLong(openAddr + NativeTimeJoins.OPEN_FRAME_IS_DECIDED_OFFSET) != 0;
            openPredicateFrame = frameIdx;
        }
        if (openFrameRowCount == 0) {
            return -1;
        }
        if (openFramePassingBits != 0) {
            final long word = Unsafe.getLong(openFramePassingBits + ((long) (localRow >>> 6) << 3));
            if ((word & (1L << (localRow & 63))) == 0) {
                return 0;
            }
            if (openFrameIsDecided) {
                return 1;
            }
        }
        return frameReader.evaluateOpenFrameRow(openFrameColsDesc, localRow, slaveFilterError);
    }

    private boolean findMatchForRow(
            int masterRow,
            int slaveIndexKey,
            long targetRightTs,
            long afterRightTs,
            PageFrameAddressCache addresses,
            DirectIntList framePartitions,
            DirectLongList frameRowCounts,
            BatchView batch,
            BatchView output,
            int masterCount
    ) {
        // Step 1: find the latest frame whose first row is <= targetRightTs.
        int startFrame;
        while (true) {
            final int found = frameTable.findIndexFrame(targetRightTs);
            if (found == FrameTable.FRAME_NOWHERE) {
                matchedFrame[masterRow] = MATCHED_NONE;
                return true;
            }
            if (found >= 0) {
                startFrame = found;
                break;
            }
            probeFrameTimeBounds(~found, addresses, framePartitions, frameRowCounts);
        }

        // Step 2: compute rowMax in startFrame without unnecessary Parquet decoding.
        int rowMax = -1;
        boolean isStartCoveringBoundary = false;
        while (startFrame >= 0) {
            if (frameTable.getIndexFrameState(startFrame) == FrameTable.FRAME_EMPTY) {
                startFrame--;
                continue;
            }
            if (frameTable.getIndexFrameLastTime(startFrame) <= afterRightTs) {
                matchedFrame[masterRow] = MATCHED_NONE;
                return true;
            }
            final int pIdx = framePartitions.get(startFrame);
            final boolean isCustom = addresses.getPartitionFrameState(startFrame) != 0 || !addresses.isFrameRowCountExact(startFrame);
            final int declaredRows = (int) frameRowCounts.get(startFrame);
            if (!isCustom && declaredRows <= 0) {
                frameTable.markIndexFrameEmpty(startFrame);
                startFrame--;
                continue;
            }
            final long startLast = frameTable.getIndexFrameLastTime(startFrame);
            if (!isCustom && startLast <= targetRightTs) {
                rowMax = declaredRows - 1;
                break;
            }
            // Zero-Parquet-decode boundary fast path: when startFrame is a Parquet frame covered by a
            // posting index that also covers the timestamp column (and has no slave filter), find the
            // newest matching row <= targetRightTs directly via binary search on the covering cursor.
            if (!isCustom
                    && !hasSlaveFilter
                    && spec.outputCoveringMapping() != null
                    && spec.tsCoverInclude() >= 0
                    && addresses.getFrameFormat(startFrame) == PartitionFormat.PARQUET) {
                final int kind = ensurePartitionIndex(pIdx, spec.rightKeyTableCol(), spec.requiredIncludes(), batch);
                if (kind == FrameTable.INDEX_POSTING && frameTable.isPartitionCovered(pIdx)) {
                    rowMax = declaredRows - 1;
                    isStartCoveringBoundary = true;
                    break;
                }
            }
            frameTable.ensurePartitionOpenedForIndex(pIdx);
            final int actualRows;
            final long tsAddr;
            if (isCustom) {
                final long openAddr = frameReader.openFrame(startFrame);
                openPredicateFrame = -1;
                actualRows = Unsafe.getInt(openAddr + NativeTimeJoins.OPEN_FRAME_ROWS_OFFSET);
                if (actualRows <= 0) {
                    frameTable.markIndexFrameEmpty(startFrame);
                    startFrame--;
                    continue;
                }
                final long colsDesc = Unsafe.getLong(openAddr + NativeTimeJoins.OPEN_FRAME_COLUMNS_OFFSET);
                tsAddr = Unsafe.getLong(colsDesc + (long) spec.rightTimeCol() * NativeExpressions.COLUMN_DESC_SIZE + NativeExpressions.COLUMN_DESC_DATA_OFFSET);
            } else {
                actualRows = declaredRows;
                tsAddr = getTimestampColumnAddress(startFrame, addresses);
            }
            if (tsAddr == 0) {
                startFrame--;
                continue;
            }
            final long firstTs = Unsafe.getLong(tsAddr);
            final long lastTs = Unsafe.getLong(tsAddr + (long) (actualRows - 1) * Long.BYTES);
            frameTable.learnIndexFrameBounds(startFrame, firstTs, lastTs);
            if (lastTs <= afterRightTs) {
                matchedFrame[masterRow] = MATCHED_NONE;
                return true;
            }
            rowMax = binarySearchLastLe(tsAddr, actualRows, targetRightTs);
            if (rowMax >= 0) {
                break;
            }
            startFrame--;
        }

        if (startFrame < 0) {
            matchedFrame[masterRow] = MATCHED_NONE;
            return true;
        }

        // Step 3: walk backward from startFrame using per-partition backward indexes.
        final int rightKeyTableCol = spec.rightKeyTableCol();
        final int[] requiredIncludes = spec.requiredIncludes();
        final boolean hasCoveringSpec = spec.outputCoveringMapping() != null;
        final int tsCoverInclude = spec.tsCoverInclude();
        final int slaveSymbolKey = toSymbolKey(slaveIndexKey);
        final int expectedRows = matchedFrame.length;

        for (int cur = startFrame; cur >= 0; cur--) {
            if (cur != startFrame) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            if (frameTable.getIndexFrameState(cur) == FrameTable.FRAME_EMPTY) {
                continue;
            }
            final long curLastTime = frameTable.getIndexFrameLastTime(cur);
            if (curLastTime <= afterRightTs) {
                matchedFrame[masterRow] = MATCHED_NONE;
                return true;
            }
            final int pIdx = framePartitions.get(cur);
            final boolean isCustom = addresses.getPartitionFrameState(cur) != 0 || !addresses.isFrameRowCountExact(cur);
            final int kind;
            if (isCustom) {
                frameTable.ensurePartitionOpenedForIndex(pIdx);
                kind = FrameTable.INDEX_FALLBACK_SCAN;
            } else {
                kind = ensurePartitionIndex(pIdx, rightKeyTableCol, requiredIncludes, batch);
            }
            final int curRows = (int) frameRowCounts.get(cur);
            if (!isCustom && curRows <= 0) {
                continue;
            }
            final int hiRow = cur == startFrame ? rowMax : curRows - 1;
            final boolean isFrameUpperSafe = cur < startFrame || curLastTime <= targetRightTs;
            final boolean isFrameLowerSafe = afterRightTs == Long.MIN_VALUE || frameTable.getIndexFrameFirstTime(cur) > afterRightTs;

            switch (kind) {
                case FrameTable.INDEX_POSTING -> {
                    final AbstractPostingIndexReader posting = frameTable.getBwdPostingReader(pIdx);
                    final boolean isPartCovered = hasCoveringSpec && frameTable.isPartitionCovered(pIdx);
                    final int[] probeIncludes = isPartCovered ? requiredIncludes : null;
                    final long indexLo = addresses.getIndexRowLo(cur);
                    final long columnTop = posting.getColumnTop();

                    if (cur == startFrame && isStartCoveringBoundary && isPartCovered && tsCoverInclude >= 0) {
                        final int res = probeCoveredBoundaryFrame(
                                masterRow,
                                cur,
                                hiRow,
                                posting,
                                slaveIndexKey,
                                indexLo,
                                columnTop,
                                probeIncludes,
                                tsCoverInclude,
                                targetRightTs,
                                afterRightTs,
                                addresses,
                                output,
                                masterCount,
                                expectedRows
                        );
                        if (res == 1) {
                            return true;
                        }
                        if (res == -1) {
                            matchedFrame[masterRow] = MATCHED_NONE;
                            return true;
                        }
                        continue;
                    }

                    long currentHi = indexLo + hiRow;
                    while (currentHi >= indexLo) {
                        final int localRow = postingCursor.readLast(posting, slaveIndexKey, indexLo, currentHi, probeIncludes);
                        if (localRow < 0) {
                            break;
                        }
                        final long hitIndexRow = indexLo + localRow;
                        final boolean isRowCovered = isPartCovered && !(slaveIndexKey == 0 && hitIndexRow < columnTop);
                        if (!isFrameLowerSafe || !isFrameUpperSafe) {
                            final long slaveTs = isRowCovered && tsCoverInclude >= 0
                                    ? postingCursor.current().getCoveredLong(tsCoverInclude)
                                    : readTimestampAt(cur, localRow, addresses);
                            if (slaveTs <= afterRightTs) {
                                matchedFrame[masterRow] = MATCHED_NONE;
                                return true;
                            }
                            if (slaveTs > targetRightTs) {
                                currentHi = hitIndexRow - 1L;
                                continue;
                            }
                        }
                        if (hasSlaveFilter) {
                            final int pred = evaluateSlavePredicate(cur, localRow);
                            if (pred == PRED_ERROR) {
                                return false;
                            }
                            if (pred < 0) {
                                break;
                            }
                            if (pred == 0) {
                                currentHi = hitIndexRow - 1L;
                                continue;
                            }
                        }
                        if (isRowCovered) {
                            final int densePos = denseCount++;
                            appendCoveredRow(output, masterCount, expectedRows, postingCursor.current(), slaveIndexKey);
                            matchedFrame[masterRow] = MATCHED_COVERED;
                            matchedDensePos[masterRow] = densePos;
                        } else {
                            matchedFrame[masterRow] = cur;
                            matchedRow[masterRow] = localRow;
                        }
                        return true;
                    }
                }
                case FrameTable.INDEX_BITMAP -> {
                    final BitmapBwdProber prober = ensureBitmapProber();
                    final int slot = pIdx * FrameTable.BITMAP_SNAPSHOT_SIZE;
                    final long indexLo = addresses.getIndexRowLo(cur);
                    long currentHi = indexLo + hiRow;
                    while (currentHi >= indexLo) {
                        final int localRow = prober.probeLast(frameTable.getBwdBitmapSnapshots(), slot, slaveIndexKey, indexLo, currentHi);
                        if (localRow < 0) {
                            break;
                        }
                        if (!isFrameLowerSafe || !isFrameUpperSafe) {
                            final long slaveTs = readTimestampAt(cur, localRow, addresses);
                            if (slaveTs <= afterRightTs) {
                                matchedFrame[masterRow] = MATCHED_NONE;
                                return true;
                            }
                            if (slaveTs > targetRightTs) {
                                currentHi = indexLo + localRow - 1L;
                                continue;
                            }
                        }
                        if (hasSlaveFilter) {
                            final int pred = evaluateSlavePredicate(cur, localRow);
                            if (pred == PRED_ERROR) {
                                return false;
                            }
                            if (pred < 0) {
                                break;
                            }
                            if (pred == 0) {
                                currentHi = indexLo + localRow - 1L;
                                continue;
                            }
                        }
                        matchedFrame[masterRow] = cur;
                        matchedRow[masterRow] = localRow;
                        return true;
                    }
                }
                case FrameTable.INDEX_ALL_NULL -> {
                    if (slaveIndexKey != 0) {
                        continue;
                    }
                    for (int localRow = hiRow; localRow >= 0; localRow--) {
                        if (!isFrameLowerSafe || !isFrameUpperSafe) {
                            final long slaveTs = readTimestampAt(cur, localRow, addresses);
                            if (slaveTs <= afterRightTs) {
                                matchedFrame[masterRow] = MATCHED_NONE;
                                return true;
                            }
                            if (slaveTs > targetRightTs) {
                                continue;
                            }
                        }
                        if (hasSlaveFilter) {
                            final int pred = evaluateSlavePredicate(cur, localRow);
                            if (pred == PRED_ERROR) {
                                return false;
                            }
                            if (pred < 0) {
                                break;
                            }
                            if (pred == 0) {
                                continue;
                            }
                        }
                        matchedFrame[masterRow] = cur;
                        matchedRow[masterRow] = localRow;
                        return true;
                    }
                }
                default -> {
                    // INDEX_FALLBACK_SCAN: lead pseudo-partition, custom/delta-residual frame, or unindexed partition.
                    final long openAddr = frameReader.openFrame(cur);
                    openPredicateFrame = cur;
                    openFrameRowCount = Unsafe.getInt(openAddr + NativeTimeJoins.OPEN_FRAME_ROWS_OFFSET);
                    openFrameColsDesc = Unsafe.getLong(openAddr + NativeTimeJoins.OPEN_FRAME_COLUMNS_OFFSET);
                    openFramePassingBits = Unsafe.getLong(openAddr + NativeTimeJoins.OPEN_FRAME_PASSING_OFFSET);
                    openFrameIsDecided = Unsafe.getLong(openAddr + NativeTimeJoins.OPEN_FRAME_IS_DECIDED_OFFSET) != 0;
                    if (openFrameRowCount <= 0) {
                        continue;
                    }
                    final int scanHi = cur == startFrame ? Math.min(rowMax, openFrameRowCount - 1) : openFrameRowCount - 1;
                    final long tsColDesc = openFrameColsDesc + (long) spec.rightTimeCol() * NativeExpressions.COLUMN_DESC_SIZE;
                    final long keyColDesc = openFrameColsDesc + (long) spec.rightKeyScanCol() * NativeExpressions.COLUMN_DESC_SIZE;
                    final long tsAddr = Unsafe.getLong(tsColDesc + NativeExpressions.COLUMN_DESC_DATA_OFFSET);
                    final int keyLayout = Unsafe.getInt(keyColDesc + NativeExpressions.COLUMN_DESC_LAYOUT_OFFSET);
                    final long keyAddr = Unsafe.getLong(keyColDesc + NativeExpressions.COLUMN_DESC_DATA_OFFSET);
                    if (keyLayout == ColumnView.LAYOUT_ABSENT && slaveSymbolKey != SymbolTable.VALUE_IS_NULL) {
                        continue;
                    }
                    for (int localRow = scanHi; localRow >= 0; localRow--) {
                        if (tsAddr != 0) {
                            final long slaveTs = Unsafe.getLong(tsAddr + (long) localRow * Long.BYTES);
                            if (slaveTs <= afterRightTs) {
                                matchedFrame[masterRow] = MATCHED_NONE;
                                return true;
                            }
                            if (slaveTs > targetRightTs) {
                                continue;
                            }
                        }
                        final int rowKey = keyLayout == ColumnView.LAYOUT_ABSENT
                                ? SymbolTable.VALUE_IS_NULL
                                : Unsafe.getInt(keyAddr + ((long) localRow << 2));
                        if (rowKey != slaveSymbolKey) {
                            continue;
                        }
                        if (hasSlaveFilter) {
                            final int pred = evaluateSlavePredicate(cur, localRow);
                            if (pred == PRED_ERROR) {
                                return false;
                            }
                            if (pred < 0) {
                                break;
                            }
                            if (pred == 0) {
                                continue;
                            }
                        }
                        matchedFrame[masterRow] = cur;
                        matchedRow[masterRow] = localRow;
                        return true;
                    }
                }
            }
        }
        matchedFrame[masterRow] = MATCHED_NONE;
        return true;
    }

    private long getTimestampColumnAddress(int frameIndex, PageFrameAddressCache addresses) {
        final int tsCol = spec.rightTimeCol();
        if (addresses.getFrameFormat(frameIndex) == PartitionFormat.NATIVE) {
            return addresses.getPageAddresses().get(addresses.toColumnOffset(frameIndex) + tsCol);
        }
        final PageFrameMemory mem = ensureTsPool(addresses).navigateTo(frameIndex, tsColSet);
        reportTsDecodes();
        return mem.getPageAddress(tsCol);
    }

    /**
     * Zero-Parquet-decode search on a boundary Parquet row group backed by a covering posting index
     * that includes the timestamp column. Returns {@code 1} if a match was found and recorded,
     * {@code -1} if tolerance was exceeded (stop searching older frames), or {@code 0} if no row
     * of {@code slaveIndexKey} in this frame is {@code <= targetRightTs} (continue to older frames).
     */
    private int probeCoveredBoundaryFrame(
            int masterRow,
            int cur,
            int hiRow,
            AbstractPostingIndexReader posting,
            int slaveIndexKey,
            long indexLo,
            long columnTop,
            int[] probeIncludes,
            int tsCoverInclude,
            long targetRightTs,
            long afterRightTs,
            PageFrameAddressCache addresses,
            BatchView output,
            int masterCount,
            int expectedRows
    ) {
        final int firstHit = postingCursor.readLast(posting, slaveIndexKey, indexLo, indexLo + hiRow, probeIncludes);
        if (firstHit < 0) {
            return 0;
        }
        final boolean firstImplicitNull = slaveIndexKey == 0 && indexLo + firstHit < columnTop;
        final long firstTs = firstImplicitNull
                ? readTimestampAt(cur, firstHit, addresses)
                : postingCursor.current().getCoveredLong(tsCoverInclude);
        if (firstTs <= targetRightTs) {
            if (firstTs <= afterRightTs) {
                return -1;
            }
            if (!firstImplicitNull) {
                final int densePos = denseCount++;
                appendCoveredRow(output, masterCount, expectedRows, postingCursor.current(), slaveIndexKey);
                matchedFrame[masterRow] = MATCHED_COVERED;
                matchedDensePos[masterRow] = densePos;
            } else {
                matchedFrame[masterRow] = cur;
                matchedRow[masterRow] = firstHit;
            }
            return 1;
        }

        // Binary search [0, firstHit - 1] for the newest row of slaveIndexKey with ts <= targetRightTs.
        int lo = 0;
        int up = firstHit - 1;
        int bestRow = -1;
        long bestTs = Numbers.LONG_NULL;
        while (lo <= up) {
            final int mid = (lo + up) >>> 1;
            final int hitOff = postingCursor.readLast(posting, slaveIndexKey, indexLo + lo, indexLo + mid, probeIncludes);
            if (hitOff < 0) {
                lo = mid + 1;
            } else {
                final int actualRow = lo + hitOff;
                final boolean hitImplicitNull = slaveIndexKey == 0 && indexLo + actualRow < columnTop;
                final long ts = hitImplicitNull
                        ? readTimestampAt(cur, actualRow, addresses)
                        : postingCursor.current().getCoveredLong(tsCoverInclude);
                if (ts <= targetRightTs) {
                    bestRow = actualRow;
                    bestTs = ts;
                    lo = mid + 1;
                } else {
                    up = actualRow - 1;
                }
            }
        }
        if (bestRow < 0) {
            return 0;
        }
        if (bestTs <= afterRightTs) {
            return -1;
        }
        final boolean bestImplicitNull = slaveIndexKey == 0 && indexLo + bestRow < columnTop;
        if (!bestImplicitNull) {
            final int verify = postingCursor.readLast(posting, slaveIndexKey, indexLo + bestRow, indexLo + bestRow, probeIncludes);
            assert verify == 0 : "expected matched covered row at exact offset";
            final int densePos = denseCount++;
            appendCoveredRow(output, masterCount, expectedRows, postingCursor.current(), slaveIndexKey);
            matchedFrame[masterRow] = MATCHED_COVERED;
            matchedDensePos[masterRow] = densePos;
        } else {
            matchedFrame[masterRow] = cur;
            matchedRow[masterRow] = bestRow;
        }
        return 1;
    }

    private void probeFrameTimeBounds(
            int frameIndex,
            PageFrameAddressCache addresses,
            DirectIntList framePartitions,
            DirectLongList frameRowCounts
    ) {
        final int pIdx = framePartitions.get(frameIndex);
        frameTable.ensurePartitionOpenedForIndex(pIdx);
        final boolean isCustom = addresses.getPartitionFrameState(frameIndex) != 0 || !addresses.isFrameRowCountExact(frameIndex);
        final int rowCount;
        final long tsAddr;
        if (isCustom) {
            final long openAddr = frameReader.openFrame(frameIndex);
            openPredicateFrame = -1;
            rowCount = Unsafe.getInt(openAddr + NativeTimeJoins.OPEN_FRAME_ROWS_OFFSET);
            if (rowCount <= 0) {
                frameTable.markIndexFrameEmpty(frameIndex);
                return;
            }
            final long colsDesc = Unsafe.getLong(openAddr + NativeTimeJoins.OPEN_FRAME_COLUMNS_OFFSET);
            tsAddr = Unsafe.getLong(colsDesc + (long) spec.rightTimeCol() * NativeExpressions.COLUMN_DESC_SIZE + NativeExpressions.COLUMN_DESC_DATA_OFFSET);
        } else {
            rowCount = (int) frameRowCounts.get(frameIndex);
            if (rowCount <= 0) {
                frameTable.markIndexFrameEmpty(frameIndex);
                return;
            }
            tsAddr = getTimestampColumnAddress(frameIndex, addresses);
        }
        if (tsAddr == 0) {
            frameTable.markIndexFrameEmpty(frameIndex);
            return;
        }
        final long firstTs = Unsafe.getLong(tsAddr);
        final long lastTs = Unsafe.getLong(tsAddr + (long) (rowCount - 1) * Long.BYTES);
        frameTable.learnIndexFrameBounds(frameIndex, firstTs, lastTs);
    }

    private void publishEmptyBatch(BatchView batch, BatchView output, int masterCount, int rightOutCount) {
        for (int i = 0; i < masterCount; i++) {
            output.getColumn(i).copyFrom(batch.getColumn(masterColumns.getQuick(i)));
        }
        final BufferOwner rightSymbolOwner = frameReader.getSymbolOwner();
        for (int c = 0; c < rightOutCount; c++) {
            final ColumnView outCol = output.getColumn(masterCount + c);
            outCol.ofAbsent();
            final SymbolTable symTab = slaveColumns.getSymbolTable(c);
            if (symTab != null) {
                outCol.setSymbolTable(symTab);
                outCol.setSymbolOwner(rightSymbolOwner);
            }
        }
        output.setRowCount(0);
    }

    private long readTimestampAt(int frameIndex, int localRow, PageFrameAddressCache addresses) {
        final long tsAddr = getTimestampColumnAddress(frameIndex, addresses);
        return tsAddr != 0 ? Unsafe.getLong(tsAddr + (long) localRow * Long.BYTES) : Numbers.LONG_NULL;
    }

    private void reportTsDecodes() {
        if (metrics != null && tsPool != null) {
            final long decodes = tsPool.getDecodeCount();
            if (decodes > reportedTsDecodes) {
                metrics.addMetric(PlanAnalysis.Metric.FRAME_DECODES, decodes - reportedTsDecodes);
                reportedTsDecodes = decodes;
            }
        }
    }

    private int resolveSlaveIndexKey(ColumnView leftKeyCol, @Nullable SymbolTable leftSymbols, boolean isLeftStaticSym, int row) {
        if (leftKeyCol.getLayout() == ColumnView.LAYOUT_ABSENT) {
            return 0;
        }
        final int masterKey = Unsafe.getInt(leftKeyCol.fixedAddress(row, 2));
        if (masterKey == SymbolTable.VALUE_IS_NULL) {
            return 0;
        }
        assert leftSymbols != null && rightKeySymbols != null;
        if (isLeftStaticSym && masterKey >= 0 && masterKey < MAX_SYM_KEY_CACHE_SIZE) {
            if (masterKey < symKeyCache.size()) {
                final int cached = symKeyCache.getQuick(masterKey);
                if (cached != SYM_KEY_UNCACHED) {
                    return cached;
                }
            } else {
                final int prevSize = symKeyCache.size();
                symKeyCache.setPos(masterKey + 1);
                for (int i = prevSize; i <= masterKey; i++) {
                    symKeyCache.setQuick(i, SYM_KEY_UNCACHED);
                }
            }
            final CharSequence value = leftSymbols.valueOf(masterKey);
            final int slaveKey = value == null ? SymbolTable.VALUE_IS_NULL : rightKeySymbols.keyOf(value);
            final int idxKey = slaveKey == SymbolTable.VALUE_NOT_FOUND ? -1 : TableUtils.toIndexKey(slaveKey);
            symKeyCache.setQuick(masterKey, idxKey);
            return idxKey;
        }
        final CharSequence value = leftSymbols.valueOf(masterKey);
        final int slaveKey = value == null ? SymbolTable.VALUE_IS_NULL : rightKeySymbols.keyOf(value);
        return slaveKey == SymbolTable.VALUE_NOT_FOUND ? -1 : TableUtils.toIndexKey(slaveKey);
    }

    private void sortByMatchedFrameAndRow(int[] order, int lo, int hi) {
        while (hi - lo > 24) {
            final int mid = (lo + hi) >>> 1;
            if (compareMatched(order[mid], order[lo]) < 0) {
                swap(order, lo, mid);
            }
            if (compareMatched(order[hi], order[lo]) < 0) {
                swap(order, lo, hi);
            }
            if (compareMatched(order[hi], order[mid]) < 0) {
                swap(order, mid, hi);
            }
            final int pivotIdx = order[mid];
            final int pivotFrame = matchedFrame[pivotIdx];
            final int pivotRow = matchedRow[pivotIdx];
            int i = lo;
            int j = hi;
            while (true) {
                while (compareToPivot(order[i], pivotFrame, pivotRow) < 0) {
                    i++;
                }
                while (compareToPivot(order[j], pivotFrame, pivotRow) > 0) {
                    j--;
                }
                if (i >= j) {
                    break;
                }
                swap(order, i, j);
                i++;
                j--;
            }
            if (j - lo < hi - j) {
                sortByMatchedFrameAndRow(order, lo, j);
                lo = j + 1;
            } else {
                sortByMatchedFrameAndRow(order, j + 1, hi);
                hi = j;
            }
        }
        for (int i = lo + 1; i <= hi; i++) {
            final int key = order[i];
            final int keyFrame = matchedFrame[key];
            final int keyRow = matchedRow[key];
            int j = i - 1;
            while (j >= lo && compareToPivot(order[j], keyFrame, keyRow) > 0) {
                order[j + 1] = order[j];
                j--;
            }
            order[j + 1] = key;
        }
    }

    private int compareMatched(int rowA, int rowB) {
        final int cmp = Integer.compare(matchedFrame[rowA], matchedFrame[rowB]);
        return cmp != 0 ? cmp : Integer.compare(matchedRow[rowA], matchedRow[rowB]);
    }

    private int compareToPivot(int row, int pivotFrame, int pivotRow) {
        final int cmp = Integer.compare(matchedFrame[row], pivotFrame);
        return cmp != 0 ? cmp : Integer.compare(matchedRow[row], pivotRow);
    }

    private int ensurePartitionIndex(int pIdx, int rightKeyTableCol, @Nullable int[] requiredIncludes, BatchView batch) {
        final int cached = frameTable.getPartitionIndexKind(pIdx);
        if (cached != FrameTable.INDEX_UNINIT) {
            return cached;
        }
        if (requiredIncludes != null && requiredIncludes.length > 0) {
            if (batchPrimeKeyCount < 0) {
                collectBatchPrimeKeys(batch);
            }
            return frameTable.ensurePartitionIndex(pIdx, rightKeyTableCol, requiredIncludes, batchPrimeKeys, batchPrimeKeyCount);
        }
        return frameTable.ensurePartitionIndex(pIdx, rightKeyTableCol, requiredIncludes, null, 0);
    }

    private void collectBatchPrimeKeys(BatchView batch) {
        primeKeySet.clear();
        int count = 0;
        final int rowCount = batch.getRowCount();
        final ColumnView leftKeyCol = batch.getColumn(spec.leftKeyCol());
        final boolean hasLeftKeyErrors = leftKeyCol.hasRowErrors();
        final SymbolTable leftSymbols = leftKeyCol.getSymbolTable();
        final boolean isLeftStaticSym = leftSymbols instanceof StaticSymbolTable;
        if (leftKeyCol.getLayout() == ColumnView.LAYOUT_ABSENT) {
            if (rowCount > 0) {
                ensurePrimeKeysCapacity(1);
                batchPrimeKeys[0] = 0;
                count = 1;
            }
            batchPrimeKeyCount = count;
            return;
        }
        for (int r = 0; r < rowCount; r++) {
            if (hasLeftKeyErrors && leftKeyCol.errorAddress(r) != 0) {
                continue;
            }
            final int slaveIndexKey = resolveSlaveIndexKey(leftKeyCol, leftSymbols, isLeftStaticSym, r);
            if (slaveIndexKey >= 0 && primeKeySet.add(slaveIndexKey)) {
                ensurePrimeKeysCapacity(count + 1);
                batchPrimeKeys[count++] = slaveIndexKey;
            }
        }
        batchPrimeKeyCount = count;
    }

    private void ensurePrimeKeysCapacity(int needed) {
        if (batchPrimeKeys.length < needed) {
            batchPrimeKeys = java.util.Arrays.copyOf(batchPrimeKeys, Math.max(needed, Math.max(16, batchPrimeKeys.length << 1)));
        }
    }

    private static void swap(int[] arr, int a, int b) {
        final int tmp = arr[a];
        arr[a] = arr[b];
        arr[b] = tmp;
    }
}
