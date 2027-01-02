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


package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.expr.NativeRun;
import io.questdb.griffin.batch.scan.ScanAccess;
import io.questdb.griffin.batch.window.RowPartitioning;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The GROUP BY of one driver: it groups the rows of its input, or the drivers of the segment below group them, see
 * {@link HashGroups}, and then puts the groups out. A driver of a segment whose morsels hold their groups whole does so for
 * each of its morsels.
 */
final class HashGroupBy implements BatchOperator {
    private static final BatchTraits FUSED_TOPN_TRAITS = BatchTraits.BLOCKING.earlyEnd();
    private final @Nullable FusedGroupConsumer fusedConsumer;
    private final @Nullable GroupOutput fusedOutput;
    private final HashGroups groups;
    private final @Nullable ParquetMetadataAgg parquetMetadataAgg;
    private final @Nullable HashGroupsReader reader;
    private final @Nullable DriverSegment segment;
    private final GroupSpec spec;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private long emittedRows;
    // no batch refers to the memory of the groups
    private boolean hasCopies;
    private boolean isDirectMetadataEmitted;
    private boolean isDirectMetadataResult;
    private boolean isFusedComplete;
    private boolean isFusedFinished;
    private boolean isGroupsOpen;
    // per-morsel execution restarts groups on the next morsel, so batches must own their VARCHAR texts
    private boolean isKeepingTexts;
    // the upstream source whose morsel ordinals delimit single-driver morsel-ordered accumulation, or null
    private @Nullable BatchSource morselSource;
    private int part;
    // the parts of the complete groups, or -1 before
    private int partCount;
    private @Nullable MemoryTracker tracker;

    /**
     * {@code segment}: the segment whose drivers group the rows, or null. Takes {@code groups}.
     * {@code isKeepingTexts}: when true (per-morsel execution), each emitted batch copies external VARCHAR
     * texts into its own arena so restarting {@code groups} for the next morsel cannot overwrite leased texts.
     */
    HashGroupBy(HashGroups groups, @Nullable DriverSegment segment, boolean isKeepingTexts, @Nullable ExecutionMemory memory) {
        this.groups = groups;
        this.segment = segment;
        this.spec = groups.getSpec();
        this.fusedConsumer = groups.getFusedConsumer();
        this.isKeepingTexts = isKeepingTexts;
        this.hasCopies = isKeepingTexts || !spec.hasReadVarSizeColumns();
        this.parquetMetadataAgg = spec.isParquetMetadataAgg() && !isKeepingTexts && fusedConsumer == null
                ? new ParquetMetadataAgg(spec, memory)
                : null;
        if (fusedConsumer != null) {
            this.reader = null;
            this.fusedOutput = new GroupOutput(spec);
        } else {
            this.reader = new HashGroupsReader(groups, spec.getReadColumns(), true, isKeepingTexts);
            this.fusedOutput = null;
        }
    }

    private static boolean hasVarcharSlice(BatchView output) {
        if (output.getRowCount() == 0) {
            return false;
        }
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (output.getColumn(i).getLayout() == ColumnView.LAYOUT_VARCHAR_SLICE) {
                return true;
            }
        }
        return false;
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        circuitBreaker = executionContext.getCircuitBreaker();
        tracker = executionContext.getMemoryTracker();
        morselSource = spec.isMorselOrdered() && segment == null ? open.getInputSource() : null;
        partCount = -1;
        emittedRows = 0;
        isFusedComplete = false;
        isFusedFinished = false;
        isDirectMetadataResult = false;
        isDirectMetadataEmitted = false;
        isGroupsOpen = false;
        if (parquetMetadataAgg != null) {
            final ScanAccess access = segment != null ? segment : open.getInputScanAccess();
            if (access != null && parquetMetadataAgg.tryRead(access, executionContext)) {
                isDirectMetadataResult = true;
                final PlanAnalysis analysis = PlanAnalysis.of(executionContext);
                if (analysis != null) {
                    analysis.addRows(groups, 1);
                }
                return;
            }
        }
        isGroupsOpen = true;
        final SymbolTableSource symSource = segment != null ? segment : input;
        if (segment != null) {
            groups.open(open, symSource, segment.getActiveDriverCount(), segment.retainsNativePages(), segment.rowBound(), segment.hasHandedInput());
        } else {
            groups.open(open, symSource, 1, open.retainsInputPages(), inputSize, false);
        }
        if (fusedOutput != null) {
            fusedOutput.open(symSource);
        } else {
            assert reader != null;
            reader.open(input);
        }
        if (segment != null) {
            segment.deliverLocally(groups);
        }
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, parquetMetadataAgg);
        try {
            groups.close();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * The groups of a morsel have no row in another, see {@link RowPartitioning}, so they come out as it ends.
     */
    @Override
    public Progress endMorsel(BatchView output) {
        final Progress progress = finish(output);
        assert isKeepingTexts || !hasVarcharSlice(output) : "per-morsel HashGroupBy emitted unowned VARCHAR slice";
        return progress == Progress.HAVE_MORE_OUTPUT ? Progress.HAVE_MORE_OUTPUT : Progress.NEED_INPUT;
    }

    @Override
    public @Nullable NativeRun.GroupPushTarget asGroupPushTarget() {
        return !isDirectMetadataResult && segment == null && !isKeepingTexts && morselSource == null && groups.needsInput() ? groups.asGroupPushTarget() : null;
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        assert segment == null : "the drivers of a segment group its rows";
        if (!groups.needsInput()) {
            output.setRowCount(0);
            return Progress.FINISHED;
        }
        groups.push(0, morselSource != null ? morselSource.deliveredOrdinal() : 0, input);
        output.setRowCount(0);
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        if (isDirectMetadataResult) {
            assert parquetMetadataAgg != null;
            if (isDirectMetadataEmitted) {
                output.setRowCount(0);
                return Progress.FINISHED;
            }
            isDirectMetadataEmitted = true;
            parquetMetadataAgg.emit(output, tracker);
            return Progress.FINISHED;
        }
        if (fusedConsumer != null) {
            return finishFused(output);
        }
        assert reader != null;
        if (partCount < 0) {
            if (segment == null && groups.needsInput()) {
                groups.complete(circuitBreaker);
            }
            partCount = groups.getPartCount();
            groups.noteWay(this);
            part = 0;
            if (partCount > 0) {
                reader.begin(0);
            }
        }
        if (part == partCount) {
            output.setRowCount(0);
            return Progress.FINISHED;
        }
        if (!reader.next(output)) {
            if (hasCopies) {
                groups.freePart(part);
            }
            if (++part < partCount) {
                reader.begin(part);
            }
        }
        return part < partCount ? Progress.HAVE_MORE_OUTPUT : Progress.FINISHED;
    }

    private Progress finishFused(BatchView output) {
        assert fusedConsumer != null && fusedOutput != null;
        if (isFusedFinished) {
            output.setRowCount(0);
            return Progress.FINISHED;
        }
        if (!isFusedComplete) {
            if (segment == null && groups.needsInput()) {
                groups.complete(circuitBreaker);
            }
            isFusedComplete = true;
        }
        if (fusedConsumer instanceof FusedGroupConsumer.TopN topN) {
            final long total = topN.getRowCount();
            if (emittedRows >= total) {
                isFusedFinished = true;
                output.setRowCount(0);
                return Progress.FINISHED;
            }
            final int count = (int) Math.min(BatchRuntime.BATCH_ROW_COUNT, total - emittedRows);
            topN.read(groups.getAddress(0), emittedRows, count, output, fusedOutput);
            emittedRows += count;
            if (emittedRows >= total) {
                isFusedFinished = true;
                return Progress.FINISHED;
            }
            return Progress.HAVE_MORE_OUTPUT;
        }
        final FusedGroupConsumer.OuterAgg outerAgg = (FusedGroupConsumer.OuterAgg) fusedConsumer;
        outerAgg.read(groups.getAddress(0), output, fusedOutput);
        isFusedFinished = true;
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return fusedConsumer != null ? fusedConsumer.getColumnCount() : spec.getMetadata().getColumnCount();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        if (isDirectMetadataResult) {
            return null;
        }
        if (fusedConsumer != null) {
            assert fusedOutput != null;
            return fusedConsumer.getSymbolTable(columnIndex, fusedOutput);
        }
        assert reader != null;
        return reader.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        if (isDirectMetadataResult) {
            return null;
        }
        if (fusedConsumer != null) {
            assert fusedOutput != null;
            return fusedConsumer.newSymbolTable(columnIndex, fusedOutput);
        }
        assert reader != null;
        return reader.newSymbolTable(columnIndex);
    }

    @Override
    public boolean prepareInput() {
        return !isDirectMetadataResult && groups.needsInput();
    }

    @Override
    public void openMorsel(int ordinal) {
        assert fusedConsumer == null : "fused HashGroupBy does not run per-morsel";
        assert reader != null;
        if (!isKeepingTexts) {
            isKeepingTexts = true;
            hasCopies = true;
            reader.setKeepTexts(true);
        }
        if (partCount >= 0) {
            groups.restart();
            partCount = -1;
        }
    }

    @Override
    public boolean readsLongBatches() {
        // the kernel cuts a batch into parts, each for less than a call of its own costs
        return true;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        morselSource = null;
        tracker = null;
        isDirectMetadataResult = false;
        isDirectMetadataEmitted = false;
        if (parquetMetadataAgg != null) {
            failure = parquetMetadataAgg.release(failure);
        }
        if (segment != null) {
            // the drivers stop before their groups go
            failure = segment.release(failure);
        }
        if (isGroupsOpen) {
            isGroupsOpen = false;
            if (fusedOutput != null) {
                failure = fusedOutput.release(failure);
            } else {
                assert reader != null;
                failure = reader.release(failure);
            }
            failure = groups.release(failure);
        }
        return failure;
    }

    @Override
    public long reportedSize(long inputSize) {
        if (fusedConsumer instanceof FusedGroupConsumer.OuterAgg) {
            return 1;
        }
        if (fusedConsumer instanceof FusedGroupConsumer.TopN) {
            return -1;
        }
        return spec.isSingleGroup() ? 1 : -1;
    }

    @Override
    public long rowBound(long inputBound) {
        if (fusedConsumer instanceof FusedGroupConsumer.OuterAgg) {
            return 1;
        }
        if (fusedConsumer instanceof FusedGroupConsumer.TopN topN) {
            return topN.getRowBound(spec.getGroupBound(inputBound));
        }
        return spec.getGroupBound(inputBound);
    }

    @Override
    public BatchTraits traits() {
        return fusedConsumer instanceof FusedGroupConsumer.TopN || parquetMetadataAgg != null ? FUSED_TOPN_TRAITS : BatchTraits.BLOCKING;
    }
}
