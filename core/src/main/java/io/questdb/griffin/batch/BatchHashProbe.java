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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.OrderedMap;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.std.DirectIntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The probe of a hash join step, one per driver over the step's shared build. Its input holds the probing input's
 * columns where they sit in the join's output. It finds the chain heads of a batch's rows together, then walks the
 * chains in probe-row order: each probe row's matches in chain order, filtered by the ON residual, then its
 * NULL-extended row when the probe input is preserved and nothing matched. Output batches fill to the batch size; the
 * build columns come from the build's row locators in bulk.
 * <p>
 * After its input ends, the probe of a serial step emits the build rows nothing matched when the step preserves the
 * build; the drivers of a parallel step leave them to the parallel scan for them, see {@link UnmatchedRows}.
 * <p>
 * A counting probe emits nothing: it adds up the rows it would emit, for the global {@code count()} it feeds. Over a
 * build that only counts the rows of each key it adds up each probe row's build rows, or one for a preserved probe row
 * with none, and the keys it finds count as matched for a step that emits the build rows nothing matched.
 * <p>
 * The probe of a SEMI or ANTI step with keys reads a key set build a batch at a time, see {@link KeySetTable.Probe}: a
 * set of keys, or of their summaries, selects the rows it emits in one lookup; over a set of rows it evaluates the ON
 * residual over the candidate pairs of the batch's rows the set emits, a bounded number per call, and decides each probe
 * row at its first pair that passes, after which the set emits no further pair of the row. A SEMI or ANTI step without
 * keys tests a probe row against every build row until one passes.
 */
final class BatchHashProbe implements BatchOperator {
    // output index lists: probe rows, build rows, the build columns' physical and copy rows, then probe column mappings
    private static final int PAYLOAD_SLOT = 2;
    private static final int PROBE_SLOT = 4;
    // candidates a call evaluates at most, so a chain the residual rejects yields between batches
    private static final int WORK_LIMIT = 4 * BatchRuntime.BATCH_ROW_COUNT;
    // the build columns of the output, with this probe's own symbol tables, which no other driver reads
    private final HashBuild.BuildColumns buildColumns;
    // a filtering probe emits each probe row at most once, without build columns: a SEMI probe the rows that find a
    // build row, an ANTI probe those that find none, see JoinKind#isFiltering
    private final boolean isFiltering;
    private final boolean isAnti;
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private final DirectIntList heads = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final MatchFlags flags;
    private final SharedOpen.Hold<SqlExecutionContext> hold;
    private final boolean isCounting;
    private final HashBuild build;
    private final OrderedMap.ProbeView keyView = new OrderedMap.ProbeView();
    // the lookups of the probe in a key set build, a batch at a time, or null
    private final KeySetTable.@Nullable Probe keySetProbe;
    private final LongList mappingKeys = new LongList();
    private final int markColumn;
    // the ON residual can wait for WAL progress, so the probe evaluates it one pair at a time
    private final boolean isResidualWaiting;
    private final @Nullable NativePredicate masterNullKeyCheck;
    private final @Nullable RecordSink masterSink;
    private final RecordMetadata metadata;
    private final SymbolTableSource probeColumns = new ProbeColumns();
    private final BatchView probeView;
    private final BatchRecord record = new BatchRecord();
    private final @Nullable BatchJoinPredicate residual;
    private final @Nullable NativePredicate slaveNullKeyCheck;
    private final @Nullable RecordSink slaveSink;
    private final BatchTraits traits;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private int chainRow;
    // the leading rows of the batch whose candidate pairs are all evaluated as decideEachPair() fails, else 0
    private int decidedRows;
    // the rows the consumer still reads from the output, see BatchOperator#demand
    private long demand = Long.MAX_VALUE;
    private boolean hasMatch;
    // the rows a counting probe found, which the aggregate it feeds counts in place of its output
    private long matchCount;
    private boolean hasPassingBuildRow;
    private SymbolTableSource input;
    private boolean isBatchOpen;
    private boolean isPassingBuildRowSought;
    // a read back of the build rows of the output waited, so the call again publishes the same rows
    private boolean isPublishPending;
    private boolean isRowPending;
    private boolean isUnmatchedOpen;
    // the candidate pairs of a key set of rows the ON residual has yet to evaluate, which a wait leaves pending
    private int pendingPairs;
    // a wait of a read back of build rows or of the residual suspended the probe after the pairs it found before it
    private boolean resuming;
    private @Nullable NativePredicate probeNullKeyCheck;
    private RecordSink probeSink;
    private int row;
    private int rowCount;
    private boolean hasBoundKeys;
    private long singleKeyAddress;
    private int unmatchedHi;
    private int unmatchedRow;

    /**
     * Takes every argument it is passed but the build, which the probes of the step's drivers read and whoever built
     * it owns. {@code isCounting}: the probe counts the rows it would emit, see {@link #getMatchCount}. {@code metadata}:
     * the join's master and slave columns, which {@code residual}, the ON residual of this driver, reads.
     */
    BatchHashProbe(
            HashBuild build,
            boolean isCounting,
            RecordMetadata metadata,
            @Nullable BatchPredicate residual,
            int markColumn,
            @Nullable NativePredicate masterNullKeyCheck,
            @Nullable NativePredicate slaveNullKeyCheck,
            @Nullable RecordSink masterSink,
            @Nullable RecordSink slaveSink
    ) {
        final JoinKind kind = build.getKind();
        // a counting build of a filtering step only holds the keys of its rows, which the probe looks up; a filtering
        // step with keys builds a key set, and marks no master row
        assert (!build.isCounting() || isCounting || kind.isFiltering()) && (!isCounting || !kind.isFiltering())
                && (!kind.isFiltering() || markColumn < 0 && (build.isKeySet() || !build.hasKeys())) && (!build.isKeyRows() || residual != null);
        this.build = build;
        this.isFiltering = kind.isFiltering();
        this.isAnti = kind == JoinKind.ANTI;
        this.isCounting = isCounting;
        this.metadata = metadata;
        this.residual = residual == null ? null : new BatchJoinPredicate(residual, metadata.getColumnCount());
        this.isResidualWaiting = residual != null && residual.isWaiting();
        this.markColumn = markColumn;
        this.masterNullKeyCheck = masterNullKeyCheck;
        this.slaveNullKeyCheck = slaveNullKeyCheck;
        this.masterSink = masterSink;
        this.slaveSink = slaveSink;
        this.buildColumns = build.newBuildColumns();
        this.keySetProbe = build.isKeySet() ? build.newKeySetProbe(masterSink) : null;
        this.flags = build.getMatchFlags();
        this.hold = build.newHold();
        this.probeView = new BatchView(Math.max(metadata.getColumnCount(), markColumn + 1), 1);
        this.traits = traits(residual != null || markColumn >= 0, build.canReadAhead());
    }

    /**
     * What a probe declares about its output: one with an ON residual reads no tail of the probing input, and neither
     * does one over a step that reorders it, see {@link HashBuild#canReadAhead()}.
     */
    static BatchTraits traits(boolean hasResidual, boolean canJoinReadAhead) {
        return BatchTraits.expandingRows().secondInput().readAhead(!hasResidual && canJoinReadAhead).demandTransparent();
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, residual);
        failure = Misc.freeBestEffort(failure, masterNullKeyCheck);
        failure = Misc.freeBestEffort(failure, slaveNullKeyCheck);
        failure = Misc.freeBestEffort(failure, keyView);
        failure = Misc.freeBestEffort(failure, keySetProbe);
        Misc.free(record);
        Misc.free(probeView);
        Misc.free(buildColumns);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * A probe row joins any number of build rows, so the row that yields the next output row may be any of them.
     */
    @Override
    public long demand(long outputRows) {
        demand = outputRows;
        return outputRows == Long.MAX_VALUE ? outputRows : 1;
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (keySetProbe != null) {
            return selectKeySet(input, output);
        }
        if (!isPublishPending) {
            if (error.hasError()) {
                error.throwError();
            }
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            if (build.isCounting()) {
                countMatches(input);
                output.setRowCount(0);
                return Progress.NEED_INPUT;
            }
            final BatchMapping probeRows = output.getIntList(0);
            final DirectIntList buildRows = output.getIntList(1);
            if (!resuming) {
                probeRows.clear();
                buildRows.clear();
            }
            if (!isBatchOpen) {
                openBatch(input);
            }
            try {
                probe(probeRows, buildRows);
            } catch (QueryPendingException pending) {
                resuming = true;
                throw pending;
            } catch (RuntimeException e) {
                BatchOperator.deferRowError(error, buildRows.size(), e);
            }
            resuming = false;
            if (isCounting) {
                matchCount += buildRows.size();
                output.setRowCount(0);
            } else {
                isPublishPending = true;
            }
        }
        if (isPublishPending) {
            publish(output.getIntList(0), output.getIntList(1), output, true);
            isPublishPending = false;
        }
        if (error.hasError() || row < rowCount) {
            return Progress.HAVE_MORE_OUTPUT;
        }
        isBatchOpen = false;
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        final BatchMapping probeRows = output.getIntList(0);
        final DirectIntList buildRows = output.getIntList(1);
        if (!isPublishPending) {
            if (error.hasError()) {
                error.throwError();
            }
            probeRows.clear();
            buildRows.clear();
            if (!build.isBuildPreserved()) {
                output.setRowCount(0);
                return Progress.FINISHED;
            }
            if (!isUnmatchedOpen) {
                assert build.isBuilt();
                unmatchedRow = build.getNullKeyMatch() != null ? build.getNullChainHead() : 0;
                unmatchedHi = build.getBuildRowCount();
                isUnmatchedOpen = true;
            }
            try {
                emitUnmatched(buildRows);
            } catch (RuntimeException e) {
                BatchOperator.deferRowError(error, buildRows.size(), e);
            }
            isPublishPending = true;
        }
        publish(probeRows, buildRows, output, false);
        isPublishPending = false;
        return error.hasError() || unmatchedRow >= 0 && unmatchedRow < unmatchedHi ? Progress.HAVE_MORE_OUTPUT : Progress.FINISHED;
    }

    /**
     * The probe reads ahead when its output is the probing input's rows in order, each with its matches, so a tail of
     * it reads from the tail of that input.
     */
    @Override
    public BatchTraits traits() {
        return traits;
    }

    @Override
    public int getColumnCount() {
        return metadata.getColumnCount() + (build.isMasterMarked() ? 1 : 0);
    }

    /**
     * The joined rows a counting probe found since it opened: each probe row's build rows that pass the ON residual,
     * or one for a preserved probe row with none.
     */
    long getMatchCount() {
        return matchCount;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        final int buildIndex = columnIndex - build.buildOffset();
        if (buildIndex >= 0 && buildIndex < build.getBuildColumnCount()) {
            return buildColumns.getSymbolTable(buildIndex);
        }
        return input.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        final int buildIndex = columnIndex - build.buildOffset();
        if (buildIndex >= 0 && buildIndex < build.getBuildColumnCount()) {
            return build.newBuildSymbolTable(buildIndex);
        }
        return input.newSymbolTable(columnIndex);
    }

    /**
     * Whether the ON residual can wait for WAL progress as it opens, which the pipeline then opens in a step that can
     * suspend: a wait leaves the probe attached, and the open that runs again opens the residual again.
     */
    @Override
    public boolean waitsAtOpen() {
        return isResidualWaiting;
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen batchOpen) throws SqlException {
        final SqlExecutionContext executionContext = batchOpen.getExecutionContext();
        final boolean isResumed = hold.isAttached();
        if (!isResumed) {
            this.input = input;
            circuitBreaker = executionContext.getCircuitBreaker();
            hold.attach(executionContext);
        }
        try {
            if (!isResumed) {
                probeSink = build.isMasterBuilt() ? slaveSink : masterSink;
                probeNullKeyCheck = build.isMasterBuilt() ? slaveNullKeyCheck : masterNullKeyCheck;
                buildColumns.open();
            }
            if (residual != null) {
                residual.open(this, executionContext);
            }
            if (probeNullKeyCheck != null) {
                probeNullKeyCheck.open(probeColumns, executionContext);
            }
            heads.setMemoryTracker(executionContext.getMemoryTracker());
            keyView.setMemoryTracker(executionContext.getMemoryTracker());
            if (keySetProbe != null) {
                keySetProbe.open(executionContext.getMemoryTracker());
            }
            pendingPairs = 0;
            hasBoundKeys = false;
            error.clear();
            isBatchOpen = false;
            isUnmatchedOpen = false;
            isPassingBuildRowSought = false;
            matchCount = 0;
        } catch (QueryPendingException e) {
            throw e;
        } catch (Throwable th) {
            release(th);
            throw th;
        }
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        sink.addEmittedBatch(buildColumns.getPeakBatchBytes());
    }

    /**
     * The rows of the step, which its input, the step's source, reports in place of the probing input's.
     */
    @Override
    public long reportedSize(long inputSize) {
        return inputSize;
    }

    private void addMatch(DirectIntList probeRows, DirectIntList buildRows, int buildRow) {
        probeRows.add(row);
        buildRows.add(buildRow);
        hasMatch = true;
        if (build.isBuildPreserved()) {
            flags.mark(buildRow);
        }
    }

    private void bindProbeKeys() {
        if (!hasBoundKeys) {
            build.bindKeys(keyView);
            hasBoundKeys = true;
        }
    }

    private void countMatches(BatchView input) {
        bindProbeKeys();
        final int count = viewProbeBatch(input);
        final int unmatched = build.isProbePreserved() ? 1 : 0;
        long matches = 0;
        for (int i = 0; i < count; i++) {
            record.setRow(i);
            probeSink.copy(record, keyView.withKey());
            final int rows = build.matchCount(keyView);
            matches += rows > 0 ? rows : unmatched;
        }
        matchCount += matches;
    }

    /**
     * Selects the rows of the input batch that a filtering step over a key set build emits. A set of keys, or of their
     * summaries, selects them in one lookup of the batch: a SEMI step those whose key the build holds, or whose key's
     * summary passes the comparison with the row's value, an ANTI step the others. Over a set of rows the probe decides
     * each row by the ON residual over the candidate pairs the set emits, see {@link #decidePairs()}, and emits the
     * batch's rows once every row is decided, in calls that each evaluate a bounded number of pairs. A residual that fails
     * emits the rows before the one it fails for, and the next call raises the error.
     */
    private Progress selectKeySet(BatchView input, BatchView output) {
        assert keySetProbe != null;
        if (error.hasError()) {
            error.throwError();
        }
        if (pendingPairs == 0) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        }
        final BatchMapping probeRows = output.getIntList(0);
        final DirectIntList buildRows = output.getIntList(1);
        if (!build.isKeyRows()) {
            final int count = viewProbeBatch(input);
            probeRows.clear();
            buildRows.clear();
            if (count > 0) {
                probeRows.setCapacity(count);
                probeRows.setPos(keySetProbe.select(probeView, isAnti, probeRows.getAddress()));
            }
            publish(probeRows, buildRows, output, true);
            return Progress.NEED_INPUT;
        }
        if (!isBatchOpen) {
            rowCount = viewProbeBatch(input);
            if (rowCount > 0) {
                keySetProbe.beginPairs(probeView);
            }
            isBatchOpen = true;
        }
        probeRows.clear();
        buildRows.clear();
        boolean isDecided = rowCount == 0;
        try {
            isDecided = isDecided || decidePairs();
            if (isDecided) {
                selectDecided(probeRows, rowCount);
            }
        } catch (RuntimeException e) {
            BatchOperator.checkRowError(e);
            selectDecided(probeRows, decidedRows);
            BatchOperator.deferRowError(error, probeRows.size(), e);
        }
        publish(probeRows, buildRows, output, true);
        if (isDecided) {
            isBatchOpen = false;
            return Progress.NEED_INPUT;
        }
        return Progress.HAVE_MORE_OUTPUT;
    }

    /**
     * Evaluates the ON residual over the candidate pairs of the batch's rows that a key set of rows emits, at most a
     * batch of them at once and about {@link #WORK_LIMIT} a call, deciding each probe row at its first pair that passes,
     * and tells whether the set emitted every pair of the batch. A wait of a read back of build rows or of the residual
     * leaves the pairs pending, which the call after the wait evaluates again; a residual that can wait evaluates one
     * pair at a time. A residual that fails evaluates the pending pairs again one at a time, as a pair of a row that an
     * earlier pair decides may fail, and tells the rows before the row of the failing pair in {@link #decidedRows}.
     */
    private boolean decidePairs() {
        assert keySetProbe != null && residual != null;
        final BatchMapping pairRows = residual.probeRows();
        final DirectIntList chain = residual.chain();
        final int capacity = isResidualWaiting ? 1 : buildColumns.getBatchRows();
        int work = 0;
        while (true) {
            if (pendingPairs == 0) {
                if (keySetProbe.isPaired() || work >= WORK_LIMIT) {
                    return keySetProbe.isPaired();
                }
                final int count = keySetProbe.nextPairs(pairRows, capacity);
                chain.clear();
                for (int i = 0; i < count; i++) {
                    chain.add(build.buildOrdinal(keySetProbe.getReference(i)));
                }
                pendingPairs = count;
                if (count == 0) {
                    continue;
                }
            }
            buildColumns.publish(chain, residual.pairs(), BatchJoinPredicate.BUILD_MAPPING_SLOT);
            boolean isEvaluated = true;
            try {
                residual.selectPairs(probeView, pendingPairs, build.getBuildColumnCount(), false);
            } catch (RuntimeException e) {
                BatchOperator.checkRowError(e);
                isEvaluated = false;
            }
            if (isEvaluated) {
                final DirectIntList matches = residual.matches();
                for (int i = 0, n = (int) matches.size(); i < n; i++) {
                    keySetProbe.decide(pairRows.get(matches.get(i)));
                }
            } else {
                decideEachPair();
            }
            work += pendingPairs;
            pendingPairs = 0;
        }
    }

    /**
     * Decides the rows of the pending pairs one pair at a time, skipping the pairs of a decided row. The pairs come in
     * ascending probe row, so one that fails leaves every row before its own decided. No pair suspends the probe but the
     * only one of a residual that can wait, which the call after the wait evaluates again.
     */
    private void decideEachPair() {
        // the evaluation of a pair takes the lists of the residual's pairs but this one
        final DirectIntList rows = residual.candidates();
        final DirectIntList pairRows = residual.probeRows();
        rows.clear();
        for (int i = 0; i < pendingPairs; i++) {
            rows.add(pairRows.get(i));
        }
        for (int i = 0; i < pendingPairs; i++) {
            final int probeRow = rows.get(i);
            decidedRows = probeRow;
            if (!keySetProbe.isDecided(probeRow) && testPair(probeView, probeRow, build.buildOrdinal(keySetProbe.getReference(i)))) {
                keySetProbe.decide(probeRow);
            }
        }
        decidedRows = 0;
    }

    /**
     * Adds to {@code probeRows} the rows a filtering step emits of the first {@code rows} rows of the batch, whose
     * candidate pairs are all evaluated.
     */
    private void selectDecided(BatchMapping probeRows, int rows) {
        if (rows > 0) {
            probeRows.setCapacity(rows);
            probeRows.setPos(keySetProbe.selectDecided(rows, isAnti, probeRows.getAddress()));
        }
    }

    /**
     * Views the probing columns of the input batch, whose keys the probe then looks up in a counting build, and returns
     * its row count.
     */
    private int viewProbeBatch(BatchView input) {
        assert build.isBuilt();
        final int offset = build.probeOffset();
        for (int i = 0, n = build.getProbeColumnCount(); i < n; i++) {
            probeView.getColumn(i).copyFrom(input.getColumn(offset + i));
        }
        if (markColumn >= 0) {
            assert !build.isMasterBuilt() && offset == 0 && markColumn == build.getProbeColumnCount();
            probeView.getColumn(markColumn).copyFrom(input.getColumn(markColumn));
        }
        final int count = input.getRowCount();
        probeView.setRowCount(count);
        record.of(probeView);
        return count;
    }

    private void emitUnmatched(DirectIntList buildRows) {
        if (build.getNullKeyMatch() == null) {
            unmatchedRow = (int) flags.selectUnmatched(unmatchedRow, unmatchedHi, buildRows, buildColumns.getBatchRows());
            return;
        }
        // a step NULL-extended by its ON residual emits rows of the NULL-key chain alone
        while (unmatchedRow >= 0 && buildRows.size() < buildColumns.getBatchRows()) {
            final int buildRow = unmatchedRow;
            unmatchedRow = build.next(buildRow);
            if (isNullKeyRowUnmatched(buildRow)) {
                buildRows.add(buildRow);
            }
        }
    }

    private boolean hasPassingBuildRow() {
        for (int buildRow = 0, n = build.getBuildRowCount(); buildRow < n; buildRow++) {
            if ((buildRow & (BatchRuntime.BATCH_ROW_COUNT - 1)) == 0) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            if (testPair(probeView, row, buildRow)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a row of the NULL-key chain, which a step NULL-extended by its ON residual emits at most, stays
     * unmatched: no probe row passed the ON residual with it.
     */
    private boolean isNullKeyRowUnmatched(int buildRow) {
        if (build.isPerProbedRow()) {
            return !build.isNullChainMatched();
        }
        if (build.isPerHashedRow() && build.hasProbeRow() && testPair(build.getNullRow(), 0, buildRow)) {
            return false;
        }
        return !flags.isMatched(buildRow);
    }

    /**
     * Whether a step NULL-extended by its ON residual drops the current probe row, which no build row on its key chain
     * passed the ON residual with: a key of the row is not NULL, or some build row passes the ON residual with it.
     */
    private boolean isProbeRowDropped() {
        if (build.getNullKeyMatch() == null) {
            return false;
        }
        assert probeNullKeyCheck != null;
        if (!probeNullKeyCheck.holds(row)) {
            return true;
        }
        if (build.isPerProbedRow()) {
            return build.getBuildRowCount() > 0 && testPair(probeView, row, BatchPageRows.NULL_ROW);
        }
        if (build.isPerHashedRow()) {
            if (!isPassingBuildRowSought) {
                hasPassingBuildRow = hasPassingBuildRow();
                isPassingBuildRowSought = true;
            }
            return hasPassingBuildRow;
        }
        return hasPassingBuildRow();
    }

    private void lookupHeads() {
        final int column = build.getIndexedLongProbeColumn();
        final long address = column >= 0 ? probeView.getColumn(column).contiguousAddress(3) : 0;
        singleKeyAddress = build.getBuildRowCount() == 1 && residual == null ? address : 0;
        if (singleKeyAddress != 0) {
            return;
        }
        if (heads.getCapacity() < rowCount) {
            heads.setCapacity(Math.max(rowCount, 2 * heads.getCapacity()));
        }
        heads.setPos(rowCount);
        if (address != 0) {
            for (int i = 0; i < rowCount; i++) {
                heads.set(i, build.longHead(Unsafe.getLong(address + (long) i * Long.BYTES)));
            }
        } else if (column >= 0) {
            for (int i = 0; i < rowCount; i++) {
                record.setRow(i);
                heads.set(i, build.longHead(record.getLong(column)));
            }
        } else {
            bindProbeKeys();
            for (int i = 0; i < rowCount; i++) {
                record.setRow(i);
                probeSink.copy(record, keyView.withKey());
                heads.set(i, build.head(keyView));
            }
        }
    }

    /**
     * Marks the rows of the NULL-key chain that pass the ON residual with the current probe row; when the ON residual
     * reads only the probe input, one passing probe row matches the whole chain.
     */
    private void matchNullKeyRows() {
        if (build.isNullChainMatched()) {
            return;
        }
        if (build.isPerProbedRow()) {
            if (testPair(probeView, row, BatchPageRows.NULL_ROW)) {
                build.markNullChainMatched(true);
            }
            return;
        }
        for (int buildRow = build.getNullChainHead(); buildRow >= 0; buildRow = build.next(buildRow)) {
            if (!flags.isMatched(buildRow) && testPair(probeView, row, buildRow)) {
                flags.mark(buildRow);
                build.markNullChainMatched(false);
            }
        }
    }

    /**
     * Evaluates the ON residual over the next candidates of the current probe row's chain, at most {@code limit}, and
     * returns their count.
     */
    private int matchChain(DirectIntList probeRows, DirectIntList buildRows, int limit) {
        final DirectIntList chain = residual.chain();
        final DirectIntList matches = residual.matches();
        chain.clear();
        matches.clear();
        int next = chainRow;
        while (next >= 0 && chain.size() < limit) {
            chain.add(next);
            next = build.next(next);
        }
        try {
            buildColumns.publish(chain, residual.pairs(), BatchJoinPredicate.BUILD_MAPPING_SLOT);
            residual.selectPublished(probeView, row, (int) chain.size(), build.getBuildColumnCount(), build.isMasterBuilt());
        } finally {
            for (int i = 0, n = (int) matches.size(); i < n; i++) {
                addMatch(probeRows, buildRows, chain.get(matches.get(i)));
            }
        }
        chainRow = next;
        return (int) chain.size();
    }

    /**
     * Evaluates the ON residual over the next candidates of the current probe row's chain, at most {@code limit}, for a
     * filtering probe, which stops at the first that passes, and returns their count.
     */
    private int seekChain(int limit) {
        final DirectIntList chain = residual.chain();
        chain.clear();
        residual.matches().clear();
        int next = chainRow;
        while (next >= 0 && chain.size() < limit) {
            chain.add(next);
            next = build.next(next);
        }
        final int count = (int) chain.size();
        buildColumns.publish(chain, residual.pairs(), BatchJoinPredicate.BUILD_MAPPING_SLOT);
        try {
            residual.selectPublished(probeView, row, count, build.getBuildColumnCount(), build.isMasterBuilt());
            hasMatch = residual.matches().size() > 0;
        } catch (RuntimeException e) {
            BatchOperator.checkRowError(e);
            // a candidate behind the one that decides the row may fail, so they evaluate again one at a time
            for (int candidate = chainRow; candidate != next && !hasMatch; candidate = build.next(candidate)) {
                hasMatch = testPair(probeView, row, candidate);
            }
        }
        chainRow = hasMatch ? -1 : next;
        return count;
    }

    private void openBatch(BatchView input) {
        assert build.isBuilt();
        final int offset = build.probeOffset();
        for (int i = 0, n = build.getProbeColumnCount(); i < n; i++) {
            probeView.getColumn(i).copyFrom(input.getColumn(offset + i));
        }
        if (markColumn >= 0) {
            assert !build.isMasterBuilt() && offset == 0 && markColumn == build.getProbeColumnCount();
            probeView.getColumn(markColumn).copyFrom(input.getColumn(markColumn));
        }
        probeView.passRows(input);
        rowCount = input.getRowCount();
        record.of(probeView);
        if (probeNullKeyCheck != null) {
            probeNullKeyCheck.prepare(probeView);
        }
        if (build.hasKeys()) {
            lookupHeads();
        }
        row = 0;
        isRowPending = false;
        isBatchOpen = true;
    }

    /**
     * Walks the chains of the batch's rows in order into the output pairs, up to a batch, saving its place.
     */
    private void probe(DirectIntList probeRows, DirectIntList buildRows) {
        // a residual that waits evaluates no pair beyond the rows the consumer still reads
        final int batchRows = buildColumns.getBatchRows();
        final int batchLimit = !isResidualWaiting || demand >= batchRows ? batchRows : (int) Math.max(demand, 1);
        if (singleKeyAddress != 0) {
            // a key table of one row, which no filtering step builds
            final long key = build.getSingleLongKey();
            while (row < rowCount && buildRows.size() < batchLimit) {
                if (Unsafe.getLong(singleKeyAddress + (long) row * Long.BYTES) == key) {
                    probeRows.add(row);
                    buildRows.add(0);
                }
                row++;
            }
            return;
        }
        final boolean isNullKeyMatched = build.getNullKeyMatch() != null;
        int work = 0;
        while (true) {
            if (!isRowPending) {
                if (row == rowCount) {
                    return;
                }
                record.setRow(row);
                if (isNullKeyMatched) {
                    if (build.isBuildPreserved()) {
                        matchNullKeyRows();
                    }
                    build.markProbeRow();
                }
                chainRow = markColumn >= 0 && !record.getBool(markColumn)
                        ? -1 : build.hasKeys() ? heads.get(row) : build.first();
                hasMatch = false;
                isRowPending = true;
            }
            while (chainRow >= 0) {
                if (buildRows.size() == batchLimit || work >= WORK_LIMIT) {
                    return;
                }
                if (residual != null && !isResidualWaiting) {
                    work += isFiltering ? seekChain(batchRows) : matchChain(probeRows, buildRows, batchLimit - (int) buildRows.size());
                } else {
                    final int buildRow = chainRow;
                    final boolean isMatch = residual == null || testPair(probeView, row, buildRow);
                    chainRow = build.next(buildRow);
                    work++;
                    if (isMatch && isFiltering) {
                        // one build row decides a filtering probe's row
                        hasMatch = true;
                        chainRow = -1;
                    } else if (isMatch) {
                        addMatch(probeRows, buildRows, buildRow);
                    }
                }
            }
            if (isFiltering) {
                if (hasMatch != isAnti) {
                    if (buildRows.size() == batchLimit) {
                        return;
                    }
                    probeRows.add(row);
                    buildRows.add(BatchPageRows.NULL_ROW);
                }
            } else if (!hasMatch && build.isProbePreserved()) {
                if (buildRows.size() == batchLimit) {
                    return;
                }
                if (!isProbeRowDropped()) {
                    probeRows.add(row);
                    buildRows.add(BatchPageRows.NULL_ROW);
                }
            }
            isRowPending = false;
            row++;
        }
    }

    private void publish(BatchMapping probeRows, DirectIntList buildRows, BatchView output, boolean hasProbeRows) {
        // a filtering probe emits probe rows alone, which a key set build gives no build rows for
        final int count = (int) (isFiltering ? probeRows.size() : buildRows.size());
        mappingKeys.clear();
        if (hasProbeRows) {
            output.selectRows(probeView, probeRows, mappingKeys, PROBE_SLOT);
        } else {
            output.setRowCount(count);
            output.clearRowIds();
        }
        if (count == 0) {
            return;
        }
        if (isFiltering) {
            // nothing after a filtering step reads the columns of its input, see JoinKind#isFiltering
            assert hasProbeRows && !build.isMasterBuilt() && !build.isMasterMarked();
            for (int i = 0, n = build.getProbeColumnCount(); i < n; i++) {
                final ColumnView target = output.getColumn(i);
                target.copyFrom(probeView.getColumn(i));
                target.selectMapping(probeRows, output, mappingKeys, PROBE_SLOT);
            }
            for (int i = build.buildOffset(), n = metadata.getColumnCount(); i < n; i++) {
                output.getColumn(i).ofAbsent();
            }
            return;
        }
        final int probeOffset = build.probeOffset();
        for (int i = 0, n = build.getProbeColumnCount(); i < n; i++) {
            final ColumnView target = output.getColumn(probeOffset + i);
            if (hasProbeRows) {
                target.copyFrom(probeView.getColumn(i));
                target.selectMapping(probeRows, output, mappingKeys, PROBE_SLOT);
            } else {
                target.ofAbsent();
            }
        }
        buildColumns.publish(buildRows, output, PAYLOAD_SLOT);
        buildColumns.measure(count);
        if (build.isMasterMarked()) {
            final int markIndex = metadata.getColumnCount();
            final ColumnBuffer marks = output.getBuffer(markIndex, ColumnType.BOOLEAN);
            marks.clear();
            final boolean isMasterBuilt = build.isMasterBuilt();
            for (int i = 0; i < count; i++) {
                // a probing master row is a master row, a built one is unless it is the NULL row
                marks.appendBool(isMasterBuilt ? buildRows.get(i) != BatchPageRows.NULL_ROW : hasProbeRows);
            }
            marks.publish(output.getColumn(markIndex), null);
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (residual != null) {
            failure = residual.release(failure);
        }
        if (probeNullKeyCheck != null) {
            failure = probeNullKeyCheck.release(failure);
            probeNullKeyCheck = null;
        }
        failure = buildColumns.release(failure);
        if (keySetProbe != null) {
            failure = keySetProbe.release(failure);
        }
        pendingPairs = 0;
        decidedRows = 0;
        demand = Long.MAX_VALUE;
        keyView.close();
        heads.close();
        singleKeyAddress = 0;
        failure = hold.detach(failure);
        input = null;
        isBatchOpen = false;
        isPublishPending = false;
        isUnmatchedOpen = false;
        resuming = false;
        error.clear();
        return failure;
    }

    /**
     * Whether the ON residual passes for probe row {@code probeRow} of {@code probe} and build row {@code buildRow}.
     */
    private boolean testPair(BatchView probe, int probeRow, int buildRow) {
        final DirectIntList chain = residual.chain();
        chain.clear();
        chain.add(buildRow);
        // the scans of the NULL-key chain and of the build for a row that passes test the rows again from their start
        buildColumns.publishWaitingInPlace(chain, residual.pairs(), BatchJoinPredicate.BUILD_MAPPING_SLOT);
        residual.selectPublished(probe, probeRow, 1, build.getBuildColumnCount(), build.isMasterBuilt());
        return residual.matches().size() > 0;
    }

    /**
     * The probing input's columns as the NULL-key check of their input reads them.
     */
    private final class ProbeColumns implements SymbolTableSource {
        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return input.getSymbolTable(build.probeOffset() + columnIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return input.newSymbolTable(build.probeOffset() + columnIndex);
        }
    }
}
