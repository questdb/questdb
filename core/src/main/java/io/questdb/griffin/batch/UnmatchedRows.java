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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of a RIGHT or FULL step's build or copy that no probe row matched, see {@link MatchedRows}, which the
 * drivers of a segment of their own emit once every probe finished: each input row names the first row of a range of
 * the rows, see {@link Ranges}, and the operator emits the rows of the range nothing matched, NULL in the columns of
 * the other input, whose symbol tables are those of the drivers that ran the step.
 */
final class UnmatchedRows implements BatchOperator {
    /**
     * The rows of one range, which one task of the scan reads.
     */
    static final int RANGE_ROW_COUNT = 64 * BatchRuntime.BATCH_ROW_COUNT;
    private static final BatchTraits TRAITS = BatchTraits.expandingRows().secondInput().demandTransparent();
    private final int columnCount;
    // the stage of stepSymbols whose output has the columns of this join step, before later steps or projections
    private final int probeStageIndex;
    private final BatchRecord range = new BatchRecord();
    private final MatchedRows.Reader reader;
    private final MatchedRows rows;
    // the drivers that ran the step, whose probeStageIndex stage holds the symbol tables for the other input's columns
    private final DriverSegment stepSymbols;
    private long hi;
    private boolean isRangeOpen;
    private long row;

    /**
     * Takes the reader. {@code columnCount}: the columns of the output, those of {@code rows} and of the other input.
     */
    private UnmatchedRows(MatchedRows rows, MatchedRows.Reader reader, int columnCount, DriverSegment stepSymbols, int probeStageIndex) {
        this.rows = rows;
        this.reader = reader;
        this.columnCount = columnCount;
        this.stepSymbols = stepSymbols;
        this.probeStageIndex = probeStageIndex;
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeBestEffort(null, reader);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, range));
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (!isRangeOpen) {
            range.of(input);
            range.setRow(0);
            row = range.getLong(0);
            hi = Math.min(row + RANGE_ROW_COUNT, rows.getUnmatchedScanRows());
            isRangeOpen = true;
        }
        final BatchMapping selected = output.getIntList(0);
        selected.clear();
        row = reader.selectUnmatched(row, hi, selected);
        for (int i = 0; i < columnCount; i++) {
            if (!isRowColumn(i)) {
                output.getColumn(i).ofAbsent();
            }
        }
        reader.publish(selected, output);
        output.setRowCount((int) selected.size());
        if (row < hi) {
            return Progress.HAVE_MORE_OUTPUT;
        }
        isRangeOpen = false;
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return columnCount;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return isRowColumn(columnIndex) ? reader.getSymbolTable(columnIndex - reader.getColumnOffset())
                : stepSymbols.getStageSymbolTable(probeStageIndex, columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return isRowColumn(columnIndex) ? reader.newSymbolTable(columnIndex - reader.getColumnOffset())
                : stepSymbols.newStageSymbolTable(probeStageIndex, columnIndex);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen batchOpen) throws SqlException {
        final SqlExecutionContext executionContext = batchOpen.getExecutionContext();
        reader.open(executionContext);
        isRangeOpen = false;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        isRangeOpen = false;
        return reader.release(failure);
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }

    private boolean isRowColumn(int columnIndex) {
        final int offset = reader.getColumnOffset();
        return columnIndex >= offset && columnIndex < offset + reader.getColumnCount();
    }

    /**
     * The description of the operator of the rows nothing matched of the build or copy under {@code rows}, as rows of
     * {@code columnCount} columns, whose other columns take the symbol tables of the drivers of {@code probes}.
     */
    static final class Descriptor extends OperatorDescriptor<UnmatchedRows> {
        private final int columnCount;
        private final CairoConfiguration configuration;
        private final int probeStageIndex;
        private final Handle<DriverSegment> probes;
        private final Handle<? extends MatchedRows> rows;

        Descriptor(CairoConfiguration configuration, Handle<? extends MatchedRows> rows, int columnCount, Handle<DriverSegment> probes, int probeStageIndex) {
            super(TRAITS);
            this.configuration = configuration;
            this.rows = rows;
            this.columnCount = columnCount;
            this.probes = probes;
            this.probeStageIndex = probeStageIndex;
        }

        @Override
        UnmatchedRows build(ExecutionScope scope, int driver) {
            final MatchedRows matched = scope.get(rows);
            return new UnmatchedRows(matched, matched.newUnmatchedReader(configuration, columnCount), columnCount, scope.get(probes), probeStageIndex);
        }
    }

    /**
     * The output of drivers that run a RIGHT or FULL step: the probe output, then the rows of the step's build or copy
     * that no probe row matched, which a second set of drivers emits from ranges of them once every probe finished.
     * The symbol tables are the probe output's, which cover the unmatched rows too.
     */
    static final class Outer implements BatchSource {
        private final BatchSource probe;
        private final BatchSource unmatched;
        private boolean isProbeDone;

        Outer(BatchSource probe, BatchSource unmatched) {
            this.probe = probe;
            this.unmatched = unmatched;
        }

        @Override
        public void beginOpen(BatchOpen open) throws SqlException {
            isProbeDone = false;
            probe.beginOpen(open);
            open.then(unmatched::beginOpen);
        }

        /**
         * Frees the drivers of the unmatched rows first: they read the builds and copies the segment of the probe owns.
         */
        @Override
        public void close() {
            final Throwable failure = Misc.freeBestEffort(null, unmatched);
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, probe));
        }

        @Override
        public void finishRead() {
            probe.finishRead();
            unmatched.finishRead();
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return probe.getSymbolTable(columnIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return probe.newSymbolTable(columnIndex);
        }

        @Override
        public @Nullable BatchView next() {
            if (!isProbeDone) {
                final BatchView batch = probe.next();
                if (batch != null) {
                    return batch;
                }
                isProbeDone = true;
            }
            return unmatched.next();
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            return unmatched.release(probe.release(failure));
        }

        @Override
        public void stop() {
            probe.stop();
            unmatched.stop();
        }
    }

    /**
     * The first row of each range of {@link #RANGE_ROW_COUNT} rows of a build or a copy, a row apiece, which the scan
     * for the rows no probe row matched reads after every probe finished.
     */
    static final class Ranges implements BatchSource {
        private final BatchView range = new BatchView(1, 1);
        private final MatchedRows rows;
        private long next;

        Ranges(MatchedRows rows) {
            this.rows = rows;
        }

        @Override
        public void close() {
            range.close();
        }

        @Override
        public @Nullable BatchView next() {
            if (next >= rows.getUnmatchedScanRows()) {
                return null;
            }
            final ColumnBuffer lo = range.getBuffer(0, ColumnType.LONG);
            lo.clear();
            lo.appendLong(next);
            lo.publish(range.getColumn(0), null);
            range.setRowCount(1);
            next += RANGE_ROW_COUNT;
            return range;
        }

        @Override
        public void beginOpen(BatchOpen batchOpen) {
            final SqlExecutionContext executionContext = batchOpen.getExecutionContext();
            range.open(executionContext.getMemoryTracker());
            next = 0;
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            return range.release(failure);
        }
    }
}
