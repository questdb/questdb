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
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.codegen.JoinKeyLayout;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.engine.join.AsyncWindowJoinRecordCursorFactory.subtractSaturating;

final class BatchFrameAsof implements BatchOperator {
    // a row per master row, with the columns of its slave row
    static final BatchTraits TRAITS = BatchTraits.sameRows().secondInput();
    private final AsyncQueryErrorState error = new AsyncQueryErrorState();
    private final FrameLookup lookup;
    private final boolean lt;
    private final int masterColumns;
    private final BatchRecord masterRecord = new BatchRecord();
    private final int masterTimestamp;
    private final int slaveColumns;
    private final long tolerance;
    private SymbolTableSource input;
    private int inputRow;
    private long lastTimestamp;

    /**
     * Takes {@code slave} and {@code filter}, also when it fails to build.
     */
    BatchFrameAsof(CairoConfiguration configuration, RecordMetadata master, FrameTable slave, boolean lt, long tolerance, @Nullable Function filter,
                   @Nullable JoinKeyLayout layout, @Nullable RecordSink masterSink, @Nullable RecordSink slaveSink) {
        this.lt = lt;
        this.tolerance = tolerance;
        masterColumns = master.getColumnCount();
        masterTimestamp = master.getTimestampIndex();
        slaveColumns = slave.getMetadata().getColumnCount();
        lookup = new FrameLookup(configuration, slave, master.getColumnType(masterTimestamp), filter, null, layout, null, masterSink, slaveSink);
    }

    @Override
    public void close() {
        error.clear();
        input = null;
        final Throwable failure = Misc.freeBestEffort(null, masterRecord);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, lookup));
    }

    @Override
    public Progress execute(BatchView batch, BatchView output) {
        lookup.enterStep();
        try {
            return executeStep(batch, output);
        } finally {
            lookup.exitStep();
        }
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return masterColumns + slaveColumns;
    }

    @Override
    public SymbolTable getSymbolTable(int column) {
        return column < masterColumns ? input.getSymbolTable(column) : lookup.getSymbolTable(column - masterColumns);
    }

    @Override
    public SymbolTable newSymbolTable(int column) {
        return column < masterColumns ? input.newSymbolTable(column) : lookup.newSymbolTable(column - masterColumns);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long size, BatchOpen batchOpen) throws SqlException {
        final SqlExecutionContext context = batchOpen.getExecutionContext();
        this.input = input;
        inputRow = 0;
        lastTimestamp = Long.MIN_VALUE;
        lookup.open(input, context);
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        lookup.readEvidence(sink);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        error.clear();
        input = null;
        return lookup.release(failure);
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }

    /**
     * Matches the rows of {@code batch} within a budget, in a step of the lookup's key cache, see
     * {@link FrameLookup#enterStep()}.
     */
    private Progress executeStep(BatchView batch, BatchView output) {
        if (error.hasError()) {
            error.throwError();
        }
        masterRecord.of(batch);
        final int rowCount = batch.getRowCount();
        lookup.sizeMatches(rowCount);
        for (int budget = BatchRuntime.BATCH_ROW_COUNT; inputRow < rowCount && budget > 0; budget--) {
            masterRecord.setRow(inputRow);
            final long timestamp = lookup.scaleMaster(masterRecord.getTimestamp(masterTimestamp));
            if (timestamp < lastTimestamp && !lookup.isMatching()) {
                lookup.rewind();
            }
            lastTimestamp = timestamp;
            long match = Numbers.LONG_NULL;
            if (!lt || timestamp != Long.MIN_VALUE) {
                final long minTimestamp = tolerance == Numbers.LONG_NULL ? Long.MIN_VALUE : subtractSaturating(timestamp, tolerance);
                try {
                    if (!lookup.stepMatch(lt ? timestamp - 1 : timestamp, minTimestamp, budget, masterRecord)) {
                        break;
                    }
                    budget = lookup.remainingBudget();
                    match = lookup.matchRowId();
                } catch (RuntimeException e) {
                    BatchOperator.deferRowError(error, inputRow, e);
                    break;
                }
            }
            lookup.setMatch(inputRow, match);
            inputRow++;
        }
        if (inputRow < rowCount && !error.hasError()) {
            // the budget ran out: the rows matched so far wait for the rest of the batch, so a batch is published once
            output.setRowCount(0);
            return Progress.HAVE_MORE_OUTPUT;
        }
        for (int i = 0; i < masterColumns; i++) {
            output.getColumn(i).copyFrom(batch.getColumn(i));
        }
        output.setRowCount(inputRow);
        if (inputRow > 0) {
            lookup.publish(output, masterColumns, 0);
        }
        if (inputRow == rowCount) {
            inputRow = 0;
            return Progress.NEED_INPUT;
        }
        // the next call raises the error of the row that ends the output
        return Progress.HAVE_MORE_OUTPUT;
    }
}
