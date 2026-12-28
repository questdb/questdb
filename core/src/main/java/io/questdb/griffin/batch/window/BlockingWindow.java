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

package io.questdb.griffin.batch.window;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ExchangeEvidence;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerWrapper;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * A window whose calls need all rows of a partition, on one thread: the only driver of its pipeline, or a driver whose
 * morsels hold the partitions whole. It keeps the rows of its input, or of a morsel, and puts them out with the results
 * in the same order once that ended, see {@link StoredWindow}.
 */
final class BlockingWindow implements BatchOperator {
    private final StoredWindow.Reader reader;
    private final WindowStep step;
    private final WindowSymbols symbols;
    private final StoredWindow window;
    // the parts of the round that runs, or -1 before the first round
    private int callCount = -1;
    private @Nullable SqlExecutionCircuitBreakerWrapper circuitBreaker;
    // whether the part of the result that the reader began has rows left
    private boolean hasRows;
    private int nextCall;
    // the part of the result to read next, or -1 while it is not complete
    private long nextPart = -1;

    /**
     * Takes {@code window}, that of {@code step}, for one driver.
     */
    BlockingWindow(WindowStep step, StoredWindow window) {
        this.step = step;
        this.window = window;
        this.symbols = new WindowSymbols(step);
        this.reader = window.newReader(symbols);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        final CairoEngine engine = executionContext.getCairoEngine();
        if (circuitBreaker == null) {
            circuitBreaker = new SqlExecutionCircuitBreakerWrapper(engine, engine.getConfiguration().getCircuitBreakerConfiguration());
        }
        circuitBreaker.init(executionContext.getCircuitBreaker());
        window.open(executionContext, inputSize);
        symbols.open(input);
        begin();
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, circuitBreaker);
        circuitBreaker = null;
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, window));
    }

    /**
     * Puts out the rows of the morsel, whose partitions are complete. The last batch reads them in place, so they stay
     * until the next morsel opens.
     */
    @Override
    public Progress endMorsel(BatchView output) {
        return advance(output) ? Progress.HAVE_MORE_OUTPUT : Progress.NEED_INPUT;
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        window.push(0, 0, input);
        output.setRowCount(0);
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        return advance(output) ? Progress.HAVE_MORE_OUTPUT : Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return step.getMetadata().getColumnCount();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return symbols.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return symbols.newSymbolTable(columnIndex);
    }

    @Override
    public void openMorsel(int ordinal) {
        if (callCount >= 0) {
            window.clear();
            begin();
        }
    }

    @Override
    public boolean readsLongBatches() {
        return true;
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        window.readEvidence(sink);
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        reader.release();
        return window.release(symbols.release(failure));
    }

    @Override
    public long reportedSize(long inputSize) {
        return inputSize;
    }

    @Override
    public long rowBound(long inputBound) {
        return inputBound;
    }

    // a part of a round, or a batch of rows; false with the last rows
    private boolean advance(BatchView output) {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        output.setRowCount(0);
        if (nextPart < 0) {
            if (nextCall < callCount) {
                window.merge(nextCall++, 0);
                return true;
            }
            if (callCount < 0) {
                window.finish(0);
            }
            callCount = window.combine();
            nextCall = 0;
            if (callCount == 0) {
                nextPart = 0;
            }
            return true;
        }
        if (!hasRows) {
            if (nextPart == window.getPartCount()) {
                return false;
            }
            reader.begin(nextPart++);
        }
        hasRows = reader.next(output);
        return hasRows || nextPart < window.getPartCount();
    }

    private void begin() {
        callCount = -1;
        nextCall = 0;
        nextPart = -1;
        hasRows = false;
    }
}
