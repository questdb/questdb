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
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExchangeEvidence;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Runs a blocking {@link RoundsKernel} (such as {@link LatestOn} or {@link KeyedFill}) directly on one driver inside
 * a {@link BatchPipeline}, avoiding fan-out and extra driver segments on single-threaded plans.
 */
final class BatchRounds implements BatchOperator {
    static final BatchTraits TRAITS = BatchTraits.BLOCKING.earlyEnd();
    private final RoundsKernel.Driver driver;
    private final RoundsKernel kernel;
    // cached NullIncludingSymbolTable wrappers for columns whose synthesized rows can emit NULL
    private final ObjList<NullIncludingSymbolTable> nullSymbolTables = new ObjList<>(0);
    private final RoundsKernel.Reader reader;
    private final @Nullable DriverSegment segment;
    private final ObjList<SymbolTable> symbols = new ObjList<>();
    private SqlExecutionCircuitBreaker circuitBreaker;
    private SymbolTableSource input;
    private long inputSize;
    private boolean isKernelReleased;
    private boolean isPartOpen;
    private long nextToken;
    private int part;
    private int partCount;
    private final BatchOpen.Step openKernel = this::openKernel;

    BatchRounds(RoundsKernel kernel, @Nullable DriverSegment segment) {
        this.kernel = kernel;
        this.segment = segment;
        this.driver = kernel.newDriver();
        this.reader = kernel.newReader();
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        this.input = input;
        this.inputSize = inputSize;
        this.circuitBreaker = open.getExecutionContext().getCircuitBreaker();
        this.nextToken = 0;
        this.part = 0;
        this.partCount = -1;
        this.isKernelReleased = false;
        this.isPartOpen = false;
        final RecordMetadata metadata = kernel.getMetadata();
        symbols.setAll(metadata.getColumnCount(), null);
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (ColumnType.isSymbol(metadata.getColumnType(i))) {
                final SymbolTable st = input.getSymbolTable(i);
                symbols.setQuick(i, kernel.isNullSynthesizable(i) ? NullIncludingSymbolTable.wrapBorrowed(st, i, nullSymbolTables) : st);
            }
        }
        if (kernel.waitsAtOpen()) {
            open.await(openKernel);
        } else {
            openKernel(open);
        }
    }

    @Override
    public boolean canEndInput() {
        return kernel.canEndInput();
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, reader);
        failure = Misc.freeBestEffort(failure, driver);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, kernel));
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        final int end = driver.push(input, nextToken);
        nextToken += input.getRowCount();
        output.setRowCount(0);
        return end != Integer.MAX_VALUE ? Progress.INPUT_DONE : Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        if (partCount < 0) {
            if (kernel.needsInput()) {
                driver.finish();
                int tasks;
                while ((tasks = kernel.nextRound()) > 0) {
                    for (int i = 0; i < tasks; i++) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                        driver.merge(i);
                    }
                }
            }
            partCount = kernel.countParts();
            part = 0;
            isPartOpen = false;
        }
        while (part < partCount) {
            if (!isPartOpen) {
                reader.begin(part);
                isPartOpen = true;
            }
            final boolean hasMore = reader.next(output, symbols);
            if (!hasMore) {
                isPartOpen = false;
                part++;
            }
            if (output.getRowCount() > 0) {
                return part < partCount || hasMore || kernel instanceof KeyedFill ? Progress.HAVE_MORE_OUTPUT : Progress.FINISHED;
            }
        }
        if (kernel instanceof KeyedFill) {
            releaseKernel();
        }
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return kernel.getMetadata().getColumnCount();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return symbols.getQuick(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        final SymbolTable st = input.newSymbolTable(columnIndex);
        return kernel.isNullSynthesizable(columnIndex) ? NullIncludingSymbolTable.wrapOwned(st) : st;
    }

    @Override
    public boolean prepareInput() {
        return kernel.needsInput();
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        kernel.readEvidence(sink);
    }

    @Override
    public boolean readsLongBatches() {
        return kernel.readsLongBatches();
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (!isKernelReleased) {
            isKernelReleased = true;
            failure = Misc.freeBestEffort(failure, reader);
            failure = Misc.freeBestEffort(failure, driver);
            failure = kernel.release(failure);
        }
        symbols.clear();
        nullSymbolTables.clear();
        input = null;
        part = 0;
        partCount = -1;
        isPartOpen = false;
        return failure;
    }

    private void releaseKernel() {
        if (!isKernelReleased) {
            isKernelReleased = true;
            Throwable failure = Misc.freeBestEffort(null, reader);
            failure = Misc.freeBestEffort(failure, driver);
            CairoException.rethrowCleanupFailure(kernel.release(failure));
        }
    }

    @Override
    public long reportedSize(long inputSize) {
        return -1;
    }

    @Override
    public long rowBound(long inputBound) {
        return kernel.rowBound();
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }

    @Override
    public boolean waitsAtOpen() {
        return kernel.waitsAtOpen();
    }

    private void openKernel(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        kernel.open(input, inputSize, segment, executionContext);
    }
}
