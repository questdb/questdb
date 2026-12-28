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

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.DriverSource;
import io.questdb.griffin.batch.ExchangeEvidence;
import io.questdb.griffin.batch.PipelineSink;
import io.questdb.griffin.batch.ResultInput;
import io.questdb.griffin.batch.SegmentPreparation;
import io.questdb.griffin.batch.SegmentSymbols;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The output of a blocking kernel as the input of the segment above it: a morsel is a part of the output, and the driver
 * that claims it writes its rows. The drivers of the segment under it push their rows into the kernel and merge them in
 * rounds; they run to their end before those of the segment above start, see {@link #prepare}. The input owns their
 * segment and the kernel.
 */
final class RoundsInput extends ResultInput implements PipelineSink {
    private final ObjList<Driver> drivers;
    private final RoundsKernel kernel;
    // the ordinal of the first morsel whose rows no longer matter; the segment keeps the lowest that drivers tell
    private volatile int inputEnd;
    // the tasks of the round
    private int mergeCount;
    private BatchTestHooks.@Nullable MergeObserver mergeObserver;

    /**
     * Takes {@code segment}, whose {@code driverCount} drivers produce the rows, and {@code kernel}.
     */
    RoundsInput(DriverSegment segment, RoundsKernel kernel, int driverCount) {
        super(segment);
        this.kernel = kernel;
        this.drivers = new ObjList<>(driverCount);
        for (int i = 0; i < driverCount; i++) {
            drivers.add(new Driver());
        }
    }

    @Override
    public boolean canEndInput() {
        return kernel.canEndInput();
    }

    @Override
    public boolean canOpenLate() {
        return true;
    }

    @Override
    public int combine() {
        return mergeCount = kernel.nextRound();
    }

    @Override
    public boolean finish(int driver) {
        drivers.getQuick(driver).driver.finish();
        return true;
    }

    @Override
    public void finishRead() {
        CairoException.rethrowCleanupFailure(kernel.release(freeDrivers(null)));
    }

    @Override
    public boolean merge(int part, int driver) {
        if (mergeObserver != null) {
            mergeObserver.onMerge(kernel.getMetadata(), part, mergeCount);
        }
        drivers.getQuick(driver).driver.merge(part);
        return true;
    }

    @Override
    public boolean needsInput() {
        return kernel.needsInput();
    }

    @Override
    public DriverSource newDriverSource(int driver) {
        return new Reader();
    }

    @Override
    public void push(int driver, int ordinal, BatchView batch) {
        drivers.getQuick(driver).push(ordinal, batch);
    }

    @Override
    public void readEvidence(ExchangeEvidence sink) {
        // the execution reads that of the segment, which opened with it
        kernel.readEvidence(sink);
    }

    @Override
    public boolean readsLongBatches() {
        return kernel.readsLongBatches();
    }

    @Override
    public long rowBound() {
        return kernel.rowBound();
    }

    @Override
    public @Nullable Throwable closeResult(@Nullable Throwable failure) {
        return Misc.freeBestEffort(failure, kernel);
    }

    @Override
    public int finishPrepare() {
        return kernel.countParts();
    }

    @Override
    public void onBeginOpen(BatchOpen open) {
        inputEnd = Integer.MAX_VALUE;
        for (int i = 0, n = drivers.size(); i < n; i++) {
            // the tokens of the next execution begin with its morsels
            drivers.getQuick(i).ordinal = -1;
        }
        mergeObserver = open.getExecutionContext().getCairoEngine().getBatchTestHooks().getMergeObserver();
    }

    @Override
    public void openResult(BatchOpen open) throws SqlException {
        kernel.open(segment, segment.rowBound(), segment, open.getExecutionContext());
    }

    @Override
    public boolean prepareSegment(SegmentPreparation.Host host) {
        kernel.setOutputDriverCount(host.getActiveDriverCount());
        return kernel.needsInput();
    }

    @Override
    public @Nullable Throwable releaseResult(@Nullable Throwable failure) {
        return kernel.release(freeDrivers(failure));
    }

    @Override
    public PipelineSink sink() {
        return this;
    }

    @Override
    public boolean waitsAtOpen() {
        return kernel.waitsAtOpen();
    }

    private @Nullable Throwable freeDrivers(@Nullable Throwable failure) {
        for (int i = 0, n = drivers.size(); i < n; i++) {
            failure = Misc.freeBestEffort(failure, drivers.getQuick(i).driver);
        }
        return failure;
    }

    /**
     * A driver of the segment under the kernel, which numbers its rows.
     */
    private final class Driver {
        private final RoundsKernel.Driver driver = kernel.newDriver();
        private long nextToken;
        private int ordinal = -1;

        private void push(int ordinal, BatchView batch) {
            if (ordinal != this.ordinal) {
                this.ordinal = ordinal;
                nextToken = (long) ordinal << 32;
            }
            final int end = driver.push(batch, nextToken);
            if (end < inputEnd) {
                inputEnd = end;
                segment.endInput(end);
            }
            nextToken += batch.getRowCount();
        }
    }

    /**
     * The source of a driver of the segment above the kernel, which writes the rows of the part it claimed last.
     */
    private final class Reader extends ResultInput.Reader {
        private final RoundsKernel.Reader reader = kernel.newReader();
        private final SegmentSymbols symbols = new SegmentSymbols(segment, false);

        private Reader() {
            super(kernel.getMetadata().getColumnCount());
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return symbols.getSymbolTable(columnIndex);
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            final SymbolTable st = symbols.newSymbolTable(columnIndex);
            return kernel.isNullSynthesizable(columnIndex) ? NullIncludingSymbolTable.wrapOwned(st) : st;
        }

        @Override
        public void beginPart(int part) {
            reader.begin(part);
        }

        @Override
        public void openReader(BatchOpen open) {
            symbols.open(kernel.getMetadata());
            final ObjList<SymbolTable> tables = symbols.getTables();
            for (int i = 0, n = tables.size(); i < n; i++) {
                final SymbolTable st = tables.getQuick(i);
                if (st != null && kernel.isNullSynthesizable(i)) {
                    tables.setQuick(i, NullIncludingSymbolTable.wrapOwned(st));
                }
            }
        }

        @Override
        public boolean readNext(BatchView output) {
            return reader.next(output, symbols.getTables());
        }

        @Override
        public @Nullable Throwable releaseReader(@Nullable Throwable failure) {
            return symbols.release(Misc.freeBestEffort(failure, reader));
        }
    }
}
