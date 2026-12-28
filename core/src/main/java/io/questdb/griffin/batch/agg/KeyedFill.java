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

import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.KeptDriver;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeFills;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Parallel and keyed FILL of a SAMPLE BY, see {@link NativeFills}. Drivers push all rows with data into per-driver
 * tables, merge them in rounds into output bucket order, and then read balanced output parts in parallel (freeing each
 * range once its parts begin).
 */
final class KeyedFill implements ExecutionMemory.Kept, RoundsKernel {
    private final NativeFill fill;
    private final @Nullable ExecutionMemory memory;
    private long address;
    private @Nullable SqlExecutionContext context;
    private @Nullable Driver firstDriver;
    private @Nullable Reader firstReader;
    private boolean hasGrid;
    private boolean isActive;
    private boolean isKept;
    private int openDrivers = 1;
    private int outputDrivers = 1;

    /**
     * Takes {@code fill}. {@code memory}: see {@link ExecutionScope#getMemory}.
     */
    KeyedFill(NativeFill fill, @Nullable ExecutionMemory memory) {
        this.fill = fill;
        this.memory = memory;
    }

    @Override
    public void close() {
        final Throwable failure = release(null);
        destroy();
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, fill));
    }

    @Override
    public void destroy() {
        if (address != 0) {
            NativeFills.destroy(address, 0);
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
        return MemoryTag.NATIVE_SAMPLE_BY_LONG_LIST;
    }

    @Override
    public void renew() {
        if (address != 0) {
            NativeFills.renew(address, memory.getExcessBytes());
        }
    }

    @Override
    public int countParts() {
        return (int) NativeFills.countParts(address);
    }

    @Override
    public RecordMetadata getMetadata() {
        return fill.getMetadata();
    }

    @Override
    public boolean isNullSynthesizable(int columnIndex) {
        return fill.isNullSynthesizable(columnIndex);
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
        final Reader reader = new Reader(firstReader == null ? memory : null);
        if (firstReader == null) {
            firstReader = reader;
        }
        return reader;
    }

    /**
     * Lays the grid of the buckets before the first round, as the first row with data anchors it and it cuts the output.
     */
    @Override
    public int nextRound() {
        if (!hasGrid) {
            if (outputDrivers != openDrivers) {
                NativeFills.setOutputDrivers(address, outputDrivers);
            }
            NativeFills.layGrid(address, fill.describeGrid(NativeFills.hasFirstBucket(address, fill.getFirstBucketAddress())));
            hasGrid = true;
        }
        final long worker = firstDriver != null ? firstDriver.state.getAddress() : 0;
        if (worker != 0) {
            firstDriver.state.setBusy(true);
            final int tasks = (int) NativeFills.nextRound(address, worker);
            firstDriver.state.setBusy(false);
            return tasks;
        }
        return (int) NativeFills.nextRound(address, 0);
    }

    @Override
    public void open(SymbolTableSource symbols, long inputSize, @Nullable DriverSegment rows, SqlExecutionContext executionContext) throws SqlException {
        fill.open(symbols, executionContext);
        context = executionContext;
        final int driverCount = rows != null ? Math.max(1, rows.getActiveDriverCount()) : 1;
        openDrivers = driverCount;
        outputDrivers = driverCount;
        if (address == 0) {
            final long allocator = ExecutionMemory.allocator(memory, MemoryTag.NATIVE_SAMPLE_BY_LONG_LIST, executionContext.getMemoryTracker());
            address = fill.createKeyed(allocator, driverCount);
            if (memory != null) {
                memory.add(this);
                isKept = true;
            }
        } else {
            try {
                fill.reopenKeyed(address, driverCount);
            } catch (Throwable th) {
                destroy();
                throw th;
            }
        }
        isActive = true;
        hasGrid = false;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        try {
            if (address != 0) {
                if (memory == null) {
                    NativeFills.destroy(address, 0);
                    address = 0;
                } else if (isActive) {
                    // the first driver gets its state back before ExecutionMemory#end renews both
                    final long driverAddr = firstDriver != null ? firstDriver.state.getAddress() : 0;
                    NativeFills.recycle(address, driverAddr);
                    // Return buffers above the idle cap immediately (e.g. on RoundsInput#finishRead)
                    // so downstream blocking operators regain MemoryTracker headroom mid-query.
                    if (memory.getBytes(MemoryTag.NATIVE_SAMPLE_BY_LONG_LIST) > ExecutionMemory.MAX_IDLE_BYTES) {
                        trimExcess(driverAddr);
                    }
                }
            }
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        } finally {
            isActive = false;
            context = null;
            openDrivers = 1;
            outputDrivers = 1;
        }
        return fill.release(failure);
    }

    private void trimExcess(long driverAddr) {
        long excess = memory.getBytes(MemoryTag.NATIVE_SAMPLE_BY_LONG_LIST) - ExecutionMemory.MAX_IDLE_BYTES;
        if (excess > 0 && driverAddr != 0 && !firstDriver.state.isBusy()) {
            NativeFills.renewDriver(driverAddr, excess);
            excess = memory.getBytes(MemoryTag.NATIVE_SAMPLE_BY_LONG_LIST) - ExecutionMemory.MAX_IDLE_BYTES;
        }
        if (excess > 0) {
            NativeFills.renew(address, excess);
            excess = memory.getBytes(MemoryTag.NATIVE_SAMPLE_BY_LONG_LIST) - ExecutionMemory.MAX_IDLE_BYTES;
        }
        final long readerAddr = firstReader != null ? firstReader.state.getAddress() : 0;
        if (excess > 0 && readerAddr != 0 && !firstReader.state.isBusy()) {
            NativeFills.renewReader(readerAddr, excess);
        }
    }

    @Override
    public void setOutputDriverCount(int driverCount) {
        outputDrivers = Math.max(1, driverCount);
    }

    @Override
    public boolean waitsAtOpen() {
        return fill.waitsAtOpen();
    }

    private final class Driver implements RoundsKernel.Driver {
        private final NativeFill.Data data;
        private final KeptDriver state;
        private long driver;

        private Driver(@Nullable ExecutionMemory memory) {
            this.data = fill.new Data(memory);
            this.state = new KeptDriver(memory, MemoryTag.NATIVE_SAMPLE_BY_LONG_LIST) {
                @Override
                public long create(long allocator) {
                    return NativeFills.createDriver(fill.getSpec(), allocator);
                }

                @Override
                public void destroy(long address) {
                    NativeFills.destroyDriver(address);
                }

                @Override
                public void renew(long address, long excess) {
                    NativeFills.renewDriver(address, excess);
                }
            };
        }

        @Override
        public void close() {
            driver = 0;
            data.release();
            state.release();
        }

        @Override
        public void finish() {
            if (driver != 0) {
                state.setBusy(true);
                NativeFills.finish(address, driver);
                state.setBusy(false);
            }
        }

        @Override
        public void merge(int task) {
            final long driver = getDriver();
            state.setBusy(true);
            NativeFills.merge(address, driver, task);
            state.setBusy(false);
        }

        @Override
        public int push(BatchView batch, long firstToken) {
            final long driver = getDriver();
            state.setBusy(true);
            if (NativeFills.push(address, driver, data.describe(batch, firstToken)) == NativeRowBatch.PROGRESS_FAILED) {
                throw NativeExpressions.cellError(NativeFills.failure(driver));
            }
            state.setBusy(false);
            return Integer.MAX_VALUE;
        }

        private long getDriver() {
            if (driver == 0) {
                driver = state.open(context);
            }
            return driver;
        }
    }

    private final class Reader implements RoundsKernel.Reader {
        private final KeptDriver state;
        private long reader;

        private Reader(@Nullable ExecutionMemory memory) {
            this.state = new KeptDriver(memory, MemoryTag.NATIVE_SAMPLE_BY_LONG_LIST) {
                @Override
                public long create(long allocator) {
                    return NativeFills.createReader(fill.getSpec(), allocator);
                }

                @Override
                public void destroy(long address) {
                    NativeFills.destroyReader(address);
                }

                @Override
                public void renew(long address, long excess) {
                    NativeFills.renewReader(address, excess);
                }
            };
        }

        @Override
        public void begin(int part) {
            if (reader == 0) {
                reader = state.open(context);
            }
            state.setBusy(true);
            NativeFills.beginPart(reader, address, part);
            state.setBusy(false);
        }

        @Override
        public void close() {
            reader = 0;
            state.release();
        }

        @Override
        public boolean next(BatchView output, ObjList<SymbolTable> symbols) {
            final NativeOutputs outputs = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
            state.setBusy(true);
            final boolean hasMore = NativeFills.read(reader, address, outputs.getAddress()) == NativeRowBatch.PROGRESS_HAS_OUTPUT;
            state.setBusy(false);
            fill.publish(outputs, output, symbols);
            return hasMore;
        }
    }
}
