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

import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.DriverBatches;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.KeptRecords;
import io.questdb.griffin.batch.NativeBatch;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeTimeJoins;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.engine.join.AbstractAsOfJoinFastRecordCursor.nullSlaveTimestamp;

/**
 * The right side of a join by time as the kernels collect it, see {@link NativeTimeJoins}: each driver keeps the rows it
 * gets, and in the rounds after that the drivers bring the rows of each key together in time order.
 */
final class TimeRows implements ExecutionMemory.Kept, QuietCloseable {
    private final DriverBatches batches;
    // null for one that no execution opened yet
    private final ObjList<Driver> drivers;
    private final @Nullable ExecutionMemory memory;
    // the values of the RECORD columns, or null when the rows have none
    private final @Nullable KeptRecords records;
    private final TimeRight right;
    // that of the WINDOW JOIN that reads the rows, or null for another join
    private final @Nullable WindowJoinSpec window;
    private long allocator;
    private int driverCount;
    private long expectedRows;
    private long extraAllocator;
    private boolean hasDictionaries;
    private boolean isDirty;
    private boolean isKept;
    private int lastDriverCount;
    private long rows;
    private long spec;

    /**
     * Takes {@code window}, unless it fails. {@code memory}: that of the descriptions of the rows and kept driver 0,
     * which stay for the next execution then, or null.
     */
    private TimeRows(TimeRight right, @Nullable WindowJoinSpec window, int driverCount, @Nullable ExecutionMemory memory) {
        this.right = right;
        this.window = window;
        this.memory = window == null || window.isFixed() ? memory : null;
        this.batches = new DriverBatches(right.metadata(), driverCount, memory);
        this.drivers = new ObjList<>(driverCount);
        drivers.setPos(driverCount);
        this.records = KeptRecords.of(right.metadata());
        this.spec = right.createSpec();
    }

    /**
     * The rows that at most {@code driverCount} drivers collect, as {@code right} describes them, for a WINDOW JOIN of
     * {@code layout}, or another join when that is null.
     */
    static TimeRows of(TimeRight right, @Nullable WindowJoinLayout layout, int driverCount, ExecutionScope scope) throws SqlException {
        final WindowJoinSpec window = layout != null ? new WindowJoinSpec(layout, scope) : null;
        try {
            return new TimeRows(right, window, driverCount, scope.getMemory());
        } catch (Throwable th) {
            Misc.free(window, th);
            throw th;
        }
    }

    @Override
    public void close() {
        destroy();
        Throwable failure = Misc.freeBestEffort(null, batches);
        failure = Misc.freeBestEffort(failure, window);
        if (spec != 0) {
            NativeTimeJoins.destroyRightSpec(spec);
            spec = 0;
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public void destroy() {
        hasDictionaries = false;
        isDirty = false;
        for (int i = 0, n = drivers.size(); i < n; i++) {
            destroyDriver(drivers.getQuick(i));
        }
        if (rows != 0) {
            NativeTimeJoins.destroyRight(rows);
            rows = 0;
        }
        if (isKept && memory != null) {
            memory.remove(this);
            isKept = false;
        }
    }

    @Override
    public int getMemoryTag() {
        return MemoryTag.NATIVE_JOIN_MAP;
    }

    @Override
    public void renew() {
        if (rows != 0) {
            NativeTimeJoins.renewRight(rows, expectedRows, 1, memory.getExcessBytes());
            lastDriverCount = 1;
            final Driver d0 = drivers.getQuick(0);
            if (d0.handle != 0) {
                NativeTimeJoins.renewRightDriver(d0.handle, rows, memory.getExcessBytes());
            }
            isDirty = false;
        }
    }

    /**
     * Begins a side of about {@code expectedRows} rows, none so far, in the place of the last one.
     */
    void begin(long expectedRows) {
        hasDictionaries = false;
        destroyExtraDrivers();
        if (records != null) {
            records.clear();
        }
        final long windowSpec = window != null ? window.get() : 0;
        if (rows == 0) {
            rows = NativeTimeJoins.createRight(spec, windowSpec, allocator, expectedRows, driverCount);
            if (memory != null && !isKept) {
                memory.add(this);
                isKept = true;
            }
            this.expectedRows = expectedRows;
            this.lastDriverCount = driverCount;
        } else if (isDirty || expectedRows != this.expectedRows || driverCount != this.lastDriverCount) {
            NativeTimeJoins.renewRight(rows, expectedRows, driverCount, 0);
            this.expectedRows = expectedRows;
            this.lastDriverCount = driverCount;
            final Driver d0 = drivers.getQuick(0);
            if (d0.handle != 0) {
                NativeTimeJoins.renewRightDriver(d0.handle, rows, 0);
            }
        }
        final Driver d0 = drivers.getQuick(0);
        if (d0.handle == 0) {
            d0.handle = NativeTimeJoins.createRightDriver(spec, windowSpec, allocator, 0);
        }
        d0.count = 0;
        d0.morsel = 0;
        for (int i = 1; i < driverCount; i++) {
            final Driver driver = drivers.getQuick(i);
            driver.handle = NativeTimeJoins.createRightDriver(spec, windowSpec, extraAllocator, i);
            driver.count = 0;
            driver.morsel = 0;
        }
        isDirty = true;
    }

    /**
     * Plans the next round, once every driver finished or every task of the last round ended, and returns its number of
     * tasks, or 0 when the rows are ready.
     */
    int combine() {
        final int columnCount = right.metadata().getColumnCount();
        if (!hasDictionaries) {
            batches.describeDictionaries(columnCount);
            hasDictionaries = true;
        }
        return NativeTimeJoins.nextRightRound(rows, batches.getDictionariesAddress(), columnCount);
    }

    /**
     * Ends the rows, which one driver collected, and runs the rounds.
     */
    void complete(SqlExecutionCircuitBreaker circuitBreaker) {
        finish(0);
        int tasks;
        while ((tasks = combine()) > 0) {
            for (int i = 0; i < tasks; i++) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                merge(i, 0);
            }
        }
    }

    /**
     * Ends the rows of {@code driver}.
     */
    void finish(int driver) {
        NativeTimeJoins.finishRight(rows, drivers.getQuick(driver).handle);
    }

    /**
     * The address of the rows, once they are ready. Raises the error of a row without a time.
     */
    long get() {
        if (NativeTimeJoins.hasNullTime(rows)) {
            throw nullSlaveTimestamp();
        }
        return rows;
    }

    /**
     * The values of the RECORD columns, or null when the rows have none.
     */
    @Nullable KeptRecords getRecords() {
        return records;
    }

    TimeRight getRight() {
        return right;
    }

    long getSpec() {
        return spec;
    }

    /**
     * The WINDOW JOIN that reads the rows, or null for another join.
     */
    @Nullable WindowJoinSpec getWindow() {
        return window;
    }

    /**
     * Runs task {@code task} of the round.
     */
    void merge(int task, int driver) {
        NativeTimeJoins.mergeRight(rows, drivers.getQuick(driver).handle, task);
    }

    /**
     * Opens the rows for the execution of {@code context}, in which {@code driverCount} drivers collect them.
     */
    void open(SqlExecutionContext context, int driverCount) throws SqlException {
        final MemoryTracker tracker = context.getMemoryTracker();
        this.driverCount = driverCount;
        allocator = ExecutionMemory.allocator(memory, MemoryTag.NATIVE_JOIN_MAP, tracker);
        extraAllocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_JOIN_MAP, tracker);
        if (window != null) {
            window.open(spec, context);
        }
        if (records != null) {
            records.open(tracker);
        }
        batches.open(tracker, driverCount);
        for (int i = 0; i < driverCount; i++) {
            if (drivers.getQuick(i) == null) {
                drivers.setQuick(i, new Driver(batches.get(i)));
            }
        }
    }

    /**
     * Has {@code driver} keep the rows of {@code batch}, which {@code source} delivered. Of rows with one time the last one
     * of the morsel with the highest {@code ordinal} is the latest.
     */
    void push(int driver, int ordinal, BatchView batch, BatchSource source) {
        drivers.getQuick(driver).push(ordinal, batch, source);
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        hasDictionaries = false;
        destroyExtraDrivers();
        if (memory == null || failure != null) {
            destroy();
        }
        failure = batches.release(failure);
        driverCount = 0;
        if (records != null) {
            failure = records.release(failure);
        }
        if (window != null) {
            window.release();
        }
        return failure;
    }

    private static void destroyDriver(@Nullable Driver driver) {
        if (driver != null && driver.handle != 0) {
            NativeTimeJoins.destroyRightDriver(driver.handle);
            driver.handle = 0;
        }
    }

    private void destroyExtraDrivers() {
        for (int i = drivers.size() - 1; i > 0; i--) {
            destroyDriver(drivers.getQuick(i));
        }
    }

    /**
     * The rows that one driver collects.
     */
    private final class Driver {
        private final NativeBatch batch;
        // the rows taken from the morsel so far
        private long count;
        private long handle;
        private int morsel;

        private Driver(NativeBatch batch) {
            this.batch = batch;
        }

        private void push(int ordinal, BatchView rowBatch, BatchSource source) {
            if (ordinal != morsel) {
                morsel = ordinal;
                count = 0;
            }
            final int rowCount = rowBatch.getRowCount();
            final long token = ((long) ordinal << 32) + count;
            count += rowCount;
            final boolean retainsPages = source.retainsNativePages();
            if (records == null) {
                push(rowBatch, retainsPages, token);
                return;
            }
            synchronized (records) {
                push(rowBatch, retainsPages, token);
            }
        }

        private void push(BatchView rowBatch, boolean retainsPages, long token) {
            if (!NativeTimeJoins.pushRight(rows, handle, batch.describeKept(rowBatch, retainsPages, records), batch.getColumnCount(), batch.getLasting(),
                    rowBatch.getRowCount(), 0, token)) {
                throw NativeExpressions.cellError(NativeTimeJoins.rightFailure(handle));
            }
        }
    }
}
