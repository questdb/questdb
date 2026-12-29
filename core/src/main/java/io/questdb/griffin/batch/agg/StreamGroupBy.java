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
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeStreamGroups;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The GROUP BY of rows that arrive in the order of a key: the groups of one value of the key go out as soon as the next
 * value comes, so it keeps no more of them, and its output has the order of its input. Each driver of a segment runs one
 * over its morsels, see {@link StreamGroups}, or one operator reads the rows of a serial stage as a single morsel.
 */
final class StreamGroupBy implements BatchOperator {
    private final int driver;
    private final GroupColumns groupColumns;
    private final GroupOutput groupOutput;
    private final StreamGroups groups;
    // whether the operator reads all rows, and owns the groups
    private final boolean isSerial;
    // computes the stream key, or null for one that is a column of the rows
    private final @Nullable StreamKey key;
    private final GroupRows rows;
    private final GroupSpec spec;
    private SqlExecutionCircuitBreaker circuitBreaker;
    // the input of the last call, see GroupRows#describe
    private long description;
    // the driver of the kernel, which belongs to the groups
    private long handle;
    // whether a query, resource-group, or process memory limit is active
    private boolean hasMemoryLimit;
    private boolean isEnded;
    // whether the kernel wants the same input again, as it has more output or rows to read
    private boolean isInputPending;
    // whether a downstream LIMIT bounds output rows, so early small batches pay off
    private boolean isLimited;
    // whether all groups of the last morsel that are complete went out
    private boolean isMorselDone;
    // whether the kernel is in a morsel: to it, all those that a driver reads alone are one
    private boolean isMorselOpen;
    private long morselCount;
    // the number of the morsel behind the last one
    private long nextMorsel;

    /**
     * The stage of driver {@code driver}. {@code key}: see {@link GroupSpec#newStreamKey}, which the operator takes.
     * {@code isSerial}: the operator is the only one, reads the rows of a serial stage, and takes {@code groups}.
     * {@code memory}: that of the descriptions of the rows, which stay for the next execution then, or null.
     */
    StreamGroupBy(StreamGroups groups, int driver, @Nullable StreamKey key, boolean isSerial, @Nullable ExecutionMemory memory) {
        this.groups = groups;
        this.driver = driver;
        this.key = key;
        this.isSerial = isSerial;
        this.spec = groups.getSpec();
        this.rows = new GroupRows(spec, memory);
        this.groupColumns = spec.getColumns(0, null);
        this.groupOutput = new GroupOutput(spec);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        final SqlExecutionContext context = open.getExecutionContext();
        circuitBreaker = context.getCircuitBreaker();
        if (key != null) {
            key.open(input, context);
        }
        if (isSerial) {
            groups.open(context);
        }
        isInputPending = isEnded = isLimited = false;
        final MemoryTracker tracker = context.getMemoryTracker();
        hasMemoryLimit = tracker != null && tracker.hasLimit();
        groupOutput.open(input);
        // a group goes out in a batch of its own
        rows.open(tracker, false);
        handle = groups.openDriver(driver);
        if (key != null) {
            key.attachTo(handle);
        }
        if (isSerial) {
            openMorsel(0);
        }
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeBestEffort(Misc.freeBestEffort(release(null), rows), key);
        CairoException.rethrowCleanupFailure(isSerial ? Misc.freeBestEffort(failure, groups) : failure);
    }

    @Override
    public long demand(long outputRows) {
        if (outputRows != Long.MAX_VALUE) {
            isLimited = true;
        }
        return BatchOperator.super.demand(outputRows);
    }

    @Override
    public long enoughRows(long outputRows) {
        if (outputRows != Long.MAX_VALUE) {
            isLimited = true;
        }
        return Long.MAX_VALUE;
    }

    @Override
    public Progress drainBeforeError(BatchView output) {
        // emit only buckets that were already complete (closing any earlier different bucket from the previous morsel);
        // the open bucket is incomplete because an upstream row failed
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        final NativeOutputs batch = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
        final boolean hasMore = publish(
                NativeStreamGroups.drainBeforeError(handle, groups.getAddress(), batch.getAddress()),
                batch,
                output
        );
        return hasMore ? Progress.HAVE_MORE_OUTPUT : Progress.NEED_INPUT;
    }

    @Override
    public Progress endMorsel(BatchView output) {
        if (!isEnded) {
            if (key != null) {
                key.endMorsel();
            }
            isEnded = true;
        }
        // the others may join a driver that has yet to put out the groups of its morsel
        if (isMorselOpen && (isSerial || !groups.isAlone())) {
            endNative(isSerial ? 0 : nextMorsel);
        }
        if (next(output)) {
            return Progress.HAVE_MORE_OUTPUT;
        }
        isMorselDone = true;
        if (isSerial) {
            groups.complete();
        }
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (isInputPending) {
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        } else {
            if (key != null) {
                key.prepare(input);
            }
            description = rows.describe(input);
        }
        final NativeOutputs batch = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
        final boolean isFullBatch = !isSerial && !isLimited && !hasMemoryLimit && !groups.isAlone();
        isInputPending = publish(NativeStreamGroups.push(handle, groups.getAddress(), description, batch.getAddress(), isFullBatch), batch, output);
        return isInputPending ? Progress.HAVE_MORE_OUTPUT : Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        assert isSerial : "a driver ends its morsels";
        return endMorsel(output) == Progress.HAVE_MORE_OUTPUT ? Progress.HAVE_MORE_OUTPUT : Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return spec.getMetadata().getColumnCount();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return groupOutput.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return groupOutput.newSymbolTable(columnIndex);
    }

    @Override
    public void openMorsel(int ordinal) {
        if (key != null) {
            key.openMorsel(ordinal);
        }
        if (!isMorselOpen) {
            NativeStreamGroups.begin(handle, ordinal);
            isMorselOpen = true;
        }
        morselCount++;
        nextMorsel = ordinal + 1L;
        rows.beginMorsel(ordinal);
        isInputPending = isEnded = isMorselDone = false;
    }

    @Override
    public boolean readsLongBatches() {
        // the kernel finds the ends of the buckets in all rows of a batch at once
        return true;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        handle = 0;
        // the next execution may run fewer drivers, and counts the morsels of all, see StreamGroups#getMorselCount
        morselCount = 0;
        isMorselOpen = false;
        isMorselDone = false;
        nextMorsel = 0;
        failure = groupOutput.release(rows.release(failure));
        if (key != null) {
            failure = key.release(failure);
        }
        return isSerial ? groups.release(failure) : failure;
    }

    @Override
    public long rowBound(long inputBound) {
        return inputBound;
    }

    @Override
    public BatchTraits traits() {
        return BatchTraits.BLOCKING;
    }

    @Override
    public boolean waitsAtOpen() {
        return key != null && key.waitsAtOpen();
    }

    /**
     * Ends the morsels that the driver read alone, before others read the next ones, unless it is still in one, which it ends
     * by itself. It puts out no group for that: the last bucket waits for the driver of the next morsel.
     */
    void endLead() {
        if (isMorselOpen && isMorselDone) {
            NativeStreamGroups.leave(handle, groups.getAddress(), nextMorsel);
            isMorselOpen = false;
        }
    }

    /**
     * The morsels that the operator read.
     */
    long getMorselCount() {
        return morselCount;
    }

    /**
     * Writes the next groups that are complete to {@code output}, and returns whether there are more.
     */
    boolean next(BatchView output) {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        final NativeOutputs batch = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
        return publish(NativeStreamGroups.next(handle, groups.getAddress(), batch.getAddress()), batch, output);
    }

    /**
     * Has {@link #next} return the last bucket of an input of {@code morselCount} morsels, which all ended.
     */
    void seal(long morselCount) {
        if (isMorselOpen) {
            endNative(0);
        } else {
            NativeStreamGroups.seal(handle, groups.getAddress(), morselCount);
        }
    }

    private void endNative(long nextMorsel) {
        NativeStreamGroups.end(handle, nextMorsel);
        isMorselOpen = false;
    }

    private boolean publish(int progress, NativeOutputs batch, BatchView output) {
        if (progress == NativeRowBatch.PROGRESS_FAILED) {
            throw NativeExpressions.cellError(NativeRowBatch.failure(batch.getAddress()));
        }
        groupOutput.publish(batch, 0, groupColumns, output);
        return progress == NativeRowBatch.PROGRESS_HAS_OUTPUT;
    }
}
