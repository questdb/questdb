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

package io.questdb.griffin.batch.expr;

import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * What the {@link NativeBindings} of a program are in one execution: the values of its slots, the columns that Java
 * computes and the random sequence it draws from.
 * <p>
 * {@link #open} computes the values of the slots, see {@link NativeSlotValues}, and {@link #openState} gives them to
 * a state of the program. The states of an execution read them together and may evaluate on any thread; only a program
 * that draws from the random sequence or calls the server evaluates on one thread, in the order of its rows.
 */
public final class NativeExecutionValues implements QuietCloseable {
    // the values between the columns and the outputs of a program may take this part of what a batch may take under a
    // memory limit: they come on top of the batches, which the shares of the limit account for
    private static final int SCRATCH_PART = 32;
    private final NativeBindings bindings;
    private final ColumnView field = new ColumnView();
    private final ObjList<ColumnBuffer> fields = new ObjList<>();
    private final ServerColumns serverColumns;
    private final NativeSlotValues slots;
    private @Nullable SqlExecutionContext context;
    private boolean isOpen;

    /**
     * The values of a driver, which shares those of the slots with the other drivers of its stage and with other programs
     * where an execution builds them, see {@link FunctionInstantiator#getBatchShares}.
     */
    public NativeExecutionValues(NativeBindings bindings, FunctionInstantiator instantiator, OutputSchema input, SqlExecutionContext context) throws SqlException {
        this.bindings = bindings;
        serverColumns = new ServerColumns(bindings.getServerExpressions(), instantiator, input, context);
        try {
            final ExpressionShares shares = instantiator.getBatchShares();
            slots = shares != null ? shares.getSlots(bindings, instantiator, input, context)
                    : new NativeSlotValues(bindings.getSlots(), null, instantiator, input, context);
            slots.retain();
        } catch (Throwable th) {
            Misc.free(serverColumns, th);
            throw th;
        }
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(release(null), slots), serverColumns));
    }

    /**
     * Writes the descriptor of the field of number {@code index} that the program reads of a RECORD column, see
     * {@link NativeBindings#getFieldColumn}, for the {@code rowCount} rows of {@code records}, that column of the
     * batch: the INT each record holds, NULL where the row has none. The descriptors of the fields follow those of the
     * server columns.
     */
    public void describeField(int index, ColumnView records, int rowCount, long descriptor) {
        if (rowCount > 0 && records.getLayout() == ColumnView.LAYOUT_UNREAD) {
            throw ColumnView.unreadColumnError();
        }
        final BatchView recordFields = records.getRecordFields();
        final ColumnView source = recordFields != null ? recordFields.getColumn(bindings.getFieldIndex(index)) : null;
        if (rowCount > 0 && source != null && source.getLayout() == ColumnView.LAYOUT_UNREAD) {
            throw ColumnView.unreadColumnError();
        }
        ColumnBuffer values = fields.getQuiet(index);
        if (values == null) {
            assert context != null;
            values = new ColumnBuffer(ColumnType.INT, context.getMemoryTracker(), rowCount);
            fields.extendAndSet(index, values);
        }
        values.clear();
        final long target = values.appendFixedRows(rowCount);
        for (int row = 0; row < rowCount; row++) {
            final int record = source != null ? records.recordIndex(row) : -1;
            Unsafe.putInt(target + (long) row * Integer.BYTES, record < 0 || source.getLayout() == ColumnView.LAYOUT_ABSENT
                    ? Numbers.INT_NULL : Unsafe.getInt(source.getDataAddress() + source.physicalRow(record) * Integer.BYTES));
        }
        values.publish(field, null);
        field.describe(descriptor, ColumnType.INT);
    }

    /**
     * Evaluates the program for the {@code rowCount} rows of the columns that {@code columns} describes, into the values of
     * {@code state}, see {@link NativeExpressions#values}, and returns the rows that completed. Rows that take long
     * evaluate in several calls, between which a cancelled query ends.
     */
    public int evaluate(long state, long columns, int columnCount, int rowCount) {
        return evaluate(state, columns, columnCount, rowCount, null);
    }

    /**
     * As {@link #evaluate(long, long, int, int)}, into {@code outputs}, if any. Those of a view that publishes
     * may outlive the input.
     */
    int evaluate(long state, long columns, int columnCount, int rowCount, @Nullable NativeOutputs outputs) {
        final long values = outputs != null ? outputs.getAddress() : 0;
        final boolean isKept = outputs != null && outputs.allocation != null;
        final long random = lendRandom(state);
        try {
            long result = NativeExpressions.evaluate(state, values, columns, columnCount, rowCount, 0, isKept, scratchShare());
            while (result < 0) {
                throwIfCancelled();
                result = NativeExpressions.evaluate(state, values, columns, columnCount, rowCount, (int) ~result, isKept, scratchShare());
            }
            return (int) result;
        } finally {
            returnRandom(random);
        }
    }

    /**
     * Writes the rows for which the program holds, that of a predicate, to {@code target}, and returns how many there
     * are, see {@link NativeExpressions#filter}. A cancelled query ends as in {@link #evaluate(long, long, int, int)}.
     */
    int filter(long state, long columns, int columnCount, int rowCount, long proven, long candidates, long firstCandidate, boolean isBackward,
               boolean isFromTail, long target) {
        final long random = lendRandom(state);
        try {
            long done = NativeExpressions.filter(state, columns, columnCount, rowCount, scratchShare(), proven, candidates, firstCandidate,
                    isBackward, isFromTail, 0, target);
            while (Numbers.decodeHighInt(done) < rowCount) {
                throwIfCancelled();
                done = NativeExpressions.filter(state, columns, columnCount, rowCount, scratchShare(), proven, candidates, firstCandidate,
                        isBackward, isFromTail, done, target);
            }
            return Numbers.decodeLowInt(done);
        } finally {
            returnRandom(random);
        }
    }

    ServerColumns getServerColumns() {
        return serverColumns;
    }

    /**
     * The number of zero-copy chunks of {@code slot}, or 0 for an inline single-view slot.
     */
    int getChunkCount(int slot) {
        return slots.getChunkCount(slot);
    }

    /**
     * The number of values in chunk {@code chunkIndex} of multi-chunk {@code slot}.
     */
    int getChunkRowCount(int slot, int chunkIndex) {
        return slots.getChunkRowCount(slot, chunkIndex);
    }

    /**
     * Has {@code values} read chunk {@code chunkIndex} of multi-chunk {@code slot}.
     */
    void getChunkValues(int slot, int chunkIndex, ColumnView values) {
        slots.getChunkValues(slot, chunkIndex, values);
    }

    /**
     * The number of values of {@code slot} in the open execution.
     */
    int getValueCount(int slot) {
        return slots.getValueCount(slot);
    }

    /**
     * Has {@code values} read the values of {@code slot}, one a row, until the execution ends.
     */
    void getValues(int slot, ColumnView values) {
        slots.getValues(slot, values);
    }

    /**
     * Initializes slot operand functions without reading slot values yet, for expressions whose slot evaluation is
     * deferred until the first non-empty batch arrives.
     */
    public void init(SymbolTableSource source, SqlExecutionContext context) throws SqlException {
        try {
            if (!isOpen) {
                isOpen = true;
                this.context = context;
                slots.start();
                serverColumns.open(source, context);
            }
            slots.initFunctions(source, context);
        } catch (QueryPendingException suspended) {
            throw suspended;
        } catch (Throwable th) {
            release(th);
            throw th;
        }
    }

    /**
     * Computes the values of the slots for the execution of {@code context}, whose rows come from {@code source}, or
     * takes those another driver computed. A value that waits suspends the open with a {@link QueryPendingException};
     * the next call goes on where it waited.
     */
    public void open(SymbolTableSource source, SqlExecutionContext context) throws SqlException {
        try {
            if (!isOpen) {
                isOpen = true;
                this.context = context;
                slots.start();
                serverColumns.open(source, context);
            }
            slots.open(source, context);
        } catch (QueryPendingException suspended) {
            throw suspended;
        } catch (Throwable th) {
            release(th);
            throw th;
        }
    }

    /**
     * Gives {@code state}, a state of the program, the values of the execution and opens it. Throws the error of a
     * kernel that cannot be prepared from its values, such as a malformed pattern.
     */
    public void openState(long state) throws SqlException {
        slots.bindTo(state);
        final long random = lendRandom(state);
        try {
            do {
                NativeExpressions.open(state);
            } while (NativeExpressions.nameCharacter(state));
        } finally {
            returnRandom(random);
        }
        if (NativeExpressions.errorCount(state) > 0) {
            final long address = NativeExpressions.errors(state);
            final SqlException error = NativeExpressions.queryError(address);
            if (error != null) {
                throw error;
            }
            final RuntimeException valueError = NativeExpressions.cellError(address);
            if (valueError instanceof CairoException e && !e.isCritical()) {
                // no row holds the value, so it is the query that is wrong at the position of the value
                throw SqlException.$(e.getPosition(), e.getFlyweightMessage());
            }
            throw valueError;
        }
    }

    /**
     * Ends the execution, if one is open.
     */
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (!isOpen) {
            return failure;
        }
        isOpen = false;
        failure = serverColumns.release(slots.release(failure));
        failure = Misc.freeObjListBestEffort(failure, fields);
        fields.clear();
        context = null;
        return failure;
    }

    /**
     * The bytes that the values between the columns and the outputs may take, or 0 without a memory limit.
     */
    long scratchShare() {
        final MemoryTracker tracker = context != null ? context.getMemoryTracker() : null;
        return tracker != null && tracker.hasLimit() ? Math.max(tracker.getBudget().getBatchShare() / SCRATCH_PART, 1) : 0;
    }

    /**
     * Gives {@code state} the random sequence of the execution and returns the address where the state keeps it, or 0
     * for a program that draws nothing.
     */
    private long lendRandom(long state) {
        if (!bindings.isRandom()) {
            return 0;
        }
        assert context != null;
        final Rnd random = context.getRandom();
        final long address = NativeExpressions.random(state);
        Unsafe.putLong(address, random.getSeed0());
        Unsafe.putLong(address + Long.BYTES, random.getSeed1());
        return address;
    }

    private void returnRandom(long address) {
        if (address != 0) {
            assert context != null;
            context.getRandom().reset(Unsafe.getLong(address), Unsafe.getLong(address + Long.BYTES));
        }
    }

    private void throwIfCancelled() {
        assert context != null;
        context.getCircuitBreaker().statefulThrowExceptionIfTrippedTimeThrottled();
    }
}
