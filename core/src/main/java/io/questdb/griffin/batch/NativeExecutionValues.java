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
 * {@link #open} computes the values of the slots, see {@link NativeSlotValues}, and {@link #openState} copies them into a
 * state of the program, so the states of an execution may evaluate on any thread; only a program that draws
 * from the random sequence or calls the server evaluates on one thread, in the order of its rows.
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
     * The values of a driver, which shares those of the slots with the other drivers of its stage when the build of
     * {@code instantiator} shares scalar results, see {@link FunctionInstantiator#getBatchScalarResults}.
     */
    public NativeExecutionValues(NativeBindings bindings, FunctionInstantiator instantiator, OutputSchema input, SqlExecutionContext context) throws SqlException {
        this.bindings = bindings;
        serverColumns = new ServerColumns(bindings.getServerExpressions(), instantiator, input, context);
        try {
            final ExpressionPlanData.ScalarResults results = instantiator.getBatchScalarResults();
            slots = results != null ? results.share(bindings, instantiator, input, context)
                    : new NativeSlotValues(bindings.getSlots(), instantiator, input, context);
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
        ColumnBuffer values = fields.getQuiet(index);
        if (values == null) {
            assert context != null;
            values = new ColumnBuffer(ColumnType.INT, context.getMemoryTracker(), rowCount);
            fields.extendAndSet(index, values);
        }
        values.clear();
        final long target = values.appendFixedRows(rowCount);
        final BatchView recordFields = records.getRecordFields();
        final ColumnView source = recordFields != null ? recordFields.getColumn(bindings.getFieldIndex(index)) : null;
        for (int row = 0; row < rowCount; row++) {
            final int record = source != null ? records.recordIndex(row) : -1;
            Unsafe.putInt(target + (long) row * Integer.BYTES, record < 0 || source.getLayout() == ColumnView.LAYOUT_ABSENT
                    ? Numbers.INT_NULL : Unsafe.getInt(source.getDataAddress() + source.physicalRow(record) * Integer.BYTES));
        }
        values.publish(field, null);
        describe(descriptor, field, ColumnType.INT);
    }

    /**
     * Evaluates the program for the {@code rowCount} rows of the columns that {@code columns} describes, into the values of
     * {@code state}, see {@link NativeExpressions#values}, and returns the rows that completed.
     */
    public int evaluate(long state, long columns, int columnCount, int rowCount) {
        return evaluate(state, columns, columnCount, rowCount, null);
    }

    /**
     * As {@link #evaluate(long, long, int, int)}, into {@code outputs}, if any. Those of a view that publishes
     * may outlive the input.
     */
    int evaluate(long state, long columns, int columnCount, int rowCount, @Nullable NativeOutputs outputs) {
        final MemoryTracker limited = context != null ? context.getMemoryTracker() : null;
        final boolean isLimited = limited != null && limited.hasLimit();
        final long share = isLimited ? Math.max(limited.getBudget().getBatchShare() / SCRATCH_PART, 1) : 0;
        final long random = lendRandom(state);
        try {
            return NativeExpressions.evaluate(state, outputs != null ? outputs.getAddress() : 0, columns, columnCount, rowCount,
                    outputs != null && outputs.allocation != null, share);
        } finally {
            returnRandom(random);
        }
    }

    ServerColumns getServerColumns() {
        return serverColumns;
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
        slots.copyTo(state);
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

    /** Ends the execution, if one is open. */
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

    /** Rewinds {@code state} and the functions of the server columns for another pass over the rows. */
    public void toTop(long state) {
        NativeExpressions.toTop(state);
        serverColumns.toTop();
    }

    /** Writes the descriptor of {@code column}, whose values are of {@code type}, except for its dictionary. */
    static void describe(long descriptor, ColumnView column, int type) {
        Unsafe.setMemory(descriptor, NativeExpressions.COLUMN_DESC_SIZE, (byte) 0);
        Unsafe.putInt(descriptor + NativeExpressions.COLUMN_DESC_LAYOUT_OFFSET, column.getLayout());
        Unsafe.putInt(descriptor + NativeExpressions.COLUMN_DESC_TYPE_OFFSET, type);
        Unsafe.putLong(descriptor + NativeExpressions.COLUMN_DESC_DATA_OFFSET, column.getDataAddress());
        Unsafe.putLong(descriptor + NativeExpressions.COLUMN_DESC_DATA_SIZE_OFFSET, column.getDataSize());
        Unsafe.putLong(descriptor + NativeExpressions.COLUMN_DESC_AUX_OFFSET, column.getAuxAddress());
        Unsafe.putLong(descriptor + NativeExpressions.COLUMN_DESC_AUX_SIZE_OFFSET, column.getAuxSize());
        Unsafe.putLong(descriptor + NativeExpressions.COLUMN_DESC_INDEX_OFFSET, column.getIndexAddress());
        Unsafe.putInt(descriptor + NativeExpressions.COLUMN_DESC_IDENTITY_START_OFFSET, column.getIdentityStart());
        Unsafe.putInt(descriptor + NativeExpressions.COLUMN_DESC_IDENTITY_STEP_OFFSET, column.getIdentityStep());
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
}
