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

import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * The slots of one program in an execution: the {@link SlotValue value} of each, and the descriptors through which the
 * states of the program read them.
 * <p>
 * The {@link NativeExecutionValues} of the drivers of a stage share one object, see {@link ExpressionShares}: the driver
 * that opens first computes the values, and the state of every driver reads them where they are, see {@link #bindTo}. An
 * execution opens its drivers one after another, and releases them once none of them runs. The object belongs to its
 * users together: the last of them that {@link #release releases} it ends the use of the values, and the last that
 * {@link #close closes} it lets go of them.
 */
final class NativeSlotValues implements QuietCloseable {
    private final SharedWork.User user = new SharedWork.User();
    // by slot
    private final ObjList<SlotValue> values;
    // the descriptors of the slots for the states, kept in ExecutionMemory or tracked by MemoryTracker
    private @Nullable KeptBlock descriptors;
    private @Nullable ExecutionMemory descriptorsMemory;
    // the slots whose operand functions have been initialized via initFunctions
    private int initCount;
    // the slots whose values the execution has: a wait for the next one suspends the open there
    private int openCount;
    // the drivers that opened the values of the current execution
    private int openUsers;
    // the drivers that share the object
    private int users;

    /**
     * With {@code shares}, equal slots of other programs share the values.
     */
    NativeSlotValues(ObjList<NativeSlot> slots, @Nullable ExpressionShares shares, FunctionInstantiator instantiator, OutputSchema input,
                     SqlExecutionContext context) throws SqlException {
        values = new ObjList<>(slots.size());
        final AsyncQueryProgressState progress = shares == null && slots.size() > 0 ? new AsyncQueryProgressState() : null;
        try {
            for (int i = 0, n = slots.size(); i < n; i++) {
                final NativeSlot slot = slots.getQuick(i);
                values.add(shares != null ? shares.getValue(slot, instantiator, input, context)
                        : new SlotValue(slot, progress, instantiator, input, context).retain());
            }
        } catch (Throwable th) {
            Misc.freeObjList(values, th);
            throw th;
        }
    }

    /**
     * Ends the use of the object by a driver that called {@link #retain}.
     */
    @Override
    public void close() {
        assert users > 0;
        if (--users == 0) {
            Throwable failure = Misc.freeBestEffort(null, descriptors);
            descriptors = null;
            descriptorsMemory = null;
            failure = Misc.freeObjListBestEffort(failure, values);
            values.clear();
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    /**
     * Gives {@code state}, a state of the program, the values {@link #open} computed, which it reads until the release.
     */
    void bindTo(long state) {
        assert openCount == values.size();
        if (openCount > 0) {
            NativeExpressions.bind(state, descriptors.getAddress(), openCount);
        }
    }

    /**
     * The number of zero-copy chunks of {@code slot}, or 0 for an inline single-view slot.
     */
    int getChunkCount(int slot) {
        return values.getQuick(slot).getChunkCount();
    }

    /**
     * The number of values in chunk {@code chunkIndex} of multi-chunk {@code slot}.
     */
    int getChunkRowCount(int slot, int chunkIndex) {
        return values.getQuick(slot).getChunkRowCount(chunkIndex);
    }

    /**
     * Has {@code values} read chunk {@code chunkIndex} of multi-chunk {@code slot}.
     */
    void getChunkValues(int slot, int chunkIndex, ColumnView values) {
        this.values.getQuick(slot).publishChunk(chunkIndex, values);
    }

    /**
     * The number of values of {@code slot} in the open execution.
     */
    int getValueCount(int slot) {
        return values.getQuick(slot).getCount();
    }

    /**
     * Has {@code values} read the values of {@code slot}, one a row, until the release.
     */
    void getValues(int slot, ColumnView values) {
        this.values.getQuick(slot).publish(values);
    }

    /**
     * Initializes the operand functions of all slots without reading their values or allocating slot buffers yet.
     */
    synchronized void initFunctions(SymbolTableSource source, SqlExecutionContext context) throws SqlException {
        for (int n = values.size(); initCount < n; initCount++) {
            values.getQuick(initCount).initFunctions(source, context);
        }
    }

    /**
     * Computes the values the execution of {@code context}, whose rows come from {@code source}, has not computed yet.
     * A value that waits, such as a sub-query, suspends the open with a {@link QueryPendingException}; the next call
     * goes on where it waited, with what the value bound and read before.
     */
    synchronized void open(SymbolTableSource source, SqlExecutionContext context) throws SqlException {
        user.of(context);
        final ExecutionMemory memory = ExecutionMemory.of(context);
        for (int n = values.size(); openCount < n; openCount++) {
            final SlotValue value = values.getQuick(openCount);
            value.open(user, source, context);
            if (descriptors == null || (openCount == 0 && descriptorsMemory != memory)) {
                Misc.free(descriptors);
                descriptors = new KeptBlock(memory);
                descriptorsMemory = memory;
            }
            final long bytes = descriptorBytes();
            final long addr = descriptors.get(bytes, context.getMemoryTracker());
            if (openCount == 0) {
                Vect.memset(addr, bytes, 0);
            }
            value.describe(addr + (long) openCount * NativeExpressions.SLOT_DESC_SIZE);
        }
    }

    /**
     * Ends the execution for a driver that called {@link #start}, and that of the program with the last of them.
     */
    synchronized @Nullable Throwable release(@Nullable Throwable failure) {
        assert openUsers > 0;
        if (--openUsers > 0) {
            return failure;
        }
        failure = Misc.freeBestEffort(failure, user);
        // the value after those that the execution has may wait, or have failed
        for (int i = 0, n = Math.min(Math.max(openCount, initCount) + 1, values.size()); i < n; i++) {
            failure = values.getQuick(i).release(user, failure);
        }
        if (descriptors != null) {
            try {
                descriptors.release();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        initCount = 0;
        openCount = 0;
        return failure;
    }

    /**
     * Adds a driver to those that share the object.
     */
    void retain() {
        users++;
    }

    /**
     * Begins the execution for a driver, before it calls {@link #open}.
     */
    synchronized void start() {
        openUsers++;
    }

    private long descriptorBytes() {
        return (long) values.size() * NativeExpressions.SLOT_DESC_SIZE;
    }
}
