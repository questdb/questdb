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

import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * What a {@link NativeSlot} holds in one execution, a value or a list of them, in native memory that the programs read
 * where it is. The programs whose slots are equal share one object, see {@link ExpressionShares}: the first that opens it
 * computes the value, and the end of the execution releases it. An object of one program ends with that program.
 */
final class SlotValue implements QuietCloseable {
    // the functions of the slot's operands
    private final ObjList<ColumnView> chunkViews = new ObjList<>();
    private final IntList chunkCounts = new IntList();
    private final ObjList<Function> functions;
    private final NativeSlot.Reader reader;
    private final NativeSlot slot;
    private final ColumnView view = new ColumnView();
    private final SharedWork work;
    // null before the first execution, and for a check
    private @Nullable ColumnBuffer buffer;
    private int chunkCount;
    private long chunkDescriptors;
    private long chunkDescriptorsBytes;
    private @Nullable MemoryTracker chunkDescriptorsTracker;
    private int count;
    private boolean isBufferOpen;
    private boolean isReadStarted;
    private int programCount;
    // the functions that are initialized
    private int readyCount;
    // the functions whose initialization began, one that failed or waits included
    private int startedCount;

    SlotValue(NativeSlot slot, AsyncQueryProgressState progress, FunctionInstantiator instantiator, OutputSchema input, SqlExecutionContext context) throws SqlException {
        this.slot = slot;
        this.work = new SharedWork(progress);
        final ObjList<BoundExpression> operands = slot.getOperands();
        functions = new ObjList<>(operands.size());
        try {
            for (int i = 0, n = operands.size(); i < n; i++) {
                functions.add(instantiator.instantiateBatchExpression(operands.getQuick(i), input, null, context, null));
            }
        } catch (Throwable th) {
            Misc.freeObjList(functions, th);
            throw th;
        }
        reader = slot.newReader();
    }

    /**
     * Ends the use of the object by a program that called {@link #retain}.
     */
    @Override
    public void close() {
        assert programCount > 0;
        if (--programCount == 0) {
            final Throwable failure = Misc.freeObjListBestEffort(end(null), functions);
            functions.clear();
            CairoException.rethrowCleanupFailure(failure);
        }
    }

    /**
     * Writes the descriptor of the slot for the states of a program to {@code descriptor}, which is zero.
     */
    void describe(long descriptor) {
        if (slot.isCheck()) {
            return;
        }
        if (chunkCount > 0) {
            assert slot.isList();
            assert chunkDescriptors != 0;
            Vect.memset(descriptor, NativeExpressions.SLOT_DESC_COUNT_OFFSET, 0);
            Unsafe.putLong(descriptor + NativeExpressions.SLOT_DESC_COUNT_OFFSET, count);
            Unsafe.putLong(descriptor + NativeExpressions.SLOT_DESC_CHUNKS_OFFSET, chunkDescriptors);
            Unsafe.putLong(descriptor + NativeExpressions.SLOT_DESC_CHUNK_COUNT_OFFSET, chunkCount);
            return;
        }
        view.describe(descriptor, slot.getType());
        if (!slot.isList()) {
            // every row reads the one value
            Unsafe.putInt(descriptor + NativeExpressions.COLUMN_DESC_IDENTITY_STEP_OFFSET, 0);
        }
        Unsafe.putLong(descriptor + NativeExpressions.SLOT_DESC_COUNT_OFFSET, count);
        Unsafe.putLong(descriptor + NativeExpressions.SLOT_DESC_CHUNKS_OFFSET, 0);
        Unsafe.putLong(descriptor + NativeExpressions.SLOT_DESC_CHUNK_COUNT_OFFSET, 0);
    }

    /**
     * Ends the execution, once no state reads the value.
     */
    @Nullable Throwable end(@Nullable Throwable failure) {
        if (startedCount > 0 || isBufferOpen || isReadStarted) {
            failure = reader.release(failure);
            for (int i = 0; i < startedCount; i++) {
                failure = Function.cursorClosed(failure, functions.getQuick(i));
            }
            failure = Misc.freeBestEffort(failure, buffer);
        }
        freeChunkDescriptors();
        for (int i = 0; i < chunkCount; i++) {
            chunkViews.getQuick(i).ofAbsent();
        }
        chunkCount = 0;
        chunkCounts.clear();
        view.ofAbsent();
        count = 0;
        isBufferOpen = false;
        isReadStarted = false;
        readyCount = 0;
        startedCount = 0;
        work.reset();
        return failure;
    }

    /**
     * The number of zero-copy chunks, or 0 when the slot publishes a single inline view.
     */
    int getChunkCount() {
        return chunkCount;
    }

    /**
     * The row count of chunk {@code chunkIndex} in a multi-chunk slot.
     */
    int getChunkRowCount(int chunkIndex) {
        return chunkCounts.getQuick(chunkIndex);
    }

    /**
     * The number of values of an open slot.
     */
    int getCount() {
        return count;
    }

    /**
     * The one value of an open slot of eight bytes.
     */
    long getLong() {
        assert count == 1;
        return Unsafe.getLong(view.getDataAddress());
    }

    /**
     * Whether a program uses the object: the last one that closes it frees its functions.
     */
    boolean isUsed() {
        return programCount > 0;
    }

    /**
     * Whether this execution opened a backing {@link ColumnBuffer} rather than publishing a zero-copy view.
     */
    boolean isBufferOpen() {
        return isBufferOpen && buffer != null;
    }

    /**
     * Has {@code values} read the values of an open slot, one a row, until the release.
     */
    void publish(ColumnView values) {
        values.copyFrom(view);
    }

    /**
     * Has {@code values} read chunk {@code chunkIndex} of a multi-chunk open slot.
     */
    void publishChunk(int chunkIndex, ColumnView values) {
        values.copyFrom(chunkViews.getQuick(chunkIndex));
    }

    /**
     * Publishes an absent (all-NULL) view without opening a {@link ColumnBuffer}.
     */
    void publishAbsent() {
        clearChunks();
        view.ofAbsent();
    }

    /**
     * Publishes the open {@link ColumnBuffer} into this slot's view.
     */
    void publishBuffer() {
        assert buffer != null;
        clearChunks();
        buffer.publish(view, null);
    }

    /**
     * Publishes zero or more retained external {@link ColumnView} chunks zero-copy.
     */
    void publishChunks(ObjList<ColumnView> views, IntList counts, int numChunks, SqlExecutionContext context) {
        clearChunks();
        if (numChunks == 0) {
            publishEmptyString();
            return;
        }
        if (numChunks == 1) {
            view.copyFrom(views.getQuick(0));
            return;
        }
        final long bytes = (long) numChunks * NativeExpressions.SLOT_CHUNK_DESC_SIZE;
        final MemoryTracker tracker = context.getMemoryTracker();
        chunkDescriptors = Unsafe.calloc(bytes, MemoryTag.NATIVE_DEFAULT, tracker);
        chunkDescriptorsBytes = bytes;
        chunkDescriptorsTracker = tracker;
        chunkCounts.clear();
        final int slotType = slot.getType();
        for (int i = 0; i < numChunks; i++) {
            ColumnView dst = chunkViews.getQuiet(i);
            if (dst == null) {
                dst = new ColumnView();
                chunkViews.extendAndSet(i, dst);
            }
            dst.copyFrom(views.getQuick(i));
            final int rows = counts.getQuick(i);
            chunkCounts.add(rows);
            final long chunkAddr = chunkDescriptors + (long) i * NativeExpressions.SLOT_CHUNK_DESC_SIZE;
            dst.describe(chunkAddr, slotType);
            Unsafe.putLong(chunkAddr + NativeExpressions.SLOT_CHUNK_DESC_COUNT_OFFSET, rows);
        }
        chunkCount = numChunks;
        view.ofAbsent();
    }

    /**
     * Publishes an empty STRING list view without opening a {@link ColumnBuffer}.
     */
    void publishEmptyString() {
        assert slot.getType() == ColumnType.STRING;
        clearChunks();
        view.of(ColumnView.LAYOUT_STRING, 0, 0, 0, 0, null);
        view.mapIdentity(0);
    }

    /**
     * Initializes the slot's operand functions without evaluating or allocating its backing buffer yet, so open-time
     * validation runs eagerly while value evaluation can be deferred until the first row arrives.
     */
    synchronized void initFunctions(SymbolTableSource source, SqlExecutionContext context) throws SqlException {
        for (int n = functions.size(); readyCount < n; readyCount++) {
            startedCount = readyCount + 1;
            functions.getQuick(readyCount).init(source, context);
        }
    }

    /**
     * Computes the value for the execution of {@code context} unless it has it. A value that waits, such as a sub-query,
     * suspends {@code program} with a {@link QueryPendingException}; its next call goes on where it waited.
     */
    void open(SharedWork.User program, SymbolTableSource source, SqlExecutionContext context) throws SqlException {
        if (!work.claim(program)) {
            return;
        }
        try {
            compute(source, context);
        } catch (QueryPendingException suspended) {
            throw suspended;
        } catch (Throwable th) {
            work.fail(th);
            throw th;
        }
        work.complete();
    }

    /**
     * Ends the use of the value by {@code program} in the execution, which keeps a shared one for the other programs.
     */
    @Nullable Throwable release(SharedWork.User program, @Nullable Throwable failure) {
        if (programCount == 1) {
            return end(failure);
        }
        work.leave(program);
        return failure;
    }

    /**
     * Adds a program to those that share the object.
     */
    SlotValue retain() {
        programCount++;
        return this;
    }

    void toPlan(PlanSink sink) {
        sink.val(functions.getQuick(0));
    }

    private void clearChunks() {
        freeChunkDescriptors();
        for (int i = 0; i < chunkCount; i++) {
            chunkViews.getQuick(i).ofAbsent();
        }
        chunkCount = 0;
        chunkCounts.clear();
    }

    private void freeChunkDescriptors() {
        if (chunkDescriptors != 0) {
            chunkDescriptors = Unsafe.free(chunkDescriptors, chunkDescriptorsBytes, MemoryTag.NATIVE_DEFAULT, chunkDescriptorsTracker);
            chunkDescriptorsBytes = 0;
            chunkDescriptorsTracker = null;
        }
    }

    private void compute(SymbolTableSource source, SqlExecutionContext context) throws SqlException {
        initFunctions(source, context);
        isReadStarted = true;
        count = reader.readInto(functions, context, this);
    }

    /**
     * Opens the buffer with room for one value, or returns it if already open for this execution.
     */
    @Nullable ColumnBuffer openBuffer(SqlExecutionContext context) {
        if (!isBufferOpen) {
            if (!slot.isCheck()) {
                if (buffer == null) {
                    buffer = new ColumnBuffer(slot.getType(), context.getMemoryTracker(), 1);
                } else {
                    buffer.reopen(context.getMemoryTracker(), 1);
                }
                buffer.clear();
            }
            isBufferOpen = true;
        }
        return buffer;
    }
}
