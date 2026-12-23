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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.BorrowedArray;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.WindowSPI;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.function.IntConsumer;

/**
 * Runs the calls of a materialized window over rows the window retains: sorts the rows by each order of its windows,
 * the row's index breaking ties, then runs each call over the rows in the order of its window. Kernels, see
 * {@link WindowKernels}, run over the partitions of the rows: the rows of one partition in the order of the window,
 * with the starts of their peer groups, see {@link WindowKernel.Run}. Legacy's functions run {@code pass1}, then
 * {@code preparePass2} and {@code pass2} for a function of two passes, row by row. The calls write the results of a row
 * at its index into the result columns, which the window publishes once every call ran. A copy of an evaluator, see
 * {@link #WindowEvaluator(WindowCalls, BatchView, WindowEvaluator)}, runs calls of its own over a partition of the rows
 * into the result columns of the evaluator it copies.
 */
public final class WindowEvaluator implements QuietCloseable, WindowSPI {
    private final WindowCalls calls;
    // the argument values of the calls by row, shared with the copies
    private final Columns columns;
    private final @Nullable Kernels kernels;
    private final ObjList<EncodedSortEntries> orders;
    private final BatchRecord record = new BatchRecord();
    private final BatchRecord recordB = new BatchRecord();
    private final Results results;
    private final BatchView rows;
    // the evaluator owns its result columns: it copies no other
    private final boolean isOwner;
    private SqlExecutionCircuitBreaker circuitBreaker;

    /**
     * The evaluator of {@code calls} over {@code rows}, rows of {@code metadata}, which the caller fills before
     * each evaluation and owns. {@code workers}: the drivers of the execution, which sort a large order in parallel.
     */
    WindowEvaluator(CairoConfiguration configuration, RecordMetadata metadata, WindowCalls calls, BatchView rows, int workers) {
        this.calls = calls;
        this.rows = rows;
        this.isOwner = true;
        this.results = new Results(calls);
        this.columns = new Columns(calls);
        this.kernels = calls instanceof WindowKernels set ? new Kernels(set, metadata.getColumnCount()) : null;
        final ObjList<IntList> orderKeys = calls.getOrderKeys();
        this.orders = new ObjList<>(orderKeys.size());
        for (int i = 0, n = orderKeys.size(); i < n; i++) {
            orders.add(new EncodedSortEntries(configuration, metadata, orderKeys.getQuick(i), false, workers));
        }
        record.of(rows);
        recordB.of(rows);
    }

    /**
     * A copy of {@code owner} that runs {@code calls}, built as the owner's are, over the rows of {@code rows}, a
     * view of the owner's rows that the caller maps before each evaluation and owns, into the owner's result columns.
     * Its orders share the ranks of symbol keys with the owner's, which open first.
     */
    WindowEvaluator(WindowCalls calls, BatchView rows, WindowEvaluator owner) {
        this.calls = calls;
        this.rows = rows;
        this.isOwner = false;
        this.results = owner.results;
        this.columns = owner.columns;
        this.kernels = calls instanceof WindowKernels set ? new Kernels(set, owner.rows.getColumnCount()) : null;
        this.orders = new ObjList<>(owner.orders.size());
        for (int i = 0, n = owner.orders.size(); i < n; i++) {
            orders.add(new EncodedSortEntries(owner.orders.getQuick(i)));
        }
        record.of(rows);
        recordB.of(rows);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, calls);
        failure = Misc.freeBestEffort(failure, record);
        failure = Misc.freeBestEffort(failure, recordB);
        failure = Misc.freeBestEffort(failure, kernels);
        failure = Misc.freeObjListBestEffort(failure, orders);
        if (isOwner) {
            failure = Misc.freeBestEffort(failure, results);
            failure = Misc.freeBestEffort(failure, columns);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public long getAddress(long recordAddress, int columnIndex) {
        return results.addresses.getQuick(columnIndex) + (recordAddress << results.shifts.getQuick(columnIndex));
    }

    @Override
    public Record getRecordAt(long recordOffset) {
        recordB.setRow((int) recordOffset);
        return recordB;
    }

    @Override
    public void putArray(long recordOffset, int columnIndex, @NotNull ArrayView value) {
        results.putArray(recordOffset, columnIndex, value);
    }

    /**
     * Allocates the result columns of {@code rowCount} rows, and the columns of the kernels' computed arguments and
     * partitions, unless they hold the results of an evaluation that a wait suspended.
     */
    void allocateResults(int rowCount) {
        assert isOwner;
        final WindowFunctions.SavedPosition saved = calls instanceof WindowFunctions functions ? functions.getSaved() : null;
        if ((saved == null || !saved.started) && (kernels == null || !kernels.isWaiting())) {
            results.allocate(rowCount);
            if (kernels != null) {
                columns.allocate(kernels.set, rowCount);
            }
        }
    }

    boolean isPeer(WindowPeerKeys keys, int a, int b) {
        return keys.isPeer(rows, record, recordB, a, b);
    }

    /**
     * Runs the calls over the rows, all of them or the {@code ordinals}, sorting them first unless
     * {@code isSorted}.
     */
    void evaluate(@Nullable DirectIntList ordinals, int rowCount, boolean isSorted) {
        if (kernels != null) {
            if (!isSorted && !kernels.isWaiting()) {
                sort(ordinals, rowCount, ordinals == null);
            }
            kernels.evaluate(ordinals, rowCount);
            return;
        }
        final WindowFunctions functions = (WindowFunctions) calls;
        final WindowFunctions.SavedPosition saved = functions.getSaved();
        if (!isSorted && (saved == null || !saved.started)) {
            sort(ordinals, rowCount, ordinals == null);
            if (saved != null) {
                saved.started = true;
            }
        }
        if (functions.firstPasses != null) {
            if (saved != null) {
                evaluateWaitingSiblings(functions, ordinals, rowCount, saved);
                return;
            }
            for (int i = 0; i < functions.firstPasses.size(); i++) {
                passTogether(functions.firstPasses.getQuick(i), ordinals, rowCount, false);
            }
            final ObjList<WindowFunctions.Pass> resultPasses = functions.secondPasses;
            assert resultPasses != null;
            for (int i = 0; i < resultPasses.size(); i++) {
                final ObjList<WindowFunction> members = resultPasses.getQuick(i).functions;
                for (int k = 0; k < members.size(); k++) {
                    members.getQuick(k).preparePass2();
                }
            }
            for (int i = 0; i < resultPasses.size(); i++) {
                passTogether(resultPasses.getQuick(i), ordinals, rowCount, true);
            }
            return;
        }
        for (int i = saved == null ? 0 : saved.function, n = functions.getCallCount(); i < n; i++) {
            final WindowFunction function = functions.getFunction(i);
            final int order = functions.getOrder(i);
            if (saved == null || saved.phase == 0) {
                pass(function, order, ordinals, rowCount, false);
                if (function.getPassCount() > WindowFunction.ONE_PASS) {
                    function.preparePass2();
                    if (saved != null) {
                        saved.phase = 1;
                    }
                }
            }
            if (function.getPassCount() > WindowFunction.ONE_PASS) {
                pass(function, order == WindowCalls.BACKWARD ? WindowCalls.FORWARD : order, ordinals, rowCount, true);
            }
            if (saved != null) {
                saved.phase = 0;
                saved.function++;
            }
        }
    }

    /**
     * The column of the results of call {@code index}, which {@link #publishResults} lays over the result memory.
     */
    ColumnView getResult(int index) {
        return results.views.getQuick(index);
    }

    /**
     * Opens the calls and the orders for an execution over {@code input}, which check {@code circuitBreaker}; an
     * owner's result columns take memory from the execution's tracker.
     */
    void open(SymbolTableSource input, SqlExecutionContext executionContext, SqlExecutionCircuitBreaker circuitBreaker) throws SqlException {
        this.circuitBreaker = circuitBreaker;
        calls.open(input, executionContext, circuitBreaker);
        for (int i = 0, n = orders.size(); i < n; i++) {
            orders.getQuick(i).open(input, executionContext);
        }
        if (kernels != null) {
            kernels.open(executionContext.getMemoryTracker());
        }
        if (isOwner) {
            results.open(executionContext.getMemoryTracker());
            columns.open(executionContext.getMemoryTracker());
        }
    }

    /**
     * Lays the columns of the results of {@code rowCount} rows over the result memory, see {@link #getResult}.
     */
    void publishResults(int rowCount) {
        assert isOwner;
        results.publish(rowCount, calls);
    }

    /**
     * Releases the execution, keeping {@code failure} primary: the calls, the memory of the orders and of the kernels'
     * runs and, of an owner, the result memory.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        failure = calls.release(failure);
        failure = Misc.freeObjListAndKeepObjectsBestEffort(failure, orders);
        if (kernels != null) {
            failure = kernels.release(failure);
        }
        if (isOwner) {
            failure = results.release(failure);
            failure = columns.release(failure);
        }
        circuitBreaker = null;
        return failure;
    }

    /**
     * Sorts the rows, all of them or the {@code ordinals}, by each order of the windows, in parallel bucket tasks
     * where {@code isParallel} and they are many.
     */
    void sort(@Nullable DirectIntList ordinals, int rowCount, boolean isParallel) {
        for (int i = 0, n = orders.size(); i < n; i++) {
            orders.getQuick(i).sortRows(rows, record, ordinals, rowCount, circuitBreaker, isParallel);
        }
    }

    /** Visits the source fields of one cached record in its public copy order. */
    static void checkCopiedInputErrors(BatchView rows, IntList sources, int row) {
        for (int i = 0, n = sources.size(); i < n; i++) {
            final int column = sources.getQuick(i);
            if (column >= 0) {
                final long error = rows.getColumn(column).errorAddress(row);
                if (error != 0) {
                    throw NativeExpressions.cellError(error);
                }
            }
        }
    }

    private static void resize(DirectIntList list, long size) {
        list.clear();
        list.ensureCapacity(size);
        list.setPos(size);
    }

    /** Members of a retained traversal consume the current row in SELECT order. */
    private void evaluateWaitingSiblings(WindowFunctions functions, @Nullable DirectIntList ordinals, int rowCount,
                                         WindowFunctions.SavedPosition saved) {
        assert functions.firstPasses != null && functions.secondPasses != null;
        if (saved.phase == 0) {
            runWaitingGroups(functions.firstPasses, ordinals, rowCount, false, saved);
            saved.nextPhase();
        }
        if (saved.phase == 1) {
            for (; saved.group < functions.secondPasses.size(); saved.group++) {
                final ObjList<WindowFunction> members = functions.secondPasses.getQuick(saved.group).functions;
                for (; saved.function < members.size(); saved.function++) {
                    members.getQuick(saved.function).preparePass2();
                }
                saved.function = 0;
            }
            saved.nextPhase();
        }
        if (saved.phase == 2) {
            runWaitingGroups(functions.secondPasses, ordinals, rowCount, true, saved);
            saved.nextPhase();
        }
    }

    /** Resume at the exact function of the selected row and traversal whose argument was pending. */
    private void runWaitingGroups(ObjList<WindowFunctions.Pass> passes, @Nullable DirectIntList ordinals, int rowCount,
                             boolean isPass2, WindowFunctions.SavedPosition saved) {
        int group = saved.group;
        int index = saved.row;
        int member = saved.function;
        try {
            for (; group < passes.size(); group++) {
                final WindowFunctions.Pass pass = passes.getQuick(group);
                final EncodedSortEntries sorted = pass.order >= 0 ? orders.getQuick(pass.order) : null;
                final ObjList<WindowFunction> members = pass.functions;
                final int memberCount = members.size();
                final WindowFunction first = members.getQuick(0);
                for (; index < rowCount; index++) {
                    final int position = pass.order == WindowCalls.BACKWARD ? rowCount - 1 - index : index;
                    final int row = sorted != null ? sorted.rowAt(index) : ordinals == null ? position : ordinals.get(position);
                    record.setRow(row);
                    if (member == 0) {
                        visitBoundMember(first, row, isPass2);
                        member = 1;
                    }
                    for (; member < memberCount; member++) {
                        visitBoundMember(members.getQuick(member), row, isPass2);
                    }
                    // Each call owns its operand memoizers. They expire together after the completed row.
                    saved.clearArguments();
                    member = 0;
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                index = 0;
            }
        } catch (QueryPendingException pending) {
            saved.group = group;
            saved.row = index;
            saved.function = member;
            throw pending;
        }
    }

    private void passTogether(WindowFunctions.Pass pass, @Nullable DirectIntList ordinals, int rowCount, boolean isPass2) {
        final EncodedSortEntries sorted = pass.order >= 0 ? orders.getQuick(pass.order) : null;
        final ObjList<WindowFunction> members = pass.functions;
        final int memberCount = members.size();
        final WindowFunction first = members.getQuick(0);
        if (memberCount == 1) {
            pass(first, pass.order, ordinals, rowCount, isPass2);
            return;
        }
        for (int i = 0; i < rowCount; i++) {
            final int index = pass.order == WindowCalls.BACKWARD ? rowCount - 1 - i : i;
            final int row = sorted != null ? sorted.rowAt(i) : ordinals == null ? index : ordinals.get(index);
            record.setRow(row);
            visitBoundMember(first, row, isPass2);
            for (int k = 1; k < memberCount; k++) {
                visitBoundMember(members.getQuick(k), row, isPass2);
            }
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        }
    }

    private void visitBoundMember(WindowFunction function, int row, boolean isPass2) {
        if (isPass2) {
            function.pass2(record, row, this);
        } else {
            function.pass1(record, row, this);
        }
    }

    private void pass(WindowFunction function, int order, @Nullable DirectIntList ordinals, int rowCount, boolean isPass2) {
        final WindowFunctions.SavedPosition saved = ((WindowFunctions) calls).getSaved();
        final EncodedSortEntries sorted = order >= 0 ? orders.getQuick(order) : null;
        for (int i = saved == null ? 0 : saved.row; i < rowCount; i++) {
            final int index = order == WindowCalls.BACKWARD ? rowCount - 1 - i : i;
            final int row = sorted != null ? sorted.rowAt(i) : ordinals == null ? index : ordinals.get(index);
            record.setRow(row);
            if (isPass2) {
                function.pass2(record, row, this);
            } else {
                function.pass1(record, row, this);
            }
            if (saved != null) {
                saved.clearArguments();
                saved.row++;
            }
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        }
        if (saved != null) {
            saved.row = 0;
        }
    }

    /**
     * The columns of the kernels' calls by retained row, which the owner allocates and its copies fill for their own
     * rows: the values of each computed argument, and the dense index of each row's partition for each PARTITION BY.
     */
    private static final class Columns implements QuietCloseable {
        private static final long PAGE_SIZE = 64 * 1024;
        private final ObjList<DirectIntList> partitions = new ObjList<>();
        private final LongList valueAddresses = new LongList();
        private final ObjList<MemoryCARW> values = new ObjList<>();

        private Columns(WindowCalls calls) {
            if (calls instanceof WindowKernels set && !set.streamsSortedCalls()) {
                for (int i = 0, n = set.getCallCount(); i < n; i++) {
                    final boolean keepsValues = !set.producesInInputPass(i)
                            || set.getKernel(i) instanceof WindowDecimalKernels.Accumulate decimal && decimal.isExcluding;
                    for (int a = 0; a < WindowKernels.ARGUMENTS; a++) {
                        values.add(keepsValues && set.getArgumentType(i, a) != ColumnType.UNDEFINED && set.getDirectColumn(i, a) < 0
                                ? new MemoryCARWImpl(PAGE_SIZE, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT) : null);
                    }
                }
                for (int s = 0, n = set.getSpecCount(); s < n; s++) {
                    partitions.add(set.getKeys(s) != null && !set.capturesLastInResultColumn() ? new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true) : null);
                }
                valueAddresses.setPos(values.size());
            }
        }

        @Override
        public void close() {
            Throwable failure = Misc.freeObjListBestEffort(null, values);
            CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(failure, partitions));
        }

        private void allocate(WindowKernels set, int rowCount) {
            for (int i = 0, n = values.size(); i < n; i++) {
                final MemoryCARW column = values.getQuick(i);
                if (column != null) {
                    column.jumpTo(0);
                    final int type = set.getArgumentType(i / WindowKernels.ARGUMENTS, i % WindowKernels.ARGUMENTS);
                    valueAddresses.setQuick(i, column.appendAddressFor((long) rowCount << AggregateArguments.shiftOf(type)));
                }
            }
            for (int s = 0, n = partitions.size(); s < n; s++) {
                final DirectIntList partition = partitions.getQuick(s);
                if (partition != null) {
                    resize(partition, rowCount);
                }
            }
        }

        private void open(MemoryTracker memoryTracker) {
            for (int i = 0, n = values.size(); i < n; i++) {
                final MemoryCARW column = values.getQuick(i);
                if (column != null) {
                    column.setMemoryTracker(memoryTracker);
                }
            }
            for (int s = 0, n = partitions.size(); s < n; s++) {
                final DirectIntList partition = partitions.getQuick(s);
                if (partition != null) {
                    partition.setMemoryTracker(memoryTracker);
                    partition.reopen();
                }
            }
        }

        private @Nullable Throwable release(@Nullable Throwable failure) {
            failure = Misc.freeObjListAndKeepObjectsBestEffort(failure, values);
            return Misc.freeObjListAndKeepObjectsBestEffort(failure, partitions);
        }
    }

    /**
     * The kernels' evaluation of an evaluator's rows: computes the arguments and the partitions of its rows, then, for
     * each call, lays the rows out in the order of its window and either reduces every partition at once, see
     * {@link WindowKernel#reduce}, or lays the rows out partition by partition, finds the starts of their peer groups
     * where the call reads them, and runs the call's kernel over each partition.
     */
    private final class Kernels implements QuietCloseable {
        private static final int KEY_CACHE_SIZE = 64;
        private final BatchView chunk;
        private final DirectIntList chunkRows = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
        // a batch of rows that streamSorted streams: their partition records, values, timestamps and results
        private final WindowKernel.Batch chunkBatch = new WindowKernel.Batch();
        private final DirectLongList chunkBuffers = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
        private final DirectIntList counts = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
        // the partition count of each PARTITION BY over the evaluator's rows
        private final IntList partitionCounts = new IntList();
        private final DirectIntList peers = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
        private final WindowKernel.Reduction reduction = new WindowKernel.Reduction();
        private final DirectLongList reductions = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
        private final WindowKernel.Run run = new WindowKernel.Run(results);
        private final @Nullable IntConsumer readFollowingInput;
        // the evaluator's rows in the order of a window, partition by partition
        private final DirectIntList runRows = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
        private final DirectLongList scratch = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
        // the evaluator's rows in the order of a window
        private final DirectIntList sequence = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
        private final WindowKernels set;
        // The offset of each one-pass call's partition records in reductions during a mixed retained pass.
        private final long @Nullable [] inputStates;
        private long[] intKeyIds;
        // whether sequence holds the rows in the order laidOrder names
        private boolean isLaid;
        // the order and the direction of the call the evaluation runs, the PARTITION BY runRows holds, and the call and
        // the PARTITION BY whose peers peers holds
        private int laidOrder;
        private int laidSpec;
        private int peersCall;
        private int peersSpec;
        // On WAL suspension the completed slots, partition states and results stay with the retained input.
        private int followingCall;
        private int followingPass = -1;
        private int followingRemaining;
        private int followingRow;
        private int waitingPass = -1;
        private int waitingRow;
        private int waitingSlot;

        private Kernels(WindowKernels set, int columnCount) {
            this.set = set;
            this.readFollowingInput = set.preparesRetainedInputs() ? this::readFollowingInput : null;
            long[] states = null;
            for (int i = 0, n = set.getCallCount(); i < n; i++) {
                if (set.producesInInputPass(i)) {
                    states = new long[n];
                    break;
                }
            }
            this.inputStates = states;
            this.chunk = new BatchView(columnCount);
        }

        @Override
        public void close() {
            Misc.free(chunk);
            Misc.free(chunkRows);
            Misc.free(chunkBuffers);
            Misc.free(counts);
            Misc.free(peers);
            Misc.free(reductions);
            Misc.free(runRows);
            Misc.free(scratch);
            Misc.free(sequence);
        }

        private static void resizeBytes(DirectLongList list, long size) {
            list.clear();
            list.ensureCapacity((size + 7) >>> 3);
        }

        /** A single whole SUM reads its key and then its DECIMAL value at each delivered row. */
        private void addWholeDecimalRows(long inOrder, int count, int i, boolean resumingValue) {
            assert inputStates != null;
            final WindowDecimalKernels.Accumulate decimal = (WindowDecimalKernels.Accumulate) set.getKernel(0);
            final DirectIntList ids = columns.partitions.getQuick(0);
            final WindowRowValue value = set.getRowValue(0);
            final int shift = ColumnType.pow2SizeOf(decimal.inputTag);
            final int stateSize = decimal.stateSize();
            final long stored = values(0, 0);
            final boolean checksCopiedInputs = set.copiedInputColumns != null && rows.hasRowErrors();
            if (value != null) {
                if (!resumingValue) {
                    value.of(rows);
                }
                resizeBytes(chunkBuffers, 1L << shift);
            }
            try {
                for (; i < count; i++) {
                    final int row = inOrder == 0 ? i : Unsafe.getInt(inOrder + ((long) i << 2));
                    if (!resumingValue) {
                        if (checksCopiedInputs) {
                            checkCopiedInputErrors(row);
                        }
                        recordWholeInputPartition(row);
                    }
                    resumingValue = false;
                    final long operand;
                    if (value != null) {
                        operand = chunkBuffers.getAddress();
                        value.write(row, operand);
                    } else {
                        operand = stored + ((long) row << shift);
                    }
                    final long state = reductions.getAddress() + inputStates[0] + (long) ids.get(row) * stateSize;
                    if (!decimal.add(state, operand)) {
                        decimal.raise();
                    }
                    if ((i & 2047) == 2047) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                }
            } catch (QueryPendingException pending) {
                waitingPass = 0;
                waitingRow = i;
                throw pending;
            }
        }

        /** A whole AVG first needs its partition after a non-NULL operand. */
        private void addWholeDecimalAverageRows(long inOrder, int count, int i, boolean resumingValue) {
            assert inputStates != null;
            final WindowDecimalKernels.Accumulate decimal = (WindowDecimalKernels.Accumulate) set.getKernel(0);
            final DirectIntList ids = columns.partitions.getQuick(0);
            final WindowRowValue value = set.getRowValue(0);
            final int shift = ColumnType.pow2SizeOf(decimal.inputTag);
            final int stateSize = decimal.stateSize();
            final boolean checksCopiedInputs = set.copiedInputColumns != null && rows.hasRowErrors();
            final ColumnView input = value == null ? rows.getColumn(set.getDirectColumn(0, 0)) : null;
            final long stored = input == null ? 0 : input.contiguousAddress(shift);
            if (input != null && stored == 0) {
                bindRowSelection();
            }
            if (value != null) {
                if (!resumingValue) {
                    value.of(rows);
                }
                resizeBytes(chunkBuffers, 1L << shift);
            }
            try {
                for (; i < count; i++) {
                    final int row = inOrder == 0 ? i : Unsafe.getInt(inOrder + ((long) i << 2));
                    if (checksCopiedInputs && !resumingValue) {
                        checkCopiedInputErrors(row);
                    }
                    resumingValue = false;
                    final long operand;
                    if (value != null) {
                        operand = chunkBuffers.getAddress();
                        value.write(row, operand);
                    } else if (stored != 0) {
                        operand = stored + ((long) row << shift);
                    } else {
                        final AggregateArguments arguments = set.getArguments();
                        assert arguments != null;
                        final int slot = WindowKernels.slot(0, 0);
                        chunkRows.set(0, row);
                        if (arguments.prepareWindowSlot(slot, chunk, 1) == 0) {
                            throw arguments.failure(slot, 0);
                        }
                        operand = arguments.values(slot, 0);
                    }
                    if (WindowValues.isNull(decimal.inputTag, operand)) {
                        ids.set(row, -1);
                    } else {
                        recordWholeInputPartition(row);
                        final long state = reductions.getAddress() + inputStates[0] + (long) ids.get(row) * stateSize;
                        if (!decimal.add(state, operand)) {
                            decimal.raise();
                        }
                    }
                    if ((i & 2047) == 2047) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                }
            } catch (QueryPendingException pending) {
                waitingPass = 0;
                waitingRow = i;
                throw pending;
            }
        }

        /** A NULL operand first needs its partition when AVG publishes this physical row. */
        private void publishWholeDecimalAverage(WindowDecimalKernels.Accumulate decimal, @Nullable DirectIntList ordinals, int count) {
            assert inputStates != null;
            final long inOrder = layOut(ordinals, count, set.getOrder(0), false, false);
            final DirectIntList ids = columns.partitions.getQuick(0);
            final long target = results.addresses.getQuick(0);
            final int shift = results.shifts.getQuick(0);
            for (int i = 0; i < count; i++) {
                final int row = inOrder == 0 ? i : Unsafe.getInt(inOrder + ((long) i << 2));
                if (ids.get(row) < 0) {
                    recordWholeInputPartition(row);
                }
                final long state = reductions.getAddress() + inputStates[0] + (long) ids.get(row) * decimal.stateSize();
                decimal.publishValue(state, target + ((long) row << shift));
                if ((i & 2047) == 2047) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
            }
        }

        private void bindChunk(long inOrder, int lo, int size) {
            for (int c = 0, n = rows.getColumnCount(); c < n; c++) {
                final ColumnView column = chunk.getColumn(c);
                if (inOrder == 0) {
                    column.copyFrom(rows.getColumn(c), lo);
                } else {
                    column.copyFrom(rows.getColumn(c));
                    column.mapIndexed(inOrder + ((long) lo << 2));
                }
            }
            chunk.setRowCount(size);
        }

        private void bindRowSelection() {
            resize(chunkRows, 1);
            bindChunk(chunkRows.getAddress(), 0, 1);
        }

        /**
         * A backward LAST RESPECT reads each partition's terminal value once. Its output cell keeps the
         * value through the rest of the traversal, including across a suspension while reading it.
         */
        private void captureLastInResultColumn(@Nullable DirectIntList ordinals, int count) {
            final WindowPartitionKeys keys = set.getKeys(0);
            final WindowRowValue value = set.getRowValue(0);
            assert keys != null && value != null;
            final int order = set.getOrder(0);
            final EncodedSortEntries sorted = order >= 0 ? orders.getQuick(order) : null;
            final long output = results.addresses.getQuick(0);
            final int shift = results.shifts.getQuick(0);
            boolean resumingValue = waitingPass >= 0;
            int i = resumingValue ? waitingRow : count - 1;
            if (!resumingValue) {
                value.of(rows);
            }
            waitingPass = -1;
            try {
                for (; i >= 0; i--) {
                    if ((i & 2047) == 0) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                    final int row = sorted != null ? sorted.rowAt(count - 1 - i) : ordinals == null ? i : ordinals.get(i);
                    final long target = output + ((long) row << shift);
                    if (!resumingValue) {
                        record.setRow(row);
                        final MapValue partition = keys.valueOf(record);
                        if (!partition.isNew()) {
                            WindowValues.copy(1 << shift, output + (partition.getLong(0) << shift), target);
                            continue;
                        }
                        partition.putLong(0, row);
                    }
                    resumingValue = false;
                    value.write(row, target);
                }
            } catch (QueryPendingException pending) {
                waitingPass = 0;
                waitingRow = i;
                throw pending;
            }
        }

        private void computeArguments(@Nullable DirectIntList ordinals, int count) {
            final AggregateArguments arguments = set.getArguments();
            boolean isComputed = false;
            for (int i = 0, n = columns.values.size(); i < n && !isComputed; i++) {
                isComputed = columns.values.getQuick(i) != null;
            }
            if (!isComputed) {
                return;
            }
            assert arguments != null;
            for (int c = 0, n = rows.getColumnCount(); c < n; c++) {
                chunk.getColumn(c).copyFrom(rows.getColumn(c));
            }
            for (int lo = 0; lo < count; lo += BatchRuntime.BATCH_ROW_COUNT) {
                final int size = Math.min(BatchRuntime.BATCH_ROW_COUNT, count - lo);
                resize(chunkRows, size);
                for (int i = 0; i < size; i++) {
                    Unsafe.putInt(chunkRows.getAddress() + ((long) i << 2), ordinals == null ? lo + i : ordinals.get(lo + i));
                }
                for (int c = 0, n = rows.getColumnCount(); c < n; c++) {
                    chunk.getColumn(c).mapIndexed(chunkRows.getAddress());
                }
                chunk.setRowCount(size);
                final int stop = arguments.prepareRows(chunk, size);
                if (stop < size) {
                    arguments.raise(stop);
                }
                for (int slot = 0, n = columns.values.size(); slot < n; slot++) {
                    if (columns.values.getQuick(slot) != null) {
                        final int type = set.getArgumentType(slot / WindowKernels.ARGUMENTS, slot % WindowKernels.ARGUMENTS);
                        final int width = WindowValues.widthOf(type);
                        final int shift = AggregateArguments.shiftOf(type);
                        final long source = arguments.values(slot, 0);
                        final long target = columns.valueAddresses.getQuick(slot);
                        for (int i = 0; i < size; i++) {
                            WindowValues.copy(width, source + ((long) i << shift), target + ((long) chunkRows.get(i) << shift));
                        }
                    }
                }
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            for (int c = 0, n = rows.getColumnCount(); c < n; c++) {
                chunk.getColumn(c).ofAbsent();
            }
        }

        /**
         * Fills retained argument columns in the order the window visits their rows. A lone infallible argument can
         * fill a batch. Calls that share a pass read their arguments in projection order before visiting the next row.
         */
        private void computeArgumentsInWindowOrder(@Nullable DirectIntList ordinals, int count) {
            final AggregateArguments arguments = set.getArguments();
            final ObjList<WindowKernels.Pass> passes = set.getPasses();
            final boolean hasErrors = rows.hasRowErrors();
            final int mixedCall = set.wholeInputKeyCall;
            final int countKeyCall = set.mixedPairReadsKeyAfterValues ? set.independentWholeCount : mixedCall;
            final int countSlot = countKeyCall >= 0 ? WindowKernels.slot(countKeyCall, 0) : Integer.MIN_VALUE;
            final int countAllEvent = countKeyCall >= 0 && set.getArgumentType(countKeyCall, 0) == ColumnType.UNDEFINED
                    ? -countKeyCall - 1 : Integer.MIN_VALUE;
            final int secondPairSlot = set.mixedPairReadsKeyAfterValues ? WindowKernels.slot(mixedCall, 1) : Integer.MIN_VALUE;
            final long firstPairValues = set.mixedPairReadsKeyAfterValues ? values(mixedCall, 0) : 0;
            final long secondPairValues = set.mixedPairReadsKeyAfterValues ? values(mixedCall, 1) : 0;
            final AggregateArguments.ByRow firstPairInput;
            final AggregateArguments.ByRow secondPairInput;
            if (set.mixedPairReadsKeyAfterValues && !hasErrors) {
                assert arguments != null;
                firstPairInput = arguments.windowDoubleInput(secondPairSlot - 1);
                secondPairInput = arguments.windowDoubleInput(secondPairSlot);
                if (waitingPass < 0) {
                    if (firstPairInput != null) {
                        firstPairInput.bind(rows);
                    }
                    if (secondPairInput != null) {
                        secondPairInput.bind(rows);
                    }
                }
            } else {
                firstPairInput = null;
                secondPairInput = null;
            }
            boolean resumingOperand = waitingPass >= 0;
            int p = Math.max(0, waitingPass);
            int lo = waitingPass < 0 ? 0 : waitingRow;
            int a = waitingPass < 0 ? 0 : waitingSlot;
            waitingPass = -1;
            if (set.accumulatesWholeDecimalWithKey()) {
                final WindowDecimalKernels.Accumulate decimal = (WindowDecimalKernels.Accumulate) set.getKernel(0);
                if (!resumingOperand) {
                    isLaid = false;
                }
                final long inOrder = layOut(ordinals, count, set.getOrder(0), false, false);
                if (decimal.op != WindowDecimalKernels.SUM) {
                    addWholeDecimalAverageRows(inOrder, count, lo, resumingOperand);
                    return;
                }
                if (!hasErrors || set.getRowValue(0) != null) {
                    addWholeDecimalRows(inOrder, count, lo, resumingOperand);
                    return;
                }
            }
            if (!hasErrors && set.readsWholeValuesBeforeKey() && set.getArgumentType(0, 1) == ColumnType.DOUBLE
                    && readWholeDoublePairs(ordinals, count, lo, a, resumingOperand)) {
                return;
            }
            try {
                for (; p < passes.size(); p++) {
                    final WindowKernels.Pass pass = passes.getQuick(p);
                    if (pass.slots.size() == 0) {
                        continue;
                    }
                    isLaid = false;
                    final long inOrder = layOut(ordinals, count, pass.order, false, false);
                    if (!hasErrors && !set.readsWholeKeyWithValue() && reduceStoredDecimals(pass, ordinals, inOrder, count)) {
                        continue;
                    }
                    final int batchSize = pass.canBatchArguments && !hasErrors ? BatchRuntime.BATCH_ROW_COUNT : 1;
                    if (batchSize == 1) {
                        bindRowSelection();
                    }
                    for (; lo < count; lo += batchSize) {
                        final int size = Math.min(batchSize, count - lo);
                        if (batchSize == 1) {
                            final int row = inOrder == 0 ? lo : Unsafe.getInt(inOrder + ((long) lo << 2));
                            chunkRows.set(0, row);
                            if (hasErrors && set.copiedInputColumns != null && !resumingOperand && p == 0) {
                                checkCopiedInputErrors(row);
                            }
                            if (set.readsWholeKeyWithValue() && !set.readsWholeValuesBeforeKey()) {
                                if (!resumingOperand) {
                                    recordWholeInputPartition(row);
                                }
                                resumingOperand = false;
                            }
                        } else {
                            bindChunk(inOrder, lo, size);
                        }
                        for (; a < pass.slots.size(); a++) {
                            final int slot = pass.slots.getQuick(a);
                            if (countKeyCall >= 0) {
                                if (!resumingOperand && (slot == countSlot || slot == countAllEvent)) {
                                    assert size == 1;
                                    final int row = inOrder == 0 ? lo : Unsafe.getInt(inOrder + ((long) lo << 2));
                                    final int spec = set.getSpec(countKeyCall);
                                    final WindowPartitionKeys keys = set.getKeys(spec);
                                    assert keys != null;
                                    record.setRow(row);
                                    recordPartition(keys, spec, row);
                                }
                                resumingOperand = false;
                            }
                            if (slot < 0) {
                                final int row = inOrder == 0 ? lo : Unsafe.getInt(inOrder + ((long) lo << 2));
                                if (slot != countAllEvent) {
                                    streamInputRow(-slot - 1, row);
                                }
                                continue;
                            }
                            final int call = slot / WindowKernels.ARGUMENTS;
                            if (inputStates != null && slot == WindowKernels.slot(call, 0)
                                    && set.getKernel(call) instanceof WindowOffsetKernels.Offset offset && offset.readsDefaultFirst) {
                                assert size == 1 && inputStates[call] != 0;
                                final int row = inOrder == 0 ? lo : Unsafe.getInt(inOrder + ((long) lo << 2));
                                final long output = results.addresses.getQuick(call) + ((long) row << results.shifts.getQuick(call));
                                final WindowRowValue value = set.getRowValue(call);
                                if (!offset.prepareDefault(value, chunk, reductions.getAddress() + inputStates[call], output)) {
                                    value.raise(0);
                                }
                            }
                            final boolean isComputed = columns.values.getQuick(slot) != null;
                            // A computed DOUBLE can publish directly into the retained physical row.
                            if (slot == secondPairSlot - 1 && firstPairInput != null) {
                                final int row = chunkRows.get(0);
                                Unsafe.putDouble(firstPairValues + ((long) row << 3), firstPairInput.getDouble(row));
                            } else if (slot == secondPairSlot && secondPairInput != null) {
                                final int row = chunkRows.get(0);
                                Unsafe.putDouble(secondPairValues + ((long) row << 3), secondPairInput.getDouble(row));
                            } else if (isComputed || hasErrors || set.producesInInputPass(call) || set.readsWholeValuesBeforeKey()) {
                                assert arguments != null;
                                final int stop = slot == pass.gatheredDoubleSlot && !hasErrors ? arguments.prepareWaitingDoubles(slot, chunk, size)
                                        : arguments.prepareWindowSlot(slot, chunk, size);
                                if (batchSize > 1 && set.readsWholeKeyWithValue()) {
                                    // A stored cast has no side effects. Its failing row still observes its key first.
                                    final WindowPartitionKeys keys = set.getKeys(0);
                                    assert keys != null && inputStates == null;
                                    final int visited = Math.min(size, stop + 1);
                                    for (int i = 0; i < visited; i++) {
                                        final int row = inOrder == 0 ? lo + i : Unsafe.getInt(inOrder + ((long) (lo + i) << 2));
                                        record.setRow(row);
                                        recordPartition(keys, 0, row);
                                    }
                                }
                                if (stop < size) {
                                    throw arguments.failure(slot, stop);
                                }
                                if (isComputed) {
                                    final int type = set.getArgumentType(slot / WindowKernels.ARGUMENTS, slot % WindowKernels.ARGUMENTS);
                                    scatterResults(arguments.values(slot, 0), columns.valueAddresses.getQuick(slot), AggregateArguments.shiftOf(type), inOrder, lo, size);
                                }
                            }
                            if (slot == secondPairSlot) {
                                assert size == 1;
                                final int row = chunkRows.get(0);
                                final long offset = (long) row << 3;
                                final int spec = set.getSpec(mixedCall);
                                if (Numbers.isFinite(Unsafe.getDouble(firstPairValues + offset)) && Numbers.isFinite(Unsafe.getDouble(secondPairValues + offset))) {
                                    record.setRow(row);
                                    final WindowPartitionKeys keys = set.getKeys(spec);
                                    assert keys != null;
                                    recordPartition(keys, spec, row);
                                } else {
                                    columns.partitions.getQuick(spec).set(row, -1);
                                }
                            }
                        }
                        if (set.readsWholeValuesBeforeKey()) {
                            assert arguments != null && size == 1 && inputStates == null;
                            final int row = chunkRows.get(0);
                            if (Numbers.isFinite(Unsafe.getDouble(arguments.values(WindowKernels.slot(0, 0), 0)))
                                    && (set.getArgumentType(0, 1) == ColumnType.UNDEFINED
                                    || Numbers.isFinite(Unsafe.getDouble(arguments.values(WindowKernels.slot(0, 1), 0))))) {
                                record.setRow(row);
                                final WindowPartitionKeys keys = set.getKeys(0);
                                assert keys != null;
                                recordPartition(keys, 0, row);
                            } else {
                                columns.partitions.getQuick(0).set(row, -1);
                            }
                        }
                        a = 0;
                        if (batchSize > 1 || (lo & 2047) == 2047) {
                            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                        }
                    }
                    lo = 0;
                }
            } catch (QueryPendingException pending) {
                waitingPass = p;
                waitingRow = lo;
                waitingSlot = a;
                throw pending;
            }
        }

        /**
         * Whole and running DECIMALs over stored columns can read their own blocks directly. After one call fails,
         * a later call in the same pass can win only on an earlier input row.
         */
        private boolean reduceStoredDecimals(WindowKernels.Pass pass, @Nullable DirectIntList ordinals, long inOrder, int count) {
            final int calls = pass.calls.size();
            for (int i = 0; i < calls; i++) {
                final int call = pass.calls.getQuick(i);
                if (!(set.getKernel(call) instanceof WindowDecimalKernels.Accumulate decimal)
                        || decimal.shape != WindowFrameKernels.WHOLE && decimal.shape != WindowFrameKernels.RUNNING
                        || set.getDirectColumn(call, 0) < 0) {
                    return false;
                }
            }
            assert inputStates != null;
            for (int lo = 0; lo < count; ) {
                final int hi = lo + Math.min(count - lo, BatchRuntime.BATCH_ROW_COUNT);
                int stop = hi;
                CairoException failure = null;
                for (int i = 0; i < calls; i++) {
                    final int call = pass.calls.getQuick(i);
                    final WindowDecimalKernels.Accumulate decimal = (WindowDecimalKernels.Accumulate) set.getKernel(call);
                    bindReduction(call, ordinals, inOrder, count, set.getSpec(call), reductions.getAddress() + inputStates[call]);
                    final int end = decimal.addRows(reduction, lo, stop);
                    if (end < stop) {
                        stop = end;
                        failure = decimal.takeFailure();
                    }
                }
                if (failure != null) {
                    throw failure;
                }
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                lo = hi;
            }
            return true;
        }

        private void checkCopiedInputErrors(int row) {
            assert set.copiedInputColumns != null;
            WindowEvaluator.checkCopiedInputErrors(rows, set.copiedInputColumns, row);
        }

        private void recordWholeInputPartition(int row) {
            record.setRow(row);
            final WindowPartitionKeys keys = set.getKeys(0);
            assert keys != null;
            if (recordPartition(keys, 0, row) && inputStates != null) {
                final WindowKernel kernel = set.getKernel(0);
                final int width = kernel.stateSize();
                final long end = inputStates[0] + (long) partitionCounts.getQuick(0) * width;
                resizeBytes(reductions, end);
                kernel.initialize(reductions.getAddress() + end - width);
            }
        }

        /** Reads both operands in order. A suspension in the second operand keeps the first in its retained column. */
        private boolean readWholeDoublePairs(@Nullable DirectIntList ordinals, int count, int i, int slot, boolean resuming) {
            final AggregateArguments arguments = set.getArguments();
            final WindowPartitionKeys keys = set.getKeys(0);
            assert arguments != null && keys != null;
            final AggregateArguments.ByRow first = arguments.windowDoubleInput(WindowKernels.slot(0, 0));
            final AggregateArguments.ByRow second = arguments.windowDoubleInput(WindowKernels.slot(0, 1));
            if (first == null && set.getDirectColumn(0, 0) < 0 || second == null && set.getDirectColumn(0, 1) < 0) {
                return false;
            }
            if (!resuming) {
                isLaid = false;
                if (first != null) {
                    first.bind(rows);
                }
                if (second != null) {
                    second.bind(rows);
                }
            }
            final long inOrder = layOut(ordinals, count, set.getOrder(0), false, false);
            final long firstValues = values(0, 0);
            final long secondValues = values(0, 1);
            final DirectIntList ids = columns.partitions.getQuick(0);
            try {
                for (; i < count; i++) {
                    final int row = inOrder == 0 ? i : Unsafe.getInt(inOrder + ((long) i << 2));
                    final long offset = (long) row << 3;
                    if (slot == 0 && first != null) {
                        Unsafe.putDouble(firstValues + offset, first.getDouble(row));
                    }
                    slot = 1;
                    if (second != null) {
                        Unsafe.putDouble(secondValues + offset, second.getDouble(row));
                    }
                    if (Numbers.isFinite(Unsafe.getDouble(firstValues + offset)) && Numbers.isFinite(Unsafe.getDouble(secondValues + offset))) {
                        record.setRow(row);
                        recordPartition(keys, 0, row);
                    } else {
                        ids.set(row, -1);
                    }
                    slot = 0;
                    if ((i & 2047) == 2047) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                }
            } catch (QueryPendingException pending) {
                waitingPass = 0;
                waitingRow = i;
                waitingSlot = slot;
                throw pending;
            }
            return true;
        }

        private boolean recordPartition(WindowPartitionKeys keys, int spec, int row) {
            final MapValue value = keys.valueOf(record);
            final boolean isNew = value.isNew();
            if (isNew) {
                final int id = partitionCounts.getQuick(spec);
                value.putLong(0, id);
                partitionCounts.setQuick(spec, id + 1);
            }
            columns.partitions.getQuick(spec).set(row, (int) value.getLong(0));
            return isNew;
        }

        private void computePartitions(@Nullable DirectIntList ordinals, int count) {
            if (set.independentWholeCount >= 0) {
                assert set.getSpecCount() == 2;
                partitionCounts.setQuick(0, 0);
                partitionCounts.setQuick(1, 0);
                return;
            }
            if (set.materializesVolatileKeysByRow()) {
                // A row's independent volatile keys are evaluated in expression order.
                final int specs = set.getSpecCount();
                for (int s = 0; s < specs; s++) {
                    partitionCounts.setQuick(s, set.getKeys(s) == null ? 1 : 0);
                }
                for (int i = 0; i < count; i++) {
                    final int row = ordinals == null ? i : ordinals.get(i);
                    record.setRow(row);
                    for (int s = 0; s < specs; s++) {
                        final WindowPartitionKeys keys = set.getKeys(s);
                        if (keys != null) {
                            recordPartition(keys, s, row);
                        }
                    }
                    if ((i & 2047) == 2047) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                }
                return;
            }
            final int deferredSpec = set.wholeInputKeyCall >= 0 ? set.getSpec(set.wholeInputKeyCall) : -1;
            for (int s = 0, n = set.getSpecCount(); s < n; s++) {
                final WindowPartitionKeys keys = set.getKeys(s);
                if (s == deferredSpec) {
                    partitionCounts.setQuick(s, 0);
                    continue;
                }
                if (keys == null) {
                    partitionCounts.setQuick(s, 1);
                    continue;
                }
                final long ids = columns.partitions.getQuick(s).getAddress();
                if (keys.computesBatches()) {
                    partitionCounts.setQuick(s, computePartitions(keys, ordinals, count, ids));
                    continue;
                }
                final long keyAddress = count >= 2 * KEY_CACHE_SIZE ? keys.contiguousIntKey(rows) : 0;
                long[] cache = null;
                if (keyAddress != 0) {
                    if (intKeyIds == null) {
                        intKeyIds = new long[KEY_CACHE_SIZE];
                    } else {
                        java.util.Arrays.fill(intKeyIds, 0);
                    }
                    cache = intKeyIds;
                }
                int misses = 0;
                int partitionCount = 0;
                for (int i = 0; i < count; i++) {
                    final int row = ordinals == null ? i : ordinals.get(i);
                    final int key = cache != null ? Unsafe.getInt(keyAddress + ((long) row << 2)) : 0;
                    final int slot = key & (KEY_CACHE_SIZE - 1);
                    final long entry = cache != null ? cache[slot] : 0;
                    final int id;
                    if (entry != 0 && (int) entry == key) {
                        id = (int) (entry >>> 32) - 1;
                    } else {
                        record.setRow(row);
                        final MapValue value = keys.valueOf(record);
                        if (value.isNew()) {
                            id = partitionCount++;
                            value.putLong(0, id);
                        } else {
                            id = (int) value.getLong(0);
                        }
                        if (cache != null) {
                            cache[slot] = ((id + 1L) << 32) | (key & 0xffff_ffffL);
                            if (++misses == KEY_CACHE_SIZE && i < 2 * KEY_CACHE_SIZE) {
                                cache = null;
                            }
                        }
                    }
                    Unsafe.putInt(ids + ((long) row << 2), id);
                    if ((i & 2047) == 2047) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                }
                partitionCounts.setQuick(s, partitionCount);
            }
        }

        /**
         * As {@link #computePartitions(DirectIntList, int)}, for {@code keys} that a batch of rows computes at once: writes
         * the partition of each row to {@code ids}, by row, and returns the count of the partitions.
         */
        private int computePartitions(WindowPartitionKeys keys, @Nullable DirectIntList ordinals, int count, long ids) {
            final long inOrder = ordinals == null ? 0 : ordinals.getAddress();
            int partitionCount = 0;
            for (int lo = 0; lo < count; lo += BatchRuntime.BATCH_ROW_COUNT) {
                final int size = Math.min(count - lo, BatchRuntime.BATCH_ROW_COUNT);
                bindChunk(inOrder, lo, size);
                keys.prepare(chunk, size);
                for (int i = 0; i < size; i++) {
                    final MapValue value = keys.valueAt(i);
                    if (value.isNew()) {
                        value.putLong(0, partitionCount++);
                    }
                    final int row = inOrder == 0 ? lo + i : Unsafe.getInt(inOrder + ((long) (lo + i) << 2));
                    Unsafe.putInt(ids + ((long) row << 2), (int) value.getLong(0));
                }
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            return partitionCount;
        }

        private void evaluate(@Nullable DirectIntList ordinals, int rowCount) {
            final int count = ordinals == null ? rowCount : (int) ordinals.size();
            if (count == 0) {
                return;
            }
            if (set.readsWholeKeyWithValue() && set.copiedInputColumns != null && set.getKernel(0).isBackward() && waitingPass < 0 && rows.hasRowErrors()) {
                // The full record chain copies the input before the first backward key or argument is read.
                for (int i = 0; i < count; i++) {
                    checkCopiedInputErrors(ordinals == null ? i : ordinals.get(i));
                    if ((i & 2047) == 2047) {
                        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                    }
                }
            }
            if (set.capturesLastInResultColumn()) {
                captureLastInResultColumn(ordinals, count);
                return;
            }
            if (followingPass >= 0) {
                evaluateFollowing(ordinals, count, set.getTimestampIndex() >= 0 ? rows.getColumn(set.getTimestampIndex()).contiguousAddress(3) : 0);
                return;
            }
            if (set.streamsSortedCalls()) {
                final ObjList<WindowKernels.Pass> passes = set.getPasses();
                for (int i = Math.max(0, waitingPass), n = passes.size(); i < n; i++) {
                    final WindowKernels.Pass pass = passes.getQuick(i);
                    if (pass.calls.size() > 0) {
                        isLaid = false;
                        streamCalls(i, pass, layOut(ordinals, count, pass.order, false, false), count);
                        waitingPass = -1;
                    }
                }
                return;
            }
            partitionCounts.setPos(set.getSpecCount());
            if (set.preparesRetainedInputs()) {
                // Keep the recorded partition of every row when a waiting operand resumes.
                if (waitingPass < 0) {
                    if (set.readsWholeKeyWithValue()) {
                        assert set.getCallCount() == 1 && set.getSpecCount() == 1;
                        partitionCounts.setQuick(0, 0);
                    } else {
                        computePartitions(ordinals, count);
                    }
                    if (inputStates != null) {
                        prepareInputStates();
                    }
                }
                try {
                    computeArgumentsInWindowOrder(ordinals, count);
                    if (set.readsWholeValuesBeforeKey() || set.mixedPairReadsKeyAfterValues) {
                        // Rows which supplied no finite sample first need their partition for the result pass.
                        final int call = set.mixedPairReadsKeyAfterValues ? set.wholeInputKeyCall : 0;
                        final int spec = set.getSpec(call);
                        final long inOrder = layOut(ordinals, count, set.getOrder(call), false, false);
                        final DirectIntList ids = columns.partitions.getQuick(spec);
                        final WindowPartitionKeys keys = set.getKeys(spec);
                        assert keys != null;
                        for (int i = 0; i < count; i++) {
                            final int row = inOrder == 0 ? i : Unsafe.getInt(inOrder + ((long) i << 2));
                            if (ids.get(row) < 0) {
                                record.setRow(row);
                                recordPartition(keys, spec, row);
                            }
                            if ((i & 2047) == 2047) {
                                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                            }
                        }
                    }
                    if (inputStates != null) {
                        for (int call = 0; call < inputStates.length; call++) {
                            if (inputStates[call] == 0) {
                                continue;
                            }
                            final long states = reductions.getAddress() + inputStates[call];
                            final WindowKernel kernel = set.getKernel(call);
                            if (kernel instanceof WindowValueKernels.RunningValue capture && capture.fillsPartition) {
                                publishCapturedValue(call, capture, states, ordinals == null ? 0 : ordinals.getAddress(), count);
                            } else if (kernel instanceof WindowDecimalKernels.Accumulate decimal && decimal.shape == WindowFrameKernels.WHOLE) {
                                if (set.accumulatesWholeDecimalWithKey() && decimal.op != WindowDecimalKernels.SUM) {
                                    publishWholeDecimalAverage(decimal, ordinals, count);
                                } else {
                                    bindReduction(call, ordinals, 0, count, set.getSpec(call), states);
                                    decimal.publish(reduction);
                                }
                            }
                        }
                    }
                } finally {
                    if (inputStates != null && waitingPass < 0) {
                        set.getHeap().clear();
                    }
                }
            } else {
                computeArguments(ordinals, count);
                computePartitions(ordinals, count);
            }
            laidOrder = Integer.MIN_VALUE;
            laidSpec = -1;
            peersCall = -1;
            final long timestamps = set.getTimestampIndex() >= 0 ? rows.getColumn(set.getTimestampIndex()).contiguousAddress(3) : 0;
            for (int call = 0, n = set.getCallCount(); call < n; call++) {
                final WindowAccumulatorGroup group = set.getGroup(call);
                if (set.producesInInputPass(call) || set.replaysFollowingInput(call) || group != null && group.getContributorCall() != call) {
                    continue;
                }
                final WindowKernel kernel = set.getKernel(call);
                final int spec = set.getSpec(call);
                final WindowRowValue rowValue = set.getRowValue(call);
                final boolean readsOnCapture = rowValue != null && rowValue.isCapture();
                final int callOrder = set.getOrder(call);
                // The capture takes the first eligible row of its pass. A reduction reads the window in frame order.
                final boolean reverseSorted = kernel.isBackward() && !readsOnCapture;
                final int order = readsOnCapture && kernel.isBackward() && callOrder == WindowCalls.FORWARD ? WindowCalls.BACKWARD : callOrder;
                final int layout = order >= 0 && reverseSorted ? -order - 3 : order;
                if (layout != laidOrder) {
                    laidOrder = layout;
                    isLaid = false;
                    laidSpec = -1;
                    peersCall = -1;
                }
                if (kernel.scratchSize() > 0) {
                    resizeBytes(scratch, (long) count * kernel.scratchSize());
                }
                if (kernel.reductionSize() > 0 && !readsOnCapture) {
                    reduce(call, kernel, ordinals, layOut(ordinals, count, order, reverseSorted, false), count, spec);
                } else if (group != null || kernel.streamsSorted() || readsOnCapture) {
                    streamSorted(call, kernel, group, layOut(ordinals, count, order, reverseSorted, false), count, spec, timestamps);
                } else {
                    evaluateRuns(call, kernel, layOut(ordinals, count, order, reverseSorted, true), count, spec, timestamps);
                }
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            if (set.preparesRetainedInputs()) {
                evaluateFollowing(ordinals, count, timestamps);
            }
        }

        private void evaluateFollowing(@Nullable DirectIntList ordinals, int count, long timestamps) {
            // Sorted comparator groups start their second pass before the natural-order group.
            final ObjList<WindowKernels.Pass> passes = set.getPasses();
            int p = Math.max(1, followingPass);
            int i = followingPass < 0 ? 0 : followingCall;
            followingPass = -1;
            try {
                for (int n = passes.size(); p <= n; p++) {
                    final WindowKernels.Pass pass = passes.getQuick(p == n ? 0 : p);
                    final IntList following = pass.followingCalls;
                    if (following != null) {
                        isLaid = false;
                        laidSpec = -1;
                        final long inOrder = layOut(ordinals, count, pass.order, false, true);
                        for (; i < following.size(); i++) {
                            final int call = following.getQuick(i);
                            final WindowKernel kernel = set.getKernel(call);
                            if (kernel.scratchSize() > 0) {
                                resizeBytes(scratch, (long) count * kernel.scratchSize());
                            }
                            evaluateRuns(call, kernel, inOrder, count, set.getSpec(call), timestamps);
                        }
                        i = 0;
                    }
                }
            } catch (QueryPendingException pending) {
                followingPass = p;
                followingCall = i;
                throw pending;
            }
        }

        private boolean isWaiting() {
            return waitingPass >= 0 || followingPass >= 0;
        }

        private void prepareInputStates() {
            assert inputStates != null;
            // The first word points at the current partition for the single-row batch.
            long bytes = Long.BYTES;
            for (int call = 0; call < inputStates.length; call++) {
                if (set.producesInInputPass(call)) {
                    inputStates[call] = bytes;
                    bytes += (long) set.getKernel(call).stateSize() * partitionCounts.getQuick(set.getSpec(call));
                }
            }
            resizeBytes(reductions, bytes);
            for (int call = 0; call < inputStates.length; call++) {
                if (inputStates[call] != 0) {
                    final WindowKernel kernel = set.getKernel(call);
                    final int width = kernel.stateSize();
                    if (width > 0) {
                        final long start = reductions.getAddress() + inputStates[call];
                        for (int p = 0, n = partitionCounts.getQuick(set.getSpec(call)); p < n; p++) {
                            kernel.initialize(start + (long) p * width);
                        }
                    }
                }
            }
        }

        /** Publishes the final ordinal or first non-null value to every row of its complete partition. */
        private void publishCapturedValue(int call, WindowValueKernels.RunningValue capture, long states, long inOrder, int count) {
            final DirectIntList ids = columns.partitions.getQuick(set.getSpec(call));
            final long target = results.addresses.getQuick(call);
            final int stateSize = capture.stateSize();
            for (int i = 0; i < count; i++) {
                final int row = inOrder == 0 ? i : Unsafe.getInt(inOrder + ((long) i << 2));
                final int partition = ids == null ? 0 : ids.get(row);
                final long value = states + (long) partition * stateSize + WindowValueKernels.RunningValue.CAPTURED_VALUE;
                WindowValues.copy(capture.width, value, target + ((long) row << capture.shift));
                if ((i & 2047) == 2047) {
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
            }
        }

        /** Applies a retained first-pass call immediately after reading the current row's operands. */
        private void streamInputRow(int call, int row) {
            assert inputStates != null && chunk.getRowCount() == 1;
            final WindowKernel kernel = set.getKernel(call);
            final int spec = set.getSpec(call);
            final DirectIntList ids = columns.partitions.getQuick(spec);
            final int partition = ids == null ? 0 : ids.get(row);
            final WindowKernel.Batch batch = chunkBatch;
            final long address = reductions.getAddress();
            Unsafe.putLong(address, address + inputStates[call] + (long) partition * kernel.stateSize());
            batch.states = address;
            batch.count = 1;
            batch.offset = 0;
            batch.inputLo = 0;
            batch.inputOrdinals = 0;
            batch.heap = set.getHeap();
            batch.timestamps = kernel.readsTimestamps() ? rows.getColumn(set.getTimestampIndex()).contiguousAddress(3) + ((long) row << 3) : 0;
            final WindowRowValue rowValue = set.getRowValue(call);
            batch.rowValue = rowValue;
            if (rowValue != null) {
                rowValue.of(chunk);
            }
            final int slot = WindowKernels.slot(call, 0);
            batch.values = set.getArgumentType(call, 0) == ColumnType.UNDEFINED ? 0 : set.getArguments().values(slot, 0);
            final long output = results.addresses.getQuick(call) + ((long) row << results.shifts.getQuick(call));
            batch.defaultPrepared = kernel instanceof WindowOffsetKernels.Offset offset && offset.readsDefaultFirst;
            try {
                if (kernel.stream(batch, output) != 1) {
                    kernel.raise();
                }
            } finally {
                batch.defaultPrepared = false;
            }
        }

        /** Read a following frame's operands in call order each time it visits their row. */
        private void readFollowingInput(int row) {
            chunkRows.set(0, row);
            final AggregateArguments arguments = set.getArguments();
            assert arguments != null;
            for (int a = 0; a < WindowKernels.ARGUMENTS; a++) {
                final int type = set.getArgumentType(run.column, a);
                if (type == ColumnType.UNDEFINED) {
                    break;
                }
                final int slot = WindowKernels.slot(run.column, a);
                if (arguments.prepareWindowSlot(slot, chunk, 1) == 0) {
                    throw arguments.failure(slot, 0);
                }
                if (columns.values.getQuick(slot) != null) {
                    final int shift = AggregateArguments.shiftOf(type);
                    final long destination = columns.valueAddresses.getQuick(slot) + ((long) row << shift);
                    WindowValues.copy(1 << shift, arguments.values(slot, 0), destination);
                }
            }
        }

        private boolean readsFollowingInput(int call) {
            if (set.replaysFollowingInput(call)) {
                for (int a = 0; a < WindowKernels.ARGUMENTS && set.getArgumentType(call, a) != ColumnType.UNDEFINED; a++) {
                    final int column = set.getDirectColumn(call, a);
                    if (column < 0 || rows.getColumn(column).hasRowErrors()) {
                        return true;
                    }
                }
            }
            return false;
        }

        /**
         * Runs the kernel of call {@code call} over each partition of the rows {@code inOrder} holds in the order of
         * its window, partition by partition for PARTITION BY {@code spec}.
         */
        private void evaluateRuns(int call, WindowKernel kernel, long inOrder, int count, int spec, long timestamps) {
            final boolean isPartitioned = set.getKeys(spec) != null;
            if (isPartitioned && spec != laidSpec) {
                partition(inOrder, count, spec);
                laidSpec = spec;
            }
            final long ordinals = isPartitioned ? runRows.getAddress() : inOrder;
            if (kernel.readsPeers() && (peersCall < 0 || peersSpec != spec || set.getPeerKeys(peersCall) != set.getPeerKeys(call))) {
                findPeers(call, ordinals, spec, count);
                peersCall = call;
                peersSpec = spec;
            }
            if (kernel.stateSize() > 0) {
                resizeBytes(reductions, kernel.stateSize());
            }
            final WindowRowValue rowValue = set.getRowValue(call);
            if (rowValue != null) {
                rowValue.of(rows);
            }
            run.circuitBreaker = circuitBreaker;
            run.column = call;
            run.rowValue = rowValue;
            run.readFollowingInput = readsFollowingInput(call) ? readFollowingInput : null;
            if (run.readFollowingInput != null) {
                // Every operand reads the same retained row. The columns can share one changing row index for this run.
                bindRowSelection();
            }
            run.ordinals = ordinals;
            run.peers = peers.getAddress();
            run.results = results.addresses.getQuick(call);
            run.scratch = scratch.getAddress();
            run.secondValues = values(call, 1);
            run.state = reductions.getAddress();
            run.timestamps = timestamps;
            run.values = values(call, 0);
            final long ends = counts.getAddress();
            if (run.readFollowingInput != null && isPartitioned) {
                // The first row visited for a partition determines when its trailing frames read their values.
                final long ids = columns.partitions.getQuick(spec).getAddress();
                int i = followingRow;
                int remaining = followingRemaining == 0 ? partitionCounts.getQuick(spec) : followingRemaining;
                try {
                    for (; remaining > 0; i++) {
                        assert i < count;
                        final int row = Unsafe.getInt(inOrder + ((long) i << 2));
                        final int p = Unsafe.getInt(ids + ((long) row << 2));
                        final int lo = p == 0 ? 0 : Unsafe.getInt(ends + ((long) (p - 1) << 2));
                        if (Unsafe.getInt(ordinals + ((long) lo << 2)) == row) {
                            run.lo = lo;
                            run.hi = Unsafe.getInt(ends + ((long) p << 2));
                            kernel.evaluate(run);
                            remaining--;
                            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                        }
                    }
                } catch (QueryPendingException pending) {
                    followingRow = i;
                    followingRemaining = remaining;
                    throw pending;
                }
                followingRow = 0;
                followingRemaining = 0;
            } else {
                for (int p = 0, m = partitionCounts.getQuick(spec); p < m; p++) {
                    run.lo = p == 0 ? 0 : Unsafe.getInt(ends + ((long) (p - 1) << 2));
                    run.hi = isPartitioned ? Unsafe.getInt(ends + ((long) p << 2)) : count;
                    kernel.evaluate(run);
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
            }
        }

        /**
         * Finds the starts of the peer groups of the rows of each partition at {@code ordinals}, laid out partition by
         * partition for PARTITION BY {@code spec}, by the ORDER BY keys of call {@code call}.
         */
        private void findPeers(int call, long ordinals, int spec, int count) {
            final WindowPeerKeys keys = set.getPeerKeys(call);
            assert keys != null;
            resize(peers, count);
            final boolean isPartitioned = set.getKeys(spec) != null;
            final long ends = counts.getAddress();
            final long flags = peers.getAddress();
            for (int p = 0, m = partitionCounts.getQuick(spec); p < m; p++) {
                final int lo = p == 0 ? 0 : Unsafe.getInt(ends + ((long) (p - 1) << 2));
                final int hi = isPartitioned ? Unsafe.getInt(ends + ((long) p << 2)) : count;
                if (lo < hi) {
                    Unsafe.putInt(flags + ((long) lo << 2), 1);
                }
                for (int i = lo + 1; i < hi; i++) {
                    final boolean isPeer = keys.isPeer(rows, record, recordB, Unsafe.getInt(ordinals + ((long) (i - 1) << 2)),
                            Unsafe.getInt(ordinals + ((long) i << 2)));
                    Unsafe.putInt(flags + ((long) i << 2), isPeer ? 0 : 1);
                }
            }
        }

        /**
         * The retained row ordinals in this pass. A delivered backward pass visits the input in reverse. For a sorted
         * window, {@code isBackward} reverses the sorted positions. A forward, unfiltered input has implicit ordinals
         * and returns zero unless {@code isList} requires an explicit list.
         */
        private long layOut(@Nullable DirectIntList ordinals, int count, int order, boolean isBackward, boolean isList) {
            if (order == WindowCalls.BACKWARD) {
                resize(sequence, count);
                final long target = sequence.getAddress();
                for (int i = 0; i < count; i++) {
                    final int index = count - 1 - i;
                    Unsafe.putInt(target + ((long) i << 2), ordinals == null ? index : ordinals.get(index));
                }
                return target;
            }
            if (order < 0 && ordinals != null) {
                return ordinals.getAddress();
            }
            if (order < 0 && !isList) {
                return 0;
            }
            if (!isLaid) {
                resize(sequence, count);
                final EncodedSortEntries sorted = order >= 0 ? orders.getQuick(order) : null;
                final long target = sequence.getAddress();
                for (int i = 0; i < count; i++) {
                    Unsafe.putInt(target + ((long) i << 2), sorted != null ? sorted.rowAt(isBackward ? count - 1 - i : i) : i);
                }
                isLaid = true;
            }
            return sequence.getAddress();
        }

        private void open(MemoryTracker memoryTracker) {
            waitingPass = -1;
            followingPass = -1;
            followingRow = 0;
            followingRemaining = 0;
            run.followingValueOffset = 0;
            chunkRows.setMemoryTracker(memoryTracker);
            chunkBuffers.setMemoryTracker(memoryTracker);
            counts.setMemoryTracker(memoryTracker);
            peers.setMemoryTracker(memoryTracker);
            reductions.setMemoryTracker(memoryTracker);
            runRows.setMemoryTracker(memoryTracker);
            scratch.setMemoryTracker(memoryTracker);
            sequence.setMemoryTracker(memoryTracker);
        }

        /**
         * Lays out the rows at {@code inOrder} partition by partition for PARTITION BY {@code spec}: the rows of each
         * partition keep their order, and {@code counts} holds the end of each partition's rows.
         */
        private void partition(long inOrder, int count, int spec) {
            resize(runRows, count);
            final int partitionCount = partitionCounts.getQuick(spec);
            resize(counts, partitionCount);
            final long ends = counts.getAddress();
            Vect.memset(ends, (long) partitionCount << 2, 0);
            final long ids = columns.partitions.getQuick(spec).getAddress();
            final long rowsAddress = inOrder;
            for (int i = 0; i < count; i++) {
                final long end = ends + ((long) Unsafe.getInt(ids + ((long) Unsafe.getInt(rowsAddress + ((long) i << 2)) << 2)) << 2);
                Unsafe.putInt(end, Unsafe.getInt(end) + 1);
            }
            int start = 0;
            for (int p = 0; p < partitionCount; p++) {
                final long end = ends + ((long) p << 2);
                final int size = Unsafe.getInt(end);
                Unsafe.putInt(end, start);
                start += size;
            }
            final long laid = runRows.getAddress();
            for (int i = 0; i < count; i++) {
                final int row = Unsafe.getInt(rowsAddress + ((long) i << 2));
                final long end = ends + ((long) Unsafe.getInt(ids + ((long) row << 2)) << 2);
                final int position = Unsafe.getInt(end);
                Unsafe.putInt(laid + ((long) position << 2), row);
                Unsafe.putInt(end, position + 1);
            }
        }

        /**
         * Reduces every partition of the rows, whose window order {@code inOrder} holds, through the kernel of call
         * {@code call}, the partitions of PARTITION BY {@code spec}, see {@link WindowKernel#reduce}.
         */
        private void reduce(int call, WindowKernel kernel, @Nullable DirectIntList ordinals, long inOrder, int count, int spec) {
            resizeBytes(reductions, (long) partitionCounts.getQuick(spec) * kernel.reductionSize());
            bindReduction(call, ordinals, inOrder, count, spec, reductions.getAddress());
            kernel.reduce(reduction);
        }

        private void bindReduction(int call, @Nullable DirectIntList ordinals, long inOrder, int count, int spec, long states) {
            reduction.count = count;
            reduction.ids = set.getKeys(spec) != null ? columns.partitions.getQuick(spec).getAddress() : 0;
            reduction.partitionCount = partitionCounts.getQuick(spec);
            reduction.reductions = states;
            reduction.rows = ordinals != null ? ordinals.getAddress() : 0;
            reduction.scratch = scratch.getAddress();
            reduction.sequence = inOrder;
            reduction.results = results.addresses.getQuick(call);
            reduction.secondValues = values(call, 1);
            reduction.values = values(call, 0);
        }

        private static void scatterResults(long chunk, long column, int shift, long inOrder, int lo, int size) {
            final int width = 1 << shift;
            for (int i = 0; i < size; i++) {
                final int row = inOrder == 0 ? lo + i : Unsafe.getInt(inOrder + ((long) (lo + i) << 2));
                WindowValues.copy(width, chunk + ((long) i << shift), column + ((long) row << shift));
            }
        }

        /**
         * Streams co-ordered one-pass calls together when a captured expression can fail. The kernels decide which
         * arguments the sorted row demands and which call reports its error, just as for an input delivered in order.
         */
        private void streamCalls(int passIndex, WindowKernels.Pass pass, long inOrder, int count) {
            final IntList calls = pass.calls;
            long resultWidth = 0;
            for (int i = 0; i < calls.size(); i++) {
                resultWidth += 1L << results.shifts.getQuick(calls.getQuick(i));
            }
            resizeBytes(chunkBuffers, Math.min(count, BatchRuntime.BATCH_ROW_COUNT) * resultWidth);
            for (int lo = waitingPass < 0 ? 0 : waitingRow; lo < count; lo += BatchRuntime.BATCH_ROW_COUNT) {
                final int size = Math.min(BatchRuntime.BATCH_ROW_COUNT, count - lo);
                bindChunk(inOrder, lo, size);
                long address = chunkBuffers.getAddress();
                // The pending step already advanced each output pointer to its row in this chunk.
                if (pass.waitingRow < 0) {
                    for (int i = 0; i < calls.size(); i++) {
                        set.setOutput(calls.getQuick(i), address);
                        address += (long) size << results.shifts.getQuick(calls.getQuick(i));
                    }
                }
                final int stop;
                try {
                    stop = set.streamRetained(pass, chunk, WindowEvaluator.this, inOrder, lo);
                } catch (QueryPendingException pending) {
                    waitingPass = passIndex;
                    waitingRow = lo;
                    throw pending;
                }
                if (stop < size) {
                    set.raise(pass, stop);
                }
                address = chunkBuffers.getAddress();
                for (int i = 0; i < calls.size(); i++) {
                    final int shift = results.shifts.getQuick(calls.getQuick(i));
                    scatterResults(address, results.addresses.getQuick(calls.getQuick(i)), shift, inOrder, lo, size);
                    address += (long) size << shift;
                }
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
        }

        /**
         * Streams the rows, whose window order {@code inOrder} holds, through the kernel of call {@code call}, see
         * {@link WindowKernel#streamsSorted}: a batch at a time, each row with the state record of its partition of
         * PARTITION BY {@code spec}, its values and its timestamp gathered in that order, its result written back by
         * row; a row whose result fails fails the evaluation. The rings of the partitions go when the call is done.
         */
        private void streamSorted(int call, WindowKernel kernel, @Nullable WindowAccumulatorGroup group, long inOrder, int count, int spec, long timestamps) {
            final int stateSize = kernel.stateSize();
            final int partitionCount = partitionCounts.getQuick(spec);
            resizeBytes(reductions, (long) partitionCount * stateSize);
            final long records = reductions.getAddress();
            if (stateSize > 0) {
                for (int p = 0; p < partitionCount; p++) {
                    kernel.initialize(records + (long) p * stateSize);
                }
            }
            final long ids = set.getKeys(spec) != null ? columns.partitions.getQuick(spec).getAddress() : 0;
            final long values = values(call, 0);
            final long secondValues = values(call, 1);
            final int valueShift = values != 0 ? AggregateArguments.shiftOf(set.getArgumentType(call, 0)) : 0;
            final int valueWidth = values != 0 ? 1 << valueShift : 0;
            final int resultShift = results.shifts.getQuick(call);
            final long batchRows = BatchRuntime.BATCH_ROW_COUNT;
            // Keep room for the widest single result, or all the DOUBLE projections of one accumulator.
            final int projectionCount = group == null ? 0 : group.getProjectionCount();
            final long resultBytes = Math.max(32L, (1L + projectionCount) * Double.BYTES);
            resizeBytes(chunkBuffers, batchRows * (4 * Long.BYTES + 32 + resultBytes));
            final long chunkStates = chunkBuffers.getAddress();
            final long chunkValues = chunkStates + (batchRows << 3);
            final long chunkSecondValues = chunkValues + (batchRows << 5);
            final long chunkTimestamps = chunkSecondValues + (batchRows << 3);
            final long chunkResults = chunkTimestamps + (batchRows << 3);
            if (group != null) {
                for (int i = 0; i < projectionCount; i++) {
                    group.setProjectionAddress(i, chunkResults + (i + 1L) * batchRows * Double.BYTES);
                }
            }
            final WindowKernel.Batch batch = chunkBatch;
            batch.heap = set.getHeap();
            batch.offset = 0;
            batch.rowValue = set.getRowValue(call);
            if (batch.rowValue != null) {
                batch.rowValue.of(rows);
            }
            batch.states = chunkStates;
            batch.values = values != 0 ? chunkValues : 0;
            batch.secondValues = secondValues != 0 ? chunkSecondValues : 0;
            batch.timestamps = timestamps != 0 ? chunkTimestamps : 0;
            final long resultColumn = results.addresses.getQuick(call);
            try {
                for (int lo = 0; lo < count; lo += BatchRuntime.BATCH_ROW_COUNT) {
                    final int size = Math.min(BatchRuntime.BATCH_ROW_COUNT, count - lo);
                    for (int i = 0; i < size; i++) {
                        final int row = inOrder == 0 ? lo + i : Unsafe.getInt(inOrder + ((long) (lo + i) << 2));
                        Unsafe.putLong(chunkStates + ((long) i << 3), ids == 0 ? records : records + (long) Unsafe.getInt(ids + ((long) row << 2)) * stateSize);
                        if (values != 0) {
                            WindowValues.copy(valueWidth, values + ((long) row << valueShift), chunkValues + ((long) i << valueShift));
                        }
                        if (secondValues != 0) {
                            Unsafe.putLong(chunkSecondValues + ((long) i << 3), Unsafe.getLong(secondValues + ((long) row << 3)));
                        }
                        if (timestamps != 0) {
                            Unsafe.putLong(chunkTimestamps + ((long) i << 3), Unsafe.getLong(timestamps + ((long) row << 3)));
                        }
                    }
                    batch.count = size;
                    batch.inputLo = lo;
                    batch.inputOrdinals = inOrder == 0 ? 0 : inOrder + ((long) lo << 2);
                    if (group != null) {
                        group.stream(batch, chunkResults, 0);
                        for (int p = 0; p < projectionCount; p++) {
                            scatterResults(group.getProjectionAddress(p), results.addresses.getQuick(group.getProjectionCall(p)),
                                    resultShift, inOrder, lo, size);
                        }
                    } else if (kernel.stream(batch, chunkResults) < size) {
                        kernel.raise();
                    }
                    scatterResults(chunkResults, resultColumn, resultShift, inOrder, lo, size);
                    circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                }
                if (kernel instanceof WindowValueKernels.RunningValue capture && capture.fillsPartition) {
                    publishCapturedValue(call, capture, records, inOrder, count);
                }
            } finally {
                set.getHeap().clear();
            }
        }

        private @Nullable Throwable release(@Nullable Throwable failure) {
            chunkRows.close();
            chunkBuffers.close();
            counts.close();
            peers.close();
            reductions.close();
            runRows.close();
            scratch.close();
            sequence.close();
            return failure;
        }

        /**
         * The values of argument {@code index} of call {@code call} by retained row, 0 where the kernel reads none.
         */
        private long values(int call, int index) {
            final int type = set.getArgumentType(call, index);
            if (type == ColumnType.UNDEFINED) {
                return 0;
            }
            final int column = set.getDirectColumn(call, index);
            if (column < 0) {
                return columns.valueAddresses.getQuick(WindowKernels.slot(call, index));
            }
            final long address = rows.getColumn(column).contiguousAddress(ColumnType.pow2SizeOf(type));
            assert address != 0;
            return address;
        }
    }

    /**
     * The result columns of a window, which its evaluators write at the indexes of the rows: a fixed-size value per
     * row, or the entry of an array in a column of its own with the values in another. The evaluators write the arrays
     * of a partition's rows, which its input scatters, in turn, and leave the rows of no value NULL, so the arrays are
     * laid out again in row order as they publish: the layout of a column, whose readers copy the values of a run of
     * rows as one range.
     */
    static final class Results implements QuietCloseable {
        private static final long PAGE_SIZE = 64 * 1024;
        private final LongList addresses = new LongList();
        private final BorrowedArray array = new BorrowedArray();
        private final ObjList<MemoryCARW> auxes = new ObjList<>();
        private final ObjList<MemoryCARW> columns = new ObjList<>();
        // Array results published in row order, null for fixed-width columns.
        private final ObjList<ColumnBuffer> orderedArrays = new ObjList<>();
        private final IntList shifts = new IntList();
        private final ObjList<ColumnView> views = new ObjList<>();

        private Results(WindowCalls calls) {
            final int callCount = calls.getCallCount();
            for (int i = 0; i < callCount; i++) {
                final int type = calls.getResultType(i);
                columns.add(new MemoryCARWImpl(PAGE_SIZE, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT));
                final boolean isArray = ColumnType.isArray(type);
                assert isArray || ColumnType.sizeOf(type) > 0;
                auxes.add(isArray ? new MemoryCARWImpl(PAGE_SIZE, Integer.MAX_VALUE, MemoryTag.NATIVE_DEFAULT) : null);
                orderedArrays.add(isArray ? new ColumnBuffer(type, null, 0) : null);
                shifts.add(isArray ? 0 : Numbers.msb(ColumnType.sizeOf(type)));
                views.add(new ColumnView());
            }
            addresses.setPos(callCount);
        }

        @Override
        public void close() {
            Throwable failure = Misc.freeObjListBestEffort(null, columns);
            failure = Misc.freeObjListBestEffort(failure, auxes);
            CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(failure, orderedArrays));
        }

        private void allocate(int rowCount) {
            for (int i = 0, n = columns.size(); i < n; i++) {
                final MemoryCARW column = columns.getQuick(i);
                final MemoryCARW aux = auxes.getQuick(i);
                column.jumpTo(0);
                if (aux != null) {
                    final long auxSize = (long) rowCount * ArrayTypeDriver.ARRAY_AUX_WIDTH_BYTES;
                    aux.jumpTo(0);
                    // an all-zero entry is a NULL array
                    Vect.memset(aux.appendAddressFor(auxSize), auxSize, 0);
                } else {
                    addresses.setQuick(i, column.appendAddressFor((long) rowCount << shifts.getQuick(i)));
                }
            }
        }

        private void open(MemoryTracker memoryTracker) {
            for (int i = 0, n = columns.size(); i < n; i++) {
                columns.getQuick(i).setMemoryTracker(memoryTracker);
                final MemoryCARW aux = auxes.getQuick(i);
                if (aux != null) {
                    aux.setMemoryTracker(memoryTracker);
                    orderedArrays.getQuick(i).setMemoryTracker(memoryTracker);
                }
            }
        }

        void putArray(long row, int columnIndex, ArrayView value) {
            final MemoryCARW aux = auxes.getQuick(columnIndex);
            aux.jumpTo(row * ArrayTypeDriver.ARRAY_AUX_WIDTH_BYTES);
            ArrayTypeDriver.appendValue(aux, columns.getQuick(columnIndex), value);
        }

        private void publish(int rowCount, WindowCalls calls) {
            for (int i = 0, n = columns.size(); i < n; i++) {
                final MemoryCARW column = columns.getQuick(i);
                final MemoryCARW aux = auxes.getQuick(i);
                final ColumnView view = views.getQuick(i);
                if (aux != null) {
                    final long auxSize = (long) rowCount * ArrayTypeDriver.ARRAY_AUX_WIDTH_BYTES;
                    final long auxAddress = aux.getPageAddress(0);
                    final long dataAddress = column.getPageAddress(0);
                    final long dataLimit = dataAddress + column.getAppendOffset();
                    final ColumnBuffer ordered = orderedArrays.getQuick(i);
                    ordered.clear();
                    for (int row = 0; row < rowCount; row++) {
                        ordered.appendArray(array.of(ordered.getType(), auxAddress, auxAddress + auxSize, dataAddress, dataLimit, row));
                    }
                    ordered.publish(view, null);
                    // The view now borrows only the ordered buffer.
                    aux.close();
                    column.close();
                } else {
                    view.of(ColumnView.LAYOUT_FIXED, addresses.getQuick(i), (long) rowCount << shifts.getQuick(i), 0, 0,
                            calls.getResultSymbolTable(i));
                }
            }
        }

        private @Nullable Throwable release(@Nullable Throwable failure) {
            failure = Misc.freeObjListAndKeepObjectsBestEffort(failure, columns);
            failure = Misc.freeObjListAndKeepObjectsBestEffort(failure, auxes);
            return Misc.freeObjListAndKeepObjectsBestEffort(failure, orderedArrays);
        }
    }
}
