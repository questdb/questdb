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

package io.questdb.griffin.batch.window;

import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.BufferPool;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.DriverBatches;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.NativeBatch;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.ParallelFree;
import io.questdb.griffin.batch.PipelineSink;
import io.questdb.griffin.batch.scan.LateReadRows;
import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeWindow;
import io.questdb.std.BoolList;
import io.questdb.std.FiberLocal;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import java.util.function.IntConsumer;
import java.util.function.LongConsumer;

/**
 * The rows of a window whose calls need all of them, see {@link NativeWindow}: each driver keeps the rows it takes, spread
 * by their partitions, then the drivers compute the results in rounds. A round has a part for each group of partitions
 * that one driver computes whole, and several for a partition, or for rows without a PARTITION BY, that are too many for
 * one driver. {@link Reader}s then read the rows and the results in the order of the input, any number at a time.
 */
final class StoredWindow implements PipelineSink, QuietCloseable {
    // Transient per-fiber context for synchronous `Rows.free()`; deferred frees on other fibers/threads see null and run serially.
    private static final FiberLocal<ContextSlot> FREE_CONTEXT = new FiberLocal<>(ContextSlot::new);
    // per-driver native batches and reusable scratch buffer for symbol dictionary pointers
    private final DriverBatches batches;
    private final ObjList<Driver> drivers;
    private final IntConsumer freeDriverRows = this::freeDriverRows;
    // null for a window that reads every column with its rows
    private final @Nullable LateReadRows late;
    private final NativeWindowSpec lowering;
    // reusable native output column list for Reader.open()
    private final KeptBlock readerColumns;
    // whether each input column is a pass-through variable-width output eligible for Rust zero-copy sharing
    private final BoolList shareableOutputs = new BoolList();
    // the owners of the rows of executions that are gone. A batch may end one from any thread.
    private final ObjList<Rows> spareRows = new ObjList<>();
    private final WindowStep step;
    // the test hook that takes the bytes of the copies, see BatchTestHooks#setRetainedCopyObserver
    private @Nullable LongConsumer copyObserver;
    private @Nullable SqlExecutionContext executionContext;
    private @Nullable ExecutionMemory executionMemory;
    private @Nullable ExecutionPin executionPin;
    private boolean isSpecLate;
    private BatchTestHooks.@Nullable MergeObserver mergeObserver;
    private long partCount;
    private int readerColumnCount;
    // the parts of the round that runs
    private int roundParts;
    // null while the window is closed
    private @Nullable Rows rows;
    private long spec;
    private @Nullable MemoryTracker tracker;

    /**
     * The window of {@code step}, whose calls {@code lowering} describes, which the window owns, for as many as
     * {@code driverCount} drivers. {@code late}: the rows whose late columns the step leaves out, or null. {@code memory}:
     * that of the descriptions of the rows, which stay for the next execution then, or null.
     */
    StoredWindow(WindowStep step, NativeWindowSpec lowering, @Nullable LateReadRows late, int driverCount, @Nullable ExecutionMemory memory) {
        this.step = step;
        this.lowering = lowering;
        this.late = late;
        this.batches = new DriverBatches(step.getInput(), step.isLocating(), driverCount, memory);
        this.readerColumns = new KeptBlock(memory);
        this.drivers = new ObjList<>(driverCount);
        for (int i = 0; i < driverCount; i++) {
            drivers.add(new Driver(batches.get(i), i == 0 ? memory : null));
        }
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        if (spec != 0) {
            NativeWindow.destroySpec(spec);
            spec = 0;
        }
        failure = Misc.freeBestEffort(failure, batches);
        failure = Misc.freeBestEffort(failure, readerColumns);
        failure = Misc.freeObjListBestEffort(failure, drivers);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, lowering));
    }

    @Override
    public int combine() {
        final int keptCount = lowering.getKeptCount();
        final long address = batches.allocateDictionaries(keptCount);
        for (int i = 0; i < keptCount; i++) {
            Unsafe.putLong(address + (long) i * Long.BYTES, batches.widestDictionary(lowering.getKept(i)));
        }
        roundParts = Math.toIntExact(NativeWindow.nextRound(rows.execution, address, keptCount));
        if (roundParts == 0) {
            partCount = NativeWindow.partCount(rows.execution);
            if (copyObserver != null) {
                copyObserver.accept(NativeWindow.textBytes(rows.execution));
            }
            // All collection and evaluation rounds are complete; release per-driver worker
            // scratch before readers and downstream late-fetch allocate output buffers.
            for (int i = 0, n = drivers.size(); i < n; i++) {
                drivers.getQuick(i).freeRows();
            }
        }
        return roundParts;
    }

    @Override
    public boolean finish(int driver) {
        NativeWindow.finish(rows.execution, drivers.getQuick(driver).handle);
        return true;
    }

    @Override
    public boolean merge(int part, int driver) {
        if (mergeObserver != null) {
            mergeObserver.onMerge(step.getMetadata(), part, roundParts);
        }
        NativeWindow.run(rows.execution, drivers.getQuick(driver).handle, part);
        return true;
    }

    @Override
    public void push(int driver, int ordinal, BatchView batch) {
        drivers.getQuick(driver).push(ordinal, batch);
    }

    @Override
    public boolean readsLongBatches() {
        return true;
    }

    private void clear(long expectedRows) {
        freeRows();
        rows = takeRows();
        final long exec = NativeWindow.create(spec, getAllocator(), expectedRows, 0);
        rows.setExecution(exec);
        partCount = 0;
        for (int i = 0, n = drivers.size(); i < n; i++) {
            drivers.getQuick(i).start();
        }
    }

    private int countActiveDriverHandles() {
        int count = 0;
        for (int i = 0, n = drivers.size(); i < n; i++) {
            if (drivers.getQuick(i).handle != 0) {
                count++;
            }
        }
        return count;
    }

    private void freeDriverRows(int driver) {
        drivers.getQuick(driver).freeRows();
    }

    private @Nullable Throwable freeRows(@Nullable Throwable failure) {
        if (countActiveDriverHandles() > 1) {
            failure = ParallelFree.runBestEffort(executionContext, drivers.size(), drivers.size(), freeDriverRows, failure);
        } else {
            for (int i = 0, n = drivers.size(); i < n; i++) {
                drivers.getQuick(i).freeRows();
            }
        }
        final Rows freed = rows;
        rows = null;
        if (freed == null) {
            return failure;
        }
        final SqlExecutionContext context = executionContext;
        if (context == null) {
            return freed.release(failure);
        }
        final ContextSlot slot = FREE_CONTEXT.get();
        final SqlExecutionContext prevContext = slot.context;
        slot.context = context;
        try {
            return freed.release(failure);
        } finally {
            slot.context = prevContext;
        }
    }

    private long getAllocator() {
        return Unsafe.getNativeAllocator(MemoryTag.NATIVE_DEFAULT, tracker);
    }

    private Rows takeRows() {
        final Rows taken;
        synchronized (spareRows) {
            taken = spareRows.size() > 0 ? spareRows.popLast() : new Rows();
        }
        taken.tracker = tracker;
        taken.acquire();
        return taken;
    }

    /**
     * Drops the rows, and takes those of another input, which the readers read part by part again.
     */
    void clear() {
        clear(0);
    }

    /**
     * Drops the rows and the results, which no reader reads any more. A batch that outlives the reader keeps them.
     */
    void freeRows() {
        CairoException.rethrowCleanupFailure(freeRows(null));
    }

    /**
     * The parts of the result, which follow each other in input order. An input that no driver had
     * to read, such as a join with an empty table, leaves none.
     */
    long getPartCount() {
        return partCount;
    }

    /**
     * A reader for one thread that resolves the keys of SYMBOL columns through {@code symbols}.
     */
    Reader newReader(WindowSymbols symbols) {
        return new Reader(symbols);
    }

    /**
     * Opens the window for an execution, which then takes rows, about {@code expectedRows}, or -1 when nothing tells.
     */
    void open(SqlExecutionContext executionContext, long expectedRows) throws SqlException {
        this.executionContext = executionContext;
        tracker = executionContext.getMemoryTracker();
        executionMemory = ExecutionMemory.of(executionContext);
        executionPin = null;
        final BatchTestHooks hooks = executionContext.getCairoEngine().getBatchTestHooks();
        copyObserver = hooks.getRetainedCopyObserver();
        mergeObserver = hooks.getMergeObserver();
        if (late != null && step.isLocating()) {
            late.open(executionContext);
        }
        final boolean isLateNow = late != null && late.isLate();
        if (spec != 0 && (lowering.hasSubsampleParameters() || isLateNow != isSpecLate)) {
            NativeWindow.destroySpec(spec);
            spec = 0;
        }
        if (spec == 0) {
            if (late != null) {
                step.putOut(lowering, isLateNow);
            }
            spec = lowering.create(executionContext);
            isSpecLate = isLateNow;
        }
        prepareReaderColumns(isLateNow);
        batches.open(tracker);
        clear(Math.max(expectedRows, 0));
    }

    private void prepareReaderColumns(boolean isLateNow) {
        final int columnCount = step.getMetadata().getColumnCount();
        final long size = Math.max((long) columnCount * Integer.BYTES, 1);
        final long address = readerColumns.get(size, tracker);
        int count = 0;
        for (int i = 0; i < columnCount; i++) {
            if (step.isPutOut(i, isLateNow)) {
                Unsafe.putInt(address + (long) count++ * Integer.BYTES, lowering.outputOf(step.getSource(i)));
            }
        }
        readerColumnCount = count;
        final int inputCount = step.getInput().getColumnCount();
        shareableOutputs.clear();
        for (int i = 0; i < inputCount; i++) {
            shareableOutputs.add(lowering.isShareableOutput(i));
        }
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        failure = freeRows(failure);
        executionContext = null;
        executionMemory = null;
        executionPin = null;
        readerColumns.release();
        if (late != null && step.isLocating()) {
            failure = late.release(failure);
        }
        for (int i = 0, n = drivers.size(); i < n; i++) {
            final Driver driver = drivers.getQuick(i);
            driver.description.release();
            driver.owners.release();
        }
        return batches.release(failure);
    }

    /**
     * What one driver keeps.
     */
    private final class Driver implements QuietCloseable {
        private final NativeBatch batch;
        private final NativeWindowInput description;
        // per-column Rust output owner handles for zero-copy sharing of dense variable-width buffers
        private final KeptBlock owners;
        // the rows taken from the morsel so far
        private long count;
        private long handle;
        private int morsel;
        // the ones that the rows hold of the storage that the last batch reads
        private @Nullable BufferOwner mappingOwner;
        private @Nullable BufferOwner owner;

        private Driver(NativeBatch batch, @Nullable ExecutionMemory memory) {
            this.batch = batch;
            description = new NativeWindowInput(memory);
            owners = new KeptBlock(memory);
        }

        @Override
        public void close() {
            Misc.free(description);
            Misc.free(owners);
        }

        private void freeRows() {
            if (handle != 0) {
                NativeWindow.destroyDriver(handle);
                handle = 0;
            }
        }

        // tells the kernel which columns stay where they are (lasting Java storage or shareable Rust output buffers),
        // and has the rows hold any lasting Java storage
        private long holdLasting(BatchView input) {
            final long lasting = batch.getLasting();
            long ownersAddress = 0;
            final boolean noDeferred = input.deferredProjection == null;
            final NativeOutputs viewOutputs = noDeferred ? input.getNativeOutputsIfPresent() : null;
            for (int i = 0, n = input.getColumnCount(); i < n; i++) {
                final ColumnView column = input.getColumn(i);
                final BufferOwner dataOwner = column.getDataOwner();
                // the values of a deferred projection go to a batch of our own
                final boolean isDataLasting = noDeferred && dataOwner != null && dataOwner.isLasting();
                final BufferOwner mappingOwner = column.getMappingOwner();
                final boolean isMappingLasting = isDataLasting && mappingOwner != null && mappingOwner.isLasting();
                if (isDataLasting && dataOwner != owner) {
                    rows.hold(dataOwner);
                    owner = dataOwner;
                }
                if (isMappingLasting && mappingOwner != dataOwner && mappingOwner != owner && mappingOwner != this.mappingOwner) {
                    rows.hold(mappingOwner);
                    this.mappingOwner = mappingOwner;
                }
                int flags = (isDataLasting ? 1 : 0) | (isMappingLasting ? 2 : 0);
                long rustOwner = 0;
                if (!isDataLasting && noDeferred && shareableOutputs.get(i)) {
                    NativeOutputs out = null;
                    if (dataOwner instanceof BufferPool.OutputsAllocation oa) {
                        if (!oa.isShared()) {
                            out = oa.outputs;
                        }
                    } else if (dataOwner == null) {
                        out = viewOutputs;
                    }
                    if (out != null) {
                        final int mode = out.shareMode(executionMemory);
                        if (mode != 0) {
                            if (mode == 2) {
                                rows.registerMemory(executionMemory);
                            }
                            flags |= out.getKind() == NativeOutputs.Kind.VALUES ? 4 : 8;
                            rustOwner = out.getAddressIfCreated();
                        }
                    }
                }
                Unsafe.putByte(lasting + i, (byte) flags);
                if (rustOwner != 0) {
                    if (ownersAddress == 0) {
                        final long bytes = (long) batch.getColumnCount() * Long.BYTES;
                        ownersAddress = owners.get(bytes, tracker);
                        Unsafe.setMemory(ownersAddress, bytes, (byte) 0);
                    }
                    Unsafe.putLong(ownersAddress + (long) i * Long.BYTES, rustOwner);
                }
            }
            return ownersAddress;
        }

        private void push(int ordinal, BatchView input) {
            if (ordinal != morsel) {
                morsel = ordinal;
                count = 0;
            }
            if (input.getRowCount() == 0) {
                return;
            }
            final long ownersAddress = holdLasting(input);
            input = batch.materialize(input);
            int rowCount;
            for (int lo = 0, n = input.getRowCount(); lo < n; lo += rowCount, count += rowCount) {
                rowCount = Math.min(n - lo, BatchRuntime.BATCH_ROW_COUNT);
                final long address = description.describe(batch, input, lo, rowCount, ((long) ordinal << 32) + count, ownersAddress);
                if (NativeWindow.push(rows.execution, handle, address) == NativeRowBatch.PROGRESS_FAILED) {
                    throw NativeExpressions.cellError(NativeWindow.failure(handle));
                }
            }
        }

        private void start() {
            handle = NativeWindow.createDriver(spec, getAllocator());
            morsel = 0;
            count = 0;
            mappingOwner = null;
            owner = null;
        }
    }

    /**
     * Reads the result part by part, for one thread.
     */
    final class Reader {
        private final WindowSymbols symbols;
        private long handle;
        private long lasting;

        private Reader(WindowSymbols symbols) {
            this.symbols = symbols;
        }

        /**
         * Goes to the first row of {@code part}.
         */
        void begin(long part) {
            if (handle == 0) {
                open();
            }
            NativeWindow.beginPart(handle, rows.execution, part);
        }

        /**
         * Reads the next rows of the part into {@code output}, and returns whether there may be more.
         */
        boolean next(BatchView output) {
            final NativeOutputs outputs = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
            final long address = outputs.getAddress();
            final int progress = NativeWindow.nextRows(handle, rows.execution, address);
            outputs.setSource(rows);
            for (int i = 0, k = 0, n = step.getMetadata().getColumnCount(); i < n; i++) {
                if (!isPutOut(i)) {
                    output.getColumn(i).ofAbsent();
                    continue;
                }
                // a column whose values and mapping stay in the execution's storage keeps the rows as its owner,
                // so a window above leaves it in place; any other lives in the batch's own outputs
                final BufferOwner owner = Unsafe.getByte(lasting + k) != 0 ? rows : outputs.allocation;
                output.getColumn(i).ofDescriptor(NativeRowBatch.column(address, k++), owner, owner, symbols.getSymbolTable(i));
            }
            output.setRowCount(NativeRowBatch.rowCount(address));
            return progress == NativeRowBatch.PROGRESS_HAS_OUTPUT;
        }

        void release() {
            if (handle != 0) {
                NativeWindow.destroyReader(handle);
                handle = 0;
                lasting = 0;
            }
        }

        private boolean isPutOut(int column) {
            return step.isPutOut(column, late != null && late.isLate());
        }

        // names the columns: the kept ones by their number, then the results
        private void open() {
            handle = NativeWindow.createReader(spec, getAllocator(), readerColumns.getAddress(), readerColumnCount);
            lasting = NativeWindow.readerLasting(handle);
        }
    }

    private synchronized ExecutionPin getOrCreateExecutionPin(ExecutionMemory memory) {
        if (executionPin == null) {
            executionPin = new ExecutionPin(memory);
            memory.add(executionPin);
        }
        return executionPin;
    }

    /**
     * Per-execution {@link ExecutionMemory.Kept} entry tracking live {@link Rows} instances that
     * share buffers backed by {@link ExecutionMemory}. Unregisters strictly on the
     * {@link ExecutionMemory#end} thread (via {@link #renew()}/{@link #destroy()}), never from
     * {@link Rows#free(Throwable)} on consumer threads.
     */
    private static final class ExecutionPin implements ExecutionMemory.Kept {
        private int liveRows;
        private @Nullable ExecutionMemory.PinnedMemory pinnedMemory;
        private @Nullable ExecutionMemory registeredMemory;

        private ExecutionPin(ExecutionMemory memory) {
            this.registeredMemory = memory;
        }

        synchronized void attach() {
            assert pinnedMemory == null : "attach after execution ended";
            liveRows++;
        }

        @Override
        public void destroy() {
            final ExecutionMemory registered;
            synchronized (this) {
                registered = registeredMemory;
                registeredMemory = null;
            }
            if (registered != null) {
                registered.remove(this);
            }
        }

        void detach() {
            final ExecutionMemory.PinnedMemory pinned;
            synchronized (this) {
                assert liveRows > 0 : "detach without matching attach";
                if (--liveRows == 0) {
                    pinned = pinnedMemory;
                    pinnedMemory = null;
                } else {
                    pinned = null;
                }
            }
            if (pinned != null) {
                pinned.release();
            }
        }

        @Override
        public synchronized boolean isPinned() {
            return liveRows > 0;
        }

        @Override
        public synchronized boolean leave(ExecutionMemory.PinnedMemory memory) {
            if (liveRows > 0) {
                memory.retain();
                pinnedMemory = memory;
                registeredMemory = null;
                return true;
            }
            return false;
        }

        @Override
        public void renew() {
            destroy();
        }
    }

    /**
     * What an execution keeps, which the batches of its readers read in place. Attaches to the
     * execution's {@link ExecutionPin} when sharing detached variable-width buffers backed by
     * {@link ExecutionMemory} so that memory stays alive if a downstream reader outlives the execution.
     */
    private final class Rows extends BufferOwner {
        private final IntConsumer freePart = this::freeExecutionPart;
        // those of the storage that rows lie in
        private final ObjList<BufferOwner> held = new ObjList<>();
        private long execution;
        private volatile long freeExec;
        private @Nullable ExecutionPin pin;
        private @Nullable MemoryTracker tracker;

        @Override
        public @Nullable Throwable free(@Nullable Throwable failure) {
            final long exec;
            synchronized (this) {
                exec = execution;
            }
            boolean isTornDown = false;
            try {
                if (exec != 0) {
                    final SqlExecutionContext context = FREE_CONTEXT.get().context;
                    if (context != null) {
                        try {
                            final int parts = Math.toIntExact(NativeWindow.freePartCount(exec));
                            if (parts > 1 && NativeWindow.partBytes(exec) >= ParallelFree.MIN_BYTES) {
                                freeExec = exec;
                                failure = ParallelFree.runBestEffort(context, drivers.size(), parts, freePart, failure);
                            }
                        } catch (Throwable th) {
                            failure = Misc.foldCleanupFailure(failure, th);
                        }
                    }
                    try {
                        NativeWindow.destroy(exec);
                    } catch (Throwable th) {
                        failure = Misc.foldCleanupFailure(failure, th);
                    }
                }
                for (int i = 0, n = held.size(); i < n; i++) {
                    final BufferOwner owner = held.getQuick(i);
                    held.setQuick(i, null);
                    if (owner != null) {
                        try {
                            failure = owner.release(failure);
                        } catch (Throwable th) {
                            failure = Misc.foldCleanupFailure(failure, th);
                        }
                    }
                }
                held.clear();
                isTornDown = true;
            } finally {
                final ExecutionPin detached;
                synchronized (this) {
                    execution = 0;
                    detached = pin;
                    pin = null;
                }
                if (detached != null) {
                    detached.detach();
                }
                if (isTornDown && held.size() == 0) {
                    synchronized (spareRows) {
                        spareRows.add(this);
                    }
                }
            }
            return failure;
        }

        private void freeExecutionPart(int part) {
            NativeWindow.freePart(freeExec, part);
        }

        /**
         * 0, as for the pages of a table: the number of the batches that wait for a consumer limits what they keep.
         */
        @Override
        public long getCapacity() {
            return 0;
        }

        @Override
        public @Nullable MemoryTracker getMemoryTracker() {
            return tracker;
        }

        @Override
        public boolean isLasting() {
            return true;
        }

        // any driver may call it
        private synchronized void hold(BufferOwner owner) {
            if (held.indexOf(owner) < 0) {
                owner.retain();
                held.add(owner);
            }
        }

        private synchronized void registerMemory(ExecutionMemory memory) {
            if (pin == null) {
                final ExecutionPin acquired = getOrCreateExecutionPin(memory);
                acquired.attach();
                pin = acquired;
            }
        }

        private synchronized void setExecution(long execution) {
            this.execution = execution;
        }
    }

    private static final class ContextSlot {
        private @Nullable SqlExecutionContext context;
    }
}
