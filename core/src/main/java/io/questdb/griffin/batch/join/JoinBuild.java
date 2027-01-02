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

import io.questdb.griffin.batch.BatchDriver;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.KeptRecords;
import io.questdb.griffin.batch.NativeBatch;
import io.questdb.griffin.batch.ParallelFree;
import io.questdb.griffin.batch.PipelineSink;
import io.questdb.griffin.batch.SegmentPreparation;
import io.questdb.griffin.batch.SharedOpen;
import io.questdb.griffin.batch.expr.NativeDictionary;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.idx.AbstractBitmapIndexReader;
import io.questdb.cairo.idx.BitmapIndexUtils;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeJoins;
import io.questdb.griffin.batch.kernel.NativeRuntimeFilters;
import io.questdb.griffin.batch.kernel.NativeTimeJoins;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicLong;

/**
 * The build of a join step, see {@link JoinSpec}: collects the rows of a side in the Rust kernel, by the drivers of the
 * segment that puts them out, or on one driver, and completes them for the probes and readers of the execution, which hold
 * it open. What the kernel has of a small build stays for the next execution, see {@link ExecutionMemory}.
 */
public final class JoinBuild implements ExecutionMemory.Kept, PipelineSink, SegmentPreparation, SymbolTableSource, QuietCloseable {
    // what a driver takes at most for the rows it has not cut into blocks yet, see #estimateBytes
    private static final long DRIVER_BYTES = 1L << 20;
    // the entry of a row in the table, twice, as a table is at least half full, and its link
    private static final long ENTRY_BYTES = 3L * Long.BYTES;
    // the address of the dictionary of each column, once the drivers finished
    private final KeptBlock dictionaries;
    // optional SymbolMapDesc per key column for large table SYMBOL dictionaries
    private final KeptBlock symbolMaps;
    private final ObjList<Driver> drivers;
    private final BatchPipeline input;
    // compile-time build side used to guard ALWAYS runtime filters when execution dynamically flips sides
    private final boolean isDefaultMasterBuilt;
    // no row passes the step before an empty build, see PhysicalJoinBuild
    private final boolean isGate;
    // whether the master or slave build input is a raw unfiltered full table scan (used for RF Bloom cost check)
    private final boolean isMasterBuildUnfiltered;
    private final boolean isSlaveBuildUnfiltered;
    // that of the build and its first driver in the kernel, or null where they end with the execution
    private final @Nullable ExecutionMemory memory;
    // of each specification, see JoinSpec#createNative
    private final LongList nativeSpecs = new LongList(2);
    private final BatchOpen.Step openDriversStep = this::openDrivers;
    private final SharedOpen<BatchOpen> opens = new SharedOpen<>(this::openRows, this::releaseRows);
    private final SharedOpen.Hold<BatchOpen> preparationHold = opens.newHold();
    // by specification: the values of the RECORD columns of its build, of which the kernel keeps the numbers, or null
    private final ObjList<KeptRecords> records;
    // dynamic runtime filters produced by this join build, or null when none are planned
    private final @Nullable ObjList<RuntimeFilter> runtimeFilters;
    // the segment whose drivers collect the rows, or null when the consumer does
    private final @Nullable DriverSegment segment;
    // what chooses the build of an execution, or null for a build that the plan fixes
    private final @Nullable PhysicalJoinBuild.SideChoice sides;
    // the join, or the one that builds the slave, then the one that builds the master
    private final ObjList<JoinSpec> specs;
    // what the execution measures as EXPLAIN ANALYZE runs it, or null
    private @Nullable PlanAnalysis analysis;
    private SqlExecutionCircuitBreaker circuitBreaker;
    // the specification of the execution
    private int current;
    // execution context of the open run, cleared on release
    private @Nullable SqlExecutionContext executionContext;
    // the rows that the build in the kernel expects
    private long expectedRows;
    private boolean hasDictionaries;
    private boolean hasDrainedInput;
    private volatile boolean hasRows;
    private boolean hasSetRfHints;
    private volatile boolean isComplete;
    // whether the memory has the build
    private boolean isKept;
    // whether NumberedBuilds dropped row numbers before a deferred empty build materialized
    private volatile boolean isRowNumbersDropped;
    private BatchTestHooks.@Nullable MergeObserver mergeObserver;
    // the builds whose rows have numbers only if those of this one have, or null
    private @Nullable NumberedBuilds numberedBuilds;
    private @Nullable Runnable passableListener;
    // the known row count of the probing side in this execution, or -1 when unknown
    private final AtomicLong probeInputSize = new AtomicLong(-1);
    // an upper bound on probe rows in this execution (valid even when probe has filters), or -1 when unknown
    private final AtomicLong probeRowBound = new AtomicLong(-1);
    // the build in the kernel, 0 until an execution makes it
    private volatile long rows;
    // key count written to symbolMaps for this execution, or 0 when none apply
    private int symbolMapCount;
    // the tasks of the round that merges the rows
    private int taskCount;
    private @Nullable MemoryTracker tracker;

    /**
     * Collects the rows of {@code input} by the drivers of {@code segment}, unless null, for the join of {@code specs}, of
     * which {@code sides} chooses one when there are two. {@code isGate}: see {@link PhysicalJoinBuild}. {@code memory}:
     * that of the build, which stays for the next execution then, or null. Takes {@code input}, unless it fails.
     */
    JoinBuild(BatchPipeline input, @Nullable DriverSegment segment, @Nullable PhysicalJoinBuild.SideChoice sides, ObjList<JoinSpec> specs, boolean isGate,
              @Nullable ObjList<RuntimeFilter> runtimeFilters, @Nullable ExecutionMemory memory, boolean isDefaultMasterBuilt,
              boolean isMasterBuildUnfiltered, boolean isSlaveBuildUnfiltered) {
        assert specs.size() == (sides != null ? 2 : 1);
        this.input = input;
        this.isDefaultMasterBuilt = isDefaultMasterBuilt;
        this.isGate = isGate;
        this.isMasterBuildUnfiltered = isMasterBuildUnfiltered;
        this.isSlaveBuildUnfiltered = isSlaveBuildUnfiltered;
        this.runtimeFilters = runtimeFilters;
        this.memory = memory;
        this.dictionaries = new KeptBlock(memory);
        this.symbolMaps = new KeptBlock(memory);
        this.segment = segment;
        this.sides = sides;
        this.specs = specs;
        final int driverCount = segment != null ? segment.getDriverCount() : 1;
        this.drivers = new ObjList<>(driverCount);
        for (int i = 0; i < driverCount; i++) {
            drivers.add(new Driver(i == 0 ? memory : null));
        }
        this.records = new ObjList<>(specs.size());
        for (int i = 0, n = specs.size(); i < n; i++) {
            records.add(KeptRecords.of(specs.getQuick(i).getBuild()));
        }
        try {
            for (int i = 0, n = specs.size(); i < n; i++) {
                nativeSpecs.add(specs.getQuick(i).createNative());
            }
        } catch (Throwable th) {
            destroySpecs();
            throw th;
        }
    }

    @Override
    public boolean canOverlap() {
        return segment != null;
    }

    @Override
    public void close() {
        assert !opens.isOpen() : "build closed while a reader holds it";
        final Throwable failure = Misc.freeBestEffort(null, input);
        destroy();
        if (runtimeFilters != null) {
            Misc.freeObjListAndKeepObjects(runtimeFilters);
        }
        Misc.freeObjListAndKeepObjects(drivers);
        Misc.free(dictionaries);
        Misc.free(symbolMaps);
        destroySpecs();
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public int combine() {
        return combineBuild(rows);
    }

    private int combineBuild(long handle) {
        final int columnCount = getSpec().getBuild().getColumnCount();
        if (!hasDictionaries && columnCount > 0) {
            final long address = dictionaries.get((long) columnCount * Long.BYTES, tracker);
            for (int i = 0; i < columnCount; i++) {
                Unsafe.putLong(address + (long) i * Long.BYTES, widestDictionary(i));
            }
            symbolMapCount = describeSymbolMaps(address);
            hasDictionaries = true;
        }
        if (!hasSetRfHints && runtimeFilters != null) {
            final long bound = probeRowBound.get();
            final boolean isStaticUnfiltered = getSpec().isMasterBuilt() ? isMasterBuildUnfiltered : isSlaveBuildUnfiltered;
            final long collectedRows = isStaticUnfiltered && expectedRows > 0 ? collectedRowCount() : -1;
            // A statically unfiltered scan (no static WHERE) may still be selectively filtered at runtime
            // by an upstream cascaded runtime filter or dynamic pruning. Keep BUILD_HINT_UNFILTERED only
            // when runtime collection retained at least 7/8 of the raw scan row bound.
            final boolean isUnfiltered = isStaticUnfiltered
                    && (collectedRows < 0 || collectedRows >= expectedRows - (expectedRows >>> 3));
            for (int i = 0, n = runtimeFilters.size(); i < n; i++) {
                final RuntimeFilter rf = runtimeFilters.getQuick(i);
                if (rf.isUnbuilt()) {
                    int flags = isUnfiltered ? NativeRuntimeFilters.BUILD_HINT_UNFILTERED : 0;
                    if (rf.getSpec().hasPruningConsumer()) {
                        flags |= NativeRuntimeFilters.BUILD_HINT_HAS_PRUNING;
                    }
                    if (rf.getSpec().isPruningOnly()) {
                        flags |= NativeRuntimeFilters.BUILD_HINT_MINMAX_ONLY;
                    }
                    rf.setBuildHints(bound, flags);
                }
            }
            hasSetRfHints = true;
        }
        final int activeDrivers = segment != null ? Math.max(1, segment.getActiveDriverCount()) : 1;
        final long dictsAddr = dictionaries.getAddress();
        final long mapsAddr = symbolMapCount > 0 ? symbolMaps.getAddress() : 0;
        int tasks;
        while ((tasks = NativeJoins.nextRoundStep(
                handle,
                dictsAddr,
                columnCount,
                mapsAddr,
                symbolMapCount,
                activeDrivers
        )) == NativeJoins.ROUND_NOT_DONE) {
            checkCancelled();
        }
        return taskCount = tasks;
    }

    private void checkCancelled() {
        BatchDriver.throwIfCancelled(circuitBreaker);
    }

    @Override
    public int getMemoryTag() {
        return MemoryTag.NATIVE_JOIN_MAP;
    }

    /**
     * Destroys all that the kernel has of the build.
     */
    @Override
    public void destroy() {
        for (int i = 0, n = drivers.size(); i < n; i++) {
            drivers.getQuick(i).destroy();
        }
        if (rows != 0) {
            NativeJoins.destroyBuild(rows);
            rows = 0;
        }
        if (isKept) {
            memory.remove(this);
            isKept = false;
        }
    }

    /**
     * The rows that the drivers can deliver take at most their entries in the table and twice their columns, as a large
     * build moves them into its partitions; the scan holds the windows it reads. Linked wide build payloads stay in their
     * blocks without being copied on repartition, making {@code 2 * rowBytes} a conservative upper bound. -1 when the
     * drivers cannot tell their rows or the bytes of their windows, the build has RECORDs, or the kernel copies texts, as
     * it does unless they stay in the pages of a table.
     */
    @Override
    public long estimateBytes(long limit) {
        final long rowCount = segment != null ? segment.rowBound() : -1;
        if (rowCount < 0 || keepsRecords() || getSpec().hasTexts() && !segment.retainsNativePages()) {
            return -1;
        }
        final long windowBytes = segment.readWindowBytes();
        return windowBytes < 0 ? -1 : windowBytes + drivers.size() * DRIVER_BYTES + rowCount * (2 * getSpec().getRowBytes() + ENTRY_BYTES);
    }

    @Override
    public boolean finish(int driver) {
        final Driver own = drivers.getQuick(driver);
        // one without a row did not open
        if (own.isOpen) {
            NativeJoins.finish(rows, own.handle);
        }
        return true;
    }

    @Override
    public int getBusyDriverCount() {
        return segment != null ? segment.getBusyDriverCount() : 0;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return input.getSymbolTable(columnIndex);
    }

    @Override
    public void collectUnbuiltProducedFilters(ObjList<RuntimeFilter> out) {
        if (runtimeFilters != null) {
            for (int i = 0, n = runtimeFilters.size(); i < n; i++) {
                final RuntimeFilter rf = runtimeFilters.getQuick(i);
                if (rf.isUnbuilt()) {
                    out.add(rf);
                }
            }
        }
        input.collectUnbuiltProducedFilters(out);
    }

    @Override
    public boolean hasUnreadyRuntimeFilter(ObjList<RuntimeFilter> candidates) {
        return input.hasUnreadyRuntimeFilter(candidates);
    }

    @Override
    public boolean isPassable() {
        return hasRows || !isGate && !getSpec().needsBuildRows();
    }

    @Override
    public boolean isSelfContained() {
        return segment != null && segment.isSelfContained();
    }

    @Override
    public boolean merge(int part, int driver) {
        if (mergeObserver != null) {
            mergeObserver.onMerge(getSpec().getBuild(), part, taskCount);
        }
        final Driver own = drivers.getQuick(driver);
        own.open();
        NativeJoins.merge(rows, own.handle, part);
        return true;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return input.newSymbolTable(columnIndex);
    }

    @Override
    public void onPassable(Runnable listener) {
        passableListener = listener;
    }

    @Override
    public void open(BatchOpen open) throws SqlException {
        preparationHold.attach(open);
    }

    @Override
    public boolean prepare(Host host) {
        complete();
        return isGate ? !isEmpty() : !isDoneEarly();
    }

    @Override
    public @Nullable DriverSegment getHandoffSegment() {
        return segment != null && runtimeFilters == null && !isComplete ? segment : null;
    }

    @Override
    public boolean finishForDirectHandoff() {
        final boolean canPass = isGate ? !isEmpty() : !isDoneEarly();
        if (!canPass) {
            return false;
        }
        isComplete = true;
        return true;
    }

    @Override
    public void push(int driver, int ordinal, BatchView batch) {
        if (batch.getRowCount() == 0) {
            return;
        }
        drivers.getQuick(driver).push(batch);
        if (!hasRows) {
            hasRows = true;
            final Runnable listener = passableListener;
            if (listener != null) {
                listener.run();
            }
        }
    }

    @Override
    public boolean readsLongBatches() {
        // the kernel cuts a batch into parts, each for less than a call of its own costs
        return true;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        return preparationHold.detach(failure);
    }

    /**
     * Drops the rows. All that the kernel has is as new then.
     */
    @Override
    public void renew() {
        if (rows != 0) {
            NativeJoins.renewBuild(rows, expectedRows, memory.getExcessBytes());
        }
        drivers.getQuick(0).renew();
    }

    @Override
    public void stop() {
        input.stop();
        if (!isComplete && runtimeFilters != null) {
            for (int i = 0, n = runtimeFilters.size(); i < n; i++) {
                runtimeFilters.getQuick(i).markBypassedIfUnbuilt(RuntimeFilter.BypassReason.STOPPED);
            }
        }
    }

    private void destroySpecs() {
        for (int i = 0, n = nativeSpecs.size(); i < n; i++) {
            NativeJoins.destroySpec(nativeSpecs.getQuick(i));
        }
        nativeSpecs.clear();
    }

    private void openDrivers(BatchOpen open) {
        if (segment != null) {
            segment.deliverLocally(this);
        }
        // the side that the segment reads is chosen as it opens
        final int next = sides != null && sides.isMasterBuilt() ? 1 : 0;
        if (next != current) {
            // the last execution left the objects of the other join
            destroy();
            current = next;
        }
        tracker = open.getExecutionContext().getMemoryTracker();
        if (memory != null && !isKept) {
            memory.add(this);
            isKept = true;
        }
        final long rowBound = Math.max(input.rowBound(), 0);
        if (rows == 0) {
            if (segment != null || runtimeFilters != null) {
                rows = NativeJoins.createBuild(getNativeSpec(), ExecutionMemory.allocator(memory, MemoryTag.NATIVE_JOIN_MAP, tracker), rowBound, 0);
            }
        } else if (rowBound != expectedRows) {
            NativeJoins.renewBuild(rows, rowBound, 0);
        }
        expectedRows = rowBound;
        if (keepsRecords()) {
            records.getQuick(current).open(tracker);
        }
        if (runtimeFilters != null) {
            final JoinSpec activeSpec = getSpec();
            final boolean isMasterBuilt = activeSpec.isMasterBuilt();
            for (int i = 0, n = runtimeFilters.size(); i < n; i++) {
                final RuntimeFilter rf = runtimeFilters.getQuick(i);
                final boolean isActive = sides != null && rf.getSpec().getCondition() == RuntimeFilterCatalog.Condition.ALWAYS
                        ? isMasterBuilt == isDefaultMasterBuilt
                        : rf.getSpec().isActiveFor(isMasterBuilt);
                if (!isActive) {
                    rf.markBypassed(RuntimeFilter.BypassReason.SMALLER_SIDE);
                } else if (rf.open(activeSpec, tracker)) {
                    rf.attachToJoin(rows, tracker);
                }
            }
        }
    }

    private void openRows(BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        this.executionContext = executionContext;
        analysis = PlanAnalysis.of(executionContext);
        circuitBreaker = executionContext.getCircuitBreaker();
        mergeObserver = executionContext.getCairoEngine().getBatchTestHooks().getMergeObserver();
        hasDictionaries = false;
        hasDrainedInput = false;
        hasSetRfHints = false;
        symbolMapCount = 0;
        probeInputSize.set(-1);
        probeRowBound.set(-1);
        hasRows = false;
        isComplete = false;
        isRowNumbersDropped = false;
        for (int i = 0, n = drivers.size(); i < n; i++) {
            drivers.getQuick(i).pushedRows = 0;
        }
        input.beginOpen(open);
        open.then(openDriversStep);
    }

    private long collectedRowCount() {
        long total = 0;
        for (int i = 0, n = drivers.size(); i < n; i++) {
            total += drivers.getQuick(i).pushedRows;
        }
        return total;
    }

    private int countActiveDriverHandles(int fromIndex) {
        int count = 0;
        for (int i = fromIndex, n = drivers.size(); i < n; i++) {
            if (drivers.getQuick(i).handle != 0) {
                count++;
            }
        }
        return count;
    }

    private @Nullable Throwable releaseRows(@Nullable Throwable failure) {
        final SqlExecutionContext context = executionContext;
        executionContext = null;
        circuitBreaker = null;
        // the drivers of the segment stop first
        failure = input.release(failure);
        for (int i = 0, n = drivers.size(); i < n; i++) {
            failure = drivers.getQuick(i).release(failure);
        }
        if (keepsRecords()) {
            failure = records.getQuick(current).release(failure);
        }
        final long handle = rows;
        if (handle != 0) {
            try {
                final int parts = Math.toIntExact(NativeJoins.freePartCount(handle));
                if (parts > 1 && NativeJoins.partBytes(handle) >= ParallelFree.MIN_BYTES) {
                    failure = ParallelFree.runBestEffort(context, drivers.size(), parts, part -> NativeJoins.freePart(handle, part), failure);
                }
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        if (memory != null && failure == null) {
            // the first driver collects few rows alone; after completion drivers 1..N are empty shells
            if (!isComplete && countActiveDriverHandles(1) > 1) {
                failure = ParallelFree.runBestEffort(context, drivers.size(), drivers.size() - 1, i -> drivers.getQuick(i + 1).destroy(), failure);
            } else {
                for (int i = drivers.size() - 1; i > 0; i--) {
                    drivers.getQuick(i).destroy();
                }
            }
        } else {
            if (!isComplete && countActiveDriverHandles(0) > 1) {
                failure = ParallelFree.runBestEffort(context, drivers.size(), drivers.size(), i -> drivers.getQuick(i).destroy(), failure);
            }
            // the objects may have stopped half way
            destroy();
        }
        dictionaries.release();
        symbolMaps.release();
        if (runtimeFilters != null) {
            for (int i = 0, n = runtimeFilters.size(); i < n; i++) {
                failure = runtimeFilters.getQuick(i).release(failure);
            }
        }
        return failure;
    }

    /**
     * Describes backing table symbol maps for large SYMBOL key columns so the kernel can probe them directly without
     * building an upfront in-memory hash index over every symbol in the table.
     */
    private int describeSymbolMaps(long dictionariesAddress) {
        final JoinSpec spec = getSpec();
        final int keyCount = spec.getKeyCount();
        if (keyCount <= 0) {
            return 0;
        }
        long base = 0;
        for (int i = 0; i < keyCount; i++) {
            if (spec.getKeyType(i) != ColumnType.SYMBOL) {
                continue;
            }
            final int col = spec.getBuildKeyColumn(i);
            final SymbolMapReaderImpl map = backingSymbolMap(col, dictionariesAddress);
            if (map != null) {
                if (base == 0) {
                    final long size = (long) keyCount * NativeTimeJoins.SYMBOL_MAP_SIZE;
                    base = symbolMaps.get(size, tracker);
                    for (long off = 0; off < size; off += Long.BYTES) {
                        Unsafe.putLong(base + off, 0);
                    }
                }
                final long desc = base + (long) i * NativeTimeJoins.SYMBOL_MAP_SIZE;
                final AbstractBitmapIndexReader index = map.getIndexReader();
                Unsafe.putLong(desc + NativeTimeJoins.SYMBOL_MAP_DICTIONARY_OFFSET, Unsafe.getLong(dictionariesAddress + (long) col * Long.BYTES));
                Unsafe.putLong(desc + NativeTimeJoins.SYMBOL_MAP_ENTRIES_OFFSET, index.getKeyBaseAddress() + BitmapIndexUtils.getKeyEntryOffset(0));
                Unsafe.putLong(desc + NativeTimeJoins.SYMBOL_MAP_ENTRY_COUNT_OFFSET, index.getKeyCount());
                Unsafe.putLong(desc + NativeTimeJoins.SYMBOL_MAP_BLOCKS_OFFSET, index.getValueBaseAddress());
                Unsafe.putLong(desc + NativeTimeJoins.SYMBOL_MAP_BLOCKS_SIZE_OFFSET, index.getValueMemorySize());
                Unsafe.putLong(desc + NativeTimeJoins.SYMBOL_MAP_BLOCK_MASK_OFFSET, index.getValueBlockCapacity());
                Unsafe.putLong(desc + NativeTimeJoins.SYMBOL_MAP_MAX_HASH_OFFSET, map.getMaxHash());
            }
        }
        return base != 0 ? keyCount : 0;
    }

    private @Nullable SymbolMapReaderImpl backingSymbolMap(int column, long dictionariesAddress) {
        final long widest = Unsafe.getLong(dictionariesAddress + (long) column * Long.BYTES);
        if (widest == 0 || (Unsafe.getInt(widest + NativeExpressions.SYMBOLS_DESC_FLAGS_OFFSET) & NativeExpressions.SYMBOLS_DESC_FLAG_FILES) == 0) {
            return null;
        }
        final SymbolTable table = symbolTableOf(column, widest);
        if (table == null || !(table.getBackingSymbolMapReader() instanceof SymbolMapReaderImpl map)) {
            return null;
        }
        final MemoryR values = map.getSymbolValuesColumn();
        final AbstractBitmapIndexReader index = map.getIndexReader();
        if (map.getSymbolCount() <= 4_096
                || (map.getSymbolCount() > 65_536 && probeInputSize.get() > 2L * map.getSymbolCount())
                || values == null
                || index == null
                || !index.isOpen()
                || index.getKeyCount() <= 0
                || index.getKeyBaseAddress() == 0
                || index.getValueBaseAddress() == 0
                || index.getValueMemorySize() <= 0
                || index.getValueBlockCapacity() < 0
                || map.getMaxHash() <= 0
                || values.getPageAddress(0) != Unsafe.getLong(widest + NativeExpressions.SYMBOLS_DESC_VALUES_OFFSET)) {
            return null;
        }
        return map;
    }

    /**
     * Returns the unwrapped {@link SymbolTable} from the driver whose dictionary description matches {@code widest},
     * falling back to the build input's symbol table when no driver recorded it.
     */
    private @Nullable SymbolTable symbolTableOf(int column, long widest) {
        for (int i = 0, n = drivers.size(); i < n; i++) {
            final NativeBatch batch = drivers.getQuick(i).batches.getQuick(current);
            if (batch.getDictionaryAddress(column) == widest) {
                final SymbolTable table = NativeDictionary.source(batch.getSymbolTable(column));
                if (table != null) {
                    return table;
                }
            }
        }
        return NativeDictionary.source(getSymbolTable(column));
    }

    /**
     * The dictionary of {@code column} that a driver described with the most keys, as each knows those of its rows.
     */
    private long widestDictionary(int column) {
        long widest = 0;
        for (int i = 0, n = drivers.size(); i < n; i++) {
            widest = NativeDictionary.wider(widest, drivers.getQuick(i).batches.getQuick(current).getDictionary(column));
        }
        return widest;
    }

    /**
     * Collects the rows, unless they are complete. It may return with saved state after registering a task wait, and the
     * next call goes on.
     */
    void complete() {
        if (hasDrainedInput) {
            return;
        }
        final int caller = analysis != null ? analysis.enter(this) : 0;
        try {
            // the drivers of a segment complete the rows before it ends
            BatchView batch;
            while ((batch = input.next()) != null) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                push(0, 0, batch);
            }
            if (segment == null && rows != 0) {
                completeAlone(1, circuitBreaker);
            }
        } finally {
            if (analysis != null) {
                analysis.leave(caller);
            }
        }
        if (runtimeFilters != null) {
            for (int i = 0, n = runtimeFilters.size(); i < n; i++) {
                runtimeFilters.getQuick(i).refreshAfterBuild(!hasRows);
            }
        }
        hasDrainedInput = true;
        isComplete = true;
    }

    /**
     * Marks all unbuilt runtime filters produced by this build as bypassed when the build is skipped (e.g. empty probe).
     */
    void bypassRuntimeFilters(RuntimeFilter.BypassReason reason) {
        if (runtimeFilters != null) {
            for (int i = 0, n = runtimeFilters.size(); i < n; i++) {
                runtimeFilters.getQuick(i).markBypassedIfUnbuilt(reason);
            }
        }
    }

    /**
     * A reader in the kernel of the columns that the numbers of the rows lead to, see {@link JoinSpec#getNumberedColumns},
     * those at the places {@code picked} or all for null, with memory from {@code allocator}.
     */
    public long createNumberedReader(@Nullable IntList picked, long allocator) {
        final IntList columns = getSpec().getNumberedColumns();
        final int count = picked != null ? picked.size() : columns.size();
        final long size = (long) count * Integer.BYTES;
        final long address = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
        try {
            for (int i = 0; i < count; i++) {
                Unsafe.putInt(address + (long) i * Integer.BYTES, columns.getQuick(picked != null ? picked.getQuick(i) : i));
            }
            return NativeJoins.createNumberedReader(getNativeSpec(), address, count, allocator);
        } finally {
            Unsafe.free(address, size, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * Has the join return the columns that the numbers of the rows lead to, and no numbers.
     */
    synchronized void dropRowNumbers() {
        isRowNumbersDropped = true;
        if (rows != 0) {
            NativeJoins.dropRowNumbers(rows);
        }
    }

    /**
     * The place among {@link #getSpecs()} of the join of the open execution.
     */
    int getCurrent() {
        return current;
    }

    /**
     * The address of the specification of the open execution.
     */
    long getNativeSpec() {
        return nativeSpecs.getQuick(current);
    }

    /**
     * The address of the build of the open execution, which the probes read once it is complete.
     */
    public long getRows() {
        final long currentRows = rows;
        return currentRows != 0 ? currentRows : createEmptyRows();
    }

    private void completeEmptyBuild(long handle) {
        for (int parts = combineBuild(handle); parts > 0; parts = combineBuild(handle)) {
            for (int i = 0; i < parts; i++) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                if (mergeObserver != null) {
                    mergeObserver.onMerge(getSpec().getBuild(), i, taskCount);
                }
                final Driver own = drivers.getQuick(0);
                own.open();
                NativeJoins.merge(handle, own.handle, i);
            }
        }
    }

    private synchronized long createEmptyRows() {
        if (rows != 0) {
            return rows;
        }
        final long created = NativeJoins.createBuild(
                getNativeSpec(),
                ExecutionMemory.allocator(memory, MemoryTag.NATIVE_JOIN_MAP, tracker),
                expectedRows,
                0
        );
        try {
            if (segment == null) {
                completeEmptyBuild(created);
            }
            if (isRowNumbersDropped) {
                NativeJoins.dropRowNumbers(created);
            }
        } catch (Throwable th) {
            NativeJoins.destroyBuild(created);
            throw th;
        }
        rows = created;
        return created;
    }

    private void ensureRows() {
        if (rows == 0) {
            rows = NativeJoins.createBuild(getNativeSpec(), ExecutionMemory.allocator(memory, MemoryTag.NATIVE_JOIN_MAP, tracker), expectedRows, 0);
        }
    }

    /**
     * Runtime filters produced by this join build, or null when none are planned.
     */
    @Nullable ObjList<RuntimeFilter> getRuntimeFilters() {
        return runtimeFilters;
    }

    /**
     * The join of the open execution.
     */
    JoinSpec getSpec() {
        return specs.getQuick(current);
    }

    ObjList<JoinSpec> getSpecs() {
        return specs;
    }

    /**
     * Whether no two rows have the same keys, once the rows are complete, and the output has their numbers where a GROUP BY
     * reads these.
     */
    boolean hasNumberedKeys() {
        for (int i = 0, n = specs.size(); i < n; i++) {
            if (specs.getQuick(i).isNumbered()) {
                return hasRowNumbers();
            }
        }
        final long handle = rows;
        return handle != 0
                ? NativeJoins.hasUniqueKeys(handle)
                : getSpec().isKeyed() && (!getSpec().returnsSomeProbeRows() || getSpec().getPairs() != null);
    }

    /**
     * Whether the output of the join has the numbers of the rows, once these are complete: the consumer reads them, and no
     * two rows have the same keys.
     */
    public boolean hasRowNumbers() {
        final long handle = rows;
        return handle != 0 ? NativeJoins.rowNumbers(handle) > 0 : !isRowNumbersDropped && getSpec().isNumbered();
    }

    /**
     * Whether no probing row adds to the output of the join, once the rows are complete.
     */
    boolean isDoneEarly() {
        return rows == 0 ? getSpec().needsBuildRows() : NativeJoins.isDoneEarly(rows);
    }

    long getRowCount() {
        return isComplete && rows != 0 ? NativeJoins.rowCount(rows) : 0;
    }

    boolean isEmpty() {
        return rows == 0 || NativeJoins.rowCount(rows) == 0;
    }

    boolean isSmall() {
        return BatchRuntime.isSmall(input.rowBound());
    }

    /**
     * Whether a probing row can match many rows: their keys tell once the rows are complete, and before that they may if
     * there may be many rows.
     */
    boolean matchesManyRows() {
        final JoinSpec spec = getSpec();
        if (!spec.isKeyed()) {
            return true;
        }
        if (isComplete && rows != 0) {
            return !(spec.returnsSomeProbeRows() && spec.getPairs() == null) && !NativeJoins.hasUniqueKeys(rows);
        }
        return !isSmall();
    }

    /**
     * The units in which the readers share the rows that the join returns by themselves: none of a build that the execution
     * stopped, as no row passes a later step, or of the input whose rows return as they probe.
     */
    long getUnitCount() {
        return isComplete && rows != 0 && getSpec().returnsBuildRows() ? NativeJoins.units(rows) : 0;
    }

    /**
     * The rows have numbers only if those of all of {@code builds} have.
     */
    void joinNumbered(NumberedBuilds builds) {
        numberedBuilds = builds;
        builds.add(this);
    }

    /**
     * Whether the build has RECORD columns, whose values only {@link #publishRecords} brings to the output of the kernel.
     */
    boolean keepsRecords() {
        return records.getQuick(current) != null;
    }

    /**
     * The values of the RECORD columns of the build, or null when it has none.
     */
    @Nullable KeptRecords getRecords() {
        return records.getQuick(current);
    }

    /**
     * Notes the probing side's known row count before the build combines, so large symbol dictionaries that would
     * thrash random index probes across far more probe rows build a compact in-memory index instead.
     */
    void noteProbeSize(long inputSize) {
        if (inputSize < 0) {
            return;
        }
        long current = probeInputSize.get();
        while (inputSize > current && !probeInputSize.compareAndSet(current, inputSize)) {
            current = probeInputSize.get();
        }
    }

    /**
     * Notes an upper bound on probe rows before the build combines, so runtime filters skip Bloom construction when
     * the build side is at least as large as the probe side.
     */
    void noteProbeRowBound(long bound) {
        if (bound < 0) {
            return;
        }
        long current = probeRowBound.get();
        while (bound > current && !probeRowBound.compareAndSet(current, bound)) {
            current = probeRowBound.get();
        }
    }

    /**
     * Opens the build for one more reader of the execution, see {@link SharedOpen}.
     */
    public SharedOpen.Hold<BatchOpen> newHold() {
        return opens.newHold();
    }

    /**
     * Makes {@code output}, what the kernel returns for {@code column} of the build, its values where the column is a
     * RECORD.
     */
    void publishRecords(int column, ColumnView output) {
        if (keepsRecords()) {
            records.getQuick(current).publish(column, output);
        }
    }

    /**
     * The rows that the build will have, or -1 when it cannot tell before it reads them.
     */
    long reportedSize() {
        return input.reportedSize();
    }

    /**
     * As {@link #reportedSize}, but from an input that counts its rows for it.
     */
    long calculateSize() {
        return input.calculateSize();
    }

    /**
     * Decides whether the join returns the numbers of the rows. Whoever reads the rows calls it first, once they are complete.
     */
    void settleNumbers() {
        if (numberedBuilds != null) {
            numberedBuilds.settle();
        }
    }

    /**
     * The rows that one driver collects.
     */
    private final class Driver implements QuietCloseable {
        // by specification: the batches of its build
        private final ObjList<NativeBatch> batches;
        private final @Nullable ExecutionMemory memory;
        private long handle;
        private boolean isOpen;
        private long pushedRows;

        private Driver(@Nullable ExecutionMemory memory) {
            this.memory = memory;
            this.batches = new ObjList<>(specs.size());
            for (int i = 0, n = specs.size(); i < n; i++) {
                batches.add(new NativeBatch(specs.getQuick(i).getBuild(), memory));
            }
        }

        @Override
        public void close() {
            Misc.freeObjListAndKeepObjects(batches);
        }

        private void destroy() {
            if (handle != 0) {
                NativeJoins.destroyBuildDriver(handle);
                handle = 0;
            }
        }

        /**
         * Opens the driver, once in an execution, which makes the one in the kernel unless the last execution left it.
         */
        private void open() {
            if (!isOpen) {
                batches.getQuick(current).open(tracker);
                if (handle == 0) {
                    handle = NativeJoins.createBuildDriver(getNativeSpec(), ExecutionMemory.allocator(memory, MemoryTag.NATIVE_JOIN_MAP, tracker));
                }
                isOpen = true;
            }
        }

        private void push(BatchView batch) {
            ensureRows();
            open();
            final NativeBatch columns = batches.getQuick(current);
            final KeptRecords kept = records.getQuick(current);
            if (kept == null) {
                push(columns, batch, null);
                return;
            }
            synchronized (kept) {
                push(columns, batch, kept);
            }
        }

        private void push(NativeBatch columns, BatchView batch, @Nullable KeptRecords kept) {
            final long descriptors = columns.describeKept(batch, input.retainsNativePages(), kept);
            final int rowCount = batch.getRowCount();
            if (!NativeJoins.push(rows, handle, descriptors, columns.getColumnCount(), rowCount, columns.getLasting())) {
                throw NativeExpressions.cellError(NativeJoins.buildFailure(handle));
            }
            pushedRows += rowCount;
        }

        private @Nullable Throwable release(@Nullable Throwable failure) {
            isOpen = false;
            pushedRows = 0;
            for (int i = 0, n = batches.size(); i < n; i++) {
                failure = batches.getQuick(i).release(failure);
            }
            return failure;
        }

        private void renew() {
            if (handle != 0) {
                NativeJoins.renewBuildDriver(handle, rows, memory.getExcessBytes());
            }
        }
    }
}
