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

import io.questdb.griffin.batch.BatchDriver;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.ParallelFree;
import io.questdb.griffin.batch.PipelineSink;
import io.questdb.griffin.batch.SharedOpen;
import io.questdb.griffin.batch.expr.NativeRun;
import io.questdb.griffin.batch.join.BuildRowNumbers;
import io.questdb.griffin.batch.join.JoinBuild;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeGroups;
import io.questdb.griffin.batch.kernel.NativeJoins;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.scan.ScanPrefilter;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;

import java.util.function.IntConsumer;
import java.util.function.LongConsumer;

import org.jetbrains.annotations.Nullable;

/**
 * The groups of a GROUP BY that hashes its keys, in the Rust kernel, see {@link GroupSpec}: each driver finds the groups of
 * the rows it produces, and once all rows are read they merge what they found, part by part. The groups are then read in
 * parts, see {@link HashGroupsReader}. Every grouping set has groups of its own, which the drivers find in the same rows
 * and merge at the same time. Over a join that numbers the rows of its build, see {@link BuildRowNumbers}, an execution
 * finds the groups of one of two sets: by the number where the build has one row for each key, else by the keys.
 * <p>
 * The objects of the kernel stay for the next execution where they are small, see {@link ExecutionMemory}, retaining
 * parallel drivers within its idle byte budget while dropping extra readers after the first.
 */
final class HashGroups implements ExecutionMemory.Kept, PipelineSink, NativeRun.GroupPushTarget, QuietCloseable {
    // Maximum unordered LIMIT group count eligible for probe-only admission capping (must match Rust MAX_CAPPED_GROUPS).
    private static final long MAX_ADMISSION_CAP = 4_096;
    // Unordered LIMIT above this aggregated HashGroups for probe-only admission capping, or null.
    private final @Nullable GroupLimit admissionLimit;
    private final ObjList<SharedOpen.Hold<BatchOpen>> buildHolds;
    // those whose row numbers the rows may have, the one whose rows are the groups first
    private final ObjList<JoinBuild> builds;
    private final ObjList<AggregateCall> calls;
    // each made by its own thread when it gets its first rows, or a task
    private final ObjList<Driver> drivers = new ObjList<>();
    private final IntConsumer destroyAllDriver = i -> drivers.getQuick(i).destroy();
    private final IntConsumer destroyExtraDriver = i -> drivers.getQuick(i + 1).destroy();
    // narrow per-partition fused Top-N or outer aggregate consumer, or null
    private final @Nullable FusedGroupConsumer fusedConsumer;
    private final boolean isMorselOrdered;
    // whether the specifications of the kernel stay from one execution to the next
    private final boolean isSpecFixed;
    // of the groups, the drivers and the readers in the kernel, or null
    private final @Nullable ExecutionMemory memory;
    private final ObjList<HashGroupsReader> readers = new ObjList<>();
    private final ObjList<KeyedGroups> sets = new ObjList<>();
    private final GroupSpec spec;
    // what the execution measures as EXPLAIN ANALYZE runs it, or null
    private @Nullable PlanAnalysis analysis;
    private @Nullable SqlExecutionCircuitBreaker circuitBreaker;
    private int driverCount;
    private @Nullable SqlExecutionContext executionContext;
    private @Nullable LongConsumer groupBypassObserver;
    // total distinct groups across active sets when spec.isCountOnly() is true
    private long groupCount;
    // whether any combine round produced multiple parallel merge tasks in the open execution
    private boolean hasPartitionedCombine;
    // whether probe-only admission capping is armed in Rust for the open execution
    private boolean isAdmissionCapped;
    // whether every row is in its group
    private boolean isComplete;
    // whether a deterministic LIMIT 0 / empty range above this grouping skips all input
    private boolean isEmptyLimit;
    // whether the memory has the groups in its list
    private boolean isKept;
    // whether the groups are those of the numbers. The build is the same for every driver that asks.
    private volatile boolean isNumbered;
    // query memory limit active when sets were created or last renewed
    private long lastMemoryLimit;
    private @Nullable Runnable nativeStepObserver;
    // of all sets, once their groups are complete
    private int partCount;
    private boolean retainsPages;
    private @Nullable MemoryTracker tracker;

    /**
     * Takes {@code calls}, those of {@code spec}. {@code builds}: those whose row numbers the rows may have, the one whose
     * rows are the groups first. {@code memory}: that of the groups, which stay for the next execution then, or null.
     */
    HashGroups(
            GroupSpec spec,
            ObjList<AggregateCall> calls,
            ObjList<JoinBuild> builds,
            @Nullable ExecutionMemory memory,
            @Nullable FusedGroupConsumer fusedConsumer,
            @Nullable GroupLimit admissionLimit
    ) {
        this.spec = spec;
        this.calls = calls;
        this.builds = builds;
        this.buildHolds = new ObjList<>(builds.size());
        for (int i = 0, n = builds.size(); i < n; i++) {
            buildHolds.add(builds.getQuick(i).newHold());
        }
        this.memory = memory;
        this.fusedConsumer = fusedConsumer;
        this.admissionLimit = admissionLimit;
        this.isMorselOrdered = spec.isMorselOrdered();
        this.isSpecFixed = GroupSpec.hasFixedParams(calls) && (fusedConsumer == null || fusedConsumer.isSpecFixed());
        for (int i = 0, n = spec.getSetCount(); i < n; i++) {
            sets.add(new KeyedGroups());
        }
    }

    @Override
    public void close() {
        destroy();
        destroySpecs();
        Misc.free(admissionLimit);
        Misc.free(fusedConsumer);
        Misc.freeObjListAndKeepObjects(drivers);
        Misc.freeObjList(calls);
    }

    @Override
    public int combine() {
        checkCancelled();
        int taskCount = 0;
        for (int i = getSetLo(), n = getSetHi(); i < n; i++) {
            final KeyedGroups set = sets.getQuick(i);
            set.firstPart = taskCount;
            int setTasks;
            while ((setTasks = NativeGroups.nextRoundStep(set.address)) == NativeGroups.ROUND_NOT_DONE) {
                checkCancelled();
            }
            if (setTasks == NativeGroups.ROUND_FAILED_CELL) {
                throw NativeExpressions.cellError(NativeGroups.fusedFailure(set.address));
            }
            taskCount += setTasks;
        }
        if (taskCount > 1) {
            hasPartitionedCombine = true;
        }
        if (taskCount == 0) {
            final int setLo = getSetLo();
            final int setHi = getSetHi();
            if (setHi - setLo > 1) {
                // grouping sets share one limit per string_agg() call, as legacy's touchedMemorySize does
                for (int c = 0, callCount = calls.size(); c < callCount; c++) {
                    final AggregateCall call = calls.getQuick(c);
                    if (call.limitsTexts()) {
                        final long maxBytes = call.getParams().getQuick(1);
                        long bytes = 0;
                        for (int i = setLo; i < setHi; i++) {
                            final long setBytes = NativeGroups.textBytes(sets.getQuick(i).address, c);
                            if (bytes > maxBytes || setBytes > maxBytes - bytes) {
                                throw CairoException.nonCritical().position(call.getPosition())
                                        .put("string_agg() result exceeds max size of ").put(maxBytes).put(" bytes");
                            }
                            bytes += setBytes;
                        }
                    }
                }
            }
            // the groups are complete
            partCount = 0;
            groupCount = 0;
            long bypassedRows = 0;
            for (int i = setLo; i < setHi; i++) {
                final KeyedGroups set = sets.getQuick(i);
                set.firstPart = partCount;
                if (groupBypassObserver != null) {
                    bypassedRows += NativeGroups.bypassedRows(set.address);
                }
                if (fusedConsumer != null) {
                    groupCount += NativeGroups.count(set.address);
                    fusedConsumer.onComplete(set.address);
                } else if (spec.isCountOnly()) {
                    groupCount += NativeGroups.count(set.address);
                } else {
                    partCount += NativeGroups.partCount(set.address);
                }
            }
            if (groupBypassObserver != null) {
                groupBypassObserver.accept(bypassedRows);
            }
            isComplete = true;
            // extra drivers never push or merge again in this execution; release them early when partitioned or unkept,
            // parallelizing destruction on large multi-driver runs to avoid stalling Thread 0
            if (fusedConsumer != null) {
                if (memory == null || hasPartitionedCombine) {
                    final int count = drivers.size();
                    if (count > 1 && (hasPartitionedCombine || groupCount >= 16_384L)) {
                        CairoException.rethrowCleanupFailure(ParallelFree.runBestEffort(executionContext, count, destroyAllDriver, null));
                    } else {
                        for (int i = count - 1; i >= 0; i--) {
                            drivers.getQuick(i).destroy();
                        }
                    }
                }
            } else if (partCount > 1 || memory == null) {
                final int extra = drivers.size() - 1;
                if (extra > 1 && (getPartBytes() >= ParallelFree.MIN_BYTES || groupCount >= 16_384L)) {
                    CairoException.rethrowCleanupFailure(ParallelFree.runBestEffort(executionContext, extra, destroyExtraDriver, null));
                } else {
                    for (int i = drivers.size() - 1; i > 0; i--) {
                        drivers.getQuick(i).destroy();
                    }
                }
            }
        }
        return taskCount;
    }

    @Override
    public void endLead() {
        if (isAdmissionCapped) {
            NativeGroups.endAdmission(sets.getQuick(0).address);
        }
    }

    @Override
    public boolean finish(int driver) {
        final Driver own = drivers.getQuick(driver);
        long groupCount = 0;
        // a driver without a row has none
        if (own.rows.isOpen()) {
            for (int i = getSetLo(), n = getSetHi(); i < n; i++) {
                groupCount += NativeGroups.finish(sets.getQuick(i).address, own.handles.getQuick(i));
            }
        }
        if (analysis != null) {
            analysis.addRows(this, groupCount);
        }
        return true;
    }

    @Override
    public int getMemoryTag() {
        return MemoryTag.NATIVE_GROUP_BY_FUNCTION;
    }

    @Override
    public boolean isLeadComplete() {
        return !isAdmissionCapped || NativeGroups.isAdmissionDecided(sets.getQuick(0).address);
    }

    @Override
    public @Nullable ScanPrefilter getScanPrefilter() {
        if (!isAdmissionCapped || sets.size() != 1) {
            return null;
        }
        final long address = sets.getQuick(0).address;
        if (address == 0) {
            return null;
        }
        final int column = NativeGroups.frozenPrefilterColumn(address);
        return column >= 0 ? new FrozenScanPrefilter(address, column) : null;
    }

    @Override
    public boolean merge(int part, int driver) {
        checkCancelled();
        final int set = getSet(part);
        final KeyedGroups groups = sets.getQuick(set);
        final Driver own = drivers.getQuick(driver);
        own.open();
        int status;
        while ((status = NativeGroups.mergeWorker(groups.address, own.handles.getQuick(set), part - groups.firstPart, driver)) == NativeGroups.MERGE_NOT_DONE) {
            checkCancelled();
        }
        if (status == NativeGroups.MERGE_FAILED_CELL) {
            throw NativeExpressions.cellError(NativeGroups.fusedFailure(groups.address));
        }
        return true;
    }

    @Override
    public boolean needsInput() {
        return !isEmptyLimit && !(fusedConsumer instanceof FusedGroupConsumer.TopN topN && topN.isEmptyLimit());
    }

    @Override
    public boolean wantsLead() {
        return isAdmissionCapped;
    }

    @Override
    public @Nullable NativeRun.GroupPushTarget asGroupPushTarget() {
        return canFuseGroupPush() ? this : null;
    }

    @Override
    public void advanceGroupMorselRows(int driver, long pushedRows) {
        drivers.getQuick(driver).rows.advanceMorselRows(pushedRows);
    }

    @Override
    public void beginGroupPush(int driver, int morsel) {
        final Driver own = drivers.getQuick(driver);
        own.open();
        own.beginMorsel(morsel);
    }

    @Override
    public void describeGroupInputs(NativeRun run) {
        spec.describeGroupInputs(run);
    }

    @Override
    public long getGroupDriverHandle(int driver) {
        return drivers.getQuick(driver).handles.getQuick(0);
    }

    @Override
    public long getGroupFirstToken(int driver) {
        return drivers.getQuick(driver).rows.getFirstToken();
    }

    @Override
    public long getGroupingHandle() {
        return sets.getQuick(0).address;
    }

    @Override
    public boolean hasGroupTokenReads() {
        return spec.hasTokenReads();
    }

    @Override
    public boolean isGroupRetainingPages() {
        return retainsPages;
    }

    @Override
    public boolean isGroupBackward() {
        return spec.isBackward();
    }

    private boolean canFuseGroupPush() {
        return !isEmptyLimit
                && spec.getSetCount() == 1
                && spec.getNumbers() == null
                && !spec.isCountOnly()
                && !spec.isRowCount()
                && !spec.isSymbolDistinctCount()
                && !spec.isTimestampEndpoints()
                && !spec.isMorselOrdered()
                && executionContext != null
                && !executionContext.getCairoEngine().getBatchTestHooks().isGroupPushFusionDeclined();
    }

    @Override
    public void push(int driver, int ordinal, BatchView batch) {
        final Driver own = drivers.getQuick(driver);
        own.open();
        own.beginMorsel(ordinal);
        own.push(own.rows.describe(batch));
    }

    @Override
    public boolean readsLongBatches() {
        // the kernel cuts a batch into parts, each for less than a call of its own costs
        return true;
    }

    /**
     * Adds a reader of the groups, which keeps its readers in the kernel as long as the groups say.
     */
    void addReader(HashGroupsReader reader) {
        readers.add(reader);
    }

    /**
     * Completes the groups of an execution with a single driver.
     */
    void complete(SqlExecutionCircuitBreaker circuitBreaker) {
        finish(0);
        int parts;
        while ((parts = combine()) > 0) {
            for (int i = 0; i < parts; i++) {
                circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                merge(i, 0);
            }
        }
    }

    /**
     * Adds to {@code handles}, by build whose rows have numbers, the reader in the kernel of the keys of numbered groups that
     * {@code columns} takes of the build, or 0 when it takes none, for one of {@link #addReader our readers}.
     */
    void addNumberedReaders(GroupColumns columns, LongList handles) {
        for (int i = 0, n = builds.size(); i < n; i++) {
            handles.add(columns.hasNumberedKeys(i) ? builds.getQuick(i).createNumberedReader(columns.getNumberedKeys(i), allocator()) : 0);
        }
    }

    /**
     * A reader of the {@code picked} columns that the kernel has of the groups of set {@code set}, or of all for null, for one
     * of {@link #addReader our readers}.
     */
    long createReader(int set, @Nullable IntList picked) {
        return NativeGroups.createReader(sets.getQuick(set).spec, picked, allocator());
    }

    /**
     * Frees part {@code part} of the groups, of which nobody uses anything any longer. Threads may free different parts at
     * once.
     */
    void freePart(int part) {
        assert isComplete;
        if (partCount > 1) {
            final KeyedGroups set = sets.getQuick(getSet(part));
            NativeGroups.freePart(set.address, part - set.firstPart);
        }
    }

    /**
     * The address of the groups of set {@code set} in the open execution.
     */
    long getAddress(int set) {
        return sets.getQuick(set).address;
    }

    /**
     * The first of the parts of set {@code set}, those of a round while the drivers merge.
     */
    int getFirstPart(int set) {
        return sets.getQuick(set).firstPart;
    }

    /**
     * The bytes that {@link #freePart} frees for all parts, once the groups are complete.
     */
    long getPartBytes() {
        assert isComplete;
        long bytes = 0;
        if (partCount > 1) {
            for (int i = getSetLo(), n = getSetHi(); i < n; i++) {
                bytes += NativeGroups.partBytes(sets.getQuick(i).address);
            }
        }
        return bytes;
    }

    /**
     * The total distinct groups across active sets, once complete in count-only mode.
     */
    long getGroupCount() {
        assert isComplete;
        return groupCount;
    }

    /**
     * The parts in which readers take the groups, once they are complete.
     */
    int getPartCount() {
        return partCount;
    }

    /**
     * The set that part {@code part} belongs to.
     */
    int getSet(int part) {
        int set = getSetHi() - 1;
        while (sets.getQuick(set).firstPart > part) {
            set--;
        }
        return set;
    }

    @Nullable FusedGroupConsumer getFusedConsumer() {
        return fusedConsumer;
    }

    GroupSpec getSpec() {
        return spec;
    }

    /**
     * Whether the groups are those of the numbers of the build rows, see {@link BuildRowNumbers}, once a driver has rows.
     */
    boolean isNumbered() {
        return isNumbered;
    }

    /**
     * Tells what measures the execution, if anything does, whether {@code owner}, whose step is the GROUP BY, reads groups
     * by number or by the keys. Called once the groups are complete.
     */
    void noteWay(Object owner) {
        if (analysis != null && builds.size() > 0) {
            analysis.addFact(owner, "grouped by", isNumbered ? "build row" : "keys");
        }
    }

    /**
     * Opens the groups for {@code driverCount} drivers of the execution that {@code open} opens. {@code retainsPages}:
     * whether their input stays as long as the groups and {@link BatchSource#retainsNativePages retains its pages}.
     * {@code expectedRows}: estimated total input rows across all drivers, or negative when unknown.
     */
    void open(BatchOpen open, int driverCount, boolean retainsPages, long expectedRows) throws SqlException {
        open(open, null, driverCount, retainsPages, expectedRows, false);
    }

    /**
     * Opens the groups for {@code driverCount} drivers of the execution that {@code open} opens, with {@code input}
     * providing static symbol tables for any fused consumer or admission limit, and {@code hasHandedInput} noting
     * whether upstream drivers hand batches directly into this segment.
     */
    void open(
            BatchOpen open,
            @Nullable SymbolTableSource input,
            int driverCount,
            boolean retainsPages,
            long expectedRows,
            boolean hasHandedInput
    ) throws SqlException {
        final SqlExecutionContext context = open.getExecutionContext();
        for (int i = 0, n = buildHolds.size(); i < n; i++) {
            buildHolds.getQuick(i).attach(open);
        }
        hasPartitionedCombine = false;
        isAdmissionCapped = false;
        isComplete = false;
        isEmptyLimit = false;
        isNumbered = false;
        partCount = 0;
        groupCount = 0;
        analysis = PlanAnalysis.of(context);
        executionContext = context;
        circuitBreaker = context.getCircuitBreaker();
        final var hooks = context.getCairoEngine().getBatchTestHooks();
        groupBypassObserver = hooks.getGroupBypassObserver();
        nativeStepObserver = hooks.getNativeStepObserver();
        tracker = context.getMemoryTracker();
        this.retainsPages = retainsPages;
        for (int i = 0, n = sets.size(); i < n; i++) {
            final KeyedGroups set = sets.getQuick(i);
            if (set.spec == 0) {
                set.spec = spec.createNative(calls, i, context);
            }
        }
        while (drivers.size() < driverCount) {
            drivers.add(new Driver(memory));
        }
        if (memory != null && !isKept) {
            memory.add(this);
            isKept = true;
        }
        final long rowHint = Math.max(0L, expectedRows);
        final boolean isFilteredHint = rowHint > 0 && input instanceof BatchSource source && source.reportedSize() < 0;
        final long memoryLimit = tracker != null ? tracker.getEffectiveLimit() : 0L;
        if (fusedConsumer != null) {
            assert sets.size() == 1 && input != null;
            fusedConsumer.open(input, driverCount, rowHint, tracker, context);
            final KeyedGroups set = sets.getQuick(0);
            set.address = fusedConsumer.createOrRenew(set.address, set.spec, allocator(), driverCount);
            NativeGroups.setExpectedRowsFiltered(set.address, rowHint, isFilteredHint);
            NativeGroups.setKeyCardinalityBound(set.address, keyCardinalityBound(0, input));
            if (fusedConsumer instanceof FusedGroupConsumer.TopN topN && topN.isEmptyLimit()) {
                isEmptyLimit = true;
                isComplete = true;
            }
        } else {
            long admissionCap = 0;
            if (admissionLimit != null) {
                assert sets.size() == 1 && input != null;
                admissionLimit.open(input, context);
                final long needed = admissionLimit.getAdmissionGroupCount();
                if (needed == 0) {
                    isEmptyLimit = true;
                } else if (needed > 0 && needed <= MAX_ADMISSION_CAP && !hasHandedInput && spec.supportsAdmissionCap()) {
                    admissionCap = needed;
                }
            }
            for (int i = 0, n = sets.size(); i < n; i++) {
                final KeyedGroups set = sets.getQuick(i);
                if (set.address == 0) {
                    set.address = spec.isCountOnly()
                            ? NativeGroups.createCountOnly(set.spec, allocator(), driverCount, 0, 0)
                            : NativeGroups.create(set.spec, allocator(), driverCount, 0, 0);
                } else if (driverCount != this.driverCount || memoryLimit != this.lastMemoryLimit) {
                    NativeGroups.renew(set.address, driverCount, 0);
                }
                NativeGroups.setExpectedRowsFiltered(set.address, rowHint, isFilteredHint);
                NativeGroups.setKeyCardinalityBound(set.address, keyCardinalityBound(i, input));
            }
            if (admissionLimit != null) {
                final long addr = sets.getQuick(0).address;
                NativeGroups.setAdmissionCap(addr, admissionCap);
                isAdmissionCapped = admissionCap > 0 && !NativeGroups.isAdmissionDecided(addr);
                if (isEmptyLimit) {
                    isComplete = true;
                }
            }
        }
        this.driverCount = driverCount;
        this.lastMemoryLimit = memoryLimit;
    }

    /**
     * Adds the keys of the numbered groups that the kernel wrote to {@code rows}, where {@code columns} begin at
     * {@code firstColumn}, by the {@link #addNumberedReaders readers} {@code handles} of the calling thread.
     */
    void readKeys(GroupColumns columns, LongList handles, long rows, int firstColumn) {
        for (int i = 0, n = handles.size(); i < n; i++) {
            if (handles.getQuick(i) != 0) {
                NativeJoins.readNumbered(handles.getQuick(i), builds.getQuick(i).getRows(), rows, firstColumn + columns.getNumberPlace(i));
            }
        }
    }

    /**
     * Drops the groups of the single driver, which finds others next.
     */
    void restart() {
        renew();
    }

    /**
     * Ends the execution, whose drivers and readers stopped.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        final SqlExecutionContext context = executionContext;
        executionContext = null;
        groupBypassObserver = null;
        circuitBreaker = null;
        nativeStepObserver = null;
        if (isComplete && partCount > 1) {
            try {
                if (getPartBytes() >= ParallelFree.MIN_BYTES) {
                    failure = ParallelFree.runBestEffort(context, partCount, this::freePart, failure);
                }
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        if (memory != null && isComplete && isSpecFixed && failure == null) {
            for (int i = readers.size() - 1; i >= 0; i--) {
                final HashGroupsReader reader = readers.getQuick(i);
                if (!reader.isKept()) {
                    reader.destroy();
                }
            }
        } else {
            if (!isComplete && countOpenDrivers() > 1) {
                failure = ParallelFree.runBestEffort(context, drivers.size(), i -> drivers.getQuick(i).destroy(), failure);
            }
            // the objects may have stopped half way
            destroy();
        }
        for (int i = 0, n = drivers.size(); i < n; i++) {
            failure = drivers.getQuick(i).rows.release(failure);
        }
        if (!isSpecFixed) {
            destroySpecs();
        }
        if (fusedConsumer != null) {
            failure = fusedConsumer.release(failure);
        }
        for (int i = 0, n = buildHolds.size(); i < n; i++) {
            failure = buildHolds.getQuick(i).detach(failure);
        }
        return failure;
    }

    /**
     * Checks cancellation or query timeout in a thread-safe way between bounded native steps.
     */
    void checkCancelled() {
        BatchDriver.throwIfCancelled(circuitBreaker);
        final Runnable observer = nativeStepObserver;
        if (observer != null) {
            observer.run();
        }
    }

    /**
     * Drops the groups. All that the kernel has is as new then.
     */
    @Override
    public void renew() {
        for (int i = 0, n = sets.size(); i < n; i++) {
            NativeGroups.renew(sets.getQuick(i).address, driverCount, excessBytes());
        }
        for (int i = drivers.size() - 1; i >= 0; i--) {
            drivers.getQuick(i).renew();
        }
        for (int i = readers.size() - 1; i >= 0; i--) {
            readers.getQuick(i).renew();
        }
        for (int i = drivers.size() - 1; i > 0 && excessBytes() > 0; i--) {
            drivers.getQuick(i).destroy();
        }
        hasPartitionedCombine = false;
        isAdmissionCapped = false;
        isComplete = false;
        isEmptyLimit = false;
        partCount = 0;
        groupCount = 0;
    }

    /**
     * The bytes that the objects of the kernel have to free, see {@link ExecutionMemory#getExcessBytes}.
     */
    long excessBytes() {
        return memory != null ? memory.getExcessBytes() : 0;
    }

    /**
     * Destroys all that the kernel has of the groups.
     */
    @Override
    public void destroy() {
        for (int i = 0, n = readers.size(); i < n; i++) {
            readers.getQuick(i).destroy();
        }
        for (int i = 0, n = drivers.size(); i < n; i++) {
            drivers.getQuick(i).destroy();
        }
        for (int i = 0, n = sets.size(); i < n; i++) {
            final KeyedGroups set = sets.getQuick(i);
            if (set.address != 0) {
                NativeGroups.destroy(set.address);
                set.address = 0;
            }
        }
        hasPartitionedCombine = false;
        isAdmissionCapped = false;
        isComplete = false;
        isEmptyLimit = false;
        lastMemoryLimit = 0;
        partCount = 0;
        groupCount = 0;
        if (isKept) {
            memory.remove(this);
            isKept = false;
        }
    }

    private long keyCardinalityBound(int set, @Nullable SymbolTableSource input) {
        if (input == null) {
            return 0;
        }
        final int col = spec.getSoleStaticSymbolKeyColumn(set);
        if (col < 0) {
            return 0;
        }
        final SymbolTable table = input.getSymbolTable(col);
        final StaticSymbolTable staticTable = table != null ? table.getStaticSymbolTable() : null;
        if (staticTable != null) {
            final int count = staticTable.getSymbolCount();
            if (count >= 0) {
                // +1 accounts for a possible NULL symbol key in addition to 0..count-1.
                return count + 1L;
            }
        }
        return 0;
    }

    private long allocator() {
        return ExecutionMemory.allocator(memory, getMemoryTag(), tracker);
    }

    private int countOpenDrivers() {
        int count = 0;
        for (int i = 0, n = drivers.size(); i < n; i++) {
            if (drivers.getQuick(i).hasHandles()) {
                count++;
            }
        }
        return count;
    }

    private void destroySpecs() {
        for (int i = 0, n = sets.size(); i < n; i++) {
            final KeyedGroups set = sets.getQuick(i);
            if (set.spec != 0) {
                NativeGroups.destroySpec(set.spec);
                set.spec = 0;
            }
        }
        for (int i = 0, n = calls.size(); i < n; i++) {
            calls.getQuick(i).release();
        }
        if (fusedConsumer != null) {
            fusedConsumer.destroySpecs();
        }
    }

    /**
     * The sets of the execution are those from {@link #getSetLo} on and before this one.
     */
    private int getSetHi() {
        return builds.size() == 0 ? sets.size() : getSetLo() + 1;
    }

    private int getSetLo() {
        return isNumbered ? GroupSpec.NUMBER_SET : 0;
    }

    /**
     * What one driver finds.
     */
    private final class Driver implements QuietCloseable {
        // by set, 0 for one that found nothing yet
        private final LongList handles = new LongList();
        private final GroupRows rows;
        private int morselCount;

        private Driver(@Nullable ExecutionMemory memory) {
            rows = new GroupRows(spec, memory);
            handles.setAll(sets.size(), 0);
        }

        @Override
        public void close() {
            Misc.free(rows);
        }

        private void beginMorsel(int ordinal) {
            if (ordinal != rows.getMorsel()) {
                rows.beginMorsel(ordinal);
                if (isMorselOrdered) {
                    // A plan with one group has one set. A single driver, which gets every morsel, counts those with
                    // rows, as it merges the states of a morsel once it knows that none can come before.
                    NativeGroups.begin(handles.getQuick(0), driverCount == 1 ? morselCount++ : ordinal);
                }
            }
        }

        private void destroy() {
            for (int i = 0, n = handles.size(); i < n; i++) {
                if (handles.getQuick(i) != 0) {
                    NativeGroups.destroyDriver(handles.getQuick(i));
                    handles.setQuick(i, 0);
                }
            }
            morselCount = 0;
        }

        private boolean hasHandles() {
            for (int i = 0, n = handles.size(); i < n; i++) {
                if (handles.getQuick(i) != 0) {
                    return true;
                }
            }
            return false;
        }

        /**
         * Gets ready for the first rows of an execution.
         */
        private void open() {
            if (!rows.isOpen()) {
                if (builds.size() > 0) {
                    // the first rows come once the builds are complete
                    isNumbered = builds.getQuick(0).hasRowNumbers();
                }
                // the drivers of the kernel, unless the last execution left them
                for (int i = getSetLo(), n = getSetHi(); i < n; i++) {
                    if (handles.getQuick(i) == 0) {
                        handles.setQuick(i, NativeGroups.createDriver(sets.getQuick(i).spec, allocator()));
                    }
                }
                rows.open(tracker, retainsPages);
            }
        }

        /**
         * Groups the rows described at {@code input}.
         */
        private void push(long input) {
            for (int i = getSetLo(), n = getSetHi(); i < n; i++) {
                final long setAddress = sets.getQuick(i).address;
                final long handle = handles.getQuick(i);
                int progress;
                while ((progress = NativeGroups.push(setAddress, handle, input)) == NativeRowBatch.PROGRESS_NOT_DONE) {
                    checkCancelled();
                }
                if (progress == NativeRowBatch.PROGRESS_FAILED) {
                    throw NativeExpressions.cellError(NativeGroups.failure(handle));
                }
            }
        }

        private void renew() {
            for (int i = 0, n = handles.size(); i < n; i++) {
                if (handles.getQuick(i) != 0) {
                    NativeGroups.renewDriver(handles.getQuick(i), sets.getQuick(i).address, excessBytes());
                }
            }
            morselCount = 0;
        }
    }

    /**
     * Immutable scan prefilter backed by the frozen key set of an admission-capped {@link Grouping}.
     */
    private static final class FrozenScanPrefilter implements ScanPrefilter {
        private final int column;
        private final long grouping;

        private FrozenScanPrefilter(long grouping, int column) {
            this.grouping = grouping;
            this.column = column;
        }

        @Override
        public int columnIndex() {
            return column;
        }

        @Override
        public int scan(long dataAddr, long dataSize, int columnType, int rows, boolean isAbsent, DirectIntList outRows) {
            final long outAddr = isAbsent || rows == 0 ? 0L : outRows.getAddress();
            final long outCap = isAbsent || rows == 0 ? 0L : outRows.getCapacity();
            final int n = NativeGroups.frozenPrefilterScan(
                    grouping,
                    dataAddr,
                    dataSize,
                    columnType,
                    rows,
                    isAbsent,
                    outAddr,
                    outCap
            );
            if (n >= 0) {
                outRows.setPos(n);
            }
            return n;
        }
    }

    /**
     * The groups by one set of keys, in the kernel.
     */
    private static final class KeyedGroups {
        private long address;
        private int firstPart;
        private long spec;
    }
}
