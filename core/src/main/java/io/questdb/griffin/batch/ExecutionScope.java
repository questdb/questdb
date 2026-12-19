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

import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

import java.util.Objects;

/**
 * What one instantiation of a plan builds an execution with: the drivers of its parallel segments, the objects of the
 * execution that several descriptors share, by {@link Handle}, the code the plan compiled, and the function
 * construction of the compiler the instantiation runs in. The first instantiation of a plan runs in the session that
 * compiles it, so the functions it builds adopt the roots the binder prepared; a later one builds them again. A scope
 * lives for one instantiation; the execution keeps nothing of it.
 * <p>
 * The planners build objects of the first execution while they describe the plan, see {@link Described#describe}: the
 * scope keeps each object, see {@link #keep}, with the reads of tables its build added, until the instantiation of its
 * descriptor for the same driver takes it, see {@link #take}, which adds the reads to the execution's then, as a later
 * execution's build of the object adds them; the scope frees a kept object on close otherwise. The builds of the first
 * execution record the overloads their expressions select, see {@link #enter}, which the plan freezes once that
 * execution is built, see {@link #publish}.
 * <p>
 * The objects that several descriptors share are found by handle: one that a descriptor builds before those that read
 * it, such as the builds and copies a join's segment builds before the stages of its drivers, see {@link #put} and
 * {@link #get}, and one that whichever of its peers the execution instantiates first builds, see {@link #shared}. No
 * object depends on the order in which an execution instantiates the stages of a segment's drivers.
 */
public final class ExecutionScope implements QuietCloseable {
    private final @Nullable BatchArtifactCache artifacts;
    private final @Nullable BytecodeAssembler assembler;
    private final int driverCount;
    private final SqlExecutionContext executionContext;
    private final FunctionInstantiator functionInstantiator;
    // the objects of the execution that the planners built as they described the plan, by the descriptor of each, with
    // the reads of tables each build added
    private final ObjList<Described<?>> keptDescriptors = new ObjList<>();
    // the driver each kept object was built for
    private final IntList keptDrivers = new IntList();
    private final ObjList<QuietCloseable> keptObjects = new ObjList<>();
    private final ObjList<Reads> keptReads = new ObjList<>();
    private final ObjObjHashMap<Handle<?>, Object> objects = new ObjObjHashMap<>();
    // the reads the builds add: the execution's, or those of the object a planner builds as it describes the plan
    private Reads reads;
    // the plan data the builds of the scope entered that no published plan holds yet, or null for none
    private @Nullable ObjList<ExpressionPlanData> recordedPlanData;

    /**
     * {@code artifacts}: the code of the plan, null for the stages of a live view, which belong to no plan.
     * {@code assembler}: the assembler of the compiler the instantiation runs in, which defines the classes of the
     * plan's bytecode through {@code artifacts}, or null for a scope whose descriptors define none. {@code tableScans}
     * and {@code emptyReads}: the lists the frames of the execution's table scans and of its reads of tables the plan
     * proves empty join, see {@link #addTableScan} and {@link #addEmptyRead}.
     */
    public ExecutionScope(int driverCount, @Nullable BatchArtifactCache artifacts, @Nullable BytecodeAssembler assembler, FunctionInstantiator functionInstantiator,
                          SqlExecutionContext executionContext, ObjList<AbstractPartitionFrameCursorFactory> tableScans,
                          ObjList<PartitionFrameCursorFactory> emptyReads) {
        this.driverCount = driverCount;
        this.artifacts = artifacts;
        this.assembler = assembler;
        this.functionInstantiator = functionInstantiator;
        this.executionContext = executionContext;
        this.reads = new Reads(tableScans, emptyReads, null);
    }

    /**
     * Frees the objects the planners kept for an instantiation that did not take them: the plan's description failed.
     */
    @Override
    public void close() {
        final Throwable failure = Misc.freeObjListBestEffort(null, keptObjects);
        keptObjects.clear();
        keptDescriptors.clear();
        keptDrivers.clear();
        keptReads.clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * The object of the execution that {@code handle} names, which a descriptor instantiated before.
     */
    @SuppressWarnings("unchecked")
    public <T> T get(Handle<T> handle) {
        final Object object = objects.get(handle);
        if (object == null) {
            throw new IllegalStateException("execution has no " + handle + " yet");
        }
        return (T) object;
    }

    /**
     * The object of the execution that {@code handle} names, or null before a descriptor instantiated it.
     */
    @SuppressWarnings("unchecked")
    <T> @Nullable T find(Handle<T> handle) {
        return (T) objects.get(handle);
    }

    /**
     * The code the plan compiled, through which an instantiation finds the JIT filters and the classes of earlier ones.
     */
    public @Nullable BatchArtifactCache getArtifacts() {
        return artifacts;
    }

    /**
     * The assembler through which an instantiation builds the bytecode of the plan, whose classes the first
     * instantiation defined, see {@link BatchArtifactCache}.
     */
    BytecodeAssembler getAssembler() {
        assert assembler != null : "scope defines no class";
        return assembler;
    }

    /**
     * The drivers that each parallel segment of the execution runs, see {@link BatchRuntime#executionDriverCount}: one
     * under WAL application, so the partitions and tasks that follow them are one too.
     */
    public int getDriverCount() {
        return driverCount;
    }

    public SqlExecutionContext getExecutionContext() {
        return executionContext;
    }

    /**
     * The frames of the execution's read of a table the plan proves empty at {@code index}, in the order the execution
     * built them.
     */
    PartitionFrameCursorFactory getEmptyRead(int index) {
        return reads.emptyReads.getQuick(index);
    }

    /**
     * The reads of tables the plan proves empty that the execution built so far, see {@link #getEmptyRead}.
     */
    int getEmptyReadCount() {
        return reads.emptyReads.size();
    }

    /**
     * The frames of the execution's table scan at {@code index}, in the order the execution built them.
     */
    AbstractPartitionFrameCursorFactory getTableScan(int index) {
        return reads.tableScans.getQuick(index);
    }

    /**
     * The table scans the execution built so far, see {@link #getTableScan}: the scans of an input are those it adds
     * while it instantiates.
     */
    int getTableScanCount() {
        return reads.tableScans.size();
    }

    public FunctionInstantiator getFunctionInstantiator() {
        return functionInstantiator;
    }

    /**
     * Records {@code object} as the object of the execution that {@code handle} names: one descriptor builds it, once.
     */
    public <T> void put(Handle<T> handle, T object) {
        if (!objects.putIfAbsent(handle, Objects.requireNonNull(object))) {
            throw new IllegalStateException("execution already has its " + handle);
        }
    }

    /**
     * The object of the execution that {@code handle} names, which {@code factory} builds for the first of its peers the
     * execution instantiates, such as the copies of one stage in the drivers of a segment or the readers of a shared
     * result: the scope records it, and the peers instantiated after find it. No peer owns the object alone: one that
     * holds resources its readers own together, see {@link BatchMaterialize} and {@link FrameTable}.
     */
    @SuppressWarnings("unchecked")
    public <T> T shared(Handle<T> handle, Factory<T> factory) throws SqlException {
        final T found = (T) objects.get(handle);
        if (found != null) {
            return found;
        }
        // the factory may record objects of its own, such as the segments of a shared result's producer
        final T object = factory.newInstance();
        put(handle, object);
        return object;
    }

    /**
     * Lists {@code object} as the object of driver {@code driver} in the list of the execution that {@code handle}
     * names, by driver, whichever driver the execution instantiates first, see {@link #shared}.
     */
    <T> void shareByDriver(Handle<ObjList<T>> handle, int driver, T object) throws SqlException {
        shared(handle, ObjList::new).extendAndSet(driver, object);
    }

    /**
     * Adds the frames of a table scan of the execution, which the execution checks and reads under one snapshot per
     * table, see {@link BatchExecution#shareTableSnapshots}.
     */
    void addTableScan(AbstractPartitionFrameCursorFactory frames) {
        reads.tableScans.add(frames);
    }

    /**
     * Adds the frames of a read of a table that the plan proves empty, which checks that the context may read what it
     * references at each opening, and so does an empty input that replaces an input holding it, see
     * {@link EmptiedDescriptor}. The execution neither checks the read's table version nor reads it under a snapshot.
     */
    void addEmptyRead(PartitionFrameCursorFactory frames) {
        reads.emptyReads.add(frames);
    }

    /**
     * Starts the description of an object a planner builds for the first execution as it describes the plan: the reads
     * of tables the build adds are the object's, see {@link #keep}, until {@link #keep} or {@link #endDescription}.
     */
    void beginDescription() {
        reads = new Reads(new ObjList<>(), new ObjList<>(), reads);
    }

    /**
     * The lists the reads of tables of the builds of the scope join now, which a sub-query the build generates or
     * instantiates shares, see {@link #addTableScan} and {@link #addEmptyRead}.
     */
    ObjList<PartitionFrameCursorFactory> getEmptyReads() {
        return reads.emptyReads;
    }

    ObjList<AbstractPartitionFrameCursorFactory> getTableScans() {
        return reads.tableScans;
    }

    /**
     * Detaches the table reads of a described object and restores the enclosing description.
     */
    Reads endDescription() {
        final Reads described = reads;
        assert described.outer != null : "the scope describes no object";
        reads = described.outer;
        return described;
    }

    void adoptReads(Reads described) {
        reads.tableScans.addAll(described.tableScans);
        reads.emptyReads.addAll(described.emptyReads);
    }

    /**
     * Enters {@code planData}, the plan data of a described expression, and {@code copies}, the scalar copies of the
     * build, for the expressions a build compiles until the returned scope closes, see
     * {@link FunctionInstantiator#enterBatchPlanData}. The scope records the plan data no published plan holds yet,
     * which its plan freezes as it publishes, see {@link #publish}.
     */
    QuietCloseable enter(ExpressionPlanData planData, ExpressionPlanData.@Nullable ScalarCopies copies) {
        if (!planData.isFrozen()) {
            if (recordedPlanData == null) {
                recordedPlanData = new ObjList<>();
            }
            if (recordedPlanData.indexOf(planData) < 0) {
                recordedPlanData.add(planData);
            }
        }
        return functionInstantiator.enterBatchPlanData(planData, copies);
    }

    /**
     * Whether every build of the scope compiled under plan data that a published plan holds: an execution of a published
     * plan builds only descriptors that its generation built.
     */
    boolean hasPublishedPlanData() {
        return recordedPlanData == null || recordedPlanData.size() == 0;
    }

    /**
     * Whether the scope keeps an object that {@code descriptor} built as the plan was described, which the execution's
     * instantiation of it takes.
     */
    boolean isKept(Described<?> descriptor) {
        return keptDescriptors.indexOf(descriptor) > -1;
    }

    /**
     * Ends the description of {@code object}, the object that {@code descriptor} built for driver {@code driver} of the
     * execution as a planner described the plan, and keeps it, with the reads of tables its build added, for the
     * instantiation of the descriptor for that driver in this scope, see {@link Described#describe}; the scope owns it
     * until then.
     */
    void keep(Described<?> descriptor, int driver, QuietCloseable object) {
        final Reads described = reads;
        endDescription();
        keptDescriptors.add(descriptor);
        keptDrivers.add(driver);
        keptObjects.add(object);
        keptReads.add(described);
    }

    /**
     * Freezes the plan data the builds of the scope recorded, those of the first execution of the plan the scope's
     * generation described, which the plan's executions read concurrently once it is published; returns whether the
     * instantiation took every object the description kept.
     */
    boolean publish() {
        if (recordedPlanData != null) {
            for (int i = 0, n = recordedPlanData.size(); i < n; i++) {
                recordedPlanData.getQuick(i).freeze();
            }
            recordedPlanData.clear();
        }
        return keptObjects.size() == 0;
    }

    /**
     * The object the scope keeps for driver {@code driver} of {@code descriptor}, which the caller then owns, or null:
     * the instantiation of the descriptor for that driver takes it, and the reads of tables its build added join those
     * of the builds now.
     */
    @SuppressWarnings("unchecked")
    <T extends QuietCloseable> @Nullable T take(Described<T> descriptor, int driver) {
        onInstantiate();
        final int index = keptIndex(descriptor, driver);
        if (index < 0) {
            return null;
        }
        final T object = (T) keptObjects.getQuick(index);
        final Reads described = keptReads.getQuick(index);
        keptDescriptors.remove(index);
        keptDrivers.removeIndex(index);
        keptObjects.remove(index);
        keptReads.remove(index);
        try {
            adoptReads(described);
        } catch (Throwable th) {
            Misc.free(object, th);
            throw th;
        }
        return object;
    }

    private int keptIndex(Described<?> descriptor, int driver) {
        for (int i = 0, n = keptDescriptors.size(); i < n; i++) {
            if (keptDescriptors.getQuick(i) == descriptor && keptDrivers.getQuick(i) == driver) {
                return i;
            }
        }
        return -1;
    }

    private void onInstantiate() {
        final BatchTestHooks.CompileObserver observer = executionContext.getCairoEngine().getBatchTestHooks().getCompileObserver();
        if (observer != null) {
            observer.onInstantiate();
        }
    }

    /**
     * Builds an object of the execution that several descriptors share, see {@link #shared}.
     */
    @FunctionalInterface
    public interface Factory<T> {
        T newInstance() throws SqlException;
    }

    /**
     * The frames of the table scans of the builds of a scope, which share one snapshot per table, see
     * {@link BatchExecution#shareTableSnapshots}, and of their reads of tables the plan proves empty, which an empty
     * input that replaces them checks; {@code outer}: the reads of the builds around the object a planner describes, or
     * null for the execution's.
     */
    record Reads(ObjList<AbstractPartitionFrameCursorFactory> tableScans, ObjList<PartitionFrameCursorFactory> emptyReads,
                         @Nullable Reads outer) {
    }
}
