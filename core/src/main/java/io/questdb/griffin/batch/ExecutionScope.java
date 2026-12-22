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
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.BytecodeAssembler;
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
 * lives for one instantiation; the execution keeps nothing of it. A planner describes the plan in the scope of the
 * plan's first execution, through which it compiles the plan's code and lowers the expressions of the nodes it
 * constructs, see {@link #planColumn}, and builds no object of the execution, see physical-plan.md.
 * <p>
 * The objects that several descriptors share are found by handle: one that a descriptor builds before those that read
 * it, such as the builds and copies a join's segment builds before the stages of its drivers, see {@link #put} and
 * {@link #get}, and one that whichever of its peers the execution instantiates first builds, see {@link #shared}. No
 * object depends on the order in which an execution instantiates the stages of a segment's drivers.
 */
public final class ExecutionScope {
    private final @Nullable BatchArtifactCache artifacts;
    private final @Nullable BytecodeAssembler assembler;
    private final int driverCount;
    private final SqlExecutionContext executionContext;
    private final FunctionInstantiator functionInstantiator;
    private final IntervalSource intervalSource;
    private final @Nullable FilterDescriptor.JitSource jitSource;
    private final ObjObjHashMap<Handle<?>, Object> objects = new ObjObjHashMap<>();
    // the reads of tables the builds add
    private final ObjList<PartitionFrameCursorFactory> emptyReads;
    private final ObjList<AbstractPartitionFrameCursorFactory> tableScans;

    /**
     * {@code artifacts}: the code of the plan, null for the stages of a live view, which belong to no plan.
     * {@code assembler}: the assembler of the compiler the instantiation runs in, which defines the classes of the
     * plan's bytecode through {@code artifacts}, or null for a scope whose descriptors define none. {@code jitSource}:
     * compiles the predicates of the plan's filters, or null for a scope whose filters run no compiled filter, see
     * {@link #compileFilter}. {@code tableScans} and {@code emptyReads}: the lists the frames of the execution's table
     * scans and of its reads of tables the plan proves empty join, see {@link #addTableScan} and {@link #addEmptyRead}.
     * {@code intervalSource}: extracts the runtime intervals of a scan whose bounds keep no template, see
     * {@link #extractIntervals}.
     */
    public ExecutionScope(int driverCount, @Nullable BatchArtifactCache artifacts, @Nullable BytecodeAssembler assembler,
                          @Nullable FilterDescriptor.JitSource jitSource, FunctionInstantiator functionInstantiator,
                          IntervalSource intervalSource, SqlExecutionContext executionContext,
                          ObjList<AbstractPartitionFrameCursorFactory> tableScans, ObjList<PartitionFrameCursorFactory> emptyReads) {
        this.driverCount = driverCount;
        this.artifacts = artifacts;
        this.assembler = assembler;
        this.jitSource = jitSource;
        this.functionInstantiator = functionInstantiator;
        this.intervalSource = intervalSource;
        this.executionContext = executionContext;
        this.tableScans = tableScans;
        this.emptyReads = emptyReads;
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
     * The compiled filter of {@code predicate} over rows of {@code metadata}, whose leading columns {@code input}
     * describes, which the caller owns, or null when the predicate does not compile or the scope compiles no filter: a
     * filter's descriptor asks once, and every build of the filter shares the result, see {@link FilterDescriptor}.
     */
    @Nullable BatchCompiledFilter.Template compileFilter(BoundExpression predicate, OutputSchema input, RecordMetadata metadata) throws SqlException {
        return jitSource != null ? jitSource.compile(predicate, input, metadata) : null;
    }

    /**
     * The runtime intervals of {@code scan}, over partitions of {@code partitionBy}, for the execution of the scope,
     * which the caller owns: the extraction of the plan's planning runs again, with the functions and the values of
     * this execution. A scan builds its intervals so only when the extraction that planned it could not record a
     * template of its bounds, see {@link io.questdb.griffin.InstantiatedIntervalBounds#takeTemplate}.
     */
    RuntimeIntrinsicIntervalModel extractIntervals(ScanPlan scan, int partitionBy) throws SqlException {
        return intervalSource.extract(scan, partitionBy, executionContext);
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
        return emptyReads.getQuick(index);
    }

    /**
     * The reads of tables the plan proves empty that the execution built so far, see {@link #getEmptyRead}.
     */
    int getEmptyReadCount() {
        return emptyReads.size();
    }

    /**
     * The frames of the execution's table scan at {@code index}, in the order the execution built them.
     */
    AbstractPartitionFrameCursorFactory getTableScan(int index) {
        return tableScans.getQuick(index);
    }

    /**
     * The table scans the execution built so far, see {@link #getTableScan}: the scans of an input are those it adds
     * while it instantiates.
     */
    int getTableScanCount() {
        return tableScans.size();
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
        tableScans.add(frames);
    }

    /**
     * Adds the frames of a read of a table that the plan proves empty, which checks that the context may read what it
     * references at each opening, and so does an empty input that replaces an input holding it, see
     * {@link EmptiedDescriptor}. The execution neither checks the read's table version nor reads it under a snapshot.
     */
    void addEmptyRead(PartitionFrameCursorFactory frames) {
        emptyReads.add(frames);
    }

    /**
     * The lists the reads of tables of the builds of the scope join, which a sub-query the build generates or
     * instantiates shares, see {@link #addTableScan} and {@link #addEmptyRead}.
     */
    ObjList<PartitionFrameCursorFactory> getEmptyReads() {
        return emptyReads;
    }

    ObjList<AbstractPartitionFrameCursorFactory> getTableScans() {
        return tableScans;
    }

    /**
     * Enters {@code planData}, the plan data of a node's expressions, and {@code copies}, the scalar copies of the build,
     * for the expressions a build lowers until the returned scope closes, see
     * {@link FunctionInstantiator#enterBatchPlanData}.
     */
    QuietCloseable enter(ExpressionPlanData planData, ExpressionPlanData.@Nullable ScalarCopies copies) {
        return functionInstantiator.enterBatchPlanData(planData, copies);
    }

    /**
     * What lowering {@code expression}, a column a node computes over rows of {@code metadata}, whose leading columns
     * {@code input} describes, decides for the plan, see {@link BatchExpression.Facts}: a planner lowers it under
     * {@code planData}, the plan data of the node it constructs, which records the facts for the builds of the node.
     */
    BatchExpression.Facts planColumn(ExpressionPlanData planData, BoundExpression expression, OutputSchema input, RecordMetadata metadata)
            throws SqlException {
        try (QuietCloseable ignored = enter(planData, null)) {
            final BatchExpression.Facts facts = BatchExpression.planColumn(expression, input, metadata, functionInstantiator, executionContext);
            planData.decide(expression, facts);
            return facts;
        }
    }

    /**
     * As {@link #planColumn}, for a predicate a filter selects rows by.
     */
    BatchExpression.Facts planPredicate(ExpressionPlanData planData, BoundExpression predicate, OutputSchema input, RecordMetadata metadata)
            throws SqlException {
        try (QuietCloseable ignored = enter(planData, null)) {
            final BatchExpression.Facts facts = BatchExpression.planPredicate(predicate, input, metadata, functionInstantiator, executionContext);
            planData.decide(predicate, facts);
            return facts;
        }
    }

    /**
     * Counts an instantiation of a descriptor for the compile observer of the tests, see
     * {@link BatchTestHooks#getCompileObserver}.
     */
    void onInstantiate() {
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
     * Extracts the runtime intervals of a scan, see {@link #extractIntervals}.
     */
    @FunctionalInterface
    public interface IntervalSource {
        RuntimeIntrinsicIntervalModel extract(ScanPlan scan, int partitionBy, SqlExecutionContext context) throws SqlException;
    }
}
