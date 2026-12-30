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

import io.questdb.griffin.batch.expr.ExpressionPlanData;
import io.questdb.griffin.batch.expr.ExpressionShares;
import io.questdb.griffin.batch.expr.NativeExpression;
import io.questdb.griffin.batch.join.FrameTable;
import io.questdb.griffin.batch.plan.PhysicalNode;
import io.questdb.griffin.batch.scan.PhysicalEmptied;
import io.questdb.cairo.AbstractPartitionFrameCursorFactory;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.model.RuntimeIntrinsicIntervalModel;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.std.BitSet;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

import java.util.Objects;

/**
 * What one instantiation of a plan builds an execution with: the drivers of its parallel segments, the objects of the
 * execution that several physical nodes share, by {@link Handle}, the code the plan compiled, and the function
 * construction of the compiler the instantiation runs in. The first instantiation of a plan runs in the session that
 * compiles it, so the functions it builds adopt the roots the binder prepared; a later one builds them again. A scope
 * lives for one instantiation; the execution keeps nothing of it. A planner builds the physical plan in the scope of
 * the plan's first execution, through which it compiles the plan's code and lowers the expressions of the nodes it
 * constructs, see {@link #planProgram}, and builds no object of the execution, see physical-plan.md.
 * <p>
 * The objects that several physical nodes share are found by handle: one that a node builds before those that read
 * it, such as the builds and copies a join's segment builds before the stages of its drivers, see {@link #put} and
 * {@link #get}, and one that whichever of its peers the execution instantiates first builds, see {@link #shared}. No
 * object depends on the order in which an execution instantiates the stages of a segment's drivers.
 */
public final class ExecutionScope {
    private final @Nullable PlanAnalysis analysis;
    private final @Nullable BytecodeAssembler assembler;
    private final int driverCount;
    private final SqlExecutionContext executionContext;
    private final FunctionInstantiator functionInstantiator;
    private final IntervalSource intervalSource;
    // that of the execution, or null for the stages of a live view
    private final @Nullable ExecutionMemory memory;
    private final ObjObjHashMap<Handle<?>, Object> objects = new ObjObjHashMap<>();
    private final ExpressionShares shares;
    // the reads of tables the builds add
    private final ObjList<PartitionFrameCursorFactory> emptyReads;
    private final ObjList<AbstractPartitionFrameCursorFactory> tableScans;
    // whose object the scope builds, see enterDriver()
    private int driver;

    /**
     * The scope of the stages of a live view, which are no execution of a plan, see
     * {@link ExpressionShares#ExpressionShares}.
     */
    public ExecutionScope(int driverCount, @Nullable BytecodeAssembler assembler, FunctionInstantiator functionInstantiator,
                          IntervalSource intervalSource, SqlExecutionContext executionContext,
                          ObjList<AbstractPartitionFrameCursorFactory> tableScans, ObjList<PartitionFrameCursorFactory> emptyReads) {
        this(driverCount, assembler, functionInstantiator, intervalSource, executionContext, tableScans, emptyReads, null, new ExpressionShares(false), null);
    }

    /**
     * {@code assembler}: the assembler of the compiler the instantiation runs in, or null for a scope whose physical
     * nodes define no class. {@code tableScans} and {@code emptyReads}: the lists the frames of the execution's table scans and of
     * its reads of tables the plan proves empty join, see {@link #addTableScan} and {@link #addEmptyRead}.
     * {@code intervalSource}: extracts the runtime intervals of a scan whose bounds keep no template, see
     * {@link #extractIntervals}. {@code analysis}: what the execution measures, or null. {@code shares}: what the programs
     * of the execution share, which ends with it. {@code memory}: what the execution leaves to the next one, or null.
     */
    public ExecutionScope(int driverCount, @Nullable BytecodeAssembler assembler, FunctionInstantiator functionInstantiator,
                          IntervalSource intervalSource, SqlExecutionContext executionContext,
                          ObjList<AbstractPartitionFrameCursorFactory> tableScans, ObjList<PartitionFrameCursorFactory> emptyReads,
                          @Nullable PlanAnalysis analysis, ExpressionShares shares, @Nullable ExecutionMemory memory) {
        this.analysis = analysis;
        this.shares = shares;
        this.driverCount = driverCount;
        this.assembler = assembler;
        this.functionInstantiator = functionInstantiator;
        this.intervalSource = intervalSource;
        this.executionContext = executionContext;
        this.tableScans = tableScans;
        this.emptyReads = emptyReads;
        this.memory = memory;
    }

    /**
     * The object of the execution that {@code handle} names, which a physical node instantiated before.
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
     * The runtime intervals of {@code scan}, over partitions of {@code partitionBy}, for the execution of the scope,
     * which the caller owns: the extraction of the plan's planning runs again, with the functions and the values of
     * this execution. A scan builds its intervals so only when the extraction that planned it could not record a
     * template of its bounds, see {@link io.questdb.griffin.InstantiatedIntervalBounds#takeTemplate}.
     */
    public RuntimeIntrinsicIntervalModel extractIntervals(ScanPlan scan, int partitionBy) throws SqlException {
        return intervalSource.extract(scan, partitionBy, executionContext);
    }

    /**
     * The object of the execution that {@code handle} names, or null before a physical node instantiated it.
     */
    @SuppressWarnings("unchecked")
    public <T> @Nullable T find(Handle<T> handle) {
        return (T) objects.get(handle);
    }

    /**
     * What the execution measures as EXPLAIN ANALYZE runs it, or null for any other execution.
     */
    public @Nullable PlanAnalysis getAnalysis() {
        return analysis;
    }

    /**
     * The assembler through which an instantiation builds the bytecode of the plan, whose classes the first
     * instantiation defined, see {@link BytecodeAssembler.DefinedClasses}.
     */
    public BytecodeAssembler getAssembler() {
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

    /**
     * The {@link #getMemory memory} of the execution for an object of the consumer or of the first driver of a segment, and
     * null for one of another driver, which leaves nothing to the next execution.
     */
    public @Nullable ExecutionMemory getDriverMemory() {
        return driver == 0 ? memory : null;
    }

    public SqlExecutionContext getExecutionContext() {
        return executionContext;
    }

    /**
     * The frames of the execution's read of a table the plan proves empty at {@code index}, in the order the execution
     * built them.
     */
    public PartitionFrameCursorFactory getEmptyRead(int index) {
        return emptyReads.getQuick(index);
    }

    /**
     * The reads of tables the plan proves empty that the execution built so far, see {@link #getEmptyRead}.
     */
    public int getEmptyReadCount() {
        return emptyReads.size();
    }

    /**
     * What the execution leaves to the next one, for an object that all its drivers share, or null for the stages of a live
     * view.
     */
    public @Nullable ExecutionMemory getMemory() {
        return memory;
    }

    /**
     * The frames of the execution's table scan at {@code index}, in the order the execution built them.
     */
    public AbstractPartitionFrameCursorFactory getTableScan(int index) {
        return tableScans.getQuick(index);
    }

    /**
     * The table scans the execution built so far, see {@link #getTableScan}: the scans of an input are those it adds
     * while it instantiates.
     */
    public int getTableScanCount() {
        return tableScans.size();
    }

    public FunctionInstantiator getFunctionInstantiator() {
        return functionInstantiator;
    }

    /**
     * Records {@code object} as the object of the execution that {@code handle} names: one physical node builds it, once.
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
     * holds resources its readers own together, see {@link SharedRows} and {@link FrameTable}.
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
     * Adds the frames of a table scan of the execution, which the execution checks and reads under one snapshot per
     * table, see {@link BatchExecution#shareTableSnapshots}.
     */
    public void addTableScan(AbstractPartitionFrameCursorFactory frames) {
        tableScans.add(frames);
    }

    /**
     * Adds the frames of a read of a table that the plan proves empty, which checks that the context may read what it
     * references at each opening, and so does an empty input that replaces an input holding it, see
     * {@link PhysicalEmptied}. The execution neither checks the read's table version nor reads it under a snapshot.
     */
    public void addEmptyRead(PartitionFrameCursorFactory frames) {
        emptyReads.add(frames);
    }

    /**
     * The lists the reads of tables of the builds of the scope join, which a sub-query the build generates or
     * instantiates shares, see {@link #addTableScan} and {@link #addEmptyRead}.
     */
    public ObjList<PartitionFrameCursorFactory> getEmptyReads() {
        return emptyReads;
    }

    /**
     * What the programs of the execution share, see {@link #enter}.
     */
    public ExpressionShares getShares() {
        return shares;
    }

    public ObjList<AbstractPartitionFrameCursorFactory> getTableScans() {
        return tableScans;
    }

    /**
     * Enters {@code planData}, the plan data of a node's expressions, for the expressions the build of an object of the
     * node lowers until the returned scope closes. Their programs share the dictionaries and the values that no row changes
     * with all programs of the execution, see {@link ExpressionShares}, and the functions of several drivers share what the
     * first of them reads of sub-queries, see {@link FunctionInstantiator#enterBatchPlanData}.
     */
    public QuietCloseable enter(ExpressionPlanData planData) {
        return functionInstantiator.enterBatchPlanData(planData, driverCount > 1 ? this : null, shares);
    }

    /**
     * What the drivers of the stage of {@code planData} share of the sub-queries that they read. The first function that
     * reads one makes it, as most nodes read none.
     */
    public ExpressionPlanData.ScalarResults shareScalarResults(ExpressionPlanData planData) {
        final Handle<ExpressionPlanData.ScalarResults> handle = planData.getScalarResults();
        ExpressionPlanData.ScalarResults results = find(handle);
        if (results == null) {
            results = new ExpressionPlanData.ScalarResults();
            put(handle, results);
        }
        return results;
    }

    /**
     * The program of {@code expressions}, the values a node computes over rows of {@code input} as values of
     * {@code types}, see {@link NativeExpression#of}: a planner creates it under {@code planData}, the plan data of the
     * node it constructs, for what the program decides for the plan, and each build of the node evaluates it.
     */
    public NativeExpression planProgram(ExpressionPlanData planData, ObjList<BoundExpression> expressions, @Nullable IntList types, OutputSchema input)
            throws SqlException {
        return planProgram(planData, expressions, types, null, input);
    }

    public NativeExpression planProgram(ExpressionPlanData planData, ObjList<BoundExpression> expressions, @Nullable IntList types, @Nullable BitSet compactRoots,
                                        OutputSchema input) throws SqlException {
        try (QuietCloseable ignored = functionInstantiator.enterBatchPlanData(planData, null, shares)) {
            return planData.program(expressions, types, compactRoots, input, functionInstantiator, executionContext);
        }
    }

    /**
     * Tells the scope that it builds an object of driver {@code driver}, and returns the driver it built for before, which
     * the caller enters again.
     */
    public int enterDriver(int driver) {
        final int outer = this.driver;
        this.driver = driver;
        return outer;
    }

    /**
     * Tells the analysis of the execution, if any, which operation of the plan {@code object} does the work of, which
     * {@code node} built.
     */
    public void onBuild(PhysicalNode<?> node, Object object) {
        if (analysis != null) {
            analysis.add(object, node);
        }
    }

    /**
     * Counts an instantiation of a physical node for the compile observer of the tests, see
     * {@link BatchTestHooks#getCompileObserver}.
     */
    public void onInstantiate() {
        final BatchTestHooks.CompileObserver observer = executionContext.getCairoEngine().getBatchTestHooks().getCompileObserver();
        if (observer != null) {
            observer.onInstantiate();
        }
    }

    /**
     * Builds an object of the execution that several physical nodes share, see {@link #shared}.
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
