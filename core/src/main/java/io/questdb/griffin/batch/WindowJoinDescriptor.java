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

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.codegen.JoinFactoryGenerator;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdater;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdaterFactory;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a {@link BatchWindowJoin} step: its slave input, see {@link Slave}, and the expressions it
 * evaluates, and what the build of the plan's first execution found out as the plan was described: the step's output
 * metadata and the class of its aggregates' updater. Each execution builds the slave input, the windows, the filter and
 * the bounds of each driver's join. The windows run on kernels when every call can reduce its window,
 * see {@link BatchAggregateCompiler#isRouted}, and through legacy's functions otherwise.
 */
final class WindowJoinDescriptor extends OperatorDescriptor<BatchWindowJoin> {
    private final CairoConfiguration configuration;
    private final boolean isEmpty;
    private final @Nullable Functions functions;
    private final RecordMetadata joined;
    // the columns of the step's first SYMBOL equality, master and slave, which keyed windows read, or -1
    private final int keyMasterColumn;
    private final int keySlaveColumn;
    private final RecordMetadata master;
    private final IntList masterArgumentColumns = new IntList(0);
    private final WindowJoinPlan plan;
    private final Slave slave;
    private final RecordMetadata slaveMetadata;
    private final WindowJoinStep step;
    private final int stepIndex;
    private final boolean readsRowByRow;
    private GenericRecordMetadata metadata;

    /**
     * The join of rows of {@code master} to the windows of {@code slave}, rows of {@code slaveMetadata}, by step
     * {@code stepIndex} of {@code plan}, whose aggregates and filter read rows of {@code joined}. With {@code isEmpty},
     * the step NULL-extends every row and reads no window. {@code keyMasterColumn} and {@code keySlaveColumn}: the
     * columns of the SYMBOL equality that keys the windows, or -1. {@code waitsForWal}: an expression of the step can
     * wait for WAL progress, so each join memoizes the values computed before a wait. Takes {@code slave}.
     */
    WindowJoinDescriptor(CairoConfiguration configuration, WindowJoinPlan plan, int stepIndex, RecordMetadata master, RecordMetadata joined, Slave slave,
                         RecordMetadata slaveMetadata, boolean isEmpty, int keyMasterColumn, int keySlaveColumn, boolean waitsForWal) {
        super(BatchTraits.BLOCKING);
        this.configuration = configuration;
        this.plan = plan;
        this.stepIndex = stepIndex;
        this.step = plan.getSteps().getQuick(stepIndex);
        this.master = master;
        this.joined = joined;
        this.slave = slave;
        this.slaveMetadata = slaveMetadata;
        this.isEmpty = isEmpty;
        this.keyMasterColumn = keyMasterColumn;
        this.keySlaveColumn = keySlaveColumn;
        final boolean isRouted = BatchAggregateCompiler.isRouted(step.getAggregates());
        this.functions = isRouted ? null : new Functions();
        this.readsRowByRow = waitsForWal || isRouted && BatchAggregateCompiler.readsArgumentsByRow(step.getAggregates(), null, step.getSlave());
        if (isRouted && !readsRowByRow) {
            final ExpressionVisitor collectMasterColumns = expression -> {
                if (expression instanceof ColumnExpression column) {
                    final int index = step.getScope().getColumnIndexById(column.getColumnId());
                    if (index >= 0 && index < master.getColumnCount() && !masterArgumentColumns.contains(index)) {
                        masterArgumentColumns.add(index);
                    }
                }
                return TreeWalk.CONTINUE;
            };
            for (int i = 0, n = step.getAggregates().size(); i < n; i++) {
                step.getAggregates().getQuick(i).walk(collectMasterColumns);
            }
        }
    }

    @Override
    public void close() {
        Misc.free(slave);
    }

    RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * The joined column whose keys the SYMBOL result of {@code call} keeps: its argument's, or -1 for a computed one.
     */
    private static int symbolColumn(WindowJoinStep step, FunctionExpression call) {
        return call.getArgumentCount() > 0 && call.argumentAt(0) instanceof ColumnExpression column && !column.isCast()
                ? step.getScope().getColumnIndexById(column.getColumnId()) : -1;
    }

    /**
     * The build that describes the plan records the step's output metadata and, for legacy's functions, the class of
     * the updater of its aggregates, which the scope's assembler defines.
     */
    @Override
    BatchWindowJoin build(ExecutionScope scope, int driver) throws SqlException {
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        // Row updates and the filter and bounds share the values memoized before a wait.
        final ObjList<MemoizerFunction> saved = readsRowByRow ? new ObjList<>() : null;
        final BatchWindowInput input = slave.instantiate(scope, driver);
        BatchWindowJoin.Windows windows = null;
        Function filter = null;
        Function lo = null;
        Function hi = null;
        try {
            windows = functions == null ? newKernelWindows(scope, saved) : functions.build(scope, saved);
            if (!isEmpty && step.getFilter() != null) {
                filter = BatchExpression.recordFunction(step.getFilter(), step.getScope(), joined, instantiator, context, saved);
            }
            if (step.getLoExpression() != null) {
                lo = BatchExpression.recordFunction(step.getLoExpression(), step.getMasterScope(), master, instantiator, context, saved);
            }
            if (step.getHiExpression() != null) {
                hi = BatchExpression.recordFunction(step.getHiExpression(), step.getMasterScope(), master, instantiator, context, saved);
            }
            final boolean isKeyed = keyMasterColumn >= 0;
            return new BatchWindowJoin(configuration, master, input, slaveMetadata, windows, filter, step, lo, hi, isEmpty,
                    isKeyed && step.isIncludePrevailing() ? new WindowPrevailingRows(keyMasterColumn, keySlaveColumn) : null,
                    isKeyed ? new WindowKeyRows(keyMasterColumn, keySlaveColumn) : null);
        } catch (Throwable th) {
            Misc.free(windows, th);
            Misc.free(filter, th);
            Misc.free(lo, th);
            Misc.free(hi, th);
            Misc.free(input, th);
            throw th;
        }
    }

    /**
     * The first execution lays out the metadata. A SYMBOL result keeps the dictionary of the joined column or of
     * the scalar expression that produced its keys.
     */
    private BatchWindowJoin.Windows newKernelWindows(ExecutionScope scope, @Nullable ObjList<MemoizerFunction> saved) throws SqlException {
        final ObjList<FunctionExpression> calls = step.getAggregates();
        final IntList types = new IntList(calls.size());
        final IntList symbolColumns = new IntList(calls.size());
        for (int i = 0, n = calls.size(); i < n; i++) {
            final FunctionExpression call = calls.getQuick(i);
            types.add(call.getDataType());
            symbolColumns.add(ColumnType.isSymbol(call.getDataType()) ? symbolColumn(step, call) : -1);
        }
        final AggregateKernelSet kernels = new AggregateKernelSet(configuration, calls, step.getScope(), joined, scope.getFunctionInstantiator(),
                scope.getExecutionContext(), saved);
        try {
            if (!isDescribed()) {
                final GenericRecordMetadata laidOut = PhysicalProperties.windowJoinMasterMetadata(plan, stepIndex, master, joined);
                final IntList columnIds = step.getAggregateColumnIds();
                for (int i = 0, n = calls.size(); i < n; i++) {
                    final int type = types.getQuick(i);
                    final int symbolColumn = symbolColumns.getQuick(i);
                    final boolean staticSymbols = symbolColumn >= 0 ? joined.isSymbolTableStatic(symbolColumn)
                            : ColumnType.isSymbol(type) && ((SymbolFunction) kernels.getResultSymbols(i)).isSymbolTableStatic();
                    laidOut.add(new TableColumnMetadata(Chars.toString(plan.getOutput().getColumnName(plan.getOutput().getColumnIndexById(columnIds.getQuick(i)))),
                            type, IndexType.NONE, 0, staticSymbols, null));
                }
                metadata = laidOut;
            }
            return new BatchWindowJoin.KernelWindows(kernels, master.getColumnCount(), slaveMetadata.getColumnCount(),
                    masterArgumentColumns, types, symbolColumns);
        } catch (Throwable th) {
            Misc.free(kernels, th);
            throw th;
        }
    }

    /**
     * Builds the aggregate functions for each cursor. The generated updater class depends only on their count.
     */
    private final class Functions {
        private Class<? extends GroupByFunctionsUpdater> updaterClass;

        BatchWindowJoin.FunctionWindows build(ExecutionScope scope, @Nullable ObjList<MemoizerFunction> saved) throws SqlException {
            final ObjList<GroupByFunction> aggregates = new ObjList<>();
            try {
                final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
                AggregateDescriptor.observeLegacyCalls(scope, step.getAggregates().size());
                JoinFactoryGenerator.instantiateWindowJoinAggregates(step.getAggregates(), step.getScope(), joined, aggregates, valueTypes,
                        scope.getFunctionInstantiator(), scope.getExecutionContext(), saved);
                if (saved != null) {
                    AggregateFunctions.requireRestartable(step.getAggregates(), aggregates, false);
                }
                if (!isDescribed()) {
                    metadata = JoinFactoryGenerator.windowJoinInnerMetadata(plan, stepIndex, master, joined, aggregates);
                    updaterClass = GroupByFunctionsUpdaterFactory.getInstanceClass(scope.getAssembler(), aggregates.size());
                }
                final AggregateUpdate update = saved != null ? new AggregateUpdate(aggregates, saved) : null;
                final AggregateFunctions functions = new AggregateFunctions(configuration, updaterClass, aggregates);
                return new BatchWindowJoin.FunctionWindows(functions, valueTypes.getColumnCount(), update);
            } catch (Throwable th) {
                Misc.freeObjList(aggregates, th);
                throw th;
            }
        }
    }

    /**
     * The windows a window join step reads, of which each execution builds the input of each driver's join.
     */
    abstract static class Slave implements QuietCloseable {
        abstract BatchWindowInput instantiate(ExecutionScope scope, int driver) throws SqlException;
    }

    /**
     * The windows of a table's frames, which the join of each execution reads through a scan of its own.
     */
    static final class FrameSlave extends Slave {
        private final CairoConfiguration configuration;
        private final JoinScan scan;

        /**
         * Takes {@code scan}.
         */
        FrameSlave(CairoConfiguration configuration, JoinScan scan) {
            this.configuration = configuration;
            this.scan = scan;
        }

        @Override
        public void close() {
            Misc.free(scan);
        }

        @Override
        BatchWindowInput instantiate(ExecutionScope scope, int driver) throws SqlException {
            final TableScan table = scan.instantiate(scope);
            final ScanFrameRows frames;
            try {
                frames = new ScanFrameRows(configuration, table, null);
            } catch (Throwable th) {
                Misc.free(table, th);
                throw th;
            }
            return new BatchWindowInput(frames.access());
        }
    }

    /**
     * The windows of the rows of a pipeline, which the join of each execution copies.
     */
    static final class MaterializedSlave extends Slave {
        private final RecordMetadata metadata;
        private final PipelineDescriptor rows;

        /**
         * Takes {@code rows}.
         */
        MaterializedSlave(PipelineDescriptor rows, RecordMetadata metadata) {
            this.rows = rows;
            this.metadata = metadata;
        }

        @Override
        public void close() {
            Misc.free(rows);
        }

        @Override
        BatchWindowInput instantiate(ExecutionScope scope, int driver) throws SqlException {
            final BatchPipeline input = rows.instantiate(scope);
            final CopiedRows copy;
            try {
                copy = new CopiedRows(input, metadata);
            } catch (Throwable th) {
                Misc.free(input, th);
                throw th;
            }
            return new BatchWindowInput(copy.access());
        }
    }

    /**
     * The windows of a table's time frames, which the joins of the drivers of an execution share, by handle: the first
     * join the execution builds builds the scan and the frames, see {@link ExecutionScope#shared}; the inputs hold the
     * frames, and the last to close frees them.
     */
    static final class SharedFrameSlave extends Slave {
        private final CairoConfiguration configuration;
        private final Handle<SharedFrameRows> frames = new Handle<>("time frames of a window join slave table");
        private final JoinScan scan;

        /**
         * Takes {@code scan}.
         */
        SharedFrameSlave(CairoConfiguration configuration, JoinScan scan) {
            this.configuration = configuration;
            this.scan = scan;
        }

        @Override
        public void close() {
            Misc.free(scan);
        }

        @Override
        BatchWindowInput instantiate(ExecutionScope scope, int driver) throws SqlException {
            return new BatchWindowInput(scope.shared(frames, () -> new SharedFrameRows(configuration, scan.instantiate(scope))).access());
        }
    }
}
