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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.memoization.MemoizerFunction;
import io.questdb.griffin.engine.orderby.RecordComparatorCompiler;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;


/**
 * The description of a window over rows of {@code base}: the window plan, the stage that pre-evaluates its waiting
 * values, the columns its retained rows copy and the column that partitions its rows among the drivers. Each execution
 * builds a {@link StreamingWindow} or a {@link MaterializedWindow} with all of it at once: the window's functions,
 * each in the window context the existing engine builds it in, see {@link Functions}, their copies for the partitions
 * of each driver of the execution, and the payload over the scan of the execution's segment. The descriptor lays the
 * window's metadata out from the plan as the planner constructs it.
 */
final class WindowDescriptor extends OperatorDescriptor<BatchOperator> {
    private final CairoConfiguration configuration;
    private final Functions functions;
    private final boolean isStreaming;
    private final int partitionColumn;
    private final @Nullable IntHashSet readColumns;
    private final @Nullable Handle<DriverSegment> segment;
    // a function of a streamed window waits for WAL progress
    private final boolean waitsForWal;

    /**
     * {@code stage}: the stage ahead of the window that computes its waiting values, which the window reads, or null.
     * {@code readColumns}: the input columns the windows read, which the retained rows copy, a locator passing the
     * others on, or null where they copy every column. {@code segment}: the segment whose scan the window is the first
     * stage over, whose rows it keeps by locator where the scan retains them, or null. {@code partitionColumn}: the
     * input column whose values partition the rows among the drivers, or -1 where one driver computes the window.
     */
    WindowDescriptor(CairoConfiguration configuration, WindowPlan plan, RecordMetadata base, @Nullable PreEvaluation stage,
                     @Nullable ProjectPlan projection, @Nullable IntHashSet readColumns, @Nullable Handle<DriverSegment> segment, int partitionColumn) {
        super(BatchOperatorLowering.isStreamed(plan) ? StreamingWindow.TRAITS : BatchTraits.BLOCKING);
        assert readColumns != null || segment == null;
        this.configuration = configuration;
        this.readColumns = readColumns;
        this.segment = segment;
        this.partitionColumn = partitionColumn;
        this.isStreaming = BatchOperatorLowering.isStreamed(plan);
        this.waitsForWal = stage == null && BatchOperatorLowering.windowWaits(plan);
        this.functions = new Functions(configuration, plan, base, stage, projection);
    }

    @Override
    void freeOwned() {
        Misc.free(functions);
    }

    RecordMetadata getMetadata() {
        return functions.metadata;
    }

    /**
     * The window of the execution of {@code scope}: its functions, with, for a materialized window, the copies the other
     * drivers of the execution evaluate partitions with and the segment whose scan's rows it keeps.
     */
    @Override
    BatchOperator build(ExecutionScope scope, int driver) throws SqlException {
        final WindowCalls owner = functions.instantiate(scope, driver);
        if (isStreaming) {
            return new StreamingWindow(owner, waitsForWal);
        }
        ObjList<WindowCalls> copies = null;
        try {
            final int workers = scope.getDriverCount();
            if (partitionColumn >= 0) {
                copies = new ObjList<>(workers - 1);
                final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
                instantiator.beginWorkerClones();
                try {
                    for (int i = 1; i < workers; i++) {
                        copies.add(functions.newInstance(scope, i));
                    }
                } finally {
                    instantiator.endWorkerClones();
                }
            }
            return new MaterializedWindow(configuration, functions.getInputMetadata(), owner, readColumns,
                    segment != null ? scope.get(segment) : null, partitionColumn, copies, workers);
        } catch (Throwable th) {
            Misc.free(owner, th);
            Misc.freeObjList(copies, th);
            throw th;
        }
    }

    /**
     * The calls of the window and the window's metadata, which the descriptor lays out from the plan: the window's
     * kernels when every call has one, see {@link BatchWindowCompiler#isRouted}, otherwise legacy's functions, each
     * built in the window context the existing engine builds it in. The stage, when not null, computes the expressions
     * that wait ahead of the window, which reads their values.
     */
    private static final class Functions extends Described<WindowCalls> {
        private final RecordMetadata base;
        private final CairoConfiguration configuration;
        private final boolean isRouted;
        private final OutputSchema kernelInput;
        // the window's output, which every build's calls share, see WindowCalls
        private final RecordMetadata metadata;
        private final WindowPlan plan;
        private final @Nullable ProjectPlan projection;
        // the source of each output column, which every build's calls share, see WindowCalls
        private final IntList sources;
        private final @Nullable PreEvaluation stage;

        private Functions(CairoConfiguration configuration, WindowPlan plan, RecordMetadata base, @Nullable PreEvaluation stage, @Nullable ProjectPlan projection) {
            this.configuration = configuration;
            this.plan = plan;
            this.base = base;
            this.stage = stage;
            this.projection = projection;
            this.isRouted = BatchWindowCompiler.isRouted(plan);
            this.kernelInput = isRouted && stage != null ? stage.windowInput() : plan.getChild().getOutput();
            this.sources = new IntList(plan.getOutput().getColumnCount());
            this.metadata = layOut(plan, base, sources);
        }

        /**
         * The window's metadata, whose columns {@code sources} lists, see {@link WindowCalls}: an input column's, or for
         * the result of a call the call's type, a SYMBOL whose table is static where the plan records the call's
         * function returns the keys of a static table, see {@link FunctionExpression#isSymbolTableStatic}.
         */
        private static RecordMetadata layOut(WindowPlan plan, RecordMetadata base, IntList sources) {
            final OutputSchema input = plan.getChild().getOutput();
            final OutputSchema output = plan.getOutput();
            final ObjList<FunctionExpression> calls = plan.getFunctions();
            final GenericRecordMetadata laidOut = new GenericRecordMetadata();
            for (int i = 0, n = output.getColumnCount(); i < n; i++) {
                final int index = input.getColumnIndexById(output.getColumnId(i));
                if (index >= 0) {
                    sources.add(index);
                    laidOut.add(base.getColumnMetadata(index));
                    continue;
                }
                final int functionIndex = plan.getFunctionColumnIds().indexOf(output.getColumnId(i), 0, calls.size());
                final FunctionExpression call = calls.getQuick(functionIndex);
                final int type = output.getColumnType(i);
                assert type == call.getDataType();
                sources.add(-functionIndex - 1);
                laidOut.add(new TableColumnMetadata(Chars.toString(output.getColumnName(i)), type, IndexType.NONE, 0,
                        ColumnType.isSymbol(type) && call.isSymbolTableStatic(), null));
            }
            final int timestampIndex = base.getTimestampIndex();
            laidOut.setTimestampIndex(timestampIndex < 0 ? -1 : output.getColumnIndexById(input.getColumnId(timestampIndex)));
            return laidOut;
        }

        /**
         * Whether the SYMBOL result of each call of {@code calls}, a build's, has the static table the plan records.
         */
        private boolean hasDeclaredSymbolTables(WindowCalls calls) {
            final ObjList<FunctionExpression> expressions = plan.getFunctions();
            for (int i = 0, n = expressions.size(); i < n; i++) {
                final FunctionExpression call = expressions.getQuick(i);
                if (ColumnType.isSymbol(call.getDataType()) && calls.isResultSymbolTableStatic(i, getInputMetadata()) != call.isSymbolTableStatic()) {
                    return false;
                }
            }
            return true;
        }

        private static boolean hasPreEvaluatedArgument(FunctionExpression call, PreEvaluation stage) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (stage.isPreEvaluated(call.argumentAt(i))) {
                    return true;
                }
            }
            return false;
        }

        @Override
        WindowCalls build(ExecutionScope scope, int driver) throws SqlException {
            return isRouted ? buildKernels(scope) : buildFunctions(scope);
        }

        /**
         * The kernels of the window's calls, with the order of each call's rows on the materialized path, as legacy
         * orders its function's rows.
         */
        private WindowKernels buildKernels(ExecutionScope scope) throws SqlException {
            final OutputSchema input = plan.getChild().getOutput();
            final ObjList<FunctionExpression> calls = plan.getFunctions();
            final int callCount = calls.size();
            final boolean isStreaming = BatchOperatorLowering.isStreamed(plan);
            final ObjList<WindowKernel> kernels = new ObjList<>(callCount);
            final IntList callOrders = isStreaming ? null : new IntList(callCount);
            final ObjList<IntList> orderKeys = new ObjList<>();
            try {
                for (int i = 0; i < callCount; i++) {
                    final WindowSpec spec = plan.getSpecs().getQuick(i);
                    final WindowKernel kernel = BatchWindowCompiler.compile(calls.getQuick(i), spec, input, base, isStreaming, scope);
                    kernels.add(kernel);
                    if (callOrders != null) {
                        final IntList order = new IntList();
                        for (int k = 0, m = spec.getOrderByColumnIds().size(); k < m; k++) {
                            final int index = input.getColumnIndexById(spec.getOrderByColumnIds().getQuick(k));
                            assert index >= 0;
                            // a call that traverses its sort backward sorts by the reversed keys, ties still in input order
                            final boolean isDescending = (spec.getOrderByDirections().getQuick(k) == SortDirection.DESCENDING) != kernel.isBackward();
                            order.add(isDescending ? -index - 1 : index + 1);
                        }
                        callOrders.add(order.size() == 0 || spec.isOrderDelivered() ? WindowCalls.FORWARD : orderIndex(orderKeys, order));
                    }
                }
                for (int i = 0, n = orderKeys.size(); i < n; i++) {
                    // legacy rejects the keys once it built every function, as it compiles the comparator of each sorted order
                    RecordComparatorCompiler.validateKeyTypes(getInputMetadata(), orderKeys.getQuick(i));
                }
            } catch (Throwable th) {
                Misc.freeObjList(kernels, th);
                throw th;
            }
            final WindowKernels result = new WindowKernels(configuration, plan, kernelInput, stage, projection, getInputMetadata(), metadata,
                    sources, callOrders, orderKeys, kernels, scope);
            assert hasDeclaredSymbolTables(result) : "window kernels return other symbol tables than the plan declares";
            return result;
        }

        private WindowFunctions buildFunctions(ExecutionScope scope) throws SqlException {
            final RecordComparatorCompiler comparatorCompiler = new RecordComparatorCompiler(scope.getAssembler());
            final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
            final SqlExecutionContext executionContext = scope.getExecutionContext();
            final OutputSchema input = plan.getChild().getOutput();
            final OutputSchema output = plan.getOutput();
            final ObjList<FunctionExpression> calls = plan.getFunctions();
            final int functionCount = calls.size();
            final BatchTestHooks.CompileObserver observer = instantiator.getEngine().getBatchTestHooks().getCompileObserver();
            if (observer != null) {
                for (int i = 0; i < functionCount; i++) {
                    observer.onLegacyWindow();
                }
            }
            final boolean isStreaming = BatchOperatorLowering.isStreamed(plan);
            final int scanDirection = PhysicalProperties.scanDirection(plan.getChild()).factoryDirection();
            final ObjList<WindowFunction> functions = new ObjList<>(functionCount);
            final ObjList<MemoizerFunction> saved = BatchOperatorLowering.canResumeWindow(plan) ? new ObjList<>() : null;
            final IntList functionOrders = isStreaming ? null : new IntList(functionCount);
            final ObjList<IntList> orderKeys = new ObjList<>();
            final ArrayColumnTypes chainTypes = new ArrayColumnTypes();
            if (!isStreaming) {
                // non-empty chain types make a function compare rows of the retained input rather than keep copies
                for (int i = 0, n = output.getColumnCount(); i < n; i++) {
                    chainTypes.add(output.getColumnType(i));
                }
            }
            final ListColumnFilter columnFilter = new ListColumnFilter();
            ObjList<Function> partitionFunctions = null;
            try {
                for (int i = 0; i < functionCount; i++) {
                    final FunctionExpression call = calls.getQuick(i);
                    final WindowSpec spec = plan.getSpecs().getQuick(i);
                    final ObjList<MemoizerFunction> savedCall = saved != null && BatchOperatorLowering.windowReadsWal(call, spec) ? saved : null;
                    final IntList order = new IntList();
                    final IntList directions = new IntList();
                    final ObjList<CharSequence> orderNames = new ObjList<>();
                    for (int k = 0, m = spec.getOrderByColumnIds().size(); k < m; k++) {
                        final int index = input.getColumnIndexById(spec.getOrderByColumnIds().getQuick(k));
                        assert index >= 0;
                        final boolean isDescending = spec.getOrderByDirections().getQuick(k) == SortDirection.DESCENDING;
                        order.add(isDescending ? -index - 1 : index + 1);
                        directions.add(isDescending ? QueryModel.ORDER_DIRECTION_DESCENDING : QueryModel.ORDER_DIRECTION_ASCENDING);
                        orderNames.add(Chars.toString(spec.getOrderByNames().getQuick(k)));
                    }
                    final ObjList<BoundExpression> partitionBy = spec.getPartitionBy();
                    final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
                    VirtualRecord partitionRecord = null;
                    RecordSink partitionSink = null;
                    if (partitionBy.size() > 0) {
                        partitionFunctions = new ObjList<>(partitionBy.size());
                        for (int k = 0, m = partitionBy.size(); k < m; k++) {
                            final BoundExpression expression = partitionBy.getQuick(k);
                            final Function evaluated = stage != null ? stage.column(expression) : null;
                            final Function key = evaluated != null ? evaluated
                                    : instantiator.instantiateBatchExpression(expression, input, base, executionContext, windowSaved(expression, savedCall));
                            partitionFunctions.add(key);
                            partitionFunctions.setQuick(k, WindowPartitionKeys.memoizeKey(expression, key, savedCall));
                            keyTypes.add(key.getType());
                        }
                        partitionRecord = new VirtualRecord(partitionFunctions);
                        final EntityColumnFilter keyColumns = new EntityColumnFilter();
                        keyColumns.of(partitionBy.size());
                        partitionSink = RecordSinkFactory.getInstance(configuration, scope.getAssembler(), keyTypes, keyColumns);
                    }
                    final boolean isOrdered = order.size() > 0;
                    final WindowFunction function;
                    try {
                        executionContext.configureWindowContext(partitionRecord, partitionSink, keyTypes, isOrdered,
                                spec.isOrderDelivered() ? scanDirection : RecordCursorFactory.SCAN_DIRECTION_OTHER,
                                isOrdered ? spec.getOrderByPositions().getQuick(0) : -1, spec.getFramingMode(),
                                spec.getRowsLo(), spec.getRowsLoExprTimeUnit(), spec.getRowsLoExprPos(), spec.getRowsLoKindPos(),
                                spec.getRowsHi(), spec.getRowsHiExprTimeUnit(), spec.getRowsHiExprPos(), spec.getRowsHiKindPos(),
                                spec.getExclusionKind(), spec.getExclusionKindPos(), base.getTimestampIndex(), base.getTimestampType(),
                                spec.isIgnoreNulls(), spec.getNullsDescPos());
                        function = stage == null || !hasPreEvaluatedArgument(call, stage)
                                ? instantiator.instantiateWindow(call, input, base, executionContext, savedCall,
                                stage == null ? null : argument -> stage.isSettled(argument)
                                        ? instantiator.instantiateBatchExpression(argument, input, base, executionContext, new ObjList<>()) : null)
                                : (WindowFunction) instantiator.instantiateCall(call, argument -> {
                            final Function evaluated = stage.column(argument);
                            return evaluated != null ? evaluated
                                    : instantiator.instantiateBatchExpression(argument, input, base, executionContext, windowSaved(argument, null));
                        }, executionContext);
                    } finally {
                        executionContext.clearWindowContext();
                    }
                    functions.add(function);
                    if (spec.isSubsampleKeepFlag()) {
                        function.markSubsampleKeepFlag();
                    }
                    partitionFunctions = null;
                    final boolean isBackward = function.getPass1ScanDirection() == WindowFunction.Pass1ScanDirection.BACKWARD;
                    if (isStreaming) {
                        chainTypes.clear();
                    } else if (!isOrdered || spec.isOrderDelivered()) {
                        functionOrders.add(isBackward ? WindowCalls.BACKWARD : WindowCalls.FORWARD);
                    } else {
                        if (isBackward) {
                            // the rows run in the reverse of the window order, ties still in input order
                            for (int k = 0, m = order.size(); k < m; k++) {
                                order.setQuick(k, -order.getQuick(k));
                                directions.setQuick(k, 1 - directions.getQuick(k));
                            }
                        }
                        functionOrders.add(orderIndex(orderKeys, order));
                    }
                    if (isOrdered) {
                        function.initRecordComparator(scope.getAssembler(), comparatorCompiler, columnFilter, base, chainTypes, order,
                                spec.getOrderByPositions(), orderNames, directions);
                    }
                    function.setColumnIndex(i);
                }
                for (int i = 0; i < functionCount; i++) {
                    assert functions.getQuick(i).getType() == calls.getQuick(i).getDataType();
                }
                for (int i = 0, n = orderKeys.size(); i < n; i++) {
                    // legacy rejects the keys once it built every function, as it compiles the comparator of each sorted order
                    RecordComparatorCompiler.validateKeyTypes(getInputMetadata(), orderKeys.getQuick(i));
                }
                final WindowFunctions result = new WindowFunctions(metadata, sources, functions, functionOrders, orderKeys, saved);
                assert hasDeclaredSymbolTables(result) : "window functions return other symbol tables than the plan declares";
                return result;
            } catch (Throwable th) {
                Misc.freeObjList(partitionFunctions, th);
                Misc.freeObjList(functions, th);
                throw th;
            }
        }

        /**
         * The index of {@code order} in {@code orderKeys}, which a new order joins.
         */
        private static int orderIndex(ObjList<IntList> orderKeys, IntList order) {
            int orderIndex = orderKeys.indexOf(order);
            if (orderIndex < 0) {
                orderIndex = orderKeys.size();
                orderKeys.add(order);
            }
            return orderIndex;
        }

        /**
         * The rows of the window's input: those of the stage ahead of it, or of {@code base}.
         */
        private RecordMetadata getInputMetadata() {
            return stage != null ? stage.getMetadata() : base;
        }

        /**
         * The memoizers of a function the window computes: those of its call, or for an expression the stage settles a
         * list of its own, which binds the function's waits to the WAL targets of the stage's.
         */
        private @Nullable ObjList<MemoizerFunction> windowSaved(BoundExpression expression, @Nullable ObjList<MemoizerFunction> saved) {
            return stage != null && stage.isSettled(expression) ? new ObjList<>() : saved;
        }
    }
}
