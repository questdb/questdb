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

package io.questdb.griffin.codegen;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.lv.LiveViewAnchor;
import io.questdb.cairo.lv.LiveViewCheckpointAnchorPlan;
import io.questdb.cairo.lv.LiveViewCheckpointKeyProjector;
import io.questdb.cairo.lv.LiveViewCheckpointRangePlan;
import io.questdb.cairo.lv.LiveViewCheckpointRowsPlan;
import io.questdb.cairo.lv.LiveViewWindowStatePlan;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.RecordComparator;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.orderby.RecordComparatorCompiler;
import io.questdb.griffin.engine.orderby.SortKeyEncoder;
import io.questdb.griffin.engine.table.SelectedRecordCursorFactory;
import io.questdb.griffin.engine.window.CachedWindowLightRecordCursorFactory;
import io.questdb.griffin.engine.window.CachedWindowMapGroups;
import io.questdb.griffin.engine.window.CachedWindowRecordCursorFactory;
import io.questdb.griffin.engine.window.LiveViewCheckpointFunctionCompiler;
import io.questdb.griffin.engine.window.LiveViewWindowDescription;
import io.questdb.griffin.engine.window.WindowAccumulatorPlan;
import io.questdb.griffin.engine.window.WindowAccumulatorPlanBuilder;
import io.questdb.griffin.engine.window.WindowFunction;
import io.questdb.griffin.engine.window.WindowMapSpec;
import io.questdb.griffin.engine.window.WindowMapState;
import io.questdb.griffin.engine.window.WindowRecordCursorFactory;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.UniqueColumnNames;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.BitSet;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;
import org.jetbrains.annotations.Nullable;

/**
 * Builds window-function factories: the cached and streaming window operators, their
 * input ordering and the fusion of a keep-flag filter into a cached window.
 */
final class WindowFactoryGenerator {
    private final BytecodeAssembler asm;
    private final CharacterStore characterStore;
    private final SqlCodeGenerator codeGenerator;
    private final CairoConfiguration configuration;
    private final EntityColumnFilter entityColumnFilter;
    private final FunctionInstantiator functionInstantiator;
    private final RecordComparatorCompiler recordComparatorCompiler;

    WindowFactoryGenerator(
            CairoConfiguration configuration,
            SqlCodeGenerator codeGenerator,
            FunctionInstantiator functionInstantiator,
            BytecodeAssembler asm,
            EntityColumnFilter entityColumnFilter,
            RecordComparatorCompiler recordComparatorCompiler,
            CharacterStore characterStore
    ) {
        this.configuration = configuration;
        this.codeGenerator = codeGenerator;
        this.functionInstantiator = functionInstantiator;
        this.asm = asm;
        this.entityColumnFilter = entityColumnFilter;
        this.recordComparatorCompiler = recordComparatorCompiler;
        this.characterStore = characterStore;
    }

    /**
     * A live view resolves its anchor expression and partition keys against the window's input,
     * so projection aliases of input columns name that input.
     */
    private static RecordCursorFactory renameWindowInput(RecordCursorFactory base, OutputSchema input, ProjectPlan projection) {
        final GenericRecordMetadata renamed;
        final IntList mapping;
        try {
            final RecordMetadata metadata = base.getMetadata();
            final int columnCount = metadata.getColumnCount();
            final ObjList<CharSequence> names = new ObjList<>(columnCount);
            names.setPos(columnCount);
            boolean isRenamed = false;
            for (int i = 0, n = projection.getExpressions().size(); i < n; i++) {
                if (!(projection.getExpressions().getQuick(i) instanceof ColumnExpression column)) {
                    continue;
                }
                final int index = input.getColumnIndexById(column.getColumnId());
                final CharSequence name = projection.getOutput().getColumnName(i);
                if (index >= 0 && names.getQuick(index) == null && !Chars.equalsIgnoreCase(name, metadata.getColumnName(index))
                        && metadata.getColumnIndexQuiet(name) < 0) {
                    names.setQuick(index, name);
                    isRenamed = true;
                }
            }
            if (!isRenamed) {
                return base;
            }
            renamed = new GenericRecordMetadata();
            mapping = new IntList(columnCount);
            for (int i = 0; i < columnCount; i++) {
                final TableColumnMetadata column = metadata.getColumnMetadata(i);
                final CharSequence name = names.getQuick(i);
                renamed.add(name == null ? column : new TableColumnMetadata(Chars.toString(name), column.getColumnType(),
                        column.getIndexType(), column.getIndexValueBlockCapacity(), column.isSymbolTableStatic(), column.getMetadata()));
                mapping.add(i);
            }
            renamed.setTimestampIndex(metadata.getTimestampIndex());
        } catch (Throwable th) {
            Misc.free(base, th);
            throw th;
        }
        return new SelectedRecordCursorFactory(renamed, mapping, base);
    }

    // Borrows the factory. The internal marker guarantees the outer projection drops the keep flag: fusion skips its
    // boolean write, so a user-visible row-selecting boolean must retain the ordinary window and filter path.
    static boolean fuseKeepFlagFilter(FilterPlan filter, RecordCursorFactory factory) {
        final boolean isFused = filter.getAlgorithm() == FilterPlan.Algorithm.WINDOW_KEEP_FLAG;
        if (isFused) {
            final CachedWindowLightRecordCursorFactory windowFactory = (CachedWindowLightRecordCursorFactory) factory;
            windowFactory.enableRowSelecting(windowFactory.getAllWindowFunctions().getQuick(0));
        }
        return isFused;
    }

    /**
     * Compiles the ANCHOR clause of a live view's window, which every function over the anchored window carries, or
     * returns null when no function is anchored. The anchor reads the input of the window, as its window functions do.
     */
    private LiveViewAnchor compileAnchor(
            WindowPlan plan,
            ObjList<Function> functions,
            ObjList<WindowFunction> anchorable,
            OutputSchema input,
            RecordMetadata inputMetadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        WindowSpec spec = null;
        for (int i = 0, n = plan.getSpecs().size(); i < n && spec == null; i++) {
            if (plan.getSpecs().getQuick(i).getAnchor() != null) {
                spec = plan.getSpecs().getQuick(i);
            }
        }
        if (spec == null) {
            return null;
        }
        final ObjList<BoundExpression> partitionBy = spec.getPartitionBy();
        final IntList partitionColumnIndexes = new IntList(partitionBy.size());
        for (int i = 0, n = partitionBy.size(); i < n; i++) {
            final BoundExpression key = partitionBy.getQuick(i);
            final int index = key instanceof ColumnExpression column && !column.isCast() ? input.getColumnIndexById(column.getColumnId()) : -1;
            if (index < 0) {
                throw SqlException.$(key.getPosition(), "live view ANCHOR currently requires PARTITION BY to reference base columns directly");
            }
            partitionColumnIndexes.add(index);
        }
        final ObjList<WindowFunction> windowFunctions = new ObjList<>();
        for (int i = 0, n = functions.size(); i < n; i++) {
            if (functions.getQuick(i) instanceof WindowFunction function) {
                windowFunctions.add(function);
            }
        }
        final LiveViewCheckpointAnchorPlan checkpointPlan = LiveViewCheckpointFunctionCompiler.anchorPlan(spec, input,
                inputMetadata.getTimestampType(), windowFunctions, anchorable);
        final boolean isMonotone = LiveViewCheckpointFunctionCompiler.isAnchorMonotone(spec.getAnchor(), input);
        final Function function = functionInstantiator.instantiate(spec.getAnchor(), input, inputMetadata, executionContext);
        return new LiveViewAnchor(Chars.toString(spec.getAnchorWindowName()), function, partitionColumnIndexes, isMonotone, checkpointPlan);
    }

    /**
     * Consumes the base and window functions; both representations share cached selection.
     */
    RecordCursorFactory generateCachedWindow(
            RecordCursorFactory base,
            GenericRecordMetadata factoryMetadata,
            GenericRecordMetadata chainMetadata,
            ArrayColumnTypes chainTypes,
            IntList columnIndexes,
            ListColumnFilter listColumnFilterA,
            ListColumnFilter listColumnFilterB,
            ObjObjHashMap<IntList, ObjList<WindowFunction>> groupedWindow,
            ObjList<WindowFunction> naturalOrderFunctions,
            ObjList<WindowFunction> cachedWindowSpecFunctions,
            ObjList<WindowMapSpec> cachedWindowMapSpecs,
            ObjList<TableColumnMetadata> deferredWindowMetadata,
            ObjList<SymbolFunction> windowSymbolFunctions,
            boolean isLight
    ) throws SqlException {
        CachedWindowMapGroups cachedWindowMapGroups = null;
        boolean isTransferred = false;
        try {
            final ObjList<RecordComparator> windowComparators = new ObjList<>(groupedWindow.size());
            final ObjList<ObjList<WindowFunction>> functionGroups = new ObjList<>(groupedWindow.size());
            final ObjList<IntList> keys = new ObjList<>();
            final boolean isSortEnabled = configuration.isSqlOrderBySortEnabled();
            for (ObjObjHashMap.Entry<IntList, ObjList<WindowFunction>> e : groupedWindow) {
                final boolean isEncodedEligible = isSortEnabled && SortKeyEncoder.isSupported(chainMetadata, e.key);
                final RecordComparator comparator = isEncodedEligible
                        ? null
                        : recordComparatorCompiler.newInstance(chainMetadata, e.key);
                windowComparators.add(comparator);
                functionGroups.add(e.value);
                keys.add(e.key);
            }

            // The Map subgroups the sort groups' functions form, compiled one bucket at a
            // time so a group is by construction driven by one traversal. Built into a local
            // the outer catch can free: each group owns a map, and whichever factory is built
            // below takes ownership on entry to its constructor.
            if (cachedWindowMapSpecs != null) {
                // Give the groups' key projection its own snapshot of the assembled chain layout.
                final ArrayColumnTypes chainRecordTypes = new ArrayColumnTypes();
                for (int c = 0, n = chainTypes.getColumnCount(); c < n; c++) {
                    chainRecordTypes.add(chainTypes.getColumnType(c));
                }
                cachedWindowMapGroups = CachedWindowMapGroups.of(
                        configuration,
                        asm,
                        functionGroups,
                        naturalOrderFunctions,
                        cachedWindowSpecFunctions,
                        cachedWindowMapSpecs,
                        chainRecordTypes
                );
            }

            if (isLight) {
                final IntList sourceMap = new IntList();
                final ArrayColumnTypes narrowChainTypes = new ArrayColumnTypes();
                int narrowIdx = 0;
                for (int c = 0, chainColCount = chainTypes.getColumnCount(); c < chainColCount; c++) {
                    final TableColumnMetadata m = deferredWindowMetadata.getQuiet(c);
                    if (m != null) {
                        sourceMap.add(-narrowIdx - 1);
                        narrowChainTypes.add(m.getColumnType());
                        narrowIdx++;
                    } else {
                        sourceMap.add(columnIndexes.getQuick(c));
                    }
                }
                isTransferred = true;
                final CachedWindowLightRecordCursorFactory lightFactory = new CachedWindowLightRecordCursorFactory(
                        configuration,
                        base,
                        factoryMetadata,
                        narrowChainTypes,
                        functionGroups,
                        naturalOrderFunctions,
                        columnIndexes,
                        keys,
                        chainMetadata,
                        sourceMap,
                        cachedWindowMapGroups,
                        windowSymbolFunctions
                );
                cachedWindowMapGroups = null;
                return lightFactory;
            }

            final RecordSink recordSink = RecordSinkFactory.getInstance(
                    configuration,
                    asm,
                    chainTypes,
                    listColumnFilterA,
                    null,
                    listColumnFilterB,
                    null,
                    null
            );

            isTransferred = true;
            final CachedWindowRecordCursorFactory cachedFactory = new CachedWindowRecordCursorFactory(
                    configuration,
                    base,
                    recordSink,
                    factoryMetadata,
                    chainTypes,
                    windowComparators,
                    functionGroups,
                    naturalOrderFunctions,
                    columnIndexes,
                    keys,
                    chainMetadata,
                    cachedWindowMapGroups,
                    windowSymbolFunctions
            );
            cachedWindowMapGroups = null;
            return cachedFactory;
        } catch (Throwable th) {
            if (!isTransferred) {
                Misc.free(base, th);
                Misc.free(cachedWindowMapGroups, th);
                for (ObjObjHashMap.Entry<IntList, ObjList<WindowFunction>> entry : groupedWindow) {
                    Misc.freeObjList(entry.value, th);
                }
                Misc.freeObjList(naturalOrderFunctions, th);
            }
            throw th;
        } finally {
            // Factories retain the function lists, not this compilation lookup.
            groupedWindow.clear();
        }
    }

    /**
     * Consumes the base, functions, optional checkpoint key projector and optional checkpoint rows plan.
     */
    RecordCursorFactory generateStreamingWindow(
            RecordCursorFactory base,
            GenericRecordMetadata metadata,
            ObjList<Function> functions,
            ObjList<WindowMapSpec> specs,
            ObjList<WindowFunction> anchorableFunctions,
            LiveViewCheckpointKeyProjector keyProjector,
            LiveViewCheckpointRangePlan rangePlan,
            LiveViewCheckpointRowsPlan rowsPlan,
            LiveViewWindowStatePlan windowStatePlan,
            LiveViewAnchor anchor
    ) {
        ObjList<WindowMapState> states = null;
        final ObjList<WindowAccumulatorPlan> plans;
        try {
            plans = specs == null ? null : WindowAccumulatorPlanBuilder.compileGroups(functions, specs, base.getMetadata());
            states = WindowMapState.createGroups(configuration, asm, plans, base.getMetadata());
        } catch (Throwable th) {
            Misc.free(base, th);
            Misc.freeObjList(states, th);
            Misc.freeObjList(functions, th);
            Misc.free(rowsPlan, th);
            Misc.free(keyProjector, th);
            Misc.free(anchor, th);
            throw th;
        }
        return new WindowRecordCursorFactory(base, metadata, functions, anchorableFunctions, keyProjector, rangePlan, rowsPlan,
                windowStatePlan, anchor, plans, states);
    }

    RecordCursorFactory generateWindow(GenerationFrame frame, WindowPlan window, @Nullable ProjectPlan projection,
                                       SqlExecutionContext executionContext) throws SqlException {
        final RecordCursorFactory base = codeGenerator.generate(frame, window.getChild(), executionContext);
        return generateWindow(frame, window, projection, base, executionContext);
    }

    /**
     * Consumes the input and builds window functions against its final record layout. A column-only
     * projection, when given, orders the output; the cached chain keeps unselected inputs after it.
     */
    RecordCursorFactory generateWindow(GenerationFrame frame, WindowPlan plan, @Nullable ProjectPlan projection, RecordCursorFactory base,
                                       SqlExecutionContext executionContext) throws SqlException {
        final OutputSchema input = plan.getChild().getOutput();
        if (projection != null && executionContext.isLiveViewCompile()) {
            base = renameWindowInput(base, input, projection);
        }
        final ObjObjHashMap<IntList, ObjList<WindowFunction>> groups = frame.windowGroups;
        groups.clear();
        ObjList<Function> functions = null;
        ObjList<WindowFunction> naturalFunctions = null;
        ObjList<Function> partitionFunctions = null;
        WindowFunction pendingWindow = null;
        LiveViewCheckpointKeyProjector keyProjector = null;
        LiveViewCheckpointRowsPlan rowsPlan = null;
        LiveViewAnchor anchor = null;
        boolean isTransferred = false;
        try {
            final RecordMetadata inputMetadata = base.getMetadata();
            final int inputCount = inputMetadata.getColumnCount();
            final OutputSchema output = projection == null ? plan.getOutput() : projection.getOutput();
            final int outputCount = output.getColumnCount();
            final IntList sources = frame.intListC;
            final IntList inputPositions = frame.intListA;
            final IntList functionPositions = frame.windowFunctionPositions;
            final OutputSchema windowOutput = plan.getOutput();
            final int firstFunctionIndex = windowOutput.getColumnCount() - plan.getFunctionColumnIds().size();
            sources.clear();
            inputPositions.setAll(inputCount, -1);
            functionPositions.setAll(plan.getFunctionColumnIds().size(), -1);
            for (int i = 0; i < outputCount; i++) {
                final int columnId = projection == null ? output.getColumnId(i)
                        : ((ColumnExpression) projection.getExpressions().getQuick(i)).getColumnId();
                final int inputIndex = input.getColumnIndexById(columnId);
                if (inputIndex >= 0) {
                    sources.add(inputIndex);
                    if (inputPositions.getQuick(inputIndex) < 0) {
                        inputPositions.setQuick(inputIndex, i);
                    }
                } else {
                    final int function = windowOutput.getColumnIndexById(columnId) - firstFunctionIndex;
                    sources.add(-function - 1);
                    if (functionPositions.getQuick(function) < 0) {
                        functionPositions.setQuick(function, i);
                    }
                }
            }
            for (int i = 0; i < inputCount; i++) {
                if (inputPositions.getQuick(i) < 0) {
                    inputPositions.setQuick(i, sources.size());
                    sources.add(i);
                }
            }
            final OutputSchema chainSchema = frame.schema;
            chainSchema.clear();
            final GenericRecordMetadata chainMetadata = new GenericRecordMetadata();
            final ObjList<TableColumnMetadata> outputColumns = frame.windowOutputColumns;
            outputColumns.clear();
            outputColumns.setPos(outputCount);
            final UniqueColumnNames uniqueNames = frame.columnNames.of(inputMetadata);
            for (int i = 0, n = sources.size(); i < n; i++) {
                final int source = sources.getQuick(i);
                if (source >= 0) {
                    final TableColumnMetadata column = inputMetadata.getColumnMetadata(source);
                    chainSchema.add(input.getColumnId(source), input.getColumnName(source), input.getColumnType(source), input.getMetadata(source), true);
                    if (i < outputCount) {
                        final CharSequence name = output.getColumnName(i);
                        outputColumns.setQuick(i, projection == null || Chars.equals(name, column.getColumnName()) ? column
                                : new TableColumnMetadata(Chars.toString(name), column.getColumnType(), column.getIndexType(),
                                column.getIndexValueBlockCapacity(), column.isSymbolTableStatic(), column.getMetadata()));
                    }
                    if (inputPositions.getQuick(source) == i) {
                        chainMetadata.add(i, column);
                    } else {
                        chainMetadata.add(i, new TableColumnMetadata(Chars.toString(uniqueNames.take(column.getColumnName(), characterStore, '_')),
                                column.getColumnType(), column.getIndexType(),
                                column.getIndexValueBlockCapacity(), column.isSymbolTableStatic(), column.getMetadata()));
                    }
                    if (source == inputMetadata.getTimestampIndex() && chainMetadata.getTimestampIndex() < 0) {
                        chainMetadata.setTimestampIndex(i);
                    }
                } else {
                    final int columnId = plan.getFunctionColumnIds().getQuick(-source - 1);
                    final int index = plan.getOutput().getColumnIndexById(columnId);
                    chainSchema.add(columnId, plan.getOutput().getColumnName(index), plan.getOutput().getColumnType(index), true);
                }
            }
            for (int i = 0, n = sources.size(); i < n; i++) {
                if (sources.getQuick(i) < 0) {
                    chainMetadata.add(i, new TableColumnMetadata(Chars.toString(uniqueNames.take(chainSchema.getColumnName(i), characterStore, '_')),
                            chainSchema.getColumnType(i), IndexType.NONE, 0, false, null));
                }
            }
            uniqueNames.clear();
            final ArrayColumnTypes keyTypes = frame.keyTypes;
            final ArrayColumnTypes chainTypes = frame.valueTypes;
            final IntList order = frame.intListA;
            final IntList directions = frame.intListB;
            final ObjList<WindowMapSpec> specs = frame.windowSpecs;
            final ObjList<WindowFunction> specFunctions = frame.windowSpecFunctions;
            final ObjList<TableColumnMetadata> windowMetadata = frame.windowMetadata;
            final boolean isLiveView = executionContext.isLiveViewCompile();
            if (isLiveView) {
                for (int i = 0, n = plan.getFunctions().size(); i < n; i++) {
                    LiveViewCheckpointFunctionCompiler.validateRange(plan.getSpecs().getQuick(i).getLiveViewDescription(),
                            plan.getFunctions().getQuick(i).getName(), inputMetadata);
                }
            }
            final WindowPlan.Algorithm algorithm = plan.getAlgorithm();
            if (algorithm == null) {
                throw new IllegalStateException("window algorithm is not planned");
            }
            final boolean isStreaming = algorithm == WindowPlan.Algorithm.STREAMING;
            final OutputSchema bindSchema = isStreaming ? input : chainSchema;
            final RecordMetadata bindMetadata = isStreaming ? inputMetadata : chainMetadata;
            specs.clear();
            specFunctions.clear();
            windowMetadata.clear();
            ObjList<SymbolFunction> symbolFunctions = null;
            chainTypes.clear();
            if (isStreaming) {
                functions = new ObjList<>(outputCount);
                functions.setPos(outputCount);
                specs.setPos(outputCount);
                for (int i = 0; i < outputCount; i++) {
                    if (sources.getQuick(i) >= 0) {
                        functions.setQuick(i, FunctionResolver.createColumn(plan.getPosition(), sources.getQuick(i), inputMetadata));
                    }
                }
            } else {
                for (int i = 0, n = chainSchema.getColumnCount(); i < n; i++) {
                    chainTypes.add(chainSchema.getColumnType(i));
                }
            }
            for (int i = 0, n = plan.getFunctions().size(); i < n; i++) {
                final WindowSpec spec = plan.getSpecs().getQuick(i);
                order.clear();
                directions.clear();
                final ObjList<CharSequence> orderNames = new ObjList<>(spec.getOrderByNames().size());
                for (int k = 0; k < spec.getOrderByColumnIds().size(); k++) {
                    final int index = bindSchema.getColumnIndexById(spec.getOrderByColumnIds().getQuick(k));
                    if (index < 0) {
                        throw new IllegalStateException("bound window order input has changed");
                    }
                    final SortDirection direction = spec.getOrderByDirections().getQuick(k);
                    order.add(direction == SortDirection.ASCENDING ? index + 1 : -index - 1);
                    directions.add(direction == SortDirection.DESCENDING
                            ? QueryModel.ORDER_DIRECTION_DESCENDING : QueryModel.ORDER_DIRECTION_ASCENDING);
                    orderNames.add(Chars.toString(spec.getOrderByNames().getQuick(k)));
                }
                final boolean isOrderDismissed = spec.isOrderDelivered();
                keyTypes.clear();
                BitSet symbolsAsStrings = null;
                if (spec.getPartitionBy().size() > 0) {
                    partitionFunctions = new ObjList<>(spec.getPartitionBy().size());
                    for (int k = 0; k < spec.getPartitionBy().size(); k++) {
                        final Function function = functionInstantiator.instantiate(spec.getPartitionBy().getQuick(k), bindSchema, bindMetadata, executionContext);
                        partitionFunctions.add(function);
                        // A live-view refresh reads WAL-segment-local symbol keys, so it partitions by the resolved string.
                        if (isLiveView && ColumnType.isSymbol(function.getType())) {
                            if (symbolsAsStrings == null) {
                                symbolsAsStrings = new BitSet();
                            }
                            symbolsAsStrings.set(k);
                            keyTypes.add(ColumnType.STRING);
                        } else {
                            keyTypes.add(function.getType());
                        }
                    }
                }
                final VirtualRecord partitionRecord = partitionFunctions == null ? null : new VirtualRecord(partitionFunctions);
                final RecordSink partitionSink;
                if (partitionRecord == null) {
                    partitionSink = null;
                } else {
                    entityColumnFilter.of(partitionFunctions.size());
                    partitionSink = RecordSinkFactory.getInstance(configuration, asm, keyTypes, entityColumnFilter, symbolsAsStrings);
                }
                final WindowMapSpec mapSpec;
                try {
                    executionContext.configureWindowContext(partitionRecord, partitionSink, keyTypes, order.size() > 0,
                            isOrderDismissed ? PhysicalProperties.scanDirection(plan.getChild()).factoryDirection()
                                    : RecordCursorFactory.SCAN_DIRECTION_OTHER,
                            order.size() == 0 ? -1 : spec.getOrderByPositions().getQuick(0),
                            spec.getFramingMode(),
                            spec.getRowsLo(), spec.getRowsLoExprTimeUnit(), spec.getRowsLoExprPos(), spec.getRowsLoKindPos(),
                            spec.getRowsHi(), spec.getRowsHiExprTimeUnit(), spec.getRowsHiExprPos(), spec.getRowsHiKindPos(),
                            spec.getExclusionKind(), spec.getExclusionKindPos(), bindMetadata.getTimestampIndex(),
                            inputMetadata.getTimestampType(), spec.isIgnoreNulls(), spec.getNullsDescPos());
                    pendingWindow = functionInstantiator.instantiateWindow(plan.getFunctions().getQuick(i), bindSchema, bindMetadata, executionContext);
                    partitionFunctions = null;
                    mapSpec = WindowMapSpec.of(executionContext.getWindowContext(), spec.getPartitionBy(), order,
                            directions, isOrderDismissed, pendingWindow, bindSchema, bindMetadata);
                } finally {
                    executionContext.clearWindowContext();
                }
                final WindowFunction function = pendingWindow;
                if (spec.isSubsampleKeepFlag()) {
                    function.markSubsampleKeepFlag();
                }
                final int outputIndex = functionPositions.getQuick(i);
                if (isStreaming) {
                    functions.setQuick(outputIndex, function);
                    pendingWindow = null;
                    specs.setQuick(outputIndex, mapSpec);
                    chainTypes.clear();
                } else {
                    specFunctions.add(function);
                    specs.add(mapSpec);
                    if (order.size() > 0 && !isOrderDismissed) {
                        if (function.getPass1ScanDirection() == WindowFunction.Pass1ScanDirection.BACKWARD) {
                            for (int k = 0; k < order.size(); k++) {
                                order.setQuick(k, -order.getQuick(k));
                            }
                        }
                        ObjList<WindowFunction> group = groups.get(order);
                        if (group == null) {
                            groups.put(new IntList(order), group = new ObjList<>());
                        }
                        group.add(function);
                    } else {
                        if (naturalFunctions == null) {
                            naturalFunctions = new ObjList<>();
                        }
                        naturalFunctions.add(function);
                    }
                    pendingWindow = null;
                }
                if (order.size() > 0) {
                    if (!isStreaming && !isOrderDismissed
                            && function.getPass1ScanDirection() == WindowFunction.Pass1ScanDirection.BACKWARD) {
                        for (int k = 0; k < directions.size(); k++) {
                            directions.setQuick(k, 1 - directions.getQuick(k));
                        }
                    }
                    function.initRecordComparator(asm, recordComparatorCompiler, frame.listColumnFilterA, bindMetadata, chainTypes, order,
                            spec.getOrderByPositions(), orderNames, directions);
                }
                function.setColumnIndex(outputIndex);
                final TableColumnMetadata column = new TableColumnMetadata(
                        Chars.toString(output.getColumnName(outputIndex)), function.getType(), IndexType.NONE, 0,
                        function instanceof SymbolFunction symbol && symbol.isSymbolTableStatic(), null);
                windowMetadata.extendAndSet(outputIndex, column);
                if (ColumnType.isSymbol(function.getType())) {
                    if (!(function instanceof SymbolFunction symbol)) {
                        throw new IllegalStateException("SYMBOL window function does not implement SymbolFunction");
                    }
                    if (symbolFunctions == null) {
                        symbolFunctions = new ObjList<>();
                    }
                    symbolFunctions.extendAndSet(outputIndex, symbol);
                }
            }
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            for (int i = 0; i < outputCount; i++) {
                metadata.add(sources.getQuick(i) >= 0 ? outputColumns.getQuick(i) : windowMetadata.getQuick(i));
            }
            metadata.setTimestampIndex(projection == null ? inputMetadata.getTimestampIndex()
                    : PlanToFactoryRules.projectedTimestampIndex(projection, inputMetadata.getTimestampIndex()));
            if (isStreaming) {
                if (!isLiveView) {
                    isTransferred = true;
                    return generateStreamingWindow(base, metadata, functions, specs, null, null, null, null, null, null);
                }
                final ObjList<LiveViewWindowDescription> descriptions = new ObjList<>(outputCount);
                descriptions.setPos(outputCount);
                ObjList<WindowFunction> anchorable = null;
                for (int i = 0; i < outputCount; i++) {
                    final int source = sources.getQuick(i);
                    if (source >= 0) {
                        continue;
                    }
                    final LiveViewWindowDescription description = plan.getSpecs().getQuick(-source - 1).getLiveViewDescription();
                    descriptions.setQuick(i, description);
                    final WindowFunction function = (WindowFunction) functions.getQuick(i);
                    if (function.supportsCheckpointState() || function.isCheckpointStateless()) {
                        LiveViewCheckpointFunctionCompiler.configure(function, description,
                                plan.getFunctions().getQuick(-source - 1).getOverload().getFactory().getSignature(),
                                i, inputMetadata);
                    }
                    if (description.isAnchorReset() && (description.isAnchored() || function.isCheckpointStateless())) {
                        if (anchorable == null) {
                            anchorable = new ObjList<>();
                        }
                        anchorable.add(function);
                    }
                }
                try {
                    final WindowPartitionKeys keys = frame.windowPartitionKeys.of(functionInstantiator, plan, sources, input,
                            inputMetadata, executionContext);
                    // the partition key every checkpoint-capable function shares, compiled once for every plan that names a key
                    keyProjector = LiveViewCheckpointFunctionCompiler.sharedKeyProjector(functions, descriptions, inputMetadata,
                            configuration, asm, keys);
                    rowsPlan = LiveViewCheckpointFunctionCompiler.rowsPlan(functions, descriptions, inputMetadata, keyProjector,
                            configuration, asm, keys);
                } finally {
                    frame.windowPartitionKeys.clear();
                }
                final LiveViewCheckpointRangePlan rangePlan = LiveViewCheckpointFunctionCompiler.rangePlan(functions, descriptions);
                final LiveViewWindowStatePlan windowStatePlan = LiveViewCheckpointFunctionCompiler.windowStatePlan(functions,
                        anchorable, inputMetadata);
                anchor = compileAnchor(plan, functions, anchorable, input, inputMetadata, executionContext);
                isTransferred = true;
                return generateStreamingWindow(base, metadata, functions, null, anchorable, keyProjector, rangePlan, rowsPlan,
                        windowStatePlan, anchor);
            }
            final ListColumnFilter sourceFilter = frame.listColumnFilterB;
            final ListColumnFilter copyFilter = frame.listColumnFilterA;
            sourceFilter.clear();
            copyFilter.clear();
            final IntList indexes = new IntList();
            for (int i = 0, n = sources.size(); i < n; i++) {
                final int source = sources.getQuick(i);
                if (source >= 0) {
                    copyFilter.add(i + 1);
                    sourceFilter.add(source);
                    indexes.add(source);
                } else {
                    chainTypes.add(i, windowMetadata.getQuick(i).getColumnType());
                    copyFilter.add(-i - 1);
                    sourceFilter.add(-1);
                    indexes.add(-1);
                }
            }
            isTransferred = true;
            return generateCachedWindow(base, metadata, chainMetadata, chainTypes, indexes, copyFilter, sourceFilter,
                    groups, naturalFunctions, specFunctions, specs, windowMetadata, symbolFunctions,
                    algorithm == WindowPlan.Algorithm.CACHED_LIGHT);
        } catch (Throwable th) {
            if (!isTransferred) {
                Misc.free(pendingWindow, th);
                Misc.freeObjList(partitionFunctions, th);
                Misc.freeObjList(functions, th);
                for (ObjObjHashMap.Entry<IntList, ObjList<WindowFunction>> entry : groups) {
                    Misc.freeObjList(entry.value, th);
                }
                groups.clear();
                Misc.freeObjList(naturalFunctions, th);
                Misc.free(rowsPlan, th);
                Misc.free(keyProjector, th);
                Misc.free(anchor, th);
                Misc.free(base, th);
            }
            throw th;
        }
    }

    static final class WindowPartitionKeys implements LiveViewCheckpointFunctionCompiler.PartitionKeyCompiler, Mutable {
        private SqlExecutionContext executionContext;
        private OutputSchema input;
        private RecordMetadata inputMetadata;
        private FunctionInstantiator instantiator;
        private WindowPlan plan;
        private IntList sources;

        @Override
        public void clear() {
            instantiator = null;
            executionContext = null;
            input = null;
            inputMetadata = null;
            plan = null;
            sources = null;
        }

        @Override
        public Function compile(int functionIndex, int keyIndex) throws SqlException {
            return instantiator.instantiate(plan.getSpecs().getQuick(-sources.getQuick(functionIndex) - 1).getPartitionBy().getQuick(keyIndex),
                    input, inputMetadata, executionContext);
        }

        WindowPartitionKeys of(FunctionInstantiator instantiator, WindowPlan plan, IntList sources, OutputSchema input,
                               RecordMetadata inputMetadata, SqlExecutionContext executionContext) {
            this.instantiator = instantiator;
            this.plan = plan;
            this.sources = sources;
            this.input = input;
            this.inputMetadata = inputMetadata;
            this.executionContext = executionContext;
            return this;
        }
    }
}
