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
import io.questdb.cairo.lv.BatchLiveViewWindowFactory;
import io.questdb.cairo.lv.LiveViewAnchor;
import io.questdb.cairo.lv.LiveViewCheckpointAnchorPlan;
import io.questdb.cairo.lv.LiveViewCheckpointKeyProjector;
import io.questdb.cairo.lv.LiveViewCheckpointRangePlan;
import io.questdb.cairo.lv.LiveViewCheckpointRowsPlan;
import io.questdb.cairo.lv.LiveViewCompiledPlan;
import io.questdb.cairo.lv.LiveViewWindowStatePlan;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.griffin.CharacterStore;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.GenerationFault;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.RecordComparator;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.orderby.RecordComparatorCompiler;
import io.questdb.griffin.engine.orderby.SortKeyEncoder;
import io.questdb.griffin.engine.window.CachedWindowLightRecordCursorFactory;
import io.questdb.griffin.engine.window.CachedWindowMapGroups;
import io.questdb.griffin.engine.window.CachedWindowRecordCursorFactory;
import io.questdb.griffin.engine.window.LiveViewCheckpointFunctionCompiler;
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
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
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

    private static ObjList<WindowFunction> bucketCachedFunction(
            WindowFunction function,
            WindowSpec spec,
            WindowMapSpec mapSpec,
            IntList order,
            IntList directions,
            boolean isOrderDismissed,
            ObjList<WindowFunction> specFunctions,
            ObjList<WindowMapSpec> specs,
            ObjObjHashMap<IntList, SortGroup> groups,
            @Nullable ObjList<WindowFunction> naturalFunctions
    ) {
        specFunctions.add(function);
        specs.add(mapSpec);
        if (order.size() > 0 && !isOrderDismissed) {
            if (function.getPass1ScanDirection() == WindowFunction.Pass1ScanDirection.BACKWARD) {
                for (int k = 0, n = order.size(); k < n; k++) {
                    order.setQuick(k, -order.getQuick(k));
                    directions.setQuick(k, 1 - directions.getQuick(k));
                }
            }
            SortGroup group = groups.get(order);
            if (group == null) {
                groups.put(new IntList(order), group = new SortGroup(spec.isEncoded()));
            }
            assert group.isEncoded == spec.isEncoded() : "windows of one sort group differ in key encoding";
            group.functions.add(function);
            return naturalFunctions;
        }
        if (naturalFunctions == null) {
            naturalFunctions = new ObjList<>();
        }
        naturalFunctions.add(function);
        return naturalFunctions;
    }

    private static void freeWindowGroups(ObjObjHashMap<IntList, SortGroup> groups, Throwable primary) {
        for (ObjObjHashMap.Entry<IntList, SortGroup> entry : groups) {
            Misc.freeObjList(entry.value.functions, primary);
        }
        groups.clear();
    }

    private static ObjList<CharSequence> resolveOrderBy(
            WindowSpec spec,
            OutputSchema bindSchema,
            IntList order,
            IntList directions
    ) {
        order.clear();
        directions.clear();
        final IntList columnIds = spec.getOrderByColumnIds();
        final ObjList<SortDirection> sortDirections = spec.getOrderByDirections();
        final ObjList<CharSequence> orderNames = new ObjList<>(spec.getOrderByNames().size());
        for (int k = 0, n = columnIds.size(); k < n; k++) {
            final int index = bindSchema.getColumnIndexById(columnIds.getQuick(k));
            if (index < 0) {
                throw new IllegalStateException("bound window order input has changed");
            }
            final SortDirection direction = sortDirections.getQuick(k);
            order.add(CodegenSupport.encodedSortKey(index, direction));
            directions.add(direction == SortDirection.DESCENDING
                    ? QueryModel.ORDER_DIRECTION_DESCENDING : QueryModel.ORDER_DIRECTION_ASCENDING);
            orderNames.add(Chars.toString(spec.getOrderByNames().getQuick(k)));
        }
        return orderNames;
    }

    /**
     * Consumes the base, sort groups and natural-order functions on entry, including on failure.
     */
    private RecordCursorFactory buildCachedWindow(
            GenerationFrame frame,
            RecordCursorFactory base,
            GenericRecordMetadata metadata,
            GenericRecordMetadata chainMetadata,
            @Nullable ObjList<WindowFunction> naturalFunctions,
            @Nullable ObjList<SymbolFunction> symbolFunctions,
            boolean isLight,
            boolean isRowSelecting
    ) throws SqlException {
        final IntList sources = frame.intListC;
        final ArrayColumnTypes chainTypes = frame.valueTypes;
        final ObjList<TableColumnMetadata> windowMetadata = frame.windowMetadata;
        final ListColumnFilter sourceFilter = frame.listColumnFilterB;
        final ListColumnFilter copyFilter = frame.listColumnFilterA;
        final IntList indexes;
        try {
            sourceFilter.clear();
            copyFilter.clear();
            indexes = new IntList(sources.size());
            for (int i = 0, n = sources.size(); i < n; i++) {
                final int source = sources.getQuick(i);
                if (source >= 0) {
                    copyFilter.add(i + 1);
                    sourceFilter.add(source);
                    indexes.add(source);
                } else {
                    // Slot i was seeded from chainSchema; update it to the instantiated window function's runtime type.
                    chainTypes.set(i, windowMetadata.getQuick(i).getColumnType());
                    copyFilter.add(-i - 1);
                    sourceFilter.add(-1);
                    indexes.add(-1);
                }
            }
        } catch (Throwable th) {
            freeWindowGroups(frame.windowGroups, th);
            Misc.freeObjList(naturalFunctions, th);
            Misc.free(base, th);
            throw th;
        }
        return generateCachedWindow(frame, base, metadata, chainMetadata, chainTypes, indexes, copyFilter, sourceFilter,
                frame.windowGroups, naturalFunctions, frame.windowSpecFunctions, frame.windowSpecs, windowMetadata,
                symbolFunctions, isLight, isRowSelecting);
    }

    /**
     * Lays out the window's output and cached-chain columns into the frame's scratch lists and returns the chain
     * metadata with unique internal column names.
     */
    private GenericRecordMetadata buildChainLayout(
            GenerationFrame frame,
            WindowPlan plan,
            @Nullable ProjectPlan projection,
            RecordMetadata inputMetadata
    ) {
        final OutputSchema input = plan.getChild().getOutput();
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
                            : TableColumnMetadata.passThroughOf(column, Chars.toString(name)));
                }
                if (inputPositions.getQuick(source) == i) {
                    chainMetadata.add(i, column);
                } else {
                    chainMetadata.add(i, TableColumnMetadata.passThroughOf(column,
                            Chars.toString(uniqueNames.take(column.getColumnName(), characterStore, '_'))));
                }
                if (source == inputMetadata.getTimestampIndex() && chainMetadata.getTimestampIndex() < 0) {
                    chainMetadata.setTimestampIndex(i);
                }
            } else {
                final int columnId = plan.getFunctionColumnIds().getQuick(-source - 1);
                final int index = windowOutput.getColumnIndexById(columnId);
                chainSchema.add(columnId, windowOutput.getColumnName(index), windowOutput.getColumnType(index), true);
            }
        }
        for (int i = 0, n = sources.size(); i < n; i++) {
            if (sources.getQuick(i) < 0) {
                chainMetadata.add(i, new TableColumnMetadata(
                        Chars.toString(uniqueNames.take(chainSchema.getColumnName(i), characterStore, '_')),
                        chainSchema.getColumnType(i), IndexType.NONE, 0, false, null));
            }
        }
        uniqueNames.clear();
        return chainMetadata;
    }

    /**
     * Consumes the base and functions on entry, including on failure; compiles live-view checkpoint plans and
     * anchor state when {@code isCheckpointed}.
     */
    private RecordCursorFactory buildStreamingWindow(
            GenerationFrame frame,
            WindowPlan plan,
            RecordCursorFactory base,
            GenericRecordMetadata metadata,
            ObjList<Function> functions,
            ObjList<WindowMapSpec> specs,
            boolean isCheckpointed,
            RecordMetadata inputMetadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (!isCheckpointed) {
            return generateStreamingWindow(base, metadata, functions, specs, null, null, null, null, null, null);
        }
        final int mark = frame.markResources();
        frame.own(base);
        frame.ownList(functions);
        try {
            final OutputSchema input = plan.getChild().getOutput();
            final IntList sources = frame.intListC;
            final int outputCount = metadata.getColumnCount();
            // the window of each function output and the position of its call, by output position
            final ObjList<WindowSpec> windows = new ObjList<>(outputCount);
            windows.setPos(outputCount);
            final IntList positions = new IntList(outputCount);
            positions.setPos(outputCount);
            ObjList<WindowFunction> anchorable = null;
            for (int i = 0; i < outputCount; i++) {
                final int source = sources.getQuick(i);
                if (source >= 0) {
                    continue;
                }
                final WindowSpec window = plan.getSpecs().getQuick(-source - 1);
                final FunctionExpression call = plan.getFunctions().getQuick(-source - 1);
                windows.setQuick(i, window);
                positions.setQuick(i, call.getPosition());
                final WindowFunction function = (WindowFunction) functions.getQuick(i);
                if (function.supportsCheckpointState() || function.isCheckpointStateless()) {
                    final FunctionFactory factory = call.getOverload().getFactory();
                    LiveViewCheckpointFunctionCompiler.configure(function, window, factory.getSignature(), factory.isPrefixCount(),
                            factory.isFrameEndValue(), i, inputMetadata, call.getPosition());
                }
                if (window.isAnchorReset() && (window.isAnchored() || function.isCheckpointStateless())) {
                    if (anchorable == null) {
                        anchorable = new ObjList<>();
                    }
                    anchorable.add(function);
                }
            }
            final LiveViewCheckpointKeyProjector keyProjector;
            final LiveViewCheckpointRowsPlan rowsPlan;
            try {
                final WindowPartitionKeys keys = frame.windowPartitionKeys.of(functionInstantiator, plan, sources, input,
                        inputMetadata, executionContext);
                // the partition key every checkpoint-capable function shares, compiled once for every plan that names a key
                keyProjector = frame.own(LiveViewCheckpointFunctionCompiler.sharedKeyProjector(functions, windows, input, inputMetadata,
                        configuration, asm, keys));
                rowsPlan = frame.own(LiveViewCheckpointFunctionCompiler.rowsPlan(functions, windows, input, inputMetadata, keyProjector,
                        configuration, asm, keys));
            } finally {
                frame.windowPartitionKeys.clear();
            }
            final LiveViewCheckpointRangePlan rangePlan = LiveViewCheckpointFunctionCompiler.rangePlan(functions, positions);
            final LiveViewWindowStatePlan windowStatePlan = LiveViewCheckpointFunctionCompiler.windowStatePlan(functions,
                    anchorable, inputMetadata);
            final LiveViewAnchor anchor = compileAnchor(frame, mark, plan, functions, anchorable, input, inputMetadata, executionContext);
            final IntList callColumns = executionContext.getQueryEngine() == QueryEngine.BATCH ? new IntList(frame.windowFunctionPositions) : null;
            frame.commitResources(mark);
            return callColumns != null
                    ? new BatchLiveViewWindowFactory(base, metadata, functions, callColumns, anchorable, keyProjector, rangePlan, rowsPlan,
                    windowStatePlan, anchor)
                    : generateStreamingWindow(base, metadata, functions, null, anchorable, keyProjector, rangePlan, rowsPlan,
                    windowStatePlan, anchor);
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
            throw th;
        }
    }

    /**
     * Instantiates the PARTITION BY expressions of {@code spec} into {@code partitionFunctions} (which the caller
     * owns on failure) and populates {@code keyTypes}; returns the SYMBOL-as-STRING bitset for checkpointed windows.
     */
    private @Nullable BitSet instantiatePartitionKeys(
            WindowSpec spec,
            OutputSchema bindSchema,
            RecordMetadata bindMetadata,
            boolean isCheckpointed,
            ArrayColumnTypes keyTypes,
            ObjList<Function> partitionFunctions,
            SqlExecutionContext executionContext
    ) throws SqlException {
        BitSet symbolsAsStrings = null;
        final ObjList<BoundExpression> partitionBy = spec.getPartitionBy();
        for (int k = 0, n = partitionBy.size(); k < n; k++) {
            final Function function = functionInstantiator.instantiate(partitionBy.getQuick(k), bindSchema, bindMetadata, executionContext);
            partitionFunctions.add(function);
            if (isCheckpointed && ColumnType.isSymbol(function.getType())) {
                if (symbolsAsStrings == null) {
                    symbolsAsStrings = new BitSet();
                }
                symbolsAsStrings.set(k);
                keyTypes.add(ColumnType.STRING);
            } else {
                keyTypes.add(function.getType());
            }
        }
        return symbolsAsStrings;
    }

    /**
     * Compiles the ANCHOR clause of a live view's window, which every function over the anchored window carries, or
     * returns null when no function is anchored. The anchor reads the input of the window, as its window functions do.
     * The binder has checked the anchored window, see {@code LiveViewWindowRules.validateAnchor}: it is the only one of
     * its block, and it partitions its rows by columns of its input. The frame owns the anchor from {@code mark} on once
     * this returns.
     */
    private LiveViewAnchor compileAnchor(
            GenerationFrame frame,
            int mark,
            WindowPlan plan,
            ObjList<Function> functions,
            ObjList<WindowFunction> anchorable,
            OutputSchema input,
            RecordMetadata inputMetadata,
            SqlExecutionContext executionContext
    ) throws SqlException {
        WindowSpec spec = null;
        for (int i = 0, n = plan.getSpecs().size(); i < n; i++) {
            final WindowSpec candidate = plan.getSpecs().getQuick(i);
            if (candidate.getAnchor() != null) {
                assert spec == null || spec.getAnchorPosition() == candidate.getAnchorPosition() : "two anchored windows";
                spec = candidate;
            }
        }
        if (spec == null) {
            return null;
        }
        final ObjList<BoundExpression> partitionBy = spec.getPartitionBy();
        final IntList partitionColumnIndexes = new IntList(partitionBy.size());
        for (int i = 0, n = partitionBy.size(); i < n; i++) {
            final ColumnExpression key = (ColumnExpression) partitionBy.getQuick(i);
            final int index = input.getColumnIndexById(key.getColumnId());
            assert !key.isCast() && index > -1 : "an anchor key that is not a column of the input";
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
        final Function function = frame.own(functionInstantiator.instantiate(spec.getAnchor(), input, inputMetadata, executionContext));
        assert GenerationFault.WINDOW_ANCHOR.isClear();
        return frame.adopt(mark, function, new LiveViewAnchor(Chars.toString(spec.getWindowName()), function, partitionColumnIndexes,
                isMonotone, checkpointPlan));
    }

    /**
     * Consumes the base and window functions; both representations share cached selection. A light window that
     * {@code isRowSelecting} emits only the rows its single function keeps, see {@link FilterPlan.Algorithm#WINDOW_KEEP_FLAG}.
     */
    RecordCursorFactory generateCachedWindow(
            GenerationFrame frame,
            RecordCursorFactory base,
            GenericRecordMetadata factoryMetadata,
            GenericRecordMetadata chainMetadata,
            ArrayColumnTypes chainTypes,
            IntList columnIndexes,
            ListColumnFilter listColumnFilterA,
            ListColumnFilter listColumnFilterB,
            ObjObjHashMap<IntList, SortGroup> groupedWindow,
            ObjList<WindowFunction> naturalOrderFunctions,
            ObjList<WindowFunction> cachedWindowSpecFunctions,
            ObjList<WindowMapSpec> cachedWindowMapSpecs,
            ObjList<TableColumnMetadata> deferredWindowMetadata,
            ObjList<SymbolFunction> windowSymbolFunctions,
            boolean isLight,
            boolean isRowSelecting
    ) throws SqlException {
        assert isLight || !isRowSelecting : "only the light cached window selects rows by its keep flag";
        final int mark = frame.markResources();
        frame.own(base);
        frame.ownList(naturalOrderFunctions);
        for (ObjObjHashMap.Entry<IntList, SortGroup> entry : groupedWindow) {
            frame.ownList(entry.value.functions);
        }
        try {
            final ObjList<RecordComparator> windowComparators = new ObjList<>(groupedWindow.size());
            final ObjList<ObjList<WindowFunction>> functionGroups = new ObjList<>(groupedWindow.size());
            final ObjList<IntList> keys = new ObjList<>();
            for (ObjObjHashMap.Entry<IntList, SortGroup> e : groupedWindow) {
                assert !e.value.isEncoded || SortKeyEncoder.isSupported(chainMetadata, e.key) : "encoded window sort keys do not encode";
                assert e.value.isEncoded || !isLight : "light cached window sorts by keys that do not encode";
                windowComparators.add(e.value.isEncoded ? null : recordComparatorCompiler.newInstance(chainMetadata, e.key));
                functionGroups.add(e.value.functions);
                keys.add(e.key);
            }

            // The Map subgroups the sort groups' functions form, compiled one bucket at a
            // time so a group is by construction driven by one traversal. Built into a local
            // the outer catch can free: each group owns a map, and whichever factory is built
            // below takes ownership on entry to its constructor.
            CachedWindowMapGroups cachedWindowMapGroups = null;
            if (cachedWindowMapSpecs != null) {
                // Give the groups' key projection its own snapshot of the assembled chain layout.
                final ArrayColumnTypes chainRecordTypes = new ArrayColumnTypes();
                for (int c = 0, n = chainTypes.getColumnCount(); c < n; c++) {
                    chainRecordTypes.add(chainTypes.getColumnType(c));
                }
                cachedWindowMapGroups = frame.own(CachedWindowMapGroups.of(
                        configuration,
                        asm,
                        functionGroups,
                        naturalOrderFunctions,
                        cachedWindowSpecFunctions,
                        cachedWindowMapSpecs,
                        chainRecordTypes
                ));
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
                frame.commitResources(mark);
                final CachedWindowLightRecordCursorFactory lightFactory = frame.own(new CachedWindowLightRecordCursorFactory(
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
                ));
                if (isRowSelecting) {
                    lightFactory.enableRowSelecting(lightFactory.getAllWindowFunctions().getQuick(0));
                }
                frame.commitResources(mark);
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

            frame.commitResources(mark);
            return new CachedWindowRecordCursorFactory(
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
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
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

    /**
     * Builds the window, under the column-only projection when given. A window whose keep flag the filter over it reads,
     * {@code isRowSelecting}, see {@link FilterPlan.Algorithm#WINDOW_KEEP_FLAG}, emits only the rows the flag keeps and
     * stands for the filter.
     */
    RecordCursorFactory generateWindow(GenerationFrame frame, WindowPlan window, @Nullable ProjectPlan projection, boolean isRowSelecting,
                                       SqlExecutionContext executionContext) throws SqlException {
        final RecordCursorFactory base = codeGenerator.generate(frame, window.getChild(), executionContext);
        return generateWindow(frame, window, projection, base, isRowSelecting, false, executionContext);
    }

    /**
     * Consumes the input and builds window functions against its final record layout. A column-only
     * projection, when given, orders the output; the cached chain keeps unselected inputs after it.
     */
    RecordCursorFactory generateWindow(GenerationFrame frame, WindowPlan plan, @Nullable ProjectPlan projection, RecordCursorFactory base,
                                       SqlExecutionContext executionContext, boolean incrementalOnly) throws SqlException {
        return generateWindow(frame, plan, projection, base, false, incrementalOnly, executionContext);
    }

    private RecordCursorFactory generateWindow(GenerationFrame frame, WindowPlan plan, @Nullable ProjectPlan projection, RecordCursorFactory base,
                                               boolean isRowSelecting, boolean incrementalOnly, SqlExecutionContext executionContext) throws SqlException {
        final OutputSchema input = plan.getChild().getOutput();
        final ObjObjHashMap<IntList, SortGroup> groups = frame.windowGroups;
        groups.clear();
        ObjList<Function> functions = null;
        ObjList<WindowFunction> naturalFunctions = null;
        ObjList<Function> partitionFunctions = null;
        WindowFunction pendingWindow = null;
        boolean isTransferred = false;
        try {
            final RecordMetadata inputMetadata = base.getMetadata();
            final OutputSchema output = projection == null ? plan.getOutput() : projection.getOutput();
            final int outputCount = output.getColumnCount();
            final GenericRecordMetadata chainMetadata = buildChainLayout(frame, plan, projection, inputMetadata);
            final IntList sources = frame.intListC;
            final IntList functionPositions = frame.windowFunctionPositions;
            final OutputSchema chainSchema = frame.schema;
            final ObjList<TableColumnMetadata> outputColumns = frame.windowOutputColumns;
            final ArrayColumnTypes keyTypes = frame.keyTypes;
            final ArrayColumnTypes chainTypes = frame.valueTypes;
            final IntList order = frame.intListA;
            final IntList directions = frame.intListB;
            final ObjList<WindowMapSpec> specs = frame.windowSpecs;
            final ObjList<WindowFunction> specFunctions = frame.windowSpecFunctions;
            final ObjList<TableColumnMetadata> windowMetadata = frame.windowMetadata;
            // the binder binds every window of a live view checkpointed
            final boolean isCheckpointed = plan.getSpecs().getQuick(0).isCheckpointed();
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
                final ObjList<CharSequence> orderNames = resolveOrderBy(spec, bindSchema, order, directions);
                final boolean isOrderDismissed = spec.isOrderDelivered();
                keyTypes.clear();
                BitSet symbolsAsStrings = null;
                if (spec.getPartitionBy().size() > 0) {
                    partitionFunctions = new ObjList<>(spec.getPartitionBy().size());
                    symbolsAsStrings = instantiatePartitionKeys(spec, bindSchema, bindMetadata, isCheckpointed, keyTypes,
                            partitionFunctions, executionContext);
                }
                final VirtualRecord partitionRecord = partitionFunctions == null ? null : new VirtualRecord(partitionFunctions);
                final RecordSink partitionSink = partitionRecord == null ? null
                        : CodegenSupport.wholeRowSink(configuration, asm, entityColumnFilter, keyTypes, symbolsAsStrings);
                final WindowMapSpec mapSpec;
                try {
                    FunctionInstantiator.configureWindowContext(executionContext, spec, partitionRecord, partitionSink, keyTypes,
                            isOrderDismissed ? PhysicalProperties.scanDirection(plan.getChild()).factoryDirection()
                                    : RecordCursorFactory.SCAN_DIRECTION_OTHER,
                            bindMetadata.getTimestampIndex(), inputMetadata.getTimestampType());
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
                    naturalFunctions = bucketCachedFunction(function, spec, mapSpec, order, directions, isOrderDismissed,
                            specFunctions, specs, groups, naturalFunctions);
                    pendingWindow = null;
                }
                if (order.size() > 0) {
                    function.initRecordComparator(asm, recordComparatorCompiler, frame.listColumnFilterA, bindMetadata, chainTypes, order,
                            spec.getOrderByPositions(), orderNames, directions);
                }
                function.setColumnIndex(outputIndex);
                final TableColumnMetadata column = TableColumnMetadata.ofFunction(Chars.toString(output.getColumnName(outputIndex)), function);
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
                    : LogicalPlans.projectedTimestampIndex(projection, inputMetadata.getTimestampIndex()));
            if (!isStreaming && incrementalOnly) {
                throw LiveViewCompiledPlan.nonIncrementalWindow(executionContext.getLiveViewCompilePosition());
            }
            isTransferred = true;
            if (isStreaming) {
                return buildStreamingWindow(frame, plan, base, metadata, functions, specs, isCheckpointed, inputMetadata, executionContext);
            }
            return buildCachedWindow(frame, base, metadata, chainMetadata, naturalFunctions, symbolFunctions,
                    algorithm == WindowPlan.Algorithm.CACHED_LIGHT, isRowSelecting);
        } catch (Throwable th) {
            if (!isTransferred) {
                Misc.free(pendingWindow, th);
                Misc.freeObjList(partitionFunctions, th);
                Misc.freeObjList(functions, th);
                freeWindowGroups(groups, th);
                Misc.freeObjList(naturalFunctions, th);
                Misc.free(base, th);
            }
            throw th;
        } finally {
            frame.windowSpecs.clear();
            frame.windowSpecFunctions.clear();
            frame.windowMetadata.clear();
            frame.windowOutputColumns.clear();
        }
    }

    /**
     * The window functions the cached window evaluates over one sort of its rows, by the keys the group's map key
     * lists, and whether that sort compares encoded keys, as operator planning records for their windows, see
     * {@link WindowSpec#isEncoded}.
     */
    static final class SortGroup {
        final ObjList<WindowFunction> functions = new ObjList<>();
        final boolean isEncoded;

        SortGroup(boolean isEncoded) {
            this.isEncoded = isEncoded;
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
