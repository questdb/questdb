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

import io.questdb.ParanoiaState;
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SingleSymbolFilter;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.functions.groupby.InterpolationGroupByFunction;
import io.questdb.griffin.engine.groupby.FillValueSymbolTable;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.griffin.engine.groupby.MapSymbolColumn;
import io.questdb.griffin.engine.groupby.SampleByFillNoneNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.groupby.SampleByFillNoneRecordCursorFactory;
import io.questdb.griffin.engine.groupby.SampleByFillRecordCursorFactory;
import io.questdb.griffin.engine.groupby.SampleByFillValueNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.groupby.SampleByFirstLastRecordCursorFactory;
import io.questdb.griffin.engine.groupby.SampleByInterpolateRecordCursorFactory;
import io.questdb.griffin.engine.groupby.SampleByUtcBoundFunction;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.griffin.engine.groupby.TimestampSamplerFactory;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FillMode;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Transient;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.DateLocaleFactory;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import static io.questdb.cairo.ColumnType.*;

/**
 * Builds SAMPLE BY factories and the FILL stage that completes their missing buckets.
 */
final class SampleByFactoryGenerator {
    private final AggregateFactoryGenerator aggregateGenerator;
    private final BytecodeAssembler asm;
    private final SqlCodeGenerator codeGenerator;
    private final CairoConfiguration configuration;
    private final EntityColumnFilter entityColumnFilter;
    private final FunctionInstantiator functionInstantiator;
    private final SortFactoryGenerator sortGenerator;

    SampleByFactoryGenerator(
            CairoConfiguration configuration,
            SqlCodeGenerator codeGenerator,
            FunctionInstantiator functionInstantiator,
            BytecodeAssembler asm,
            EntityColumnFilter entityColumnFilter,
            SortFactoryGenerator sortGenerator,
            AggregateFactoryGenerator aggregateGenerator
    ) {
        this.configuration = configuration;
        this.aggregateGenerator = aggregateGenerator;
        this.codeGenerator = codeGenerator;
        this.functionInstantiator = functionInstantiator;
        this.asm = asm;
        this.entityColumnFilter = entityColumnFilter;
        this.sortGenerator = sortGenerator;
    }

    private static void addSampleByKeyMetadata(
            SampleByPlan plan,
            OutputSchema input,
            OutputSchema output,
            RecordMetadata baseMetadata,
            ObjList<BoundExpression> keys,
            GenericRecordMetadata metadata,
            @Nullable IntList firstLastIndexes,
            @Nullable IntList firstLastKinds,
            @Nullable IntList firstLastPositions
    ) {
        for (int i = 0, n = keys.size(); i < n; i++) {
            final ColumnExpression column = (ColumnExpression) keys.getQuick(i);
            final int index = input.getColumnIndexById(column.getColumnId());
            final boolean isBucket = column.getColumnId() == plan.getTimestampColumnId();
            if (isBucket) {
                metadata.setTimestampIndex(i);
            }
            final String name = Chars.toString(output.getColumnName(i));
            final TableColumnMetadata source = baseMetadata.getColumnMetadata(index);
            // The bucket timestamp is computed, so it keeps the default PARQUET(...) setting of its type.
            metadata.add(isBucket
                    ? new TableColumnMetadata(name, source.getColumnType(), source.getIndexType(), source.getIndexValueBlockCapacity(),
                    source.isSymbolTableStatic(), source.getMetadata())
                    : TableColumnMetadata.passThroughOf(source, name));
            if (firstLastIndexes != null) {
                firstLastIndexes.add(index);
                firstLastKinds.add(SampleByFirstLastRecordCursorFactory.KEY);
                firstLastPositions.add(column.getPosition());
            }
        }
    }

    private static void assignUndefinedType(Function func, int type, SqlExecutionContext context) throws SqlException {
        if (isUndefined(func.getType())) {
            func.assignType(type, context.getBindVariableService());
        }
    }

    @NotNull
    private static ObjList<Function> createSampleByFillPlaceholders(
            ObjList<GroupByFunction> groupByFunctions,
            ObjList<Function> recordFunctions,
            @NotNull @Transient ObjList<FillMode> fillModes,
            ObjList<Function> fillConstants
    ) {
        final ObjList<Function> placeholderFunctions = new ObjList<>();
        int fillIndex = 0;
        final int fillValueCount = fillModes.size();
        for (int i = 0, n = recordFunctions.size(); i < n; i++) {
            Function function = recordFunctions.getQuick(i);
            if (function instanceof GroupByFunction groupByFunction) {
                assert fillIndex < fillValueCount;
                final FillMode fillMode = fillModes.getQuick(fillIndex++);
                if (fillMode == FillMode.NULL) {
                    final Function placeholder = GroupByUtils.nullFillConstant(groupByFunction.getType());
                    assert placeholder != null;
                    placeholderFunctions.add(placeholder);
                } else if (fillMode == FillMode.PREV) {
                    placeholderFunctions.add(groupByFunction);
                } else if (fillMode == FillMode.LINEAR) {
                    GroupByFunction interpolation = InterpolationGroupByFunction.newInstance(groupByFunction);
                    placeholderFunctions.add(interpolation);
                    groupByFunctions.set(fillIndex - 1, interpolation);
                    recordFunctions.set(i, interpolation);
                } else {
                    placeholderFunctions.add(fillConstants.getQuick(fillIndex - 1));
                }
            } else {
                placeholderFunctions.add(function);
            }
        }
        return placeholderFunctions;
    }

    private static Function wrapSymbolFillConstant(Function fill) {
        if (fill.isNullConstant()) {
            return fill;
        }
        try {
            return FillValueSymbolTable.newFillConstant(fill.getSymbol(null));
        } finally {
            Misc.free(fill);
        }
    }

    /**
     * Consumes the input and all function lists/parameters, including on failure.
     */
    private RecordCursorFactory generateFillFactory(
            GenerationFrame frame,
            FillPlan fill,
            RecordCursorFactory groupByFactory,
            int timestampIndex,
            int timestampType,
            long samplingInterval,
            char samplingIntervalUnit,
            TimestampSampler timestampSampler,
            IntList fillModes,
            ObjList<Function> constantFills,
            ObjList<Function> fillValues,
            Function fillFromFunc,
            Function fillToFunc,
            int fillToPosition,
            Function offsetFunc,
            int offsetFuncPos,
            Function tzFunc,
            int tzFuncPos
    ) throws SqlException {
        final int mark = frame.markResources();
        frame.own(groupByFactory);
        frame.own(fillToFunc);
        frame.own(fillFromFunc);
        frame.own(offsetFunc);
        frame.own(tzFunc);
        frame.ownList(constantFills);
        frame.ownList(fillValues);
        try {
            final FillPlan.Algorithm algorithm = fill.getAlgorithm();
            if (algorithm == null) {
                throw new IllegalStateException("fill algorithm is not planned");
            }
            final RecordMetadata groupByMetadata = groupByFactory.getMetadata();
            final int columnCount = groupByMetadata.getColumnCount();
            // A SAMPLE BY cursor that keeps its latest rows readable serves the fill
            // its keys and PREV values directly.
            final boolean isSampleBySource = algorithm == FillPlan.Algorithm.SAMPLE_BY_ROWS;
            final IntList keyColIndices = new IntList();
            for (int col = 0; col < columnCount; col++) {
                if (fillModes.getQuick(col) == SampleByFillRecordCursorFactory.FILL_KEY) {
                    keyColIndices.add(col);
                }
            }

            // SYMBOL columns are stored as INT in the keysMap.
            final ArrayColumnTypes mapKeyTypes = frame.keyTypes;
            mapKeyTypes.clear();
            for (int i = 0, n = keyColIndices.size(); i < n; i++) {
                int col = keyColIndices.getQuick(i);
                int colType = groupByMetadata.getColumnType(col);
                if (ColumnType.tagOf(colType) == ColumnType.SYMBOL) {
                    mapKeyTypes.add(ColumnType.INT);
                } else {
                    mapKeyTypes.add(colType);
                }
            }

            // populateMapValueTypes owns the fixed-width value header layout so
            // slot indices stay in sync with the cursor's constants.
            final ArrayColumnTypes mapValueTypes = frame.valueTypes;
            mapValueTypes.clear();
            SampleByFillRecordCursorFactory.populateMapValueTypes(mapValueTypes);

            // Cached prev-value slots, allocated per unique non-key FILL_PREV
            // source col with slot-eligible type:
            // - fixedPrevSrcCols[i]  = source col index for slot i
            // - fixedPrevTypeTags[i] = source type tag (SYMBOL kept as SYMBOL so
            //                          the cursor resolves via getSymbolTable)
            // - prevValueSlot[outputCol] = slot index, or -1 if ineligible
            // - isPrevRecordRequired = some FILL_PREV col still needs prevRecord
            //                          positioned via recordAt (variable-width
            //                          or multi-slot wide types).
            final IntList fixedPrevSrcCols = new IntList();
            final IntList fixedPrevTypeTags = new IntList();
            final IntList prevValueSlot = new IntList(columnCount);
            for (int col = 0; col < columnCount; col++) {
                prevValueSlot.add(-1);
            }
            boolean isPrevRecordRequired = false;
            // Cached fixed-size PREV slots live in the keysMap value section for
            // keyed queries and in a single SimpleMapValue for non-keyed queries
            // (allocated by the cursor when keysMap is null). The slot layout is
            // identical across both cases, so the cursor reads through a uniform
            // Record-typed prevCacheRecord regardless of mode.
            for (int col = 0; col < columnCount; col++) {
                int mode = fillModes.getQuick(col);
                if (mode != SampleByFillRecordCursorFactory.FILL_PREV_SELF && mode < 0) {
                    continue;
                }
                int srcCol = (mode == SampleByFillRecordCursorFactory.FILL_PREV_SELF) ? col : mode;
                // Source is a key column -- read goes through keysMapRecord directly.
                if (fillModes.getQuick(srcCol) == SampleByFillRecordCursorFactory.FILL_KEY) {
                    continue;
                }
                int srcType = groupByMetadata.getColumnType(srcCol);
                int srcTag = ColumnType.tagOf(srcType);
                // Multi-slot wide types and variable-width fall back to recordAt; a
                // SAMPLE BY source serves every PREV value from its own rows.
                if (isSampleBySource || !PlanToFactoryRules.isPrevSlotEligible(srcTag)) {
                    isPrevRecordRequired = true;
                    continue;
                }
                // Deduplicate slots per source col.
                int slot = -1;
                for (int j = 0, n = fixedPrevSrcCols.size(); j < n; j++) {
                    if (fixedPrevSrcCols.getQuick(j) == srcCol) {
                        slot = mapValueTypes.getColumnCount() - fixedPrevSrcCols.size() + j;
                        break;
                    }
                }
                if (slot < 0) {
                    slot = mapValueTypes.getColumnCount();
                    fixedPrevSrcCols.add(srcCol);
                    fixedPrevTypeTags.add(srcTag);
                    mapValueTypes.add(srcTag == ColumnType.SYMBOL ? ColumnType.INT : srcType);
                }
                prevValueSlot.setQuick(col, slot);
            }

            RecordSink keySink = null;
            if (keyColIndices.size() > 0 && !isSampleBySource) {
                final ListColumnFilter keyColFilter = frame.listColumnFilterB;
                keyColFilter.clear();
                for (int i = 0, n = keyColIndices.size(); i < n; i++) {
                    keyColFilter.add(keyColIndices.getQuick(i) + 1); // 1-based
                }
                keySink = RecordSinkFactory.getInstance(
                        configuration, asm, groupByMetadata, keyColFilter
                );
            }

            // Maps every map column (values then keys) to the base SYMBOL col it
            // resolves against, or -1 if not a SYMBOL. Header slots and non-SYMBOL
            // slots are -1; SYMBOL prev-value slots and SYMBOL key columns carry
            // the source col index so MapRecord resolves via the right base column.
            final IntList symbolTableColIndices = new IntList();
            if (isSampleBySource) {
                // Gap rows read the source row at the output positions.
                for (int col = 0; col < columnCount; col++) {
                    symbolTableColIndices.add(ColumnType.tagOf(groupByMetadata.getColumnType(col)) == ColumnType.SYMBOL ? col : -1);
                }
            } else {
                for (int i = 0, n = mapValueTypes.getColumnCount() - fixedPrevSrcCols.size(); i < n; i++) {
                    symbolTableColIndices.add(-1); // header slots (KEY_INDEX, HAS_PREV, PREV_ROWID)
                }
                for (int i = 0, n = fixedPrevSrcCols.size(); i < n; i++) {
                    if (fixedPrevTypeTags.getQuick(i) == ColumnType.SYMBOL) {
                        symbolTableColIndices.add(fixedPrevSrcCols.getQuick(i));
                    } else {
                        symbolTableColIndices.add(-1);
                    }
                }
                for (int i = 0, n = keyColIndices.size(); i < n; i++) {
                    int col = keyColIndices.getQuick(i);
                    if (ColumnType.tagOf(groupByMetadata.getColumnType(col)) == ColumnType.SYMBOL) {
                        symbolTableColIndices.add(col);
                    } else {
                        symbolTableColIndices.add(-1);
                    }
                }
            }

            // The fill cursor requires input sorted by timestamp, and a hash group-by
            // factory emits buckets in hash order, so sort here, by row id or by copies
            // of the rows, by encoded keys or not, as the plan records.
            if (algorithm == FillPlan.Algorithm.SORTED) {
                final RecordMetadata sortMetadata = groupByFactory.getMetadata();
                final ListColumnFilter sortKeys = CodegenSupport.fillSingleSortKey(
                        frame.listColumnFilterA, timestampIndex, SortDirection.ASCENDING
                );
                frame.untrack(mark, groupByFactory);
                groupByFactory = frame.own(sortGenerator.generateSort(sortMetadata, groupByFactory, sortKeys, fill.getSortAlgorithm(), fill.isSortEncoded(),
                        configuration.getSqlSortValueMaxBytes()));
            }

            // A keyed fill copies the rows of an input without random access as it finds its keys.
            if (ParanoiaState.PLAN_PARANOIA_MODE && isPrevRecordRequired && !isSampleBySource && keyColIndices.size() == 0
                    && !groupByFactory.recordCursorSupportsRandomAccess()) {
                throw new AssertionError("fill re-reads rows of a base without random access");
            }
            final RecordMetadata sourceMetadata = groupByFactory.getMetadata();
            final GenericRecordMetadata fillMetadata = new GenericRecordMetadata();
            for (int col = 0; col < columnCount; col++) {
                final TableColumnMetadata colMeta = sourceMetadata.getColumnMetadata(col);
                if (fillModes.getQuick(col) == SampleByFillRecordCursorFactory.FILL_CONSTANT
                        && ColumnType.isSymbol(colMeta.getColumnType())
                        && colMeta.isSymbolTableStatic()) {
                    final Function f = constantFills.getQuick(col);
                    if (f != null && !f.isNullConstant()) {
                        fillMetadata.add(TableColumnMetadata.passThroughOf(
                                colMeta, colMeta.getColumnName(), colMeta.getColumnType(), false
                        ));
                        continue;
                    }
                }
                fillMetadata.add(colMeta);
            }
            fillMetadata.setTimestampIndex(timestampIndex);

            // Transferred slots were nulled in the per-column branch; this frees
            // any residual non-transferred fill functions. Detach each slot before
            // close so the outer rollback cannot retry a function whose close throws.
            frame.untrack(mark, fillValues);
            final Throwable cleanupFailure = Misc.freeObjListBestEffort(null, fillValues);
            CairoException.rethrowCleanupFailure(cleanupFailure);
            frame.commitResources(mark);
            return new SampleByFillRecordCursorFactory(
                    asm,
                    configuration,
                    fillMetadata,
                    groupByFactory,
                    fillFromFunc,
                    fillToFunc,
                    fillToPosition,
                    samplingInterval,
                    samplingIntervalUnit,
                    timestampSampler,
                    fillModes,
                    constantFills,
                    timestampIndex,
                    timestampType,
                    keySink,
                    mapKeyTypes,
                    mapValueTypes,
                    keyColIndices,
                    symbolTableColIndices,
                    offsetFunc,
                    offsetFuncPos,
                    tzFunc,
                    tzFuncPos,
                    fixedPrevSrcCols,
                    fixedPrevTypeTags,
                    prevValueSlot,
                    isPrevRecordRequired,
                    isSampleBySource
            );
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
            throw th;
        }
    }

    /**
     * Consumes the base, assembled functions and temporal parameters, including on failure.
     */
    private RecordCursorFactory generateSampleByFactory(
            GenerationFrame frame,
            SampleByPlan.Algorithm algorithm,
            RecordCursorFactory base,
            GenericRecordMetadata projectionMetadata,
            TimestampSampler timestampSampler,
            char samplingIntervalUnit,
            ObjList<GroupByFunction> groupByFunctions,
            ObjList<Function> recordFunctions,
            int timestampIndex,
            int timestampType,
            ObjList<FillMode> fillModes,
            ObjList<Function> fillConstants,
            IntList groupByFunctionPositions,
            Function timezoneNameFunc,
            int timezoneNameFuncPos,
            Function offsetFunc,
            int offsetFuncPos,
            Function sampleFromFunc,
            int sampleFromFuncPos,
            Function sampleToFunc,
            int sampleToFuncPos,
            boolean isPreAggregated
    ) throws SqlException {
        final int mark = frame.markResources();
        frame.own(sampleToFunc);
        frame.own(sampleFromFunc);
        frame.own(offsetFunc);
        frame.own(timezoneNameFunc);
        frame.own(base);
        frame.ownList(fillConstants);
        frame.ownList(recordFunctions);
        try {
            if (algorithm == null) {
                throw new IllegalStateException("SAMPLE BY algorithm is not planned");
            }
            assert algorithm != SampleByPlan.Algorithm.FIRST_LAST_INDEX;
            final ArrayColumnTypes keyTypes = frame.keyTypes;
            final ArrayColumnTypes valueTypes = frame.valueTypes;
            final int fillCount = fillModes.size();
            if (algorithm == SampleByPlan.Algorithm.INTERPOLATE) {
                assert fillConstants == null;
                frame.commitResources(mark);
                return new SampleByInterpolateRecordCursorFactory(
                        asm,
                        configuration,
                        base,
                        projectionMetadata,
                        groupByFunctions,
                        recordFunctions,
                        timestampSampler,
                        samplingIntervalUnit,
                        frame.listColumnFilterA,
                        keyTypes,
                        valueTypes,
                        entityColumnFilter,
                        groupByFunctionPositions,
                        timestampIndex,
                        timestampType,
                        timezoneNameFunc,
                        timezoneNameFuncPos,
                        offsetFunc,
                        offsetFuncPos,
                        sampleFromFunc,
                        sampleToFunc,
                        isPreAggregated
                );
            }
            if (algorithm == SampleByPlan.Algorithm.FILL_NONE) {
                assert fillConstants == null;
                if (keyTypes.getColumnCount() == 0) {
                    final int valueCount = valueTypes.getColumnCount();
                    frame.commitResources(mark);
                    return new SampleByFillNoneNotKeyedRecordCursorFactory(
                            asm,
                            configuration,
                            base,
                            timestampSampler,
                            projectionMetadata,
                            groupByFunctions,
                            recordFunctions,
                            valueCount,
                            timestampIndex,
                            timestampType,
                            timezoneNameFunc,
                            timezoneNameFuncPos,
                            offsetFunc,
                            offsetFuncPos,
                            sampleFromFunc,
                            sampleFromFuncPos,
                            sampleToFunc,
                            sampleToFuncPos,
                            samplingIntervalUnit
                    );
                }

                frame.commitResources(mark);
                return new SampleByFillNoneRecordCursorFactory(
                        asm,
                        configuration,
                        base,
                        projectionMetadata,
                        groupByFunctions,
                        recordFunctions,
                        timestampSampler,
                        frame.listColumnFilterA,
                        keyTypes,
                        valueTypes,
                        timestampIndex,
                        timestampType,
                        timezoneNameFunc,
                        timezoneNameFuncPos,
                        offsetFunc,
                        offsetFuncPos,
                        sampleFromFunc,
                        sampleFromFuncPos,
                        sampleToFunc,
                        sampleToFuncPos,
                        samplingIntervalUnit
                );
            }

            assert fillCount > 0 && keyTypes.getColumnCount() == 0;
            final ObjList<Function> placeholders = createSampleByFillPlaceholders(
                    groupByFunctions, recordFunctions, fillModes, fillConstants
            );

            final int valueCount = valueTypes.getColumnCount();
            frame.commitResources(mark);
            return new SampleByFillValueNotKeyedRecordCursorFactory(
                    asm,
                    configuration,
                    base,
                    timestampSampler,
                    placeholders,
                    fillConstants,
                    projectionMetadata,
                    groupByFunctions,
                    recordFunctions,
                    valueCount,
                    timestampIndex,
                    timestampType,
                    timezoneNameFunc,
                    timezoneNameFuncPos,
                    offsetFunc,
                    offsetFuncPos,
                    sampleFromFunc,
                    sampleFromFuncPos,
                    sampleToFunc,
                    sampleToFuncPos,
                    samplingIntervalUnit
            );
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
            throw th;
        }
    }

    /**
     * Consumes the function on entry, including on failure: a constant bound in a constant timezone converts now,
     * any other bound converts once it and the timezone have their per-execution values.
     */
    private Function toSampleByUtc(
            Function function,
            SampleByPlan plan,
            OutputSchema input,
            RecordMetadata metadata,
            Function timezone,
            TimestampDriver driver,
            int timestampType,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (function == driver.getTimestampConstantNull()) {
            return function;
        }
        Function zone = null;
        try {
            if (function.isConstant() && timezone.isConstant()) {
                final CharSequence zoneName = timezone.getStrA(null);
                final long timestamp = driver.from(function.getTimestamp(null), ColumnType.getTimestampType(function.getType()));
                if (zoneName == null || timestamp == Numbers.LONG_NULL) {
                    return function;
                }
                final long utc = driver.toUTC(timestamp, driver.getTimezoneRules(DateLocaleFactory.EN_LOCALE, zoneName));
                final Function converted = TimestampConstant.newInstance(utc, timestampType);
                final Function original = function;
                function = null;
                Misc.free(original);
                return converted;
            }
            zone = functionInstantiator.instantiate(plan.getTimezone(), input, metadata, executionContext);
            assignUndefinedType(zone, STRING, executionContext);
            final Function result = new SampleByUtcBoundFunction(function, zone, plan.getTimezonePosition(), timestampType);
            function = null;
            zone = null;
            return result;
        } catch (Throwable th) {
            Misc.free(zone, th);
            Misc.free(function, th);
            throw th;
        }
    }

    /**
     * Consumes the aggregate input on entry, including on failure.
     */
    RecordCursorFactory generateFill(
            GenerationFrame frame,
            FillPlan plan,
            OutputSchema input,
            RecordCursorFactory groupByFactory,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final int mark = frame.markResources();
        frame.own(groupByFactory);
        try {
            final RecordMetadata metadata = groupByFactory.getMetadata();
            final int entryCount = plan.getTargetColumnIds().size();
            final ObjList<Function> values = frame.ownList(frame.functions);
            values.clear();
            values.setPos(entryCount);
            for (int i = 0; i < entryCount; i++) {
                if (plan.getModes().getQuick(i) == FillMode.VALUE) {
                    Function fillValue = functionInstantiator.instantiate(
                            plan.getValues().getQuick(i), input, metadata, executionContext
                    );
                    final int targetIndex = input.getColumnIndexById(plan.getTargetColumnIds().getQuick(i));
                    if (ColumnType.isSymbol(metadata.getColumnType(targetIndex))) {
                        fillValue = wrapSymbolFillConstant(fillValue);
                    }
                    values.setQuick(i, fillValue);
                }
            }
            final int timestampIndex = input.getColumnIndexById(plan.getTimestampColumnId());
            final int timestampType = metadata.getColumnType(timestampIndex);
            final TimestampDriver driver = getTimestampDriver(timestampType);
            final Function from = frame.own(plan.getFrom() == null ? driver.getTimestampConstantNull()
                    : functionInstantiator.instantiate(plan.getFrom(), input, metadata, executionContext));
            assignUndefinedType(from, timestampType, executionContext);
            final Function to = frame.own(plan.getTo() == null ? driver.getTimestampConstantNull()
                    : functionInstantiator.instantiate(plan.getTo(), input, metadata, executionContext));
            assignUndefinedType(to, timestampType, executionContext);
            final TimestampSampler sampler = TimestampSamplerFactory.getInstance(driver, plan.getStride(), plan.getPeriodUnit(), plan.getPeriodUnitPosition());
            Function timezone = null;
            if (plan.getTimezone() != null) {
                timezone = frame.own(functionInstantiator.instantiate(plan.getTimezone(), input, metadata, executionContext));
                assignUndefinedType(timezone, STRING, executionContext);
            }
            final Function offset = frame.own(plan.getOffset() == null ? StrConstant.NULL
                    : functionInstantiator.instantiate(plan.getOffset(), input, metadata, executionContext));
            assignUndefinedType(offset, STRING, executionContext);

            final int columnCount = metadata.getColumnCount();
            final int keyCount = ((GroupingPlan) LogicalPlans.skipFilters(plan.getChild())).getGroupingExpressions().size();
            final IntList columnToEntry = frame.intListC;
            columnToEntry.setAll(columnCount, -1);
            for (int i = 0; i < entryCount; i++) {
                columnToEntry.setQuick(input.getColumnIndexById(plan.getTargetColumnIds().getQuick(i)), i);
            }
            final IntList modes = new IntList(columnCount);
            final ObjList<Function> constants = frame.ownList(new ObjList<>(columnCount));
            for (int col = 0; col < columnCount; col++) {
                final int entry = columnToEntry.getQuick(col);
                if (col == timestampIndex) {
                    modes.add(SampleByFillRecordCursorFactory.FILL_CONSTANT);
                    constants.add(NullConstant.NULL);
                } else if (col < keyCount) {
                    modes.add(SampleByFillRecordCursorFactory.FILL_KEY);
                    constants.add(NullConstant.NULL);
                } else {
                    switch (plan.getModes().getQuick(entry)) {
                        case KEY -> {
                            modes.add(SampleByFillRecordCursorFactory.FILL_KEY);
                            constants.add(NullConstant.NULL);
                        }
                        case NULL -> {
                            modes.add(SampleByFillRecordCursorFactory.FILL_CONSTANT);
                            constants.add(NullConstant.NULL);
                        }
                        case PREV -> {
                            modes.add(SampleByFillRecordCursorFactory.FILL_PREV_SELF);
                            constants.add(NullConstant.NULL);
                        }
                        case PREV_COLUMN -> {
                            final int sourceIndex = input.getColumnIndexById(plan.getSourceColumnIds().getQuick(entry));
                            assert sourceIndex >= 0 && sourceIndex != col && sourceIndex != timestampIndex;
                            modes.add(sourceIndex);
                            constants.add(NullConstant.NULL);
                        }
                        case VALUE -> {
                            modes.add(SampleByFillRecordCursorFactory.FILL_CONSTANT);
                            constants.add(values.getQuick(entry));
                            values.setQuick(entry, null);
                        }
                        default -> throw new IllegalArgumentException("invalid fill mode");
                    }
                }
            }
            final long stride = plan.getStride();
            final char periodUnit = plan.getPeriodUnit();
            final int toPosition = plan.getToPosition();
            final int offsetPosition = plan.getOffsetPosition();
            final int timezonePosition = plan.getTimezonePosition();
            frame.commitResources(mark);
            return generateFillFactory(frame, plan, groupByFactory, timestampIndex, timestampType, stride, periodUnit, sampler,
                    modes, constants, values, from, to, toPosition, offset, offsetPosition, timezone, timezonePosition);
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
            throw th;
        }
    }

    RecordCursorFactory generateSampleBy(GenerationFrame frame, SampleByPlan sample, SqlExecutionContext executionContext) throws SqlException {
        if (sample.getPreAggregation() != null && sample.getPreAggregation().isFilterStolen()) {
            final PreparedFilter prepared = frame.pushPreparedFilter();
            Throwable primary = null;
            try {
                final RecordCursorFactory leaf = codeGenerator.generateSource(frame, PlanToFactoryRules.sampleByBase(sample), prepared, executionContext);
                return generateSampleBy(frame, sample, leaf, prepared, executionContext);
            } catch (Throwable th) {
                primary = th;
                throw th;
            } finally {
                frame.popPreparedFilter(primary);
            }
        }
        final RecordCursorFactory base = codeGenerator.generate(frame, PlanToFactoryRules.sampleByBase(sample), executionContext);
        return generateSampleBy(frame, sample, base, null, executionContext);
    }

    /**
     * Consumes the input factory on entry, including on failure.
     */
    @NotNull
    RecordCursorFactory generateSampleBy(
            GenerationFrame frame,
            SampleByPlan plan,
            RecordCursorFactory base,
            @Nullable PreparedFilter stolenFilter,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (plan.getAlgorithm() == SampleByPlan.Algorithm.STREAM_GROUP_BY) {
            return aggregateGenerator.generateStreamSampleBy(frame, plan, base, stolenFilter, executionContext);
        }
        final int mark = frame.markResources();
        frame.own(base);
        try {
            final OutputSchema input = plan.getChild().getOutput();
            final RecordMetadata baseMetadata = base.getMetadata();
            final Function timezone = frame.own(plan.getTimezone() == null ? StrConstant.NULL
                    : functionInstantiator.instantiate(plan.getTimezone(), input, baseMetadata, executionContext));
            assignUndefinedType(timezone, STRING, executionContext);
            final Function offset = frame.own(plan.getOffset() == null ? StrConstant.NULL
                    : functionInstantiator.instantiate(plan.getOffset(), input, baseMetadata, executionContext));
            assignUndefinedType(offset, STRING, executionContext);
            final int timestampIndex = plan.isTimestampRequired()
                    ? baseMetadata.getTimestampIndex() : input.getColumnIndexById(plan.getTimestampColumnId());
            final int timestampType = baseMetadata.getColumnType(timestampIndex);
            final TimestampDriver driver = getTimestampDriver(timestampType);
            Function from = frame.own(plan.getFrom() == null ? driver.getTimestampConstantNull()
                    : functionInstantiator.instantiate(plan.getFrom(), input, baseMetadata, executionContext));
            assignUndefinedType(from, timestampType, executionContext);
            Function to = frame.own(plan.getTo() == null ? driver.getTimestampConstantNull()
                    : functionInstantiator.instantiate(plan.getTo(), input, baseMetadata, executionContext));
            assignUndefinedType(to, timestampType, executionContext);
            if (plan.getAlgorithm() != SampleByPlan.Algorithm.INTERPOLATE && plan.getTimezone() != null && CommonUtils.isSubDayUnit(plan.getPeriodUnit())) {
                frame.untrack(mark, from);
                from = frame.own(toSampleByUtc(from, plan, input, baseMetadata, timezone, driver, timestampType, executionContext));
                frame.untrack(mark, to);
                to = frame.own(toSampleByUtc(to, plan, input, baseMetadata, timezone, driver, timestampType, executionContext));
            }
            final TimestampSampler sampler = TimestampSamplerFactory.getInstance(driver, plan.getStride(), plan.getPeriodUnit(), plan.getPeriodUnitPosition());

            final ObjList<BoundExpression> keys = plan.getGroupingExpressions();
            final ObjList<FunctionExpression> calls = plan.getAggregates();
            final OutputSchema output = plan.getOutput();
            if (plan.getAlgorithm() == SampleByPlan.Algorithm.FIRST_LAST_INDEX) {
                assert plan.getPreAggregation() == null;
                assert plan.getFillModes().size() == 0;
                final GenericRecordMetadata metadata = new GenericRecordMetadata();
                final IntList firstLastIndexes = frame.sampleByFirstLastIndexes;
                final IntList firstLastKinds = frame.sampleByFirstLastKinds;
                final IntList firstLastPositions = frame.sampleByFirstLastPositions;
                firstLastIndexes.clear();
                firstLastKinds.clear();
                firstLastPositions.clear();
                addSampleByKeyMetadata(plan, input, output, baseMetadata, keys, metadata, firstLastIndexes, firstLastKinds, firstLastPositions);
                for (int i = 0, n = calls.size(); i < n; i++) {
                    final FunctionExpression call = calls.getQuick(i);
                    final ColumnExpression column = (ColumnExpression) call.argumentAt(0);
                    final int columnIndex = keys.size() + i;
                    metadata.add(new TableColumnMetadata(
                            Chars.toString(output.getColumnName(columnIndex)),
                            output.getColumnType(columnIndex),
                            IndexType.NONE,
                            0,
                            output.isSymbolTableStatic(columnIndex),
                            null
                    ));
                    firstLastIndexes.add(input.getColumnIndexById(column.getColumnId()));
                    firstLastKinds.add(call.getPartialMerge() == FunctionFactory.PartialMerge.FIRST
                            ? SampleByFirstLastRecordCursorFactory.FIRST : SampleByFirstLastRecordCursorFactory.LAST);
                    firstLastPositions.add(call.getPosition());
                }
                final SingleSymbolFilter symbolFilter = base.convertToSampleByIndexPageFrameCursorFactory();
                if (symbolFilter == null) {
                    throw new IllegalStateException("SAMPLE BY base does not read a symbol index");
                }
                final int searchPageSize = configuration.getSampleByIndexSearchPageSize();
                final int timezonePosition = plan.getTimezonePosition();
                final int offsetPosition = plan.getOffsetPosition();
                final int fromPosition = plan.getFromPosition();
                final int toPosition = plan.getToPosition();
                final char periodUnit = plan.getPeriodUnit();
                frame.commitResources(mark);
                return new SampleByFirstLastRecordCursorFactory(
                        configuration, base, sampler, metadata,
                        firstLastIndexes, firstLastKinds, firstLastPositions, baseMetadata,
                        timezone, timezonePosition, offset, offsetPosition,
                        timestampIndex, symbolFilter, searchPageSize, from,
                        fromPosition, to, toPosition, periodUnit
                );
            }

            final ArrayColumnTypes keyTypes = frame.keyTypes;
            final ArrayColumnTypes valueTypes = frame.valueTypes;
            final ListColumnFilter listColumnFilterA = frame.listColumnFilterA;
            keyTypes.clear();
            valueTypes.clear();
            listColumnFilterA.clear();
            valueTypes.add(plan.getAlgorithm() == SampleByPlan.Algorithm.INTERPOLATE ? BYTE : timestampType);
            final ObjList<GroupByFunction> aggregates = new ObjList<>(calls.size());
            final ObjList<Function> records = frame.ownList(new ObjList<>(output.getColumnCount()));
            AggregateFactoryGenerator.instantiateAggregates(plan, input, baseMetadata, functionInstantiator, executionContext, aggregates, records, valueTypes);
            AggregateFactoryGenerator.layOutColumnKeys(plan, input, baseMetadata, records, keyTypes, valueTypes, listColumnFilterA, frame.intListA);
            final int fillCount = plan.getFillModes().size();
            ObjList<Function> fillConstants = null;
            if (plan.getAlgorithm() == SampleByPlan.Algorithm.FILL_VALUE) {
                fillConstants = frame.ownList(new ObjList<>(fillCount));
                fillConstants.setPos(fillCount);
                for (int k = 0, n = Math.min(fillCount, aggregates.size()); k < n; k++) {
                    final BoundExpression value = plan.getFillValues().getQuick(k);
                    if (value != null) {
                        Function fillValue = functionInstantiator.instantiate(
                                value, input, baseMetadata, executionContext
                        );
                        if (ColumnType.isSymbol(aggregates.getQuick(k).getType())) {
                            fillValue = wrapSymbolFillConstant(fillValue);
                        }
                        fillConstants.setQuick(k, fillValue);
                    }
                }
            }
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            final IntList groupByFunctionPositions = frame.sampleByGroupByPositions;
            groupByFunctionPositions.clear();
            addSampleByKeyMetadata(plan, input, output, baseMetadata, keys, metadata, null, null, null);
            for (int i = 0, n = calls.size(); i < n; i++) {
                final FunctionExpression call = calls.getQuick(i);
                final Function function = aggregates.getQuick(i);
                groupByFunctionPositions.add(call.getPosition());
                final String name = Chars.toString(output.getColumnName(keys.size() + i));
                if (plan.getAlgorithm() == SampleByPlan.Algorithm.FILL_VALUE && plan.isNonNullSymbolFillValue(i)) {
                    metadata.add(new TableColumnMetadata(
                            name, function.getType(), IndexType.NONE, 0, false, function.getMetadata()
                    ));
                } else {
                    metadata.add(TableColumnMetadata.ofFunction(name, function));
                }
            }
            if (plan.getPreAggregation() != null) {
                final IntList outputIndexes = new IntList(keys.size() + calls.size());
                frame.untrack(mark, base);
                base = frame.own(aggregateGenerator.generatePreAggregation(frame, plan, base, stolenFilter, metadata, outputIndexes, executionContext));
                // the interpolation reads the symbol keys from where the stream GROUP BY outputs them
                for (int i = 0, n = keys.size(); i < n; i++) {
                    if (records.getQuick(i) instanceof MapSymbolColumn symbol) {
                        records.setQuick(i, new MapSymbolColumn(symbol, outputIndexes.getQuick(i)));
                    }
                }
            }
            final SampleByPlan.Algorithm algorithm = plan.getAlgorithm();
            final char periodUnit = plan.getPeriodUnit();
            final ObjList<FillMode> fillModes = plan.getFillModes();
            final int timezonePosition = plan.getTimezonePosition();
            final int offsetPosition = plan.getOffsetPosition();
            final int fromPosition = plan.getFromPosition();
            final int toPosition = plan.getToPosition();
            final boolean isPreAggregated = plan.getPreAggregation() != null;
            frame.commitResources(mark);
            return generateSampleByFactory(frame, algorithm, base, metadata, sampler, periodUnit, aggregates, records,
                    timestampIndex, timestampType, fillModes, fillConstants, groupByFunctionPositions,
                    timezone, timezonePosition, offset, offsetPosition,
                    from, fromPosition, to, toPosition, isPreAggregated);
        } catch (Throwable th) {
            frame.releaseResources(mark, th);
            throw th;
        }
    }
}
