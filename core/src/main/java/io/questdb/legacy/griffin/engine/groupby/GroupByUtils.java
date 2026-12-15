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

package io.questdb.legacy.griffin.engine.groupby;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.MonotonicTimestampFunction;
import io.questdb.griffin.engine.functions.PerWorkerFunctionList;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.cast.CastStrToSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.columns.ArrayColumn;
import io.questdb.griffin.engine.functions.columns.BinColumn;
import io.questdb.griffin.engine.functions.columns.BooleanColumn;
import io.questdb.griffin.engine.functions.columns.ByteColumn;
import io.questdb.griffin.engine.functions.columns.CharColumn;
import io.questdb.griffin.engine.functions.columns.ColumnFunction;
import io.questdb.griffin.engine.functions.columns.DateColumn;
import io.questdb.griffin.engine.functions.columns.DecimalColumn;
import io.questdb.griffin.engine.functions.columns.DoubleColumn;
import io.questdb.griffin.engine.functions.columns.FloatColumn;
import io.questdb.griffin.engine.functions.columns.GeoByteColumn;
import io.questdb.griffin.engine.functions.columns.GeoIntColumn;
import io.questdb.griffin.engine.functions.columns.GeoLongColumn;
import io.questdb.griffin.engine.functions.columns.GeoShortColumn;
import io.questdb.griffin.engine.functions.columns.IPv4Column;
import io.questdb.griffin.engine.functions.columns.IntColumn;
import io.questdb.griffin.engine.functions.columns.IntervalColumn;
import io.questdb.griffin.engine.functions.columns.Long128Column;
import io.questdb.griffin.engine.functions.columns.Long256Column;
import io.questdb.griffin.engine.functions.columns.LongColumn;
import io.questdb.griffin.engine.functions.columns.ShortColumn;
import io.questdb.griffin.engine.functions.columns.StrColumn;
import io.questdb.griffin.engine.functions.columns.TimestampColumn;
import io.questdb.griffin.engine.functions.columns.UuidColumn;
import io.questdb.griffin.engine.functions.columns.VarcharColumn;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.functions.groupby.SparklineGroupByFunction;
import io.questdb.griffin.engine.functions.groupby.TwapGroupByFunction;
import io.questdb.griffin.engine.functions.rnd.LongSequenceFunctionFactory;
import io.questdb.griffin.engine.groupby.FlyweightPackedMapValue;
import io.questdb.griffin.engine.groupby.GroupByAllocator;
import io.questdb.griffin.engine.groupby.MapSymbolColumn;
import io.questdb.griffin.engine.groupby.SimpleMapValue;
import io.questdb.griffin.engine.table.SelectedRecordCursorFactory;
import io.questdb.legacy.cairo.sql.LegacyRecordCursorFactory;
import io.questdb.legacy.griffin.FunctionParser;
import io.questdb.legacy.griffin.SqlKeywords;
import io.questdb.legacy.griffin.SqlUtil;
import io.questdb.legacy.griffin.engine.functions.groupby.GroupingFunction;
import io.questdb.legacy.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.legacy.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.legacy.griffin.engine.table.FilteredRecordCursorFactory;
import io.questdb.legacy.griffin.engine.table.PageFrameRecordCursorFactory;
import io.questdb.legacy.griffin.model.ExpressionNode;
import io.questdb.legacy.griffin.model.IQueryModel;
import io.questdb.legacy.griffin.model.QueryColumn;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.ArrayDeque;

import static io.questdb.legacy.griffin.model.ExpressionNode.LITERAL;

public class GroupByUtils {
    // Grouping sets roll up columns only: a rolled-up key is replaced with NULL by its input column.
    public static final String EXPRESSION_GROUPING_KEY_MESSAGE = "expression keys in ROLLUP, CUBE and GROUPING SETS must be computed in a subquery";
    public static final int PROJECTION_FUNCTION_FLAG_COLUMN = 0;
    public static final int PROJECTION_FUNCTION_FLAG_GROUP_BY = 2;
    public static final int PROJECTION_FUNCTION_FLAG_VIRTUAL = 1;

    public static void aggregateKeyedBatch(
            PageFrameMemoryRecord record,
            Map map,
            RecordSink sink,
            ObjList<GroupByFunction> functions,
            FlyweightPackedMapValue value,
            long batchAddress,
            long rowIdsAddress,
            long lo,
            long hi,
            long baseRowId
    ) {
        // Entry offsets must remain valid until every function has updated the batch.
        map.reserveCapacity(hi - lo);
        final long baseAddress = rowIdsAddress == 0
                ? map.probeBatch(record, sink, lo, hi, batchAddress)
                : map.probeBatchFiltered(record, sink, rowIdsAddress, lo, hi, batchAddress);
        for (int i = 0, n = functions.size(); i < n; i++) {
            functions.getQuick(i).computeKeyedBatch(record, value, baseAddress, batchAddress, hi - lo, baseRowId);
        }
    }

    public static void assembleGroupByFunctions(
            @NotNull FunctionParser functionParser,
            @NotNull ArrayDeque<ExpressionNode> sqlNodeStack,
            IQueryModel model,
            SqlExecutionContext executionContext,
            RecordMetadata baseMetadata,
            int timestampIndex,
            boolean isBaseTimestampAscending,
            boolean timestampUnimportant,
            ObjList<GroupByFunction> outGroupByFunctions,
            IntList outGroupByFunctionPositions,
            ObjList<Function> outerProjectionFunctions, // projection presented by the group-by execution, values are typically read from the map
            ObjList<Function> innerProjectionFunctions, // projection used by the group-by function to build maps
            IntList projectionFunctionPositions,
            IntList projectionFunctionFlags,
            GenericRecordMetadata projectionMetadata,
            ArrayColumnTypes outValueTypes,
            ArrayColumnTypes outKeyTypes,
            ListColumnFilter outColumnFilter,
            @Nullable ObjList<ExpressionNode> sampleByFill, // fill mode for sample by functions, for validation
            boolean validateFill,
            ObjList<QueryColumn> columns,
            @Nullable ObjList<ObjList<Function>> extraOuterProjectionFunctions
    ) throws SqlException {
        try {
            outGroupByFunctionPositions.clear();
            projectionFunctionPositions.clear();
            int fillCount = sampleByFill != null ? sampleByFill.size() : 0;

            int columnKeyCount = 0;
            int lastIndex = -1;

            // compile functions upfront and assemble the metadata for group-by
            for (int i = 0, n = columns.size(); i < n; i++) {
                final QueryColumn column = columns.getQuick(i);
                final ExpressionNode node = column.getAst();
                int index = SqlUtil.getColumnIndexQuiet(baseMetadata, node.token);
                TableColumnMetadata m = null;
                if (node.type != LITERAL || index != timestampIndex || timestampUnimportant) {
                    final Function func = functionParser.parseFunction(
                            node,
                            baseMetadata,
                            executionContext
                    );
                    if (func instanceof GroupingFunction groupingFunction) {
                        setGroupingArgKeyPositions(groupingFunction, column);
                    }

                    outerProjectionFunctions.add(func);
                    if (extraOuterProjectionFunctions != null) {
                        for (int d = 0, dn = extraOuterProjectionFunctions.size(); d < dn; d++) {
                            // Shared projections exist only without grouping sets, where GROUPING() is
                            // rejected, so these copies never need GROUPING() key positions.
                            Function extraFunc = functionParser.parseFunction(node, baseMetadata, executionContext);
                            extraOuterProjectionFunctions.getQuick(d).add(extraFunc);
                        }
                    }
                    innerProjectionFunctions.add(func);

                    index = findColumnKeyIndex(node, func, baseMetadata, model.hasGroupingSets());
                    if (index != -1) {
                        // it's a column key
                        projectionFunctionFlags.add(PROJECTION_FUNCTION_FLAG_COLUMN);
                    } else {
                        // it's either a function key or an aggregate function
                        m = new TableColumnMetadata(
                                SqlUtil.toColumnName(column.getName()),
                                func.getType(),
                                IndexType.NONE,
                                0,
                                func instanceof SymbolFunction && (((SymbolFunction) func).isSymbolTableStatic()),
                                func.getMetadata()
                        );

                        if (func instanceof GroupByFunction) {
                            projectionFunctionFlags.add(PROJECTION_FUNCTION_FLAG_GROUP_BY);
                        } else {
                            projectionFunctionFlags.add(PROJECTION_FUNCTION_FLAG_VIRTUAL);
                        }
                    }
                } else {
                    // set this function to null, cursor will replace it with an instance class;
                    // timestamp function returns value of class member which makes it impossible
                    // to create these columns in advance of cursor instantiation
                    outerProjectionFunctions.add(null);
                    if (extraOuterProjectionFunctions != null) {
                        for (int d = 0, dn = extraOuterProjectionFunctions.size(); d < dn; d++) {
                            extraOuterProjectionFunctions.getQuick(d).add(null);
                        }
                    }
                    projectionFunctionFlags.add(PROJECTION_FUNCTION_FLAG_COLUMN);

                    if (projectionMetadata.getTimestampIndex() == -1) {
                        projectionMetadata.setTimestampIndex(i);
                    }
                }

                if (m == null) {
                    if (column.getAlias() == null) {
                        m = baseMetadata.getColumnMetadata(index);
                    } else {
                        m = new TableColumnMetadata(
                                SqlUtil.toColumnName(column.getAlias()),
                                baseMetadata.getColumnType(index),
                                baseMetadata.getColumnIndexType(index),
                                baseMetadata.getIndexValueBlockCapacity(index),
                                baseMetadata.isSymbolTableStatic(index),
                                baseMetadata.getMetadata(index)
                        );
                        // A column key passes its column through, so it keeps the column's PARQUET(...) setting.
                        // The sampler computes the bucket timestamp of the legacy SAMPLE BY, which keeps the default.
                        if (index != timestampIndex || timestampUnimportant) {
                            m.setParquetEncodingConfig(baseMetadata.getColumnMetadata(index).getParquetEncodingConfig());
                        }
                    }
                }
                projectionMetadata.add(m);
            }

            // When the user provided more than one FILL entry but fewer than the
            // aggregate count, reject up front with the precise "not enough fill
            // values" error. The per-aggregate validator below would otherwise
            // clamp later aggregates onto fill[fillCount - 1] and could fire a
            // misleading "support for X fill is not yet implemented" for any
            // aggregate that does not accept the clamped fill type. The same
            // count condition is re-checked in SqlCodeGenerator.generateFill as
            // a backstop for the non-keyed FILL(value) rewrite path. Defer when
            // FILL(NONE) is mixed with other fills -- that case has a more
            // specific error ("FILL(NONE) cannot be combined with other fill
            // values") that fires later in generateFill and should win. Only
            // outerProjectionFunctions has been populated by this point, so the
            // count uses GroupByFunction instances from that list (key columns
            // and CAST-wrapped column functions never report as GroupByFunction
            // per findColumnKeyIndex).
            if (validateFill && fillCount > 1) {
                boolean hasNoneMixed = false;
                for (int i = 0; i < fillCount; i++) {
                    if (SqlKeywords.isNoneKeyword(sampleByFill.getQuick(i).token)) {
                        hasNoneMixed = true;
                        break;
                    }
                }
                if (!hasNoneMixed) {
                    int aggregateCount = 0;
                    for (int i = 0, n = outerProjectionFunctions.size(); i < n; i++) {
                        // GROUPING() columns are fill keys, so SqlCodeGenerator.generateFill
                        // assigns them no fill value.
                        final Function function = outerProjectionFunctions.getQuick(i);
                        if (function instanceof GroupByFunction && !(function instanceof GroupingFunction)) {
                            aggregateCount++;
                        }
                    }
                    if (fillCount < aggregateCount) {
                        throw SqlException.$(sampleByFill.getQuick(0).position, "not enough fill values");
                    }
                }
            }

            // There are two iterations over the model's columns. The first iterations create value
            // slots for the group-by functions. They are added first because each group-by function is likely
            // to require several slots. The number of slots for each function is not known upfront and
            // is effectively evaluated in the first loop.
            // 0-based index of the current aggregate in the FILL list. GROUPING() columns take no slot.
            int fillAggregateIndex = 0;
            for (int i = 0, n = columns.size(); i < n; i++) {
                final QueryColumn column = columns.getQuick(i);
                final ExpressionNode node = column.getAst();
                final Function func = outerProjectionFunctions.getQuick(i);

                final int index = findColumnKeyIndex(node, func, baseMetadata, model.hasGroupingSets());
                if (index != -1) {
                    if (index != timestampIndex || timestampUnimportant) {
                        // when we have the same column several times in a row,
                        // we only add it once to map keys
                        if (lastIndex != index) {
                            columnKeyCount++;
                            lastIndex = index;
                        }
                    }
                } else {
                    if (node.type == LITERAL) {
                        // looks like we failed to find the column by the literal
                        throw SqlException.invalidColumn(node.position, node.token);
                    }

                    if (func instanceof GroupByFunction groupByFunc) {
                        // configure map value columns for group-by functions
                        // some functions may need more than one column in values,
                        // so we have them do all the work

                        // insert the function into our function list even before we validate it support a given
                        // fill type. it's to close the function properly when the validation fails
                        outGroupByFunctions.add(groupByFunc);
                        outGroupByFunctionPositions.add(node.position);
                        if (groupByFunc instanceof TwapGroupByFunction twapFunc) {
                            validateTwapTimestampArg(twapFunc, timestampIndex, isBaseTimestampAscending, node.position);
                        } else if (groupByFunc instanceof SparklineGroupByFunction) {
                            validateSparklineScanDirection(isBaseTimestampAscending, node.position);
                        }
                        // GROUPING() columns are fill keys and take no fill value.
                        if (fillCount > 0 && !(groupByFunc instanceof GroupingFunction)) {
                            // The Math.min clamp below covers only the single-fill broadcast
                            // case (FILL(NULL) applied to N aggregates -- every iteration
                            // lands on fill[0]). The multi-fill count mismatch (fillCount > 1,
                            // fillCount < aggregateCount) is rejected as "not enough fill
                            // values" up front, so it cannot reach this loop.
                            int funcIndex = fillAggregateIndex++;
                            int sampleByFlags = groupByFunc.getSampleByFlags();
                            ExpressionNode fillNode = sampleByFill.getQuick(Math.min(funcIndex, fillCount - 1));
                            if (validateFill) {
                                assert (sampleByFlags & GroupByFunction.SAMPLE_BY_FILL_NONE) != 0 :
                                        "aggregate must support FILL(NONE): " + groupByFunc.getClass().getName();
                                if (SqlKeywords.isNullKeyword(fillNode.token) && (sampleByFlags & GroupByFunction.SAMPLE_BY_FILL_NULL) == 0) {
                                    throw SqlException.$(fillNode.position, "support for NULL fill is not yet implemented [function=").put(node)
                                            .put(", class=").put(groupByFunc.getClass().getName())
                                            .put(']');
                                } else if (SqlKeywords.isPrevKeyword(fillNode.token) && (sampleByFlags & GroupByFunction.SAMPLE_BY_FILL_PREVIOUS) == 0) {
                                    throw SqlException.$(fillNode.position, "support for PREV fill is not yet implemented [function=").put(node)
                                            .put(", class=").put(groupByFunc.getClass().getName())
                                            .put(']');
                                } else if (SqlKeywords.isLinearKeyword(fillNode.token) && (sampleByFlags & GroupByFunction.SAMPLE_BY_FILL_LINEAR) == 0) {
                                    throw SqlException.$(fillNode.position, "support for LINEAR fill is not yet implemented [function=").put(node)
                                            .put(", class=").put(groupByFunc.getClass().getName())
                                            .put(']');
                                } else if (
                                        !SqlKeywords.isNullKeyword(fillNode.token) &&
                                                !SqlKeywords.isPrevKeyword(fillNode.token) &&
                                                !SqlKeywords.isLinearKeyword(fillNode.token) &&
                                                !SqlKeywords.isNoneKeyword(fillNode.token) &&
                                                (sampleByFlags & GroupByFunction.SAMPLE_BY_FILL_VALUE) == 0
                                ) {
                                    throw SqlException.$(fillNode.position, "support for VALUE fill is not yet implemented [function=").put(node)
                                            .put(", class=").put(groupByFunc.getClass().getName())
                                            .put(']');
                                }
                            }
                        }
                        groupByFunc.initValueTypes(outValueTypes);
                        if (extraOuterProjectionFunctions != null) {
                            for (int d = 0, dn = extraOuterProjectionFunctions.size(); d < dn; d++) {
                                Function extraFunc = extraOuterProjectionFunctions.getQuick(d).getQuick(i);
                                if (extraFunc instanceof GroupByFunction extraGbf) {
                                    extraGbf.initSharedFrom(groupByFunc);
                                }
                            }
                        }
                    }
                }
                projectionFunctionPositions.add(node.position);
            }

            int valueCount = outValueTypes.getColumnCount();
            int keyColumnIndex = valueCount;
            int functionKeyColumnIndex = valueCount + columnKeyCount;
            int inferredKeyColumnCount = 0;

            lastIndex = -1;
            for (int i = 0, n = columns.size(); i < n; i++) {
                final QueryColumn column = columns.getQuick(i);
                final ExpressionNode node = column.getAst();
                final Function func = outerProjectionFunctions.getQuick(i);

                final int index = findColumnKeyIndex(node, func, baseMetadata, model.hasGroupingSets());
                if (index != -1) {
                    final int type = baseMetadata.getColumnType(index);

                    if (index != timestampIndex || timestampUnimportant) {
                        if (lastIndex != index) {
                            outColumnFilter.add(index + 1);
                            outKeyTypes.add(keyColumnIndex - valueCount, type);
                            keyColumnIndex++;
                            lastIndex = index;
                        }
                        outerProjectionFunctions.set(i, createColumnFunction(baseMetadata, keyColumnIndex, type, index));
                        if (extraOuterProjectionFunctions != null) {
                            for (int d = 0, dn = extraOuterProjectionFunctions.size(); d < dn; d++) {
                                extraOuterProjectionFunctions.getQuick(d).set(i, createColumnFunction(baseMetadata, keyColumnIndex, type, index));
                            }
                        }
                    }

                    // and finish with populating metadata for this factory
                    inferredKeyColumnCount++;
                } else if (!(func instanceof GroupByFunction)) {
                    // leave group-by function alone but re-write non-group-by functions as column references
                    functionKeyColumnIndex++;
                    Function columnRefFunc = createColumnFunction(null, functionKeyColumnIndex, func.getType(), -1);
                    outKeyTypes.add(functionKeyColumnIndex - valueCount - 1, columnRefFunc.getType());
                    if (func.getType() == ColumnType.SYMBOL && columnRefFunc.getType() == ColumnType.STRING) {
                        // must be a function key, so we need to cast it to symbol
                        columnRefFunc = new CastStrToSymbolFunctionFactory.Func(columnRefFunc);
                    }
                    // override function with column ref function
                    outerProjectionFunctions.set(i, columnRefFunc);

                    // Currently unreachable: VirtualRecordCursorFactory does not support shared cursors currently.
                    // This code becomes reachable if VirtualRecordCursorFactory gains supportsSharedCursors() support in the future.
                    if (extraOuterProjectionFunctions != null) {
                        for (int d = 0, dn = extraOuterProjectionFunctions.size(); d < dn; d++) {
                            Function extraRef = createColumnFunction(null, functionKeyColumnIndex, func.getType(), -1);
                            if (func.getType() == ColumnType.SYMBOL && extraRef.getType() == ColumnType.STRING) {
                                extraRef = new CastStrToSymbolFunctionFactory.Func(extraRef);
                            }
                            extraOuterProjectionFunctions.getQuick(d).set(i, extraRef);
                        }
                    }
                    inferredKeyColumnCount++;
                }
            }
            validateGroupByColumns(sqlNodeStack, model, inferredKeyColumnCount);
        } catch (Throwable th) {
            // Best-effort cleanup: attach close() failures to the primary assembly exception
            // as suppressed instead of letting them mask it or skip the cleanup below.
            freeAssembledProjectionFunctions(outerProjectionFunctions, innerProjectionFunctions, th);
            // Every group-by function was also added to outerProjectionFunctions (same
            // instance) and freed by the call above. Clear the list so callers that free
            // it on their own error path (the JOIN callsites call
            // Misc.freeObjList(groupByFunctions)) don't close the same instance twice.
            outGroupByFunctions.clear();
            if (extraOuterProjectionFunctions != null) {
                for (int i = 0, n = extraOuterProjectionFunctions.size(); i < n; i++) {
                    final ObjList<Function> extra = extraOuterProjectionFunctions.getQuick(i);
                    if (extra != null) {
                        Misc.freeObjList(extra, th);
                        extra.clear();
                    }
                }
                extraOuterProjectionFunctions.clear();
            }
            throw th;
        }
    }

    /**
     * Computes the value each function reports over an empty group, for functions whose
     * {@link GroupByFunction#hasNonNullEmptyValue()} is true. The result and
     * {@code emptyValueTypes} are parallel to {@code functions}. For a function with a non-NULL
     * empty value, entry i of {@code emptyValueTypes} holds the function's type tag (BOOLEAN,
     * DOUBLE or LONG) and entry i of the result holds the value's raw bits: 1 or 0 for BOOLEAN,
     * {@link Double#doubleToRawLongBits(double)} for DOUBLE, the value itself for LONG. For any
     * other function, the type tag is {@link ColumnType#UNDEFINED}, which means the function
     * reports NULL over an empty group, and the value is {@link Numbers#LONG_NULL}.
     *
     * @param functions       assembled group-by functions, with their value types already initialized
     * @param valueCount      number of map value slots the functions' value types occupy
     * @param emptyValueTypes receives the per-function type tags; cleared first, and left empty
     *                        when the method returns null
     * @return the per-function empty values, or null when every function reports NULL
     */
    @Nullable
    public static LongList computeNonNullEmptyValues(ObjList<GroupByFunction> functions, int valueCount, IntList emptyValueTypes) {
        emptyValueTypes.clear();
        final int n = functions.size();
        boolean hasNonNullEmptyValue = false;
        for (int i = 0; i < n; i++) {
            if (functions.getQuick(i).hasNonNullEmptyValue()) {
                hasNonNullEmptyValue = true;
                break;
            }
        }
        if (!hasNonNullEmptyValue) {
            return null;
        }

        final LongList values = new LongList(n);
        values.setAll(n, Numbers.LONG_NULL);
        emptyValueTypes.setAll(n, ColumnType.UNDEFINED);
        try (SimpleMapValue value = new SimpleMapValue(valueCount)) {
            // Zero the value so that every slot, including those of functions not flagged
            // here, starts from a known state.
            value.clear();
            for (int i = 0; i < n; i++) {
                final GroupByFunction function = functions.getQuick(i);
                if (function.hasNonNullEmptyValue()) {
                    final short typeTag = ColumnType.tagOf(function.getType());
                    switch (typeTag) {
                        case ColumnType.BOOLEAN -> {
                            function.setEmpty(value);
                            values.setQuick(i, function.getBool(value) ? 1 : 0);
                            emptyValueTypes.setQuick(i, typeTag);
                        }
                        case ColumnType.DOUBLE -> {
                            function.setEmpty(value);
                            values.setQuick(i, Double.doubleToRawLongBits(function.getDouble(value)));
                            emptyValueTypes.setQuick(i, typeTag);
                        }
                        case ColumnType.LONG -> {
                            function.setEmpty(value);
                            values.setQuick(i, function.getLong(value));
                            emptyValueTypes.setQuick(i, typeTag);
                        }
                        // GroupByFunction.hasNonNullEmptyValue() admits no other type. Without
                        // assertions the entry stays UNDEFINED, so the column reports NULL.
                        default -> {
                            assert false : "non-NULL empty value of unsupported type: " + ColumnType.nameOf(typeTag);
                        }
                    }
                }
            }
        }
        return values;
    }

    private static void setGroupingArgKeyPositions(GroupingFunction function, QueryColumn column) {
        IntList keyPositions = column.getGroupingArgKeyPositions();
        for (int a = 0, n = keyPositions.size(); a < n; a++) {
            function.setArgKeyPosition(a, keyPositions.getQuick(a));
        }
    }

    public static IntList buildGroupingSetKeyColumnIndices(
            IQueryModel model,
            RecordMetadata baseMetadata,
            ObjList<Function> innerProjectionFunctions,
            IntList projectionFunctionFlags
    ) throws SqlException {
        IntList keyColumnIndices = new IntList(model.getGroupBy().size());
        boolean hasGroupingFunction = false;
        for (int i = 0, n = innerProjectionFunctions.size(); i < n; i++) {
            if (innerProjectionFunctions.getQuick(i) instanceof GroupingFunction) {
                hasGroupingFunction = true;
                break;
            }
        }
        for (int k = 0, n = model.getGroupBy().size(); k < n; k++) {
            ExpressionNode key = model.getGroupBy().getQuick(k);
            int i = findGroupingKeyColumnIndex(model, k);
            assert i > -1 : "grouping key has no column: " + key.token;
            QueryColumn column = model.getColumns().getQuick(i);
            int baseColumnIndex = findColumnKeyIndex(
                    column.getAst(),
                    innerProjectionFunctions.getQuick(i),
                    baseMetadata,
                    true
            );
            if (baseColumnIndex < 0) {
                for (int s = 0, sn = model.getGroupingSets().size(); s < sn; s++) {
                    if (!model.getGroupingSets().getQuick(s).contains(k)) {
                        throw SqlException.$(key.position, EXPRESSION_GROUPING_KEY_MESSAGE);
                    }
                }
            }
            if (hasGroupingFunction && key.type == LITERAL && baseColumnIndex >= 0 && keyColumnIndices.contains(baseColumnIndex)) {
                baseColumnIndex = k;
            }
            keyColumnIndices.add(baseColumnIndex);
        }
        // Only the model's own columns: SqlCodeGenerator.addGroupingSetFillKey appends a hidden
        // GROUPING_ID() whose key positions it has already set.
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            Function function = innerProjectionFunctions.getQuick(i);
            if (function instanceof GroupingFunction groupingFunction) {
                IntList argColumnIndices = groupingFunction.getArgColumnIndices();
                if (argColumnIndices.size() == keyColumnIndices.size()) {
                    boolean isAligned = true;
                    for (int a = 0, an = argColumnIndices.size(); a < an; a++) {
                        if (argColumnIndices.getQuick(a) != keyColumnIndices.getQuick(a)) {
                            isAligned = false;
                            break;
                        }
                    }
                    if (isAligned) {
                        // A GROUPING() nested in another expression reaches the group-by model
                        // without resolved key positions, so size the list before filling it.
                        IntList keyPositions = model.getColumns().getQuick(i).getGroupingArgKeyPositions();
                        keyPositions.setAll(argColumnIndices.size(), -1);
                        for (int a = 0, an = argColumnIndices.size(); a < an; a++) {
                            keyPositions.setQuick(a, a);
                            groupingFunction.setArgKeyPosition(a, a);
                        }
                    }
                }
            }
        }
        return keyColumnIndices;
    }

    /**
     * Releases cursor-scoped state and clears per-execution buffers for every function of a shared
     * GROUP BY consumer in a single pass, folding any cleanup failure onto {@code cleanupFailure}
     * so the remaining functions still clean up.
     */
    public static @Nullable Throwable closeSharedFunctions(
            @Nullable Throwable cleanupFailure,
            ObjList<Function> sharedFunctions
    ) {
        for (int i = 0, n = sharedFunctions.size(); i < n; i++) {
            final Function function = sharedFunctions.getQuick(i);
            if (function == null) {
                continue;
            }
            try {
                if (function instanceof GroupByFunction gbf) {
                    gbf.cursorClosedShared();
                } else {
                    function.cursorClosed();
                }
            } catch (Throwable th) {
                cleanupFailure = Misc.foldCleanupFailure(cleanupFailure, th);
            }
            cleanupFailure = Misc.clearBestEffort(cleanupFailure, function);
        }
        return cleanupFailure;
    }

    public static Function createColumnFunction(
            @Nullable RecordMetadata metadata,
            int keyColumnIndex,
            int type,
            int index
    ) {
        final Function func;
        switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN:
                func = BooleanColumn.newInstance(keyColumnIndex - 1);
                break;
            case ColumnType.BYTE:
                func = ByteColumn.newInstance(keyColumnIndex - 1);
                break;
            case ColumnType.SHORT:
                func = ShortColumn.newInstance(keyColumnIndex - 1);
                break;
            case ColumnType.CHAR:
                func = new CharColumn(keyColumnIndex - 1);
                break;
            case ColumnType.INT:
                func = IntColumn.newInstance(keyColumnIndex - 1);
                break;
            case ColumnType.IPv4:
                func = new IPv4Column(keyColumnIndex - 1);
                break;
            case ColumnType.LONG:
                func = LongColumn.newInstance(keyColumnIndex - 1);
                break;
            case ColumnType.FLOAT:
                func = FloatColumn.newInstance(keyColumnIndex - 1);
                break;
            case ColumnType.DOUBLE:
                func = DoubleColumn.newInstance(keyColumnIndex - 1);
                break;
            case ColumnType.STRING:
                func = new StrColumn(keyColumnIndex - 1);
                break;
            case ColumnType.VARCHAR:
                func = new VarcharColumn(keyColumnIndex - 1);
                break;
            case ColumnType.SYMBOL:
                if (metadata != null) {
                    // must be a column key
                    func = new MapSymbolColumn(keyColumnIndex - 1, index, metadata.isSymbolTableStatic(index));
                } else {
                    // must be a function key, so we treat symbols as strings
                    func = new StrColumn(keyColumnIndex - 1);
                }
                break;
            case ColumnType.DATE:
                func = DateColumn.newInstance(keyColumnIndex - 1);
                break;
            case ColumnType.TIMESTAMP:
                func = TimestampColumn.newInstance(keyColumnIndex - 1, type);
                break;
            case ColumnType.LONG256:
                func = Long256Column.newInstance(keyColumnIndex - 1);
                break;
            case ColumnType.GEOBYTE:
                func = GeoByteColumn.newInstance(keyColumnIndex - 1, type);
                break;
            case ColumnType.GEOSHORT:
                func = GeoShortColumn.newInstance(keyColumnIndex - 1, type);
                break;
            case ColumnType.GEOINT:
                func = GeoIntColumn.newInstance(keyColumnIndex - 1, type);
                break;
            case ColumnType.GEOLONG:
                func = GeoLongColumn.newInstance(keyColumnIndex - 1, type);
                break;
            case ColumnType.LONG128:
                func = Long128Column.newInstance(keyColumnIndex - 1);
                break;
            case ColumnType.UUID:
                func = UuidColumn.newInstance(keyColumnIndex - 1);
                break;
            case ColumnType.INTERVAL:
                func = IntervalColumn.newInstance(keyColumnIndex - 1, type);
                break;
            case ColumnType.NULL:
                func = NullConstant.NULL;
                break;
            case ColumnType.ARRAY:
                func = new ArrayColumn(keyColumnIndex - 1, type);
                break;
            case ColumnType.DECIMAL8:
            case ColumnType.DECIMAL16:
            case ColumnType.DECIMAL32:
            case ColumnType.DECIMAL64:
            case ColumnType.DECIMAL128:
            case ColumnType.DECIMAL256:
                func = DecimalColumn.newInstance(keyColumnIndex - 1, type);
                break;
            default:
                func = BinColumn.newInstance(keyColumnIndex - 1);
                break;
        }
        return func;
    }

    /**
     * Returns the page-frame column index when {@code arg} is a direct
     * {@link ColumnFunction} reference whose native storage matches
     * {@code expectedType}, allowing the batched GROUP BY fast path to read
     * values straight from page-frame memory. Returns -1 otherwise, signalling
     * that the caller must fall back to {@code arg.getXxx(record)}.
     * <p>
     * The type check guards against silent type reinterpretation: a function
     * like {@code avg(long_col)} keeps the raw {@code LongColumn} as its arg
     * (no explicit cast, because {@link io.questdb.griffin.engine.functions.LongFunction#getDouble}
     * already widens), but reading that column's 8-byte storage as a
     * {@code double} would produce meaningless denormal values.
     */
    public static int directArgColumnIndex(Function arg, int expectedType) {
        if (arg instanceof ColumnFunction cf && arg.getType() == expectedType) {
            return cf.getColumnIndex();
        }
        return -1;
    }

    /**
     * Variant of {@link #directArgColumnIndex} that matches by column type tag
     * rather than by full type. Useful for parameterised types such as geohashes
     * whose full {@code arg.getType()} value packs storage bits into the upper
     * half and so never equals a bare tag like {@link ColumnType#GEOBYTE}.
     */
    public static int directArgColumnIndexByTag(Function arg, int expectedTag) {
        if (arg instanceof ColumnFunction cf && ColumnType.tagOf(arg.getType()) == expectedTag) {
            return cf.getColumnIndex();
        }
        return -1;
    }

    /**
     * Builds a borrowed list of the non-group-by entries of {@code recordFunctions}. Cursors
     * call this once at construction, so every subsequent cached execution initializes the
     * non-group-by functions with a plain Theta(V) walk instead of re-classifying all
     * P record functions with instanceof checks. Ownership stays with {@code recordFunctions}:
     * callers must never close the returned list's entries.
     */
    public static ObjList<Function> extractNonGroupByFunctions(ObjList<Function> recordFunctions) {
        final ObjList<Function> nonGroupByFunctions = new ObjList<>(recordFunctions.size());
        for (int i = 0, n = recordFunctions.size(); i < n; i++) {
            final Function function = recordFunctions.getQuick(i);
            if (!(function instanceof GroupByFunction)) {
                nonGroupByFunctions.add(function);
            }
        }
        return nonGroupByFunctions;
    }

    /**
     * Returns the AST of the group-by model column that carries the GROUP BY key at the given
     * index. The GROUP BY list keeps the keys as written, which over a join are table-qualified,
     * while the column reads the name the nested select-choose model projects.
     */
    public static ExpressionNode findGroupingKeyColumnAst(IQueryModel model, int keyIndex) {
        final int columnIndex = findGroupingKeyColumnIndex(model, keyIndex);
        assert columnIndex > -1 : "grouping key has no column: " + model.getGroupBy().getQuick(keyIndex).token;
        return model.getColumns().getQuick(columnIndex).getAst();
    }

    /**
     * Returns the index of the group-by model column that carries the GROUP BY key at the given
     * index, or -1 when no column matches. The key and the column AST can name the same input in
     * different namespaces: in {@code SELECT x, a ... FROM (SELECT a, a AS x FROM t)} key a reads
     * the sub-query's a while column x translates to a too, and in
     * {@code SELECT b AS a, a AS b ... GROUP BY ROLLUP(a, b)} key b reads the table's b while column
     * b reads the projected a. So the alias that SqlOptimiser.rewriteSelectClause0 records for each
     * key decides, not the expressions.
     */
    public static int findGroupingKeyColumnIndex(IQueryModel model, int keyIndex) {
        final ObjList<CharSequence> keyAliases = model.getGroupingKeyAliases();
        assert keyAliases.size() == model.getGroupBy().size() : "grouping key aliases are not recorded";
        final CharSequence alias = keyAliases.getQuick(keyIndex);
        final ObjList<QueryColumn> columns = model.getColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            if (Chars.equalsIgnoreCase(columns.getQuick(i).getAlias(), alias)) {
                return i;
            }
        }
        // rewriteSelectClause0 records the alias of a column it adds to this model.
        assert false : "grouping key alias is not a column: " + alias;
        return -1;
    }

    /**
     * Frees the projection functions produced by {@link #assembleGroupByFunctions} exactly once
     * when generation fails after assembly, in Theta(outer + inner) time and constant space by
     * walking the producer's positional correspondence. The first assembly loop adds each parsed
     * Function to both lists, so paired slots share references; the timestamp column appends null
     * to outer and nothing to inner, so a null outer slot consumes no inner slot; the key-rewrite
     * loop may replace an outer entry with a column-ref Function, leaving the original parsed
     * Function reachable only through its paired inner slot; a mid-assembly failure can leave
     * the last non-null outer entry without an inner counterpart, never the reverse. Every
     * non-null outer entry is freed, and a paired inner entry is freed only when it is not the
     * same reference. Closing the same Function twice would underflow allocator counters, so
     * callers must not additionally free the group-by function list - its entries are aliased in
     * the outer list and are already closed by this call.
     * <p>
     * The walk is best-effort: a throwing close() does not stop it. Every function still sees
     * exactly one close attempt, both lists end up cleared, and the first failure rethrows once
     * the walk completes, with later failures attached to it as suppressed. Callers already
     * holding a primary exception must catch the rethrown failure and suppress it themselves.
     */
    public static void freeAssembledProjectionFunctions(
            @Nullable ObjList<Function> outerProjectionFunctions,
            @Nullable ObjList<Function> innerProjectionFunctions
    ) {
        if (outerProjectionFunctions == null) {
            if (innerProjectionFunctions != null) {
                final Throwable failure = Misc.freeObjListBestEffort(null, innerProjectionFunctions);
                innerProjectionFunctions.clear();
                CairoException.rethrowCleanupFailure(failure);
            }
            return;
        }
        final int innerSize = innerProjectionFunctions != null ? innerProjectionFunctions.size() : 0;
        Throwable failure = null;
        int j = 0;
        for (int i = 0, n = outerProjectionFunctions.size(); i < n; i++) {
            final Function outerFunc = outerProjectionFunctions.getQuick(i);
            if (outerFunc == null) {
                // timestamp placeholder: assembly added no inner counterpart
                continue;
            }
            failure = Misc.freeBestEffort(failure, outerFunc);
            if (j < innerSize) {
                final Function innerFunc = innerProjectionFunctions.getQuick(j);
                if (innerFunc != outerFunc) {
                    // the key rewrite replaced the outer entry; the parsed original is
                    // reachable only through this inner slot
                    failure = Misc.freeBestEffort(failure, innerFunc);
                }
                j++;
            }
        }
        // Full assembly pairs every inner entry; a mid-assembly failure leaves at most the last
        // non-null outer entry unpaired. Either way the walk must consume the whole inner list.
        assert j == innerSize;
        if (innerProjectionFunctions != null) {
            innerProjectionFunctions.clear();
        }
        outerProjectionFunctions.clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Variant of {@link #freeAssembledProjectionFunctions(ObjList, ObjList)} for cleanup paths
     * that already hold a primary exception: it attaches any failure from the best-effort walk
     * to the primary as suppressed instead of letting the failure propagate and mask it.
     */
    public static void freeAssembledProjectionFunctions(
            @Nullable ObjList<Function> outerProjectionFunctions,
            @Nullable ObjList<Function> innerProjectionFunctions,
            @NotNull Throwable primary
    ) {
        try {
            freeAssembledProjectionFunctions(outerProjectionFunctions, innerProjectionFunctions);
        } catch (Throwable th) {
            if (th != primary) {
                primary.addSuppressed(th);
            }
        }
    }

    public static Function getGroupByKeyFunction(RecordCursorFactory base, ColumnTypes keyTypes, ListColumnFilter columnFilter, ObjList<Function> keyFunctions, int index) {
        return index < columnFilter.getColumnCount()
                ? createColumnFunction(base.getMetadata(), columnFilter.getColumnIndex(index), keyTypes.getColumnType(index), 0)
                : keyFunctions.getQuick(index - columnFilter.getColumnCount());
    }

    public static int getStreamGroupByKeyIndex(
            RecordCursorFactory base,
            ColumnTypes keyTypes,
            ListColumnFilter columnFilter,
            ObjList<Function> keyFunctions,
            ObjList<GroupByFunction> groupByFunctions
    ) {
        if (base.getScanDirection() != RecordCursorFactory.SCAN_DIRECTION_FORWARD
                || keyTypes.getColumnCount() == 0 || !base.isLegacyStableWithinExecution()) {
            return -1;
        }
        for (int i = 0, n = groupByFunctions.size(); i < n; i++) {
            final GroupByFunction function = groupByFunctions.getQuick(i);
            if (!function.isStateSelfContained() || !function.isStableWithinExecution()) {
                return -1;
            }
        }
        for (int i = 0, n = keyFunctions.size(); i < n; i++) {
            if (!keyFunctions.getQuick(i).isStableWithinExecution()) {
                return -1;
            }
        }
        for (int i = 0, n = keyTypes.getColumnCount(); i < n; i++) {
            final int keyType = keyTypes.getColumnType(i);
            if (!ColumnType.isTimestamp(keyType) && keyType != ColumnType.LONG && keyType != ColumnType.INT) {
                continue;
            }
            final Function key = getGroupByKeyFunction(base, keyTypes, columnFilter, keyFunctions, i);
            final Function arg = key instanceof MonotonicTimestampFunction monotonic && monotonic.preservesTimestampOrder()
                    ? monotonic.getTimestampArg() : key;
            if (arg instanceof ColumnFunction column
                    && arg.getType() == base.getMetadata().getColumnType(column.getColumnIndex())
                    && isAscendingKey(base, column.getColumnIndex())) {
                return i;
            }
        }
        return -1;
    }

    public static int getStreamGroupByTimestampIndex(RecordMetadata metadata, ObjList<Function> functions, int keyIndex) {
        for (int i = 0, n = functions.size(); i < n; i++) {
            if (ColumnType.isTimestamp(metadata.getColumnType(i))
                    && functions.getQuick(i) instanceof ColumnFunction column && column.getColumnIndex() == keyIndex) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Binds and initializes the aligned {@code sharedFunctions} of a shared GROUP BY consumer
     * against {@code ownerFunctions} and {@code ownerSymbolTableSource}.
     * <p>
     * A shared consumer reads the owner's map or value through its own copies of the record
     * functions (see {@link #assembleGroupByFunctions}): key copies such as
     * {@link MapSymbolColumn} receive owner state via {@link Function#offerStateTo(Function)} and
     * bind to {@code ownerSymbolTableSource}, while {@link GroupByFunction} copies run
     * {@link GroupByFunction#initShared} to bind only the post-init state their getters read
     * without initializing unused input argument expressions.
     * <p>
     * Callers invoke this method on every execution after {@code openOwner} opens the owner's base
     * cursor and initializes {@code ownerFunctions} for that execution.
     */
    public static void initSharedFunctions(
            ObjList<? extends Function> ownerFunctions,
            ObjList<Function> sharedFunctions,
            SymbolTableSource ownerSymbolTableSource,
            SqlExecutionContext executionContext
    ) throws SqlException {
        assert ownerSymbolTableSource != null;
        assert ownerFunctions.size() == sharedFunctions.size();
        int initializedCount = 0;
        try {
            for (int i = 0, n = sharedFunctions.size(); i < n; i++) {
                final Function ownerFunction = ownerFunctions.getQuick(i);
                final Function sharedFunction = sharedFunctions.getQuick(i);
                assert ownerFunction != null && sharedFunction != null;
                initializedCount = i + 1;
                if (sharedFunction instanceof GroupByFunction sharedGbf) {
                    sharedGbf.initShared((GroupByFunction) ownerFunction, ownerSymbolTableSource, executionContext);
                } else {
                    ownerFunction.offerStateTo(sharedFunction);
                    sharedFunction.init(ownerSymbolTableSource, executionContext);
                }
            }
        } catch (Throwable th) {
            for (int i = 0; i < initializedCount; i++) {
                try {
                    final Function sharedFunction = sharedFunctions.getQuick(i);
                    if (sharedFunction instanceof GroupByFunction sharedGbf) {
                        sharedGbf.cursorClosedShared();
                    } else {
                        sharedFunction.cursorClosed();
                    }
                } catch (Throwable closeFailure) {
                    Misc.foldCleanupFailure(th, closeFailure);
                }
            }
            throw th;
        }
    }

    public static boolean isEarlyExitSupported(ObjList<GroupByFunction> functions) {
        for (int i = 0, n = functions.size(); i < n; i++) {
            if (!functions.getQuick(i).isEarlyExitSupported()) {
                return false;
            }
        }
        return true;
    }

    public static boolean isParallelismSupported(ObjList<GroupByFunction> functions) {
        for (int i = 0, n = functions.size(); i < n; i++) {
            if (!functions.getQuick(i).supportsParallelism()) {
                return false;
            }
        }
        return true;
    }

    public static void setAllocator(ObjList<GroupByFunction> functions, GroupByAllocator allocator) {
        if (functions instanceof PerWorkerFunctionList<?> perWorkerFunctions) {
            // The list tracks worker-owned clones positionally, so iterate the owned bits
            // directly instead of scanning every retained function: the common fully borrowed
            // per-worker list costs a single probe instead of one probe per function.
            for (int i = perWorkerFunctions.nextOwned(0); i > -1; i = perWorkerFunctions.nextOwned(i + 1)) {
                functions.getQuick(i).setAllocator(allocator);
            }
        } else {
            for (int i = 0, n = functions.size(); i < n; i++) {
                functions.getQuick(i).setAllocator(allocator);
            }
        }
    }

    public static void setStreamGroupByKey(MapValue value, int index, int type, long key) {
        if (type == ColumnType.INT) {
            value.putInt(index, key == Numbers.LONG_NULL ? Numbers.INT_NULL : (int) key);
        } else {
            value.putLong(index, key);
        }
    }

    public static void toTop(ObjList<? extends Function> args) {
        PerWorkerFunctionList.toTop(args);
    }

    /**
     * Rewinds every function of a shared GROUP BY consumer, dispatching {@link GroupByFunction}
     * clones to {@link GroupByFunction#toTopShared()} without touching uninitialized input
     * arguments.
     */
    public static void toTopSharedFunctions(ObjList<Function> sharedFunctions) {
        for (int i = 0, n = sharedFunctions.size(); i < n; i++) {
            final Function function = sharedFunctions.getQuick(i);
            assert function != null;
            if (function instanceof GroupByFunction gbf) {
                gbf.toTopShared();
            } else {
                function.toTop();
            }
        }
    }

    public static void validateGroupByColumns(
            @NotNull ArrayDeque<ExpressionNode> sqlNodeStack,
            @NotNull IQueryModel model,
            int inferredKeyColumnCount
    ) throws SqlException {
        final ObjList<ExpressionNode> groupByColumns = model.getGroupBy();
        int explicitKeyColumnCount = groupByColumns.size();
        if (explicitKeyColumnCount == 0) {
            return;
        }

        IQueryModel chooseModel = model;
        while (chooseModel != null
                && chooseModel.getSelectModelType() != IQueryModel.SELECT_MODEL_CHOOSE
                && chooseModel.getSelectModelType() != IQueryModel.SELECT_MODEL_NONE) {
            chooseModel = chooseModel.getNestedModel();
        }

        for (int i = 0; i < explicitKeyColumnCount; i++) {
            final ExpressionNode key = groupByColumns.getQuick(i);
            switch (key.type) {
                case ExpressionNode.LITERAL:
                    final int dotIndex = Chars.indexOfLastUnquoted(key.token, '.');

                    if (dotIndex > -1) {
                        int aliasIndex = model.getModelAliasIndex(key.token, 0, dotIndex);
                        if (aliasIndex > -1) {
                            // we should now check against the main model
                            int refColumn = model.getAliasToColumnMap().keyIndex(key.token);
                            if (refColumn > -1) {
                                // a.x not found, look for "x"
                                refColumn = model.getAliasToColumnMap().keyIndex(key.token, dotIndex + 1, key.token.length());
                            }

                            if (refColumn > -1) {
                                throw SqlException.$(key.position, "group by column does not match any key column is select statement");
                            }
                        } else {
                            // the table alias could be referencing a join model
                            // we need to descend to the first NONE model and see if that can resolve columns we are
                            // looking for
                            if (chooseModel != null && chooseModel.getColumnNameToAliasMap().keyIndex(key.token) < 0) {
                                continue;
                            }
                            throw SqlException.$(key.position, "invalid column reference");
                        }
                    } else {
                        if (model.hasGroupingSets()) {
                            // This key came from the GROUP BY list being validated. Do not
                            // reinterpret it as a SELECT alias while checking grouping sets.
                            break;
                        }
                        int refColumn = model.getAliasToColumnMap().keyIndex(key.token);
                        if (refColumn > -1) {
                            throw SqlException.$(key.position, "group by column does not match any key column is select statement");
                        }
                        QueryColumn qc = model.getAliasToColumnMap().valueAt(refColumn);
                        if (qc.getAst().type != ExpressionNode.LITERAL
                                && qc.getAst().type != ExpressionNode.CONSTANT
                                && qc.getAst().type != ExpressionNode.BIND_VARIABLE
                                && qc.getAst().type != ExpressionNode.FUNCTION
                                && qc.getAst().type != ExpressionNode.OPERATION) {
                            throw SqlException.$(key.position, "group by column references aggregate expression");
                        }
                    }
                    break;
                case ExpressionNode.BIND_VARIABLE:
                    // a bind variable is constant per query, so GROUP BY by one
                    // collapses to a single bucket - same semantics as a CONSTANT key.
                    break;
                case ExpressionNode.FUNCTION:
                case ExpressionNode.OPERATION:
                    ObjList<QueryColumn> availableColumns = model.getBottomUpColumns();
                    boolean invalid = true;
                    for (int j = 0, n = availableColumns.size(); j < n; j++) {
                        final QueryColumn qc = availableColumns.getQuick(j);
                        if (qc.getAst().type == key.type) {
                            if (ExpressionNode.compareNodesGroupBy(key, qc.getAst(), chooseModel)) {
                                invalid = false;
                                break;
                            }
                        } else if ( // might be a function or operation key's argument
                                qc.getAst().type == ExpressionNode.LITERAL
                                        && compareNodesGroupByFunctionKey(sqlNodeStack, chooseModel, key, qc.getAst())
                        ) {
                            invalid = false;
                            break;
                        }
                    }
                    if (invalid) {
                        throw SqlException.$(key.position, "group by expression does not match anything select in statement");
                    }
                    break;
                case ExpressionNode.CONSTANT:
                    // ignore
                    break;
                default:
                    throw SqlException.$(key.position, "unsupported type of expression");
            }
        }

        if (explicitKeyColumnCount < inferredKeyColumnCount) {
            throw SqlException.$(model.getModelPosition(), "not enough columns in group by");
        }
    }

    private static boolean compareNodesGroupByFunctionKey(
            ArrayDeque<ExpressionNode> sqlNodeStack,
            IQueryModel chooseModel,
            ExpressionNode functionKey,
            ExpressionNode arg
    ) {
        sqlNodeStack.clear();

        // pre-order iterative tree traversal
        // see: http://en.wikipedia.org/wiki/Tree_traversal

        while (!sqlNodeStack.isEmpty() || functionKey != null) {
            if (functionKey != null) {
                if (functionKey.paramCount < 3) {
                    if (functionKey.rhs != null) {
                        if (ExpressionNode.compareNodesGroupBy(functionKey.rhs, arg, chooseModel)) {
                            return true;
                        }
                        sqlNodeStack.push(functionKey.rhs);
                    }

                    if (functionKey.lhs != null) {
                        if (ExpressionNode.compareNodesGroupBy(functionKey.lhs, arg, chooseModel)) {
                            return true;
                        }
                    }
                    functionKey = functionKey.lhs;
                } else {
                    for (int i = 1, k = functionKey.paramCount; i < k; i++) {
                        ExpressionNode e = functionKey.args.getQuick(i);
                        if (ExpressionNode.compareNodesGroupBy(e, arg, chooseModel)) {
                            return true;
                        }
                        sqlNodeStack.push(e);
                    }

                    final ExpressionNode e = functionKey.args.getQuick(0);
                    if (ExpressionNode.compareNodesGroupBy(e, arg, chooseModel)) {
                        return true;
                    }
                    functionKey = e;
                }
            } else {
                functionKey = sqlNodeStack.poll();
            }
        }

        return false;
    }

    /**
     * Returns the column index from the given base metadata in two cases:
     * 1. it's a column literal
     * 2. cast(a_column as same_type) which is compiled as a_column (the case is no-op)
     */
    private static int findColumnKeyIndex(
            ExpressionNode node,
            Function func,
            RecordMetadata baseMetadata,
            boolean hasGroupingSets
    ) {
        if (node.type == LITERAL) {
            return SqlUtil.getColumnIndexQuiet(baseMetadata, node.token);
        }
        // Grouping sets must keep expression keys separate from raw keys that roll up the same input.
        if (!hasGroupingSets && SqlKeywords.isCastKeyword(node.token) && func instanceof ColumnFunction) {
            return ((ColumnFunction) func).getColumnIndex();
        }
        return -1;
    }

    private static boolean isAscendingKey(RecordCursorFactory factory, int columnIndex) {
        if (factory instanceof PageFrameRecordCursorFactory pageFrameFactory) {
            return pageFrameFactory.isAscendingTimestamp(columnIndex);
        }
        if (LongSequenceFunctionFactory.isLongSequence(factory)) {
            return columnIndex == 0;
        }
        if (factory instanceof SelectedRecordCursorFactory) {
            return isAscendingKey(factory.getBaseFactory(), factory.getColumnCrossIndex().getQuick(columnIndex));
        }
        if (factory instanceof FilteredRecordCursorFactory
                || factory instanceof AsyncFilteredRecordCursorFactory
                || factory instanceof AsyncJitFilteredRecordCursorFactory) {
            return isAscendingKey(factory.getBaseFactory(), columnIndex);
        }
        return false;
    }

    private static void validateSparklineScanDirection(boolean isBaseTimestampAscending, int position) throws SqlException {
        if (!isBaseTimestampAscending) {
            throw SqlException.$(position, "sparkline() requires the base query to provide ascending designated timestamp order");
        }
    }

    private static void validateTwapTimestampArg(
            TwapGroupByFunction twapFunc,
            int designatedTimestampIndex,
            boolean isBaseTimestampAscending,
            int position
    ) throws SqlException {
        ColumnFunction cf = ColumnFunction.unwrap(twapFunc.getRight());
        if (designatedTimestampIndex < 0 || cf == null || cf.getColumnIndex() != designatedTimestampIndex) {
            throw SqlException.$(position, "twap() requires the table's designated timestamp as the second argument");
        }
        if (!isBaseTimestampAscending) {
            throw SqlException.$(position, "twap() requires the base query to provide ascending designated timestamp order");
        }
    }
}
