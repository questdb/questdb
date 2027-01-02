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

package io.questdb.griffin.engine.groupby;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.DecimalUtil;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.SqlUtil;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.PerWorkerFunctionList;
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
import io.questdb.griffin.engine.functions.constants.ByteConstant;
import io.questdb.griffin.engine.functions.constants.CharConstant;
import io.questdb.griffin.engine.functions.constants.DateConstant;
import io.questdb.griffin.engine.functions.constants.DoubleConstant;
import io.questdb.griffin.engine.functions.constants.FloatConstant;
import io.questdb.griffin.engine.functions.constants.GeoByteConstant;
import io.questdb.griffin.engine.functions.constants.GeoIntConstant;
import io.questdb.griffin.engine.functions.constants.GeoLongConstant;
import io.questdb.griffin.engine.functions.constants.GeoShortConstant;
import io.questdb.griffin.engine.functions.constants.IPv4Constant;
import io.questdb.griffin.engine.functions.constants.IntConstant;
import io.questdb.griffin.engine.functions.constants.Long256NullConstant;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.constants.NullArrayConstant;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.functions.constants.ShortConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.griffin.engine.functions.constants.UuidConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;


public class GroupByUtils {
    // Grouping sets roll up columns only: a rolled-up key is replaced with NULL by its input column.
    public static final String EXPRESSION_GROUPING_KEY_MESSAGE = "expression keys in ROLLUP, CUBE and GROUPING SETS must be computed in a subquery";
    // sum() holds this NaN once Infinity and -Infinity meet. A plain NaN means no value yet, which later values replace.
    // They must not replace this one: a group's result would then depend on how the parallel plan split its rows.
    private static final double INVALID_DOUBLE_SUM = Double.longBitsToDouble(0x7FF8_0000_0000_0001L);
    private static final float INVALID_FLOAT_SUM = Float.intBitsToFloat(0x7FC0_0001);
    private static final long NO_DOUBLE_SUM_BITS = Double.doubleToRawLongBits(Double.NaN);
    private static final int NO_FLOAT_SUM_BITS = Float.floatToRawIntBits(Float.NaN);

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

    /**
     * Frees the memory of every group the functions computed over the allocator. The functions forget their groups
     * first, so that none of them reaches the freed memory again.
     */
    public static void clear(ObjList<GroupByFunction> functions, GroupByAllocator allocator) {
        Misc.clearObjList(functions);
        allocator.clear();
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
     * Frees the projection functions the SAMPLE BY generator assembled exactly once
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

    /**
     * Frees the temporal parameter functions of a SAMPLE BY, the timezone, offset, FROM and TO, as
     * {@link Misc#freeBestEffort} does: a close() failure folds into {@code failure},
     * which stays the primary when not null, and the remaining functions still close. One function may serve several
     * parameters and is closed once. The factory owns these functions for its lifetime, and its cursors borrow them
     * across the executions of the cached factory; a runtime-constant expression among them may own child functions.
     */
    public static @Nullable Throwable freeSampleByTemporalFunctionsBestEffort(
            @Nullable Throwable failure,
            @Nullable Function timezoneNameFunc,
            @Nullable Function offsetFunc,
            @Nullable Function sampleFromFunc,
            @Nullable Function sampleToFunc
    ) {
        failure = Misc.freeBestEffort(failure, timezoneNameFunc);
        if (offsetFunc != timezoneNameFunc) {
            failure = Misc.freeBestEffort(failure, offsetFunc);
        }
        if (sampleFromFunc != timezoneNameFunc && sampleFromFunc != offsetFunc) {
            failure = Misc.freeBestEffort(failure, sampleFromFunc);
        }
        if (sampleToFunc != timezoneNameFunc && sampleToFunc != offsetFunc && sampleToFunc != sampleFromFunc) {
            failure = Misc.freeBestEffort(failure, sampleToFunc);
        }
        return failure;
    }

    public static CharSequence getUnsupportedSampleByFill(GroupByFunction function, CharSequence token) {
        final int flags = function.getSampleByFlags();
        assert (flags & GroupByFunction.SAMPLE_BY_FILL_NONE) != 0 :
                "aggregate must support FILL(NONE): " + function.getClass().getName();
        return getUnsupportedSampleByFill(flags, token);
    }

    public static CharSequence getUnsupportedSampleByFill(int flags, CharSequence token) {
        assert (flags & GroupByFunction.SAMPLE_BY_FILL_NONE) != 0 : "aggregate must support FILL(NONE)";
        if (SqlKeywords.isNullKeyword(token)) {
            return (flags & GroupByFunction.SAMPLE_BY_FILL_NULL) == 0 ? "NULL" : null;
        }
        if (SqlKeywords.isPrevKeyword(token)) {
            return (flags & GroupByFunction.SAMPLE_BY_FILL_PREVIOUS) == 0 ? "PREV" : null;
        }
        if (SqlKeywords.isLinearKeyword(token)) {
            return (flags & GroupByFunction.SAMPLE_BY_FILL_LINEAR) == 0 ? "LINEAR" : null;
        }
        return !SqlKeywords.isNoneKeyword(token) && (flags & GroupByFunction.SAMPLE_BY_FILL_VALUE) == 0 ? "VALUE" : null;
    }

    public static SqlException invalidSampleByFillValue(CharSequence fillToken, int fillPosition) {
        return SqlException.position(fillPosition).put("invalid fill value: ").put(fillToken);
    }

    /**
     * Whether a running sum of sum(DOUBLE) saw a value: any but the plain NaN, see {@link #sumDouble}.
     */
    public static boolean hasSum(double sum) {
        return Double.doubleToRawLongBits(sum) != NO_DOUBLE_SUM_BITS;
    }

    /**
     * Whether a running sum of sum(FLOAT) saw a value, see {@link #hasSum(double)}.
     */
    public static boolean hasSum(float sum) {
        return Float.floatToRawIntBits(sum) != NO_FLOAT_SUM_BITS;
    }

    /**
     * Binds and initializes the aligned {@code sharedFunctions} of a shared GROUP BY consumer
     * against {@code ownerFunctions} and {@code ownerSymbolTableSource}.
     * <p>
     * A shared consumer reads the owner's map or value through its own copies of the record functions: key copies such as
     * {@link MapSymbolColumn} receive owner state via {@link Function#offerStateTo(Function)} and
     * bind to {@code ownerSymbolTableSource}, while {@link GroupByFunction} copies run
     * {@link GroupByFunction#initShared} to bind only the post-init state their getters read
     * without initializing unused input argument expressions.
     * <p>
     * Callers invoke this method on every execution, once the owner's base cursor is open and {@code ownerFunctions} are
     * initialized for that execution.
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

    /**
     * True when a fill value of {@code fillType} must convert before the fill reads it for an aggregate of
     * {@code targetType}. The fill reads a value through the target's getter, which handles a numeric widening; a
     * text getter parses on every read and would fail mid-result on bad input, so text always converts.
     */
    public static boolean isFillConversionRequired(int fillType, int targetType) {
        return fillType != targetType && (!ColumnType.isBuiltInWideningCast(fillType, targetType) || isTextType(fillType));
    }

    /**
     * The larger of a max() accumulator and a value. NaN and +/-Infinity are NULL, as {@link Numbers#isNull(double)}
     * tests, and leave the accumulator as it is; 0.0 is larger than -0.0, as {@link Math#max(double, double)} has it,
     * so the result does not depend on the order of the values.
     */
    public static double maxDouble(double accumulator, double value) {
        return Numbers.isNull(value) ? accumulator : Numbers.isNull(accumulator) ? value : Math.max(accumulator, value);
    }

    /**
     * {@link #maxDouble(double, double)} for FLOAT.
     */
    public static float maxFloat(float accumulator, float value) {
        return Numbers.isNull(value) ? accumulator : Numbers.isNull(accumulator) ? value : Math.max(accumulator, value);
    }

    /**
     * The smaller of a min() accumulator and a value. NaN and +/-Infinity are NULL, as {@link Numbers#isNull(double)}
     * tests, and leave the accumulator as it is; -0.0 is smaller than 0.0, as {@link Math#min(double, double)} has it,
     * so the result does not depend on the order of the values.
     */
    public static double minDouble(double accumulator, double value) {
        return Numbers.isNull(value) ? accumulator : Numbers.isNull(accumulator) ? value : Math.min(accumulator, value);
    }

    /**
     * {@link #minDouble(double, double)} for FLOAT.
     */
    public static float minFloat(float accumulator, float value) {
        return Numbers.isNull(value) ? accumulator : Numbers.isNull(accumulator) ? value : Math.min(accumulator, value);
    }

    /**
     * The constant a FILL(NULL) gap row reads for a column of {@code type}, or null when no NULL constant exists.
     */
    public static @Nullable Function nullFillConstant(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.INT -> IntConstant.NULL;
            case ColumnType.IPv4 -> IPv4Constant.NULL;
            case ColumnType.LONG -> LongConstant.NULL;
            case ColumnType.FLOAT -> FloatConstant.NULL;
            case ColumnType.DOUBLE -> DoubleConstant.NULL;
            case ColumnType.BYTE -> ByteConstant.ZERO;
            case ColumnType.SHORT -> ShortConstant.ZERO;
            case ColumnType.GEOBYTE -> GeoByteConstant.NULL;
            case ColumnType.GEOSHORT -> GeoShortConstant.NULL;
            case ColumnType.GEOINT -> GeoIntConstant.NULL;
            case ColumnType.GEOLONG -> GeoLongConstant.NULL;
            case ColumnType.UUID -> UuidConstant.NULL;
            case ColumnType.DATE -> DateConstant.NULL;
            case ColumnType.LONG256 -> Long256NullConstant.INSTANCE;
            case ColumnType.STRING -> StrConstant.NULL;
            case ColumnType.VARCHAR -> VarcharConstant.NULL;
            case ColumnType.SYMBOL -> SymbolConstant.NULL;
            case ColumnType.TIMESTAMP -> ColumnType.getTimestampDriver(type).getTimestampConstantNull();
            default -> {
                if (ColumnType.isArray(type)) {
                    yield new NullArrayConstant(type);
                }
                if (ColumnType.isDecimal(type)) {
                    yield DecimalUtil.createNullDecimalConstant(
                            ColumnType.getDecimalPrecision(type),
                            ColumnType.getDecimalScale(type)
                    );
                }
                yield null;
            }
        };
    }

    public static void reusePoolFrom(ObjList<GroupByFunction> functions, int slot) {
        for (int i = 0, n = functions.size(); i < n; i++) {
            functions.getQuick(i).reusePoolFrom(slot);
        }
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

    /**
     * Adds {@code value} to the running {@code sum} of sum(DOUBLE). Either is a value, NaN without any value yet, or the
     * NaN of a sum that met both infinities, which stays one, see {@link #hasSum(double)}.
     */
    public static double sumDouble(double sum, double value) {
        final double result = sum + value;
        if (Double.isNaN(result)) {
            return !hasSum(sum) && !Double.isNaN(value) ? value : INVALID_DOUBLE_SUM;
        }
        return result;
    }

    /**
     * Adds {@code value} to the running {@code sum} of sum(FLOAT), see {@link #sumDouble}.
     */
    public static float sumFloat(float sum, float value) {
        final float result = sum + value;
        if (Float.isNaN(result)) {
            return !hasSum(sum) && !Float.isNaN(value) ? value : INVALID_FLOAT_SUM;
        }
        return result;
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

    private static boolean isTextType(int columnType) {
        final short tag = ColumnType.tagOf(columnType);
        return tag == ColumnType.STRING || tag == ColumnType.VARCHAR || tag == ColumnType.CHAR;
    }
}
