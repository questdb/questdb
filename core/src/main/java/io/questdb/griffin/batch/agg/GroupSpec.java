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


package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.expr.ExpressionPlanData;
import io.questdb.griffin.batch.expr.InputProjection;
import io.questdb.griffin.batch.expr.NativeExpression;
import io.questdb.griffin.batch.expr.NativeRun;
import io.questdb.griffin.batch.join.BuildRowNumbers;
import io.questdb.griffin.batch.plan.BatchAggregatePlanner;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.plan.PlanMetadata;
import io.questdb.griffin.batch.plan.PlanRules;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.batch.kernel.NativeGroups;
import io.questdb.griffin.batch.kernel.NativeStreamGroups;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.std.BitSet;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * What a GROUP BY makes of its rows, as the Rust kernels take it: the columns with the keys, and for each aggregate call
 * those with its arguments and with the condition of its FILTER. A projection ahead of the aggregation computes what is
 * no column of its input, such as {@code hour(ts)} or {@code a * b}, see {@link InputProjection}.
 * <p>
 * The columns of the groups are the keys, then the results of the calls, as the plan lists them. Each grouping set of a
 * plan groups the same rows by keys of its own, see {@link AggregatePlan#getGroupingSets()}, and its groups have the other
 * keys as NULL. Over rows with {@link BuildRowNumbers the numbers of build rows} there is another set, whose key is the
 * number, and each execution takes one of the two. When the rows have the numbers of several builds, all rows of a group
 * have the same ones, which the groups by number keep behind the results.
 */
public final class GroupSpec {
    // the set of the groups by number, behind that of the groups by the keys
    static final int NUMBER_SET = 1;
    // keeps the number that all rows of a group have
    private static final AggregateCall KEEP_NUMBER = new AggregateCall(AggregateLowering.Family.MAX, intType(), ColumnType.INT, null, 0);
    // the columns with the arguments of the calls, those of one call after those of the one before
    private final IntList argumentColumns = new IntList();
    // the stream key that the kernel computes as the buckets of the timestamps that the rows have for it, or null
    private @Nullable SampleBySpec buckets;
    // the calls without their FILTERs
    private final ObjList<FunctionExpression> calls = new ObjList<>();
    // by call, -1 for one without a FILTER
    private final IntList conditionColumns = new IntList();
    // the conditions computed ahead of the values that they guard, see #guards
    private final InputProjection conditions;
    // by aggregate of the plan: the column of its condition among those of the first projection, or -1
    private final IntList guardColumns = new IntList();
    // the rows with the conditions that the first projection computes, which the second one reads
    private final RecordMetadata input;
    private final boolean isCountOnly;
    private final boolean isMorselOrdered;
    private final boolean isParquetMetadataAgg;
    private final boolean isRowCount;
    private final boolean isStream;
    private final boolean isSymbolDistinctCount;
    private final boolean isTimestampEndpoints;
    private final boolean isTimestampInputBackward;
    private final int timestampEndpointColumn;
    private final GenericRecordMetadata metadata = new GenericRecordMetadata();
    // the columns of the groups whose values a read computes from all values of the group
    private final IntHashSet costlyColumns = new IntHashSet();
    // the first column of the input with the numbers of build rows, or -1
    private final int numberColumn;
    // what the numbers lead to, or null
    private final @Nullable BuildRowNumbers numbers;
    private final GroupingPlan plan;
    // output columns read by upstream operators, or null when every output column is read
    private @Nullable IntHashSet readColumns;
    private final InputProjection rows;
    private final OutputSchema schema;
    // the stream key that the kernel computes from the column that the rows have for it, or null
    private @Nullable BoundExpression streamKey;
    // one for a plan without grouping sets
    private final ObjList<KeySet> sets = new ObjList<>();
    // by column of the groups: the column of the rows whose symbols it has, or -1
    private final IntList symbolColumns = new IntList();
    // pairs of (output column, first-argument position) for limited string_agg() calls, or null
    private @Nullable IntList textLimits;
    // by key of the plan: its column of the rows
    private final IntList tupleColumns = new IntList();

    private GroupSpec(GroupingPlan plan, RecordMetadata input, @Nullable BuildRowNumbers numbers, boolean isStream, boolean isMorselOrdered,
                      boolean isRowCount, boolean isCountOnly, boolean isSymbolDistinctCount, boolean isTimestampEndpoints,
                      boolean isTimestampInputBackward, int timestampEndpointColumn, boolean isParquetMetadataAgg) {
        this.plan = plan;
        this.numberColumn = numbers != null ? numbers.columnBelow(plan) : -1;
        this.numbers = numberColumn > -1 ? numbers : null;
        // a SAMPLE BY has the bucket of each row behind the columns of its input
        this.conditions = new InputProjection(InputProjection.schemaOf(plan.getChild().getOutput(), input), input);
        addConditions();
        this.input = conditions.getMetadata();
        this.schema = conditions.getSchema();
        this.rows = new InputProjection(schema, this.input);
        this.isStream = isStream;
        this.isMorselOrdered = isMorselOrdered;
        this.isRowCount = isRowCount;
        this.isCountOnly = isCountOnly;
        this.isSymbolDistinctCount = isSymbolDistinctCount;
        this.isTimestampEndpoints = isTimestampEndpoints;
        this.isTimestampInputBackward = isTimestampInputBackward;
        this.timestampEndpointColumn = timestampEndpointColumn;
        this.isParquetMetadataAgg = isParquetMetadataAgg;
    }

    /**
     * Whether the states of the morsels of {@code plan}, which has no key, merge in the order of these, see
     * {@link NativeGroups#begin}: an aggregate rounds, and its digits are to be the same for any number of drivers that
     * read the same morsels, or it merges in the order of its rows alone, or it collects an ordered list of values
     * whose per-morsel scan-order merge avoids a single-threaded end-of-query sort. A GROUP BY with a key does not
     * promise the digits of its results.
     */
    public static boolean isMorselOrdered(AggregatePlan plan) {
        if (plan.isSingleGroup()) {
            final ObjList<FunctionExpression> calls = plan.getAggregates();
            for (int i = 0, n = calls.size(); i < n; i++) {
                final FunctionExpression call = calls.getQuick(i);
                if (BatchAggregateCompiler.isRounded(call)
                        || BatchAggregateCompiler.mergesInOrder(call)
                        || isOrderedListAggregate(call)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean isOrderedListAggregate(FunctionExpression call) {
        return switch (call.withoutAggregateFilters().getOverload().getAggregateLowering()) {
            case ARRAY_AGG, STRING_AGG, TWAP -> true;
            case null, default -> false;
        };
    }

    /**
     * Whether {@code plan} is a single-group aggregate with a rounded floating-point call whose bit-exact result
     * across 1..N drivers depends on merging per-morsel states in scan order.
     */
    public static boolean isMorselRounded(AggregatePlan plan) {
        if (plan.isSingleGroup()) {
            final ObjList<FunctionExpression> calls = plan.getAggregates();
            for (int i = 0, n = calls.size(); i < n; i++) {
                if (BatchAggregateCompiler.isRounded(calls.getQuick(i))) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * The grouping of {@code plan} over rows of {@code input}.
     */
    public static GroupSpec of(AggregatePlan plan, RecordMetadata input) throws SqlException {
        return of(plan, input, null);
    }

    /**
     * The grouping of {@code plan} over rows of {@code input}, which have {@code numbers}, unless null.
     */
    public static GroupSpec of(AggregatePlan plan, RecordMetadata input, @Nullable BuildRowNumbers numbers) throws SqlException {
        final boolean isRowCount = BatchAggregateCompiler.isRowCountOnly(plan);
        final boolean isSymbolDistinctCount = !isRowCount && BatchAggregateCompiler.isSymbolDistinctCountOnly(plan);
        final boolean isTimestampEndpoints = !isRowCount && !isSymbolDistinctCount && BatchAggregateCompiler.isTimestampEndpointOnly(plan);
        final boolean isParquetMetadataAgg = !isRowCount && !isSymbolDistinctCount && !isTimestampEndpoints
                && numbers == null && BatchAggregateCompiler.isParquetMetadataAggEligible(plan);
        final int tsIdx = isTimestampEndpoints ? plan.getChild().getOutput().getTimestampIndex() : -1;
        final boolean isTsBwd = isTimestampEndpoints
                && PhysicalProperties.orderOf(plan.getChild(), tsIdx) == PhysicalProperties.ScanDirection.BACKWARD;
        final GroupSpec spec = new GroupSpec(plan, input, numbers, false, isMorselOrdered(plan), isRowCount, false,
                isSymbolDistinctCount, isTimestampEndpoints, isTsBwd, tsIdx, isParquetMetadataAgg);
        spec.group(plan, -1);
        if (spec.numbers != null) {
            spec.numbers.take();
        }
        return spec;
    }

    /**
     * A count-only grouping of {@code plan} (keyed, no aggregates) whose consumer reads only the total group count.
     */
    public static GroupSpec ofCountOnly(AggregatePlan plan, RecordMetadata input) throws SqlException {
        assert !plan.isSingleGroup() && !plan.hasGroupingSets() && plan.getAggregates().size() == 0;
        final GroupSpec spec = new GroupSpec(plan, input, null, false, false, false, true, false, false, false, -1, false);
        spec.group(plan, -1);
        return spec;
    }

    /**
     * The grouping of {@code plan} over rows of {@code input}, which arrive in the order of the plan's stream key, see
     * {@link AggregatePlan#getStreamKeyIndex()}, as do the groups, see {@link StreamGroups}. The kernel computes the key itself
     * where it can, which spares it the most rows of a long bucket: {@code planData} takes the program, in {@code scope}.
     */
    static GroupSpec ofStream(AggregatePlan plan, RecordMetadata input, ExpressionPlanData planData, ExecutionScope scope) throws SqlException {
        assert plan.getStreamKeyIndex() >= 0 : "a stream GROUP BY without its key";
        final GroupSpec spec = new GroupSpec(plan, input, null, true, false, false, false, false, false, false, -1, false);
        final BoundExpression key = plan.getGroupingExpressions().getQuick(plan.getStreamKeyIndex());
        final int column = spec.streamKeyInput(key, planData, scope);
        if (column >= 0) {
            spec.streamKey = key;
        }
        return spec.group(plan, column);
    }

    /**
     * The grouping of {@code plan} over rows of {@code input}, which arrive in the order of their timestamps, those that
     * {@code buckets} has the buckets of. The kernel computes these itself, which spares it the most rows of a long bucket.
     * The groups have the bucket where the plan returns the timestamp, or behind the keys for the fill that the plan
     * states, and what a linear fill interpolates in place of a result, see {@link BatchAggregateCompiler#withState}.
     */
    public static GroupSpec ofSampleBy(SampleByPlan plan, RecordMetadata input, SampleBySpec buckets) throws SqlException {
        final GroupSpec spec = ofSampleBy(plan, input, buckets.getTimestampIndex(), buckets.getTimestampIndex());
        spec.buckets = buckets;
        return spec;
    }

    /**
     * As {@link #ofSampleBy(SampleByPlan, RecordMetadata, SampleBySpec)}, over rows whose column {@code bucketColumn} holds
     * the buckets, by which they arrive in order, of the timestamps in column {@code timestampColumn}.
     */
    public static GroupSpec ofSampleBy(SampleByPlan plan, RecordMetadata input, int timestampColumn, int bucketColumn) throws SqlException {
        final GroupSpec spec = new GroupSpec(plan, input, null, true, false, false, false, false, false, false, -1, false);
        final OutputSchema schema = plan.getChild().getOutput();
        final ObjList<BoundExpression> keys = plan.getGroupingExpressions();
        final KeySet set = new KeySet();
        set.keyColumns.add(bucketColumn);
        int timestampIndex = -1;
        for (int i = 0, n = keys.size(); i < n; i++) {
            // the binder admits column keys only
            final int column = schema.getColumnIndexById(((ColumnExpression) keys.getQuick(i)).getColumnId());
            if (column == timestampColumn) {
                timestampIndex = i;
                // SAMPLE BY computes its bucket timestamp, so drop input PARQUET(...) overrides and use the default.
                spec.layOut(new TableColumnMetadata(spec.nameOf(i), input.getColumnType(column)), -1);
                set.add(0, -1);
            } else {
                spec.layOutKey(spec.nameOf(i), column);
                set.addKey(column);
            }
        }
        if (timestampIndex < 0 && !plan.isFillNone()) {
            timestampIndex = keys.size();
            spec.layOut(
                    new TableColumnMetadata(
                            BatchAggregatePlanner.hiddenName(plan.getOutput(), input.getColumnName(timestampColumn)),
                            input.getColumnType(bucketColumn)
                    ),
                    -1
            );
            set.add(0, -1);
        }
        spec.sets.add(set);
        spec.addCalls();
        spec.metadata.setTimestampIndex(timestampIndex);
        return spec;
    }

    /**
     * Whether a row that {@code condition}, the FILTER of {@code call}, keeps out is one for which the projection must not
     * compute an argument, one of the first {@code argumentCount}, see {@link AggregateFilters#where}. A projection of its
     * own computes such a condition first, once for all it guards.
     */
    private static boolean guards(@Nullable BoundExpression condition, FunctionExpression call, int argumentCount) {
        if (condition != null) {
            for (int i = 0; i < argumentCount; i++) {
                if (!(call.argumentAt(i) instanceof ColumnExpression column && !column.isCast())) {
                    return true;
                }
            }
        }
        return false;
    }

    private static IntList intType() {
        final IntList types = new IntList(1);
        types.add(ColumnType.INT);
        return types;
    }

    private static boolean isGrouping(FunctionExpression call) {
        return call.getOverload().getAggregateLowering() == AggregateLowering.Family.GROUPING;
    }

    /**
     * Whether a specification that {@link #createNative} makes of {@code bound} is that of every execution.
     */
    public static boolean hasFixedParams(ObjList<AggregateCall> bound) {
        for (int i = 0, n = bound.size(); i < n; i++) {
            if (!bound.getQuick(i).hasFixedParams()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Adds the projections that compute what the rows lack, if anything, to {@code operators}.
     */
    public void addProjection(ObjList<PhysicalOperator<?>> operators, ExecutionScope scope) throws SqlException {
        conditions.addTo(operators, scope);
        rows.addTo(operators, scope);
    }

    /**
     * The calls for an execution, which the caller frees.
     */
    ObjList<AggregateCall> bind(ExecutionScope scope) throws SqlException {
        return BatchAggregateCompiler.bind(calls, plan.getChild(), schema, input, scope);
    }

    /**
     * Makes the specification for the kernels of the groups of set {@code set}, with the values that the execution has for
     * the constants of {@code bound}, see {@link #bind}. The caller destroys it, see {@link NativeGroups#destroySpec} and
     * {@link NativeStreamGroups#destroySpec}.
     */
    long createNative(ObjList<AggregateCall> bound, int set, SqlExecutionContext context) throws SqlException {
        final IntList keyColumns = sets.getQuick(set).keyColumns;
        final int keyCount = keyColumns.size();
        final int planCallCount = bound.size();
        final int numberCount = sets.getQuick(set).keptNumberCount();
        final int callCount = planCallCount + numberCount;
        final ObjList<LongList> params = new ObjList<>(callCount);
        long paramCount = 0;
        for (int i = 0; i < planCallCount; i++) {
            final LongList constants = bound.getQuick(i).openParams(context);
            params.add(constants);
            paramCount += constants != null ? constants.size() : 0;
        }
        final long keysOffset = NativeGroups.SPEC_SIZE;
        final long callsOffset = keysOffset + NativeColumns.columnsSize(keyCount);
        final long argumentsOffset = callsOffset + (long) callCount * NativeGroups.CALL_SIZE;
        final long paramsOffset = argumentsOffset + NativeColumns.columnsSize(argumentColumns.size() + numberCount);
        final long size = paramsOffset + paramCount * Long.BYTES;
        final long address = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
        try {
            for (int i = 0; i < keyCount; i++) {
                putColumn(address + keysOffset + (long) i * NativeColumns.COLUMN_SIZE, keyColumns.getQuick(i));
            }
            if (streamKey != null) {
                NativeColumns.putColumn(address + keysOffset, keyColumns.getQuick(0), streamKey.getDataType());
            }
            long argument = address + argumentsOffset;
            long param = address + paramsOffset;
            int argumentIndex = 0;
            for (int i = 0; i < callCount; i++) {
                final boolean isNumber = i >= planCallCount;
                final AggregateCall call = isNumber ? KEEP_NUMBER : bound.getQuick(i);
                final int argumentCount = call.getArgumentTypes().size();
                final LongList constants = isNumber ? null : params.getQuick(i);
                final int constantCount = constants != null ? constants.size() : 0;
                final long desc = address + callsOffset + (long) i * NativeGroups.CALL_SIZE;
                Unsafe.putInt(desc + NativeGroups.CALL_FUNCTION_OFFSET, call.getFunction());
                Unsafe.putInt(desc + NativeGroups.CALL_RESULT_OFFSET, call.getResultType());
                Unsafe.putLong(desc + NativeGroups.CALL_ARGS_OFFSET, argument);
                Unsafe.putLong(desc + NativeGroups.CALL_ARG_COUNT_OFFSET, argumentCount);
                Unsafe.putLong(desc + NativeGroups.CALL_PARAMS_OFFSET, param);
                Unsafe.putLong(desc + NativeGroups.CALL_PARAM_COUNT_OFFSET, constantCount);
                Unsafe.putInt(desc + NativeGroups.CALL_CONDITION_OFFSET, isNumber ? -1 : conditionColumns.getQuick(i));
                Unsafe.putInt(desc + NativeGroups.CALL_POSITION_OFFSET, call.getPosition());
                final int firstArgumentIndex = argumentIndex;
                for (int j = 0; j < argumentCount; j++) {
                    // the column behind that of the key has the first number to keep
                    putColumn(argument, isNumber ? numberColumn + 1 + i - planCallCount : argumentColumns.getQuick(argumentIndex++));
                    argument += NativeColumns.COLUMN_SIZE;
                }
                final boolean isSymbolMode = !isNumber
                        && call.getFamily() == AggregateLowering.Family.MODE
                        && argumentCount == 1
                        && ColumnType.isSymbol(rows.getMetadata().getColumnType(argumentColumns.getQuick(firstArgumentIndex)));
                final long modeIsComputed;
                if (isSymbolMode) {
                    final int argCol = argumentColumns.getQuick(firstArgumentIndex);
                    modeIsComputed = argCol < input.getColumnCount() && input.isSymbolTableStatic(argCol) ? 0L : 1L;
                } else {
                    modeIsComputed = 0L;
                }
                for (int j = 0; j < constantCount; j++) {
                    Unsafe.putLong(param, isSymbolMode && j == 1 ? modeIsComputed : constants.getQuick(j));
                    param += Long.BYTES;
                }
            }
            Unsafe.putLong(address + NativeGroups.SPEC_KEYS_OFFSET, address + keysOffset);
            Unsafe.putLong(address + NativeGroups.SPEC_KEY_COUNT_OFFSET, keyCount);
            Unsafe.putLong(address + NativeGroups.SPEC_ORDERED_COUNT_OFFSET, isStream ? 1 : 0);
            Unsafe.putLong(address + NativeGroups.SPEC_CALLS_OFFSET, address + callsOffset);
            Unsafe.putLong(address + NativeGroups.SPEC_CALL_COUNT_OFFSET, callCount);
            Unsafe.putLong(address + NativeGroups.SPEC_IS_BACKWARD_OFFSET, isBackward() ? 1 : 0);
            final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_QUERY_PROGRAM);
            return isStream ? NativeStreamGroups.createSpec(address, allocator) : NativeGroups.createSpec(address, allocator);
        } finally {
            Unsafe.free(address, size, MemoryTag.NATIVE_DEFAULT);
        }
    }

    /**
     * Whether a driver segment may seed its shared {@link FirstObservation} directly from the scan's first timestamp.
     */
    boolean canPeekScanOrigin() {
        return buckets != null && buckets.canPeekScanOrigin();
    }

    /**
     * The shared {@link FirstObservation} handle of this SAMPLE BY grouping, or null.
     */
    @Nullable Handle<FirstObservation> getFirstObservationHandle() {
        return buckets != null ? buckets.getFirstObservationHandle() : null;
    }

    /**
     * Tells {@code run} the input columns read by a single-set hash GROUP BY (keys, arguments, conditions).
     */
    public void describeGroupInputs(NativeRun run) {
        assert sets.size() == 1;
        final RecordMetadata rowMeta = rows.getMetadata();
        final IntHashSet dictCols = getDictionaryColumns();
        final IntList keyCols = sets.getQuick(0).keyColumns;
        for (int i = 0, n = keyCols.size(); i < n; i++) {
            final int col = keyCols.getQuick(i);
            run.read(col, NativeColumns.valueType(rowMeta.getColumnType(col)), dictCols.contains(col));
        }
        for (int i = 0, n = argumentColumns.size(); i < n; i++) {
            final int col = argumentColumns.getQuick(i);
            run.read(col, NativeColumns.valueType(rowMeta.getColumnType(col)), true);
        }
        for (int i = 0, n = conditionColumns.size(); i < n; i++) {
            final int col = conditionColumns.getQuick(i);
            if (col >= 0) {
                run.read(col, NativeColumns.valueType(rowMeta.getColumnType(col)), false);
            }
        }
    }

    /**
     * Whether the kernel writes every output column at its metadata index without omitted {@code NULL} keys,
     * synthetic keys, or virtual {@code GROUPING()} columns.
     */
    public boolean hasIdentityNativeColumns() {
        if (sets.size() != 1) {
            return false;
        }
        final KeySet set = sets.getQuick(0);
        final int colCount = metadata.getColumnCount();
        if (set.keyColumns.size() + calls.size() != colCount) {
            return false;
        }
        for (int i = 0; i < colCount; i++) {
            if (set.nativeColumns.getQuick(i) != i
                    || set.groupings.getQuick(i) >= 0
                    || ColumnType.isNull(metadata.getColumnType(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether output column {@code columnIndex} is a static {@code SYMBOL} passed through directly from an input
     * column rather than computed by the grouping's projection.
     */
    public boolean isPassThroughStaticSymbol(int columnIndex) {
        final int symCol = symbolColumns.getQuick(columnIndex);
        return ColumnType.isSymbol(metadata.getColumnType(columnIndex))
                && metadata.isSymbolTableStatic(columnIndex)
                && symCol >= 0
                && symCol < input.getColumnCount();
    }

    /**
     * Whether any aggregate call in this grouping may read row-order tokens.
     */
    boolean hasTokenReads() {
        for (int i = 0, n = calls.size(); i < n; i++) {
            final AggregateLowering.Family family = calls.getQuick(i).getOverload().getAggregateLowering();
            if (family == null) {
                return true;
            }
            final boolean isOrderIndependent = switch (family) {
                case COUNT_STAR, COUNT, SUM, KSUM, NSUM, MIN, MAX, AVG, AVG_RESCALE,
                     BIT_AND, BIT_OR, BIT_XOR, BOOL_AND, BOOL_OR,
                     VAR_POP, VAR_SAMP, STDDEV_POP, STDDEV_SAMP, COUNT_DISTINCT -> true;
                default -> false;
            };
            if (!isOrderIndependent) {
                return true;
            }
        }
        return false;
    }

    /**
     * The SYMBOL columns of the rows whose texts the calls may read. The keys are equal where those of their column are.
     */
    IntHashSet getDictionaryColumns() {
        final IntHashSet columns = new IntHashSet();
        for (int i = 0, n = argumentColumns.size(); i < n; i++) {
            columns.add(argumentColumns.getQuick(i));
        }
        return columns;
    }

    /**
     * The groups that {@code rowBound} rows make at most, or -1 for any number of rows, which is negative.
     */
    long getGroupBound(long rowBound) {
        if (isSingleGroup()) {
            return 1;
        }
        final int setCount = sets.size();
        // a set without a key has a group of no rows
        return setCount == 1 || numbers != null || rowBound < 0 ? rowBound : Math.max(rowBound, 1) * setCount;
    }

    /**
     * What GROUPING() returns for the groups of set {@code set} as their column {@code index}, one without a
     * {@link GroupColumns#getPlace place} in the output of a kernel, or -1 for a key that is NULL in them.
     */
    int getGrouping(int set, int index) {
        return sets.getQuick(set).groupings.getQuick(index);
    }

    /**
     * The columns that a reader of the groups of set {@code set} takes: {@code columns} of the groups, or all for null.
     */
    GroupColumns getColumns(int set, @Nullable IntHashSet columns) {
        final KeySet keys = sets.getQuick(set);
        return columns == null ? new GroupColumns(keys.nativeColumns, keys.numberPlaces)
                : new GroupColumns(keys.nativeColumns, keys.keyColumns.size() + calls.size() + keys.keptNumberCount(), keys.numberPlaces, keys.numberedKeyCounts, columns);
    }

    /**
     * Whether it takes much longer to read the value of {@code column} of a group than a copy of it, see
     * {@link BatchAggregateCompiler#readsAllValues}.
     */
    public boolean isCostly(int column) {
        return costlyColumns.contains(column);
    }

    /**
     * The columns of the groups.
     */
    public RecordMetadata getMetadata() {
        return metadata;
    }

    /**
     * The numbers of the build rows that the rows have, or null.
     */
    @Nullable BuildRowNumbers getNumbers() {
        return numbers;
    }

    /**
     * The rows of the upstream input (before any {@link InputProjection} added for kernel casts).
     */
    RecordMetadata getInput() {
        return input;
    }

    /**
     * The schema of the upstream input (before any {@link InputProjection} added for kernel casts).
     */
    OutputSchema getSchema() {
        return schema;
    }

    /**
     * The rows to group: those of the input with what the projection adds.
     */
    public RecordMetadata getRows() {
        return rows.getMetadata();
    }

    /**
     * The number of sets of keys that group the rows, each into groups of its own.
     */
    public int getSetCount() {
        return sets.size();
    }

    /**
     * The column of the rows whose symbols column {@code index} of the groups has, or -1 for a column of another type.
     */
    int getSymbolColumn(int index) {
        return symbolColumns.getQuick(index);
    }

    /**
     * Returns the input column index when grouping set {@code set} has a single static {@code SYMBOL} key column
     * passed straight through from the input, or -1 otherwise.
     */
    int getSoleStaticSymbolKeyColumn(int set) {
        final IntList keyColumns = sets.getQuick(set).keyColumns;
        if (keyColumns.size() != 1) {
            return -1;
        }
        final int col = keyColumns.getQuick(0);
        return col >= 0
                && col < input.getColumnCount()
                && ColumnType.isSymbol(input.getColumnType(col))
                && input.isSymbolTableStatic(col)
                ? col : -1;
    }

    /**
     * The columns of the rows with the keys, in the order of the plan.
     */
    public IntList getTupleColumns() {
        return tupleColumns;
    }

    /**
     * Whether the groups of a stream need no more of their rows than the stream key: the calls count them.
     */
    boolean hasOnlyStreamKey() {
        for (int i = 0, n = conditionColumns.size(); i < n; i++) {
            if (conditionColumns.getQuick(i) >= 0) {
                return false;
            }
        }
        return isStream && argumentColumns.size() == 0 && sets.getQuick(0).keyColumns.size() == 1;
    }

    /**
     * Whether this keyed grouping only counts distinct groups without retaining partitions.
     */
    public boolean isCountOnly() {
        return isCountOnly;
    }

    /**
     * See {@link #isMorselOrdered(AggregatePlan)}.
     */
    public boolean isMorselOrdered() {
        return isMorselOrdered;
    }

    /**
     * The columns of the input holding the arguments of the aggregate calls, in call order.
     */
    public IntList getArgumentColumns() {
        return argumentColumns;
    }

    /**
     * The output columns read by upstream operators, or null when every output column is read.
     */
    @Nullable IntHashSet getReadColumns() {
        return readColumns;
    }

    /**
     * Whether any read column of the groups has values of a varying size, which a batch may leave where the groups have them.
     */
    boolean hasReadVarSizeColumns() {
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (isColumnRead(i) && ColumnType.isVarSize(metadata.getColumnType(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a column of the groups has values of a varying size, which a batch may leave where the groups have them.
     */
    boolean hasVarSizeColumns() {
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (ColumnType.isVarSize(metadata.getColumnType(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a stream GROUP BY reversed a forward scan of its input, so rows arrive from the last of their table to
     * the first and row order within each group must be inverted back, see {@link AggregatePlan#isStreamInputReversed()}.
     */
    boolean isBackward() {
        return plan instanceof AggregatePlan aggregate && aggregate.isStreamInputReversed();
    }

    /**
     * Whether output column {@code column} is read by an upstream operator.
     */
    boolean isColumnRead(int column) {
        return readColumns == null || readColumns.contains(column);
    }

    /**
     * Whether this single-group aggregate may be answered directly from Parquet row-group column statistics,
     * see {@link ParquetMetadataAgg}.
     */
    boolean isParquetMetadataAgg() {
        return isParquetMetadataAgg;
    }

    /**
     * Whether the groups tell no more than the number of the rows: there is one, and its calls count them.
     */
    boolean isRowCount() {
        return isRowCount;
    }

    /**
     * Whether this single-group aggregate consists solely of unfiltered {@code count_distinct(sym)} over static
     * {@code SYMBOL} input columns, see {@link CountDistinctSymbol}.
     */
    boolean isSymbolDistinctCount() {
        return isSymbolDistinctCount;
    }

    /**
     * Whether this single-group aggregate consists solely of unfiltered designated-timestamp endpoint and count calls,
     * see {@link TimestampEndpoints}.
     */
    boolean isTimestampEndpoints() {
        return isTimestampEndpoints;
    }

    boolean isTimestampInputBackward() {
        return isTimestampInputBackward;
    }

    int getTimestampEndpointColumn() {
        return timestampEndpointColumn;
    }

    ObjList<FunctionExpression> getCalls() {
        return calls;
    }

    /**
     * Whether this grouping computes any pre-aggregation filter or expression projection columns.
     */
    public boolean hasProjection() {
        return !conditions.isEmpty() || !rows.isEmpty();
    }

    /**
     * Whether any output column of the groups has {@link ColumnType#RECORD} type.
     */
    public boolean hasRecordColumns() {
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (ColumnType.tagOf(metadata.getColumnType(i)) == ColumnType.RECORD) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether one kernel object has all groups of an execution, and every column of them.
     */
    public boolean isRetainable() {
        for (int i = 0, n = sets.size(); i < n; i++) {
            if (sets.getQuick(i).nativeColumns.contains(-1)) {
                return false;
            }
        }
        return sets.size() == 1 || numbers != null;
    }

    boolean isSingleGroup() {
        return sets.size() == 1 && sets.getQuick(0).keyColumns.size() == 0;
    }

    /**
     * Whether this grouping supports probe-only admission capping for unordered {@code GROUP BY ... LIMIT N}.
     * Rejects unkeyed, multi-set, stream, count-only, morsel-ordered, row-numbered, text-limited, order-merging,
     * growing-state, and update-failing aggregates.
     */
    boolean supportsAdmissionCap() {
        if (sets.size() != 1
                || isSingleGroup()
                || isStream
                || isCountOnly
                || isRowCount
                || isSymbolDistinctCount
                || isTimestampEndpoints
                || isMorselOrdered
                || numbers != null
                || textLimits != null
                || calls.size() == 0) {
            return false;
        }
        for (int i = 0, n = calls.size(); i < n; i++) {
            final FunctionExpression call = calls.getQuick(i);
            final AggregateLowering.Family family = call.getOverload().getAggregateLowering();
            if (family == null || BatchAggregateCompiler.mergesInOrder(call)) {
                return false;
            }
            final boolean isDisallowed = switch (family) {
                case APPROX_COUNT_DISTINCT, APPROX_MEDIAN, APPROX_PERCENTILE, ARRAY_AGG, ARRAY_ELEM_AVG,
                     ARRAY_ELEM_MAX, ARRAY_ELEM_MIN, ARRAY_ELEM_SUM, AVG_RESCALE, COUNT_DISTINCT, MODE,
                     PERCENTILE_CONT, PERCENTILE_DISC, SPARKLINE, STRING_AGG, STRING_DISTINCT_AGG, TWAP -> true;
                case FIRST, FIRST_NOT_NULL, LAST, LAST_NOT_NULL, ARG_MIN, ARG_MAX ->
                        ColumnType.isArray(call.getDataType()) || ColumnType.isVarSize(call.getDataType());
                case MIN, MAX -> ColumnType.isVarSize(call.getDataType());
                case SUM, AVG -> ColumnType.isDecimal(call.getDataType());
                default -> false;
            };
            if (isDisallowed) {
                return false;
            }
        }
        return true;
    }

    /**
     * What computes the stream key for one driver of an execution, which the caller owns, or null when the rows have it as a
     * column.
     */
    @Nullable StreamKey newStreamKey(ExecutionScope scope) throws SqlException {
        if (buckets != null) {
            return buckets.newBuckets(scope);
        }
        if (streamKey == null) {
            return null;
        }
        return new StreamKey.Expression(NativeExpression.newState(new ObjList<>(streamKey), null, schema,
                scope.getFunctionInstantiator(), scope.getExecutionContext(), scope.getMemory()));
    }

    /**
     * Pairs of (output column, first-argument position) for calls that limit the total bytes of their texts, or null.
     */
    public @Nullable IntList textLimits() {
        return textLimits;
    }

    /**
     * Adds the calls of the plan, with the columns that they read and those of their results.
     */
    private void addCalls() throws SqlException {
        final ObjList<FunctionExpression> filteredCalls = plan.getAggregates();
        final int keyCount = plan.getGroupingExpressions().size();
        final OutputSchema output = plan.getOutput();
        final boolean isInterpolated = plan instanceof SampleByPlan sample && sample.isLinearFill();
        BitSet compactCandidates = null;
        BitSet nonCompactColumns = null;
        for (int i = 0, n = filteredCalls.size(); i < n; i++) {
            FunctionExpression call = BatchAggregateCompiler.withKernel(filteredCalls.getQuick(i));
            if (isInterpolated && BatchAggregateCompiler.interpolation(call) == BatchAggregateCompiler.Interpolation.STATE) {
                call = BatchAggregateCompiler.withState(call);
            }
            final int type = isInterpolated ? call.getDataType() : output.getColumnType(keyCount + i);
            if (isGrouping(call)) {
                addGrouping((AggregatePlan) plan, call);
                layOut(new TableColumnMetadata(nameOf(keyCount + i), type), -1);
                continue;
            }
            BoundExpression condition = AggregateFilters.condition(filteredCalls.getQuick(i), call.getArgumentCount());
            if (guardColumns.getQuick(i) >= 0) {
                condition = new ColumnExpression().of(schema.getColumnId(guardColumns.getQuick(i)), ColumnType.BOOLEAN, condition.getPosition());
            }
            conditionColumns.add(condition != null ? rows.columnOf(condition, ColumnType.BOOLEAN, "filter") : -1);
            final int firstArgument = argumentColumns.size();
            final IntList types = BatchAggregateCompiler.argumentTypes(call, plan.getChild());
            final AggregateLowering.Family family = call.getOverload().getAggregateLowering();
            final boolean isCompactReader = family == AggregateLowering.Family.SUM
                    || family == AggregateLowering.Family.AVG
                    || family == AggregateLowering.Family.AVG_RESCALE;
            for (int j = 0, m = types.size(); j < m; j++) {
                final BoundExpression argument = call.argumentAt(j);
                int argumentType = AggregateArguments.valueType(types.getQuick(j), argument);
                // nothing computes a value for a row the condition keeps out
                final int column;
                final int inputSymbolCol = ColumnType.isSymbol(argumentType) && argument instanceof ColumnExpression col
                        ? schema.getColumnIndexById(col.getColumnId()) : -1;
                if (inputSymbolCol >= 0 && ColumnType.isSymbol(input.getColumnType(inputSymbolCol))) {
                    column = inputSymbolCol;
                } else if (condition == null || argument instanceof ColumnExpression col && !col.isCast()) {
                    column = rows.columnOf(argument, argumentType, "argument");
                } else if (ColumnType.isSymbol(argumentType)
                        && (family == AggregateLowering.Family.COUNT_DISTINCT || family == AggregateLowering.Family.STRING_DISTINCT_AGG)) {
                    argumentType = ColumnType.STRING;
                    column = rows.columnOf(AggregateFilters.where(condition, argument, argument.getPosition()), argumentType, "argument");
                } else if (ColumnType.isSymbol(argumentType)) {
                    column = rows.columnOf(AggregateFilters.whereSymbol(condition, argument, argument.getPosition()), argumentType, "argument");
                } else {
                    column = rows.columnOf(AggregateFilters.where(condition, argument, argument.getPosition()), argumentType, "argument");
                }
                argumentColumns.add(column);
                if (column >= input.getColumnCount() && ColumnType.isDecimal(argumentType) && ColumnType.sizeOf(argumentType) > Long.BYTES) {
                    if (isCompactReader) {
                        if (compactCandidates == null) {
                            compactCandidates = new BitSet();
                        }
                        compactCandidates.set(column);
                    } else {
                        if (nonCompactColumns == null) {
                            nonCompactColumns = new BitSet();
                        }
                        nonCompactColumns.set(column);
                    }
                }
            }
            for (int j = 0, m = sets.size(); j < m; j++) {
                final KeySet set = sets.getQuick(j);
                set.add(set.keyColumns.size() + calls.size(), -1);
            }
            calls.add(call);
            if (BatchAggregateCompiler.readsAllValues(call)) {
                costlyColumns.add(metadata.getColumnCount());
            }
            if (BatchAggregateCompiler.limitsTexts(call)) {
                if (textLimits == null) {
                    textLimits = new IntList(2);
                }
                textLimits.add(metadata.getColumnCount());
                textLimits.add(call.argumentAt(0).getPosition());
            }
            // a SYMBOL that a call picks from a column has the symbols of that column
            final int symbols = ColumnType.isSymbol(type) ? argumentColumns.getQuick(firstArgument) : -1;
            final boolean isStatic = symbols >= 0 && symbols < input.getColumnCount() && input.isSymbolTableStatic(symbols);
            layOut(new TableColumnMetadata(nameOf(keyCount + i), type, IndexType.NONE, 0, isStatic, null), symbols);
        }
        if (compactCandidates != null) {
            for (int i = 0, n = tupleColumns.size(); i < n; i++) {
                compactCandidates.unset(tupleColumns.getQuick(i));
            }
            for (int i = 0, n = sets.size(); i < n; i++) {
                final IntList keyCols = sets.getQuick(i).keyColumns;
                for (int j = 0, m = keyCols.size(); j < m; j++) {
                    compactCandidates.unset(keyCols.getQuick(j));
                }
            }
            if (nonCompactColumns != null) {
                for (int c = input.getColumnCount(), n = rows.getMetadata().getColumnCount(); c < n; c++) {
                    if (nonCompactColumns.get(c)) {
                        compactCandidates.unset(c);
                    }
                }
            }
            for (int c = input.getColumnCount(), n = rows.getMetadata().getColumnCount(); c < n; c++) {
                if (compactCandidates.get(c)) {
                    rows.markCompact(c);
                }
            }
        }
    }

    /**
     * Adds the conditions that a projection computes ahead of the values that they {@link #guards guard}.
     */
    private void addConditions() {
        final ObjList<FunctionExpression> aggregates = plan.getAggregates();
        for (int i = 0, n = aggregates.size(); i < n; i++) {
            final FunctionExpression call = aggregates.getQuick(i);
            final int argumentCount = call.withoutAggregateFilters().getArgumentCount();
            final BoundExpression condition = AggregateFilters.condition(call, argumentCount);
            guardColumns.add(guards(condition, call, argumentCount) ? conditions.addDistinct(condition, ColumnType.BOOLEAN, "filter") : -1);
        }
    }

    /**
     * Adds {@code call}, a GROUPING() of {@code plan}, whose result is the same for all groups of a set.
     */
    private void addGrouping(AggregatePlan plan, FunctionExpression call) {
        final IntList keys = new IntList(call.getArgumentCount());
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            keys.add(LogicalPlans.groupingArgumentKeyIndex(plan, call.argumentAt(i)));
        }
        for (int i = 0, n = sets.size(); i < n; i++) {
            // a plan without grouping sets rolls no key up
            sets.getQuick(i).add(-1, plan.hasGroupingSets() ? LogicalPlans.groupingBitmask(keys, plan.getGroupingSets().getQuick(i)) : 0);
        }
    }

    /**
     * Adds the groups by the keys {@code keys}, or by every key for null, {@code firstKey} before the others unless
     * negative.
     */
    private void addKeySet(@Nullable IntList keys, int firstKey) {
        final KeySet set = new KeySet();
        if (firstKey >= 0) {
            set.keyColumns.add(tupleColumns.getQuick(firstKey));
        }
        boolean hasKey = false;
        for (int i = 0, n = tupleColumns.size(); i < n; i++) {
            if (keys != null && !keys.contains(i)) {
                set.add(-1, -1);
                continue;
            }
            hasKey = true;
            if (i == firstKey) {
                set.add(0, -1);
            } else if (ColumnType.isNull(metadata.getColumnType(i))) {
                // the kernels know no value of this type
                set.add(-1, -1);
            } else {
                set.addKey(tupleColumns.getQuick(i));
            }
        }
        if (hasKey && set.keyColumns.size() == 0) {
            // no row, no group: groups without a key have one of no rows
            set.keyColumns.add(rows.columnOf(new ConstantExpression().ofInt(0, plan.getPosition()), ColumnType.INT, "key"));
        }
        sets.add(set);
    }

    /**
     * Adds the groups by the number of the build row, which leads to the {@code keyCount} keys. A reader of the groups adds
     * these behind the results, see {@link HashGroupsReader}.
     */
    private void addNumberSet(int keyCount) {
        final KeySet set = new KeySet();
        for (int i = 0; i < keyCount; i++) {
            set.add(-1, -1);
        }
        set.keyColumns.add(numberColumn);
        sets.add(set);
    }

    /**
     * Fills the specification in for {@code plan}. {@code streamColumn}: the column from which the kernel computes the stream
     * key, or negative where it does not.
     */
    private GroupSpec group(AggregatePlan plan, int streamColumn) throws SqlException {
        final ObjList<BoundExpression> keys = plan.getGroupingExpressions();
        final OutputSchema output = plan.getOutput();
        final int streamIndex = isStream ? plan.getStreamKeyIndex() : -1;
        for (int i = 0, n = keys.size(); i < n; i++) {
            final BoundExpression key = keys.getQuick(i);
            final int type = key.getDataType();
            final boolean isComputedByKernel = i == streamIndex && streamColumn >= 0;
            final int column = isComputedByKernel ? streamColumn : rows.columnOf(key, type, "key");
            tupleColumns.add(column);
            if (column < input.getColumnCount() && !isComputedByKernel) {
                layOutKey(nameOf(i), column);
            } else {
                layOut(new TableColumnMetadata(nameOf(i), type, IndexType.NONE, 0, output.isSymbolTableStatic(i),
                        PlanMetadata.computedFields(type, output, i)), ColumnType.isSymbol(type) ? column : -1);
            }
        }
        final ObjList<IntList> keySets = plan.getGroupingSets();
        if (keySets.size() == 0) {
            addKeySet(null, streamIndex);
        }
        if (numbers != null) {
            addNumberSet(keys.size());
        }
        for (int i = 0, n = keySets.size(); i < n; i++) {
            addKeySet(keySets.getQuick(i), -1);
        }
        addCalls();
        if (numbers != null) {
            sets.getQuick(NUMBER_SET).placeNumbers(numbers, calls.size());
        }
        metadata.setTimestampIndex(PhysicalProperties.timestampIndex(plan));
        if (!isStream && !isCountOnly && plan.hasReadOutputColumns()) {
            final IntList read = plan.getReadOutputColumns();
            final IntHashSet readSet = new IntHashSet(read.size());
            for (int i = 0, n = read.size(); i < n; i++) {
                readSet.add(read.getQuick(i));
            }
            if (plan.getStreamKeyIndex() >= 0) {
                readSet.add(plan.getStreamKeyIndex());
            }
            if (readSet.size() < metadata.getColumnCount()) {
                this.readColumns = readSet;
            }
        }
        return this;
    }

    /**
     * The groups have one more column.
     */
    private void layOut(TableColumnMetadata column, int symbolColumn) {
        metadata.add(column);
        symbolColumns.add(symbolColumn);
    }

    /**
     * The next column of the groups is a key, column {@code column} of the input, whose metadata it keeps.
     */
    private void layOutKey(String name, int column) {
        layOut(TableColumnMetadata.copyOf(input, column, name), ColumnType.isSymbol(input.getColumnType(column)) ? column : -1);
    }

    private String nameOf(int column) {
        return PlanRules.uniqueName(metadata, LogicalPlans.outputColumnName(plan, column));
    }

    private void putColumn(long address, int column) {
        NativeColumns.putColumn(address, column, rows.getMetadata().getColumnType(column));
    }

    /**
     * The column of the rows from which the kernel can compute {@code key}, the stream key, or -1 for one that it reads from a
     * column: it evaluates the key for some rows alone, so the key does not fail, and depends on nothing but that column.
     */
    private int streamKeyInput(BoundExpression key, ExpressionPlanData planData, ExecutionScope scope) throws SqlException {
        if (key instanceof ColumnExpression || BatchOpen.canSuspend(key, null)) {
            return -1;
        }
        final NativeExpression program = scope.planProgram(planData, new ObjList<>(key), null, schema);
        final boolean isComputable = program.canReadAhead() && program.isSelfContained() && program.getColumns().size() == 1
                && !ColumnType.isSymbol(program.getColumnTypes().getQuick(0));
        return isComputable ? program.getColumns().getQuick(0) : -1;
    }

    /**
     * The keys of one set of groups.
     */
    private static final class KeySet {
        // by column of the groups: what a GROUPING() returns, or -1 for another column
        private final IntList groupings = new IntList();
        // of the keys in the order in which the kernels take them
        private final IntList keyColumns = new IntList();
        // by column of the groups: its place among the columns that a kernel returns, which are the keys, then the results,
        // or -1 for one that it does not know
        private final IntList nativeColumns = new IntList();
        // of groups by number, by build that has keys: the place of its numbers among these columns
        private final IntList numberPlaces = new IntList();
        // and the keys that they lead to
        private final IntList numberedKeyCounts = new IntList();

        private void add(int nativeColumn, int grouping) {
            nativeColumns.add(nativeColumn);
            groupings.add(grouping);
        }

        private void addKey(int column) {
            add(keyColumns.size(), -1);
            keyColumns.add(column);
        }

        /**
         * The numbers that a group by number has besides its key.
         */
        private int keptNumberCount() {
            return Math.max(numberPlaces.size() - 1, 0);
        }

        /**
         * Tells where the kernels write {@code numbers} and the keys that they lead to: the numbers of the first build are
         * the key of the groups, those of the others come behind the {@code callCount} results, and the keys behind these.
         */
        private void placeNumbers(BuildRowNumbers numbers, int callCount) {
            for (int i = 0, n = numbers.getBuilds().size(); i < n; i++) {
                final BuildRowNumbers.Build build = numbers.getBuilds().getQuick(i);
                if (build.hasKeys()) {
                    numberPlaces.add(numberPlaces.size() == 0 ? 0 : callCount + numberPlaces.size());
                    numberedKeyCounts.add(build.getKeyCount());
                }
            }
            for (int i = 0, n = numbers.getKeyCount(); i < n; i++) {
                nativeColumns.setQuick(i, callCount + numberPlaces.size() + numbers.getKeyPlace(i));
            }
        }
    }
}
