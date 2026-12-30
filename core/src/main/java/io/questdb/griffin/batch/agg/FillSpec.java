/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

import io.questdb.griffin.batch.BatchDelivery;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.expr.NativeExpressionLowering;
import io.questdb.griffin.batch.expr.PhysicalCast;
import io.questdb.griffin.batch.expr.PhysicalColumnSelection;
import io.questdb.griffin.batch.plan.BatchAggregatePlanner;
import io.questdb.griffin.batch.plan.Parallelism;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeFills;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.groupby.SampleByFillGrid;
import io.questdb.griffin.engine.groupby.TimestampSamplerFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FillMode;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.plan.BatchAggregatePlanner.gridFunction;

/**
 * What a plan knows of a FILL: what it puts into each column of the rows it adds, see {@link NativeFills}, and the grid
 * of its buckets, those of a {@link FillPlan} or of the SAMPLE BY that performs the fill itself, with LINEAR or as FILL
 * states for each aggregate. Each execution builds the functions of the values and of the grid again, see
 * {@link NativeFill}.
 * <p>
 * The kernel makes no symbol, so a SYMBOL column that fills with a text is a STRING in the rows it reads and returns, and
 * a cast on either side of the fill converts it, see {@link #addInput} and {@link #addOutput}.
 */
public final class FillSpec implements RoundsSpec {
    // the rows with data
    private final RecordMetadata base;
    private final IntList fills;
    // the column of the bucket when the plan does not return it, or -1
    private final int hiddenColumn;
    private final RecordMetadata input;
    private final boolean isDataFirst;
    private final boolean isGridWaiting;
    private final RecordMetadata output;
    // the FILL, or null for that of sampleBy
    private final @Nullable FillPlan plan;
    // the columns of output with the types of the plan
    private final RecordMetadata result;
    private final @Nullable SampleByPlan sampleBy;
    private final OutputSchema schema;
    // the column that each FILL_PREVIOUS repeats
    private final IntList sources;
    private final long stride;
    private final char unit;
    // the call that a linear fill cannot interpolate, or null
    private final @Nullable String unsupportedFunction;
    // the expression of the value of each FILL_CONSTANT, or null
    private final ObjList<BoundExpression> values;

    private FillSpec(OutputSchema schema, RecordMetadata base, int timestampIndex, int hiddenColumn, IntList fills, IntList sources,
                     ObjList<BoundExpression> values, boolean isDataFirst, long stride, char unit, @Nullable FillPlan plan, @Nullable SampleByPlan sampleBy,
                     @Nullable String unsupportedFunction) {
        this.schema = schema;
        this.base = base;
        this.hiddenColumn = hiddenColumn;
        this.fills = fills;
        this.sources = sources;
        this.values = values;
        this.isDataFirst = isDataFirst;
        this.stride = stride;
        this.unit = unit;
        this.plan = plan;
        this.sampleBy = sampleBy;
        this.unsupportedFunction = unsupportedFunction;
        this.isGridWaiting = plan != null
                ? BatchAggregatePlanner.isGridWaiting(plan.getTimezone(), plan.getOffset(), plan.getFrom(), plan.getTo()) || BatchOpen.canSuspend(groupCount(plan), null)
                : SampleBySpec.isGridWaiting(sampleBy);
        final GenericRecordMetadata read = new GenericRecordMetadata();
        final GenericRecordMetadata written = new GenericRecordMetadata();
        final GenericRecordMetadata restored = new GenericRecordMetadata();
        boolean hasTexts = false;
        for (int i = 0, n = base.getColumnCount(); i < n; i++) {
            final TableColumnMetadata column = base.getColumnMetadata(i);
            final String name = base.getColumnName(i);
            if (ColumnType.isSymbol(base.getColumnType(i)) && fills.getQuick(i) == NativeFills.FILL_CONSTANT) {
                hasTexts = true;
                read.add(new TableColumnMetadata(name, ColumnType.STRING));
                written.add(new TableColumnMetadata(name, ColumnType.STRING));
                restored.add(new TableColumnMetadata(name, ColumnType.SYMBOL, IndexType.NONE, 0, false, null));
            } else {
                final TableColumnMetadata filled = fills.getQuick(i) == NativeFills.FILL_WAY ? new TableColumnMetadata(name, ColumnType.DOUBLE) : column;
                read.add(column);
                written.add(filled);
                restored.add(filled);
            }
        }
        read.setTimestampIndex(timestampIndex);
        written.setTimestampIndex(timestampIndex);
        restored.setTimestampIndex(timestampIndex);
        this.input = hasTexts ? read : base;
        this.output = written;
        this.result = hasTexts ? restored : written;
    }

    /**
     * Whether {@code stage}, over rows of {@code input}, is a FILL, or a SAMPLE BY that fills itself, that has keys.
     */
    public static boolean isKeyed(LogicalPlan stage, RecordMetadata input) {
        return switch (stage) {
            case FillPlan fill ->
                    grouping(fill).getGroupingExpressions().size() > 1 || fill.getModes().contains(FillMode.KEY);
            case SampleByPlan sample -> !sample.isFillNone() && isKeyed(sample, input);
            default -> false;
        };
    }

    /**
     * Whether {@code stage} executes through {@link KeyedFill} (rounds): every keyed FILL, plus any unkeyed FILL when
     * the plan is parallel, the consumer does not stop at a brief LIMIT, and the input does not evaluate an observed
     * driving expression (which must stream incrementally via {@link BatchFill}).
     */
    public static boolean isParallelizable(LogicalPlan stage, RecordMetadata input, BatchDelivery delivery, Parallelism parallelism, boolean hasObservedInput) {
        return switch (stage) {
            case FillPlan fill ->
                    isKeyed(fill, input) || parallelism.isParallel() && !delivery.isBrief() && !hasObservedInput;
            case SampleByPlan sample -> !sample.isFillNone()
                    && (isKeyed(sample, input) || parallelism.isParallel() && !delivery.isBrief() && !hasObservedInput);
            default -> false;
        };
    }

    /**
     * The fill of {@code plan} over rows of {@code base}.
     */
    public static FillSpec of(FillPlan plan, RecordMetadata base) throws SqlException {
        checkGridRoutes(plan.getFrom(), plan.getTo(), plan.getOffset(), plan.getTimezone(), groupCount(plan));
        final OutputSchema input = plan.getChild().getOutput();
        final int columnCount = base.getColumnCount();
        final int timestampIndex = input.getColumnIndexById(plan.getTimestampColumnId());
        final IntList fills = new IntList(columnCount);
        fills.setAll(columnCount, NativeFills.FILL_KEY);
        fills.setQuick(timestampIndex, NativeFills.FILL_BUCKET);
        final IntList sources = new IntList(columnCount);
        sources.setAll(columnCount, 0);
        final ObjList<BoundExpression> values = new ObjList<>(columnCount);
        values.setPos(columnCount);
        for (int i = 0, n = plan.getTargetColumnIds().size(); i < n; i++) {
            final int column = input.getColumnIndexById(plan.getTargetColumnIds().getQuick(i));
            assert column >= grouping(plan).getGroupingExpressions().size();
            final FillMode mode = plan.getModes().getQuick(i);
            switch (mode) {
                case KEY -> {
                    // a GROUPING() of grouping sets
                }
                case PREV, PREV_COLUMN -> {
                    fills.setQuick(column, NativeFills.FILL_PREVIOUS);
                    sources.setQuick(column, mode == FillMode.PREV ? column : input.getColumnIndexById(plan.getSourceColumnIds().getQuick(i)));
                }
                default -> setValue(fills, values, column, mode, plan.getValues().getQuick(i));
            }
        }
        // the keys of a bucket of a SAMPLE BY follow the order of their first rows
        return new FillSpec(input, base, timestampIndex, -1, fills, sources, values, !(plan.getChild() instanceof SampleByPlan), plan.getStride(),
                plan.getPeriodUnit(), plan, null, null);
    }

    /**
     * The fill that {@code plan} performs itself over its groups, rows of {@code base}, whose timestamp column has the
     * buckets: behind the keys when the plan does not return it, see {@link GroupSpec#ofSampleBy}. A linear fill reads the
     * state of a call in place of its result where it interpolates that, see {@link BatchAggregateCompiler.Interpolation}.
     */
    public static FillSpec ofSampleBy(SampleByPlan plan, RecordMetadata base) throws SqlException {
        checkGridRoutes(plan.getFrom(), plan.getTo(), plan.getOffset(), plan.getTimezone(), null);
        final boolean isInterpolated = plan.isLinearFill();
        final int columnCount = base.getColumnCount();
        final int keyCount = columnCount - plan.getAggregates().size();
        // the first call that a linear fill cannot interpolate, which fails each execution
        String unsupportedFunction = null;
        if (isInterpolated) {
            // legacy rejects the aggregates it would interpolate through their values, before any other
            for (int i = keyCount; i < columnCount; i++) {
                final FunctionExpression call = plan.getAggregates().getQuick(i - keyCount);
                final int type = base.getColumnType(i);
                switch (BatchAggregateCompiler.interpolation(call)) {
                    case NONE ->
                            unsupportedFunction = unsupportedFunction != null ? unsupportedFunction : call.getUnsupportedInterpolationFunction();
                    case RESULT -> {
                        if (!isInterpolatedNumber(type)) {
                            throw SqlException.$(call.getPosition(), "Unsupported interpolation type: ").put(ColumnType.nameOf(type));
                        }
                    }
                    case STATE -> {
                    }
                }
            }
        }
        final IntList fills = new IntList(columnCount);
        fills.setAll(columnCount, NativeFills.FILL_KEY);
        fills.setQuick(base.getTimestampIndex(), NativeFills.FILL_BUCKET);
        final IntList sources = new IntList(columnCount);
        sources.setAll(columnCount, 0);
        final ObjList<BoundExpression> values = new ObjList<>(columnCount);
        values.setPos(columnCount);
        for (int i = keyCount; i < columnCount; i++) {
            final FunctionExpression call = plan.getAggregates().getQuick(i - keyCount);
            final int type = base.getColumnType(i);
            final BatchAggregateCompiler.Interpolation interpolation = isInterpolated ? BatchAggregateCompiler.interpolation(call) : null;
            // what a call that fails each execution fills with, no one reads
            final FillMode mode = interpolation == BatchAggregateCompiler.Interpolation.NONE ? FillMode.PREV
                    : isInterpolated ? FillMode.LINEAR : plan.getFillModes().getQuick(i - keyCount);
            if (interpolation == BatchAggregateCompiler.Interpolation.STATE) {
                fills.setQuick(i, NativeFills.FILL_WAY);
            } else if (mode == FillMode.LINEAR && (isInterpolatedNumber(type) || ColumnType.tagOf(type) == ColumnType.CHAR)) {
                // a LINEAR among other fills interpolates a CHAR too, as legacy's interpolating wrapper reads it
                fills.setQuick(i, NativeFills.FILL_LINEAR);
            } else if (mode == FillMode.LINEAR && ColumnType.isArray(type)) {
                throw SqlException.$(call.getPosition(), "Unsupported interpolation type: ").put(ColumnType.nameOf(type));
            } else if (mode == FillMode.LINEAR || mode == FillMode.PREV) {
                // and it repeats the previous value of the types it cannot interpolate
                fills.setQuick(i, NativeFills.FILL_PREVIOUS);
                sources.setQuick(i, i);
            } else {
                setValue(fills, values, i, mode, plan.getFillValues().getQuick(i - keyCount));
            }
        }
        return new FillSpec(plan.getChild().getOutput(), base, base.getTimestampIndex(),
                columnCount > plan.getOutput().getColumnCount() ? plan.getGroupingExpressions().size() : -1, fills, sources, values, false,
                plan.getStride(), plan.getPeriodUnit(), null, plan, unsupportedFunction);
    }

    /**
     * The number of the last groups when the FILL reads no others, see {@link NativeFill}, or null.
     */
    private static @Nullable BoundExpression groupCount(FillPlan plan) {
        LogicalPlan input = plan.getChild();
        while (input instanceof SortPlan) {
            input = input.inputAt(0);
        }
        return input instanceof LimitPlan limit ? limit.getLo() : null;
    }

    /**
     * The GROUP BY whose groups the FILL reads, or some of them: those that pass a filter, or the last ones, which a sort
     * puts back in order.
     */
    private static GroupingPlan grouping(FillPlan plan) {
        LogicalPlan input = plan.getChild();
        while (input instanceof FilterPlan || input instanceof LimitPlan || input instanceof SortPlan) {
            input = input.inputAt(0);
        }
        return (GroupingPlan) input;
    }

    private static boolean isInterpolatedNumber(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT,
                 ColumnType.DOUBLE -> true;
            default -> false;
        };
    }

    /**
     * Whether {@code plan} groups by more than the bucket: the timestamp is one key at most.
     */
    private static boolean isKeyed(SampleByPlan plan, RecordMetadata input) {
        final int timestampIndex = BatchAggregatePlanner.timestampIndex(plan, input);
        final OutputSchema schema = plan.getChild().getOutput();
        final ObjList<BoundExpression> keys = plan.getGroupingExpressions();
        for (int i = 0, n = keys.size(); i < n; i++) {
            // the binder admits column keys only
            if (schema.getColumnIndexById(((ColumnExpression) keys.getQuick(i)).getColumnId()) != timestampIndex) {
                return true;
            }
        }
        return false;
    }

    private static void checkGridRoutes(
            @Nullable BoundExpression from,
            @Nullable BoundExpression to,
            @Nullable BoundExpression offset,
            @Nullable BoundExpression timezone,
            @Nullable BoundExpression groupCount
    ) throws SqlException {
        if (from != null) {
            NativeExpressionLowering.checkBatchRoutes(from);
        }
        if (to != null) {
            NativeExpressionLowering.checkBatchRoutes(to);
        }
        if (offset != null) {
            NativeExpressionLowering.checkBatchRoutes(offset);
        }
        if (timezone != null) {
            NativeExpressionLowering.checkBatchRoutes(timezone);
        }
        if (groupCount != null) {
            NativeExpressionLowering.checkBatchRoutes(groupCount);
        }
    }

    /**
     * Has {@code column} fill with {@code value}, or with NULL where {@code mode} or the value is that.
     */
    private static void setValue(IntList fills, ObjList<BoundExpression> values, int column, FillMode mode, BoundExpression value) throws SqlException {
        final boolean isNull = mode == FillMode.NULL || value instanceof ConstantExpression constant && ColumnType.tagOf(constant.getDataType()) == ColumnType.NULL;
        if (!isNull && value != null) {
            NativeExpressionLowering.checkBatchRoutes(value);
        }
        fills.setQuick(column, isNull ? NativeFills.FILL_NULL : NativeFills.FILL_CONSTANT);
        values.setQuick(column, isNull ? null : value);
    }

    @Override
    public RecordMetadata addInput(ObjList<PhysicalOperator<?>> stages, ExecutionScope scope) throws SqlException {
        if (input != base) {
            final PhysicalCast cast = PhysicalCast.of(base, input, 0, false, null, scope);
            cast.joinNext();
            stages.add(cast);
        }
        return input;
    }

    @Override
    public RecordMetadata addOutput(ObjList<PhysicalOperator<?>> stages, ExecutionScope scope) throws SqlException {
        if (result != output) {
            stages.add(PhysicalCast.of(output, result, 0, false, null, scope));
        }
        if (hiddenColumn < 0) {
            return result;
        }
        final GenericRecordMetadata visible = new GenericRecordMetadata();
        final IntList columns = new IntList(result.getColumnCount() - 1);
        for (int i = 0, n = result.getColumnCount(); i < n; i++) {
            if (i != hiddenColumn) {
                visible.add(result.getColumnMetadata(i));
                columns.add(i);
            }
        }
        stages.add(new PhysicalColumnSelection(visible, columns));
        return visible;
    }

    /**
     * The rows with data.
     */
    @Override
    public RecordMetadata getBase() {
        return base;
    }

    @Override
    public String getOrder() {
        return "restores bucket order";
    }

    @Override
    public RecordMetadata getOutput() {
        return output;
    }

    @Override
    public RoundsKernel newKernel(@Nullable DriverSegment rows, ExecutionScope scope) throws SqlException {
        final ExecutionMemory memory = scope.getMemory();
        return new KeyedFill(newFill(scope, memory), memory);
    }

    /**
     * Whether it fills the buckets of each key.
     */
    public boolean isKeyed() {
        return fills.contains(NativeFills.FILL_KEY);
    }

    /**
     * Whether this fill declares explicit FROM or TO range bounds that may expand a small input into many buckets.
     */
    boolean hasExplicitRangeBounds() {
        return plan != null
                ? (plan.getFrom() != null || plan.getTo() != null)
                : (sampleBy.getFrom() != null || sampleBy.getTo() != null);
    }

    /**
     * Conservative minimum duration of one output bucket in the output timestamp column's units (micros or nanos),
     * or {@code 0} if unknown.
     */
    long minBucketStep() {
        if (stride <= 0) {
            return 0;
        }
        final int tsIndex = output.getTimestampIndex();
        if (tsIndex < 0) {
            return 0;
        }
        final long second = ColumnType.isTimestampNano(output.getColumnType(tsIndex)) ? 1_000_000_000L : 1_000_000L;
        final long unitDuration = switch (unit) {
            case 'n' -> 1L;
            case 'U' -> second / 1_000_000L;
            case 'T' -> second / 1_000L;
            case 's' -> second;
            case 'm' -> 60L * second;
            case 'h' -> 3_600L * second;
            case 'd' -> 86_400L * second;
            case 'w' -> 7L * 86_400L * second;
            case 'M' -> 28L * 86_400L * second;
            case 'y' -> 365L * 86_400L * second;
            default -> 0L;
        };
        if (unitDuration <= 0L) {
            return 0L;
        }
        return stride > Long.MAX_VALUE / unitDuration ? Long.MAX_VALUE : stride * unitDuration;
    }

    /**
     * The fill of the execution of {@code scope}, which the caller owns.
     */
    NativeFill newFill(ExecutionScope scope, @Nullable ExecutionMemory memory) throws SqlException {
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        final int columnCount = input.getColumnCount();
        final ObjList<Function> constants = new ObjList<>(columnCount);
        constants.setPos(columnCount);
        final ObjList<Function> gridFunctions = new ObjList<>(4);
        SampleByGrid sampleByGrid = null;
        try {
            for (int i = 0; i < columnCount; i++) {
                if (fills.getQuick(i) == NativeFills.FILL_CONSTANT) {
                    final BoundExpression value = values.getQuick(i);
                    constants.setQuick(i, instantiator.convertFillValue(value, input.getColumnType(i),
                            instantiator.instantiateBatchExpression(value, schema, plan != null ? input : null, context, null), context));
                }
            }
            final SampleByFillGrid grid = plan != null ? newGrid(plan, gridFunctions, instantiator, context) : null;
            final Function groupCount = plan != null
                    ? gridFunction(groupCount(plan), null, ColumnType.LONG, schema, input, gridFunctions, isGridWaiting, instantiator, context) : null;
            sampleByGrid = plan != null ? null : SampleBySpec.newGrid(sampleBy, input.getColumnType(output.getTimestampIndex()), scope);
            return new NativeFill(input, output, fills, sources, constants, isDataFirst, stride, unit, grid, gridFunctions, groupCount, sampleByGrid,
                    isGridWaiting, unsupportedFunction, memory);
        } catch (Throwable th) {
            Misc.free(sampleByGrid, th);
            Misc.freeObjList(constants, th);
            Misc.freeObjList(gridFunctions, th);
            throw th;
        }
    }

    private SampleByFillGrid newGrid(FillPlan plan, ObjList<Function> functions, FunctionInstantiator instantiator, SqlExecutionContext context) throws SqlException {
        final int type = input.getColumnType(output.getTimestampIndex());
        final TimestampDriver driver = ColumnType.getTimestampDriver(type);
        final Function from = gridFunction(plan.getFrom(), driver.getTimestampConstantNull(), type, schema, input, functions, isGridWaiting, instantiator, context);
        final Function to = gridFunction(plan.getTo(), driver.getTimestampConstantNull(), type, schema, input, functions, isGridWaiting, instantiator, context);
        final Function offset = gridFunction(plan.getOffset(), StrConstant.NULL, ColumnType.STRING, schema, input, functions, isGridWaiting, instantiator, context);
        final Function timezone = gridFunction(plan.getTimezone(), null, ColumnType.STRING, schema, input, functions, isGridWaiting, instantiator, context);
        return new SampleByFillGrid(TimestampSamplerFactory.getInstance(driver, stride, unit, plan.getPeriodUnitPosition()), type, from, to,
                plan.getToPosition(), offset, plan.getOffsetPosition(), timezone, plan.getTimezonePosition(), unit);
    }
}
