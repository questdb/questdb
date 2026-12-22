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

import io.questdb.cairo.CairoConfiguration;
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
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.groupby.SampleByFillGrid;
import io.questdb.griffin.engine.groupby.TimestampSamplerFactory;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FillMode;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.std.BitSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.BatchAggregatePlanner.gridFunction;

/**
 * The description of a {@link BatchFill} over rows of {@code metadata}: the fill of each column, as legacy lays it out,
 * the values a constant fill computes, and the fill's output metadata, which the descriptor lays out as the planner
 * constructs it. The fill that a SAMPLE BY performs itself, interpolating with FILL(LINEAR) or
 * filling each aggregate as FILL states, fills the buckets that the bucket stage of its execution anchors, which the
 * execution holds under {@code buckets}, from the first bucket with rows to the last, and interpolates between the
 * values of the interpolation the execution holds under {@code interpolation}, unless that is null; a FILL fills a grid
 * of its own. Each execution builds the functions of its values and its grid again.
 */
final class FillDescriptor extends OperatorDescriptor<BatchFill> {
    private final @Nullable Handle<ObjList<BatchSampleByBucket>> buckets;
    private final CairoConfiguration configuration;
    private final @Nullable FillPlan fill;
    private final @Nullable Handle<BatchInterpolation> interpolation;
    // the grid can wait for WAL progress as it opens, see BatchFill#waitsAtOpen
    private final boolean isGridWaiting;
    private final RecordMetadata metadata;
    private final IntList modes;
    private final OutputSchema schema;
    // the expression of the value each constant column fills with, null for NULL and for the columns that fill otherwise
    private final ObjList<BoundExpression> values;
    // the metadata of the filled rows: the input's, but a SYMBOL that fills with a constant holds that constant's text
    private final RecordMetadata filled;

    private FillDescriptor(CairoConfiguration configuration, @Nullable FillPlan fill, OutputSchema schema, RecordMetadata metadata, IntList modes,
                           ObjList<BoundExpression> values, @Nullable Handle<ObjList<BatchSampleByBucket>> buckets,
                           @Nullable Handle<BatchInterpolation> interpolation, boolean isGridWaiting) {
        super(BatchTraits.BLOCKING);
        this.configuration = configuration;
        this.fill = fill;
        this.schema = schema;
        this.metadata = metadata;
        this.modes = modes;
        this.values = values;
        this.buckets = buckets;
        this.interpolation = interpolation;
        this.isGridWaiting = isGridWaiting;
        this.filled = layOut(fill, schema, metadata, modes, values);
    }

    /**
     * The metadata of the rows a fill over rows of {@code metadata} emits, as {@link BatchFill} lays it out: a FILL's
     * timestamp is the timestamp of its grid, and a SYMBOL column that fills with a constant other than NULL holds the
     * constant's text where no row fills it, so its dictionary is not static.
     */
    private static RecordMetadata layOut(@Nullable FillPlan fill, OutputSchema schema, RecordMetadata metadata, IntList modes,
                                         ObjList<BoundExpression> values) {
        final GenericRecordMetadata laidOut = new GenericRecordMetadata();
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            final BoundExpression value = values.getQuick(i);
            if (ColumnType.isSymbol(metadata.getColumnType(i)) && modes.getQuick(i) == BatchFill.FILL_CONSTANT && value != null
                    && !(value instanceof ConstantExpression constant && ColumnType.tagOf(constant.getDataType()) == ColumnType.NULL)) {
                laidOut.add(new TableColumnMetadata(metadata.getColumnName(i), ColumnType.SYMBOL, IndexType.NONE, 0, false, null));
            } else {
                laidOut.add(metadata.getColumnMetadata(i));
            }
        }
        laidOut.setTimestampIndex(fill != null ? schema.getColumnIndexById(fill.getTimestampColumnId()) : metadata.getTimestampIndex());
        return laidOut;
    }

    /**
     * The fill of {@code plan} over rows of {@code metadata}, which a {@link BatchSort} by its timestamp orders unless
     * its input is a SAMPLE BY, which emits its buckets in order.
     */
    static FillDescriptor of(CairoConfiguration configuration, FillPlan plan, RecordMetadata metadata) {
        final OutputSchema input = plan.getChild().getOutput();
        final int columnCount = metadata.getColumnCount();
        final int timestampIndex = input.getColumnIndexById(plan.getTimestampColumnId());
        final IntList modes = new IntList(columnCount);
        modes.setAll(columnCount, BatchFill.FILL_KEY);
        modes.setQuick(timestampIndex, BatchFill.FILL_TIMESTAMP);
        final ObjList<BoundExpression> values = new ObjList<>(columnCount);
        values.setPos(columnCount);
        final int keyCount = ((GroupingPlan) LogicalPlans.skipFilters(plan.getChild())).getGroupingExpressions().size();
        for (int i = 0, n = plan.getTargetColumnIds().size(); i < n; i++) {
            final int column = input.getColumnIndexById(plan.getTargetColumnIds().getQuick(i));
            assert column >= keyCount;
            switch (plan.getModes().getQuick(i)) {
                // a GROUPING() of grouping sets keys the fill
                case KEY -> {
                }
                case NULL -> modes.setQuick(column, BatchFill.FILL_CONSTANT);
                case PREV -> modes.setQuick(column, BatchFill.FILL_PREV);
                case PREV_COLUMN -> modes.setQuick(column, input.getColumnIndexById(plan.getSourceColumnIds().getQuick(i)));
                default -> {
                    modes.setQuick(column, BatchFill.FILL_CONSTANT);
                    values.setQuick(column, plan.getValues().getQuick(i));
                }
            }
        }
        return new FillDescriptor(configuration, plan, input, metadata, modes, values, null, null,
                BatchAggregatePlanner.isGridWaiting(plan.getTimezone(), plan.getOffset(), plan.getFrom(), plan.getTo()));
    }

    /**
     * The fill that {@code plan} performs itself over the rows of its aggregate, rows of {@code metadata} that lead
     * with {@code keyCount} keys, whose aggregates of {@code multiValueAggregates} hold more than one value.
     */
    static FillDescriptor ofSampleBy(CairoConfiguration configuration, SampleByPlan plan, RecordMetadata metadata, int keyCount, BitSet multiValueAggregates,
                                     Handle<ObjList<BatchSampleByBucket>> buckets, @Nullable Handle<BatchInterpolation> interpolation) throws SqlException {
        final boolean isInterpolated = plan.isLinearFill();
        final int columnCount = metadata.getColumnCount();
        final IntList modes = new IntList(columnCount);
        modes.setAll(columnCount, BatchFill.FILL_KEY);
        modes.setQuick(metadata.getTimestampIndex(), BatchFill.FILL_TIMESTAMP);
        final ObjList<BoundExpression> values = new ObjList<>(columnCount);
        values.setPos(columnCount);
        if (isInterpolated) {
            // legacy rejects the aggregates it would interpolate through their values, before any other
            for (int i = keyCount; i < columnCount; i++) {
                final int type = metadata.getColumnType(i);
                if (!multiValueAggregates.get(i - keyCount) && !isInterpolatedNumber(type)) {
                    throw SqlException.$(plan.getAggregates().getQuick(i - keyCount).getPosition(), "Unsupported interpolation type: ")
                            .put(ColumnType.nameOf(type));
                }
            }
        }
        for (int i = keyCount; i < columnCount; i++) {
            final FunctionExpression call = plan.getAggregates().getQuick(i - keyCount);
            final int type = metadata.getColumnType(i);
            switch (isInterpolated ? FillMode.LINEAR : plan.getFillModes().getQuick(i - keyCount)) {
                case LINEAR -> {
                    // a LINEAR among other fills interpolates a CHAR too and repeats the previous value of the
                    // types it cannot interpolate, as legacy's interpolating wrapper reads them
                    if (isInterpolated || isInterpolatedNumber(type) || ColumnType.tagOf(type) == ColumnType.CHAR) {
                        modes.setQuick(i, BatchFill.FILL_LINEAR);
                    } else if (ColumnType.isArray(type)) {
                        throw SqlException.$(call.getPosition(), "Unsupported interpolation type: ").put(ColumnType.nameOf(type));
                    } else {
                        modes.setQuick(i, BatchFill.FILL_PREV);
                    }
                }
                case NULL -> modes.setQuick(i, BatchFill.FILL_CONSTANT);
                case PREV -> modes.setQuick(i, BatchFill.FILL_PREV);
                default -> {
                    modes.setQuick(i, BatchFill.FILL_CONSTANT);
                    values.setQuick(i, plan.getFillValues().getQuick(i - keyCount));
                }
            }
        }
        return new FillDescriptor(configuration, null, plan.getChild().getOutput(), metadata, modes, values, buckets, interpolation, false);
    }

    private static boolean isInterpolatedNumber(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG, ColumnType.FLOAT, ColumnType.DOUBLE -> true;
            default -> false;
        };
    }

    RecordMetadata getMetadata() {
        return filled;
    }

    @Override
    BatchFill build(ExecutionScope scope, int driver) throws SqlException {
        final FunctionInstantiator instantiator = scope.getFunctionInstantiator();
        final SqlExecutionContext context = scope.getExecutionContext();
        final int columnCount = metadata.getColumnCount();
        final ObjList<Function> constants = new ObjList<>(columnCount);
        constants.setPos(columnCount);
        final ObjList<Function> gridFunctions = new ObjList<>(4);
        try {
            for (int i = 0; i < columnCount; i++) {
                if (modes.getQuick(i) == BatchFill.FILL_CONSTANT) {
                    final BoundExpression value = values.getQuick(i);
                    constants.setQuick(i, value == null ? NullConstant.NULL : instantiator.convertFillValue(value, metadata.getColumnType(i),
                            BatchExpression.recordFunction(value, schema, fill != null ? metadata : null, instantiator, context, null), context));
                }
            }
            if (fill == null) {
                return checked(new BatchFill(configuration, scope.getAssembler(), metadata, modes, constants, null, gridFunctions,
                        SampleByBucketDescriptor.single(scope, buckets), interpolation != null ? scope.get(interpolation) : null, true, false));
            }
            final int timestampIndex = schema.getColumnIndexById(fill.getTimestampColumnId());
            final int timestampType = metadata.getColumnType(timestampIndex);
            final TimestampDriver timestampDriver = ColumnType.getTimestampDriver(timestampType);
            final Function from = gridFunction(fill.getFrom(), timestampDriver.getTimestampConstantNull(), timestampType, schema, metadata, gridFunctions,
                    isGridWaiting, instantiator, context);
            final Function to = gridFunction(fill.getTo(), timestampDriver.getTimestampConstantNull(), timestampType, schema, metadata, gridFunctions,
                    isGridWaiting, instantiator, context);
            final Function offset = gridFunction(fill.getOffset(), StrConstant.NULL, ColumnType.STRING, schema, metadata, gridFunctions,
                    isGridWaiting, instantiator, context);
            final Function timezone = gridFunction(fill.getTimezone(), null, ColumnType.STRING, schema, metadata, gridFunctions, isGridWaiting,
                    instantiator, context);
            final SampleByFillGrid grid = new SampleByFillGrid(
                    TimestampSamplerFactory.getInstance(timestampDriver, fill.getStride(), fill.getPeriodUnit(), fill.getPeriodUnitPosition()),
                    timestampType, from, to, fill.getToPosition(), offset, fill.getOffsetPosition(), timezone,
                    fill.getTimezonePosition(), fill.getPeriodUnit()
            );
            final GenericRecordMetadata gridded = GenericRecordMetadata.copyOfNew(metadata);
            gridded.setTimestampIndex(timestampIndex);
            return checked(new BatchFill(configuration, scope.getAssembler(), gridded, modes, constants, grid, gridFunctions, null, null,
                    fill.getChild() instanceof SampleByPlan, isGridWaiting));
        } catch (Throwable th) {
            Misc.freeObjList(constants, th);
            Misc.freeObjList(gridFunctions, th);
            throw th;
        }
    }

    private BatchFill checked(BatchFill built) {
        assert PlanMetadata.isLaidOutAs(filled, built.getMetadata()) : "fill built other columns than it declares";
        return built;
    }
}
