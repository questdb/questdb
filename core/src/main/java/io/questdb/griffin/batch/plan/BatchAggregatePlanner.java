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

package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.BatchDelivery;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.agg.BatchAggregateCompiler;
import io.questdb.griffin.batch.agg.FillSpec;
import io.questdb.griffin.batch.agg.FirstObservation;
import io.questdb.griffin.batch.agg.GroupSpec;
import io.questdb.griffin.batch.agg.PhysicalFill;
import io.questdb.griffin.batch.agg.PhysicalHashGroupBy;
import io.questdb.griffin.batch.agg.PhysicalHashGroups;
import io.questdb.griffin.batch.agg.PhysicalSampleByBucket;
import io.questdb.griffin.batch.agg.PhysicalStreamGroupBy;
import io.questdb.griffin.batch.agg.SampleBySpec;
import io.questdb.griffin.batch.expr.NativeExpressionLowering;
import io.questdb.griffin.batch.expr.InputProjection;
import io.questdb.griffin.batch.join.JoinStepRules;
import io.questdb.griffin.batch.agg.PhysicalDistinct;
import io.questdb.griffin.batch.sort.PhysicalSort;
import io.questdb.griffin.batch.window.RowPartitioning;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.groupby.SampleByUtcBoundFunction;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.OrderProof;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.UnaryPlan;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.DateLocaleFactory;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.plan.PlanRules.isSerial;

/**
 * Lowers the aggregates, SAMPLE BY and FILL for {@link BatchPlanGenerator}.
 */
public final class BatchAggregatePlanner {
    private final BatchPlanGenerator generator;
    private final GenerationState state;

    BatchAggregatePlanner(BatchPlanGenerator generator) {
        this.generator = generator;
        this.state = generator.state;
    }

    /**
     * {@code name}, or with the first numeric suffix that no column of {@code output} has.
     */
    public static String hiddenName(OutputSchema output, CharSequence name) {
        String hidden = Chars.toString(name);
        for (int i = 1; isNamed(output, hidden); i++) {
            hidden = Chars.toString(name) + i;
        }
        return hidden;
    }

    private static boolean isNamed(OutputSchema output, CharSequence name) {
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (Chars.equalsIgnoreCase(output.getColumnName(i), name)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the open of a SAMPLE BY or FILL grid can suspend at the waits of its TIME ZONE, OFFSET, FROM and TO, see
     * {@link BatchOpen#canSuspend}.
     */
    public static boolean isGridWaiting(@Nullable BoundExpression timezone, @Nullable BoundExpression offset, @Nullable BoundExpression from,
                                        @Nullable BoundExpression to) {
        return BatchOpen.canSuspend(timezone, offset) || BatchOpen.canSuspend(from, to);
    }

    /**
     * Instantiates a temporal parameter of a SAMPLE BY into {@code functions}, which own it, or returns
     * {@code absent} when the clause is not stated. {@code isWaiting}: the operator opens it in a step that can suspend,
     * so its waits bind to the WAL targets of the execution, which the scan's intervals over the same clause share.
     */
    public static Function gridFunction(@Nullable BoundExpression expression, Function absent, int type, OutputSchema input, RecordMetadata metadata,
                                        ObjList<Function> functions, boolean isWaiting, FunctionInstantiator instantiator,
                                        SqlExecutionContext executionContext) throws SqlException {
        if (expression == null) {
            return absent;
        }
        NativeExpressionLowering.checkBatchRoutes(expression);
        Function function = expression instanceof CursorExpression cursor ? instantiator.instantiateSharedTimestamp(cursor, input, executionContext) : null;
        if (function == null) {
            function = instantiator.instantiateBatchExpression(expression, input, metadata, executionContext, isWaiting ? new ObjList<>() : null);
        }
        functions.add(function);
        if (ColumnType.isUndefined(function.getType())) {
            function.assignType(type, executionContext.getBindVariableService());
        }
        return function;
    }

    /**
     * FROM of a sub-day SAMPLE BY in a time zone as the UTC instant the grid anchors at: converted now when both are
     * constant, otherwise per execution. Replaces {@code from} in {@code functions}, which own it.
     */
    public static Function utcBound(SampleByPlan plan, Function from, Function timezone, TimestampDriver driver, int timestampType, OutputSchema input,
                                    RecordMetadata metadata, ObjList<Function> functions, boolean isWaiting, FunctionInstantiator instantiator,
                                    SqlExecutionContext executionContext) throws SqlException {
        assert functions.getLast() == from;
        final Function bound;
        if (from.isConstant() && timezone.isConstant()) {
            final CharSequence zone = timezone.getStrA(null);
            final long timestamp = driver.from(from.getTimestamp(null), ColumnType.getTimestampType(from.getType()));
            // the binder rejects a NULL zone
            assert zone != null;
            if (timestamp == Numbers.LONG_NULL) {
                return from;
            }
            bound = TimestampConstant.newInstance(driver.toUTC(timestamp, driver.getTimezoneRules(DateLocaleFactory.EN_LOCALE, zone)), timestampType);
            Misc.free(from);
            functions.setQuick(functions.size() - 1, bound);
        } else {
            final Function zone = gridFunction(plan.getTimezone(), null, ColumnType.STRING, input, metadata, functions, isWaiting, instantiator,
                    executionContext);
            bound = new SampleByUtcBoundFunction(from, zone, plan.getTimezonePosition(), timestampType);
            functions.setPos(functions.size() - 2);
            functions.add(bound);
        }
        return bound;
    }

    /**
     * Adds {@code operator} to {@code operators}, which then own it, or frees it.
     */
    private static void add(ObjList<PhysicalOperator<?>> operators, PhysicalOperator<?> operator) {
        try {
            operators.add(operator);
        } catch (Throwable th) {
            Misc.free(operator, th);
            throw th;
        }
    }

    /**
     * Whether drivers can find the groups of {@code plan} together, see {@code HashGroups}: each of them can group rows,
     * see {@link #canRunInDrivers}, and what they have merges in the order in which they get there, or in that of the rows,
     * as the states of a single group do, see {@link GroupSpec#isMorselOrdered}, and those of a {@link #canStream stream}.
     */
    static boolean canGroup(AggregatePlan plan) {
        return serialReason(plan) == null;
    }

    /**
     * Whether drivers can compute the keys, the arguments and the FILTERs of {@code plan}: none needs one owner, see
     * {@link PlanRules#isSerial(BoundExpression)}. A driver whose value waits for WAL progress suspends, see
     * {@link InputProjection}, and the others go on.
     */
    static boolean canRunInDrivers(GroupingPlan plan) {
        return !isSerial(plan.getGroupingExpressions()) && !hasSerialCall(plan);
    }

    /**
     * Whether the groups of {@code plan} come in the order of its stream key, see {@code StreamGroups}: the rows arrive in the
     * order of the key, in either direction.
     */
    public static boolean canStream(AggregatePlan plan) {
        return plan.getStreamKeyIndex() >= 0 && streamOrder(plan) != PhysicalProperties.ScanDirection.OTHER;
    }

    /**
     * Whether the plan proves that the rows which {@code plan} samples arrive in the order of their timestamps.
     */
    private static boolean isInOrder(SampleByPlan plan) {
        final LogicalPlan input = plan.getChild();
        final int timestamp = plan.isTimestampRequired() ? PhysicalProperties.timestampIndex(input)
                : input.getOutput().getColumnIndexById(plan.getTimestampColumnId());
        return PhysicalProperties.isOrdered(input, timestamp, PhysicalProperties.ScanDirection.FORWARD, OrderProof.NONE);
    }

    private static boolean hasSerialCall(GroupingPlan plan) {
        final ObjList<FunctionExpression> calls = plan.getAggregates();
        final OutputSchema input = plan.getChild().getOutput();
        for (int i = 0, n = calls.size(); i < n; i++) {
            final FunctionExpression call = calls.getQuick(i);
            // the FILTER is one of the arguments; whether the Java function of the call runs in parallel says nothing of its
            // kernel
            if (isSerial(call.getArguments())) {
                return true;
            }
            if (call.getArgumentCount() == 0) {
                continue;
            }
            final FunctionExpression base = call.withoutAggregateFilters();
            final BoundExpression arg0 = base.getArgumentCount() > 0 ? base.argumentAt(0) : null;
            final boolean isPlainColumn = arg0 instanceof ColumnExpression column && !column.isCast();
            if (ColumnType.isSymbol(call.getDataType()) && !isPlainColumn) {
                return true;
            }
            if (arg0 != null && ColumnType.isSymbol(arg0.getDataType())) {
                final AggregateLowering.Family family = base.getOverload().getAggregateLowering();
                final int inputColumn = arg0 instanceof ColumnExpression column
                        ? input.getColumnIndexById(column.getColumnId()) : -1;
                final boolean isStaticColumn = isPlainColumn && inputColumn >= 0 && input.isSymbolTableStatic(inputColumn);
                // HLL hashes raw i32 symbol keys; non-static dictionaries assign keys in thread-race order.
                if (family == AggregateLowering.Family.APPROX_COUNT_DISTINCT && !isStaticColumn) {
                    return true;
                }
                final boolean isFiltered = call.getArgumentCount() > base.getArgumentCount();
                // GroupSpec wraps filtered non-column SYMBOL arguments in whereSymbol() except COUNT_DISTINCT and
                // STRING_DISTINCT_AGG (which evaluate via STRING); serialize other filtered non-column SYMBOL calls.
                if (isFiltered && !isPlainColumn
                        && family != AggregateLowering.Family.COUNT_DISTINCT
                        && family != AggregateLowering.Family.STRING_DISTINCT_AGG) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Why one driver finds the groups of {@code plan}, or null when several can, see {@link #canGroup}.
     */
    private static @Nullable String serialReason(AggregatePlan plan) {
        if (isSerial(plan.getGroupingExpressions())) {
            return "groups by a key that cannot run in parallel";
        }
        if (hasSerialCall(plan)) {
            return "evaluates an aggregate that cannot run in parallel";
        }
        for (int i = 0, n = plan.isSingleGroup() || canStream(plan) ? 0 : plan.getAggregates().size(); i < n; i++) {
            if (BatchAggregateCompiler.mergesInOrder(plan.getAggregates().getQuick(i))) {
                return "accumulates values in input order";
            }
        }
        return null;
    }

    /**
     * The GROUP BY without aggregates that returns the rows of {@code plan}, whose rows arrive in the order of their
     * designated timestamp, in the same order, or null for a DISTINCT of other rows.
     */
    static @Nullable AggregatePlan distinctGroups(DistinctPlan plan) {
        if (plan.getAlgorithm() != DistinctPlan.Algorithm.TIME_SERIES) {
            return null;
        }
        final AggregatePlan groups = new AggregatePlan().of(plan.getChild(), plan.getPosition());
        final OutputSchema output = plan.getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            groups.getGroupingExpressions().add(new ColumnExpression().of(output.getColumnId(i), output.getColumnType(i), plan.getPosition()));
        }
        groups.getOutput().copyFrom(output);
        final int timestampIndex = PhysicalProperties.timestampIndex(plan);
        final boolean isBackward = PhysicalProperties.orderOf(plan.getChild(), timestampIndex, OrderProof.NONE) == PhysicalProperties.ScanDirection.BACKWARD;
        groups.setAlgorithm(AggregatePlan.Algorithm.SERIAL);
        groups.setStreaming(timestampIndex, isBackward);
        // the groups keep the designated timestamp
        groups.setRequestedOrder(output.getColumnId(timestampIndex), isBackward ? SortDirection.DESCENDING : SortDirection.ASCENDING);
        return groups;
    }

    /**
     * Whether a sort puts the buckets in order for {@code plan}, a FILL without a key: its input is no SAMPLE BY, which puts
     * them out in order, and does not prove that it does.
     */
    static boolean sortsBuckets(FillPlan plan) {
        return !(plan.getChild() instanceof SampleByPlan) && !PhysicalProperties.isFillBucketOrdered(plan, OrderProof.NONE);
    }

    /**
     * Whether the drivers whose rows {@code plan} samples can find the bucket of each of them too: the rows
     * {@link #isInOrder arrive} in the order of their timestamps, the first of which anchors a grid that no calendar does,
     * see {@link FirstObservation}.
     */
    static boolean canSample(SampleByPlan plan) {
        return canRunInDrivers(plan) && isInOrder(plan);
    }

    /**
     * The choice of an aggregate that runs on one driver: a keyed one notes why, see {@link Parallelism#serial}, the WAL
     * transaction the plan applies, why drivers cannot find its groups, see {@link #serialReason}, or that its input
     * reaches it as one stream.
     */
    StageChoice serialChoice(AggregatePlan plan) {
        if (plan.isSingleGroup()) {
            return StageChoice.SERIAL;
        }
        final Parallelism parallelism = state.parallelism();
        final String reason = parallelism.getWalReason() != null ? parallelism.getWalReason() : serialReason(plan);
        return parallelism.serial(reason != null ? reason : "reads its input as one stream");
    }

    /**
     * The choice of a SAMPLE BY that runs on one driver: aligned to its first observation, it notes that it reads the
     * ordered input once where the context offers several drivers.
     */
    StageChoice serialChoice(SampleByPlan plan) {
        return plan.getOffset() == null && state.parallelism().isSerialNoted()
                ? new StageChoice(1, "serial sample by reads the ordered input once") : StageChoice.SERIAL;
    }

    /**
     * Lowers the aggregate to the stages of one driver over {@code base}, and returns the metadata of its groups.
     */
    RecordMetadata aggregate(AggregatePlan plan, RecordMetadata base, ObjList<PhysicalOperator<?>> operators) throws SqlException {
        final LimitPlan limit = generator.lowering.groupLimit(plan);
        final boolean isStream = canStream(plan);
        if (isStream) {
            final RecordMetadata groups = PhysicalStreamGroupBy.addTo(operators, plan, base, false, state.scope()).getMetadata();
            if (needsSort(plan, true)) {
                add(operators, streamSort(plan, groups));
            }
            return groups;
        }
        final LimitPlan aggLimit = limit == null ? generator.lowering.aggregateGroupLimit(plan) : null;
        final GroupSpec spec = GroupSpec.of(plan, base, limit == null && aggLimit == null ? state.rowNumbers.get(plan) : null);
        spec.addProjection(operators, state.scope());
        add(operators, limit != null ? new PhysicalDistinct(spec.getRows(), spec.getTupleColumns(), limit, false)
                : new PhysicalHashGroupBy(aggLimit != null ? PhysicalHashGroups.ofLimited(spec, aggLimit) : new PhysicalHashGroups(spec), null));
        if (needsSort(plan, false)) {
            add(operators, streamSort(plan, spec.getMetadata()));
        }
        return spec.getMetadata();
    }

    /**
     * Lowers the aggregate whose groups the {@code drivers} drivers of a segment each find whole in one of their morsels,
     * see {@link RowPartitioning}, to a stage of the drivers over {@code base}, and returns its metadata.
     */
    RecordMetadata aggregateMorsels(AggregatePlan plan, RecordMetadata base, ObjList<PhysicalOperator<?>> stages, int drivers) throws SqlException {
        final GroupSpec spec = GroupSpec.of(plan, base);
        spec.addProjection(stages, state.scope());
        add(stages, PhysicalHashGroupBy.ofMorsels(new PhysicalHashGroups(spec)));
        stages.getLast().show(generator.explainer.explain(plan).workers(drivers).note("finds each group in one part of its input"));
        return spec.getMetadata();
    }

    /**
     * Lowers the DISTINCT over {@code base}, whose rows keep their order, and returns its metadata.
     */
    RecordMetadata distinct(DistinctPlan plan, RecordMetadata base, ObjList<PhysicalOperator<?>> operators) throws SqlException {
        final AggregatePlan groups = distinctGroups(plan);
        if (groups == null) {
            operators.add(PhysicalDistinct.ofRows(base, null));
            return base;
        }
        return PhysicalStreamGroupBy.addTo(operators, groups, base, false, state.scope()).getMetadata();
    }

    /**
     * Lowers the FILL, one without a key, to a {@code BatchFill} over its input, sorted by bucket first where
     * {@link #sortsBuckets} says so.
     */
    RecordMetadata fill(FillPlan plan, RecordMetadata metadata, ObjList<PhysicalOperator<?>> operators) throws SqlException {
        if (sortsBuckets(plan)) {
            final IntList sortKeys = new IntList(1);
            sortKeys.add(plan.getChild().getOutput().getColumnIndexById(plan.getTimestampColumnId()) + 1);
            add(operators, new PhysicalSort(metadata, sortKeys));
        }
        return fill(FillSpec.of(plan, metadata), operators);
    }

    /**
     * The fill of {@code stage} over rows of {@code metadata} when it runs through {@code KeyedFill} (any keyed FILL,
     * or an unkeyed FILL on parallel plans without a brief LIMIT), or null without adding anything. For a SAMPLE BY
     * that fills itself, adds the grouping stages up to the rows with data to {@code operators}.
     */
    @Nullable FillSpec parallelFill(LogicalPlan stage, RecordMetadata metadata, ObjList<PhysicalOperator<?>> operators) throws SqlException {
        final boolean hasObservedInput = stage instanceof UnaryPlan unary
                && JoinStepRules.hasObservedDrivingPlan(unary.getChild(), state.observedDrivingPlans);
        if (!FillSpec.isParallelizable(stage, metadata, generator.deliveries.of(stage), state.parallelism(), hasObservedInput)) {
            return null;
        }
        if (stage instanceof FillPlan plan) {
            return FillSpec.of(plan, metadata);
        }
        final SampleByPlan plan = (SampleByPlan) stage;
        return FillSpec.ofSampleBy(plan, filledGroups(plan, metadata, operators));
    }

    /**
     * Lowers the SAMPLE BY to its groups, see {@link #sampleGroups}, and the {@code BatchFill} of the fill it states, if
     * any, which has no key, see {@link #parallelFill}.
     */
    RecordMetadata sampleBy(SampleByPlan plan, RecordMetadata base, ObjList<PhysicalOperator<?>> operators) throws SqlException {
        return plan.isFillNone() ? sampleGroups(plan, base, operators)
                : fill(FillSpec.ofSampleBy(plan, filledGroups(plan, base, operators)), operators);
    }

    /**
     * Adds the stage of one driver that appends the bucket of each row of {@code base} for {@code plan} to
     * {@code operators}, and returns the metadata of these rows.
     */
    RecordMetadata addBuckets(SampleByPlan plan, RecordMetadata base, ObjList<PhysicalOperator<?>> operators) {
        final int timestampIndex = timestampIndex(plan, base);
        add(operators, new PhysicalSampleByBucket(new SampleBySpec(plan, timestampIndex, base.getColumnType(timestampIndex), null, false), base.getColumnCount()));
        final GenericRecordMetadata bucketed = GenericRecordMetadata.copyOfNew(base);
        bucketed.add(new TableColumnMetadata(PlanRules.uniqueName(base, "bucket"), base.getColumnType(timestampIndex)));
        return bucketed;
    }

    /**
     * Adds the stages that group rows of {@code bucketed}, whose last column holds their buckets, see {@link #addBuckets}, for
     * {@code plan} to {@code operators}, which each driver of a segment runs with {@code isInDrivers}, and returns the
     * metadata of the groups. These have the bucket as their designated timestamp where the plan returns it or fills.
     */
    RecordMetadata addBucketGroups(SampleByPlan plan, RecordMetadata bucketed, ObjList<PhysicalOperator<?>> operators, boolean isInDrivers) throws SqlException {
        final GroupSpec spec = GroupSpec.ofSampleBy(plan, bucketed, timestampIndex(plan, bucketed), bucketed.getColumnCount() - 1);
        PhysicalStreamGroupBy.addTo(operators, spec, isInDrivers, state.scope());
        return spec.getMetadata();
    }

    /**
     * Adds the stages that group rows of {@code base} for {@code plan} to {@code operators}, which each driver of a segment
     * runs with {@code isInDrivers}, and returns the metadata of the groups, see {@link #addBucketGroups}. The rows arrive in
     * the order of their timestamps, so the GROUP BY finds their buckets, on the grid that {@code first} anchors for the
     * drivers of a segment, unless null.
     */
    RecordMetadata addOrderedGroups(SampleByPlan plan, RecordMetadata base, ObjList<PhysicalOperator<?>> operators,
                                    @Nullable Handle<FirstObservation> first, boolean canPeekScanOrigin, boolean isInDrivers) throws SqlException {
        final int timestampIndex = timestampIndex(plan, base);
        final GroupSpec spec = GroupSpec.ofSampleBy(plan, base, new SampleBySpec(plan, timestampIndex, base.getColumnType(timestampIndex), first, canPeekScanOrigin));
        PhysicalStreamGroupBy.addTo(operators, spec, isInDrivers, state.scope());
        return spec.getMetadata();
    }

    /**
     * Adds the {@code BatchFill} of {@code fill}, one without a key, to {@code operators}, and returns the metadata of its
     * rows.
     */
    RecordMetadata fill(FillSpec fill, ObjList<PhysicalOperator<?>> operators) throws SqlException {
        assert !fill.isKeyed();
        fill.addInput(operators, state.scope());
        add(operators, new PhysicalFill(fill));
        return fill.addOutput(operators, state.scope());
    }

    /**
     * As {@link #sampleGroups}, for a SAMPLE BY whose fill is an operation of its own over them.
     */
    private RecordMetadata filledGroups(SampleByPlan plan, RecordMetadata base, ObjList<PhysicalOperator<?>> operators) throws SqlException {
        final RecordMetadata groups = sampleGroups(plan, base, operators);
        operators.getLast().show(generator.explainer.explain(plan).choice(serialChoice(plan)));
        return groups;
    }

    /**
     * Lowers the SAMPLE BY without its fill to a {@code StreamGroupBy} by bucket and keys, behind a
     * {@code BatchSampleByBucket} for rows that may arrive in another order than that of their timestamps, as one operation.
     * The groups come out in the order of their first rows, so buckets ascend and the keys of a bucket follow their first
     * rows in it, which is legacy's order.
     */
    private RecordMetadata sampleGroups(SampleByPlan plan, RecordMetadata base, ObjList<PhysicalOperator<?>> operators) throws SqlException {
        final int start = operators.size();
        final RecordMetadata groups = isInOrder(plan) ? addOrderedGroups(plan, base, operators, null, false, false)
                : addBucketGroups(plan, addBuckets(plan, base, operators), operators, false);
        PhysicalOperator.joinLast(operators, start);
        return groups;
    }

    /**
     * Whether a consumer reads the groups of {@code plan} in the order of its stream key while they come in another:
     * {@code isStream} says whether they have the order of the rows.
     */
    boolean needsSort(AggregatePlan plan, boolean isStream) {
        if (plan.getStreamKeyIndex() < 0 || generator.deliveries.of(plan).mode() == BatchDelivery.Mode.UNORDERED) {
            return false;
        }
        return !isStream || streamOrder(plan) != (plan.isStreamBackward() ? PhysicalProperties.ScanDirection.BACKWARD : PhysicalProperties.ScanDirection.FORWARD);
    }

    /**
     * The sort keys for ordering the groups of {@code plan} by its stream key.
     */
    static IntList streamSortKeys(AggregatePlan plan) {
        final int key = plan.getStreamKeyIndex() + 1;
        final IntList sortKeys = new IntList(1);
        sortKeys.add(plan.isStreamBackward() ? -key : key);
        return sortKeys;
    }

    /**
     * The sort of the groups of {@code plan}, rows of {@code metadata}, by its stream key.
     */
    PhysicalSort streamSort(AggregatePlan plan, RecordMetadata metadata) {
        return new PhysicalSort(metadata, streamSortKeys(plan));
    }

    /**
     * The column of rows of {@code base} that holds the timestamp that {@code plan} buckets.
     */
    public static int timestampIndex(SampleByPlan plan, RecordMetadata base) {
        return plan.isTimestampRequired() ? base.getTimestampIndex() : plan.getChild().getOutput().getColumnIndexById(plan.getTimestampColumnId());
    }

    /**
     * The direction in which the rows that {@code plan} groups arrive by its stream key.
     */
    private static PhysicalProperties.ScanDirection streamOrder(AggregatePlan plan) {
        return PhysicalProperties.keyOrder(plan.getChild(), plan.getGroupingExpressions().getQuick(plan.getStreamKeyIndex()), OrderProof.NONE);
    }

}
