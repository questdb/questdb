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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionInstantiator;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.groupby.SampleByUtcBoundFunction;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OrderProof;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.DateLocaleFactory;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.PlanRules.isSerial;
import static io.questdb.griffin.batch.PlanRules.selectsColumns;
/**
 * Lowers the aggregates, SAMPLE BY and FILL for {@link BatchPlanGenerator}.
 */
final class BatchAggregatePlanner {
    /**
     * The choice of the SAMPLE BY that merges the partial buckets of a segment's drivers, see {@link #mergeSampleBy}.
     */
    static final StageChoice MERGED_SAMPLE_BY = new StageChoice(1, "merges partial buckets in first-observation order");
    private final BatchPlanGenerator generator;
    private final GenerationState state;

    BatchAggregatePlanner(BatchPlanGenerator generator) {
        this.generator = generator;
        this.state = generator.state;
    }

    /**
     * {@code name}, or with the first numeric suffix that no column of {@code output} has.
     */
    static String hiddenName(OutputSchema output, CharSequence name) {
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
     * Whether an aggregate that waits for WAL progress as its functions initialize can open in a step that suspends,
     * see {@link BatchOpen#canSuspend(ObjList)}.
     */
    static boolean waitsAtOpen(GroupingPlan plan) {
        return BatchOpen.canSuspend(plan.getGroupingExpressions()) || BatchOpen.canSuspend(plan.getAggregates());
    }

    static boolean waitsForWal(GroupingPlan plan) {
        final ObjList<FunctionExpression> calls = plan.getAggregates();
        for (int i = 0, n = calls.size(); i < n; i++) {
            if (SqlExecutionRequirements.requiresLiveWalProgress(calls.getQuick(i))) {
                return true;
            }
        }
        final ObjList<BoundExpression> keys = plan.getGroupingExpressions();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final BoundExpression key = keys.getQuick(i);
            if (!LogicalPlans.isColumnKey(plan, key) && SqlExecutionRequirements.requiresLiveWalProgress(key)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether an expression of the aggregation reads a sub-query: a key, an aggregate, or a parameter or a fill value
     * of a SAMPLE BY. No stage that runs in copies evaluates one, see {@link #canMergeAggregate}, so the plan
     * describes one sub-query for it.
     */
    static boolean readsSubquery(GroupingPlan plan) {
        if (PlanRules.readsSubquery(plan.getGroupingExpressions())) {
            return true;
        }
        final ObjList<FunctionExpression> calls = plan.getAggregates();
        for (int i = 0, n = calls.size(); i < n; i++) {
            if (PlanRules.readsSubquery(calls.getQuick(i))) {
                return true;
            }
        }
        return plan instanceof SampleByPlan sample && (PlanRules.readsSubquery(sample.getFillValues())
                || PlanRules.readsSubquery(sample.getTimezone()) || PlanRules.readsSubquery(sample.getOffset())
                || PlanRules.readsSubquery(sample.getFrom()) || PlanRules.readsSubquery(sample.getTo()));
    }

    /**
     * Whether the open of a SAMPLE BY or FILL grid can suspend at the waits of its TIME ZONE, OFFSET, FROM and TO, see
     * {@link BatchOpen#canSuspend}.
     */
    static boolean isGridWaiting(@Nullable BoundExpression timezone, @Nullable BoundExpression offset, @Nullable BoundExpression from,
                                 @Nullable BoundExpression to) {
        return BatchOpen.canSuspend(timezone, offset) || BatchOpen.canSuspend(from, to);
    }

    /**
     * Instantiates a temporal parameter of a SAMPLE BY into {@code functions}, which own it, or returns
     * {@code absent} when the clause is not stated. {@code isWaiting}: the operator opens it in a step that can suspend,
     * so its waits bind to the WAL targets of the execution, which the scan's intervals over the same clause share.
     */
    static Function gridFunction(@Nullable BoundExpression expression, Function absent, int type, OutputSchema input, RecordMetadata metadata,
                                 ObjList<Function> functions, boolean isWaiting, FunctionInstantiator instantiator,
                                 SqlExecutionContext executionContext) throws SqlException {
        if (expression == null) {
            return absent;
        }
        final Function function = BatchExpression.recordFunction(expression, input, metadata, instantiator, executionContext,
                isWaiting ? new ObjList<>() : null);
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
    static Function utcBound(SampleByPlan plan, Function from, Function timezone, TimestampDriver driver, int timestampType, OutputSchema input,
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
            functions.setPos(functions.size() - 2);
            bound = new SampleByUtcBoundFunction(from, zone, plan.getTimezonePosition(), timestampType);
            functions.add(bound);
        }
        return bound;
    }

    /**
     * Adds {@code descriptor} to {@code operators}, which then own it, or frees it.
     */
    private static void add(ObjList<OperatorDescriptor<?>> operators, OperatorDescriptor<?> descriptor) {
        try {
            operators.add(descriptor);
        } catch (Throwable th) {
            Misc.free(descriptor, th);
            throw th;
        }
    }

    static boolean hasDirectAggregateArguments(AggregatePlan aggregate) {
        if (!selectsColumns(aggregate.getGroupingExpressions())) {
            return false;
        }
        for (int i = 0; i < aggregate.getAggregates().size(); i++) {
            final FunctionExpression call = aggregate.getAggregates().getQuick(i);
            for (int j = 0; j < call.getArgumentCount(); j++) {
                final BoundExpression argument = call.argumentAt(j);
                if ((argument.getFunctionFlags() & BoundExpression.CONSTANT) == 0
                        && !(argument instanceof ColumnExpression column && !column.isCast())) {
                    return false;
                }
            }
        }
        return true;
    }

    static boolean canReorderAggregateInput(AggregatePlan aggregate) {
        return !aggregate.hasGroupingSets() && !BatchAggregateCompiler.comparesRowOrder(aggregate.getAggregates())
                && (LogicalPlans.isCount(aggregate) || canMergeAggregate(aggregate, false)
                || aggregate.getAggregates().size() == 0 && hasDirectAggregateArguments(aggregate));
    }

    /**
     * Whether the groups of {@code plan} can be split by key into partitions whose tasks each aggregate the rows of their
     * groups in input order, see {@link BatchPartitionAggregate}: it has keys, and nothing but the order of the partial
     * states a merge combines keeps its drivers from merging them, see {@link #mergeReason}.
     */
    private static boolean canPartitionAggregate(AggregatePlan plan) {
        return plan.getGroupingExpressions().size() > 0 && canMergeAggregate(plan, true);
    }

    /**
     * A scan can already merge an exact or token-ordered aggregate in its drivers. A group whose value
     * depends on its accumulation order needs an ordered gather followed by work partitioned by key.
     */
    private static boolean requiresOrderedPartitions(AggregatePlan plan) {
        for (int i = 0, n = plan.getAggregates().size(); i < n; i++) {
            if (BatchAggregateCompiler.mergeRule(plan.getAggregates().getQuick(i)) == BatchAggregateCompiler.MergeRule.PER_GROUP_ORDER) {
                return canPartitionAggregate(plan);
            }
        }
        return false;
    }

    /**
     * Whether the partial states of the drivers of {@code plan}, an aggregation without keys whose merge depends on the
     * order of its partial states, combine per morsel in the scan order, see {@link BatchPartialAggregate}, so that no
     * number of drivers changes the result (decision D1): every call has a kernel whose states combine so, see
     * {@link BatchAggregateCompiler#mergesByMorsel}, computes its arguments ahead of the updates and can run in a driver.
     */
    static boolean mergesByMorsel(AggregatePlan plan) {
        if (!plan.isSingleGroup() || plan.hasGroupingSets() || !BatchAggregateCompiler.isRouted(plan.getAggregates()) || BatchAggregateCompiler.readsRowByRow(plan)) {
            return false;
        }
        boolean isOrdered = false;
        final ObjList<FunctionExpression> calls = plan.getAggregates();
        for (int i = 0, n = calls.size(); i < n; i++) {
            final FunctionExpression call = calls.getQuick(i);
            if (isSerial(call) || !BatchAggregateCompiler.mergesByMorsel(call)) {
                return false;
            }
            isOrdered |= BatchAggregateCompiler.mergeRule(call) == BatchAggregateCompiler.MergeRule.PER_GROUP_ORDER;
        }
        return isOrdered;
    }

    private static boolean canMergeAggregate(GroupingPlan plan, boolean stableGroups) {
        return mergeReason(plan, stableGroups) == null;
    }

    /**
     * Why the drivers of the input of {@code plan} cannot keep partial states for its final aggregate to merge, or null
     * when they can: it computes grouping sets or no aggregate, groups by a computed key that a merge cannot compute
     * again, see {@link #isMergeableKey}, or has an aggregate that runs in no parallel stage, that accumulates its
     * values in input order, whose merge depends on the order of the partial states, that takes a computed value by its
     * place in the table, or that reads a value only for some rows and reads one that can fail, or it reads no value of
     * its input. The partial state of each driver of an aggregate such as first() or bool_and() reads its argument at
     * rows of its own that a serial execution does not read, where a value that can fail may fail. With
     * {@code stableGroups}, the partitions of the groups that {@link BatchPartitionAggregate} keeps, the rows of each
     * group reach one state in input order, which no merge combines: only the reasons that do not depend on the order
     * of the partial states or on the rows a partial state reads remain.
     */
    private static @Nullable String mergeReason(GroupingPlan plan, boolean stableGroups) {
        final ObjList<FunctionExpression> aggregates = plan.getAggregates();
        if (plan instanceof AggregatePlan aggregate && aggregate.hasGroupingSets()) {
            return "computes grouping sets";
        }
        if (aggregates.size() == 0) {
            return "computes no aggregate";
        }
        final ObjList<BoundExpression> keys = plan.getGroupingExpressions();
        for (int i = 0; i < keys.size(); i++) {
            final BoundExpression key = keys.getQuick(i);
            if (!(key instanceof ColumnExpression) && !isMergeableKey(plan, key)) {
                return "groups by a computed key";
            }
        }
        boolean readsInput = keys.size() > 0 || plan instanceof SampleByPlan;
        // the partial states of an aggregation whose every call has a kernel are the kernels' states
        final boolean runsKernels = BatchAggregateCompiler.isRouted(aggregates);
        final boolean hasTokens = runsKernels && (!(plan instanceof SampleByPlan sample) || streamsSampleStates(sample));
        for (int i = 0; i < aggregates.size(); i++) {
            final FunctionExpression aggregate = aggregates.getQuick(i);
            // a call with a kernel merges by its family's rule, and legacy's function by its flags; legacy's functions
            // that merge by token keep the tokens of first() and last() alone
            final BatchAggregateCompiler.MergeRule rule = BatchAggregateCompiler.mergeRule(aggregate);
            if (isSerial(aggregate) || rule == BatchAggregateCompiler.MergeRule.NONE) {
                return "evaluates an aggregate that cannot run in parallel";
            }
            final FunctionFactory.OrderDependence order = aggregate.getOverload().getOrderDependence();
            // a kernel's partial states compare the tokens of the rows whose values it computes; one whose argument waits
            // for WAL progress would wait at rows a serial execution does not read, so it keeps the rules of legacy's
            // functions; a partition of the groups reads the rows of each group a serial execution reads, in input order
            final boolean isTokenMerge = rule == BatchAggregateCompiler.MergeRule.BY_TOKEN && hasTokens
                    && (stableGroups || !SqlExecutionRequirements.requiresLiveWalProgress(aggregate));
            if (rule == null || rule == BatchAggregateCompiler.MergeRule.BY_TOKEN && !isTokenMerge) {
                if (order == FunctionFactory.OrderDependence.INPUT_ORDER || (aggregate.getFunctionFlags() & BoundExpression.ORDER_SENSITIVE_ACCUMULATION) != 0) {
                    return "accumulates values in input order";
                }
                if (!stableGroups && order == FunctionFactory.OrderDependence.NONE && (aggregate.getFunctionFlags() & BoundExpression.ORDER_SENSITIVE_MERGE) != 0) {
                    return "merges partial values whose result depends on their order";
                }
            } else {
                if (rule == BatchAggregateCompiler.MergeRule.INPUT_ORDER
                        || !runsKernels && (aggregate.getFunctionFlags() & BoundExpression.ORDER_SENSITIVE_ACCUMULATION) != 0) {
                    return "accumulates values in input order";
                }
                if (!stableGroups && rule == BatchAggregateCompiler.MergeRule.PER_GROUP_ORDER) {
                    return "merges partial values whose result depends on their order";
                }
            }
            final boolean readsSomeRows = !aggregate.getOverload().isArgumentReadForEveryRow();
            final ObjList<BoundExpression> args = aggregate.getArguments();
            for (int j = 0; j < args.size(); j++) {
                final BoundExpression arg = args.getQuick(j);
                final int flags = arg.getFunctionFlags();
                final boolean constant = (flags & BoundExpression.CONSTANT) != 0;
                final boolean executionConstant = (flags & (BoundExpression.RUNTIME_CONSTANT | BoundExpression.STABLE_WITHIN_EXECUTION))
                        == (BoundExpression.RUNTIME_CONSTANT | BoundExpression.STABLE_WITHIN_EXECUTION);
                if (!constant && !executionConstant && !stableGroups) {
                    if (order == FunctionFactory.OrderDependence.TABLE_ORDER && !isTokenMerge
                            && !(arg instanceof ColumnExpression column && !column.isCast())) {
                        return "takes a computed value by its place in the table";
                    }
                    if (readsSomeRows && canFail(plan.getChild(), arg) || j == 0 && isTokenMerge && tokenValueGetterCanFail(aggregate)) {
                        return "reads a computed value for some rows only";
                    }
                }
                readsInput |= !constant;
            }
        }
        return readsInput ? null : "reads no value of its input";
    }

    /**
     * Whether a merge can take {@code key}, a computed key of {@code plan}, from the rows of its groups: the merge of
     * partial states computes the key of a group again from the group's first row, and the partitioned path materializes it
     * ahead of the updates. Such a key must give a row the same value every time, see
     * {@link BoundExpression#isVolatile}, be computed ahead of the updates, see
     * {@link BatchAggregateCompiler#isComputedAhead}, and run where the drivers run; and its value must not be a
     * SYMBOL, whose keys each driver would draw from a dictionary of its own. A SAMPLE BY keeps its own merge of
     * buckets, see {@link #canMergeSample}.
     */
    private static boolean isMergeableKey(GroupingPlan plan, BoundExpression key) {
        return plan instanceof AggregatePlan && !ColumnType.isSymbol(key.getDataType()) && !isSerial(key)
                && BatchAggregateCompiler.isComputedAhead(key) && !key.isVolatile();
    }

    /**
     * Whether a row of {@code value}, an expression over the output of {@code input} that an aggregate reads in its own
     * type, can fail, as the batch compile declares it: a call that the routing table declares fallible, see
     * {@link BatchScalarCompiler#canFail}, a computed value or an operand of a type whose conversions can fail, see
     * {@link BatchConversions#convertsWithoutFailure}, a column that can hold a failed value, and an operand of another
     * kind. A column that a table scan or a table function produces holds no error, one that a projection computes holds
     * the errors of its expression, and an aggregate, a window or an UNNEST computes the values of other columns, of
     * which a value that fails is an error of its cell, which the aggregate raises when it reads it.
     */
    static boolean canFail(LogicalPlan input, BoundExpression value) {
        return switch (value) {
            case ConstantExpression _, BindVariableExpression _, TypeExpression _ -> false;
            case ColumnExpression column -> column.isCast() || switch (LogicalPlans.columnSource(input, column.getColumnId())) {
                case ScanPlan _, FunctionSourcePlan _ -> false;
                // a projection that the column reaches under its own id computes it, one past a projection that passes
                // the column on under another id is not followed
                case ProjectPlan project -> {
                    final int index = project.getOutput().getColumnIndexById(column.getColumnId());
                    yield index < 0 || canFail(project.getChild(), project.getExpressions().getQuick(index));
                }
                default -> true;
            };
            case FunctionExpression call -> {
                boolean canFail = BatchScalarCompiler.canFail(call) || !BatchConversions.convertsWithoutFailure(call.getDataType());
                for (int i = 0, n = call.getArgumentCount(); i < n && !canFail; i++) {
                    final BoundExpression operand = call.argumentAt(i);
                    canFail = !BatchConversions.convertsWithoutFailure(operand.getDataType()) || canFail(input, operand);
                }
                yield canFail;
            }
            default -> true;
        };
    }

    /**
     * The choice of an aggregate that runs on one driver, so that it merges no partial states of its input's drivers:
     * a keyed one notes why, see {@link Parallelism#serial}, the WAL transaction the plan applies, why the drivers
     * cannot keep the states, see {@link #mergeReason}, or that its input reaches it as one stream; a global one merges
     * a single state.
     */
    StageChoice serialChoice(AggregatePlan plan) {
        if (plan.isSingleGroup()) {
            return StageChoice.SERIAL;
        }
        final Parallelism parallelism = state.parallelism();
        final String reason = parallelism.getWalReason() != null ? parallelism.getWalReason() : mergeReason(plan, false);
        return parallelism.serial(reason != null ? reason : "reads its input as one stream");
    }

    /**
     * The choice of a SAMPLE BY that runs on one driver: aligned to its first observation, it notes that it reads the
     * ordered input once where the context offers several drivers. The SAMPLE BY that merges the partial buckets of a
     * segment's drivers takes {@link #MERGED_SAMPLE_BY} instead.
     */
    StageChoice serialChoice(SampleByPlan plan) {
        return plan.getOffset() == null && state.parallelism().isSerialNoted()
                ? new StageChoice(1, "serial sample by reads the ordered input once") : StageChoice.SERIAL;
    }

    /**
     * Lowers the aggregate whose groups the drivers of the plan finalize in partitions by key, which
     * {@code explained} describes. The partitions are a plan fact, one for each driver the plan describes, which every
     * execution keeps whatever its own drivers; the final aggregate lays the groups out by their first rows, as a serial
     * aggregate does, whatever the partitions, see {@link BatchPartitionAggregate}.
     */
    private RecordMetadata partitionedAggregate(AggregatePlan aggregate, RecordMetadata metadata, ObjList<OperatorDescriptor<?>> operators,
                                        ObjList<ExplainNode> explained) throws SqlException {
        final int drivers = state.parallelism().getDrivers();
        final OutputSchema input = aggregate.getChild().getOutput();
        // Keep the aggregate's logical key order and map layout. Only the physical input gains the computed columns.
        final RecordMetadata argumentInput = metadata;
        final ProjectPlan keyProjection = PartitionAggregateDescriptor.keyProjection(aggregate);
        if (keyProjection != null) {
            final ProjectionDescriptor projection = new ProjectionDescriptor(keyProjection, metadata, false);
            add(operators, projection);
            projection.describe(state.scope());
            metadata = projection.getMetadata();
        }
        final PartitionAggregateDescriptor partition = new PartitionAggregateDescriptor(generator.mapConfiguration, aggregate, argumentInput, metadata, drivers);
        add(operators, partition);
        partition.describe(state.scope());
        explained.add(new ExplainNode("Partitioned Group By").workers(drivers).output(input));
        final AggregateDescriptor merging = AggregateDescriptor.mergingPartitions(generator.mapConfiguration, aggregate, metadata, partition);
        final RecordMetadata result = mergeAggregate(aggregate, merging, operators, explained);
        explained.getLast().workers(drivers).note("finalizes group partitions");
        return result;
    }

    /**
     * Lowers the aggregate that merges the partial states the execution holds under {@code partials}, which
     * {@code explained} describes, keeping the groups in the order of their first rows with {@code preserveOrder}. It
     * reads the first rows of the groups the drivers found, for their keys alone, so it computes no argument, ahead of
     * it or itself.
     */
    private RecordMetadata mergeAggregate(AggregatePlan aggregate, RecordMetadata metadata, ObjList<OperatorDescriptor<?>> operators,
                                  ObjList<ExplainNode> explained, Handle<ObjList<BatchPartialAggregate>> partials, boolean preserveOrder)
            throws SqlException {
        return mergeAggregate(aggregate, AggregateDescriptor.merging(generator.mapConfiguration, aggregate, metadata, partials, preserveOrder), operators,
                explained);
    }

    /**
     * Lowers the aggregate to a {@link BatchAggregate} over {@code base}, laying out its map and output functions as
     * legacy does, and returns the aggregate's metadata. Grouping sets aggregate in one pass, a map per set.
     */
    RecordMetadata aggregate(AggregatePlan plan, RecordMetadata base, ObjList<OperatorDescriptor<?>> operators) throws SqlException {
        final AggregateDescriptor descriptor = AggregateDescriptor.of(generator.mapConfiguration, plan, base);
        add(operators, descriptor);
        descriptor.describe(state.scope());
        return appendStreamOrderSort(plan, descriptor.getMetadata(), operators);
    }

    /**
     * Lowers the aggregate that reads its input through {@code lazy}, the order-sensitive chain below it, which it
     * takes, and returns the aggregate's metadata.
     */
    RecordMetadata lazyAggregate(AggregatePlan plan, LazyProjectionDescriptor lazy, ObjList<OperatorDescriptor<?>> operators) throws SqlException {
        final AggregateDescriptor descriptor = AggregateDescriptor.ofLazy(generator.mapConfiguration, plan, lazy);
        add(operators, descriptor);
        descriptor.describe(state.scope());
        return appendStreamOrderSort(plan, descriptor.getMetadata(), operators);
    }

    // A partial with no heap references can travel with its ordered input batch and be merged bucket by bucket.
    static boolean streamsSampleStates(SampleByPlan plan) {
        boolean ordersRows = false;
        for (int i = 0; i < plan.getAggregates().size(); i++) {
            final FunctionExpression call = plan.getAggregates().getQuick(i).withoutAggregateFilters();
            final AggregateLowering.Family family = call.getOverload().getAggregateLowering();
            if (family == null || !ColumnType.isFixedSize(call.getDataType())) {
                return false;
            }
            switch (family) {
                case FIRST, FIRST_NOT_NULL, LAST, LAST_NOT_NULL, ARG_MIN, ARG_MAX -> {
                    if (!ColumnType.isFixedSize(ColumnType.tagOf(BatchAggregateCompiler.argumentType(call, 0)))) {
                        return false;
                    }
                    ordersRows = true;
                }
                case COUNT, COUNT_STAR -> {
                    // The count lives entirely in its state word.
                }
                default -> {
                    return false;
                }
            }
        }
        return ordersRows;
    }

    // A worker may choose a value that the global winner would skip.
    static boolean tokenValueGetterCanFail(FunctionExpression aggregate) {
        final FunctionExpression call = aggregate.withoutAggregateFilters();
        return switch (call.getOverload().getAggregateLowering()) {
            case FIRST, LAST, ARG_MIN, ARG_MAX -> getterCanFail(call, 0);
            default -> false;
        };
    }

    private static boolean getterCanFail(FunctionExpression call, int index) {
        final BoundExpression argument = call.argumentAt(index);
        final int source = argument.getDataType();
        final int target = AggregateArguments.valueType(BatchAggregateCompiler.argumentType(call, index), argument);
        if (source == target || source == ColumnType.NULL || BatchConversions.convertsWithoutFailure(source)) {
            return false;
        }
        if (source == ColumnType.DATE || ColumnType.isTimestamp(source)) {
            // A DATE or microsecond timestamp overflows only when promoted to nanoseconds.
            return ColumnType.isTimestampNano(target);
        }
        return !ColumnType.isVarcharOrString(target) || !ColumnType.isVarcharOrString(source) && !ColumnType.isSymbol(source) && source != ColumnType.CHAR;
    }

    boolean canMergeSample(SampleByPlan plan, int base, int sampleIndex, OutputSchema input) {
        if (!canMergeAggregate(plan, false) || plan.isLinearFill()) {
            return false;
        }
        // A streaming limit can stop before a later bucket (and before an error in its expressions).
        for (int i = base; i < sampleIndex; i++) {
            if (state.chain.getQuick(i) instanceof LimitPlan) {
                return false;
            }
        }
        for (int i = 0; i < input.getColumnCount(); i++) {
            if (ColumnType.isSymbol(input.getColumnType(i)) && !input.isSymbolTableStatic(i)) {
                return false;
            }
        }
        // Partial token winners can read a computed value on more rows than the serial bucket. Its calculation
        // must be safe there, and a computed SYMBOL would carry a worker's private dictionary into the merge.
        final boolean streamsStates = streamsSampleStates(plan);
        for (int i = 0; i < plan.getAggregates().size(); i++) {
            final FunctionExpression call = plan.getAggregates().getQuick(i);
            final boolean token = streamsStates && BatchAggregateCompiler.mergeRule(call) == BatchAggregateCompiler.MergeRule.BY_TOKEN;
            final FunctionExpression baseCall = call.withoutAggregateFilters();
            for (int j = 0; j < call.getArgumentCount(); j++) {
                final BoundExpression argument = call.argumentAt(j);
                // A table column can be infallible in its own type while its overload's getter parses it. A worker
                // can demand a value the completed bucket skips, or fail before its preceding buckets have been emitted.
                if (streamsStates && j < baseCall.getArgumentCount() && getterCanFail(baseCall, j)) {
                    return false;
                }
                if ((argument.getFunctionFlags() & BoundExpression.CONSTANT) == 0
                        && !(argument instanceof ColumnExpression column && !column.isCast())
                        && (!token || argument.isVolatile() || !BatchAggregateCompiler.isComputedAhead(argument) || canFail(plan.getChild(), argument))) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Lowers the FILL to a {@link BatchFill} over its input, sorted by bucket first unless the input is a SAMPLE BY,
     * which emits its buckets in order. Lays out the fill of each column as legacy does.
     */
    RecordMetadata fill(FillPlan plan, RecordMetadata metadata, ObjList<OperatorDescriptor<?>> operators) throws SqlException {
        if (!(plan.getChild() instanceof SampleByPlan)) {
            final IntList sortKeys = new IntList(1);
            sortKeys.add(plan.getChild().getOutput().getColumnIndexById(plan.getTimestampColumnId()) + 1);
            add(operators, new SortDescriptor(generator.configuration, metadata, sortKeys));
        }
        final FillDescriptor descriptor = FillDescriptor.of(generator.mapConfiguration, plan, metadata);
        add(operators, descriptor);
        descriptor.describe(state.scope());
        return descriptor.getMetadata();
    }

    /**
     * Lowers the SAMPLE BY to a {@link BatchSampleByBucket}, which appends the bucket of each row, and a
     * {@link BatchAggregate} by bucket and keys, with the fill the SAMPLE BY states. Its groups come out in the order
     * of their first rows, so buckets ascend and the keys of a bucket follow their first rows in it, which is legacy's
     * order.
     */
    RecordMetadata sampleBy(SampleByPlan plan, RecordMetadata base, ObjList<OperatorDescriptor<?>> operators) throws SqlException {
        return sampleBy(plan, base, operators, null);
    }

    /**
     * Lowers the SAMPLE BY of a driver of a segment over rows of {@code base}, whose bucket stage joins the list the
     * execution holds under {@code buckets} and whose partial state joins the list under {@code partials}, and returns
     * the metadata of its rows with their buckets.
     */
    RecordMetadata partialSampleBy(SampleByPlan plan, RecordMetadata base, ObjList<OperatorDescriptor<?>> operators,
                                   Handle<ObjList<BatchPartialAggregate>> partials, Handle<ObjList<BatchSampleByBucket>> buckets)
            throws SqlException {
        final int timestampIndex = SampleByAggregateDescriptor.timestampIndex(plan, base);
        final SampleByBucketDescriptor bucket = new SampleByBucketDescriptor(plan, base, timestampIndex, false, buckets);
        add(operators, bucket);
        bucket.describe(state.scope());
        final PartialAggregateDescriptor partial = new PartialAggregateDescriptor(generator.mapConfiguration, plan, base, partials);
        add(operators, partial);
        partial.describe(state.scope());
        final GenericRecordMetadata metadata = SampleByAggregateDescriptor.bucketed(base, base.getColumnType(timestampIndex));
        if (streamsSampleStates(plan)) {
            String name = "partial_state";
            for (int i = 1; metadata.getColumnIndexQuiet(name) >= 0; i++) {
                name = "partial_state" + i;
            }
            metadata.add(new TableColumnMetadata(name, ColumnType.BINARY));
        }
        return metadata;
    }

    /**
     * Lowers the SAMPLE BY that merges the buckets of the partial states the execution holds under {@code partials},
     * over their rows with their buckets.
     */
    RecordMetadata mergeSampleBy(SampleByPlan plan, RecordMetadata base, ObjList<OperatorDescriptor<?>> operators,
                                 Handle<ObjList<BatchPartialAggregate>> partials) throws SqlException {
        return sampleBy(plan, base, operators, partials);
    }

    private static boolean isSharded(AggregatePlan plan) {
        return plan.getGroupingExpressions().size() > 0;
    }

    /**
     * Lowers the aggregate {@code aggregate} describes, which {@code explained} describes after its build.
     */
    private RecordMetadata mergeAggregate(AggregatePlan plan, AggregateDescriptor aggregate, ObjList<OperatorDescriptor<?>> operators,
                                          ObjList<ExplainNode> explained) throws SqlException {
        add(operators, aggregate);
        aggregate.describe(state.scope());
        explained.add(generator.explainer.explain(plan));
        return appendStreamOrderSort(plan, aggregate.getMetadata(), operators);
    }

    /**
     * Sorts the output of a stream-ordered aggregate by its stream key when the batch input delivers that key in the
     * opposite direction (for example, a backward stream GROUP BY over a forward scan).
     */
    private RecordMetadata appendStreamOrderSort(AggregatePlan plan, RecordMetadata metadata, ObjList<OperatorDescriptor<?>> operators) {
        final int streamKeyIndex = plan.getStreamKeyIndex();
        if (streamKeyIndex < 0 || generator.deliveries.of(plan).mode() != BatchDelivery.Mode.ORDERED) {
            return metadata;
        }
        final PhysicalProperties.ScanDirection desired = plan.isStreamBackward()
                ? PhysicalProperties.ScanDirection.BACKWARD
                : PhysicalProperties.ScanDirection.FORWARD;
        final PhysicalProperties.ScanDirection actual = PhysicalProperties.keyOrder(
                plan.getChild(), plan.getGroupingExpressions().getQuick(streamKeyIndex), OrderProof.NONE);
        if (actual == desired) {
            return metadata;
        }
        final IntList sortKeys = new IntList(1);
        sortKeys.add(plan.isStreamBackward() ? -(streamKeyIndex + 1) : streamKeyIndex + 1);
        add(operators, new SortDescriptor(generator.configuration, metadata, sortKeys));
        return metadata;
    }

    /**
     * {@code partials}: the partial states of the drivers of the input, whose buckets the aggregate merges, or null.
     */
    private RecordMetadata sampleBy(SampleByPlan plan, RecordMetadata base, ObjList<OperatorDescriptor<?>> operators,
                                    @Nullable Handle<ObjList<BatchPartialAggregate>> partials) throws SqlException {
        final ExecutionScope scope = state.scope();
        final SampleByBucketDescriptor bucket = new SampleByBucketDescriptor(plan, base, SampleByAggregateDescriptor.timestampIndex(plan, base),
                partials != null, new Handle<>("sample by bucket"));
        add(operators, bucket);
        bucket.describe(scope);
        final SampleByAggregateDescriptor aggregate = new SampleByAggregateDescriptor(generator.mapConfiguration, plan, base, partials);
        add(operators, aggregate);
        aggregate.describe(scope);
        final RecordMetadata metadata = aggregate.getMetadata();
        RecordMetadata filled = metadata;
        if (!plan.isFillNone()) {
            final FillDescriptor fill = FillDescriptor.ofSampleBy(generator.mapConfiguration, plan, metadata, aggregate.getKeyCount(),
                    aggregate.getMultiValueAggregates(), bucket.getBuckets(), aggregate.getInterpolation());
            add(operators, fill);
            fill.describe(scope);
            filled = fill.getMetadata();
        }
        if (!aggregate.isTimestampHidden()) {
            return filled;
        }
        // the hidden timestamp the fill read leaves the output
        final int hidden = plan.getGroupingExpressions().size();
        final GenericRecordMetadata selected = new GenericRecordMetadata();
        final IntList inputIndexes = new IntList(metadata.getColumnCount() - 1);
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (i != hidden) {
                selected.add(filled.getColumnMetadata(i));
                inputIndexes.add(i);
            }
        }
        final ColumnSelectionDescriptor selection = new ColumnSelectionDescriptor(selected, inputIndexes);
        add(operators, selection);
        selection.describe(state.scope());
        return selected;
    }
    /** The order guarantees of the rows presented to an aggregate. Lanes can visit their rows in any order. */
    enum FusionInput {
        FORWARD_SCAN, BACKWARD_SCAN, JOIN_PROBES, UNORDERED_LANES, ORDERED_ROWS
    }

    private enum Merge {
        PARTIAL("merges partial aggregates"),
        SCAN("merges partial groups"),
        MORSELS("merges the partial states of the morsels in scan order"),
        PARTITIONED(null);

        private final @Nullable String note;

        Merge(@Nullable String note) {
            this.note = note;
        }
    }

    /** A planning decision shared by the drivers and their consumer. The input retains ownership of its handles. */
    record Fusion(AggregatePlan plan, Merge merge) {
        static @Nullable Fusion choose(LogicalPlan consumer, FusionInput input) {
            if (!(consumer instanceof AggregatePlan plan)) {
                return null;
            }
            final Merge merge = switch (input) {
                case FORWARD_SCAN, BACKWARD_SCAN -> {
                    if (input == FusionInput.FORWARD_SCAN || !BatchAggregateCompiler.comparesRowOrder(plan.getAggregates())) {
                        if (mergesByMorsel(plan)) {
                            yield Merge.MORSELS;
                        }
                        if (canMergeAggregate(plan, false) || LogicalPlans.isCount(plan)) {
                            yield Merge.SCAN;
                        }
                    }
                    yield requiresOrderedPartitions(plan) ? Merge.PARTITIONED : null;
                }
                case JOIN_PROBES -> {
                    if (plan.isSingleGroup()) {
                        yield canReorderAggregateInput(plan) && hasDirectAggregateArguments(plan) ? Merge.PARTIAL : null;
                    }
                    yield canPartitionAggregate(plan) ? Merge.PARTITIONED : null;
                }
                case UNORDERED_LANES -> canReorderAggregateInput(plan) ? Merge.PARTIAL : null;
                case ORDERED_ROWS -> canPartitionAggregate(plan) ? Merge.PARTITIONED : null;
            };
            return merge != null ? new Fusion(plan, merge) : null;
        }

        static ExplainNode partialNode(int drivers, OutputSchema output, ExplainNode input) {
            return new ExplainNode("Partial Group By").workers(drivers).output(output).child(input);
        }

        /** Adds the driver state described by this choice to the handle that its merge will read. */
        void addPartial(BatchAggregatePlanner planner, RecordMetadata metadata, ObjList<OperatorDescriptor<?>> stages,
                        Handle<ObjList<BatchPartialAggregate>> partials, boolean emitKeys, boolean branchLane) throws SqlException {
            assert !isPartitioned();
            final PartialAggregateDescriptor descriptor = new PartialAggregateDescriptor(planner.generator.mapConfiguration, plan, metadata,
                    partials, emitKeys, isSharded(plan), branchLane);
            add(stages, descriptor);
            descriptor.describe(planner.state.scope());
        }

        RecordMetadata finish(BatchAggregatePlanner planner, RecordMetadata metadata, ObjList<OperatorDescriptor<?>> operators,
                              ObjList<ExplainNode> explained, @Nullable Handle<ObjList<BatchPartialAggregate>> partials,
                              int lanes, boolean preserveOrder) throws SqlException {
            if (isPartitioned()) {
                assert partials == null;
                return planner.partitionedAggregate(plan, metadata, operators, explained);
            }
            assert partials != null;
            final RecordMetadata result = planner.mergeAggregate(plan, metadata, operators, explained, partials, preserveOrder);
            explained.getLast().workers(plan.isSingleGroup() ? 1 : Math.min(lanes, planner.state.parallelism().getDrivers())).note(merge.note);
            return result;
        }

        boolean fixesMorsels() {
            return merge == Merge.MORSELS;
        }

        boolean isPartitioned() {
            return merge == Merge.PARTITIONED;
        }
    }
}
