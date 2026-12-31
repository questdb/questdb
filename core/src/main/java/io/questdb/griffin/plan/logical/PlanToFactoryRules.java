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

package io.questdb.griffin.plan.logical;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GeoHashes;
import io.questdb.cairo.RecordSinkFactory;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.map.RecordValueSinkFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlKeywords;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.NumericException;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The shapes codegen builds from plan nodes: which nodes one factory covers (a filter fused into its scan, a LATEST
 * BY or DISTINCT built into a scan, a filter a parallel consumer steals, the base a GROUP BY, SAMPLE BY or LATEST BY
 * reads) and the layout of the factory it builds (its column names, designated timestamp and vector form). Operator
 * planning, plan verification, {@link PhysicalProperties} and codegen read them; {@link LogicalPlans} holds the plan
 * facts they are built on and never reads them.
 */
public final class PlanToFactoryRules {
    /**
     * The keys of a later join step read columns of a join step, see {@link #keyTableReads}, that hold one value for a
     * master row and every row of the key chain it finds.
     */
    public static final int KEY_TABLE_PER_MASTER_ROW = 1;
    /**
     * The keys of a later join step read columns of a join step, see {@link #keyTableReads}, that hold one value for a
     * slave row and every row of the key chain it finds when the step hashes its master.
     */
    public static final int KEY_TABLE_PER_SLAVE_ROW = 2;
    /**
     * The keys of a later join step read nothing but columns of a join step, see {@link #keyTableReads}, so a row the
     * step NULL-extends holds in them the key the later step looks up for it.
     */
    public static final int KEY_TABLE_PER_NULL_EXTENDED_ROW = 4;
    /**
     * The most rows of its NULL key chain a RIGHT or FULL hash join step that defers matching them matches in one pass
     * over its probed rows, see {@link #deferredNullKeyBatchRows}: the batches grow with the work of the passes before
     * them, and this bound keeps the memory of a batch small while each pass costs at least as many evaluations as it
     * has rows.
     */
    public static final long MAX_DEFERRED_NULL_KEY_BATCH_ROWS = 4_096;
    /**
     * The most slots per master row, offsets times slaves, for which a HORIZON JOIN projection over a master with
     * random access runs in parallel, see {@link #isHorizonWithinSlotCap}.
     */
    public static final int MAX_HORIZON_SLOTS_PER_MASTER_ROW = 100;
    // The match filter of a step reads a master column, see memoReads().
    private static final int MEMO_READS_MASTER = 1;
    // The match filter of a step reads something no memo keys, see memoReads().
    private static final int MEMO_READS_REJECTED = 2;
    // The match filter of a step reads a slave column, see memoReads().
    private static final int MEMO_READS_SLAVE = 4;

    private PlanToFactoryRules() {
    }

    /**
     * The input the generator builds a GROUP BY over: the aggregate's input past renames, without a projection that
     * only declares the designated timestamp.
     */
    public static LogicalPlan aggregateBase(AggregatePlan aggregate) {
        return timestampDeclarationBase(LogicalPlans.skipRenames(aggregate.getChild()));
    }

    /**
     * The factory the shape of the aggregate, the access path of the scan under it and the fusion of the GROUP BY into
     * the hash join under it decide, which operator planning records, see {@link AggregatePlan#getFactory}.
     */
    public static AggregateFactory derivedAggregateFactory(AggregatePlan aggregate) {
        if (aggregate.getAlgorithm() == AggregatePlan.Algorithm.HASH_JOIN) {
            return AggregateFactory.GROUP_BY;
        }
        if (postingDistinctScan(aggregate) != null) {
            return AggregateFactory.POSTING_DISTINCT;
        }
        if (horizonRead(aggregate) != null) {
            return AggregateFactory.HORIZON;
        }
        if (LogicalPlans.isCount(aggregate)) {
            return AggregateFactory.COUNT;
        }
        return isSingleRowTimestamp(aggregate) ? AggregateFactory.TIMESTAMP_ENDPOINT : AggregateFactory.GROUP_BY;
    }

    /**
     * Whether the factory of the aggregate, which groups by no grouping sets, may serve shared cursors as far as its
     * shape decides it before operator planning, see {@link #derivedAggregateFactory}: a GROUP BY that is no count,
     * horizon or timestamp endpoint aggregate. Access path planning may still read it through a posting-index distinct,
     * which serves none.
     */
    public static boolean mayServeSharedCursors(AggregatePlan aggregate) {
        assert !aggregate.hasGroupingSets();
        return horizonRead(aggregate) == null && !LogicalPlans.isCount(aggregate) && !isSingleRowTimestamp(aggregate);
    }

    /**
     * How the generator reads the rows of a source read's source where the source's factory serves the read no shared
     * cursor, see {@link SourceReadPlan.Shape}: {@code readColumnIds} holds the columns whose computations decide
     * whether the source yields the same rows each time, see {@link LogicalPlans#isResultStable}, and
     * {@code copiedColumnIds} the columns a copy of its rows would hold, every column when it is null, see
     * {@link #copyRejectedColumn(LogicalPlan, IntHashSet)}.
     */
    public static SourceReadPlan.Shape sourceReadShape(LogicalPlan source, boolean isParallelGroupByEnabled, IntHashSet readColumnIds,
                                                       @Nullable IntHashSet copiedColumnIds) {
        if (!LogicalPlans.isRebuildableForSourceRead(source)) {
            return copyRejectedColumn(source, copiedColumnIds) >= 0 ? SourceReadPlan.Shape.UNREADABLE : SourceReadPlan.Shape.ROW_COPY;
        }
        if (LogicalPlans.isResultStable(source, isParallelGroupByEnabled, readColumnIds)) {
            return SourceReadPlan.Shape.REREADABLE;
        }
        return copyRejectedColumn(source, copiedColumnIds) >= 0 ? SourceReadPlan.Shape.REBUILT : SourceReadPlan.Shape.ROW_COPY;
    }

    /**
     * The index of the first column of the plan's output a copy of its rows cannot carry, see {@link #isCopyCarried};
     * -1 when a copy carries every column. A factory that keeps copies of the rows of an input, see
     * {@link #isInputRowCopied}, reads only an input whose columns a copy carries.
     */
    public static int copyRejectedColumn(LogicalPlan plan) {
        return copyRejectedColumn(plan, null);
    }

    /**
     * As {@link #copyRejectedColumn(LogicalPlan)}, among the columns {@code readColumnIds} holds; every column when it
     * is null.
     */
    public static int copyRejectedColumn(LogicalPlan plan, @Nullable IntHashSet readColumnIds) {
        final OutputSchema schema = plan.getOutput();
        final boolean isEmpty = PhysicalProperties.isKnownEmpty(plan);
        for (int i = 0, n = schema.getColumnCount(); i < n; i++) {
            if ((readColumnIds == null || readColumnIds.contains(schema.getColumnId(i))) && !isCopyCarried(schema.getColumnType(i), isEmpty)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * The index of the first column of the output of the first {@code inputCount} ordered inputs of the join, at least
     * two, that a copy of their rows cannot carry, see {@link #isCopyCarried}; -1 when a copy carries every column. The
     * join of the inputs may return rows even when one of them returns none, so the copy holds values of every column.
     */
    public static int masterCopyRejectedColumn(JoinPlan join, int inputCount) {
        assert inputCount > 1 : "the copy of the first input is the input's own";
        final OutputSchema schema = join.getOrderedInputs().getQuick(inputCount - 1).getOutput();
        for (int i = 0, n = schema.getColumnCount(); i < n; i++) {
            if (!isCopyCarried(schema.getColumnType(i), false)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * The UNNEST step of the join whose rows the parallel filter over {@code scan}, the join's master, can count for
     * each master row it keeps: the arguments of the only UNNEST step read columns of the scan alone, and every other
     * step emits at least one row for each row of its master, see {@link LogicalPlans#isMasterRowPreserved(JoinInput)},
     * so the last master rows UNNEST returns n rows for join at least n rows. The filter counts over page frames only.
     * Null otherwise.
     */
    public static @Nullable UnnestSpec countedUnnest(JoinPlan join, ScanPlan scan) {
        if (scan.getAccessPath() != ScanPlan.AccessPath.PAGE_FRAMES || scan.getResidualAlgorithm() == null
                || !scan.getResidualAlgorithm().isParallel()) {
            return null;
        }
        UnnestSpec counted = null;
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = 1, n = ordered.size(); i < n; i++) {
            final JoinInput step = ordered.getQuick(i);
            if (step.getJoinType() != JoinKind.UNNEST) {
                if (!LogicalPlans.isMasterRowPreserved(step)) {
                    return null;
                }
                continue;
            }
            if (counted != null || step.getPostJoinFilter() != null) {
                return null;
            }
            counted = step.getUnnest();
            for (int j = 0, m = counted.getExpressions().size(); j < m; j++) {
                if (!LogicalPlans.readsOnly(counted.getExpressions().getQuick(j), scan.getOutput())) {
                    return null;
                }
            }
        }
        return counted;
    }

    /**
     * The name the generator's factory gives column {@code index} of the plan: a count aggregate, read through
     * filters, names its column {@code count} under any spelling of that name.
     */
    public static CharSequence factoryColumnName(LogicalPlan plan, int index) {
        final CharSequence name = plan.getOutput().getColumnName(index);
        return LogicalPlans.skipFilters(plan) instanceof AggregatePlan aggregate && LogicalPlans.isCount(aggregate) && SqlKeywords.isCountKeyword(name)
                ? "count" : name;
    }

    /**
     * The index, in the output of the temporal join step's slave, of the first column a copy of the slave rows carries,
     * see {@link #isCopyCarried}, but the map value of the full-fat ASOF or LT join does not hold: a column that is not
     * a slave key, which the join stores in its map value, of a type such as a variable-size one, or a RECORD of a
     * slave that returns no rows. -1 when the map value holds every such column. The full-fat join keeps copies of the
     * slave rows, see {@link #isInputRowCopied}, so it carries no column a copy does not carry either, see
     * {@link #copyRejectedColumn}.
     */
    public static int fullFatTemporalRejectedColumn(JoinInput step) {
        final OutputSchema slave = step.getInput().getOutput();
        final boolean isEmpty = PhysicalProperties.isKnownEmpty(step.getInput());
        for (int i = 0, n = slave.getColumnCount(); i < n; i++) {
            final int type = slave.getColumnType(i);
            if (!RecordValueSinkFactory.isSupportedColumnType(type) && isCopyCarried(type, isEmpty) && !step.hasKeyOn(slave.getColumnId(i))) {
                return i;
            }
        }
        return -1;
    }

    /**
     * The table scan the generator builds the filter into, or null when it filters the factory of its input.
     */
    public static ScanPlan fusedScan(FilterPlan filter) {
        return filter.getChild() instanceof ScanPlan scan && !scan.isSequencedUpdate() ? scan : null;
    }

    /**
     * The plan the generator builds the factory of {@code plan} from: a projection that passes its input through
     * and a filter it folds to true build none.
     */
    public static LogicalPlan generatedPlan(LogicalPlan plan) {
        while (true) {
            if (plan instanceof ProjectPlan project && isPassThroughProjection(project)) {
                plan = project.getChild();
            } else if (plan instanceof FilterPlan filter && !isFusedFilter(filter)
                    && filter.getPredicate() instanceof ConstantExpression constant && constant.getLongValue() != 0) {
                plan = filter.getChild();
            } else {
                return plan;
            }
        }
    }

    /**
     * The window the generator builds the factory of {@code plan} from: the window itself, or the window under a
     * projection of its output, which the window factory builds; null otherwise.
     */
    public static WindowPlan generatedWindow(LogicalPlan plan) {
        if (plan instanceof WindowPlan window) {
            return window;
        }
        return plan instanceof ProjectPlan project && projectionFactory(project) == ProjectionFactory.WINDOW ? (WindowPlan) project.getChild() : null;
    }

    /**
     * The window join under a column-only projection of its output, which the window join factory builds; null
     * otherwise.
     */
    public static WindowJoinPlan generatedWindowJoin(ProjectPlan project) {
        return projectionFactory(project) == ProjectionFactory.WINDOW_JOIN ? (WindowJoinPlan) project.getChild() : null;
    }

    /**
     * True when the order a sort requests reaches a filtered table scan, directly, through a window, or as
     * the master of a join that preserves master order.
     */
    public static boolean hasAdvisedInput(LogicalPlan plan) {
        plan = LogicalPlans.skipProjects(plan);
        if (plan instanceof WindowPlan) {
            return hasNativeFilterInput(plan.inputAt(0));
        }
        return hasNativeFilterInput(plan) || hasOrderedJoinMasterInput(plan);
    }

    /**
     * True when every GeoHash prefix the within() call tests is a constant the column takes, so that
     * {@link #withinPrefixes} collects them.
     */
    public static boolean hasConstantWithinPrefixes(FunctionExpression within) {
        final int columnType = within.argumentAt(0).getDataType();
        for (int i = 1, n = within.getArgumentCount(); i < n; i++) {
            if (!(within.argumentAt(i) instanceof ConstantExpression prefix)
                    || !GeoHashes.isNormalizableGeoPrefix(prefix.getLongValue(), prefix.getDataType(), columnType)) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when the plan, under any projections, filters a table scan, so the scan's access path serves the filter.
     */
    public static boolean hasNativeFilterInput(LogicalPlan plan) {
        plan = LogicalPlans.skipProjects(plan);
        return plan instanceof FilterPlan filter && filter.getChild() instanceof ScanPlan;
    }

    /**
     * True when the plan, under any projections, is a join that keeps its master's order over a filtered table scan.
     */
    public static boolean hasOrderedJoinMasterInput(LogicalPlan plan) {
        plan = LogicalPlans.skipProjects(plan);
        return plan instanceof JoinPlan join && LogicalPlans.isMasterOrderPreserved(join)
                && hasNativeFilterInput(join.getOrderedInputs().getQuick(0).getInput());
    }

    /**
     * True when the factory of the plan names its columns as the plan does: everywhere but over a join of several
     * inputs, directly or through nodes that forward its columns or projections that pass them through, whose factories
     * name its columns qualifier.name, which the plan does not model.
     */
    public static boolean hasPlannedColumnNames(LogicalPlan plan) {
        while (plan instanceof ForwardingPlan || plan instanceof ProjectPlan project && isPassThroughProjection(project)) {
            plan = plan.inputAt(0);
        }
        return !(plan instanceof JoinPlan join && join.getOrderedInputs().size() > 1);
    }

    /**
     * Whether the aggregate has a single vector key and a vector implementation of every aggregate call.
     */
    public static boolean hasVectorShape(AggregatePlan plan) {
        final ObjList<BoundExpression> keys = plan.getGroupingExpressions();
        if (keys.size() != 1 || plan.hasGroupingSets() || vectorKey(keys.getQuick(0)) == null) {
            return false;
        }
        for (int i = 0, n = plan.getAggregates().size(); i < n; i++) {
            if (!isVectorAggregate(plan.getAggregates().getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * The selection a HORIZON JOIN reads the filter of its slave through: the {@link #temporalSlaveProjection} that
     * keeps the designated timestamp of its input, under any name; null otherwise.
     */
    public static ProjectPlan horizonSlaveProjection(LogicalPlan slave) {
        final ProjectPlan project = temporalSlaveProjection(slave);
        if (project == null) {
            return null;
        }
        final int timestampIndex = PhysicalProperties.timestampIndex(project);
        if (timestampIndex < 0) {
            return null;
        }
        final int inputId = ((ColumnExpression) project.getExpressions().getQuick(timestampIndex)).getColumnId();
        final LogicalPlan input = project.getChild();
        return input.getOutput().getColumnIndexById(inputId) == PhysicalProperties.timestampIndex(input) ? project : null;
    }

    /**
     * The filter a HORIZON JOIN steals from its slave and applies to the slave rows before it matches them: the filter
     * the generator builds the slave from, or the one under the selection {@link #horizonSlaveProjection} reads it
     * through; null when there is none, or when access path planning left a fused filter no residual, whose scan then
     * applies the whole predicate itself.
     */
    public static FilterPlan horizonStolenFilter(LogicalPlan slave) {
        final ProjectPlan projection = horizonSlaveProjection(slave);
        final FilterPlan filter = stolenFilter(projection != null ? projection.getChild() : slave);
        if (filter == null) {
            return null;
        }
        final ScanPlan scan = fusedScan(filter);
        return scan == null || scan.getResidual() != null ? filter : null;
    }

    /**
     * The HORIZON JOIN the aggregate builds into its factory, whose master the aggregate reads as its input, see
     * {@link AggregateFactory#HORIZON}; null for any other plan.
     */
    public static HorizonJoinPlan horizonRead(LogicalPlan plan) {
        return plan instanceof AggregatePlan aggregate && aggregate.getChild() instanceof HorizonJoinPlan horizon
                && horizon.getConsumer() == HorizonJoinPlan.Consumer.AGGREGATE ? horizon : null;
    }

    /**
     * How the factory of the plan reads the rows of its input {@code index}, the node {@link #accessedInput} gives, which
     * decides whether the input needs random access and whether the factory reads a copy of its rows, see
     * {@link LogicalPlan#getOutputCopy()}. A join reads its master by row id for a first step that reads its master so,
     * see {@link #isMasterReadByRowId}, its slave by row id for a SPLICE, light temporal or light hash step, unless the
     * light hash step hashes its master and streams its slave, see {@link BuildSide#MASTER}, and, before operator
     * planning decides the step, for an ASOF or LT step over a slave column its full-fat join cannot carry, see
     * {@link #isFullFatTemporalRejected}; it reads an input again for each row of
     * another for a nested loop, see {@link JoinInput#isSlaveRewound()}, and before a step that reads its master again,
     * see {@link JoinInput#isMasterRewound()}, unless a rewind does not read that input again, see
     * {@link #isSlaveRereadOnRewind}. A sort whose algorithm keeps row ids, see {@link SortPlan.Algorithm#isInputReadByRowId},
     * reads its input by row id, as a UNION ALL reads its right input when it sorts that branch so; a light cached
     * window and a time-series DISTINCT read their input by row id. A serial HORIZON JOIN, or the aggregate that builds
     * one, see {@link #horizonRead}, reads the master by row id; a fill reads its input by row id for PREV values, see
     * {@link #isPrevRowRead}, or for the light sort of its buckets, see {@link FillPlan#getSortAlgorithm}, and the base
     * of a SAMPLE BY with keys once more; a LATEST BY that does not scan a table
     * reads its base once more or by row id; a LIMIT operator that may count from the last row reads its input once
     * more. The other consumers read as far as operator planning decided them. Before operator planning decides, a
     * join step that may read by row id, as above, a HORIZON JOIN, the aggregate that builds one and a fill that reads
     * PREV rows may read by row id, see {@link InputAccess#MAYBE_BY_ROW_ID}, which order planning asks of, and every
     * other undecided consumer reads each input once: a LATEST BY reads its base by row id only where the base offers
     * it, and a sort, window or DISTINCT only over an input with random access.
     */
    public static InputAccess inputAccess(LogicalPlan plan, int index) {
        return switch (plan) {
            case JoinPlan join -> joinInputAccess(join.getOrderedInputs(), index);
            case HorizonJoinPlan horizon -> {
                if (index != 0 || horizon.getConsumer() != HorizonJoinPlan.Consumer.PROJECTION) {
                    yield InputAccess.ONCE;
                }
                final HorizonJoinPlan.Algorithm algorithm = horizon.isPhysicalFactReadable() ? horizon.getAlgorithm() : null;
                yield algorithm == null ? InputAccess.MAYBE_BY_ROW_ID
                        : algorithm == HorizonJoinPlan.Algorithm.SERIAL ? InputAccess.BY_ROW_ID : InputAccess.ONCE;
            }
            case AggregatePlan aggregate when horizonRead(aggregate) != null -> {
                final AggregatePlan.Algorithm algorithm = aggregate.isPhysicalFactReadable() ? aggregate.getAlgorithm() : null;
                yield algorithm == null ? InputAccess.MAYBE_BY_ROW_ID
                        : algorithm == AggregatePlan.Algorithm.SERIAL ? InputAccess.BY_ROW_ID : InputAccess.ONCE;
            }
            case SortPlan sort -> isInputReadByRowId(sort.getAlgorithm()) ? InputAccess.BY_ROW_ID : InputAccess.ONCE;
            case SetOperationPlan operation ->
                    index == 1 && isInputReadByRowId(operation.getRightBranchSort()) ? InputAccess.BY_ROW_ID : InputAccess.ONCE;
            case WindowPlan window ->
                    window.getAlgorithm() == WindowPlan.Algorithm.CACHED_LIGHT ? InputAccess.BY_ROW_ID : InputAccess.ONCE;
            case DistinctPlan distinct ->
                    distinct.getAlgorithm() == DistinctPlan.Algorithm.TIME_SERIES ? InputAccess.BY_ROW_ID : InputAccess.ONCE;
            case FillPlan fill -> switch (fill.isPhysicalFactReadable() ? fill.getAlgorithm() : null) {
                case SAMPLE_BY_ROWS ->
                        isKeyedSampleBy((SampleByPlan) fill.getChild()) ? InputAccess.REREAD : InputAccess.ONCE;
                case SORTED -> isInputReadByRowId(fill.getSortAlgorithm()) ? InputAccess.BY_ROW_ID : InputAccess.ONCE;
                case INPUT_ORDER -> isPrevRowRead(fill) ? InputAccess.BY_ROW_ID : InputAccess.ONCE;
                case null -> isPrevRowRead(fill) ? InputAccess.MAYBE_BY_ROW_ID : InputAccess.ONCE;
            };
            case LatestByPlan latest -> switch (latest.getAlgorithm()) {
                case MATERIALIZED -> InputAccess.REREAD;
                case LIGHT, ASCENDING_LIGHT -> InputAccess.BY_ROW_ID;
                case null -> InputAccess.ONCE;
            };
            case LimitPlan limit -> limit.getApplication() == LimitPlan.Application.OPERATOR
                    && (LogicalPlans.mayBeNegativeLimit(limit.getLo()) || limit.getHi() != null && LogicalPlans.mayBeNegativeLimit(limit.getHi()))
                    ? InputAccess.REREAD : InputAccess.ONCE;
            case AggregatePlan _, DomainReadPlan _, FilterPlan _, FunctionSourcePlan _, GuardedReadPlan _,
                 ProjectPlan _,
                 SampleByPlan _, ScanPlan _, SourceReadPlan _, WindowJoinPlan _ -> InputAccess.ONCE;
        };
    }

    /**
     * True when the generator builds the filter into the factory of the table scan under it.
     */
    public static boolean isFusedFilter(FilterPlan filter) {
        return fusedScan(filter) != null;
    }

    /**
     * True when the HORIZON JOIN matches at most {@link #MAX_HORIZON_SLOTS_PER_MASTER_ROW} slaves and offsets per
     * master row. Past that, a projection over a master with random access runs serially: the parallel projection
     * cuts the master into frames that shrink as the slots grow, and every frame costs a reduce task.
     */
    public static boolean isHorizonWithinSlotCap(HorizonJoinPlan horizon) {
        return (long) horizon.getOffsetValues().size() * horizon.getSlaves().size() <= MAX_HORIZON_SLOTS_PER_MASTER_ROW;
    }

    /**
     * True when a node the generator builds into the factory of the plan, rather than alone, carries a copy of its
     * rows, see {@link LogicalPlan#getOutputCopy()}, which no factory would hold: the projections and the sort a sorted
     * LIMIT builds, the window or window join a projection builds and the HORIZON JOIN an aggregate builds.
     */
    public static boolean isInlineInputCopied(LogicalPlan plan) {
        return switch (plan) {
            case LimitPlan limit -> {
                if (!LogicalPlans.hasSortUnderStableProjects(limit.getChild())) {
                    yield false;
                }
                LogicalPlan node = limit.getChild();
                while (node instanceof ProjectPlan && node.getOutputCopy() == null) {
                    node = node.inputAt(0);
                }
                yield node.getOutputCopy() != null;
            }
            case ProjectPlan project -> (projectionFactory(project) == ProjectionFactory.WINDOW
                    || projectionFactory(project) == ProjectionFactory.WINDOW_JOIN)
                    && project.getChild().getOutputCopy() != null;
            case AggregatePlan aggregate ->
                    horizonRead(aggregate) != null && aggregate.getChild().getOutputCopy() != null;
            case DistinctPlan _, DomainReadPlan _, FillPlan _, FilterPlan _, FunctionSourcePlan _, GuardedReadPlan _,
                 HorizonJoinPlan _, JoinPlan _, LatestByPlan _, SampleByPlan _, ScanPlan _, SetOperationPlan _,
                 SortPlan _, SourceReadPlan _, WindowJoinPlan _, WindowPlan _ -> false;
        };
    }

    /**
     * True when the factory of the plan, by the algorithm operator planning records, keeps copies of the rows of its
     * input {@code index}, see {@link #accessedInput}, which hold only the columns a copy holds, see
     * {@link #copyRejectedColumn}: a sort whose algorithm copies the rows, see {@link SortPlan.Algorithm#isRowCopied},
     * as does a UNION ALL that sorts its right branch so and a fill that sorts its buckets so; the cached window, see
     * {@link WindowPlan.Algorithm#CACHED}; and a join that keeps the rows of a slave, the full-fat hash join of a slave
     * it does not empty, see {@link #isSlaveEmptied}, and the full-fat ASOF or LT join.
     */
    public static boolean isInputRowCopied(LogicalPlan plan, int index) {
        return switch (plan) {
            case SortPlan sort -> isRowCopied(sort.getAlgorithm());
            case SetOperationPlan operation -> index == 1 && isRowCopied(operation.getRightBranchSort());
            case FillPlan fill -> fill.isPhysicalFactReadable() && isRowCopied(fill.getSortAlgorithm());
            case WindowPlan window -> window.getAlgorithm() == WindowPlan.Algorithm.CACHED;
            case JoinPlan join -> index > 0 && isSlaveRowCopied(join.getOrderedInputs().getQuick(index));
            case AggregatePlan _, DistinctPlan _, DomainReadPlan _, FilterPlan _, FunctionSourcePlan _,
                 GuardedReadPlan _,
                 HorizonJoinPlan _, LatestByPlan _, LimitPlan _, ProjectPlan _, SampleByPlan _, ScanPlan _,
                 SourceReadPlan _, WindowJoinPlan _ -> false;
        };
    }

    /**
     * True when the factory of the plan, which reads its input again, see {@link #inputAccess}, gives its own consumer
     * the row ids of the input's rows, so it has random access exactly where its input does: a LATEST BY that keeps a
     * copy of the latest row of each key and reads its base again for the rows at their positions.
     */
    public static boolean isInputRowIdPassedOn(LogicalPlan plan) {
        return plan instanceof LatestByPlan latest && latest.getAlgorithm() == LatestByPlan.Algorithm.MATERIALIZED;
    }

    /**
     * True when the projection passes the planned columns of its input through: it selects every input column, in
     * order, under the name and type the input's output schema gives it, and designates the input's timestamp. The
     * planner looks through such a projection for a filter, a scan or page frames. It is a fact of the plan, not of the
     * factories: the factory of a join of several inputs, directly or under nodes that forward its columns, names
     * them qualifier.name, so the generator keeps a selection over it, see {@link #isProjectionElided}; such a join
     * exposes a filter, a scan or page frames no more than the selection does.
     */
    public static boolean isPassThroughProjection(ProjectPlan project) {
        return isColumnPassThrough(project, null, PhysicalProperties.timestampIndex(project),
                PhysicalProperties.timestampIndex(project.getChild()));
    }

    /**
     * True when the generator builds no factory for the projection over the factory whose columns {@code layout}
     * lists: it selects every column of the factory, in order, under the name and type the factory gives it, and
     * designates the timestamp the factory designates.
     */
    public static boolean isProjectionElided(ProjectPlan project, RecordMetadata layout, int timestampIndex, int inputTimestampIndex) {
        return isColumnPassThrough(project, layout, timestampIndex, inputTimestampIndex);
    }

    /**
     * True when the SAMPLE BY groups by a key besides its bucket.
     */
    public static boolean isKeyedSampleBy(SampleByPlan sample) {
        final ObjList<BoundExpression> keys = sample.getGroupingExpressions();
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (((ColumnExpression) keys.getQuick(i)).getColumnId() != sample.getTimestampColumnId()) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when the temporal join step matches on keys: a sole key pairing the master's designated timestamp, at
     * {@code masterTimestampIndex} of {@code masterOutput}, with the slave's, at {@code slaveTimestampIndex}, adds no
     * key, and the generator drops it.
     */
    public static boolean isKeyedTemporalJoin(JoinInput step, OutputSchema masterOutput, int masterTimestampIndex, int slaveTimestampIndex) {
        final ObjList<JoinKey> keys = step.getKeys();
        if (keys.size() != 1) {
            return keys.size() > 0;
        }
        return masterOutput.getColumnIndexById(keys.getQuick(0).getMasterColumnId()) != masterTimestampIndex
                || step.getInput().getOutput().getColumnIndexById(keys.getQuick(0).getSlaveColumnId()) != slaveTimestampIndex;
    }

    /**
     * Whether the generator hash-joins an empty master to the step's input instead of the join's master: a keyed RIGHT
     * join whose ON residual is constant false, so no master row matches and the join emits each slave row once.
     */
    public static boolean isMasterEmptied(JoinInput step) {
        return step.getJoinType() == JoinKind.RIGHT_OUTER && isNeverMatchingKeyedStep(step);
    }

    /**
     * Whether a NULL key gate of the outer join step {@code step} reads the key {@code key} of {@code gateStep}, a later
     * INNER step of the same join, see {@link #nullKeyGateStep}: the key pairs a key column of {@code step} with a
     * column of the input of {@code gateStep}, whose two types join keys match exactly the values {@code =} pairs, see
     * {@link LogicalPlans#isKeyMatchType}. A row that {@code step} NULL-extends holds the value a NULL record reads in
     * that key column, so {@code gateStep} pairs it only with a row of its input that holds the same value in its own.
     */
    public static boolean isNullKeyGateKey(JoinInput step, JoinInput gateStep, JoinKey key) {
        final int masterId = key.getMasterColumnId();
        if (!step.hasKeyOn(masterId)) {
            return false;
        }
        final OutputSchema master = gateStep.getOutput();
        final OutputSchema slave = gateStep.getInput().getOutput();
        return LogicalPlans.isKeyMatchType(master.getColumnType(master.getColumnIndexById(masterId)),
                slave.getColumnType(slave.getColumnIndexById(key.getSlaveColumnId())));
    }

    /**
     * Whether the join step checks that the master columns of its keys hold the values of a NULL record, see
     * {@link JoinInput#getNullKeyCheck}: its ON residual decides the rows it NULL-extends, see
     * {@link JoinNullExtension#BY_ON_RESIDUAL}, and it NULL-extends master rows, as a LEFT or FULL join does, whose
     * factory evaluates the check on each master row no slave row matches.
     */
    public static boolean isMasterNullKeyChecked(JoinInput step) {
        return step.getNullExtension() == JoinNullExtension.BY_ON_RESIDUAL && step.getJoinType().isSlaveNulling();
    }

    /**
     * Whether the join step reads its master, the join of the inputs before it, back by row id, which requires that
     * master to have random access: a SPLICE or markout step, and a light hash join that hashes its master, see
     * {@link BuildSide#MASTER}, or may hash it at execution, see {@link BuildSide#SMALLER}.
     */
    public static boolean isMasterReadByRowId(JoinInput step) {
        return step.getJoinType() == JoinKind.SPLICE || step.getAlgorithm() == JoinInput.Algorithm.MARKOUT
                || step.isAlgorithmDecided() && (step.getBuildSide() == BuildSide.MASTER || step.getBuildSide() == BuildSide.SMALLER);
    }

    /**
     * The most rows of its NULL key chain the RIGHT or FULL hash join step at {@code position} of the join's ordered
     * inputs matches in one pass over its probed rows once the probe ends, see
     * {@link JoinInput#getDeferredNullKeyBatchRows}, before a LIMIT over the join bounds them, see
     * {@link #limitedNullKeyBatchRows}: {@link #MAX_DEFERRED_NULL_KEY_BATCH_ROWS} when the step may defer matching
     * them, see {@link #isNullKeyMatchDeferrable}, and 0 otherwise.
     */
    public static long deferredNullKeyBatchRows(JoinPlan join, int position) {
        return isNullKeyMatchDeferrable(join, position) ? MAX_DEFERRED_NULL_KEY_BATCH_ROWS : 0;
    }

    /**
     * The step of the join under the LIMIT and its projections that may defer matching the rows of its NULL key chain
     * to its probed rows until the probe ends, see {@link #isNullKeyMatchDeferrable}. Null otherwise.
     */
    public static @Nullable JoinInput deferredNullKeyStep(LimitPlan limit) {
        if (LogicalPlans.skipProjects(limit.getChild()) instanceof JoinPlan join && isNullKeyMatchDeferrable(join, 1)) {
            return join.getOrderedInputs().getQuick(1);
        }
        return null;
    }

    /**
     * Whether the RIGHT or FULL hash join step at {@code order} among the ordered inputs of the join may defer matching
     * the rows of its NULL key chain to its probed rows until the probe ends, so that the rows of that chain come out
     * before the join matches them all: the step joins the two inputs of the join NULL-extended by its ON residual,
     * see {@link JoinNullExtension#BY_ON_RESIDUAL}, whose pairs of rows decide the ON residual, see
     * {@link NullKeyMatch#PER_PAIR}. Each deferred pass reads the probed rows again, so the ON residual must give a
     * pair the same answer each time within an execution, see {@link LogicalPlans#isOrderIndependent}, and each input
     * the step probes while it hashes the rows it NULL-extends must read its rows again at the cost of the rows it
     * yields, see {@link #isRereadAtRowCost}: the master, and for a light FULL step that hashes the smaller input at
     * execution, see {@link BuildSide#SMALLER}, the slave too. A RIGHT step NULL-extends no master row it hashes.
     */
    public static boolean isNullKeyMatchDeferrable(JoinPlan join, int order) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        if (order != 1 || ordered.size() != 2) {
            return false;
        }
        final JoinInput step = ordered.getQuick(1);
        final JoinInput.Algorithm algorithm = step.getAlgorithm();
        return (algorithm == JoinInput.Algorithm.LIGHT_HASH || algorithm == JoinInput.Algorithm.HASH)
                && (step.getJoinType() == JoinKind.FULL_OUTER || step.getJoinType() == JoinKind.RIGHT_OUTER)
                && nullKeyMatch(step) == NullKeyMatch.PER_PAIR && LogicalPlans.isOrderIndependent(step.getMatchFilter())
                && isRereadAtRowCost(ordered.getQuick(0).getInput())
                && (step.getJoinType() == JoinKind.RIGHT_OUTER || step.getBuildSide() != BuildSide.SMALLER || isRereadAtRowCost(step.getInput()));
    }

    /**
     * The most rows of its NULL key chain the step under the LIMIT that defers matching them, see
     * {@link #deferredNullKeyStep}, matches in one pass, {@code batchRows} without the LIMIT: no more than the LIMIT
     * reads when it reads the first rows, up to a count of constant bounds; 0 when it reads the last rows, which needs
     * every row, so that the join matches them as it probes, at no cost of passes; {@code batchRows} where only
     * execution knows the count, as for a bind variable or a NULL bound.
     */
    public static long limitedNullKeyBatchRows(LimitPlan limit, long batchRows) {
        final long lo = constantLimitValue(limit.getLo());
        final long hi = limit.getHi() != null ? constantLimitValue(limit.getHi()) : 0;
        if (lo == Numbers.LONG_NULL || hi == Numbers.LONG_NULL) {
            return batchRows;
        }
        return lo < 0 || hi < 0 ? 0 : Math.min(batchRows, Math.max(lo, hi));
    }

    /**
     * Adds to {@code sink} the ids of the columns of {@code master} that the match filter {@code filter} of a memoized
     * join step reads, see {@link #isMatchMemoized}, each once, in the order the filter first reads them: the key of
     * its memo.
     */
    public static void memoKeyColumnIds(BoundExpression filter, OutputSchema master, IntList sink) {
        if (filter instanceof ColumnExpression column) {
            final int columnId = column.getColumnId();
            if (master.getColumnIndexById(columnId) >= 0 && sink.indexOf(columnId, 0, sink.size()) < 0) {
                sink.add(columnId);
            }
        } else if (filter instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                memoKeyColumnIds(call.argumentAt(i), master, sink);
            }
        }
    }

    /**
     * Whether the light hash factory of the outer join step can hash its master and stream its slave: that of a FULL
     * step, and that of a RIGHT one NULL-extended by its ON residual, see {@link JoinNullExtension#BY_ON_RESIDUAL},
     * which then tells as it reads a slave row whose keys are all NULL whether it NULL-extends the row, so that a LIMIT
     * over the join stops there.
     */
    public static boolean isOuterMasterHashable(JoinInput step) {
        return step.getJoinType() == JoinKind.FULL_OUTER
                || step.getJoinType() == JoinKind.RIGHT_OUTER && step.getNullExtension() == JoinNullExtension.BY_ON_RESIDUAL;
    }

    /**
     * Whether the join step checks that the slave columns of its keys hold the values of a NULL record, see
     * {@link JoinInput#getSlaveNullKeyCheck}: a RIGHT or FULL join NULL-extended by its ON residual that hashes the
     * smaller input at execution, see {@link BuildSide#SMALLER}, whose factory evaluates the check on each slave row it
     * probes the hashed master with and no master row matches.
     */
    public static boolean isSlaveNullKeyChecked(JoinInput step) {
        return step.getNullExtension() == JoinNullExtension.BY_ON_RESIDUAL && step.getJoinType().isMasterNulling()
                && step.getAlgorithm() == JoinInput.Algorithm.LIGHT_HASH && step.getBuildSide() == BuildSide.SMALLER;
    }

    /**
     * Whether the factory of the nested loop LEFT or OUTER LEFT join step, see {@link JoinKind#isLeft}, at
     * {@code position} of the join's ordered inputs memoizes its match filter, see {@link JoinInput#getMemoKeyColumnIds}:
     * it keeps the row ids of the slave rows that pass the filter with a master row under the values of the master
     * columns the filter reads, and replays them for each later master row with the same values instead of evaluating
     * the filter over the slave again. The
     * filter gives a pair of rows the same answer on every evaluation within an execution, see
     * {@link LogicalPlans#isOrderIndependent}, and reads at least one master column, each of a type a map key holds,
     * see {@link #isMemoKeyType}, at least one slave column, and no column but those of the master and the slave: a
     * filter that reads no slave column passes every slave row or none, and a memo would hold every slave row id for
     * each key that passes, to save no evaluation the scan does not stop at. The slave yields the rows it yielded
     * before at the same row ids after every rewind: it reads no column of the inputs before it, as no step does once
     * decorrelation ran, see {@link JoinInput#isDependent}, yields the same rows on every evaluation, see
     * {@link LogicalPlans#isResultStable}, where {@code isParallelGroupByEnabled} says whether a GROUP BY may run in
     * parallel, and supports random access as operator planning built it, see
     * {@link PhysicalProperties#supportsRandomAccess}, since the step takes no copy for the memo. Its rewind reads its
     * rows again rather than computing them, see {@link #isRewindRecomputingRows}: a slave that computes them again,
     * such as a filtered scan or a join, takes the copy that replays them, see {@link RowCopy#JOIN_CACHE}, which gives
     * the memo no row ids, and a memo that is off would compute them again for each master row. The master rows may
     * repeat those values, see {@link #isMemoKeyRepeated}; a master of the first input
     * alone, whose columns the filter reads, gives each value once per row of that input, so the memo would only cost
     * a lookup per master row.
     */
    public static boolean isMatchMemoized(JoinPlan join, int position, boolean isParallelGroupByEnabled) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final JoinInput step = ordered.getQuick(position);
        if (step.getAlgorithm() != JoinInput.Algorithm.NESTED_LOOP || !step.getJoinType().isLeft()) {
            return false;
        }
        final BoundExpression filter = step.getMatchFilter();
        if (filter == null || !LogicalPlans.isOrderIndependent(filter)) {
            return false;
        }
        final LogicalPlan slave = step.getInput();
        return memoReads(filter, ordered.getQuick(position - 1).getOutput()) == (MEMO_READS_MASTER | MEMO_READS_SLAVE)
                && isMemoKeyRepeated(ordered, position, filter)
                && PhysicalProperties.supportsRandomAccess(slave) == PhysicalProperties.Capability.YES
                && LogicalPlans.isResultStable(slave, isParallelGroupByEnabled, null)
                && !isRewindRecomputingRows(slave);
    }

    /**
     * Whether a memo keys the master column of the type by its value, see {@link #isMatchMemoized}: equal values of
     * the key are equal values of the column, as a map key holds them. An ARRAY, BINARY or INTERVAL column keys no
     * memo.
     */
    public static boolean isMemoKeyType(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.CHAR, ColumnType.INT,
                 ColumnType.IPv4, ColumnType.SYMBOL, ColumnType.LONG, ColumnType.DATE, ColumnType.TIMESTAMP,
                 ColumnType.FLOAT, ColumnType.DOUBLE, ColumnType.STRING, ColumnType.VARCHAR, ColumnType.LONG128,
                 ColumnType.LONG256, ColumnType.UUID, ColumnType.GEOBYTE, ColumnType.GEOSHORT, ColumnType.GEOINT,
                 ColumnType.GEOLONG, ColumnType.DECIMAL8, ColumnType.DECIMAL16, ColumnType.DECIMAL32,
                 ColumnType.DECIMAL64, ColumnType.DECIMAL128, ColumnType.DECIMAL256 -> true;
            default -> false;
        };
    }

    /**
     * True when the factory of the relational join step at {@code position} of the join's ordered inputs can keep its
     * master's designated timestamp: the join leads with its first input, see {@link LogicalPlans#isFirstInputLeading},
     * and the step neither drops the timestamp, see {@link JoinInput#isMasterTimestampDropped}, nor may emit its rows in
     * another order than its master's, see {@link JoinInput#isMasterOrderLost}. A markout step designates none.
     */
    public static boolean isMasterTimestampKept(JoinPlan join, int position) {
        final JoinInput step = join.getOrderedInputs().getQuick(position);
        return LogicalPlans.isFirstInputLeading(join) && !step.isMasterTimestampDropped() && !step.isMasterOrderLost();
    }

    /**
     * How often the factory of the hash join step at {@code position} evaluates the step's match filter, see
     * {@link MatchFilterScope}: a filter that takes the same value for a row on every evaluation, see
     * {@link LogicalPlans#isOrderIndependent}, once per master row when it reads no slave column, for a LEFT step and
     * for a RIGHT or FULL step its keys NULL-extend, see {@link JoinNullExtension#BY_KEYS}, and once per slave row when
     * it reads no master column, for such a RIGHT or FULL step; per pair of rows otherwise. A light factory, see
     * {@link JoinInput.Algorithm#LIGHT_HASH}, reads a hashed row again by its row id, so it keeps the verdict of a
     * hashed row only when the input it hashes yields the same values on each read, see {@link #isReReadStable}: the
     * slave, and the master when it may hash the master, see {@link BuildSide#SMALLER}. An OUTER LEFT step holds no key,
     * see {@link JoinKind#OUTER_LEFT}, so no hash join builds it.
     */
    public static MatchFilterScope matchFilterScope(JoinPlan join, int position) {
        final JoinInput step = join.getOrderedInputs().getQuick(position);
        final JoinInput.Algorithm algorithm = step.getAlgorithm();
        final BoundExpression matchFilter = step.getMatchFilter();
        if (matchFilter == null || algorithm != JoinInput.Algorithm.HASH && algorithm != JoinInput.Algorithm.LIGHT_HASH
                || !LogicalPlans.isOrderIndependent(matchFilter)) {
            return MatchFilterScope.PER_PAIR;
        }
        final int reads = LogicalPlans.columnReads(matchFilter, step.getSourceOutput());
        final boolean isLight = algorithm == JoinInput.Algorithm.LIGHT_HASH;
        return switch (step.getJoinType()) {
            case LEFT_OUTER ->
                    (reads & LogicalPlans.READS_OUTPUT_COLUMN) == 0 ? MatchFilterScope.PER_MASTER_ROW : MatchFilterScope.PER_PAIR;
            case RIGHT_OUTER, FULL_OUTER -> {
                if (step.getNullExtension() != JoinNullExtension.BY_KEYS || (reads & LogicalPlans.READS_SUB_QUERY) != 0) {
                    yield MatchFilterScope.PER_PAIR;
                }
                if ((reads & LogicalPlans.READS_OUTPUT_COLUMN) == 0) {
                    yield !isLight || step.getBuildSide() != BuildSide.SMALLER || isMasterReReadStable(join, position)
                            ? MatchFilterScope.PER_MASTER_ROW : MatchFilterScope.PER_PAIR;
                }
                if ((reads & LogicalPlans.READS_OTHER_COLUMN) == 0) {
                    yield !isLight || isReReadStable(step.getInput())
                            ? MatchFilterScope.PER_SLAVE_ROW : MatchFilterScope.PER_PAIR;
                }
                yield MatchFilterScope.PER_PAIR;
            }
            default -> MatchFilterScope.PER_PAIR;
        };
    }

    /**
     * Whether the fill keeps the previous value of a column of the type tag in a fixed-size slot of its map value:
     * a fixed-size scalar or wide type that a map value puts and gets directly, a SYMBOL as its key. A column of any
     * other type, UUID, INTERVAL or a variable-size type, the fill reads back from the row that held it, see
     * {@link #isPrevRowRead}.
     */
    public static boolean isPrevSlotEligible(int srcTag) {
        return switch (srcTag) {
            case ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.CHAR, ColumnType.DATE, ColumnType.DECIMAL128,
                 ColumnType.DECIMAL16, ColumnType.DECIMAL256, ColumnType.DECIMAL32, ColumnType.DECIMAL64,
                 ColumnType.DECIMAL8, ColumnType.DOUBLE, ColumnType.FLOAT, ColumnType.GEOBYTE, ColumnType.GEOINT,
                 ColumnType.GEOLONG, ColumnType.GEOSHORT, ColumnType.INT, ColumnType.IPv4, ColumnType.LONG,
                 ColumnType.LONG128, ColumnType.LONG256, ColumnType.SHORT, ColumnType.SYMBOL,
                 ColumnType.TIMESTAMP -> true;
            default -> false;
        };
    }

    /**
     * Whether the fill reads the row it takes a PREV value from again by row id: a fill without keys that repeats the
     * PREV value of a column it cannot cache in a slot. The keyed fill copies such rows itself as it finds its keys.
     */
    public static boolean isPrevRowRead(FillPlan fill) {
        final OutputSchema output = fill.getChild().getOutput();
        final int bucketIndex = output.getColumnIndexById(fill.getTimestampColumnId());
        final int groupingKeyCount = LogicalPlans.skipFilters(fill.getChild()) instanceof GroupingPlan grouping ? grouping.getGroupingExpressions().size() : 0;
        final ObjList<FillMode> modes = fill.getModes();
        if (groupingKeyCount > (bucketIndex >= 0 && bucketIndex < groupingKeyCount ? 1 : 0)) {
            return false;
        }
        for (int i = 0, n = modes.size(); i < n; i++) {
            if (modes.getQuick(i) == FillMode.KEY) {
                return false;
            }
        }
        for (int i = 0, n = modes.size(); i < n; i++) {
            final FillMode mode = modes.getQuick(i);
            if (mode == FillMode.PREV || mode == FillMode.PREV_COLUMN) {
                final int sourceId = mode == FillMode.PREV ? fill.getTargetColumnIds().getQuick(i) : fill.getSourceColumnIds().getQuick(i);
                if (!isPrevSlotEligible(ColumnType.tagOf(output.getColumnType(output.getColumnIndexById(sourceId))))) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * True when the page frames of the scan follow the order advice of its consumer: a backward scan delivers its
     * designated timestamp descending and no other key, so it follows a consumer that orders by that key alone.
     */
    public static boolean isPageFrameAdviceFollowed(ScanPlan scan) {
        final SortKeys order = scan.getRequestedOrder();
        return scan.getScanDirection() == SortDirection.DESCENDING && order.size() == 1
                && order.getColumnIds().getQuick(0) == scan.getOutput().getTimestampColumnId()
                && order.getDirections().getQuick(0) == SortDirection.DESCENDING;
    }

    /**
     * True when the generator builds a projection factory for the plan, which a parallel top-K can build over itself.
     */
    public static boolean isPeelableProjection(LogicalPlan plan) {
        if (!(plan instanceof ProjectPlan project)) {
            return false;
        }
        final ProjectionFactory factory = projectionFactory(project);
        return factory == ProjectionFactory.VIRTUAL || factory == ProjectionFactory.SELECTION;
    }

    /**
     * Whether the join step filters the rows it joins with its ON residual, as an INNER or CROSS step does; a step that
     * NULL-extends an input applies it while it matches rows, see {@link JoinInput#getMatchFilter}.
     */
    public static boolean isOnResidualFiltered(JoinInput step) {
        return step.getOnResidual() != null && !step.getJoinType().isNulling();
    }

    /**
     * Whether the generator folds the constant filter the join step applies to its joined rows: any constant after
     * UNNEST, a literal or an {@code IN ALL}-folded constant after another join.
     */
    public static boolean isPostJoinFilterFolded(JoinInput step, BoundExpression filter) {
        return step.getJoinType() == JoinKind.UNNEST
                || filter instanceof ConstantExpression constant
                && (constant.isLiteral() || constant.isInAllFolded());
    }

    /**
     * Whether the factories of the master of the join step at {@code position} of the join's ordered inputs and of its
     * slave report one table, see {@link PhysicalProperties#masterTableToken} and
     * {@link PhysicalProperties#slaveTableToken}, so the join compares the keys of a SYMBOL column both inputs read from
     * that table by symbol key. The algorithm of the step is planned.
     */
    public static boolean isSelfJoin(JoinPlan join, int position) {
        final TableToken master = PhysicalProperties.masterTableToken(join, position);
        return master != null && master.equals(PhysicalProperties.slaveTableToken(join.getOrderedInputs().getQuick(position)));
    }

    /**
     * Whether the factory of the set operation hashes every row of its right input and releases that input before it
     * reads its left input: EXCEPT and INTERSECT.
     */
    public static boolean isRightReleasedFirst(SetOperationPlan operation) {
        return !operation.getOperation().isUnion();
    }

    /**
     * Whether the generator hash-joins the master to an empty slave instead of the step's input: a keyed LEFT join
     * whose ON residual is constant false, so no slave row matches and the join emits each master row once.
     */
    public static boolean isSlaveEmptied(JoinInput step) {
        return step.getJoinType() == JoinKind.LEFT_OUTER && isNeverMatchingKeyedStep(step);
    }

    /**
     * True when the unkeyed step may cache its slave rows: a nested loop other than a RIGHT or FULL join, which rewinds
     * the slave for every master row, over a slave whose rewind computes its rows again, see
     * {@link #isRewindRecomputingRows}.
     */
    public static boolean isSlaveMaterializable(JoinInput step) {
        return step.isSlaveRewound() && step.getJoinType() != JoinKind.FULL_OUTER && isRewindRecomputingRows(step.getInput());
    }

    /**
     * True when rewinding the plan computes its rows again rather than only reading them again: the plan passes on,
     * see {@link PhysicalProperties#isRowPassedThrough}, rows a filter selects, which evaluates its predicate over every
     * row of its input again, or the rows of a join, which joins its inputs again. A scan reads its rows again, and an
     * operator that holds its rows, such as a sort or a hash GROUP BY, replays them. A plan that returns no rows, see
     * {@link #isRowless}, rewinds for free, and a join whose every step after the first joins a slave the generator
     * empties, see {@link #isSlaveEmptied}, passes on the rows of its first input, NULL-extended, so its rewind
     * recomputes what that input's does.
     */
    public static boolean isRewindRecomputingRows(LogicalPlan plan) {
        if (isRowless(plan)) {
            return false;
        }
        while (true) {
            if (plan instanceof JoinPlan join) {
                if (!isEverySlaveEmptied(join)) {
                    return true;
                }
                plan = join.getOrderedInputs().getQuick(0).getInput();
            } else if (plan instanceof FilterPlan filter && isRowFiltering(filter)) {
                return true;
            } else if (PhysicalProperties.isRowPassedThrough(plan)) {
                plan = plan.inputAt(0);
            } else {
                return false;
            }
        }
    }

    /**
     * True when the factory of the filter evaluates its predicate on each row it reads: a filter over the factory of
     * its input that runs it, see {@link FilterPlan.Algorithm#isFiltering}, and a filter fused into the scan under it
     * with a residual the scan neither folds nor gates, or that an index or pattern read applies without a choice; a
     * fused filter whose access path consumes the whole predicate leaves the scan without a residual. The filter is
     * planned: operator planning reads it only for a join it plans after the join's inputs.
     */
    public static boolean isRowFiltering(FilterPlan filter) {
        final ScanPlan scan = fusedScan(filter);
        if (scan != null) {
            final FilterPlan.Algorithm residual = scan.getResidualAlgorithm();
            return scan.getResidual() != null && (residual == null || residual.isFiltering());
        }
        final FilterPlan.Algorithm algorithm = filter.getAlgorithm();
        // AccessPathPlanning.walk() plans the operators of a join's inputs before the join's own, and
        // OperatorPlanning.planFilter() gives every filter it does not fuse an algorithm, which the verifier requires
        assert algorithm != null : "filter read before operator planning";
        return algorithm.isFiltering();
    }

    /**
     * True when rewinding the join reads the input of the step again: every step but an UNNEST, which reads no input,
     * a full-fat hash join, which keeps the slave rows it hashed once, and a step whose slave the generator empties,
     * see {@link #isSlaveEmptied}, which never reads it.
     */
    public static boolean isSlaveRereadOnRewind(JoinInput step) {
        return step.getInput() != null && step.getAlgorithm() != JoinInput.Algorithm.HASH && !isSlaveEmptied(step);
    }

    /**
     * True when the selection under the sort, a sort over a projection, keeps the designated timestamp of its input, see
     * {@link ProjectPlan#isInputTimestampKept}: the sort builds a factory of its own, which designates its own timestamp,
     * see {@link SortPlan.Algorithm#isInputOrder} and {@link SortPlan.Algorithm#isParallel}, by a first key whose order
     * no decision of the sort reads, see {@link PhysicalProperties#timestampKeyOrder}: a column other than that
     * timestamp, or one whose NULLs the sort places. The selection passes every column of its input on in place, under
     * the name the input's factory gives it, so the generator builds no factory for it.
     */
    public static boolean isSortInputTimestampKept(SortPlan sort) {
        final SortPlan.Algorithm algorithm = sort.getAlgorithm();
        final ProjectPlan project = (ProjectPlan) sort.getChild();
        if (algorithm == null || algorithm.isInputOrder() || algorithm.isParallel() || project.hasTimestampDeclaration()) {
            return false;
        }
        final LogicalPlan input = project.getChild();
        final int timestampIndex = PhysicalProperties.timestampIndex(input);
        return timestampIndex >= 0
                && (project.getOutput().getColumnIndexById(sort.getColumnIds().getQuick(0)) != timestampIndex || sort.getNullPlacement(0) != null)
                && isColumnPassThrough(project, null, timestampIndex, timestampIndex) && hasPlannedColumnNames(input);
    }

    /**
     * True when the light cached window under the filter selects the filtered rows itself: the filter reads, at its
     * first position, the BOOLEAN result of the window's sole function, a row-selecting window function SUBSAMPLE
     * binds as its keep flag, which the projection above the filter drops.
     */
    public static boolean isWindowKeepFlag(FilterPlan filter) {
        final LogicalPlan input = filter.getChild();
        final WindowPlan window = generatedWindow(input);
        if (!(filter.getPredicate() instanceof ColumnExpression column) || window == null
                || window.getAlgorithm() != WindowPlan.Algorithm.CACHED_LIGHT || window.getFunctions().size() != 1
                || !window.getSpecs().getQuick(0).isSubsampleKeepFlag()) {
            return false;
        }
        final FunctionExpression function = window.getFunctions().getQuick(0);
        final int functionColumnId = window.getFunctionColumnIds().getQuick(0);
        final int functionIndex = input instanceof ProjectPlan project ? LogicalPlans.projectedColumnIndex(project, functionColumnId)
                : input.getOutput().getColumnIndexById(functionColumnId);
        return functionIndex >= 0 && functionIndex == input.getOutput().getColumnIndexById(column.getColumnId())
                && (function.getFunctionFlags() & BoundExpression.ROW_SELECTING) != 0 && function.getDataType() == ColumnType.BOOLEAN;
    }

    /**
     * A projection the window factory can emit directly: plain column references that select every
     * window output once, at unchanged types.
     */
    public static boolean isWindowOutputProjection(ProjectPlan project, WindowPlan window) {
        if (project.hasTimestampDeclaration()) {
            return false;
        }
        final OutputSchema input = window.getOutput();
        final int functionCount = window.getFunctionColumnIds().size();
        final int distinctWindowCount = project.getDistinctWindowColumnCount();
        if (distinctWindowCount >= 0 && distinctWindowCount != functionCount) {
            return false;
        }
        final int firstFunctionIndex = input.getColumnCount() - functionCount;
        int windowCount = 0;
        int lastFunctionIndex = -1;
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            if (!(project.getExpressions().getQuick(i) instanceof ColumnExpression column)) {
                return false;
            }
            final int index = input.getColumnIndexById(column.getColumnId());
            if (index < 0 || column.isCast() || !column.isDirectReference() || input.getColumnType(index) != project.getOutput().getColumnType(i)) {
                return false;
            }
            if (index >= firstFunctionIndex) {
                if (distinctWindowCount < 0 && index <= lastFunctionIndex && LogicalPlans.isColumnSelectedBefore(project, i, column.getColumnId())) {
                    return false;
                }
                lastFunctionIndex = Math.max(lastFunctionIndex, index);
                if (++windowCount > functionCount) {
                    return false;
                }
            }
        }
        return windowCount == functionCount;
    }

    /**
     * The input the generator builds a LATEST BY over when it reads no table scan directly: its input, without a
     * projection that only declares the designated timestamp.
     */
    public static LogicalPlan latestByBase(LatestByPlan latest) {
        return timestampDeclarationBase(latest.getChild());
    }

    /**
     * The table scan a LATEST BY reads directly, optionally through one filter, which the generator builds the LATEST
     * BY into; null otherwise.
     */
    public static ScanPlan latestByScan(LatestByPlan latest) {
        final ScanPlan scan = LogicalPlans.scanThroughFilter(latest.getChild());
        return scan != null && scan.getNativeTimestampColumnId() == latest.getTimestampColumnId() ? scan : null;
    }

    /**
     * The join whose master rows a LIMIT may read a growing suffix of: the join under the LIMIT, its projections and a
     * sort that keeps the order the join delivers, when the LIMIT may keep the last rows of the join, see
     * {@link LogicalPlans#mayKeepLastRows}, and the join emits the rows of each master row together, in master order.
     * The last {@code n} rows of such a join are the last {@code n} rows it emits for any suffix of master rows it
     * emits at least {@code n} rows for. Null otherwise.
     */
    public static JoinPlan masterSuffixJoin(LimitPlan limit) {
        LogicalPlan limited = LogicalPlans.skipProjects(limit.getChild());
        if (limited instanceof SortPlan sort && sort.getAlgorithm() != null && sort.getAlgorithm().isInputOrder()) {
            limited = LogicalPlans.skipProjects(sort.getChild());
        }
        return LogicalPlans.mayKeepLastRows(limit) && limited instanceof JoinPlan join && LogicalPlans.isMasterRowGrouped(join) ? join : null;
    }

    /**
     * The master scan of {@link #masterSuffixJoin}, under any projections, which yield the same values each time the
     * join reads a row, and the filter fused into it; null when the master reads no table scan directly.
     */
    public static ScanPlan masterSuffixScan(LimitPlan limit) {
        final JoinPlan join = masterSuffixJoin(limit);
        if (join == null) {
            return null;
        }
        LogicalPlan master = join.getOrderedInputs().getQuick(0).getInput();
        while (master instanceof ProjectPlan project) {
            if (!LogicalPlans.isStableWithinExecution(project.getExpressions())) {
                return null;
            }
            master = project.getChild();
        }
        return master instanceof FilterPlan filter ? fusedScan(filter) : master instanceof ScanPlan scan ? scan : null;
    }

    /**
     * Whether a rewind of a step of the join reads the slave of the step again from its first row up to the master row
     * the join resumes at: a linear ASOF or LT join scans its slave forward from the first row, and a full-fat one
     * copies the slave rows into its map again. A time-frame scan that remembers what it found of each key, a dense or
     * memoized one, forgets it on a rewind, so it scans back again to the first slave row for each key the slave does
     * not hold. A hash join keeps its hash table, a nested loop reads its slave for each master row anyway, and any
     * other time-frame ASOF or LT join seeks its slave by the master timestamp.
     */
    public static boolean isSlaveReplayedOnRewind(JoinPlan join) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = 1, n = ordered.size(); i < n; i++) {
            final JoinInput step = ordered.getQuick(i);
            final JoinInput.Algorithm algorithm = step.getAlgorithm();
            if (algorithm == JoinInput.Algorithm.TEMPORAL || algorithm == JoinInput.Algorithm.FULL_FAT_TEMPORAL) {
                return true;
            }
            if (algorithm == JoinInput.Algorithm.TEMPORAL_TIME_FRAME || algorithm == JoinInput.Algorithm.TEMPORAL_STOLEN_FILTER) {
                final JoinInput.TimeFrameScan scan = step.getTimeFrameScan();
                if (scan != null && scan != JoinInput.TimeFrameScan.FAST && scan != JoinInput.TimeFrameScan.INDEXED) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * What the keys of the later step at {@code laterPosition} of the join's ordered inputs read of the step at
     * {@code position}: {@link #KEY_TABLE_PER_NULL_EXTENDED_ROW} with the union of {@link #KEY_TABLE_PER_MASTER_ROW} and
     * {@link #KEY_TABLE_PER_SLAVE_ROW}, both when they read nothing but key columns of the step whose two types join
     * keys match exactly the values {@code =} pairs, see {@link LogicalPlans#isKeyMatchType}, as every row of a key
     * chain then holds one value in them and every row the step NULL-extends by its ON residual the value of a NULL
     * record, and neither when they read columns of both inputs. A key column of any other types, two DOUBLE ones for
     * one, counts as a column of its own input. 0 when the keys read a column of no input of the step, or one that the
     * later step reads at another position than the output of the step holds it at.
     */
    public static int keyTableReads(JoinPlan join, int position, int laterPosition) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final JoinInput step = ordered.getQuick(position);
        final OutputSchema master = ordered.getQuick(position - 1).getOutput();
        final OutputSchema laterMaster = ordered.getQuick(laterPosition - 1).getOutput();
        final ObjList<JoinKey> keys = ordered.getQuick(laterPosition).getKeys();
        int reads = KEY_TABLE_PER_MASTER_ROW | KEY_TABLE_PER_SLAVE_ROW;
        for (int i = 0, n = keys.size(); i < n; i++) {
            final int columnId = keys.getQuick(i).getMasterColumnId();
            final int index = step.getOutput().getColumnIndexById(columnId);
            if (index < 0 || index != laterMaster.getColumnIndexById(columnId)) {
                return 0;
            }
            if (!isMatchKeyColumn(step, master, columnId)) {
                reads &= master.getColumnIndexById(columnId) >= 0 ? KEY_TABLE_PER_MASTER_ROW : KEY_TABLE_PER_SLAVE_ROW;
            }
        }
        return reads | KEY_TABLE_PER_NULL_EXTENDED_ROW;
    }

    /**
     * The ordered position of the later step of the join whose key table the outer step at {@code position} of the
     * join's ordered inputs reads, see {@link JoinInput#getKeyTableStep}; -1 when there is none. A hash join step
     * NULL-extended by its ON residual, see {@link JoinNullExtension#BY_ON_RESIDUAL}, evaluates that residual on each
     * pair of rows its keys match, and a later INNER step drops the pairs whose key its own table does not hold: the
     * step asks the table once per key chain instead, for the first later INNER step that always hashes its slave,
     * whose keys read the step as
     * {@link #keyTableReads} tells. It skips a chain only where the later step drops each row it would emit for it, so
     * the later step may hold a key any number of times and the residual may take another value on each evaluation; a
     * join order that joined the later input first would evaluate the residual again for each row that repeats a key.
     * Without such a later step, the step reads the table of the first later INNER step that always hashes its slave
     * and keys on nothing but its columns, see {@link #KEY_TABLE_PER_NULL_EXTENDED_ROW}: either table holds the key of
     * each row the step may NULL-extend, so the step seeks no row that passes the residual with a row the later step
     * drops NULL-extended. No step between the two NULL-extends its master, see {@link JoinKind#isMasterNulling}, as
     * that step would pair otherwise without the rows the step skips.
     */
    public static int keyTableStepPosition(JoinPlan join, int position) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final JoinInput step = ordered.getQuick(position);
        final JoinInput.Algorithm algorithm = step.getAlgorithm();
        if (step.getNullExtension() != JoinNullExtension.BY_ON_RESIDUAL
                || algorithm != JoinInput.Algorithm.HASH && algorithm != JoinInput.Algorithm.LIGHT_HASH) {
            return -1;
        }
        final int usedReads = probedReads(step);
        int nullExtendedRowPosition = -1;
        for (int i = position + 1, n = ordered.size(); i < n; i++) {
            final JoinInput later = ordered.getQuick(i);
            if (later.getJoinType().isMasterNulling()) {
                break;
            }
            if (later.getJoinType() == JoinKind.INNER && isSlaveAlwaysHashed(later)) {
                final int reads = keyTableReads(join, position, i);
                if ((reads & usedReads) != 0) {
                    return i;
                }
                if (nullExtendedRowPosition < 0 && reads != 0) {
                    nullExtendedRowPosition = i;
                }
            }
        }
        return nullExtendedRowPosition;
    }

    /**
     * The later step of the join whose input decides whether a row the outer step at {@code position} of the join's
     * ordered inputs NULL-extends by its ON residual, see {@link JoinNullExtension#BY_ON_RESIDUAL}, reaches the output of
     * the join, see {@link JoinInput#getNullKeyGate}, which its hash join consults; null when there is none. Such a step
     * NULL-extends only rows whose key columns all hold the values a NULL record reads for them, a master row no slave
     * row matches when it is a LEFT or FULL join, see {@link #isMasterNullKeyChecked}, and a slave row no master row
     * matches when it is a RIGHT or FULL join. The gate step is the first later INNER step keyed on a key column of the
     * step, see {@link #isNullKeyGateKey}: it drops every such row unless a row of its input holds those values too, and
     * a step between them changes no column of the rows it keeps. No step between them NULL-extends its master, see
     * {@link JoinKind#isMasterNulling}, the rule that the inputs between the two of an implied key follow too: a SPLICE
     * step pairs a slave row with the latest master row before it, which a row the step skips would change. The
     * generator builds the input of the gate step again for the gate, as it builds the source of a source read again,
     * see {@link ReadPlan.Algorithm#REGENERATED}: the input is a filtered scan, see {@link LogicalPlans#isScanShaped},
     * whose rebuild costs no more than the scan the gate step reads anyway, unlike a sort or aggregate it would compute
     * again for a run that meets few rows to NULL-extend; it holds no node the generator builds once, see
     * {@link LogicalPlans#isRebuildableForSourceRead}, and yields the same rows on each build within an execution, see
     * {@link LogicalPlans#isResultStable}, where {@code isParallelGroupByEnabled} says whether a GROUP BY may run in
     * parallel. A step that reads the answer off the key table of a later step, see {@link #keyTableStepPosition},
     * whose keys read the key of a NULL record for every row the step NULL-extends, as {@code keyTableReads}, the
     * {@link #keyTableReads} of that later step or 0 without one, tell, has no gate.
     */
    public static @Nullable JoinInput nullKeyGateStep(JoinPlan join, int position, int keyTableReads, boolean isParallelGroupByEnabled) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final JoinInput step = ordered.getQuick(position);
        final JoinInput.Algorithm algorithm = step.getAlgorithm();
        if (step.getNullExtension() != JoinNullExtension.BY_ON_RESIDUAL
                || algorithm != JoinInput.Algorithm.HASH && algorithm != JoinInput.Algorithm.LIGHT_HASH
                || isNullKeyRead(keyTableReads)) {
            return null;
        }
        for (int i = position + 1, n = ordered.size(); i < n; i++) {
            final JoinInput later = ordered.getQuick(i);
            if (later.getJoinType().isMasterNulling()) {
                return null;
            }
            if (later.getJoinType() == JoinKind.INNER && hasNullKeyGateKey(step, later)
                    && LogicalPlans.isScanShaped(later.getInput())
                    && LogicalPlans.isRebuildableForSourceRead(later.getInput())
                    && LogicalPlans.isResultStable(later.getInput(), isParallelGroupByEnabled, null)) {
                return later;
            }
        }
        return null;
    }

    /**
     * How the factory of the join step finds the rows that pass its match filter, see {@link JoinInput#getMatchFilter},
     * the ON residual that NULL-extends the step, with a row whose keys are all NULL, see {@link NullKeyMatch}: per
     * slave row when the filter reads only the slave input, per master row when it reads only the master input, either
     * only when it takes the same value for a row on every evaluation, see {@link LogicalPlans#isOrderIndependent}, and
     * per pair of rows otherwise; null for a step its keys NULL-extend.
     */
    public static NullKeyMatch nullKeyMatch(JoinInput step) {
        if (step.getNullExtension() != JoinNullExtension.BY_ON_RESIDUAL) {
            return null;
        }
        final BoundExpression matchFilter = step.getMatchFilter();
        if (!LogicalPlans.isOrderIndependent(matchFilter)) {
            return NullKeyMatch.PER_PAIR;
        }
        final int reads = LogicalPlans.columnReads(matchFilter, step.getSourceOutput());
        if ((reads & ~LogicalPlans.READS_OUTPUT_COLUMN) == 0) {
            return NullKeyMatch.PER_SLAVE_ROW;
        }
        return reads == LogicalPlans.READS_OTHER_COLUMN ? NullKeyMatch.PER_MASTER_ROW : NullKeyMatch.PER_PAIR;
    }

    /**
     * The projection a parallel top-K over the sort's input builds over itself: the one projection the generator
     * builds for the input, unless the projection's input is another; null otherwise.
     */
    public static ProjectPlan parallelTopKProjection(SortPlan sort) {
        final LogicalPlan base = generatedPlan(sort.getChild());
        if (!isPeelableProjection(base)) {
            return null;
        }
        final ProjectPlan projection = (ProjectPlan) base;
        return isPeelableProjection(generatedPlan(projection.getChild())) ? null : projection;
    }

    /**
     * The input a parallel top-K reads: the input of the projection it builds over itself, else the sort's input.
     */
    public static LogicalPlan parallelTopKSource(SortPlan sort) {
        final ProjectPlan projection = parallelTopKProjection(sort);
        return projection != null ? projection.getChild() : sort.getChild();
    }

    /**
     * The scan of a posting index the generator builds a DISTINCT of the aggregate's single SYMBOL key from, read
     * directly or through one filter, whose predicate the scan's intervals implement whole; null otherwise.
     */
    public static ScanPlan postingDistinctScan(AggregatePlan aggregate) {
        final ScanPlan scan = LogicalPlans.scanThroughFilter(aggregate.getChild());
        return scan != null && scan.getAccessPath() == ScanPlan.AccessPath.POSTING_DISTINCT ? scan : null;
    }

    /**
     * The designated timestamp of the factory of a projection over an input whose factory designates
     * {@code inputTimestampIndex}: the input's for a selection that keeps it, see {@link ProjectPlan#isInputTimestampKept},
     * else the one it declares, else the column its requested order reaches when that column is the input's timestamp,
     * else the timestamp it selects, lost when that column only passes through an input that designates none.
     */
    public static int projectedTimestampIndex(ProjectPlan project, int inputTimestampIndex) {
        if (project.isInputTimestampKept()) {
            return inputTimestampIndex;
        }
        final LogicalPlan input = project.getChild();
        final int timestampIndex = requestedTimestampIndex(project, inputTimestampIndex);
        if (timestampIndex < 0) {
            return -1;
        }
        if (!project.hasTimestampDeclaration() && inputTimestampIndex < 0 && !LogicalPlans.hasExplicitJoinTimestamp(input)
                && project.getExpressions().getQuick(timestampIndex) instanceof ColumnExpression timestamp
                && (input.getOutput().getTimestampIndex() < 0 || timestamp.getColumnId() == input.getOutput().getTimestampColumnId())) {
            return -1;
        }
        return timestampIndex;
    }

    /**
     * The factory the generator builds for the projection: the window factory for a projection of the window's output,
     * the window join factory for a column-only projection of the window join's output, else a virtual projection
     * when it computes a column and a selection otherwise.
     */
    public static ProjectionFactory projectionFactory(ProjectPlan project) {
        final LogicalPlan input = project.getChild();
        if (input instanceof WindowPlan window && isWindowOutputProjection(project, window)) {
            return ProjectionFactory.WINDOW;
        }
        if (input instanceof WindowJoinPlan && LogicalPlans.isColumnOnlyProjection(project)) {
            return ProjectionFactory.WINDOW_JOIN;
        }
        return LogicalPlans.isComputedProjection(project) ? ProjectionFactory.VIRTUAL : ProjectionFactory.SELECTION;
    }

    /**
     * The predicate whose conditions prune the Parquet row groups the scan reads, see {@link ScanPlan#getPushdown}: the
     * residual of an access path that reads page frames or index keys, but not of a live view, whose in-memory rows
     * bypass the scan, and not the residual of a LATEST BY scan that is a constant or a runtime constant; null when none
     * prunes them.
     */
    public static @Nullable BoundExpression pushdownPredicate(ScanPlan scan) {
        final BoundExpression residual = scan.getResidual();
        if (residual == null) {
            return null;
        }
        return switch (scan.getAccessPath()) {
            case PAGE_FRAMES -> scan.getTableToken().isLiveView() ? null : residual;
            case SYMBOL_INDEX, EXCLUDED_SYMBOL_INDEX, SYMBOL_SUBQUERY, SYMBOL_PATTERN -> residual;
            case LATEST_BY_SUBQUERY, LATEST_BY_VALUE, LATEST_BY_VALUES, LATEST_BY_ALL_INDEXED, LATEST_BY_STATIC_SYMBOL,
                 LATEST_BY_SYMBOLS, LATEST_BY_ALL -> residual.isConstantOrRuntimeConstant() ? null : residual;
            case null, default -> null;
        };
    }

    /**
     * The node whose rows the factory of the plan reads as its input {@code index}, see {@link #inputAccess}: the
     * ordered input of a join, the master of the HORIZON JOIN an aggregate builds, the base of a LATEST BY, the base of
     * the SAMPLE BY a fill reads the cursor of, see {@link FillPlan.Algorithm#SAMPLE_BY_ROWS}, the input of the sort a
     * sorted LIMIT builds when the sort keeps the input order, and input {@code index} otherwise.
     */
    public static LogicalPlan accessedInput(LogicalPlan plan, int index) {
        return switch (plan) {
            case JoinPlan join -> join.getOrderedInputs().getQuick(index).getInput();
            case AggregatePlan aggregate -> {
                final HorizonJoinPlan horizon = horizonRead(aggregate);
                yield horizon != null ? horizon.getMaster() : aggregate.inputAt(index);
            }
            case LatestByPlan latest -> latestByBase(latest);
            case FillPlan fill -> fill.getAlgorithm() == FillPlan.Algorithm.SAMPLE_BY_ROWS
                    ? sampleByBase((SampleByPlan) fill.getChild()) : fill.inputAt(index);
            case LimitPlan limit -> LogicalPlans.hasSortUnderStableProjects(limit.getChild())
                    && LogicalPlans.skipProjects(limit.getChild()) instanceof SortPlan sort
                    && sort.getAlgorithm() != null && sort.getAlgorithm().isInputOrder()
                    ? sort.getChild() : limit.inputAt(index);
            case DistinctPlan _, DomainReadPlan _, FilterPlan _, FunctionSourcePlan _, GuardedReadPlan _,
                 HorizonJoinPlan _, ProjectPlan _, SampleByPlan _, ScanPlan _, SetOperationPlan _, SortPlan _,
                 SourceReadPlan _, WindowJoinPlan _,
                 WindowPlan _ -> plan.inputAt(index);
        };
    }

    /**
     * The number of inputs {@link #accessedInput} indexes: the ordered inputs of a join, including an UNNEST step,
     * which reads none, and the inputs of any other plan.
     */
    public static int accessedInputCount(LogicalPlan plan) {
        return plan instanceof JoinPlan join ? join.getOrderedInputs().size() : plan.inputCount();
    }

    /**
     * True when the factory of the plan reads its input {@code index}, see {@link #accessedInput}, again when it
     * rewinds: the master of a join and every slave a rewind reads again, see {@link #isSlaveRereadOnRewind}; both
     * inputs of UNION and UNION ALL and the left input of EXCEPT and INTERSECT, which hash their right input once; the
     * input of an aggregate that does not compute its one row once, see {@link #isRowComputedOnce}; every input of any
     * other operator.
     */
    public static boolean isRewoundInput(LogicalPlan plan, int index) {
        return switch (plan) {
            case JoinPlan join -> index == 0 || isSlaveRereadOnRewind(join.getOrderedInputs().getQuick(index));
            case SetOperationPlan operation -> index == 0 || operation.getOperation().isUnion();
            case AggregatePlan aggregate -> !isRowComputedOnce(aggregate);
            case DistinctPlan _, DomainReadPlan _, FillPlan _, FilterPlan _, FunctionSourcePlan _, GuardedReadPlan _,
                 HorizonJoinPlan _, LatestByPlan _, LimitPlan _, ProjectPlan _, SampleByPlan _, ScanPlan _, SortPlan _,
                 SourceReadPlan _,
                 WindowJoinPlan _, WindowPlan _ -> true;
        };
    }

    /**
     * The input the generator builds a SAMPLE BY over: its input, without a projection that only declares the
     * designated timestamp unless the SAMPLE BY reads the timestamp that projection declares.
     */
    public static LogicalPlan sampleByBase(SampleByPlan sample) {
        final LogicalPlan sampled = sample.getChild();
        return sample.isTimestampRequired() ? sampled : timestampDeclarationBase(sampled);
    }

    /**
     * The filter node the generator builds the factory of {@code plan} from, which a parallel consumer of the plan
     * steals; null when it builds another factory.
     */
    public static FilterPlan stolenFilter(LogicalPlan plan) {
        return generatedPlan(plan) instanceof FilterPlan filter ? filter : null;
    }

    /**
     * Skips pass-through projections above {@code plan}.
     */
    public static LogicalPlan skipPassThroughProjections(LogicalPlan plan) {
        while (plan instanceof ProjectPlan project && isPassThroughProjection(project)) {
            plan = project.getChild();
        }
        return plan;
    }

    /**
     * The selection an ASOF or HORIZON JOIN reads the filter of its slave through, or null when it reads the filter
     * directly.
     */
    public static ProjectPlan temporalSlaveProjection(LogicalPlan slave) {
        return generatedPlan(slave) instanceof ProjectPlan project && projectionFactory(project) == ProjectionFactory.SELECTION ? project : null;
    }

    /**
     * The filter node an ASOF or HORIZON JOIN reads its slave under: the filter the generator builds the slave from,
     * or the one under the selection it builds the slave from.
     */
    public static FilterPlan temporalStolenFilter(LogicalPlan slave) {
        final ProjectPlan projection = temporalSlaveProjection(slave);
        return stolenFilter(projection != null ? projection.getChild() : slave);
    }

    /**
     * Whether a vector GROUP BY computes the aggregate call: a vector implementation exists for the type of its
     * argument, see {@link BoundExpression#VECTOR_AGGREGATE}, and the call reads no argument, as
     * {@code count()}, or a column directly.
     */
    public static boolean isVectorAggregate(FunctionExpression call) {
        if (!call.isAggregate() || (call.getFunctionFlags() & BoundExpression.VECTOR_AGGREGATE) == 0) {
            return false;
        }
        final int count = call.getArgumentCount();
        return count == 0 || count == 1 && call.argumentAt(0) instanceof ColumnExpression;
    }

    /**
     * The column a vector GROUP BY keys on: an INT or SYMBOL column, or the timestamp under a call that returns its hour
     * of day, see {@link io.questdb.griffin.FunctionFactory#isHourOfDay}, which the vector key computes itself; null
     * when the key has no vector form.
     */
    public static ColumnExpression vectorKey(BoundExpression key) {
        if (key instanceof ColumnExpression column) {
            return column.getDataType() == ColumnType.INT || column.getDataType() == ColumnType.SYMBOL ? column : null;
        }
        if (key instanceof FunctionExpression call && call.getOverload().getFactory().isHourOfDay()
                && call.getArgumentCount() == 1 && call.argumentAt(0) instanceof ColumnExpression column
                && ColumnType.isTimestamp(column.getDataType())) {
            return column;
        }
        return null;
    }

    /**
     * The designated timestamp a column-only projection over a window join keeps: the first position at which it
     * selects the master timestamp, which the window join's {@code output} holds at {@code timestampIndex}.
     */
    public static int windowJoinProjectionTimestampIndex(ProjectPlan projection, OutputSchema output, int timestampIndex) {
        for (int i = 0, n = projection.getExpressions().size(); i < n; i++) {
            if (output.getColumnIndexById(((ColumnExpression) projection.getExpressions().getQuick(i)).getColumnId()) == timestampIndex) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Appends the output index and type of the column a within() call tests, then the GeoHash prefixes it matches
     * normalised to the column's precision; when a prefix is not a constant the column takes, restores the list and
     * returns false.
     */
    public static boolean withinPrefixes(FunctionExpression within, OutputSchema output, LongList prefixes) {
        final ColumnExpression column = (ColumnExpression) within.argumentAt(0);
        final int columnType = column.getDataType();
        final int start = prefixes.size();
        prefixes.add(output.getColumnIndexById(column.getColumnId()));
        prefixes.add(columnType);
        for (int i = 1, n = within.getArgumentCount(); i < n; i++) {
            if (!(within.argumentAt(i) instanceof ConstantExpression prefix)) {
                prefixes.setPos(start);
                return false;
            }
            try {
                GeoHashes.addNormalizedGeoPrefix(prefix.getLongValue(), prefix.getDataType(), columnType, prefixes);
            } catch (NumericException e) {
                prefixes.setPos(start);
                return false;
            }
        }
        return true;
    }

    /**
     * Whether the master of the light RIGHT or FULL join step at {@code position}, the first {@code position} ordered
     * inputs, yields the same values each time the join reads a row of it again by its row id: each of those inputs
     * does, see {@link #isReReadStable}. A hash step takes no copy of its master, see {@link JoinInput#getMasterCopy()}.
     */
    private static boolean isMasterReReadStable(JoinPlan join, int position) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = 0; i < position; i++) {
            if (!isReReadStable(ordered.getQuick(i).getInput())) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when a step after the ordered position {@code index} reads its master again.
     */
    private static boolean isMasterRewoundAfter(ObjList<JoinInput> ordered, int index) {
        for (int i = index + 1, n = ordered.size(); i < n; i++) {
            if (ordered.getQuick(i).isMasterRewound()) {
                return true;
            }
        }
        return false;
    }

    private static boolean hasNullKeyGateKey(JoinInput step, JoinInput gateStep) {
        final ObjList<JoinKey> keys = gateStep.getKeys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (isNullKeyGateKey(step, gateStep, keys.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether {@code columnId} is a key column of the join step, of its master or its slave, whose key pairs it with a
     * column of the other input that join keys match exactly the values {@code =} pairs, see
     * {@link LogicalPlans#isKeyMatchType}: the rows of one key chain then hold one value in it, and a row the step
     * NULL-extends by its ON residual the value of a NULL record.
     */
    private static boolean isMatchKeyColumn(JoinInput step, OutputSchema master, int columnId) {
        final OutputSchema slave = step.getInput().getOutput();
        final ObjList<JoinKey> keys = step.getKeys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinKey key = keys.getQuick(i);
            if (key.isOn(columnId) && LogicalPlans.isKeyMatchType(
                    master.getColumnType(master.getColumnIndexById(key.getMasterColumnId())),
                    slave.getColumnType(slave.getColumnIndexById(key.getSlaveColumnId())))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether master rows of the join step at {@code position} of the ordered inputs may repeat the values of the master
     * columns its match filter {@code filter} reads: the master holds an input whose columns the filter reads none of,
     * which is the first input, whose rows the later inputs pair with, or the input of a step that may pair a row of its
     * master with several rows of its own, as every step does but an ASOF or LT join.
     */
    private static boolean isMemoKeyRepeated(ObjList<JoinInput> ordered, int position, BoundExpression filter) {
        for (int i = 0; i < position; i++) {
            final JoinInput input = ordered.getQuick(i);
            final JoinKind type = input.getJoinType();
            if ((i == 0 || type != JoinKind.ASOF && type != JoinKind.LT)
                    && (LogicalPlans.columnReads(filter, input.getSourceOutput()) & LogicalPlans.READS_OUTPUT_COLUMN) == 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether {@code reads}, see {@link #keyTableReads}, tell that every row the step NULL-extends by its ON residual
     * has the key of a NULL record in the table of the later step.
     */
    private static boolean isNullKeyRead(int reads) {
        return (reads & KEY_TABLE_PER_MASTER_ROW) != 0 && (reads & KEY_TABLE_PER_SLAVE_ROW) != 0;
    }

    private static boolean isNeverMatchingKeyedStep(JoinInput step) {
        return step.isKeyed() && LogicalPlans.constantTruth(step.getOnResidual()) == 0;
    }

    /**
     * Whether the input yields the same values each time a join reads a row of it again by its row id: the input holds
     * copies of its rows, or every computation in it is stable, see {@link LogicalPlans#isResultStable}, as a factory
     * computes a projection again on each read. A read by row id never runs a GROUP BY again, so the order of a
     * parallel GROUP BY does not count.
     */
    private static boolean isReReadStable(LogicalPlan input) {
        return input.getOutputCopy() != null || LogicalPlans.isResultStable(input, false, null);
    }

    /**
     * What the match filter of a join step reads for a memo, see {@link #isMatchMemoized}: {@link #MEMO_READS_REJECTED}
     * when it reads a column of {@code master} of a type no memo keys by, see {@link #isMemoKeyType}; otherwise
     * {@link #MEMO_READS_MASTER} when it reads a column of {@code master}, together with {@link #MEMO_READS_SLAVE} when
     * it reads another column, which is one of the slave: the plan verifier holds a match filter to the columns of the
     * master and the slave. The binder refuses a sub-query in an ON clause, and decorrelation leaves no column of an
     * outer query in a join step.
     */
    private static int memoReads(BoundExpression expression, OutputSchema master) {
        return switch (expression) {
            case ColumnExpression column -> {
                final int index = master.getColumnIndexById(column.getColumnId());
                if (index < 0) {
                    yield MEMO_READS_SLAVE;
                }
                yield isMemoKeyType(master.getColumnType(index)) ? MEMO_READS_MASTER : MEMO_READS_REJECTED;
            }
            case FunctionExpression call -> {
                int reads = 0;
                for (int i = 0, n = call.getArgumentCount(); i < n && reads != MEMO_READS_REJECTED; i++) {
                    final int argumentReads = memoReads(call.argumentAt(i), master);
                    reads = argumentReads == MEMO_READS_REJECTED ? MEMO_READS_REJECTED : reads | argumentReads;
                }
                yield reads;
            }
            case BindVariableExpression _, ConstantExpression _, TypeExpression _ -> 0;
            case CursorExpression _, OuterColumnExpression _ -> {
                assert false : "match filter reads a sub-query or a column of an outer query";
                yield MEMO_READS_REJECTED;
            }
        };
    }

    /**
     * The value of a LIMIT bound that is a constant, {@link Numbers#LONG_NULL} for a NULL one or one only execution
     * knows.
     */
    private static long constantLimitValue(BoundExpression bound) {
        return bound instanceof ConstantExpression constant ? LogicalPlans.limitValue(constant) : Numbers.LONG_NULL;
    }

    /**
     * Whether reading the rows of the input again yields the same rows at the cost of the rows it yields: the scan of
     * a table that filters no row it reads, see {@link #isScanRereadAtRowCost}, a filter folded to no row, a GROUP BY
     * that keeps its groups, which a rewind reads again, see {@link PhysicalProperties#rewindRecomputes}, and a UNION
     * ALL of such inputs, under projections whose values stay the same within an execution, see
     * {@link LogicalPlans#isStableWithinExecution}. A filter reads again the rows it drops.
     */
    private static boolean isRereadAtRowCost(LogicalPlan input) {
        while (input instanceof ProjectPlan project) {
            if (!LogicalPlans.isStableWithinExecution(project.getExpressions())) {
                return false;
            }
            input = project.getChild();
        }
        return switch (input) {
            case ScanPlan scan -> isScanRereadAtRowCost(scan);
            case FilterPlan filter when isFusedFilter(filter) -> isScanRereadAtRowCost(fusedScan(filter));
            case FilterPlan filter -> filter.getAlgorithm() == FilterPlan.Algorithm.FOLDED_FALSE;
            case AggregatePlan aggregate ->
                    PhysicalProperties.rewindRecomputes(aggregate) == PhysicalProperties.Capability.NO;
            case SetOperationPlan operation -> operation.getOperation() == SetOperationKind.UNION_ALL
                    && isRereadAtRowCost(operation.getLeft()) && isRereadAtRowCost(operation.getRight());
            default -> false;
        };
    }

    /**
     * Whether the scan yields each row it reads: it reads no row, filters none, or folds its residual to a constant,
     * see {@link FilterPlan.Algorithm#isFolded}.
     */
    private static boolean isScanRereadAtRowCost(ScanPlan scan) {
        if (scan.getAccessPath() == ScanPlan.AccessPath.EMPTY || scan.getResidual() == null) {
            return true;
        }
        final FilterPlan.Algorithm algorithm = scan.getResidualAlgorithm();
        return algorithm != null && algorithm.isFolded();
    }

    /**
     * Whether the aggregate returns a TIMESTAMP column of the only row of its input, a LIMIT 1, see
     * {@link LogicalPlans#endpointColumn}: the shape {@link LogicalPlans#isTimestampEndpoint timestamp endpoints}
     * take once planned.
     */
    private static boolean isSingleRowTimestamp(AggregatePlan aggregate) {
        final ColumnExpression column = LogicalPlans.endpointColumn(aggregate);
        return column != null && ColumnType.isTimestamp(column.getDataType()) && aggregate.getChild() instanceof LimitPlan limit
                && limit.getHi() == null && limit.getLo() instanceof ConstantExpression lo && LogicalPlans.limitValue(lo) == 1;
    }

    /**
     * True when the projection selects every column of {@code layout}, or of the input's output schema when null, in
     * order and under its name and type, designating the timestamp at {@code inputTimestampIndex}. A SELECT list over
     * GROUP BY keeps the key spelling when it only changes the name case.
     */
    private static boolean isColumnPassThrough(ProjectPlan project, @Nullable RecordMetadata layout, int timestampIndex, int inputTimestampIndex) {
        if (projectionFactory(project) != ProjectionFactory.SELECTION) {
            return false;
        }
        final LogicalPlan input = project.getChild();
        final OutputSchema output = project.getOutput();
        final OutputSchema inputOutput = input.getOutput();
        if (output.getColumnCount() != (layout == null ? inputOutput.getColumnCount() : layout.getColumnCount())
                || timestampIndex != inputTimestampIndex) {
            return false;
        }
        final boolean isKeySpellingKept = LogicalPlans.skipFilters(input) instanceof AggregatePlan aggregate
                && aggregate.hasKeySpellingKept() && !(aggregate.getChild() instanceof HorizonJoinPlan);
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            final ColumnExpression column = (ColumnExpression) project.getExpressions().getQuick(i);
            final CharSequence name = output.getColumnName(i);
            final CharSequence inputName = layout == null ? factoryColumnName(input, i) : layout.getColumnName(i);
            if (inputOutput.getColumnIndexById(column.getColumnId()) != i
                    || output.getColumnType(i) != (layout == null ? inputOutput.getColumnType(i) : layout.getColumnType(i))
                    || !(isKeySpellingKept ? Chars.equalsIgnoreCase(name, inputName) : Chars.equals(name, inputName))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether a copy of the rows of a plan carries a column of the type: it holds its values, see
     * {@link RecordSinkFactory#isSupportedColumnType}, or, when the plan returns no rows, see
     * {@link PhysicalProperties#isKnownEmpty}, its sink can be built over the column, see
     * {@link RecordSinkFactory#isWritableColumnType}, as over a RECORD, since it holds no value of any.
     */
    private static boolean isCopyCarried(int type, boolean isEmpty) {
        return isEmpty ? RecordSinkFactory.isWritableColumnType(type) : RecordSinkFactory.isSupportedColumnType(type);
    }

    /**
     * Whether the generator empties the slave of every step of the join after its first, see {@link #isSlaveEmptied}.
     */
    private static boolean isEverySlaveEmptied(JoinPlan join) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = 1, n = ordered.size(); i < n; i++) {
            if (!isSlaveEmptied(ordered.getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when the full-fat ASOF or LT join cannot carry the slave of the temporal step: its map value cannot hold a
     * slave column, see {@link #fullFatTemporalRejectedColumn}, or no copy holds one, see {@link #copyRejectedColumn}.
     */
    private static boolean isFullFatTemporalRejected(JoinInput step) {
        return fullFatTemporalRejectedColumn(step) >= 0 || copyRejectedColumn(step.getInput()) >= 0;
    }

    private static boolean isInputReadByRowId(@Nullable SortPlan.Algorithm algorithm) {
        return algorithm != null && algorithm.isInputReadByRowId();
    }

    /**
     * True when the aggregate computes its one row once and emits it again on a rewind, reading its input no more: a
     * count, and a GROUP BY without keys or grouping sets, of every algorithm but the GROUP BY fused into a hash join.
     */
    private static boolean isRowComputedOnce(AggregatePlan aggregate) {
        final AggregateFactory factory = aggregate.getFactory();
        return (factory == AggregateFactory.COUNT || factory == AggregateFactory.GROUP_BY && aggregate.getGroupingExpressions().size() == 0
                && !aggregate.hasGroupingSets()) && aggregate.getAlgorithm() != AggregatePlan.Algorithm.HASH_JOIN;
    }

    private static boolean isRowCopied(@Nullable SortPlan.Algorithm algorithm) {
        return algorithm != null && algorithm.isRowCopied();
    }

    /**
     * Whether the plan returns no rows, as planning knows once it planned the plan: it is known empty, see
     * {@link PhysicalProperties#isKnownEmpty}, or passes on, see {@link PhysicalProperties#isRowPassedThrough}, the rows
     * of a scan whose access path reads none, of a filter folded to false, or of a join whose first input returns none
     * and no step of which emits rows without a master row, see {@link JoinKind#isMasterNulling}: the factory of such a
     * join reads no slave once it finds its master empty.
     */
    private static boolean isRowless(LogicalPlan plan) {
        if (PhysicalProperties.isKnownEmpty(plan)) {
            return true;
        }
        while (true) {
            switch (plan) {
                case ScanPlan scan -> {
                    return scan.getAccessPath() == ScanPlan.AccessPath.EMPTY;
                }
                case FilterPlan filter when (isFusedFilter(filter) ? fusedScan(filter).getResidualAlgorithm()
                        : filter.getAlgorithm()) == FilterPlan.Algorithm.FOLDED_FALSE -> {
                    return true;
                }
                case JoinPlan join -> {
                    final ObjList<JoinInput> ordered = join.getOrderedInputs();
                    for (int i = 1, n = ordered.size(); i < n; i++) {
                        if (ordered.getQuick(i).getJoinType().isMasterNulling()) {
                            return false;
                        }
                    }
                    plan = ordered.getQuick(0).getInput();
                }
                default -> {
                    if (!PhysicalProperties.isRowPassedThrough(plan)) {
                        return false;
                    }
                    plan = plan.inputAt(0);
                }
            }
        }
    }

    private static boolean isSlaveRowCopied(JoinInput step) {
        final JoinInput.Algorithm algorithm = step.getAlgorithm();
        return algorithm == JoinInput.Algorithm.HASH && !isSlaveEmptied(step) || algorithm == JoinInput.Algorithm.FULL_FAT_TEMPORAL;
    }

    /**
     * Whether the INNER hash join step hashes its slave on every execution, so its table holds the keys of its slave
     * before it reads a row of its master: a full-fat hash join always does, and a light one that hashes the slave
     * without a rule that picks the build side again at each cursor open, see {@link JoinInput#getBuildSideRule}.
     */
    private static boolean isSlaveAlwaysHashed(JoinInput step) {
        return switch (step.getAlgorithm()) {
            case HASH -> true;
            case LIGHT_HASH -> (step.getBuildSide() == BuildSide.FIXED_MASTER || step.getBuildSide() == BuildSide.SLAVE)
                    && step.getBuildSideRule() == null;
            default -> false;
        };
    }

    private static InputAccess joinInputAccess(ObjList<JoinInput> ordered, int index) {
        if (index == 0) {
            if (ordered.size() > 1 && isMasterReadByRowId(ordered.getQuick(1))) {
                return ordered.getQuick(1).getAlgorithm() != null ? InputAccess.BY_ROW_ID : InputAccess.MAYBE_BY_ROW_ID;
            }
            return isMasterRewoundAfter(ordered, 0) ? InputAccess.REWOUND : InputAccess.ONCE;
        }
        final JoinInput step = ordered.getQuick(index);
        if (step.getInput() == null || isSlaveEmptied(step)) {
            return InputAccess.ONCE;
        }
        final JoinKind joinType = step.getJoinType();
        final JoinInput.Algorithm algorithm = step.getAlgorithm();
        if (algorithm != null ? algorithm == JoinInput.Algorithm.SPLICE || algorithm == JoinInput.Algorithm.TEMPORAL
                                || algorithm == JoinInput.Algorithm.LIGHT_HASH && !(step.isAlgorithmDecided() && step.getBuildSide() == BuildSide.MASTER)
                : joinType == JoinKind.SPLICE || (joinType == JoinKind.ASOF || joinType == JoinKind.LT) && isFullFatTemporalRejected(step)) {
            return algorithm != null ? InputAccess.BY_ROW_ID : InputAccess.MAYBE_BY_ROW_ID;
        }
        return step.isSlaveRewound() || isSlaveRereadOnRewind(step) && isMasterRewoundAfter(ordered, index) ? InputAccess.REWOUND : InputAccess.ONCE;
    }

    /**
     * Which rows of the hash join step NULL-extended by its ON residual probe its table, as {@link #keyTableReads}
     * counts them: the master rows of a step that hashes its slave, and either of a step that hashes the smaller input
     * at execution. No such step hashes its master alone: a LEFT step hashes its slave, and a RIGHT or FULL one its
     * slave or the smaller input, as the plan verifier checks.
     */
    private static int probedReads(JoinInput step) {
        assert step.getBuildSide() != BuildSide.MASTER : "outer join that hashes its master on every execution";
        return step.getAlgorithm() == JoinInput.Algorithm.LIGHT_HASH && step.getBuildSide() == BuildSide.SMALLER
                ? KEY_TABLE_PER_MASTER_ROW | KEY_TABLE_PER_SLAVE_ROW : KEY_TABLE_PER_MASTER_ROW;
    }

    /**
     * The designated timestamp a projection declares over an input whose factory designates
     * {@code inputTimestampIndex}: its own, else the column its requested order, or the first key of the order a sort
     * over it requests, reaches when that column is the input's timestamp, passed through or, for a TIMESTAMP column,
     * computed by calls that keep its order, see {@link LogicalPlans#requestedSourceColumnId}.
     */
    private static int requestedTimestampIndex(ProjectPlan project, int inputTimestampIndex) {
        if (!project.getRequestedOrder().isEmpty() && inputTimestampIndex < 0 && hasNativeFilterInput(project)) {
            return -1;
        }
        final SortKeys requestedOrder = project.getRequestedOrder();
        final int orderColumnId = project.getRequestedOrderColumnId() >= 0 || requestedOrder.isEmpty()
                ? project.getRequestedOrderColumnId() : requestedOrder.getColumnIds().getQuick(0);
        final int orderIndex = project.getOutput().getColumnIndexById(orderColumnId);
        final int inputOrderId = orderIndex >= 0 && ColumnType.isTimestamp(project.getOutput().getColumnType(orderIndex))
                ? LogicalPlans.requestedSourceColumnId(project, orderColumnId) : LogicalPlans.projectedSourceColumnId(project, orderColumnId);
        return project.getOutput().getTimestampIndex() < 0 && inputOrderId >= 0
                && inputTimestampIndex == project.getChild().getOutput().getColumnIndexById(inputOrderId)
                ? project.getOutput().getColumnIndexById(orderColumnId) : project.getOutput().getTimestampIndex();
    }

    private static LogicalPlan timestampDeclarationBase(LogicalPlan plan) {
        return LogicalPlans.isTimestampDeclarationOnly(plan) ? plan.inputAt(0) : plan;
    }

    /**
     * The factory the generator builds for an aggregate, see {@link #derivedAggregateFactory}.
     */
    public enum AggregateFactory {
        /**
         * The DISTINCT of a single SYMBOL key read from a posting index, see {@link #postingDistinctScan}.
         */
        POSTING_DISTINCT,
        /**
         * The aggregate over a horizon join, built with the join.
         */
        HORIZON,
        /**
         * The count of the input rows, see {@link LogicalPlans#isCount}.
         */
        COUNT,
        /**
         * The timestamp the aggregate reads from the only row of its input, or NULL without one, see
         * {@link #isSingleRowTimestamp}.
         */
        TIMESTAMP_ENDPOINT,
        /**
         * The GROUP BY by the algorithm operator planning records.
         */
        GROUP_BY
    }

    /**
     * How a factory reads the rows of one of its inputs, see {@link #inputAccess}.
     */
    public enum InputAccess {
        /**
         * Reads the rows once, in order.
         */
        ONCE,
        /**
         * Reads the rows by row id.
         */
        BY_ROW_ID,
        /**
         * May read the rows by row id once operator planning decides how it reads them, as
         * {@link PhysicalProperties.Capability#UNKNOWN} leaves a property to a later decision; order planning asks
         * for an input with random access.
         */
        MAYBE_BY_ROW_ID,
        /**
         * Reads the rows once more, from the first.
         */
        REREAD,
        /**
         * Reads the rows again for each row of another input.
         */
        REWOUND
    }

    /**
     * The factory the generator builds for a projection, see {@link #projectionFactory}.
     */
    public enum ProjectionFactory {
        /**
         * The window factory, which emits the projected window output itself.
         */
        WINDOW,
        /**
         * The window join factory, which emits the projected window join output itself.
         */
        WINDOW_JOIN,
        /**
         * A projection that computes its columns over its input.
         */
        VIRTUAL,
        /**
         * A selection of input columns, or none when it selects every column in place.
         */
        SELECTION
    }
}
