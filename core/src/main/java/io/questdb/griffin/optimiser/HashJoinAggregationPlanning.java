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

package io.questdb.griffin.optimiser;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.TableAccessInfo;
import io.questdb.griffin.HashJoinGroupByKeys;
import io.questdb.griffin.HashJoinGroupByMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HashJoinAggregation;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinNullExtension;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import org.jetbrains.annotations.Nullable;

/**
 * Decides for {@link OperatorPlanning} whether the GROUP BY of an aggregate fuses into the INNER, LEFT or RIGHT hash
 * join of two tables under it, and records how on a {@link HashJoinAggregation}. Each input is a table scan, under a
 * filter and column projections, or a guarded read whose reads both serve whole page frames, see {@link #frameScan};
 * the generator reads its page frames, or steals its parallel filter and reads the frames under it, also where the
 * ordinary plan reads the rows of symbol keys from an index, unless the index selects few rows, see
 * {@link #isFrameReadPreferred}. The build input is fixed for an outer join, the input it NULL-extends,
 * and is the input with the smaller row bound for an INNER join, see {@link OptimiserContext#rowBound}; when an
 * interval scan can change which input holds fewer rows, the decision also records the other build, which each
 * execution may pick. A build that holds no more rows than its probe sizes its key table by its rows, and its scans
 * keep the row counts under which it does, see {@link OperatorPlanning#keepBuildSide}. The filters between the
 * aggregate and the join run as the ordinary plan runs them: a runtime constant that gates the join gates both inputs
 * once per execution, every other filter runs over the joined rows, and an outer join's ON condition on the build alone
 * runs over the build rows.
 */
final class HashJoinAggregationPlanning implements Mutable {
    // The fused operator reads page frames in parallel where the ordinary plan hashes and probes on one thread the rows an
    // index selects. Over 10 million rows, 4 workers caught up with an index that left the ordinary plan one row in 100.
    private static final int FRAME_ROWS_PER_INDEXED_ROW = 32;
    private static final ExpressionVisitor HAS_COLUMN = node -> node instanceof ColumnExpression ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private static final ExpressionVisitor PARALLEL_STABLE = node -> node instanceof CursorExpression || node instanceof OuterColumnExpression
            ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private final ObjectPool<AggregatePlan> aggregates;
    private final OptimiserContext context;
    private final ObjList<FilterPlan> filters = new ObjList<>();
    private final ObjectPool<HashJoinAggregation> hashJoins;
    private final OutputSchema joined = new OutputSchema();
    private final IntList projectedIds = new IntList();
    private final ObjList<ProjectPlan> projections = new ObjList<>();
    private final ObjList<BoundExpression> rowFilters = new ObjList<>();
    private BoundExpression gate;
    private boolean hasConstantSubstitution;
    private OutputSchema masterOutput;
    private BoundExpression onFilter;
    private IntList payloadColumns;
    private OutputSchema payloadOutput;
    private final ExpressionVisitor payloadReads = this::visitPayloadRead;
    private final ExpressionVisitor postConjunctCheck = this::visitPostConjunct;
    private BoundExpression postJoinFilter;
    private ProjectPlan projection;
    private final ExpressionVisitor castsKept = this::visitCast;
    private OutputSchema readSchema;
    private final ExpressionVisitor schemaReads = this::visitSchemaRead;
    private OutputSchema slaveOutput;
    private final ExpressionVisitor frameReads = this::visitFrameRead;

    HashJoinAggregationPlanning(OptimiserContext context, PlanNodePools planNodes) {
        this.context = context;
        this.aggregates = planNodes.aggregates;
        this.hashJoins = planNodes.hashJoinAggregations;
    }

    @Override
    public void clear() {
        filters.clear();
        projectedIds.clear();
        projections.clear();
        rowFilters.clear();
        joined.clearAndTrim();
        gate = null;
        hasConstantSubstitution = false;
        masterOutput = null;
        onFilter = null;
        payloadColumns = null;
        payloadOutput = null;
        postJoinFilter = null;
        projection = null;
        readSchema = null;
        slaveOutput = null;
    }

    private static boolean hasVariableArgument(BoundExpression expression, boolean isArgument) {
        if (!(expression instanceof FunctionExpression call)) {
            return false;
        }
        final boolean isBooleanOperation = isBooleanOperation(call);
        if (isArgument && !isBooleanOperation && ColumnType.isVarSize(call.getDataType())
                && !call.walk(HAS_COLUMN)) {
            return true;
        }
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            if (hasVariableArgument(call.argumentAt(i), !isBooleanOperation)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isBooleanOperation(FunctionExpression call) {
        return call.isAnd() || call.isOr() || call.isNot() || call.getComparisonOperator() != null;
    }

    /**
     * True when the generator can read the page frames of a scan that reads a symbol index, and run the filter it then
     * applies on the workers.
     */
    private static boolean isFrameReadable(LogicalPlan source) {
        final ScanPlan scan = frameScan(source);
        return scan.getLimitLo() == null && scan.getLimitHi() == null && isParallelStable(scan.getFrameResidual());
    }

    /**
     * True when the condition combines with AND, OR and NOT only comparisons whose operands are each a column, a
     * constant or a bind variable.
     */
    private static boolean isCheap(BoundExpression expression) {
        if (!(expression instanceof FunctionExpression call)) {
            return false;
        }
        if (call.isAnd() || call.isOr() || call.isNot()) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (!isCheap(call.argumentAt(i))) {
                    return false;
                }
            }
            return true;
        }
        if (call.getArgumentCount() != 2 || call.getComparisonOperator() == null) {
            return false;
        }
        for (int i = 0; i < 2; i++) {
            final BoundExpression argument = call.argumentAt(i);
            if (!(argument instanceof ColumnExpression || argument instanceof ConstantExpression || argument instanceof BindVariableExpression)) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when the ON condition on the build can cost far more on a build row than the hash insert it spares: it does
     * more than compare columns, constants and bind variables, and reads a variable-size column or passes a
     * variable-size value it computes to anything but a comparison.
     */
    private static boolean isExpensive(BoundExpression expression) {
        if (isCheap(expression)) {
            return false;
        }
        return !expression.walk(node -> node instanceof ColumnExpression && !HashJoinGroupByMetadata.isSupportedValueType(node.getDataType())
                ? TreeWalk.STOP : TreeWalk.CONTINUE) || hasVariableArgument(expression, false);
    }

    /**
     * True when the fused operator computes the aggregate call, as it decides for the function the call builds: the
     * call carries {@link BoundExpression#HASH_JOIN_FUSIBLE}, and the workers can evaluate the call and each of its
     * arguments in parallel within one execution.
     */
    private static boolean isFusible(FunctionExpression call) {
        if ((call.getFunctionFlags() & BoundExpression.HASH_JOIN_FUSIBLE) == 0 || !isParallelStable(call)) {
            return false;
        }
        for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
            if (!isParallelStable(call.argumentAt(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when the join is an INNER, LEFT or RIGHT join of two inputs by keys.
     */
    private static boolean isFusibleJoin(JoinPlan join) {
        if (join.getOrderedInputs().size() != 2) {
            return false;
        }
        final JoinInput second = join.getOrderedInputs().getQuick(1);
        final JoinKind kind = second.getJoinType();
        return (kind == JoinKind.INNER || kind == JoinKind.LEFT_OUTER || kind == JoinKind.RIGHT_OUTER)
                && second.isKeyed() && second.getNullExtension() != JoinNullExtension.BY_ON_RESIDUAL
                && !join.getOrderedInputs().getQuick(0).isDependent() && !second.isDependent();
    }

    /**
     * The join under the column projections and filters the aggregate reads, when its GROUP BY may fuse into it by
     * the logical plan alone: it computes aggregates, without grouping sets, all of which run in parallel, no filter
     * reads a projection that computes columns, and the join is fusible, see {@link #isFusibleJoin}; null otherwise.
     * Adds the projections and filters it passes to the lists, when given.
     */
    private static @Nullable JoinPlan joinUnder(
            AggregatePlan aggregate,
            @Nullable ObjList<ProjectPlan> projections,
            @Nullable ObjList<FilterPlan> filters
    ) {
        if (aggregate.hasGroupingSets() || aggregate.getAggregates().size() == 0 || !OperatorPlanning.hasParallelFunctions(aggregate)) {
            return null;
        }
        LogicalPlan input = aggregate.getChild();
        while (input instanceof ProjectPlan || input instanceof FilterPlan) {
            if (input instanceof ProjectPlan project) {
                if (projections != null) {
                    projections.add(project);
                }
            } else {
                final FilterPlan filter = (FilterPlan) input;
                if (LogicalPlans.skipRenames(filter.getChild()) instanceof ProjectPlan project && LogicalPlans.isComputedProjection(project)) {
                    return null;
                }
                if (filters != null) {
                    filters.add(filter);
                }
            }
            input = input.inputAt(0);
        }
        return input instanceof JoinPlan join && isFusibleJoin(join) ? join : null;
    }

    /**
     * True when the workers can evaluate the expression in parallel within one execution: it supports parallelism, is
     * stable within the execution and reads neither a sub-query nor an outer column.
     */
    private static boolean isParallelStable(BoundExpression expression) {
        return (expression.getFunctionFlags() & (BoundExpression.NO_PARALLELISM | BoundExpression.STABLE_WITHIN_EXECUTION))
                == BoundExpression.STABLE_WITHIN_EXECUTION && expression.walk(PARALLEL_STABLE);
    }

    /**
     * True when an execution reads the page frames of the guarded read whole from the read its guard picks, which
     * returns them as its rows: the open read scans the table, the filtered read scans it under a filter its access
     * path implements, and both serve page frames without a LIMIT, see {@link GuardedReadSplit}.
     */
    private static boolean isFrameReadPair(GuardedReadPlan read) {
        return read.getOpen() instanceof ScanPlan open && isWholeFrameScan(open)
                && read.getFiltered() instanceof FilterPlan filter && PlanToFactoryRules.fusedScan(filter) instanceof ScanPlan filtered
                && isWholeFrameScan(filtered) && OperatorPlanning.isPageFrameSource(read);
    }

    private static boolean isWholeFrameScan(ScanPlan scan) {
        return scan.getAccessPath() == ScanPlan.AccessPath.PAGE_FRAMES && scan.getResidual() == null
                && scan.getLimitLo() == null && scan.getLimitHi() == null;
    }

    private boolean addFilter(BoundExpression predicate) throws SqlException {
        if (predicate == null || predicate instanceof ConstantExpression constant
                && constant.getLongValue() != 0 && constant.getAdministrativeFact() == null) {
            return true;
        }
        if (OperatorPlanning.isGate(predicate)) {
            if (!isParallelStable(predicate)) {
                return false;
            }
            gate = context.getRewriter().combineConjunction(gate, predicate, predicate.getPosition());
            return true;
        }
        final BoundExpression resolved = resolve(predicate);
        if (resolved == null || !isParallelStable(resolved) || resolved instanceof ConstantExpression constant && constant.getLongValue() == 0
                || !isPostConjunct(resolved)) {
            return false;
        }
        rowFilters.add(resolved);
        return true;
    }

    private boolean collectPayload(BoundExpression expression, OutputSchema build, IntList required) {
        payloadOutput = build;
        payloadColumns = required;
        return expression.walk(payloadReads);
    }

    /**
     * The id under which the frame source of a join input outputs the column {@code columnId} of the input, which the
     * column projections over the source rename; -1 when a projection computes it.
     */
    private int frameColumnId(int columnId) {
        for (int i = 0, n = projections.size(); i < n; i++) {
            final ProjectPlan project = projections.getQuick(i);
            final int index = project.getOutput().getColumnIndexById(columnId);
            if (index >= 0) {
                if (!(project.getExpressions().getQuick(index) instanceof ColumnExpression column)) {
                    return -1;
                }
                columnId = column.getColumnId();
            }
        }
        return columnId;
    }

    /**
     * The table scan of the join input, under a filter, or the guarded read of whole page frames, see
     * {@link #frameScan}, past the column projections over them, which the resolution of the expressions reads through;
     * null for any other input.
     */
    private LogicalPlan frameSource(LogicalPlan input) {
        while (input instanceof ProjectPlan project) {
            if (LogicalPlans.isComputedProjection(project)) {
                return null;
            }
            projections.add(project);
            input = project.getChild();
        }
        return frameScan(input) != null ? input : null;
    }

    private HashJoinAggregation.InputRead inputRead(LogicalPlan source, boolean isFrameReadPreferred) {
        return !isIndexRead(source) ? inputRead(source)
                : isFrameReadPreferred && isFrameReadable(source) ? HashJoinAggregation.InputRead.STOLEN_FILTER : null;
    }

    /**
     * True when the fused operator over the page frames of both inputs is expected to take less time than the ordinary
     * plan over the rows a symbol index selects: the index leaves it more than one row in
     * {@link #FRAME_ROWS_PER_INDEXED_ROW} of those in both tables. Takes the rows of a table to spread evenly over the
     * values of the symbol, and counts no row of an input a filter or an interval reduces, so that it keeps the index
     * where it cannot tell.
     */
    private boolean isFrameReadPreferred(LogicalPlan master, LogicalPlan slave) {
        final long masterRows = context.rowBound(master);
        final long slaveRows = context.rowBound(slave);
        return context.isParallelFilterEnabled() && masterRows >= 0 && slaveRows >= 0
                && ordinaryRows(master, masterRows) + ordinaryRows(slave, slaveRows) >= (masterRows + slaveRows) / FRAME_ROWS_PER_INDEXED_ROW;
    }

    private boolean isPostConjunct(BoundExpression expression) {
        return LogicalPlans.walkConjuncts(expression, postConjunctCheck);
    }

    private TreeWalk visitPostConjunct(BoundExpression conjunct) {
        return onlyReads(conjunct, masterOutput) || onlyReads(conjunct, slaveOutput) ? TreeWalk.CONTINUE : TreeWalk.STOP;
    }

    private boolean onlyReads(BoundExpression expression, OutputSchema schema) {
        readSchema = schema;
        return expression.walk(schemaReads);
    }

    /**
     * The rows of the input the ordinary plan is expected to hash or probe, of the {@code tableRows} rows of its table,
     * see {@link #isFrameReadPreferred}.
     */
    private long ordinaryRows(LogicalPlan source, long tableRows) {
        if (!isIndexRead(source)) {
            return context.rowFloor(source, PhysicalProperties.rowFloorScan(source));
        }
        final ScanPlan scan = frameScan(source);
        final TableAccessInfo table = context.getTableAccessInfo(scan);
        final OutputSchema output = scan.getOutput();
        final CharSequence keyName = output.getColumnName(output.getColumnIndexById(scan.getIndexColumnId()));
        final int symbolCount = table.getSymbolCount(table.getColumnIndex(keyName));
        final int keyCount = scan.getAccessPath() == ScanPlan.AccessPath.SYMBOL_INDEX
                ? scan.getIndexKeys().size() : symbolCount - scan.getExcludedKeys().size();
        return symbolCount > 0 ? (long) (tableRows * Math.clamp((double) keyCount / symbolCount, 0.0, 1.0)) : 0;
    }

    /**
     * The fusion that builds the input on {@code side}, or null when one of its keys, aggregates or filters keeps the
     * ordinary plan. The row count of the table {@code slaveRowScan} reads gives {@code slaveRows}, see
     * {@link OperatorPlanning#keepBuildSide}.
     */
    private HashJoinAggregation orientation(
            AggregatePlan aggregate,
            JoinPlan join,
            BuildSide side,
            LogicalPlan master,
            HashJoinAggregation.InputRead masterRead,
            long masterRows,
            LogicalPlan slave,
            HashJoinAggregation.InputRead slaveRead,
            long slaveRows,
            @Nullable ScanPlan slaveRowScan
    ) throws SqlException {
        final JoinInput first = join.getOrderedInputs().getQuick(0);
        final JoinInput second = join.getOrderedInputs().getQuick(1);
        final JoinKind kind = second.getJoinType();
        final boolean isMasterBuilt = side == BuildSide.MASTER;
        final HashJoinAggregation hashJoin = hashJoins.next().of(aggregates.next().of(join, aggregate.getPosition()), kind, side,
                isMasterBuilt ? slave : master, isMasterBuilt ? slaveRead : masterRead, (isMasterBuilt ? second : first).getBindingAlias(),
                isMasterBuilt ? master : slave, isMasterBuilt ? masterRead : slaveRead, (isMasterBuilt ? first : second).getBindingAlias());
        final OutputSchema probeOutput = hashJoin.getProbeOutput();
        final OutputSchema buildOutput = hashJoin.getBuildOutput();
        final HashJoinGroupByKeys keys = hashJoin.getKeys();
        for (int i = 0, n = second.getKeys().size(); i < n; i++) {
            final JoinKey key = second.getKeys().getQuick(i);
            final int masterId = frameColumnId(key.getMasterColumnId());
            final int slaveId = frameColumnId(key.getSlaveColumnId());
            final int masterIndex = masterOutput.getColumnIndexById(masterId);
            final int slaveIndex = slaveOutput.getColumnIndexById(slaveId);
            if (masterIndex < 0 || slaveIndex < 0) {
                return null;
            }
            final int probeIndex = isMasterBuilt ? slaveIndex : masterIndex;
            final int buildIndex = isMasterBuilt ? masterIndex : slaveIndex;
            final int probeType = probeOutput.getColumnType(probeIndex);
            final int buildType = buildOutput.getColumnType(buildIndex);
            if (!keys.add(probeOutput.getColumnId(probeIndex), probeType, buildOutput.getColumnId(buildIndex), buildType)
                    || ColumnType.isSymbol(probeType) && !probeOutput.isSymbolTableStatic(probeIndex)
                    || ColumnType.isSymbol(buildType) && !buildOutput.isSymbolTableStatic(buildIndex)) {
                return null;
            }
        }
        if (keys.hasTranslatedSymbol() && frameScan(hashJoin.getBuildInput()).getTableToken().isLiveView()) {
            return null;
        }
        final AggregatePlan resolved = hashJoin.getAggregate();
        resolved.getOutput().copyFrom(aggregate.getOutput());
        final IntList required = hashJoin.getRequiredBuildColumns();
        for (int i = 0, n = aggregate.getGroupingExpressions().size(); i < n; i++) {
            final BoundExpression key = resolve(aggregate.getGroupingExpressions().getQuick(i));
            if (key == null || !isParallelStable(key) || !HashJoinGroupByKeys.isSupportedKeyType(key.getDataType())
                    || !collectPayload(key, buildOutput, required)) {
                return null;
            }
            resolved.getGroupingExpressions().add(key);
        }
        for (int i = 0, n = aggregate.getAggregates().size(); i < n; i++) {
            if (!(resolve(aggregate.getAggregates().getQuick(i)) instanceof FunctionExpression call)
                    || !isFusible(call) || !collectPayload(call, buildOutput, required)) {
                return null;
            }
            resolved.getAggregates().add(call);
        }
        for (int i = 0, n = rowFilters.size(); i < n; i++) {
            final BoundExpression filter = rowFilters.getQuick(i);
            if (!collectPayload(filter, buildOutput, required) || kind == JoinKind.RIGHT_OUTER && !onlyReads(filter, buildOutput)) {
                return null;
            }
        }
        final boolean isPresized = BuildSide.smaller(masterRows, slaveRows, side) == side;
        if (onFilter != null && (!isParallelStable(onFilter) || !onlyReads(onFilter, buildOutput) || !isPresized && isExpensive(onFilter))) {
            return null;
        }
        if (isPresized) {
            JoinOperatorPlanning.keepBuildSide(hashJoin.getBuildInput(), isMasterBuilt ? masterRows : slaveRows, hashJoin.getProbeInput(),
                    isMasterBuilt ? slaveRowScan : PhysicalProperties.rowBoundScan(master), isMasterBuilt ? slaveRows : masterRows);
        }
        hashJoin.setFilters(onFilter, postJoinFilter, isPresized);
        return hashJoin;
    }

    /**
     * Sorts the filters between the aggregate and the join, and those the join applies to its pairs, as the ordinary
     * plan evaluates them. A runtime constant there gates the join in the ordinary plan, so it goes into the gate of
     * both inputs: false, neither input serves a row, as the gated join returns none, and no filter of an input runs.
     * An INNER join applies its ON condition together with its post-join filter, as one filter, so a runtime constant
     * in it gates both inputs too. An outer join's ON condition runs on the build alone, after the build's own filter,
     * as the ordinary join applies it to the rows it hashed: false, every probe row comes out NULL-extended. Every
     * other filter runs over the joined rows and reads each conjunct from one input. Returns false for a filter the
     * fused operator cannot run.
     * <p>
     * Operator planning planned the join before the aggregate over it, so the ON residual of an outer step is the match
     * filter it recorded there, see {@link JoinInput#getMatchFilter}, and the filters over the rows an INNER step joins
     * are {@link JoinInput#getSlaveFilter}, whose conjuncts read one input where they compared a master key with a slave
     * column before, and {@link JoinInput#getJoinedRowFilter}. The step has no key filter: filter placement moved it into
     * the step's input, see {@link FilterPushdown}, and no later pass records one.
     */
    private boolean planFilters(JoinPlan join) throws SqlException {
        final BoundExpressionRewriter rewriter = context.getRewriter();
        final JoinInput second = join.getOrderedInputs().getQuick(1);
        if (!addFilter(join.getOrderedInputs().getQuick(0).getPostJoinFilter())) {
            return false;
        }
        if (second.getKeyFilter() != null) {
            throw new IllegalStateException("join step key filter outlived filter placement");
        }
        final BoundExpression on = second.getMatchFilter();
        if (on != null && (onFilter = resolve(on)) == null || !addFilter(second.getSlaveFilter()) || !addFilter(second.getJoinedRowFilter())) {
            return false;
        }
        for (int i = filters.size() - 1; i >= 0; i--) {
            if (!addFilter(filters.getQuick(i).getPredicate())) {
                return false;
            }
        }
        for (int i = 0, n = rowFilters.size(); i < n; i++) {
            final BoundExpression filter = rowFilters.getQuick(i);
            postJoinFilter = rewriter.combineConjunction(postJoinFilter, filter, postJoinFilter == null ? filter.getPosition() : postJoinFilter.getPosition());
        }
        return true;
    }

    /**
     * The expression over the columns of the frame sources: each column a projection between the aggregate and the
     * frame sources computes reads the projected expression instead, in place of a cast column whose type it keeps.
     * Null when the expression reads a column of neither frame source, or when the projected expressions would nest
     * it past {@code cairo.sql.expression.max.depth}.
     */
    private BoundExpression resolve(BoundExpression expression) {
        final BoundExpressionRewriter rewriter = context.getRewriter();
        hasConstantSubstitution = false;
        for (int i = 0, n = projections.size(); i < n; i++) {
            projection = projections.getQuick(i);
            if (!expression.walk(castsKept)) {
                return null;
            }
            final OutputSchema output = projection.getOutput();
            final ObjList<BoundExpression> expressions = projection.getExpressions();
            projectedIds.clear();
            for (int j = 0, m = output.getColumnCount(); j < m; j++) {
                projectedIds.add(output.getColumnId(j));
                if ((expressions.getQuick(j).getFunctionFlags() & BoundExpression.CONSTANT) != 0) {
                    hasConstantSubstitution = true;
                }
            }
            expression = rewriter.trySubstituteColumns(expression, projectedIds, expressions);
            if (expression == null) {
                return null;
            }
        }
        return expression.walk(frameReads) ? expression : null;
    }

    private TreeWalk visitCast(BoundExpression node) {
        if (node instanceof ColumnExpression column && column.isCast()) {
            final int index = projection.getOutput().getColumnIndexById(column.getColumnId());
            if (index >= 0 && projection.getExpressions().getQuick(index).getDataType() != column.getDataType()) {
                return TreeWalk.STOP;
            }
        }
        return TreeWalk.CONTINUE;
    }

    private TreeWalk visitFrameRead(BoundExpression node) {
        if (node instanceof ColumnExpression column) {
            final int columnId = column.getColumnId();
            final OutputSchema output = masterOutput.getColumnIndexById(columnId) >= 0 ? masterOutput : slaveOutput;
            final int index = output.getColumnIndexById(columnId);
            if (index < 0 || column.isCast() && output.getColumnType(index) != column.getDataType()) {
                return TreeWalk.STOP;
            }
        } else if (hasConstantSubstitution && node instanceof FunctionExpression call
                && !context.isBoundCallPreserved(call, joined)) {
            return TreeWalk.STOP;
        }
        return TreeWalk.CONTINUE;
    }

    private TreeWalk visitPayloadRead(BoundExpression node) {
        if (node instanceof ColumnExpression column && payloadOutput.getColumnIndexById(column.getColumnId()) >= 0) {
            if (!HashJoinGroupByMetadata.isSupportedValueType(column.getDataType())) {
                return TreeWalk.STOP;
            }
            if (!payloadColumns.contains(column.getColumnId())) {
                payloadColumns.add(column.getColumnId());
            }
        }
        return TreeWalk.CONTINUE;
    }

    private TreeWalk visitSchemaRead(BoundExpression node) {
        return node instanceof ColumnExpression column && readSchema.getColumnIndexById(column.getColumnId()) < 0
                ? TreeWalk.STOP : TreeWalk.CONTINUE;
    }

    /**
     * The table scan of a frame source, read directly or under a filter, or the open read of a guarded read whose two
     * reads each serve whole page frames, see {@link #isFrameReadPair}; null for any other plan.
     */
    static ScanPlan frameScan(LogicalPlan source) {
        return switch (source) {
            case ScanPlan scan -> scan;
            case FilterPlan filter when filter.getChild() instanceof ScanPlan scan -> scan;
            case GuardedReadPlan read when isFrameReadPair(read) -> (ScanPlan) read.getOpen();
            default -> null;
        };
    }

    /**
     * How the generator reads the page frames of the frame source: those of the factory it builds for a scan under a
     * folded or gating filter, or those under the parallel filter it steals; null when it can read neither, as for an
     * access path other than page frames, whose frames the fused operator cannot read, and a scan a filter empties.
     */
    static HashJoinAggregation.InputRead inputRead(LogicalPlan source) {
        final ScanPlan scan = frameScan(source);
        if (scan == null || scan.getAccessPath() != ScanPlan.AccessPath.PAGE_FRAMES || scan.getLimitLo() != null || scan.getLimitHi() != null) {
            return null;
        }
        final BoundExpression predicate = source instanceof FilterPlan filter && !PlanToFactoryRules.isFusedFilter(filter)
                ? filter.getPredicate() : scan.getResidual();
        if (predicate != null && !isParallelStable(predicate)) {
            return null;
        }
        if (OperatorPlanning.isPageFrameSource(source)) {
            return HashJoinAggregation.InputRead.PAGE_FRAMES;
        }
        return OperatorPlanning.isStolenFilter(source, OperatorPlanning.FilterConsumer.HASH_JOIN_INPUT)
                ? HashJoinAggregation.InputRead.STOLEN_FILTER : null;
    }

    /**
     * The hash join of two filtered or whole table scans the GROUP BY of the aggregate may fuse into, see {@link #plan},
     * as far as the plan decides it before physical planning; null for none.
     */
    static @Nullable JoinPlan fusibleJoin(OptimiserContext context, AggregatePlan aggregate) {
        final JoinPlan join = joinUnder(aggregate, null, null);
        if (join == null) {
            return null;
        }
        final ScanPlan master = frameScan(LogicalPlans.skipProjects(join.getOrderedInputs().getQuick(0).getInput()));
        final ScanPlan slave = frameScan(LogicalPlans.skipProjects(join.getOrderedInputs().getQuick(1).getInput()));
        if (master == null || slave == null) {
            return null;
        }
        return join.getOrderedInputs().getQuick(1).getJoinType() != JoinKind.RIGHT_OUTER
                || BuildSide.smaller(context.tableRowBound(master), context.tableRowBound(slave), BuildSide.MASTER) == BuildSide.MASTER ? join : null;
    }

    /**
     * True when the source scans a table by the symbol keys its filter implies, from an index.
     */
    static boolean isIndexRead(LogicalPlan source) {
        final ScanPlan scan = frameScan(source);
        return scan != null && (scan.getAccessPath() == ScanPlan.AccessPath.SYMBOL_INDEX
                || scan.getAccessPath() == ScanPlan.AccessPath.EXCLUDED_SYMBOL_INDEX);
    }

    /**
     * The fusion of the aggregate's GROUP BY into the hash join under it, or null when the shape keeps the ordinary
     * plan. Bounds the rows of its inputs as {@link OptimiserContext#rowBound} does. A RIGHT join builds its master,
     * while the ordinary plan hashes its slave, so it fuses only when the slave reads its table whole, see
     * {@link PhysicalProperties#rowFloorScan}, and the master never holds more rows than that table, see
     * {@link OptimiserContext#rowFloor}. It leaves the plan as it is: the caller makes an input that reads an index read
     * page frames, see {@link ScanPlan#readFrames}.
     */
    HashJoinAggregation plan(AggregatePlan aggregate) throws SqlException {
        clear();
        if (aggregate.hasSharedConsumers()) {
            return null;
        }
        final JoinPlan join = joinUnder(aggregate, projections, filters);
        if (join == null) {
            return null;
        }
        final JoinInput first = join.getOrderedInputs().getQuick(0);
        final JoinInput second = join.getOrderedInputs().getQuick(1);
        final JoinKind kind = second.getJoinType();
        if (PlanToFactoryRules.isSlaveEmptied(second) || PlanToFactoryRules.isMasterEmptied(second)) {
            return null;
        }
        final LogicalPlan master = frameSource(first.getInput());
        final LogicalPlan slave = master != null ? frameSource(second.getInput()) : null;
        if (slave == null) {
            return null;
        }
        final boolean isFrameReadPreferred = (isIndexRead(master) || isIndexRead(slave)) && isFrameReadPreferred(master, slave);
        final HashJoinAggregation.InputRead masterRead = inputRead(master, isFrameReadPreferred);
        final HashJoinAggregation.InputRead slaveRead = inputRead(slave, isFrameReadPreferred);
        if (masterRead == null || slaveRead == null) {
            return null;
        }
        final ScanPlan masterScan = frameScan(master);
        final ScanPlan slaveScan = frameScan(slave);
        final long masterRows = context.rowBound(master);
        final ScanPlan slaveRowScan = kind == JoinKind.RIGHT_OUTER ? PhysicalProperties.rowFloorScan(slave) : PhysicalProperties.rowBoundScan(slave);
        final long slaveRows = kind == JoinKind.RIGHT_OUTER ? context.rowFloor(slave, slaveRowScan) : context.rowBound(slave);
        if (kind == JoinKind.RIGHT_OUTER && (slaveRowScan == null
                || BuildSide.smaller(masterRows, slaveRows, BuildSide.MASTER) != BuildSide.MASTER)) {
            return null;
        }
        masterOutput = HashJoinAggregation.frameOutput(master);
        slaveOutput = HashJoinAggregation.frameOutput(slave);
        joined.copyFrom(masterOutput);
        for (int i = 0, n = slaveOutput.getColumnCount(); i < n; i++) {
            joined.addColumnFrom(slaveOutput, i);
        }
        if (!planFilters(join)) {
            return null;
        }
        final BuildSide side = switch (kind) {
            case RIGHT_OUTER -> BuildSide.MASTER;
            // An input without a row bound, a live view, keeps the slave built.
            case INNER -> BuildSide.smaller(masterRows, slaveRows, BuildSide.SLAVE) == BuildSide.MASTER
                    ? BuildSide.MASTER : BuildSide.SLAVE;
            default -> BuildSide.SLAVE;
        };
        final HashJoinAggregation hashJoin = orientation(aggregate, join, side, master, masterRead, masterRows, slave, slaveRead, slaveRows, slaveRowScan);
        if (hashJoin == null) {
            return null;
        }
        hashJoin.setGate(gate);
        // A SYMBOL key translates every distinct key the probe reads into the build's dictionary, so probing the
        // input with more rows costs about what building it would: SYMBOL keys keep the one build.
        if (kind == JoinKind.INNER && !hashJoin.getKeys().hasTranslatedSymbol() && (masterScan.isIntervalScan() || slaveScan.isIntervalScan())) {
            hashJoin.setAlternate(orientation(aggregate, join, side == BuildSide.MASTER
                    ? BuildSide.SLAVE : BuildSide.MASTER, master, masterRead, masterRows, slave, slaveRead, slaveRows, slaveRowScan));
        }
        return hashJoin;
    }
}
