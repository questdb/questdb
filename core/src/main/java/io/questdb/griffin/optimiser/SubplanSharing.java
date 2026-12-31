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
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.BuildSide;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.ForwardingPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GuardedReadPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.PlanStage;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ReadPlan;
import io.questdb.griffin.plan.logical.SampleByPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SharedReadPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.BoolList;
import io.questdb.std.Chars;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjIntHashMap;
import io.questdb.std.ObjList;
import io.questdb.std.ObjObjHashMap;

/**
 * Computes a plan that the statement holds several times once, for all of its consumers: one copy stays, and a
 * {@link SharedReadPlan} reads its rows where each other copy stood.
 * <p>
 * The pass shares a plan only where that is cheaper whatever the tables hold. The groups of a GROUP BY are few and
 * complete before anything reads them, so to keep them costs less than to compute them again. The rows of a join are
 * worth it where each consumer is a GROUP BY that takes them as they come, in any order: the join hands them out and
 * nothing waits for another one. To share any other plan could cost more memory than it saves work, and only row
 * estimates could tell.
 * <p>
 * A scalar sub-query runs on its own, before the plan that reads its value. Where it holds a plan that this one, or
 * another such sub-query, holds too, the pass joins its row to the rows that a filter compares with its value, so that
 * one plan holds both copies. It does so for the one row of a GROUP BY without keys alone, which neither drops nor
 * repeats a row that it joins. Where several filters compare with one sub-query, the first join computes its row and the
 * other ones read it, too.
 * <p>
 * Only the batch engine runs shared reads. The pass comes last before column pruning, so a copy in the statement itself
 * still has every column that the copies in its sub-queries, which are pruned already, may read.
 */
final class SubplanSharing implements OptimiserPass {
    /**
     * The most pairs of plans to compare, as a statement may group one table many times in as many ways.
     */
    private static final int MAX_COMPARED_PLANS = 1_000;
    // the alias of the step that joins the row of a scalar sub-query
    private static final String SCALAR_ALIAS = "scalar";
    /**
     * The scalar sub-queries whose rows join the plan.
     */
    private final ObjIntHashMap<Subquery> absorbed = new ObjIntHashMap<>();
    private final ExpressionVisitor absorbedReads = expression ->
            expression instanceof CursorExpression cursor && isAbsorbed(cursor) ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private final BoundExpressionRewriter.ConjunctTest isAbsorbing = conjunct -> !conjunct.walk(absorbedReads);
    /**
     * Per candidate, whether replacing it with a {@link SharedReadPlan} (which carries no designated timestamp) is safe
     * for its consumers.
     */
    private final BoolList canReplace = new BoolList();
    /**
     * Index of each registered candidate plan in {@link #candidates} for O(1) lookup, -1 when absent.
     */
    private final ObjIntHashMap<LogicalPlan> candidateIndexes = new ObjIntHashMap<>(16, 0.5, -1);
    /**
     * The plans to share, of the statement first and then of each of its scalar sub-queries, each before those in it.
     */
    private final ObjList<LogicalPlan> candidates = new ObjList<>();
    private final OptimiserContext context;
    /**
     * Scratch lists for factoring shared predicates between a statement scan filter and a scalar sub-query scan filter.
     */
    private final ObjList<BoundExpression> factorInnerCommon = new ObjList<>();
    private final ObjList<BoundExpression> factorInnerConjuncts = new ObjList<>();
    private final ObjList<BoundExpression> factorInnerRemainder = new ObjList<>();
    private final ObjList<BoundExpression> factorOuterCommon = new ObjList<>();
    private final ObjList<BoundExpression> factorOuterConjuncts = new ObjList<>();
    private final ObjList<BoundExpression> factorOuterRemainder = new ObjList<>();
    private final IntIntHashMap factorScanColMap = new IntIntHashMap(16, 0.5, -1);
    private final ObjHashSet<Subquery> factoredScalars = new ObjHashSet<>();
    /**
     * Scalar sub-queries already referenced earlier in post-order rewrite sequence, used to guarantee producer dominance.
     */
    private final ObjHashSet<Subquery> seenScalars = new ObjHashSet<>();
    private final ExpressionVisitor seenScalarExprVisitor = expression -> {
        if (expression instanceof CursorExpression cursor) {
            seenScalars.add(cursor.getSubquery());
        }
        return TreeWalk.CONTINUE;
    };
    private final PlanExpressionVisitor seenScalarCollector = new PlanExpressionVisitor() {
        @Override
        public int visitColumnId(int columnId, int position) {
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            expression.walk(seenScalarExprVisitor);
            return expression;
        }
    };
    private Subquery searchedSubquery;
    private final ExpressionVisitor subqueryFinder = expression ->
            expression instanceof CursorExpression cursor && cursor.getSubquery() == searchedSubquery ? TreeWalk.STOP : TreeWalk.CONTINUE;
    /**
     * Per candidate, the end of the range of the candidates in it.
     */
    private final IntList ends = new IntList();
    /**
     * Per scalar sub-query that joined the plan, the plan that computes its row in the first of the joins.
     */
    private final ObjObjHashMap<Subquery, LogicalPlan> joinedRows = new ObjObjHashMap<>();
    /**
     * The latest candidate of each signature that stays in the plan.
     */
    private final IntIntHashMap latest = new IntIntHashMap();
    private final PlanMatcher matcher;
    /**
     * Per candidate, 0 when the statement holds it, else the position of the scalar sub-query that does, from 1.
     */
    private final IntList owners = new IntList();
    private final PlanNodePools planNodes;
    /**
     * Per candidate that stays in the plan, the one before it that has the same signature, -1 for none.
     */
    private final IntList previous = new IntList();
    /**
     * Per copy of a shared plan, the read that replaces it.
     */
    private final ObjObjHashMap<LogicalPlan, SharedReadPlan> reads = new ObjObjHashMap<>();
    /**
     * Per nesting depth of {@link #compareColumns}, the rewritten conjuncts of an n-ary AND.
     */
    private final ObjList<ObjList<BoundExpression>> rewrittenConjuncts = new ObjList<>();
    /**
     * Per sub-query of the statement, how many positions read it other than the comparisons that can read a joined row.
     */
    private final ObjIntHashMap<Subquery> otherReadCounts = new ObjIntHashMap<>();
    private final PlanExpressionVisitor subqueryReads = new PlanExpressionVisitor() {
        private final ExpressionVisitor cursors = expression -> {
            if (expression instanceof CursorExpression cursor) {
                countOtherReads(cursor.getSubquery(), 1);
            }
            return TreeWalk.CONTINUE;
        };

        @Override
        public int visitColumnId(int columnId, int position) {
            return columnId;
        }

        @Override
        public BoundExpression visitExpression(BoundExpression expression) {
            expression.walk(cursors);
            return expression;
        }
    };
    private final PlanVisitor rewritable = plan -> {
        // an optimised plan, back in the hands of the passes that follow; the stage is null unless a verifier runs
        if (plan.getStage() != null) {
            plan.setStage(PlanStage.DECORRELATED);
        }
        return TreeWalk.CONTINUE;
    };
    /**
     * The sub-queries whose row may join the plan.
     */
    private final ObjList<Subquery> scalars = new ObjList<>();
    /**
     * The scalar sub-queries that a condition reads, in the order in which it reads them.
     */
    private final ObjList<Subquery> scalarsRead = new ObjList<>();
    /**
     * Per position of {@link #scalarsRead}, the plan whose first column the condition reads instead.
     */
    private final ObjList<LogicalPlan> scalarRows = new ObjList<>();
    private final ExpressionVisitor scalarReads = expression -> {
        if (expression instanceof CursorExpression cursor && isAbsorbed(cursor) && scalarsRead.indexOf(cursor.getSubquery()) < 0) {
            scalarsRead.add(cursor.getSubquery());
        }
        return TreeWalk.CONTINUE;
    };
    /**
     * The plans that the {@link #sharedReads} read.
     */
    private final ObjHashSet<LogicalPlan> sharedPlans = new ObjHashSet<>();
    /**
     * All read plans (shared, source, and domain reads) across the statement and its scalar sub-queries.
     */
    private final ObjList<ReadPlan> sharedReads = new ObjList<>();
    private final IntList signatures = new IntList();
    private final BoundExpressionRewriter.ConjunctSplit split = new BoundExpressionRewriter.ConjunctSplit();
    private final IntList targetIds = new IntList();
    /**
     * By column of a row that one more join reads, the column of that read.
     */
    private final IntIntHashMap twinIds = new IntIntHashMap();
    private int comparedPlans;
    /**
     * The designated timestamp of the input of a GROUP BY.
     */
    private int inputTimestampId;
    private int rewrittenDepth;
    private final ExpressionVisitor timestampReads = expression ->
            expression instanceof ColumnExpression column && column.getColumnId() == inputTimestampId ? TreeWalk.STOP : TreeWalk.CONTINUE;
    private LogicalPlan searchedPlan;
    /**
     * Stops at the plan of another shared read inside of {@link #searchedPlan}.
     */
    private final PlanVisitor sharedPlanSearch = plan -> plan != searchedPlan && sharedPlans.contains(plan) ? TreeWalk.STOP : TreeWalk.CONTINUE;

    SubplanSharing(OptimiserContext context, PlanNodePools planNodes) {
        this.context = context;
        this.planNodes = planNodes;
        this.matcher = new PlanMatcher(context.getFunctionSources(), context.getPlanHints(), new EqualColumns());
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        // a view reads its sub-queries again from its definition
        if (!context.isBatch() || context.getRewriter().isPreservingViewSubqueries()) {
            return plan;
        }
        try {
            collect(plan, 0, false, false, context.isTimestampRequired());
            shareCandidates(0);
            collectSurvivingScalars(plan);
            if (scalars.size() > 0) {
                factorSharedScalarFilters(plan);
            }
            final int updatedStatementCandidates = candidates.size();
            if (updatedStatementCandidates > 0 || scalars.size() >= 2) {
                for (int i = 0, n = scalars.size(); i < n; i++) {
                    final Subquery sub = scalars.getQuick(i);
                    // the plan can take over a sub-query that nothing else reads
                    if (otherReadCounts.get(sub) == 0 && !factoredScalars.contains(sub)) {
                        collect(sub.getRoot(), i + 1, false, false, false);
                    }
                }
                if (candidates.size() > updatedStatementCandidates) {
                    shareCandidates(updatedStatementCandidates);
                }
            }
            return reads.size() > 0 ? rewrite(plan, false) : plan;
        } finally {
            clear();
        }
    }

    @Override
    public void clear() {
        absorbed.clear();
        canReplace.clear();
        candidateIndexes.clear();
        candidates.clear();
        comparedPlans = 0;
        ends.clear();
        factorInnerCommon.clear();
        factorInnerConjuncts.clear();
        factorInnerRemainder.clear();
        factorOuterCommon.clear();
        factorOuterConjuncts.clear();
        factorOuterRemainder.clear();
        factorScanColMap.clear();
        factoredScalars.clear();
        seenScalars.clear();
        searchedSubquery = null;
        joinedRows.clear();
        latest.clear();
        matcher.clear();
        otherReadCounts.clear();
        owners.clear();
        previous.clear();
        reads.clear();
        for (int i = 0, n = rewrittenConjuncts.size(); i < n; i++) {
            rewrittenConjuncts.getQuick(i).clear();
        }
        rewrittenDepth = 0;
        scalarRows.clear();
        scalars.clear();
        scalarsRead.clear();
        searchedPlan = null;
        sharedPlans.clear();
        sharedReads.clear();
        signatures.clear();
        split.clear();
        targetIds.clear();
        twinIds.clear();
    }

    @Override
    public String getName() {
        return "sub-plan sharing";
    }

    /**
     * Whether a step may join the join after any other one: no step before or after it reads the order of its rows.
     */
    private static boolean isExtensible(JoinPlan join) {
        for (int i = 1, n = join.getOrderedInputs().size(); i < n; i++) {
            if (!join.getOrderedInputs().getQuick(i).getJoinType().isRelational()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether a comparison of a value of the type with the sub-query reads the value of its column as the comparison
     * with the column itself does.
     */
    private static boolean isSameComparison(int type, CursorExpression cursor, int columnType) {
        if (!ColumnType.isCursor(cursor.getDataType())) {
            return cursor.getDataType() == columnType;
        }
        return LogicalPlans.isPrimitiveNumber(type) && LogicalPlans.isPrimitiveNumber(columnType) || ColumnType.isTimestamp(type) && type == columnType;
    }

    /**
     * Whether the sub-query has one row and one column in every execution, whatever its tables hold.
     */
    private static boolean isSingleValue(LogicalPlan root) {
        return root.getOutput().getColumnCount() == 1 && LogicalPlans.skipProjects(root) instanceof AggregatePlan aggregate
                && aggregate.isSingleGroup();
    }

    private void absorb(int owner) {
        if (owner > 0) {
            absorbed.put(scalars.getQuick(owner - 1), owner);
        }
    }

    /**
     * Joins the rows of {@code join} with the row of each scalar sub-query that the condition reads, from position
     * {@code index} of its steps on, and has the last of these steps check the condition over them. Returns the position
     * of that step.
     */
    private int addScalars(JoinPlan join, int index, BoundExpression condition) throws SqlException {
        condition.walk(scalarReads);
        JoinInput step = null;
        for (int i = 0, n = scalarsRead.size(); i < n; i++) {
            final LogicalPlan row = scalarRow(scalarsRead.getQuick(i), condition.getPosition());
            scalarRows.add(row);
            step = planNodes.joinInputs.next().of(row, JoinKind.CROSS, context.uniqueInputAlias(join, SCALAR_ALIAS), condition.getPosition());
            join.getInputs().add(step);
            join.getOrderedInputs().insert(index++, 1, step);
        }
        assert step != null : "the condition reads no scalar sub-query";
        join.addMissingInputColumns();
        step.setPostJoinFilter(compareColumns(condition, join.getOutput()));
        scalarRows.clear();
        scalarsRead.clear();
        return index - 1;
    }

    /**
     * Whether {@code child} is the build-side input of a keyed relational hash join step of {@code join}, making an
     * equal filtered scan or sub-join a profitable shared hash build candidate.
     */
    private static boolean isKeyedRelationalJoinInput(JoinPlan join, LogicalPlan child) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int pos = 1, n = ordered.size(); pos < n; pos++) {
            final JoinInput occurrence = ordered.getQuick(pos);
            if (occurrence.getInput() == child) {
                final JoinKind kind = occurrence.getJoinType();
                return occurrence.isKeyed()
                        && kind.isRelational()
                        && !kind.isMasterNulling()
                        && occurrence.getHintedBuildSide() != BuildSide.MASTER;
            }
        }
        return false;
    }

    /**
     * Lists the plans to share in the plan, and, of the statement itself, the scalar sub-queries that its conditions
     * compare values with. {@code isHandedOut}: the consumer of the rows of the plan is a GROUP BY that takes them as
     * they come. {@code isKeyedJoinInput}: the plan feeds the build side of a keyed relational hash join step.
     * {@code isTimestampRequired}: a consumer above requires this plan to preserve its designated timestamp. Returns
     * the signature of the plan, which every plan that is the same has.
     */
    private int collect(
            LogicalPlan plan,
            int owner,
            boolean isHandedOut,
            boolean isKeyedJoinInput,
            boolean isTimestampRequired
    ) {
        final int index = candidates.size();
        final boolean isCandidate = !plan.isNotMaterialized() && (
                plan instanceof AggregatePlan aggregate && isSharedGrouping(aggregate)
                        || plan instanceof DistinctPlan
                        || isHandedOut && plan instanceof JoinPlan
                        || owner == 0 && isKeyedJoinInput && (plan instanceof JoinPlan
                        || plan instanceof FilterPlan filter && filter.getLimitCount() == null && !LogicalPlans.hasSubquery(filter.getPredicate()))
                        || plan.isMaterialized() && !(plan instanceof ReadPlan)
        );
        if (isCandidate) {
            candidates.add(plan);
            candidateIndexes.put(plan, index);
            canReplace.add(!isTimestampRequired || plan.getOutput().getTimestampIndex() < 0);
            ends.add(0);
            owners.add(owner);
            previous.add(-1);
            signatures.add(0);
        }
        if (plan instanceof ReadPlan read) {
            sharedPlans.add(read.getTarget());
            sharedReads.add(read);
        }
        final boolean isInputHandedOut = switch (plan) {
            case AggregatePlan aggregate ->
                    isSharedGrouping(aggregate) && LogicalPlans.isAggregateOrderIndependent(aggregate);
            case FilterPlan filter ->
                    isHandedOut && filter.getLimitCount() == null && !LogicalPlans.hasSubquery(filter.getPredicate());
            case ProjectPlan project -> isHandedOut && !project.hasTimestampDeclaration();
            default -> false;
        };
        final boolean isChildKeyedJoinFromUnary = isKeyedJoinInput && (
                plan instanceof ProjectPlan project && !project.hasTimestampDeclaration()
                        || plan instanceof AggregatePlan aggregate && isSharedGrouping(aggregate)
        );
        int signature = plan instanceof ScanPlan scan ? scan.getTableToken().getTableId() : 0;
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final LogicalPlan child = plan.inputAt(i);
            final boolean isChildKeyedJoin = plan instanceof JoinPlan join
                    ? isKeyedRelationalJoinInput(join, child)
                      || isKeyedJoinInput && join.getOrderedInputs().size() > 0 && child == join.getOrderedInputs().getQuick(0).getInput()
                    : isChildKeyedJoinFromUnary;
            final boolean isChildTimestampRequired = LogicalPlans.isChildTimestampRequired(plan, child, isTimestampRequired);
            signature = 31 * signature + collect(child, owner, isInputHandedOut, isChildKeyedJoin, isChildTimestampRequired);
        }
        if (!(plan instanceof ProjectPlan)) {
            // one copy may hold a projection that the other one does not need
            signature = 31 * signature + plan.getClass().getName().hashCode();
        }
        if (isCandidate) {
            ends.setQuick(index, candidates.size());
            signatures.setQuick(index, signature);
        }
        return signature;
    }

    /**
     * Lists the scalar sub-queries that the condition compares a value with, alone or as one of several alternatives.
     */
    private void collectComparedScalars(BoundExpression condition, int timestampId) {
        if (!(condition instanceof FunctionExpression call)) {
            return;
        }
        if (call.isAnd()) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                collectComparedScalars(call.argumentAt(i), timestampId);
            }
            return;
        }
        if (call.getArgumentCount() != 2) {
            return;
        }
        final BoundExpression left = call.argumentAt(0);
        final BoundExpression right = call.argumentAt(1);
        if (call.isOr()) {
            collectComparedScalars(left, timestampId);
            collectComparedScalars(right, timestampId);
        } else if (call.getComparisonOperator() != null) {
            final BoundExpression value = right instanceof CursorExpression ? left : right;
            if ((right instanceof CursorExpression ? right : left) instanceof CursorExpression cursor && !LogicalPlans.hasSubquery(value)
                    && !cursor.getSubquery().isCorrelated() && isSingleValue(cursor.getPlan())
                    && isSameComparison(value.getDataType(), cursor, cursor.getPlan().getOutput().getColumnType(0))
                    && !(value instanceof ColumnExpression column && column.getColumnId() == timestampId)
                    && !SqlExecutionRequirements.requiresLiveWalProgress(cursor)) {
                countOtherReads(cursor.getSubquery(), -1);
                if (scalars.indexOf(cursor.getSubquery()) < 0) {
                    scalars.add(cursor.getSubquery());
                }
            }
        }
    }

    /**
     * Collects scalar sub-queries and their reference counts only from surviving subtrees of the statement, skipping
     * duplicate candidates already replaced in {@link #reads}.
     */
    private void collectSurvivingScalars(LogicalPlan plan) {
        if (reads.get(plan) != null) {
            return;
        }
        plan.visitReads(subqueryReads);
        collectScalars(plan);
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            collectSurvivingScalars(plan.inputAt(i));
        }
    }

    private void collectScalars(LogicalPlan plan) {
        if (plan instanceof FilterPlan filter && filter.getLimitCount() == null) {
            // a comparison with the designated timestamp of a table selects the partitions that the scan reads
            collectComparedScalars(filter.getPredicate(), filter.getChild() instanceof ScanPlan scan ? scan.getOutput().getTimestampColumnId() : -1);
        } else if (plan instanceof JoinPlan join && isExtensible(join) && !join.isNarrowed()) {
            final ObjList<JoinInput> steps = join.getOrderedInputs();
            // no step may join between an outer step and the last one that reads which rows it NULL-extended
            int first = 0;
            for (int i = 1, n = steps.size(); i < n; i++) {
                first = steps.getQuick(i).getJoinType().isMasterNullExtensionRead() ? i : first;
            }
            for (int i = first, n = steps.size(); i < n; i++) {
                if (steps.getQuick(i).getPostJoinFilter() != null) {
                    collectComparedScalars(steps.getQuick(i).getPostJoinFilter(), -1);
                }
            }
        }
    }

    /**
     * The condition with the columns of the scalar sub-queries that join the plan in place of the sub-queries.
     */
    private BoundExpression compareColumns(BoundExpression condition, OutputSchema input) throws SqlException {
        if (condition.walk(absorbedReads)) {
            return condition;
        }
        if (condition instanceof CursorExpression cursor) {
            return context.columnAt(scalarRows.getQuick(scalarsRead.indexOf(cursor.getSubquery())).getOutput(), 0, cursor.getPosition());
        }
        final FunctionExpression call = (FunctionExpression) condition;
        if (call.isAnd()) {
            final int depth = rewrittenDepth++;
            if (depth == rewrittenConjuncts.size()) {
                rewrittenConjuncts.add(new ObjList<>());
            }
            final ObjList<BoundExpression> rewritten = rewrittenConjuncts.getQuick(depth);
            rewritten.clear();
            try {
                boolean isChanged = false;
                for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                    final BoundExpression argument = call.argumentAt(i);
                    final BoundExpression next = compareColumns(argument, input);
                    rewritten.add(next);
                    isChanged |= next != argument;
                }
                return isChanged ? context.getRewriter().replaceConjuncts(call, rewritten) : call;
            } finally {
                rewritten.clear();
                rewrittenDepth = depth;
            }
        }
        final BoundExpression left = compareColumns(call.argumentAt(0), input);
        final BoundExpression right = compareColumns(call.argumentAt(1), input);
        return call.isOr() ? context.getRewriter().newDisjunction(call, left, right)
                : context.bindCall(call.getName(), call.getPosition(), left, right, input);
    }

    private void countOtherReads(Subquery subquery, int count) {
        otherReadCounts.put(subquery, Math.max(otherReadCounts.get(subquery), 0) + count);
    }

    private boolean isAbsorbed(CursorExpression cursor) {
        return absorbed.get(cursor.getSubquery()) > -1;
    }

    /**
     * Whether the groups of the GROUP BY are all complete before the first of them is read. The groups of a SAMPLE BY and
     * of any other GROUP BY by the time of its rows may leave it one by one instead, and need no memory then.
     */
    private boolean isSharedGrouping(AggregatePlan aggregate) {
        if (aggregate.getReaderCount() > 0 || aggregate.getBucketKeyIndex() > -1 || aggregate.getTimestampColumnId() > -1) {
            return false;
        }
        inputTimestampId = aggregate.getChild().getOutput().getTimestampColumnId();
        for (int i = 0, n = aggregate.getGroupingExpressions().size(); i < n && inputTimestampId > -1; i++) {
            if (!aggregate.getGroupingExpressions().getQuick(i).walk(timestampReads)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Joins the rows that the filter reads with the row of each scalar sub-query that it compares with. A condition that
     * reads no such sub-query stays below the join, unless it may fail for a row that a condition before it drops.
     */
    private LogicalPlan joinScalars(FilterPlan filter) throws SqlException {
        context.getRewriter().splitConjuncts(filter.getPredicate(), isAbsorbing, split);
        BoundExpression condition = split.getMatched();
        BoundExpression remainder = split.getRemainder();
        if (condition == null) {
            return filter;
        }
        if (remainder != null && (Fallibility.mayFailOnColumnValue(remainder) || SqlExecutionRequirements.isObservedIncludingSubqueries(remainder))) {
            condition = filter.getPredicate();
            remainder = null;
        }
        final JoinPlan join = context.joinOf(remainder == null ? filter.getChild()
                : planNodes.filters.next().of(filter.getChild(), remainder, filter.getPosition()), filter.getPosition());
        addScalars(join, 1, condition);
        return join;
    }

    /**
     * Joins the row of each scalar sub-query that a step of the join compares with after that step.
     */
    private void joinScalars(JoinPlan join) throws SqlException {
        for (int i = 0; i < join.getOrderedInputs().size(); i++) {
            final JoinInput step = join.getOrderedInputs().getQuick(i);
            final BoundExpression filter = step.getPostJoinFilter();
            if (filter != null && !filter.walk(absorbedReads)) {
                context.getRewriter().splitConjuncts(filter, isAbsorbing, split);
                final boolean isWhole = split.getRemainder() != null
                        && (Fallibility.mayFailOnColumnValue(split.getRemainder()) || SqlExecutionRequirements.isObservedIncludingSubqueries(split.getRemainder()));
                final BoundExpression condition = isWhole ? filter : split.getMatched();
                step.setPostJoinFilter(isWhole ? null : split.getRemainder());
                i = addScalars(join, i + 1, condition);
            }
        }
        // the inputs may have more columns too, those of the sub-queries that they join
        join.addMissingInputColumns();
    }

    /**
     * Another plan of the row of a GROUP BY without keys, which reads the row and computes the projections over it.
     */
    private LogicalPlan readRow(LogicalPlan plan, int position) {
        final LogicalPlan copy;
        if (plan instanceof ProjectPlan project) {
            final ProjectPlan projectCopy = planNodes.projects.next().of(readRow(project.getChild(), position), position);
            for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
                projectCopy.getExpressions().add(context.getRewriter().remapColumns(project.getExpressions().getQuick(i), twinIds));
            }
            copy = projectCopy;
        } else {
            final SharedReadPlan other = plan instanceof SharedReadPlan read ? read : null;
            final LogicalPlan target = other != null ? other.getTarget() : plan;
            target.markSharedProducer();
            final SharedReadPlan read = planNodes.sharedReads.next().of(target, position);
            for (int i = 0, n = plan.getOutput().getColumnCount(); i < n; i++) {
                read.getTargetColumnIds().add(other != null ? other.getTargetColumnIds().getQuick(i) : plan.getOutput().getColumnId(i));
            }
            context.recordSharedSource();
            copy = read;
        }
        final OutputSchema output = plan.getOutput();
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            final int columnId = context.newColumnId();
            copy.getOutput().addColumnAs(output, i, columnId, output.getColumnName(i), true);
            twinIds.put(output.getColumnId(i), columnId);
        }
        return copy;
    }

    /**
     * Has the read of a copy of the plan read the plan.
     */
    private void retarget(SharedReadPlan read, LogicalPlan plan) {
        read.of(plan, read.getPosition());
        for (int i = 0, n = read.getTargetColumnIds().size(); i < n; i++) {
            read.getTargetColumnIds().setQuick(i, matcher.twinOf(read.getTargetColumnIds().getQuick(i)));
        }
    }

    private static boolean isSameRemappedExpression(BoundExpression outer, BoundExpression inner, IntIntHashMap colMap) {
        if (outer.getClass() != inner.getClass() || outer.getDataType() != inner.getDataType()) {
            return false;
        }
        return switch (outer) {
            case ColumnExpression column -> {
                final ColumnExpression other = (ColumnExpression) inner;
                final int mappedId = colMap.get(column.getColumnId());
                yield mappedId >= 0 && mappedId == other.getColumnId() && column.isCast() == other.isCast();
            }
            case ConstantExpression constant -> constant.isSameValue((ConstantExpression) inner);
            case BindVariableExpression variable ->
                    Chars.equals(variable.getName(), ((BindVariableExpression) inner).getName());
            case TypeExpression _ -> true;
            case FunctionExpression call -> {
                final FunctionExpression other = (FunctionExpression) inner;
                if (!LogicalPlans.isSameFunction(call, other) || call.isProjectedOffset() != other.isProjectedOffset()) {
                    yield false;
                }
                for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                    if (!isSameRemappedExpression(call.argumentAt(i), other.argumentAt(i), colMap)) {
                        yield false;
                    }
                }
                yield true;
            }
            case CursorExpression _, OuterColumnExpression _ -> false;
        };
    }

    private boolean factorSharedScalarFilters(LogicalPlan plan) throws SqlException {
        if (reads.get(plan) != null) {
            return false;
        }
        // Visit children in left-to-right post-order (matching rewrite()) so seenScalars records every
        // earlier scalar reference and guarantees producer dominance before factoring any scalar.
        boolean isChanged = false;
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            isChanged |= factorSharedScalarFilters(plan.inputAt(i));
        }
        if (plan instanceof FilterPlan outerFilter && outerFilter.getLimitCount() == null
                && !outerFilter.isMaterialized() && !outerFilter.isNotMaterialized() && !outerFilter.isSharedProducer()
                && LogicalPlans.hasSubquery(outerFilter.getPredicate())) {
            isChanged |= tryFactorFilterAgainstScalars(outerFilter, outerFilter.getPredicate());
            outerFilter.visitReads(seenScalarCollector);
        } else if (plan instanceof JoinPlan join && !join.isNarrowed() && isExtensible(join)) {
            final ObjList<JoinInput> steps = join.getOrderedInputs();
            // Match collectScalars(): start after the last master-null-extension-read step.
            int first = 0;
            for (int i = 1, n = steps.size(); i < n; i++) {
                first = steps.getQuick(i).getJoinType().isMasterNullExtensionRead() ? i : first;
            }
            for (int i = 0; i < first; i++) {
                steps.getQuick(i).visitReads(seenScalarCollector);
            }
            for (int i = first, n = steps.size(); i < n; i++) {
                final JoinInput step = steps.getQuick(i);
                final BoundExpression postFilter = step.getPostJoinFilter();
                if (postFilter != null && LogicalPlans.hasSubquery(postFilter)) {
                    for (int s = 0; s <= i; s++) {
                        final JoinInput src = steps.getQuick(s);
                        if ((s == 0 || src.getJoinType() == JoinKind.INNER)
                                && src.getInput() instanceof FilterPlan srcFilter
                                && srcFilter.getLimitCount() == null
                                && !srcFilter.isMaterialized() && !srcFilter.isNotMaterialized() && !srcFilter.isSharedProducer()
                                && reads.get(srcFilter) == null
                                && !LogicalPlans.hasSubquery(srcFilter.getPredicate())) {
                            isChanged |= tryFactorFilterAgainstScalars(srcFilter, postFilter);
                        }
                    }
                }
                step.visitReads(seenScalarCollector);
            }
            join.visitReads(seenScalarCollector);
        } else {
            plan.visitReads(seenScalarCollector);
        }
        return isChanged;
    }

    private boolean tryFactorFilterAgainstScalars(FilterPlan outerFilter, BoundExpression scalarHolder) throws SqlException {
        if (comparedPlans >= MAX_COMPARED_PLANS
                || outerFilter.getStage() != null && outerFilter.getStage().isRewritten()
                || outerFilter.isNotMaterialized()
                || sharedPlans.contains(outerFilter)
                || reads.get(outerFilter) != null
                || !(outerFilter.getChild() instanceof ScanPlan outerScan)
                || sharedPlans.contains(outerScan)
                || reads.get(outerScan) != null
                || outerScan.getTableToken().isLiveView()
                || outerScan.isUpdate()
                || outerScan.isMaterialized()
                || outerScan.isNotMaterialized()
                || outerScan.isSharedProducer()
                || SqlExecutionRequirements.isObserved(outerFilter.getPredicate())
                || Fallibility.mayFailOnColumnValue(outerFilter.getPredicate())) {
            return false;
        }
        for (int i = 0, n = scalars.size(); i < n; i++) {
            final Subquery sub = scalars.getQuick(i);
            if (otherReadCounts.get(sub) != 0 || factoredScalars.contains(sub) || seenScalars.contains(sub)) {
                continue;
            }
            if (!hasSubqueryReference(scalarHolder, sub)) {
                continue;
            }
            final LogicalPlan subRoot = LogicalPlans.skipProjects(sub.getRoot());
            if (!(subRoot instanceof AggregatePlan subAgg)
                    || !subAgg.isSingleGroup()
                    || LogicalPlans.isChildTimestampRequired(subAgg, subAgg.getChild(), false)) {
                continue;
            }
            LogicalPlan innerCur = subAgg.getChild();
            while (innerCur instanceof ProjectPlan project) {
                if (project.hasTimestampDeclaration() || project.isMaterialized() || project.isSharedProducer()) {
                    innerCur = null;
                    break;
                }
                innerCur = project.getChild();
            }
            if (!(innerCur instanceof FilterPlan innerFilter)
                    || innerFilter.getLimitCount() != null
                    || innerFilter.isMaterialized()
                    || innerFilter.isNotMaterialized()
                    || innerFilter.isSharedProducer()
                    || sharedPlans.contains(innerFilter)
                    || reads.get(innerFilter) != null
                    || LogicalPlans.hasSubquery(innerFilter.getPredicate())
                    || SqlExecutionRequirements.isObserved(innerFilter.getPredicate())
                    || Fallibility.mayFailOnColumnValue(innerFilter.getPredicate())
                    || !(innerFilter.getChild() instanceof ScanPlan innerScan)
                    || sharedPlans.contains(innerScan)
                    || reads.get(innerScan) != null
                    || innerScan.isMaterialized()
                    || innerScan.isNotMaterialized()
                    || innerScan.isSharedProducer()
                    || innerScan.getTableToken().getTableId() != outerScan.getTableToken().getTableId()
                    || innerScan.getTableToken().isLiveView()
                    || innerScan.isUpdate()) {
                continue;
            }
            if (factorCommonScanConjuncts(outerFilter, outerScan, innerFilter, innerScan, sub, i)) {
                factoredScalars.add(sub);
                seenScalars.add(sub);
                return true;
            }
        }
        return false;
    }

    private int collectSignature(LogicalPlan plan) {
        int signature = plan instanceof ScanPlan scan ? scan.getTableToken().getTableId() : 0;
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            signature = 31 * signature + collectSignature(plan.inputAt(i));
        }
        if (!(plan instanceof ProjectPlan)) {
            signature = 31 * signature + plan.getClass().getName().hashCode();
        }
        return signature;
    }

    private boolean hasSubqueryReference(BoundExpression expr, Subquery target) {
        searchedSubquery = target;
        try {
            return !expr.walk(subqueryFinder);
        } finally {
            searchedSubquery = null;
        }
    }

    private boolean factorCommonScanConjuncts(
            FilterPlan outerFilter,
            ScanPlan outerScan,
            FilterPlan innerFilter,
            ScanPlan innerScan,
            Subquery sub,
            int scalarIndex
    ) throws SqlException {
        factorScanColMap.clear();
        final OutputSchema outerOut = outerScan.getOutput();
        final OutputSchema innerOut = innerScan.getOutput();
        for (int i = 0, n = outerOut.getColumnCount(); i < n; i++) {
            final int innerIdx = innerOut.getColumnIndexQuiet(outerOut.getColumnName(i));
            if (innerIdx >= 0 && innerOut.getColumnType(innerIdx) == outerOut.getColumnType(i)) {
                factorScanColMap.put(outerOut.getColumnId(i), innerOut.getColumnId(innerIdx));
            }
        }
        factorOuterConjuncts.clear();
        factorInnerConjuncts.clear();
        factorOuterCommon.clear();
        factorOuterRemainder.clear();
        factorInnerCommon.clear();
        factorInnerRemainder.clear();
        LogicalPlans.collectConjuncts(outerFilter.getPredicate(), factorOuterConjuncts);
        LogicalPlans.collectConjuncts(innerFilter.getPredicate(), factorInnerConjuncts);
        final int innerCount = factorInnerConjuncts.size();
        for (int i = 0; i < innerCount; i++) {
            factorInnerRemainder.add(factorInnerConjuncts.getQuick(i));
        }
        for (int i = 0, n = factorOuterConjuncts.size(); i < n; i++) {
            final BoundExpression outerConj = factorOuterConjuncts.getQuick(i);
            if (LogicalPlans.hasSubquery(outerConj) || LogicalPlans.isUnstableWithinExecution(outerConj)
                    || SqlExecutionRequirements.isObserved(outerConj) || Fallibility.mayFailOnColumnValue(outerConj)) {
                factorOuterRemainder.add(outerConj);
                continue;
            }
            int matchedIdx = -1;
            for (int k = 0, m = factorInnerRemainder.size(); k < m; k++) {
                final BoundExpression innerConj = factorInnerRemainder.getQuick(k);
                if (innerConj != null && isSameRemappedExpression(outerConj, innerConj, factorScanColMap)) {
                    matchedIdx = k;
                    break;
                }
            }
            if (matchedIdx >= 0) {
                factorOuterCommon.add(outerConj);
                factorInnerCommon.add(factorInnerRemainder.getQuick(matchedIdx));
                factorInnerRemainder.setQuick(matchedIdx, null);
            } else {
                factorOuterRemainder.add(outerConj);
            }
        }
        if (factorOuterCommon.size() == 0) {
            return false;
        }
        // Only split when at least one side has extra conjuncts beyond the shared filter
        // (if both filters are already completely identical, PlanMatcher shares them directly).
        int innerRemCount = 0;
        for (int k = 0, m = factorInnerRemainder.size(); k < m; k++) {
            if (factorInnerRemainder.getQuick(k) != null) {
                innerRemCount++;
            }
        }
        if (factorOuterRemainder.size() == 0 && innerRemCount == 0) {
            return false;
        }
        // If outerFilter would be split in-place while already registered in candidates, skip to keep candidate metadata consistent.
        final int existingOuterIdx = candidateIndexes.get(outerFilter);
        if (factorOuterRemainder.size() > 0 && existingOuterIdx >= 0) {
            return false;
        }
        // Build candidate shared filters first without mutating outerFilter or sub.getRoot().
        final int outerPos = outerFilter.getPosition();
        final FilterPlan sharedOuter;
        if (factorOuterRemainder.size() > 0) {
            final BoundExpression commonOuterPred = combineConjunctList(factorOuterCommon, outerPos);
            sharedOuter = planNodes.filters.next().of(outerScan, commonOuterPred, outerPos);
            sharedOuter.deriveOutput();
        } else {
            sharedOuter = outerFilter;
        }
        final int innerPos = innerFilter.getPosition();
        final FilterPlan sharedInner;
        if (innerRemCount > 0) {
            final BoundExpression commonInnerPred = combineConjunctList(factorInnerCommon, innerPos);
            sharedInner = planNodes.filters.next().of(innerScan, commonInnerPred, innerPos);
            sharedInner.deriveOutput();
        } else {
            sharedInner = innerFilter;
        }
        // Verify every share() precondition BEFORE mutating outerFilter or sub.getRoot().
        matcher.clear();
        if (!matcher.isSame(sharedOuter, sharedInner, false)) {
            return false;
        }
        final OutputSchema sharedOuterOut = sharedOuter.getOutput();
        final OutputSchema sharedInnerOut = sharedInner.getOutput();
        for (int i = 0, n = sharedInnerOut.getColumnCount(); i < n; i++) {
            final int targetId = matcher.twinOf(sharedInnerOut.getColumnId(i));
            final int idx = targetId < 0 ? -1 : sharedOuterOut.getColumnIndexById(targetId);
            if (idx < 0 || sharedOuterOut.getColumnType(idx) != sharedInnerOut.getColumnType(i)) {
                return false;
            }
        }
        if (sharedReads.size() > 0) {
            searchedPlan = sharedInner;
            if (!sharedInner.walkTopDown(sharedPlanSearch)) {
                return false;
            }
            if (sharedPlans.contains(sharedInner)) {
                return false;
            }
        }
        // All share() preconditions passed: mutate outerFilter and sub.getRoot(), then share immediately.
        if (factorOuterRemainder.size() > 0) {
            final BoundExpression remOuterPred = combineConjunctList(factorOuterRemainder, outerPos);
            if (outerFilter.getStage() != null) {
                sharedOuter.setStage(outerFilter.getStage());
            }
            outerFilter.of(sharedOuter, remOuterPred, outerPos);
        }
        if (innerRemCount > 0) {
            sub.getRoot().walkTopDown(rewritable);
            BoundExpression remInnerPred = null;
            for (int k = 0, m = factorInnerRemainder.size(); k < m; k++) {
                final BoundExpression rem = factorInnerRemainder.getQuick(k);
                if (rem != null) {
                    remInnerPred = context.getRewriter().combineConjunction(remInnerPred, rem, innerPos);
                }
            }
            if (innerFilter.getStage() != null) {
                sharedInner.setStage(innerFilter.getStage());
            }
            innerFilter.of(sharedInner, remInnerPred, innerPos);
        }
        int outerCandIdx = sharedOuter == outerFilter ? existingOuterIdx : candidateIndexes.get(sharedOuter);
        if (outerCandIdx < 0) {
            outerCandIdx = candidates.size();
            final int sig = collectSignature(sharedOuter);
            candidates.add(sharedOuter);
            candidateIndexes.put(sharedOuter, outerCandIdx);
            canReplace.add(false);
            ends.add(outerCandIdx + 1);
            owners.add(0);
            previous.add(latest.get(sig));
            signatures.add(sig);
            latest.put(sig, outerCandIdx);
        }
        final int innerCandIdx = candidates.size();
        final int innerSig = collectSignature(sharedInner);
        candidates.add(sharedInner);
        candidateIndexes.put(sharedInner, innerCandIdx);
        canReplace.add(true);
        ends.add(innerCandIdx + 1);
        owners.add(scalarIndex + 1);
        previous.add(-1);
        signatures.add(innerSig);
        comparedPlans++;
        return share(outerCandIdx, innerCandIdx);
    }

    private BoundExpression combineConjunctList(ObjList<BoundExpression> list, int position) throws SqlException {
        BoundExpression result = null;
        for (int i = 0, n = list.size(); i < n; i++) {
            result = context.getRewriter().combineConjunction(result, list.getQuick(i), position);
        }
        return result;
    }

    /**
     * Replaces the copies of the shared plans below the plan with reads, and joins the scalar sub-queries that hold some
     * of them. {@code isSelected}: the consumer of the plan selects the columns that it reads, so the plan may return
     * more of them, after its own.
     */
    private LogicalPlan rewrite(LogicalPlan plan, boolean isSelected) throws SqlException {
        final SharedReadPlan read = reads.get(plan);
        if (read != null) {
            return read;
        }
        final int columnCount = plan.getOutput().getColumnCount();
        final boolean isInputSelected = switch (plan) {
            case AggregatePlan _, ProjectPlan _ -> true;
            case JoinPlan join -> !join.isNarrowed() && isExtensible(join);
            case FilterPlan _, LimitPlan _, SortPlan _ -> isSelected;
            default -> false;
        };
        boolean isInputChanged = false;
        for (int i = 0, n = plan.inputCount(); i < n; i++) {
            final LogicalPlan input = plan.inputAt(i);
            final int inputColumnCount = input.getOutput().getColumnCount();
            final LogicalPlan rewritten = rewrite(input, isInputSelected);
            if (rewritten != input) {
                plan.replaceInput(i, rewritten);
            }
            isInputChanged |= rewritten != input || rewritten.getOutput().getColumnCount() != inputColumnCount;
        }
        if (isInputChanged && plan instanceof ForwardingPlan forwarding) {
            forwarding.deriveOutput();
        }
        LogicalPlan rewritten = plan;
        if (plan instanceof FilterPlan filter && filter.getLimitCount() == null) {
            rewritten = joinScalars(filter);
        } else if (plan instanceof JoinPlan join && !join.isNarrowed() && isExtensible(join)) {
            // a join in a sub-query, which was optimised itself, keeps the columns that column pruning left it
            joinScalars(join);
        }
        return isSelected ? rewritten : context.withoutAddedColumns(rewritten, columnCount);
    }

    /**
     * The plan of the row of the sub-query for one more join: the first join computes the row, the other ones read it.
     */
    private LogicalPlan scalarRow(Subquery subquery, int position) throws SqlException {
        LogicalPlan row = joinedRows.get(subquery);
        if (row != null) {
            twinIds.clear();
            return readRow(row, position);
        }
        subquery.getRoot().walkTopDown(rewritable);
        row = rewrite(subquery.getRoot(), true);
        joinedRows.put(subquery, row);
        return row;
    }

    /**
     * Has a read of the candidate {@code shared} replace the candidate {@code other}, if both compute the same rows.
     */
    private boolean share(int shared, int other) {
        final LogicalPlan plan = candidates.getQuick(shared);
        final LogicalPlan copy = candidates.getQuick(other);
        final boolean isVolatileAllowed = plan.isMaterialized() && copy.isMaterialized()
                && plan.getMaterializedCteId() > 0
                && plan.getMaterializedCteId() == copy.getMaterializedCteId();
        matcher.clear();
        if (!matcher.isSame(plan, copy, isVolatileAllowed)) {
            return false;
        }
        final OutputSchema input = plan.getOutput();
        final OutputSchema copyOutput = copy.getOutput();
        targetIds.clear();
        for (int i = 0, n = copyOutput.getColumnCount(); i < n; i++) {
            final int targetId = matcher.twinOf(copyOutput.getColumnId(i));
            final int index = targetId < 0 ? -1 : input.getColumnIndexById(targetId);
            if (index < 0 || input.getColumnType(index) != copyOutput.getColumnType(i)) {
                return false;
            }
            targetIds.add(targetId);
        }
        if (sharedReads.size() > 0) {
            // a read outside of the copy would lose the plan that it reads
            searchedPlan = copy;
            if (!copy.walkTopDown(sharedPlanSearch)) {
                return false;
            }
            if (sharedPlans.contains(copy)) {
                // SourceReadPlan and DomainReadPlan bind to specific JoinInput/domain producers and cannot be retargeted
                for (int i = 0, n = sharedReads.size(); i < n; i++) {
                    final ReadPlan existing = sharedReads.getQuick(i);
                    if (existing.getTarget() == copy && !(existing instanceof SharedReadPlan)) {
                        return false;
                    }
                }
                for (int i = 0, n = sharedReads.size(); i < n; i++) {
                    final ReadPlan existing = sharedReads.getQuick(i);
                    if (existing.getTarget() == copy) {
                        retarget((SharedReadPlan) existing, plan);
                    }
                }
                sharedPlans.remove(copy);
                sharedPlans.add(plan);
            }
        }
        final SharedReadPlan read = planNodes.sharedReads.next().of(plan, copy.getPosition());
        final OutputSchema output = read.getOutput();
        output.copyFrom(copyOutput);
        output.setTimestampIndex(-1);
        read.getTargetColumnIds().addAll(targetIds);
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            output.setSymbolTableStatic(i, input.isSymbolTableStatic(input.getColumnIndexById(targetIds.getQuick(i))));
        }
        context.uniqueReadNames(read);
        matcher.replaceOthers();
        context.recordSharedSource();
        plan.markSharedProducer();
        reads.put(copy, read);
        sharedPlans.add(plan);
        sharedReads.add(read);
        absorb(owners.getQuick(shared));
        absorb(owners.getQuick(other));
        return true;
    }

    /**
     * Compares each candidate from {@code from} onward with those before it that have its signature. A copy takes the
     * plans in it along.
     */
    private void shareCandidates(int from) {
        for (int i = from, n = candidates.size(); i < n; ) {
            final int signature = signatures.getQuick(i);
            final int owner = owners.getQuick(i);
            boolean isReplaced = false;
            if (canReplace.get(i)) {
                for (int k = latest.get(signature); k > -1 && !isReplaced && comparedPlans < MAX_COMPARED_PLANS; k = previous.getQuick(k)) {
                    // a candidate cannot read an ancestor of itself, and the plans of one sub-query met when it was optimised itself
                    if (i >= ends.getQuick(k) && (owner == 0 || owners.getQuick(k) != owner)) {
                        comparedPlans++;
                        isReplaced = share(k, i);
                    }
                }
            }
            if (isReplaced) {
                i = ends.getQuick(i);
            } else {
                previous.setQuick(i, latest.get(signature));
                latest.put(signature, i);
                i++;
            }
        }
    }
}
