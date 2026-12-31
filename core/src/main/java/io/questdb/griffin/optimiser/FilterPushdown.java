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
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SymbolKeyExtractor;
import io.questdb.griffin.engine.functions.bool.GuardedFilterFunctionFactory;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BindVariableExpression;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter.ConjunctSplit;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter.ConjunctTest;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FillPlan;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinNullExtension;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LatestByPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.griffin.plan.logical.PlanToFactoryRules;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortDirection;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.TypeExpression;
import io.questdb.griffin.plan.logical.UnaryPlan;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.griffin.plan.logical.WindowSpec;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.datetime.microtime.Micros;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.function.IntPredicate;

/**
 * Pushes join filters into join inputs and filters down the plan, derives transitive filters over
 * equi-join keys and narrows decorrelation domains with their master's filters. A filter of one consumer stays above a
 * decorrelation domain other consumers read, see {@link AggregatePlan#getReaderCount()}.
 */
final class FilterPushdown implements OptimiserPass {
    private static final int NO_POSITION = -1;
    private static final int NULL_REJECTION_UNDECIDED = -1;
    private static final int OFFSET_LEAVES = 3;
    private static final ConjunctTest FALLIBLE_CONJUNCTS = Fallibility::mayFailOnColumnValue;
    private static final ConjunctTest INFALLIBLE_CONJUNCTS = conjunct -> !Fallibility.mayFailOnColumnValue(conjunct);
    private static final ConjunctTest ORDER_INDEPENDENT_CONJUNCTS = LogicalPlans::isOrderIndependent;
    private static final int OTHER_LEAVES = 4;
    private static final int PLAIN_LEAVES = 2;
    private static final int RUNTIME_LEAVES = 1;
    private static final int STATIC_LEAVES = 0;
    private static final int UNKNOWN_POSITION = -2;
    private final AggregateInputOrder aggregateInputOrder;
    private final BranchPrecisionRewrite branchPrecision;
    private final IntIntHashMap columnMap;
    // the root of each equivalence class of key columns to the index of its fact in equivalentFacts
    private final IntIntHashMap classFacts = new IntIntHashMap();
    private final ConjunctSplit conjunctSplit = new ConjunctSplit();
    private final OptimiserContext context;
    // the key columns that hold a fact or take a derived filter, see planEquivalentFilters()
    private final IntIntHashMap equivalentColumns = new IntIntHashMap();
    private final ObjList<BoundExpression> equivalentFacts = new ObjList<>();
    private final ObjList<BoundExpression> equivalentTargetFacts = new ObjList<>();
    private final IntList equivalentTargetIds = new IntList();
    private final ObjList<JoinInput> equivalentTargets = new ObjList<>();
    private final ObjectPool<FilterPlan> filters;
    // the conjuncts under the guard of a guarded filter a split reads, and where each goes, see splitGuardedConjunctions()
    private final IntList guardedConjunctTargets = new IntList();
    private final ObjList<BoundExpression> guardedConjuncts = new ObjList<>();
    // the index in guardedParts of the part of a split guarded filter that goes to each place; no place is the empty key
    private final IntIntHashMap guardedPartIndexes = new IntIntHashMap(8, 0.5, Integer.MIN_VALUE);
    // the conjunction of the conjuncts under the guard that go to each place, in the order of their first conjuncts
    private final ObjList<BoundExpression> guardedParts = new ObjList<>();
    private final ConjunctTarget hoistTargets = this::hoistTarget;
    private final IntList joinConjunctTargets;
    // the union-find parents of the key columns of a join, see keyClassRoot()
    private final IntIntHashMap keyClasses = new IntIntHashMap();
    private final ConjunctTest keyConjuncts;
    private final NullRowEvaluator nullRowEvaluator;
    private final ObjList<BoundExpression> tmpExpressions;
    private final IntList transitiveFactNullRejections;
    private final IntList transitiveFactOrigins;
    // the index in transitiveFacts of the fact on each column, see collectTransitiveFacts()
    private final IntIntHashMap transitiveFactIndexes = new IntIntHashMap();
    private final ObjList<BoundExpression> transitiveFacts;
    private final ConjunctTarget joinInputTargets = conjunct -> singleSourceTarget(conjunct, this.splitJoin, this.splitLastInput, this.isSplitFallibleKept);
    private final ConjunctTarget setTargets = conjunct -> isSetConjunctPushable(conjunct) ? 0 : -1;
    // the conjuncts of the conjunction splitGuardedConjunctions() rewrites
    private final ObjList<BoundExpression> splitConjuncts = new ObjList<>();
    private final ConjunctTarget substitutionTargets = this::keySubstitutionPosition;
    private final ConjunctTarget testTargets = conjunct -> this.splitTest.test(conjunct) ? 0 : -1;
    private final ConjunctTest unhoistedJoinConjuncts = conjunct -> !hoistEarlierJoinConjunct(conjunct);
    private final ConjunctTest unkeyedStepConjuncts = conjunct -> !keyStepOnConjunct(conjunct);
    private final ConjunctTest unpushedSetConjuncts = conjunct -> !pushSetConjunct(conjunct);
    private ProjectPlan conjunctScope;
    private final ConjunctTest computedProjectionConjuncts = conjunct -> isComputedProjectionPushable(conjunct, conjunctScope);
    private final ConjunctTest projectionConjuncts = conjunct -> canPushThroughProjection(conjunct, conjunctScope);
    private ProjectPlan inAllPushdownProject;
    private OutputSchema inAllTargetOutput;
    private final BoundExpressionRewriter.ColumnIdPredicate computedProjectionColumnIds = id -> isComputedProjectionColumnPushable(inAllPushdownProject, id);
    private final BoundExpressionRewriter.ColumnIdPredicate mappedColumnIds;
    private final BoundExpressionRewriter.ColumnIdPredicate projectionColumnIds = id -> isProjectionColumnPushable(inAllPushdownProject, id);
    private final BoundExpressionRewriter.ColumnIdPredicate targetOutputColumnIds = id -> inAllTargetOutput.getColumnIndexById(id) >= 0;
    private JoinPlan hoistJoin;
    private int hoistPosition;
    private boolean isHoistFallibleKept;
    private boolean isLatestKeyScope;
    private boolean isSplitFallibleKept;
    private int joinConjunctIndex;
    private JoinPlan keyedJoin;
    private int keyedPosition;
    private LogicalPlan latestKeyLimit;
    private SortPlan latestKeySort;
    private SetOperationPlan pushedSetOperation;
    private int pushedSetTimestampIndex;
    private int selectedJoinSource;
    private JoinPlan splitJoin;
    private int splitLastInput;
    private ConjunctTest splitTest;
    private final ConjunctTest selectedJoinConjuncts = this::isSelectedJoinConjunct;
    private final PlanRewriter inputFilterPushdown = this::pushDownFilters0;
    private final PlanRewriter joinFilters = this::pushJoinFilters;
    private int singleColumnId;
    private JoinPlan substitutedJoin;
    private int substitutedPosition;
    private final ConjunctTest unsubstitutedJoinConjuncts = conjunct -> !pushKeySubstitutedConjunct(conjunct);
    private final ExpressionVisitor singleColumnReads = expression -> {
        if (expression instanceof ColumnExpression column) {
            if (singleColumnId >= 0 && singleColumnId != column.getColumnId()) {
                singleColumnId = -2;
                return TreeWalk.STOP;
            }
            singleColumnId = column.getColumnId();
        }
        return TreeWalk.CONTINUE;
    };
    // the join steps the derivations of transitive filters read, see firstDerivedFilterStep()
    private long transitiveJoinStepCount;
    private JoinPlan walkedJoin;
    private int walkedJoinOrdinal;
    private final ExpressionVisitor joinSourceFinder = expression -> {
        if (expression instanceof ColumnExpression column) {
            final int source = LogicalPlans.joinColumnSource(walkedJoin, column.getColumnId());
            if (walkedJoinOrdinal >= 0 && source >= 0 && source != walkedJoinOrdinal) {
                walkedJoinOrdinal = -2;
                return TreeWalk.STOP;
            }
            if (source >= 0) {
                walkedJoinOrdinal = source;
            }
        }
        return TreeWalk.CONTINUE;
    };
    private final ExpressionVisitor latestJoinPositionFinder = expression -> {
        if (expression instanceof ColumnExpression column) {
            final int source = LogicalPlans.findJoinColumnSource(walkedJoin, column.getColumnId());
            if (source < 0) {
                walkedJoinOrdinal = Integer.MAX_VALUE;
                return TreeWalk.STOP;
            }
            walkedJoinOrdinal = Math.max(walkedJoinOrdinal, walkedJoin.getOrderedInputs().indexOf(walkedJoin.getInputs().getQuick(source)));
            return TreeWalk.CONTINUE;
        }
        if (!(expression instanceof FunctionExpression) && !(expression instanceof ConstantExpression)) {
            walkedJoinOrdinal = Integer.MAX_VALUE;
            return TreeWalk.STOP;
        }
        return TreeWalk.CONTINUE;
    };
    private boolean isMasterNulled;
    private int firstMasterPosition;
    private int firstReadPosition;
    private int lastMasterPosition;
    private int lastReadPosition;
    /**
     * Collects the first and the last ordered position of the join inputs an expression reads, and those of the same
     * inputs as masters, see {@link #masterPosition}; {@link #UNKNOWN_POSITION} for a column of no input.
     */
    private final ExpressionVisitor joinPositionReads = expression -> {
        if (expression instanceof ColumnExpression column) {
            final int source = LogicalPlans.findJoinColumnSource(walkedJoin, column.getColumnId());
            if (source < 0) {
                firstReadPosition = UNKNOWN_POSITION;
                return TreeWalk.STOP;
            }
            final int position = walkedJoin.getOrderedInputs().indexOf(walkedJoin.getInputs().getQuick(source));
            final int masterPosition = masterPosition(walkedJoin.getOrderedInputs(), position);
            firstReadPosition = firstReadPosition == NO_POSITION ? position : Math.min(firstReadPosition, position);
            lastReadPosition = Math.max(lastReadPosition, position);
            firstMasterPosition = firstMasterPosition == NO_POSITION ? masterPosition : Math.min(firstMasterPosition, masterPosition);
            lastMasterPosition = Math.max(lastMasterPosition, masterPosition);
        }
        return TreeWalk.CONTINUE;
    };
    private int firstReadSource;
    private int lastReadSource;
    /**
     * Collects the first and the last written index of the join inputs an expression reads, see
     * {@link JoinPlan#getInputs}; {@link #UNKNOWN_POSITION} for a column of no input.
     */
    private final ExpressionVisitor joinSourceReads = expression -> {
        if (expression instanceof ColumnExpression column) {
            final int source = LogicalPlans.findJoinColumnSource(walkedJoin, column.getColumnId());
            if (source < 0) {
                firstReadSource = UNKNOWN_POSITION;
                return TreeWalk.STOP;
            }
            firstReadSource = firstReadSource == NO_POSITION ? source : Math.min(firstReadSource, source);
            lastReadSource = Math.max(lastReadSource, source);
        }
        return TreeWalk.CONTINUE;
    };
    private int nullingPosition;
    /**
     * Accepts the columns the outer step at {@link #nullingPosition} NULL-extends together: those of its master when
     * {@link #isMasterNulled}, and those of its own input otherwise.
     */
    private final IntPredicate nullExtendedColumns = columnId -> {
        final ObjList<JoinInput> ordered = walkedJoin.getOrderedInputs();
        final int position = ordered.indexOf(walkedJoin.getInputs().getQuick(LogicalPlans.joinColumnSource(walkedJoin, columnId)));
        return isMasterNulled ? masterPosition(ordered, position) < nullingPosition : position == nullingPosition;
    };
    private JoinInput unqualifiedStep;
    private final ExpressionVisitor keyUnqualifier = expression -> {
        if (expression instanceof ColumnExpression column) {
            final ObjList<JoinKey> keys = unqualifiedStep.getKeys();
            for (int i = 0, n = keys.size(); i < n; i++) {
                if (keys.getQuick(i).getSlaveColumnId() == column.getColumnId()) {
                    keys.getQuick(i).unqualifySlaveName();
                }
            }
        }
        return TreeWalk.CONTINUE;
    };

    FilterPushdown(
            OptimiserContext context,
            AggregateInputOrder aggregateInputOrder,
            NullRowEvaluator nullRowEvaluator,
            ObjList<BoundExpression> tmpExpressions,
            ObjectPool<FilterPlan> filters,
            IntIntHashMap columnMap,
            IntList joinConjunctTargets,
            IntList transitiveFactOrigins,
            IntList transitiveFactNullRejections,
            ObjList<BoundExpression> transitiveFacts
    ) {
        this.context = context;
        this.aggregateInputOrder = aggregateInputOrder;
        this.nullRowEvaluator = nullRowEvaluator;
        this.tmpExpressions = tmpExpressions;
        this.filters = filters;
        this.columnMap = columnMap;
        this.keyConjuncts = conjunct -> LogicalPlans.readsOnly(conjunct, columnMap);
        this.mappedColumnIds = id -> columnMap.get(id) >= 0;
        this.joinConjunctTargets = joinConjunctTargets;
        this.transitiveFactOrigins = transitiveFactOrigins;
        this.transitiveFactNullRejections = transitiveFactNullRejections;
        this.transitiveFacts = transitiveFacts;
        this.branchPrecision = new BranchPrecisionRewrite(context);
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        plan.rewriteBottomUp(joinFilters);
        // Pushdown and pruning read the ordered-branch marks when they drop an aggregate's input order.
        aggregateInputOrder.markOrderedBranchAggregates(plan);
        return pushDownFilters(plan);
    }

    @Override
    public void clear() {
        conjunctScope = null;
        conjunctSplit.clear();
        guardedConjuncts.clear();
        guardedConjunctTargets.clear();
        guardedPartIndexes.clear();
        guardedParts.clear();
        inAllPushdownProject = null;
        inAllTargetOutput = null;
        splitConjuncts.clear();
        splitJoin = null;
        splitTest = null;
        hoistJoin = null;
        isLatestKeyScope = false;
        keyedJoin = null;
        latestKeyLimit = null;
        latestKeySort = null;
        pushedSetOperation = null;
        substitutedJoin = null;
        classFacts.clear();
        equivalentColumns.clear();
        equivalentFacts.clear();
        equivalentTargetFacts.clear();
        equivalentTargetIds.clear();
        equivalentTargets.clear();
        keyClasses.clear();
        transitiveFactIndexes.clear();
        transitiveJoinStepCount = 0;
        unqualifiedStep = null;
        walkedJoin = null;
    }

    @Override
    public String getName() {
        return "filter placement";
    }

    @TestOnly
    long getTransitiveJoinStepCount() {
        return transitiveJoinStepCount;
    }

    /**
     * Places a filter a later pass puts over a placed plan into the plan, such as one over a copy of the source
     * {@link SourceReadInlining} reads in place of a source read; returns what replaces the filter.
     */
    LogicalPlan pushIntoInput(FilterPlan filter) throws SqlException {
        return pushDownScopedFilter(filter);
    }

    /**
     * Reduces the steps of the join whose NULL-extended rows {@code filter}, the predicate of a filter over the join, or
     * a later step of the join drops, see {@link #reduceSteps}, and moves no filter.
     */
    void reduceOuterJoins(JoinPlan join, @Nullable BoundExpression filter) throws SqlException {
        final int firstReducible = firstReducibleStep(join);
        if (firstReducible > -1) {
            if (filter != null) {
                reduceSteps(join, filter, join.getOrderedInputs().size() - 1, firstReducible);
            }
            reduceFilteredSteps(join, firstReducible);
        }
    }

    private static boolean canPushThroughProjection(BoundExpression expression, ProjectPlan project) {
        if (expression instanceof ColumnExpression column) {
            if (ColumnType.isTimestamp(column.getDataType())) {
                final int index = project.getOutput().getColumnIndexById(column.getColumnId());
                assert index >= 0;
                return ((ColumnExpression) project.getExpressions().getQuick(index)).isDirectReference();
            }
        } else if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (!canPushThroughProjection(call.argumentAt(i), project)) {
                    return false;
                }
            }
        }
        return true;
    }

    private static int factColumnId(BoundExpression fact) {
        final ColumnExpression column = transitiveFilterColumn(fact);
        assert column != null;
        return column.getColumnId();
    }

    private static boolean hasInputTimestamp(ProjectPlan project) {
        final int timestampId = project.getChild().getOutput().getTimestampColumnId();
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            if (project.getExpressions().getQuick(i) instanceof ColumnExpression column
                    && column.getColumnId() == timestampId) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the expression, or any call a constant folds from, has a NULL literal argument.
     */
    private static boolean hasNullLiteral(BoundExpression expression) {
        return !expression.walk(FilterPushdown::nullLiteral);
    }

    /**
     * Whether a step of the join keeps a filter whose value may differ between the evaluations of a row.
     */
    private static boolean hasUnstableStepFilter(JoinPlan join) {
        final ObjList<JoinInput> steps = join.getOrderedInputs();
        for (int i = 1, n = steps.size(); i < n; i++) {
            final BoundExpression filter = steps.getQuick(i).getPostJoinFilter();
            if (filter != null && isUnstable(filter)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isColumnValueComparison(BoundExpression predicate) {
        if (!(predicate instanceof FunctionExpression call) || !call.isEquality()) {
            return false;
        }
        final ColumnExpression column = transitiveFilterColumn(predicate);
        return column != null && !LogicalPlans.readsColumn(call.argumentAt(call.argumentAt(0) == column ? 1 : 0));
    }

    private static boolean isComputedProjectionColumnPushable(ProjectPlan project, int columnId) {
        final OutputSchema output = project.getOutput();
        final int index = output.getColumnIndexById(columnId);
        if (index < 0) {
            return false;
        }
        final BoundExpression projected = project.getExpressions().getQuick(index);
        if (projected instanceof ColumnExpression reference) {
            return project.getChild().getOutput().getColumnIndexById(reference.getColumnId()) >= 0
                    && (!ColumnType.isTimestamp(output.getColumnType(index)) || reference.isDirectReference());
        }
        final ColumnExpression shifted = LogicalPlans.timestampOffsetColumn(projected, project.getChild().getOutput().getTimestampColumnId());
        return shifted != null && shifted.isDirectReference() && !hasInputTimestamp(project);
    }

    private static boolean isProjectionColumnPushable(ProjectPlan project, int columnId) {
        final OutputSchema output = project.getOutput();
        final int index = output.getColumnIndexById(columnId);
        if (index < 0) {
            return false;
        }
        return !ColumnType.isTimestamp(output.getColumnType(index))
                || ((ColumnExpression) project.getExpressions().getQuick(index)).isDirectReference();
    }

    /**
     * Whether the conjunct reads only plain projected columns and projected timestamp offsets of direct column
     * references (see {@link LogicalPlans#timestampOffsetColumn}). A conjunct over an offset compares it with constants
     * only, so interval extraction inverts the offset where the column reaches a scan as its designated timestamp.
     */
    private static boolean isComputedProjectionPushable(BoundExpression conjunct, ProjectPlan project) {
        final int leaves = projectedLeaves(conjunct, project);
        return LogicalPlans.isOrderIndependent(conjunct) && leaves != OTHER_LEAVES
                && (leaves != OFFSET_LEAVES || !hasInputTimestamp(project));
    }

    private static boolean isLatestKeyParameter(BoundExpression expression, int keyId, ScanPlan scan) {
        if (!(expression instanceof FunctionExpression call) || !call.isEquality()
                || scan.getIndexedColumnIds().indexOf(keyId, 0, scan.getIndexedColumnIds().size()) >= 0) {
            return false;
        }
        final BoundExpression value = LogicalPlans.isKeyColumn(call.argumentAt(0), keyId) ? call.argumentAt(1)
                : LogicalPlans.isKeyColumn(call.argumentAt(1), keyId) ? call.argumentAt(0) : null;
        return value instanceof BindVariableExpression parameter && parameter.isPredefined()
                && (value.getDataType() == ColumnType.STRING || value.getDataType() == ColumnType.VARCHAR);
    }

    private static boolean isLatestKeyResidual(BoundExpression expression) {
        if (!(expression instanceof FunctionExpression call)) {
            return false;
        }
        if (call.isNot()) {
            return isLatestKeyResidual(call.argumentAt(0));
        }
        if (call.getArgumentCount() != 2 || call.getComparisonOperator() == null) {
            return false;
        }
        final BoundExpression left = call.argumentAt(0);
        final BoundExpression right = call.argumentAt(1);
        return left instanceof ColumnExpression l && l.isDirectReference() && right instanceof ConstantExpression rc && rc.isLiteral()
                || right instanceof ColumnExpression r && r.isDirectReference() && left instanceof ConstantExpression lc && lc.isLiteral();
    }

    private static boolean isLatestKeySelector(BoundExpression expression, int keyId) {
        if (!(expression instanceof FunctionExpression call)) {
            return false;
        }
        if (call.isMembershipTest()) {
            if (call.getArgumentCount() < 2 || !LogicalPlans.isKeyColumn(call.argumentAt(0), keyId)) {
                return false;
            }
            for (int i = 1, n = call.getArgumentCount(); i < n; i++) {
                if (!SymbolKeyExtractor.isKeyConstant(call.argumentAt(i))) {
                    return false;
                }
            }
            return true;
        }
        return LogicalPlans.isKeyEqualityOr(call, keyId);
    }

    private static boolean isSetBranchSelectionBarrier(LogicalPlan plan) {
        return switch (plan) {
            case LimitPlan _, LatestByPlan _, WindowPlan _ -> true;
            case FilterPlan _, ProjectPlan _, SortPlan _ -> isSetBranchSelectionBarrier(plan.inputAt(0));
            default -> false;
        };
    }

    private static boolean isPartitionKeyOfEverySpec(ObjList<WindowSpec> specs, int columnId) {
        for (int i = 1, n = specs.size(); i < n; i++) {
            final ObjList<BoundExpression> keys = specs.getQuick(i).getPartitionBy();
            boolean isKey = false;
            for (int k = 0, m = keys.size(); k < m && !isKey; k++) {
                isKey = keys.getQuick(k) instanceof ColumnExpression column && column.isDirectReference() && column.getColumnId() == columnId;
            }
            if (!isKey) {
                return false;
            }
        }
        return true;
    }

    private static boolean isSingleKeySelector(BoundExpression selector) {
        final FunctionExpression call = (FunctionExpression) selector;
        return call.isEquality() || call.isMembershipTest() && call.getArgumentCount() == 2;
    }

    private static boolean isSubsampleKeepFilter(FilterPlan filter) {
        if (filter.getChild() instanceof WindowPlan window && filter.getPredicate() instanceof ColumnExpression column) {
            final IntList ids = window.getFunctionColumnIds();
            final int index = ids.indexOf(column.getColumnId(), 0, ids.size());
            return index >= 0 && window.getSpecs().getQuick(index).isSubsampleKeepFlag();
        }
        return false;
    }

    /**
     * A conjunct that pins a direct column reference, free of NULL literals: column = value, a value that holds one
     * value per execution, constant or runtime constant, or column ~ pattern, whose pattern reads no column: the regex
     * functions bind only a constant or runtime constant pattern. A copy of the fact over a column the join keys equal
     * to its column holds wherever the fact does, so the pass derives such copies by this one rule both from the join's
     * own conjuncts and from a filter it pushes into the join.
     */
    private static boolean isTransitiveFact(BoundExpression predicate) {
        final ColumnExpression column = transitiveFilterColumn(predicate);
        if (column == null) {
            return false;
        }
        final FunctionExpression call = (FunctionExpression) predicate;
        final BoundExpression value = call.argumentAt(call.argumentAt(0) == column ? 1 : 0);
        if (hasNullLiteral(value)) {
            return false;
        }
        if (call.isEquality()) {
            return (value.getFunctionFlags() & (BoundExpression.CONSTANT | BoundExpression.RUNTIME_CONSTANT)) != 0;
        }
        return call.getPatternMatch() == FunctionFactory.PatternMatch.REGEX;
    }

    /**
     * Whether the conjunct is a guarded filter over several conjuncts, as {@link NullExtendedFilterCopy} copies the
     * conjuncts that read one input of a join under one guard.
     */
    private static boolean isGuardedConjunction(BoundExpression conjunct) {
        return GuardedFilterFunctionFactory.isGuardedFilter(conjunct)
                && GuardedFilterFunctionFactory.filterOf((FunctionExpression) conjunct) instanceof FunctionExpression filter
                && filter.isAnd();
    }

    // Bind variables report non-determinism for plan caching, yet hold one value per execution.
    private static boolean isUnstable(BoundExpression predicate) {
        return !LogicalPlans.isStableWithinExecution(predicate);
    }

    /**
     * The join input the conjunct can move to, or -1 when it stays above the join.
     */
    private int joinConjunctTarget(BoundExpression conjunct, JoinPlan join, int lastInput) {
        final int source = joinSourceOrdinal(conjunct, join);
        return source >= 0 && (LogicalPlans.isOrderIndependent(conjunct) || isColumnValueComparison(conjunct))
                && LogicalPlans.canPushJoinFilter(join, source, lastInput) ? source : -1;
    }

    private int joinSourceOrdinal(BoundExpression expression, JoinPlan join) {
        walkedJoin = join;
        walkedJoinOrdinal = -1;
        try {
            expression.walk(joinSourceFinder);
            return walkedJoinOrdinal;
        } finally {
            walkedJoin = null;
        }
    }

    private int latestJoinPosition(BoundExpression expression, JoinPlan join) {
        walkedJoin = join;
        walkedJoinOrdinal = -1;
        try {
            expression.walk(latestJoinPositionFinder);
            return walkedJoinOrdinal;
        } finally {
            walkedJoin = null;
        }
    }

    /**
     * The ordered position after which a RIGHT or FULL step NULL-extends the columns of the step at {@code position} as
     * those of its master: the outer step an OUTER CROSS or OUTER LEFT step reads, see
     * {@link LogicalPlans#masterNullingPosition}, NULL-extends the columns of that step too.
     */
    private static int masterPosition(ObjList<JoinInput> ordered, int position) {
        return ordered.getQuick(position).getJoinType().isMasterNullExtensionRead()
                ? LogicalPlans.masterNullingPosition(ordered, position) - 1 : position;
    }

    /**
     * The ordered position of the OUTER CROSS or OUTER LEFT step that reads the master NULL extension of the RIGHT or
     * FULL step at {@code outer}, see {@link LogicalPlans#masterNullingPosition}, or -1 when no step reads it.
     */
    private static int masterNullingReader(ObjList<JoinInput> ordered, int outer) {
        for (int i = outer + 1, n = ordered.size(); i < n; i++) {
            final JoinKind type = ordered.getQuick(i).getJoinType();
            if (type.isMasterNullExtensionRead()) {
                // an OUTER CROSS step directly follows its outer step, see PlanVerifier
                assert LogicalPlans.masterNullingPosition(ordered, i) == outer : type;
                return i;
            }
            if (type != JoinKind.INNER) {
                return -1;
            }
        }
        return -1;
    }

    /**
     * The ordered position of the first step of the join that a filter after it may reduce, see {@link #reduceSteps}: a
     * LEFT, RIGHT or FULL step, or an ASOF or LT step with a repeated key, see {@link #repeatedKeyIndex}; or -1.
     */
    private static int firstReducibleStep(JoinPlan join) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = 1, n = ordered.size(); i < n; i++) {
            final JoinInput step = ordered.getQuick(i);
            if (step.getJoinType().isOuter() || repeatedKeyIndex(join, step) > -1) {
                return i;
            }
        }
        return -1;
    }

    private static TreeWalk nullLiteral(BoundExpression expression) {
        if (expression instanceof ConstantExpression constant) {
            return constant.getDataType() == ColumnType.NULL || constant.getSource() != null && hasNullLiteral(constant.getSource())
                    ? TreeWalk.STOP : TreeWalk.SKIP_CHILDREN;
        }
        return TreeWalk.CONTINUE;
    }

    /**
     * The position in the join's order of the input the column comes from, or -1 when it comes from no input.
     */
    private static int orderedPosition(JoinPlan join, int columnId) {
        final int source = LogicalPlans.findJoinColumnSource(join, columnId);
        return source < 0 ? -1 : join.getOrderedInputs().indexOf(join.getInputs().getQuick(source));
    }

    private static int projectedLeaves(BoundExpression expression, ProjectPlan project) {
        if (expression instanceof ColumnExpression column) {
            final int index = project.getOutput().getColumnIndexById(column.getColumnId());
            final BoundExpression projected = project.getExpressions().getQuick(index);
            if (projected instanceof ColumnExpression reference) {
                return project.getChild().getOutput().getColumnIndexById(reference.getColumnId()) >= 0
                        && canPushThroughProjection(column, project) ? PLAIN_LEAVES : OTHER_LEAVES;
            }
            final ColumnExpression shifted = LogicalPlans.timestampOffsetColumn(projected, project.getChild().getOutput().getTimestampColumnId());
            return shifted != null && shifted.isDirectReference() ? OFFSET_LEAVES : OTHER_LEAVES;
        }
        if (expression instanceof FunctionExpression call) {
            final int flags = call.getFunctionFlags();
            if ((flags & BoundExpression.CONSTANT) != 0) {
                return STATIC_LEAVES;
            }
            if ((flags & BoundExpression.RUNTIME_CONSTANT) != 0 || call.getArgumentCount() == 0) {
                return RUNTIME_LEAVES;
            }
            int leaves = STATIC_LEAVES;
            boolean hasRuntimeArgument = false;
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                final int argument = projectedLeaves(call.argumentAt(i), project);
                if (argument == OTHER_LEAVES) {
                    return OTHER_LEAVES;
                }
                hasRuntimeArgument |= argument == RUNTIME_LEAVES;
                leaves = Math.max(leaves, argument);
            }
            return leaves == OFFSET_LEAVES && hasRuntimeArgument ? OTHER_LEAVES : leaves;
        }
        if (expression instanceof ConstantExpression || expression instanceof TypeExpression) {
            return STATIC_LEAVES;
        }
        return expression instanceof CursorExpression && !LogicalPlans.isOrderIndependent(expression) ? OTHER_LEAVES : RUNTIME_LEAVES;
    }

    /**
     * The index of the last key of the ASOF or LT step that an earlier key on the same slave column repeats, so that a
     * master row matches only when the master columns of the two keys hold the same value, see
     * {@link JoinOperatorPlanning#lookupKeyIndex}; or -1.
     */
    private static int repeatedKeyIndex(JoinPlan join, JoinInput step) {
        if (step.getJoinType() != JoinKind.ASOF && step.getJoinType() != JoinKind.LT) {
            return -1;
        }
        int index = step.getKeys().size() - 1;
        while (index > 0 && JoinOperatorPlanning.lookupKeyIndex(step.getKeys(), index, join.getOutput()) < 0) {
            index--;
        }
        return index > 0 ? index : -1;
    }

    private static int sourceColumnId(LogicalPlan plan, int columnId, LogicalPlan target) {
        while (plan != target) {
            switch (plan) {
                case ProjectPlan project -> {
                    final ColumnExpression column = LogicalPlans.passedColumn(project, columnId);
                    if (column == null || !column.isDirectReference()) {
                        return -1;
                    }
                    columnId = column.getColumnId();
                }
                case FilterPlan _, SortPlan _, LimitPlan _ -> {
                }
                default -> {
                    return -1;
                }
            }
            plan = plan.inputAt(0);
        }
        return columnId;
    }

    /**
     * Puts {@code input} in the place of the filter once no residual of its predicate remains, else leaves the residual
     * filtering {@code input}; returns {@code result}, the root of the chain the filter heads, unless {@code input}
     * takes the filter's place at the root.
     */
    private static LogicalPlan spliceResidual(LogicalPlan result, UnaryPlan parent, FilterPlan filter, LogicalPlan input, BoundExpression residual) {
        if (residual == null) {
            if (parent == null) {
                return input;
            }
            parent.replaceInput(0, input);
        } else if (residual != filter.getPredicate()) {
            filter.of(input, residual, filter.getPosition());
        }
        return result;
    }

    /**
     * Whether {@link #deriveTransitiveFilter} may copy {@code call} from its column of {@code sourceType} onto a
     * joined column of {@code targetType}. A text column parses non-text constants on the column side, failing on text
     * that does not parse, and SYMBOL compares integer constants by formatted text while STRING and VARCHAR parse the
     * column; a text join key therefore copies only text constants, or integer constants when both columns are SYMBOL.
     * TIMESTAMP and TIMESTAMP_NS read numeric and text constants at different precisions, so a cross-precision
     * timestamp join key copies only a bound timestamp constant whose value converts to {@code targetType} without
     * overflow (which temporal literal binding rewrites to {@code targetType} or folds to FALSE). Regex predicates
     * match text identically across all text types.
     */
    private static boolean isTransitiveFilterTypeSafe(
            FunctionExpression call,
            ColumnExpression column,
            int sourceType,
            int targetType
    ) {
        assert LogicalPlans.isJoinKeyTypeCompatible(sourceType, targetType);
        if (call.getPatternMatch() == FunctionFactory.PatternMatch.REGEX) {
            return true;
        }
        final BoundExpression value = call.argumentAt(call.argumentAt(0) == column ? 1 : 0);
        final int valueType = value.getDataType();
        if (ColumnType.isSymbolOrStringOrVarchar(sourceType)) {
            if (ColumnType.isSymbolOrStringOrVarchar(valueType) || ColumnType.isChar(valueType)) {
                return true;
            }
            return ColumnType.isSymbol(sourceType)
                    && ColumnType.isSymbol(targetType)
                    && switch (valueType) {
                case ColumnType.BYTE, ColumnType.SHORT, ColumnType.INT, ColumnType.LONG -> true;
                default -> false;
            };
        }
        if (ColumnType.isTimestamp(sourceType)) {
            if (sourceType == targetType) {
                return true;
            }
            if (!(value instanceof ConstantExpression constant) || !ColumnType.isTimestamp(valueType)) {
                return false;
            }
            if (ColumnType.isTimestampNano(targetType) && ColumnType.isTimestampMicro(valueType)) {
                final long micros = constant.getLongValue();
                return micros == Numbers.LONG_NULL
                        || micros >= Long.MIN_VALUE / Micros.MICRO_NANOS && micros <= Long.MAX_VALUE / Micros.MICRO_NANOS;
            }
            return true;
        }
        return true;
    }

    private static ColumnExpression transitiveFilterColumn(BoundExpression predicate) {
        if (predicate instanceof FunctionExpression call && call.getArgumentCount() == 2) {
            if (call.argumentAt(0) instanceof ColumnExpression column && column.isDirectReference()) {
                return column;
            }
            if (call.isEquality()
                    && call.argumentAt(1) instanceof ColumnExpression column && column.isDirectReference()) {
                return column;
            }
        }
        return null;
    }

    private void unqualifyFilteredKeys(JoinInput step, BoundExpression filter) {
        unqualifiedStep = step;
        try {
            filter.walk(keyUnqualifier);
        } finally {
            unqualifiedStep = null;
        }
    }

    /**
     * Collects one transitive fact per column from the join's WHERE and INNER ON conjuncts. A later
     * conjunct replaces an earlier fact on the same column. No ON fact follows a WHERE fact: the binder
     * records the ON conjuncts of the join before its WHERE conjuncts, and after them only the equalities
     * it derives between two columns, which are no facts, see {@link #isTransitiveFact}. The rewrites
     * that nest or copy the join keep that order, so no ON fact replaces a WHERE fact.
     */
    private void collectTransitiveFacts(JoinPlan join, boolean isInnerRegion) {
        transitiveFacts.clear();
        transitiveFactOrigins.clear();
        transitiveFactIndexes.clear();
        final ObjList<BoundExpression> conjuncts = join.getFilterConjuncts();
        final IntList origins = join.getFilterConjunctOrigins();
        for (int i = 0, n = conjuncts.size(); i < n; i++) {
            final BoundExpression conjunct = conjuncts.getQuick(i);
            final int origin = origins.getQuick(i);
            if (!isInnerRegion && origin >= 0 && join.getInputs().getQuick(origin).getJoinType().isBarrier()) {
                continue;
            }
            final ColumnExpression column = transitiveFilterColumn(conjunct);
            if (column == null || !isTransitiveFact(conjunct)) {
                continue;
            }
            final int columnId = column.getColumnId();
            final int keyIndex = transitiveFactIndexes.keyIndex(columnId);
            if (keyIndex > -1) {
                transitiveFactIndexes.putAt(keyIndex, columnId, transitiveFacts.size());
                transitiveFacts.add(conjunct);
                transitiveFactOrigins.add(origin);
            } else {
                final int index = transitiveFactIndexes.valueAt(keyIndex);
                assert origin < 0 || transitiveFactOrigins.getQuick(index) >= 0;
                transitiveFacts.setQuick(index, conjunct);
                transitiveFactOrigins.setQuick(index, origin);
            }
        }
        transitiveFactNullRejections.setAll(transitiveFacts.size(), NULL_REJECTION_UNDECIDED);
    }

    /**
     * Filters the input of {@code slave} by the fact over the master column of its key at {@code keyIndex}, moved to the
     * key's slave column; {@code factIndex} is the fact's index for {@link #isNullRejectingFact(BoundExpression, int)}.
     * A step that NULL-extends master rows by its ON residual, see {@link PlanToFactoryRules#isMasterNullKeyChecked},
     * reads every row of its slave to decide which master rows whose keys hold the values of a NULL record it
     * NULL-extends, so the filter may prune that slave only when the fact rejects NULL, which keeps no such master row.
     */
    private void deriveTransitiveFilter(BoundExpression predicate, int factIndex, int masterId, JoinInput slave, int keyIndex) throws SqlException {
        final int slaveId = slave.getKeys().getQuick(keyIndex).getSlaveColumnId();
        final ColumnExpression column = transitiveFilterColumn(predicate);
        final LogicalPlan target = slave.getInput();
        if (column == null || target == null || column.getColumnId() != masterId) {
            return;
        }
        if (PlanToFactoryRules.isMasterNullKeyChecked(slave) && !isNullRejectingFact(predicate, factIndex)) {
            return;
        }
        final BoundExpression slaveFilter = transitiveFilter((FunctionExpression) predicate, column, slaveId, target);
        if (slaveFilter != null && pushSourceJoinFilter(slave, slaveFilter) && slave.isSubquery()) {
            slave.getKeys().getQuick(keyIndex).unqualifySlaveName();
        }
    }

    /**
     * Filters the inputs that {@link #planEquivalentFilters} chose by the facts it chose for them, from position
     * {@code base} of its lists, which it truncates back to {@code base}: a push may plan the derivations of a join
     * under the input past the end of the lists.
     */
    private void deriveEquivalentFilters(int base) throws SqlException {
        for (int i = base; i < equivalentTargets.size(); i++) {
            final JoinInput target = equivalentTargets.getQuick(i);
            final FunctionExpression fact = (FunctionExpression) equivalentTargetFacts.getQuick(i);
            final BoundExpression filter = transitiveFilter(fact, transitiveFilterColumn(fact), equivalentTargetIds.getQuick(i), target.getInput());
            if (filter != null && pushSourceJoinFilter(target, filter) && target.isSubquery()) {
                unqualifyFilteredKeys(target, filter);
            }
        }
        equivalentTargets.setPos(base);
        equivalentTargetFacts.setPos(base);
        equivalentTargetIds.setPos(base);
    }

    /**
     * Derives the filters of the facts on the pushed predicate, a filter over a join of INNER and CROSS steps alone,
     * over the columns of their equivalence classes, see {@link #planEquivalentFilters}.
     */
    private void deriveEquivalentPushedFilters(JoinPlan join, BoundExpression predicate) throws SqlException {
        if (LogicalPlans.hasBarrierInput(join)) {
            return;
        }
        final int factBase = equivalentFacts.size();
        collectPushedFacts(join, predicate);
        final int targetBase = equivalentTargets.size();
        planEquivalentFilters(join, factBase);
        equivalentFacts.setPos(factBase);
        deriveEquivalentFilters(targetBase);
    }

    private void collectPushedFacts(JoinPlan join, BoundExpression predicate) {
        if (!(predicate instanceof FunctionExpression call)) {
            return;
        }
        if (call.isAnd()) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                collectPushedFacts(join, call.argumentAt(i));
            }
        } else if (call.getArgumentCount() == 2 && isTransitiveFact(call) && joinSourceOrdinal(call, join) >= 0) {
            equivalentFacts.add(call);
        }
    }

    /**
     * The root of the equivalence class of the key column, see {@link #planEquivalentFilters}.
     */
    private int keyClassRoot(int columnId) {
        while (true) {
            final int parent = keyClasses.get(columnId);
            if (parent == columnId) {
                return columnId;
            }
            final int grandParent = keyClasses.get(parent);
            keyClasses.put(columnId, grandParent);
            columnId = grandParent;
        }
    }

    private void joinKeyClasses(int columnIdA, int columnIdB) {
        if (keyClasses.keyIndex(columnIdA) > -1) {
            keyClasses.put(columnIdA, columnIdA);
        }
        if (keyClasses.keyIndex(columnIdB) > -1) {
            keyClasses.put(columnIdB, columnIdB);
        }
        final int rootA = keyClassRoot(columnIdA);
        final int rootB = keyClassRoot(columnIdB);
        if (rootA != rootB) {
            keyClasses.put(rootA, rootB);
        }
    }

    /**
     * Plans the filters that the facts from position {@code factBase} of {@link #equivalentFacts} derive over a join of
     * INNER and CROSS steps alone, where every row holds every fact and the equality of every key: the keys whose
     * columns match as {@code =} pairs them, see {@link LogicalPlans#isKeyEqualityType}, join their columns into
     * equivalence classes, and each key column of a class with a fact that holds no fact of its own, and takes none
     * from the master column of its key, see {@link #deriveTransitiveFilters}, takes the first fact of its class, on
     * either side of a key and through any chain of keys. Reads each step twice.
     */
    private void planEquivalentFilters(JoinPlan join, int factBase) {
        final int factCount = equivalentFacts.size();
        if (factCount == factBase) {
            return;
        }
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final OutputSchema output = join.getOutput();
        keyClasses.clear();
        equivalentColumns.clear();
        classFacts.clear();
        for (int f = factBase; f < factCount; f++) {
            equivalentColumns.put(factColumnId(equivalentFacts.getQuick(f)), f);
        }
        for (int i = 1, n = ordered.size(); i < n; i++) {
            transitiveJoinStepCount++;
            final ObjList<JoinKey> keys = ordered.getQuick(i).getKeys();
            for (int k = 0, count = keys.size(); k < count; k++) {
                final JoinKey key = keys.getQuick(k);
                final int masterId = key.getMasterColumnId();
                final int slaveId = key.getSlaveColumnId();
                // the slave column takes the fact on its master column directly
                if (equivalentColumns.get(masterId) >= factBase && equivalentColumns.keyIndex(slaveId) > -1) {
                    equivalentColumns.put(slaveId, Integer.MIN_VALUE);
                }
                if (LogicalPlans.isKeyEqualityType(output.getColumnType(output.getColumnIndexById(masterId)),
                        output.getColumnType(output.getColumnIndexById(slaveId)))) {
                    joinKeyClasses(masterId, slaveId);
                }
            }
        }
        for (int f = factBase; f < factCount; f++) {
            final int columnId = factColumnId(equivalentFacts.getQuick(f));
            if (keyClasses.keyIndex(columnId) < 0) {
                final int root = keyClassRoot(columnId);
                if (classFacts.keyIndex(root) > -1) {
                    classFacts.put(root, f);
                }
            }
        }
        if (classFacts.size() == 0) {
            return;
        }
        for (int i = 1, n = ordered.size(); i < n; i++) {
            transitiveJoinStepCount++;
            final JoinInput step = ordered.getQuick(i);
            final ObjList<JoinKey> keys = step.getKeys();
            for (int k = 0, count = keys.size(); k < count; k++) {
                final JoinKey key = keys.getQuick(k);
                planEquivalentFilter(join, key.getMasterColumnId(), null);
                planEquivalentFilter(join, key.getSlaveColumnId(), step);
            }
        }
    }

    /**
     * Plans the filter of the column, which {@code step} joins, or an input before the step when null, see
     * {@link #planEquivalentFilters}.
     */
    private void planEquivalentFilter(JoinPlan join, int columnId, @Nullable JoinInput step) {
        if (equivalentColumns.keyIndex(columnId) < 0 || keyClasses.keyIndex(columnId) > -1) {
            return;
        }
        final int fact = classFacts.get(keyClassRoot(columnId));
        equivalentColumns.put(columnId, Integer.MIN_VALUE);
        if (fact < 0) {
            return;
        }
        equivalentTargets.add(step != null ? step : join.getInputs().getQuick(LogicalPlans.joinColumnSource(join, columnId)));
        equivalentTargetFacts.add(equivalentFacts.getQuick(fact));
        equivalentTargetIds.add(columnId);
    }

    /**
     * The copy of {@code predicate}, a transitive fact on {@code column}, over the column {@code targetId} of
     * {@code target}, which the join keys equal to it; null when {@code target} has no such column or the copy would
     * not hold, see {@link #isTransitiveFilterTypeSafe}.
     */
    private BoundExpression transitiveFilter(FunctionExpression predicate, ColumnExpression column, int targetId, LogicalPlan target) throws SqlException {
        if (target == null) {
            return null;
        }
        final int index = target.getOutput().getColumnIndexById(targetId);
        if (index < 0) {
            return null;
        }
        final int targetType = target.getOutput().getColumnType(index);
        if (!isTransitiveFilterTypeSafe(predicate, column, column.getDataType(), targetType)) {
            return null;
        }
        columnMap.clear();
        columnMap.put(column.getColumnId(), targetId);
        FunctionExpression derived = (FunctionExpression) context.getRewriter().copyRemappedColumns(predicate, columnMap);
        if (predicate.argumentAt(1) == column) {
            derived = context.getRewriter().commuteEquality(derived);
        }
        return targetType == column.getDataType() ? derived : context.bindCall(derived.getName(),
                derived.getPosition(), context.column(targetId, targetType, column.getPosition()), derived.argumentAt(1),
                target.getOutput());
    }

    private void deriveTransitiveFilters(JoinPlan join, BoundExpression pushedPredicate) throws SqlException {
        final boolean isInnerRegion = !LogicalPlans.hasBarrierInput(join);
        final boolean isMasterNulled = !isInnerRegion && pushedPredicate == null && LogicalPlans.lastMasterNullingStep(join) >= 0;
        final int targetBase = equivalentTargets.size();
        if (pushedPredicate == null) {
            collectTransitiveFacts(join, isInnerRegion);
            if (isInnerRegion) {
                final int factBase = equivalentFacts.size();
                for (int f = 0, n = transitiveFacts.size(); f < n; f++) {
                    equivalentFacts.add(transitiveFacts.getQuick(f));
                }
                planEquivalentFilters(join, factBase);
                equivalentFacts.setPos(factBase);
            }
        }
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        // Only original facts are consulted here; planEquivalentFilters() carries them across key classes.
        for (int i = firstDerivedFilterStep(ordered), n = ordered.size(); i < n; i++) {
            final JoinInput slave = ordered.getQuick(i);
            transitiveJoinStepCount++;
            if (slave.getJoinType() == JoinKind.SPLICE) {
                continue;
            }
            for (int k = 0, count = slave.getKeys().size(); k < count; k++) {
                final int masterId = slave.getKeys().getQuick(k).getMasterColumnId();
                if (pushedPredicate != null) {
                    deriveTransitiveFilter(pushedPredicate, -1, masterId, slave, k);
                } else {
                    final int f = transitiveFactIndexes.get(masterId);
                    if (f > -1) {
                        final BoundExpression fact = transitiveFacts.getQuick(f);
                        final int origin = transitiveFactOrigins.getQuick(f);
                        if (isInnerRegion || (origin < 0
                                ? isTransitiveFactSafe(join, joinSourceOrdinal(transitiveFilterColumn(fact), join), isMasterNulled, fact, f)
                                : isOnFactSafe(join, masterId, i, origin, f))) {
                            deriveTransitiveFilter(fact, f, masterId, slave, k);
                        }
                    }
                }
            }
        }
        deriveEquivalentFilters(targetBase);
    }

    private void deriveTransitiveFiltersFromPushedPredicate(JoinPlan join, BoundExpression predicate, boolean isMasterNulled) throws SqlException {
        if (!(predicate instanceof FunctionExpression call)) {
            return;
        }
        if (call.isAnd()) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                deriveTransitiveFiltersFromPushedPredicate(join, call.argumentAt(i), isMasterNulled);
            }
        } else if (call.getArgumentCount() == 2 && isTransitiveFact(call)) {
            final int source = joinSourceOrdinal(call, join);
            if (source >= 0 && isTransitiveFactSafe(join, source, isMasterNulled, predicate, -1)) {
                deriveTransitiveFilters(join, predicate);
            }
        }
    }

    /**
     * Filters the rows a step joins with its ON residual once the step NULL-extends neither input. The conjuncts that
     * may fail on a column value, see {@link Fallibility#mayFailOnColumnValue}, stay in the ON residual, which
     * {@link #pushStepFilters} leaves them in: the outer step evaluated them on the rows it joined, and not on the rows
     * of either input that it matched no row with.
     */
    private void filterReducedStep(JoinInput step) throws SqlException {
        final BoundExpression onResidual = step.getOnResidual();
        if (!step.getJoinType().isOuter() && onResidual != null) {
            final BoundExpressionRewriter rewriter = context.getRewriter();
            final BoundExpression infallible = rewriter.retainConjuncts(onResidual, INFALLIBLE_CONJUNCTS);
            final BoundExpression effectiveInfallible = step.getPostJoinFilter() == null
                    && infallible instanceof ConstantExpression constant
                    && constant.isInAllFolded()
                    && constant.getLongValue() != 0
                    && constant.getAdministrativeFact() == null
                    && !constant.hasFoldedSubqueries()
                    && !constant.hasInAllFoldedColumns()
                    ? null : infallible;
            step.setPostJoinFilter(rewriter.combineConjunction(effectiveInfallible, step.getPostJoinFilter(), step.getPosition()));
            step.setOnResidual(rewriter.retainConjuncts(onResidual, FALLIBLE_CONJUNCTS));
        }
    }

    /**
     * Keys the ASOF or LT step at ordered position {@code index}, whose unmatched master rows a filter after it drops,
     * on each slave column once: the rows of the step before it filter on the equality of the master columns of the
     * keys it drops, see {@link #repeatedKeyIndex}, so it finds the rows that remain by fewer keys.
     */
    private void filterRepeatedKeys(JoinPlan join, int index) throws SqlException {
        final JoinInput step = join.getOrderedInputs().getQuick(index);
        final JoinInput master = join.getOrderedInputs().getQuick(index - 1);
        final ObjList<JoinKey> keys = step.getKeys();
        for (int k = keys.size() - 1; k > 0; k--) {
            final int lookupKeyIndex = JoinOperatorPlanning.lookupKeyIndex(keys, k, join.getOutput());
            if (lookupKeyIndex < 0) {
                continue;
            }
            final JoinKey key = keys.getQuick(k);
            final int lookupId = keys.getQuick(lookupKeyIndex).getMasterColumnId();
            if (lookupId != key.getMasterColumnId()) {
                final BoundExpression equality = context.bindEquality(lookupId, key.getMasterColumnId(), join.getOutput(), key.getPosition());
                master.setPostJoinFilter(context.getRewriter().combineConjunction(equality, master.getPostJoinFilter(), key.getPosition()));
            }
            step.removeKey(k);
        }
    }

    /**
     * The first ordered position of the join steps whose inputs a derived filter, which rejects NULL, can filter: each
     * such step's filter moves past every later step, see {@link LogicalPlans#canPushJoinFilterPast}. A single walk
     * back from the last step finds it, so that a derivation reads each step a bounded number of times however wide
     * the join is.
     */
    private int firstDerivedFilterStep(ObjList<JoinInput> ordered) {
        for (int i = ordered.size() - 1; i > 0; i--) {
            transitiveJoinStepCount++;
            if (!LogicalPlans.canPushJoinFilterPast(ordered, i - 1, i, true)) {
                return i;
            }
        }
        return 0;
    }

    /**
     * Moves the conjunct, which the step at {@link #hoistPosition} of {@link #hoistJoin} filters with, or a filter over
     * the join when that is the number of steps, to the INNER, CROSS or LEFT step before it that joins the last input
     * the conjunct reads, when only such steps lie between them; a conjunct that may fail on a column value stays when
     * {@link #isHoistFallibleKept}, and otherwise goes no earlier than a step a filter reduced that NULL-extended, as
     * written, a side it reads, see {@link #reducedDropPosition}. Returns whether the conjunct moved.
     */
    private boolean hoistEarlierJoinConjunct(BoundExpression conjunct) throws SqlException {
        final int target = hoistTarget(conjunct);
        if (target < 0) {
            return false;
        }
        final JoinInput step = hoistJoin.getOrderedInputs().getQuick(target);
        step.setPostJoinFilter(context.getRewriter().combineConjunction(step.getPostJoinFilter(), conjunct, conjunct.getPosition()));
        return true;
    }

    /**
     * The step {@link #hoistEarlierJoinConjunct} moves the conjunct to, or -1 when it stays.
     */
    private int hoistTarget(BoundExpression conjunct) {
        if (!LogicalPlans.isOrderIndependent(conjunct)) {
            return -1;
        }
        final ObjList<JoinInput> ordered = hoistJoin.getOrderedInputs();
        int target = latestJoinPosition(conjunct, hoistJoin);
        if (target > 0 && target < hoistPosition && Fallibility.mayFailOnColumnValue(conjunct)) {
            if (isHoistFallibleKept) {
                return -1;
            }
            target = Math.max(target, reducedDropPosition(conjunct, hoistJoin));
        }
        if (target < 1 || target >= hoistPosition) {
            return -1;
        }
        for (int i = target; i < hoistPosition; i++) {
            switch (ordered.getQuick(i).getJoinType()) {
                case INNER, CROSS, LEFT_OUTER -> {
                }
                default -> {
                    return -1;
                }
            }
        }
        return target;
    }

    /**
     * Hoists each conjunct of the predicate the step at {@code position} filters with that can move, see
     * {@link #hoistEarlierJoinConjunct}, and returns the conjuncts that stay; {@code isFallibleKept} keeps those that may
     * fail on a column value.
     */
    private BoundExpression hoistEarlierJoinConjuncts(JoinPlan join, BoundExpression predicate, int position, boolean isFallibleKept) throws SqlException {
        hoistJoin = join;
        hoistPosition = position;
        isHoistFallibleKept = isFallibleKept;
        try {
            return context.getRewriter().retainConjunctsPreservingInAll(splitGuardedConjunctions(predicate, hoistTargets, false), unhoistedJoinConjuncts);
        } finally {
            hoistJoin = null;
        }
    }

    /**
     * Whether the fact rejects NULL, see {@link NullRowEvaluator#isNullRejecting}: {@code factIndex} is its index among
     * those {@link #collectTransitiveFacts} collected, see {@link #isNullRejectingFact(int)}, or -1 for a pushed predicate.
     */
    private boolean isNullRejectingFact(BoundExpression fact, int factIndex) {
        return factIndex < 0 ? nullRowEvaluator.isNullRejecting(fact) : isNullRejectingFact(factIndex);
    }

    /**
     * Whether the conjunct rejects the NULL of the columns the outer step at {@code position} NULL-extends together, its
     * master's or its own, see {@link #nullExtendedColumns}.
     */
    private boolean isSideRejected(BoundExpression conjunct, int position, boolean isMaster) {
        nullingPosition = position;
        isMasterNulled = isMaster;
        return nullRowEvaluator.isNullRejecting(conjunct, nullExtendedColumns);
    }

    /**
     * Whether the transitive fact at {@code factIndex} of those {@link #collectTransitiveFacts} collected rejects NULL,
     * see {@link NullRowEvaluator#isNullRejecting}, which the pass decides once per fact.
     */
    private boolean isNullRejectingFact(int factIndex) {
        int verdict = transitiveFactNullRejections.getQuick(factIndex);
        if (verdict == NULL_REJECTION_UNDECIDED) {
            verdict = nullRowEvaluator.isNullRejecting(transitiveFacts.getQuick(factIndex)) ? 1 : 0;
            transitiveFactNullRejections.setQuick(factIndex, verdict);
        }
        return verdict == 1;
    }

    /**
     * An INNER ON fact holds for every output row only up to the first master-nulling join after its
     * column's source; rows that join NULL-extends satisfy it only when the fact rejects NULL, see
     * {@link #isNullRejectingFact} for {@code factIndex}. {@code targetPosition} is the ordered position of the step
     * whose input the fact would filter.
     */
    private boolean isOnFactSafe(JoinPlan join, int columnId, int targetPosition, int origin, int factIndex) {
        final int source = LogicalPlans.findJoinColumnSource(join, columnId);
        if (source < 0) {
            return true;
        }
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final int sourcePosition = ordered.indexOf(join.getInputs().getQuick(source));
        return LogicalPlans.canPushJoinFilterPast(ordered, sourcePosition, targetPosition, false)
                && (LogicalPlans.canPushJoinFilterPast(ordered, sourcePosition, ordered.indexOf(join.getInputs().getQuick(origin)), false)
                || isNullRejectingFact(factIndex));
    }

    private boolean isSelectedJoinConjunct(BoundExpression conjunct) {
        return joinConjunctTargets.getQuick(joinConjunctIndex++) == selectedJoinSource;
    }

    /**
     * Whether a WHERE fact on the columns of the join input {@code source} holds for every row a key's slave joins, so
     * the filter it derives for the slave drops only rows the fact drops above the join. The input must lead the join
     * or join by an INNER or CROSS step. When a step of the join NULL-extends its master, {@code isMasterNulled}, the
     * fact holds only when it rejects NULL, see {@link NullRowEvaluator#isNullRejecting}; {@code factIndex} is the
     * fact's index among those {@link #collectTransitiveFacts} collected, whose verdict {@link #isNullRejectingFact}
     * keeps, or -1 for a pushed predicate. Otherwise no step after the input may NULL-extend it, see
     * {@link LogicalPlans#canPushJoinFilter}. The steps after the slave keep the derived filter's result, see
     * {@link LogicalPlans#canPushJoinFilterPast}.
     */
    private boolean isTransitiveFactSafe(JoinPlan join, int source, boolean isMasterNulled, BoundExpression fact, int factIndex) {
        final JoinInput input = join.getInputs().getQuick(source);
        if (join.getOrderedInputs().indexOf(input) > 0 && input.getJoinType().isBarrier()) {
            return false;
        }
        if (isMasterNulled) {
            return isNullRejectingFact(fact, factIndex);
        }
        return LogicalPlans.canPushJoinFilter(join, source, join.getOrderedInputs().size() - 1);
    }

    /**
     * Keys an INNER, CROSS, LEFT, RIGHT or FULL step of the join on the equality of the two columns, which every row
     * the step at {@code position} emits holds, when the step joins the input of one column and an input before it holds
     * the other: the step need not emit rows that fail the equality. A LEFT, RIGHT or FULL step still NULL-extends the
     * rows its whole ON clause leaves without a match, see {@link JoinNullExtension#BY_ON_RESIDUAL}, so it takes such a
     * key only when its ON clause states none. No step between the two NULL-extends its master: it would turn the rows
     * the keyed step drops into rows that hold the equality. Returns whether every row the step now emits holds the
     * equality: not for an outer step whose keys match other values than {@code =} pairs, see
     * {@link LogicalPlans#isKeyMatchType}, which also emits the rows whose key columns read as NULL without matching the
     * NULL key, an infinite DOUBLE, for one.
     */
    private boolean keyStep(JoinPlan join, int columnIdA, int columnIdB, int position, int sqlPosition) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final int positionA = orderedPosition(join, columnIdA);
        final int positionB = orderedPosition(join, columnIdB);
        final int keyedPosition = Math.max(positionA, positionB);
        if (positionA == positionB || positionA < 0 || positionB < 0 || keyedPosition > position) {
            return false;
        }
        final JoinInput step = ordered.getQuick(keyedPosition);
        final int masterId = positionA < positionB ? columnIdA : columnIdB;
        final int slaveId = positionA < positionB ? columnIdB : columnIdA;
        final boolean isOuter = step.getJoinType().isOuter();
        if (!isOuter && step.getJoinType().isBarrier()
                || isOuter && step.isKeyed() && step.getNullExtension() != JoinNullExtension.BY_ON_RESIDUAL
                || step.hasKeyOn(masterId) || step.hasKeyOn(slaveId)
                || !LogicalPlans.canPushJoinFilterPast(ordered, keyedPosition, position, false)) {
            return false;
        }
        final OutputSchema output = join.getOutput();
        step.addKey(masterId, slaveId, context.joinedName(output, masterId), context.joinedName(output, slaveId), sqlPosition);
        if (!isOuter) {
            return true;
        }
        context.nullExtendByOnResidual(step);
        return LogicalPlans.isKeyMatchType(output.getColumnType(output.getColumnIndexById(masterId)),
                output.getColumnType(output.getColumnIndexById(slaveId)));
    }

    /**
     * Keys a step on the conjunct, which the step at {@link #keyedPosition} of {@link #keyedJoin} filters with, when it
     * compares two columns as their join keys do, see {@link LogicalPlans#keyEqualityName} and {@link #keyStep}. Returns
     * whether the key takes the conjunct's place.
     */
    private boolean keyStepOnConjunct(BoundExpression conjunct) {
        return conjunct instanceof FunctionExpression call && call.getArgumentCount() == 2
                && call.argumentAt(0) instanceof ColumnExpression left && left.isDirectReference()
                && call.argumentAt(1) instanceof ColumnExpression right && right.isDirectReference()
                && LogicalPlans.isKeyEqualityType(left.getDataType(), right.getDataType())
                && call.getName().equals(LogicalPlans.keyEqualityName(left.getDataType(), right.getDataType()))
                && keyStep(keyedJoin, left.getColumnId(), right.getColumnId(), keyedPosition, conjunct.getPosition());
    }

    /**
     * Keys the steps before the INNER step at {@code position} on the equalities that two of its keys on one column of
     * its input imply between the columns of their masters, see {@link #keyStep} and
     * {@link LogicalPlans#isKeyEqualityType}. Binding finds those that hold whatever the outer joins reduce to, see
     * {@code JoinGraphBuilder}. The step keys on the later master column alone when every row of the earlier step holds
     * the equality, and keeps both keys otherwise.
     */
    private void keyStepsOnKeys(JoinPlan join, int position) {
        final JoinInput step = join.getOrderedInputs().getQuick(position);
        final ObjList<JoinKey> keys = step.getKeys();
        final OutputSchema output = join.getOutput();
        for (int i = keys.size() - 1; i > 0; i--) {
            final JoinKey key = keys.getQuick(i);
            final int masterId = key.getMasterColumnId();
            final int type = output.getColumnType(output.getColumnIndexById(masterId));
            for (int k = 0; k < i; k++) {
                final JoinKey other = keys.getQuick(k);
                if (other.getSlaveColumnId() != key.getSlaveColumnId()) {
                    continue;
                }
                final int otherId = other.getMasterColumnId();
                final int otherType = output.getColumnType(output.getColumnIndexById(otherId));
                if (LogicalPlans.isKeyEqualityType(type, otherType) && keyStep(join, masterId, otherId, position - 1, key.getPosition())) {
                    step.removeKey(orderedPosition(join, masterId) < orderedPosition(join, otherId) ? i : k);
                }
                break;
            }
        }
    }

    /**
     * Keys the steps of the join on the conjuncts of the predicate, which the step at {@code position} filters with, that
     * can, see {@link #keyStepOnConjunct}, and returns the conjuncts that stay.
     */
    private BoundExpression keySteps(JoinPlan join, BoundExpression predicate, int position) throws SqlException {
        keyedJoin = join;
        keyedPosition = position;
        try {
            return context.getRewriter().retainConjunctsPreservingInAll(predicate, unkeyedStepConjuncts);
        } finally {
            keyedJoin = null;
        }
    }

    /**
     * Returns the first conjunct that selects values of the single SYMBOL partition key with
     * literals. Filtering the key before LATEST BY keeps the latest row of every selected key. The
     * rule applies over a plain table scan, and only when every other conjunct compares a column
     * with a constant. The keyed cursor emits rows in key order: on the root's column-projection
     * chain, the selector must name a single key under LIMIT without ORDER BY on the key; elsewhere,
     * such as in a join input, an operator above may read the order of the rows, so the selector
     * must name a single key, of which LATEST BY emits at most one row.
     */
    private BoundExpression latestKeySelector(LatestByPlan latest, FilterPlan filter, LogicalPlan crossed) {
        final BoundExpression predicate = filter.getPredicate();
        if (latest.getKeyColumnIds().size() != 1 || !(latest.getChild() instanceof ScanPlan scan)) {
            return null;
        }
        final int keyId = latest.getKeyColumnIds().getQuick(0);
        final OutputSchema output = latest.getOutput();
        final int keyIndex = output.getColumnIndexById(keyId);
        if (keyIndex < 0 || !ColumnType.isSymbol(output.getColumnType(keyIndex))) {
            return null;
        }
        tmpExpressions.clear();
        LogicalPlans.collectConjuncts(predicate, tmpExpressions);
        BoundExpression selector = null;
        for (int i = 0, n = tmpExpressions.size(); i < n; i++) {
            final BoundExpression conjunct = tmpExpressions.getQuick(i);
            if (isLatestKeySelector(conjunct, keyId) || isLatestKeyParameter(conjunct, keyId, scan)) {
                if (selector == null) {
                    selector = conjunct;
                }
            } else if (!isLatestKeyResidual(conjunct)) {
                selector = null;
                break;
            }
        }
        tmpExpressions.clear();
        if (selector == null) {
            return null;
        }
        if (!isLatestKeyScope) {
            return isSingleKeySelector(selector) ? selector : null;
        }
        boolean hasKeyOrder = false;
        if (latestKeySort != null) {
            final IntList sortIds = latestKeySort.getColumnIds();
            for (int i = 0, n = sortIds.size(); i < n; i++) {
                final int id = sourceColumnId(latestKeySort.getChild() == filter ? crossed : latestKeySort.getChild(),
                        sortIds.getQuick(i), latest);
                if (id < 0) {
                    return null;
                }
                hasKeyOrder |= id == keyId;
            }
        }
        if (latestKeyLimit != null && !hasKeyOrder && !isSingleKeySelector(selector)) {
            return null;
        }
        return selector;
    }

    /**
     * Maps each output column of the aggregate that a grouping key passes through to the input column it reads, unless
     * a grouping set rolls the key up, whose rows no input row of that value decides; returns whether one does.
     */
    private boolean mapGroupingKeys(AggregatePlan aggregate) {
        columnMap.clear();
        final ObjList<BoundExpression> grouping = aggregate.getGroupingExpressions();
        for (int i = 0, n = grouping.size(); i < n; i++) {
            if (grouping.getQuick(i) instanceof ColumnExpression column && column.isDirectReference()
                    && LogicalPlans.isKeyInEveryGroupingSet(aggregate, i)) {
                columnMap.put(aggregate.getOutput().getColumnId(i), column.getColumnId());
            }
        }
        return columnMap.size() > 0;
    }

    /**
     * Maps the columns that every function of the window partitions by, unless one of them marks the rows a SUBSAMPLE
     * keeps, which it decides over rows beyond a partition.
     */
    private boolean mapPartitionKeys(WindowPlan window) {
        columnMap.clear();
        final ObjList<WindowSpec> specs = window.getSpecs();
        for (int i = 0, n = specs.size(); i < n; i++) {
            if (specs.getQuick(i).isSubsampleKeepFlag()) {
                return false;
            }
        }
        final ObjList<BoundExpression> keys = specs.getQuick(0).getPartitionBy();
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (keys.getQuick(i) instanceof ColumnExpression column && column.isDirectReference()
                    && isPartitionKeyOfEverySpec(specs, column.getColumnId())) {
                columnMap.put(column.getColumnId(), column.getColumnId());
            }
        }
        return columnMap.size() > 0;
    }

    /**
     * Merges the outer filter's conjuncts after the inner filter's, which must reject a row before the outer predicate
     * evaluates it, into the outer filter over the inner filter's input; returns false, merging nothing, when either
     * predicate is unstable or the inner filter keeps the rows a SUBSAMPLE marks.
     */
    private boolean mergeInnerFilter(FilterPlan filter, FilterPlan inner) throws SqlException {
        if (isSubsampleKeepFilter(inner) || isUnstable(inner.getPredicate()) || isUnstable(filter.getPredicate())) {
            return false;
        }
        final BoundExpression outerPredicate = filter.getPredicate();
        tmpExpressions.clear();
        LogicalPlans.collectConjuncts(outerPredicate, tmpExpressions);
        BoundExpression combined = inner.getPredicate();
        for (int i = 0, n = tmpExpressions.size(); i < n; i++) {
            combined = context.getRewriter().combineConjunction(combined, tmpExpressions.getQuick(i), filter.getPosition());
        }
        tmpExpressions.clear();
        combined = context.getRewriter().preserveAndInAllFoldedColumns(outerPredicate, combined);
        filter.of(inner.getChild(), combined, filter.getPosition());
        filter.deriveOutput();
        return true;
    }

    /**
     * Moves the filter down the plan as far as it goes and returns the plan that replaces it. The filter crosses
     * column projections, whose columns it reads in their inputs, and sorts it does not reorder, merges with the
     * filters it meets, and hands the conjuncts it can move to the operator that stops it, see the
     * {@code pushDownFilterBelow} and {@code pushDownFilterInto} methods, which splice what remains back in place.
     */
    private LogicalPlan pushDownFilter(FilterPlan filter) throws SqlException {
        LogicalPlan result = filter;
        UnaryPlan parent = null;
        ProjectPlan crossedProject = null;
        boolean isOrderCrossed = false;
        while (true) {
            final UnaryPlan crossed;
            final BoundExpression predicate;
            switch (filter.getChild()) {
                case ProjectPlan project when !LogicalPlans.isColumnProjection(project) -> {
                    return pushDownFilterBelowComputedProjection(result, parent, filter, project);
                }
                // A projected timestamp CAST keeps scalar precision in its consumer's scope.
                case ProjectPlan project when !canPushThroughProjection(filter.getPredicate(), project) -> {
                    return pushDownFilterBelowProjection(result, parent, filter, project);
                }
                case ProjectPlan project -> {
                    crossed = project;
                    crossedProject = project;
                    // Remapping completes before edges change. The binder remains the sole
                    // owner of any prepared closure; the rule owns descriptions only.
                    predicate = context.getRewriter().remapColumns(filter.getPredicate(), project);
                }
                case FilterPlan inner -> {
                    if (!mergeInnerFilter(filter, inner)) {
                        return result;
                    }
                    continue;
                }
                case SortPlan sort when !LogicalPlans.isOrderIndependent(filter.getPredicate()) -> {
                    return pushDownFilterBelowSort(result, parent, filter, sort);
                }
                case SortPlan sort -> {
                    crossed = sort;
                    predicate = filter.getPredicate();
                    isOrderCrossed = true;
                }
                case JoinPlan join -> {
                    return pushDownFilterIntoJoin(result, parent, filter, join);
                }
                case SetOperationPlan operation -> {
                    return pushDownFilterIntoSetOperation(result, parent, filter, operation);
                }
                case AggregatePlan aggregate when !(aggregate.getChild() instanceof HorizonJoinPlan)
                        && aggregate.getReaderCount() == 0 -> {
                    return pushDownFilterBelowAggregate(result, parent, filter, aggregate);
                }
                case FillPlan fill -> {
                    return pushDownFilterBelowFill(result, parent, filter, fill);
                }
                case WindowPlan window -> {
                    return pushDownFilterBelowWindow(result, parent, filter, window);
                }
                case LatestByPlan latest -> {
                    return pushDownFilterBelowLatestBy(result, parent, filter, latest, crossedProject, isOrderCrossed);
                }
                // In particular, never change which rows LIMIT selects.
                default -> {
                    return result;
                }
            }
            filter.of(crossed.getChild(), predicate, filter.getPosition());
            filter.deriveOutput();
            crossed.replaceInput(0, filter);
            if (parent == null) {
                result = crossed;
            } else {
                parent.replaceInput(0, crossed);
            }
            parent = crossed;
        }
    }

    /**
     * Moves the conjuncts over the grouping keys below the aggregate: they drop whole groups.
     */
    private LogicalPlan pushDownFilterBelowAggregate(LogicalPlan result, UnaryPlan parent, FilterPlan filter, AggregatePlan aggregate) throws SqlException {
        if (!mapGroupingKeys(aggregate) || isUnstable(filter.getPredicate())) {
            return result;
        }
        final BoundExpressionRewriter rewriter = context.getRewriter();
        rewriter.splitConjuncts(splitGuardedConjunctionsOnTest(filter.getPredicate(), keyConjuncts), keyConjuncts, conjunctSplit);
        BoundExpression movable = conjunctSplit.getMatched();
        if (movable == null) {
            return result;
        }
        BoundExpression residual = conjunctSplit.getRemainder();
        if (rewriter.isPreservingViewSubqueries() && rewriter.hasAnyInAllFoldedColumns(movable)) {
            movable = rewriter.copy(movable);
            final ConstantExpression carrier = rewriter.extractUnretainedInAllColumns(movable, mappedColumnIds, null, movable.getPosition());
            if (carrier != null) {
                residual = rewriter.combineConstantFilter(residual, carrier, movable.getPosition());
            }
        }
        final BoundExpression remapped = rewriter.remapColumns(movable, columnMap);
        final FilterPlan pushed = filters.next().of(aggregate.getChild(), remapped, remapped.getPosition());
        aggregate.replaceInput(0, pushDownScopedFilter(pushed));
        return spliceResidual(result, parent, filter, aggregate, residual);
    }

    /**
     * Moves the conjuncts a computed projection lets through, see {@link #isComputedProjectionPushable}, below it, over
     * the expressions they read.
     */
    private LogicalPlan pushDownFilterBelowComputedProjection(LogicalPlan result, UnaryPlan parent, FilterPlan filter, ProjectPlan project) throws SqlException {
        final BoundExpressionRewriter rewriter = context.getRewriter();
        conjunctScope = project;
        try {
            rewriter.splitConjuncts(splitGuardedConjunctionsOnTest(filter.getPredicate(), computedProjectionConjuncts),
                    computedProjectionConjuncts, conjunctSplit);
        } finally {
            conjunctScope = null;
        }
        BoundExpression movable = conjunctSplit.getMatched();
        if (movable == null) {
            return result;
        }
        BoundExpression residual = conjunctSplit.getRemainder();
        ConstantExpression carrier = null;
        if (rewriter.isPreservingViewSubqueries() && rewriter.hasAnyInAllFoldedColumns(movable)) {
            movable = rewriter.copy(movable);
            inAllPushdownProject = project;
            try {
                carrier = rewriter.extractUnretainedInAllColumns(movable, computedProjectionColumnIds, null, movable.getPosition());
            } finally {
                inAllPushdownProject = null;
            }
        }
        final BoundExpression substituted = rewriter.trySubstituteProjection(movable, project);
        if (substituted == null) {
            return result;
        }
        if (carrier != null) {
            residual = rewriter.combineConstantFilter(residual, carrier, movable.getPosition());
        }
        final FilterPlan pushed = filters.next().of(project.getChild(), substituted, substituted.getPosition());
        project.replaceInput(0, pushDownScopedFilter(pushed));
        return spliceResidual(result, parent, filter, project, residual);
    }

    /**
     * Moves the conjuncts over the keys of the aggregate a keyed fill fills below the aggregate: the fill emits the same
     * buckets for each key that survives.
     */
    private LogicalPlan pushDownFilterBelowFill(LogicalPlan result, UnaryPlan parent, FilterPlan filter, FillPlan fill) throws SqlException {
        final LogicalPlan fillInput = fill.inputAt(0);
        if (!(fillInput instanceof AggregatePlan aggregate) || !mapGroupingKeys(aggregate)
                || !LogicalPlans.isOrderIndependent(filter.getPredicate())) {
            return result;
        }
        final BoundExpressionRewriter rewriter = context.getRewriter();
        rewriter.splitConjuncts(splitGuardedConjunctionsOnTest(filter.getPredicate(), keyConjuncts), keyConjuncts, conjunctSplit);
        BoundExpression movable = conjunctSplit.getMatched();
        if (movable == null) {
            return result;
        }
        BoundExpression residual = conjunctSplit.getRemainder();
        if (rewriter.isPreservingViewSubqueries() && rewriter.hasAnyInAllFoldedColumns(movable)) {
            movable = rewriter.copy(movable);
            final ConstantExpression carrier = rewriter.extractUnretainedInAllColumns(movable, mappedColumnIds, null, movable.getPosition());
            if (carrier != null) {
                residual = rewriter.combineConstantFilter(residual, carrier, movable.getPosition());
            }
        }
        final FilterPlan pushed = filters.next().of(fillInput, movable, movable.getPosition());
        fill.replaceInput(0, pushDownFilter(pushed));
        return spliceResidual(result, parent, filter, fill, residual);
    }

    /**
     * Moves the conjunct that selects keys of the LATEST BY, see {@link #latestKeySelector}, below it, unless the filter
     * crossed a sort on its way. Without one, the filter stays, and a sort the filter crossed through a column
     * projection by the designated timestamp ascending, which an unfiltered LATEST BY table scan already emits, reads
     * the filter directly.
     */
    private LogicalPlan pushDownFilterBelowLatestBy(
            LogicalPlan result,
            UnaryPlan parent,
            FilterPlan filter,
            LatestByPlan latest,
            ProjectPlan crossedProject,
            boolean isOrderCrossed
    ) throws SqlException {
        final BoundExpression selector = isOrderCrossed ? null : latestKeySelector(latest, filter, result);
        if (selector == null) {
            if (parent instanceof SortPlan sort && crossedProject != null && crossedProject.getChild() == sort
                    && latest.getChild() instanceof ScanPlan && PlanToFactoryRules.latestByScan(latest) != null) {
                if (sort.getColumnIds().size() == 1
                        && sort.getColumnIds().getQuick(0) == latest.getOutput().getTimestampColumnId()
                        && sort.getDirections().getQuick(0) == SortDirection.ASCENDING && sort.getNullPlacement(0) == null) {
                    crossedProject.replaceInput(0, filter);
                }
            }
            return result;
        }
        latest.replaceInput(0, filters.next().of(latest.inputAt(0), selector, selector.getPosition()));
        return spliceResidual(result, parent, filter, latest, context.getRewriter().removeConjunct(filter.getPredicate(), selector));
    }

    /**
     * Moves the conjuncts a column projection lets through, see {@link #canPushThroughProjection}, below it, over the
     * columns of its input, when the filter as a whole cannot cross it.
     */
    private LogicalPlan pushDownFilterBelowProjection(LogicalPlan result, UnaryPlan parent, FilterPlan filter, ProjectPlan project) throws SqlException {
        if (!LogicalPlans.isOrderIndependent(filter.getPredicate())) {
            return result;
        }
        final BoundExpressionRewriter rewriter = context.getRewriter();
        conjunctScope = project;
        try {
            rewriter.splitConjuncts(splitGuardedConjunctionsOnTest(filter.getPredicate(), projectionConjuncts),
                    projectionConjuncts, conjunctSplit);
        } finally {
            conjunctScope = null;
        }
        BoundExpression movable = conjunctSplit.getMatched();
        if (movable == null) {
            return result;
        }
        BoundExpression residual = conjunctSplit.getRemainder();
        if (rewriter.isPreservingViewSubqueries() && rewriter.hasAnyInAllFoldedColumns(movable)) {
            movable = rewriter.copy(movable);
            inAllPushdownProject = project;
            final ConstantExpression carrier;
            try {
                carrier = rewriter.extractUnretainedInAllColumns(movable, projectionColumnIds, null, movable.getPosition());
            } finally {
                inAllPushdownProject = null;
            }
            if (carrier != null) {
                residual = rewriter.combineConstantFilter(residual, carrier, movable.getPosition());
            }
        }
        final BoundExpression remapped = rewriter.remapColumns(movable, project);
        final FilterPlan pushed = filters.next().of(project.getChild(), remapped, remapped.getPosition());
        project.replaceInput(0, pushDownFilter(pushed));
        return spliceResidual(result, parent, filter, project, residual);
    }

    /**
     * Moves the conjuncts that do not depend on the row order below the sort, when the filter as a whole does.
     */
    private LogicalPlan pushDownFilterBelowSort(LogicalPlan result, UnaryPlan parent, FilterPlan filter, SortPlan sort) throws SqlException {
        context.getRewriter().splitConjuncts(filter.getPredicate(), ORDER_INDEPENDENT_CONJUNCTS, conjunctSplit);
        final BoundExpression movable = conjunctSplit.getMatched();
        if (movable == null) {
            return result;
        }
        final BoundExpression residual = conjunctSplit.getRemainder();
        final FilterPlan pushed = filters.next().of(sort.getChild(), movable, movable.getPosition());
        sort.replaceInput(0, pushDownFilter(pushed));
        return spliceResidual(result, parent, filter, sort, residual);
    }

    /**
     * Moves the conjuncts over keys that every function of the window partitions by below the window: they drop whole
     * partitions, so what the window computes over the rows it keeps stays the same.
     */
    private LogicalPlan pushDownFilterBelowWindow(LogicalPlan result, UnaryPlan parent, FilterPlan filter, WindowPlan window) throws SqlException {
        if (!mapPartitionKeys(window) || isUnstable(filter.getPredicate())) {
            return result;
        }
        final BoundExpressionRewriter rewriter = context.getRewriter();
        rewriter.splitConjuncts(splitGuardedConjunctionsOnTest(filter.getPredicate(), keyConjuncts), keyConjuncts, conjunctSplit);
        BoundExpression movable = conjunctSplit.getMatched();
        if (movable == null) {
            return result;
        }
        BoundExpression residual = conjunctSplit.getRemainder();
        if (rewriter.isPreservingViewSubqueries() && rewriter.hasAnyInAllFoldedColumns(movable)) {
            movable = rewriter.copy(movable);
            final ConstantExpression carrier = rewriter.extractUnretainedInAllColumns(movable, mappedColumnIds, null, movable.getPosition());
            if (carrier != null) {
                residual = rewriter.combineConstantFilter(residual, carrier, movable.getPosition());
            }
        }
        final FilterPlan pushed = filters.next().of(window.getChild(), movable, movable.getPosition());
        window.replaceInput(0, pushDownScopedFilter(pushed));
        return spliceResidual(result, parent, filter, window, residual);
    }

    /**
     * Reduces the steps whose NULL-extended rows the filter drops, see {@link #reduceSteps}, moves the conjuncts that
     * read one input of the join into that input, see {@link #pushSingleSourceJoinFilter}, keys the steps
     * on the equalities of the rest, see {@link #keyStepOnConjunct}, moves what remains to the earliest step that can
     * evaluate it, see {@link #hoistEarlierJoinConjunct}, and derives the filters the transitive facts of the filter
     * imply for the other inputs.
     */
    private LogicalPlan pushDownFilterIntoJoin(LogicalPlan result, UnaryPlan parent, FilterPlan filter, JoinPlan join) throws SqlException {
        final int firstReducible = firstReducibleStep(join);
        if (firstReducible > -1 && reduceSteps(join, filter.getPredicate(), join.getOrderedInputs().size() - 1, firstReducible)) {
            reduceFilteredSteps(join, firstReducible);
            pushStepFilters(join);
        }
        final int lastInput = join.getOrderedInputs().size() - 1;
        final BoundExpression residual = pushKeySubstitutedConjuncts(join, keySteps(join,
                pushSingleSourceJoinFilter(join, filter.getPredicate(), lastInput, hasUnstableStepFilter(join)), lastInput), lastInput);
        deriveTransitiveFiltersFromPushedPredicate(join, filter.getPredicate(), LogicalPlans.lastMasterNullingStep(join) >= 0);
        deriveEquivalentPushedFilters(join, filter.getPredicate());
        return spliceResidual(result, parent, filter, join, hoistEarlierJoinConjuncts(join, residual, lastInput + 1, false));
    }

    /**
     * Moves the conjuncts every branch of the set operation can take into the branches, see {@link #pushSetConjuncts},
     * when the set operation designates a timestamp.
     */
    private LogicalPlan pushDownFilterIntoSetOperation(LogicalPlan result, UnaryPlan parent, FilterPlan filter, SetOperationPlan operation) throws SqlException {
        final int timestampIndex = LogicalPlans.setTimestampIndex(operation);
        if (timestampIndex < 0) {
            return result;
        }
        return spliceResidual(result, parent, filter, operation, pushSetConjuncts(operation, filter.getPredicate(), timestampIndex));
    }

    private LogicalPlan pushDownFilters(LogicalPlan root) throws SqlException {
        isLatestKeyScope = true;
        return pushDownFilters0(root);
    }

    private LogicalPlan pushDownFilters0(LogicalPlan plan) throws SqlException {
        final boolean wasLatestKeyScope = isLatestKeyScope;
        final LogicalPlan outerLimit = latestKeyLimit;
        final SortPlan outerSort = latestKeySort;
        switch (plan) {
            case LimitPlan limit -> {
                latestKeyLimit = latestKeySort == null ? limit : null;
                isLatestKeyScope &= latestKeyLimit != null;
            }
            case SortPlan sort -> latestKeySort = sort;
            case FilterPlan _ -> {
            }
            case ProjectPlan project -> isLatestKeyScope &= LogicalPlans.isColumnProjection(project);
            default -> isLatestKeyScope = false;
        }
        try {
            plan.rewriteInputs(inputFilterPushdown);
        } finally {
            isLatestKeyScope = wasLatestKeyScope;
            latestKeyLimit = outerLimit;
            latestKeySort = outerSort;
        }
        // One postorder visit per original node; only the newly exposed adjacent
        // boundaries are reconsidered after moving this filter.
        if (plan instanceof FilterPlan filter) {
            return pushDownFilter(filter);
        }
        if (plan instanceof AggregatePlan aggregate) {
            aggregateInputOrder.removeInputOrder(aggregate);
        }
        return plan;
    }

    private LogicalPlan pushDownScopedFilter(FilterPlan filter) throws SqlException {
        final boolean wasLatestKeyScope = isLatestKeyScope;
        isLatestKeyScope = false;
        try {
            return pushDownFilter(filter);
        } finally {
            isLatestKeyScope = wasLatestKeyScope;
        }
    }

    /**
     * Pushes key filters and single-source ON/WHERE conjuncts into the inputs of a join {@link JoinOrdering} ordered,
     * hoists conjuncts to the earliest step that can evaluate them and derives transitive filters over equi-join keys.
     */
    private LogicalPlan pushJoinFilters(LogicalPlan plan) throws SqlException {
        if (!(plan instanceof JoinPlan join)) {
            return plan;
        }
        final int firstReducible = firstReducibleStep(join);
        if (firstReducible > -1) {
            reduceFilteredSteps(join, firstReducible);
        }
        pushStepFilters(join);
        deriveTransitiveFilters(join, null);
        join.getFilterConjuncts().clear();
        join.getFilterConjunctOrigins().clear();
        return plan;
    }

    /**
     * Pushes the predicate, bound over the operation's column at {@code timestampIndex}, into the branch when the
     * branch reads that column at the operation's type, rewrites it over the branch's column when the operation widens
     * a coarser temporal type there and the predicate reads the column only as an instant, see
     * {@link BranchPrecisionRewrite}, or pushes false when the branch reads it at the NULL type and the predicate
     * rejects NULL, see {@link NullRowEvaluator#isNullRejecting}; returns whether the branch took it.
     */
    private boolean pushSetBranch(SetOperationPlan operation, int branchIndex, BoundExpression predicate, int timestampIndex) throws SqlException {
        final LogicalPlan branch = operation.inputAt(branchIndex);
        final OutputSchema output = operation.getOutput();
        final int type = output.getColumnType(timestampIndex);
        final int branchType = branch.getOutput().getColumnType(timestampIndex);
        final BoundExpression replacement;
        if (branchType == type) {
            // Copying descriptions leaves the other branch and any retained residual's preparation untouched.
            columnMap.clear();
            columnMap.put(output.getColumnId(timestampIndex), branch.getOutput().getColumnId(timestampIndex));
            replacement = context.getRewriter().copyRemappedColumns(predicate, columnMap);
        } else if (BranchPrecisionRewrite.isWidenedTemporal(branchType, type)) {
            replacement = branchPrecision.rewrite(predicate, output.getColumnId(timestampIndex), branch.getOutput(), timestampIndex);
            if (replacement == null) {
                return false;
            }
        } else if (ColumnType.isNull(branchType) && nullRowEvaluator.isNullRejecting(predicate)) {
            replacement = context.getRewriter().newFalseConstant(predicate.getPosition());
        } else {
            return false;
        }
        final FilterPlan pushed = filters.next().of(branch, replacement, predicate.getPosition());
        if (!isSetBranchSelectionBarrier(branch)) {
            operation.replaceInput(branchIndex, pushDownScopedFilter(pushed));
            return true;
        }
        // A row-selection barrier keeps the filter above the whole branch, as one with the conjuncts pushed before.
        if (branch instanceof FilterPlan inner) {
            mergeInnerFilter(pushed, inner);
        }
        operation.replaceInput(branchIndex, pushed);
        return true;
    }

    /**
     * Pushes the conjunct into both branches of {@link #pushedSetOperation} when it is stable and reads only the
     * column at {@link #pushedSetTimestampIndex}; returns whether both branches took it.
     */
    private boolean pushSetConjunct(BoundExpression conjunct) throws SqlException {
        final SetOperationPlan operation = pushedSetOperation;
        final int timestampIndex = pushedSetTimestampIndex;
        if (!isSetConjunctPushable(conjunct)) {
            return false;
        }
        final boolean isLeftPushed = pushSetBranch(operation, 0, conjunct, timestampIndex);
        final boolean isRightPushed = pushSetBranch(operation, 1, conjunct, timestampIndex);
        return isLeftPushed && isRightPushed;
    }

    /**
     * Whether {@link #pushSetConjunct} tries the conjunct on the branches of {@link #pushedSetOperation}: it reads only
     * the designated timestamp and holds one value per execution.
     */
    private boolean isSetConjunctPushable(BoundExpression conjunct) {
        return !isUnstable(conjunct) && singleColumnId(conjunct) == pushedSetOperation.getOutput().getColumnId(pushedSetTimestampIndex);
    }

    /**
     * Pushes each conjunct of the predicate that can reach both branches of the set operation, see
     * {@link #pushSetConjunct}, and returns the conjuncts that stay above it.
     */
    private BoundExpression pushSetConjuncts(SetOperationPlan operation, BoundExpression predicate, int timestampIndex) throws SqlException {
        // A branch can be a set operation itself, whose pushdown re-enters here before the outer conjuncts are done.
        final SetOperationPlan outerOperation = pushedSetOperation;
        final int outerTimestampIndex = pushedSetTimestampIndex;
        pushedSetOperation = operation;
        pushedSetTimestampIndex = timestampIndex;
        try {
            return context.getRewriter().retainConjunctsPreservingInAll(splitGuardedConjunctions(predicate, setTargets, true), unpushedSetConjuncts);
        } finally {
            pushedSetOperation = outerOperation;
            pushedSetTimestampIndex = outerTimestampIndex;
        }
    }

    /**
     * Pushes each conjunct of the predicate, which filters the rows of the step at ordered position {@code lastInput},
     * that reads one input of the join into that input when {@link #joinConjunctTarget} lets it, and returns the
     * conjuncts that stay. A conjunct that may fail on a column value stays when {@code isFallibleKept}, behind an
     * unstable one that stays, as {@link #mergeInnerFilter} keeps it, and when it reads a side that a step a filter
     * reduced NULL-extended as written, see {@link #reducedDropPosition}.
     */
    private BoundExpression pushSingleSourceJoinFilter(JoinPlan join, BoundExpression predicate, int lastInput, boolean isFallibleKept) throws SqlException {
        if (predicate == null) {
            return null;
        }
        splitJoin = join;
        splitLastInput = lastInput;
        isSplitFallibleKept = isFallibleKept;
        try {
            predicate = splitGuardedConjunctions(predicate, joinInputTargets, true);
        } finally {
            splitJoin = null;
        }
        final int base = joinConjunctTargets.size();
        tmpExpressions.clear();
        LogicalPlans.collectConjuncts(predicate, tmpExpressions);
        for (int i = 0, n = tmpExpressions.size(); i < n; i++) {
            final BoundExpression conjunct = tmpExpressions.getQuick(i);
            final int target = singleSourceTarget(conjunct, join, lastInput, isFallibleKept);
            isFallibleKept |= target < 0 && isUnstable(conjunct);
            joinConjunctTargets.add(target);
        }
        tmpExpressions.clear();
        BoundExpression residual = selectJoinConjuncts(predicate, base, -1);
        final BoundExpressionRewriter rewriter = context.getRewriter();
        final boolean isPreservingView = rewriter.isPreservingViewSubqueries();
        ConstantExpression foreignCarrier = null;
        final ObjList<JoinInput> inputs = join.getInputs();
        for (int i = 0, n = inputs.size(); i < n; i++) {
            final JoinInput input = inputs.getQuick(i);
            BoundExpression pushed = selectJoinConjuncts(predicate, base, i);
            if (isPreservingView && pushed != null && rewriter.hasAnyInAllFoldedColumns(pushed)) {
                pushed = rewriter.copy(pushed);
                inAllTargetOutput = input.getSourceOutput();
                try {
                    foreignCarrier = rewriter.extractUnretainedInAllColumns(
                            pushed,
                            targetOutputColumnIds,
                            foreignCarrier,
                            predicate.getPosition()
                    );
                } finally {
                    inAllTargetOutput = null;
                }
            }
            pushSourceJoinFilter(input, pushed);
        }
        if (foreignCarrier != null) {
            residual = rewriter.combineConstantFilter(residual, foreignCarrier, predicate.getPosition());
        }
        joinConjunctTargets.setPos(base);
        return residual;
    }

    /**
     * Returns whether the filter moved below the input's top operator.
     */
    private boolean pushSourceJoinFilter(JoinInput occurrence, BoundExpression predicate) throws SqlException {
        if (predicate == null) {
            return false;
        }
        final LogicalPlan input = occurrence.getInput();
        assert input != null;
        final FilterPlan filter = filters.next().of(input, predicate, predicate.getPosition());
        final LogicalPlan pushed = pushDownScopedFilter(filter);
        occurrence.setInput(pushed);
        return pushed != filter;
    }

    /**
     * Pushes the filters of the steps of the join into its inputs: key filters, the conjuncts of the filter after each
     * step and those of the ON clause of each INNER or CROSS step, hoisting what stays to the earliest step that can
     * evaluate it, then keys the steps on the equalities left among them and on those their keys imply, see
     * {@link #keyStep}.
     */
    private void pushStepFilters(JoinPlan join) throws SqlException {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = 0, n = ordered.size(); i < n; i++) {
            final JoinInput step = ordered.getQuick(i);
            final BoundExpression keyFilter = step.getKeyFilter();
            if (keyFilter != null) {
                step.setKeyFilter(null);
                if (pushSourceJoinFilter(step, keyFilter) && step.isSubquery()) {
                    unqualifyFilteredKeys(step, keyFilter);
                }
            }
            // WHERE conjuncts go to their sources before inner ON conjuncts.
            step.setPostJoinFilter(pushSingleSourceJoinFilter(join, step.getPostJoinFilter(), i, false));
            if (!step.getJoinType().isBarrier()) {
                final boolean isReduced = step.getReducedJoinType() != null;
                step.setOnResidual(hoistEarlierJoinConjuncts(join, pushSingleSourceJoinFilter(join, step.getOnResidual(), i, isReduced), i, isReduced));
                step.setPostJoinFilter(hoistEarlierJoinConjuncts(join, step.getPostJoinFilter(), i, false));
            }
        }
        for (int i = 1, n = ordered.size(); i < n; i++) {
            final JoinInput step = ordered.getQuick(i);
            step.setPostJoinFilter(keySteps(join, step.getPostJoinFilter(), i));
            if (!step.getJoinType().isBarrier()) {
                step.setOnResidual(keySteps(join, step.getOnResidual(), i));
                keyStepsOnKeys(join, i);
            }
        }
        for (int i = 1, n = ordered.size(); i < n; i++) {
            final JoinInput step = ordered.getQuick(i);
            step.setPostJoinFilter(pushKeySubstitutedConjuncts(join, step.getPostJoinFilter(), i));
            if (!step.getJoinType().isBarrier()) {
                step.setOnResidual(pushKeySubstitutedConjuncts(join, step.getOnResidual(), i));
            }
        }
    }

    /**
     * Moves the conjunct, which the step at {@link #substitutedPosition} of {@link #substitutedJoin} filters with, into
     * the input of the INNER step at the last position it reads, when it reads only that input once each master column
     * of a key of the step reads as the key's slave column: every row the step joins holds the same value in both, as
     * their keys match the values {@code =} pairs, see {@link LogicalPlans#isKeyMatchType}, and the columns share one
     * type. The conjunct must be stable, independent of row order and unable to fail on a column value, as the input
     * evaluates it on rows the join drops, and no step up to its position may NULL-extend the input, see
     * {@link LogicalPlans#canPushJoinFilter}. Returns whether the conjunct moved.
     */
    private boolean pushKeySubstitutedConjunct(BoundExpression conjunct) throws SqlException {
        final int position = keySubstitutionPosition(conjunct);
        if (position < 0) {
            return false;
        }
        final JoinInput step = substitutedJoin.getOrderedInputs().getQuick(position);
        final BoundExpression substituted = context.getRewriter().copyRemappedColumns(conjunct, columnMap);
        if (pushSourceJoinFilter(step, substituted) && step.isSubquery()) {
            unqualifyFilteredKeys(step, substituted);
        }
        return true;
    }

    /**
     * The position of the step whose input {@link #pushKeySubstitutedConjunct} moves the conjunct into, or -1 when it
     * stays; fills {@link #columnMap} with the columns the conjunct reads in their substitutes there.
     */
    private int keySubstitutionPosition(BoundExpression conjunct) {
        if (isUnstable(conjunct) || !LogicalPlans.isOrderIndependent(conjunct) || Fallibility.mayFailOnColumnValue(conjunct)) {
            return -1;
        }
        final JoinPlan join = substitutedJoin;
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        final int position = latestJoinPosition(conjunct, join);
        if (position < 1 || position > substitutedPosition) {
            return -1;
        }
        final JoinInput step = ordered.getQuick(position);
        final ObjList<JoinKey> keys = step.getKeys();
        if (step.getJoinType() != JoinKind.INNER || keys.size() == 0
                || !LogicalPlans.canPushJoinFilter(ordered, position, substitutedPosition)) {
            return -1;
        }
        final OutputSchema output = join.getOutput();
        columnMap.clear();
        for (int k = 0, n = keys.size(); k < n; k++) {
            final JoinKey key = keys.getQuick(k);
            final int masterType = output.getColumnType(output.getColumnIndexById(key.getMasterColumnId()));
            if (masterType == output.getColumnType(output.getColumnIndexById(key.getSlaveColumnId()))
                    && LogicalPlans.isKeyMatchType(masterType, masterType)) {
                columnMap.put(key.getMasterColumnId(), key.getSlaveColumnId());
            }
        }
        return columnMap.size() == 0 || isKeyComparison(conjunct) || !readsOnlyKeyedInput(conjunct, step.getSourceOutput()) ? -1 : position;
    }

    /**
     * Moves each conjunct of the predicate, which the step at {@code position} filters with, that reads one input once
     * master key columns read as slave key columns, see {@link #pushKeySubstitutedConjunct}, and returns those that stay.
     * A conjunct it moves into an input that holds a join moves on into that join, which runs this method for the inner
     * join before the next conjunct of this one, so the method restores the join and position it replaced.
     */
    private BoundExpression pushKeySubstitutedConjuncts(JoinPlan join, BoundExpression predicate, int position) throws SqlException {
        if (predicate == null) {
            return null;
        }
        final JoinPlan previousJoin = substitutedJoin;
        final int previousPosition = substitutedPosition;
        substitutedJoin = join;
        substitutedPosition = position;
        try {
            return context.getRewriter().retainConjunctsPreservingInAll(splitGuardedConjunctions(predicate, substitutionTargets, false), unsubstitutedJoinConjuncts);
        } finally {
            substitutedJoin = previousJoin;
            substitutedPosition = previousPosition;
        }
    }

    /**
     * Whether the conjunct compares two columns that {@link #columnMap} pairs, a key's own equality.
     */
    private boolean isKeyComparison(BoundExpression conjunct) {
        if (conjunct instanceof FunctionExpression call && call.getArgumentCount() == 2
                && call.argumentAt(0) instanceof ColumnExpression left && call.argumentAt(1) instanceof ColumnExpression right) {
            return columnMap.get(left.getColumnId()) == right.getColumnId() || columnMap.get(right.getColumnId()) == left.getColumnId();
        }
        return false;
    }

    /**
     * Whether every column the expression reads is a column of {@code input} or a master key column that
     * {@link #columnMap} maps to one, and it reads no sub-query; maps each column of {@code input} it reads to itself.
     */
    private boolean readsOnlyKeyedInput(BoundExpression expression, OutputSchema input) {
        if (expression instanceof ColumnExpression column) {
            final int columnId = column.getColumnId();
            if (columnMap.keyIndex(columnId) < 0) {
                return true;
            }
            if (input.getColumnIndexById(columnId) < 0) {
                return false;
            }
            columnMap.put(columnId, columnId);
            return true;
        }
        if (expression instanceof FunctionExpression call) {
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                if (!readsOnlyKeyedInput(call.argumentAt(i), input)) {
                    return false;
                }
            }
        }
        return !(expression instanceof CursorExpression);
    }

    /**
     * Filters the master of each ASOF or LT step up to ordered position {@code lastInput}, instead of repeating a key,
     * see {@link #filterRepeatedKeys}, when the conjunct, which filters the rows of the step at that position, drops
     * every row that holds NULL in the columns of the step, whatever its other columns hold, see
     * {@link #isSideRejected}: so it drops each master row without a match, and any row that a later step NULL-extends
     * in its place. A SPLICE step pairs the rows of its input with the master rows that remain, so no step before it
     * reduces. {@link #joinPositionReads} collected the positions the conjunct reads. Returns whether a step changed.
     */
    private boolean reduceRepeatedKeys(JoinPlan join, BoundExpression conjunct, int lastInput, int firstReducible) throws SqlException {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        boolean isReduced = false;
        for (int i = lastInput, first = Math.max(firstReducible, firstReadPosition); i >= first; i--) {
            final JoinInput step = ordered.getQuick(i);
            if (step.getJoinType() == JoinKind.SPLICE) {
                break;
            }
            if (i <= lastReadPosition && repeatedKeyIndex(join, step) > -1
                    && (firstReadPosition == lastReadPosition ? nullRowEvaluator.isNullRejecting(conjunct) : isSideRejected(conjunct, i, false))) {
                filterRepeatedKeys(join, i);
                isReduced = true;
            }
        }
        return isReduced;
    }

    /**
     * Reduces each step of the join that a filter can reduce, the first of which {@code firstReducible} is, up to
     * ordered position {@code lastInput} that NULL-extends only rows the predicate, which filters the rows of the step
     * at that position, drops: a conjunct drops the rows that the step NULL-extends on its master side, or on its own
     * side, when it rejects the NULL of every column of that side it reads, whatever its other columns hold, see
     * {@link NullRowEvaluator#isNullRejecting}, {@link JoinInput#dropMasterNullExtension} and
     * {@link JoinInput#dropSlaveNullExtension}. The steps in between pass such a row on with those columns NULL, or
     * drop it and, when they are RIGHT or FULL, NULL-extend the rows it matched, whose columns are NULL too; a SPLICE
     * step pairs the rows of its input with the master rows that remain, so no step before it reduces. An OUTER CROSS
     * step joins as a CROSS step, and an OUTER LEFT step as a LEFT step, once the outer step before it NULL-extends no
     * master row. A step reduced to INNER or CROSS filters the rows it joins with its ON residual. The ASOF and LT
     * steps reduce as {@link #reduceRepeatedKeys} says. Returns whether a step changed.
     */
    private boolean reduceSteps(JoinPlan join, BoundExpression predicate, int lastInput, int firstReducible) throws SqlException {
        if (predicate instanceof FunctionExpression call && call.isAnd()) {
            boolean isReduced = false;
            for (int i = 0, n = call.getArgumentCount(); i < n; i++) {
                isReduced |= reduceSteps(join, call.argumentAt(i), lastInput, firstReducible);
            }
            return isReduced;
        }
        walkedJoin = join;
        firstMasterPosition = NO_POSITION;
        firstReadPosition = NO_POSITION;
        lastMasterPosition = NO_POSITION;
        lastReadPosition = NO_POSITION;
        try {
            predicate.walk(joinPositionReads);
            if (firstReadPosition < 0) {
                return false;
            }
            final boolean isReduced = reduceRepeatedKeys(join, predicate, lastInput, firstReducible);
            return reduceReadOuterJoins(join, predicate, lastInput, firstReducible) || isReduced;
        } finally {
            walkedJoin = null;
        }
    }

    /**
     * The ordered position from which a conjunct that may fail on a column value, see
     * {@link Fallibility#mayFailOnColumnValue}, filters the rows of the join, or 0 when any position does. A filter
     * after a step that a filter reduced, see {@link JoinInput#getReducedJoinType}, read as written only the rows the
     * step joined, in the order its conjuncts are written: a step written RIGHT dropped the rows of its master that it
     * matched no row with, one written LEFT those of its own input, and one written FULL dropped none, but the
     * conjuncts written before the conjunct, which the join may evaluate elsewhere, filtered the rows of both sides
     * before it. A conjunct that reads the master of a step reduced from RIGHT, the input of one reduced from LEFT or
     * either side of one reduced from FULL therefore filters no rows before the step joins them with every input
     * written up to it, wherever the join orders those inputs: the step joins the inputs written before it as its
     * master.
     */
    private int reducedDropPosition(BoundExpression conjunct, JoinPlan join) {
        final ObjList<JoinInput> inputs = join.getInputs();
        int lastReduced = inputs.size() - 1;
        while (lastReduced > 0 && inputs.getQuick(lastReduced).getReducedJoinType() == null) {
            lastReduced--;
        }
        if (lastReduced < 1) {
            return 0;
        }
        walkedJoin = join;
        firstReadSource = NO_POSITION;
        lastReadSource = NO_POSITION;
        try {
            conjunct.walk(joinSourceReads);
        } finally {
            walkedJoin = null;
        }
        if (firstReadSource < 0) {
            return 0;
        }
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        int joinedPosition = 0;
        int dropPosition = 0;
        for (int i = 0; i <= lastReduced; i++) {
            final JoinInput input = inputs.getQuick(i);
            joinedPosition = Math.max(joinedPosition, ordered.indexOf(input));
            final JoinKind reducedType = input.getReducedJoinType();
            if (reducedType == JoinKind.RIGHT_OUTER && firstReadSource < i
                    || reducedType == JoinKind.LEFT_OUTER && firstReadSource <= i && i <= lastReadSource
                    || reducedType == JoinKind.FULL_OUTER && firstReadSource <= i) {
                dropPosition = joinedPosition;
            }
        }
        return dropPosition;
    }

    /**
     * Reduces the outer steps that NULL-extend a side the conjunct reads, see {@link #reduceSteps}, once
     * {@link #joinPositionReads} collected the positions it reads. A conjunct that keeps a row whose every column is
     * NULL rejects the NULL of no side.
     */
    private boolean reduceReadOuterJoins(JoinPlan join, BoundExpression conjunct, int lastInput, int firstReducible) throws SqlException {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        boolean isNullRejecting = false;
        boolean isReduced = false;
        for (int i = lastInput, first = Math.max(firstReducible, Math.min(firstMasterPosition + 1, firstReadPosition)); i >= first; i--) {
            final JoinInput step = ordered.getQuick(i);
            final JoinKind type = step.getJoinType();
            if (type == JoinKind.SPLICE) {
                break;
            }
            final boolean isMasterRead = type.isMasterNulling() && firstMasterPosition < i;
            final boolean isSlaveRead = type.isOuter() && type.isSlaveNulling() && firstReadPosition <= i && i <= lastReadPosition;
            if (!isMasterRead && !isSlaveRead) {
                continue;
            }
            if (!isNullRejecting && !nullRowEvaluator.isNullRejecting(conjunct)) {
                break;
            }
            isNullRejecting = true;
            final boolean isMasterRejected = isMasterRead && (lastMasterPosition < i || isSideRejected(conjunct, i, true));
            final boolean isSlaveRejected = isSlaveRead && (firstReadPosition == lastReadPosition || isSideRejected(conjunct, i, false));
            if (isSlaveRejected) {
                step.dropSlaveNullExtension();
            }
            if (isMasterRejected) {
                // the reader follows the outer step past INNER steps, so find it while the step is still outer
                final int readerPosition = masterNullingReader(ordered, i);
                step.dropMasterNullExtension();
                final JoinInput reader = readerPosition < 0 ? null : ordered.getQuick(readerPosition);
                if (reader != null && reader.getJoinType() == JoinKind.OUTER_CROSS) {
                    reader.setJoinType(JoinKind.CROSS);
                } else if (reader != null) {
                    reader.setJoinType(JoinKind.LEFT_OUTER);
                    // the conjunct reads the master side of the outer step, which the reader joins after
                    assert firstReadPosition <= readerPosition;
                    if (readerPosition <= lastReadPosition
                            && (firstReadPosition == lastReadPosition || isSideRejected(conjunct, readerPosition, false))) {
                        reader.dropSlaveNullExtension();
                        filterReducedStep(reader);
                    }
                }
            }
            if (!isMasterRejected && !isSlaveRejected) {
                continue;
            }
            isReduced = true;
            filterReducedStep(step);
        }
        return isReduced;
    }

    /**
     * Reduces the steps that the filters of the steps of the join after them drop the NULL-extended rows of, see
     * {@link #reduceSteps}: from the last step, so that the ON clause of a step reduced to INNER filters too.
     */
    private void reduceFilteredSteps(JoinPlan join, int firstReducible) throws SqlException {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = ordered.size() - 1; i >= firstReducible; i--) {
            final JoinInput step = ordered.getQuick(i);
            final BoundExpression onResidual = step.getOnResidual();
            if (step.getPostJoinFilter() != null) {
                reduceSteps(join, step.getPostJoinFilter(), i, firstReducible);
            }
            if (onResidual != null && !step.getJoinType().isBarrier()) {
                reduceSteps(join, onResidual, i, firstReducible);
            }
        }
    }

    /**
     * The input of the join {@link #pushSingleSourceJoinFilter} moves the conjunct into, or -1 when it stays: one that
     * may fail on a column value stays when {@code isFallibleKept}, and when it reads rows that a step a filter reduced
     * dropped, see {@link #reducedDropPosition}.
     */
    private int singleSourceTarget(BoundExpression conjunct, JoinPlan join, int lastInput, boolean isFallibleKept) {
        final int target = joinConjunctTarget(conjunct, join, lastInput);
        return target >= 0 && Fallibility.mayFailOnColumnValue(conjunct)
                && (isFallibleKept || reducedDropPosition(conjunct, join) > 0) ? -1 : target;
    }

    private BoundExpression selectJoinConjuncts(BoundExpression predicate, int base, int source) throws SqlException {
        joinConjunctIndex = base;
        selectedJoinSource = source;
        return context.getRewriter().retainConjuncts(predicate, selectedJoinConjuncts);
    }

    /**
     * {@link #splitGuardedConjunctions} for one conjunct.
     */
    private BoundExpression splitGuardedConjunction(BoundExpression conjunct, ConjunctTarget targets, boolean isWholeTargetShared) throws SqlException {
        if (!isGuardedConjunction(conjunct) || isWholeTargetShared && targets.targetOf(conjunct) >= 0) {
            return conjunct;
        }
        final BoundExpressionRewriter rewriter = context.getRewriter();
        final BoundExpression guard = GuardedFilterFunctionFactory.guardOf((FunctionExpression) conjunct);
        try {
            LogicalPlans.collectConjuncts(GuardedFilterFunctionFactory.filterOf((FunctionExpression) conjunct), guardedConjuncts);
            boolean isSplit = false;
            for (int i = 0, n = guardedConjuncts.size(); i < n; i++) {
                final int target = targets.targetOf(rewriter.probeGuardedFilter(guard, guardedConjuncts.getQuick(i)));
                guardedConjunctTargets.add(target);
                isSplit |= target != guardedConjunctTargets.getQuick(0);
            }
            if (!isSplit) {
                return conjunct;
            }
            for (int i = 0, n = guardedConjuncts.size(); i < n; i++) {
                final BoundExpression guarded = guardedConjuncts.getQuick(i);
                final int target = guardedConjunctTargets.getQuick(i);
                final int keyIndex = guardedPartIndexes.keyIndex(target);
                if (keyIndex > -1) {
                    guardedPartIndexes.putAt(keyIndex, target, guardedParts.size());
                    guardedParts.add(guarded);
                } else {
                    final int partIndex = guardedPartIndexes.valueAt(keyIndex);
                    guardedParts.setQuick(partIndex, rewriter.combineConjunction(guardedParts.getQuick(partIndex), guarded, guarded.getPosition()));
                }
            }
            BoundExpression split = null;
            for (int p = 0, n = guardedParts.size(); p < n; p++) {
                final BoundExpression part = guardedParts.getQuick(p);
                split = rewriter.combineConjunction(split, rewriter.newGuardedFilter(split == null ? guard : rewriter.copy(guard), part),
                        part.getPosition());
            }
            split = rewriter.preserveAndInAllFoldedColumns(GuardedFilterFunctionFactory.filterOf((FunctionExpression) conjunct), split);
            if (conjunct.hasInAllFoldedColumns() && split != null
                    && !(split instanceof ConstantExpression constant && constant.getLongValue() == 0 && !constant.isInAllFolded())) {
                split = rewriter.copy(split);
                split.copyInAllFoldedColumnsFrom(conjunct);
            }
            return split;
        } finally {
            guardedConjuncts.clear();
            guardedConjunctTargets.clear();
            guardedPartIndexes.clear();
            guardedParts.clear();
        }
    }

    /**
     * The predicate with each guarded filter over several conjuncts, see {@link #isGuardedConjunction}, that stays while
     * the conjuncts under its guard would not all stay or all go to one place split into a guarded filter per place they
     * go, over the conjuncts that go there in their order: the caller moves and keeps the parts as it would move and keep
     * the guarded conjuncts one by one. The targets give the place of a conjunct, -1 where it stays, and must not move
     * what they see; {@code isWholeTargetShared} when each conjunct under the guard of a guarded filter that goes
     * somewhere whole goes to the same place. The first part keeps the guard and the others take copies of it. The
     * predicate itself when none splits. The targets read each conjunct under the guard as the guarded filter over it
     * alone through one probe, see {@link BoundExpressionRewriter#probeGuardedFilter}, so that finding where the
     * conjuncts go takes no node, and a split gathers the conjuncts of each place in one pass over them.
     */
    private BoundExpression splitGuardedConjunctions(BoundExpression predicate, ConjunctTarget targets, boolean isWholeTargetShared) throws SqlException {
        if (!(predicate instanceof FunctionExpression call) || !call.isAnd()) {
            return predicate == null ? null : splitGuardedConjunction(predicate, targets, isWholeTargetShared);
        }
        try {
            LogicalPlans.collectConjuncts(call, splitConjuncts);
            boolean isChanged = false;
            for (int i = 0, n = splitConjuncts.size(); i < n; i++) {
                final BoundExpression conjunct = splitConjuncts.getQuick(i);
                final BoundExpression split = splitGuardedConjunction(conjunct, targets, isWholeTargetShared);
                splitConjuncts.setQuick(i, split);
                isChanged |= split != conjunct;
            }
            return isChanged ? context.getRewriter().replaceConjuncts(call, splitConjuncts) : call;
        } finally {
            splitConjuncts.clear();
        }
    }

    /**
     * {@link #splitGuardedConjunctions(BoundExpression, ConjunctTarget, boolean)} with the conjuncts the test passes going below
     * the boundary and the others staying.
     */
    private BoundExpression splitGuardedConjunctionsOnTest(BoundExpression predicate, ConjunctTest test) throws SqlException {
        splitTest = test;
        try {
            return splitGuardedConjunctions(predicate, testTargets, true);
        } finally {
            splitTest = null;
        }
    }

    private int singleColumnId(BoundExpression expression) {
        singleColumnId = -1;
        expression.walk(singleColumnReads);
        return singleColumnId;
    }

    @FunctionalInterface
    private interface ConjunctTarget {
        int targetOf(BoundExpression conjunct) throws SqlException;
    }
}
