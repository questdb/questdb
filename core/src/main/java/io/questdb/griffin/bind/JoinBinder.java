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

package io.questdb.griffin.bind;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.CharacterStoreEntry;
import io.questdb.griffin.CompilerTemporaries;
import io.questdb.griffin.HintArguments;
import io.questdb.griffin.OperatorExpression;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.SqlHints;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.plan.logical.AggregatePlan;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.Fallibility;
import io.questdb.griffin.plan.logical.FilterPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.JoinDependency;
import io.questdb.griffin.plan.logical.JoinEquality;
import io.questdb.griffin.plan.logical.JoinGraph;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PhysicalProperties;
import io.questdb.griffin.plan.logical.PlanReadIds;
import io.questdb.griffin.plan.logical.PlanVisitor;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.griffin.plan.logical.SetOperationKind;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.SortPlan;
import io.questdb.griffin.plan.logical.Subquery;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.griffin.plan.logical.UnaryPlan;
import io.questdb.griffin.plan.logical.UnnestSpec;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceIntHashMap;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.CommonUtils;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.griffin.bind.BindContext.*;

final class JoinBinder implements Mutable {
    // Maximum subquery row count kept as an IN-cursor set filter over an indexed SYMBOL column so small lookups
    // still use SYMBOL_SUBQUERY index scans while larger subqueries lower to parallel hash semi-joins.
    private static final long MAX_INDEXED_SYMBOL_SET_ROWS = 2_048;
    private final IntList windowOuterIds = new IntList();
    private final PlanReadIds windowOuterReads = new PlanReadIds();
    private boolean hasCorrelatedWindow;
    // stops at a window whose subtree reads an outer column, which a correlated value sub-query does not compute
    private final PlanVisitor correlatedWindowSearch = plan -> {
        if (plan instanceof WindowPlan && windowOuterReads.isOuterReadBy(plan, windowOuterIds)) {
            hasCorrelatedWindow = true;
            return TreeWalk.STOP;
        }
        return TreeWalk.CONTINUE;
    };
    private final SqlBinder binder;
    private final CairoConfiguration configuration;
    private final BindContext ctx;
    private final DisjunctionFactoring disjunctionFactoring;
    private final IntHashSet deferredJoinInputs = new IntHashSet();
    // the inputs of the ASOF and LT steps whose ON clause binding wraps in a filter, and in filteredTemporalSteps those
    // steps, stacked by the joins being bound, so that unbindJoinGraph() can restore them
    private final ObjList<LogicalPlan> filteredTemporalInputs = new ObjList<>();
    private final IntList filteredTemporalSteps;
    private final IntHashSet forwardLeftJoinInputs = new IntHashSet();
    /**
     * The inputs of the join whose plan hints {@link #resolvePlanHints} resolves, by the name of the sub-query they join.
     */
    private final LowerCaseCharSequenceIntHashMap hintBlocks = new LowerCaseCharSequenceIntHashMap();
    /**
     * Per open parenthesis of the leading hint being resolved, how many operands the group has so far.
     */
    private final IntList hintGroups;
    /**
     * The inputs of the join whose plan hints {@link #resolvePlanHints} resolves, by binding alias.
     */
    private final LowerCaseCharSequenceIntHashMap hintInputs = new LowerCaseCharSequenceIntHashMap();
    /**
     * The inputs that the hint being resolved has named so far.
     */
    private final IntHashSet hintedInputs = new IntHashSet();
    private final IntList inputModels;
    private final JoinGraphBuilder joinGraphBuilder;
    private final LateralBinder lateralBinder;
    // the conjuncts the caller adds to the WHERE of each join being bound that run before the LATEST ON of its first
    // input, by index, stacked, see bindLatestInput()
    private final IntList latestConjuncts;
    // the inputs whose INNER ON conjuncts over the first input of each join being bound run before the LATEST ON of
    // that input, stacked, see bindLatestInput(): binding the join again for reduced join types must not move more
    private final IntList latestOnInputs;
    private final IntList lateralDependencyInputs;
    private final IntList lateralDependencyParents;
    private final IntHashSet nonEquiNullingJoinInputs = new IntHashSet();
    private final IntList nullingJoinBoundaries;
    /**
     * The equalities of the keys that {@link JoinKeyRules#demoteUnkeyableJoinKeys} turns into conjuncts of the ON residual of an outer
     * input, and in {@link #onKeyEqualityInputs} that input, from the base each {@link #bindJoinConditions} records.
     */
    private final ObjList<BoundExpression> onKeyEqualities = new ObjList<>();
    private final IntList onKeyEqualityInputs;
    private final IntList orderedPendingInputs;
    private final IntList orderedVisitedInputs;
    // the columns of the join an IN predicate's value reads, see collectSubqueryPredicate()
    private final IntList predicateColumnIds;
    // the join types that outerJoinReduction reports, stacked by the joins being bound
    private final ObjList<JoinKind> reducedTypes = new ObjList<>();
    private final JoinedSubqueries joinedSubqueries;
    // the conjuncts of the conjunction being built, see BindContext.combinePredicates()
    private final ObjList<ExpressionNode> tmpConjuncts = new ObjList<>();
    // reusable stack for iterative traversal of deep AND chains without JVM stack overflow
    private final ObjList<ExpressionNode> conjunctionStack = new ObjList<>();
    private int equalityLeftIndex = -1;
    private int equalityRightIndex = -1;
    private ExpressionNode firstForwardJoinReference;
    /**
     * Whether an inner ON conjunct that waits for a later source filters the joined rows once the source is joined:
     * after an outer or temporal join, or when deferring its inner join would make the join order cyclic.
     */
    private boolean isForwardInnerFiltered;
    /**
     * Whether a key from a later source to a LEFT join that waits for a later source filters instead, because it can
     * make the join order cyclic.
     */
    private boolean isForwardLeftKeyFiltered;
    private OuterJoinReduction outerJoinReduction;
    private ExpressionNode rejectedTerms;
    private ExpressionNode selectedTerms;

    JoinBinder(
            BindContext ctx,
            SqlBinder binder,
            CairoConfiguration configuration,
            LateralBinder lateralBinder,
            JoinGraphBuilder joinGraphBuilder,
            CompilerTemporaries temporaries
    ) {
        this.ctx = ctx;
        this.binder = binder;
        this.configuration = configuration;
        this.lateralBinder = lateralBinder;
        this.joinGraphBuilder = joinGraphBuilder;
        this.filteredTemporalSteps = temporaries.newIntList();
        this.hintGroups = temporaries.newIntList();
        this.inputModels = temporaries.newIntList();
        this.latestConjuncts = temporaries.newIntList();
        this.latestOnInputs = temporaries.newIntList();
        this.lateralDependencyInputs = temporaries.newIntList();
        this.lateralDependencyParents = temporaries.newIntList();
        this.nullingJoinBoundaries = temporaries.newIntList();
        this.onKeyEqualityInputs = temporaries.newIntList();
        this.orderedPendingInputs = temporaries.newIntList();
        this.orderedVisitedInputs = temporaries.newIntList();
        this.predicateColumnIds = temporaries.newIntList();
        this.joinedSubqueries = new JoinedSubqueries(ctx);
        this.disjunctionFactoring = new DisjunctionFactoring(ctx, this);
    }

    @Override
    public void clear() {
        reset();
        joinGraphBuilder.clear();
    }

    /**
     * Clears the binder for another binding of the statement, without ending the statement's use of the pools of its
     * join graph builder.
     */
    public void reset() {
        filteredTemporalInputs.clear();
        filteredTemporalSteps.clear();
        inputModels.clear();
        joinGraphBuilder.reset();
        latestConjuncts.clear();
        latestOnInputs.clear();
        lateralDependencyInputs.clear();
        lateralDependencyParents.clear();
        onKeyEqualities.clear();
        onKeyEqualityInputs.clear();
        reducedTypes.clear();
        joinedSubqueries.clear();
        equalityLeftIndex = -1;
        equalityRightIndex = -1;
        firstForwardJoinReference = null;
        isForwardInnerFiltered = false;
        isForwardLeftKeyFiltered = false;
        rejectedTerms = null;
        selectedTerms = null;
        tmpConjuncts.clear();
        conjunctionStack.clear();
        windowOuterIds.clear();
        hasCorrelatedWindow = false;
    }

    boolean hasCorrelatedWindow(LogicalPlan root) {
        hasCorrelatedWindow = false;
        root.walkTopDown(correlatedWindowSearch);
        return hasCorrelatedWindow;
    }

    /**
     * Whether the expression equates columns of two inputs of the join, see {@link #isColumnEquality}, once
     * {@link #collectColumnEnds} recorded the columns of each.
     */
    boolean isInputEquality(ExpressionNode expression, JoinPlan join) {
        if (!isColumnEquality(expression, join)) {
            return false;
        }
        final int left = joinOutputSource(join, equalityLeftIndex);
        final int right = joinOutputSource(join, equalityRightIndex);
        return left > -1 && right > -1 && left != right;
    }

    void setOuterJoinReduction(@Nullable OuterJoinReduction outerJoinReduction) {
        this.outerJoinReduction = outerJoinReduction;
    }

    private static void bindTolerance(JoinPlan join, JoinInput step, QueryModel occurrence, int masterTimestampId) throws SqlException {
        final ExpressionNode tolerance = occurrence.getAsOfJoinTolerance();
        if (tolerance == null || step.getJoinType() != JoinKind.ASOF && step.getJoinType() != JoinKind.LT) {
            return;
        }
        final OutputSchema output = join.getOutput();
        final OutputSchema slaveOutput = step.getSourceOutput();
        step.setToleranceInterval(tolerance(tolerance.token, tolerance.position,
                output.getColumnType(output.getColumnIndexById(masterTimestampId)), slaveOutput.getColumnType(slaveOutput.getTimestampIndex())));
    }

    private static boolean canExtractJoinKey(JoinPlan join, int left, int right, int origin, boolean hasNonEquiNullingJoin) {
        if (left == right || origin < 0 && hasNonEquiNullingJoin) {
            return false;
        }
        final int higher = Math.max(left, right);
        if (join.getInputs().getQuick(higher).getUnnest() != null) {
            return false;
        }
        if (origin >= 0 && join.getInputs().getQuick(origin).getJoinType().isBarrier()) {
            return higher == origin;
        }
        if (join.getInputs().getQuick(higher).getJoinType().isBarrier()) {
            return false;
        }
        final int last = origin < 0 ? join.getInputs().size() - 1 : origin;
        for (int i = (origin < 0 ? Math.min(left, right) : higher) + 1; i <= last; i++) {
            if (join.getInputs().getQuick(i).getJoinType().isMasterNulling()) {
                return false;
            }
        }
        return true;
    }

    private static ExpressionNode findUnnestColumn(ExpressionNode node, int position) {
        if (node == null || node.type == ExpressionNode.QUERY) {
            return null;
        }
        if (node.type == ExpressionNode.LITERAL && node.position == position) {
            return node;
        }
        ExpressionNode column = null;
        for (int i = 0, n = node.operandCount(); column == null && i < n; i++) {
            column = findUnnestColumn(node.operandAt(i), position);
        }
        return column;
    }

    /**
     * The index of the first visible column of the output, -1 when it has none.
     */
    private static int firstVisibleColumnIndex(OutputSchema output) {
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (output.isVisible(i)) {
                return i;
            }
        }
        return -1;
    }

    private static SqlException forwardJoinReference(ExpressionNode reference) {
        return SqlException.$(reference.position, "join condition references a table joined later [column=").put(reference.token).put(']');
    }

    // A temporal join with an ON residual stays after an earlier RIGHT/FULL join, which drops the master timestamp.
    private static boolean hasPrecedingMasterNullingJoin(JoinPlan join, JoinInput slave) {
        if (join.hasExplicitTimestamp()) {
            return false;
        }
        for (int i = 1, n = join.getInputs().indexOf(slave); i < n; i++) {
            if (join.getInputs().getQuick(i).isMasterTimestampDropped()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a LEFT, RIGHT or FULL input of the join has a conjunct of its graph to filter the rows after it, which
     * may reduce it, see {@link OuterJoinReduction}, and no ASOF, LT or SPLICE input reads the designated timestamp of
     * a master that a RIGHT or FULL input before it drops: the graph orders such a step ahead of that input, see
     * {@link JoinGraphBuilder#prepare}, only while the input is RIGHT or FULL, so the reduction after join ordering
     * reduces those joins.
     */
    private static boolean hasReducibleInput(JoinPlan join, JoinGraph graph) {
        if (graph.getResiduals().size() == 0) {
            return false;
        }
        final ObjList<JoinInput> inputs = join.getInputs();
        boolean isOuter = false;
        boolean isMasterNulled = false;
        for (int i = 1, n = inputs.size(); i < n; i++) {
            final JoinKind type = inputs.getQuick(i).getJoinType();
            if (type.isTemporal() && isMasterNulled && !join.hasExplicitTimestamp()) {
                return false;
            }
            isOuter |= type.isOuter();
            isMasterNulled |= type.isMasterNulling();
        }
        return isOuter;
    }

    private static boolean hasTemporalJoin(ObjList<QueryModel> sources, int lo, int hi) {
        boolean hasTemporalJoin = false;
        for (int i = lo + 1; i < hi; i++) {
            hasTemporalJoin |= joinKind(sources.getQuick(i).getJoinType()).isTemporal();
        }
        return hasTemporalJoin;
    }

    /**
     * Whether the expression is a tree of operators over literals.
     */
    private static boolean isCompileTimeJoinConstant(ExpressionNode expression) {
        if (expression == null || expression.type == ExpressionNode.CONSTANT) {
            return true;
        }
        if (expression.type != ExpressionNode.OPERATION) {
            return false;
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            if (!isCompileTimeJoinConstant(expression.operandAt(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether a key of {@code keys} keys the slave column {@code slaveId} of the slave {@code source} on a master
     * column other than {@code masterId}.
     */
    private static boolean isKeyedByOtherMasterColumn(ObjList<JoinEquality> keys, int source, int slaveId, int masterId) {
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinEquality key = keys.getQuick(i);
            final boolean isLeftSlave = key.getLeftSource() == source;
            if ((isLeftSlave ? key.getLeftColumnId() : key.getRightColumnId()) == slaveId
                    && (isLeftSlave ? key.getRightColumnId() : key.getLeftColumnId()) != masterId) {
                return true;
            }
        }
        return false;
    }

    private static JoinKind joinKind(int modelJoinType) {
        return switch (modelJoinType) {
            case QueryModel.JOIN_INNER, QueryModel.JOIN_LATERAL_INNER -> JoinKind.INNER;
            case QueryModel.JOIN_LEFT_OUTER, QueryModel.JOIN_LATERAL_LEFT -> JoinKind.LEFT_OUTER;
            case QueryModel.JOIN_RIGHT_OUTER -> JoinKind.RIGHT_OUTER;
            case QueryModel.JOIN_FULL_OUTER -> JoinKind.FULL_OUTER;
            case QueryModel.JOIN_CROSS, QueryModel.JOIN_LATERAL_CROSS -> JoinKind.CROSS;
            case QueryModel.JOIN_ASOF -> JoinKind.ASOF;
            case QueryModel.JOIN_LT -> JoinKind.LT;
            case QueryModel.JOIN_SPLICE -> JoinKind.SPLICE;
            case QueryModel.JOIN_UNNEST -> JoinKind.UNNEST;
            default -> throw new IllegalStateException("unexpected join type in join block");
        };
    }

    private static int mergeJoinSources(int left, int right) {
        return left == -1 ? right : right == -1 || left == right ? left : -2;
    }

    /**
     * Whether the step of an IN predicate keys on the equality of {@code value}, over the rows of {@code join}, with the
     * column of its query at {@code queryIndex} of {@code query}: the value is a column of the join that can key it.
     */
    private static boolean isPredicateKey(OutputSchema join, BoundExpression value, OutputSchema query, int queryIndex) {
        if (!(value instanceof ColumnExpression column) || column.isCast()) {
            return false;
        }
        final int queryType = query.getColumnType(queryIndex);
        if (LogicalPlans.isFloatingPoint(column.getDataType()) || LogicalPlans.isFloatingPoint(queryType)) {
            return false;
        }
        return LogicalPlans.isJoinKeyable(join, column.getColumnId(), query, query.getColumnId(queryIndex));
    }

    static boolean isGuaranteedSingleRow(LogicalPlan plan) {
        return LogicalPlans.isGuaranteedSingleRow(plan);
    }

    /**
     * The index of the only visible column of the output, -1 when it has none or several.
     */
    static int visibleColumnIndex(OutputSchema output) {
        int index = -1;
        for (int i = 0, n = output.getColumnCount(); i < n; i++) {
            if (output.isVisible(i)) {
                if (index >= 0) {
                    return -1;
                }
                index = i;
            }
        }
        return index;
    }

    private static @Nullable LogicalPlan findIndexedSymbolInput(
            @Nullable JoinPlan sourceJoin,
            int sourceInputCount,
            @Nullable LogicalPlan singleInput,
            int columnId
    ) {
        if (sourceJoin == null) {
            return singleInput;
        }
        final ObjList<JoinInput> inputs = sourceJoin.getInputs();
        int owner = -1;
        for (int i = 0; i < sourceInputCount; i++) {
            if (inputs.getQuick(i).getSourceOutput().getColumnIndexById(columnId) >= 0) {
                owner = i;
                break;
            }
        }
        if (owner < 0) {
            return null;
        }
        // Only keep as a pushable index filter when no outer/temporal step in the join can NULL-extend this input.
        if (owner > 0 && inputs.getQuick(owner).getJoinType().isSlaveNulling()) {
            return null;
        }
        for (int i = owner + 1; i < sourceInputCount; i++) {
            if (inputs.getQuick(i).getJoinType().isMasterNulling()) {
                return null;
            }
        }
        return inputs.getQuick(owner).getInput();
    }

    private static @Nullable ScanPlan findIndexedSymbolScan(@Nullable LogicalPlan plan, int columnId) {
        LogicalPlan cur = plan;
        int curColId = columnId;
        while (cur != null) {
            if (cur instanceof ScanPlan scan) {
                return !scan.hasHint(ScanPlan.HINT_NO_INDEX) && scan.getIndexedColumnIds().contains(curColId)
                        ? scan : null;
            }
            if (cur instanceof FilterPlan filter) {
                cur = filter.getChild();
            } else if (cur instanceof ProjectPlan project) {
                if (project.isMaterialized() || project.hasTimestampDeclaration()) {
                    return null;
                }
                final ColumnExpression passed = LogicalPlans.passedColumn(project, curColId);
                if (passed == null || !passed.isDirectReference() || passed.isCast()) {
                    return null;
                }
                curColId = passed.getColumnId();
                cur = project.getChild();
            } else {
                return null;
            }
        }
        return null;
    }

    static boolean isAtMostOneRowSubquery(LogicalPlan root, @Nullable QueryModel model) {
        if (LogicalPlans.isAtMostOneRow(root)) {
            return true;
        }
        QueryModel cur = model;
        while (cur != null
                && cur.getJoinModels().size() == 1
                && cur.getUnionModel() == null
                && cur.getSampleBy() == null
                && cur.getGroupingSets() == null) {
            final ExpressionNode tableExpr = cur.getTableNameExpr();
            if (tableExpr != null && tableExpr.type == ExpressionNode.FUNCTION
                    && Chars.equalsIgnoreCase(tableExpr.token, "long_sequence")
                    && tableExpr.paramCount == 1 && tableExpr.rhs != null
                    && tableExpr.rhs.type == ExpressionNode.CONSTANT
                    && (Chars.equals(tableExpr.rhs.token, "0") || Chars.equals(tableExpr.rhs.token, "1"))) {
                return true;
            }
            cur = cur.getNestedModel();
        }
        return false;
    }

    private static boolean isDirectComparisonOp(CharSequence token) {
        return Chars.equals(token, '=') || Chars.equals(token, '<') || Chars.equals(token, '>')
                || Chars.equals(token, "<=") || Chars.equals(token, ">=")
                || Chars.equals(token, "!=") || Chars.equals(token, "<>");
    }

    private static boolean isSymbolSemiJoinCandidate(LogicalPlan root) {
        final OutputSchema out = root.getOutput();
        for (int i = 0, n = out.getColumnCount(); i < n; i++) {
            if (out.isVisible(i)) {
                final int tag = ColumnType.tagOf(out.getColumnType(i));
                return tag == ColumnType.SYMBOL || tag == ColumnType.VARCHAR || tag == ColumnType.STRING;
            }
        }
        return false;
    }

    /**
     * The end of the comma group that starts at {@code start} when the group has a RIGHT, FULL or SPLICE join, which
     * null-extends only the inputs of its own group unless its ON clauses read an input before the group;
     * {@code start} otherwise.
     */
    private static int nullingCommaGroupEnd(ObjList<QueryModel> sources, int start, int sourceCount) {
        boolean hasMasterNullingJoin = false;
        int end = start + 1;
        for (; end < sourceCount && !sources.getQuick(end).isCommaJoin(); end++) {
            hasMasterNullingJoin |= joinKind(sources.getQuick(end).getJoinType()).isMasterNulling();
        }
        return hasMasterNullingJoin ? end : start;
    }

    private static long tolerance(CharSequence token, int position, int leftTimestampType, int rightTimestampType) throws SqlException {
        final int k = CommonUtils.findPositiveIntervalEndIndex(token, position, "tolerance");
        assert token.length() > k;
        final char unit = token.charAt(k);
        final TimestampDriver timestampDriver = ColumnType.getTimestampDriver(ColumnType.getHigherPrecisionTimestampType(leftTimestampType, rightTimestampType));
        if (unit == 'n') {
            return timestampDriver.fromNanos(CommonUtils.parsePositiveInterval(token, k, position, "tolerance", Integer.MAX_VALUE, unit));
        }
        final long multiplier = switch (unit) {
            case 'U' -> timestampDriver.fromMicros(1);
            case 'T' -> timestampDriver.fromMillis(1);
            case 's' -> timestampDriver.fromSeconds(1);
            case 'm' -> timestampDriver.fromMinutes(1);
            case 'h' -> timestampDriver.fromHours(1);
            case 'd' -> timestampDriver.fromDays(1);
            case 'w' -> timestampDriver.fromWeeks(1);
            default -> throw SqlException.$(position, "unsupported TOLERANCE unit [unit=").put(unit).put(']');
        };
        final int maxValue = (int) Math.min(Long.MAX_VALUE / multiplier, Integer.MAX_VALUE);
        return CommonUtils.parsePositiveInterval(token, k, position, "tolerance", maxValue, unit) * multiplier;
    }

    private static void validateOuterJoinColumns(ExpressionNode expression, OutputSchema output) throws SqlException {
        if (expression == null) {
            return;
        }
        if (expression.type == ExpressionNode.LITERAL) {
            final CharSequence token = expression.token;
            final int dot = FunctionBinder.qualifierEnd(expression, output);
            if (dot > -1 && FunctionBinder.findColumn(expression, output, null) == -1
                    && !FunctionBinder.hasUnknownQualifier(expression, output, null)) {
                throw SqlException.position(expression.position).put("Invalid column: ").put(token, dot + 1, token.length());
            }
            return;
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            validateOuterJoinColumns(expression.operandAt(i), output);
        }
    }

    /**
     * Rejects a time series join input that wraps a UNION in a column-selecting query block or in the set operation's
     * trailing LIMIT: the wrapper requires the designated timestamp the UNION does not provide. The error points at
     * the innermost query block, or at the first model of the set operation when its trailing LIMIT wraps it.
     */
    private static void validateProvidedTimestamp(LogicalPlan input) throws SqlException {
        int position = -1;
        for (LogicalPlan plan = input; plan.getOutput().getTimestampIndex() < 0; plan = plan.inputAt(0)) {
            switch (plan) {
                case ProjectPlan project when LogicalPlans.isColumnProjection(project) ->
                        position = project.getPosition();
                case LimitPlan _ -> position = -1;
                case FilterPlan _ -> {
                }
                case SetOperationPlan operation when operation != input && operation.getOperation().isUnion() -> {
                    SetOperationPlan first = operation;
                    while (first.getLeft() instanceof SetOperationPlan left) {
                        first = left;
                    }
                    throw SqlException.$(position < 0 ? first.getPosition() : position, "TIMESTAMP column is required but not provided");
                }
                default -> {
                    return;
                }
            }
        }
    }

    /**
     * Rejects an ASOF or LT step with several keys that keys its own designated timestamp, or the designated timestamp
     * of its master ({@code masterTimestampId}) on a column of its own that no other master column keys. A slave
     * column that two master columns key matches a row only where both hold its value, so the join compares the
     * master columns with one another, and the timestamp is a key like any other column there.
     */
    private static void validateTemporalKeys(JoinInput step, JoinDependency dependency, int masterTimestampId) throws SqlException {
        if (step.getJoinType() != JoinKind.ASOF && step.getJoinType() != JoinKind.LT || dependency == null || dependency.getKeys().size() < 2) {
            return;
        }
        final int source = dependency.getSlave();
        final int slaveTimestampId = step.getSourceOutput().getTimestampColumnId();
        final ObjList<JoinEquality> keys = dependency.getKeys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinEquality key = keys.getQuick(i);
            final boolean isLeftSlave = key.getLeftSource() == source;
            final int masterId = isLeftSlave ? key.getRightColumnId() : key.getLeftColumnId();
            final int slaveId = isLeftSlave ? key.getLeftColumnId() : key.getRightColumnId();
            if (slaveId == slaveTimestampId || masterId == masterTimestampId && !isKeyedByOtherMasterColumn(keys, source, slaveId, masterId)) {
                throw SqlException.$(step.getPosition(), "ASOF/LT JOIN cannot use designated timestamp as a join key");
            }
        }
    }

    private void addLateralDependencies(JoinPlan join, int index, int outerColumnBase) {
        final BindScope.OuterScope outer = ctx.scope().outerOrNull();
        if (outer == null) {
            return;
        }
        final IntList outerColumnIds = outer.columnIds;
        for (int i = outerColumnBase, n = outerColumnIds.size(); i < n; i++) {
            final int columnId = outerColumnIds.getQuick(i);
            for (int k = 0; k < index; k++) {
                if (join.getInputs().getQuick(k).getSourceOutput().getColumnIndexById(columnId) > -1) {
                    lateralDependencyInputs.add(index);
                    lateralDependencyParents.add(k);
                    break;
                }
            }
        }
    }

    /**
     * Records the outer columns of the scopes enclosing the block that the plan of a correlated sub-query reads, as a name
     * of the block that reads one records it, see {@link FunctionBinder#createOuterColumn}: the block's own enclosing
     * LATERAL step then depends on what the block's join step reads.
     */
    private void addEnclosingOuterColumns(LogicalPlan query) {
        final BindScope.OuterScope outer = ctx.scope().outerOrNull();
        if (outer == null || outer.scopes.size() == 0) {
            return;
        }
        final IntList columnIds = outer.columnIds;
        final int base = columnIds.size();
        ctx.planReadIds.collectSubtreeOuterIds(query, columnIds);
        int kept = base;
        for (int i = base, n = columnIds.size(); i < n; i++) {
            final int columnId = columnIds.getQuick(i);
            for (int s = 0, m = outer.scopes.size(); s < m; s++) {
                if (!outer.isHidden(s) && outer.scopes.getQuick(s).getColumnIndexById(columnId) > -1) {
                    columnIds.setQuick(kept++, columnId);
                    break;
                }
            }
        }
        columnIds.setPos(kept);
    }

    private void addLateralDependencies(JoinPlan join, int index, LogicalPlan input) {
        for (int i = 0, n = input.inputCount(); i < n; i++) {
            addLateralDependencies(join, index, input.inputAt(i));
        }
        final IntList outerColumnIds = ctx.scope().outer().columnIds;
        final int outerColumnBase = outerColumnIds.size();
        ctx.planReadIds.collectOuterIds(input, outerColumnIds);
        addLateralDependencies(join, index, outerColumnBase);
        outerColumnIds.setPos(outerColumnBase);
    }

    /**
     * Records what the step at {@code index} depends on, whose query bound as a correlated sub-query, see
     * {@link FunctionBinder#bindValueSubquery}: the inputs before it that the query reads, and the outer columns of the
     * scopes enclosing the block.
     */
    private void addSubqueryDependencies(JoinPlan join, int index, LogicalPlan query) {
        addLateralDependencies(join, index, query);
        addEnclosingOuterColumns(query);
    }

    /**
     * Binds the inputs of the later comma group from {@code lo} to {@code hi}, which has a RIGHT, FULL or SPLICE
     * join, then nests the group as one CROSS input of the join, since a comma binds looser than JOIN, unless an ON
     * clause of the group reads a column of an input before the group: the group's inputs then join the join
     * directly, so that the comma binds like CROSS JOIN.
     */
    private void bindCommaGroup(JoinPlan join, QueryModel source, int lo, int hi, boolean hasTemporalJoin,
                                SqlExecutionContext executionContext) throws SqlException {
        final ObjList<QueryModel> sources = source.getJoinModels();
        final int dependencyBase = lateralDependencyInputs.size();
        final int modelBase = inputModels.size();
        final QueryModel first = sources.getQuick(lo);
        final JoinPlan group = ctx.planNodes.joins.next().of(first.getModelPosition());
        group.setExplicitTimestamp(false);
        final boolean hasGroupTemporalJoin = hasTemporalJoin(sources, lo, hi);
        final int outerColumnBase = ctx.scope().outerColumnCount();
        final boolean isUnnestLed = first.getJoinType() == QueryModel.JOIN_UNNEST;
        if (isUnnestLed) {
            // the UNNEST expands one row, as it does when it leads FROM
            inputModels.add(lo);
            final JoinInput row = ctx.planNodes.joinInputs.next().of(binder.bindOneRowSource(first.getJoinKeywordPosition(), executionContext),
                    JoinKind.CROSS, null, first.getJoinKeywordPosition());
            group.getInputs().add(row);
            group.getOutput().addColumnsFrom(row.getSourceOutput(), null);
        }
        bindJoinInputs(group, source, lo, hi, hasGroupTemporalJoin, join.getOutput(), executionContext);
        final ObjList<JoinInput> inputs = group.getInputs();
        boolean hasPrefixReference = false;
        for (int i = 1, n = inputs.size(); i < n && !hasPrefixReference; i++) {
            hasPrefixReference = hasCommaPrefixReference(joinModel(source, modelBase, i).getJoinCriteria(), join, group);
        }
        if (hasPrefixReference && isUnnestLed) {
            // the UNNEST joins the join directly and reads the inputs before it as its own columns
            inputModels.setPos(modelBase);
            lateralDependencyInputs.setPos(dependencyBase);
            lateralDependencyParents.setPos(dependencyBase);
            ctx.scope().outer().columnIds.setPos(outerColumnBase);
            bindJoinInputs(join, source, lo, hi, hasTemporalJoin, null, executionContext);
            return;
        }
        if (hasPrefixReference) {
            final int offset = join.getInputs().size();
            for (int i = dependencyBase, n = lateralDependencyInputs.size(); i < n; i++) {
                lateralDependencyInputs.setQuick(i, lateralDependencyInputs.getQuick(i) + offset);
                lateralDependencyParents.setQuick(i, lateralDependencyParents.getQuick(i) + offset);
            }
            for (int i = 0, n = inputs.size(); i < n; i++) {
                final JoinInput step = inputs.getQuick(i);
                if (hasTemporalJoin && !hasGroupTemporalJoin && step.getInput() != null) {
                    ctx.retainImplicitTimestamp(step.getInput());
                }
                if (step.isDependent()) {
                    addLateralDependencies(join, join.getInputs().size(), step.getInput());
                }
                join.getInputs().add(step);
                join.getOutput().addColumnsFrom(step.getSourceOutput(), step.getBindingAlias());
            }
            return;
        }
        collectColumnEnds(group, source, modelBase);
        bindJoinConditions(group, source, null, null, latestConjuncts.size(), latestOnInputs.size(), dependencyBase, modelBase, executionContext);
        inputModels.setPos(modelBase);
        lateralDependencyInputs.setPos(dependencyBase);
        lateralDependencyParents.setPos(dependencyBase);
        inputModels.add(lo);
        inputs.getQuick(0).setDependent(false);
        final JoinInput step = ctx.planNodes.joinInputs.next().of(group, JoinKind.CROSS, null, sources.getQuick(lo).getJoinKeywordPosition());
        addLateralDependencies(join, join.getInputs().size(), outerColumnBase);
        step.setDependent(lateralDependencyInputs.size() > dependencyBase);
        join.getInputs().add(step);
        join.getOutput().addColumnsFrom(group.getOutput());
    }

    /**
     * Binds the join's conditions, see {@link #bindJoinGraph}, and leaves its order to the optimiser. When filters drop
     * every row that LEFT, RIGHT or FULL inputs NULL-extend on a side, see {@link OuterJoinReduction}, binds them again
     * as the join types of the spelling that states the reduced joins, so that the graph keys and filters the join as
     * it does that spelling. A RIGHT or FULL input that no longer NULL-extends its master rows still drops its master's
     * designated timestamp, see {@link JoinInput#isMasterTimestampDropped}: which query has one follows from its text.
     * Binding them again binds no sub-query of the conditions again, see {@link FunctionBinder#reuseSubqueries}. A join
     * that {@link #hasReducibleInput} rejects binds once. {@link #collectColumnEnds} has recorded the join's columns.
     */
    private void bindJoinConditions(JoinPlan join, QueryModel source, ExpressionNode where, @Nullable WhereConjuncts conjuncts,
                                    int latestConjunctBase, int latestOnInputBase, int dependencyBase, int modelBase,
                                    SqlExecutionContext executionContext) throws SqlException {
        final ObjList<JoinInput> inputs = join.getInputs();
        final int filteredTemporalBase = filteredTemporalSteps.size();
        final int subqueryMark = ctx.functionBinder.subqueryMark();
        try {
            JoinGraph graph = bindJoinGraph(join, source, where, conjuncts, latestConjunctBase, latestOnInputBase, dependencyBase, modelBase, executionContext);
            if (outerJoinReduction != null && hasReducibleInput(join, graph)) {
                final int typeBase = reducedTypes.size();
                try {
                    if (outerJoinReduction.reduce(join, graph, reducedTypes, executionContext)) {
                        unbindJoinGraph(join, filteredTemporalBase);
                        for (int i = 0, n = inputs.size(); i < n; i++) {
                            final JoinInput input = inputs.getQuick(i);
                            final JoinKind reducedType = reducedTypes.getQuick(typeBase + i);
                            if (input.getJoinType().isMasterNulling() && !reducedType.isMasterNulling()) {
                                input.setMasterNullingReduced(true);
                            }
                            input.reduceJoinType(reducedType);
                        }
                        reducedTypes.setPos(typeBase);
                        ctx.functionBinder.reuseSubqueries(subqueryMark);
                        try {
                            graph = bindJoinGraph(join, source, where, conjuncts, latestConjunctBase, latestOnInputBase, dependencyBase, modelBase,
                                    executionContext);
                        } finally {
                            ctx.functionBinder.endSubqueryReuse(subqueryMark);
                        }
                    }
                } finally {
                    reducedTypes.setPos(typeBase);
                }
            }
            final int lastInput = inputs.size() - 1;
            for (int i = 0; i <= lastInput; i++) {
                if (!LogicalPlans.canPushJoinFilter(inputs, i, lastInput)) {
                    ctx.stopTimestampIntrinsics(inputs.getQuick(i).getSourceOutput());
                }
            }
            resolvePlanHints(join, source, modelBase, graph);
            join.setGraph(graph);
        } finally {
            filteredTemporalSteps.setPos(filteredTemporalBase);
            filteredTemporalInputs.setPos(filteredTemporalBase);
        }
    }

    /**
     * Binds the join's conditions in source order:
     * collects the keys and constraints into the join's graph, checks that the join semantics admit an order, the
     * key types, the time series inputs and TOLERANCE, binds the outer ON residuals, and binds every other conjunct
     * into the graph for the optimiser to place. The conjuncts the caller adds to WHERE that {@link #latestConjuncts}
     * holds from {@code latestConjunctBase} on already run before LATEST ON, and so do the ON conjuncts over the first
     * input of the inputs that {@link #latestOnInputs} holds from {@code latestOnInputBase} on. Returns the graph.
     */
    private JoinGraph bindJoinGraph(JoinPlan join, QueryModel source, ExpressionNode where, @Nullable WhereConjuncts conjuncts,
                                    int latestConjunctBase, int latestOnInputBase, int dependencyBase, int modelBase,
                                    SqlExecutionContext executionContext) throws SqlException {
        final BindScope.JoinScope joinScope = ctx.scope().join();
        final ObjList<JoinInput> inputs = join.getInputs();
        boolean hasBarriers = false;
        boolean hasTemporalStep = false;
        for (int i = 1, n = inputs.size(); i < n; i++) {
            hasBarriers |= inputs.getQuick(i).getJoinType().isBarrier();
            hasTemporalStep |= inputs.getQuick(i).getJoinType().isTemporal();
        }
        final JoinGraph graph = ctx.planNodes.joinGraphs.next();
        final int onKeyBase = onKeyEqualities.size();
        // a value can hold a sub-query whose join uses the graph builder, so the values bind before it collects this one
        bindPredicateValues(join, source, modelBase, executionContext);
        try {
            final ExpressionNode whereConstants = collectJoinGraph(join, graph, source, where, latestOnInputBase, dependencyBase, modelBase, hasBarriers,
                    executionContext);
            joinScope.derivedEqualities.addAll(joinGraphBuilder.getSourceFilters());
            joinGraphBuilder.reset();
            JoinKeyRules.demoteUnkeyableJoinKeys(ctx, join, graph, onKeyEqualities, onKeyEqualityInputs, executionContext);
            if (hasTemporalStep) {
                validateProvidedTimestamp(inputs.getQuick(0).getInput());
            }
            int timestampId = inputs.getQuick(0).getSourceOutput().getTimestampColumnId();
            if (hasTemporalStep && timestampId < 0) {
                // The master orders its rows by a key that is not a timestamp. A consumer that discards the join's row
                // order drops that sort (OrderPlanning); otherwise operator planning rejects the missing timestamp.
                timestampId = LogicalPlans.unorderedTimestampColumnId(inputs.getQuick(0).getInput());
            }
            for (int i = 1, n = inputs.size(); i < n; i++) {
                final JoinInput step = inputs.getQuick(i);
                final JoinDependency dependency = graph.getDependencies().getQuick(i);
                final int masterTimestampId = step.getJoinType().isTemporal() && isMasterTimestampDropped(join, graph, i) ? -1 : timestampId;
                if (step.getJoinType().isTemporal()) {
                    validateTimeSeriesTimestamps(step.getPosition(), masterTimestampId, step.getInput(), executionContext);
                }
                JoinKeyRules.validateJoinKeys(ctx, join, dependency);
                validateTemporalKeys(step, dependency, masterTimestampId);
                if (step.getJoinType().isBarrier()) {
                    setOnScope(join, i);
                    bindJoinOnResidual(joinScope.onNodes.getQuick(i), join, step, source, i, onKeyBase, executionContext);
                }
                final boolean isJoinedSubquery = isJoinedSubqueryInput(modelBase, i);
                if (isJoinedSubquery) {
                    bindPredicateResidual(join, i, joinedSubqueryIndex(modelBase, i), executionContext);
                }
                bindJoinResiduals(join, graph, source, i, executionContext);
                setOnScope(join, -1);
                if (!isJoinedSubquery) {
                    bindTolerance(join, step, joinModel(source, modelBase, i), masterTimestampId);
                }
            }
            join.getOutput().setTimestampColumnId(LogicalPlans.joinTimestampColumnId(join, inputs.size()));

            bindWhereConjuncts(join, graph, source, conjuncts, latestConjunctBase, executionContext);
            bindJoinResiduals(join, graph, source, -1, executionContext);
            final ObjList<JoinEquality> derivedEqualities = joinScope.derivedEqualities;
            for (int i = 0, n = derivedEqualities.size(); i < n; i++) {
                final JoinEquality equality = derivedEqualities.getQuick(i);
                final BoundExpression conjunct = JoinKeyRules.bindColumnEquality(ctx, join.getOutput(), equality.getLeftColumnId(),
                        equality.getLeftPosition(), equality.getRightColumnId(), equality.getRightPosition(), equality.getLeftPosition(), executionContext);
                final IntList owners = equality.getOwners();
                join.addFilterConjunct(conjunct, JoinKeyRules.statedOrigin(owners));
                assert LogicalPlans.constantTruth(conjunct) < 0;
                graph.addResidual(conjunct, owners);
            }
            bindJoinConstants(join, graph, source, whereConstants, hasBarriers, executionContext);
            return graph;
        } finally {
            setOnScope(join, -1);
            joinGraphBuilder.reset();
            onKeyEqualities.setPos(onKeyBase);
            onKeyEqualityInputs.setPos(onKeyBase);
            joinScope.derivedEqualities.clear();
            joinScope.onNodes.clear();
            joinScope.residualNodes.clear();
            joinScope.residualClauses.clear();
            joinScope.residualOrigins.clear();
            firstForwardJoinReference = null;
        }
    }

    /**
     * Binds a conjunct of the conjunction, a WHERE clause or an ON condition, which is the conjunct itself when it
     * stands alone and no key equality joins it, see {@code hasKeyConjuncts}. With ON residual key equalities, see
     * {@link #bindJoinOnResidual}, every conjunct binds as an argument of AND, as the conjunction they join.
     */
    private BoundExpression bindJoinConjunct(ExpressionNode expression, ExpressionNode conjunction, boolean hasKeyConjuncts, JoinPlan join,
                                             QueryModel source, int lastInput, int originalOnSource, SqlExecutionContext executionContext) throws SqlException {
        if (!ctx.functionBinder.isIntrinsicConjunction(expression)) {
            return bindSingleJoinConjunct(expression, conjunction, hasKeyConjuncts, join, source, lastInput, originalOnSource, executionContext);
        }
        final int mark = conjunctionStack.size();
        conjunctionStack.add(expression);
        BoundExpression combined = null;
        try {
            while (conjunctionStack.size() > mark) {
                final int last = conjunctionStack.size() - 1;
                final ExpressionNode cur = conjunctionStack.getQuick(last);
                conjunctionStack.setPos(last);
                if (ctx.functionBinder.isIntrinsicConjunction(cur)) {
                    conjunctionStack.add(cur.rhs);
                    conjunctionStack.add(cur.lhs);
                } else {
                    final BoundExpression bound = bindSingleJoinConjunct(cur, conjunction, hasKeyConjuncts, join, source, lastInput, originalOnSource, executionContext);
                    combined = combined == null ? bound : ctx.expressionRewriter.combineConjunction(combined, bound, cur.position);
                }
            }
            return combined;
        } finally {
            conjunctionStack.setPos(mark);
        }
    }

    private BoundExpression bindSingleJoinConjunct(ExpressionNode expression, ExpressionNode conjunction, boolean hasKeyConjuncts, JoinPlan join,
                                                   QueryModel source, int lastInput, int originalOnSource, SqlExecutionContext executionContext) throws SqlException {
        final BindScope scope = ctx.scope();
        final boolean isAndArgument = hasKeyConjuncts || expression != conjunction;
        final IntHashSet nativeTimestampIds = scope.joinNativeTimestampIds;
        nativeTimestampIds.clear();
        collectJoinTimestampScopes(expression, join, lastInput);
        // Native precision belongs to this conjunct, not to every use of a
        // column elsewhere in the predicate. A mixed-source OR stays intact.
        final BoundExpression bound = ctx.functionBinder.bindPredicate(expression, join.getOutput(), sourceAlias(source),
                nativeTimestampIds, isAndArgument ? ColumnType.BOOLEAN : ColumnType.UNDEFINED, executionContext);
        final BoundExpression predicate = ctx.functionBinder.toBooleanSubquery(bound);
        if (predicate.getDataType() != ColumnType.BOOLEAN && (predicate.getDataType() != ColumnType.NULL || !isAndArgument)) {
            final int filterInput = joinFilterInput(expression, join, lastInput);
            throw BindContext.nonBooleanConjunct(predicate.getDataType(), predicate.getPosition(),
                    isAndArgument && (hasKeyConjuncts || countJoinFilterConjuncts(conjunction, filterInput, join, lastInput) > 1));
        }
        join.addFilterConjunct(predicate, originalOnSource);
        return predicate;
    }

    /**
     * Binds on its own a conjunct of the constant conjunction that {@link #bindJoinConstantFilter} accepted: the
     * conjunction's AND reads a NULL conjunct as FALSE, and so does the conjunct.
     */
    private BoundExpression bindJoinConstantConjunct(ExpressionNode conjunct, JoinPlan join, QueryModel source,
                                                     SqlExecutionContext executionContext) throws SqlException {
        final BoundExpression predicate = ctx.functionBinder.bind(conjunct, join.getOutput(), sourceAlias(source), executionContext);
        return predicate.getDataType() == ColumnType.NULL ? ctx.planNodes.constants.next().ofBoolean(false, conjunct.position) : predicate;
    }

    private BoundExpression bindJoinConstantFilter(ExpressionNode expression, JoinPlan join, QueryModel source,
                                                   SqlExecutionContext executionContext) throws SqlException {
        // Constant conjuncts bind as their own group. A lone NULL
        // must not acquire BOOLEAN type from an unrelated source predicate.
        final BoundExpression predicate = ctx.functionBinder.toBooleanSubquery(
                ctx.functionBinder.bind(expression, join.getOutput(), sourceAlias(source), executionContext));
        if (predicate.getDataType() != ColumnType.BOOLEAN) {
            throw SqlException.$(expression.position, "boolean expression expected");
        }
        return predicate;
    }

    /**
     * Binds the constant WHERE terms and the constant ON terms of the inner steps as one conjunction, so they type and
     * fail as a single predicate, and records them as the graph's constant conjuncts for join ordering to place. Without
     * an outer or temporal step, every constant conjunct filters the last step, so the conjunction is the one conjunct.
     * With one, the constant ON terms of each inner step are a conjunct that join ordering places at that step, or, when
     * false, at the last step it empties, so they and the constant WHERE terms bind again, each on its own, see
     * {@link #bindJoinConstantConjunct}: operator trees over literals bind without side effects.
     */
    private void bindJoinConstants(JoinPlan join, JoinGraph graph, QueryModel source, ExpressionNode whereConstants,
                                   boolean hasBarriers, SqlExecutionContext executionContext) throws SqlException {
        final ObjList<ExpressionNode> onConstants = ctx.scope().join().onNodes;
        final int inputCount = join.getInputs().size();
        ExpressionNode constants = whereConstants;
        for (int i = 1; i < inputCount; i++) {
            if (hasInnerOnConstants(join, i)) {
                constants = ctx.combinePredicates(constants, onConstants.getQuick(i));
            }
        }
        if (constants == null) {
            return;
        }
        final BoundExpression constantFilter = bindJoinConstantFilter(constants, join, source, executionContext);
        if (!hasBarriers || constants == whereConstants) {
            graph.addConstantFilter(constantFilter, -1);
            return;
        }
        if (whereConstants != null) {
            graph.addConstantFilter(bindJoinConstantConjunct(whereConstants, join, source, executionContext), -1);
        }
        for (int i = 1; i < inputCount; i++) {
            if (hasInnerOnConstants(join, i)) {
                graph.addConstantFilter(bindJoinConstantConjunct(onConstants.getQuick(i), join, source, executionContext), i);
            }
        }
    }

    private void bindJoinInputs(JoinPlan join, QueryModel source, int lo, int hi, boolean hasTemporalJoin, OutputSchema prefix,
                                SqlExecutionContext executionContext) throws SqlException {
        final ObjList<QueryModel> sources = source.getJoinModels();
        for (int i = lo; i < hi; i++) {
            final QueryModel occurrence = sources.getQuick(i);
            final CharSequence alias = inputAlias(occurrence);
            if (alias != null) {
                for (int k = 0; k < i; k++) {
                    if (Chars.equalsIgnoreCase(alias, inputAlias(sources.getQuick(k)))) {
                        final ExpressionNode name = occurrence.getAlias() != null ? occurrence.getAlias() : occurrence.getTableNameExpr();
                        throw SqlException.$(name == null ? 0 : name.position, "Duplicate table or alias: ")
                                .put(name == null ? alias : name.token);
                    }
                }
            }
            final int groupEnd = lo == 0 && i > 0 && occurrence.isCommaJoin() ? nullingCommaGroupEnd(sources, i, hi) : i;
            if (groupEnd > i) {
                bindCommaGroup(join, source, i, groupEnd, hasTemporalJoin, executionContext);
                i = groupEnd - 1;
                continue;
            }
            inputModels.add(i);
            if (occurrence.getJoinType() == QueryModel.JOIN_UNNEST) {
                final UnnestSpec spec = i == lo && prefix != null
                        ? bindUnnest(occurrence, ctx.emptySchema, prefix, executionContext)
                        : bindUnnest(occurrence, join.getOutput(), null, executionContext);
                final JoinInput step = ctx.planNodes.joinInputs.next().ofUnnest(spec, alias, occurrence.getJoinKeywordPosition());
                if (spec.isStandalone()) {
                    join.getOutput().clear();
                }
                step.setHints(resolveJoinHints(source, occurrence));
                join.getInputs().add(step);
                join.getOutput().addColumnsFrom(step.getSourceOutput(), alias);
            } else {
                final int index = join.getInputs().size();
                final boolean isDependent = QueryModel.isLateralJoin(occurrence.getJoinType());
                final LogicalPlan input;
                if (isDependent) {
                    final int outerColumnBase = ctx.scope().outerColumnCount();
                    input = lateralBinder.bindLateral(occurrence, join, index, prefix, executionContext);
                    addLateralDependencies(join, index, outerColumnBase);
                } else {
                    input = binder.bindSource(occurrence, executionContext);
                }
                if (hasTemporalJoin) {
                    ctx.retainImplicitTimestamp(input);
                }
                addJoinInput(join, source, i, input, isDependent, alias);
            }
        }
    }

    /**
     * Joins {@code input}, the bound source of the model at {@code model} in the block's sources, as the next input of
     * the join; the caller records the model in {@link #inputModels}.
     */
    private void addJoinInput(JoinPlan join, QueryModel source, int model, LogicalPlan input, boolean isDependent, CharSequence alias) {
        final QueryModel occurrence = source.getJoinModels().getQuick(model);
        final JoinKind stepType = join.getInputs().size() == 0 ? JoinKind.CROSS : joinKind(occurrence.getJoinType());
        final JoinInput step = ctx.planNodes.joinInputs.next().of(input, stepType, alias, occurrence.getJoinKeywordPosition());
        step.setSubquery(occurrence.getNestedModel() != null);
        step.setDependent(isDependent);
        step.setHints(resolveJoinHints(source, occurrence));
        join.getInputs().add(step);
        join.getOutput().addColumnsFrom(step.getSourceOutput(), alias);
    }

    /**
     * Binds the ON residual of the barrier input {@code input}, {@code slave}: the conjuncts of its ON clause that no
     * key implements, then the equalities of its keys that {@link JoinKeyRules#demoteUnkeyableJoinKeys} turned into conjuncts of the
     * residual, which {@link #onKeyEqualities} holds from {@code onKeyBase} on. An ASOF or LT step has no residual: the
     * conjuncts that {@link #isOuterKey} accepts filter its input instead.
     */
    private void bindJoinOnResidual(ExpressionNode onFilter, JoinPlan join, JoinInput slave, QueryModel source,
                                    int input, int onKeyBase, SqlExecutionContext executionContext) throws SqlException {
        final boolean hasKeyConjuncts = onKeyEqualityInputs.indexOf(input, onKeyBase, onKeyEqualityInputs.size()) > -1;
        BoundExpression residual = null;
        if (onFilter != null) {
            final JoinKind joinType = slave.getJoinType();
            if (joinType == JoinKind.SPLICE) {
                throw spliceResidualError(onFilter, join);
            } else if (joinType == JoinKind.ASOF || joinType == JoinKind.LT) {
                if (hasPrecedingMasterNullingJoin(join, slave)) {
                    throw LogicalPlans.missingTimestamp("left", slave.getPosition(), executionContext.getQueryEngine());
                }
                tmpConjuncts.clear();
                collectNonOuterKeys(onFilter, join, slave);
                if (tmpConjuncts.size() > 0) {
                    throw unsupportedConjunctsError(joinType == JoinKind.ASOF ? "ASOF" : "LT");
                }
                final BoundExpression outerKeys = bindJoinConjunct(onFilter, onFilter, hasKeyConjuncts, join, source, input, input, executionContext);
                filteredTemporalSteps.add(input);
                filteredTemporalInputs.add(slave.getInput());
                slave.setInput(ctx.planNodes.filters.next().of(slave.getInput(), outerKeys, outerKeys.getPosition()));
            } else {
                validateOuterJoinColumns(onFilter, join.getOutput());
                residual = bindJoinConjunct(onFilter, onFilter, hasKeyConjuncts, join, source, -1, input, executionContext);
            }
        }
        for (int i = onKeyBase, n = onKeyEqualities.size(); i < n; i++) {
            if (onKeyEqualityInputs.getQuick(i) == input) {
                final BoundExpression equality = onKeyEqualities.getQuick(i);
                join.addFilterConjunct(equality, input);
                residual = ctx.expressionRewriter.combineConjunction(residual, equality, equality.getPosition());
            }
        }
        if (residual != null) {
            slave.setOnResidual(residual);
        }
    }

    /**
     * Binds into the graph the residual conjuncts that the ON clause of input {@code origin}, or WHERE for -1, states:
     * each binds within the conjunction of the clause's residual conjuncts, which leaves out its join keys and constant
     * terms, and one that binds to a constant joins the graph's constant conjuncts.
     */
    private void bindJoinResiduals(JoinPlan join, JoinGraph graph, QueryModel source, int origin,
                                   SqlExecutionContext executionContext) throws SqlException {
        final BindScope.JoinScope joinScope = ctx.scope().join();
        final ObjList<ExpressionNode> residuals = joinScope.residualNodes;
        final IntList origins = joinScope.residualOrigins;
        tmpConjuncts.clear();
        for (int i = 0, n = residuals.size(); i < n; i++) {
            if (origins.getQuick(i) == origin) {
                tmpConjuncts.add(residuals.getQuick(i));
            }
        }
        final ExpressionNode conjunction = combineConjuncts();
        final int lastInput = join.getInputs().size() - 1;
        for (int i = 0, n = residuals.size(); i < n; i++) {
            if (origins.getQuick(i) == origin) {
                final ExpressionNode residual = residuals.getQuick(i);
                setOnScope(join, joinScope.residualClauses.getQuick(i));
                final int scopeInput = origin < 0 ? lastInput : Math.max(origin, lastJoinReferenceSource(residual, join));
                final BoundExpression conjunct = bindJoinConjunct(residual, conjunction, false, join, source, scopeInput, origin, executionContext);
                if (LogicalPlans.constantTruth(conjunct) < 0) {
                    graph.addResidual(conjunct, origin);
                } else {
                    graph.addConstantFilter(conjunct, origin);
                }
            }
        }
    }

    private JoinPlan bindJoinSources(QueryModel source, ExpressionNode where, @Nullable WhereConjuncts conjuncts, int hi,
                                     @Nullable LogicalPlan firstInput, int joinedMark, SqlExecutionContext executionContext) throws SqlException {
        final ObjList<QueryModel> sources = source.getJoinModels();
        final int joinedEnd = joinedSubqueries.size();
        final int dependencyBase = lateralDependencyInputs.size();
        final int modelBase = inputModels.size();
        final JoinPlan join = ctx.planNodes.joins.next().of(sources.getQuick(0).getModelPosition());
        join.setExplicitTimestamp(source.hasExplicitTimestamp());
        final int latestConjunctBase = latestConjuncts.size();
        final int latestOnInputBase = latestOnInputs.size();
        try {
            if (firstInput != null) {
                inputModels.add(0);
                addJoinInput(join, source, 0, firstInput, false, inputAlias(sources.getQuick(0)));
                bindJoinInputs(join, source, 1, hi, hasTemporalJoin(sources, 0, hi), null, executionContext);
            } else {
                bindJoinInputs(join, source, 0, hi, hasTemporalJoin(sources, 0, hi), null, executionContext);
            }
            final int sourceInputCount = join.getInputs().size();
            if (joinedSubqueries.hasPending(joinedMark)) {
                resolveSetFilters(lateralBinder.correlationScope(join, sourceInputCount), join, sourceInputCount, null, joinedMark, executionContext);
            }
            where = joinedSubqueries.detachJoined(where, joinedMark);
            for (int i = joinedMark; i < joinedEnd; i++) {
                if (joinedSubqueries.isJoined(i)) {
                    bindPredicateInput(join, i, executionContext);
                }
            }
            for (int i = joinedMark; i < joinedEnd; i++) {
                if (joinedSubqueries.isValue(i)) {
                    if (joinedSubqueries.getSubquery(i) == null && joinedSubqueries.isFirstOfConjunct(i, joinedMark)) {
                        ctx.scope().joinNativeTimestampIds.clear();
                        // the conjunct reads the inputs so far; the steps of the value sub-queries still follow
                        collectColumnEnds(join, source, modelBase);
                        collectJoinTimestampScopes(joinedSubqueries.getConjunct(i), join, sourceInputCount - 1);
                        beginValueConjunct(i, lateralBinder.correlationScope(join, sourceInputCount), sourceAlias(source));
                    }
                    bindValueInput(join, i, sourceInputCount, executionContext);
                }
            }
            collectColumnEnds(join, source, modelBase);
            if (binder.isLatestOverLeadingInput(source)) {
                where = bindLatestInput(join, source, where, conjuncts, modelBase, executionContext);
            }
            // the disjunctions of WHERE factor into conjuncts that key and filter the inputs, after the leading input of
            // a LATEST ON took the conjuncts that filter its rows before it: the others filter the joined rows after it
            setOnScope(join, -1);
            where = disjunctionFactoring.rewrite(where, join, sourceAlias(source), executionContext);
            bindJoinConditions(join, source, where, conjuncts, latestConjunctBase, latestOnInputBase, dependencyBase, modelBase, executionContext);
            return join;
        } finally {
            latestConjuncts.setPos(latestConjunctBase);
            latestOnInputs.setPos(latestOnInputBase);
            inputModels.setPos(modelBase);
            lateralDependencyInputs.setPos(dependencyBase);
            lateralDependencyParents.setPos(dependencyBase);
        }
    }

    /**
     * Binds LATEST ON over the first input, which owns its timestamp, before the join: the conjuncts of WHERE, the
     * conjuncts the caller adds to it, and those of the INNER ON clauses that read only the first input and can filter
     * it before the join run before LATEST ON, see {@link #isLatestFilteredWhere} and {@link #isLatestFilteredOn}.
     * Records the conjuncts the caller adds that it binds in {@link #latestConjuncts}, and the inputs whose ON conjuncts
     * it binds in {@link #latestOnInputs}. Returns the rest of WHERE.
     */
    private ExpressionNode bindLatestInput(JoinPlan join, QueryModel source, ExpressionNode where, @Nullable WhereConjuncts conjuncts,
                                           int modelBase, SqlExecutionContext executionContext) throws SqlException {
        final ObjList<JoinInput> inputs = join.getInputs();
        final int lastInput = inputs.size() - 1;
        final boolean isWhereFiltered = isLatestFilteredWhere(join, source);
        ExpressionNode latestFilter = null;
        if (isWhereFiltered) {
            splitJoinTerms(where, JoinTerms.LATEST_FILTER, join, 0);
            latestFilter = selectedTerms;
            where = rejectedTerms;
        }
        for (int i = 1; i <= lastInput; i++) {
            if (isLatestFilteredOn(join, source, modelBase, i)) {
                splitJoinTerms(joinModel(source, modelBase, i).getJoinCriteria(), JoinTerms.LATEST_FILTER, join, 0);
                latestFilter = ctx.combinePredicates(latestFilter, selectedTerms);
                latestOnInputs.add(i);
            }
        }
        BoundExpression latestPredicate = null;
        for (int i = 0, n = isWhereFiltered && conjuncts != null ? conjuncts.getConjunctCount() : 0; i < n; i++) {
            if (isLatestFilterTerm(conjuncts.getConjunctColumns(i), join)) {
                final BoundExpression conjunct = conjuncts.bindConjunct(i, join.getOutput(), sourceAlias(source), executionContext);
                latestPredicate = ctx.expressionRewriter.combineConjunction(latestPredicate, conjunct, conjunct.getPosition());
                latestConjuncts.add(i);
            }
        }
        final JoinInput first = inputs.getQuick(0);
        first.setInput(binder.bindLatestBy(first.getInput(), latestFilter, latestPredicate, source, executionContext));
        return where;
    }

    /**
     * Binds the UNNEST over {@code prefix}, the columns its expressions read. An UNNEST that leads a comma group expands
     * one row, as one that leads FROM does, and reads {@code outerPrefix}, the inputs before the group, as outer
     * columns, which make the group a dependent input of the join.
     */
    private UnnestSpec bindUnnest(QueryModel model, OutputSchema prefix, @Nullable OutputSchema outerPrefix,
                                  SqlExecutionContext executionContext) throws SqlException {
        final BindScope scope = ctx.scope();
        final UnnestSpec spec = ctx.planNodes.unnestSpecs.next().of(model.isStandaloneUnnest() || outerPrefix != null, model.isUnnestOrdinality());
        spec.getColumnAliases().addAll(model.getUnnestColumnAliases());
        final int outputCount = model.getUnnestOutputColumnCount();
        final int totalColumns = outputCount + (model.isUnnestOrdinality() ? 1 : 0);
        scope.resetAliases();
        if (outerPrefix == null) {
            bindUnnestColumns(model, spec, prefix, prefix, outputCount, executionContext);
        } else {
            final BindScope.OuterScope outer = scope.outer();
            outer.push(outerPrefix, true, scope.currentWithClauses);
            try {
                bindUnnestColumns(model, spec, prefix, outerPrefix, outputCount, executionContext);
            } finally {
                outer.pop();
            }
        }
        if (spec.hasOrdinality()) {
            final CharSequence name = spec.getColumnAliases().size() == totalColumns
                    ? spec.getColumnAliases().getQuick(outputCount) : "ordinality";
            spec.getOutput().add(ctx.planNodes.nextColumnId(), ctx.createOutputName(name), ColumnType.LONG, true);
        }
        return spec;
    }

    /**
     * Binds the expressions of the UNNEST over {@code prefix} and adds the columns they expand into to its output.
     * {@code readable} holds the inputs before the UNNEST, which name the column an error reports.
     */
    private void bindUnnestColumns(QueryModel model, UnnestSpec spec, OutputSchema prefix, OutputSchema readable,
                                   int outputCount, SqlExecutionContext executionContext) throws SqlException {
        int aliasIndex = 0;
        for (int i = 0, n = model.getUnnestExpressions().size(); i < n; i++) {
            final ExpressionNode expression = model.getUnnestExpressions().getQuick(i);
            final BoundExpression bound;
            try {
                bound = ctx.functionBinder.bind(expression, prefix, null, executionContext);
            } catch (SqlException e) {
                final ExpressionNode column = findUnnestColumn(expression, e.getPosition());
                if (column != null && FunctionBinder.findColumn(column, readable, null) == -1 && !ctx.functionBinder.isOuterScopeColumn(column)) {
                    final int dot = FunctionBinder.qualifierEnd(column, readable);
                    if (dot >= 0) {
                        // A qualifier of the inputs before UNNEST names a column they lack; any other qualifier names an
                        // input UNNEST cannot read, so the whole reference is the missing column.
                        throw SqlException.invalidColumn(e.getPosition(),
                                FunctionBinder.hasUnknownQualifier(column, readable, null)
                                        ? column.token : Chars.toString(column.token, dot + 1, column.token.length()));
                    }
                }
                throw e;
            }
            spec.getExpressions().add(bound);
            final int type = bound.getDataType();
            if (model.isUnnestJsonSource(i)) {
                if (ColumnType.tagOf(type) != ColumnType.VARCHAR) {
                    throw SqlException.$(expression.position, "VARCHAR expected for JSON UNNEST, got ").put(ColumnType.nameOf(type));
                }
                final ObjList<CharSequence> names = model.getUnnestJsonColumnNames().getQuick(i);
                final IntList types = model.getUnnestJsonColumnTypes().getQuick(i);
                spec.getJsonColumnNames().add(names);
                spec.getJsonColumnTypes().add(types);
                for (int k = 0, count = names.size(); k < count; k++) {
                    final CharSequence name = aliasIndex < spec.getColumnAliases().size()
                            ? spec.getColumnAliases().getQuick(aliasIndex) : names.getQuick(k);
                    spec.getOutput().add(ctx.planNodes.nextColumnId(), ctx.createOutputName(name), types.getQuick(k), true);
                    aliasIndex++;
                }
            } else {
                if (!ColumnType.isArray(type)) {
                    throw SqlException.$(expression.position, "array type expected in UNNEST, got ").put(ColumnType.nameOf(type));
                }
                spec.getJsonColumnNames().add(null);
                spec.getJsonColumnTypes().add(null);
                final int dimensions = ColumnType.decodeArrayDimensionality(type);
                final int elementType = ColumnType.decodeArrayElementType(type);
                final int outputType = dimensions > 1
                        ? ColumnType.encodeArrayType((short) elementType, dimensions - 1) : elementType;
                final CharSequence name;
                if (aliasIndex < spec.getColumnAliases().size()) {
                    name = spec.getColumnAliases().getQuick(aliasIndex);
                } else if (outputCount == 1) {
                    name = "value";
                } else {
                    final CharacterStoreEntry defaultName = ctx.characterStore.newEntry();
                    defaultName.put("value").put(aliasIndex + 1);
                    name = defaultName.toImmutable();
                }
                spec.getOutput().add(ctx.planNodes.nextColumnId(), ctx.createOutputName(name), outputType, true);
                aliasIndex++;
            }
        }
    }

    /**
     * Binds into the graph, as conjuncts of WHERE, the conjuncts the caller adds to WHERE that do not run before the
     * LATEST ON of the first input, which {@link #latestConjuncts} holds from {@code latestConjunctBase} on, see
     * {@link #bindLatestInput}.
     */
    private void bindWhereConjuncts(JoinPlan join, JoinGraph graph, QueryModel source, @Nullable WhereConjuncts conjuncts,
                                    int latestConjunctBase, SqlExecutionContext executionContext) throws SqlException {
        for (int i = 0, n = conjuncts == null ? 0 : conjuncts.getConjunctCount(); i < n; i++) {
            if (latestConjuncts.indexOf(i, latestConjunctBase, latestConjuncts.size()) >= 0) {
                continue;
            }
            final BoundExpression conjunct = conjuncts.bindConjunct(i, join.getOutput(), sourceAlias(source), executionContext);
            join.addFilterConjunct(conjunct, -1);
            if (LogicalPlans.constantTruth(conjunct) < 0) {
                graph.addResidual(conjunct, -1);
            } else {
                graph.addConstantFilter(conjunct, -1);
            }
        }
    }

    /**
     * Joins the sub-query predicate as a filtering step after the block's sources, see {@link JoinKind#isFiltering}.
     * Its query binds over the scope of the inputs before the step as a LATERAL body does, so that a correlated
     * predicate reads their columns as outer columns, which decorrelation turns into the step's keys; the query of a
     * correlated set filter candidate bound over that scope already, see {@link #isSetFilter}. The join's output
     * carries the query's columns hidden: no name of the block resolves to them, and only the step's condition reads
     * them, by id.
     */
    private void bindPredicateInput(JoinPlan join, int predicate, SqlExecutionContext executionContext) throws SqlException {
        final int index = join.getInputs().size();
        final QueryModel model = joinedSubqueries.getQuery(predicate);
        final Subquery subquery = joinedSubqueries.getSubquery(predicate);
        final LogicalPlan query;
        if (subquery != null) {
            query = subquery.getRoot();
            addSubqueryDependencies(join, index, query);
        } else {
            final int outerColumnBase = ctx.scope().outerColumnCount();
            query = lateralBinder.bindSubqueryPredicate(model, join, index, executionContext);
            addLateralDependencies(join, index, outerColumnBase);
        }
        if (joinedSubqueries.getInValue(predicate) != null && firstVisibleColumnIndex(query.getOutput()) < 0) {
            throw SqlException.$(joinedSubqueries.getQueryNode(predicate).position, "select must provide exactly one column");
        }
        final JoinKind kind = joinedSubqueries.isAnti(predicate) ? JoinKind.ANTI : JoinKind.SEMI;
        // the sub-query takes the name of an unnamed one, which keeps the names of the join's columns distinct
        final JoinInput step = ctx.planNodes.joinInputs.next().of(query, kind, unnamedAlias(model), joinedSubqueries.getPosition(predicate));
        step.setSubquery(true);
        if (subquery != null) {
            step.setExpressionSubquery(subquery);
        } else {
            step.setExpressionSubquery(true);
        }
        step.setDependent(true);
        inputModels.add(-1 - predicate);
        join.getInputs().add(step);
        final OutputSchema output = join.getOutput();
        final OutputSchema queryOutput = step.getSourceOutput();
        for (int i = 0, n = queryOutput.getColumnCount(); i < n; i++) {
            output.addColumnAs(queryOutput, i, queryOutput.getColumnId(i), queryOutput.getColumnName(i), false);
        }
    }

    /**
     * Adds the equality of the value of the IN predicate at {@code predicate} with the first visible column of its query to
     * the ON residual of its step, unless the step keys on it, see {@link #isPredicateKey}.
     */
    private void bindPredicateResidual(JoinPlan join, int input, int predicate, SqlExecutionContext executionContext) throws SqlException {
        final BoundExpression value = joinedSubqueries.isValue(predicate) ? null : joinedSubqueries.getBoundInValue(predicate);
        if (value == null) {
            return;
        }
        final JoinInput step = join.getInputs().getQuick(input);
        final OutputSchema queryOutput = step.getSourceOutput();
        final int queryIndex = firstVisibleColumnIndex(queryOutput);
        if (isPredicateKey(join.getOutput(), value, queryOutput, queryIndex)) {
            return;
        }
        final int position = joinedSubqueries.getPosition(predicate);
        final BoundExpression equality = ctx.functionBinder.bindCall("=", position, value,
                ctx.planNodes.columns.next().of(queryOutput.getColumnId(queryIndex), queryOutput.getColumnType(queryIndex), position), join.getOutput(), executionContext);
        join.addFilterConjunct(equality, input);
        step.setOnResidual(step.getOnResidual() == null ? equality : ctx.expressionRewriter.combineConjunction(step.getOnResidual(), equality, position));
    }

    /**
     * Binds the value each IN predicate of WHERE that the join joins looks up in its query, over the inputs of the join,
     * as WHERE reads them. The step compares the value with every row of its query until one matches, so a value that
     * differs from one evaluation to the next has no single value to look up.
     */
    private void bindPredicateValues(JoinPlan join, QueryModel source, int modelBase, SqlExecutionContext executionContext) throws SqlException {
        for (int i = 1, n = join.getInputs().size(); i < n; i++) {
            final int predicate = isJoinedSubqueryInput(modelBase, i) ? joinedSubqueryIndex(modelBase, i) : -1;
            final ExpressionNode value = predicate < 0 || joinedSubqueries.isValue(predicate) ? null : joinedSubqueries.getInValue(predicate);
            if (value != null) {
                setOnScope(join, -1);
                final BoundExpression bound = ctx.functionBinder.bindValue(value, join.getOutput(), sourceAlias(source), executionContext);
                if (bound.isVolatile()) {
                    throw SqlException.$(value.position, "non-deterministic value is not supported in IN (query)");
                }
                joinedSubqueries.setBoundInValue(predicate, bound);
            }
        }
    }

    /**
     * Joins the value sub-query of WHERE at {@code value} in {@link #joinedSubqueries} as a dependent LEFT step after the
     * block's sources, the first {@code sourceInputCount} inputs, when it is correlated, see
     * {@link Subquery#isCorrelated}; WHERE reads any other as its cursor. The step's body yields at most one row, so
     * that the step joins one value to each row, NULL when it yields none, as LEFT JOIN LATERAL (query) ON true does;
     * decorrelation turns it into ordinary joins. The join's output carries the query's columns hidden: WHERE reads
     * the value as the visible one, by id, see {@link FunctionBinder#addValueSubquery}.
     */
    private boolean isJoinedUncorrelatedScalar(int value, OutputSchema scope, Subquery subquery, SqlExecutionContext executionContext) {
        if (subquery.isCorrelated()
                || executionContext.getQueryEngine() != QueryEngine.BATCH
                || executionContext.isLiveViewCompile()
                || executionContext.isMatViewCompile()) {
            return false;
        }
        final ExpressionNode parent = joinedSubqueries.getValueParent(value);
        if (parent == null) {
            return false;
        }
        if (SqlKeywords.isCastKeyword(parent.token) || Chars.equals(parent.token, "::")) {
            return false;
        }
        if (parent.type == ExpressionNode.OPERATION) {
            if (parent.paramCount == 2 && (isDirectComparisonOp(parent.token)
                    || SqlKeywords.isAndKeyword(parent.token) || SqlKeywords.isOrKeyword(parent.token))) {
                return false;
            }
            if (parent.paramCount == 1 && SqlKeywords.isNotKeyword(parent.token)) {
                return false;
            }
        }
        final LogicalPlan query = subquery.getRoot();
        final int valueIndex = visibleColumnIndex(query.getOutput());
        if (valueIndex < 0 || !LogicalPlans.isAtMostOneRow(query)) {
            return false;
        }
        if (parent.paramCount == 3 && SqlKeywords.isBetweenKeyword(parent.token)) {
            if (ColumnType.isTimestamp(query.getOutput().getColumnType(valueIndex))) {
                return false;
            }
            final ExpressionNode target = parent.args.getQuick(2);
            if (target != null && target.type == ExpressionNode.LITERAL) {
                final int col = FunctionBinder.findColumn(target, scope, null);
                if (col >= 0 && ColumnType.isTimestamp(scope.getColumnType(col))) {
                    return false;
                }
            }
        }
        return true;
    }

    private void bindValueInput(JoinPlan join, int value, int sourceInputCount, SqlExecutionContext executionContext) throws SqlException {
        Subquery subquery = joinedSubqueries.getSubquery(value);
        if (subquery == null) {
            subquery = bindValueSubquery(value, lateralBinder.correlationScope(join, sourceInputCount), executionContext);
        }
        final boolean isUncorrelatedScalar = !subquery.isCorrelated()
                && isJoinedUncorrelatedScalar(value, join.getOutput(), subquery, executionContext);
        if (!subquery.isCorrelated() && !isUncorrelatedScalar) {
            return;
        }
        final ExpressionNode node = joinedSubqueries.getQueryNode(value);
        final LogicalPlan query = subquery.getRoot();
        final OutputSchema queryOutput = query.getOutput();
        final int valueIndex = visibleColumnIndex(queryOutput);
        if (valueIndex < 0) {
            throw SqlException.$(node.position, "select must provide exactly one column");
        }
        if (!LogicalPlans.isAtMostOneRow(query)) {
            throw SqlException.$(node.position, "correlated scalar sub-query must return at most one row: aggregate without GROUP BY or LIMIT 1");
        }
        if (subquery.isCorrelated() && hasCorrelatedWindow(query)) {
            throw SqlException.$(node.position, "window functions are not supported in a correlated scalar sub-query");
        }
        if (isUncorrelatedScalar) {
            ctx.functionBinder.detachValueSubquery(subquery);
        }
        final int index = join.getInputs().size();
        final CharSequence alias = unnamedAlias(node.queryModel);
        final JoinKind kind = isUncorrelatedScalar && isGuaranteedSingleRow(query) ? JoinKind.CROSS : JoinKind.LEFT_OUTER;
        final JoinInput step = ctx.planNodes.joinInputs.next().of(query, kind, alias, node.position);
        step.setSubquery(true);
        step.setExpressionSubquery(subquery);
        if (subquery.isCorrelated()) {
            step.setDependent(true);
            addSubqueryDependencies(join, index, query);
        }
        inputModels.add(-1 - value);
        join.getInputs().add(step);
        final OutputSchema output = join.getOutput();
        for (int i = 0, n = queryOutput.getColumnCount(); i < n; i++) {
            output.addColumnAs(queryOutput, i, queryOutput.getColumnId(i), queryOutput.getColumnName(i), false, alias);
        }
        ctx.functionBinder.addValueSubquery(node.queryModel, subquery, queryOutput.getColumnId(valueIndex));
    }

    /**
     * Prepares the value sub-queries of the conjunct that reads the one at {@code first} before any other to bind over
     * {@code scope}, the block's sources, as the conjunct itself would bind them: after the names it reads resolve, and
     * first the low bound of a BETWEEN of a native timestamp, one of {@link BindScope#joinNativeTimestampIds}, see
     * {@link ProjectedOffsetRewriter#bindTimestampBetweenLowerBound}.
     */
    private void beginValueConjunct(int first, OutputSchema scope, CharSequence alias) throws SqlException {
        final ExpressionNode conjunct = joinedSubqueries.getConjunct(first);
        binder.hasSinglePredicateSource(conjunct, scope, null, alias);
        final ExpressionNode low = ProjectedOffsetRewriter.findTimestampBetweenLowerBound(conjunct, scope, alias, ctx.scope().joinNativeTimestampIds);
        if (low != null) {
            joinedSubqueries.bindFirst(first, low);
        }
    }

    /**
     * Whether WHERE keeps the set filter candidate at {@code predicate} in {@link #joinedSubqueries} as a filter, see
     * {@link #resolveSetFilters}: it binds the candidate's query over {@code scope} to learn whether the query reads a
     * column of the block. In batch mode, non-trivial SYMBOL {@code IN}/{@code NOT IN} sub-queries lower to parallel
     * hash SEMI/ANTI joins unless the sub-query returns at most one row, has a non-text output column (preserving
     * untyped {@code SELECT NULL} and type errors), or feeds a small set into an indexed SYMBOL column.
     */
    private boolean isSetFilter(
            int predicate,
            OutputSchema scope,
            @Nullable JoinPlan sourceJoin,
            int sourceInputCount,
            @Nullable LogicalPlan singleInput,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final int column = FunctionBinder.findColumn(joinedSubqueries.getInValue(predicate), scope, null);
        if (column < 0 || !ColumnType.isSymbol(scope.getColumnType(column))) {
            return false;
        }
        final ExpressionNode node = joinedSubqueries.getQueryNode(predicate);
        final Subquery subquery = ctx.functionBinder.bindValueSubquery(node, scope, executionContext);
        if (subquery.isCorrelated()) {
            joinedSubqueries.setSubquery(predicate, subquery);
            return false;
        }
        final LogicalPlan root = subquery.getRoot();
        final int columnId = scope.getColumnId(column);
        final LogicalPlan targetInput = findIndexedSymbolInput(sourceJoin, sourceInputCount, singleInput, columnId);
        if (executionContext.isMatViewCompile()
                || !isSymbolSemiJoinCandidate(root)
                || isAtMostOneRowSubquery(root, node.queryModel)
                || (!joinedSubqueries.isAnti(predicate) && isSmallIndexedSymbolSet(targetInput, columnId, root))) {
            ctx.functionBinder.addValueSubquery(node.queryModel, subquery, -1);
            return true;
        }
        ctx.functionBinder.detachValueSubquery(subquery);
        joinedSubqueries.setSubquery(predicate, subquery);
        return false;
    }

    private boolean isSmallIndexedSymbolSet(@Nullable LogicalPlan targetInput, int columnId, LogicalPlan subqueryRoot) {
        if (findIndexedSymbolScan(targetInput, columnId) == null) {
            return false;
        }
        return smallIndexedSymbolSetBound(subqueryRoot, MAX_INDEXED_SYMBOL_SET_ROWS, 0) >= 0;
    }

    private long smallIndexedSymbolSetBound(@Nullable LogicalPlan node, long maxRows, int depth) {
        if (node == null || maxRows < 0 || depth > 64) {
            return -1;
        }
        LogicalPlan cur = node;
        long cap = maxRows;
        while (cur != null) {
            if (cur instanceof LimitPlan limit) {
                final BoundExpression hi = limit.getHi();
                final BoundExpression lo = limit.getLo();
                if (hi instanceof ConstantExpression hiConst && !hiConst.isNull()) {
                    final long hiVal = hiConst.getLongValue();
                    if (hiVal >= 0 && hiVal <= cap) {
                        return hiVal;
                    }
                    if (lo instanceof ConstantExpression loConst && !loConst.isNull()) {
                        final long loVal = loConst.getLongValue();
                        if (loVal >= 0 && hiVal >= loVal && (hiVal - loVal) <= cap) {
                            return hiVal - loVal;
                        }
                    }
                } else if (hi == null && lo instanceof ConstantExpression loConst && !loConst.isNull()) {
                    final long loVal = loConst.getLongValue();
                    if (loVal != Long.MIN_VALUE && Math.abs(loVal) <= cap) {
                        return Math.abs(loVal);
                    }
                }
                cur = limit.getChild();
            } else if (cur instanceof AggregatePlan agg) {
                if (agg.isSingleGroup()) {
                    return cap >= 1 ? 1 : -1;
                }
                if (agg.hasGroupingSets()) {
                    return -1;
                }
                cur = agg.getChild();
            } else if (cur instanceof ProjectPlan || cur instanceof FilterPlan || cur instanceof DistinctPlan
                    || cur instanceof SortPlan) {
                cur = ((UnaryPlan) cur).getChild();
            } else if (cur instanceof ScanPlan subScan) {
                final long rows = ctx.planTables.of(subScan).getRowCount();
                return rows >= 0 && rows <= cap ? rows : -1;
            } else if (cur instanceof FunctionSourcePlan source) {
                if (source.isEmpty()) {
                    return 0;
                }
                final FunctionExpression call = ctx.functionSources.getCall(source);
                if (call != null && Chars.equalsIgnoreCase(call.getName(), "long_sequence")
                        && call.getArgumentCount() >= 1
                        && call.argumentAt(0) instanceof ConstantExpression countConst
                        && !countConst.isNull()
                        && LogicalPlans.isInteger(countConst.getDataType())) {
                    final long rows = countConst.getLongValue();
                    return rows >= 0 && rows <= cap ? rows : -1;
                }
                return -1;
            } else if (cur instanceof SetOperationPlan setOp) {
                final SetOperationKind kind = setOp.getOperation();
                if (kind == SetOperationKind.UNION || kind == SetOperationKind.UNION_ALL) {
                    final long leftRows = smallIndexedSymbolSetBound(setOp.getLeft(), cap, depth + 1);
                    if (leftRows < 0) {
                        return -1;
                    }
                    final long rightRows = smallIndexedSymbolSetBound(setOp.getRight(), cap - leftRows, depth + 1);
                    return rightRows < 0 ? -1 : leftRows + rightRows;
                }
                if (kind == SetOperationKind.EXCEPT || kind == SetOperationKind.EXCEPT_ALL) {
                    return smallIndexedSymbolSetBound(setOp.getLeft(), cap, depth + 1);
                }
                if (kind == SetOperationKind.INTERSECT || kind == SetOperationKind.INTERSECT_ALL) {
                    final long leftRows = smallIndexedSymbolSetBound(setOp.getLeft(), cap, depth + 1);
                    return leftRows >= 0 ? leftRows : smallIndexedSymbolSetBound(setOp.getRight(), cap, depth + 1);
                }
                return -1;
            } else {
                return -1;
            }
        }
        return -1;
    }

    private @Nullable BoundExpression bindShortCircuitGuard(
            @Nullable ExpressionNode guardNode,
            OutputSchema scope,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (guardNode == null) {
            return null;
        }
        BoundExpression combined = null;
        final int mark = conjunctionStack.size();
        conjunctionStack.add(guardNode);
        try {
            while (conjunctionStack.size() > mark) {
                final int last = conjunctionStack.size() - 1;
                final ExpressionNode cur = conjunctionStack.getQuick(last);
                conjunctionStack.setPos(last);
                if (ctx.functionBinder.isIntrinsicConjunction(cur)) {
                    conjunctionStack.add(cur.rhs);
                    conjunctionStack.add(cur.lhs);
                    continue;
                }
                final BoundExpression boundGuard = ctx.functionBinder.bindPredicate(cur, scope, null, executionContext);
                if (boundGuard.isVolatile()
                        || LogicalPlans.isUnstableWithinExecution(boundGuard)
                        || Fallibility.mayFailOnColumnValue(boundGuard)
                        || SqlExecutionRequirements.isObserved(boundGuard)
                        || !ColumnType.isBoolean(boundGuard.getDataType())) {
                    break;
                }
                combined = combined == null
                        ? boundGuard
                        : ctx.functionBinder.bindCall("and", cur.position, combined, boundGuard, scope, executionContext);
            }
        } finally {
            conjunctionStack.setPos(mark);
        }
        return combined != null ? ctx.expressionRewriter.toOuterColumns(combined, scope) : null;
    }

    private BoundExpression wrapPredicateWithGuard(
            BoundExpression outerGuard,
            BoundExpression predicate,
            OutputSchema output,
            int pos,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final ObjList<BoundExpression> callArgs = ctx.functionBinder.getCallArguments();
        final int argBase = callArgs.size();
        try {
            callArgs.add(outerGuard);
            callArgs.add(predicate);
            callArgs.add(ctx.planNodes.constants.next().ofBoolean(false, pos));
            return ctx.functionBinder.bindCall("case", pos, argBase, output, executionContext);
        } finally {
            callArgs.set(argBase, callArgs.size(), null);
            callArgs.setPos(argBase);
        }
    }

    private void resolveNestedPredicate(
            int index,
            OutputSchema scope,
            @Nullable JoinPlan sourceJoin,
            int sourceInputCount,
            @Nullable LogicalPlan singleInput,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (joinedSubqueries.getInValue(index) == null) {
            resolveNestedExists(index, scope, executionContext);
        } else {
            resolveNestedIn(index, scope, sourceJoin, sourceInputCount, singleInput, executionContext);
        }
    }

    /**
     * Resolves a nested {@code EXISTS (query)} below OR, NOT, or CASE over the block's bound source {@code scope}.
     * Caps uncorrelated sub-queries with {@code LIMIT 1} and applies any short-circuit guard around fallible
     * correlated filters before lowering into a mark-join {@code count()} aggregate.
     */
    private void resolveNestedExists(int index, OutputSchema scope, SqlExecutionContext executionContext) throws SqlException {
        final ExpressionNode existsNode = joinedSubqueries.getNode(index);
        final ExpressionNode queryNode = existsNode.rhs;
        final int pos = existsNode.position;
        final Subquery sub = ctx.functionBinder.bindValueSubquery(queryNode, scope, executionContext);
        LogicalPlan resolvedInnerRoot = sub.getRoot();
        final boolean isMarkCorrelated = sub.isCorrelated();
        if (!isMarkCorrelated) {
            if (PhysicalProperties.rowBoundLimit(resolvedInnerRoot) > 1) {
                final LimitPlan limit = ctx.planNodes.limits.next().of(
                        resolvedInnerRoot,
                        ctx.planNodes.constants.next().ofInt(1, pos),
                        null,
                        pos
                );
                limit.deriveOutput();
                resolvedInnerRoot = limit;
            }
        } else {
            final ExpressionNode guardNode = joinedSubqueries.getGuard(index);
            if (guardNode != null) {
                LogicalPlan parent = null;
                LogicalPlan cur = resolvedInnerRoot;
                while (cur instanceof ProjectPlan project) {
                    parent = project;
                    cur = project.getChild();
                }
                if (cur instanceof FilterPlan innerFilter && Fallibility.mayFailOnColumnValue(innerFilter.getPredicate())) {
                    final BoundExpression outerGuard = bindShortCircuitGuard(guardNode, scope, executionContext);
                    if (outerGuard != null) {
                        final BoundExpression guarded = wrapPredicateWithGuard(
                                outerGuard,
                                innerFilter.getPredicate(),
                                innerFilter.getChild().getOutput(),
                                innerFilter.getPosition(),
                                executionContext
                        );
                        final FilterPlan replacement = ctx.planNodes.filters.next().of(
                                innerFilter.getChild(),
                                guarded,
                                innerFilter.getPosition()
                        );
                        if (parent != null) {
                            parent.replaceInput(0, replacement);
                        } else {
                            resolvedInnerRoot = replacement;
                        }
                    }
                }
            }
        }

        final FunctionExpression count = (FunctionExpression) ctx.functionBinder.bindCall(
                "count",
                pos,
                ctx.functionBinder.getCallArguments().size(),
                resolvedInnerRoot.getOutput(),
                executionContext
        );
        final AggregatePlan agg = ctx.planNodes.aggregates.next().of(resolvedInnerRoot, pos);
        agg.getAggregates().add(count);
        agg.getOutput().add(ctx.planNodes.nextColumnId(), "__qdb_mark", count.getDataType(), true);

        final QueryModel markModel = joinedSubqueries.nextMarkModel(pos);
        final Subquery markSub;
        if (isMarkCorrelated) {
            markSub = ctx.planNodes.subqueries.next().ofCorrelated(agg, sub.getDepth(), markModel);
        } else {
            markSub = sub.of(agg, sub.getDepth(), sub.isStable(), markModel);
            ctx.functionBinder.addValueSubquery(markModel, markSub, -1);
        }
        joinedSubqueries.resolveNestedValue(index, markSub, markModel);
    }

    /**
     * Resolves a nested {@code value IN (query)} below OR, NOT, or CASE over the block's bound source {@code scope}.
     * Keeps small or non-candidate uncorrelated SYMBOL predicates on the native {@code InSymbolCursorFunctionFactory}
     * path and converts all other cases into a logical mark-join aggregate over the bound inner plan.
     */
    private void resolveNestedIn(
            int index,
            OutputSchema scope,
            @Nullable JoinPlan sourceJoin,
            int sourceInputCount,
            @Nullable LogicalPlan singleInput,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final ExpressionNode inNode = joinedSubqueries.getNode(index);
        final ExpressionNode lhsNode = inNode.lhs;
        final ExpressionNode queryNode = inNode.rhs;
        final int pos = inNode.position;
        final BoundExpression boundLhs = ctx.functionBinder.bindValue(lhsNode, scope, null, executionContext);
        final boolean isSymbolCandidate = ColumnType.isSymbol(boundLhs.getDataType())
                && (lhsNode.type == ExpressionNode.LITERAL || JoinedSubqueries.isExplicitSymbolCast(lhsNode));

        final Subquery boundSubquery;
        final LogicalPlan innerRoot;
        final boolean isInnerCorrelated;
        if (isSymbolCandidate) {
            boundSubquery = ctx.functionBinder.bindValueSubquery(queryNode, scope, executionContext);
            if (!boundSubquery.isCorrelated()) {
                final LogicalPlan root = boundSubquery.getRoot();
                final boolean isSmallIndexed = boundLhs instanceof ColumnExpression col && !col.isCast()
                        && isSmallIndexedSymbolSet(
                        findIndexedSymbolInput(sourceJoin, sourceInputCount, singleInput, col.getColumnId()),
                        col.getColumnId(),
                        root
                );
                if (executionContext.isMatViewCompile()
                        || !isSymbolSemiJoinCandidate(root)
                        || isAtMostOneRowSubquery(root, queryNode.queryModel)
                        || isSmallIndexed) {
                    ctx.functionBinder.addValueSubquery(queryNode.queryModel, boundSubquery, -1);
                    joinedSubqueries.resolveKept(index);
                    return;
                }
            }
            innerRoot = boundSubquery.getRoot();
            isInnerCorrelated = boundSubquery.isCorrelated();
        } else {
            boundSubquery = null;
            innerRoot = null;
            isInnerCorrelated = false;
        }

        if (boundLhs.isVolatile() || LogicalPlans.isUnstableWithinExecution(boundLhs)) {
            throw SqlException.$(lhsNode.position, "non-deterministic value is not supported in IN (query)");
        }
        if (SqlExecutionRequirements.isObserved(boundLhs)) {
            throw SqlException.$(lhsNode.position, "side-effecting value is not supported in IN (query)");
        }

        final BoundExpression outerLhs = ctx.expressionRewriter.toOuterColumns(boundLhs, scope);
        final boolean hasOuterLhs = ctx.expressionRewriter.hasOuterColumnMapped();
        BoundExpression outerGuard = null;
        boolean hasOuterGuard = false;
        if (Fallibility.mayFailOnColumnValue(boundLhs)) {
            outerGuard = bindShortCircuitGuard(joinedSubqueries.getGuard(index), scope, executionContext);
            if (outerGuard != null) {
                hasOuterGuard = ctx.expressionRewriter.hasOuterColumnMapped();
            }
        }

        final Subquery reusableUncorrelated;
        final LogicalPlan resolvedInnerRoot;
        final boolean isMarkCorrelated;
        final int markDepth;
        if (innerRoot != null) {
            resolvedInnerRoot = innerRoot;
            isMarkCorrelated = isInnerCorrelated || hasOuterLhs || hasOuterGuard
                    || LogicalPlans.hasSubquery(outerLhs) || outerGuard != null && LogicalPlans.hasSubquery(outerGuard);
            if (isMarkCorrelated) {
                if (!isInnerCorrelated) {
                    ctx.functionBinder.detachValueSubquery(boundSubquery);
                }
                reusableUncorrelated = null;
            } else {
                reusableUncorrelated = boundSubquery;
            }
            markDepth = boundSubquery.getDepth();
        } else if (hasOuterLhs || hasOuterGuard || LogicalPlans.hasSubquery(outerLhs)
                || outerGuard != null && LogicalPlans.hasSubquery(outerGuard)) {
            reusableUncorrelated = null;
            final int outerColumnBase = ctx.scope().outerColumnCount();
            try {
                resolvedInnerRoot = lateralBinder.bindSubqueryPredicate(queryNode.queryModel, scope, executionContext);
            } finally {
                if (ctx.scope().outerOrNull() != null) {
                    ctx.scope().outer().columnIds.setPos(outerColumnBase);
                }
            }
            isMarkCorrelated = true;
            markDepth = ctx.scopeDepth() + 1;
        } else {
            final Subquery sub = ctx.functionBinder.bindValueSubquery(queryNode, scope, executionContext);
            resolvedInnerRoot = sub.getRoot();
            isMarkCorrelated = sub.isCorrelated();
            reusableUncorrelated = isMarkCorrelated ? null : sub;
            markDepth = sub.getDepth();
        }

        final OutputSchema innerOutput = resolvedInnerRoot.getOutput();
        final int innerColIndex = firstVisibleColumnIndex(innerOutput);
        if (innerColIndex < 0) {
            throw SqlException.$(queryNode.position, "select must provide exactly one column");
        }
        final ColumnExpression innerColExpr = ctx.planNodes.columns.next().of(
                innerOutput.getColumnId(innerColIndex),
                innerOutput.getColumnType(innerColIndex),
                queryNode.position
        );
        final BoundExpression eq = ctx.functionBinder.bindCall("=", pos, outerLhs, innerColExpr, innerOutput, executionContext);
        final BoundExpression filterPred = outerGuard != null
                ? wrapPredicateWithGuard(outerGuard, eq, innerOutput, pos, executionContext)
                : eq;
        final FilterPlan filter = ctx.planNodes.filters.next().of(resolvedInnerRoot, filterPred, pos);
        final FunctionExpression count = (FunctionExpression) ctx.functionBinder.bindCall(
                "count",
                pos,
                ctx.functionBinder.getCallArguments().size(),
                filter.getOutput(),
                executionContext
        );
        final AggregatePlan agg = ctx.planNodes.aggregates.next().of(filter, pos);
        agg.getAggregates().add(count);
        agg.getOutput().add(ctx.planNodes.nextColumnId(), "__qdb_mark", count.getDataType(), true);

        final QueryModel markModel = joinedSubqueries.nextMarkModel(pos);
        final Subquery markSub;
        if (isMarkCorrelated) {
            markSub = ctx.planNodes.subqueries.next().ofCorrelated(agg, markDepth, markModel);
        } else {
            assert reusableUncorrelated != null;
            markSub = reusableUncorrelated.of(agg, markDepth, reusableUncorrelated.isStable(), markModel);
            ctx.functionBinder.addValueSubquery(markModel, markSub, -1);
        }
        joinedSubqueries.resolveNestedValue(index, markSub, markModel);
    }

    /**
     * Binds the value sub-query at {@code value} in {@link #joinedSubqueries} over {@code correlationScope}, the
     * block's sources, see {@link FunctionBinder#bindValueSubquery}. WHERE reads one that is not correlated as its
     * cursor, see {@link FunctionBinder#addValueSubquery}.
     */
    private Subquery bindValueSubquery(int value, OutputSchema correlationScope, SqlExecutionContext executionContext) throws SqlException {
        final ExpressionNode node = joinedSubqueries.getQueryNode(value);
        final Subquery subquery = ctx.functionBinder.bindValueSubquery(node, correlationScope, executionContext);
        joinedSubqueries.setSubquery(value, subquery);
        if (!subquery.isCorrelated()) {
            ctx.functionBinder.addValueSubquery(node.queryModel, subquery, -1);
        }
        return subquery;
    }

    /**
     * Collects into {@link #tmpConjuncts} the conjuncts of the expression.
     */
    private void collectConjuncts(ExpressionNode expression) {
        if (!ctx.functionBinder.isIntrinsicConjunction(expression)) {
            tmpConjuncts.add(expression);
            return;
        }
        final int mark = conjunctionStack.size();
        conjunctionStack.add(expression);
        try {
            while (conjunctionStack.size() > mark) {
                final int last = conjunctionStack.size() - 1;
                final ExpressionNode cur = conjunctionStack.getQuick(last);
                conjunctionStack.setPos(last);
                if (ctx.functionBinder.isIntrinsicConjunction(cur)) {
                    conjunctionStack.add(cur.rhs);
                    conjunctionStack.add(cur.lhs);
                } else {
                    tmpConjuncts.add(cur);
                }
            }
        } finally {
            conjunctionStack.setPos(mark);
        }
    }

    /**
     * Collects into {@link #tmpConjuncts} the conjuncts of the expression that {@link #isOuterKey} does not accept.
     */
    private void collectNonOuterKeys(ExpressionNode expression, JoinPlan join, JoinInput slave) {
        if (expression.isAnd()) {
            collectNonOuterKeys(expression.lhs, join, slave);
            collectNonOuterKeys(expression.rhs, join, slave);
        } else if (!isOuterKey(expression, join, slave)) {
            tmpConjuncts.add(expression);
        }
    }

    /**
     * Collects into {@link #tmpConjuncts} the conjuncts of a SPLICE join's ON clause that cannot key it: all but the
     * equalities of a column of the slave with a column of an earlier input.
     */
    private void collectSpliceResiduals(ExpressionNode expression, JoinPlan join, JoinInput slave) throws SqlException {
        if (expression == null) {
            return;
        }
        if (ctx.functionBinder.isIntrinsicConjunction(expression)) {
            collectSpliceResiduals(expression.lhs, join, slave);
            collectSpliceResiduals(expression.rhs, join, slave);
            return;
        }
        if (isColumnEquality(expression, join)) {
            final OutputSchema output = join.getOutput();
            final OutputSchema slaveOutput = slave.getSourceOutput();
            final boolean isLeftSlave = slaveOutput.getColumnIndexById(output.getColumnId(FunctionBinder.checkColumn(expression.lhs, equalityLeftIndex, output, null))) >= 0;
            final boolean isRightSlave = slaveOutput.getColumnIndexById(output.getColumnId(FunctionBinder.checkColumn(expression.rhs, equalityRightIndex, output, null))) >= 0;
            if (isLeftSlave != isRightSlave) {
                return;
            }
        }
        tmpConjuncts.add(expression);
    }

    private int andPrecedence() {
        return OperatorExpression.chooseRegistry(configuration.getCairoSqlLegacyOperatorPrecedence()).getOperatorDefinition("and").precedence;
    }

    /**
     * Returns the conjunction of {@link #tmpConjuncts}, null when there are none, and clears them. It has the
     * precedence of AND, so that an error message writes it as the statement does.
     */
    private @Nullable ExpressionNode combineConjuncts() {
        final ExpressionNode conjunction = ctx.combinePredicates(tmpConjuncts, andPrecedence());
        tmpConjuncts.clear();
        return conjunction;
    }

    /**
     * Records for each input of the join how many columns of the join's output come from it and the inputs before it,
     * and how many come from the inputs before its comma group.
     */
    private void collectColumnEnds(JoinPlan join, QueryModel source, int modelBase) {
        final BindScope.JoinScope joinScope = ctx.scope().join();
        final IntList columnEnds = joinScope.columnEnds;
        final IntList columnStarts = joinScope.columnStarts;
        final ObjList<JoinInput> inputs = join.getInputs();
        columnEnds.clear();
        columnStarts.clear();
        for (int i = 0, columnCount = 0, groupStart = 0, n = inputs.size(); i < n; i++) {
            final JoinInput input = inputs.getQuick(i);
            if (input.getUnnest() != null && input.getUnnest().isStandalone()) {
                // it hides the one-row source before it
                columnEnds.setAll(i, 0);
                columnStarts.setAll(i, 0);
                columnCount = 0;
                groupStart = 0;
            } else if (i > 0 && !isJoinedSubqueryInput(modelBase, i) && joinModel(source, modelBase, i).isCommaJoin()) {
                groupStart = columnCount;
            }
            columnCount += input.getSourceOutput().getColumnCount();
            columnEnds.add(columnCount);
            columnStarts.add(groupStart);
        }
        assert columnEnds.getLast() == join.getOutput().getColumnCount();
    }

    /**
     * Collects the conjuncts of the INNER ON clause of the input {@code origin} that read a later input. Such a
     * conjunct filters the joined rows as a WHERE conjunct does. Ahead of a RIGHT, FULL or SPLICE join, whose rows
     * WHERE would filter too, it joins the ON clause of the last input it reads, which has to be an INNER or CROSS one.
     */
    private void collectForwardConditions(
            ExpressionNode expression, JoinPlan join, int origin, boolean hasNonEquiNullingJoin
    ) throws SqlException {
        final int mark = conjunctionStack.size();
        conjunctionStack.add(expression);
        try {
            while (conjunctionStack.size() > mark) {
                final int lastIdx = conjunctionStack.size() - 1;
                final ExpressionNode cur = conjunctionStack.getQuick(lastIdx);
                conjunctionStack.setPos(lastIdx);
                if (cur.isAnd()) {
                    conjunctionStack.add(cur.rhs);
                    conjunctionStack.add(cur.lhs);
                    continue;
                }
                final int last = lastJoinReferenceSource(cur, join);
                int target = -1;
                for (int i = origin + 1, n = join.getInputs().size(); i < n; i++) {
                    if (join.getInputs().getQuick(i).getJoinType().isMasterNulling()) {
                        if (i <= last || join.getInputs().getQuick(last).getJoinType().isBarrier()) {
                            throw forwardJoinReference(findForwardJoinReference(cur, join, origin));
                        }
                        target = last;
                        break;
                    }
                }
                collectJoinConditions(cur, join, target, true, hasNonEquiNullingJoin);
            }
        } finally {
            conjunctionStack.setPos(mark);
        }
    }

    private ExpressionNode collectJoinConditions(
            ExpressionNode expression, JoinPlan join, int origin, boolean hasBarriers, boolean hasNonEquiNullingJoin
    ) throws SqlException {
        if (expression == null) {
            return null;
        }
        if (!ctx.functionBinder.isIntrinsicConjunction(expression)) {
            return collectSingleJoinCondition(expression, join, origin, hasBarriers, hasNonEquiNullingJoin);
        }
        final int mark = conjunctionStack.size();
        conjunctionStack.add(expression);
        ExpressionNode combined = null;
        try {
            while (conjunctionStack.size() > mark) {
                final int last = conjunctionStack.size() - 1;
                final ExpressionNode cur = conjunctionStack.getQuick(last);
                conjunctionStack.setPos(last);
                if (cur == null) {
                    continue;
                }
                if (ctx.functionBinder.isIntrinsicConjunction(cur)) {
                    conjunctionStack.add(cur.rhs);
                    conjunctionStack.add(cur.lhs);
                } else {
                    final ExpressionNode kept = collectSingleJoinCondition(cur, join, origin, hasBarriers, hasNonEquiNullingJoin);
                    if (kept != null) {
                        combined = ctx.combinePredicates(combined, kept);
                    }
                }
            }
            return combined;
        } finally {
            conjunctionStack.setPos(mark);
        }
    }

    private ExpressionNode collectSingleJoinCondition(
            ExpressionNode expression, JoinPlan join, int origin, boolean hasBarriers, boolean hasNonEquiNullingJoin
    ) throws SqlException {
        if (isColumnEquality(expression, join)) {
            final OutputSchema output = join.getOutput();
            final int leftIndex = FunctionBinder.checkColumn(expression.lhs, equalityLeftIndex, output, null);
            final int rightIndex = FunctionBinder.checkColumn(expression.rhs, equalityRightIndex, output, null);
            final int leftId = output.getColumnId(leftIndex);
            final int rightId = output.getColumnId(rightIndex);
            final int leftSource = joinOutputSource(join, leftIndex);
            final int rightSource = joinOutputSource(join, rightIndex);
            if ((!hasBarriers || canExtractJoinKey(join, leftSource, rightSource, origin, hasNonEquiNullingJoin))
                    && !isForwardLeftFilteredKey(leftSource, rightSource, origin)) {
                joinGraphBuilder.addEquality(leftSource, leftId, joinKeyName(expression.lhs, output, leftIndex), expression.lhs.position,
                        rightSource, rightId, joinKeyName(expression.rhs, output, rightIndex), expression.rhs.position, origin);
                return null;
            }
        }
        return routeJoinResidual(expression, join, origin);
    }

    /**
     * Orders the input {@code origin} after the inputs its ON clause reads. An INNER or CROSS input commutes with the
     * INNER and CROSS inputs before it, so a condition on such an input orders neither: the optimiser keys whichever
     * of the two joins later, and filters a residual conjunct once both have joined. Neither does a condition on the
     * input of a LEFT step before it that reads no later input: the condition filters the inner join of the rows before
     * the INNER or CROSS input, so the optimiser filters it once both have joined, after the LEFT step NULL-extends its
     * rows, as it does a WHERE conjunct; a key on the LEFT input still orders the INNER or CROSS input after it.
     */
    private void collectJoinDependencies(ExpressionNode expression, JoinPlan join, int origin, boolean isDeferred) {
        if (expression == null) {
            return;
        }
        final int source = expression.type == ExpressionNode.LITERAL ? joinReferenceSource(expression, join) : -1;
        if (source >= 0) {
            if (source > origin) {
                if (!isDeferred) {
                    throw new IllegalStateException("forward ON reference outside a deferred join");
                }
                if (firstForwardJoinReference == null) {
                    firstForwardJoinReference = expression;
                }
            }
            final ObjList<JoinInput> inputs = join.getInputs();
            final JoinKind sourceType = inputs.getQuick(source).getJoinType();
            final boolean isCommutingLeftSource = sourceType == JoinKind.LEFT_OUTER && !forwardLeftJoinInputs.contains(source);
            if (source > origin || sourceType.isBarrier() && !isCommutingLeftSource || inputs.getQuick(origin).getJoinType().isBarrier()) {
                joinGraphBuilder.addOrderingConstraint(source, origin);
            } else {
                joinGraphBuilder.addReference(source, origin);
            }
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            collectJoinDependencies(expression.operandAt(i), join, origin, isDeferred);
        }
    }

    /**
     * Collects the join keys and ordering constraints of the join's ON conditions and WHERE clause into its graph,
     * filtering forward references when the constraints with them admit no order; returns the constant WHERE terms.
     */
    private ExpressionNode collectJoinGraph(JoinPlan join, JoinGraph graph, QueryModel source, ExpressionNode where,
                                            int latestOnInputBase, int dependencyBase, int modelBase, boolean hasBarriers,
                                            SqlExecutionContext executionContext) throws SqlException {
        final BindScope.JoinScope joinScope = ctx.scope().join();
        graph.clear();
        joinGraphBuilder.collect(join, graph);
        joinScope.residualNodes.clear();
        joinScope.residualClauses.clear();
        joinScope.residualOrigins.clear();
        joinScope.onNodes.clear();
        joinScope.onNodes.setPos(join.getInputs().size());
        deferredJoinInputs.clear();
        firstForwardJoinReference = null;
        if (!isForwardLeftKeyFiltered) {
            forwardLeftJoinInputs.clear();
        }
        nonEquiNullingJoinInputs.clear();
        nullingJoinBoundaries.clear();
        for (int i = 1, n = join.getInputs().size(); i < n; i++) {
            final JoinKind type = join.getInputs().getQuick(i).getJoinType();
            if (type == JoinKind.RIGHT_OUTER || type == JoinKind.FULL_OUTER) {
                final ExpressionNode criteria = joinModel(source, modelBase, i).getJoinCriteria();
                setOnScope(join, i);
                if (criteria != null && !hasOwnJoinKey(criteria, join, i)) {
                    nonEquiNullingJoinInputs.add(i);
                }
            }
        }
        final boolean hasNonEquiNullingJoin = nonEquiNullingJoinInputs.size() > 0;
        setOnScope(join, -1);
        splitJoinTerms(where, JoinTerms.CONSTANT, join, -1);
        final ExpressionNode whereConstants = selectedTerms;
        collectJoinConditions(rejectedTerms, join, -1, hasBarriers, hasNonEquiNullingJoin);
        final JoinInput master = join.getInputs().getQuick(0);
        int lastForwardLeftInput = 0;
        int lastNullingInput = 0;
        for (int i = dependencyBase, n = lateralDependencyInputs.size(); i < n; i++) {
            joinGraphBuilder.addDependency(lateralDependencyParents.getQuick(i), lateralDependencyInputs.getQuick(i));
        }
        for (int i = 1, n = join.getInputs().size(); i < n; i++) {
            final JoinInput slave = join.getInputs().getQuick(i);
            if (isJoinedSubqueryInput(modelBase, i)) {
                final int joined = joinedSubqueryIndex(modelBase, i);
                if (!joinedSubqueries.isValue(joined)) {
                    collectSubqueryPredicate(join, i, joined, dependencyBase);
                }
                continue;
            }
            final QueryModel occurrence = joinModel(source, modelBase, i);
            final boolean isBarrier = slave.getJoinType().isBarrier();
            setOnScope(join, i);
            ExpressionNode onCriteria = occurrence.getJoinCriteria();
            final ObjList<ExpressionNode> shorthand = occurrence.getJoinColumns();
            for (int k = 0, count = shorthand.size(); k < count; k++) {
                final ExpressionNode column = shorthand.getQuick(k);
                final int leftIndex = ctx.bindColumnIndex(column, master.getSourceOutput(), master.getBindingAlias());
                final int rightIndex = ctx.bindColumnIndex(column, slave.getSourceOutput(), slave.getBindingAlias());
                final CharSequence leftName = ctx.qualifiedJoinName(master.getBindingAlias(), column.token);
                final CharSequence rightName = ctx.qualifiedJoinName(slave.getBindingAlias(), column.token);
                if (ctx.functionBinder.hasIntrinsicColumnEquality(master.getSourceOutput().getColumnType(leftIndex), slave.getSourceOutput().getColumnType(rightIndex))) {
                    joinGraphBuilder.addEquality(0, master.getSourceOutput().getColumnId(leftIndex), leftName, column.position,
                            i, slave.getSourceOutput().getColumnId(rightIndex), rightName, column.position, i);
                } else {
                    onCriteria = ctx.combinePredicates(onCriteria, comparison(leftName, column.position, rightName, column.position));
                }
            }
            if (latestOnInputs.indexOf(i, latestOnInputBase, latestOnInputs.size()) >= 0) {
                splitJoinTerms(onCriteria, JoinTerms.LATEST_FILTER, join, 0);
                onCriteria = rejectedTerms;
            }
            if (hasBarriers && !isBarrier && isPostJoinFilterReference(onCriteria, join, i)) {
                splitJoinTerms(onCriteria, JoinTerms.POST_JOIN_FILTER, join, i);
                final ExpressionNode postJoinFilter = selectedTerms;
                onCriteria = rejectedTerms;
                collectForwardConditions(postJoinFilter, join, i, hasNonEquiNullingJoin);
            }
            if (slave.getJoinType() == JoinKind.SPLICE) {
                validateSpliceOn(onCriteria, join, slave);
            }
            final ExpressionNode forwardReference = findForwardJoinReference(onCriteria, join, i);
            final boolean hasForwardReference = forwardReference != null;
            final boolean isDeferred = !isBarrier && hasForwardReference;
            final boolean isNonEquiNullingJoin = nonEquiNullingJoinInputs.contains(i);
            final boolean isForwardLeftJoin = hasForwardReference && slave.getJoinType() == JoinKind.LEFT_OUTER;
            if (isBarrier && hasForwardReference && !isForwardLeftJoin) {
                throw forwardJoinReference(forwardReference);
            }
            if (isDeferred) {
                deferredJoinInputs.add(i);
            }
            if (hasBarriers && !isNonEquiNullingJoin) {
                collectJoinDependencies(onCriteria, join, i, isDeferred || isForwardLeftJoin);
            }
            if (isBarrier) {
                joinScope.onNodes.setQuick(i, collectJoinConditions(onCriteria, join, i, true, hasNonEquiNullingJoin));
                if (isNonEquiNullingJoin) {
                    constrainNullingJoinPrefix(lastNullingInput, i);
                    lastNullingInput = i;
                    joinGraphBuilder.addLateInput(i);
                    nullingJoinBoundaries.add(i);
                } else {
                    final boolean isMasterNulling = slave.getJoinType().isMasterNulling();
                    if (slave.getJoinType() != JoinKind.LEFT_OUTER) {
                        joinGraphBuilder.addOrderingConstraint(0, i);
                    } else if (!isForwardLeftJoin && !slave.isDependent() && occurrence.getJoinColumns().size() == 0
                            && (onCriteria == null || !hasOwnJoinKey(onCriteria, join, i))) {
                        joinGraphBuilder.addLateInput(i);
                    }
                    if (isForwardLeftJoin) {
                        forwardLeftJoinInputs.add(i);
                        constrainNullingJoinPrefix(
                                Math.max(commaGroupStart(source, modelBase, i), Math.max(lastForwardLeftInput, lastNullingInput)), i);
                        lastForwardLeftInput = i;
                        joinGraphBuilder.addLateInput(i);
                    }
                    if (isMasterNulling) {
                        constrainNullingJoinPrefix(lastNullingInput, i);
                        lastNullingInput = i;
                        // the next input that gets here orders the inputs after it, so the order stays transitive
                        for (int k = i + 1; k < n; k++) {
                            final JoinKind type = join.getInputs().getQuick(k).getJoinType();
                            if (type == JoinKind.INNER || type == JoinKind.CROSS || type.isMasterNulling()) {
                                joinGraphBuilder.addOrderingConstraint(i, k);
                            }
                            if (type.isMasterNulling() && !nonEquiNullingJoinInputs.contains(k)) {
                                break;
                            }
                        }
                    }
                }
            } else {
                splitJoinTerms(onCriteria, JoinTerms.CONSTANT, join, i);
                joinScope.onNodes.setQuick(i, selectedTerms);
                collectJoinConditions(rejectedTerms, join, i, hasBarriers, hasNonEquiNullingJoin);
            }
        }
        setOnScope(join, -1);
        for (int i = 0, n = nullingJoinBoundaries.size(); i < n; i++) {
            final int boundary = nullingJoinBoundaries.getQuick(i);
            constrainNullingJoinConsumers(join, boundary);
        }
        constrainPlacedJoins(join, source, modelBase);
        if (joinGraphBuilder.prepare()) {
            return whereConstants;
        }
        final boolean wasForwardInnerFiltered = isForwardInnerFiltered;
        final boolean wasForwardLeftKeyFiltered = isForwardLeftKeyFiltered;
        if (!isForwardInnerFiltered && deferredJoinInputs.size() > 0) {
            isForwardInnerFiltered = true;
        } else if (!isForwardLeftKeyFiltered && forwardLeftJoinInputs.size() > 0) {
            isForwardLeftKeyFiltered = true;
        }
        if (isForwardInnerFiltered != wasForwardInnerFiltered || isForwardLeftKeyFiltered != wasForwardLeftKeyFiltered) {
            try {
                return collectJoinGraph(join, graph, source, where, latestOnInputBase, dependencyBase, modelBase, hasBarriers,
                        executionContext);
            } finally {
                isForwardInnerFiltered = wasForwardInnerFiltered;
                isForwardLeftKeyFiltered = wasForwardLeftKeyFiltered;
            }
        }
        if (firstForwardJoinReference == null) {
            throw new IllegalStateException("cyclic join dependencies without a forward ON reference");
        }
        throw forwardJoinReference(firstForwardJoinReference);
    }

    private void collectJoinTimestampScopes(ExpressionNode expression, JoinPlan join, int lastInput) throws SqlException {
        final int sourceIndex = joinExpressionSource(expression, join);
        if (sourceIndex >= 0 && LogicalPlans.canPushJoinFilter(join.getInputs(), sourceIndex, lastInput)
                && binder.hasSinglePredicateSource(expression, join, null)) {
            ctx.copyTimestampScope(join.getInputs().getQuick(sourceIndex).getSourceOutput());
        }
    }

    /**
     * Collects the condition of the step of the sub-query predicate at {@code input}. An EXISTS step states none: the
     * WHERE of its query correlates it. An IN step keys on the equality of the value it looks up, which reads the inputs
     * before the step as WHERE does, with the first visible column of its query, see {@link #isPredicateKey}; otherwise its ON
     * residual evaluates the equality, see {@link #bindPredicateResidual}. The step joins after every input its condition
     * or its query reads, and after the first input when it reads none.
     */
    private void collectSubqueryPredicate(JoinPlan join, int input, int predicate, int dependencyBase) {
        final BoundExpression value = joinedSubqueries.getBoundInValue(predicate);
        boolean isAnchored = lateralDependencyInputs.indexOf(input, dependencyBase, lateralDependencyInputs.size()) >= 0;
        if (value != null) {
            final OutputSchema output = join.getOutput();
            final OutputSchema queryOutput = join.getInputs().getQuick(input).getSourceOutput();
            final int queryIndex = firstVisibleColumnIndex(queryOutput);
            if (isPredicateKey(output, value, queryOutput, queryIndex)) {
                final int columnId = ((ColumnExpression) value).getColumnId();
                final int index = output.getColumnIndexById(columnId);
                joinGraphBuilder.addEquality(joinOutputSource(join, index), columnId, joinKeyName(joinedSubqueries.getInValue(predicate), output, index),
                        value.getPosition(), input, queryOutput.getColumnId(queryIndex), queryOutput.getColumnName(queryIndex),
                        joinedSubqueries.getPosition(predicate), input);
            }
            predicateColumnIds.clear();
            LogicalPlans.collectInputColumnIds(value, output, predicateColumnIds);
            for (int i = 0, n = predicateColumnIds.size(); i < n; i++) {
                joinGraphBuilder.addOrderingConstraint(joinOutputSource(join, output.getColumnIndexById(predicateColumnIds.getQuick(i))), input);
                isAnchored = true;
            }
        }
        if (!isAnchored) {
            joinGraphBuilder.addOrderingConstraint(0, input);
        }
    }

    /**
     * The index of the column of {@code output} that the operand of an equality reads, see {@link #isColumnOperand}, or
     * -1 for a name {@code output} does not resolve.
     */
    private int columnOperandIndex(ExpressionNode operand, OutputSchema output) {
        final int columnId = ctx.functionBinder.valueSubqueryColumnId(operand);
        return columnId > -1 ? output.getColumnIndexById(columnId) : FunctionBinder.findColumn(operand, output, null);
    }

    /**
     * The first input of the comma group of the input: a comma binds looser than JOIN.
     */
    private int commaGroupStart(QueryModel source, int modelBase, int input) {
        for (int i = input; i > 0; i--) {
            if (joinModel(source, modelBase, i).isCommaJoin()) {
                return i;
            }
        }
        return 0;
    }

    private ExpressionNode comparison(CharSequence leftName, int leftPosition, CharSequence rightName, int rightPosition) {
        return ctx.binaryNode(ExpressionNode.OPERATION, "=", 0,
                ctx.bindingExpressions.next().of(ExpressionNode.LITERAL, leftName, 0, leftPosition),
                ctx.bindingExpressions.next().of(ExpressionNode.LITERAL, rightName, 0, rightPosition),
                leftPosition);
    }

    /**
     * Orders each LEFT input whose ON clause reads a column after the nearest input before it that it joins after, see
     * {@link #leftJoinAnchor}, and every LEFT input after the nearest RIGHT, FULL or SPLICE input before it: the ON
     * clause sees the rows that input NULL-extends, and a temporal anchor between the two may join ahead of it. A LEFT
     * input whose ON clause reads no column stays unanchored otherwise, so it trails the order. A SEMI or ANTI input
     * joins after that nearest input too, as WHERE filters the rows it NULL-extends.
     */
    private void constrainPlacedJoins(JoinPlan join, QueryModel source, int modelBase) {
        int masterNullingInput = -1;
        for (int i = 1, n = join.getInputs().size(); i < n; i++) {
            final JoinKind type = join.getInputs().getQuick(i).getJoinType();
            if (type == JoinKind.LEFT_OUTER) {
                // the step of a value sub-query has no ON clause, see bindValueInput()
                final ExpressionNode criteria = isJoinedSubqueryInput(modelBase, i) ? null : joinModel(source, modelBase, i).getJoinCriteria();
                final int anchor = hasColumnReference(criteria) ? leftJoinAnchor(join, i) : -1;
                if (anchor > -1) {
                    joinGraphBuilder.addOrderingConstraint(anchor, i);
                }
                if (masterNullingInput > -1 && masterNullingInput != anchor) {
                    joinGraphBuilder.addOrderingConstraint(masterNullingInput, i);
                }
            } else if (type.isFiltering()) {
                if (masterNullingInput > -1) {
                    joinGraphBuilder.addOrderingConstraint(masterNullingInput, i);
                }
            } else if (type.isMasterNulling()) {
                masterNullingInput = i;
            }
        }
    }

    /**
     * Orders the inputs that join the rows of the non-equi RIGHT or FULL input {@code boundary} after it, up to the next
     * RIGHT, FULL or SPLICE input: that one joins after {@code boundary}, and orders the inputs after itself.
     */
    private void constrainNullingJoinConsumers(JoinPlan join, int boundary) {
        for (int i = boundary + 1, n = join.getInputs().size(); i < n; i++) {
            final JoinKind type = join.getInputs().getQuick(i).getJoinType();
            if (type == JoinKind.INNER || type == JoinKind.CROSS && joinGraphBuilder.hasJoinDependency(i)) {
                joinGraphBuilder.addOrderingConstraint(boundary, i);
            } else if (type.isMasterNulling()) {
                return;
            }
        }
    }

    /**
     * Orders the input {@code boundary} after the inputs from {@code start} on that wait for no later input. An input
     * before {@code start} that {@code start} joins after needs no constraint of its own.
     */
    private void constrainNullingJoinPrefix(int start, int boundary) {
        for (int i = start; i < boundary; i++) {
            if (!deferredJoinInputs.contains(i)) {
                joinGraphBuilder.addOrderingConstraint(i, boundary);
            }
        }
    }

    /**
     * The number of conjuncts of the conjunction that join the filter of the given join input, or the residual
     * filter for -1.
     */
    private int countJoinFilterConjuncts(ExpressionNode conjunction, int filterInput, JoinPlan join, int lastInput) {
        if (!ctx.functionBinder.isIntrinsicConjunction(conjunction)) {
            return joinFilterInput(conjunction, join, lastInput) == filterInput ? 1 : 0;
        }
        final int mark = conjunctionStack.size();
        conjunctionStack.add(conjunction);
        int count = 0;
        try {
            while (conjunctionStack.size() > mark) {
                final int last = conjunctionStack.size() - 1;
                final ExpressionNode cur = conjunctionStack.getQuick(last);
                conjunctionStack.setPos(last);
                if (ctx.functionBinder.isIntrinsicConjunction(cur)) {
                    conjunctionStack.add(cur.rhs);
                    conjunctionStack.add(cur.lhs);
                } else if (joinFilterInput(cur, join, lastInput) == filterInput) {
                    count++;
                }
            }
            return count;
        } finally {
            conjunctionStack.setPos(mark);
        }
    }

    private ExpressionNode findForwardJoinReference(ExpressionNode expression, JoinPlan join, int origin) {
        if (expression == null) {
            return null;
        }
        if (expression.type == ExpressionNode.LITERAL) {
            return joinReferenceSource(expression, join) > origin ? expression : null;
        }
        ExpressionNode reference = null;
        for (int i = 0, n = expression.operandCount(); reference == null && i < n; i++) {
            reference = findForwardJoinReference(expression.operandAt(i), join, origin);
        }
        return reference;
    }

    /**
     * Whether the expression, an ON clause of a later comma group, reads a column of an input before the group: a
     * column that neither the group nor an outer query resolves, while the inputs before the group do.
     */
    private boolean hasCommaPrefixReference(ExpressionNode expression, JoinPlan join, JoinPlan group) {
        if (expression == null) {
            return false;
        }
        if (expression.type == ExpressionNode.LITERAL) {
            return FunctionBinder.findColumn(expression, group.getOutput(), null) == -1 && !ctx.functionBinder.isOuterScopeColumn(expression)
                    && FunctionBinder.findColumn(expression, join.getOutput(), null) > -1;
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            if (hasCommaPrefixReference(expression.operandAt(i), join, group)) {
                return true;
            }
        }
        return false;
    }

    private boolean hasInnerOnConstants(JoinPlan join, int input) {
        return ctx.scope().join().onNodes.getQuick(input) != null && !join.getInputs().getQuick(input).getJoinType().isBarrier();
    }

    private boolean hasOwnJoinKey(ExpressionNode expression, JoinPlan join, int input) {
        final int mark = conjunctionStack.size();
        conjunctionStack.add(expression);
        try {
            while (conjunctionStack.size() > mark) {
                final int last = conjunctionStack.size() - 1;
                final ExpressionNode cur = conjunctionStack.getQuick(last);
                conjunctionStack.setPos(last);
                if (ctx.functionBinder.isIntrinsicConjunction(cur)) {
                    conjunctionStack.add(cur.rhs);
                    conjunctionStack.add(cur.lhs);
                } else if (isInputEquality(cur, join)
                        && Math.max(joinOutputSource(join, equalityLeftIndex), joinOutputSource(join, equalityRightIndex)) == input) {
                    return true;
                }
            }
            return false;
        } finally {
            conjunctionStack.setPos(mark);
        }
    }

    /**
     * The name a hint gives the input of the join that the model binds: its own, or the one the join assigns an unnamed
     * sub-query, see {@link #collectHintAliases}.
     */
    private CharSequence hintAlias(QueryModel model) {
        final CharSequence name = model.getName();
        return name != null ? name : unnamedAlias(model);
    }

    /**
     * The name the join assigns the model as an unnamed sub-query, see {@link #collectHintAliases}: a sub-query of a
     * sub-query predicate takes one as it binds, whatever the names inside it, as it is no source of the block.
     */
    private CharSequence unnamedAlias(QueryModel model) {
        final BindScope scope = ctx.scope();
        final BindScope.JoinScope join = scope.join();
        if (scope.hintAliasRoot != null) {
            final QueryModel root = scope.hintAliasRoot;
            scope.hintAliasRoot = null;
            collectHintAliases(root, join);
        }
        final int index = join.hintAliasModels.indexOf(model);
        return index > -1 ? join.hintAliases.getQuick(index) : addHintAlias(model, join);
    }

    private CharSequence addHintAlias(QueryModel model, BindScope.JoinScope join) {
        join.hintAliasModels.add(model);
        final CharacterStoreEntry alias = ctx.characterStore.newEntry();
        alias.put(QueryModel.SUB_QUERY_ALIAS_PREFIX).put(join.hintAliases.size());
        final CharSequence immutable = alias.toImmutable();
        join.hintAliases.add(immutable);
        return immutable;
    }

    /**
     * Whether the expression equates two columns of the join's inputs, rather than of an enclosing query. Leaves the
     * indexes of the columns in the join's output, negative for a column the output does not resolve, in
     * {@link #equalityLeftIndex} and {@link #equalityRightIndex}.
     */
    private boolean isColumnEquality(ExpressionNode expression, JoinPlan join) {
        if (expression.paramCount != 2 || !Chars.equals(expression.token, '=')
                || !isColumnOperand(expression.lhs) || !isColumnOperand(expression.rhs)) {
            return false;
        }
        equalityLeftIndex = columnOperandIndex(expression.lhs, join.getOutput());
        equalityRightIndex = columnOperandIndex(expression.rhs, join.getOutput());
        if (isOuterColumn(expression.lhs, equalityLeftIndex) || isOuterColumn(expression.rhs, equalityRightIndex)) {
            return false;
        }
        final OutputSchema output = join.getOutput();
        return equalityLeftIndex < 0 || equalityRightIndex < 0
                || ctx.functionBinder.hasIntrinsicColumnEquality(output.getColumnType(equalityLeftIndex), output.getColumnType(equalityRightIndex));
    }

    /**
     * Whether the operand of an equality reads a column of the join: a name, or a value sub-query whose join step
     * publishes the value, see {@link #bindValueInput}.
     */
    private boolean isColumnOperand(ExpressionNode operand) {
        return operand.type == ExpressionNode.LITERAL || ctx.functionBinder.valueSubqueryColumnId(operand) > -1;
    }

    private boolean isForwardLeftFilteredKey(int leftSource, int rightSource, int origin) {
        if (!isForwardLeftKeyFiltered) {
            return false;
        }
        final int lower = Math.min(leftSource, rightSource);
        return lower != origin && forwardLeftJoinInputs.contains(lower) && Math.max(leftSource, rightSource) > lower;
    }

    /**
     * Whether the conjuncts of the ON clause of the input that read only the first input run before LATEST ON: the
     * first input is the block's own source, which carries LATEST ON.
     */
    private boolean isLatestFilteredOn(JoinPlan join, QueryModel source, int modelBase, int input) {
        return binder.isLatestOverLeadingInput(source) && joinModel(source, modelBase, 0) == source
                && join.getInputs().getQuick(input).getJoinType() == JoinKind.INNER && LogicalPlans.canPushJoinFilter(join.getInputs(), 0, input);
    }

    /**
     * Whether the conjuncts of WHERE, and those the caller adds to it, that read only the first input run before LATEST
     * ON: the first input carries LATEST ON, and no input of the join keeps a filter of the first from moving below it.
     */
    private boolean isLatestFilteredWhere(JoinPlan join, QueryModel source) {
        return binder.isLatestOverLeadingInput(source) && LogicalPlans.canPushJoinFilter(join.getInputs(), 0, join.getInputs().size() - 1);
    }

    /**
     * Whether a conjunct that WHERE states, or one the caller adds to it, reads only the first input, so that it can
     * run before the LATEST ON of that input.
     */
    private boolean isLatestFilterTerm(ExpressionNode expression, JoinPlan join) {
        return joinExpressionSource(expression, join) == 0;
    }

    /**
     * Whether a RIGHT, FULL or SPLICE input before the temporal step {@code step} drops the designated timestamp of the
     * join's master that the step reads: the join designates no timestamp of its own, and its graph does not order the
     * step ahead of the first such input, which every later one joins after, see {@link JoinGraphBuilder#prepare}.
     */
    private boolean isMasterTimestampDropped(JoinPlan join, JoinGraph graph, int step) {
        if (join.hasExplicitTimestamp()) {
            return false;
        }
        for (int i = 1; i < step; i++) {
            if (join.getInputs().getQuick(i).isMasterTimestampDropped()) {
                return !graph.isConstrainedBefore(step, i, orderedPendingInputs, orderedVisitedInputs);
            }
        }
        return false;
    }

    private boolean isOuterColumn(ExpressionNode literal, int index) {
        return index == -1 && ctx.functionBinder.isOuterScopeColumn(literal);
    }

    /**
     * Whether the expression equates a column of the slave with a column that the enclosing query of a LATERAL join
     * resolves. The latter holds one value for every row of the join, so the equality picks the rows of the slave that
     * an ASOF or LT step searches, as a key on that value would.
     */
    private boolean isOuterKey(ExpressionNode expression, JoinPlan join, JoinInput slave) {
        if (!isLiteralEquality(expression)) {
            return false;
        }
        final OutputSchema output = join.getOutput();
        final int left = FunctionBinder.findColumn(expression.lhs, output, null);
        final int right = FunctionBinder.findColumn(expression.rhs, output, null);
        final int index = isOuterColumn(expression.rhs, right) ? left : isOuterColumn(expression.lhs, left) ? right : -1;
        return index > -1 && slave.getSourceOutput().getColumnIndexById(output.getColumnId(index)) > -1;
    }

    private boolean isPostJoinFilterReference(ExpressionNode expression, JoinPlan join, int origin) {
        final int last = lastJoinReferenceSource(expression, join);
        if (isForwardInnerFiltered) {
            return last > origin;
        }
        for (int i = origin + 1; i <= last; i++) {
            if (join.getInputs().getQuick(i).getJoinType().isBarrier()) {
                return true;
            }
        }
        return false;
    }

    private int joinExpressionSource(ExpressionNode expression, JoinPlan join) {
        if (expression == null) {
            return -1;
        }
        if (expression.type == ExpressionNode.LITERAL) {
            return joinReferenceSource(expression, join);
        }
        int index = -1;
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            index = mergeJoinSources(index, joinExpressionSource(expression.operandAt(i), join));
        }
        return index;
    }

    /**
     * The index of the join input whose filter a conjunct of the conjunction joins, -1 for the residual filter.
     */
    private int joinFilterInput(ExpressionNode conjunct, JoinPlan join, int lastInput) {
        final int sourceIndex = joinExpressionSource(conjunct, join);
        return sourceIndex >= 0 && LogicalPlans.canPushJoinFilter(join.getInputs(), sourceIndex, lastInput) ? sourceIndex : -1;
    }

    private CharSequence joinKeyName(ExpressionNode node, OutputSchema output, int index) {
        final CharSequence name = output.getColumnName(index);
        if (node.type != ExpressionNode.LITERAL) {
            // the column of the step of a value sub-query, see bindValueInput()
            return ctx.qualifiedJoinName(output.getColumnQualifier(index), name);
        }
        final int dot = FunctionBinder.qualifierEnd(node, output);
        if (dot > 0 && output.hasColumnQualifiers() && output.getColumnQualifier(index) != null
                && !QualifiedNames.qualifierEqualsIgnoreCase(node.token, dot, output.getColumnQualifier(index))
                && !QualifiedNames.hasColumnQualifier(output, node.token, dot)) {
            return ctx.qualifiedJoinName(output.getColumnQualifier(index), name);
        }
        return output.isVisible(index) || Chars.equalsIgnoreCase(name, node.token, dot + 1, node.token.length()) ? node.token : name;
    }

    private QueryModel joinModel(QueryModel source, int modelBase, int input) {
        final int model = inputModels.getQuick(modelBase + input);
        assert model >= 0 : "a sub-query predicate input has no join model";
        return source.getJoinModels().getQuick(model);
    }

    /**
     * Whether the input is the step of a sub-query of WHERE, see {@link #bindPredicateInput} and
     * {@link #bindValueInput}, rather than a source of the block.
     */
    private boolean isJoinedSubqueryInput(int modelBase, int input) {
        return inputModels.getQuick(modelBase + input) < 0;
    }

    /**
     * The index in {@link #joinedSubqueries} of the sub-query whose step is the input.
     */
    private int joinedSubqueryIndex(int modelBase, int input) {
        return -1 - inputModels.getQuick(modelBase + input);
    }

    /**
     * The input of the join that the column at the index of the join's output reads, -1 for a negative index.
     */
    private int joinOutputSource(JoinPlan join, int index) {
        if (index < 0) {
            return -1;
        }
        final IntList columnEnds = ctx.scope().join().columnEnds;
        int lo = 0;
        int hi = columnEnds.size() - 1;
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (columnEnds.getQuick(mid) > index) {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        assert lo == LogicalPlans.joinColumnSource(join, join.getOutput().getColumnId(index));
        return lo;
    }

    /**
     * The input of the join that a column reference reads, or -1 for an outer column and for one the join cannot
     * resolve, which binding the conjunct reports.
     */
    private int joinReferenceSource(ExpressionNode literal, JoinPlan join) {
        return joinOutputSource(join, FunctionBinder.findColumn(literal, join.getOutput(), null));
    }

    private int lastJoinReferenceSource(ExpressionNode expression, JoinPlan join) {
        if (expression == null) {
            return -1;
        }
        if (expression.type == ExpressionNode.LITERAL) {
            return joinReferenceSource(expression, join);
        }
        int last = -1;
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            last = Math.max(last, lastJoinReferenceSource(expression.operandAt(i), join));
        }
        return last;
    }

    /**
     * The nearest input before the LEFT input {@code input} that it joins after: an outer, temporal, UNNEST or LATERAL
     * step, or an input that a key orders after an input before it, see {@link JoinGraphBuilder#hasParents}, other than
     * a LEFT input that may wait for {@code input} through a forward reference. Returns -1 when there is none. The LEFT
     * input commutes with the INNER and CROSS inputs before it: the ordering constraints of its ON clause keep it after
     * the inputs the clause reads, and a condition of an INNER or CROSS input that reads it keeps that input after it or
     * applies once both have joined. It joins before a key-less input, which multiplies the rows it would probe for,
     * and after a keyed one, which may drop them.
     */
    private int leftJoinAnchor(JoinPlan join, int input) {
        for (int anchor = input - 1; anchor > 0; anchor--) {
            final JoinInput step = join.getInputs().getQuick(anchor);
            if (!forwardLeftJoinInputs.contains(anchor)
                    && (step.getJoinType().isBarrier() || step.isDependent() || joinGraphBuilder.hasParents(anchor))) {
                return anchor;
            }
        }
        return -1;
    }

    /**
     * The error of the conjuncts of a SPLICE join's ON clause that cannot key it; throws the error of a qualified
     * column one of the join's sources lacks first.
     */
    private SqlException spliceResidualError(ExpressionNode residual, JoinPlan join) throws SqlException {
        tmpConjuncts.clear();
        collectConjuncts(residual);
        for (int i = 0, n = join.getInputs().size(); i < n; i++) {
            for (int k = 0, m = tmpConjuncts.size(); k < m; k++) {
                validateSpliceOnSourceColumns(tmpConjuncts.getQuick(k), join.getInputs().getQuick(i));
            }
        }
        return unsupportedConjunctsError("SPLICE");
    }

    /**
     * The model of the sub-query that the input joins, of FROM or of WHERE, null for an input that joins anything else.
     */
    private @Nullable QueryModel hintBlock(JoinPlan join, QueryModel source, int modelBase, int input) {
        if (isJoinedSubqueryInput(modelBase, input)) {
            return joinedSubqueries.getQuery(joinedSubqueryIndex(modelBase, input));
        }
        // a nested group of inputs has no alias
        return join.getInputs().getQuick(input).getBindingAlias() != null ? joinModel(source, modelBase, input).getNestedModel() : null;
    }

    /**
     * The input of the join that the name last read from the arguments of a plan hint spells: the input of its alias, or
     * for a name with a sub-query the input that joins the sub-query of that name, when the sub-query reads the table;
     * -1 for none.
     */
    private int hintedInput(JoinPlan join, QueryModel source, int modelBase, HintArguments name) {
        if (!name.hasBlock()) {
            return hintInputs.valueAt(hintInputs.keyIndex(name.getTableSource(), name.getTableLo(), name.getTableHi()));
        }
        final int input = hintBlocks.valueAt(hintBlocks.keyIndex(name.getBlockSource(), name.getBlockLo(), name.getBlockHi()));
        if (input < 0 || name.getTableLo() == name.getTableHi()) {
            return input;
        }
        final QueryModel from = hintBlock(join, source, modelBase, input).getNestedModel();
        if (from != null) {
            final ObjList<QueryModel> tables = from.getJoinModels();
            for (int i = 0, n = tables.size(); i < n; i++) {
                final QueryModel table = tables.getQuick(i);
                if (name.isTable(table.getName())) {
                    return input;
                }
            }
        }
        return -1;
    }

    /**
     * Resolves the names of the leading hint into {@code shape}, see {@link JoinGraph#getLeadingHint}. The hint applies
     * to the join only when each name spells one of its inputs and no two names spell the same one; returns whether it
     * does, and leaves the shape empty otherwise.
     */
    private boolean resolveLeadingHint(JoinPlan join, QueryModel source, int modelBase, CharSequence hint, IntList shape) {
        final HintArguments names = ctx.hintArguments.of(hint);
        final IntList groups = hintGroups;
        final int groupBase = groups.size();
        hintedInputs.clear();
        groups.add(0);
        try {
            while (true) {
                final HintArguments.Token token = names.next();
                switch (token) {
                    case OPEN -> {
                        groups.add(0);
                        continue;
                    }
                    case CLOSE -> groups.setPos(groups.size() - 1);
                    case NAME -> {
                        final int input = hintedInput(join, source, modelBase, names);
                        if (input < 0 || !hintedInputs.add(input)) {
                            shape.clear();
                            return false;
                        }
                        shape.add(input);
                    }
                    case END -> {
                        return shape.size() > 0;
                    }
                }
                // a name or a group joins the operands before it in its own group
                final int group = groups.size() - 1;
                if (groups.getQuick(group) > 0) {
                    shape.add(JoinGraph.LEADING_JOIN);
                }
                groups.increment(group);
            }
        } finally {
            groups.setPos(groupBase);
        }
    }

    /**
     * Resolves the names of the plan hints, see {@link SqlHints#isPlanHint}, to the inputs of the join: those of the
     * leading and the place_group_by hint into the graph, and marks the inputs that join a sub-query the use_window
     * hint names. A hint whose names the join has no inputs for does not apply to it, as QuestDB ignores a hint it
     * cannot apply.
     */
    private void resolvePlanHints(JoinPlan join, QueryModel source, int modelBase, JoinGraph graph) {
        final LowerCaseCharSequenceObjHashMap<CharSequence> hints = ctx.scope().currentHints;
        if (hints == null) {
            return;
        }
        final CharSequence leading = hints.get(SqlHints.LEADING_HINT);
        final CharSequence groupBy = hints.get(SqlHints.PLACE_GROUP_BY_HINT);
        final CharSequence window = hints.get(SqlHints.USE_WINDOW_HINT);
        final CharSequence runtimeFilter = hints.get(SqlHints.RUNTIME_FILTER_HINT);
        if (runtimeFilter != null) {
            join.setRuntimeFilterHint(runtimeFilter);
        }
        if ((leading == null || leading.isEmpty()) && (groupBy == null || groupBy.isEmpty())
                && (window == null || window.isEmpty()) && (runtimeFilter == null || runtimeFilter.isEmpty())) {
            return;
        }
        final ObjList<JoinInput> inputs = join.getInputs();
        for (int i = 0, n = inputs.size(); i < n; i++) {
            final CharSequence alias = inputs.getQuick(i).getBindingAlias();
            if (alias != null) {
                hintInputs.putImmutableAt(hintInputs.keyIndex(alias), alias, i);
            }
            final QueryModel block = hintBlock(join, source, modelBase, i);
            final CharSequence name = block != null ? block.getHints().get(SqlHints.QB_NAME_HINT) : null;
            if (name != null) {
                final HintArguments blockName = ctx.hintArguments.of(name);
                blockName.next();
                final CharacterStoreEntry entry = ctx.characterStore.newEntry();
                entry.put(blockName.getTableSource(), blockName.getTableLo(), blockName.getTableHi());
                inputs.getQuick(i).setQbName(entry.toImmutable());
                hintBlocks.put(blockName.getTableSource(), i, blockName.getTableLo(), blockName.getTableHi());
            }
        }
        try {
            if (leading != null && resolveLeadingHint(join, source, modelBase, leading, graph.getLeadingHint())) {
                ctx.planHints.match(SqlHints.LEADING_HINT, leading, leading, join);
            }
            if (groupBy != null && resolvePlacedGroupBy(join, source, modelBase, groupBy, graph.getPlacedGroupBy())) {
                ctx.planHints.match(SqlHints.PLACE_GROUP_BY_HINT, groupBy, groupBy, join);
            }
            if (window != null) {
                final HintArguments names = ctx.hintArguments.of(window);
                while (names.next() != HintArguments.Token.END) {
                    final int input = hintedInput(join, source, modelBase, names);
                    if (input > -1) {
                        inputs.getQuick(input).setWindowHinted(true);
                        ctx.planHints.match(SqlHints.USE_WINDOW_HINT, window, names.getName(), inputs.getQuick(input));
                    }
                }
            }
        } finally {
            hintBlocks.clear();
            hintInputs.clear();
        }
    }

    /**
     * Resolves the names of the place_group_by hint into {@code named}, see {@link JoinGraph#getPlacedGroupBy}, as
     * {@link #resolveLeadingHint} resolves those of a leading hint.
     */
    private boolean resolvePlacedGroupBy(JoinPlan join, QueryModel source, int modelBase, CharSequence hint, IntList named) {
        final HintArguments names = ctx.hintArguments.of(hint);
        hintedInputs.clear();
        while (names.next() != HintArguments.Token.END) {
            final int input = hintedInput(join, source, modelBase, names);
            if (input < 0 || !hintedInputs.add(input)) {
                named.clear();
                return false;
            }
            named.add(input);
        }
        return named.size() > 0;
    }

    private int resolveJoinHints(QueryModel master, QueryModel slave) {
        final BindScope scope = ctx.scope();
        final CharSequence masterAlias = hintAlias(master);
        final CharSequence slaveAlias = hintAlias(slave);
        int hints = 0;
        if (SqlHints.hasHintWithParams(scope.currentHints, SqlHints.ASOF_LINEAR_HINT, masterAlias, slaveAlias)) {
            hints |= JoinInput.HINT_ASOF_LINEAR;
        }
        if (SqlHints.hasHintWithParams(scope.currentHints, SqlHints.ASOF_DENSE_HINT, masterAlias, slaveAlias)) {
            hints |= JoinInput.HINT_ASOF_DENSE;
        }
        if (SqlHints.hasHintWithParams(scope.currentHints, SqlHints.ASOF_INDEX_HINT, masterAlias, slaveAlias)) {
            hints |= JoinInput.HINT_ASOF_INDEX;
        }
        if (SqlHints.hasHintWithParams(scope.currentHints, SqlHints.ASOF_MEMOIZED_HINT, masterAlias, slaveAlias)) {
            hints |= JoinInput.HINT_ASOF_MEMOIZED;
        }
        if (SqlHints.hasHintWithParams(scope.currentHints, SqlHints.ASOF_MEMOIZED_DRIVEBY_HINT, masterAlias, slaveAlias)) {
            hints |= JoinInput.HINT_ASOF_MEMOIZED_DRIVEBY;
        }
        if (SqlHints.hasHintWithParams(scope.currentHints, SqlHints.MARKOUT_HORIZON_HINT, masterAlias, slaveAlias)) {
            hints |= JoinInput.HINT_MARKOUT_HORIZON;
        }
        return hints;
    }

    /**
     * Routes a conjunct that no key of the join implements: returns a conjunct of the ON clause of the barrier input
     * {@code origin}, which that input evaluates as its ON residual, and adds any other conjunct to the residuals the
     * optimiser places, stated by {@code origin}, -1 for WHERE, returning null.
     */
    private ExpressionNode routeJoinResidual(ExpressionNode conjunct, JoinPlan join, int origin) {
        if (origin >= 0 && join.getInputs().getQuick(origin).getJoinType().isBarrier()) {
            return conjunct;
        }
        final BindScope.JoinScope joinScope = ctx.scope().join();
        joinScope.residualNodes.add(conjunct);
        joinScope.residualClauses.add(joinScope.nameClause);
        joinScope.residualOrigins.add(origin);
        return null;
    }

    /**
     * Resolves the names read from here on as the ON clause of the input {@code input} does, or WHERE for -1: as a
     * comma binds looser than JOIN, a column of an input of the comma group of that input, up to that input, hides the
     * columns of the inputs before the group that share its name, which hide those of later inputs.
     */
    private void setOnScope(JoinPlan join, int input) {
        final BindScope.JoinScope joinScope = ctx.scope().join();
        joinScope.nameClause = input;
        if (input < 0) {
            join.getOutput().setNameScope(0, 0);
        } else {
            join.getOutput().setNameScope(joinScope.columnStarts.getQuick(input), joinScope.columnEnds.getQuick(input));
        }
    }

    private void splitJoinTerms(ExpressionNode expression, JoinTerms terms, JoinPlan join, int origin) {
        if (expression == null) {
            selectedTerms = null;
            rejectedTerms = null;
            return;
        }
        if (!ctx.functionBinder.isIntrinsicConjunction(expression)) {
            final boolean isSelected = isSelectedJoinTerm(expression, terms, join, origin);
            selectedTerms = isSelected ? expression : null;
            rejectedTerms = isSelected ? null : expression;
            return;
        }
        final int mark = conjunctionStack.size();
        conjunctionStack.add(expression);
        ExpressionNode selected = null;
        ExpressionNode rejected = null;
        boolean hasSelected = false;
        try {
            while (conjunctionStack.size() > mark) {
                final int last = conjunctionStack.size() - 1;
                final ExpressionNode cur = conjunctionStack.getQuick(last);
                conjunctionStack.setPos(last);
                if (cur == null) {
                    continue;
                }
                if (ctx.functionBinder.isIntrinsicConjunction(cur)) {
                    conjunctionStack.add(cur.rhs);
                    conjunctionStack.add(cur.lhs);
                } else if (isSelectedJoinTerm(cur, terms, join, origin)) {
                    hasSelected = true;
                    selected = ctx.combinePredicates(selected, cur);
                } else {
                    rejected = ctx.combinePredicates(rejected, cur);
                }
            }
            selectedTerms = selected;
            rejectedTerms = hasSelected ? rejected : expression;
        } finally {
            conjunctionStack.setPos(mark);
        }
    }

    private boolean isSelectedJoinTerm(ExpressionNode expression, JoinTerms terms, JoinPlan join, int origin) {
        return switch (terms) {
            // A constant join term is classified by its spelling, not by Function.isConstant(): function calls and
            // parameters remain runtime predicates even when their selected implementation folds at binding.
            case CONSTANT -> isCompileTimeJoinConstant(expression);
            case LATEST_FILTER -> isLatestFilterTerm(expression, join);
            case POST_JOIN_FILTER -> isPostJoinFilterReference(expression, join, origin);
        };
    }

    /**
     * Undoes what {@link #bindJoinGraph} did to the join and its inputs, so that it binds them again: drops the filter
     * conjuncts and the ON residuals it bound, and restores the inputs it wrapped in the ON filter of an ASOF or LT
     * step, which {@link #filteredTemporalSteps} holds from {@code filteredTemporalBase} on.
     */
    private void unbindJoinGraph(JoinPlan join, int filteredTemporalBase) {
        final ObjList<JoinInput> inputs = join.getInputs();
        join.clearFilterConjuncts();
        for (int i = 0, n = inputs.size(); i < n; i++) {
            inputs.getQuick(i).setOnResidual(null);
        }
        for (int i = filteredTemporalSteps.size() - 1; i >= filteredTemporalBase; i--) {
            inputs.getQuick(filteredTemporalSteps.getQuick(i)).setInput(filteredTemporalInputs.getQuick(i));
        }
        filteredTemporalSteps.setPos(filteredTemporalBase);
        filteredTemporalInputs.setPos(filteredTemporalBase);
    }

    /**
     * The error of {@link #tmpConjuncts}, the conjuncts that the ON clause of a join of the type does not support, at
     * the last of them. It writes them as the statement does, where their conjunction may nest, see
     * {@link BindContext#combinePredicates(ObjList, int)}.
     */
    private SqlException unsupportedConjunctsError(String joinType) {
        final int precedence = andPrecedence();
        final int n = tmpConjuncts.size();
        final SqlException error = SqlException.$(tmpConjuncts.getLast().position, "unsupported ").put(joinType).put(" join expression [expr='");
        for (int i = 0; i < n; i++) {
            final ExpressionNode conjunct = tmpConjuncts.getQuick(i);
            final boolean isGrouped = n > 1 && conjunct.type == ExpressionNode.OPERATION
                    && (i == 0 ? conjunct.precedence > precedence : conjunct.precedence >= precedence);
            if (i > 0) {
                error.put(" and ");
            }
            if (isGrouped) {
                error.put('(').put(conjunct).put(')');
            } else {
                error.put(conjunct);
            }
        }
        return error.put("']");
    }

    /**
     * Validates the columns of a SPLICE join's ON clause before any other check reads them: the operands of its
     * equalities and matches, then the qualified columns of the conjuncts that cannot key the join, which
     * {@link #rejectSpliceResidual} rejects once the join's inputs validate.
     */
    private void validateSpliceOn(ExpressionNode on, JoinPlan join, JoinInput slave) throws SqlException {
        validateSpliceOnAnalysis(on, join);
        tmpConjuncts.clear();
        collectSpliceResiduals(on, join, slave);
        final ExpressionNode residual = combineConjuncts();
        for (int i = 0, n = join.getInputs().size(); residual != null && i < n; i++) {
            validateSpliceOnSourceColumns(residual, join.getInputs().getQuick(i));
        }
    }

    private void validateSpliceOnAnalysedColumns(ExpressionNode expression, JoinPlan join) throws SqlException {
        if (expression == null) {
            return;
        }
        if (expression.type == ExpressionNode.LITERAL) {
            ctx.bindColumnIndex(expression, join.getOutput(), (CharSequence) null);
        } else if (expression.paramCount < 3) {
            validateSpliceOnAnalysedColumns(expression.rhs, join);
            validateSpliceOnAnalysedColumns(expression.lhs, join);
        } else {
            for (int i = 0, n = expression.args.size(); i < n; i++) {
                validateSpliceOnAnalysedColumns(expression.args.getQuick(i), join);
            }
        }
    }

    private void validateSpliceOnAnalysis(ExpressionNode expression, JoinPlan join) throws SqlException {
        if (expression == null) {
            return;
        }
        if (ctx.functionBinder.isIntrinsicConjunction(expression)) {
            validateSpliceOnAnalysis(expression.lhs, join);
            validateSpliceOnAnalysis(expression.rhs, join);
        } else if (expression.token != null && (Chars.equals(expression.token, '=') || Chars.equals(expression.token, '~'))) {
            validateSpliceOnAnalysedColumns(expression.lhs, join);
            validateSpliceOnAnalysedColumns(expression.rhs, join);
        }
    }

    private void validateSpliceOnSourceColumn(ExpressionNode expression, JoinInput source) throws SqlException {
        if (expression != null && expression.type == ExpressionNode.LITERAL) {
            final int dot = FunctionBinder.qualifierEnd(expression, source.getSourceOutput());
            if (QualifiedNames.qualifierEqualsIgnoreCase(expression.token, dot, source.getBindingAlias())) {
                if (getColumnIndexQuiet(source.getSourceOutput(), expression.token, dot + 1, expression.token.length()) < 0) {
                    throw SqlException.invalidColumn(expression.position, expression.token.subSequence(dot + 1, expression.token.length()));
                }
            }
        }
    }

    private void validateSpliceOnSourceColumns(ExpressionNode expression, JoinInput source) throws SqlException {
        if (expression == null) {
            return;
        }
        validateSpliceOnSourceColumn(expression, source);
        // Non-equality ON references resolve against top-down source columns:
        // known qualifiers lose their prefix; bare and unknown names stay in ON.
        if (expression.paramCount < 3) {
            validateSpliceOnSourceColumn(expression.rhs, source);
            validateSpliceOnSourceColumn(expression.lhs, source);
            validateSpliceOnSourceColumns(expression.lhs, source);
            validateSpliceOnSourceColumns(expression.rhs, source);
        } else {
            for (int i = 1, n = expression.args.size(); i < n; i++) {
                validateSpliceOnSourceColumn(expression.args.getQuick(i), source);
            }
            validateSpliceOnSourceColumn(expression.args.getQuick(0), source);
            validateSpliceOnSourceColumns(expression.args.getQuick(0), source);
            for (int i = expression.args.size() - 1; i > 0; i--) {
                validateSpliceOnSourceColumns(expression.args.getQuick(i), source);
            }
        }
    }

    /**
     * Whether the expression equates two names, the form of a join key.
     */
    static boolean isLiteralEquality(ExpressionNode expression) {
        return expression.paramCount == 2 && Chars.equals(expression.token, '=')
                && expression.lhs.type == ExpressionNode.LITERAL && expression.rhs.type == ExpressionNode.LITERAL;
    }

    static void validateTimeSeriesTimestamps(int position, int masterTimestampId, LogicalPlan slave, SqlExecutionContext executionContext)
            throws SqlException {
        validateProvidedTimestamp(slave);
        if (masterTimestampId < 0 || slave.getOutput().getTimestampIndex() < 0) {
            throw LogicalPlans.missingTimestamp(masterTimestampId < 0 ? "left" : "right", position, executionContext.getQueryEngine());
        }
    }

    LogicalPlan bindJoins(QueryModel source, ExpressionNode where, @Nullable WhereConjuncts conjuncts, SqlExecutionContext executionContext)
            throws SqlException {
        return bindJoins(source, where, conjuncts, source.getJoinModels().size(), executionContext);
    }

    /**
     * Binds the sources of {@code source} as a join filtered by {@code where}, and joins after them the sub-queries of
     * the block's WHERE from {@code joinedMark} on: the predicates that {@link #extractSubqueryPredicates} detached as
     * SEMI and ANTI steps, and the correlated value sub-queries that {@link #collectValueSubqueries} collected as
     * dependent LEFT steps. {@code firstInput} is the block's single source when the block bound it already, see
     * {@link #bindValueSubqueries}, otherwise null.
     */
    LogicalPlan bindJoinsOver(QueryModel source, ExpressionNode where, @Nullable LogicalPlan firstInput, int joinedMark,
                              SqlExecutionContext executionContext) throws SqlException {
        return bindJoins(source, where, null, source.getJoinModels().size(), firstInput, joinedMark, executionContext);
    }

    /**
     * Binds the block's sources as a join, see {@link #bindJoinsOver}.
     */
    LogicalPlan bindJoins(QueryModel source, ExpressionNode where, int joinedMark, SqlExecutionContext executionContext)
            throws SqlException {
        return bindJoinsOver(source, where, null, joinedMark, executionContext);
    }

    /**
     * Binds the first {@code sourceCount} sources of {@code source} as a join filtered by {@code where} and by the
     * {@code conjuncts} the caller adds to it, which the join places as it places the conjuncts of WHERE.
     */
    LogicalPlan bindJoins(QueryModel source, ExpressionNode where, @Nullable WhereConjuncts conjuncts, int sourceCount,
                          SqlExecutionContext executionContext) throws SqlException {
        return bindJoins(source, where, conjuncts, sourceCount, null, joinedSubqueries.size(), executionContext);
    }

    /**
     * Binds the value sub-queries of the block's WHERE from {@code joinedMark} on over the block's single source, the
     * bound {@code input} that {@code alias} names, see {@link #bindValueInput}. Returns whether one is correlated: the
     * block then joins it to the source, see {@link #bindJoinsOver}.
     */
    boolean bindValueSubqueries(LogicalPlan input, CharSequence alias, int joinedMark, SqlExecutionContext executionContext)
            throws SqlException {
        final OutputSchema correlationScope = lateralBinder.correlationScope(input.getOutput(), alias);
        boolean isCorrelated = false;
        for (int i = joinedMark, n = joinedSubqueries.size(); i < n; i++) {
            if (joinedSubqueries.isValue(i)) {
                Subquery subquery = joinedSubqueries.getSubquery(i);
                if (subquery == null) {
                    if (joinedSubqueries.isFirstOfConjunct(i, joinedMark)) {
                        ctx.scope().joinNativeTimestampIds.clear();
                        ctx.copyTimestampScope(input.getOutput());
                        beginValueConjunct(i, correlationScope, alias);
                    }
                    subquery = bindValueSubquery(i, correlationScope, executionContext);
                }
                isCorrelated |= subquery.isCorrelated() || isJoinedUncorrelatedScalar(i, correlationScope, subquery, executionContext);
            }
        }
        return isCorrelated;
    }

    /**
     * Collects the sub-queries that the copy of a block's WHERE reads as values, which its join binds as dependent
     * steps when they are correlated, see {@link JoinedSubqueries#collectValues}, after the mark
     * {@link #joinedSubqueryMark} returns.
     */
    void collectValueSubqueries(@Nullable ExpressionNode where) {
        joinedSubqueries.collectValues(where);
    }

    /**
     * Detaches from the copy of a block's WHERE the sub-query predicates its join binds as SEMI and ANTI steps, see
     * {@link JoinedSubqueries#extract}, after the mark {@link #joinedSubqueryMark} returns.
     */
    @Nullable
    ExpressionNode extractSubqueryPredicates(@Nullable ExpressionNode where, boolean isNestedJoined) {
        return joinedSubqueries.extract(where, isNestedJoined);
    }

    /**
     * Whether the block's WHERE holds a set filter candidate from {@code joinedMark} on that waits for
     * {@link #resolveSetFilters}.
     */
    boolean hasPendingSetFilters(int joinedMark) {
        return joinedSubqueries.hasPending(joinedMark);
    }

    /**
     * Whether the block joins a sub-query predicate of its WHERE from {@code joinedMark} on, see
     * {@link JoinedSubqueries#isJoined}.
     */
    boolean hasSubqueryPredicates(int joinedMark) {
        return joinedSubqueries.hasPredicates(joinedMark);
    }

    boolean hasValueSubqueries(int joinedMark) {
        return joinedSubqueries.hasValues(joinedMark);
    }

    int joinedSubqueryMark() {
        return joinedSubqueries.size();
    }

    /**
     * Decides the set filter candidates of the block's WHERE from {@code joinedMark} on over its single source, the
     * bound {@code input} that {@code alias} names, see {@link #resolveSetFilters(OutputSchema, LogicalPlan, int, SqlExecutionContext)}.
     */
    void resolveSetFilters(LogicalPlan input, CharSequence alias, int joinedMark, SqlExecutionContext executionContext)
            throws SqlException {
        resolveSetFilters(lateralBinder.correlationScope(input.getOutput(), alias), null, 0, input, joinedMark, executionContext);
    }

    /**
     * Decides the set filter candidates of the block's WHERE from {@code joinedMark} on over {@code scope}, the
     * block's sources, see {@link JoinedSubqueries#resolve}.
     */
    void resolveSetFilters(
            OutputSchema scope,
            @Nullable JoinPlan sourceJoin,
            int sourceInputCount,
            @Nullable LogicalPlan singleInput,
            int joinedMark,
            SqlExecutionContext executionContext
    ) throws SqlException {
        for (int i = joinedMark, n = joinedSubqueries.size(); i < n; i++) {
            if (joinedSubqueries.isPendingTopLevel(i)) {
                joinedSubqueries.resolve(i, isSetFilter(i, scope, sourceJoin, sourceInputCount, singleInput, executionContext));
            } else if (joinedSubqueries.isPendingNested(i)) {
                resolveNestedPredicate(i, scope, sourceJoin, sourceInputCount, singleInput, executionContext);
            }
        }
    }

    /**
     * Forgets the sub-queries of WHERE collected from {@code joinedMark} on, which a block that binds no join collected.
     */
    void truncateJoinedSubqueries(int joinedMark) {
        joinedSubqueries.truncate(joinedMark);
    }

    private LogicalPlan bindJoins(QueryModel source, ExpressionNode where, @Nullable WhereConjuncts conjuncts, int sourceCount,
                                  @Nullable LogicalPlan firstInput, int joinedMark, SqlExecutionContext executionContext) throws SqlException {
        final BindScope scope = ctx.scope();
        final boolean hasPrevious = scope.isInsideJoin;
        scope.isInsideJoin = true;
        try {
            return bindJoinSources(source, where, conjuncts, sourceCount, firstInput, joinedMark, executionContext);
        } finally {
            scope.isInsideJoin = hasPrevious;
            joinedSubqueries.truncate(joinedMark);
        }
    }

    // Hints can name aliases assigned to unnamed subqueries before join rewriting.
    private void collectHintAliases(QueryModel model, BindScope.JoinScope join) {
        if (model == null) {
            return;
        }
        if (model.getName() == null && join.hintAliasModels.indexOf(model) < 0) {
            addHintAlias(model, join);
        }
        final ObjList<QueryModel> sources = model.getJoinModels();
        for (int i = 1, n = sources.size(); i < n; i++) {
            collectHintAliases(sources.getQuick(i), join);
        }
        collectHintAliases(model.getNestedModel(), join);
        collectHintAliases(model.getUnionModel(), join);
    }

    @TestOnly
    int getChildrenPoolCapacity() {
        return joinGraphBuilder.getChildrenPoolCapacity();
    }

    CharSequence inputAlias(QueryModel occurrence) {
        return occurrence.getName() == null ? hintAlias(occurrence) : sourceAlias(occurrence);
    }

    private enum JoinTerms {
        CONSTANT, LATEST_FILTER, POST_JOIN_FILTER
    }
}
