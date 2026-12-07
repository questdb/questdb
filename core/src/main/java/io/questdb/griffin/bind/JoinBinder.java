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
import io.questdb.griffin.OperatorExpression;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlHints;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FilterPlan;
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
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.SetOperationPlan;
import io.questdb.griffin.plan.logical.UnnestSpec;
import io.questdb.std.Chars;
import io.questdb.std.GenericLexer;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.CommonUtils;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.bind.BindContext.*;

final class JoinBinder implements Mutable {
    private final SqlBinder binder;
    private final CairoConfiguration configuration;
    private final BindContext ctx;
    private final IntList deferredJoinInputs;
    private final IntList forwardLeftJoinInputs;
    private final IntList inputModels = new IntList();
    private final JoinGraphBuilder joinGraphBuilder;
    private final LateralBinder lateralBinder;
    // the conjuncts the caller adds to the WHERE of each join being bound that run before the LATEST ON of its first
    // input, by index, stacked, see bindLatestInput()
    private final IntList latestConjuncts = new IntList();
    private final IntList lateralDependencyInputs = new IntList();
    private final IntList lateralDependencyParents = new IntList();
    private final IntList nonEquiNullingJoinInputs;
    private final IntList nullingJoinBoundaries;
    /**
     * The equalities of the keys that {@link #demoteUnkeyableKeys} turns into conjuncts of the ON residual of an outer
     * input, and in {@link #onKeyEqualityInputs} that input, from the base each {@link #bindJoinConditions} records.
     */
    private final ObjList<BoundExpression> onKeyEqualities = new ObjList<>();
    private final IntList onKeyEqualityInputs = new IntList();
    private int equalityLeftIndex;
    private int equalityRightIndex;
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
        this.deferredJoinInputs = temporaries.newIntList();
        this.forwardLeftJoinInputs = temporaries.newIntList();
        this.nonEquiNullingJoinInputs = temporaries.newIntList();
        this.nullingJoinBoundaries = temporaries.newIntList();
    }

    @Override
    public void clear() {
        inputModels.clear();
        joinGraphBuilder.clear();
        latestConjuncts.clear();
        lateralDependencyInputs.clear();
        lateralDependencyParents.clear();
        onKeyEqualities.clear();
        onKeyEqualityInputs.clear();
        firstForwardJoinReference = null;
        isForwardInnerFiltered = false;
        isForwardLeftKeyFiltered = false;
        rejectedTerms = null;
        selectedTerms = null;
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

    private static SqlException forwardJoinReference(ExpressionNode reference) {
        return SqlException.$(reference.position, "join condition references a table joined later [column=").put(reference.token).put(']');
    }

    /**
     * Whether a key of {@code keys} after the one at {@code index} shares a column with it and its columns cannot key
     * the join, see {@link JoinGraphBuilder#isKeyable}.
     */
    private static boolean hasLaterUnkeyableKey(JoinPlan join, ObjList<JoinEquality> keys, int index) {
        for (int i = index + 1, n = keys.size(); i < n; i++) {
            if (sharesColumn(keys.getQuick(index), keys.getQuick(i)) && !JoinGraphBuilder.isKeyable(join, keys.getQuick(i))) {
                return true;
            }
        }
        return false;
    }

    // A temporal join with an ON residual stays after an earlier RIGHT/FULL join, which drops the master timestamp.
    private static boolean hasPrecedingMasterNullingJoin(JoinPlan join, JoinInput slave) {
        if (join.hasExplicitTimestamp()) {
            return false;
        }
        for (int i = 1, n = join.getInputs().indexOf(slave); i < n; i++) {
            if (join.getInputs().getQuick(i).getJoinType().isMasterNulling()) {
                return true;
            }
        }
        return false;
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
     * Whether the input joins after every other input: a late input that no other input depends on, through a key,
     * an ordering constraint or a lateral dependency.
     */
    private static boolean isJoinedLast(JoinGraph graph, int input) {
        if (!graph.getLateInputs().contains(input)) {
            return false;
        }
        final ObjList<JoinDependency> dependencies = graph.getDependencies();
        for (int i = 0, n = dependencies.size(); i < n; i++) {
            final JoinDependency dependency = dependencies.getQuick(i);
            if (i != input && dependency != null && dependency.getParents().contains(input)) {
                return false;
            }
        }
        return isLeaf(graph.getOrderingConstraints(), input) && isLeaf(graph.getLateralDependencies(), input);
    }

    private static boolean isLeaf(IntList edges, int input) {
        for (int i = 0, n = edges.size(); i < n; i += 2) {
            if (edges.getQuick(i) == input) {
                return false;
            }
        }
        return true;
    }

    private static boolean isTimestampKey(JoinInput step, int masterId, int slaveId, int masterTimestampId) {
        return masterId == masterTimestampId || slaveId == step.getSourceOutput().getTimestampColumnId();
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

    /**
     * The input of the join that the column at the index of the join's output reads, -1 for a negative index.
     */
    private static int joinOutputSource(JoinPlan join, int index) {
        return index < 0 ? -1 : LogicalPlans.joinColumnSource(join, join.getOutput().getColumnId(index));
    }

    /**
     * The first of {@code keys} other than {@code key} that reads the column {@code columnId} and whose columns can key
     * the join, see {@link JoinGraphBuilder#isKeyable}, or null when none does.
     */
    private static JoinEquality keyableKey(JoinPlan join, ObjList<JoinEquality> keys, JoinEquality key, int columnId) {
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinEquality other = keys.getQuick(i);
            if (other != key && (other.getLeftColumnId() == columnId || other.getRightColumnId() == columnId)
                    && JoinGraphBuilder.isKeyable(join, other)) {
                return other;
            }
        }
        return null;
    }

    private static int mergeJoinSources(int left, int right) {
        return left == -1 ? right : right == -1 || left == right ? left : -2;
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

    private static boolean sharesColumn(JoinEquality a, JoinEquality b) {
        return a.getLeftColumnId() == b.getLeftColumnId() || a.getLeftColumnId() == b.getRightColumnId()
                || a.getRightColumnId() == b.getLeftColumnId() || a.getRightColumnId() == b.getRightColumnId();
    }

    private static int statedOrigin(IntList owners) {
        int origin = -1;
        for (int i = 0, n = owners.size(); i < n; i++) {
            final int owner = owners.getQuick(i);
            if (owner < 0) {
                return -1;
            }
            origin = Math.max(origin, owner);
        }
        return origin;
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

    /**
     * Validates the types of the keys an input joins by, unless equalities a later INNER input implies key it, see
     * {@link JoinDependency#hasImpliedKeys}, and the equalities its ON clause states filter it instead. Of the keys
     * whose columns cannot key the input and that share a column, the error names the last; each key that can, it
     * records at its slave column, see {@link BindContext#addKey}.
     */
    private static void validateJoinKeys(BindContext ctx, JoinPlan join, JoinDependency dependency) throws SqlException {
        if (dependency == null || dependency.hasImpliedKeys()) {
            return;
        }
        final ObjList<JoinEquality> keys = dependency.getKeys();
        final int slave = dependency.getSlave();
        final OutputSchema slaveOutput = join.getInputs().getQuick(slave).getSourceOutput();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinEquality key = keys.getQuick(i);
            if (JoinGraphBuilder.isKeyable(join, key)) {
                ctx.addKey(slaveOutput.getColumnType(slaveOutput.getColumnIndexById(key.getColumnId(slave))), key.getPosition(slave));
            } else if (!hasLaterUnkeyableKey(join, keys, i)) {
                throw SqlException.$(key.getPosition(slave), "join column type mismatch");
            }
        }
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
     * Rejects an ASOF or LT step with several keys that keys the designated timestamp of its master
     * ({@code masterTimestampId}) or its own.
     */
    private static void validateTemporalKeys(JoinInput step, JoinDependency dependency, int masterTimestampId) throws SqlException {
        if (step.getJoinType() != JoinKind.ASOF && step.getJoinType() != JoinKind.LT || dependency == null || dependency.getKeys().size() < 2) {
            return;
        }
        final int source = dependency.getSlave();
        final ObjList<JoinEquality> keys = dependency.getKeys();
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinEquality key = keys.getQuick(i);
            final boolean isLeftSlave = key.getLeftSource() == source;
            if (isTimestampKey(step, isLeftSlave ? key.getRightColumnId() : key.getLeftColumnId(),
                    isLeftSlave ? key.getLeftColumnId() : key.getRightColumnId(), masterTimestampId)) {
                throw SqlException.$(step.getPosition(), "ASOF/LT JOIN cannot use designated timestamp as a join key");
            }
        }
    }

    private void addLateralDependencies(JoinPlan join, int index, int outerColumnBase) {
        final IntList outerColumnIds = ctx.scope().outerColumnIds;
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

    private void addLateralDependencies(JoinPlan join, int index, LogicalPlan input) {
        for (int i = 0, n = input.inputCount(); i < n; i++) {
            addLateralDependencies(join, index, input.inputAt(i));
        }
        final IntList outerColumnIds = ctx.scope().outerColumnIds;
        final int outerColumnBase = outerColumnIds.size();
        ctx.planReadIds.collectOuterIds(input, outerColumnIds);
        addLateralDependencies(join, index, outerColumnBase);
        outerColumnIds.setPos(outerColumnBase);
    }

    private ExpressionNode appendJoinConjuncts(ExpressionNode prefix, ExpressionNode expression) {
        if (expression.isAnd()) {
            return appendJoinConjuncts(appendJoinConjuncts(prefix, expression.lhs), expression.rhs);
        }
        if (prefix == null) {
            return expression;
        }
        final ExpressionNode result = ctx.combinePredicates(prefix, expression);
        result.precedence = OperatorExpression.chooseRegistry(configuration.getCairoSqlLegacyOperatorPrecedence())
                .getOperatorDefinition("and").precedence;
        return result;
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
        final JoinPlan group = ctx.planNodes.joins.next().of(sources.getQuick(lo).getModelPosition());
        group.setExplicitTimestamp(false);
        final boolean hasGroupTemporalJoin = hasTemporalJoin(sources, lo, hi);
        final int outerColumnBase = ctx.scope().outerColumnIds.size();
        bindJoinInputs(group, source, lo, hi, hasGroupTemporalJoin, join.getOutput(), executionContext);
        final ObjList<JoinInput> inputs = group.getInputs();
        boolean hasPrefixReference = false;
        for (int i = 1, n = inputs.size(); i < n && !hasPrefixReference; i++) {
            hasPrefixReference = hasCommaPrefixReference(joinModel(source, modelBase, i).getJoinCriteria(), join, group);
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
        bindJoinConditions(group, source, null, null, latestConjuncts.size(), dependencyBase, modelBase, executionContext);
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
     * Binds the join's conditions in source order and leaves its order to the optimiser:
     * collects the keys and constraints into the join's graph, checks that the join semantics admit an order, the
     * key types, the time series inputs and TOLERANCE, binds the outer ON residuals, and binds every other conjunct
     * into the graph for the optimiser to place. The conjuncts the caller adds to WHERE that {@link #latestConjuncts}
     * holds from {@code latestConjunctBase} on already run before LATEST ON.
     */
    private void bindJoinConditions(JoinPlan join, QueryModel source, ExpressionNode where, @Nullable WhereConjuncts conjuncts,
                                    int latestConjunctBase, int dependencyBase, int modelBase, SqlExecutionContext executionContext) throws SqlException {
        final BindScope scope = ctx.scope();
        final ObjList<JoinInput> inputs = join.getInputs();
        boolean hasBarriers = false;
        boolean hasTemporalStep = false;
        for (int i = 1, n = inputs.size(); i < n; i++) {
            hasBarriers |= inputs.getQuick(i).getJoinType().isBarrier();
            hasTemporalStep |= inputs.getQuick(i).getJoinType().isTemporal();
        }
        final JoinGraph graph = ctx.planNodes.joinGraphs.next();
        final int onKeyBase = onKeyEqualities.size();
        try {
            final ExpressionNode whereConstants = collectJoinGraph(join, graph, source, where, dependencyBase, modelBase, hasBarriers);
            scope.joinDerivedEqualities.addAll(joinGraphBuilder.getSourceFilters());
            joinGraphBuilder.clear();
            demoteUnkeyableKeys(join, graph, executionContext);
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
                if (step.getJoinType().isTemporal()) {
                    validateTimeSeriesTimestamps(step.getPosition(), timestampId, step.getInput());
                }
                validateJoinKeys(ctx, join, dependency);
                validateTemporalKeys(step, dependency, timestampId);
                if (step.getJoinType().isBarrier()) {
                    bindJoinOnResidual(scope.joinOnNodes.getQuick(i), join, step, source, i, onKeyBase, executionContext);
                }
                bindJoinResiduals(join, graph, source, i, executionContext);
                bindTolerance(join, step, joinModel(source, modelBase, i), timestampId);
                if (step.getJoinType().isMasterNulling() && !join.hasExplicitTimestamp() && !isJoinedLast(graph, i)) {
                    timestampId = -1;
                }
            }
            join.getOutput().setTimestampColumnId(LogicalPlans.joinTimestampColumnId(join, inputs.size()));

            final int lastInput = inputs.size() - 1;
            bindWhereConjuncts(join, graph, source, conjuncts, latestConjunctBase, executionContext);
            bindJoinResiduals(join, graph, source, -1, executionContext);
            final ObjList<JoinEquality> derivedEqualities = scope.joinDerivedEqualities;
            for (int i = 0, n = derivedEqualities.size(); i < n; i++) {
                final JoinEquality equality = derivedEqualities.getQuick(i);
                final BoundExpression conjunct = bindJoinEquality(equality.getLeftColumnId(), equality.getLeftPosition(),
                        equality.getRightColumnId(), equality.getRightPosition(), join, executionContext);
                final IntList owners = equality.getOwners();
                join.getFilterConjuncts().add(conjunct);
                join.getFilterConjunctOrigins().add(statedOrigin(owners));
                assert LogicalPlans.constantTruth(conjunct) < 0;
                graph.addResidual(conjunct, owners);
            }
            bindJoinConstants(join, graph, source, whereConstants, hasBarriers, executionContext);
            for (int i = 0, n = inputs.size(); i < n; i++) {
                if (!LogicalPlans.canPushJoinFilter(join.getInputs(), i, lastInput)) {
                    ctx.stopTimestampIntrinsics(inputs.getQuick(i).getSourceOutput());
                }
            }
            join.setGraph(graph);
        } finally {
            joinGraphBuilder.clear();
            onKeyEqualities.setPos(onKeyBase);
            onKeyEqualityInputs.setPos(onKeyBase);
            scope.joinDerivedEqualities.clear();
            scope.joinOnNodes.clear();
            scope.joinResidualNodes.clear();
            scope.joinResidualOrigins.clear();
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
        final BindScope scope = ctx.scope();
        if (expression.isAnd()) {
            final BoundExpression left = bindJoinConjunct(expression.lhs, conjunction, hasKeyConjuncts, join, source, lastInput, originalOnSource,
                    executionContext);
            final BoundExpression right = bindJoinConjunct(expression.rhs, conjunction, hasKeyConjuncts, join, source, lastInput, originalOnSource,
                    executionContext);
            return ctx.expressionRewriter.combineConjunction(left, right, expression.position);
        }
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
        join.getFilterConjuncts().add(predicate);
        join.getFilterConjunctOrigins().add(originalOnSource);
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
        final ObjList<ExpressionNode> onConstants = ctx.scope().joinOnNodes;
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

    /**
     * Binds the equality of two columns of the join's output, at the positions of their references.
     */
    private BoundExpression bindJoinEquality(int leftColumnId, int leftPosition, int rightColumnId, int rightPosition, JoinPlan join,
                                             SqlExecutionContext executionContext) throws SqlException {
        final OutputSchema output = join.getOutput();
        return ctx.functionBinder.bindCall("=", leftPosition,
                ctx.planNodes.columns.next().of(leftColumnId, output.getColumnType(output.getColumnIndexById(leftColumnId)), leftPosition),
                ctx.planNodes.columns.next().of(rightColumnId, output.getColumnType(output.getColumnIndexById(rightColumnId)), rightPosition),
                output, executionContext);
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
            final JoinInput step;
            if (occurrence.getJoinType() == QueryModel.JOIN_UNNEST) {
                final UnnestSpec spec = bindUnnest(occurrence, join.getOutput(), executionContext);
                step = ctx.planNodes.joinInputs.next().ofUnnest(spec, alias, occurrence.getJoinKeywordPosition());
                if (spec.isStandalone()) {
                    join.getOutput().clear();
                }
            } else {
                final int index = join.getInputs().size();
                final JoinKind stepType = index == 0 ? JoinKind.CROSS : joinKind(occurrence.getJoinType());
                final boolean isDependent = QueryModel.isLateralJoin(occurrence.getJoinType());
                final LogicalPlan input;
                if (isDependent) {
                    final int outerColumnBase = ctx.scope().outerColumnIds.size();
                    input = lateralBinder.bindLateral(occurrence, join, index, prefix, executionContext);
                    addLateralDependencies(join, index, outerColumnBase);
                } else {
                    input = binder.bindSource(occurrence, executionContext);
                }
                if (hasTemporalJoin) {
                    ctx.retainImplicitTimestamp(input);
                }
                step = ctx.planNodes.joinInputs.next().of(input, stepType, alias, occurrence.getJoinKeywordPosition());
                step.setSubquery(occurrence.getNestedModel() != null);
                step.setDependent(isDependent);
            }
            step.setHints(resolveJoinHints(source, occurrence));
            join.getInputs().add(step);
            join.getOutput().addColumnsFrom(step.getSourceOutput(), alias);
        }
    }

    /**
     * Binds the ON residual of the barrier input {@code input}, {@code slave}: the conjuncts of its ON clause that no
     * key implements, then the equalities of its keys that {@link #demoteUnkeyableKeys} turned into conjuncts of the
     * residual, which {@link #onKeyEqualities} holds from {@code onKeyBase} on.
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
                    throw SqlException.$(slave.getPosition(), "left side of time series join has no timestamp");
                }
                onFilter = appendJoinConjuncts(null, onFilter);
                throw SqlException.$(onFilter.position, "unsupported ").put(joinType == JoinKind.ASOF ? "ASOF" : "LT")
                        .put(" join expression [expr='").put(onFilter).put("']");
            } else {
                validateOuterJoinColumns(onFilter, join.getOutput());
                residual = bindJoinConjunct(onFilter, onFilter, hasKeyConjuncts, join, source, -1, input, executionContext);
            }
        }
        for (int i = onKeyBase, n = onKeyEqualities.size(); i < n; i++) {
            if (onKeyEqualityInputs.getQuick(i) == input) {
                final BoundExpression equality = onKeyEqualities.getQuick(i);
                join.getFilterConjuncts().add(equality);
                join.getFilterConjunctOrigins().add(input);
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
        final BindScope scope = ctx.scope();
        final ObjList<ExpressionNode> residuals = scope.joinResidualNodes;
        final IntList origins = scope.joinResidualOrigins;
        ExpressionNode conjunction = null;
        for (int i = 0, n = residuals.size(); i < n; i++) {
            if (origins.getQuick(i) == origin) {
                conjunction = ctx.combinePredicates(conjunction, residuals.getQuick(i));
            }
        }
        final int lastInput = join.getInputs().size() - 1;
        for (int i = 0, n = residuals.size(); i < n; i++) {
            if (origins.getQuick(i) == origin) {
                final ExpressionNode residual = residuals.getQuick(i);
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
                                     SqlExecutionContext executionContext) throws SqlException {
        final ObjList<QueryModel> sources = source.getJoinModels();
        final int dependencyBase = lateralDependencyInputs.size();
        final int modelBase = inputModels.size();
        final JoinPlan join = ctx.planNodes.joins.next().of(sources.getQuick(0).getModelPosition());
        join.setExplicitTimestamp(source.hasExplicitTimestamp());
        final int latestConjunctBase = latestConjuncts.size();
        try {
            bindJoinInputs(join, source, 0, hi, hasTemporalJoin(sources, 0, hi), null, executionContext);
            if (binder.isLatestOverLeadingInput(source)) {
                where = bindLatestInput(join, source, where, conjuncts, modelBase, executionContext);
            }
            bindJoinConditions(join, source, where, conjuncts, latestConjunctBase, dependencyBase, modelBase, executionContext);
            return join;
        } finally {
            latestConjuncts.setPos(latestConjunctBase);
            inputModels.setPos(modelBase);
            lateralDependencyInputs.setPos(dependencyBase);
            lateralDependencyParents.setPos(dependencyBase);
        }
    }

    /**
     * Binds LATEST ON over the first input, which owns its timestamp, before the join: the conjuncts of WHERE, the
     * conjuncts the caller adds to it, and those of the INNER ON clauses that read only the first input and can filter
     * it before the join run before LATEST ON, see {@link #isLatestFilteredWhere} and {@link #isLatestFilteredOn}.
     * Records the conjuncts the caller adds that it binds in {@link #latestConjuncts}. Returns the rest of WHERE.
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

    private UnnestSpec bindUnnest(QueryModel model, OutputSchema prefix, SqlExecutionContext executionContext) throws SqlException {
        final BindScope scope = ctx.scope();
        final UnnestSpec spec = ctx.planNodes.unnestSpecs.next().of(model.isStandaloneUnnest(), model.isUnnestOrdinality());
        spec.getColumnAliases().addAll(model.getUnnestColumnAliases());
        final int outputCount = model.getUnnestOutputColumnCount();
        final int totalColumns = outputCount + (model.isUnnestOrdinality() ? 1 : 0);
        int aliasIndex = 0;
        scope.resetAliases();
        for (int i = 0, n = model.getUnnestExpressions().size(); i < n; i++) {
            final ExpressionNode expression = model.getUnnestExpressions().getQuick(i);
            final BoundExpression bound;
            try {
                bound = ctx.functionBinder.bind(expression, prefix, null, executionContext);
            } catch (SqlException e) {
                final ExpressionNode column = findUnnestColumn(expression, e.getPosition());
                if (column != null && FunctionBinder.findColumn(column, prefix, null) == -1 && !ctx.functionBinder.isOuterScopeColumn(column)) {
                    final int dot = FunctionBinder.qualifierEnd(column, prefix);
                    if (dot >= 0) {
                        // A qualifier of the inputs before UNNEST names a column they lack; any other qualifier names an
                        // input UNNEST cannot read, so the whole reference is the missing column.
                        throw SqlException.invalidColumn(e.getPosition(),
                                FunctionBinder.hasUnknownQualifier(column, prefix, null)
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
        if (spec.hasOrdinality()) {
            final CharSequence name = spec.getColumnAliases().size() == totalColumns
                    ? spec.getColumnAliases().getQuick(outputCount) : "ordinality";
            spec.getOutput().add(ctx.planNodes.nextColumnId(), ctx.createOutputName(name), ColumnType.LONG, true);
        }
        return spec;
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
            join.getFilterConjuncts().add(conjunct);
            join.getFilterConjunctOrigins().add(-1);
            if (LogicalPlans.constantTruth(conjunct) < 0) {
                graph.addResidual(conjunct, -1);
            } else {
                graph.addConstantFilter(conjunct, -1);
            }
        }
    }

    private ExpressionNode collectJoinConditions(
            ExpressionNode expression, JoinPlan join, int origin, boolean hasBarriers, boolean hasNonEquiNullingJoin
    ) throws SqlException {
        if (expression == null) {
            return null;
        }
        if (expression.isAnd()) {
            final ExpressionNode left = collectJoinConditions(expression.lhs, join, origin, hasBarriers, hasNonEquiNullingJoin);
            final ExpressionNode right = collectJoinConditions(expression.rhs, join, origin, hasBarriers, hasNonEquiNullingJoin);
            return ctx.combinePredicates(left, right);
        }
        if (isColumnEquality(expression, join)) {
            final OutputSchema output = join.getOutput();
            final int leftIndex = FunctionBinder.checkColumn(expression.lhs, equalityLeftIndex, output, null);
            final int rightIndex = FunctionBinder.checkColumn(expression.rhs, equalityRightIndex, output, null);
            final int leftId = output.getColumnId(leftIndex);
            final int rightId = output.getColumnId(rightIndex);
            final int leftSource = LogicalPlans.joinColumnSource(join, leftId);
            final int rightSource = LogicalPlans.joinColumnSource(join, rightId);
            if ((!hasBarriers || canExtractJoinKey(join, leftSource, rightSource, origin, hasNonEquiNullingJoin))
                    && !isForwardLeftFilteredKey(leftSource, rightSource, origin)) {
                joinGraphBuilder.addEquality(leftSource, leftId, joinKeyName(expression.lhs, output, leftIndex), expression.lhs.position,
                        rightSource, rightId, joinKeyName(expression.rhs, output, rightIndex), expression.rhs.position, origin);
                return null;
            }
        }
        return routeJoinResidual(expression, join, origin);
    }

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
            joinGraphBuilder.addOrderingConstraint(source, origin);
        }
        for (int i = 0, n = expression.operandCount(); i < n; i++) {
            collectJoinDependencies(expression.operandAt(i), join, origin, isDeferred);
        }
    }

    /**
     * Collects the join keys and ordering constraints of the join's ON conditions and WHERE clause into its graph,
     * filtering forward references when the constraints with them admit no order; returns the constant WHERE terms.
     */
    private ExpressionNode collectJoinGraph(JoinPlan join, JoinGraph graph, QueryModel source, ExpressionNode where, int dependencyBase,
                                            int modelBase, boolean hasBarriers) throws SqlException {
        final BindScope scope = ctx.scope();
        graph.clear();
        joinGraphBuilder.collect(join, graph);
        scope.joinResidualNodes.clear();
        scope.joinResidualOrigins.clear();
        scope.joinOnNodes.clear();
        scope.joinOnNodes.setPos(join.getInputs().size());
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
                if (criteria != null && !hasOwnJoinKey(criteria, join, i)) {
                    nonEquiNullingJoinInputs.add(i);
                }
            }
        }
        final boolean hasNonEquiNullingJoin = nonEquiNullingJoinInputs.size() > 0;
        splitJoinTerms(where, JoinTerms.CONSTANT, join, -1);
        final ExpressionNode whereConstants = selectedTerms;
        collectJoinConditions(rejectedTerms, join, -1, hasBarriers, hasNonEquiNullingJoin);
        final JoinInput master = join.getInputs().getQuick(0);
        for (int i = dependencyBase, n = lateralDependencyInputs.size(); i < n; i++) {
            joinGraphBuilder.addDependency(lateralDependencyParents.getQuick(i), lateralDependencyInputs.getQuick(i));
        }
        for (int i = 1, n = join.getInputs().size(); i < n; i++) {
            final QueryModel occurrence = joinModel(source, modelBase, i);
            final JoinInput slave = join.getInputs().getQuick(i);
            final boolean isBarrier = slave.getJoinType().isBarrier();
            ExpressionNode onCriteria = occurrence.getJoinCriteria();
            if (isLatestFilteredOn(join, source, modelBase, i)) {
                splitJoinTerms(onCriteria, JoinTerms.LATEST_FILTER, join, 0);
                onCriteria = rejectedTerms;
            }
            if (hasBarriers && !isBarrier && isPostJoinFilterReference(onCriteria, join, i)) {
                splitJoinTerms(onCriteria, JoinTerms.POST_JOIN_FILTER, join, i);
                final ExpressionNode postJoinFilter = selectedTerms;
                onCriteria = rejectedTerms;
                rejectMasterNullingForwardReference(postJoinFilter, join, i);
                collectJoinConditions(postJoinFilter, join, -1, true, hasNonEquiNullingJoin);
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
                scope.joinOnNodes.setQuick(i, collectJoinConditions(onCriteria, join, i, true, hasNonEquiNullingJoin));
                if (isNonEquiNullingJoin) {
                    constrainNullingJoinPrefix(0, i);
                    joinGraphBuilder.addLateInput(i);
                    nullingJoinBoundaries.add(i);
                } else {
                    final boolean isMasterNulling = slave.getJoinType().isMasterNulling();
                    if (slave.getJoinType() != JoinKind.LEFT_OUTER) {
                        joinGraphBuilder.addOrderingConstraint(0, i);
                    }
                    if (isForwardLeftJoin) {
                        if (!forwardLeftJoinInputs.contains(i)) {
                            forwardLeftJoinInputs.add(i);
                        }
                        constrainNullingJoinPrefix(commaGroupStart(source, modelBase, i), i);
                        joinGraphBuilder.addLateInput(i);
                    }
                    if (isMasterNulling) {
                        constrainNullingJoinPrefix(0, i);
                        for (int k = i + 1; k < n; k++) {
                            final JoinKind type = join.getInputs().getQuick(k).getJoinType();
                            if (type == JoinKind.INNER || type == JoinKind.CROSS || type.isMasterNulling()) {
                                joinGraphBuilder.addOrderingConstraint(i, k);
                            }
                        }
                    }
                }
            } else {
                splitJoinTerms(onCriteria, JoinTerms.CONSTANT, join, i);
                scope.joinOnNodes.setQuick(i, selectedTerms);
                collectJoinConditions(rejectedTerms, join, i, hasBarriers, hasNonEquiNullingJoin);
            }
            final ObjList<ExpressionNode> shorthand = occurrence.getJoinColumns();
            for (int k = 0, count = shorthand.size(); k < count; k++) {
                final ExpressionNode column = shorthand.getQuick(k);
                final int leftIndex = ctx.bindColumnIndex(column, master.getSourceOutput(), master.getBindingAlias());
                final int rightIndex = ctx.bindColumnIndex(column, slave.getSourceOutput(), slave.getBindingAlias());
                joinGraphBuilder.addEquality(0, master.getSourceOutput().getColumnId(leftIndex),
                        ctx.qualifiedJoinName(master.getBindingAlias(), column.token), column.position,
                        i, slave.getSourceOutput().getColumnId(rightIndex),
                        ctx.qualifiedJoinName(slave.getBindingAlias(), column.token), column.position, i);
            }
        }
        for (int i = 0, n = nullingJoinBoundaries.size(); i < n; i++) {
            final int boundary = nullingJoinBoundaries.getQuick(i);
            constrainNullingJoinConsumers(join, boundary);
        }
        constrainLeftJoins(join, source, modelBase);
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
                return collectJoinGraph(join, graph, source, where, dependencyBase, modelBase, hasBarriers);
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

    /**
     * Orders each LEFT input whose ON clause reads a column after the nearest input before it that it joins after, see
     * {@link #leftJoinAnchor}. A LEFT input whose ON clause reads no column stays unanchored, so it trails the order.
     */
    private void constrainLeftJoins(JoinPlan join, QueryModel source, int modelBase) {
        for (int i = 1, n = join.getInputs().size(); i < n; i++) {
            if (join.getInputs().getQuick(i).getJoinType() == JoinKind.LEFT_OUTER
                    && hasColumnReference(joinModel(source, modelBase, i).getJoinCriteria())) {
                final int anchor = leftJoinAnchor(join, i);
                if (anchor > -1) {
                    joinGraphBuilder.addOrderingConstraint(anchor, i);
                }
            }
        }
    }

    private void constrainNullingJoinConsumers(JoinPlan join, int boundary) {
        boolean hasConsumer = false;
        for (int i = boundary + 1, n = join.getInputs().size(); i < n; i++) {
            final boolean isConsumer = switch (join.getInputs().getQuick(i).getJoinType()) {
                case INNER -> true;
                case CROSS -> joinGraphBuilder.hasJoinDependency(i);
                case RIGHT_OUTER, FULL_OUTER -> !nonEquiNullingJoinInputs.contains(i);
                default -> false;
            };
            if (isConsumer) {
                if (!hasConsumer) {
                    hasConsumer = true;
                    constrainNullingJoinPrefix(0, boundary);
                }
                joinGraphBuilder.addOrderingConstraint(boundary, i);
            }
        }
    }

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
        if (conjunction.isAnd()) {
            return countJoinFilterConjuncts(conjunction.lhs, filterInput, join, lastInput)
                    + countJoinFilterConjuncts(conjunction.rhs, filterInput, join, lastInput);
        }
        return joinFilterInput(conjunction, join, lastInput) == filterInput ? 1 : 0;
    }

    /**
     * Turns each key whose columns cannot key its input, see {@link JoinGraphBuilder#isKeyable}, and that shares a
     * column with a key whose columns can, into a predicate the input evaluates instead, and keys the input on the
     * other key. An INNER or CROSS input filters on the equality of the two columns the keys do not share, the earlier
     * key's first; an input that filters a repeated master key, see {@link JoinKind#isRepeatedKeyFiltered}, and whose
     * keys share the master column filters its own rows on the equality of the two slave columns; any other LEFT,
     * RIGHT or FULL input evaluates the key as a conjunct of its ON residual, see {@link #bindJoinOnResidual}: only its
     * own ON clause states a key of an outer input, see {@link #canExtractJoinKey}. Other such keys stay, and
     * {@link #validateJoinKeys} rejects them.
     */
    private void demoteUnkeyableKeys(JoinPlan join, JoinGraph graph, SqlExecutionContext executionContext) throws SqlException {
        final BindScope scope = ctx.scope();
        final ObjList<JoinInput> inputs = join.getInputs();
        for (int s = 1, n = inputs.size(); s < n; s++) {
            final JoinDependency dependency = graph.getDependencies().getQuick(s);
            if (dependency == null || dependency.hasImpliedKeys()) {
                continue;
            }
            final JoinInput step = inputs.getQuick(s);
            final JoinKind type = step.getJoinType();
            final ObjList<JoinEquality> keys = dependency.getKeys();
            BoundExpression keyFilter = null;
            for (int i = 0; i < keys.size(); ) {
                final JoinEquality key = keys.getQuick(i);
                if (JoinGraphBuilder.isKeyable(join, key)) {
                    i++;
                    continue;
                }
                final int master = key.getOtherSource(s);
                final JoinEquality masterKey = keyableKey(join, keys, key, key.getColumnId(master));
                final JoinEquality keyable = masterKey != null ? masterKey : keyableKey(join, keys, key, key.getColumnId(s));
                final boolean isSlaveFiltered = masterKey != null && type.isRepeatedKeyFiltered();
                if (keyable == null || !isSlaveFiltered && !type.isRelational()) {
                    i++;
                    continue;
                }
                if (type == JoinKind.INNER || type == JoinKind.CROSS) {
                    final int keyableSide = keyable == masterKey ? s : keyable.getOtherSource(s);
                    final int side = keyable == masterKey ? s : master;
                    final JoinEquality equality = ctx.planNodes.joinEqualities.next();
                    scope.joinDerivedEqualities.add(keys.indexOf(keyable) < i
                            ? equality.ofDerived(keyable, keyableSide, key, side)
                            : equality.ofDerived(key, side, keyable, keyableSide));
                } else if (isSlaveFiltered) {
                    final BoundExpression equality = bindJoinEquality(key.getColumnId(s), key.getPosition(s), masterKey.getColumnId(s),
                            masterKey.getPosition(s), join, executionContext);
                    keyFilter = ctx.expressionRewriter.combineConjunction(keyFilter, equality, equality.getPosition());
                } else {
                    if (statedOrigin(key.getOwners()) != s) {
                        throw new IllegalStateException("key of an outer join stated outside its ON clause");
                    }
                    onKeyEqualities.add(bindJoinEquality(key.getLeftColumnId(), key.getLeftPosition(), key.getRightColumnId(),
                            key.getRightPosition(), join, executionContext));
                    onKeyEqualityInputs.add(s);
                }
                keys.remove(i);
            }
            if (keyFilter != null) {
                step.setKeyFilter(keyFilter);
            }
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
        return ctx.scope().joinOnNodes.getQuick(input) != null && !join.getInputs().getQuick(input).getJoinType().isBarrier();
    }

    private boolean hasOwnJoinKey(ExpressionNode expression, JoinPlan join, int input) {
        if (expression.isAnd()) {
            return hasOwnJoinKey(expression.lhs, join, input) || hasOwnJoinKey(expression.rhs, join, input);
        }
        if (isColumnEquality(expression, join)) {
            final int left = joinOutputSource(join, equalityLeftIndex);
            final int right = joinOutputSource(join, equalityRightIndex);
            return left >= 0 && right >= 0 && left != right && Math.max(left, right) == input;
        }
        return false;
    }

    private CharSequence hintAlias(QueryModel model) {
        final BindScope scope = ctx.scope();
        final CharSequence name = model.getName();
        return name != null ? name : scope.hintAliases.getQuick(scope.hintAliasModels.indexOf(model));
    }

    /**
     * Whether the expression equates two columns of the join's inputs, rather than of an enclosing query. Leaves the
     * indexes of the columns in the join's output, negative for a column the output does not resolve, in
     * {@link #equalityLeftIndex} and {@link #equalityRightIndex}.
     */
    private boolean isColumnEquality(ExpressionNode expression, JoinPlan join) {
        if (!isLiteralEquality(expression)) {
            return false;
        }
        equalityLeftIndex = FunctionBinder.findColumn(expression.lhs, join.getOutput(), null);
        equalityRightIndex = FunctionBinder.findColumn(expression.rhs, join.getOutput(), null);
        return !isOuterColumn(expression.lhs, equalityLeftIndex) && !isOuterColumn(expression.rhs, equalityRightIndex);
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

    private boolean isOuterColumn(ExpressionNode literal, int index) {
        return index == -1 && ctx.functionBinder.isOuterScopeColumn(literal);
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
        final int dot = FunctionBinder.qualifierEnd(node, output);
        if (dot > 0 && output.hasColumnQualifiers() && output.getColumnQualifier(index) != null
                && !output.hasColumnQualifier(GenericLexer.unquote(node.token.subSequence(0, dot)))) {
            return ctx.qualifiedJoinName(output.getColumnQualifier(index), name);
        }
        return output.isVisible(index) || Chars.equalsIgnoreCase(name, node.token, dot + 1, node.token.length()) ? node.token : name;
    }

    private QueryModel joinModel(QueryModel source, int modelBase, int input) {
        return source.getJoinModels().getQuick(inputModels.getQuick(modelBase + input));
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
     * Rejects the forward references of an INNER ON clause that become a post-join filter when a RIGHT, FULL or
     * SPLICE join follows the clause's input: the filter runs over that join's output and drops the rows it
     * preserves with the input NULL-extended.
     */
    private void rejectMasterNullingForwardReference(ExpressionNode filter, JoinPlan join, int origin) throws SqlException {
        for (int i = origin + 1, n = join.getInputs().size(); i < n; i++) {
            if (join.getInputs().getQuick(i).getJoinType().isMasterNulling()) {
                throw forwardJoinReference(findForwardJoinReference(filter, join, origin));
            }
        }
    }

    /**
     * The error of the conjuncts of a SPLICE join's ON clause that cannot key it; throws the error of a qualified
     * column one of the join's sources lacks first.
     */
    private SqlException spliceResidualError(ExpressionNode residual, JoinPlan join) throws SqlException {
        residual = appendJoinConjuncts(null, residual);
        for (int i = 0, n = join.getInputs().size(); i < n; i++) {
            validateSpliceOnSourceColumns(residual, join.getInputs().getQuick(i));
        }
        return SqlException.$(residual.position, "unsupported SPLICE join expression [expr='").put(residual).put("']");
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
        final BindScope scope = ctx.scope();
        scope.joinResidualNodes.add(conjunct);
        scope.joinResidualOrigins.add(origin);
        return null;
    }

    /**
     * Appends to {@code prefix} the conjuncts of a SPLICE join's ON clause that cannot key it: all but the equalities
     * of a column of the slave with a column of an earlier input.
     */
    private ExpressionNode spliceResidual(ExpressionNode prefix, ExpressionNode expression, JoinPlan join, JoinInput slave) throws SqlException {
        if (expression == null) {
            return prefix;
        }
        if (expression.isAnd()) {
            return spliceResidual(spliceResidual(prefix, expression.lhs, join, slave), expression.rhs, join, slave);
        }
        if (isColumnEquality(expression, join)) {
            final OutputSchema output = join.getOutput();
            final OutputSchema slaveOutput = slave.getSourceOutput();
            final boolean isLeftSlave = slaveOutput.getColumnIndexById(output.getColumnId(FunctionBinder.checkColumn(expression.lhs, equalityLeftIndex, output, null))) >= 0;
            final boolean isRightSlave = slaveOutput.getColumnIndexById(output.getColumnId(FunctionBinder.checkColumn(expression.rhs, equalityRightIndex, output, null))) >= 0;
            if (isLeftSlave != isRightSlave) {
                return prefix;
            }
        }
        return appendJoinConjuncts(prefix, expression);
    }

    private void splitJoinTerms(ExpressionNode expression, JoinTerms terms, JoinPlan join, int origin) {
        if (expression == null) {
            selectedTerms = null;
            rejectedTerms = null;
            return;
        }
        if (expression.isAnd()) {
            splitJoinTerms(expression.lhs, terms, join, origin);
            final ExpressionNode selectedLeft = selectedTerms;
            final ExpressionNode rejectedLeft = rejectedTerms;
            splitJoinTerms(expression.rhs, terms, join, origin);
            selectedTerms = ctx.combinePredicates(selectedLeft, selectedTerms);
            rejectedTerms = rejectedLeft == expression.lhs && rejectedTerms == expression.rhs
                    ? expression : ctx.combinePredicates(rejectedLeft, rejectedTerms);
            return;
        }
        final boolean isSelected = switch (terms) {
            // A constant join term is classified by its spelling, not by Function.isConstant(): function calls and
            // parameters remain runtime predicates even when their selected implementation folds at binding.
            case CONSTANT -> isCompileTimeJoinConstant(expression);
            case LATEST_FILTER -> isLatestFilterTerm(expression, join);
            case POST_JOIN_FILTER -> isPostJoinFilterReference(expression, join, origin);
        };
        selectedTerms = isSelected ? expression : null;
        rejectedTerms = isSelected ? null : expression;
    }

    /**
     * Validates the columns of a SPLICE join's ON clause before any other check reads them: the operands of its
     * equalities and matches, then the qualified columns of the conjuncts that cannot key the join, which
     * {@link #rejectSpliceResidual} rejects once the join's inputs validate.
     */
    private void validateSpliceOn(ExpressionNode on, JoinPlan join, JoinInput slave) throws SqlException {
        validateSpliceOnAnalysis(on, join);
        final ExpressionNode residual = spliceResidual(null, on, join, slave);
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
        if (expression.isAnd()) {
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
            if (dot >= 0 && Chars.equalsIgnoreCaseNc(GenericLexer.unquote(expression.token.subSequence(0, dot)), source.getBindingAlias())) {
                final CharSequence name = expression.token.subSequence(dot + 1, expression.token.length());
                if (getColumnIndexQuiet(source.getSourceOutput(), name) < 0) {
                    throw SqlException.invalidColumn(expression.position, name);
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

    static void validateTimeSeriesTimestamps(int position, int masterTimestampId, LogicalPlan slave) throws SqlException {
        validateProvidedTimestamp(slave);
        if (masterTimestampId < 0) {
            throw SqlException.$(position, "left side of time series join has no timestamp");
        }
        if (slave.getOutput().getTimestampIndex() < 0) {
            throw SqlException.$(position, "right side of time series join has no timestamp");
        }
    }

    LogicalPlan bindJoins(QueryModel source, ExpressionNode where, @Nullable WhereConjuncts conjuncts, SqlExecutionContext executionContext)
            throws SqlException {
        return bindJoins(source, where, conjuncts, source.getJoinModels().size(), executionContext);
    }

    /**
     * Binds the first {@code sourceCount} sources of {@code source} as a join filtered by {@code where} and by the
     * {@code conjuncts} the caller adds to it, which the join places as it places the conjuncts of WHERE.
     */
    LogicalPlan bindJoins(QueryModel source, ExpressionNode where, @Nullable WhereConjuncts conjuncts, int sourceCount,
                          SqlExecutionContext executionContext) throws SqlException {
        final BindScope scope = ctx.scope();
        final boolean previous = scope.isInsideJoin;
        scope.isInsideJoin = true;
        try {
            return bindJoinSources(source, where, conjuncts, sourceCount, executionContext);
        } finally {
            scope.isInsideJoin = previous;
        }
    }

    // Hints can name aliases assigned to unnamed subqueries before join rewriting.
    void collectHintAliases(QueryModel model) {
        final BindScope scope = ctx.scope();
        if (model == null) {
            return;
        }
        if (model.getName() == null && scope.hintAliasModels.indexOf(model) < 0) {
            scope.hintAliasModels.add(model);
            final CharacterStoreEntry alias = ctx.characterStore.newEntry();
            alias.put(QueryModel.SUB_QUERY_ALIAS_PREFIX).put(scope.hintAliases.size());
            scope.hintAliases.add(alias.toImmutable());
        }
        final ObjList<QueryModel> sources = model.getJoinModels();
        for (int i = 1, n = sources.size(); i < n; i++) {
            collectHintAliases(sources.getQuick(i));
        }
        collectHintAliases(model.getNestedModel());
        collectHintAliases(model.getUnionModel());
    }

    CharSequence inputAlias(QueryModel occurrence) {
        return occurrence.getName() == null ? hintAlias(occurrence) : sourceAlias(occurrence);
    }

    private enum JoinTerms {
        CONSTANT, LATEST_FILTER, POST_JOIN_FILTER
    }
}
