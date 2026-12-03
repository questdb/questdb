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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.FunctionFactoryCache;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.TimestampOffsetFunctionFactory;
import io.questdb.griffin.engine.window.WindowContextImpl;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.HorizonJoinContext;
import io.questdb.griffin.model.QueryColumn;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.model.WindowJoinContext;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.ConstantExpression;
import io.questdb.griffin.plan.logical.DistinctPlan;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.GroupingPlan;
import io.questdb.griffin.plan.logical.HorizonJoinPlan;
import io.questdb.griffin.plan.logical.HorizonJoinSlave;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.WindowJoinPlan;
import io.questdb.griffin.plan.logical.WindowJoinStep;
import io.questdb.griffin.plan.logical.WindowPlan;
import io.questdb.std.Chars;
import io.questdb.std.GenericLexer;
import io.questdb.std.LongList;
import io.questdb.std.Mutable;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.datetime.CommonUtils;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.bind.BindContext.*;

final class TemporalJoinBinder {
    private final AggregateBinder aggregateBinder;
    private final SqlBinder binder;
    private final BindContext ctx;
    private final JoinBinder joinBinder;
    private final OrderBinder orderBinder;
    private final WindowBinder windowBinder;
    private final ObjectPool<WindowJoinConjuncts> windowJoinConjuncts = new ObjectPool<>(WindowJoinConjuncts::new, 2);

    TemporalJoinBinder(
            BindContext ctx,
            SqlBinder binder,
            OrderBinder orderBinder,
            AggregateBinder aggregateBinder,
            JoinBinder joinBinder,
            WindowBinder windowBinder
    ) {
        this.ctx = ctx;
        this.binder = binder;
        this.orderBinder = orderBinder;
        this.aggregateBinder = aggregateBinder;
        this.joinBinder = joinBinder;
        this.windowBinder = windowBinder;
    }

    private static void bindHorizonOffsets(HorizonJoinPlan plan, HorizonJoinContext horizon, int timestampType, int maxOffsets) throws SqlException {
        final TimestampDriver driver = ColumnType.getTimestampDriver(timestampType);
        final LongList offsets = plan.getOffsetValues();
        if (horizon.getMode() == HorizonJoinContext.MODE_RANGE) {
            final long from = horizonTimeValue(horizon.getRangeFrom().token, horizon.getRangeFromPosition(), driver);
            final long to = horizonTimeValue(horizon.getRangeTo().token, horizon.getRangeTo().position, driver);
            final long step = horizonTimeValue(horizon.getRangeStep().token, horizon.getRangeStepPosition(), driver);
            if (step <= 0) {
                throw SqlException.position(horizon.getRangeStepPosition()).put("STEP must be positive");
            }
            if (from > to) {
                throw SqlException.position(horizon.getRangeFromPosition()).put("FROM must be less than or equal to TO");
            }
            final long steps = Long.divideUnsigned(to - from, step);
            if (steps < 0 || steps >= maxOffsets) {
                final boolean isCountOverflow = steps < 0 || steps == Long.MAX_VALUE;
                throw SqlException.position(horizon.getRangeFromPosition()).put("RANGE generates too many offsets [count")
                        .put(isCountOverflow ? ">" : "=").put(isCountOverflow ? Long.MAX_VALUE : steps + 1)
                        .put(", max=").put(maxOffsets).put(']');
            }
            for (int i = 0, count = (int) steps + 1; i < count; i++) {
                offsets.add(from + i * step);
            }
            return;
        }
        final ObjList<ExpressionNode> list = horizon.getListOffsets();
        if (list.size() > maxOffsets) {
            throw SqlException.position(horizon.getAliasPosition()).put("LIST has too many offsets [count=").put(list.size())
                    .put(", max=").put(maxOffsets).put(']');
        }
        for (int i = 0, n = list.size(); i < n; i++) {
            final ExpressionNode offset = list.getQuick(i);
            final long value = horizonTimeValue(offset.token, offset.position, driver);
            if (i > 0 && value <= offsets.getLast()) {
                throw SqlException.position(offset.position).put("LIST offsets must be monotonically increasing");
            }
            offsets.add(value);
        }
    }

    private static ExpressionNode findSlaveReference(ExpressionNode node, CharSequence slaveAlias, OutputSchema master) {
        if (node == null || slaveAlias == null) {
            return null;
        }
        if (node.type == ExpressionNode.LITERAL) {
            final int dot = FunctionBinder.qualifierEnd(node, master);
            return dot > 0 && Chars.equalsIgnoreCase(GenericLexer.unquote(node.token.subSequence(0, dot)), slaveAlias) ? node : null;
        }
        ExpressionNode reference = null;
        for (int i = 0, n = node.operandCount(); reference == null && i < n; i++) {
            reference = findSlaveReference(node.operandAt(i), slaveAlias, master);
        }
        return reference;
    }

    /**
     * Whether a key of a HORIZON JOIN step after the one at {@code index} of {@code keys} shares its master or its
     * slave column and cannot key the step, see {@link LogicalPlans#isJoinKeyable}.
     */
    private static boolean hasLaterUnkeyableHorizonKey(ObjList<JoinKey> keys, int index, OutputSchema master, OutputSchema slave) {
        final JoinKey key = keys.getQuick(index);
        for (int i = index + 1, n = keys.size(); i < n; i++) {
            final JoinKey later = keys.getQuick(i);
            if ((later.getMasterColumnId() == key.getMasterColumnId() || later.getSlaveColumnId() == key.getSlaveColumnId())
                    && !LogicalPlans.isJoinKeyable(master, later.getMasterColumnId(), slave, later.getSlaveColumnId())) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when the node regroups, deduplicates or windows its input rows, so a timestamp offset of the
     * input does not carry through it.
     */
    private static boolean hasOwnTimestampContract(LogicalPlan input) {
        return switch (input) {
            case GroupingPlan _, DistinctPlan _, WindowPlan _ -> true;
            default -> false;
        };
    }

    private static int horizonGroupByIndex(ExpressionNode key) {
        if (key.type != ExpressionNode.CONSTANT) {
            return -1;
        }
        try {
            return Numbers.parseInt(key.token);
        } catch (NumericException e) {
            return -1;
        }
    }

    private static long horizonTimeValue(CharSequence token, int position, TimestampDriver timestampDriver) throws SqlException {
        final int unitIndex = CommonUtils.findIntervalEndIndex(token, position);
        if (unitIndex == -1) {
            return 0;
        }
        final char unit = token.charAt(unitIndex);
        final long value = CommonUtils.parseInterval(token, unitIndex, position);
        try {
            return switch (unit) {
                case 'n' -> timestampDriver.fromNanos(value);
                case 'U' -> timestampDriver.fromMicros(value);
                case 'T' -> timestampDriver.fromMillis(value);
                case 's' -> timestampDriver.fromSeconds(value);
                case 'm' -> timestampDriver.fromMinutes(Math.toIntExact(value));
                case 'h' -> timestampDriver.fromHours(Math.toIntExact(value));
                case 'd' -> timestampDriver.fromDays(Math.toIntExact(value));
                default -> throw SqlException.$(position, "unsupported HORIZON time unit [unit=").put(unit).put(']');
            };
        } catch (ArithmeticException e) {
            throw SqlException.$(position, "HORIZON time value overflow");
        }
    }

    private static boolean isHorizonGroupByMatch(ExpressionNode key, QueryColumn column) {
        return isSameIgnoringQualifier(key, column.getAst())
                || FunctionBinder.qualifierEnd(key, null) < 0 && isNameSpelling(column.getAlias(), key.token);
    }

    private static boolean isHorizonOffsetModel(QueryModel model) {
        return model.getTableNameExpr() == null && model.getNestedModel() == null
                && model.getHorizonJoinContext().getAlias() != null;
    }

    private static boolean isSameIgnoringQualifier(ExpressionNode a, ExpressionNode b) {
        if (a == null || b == null) {
            return a == b;
        }
        if (a.type != b.type) {
            return false;
        }
        if (a.type == ExpressionNode.QUERY) {
            return ExpressionNode.compareNodesExact(a, b);
        }
        if (a.type == ExpressionNode.LITERAL) {
            return Chars.equalsIgnoreCase(a.token, b.token) || Chars.equalsIgnoreCase(unqualified(a), b.token)
                    || Chars.equalsIgnoreCase(a.token, unqualified(b));
        }
        if (a.type == ExpressionNode.FUNCTION ? !Chars.equalsIgnoreCase(a.token, b.token) : !Chars.equals(a.token, b.token)) {
            return false;
        }
        final int count = a.args.size();
        if (count != b.args.size()) {
            return false;
        }
        if (count < 3) {
            return isSameIgnoringQualifier(a.lhs, b.lhs) && isSameIgnoringQualifier(a.rhs, b.rhs);
        }
        for (int i = 0; i < count; i++) {
            if (!isSameIgnoringQualifier(a.args.getQuick(i), b.args.getQuick(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when no literal of the expression names a master column or qualifies another source than the slave.
     */
    private static boolean isSlavePredicate(ExpressionNode node, OutputSchema master, CharSequence masterAlias, CharSequence slaveAlias) {
        if (node == null) {
            return true;
        }
        if (node.type == ExpressionNode.LITERAL) {
            if (FunctionBinder.findColumn(node, master, masterAlias) != -1) {
                return false;
            }
            final int dot = FunctionBinder.qualifierEnd(node, master);
            return dot < 0 || Chars.equalsIgnoreCaseNc(GenericLexer.unquote(node.token.subSequence(0, dot)), slaveAlias);
        }
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            if (!isSlavePredicate(node.operandAt(i), master, masterAlias, slaveAlias)) {
                return false;
            }
        }
        return true;
    }

    /**
     * The index of the first of the keys of a HORIZON JOIN step on the master column whose columns can key the step,
     * see {@link LogicalPlans#isJoinKeyable}, or -1 when none can.
     */
    private static int keyableHorizonKeyIndex(ObjList<JoinKey> keys, int masterColumnId, OutputSchema master, OutputSchema slave) {
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinKey key = keys.getQuick(i);
            if (key.getMasterColumnId() == masterColumnId && LogicalPlans.isJoinKeyable(master, masterColumnId, slave, key.getSlaveColumnId())) {
                return i;
            }
        }
        return -1;
    }

    private static int mergeReferencePosition(int position, int child) {
        return position == -2 || child == -2 ? -2 : position == -1 ? child : position;
    }

    private static void rejectUnknownHorizonColumn(ExpressionNode node, OutputSchema output, CharSequence horizonAlias) throws SqlException {
        if (node == null) {
            return;
        }
        if (node.type == ExpressionNode.LITERAL) {
            final int dot = FunctionBinder.qualifierEnd(node, output);
            if (dot > 0 && !node.isWildcard() && Chars.equalsIgnoreCase(GenericLexer.unquote(node.token.subSequence(0, dot)), horizonAlias)
                    && FunctionBinder.findColumn(node, output, null) < 0) {
                throw SqlException.invalidColumn(node.position, node.token);
            }
            return;
        }
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            rejectUnknownHorizonColumn(node.operandAt(i), output, horizonAlias);
        }
    }

    private static int timestampPredicatePosition(ExpressionNode node, CharSequence timestamp) {
        if (node.isAnd()) {
            final int position = timestampPredicatePosition(node.lhs, timestamp);
            return position >= 0 ? position : timestampPredicatePosition(node.rhs, timestamp);
        }
        return timestampReferencePosition(node, timestamp);
    }

    /**
     * Returns the first reference position when every literal names the timestamp, -1 when none does, -2 otherwise.
     */
    private static int timestampReferencePosition(ExpressionNode node, CharSequence timestamp) {
        if (node == null) {
            return -1;
        }
        if (node.type == ExpressionNode.LITERAL) {
            return Chars.equalsIgnoreCase(node.token, timestamp) ? node.position : -2;
        }
        int position = mergeReferencePosition(-1, timestampReferencePosition(node.lhs, timestamp));
        position = mergeReferencePosition(position, timestampReferencePosition(node.rhs, timestamp));
        for (int i = node.args.size() - 1; i >= 0; i--) {
            position = mergeReferencePosition(position, timestampReferencePosition(node.args.getQuick(i), timestamp));
        }
        return position;
    }

    private static void validateWindowJoinStep(WindowJoinStep step, OutputSchema master) throws SqlException {
        JoinBinder.validateTimeSeriesTimestamps(step.getPosition(), master.getTimestampColumnId(), step.getSlave());
        final int timestampType = master.getColumnType(master.getTimestampIndex());
        long lo = step.getLo();
        long hi = step.getHi();
        if (step.getLoExpression() == null && step.getLoTimeUnit() != 0) {
            lo = WindowContextImpl.toTimestampUnits(timestampType, lo, step.getLoTimeUnit(), step.getLoPosition(), "start");
        }
        if (step.getHiExpression() == null && step.getHiTimeUnit() != 0) {
            hi = WindowContextImpl.toTimestampUnits(timestampType, hi, step.getHiTimeUnit(), step.getHiPosition(), "end");
        }
        if (!step.isDynamic() && hi < lo * -1) {
            throw SqlException.position(Math.max(step.getHiPosition(), step.getLoPosition())).put("WINDOW join hi value cannot be less than lo value");
        }
    }

    private static void validateWindowJoinWhere(ExpressionNode where, ObjList<QueryModel> sources, int first, OutputSchema master) throws SqlException {
        for (int i = first, n = sources.size(); i < n; i++) {
            final ExpressionNode reference = findSlaveReference(where, sourceAlias(sources.getQuick(i)), master);
            if (reference != null) {
                throw SqlException.invalidColumn(reference.position, reference.token);
            }
        }
    }

    private static boolean holdsColumn(ExpressionNode column, OutputSchema schema, CharSequence alias) throws SqlException {
        final int index = FunctionBinder.findColumn(column, schema, alias);
        if (index == OutputSchema.COLUMN_AMBIGUOUS) {
            throw SqlException.ambiguousColumn(column.position, column.token);
        }
        return index >= 0;
    }

    /**
     * The step of the slave that holds the column, or -1 when {@code master}, the master of the join, which
     * {@code masterAlias} names, holds it or no model does. Rejects a name that more than one model of the join holds.
     */
    private static int windowJoinColumnStep(ExpressionNode column, OutputSchema master, CharSequence masterAlias, WindowJoinPlan plan)
            throws SqlException {
        boolean isHeld = holdsColumn(column, master, masterAlias);
        int step = -1;
        for (int s = 0, n = plan.getSteps().size(); s < n; s++) {
            final WindowJoinStep candidate = plan.getSteps().getQuick(s);
            if (holdsColumn(column, candidate.getSlave().getOutput(), candidate.getSlaveAlias())) {
                if (isHeld) {
                    throw SqlException.ambiguousColumn(column.position, column.token);
                }
                isHeld = true;
                step = s;
            }
        }
        return step;
    }

    static CharSequence windowJoinAggregateName(ExpressionNode node, QueryModel model) {
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            final QueryColumn column = model.getColumns().getQuick(i);
            if (column.getAst() == node) {
                return column.getName();
            }
        }
        return node.token;
    }

    /**
     * Binds the equality keys of the ON clause into the step and returns the conjunction of its conjuncts that read
     * only the slave or no column at all, which filter the slave, and of the equalities of slave columns the step
     * filters on instead of keying them, see {@link LogicalPlans#filteredKeyIndex}; rejects any other conjunct.
     */
    private ExpressionNode bindHorizonKeys(ExpressionNode criteria, ExpressionNode slaveFilter, HorizonJoinSlave step, OutputSchema master,
                                           CharSequence masterAlias, OutputSchema slave, CharSequence slaveAlias) throws SqlException {
        if (criteria == null) {
            return slaveFilter;
        }
        if (criteria.isAnd()) {
            slaveFilter = bindHorizonKeys(criteria.lhs, slaveFilter, step, master, masterAlias, slave, slaveAlias);
            return bindHorizonKeys(criteria.rhs, slaveFilter, step, master, masterAlias, slave, slaveAlias);
        }
        if (isSlavePredicate(criteria, master, masterAlias, slaveAlias)) {
            return ctx.combinePredicates(slaveFilter, criteria);
        }
        if (criteria.paramCount == 2 && Chars.equals(criteria.token, '=')
                && criteria.lhs.type == ExpressionNode.LITERAL && criteria.rhs.type == ExpressionNode.LITERAL) {
            final boolean isMasterLeft = FunctionBinder.findColumn(criteria.lhs, master, masterAlias) >= 0;
            final ExpressionNode masterNode = isMasterLeft ? criteria.lhs : criteria.rhs;
            final ExpressionNode slaveNode = isMasterLeft ? criteria.rhs : criteria.lhs;
            final int masterIndex = FunctionBinder.findColumn(masterNode, master, masterAlias);
            final int slaveIndex = FunctionBinder.findColumn(slaveNode, slave, slaveAlias);
            if (masterIndex >= 0 && slaveIndex >= 0) {
                final int masterId = master.getColumnId(masterIndex);
                final int slaveId = slave.getColumnId(slaveIndex);
                final int keyIndex = LogicalPlans.filteredKeyIndex(step.getKeys(), masterId, slaveId, slave);
                if (keyIndex > -1) {
                    final ExpressionNode keyNode = slaveKeyColumn(step.getKeys().getQuick(keyIndex), slave, slaveAlias);
                    return ctx.combinePredicates(slaveFilter, ctx.binaryNode(ExpressionNode.OPERATION, "=", 0, keyNode, slaveNode,
                            criteria.position));
                }
                step.addKey(masterId, slaveId, slaveNode.position);
                return slaveFilter;
            }
        }
        throw SqlException.$(criteria.position, "unsupported HORIZON join expression [expr='").put(criteria).put("']");
    }

    private void bindWindowJoinBound(
            WindowJoinBoundSetter setter,
            int kind,
            int kindPosition,
            int positiveKind,
            ExpressionNode expression,
            char timeUnit,
            int position,
            OutputSchema master,
            CharSequence slaveAlias,
            SqlExecutionContext executionContext
    ) throws SqlException {
        if (kind == WindowJoinContext.CURRENT) {
            setter.set(0, null, 0, (char) 0, kindPosition);
            return;
        }
        final long value = windowJoinBoundValue(expression, executionContext);
        if (value == -1) {
            setter.set(0, windowJoinBoundExpression(expression, master, slaveAlias, executionContext), kind == positiveKind ? 1 : -1, timeUnit, position);
            return;
        }
        final long bound = kind == positiveKind ? value : value == Long.MAX_VALUE ? Long.MIN_VALUE : -value;
        if (bound == Long.MIN_VALUE || bound == Long.MAX_VALUE) {
            throw SqlException.position(kindPosition).put("unbounded preceding/following is not supported in WINDOW joins");
        }
        setter.set(bound, null, 0, timeUnit, position);
    }

    /**
     * Binds the ON clause of the WINDOW JOIN step against its scope. A column of the ON (column, ...) shorthand
     * resolves in the master and in the slave apart, each under its alias, and its equality binds on the two column
     * ids: the columns of a master without an alias have no qualifier that tells them from the slave's.
     */
    private BoundExpression bindWindowJoinCriteria(QueryModel occurrence, WindowJoinStep step, OutputSchema scope, CharSequence masterAlias,
                                                   SqlExecutionContext executionContext) throws SqlException {
        final ExpressionNode criteria = occurrence.getJoinCriteria();
        BoundExpression filter = null;
        if (criteria != null) {
            filter = ctx.functionBinder.bind(criteria, scope, null, executionContext);
            if (filter.getDataType() != ColumnType.BOOLEAN) {
                throw SqlException.$(criteria.position, "boolean expression expected");
            }
        }
        final OutputSchema master = step.getMasterScope();
        final OutputSchema slave = step.getSlave().getOutput();
        final ObjList<ExpressionNode> shorthand = occurrence.getJoinColumns();
        for (int i = 0, n = shorthand.size(); i < n; i++) {
            final ExpressionNode column = shorthand.getQuick(i);
            final ExpressionNode masterColumn = ctx.bindingExpressions.next().ofColumn(ctx.qualifiedJoinName(masterAlias, column.token), column.position);
            final ExpressionNode slaveColumn = ctx.bindingExpressions.next().ofColumn(ctx.qualifiedJoinName(step.getSlaveAlias(), column.token), column.position);
            final int masterId = master.getColumnId(ctx.bindColumnIndex(masterColumn, master, masterAlias));
            final int slaveId = slave.getColumnId(ctx.bindColumnIndex(slaveColumn, slave, step.getSlaveAlias()));
            final BoundExpression equality = ctx.functionBinder.bindCall("=", column.position,
                    ctx.planNodes.columns.next().of(masterId, scope.getColumnType(scope.getColumnIndexById(masterId)), column.position),
                    ctx.planNodes.columns.next().of(slaveId, scope.getColumnType(scope.getColumnIndexById(slaveId)), column.position),
                    scope, executionContext);
            filter = filter == null ? equality : ctx.expressionRewriter.combineConjunction(filter, equality, column.position);
        }
        return filter;
    }

    /**
     * Binds the sources of the WINDOW JOIN from {@code first} on, its slaves, as the steps of {@code plan}.
     */
    private void bindWindowJoinSlaves(WindowJoinPlan plan, ObjList<QueryModel> sources, int first, CharSequence masterAlias,
                                      SqlExecutionContext executionContext) throws SqlException {
        for (int i = first, n = sources.size(); i < n; i++) {
            final QueryModel occurrence = sources.getQuick(i);
            final LogicalPlan slave = binder.bindSource(occurrence, executionContext);
            final WindowJoinStep step = ctx.planNodes.windowJoinSteps.next().of(slave, masterAlias, joinBinder.inputAlias(occurrence),
                    occurrence.getWindowJoinContext().isIncludePrevailing(), occurrence.getJoinKeywordPosition());
            step.setTableSource(occurrence.getNestedModel() == null && occurrence.getTableNameExpr() != null
                    && occurrence.getTableNameExpr().type == ExpressionNode.LITERAL);
            plan.getSteps().add(step);
        }
    }

    private void bindWindowJoinBounds(WindowJoinStep step, WindowJoinContext syntax, OutputSchema master,
                                      SqlExecutionContext executionContext) throws SqlException {
        bindWindowJoinBound(step::setLo, syntax.getLoKind(), syntax.getLoKindPos(), WindowJoinContext.PRECEDING, syntax.getLoExpr(),
                syntax.getLoExprTimeUnit(), syntax.getLoExprPos(), master, step.getSlaveAlias(), executionContext);
        bindWindowJoinBound(step::setHi, syntax.getHiKind(), syntax.getHiKindPos(), WindowJoinContext.FOLLOWING, syntax.getHiExpr(),
                syntax.getHiExprTimeUnit(), syntax.getHiExprPos(), master, step.getSlaveAlias(), executionContext);
    }

    /**
     * Turns each key of the step whose columns cannot key it, see {@link LogicalPlans#isJoinKeyable}, while those of a
     * key on the same master column can, into a filter of the slave on the equality of the two slave columns, and
     * returns the conjunction of {@code slaveFilter} and those equalities. Other such keys stay, and binding rejects
     * them.
     */
    private ExpressionNode filterUnkeyableHorizonKeys(HorizonJoinSlave step, ExpressionNode slaveFilter, OutputSchema master,
                                                      OutputSchema slave, CharSequence slaveAlias) {
        final ObjList<JoinKey> keys = step.getKeys();
        for (int i = 0; i < keys.size(); ) {
            final JoinKey key = keys.getQuick(i);
            final int keyIndex = LogicalPlans.isJoinKeyable(master, key.getMasterColumnId(), slave, key.getSlaveColumnId())
                    ? -1 : keyableHorizonKeyIndex(keys, key.getMasterColumnId(), master, slave);
            if (keyIndex < 0) {
                i++;
                continue;
            }
            final ExpressionNode keyableNode = slaveKeyColumn(keys.getQuick(keyIndex), slave, slaveAlias);
            final ExpressionNode keyNode = slaveKeyColumn(key, slave, slaveAlias);
            slaveFilter = ctx.combinePredicates(slaveFilter, ctx.binaryNode(ExpressionNode.OPERATION, "=", 0, keyableNode, keyNode, key.getPosition()));
            keys.remove(i);
        }
        return slaveFilter;
    }

    private int firstUnresolvableReference(ExpressionNode node, OutputSchema scope, CharSequence alias) {
        if (node == null || node.queryModel != null) {
            return Integer.MAX_VALUE;
        }
        if (node.type == ExpressionNode.LITERAL) {
            return FunctionBinder.findColumn(node, scope, alias) == -1 && !ctx.functionBinder.isOuterScopeColumn(node)
                    ? node.position : Integer.MAX_VALUE;
        }
        int position = Integer.MAX_VALUE;
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            position = Math.min(position, firstUnresolvableReference(node.operandAt(i), scope, alias));
        }
        return position;
    }

    /**
     * Rejects a WHERE clause of a HORIZON JOIN that reads a column no input of the join has, or one that several inputs
     * have, as any WHERE clause does, then one that reads a right-hand side or horizon column, at the position of the
     * leftmost column outside the master, {@code outsidePosition}.
     */
    private void rejectHorizonWhere(ExpressionNode where, OutputSchema output, int outsidePosition) throws SqlException {
        resolveHorizonWhere(where, output);
        if (outsidePosition != Integer.MAX_VALUE) {
            throw SqlException.position(outsidePosition).put("WHERE clause of HORIZON JOIN can only reference left-hand side columns");
        }
    }

    private void resolveHorizonWhere(ExpressionNode node, OutputSchema output) throws SqlException {
        if (node == null || node.queryModel != null) {
            return;
        }
        if (node.type == ExpressionNode.LITERAL) {
            if (!ctx.functionBinder.isOuterColumn(node, output, null)) {
                FunctionBinder.resolveColumn(node, output, null);
            }
            return;
        }
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            resolveHorizonWhere(node.operandAt(i), output);
        }
    }

    /**
     * Rejects a read of a slave column by each of the {@code conjuncts}, if any, a caller adds to the WHERE of a WINDOW
     * JOIN over {@code master}, see {@link #rejectWindowJoinReads(ExpressionNode, OutputSchema, CharSequence, WindowJoinPlan)}.
     */
    private void rejectWindowJoinConjunctReads(@Nullable WhereConjuncts conjuncts, OutputSchema master, CharSequence masterAlias, WindowJoinPlan plan)
            throws SqlException {
        for (int i = 0, n = conjuncts == null ? 0 : conjuncts.getConjunctCount(); i < n; i++) {
            rejectWindowJoinReads(conjuncts.getConjunctColumns(i), master, masterAlias, plan);
        }
    }

    /**
     * Rejects a window function anywhere in a SELECT or ORDER BY expression of a WINDOW or HORIZON JOIN query, at the
     * position of the leftmost one.
     */
    private void rejectWindows(QueryModel model, QueryModel source, String message) throws SqlException {
        final ObjList<QueryColumn> selected = model.getColumns();
        for (int i = 0, n = selected.size(); i < n; i++) {
            final QueryColumn column = selected.getQuick(i);
            final int position = column.isWindowExpression() ? column.getAst().position : windowBinder.findWindowPosition(column.getAst());
            if (position >= 0) {
                throw SqlException.$(position, message);
            }
        }
        final ObjList<ExpressionNode> orderBy = source.getOrderBy();
        for (int i = 0, n = orderBy.size(); i < n; i++) {
            final int position = windowBinder.findWindowPosition(orderBy.getQuick(i));
            if (position >= 0) {
                throw SqlException.$(position, message);
            }
        }
    }

    /**
     * The reference to the slave column of the key of a HORIZON JOIN step, qualified by the slave's alias, at the
     * key's position.
     */
    private ExpressionNode slaveKeyColumn(JoinKey key, OutputSchema slave, CharSequence slaveAlias) {
        return ctx.bindingExpressions.next().ofColumn(
                ctx.qualifiedJoinName(slaveAlias, slave.getColumnName(slave.getColumnIndexById(key.getSlaveColumnId()))), key.getPosition());
    }

    private void validateHorizonGroupBy(ObjList<QueryColumn> selected, ObjList<ExpressionNode> groupBy) throws SqlException {
        for (int i = 0, n = groupBy.size(); i < n; i++) {
            final ExpressionNode key = groupBy.getQuick(i);
            final int index = horizonGroupByIndex(key);
            if (index > 0) {
                if (index > selected.size()) {
                    throw SqlException.$(key.position, "GROUP BY position ").put(index).put(" is not in select list");
                }
                if (ctx.isAggregate(selected.getQuick(index - 1).getAst())) {
                    throw SqlException.$(key.position, "HORIZON JOIN GROUP BY cannot reference aggregate column at position ").put(index);
                }
                continue;
            }
            boolean isFound = false;
            for (int k = 0, m = selected.size(); k < m && !isFound; k++) {
                final QueryColumn column = selected.getQuick(k);
                isFound = !ctx.isAggregate(column.getAst()) && isHorizonGroupByMatch(key, column);
            }
            if (!isFound) {
                throw SqlException.$(key.position, "HORIZON JOIN GROUP BY column must match a non-aggregate SELECT column");
            }
        }
        for (int i = 0, n = selected.size(); i < n; i++) {
            final QueryColumn column = selected.getQuick(i);
            if (ctx.hasAggregate(column.getAst())) {
                continue;
            }
            boolean isCovered = false;
            for (int k = 0, m = groupBy.size(); k < m && !isCovered; k++) {
                final ExpressionNode key = groupBy.getQuick(k);
                isCovered = horizonGroupByIndex(key) == i + 1 || isHorizonGroupByMatch(key, column);
            }
            if (!isCovered) {
                throw SqlException.$(column.getAst().position, "non-aggregate column must be included in HORIZON JOIN GROUP BY clause");
            }
        }
    }

    private BoundExpression windowJoinBoundExpression(ExpressionNode expression, OutputSchema master, CharSequence slaveAlias,
                                                      SqlExecutionContext executionContext) throws SqlException {
        final ExpressionNode reference = findSlaveReference(expression, slaveAlias, master);
        if (reference != null) {
            throw SqlException.$(reference.position, "RANGE BETWEEN expression must not reference right table columns");
        }
        return ctx.functionBinder.bind(expression, master, null, executionContext);
    }

    private long windowJoinBoundValue(ExpressionNode expression, SqlExecutionContext executionContext) throws SqlException {
        if (expression == null) {
            return Long.MAX_VALUE;
        }
        if (hasColumnReference(expression)) {
            return -1;
        }
        final BoundExpression bound = ctx.functionBinder.bind(expression, ctx.emptySchema, null, executionContext);
        return bound instanceof ConstantExpression ? windowBinder.constantBoundValue(bound, expression.position) : -1;
    }

    private int windowJoinReferencedStep(ExpressionNode node, WindowJoinPlan plan, int step, int position) throws SqlException {
        if (node == null) {
            return step;
        }
        if (node.type == ExpressionNode.LITERAL) {
            final int columnStep = windowJoinColumnStep(node, plan.inputAt(0).getOutput(), plan.getSteps().getQuick(0).getMasterAlias(), plan);
            if (columnStep < 0) {
                return step;
            }
            if (step >= 0 && step != columnStep) {
                throw SqlException.$(position, "WINDOW join aggregate function cannot reference columns from multiple models");
            }
            return columnStep;
        }
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            step = windowJoinReferencedStep(node.operandAt(i), plan, step, position);
        }
        return step;
    }

    /**
     * The step of the WINDOW JOIN whose window the aggregate call reads: the step of the slave columns it reads, the
     * first step when it reads none.
     */
    int windowJoinStepOf(ExpressionNode node, WindowJoinPlan plan) throws SqlException {
        return Math.max(windowJoinReferencedStep(node, plan, -1, node.position), 0);
    }

    /**
     * The scope the aggregates of step {@code step} of the WINDOW JOIN bind over: the output of the join so far, the
     * aggregates of the earlier steps included, then the columns of the step's slave. A PIVOT that adds the aggregates
     * of each step in turn, see {@link #addWindowJoinAggregate}, opens the step's scope this way first.
     */
    OutputSchema windowJoinStepScope(WindowJoinPlan plan, int step) {
        final WindowJoinStep target = plan.getSteps().getQuick(step);
        target.getMasterScope().copyFrom(plan.getOutput());
        final OutputSchema scope = target.getScope();
        scope.copyFrom(plan.getOutput());
        scope.addColumnsFrom(target.getSlave().getOutput(), target.getSlaveAlias());
        return scope;
    }

    /**
     * A constant timestamp offset, see {@link TimestampOffsetFunctionFactory}, over the designated timestamp keeps its
     * order when its unit adds a fixed duration, so it designates the projection when the timestamp itself is not
     * selected.
     */
    static void designateTimestampOffset(ProjectPlan project) {
        final OutputSchema output = project.getOutput();
        final LogicalPlan input = project.getChild();
        final int timestampId = input.getOutput().getTimestampColumnId();
        if (output.getTimestampIndex() >= 0 || timestampId < 0 || hasOwnTimestampContract(input)) {
            return;
        }
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            if (project.getExpressions().getQuick(i) instanceof ColumnExpression column && column.isDirectReference()
                    && column.getColumnId() == timestampId) {
                return;
            }
        }
        for (int i = 0, n = project.getExpressions().size(); i < n; i++) {
            final BoundExpression expression = project.getExpressions().getQuick(i);
            final TimestampOffsetFunctionFactory offset = TimestampOffsetFunctionFactory.of(expression);
            if (offset != null && expression instanceof FunctionExpression call
                    && LogicalPlans.isFixedDurationDateaddUnit(call.argumentAt(offset.getOffsetUnitIndex()))
                    && call.argumentAt(offset.getOffsetStrideIndex()) instanceof ConstantExpression stride && stride.isLiteral()
                    && (ColumnType.tagOf(stride.getDataType()) == ColumnType.INT || ColumnType.tagOf(stride.getDataType()) == ColumnType.LONG
                    || ColumnType.tagOf(stride.getDataType()) == ColumnType.SHORT || ColumnType.tagOf(stride.getDataType()) == ColumnType.BYTE)
                    && call.argumentAt(offset.getOffsetTimestampIndex()) instanceof ColumnExpression column && column.getColumnId() == timestampId
                    && ColumnType.isTimestamp(output.getColumnType(i))) {
                output.setTimestampIndex(i);
                return;
            }
        }
    }

    /**
     * The index of the block's first join model of the join type, or -1 when it has none.
     */
    static int joinIndex(QueryModel source, int joinType) {
        for (int i = 1, n = source.getJoinModels().size(); i < n; i++) {
            if (source.getJoinModels().getQuick(i).getJoinType() == joinType) {
                return i;
            }
        }
        return -1;
    }

    /**
     * The first constant timestamp offset over the designated timestamp, see {@link TimestampOffsetFunctionFactory},
     * inverts its stride for interval pushdown, so the inverse must fit the INT stride. A projected plain timestamp
     * takes precedence.
     */
    static void validateTimestampOffset(QueryModel model, LogicalPlan input, CharSequence alias, FunctionFactoryCache functions) throws SqlException {
        final OutputSchema output = input.getOutput();
        final int timestampIndex = output.getTimestampIndex();
        if (timestampIndex < 0 || hasOwnTimestampContract(input)) {
            return;
        }
        final ObjList<QueryColumn> columns = model.getColumns();
        for (int i = 0, n = columns.size(); i < n; i++) {
            final ExpressionNode ast = columns.getQuick(i).getAst();
            if (ast.type == ExpressionNode.LITERAL && FunctionBinder.findColumn(ast, output, alias) == timestampIndex) {
                return;
            }
        }
        for (int i = 0, n = columns.size(); i < n; i++) {
            final ExpressionNode ast = columns.getQuick(i).getAst();
            final TimestampOffsetFunctionFactory offset = TimestampOffsetFunctionFactory.of(functions, ast);
            if (offset == null || TimestampOffsetFunctionFactory.argument(ast, offset.getOffsetUnitIndex()).type != ExpressionNode.CONSTANT
                    || TimestampOffsetFunctionFactory.argument(ast, offset.getOffsetTimestampIndex()).type != ExpressionNode.LITERAL
                    || FunctionBinder.findColumn(TimestampOffsetFunctionFactory.argument(ast, offset.getOffsetTimestampIndex()), output, alias) != timestampIndex) {
                continue;
            }
            final ExpressionNode stride = TimestampOffsetFunctionFactory.argument(ast, offset.getOffsetStrideIndex());
            final boolean isNegated = stride.type == ExpressionNode.OPERATION && stride.paramCount == 1
                    && Chars.equals(stride.token, '-') && stride.rhs != null && stride.rhs.type == ExpressionNode.CONSTANT;
            if (stride.type != ExpressionNode.CONSTANT && !isNegated) {
                continue;
            }
            final long value;
            try {
                value = Numbers.parseLong(isNegated ? stride.rhs.token : stride.token);
            } catch (NumericException e) {
                continue;
            }
            final CharSequence unit = TimestampOffsetFunctionFactory.argument(ast, offset.getOffsetUnitIndex()).token;
            final int unitLength = unit.length();
            final long inverse = isNegated ? value : -value;
            if ((unitLength == 1 || unitLength == 3 && unit.charAt(0) == '\'' && unit.charAt(2) == '\'')
                    && (inverse < Integer.MIN_VALUE || inverse > Integer.MAX_VALUE)) {
                throw SqlException.position(stride.position).put("timestamp offset value ").put(inverse)
                        .put(" exceeds maximum allowed range for dateadd function (must be between ")
                        .put(Integer.MIN_VALUE).put(" and ").put(Integer.MAX_VALUE).put(')');
            }
            return;
        }
    }

    /**
     * Reports an invalid unit of a timestamp designated by a timestamp offset, see
     * {@link TimestampOffsetFunctionFactory}, at the WHERE clause's reference to that timestamp, before the projection
     * compiles, because the predicate binds below the projection.
     */
    static void validateTimestampOffsetUnit(QueryModel source, FunctionFactoryCache functions) throws SqlException {
        final ExpressionNode timestamp = source.getTimestamp();
        if (timestamp == null || source.getWhereClause() == null) {
            return;
        }
        final QueryColumn column = source.getNestedModel().getAliasToColumnMap().get(timestamp.token);
        final ExpressionNode ast = column == null ? null : column.getAst();
        final TimestampOffsetFunctionFactory offset = TimestampOffsetFunctionFactory.of(functions, ast);
        if (offset == null || TimestampOffsetFunctionFactory.argument(ast, offset.getOffsetTimestampIndex()).type != ExpressionNode.LITERAL
                || TimestampOffsetFunctionFactory.argument(ast, offset.getOffsetUnitIndex()).type != ExpressionNode.CONSTANT) {
            return;
        }
        final CharSequence unit = TimestampOffsetFunctionFactory.argument(ast, offset.getOffsetUnitIndex()).token;
        final char period = unit.length() == 1 ? unit.charAt(0)
                : unit.length() == 3 && unit.charAt(0) == '\'' && unit.charAt(2) == '\'' ? unit.charAt(1) : 0;
        if (period == 0 || ColumnType.getTimestampDriver(ColumnType.TIMESTAMP_MICRO).getAddMethod(period) != null) {
            return;
        }
        final int position = timestampPredicatePosition(source.getWhereClause(), timestamp.token);
        if (position >= 0) {
            throw SqlException.$(position, "invalid time period [unit=").put(period).put(']');
        }
    }

    /**
     * Binds the HORIZON JOIN of {@code source}, whose master {@code where} and the {@code conjuncts} the caller adds to
     * it filter.
     */
    LogicalPlan bindHorizonJoin(QueryModel model, QueryModel source, ExpressionNode where, @Nullable WhereConjuncts conjuncts,
                                SqlExecutionContext executionContext) throws SqlException {
        final ObjList<QueryModel> sources = source.getJoinModels();
        final QueryModel last = sources.getLast();
        final int sourceCount = sources.size();
        if (source.getSampleBy() != null) {
            throw SqlException.$(source.getSampleBy().position, "SAMPLE BY cannot be used with HORIZON JOIN");
        }
        final QueryModel groupingBlock = groupingBlock(model, source);
        if (groupingBlock.hasGroupingSets()) {
            throw SqlException.$(groupingBlock.getGroupByPosition(), "ROLLUP, CUBE and GROUPING SETS are not supported with HORIZON JOIN");
        }
        rejectWindows(model, source, "WINDOW functions are not allowed in HORIZON JOIN queries");
        final ObjList<QueryColumn> selected = model.getColumns();
        final ObjList<ExpressionNode> groupBy = groupingBlock.getGroupBy();
        if (groupBy.size() > 0) {
            validateHorizonGroupBy(selected, groupBy);
        }
        int offsetIndex = -1;
        for (int i = 1; i < sourceCount && offsetIndex < 0; i++) {
            if (isHorizonOffsetModel(sources.getQuick(i))) {
                offsetIndex = i;
            }
        }
        if (offsetIndex < 0) {
            throw SqlException.position(sources.getQuick(1).getJoinKeywordPosition()).put("HORIZON JOIN requires offset configuration (RANGE or LIST)");
        }
        for (int i = offsetIndex + 2; i < sourceCount; i++) {
            if (!isHorizonOffsetModel(sources.getQuick(i))) {
                throw SqlException.position(sources.getQuick(i).getJoinKeywordPosition()).put("RANGE or LIST must only appear on the last HORIZON JOIN");
            }
        }
        final HorizonJoinContext horizon = sources.getQuick(offsetIndex).getHorizonJoinContext();
        final QueryModel masterModel = sources.getQuick(0);
        final CharSequence masterAlias = sourceAlias(masterModel);
        LogicalPlan master = binder.bindSource(masterModel, executionContext);
        // A clause or conjunct that reads beyond the master fails once every input's columns are known, see below.
        final int whereOutsidePosition = where == null ? Integer.MAX_VALUE : firstUnresolvableReference(where, master.getOutput(), masterAlias);
        if (whereOutsidePosition == Integer.MAX_VALUE) {
            int conjunctsOutsidePosition = Integer.MAX_VALUE;
            for (int i = 0, n = conjuncts == null ? 0 : conjuncts.getConjunctCount(); i < n; i++) {
                conjunctsOutsidePosition = Math.min(conjunctsOutsidePosition,
                        firstUnresolvableReference(conjuncts.getConjunctColumns(i), master.getOutput(), masterAlias));
            }
            final BoundExpression masterConjuncts = conjunctsOutsidePosition == Integer.MAX_VALUE
                    ? binder.bindWhereConjuncts(conjuncts, master.getOutput(), masterAlias, executionContext) : null;
            if (binder.isLatestOverLeadingInput(source)) {
                master = binder.bindLatestBy(master, where, masterConjuncts, source, executionContext);
            } else if (where != null || masterConjuncts != null) {
                final BoundExpression predicate = ctx.expressionRewriter.combineConjunction(masterConjuncts,
                        where == null ? null : binder.bindPredicate(where, master, masterModel, executionContext), where == null ? 0 : where.position);
                master = ctx.planNodes.filters.next().of(master, predicate, predicate.getPosition());
            }
        }
        final OutputSchema masterOutput = master.getOutput();
        // A master ordered by a key that is not a timestamp binds by the timestamp beneath that order, see JoinBinder.
        final int masterTimestampIndex = masterOutput.getTimestampIndex() < 0
                ? masterOutput.getColumnIndexById(LogicalPlans.unorderedTimestampColumnId(master)) : masterOutput.getTimestampIndex();
        if (masterTimestampIndex < 0) {
            final QueryModel first = sources.getQuick(offsetIndex == 1 ? 2 : 1);
            throw SqlException.$(first.getJoinKeywordPosition(), "left side of time series join has no timestamp");
        }
        final CharSequence horizonAlias = GenericLexer.unquote(horizon.getAlias().token);
        final HorizonJoinPlan plan = ctx.planNodes.horizonJoinPlans.next().of(master, masterAlias, horizonAlias, last.getJoinKeywordPosition());
        if (horizon.getMode() == HorizonJoinContext.MODE_RANGE) {
            plan.getOffsets().add(horizon.getRangeFrom().token);
            plan.getOffsets().add(horizon.getRangeTo().token);
            plan.getOffsets().add(horizon.getRangeStep().token);
        } else {
            for (int i = 0, n = horizon.getListOffsets().size(); i < n; i++) {
                plan.getOffsets().add(horizon.getListOffsets().getQuick(i).token);
            }
        }
        final OutputSchema output = plan.getOutput();
        output.addColumnsFrom(masterOutput, masterAlias);
        output.setTimestampIndex(masterOutput.getTimestampIndex());
        output.add(ctx.planNodes.nextColumnId(), "offset", ColumnType.LONG, null, true, horizonAlias);
        output.add(ctx.planNodes.nextColumnId(), "timestamp", masterOutput.getColumnType(masterTimestampIndex), null, true, horizonAlias);
        for (int i = 0, n = selected.size(); i < n; i++) {
            rejectUnknownHorizonColumn(selected.getQuick(i).getAst(), output, horizonAlias);
        }
        for (int i = 1; i < sourceCount; i++) {
            if (i == offsetIndex) {
                continue;
            }
            final QueryModel occurrence = sources.getQuick(i);
            final CharSequence slaveAlias = sourceAlias(occurrence);
            final LogicalPlan slave = binder.bindSource(occurrence, executionContext);
            final HorizonJoinSlave step = ctx.planNodes.horizonJoinSlaves.next().of(slave, slaveAlias, occurrence.getJoinKeywordPosition());
            step.setTableSource(occurrence.getNestedModel() == null && occurrence.getTableNameExpr() != null
                    && occurrence.getTableNameExpr().type == ExpressionNode.LITERAL);
            plan.getSlaves().add(step);
            final OutputSchema slaveOutput = slave.getOutput();
            JoinBinder.validateTimeSeriesTimestamps(step.getPosition(), masterOutput.getColumnId(masterTimestampIndex), slave);
            output.addColumnsFrom(slaveOutput, slaveAlias);
            final ExpressionNode slaveFilter = filterUnkeyableHorizonKeys(step, bindHorizonKeys(occurrence.getJoinCriteria(), null, step,
                    masterOutput, masterAlias, slaveOutput, slaveAlias), masterOutput, slaveOutput, slaveAlias);
            if (slaveFilter != null) {
                final BoundExpression predicate = binder.bindPredicate(slaveFilter, slave, occurrence, executionContext);
                if (LogicalPlans.constantTruth(predicate) != 1) {
                    plan.replaceInput(plan.getSlaves().size(), ctx.planNodes.filters.next().of(slave, predicate, predicate.getPosition()));
                }
            }
            final ObjList<ExpressionNode> shorthand = occurrence.getJoinColumns();
            for (int k = 0, m = shorthand.size(); k < m; k++) {
                final ExpressionNode column = shorthand.getQuick(k);
                step.addKey(masterOutput.getColumnId(ctx.bindColumnIndex(column, masterOutput, masterAlias)),
                        slaveOutput.getColumnId(ctx.bindColumnIndex(column, slaveOutput, slaveAlias)), column.position);
            }
        }
        if (where != null) {
            rejectHorizonWhere(where, output, whereOutsidePosition);
        }
        for (int i = 0, n = conjuncts == null ? 0 : conjuncts.getConjunctCount(); i < n; i++) {
            final ExpressionNode columns = conjuncts.getConjunctColumns(i);
            resolveHorizonWhere(columns, output);
            final int outsidePosition = firstUnresolvableReference(columns, masterOutput, masterAlias);
            if (outsidePosition != Integer.MAX_VALUE) {
                throw SqlException.position(outsidePosition).put(conjuncts.getConjunctOrigin())
                        .put(" of HORIZON JOIN can only reference left-hand side columns");
            }
        }
        bindHorizonOffsets(plan, horizon, masterOutput.getColumnType(masterTimestampIndex),
                executionContext.getCairoEngine().getConfiguration().getSqlHorizonJoinMaxOffsets());
        for (int s = 0, m = plan.getSlaves().size(); s < m; s++) {
            final HorizonJoinSlave step = plan.getSlaves().getQuick(s);
            final OutputSchema slaveOutput = step.getInput().getOutput();
            final ObjList<JoinKey> keys = step.getKeys();
            for (int i = 0, n = keys.size(); i < n; i++) {
                final JoinKey key = keys.getQuick(i);
                if (!LogicalPlans.isJoinKeyable(masterOutput, key.getMasterColumnId(), slaveOutput, key.getSlaveColumnId())
                        && !hasLaterUnkeyableHorizonKey(keys, i, masterOutput, slaveOutput)) {
                    throw SqlException.$(key.getPosition(), "join column type mismatch");
                }
            }
        }
        return plan;
    }

    static boolean isExactHorizonColumn(ExpressionNode expression, OutputSchema output, int index) {
        final CharSequence qualifier = output.getColumnQualifier(index);
        final CharSequence name = output.getColumnName(index);
        final CharSequence token = expression.token;
        final int dot = FunctionBinder.qualifierEnd(expression, output);
        return qualifier == null ? Chars.equals(token, name)
                : dot >= 0 && Chars.equals(qualifier, token, 0, dot) && Chars.equals(name, token, dot + 1, token.length());
    }

    /**
     * SQL places the offset source immediately before the last slave. The runtime layout always
     * places it after the master, so wildcard expansion maps source order onto that layout.
     */
    static int horizonWildcardIndex(HorizonJoinPlan horizon, int index) {
        final int masterCount = horizon.getMaster().getOutput().getColumnCount();
        int precedingSlaveCount = 0;
        for (int i = 0, n = horizon.getSlaves().size() - 1; i < n; i++) {
            precedingSlaveCount += horizon.getSlaves().getQuick(i).getInput().getOutput().getColumnCount();
        }
        if (index < masterCount || index >= masterCount + precedingSlaveCount + 2) {
            return index;
        }
        return index < masterCount + precedingSlaveCount ? index + 2 : index - precedingSlaveCount;
    }

    /**
     * Binds the WINDOW JOIN of {@code source}, whose master {@code where} and the {@code conjuncts} the caller adds to
     * it filter, with the aggregates of {@code aggregateColumns}, or with none when it is null: a PIVOT binds its own,
     * see {@link #addWindowJoinAggregate}.
     */
    WindowJoinPlan bindWindowJoin(
            QueryModel model, @Nullable ObjList<QueryColumn> aggregateColumns, QueryModel source, ExpressionNode where,
            @Nullable WhereConjuncts conjuncts, SqlExecutionContext executionContext
    ) throws SqlException {
        final BindScope bindScope = ctx.scope();
        final ExpressionNode masterFilter = where;
        final ObjList<QueryModel> sources = source.getJoinModels();
        final int first = joinIndex(source, QueryModel.JOIN_WINDOW);
        if (source.getSampleBy() != null) {
            throw SqlException.$(source.getSampleBy().position, "SAMPLE BY cannot be used with WINDOW JOIN");
        }
        rejectWindows(model, source, "WINDOW functions are not allowed in WINDOW JOIN queries");
        final QueryModel masterModel = sources.getQuick(0);
        final CharSequence masterAlias = first > 1 ? null : sourceAlias(masterModel);
        // The inputs bind in the order of the query. A conjunct the caller adds rejects a read of a slave column as it
        // binds, so where it must filter a master that joins several sources before the LATEST ON of that join, the
        // slaves bind before the join; elsewhere it filters the joined master once the slaves bind.
        final WindowJoinPlan plan = ctx.planNodes.windowJoinPlans.next();
        LogicalPlan master;
        if (first > 1) {
            final boolean isConjunctBeforeLatest = conjuncts != null && binder.isLatestOverLeadingInput(source);
            if (isConjunctBeforeLatest) {
                bindWindowJoinSlaves(plan, sources, first, masterAlias, executionContext);
                master = joinBinder.bindJoins(source, where, windowJoinConjuncts.next().of(conjuncts, plan), first, executionContext);
                conjuncts = null;
            } else {
                master = joinBinder.bindJoins(source, where, null, first, executionContext);
                bindWindowJoinSlaves(plan, sources, first, masterAlias, executionContext);
                rejectWindowJoinConjunctReads(conjuncts, master.getOutput(), masterAlias, plan);
            }
            where = null;
        } else {
            master = binder.bindSource(masterModel, executionContext);
            bindWindowJoinSlaves(plan, sources, first, masterAlias, executionContext);
            rejectWindowJoinConjunctReads(conjuncts, master.getOutput(), masterAlias, plan);
            if (binder.isLatestOverLeadingInput(source)) {
                validateWindowJoinWhere(where, sources, first, master.getOutput());
                master = binder.bindLatestBy(master, where, binder.bindWhereConjuncts(conjuncts, master.getOutput(), masterAlias, executionContext),
                        source, executionContext);
                where = null;
                conjuncts = null;
            }
        }
        plan.of(master, source.getModelPosition());
        boolean isEmpty = false;
        if (where != null || conjuncts != null) {
            BoundExpression predicate = null;
            if (where != null) {
                validateWindowJoinWhere(where, sources, first, master.getOutput());
                predicate = binder.bindPredicate(where, master, masterModel, executionContext);
            }
            if (predicate instanceof ConstantExpression constant && constant.getLongValue() == 0) {
                isEmpty = true;
            } else {
                predicate = ctx.expressionRewriter.combineConjunction(binder.bindWhereConjuncts(conjuncts, master.getOutput(), masterAlias, executionContext),
                        predicate, where == null ? 0 : where.position);
                master = ctx.planNodes.filters.next().of(master, predicate, predicate.getPosition());
                plan.replaceInput(0, master);
            }
        }
        rejectWindowJoinReads(masterFilter, plan);
        plan.setEmpty(isEmpty);
        ctx.promoteNoArgFunctions(model, master.getOutput(), masterAlias, executionContext);
        final OutputSchema output = plan.getOutput();
        final OutputSchema masterOutput = master.getOutput();
        output.addColumnsFrom(masterOutput, masterAlias);
        output.setTimestampIndex(masterOutput.getTimestampIndex());

        bindScope.clearAggregateNodes();
        for (int i = 0, n = aggregateColumns == null ? 0 : aggregateColumns.size(); i < n; i++) {
            aggregateBinder.collectAggregateNodes(aggregateColumns.getQuick(i).getAst(), true, executionContext);
        }
        bindScope.windowJoinAggregateSteps.clear();
        for (int i = 0, n = bindScope.aggregateNodes.size(); i < n; i++) {
            bindScope.windowJoinAggregateSteps.add(windowJoinStepOf(bindScope.aggregateNodes.getQuick(i), plan));
        }
        bindScope.resetAliases(output);
        for (int s = 0, m = plan.getSteps().size(); s < m; s++) {
            final WindowJoinStep step = plan.getSteps().getQuick(s);
            final QueryModel occurrence = sources.getQuick(first + s);
            final OutputSchema scope = windowJoinStepScope(plan, s);
            bindWindowJoinBounds(step, occurrence.getWindowJoinContext(), step.getMasterScope(), executionContext);
            final BoundExpression filter = bindWindowJoinCriteria(occurrence, step, scope, sourceAlias(masterModel), executionContext);
            if (filter != null) {
                step.setFilter(filter);
            }
            for (int i = 0, n = bindScope.aggregateNodes.size(); i < n; i++) {
                if (bindScope.windowJoinAggregateSteps.getQuick(i) != s) {
                    continue;
                }
                final ExpressionNode node = bindScope.aggregateNodes.getQuick(i);
                if (isGroupingCall(node)) {
                    throw groupingCallOutsideGroupingSets(node);
                }
                final BoundExpression bound = ctx.functionBinder.bindGroupByExpression(ctx.rowCountCall(node, executionContext), scope, null, executionContext);
                if (!(bound instanceof FunctionExpression function) || !function.isAggregate()) {
                    throw SqlException.$(node.position, "expected aggregate function");
                }
                addWindowJoinAggregate(plan, s, function, windowJoinAggregateName(node, model), node.position);
            }
        }
        for (int s = 0, m = plan.getSteps().size(); s < m; s++) {
            validateWindowJoinStep(plan.getSteps().getQuick(s), masterOutput);
        }
        return plan;
    }

    LogicalPlan bindWindowJoinQuery(
            QueryModel model, QueryModel source, ExpressionNode where,
            SqlExecutionContext executionContext
    ) throws SqlException {
        final BindScope scope = ctx.scope();
        final QueryModel groupingBlock = groupingBlock(model, source);
        final ObjList<ExpressionNode> groupBy = groupingBlock.getGroupBy();
        if (source.getSampleBy() == null && hasBlockGrouping(model, source)) {
            throw SqlException.$(groupBy.size() > 0 ? groupBy.getQuick(0).position : groupingBlock.getGroupByPosition(), "GROUP BY cannot be used with WINDOW JOIN");
        }
        final WindowJoinPlan plan = bindWindowJoin(model, model.getColumns(), source, where, null, executionContext);
        final OutputSchema output = plan.getOutput();
        final CharSequence masterAlias = plan.getSteps().getQuick(0).getMasterAlias();
        final ObjList<ColumnExpression> aggregateColumns = scope.substitutionColumns;
        final ObjList<ExpressionNode> aggregateSources = scope.substitutionNodes;
        aggregateColumns.clear();
        aggregateSources.clear();
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            collectWindowJoinAggregateOccurrences(model.getColumns().getQuick(i).getAst(), plan, aggregateSources, aggregateColumns);
        }
        scope.resetAliases();
        scope.projectionAliasIndexes.clear();
        final ProjectPlan project = ctx.planNodes.projects.next().of(plan, model.getModelPosition());
        scope.sourceProjectionIndexes.setAll(output.getColumnCount(), -1);
        for (int i = 0, n = model.getColumns().size(); i < n; i++) {
            final QueryColumn column = model.getColumns().getQuick(i);
            final ExpressionNode expression = column.getAst();
            if (expression.isWildcard()) {
                for (int s = 0, m = plan.getSteps().size(); s < m; s++) {
                    final WindowJoinStep step = plan.getSteps().getQuick(s);
                    final OutputSchema slaveOutput = step.getSlave().getOutput();
                    for (int k = 0, count = slaveOutput.getColumnCount(); k < count; k++) {
                        if (isWildcardColumn(expression, slaveOutput, k, step.getSlaveAlias())) {
                            final SqlException e = SqlException.position(expression.position)
                                    .put("WINDOW join cannot reference right table non-aggregate column: ");
                            if (step.getSlaveAlias() != null) {
                                e.put(step.getSlaveAlias()).put('.');
                            }
                            throw e.put(slaveOutput.getColumnName(k));
                        }
                    }
                }
                for (int k = 0, count = output.getColumnCount(); k < count; k++) {
                    if (isWildcardColumn(expression, output, k, masterAlias)) {
                        ctx.addWildcardProjection(project, output, k, expression.position);
                    }
                }
            } else if (expression.type == ExpressionNode.LITERAL) {
                rejectWindowJoinReads(expression, plan);
                final int resolved = ctx.bindColumnIndex(expression, output, masterAlias);
                ctx.addProjection(project, output, resolved, column.getAlias() != null ? column.getAlias() : output.getColumnName(resolved),
                        expression.position, true);
            } else {
                rejectWindowJoinReads(expression, plan);
                final BoundExpression bound = ctx.functionBinder.bindValue(expression, output, masterAlias, aggregateSources, aggregateColumns, executionContext);
                ctx.addProjection(project, bound, null, column.getName(), true);
                scope.projectionAliasIndexes.add(project.getExpressions().size() - 1);
            }
        }
        aggregateSources.clear();
        aggregateColumns.clear();
        final boolean isOrderBound = !ctx.isSetOperationBranch;
        if (isOrderBound) {
            for (int i = 0, n = source.getOrderBy().size(); i < n; i++) {
                final ExpressionNode order = source.getOrderBy().getQuick(i);
                if (order.type != ExpressionNode.LITERAL || FunctionBinder.findColumn(order, project.getOutput(), null) < 0) {
                    rejectWindowJoinReads(order, plan);
                }
            }
        }
        final LogicalPlan result;
        if (model.isDistinct()) {
            if (isOrderBound) {
                aggregateBinder.validateDistinctOrder(model, source, plan.getOutput());
            }
            result = aggregateBinder.bindDistinct(model, source, plan, project, executionContext);
        } else {
            result = isOrderBound && source.getOrderBy().size() > 0
                    ? orderBinder.bindOutputOrder(model, plan, project, source, masterAlias, null, executionContext)
                    : orderBinder.designateTimestamp(project);
        }
        return isOrderBound ? orderBinder.bindLimit(result, model, executionContext) : result;
    }

    /**
     * Adds {@code aggregate}, bound over the scope of step {@code step}, see {@link #windowJoinStepScope}, to the step and
     * to the output of the WINDOW JOIN as a column named after {@code name}, and returns that column.
     */
    ColumnExpression addWindowJoinAggregate(WindowJoinPlan plan, int step, FunctionExpression aggregate, CharSequence name, int position) {
        final WindowJoinStep target = plan.getSteps().getQuick(step);
        final int columnId = ctx.planNodes.nextColumnId();
        target.getAggregates().add(aggregate);
        target.getAggregateColumnIds().add(columnId);
        plan.getOutput().add(columnId, ctx.createOutputName(name), aggregate.getDataType(), false);
        return ctx.planNodes.columns.next().of(columnId, aggregate.getDataType(), position);
    }

    void collectWindowJoinAggregateOccurrences(ExpressionNode node, WindowJoinPlan plan, ObjList<ExpressionNode> sources,
                                               ObjList<ColumnExpression> targets) {
        final BindScope scope = ctx.scope();
        if (node == null) {
            return;
        }
        if (ctx.isAggregate(node)) {
            final int aggregate = aggregateBinder.findAggregate(node);
            final WindowJoinStep step = plan.getSteps().getQuick(scope.windowJoinAggregateSteps.getQuick(aggregate));
            int ordinal = 0;
            for (int i = 0; i < aggregate; i++) {
                if (scope.windowJoinAggregateSteps.getQuick(i) == scope.windowJoinAggregateSteps.getQuick(aggregate)) {
                    ordinal++;
                }
            }
            sources.add(node);
            targets.add(ctx.planNodes.columns.next().of(step.getAggregateColumnIds().getQuick(ordinal), step.getAggregates().getQuick(ordinal).getDataType(), node.position));
            return;
        }
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            collectWindowJoinAggregateOccurrences(node.operandAt(i), plan, sources, targets);
        }
    }

    /**
     * Rejects what an expression over the master reads outside its aggregates: a name more than one model of the join
     * holds, and a column of a slave, which only an aggregate reads.
     */
    void rejectWindowJoinReads(ExpressionNode node, WindowJoinPlan plan) throws SqlException {
        rejectWindowJoinReads(node, plan.inputAt(0).getOutput(), plan.getSteps().getQuick(0).getMasterAlias(), plan);
    }

    /**
     * Rejects what an expression over {@code master}, the master of the WINDOW JOIN, which {@code masterAlias} names,
     * reads outside its aggregates, see {@link #rejectWindowJoinReads(ExpressionNode, WindowJoinPlan)}.
     */
    void rejectWindowJoinReads(ExpressionNode node, OutputSchema master, CharSequence masterAlias, WindowJoinPlan plan) throws SqlException {
        if (node == null || ctx.isAggregate(node)) {
            return;
        }
        if (node.type == ExpressionNode.LITERAL) {
            if (windowJoinColumnStep(node, master, masterAlias, plan) >= 0) {
                throw SqlException.position(node.position)
                        .put("WINDOW join cannot reference right table non-aggregate column: ").put(node.token);
            }
            return;
        }
        for (int i = 0, n = node.operandCount(); i < n; i++) {
            rejectWindowJoinReads(node.operandAt(i), master, masterAlias, plan);
        }
    }

    void clear() {
        windowJoinConjuncts.clear();
    }

    @FunctionalInterface
    private interface WindowJoinBoundSetter {
        void set(long value, BoundExpression expression, int sign, char timeUnit, int position);
    }

    /**
     * The conjuncts a caller adds to the WHERE clause of a WINDOW JOIN whose master joins several sources: each rejects
     * a read of a slave column, see {@link #rejectWindowJoinReads}, before it binds over the output of those sources.
     */
    private final class WindowJoinConjuncts implements WhereConjuncts, Mutable {
        private WhereConjuncts conjuncts;
        private WindowJoinPlan plan;

        @Override
        public BoundExpression bindConjunct(int index, OutputSchema output, CharSequence alias, SqlExecutionContext executionContext)
                throws SqlException {
            rejectWindowJoinReads(conjuncts.getConjunctColumns(index), output, plan.getSteps().getQuick(0).getMasterAlias(), plan);
            return conjuncts.bindConjunct(index, output, alias, executionContext);
        }

        @Override
        public void clear() {
            conjuncts = null;
            plan = null;
        }

        @Override
        public ExpressionNode getConjunctColumns(int index) {
            return conjuncts.getConjunctColumns(index);
        }

        @Override
        public int getConjunctCount() {
            return conjuncts.getConjunctCount();
        }

        @Override
        public CharSequence getConjunctOrigin() {
            return conjuncts.getConjunctOrigin();
        }

        WindowJoinConjuncts of(WhereConjuncts conjuncts, WindowJoinPlan plan) {
            this.conjuncts = conjuncts;
            this.plan = plan;
            return this;
        }
    }
}
