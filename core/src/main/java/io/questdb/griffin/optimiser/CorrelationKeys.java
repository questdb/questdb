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

import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter.ConjunctTest;
import io.questdb.griffin.plan.logical.ColumnExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OuterColumnExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;

import static io.questdb.griffin.optimiser.DecorrelationContext.isTrue;
import static io.questdb.griffin.optimiser.DecorrelationContext.pairIndex;

/**
 * Turns equalities between outer and inner columns into mappings and join keys, and keys nullable join inputs
 * to the columns that map their outer columns.
 */
final class CorrelationKeys implements Mutable {
    private final ObjList<BoundExpression> conjuncts = new ObjList<>();
    private final OptimiserContext context;
    private final DecorrelationContext ctx;
    private final IntList deferredColumnIds = new IntList();
    private final ObjList<JoinInput> deferredInputs = new ObjList<>();
    private final IntList deferredOuterIds = new IntList();
    private final IntList droppedEqualities;
    private final OuterColumnMapping mapping;
    private final IntList readOuterIds;
    private final ConjunctTest undroppedConjuncts = conjunct -> !isDroppedEquality(conjunct);
    private JoinInput keyedInput;
    private JoinPlan keyedJoin;
    private final ConjunctTest unkeyedConjuncts = conjunct -> !extractKey(keyedJoin, keyedInput, conjunct);

    /**
     * Borrows {@code droppedEqualities} and {@code readOuterIds} as temporaries.
     */
    CorrelationKeys(DecorrelationContext ctx, OuterColumnMapping mapping, OptimiserContext context, IntList droppedEqualities, IntList readOuterIds) {
        this.ctx = ctx;
        this.mapping = mapping;
        this.context = context;
        this.droppedEqualities = droppedEqualities;
        this.readOuterIds = readOuterIds;
    }

    @Override
    public void clear() {
        conjuncts.clear();
        deferredColumnIds.clear();
        deferredInputs.clear();
        deferredOuterIds.clear();
        readOuterIds.clear();
        keyedInput = null;
        keyedJoin = null;
    }

    private static int inputOrder(JoinPlan join, int columnId) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = 0, n = ordered.size(); i < n; i++) {
            if (ordered.getQuick(i).getSourceOutput().getColumnIndexById(columnId) > -1) {
                return i;
            }
        }
        return Integer.MAX_VALUE;
    }

    private static void orderAfterProvider(ObjList<JoinInput> ordered, JoinInput input, int columnId) {
        final int index = ordered.indexOf(input);
        for (int i = index + 1, n = ordered.size(); i < n; i++) {
            if (ordered.getQuick(i).getSourceOutput().getColumnIndexById(columnId) > -1) {
                ordered.remove(index);
                ordered.insert(i, 1, input);
                return;
            }
        }
    }

    /**
     * The position of the step whose source output holds the column, or the step count when none does.
     */
    private static int stepIndex(ObjList<JoinInput> steps, int columnId) {
        int position = 0;
        while (position < steps.size() && steps.getQuick(position).getSourceOutput().getColumnIndexById(columnId) < 0) {
            position++;
        }
        return position;
    }

    /**
     * True when the column of the source join can carry the outer column: no step that can emit the column as NULL
     * matches depending on the outer row, and the column's input can carry it, see {@link #canInputCarry}. A step
     * matches depending on the outer row when its ON condition reads an outer column, it is a deferred nullable
     * input, or it null-extends its master after a step that reads an outer column. Only without a step that
     * null-extends its master can a deferred input join after the input that provides its key.
     */
    private boolean canCarry(JoinPlan source, int columnId, int outerId) {
        if (source == null) {
            return true;
        }
        final ObjList<JoinInput> steps = LogicalPlans.orderedSteps(source);
        final int position = stepIndex(steps, columnId);
        if (position == steps.size()) {
            return true;
        }
        final JoinInput input = steps.getQuick(position);
        final boolean hasMasterNullingStep = LogicalPlans.lastMasterNullingStep(source) > -1;
        final int firstRead = hasMasterNullingStep ? firstOuterRead(source, ctx.masterOuterIds(), steps.size()) : Integer.MAX_VALUE;
        for (int i = 1, n = steps.size(); i < n; i++) {
            final JoinInput step = steps.getQuick(i);
            if (LogicalPlans.isNullingStep(source, step, input)
                    && (step.getOnResidual() != null && LogicalPlans.hasOuterColumn(step.getOnResidual()) || deferredInputs.indexOf(step) > -1
                    || step.getJoinType().isMasterNulling() && firstRead < i)) {
                return false;
            }
        }
        return canInputCarry(source, position, outerId);
    }

    /**
     * True when the column of the input at {@code position} of the join's ordered steps can carry the outer column:
     * each step the join orders before that input reads the outer column neither as it joins, in its post-join
     * filter nor as a deferred input that maps it, or, when the join has no step that null-extends its master, is a
     * deferred input that can join after the input, which {@link #keyDeferredInputs} then orders it after.
     */
    private boolean canInputCarry(JoinPlan join, int position, int outerId) {
        final ObjList<JoinInput> steps = LogicalPlans.orderedSteps(join);
        final boolean isDeferredMoveAllowed = LogicalPlans.lastMasterNullingStep(join) < 0;
        readOuterIds.clear();
        readOuterIds.add(outerId);
        for (int i = 0; i < position; i++) {
            final JoinInput step = steps.getQuick(i);
            if ((ctx.readsAnyOuter(step, readOuterIds) || ctx.readsAnyOuter(step.getPostJoinFilter(), readOuterIds) || isDeferredOn(step, outerId))
                    && !(isDeferredMoveAllowed && deferredInputs.indexOf(step) > -1 && canJoinAfter(steps, i, position))) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when the input at {@code position} of the steps can join after the step at {@code last} instead: no step
     * up to that one reads a column of the input as it joins or in its post-join filter.
     */
    private boolean canJoinAfter(ObjList<JoinInput> steps, int position, int last) {
        final OutputSchema output = steps.getQuick(position).getSourceOutput();
        for (int i = position + 1; i <= last; i++) {
            final JoinInput step = steps.getQuick(i);
            if (ctx.readsAnyColumn(step, output) || ctx.readsAnyColumn(step.getPostJoinFilter(), output)) {
                return false;
            }
        }
        return true;
    }

    /**
     * True when the column can carry the outer column it equals, going by their types: a join can key the two, and they
     * have one type, unless only join keys read the column for the outer one. So it is for the equalities that key a
     * domain, {@code isDomainKey}, as the domain column carries the outer one, and for an outer column that no other
     * expression of the body reads.
     */
    private boolean canCarryType(ColumnExpression column, OuterColumnExpression outer, boolean isDomainKey) {
        if (context.isBatch() && (LogicalPlans.isFloatingPoint(column.getDataType()) || LogicalPlans.isFloatingPoint(outer.getDataType()))) {
            return column.getDataType() == outer.getDataType()
                    && context.isNormalizedFloatKey(column.getColumnId())
                    && context.isNormalizedFloatKey(outer.getColumnId());
        }
        return column.getDataType() == outer.getDataType()
                || (isDomainKey || ctx.isReadOnce(outer.getColumnId())) && LogicalPlans.isJoinKeyTypeCompatible(outer.getDataType(), column.getDataType());
    }

    private void collectEquality(ColumnExpression column, OuterColumnExpression outer, OutputSchema input, JoinPlan source, int base, boolean isDomainKey) {
        final int outerId = outer.getColumnId();
        if (ctx.isMasterOuter(outerId) && pairIndex(droppedEqualities, outerId) < 0 && mapping.mappedColumn(outerId, base) < 0
                && input.getColumnIndexById(column.getColumnId()) > -1 && canCarryType(column, outer, isDomainKey)
                && canCarry(source, column.getColumnId(), outerId)) {
            droppedEqualities.add(outerId);
            droppedEqualities.add(column.getColumnId());
        }
    }

    /**
     * Records the equality of {@code left} and {@code right}, a column of the inputs ordered before {@code stepOrder}
     * and an outer column of an enclosing lateral of the same type, as an alias of the outer column.
     */
    private void collectOuterAlias(BoundExpression left, BoundExpression right, JoinPlan join, int stepOrder) {
        final ColumnExpression column = left instanceof ColumnExpression c ? c : right instanceof ColumnExpression c ? c : null;
        final OuterColumnExpression outer = left instanceof OuterColumnExpression o ? o : right instanceof OuterColumnExpression o ? o : null;
        if (column == null || outer == null || column.getDataType() != outer.getDataType() || ctx.hasOuterAlias(outer.getColumnId())) {
            return;
        }
        if (context.isBatch() && LogicalPlans.isFloatingPoint(column.getDataType())
                && (!context.isNormalizedFloatKey(column.getColumnId()) || !context.isNormalizedFloatKey(outer.getColumnId()))) {
            return;
        }
        final ObjList<JoinInput> ordered = LogicalPlans.orderedSteps(join);
        for (int i = 0; i < stepOrder; i++) {
            final JoinInput input = ordered.getQuick(i);
            if (!input.isDependent() && input.getSourceOutput().getColumnIndexById(column.getColumnId()) > -1) {
                ctx.putOuterAlias(outer.getColumnId(), column.getColumnId());
                return;
            }
        }
    }

    /**
     * Moves a remapped equality between a column of the input and a column of an input joined before it into the
     * input's keys when a join can key the two; returns whether it moved.
     */
    private boolean extractKey(JoinPlan join, JoinInput input, BoundExpression condition) {
        if (!(condition instanceof FunctionExpression call) || !call.isEquality()
                || !(call.argumentAt(0) instanceof ColumnExpression left) || !(call.argumentAt(1) instanceof ColumnExpression right)
                || left.isCast() || right.isCast() || !LogicalPlans.isJoinKeyTypeCompatible(left.getDataType(), right.getDataType())) {
            return false;
        }
        if (context.isBatch()
                && (LogicalPlans.isFloatingPoint(left.getDataType()) || LogicalPlans.isFloatingPoint(right.getDataType()))
                && (left.getDataType() != right.getDataType()
                || !context.isNormalizedFloatKey(left.getColumnId())
                || !context.isNormalizedFloatKey(right.getColumnId()))) {
            return false;
        }
        final OutputSchema slaveOutput = input.getSourceOutput();
        final boolean isLeftSlave = slaveOutput.getColumnIndexById(left.getColumnId()) > -1;
        final ColumnExpression slave = isLeftSlave ? left : right;
        final ColumnExpression master = isLeftSlave ? right : left;
        final int slaveOrder = join.getOrderedInputs().indexOf(input);
        if (slaveOutput.getColumnIndexById(slave.getColumnId()) < 0 || inputOrder(join, master.getColumnId()) >= slaveOrder) {
            return false;
        }
        final OutputSchema output = join.getOutput();
        input.addKey(master.getColumnId(), slave.getColumnId(), context.joinedName(output, master.getColumnId()),
                context.joinedName(output, slave.getColumnId()), condition.getPosition());
        return true;
    }

    private boolean isDeferredOn(JoinInput input, int outerId) {
        for (int i = 0, n = deferredInputs.size(); i < n; i++) {
            if (deferredInputs.getQuick(i) == input && deferredOuterIds.getQuick(i) == outerId) {
                return true;
            }
        }
        return false;
    }

    private boolean isDroppedEquality(BoundExpression inner, BoundExpression outer) {
        if (inner instanceof ColumnExpression column && outer instanceof OuterColumnExpression reference) {
            final int index = pairIndex(droppedEqualities, reference.getColumnId());
            return index > -1 && droppedEqualities.getQuick(index + 1) == column.getColumnId();
        }
        return false;
    }

    /**
     * The key at the index of the step as an equality of its slave and master columns over the join output.
     */
    private BoundExpression keyEquality(JoinInput step, int index, OutputSchema output) throws SqlException {
        final JoinKey key = step.getKeys().getQuick(index);
        final int position = key.getPosition();
        return context.bindEquality(key.getSlaveColumnId(), key.getMasterColumnId(), output, position);
    }

    static boolean hasOuterCondition(JoinInput input) {
        return switch (input.getJoinType()) {
            case CROSS -> input.getPostJoinFilter() != null && LogicalPlans.hasOuterColumn(input.getPostJoinFilter());
            case INNER -> input.getOnResidual() != null && LogicalPlans.hasOuterColumn(input.getOnResidual())
                    || input.getPostJoinFilter() != null && LogicalPlans.hasOuterColumn(input.getPostJoinFilter());
            case LEFT_OUTER, SEMI, ANTI ->
                    input.getOnResidual() != null && LogicalPlans.hasOuterColumn(input.getOnResidual());
            default -> false;
        };
    }

    /**
     * Records the equalities of the predicate between an outer column and a column of its input that can carry
     * it, or that keys the domain covering it, {@code isDomainKey}; {@code source} is the block's source join, or null.
     */
    void collectEqualities(BoundExpression predicate, OutputSchema input, JoinPlan source, int base, boolean isDomainKey) {
        if (predicate == null) {
            return;
        }
        conjuncts.clear();
        LogicalPlans.collectConjuncts(predicate, conjuncts);
        for (int i = 0, n = conjuncts.size(); i < n; i++) {
            if (conjuncts.getQuick(i) instanceof FunctionExpression call && call.isEquality()) {
                final BoundExpression left = call.argumentAt(0);
                final BoundExpression right = call.argumentAt(1);
                if (left instanceof ColumnExpression column && right instanceof OuterColumnExpression outer) {
                    collectEquality(column, outer, input, source, base, isDomainKey);
                } else if (right instanceof ColumnExpression column && left instanceof OuterColumnExpression outer) {
                    collectEquality(column, outer, input, source, base, isDomainKey);
                }
            }
        }
        conjuncts.clear();
    }

    /**
     * Adds the outer columns of the deferred inputs above {@code base} to the sink.
     */
    void collectDeferredOuterIds(int base, IntList sink) {
        for (int i = base, n = deferredInputs.size(); i < n; i++) {
            sink.add(deferredOuterIds.getQuick(i));
        }
    }

    /**
     * Records the WHERE equalities between a column of the inputs ordered before {@code stepOrder} and an outer
     * column of an enclosing lateral: the step's body reads that column for the outer one.
     */
    void collectOuterAliases(BoundExpression predicate, JoinPlan join, int stepOrder) {
        if (predicate == null) {
            return;
        }
        conjuncts.clear();
        LogicalPlans.collectConjuncts(predicate, conjuncts);
        for (int i = 0, n = conjuncts.size(); i < n; i++) {
            if (conjuncts.getQuick(i) instanceof FunctionExpression call && call.isEquality()) {
                collectOuterAlias(call.argumentAt(0), call.argumentAt(1), join, stepOrder);
            }
        }
        conjuncts.clear();
    }

    /**
     * Moves the mapping of a nullable join input, whose correlated columns read NULL for unmatched rows, to
     * the deferred list: the block satisfies those outer columns itself and the input joins on them.
     */
    void deferMapping(JoinInput input, int inputBase) {
        for (int i = inputBase, n = mapping.mark(); i < n; i++) {
            deferredInputs.add(input);
            deferredOuterIds.add(mapping.outerIdAt(i));
            deferredColumnIds.add(mapping.columnIdAt(i));
        }
        mapping.reset(inputBase);
    }

    /**
     * Moves each mapping from {@code lo} to {@code hi}, of a column an input of the join exposes, that cannot carry its
     * outer column, see {@link #canInputCarry}, to the deferred list: the block satisfies that outer column otherwise
     * and the input joins on it. Returns whether any moved.
     */
    boolean deferUncarriedMappings(JoinPlan join, int lo, int hi) {
        final ObjList<JoinInput> steps = LogicalPlans.orderedSteps(join);
        boolean isDeferred = false;
        for (int i = hi - 1; i >= lo; i--) {
            final int columnId = mapping.columnIdAt(i);
            final int outerId = mapping.outerIdAt(i);
            final int position = stepIndex(steps, columnId);
            if (!canInputCarry(join, position, outerId)) {
                deferredInputs.add(steps.getQuick(position));
                deferredOuterIds.add(outerId);
                deferredColumnIds.add(columnId);
                mapping.removeAt(i);
                isDeferred = true;
            }
        }
        return isDeferred;
    }

    /**
     * The column of a deferred input above {@code base} that maps the outer column, or -1.
     */
    int deferredColumn(JoinInput input, int outerId, int base) {
        for (int i = base, n = deferredInputs.size(); i < n; i++) {
            if (deferredInputs.getQuick(i) == input && deferredOuterIds.getQuick(i) == outerId) {
                return deferredColumnIds.getQuick(i);
            }
        }
        return -1;
    }

    int deferredColumnIdAt(int index) {
        return deferredColumnIds.getQuick(index);
    }

    JoinInput deferredInputAt(int index) {
        return deferredInputs.getQuick(index);
    }

    /**
     * The count of deferred inputs, the base above which a block's deferred inputs lie.
     */
    int deferredMark() {
        return deferredInputs.size();
    }

    int deferredOuterIdAt(int index) {
        return deferredOuterIds.getQuick(index);
    }

    void clearDroppedEqualities() {
        droppedEqualities.clear();
    }

    int droppedEqualityCount() {
        return droppedEqualities.size() / 2;
    }

    int droppedEqualityColumnId(int index) {
        return droppedEqualities.getQuick(2 * index + 1);
    }

    int droppedEqualityOuterId(int index) {
        return droppedEqualities.getQuick(2 * index);
    }

    BoundExpression dropEqualities(BoundExpression predicate) throws SqlException {
        return context.getRewriter().retainConjuncts(predicate, undroppedConjuncts);
    }

    /**
     * The ordered position of the first step of the join that reads one of the outer columns: through its ON
     * condition, key filter or UNNEST arguments, through its post-join filter when the step precedes
     * {@code filterLimit}, or as a deferred input that maps one of them. Integer.MAX_VALUE when no step does.
     */
    int firstOuterRead(JoinPlan join, IntList outerIds, int filterLimit) {
        final ObjList<JoinInput> steps = LogicalPlans.orderedSteps(join);
        int first = Integer.MAX_VALUE;
        for (int i = 0, n = deferredInputs.size(); i < n; i++) {
            final int position = steps.indexOf(deferredInputs.getQuick(i));
            if (position > -1 && position < first && outerIds.contains(deferredOuterIds.getQuick(i))) {
                first = position;
            }
        }
        for (int i = 0, n = Math.min(steps.size(), first); i < n; i++) {
            final JoinInput step = steps.getQuick(i);
            if (ctx.readsAnyOuter(step, outerIds) || i < filterLimit && ctx.readsAnyOuter(step.getPostJoinFilter(), outerIds)) {
                return i;
            }
        }
        return first;
    }

    /**
     * True when the predicate is an equality of a body column with an outer column that the mapping satisfies with it
     * and drops, see {@link #dropEqualities}.
     */
    boolean isDroppedEquality(BoundExpression predicate) {
        return predicate instanceof FunctionExpression call && call.isEquality()
                && (isDroppedEquality(call.argumentAt(0), call.argumentAt(1)) || isDroppedEquality(call.argumentAt(1), call.argumentAt(0)));
    }

    /**
     * True when the equalities satisfy or the mapping above {@code base} maps each outer column of the master that
     * {@code chainOuterIds} holds above {@code chainOuterBase}.
     */
    boolean isEveryOuterColumnEquated(IntList chainOuterIds, int chainOuterBase, int base) {
        for (int i = chainOuterBase, n = chainOuterIds.size(); i < n; i++) {
            final int outerId = chainOuterIds.getQuick(i);
            if (ctx.isMasterOuter(outerId) && mapping.mappedColumn(outerId, base) < 0
                    && pairIndex(droppedEqualities, outerId) < 0) {
                return false;
            }
        }
        return true;
    }

    /**
     * Keys the step the join orders later to the column the other maps, for each outer column the input maps that
     * an input before it in the join already does; the mapping keeps the column of the step ordered first. An input
     * that null-extends keeps its own mapping when the join orders it first, see {@link #deferMapping}.
     */
    void joinMappedInput(JoinPlan join, JoinInput input, int inputBase, int base) {
        final ObjList<JoinInput> steps = LogicalPlans.orderedSteps(join);
        final int position = steps.indexOf(input);
        for (int i = inputBase; i < mapping.mark(); i++) {
            final int outerId = mapping.outerIdAt(i);
            final int earlier = mapping.mappedColumn(outerId, base, inputBase);
            if (earlier < 0) {
                continue;
            }
            final int columnId = mapping.columnIdAt(i);
            final CharSequence name = ctx.outerRefName(outerId);
            final int providerPosition = stepIndex(steps, earlier);
            if (providerPosition < position) {
                input.addKey(earlier, columnId, name, name, input.getPosition());
            } else if (!input.getJoinType().isSlaveNulling() && !input.getJoinType().isFiltering()) {
                final JoinInput provider = steps.getQuick(providerPosition);
                provider.addKey(columnId, earlier, name, name, provider.getPosition());
                mapping.setColumnIdAt(mapping.mappedIndex(earlier, base, inputBase), columnId);
            } else {
                continue;
            }
            mapping.removeAt(i);
            i--;
        }
    }

    /**
     * Keys each deferred input to the mapped column of its outer column, joining it after the input that provides
     * the column and after those that provide the mapped columns of the outer columns it reads as it joins or in its
     * post-join filter.
     */
    void keyDeferredInputs(JoinPlan join, int deferredBase, int base) {
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = deferredBase, n = deferredInputs.size(); i < n; i++) {
            final JoinInput input = deferredInputs.getQuick(i);
            final int outerId = deferredOuterIds.getQuick(i);
            final int columnId = mapping.mappedColumn(outerId, base);
            final CharSequence name = ctx.outerRefName(outerId);
            input.addKey(columnId, deferredColumnIds.getQuick(i), name, name, input.getPosition());
            orderAfterProvider(ordered, input, columnId);
            for (int k = base, m = mapping.mark(); k < m; k++) {
                readOuterIds.clear();
                readOuterIds.add(mapping.outerIdAt(k));
                if (ctx.readsAnyOuter(input, readOuterIds) || ctx.readsAnyOuter(input.getPostJoinFilter(), readOuterIds)) {
                    orderAfterProvider(ordered, input, mapping.columnIdAt(k));
                }
            }
        }
    }

    /**
     * Keys the input by the equalities its remapped conditions hold with the inputs joined before it: those of
     * the ON condition, and of the WHERE conjuncts of an input that does not null-extend.
     */
    void keyOuterConditions(JoinPlan join, JoinInput input) throws SqlException {
        keyedJoin = join;
        keyedInput = input;
        try {
            final boolean isCross = input.getJoinType() == JoinKind.CROSS;
            if (!input.getJoinType().isBarrier()) {
                input.setPostJoinFilter(context.getRewriter().retainConjuncts(input.getPostJoinFilter(), unkeyedConjuncts));
            }
            if (!isCross) {
                input.setOnResidual(context.getRewriter().retainConjuncts(input.getOnResidual(), unkeyedConjuncts));
            }
        } finally {
            keyedJoin = null;
            keyedInput = null;
        }
    }

    /**
     * Moves each key of the join's steps that reads the column to its step's ON condition, as an equality.
     */
    void moveKeyReads(JoinPlan join, int columnId) throws SqlException {
        for (int i = 1, n = join.getInputs().size(); i < n; i++) {
            final JoinInput step = join.getInputs().getQuick(i);
            for (int k = step.getKeys().size() - 1; k > -1; k--) {
                if (step.getKeys().getQuick(k).isOn(columnId)) {
                    final BoundExpression equality = keyEquality(step, k, join.getOutput());
                    step.setOnResidual(isTrue(step.getOnResidual()) ? equality
                            : context.getRewriter().combineConjunction(step.getOnResidual(), equality, equality.getPosition()));
                    step.removeKey(k);
                }
            }
        }
    }

    /**
     * Takes the ON condition of a LEFT step, its first {@code keyCount} keys as equalities and its residual,
     * as one predicate over the join output; the step loses both. A scalar body evaluates it over its
     * empty-input values.
     */
    BoundExpression stepCondition(JoinPlan join, JoinInput step, int keyCount) throws SqlException {
        BoundExpression condition = step.getOnResidual();
        if (keyCount == 0 && isTrue(condition)) {
            return null;
        }
        for (int i = 0; i < keyCount; i++) {
            final BoundExpression equality = keyEquality(step, 0, join.getOutput());
            condition = condition == null ? equality : context.getRewriter().combineConjunction(condition, equality, step.getPosition());
            step.removeKey(0);
        }
        step.setOnResidual(null);
        return condition;
    }

    /**
     * Forgets the deferred inputs above {@code base}.
     */
    void truncateDeferred(int base) {
        deferredInputs.setPos(base);
        deferredOuterIds.setPos(base);
        deferredColumnIds.setPos(base);
    }
}
