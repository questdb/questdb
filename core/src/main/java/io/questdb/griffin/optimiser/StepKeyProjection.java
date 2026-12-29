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
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.BoundExpressionRewriter.ConjunctTest;
import io.questdb.griffin.plan.logical.ExpressionVisitor;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.griffin.plan.logical.JoinKind;
import io.questdb.griffin.plan.logical.JoinNullExtension;
import io.questdb.griffin.plan.logical.JoinPlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanRewriter;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.ObjList;

/**
 * Keys a step of an ordered join on an equality between a value of its input and a value of the rows joined before it,
 * for the batch engine, where {@link JoinKeyProjection} could not: {@code a.x + b.y = c.z}, which reads several inputs,
 * {@code coalesce(b.y, 0) = c.z}, whose value of a NULL-extended row no input holds, and the conditions of the joins
 * that the passes since then built. The inputs before the step join on their own, and a projection over their rows
 * computes the value.
 */
final class StepKeyProjection implements OptimiserPass {
    private final OptimiserContext context;
    private final PlanRewriter joins = this::keyJoin;
    private final KeyColumns keyColumns;
    private final JoinRegrouping regrouping;
    private final ConjunctTest unkeyedConjuncts = conjunct -> !keyStep(conjunct);
    private boolean hasKeyableConjunct;
    private boolean isObservedKept;
    private JoinPlan join;
    private JoinInput step;
    private final ExpressionVisitor keyableSearch = conjunct -> {
        if (conjunct == null) {
            return TreeWalk.CONTINUE;
        }
        if (SqlExecutionRequirements.isObserved(conjunct)) {
            isObservedKept = true;
            return TreeWalk.STOP;
        }
        if (KeyColumns.isStepKey(conjunct, step.getSourceOutput())
                || step.getJoinType().isFiltering() && KeyColumns.isNormalizedFloatStepKey(conjunct, step.getSourceOutput())) {
            hasKeyableConjunct = true;
            return TreeWalk.STOP;
        }
        return TreeWalk.CONTINUE;
    };

    StepKeyProjection(OptimiserContext context, JoinRegrouping regrouping, KeyColumns keyColumns) {
        this.context = context;
        this.regrouping = regrouping;
        this.keyColumns = keyColumns;
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan) throws SqlException {
        return context.isBatch() ? plan.rewriteBottomUp(joins) : plan;
    }

    @Override
    public void clear() {
        hasKeyableConjunct = false;
        isObservedKept = false;
        join = null;
        keyColumns.clear();
        step = null;
    }

    @Override
    public String getName() {
        return "step key projection";
    }

    private static boolean isInner(JoinInput step) {
        return !step.getJoinType().isBarrier();
    }

    /**
     * Whether the step may key on a conjunct of its condition. One that reads which rows an outer step before it
     * NULL-extended stays behind that step.
     */
    private boolean isKeyable() {
        final JoinKind type = step.getJoinType();
        if (!type.isRelational() || type.isMasterNullExtensionRead()
                || step.getInput() == null || step.isDependent() || step.getNullExtension() == JoinNullExtension.BY_ON_RESIDUAL) {
            return false;
        }
        hasKeyableConjunct = false;
        isObservedKept = false;
        LogicalPlans.walkConjuncts(step.getOnResidual(), keyableSearch);
        if (!hasKeyableConjunct && !isObservedKept && isInner(step)) {
            LogicalPlans.walkConjuncts(step.getPostJoinFilter(), keyableSearch);
        }
        return hasKeyableConjunct;
    }

    private LogicalPlan keyJoin(LogicalPlan plan) throws SqlException {
        if (!(plan instanceof JoinPlan joinPlan)) {
            return plan;
        }
        join = joinPlan;
        final int columnCount = join.getOutput().getColumnCount();
        final ObjList<JoinInput> ordered = join.getOrderedInputs();
        for (int i = 1; i < ordered.size(); i++) {
            step = ordered.getQuick(i);
            if (!isKeyable()) {
                continue;
            }
            if (i > 1) {
                if (regrouping.nest(join, 0, i - 1, false) == null) {
                    continue;
                }
                i = 1;
            }
            isObservedKept = false;
            step.setOnResidual(context.getRewriter().retainConjuncts(step.getOnResidual(), unkeyedConjuncts));
            if (isInner(step)) {
                step.setPostJoinFilter(context.getRewriter().retainConjuncts(step.getPostJoinFilter(), unkeyedConjuncts));
            }
        }
        final LogicalPlan result = context.withoutAddedColumns(join, columnCount);
        clear();
        return result;
    }

    /**
     * Keys the step on the conjunct, and returns whether it does.
     */
    private boolean keyStep(BoundExpression conjunct) throws SqlException {
        if (isObservedKept) {
            return false;
        }
        if (SqlExecutionRequirements.isObserved(conjunct)) {
            isObservedKept = true;
            return false;
        }
        final boolean isFloatFilterKey = step.getJoinType().isFiltering()
                && KeyColumns.isNormalizedFloatStepKey(conjunct, step.getSourceOutput());
        if (!isFloatFilterKey && !KeyColumns.isStepKey(conjunct, step.getSourceOutput())) {
            return false;
        }
        final FunctionExpression call = (FunctionExpression) conjunct;
        final boolean isLeftMaster = LogicalPlans.columnReads(call.argumentAt(0), step.getSourceOutput()) == LogicalPlans.READS_OTHER_COLUMN;
        final BoundExpression master = call.argumentAt(isLeftMaster ? 0 : 1);
        final BoundExpression slave = call.argumentAt(isLeftMaster ? 1 : 0);
        final int masterId;
        final int slaveId;
        if (isFloatFilterKey) {
            masterId = keyColumns.normalizedFloatColumnOf(join, join.getOrderedInputs().getQuick(0), master, master.getDataType());
            slaveId = keyColumns.normalizedFloatColumnOf(join, step, slave, slave.getDataType());
        } else {
            masterId = keyColumns.columnOf(join, join.getOrderedInputs().getQuick(0), master, KeyColumns.keyType(master.getDataType(), slave.getDataType()));
            slaveId = keyColumns.columnOf(join, step, slave, KeyColumns.keyType(slave.getDataType(), master.getDataType()));
        }
        final OutputSchema output = join.getOutput();
        step.addKey(masterId, slaveId, context.joinedName(output, masterId), context.joinedName(output, slaveId), conjunct.getPosition());
        return true;
    }
}
