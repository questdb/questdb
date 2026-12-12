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

package io.questdb.griffin;

import io.questdb.griffin.plan.logical.BottomUpPlanVisitor;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.CursorExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.LogicalPlans;
import io.questdb.griffin.plan.logical.PlanExpressionVisitor;
import io.questdb.griffin.plan.logical.RequirementFact;
import io.questdb.std.Mutable;

/**
 * Rejects, for a context that refuses non-deterministic functions, the non-deterministic calls an optimised plan keeps
 * and the sub-queries that read a data source outside the database. It searches the plan's inputs, the arguments of its
 * table-function sources, its expressions and the sub-queries those hold in the order generation creates their
 * functions, a call's arguments last to first before the call, so it reports the call generation would create first.
 */
public final class NonDeterministicCalls implements BottomUpPlanVisitor, PlanExpressionVisitor, Mutable {
    private int offenderFlags = BoundExpression.NON_DETERMINISTIC;
    private CharSequence offenderName;
    private int offenderPosition = -1;

    @Override
    public void clear() {
        offenderName = null;
        offenderPosition = -1;
        offenderFlags = BoundExpression.NON_DETERMINISTIC;
    }

    /**
     * Finds the first call the expression holds that has any of the {@link BoundExpression} function flags
     * {@code flags}, in the order {@link #reject} searches for a non-deterministic one; returns its name, or null when
     * the expression holds none. {@link #getOffenderPosition()} then gives the position of the call.
     */
    public CharSequence findOffender(BoundExpression expression, int flags) {
        offenderName = null;
        offenderPosition = -1;
        offenderFlags = flags;
        try {
            findOffender0(expression);
        } finally {
            offenderFlags = BoundExpression.NON_DETERMINISTIC;
        }
        return offenderName;
    }

    public int getOffenderPosition() {
        return offenderPosition;
    }

    public void reject(LogicalPlan plan, SqlExecutionContext executionContext) throws SqlException {
        if (executionContext.allowNonDeterministicFunctions()) {
            return;
        }
        offenderName = null;
        offenderPosition = -1;
        offenderFlags = BoundExpression.NON_DETERMINISTIC;
        try {
            plan.walkBottomUp(this);
            if (offenderName != null) {
                throw SqlException.nonDeterministicColumn(offenderPosition, offenderName, objectKind(executionContext));
            }
        } finally {
            offenderName = null;
            offenderPosition = -1;
        }
    }

    /**
     * Rejects the first non-deterministic function the resolver created for a statement whose binding failed:
     * generation creates a statement's functions before it validates what consumes them, so that call takes
     * precedence over the binding error.
     */
    public void rejectCreated(FunctionResolver resolver, SqlExecutionContext executionContext) throws SqlException {
        final RequirementFact call = resolver.getFirstNonDeterministicCall();
        if (call != null) {
            throw SqlException.nonDeterministicColumn(call.getPosition(), call.getName(), objectKind(executionContext));
        }
    }

    /**
     * Rejects the sub-query at {@code position} when its plan reads a data source outside the database.
     */
    public void rejectExternalSource(LogicalPlan plan, int position, SqlExecutionContext executionContext) throws SqlException {
        if (!executionContext.allowNonDeterministicFunctions() && LogicalPlans.hasExternalDataSource(plan)) {
            throw SqlException.nonDeterministicColumn(position, "sub-query", objectKind(executionContext));
        }
    }

    @Override
    public boolean visit(LogicalPlan plan) {
        // a plan is reached from reject() or through a sub-query, and SqlParser refuses a sub-query in the ANCHOR, the
        // one expression findOffender() searches for other flags
        assert (offenderFlags & BoundExpression.NON_DETERMINISTIC) != 0 : "a plan searched for other flags than NON_DETERMINISTIC";
        if (plan instanceof FunctionSourcePlan source) {
            final RequirementFact sourceCall = source.getNonDeterministicFact();
            if (sourceCall != null) {
                offenderName = sourceCall.getName();
                offenderPosition = sourceCall.getPosition();
                return false;
            }
            if (source.hasExternalDataSource()) {
                offenderName = "external data source";
                offenderPosition = source.getPosition();
                return false;
            }
        }
        plan.visitReads(this);
        return offenderName == null;
    }

    @Override
    public int visitColumnId(int columnId, int position) {
        return columnId;
    }

    @Override
    public BoundExpression visitExpression(BoundExpression expression) {
        if (offenderName == null) {
            findOffender0(expression);
        }
        return expression;
    }

    private static CharSequence objectKind(SqlExecutionContext executionContext) {
        return executionContext.isLiveViewCompile() ? "live view" : "materialized view";
    }

    private boolean findOffender0(BoundExpression expression) {
        if (expression instanceof CursorExpression cursor) {
            cursor.getPlan().walkBottomUp(this);
        } else if (expression instanceof FunctionExpression call) {
            for (int i = call.getArgumentCount() - 1; i > -1; i--) {
                final BoundExpression argument = call.argumentAt(i);
                if (argument != null && findOffender0(argument)) {
                    return true;
                }
            }
            if ((call.getFunctionFlags() & offenderFlags) != 0) {
                offenderName = call.getName();
                offenderPosition = call.getPosition();
            }
        }
        return offenderName != null;
    }
}
