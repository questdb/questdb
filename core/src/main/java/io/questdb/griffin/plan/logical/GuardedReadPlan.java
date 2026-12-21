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

import io.questdb.std.ObjectFactory;

import java.util.Objects;

/**
 * A read of one table through one of two plans, which each execution picks by the guard, a predicate that reads no
 * column: the filtered read when the guard is false, the open read, which returns every row the filtered one does, when
 * the guard is true or fails, see {@link io.questdb.griffin.engine.functions.bool.GuardedFilterFunctionFactory}. Each
 * read is planned on its own, so the filter serves the access path of the filtered read. The plan forwards the columns
 * of the open read; the filtered read pairs a column of its own with each, at the same index.
 */
public final class GuardedReadPlan extends LogicalPlan {
    public static final ObjectFactory<GuardedReadPlan> FACTORY = GuardedReadPlan::new;
    private LogicalPlan filtered;
    private BoundExpression guard;
    private LogicalPlan open;

    @Override
    public void clear() {
        super.clear();
        filtered = null;
        guard = null;
        open = null;
    }

    public void deriveOutput() {
        getOutput().copyFrom(open.getOutput());
    }

    public LogicalPlan getFiltered() {
        return filtered;
    }

    public BoundExpression getGuard() {
        return guard;
    }

    public LogicalPlan getOpen() {
        return open;
    }

    @Override
    public LogicalPlan inputAt(int index) {
        return switch (index) {
            case 0 -> filtered;
            case 1 -> open;
            default -> throw new IndexOutOfBoundsException("input index: " + index);
        };
    }

    @Override
    public int inputCount() {
        return 2;
    }

    public GuardedReadPlan of(LogicalPlan filtered, LogicalPlan open, BoundExpression guard, int position) {
        this.filtered = Objects.requireNonNull(filtered);
        this.open = Objects.requireNonNull(open);
        this.guard = Objects.requireNonNull(guard);
        deriveOutput();
        setPosition(position);
        return this;
    }

    @Override
    public void replaceInput(int index, LogicalPlan input) {
        checkRewritable("GuardedReadPlan.replaceInput");
        switch (index) {
            case 0 -> filtered = Objects.requireNonNull(input);
            case 1 -> open = Objects.requireNonNull(input);
            default -> throw new IndexOutOfBoundsException("input index: " + index);
        }
    }

    /**
     * An output column reads the column at its index in each input.
     */
    @Override
    public void visitOutputReads(int outputIndex, PlanExpressionVisitor visitor) {
        visitor.visitColumnId(filtered.getOutput().getColumnId(outputIndex), -1);
        visitPassedRead(outputIndex, visitor);
    }

    @Override
    public void visitReads(PlanExpressionVisitor visitor) {
        guard = PlanReads.expression(guard, visitor);
    }
}
