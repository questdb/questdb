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

import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.ObjectFactory;
import io.questdb.std.ObjList;

public final class ProjectPlan extends UnaryPlan {
    public static final ObjectFactory<ProjectPlan> FACTORY = ProjectPlan::new;
    private final ObjList<BoundExpression> expressions = new ObjList<>();
    private final SortKeys requestedOrder = new SortKeys();
    private final IntList updateTargetTypes = new IntList();
    // per expression the most digits of its value and whether it can fail, empty until derived, see setValueFacts()
    private final IntList valueFacts = new IntList();
    private int distinctColumnCount = -1;
    private int distinctWindowColumnCount = -1;
    private boolean hasTimestampDeclaration;
    private boolean isCse;
    private boolean isImplied;
    private boolean isInputTimestampKept;
    private boolean isTimestampSuppressed;
    private int requestedOrderColumnId = -1;

    @Override
    public void clear() {
        super.clear();
        expressions.clear();
        requestedOrder.clear();
        updateTargetTypes.clear();
        valueFacts.clear();
        distinctColumnCount = -1;
        distinctWindowColumnCount = -1;
        hasTimestampDeclaration = false;
        isCse = false;
        isImplied = false;
        isInputTimestampKept = false;
        isTimestampSuppressed = false;
        requestedOrderColumnId = -1;
    }

    /**
     * Whether evaluating the expression at {@code index} can fail, see {@link #setValueFacts}.
     */
    public boolean canValueFail(int index) {
        assert hasValueFacts();
        return valueFacts.getQuick(2 * index + 1) != 0;
    }

    /**
     * Counts the distinct columns the projection selects as plain column references, and those of them that are
     * results of the window beneath it; {@code OrderPlanning}, the last optimiser pass, derives the counts once it has
     * dropped the sorts no consumer reads, and a projection that has none reads -1.
     */
    public void deriveColumnReferenceCounts(IntHashSet columnIds) {
        columnIds.clear();
        distinctColumnCount = 0;
        distinctWindowColumnCount = 0;
        final WindowPlan window = getChild() instanceof WindowPlan w ? w : null;
        final int firstWindowColumn = window == null ? -1 : window.getOutput().getColumnCount() - window.getFunctionColumnIds().size();
        for (int i = 0, n = expressions.size(); i < n; i++) {
            if (expressions.getQuick(i) instanceof ColumnExpression column && columnIds.add(column.getColumnId())) {
                distinctColumnCount++;
                if (window != null && window.getOutput().getColumnIndexById(column.getColumnId()) >= firstWindowColumn) {
                    distinctWindowColumnCount++;
                }
            }
        }
        columnIds.clear();
    }

    public int getDistinctColumnCount() {
        return distinctColumnCount;
    }

    public int getDistinctWindowColumnCount() {
        return distinctWindowColumnCount;
    }

    public ObjList<BoundExpression> getExpressions() {
        return expressions;
    }

    /**
     * The order the consumer of the projection would like its rows in.
     */
    public SortKeys getRequestedOrder() {
        return requestedOrder;
    }

    /**
     * The output column the consumer would like the rows ordered by in a single direction, or -1.
     */
    public int getRequestedOrderColumnId() {
        return requestedOrderColumnId;
    }

    public IntList getUpdateTargetTypes() {
        return updateTargetTypes;
    }

    /**
     * The most digits of a value of the expression at {@code index}, or -1, see {@link #setValueFacts}.
     */
    public int getValueDigits(int index) {
        assert hasValueFacts();
        return valueFacts.getQuick(2 * index);
    }

    public boolean hasTimestampDeclaration() {
        return hasTimestampDeclaration;
    }

    public boolean hasUpdateConversions() {
        return updateTargetTypes.size() > 0;
    }

    /**
     * Whether the batch planner derived the facts of every expression, see {@link #setValueFacts}.
     */
    public boolean hasValueFacts() {
        return valueFacts.size() == 2 * expressions.size();
    }

    /**
     * Whether {@code CommonSubexpressionElimination} inserted this projection to hold shared subtrees.
     */
    public boolean isCse() {
        return isCse;
    }

    public ProjectPlan markCse() {
        this.isCse = true;
        return this;
    }

    /**
     * True when the query text names none of the projection's columns: it stands for a bare table name, which SQL
     * reads as the table rather than as {@code SELECT *}, or the binder adds it over its input.
     */
    public boolean isImplied() {
        return isImplied;
    }

    /**
     * Whether the selection designates the timestamp its input designates, where its output designates none: operator
     * planning records it under a sort that designates a timestamp of its own, so the generator builds no factory that
     * only drops the input's, see {@link PlanToFactoryRules#isSortInputTimestampKept}.
     */
    public boolean isInputTimestampKept() {
        checkPhysicalRead("ProjectPlan.isInputTimestampKept");
        return isInputTimestampKept;
    }

    /**
     * Whether binding suppressed timestamp designation on this projection even when its input designates a
     * timestamp, so bottom-up timestamp derivation does not re-designate a column that binding rejected.
     */
    public boolean isTimestampSuppressed() {
        return isTimestampSuppressed;
    }

    public void markImplied() {
        isImplied = true;
    }

    public void markTimestampDeclaration() {
        hasTimestampDeclaration = true;
    }

    public void markTimestampSuppressed() {
        isTimestampSuppressed = true;
    }

    public ProjectPlan of(LogicalPlan input, int position) {
        configure(input, position);
        return this;
    }

    public void setInputTimestampKept(boolean isInputTimestampKept) {
        this.isInputTimestampKept = isInputTimestampKept;
    }

    public void setRequestedOrderColumnId(int requestedOrderColumnId) {
        checkRewritable("ProjectPlan.setRequestedOrderColumnId");
        this.requestedOrderColumnId = requestedOrderColumnId;
    }

    /**
     * Records what the batch planner derives of the values of the expression at {@code index}, in the order of the
     * expressions, once the optimiser has fixed them: the most {@code digits} of a decimal or an integer value, -1 when
     * nothing tells any, and whether evaluating the expression {@code canFail}.
     */
    public void setValueFacts(int index, int digits, boolean canFail) {
        assert valueFacts.size() == 2 * index;
        valueFacts.add(digits);
        valueFacts.add(canFail ? 1 : 0);
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        super.visitFacts(visitor);
        visitor.columnIds("requestedOrder", requestedOrder.getColumnIds());
        visitor.facts("requestedOrder", requestedOrder.getDirections());
        visitor.facts("updateTargetTypes", updateTargetTypes);
        visitor.fact("distinctColumnCount", distinctColumnCount);
        visitor.fact("distinctWindowColumnCount", distinctWindowColumnCount);
        visitor.fact("hasTimestampDeclaration", hasTimestampDeclaration);
        visitor.fact("isCse", isCse);
        visitor.fact("isImplied", isImplied);
        visitor.fact("isInputTimestampKept", isInputTimestampKept);
        visitor.fact("isTimestampSuppressed", isTimestampSuppressed);
        visitor.columnId("requestedOrderColumnId", requestedOrderColumnId);
        visitor.facts("valueFacts", valueFacts);
    }

    @Override
    public void visitOutputReads(int outputIndex, PlanExpressionVisitor visitor) {
        visitor.visitExpression(expressions.getQuick(outputIndex));
    }

    @Override
    public void visitReads(PlanExpressionVisitor visitor) {
        PlanReads.expressions(expressions, visitor);
    }
}
