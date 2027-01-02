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

import io.questdb.cairo.ColumnType;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.ObjectFactory;
import org.jetbrains.annotations.Nullable;

import java.util.Objects;

public final class SetOperationPlan extends LogicalPlan {
    public static final ObjectFactory<SetOperationPlan> FACTORY = SetOperationPlan::new;
    private final IntList castTypes = new IntList();
    private final IntList symbolColumns = new IntList();
    private boolean isCastRequired;
    private boolean isEncoded;
    private boolean isHeadShared;
    private boolean isMerged;
    private boolean isSymbolRestorationRequired;
    private LogicalPlan left;
    private SetOperationKind operation;
    private LogicalPlan right;
    private int requestedOrderColumnId = -1;
    private SortDirection requestedOrderDirection;
    private SortPlan.Algorithm rightBranchSort;
    private int rightPosition = -1;
    private CharSequence runtimeFilterHint;

    @Override
    void ownNames() {
        super.ownNames();
        runtimeFilterHint = Chars.toString(runtimeFilterHint);
    }

    @Override
    public void clear() {
        super.clear();
        left = null;
        right = null;
        operation = null;
        castTypes.clear();
        isCastRequired = false;
        isEncoded = false;
        isHeadShared = false;
        isMerged = false;
        isSymbolRestorationRequired = false;
        requestedOrderColumnId = -1;
        requestedOrderDirection = null;
        rightBranchSort = null;
        rightPosition = -1;
        runtimeFilterHint = null;
        symbolColumns.clear();
    }

    /**
     * The index of the output column the operation designates: the left branch's designated timestamp for EXCEPT and
     * INTERSECT, which emit a subset of the left branch's rows in its order, unless they cast the branches; -1 for a
     * UNION and for a cast.
     */
    public int derivedTimestampIndex() {
        return operation.isUnion() || isCastRequired ? -1 : left.getOutput().getTimestampIndex();
    }

    /**
     * The type of each output column after the branches are cast, see {@link #isCastRequired()}: the type a UNION
     * restores as SYMBOL is the STRING it casts to, and without casts each type is the left branch's.
     */
    public IntList getCastTypes() {
        return castTypes;
    }

    public LogicalPlan getLeft() {
        return left;
    }

    public SetOperationKind getOperation() {
        return operation;
    }

    /**
     * The output column the consumer would like the rows ordered by, or -1.
     */
    public int getRequestedOrderColumnId() {
        return requestedOrderColumnId;
    }

    /**
     * The direction of {@link #getRequestedOrderColumnId()}, or null when the consumer names none.
     */
    public SortDirection getRequestedOrderDirection() {
        return requestedOrderDirection;
    }

    public LogicalPlan getRight() {
        return right;
    }

    /**
     * How the generator sorts the right branch of a UNION ALL into the requested timestamp order, or null when it
     * does not sort it.
     */
    public SortPlan.Algorithm getRightBranchSort() {
        checkPhysicalRead("SetOperationPlan.rightBranchSort");
        return rightBranchSort;
    }

    public int getRightPosition() {
        return rightPosition;
    }

    /**
     * The {@code runtime_filter} hint arguments in scope when binding creates this set operation, or null when no query
     * block declares one. {@code SetOperationLowering} propagates it when INTERSECT or EXCEPT lowers to a hash join.
     */
    public @Nullable CharSequence getRuntimeFilterHint() {
        return runtimeFilterHint;
    }

    public IntList getSymbolColumns() {
        return symbolColumns;
    }

    @Override
    public LogicalPlan inputAt(int index) {
        return switch (index) {
            case 0 -> left;
            case 1 -> right;
            default -> throw new IndexOutOfBoundsException("input index: " + index);
        };
    }

    @Override
    public int inputCount() {
        return 2;
    }

    /**
     * True when the operation casts the columns of both branches to {@link #getCastTypes()}, see
     * {@link io.questdb.griffin.plan.logical.SetOperationCasts#recordCasts}.
     */
    public boolean isCastRequired() {
        return isCastRequired;
    }

    /**
     * Whether the sort of the right branch of a merged UNION ALL, see {@link #getRightBranchSort()}, compares encoded
     * keys: sorting by encoded keys is enabled; the branch sorts by its designated timestamp alone, which always
     * encodes.
     */
    public boolean isEncoded() {
        checkPhysicalRead("SetOperationPlan.isEncoded");
        return isEncoded;
    }

    /**
     * Whether a source read builds the set operation again and reads its left input, the head of the source's set
     * operations, through a shared cursor of the factory the generator built for the head, see
     * {@link SourceReadPlan#getSharedHead()}; the generator then shares the head's factory.
     */
    public boolean isHeadShared() {
        checkPhysicalRead("SetOperationPlan.isHeadShared");
        return isHeadShared;
    }

    /**
     * True when the UNION ALL merges its branches, each in the requested timestamp order, instead of concatenating
     * them; operator planning decides it.
     */
    public boolean isMerged() {
        checkPhysicalRead("SetOperationPlan.isMerged");
        return isMerged;
    }

    public boolean isSymbolRestorationRequired() {
        return isSymbolRestorationRequired;
    }

    /**
     * True when every UNION ALL branch has a designated timestamp and the first one is the requested order column.
     */
    public boolean isTimestampOrderPushable(int orderIndex) {
        LogicalPlan plan = this;
        while (plan instanceof SetOperationPlan union && union.operation == SetOperationKind.UNION_ALL) {
            if (union.right.getOutput().getTimestampIndex() < 0) {
                return false;
            }
            plan = union.left;
        }
        return plan.getOutput().getTimestampIndex() == orderIndex;
    }

    /**
     * Makes a UNION the UNION ALL of its branches, whose duplicates an operator above removes.
     */
    public void keepDuplicates() {
        checkRewritable("SetOperationPlan.keepDuplicates");
        assert operation.isUnion();
        operation = SetOperationKind.UNION_ALL;
    }

    public SetOperationPlan of(LogicalPlan left, LogicalPlan right, SetOperationKind operation, int leftPosition, int rightPosition, boolean isSymbolRestorationRequired) {
        this.left = Objects.requireNonNull(left);
        this.right = Objects.requireNonNull(right);
        this.operation = Objects.requireNonNull(operation);
        this.rightPosition = rightPosition;
        this.isSymbolRestorationRequired = isSymbolRestorationRequired;
        setPosition(leftPosition);
        return this;
    }

    @Override
    public void replaceInput(int index, LogicalPlan input) {
        checkRewritable("SetOperationPlan.replaceInput");
        switch (index) {
            case 0 -> left = Objects.requireNonNull(input);
            case 1 -> right = Objects.requireNonNull(input);
            default -> throw new IndexOutOfBoundsException("input index: " + index);
        }
    }

    /**
     * Makes a UNION return as SYMBOL each column that all its branches read as SYMBOL, which one that continues into the
     * next operation of its chain returns as STRING.
     */
    public void restoreSymbols() {
        checkRewritable("SetOperationPlan.restoreSymbols");
        assert operation.isUnion();
        isSymbolRestorationRequired = true;
        for (int i = 0, n = symbolColumns.size(); i < n; i++) {
            getOutput().setColumnType(symbolColumns.getQuick(i), ColumnType.SYMBOL);
        }
    }

    /**
     * Reindexes symbol restoration after retaining original output ordinals, in ascending order;
     * {@code remappedSymbolColumns} is a temporary list. The caller records the cast facts of the retained columns
     * again, see {@link io.questdb.griffin.plan.logical.SetOperationCasts#recordCasts}.
     */
    public void retainColumns(IntList retainedColumnIndexes, IntList remappedSymbolColumns) {
        checkRewritable("SetOperationPlan.retainColumns");
        remappedSymbolColumns.clear();
        for (int i = 0, n = retainedColumnIndexes.size(); i < n; i++) {
            if (symbolColumns.binarySearchUniqueList(retainedColumnIndexes.getQuick(i)) >= 0) {
                remappedSymbolColumns.add(i);
            }
        }
        symbolColumns.clear();
        symbolColumns.addAll(remappedSymbolColumns);
    }

    public void setHeadShared(boolean isHeadShared) {
        this.isHeadShared = isHeadShared;
    }

    public void setCastRequired(boolean isCastRequired) {
        this.isCastRequired = isCastRequired;
    }

    public void setMerge(boolean isMerged, SortPlan.Algorithm rightBranchSort) {
        setMerge(isMerged, rightBranchSort, false);
    }

    public void setMerge(boolean isMerged, SortPlan.Algorithm rightBranchSort, boolean isEncoded) {
        assert rightBranchSort != null || !isEncoded;
        this.isMerged = isMerged;
        this.rightBranchSort = rightBranchSort;
        this.isEncoded = isEncoded;
    }

    public void setRequestedOrder(int columnId, SortDirection direction) {
        checkRewritable("SetOperationPlan.setRequestedOrder");
        requestedOrderColumnId = columnId;
        requestedOrderDirection = direction;
    }

    public void setRuntimeFilterHint(@Nullable CharSequence runtimeFilterHint) {
        this.runtimeFilterHint = runtimeFilterHint;
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        super.visitFacts(visitor);
        visitor.facts("castTypes", castTypes);
        visitor.facts("symbolColumns", symbolColumns);
        visitor.fact("isCastRequired", isCastRequired);
        visitor.fact("isEncoded", isEncoded);
        visitor.fact("isHeadShared", isHeadShared);
        visitor.fact("isMerged", isMerged);
        visitor.fact("isSymbolRestorationRequired", isSymbolRestorationRequired);
        visitor.fact("operation", operation);
        visitor.columnId("requestedOrderColumnId", requestedOrderColumnId);
        visitor.fact("requestedOrderDirection", requestedOrderDirection);
        visitor.fact("rightBranchSort", rightBranchSort);
        visitor.fact("rightPosition", rightPosition);
        visitor.fact("runtimeFilterHint", runtimeFilterHint);
    }

    /**
     * An output column reads the column at its index in each input.
     */
    @Override
    public void visitOutputReads(int outputIndex, PlanExpressionVisitor visitor) {
        for (int i = 0, n = inputCount(); i < n; i++) {
            visitor.visitColumnId(inputAt(i).getOutput().getColumnId(outputIndex), -1);
        }
    }

}
