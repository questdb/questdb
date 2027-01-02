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

import io.questdb.griffin.SqlException;

/**
 * A pooled logical operation, borrowed until its compiler is reset.
 * Clearing a node releases its own references, never its inputs or expressions.
 */
public abstract sealed class LogicalPlan implements PlanFactSource
        permits GuardedReadPlan, HorizonJoinPlan, JoinPlan, LeafPlan, SetOperationPlan, UnaryPlan, WindowJoinPlan {
    public static final int UNSET_DERIVED_PROPERTIES = -1;
    public static final int UNSET_TIMESTAMP_INDEX = Integer.MIN_VALUE;
    private static final PlanVisitor FREEZE_PHYSICAL = plan -> {
        plan.freezePhysicalPropertiesNode();
        return TreeWalk.CONTINUE;
    };
    private static final PlanVisitor UNFREEZE_PHYSICAL = plan -> {
        plan.unfreezePhysicalPropertiesNode();
        return TreeWalk.CONTINUE;
    };
    private final OutputSchema output = new OutputSchema();
    private int cachedDerivedProperties = UNSET_DERIVED_PROPERTIES;
    private int cachedTimestampIndex = UNSET_TIMESTAMP_INDEX;
    private boolean isMaterialized;
    private boolean isNotMaterialized;
    private boolean isPhysicalFrozen;
    private boolean isSharedProducer;
    private int materializedCteId;
    private RowCopy outputCopy;
    private int position = -1;
    private RowOrder rowOrder = RowOrder.REQUIRED;
    private PlanStage stage;

    void ownNames() {
        output.ownNames();
    }

    @Override
    public void clear() {
        cachedDerivedProperties = UNSET_DERIVED_PROPERTIES;
        cachedTimestampIndex = UNSET_TIMESTAMP_INDEX;
        isMaterialized = false;
        isNotMaterialized = false;
        isPhysicalFrozen = false;
        isSharedProducer = false;
        materializedCteId = 0;
        output.clearAndTrim();
        outputCopy = null;
        position = -1;
        rowOrder = RowOrder.REQUIRED;
        stage = null;
    }

    /**
     * Marks every node of this plan tree as read-only for {@link PhysicalProperties} memoization and clears any
     * previously cached properties. Call only once physical planning is complete and no node or helper object in the
     * tree will mutate; pair with {@link #unfreezePhysicalProperties()} before mutating the plan again.
     */
    public void freezePhysicalProperties() {
        walkTopDown(FREEZE_PHYSICAL);
    }

    /**
     * The cached bit-packed physical properties derived while frozen, see {@link #freezePhysicalProperties()}, or
     * {@link #UNSET_DERIVED_PROPERTIES} when not cached.
     */
    public int getCachedDerivedProperties() {
        return cachedDerivedProperties;
    }

    /**
     * The cached designated timestamp index derived while frozen, see {@link #freezePhysicalProperties()}, or
     * {@link #UNSET_TIMESTAMP_INDEX} when not cached.
     */
    public int getCachedTimestampIndex() {
        return cachedTimestampIndex;
    }

    public OutputSchema getOutput() {
        return output;
    }

    /**
     * The copy of the node's rows its consumer reads, which operator planning records for a consumer that reads the
     * rows again or by row id; null when the consumer reads the node's own cursor. The copy is the node's factory as its
     * consumer sees it, so the physical properties of the node are those of the copy.
     */
    public RowCopy getOutputCopy() {
        checkPhysicalRead("LogicalPlan.outputCopy");
        return outputCopy;
    }

    public int getPosition() {
        return position;
    }

    /**
     * What the consumers of the plan require of the order of its rows, as order planning records it.
     */
    public RowOrder getRowOrder() {
        return rowOrder;
    }

    /**
     * The stage of the plan the node belongs to, which the optimiser records on every node once it verified the plan at
     * that stage, under {@link io.questdb.ParanoiaState#PLAN_PARANOIA_MODE}; null for a node it has not.
     */
    public PlanStage getStage() {
        return stage;
    }

    public int getMaterializedCteId() {
        return materializedCteId;
    }

    public void clearMaterialized() {
        isMaterialized = false;
        materializedCteId = 0;
    }

    public void clearSharedProducer() {
        isSharedProducer = false;
    }

    public void copyMaterializationFrom(LogicalPlan source) {
        if (source == this) {
            return;
        }
        if (source.isMaterialized) {
            if (!isMaterialized) {
                isMaterialized = true;
                isNotMaterialized = false;
                materializedCteId = source.materializedCteId;
            } else if (materializedCteId == 0) {
                materializedCteId = source.materializedCteId;
            }
        } else if (source.isNotMaterialized && !isMaterialized) {
            isNotMaterialized = true;
        }
    }

    public boolean isMaterialized() {
        return isMaterialized;
    }

    public boolean isNotMaterialized() {
        return isNotMaterialized;
    }

    /**
     * Whether a read of a physical fact of the node sees what physical planning recorded, null while it is undecided:
     * at every stage physical planning reads, see {@link PlanStage#isRewritten}, and at any stage outside paranoia,
     * which alone records the stage on the node, see {@link #getStage}.
     */
    public final boolean isPhysicalFactReadable() {
        return stage == null || stage.isRewritten();
    }

    /**
     * Whether this node is frozen for read-only {@link PhysicalProperties} memoization, see
     * {@link #freezePhysicalProperties()}.
     */
    public boolean isPhysicalFrozen() {
        return isPhysicalFrozen;
    }

    public boolean isSharedProducer() {
        return isSharedProducer;
    }

    public void markMaterialized() {
        isMaterialized = true;
    }

    public void markNotMaterialized() {
        isNotMaterialized = true;
    }

    public void markSharedProducer() {
        isSharedProducer = true;
    }

    public void setMaterializedCteId(int materializedCteId) {
        this.materializedCteId = materializedCteId;
    }

    /**
     * The input at {@code index}, from 0 to {@link #inputCount()} exclusive, never null: each plan requires its inputs
     * on entry, and a join counts only the steps that read an input.
     */
    public abstract LogicalPlan inputAt(int index);

    public abstract int inputCount();

    public abstract void replaceInput(int index, LogicalPlan input);

    /**
     * Replaces the input {@code input}, which the plan holds by identity, with {@code replacement}, and leaves the plan
     * as it is when they are the same node, so a {@link ForwardingPlan} derives its output again only over a new input.
     */
    public final void replaceInput(LogicalPlan input, LogicalPlan replacement) {
        if (replacement == input) {
            return;
        }
        boolean isReplaced = false;
        for (int i = 0, n = inputCount(); i < n; i++) {
            if (inputAt(i) == input) {
                replaceInput(i, replacement);
                isReplaced = true;
            }
        }
        assert isReplaced : "not an input of the plan";
    }

    /**
     * Rewrites the inputs of the plan, depth first, replacing each input the rewriter replaces, and then the plan;
     * returns the node that replaces the plan.
     */
    public final LogicalPlan rewriteBottomUp(PlanRewriter rewriter) throws SqlException {
        for (int i = 0, n = inputCount(); i < n; i++) {
            final LogicalPlan input = inputAt(i);
            final LogicalPlan rewritten = input.rewriteBottomUp(rewriter);
            if (rewritten != input) {
                replaceInput(i, rewritten);
            }
        }
        return rewriter.rewrite(this);
    }

    /**
     * Replaces each input of the plan with the node the rewriter returns for it, and keeps an input the rewriter
     * returns itself for, see {@link #replaceInput(LogicalPlan, LogicalPlan)}; the rewriter sees each input once, in
     * input order, and never the plan itself.
     */
    public final void rewriteInputs(PlanRewriter rewriter) throws SqlException {
        for (int i = 0, n = inputCount(); i < n; i++) {
            final LogicalPlan input = inputAt(i);
            final LogicalPlan rewritten = rewriter.rewrite(input);
            if (rewritten != input) {
                replaceInput(i, rewritten);
            }
        }
    }

    public void setOutputCopy(RowCopy outputCopy) {
        assert this.outputCopy == null || outputCopy == null : "the node's rows have a copy";
        this.outputCopy = outputCopy;
        cachedDerivedProperties = UNSET_DERIVED_PROPERTIES;
        cachedTimestampIndex = UNSET_TIMESTAMP_INDEX;
    }

    public void setPosition(int position) {
        this.position = position;
    }

    public void setRowOrder(RowOrder rowOrder) {
        checkRewritable("LogicalPlan.setRowOrder");
        this.rowOrder = rowOrder;
    }

    public void setStage(PlanStage stage) {
        this.stage = stage;
        isPhysicalFrozen = false;
        cachedDerivedProperties = UNSET_DERIVED_PROPERTIES;
        cachedTimestampIndex = UNSET_TIMESTAMP_INDEX;
    }

    /**
     * Clears the read-only physical-property memoization seal and drops cached values across this plan tree.
     */
    public void unfreezePhysicalProperties() {
        walkTopDown(UNFREEZE_PHYSICAL);
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        visitor.fact("cachedDerivedProperties", cachedDerivedProperties);
        visitor.fact("cachedTimestampIndex", cachedTimestampIndex);
        visitor.fact("isMaterialized", isMaterialized);
        visitor.fact("isNotMaterialized", isNotMaterialized);
        visitor.fact("isPhysicalFrozen", isPhysicalFrozen);
        visitor.fact("isSharedProducer", isSharedProducer);
        visitor.output("output", output);
        visitor.fact("outputCopy", outputCopy);
        visitor.fact("position", position);
        visitor.fact("rowOrder", rowOrder);
    }

    /**
     * Visits what the plan reads to compute its output column at {@code outputIndex}: the expression that computes the
     * column, or the input column it passes on under the same id. What the plan reads for all of its columns alike, such
     * as the predicate of a filter, the keys of a sort or the grid of a SAMPLE BY, see {@link #visitReads}, is no read
     * of one column. The visit only reads: the visitor returns what it visits, see {@link PlanExpressionVisitor}.
     */
    public abstract void visitOutputReads(int outputIndex, PlanExpressionVisitor visitor);

    @Override
    public void visitReads(PlanExpressionVisitor visitor) {
    }

    /**
     * Visits the inputs of the plan, depth first, and then the plan, so a visitor may rewrite a node whose inputs it
     * has visited; returns false when the visitor stops the walk.
     */
    public final boolean walkBottomUp(BottomUpPlanVisitor visitor) {
        for (int i = 0, n = inputCount(); i < n; i++) {
            final LogicalPlan input = inputAt(i);
            if (input != null && !input.walkBottomUp(visitor)) {
                return false;
            }
        }
        return visitor.visit(this);
    }

    /**
     * Visits the plan and then, unless the visitor skips them, its inputs, depth first; returns false when the
     * visitor stops the walk.
     */
    public final boolean walkTopDown(PlanVisitor visitor) {
        final TreeWalk action = visitor.visit(this);
        if (action == TreeWalk.STOP) {
            return false;
        }
        if (action == TreeWalk.CONTINUE) {
            for (int i = 0, n = inputCount(); i < n; i++) {
                final LogicalPlan input = inputAt(i);
                if (input != null && !input.walkTopDown(visitor)) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Fails, under paranoia, a read of the physical fact {@code fact} of a node at a stage before physical planning
     * decides it, see {@link #getStage} and {@link PlanStage#isRewritten}.
     */
    protected final void checkPhysicalRead(String fact) {
        PlanFacts.checkDecided(isPhysicalFactReadable(), fact);
    }

    /**
     * Fails, under paranoia, the rewrite {@code rewrite} of the inputs, the expressions or the order facts of a node at
     * a stage that fixes them, see {@link #getStage} and {@link PlanStage#isRewritten}.
     */
    protected final void checkRewritable(String rewrite) {
        PlanFacts.checkRewritable(stage, rewrite);
    }

    /**
     * Visits the read of the output column at {@code outputIndex} that the plan passes on from an input, which reads
     * the input column of the same id, see {@link #visitOutputReads}.
     */
    protected final void visitPassedRead(int outputIndex, PlanExpressionVisitor visitor) {
        visitor.visitColumnId(getOutput().getColumnId(outputIndex), -1);
    }

    void setCachedDerivedProperties(int properties) {
        this.cachedDerivedProperties = properties;
    }

    void setCachedTimestampIndex(int timestampIndex) {
        this.cachedTimestampIndex = timestampIndex;
    }

    private void freezePhysicalPropertiesNode() {
        isPhysicalFrozen = true;
        cachedDerivedProperties = UNSET_DERIVED_PROPERTIES;
        cachedTimestampIndex = UNSET_TIMESTAMP_INDEX;
    }

    private void unfreezePhysicalPropertiesNode() {
        isPhysicalFrozen = false;
        cachedDerivedProperties = UNSET_DERIVED_PROPERTIES;
        cachedTimestampIndex = UNSET_TIMESTAMP_INDEX;
    }
}
