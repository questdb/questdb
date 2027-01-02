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


package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.agg.PhysicalHashGroups;
import io.questdb.griffin.batch.expr.ExpressionPlanData;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * What a plan describes of an object that each execution builds, such as an operator, a source or a table scan: plan
 * facts only, fixed as the planner constructs the physical node, or, for the few that a consumer the planner describes
 * later decides, before the plan is described whole, see {@link #checkDescribing}, from which the node builds the
 * object of each driver of each execution, the first included, in the {@link ExecutionScope} of that execution, see
 * {@link #instantiate}. Every build lowers its expressions under the node's {@link ExpressionPlanData}, which
 * caches the calls lowering resolves; see physical-plan.md.
 */
public abstract class PhysicalNode<T extends QuietCloseable> implements QuietCloseable {
    private final ExpressionPlanData planData;
    // the labels that show the node in EXPLAIN, bottom up, which the planners add as they describe the plan, or null
    // for a node EXPLAIN shows as part of another, see #show
    private @Nullable ObjList<ExplainNode> labels;
    // the plan is described whole: an execution built the node's object, or EXPLAIN read the node, see #checkDescribing
    private volatile boolean isDescribed;
    // see #joinNext
    private boolean isPartOfNext;
    // the operation of the plan's EXPLAIN tree that the node is, or is part of, see #getStep
    private @Nullable ExplainNode step;

    public PhysicalNode() {
        this(new ExpressionPlanData());
    }

    /**
     * {@code planData}: the plan data under which the planner lowered the node's expressions as it constructed the node,
     * see {@link ExecutionScope#planProgram}, which every build reads.
     */
    public PhysicalNode(ExpressionPlanData planData) {
        this.planData = planData;
    }

    /**
     * The node of the tree EXPLAIN shows for {@code label}, see {@link #explainOver}: a copy, so that the labels the
     * node holds stay as the planners left them, which runs on {@code workers} drivers, or as many as the label says
     * where {@code workers} is 0.
     */
    private static ExplainNode labelOf(ExplainNode label, int workers) {
        final ExplainNode node = label.copyLabel();
        return workers > 0 ? node.workers(workers) : node;
    }

    @Override
    public final void close() {
        try {
            freeOwned();
        } finally {
            Misc.free(planData);
        }
    }

    /**
     * Frees what the physical node owns besides its plan data, nothing unless a subclass overrides it.
     */
    protected void freeOwned() {
    }

    /**
     * The object of driver {@code driver} of the execution of {@code scope}, which the caller owns.
     */
    public final T instantiate(ExecutionScope scope, int driver) throws SqlException {
        scope.onInstantiate();
        final T object = newInstance(scope, driver);
        assert describes(object) : getClass().getSimpleName() + " built an object other than it describes";
        return object;
    }

    public final T instantiate(ExecutionScope scope) throws SqlException {
        return instantiate(scope, 0);
    }

    /**
     * What EXPLAIN shows of the node over the trees of its inputs, {@code first} and {@code second} where not null: its
     * labels, the lowest over the inputs in order and each other over the one below, or its only input where no label
     * shows the node, as part of that input. The labels show their own workers.
     */
    public final ExplainNode explainOver(@Nullable ExplainNode first, @Nullable ExplainNode second) {
        return explainOver(first, second, 0);
    }

    /**
     * As {@link #explainOver(ExplainNode, ExplainNode)}, for a node that runs on {@code workers} drivers, which its
     * labels show, or 0 where they show their own.
     */
    public final ExplainNode explainOver(@Nullable ExplainNode first, @Nullable ExplainNode second, int workers) {
        isDescribed = true;
        if (labels == null) {
            assert first != null && second == null : getClass().getSimpleName() + " shows no label over its inputs";
            return isPartOfNext ? first : showAs(first);
        }
        ExplainNode node = labelOf(labels.getQuick(0), workers);
        if (first != null) {
            node.child(first);
        }
        if (second != null) {
            node.child(second);
        }
        return explainAbove(node, workers);
    }

    /**
     * What EXPLAIN shows of the node over the trees of {@code inputs}, see
     * {@link #explainOver(ExplainNode, ExplainNode, int)}.
     */
    public final ExplainNode explainOver(ObjList<ExplainNode> inputs, int workers) {
        isDescribed = true;
        assert labels != null : getClass().getSimpleName() + " shows no label over its inputs";
        final ExplainNode node = labelOf(labels.getQuick(0), workers);
        for (int i = 0, n = inputs.size(); i < n; i++) {
            node.child(inputs.getQuick(i));
        }
        return explainAbove(node, workers);
    }

    /**
     * The labels of the node other than its lowest, each over the one below, over {@code lowest}.
     */
    private ExplainNode explainAbove(ExplainNode lowest, int workers) {
        ExplainNode node = lowest;
        for (int i = 1, n = labels.size(); i < n; i++) {
            node = labelOf(labels.getQuick(i), workers).child(node);
        }
        return showAs(node);
    }

    /**
     * The operation of the plan's EXPLAIN tree whose work the objects of the node do, which is the topmost of the node's
     * labels, or null for a node that does the work of whichever operation runs it.
     */
    public final @Nullable ExplainNode getStep() {
        return step;
    }

    /**
     * Whether {@link #show} has attached at least one EXPLAIN label to this node.
     */
    public final boolean hasLabels() {
        return labels != null;
    }

    /**
     * Has the node, where it shows no label, do part of the work of the operation over it, as the stage that finds the
     * buckets of a SAMPLE BY does, rather than of its input's, as the filter that a scan shows does.
     */
    public final void joinNext() {
        checkDescribing();
        isPartOfNext = true;
    }

    /**
     * Marks this node as explained when an {@code explain()} override returns without calling {@link #explainOver}.
     */
    protected final void markExplained() {
        isDescribed = true;
    }

    /**
     * The node does the work of {@code operation} in the plan's EXPLAIN tree, and puts out its rows unless a node over it
     * is part of the operation too; returns the operation.
     */
    public final ExplainNode showAs(ExplainNode operation) {
        workFor(operation);
        operation.setEmitter(this);
        return operation;
    }

    /**
     * The node does work of {@code operation} in the plan's EXPLAIN tree, whose rows another node puts out.
     */
    public final void workFor(ExplainNode operation) {
        step = operation;
    }

    /**
     * Whether EXPLAIN shows the node itself, see {@link #show}.
     */
    public final boolean isShown() {
        return labels != null;
    }

    /**
     * Shows the node in EXPLAIN as {@code label}, above the labels that show it already, which the planners add as they
     * describe the plan; returns the label.
     */
    public final ExplainNode show(ExplainNode label) {
        checkDescribing();
        if (labels == null) {
            labels = new ObjList<>(1);
        }
        labels.add(label);
        return label;
    }

    /**
     * Checks that the planners still describe the plan, as every write of a node after its constructor does: once they are
     * done, the plan builds its first execution, see {@link PhysicalPlan}, and nothing changes a node afterwards.
     */
    public final void checkDescribing() {
        assert !isDescribed : getClass().getSimpleName() + " changed after the plan was described";
    }

    /**
     * A new object of driver {@code driver} of the execution of {@code scope}, which the caller owns, built under the
     * physical node's plan data. A physical node that another one owns, and whose object that one's object owns, is built so,
     * see {@link PhysicalHashGroups}.
     */
    public final T newInstance(ExecutionScope scope, int driver) throws SqlException {
        if (!isDescribed) {
            // the first execution, which the session that compiles the plan builds before it publishes the plan
            isDescribed = true;
        }
        final int outer = scope.enterDriver(driver);
        try (QuietCloseable ignored = scope.enter(planData)) {
            final T object = build(scope, driver);
            try {
                scope.onBuild(this, object);
            } catch (Throwable th) {
                Misc.free(object, th);
                throw th;
            }
            return object;
        } finally {
            scope.enterDriver(outer);
        }
    }

    /**
     * Builds the object of driver {@code driver} of the execution of {@code scope}, which the caller owns. Building
     * evaluates nothing, allocates no native memory and registers no wait: the object's open does.
     */
    protected abstract T build(ExecutionScope scope, int driver) throws SqlException;

    /**
     * Whether {@code object} declares what the physical node describes of it, which an assertion checks at each
     * instantiation.
     */
    protected boolean describes(T object) {
        return true;
    }
}
