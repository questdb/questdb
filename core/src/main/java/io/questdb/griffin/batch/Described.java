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


package io.questdb.griffin.batch;

import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * What a plan describes of an object that each execution builds, such as an operator, a source or a table scan: plan
 * facts only, fixed as the planner constructs the descriptor, or, for the few that a consumer the planner describes
 * later decides, before the plan is described whole, see {@link #checkDescribing}, from which the descriptor builds the
 * object of each driver of each execution, the first included, in the {@link ExecutionScope} of that execution, see
 * {@link #instantiate}. Every build lowers its expressions under the descriptor's {@link ExpressionPlanData}, which
 * caches the calls lowering resolves; see physical-plan.md.
 */
abstract class Described<T extends QuietCloseable> implements QuietCloseable {
    private final ExpressionPlanData planData;
    // the labels that show the node in EXPLAIN, bottom up, which the planners add as they describe the plan, or null
    // for a node EXPLAIN shows as part of another, see #show
    private @Nullable ObjList<ExplainNode> labels;
    // the plan is described whole and took its EXPLAIN tree, which reads every node, see #checkDescribing
    private boolean isExplained;

    Described() {
        this(new ExpressionPlanData());
    }

    /**
     * {@code planData}: the plan data under which the planner lowered the node's expressions as it constructed the node,
     * see {@link ExecutionScope#planProgram}, which every build reads.
     */
    Described(ExpressionPlanData planData) {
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
     * Frees what the descriptor owns besides its plan data, nothing unless a descriptor says otherwise.
     */
    void freeOwned() {
    }

    /**
     * The object of driver {@code driver} of the execution of {@code scope}, which the caller owns, completed with what
     * the execution has only once it instantiates, see {@link #adopt}.
     */
    final T instantiate(ExecutionScope scope, int driver) throws SqlException {
        scope.onInstantiate();
        final T object = adopt(scope, newInstance(scope, driver));
        assert describes(object) : getClass().getSimpleName() + " built an object other than it describes";
        return object;
    }

    final T instantiate(ExecutionScope scope) throws SqlException {
        return instantiate(scope, 0);
    }

    /**
     * What EXPLAIN shows of the node over the trees of its inputs, {@code first} and {@code second} where not null: its
     * labels, the lowest over the inputs in order and each other over the one below, or its only input where no label
     * shows the node, as part of that input. The labels show their own workers.
     */
    final ExplainNode explainOver(@Nullable ExplainNode first, @Nullable ExplainNode second) {
        return explainOver(first, second, 0);
    }

    /**
     * As {@link #explainOver(ExplainNode, ExplainNode)}, for a node that runs on {@code workers} drivers, which its
     * labels show, or 0 where they show their own.
     */
    final ExplainNode explainOver(@Nullable ExplainNode first, @Nullable ExplainNode second, int workers) {
        isExplained = true;
        if (labels == null) {
            assert first != null && second == null : getClass().getSimpleName() + " shows no label over its inputs";
            return first;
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
    final ExplainNode explainOver(ObjList<ExplainNode> inputs, int workers) {
        isExplained = true;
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
        return node;
    }

    /**
     * Shows the node in EXPLAIN as {@code label}, above the labels that show it already, which the planners add as they
     * describe the plan; returns the label.
     */
    final ExplainNode show(ExplainNode label) {
        checkDescribing();
        if (labels == null) {
            labels = new ObjList<>(1);
        }
        labels.add(label);
        return label;
    }

    /**
     * Checks that the planners still describe the plan, as every write of a node after its constructor does: the plan
     * reads the whole tree for EXPLAIN once they are done, see {@link BatchPlan}, before it builds an execution, and
     * nothing changes a node afterwards.
     */
    final void checkDescribing() {
        assert !isExplained : getClass().getSimpleName() + " changed after the plan was described";
    }

    /**
     * A new object of driver {@code driver} of the execution of {@code scope}, which the caller owns, built under the
     * descriptor's plan data. A descriptor that another one owns, and whose object that one's object owns, is built so,
     * see {@link AggregateDescriptor}.
     */
    final T newInstance(ExecutionScope scope, int driver) throws SqlException {
        try (QuietCloseable ignored = scope.enter(planData, scalarResults(scope))) {
            return build(scope, driver);
        }
    }

    /**
     * Completes {@code object}, an object the descriptor built for the execution of {@code scope}, with what the
     * execution has only once it instantiates the descriptor, such as the driver segment the object reads; returns it,
     * and frees it on failure.
     */
    T adopt(ExecutionScope scope, T object) throws SqlException {
        return object;
    }

    /**
     * Builds the object of driver {@code driver} of the execution of {@code scope}, which the caller owns. Building
     * evaluates nothing, allocates no native memory and registers no wait: the object's open does.
     */
    abstract T build(ExecutionScope scope, int driver) throws SqlException;

    /**
     * Whether {@code object} declares what the descriptor describes of it, which an assertion checks at each
     * instantiation.
     */
    boolean describes(T object) {
        return true;
    }

    /**
     * The results of scalar sub-queries that the drivers of the execution of {@code scope} share, or null, as
     * {@link FilterDescriptor} shares them.
     */
    ExpressionPlanData.@Nullable ScalarResults scalarResults(ExecutionScope scope) throws SqlException {
        return null;
    }
}
