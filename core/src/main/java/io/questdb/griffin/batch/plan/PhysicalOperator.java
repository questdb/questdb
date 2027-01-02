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

import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.HandedOutRows;
import io.questdb.griffin.batch.SegmentSpec;
import io.questdb.griffin.batch.expr.ExpressionPlanData;
import io.questdb.griffin.SqlException;
import io.questdb.std.ObjList;

/**
 * What a plan describes of an operator: the facts that the planners and the pipeline read before any execution builds
 * the operator, and how an execution builds the operator of each of its drivers, see {@link PhysicalNode}.
 */
public abstract class PhysicalOperator<T extends BatchOperator> extends PhysicalNode<T> {
    private final BatchTraits traits;

    /**
     * {@code traits}: what every operator the physical node builds declares about its output, see
     * {@link BatchOperator#traits()}.
     */
    public PhysicalOperator(BatchTraits traits) {
        this.traits = traits;
    }

    /**
     * {@code planData}: see {@link PhysicalNode#PhysicalNode(ExpressionPlanData)}.
     */
    public PhysicalOperator(ExpressionPlanData planData, BatchTraits traits) {
        super(planData);
        this.traits = traits;
    }

    /**
     * Has the stages of {@code operators} from {@code start} on, which one operation lowers to, do its work where only
     * the last of them shows it, see {@link #joinNext}.
     */
    static void joinLast(ObjList<PhysicalOperator<?>> operators, int start) {
        for (int i = start, n = operators.size() - 1; i < n; i++) {
            operators.getQuick(i).joinNext();
        }
    }

    /**
     * Adds the pipelines that compute what the operator reads besides its input to {@code graph}, where pipeline
     * {@code reader} runs the operator: none unless a subclass overrides it.
     */
    public void addTo(PipelineGraph graph, int reader) {
    }

    /**
     * What EXPLAIN shows of the operator over {@code input}, the tree of its input: its labels, see
     * {@link #explainOver}, or the input where the operator shows as part of it. {@code workers}: the drivers that run
     * the operator, which its labels show, or 0 where they show their own.
     */
    public ExplainNode explain(ExplainNode input, int workers) {
        return explainOver(input, null, workers);
    }

    /**
     * Builds what the operators share that the drivers of a segment run as their stage {@code stage}, before any of them,
     * and adds it to {@code spec}, the spec of the segment: nothing unless a subclass overrides it.
     */
    public void buildShared(ExecutionScope scope, SegmentSpec spec, int stage) throws SqlException {
    }

    /**
     * Whether evaluating this operator out of global merge order can alter row errors or observable side effects.
     * Pure symbol dictionary interning never fails on row data and stays eligible for parallel ordered merges.
     */
    public boolean canFailMergeOrder() {
        return !traits.canReadAhead();
    }

    /**
     * As {@link BatchOperator#hasDeferredProjection}, for the operator the physical node builds.
     */
    public boolean hasDeferredProjection(boolean hasDeferredInput) {
        return false;
    }

    /**
     * Whether the operator keeps batches of its input past the call that hands them to it, see
     * {@link BatchOperator#retainsInput()}, or frames of a table that it looks up, see {@link BatchOperator#looksUpFrames()}:
     * then no driver of another segment can run it, see {@link HandedOutRows}.
     */
    public boolean keepsBatches() {
        return false;
    }

    /**
     * What the operator declares about its output, see {@link BatchOperator#traits()}: every operator the physical node
     * builds declares the same.
     */
    public final BatchTraits traits() {
        return traits;
    }

    @Override
    protected boolean describes(T operator) {
        return operator.traits().equals(traits) && operator.hasDeferredProjection(false) == hasDeferredProjection(false)
                && operator.hasDeferredProjection(true) == hasDeferredProjection(true)
                && (operator.retainsInput() || operator.looksUpFrames()) == keepsBatches();
    }
}
