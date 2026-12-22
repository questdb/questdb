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

/**
 * What a plan describes of an operator: the facts that the planners and the pipeline read before any execution builds
 * the operator, and how an execution builds the operator of each of its drivers, see {@link Described}.
 */
abstract class OperatorDescriptor<T extends BatchOperator> extends Described<T> {
    private final BatchTraits traits;

    /**
     * {@code traits}: what every operator the descriptor builds declares about its output, see
     * {@link BatchOperator#traits()}.
     */
    OperatorDescriptor(BatchTraits traits) {
        this.traits = traits;
    }

    /**
     * {@code planData}: see {@link Described#Described(ExpressionPlanData)}.
     */
    OperatorDescriptor(ExpressionPlanData planData, BatchTraits traits) {
        super(planData);
        this.traits = traits;
    }

    /**
     * What EXPLAIN shows of the operator over {@code input}, the tree of its input: its labels, see
     * {@link #explainOver}, or the input where the operator shows as part of it. {@code workers}: the drivers that run
     * the operator, which its labels show, or 0 where they show their own.
     */
    ExplainNode explain(ExplainNode input, int workers) {
        return explainOver(input, null, workers);
    }

    /**
     * As {@link BatchOperator#hasDeferredProjection}, for the operator the descriptor builds.
     */
    boolean hasDeferredProjection(boolean hasDeferredInput) {
        return false;
    }

    /**
     * What the operator declares about its output, see {@link BatchOperator#traits()}: every operator the descriptor
     * builds declares the same.
     */
    final BatchTraits traits() {
        return traits;
    }

    @Override
    boolean describes(T operator) {
        return operator.traits().equals(traits) && operator.hasDeferredProjection(false) == hasDeferredProjection(false)
                && operator.hasDeferredProjection(true) == hasDeferredProjection(true);
    }
}
