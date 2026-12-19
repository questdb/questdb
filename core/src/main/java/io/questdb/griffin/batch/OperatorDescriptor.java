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

import org.jetbrains.annotations.Nullable;

/**
 * What a plan describes of an operator: the facts that the planners and the pipeline read before any execution builds
 * the operator, and how an execution builds the operator of each of its drivers, see {@link Described}.
 */
abstract class OperatorDescriptor<T extends BatchOperator> extends Described<T> {
    private @Nullable BatchTraits traits;

    /**
     * {@code traits}: what every operator the descriptor builds declares about its output, see
     * {@link BatchOperator#traits()}, or null where the first build learns them.
     */
    OperatorDescriptor(@Nullable BatchTraits traits) {
        this.traits = traits;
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
        assert traits != null : "the descriptor's first build learns its traits";
        return traits;
    }

    @Override
    boolean describes(T operator) {
        return operator.traits().equals(traits) && operator.hasDeferredProjection(false) == hasDeferredProjection(false)
                && operator.hasDeferredProjection(true) == hasDeferredProjection(true);
    }

    @Override
    void learn(T first) {
        if (traits == null) {
            traits = first.traits();
        }
    }
}
