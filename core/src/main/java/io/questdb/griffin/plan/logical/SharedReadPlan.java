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

/**
 * A further consumer of a plan that the query holds twice, see {@link ReadPlan}: sub-plan sharing keeps the first copy,
 * the producer, in its place and has the read stand where the other copy stood, with the columns of that copy. Only
 * the batch engine, which computes the producer once for all of its consumers, runs such a read.
 */
public final class SharedReadPlan extends ReadPlan {
    public static final ObjectFactory<SharedReadPlan> FACTORY = SharedReadPlan::new;
    private LogicalPlan producer;

    @Override
    public void clear() {
        super.clear();
        producer = null;
    }

    /**
     * The plan whose rows the read reads, which stands in the same tree.
     */
    @Override
    public LogicalPlan getTarget() {
        return producer;
    }

    public SharedReadPlan of(LogicalPlan producer, int position) {
        this.producer = producer;
        setPosition(position);
        return this;
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        super.visitFacts(visitor);
        visitor.reference("producer", producer);
    }
}
