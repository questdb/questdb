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
 * A further consumer of a decorrelation domain the same LATERAL step built once, see {@link ReadPlan}: it defines one
 * output column for each outer column, each paired with the producer's column for the same outer column. Only a pass
 * that relates the read to its producer follows {@link #getProducer()}: access path planning, which plans the
 * producer where it first reaches it, operator planning and physical properties, which read the producer's planned
 * facts, the plan copier, the verifiers and the generator.
 */
public final class DomainReadPlan extends ReadPlan {
    public static final ObjectFactory<DomainReadPlan> FACTORY = DomainReadPlan::new;
    private AggregatePlan producer;

    @Override
    public void clear() {
        super.clear();
        producer = null;
    }

    public AggregatePlan getProducer() {
        return producer;
    }

    /**
     * The producer domain.
     */
    @Override
    public LogicalPlan getTarget() {
        return producer;
    }

    public DomainReadPlan of(AggregatePlan producer, int position) {
        this.producer = producer;
        setPosition(position);
        return this;
    }

    /**
     * Reads the producer of a copied read from the copy of the producer.
     */
    public void setProducer(AggregatePlan producer) {
        checkRewritable("DomainReadPlan.setProducer");
        this.producer = producer;
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        super.visitFacts(visitor);
        visitor.reference("producer", producer);
    }
}
