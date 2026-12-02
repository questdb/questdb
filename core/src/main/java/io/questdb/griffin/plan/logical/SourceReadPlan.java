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
 * A decorrelation domain's read of the rows of the master input that defines its outer columns, its source, see
 * {@link ReadPlan}. The source is an input the join orders before the step that holds the read, so the generator
 * builds the source first and the join's cursor holds the source's cursor while the read's cursor lives. Only a pass
 * that relates the read to its source follows {@link #getSource()}: column pruning, which keeps the source columns the
 * read reads, operator planning and physical properties, which read the source's planned facts, the plan copier, the
 * verifiers and the generator. Source read inlining keeps a read only where a GROUP BY of the source serves it a
 * shared cursor, see {@link LogicalPlans#sharedReadTarget}, or where the generator could not build the source again
 * for it, see {@link LogicalPlans#isRereadable}; it replaces any other read with a copy of the source, which the later
 * passes plan like any other plan.
 */
public final class SourceReadPlan extends ReadPlan {
    public static final ObjectFactory<SourceReadPlan> FACTORY = SourceReadPlan::new;
    private JoinInput source;

    @Override
    public void clear() {
        super.clear();
        source = null;
    }

    public JoinInput getSource() {
        return source;
    }

    /**
     * The plan of the source input.
     */
    @Override
    public LogicalPlan getTarget() {
        return source.getInput();
    }

    public SourceReadPlan of(JoinInput source, int position) {
        this.source = source;
        setPosition(position);
        return this;
    }

    /**
     * Reads the copy of the source when the plan copier copies the join that holds both.
     */
    public void setSource(JoinInput source) {
        checkRewritable("SourceReadPlan.setSource");
        this.source = source;
    }

    @Override
    public void visitFacts(PlanFactRecorder visitor) {
        super.visitFacts(visitor);
        visitor.reference("source", source);
    }
}
