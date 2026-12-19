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

import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;

/**
 * The plan of a sub-query that an expression of a parent plan reads, as the parent's generation described it: the
 * child plan, owned by the parent's plan, and the facts of its result. Each execution of the parent builds the
 * sub-query of each consumer from it, see {@link #instantiate}, unless the child plan is not reusable, which makes the
 * parent generate each later execution again. The execution of the sub-query that an EXPLAIN of the parent samples is
 * the one the parent's execution records under {@link #getSampledExecution()}.
 */
final class SubqueryPlan implements QuietCloseable {
    private final Handle<BatchExecution> sampledExecution = new Handle<>("sampled sub-query execution");
    private final boolean hasCompiledFilter;
    private final boolean hasExternalDataSource;
    private final RecordMetadata metadata;
    private final ObjList<String> notes;
    private final BatchPlan plan;
    private final boolean ownsPlan;
    private final boolean pageFrames;
    private final LogicalPlan root;
    private final int scanDirection;

    /**
     * Takes {@code plan}, the plan of the sub-query whose logical plan is {@code root}.
     */
    SubqueryPlan(LogicalPlan root, BatchPlan plan, RecordMetadata metadata, ObjList<String> notes, int scanDirection,
                 boolean hasExternalDataSource, boolean hasCompiledFilter, boolean pageFrames) {
        this(root, plan, metadata, notes, scanDirection, hasExternalDataSource, hasCompiledFilter, pageFrames, true);
    }

    private SubqueryPlan(LogicalPlan root, BatchPlan plan, RecordMetadata metadata, ObjList<String> notes, int scanDirection,
                         boolean hasExternalDataSource, boolean hasCompiledFilter, boolean pageFrames, boolean ownsPlan) {
        this.pageFrames = pageFrames;
        this.ownsPlan = ownsPlan;
        this.root = root;
        this.plan = plan;
        this.metadata = metadata;
        this.notes = notes;
        this.scanDirection = scanDirection;
        this.hasExternalDataSource = hasExternalDataSource;
        this.hasCompiledFilter = hasCompiledFilter;
    }

    @Override
    public void close() {
        if (ownsPlan) {
            plan.close();
        }
    }

    /**
     * The handle under which an execution of the parent records an execution of the sub-query, the one its EXPLAIN
     * samples.
     */
    Handle<BatchExecution> getSampledExecution() {
        return sampledExecution;
    }

    /** A separate sampling handle for another consumer of the same reusable child plan. */
    SubqueryPlan forConsumer() {
        assert plan.isReusable();
        return new SubqueryPlan(root, plan, metadata, notes, scanDirection, hasExternalDataSource, hasCompiledFilter, pageFrames, false);
    }

    BatchPlan getPlan() {
        return plan;
    }

    /**
     * A new factory of the sub-query over a new execution of the child plan, built in {@code scope}, the scope of the
     * sub-query in the instantiation of its parent; the factory does not own the plan.
     */
    BatchRecordCursorFactory instantiate(ExecutionScope scope) throws SqlException {
        return BatchRecordCursorFactory.ofSubquery(metadata, plan, plan.instantiate(scope), notes, scanDirection, hasExternalDataSource,
                hasCompiledFilter);
    }

    boolean isPlanOf(LogicalPlan root, boolean pageFrames) {
        return this.root == root && this.pageFrames == pageFrames;
    }
}
