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

import io.questdb.griffin.batch.BatchExecution;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;

/**
 * The plan of a sub-query that an expression of a parent plan reads, as the parent's generation described it: the
 * child plan, owned by the parent's plan, and the facts of its result. Each execution of the parent builds the
 * sub-query of each consumer from it, see {@link #instantiate}. The execution of the sub-query that an EXPLAIN of the
 * parent samples is the one the parent's execution records under {@link #getSampledExecution()}.
 */
public final class SubqueryPlan implements QuietCloseable {
    private final Handle<BatchExecution> sampledExecution = new Handle<>("sampled sub-query execution");
    private final boolean hasExternalDataSource;
    private final boolean hasNonNullTimestamp;
    private final boolean hasTableScanTimestamp;
    private final RecordMetadata metadata;
    private final ObjList<String> notes;
    private final PhysicalPlan plan;
    private final boolean pageFrames;
    private final LogicalPlan root;
    private final int scanDirection;

    /**
     * Takes {@code plan}, the plan of the sub-query whose logical plan is {@code root}.
     */
    SubqueryPlan(LogicalPlan root, PhysicalPlan plan, RecordMetadata metadata, ObjList<String> notes, int scanDirection,
                 boolean hasExternalDataSource, boolean hasTableScanTimestamp, boolean hasNonNullTimestamp, boolean pageFrames) {
        this.pageFrames = pageFrames;
        this.root = root;
        this.plan = plan;
        this.metadata = metadata;
        this.notes = notes;
        this.scanDirection = scanDirection;
        this.hasExternalDataSource = hasExternalDataSource;
        this.hasNonNullTimestamp = hasNonNullTimestamp;
        this.hasTableScanTimestamp = hasTableScanTimestamp;
    }

    @Override
    public void close() {
        plan.close();
    }

    /**
     * The handle under which an execution of the parent records an execution of the sub-query, the one its EXPLAIN
     * samples.
     */
    Handle<BatchExecution> getSampledExecution() {
        return sampledExecution;
    }

    public RecordMetadata getMetadata() {
        return metadata;
    }

    PhysicalPlan getPlan() {
        return plan;
    }

    public boolean hasExternalDataSource() {
        return hasExternalDataSource;
    }

    /**
     * A new factory of the sub-query over a new execution of the child plan, built in {@code scope}, the scope of the
     * sub-query in the instantiation of its parent; the factory does not own the plan.
     */
    BatchRecordCursorFactory instantiate(ExecutionScope scope) throws SqlException {
        return BatchRecordCursorFactory.ofSubquery(metadata, plan, plan.instantiate(scope), notes, scanDirection, hasExternalDataSource, hasTableScanTimestamp, hasNonNullTimestamp);
    }

    boolean isPageFrames() {
        return pageFrames;
    }

    boolean isPlanOf(LogicalPlan root, boolean pageFrames) {
        return this.root == root && this.pageFrames == pageFrames;
    }
}
