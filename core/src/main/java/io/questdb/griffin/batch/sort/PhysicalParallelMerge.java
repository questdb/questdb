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

package io.questdb.griffin.batch.sort;

import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BufferPool;
import io.questdb.griffin.batch.ChainTraits;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.join.FrameTable;
import io.questdb.griffin.batch.join.TableRows;
import io.questdb.griffin.batch.join.TimeSide;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.plan.PhysicalSegmentInput;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.plan.logical.LimitPlan;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * Physical segment input for {@link ParallelMergeInput}: merges {@code K >= 2} seekable table branches in timestamp order
 * (ascending or descending) across parallel drivers, each claiming disjoint time ranges from {@link MergeRanges} and
 * running a driver-local {@link BatchMerge}.
 * <p>
 * Owns its {@link Branch}es (tables and per-branch filter/projection/cast stages) and shares a stateless
 * {@link BatchCopier} across all executions and drivers.
 */
public final class PhysicalParallelMerge extends PhysicalSegmentInput {
    private final ObjList<Branch> branches;
    private final @Nullable LimitPlan briefLimit;
    private final BatchCopier copier;
    private final int drivers;
    private final boolean isAscending;
    private final boolean isRowPreserving;
    private final RecordMetadata metadata;
    private final int timestampIndex;
    private boolean isFixed;

    public PhysicalParallelMerge(ObjList<Branch> branches, RecordMetadata metadata, int timestampIndex, boolean isAscending, int drivers) {
        this(branches, metadata, timestampIndex, isAscending, drivers, null);
    }

    public PhysicalParallelMerge(
            ObjList<Branch> branches,
            RecordMetadata metadata,
            int timestampIndex,
            boolean isAscending,
            int drivers,
            @Nullable LimitPlan briefLimit
    ) {
        assert branches.size() >= 2;
        this.branches = branches;
        this.briefLimit = briefLimit;
        this.metadata = metadata;
        this.copier = BatchCopier.forExecution(metadata);
        this.timestampIndex = timestampIndex;
        this.isAscending = isAscending;
        this.drivers = drivers;
        boolean preserving = true;
        for (int i = 0, n = branches.size(); i < n; i++) {
            final Branch branch = branches.getQuick(i);
            if (!ChainTraits.ofPhysical(branch.stages).isRowPreserving()
                    || branch.table.getDictionaryConjuncts().size() > 0) {
                preserving = false;
                break;
            }
        }
        this.isRowPreserving = preserving;
    }

    @Override
    public boolean countsRows() {
        return isRowPreserving;
    }

    /**
     * Whether every branch keeps every row of its underlying table scan (no residual, filter stage, or
     * dictionary filter), enabling exact O(1) row counts and O(K log N) rank-window LIMIT seeks.
     */
    public boolean isRowPreserving() {
        return isRowPreserving;
    }

    @Override
    public void addTo(PipelineGraph graph, int reader, boolean isCollected) {
        for (int b = 0, nb = branches.size(); b < nb; b++) {
            final ObjList<PhysicalOperator<?>> stages = branches.getQuick(b).stages;
            for (int s = 0, ns = stages.size(); s < ns; s++) {
                stages.getQuick(s).addTo(graph, reader);
            }
        }
    }

    @Override
    protected SegmentInput build(ExecutionScope scope, int driver) throws SqlException {
        final int driverCount = scope.getDriverCount();
        final ObjList<ParallelMergeInput.Reader> readers = new ObjList<>(driverCount);
        try {
            for (int i = 0; i < driverCount; i++) {
                final int outer = scope.enterDriver(i);
                try {
                    readers.add(newReader(scope));
                } finally {
                    scope.enterDriver(outer);
                }
            }
            final ObjList<FrameTable> tables = new ObjList<>(branches.size());
            for (int b = 0, n = branches.size(); b < n; b++) {
                tables.add(branches.getQuick(b).table.getFrames(scope));
            }
            final LimitBounds limitBounds = briefLimit != null
                    ? PhysicalLimit.bounds(briefLimit, briefLimit.getChild().getOutput(), scope.getFunctionInstantiator(), scope.getExecutionContext())
                    : null;
            try {
                return new ParallelMergeInput(readers, tables, isAscending, ColumnType.isTimestampNano(metadata.getColumnType(timestampIndex)),
                        isFixed, isRowPreserving, copier.fixedRowBytes(), limitBounds);
            } catch (Throwable th) {
                Misc.free(limitBounds, th);
                throw th;
            }
        } catch (Throwable th) {
            Misc.freeObjList(readers, th);
            throw th;
        }
    }

    @Override
    public ExplainNode explain() {
        final ObjList<ExplainNode> children = new ObjList<>(branches.size());
        for (int i = 0, n = branches.size(); i < n; i++) {
            children.add(branches.getQuick(i).explain(drivers));
        }
        return explainOver(children, drivers);
    }

    @Override
    public boolean fixMorsels() {
        checkDescribing();
        isFixed = true;
        return true;
    }

    @Override
    protected void freeOwned() {
        CairoException.rethrowCleanupFailure(Misc.freeObjListBestEffort(null, branches));
    }

    private ParallelMergeInput.Reader newReader(ExecutionScope scope) throws SqlException {
        final int branchCount = branches.size();
        final ObjList<TableRows> branchRows = new ObjList<>(branchCount);
        final ObjList<BatchSource> branchSources = new ObjList<>(branchCount);
        final ObjList<ParallelMergeInput.SlicesHandle> slices = new ObjList<>(branchCount);
        final BufferPool pool = new BufferPool();
        final ExecutionMemory driverMemory = scope.getDriverMemory();
        try {
            for (int b = 0; b < branchCount; b++) {
                final TableRows rows = branches.getQuick(b).newRows(scope);
                branchRows.add(rows);
                branchSources.add(rows.getPipeline());
                slices.add(new ParallelMergeInput.SlicesHandle(rows.getTable().getTimeColumn(), driverMemory));
            }
            final BatchMerge merge = new BatchMerge(metadata, copier, branchSources, timestampIndex, isAscending, driverMemory, pool);
            merge.setOutputRetained(true);
            return new ParallelMergeInput.Reader(merge, branchRows, slices, pool);
        } catch (Throwable th) {
            Misc.freeObjList(slices, th);
            Misc.freeObjList(branchRows, th);
            pool.release(th);
            throw th;
        }
    }

    /**
     * One branch of a parallel ordered merge: its seekable table plus the filter, projection, and cast stages that run
     * inside each driver over that branch's slices. Owns both {@code table} and {@code stages}.
     */
    public record Branch(TimeSide.Table table, ObjList<PhysicalOperator<?>> stages) implements QuietCloseable {

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeObjListBestEffort(null, stages), table));
        }

        private ExplainNode explain(int drivers) {
            ExplainNode node = table.explain(drivers);
            for (int i = 0, n = stages.size(); i < n; i++) {
                node = stages.getQuick(i).explain(node, drivers);
            }
            return node;
        }

        private TableRows newRows(ExecutionScope scope) throws SqlException {
            final ObjList<BatchOperator> operators = new ObjList<>(stages.size());
            try {
                for (int i = 0, n = stages.size(); i < n; i++) {
                    operators.add(stages.getQuick(i).instantiate(scope));
                }
                return table.newRows(scope, operators);
            } catch (Throwable th) {
                Misc.freeObjList(operators, th);
                throw th;
            }
        }
    }
}
