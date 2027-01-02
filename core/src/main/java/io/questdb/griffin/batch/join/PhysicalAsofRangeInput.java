/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

package io.questdb.griffin.batch.join;

import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferPool;
import io.questdb.griffin.batch.ChainTraits;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.kernel.NativeTimeJoins;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalSegmentInput;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of an {@link AsofRangeInput}: a keyed {@code ASOF} or {@code LT JOIN} over a left table side and
 * either a right table side ({@link PhysicalSpliceInput.TableSide}) or a single-stream ordered build side
 * ({@link PhysicalSpliceInput.BuildSide}).
 */
public final class PhysicalAsofRangeInput extends PhysicalSegmentInput {
    private final AsofSide asof;
    private final int drivers;
    private final boolean isOrdered;
    private final JoinKeyColumns keys;
    private final PhysicalSpliceInput.TableSide left;
    private final IntList masterColumns;
    private final PhysicalSpliceInput.Side right;
    private final TimeRight rightSpec;
    private boolean isFixed;
    // Owned native TableSpec when right is BuildSide (TableSide owns its own via FrameTable).
    private long ownedTableSpec;

    /**
     * Takes ownership of {@code left} and {@code right}.
     */
    public PhysicalAsofRangeInput(
            PhysicalSpliceInput.TableSide left,
            PhysicalSpliceInput.Side right,
            JoinKeyColumns keys,
            AsofSide asof,
            IntList masterColumns,
            TimeRight rightSpec,
            boolean isOrdered,
            int drivers
    ) {
        this.left = left;
        this.right = right;
        this.keys = keys;
        this.asof = asof;
        this.masterColumns = masterColumns;
        this.rightSpec = rightSpec;
        this.isOrdered = isOrdered;
        this.drivers = drivers;
        if (right instanceof PhysicalSpliceInput.BuildSide) {
            try {
                this.ownedTableSpec = rightSpec.createTableSpec(false);
            } catch (Throwable th) {
                Misc.free(right, th);
                Misc.free(left, th);
                throw th;
            }
        }
    }

    @Override
    public void addTo(PipelineGraph graph, int reader, boolean isCollected) {
        left.addTo(graph, reader);
        right.addTo(graph, reader);
    }

    @Override
    public boolean countsRows() {
        return right instanceof PhysicalSpliceInput.TableSide
                && left.table().countsRows()
                && ChainTraits.ofPhysical(left.stages()).isRowPreserving();
    }

    @Override
    public ExplainNode explain() {
        return explainOver(left.explain(drivers), right.explain(drivers));
    }

    @Override
    public boolean fixMorsels() {
        isFixed = true;
        return true;
    }

    @Override
    protected SegmentInput build(ExecutionScope scope, int driver) throws SqlException {
        final int driverCount = scope.getDriverCount();
        SpliceInput.SpliceBuild rightBuild = null;
        FrameTable leftTable = null;
        FrameTable rightTable = null;
        final ObjList<AsofRangeInput.Reader> readers = new ObjList<>(driverCount);
        try {
            if (right instanceof PhysicalSpliceInput.BuildSide bs) {
                rightBuild = bs.instantiate(scope);
            }
            leftTable = left.table().getFrames(scope);
            rightTable = right instanceof PhysicalSpliceInput.TableSide ts
                    ? ts.table().getFrames(scope)
                    : null;
            final long tableSpec = rightTable != null ? rightTable.getSpec() : ownedTableSpec;
            final int leftScanTimeCol = leftTable.getMetadata().getTimestampIndex();
            for (int i = 0; i < driverCount; i++) {
                final int outer = scope.enterDriver(i);
                try {
                    readers.add(newReader(scope, rightBuild, tableSpec, leftScanTimeCol));
                } finally {
                    scope.enterDriver(outer);
                }
            }
            return new AsofRangeInput(
                    readers,
                    leftTable,
                    rightTable,
                    rightBuild,
                    tableSpec,
                    left.sweep(),
                    right.sweep(),
                    asof,
                    masterColumns,
                    rightSpec.outputColumns().size(),
                    isOrdered,
                    isFixed,
                    scope.getMemory()
            );
        } catch (Throwable th) {
            Misc.freeObjList(readers, th);
            Misc.free(rightTable, th);
            Misc.free(leftTable, th);
            Misc.free(rightBuild, th);
            throw th;
        }
    }

    @Override
    protected void freeOwned() {
        if (ownedTableSpec != 0) {
            NativeTimeJoins.destroyTableSpec(ownedTableSpec);
            ownedTableSpec = 0;
        }
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(null, left), right));
    }

    private AsofRangeInput.Reader newReader(
            ExecutionScope scope,
            @Nullable SpliceInput.SpliceBuild rightBuild,
            long tableSpec,
            int leftScanTimeCol
    ) throws SqlException {
        TableRows leftRows = null;
        FrameReader rightFrameReader = null;
        BufferPool pool = null;
        BatchView output = null;
        try {
            leftRows = left.newRows(scope);
            if (right instanceof PhysicalSpliceInput.TableSide ts) {
                rightFrameReader = ts.table().newReader(scope);
            }
            // Pass the stream pipeline reference to every reader; NativeSweep is allocated lazily inside
            // openMorsel() only on whichever driver wins the solo TASK_STREAM_SWEEP claim (handles multi-phase
            // RIGHT/FULL JOIN where any driver 0..W-1 may win phase 0).
            final BatchPipeline rightStreamPipeline = rightBuild != null ? rightBuild.getStreamPipeline() : null;
            final JoinedColumns masterCols = new JoinedColumns(asof.metadata(), masterColumns);
            final JoinedColumns slaveCols = rightSpec.newColumns(asof.metadata());
            pool = new BufferPool();
            output = new BatchView(masterColumns.size() + slaveCols.getColumnCount(), BatchRuntime.BATCH_ROW_COUNT, pool);
            final TableRows leftRef = leftRows;
            final FrameReader rightRef = rightFrameReader;
            final BufferPool poolRef = pool;
            final BatchView outRef = output;
            leftRows = null;
            rightFrameReader = null;
            pool = null;
            output = null;
            return new AsofRangeInput.Reader(
                    leftRef,
                    leftScanTimeCol,
                    rightRef,
                    rightStreamPipeline,
                    left.sweep(),
                    right.sweep(),
                    keys,
                    tableSpec,
                    asof,
                    masterColumns,
                    masterCols,
                    slaveCols,
                    poolRef,
                    outRef,
                    scope.getDriverMemory()
            );
        } catch (Throwable th) {
            Misc.free(output, th);
            if (pool != null) {
                pool.release(th);
            }
            Misc.free(rightFrameReader, th);
            Misc.free(leftRows, th);
            throw th;
        }
    }
}
