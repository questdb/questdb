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

package io.questdb.griffin.batch.scan;

import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.SegmentInput;
import io.questdb.griffin.batch.expr.PhysicalDynamicFilter;
import io.questdb.griffin.batch.expr.PhysicalFilter;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.griffin.batch.plan.PhysicalOperator;
import io.questdb.griffin.batch.plan.PhysicalSegmentInput;
import io.questdb.griffin.batch.plan.PipelineGraph;
import io.questdb.griffin.batch.plan.StageChoice;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of a scan that the drivers of a segment read, see {@link ScanInput}. The scans of its executions read
 * the table in the path the scan's read path chooses as the plan is described, see {@link ReadPathPolicy}: the input
 * adds what its drivers read of the scan's frames, and what the consumers of the segment's table scan read of them, see
 * {@link #getTableScanHandle()}. Every execution of the plan reads the same way, and the scan's node in EXPLAIN shows
 * explicit reads, and the columns a late read reads for the rows the filter of the segment's first predicate keeps, see
 * {@link LateFilterSource}. Owns its physical nodes.
 */
public final class PhysicalScanInput extends PhysicalSegmentInput {
    // the most rows of a batch of the scan
    private final int batchRowCount;
    private final StageChoice choice;
    private final CairoConfiguration configuration;
    // the candidate predicate of a latest read through the index that the drivers' sources evaluate, or null
    private final @Nullable PhysicalLatestPredicate predicate;
    private final PhysicalTableScan scan;
    // the morsels do not depend on the drivers, see #fixMorsels
    private boolean hasFixedMorsels;
    // the scan counts its frames from its own end, see #fixEnd
    private boolean isEndFixed;
    // EXPLAIN samples the index read of the scan of the table's frames, see #sampleIndex
    private boolean isIndexSampled;
    // the scan gives its rows their frame row ids, which a stage of the drivers or a consumer of the segment reads
    private boolean isTrackingFrameRows;
    // the handle under which an execution holds the scan of the table's frames that a consumer reads, or null
    private @Nullable Handle<TableScan> tableScanHandle;

    /**
     * Every row of {@code scan}, which the drivers {@code choice} chose read. Takes {@code scan}.
     */
    public PhysicalScanInput(CairoConfiguration configuration, PhysicalTableScan scan, StageChoice choice) {
        this(configuration, scan, null, BatchRuntime.BATCH_ROW_COUNT, choice);
    }

    /**
     * The rows of {@code scan} in batches of {@code batchRowCount} rows at most, which the drivers {@code choice} chose
     * read. {@code predicate}: the candidate predicate of a latest read through the index that the drivers' sources
     * evaluate, or null. Takes the physical nodes.
     */
    public PhysicalScanInput(CairoConfiguration configuration, PhysicalTableScan scan, @Nullable PhysicalLatestPredicate predicate,
                        int batchRowCount, StageChoice choice) {
        this.configuration = configuration;
        this.scan = scan;
        this.predicate = predicate;
        this.batchRowCount = batchRowCount;
        this.choice = choice;
        if (predicate != null) {
            // the candidates of a latest read come from the frames the index reads
            scan.getReadPath().require(ReadPathPolicy.Reason.INDEX_READ);
        }
    }

    /**
     * Has every execution cut the partitions into the same frames, whatever its drivers, see
     * {@link PhysicalTableScan#fixFrames}. The drivers share the rows of a frame in morsels of any size.
     */
    public void fixFrames() {
        scan.fixFrames();
    }

    /**
     * How the scans of the executions read the table, see {@link ReadPathPolicy}.
     */
    public ReadPathPolicy.ReadPath getReadPath() {
        return scan.getReadPath();
    }

    /**
     * The handle under which each execution holds the scan of the table's frames, for a consumer that reads that scan
     * itself, which keeps the scan on the frames, see {@link ReadPathPolicy.Reason#SCAN_FRAMES}. Call it as the plan is
     * described.
     */
    public Handle<TableScan> getTableScanHandle() {
        checkDescribing();
        scan.getReadPath().require(ReadPathPolicy.Reason.SCAN_FRAMES);
        if (tableScanHandle == null) {
            tableScanHandle = new Handle<>("table scan");
        }
        return tableScanHandle;
    }

    /**
     * The type of the scan's native designated timestamp column, see {@link PhysicalTableScan#getNativeTimestampType()}.
     */
    public int getNativeTimestampType() {
        return scan.getNativeTimestampType();
    }

    /**
     * The scan's native designated timestamp column index when its first timestamp can be peeked without scanning rows,
     * or -1 otherwise.
     */
    public int nativeTimestampOriginColumn() {
        return predicate == null && !scan.hasRuntimeFilters() ? scan.nativeTimestampOriginColumn() : -1;
    }

    /**
     * Whether an index selects the rows of the scan.
     */
    public boolean isIndexed() {
        return scan.isIndexed();
    }

    /**
     * Samples the index read of the scan in the execution that renders EXPLAIN, which reads the scan of the table's
     * frames under the handle this returns, see {@link #getTableScanHandle}.
     */
    public Handle<TableScan> sampleIndex() {
        checkDescribing();
        isIndexSampled = true;
        return getTableScanHandle();
    }

    /**
     * Gives the rows of the scan their frame row ids, see {@link TableScan.RowIds#FRAME}, which a stage or a consumer of
     * the drivers reads as {@code reason} says.
     */
    public void trackFrameRows(ReadPathPolicy.Reason reason) {
        checkDescribing();
        scan.getReadPath().require(reason);
        isTrackingFrameRows = true;
    }

    /**
     * Has the scan, whose frame row ids a consumer reads, count its frames from its own end, whatever rows a LIMIT takes,
     * see {@link TableScan#fixEnd}.
     */
    public void fixEnd() {
        checkDescribing();
        isEndFixed = true;
    }

    @Override
    public boolean fixMorsels() {
        fixFrames();
        hasFixedMorsels = true;
        return true;
    }

    @Override
    public PhysicalScanInput rowIdScan() {
        return this;
    }

    @Override
    protected SegmentInput build(ExecutionScope scope, int driver) throws SqlException {
        final MorselScan morselScan = scan.instantiate(scope);
        ObjList<BatchLatestPredicate> predicates = null;
        try {
            // the frames that the drivers and the consumers of the scan read, which its read path keeps
            final TableScan tableScan = morselScan.getFrameScan();
            if (isTrackingFrameRows) {
                assert tableScan != null;
                tableScan.requestRowIds(TableScan.RowIds.FRAME);
                if (isEndFixed) {
                    tableScan.fixEnd();
                }
            }
            if (predicate != null) {
                final int driverCount = choice.isParallel() ? scope.getDriverCount() : 1;
                predicates = new ObjList<>(driverCount);
                for (int i = 0; i < driverCount; i++) {
                    predicates.add(predicate.instantiate(scope, i));
                }
            }
            if (tableScanHandle != null) {
                scope.put(tableScanHandle, tableScan);
            }
            return new ScanInput(configuration, morselScan, predicates, batchRowCount, hasFixedMorsels);
        } catch (Throwable th) {
            Misc.freeObjList(predicates, th);
            Misc.free(morselScan, th);
            throw th;
        }
    }

    @Override
    public void addTo(PipelineGraph graph, int reader, boolean isCollected) {
        scan.recordRuntimeFilterConsumers(graph, reader);
    }

    /**
     * Whether the drivers read every row of the table's frames: no index or dynamic runtime filter selects the rows.
     */
    @Override
    public boolean countsRows() {
        return !scan.isIndexed() && !scan.hasRuntimeFilters();
    }

    /**
     * What EXPLAIN shows of the scan, as its choice runs it, with the index read EXPLAIN samples.
     */
    @Override
    public ExplainNode explain() {
        markExplained();
        final ExplainNode node = showAs(scan.explain().choice(choice));
        if (isIndexSampled) {
            node.setAdaptiveIndex(tableScanHandle);
        }
        return node;
    }

    @Override
    public void feed(ObjList<PhysicalOperator<?>> stages) {
        final io.questdb.std.IntHashSet lateColumns;
        if (stages.size() == 0) {
            lateColumns = null;
        } else if (stages.getQuick(0) instanceof PhysicalFilter filter) {
            lateColumns = filter.getLateColumns();
        } else if (stages.getQuick(0) instanceof PhysicalDynamicFilter rf) {
            lateColumns = rf.getLateColumns();
        } else {
            lateColumns = null;
        }
        scan.getReadPath().readBySegment(scan.getMetadata(), lateColumns);
    }

    @Override
    protected void freeOwned() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(null, predicate), scan));
    }

    @Override
    public void requireFrames(ReadPathPolicy.Reason reason) {
        checkDescribing();
        scan.getReadPath().require(reason);
    }
}
