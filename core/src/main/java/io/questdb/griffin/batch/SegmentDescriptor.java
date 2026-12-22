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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The driver segment that is the source of a pipeline, as the stages over it see it: the handle under which they find
 * the segment of their execution, and the facts they plan with. The descriptor holds the descriptor of its table scan,
 * the descriptors of the stages of its drivers, its delivery and its facts, and builds the segment of each execution:
 * the scan and the stages of each of its drivers, as many as the execution runs when the segment is parallel, and one
 * otherwise. Owns the descriptors.
 * <p>
 * The scans of its executions read the table in the path the scan's read path chooses as the plan is described, see
 * {@link ReadPathPolicy}: the segment adds what its drivers read of the scan's frames, and what the consumers of the
 * segment's table scan read of them, see {@link #getTableScanHandle()}. Every execution of the plan reads the same way,
 * and the scan's node in EXPLAIN shows explicit reads, and the columns a late read reads for the rows the filter of the
 * segment's first predicate keeps, see {@link LateFilterSource}.
 */
final class SegmentDescriptor extends SourceDescriptor<DriverSegment> {
    private final int batchRowCount;
    private final CairoConfiguration configuration;
    private final BatchDelivery delivery;
    // how many drivers the plan describes the segment's drivers on, which EXPLAIN shows, and why, see #explain
    private final StageChoice choice;
    private final Handle<DriverSegment> handle = new Handle<>("driver segment");
    private final boolean isLocal;
    private final boolean isParallel;
    // the scan of a branch of a UNION whose lanes aggregate it reads ahead of the branch's turn
    private final boolean isSetScanAhead;
    private final RecordMetadata metadata;
    private final @Nullable BatchLatestPredicate.Descriptor predicate;
    // the stages of the preparation that reads the first observation, which anchors the SAMPLE BY grid of the drivers
    private final @Nullable ObjList<OperatorDescriptor<?>> preparation;
    private final @Nullable Handle<ObjList<BatchSampleByBucket>> sampleBuckets;
    private final TableScanDescriptor scan;
    private final ObjList<OperatorDescriptor<?>> stages;
    // what the stages of the drivers declare together
    private final ChainTraits traits;
    // EXPLAIN samples the index read of the scan of the table's frames, see #sampleIndex
    private boolean isIndexSampled;
    // the scan gives its rows their frame row ids, which a stage of the drivers or a consumer of the segment reads
    private boolean isTrackingFrameRows;
    // the consumer of the drivers' local build runs other builds meanwhile, see SegmentSpec#yieldEachStep
    private boolean isYieldingEachStep;
    // the handle under which an execution holds the scan of the table's frames that a consumer reads, or null
    private @Nullable Handle<TableScan> tableScanHandle;

    /**
     * The segment of the drivers of {@code stages} over {@code scan}, on as many drivers as {@code choice} chose, one or
     * each of an execution's, whose output {@code metadata} describes and which delivers it as {@code delivery}, or to
     * the local sinks of the drivers with {@code isLocal}. With {@code isTrackingFrameRows}, the last stage of the drivers reads the frame row id of
     * each row of the scan, see {@link TableScan.RowIds#FRAME}, which the stages before it pass on. {@code preparation}:
     * the stages over the scan of the preparation that reads the first observation of the execution, which anchors the
     * SAMPLE BY grid of the stages of the drivers that the execution holds under {@code sampleBuckets}, or null.
     * {@code predicate}: the candidate predicate of a latest read through the index that the drivers' sources evaluate,
     * or null. With {@code isSetScanAhead}, the segment is a branch of a UNION whose lanes aggregate the rows, which
     * the scan reads ahead of the branch's turn, see {@link SegmentSpec#readAheadInSet()}. Takes the descriptors.
     */
    SegmentDescriptor(CairoConfiguration configuration, TableScanDescriptor scan, ObjList<OperatorDescriptor<?>> stages,
                      RecordMetadata metadata, int batchRowCount, BatchDelivery delivery, StageChoice choice, boolean isLocal, boolean isTrackingFrameRows,
                      @Nullable ObjList<OperatorDescriptor<?>> preparation, @Nullable Handle<ObjList<BatchSampleByBucket>> sampleBuckets,
                      @Nullable BatchLatestPredicate.Descriptor predicate, boolean isSetScanAhead) {
        assert (preparation == null) || sampleBuckets != null;
        this.configuration = configuration;
        this.scan = scan;
        this.stages = stages;
        this.metadata = metadata;
        this.batchRowCount = batchRowCount;
        this.delivery = delivery;
        this.choice = choice;
        this.isParallel = choice.workers() > 1;
        this.isLocal = isLocal;
        this.isTrackingFrameRows = isTrackingFrameRows;
        this.preparation = preparation;
        this.sampleBuckets = sampleBuckets;
        this.predicate = predicate;
        this.isSetScanAhead = isSetScanAhead;
        this.traits = ChainTraits.ofDescribed(stages);
        assert !isTrackingFrameRows || ChainTraits.ofDescribed(stages, 0, stages.size() - 1).isStream()
                : "a driver stage drops the row ids its next stage reads";
        final ReadPathPolicy.ReadPath readPath = scan.getReadPath();
        if (isTrackingFrameRows) {
            readPath.require(ReadPathPolicy.Reason.FRAME_ROWS);
        }
        if (predicate != null) {
            // the candidates of a latest read come from the frames the index reads
            readPath.require(ReadPathPolicy.Reason.INDEX_READ);
        }
        if (preparation != null) {
            readPath.require(ReadPathPolicy.Reason.SAMPLE_ANCHOR);
        }
        // a filter whose predicate waits evaluates no row its consumer does not read, and a late read evaluates the rows
        // of a window whole
        readPath.readBySegment(scan.getMetadata(), stages.size() > 0 && stages.getQuick(0) instanceof FilterDescriptor filter
                && !filter.waitsForWal() ? filter.getLateColumns() : null);
    }

    /**
     * The stages of each of {@code driverCount} drivers of the execution of {@code scope}, which {@code stages}
     * describe, for a segment to take; the caller owns them. The execution builds them driver by driver, unless a test
     * reverses the order, see {@link BatchTestHooks#setLaneOrderReversed}.
     */
    static ObjList<ObjList<BatchOperator>> instantiateDrivers(ExecutionScope scope, ObjList<OperatorDescriptor<?>> stages, int driverCount)
            throws SqlException {
        final ObjList<ObjList<BatchOperator>> drivers = new ObjList<>(driverCount);
        final int stageCount = stages.size();
        for (int driver = 0; driver < driverCount; driver++) {
            drivers.add(new ObjList<>(stageCount));
        }
        try {
            if (scope.getExecutionContext().getCairoEngine().getBatchTestHooks().isLaneOrderReversed()) {
                for (int i = 0; i < stageCount; i++) {
                    for (int driver = driverCount - 1; driver >= 0; driver--) {
                        drivers.getQuick(driver).add(stages.getQuick(i).instantiate(scope, driver));
                    }
                }
            } else {
                for (int driver = 0; driver < driverCount; driver++) {
                    final ObjList<BatchOperator> operators = drivers.getQuick(driver);
                    for (int i = 0; i < stageCount; i++) {
                        operators.add(stages.getQuick(i).instantiate(scope, driver));
                    }
                }
            }
            return drivers;
        } catch (Throwable th) {
            BatchRuntime.freeDriverOperators(drivers, th);
            throw th;
        }
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeObjListBestEffort(null, stages);
        failure = Misc.freeObjListBestEffort(failure, preparation);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, scan));
    }

    /**
     * What EXPLAIN shows of the segment: the scan, as the segment's choice runs it, with the index read EXPLAIN samples,
     * then the stages of the drivers in order on the segment's drivers, then the segment's labels, the gather of the
     * drivers' output to the owner, if any. The stages of the preparation of a SAMPLE BY repeat those of the drivers,
     * which EXPLAIN shows once.
     */
    @Override
    ExplainNode explain() {
        ExplainNode node = scan.explain().choice(choice);
        if (isIndexSampled) {
            node.setAdaptiveIndex(tableScanHandle);
        }
        for (int i = 0, n = stages.size(); i < n; i++) {
            node = stages.getQuick(i).explain(node, choice.workers());
        }
        return explainOver(node, null);
    }

    Handle<DriverSegment> getHandle() {
        return handle;
    }

    /**
     * Gives the rows of the segment's scan their frame row ids, see {@link TableScan.RowIds#FRAME}, for a consumer of
     * the segment that reads them behind {@code consumerStages}, the stages between the segment and the consumer, and
     * keeps the scan on the frames, see {@link ReadPathPolicy.Reason#SCAN_FRAMES}. The ids reach the consumer
     * only through stages that pass the rows of their input on, which the plan checks here, as it describes the
     * consumer.
     */
    void requireFrameRowIds(ObjList<OperatorDescriptor<?>> consumerStages) {
        assert traits.isStream() && ChainTraits.ofDescribed(consumerStages).isStream()
                : "a stage drops the row ids a consumer of the segment reads";
        checkDescribing();
        scan.getReadPath().require(ReadPathPolicy.Reason.SCAN_FRAMES);
        isTrackingFrameRows = true;
    }

    /**
     * How the scans of the segment's executions read the table, see {@link ReadPathPolicy}.
     */
    ReadPathPolicy.ReadPath getReadPath() {
        return scan.getReadPath();
    }

    /**
     * Samples the index read of the segment's scan in the execution that renders EXPLAIN, which reads the scan of the
     * table's frames under the handle this returns, see {@link #getTableScanHandle}.
     */
    Handle<TableScan> sampleIndex() {
        checkDescribing();
        isIndexSampled = true;
        return getTableScanHandle();
    }

    /**
     * The handle under which each execution holds the scan of the table's frames of the segment, for a consumer that
     * reads that scan itself, which keeps the scan on the frames, see {@link ReadPathPolicy.Reason#SCAN_FRAMES}. Call
     * it as the plan is described.
     */
    Handle<TableScan> getTableScanHandle() {
        checkDescribing();
        scan.getReadPath().require(ReadPathPolicy.Reason.SCAN_FRAMES);
        if (tableScanHandle == null) {
            tableScanHandle = new Handle<>("table scan");
        }
        return tableScanHandle;
    }

    /**
     * Makes a consumer with a task wait that helps the drivers of the local build they collect return after each step:
     * the build is one of the builds of a segment, which the segment's start runs beside one another, see
     * {@link BatchHashBuilds}. Call it while the plan describes the segment.
     */
    void yieldEachStep() {
        checkDescribing();
        isYieldingEachStep = true;
    }

    /**
     * Builds the segment of the execution of {@code scope} and puts it in the scope under the descriptor's handle.
     */
    @Override
    DriverSegment build(ExecutionScope scope, int driver) throws SqlException {
        final DriverSegment instance = newSegment(scope);
        try {
            scope.put(handle, instance);
        } catch (Throwable th) {
            Misc.free(instance, th);
            throw th;
        }
        return instance;
    }

    /**
     * Whether the segment's output rows are the rows of its scan, every one of them in scan order: no index selects the
     * rows and the drivers project them, as {@link DriverSegment#getFrameScan()} reads it.
     */
    boolean isScanProjection() {
        return !scan.isIndexed() && traits.isProjection();
    }

    private DriverSegment newSegment(ExecutionScope scope) throws SqlException {
        final MorselScan morselScan = scan.instantiate(scope);
        // the frames that the drivers and the consumers of the segment's table scan read, which their read path keeps
        final TableScan tableScan = morselScan.getFrameScan();
        if (isTrackingFrameRows) {
            assert tableScan != null;
            tableScan.requestRowIds(TableScan.RowIds.FRAME);
        }
        final int driverCount = isParallel ? scope.getDriverCount() : 1;
        final ObjList<BatchLatestPredicate> predicates = predicate != null ? new ObjList<>(driverCount) : null;
        final SegmentSpec spec = new SegmentSpec();
        ObjList<ObjList<BatchOperator>> drivers = null;
        final DriverSegment built;
        try {
            for (int driver = 0; predicates != null && driver < driverCount; driver++) {
                predicates.add(predicate.instantiate(scope, driver));
            }
            drivers = instantiateDrivers(scope, stages, driverCount);
            if (isSetScanAhead) {
                spec.readAheadInSet();
            }
            if (isYieldingEachStep) {
                spec.yieldEachStep();
            }
            if (preparation != null) {
                assert tableScan != null;
                spec.prepare(sampleAnchor(scope, spec, tableScan));
            }
            built = new DriverSegment(configuration, morselScan, metadata, drivers, traits, predicates, batchRowCount, delivery, isLocal, spec);
        } catch (Throwable th) {
            Misc.free(spec, th);
            if (drivers != null) {
                BatchRuntime.freeDriverOperators(drivers, th);
            }
            Misc.freeObjList(predicates, th);
            Misc.free(morselScan, th);
            throw th;
        }
        if (tableScanHandle != null) {
            assert tableScan != null;
            try {
                scope.put(tableScanHandle, tableScan);
            } catch (Throwable th) {
                Misc.free(built, th);
                throw th;
            }
        }
        return built;
    }

    /**
     * The preparation of the execution of {@code scope} over its scan, which anchors the grid of the bucket stages of
     * the drivers of the segment of {@code spec}, see {@link BatchSampleByBucket.Anchor}. Its stages share nothing with
     * the drivers, and build as the first driver's, as the plan described them.
     */
    private BatchSampleByBucket.Anchor sampleAnchor(ExecutionScope scope, SegmentSpec spec, TableScan tableScan) throws SqlException {
        assert preparation != null && sampleBuckets != null;
        final ObjList<BatchOperator> operators = new ObjList<>(preparation.size());
        BatchSource rows = null;
        try {
            for (int i = 0, n = preparation.size(); i < n; i++) {
                operators.add(preparation.getQuick(i).instantiate(scope));
            }
            rows = new SerialScanSource(configuration, tableScan);
            return new BatchSampleByBucket.Anchor(spec, tableScan, new BatchPipeline(rows, operators), scope.get(sampleBuckets));
        } catch (Throwable th) {
            Misc.free(rows, th);
            Misc.freeObjList(operators, th);
            throw th;
        }
    }
}
