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

import io.questdb.griffin.batch.BatchDelivery;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.PhysicalHandOut;
import io.questdb.griffin.batch.SegmentRows;
import io.questdb.griffin.batch.SegmentSpec;
import io.questdb.griffin.batch.scan.PhysicalScanInput;
import io.questdb.griffin.batch.scan.ReadPathPolicy;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * The description of a driver segment, see {@link DriverSegment}: the rows its drivers put out, see
 * {@link PhysicalSegmentRows}, and how they reach the consumer. The stages of the plan over the segment find the
 * segment of their execution under its handle. Owns the rows.
 */
public final class PhysicalSegment extends PhysicalSource<DriverSegment> {
    private final CairoConfiguration configuration;
    private final BatchDelivery delivery;
    private final Handle<DriverSegment> handle = new Handle<>("driver segment");
    private final boolean isLocal;
    private final RecordMetadata metadata;
    private final PhysicalSegmentRows rows;
    // the last stage of the drivers hands the rows out, see #handOut
    private boolean isHandingOut;

    /**
     * The segment whose drivers put out {@code rows}, rows of {@code metadata}, which take {@code delivery}, or the local
     * sinks of the drivers with {@code isLocal}. Takes {@code rows}.
     */
    PhysicalSegment(CairoConfiguration configuration, PhysicalSegmentRows rows, RecordMetadata metadata, BatchDelivery delivery, boolean isLocal) {
        this.configuration = configuration;
        this.rows = rows;
        this.metadata = metadata;
        this.delivery = delivery;
        this.isLocal = isLocal;
        joinNext();
    }

    @Override
    public void addTo(PipelineGraph graph, int reader) {
        addRowsTo(graph, graph.add(reader));
    }

    /**
     * Whether an execution tells the number of the segment's rows without reading them, see
     * {@link PhysicalSegmentRows#countsRows()}.
     */
    public boolean countsRows() {
        return rows.countsRows();
    }

    /**
     * What EXPLAIN shows of the segment: the rows of its drivers, then the segment's labels, the gather of the drivers'
     * output on the consumer, if any. The drivers that hand the rows out run what reads them, too.
     */
    @Override
    public ExplainNode explain() {
        final ExplainNode node = rows.explain();
        return explainOver(isHandingOut ? node : node.startSegment(), null);
    }

    @TestOnly
    PhysicalSegmentRows getRows() {
        return rows;
    }

    @Override
    protected void freeOwned() {
        Misc.free(rows);
    }

    /**
     * Has every execution cut what the drivers read into the same morsels, see {@link PhysicalSegmentInput#fixMorsels};
     * false for an input that cannot.
     */
    boolean fixMorsels() {
        checkDescribing();
        return rows.getInput().fixMorsels();
    }

    public Handle<DriverSegment> getHandle() {
        return handle;
    }

    /**
     * How the scans of the segment's executions read the table, see {@link ReadPathPolicy}, or null for a segment that
     * reads no table.
     */
    ReadPathPolicy.@Nullable ReadPath getReadPath() {
        return rows.getInput() instanceof PhysicalScanInput scan ? scan.getReadPath() : null;
    }

    /**
     * The handle under which each execution holds the scan that the segment reads, see
     * {@link PhysicalScanInput#getTableScanHandle}.
     */
    Handle<TableScan> getTableScanHandle() {
        return ((PhysicalScanInput) rows.getInput()).getTableScanHandle();
    }

    /**
     * Adds the pipelines that compute what the drivers read to {@code graph}, where the drivers run {@code pipeline}.
     */
    void addRowsTo(PipelineGraph graph, int pipeline) {
        rows.addTo(graph, pipeline, isLocal);
    }

    /**
     * Whether a consumer may read columns of the rows after it took the rows, see {@link DriverSegment#retainScanRows}.
     */
    boolean canReadLate() {
        return PhysicalSegmentRows.canReadLate(rows.getInput(), rows.getTraits());
    }

    /**
     * The drivers that the plan describes the segment on.
     */
    int getDrivers() {
        return rows.getDrivers();
    }

    /**
     * Has the drivers hand their rows out through {@code stage}, their last one, which the segment takes.
     */
    void handOut(PhysicalHandOut stage) {
        assert isLocal;
        checkDescribing();
        rows.addLast(stage);
        isHandingOut = true;
    }

    /**
     * Whether a consumer may choose the rows it reads by their place in the scan, see
     * {@link PhysicalSegmentRows#isScanProjection()}.
     */
    boolean isScanProjection() {
        return rows.isScanProjection();
    }

    /**
     * Requests a pinned table reader snapshot on an underlying scan so negative {@code LIMIT -N} tail scans can open
     * a reverse cursor at the same transaction snapshot.
     */
    void requireTailSnapshot() {
        checkDescribing();
        if (rows.getInput() instanceof PhysicalScanInput scan) {
            scan.requireTailSnapshot();
        }
    }

    @Override
    public @Nullable PhysicalScanInput rowIdScan() {
        return rows.getTraits().isKeepingRowIds() ? rows.getInput().rowIdScan() : null;
    }

    /**
     * Builds the segment of the execution of {@code scope} and puts it in the scope under this node's handle.
     */
    @Override
    protected DriverSegment build(ExecutionScope scope, int driver) throws SqlException {
        final SegmentRows driven = rows.build(scope, new SegmentSpec());
        final DriverSegment built;
        try {
            built = new DriverSegment(configuration, driven, metadata, delivery, isLocal);
        } catch (Throwable th) {
            Misc.free(driven, th);
            throw th;
        }
        try {
            scope.put(handle, built);
        } catch (Throwable th) {
            Misc.free(built, th);
            throw th;
        }
        return built;
    }
}
