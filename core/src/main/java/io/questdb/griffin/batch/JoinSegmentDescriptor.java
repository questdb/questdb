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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The description of the driver segment of the steps of a join: the drivers read a table scan, or the batches of a
 * serial stage through a fan-out, which may be the probing input of the first hash step's build, and run the stages of
 * the first chain, the segment's probes. The rows of each RIGHT or FULL step that nothing matched follow every row of
 * the segment, from a segment of their own whose drivers emit them from ranges of the step's build or copy and run the
 * stages of the steps after it, see {@link UnmatchedRows.Outer}. Each execution builds the input, the builds of the
 * hash steps and the copies of the block join steps, by handle, then the segments, with as many drivers as it runs
 * when the segment is parallel and one otherwise, and the stages of each driver, which find the builds and copies
 * under their handles whatever the order they are built in, and the preparation of the builds and copies before the
 * segment starts, see {@link BatchHashBuilds} and {@link CopyPreparation}. The segment over the input owns the builds
 * and copies, which it frees after the segments of the unmatched rows, see {@link SegmentSpec#own}. The descriptor
 * owns its descriptors.
 */
final class JoinSegmentDescriptor extends SourceDescriptor<BatchSource> {
    private final @Nullable HashBuildsDescriptor builds;
    // what the stages of each chain declare together
    private final ObjList<ChainTraits> chainTraits;
    // the stages of each driver: over the segment's input, then over the ranges of each unmatched rows' segment
    private final ObjList<ObjList<OperatorDescriptor<?>>> chains;
    private final CairoConfiguration configuration;
    // the copies of the block join steps, and the step of each
    private final ObjList<BlockJoinDescriptor.Copy> copies;
    private final IntList copySteps;
    // the copy whose rows, with the scan's, the segment of a single block join step counts, or null
    private final @Nullable Handle<BatchBlockJoin.Table> countedCopy;
    private final BatchDelivery delivery;
    // the serial stage behind the fan-out, a pipeline or the build of the first hash step, which owns its probing input
    private final @Nullable SourceDescriptor<?> fanIn;
    private final @Nullable RecordMetadata fanInMetadata;
    private final boolean isCountedScanPreserved;
    private final boolean isLocal;
    private final boolean isParallel;
    // the drivers the plan describes the segment on, which EXPLAIN shows its steps on
    private final int shownDrivers;
    // the partial counts of the drivers of a counting last step, which count the rows its probes would join, or null
    private final @Nullable MatchCounts matchCounts;
    private final RecordMetadata metadata;
    // the steps of the RIGHT and FULL steps, whose unmatched rows follow every row before them, in step order
    private final IntList outerSteps;
    private final Handle<DriverSegment> probes;
    // the column of the ranges of the rows nothing matched, see UnmatchedRows.Ranges
    private final GenericRecordMetadata ranges = new GenericRecordMetadata();
    private final @Nullable JoinScan scan;
    // the builds of the hash steps that the segment builds, all but the one of a first step that owns the fan-out's
    // input, in step order
    private final ObjList<HashBuildDescriptor> stepBuilds;
    private final ObjList<Unmatched> unmatched;

    private JoinSegmentDescriptor(CairoConfiguration configuration, @Nullable JoinScan scan, @Nullable SourceDescriptor<?> fanIn,
                                  @Nullable RecordMetadata fanInMetadata, ObjList<ObjList<OperatorDescriptor<?>>> chains, ObjList<Unmatched> unmatched,
                                  @Nullable HashBuildsDescriptor builds, ObjList<HashBuildDescriptor> stepBuilds, ObjList<BlockJoinDescriptor.Copy> copies,
                                  IntList copySteps, @Nullable Handle<BatchBlockJoin.Table> countedCopy, boolean isCountedScanPreserved,
                                  @Nullable MatchCounts matchCounts, RecordMetadata metadata, BatchDelivery delivery, boolean isLocal, int drivers,
                                  Handle<DriverSegment> probes) {
        assert (scan == null) != (fanIn == null) && chains.size() == unmatched.size() + 1 && (countedCopy == null || scan != null);
        this.configuration = configuration;
        this.scan = scan;
        this.fanIn = fanIn;
        this.fanInMetadata = fanInMetadata;
        this.chains = chains;
        this.chainTraits = new ObjList<>(chains.size());
        for (int i = 0, n = chains.size(); i < n; i++) {
            chainTraits.add(ChainTraits.ofDescribed(chains.getQuick(i)));
        }
        this.unmatched = unmatched;
        this.builds = builds;
        this.stepBuilds = stepBuilds;
        this.copies = copies;
        this.copySteps = copySteps;
        this.countedCopy = countedCopy;
        this.isCountedScanPreserved = isCountedScanPreserved;
        this.matchCounts = matchCounts;
        this.metadata = metadata;
        this.delivery = delivery;
        this.isLocal = isLocal;
        this.isParallel = drivers > 1;
        this.shownDrivers = drivers;
        this.probes = probes;
        this.outerSteps = new IntList(unmatched.size());
        for (int i = 0, n = unmatched.size(); i < n; i++) {
            outerSteps.add(unmatched.getQuick(i).step);
        }
        ranges.add(new TableColumnMetadata("lo", ColumnType.LONG));
    }

    /**
     * The segment of the steps of a join, whose drivers read {@code scan}, or the batches of {@code fanIn}, rows of
     * {@code fanInMetadata}, when null. {@code chains}: the stages of the drivers over the segment's input, then those
     * over the ranges of each of {@code unmatched}, the operator that emits the rows first. {@code builds}: the builds
     * the segment prepares before it starts, or null, of which it builds {@code stepBuilds}, and {@code fanIn} the
     * other; {@code copies} the copies of its block join steps, of the steps {@code copySteps}. {@code countedCopy}:
     * the copy of the only step of a segment over a scan whose rows the segment counts with the scan's, keeping each
     * scan row nothing matched when {@code isCountedScanPreserved}, or null.
     * {@code matchCounts}: the partial counts of the drivers whose last step counts the rows it would join, or null. The
     * drivers' output, rows of {@code metadata}, takes {@code delivery}, or the local sinks of the drivers' last stages
     * when {@code isLocal}. On more than one of the {@code drivers} the plan describes, the segment runs as many drivers
     * as each execution, and one otherwise. The execution finds the segment of the drivers over the segment's input under {@code probes}. Takes
     * the descriptors.
     */
    static JoinSegmentDescriptor ofJoin(CairoConfiguration configuration, @Nullable JoinScan scan, @Nullable SourceDescriptor<?> fanIn,
                                        @Nullable RecordMetadata fanInMetadata, ObjList<ObjList<OperatorDescriptor<?>>> chains, ObjList<Unmatched> unmatched,
                                        @Nullable HashBuildsDescriptor builds, ObjList<HashBuildDescriptor> stepBuilds, ObjList<BlockJoinDescriptor.Copy> copies,
                                        IntList copySteps, @Nullable Handle<BatchBlockJoin.Table> countedCopy, boolean isCountedScanPreserved,
                                        @Nullable MatchCounts matchCounts, RecordMetadata metadata, BatchDelivery delivery, boolean isLocal, int drivers,
                                        Handle<DriverSegment> probes) {
        return new JoinSegmentDescriptor(configuration, scan, fanIn, fanInMetadata, chains, unmatched, builds, stepBuilds, copies, copySteps, countedCopy,
                isCountedScanPreserved, matchCounts, metadata, delivery, isLocal, drivers, probes);
    }

    /**
     * What EXPLAIN shows of the segment: the scan of its drivers or the serial stage behind them, then the stages of the
     * drivers' own chain in order, the steps of the join with their builds and copies, then the segment's labels. The
     * chains of the rows nothing matched run the same steps, which EXPLAIN shows once.
     */
    @Override
    ExplainNode explain() {
        ExplainNode node = scan != null ? scan.explain() : fanIn.explain();
        final ObjList<OperatorDescriptor<?>> stages = chains.getQuick(0);
        for (int i = 0, n = stages.size(); i < n; i++) {
            node = stages.getQuick(i).explain(node, shownDrivers);
        }
        return explainOver(node, null);
    }

    @Override
    public void close() {
        Throwable failure = null;
        for (int i = 0, n = chains.size(); i < n; i++) {
            failure = Misc.freeObjListBestEffort(failure, chains.getQuick(i));
        }
        failure = Misc.freeObjListBestEffort(failure, stepBuilds);
        failure = Misc.freeObjListBestEffort(failure, copies);
        failure = Misc.freeBestEffort(failure, fanIn);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, scan));
    }

    /**
     * The segment of the drivers over the segment's input, followed by the rows nothing matched of each RIGHT or FULL
     * step, with the preparation of the builds and copies, for the execution of {@code scope}, which the caller owns.
     */
    @Override
    BatchSource build(ExecutionScope scope, int driver) throws SqlException {
        final int drivers = isParallel ? scope.getDriverCount() : 1;
        // the spec of the segment over the input, then of each segment of unmatched rows, which the preparation of the
        // copies reaches before the segments exist
        final ObjList<SegmentSpec> specs = new ObjList<>(1 + unmatched.size());
        for (int i = 0, n = unmatched.size(); i <= n; i++) {
            specs.add(new SegmentSpec());
        }
        int built = 0;
        BatchSource source = null;
        try {
            source = probes(scope, drivers, specs);
            built++;
            for (int i = 0, n = unmatched.size(); i < n; i++) {
                final DriverSegment emitted = emitted(scope, i, drivers, specs.getQuick(i + 1));
                built++;
                source = new UnmatchedRows.Outer(source, emitted);
            }
            if (matchCounts != null) {
                matchCounts.count(scope);
            }
            return source;
        } catch (Throwable th) {
            Misc.free(source, th);
            // the segments own the specs they were built with
            for (int i = built, n = specs.size(); i < n; i++) {
                Misc.free(specs.getQuick(i), th);
            }
            throw th;
        }
    }

    /**
     * The segment of the drivers that emit the rows of unmatched step {@code index} nothing matched, from ranges of its
     * build or copy, and run the stages of the steps after it, built with {@code spec}.
     */
    private DriverSegment emitted(ExecutionScope scope, int index, int drivers, SegmentSpec spec) throws SqlException {
        final ObjList<ObjList<BatchOperator>> lanes = SegmentDescriptor.instantiateDrivers(scope, chains.getQuick(index + 1), drivers);
        try {
            final MatchedRows rows = scope.get(unmatched.getQuick(index).rows());
            return new DriverSegment(configuration, new FanOutInput(new UnmatchedRows.Ranges(rows), ranges, null), metadata, lanes,
                    chainTraits.getQuick(index + 1), delivery, false, spec);
        } catch (Throwable th) {
            BatchRuntime.freeDriverOperators(lanes, th);
            throw th;
        }
    }

    /**
     * Adds to {@code specs}' first, the spec of the segment over the input, the preparation of the execution's builds,
     * then of its copies, which its start runs, and the size of a single block join step, which it counts from its
     * inputs: {@code tableScan}, the scan the drivers read, and the copy.
     */
    private void prepare(ExecutionScope scope, ObjList<SegmentSpec> specs, @Nullable TableScan tableScan) throws SqlException {
        final SegmentSpec spec = specs.getQuick(0);
        final BatchHashBuilds hashBuilds = builds != null ? builds.instantiate(scope) : null;
        if (copies.size() > 0) {
            final ObjList<BatchBlockJoin.Table> tables = new ObjList<>(copies.size());
            for (int i = 0, n = copies.size(); i < n; i++) {
                tables.add(scope.get(copies.getQuick(i).getHandle()));
            }
            spec.prepare(new CopyPreparation(hashBuilds, builds != null ? builds.getSteps() : null, tables, copySteps, outerSteps, specs));
        } else if (hashBuilds != null) {
            spec.prepare(hashBuilds);
        }
        if (countedCopy != null) {
            assert tableScan != null;
            final BatchBlockJoin.Table other = scope.get(countedCopy);
            final boolean isScanPreserved = isCountedScanPreserved;
            spec.calculateSize(directCount -> HashJoinStep.cartesianSize(tableScan.calculateSize(), other.calculateSize(),
                    isScanPreserved, false, directCount && tableScan.reportedSize() >= 0 && other.reportedSize() >= 0));
        }
    }

    /**
     * The segment of the drivers over the segment's input, built with the first of {@code specs}, which the execution
     * finds under the handle of the probes: the input, then the builds and copies the stages share, which the spec
     * owns, then the stages.
     */
    private DriverSegment probes(ExecutionScope scope, int drivers, ObjList<SegmentSpec> specs) throws SqlException {
        TableScan tableScan = null;
        BatchSource fanInput = null;
        final DriverSegment segment;
        try {
            if (scan != null) {
                tableScan = scan.instantiate(scope);
            } else {
                fanInput = fanIn.instantiate(scope);
            }
            final SegmentSpec owner = specs.getQuick(0);
            for (int i = 0, n = stepBuilds.size(); i < n; i++) {
                owner.own(stepBuilds.getQuick(i).instantiate(scope));
            }
            for (int i = 0, n = copies.size(); i < n; i++) {
                owner.own(copies.getQuick(i).instantiate(scope));
            }
            final ObjList<ObjList<BatchOperator>> lanes = SegmentDescriptor.instantiateDrivers(scope, chains.getQuick(0), drivers);
            try {
                prepare(scope, specs, tableScan);
                final SegmentSpec spec = specs.getQuick(0);
                final ChainTraits traits = chainTraits.getQuick(0);
                segment = tableScan != null
                        ? new DriverSegment(configuration, tableScan, metadata, lanes, traits, null, BatchRuntime.BATCH_ROW_COUNT, delivery, isLocal, spec)
                        : new DriverSegment(configuration, new FanOutInput(fanInput, fanInMetadata, null), metadata, lanes, traits, delivery, isLocal, spec);
            } catch (Throwable th) {
                BatchRuntime.freeDriverOperators(lanes, th);
                throw th;
            }
        } catch (Throwable th) {
            Misc.free(tableScan, th);
            Misc.free(fanInput, th);
            throw th;
        }
        try {
            scope.put(probes, segment);
        } catch (Throwable th) {
            Misc.free(segment, th);
            throw th;
        }
        return segment;
    }

    /**
     * The partial counts of the drivers of a segment whose last step, a hash probe, counts the rows it would join for
     * a global {@code count()} over the join, by handle, in lists by driver: the count of each driver reads the matches
     * of the driver's probe, and the first driver's, whose partial merges once every probe finished, adds the rows of
     * {@code build} nothing matched when the step emits them, {@code isCountingUnmatched}.
     */
    record MatchCounts(Handle<ObjList<BatchPartialAggregate>> partials, Handle<ObjList<BatchHashProbe>> probes, Handle<HashBuild> build,
                       boolean isCountingUnmatched) {
        private void count(ExecutionScope scope) {
            final ObjList<BatchPartialAggregate> counts = scope.get(partials);
            final ObjList<BatchHashProbe> probing = scope.get(probes);
            final HashBuild counted = scope.get(build);
            assert counts.size() == probing.size() : "a driver has a count without a probe";
            for (int driver = 0, n = counts.size(); driver < n; driver++) {
                final BatchHashProbe probe = probing.getQuick(driver);
                counts.getQuick(driver).setRowCountSource(driver == 0 && isCountingUnmatched ? () -> probe.getMatchCount() + counted.getUnmatchedRowCount()
                        : probe::getMatchCount);
            }
        }
    }

    /**
     * The rows of RIGHT or FULL step {@code step} that nothing matched, from the ranges of its build or copy, by
     * handle.
     */
    record Unmatched(int step, Handle<? extends MatchedRows> rows) {
    }
}
