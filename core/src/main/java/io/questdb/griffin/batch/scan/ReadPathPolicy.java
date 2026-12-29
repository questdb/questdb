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

import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.plan.ExplainNode;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.plan.logical.PlanHints;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;

/**
 * Chooses how the scans of the plan one generation describes read their tables: through the tables' mapped page
 * frames, or with explicit reads of the column files into storage of their own, see {@link IoTableScan}. It weighs the
 * read mode of the configuration, see {@code cairo.sql.batch.read.mode}, what each scan reads, what the consumer of the
 * plan asks of it, see {@link io.questdb.griffin.SqlExecutionContext#isPageFrameRead()} and
 * {@link io.questdb.griffin.SqlExecutionContext#isPartitionFormatChangeTolerated()}, and what the stages over each scan
 * read of it, and records the path it chose and the reason in the {@link ReadPath} of the scan. Only the policy makes a
 * read path, and a scan of the frames of a table builds only from one, see {@link TableScan} and {@link IoTableScan}.
 */
public final class ReadPathPolicy {
    private final ScanReadMode defaultMode;
    private final boolean isFormatChangeTolerated;
    private final boolean isLateMaterializationEnabled;
    private final boolean isPageFrameRead;
    private final @Nullable PlanHints planHints;
    private @Nullable ObjList<ReadPath> hintedPaths;

    /**
     * The policy of a generation whose consumer reads the page frames of the plan's scan with {@code isPageFrameRead},
     * and whose plan runs without being compiled again, over partitions whose files may have moved by then, with
     * {@code isFormatChangeTolerated}. The frame consumer's request enters only here, through the generation's
     * {@code isPageFrameRead}, which the compiler takes from {@link io.questdb.griffin.SqlExecutionContext#isPageFrameRead()};
     * a cache of plans keys the plans of such consumers apart by the same request, see
     * {@link io.questdb.cutlass.SelectCacheKey}, as their scans may read in another path.
     */
    public ReadPathPolicy(
            CairoConfiguration configuration,
            boolean isPageFrameRead,
            boolean isFormatChangeTolerated,
            @Nullable PlanHints planHints
    ) {
        this.defaultMode = planHints != null
                ? planHints.resolveDefaultReadMode(configuration)
                : configuration.resolveBatchReadMode();
        this.isLateMaterializationEnabled = configuration.isBatchReadLateMaterializationEnabled();
        this.isPageFrameRead = isPageFrameRead;
        this.isFormatChangeTolerated = isFormatChangeTolerated;
        this.planHints = planHints != null && planHints.hasReadModeRules() ? planHints : null;
    }

    private ReadPathPolicy(
            ScanReadMode defaultMode,
            boolean isLateMaterializationEnabled,
            boolean isPageFrameRead,
            boolean isFormatChangeTolerated
    ) {
        this.defaultMode = defaultMode;
        this.isLateMaterializationEnabled = isLateMaterializationEnabled;
        this.isPageFrameRead = isPageFrameRead;
        this.isFormatChangeTolerated = isFormatChangeTolerated;
        this.planHints = null;
    }

    /**
     * Records the final outcome (followed or fell back to mapped frames) of every scan matched by a {@code read_mode}
     * hint rule and detaches compiler-owned hint references before the plan can be cached.
     */
    public void finalizeOutcomes() {
        if (hintedPaths == null) {
            return;
        }
        for (int i = 0, n = hintedPaths.size(); i < n; i++) {
            final ReadPath readPath = hintedPaths.getQuick(i);
            final PlanHints.ReadModeRule rule = readPath.rule;
            if (rule != null) {
                if (readPath.requestedMode.isExplicit() && readPath.path == Path.MAPPED) {
                    rule.recordFallback(readPath.scanName, describeFallback(readPath.reason));
                } else {
                    rule.recordSuccess();
                }
                readPath.rule = null;
            }
        }
        hintedPaths.clear();
    }

    /**
     * The read path of the scan of a table function whose rows come in page frames, see {@link BatchScanProvider}.
     * Selects {@link Path#EXPLICIT} when explicit IO is requested and the provider supports it.
     */
    public ReadPath ofFunctionScan(
            boolean isExplicitIoSupported,
            @Nullable CharSequence bindingAlias,
            @Nullable CharSequence qbName,
            @Nullable CharSequence scanName
    ) {
        final PlanHints.ReadModeRule rule = planHints != null ? planHints.matchReadModeRule(bindingAlias, qbName) : null;
        final ScanReadMode requested = rule != null ? rule.getMode() : defaultMode;
        if (!requested.isExplicit()) {
            return track(new ReadPath(Path.MAPPED, Reason.READ_MODE, false, false, requested, rule, scanName));
        }
        if (!isExplicitIoSupported) {
            return track(new ReadPath(Path.MAPPED, Reason.FUNCTION_FRAMES, false, false, requested, rule, scanName));
        }
        return track(new ReadPath(Path.EXPLICIT, Reason.READ_MODE, requested.isDirectIo(), isLateMaterializationEnabled, requested, rule, scanName));
    }

    /**
     * The read path of the scan of a table that reads its rows through an index with {@code isIndexed}, reads a live
     * view with {@code isLiveView}, reads the rows an UPDATE writes or keeps their row ids with {@code isRowIdRead},
     * reads a table with partitions that only frames read with {@code hasCatalogPartitions}, see
     * {@link io.questdb.cairo.TableReader#hasCatalogPartitions()} (allowing {@link Path#EXPLICIT} when
     * {@code isExplicitCatalogReadSupported} is true for local Delta tables whose partition-frame state factory
     * supports explicit file I/O), and reads runtime intervals that wait for WAL progress as the scan opens with
     * {@code isIntervalWaiting}.
     */
    ReadPath ofTableScan(
            boolean isIndexed,
            boolean isLiveView,
            boolean isRowIdRead,
            boolean hasCatalogPartitions,
            boolean isExplicitCatalogReadSupported,
            boolean isIntervalWaiting,
            @Nullable CharSequence bindingAlias,
            @Nullable CharSequence qbName,
            @Nullable CharSequence scanName
    ) {
        final PlanHints.ReadModeRule rule = planHints != null ? planHints.matchReadModeRule(bindingAlias, qbName) : null;
        final ScanReadMode requested = rule != null ? rule.getMode() : defaultMode;
        if (!requested.isExplicit()) {
            return track(new ReadPath(Path.MAPPED, Reason.READ_MODE, false, false, requested, rule, scanName));
        }
        if (isIndexed) {
            return track(new ReadPath(Path.MAPPED, Reason.INDEX_READ, false, false, requested, rule, scanName));
        }
        if (isLiveView) {
            return track(new ReadPath(Path.MAPPED, Reason.LIVE_VIEW, false, false, requested, rule, scanName));
        }
        if (isRowIdRead) {
            return track(new ReadPath(Path.MAPPED, Reason.ROW_IDS, false, false, requested, rule, scanName));
        }
        if (hasCatalogPartitions && !isExplicitCatalogReadSupported) {
            return track(new ReadPath(Path.MAPPED, Reason.CATALOG_PARTITIONS, false, false, requested, rule, scanName));
        }
        if (isIntervalWaiting) {
            return track(new ReadPath(Path.MAPPED, Reason.WAITING_INTERVALS, false, false, requested, rule, scanName));
        }
        if (isFormatChangeTolerated) {
            return track(new ReadPath(Path.MAPPED, Reason.FORMAT_CHANGE_TOLERATED, false, false, requested, rule, scanName));
        }
        return track(new ReadPath(Path.EXPLICIT, Reason.READ_MODE, requested.isDirectIo(), isLateMaterializationEnabled, requested, rule, scanName));
    }

    /**
     * Keeps {@code path}, the read path of the scan whose page frames the plan serves, see
     * {@link BatchRecordCursorFactory#hasFrameRows()}, on mapped frames where the consumer reads them.
     */
    public void servePageFrames(ReadPath path) {
        if (isPageFrameRead) {
            path.require(Reason.PAGE_FRAME_CONSUMER);
        }
    }

    /**
     * Returns a hint-free policy reusing this policy's already resolved {@code defaultMode} and late-materialization
     * setting, so fallback lowerings inside one compilation do not re-resolve the default read mode.
     */
    public ReadPathPolicy withoutHints(boolean isPageFrameRead, boolean isFormatChangeTolerated) {
        return new ReadPathPolicy(defaultMode, isLateMaterializationEnabled, isPageFrameRead, isFormatChangeTolerated);
    }

    private static String describeFallback(Reason reason) {
        return switch (reason) {
            case FUNCTION_FRAMES -> "scan reads page frames of a table function";
            case INDEX_READ -> "scan reads through an index";
            case LIVE_VIEW -> "scan reads a live view";
            case ROW_IDS -> "scan requires row ids";
            case CATALOG_PARTITIONS -> "table has catalog partitions that require mapped frames";
            case WAITING_INTERVALS -> "scan intervals may wait for WAL progress";
            case FORMAT_CHANGE_TOLERATED -> "plan tolerates partition format changes";
            case SCAN_FRAMES -> "an operator over the scan reads its page frames";
            case PAGE_FRAME_CONSUMER -> "consumer reads the scan's page frames";
            case JOIN_FRAMES -> "a join reads the scan's page frames";
            case READ_MODE -> throw new AssertionError("unexpected fallback for READ_MODE");
        };
    }

    private ReadPath track(ReadPath path) {
        if (path.rule != null) {
            path.rule.recordMatch();
            if (hintedPaths == null) {
                hintedPaths = new ObjList<>();
            }
            hintedPaths.add(path);
        }
        return path;
    }

    /**
     * How a scan reads the column files of its table.
     */
    public enum Path {
        // with explicit reads into storage of its own, see IoTableScan
        EXPLICIT,
        // through the table's mapped page frames, see TableScan
        MAPPED
    }

    /**
     * Why the policy chose the path of a scan: the first of the facts below that holds.
     */
    public enum Reason {
        // the read mode of the configuration, and no fact below: the scan reads explicitly in io mode
        READ_MODE,
        // a table function serves the frames of its rows, see BatchScanProvider
        FUNCTION_FRAMES,
        // the scan reads rows through the table's index, which reads the frames of the rows it selects
        INDEX_READ,
        // the scan reads a live view, whose in-memory tier routes its frames
        LIVE_VIEW,
        // the scan reads the rows an UPDATE writes, or keeps their row ids for a result that reports them
        ROW_IDS,
        // a delta catalog names the files of partitions of the table, or cold storage serves them, see
        // TableReader#hasCatalogPartitions
        CATALOG_PARTITIONS,
        // the runtime intervals of the scan can wait for WAL progress as it opens
        WAITING_INTERVALS,
        // the plan runs without being compiled again, over partitions that a catalog may name by then
        FORMAT_CHANGE_TOLERATED,
        // a stage over the scan reads its frames: a sort by row id, a filter of frames, a fetch of the rows an index
        // read selects, a latest read in key order or an index the explain tree samples
        SCAN_FRAMES,
        // the consumer of the plan reads the page frames of its scan: touch(), the Parquet export or COPY
        PAGE_FRAME_CONSUMER,
        // a join reads the scan's frames itself
        JOIN_FRAMES
    }

    /**
     * The read path of the scans that one physical scan builds: the path the policy chose, the reason, and whether the
     * readers of an explicit read read the columns of the filter of the first predicate over the scan first, and the
     * others for the rows the filter keeps, see {@link LateFilterSource}. What reads the scan's frames requires them as
     * the plan is lowered, see {@link #require}; the plan's EXPLAIN tree, which shows the explicit read and the late
     * one, reads the final path, see {@link #explain}, and so does the scan of every execution.
     */
    public static final class ReadPath {
        // the detail of the explain node of a scan that reads the columns other than its filter's for the rows the
        // filter keeps, which names them
        private static final String LATE_READ_DETAIL = "read after filter";
        // the detail of the explain node of a scan that reads the column files with explicit reads
        private static final String READ_DETAIL = "read";
        private final boolean isLateMaterializationEnabled;
        private final ScanReadMode requestedMode;
        private final @Nullable String scanName;
        private boolean isDirectIo;
        // the plan is described whole: an execution built the scan, or EXPLAIN read the path, and nothing changes it now
        private boolean isDescribed;
        private boolean isLateRead;
        // a segment's drivers read the scan, whose node in EXPLAIN then shows how they read it
        private boolean isSegmentRead;
        // the columns a late read reads for the rows the filter keeps, which EXPLAIN names, or null
        private @Nullable String lateReadColumns;
        private Path path;
        private Reason reason;
        // non-null only while describing a plan with a matching read_mode hint; cleared in finalizeOutcomes()
        private @Nullable PlanHints.ReadModeRule rule;

        private ReadPath(
                Path path,
                Reason reason,
                boolean isDirectIo,
                boolean isLateMaterializationEnabled,
                ScanReadMode requestedMode,
                @Nullable PlanHints.ReadModeRule rule,
                @Nullable CharSequence scanName
        ) {
            this.path = path;
            this.reason = reason;
            this.isDirectIo = isDirectIo;
            this.isLateMaterializationEnabled = isLateMaterializationEnabled;
            this.requestedMode = requestedMode;
            this.rule = rule;
            this.scanName = rule != null && scanName != null ? Chars.toString(scanName) : null;
        }

        Path getPath() {
            return path;
        }

        Reason getReason() {
            return reason;
        }

        boolean isDirectIo() {
            return isDirectIo;
        }

        public boolean canReadLate() {
            return path == Path.EXPLICIT && isLateMaterializationEnabled;
        }

        public boolean isExplicit() {
            return path == Path.EXPLICIT;
        }

        boolean isLateRead() {
            return isLateRead;
        }

        /**
         * Checks the build of a scan that reads in {@code built}, which the constructor of each scan of the frames of a
         * table calls: the path is the one the read path chose.
         */
        void onBuild(Path built) {
            if (!isDescribed) {
                isDescribed = true;
            }
            assert built == path : "scan built in a path its read path did not choose [built=" + built + ", chosen=" + path + ", reason=" + reason + ']';
        }

        /**
         * Shows on {@code node}, the scan's node in EXPLAIN, how the drivers of the segment that reads the scan read it:
         * an explicit read, and the columns a late read reads for the rows the filter keeps.
         */
        void explain(ExplainNode node) {
            isDescribed = true;
            if (isSegmentRead && path == Path.EXPLICIT) {
                node.detail(READ_DETAIL, isDirectIo ? "direct_io" : "io");
                if (isLateRead) {
                    node.detail(LATE_READ_DETAIL, lateReadColumns);
                }
            }
        }

        /**
         * The segment whose drivers read the scan: an explicit read may read {@code lateColumns}, the columns of the
         * scan that the filter of the segment's first predicate reads, before the other columns of the scan, which
         * {@code metadata} describes, unless they are null.
         */
        void readBySegment(RecordMetadata metadata, @Nullable IntHashSet lateColumns) {
            assert !isDescribed && !isSegmentRead : "a segment reads the scan already";
            isSegmentRead = true;
            if (path == Path.EXPLICIT) {
                isLateRead = lateColumns != null && isLateMaterializationEnabled;
                if (isLateRead) {
                    lateReadColumns = lateReadColumns(metadata, lateColumns);
                }
            }
        }

        /**
         * Keeps the scan on the mapped frames of its table, which {@code reason} requires. Call it as the plan is
         * described.
         */
        public void require(Reason reason) {
            assert !isDescribed : "the read path changed after the plan was described [reason=" + reason + ']';
            if (path == Path.EXPLICIT) {
                path = Path.MAPPED;
                this.reason = reason;
                isDirectIo = false;
                isLateRead = false;
            }
        }

        /**
         * The names of the columns of the scan, which {@code metadata} describes, other than {@code lateColumns}.
         */
        private static String lateReadColumns(RecordMetadata metadata, IntHashSet lateColumns) {
            final StringSink names = new StringSink();
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                if (!lateColumns.contains(i)) {
                    if (names.length() > 0) {
                        names.put(", ");
                    }
                    names.put(metadata.getColumnName(i));
                }
            }
            return names.toString();
        }
    }
}
