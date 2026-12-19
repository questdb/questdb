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
import io.questdb.cairo.read.ColumnReadMode;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.std.IntHashSet;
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
    private final boolean isExplicitReadMode;
    private final boolean isFormatChangeTolerated;
    private final boolean isLateMaterializationEnabled;
    private final boolean isPageFrameRead;

    /**
     * The policy of a generation whose consumer reads the page frames of the plan's scan with {@code isPageFrameRead},
     * and whose plan runs without being compiled again, over partitions that may have converted to Parquet by then,
     * with {@code isFormatChangeTolerated}. The frame consumer's request enters only here, through the generation's
     * {@code isPageFrameRead}, which the compiler takes from {@link io.questdb.griffin.SqlExecutionContext#isPageFrameRead()};
     * a cache of plans keys the plans of such consumers apart by the same request, see
     * {@link io.questdb.cutlass.SelectCacheKey}, as their scans may read in another path.
     */
    ReadPathPolicy(CairoConfiguration configuration, boolean isPageFrameRead, boolean isFormatChangeTolerated) {
        this.isExplicitReadMode = configuration.getBatchReadMode() == ColumnReadMode.IO;
        this.isLateMaterializationEnabled = configuration.isBatchReadLateMaterializationEnabled();
        this.isPageFrameRead = isPageFrameRead;
        this.isFormatChangeTolerated = isFormatChangeTolerated;
    }

    /**
     * The read path of the scan of a table function whose rows come in page frames, see {@link BatchScanProvider}.
     */
    ReadPath ofFunctionScan() {
        return mapped(isExplicitReadMode ? Reason.FUNCTION_FRAMES : Reason.READ_MODE);
    }

    /**
     * The read path of the scan of a table that reads its rows through an index with {@code isIndexed}, reads a live
     * view with {@code isLiveView}, reads the rows an UPDATE writes or keeps their row ids with {@code isRowIdRead},
     * reads a table with Parquet partitions with {@code hasParquetPartitions}, and reads intervals that build for each
     * execution with {@code isIntervalReusable} and wait for WAL progress as the scan opens with
     * {@code isIntervalWaiting}.
     */
    ReadPath ofTableScan(boolean isIndexed, boolean isLiveView, boolean isRowIdRead, boolean hasParquetPartitions, boolean isIntervalReusable,
                         boolean isIntervalWaiting) {
        if (!isExplicitReadMode) {
            return mapped(Reason.READ_MODE);
        }
        if (isIndexed) {
            return mapped(Reason.INDEX_READ);
        }
        if (isLiveView) {
            return mapped(Reason.LIVE_VIEW);
        }
        if (isRowIdRead) {
            return mapped(Reason.ROW_IDS);
        }
        if (hasParquetPartitions) {
            return mapped(Reason.PARQUET_PARTITIONS);
        }
        if (!isIntervalReusable) {
            return mapped(Reason.SINGLE_BUILD_INTERVALS);
        }
        if (isIntervalWaiting) {
            return mapped(Reason.WAITING_INTERVALS);
        }
        if (isFormatChangeTolerated) {
            return mapped(Reason.FORMAT_CHANGE_TOLERATED);
        }
        return new ReadPath(Path.EXPLICIT, Reason.READ_MODE, isLateMaterializationEnabled);
    }

    /**
     * Keeps {@code path}, the read path of the scan whose page frames the plan serves, see
     * {@link BatchRecordCursorFactory#hasFrameRows()}, on mapped frames where the consumer reads them.
     */
    void servePageFrames(ReadPath path) {
        if (isPageFrameRead) {
            path.require(Reason.PAGE_FRAME_CONSUMER);
        }
    }

    private ReadPath mapped(Reason reason) {
        return new ReadPath(Path.MAPPED, reason, false);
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
        // the table holds Parquet partitions, which decode from their frames
        PARQUET_PARTITIONS,
        // runtime values bound the intervals, which build once, for the plan's first execution
        SINGLE_BUILD_INTERVALS,
        // the runtime intervals of the scan can wait for WAL progress as it opens
        WAITING_INTERVALS,
        // the plan runs without being compiled again, over partitions that may have converted to Parquet by then
        FORMAT_CHANGE_TOLERATED,
        // the drivers report the table row of each row they read, see TableScan.RowIds#FRAME
        FRAME_ROWS,
        // a preparation reads the first observation of the scan, which anchors the grid of a parallel SAMPLE BY
        SAMPLE_ANCHOR,
        // a stage over the scan reads its frames: a sort by row id, a filter of frames, a fetch of the rows an index
        // read selects, a latest read in key order or an index the explain tree samples
        SCAN_FRAMES,
        // the consumer of the plan reads the page frames of its scan: touch(), the Parquet export or COPY
        PAGE_FRAME_CONSUMER,
        // a join reads the scan's frames itself
        JOIN_FRAMES
    }

    /**
     * The read path of the scans that one descriptor builds: the path the policy chose, the reason, and whether the
     * readers of an explicit read read the columns of the filter of the first predicate over the scan first, and the
     * others for the rows the filter keeps, see {@link LateFilterSource}. What reads the scan's frames requires them as
     * the plan is described, see {@link #require}; the first build of the scan fixes the path, which the scan of every
     * execution then reads, and the scan's node in EXPLAIN shows an explicit read and a late one.
     */
    static final class ReadPath {
        // the detail of the explain node of a scan that reads the columns other than its filter's for the rows the
        // filter keeps, which names them
        private static final String LATE_READ_DETAIL = "read after filter";
        // the detail of the explain node of a scan that reads the column files with explicit reads
        private static final String READ_DETAIL = "read";
        private final boolean isLateMaterializationEnabled;
        private boolean isBuilt;
        private boolean isLateRead;
        // the node of the scan in EXPLAIN, once a segment reads the scan
        private @Nullable ExplainNode node;
        private Path path;
        private Reason reason;

        private ReadPath(Path path, Reason reason, boolean isLateMaterializationEnabled) {
            this.path = path;
            this.reason = reason;
            this.isLateMaterializationEnabled = isLateMaterializationEnabled;
        }

        Path getPath() {
            return path;
        }

        Reason getReason() {
            return reason;
        }

        boolean isExplicit() {
            return path == Path.EXPLICIT;
        }

        boolean isLateRead() {
            return isLateRead;
        }

        /**
         * Records the build of a scan that reads in {@code built}, which the constructor of each scan of the frames of a
         * table calls: the path is the one the read path chose, and no requirement changes it from then on.
         */
        void onBuild(Path built) {
            assert built == path : "scan built in a path its read path did not choose [built=" + built + ", chosen=" + path + ", reason=" + reason + ']';
            isBuilt = true;
        }

        /**
         * The segment whose drivers read the scan, whose node in EXPLAIN is {@code node}: an explicit read may read
         * {@code lateColumns}, the columns of the scan that the filter of the segment's first predicate reads, before
         * the other columns of the scan, which {@code metadata} describes, unless they are null.
         */
        void readBySegment(ExplainNode node, RecordMetadata metadata, @Nullable IntHashSet lateColumns) {
            assert this.node == null : "a segment reads the scan already";
            assert !isBuilt || path == Path.MAPPED : "scan built before the segment that reads it chose its late read";
            this.node = node;
            if (path == Path.EXPLICIT) {
                node.detail(READ_DETAIL, "io");
                isLateRead = lateColumns != null && isLateMaterializationEnabled;
                if (isLateRead) {
                    node.detail(LATE_READ_DETAIL, lateReadColumns(metadata, lateColumns));
                }
            }
        }

        /**
         * Keeps the scan on the mapped frames of its table, which {@code reason} requires. Call it as the plan is
         * described, before the scan builds in the path it would change.
         */
        void require(Reason reason) {
            if (path == Path.EXPLICIT) {
                assert !isBuilt : "scan built in the read path it chose [reason=" + reason + ']';
                path = Path.MAPPED;
                this.reason = reason;
                if (node != null) {
                    node.removeDetail(READ_DETAIL);
                    if (isLateRead) {
                        node.removeDetail(LATE_READ_DETAIL);
                    }
                }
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
