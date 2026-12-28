/*******************************************************************************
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

import io.questdb.griffin.batch.scan.IndexScan;
import io.questdb.griffin.batch.scan.ScanInput;
import io.questdb.griffin.batch.scan.SerialScanSource;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * One way a live view reads a range of the frames of its base: a scan of the frames, which its caller opens for the
 * range and closes, and the source that pulls the scan's rows through operators of the view's input, which the read
 * borrows from their owner, see {@link LiveViewInputProjection}. A read serves one range at a time. A read of ordinal
 * rows gives the rows it delivers their position in the scan as their id, see {@link TableScan.RowIds#ORDINAL}.
 */
abstract sealed class LiveViewRead implements QuietCloseable permits LiveViewRead.Parallel, LiveViewRead.Serial {
    final boolean isOrdinal;
    final TableScan scan;
    private final Frames frames;

    private LiveViewRead(Frames frames, TableScan scan, boolean isOrdinal) {
        this.frames = frames;
        this.scan = scan;
        this.isOrdinal = isOrdinal;
        if (isOrdinal) {
            scan.requestRowIds(TableScan.RowIds.ORDINAL);
        }
    }

    /**
     * Opens the read of {@code cursor}, the frames of a range, which stay the caller's, in batches of at most
     * {@code batchRows} rows.
     */
    final void open(PageFrameCursor cursor, int batchRows, SqlExecutionContext context) throws SqlException {
        frames.cursor = cursor;
        openRead(batchRows, context);
    }

    final @Nullable Throwable release(@Nullable Throwable failure) {
        failure = releaseRead(failure);
        frames.cursor = null;
        return failure;
    }

    /**
     * The rows of the scan the read has read once it delivered its last row, counting the rows the scan skipped.
     */
    abstract long readRows();

    abstract BatchSource source();

    abstract void openRead(int batchRows, SqlExecutionContext context) throws SqlException;

    abstract @Nullable Throwable releaseRead(@Nullable Throwable failure);

    /**
     * The read of the drivers of a segment, which restores the scan order of their batches, see
     * {@link BatchDelivery#LIVE_VIEW_WINDOW}, in batches of a whole batch of rows.
     */
    static final class Parallel extends LiveViewRead {
        private final DriverSegment segment;

        /**
         * The read of {@code operators}, the operators of each driver, which the read borrows, over the frames of
         * {@code base}, whose rows {@code metadata} describes after them.
         */
        Parallel(CairoConfiguration configuration, RecordMetadata base, RecordMetadata metadata, ObjList<ObjList<BatchOperator>> operators,
                 boolean isOrdinal) {
            this(configuration, new Frames(), base, metadata, operators, isOrdinal);
        }

        private Parallel(CairoConfiguration configuration, Frames frames, RecordMetadata base, RecordMetadata metadata,
                         ObjList<ObjList<BatchOperator>> operators, boolean isOrdinal) {
            super(frames, new TableScan(base, frames), isOrdinal);
            try {
                final ObjList<BatchOperator> first = operators.getQuick(0);
                segment = new DriverSegment(configuration, new SegmentRows(new ScanInput(configuration, scan), operators,
                        ChainTraits.ofOperators(first, first.size()), new SegmentSpec().borrowFrom(0), null), metadata, BatchDelivery.LIVE_VIEW_WINDOW, false);
            } catch (Throwable th) {
                Misc.free(scan, th);
                throw th;
            }
        }

        @Override
        public void close() {
            // the segment owns the scan
            segment.close();
        }

        @Override
        long readRows() {
            return scan.claimedScanRows();
        }

        @Override
        BatchSource source() {
            return segment;
        }

        @Override
        void openRead(int batchRows, SqlExecutionContext context) throws SqlException {
            assert batchRows == BatchRuntime.BATCH_ROW_COUNT;
            BatchOpen.openInPlace(segment, context);
        }

        @Override
        @Nullable Throwable releaseRead(@Nullable Throwable failure) {
            return segment.release(failure);
        }
    }

    /**
     * The read of a source that reads the scan on the consumer's thread, see {@link SerialScanSource}, in batches of the
     * rows the caller asks for.
     */
    static final class Serial extends LiveViewRead {
        private final BatchPipeline pipeline;
        private final SerialScanSource rows;

        /**
         * The read of {@code operators}, which the read borrows, over the frames of {@code base} in the direction of
         * {@code isBackward}, of the rows {@code index} selects, which the read takes, or of every row when it is null.
         */
        Serial(CairoConfiguration configuration, RecordMetadata base, ObjList<BatchOperator> operators, boolean isBackward,
               @Nullable IndexScan index, boolean isOrdinal) {
            this(configuration, new Frames(), base, operators, isBackward, index, isOrdinal);
        }

        private Serial(CairoConfiguration configuration, Frames frames, RecordMetadata base, ObjList<BatchOperator> operators,
                       boolean isBackward, @Nullable IndexScan index, boolean isOrdinal) {
            super(frames, new TableScan(base, frames, isBackward, index), isOrdinal);
            SerialScanSource source = null;
            try {
                source = new SerialScanSource(configuration, scan);
                pipeline = new BatchPipeline(source, operators, 0);
            } catch (Throwable th) {
                Misc.free(source, th);
                Misc.free(scan, th);
                throw th;
            }
            rows = source;
        }

        @Override
        public void close() {
            CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(null, pipeline), scan));
        }

        @Override
        long readRows() {
            return rows.readRows();
        }

        @Override
        BatchSource source() {
            return pipeline;
        }

        @Override
        void openRead(int batchRows, SqlExecutionContext context) throws SqlException {
            scan.open(context);
            rows.setBatchRows(batchRows);
            BatchOpen.openInPlace(pipeline, context);
        }

        @Override
        @Nullable Throwable releaseRead(@Nullable Throwable failure) {
            failure = pipeline.release(failure);
            try {
                scan.release();
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
            return failure;
        }
    }

    /**
     * The frames of the range the read serves, which stay its caller's.
     */
    private static final class Frames implements TableScan.PageFrames {
        private PageFrameCursor cursor;

        @Override
        public void close() {
            cursor = null;
        }

        @Override
        public PageFrameCursor open(SqlExecutionContext context) {
            return cursor;
        }

        @Override
        public void release() {
        }
    }
}
