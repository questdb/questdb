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

package io.questdb.cutlass.parquet;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cutlass.text.CopyExportContext;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchExecution;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.engine.ops.CreateTableOperation;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.network.PeerIsSlowToReadException;
import io.questdb.std.DirectLongList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;

import org.jetbrains.annotations.Nullable;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;
import static io.questdb.cairo.sql.RecordCursorFactory.SCAN_DIRECTION_BACKWARD;

public class HTTPSerialParquetExporter extends BaseParquetExporter {
    private static final Log LOG = LogFactory.getLog(HTTPSerialParquetExporter.class);
    private final SqlExecutionContextImpl parentSqlExecutionContext;
    // Streaming export state (persists across PeerIsSlowToReadException resumes).
    // Borrowed from ExportQueryProcessorState via setup methods; not owned.
    private ParquetExportMode exportMode;
    private RecordCursor fullCursor;
    // Set once STREAM_SENDING_DATA | STARTED has been logged for the current export so resuming
    // from QueryPendingException before or between socket writes never emits a duplicate STARTED row.
    private boolean isStreamStarted;
    // Set while the export waits for a slow client to read. A resumed process() or the
    // release of the connection, in clearExportResources(), ends such an export.
    private boolean isSuspended;
    private boolean isTempTableOwned;
    private HybridColumnMaterializer materializer;
    private DirectLongList materializerColumnData;
    private PageFrameCursor streamingPfc;
    private TableToken tempTableToken;

    public HTTPSerialParquetExporter(CairoEngine engine, SqlExecutionContextImpl parentSqlExecutionContext) {
        super(engine);
        this.parentSqlExecutionContext = parentSqlExecutionContext;
    }

    /**
     * Frees resources held by the direct export path (materializer, column data, cursors).
     * Must be called when the connection drops or the state is cleared.
     */
    public void clearExportResources() {
        isStreamStarted = false;
        final boolean isCutOff = isSuspended;
        isSuspended = false;
        Throwable cleanupFailure = null;
        if (exportMode == ParquetExportMode.BATCH_COLUMNS && materializer != null) {
            cleanupFailure = Misc.clearBestEffort(cleanupFailure, task.getStreamPartitionParquetExporter());
        }
        exportMode = null;
        final RecordCursor fullCursor = this.fullCursor;
        this.fullCursor = null;
        final PageFrameCursor streamingPfc = this.streamingPfc;
        this.streamingPfc = null;
        final HybridColumnMaterializer materializer = this.materializer;
        this.materializer = null;
        materializerColumnData = null;

        // The decoded Parquet frames of the materializer charge the memory tracker of the cursor's query,
        // and closing the cursor ends the query and returns the tracker to its pool: free them first. A
        // failed export's writer still points at them, but only to drop its frames.
        cleanupFailure = Misc.clearBestEffort(cleanupFailure, materializer);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, fullCursor);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, streamingPfc);
        try {
            clearTempTable();
        } catch (Throwable th) {
            cleanupFailure = Misc.foldCleanupFailure(cleanupFailure, th);
        }
        if (isCutOff) {
            // The connection went away while the export waited for the client to read. Log the
            // end of the export, as process() does when a send finds the client gone.
            copyExportContext.updateStatus(
                    CopyExportRequestTask.Phase.STREAM_SENDING_DATA,
                    CopyExportRequestTask.Status.CANCELLED,
                    null,
                    Numbers.INT_NULL,
                    null,
                    0,
                    task.getTableName(),
                    task.getCopyID()
            );
        }
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    public CopyExportRequestTask.Phase process() throws Exception {
        CopyExportContext.ExportTaskEntry entry = task.getEntry();
        final CairoEngine cairoEngine = parentSqlExecutionContext.getCairoEngine();
        RecordCursorFactory factory = null;
        CopyExportRequestTask.Phase phase = CopyExportRequestTask.Phase.NONE;
        CreateTableOperation createOp = null;
        isSuspended = false;
        parentSqlExecutionContext.setNowAndFixClock(task.getNow(), task.getNowTimestampType());

        try {
            createOp = task.getCreateOp();
            if (createOp != null && !isTempTableOwned) {
                // TEMP_TABLE path: create temp table and populate with data
                isTempTableOwned = true;
                insertSelectReporter.of(circuitBreaker, entry, task.getCopyID(), task.getTableName());
                createOp.setCopyDataProgressReporter(insertSelectReporter);
                phase = CopyExportRequestTask.Phase.POPULATING_TEMP_TABLE;
                entry.setPhase(phase);
                copyExportContext.updateStatus(phase, CopyExportRequestTask.Status.STARTED, null, Numbers.INT_NULL, null, 0, task.getTableName(), task.getCopyID());
                LOG.info().$("starting to create temporary table and populate with data [id=").$hexPadded(task.getCopyID()).$(", table=").$(task.getTableName()).$(']').$();
                createOp.execute(parentSqlExecutionContext, null);
                tempTableToken = cairoEngine.verifyTableName(task.getTableName());
                LOG.info().$("completed creating temporary table and populating with data [id=").$hexPadded(task.getCopyID()).$(", table=").$(tempTableToken).$(']').$();
                copyExportContext.updateStatus(phase, CopyExportRequestTask.Status.FINISHED, null, Numbers.INT_NULL, null, 0, task.getTableName(), task.getCopyID());

                try (SqlCompiler compiler = cairoEngine.getSqlCompiler()) {
                    final boolean descending = createOp.getTimestampIndex() >= 0 && createOp.getSelectSqlScanDirection() == SCAN_DIRECTION_BACKWARD;
                    final PageFrameCursor frames;
                    final QuietCloseable framesOwner;
                    final SecurityContext previous = parentSqlExecutionContext.swapSecurityContext(AllowAllSecurityContext.INSTANCE);
                    // the export streams the page frames of the temp table's scan, which explicit reads have none of
                    final boolean wasPageFrameRead = parentSqlExecutionContext.isPageFrameRead();
                    parentSqlExecutionContext.setPageFrameRead(true);
                    try {
                        final CompiledQuery cc = compiler.compile(task.getTableName(), parentSqlExecutionContext);
                        factory = cc.getRecordCursorFactory();
                        if (ParquetExportMode.unwrapFactory(factory) instanceof BatchRecordCursorFactory batch) {
                            // the frames of the temp table's scan, in an execution of the plan they hold until they close
                            final BatchExecution.Frames opened = batch.openFrames(parentSqlExecutionContext);
                            frames = opened.getPageFrameCursor();
                            framesOwner = opened;
                        } else {
                            frames = factory.getPageFrameCursor(parentSqlExecutionContext, ORDER_ASC);
                            framesOwner = frames;
                        }
                    } finally {
                        parentSqlExecutionContext.setPageFrameRead(wasPageFrameRead);
                        parentSqlExecutionContext.swapSecurityContext(previous);
                    }
                    final RecordCursorFactory owner = factory;
                    factory = null;
                    task.setUpStreamPartitionParquetExporter(owner, frames, framesOwner, descending);
                }
            }

            // start streaming export
            phase = CopyExportRequestTask.Phase.STREAM_SENDING_DATA;
            entry.setPhase(phase);
            assert exportMode != null;
            switch (exportMode) {
                case BATCH_COLUMNS, PAGE_FRAME_BACKED, CURSOR_BASED -> processHybridStreamExport();
                case DIRECT_PAGE_FRAME, TABLE_READER, TEMP_TABLE -> processStreamExport();
            }
        } catch (PeerIsSlowToReadException | QueryPendingException e) {
            isSuspended = true;
            throw e;
        } catch (Throwable e) {
            CharSequence message;
            int errno;
            if (e instanceof SqlException se) {
                message = se.getFlyweightMessage();
                errno = se.getErrorCode();
            } else if (e instanceof CairoException ce) {
                message = ce.getFlyweightMessage();
                errno = ce.getErrno();
            } else {
                message = Misc.getMessageOrClassName(e);
                errno = -1;
            }
            LOG.error().$("HTTP parquet export failed [id=").$hexPadded(task.getCopyID()).$(", msg=").$(message).$(']').$();
            Misc.free(factory);
            clearExportResources();
            copyExportContext.updateStatus(
                    phase,
                    CopyExportRequestTask.classifyFailureStatus(circuitBreaker),
                    null,
                    Numbers.INT_NULL,
                    message,
                    errno,
                    task.getTableName(),
                    task.getCopyID()
            );
            throw e;
        } finally {
            // A slow client is the only resumable exit from process(). Keep the materialized
            // table for that continuation; all normal and terminal exceptional exits drop it.
            if (!isSuspended) {
                clearTempTable();
            }
        }
        clearExportResources();
        phase = CopyExportRequestTask.Phase.SUCCESS;
        copyExportContext.updateStatus(
                phase,
                CopyExportRequestTask.Status.FINISHED,
                null,
                Numbers.INT_NULL,
                null,
                0,
                task.getTableName(),
                task.getCopyID()
        );
        entry.setPhase(CopyExportRequestTask.Phase.SUCCESS);
        return phase;
    }

    public void resumeCursorTimer() {
        if (exportMode == ParquetExportMode.CURSOR_BASED || exportMode == ParquetExportMode.BATCH_COLUMNS) {
            if (fullCursor != null) {
                fullCursor.resumeTimer();
            }
        } else {
            final PageFrameCursor pageFrameCursor = livePageFrameCursor();
            if (pageFrameCursor != null) {
                pageFrameCursor.resumeTimer();
            }
        }
    }

    public void setDeliveryBlocked(boolean blocked) {
        if (exportMode == ParquetExportMode.BATCH_COLUMNS && fullCursor != null) {
            fullCursor.setDeliveryBlocked(blocked);
        }
    }

    public void setExportMode(ParquetExportMode exportMode) {
        this.exportMode = exportMode;
    }

    public void setupCursorBasedExport(RecordCursor cursor, HybridColumnMaterializer materializer, DirectLongList materializerColumnData) {
        this.fullCursor = cursor;
        this.materializer = materializer;
        this.materializerColumnData = materializerColumnData;
    }

    public void setupPageFrameBackedExport(PageFrameCursor pfc, HybridColumnMaterializer materializer, DirectLongList materializerColumnData) {
        this.streamingPfc = pfc;
        this.materializer = materializer;
        this.materializerColumnData = materializerColumnData;
    }

    public void suspendCursorTimer() {
        if (exportMode == ParquetExportMode.CURSOR_BASED || exportMode == ParquetExportMode.BATCH_COLUMNS) {
            if (fullCursor != null) {
                fullCursor.suspendTimer();
            }
        } else {
            final PageFrameCursor pageFrameCursor = livePageFrameCursor();
            if (pageFrameCursor != null) {
                pageFrameCursor.suspendTimer();
            }
        }
    }

    private void clearTempTable() {
        if (!isTempTableOwned) {
            return;
        }

        // Clear the Rust writer before closing its page-frame cursor and dropping the table:
        // it may still retain pointers into the mapped table after a backpressured callback.
        isTempTableOwned = false;
        final TableToken tempTableToken = this.tempTableToken;
        this.tempTableToken = null;
        Throwable cleanupFailure = null;
        try {
            task.getStreamPartitionParquetExporter().clear();
        } catch (Throwable th) {
            cleanupFailure = th;
        }
        try {
            dropTempTable(task.getEntry(), task.getTableName(), tempTableToken);
        } catch (Throwable th) {
            cleanupFailure = Misc.foldCleanupFailure(cleanupFailure, th);
        }
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    /**
     * The page-frame cursor that owns the current export mode's timer, or null when the mode
     * streams a record cursor or no export is in progress.
     */
    private @Nullable PageFrameCursor livePageFrameCursor() {
        if (exportMode == null) {
            return null;
        }
        return switch (exportMode) {
            case PAGE_FRAME_BACKED -> streamingPfc;
            case DIRECT_PAGE_FRAME, TABLE_READER, TEMP_TABLE -> task != null ? task.getPageFrameCursor() : null;
            default -> null;
        };
    }

    private void processHybridStreamExport() throws Exception {
        boolean isPageFrameBacked = exportMode == ParquetExportMode.PAGE_FRAME_BACKED;
        final PageFrameCursor pfc = isPageFrameBacked ? streamingPfc : null;
        CopyExportRequestTask.StreamPartitionParquetExporter exporter = task.getStreamPartitionParquetExporter();
        if (circuitBreaker.checkIfTrippedOrYield()) {
            LOG.error().$("copy was cancelled [id=").$hexPadded(task.getCopyID()).$(']').$();
            throw CopyExportException.instance(CopyExportRequestTask.Phase.STREAM_SENDING_DATA, -1).put("cancelled by user").setInterruption(true).setCancellation(true);
        }
        if (exporter.onResume()) {
            // The client was slower than the export, which waited inside a write that flushed a row
            // group, before drainHybridFrames() could release what the flush wrote. onResume() has
            // finished that write.
            releaseWrittenFrames(exporter, materializer, pfc);
            LOG.debug().$("hybrid stream export progress (resume) [id=").$hexPadded(task.getCopyID())
                    .$(", exported totalRows=").$(exporter.getTotalRows())
                    .$(']').$();
        } else if (!isStreamStarted) {
            isStreamStarted = true;
            copyExportContext.updateStatus(CopyExportRequestTask.Phase.STREAM_SENDING_DATA, CopyExportRequestTask.Status.STARTED, null, Numbers.INT_NULL, null, 0, task.getTableName(), task.getCopyID());
        }

        long batchSize = task.getRowGroupSize() > 0 ? task.getRowGroupSize() : 100_000;
        final long totalRows = drainHybridFrames(
                exporter, materializer, materializerColumnData,
                pfc,
                isPageFrameBacked ? null : fullCursor,
                batchSize, CopyExportRequestTask.Phase.STREAM_SENDING_DATA
        );

        copyExportContext.updateStatus(CopyExportRequestTask.Phase.STREAM_SENDING_DATA, CopyExportRequestTask.Status.FINISHED, null, Numbers.INT_NULL, null, 0, task.getTableName(), task.getCopyID());
        LOG.info().$("hybrid stream export completed [id=").$hexPadded(task.getCopyID())
                .$(", totalRows=").$(totalRows)
                .$(']').$();
    }

    private void processStreamExport() throws Exception {
        PageFrameCursor pageFrameCursor = task.getPageFrameCursor();
        assert pageFrameCursor != null;
        CopyExportRequestTask.StreamPartitionParquetExporter exporter = task.getStreamPartitionParquetExporter();
        if (circuitBreaker.checkIfTrippedOrYield()) {
            LOG.error().$("copy was cancelled [id=").$hexPadded(task.getCopyID()).$(']').$();
            throw CopyExportException.instance(CopyExportRequestTask.Phase.STREAM_SENDING_DATA, -1).put("cancelled by user").setInterruption(true).setCancellation(true);
        }
        if (exporter.onResume()) {
            // onResume() has written every full row group, so the rows the encoder still holds
            // all belong to the frame it was writing, which stays the cursor's current frame
            // until the next() below. The frames before it can go, as after any row group the
            // loop writes; without this, a client too slow to take each row group as it comes
            // would hold every frame of the export.
            pageFrameCursor.releaseOpenPartitions();
            LOG.debug().$("stream export progress (resume) [id=").$hexPadded(task.getCopyID())
                    .$(", rowsInFrame=").$(exporter.getCurrentFrameRowCount())
                    .$(", exported totalRows=").$(exporter.getTotalRows())
                    .$(", partitionIndex=").$(exporter.getCurrentPartitionIndex())
                    .$(']').$();
        } else if (!isStreamStarted) {
            isStreamStarted = true;
            copyExportContext.updateStatus(CopyExportRequestTask.Phase.STREAM_SENDING_DATA, CopyExportRequestTask.Status.STARTED, null, Numbers.INT_NULL, null, 0, task.getTableName(), task.getCopyID());
        }

        PageFrame frame;
        // Initialize with current value to avoid spurious release after resume from PeerIsSlowToReadException
        long previousRowsWritten = exporter.getRowsWrittenToRowGroups();
        while ((frame = pageFrameCursor.next()) != null) {
            if (circuitBreaker.checkIfTrippedOrYield()) {
                LOG.error().$("copy was cancelled [id=").$hexPadded(task.getCopyID()).$(']').$();
                throw CopyExportException.instance(CopyExportRequestTask.Phase.STREAM_SENDING_DATA, -1).put("cancelled by user").setInterruption(true).setCancellation(true);
            }
            long rowsInFrame = frame.getPartitionHi() - frame.getPartitionLo();
            int partitionIndex = frame.getPartitionIndex();

            exporter.setCurrentPartitionIndex(partitionIndex, rowsInFrame);
            exporter.writePageFrame(pageFrameCursor, frame);

            // Release partitions only after Rust has written a row group.
            // This ensures partition column data is not released while Rust
            // still holds references in pending_partitions.
            long currentRowsWritten = exporter.getRowsWrittenToRowGroups();
            if (currentRowsWritten > previousRowsWritten) {
                pageFrameCursor.releaseOpenPartitions();
                previousRowsWritten = currentRowsWritten;
            }

            LOG.debug().$("stream export progress [id=").$hexPadded(task.getCopyID())
                    .$(", rowsInFrame=").$(rowsInFrame)
                    .$(", exported totalRows=").$(exporter.getTotalRows())
                    .$(", partitionIndex=").$(partitionIndex)
                    .$(']').$();
        }

        long totalRows = exporter.getTotalRows();
        exporter.finishExport();
        copyExportContext.updateStatus(CopyExportRequestTask.Phase.STREAM_SENDING_DATA, CopyExportRequestTask.Status.FINISHED, null, Numbers.INT_NULL, null, 0, task.getTableName(), task.getCopyID());
        LOG.info().$("stream export completed [id=").$hexPadded(task.getCopyID())
                .$(", totalRows=").$(totalRows)
                .$(']').$();
    }
}
