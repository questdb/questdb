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
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cutlass.text.CopyExportContext;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.DirectLongList;
import io.questdb.std.Numbers;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.Nullable;


public abstract class BaseParquetExporter {
    private static final Log LOG = LogFactory.getLog(BaseParquetExporter.class);
    protected final CopyExportContext copyExportContext;
    private final CairoEngine engine;
    protected final ExportProgressReporter insertSelectReporter = new ExportProgressReporter();
    protected SqlExecutionCircuitBreaker circuitBreaker;
    protected CopyExportRequestTask task;

    protected BaseParquetExporter(CairoEngine engine) {
        this.copyExportContext = engine.getCopyExportContext();
        this.engine = engine;
    }

    public void of(CopyExportRequestTask task) {
        this.task = task;
        this.circuitBreaker = task.getCircuitBreaker();
    }

    /**
     * Releases what the frames before the current one hold: the materializer's pinned buffers and the
     * partitions before the current frame's. Once the writer holds none of the current frame's rows, it
     * also releases the current frame's buffers for the next frame to reuse. Call it once a write that
     * flushed a row group has finished: drainHybridFrames() does after such a write, and an export that a
     * slow client suspended inside such a write does once onResume() has finished it.
     */
    protected static void releaseWrittenFrames(
            CopyExportRequestTask.StreamPartitionParquetExporter exporter,
            HybridColumnMaterializer mat,
            @Nullable PageFrameCursor pfc
    ) {
        // The writer writes rows in frame order and flushes every full row group before it takes the
        // next frame, so the row group a frame's write flushes takes every row still pending from the
        // frames before it: no more rows are pending than the current frame holds.
        assert exporter.getTotalRows() - exporter.getRowsWrittenToRowGroups() <= exporter.getCurrentFrameRowCount()
                : "the writer still holds rows of an earlier frame";
        mat.releasePinnedBuffers();
        if (exporter.getTotalRows() == exporter.getRowsWrittenToRowGroups()) {
            // The writer has written the current frame's last row and dropped the frame.
            mat.releaseFrameBuffers();
        }
        if (pfc != null) {
            pfc.releaseOpenPartitions();
        }
    }

    protected long drainHybridFrames(
            CopyExportRequestTask.StreamPartitionParquetExporter exporter,
            HybridColumnMaterializer mat,
            DirectLongList columnData,
            PageFrameCursor pfc,
            RecordCursor cursor,
            long batchSize,
            CopyExportRequestTask.Phase phase
    ) throws Exception {
        if (mat.hasBatch()) {
            while (true) {
                if (circuitBreaker.checkIfTrippedOrYield()) {
                    throw CopyExportException.instance(phase, -1).put("cancelled by user").setInterruption(true).setCancellation(true);
                }
                final long groupOffset = exporter.getTotalRows() % batchSize;
                if (exporter.getRowsWrittenToRowGroups() == exporter.getTotalRows()) {
                    mat.releaseBatchFrames();
                }
                final int rows = mat.buildColumnDataFromBatch(columnData, batchSize - groupOffset);
                if (rows == 0) {
                    break;
                }
                exporter.writeHybridFrame(columnData, rows);
            }
            final long rows = exporter.getTotalRows();
            exporter.finishExport();
            mat.releaseBatchFrames();
            return rows;
        }
        long previousRowsWritten = exporter.getRowsWrittenToRowGroups();
        for (; ; ) {
            long rowCount;
            if (pfc != null) {
                var frame = pfc.next();
                if (frame == null) break;
                rowCount = mat.buildColumnDataFromPageFrame(pfc, frame, columnData);
            } else {
                rowCount = mat.buildColumnDataFromCursor(cursor, columnData, batchSize);
                if (rowCount == 0) break;
            }

            if (circuitBreaker.checkIfTrippedOrYield()) {
                throw CopyExportException.instance(phase, -1).put("cancelled by user").setInterruption(true).setCancellation(true);
            }
            exporter.writeHybridFrame(columnData, rowCount);

            long currentRowsWritten = exporter.getRowsWrittenToRowGroups();
            if (currentRowsWritten > previousRowsWritten) {
                releaseWrittenFrames(exporter, mat, pfc);
                previousRowsWritten = currentRowsWritten;
            }
        }
        final long totalRows = exporter.getTotalRows();
        exporter.finishExport();
        return totalRows;
    }

    /**
     * Drops the temp table an export materialized into. {@code tempTableName} names that temp table, which is not
     * always {@code task.getTableName()}: an export that started out as a direct table read and only found out on
     * the worker that it has to materialize keeps the user's own table name on the task.
     */
    protected void dropTempTable(
            CopyExportContext.ExportTaskEntry entry,
            CharSequence tempTableName,
            TableToken tableToken
    ) {
        CopyExportRequestTask.Phase phase = CopyExportRequestTask.Phase.DROPPING_TEMP_TABLE;
        entry.setPhase(phase);
        copyExportContext.updateStatus(phase, CopyExportRequestTask.Status.STARTED, null, Numbers.INT_NULL, null, 0, task.getTableName(), task.getCopyID());
        final CairoEngine cairoEngine = engine;
        try {
            if (tableToken == null) {
                tableToken = cairoEngine.getTableTokenIfExists(tempTableName);
            }
            if (tableToken != null) {
                cairoEngine.dropTableOrViewOrMatView(Path.getThreadLocal(""), tableToken);
            }
            copyExportContext.updateStatus(phase, CopyExportRequestTask.Status.FINISHED, null, Numbers.INT_NULL, null, 0, task.getTableName(), task.getCopyID());
        } catch (CairoException e) {
            LOG.error().$("fail to drop temporary table [id=").$hexPadded(task.getCopyID()).$(", table=").$(tableToken).$(", msg=").$(e.getFlyweightMessage()).$(']').$();
            copyExportContext.updateStatus(phase, CopyExportRequestTask.Status.FAILED, null, Numbers.INT_NULL, null, 0, task.getTableName(), task.getCopyID());
        } catch (Throwable e) {
            LOG.error().$("fail to drop temporary table [id=").$hexPadded(task.getCopyID()).$(", table=").$(tableToken).$(", msg=").$(e.getMessage()).$(']').$();
            copyExportContext.updateStatus(phase, CopyExportRequestTask.Status.FAILED, null, Numbers.INT_NULL, null, 0, task.getTableName(), task.getCopyID());
        }
    }
}
