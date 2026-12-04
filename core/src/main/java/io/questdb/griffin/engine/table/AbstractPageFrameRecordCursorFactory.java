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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CairoTable;
import io.questdb.cairo.MetadataCacheReader;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursor;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import org.jetbrains.annotations.NotNull;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ANY;
import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;

/**
 * Abstract base class for page frame record cursor factories.
 */
abstract class AbstractPageFrameRecordCursorFactory extends AbstractRecordCursorFactory {
    /**
     * The column indexes.
     */
    protected final IntList columnIndexes;
    /**
     * The column size shifts.
     */
    protected final IntList columnSizeShifts;
    /**
     * The page frame cursor.
     */
    protected TablePageFrameCursor pageFrameCursor;
    /**
     * The partition frame cursor factory.
     */
    protected PartitionFrameCursorFactory partitionFrameCursorFactory;

    /**
     * Constructs a new page frame record cursor factory.
     *
     * @param metadata                    the record metadata
     * @param partitionFrameCursorFactory the partition frame cursor factory
     * @param columnIndexes               the column indexes
     * @param columnSizeShifts            the column size shifts
     */
    public AbstractPageFrameRecordCursorFactory(
            @NotNull RecordMetadata metadata,
            @NotNull PartitionFrameCursorFactory partitionFrameCursorFactory,
            @NotNull IntList columnIndexes,
            @NotNull IntList columnSizeShifts
    ) {
        super(metadata);
        this.partitionFrameCursorFactory = partitionFrameCursorFactory;
        this.columnIndexes = columnIndexes;
        this.columnSizeShifts = columnSizeShifts;
    }

    /**
     * For an interval scan, the number of rows the intervals select, counted the way the scan
     * would find them: a partition wholly inside an interval by its row count, a partition an
     * interval boundary cuts by two binary searches on its timestamp column (or the Parquet row
     * group statistics). Only the cut partitions are opened, at most two per interval, also when
     * the query is only EXPLAINed. Index and row filters can only drop rows from there, so it is a
     * bound for them too. A full scan, or an interval scan whose intervals are evaluated only when
     * the cursor opens, answers -1 and leaves the planner to its whole-table count, as does a table
     * whose reader is out of date.
     * <p>
     * Rows a live view holds in memory, not yet in its partitions, are not counted, so for a live
     * view this can be below the rows the scan returns. The planner uses the count to choose between
     * algorithms that return the same rows: an undercount costs speed, never results.
     */
    @Override
    public long estimateRowCountUpperBound(SqlExecutionContext executionContext) {
        if (!partitionFrameCursorFactory.isIntervalScan() || !partitionFrameCursorFactory.isIntervalScanStatic()) {
            // a full scan, or intervals that take bind variable values only when the cursor opens
            return -1;
        }
        try (PartitionFrameCursor cursor = partitionFrameCursorFactory.getCursor(executionContext, columnIndexes, ORDER_ASC)) {
            if (!cursor.supportsSizeCalculation()) {
                return -1;
            }
            final RecordCursor.Counter counter = new RecordCursor.Counter();
            cursor.calculateSizeUpperBound(counter);
            return counter.get();
        } catch (SqlException | CairoException | TableReferenceOutOfDateException e) {
            // e.g. a bind variable the intervals depend on has no value yet at compile time, or the
            // table changed since the query was parsed: the planner falls back to the whole-table count
            return -1;
        }
    }

    @Override
    public String getBaseColumnName(int columnIndex) {
        return partitionFrameCursorFactory.getMetadata().getColumnName(columnIndexes.getQuick(columnIndex));
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        PageFrameCursor frameCursor = initPageFrameCursor(executionContext);
        try {
            return initRecordCursor(frameCursor, executionContext);
        } catch (Throwable e) {
            frameCursor.close();
            throw e;
        }
    }

    @Override
    public TableToken getTableToken() {
        return partitionFrameCursorFactory.getTableToken();
    }

    @Override
    public boolean hasParquetConvertedColumns(SqlExecutionContext executionContext) {
        final CairoEngine engine = executionContext.getCairoEngine();
        final TableToken tableToken = partitionFrameCursorFactory.getTableToken();
        engine.getMetadataCache().hydrateTableOnDemand(tableToken);
        try (MetadataCacheReader metadataRO = engine.getMetadataCache().readLock()) {
            final CairoTable table = metadataRO.getTable(tableToken);
            if (table == null || !table.hasParquetPartitions()) {
                return false;
            }
        }
        // A column re-keyed by ALTER COLUMN TYPE has writerIndex != originalWriterIndex.
        // The reader metadata held by partitionFrameCursorFactory carries the chain head
        // (originalWriterIndex), unlike the projected query metadata seen downstream.
        final RecordMetadata metadata = partitionFrameCursorFactory.getMetadata();
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            final TableColumnMetadata columnMetadata = metadata.getColumnMetadata(i);
            if (columnMetadata.getWriterIndex() != columnMetadata.getOriginalWriterIndex()) {
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean supportsUpdateRowId(TableToken tableToken) {
        return partitionFrameCursorFactory.supportsTableRowId(tableToken);
    }

    @Override
    protected void _close() {
        final TablePageFrameCursor pageFrameCursor = this.pageFrameCursor;
        this.pageFrameCursor = null;
        final PartitionFrameCursorFactory partitionFrameCursorFactory = this.partitionFrameCursorFactory;
        this.partitionFrameCursorFactory = null;
        Throwable failure = Misc.freeBestEffort(null, pageFrameCursor);
        failure = Misc.freeBestEffort(failure, partitionFrameCursorFactory);
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * Initializes the page frame cursor.
     *
     * @param executionContext the SQL execution context
     * @return the initialized page frame cursor
     * @throws SqlException if initialization fails
     */
    protected TablePageFrameCursor initPageFrameCursor(SqlExecutionContext executionContext) throws SqlException {
        final int order = partitionFrameCursorFactory.getOrder();
        PartitionFrameCursor partitionFrameCursor = partitionFrameCursorFactory.getCursor(executionContext, columnIndexes, ORDER_ANY);
        if (pageFrameCursor == null) {
            if (order == ORDER_ASC || order == ORDER_ANY) {
                final FwdTableReaderPageFrameCursor fwdCursor = new FwdTableReaderPageFrameCursor(
                        columnIndexes,
                        columnSizeShifts,
                        partitionFrameCursorFactory.getPushdownFilterConditions(),
                        1 // used for single-threaded exec plans
                );
                fwdCursor.setIndexScan(isIndexScan());
                pageFrameCursor = fwdCursor;
            } else {
                final BwdTableReaderPageFrameCursor bwdCursor = new BwdTableReaderPageFrameCursor(
                        columnIndexes,
                        columnSizeShifts,
                        partitionFrameCursorFactory.getPushdownFilterConditions(),
                        1 // used for single-threaded exec plans
                );
                bwdCursor.setIndexScan(isIndexScan());
                pageFrameCursor = bwdCursor;
            }
        }
        return pageFrameCursor.of(executionContext, partitionFrameCursor);
    }

    /**
     * Returns true when the column that the metadata marks as this factory's timestamp reads the designated timestamp
     * of the table, rather than another column that a {@code timestamp(col)} clause names.
     *
     * @return true if the factory's timestamp is the table's designated timestamp
     */
    protected boolean isTimestampTableDesignated() {
        final int timestampIndex = getMetadata().getTimestampIndex();
        // columnIndexes maps the factory's columns to the reader's, and the partition frame factory holds the
        // reader's metadata
        return timestampIndex > -1
                && columnIndexes.getQuick(timestampIndex) == partitionFrameCursorFactory.getMetadata().getTimestampIndex();
    }

    /**
     * Initializes the record cursor from the page frame cursor.
     *
     * @param frameCursor      the page frame cursor
     * @param executionContext the SQL execution context
     * @return the initialized record cursor
     * @throws SqlException if initialization fails
     */
    protected abstract RecordCursor initRecordCursor(
            PageFrameCursor frameCursor,
            SqlExecutionContext executionContext
    ) throws SqlException;

    /**
     * Whether the record cursor's rows come from an index. Its frames are then sized by
     * {@link io.questdb.cairo.CairoConfiguration#getSqlIndexScanPageFrameMaxRows()}: an index scan
     * walks the index key once per frame, whatever the frame holds, so on a large partition
     * full-scan-sized frames make it pay for the rows it skips.
     *
     * @return true for a scan driven by an index
     */
    protected boolean isIndexScan() {
        return false;
    }
}
