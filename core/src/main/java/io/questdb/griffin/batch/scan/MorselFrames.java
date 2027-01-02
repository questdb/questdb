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

import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableReaderSnapshot;
import io.questdb.cairo.sql.ColumnMapping;
import io.questdb.cairo.sql.MmapPrefetchCoordinator;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.std.IntHashSet;
import org.jetbrains.annotations.Nullable;

/**
 * The scan whose frames a {@link MorselSource} reads, as the source sees it: a {@link TableScan}, whose frames are
 * mapped, or an {@link IoTableScan}, of whose Parquet partitions the source reads the row groups with explicit reads.
 */
interface MorselFrames {

    /**
     * Whether {@link #nextMorsel} cuts the next morsel from the frame it has open, whose addresses {@code target} holds.
     */
    default boolean canClaimAtOnce(MorselSource target) {
        return false;
    }

    /**
     * The VARCHAR query columns that may decode in aux-only mode (16-byte aux headers without payload bytes), or null.
     */
    default @Nullable IntHashSet auxOnlyColumns() {
        return null;
    }

    /**
     * The VARCHAR query columns that may decode directly into dictionary codes ({@link ColumnView#LAYOUT_DICT}) when
     * read from Parquet files, or null.
     */
    default @Nullable IntHashSet dictColumns() {
        return null;
    }

    /**
     * The columns of a decoded frame that a consumer reads to choose and order its rows, which reads the others back
     * itself, see {@link TableScan#earlyColumns()}, or null when the batches hold every column.
     */
    @Nullable IntHashSet earlyColumns();

    /**
     * The subset of {@link #earlyColumns()} needed when a dictionary filter decides the segment's filter predicate
     * (omitting columns read only by that filter), or {@link #earlyColumns()} when no narrower set applies.
     */
    default @Nullable IntHashSet decidedEarlyColumns() {
        return earlyColumns();
    }

    /**
     * The columns of the scan in the table.
     */
    ColumnMapping getColumnMapping();

    default @Nullable int[] getCoveringMapping() {
        return null;
    }

    /**
     * Mapped backing pages of an external file scan (such as {@code read_parquet()}), or null when the scan reads a table
     * snapshot or has no mapped backing pages.
     */
    default @Nullable BufferOwner getExternalPages() {
        return null;
    }

    RecordMetadata getMetadata();

    /**
     * Returns the immutable single-column prefilter pushed down from a terminal sink, or null.
     */
    default @Nullable ScanPrefilter getScanPrefilter() {
        return null;
    }

    /**
     * Returns the native {@code OrderBy} handle when a Top-K sink pushed its dynamic bar down to this scan, or 0.
     */
    default long getTopKOrderBy() {
        return 0;
    }

    /**
     * Returns the scan column index of the primary Top-K sort key, or -1 when no Top-K pruner is bound.
     */
    default int getTopKScanColumn() {
        return -1;
    }

    /**
     * Returns the scan column type of the primary Top-K sort key, or {@link ColumnType#UNDEFINED}.
     */
    default int getTopKScanColumnType() {
        return ColumnType.UNDEFINED;
    }

    /**
     * The snapshot of the table that the scan reads, or null when it reads no table.
     */
    @Nullable TableReaderSnapshot getSnapshot();

    /**
     * The transaction in which the row ids of the table are valid, see {@link TableScan.RowIds#TABLE}.
     */
    long getUpdateTxn();

    boolean isBackward();

    /**
     * Whether the scan has a small row bound or brief consumer demand so cross-row-group {@code mmap} lookahead should
     * start at {@code 0} on the first row group and ramp up only if earlier row groups do not satisfy the limit.
     */
    default boolean isBriefScan() {
        return false;
    }

    /**
     * Maximum number of upcoming row groups to prefetch ahead on {@code mmap}-backed Parquet scans.
     */
    default int prefetchLookaheadRgs() {
        return isBriefScan() ? 0 : ParquetPartitionDecoder.DEFAULT_PREFETCH_LOOKAHEAD_RGS;
    }

    /**
     * Byte budget for coordinated cross-worker {@code MADV_WILLNEED} read-ahead ahead of the active row group.
     */
    default long prefetchLookaheadBudgetBytes() {
        return MmapPrefetchCoordinator.DEFAULT_LOOKAHEAD_BUDGET_BYTES;
    }

    default boolean isExternal() {
        return false;
    }

    default boolean isIndexRowsDeferred() {
        return false;
    }

    boolean isIndexed();

    /**
     * Whether the morsels deliver their rows from the last to the first.
     */
    default boolean isRowBackward() {
        return isBackward();
    }

    /**
     * Whether a terminal sink is in its initial admission lead phase so scans avoid oversized
     * upfront decodes and speculative read-ahead until admission decides.
     */
    default boolean isSinkAdmitting() {
        return false;
    }

    SymbolTable newSymbolTable(int columnIndex);

    /**
     * Hands the next morsel of at most {@code maxRows} rows to {@code target}; false when the scan has no more rows.
     */
    default boolean nextMorsel(MorselSource target, int maxRows) {
        throw new UnsupportedOperationException("the reader of the scan claims for its sources");
    }

    /**
     * The ids the rows of the open scan carry, see {@link BatchView#getRowId}.
     */
    TableScan.RowIds rowIds();
}
