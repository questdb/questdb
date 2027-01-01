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

package io.questdb.griffin.engine.table.parquet;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.std.DirectIntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Transient;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;

public class PartitionUpdater implements QuietCloseable {
    private long ptr;

    public PartitionUpdater() {
    }

    /**
     * Inserts a row group at {@code position}, which makes no claim about dedup key order, see
     * {@link #addRowGroup(int, long, PartitionDescriptor, long)}.
     */
    public void addRowGroup(int position, long rowOffset, PartitionDescriptor descriptor) {
        addRowGroup(position, rowOffset, descriptor, ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET);
    }

    /**
     * Inserts a row group at {@code position}; {@code rowOffset} is the output row where it starts,
     * see {@link #setColumnTopRowLimit(long)}.
     *
     * @param dedupSortVersion the dedup version that {@code _pm} records for the row group, see
     *                         {@link ParquetMetaFileReader#getRowGroupDedupSortVersion}: the caller vouches
     *                         that the rows of the descriptor are in that order.
     *                         {@link ParquetMetaFileReader#DEDUP_SORT_VERSION_UNSET} makes no claim.
     */
    public void addRowGroup(int position, long rowOffset, PartitionDescriptor descriptor, long dedupSortVersion) {
        final int columnCount = descriptor.getColumnCount();
        final long rowCount = descriptor.getPartitionRowCount();
        final int timestampIndex = descriptor.getTimestampIndex();
        try {
            assert ptr != 0;
            insertRowGroup(
                    ptr,
                    descriptor.tableName.size(),
                    descriptor.tableName.ptr(),
                    position,
                    rowOffset,
                    columnCount,
                    descriptor.getColumnNamesPtr(),
                    descriptor.getColumnNamesLen(),
                    descriptor.getColumnDataPtr(),
                    descriptor.getColumnDataLen(),
                    timestampIndex,
                    rowCount,
                    dedupSortVersion
            );
        } finally {
            descriptor.clear();
        }
    }

    @Override
    public void close() {
        destroy();
    }

    /**
     * Publishes the new {@code _pm} snapshot. In sync modes, an in-place
     * incremental update first fsyncs its appended footer while the old header
     * remains authoritative, patches the header (the MVCC commit signal), then
     * fsyncs the header before the matching {@code _txn} commit. Full creates and
     * rewrites target a non-authoritative file and need only the final fsync.
     * NOSYNC skips both barriers. The caller MUST invoke this after
     * {@link #updateFileMetadata()} and the index build, and before the matching
     * {@code _txn} commit.
     */
    public void commitParquetMeta(boolean sync) {
        assert ptr != 0;
        commitParquetMeta(ptr, sync);
    }

    /**
     * Copies row group {@code rowGroupIndex} of the source file as it is, which makes no claim about dedup key order,
     * see {@link #copyRowGroup(int, ParquetMetaFileReader)}.
     */
    public void copyRowGroup(int rowGroupIndex) {
        assert ptr != 0;
        copyRowGroup(ptr, rowGroupIndex, ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET, 0);
    }

    /**
     * Copies row group {@code rowGroupIndex} of the source file as it is. The copy keeps the rows and their order, so
     * {@code _pm} records for it the dedup sort claim of the source row group, see
     * {@link ParquetMetaFileReader#getRowGroupDedupSortVersion}: its version, and the keys of its first and last rows.
     *
     * @param source the {@code _pm} of the source file
     */
    public void copyRowGroup(int rowGroupIndex, ParquetMetaFileReader source) {
        assert ptr != 0;
        final long dedupSortVersion = source.getRowGroupDedupSortVersion(rowGroupIndex);
        copyRowGroup(
                ptr,
                rowGroupIndex,
                dedupSortVersion,
                dedupSortVersion == ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET ? 0 : source.getOrCreateNativeReaderPtr()
        );
    }

    /**
     * Copies a row group from the source file, appending null column chunks
     * for columns present in the target schema but missing from the source.
     *
     * @param rowGroupIndex   index of the row group to copy
     * @param nullColDescAddr native memory address of flat array: pairs of
     *                        [targetSchemaPosition (long), columnType (long)]
     * @param nullColCount    number of null columns
     */
    public void copyRowGroupWithNullColumns(int rowGroupIndex, long nullColDescAddr, int nullColCount) {
        assert ptr != 0;
        copyRowGroupWithNullColumns(ptr, rowGroupIndex, nullColDescAddr, nullColCount);
    }

    /**
     * Keeps the identity index row map on an incremental {@code _pm} update, for a table without a symbol index: no
     * index file refers to index rows, and an older binary rejects a footer that carries a map.
     */
    public void dropIndexRowMap() {
        assert ptr != 0;
        dropIndexRowMap(ptr);
    }

    public long getResultParquetMetaFileSize() {
        assert ptr != 0;
        return getResultParquetMetaFileSize(ptr);
    }

    public long getResultUnusedBytes() {
        assert ptr != 0;
        return getResultUnusedBytes(ptr);
    }

    /**
     * Returns whether the update can leave the row groups {@code [rowGroupLo, rowGroupHi]} of the source file as
     * they are instead of re-encoding, from output row {@code rowOffset}, the rows they hold in one row group, as a
     * merge that replaces their rows with identical rows does: the re-encode writes the same NULLs and keeps the
     * same column tops, see {@link #setColumnTopRowLimit(long)}. Call after {@link #setColumnTopRowLimit(long)}
     * and before the update writes a row group.
     */
    public boolean isRowGroupRewriteUnchanged(int rowGroupLo, int rowGroupHi, long rowOffset) {
        assert ptr != 0;
        return isRowGroupRewriteUnchanged(ptr, rowGroupLo, rowGroupHi, rowOffset);
    }

    /**
     * Binds this updater to the source/target fds and sizes for an in-place
     * {@code _pm} update. Three easily-confused sizes: {@code parquetMetaFileSize}
     * is the parse anchor (the committed head from {@code _txn}, not the raw
     * header a rolled-back update may leave ahead); {@code appendBase} is the
     * header offset where new footer bytes land (equals the anchor outside the
     * crash window); {@code existingParquetFileSize} is the {@code data.parquet}
     * size, with {@code <= 0} selecting the full-create path.
     */
    public void of(
            @Transient LPSZ srcPath,
            int readerFd,
            long readFileSize,
            int writerFd,
            long writeFileSize,
            int timestampIndex,
            long compressionCodec,
            boolean statisticsEnabled,
            boolean rawArrayEncoding,
            long rowGroupSize,
            long dataPageSize,
            double bloomFilterFpp,
            double minCompressionRatio,
            int parquetMetaFd,
            long parquetMetaFileSize,
            long appendBase,
            long existingParquetFileSize,
            long seqTxn
    ) {
        of(
                srcPath,
                readerFd,
                readFileSize,
                writerFd,
                writeFileSize,
                timestampIndex,
                compressionCodec,
                statisticsEnabled,
                rawArrayEncoding,
                rowGroupSize,
                dataPageSize,
                bloomFilterFpp,
                minCompressionRatio,
                parquetMetaFd,
                parquetMetaFileSize,
                appendBase,
                existingParquetFileSize,
                seqTxn,
                false
        );
    }

    public void of(
            @Transient LPSZ srcPath,
            int readerFd,
            long readFileSize,
            int writerFd,
            long writeFileSize,
            int timestampIndex,
            long compressionCodec,
            boolean statisticsEnabled,
            boolean rawArrayEncoding,
            long rowGroupSize,
            long dataPageSize,
            double bloomFilterFpp,
            double minCompressionRatio,
            int parquetMetaFd,
            long parquetMetaFileSize,
            long appendBase,
            long existingParquetFileSize,
            long seqTxn,
            boolean byteStreamSplitEnabled
    ) {
        final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_PARQUET_PARTITION_UPDATER);
        destroy();
        ptr = create(  // throws CairoException on error
                allocator,
                srcPath.size(),
                srcPath.ptr(),
                readerFd,
                readFileSize,
                writerFd,
                writeFileSize,
                timestampIndex,
                compressionCodec,
                statisticsEnabled,
                rawArrayEncoding,
                rowGroupSize,
                dataPageSize,
                bloomFilterFpp,
                minCompressionRatio,
                parquetMetaFd,
                parquetMetaFileSize,
                appendBase,
                existingParquetFileSize,
                seqTxn,
                byteStreamSplitEnabled
        );
    }

    /**
     * Update mode only: removes original row group {@code rowGroupIndex} (pre-update
     * index space, as in {@link #updateRowGroup}). The next footer omits it, leaving its
     * bytes as unused space. Throws CairoException in rewrite mode, on an invalid index,
     * or if the group is already replaced or removed in this pass.
     */
    public void removeRowGroup(int rowGroupIndex) {
        assert ptr != 0;
        removeRowGroup(ptr, rowGroupIndex);
    }

    /**
     * Rewrites the columns in {@code descriptor} and raw-copies every other
     * target-schema column chunk from the source row group. Call
     * {@link #setTargetSchema(PartitionDescriptor)} before this method.
     */
    public void rewriteRowGroupColumns(int rowGroupIndex, PartitionDescriptor descriptor) {
        final int columnCount = descriptor.getColumnCount();
        final long rowCount = descriptor.getPartitionRowCount();
        try {
            assert ptr != 0;
            rewriteRowGroupColumns(
                    ptr,
                    descriptor.tableName.size(),
                    descriptor.tableName.ptr(),
                    rowGroupIndex,
                    columnCount,
                    descriptor.getColumnNamesPtr(),
                    descriptor.getColumnNamesLen(),
                    descriptor.getColumnDataPtr(),
                    descriptor.getColumnDataLen(),
                    descriptor.getTimestampIndex(),
                    rowCount
            );
        } finally {
            descriptor.clear();
        }
    }

    /**
     * Sets the number of leading rows that keep their position and values in the output. The file
     * keeps the column top of a column when the top is below this limit, and a row group written
     * through {@link #updateRowGroup} or {@link #addRowGroup} that starts below a kept top encodes the
     * top rows of a BOOLEAN, BYTE, SHORT or CHAR column, which have no NULL sentinel, as NULLs. The
     * default, 0, zeroes every column top. Call after {@link #of}.
     */
    public void setColumnTopRowLimit(long limit) {
        assert ptr != 0;
        setColumnTopRowLimit(ptr, limit);
    }

    /**
     * Gives a rewrite the {@code _pm} of the file it reads, so that the row groups it copies keep the ASCII flags of
     * their VARCHAR chunks. Without it a copied chunk has no flag: the flag of a whole column, in the parquet footer
     * or in the old header, flags no chunk. Call after {@link #of}, before the first row group.
     *
     * @param parquetMetaAddr     address of the mapped {@code _pm}
     * @param parquetMetaFileSize size of the {@code _pm} snapshot that describes the file, which the map covers
     */
    public void setSourceParquetMeta(long parquetMetaAddr, long parquetMetaFileSize) {
        assert ptr != 0;
        setSourceParquetMeta(ptr, parquetMetaAddr, parquetMetaFileSize);
    }

    /**
     * Sets the target schema for the output file. Call this after {@link #of}
     * when the table schema differs from the source parquet file schema
     * (e.g., after ADD COLUMN or DROP COLUMN).
     *
     * @param descriptor a PartitionDescriptor containing the full target
     *                   schema (column names, IDs, types). Data pointers are
     *                   not required — only schema metadata is used.
     */
    /**
     * Sets the descriptor column ids of the non-timestamp dedup keys, in column id order, see
     * {@link io.questdb.cairo.TableUtils#collectDedupKeyIds}: a row group written with a dedup sort claim records in
     * {@code _pm} the keys of its first and last rows.
     */
    public void setDedupKeyColumns(DirectIntList ids) {
        assert ptr != 0;
        setDedupKeyColumns(ptr, ids.getAddress(), (int) ids.size());
    }

    public void setTargetSchema(PartitionDescriptor descriptor) {
        assert ptr != 0;
        setTargetSchema(
                ptr,
                descriptor.tableName.ptr(),
                descriptor.tableName.size(),
                descriptor.getColumnCount(),
                descriptor.getColumnNamesPtr(),
                descriptor.getColumnNamesLen(),
                descriptor.getColumnDataPtr(),
                descriptor.getColumnDataLen(),
                descriptor.getTimestampIndex()
        );
    }

    // call to this method will update file metadata
    // MUST be called after all row groups have been updated
    // returns the final file size
    public long updateFileMetadata() {
        assert ptr != 0;
        return updateFileMetadata(ptr);
    }

    /**
     * Replaces row group {@code rowGroupId} with one that makes no claim about dedup key order, see
     * {@link #updateRowGroup(int, long, PartitionDescriptor, long)}.
     */
    public void updateRowGroup(int rowGroupId, long rowOffset, PartitionDescriptor descriptor) {
        updateRowGroup(rowGroupId, rowOffset, descriptor, ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET);
    }

    /**
     * Replaces row group {@code rowGroupId}; {@code rowOffset} is the output row where the new row
     * group starts, see {@link #setColumnTopRowLimit(long)}.
     *
     * @param dedupSortVersion the dedup version that {@code _pm} records for the new row group, see
     *                         {@link ParquetMetaFileReader#getRowGroupDedupSortVersion}: the caller vouches
     *                         that the rows of the descriptor are in that order. The version of the row
     *                         group it replaces does not carry over.
     *                         {@link ParquetMetaFileReader#DEDUP_SORT_VERSION_UNSET} makes no claim.
     */
    public void updateRowGroup(int rowGroupId, long rowOffset, PartitionDescriptor descriptor, long dedupSortVersion) {
        final int columnCount = descriptor.getColumnCount();
        final long rowCount = descriptor.getPartitionRowCount();
        final int timestampIndex = descriptor.getTimestampIndex();
        try {
            assert ptr != 0;
            updateRowGroup(  // throws CairoException on error
                    ptr,
                    descriptor.tableName.size(),
                    descriptor.tableName.ptr(),
                    rowGroupId,
                    rowOffset,
                    columnCount,
                    descriptor.getColumnNamesPtr(),
                    descriptor.getColumnNamesLen(),
                    descriptor.getColumnDataPtr(),
                    descriptor.getColumnDataLen(),
                    timestampIndex,
                    rowCount,
                    dedupSortVersion
            );
        } finally {
            descriptor.clear();
        }
    }

    private static native void commitParquetMeta(long impl, boolean sync) throws CairoException;

    private static native void copyRowGroup(
            long impl,
            int rowGroupIndex,
            long dedupSortVersion,
            long sourceParquetMetaReaderPtr
    ) throws CairoException;

    private static native void copyRowGroupWithNullColumns(
            long impl,
            int rowGroupIndex,
            long nullColDescAddr,
            int nullColCount
    ) throws CairoException;

    private static native long create(
            long allocator,
            int srcPathLen,
            long srcPathPtr,
            int readerFd,
            long readFileSize,
            int writerFd,
            long writeFileSize,
            int timestampIndex,
            long compressionCodec,
            boolean statisticsEnabled,
            boolean rawArrayEncoding,
            long rowGroupSize,
            long dataPageSize,
            double bloomFilterFpp,
            double minCompressionRatio,
            int parquetMetaFd,
            long parquetMetaFileSize,
            long appendBase,
            long existingParquetFileSize,
            long seqTxn,
            boolean byteStreamSplitEnabled
    ) throws CairoException;

    private static native void destroy(long impl);

    private static native void dropIndexRowMap(long impl) throws CairoException;

    private static native long getResultParquetMetaFileSize(long impl);

    private static native long getResultUnusedBytes(long impl);

    private static native void insertRowGroup(
            long impl,
            int tableNameLen,
            long tableNamePtr,
            int position,
            long rowOffset,
            int columnCount,
            long columnNamesPtr,
            int columnNamesSize,
            long columnDataPtr,
            long columnDataSize,
            int timestampIndex,
            long rowCount,
            long dedupSortVersion
    ) throws CairoException;

    private static native boolean isRowGroupRewriteUnchanged(long impl, int rowGroupLo, int rowGroupHi, long rowOffset) throws CairoException;

    private static native void removeRowGroup(
            long impl,
            int rowGroupIndex
    ) throws CairoException;

    private static native void rewriteRowGroupColumns(
            long impl,
            int tableNameLen,
            long tableNamePtr,
            int rowGroupIndex,
            int columnCount,
            long columnNamesPtr,
            int columnNamesSize,
            long columnDataPtr,
            long columnDataSize,
            int timestampIndex,
            long rowCount
    ) throws CairoException;

    private static native void setColumnTopRowLimit(long impl, long limit) throws CairoException;

    private static native void setDedupKeyColumns(long impl, long idsAddr, int count) throws CairoException;

    private static native void setSourceParquetMeta(long impl, long parquetMetaAddr, long parquetMetaFileSize) throws CairoException;

    private static native void setTargetSchema(
            long impl,
            long tableNamePtr,
            int tableNameLen,
            int colCount,
            long colNamesPtr,
            int colNamesLen,
            long colDataPtr,
            long colDataLen,
            int timestampIndex
    ) throws CairoException;

    // throws CairoException on error, returns file size
    private static native long updateFileMetadata(long impl);

    private static native void updateRowGroup(
            long impl,
            int tableNameLen,
            long tableNamePtr,
            int rowGroupId,
            long rowOffset,
            int columnCount,
            long columnNamesPtr,
            int columnNamesSize,
            long columnDataPtr,
            long columnDataSize,
            int timestampIndex,
            long rowCount,
            long dedupSortVersion
    ) throws CairoException;

    private void destroy() {
        if (ptr != 0) {
            try {
                destroy(ptr);
            } finally {
                ptr = 0;
            }
        }
    }

    static {
        Os.init();
    }
}
