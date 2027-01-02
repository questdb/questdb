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


import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ReaderScanProfile;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.cutlass.text.CopyExportContext;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.ops.CreateTableOperation;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.cairo.SymbolMapWriter.HEADER_SIZE;
import static io.questdb.griffin.engine.table.parquet.PartitionEncoder.*;

public class CopyExportRequestTask implements Mutable, QuietCloseable {
    private final StreamPartitionParquetExporter streamPartitionParquetExporter = new StreamPartitionParquetExporter();
    private @Nullable BindVariableService bindVariableService;
    private @Nullable CharSequence bloomFilterColumns;
    private int bloomFilterColumnsPosition = -1;
    private double bloomFilterFpp = Double.NaN;
    private int compressionCodec;
    private int compressionLevel;
    private @Nullable CreateTableOperation createOp;
    private int dataPageSize;
    private boolean descending;
    private boolean hasExplicitParquetOptions;
    private CopyExportContext.ExportTaskEntry entry;
    private ParquetExportMode exportMode;
    private CharSequence fileName;
    private @Nullable MemoryTracker memoryTracker;
    private RecordMetadata metadata;
    private long now;
    private int nowTimestampType;
    // what the frames of the temp table belong to, which closes them
    private @Nullable QuietCloseable ownedTempFrames;
    private @Nullable PageFrameCursor pageFrameCursor;
    private int parquetVersion;
    private boolean rawArrayEncoding;
    private long rowGroupMaxBytes = DEFAULT_ROW_GROUP_MAX_BYTES;
    private int rowGroupSize;
    private RecordCursorFactory selectFactory;
    private @Nullable String selectText;
    private boolean statisticsEnabled;
    private String tableName;
    private RecordCursorFactory tempTableFactory;
    private @Nullable StreamWriteParquetCallBack writeCallback;

    public static Status classifyFailureStatus(SqlExecutionCircuitBreaker circuitBreaker) {
        return circuitBreaker.checkIfTrippedNoThrottle() ? Status.CANCELLED : Status.FAILED;
    }

    /**
     * The select text that reads a whole table, for an export that materializes through a temp table. The table
     * name has to go in quoted: a name that needs quoting, such as {@code my table}, otherwise parses as table
     * {@code my} aliased {@code table}, which exports a DIFFERENT table when one named {@code my} exists and
     * fails asynchronously when it does not. Nothing inside the name needs escaping - a double quote is one of
     * the characters {@link io.questdb.cairo.TableUtils#isValidTableName} rejects, so a table name never holds
     * one.
     */
    public static String selectAllText(CharSequence tableName) {
        final StringSink sink = Misc.getThreadLocalSink();
        sink.putAscii("SELECT * FROM \"").put(tableName).putAscii('"');
        return sink.toString();
    }

    public static void validateBloomFilterColumns(@Nullable CharSequence columns, RecordMetadata meta, int position) throws SqlException {
        if (columns == null || columns.isEmpty()) {
            return;
        }
        int start = 0;
        int len = columns.length();
        for (int i = 0; i <= len; i++) {
            if (i == len || columns.charAt(i) == ',') {
                int nameStart = start;
                int nameEnd = i;
                while (nameStart < nameEnd && Character.isWhitespace(columns.charAt(nameStart))) {
                    nameStart++;
                }
                while (nameEnd > nameStart && Character.isWhitespace(columns.charAt(nameEnd - 1))) {
                    nameEnd--;
                }
                if (nameEnd <= nameStart) {
                    throw SqlException.$(position > 0 ? position + start : 0, "empty column name in bloom_filter_columns");
                }
                CharSequence columnName = columns.subSequence(nameStart, nameEnd);
                if (meta.getColumnIndexQuiet(columnName) < 0) {
                    throw SqlException.$(position > 0 ? position + start : 0,
                            "bloom_filter_columns contains non-existent column: ").put(columnName);
                }
                start = i + 1;
            }
        }
    }

    @Override
    public void clear() {
        final RecordCursorFactory selectFactory = this.selectFactory;
        this.selectFactory = null;
        final CreateTableOperation createOp = this.createOp;
        this.createOp = null;
        final RecordCursorFactory tempTableFactory = this.tempTableFactory;
        this.tempTableFactory = null;
        final QuietCloseable ownedFrames = this.ownedTempFrames;
        this.ownedTempFrames = null;
        this.pageFrameCursor = null;

        this.bindVariableService = null;
        this.entry = null;
        this.exportMode = null;
        this.selectText = null;
        this.tableName = null;
        this.fileName = null;
        this.compressionCodec = -1;
        this.compressionLevel = -1;
        this.dataPageSize = -1;
        this.parquetVersion = -1;
        this.rowGroupSize = -1;
        this.statisticsEnabled = true;
        this.now = 0;
        this.nowTimestampType = 0;
        writeCallback = null;
        metadata = null;
        descending = false;
        bloomFilterColumns = null;
        bloomFilterColumnsPosition = -1;
        bloomFilterFpp = Double.NaN;
        rowGroupMaxBytes = DEFAULT_ROW_GROUP_MAX_BYTES;
        hasExplicitParquetOptions = false;

        Throwable cleanupFailure = null;
        try {
            // This owns tracker-charged Rust decode buffers. Release them before the
            // job returns the tracker to its pool, even when another owner fails to close.
            streamPartitionParquetExporter.clear();
        } catch (Throwable th) {
            cleanupFailure = th;
        } finally {
            memoryTracker = null;
        }
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, selectFactory);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, createOp);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, tempTableFactory);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, ownedFrames);
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    @Override
    public void close() {
        final RecordCursorFactory selectFactory = this.selectFactory;
        this.selectFactory = null;
        final CreateTableOperation createOp = this.createOp;
        this.createOp = null;
        final RecordCursorFactory tempTableFactory = this.tempTableFactory;
        this.tempTableFactory = null;
        final QuietCloseable ownedFrames = this.ownedTempFrames;
        this.ownedTempFrames = null;
        this.pageFrameCursor = null;

        // The stream exporter owns tracker-charged decode buffers. Close it before
        // any cursor/factory that can unregister the query and recycle its tracker.
        Throwable cleanupFailure = Misc.freeBestEffort(null, streamPartitionParquetExporter);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, selectFactory);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, createOp);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, tempTableFactory);
        cleanupFailure = Misc.freeBestEffort(cleanupFailure, ownedFrames);
        memoryTracker = null;
        CairoException.rethrowCleanupFailure(cleanupFailure);
    }

    public @Nullable BindVariableService getBindVariableService() {
        return bindVariableService;
    }

    public @Nullable CharSequence getBloomFilterColumns() {
        return bloomFilterColumns;
    }

    public int getBloomFilterColumnsPosition() {
        return bloomFilterColumnsPosition;
    }

    public double getBloomFilterFpp() {
        return bloomFilterFpp;
    }

    public SqlExecutionCircuitBreaker getCircuitBreaker() {
        return entry.getCircuitBreaker();
    }

    public int getCompressionCodec() {
        return compressionCodec;
    }

    public int getCompressionLevel() {
        return compressionLevel;
    }

    public long getCopyID() {
        return entry.getId();
    }

    public @Nullable CreateTableOperation getCreateOp() {
        return createOp;
    }

    public int getDataPageSize() {
        return dataPageSize;
    }

    public CopyExportContext.ExportTaskEntry getEntry() {
        return entry;
    }

    public ParquetExportMode getExportMode() {
        return exportMode;
    }

    public CharSequence getFileName() {
        return fileName;
    }

    public RecordMetadata getMetadata() {
        return metadata;
    }

    public @Nullable MemoryTracker getMemoryTracker() {
        return memoryTracker;
    }

    public long getNow() {
        return now;
    }

    public int getNowTimestampType() {
        return nowTimestampType;
    }

    public @Nullable PageFrameCursor getPageFrameCursor() {
        return pageFrameCursor;
    }

    public int getParquetVersion() {
        return parquetVersion;
    }

    public long getRowGroupMaxBytes() {
        return rowGroupMaxBytes;
    }

    public int getRowGroupSize() {
        return rowGroupSize;
    }

    public SecurityContext getSecurityContext() {
        return entry.getSecurityContext();
    }

    public RecordCursorFactory getSelectFactory() {
        return selectFactory;
    }

    public @Nullable String getSelectText() {
        return selectText;
    }

    public StreamPartitionParquetExporter getStreamPartitionParquetExporter() {
        return streamPartitionParquetExporter;
    }

    public String getTableName() {
        return tableName;
    }

    public @Nullable StreamWriteParquetCallBack getWriteCallback() {
        return writeCallback;
    }

    public boolean hasExplicitParquetOptions() {
        return hasExplicitParquetOptions;
    }

    public boolean isDescending() {
        return descending;
    }

    public boolean isRawArrayEncoding() {
        return rawArrayEncoding;
    }

    public boolean isStatisticsEnabled() {
        return statisticsEnabled;
    }

    public void of(
            CopyExportContext.ExportTaskEntry entry,
            CreateTableOperation createOp,
            String tableName,
            CharSequence fileName,
            int compressionCodec,
            int compressionLevel,
            int rowGroupSize,
            int dataPageSize,
            boolean statisticsEnabled,
            int parquetVersion,
            boolean rawArrayEncoding,
            int nowTimestampType,
            long now,
            boolean descending,
            PageFrameCursor pageFrameCursor, // for streaming export
            RecordMetadata metadata,
            StreamWriteParquetCallBack writeCallback,
            ParquetExportMode exportMode,
            @Nullable String selectText,
            @Nullable CharSequence bloomFilterColumns,
            int bloomFilterColumnsPosition,
            double bloomFilterFpp,
            @Nullable BindVariableService bindVariableService
    ) {
        this.bindVariableService = bindVariableService;
        this.entry = entry;
        this.tableName = tableName;
        this.fileName = fileName;
        this.compressionCodec = compressionCodec;
        this.compressionLevel = compressionLevel;
        this.rowGroupSize = rowGroupSize;
        this.dataPageSize = dataPageSize;
        this.statisticsEnabled = statisticsEnabled;
        this.parquetVersion = parquetVersion;
        this.rawArrayEncoding = rawArrayEncoding;
        this.createOp = createOp;
        this.descending = descending;
        this.pageFrameCursor = pageFrameCursor;
        this.metadata = metadata;
        this.writeCallback = writeCallback;
        this.now = now;
        this.nowTimestampType = nowTimestampType;
        this.exportMode = exportMode;
        this.selectText = selectText;
        this.bloomFilterColumns = bloomFilterColumns;
        this.bloomFilterColumnsPosition = bloomFilterColumnsPosition;
        this.bloomFilterFpp = bloomFilterFpp;
        this.rowGroupMaxBytes = DEFAULT_ROW_GROUP_MAX_BYTES;
        this.hasExplicitParquetOptions = false;
    }

    public void setHasExplicitParquetOptions(boolean hasExplicitParquetOptions) {
        this.hasExplicitParquetOptions = hasExplicitParquetOptions;
    }

    public void setRowGroupMaxBytes(long rowGroupMaxBytes) {
        this.rowGroupMaxBytes = rowGroupMaxBytes;
    }

    public void setCreateOp(@Nullable CreateTableOperation createOp) {
        this.createOp = createOp;
    }

    /**
     * Sets whether the rows that the export streams descend by the timestamp, so that the writer marks the file's
     * designated timestamp descending rather than ascending. Takes effect at the next set-up of the stream exporter.
     */
    public void setDescending(boolean descending) {
        this.descending = descending;
    }

    public void setMemoryTracker(@Nullable MemoryTracker memoryTracker) {
        this.memoryTracker = memoryTracker;
        streamPartitionParquetExporter.setMemoryTracker(memoryTracker);
    }

    public void setSelectFactory(RecordCursorFactory selectFactory) {
        this.selectFactory = selectFactory;
    }

    public void setUpStreamPartitionParquetExporter() {
        if (pageFrameCursor != null) {
            // SEQUENTIAL_EVICT: MADV_SEQUENTIAL/DONTNEED hints plus a hard
            // cleanup backstop on pool return so the pooled reader doesn't
            // accumulate mappings from a multi-partition export.
            pageFrameCursor.setScanProfile(ReaderScanProfile.SEQUENTIAL_EVICT);
            streamPartitionParquetExporter.setUp();
        }
    }

    /**
     * {@code framesOwner}: what {@code pageFrameCursor} belongs to, the cursor itself or the execution that serves it,
     * which the task closes after {@code tempTableFactory}.
     */
    public void setUpStreamPartitionParquetExporter(RecordCursorFactory tempTableFactory, PageFrameCursor pageFrameCursor, QuietCloseable framesOwner, boolean descending) {
        assert this.pageFrameCursor == null;
        this.tempTableFactory = tempTableFactory;
        this.pageFrameCursor = pageFrameCursor;
        this.ownedTempFrames = framesOwner;
        this.metadata = tempTableFactory.getMetadata();
        this.descending = descending;
        // SEQUENTIAL_EVICT: MADV_SEQUENTIAL/DONTNEED hints plus a hard
        // cleanup backstop on pool return so the pooled reader doesn't
        // accumulate mappings from a multi-partition export.
        pageFrameCursor.setScanProfile(ReaderScanProfile.SEQUENTIAL_EVICT);
        streamPartitionParquetExporter.setUp();
    }

    public void setWriteCallback(@Nullable StreamWriteParquetCallBack writeCallback) {
        this.writeCallback = writeCallback;
    }

    // The zero-copy paths hand raw page addresses to the streaming writer. A custom
    // (Delta) frame has none, so reading it would export wrong rows or abort the JVM.
    // Callers route such cursors row by row; this catches a path that does not.
    static void checkRawPageFrame(PageFrame frame) {
        if (frame.getPartitionFrameState() != 0) {
            throw CairoException.critical(0)
                    .put("parquet export cannot read a custom page frame [partitionIndex=")
                    .put(frame.getPartitionIndex())
                    .put(']');
        }
    }

    protected static void parseBloomFilterColumnIndexes(CharSequence columns, RecordMetadata meta, DirectIntList indexes, int bloomFilterColumnsPosition) {
        int start = 0;
        int len = columns.length();
        for (int i = 0; i <= len; i++) {
            if (i == len || columns.charAt(i) == ',') {
                int nameStart = start;
                int nameEnd = i;
                while (nameStart < nameEnd && Character.isWhitespace(columns.charAt(nameStart))) {
                    nameStart++;
                }
                while (nameEnd > nameStart && Character.isWhitespace(columns.charAt(nameEnd - 1))) {
                    nameEnd--;
                }
                if (nameStart >= nameEnd) {
                    throw CairoException.nonCritical().put("empty column name in bloom_filter_columns")
                            .position(bloomFilterColumnsPosition > 0 ? bloomFilterColumnsPosition + start : 0);
                }
                CharSequence columnName = columns.subSequence(nameStart, nameEnd);
                int columnIndex = meta.getColumnIndexQuiet(columnName);
                if (columnIndex >= 0) {
                    indexes.add(columnIndex);
                } else {
                    throw CairoException.nonCritical().put("bloom_filter_columns contains non-existent column: ").put(columnName)
                            .position(bloomFilterColumnsPosition > 0 ? bloomFilterColumnsPosition + start : 0);
                }
                start = i + 1;
            }
        }
    }

    public enum Phase {
        NONE(""),
        WAITING("wait_to_run"),
        POPULATING_TEMP_TABLE("populating_data_to_temp_table"),
        CONVERTING_PARTITIONS("converting_partitions"),
        MOVE_FILES("move_files"),
        DROPPING_TEMP_TABLE("dropping_temp_table"),
        STREAM_SENDING_DATA("stream_sending_data"),
        SUCCESS("success");

        private final String name;

        Phase(String name) {
            this.name = name;
        }

        public String getName() {
            return name;
        }
    }

    public enum Status {
        NONE(""),
        STARTED("started"),
        FINISHED("finished"),
        FAILED("failed"),
        CANCELLED("cancelled");

        private final String name;

        Status(String name) {
            this.name = name;
        }

        public String getName() {
            return name;
        }
    }

    @FunctionalInterface
    public interface StreamWriteParquetCallBack {
        void onWrite(long dataPtr, long dataLen) throws Exception;
    }

    public class StreamPartitionParquetExporter implements Mutable, QuietCloseable {
        // Buffer header size: [8 bytes data_len][8 bytes rows_written_to_row_groups]
        private static final int BUFFER_HEADER_SIZE = 2 * Long.BYTES;
        private final IntList fieldIds = new IntList();
        private final ParquetExportColumnResolver parquetColumnResolver = new ParquetExportColumnResolver();
        private final IntHashSet usedFieldIds = new IntHashSet();
        private DirectIntList bloomFilterColumnIndexes = new DirectIntList(16, MemoryTag.NATIVE_PARQUET_EXPORTER, true);
        private DirectLongList columnData = new DirectLongList(32, MemoryTag.NATIVE_PARQUET_EXPORTER, true);
        private DirectLongList columnMetadata = new DirectLongList(32, MemoryTag.NATIVE_PARQUET_EXPORTER, true);
        private DirectUtf8Sink columnNames = new DirectUtf8Sink(32, false, MemoryTag.NATIVE_PARQUET_EXPORTER);
        private long currentFrameRowCount = 0;
        private long currentPartitionIndex = -1;
        // Reused per frame whose parquet file is not mapped locally: the [parquetIdx, columnType]
        // pairs requested from the decoder, and the buffers it decodes the row group into.
        private DirectIntList decodeColumns = new DirectIntList(32, MemoryTag.NATIVE_PARQUET_EXPORTER, true);
        private RowGroupBuffers decodeRowGroupBuffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_EXPORTER, true);
        private boolean exportFinished = false;
        // Reused per Parquet frame: the file column of each exported column, see ParquetExportColumnResolver.
        private DirectIntList parquetColumns = new DirectIntList(16, MemoryTag.NATIVE_PARQUET_EXPORTER, true);
        // Cumulative count of rows written to Parquet row groups by Rust.
        // Used to determine when partition memory can be safely released.
        private long rowsWrittenToRowGroups = 0;
        private long streamExportCurrentPtr;
        private long streamExportCurrentSize;
        private long streamWriter = -1;
        private long totalRows;

        @Override
        public void clear() {
            // free memory after one query finished, will re-malloc on next query
            Throwable cleanupFailure = Misc.freeBestEffort(null, decodeRowGroupBuffers);
            decodeRowGroupBuffers.setMemoryTracker(null);
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, columnNames);
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, columnData);
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, columnMetadata);
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, bloomFilterColumnIndexes);
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, decodeColumns);
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, parquetColumns);
            try {
                closeWriter();
            } catch (Throwable th) {
                if (cleanupFailure == null) {
                    cleanupFailure = th;
                } else if (th != cleanupFailure) {
                    cleanupFailure.addSuppressed(th);
                }
            }
            streamExportCurrentPtr = 0;
            streamExportCurrentSize = 0;
            rowsWrittenToRowGroups = 0;
            totalRows = 0;
            try {
                freeOwnedPageFrameCursor();
            } catch (Throwable th) {
                if (cleanupFailure == null) {
                    cleanupFailure = th;
                } else if (th != cleanupFailure) {
                    cleanupFailure.addSuppressed(th);
                }
            }
            exportFinished = false;
            CairoException.rethrowCleanupFailure(cleanupFailure);
        }

        @Override
        public void close() {
            Throwable cleanupFailure = null;
            try {
                closeWriter();
            } catch (Throwable th) {
                cleanupFailure = th;
            }

            final DirectIntList decodeColumns = this.decodeColumns;
            this.decodeColumns = null;
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, decodeColumns);
            final DirectIntList parquetColumns = this.parquetColumns;
            this.parquetColumns = null;
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, parquetColumns);
            final RowGroupBuffers decodeRowGroupBuffers = this.decodeRowGroupBuffers;
            this.decodeRowGroupBuffers = null;
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, decodeRowGroupBuffers);
            if (decodeRowGroupBuffers != null) {
                try {
                    decodeRowGroupBuffers.setMemoryTracker(null);
                } catch (Throwable th) {
                    cleanupFailure = Misc.foldCleanupFailure(cleanupFailure, th);
                }
            }
            try {
                freeOwnedPageFrameCursor();
            } catch (Throwable th) {
                cleanupFailure = Misc.foldCleanupFailure(cleanupFailure, th);
            }

            final DirectUtf8Sink columnNames = this.columnNames;
            this.columnNames = null;
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, columnNames);
            final DirectLongList columnData = this.columnData;
            this.columnData = null;
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, columnData);
            final DirectLongList columnMetadata = this.columnMetadata;
            this.columnMetadata = null;
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, columnMetadata);
            final DirectIntList bloomFilterColumnIndexes = this.bloomFilterColumnIndexes;
            this.bloomFilterColumnIndexes = null;
            cleanupFailure = Misc.freeBestEffort(cleanupFailure, bloomFilterColumnIndexes);

            streamExportCurrentPtr = 0;
            streamExportCurrentSize = 0;
            rowsWrittenToRowGroups = 0;
            totalRows = 0;
            exportFinished = false;
            CairoException.rethrowCleanupFailure(cleanupFailure);
        }

        public void finishExport() throws Exception {
            if (exportFinished) {
                clear();
                return;
            }
            long buffer = finishStreamingParquetWrite(streamWriter);
            exportFinished = true;
            streamExportCurrentPtr = buffer + BUFFER_HEADER_SIZE;
            streamExportCurrentSize = Unsafe.getLong(buffer);
            rowsWrittenToRowGroups = Unsafe.getLong(buffer + Long.BYTES);
            assert writeCallback != null;
            writeCallback.onWrite(streamExportCurrentPtr, streamExportCurrentSize);
            clear();
            streamWriter = -1;
        }

        public void freeOwnedPageFrameCursor() {
            if (tempTableFactory != null) {
                final RecordCursorFactory tempTableFactory = CopyExportRequestTask.this.tempTableFactory;
                CopyExportRequestTask.this.tempTableFactory = null;
                final QuietCloseable ownedFrames = ownedTempFrames;
                ownedTempFrames = null;
                CopyExportRequestTask.this.pageFrameCursor = null;
                Throwable cleanupFailure = Misc.freeBestEffort(null, tempTableFactory);
                cleanupFailure = Misc.freeBestEffort(cleanupFailure, ownedFrames);
                CairoException.rethrowCleanupFailure(cleanupFailure);
            }
        }

        public long getCurrentFrameRowCount() {
            return currentFrameRowCount;
        }

        public long getCurrentPartitionIndex() {
            return currentPartitionIndex;
        }

        @TestOnly
        public RowGroupBuffers getDecodeRowGroupBuffers() {
            return decodeRowGroupBuffers;
        }

        public long getRowsWrittenToRowGroups() {
            return rowsWrittenToRowGroups;
        }

        public long getTotalRows() {
            return totalRows;
        }

        public boolean onResume() throws Exception {
            if (streamExportCurrentPtr != 0) {
                assert writeCallback != null;
                while (streamExportCurrentPtr != 0) {
                    writeCallback.onWrite(streamExportCurrentPtr, streamExportCurrentSize);
                    long buffer = writeStreamingParquetChunk(streamWriter, 0, 0);
                    if (buffer != 0) {
                        streamExportCurrentPtr = buffer + BUFFER_HEADER_SIZE;
                        streamExportCurrentSize = Unsafe.getLong(buffer);
                        rowsWrittenToRowGroups = Unsafe.getLong(buffer + Long.BYTES);
                    } else {
                        streamExportCurrentPtr = 0;
                        streamExportCurrentSize = 0;
                    }
                }

                if (!exportFinished) {
                    totalRows += currentFrameRowCount;
                    entry.setStreamingSendRowCount(totalRows);
                }
                return true;
            }
            return false;
        }

        public void setCurrentPartitionIndex(long currentPartitionIndex, long frameRowCount) {
            this.currentPartitionIndex = currentPartitionIndex;
            this.currentFrameRowCount = frameRowCount;
        }

        public void setMemoryTracker(@Nullable MemoryTracker memoryTracker) {
            decodeRowGroupBuffers.close();
            decodeRowGroupBuffers.setMemoryTracker(memoryTracker);
        }

        public void setUp() {
            setUp(metadata, pageFrameCursor, null);
        }

        public void setUpBatch(HybridColumnMaterializer materializer) {
            configureWriter(materializer.getAdjustedMetadata(), materializer.getBatchFrames(), materializer.getBaseColumnMap());
        }

        public void setUp(RecordMetadata adjustedMetadata) {
            setUp(adjustedMetadata, null, null);
        }

        /**
         * Unified writer setup for all export modes.
         *
         * @param meta          column metadata to encode
         * @param pfc           page frame cursor for SYMBOL table lookup, or null for the cursor-based path,
         *                      whose SYMBOL columns take the plain type, never the no-null hint, since a cursor
         *                      can return a NULL symbol that the table's symbol map does not hold, and whose
         *                      writer builds each row group's symbol dictionary from the symbols it uses
         * @param baseColumnMap per-output-column base index for hybrid path, or null for
         *                      direct/temp-table path (where every column is a real table column)
         *                      and for the cursor-based path
         */
        public void setUp(RecordMetadata meta, PageFrameCursor pfc, IntList baseColumnMap) {
            pageFrameCursor = pfc;
            configureWriter(meta, pfc, baseColumnMap);
        }

        private void configureWriter(RecordMetadata meta, PageFrameCursor pfc, IntList baseColumnMap) {
            metadata = meta;
            columnNames.reopen();
            columnMetadata.reopen();
            columnData.reopen();
            assignFieldIds(meta);

            for (int i = 0, n = meta.getColumnCount(); i < n; i++) {
                CharSequence columnName = meta.getColumnName(i);
                final int startSize = columnNames.size();
                columnNames.put(columnName);
                columnMetadata.add(columnNames.size() - startSize);
                final int columnType = meta.getColumnType(i);
                final int fieldId = fieldIds.getQuick(i);

                // A SYMBOL column needs symbol-table metadata when it is a
                // real table column.  In the hybrid path (baseColumnMap != null)
                // only pass-through columns (baseColumnMap >= 0) qualify;
                // in the direct path (baseColumnMap == null) every column is real.
                // The cursor-based path (pfc == null) has none.
                boolean isPassThroughSymbol = ColumnType.isSymbol(columnType)
                        && pfc != null
                        && (baseColumnMap == null || baseColumnMap.getQuick(i) >= 0);

                if (isPassThroughSymbol) {
                    assert pfc != null;
                    int symbolTableIdx = baseColumnMap != null ? baseColumnMap.getQuick(i) : i;
                    StaticSymbolTable symbolTable = pfc.getSymbolTable(symbolTableIdx);
                    assert symbolTable != null;
                    int symbolColumnType = columnType;
                    if (!symbolTable.containsNullValue()) {
                        symbolColumnType |= 1 << 31;
                    }
                    // Mask to 32 bits: symbolColumnType can have bit 31 set (no-null flag),
                    // making it negative. Without the mask, Java sign-extends it to 64 bits
                    // before the OR, clobbering the field id in the upper 32 bits.
                    columnMetadata.add((long) fieldId << 32 | (symbolColumnType & 0xFFFFFFFFL));
                } else {
                    columnMetadata.add((long) fieldId << 32 | (columnType & 0xFFFFFFFFL));
                }
                // Per-column parquet encoding config (third long); the JNI side reads it
                // and stores it in Column::parquet_encoding_config so the writer can honour
                // PARQUET_ENCODING(...) overrides.
                columnMetadata.add(meta.getColumnMetadata(i).getParquetEncodingConfig());
            }

            long bloomFilterIndexesPtr = 0;
            int bloomFilterCount = 0;
            double fpp = Double.isNaN(bloomFilterFpp) ? DEFAULT_BLOOM_FILTER_FPP : bloomFilterFpp;

            if (bloomFilterColumns != null && !bloomFilterColumns.isEmpty()) {
                bloomFilterColumnIndexes.reopen();
                parseBloomFilterColumnIndexes(bloomFilterColumns, metadata, bloomFilterColumnIndexes, bloomFilterColumnsPosition);
                if (bloomFilterColumnIndexes.size() > 0) {
                    bloomFilterIndexesPtr = bloomFilterColumnIndexes.getAddress();
                    bloomFilterCount = (int) bloomFilterColumnIndexes.size();
                }
            }

            streamWriter = createStreamingParquetWriter(
                    Unsafe.getNativeAllocator(MemoryTag.NATIVE_PARQUET_EXPORTER),
                    meta.getColumnCount(),
                    columnNames.ptr(),
                    columnNames.size(),
                    columnMetadata.getAddress(),
                    meta.getTimestampIndex(),
                    descending,
                    ParquetCompression.packCompressionCodecLevel(compressionCodec, compressionLevel),
                    statisticsEnabled,
                    rawArrayEncoding,
                    rowGroupSize,
                    rowGroupMaxBytes,
                    dataPageSize,
                    parquetVersion,
                    bloomFilterIndexesPtr,
                    bloomFilterCount,
                    fpp,
                    0.0,
                    pfc == null
            );
        }

        public void writeHybridFrame(DirectLongList prebuiltColumnData, long frameRowCount) throws Exception {
            assert streamWriter != -1 && writeCallback != null;
            currentFrameRowCount = frameRowCount;
            long buffer = writeStreamingParquetChunk(streamWriter, prebuiltColumnData.getAddress(), frameRowCount);
            while (buffer != 0) {
                streamExportCurrentPtr = buffer + BUFFER_HEADER_SIZE;
                streamExportCurrentSize = Unsafe.getLong(buffer);
                rowsWrittenToRowGroups = Unsafe.getLong(buffer + Long.BYTES);
                writeCallback.onWrite(streamExportCurrentPtr, streamExportCurrentSize);
                buffer = writeStreamingParquetChunk(streamWriter, 0, 0);
            }
            totalRows += frameRowCount;
            entry.setStreamingSendRowCount(totalRows);
            streamExportCurrentPtr = 0;
            streamExportCurrentSize = 0;
        }

        public void writePageFrame(PageFrameCursor frameCursor, PageFrame frame) throws Exception {
            assert streamWriter != -1 && writeCallback != null;
            checkRawPageFrame(frame);
            if (frame.getFormat() == PartitionFormat.NATIVE) {
                columnData.clear();
                final long frameRowCount = frame.getPartitionHi() - frame.getPartitionLo();

                for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                    final int columnType = metadata.getColumnType(i);
                    final long pageAddress = frame.getPageAddress(i);
                    // Var-size columns may have an empty .d file when all values are inlined
                    // into the aux vector (see FwdTableReaderPageFrameCursor for the producer
                    // contract); use the aux address as the column-top detector to avoid
                    // materialising live rows as NULL.
                    final long localColTop;
                    if (ColumnType.isVarSize(columnType)) {
                        localColTop = frame.getAuxPageAddress(i) > 0 ? 0 : frameRowCount;
                    } else {
                        localColTop = pageAddress > 0 ? 0 : frameRowCount;
                    }

                    // Assert alignment for SIMD operations in Rust parquet encoder
                    assert pageAddress == 0 || isAlignedForColumnType(pageAddress, columnType)
                            : "Unaligned address " + pageAddress + " for column type " + ColumnType.nameOf(columnType);

                    if (ColumnType.isSymbol(columnType)) {
                        SymbolMapReader symbolMapReader = (SymbolMapReader) frameCursor.getSymbolTable(i);
                        final MemoryR symbolValuesMem = symbolMapReader.getSymbolValuesColumn();
                        final MemoryR symbolOffsetsMem = symbolMapReader.getSymbolOffsetsColumn();

                        columnData.add(localColTop);
                        columnData.add(pageAddress);
                        columnData.add(frame.getPageSize(i));
                        columnData.add(symbolValuesMem.addressOf(0));
                        columnData.add(symbolValuesMem.size());
                        columnData.add(symbolOffsetsMem.addressOf(HEADER_SIZE));
                        columnData.add(symbolMapReader.getSymbolCount());
                    } else {
                        columnData.add(localColTop);
                        columnData.add(pageAddress);
                        columnData.add(frame.getPageSize(i));
                        columnData.add(frame.getAuxPageAddress(i));
                        columnData.add(frame.getAuxPageSize(i));
                        columnData.add(0L);
                        columnData.add(0L);
                    }
                }

                long buffer = writeStreamingParquetChunk(streamWriter, columnData.getAddress(), frameRowCount);
                while (buffer != 0) {
                    streamExportCurrentPtr = buffer + BUFFER_HEADER_SIZE;
                    streamExportCurrentSize = Unsafe.getLong(buffer);
                    rowsWrittenToRowGroups = Unsafe.getLong(buffer + Long.BYTES);
                    writeCallback.onWrite(streamExportCurrentPtr, streamExportCurrentSize);
                    buffer = writeStreamingParquetChunk(
                            streamWriter,
                            0,
                            0
                    );
                }
            } else {
                columnData.clear();

                for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                    final int columnType = metadata.getColumnType(i);
                    if (ColumnType.isSymbol(columnType)) {
                        SymbolMapReader symbolMapReader = (SymbolMapReader) frameCursor.getSymbolTable(i);
                        final MemoryR symbolValuesMem = symbolMapReader.getSymbolValuesColumn();
                        final MemoryR symbolOffsetsMem = symbolMapReader.getSymbolOffsetsColumn();
                        columnData.add(symbolValuesMem.addressOf(0));
                        columnData.add(symbolValuesMem.size());
                        columnData.add(symbolOffsetsMem.addressOf(HEADER_SIZE));
                        columnData.add(symbolMapReader.getSymbolCount());
                    }
                }

                final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_PARQUET_EXPORTER);
                final ParquetDecoder parquetDecoder = frame.getParquetDecoder();
                // The file keeps its own columns in its own order; read each exported column
                // from the file column that holds it.
                parquetColumns.reopen();
                parquetColumns.clear();
                parquetColumnResolver.resolve(frameCursor, metadata, parquetDecoder, parquetColumns);
                final int parquetColumnCount = (int) parquetColumns.size();
                if (parquetDecoder.getFileAddr() != 0) {
                    // The parquet file is mapped locally, so fast-copy the row group bytes
                    // straight from the mmap.
                    long buffer = writeStreamingParquetChunkFromRowGroup(
                            streamWriter,
                            allocator,
                            columnData.getAddress(),
                            parquetDecoder.getFileAddr(),
                            parquetDecoder.getFileSize(),
                            parquetColumns.getAddress(),
                            parquetColumnCount,
                            frame.getParquetRowGroup(),
                            frame.getParquetRowGroupLo(),
                            frame.getParquetRowGroupHi()
                    );
                    while (buffer != 0) {
                        streamExportCurrentPtr = buffer + BUFFER_HEADER_SIZE;
                        streamExportCurrentSize = Unsafe.getLong(buffer);
                        rowsWrittenToRowGroups = Unsafe.getLong(buffer + Long.BYTES);
                        writeCallback.onWrite(streamExportCurrentPtr, streamExportCurrentSize);
                        buffer = writeStreamingParquetChunkFromRowGroup(
                                streamWriter,
                                allocator,
                                0,
                                0,
                                0,
                                0,
                                0,
                                0,
                                0,
                                0
                        );
                    }
                } else {
                    // The parquet file is not mapped locally (getFileAddr() == 0). Decode the row
                    // group through the decoder, which acquires and pins a decode resource, then
                    // encode from the decoded buffers. The native side copies them into
                    // encoder-owned storage, so the decode resource can be released as soon as
                    // decode returns.
                    final int rowLo = frame.getParquetRowGroupLo();
                    final int rowHi = frame.getParquetRowGroupHi();
                    final int rowCount = rowHi - rowLo;
                    if (rowCount > 0) {
                        decodeColumns.reopen();
                        decodeColumns.clear();
                        for (int i = 0; i < parquetColumnCount; i++) {
                            final int parquetColumn = parquetColumns.get(i);
                            if (parquetColumn != ParquetExportColumnResolver.ABSENT) {
                                // Materialized column types only (never VARCHAR_SLICE) so the decoded
                                // buffers are self-owned and survive the decode-resource release below.
                                decodeColumns.add(parquetColumn);
                                decodeColumns.add(metadata.getColumnType(i));
                            }
                        }
                        decodeRowGroupBuffers.reopen();
                        parquetDecoder.decodeRowGroup(decodeRowGroupBuffers, decodeColumns, frame.getParquetRowGroup(), rowLo, rowHi);
                        final long decodeResource = parquetDecoder.takeDecodeResource();
                        try {
                            long buffer = writeStreamingParquetChunkFromRowGroupBuffers(
                                    streamWriter,
                                    allocator,
                                    columnData.getAddress(),
                                    decodeRowGroupBuffers.ptr(),
                                    parquetColumns.getAddress(),
                                    parquetColumnCount,
                                    rowCount
                            );
                            while (buffer != 0) {
                                streamExportCurrentPtr = buffer + BUFFER_HEADER_SIZE;
                                streamExportCurrentSize = Unsafe.getLong(buffer);
                                rowsWrittenToRowGroups = Unsafe.getLong(buffer + Long.BYTES);
                                writeCallback.onWrite(streamExportCurrentPtr, streamExportCurrentSize);
                                buffer = writeStreamingParquetChunkFromRowGroupBuffers(
                                        streamWriter,
                                        allocator,
                                        0,
                                        0,
                                        0,
                                        0,
                                        0
                                );
                            }
                        } finally {
                            parquetDecoder.releaseDecodeResource(decodeResource);
                        }
                    }
                }
            }
            totalRows += currentFrameRowCount;
            entry.setStreamingSendRowCount(totalRows);
            streamExportCurrentPtr = 0;
            streamExportCurrentSize = 0;
        }

        private static int getRequiredAlignmentForSimd(int columnType) {
            return switch (ColumnType.tagOf(columnType)) {
                // Types using Simd<i64, 8> or Simd<f64, 8>
                case ColumnType.LONG, ColumnType.DOUBLE, ColumnType.TIMESTAMP, ColumnType.DATE -> 8;
                // Types using Simd<i32, 16> or Simd<f32, 16>
                case ColumnType.INT, ColumnType.FLOAT, ColumnType.SYMBOL -> 4;
                // All other types use scalar paths - no SIMD alignment required
                default -> 1;
            };
        }

        /**
         * Checks if the given address is properly aligned for SIMD operations.
         * Only types that use SIMD in Rust parquet encoder require alignment:
         * - LONG, DOUBLE, TIMESTAMP: 8-byte alignment (Simd<i64, 8>, Simd<f64, 8>)
         * - INT, FLOAT, SYMBOL: 4-byte alignment (Simd<i32, 16>, Simd<f32, 16>)
         * Other types (SHORT, BYTE, etc.) use scalar paths and don't require SIMD alignment.
         */
        private static boolean isAlignedForColumnType(long address, int columnType) {
            int alignment = getRequiredAlignmentForSimd(columnType);
            return alignment <= 1 || (address & (alignment - 1)) == 0;
        }

        /**
         * Gives every exported column a distinct Parquet field id, which the writer requires. A column takes the
         * writer index of its table column, so a table export and a scan that passes columns through keep the
         * table's ids, unless an earlier column of the export took that index already, as a column selected twice
         * does. Such a column, and one that reads no table column, takes its position if no other column holds it,
         * else the lowest free id.
         */
        private void assignFieldIds(RecordMetadata meta) {
            final int columnCount = meta.getColumnCount();
            fieldIds.setAll(columnCount, -1);
            usedFieldIds.clear();
            for (int i = 0; i < columnCount; i++) {
                final int writerIndex = meta.getWriterIndex(i);
                if (writerIndex >= 0 && usedFieldIds.add(writerIndex)) {
                    fieldIds.setQuick(i, writerIndex);
                }
            }
            int nextFreeId = 0;
            for (int i = 0; i < columnCount; i++) {
                if (fieldIds.getQuick(i) < 0) {
                    int fieldId = i;
                    if (!usedFieldIds.add(fieldId)) {
                        while (!usedFieldIds.add(nextFreeId)) {
                            nextFreeId++;
                        }
                        fieldId = nextFreeId;
                    }
                    fieldIds.setQuick(i, fieldId);
                }
            }
        }

        private void closeWriter() {
            final long streamWriter = this.streamWriter;
            this.streamWriter = -1;
            if (streamWriter != -1) {
                closeStreamingParquetWriter(streamWriter);
            }
        }
    }
}
