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

import io.questdb.cairo.BulkParallelRunner;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CairoTable;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.MapWriter;
import io.questdb.cairo.MetadataCacheReader;
import io.questdb.cairo.ParquetWindowEncodeScheduler;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.SymbolMapWriter;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.idx.PartitionIndexStreamBuilder;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.griffin.CopyDataProgressReporter;
import io.questdb.griffin.RecordToRowCopier;
import io.questdb.griffin.RecordToRowCopierUtils;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.continuation.Fiber;
import io.questdb.std.BitSet;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.CharSequenceIntHashMap;
import io.questdb.std.Chars;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Lock;
import java.util.function.ToLongFunction;

/**
 * Batch parallel direct-to-Parquet partition sink for {@code CREATE TABLE ... WAL FORMAT PARQUET AS SELECT}
 * and bulk {@code INSERT INTO <format_parquet_table> SELECT ...}.
 * <p>
 * Eliminates WAL double-write amplification by streaming columnar {@link ResultBatch}es into native
 * per-partition accumulators tracked by the query's {@code MemoryTracker}, SIMD-bucketing timestamps
 * into partitions, skipping sorting on already-ordered partitions (or LSD radix sorting out-of-order
 * partitions in Rust), encoding {@code data.parquet} + {@code _pm} in parallel across partitions, and
 * atomically committing them through {@link TableWriter#commitDirectParquetPartitions}.
 * <p>
 * Whenever any eligibility precondition is not met (overlapping committed partition, unsupported
 * column type or layout, deduplication, dropped columns, dependent views, pending WAL txns, or
 * writer contention), the sink drains any buffered rows cleanly into {@link TableWriterAPI} and falls
 * back to the standard WAL/columnar path with zero data loss.
 */
public final class ParquetPartitionSink {
    public static final long DEFAULT_MIN_INSERT_ROWS = 8_192L;

    private static final AtomicInteger ACTIVE_DIRECT_SINKS = new AtomicInteger();
    private static final int APPEND_MEMORY_CAP = 5;
    private static final int APPEND_OK = 0;
    private static final int APPEND_OVERLAP = 1;
    private static final int APPEND_STREAM_OOO = 4;
    private static final int APPEND_UNSUPPORTED_LAYOUT = 3;
    private static final long DEFAULT_HARD_MEM_CAP_BYTES = 128L * 1024L * 1024L;
    private static final long DEFAULT_STREAM_FLUSH_BYTES = 32L * 1024L * 1024L;
    private static final int DRAIN_SLICE_ROWS = 2_048;
    private static final Log LOG = LogFactory.getLog(ParquetPartitionSink.class);
    private static final long MAX_DEFAULT_HARD_MEM_CAP_BYTES = 2L * 1024L * 1024L * 1024L;
    private static final long MAX_ENCODE_WINDOW_BYTES = 64L * 1024L * 1024L;
    private static final long MAX_STREAM_FLUSH_BYTES = 16L * 1024L * 1024L;
    // Sentinel for parquet_meta_fd: Rust opens, writes, and closes _pm beside data.parquet.
    private static final int META_FD_CREATE_BESIDE_DATA = -2;
    private static final long MIN_RAM_SPILL_QUERY_LIMIT_BYTES = 128L * 1024L * 1024L;
    private static final long MIN_STREAMING_LIMIT_BYTES = 1024L * 1024L;
    private static final long MIN_STREAM_FLUSH_BYTES = 512L * 1024L;
    private static final int PARTITION_ENCODE_RESULT_BYTES = 40;
    private static final AtomicLong SHARED_ALLOCATED_BYTES = new AtomicLong();
    private static final AtomicLong SHARED_RESERVED_BYTES = new AtomicLong();
    private static final int SMALL_SORT_INLINE_ROW_THRESHOLD = 4_096;
    private static final AtomicLong SPILLED_RUN_COUNT = new AtomicLong();
    private static final AtomicLong SPILLED_SINK_COUNT = new AtomicLong();
    private static final AtomicLong STAGING_ID = new AtomicLong();
    private static final int STREAM_FLUSH_INFO_LONGS = 4;
    private static final long STREAM_FLAG_CROSS_PART_OOO = 16L;
    private static final long STREAM_FLAG_FINALIZED = 1L;
    private static final long STREAM_FLAG_OPEN_STREAM = 4L;
    private static final long STREAM_FLAG_SORTED = 2L;
    private static final long STREAM_FLAG_SPILLED = 8L;
    private static final int SYMBOL_ENCODE_DESC_BYTES = 56;
    private static final int TS_SCALE_IDENTITY = 0;
    private static final int TS_SCALE_MICRO_TO_NANO = 1;
    private static final int TS_SCALE_NANO_TO_MICRO = 2;
    private static final int UNMAPPED_SYMBOL = -2;

    private static volatile @Nullable Runnable afterStageBeforePublishHook;
    private static volatile boolean isDirectSinkEnabled = true;
    private static volatile long minInsertRowsOverride = -1L;
    private static volatile long spillThresholdOverride = -1L;

    private ParquetPartitionSink() {
    }

    @TestOnly
    public static long getSpilledRunCountForTesting() {
        return SPILLED_RUN_COUNT.get();
    }

    @TestOnly
    public static long getSpilledSinkCountForTesting() {
        return SPILLED_SINK_COUNT.get();
    }

    public static long getMinInsertRows() {
        final long override = minInsertRowsOverride;
        return override > 0 ? override : DEFAULT_MIN_INSERT_ROWS;
    }

    public static long getMinInsertRows(CairoConfiguration configuration) {
        final long override = minInsertRowsOverride;
        return override > 0 ? override : configuration.getSqlDirectParquetSinkMinInsertRows();
    }

    public static boolean isEnabled() {
        return isDirectSinkEnabled;
    }

    public static boolean isEnabled(CairoConfiguration configuration) {
        return isDirectSinkEnabled && configuration.isSqlDirectParquetSinkEnabled();
    }

    @TestOnly
    public static void setAfterStageBeforePublishHookForTesting(@Nullable Runnable hook) {
        afterStageBeforePublishHook = hook;
    }

    @TestOnly
    public static void setEnabledForTesting(boolean isEnabled) {
        isDirectSinkEnabled = isEnabled;
    }

    @TestOnly
    public static void setMinInsertRowsForTesting(long rows) {
        minInsertRowsOverride = rows == DEFAULT_MIN_INSERT_ROWS ? -1L : Math.max(1L, rows);
    }

    @TestOnly
    public static long resolveHardMemCapBytesForTesting(long effectiveMemoryLimit) {
        return resolveHardMemCapBytes(effectiveMemoryLimit);
    }

    @TestOnly
    public static long resolveRamSpillBudgetBytesForTesting(long rawSpillBudgetBytes, long effectiveMemoryLimit) {
        return resolveRamSpillBudgetBytes(rawSpillBudgetBytes, effectiveMemoryLimit, null);
    }

    @TestOnly
    public static void setSpillThresholdBytesForTesting(long bytes) {
        spillThresholdOverride = bytes;
    }

    /**
     * Attempts to execute a {@code CREATE TABLE ... WAL FORMAT PARQUET AS (SELECT ...)} directly into
     * Parquet partitions without opening a {@code WalWriter}.
     * <p>
     * Returns the exact inserted row count ({@code >= 0}) if handled (including clean mid-stream WAL
     * fallback when batches were already consumed), or {@code -1} if ineligible before consuming any
     * rows from {@code cursor} so the caller runs its standard WAL copy path.
     */
    public static long tryCopyCreateTableAsSelect(
            CairoEngine engine,
            SqlExecutionContext context,
            TableToken tableToken,
            RecordCursor cursor,
            RecordMetadata sourceMetadata,
            BytecodeAssembler asm,
            EntityColumnFilter entityColumnFilter,
            long batchSize,
            long o3MaxLag,
            CopyDataProgressReporter reporter,
            int reportFrequency
    ) {
        if (!isEnabled(engine.getConfiguration()) || !tableToken.isWal()) {
            return -1;
        }
        final ResultBatch batch = ResultBatch.of(cursor);
        if (batch == null) {
            return -1;
        }

        final TableWriter writer;
        try {
            writer = engine.getWriter(tableToken, TableUtils.DIRECT_PARQUET_CTAS_LOCK_REASON);
        } catch (EntryUnavailableException e) {
            return -1;
        }

        final DirectPlan plan;
        final LongList existingPartitions = new LongList();
        try {
            final long writerMetaVersion = writer.getMetadataVersion();
            final long structureVersion = engine.getTableSequencerAPI().getStructureVersion(tableToken);
            if (!writer.isEligibleForDirectParquetCommit()) {
                return -1;
            }
            plan = buildPlan(
                    writer.getMetadata(),
                    writerMetaVersion,
                    structureVersion,
                    writer.getPartitionBy(),
                    sourceMetadata,
                    null,
                    writer.getMetadata().getTimestampIndex()
            );
            if (plan == null) {
                return -1;
            }
            writer.copyPartitionTimestamps(existingPartitions);
        } finally {
            writer.close();
        }

        // Stream batches into native DirectParquetSink without holding the TableWriter lock.
        final StagedDirectInsert staged = StagedDirectInsert.tryCreate(
                engine,
                context,
                tableToken,
                plan,
                existingPartitions,
                batchSize,
                o3MaxLag,
                true,
                1L
        );
        assert staged != null;
        try {
            if (reporter != CopyDataProgressReporter.NOOP) {
                reporter.onProgress(CopyDataProgressReporter.Stage.Start, cursor.size());
            }

            final int status = staged.ingestAllBatches(batch, reporter, reportFrequency);
            if (status == APPEND_OK) {
                final long totalRows = staged.getRowCount();
                if (totalRows == 0) {
                    reporter.onProgress(CopyDataProgressReporter.Stage.Finish, 0);
                    return 0;
                }
                if (staged.stageParquetFiles()) {
                    final long committed;
                    final Lock roleLock = engine.getRoleSwitchReadLock();
                    roleLock.lock();
                    try {
                        if (engine.isReadOnlyMode()) {
                            staged.cleanupStagingDir();
                            throw CairoException.readOnlyAccess();
                        }
                        committed = staged.publishStagedPartitions();
                    } finally {
                        roleLock.unlock();
                    }
                    if (committed >= 0) {
                        reporter.onProgress(CopyDataProgressReporter.Stage.Finish, committed);
                        return committed;
                    }
                }
                // Writer became contended or ineligible before commit; drain streamed Parquet
                // files and intact in-RAM buffers cleanly into WalWriter (staged.close() deletes
                // the staging dir after draining).
                return drainAndFinishCreateTableFallback(
                        engine,
                        context,
                        tableToken,
                        staged,
                        batch,
                        cursor,
                        sourceMetadata,
                        asm,
                        entityColumnFilter,
                        batchSize,
                        o3MaxLag,
                        reporter,
                        reportFrequency
                );
            }

            // Mid-stream fallback (invalid timestamp, unsupported layout, or unexpected overlap):
            // batch.ensureRows() may have already polled a batch from cursor, so always drain
            // any buffered rows and finish on the SAME ResultBatch to never drop batch 0.
            return drainAndFinishCreateTableFallback(
                    engine,
                    context,
                    tableToken,
                    staged,
                    batch,
                    cursor,
                    sourceMetadata,
                    asm,
                    entityColumnFilter,
                    batchSize,
                    o3MaxLag,
                    reporter,
                    reportFrequency
            );
        } finally {
            staged.close();
        }
    }

    /**
     * Attempts to stage a bulk {@code INSERT INTO <format_parquet_table> SELECT ...} directly into
     * native Parquet partition buffers without writing to {@code walWriter}.
     * <p>
     * On success, populates {@code outStaged[0]} with a {@link StagedDirectInsert} (whose Parquet
     * files are encoded outside the role-switch read lock and published atomically inside
     * {@code InsertMethod.commit()}) and returns the staged row count ({@code >= 0}).
     * <p>
     * If ineligible before consuming any rows, returns {@code -1} with {@code outStaged[0] = null} so
     * the caller runs its standard copy path. If fallback triggers mid-stream (e.g., overlapping
     * partition on batch N, or unknown-size cursor with fewer than {@link #getMinInsertRows()} rows), drains
     * buffered rows into {@code walWriter}, finishes the remaining rows on the SAME {@link ResultBatch},
     * leaves {@code outStaged[0] = null}, and returns total rows written to {@code walWriter} so the
     * caller commits {@code walWriter} normally.
     */
    public static long tryStageInsertAsSelect(
            CairoEngine engine,
            SqlExecutionContext context,
            TableToken tableToken,
            TableWriterAPI walWriter,
            RecordMetadata sourceMetadata,
            @Nullable IntList sourceToTarget,
            RecordCursor cursor,
            RecordToRowCopier copier,
            int sourceTimestampIndex,
            long batchSize,
            long o3MaxLag,
            ObjList<StagedDirectInsert> outStaged
    ) {
        outStaged.clear();
        final CairoConfiguration configuration = engine.getConfiguration();
        if (!isEnabled(configuration)
                || !tableToken.isWal()
                || sourceTimestampIndex < 0
                || walWriter.getUncommittedRowCount() != 0) {
            return -1;
        }
        final ResultBatch batch = ResultBatch.of(cursor);
        if (batch == null) {
            return -1;
        }
        final long threshold = getMinInsertRows(configuration);
        final long knownSize = cursor.size();
        if (knownSize >= 0 && knownSize < threshold) {
            return -1;
        }

        // Quick metadata-cache pre-filter before touching the writer pool.
        if (!isTableFormatParquetFastCheck(engine, tableToken)) {
            return -1;
        }

        final TableWriter writer;
        try {
            writer = engine.getWriter(tableToken, TableUtils.DIRECT_PARQUET_INSERT_CHECK_LOCK_REASON);
        } catch (EntryUnavailableException e) {
            return -1;
        }

        final DirectPlan plan;
        final LongList existingPartitions = new LongList();
        try {
            final long writerMetaVersion = writer.getMetadataVersion();
            final long structureVersion = engine.getTableSequencerAPI().getStructureVersion(tableToken);
            if (!writer.isEligibleForDirectParquetCommit()
                    || walWriter.getMetadataVersion() != structureVersion
                    || !Chars.equals(writer.getTableToken().getTableName(), walWriter.getTableToken().getTableName())) {
                return -1;
            }
            plan = buildPlan(
                    writer.getMetadata(),
                    writerMetaVersion,
                    structureVersion,
                    writer.getPartitionBy(),
                    sourceMetadata,
                    sourceToTarget,
                    sourceTimestampIndex
            );
            if (plan == null) {
                return -1;
            }
            writer.copyPartitionTimestamps(existingPartitions);
        } finally {
            writer.close();
        }

        final StagedDirectInsert staged = StagedDirectInsert.tryCreate(
                engine,
                context,
                tableToken,
                plan,
                existingPartitions,
                batchSize,
                o3MaxLag,
                false,
                threshold
        );
        if (staged == null) {
            return -1;
        }
        boolean isKept = false;
        try {
            final int status = staged.ingestAllBatches(batch, CopyDataProgressReporter.NOOP, -1);
            if (status == APPEND_OK) {
                final long totalRows = staged.getRowCount();
                if (totalRows == 0) {
                    return 0;
                }
                if (totalRows >= threshold) {
                    outStaged.add(staged);
                    isKept = true;
                    return totalRows;
                }
                // Unknown-size cursor turned out smaller than minInsertRows: drain cleanly to walWriter.
                return staged.drainToWriter(walWriter, batchSize, o3MaxLag);
            }

            // Mid-stream overlap, invalid timestamp, or unsupported layout:
            // batch.ensureRows() may have already polled a batch from cursor, so always drain
            // (0 rows if batch 0 failed) and finish on the SAME ResultBatch to never drop batch 0.
            final long drained = staged.drainToWriter(walWriter, batchSize, o3MaxLag);
            staged.close();
            isKept = true; // already closed above
            final long remaining = finishRemainingBatchesToWriter(
                    engine,
                    context,
                    walWriter,
                    sourceMetadata,
                    sourceToTarget,
                    batch,
                    cursor,
                    copier,
                    sourceTimestampIndex,
                    plan,
                    batchSize,
                    o3MaxLag,
                    CopyDataProgressReporter.NOOP,
                    -1,
                    0L
            );
            return drained + remaining;
        } finally {
            if (!isKept) {
                staged.close();
            }
        }
    }

    private static @Nullable DirectPlan buildPlan(
            TableRecordMetadata targetMetadata,
            long metadataVersion,
            long structureVersion,
            int partitionBy,
            RecordMetadata sourceMetadata,
            @Nullable IntList sourceToTarget,
            int sourceTimestampIndex
    ) {
        if (!PartitionBy.isPartitioned(partitionBy)) {
            return null;
        }
        final int targetColCount = targetMetadata.getColumnCount();
        final int sourceColCount = sourceMetadata.getColumnCount();
        final int targetTsIdx = targetMetadata.getTimestampIndex();
        if (targetColCount <= 0 || targetTsIdx < 0 || sourceTimestampIndex < 0 || sourceTimestampIndex >= sourceColCount) {
            return null;
        }

        final int targetTsType = targetMetadata.getColumnType(targetTsIdx);
        final int sourceTsType = sourceMetadata.getColumnType(sourceTimestampIndex);
        if (!ColumnType.isTimestamp(targetTsType) || !ColumnType.isTimestamp(sourceTsType)) {
            return null;
        }
        final boolean isNanoTarget = ColumnType.isTimestampNano(targetTsType);
        final int tsScaleMode;
        if (sourceTsType == targetTsType) {
            tsScaleMode = TS_SCALE_IDENTITY;
        } else if (!ColumnType.isTimestampNano(sourceTsType) && isNanoTarget) {
            tsScaleMode = TS_SCALE_MICRO_TO_NANO;
        } else if (ColumnType.isTimestampNano(sourceTsType) && !isNanoTarget) {
            tsScaleMode = TS_SCALE_NANO_TO_MICRO;
        } else {
            return null;
        }

        // Map each target column index [0..targetColCount) -> source column index (or -1 if omitted).
        final IntList targetToSource = new IntList(targetColCount);
        targetToSource.setAll(targetColCount, -1);

        final int mappedCount = sourceToTarget != null ? sourceToTarget.size() : targetColCount;
        if (mappedCount > sourceColCount) {
            return null;
        }
        for (int srcCol = 0; srcCol < mappedCount; srcCol++) {
            final int dstCol = sourceToTarget != null ? sourceToTarget.getQuick(srcCol) : srcCol;
            if (dstCol < 0 || dstCol >= targetColCount || targetToSource.getQuick(dstCol) != -1) {
                return null;
            }
            targetToSource.setQuick(dstCol, srcCol);
        }

        if (targetToSource.getQuick(targetTsIdx) != sourceTimestampIndex) {
            return null;
        }

        final IntList targetColIds = new IntList(targetColCount);
        final IntList targetColTypes = new IntList(targetColCount);
        final IntList targetEncConfigs = new IntList(targetColCount);
        final BitSet bloomCols = new BitSet(targetColCount);
        final ObjList<String> targetColNames = new ObjList<>(targetColCount);

        for (int dstCol = 0; dstCol < targetColCount; dstCol++) {
            final int dstType = targetMetadata.getColumnType(dstCol);
            if (dstType <= 0 || !isSupportedDirectType(dstType)) {
                return null;
            }
            final int srcCol = targetToSource.getQuick(dstCol);
            if (srcCol >= 0 && dstCol != targetTsIdx) {
                final int srcType = sourceMetadata.getColumnType(srcCol);
                if (srcType != dstType) {
                    return null;
                }
            }
            final TableColumnMetadata colMeta = targetMetadata.getColumnMetadata(dstCol);
            final int encConfig = colMeta.getParquetEncodingConfig();
            targetColNames.add(targetMetadata.getColumnName(dstCol));
            targetColIds.add(colMeta.getOriginalWriterIndex());
            targetColTypes.add(dstType);
            targetEncConfigs.add(encConfig);
            if (TableUtils.isParquetConfigBloomFilter(encConfig)) {
                bloomCols.set(dstCol);
            }
        }

        final TimestampDriver driver = ColumnType.getTimestampDriver(targetTsType);
        final CommonUtils.TimestampUnitConverter tsConverter = driver.getTimestampUnitConverter(sourceTsType);

        return new DirectPlan(
                targetMetadata.getTableToken().getTableName(),
                metadataVersion,
                structureVersion,
                partitionBy,
                targetTsIdx,
                sourceTimestampIndex,
                targetTsType,
                isNanoTarget,
                tsScaleMode,
                tsConverter,
                targetToSource,
                targetColNames,
                targetColIds,
                targetColTypes,
                targetEncConfigs,
                bloomCols
        );
    }

    private static long drainAndFinishCreateTableFallback(
            CairoEngine engine,
            SqlExecutionContext context,
            TableToken tableToken,
            StagedDirectInsert staged,
            ResultBatch batch,
            RecordCursor cursor,
            RecordMetadata sourceMetadata,
            BytecodeAssembler asm,
            EntityColumnFilter entityColumnFilter,
            long batchSize,
            long o3MaxLag,
            CopyDataProgressReporter reporter,
            int reportFrequency
    ) {
        try (TableWriterAPI walWriter = engine.getTableWriterAPI(tableToken, "create as select")) {
            final long effectiveCommitInterval = batchSize > 0 ? batchSize : Long.MAX_VALUE;
            final DirectPlan plan = staged.plan;
            final long drained;
            try {
                drained = staged.drainToWriter(walWriter, effectiveCommitInterval, o3MaxLag);
            } finally {
                staged.close();
            }

            final RecordMetadata writerMetadata = walWriter.getMetadata();
            entityColumnFilter.of(writerMetadata.getColumnCount());
            final RecordToRowCopier copier = RecordToRowCopierUtils.generateCopier(
                    asm,
                    sourceMetadata,
                    writerMetadata,
                    entityColumnFilter,
                    engine.getConfiguration()
            );
            final long remaining = finishRemainingBatchesToWriter(
                    engine,
                    context,
                    walWriter,
                    sourceMetadata,
                    null,
                    batch,
                    cursor,
                    copier,
                    plan.sourceTsIdx,
                    plan,
                    effectiveCommitInterval,
                    o3MaxLag,
                    reporter,
                    reportFrequency,
                    drained
            );
            if (remaining < 0) {
                throw CairoException.nonCritical().put("could not finish direct parquet create table fallback [table=")
                        .put(tableToken.getTableName()).put(']');
            }
            final Lock roleLock = engine.getRoleSwitchReadLock();
            roleLock.lock();
            try {
                if (engine.isReadOnlyMode()) {
                    walWriter.rollback();
                    throw CairoException.readOnlyAccess();
                }
                walWriter.commit();
            } finally {
                roleLock.unlock();
            }
            reporter.onProgress(CopyDataProgressReporter.Stage.Finish, drained + remaining);
            return drained + remaining;
        }
    }

    private static void commitIntermediateFenced(CairoEngine engine, TableWriterAPI writer, long o3MaxLag) {
        final Lock roleLock = engine.getRoleSwitchReadLock();
        roleLock.lock();
        try {
            if (engine.isReadOnlyMode()) {
                writer.rollback();
                throw CairoException.readOnlyAccess();
            }
            writer.ic(o3MaxLag);
        } finally {
            roleLock.unlock();
        }
    }

    private static long finishRemainingBatchesToWriter(
            CairoEngine engine,
            SqlExecutionContext context,
            TableWriterAPI writer,
            RecordMetadata sourceMetadata,
            @Nullable IntList sourceToTarget,
            ResultBatch batch,
            RecordCursor cursor,
            RecordToRowCopier copier,
            int sourceTimestampIndex,
            DirectPlan plan,
            long commitInterval,
            long o3MaxLag,
            CopyDataProgressReporter reporter,
            int reportFrequency,
            long initialProgressCount
    ) {
        final Record record = cursor.getRecord();
        final CommonUtils.TimestampUnitConverter tsConverter = plan.tsConverter;
        final ToLongFunction<Record> tsFn = tsConverter == null
                ? rec -> rec.getTimestamp(sourceTimestampIndex)
                : rec -> tsConverter.convert(rec.getTimestamp(sourceTimestampIndex));
        final long effectiveCommitInterval = commitInterval > 0 ? commitInterval : Long.MAX_VALUE;

        final long columnarCount = ColumnarTableSink.tryCopyContinuation(
                context,
                writer,
                sourceMetadata,
                sourceToTarget,
                batch,
                cursor.size(),
                record,
                copier,
                tsFn,
                sourceTimestampIndex,
                tsConverter,
                effectiveCommitInterval,
                o3MaxLag,
                reporter,
                reportFrequency,
                initialProgressCount
        );
        if (columnarCount >= 0) {
            return columnarCount;
        }

        // Row-by-row continuation on the SAME ResultBatch when ColumnarTableSink declines (e.g. BINARY).
        final SqlExecutionCircuitBreaker breaker = context.getCircuitBreaker();
        long count = 0;
        long commitTarget = effectiveCommitInterval;
        while (batch.ensureRows()) {
            breaker.statefulThrowExceptionIfTrippedOrYield();
            final int rows = batch.remaining();
            for (int i = 0; i < rows; i++) {
                batch.nextRow();
                final TableWriter.Row row = writer.newRow(tsFn.applyAsLong(record));
                copier.copy(context, record, row);
                row.append();
                if (++count == commitTarget) {
                    commitIntermediateFenced(engine, writer, o3MaxLag);
                    commitTarget += effectiveCommitInterval;
                    breaker.statefulThrowExceptionIfTrippedOrYield();
                }
                if (reportFrequency > 0 && (initialProgressCount + count) % reportFrequency == 0) {
                    reporter.onProgress(CopyDataProgressReporter.Stage.Inserting, initialProgressCount + count);
                }
            }
        }
        return count;
    }

    private static boolean isSupportedDirectType(int type) {
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.BOOLEAN,
                 ColumnType.BYTE,
                 ColumnType.SHORT,
                 ColumnType.CHAR,
                 ColumnType.INT,
                 ColumnType.LONG,
                 ColumnType.DATE,
                 ColumnType.TIMESTAMP,
                 ColumnType.FLOAT,
                 ColumnType.DOUBLE,
                 ColumnType.UUID,
                 ColumnType.IPv4,
                 ColumnType.LONG128,
                 ColumnType.LONG256,
                 ColumnType.GEOBYTE,
                 ColumnType.GEOSHORT,
                 ColumnType.GEOINT,
                 ColumnType.GEOLONG,
                 ColumnType.DECIMAL8,
                 ColumnType.DECIMAL16,
                 ColumnType.DECIMAL32,
                 ColumnType.DECIMAL64,
                 ColumnType.DECIMAL128,
                 ColumnType.DECIMAL256,
                 ColumnType.SYMBOL,
                 ColumnType.VARCHAR,
                 ColumnType.STRING,
                 ColumnType.BINARY -> true;
            default -> false;
        };
    }

    private static boolean isTableFormatParquetFastCheck(CairoEngine engine, TableToken tableToken) {
        try (MetadataCacheReader metaReader = engine.getMetadataCache().readLock()) {
            final CairoTable table = metaReader.getTable(tableToken);
            if (table != null) {
                return table.getTableFormat() == TableUtils.TABLE_FORMAT_PARQUET;
            }
        }
        return true;
    }

    private static long resolveHardMemCapBytes(long effectiveMemoryLimit) {
        return resolveHardMemCapBytes(
                effectiveMemoryLimit,
                Math.max(1, ACTIVE_DIRECT_SINKS.get()),
                SHARED_RESERVED_BYTES.get(),
                SHARED_ALLOCATED_BYTES.get(),
                0L
        );
    }

    private static long resolveHardMemCapBytes(
            long effectiveMemoryLimit,
            int activeSinks,
            long reservedByOthers,
            long totalAllocatedBySinks,
            long myAllocatedBytes
    ) {
        final long spillOverride = spillThresholdOverride;
        if (spillOverride > 0) {
            return spillOverride;
        }
        if (effectiveMemoryLimit > 0 && effectiveMemoryLimit < MIN_STREAMING_LIMIT_BYTES) {
            // Tight sub-MiB trackers (e.g. OOM enforcement tests) let MemoryTracker fail directly.
            return Long.MAX_VALUE;
        }
        final long machineCap = resolveMachineHardMemCapBytes(
                activeSinks,
                reservedByOthers,
                totalAllocatedBySinks,
                myAllocatedBytes
        );
        if (effectiveMemoryLimit >= MIN_STREAMING_LIMIT_BYTES) {
            // Keep headroom below the query memory limit so Mode-3 spill and
            // merge scratch buffers never breach the tracker, while allowing
            // generous query limits to avoid needless spill-merge cycles.
            return Math.max(MIN_STREAM_FLUSH_BYTES, Math.min(machineCap, effectiveMemoryLimit / 4L));
        }
        return machineCap;
    }

    private static long resolveMachineHardMemCapBytes(
            int activeSinks,
            long reservedByOthers,
            long totalAllocatedBySinks,
            long myAllocatedBytes
    ) {
        final int concurrency = Math.max(1, activeSinks);
        final long rssUsed = Unsafe.getRssMemUsed();
        final long nonSinkRss = Math.max(0L, rssUsed - Math.max(0L, totalAllocatedBySinks));
        final long rssLimit = Unsafe.getRssMemLimit();
        if (rssLimit > 0) {
            final long baseFree = Math.max(0L, rssLimit - nonSinkRss);
            final long fairShare = (baseFree >>> 2) / concurrency;
            final long currentFree = Math.max(0L, rssLimit - rssUsed);
            final long headroomShare = Math.max(0L, currentFree + myAllocatedBytes) / (concurrency + 2L);
            final long target = Math.min(fairShare, headroomShare);
            final long floor = concurrency > 1
                    ? MIN_STREAM_FLUSH_BYTES
                    : Math.min(DEFAULT_STREAM_FLUSH_BYTES, Math.max(MIN_STREAM_FLUSH_BYTES, baseFree >>> 3));
            return Math.max(floor, Math.min(MAX_DEFAULT_HARD_MEM_CAP_BYTES, target));
        }
        final long totalPhys = Os.getMemorySizeFromMXBean();
        if (totalPhys <= 0) {
            return Math.max(MIN_STREAM_FLUSH_BYTES, DEFAULT_HARD_MEM_CAP_BYTES / concurrency);
        }
        final long jvmMax = Runtime.getRuntime().maxMemory();
        final long jvmReserve = (jvmMax > 0 && jvmMax < totalPhys) ? jvmMax : 0L;
        final long baseFree = totalPhys - jvmReserve - nonSinkRss;
        if (baseFree <= 0) {
            return Math.max(MIN_STREAM_FLUSH_BYTES, DEFAULT_HARD_MEM_CAP_BYTES / concurrency);
        }
        final long scaled = (baseFree >>> 2) / concurrency;
        final long floor = concurrency == 1 && reservedByOthers == 0L
                ? DEFAULT_HARD_MEM_CAP_BYTES
                : MIN_STREAM_FLUSH_BYTES;
        return Math.max(floor, Math.min(MAX_DEFAULT_HARD_MEM_CAP_BYTES, scaled));
    }

    private static long resolveMachineRamSpillBudgetBytes(
            long rawSpillBudgetBytes,
            int activeSinks,
            long otherReservedBytes
    ) {
        final int concurrency = Math.max(1, activeSinks);
        final long reserved = Math.max(0L, otherReservedBytes);
        final long rssLimit = Unsafe.getRssMemLimit();
        if (rssLimit > 0) {
            final long headroom = rssLimit - Unsafe.getRssMemUsed() - reserved - rawSpillBudgetBytes;
            return headroom > 0 ? ((headroom / 5L) * 2L) / concurrency : 0L;
        }
        final long totalPhys = Os.getMemorySizeFromMXBean();
        if (totalPhys <= 0) {
            return 0L;
        }
        final long jvmMax = Runtime.getRuntime().maxMemory();
        final long jvmReserve = (jvmMax > 0 && jvmMax < totalPhys) ? jvmMax : 0L;
        final long freeEstimate = totalPhys - jvmReserve - Unsafe.getRssMemUsed() - reserved - rawSpillBudgetBytes;
        return freeEstimate > 0 ? ((freeEstimate / 20L) * 9L) / concurrency : 0L;
    }

    private static long resolveRamSpillBudgetBytes(
            long rawSpillBudgetBytes,
            long effectiveMemoryLimit,
            @Nullable MemoryTracker activeMemoryTracker
    ) {
        return resolveRamSpillBudgetBytes(
                rawSpillBudgetBytes,
                effectiveMemoryLimit,
                activeMemoryTracker,
                Math.max(1, ACTIVE_DIRECT_SINKS.get()),
                SHARED_RESERVED_BYTES.get()
        );
    }

    private static long resolveRamSpillBudgetBytes(
            long rawSpillBudgetBytes,
            long effectiveMemoryLimit,
            @Nullable MemoryTracker activeMemoryTracker,
            int activeSinks,
            long otherReservedBytes
    ) {
        // Keep tight test spill caps pure-disk so disk-spill tests stay deterministic.
        if (spillThresholdOverride > 0 && spillThresholdOverride < 16L * 1024L * 1024L) {
            return 0L;
        }
        final long machineBudget = resolveMachineRamSpillBudgetBytes(rawSpillBudgetBytes, activeSinks, otherReservedBytes);
        if (effectiveMemoryLimit > 0L) {
            // RAM spill blocks stay pinned in the query's MemoryTracker until Stage-2 merge completes.
            // Under tight query memory limits, spill directly to disk so Stage-2 merge keeps full headroom.
            if (effectiveMemoryLimit < MIN_RAM_SPILL_QUERY_LIMIT_BYTES) {
                return 0L;
            }
            final long remaining = activeMemoryTracker != null
                    ? activeMemoryTracker.getAvailableBytes()
                    : Math.max(0L, effectiveMemoryLimit - rawSpillBudgetBytes);
            if (remaining <= 0L || rawSpillBudgetBytes >= (remaining >>> 1)) {
                return 0L;
            }
            final long reserve = rawSpillBudgetBytes << 1;
            final long trackerBudget = (remaining - reserve) >>> 2;
            return Math.min(machineBudget, trackerBudget);
        }
        return machineBudget;
    }

    public static native void nativeAbortStreaming(long sinkPtr) throws CairoException;

    public static native int nativeAppendBatch(
            long sinkPtr,
            long descsPtr,
            int colCount,
            int rowCount
    ) throws CairoException;

    public static native void nativeConfigureSpill(
            long sinkPtr,
            long dirPtr,
            int dirLen,
            long thresholdBytes,
            long ramSpillBudgetBytes,
            int workerId
    ) throws CairoException;

    public static native long nativeCreate(
            long allocatorPtr,
            long tableNamePtr,
            int tableNameLen,
            int colCount,
            long colNamesPtr,
            int colNamesLen,
            long colMetaPtr,
            int tsColIdx,
            int partitionBy,
            boolean isNanoTs,
            int tsScaleMode,
            long existingPartitionsPtr,
            int existingPartitionsCount
    ) throws CairoException;

    public static native long nativeCreateSpillRunSet(
            long workerSinkPtrsAddr,
            int workerCount,
            long workerRemapsPtr,
            int workerRemapCount,
            long cancelFlagAddr
    ) throws CairoException;

    public static native void nativeDestroy(long sinkPtr);

    public static native void nativeDestroyEncodeSession(long sessionPtr);

    public static native void nativeDestroySpillRunSet(long runSetPtr);

    public static native void nativeDestroySpilledParquetMerger(long mergerPtr);

    public static native void nativeEncodeColumnChunk(
            long sessionPtr,
            int rgIdx,
            int colIdx,
            int slotIdx,
            long cancelFlagAddr
    ) throws CairoException;

    public static native void nativeEncodeSpilledParquetColumn(
            long mergerPtr,
            int rgIdx,
            int colIdx,
            int slotIdx,
            long cancelFlagAddr
    ) throws CairoException;

    public static native void nativeFillColDescs(
            long sinkPtr,
            int partIdx,
            long outDescsPtr,
            int colCount
    ) throws CairoException;

    public static native void nativeFillSpilledParquetColDescs(
            long mergerPtr,
            long outDescsPtr,
            int colCount
    ) throws CairoException;

    public static native void nativeFinishEncodeSession(
            long sessionPtr,
            long resultOutPtr,
            long cancelFlagAddr
    ) throws CairoException;

    public static native void nativeFinishSort(long sinkPtr, int partIdx) throws CairoException;

    public static native void nativeFinishSpilledParquetMerger(
            long mergerPtr,
            long resultOutPtr,
            long cancelFlagAddr
    ) throws CairoException;

    public static native long nativeGetAllocatedBytes(long sinkPtr);

    public static native long nativeGetBufferedBytes(long sinkPtr);

    public static native void nativeGetColumnBuffers(
            long sinkPtr,
            int partIdx,
            int colIdx,
            long outPtr
    ) throws CairoException;

    public static native int nativeGetMergePlanPartitionCount(long planPtr);

    public static native int nativeGetMergePlanPartitionRawBytes(
            long planPtr,
            long outPtr,
            int capacity
    ) throws CairoException;

    public static native int nativeGetPartitionCount(long sinkPtr);

    public static native int nativeGetPartitionStreamStates(
            long sinkPtr,
            long outPtr,
            int capacity
    ) throws CairoException;

    public static native int nativeGetPartitionSummaries(
            long sinkPtr,
            long outPtr,
            int capacity
    ) throws CairoException;

    public static native int nativeGetSessionRgCount(long sessionPtr);

    public static native int nativeGetSessionWindowRgs(long sessionPtr);

    public static native int nativeGetSpillRunSetPartitionCount(long runSetPtr);

    public static native int nativeGetSpillRunSetPartitionRawBytes(
            long runSetPtr,
            long outPtr,
            int capacity
    ) throws CairoException;

    public static native int nativeGetSpillRunSetPartitions(
            long runSetPtr,
            long outPtr,
            int capacity
    ) throws CairoException;

    public static native long nativeGetTotalRows(long sinkPtr);

    public static native boolean nativeHasSpilled(long sinkPtr);

    public static native void nativeMaterializeSpilledParquetColumn(
            long mergerPtr,
            int colIdx,
            long cancelFlagAddr
    ) throws CairoException;

    public static native void nativeMergePlanDestroy(long planPtr);

    public static native void nativeMergePlanFillColDescs(
            long planPtr,
            int partIdx,
            long outDescsPtr,
            int colCount
    ) throws CairoException;

    public static native void nativeMergePlanFinishSort(long planPtr, int partIdx) throws CairoException;

    public static native void nativeMergePlanGetColumnBuffers(
            long planPtr,
            int partIdx,
            int colIdx,
            long outPtr
    ) throws CairoException;

    public static native void nativeMergePlanMergePartition(
            long planPtr,
            int partIdx,
            boolean isSortNow,
            long cancelFlagAddr
    ) throws CairoException;

    public static native long nativeMergePlanOpenEncodeSession(
            long planPtr,
            int partIdx,
            long destPathPtr,
            int destPathLen,
            int parquetMetaFd,
            long symbolDescsPtr,
            int symbolDescCount,
            long compressionCodec,
            boolean isStatisticsEnabled,
            boolean isRawArrayEncoding,
            long rowGroupSize,
            long rowGroupMaxBytes,
            long dataPageSize,
            int version,
            double bloomFilterFpp,
            double minCompressionRatio,
            long seqTxn,
            int windowRgs,
            boolean isByteStreamSplitEnabled
    ) throws CairoException;

    public static native void nativeMergePlanPermuteColumn(
            long planPtr,
            int partIdx,
            int colIdx,
            long cancelFlagAddr
    ) throws CairoException;

    public static native int nativeMergePlanPrepareSort(
            long planPtr,
            int partIdx,
            long cancelFlagAddr
    ) throws CairoException;

    public static native void nativeMergePlanReleasePartition(long planPtr, int partIdx);

    public static native int nativeNextSpilledParquetChunk(
            long mergerPtr,
            long cancelFlagAddr
    ) throws CairoException;

    public static native long nativeOpenEncodeSession(
            long sinkPtr,
            int partIdx,
            long destPathPtr,
            int destPathLen,
            int parquetMetaFd,
            long symbolDescsPtr,
            int symbolDescCount,
            long compressionCodec,
            boolean isStatisticsEnabled,
            boolean isRawArrayEncoding,
            long rowGroupSize,
            long rowGroupMaxBytes,
            long dataPageSize,
            int version,
            double bloomFilterFpp,
            double minCompressionRatio,
            long seqTxn,
            int windowRgs,
            boolean isByteStreamSplitEnabled
    ) throws CairoException;

    public static native long nativeOpenSpilledParquetMerger(
            long runSetPtr,
            long partTs,
            long destPathPtr,
            int destPathLen,
            int parquetMetaFd,
            long symbolDescsPtr,
            int symbolDescCount,
            long compressionCodec,
            boolean isStatisticsEnabled,
            boolean isRawArrayEncoding,
            long rowGroupSize,
            long rowGroupMaxBytes,
            long dataPageSize,
            int version,
            double bloomFilterFpp,
            double minCompressionRatio,
            long seqTxn,
            long cancelFlagAddr,
            boolean isByteStreamSplitEnabled
    ) throws CairoException;

    public static native void nativePermuteColumn(
            long sinkPtr,
            int partIdx,
            int colIdx,
            long cancelFlagAddr
    ) throws CairoException;

    public static native int nativePrepareSort(
            long sinkPtr,
            int partIdx,
            long cancelFlagAddr
    ) throws CairoException;

    public static native int nativePrepareSpilledParquetChunkEncode(long mergerPtr) throws CairoException;

    public static native void nativeReleaseRemappedSymbols(long sinkPtr, int partIdx);

    public static native void nativeRemapSymbolColumn(
            long sinkPtr,
            int partIdx,
            int colIdx,
            long remapPtr,
            long remapLen,
            long cancelFlagAddr
    ) throws CairoException;

    public static native void nativeSpillBuffered(
            long sinkPtr,
            long cancelFlagAddr
    ) throws CairoException;

    public static native void nativeWriteEncodedWindow(
            long sessionPtr,
            int rgCountInWindow,
            long cancelFlagAddr
    ) throws CairoException;

    public static native void nativeWriteSpilledParquetChunk(
            long mergerPtr,
            long cancelFlagAddr
    ) throws CairoException;

    private static native void nativeCommitStreamFlush(
            long flushCtxPtr,
            boolean isFinalize,
            long resultOutPtr,
            long cancelFlagAddr
    ) throws CairoException;

    private static native void nativeDestroyStreamFlush(long flushCtxPtr);

    private static native void nativeEncodeStreamColumnChunk(
            long flushCtxPtr,
            int rgIdx,
            int colIdx,
            int slotIdx,
            long cancelFlagAddr
    ) throws CairoException;

    private static native void nativeFillStreamFlushColDescs(
            long flushCtxPtr,
            long outDescsPtr,
            int colCount
    ) throws CairoException;

    private static native void nativeGetStreamFlushInfo(
            long flushCtxPtr,
            long outInfoPtr
    ) throws CairoException;

    private static native long nativePrepareStreamFlush(
            long sinkPtr,
            int partIdx,
            long destPathPtr,
            int destPathLen,
            int parquetMetaFd,
            long symbolDescsPtr,
            int symbolDescCount,
            long compressionCodec,
            boolean isStatisticsEnabled,
            boolean isRawArrayEncoding,
            long rowGroupSize,
            long rowGroupMaxBytes,
            long dataPageSize,
            int version,
            double bloomFilterFpp,
            double minCompressionRatio,
            long seqTxn,
            int windowRgs,
            long cancelFlagAddr,
            boolean isByteStreamSplitEnabled
    ) throws CairoException;

    private static native void nativeWriteStreamWindow(
            long flushCtxPtr,
            int rgCountInWindow,
            long cancelFlagAddr
    ) throws CairoException;

    private static void writeAbsentDesc(long addr, int colType) {
        Unsafe.putInt(addr + NativeExpressions.COLUMN_DESC_LAYOUT_OFFSET, ColumnView.LAYOUT_ABSENT);
        Unsafe.putInt(addr + NativeExpressions.COLUMN_DESC_TYPE_OFFSET, colType);
        Unsafe.putLong(addr + NativeExpressions.COLUMN_DESC_DATA_OFFSET, 0);
        Unsafe.putLong(addr + NativeExpressions.COLUMN_DESC_DATA_SIZE_OFFSET, 0);
        Unsafe.putLong(addr + NativeExpressions.COLUMN_DESC_AUX_OFFSET, 0);
        Unsafe.putLong(addr + NativeExpressions.COLUMN_DESC_AUX_SIZE_OFFSET, 0);
        Unsafe.putLong(addr + NativeExpressions.COLUMN_DESC_INDEX_OFFSET, 0);
        Unsafe.putInt(addr + NativeExpressions.COLUMN_DESC_IDENTITY_START_OFFSET, 0);
        Unsafe.putInt(addr + NativeExpressions.COLUMN_DESC_IDENTITY_STEP_OFFSET, 1);
        Unsafe.putLong(addr + NativeExpressions.COLUMN_DESC_ERRORS_OFFSET, 0);
        Unsafe.putLong(addr + NativeExpressions.COLUMN_DESC_ERROR_COUNT_OFFSET, 0);
        Unsafe.putLong(addr + NativeExpressions.COLUMN_DESC_SYMBOLS_OFFSET, 0);
        Unsafe.putLong(addr + NativeExpressions.COLUMN_DESC_SLICE_PAGES_OFFSET, 0);
        Unsafe.putLong(addr + NativeExpressions.COLUMN_DESC_SLICE_PAGES_COUNT_OFFSET, 0);
    }

    private static void writeDenseFixedDesc(long addr, int colType, long dataPtr, long dataSize) {
        Unsafe.putInt(addr + NativeExpressions.COLUMN_DESC_LAYOUT_OFFSET, ColumnView.LAYOUT_FIXED);
        Unsafe.putInt(addr + NativeExpressions.COLUMN_DESC_TYPE_OFFSET, colType);
        Unsafe.putLong(addr + NativeExpressions.COLUMN_DESC_DATA_OFFSET, dataPtr);
        Unsafe.putLong(addr + NativeExpressions.COLUMN_DESC_DATA_SIZE_OFFSET, dataSize);
        Unsafe.putLong(addr + NativeExpressions.COLUMN_DESC_AUX_OFFSET, 0);
        Unsafe.putLong(addr + NativeExpressions.COLUMN_DESC_AUX_SIZE_OFFSET, 0);
        Unsafe.putLong(addr + NativeExpressions.COLUMN_DESC_INDEX_OFFSET, 0);
        Unsafe.putInt(addr + NativeExpressions.COLUMN_DESC_IDENTITY_START_OFFSET, 0);
        Unsafe.putInt(addr + NativeExpressions.COLUMN_DESC_IDENTITY_STEP_OFFSET, 1);
        Unsafe.putLong(addr + NativeExpressions.COLUMN_DESC_ERRORS_OFFSET, 0);
        Unsafe.putLong(addr + NativeExpressions.COLUMN_DESC_ERROR_COUNT_OFFSET, 0);
        Unsafe.putLong(addr + NativeExpressions.COLUMN_DESC_SYMBOLS_OFFSET, 0);
        Unsafe.putLong(addr + NativeExpressions.COLUMN_DESC_SLICE_PAGES_OFFSET, 0);
        Unsafe.putLong(addr + NativeExpressions.COLUMN_DESC_SLICE_PAGES_COUNT_OFFSET, 0);
    }

    private static final class DirectPlan {
        final BitSet bloomCols;
        final boolean isNanoTarget;
        final long metadataVersion;
        final int partitionBy;
        final int sourceTsIdx;
        final long structureVersion;
        final String tableName;
        final IntList targetColIds;
        final ObjList<String> targetColNames;
        final IntList targetColTypes;
        final IntList targetEncConfigs;
        final IntList targetToSource;
        final int targetTsIdx;
        final int targetTsType;
        final @Nullable CommonUtils.TimestampUnitConverter tsConverter;
        final int tsScaleMode;

        DirectPlan(
                String tableName,
                long metadataVersion,
                long structureVersion,
                int partitionBy,
                int targetTsIdx,
                int sourceTsIdx,
                int targetTsType,
                boolean isNanoTarget,
                int tsScaleMode,
                @Nullable CommonUtils.TimestampUnitConverter tsConverter,
                IntList targetToSource,
                ObjList<String> targetColNames,
                IntList targetColIds,
                IntList targetColTypes,
                IntList targetEncConfigs,
                BitSet bloomCols
        ) {
            this.tableName = tableName;
            this.metadataVersion = metadataVersion;
            this.structureVersion = structureVersion;
            this.partitionBy = partitionBy;
            this.targetTsIdx = targetTsIdx;
            this.sourceTsIdx = sourceTsIdx;
            this.targetTsType = targetTsType;
            this.isNanoTarget = isNanoTarget;
            this.tsScaleMode = tsScaleMode;
            this.tsConverter = tsConverter;
            this.targetToSource = targetToSource;
            this.targetColNames = targetColNames;
            this.targetColIds = targetColIds;
            this.targetColTypes = targetColTypes;
            this.targetEncConfigs = targetEncConfigs;
            this.bloomCols = bloomCols;
        }
    }

    /**
     * Owns the native {@code DirectParquetSink} buffers and local symbol dictionaries for a
     * staged direct-to-Parquet load until committed or rolled back on {@link #close()}.
     */
    public static final class StagedDirectInsert implements QuietCloseable {
        private final @Nullable MemoryTracker activeMemoryTracker;
        private final long batchSize;
        private final SqlExecutionContext context;
        private final BitSet createdPartDirs;
        private final long effectiveMemoryLimit;
        private final CairoEngine engine;
        private final ObjList<@Nullable SymbolMapReader> existingSymReaders;
        private final BitSet existingSymNullFlags;
        private final IntList expectedSymbolCounts;
        private final boolean isDynamicHardCap;
        private final boolean isStreamingMemoryCapEnabled;
        private final ObjList<CharSequenceIntHashMap> localSymMaps;
        private final ObjList<DirectIntList> localSymScratch;
        private final ObjList<ObjList<String>> localSymValues;
        private final ObjList<ObjList<String>> newSymbolsToAdd;
        private final long o3MaxLag;
        private final ObjList<@Nullable PartitionIndexStreamBuilder> openPartIdxBuilders;
        private final BulkParallelRunner parallelRunner;
        private final DirectPlan plan;
        private final LongList projOffsAddrs;
        private final LongList projOffsCaps;
        private final ObjList<DirectIntList> projRemapLists;
        private final LongList projValsAddrs;
        private final LongList projValsCaps;
        private final LongList projValsLens;
        private final LongList stagedPartitionMeta;
        private final long streamFlushBytes;
        private final long streamStartThreshold;
        private final int symColCount;
        private final IntList symColIndices;
        private final LongList symLastGens;
        private final ObjList<SymbolTable> symLastTables;
        private final ObjList<IntList> symSrcToLocal;
        private final BitSet symbolNullFlags;
        private final IntList syncedLocalSymCounts;
        private final TableToken tableToken;
        private long cancelFlagAddr;
        private long descBufAddr;
        private long descBufSize;
        private long hardMemCapBytes;
        private boolean hasSpilledPartitions;
        private boolean hasStreamedPartitions;
        private boolean hasUnretainedTracker;
        private @Nullable PartitionIndexStreamBuilder.Factory indexFactory;
        private @Nullable GenericRecordMetadata indexFsyncMeta;
        private boolean isInputUnsortedOrCrossOoo;
        private boolean isParquetStaged;
        private boolean isRegisteredActiveSink;
        private boolean isSpillConfigured;
        private boolean isStagingCreated;
        private boolean isStagingFilesSynced;
        private boolean isStagingInitialized;
        private long reservedMemBytes;
        private long reservedRamSpillBytes;
        private @Nullable MemoryTracker retainedMemoryTracker;
        private long sinkPtr;
        private long trackedAllocatedBytes;
        private @Nullable long[] snapshotColNameTxns;
        private int snapshotFlushMode;
        private long snapshotMetadataVersion;
        private long snapshotSeqTxn;
        private long snapshotStructureVersion;
        private long snapshotTxn;
        private int spilledParquetPartCount;
        private @Nullable String stagedDirName;
        private @Nullable Path stagedRoot;
        private int stagingRootLen;
        private long symDescsAddr;
        private long symDescsBytes;
        private @Nullable TableReader symTableReader;

        static @Nullable StagedDirectInsert tryCreate(
                CairoEngine engine,
                SqlExecutionContext context,
                TableToken tableToken,
                DirectPlan plan,
                LongList existingPartitions,
                long batchSize,
                long o3MaxLag,
                boolean isSyncLifetime,
                long streamStartThreshold
        ) {
            final MemoryTracker rawTracker = context.getMemoryTracker();
            final MemoryTracker retained;
            if (rawTracker != null) {
                if (BufferOwner.retainTracker(rawTracker)) {
                    retained = rawTracker;
                } else if (isSyncLifetime) {
                    retained = null;
                } else {
                    return null;
                }
            } else {
                retained = null;
            }
            return new StagedDirectInsert(
                    engine,
                    context,
                    tableToken,
                    plan,
                    existingPartitions,
                    batchSize,
                    o3MaxLag,
                    rawTracker,
                    retained,
                    streamStartThreshold
            );
        }

        private StagedDirectInsert(
                CairoEngine engine,
                SqlExecutionContext context,
                TableToken tableToken,
                DirectPlan plan,
                LongList existingPartitions,
                long batchSize,
                long o3MaxLag,
                @Nullable MemoryTracker activeTracker,
                @Nullable MemoryTracker retainedTracker,
                long streamStartThreshold
        ) {
            this.activeMemoryTracker = activeTracker;
            this.retainedMemoryTracker = retainedTracker;
            this.hasUnretainedTracker = activeTracker != null && retainedTracker == null;
            this.engine = engine;
            this.context = context;
            this.tableToken = tableToken;
            this.plan = plan;
            this.batchSize = batchSize;
            this.o3MaxLag = o3MaxLag;
            this.parallelRunner = new QueryFiberParallelRunner(engine, context);
            this.openPartIdxBuilders = new ObjList<>();
            this.symColIndices = new IntList();
            this.streamStartThreshold = Math.max(1L, streamStartThreshold);

            final long limit = activeTracker != null ? activeTracker.getEffectiveLimit() : 0L;
            this.effectiveMemoryLimit = limit;
            final long spillOverride = spillThresholdOverride;
            final boolean shouldRegisterActiveSink;
            final long registerLimit;
            if (spillOverride > 0) {
                this.isStreamingMemoryCapEnabled = true;
                this.isDynamicHardCap = false;
                this.streamFlushBytes = Math.max(16L * 1024L, spillOverride >>> 1);
                this.hardMemCapBytes = spillOverride;
                shouldRegisterActiveSink = false;
                registerLimit = 0L;
            } else if (limit > 0 && limit < MIN_STREAMING_LIMIT_BYTES) {
                // Tight sub-MiB trackers (e.g. OOM enforcement tests) let MemoryTracker fail directly.
                this.isStreamingMemoryCapEnabled = false;
                this.isDynamicHardCap = false;
                this.streamFlushBytes = DEFAULT_STREAM_FLUSH_BYTES;
                this.hardMemCapBytes = Long.MAX_VALUE;
                shouldRegisterActiveSink = false;
                registerLimit = 0L;
            } else if (limit >= MIN_STREAMING_LIMIT_BYTES) {
                this.isStreamingMemoryCapEnabled = true;
                this.isDynamicHardCap = true;
                this.streamFlushBytes = Math.max(
                        MIN_STREAM_FLUSH_BYTES,
                        Math.min(MAX_STREAM_FLUSH_BYTES, limit / 5L)
                );
                this.hardMemCapBytes = limit;
                shouldRegisterActiveSink = true;
                registerLimit = limit;
            } else {
                this.isStreamingMemoryCapEnabled = true;
                this.isDynamicHardCap = true;
                this.streamFlushBytes = DEFAULT_STREAM_FLUSH_BYTES;
                this.hardMemCapBytes = Long.MAX_VALUE;
                shouldRegisterActiveSink = true;
                registerLimit = 0L;
            }

            final int colCount = plan.targetColTypes.size();
            this.createdPartDirs = new BitSet();
            this.symbolNullFlags = new BitSet(colCount);
            this.existingSymNullFlags = new BitSet(colCount);
            this.existingSymReaders = new ObjList<>(colCount);
            this.localSymMaps = new ObjList<>(colCount);
            this.localSymValues = new ObjList<>(colCount);
            this.localSymScratch = new ObjList<>(colCount);
            this.symSrcToLocal = new ObjList<>(colCount);
            this.symLastTables = new ObjList<>(colCount);
            this.symLastGens = new LongList(colCount);
            this.expectedSymbolCounts = new IntList(colCount);
            this.newSymbolsToAdd = new ObjList<>(colCount);
            this.syncedLocalSymCounts = new IntList(colCount);
            this.projRemapLists = new ObjList<>(colCount);
            this.projOffsAddrs = new LongList(colCount);
            this.projOffsCaps = new LongList(colCount);
            this.projValsAddrs = new LongList(colCount);
            this.projValsCaps = new LongList(colCount);
            this.projValsLens = new LongList(colCount);
            this.stagedPartitionMeta = new LongList();

            int symCount = 0;
            for (int c = 0; c < colCount; c++) {
                final boolean isSym = ColumnType.isSymbol(plan.targetColTypes.getQuick(c));
                if (isSym) {
                    symCount++;
                    symColIndices.add(c);
                }
                existingSymReaders.add(null);
                localSymMaps.add(isSym ? new CharSequenceIntHashMap() : null);
                localSymValues.add(isSym ? new ObjList<>() : null);
                localSymScratch.add(null);
                symSrcToLocal.add(isSym ? new IntList() : null);
                symLastTables.add(null);
                symLastGens.add(StaticSymbolTable.NO_SYMBOL_TABLE_GENERATION);
                expectedSymbolCounts.add(-1);
                newSymbolsToAdd.add(null);
                syncedLocalSymCounts.add(0);
                projRemapLists.add(null);
                projOffsAddrs.add(0L);
                projOffsCaps.add(0L);
                projValsAddrs.add(0L);
                projValsCaps.add(0L);
                projValsLens.add(0L);
            }
            this.symColCount = symCount;

            long colMetaAddr = 0;
            long existingAddr = 0;
            final long colMetaBytes = (long) colCount * 4L * Long.BYTES;
            final long existingBytes = (long) existingPartitions.size() * Long.BYTES;
            try {
                if (shouldRegisterActiveSink) {
                    this.isRegisteredActiveSink = true;
                    final int active = ACTIVE_DIRECT_SINKS.incrementAndGet();
                    this.hardMemCapBytes = resolveHardMemCapBytes(
                            registerLimit,
                            active,
                            SHARED_RESERVED_BYTES.get(),
                            SHARED_ALLOCATED_BYTES.get(),
                            0L
                    );
                    updateReservation(this.hardMemCapBytes);
                }
                this.stagedRoot = new Path();
                this.cancelFlagAddr = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_PARQUET_EXPORTER);
                Unsafe.putLong(this.cancelFlagAddr, 0L);

                // Allocate descriptor scratch buffer and initialize Rust DirectParquetSink.
                this.descBufSize = (long) colCount * NativeExpressions.COLUMN_DESC_SIZE;
                this.descBufAddr = Unsafe.malloc(descBufSize, MemoryTag.NATIVE_PARQUET_EXPORTER);

                try (DirectUtf8Sink tableNameSink = new DirectUtf8Sink(64, true, MemoryTag.NATIVE_PARQUET_EXPORTER);
                     DirectUtf8Sink colNamesSink = new DirectUtf8Sink(256, true, MemoryTag.NATIVE_PARQUET_EXPORTER)) {
                    tableNameSink.put(plan.tableName);
                    colMetaAddr = Unsafe.malloc(colMetaBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                    for (int c = 0; c < colCount; c++) {
                        final int beforeLen = colNamesSink.size();
                        colNamesSink.put(plan.targetColNames.getQuick(c));
                        final int nameBytes = colNamesSink.size() - beforeLen;
                        final long base = colMetaAddr + (long) c * 4L * Long.BYTES;
                        Unsafe.putLong(base, nameBytes);
                        Unsafe.putLong(base + 8, plan.targetColIds.getQuick(c));
                        Unsafe.putLong(base + 16, plan.targetColTypes.getQuick(c));
                        final long encAndFlags = (plan.targetEncConfigs.getQuick(c) & 0xFFFF_FFFFL)
                                | (plan.bloomCols.get(c) ? (1L << 32) : 0L);
                        Unsafe.putLong(base + 24, encAndFlags);
                    }

                    if (existingBytes > 0) {
                        existingAddr = Unsafe.malloc(existingBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                        for (int i = 0, n = existingPartitions.size(); i < n; i++) {
                            Unsafe.putLong(existingAddr + ((long) i << 3), existingPartitions.getQuick(i));
                        }
                    }

                    final long allocator = Unsafe.getNativeAllocator(MemoryTag.NATIVE_PARQUET_EXPORTER, activeTracker);
                    this.sinkPtr = nativeCreate(
                            allocator,
                            tableNameSink.ptr(),
                            tableNameSink.size(),
                            colCount,
                            colNamesSink.ptr(),
                            colNamesSink.size(),
                            colMetaAddr,
                            plan.targetTsIdx,
                            plan.partitionBy,
                            plan.isNanoTarget,
                            plan.tsScaleMode,
                            existingAddr,
                            existingPartitions.size()
                    );
                }
            } catch (Throwable t) {
                close();
                throw t;
            } finally {
                if (colMetaAddr != 0) {
                    Unsafe.free(colMetaAddr, colMetaBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                if (existingAddr != 0) {
                    Unsafe.free(existingAddr, existingBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
            }
        }

        public void cleanupStagingDir() {
            abortOpenStreamIndexBuilders();
            if (isStagingCreated && stagedRoot != null) {
                stagedRoot.trimTo(stagingRootLen);
                final FilesFacade ff = engine.getConfiguration().getFilesFacade();
                ff.rmdir(stagedRoot);
                isStagingCreated = false;
            }
            if (stagedDirName != null) {
                TableUtils.unregisterDirectParquetStagingDir(stagedDirName);
                stagedDirName = null;
            }
            createdPartDirs.clear();
            spilledParquetPartCount = 0;
            isParquetStaged = false;
            isStagingFilesSynced = false;
            isStagingInitialized = false;
        }

        @Override
        public void close() {
            abortOpenStreamIndexBuilders();
            // Destroy Rust sink first so any open streaming File handles close before rmdir.
            if (sinkPtr != 0) {
                nativeDestroy(sinkPtr);
                sinkPtr = 0;
            }
            updateTrackedAllocated(0L);
            reservedRamSpillBytes = 0L;
            updateReservation(0L);
            if (isRegisteredActiveSink) {
                isRegisteredActiveSink = false;
                ACTIVE_DIRECT_SINKS.decrementAndGet();
            }
            cleanupStagingDir();
            stagedRoot = Misc.free(stagedRoot);
            freeProjectedSymbolResources();
            if (retainedMemoryTracker != null) {
                final MemoryTracker tracker = retainedMemoryTracker;
                retainedMemoryTracker = null;
                final Throwable releaseErr = BufferOwner.releaseRetainedTracker(tracker, null);
                if (releaseErr != null) {
                    LOG.error().$("failed to release retained memory tracker [error=").$(releaseErr).I$();
                }
            } else if (hasUnretainedTracker) {
                hasUnretainedTracker = false;
                MemoryTracker.detachResourceMemoryCurrentThread();
            }
            if (cancelFlagAddr != 0) {
                Unsafe.free(cancelFlagAddr, Long.BYTES, MemoryTag.NATIVE_PARQUET_EXPORTER);
                cancelFlagAddr = 0;
            }
            if (descBufAddr != 0) {
                Unsafe.free(descBufAddr, descBufSize, MemoryTag.NATIVE_PARQUET_EXPORTER);
                descBufAddr = 0;
                descBufSize = 0;
            }
            for (int i = 0, n = localSymScratch.size(); i < n; i++) {
                final DirectIntList list = localSymScratch.getQuick(i);
                if (list != null) {
                    list.close();
                    localSymScratch.setQuick(i, null);
                }
            }
        }

        /**
         * Drains all streamed Parquet files and intact in-RAM partitions from Rust into {@code writer},
         * honoring this insert's {@code batchSize} and {@code o3MaxLag}, then deletes the staging dir.
         */
        public long drainToWriter(TableWriterAPI writer) {
            final long effectiveCommitInterval = batchSize > 0 ? batchSize : Long.MAX_VALUE;
            return drainToWriter(writer, effectiveCommitInterval, o3MaxLag);
        }

        public long getRowCount() {
            return sinkPtr != 0 ? nativeGetTotalRows(sinkPtr) : 0;
        }

        /**
         * Publishes previously staged Parquet partitions atomically via
         * {@link TableWriter#commitDirectParquetPartitions}. Callers on the {@code INSERT} path hold
         * the engine role-switch read lock strictly around this fast metadata publish.
         * <p>
         * Returns committed row count ({@code >= 0}) on success (and cleans up the staging dir), or
         * {@code -1} if a concurrent writer, WAL txn, overlap, or symbol addition requires falling back
         * to {@link #drainToWriter} (preserving any streamed Parquet files in the staging dir until
         * {@link #drainToWriter} or {@link #close()} cleans them up).
         * Throws {@link TableReferenceOutOfDateException} if schema or table name changed.
         */
        public long publishStagedPartitions() {
            if (!isParquetStaged) {
                return -1;
            }
            final TableToken liveToken = engine.getTableTokenIfExists(plan.tableName);
            if (liveToken == null || !liveToken.equals(tableToken)) {
                cleanupStagingDir();
                throw TableReferenceOutOfDateException.of(plan.tableName);
            }
            final TableWriter writer;
            try {
                writer = engine.getWriter(tableToken, TableUtils.DIRECT_PARQUET_COMMIT_LOCK_REASON);
            } catch (EntryUnavailableException e) {
                return -1;
            }
            boolean isCommittedOrFailed = false;
            try {
                stagedRoot.trimTo(stagingRootLen);
                final long committed = writer.commitDirectParquetPartitions(
                        stagedRoot,
                        stagedPartitionMeta,
                        symbolNullFlags,
                        snapshotSeqTxn,
                        snapshotTxn,
                        snapshotMetadataVersion,
                        snapshotStructureVersion,
                        plan.tableName,
                        expectedSymbolCounts,
                        newSymbolsToAdd,
                        isStagingFilesSynced
                );
                if (committed >= 0) {
                    isCommittedOrFailed = true;
                }
                return committed;
            } catch (Throwable t) {
                isCommittedOrFailed = true;
                throw t;
            } finally {
                if (isCommittedOrFailed) {
                    cleanupStagingDir();
                }
                writer.close();
            }
        }

        /**
         * Snapshots eligibility and symbol dictionaries without mutating {@link TableWriter} (if not
         * already initialized during streaming), then sorts and encodes all remaining Parquet
         * partitions in parallel into the staging directory outside both the {@link TableWriter} lock
         * and the engine role-switch read lock.
         * <p>
         * Leaves un-streamed Rust partition buffers and already-streamed Parquet files intact so
         * fallback draining never loses data if {@link #publishStagedPartitions()} later returns {@code -1}.
         *
         * @return {@code true} if Parquet files are staged and ready for {@link #publishStagedPartitions()},
         * or {@code false} if ineligible or overlapping (caller should fall back to {@code WalWriter})
         */
        public boolean stageParquetFiles() {
            if (sinkPtr == 0) {
                return false;
            }
            final int partCount = nativeGetPartitionCount(sinkPtr);
            if (partCount <= 0) {
                return false;
            }
            final SqlExecutionCircuitBreaker breaker = context.getCircuitBreaker();
            breaker.statefulThrowExceptionIfTrippedOrYield();

            if (!ensureStagingInitialized()) {
                return false;
            }

            final FilesFacade ff = engine.getConfiguration().getFilesFacade();
            boolean isStagedSuccess = false;
            try {
                stagedPartitionMeta.clear();
                if (hasSpilledPartitions) {
                    encodeSpilledPartitions(false, stagedPartitionMeta, breaker);
                } else if (hasStreamedPartitions) {
                    stageStreamedPartitions(partCount, stagedPartitionMeta, breaker);
                } else {
                    stageInRamPartitions(partCount, stagedPartitionMeta, breaker);
                }
                breaker.statefulThrowExceptionIfTripped();

                final int stagedPartCount = stagedPartitionMeta.size() / 5;
                // Under non-NOSYNC commit modes, fsync index files, data.parquet, _pm, and dir OUTSIDE locks.
                if (snapshotFlushMode != CommitMode.NOSYNC) {
                    final Path syncPath = new Path();
                    try {
                        for (int p = 0; p < stagedPartCount; p++) {
                            syncPath.of(stagedRoot).trimTo(stagingRootLen).concat("p").put(p);
                            TableUtils.fsyncStagedParquetPartitionDir(
                                    ff,
                                    syncPath,
                                    indexFsyncMeta,
                                    snapshotColNameTxns,
                                    snapshotFlushMode,
                                    true
                            );
                        }
                    } finally {
                        syncPath.close();
                    }
                    isStagingFilesSynced = true;
                } else {
                    isStagingFilesSynced = false;
                }

                stagedRoot.trimTo(stagingRootLen);
                if (hasSpilledPartitions) {
                    hasStreamedPartitions = true;
                }
                isParquetStaged = true;
                isStagedSuccess = true;

                final Runnable hook = afterStageBeforePublishHook;
                if (hook != null) {
                    hook.run();
                }
                return true;
            } finally {
                // Close read-only symbol map mmaps before publishStagedPartitions() acquires
                // TableWriter and potentially rescales symbol capacity (replacing symbol files).
                closeExistingSymReaders();
                if (!isStagedSuccess && !hasStreamedPartitions && !hasSpilledPartitions) {
                    cleanupStagingDir();
                }
            }
        }

        /**
         * Drains all streamed Parquet files and buffered in-RAM rows from Rust into {@code writer}
         * so no data is lost when falling back to {@code WalWriter}. Deletes the staging dir once
         * draining finishes.
         */
        long drainToWriter(TableWriterAPI writer, long commitInterval, long o3MaxLag) {
            abortOpenStreamIndexBuilders();
            if (sinkPtr == 0) {
                closeExistingSymReaders();
                cleanupStagingDir();
                return 0;
            }
            final int partCount = nativeGetPartitionCount(sinkPtr);
            if (partCount <= 0 && spilledParquetPartCount <= 0) {
                closeExistingSymReaders();
                cleanupStagingDir();
                return 0;
            }
            final SqlExecutionCircuitBreaker breaker = context.getCircuitBreaker();
            if (hasSpilledPartitions && spilledParquetPartCount == 0) {
                // Mid-stream fallback after Mode-3 spill (e.g. later batch hit APPEND_OVERLAP):
                // materialize spilled runs + buffered tail into stagedRoot/p{p}/data.parquet so
                // the ParquetPartitionDecoder loop below drains every row cleanly in bounded RAM.
                try {
                    encodeSpilledPartitions(true, null, breaker);
                } finally {
                    closeExistingSymReaders();
                }
            } else {
                closeExistingSymReaders();
            }
            if (spilledParquetPartCount == 0 && hasStreamedPartitions) {
                // Close any open streaming ChunkedWriter into valid data.parquet + _pm while
                // keeping un-flushed in-RAM rows intact in Rust.
                nativeAbortStreaming(sinkPtr);
            }

            final int colCount = plan.targetColTypes.size();
            final long effectiveCommitInterval = commitInterval > 0 ? commitInterval : Long.MAX_VALUE;
            final long statesBytes = (long) Math.max(partCount, 1) * 4L * Long.BYTES;
            final long bufInfoBytes = 4L * Long.BYTES;
            long statesAddr = 0;
            long bufInfoAddr = 0;
            final LongList colDataPtrs = new LongList(colCount);
            final LongList colDataLens = new LongList(colCount);
            final LongList colAuxPtrs = new LongList(colCount);
            final LongList colAuxLens = new LongList(colCount);
            final Utf8SplitString varcharView = new Utf8SplitString();
            final DirectString strView = new DirectString();
            long totalDrained = 0;
            long commitTarget = effectiveCommitInterval;

            ParquetPartitionDecoder decoder = null;
            RowGroupBuffers rgb = null;
            DirectIntList decodeCols = null;
            Path partPath = null;

            try {
                if (spilledParquetPartCount > 0) {
                    decoder = new ParquetPartitionDecoder();
                    rgb = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_EXPORTER);
                    decodeCols = new DirectIntList((long) colCount * 2L, MemoryTag.NATIVE_PARQUET_EXPORTER);
                    partPath = new Path();
                    for (int c = 0; c < colCount; c++) {
                        decodeCols.add(c);
                        final int colType = plan.targetColTypes.getQuick(c);
                        decodeCols.add(ColumnType.isSymbol(colType) ? ColumnType.STRING : colType);
                    }
                    for (int p = 0; p < spilledParquetPartCount; p++) {
                        totalDrained = drainStreamedParquetPartition(
                                writer,
                                p,
                                decoder,
                                rgb,
                                decodeCols,
                                partPath,
                                varcharView,
                                strView,
                                breaker,
                                totalDrained,
                                commitTarget,
                                effectiveCommitInterval,
                                o3MaxLag
                        );
                        if (effectiveCommitInterval < Long.MAX_VALUE) {
                            commitTarget = ((totalDrained / effectiveCommitInterval) + 1L) * effectiveCommitInterval;
                        }
                    }
                    return totalDrained;
                }

                statesAddr = Unsafe.malloc(statesBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                bufInfoAddr = Unsafe.malloc(bufInfoBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                nativeGetPartitionStreamStates(sinkPtr, statesAddr, partCount);

                for (int p = 0; p < partCount; p++) {
                    final long base = statesAddr + ((long) p * 4L) * Long.BYTES;
                    final long flushedRows = Unsafe.getLong(base);
                    final long bufferedRows = Unsafe.getLong(base + 8);

                    if (flushedRows > 0) {
                        if (decoder == null) {
                            decoder = new ParquetPartitionDecoder();
                            rgb = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_EXPORTER);
                            decodeCols = new DirectIntList((long) colCount * 2L, MemoryTag.NATIVE_PARQUET_EXPORTER);
                            partPath = new Path();
                            for (int c = 0; c < colCount; c++) {
                                decodeCols.add(c);
                                final int colType = plan.targetColTypes.getQuick(c);
                                // Decode SYMBOL columns directly to UTF-16 STRING buffers for row.putSym().
                                decodeCols.add(ColumnType.isSymbol(colType) ? ColumnType.STRING : colType);
                            }
                        }
                        totalDrained = drainStreamedParquetPartition(
                                writer,
                                p,
                                decoder,
                                rgb,
                                decodeCols,
                                partPath,
                                varcharView,
                                strView,
                                breaker,
                                totalDrained,
                                commitTarget,
                                effectiveCommitInterval,
                                o3MaxLag
                        );
                        if (effectiveCommitInterval < Long.MAX_VALUE) {
                            commitTarget = ((totalDrained / effectiveCommitInterval) + 1L) * effectiveCommitInterval;
                        }
                    }

                    if (bufferedRows > 0) {
                        colDataPtrs.clear();
                        colDataLens.clear();
                        colAuxPtrs.clear();
                        colAuxLens.clear();
                        for (int c = 0; c < colCount; c++) {
                            nativeGetColumnBuffers(sinkPtr, p, c, bufInfoAddr);
                            colDataPtrs.add(Unsafe.getLong(bufInfoAddr));
                            colDataLens.add(Unsafe.getLong(bufInfoAddr + 8));
                            colAuxPtrs.add(Unsafe.getLong(bufInfoAddr + 16));
                            colAuxLens.add(Unsafe.getLong(bufInfoAddr + 24));
                        }

                        final long tsBase = colDataPtrs.getQuick(plan.targetTsIdx);
                        for (long r = 0; r < bufferedRows; r++) {
                            if ((r & 1023L) == 0) {
                                breaker.statefulThrowExceptionIfTrippedOrYield();
                            }
                            final long ts = Unsafe.getLong(tsBase + (r << 3));
                            final TableWriter.Row row = writer.newRow(ts);
                            for (int c = 0; c < colCount; c++) {
                                if (c == plan.targetTsIdx || plan.targetToSource.getQuick(c) < 0) {
                                    continue;
                                }
                                final long dataPtr = colDataPtrs.getQuick(c);
                                final long dataLen = colDataLens.getQuick(c);
                                final long auxPtr = colAuxPtrs.getQuick(c);
                                final long auxLen = colAuxLens.getQuick(c);
                                final int type = plan.targetColTypes.getQuick(c);
                                writeBufferedCellToRow(
                                        row,
                                        c,
                                        type,
                                        r,
                                        dataPtr,
                                        dataLen,
                                        auxPtr,
                                        auxLen,
                                        localSymValues.getQuick(c),
                                        false,
                                        varcharView,
                                        strView
                                );
                            }
                            row.append();
                            if (++totalDrained == commitTarget) {
                                commitIntermediateFenced(engine, writer, o3MaxLag);
                                commitTarget += effectiveCommitInterval;
                                breaker.statefulThrowExceptionIfTrippedOrYield();
                            }
                        }
                    }
                }
                return totalDrained;
            } finally {
                Misc.free(decoder);
                Misc.free(rgb);
                Misc.free(decodeCols);
                Misc.free(partPath);
                if (statesAddr != 0) {
                    Unsafe.free(statesAddr, statesBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                if (bufInfoAddr != 0) {
                    Unsafe.free(bufInfoAddr, bufInfoBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                cleanupStagingDir();
            }
        }

        int ingestAllBatches(
                ResultBatch batch,
                CopyDataProgressReporter reporter,
                int reportFrequency
        ) {
            final SqlExecutionCircuitBreaker breaker = context.getCircuitBreaker();
            final int targetColCount = plan.targetColTypes.size();
            final long rowGroupSize = Math.max(
                    1L,
                    engine.getConfiguration().getPartitionEncoderParquetRowGroupSize()
            );
            long totalRows = 0;

            while (batch.ensureRows()) {
                breaker.statefulThrowExceptionIfTrippedOrYield();
                if (!batch.canReadByColumn()) {
                    return APPEND_UNSUPPORTED_LAYOUT;
                }
                final BatchView view = batch.currentBatch();
                final int rowOffset = batch.currentRowIndex();
                final int rows = batch.remaining();
                if (rows <= 0) {
                    continue;
                }

                // Populate ColumnDesc array for all target columns, translating SYMBOL columns to local dense IDs.
                for (int dstCol = 0; dstCol < targetColCount; dstCol++) {
                    final long descAddr = descBufAddr + (long) dstCol * NativeExpressions.COLUMN_DESC_SIZE;
                    final int dstType = plan.targetColTypes.getQuick(dstCol);
                    final int srcCol = plan.targetToSource.getQuick(dstCol);
                    if (srcCol < 0) {
                        writeAbsentDesc(descAddr, dstType);
                        if (ColumnType.isSymbol(dstType)) {
                            symbolNullFlags.set(dstCol);
                        }
                        continue;
                    }
                    final ColumnView col = view.getColumn(srcCol);
                    final int layout = col.getLayout();
                    if (layout == ColumnView.LAYOUT_UNREAD) {
                        throw ColumnView.unreadColumnError();
                    }
                    if (layout == ColumnView.LAYOUT_ABSENT) {
                        writeAbsentDesc(descAddr, dstType);
                        if (ColumnType.isSymbol(dstType)) {
                            symbolNullFlags.set(dstCol);
                        }
                        continue;
                    }
                    if (col.isAuxOnlyVarchar()) {
                        return APPEND_UNSUPPORTED_LAYOUT;
                    }
                    if (ColumnType.isSymbol(dstType)) {
                        if (layout != ColumnView.LAYOUT_FIXED || col.getDataAddress() == 0 || col.getSymbolTable() == null) {
                            return APPEND_UNSUPPORTED_LAYOUT;
                        }
                        final DirectIntList localBuf = translateSymbolsToLocal(dstCol, col, rowOffset, rows);
                        writeDenseFixedDesc(descAddr, dstType, localBuf.getAddress(), (long) rows << 2);
                        continue;
                    }
                    col.describe(descAddr, dstType);
                    if (rowOffset > 0) {
                        if (col.isIdentity()) {
                            final int start = col.getIdentityStart() + col.getIdentityStep() * rowOffset;
                            Unsafe.putInt(descAddr + NativeExpressions.COLUMN_DESC_IDENTITY_START_OFFSET, start);
                        } else {
                            final long idxAddr = col.getIndexAddress() + ((long) rowOffset << 2);
                            Unsafe.putLong(descAddr + NativeExpressions.COLUMN_DESC_INDEX_OFFSET, idxAddr);
                        }
                    }
                }

                // Proactively check the dynamic memory cap and flush/spill before appending while
                // sinkPtr is consistent; never catch OOM from nativeAppendBatch and return
                // APPEND_MEMORY_CAP, because append_batch mutates per-partition buffers
                // incrementally and draining a torn sink before fallback would duplicate rows.
                if (isStreamingMemoryCapEnabled && totalRows > 0) {
                    final int preStatus = maybeStreamFlushOrCap(totalRows, rowGroupSize, breaker);
                    if (preStatus != APPEND_OK) {
                        return preStatus;
                    }
                }
                final int status = nativeAppendBatch(sinkPtr, descBufAddr, targetColCount, rows);
                if (status != APPEND_OK) {
                    return status;
                }
                batch.skip(rows);
                totalRows += rows;
                if (reportFrequency > 0 && (totalRows % reportFrequency) < rows) {
                    reporter.onProgress(CopyDataProgressReporter.Stage.Inserting, totalRows);
                }

                if (isStreamingMemoryCapEnabled) {
                    final int streamStatus = maybeStreamFlushOrCap(totalRows, rowGroupSize, breaker);
                    if (streamStatus != APPEND_OK) {
                        return streamStatus;
                    }
                }
            }
            return APPEND_OK;
        }

        private void abortOpenStreamIndexBuilders() {
            for (int i = 0, n = openPartIdxBuilders.size(); i < n; i++) {
                final PartitionIndexStreamBuilder builder = openPartIdxBuilders.getQuick(i);
                if (builder != null) {
                    openPartIdxBuilders.setQuick(i, null);
                    builder.abort();
                    builder.close();
                }
            }
            openPartIdxBuilders.clear();
        }

        private void abortStreamIdxBuilder(int partIdx) {
            final PartitionIndexStreamBuilder builder = getStreamIdxBuilder(partIdx);
            if (builder != null) {
                openPartIdxBuilders.setQuick(partIdx, null);
                builder.abort();
                builder.close();
            }
        }

        private long drainStreamedParquetPartition(
                TableWriterAPI writer,
                int partIdx,
                ParquetPartitionDecoder decoder,
                RowGroupBuffers rgb,
                DirectIntList decodeCols,
                Path partPath,
                Utf8SplitString varcharView,
                DirectString strView,
                SqlExecutionCircuitBreaker breaker,
                long totalDrained,
                long commitTarget,
                long effectiveCommitInterval,
                long o3MaxLag
        ) {
            final FilesFacade ff = engine.getConfiguration().getFilesFacade();
            partPath.of(stagedRoot).trimTo(stagingRootLen).concat("p").put(partIdx);
            final int partDirLen = partPath.size();

            long metaFd = -1L;
            long metaAddr = 0L;
            long metaSize = 0L;
            long dataFd = -1L;
            long dataAddr = 0L;
            long dataSize = 0L;
            try {
                partPath.trimTo(partDirLen).concat(TableUtils.PARQUET_METADATA_FILE_NAME);
                metaFd = TableUtils.openRO(ff, partPath.$(), LOG);
                metaSize = ff.length(metaFd);
                metaAddr = TableUtils.mapRO(ff, metaFd, metaSize, MemoryTag.NATIVE_PARQUET_EXPORTER);

                partPath.trimTo(partDirLen).concat(TableUtils.PARQUET_PARTITION_NAME);
                dataFd = TableUtils.openRO(ff, partPath.$(), LOG);
                dataSize = ff.length(dataFd);
                dataAddr = TableUtils.mapRO(ff, dataFd, dataSize, MemoryTag.NATIVE_PARQUET_EXPORTER);

                decoder.of(metaAddr, metaSize, dataAddr, dataSize, MemoryTag.NATIVE_PARQUET_EXPORTER);
                final int rgCount = decoder.metadata().getRowGroupCount();
                final int colCount = plan.targetColTypes.size();
                long curCommitTarget = commitTarget;

                for (int rg = 0; rg < rgCount; rg++) {
                    final int rgRows = (int) decoder.metadata().getRowGroupSize(rg);
                    for (int rowLo = 0; rowLo < rgRows; rowLo += DRAIN_SLICE_ROWS) {
                        breaker.statefulThrowExceptionIfTrippedOrYield();
                        final int rowHi = Math.min(rowLo + DRAIN_SLICE_ROWS, rgRows);
                        final int sliceRows = rowHi - rowLo;
                        decoder.decodeRowGroup(rgb, decodeCols, rg, rowLo, rowHi);

                        final long tsBase = rgb.getChunkDataPtr(plan.targetTsIdx);
                        for (int r = 0; r < sliceRows; r++) {
                            if ((r & 1023) == 0) {
                                breaker.statefulThrowExceptionIfTrippedOrYield();
                            }
                            final long ts = Unsafe.getLong(tsBase + ((long) r << 3));
                            final TableWriter.Row row = writer.newRow(ts);
                            for (int c = 0; c < colCount; c++) {
                                if (c == plan.targetTsIdx || plan.targetToSource.getQuick(c) < 0) {
                                    continue;
                                }
                                final long dataPtr = rgb.getChunkDataPtr(c);
                                final long dataLen = rgb.getChunkDataSize(c);
                                final long auxPtr = rgb.getChunkAuxPtr(c);
                                final long auxLen = rgb.getChunkAuxSize(c);
                                if (dataLen == 0 && auxLen == 0) {
                                    // All-null _pm chunk: leave row cell NULL.
                                    continue;
                                }
                                writeBufferedCellToRow(
                                        row,
                                        c,
                                        plan.targetColTypes.getQuick(c),
                                        r,
                                        dataPtr,
                                        dataLen,
                                        auxPtr,
                                        auxLen,
                                        null,
                                        true,
                                        varcharView,
                                        strView
                                );
                            }
                            row.append();
                            if (++totalDrained == curCommitTarget) {
                                commitIntermediateFenced(engine, writer, o3MaxLag);
                                curCommitTarget += effectiveCommitInterval;
                                breaker.statefulThrowExceptionIfTrippedOrYield();
                            }
                        }
                    }
                }
                return totalDrained;
            } finally {
                decoder.close();
                if (dataAddr != 0) {
                    ff.munmap(dataAddr, dataSize, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                if (dataFd != -1L) {
                    ff.close(dataFd);
                }
                if (metaAddr != 0) {
                    ff.munmap(metaAddr, metaSize, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                if (metaFd != -1L) {
                    ff.close(metaFd);
                }
            }
        }

        private void ensurePartDirCreated(
                FilesFacade ff,
                CairoConfiguration configuration,
                Path partPath,
                int partIdx
        ) {
            partPath.of(stagedRoot).trimTo(stagingRootLen).concat("p").put(partIdx);
            if (!createdPartDirs.get(partIdx)) {
                if (ff.mkdir(partPath.$(), configuration.getMkDirMode()) != 0) {
                    throw CairoException.critical(ff.errno())
                            .put("could not create staged partition directory [path=").put(partPath).put(']');
                }
                createdPartDirs.set(partIdx);
            }
        }

        private boolean ensureStagingInitialized() {
            if (isStagingInitialized) {
                return true;
            }

            final TableToken liveToken = engine.getTableTokenIfExists(plan.tableName);
            if (liveToken == null || !liveToken.equals(tableToken)) {
                throw TableReferenceOutOfDateException.of(plan.tableName);
            }

            final TableWriter writer;
            try {
                writer = engine.getWriter(tableToken, TableUtils.DIRECT_PARQUET_SNAPSHOT_LOCK_REASON);
            } catch (EntryUnavailableException e) {
                return false;
            }

            final int partCount = nativeGetPartitionCount(sinkPtr);
            final long summariesBytes = (long) Math.max(partCount, 1) * 4L * Long.BYTES;
            long summariesAddr = 0L;
            boolean initialized = false;
            try {
                try {
                    final long writerMetaVersion = writer.getMetadataVersion();
                    final long structureVersion = engine.getTableSequencerAPI().getStructureVersion(tableToken);
                    if (writerMetaVersion != plan.metadataVersion
                            || !Chars.equals(writer.getTableToken().getTableName(), plan.tableName)
                            || structureVersion != plan.structureVersion) {
                        throw TableReferenceOutOfDateException.of(plan.tableName);
                    }
                    if (!writer.isEligibleForDirectParquetCommit()) {
                        return false;
                    }

                    // Re-check every buffered partition against the writer's floored committed partitions in O(P log K).
                    if (partCount > 0) {
                        summariesAddr = Unsafe.malloc(summariesBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                        nativeGetPartitionSummaries(sinkPtr, summariesAddr, partCount);
                        final LongList currentParts = new LongList();
                        writer.copyPartitionTimestamps(currentParts);
                        if (currentParts.size() > 0) {
                            for (int p = 0; p < partCount; p++) {
                                final long pts = Unsafe.getLong(summariesAddr + ((long) p * 4L) * Long.BYTES);
                                if (currentParts.binarySearch(pts, Vect.BIN_SEARCH_SCAN_UP) >= 0) {
                                    return false;
                                }
                            }
                        }
                    }

                    snapshotSeqTxn = writer.getSeqTxn();
                    snapshotTxn = writer.getTxn();
                    snapshotMetadataVersion = writerMetaVersion;
                    snapshotStructureVersion = structureVersion;
                    snapshotFlushMode = writer.getFlushCommitMode();

                    // Snapshot indexed column metadata and default columnNameTxns under TableWriter lock.
                    final TableRecordMetadata writerMeta = writer.getMetadata();
                    final int metaColCount = writerMeta.getColumnCount();
                    boolean hasAnyIndexed = false;
                    for (int c = 0; c < metaColCount; c++) {
                        final int colType = writerMeta.getColumnType(c);
                        if (colType > 0 && ColumnType.isSymbol(colType) && writerMeta.isColumnIndexed(c)) {
                            hasAnyIndexed = true;
                            break;
                        }
                    }
                    if (hasAnyIndexed) {
                        final long[] colNameTxns = new long[metaColCount];
                        final GenericRecordMetadata fsyncMeta = new GenericRecordMetadata();
                        for (int c = 0; c < metaColCount; c++) {
                            colNameTxns[c] = writer.getColumnVersionWriter().getDefaultColumnNameTxn(c);
                            final int colType = writerMeta.getColumnType(c);
                            if (colType > 0 && ColumnType.isSymbol(colType) && writerMeta.isColumnIndexed(c)) {
                                final int rawW = writerMeta.getWriterIndex(c);
                                final int wIdx = rawW >= 0 ? rawW : c;
                                fsyncMeta.add(new TableColumnMetadata(
                                        writerMeta.getColumnName(c),
                                        colType,
                                        writerMeta.getColumnIndexType(c),
                                        writerMeta.getIndexValueBlockCapacity(c),
                                        true,
                                        null,
                                        wIdx,
                                        false
                                ));
                            }
                        }
                        this.snapshotColNameTxns = colNameTxns;
                        this.indexFsyncMeta = fsyncMeta;
                        this.indexFactory = PartitionIndexStreamBuilder.Factory.create(
                                engine.getConfiguration(),
                                writerMeta,
                                colNameTxns,
                                snapshotTxn,
                                CommitMode.NOSYNC,
                                true
                        );
                    } else {
                        this.snapshotColNameTxns = null;
                        this.indexFsyncMeta = null;
                        this.indexFactory = null;
                    }

                    // Snapshot read-only symbol map metadata and pin a pooled TableReader ONLY when
                    // at least one referenced SYMBOL column already holds entries. Holding a pooled
                    // TableReader coordinates safely with ReaderPool/lockReaders() (TRUNCATE/DROP)
                    // while avoiding full existing symbol table materialization on Java heap.
                    if (symColCount > 0) {
                        symDescsBytes = (long) symColCount * SYMBOL_ENCODE_DESC_BYTES;
                        symDescsAddr = Unsafe.malloc(symDescsBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                        final int colCount = plan.targetColTypes.size();
                        boolean hasAnyExistingReferencedSym = false;
                        for (int c = 0; c < colCount; c++) {
                            if (!ColumnType.isSymbol(plan.targetColTypes.getQuick(c))) {
                                continue;
                            }
                            final MapWriter mapWriter = writer.getSymbolMapWriter(c);
                            final int existingCount = mapWriter.getSymbolCount();
                            expectedSymbolCounts.setQuick(c, existingCount);
                            if (mapWriter.getNullFlag()) {
                                existingSymNullFlags.set(c);
                            }
                            newSymbolsToAdd.setQuick(c, new ObjList<>());
                            syncedLocalSymCounts.setQuick(c, 0);
                            if (plan.targetToSource.getQuick(c) >= 0 && existingCount > 0) {
                                hasAnyExistingReferencedSym = true;
                            }
                        }
                        if (hasAnyExistingReferencedSym) {
                            final TableReader reader;
                            try {
                                reader = engine.getReader(tableToken);
                            } catch (EntryUnavailableException e) {
                                return false;
                            }
                            symTableReader = reader;
                            if (reader.getTxn() != snapshotTxn
                                    || reader.getMetadataVersion() != snapshotMetadataVersion) {
                                return false;
                            }
                            for (int c = 0; c < colCount; c++) {
                                if (ColumnType.isSymbol(plan.targetColTypes.getQuick(c))
                                        && plan.targetToSource.getQuick(c) >= 0
                                        && expectedSymbolCounts.getQuick(c) > 0) {
                                    existingSymReaders.setQuick(c, reader.getSymbolMapReader(c));
                                }
                            }
                        }
                    }
                } finally {
                    // Release TableWriter BEFORE creating files or encoding Parquet!
                    writer.close();
                }

                if (engine.isTableDropped(tableToken)) {
                    throw TableReferenceOutOfDateException.of(plan.tableName);
                }

                final CairoConfiguration configuration = engine.getConfiguration();
                final FilesFacade ff = configuration.getFilesFacade();
                final StringSink dirNameSink = new StringSink();
                dirNameSink.put(TableUtils.DIRECT_PARQUET_STAGING_PREFIX)
                        .put(snapshotTxn).put('_')
                        .put(System.nanoTime()).put('_')
                        .put(STAGING_ID.incrementAndGet());
                stagedDirName = dirNameSink.toString();
                TableUtils.registerDirectParquetStagingDir(stagedDirName);

                stagedRoot.of(configuration.getDbRoot())
                        .concat(tableToken)
                        .concat(stagedDirName);
                if (ff.mkdir(stagedRoot.$(), configuration.getMkDirMode()) != 0) {
                    throw CairoException.critical(ff.errno())
                            .put("could not create direct parquet staging directory [path=").put(stagedRoot).put(']');
                }
                isStagingCreated = true;
                stagingRootLen = stagedRoot.size();
                isStagingInitialized = true;
                initialized = true;
                return true;
            } finally {
                if (!initialized) {
                    closeExistingSymReaders();
                }
                if (summariesAddr != 0) {
                    Unsafe.free(summariesAddr, summariesBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
            }
        }

        private void finishStreamIdxBuilder(
                int partIdx,
                PartitionIndexStreamBuilder builder,
                long totalRowCount,
                int maxWorkers,
                SqlExecutionCircuitBreaker breaker,
                long cancelAddr
        ) {
            assert indexFactory != null;
            openPartIdxBuilders.setQuick(partIdx, null);
            boolean isFinished = false;
            try {
                final int idxCount = indexFactory.getBuilderCount();
                if (maxWorkers <= 1 || idxCount <= 1) {
                    builder.finish(totalRowCount);
                } else {
                    parallelRunner.run(
                            idxCount,
                            maxWorkers,
                            bIdx -> builder.finishForColumn(bIdx, totalRowCount),
                            breaker,
                            cancelAddr
                    );
                    builder.close();
                }
                isFinished = true;
            } finally {
                if (!isFinished) {
                    builder.abort();
                }
                builder.close();
            }
        }

        private void flushSinglePartitionChunk(
                int partIdx,
                boolean isFinalize,
                long resultOutPtr,
                SqlExecutionCircuitBreaker breaker
        ) {
            final CairoConfiguration configuration = engine.getConfiguration();
            final FilesFacade ff = configuration.getFilesFacade();
            syncProjectedSymbols();

            final Path partDirPath = new Path();
            DirectUtf8Sink dstSink = null;
            final LPSZ partDirLpsz;
            try {
                ensurePartDirCreated(ff, configuration, partDirPath, partIdx);
                final int partDirLen = partDirPath.size();
                partDirPath.concat(TableUtils.PARQUET_PARTITION_NAME);
                dstSink = new DirectUtf8Sink(partDirPath.size(), true, MemoryTag.NATIVE_PARQUET_EXPORTER);
                dstSink.put(partDirPath);
                partDirPath.trimTo(partDirLen);
                partDirLpsz = partDirPath.$();
            } catch (Throwable th) {
                Misc.free(dstSink);
                partDirPath.close();
                throw th;
            }

            final int colCount = plan.targetColTypes.size();
            final int maxWorkers = parallelRunner.getMaxWorkers();
            final long remainingBudget = remainingQueryBudgetBytes();
            final int effectiveWorkers = remainingBudget > 0L
                    ? Math.max(1, (int) Math.min(maxWorkers, Math.max(MIN_STREAM_FLUSH_BYTES, remainingBudget / 2L) / (8L * 1024L * 1024L)))
                    : maxWorkers;
            final long configRgMaxBytes = configuration.getPartitionEncoderParquetRowGroupMaxBytes();
            final long effectiveRgMaxBytes;
            final int requestedWindowRgs;
            if (remainingBudget > 0L) {
                final long capBytes = Math.max(256L * 1024L, remainingBudget / 4L);
                effectiveRgMaxBytes = configRgMaxBytes > 0 ? Math.min(configRgMaxBytes, capBytes) : capBytes;
                requestedWindowRgs = remainingBudget < 32L * 1024L * 1024L || effectiveWorkers <= 1
                        ? 1
                        : Math.max(1, Math.min(16, (effectiveWorkers + Math.max(1, colCount) - 1) / Math.max(1, colCount)));
            } else {
                effectiveRgMaxBytes = configRgMaxBytes;
                requestedWindowRgs = maxWorkers <= 1
                        ? 1
                        : Math.max(1, Math.min(16, (maxWorkers + Math.max(1, colCount) - 1) / Math.max(1, colCount)));
            }
            final long infoBytes = (long) STREAM_FLUSH_INFO_LONGS * Long.BYTES;
            final long colDescBytes = indexFactory != null
                    ? (long) colCount * PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES
                    : 0L;
            long infoAddr = 0L;
            long colDescAddr = 0L;
            long flushCtxPtr = 0L;
            boolean isCommitted = false;
            final long cancelAddr = prepareCancelFlag(breaker);
            try {
                final long compressionCodec = ParquetCompression.packCompressionCodecLevel(
                        configuration.getPartitionEncoderParquetCompressionCodec(),
                        configuration.getPartitionEncoderParquetCompressionLevel()
                );
                flushCtxPtr = nativePrepareStreamFlush(
                        sinkPtr,
                        partIdx,
                        dstSink.ptr(),
                        dstSink.size(),
                        META_FD_CREATE_BESIDE_DATA,
                        symDescsAddr,
                        symColCount,
                        compressionCodec,
                        configuration.isPartitionEncoderParquetStatisticsEnabled(),
                        configuration.isPartitionEncoderParquetRawArrayEncoding(),
                        configuration.getPartitionEncoderParquetRowGroupSize(),
                        effectiveRgMaxBytes,
                        configuration.getPartitionEncoderParquetDataPageSize(),
                        configuration.getPartitionEncoderParquetVersion(),
                        configuration.getPartitionEncoderParquetBloomFilterFpp(),
                        configuration.getPartitionEncoderParquetMinCompressionRatio(),
                        snapshotSeqTxn,
                        requestedWindowRgs,
                        cancelAddr,
                        configuration.isPartitionEncoderParquetByteStreamSplitEnabled()
                );

                infoAddr = Unsafe.malloc(infoBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                nativeGetStreamFlushInfo(flushCtxPtr, infoAddr);
                final int rgCount = (int) Unsafe.getLong(infoAddr);
                final int windowRgs = Math.max(1, (int) Unsafe.getLong(infoAddr + 8));
                final long chunkRows = Unsafe.getLong(infoAddr + 16);
                final long prevFlushedRows = Unsafe.getLong(infoAddr + 24);

                if (chunkRows > 0L) {
                    if (chunkRows > Integer.MAX_VALUE) {
                        throw CairoException.critical(0)
                                .put("stream flush chunk exceeds max int rows [chunkRows=").put(chunkRows).put(']');
                    }
                    final int chunkRowsInt = (int) chunkRows;
                    final PartitionIndexStreamBuilder.Factory activeIdxFactory = indexFactory;
                    final int idxCount = activeIdxFactory != null ? activeIdxFactory.getBuilderCount() : 0;
                    final PartitionIndexStreamBuilder existingIdx = getStreamIdxBuilder(partIdx);
                    final boolean isSingleShotIdx = activeIdxFactory != null
                            && isFinalize
                            && prevFlushedRows == 0L
                            && existingIdx == null;
                    final PartitionIndexStreamBuilder streamIdx;
                    if (activeIdxFactory != null && !isSingleShotIdx) {
                        streamIdx = existingIdx != null ? existingIdx : openStreamIdxBuilder(partIdx, partDirLpsz);
                    } else {
                        streamIdx = null;
                    }
                    if (idxCount > 0) {
                        colDescAddr = Unsafe.malloc(colDescBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                        nativeFillStreamFlushColDescs(flushCtxPtr, colDescAddr, colCount);
                    }

                    final boolean isRunInline = effectiveWorkers <= 1
                            || (chunkRows < ParquetWindowEncodeScheduler.SMALL_PARTITION_INLINE_ROW_THRESHOLD && colCount <= 8);
                    boolean isChunkIndexed = idxCount == 0;

                    for (int rgBase = 0; rgBase < rgCount; rgBase += windowRgs) {
                        final int winRgs = Math.min(windowRgs, rgCount - rgBase);
                        final int encodeItems = winRgs * colCount;
                        final int windowIdxCount = !isChunkIndexed ? idxCount : 0;
                        if (isRunInline || (windowIdxCount + encodeItems) <= 1) {
                            if (windowIdxCount > 0) {
                                breaker.statefulThrowExceptionIfTrippedOrYield();
                                if (isSingleShotIdx) {
                                    activeIdxFactory.buildSingleBatch(partDirLpsz, chunkRows, colDescAddr, colCount);
                                } else {
                                    streamIdx.pushBatch(prevFlushedRows, chunkRowsInt, colDescAddr, colCount);
                                }
                                isChunkIndexed = true;
                            }
                            for (int rgOff = 0; rgOff < winRgs; rgOff++) {
                                final int rgIdx = rgBase + rgOff;
                                final int slotBase = rgOff * colCount;
                                for (int colIdx = 0; colIdx < colCount; colIdx++) {
                                    breaker.statefulThrowExceptionIfTrippedOrYield();
                                    nativeEncodeStreamColumnChunk(
                                            flushCtxPtr,
                                            rgIdx,
                                            colIdx,
                                            slotBase + colIdx,
                                            cancelAddr
                                    );
                                }
                            }
                        } else {
                            final long activeFlushCtx = flushCtxPtr;
                            final long activeColDescAddr = colDescAddr;
                            final int baseRg = rgBase;
                            final int totalItems = windowIdxCount + encodeItems;
                            parallelRunner.run(
                                    totalItems,
                                    effectiveWorkers,
                                    itemIndex -> {
                                        try {
                                            if (itemIndex < windowIdxCount) {
                                                if (isSingleShotIdx) {
                                                    activeIdxFactory.buildSingleBatchForColumn(
                                                            itemIndex,
                                                            partDirLpsz,
                                                            chunkRows,
                                                            activeColDescAddr,
                                                            colCount
                                                    );
                                                } else {
                                                    streamIdx.pushBatchForColumn(
                                                            itemIndex,
                                                            prevFlushedRows,
                                                            chunkRowsInt,
                                                            activeColDescAddr,
                                                            colCount
                                                    );
                                                }
                                            } else {
                                                final int encIdx = itemIndex - windowIdxCount;
                                                final int rgOff = encIdx / colCount;
                                                final int colIdx = encIdx - rgOff * colCount;
                                                nativeEncodeStreamColumnChunk(
                                                        activeFlushCtx,
                                                        baseRg + rgOff,
                                                        colIdx,
                                                        encIdx,
                                                        cancelAddr
                                                );
                                            }
                                        } catch (CairoException e) {
                                            ParquetWindowEncodeScheduler.checkCancelledOrRethrow(e, null, cancelAddr);
                                        }
                                    },
                                    breaker,
                                    cancelAddr
                            );
                            if (windowIdxCount > 0) {
                                isChunkIndexed = true;
                            }
                        }
                        breaker.statefulThrowExceptionIfTrippedOrYield();
                        nativeWriteStreamWindow(flushCtxPtr, winRgs, cancelAddr);
                    }

                    if (!isChunkIndexed) {
                        breaker.statefulThrowExceptionIfTrippedOrYield();
                        if (isSingleShotIdx) {
                            activeIdxFactory.buildSingleBatch(partDirLpsz, chunkRows, colDescAddr, colCount);
                        } else {
                            streamIdx.pushBatch(prevFlushedRows, chunkRowsInt, colDescAddr, colCount);
                        }
                    }
                }

                if (isFinalize) {
                    final PartitionIndexStreamBuilder openIdx = getStreamIdxBuilder(partIdx);
                    if (openIdx != null) {
                        finishStreamIdxBuilder(partIdx, openIdx, prevFlushedRows + chunkRows, maxWorkers, breaker, cancelAddr);
                    }
                }

                breaker.statefulThrowExceptionIfTrippedOrYield();
                isCommitted = true;
                nativeCommitStreamFlush(flushCtxPtr, isFinalize, resultOutPtr, cancelAddr);
                hasStreamedPartitions = true;
                breaker.statefulThrowExceptionIfTripped();
            } catch (CairoException e) {
                abortStreamIdxBuilder(partIdx);
                ParquetWindowEncodeScheduler.checkCancelledOrRethrow(e, breaker, cancelAddr);
            } catch (Throwable t) {
                abortStreamIdxBuilder(partIdx);
                throw t;
            } finally {
                if (!isCommitted && flushCtxPtr != 0L) {
                    nativeDestroyStreamFlush(flushCtxPtr);
                }
                if (colDescAddr != 0L) {
                    Unsafe.free(colDescAddr, colDescBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                if (infoAddr != 0L) {
                    Unsafe.free(infoAddr, infoBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                dstSink.close();
                partDirPath.close();
            }
        }

        private @Nullable PartitionIndexStreamBuilder getStreamIdxBuilder(int partIdx) {
            return partIdx >= 0 && partIdx < openPartIdxBuilders.size()
                    ? openPartIdxBuilders.getQuick(partIdx)
                    : null;
        }

        private PartitionIndexStreamBuilder openStreamIdxBuilder(int partIdx, LPSZ partDir) {
            assert indexFactory != null;
            while (openPartIdxBuilders.size() <= partIdx) {
                openPartIdxBuilders.add(null);
            }
            final PartitionIndexStreamBuilder builder = indexFactory.openPartition(partDir, false);
            openPartIdxBuilders.setQuick(partIdx, builder);
            return builder;
        }

        private void closeExistingSymReaders() {
            for (int i = 0, n = existingSymReaders.size(); i < n; i++) {
                existingSymReaders.setQuick(i, null);
            }
            symTableReader = Misc.free(symTableReader);
        }

        private void freeProjectedSymbolResources() {
            closeExistingSymReaders();
            if (symDescsAddr != 0) {
                Unsafe.free(symDescsAddr, symDescsBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                symDescsAddr = 0;
                symDescsBytes = 0;
            }
            for (int i = 0, n = projRemapLists.size(); i < n; i++) {
                final DirectIntList list = projRemapLists.getQuick(i);
                if (list != null) {
                    list.close();
                    projRemapLists.setQuick(i, null);
                }
            }
            for (int i = 0, n = projOffsAddrs.size(); i < n; i++) {
                final long addr = projOffsAddrs.getQuick(i);
                if (addr != 0) {
                    Unsafe.free(addr, projOffsCaps.getQuick(i), MemoryTag.NATIVE_PARQUET_EXPORTER);
                    projOffsAddrs.setQuick(i, 0L);
                    projOffsCaps.setQuick(i, 0L);
                }
            }
            for (int i = 0, n = projValsAddrs.size(); i < n; i++) {
                final long addr = projValsAddrs.getQuick(i);
                if (addr != 0) {
                    Unsafe.free(addr, projValsCaps.getQuick(i), MemoryTag.NATIVE_PARQUET_EXPORTER);
                    projValsAddrs.setQuick(i, 0L);
                    projValsCaps.setQuick(i, 0L);
                    projValsLens.setQuick(i, 0L);
                }
            }
        }

        private int maybeStreamFlushOrCap(
                long totalRows,
                long rowGroupSize,
                SqlExecutionCircuitBreaker breaker
        ) {
            final long bufferedBytes = nativeGetBufferedBytes(sinkPtr);
            final long allocatedBytes = nativeGetAllocatedBytes(sinkPtr);
            updateTrackedAllocated(allocatedBytes);
            final long effectiveBytes = Math.max(bufferedBytes, allocatedBytes);
            if (hasSpilledPartitions) {
                if (isOverHardMemoryCap(effectiveBytes)) {
                    spillBufferedPartitions(breaker);
                }
                return APPEND_OK;
            }

            if (!hasStreamedPartitions && isInputUnsortedOrCrossOoo) {
                if (totalRows < streamStartThreshold) {
                    return isOverHardMemoryCap(effectiveBytes) ? APPEND_MEMORY_CAP : APPEND_OK;
                }
                if (isOverHardMemoryCap(effectiveBytes)) {
                    if (!ensureStagingInitialized()) {
                        return APPEND_OVERLAP;
                    }
                    spillBufferedPartitions(breaker);
                }
                return APPEND_OK;
            }

            final int partCount = nativeGetPartitionCount(sinkPtr);
            final boolean isTrackerTight = isTrackerPressureOver(effectiveBytes, effectiveMemoryLimit / 3L);
            final boolean isShouldTryFlush = effectiveBytes >= streamFlushBytes
                    || (partCount >= 2 && effectiveBytes >= (streamFlushBytes >>> 1))
                    || isTrackerTight
                    || isOverHardMemoryCap(effectiveBytes);

            if (!isShouldTryFlush) {
                return APPEND_OK;
            }

            if (totalRows < streamStartThreshold) {
                // Below minInsertRows, never create a staging directory; only cap runaway RAM.
                return isOverHardMemoryCap(effectiveBytes) ? APPEND_MEMORY_CAP : APPEND_OK;
            }

            final long summariesBytes = (long) partCount * 4L * Long.BYTES;
            final long statesBytes = (long) partCount * 4L * Long.BYTES;
            long summariesAddr = 0L;
            long statesAddr = 0L;
            try {
                summariesAddr = Unsafe.malloc(summariesBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                statesAddr = Unsafe.malloc(statesBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                nativeGetPartitionSummaries(sinkPtr, summariesAddr, partCount);
                nativeGetPartitionStreamStates(sinkPtr, statesAddr, partCount);

                long maxPartTs = Long.MIN_VALUE;
                boolean isAnyUnsortedOrCrossOoo = false;
                for (int p = 0; p < partCount; p++) {
                    final long pts = Unsafe.getLong(summariesAddr + ((long) p * 4L) * Long.BYTES);
                    if (pts > maxPartTs) {
                        maxPartTs = pts;
                    }
                    final long flags = Unsafe.getLong(statesAddr + ((long) p * 4L) * Long.BYTES + 24);
                    if ((flags & STREAM_FLAG_SORTED) == 0 || (flags & STREAM_FLAG_CROSS_PART_OOO) != 0) {
                        isAnyUnsortedOrCrossOoo = true;
                    }
                }

                // Mode-2 ordered streaming (Rules 1 & 2) runs ONLY when data is monotonic across
                // and within partitions (or a Mode-2 stream has already opened). Unsorted /
                // cross-partition-interleaved data skips Mode 2 and falls through to Mode 3 spill!
                if (isAnyUnsortedOrCrossOoo && !hasStreamedPartitions) {
                    isInputUnsortedOrCrossOoo = true;
                }
                if (!isAnyUnsortedOrCrossOoo || hasStreamedPartitions) {
                    // Rule 1: Finalize older partitions once input time advances into a newer partition.
                    for (int p = 0; p < partCount; p++) {
                        final long pts = Unsafe.getLong(summariesAddr + ((long) p * 4L) * Long.BYTES);
                        final long stateBase = statesAddr + ((long) p * 4L) * Long.BYTES;
                        final long partBufferedRows = Unsafe.getLong(stateBase + 8);
                        final long flags = Unsafe.getLong(stateBase + 24);
                        final boolean isFinalized = (flags & STREAM_FLAG_FINALIZED) != 0;
                        final boolean isOpenStream = (flags & STREAM_FLAG_OPEN_STREAM) != 0;
                        if (!isFinalized && pts < maxPartTs && (partBufferedRows > 0 || isOpenStream)) {
                            if (!ensureStagingInitialized()) {
                                return APPEND_OVERLAP;
                            }
                            flushSinglePartitionChunk(p, true, 0L, breaker);
                        }
                    }

                    // Rule 2: Flush sorted open partitions when they reach a row group or byte threshold,
                    // or when allocated buffer capacity / memory tracker pressure hits the hard cap.
                    final long remainingBuffered = nativeGetBufferedBytes(sinkPtr);
                    final long remainingAllocated = nativeGetAllocatedBytes(sinkPtr);
                    final long remainingBytes = Math.max(remainingBuffered, remainingAllocated);
                    final boolean isStillTight = isTrackerPressureOver(remainingBytes, effectiveMemoryLimit / 3L)
                            || isOverHardMemoryCap(remainingBytes);
                    if (remainingBuffered >= streamFlushBytes || isStillTight) {
                        nativeGetPartitionStreamStates(sinkPtr, statesAddr, partCount);
                        for (int p = 0; p < partCount; p++) {
                            final long stateBase = statesAddr + ((long) p * 4L) * Long.BYTES;
                            final long partBufferedRows = Unsafe.getLong(stateBase + 8);
                            final long partBufferedBytes = Unsafe.getLong(stateBase + 16);
                            final long flags = Unsafe.getLong(stateBase + 24);
                            final boolean isFinalized = (flags & STREAM_FLAG_FINALIZED) != 0;
                            final boolean isSorted = (flags & STREAM_FLAG_SORTED) != 0;
                            if (!isFinalized && isSorted && partBufferedRows > 0
                                    && (partBufferedRows >= rowGroupSize
                                    || partBufferedBytes >= streamFlushBytes
                                    || isStillTight)) {
                                if (!ensureStagingInitialized()) {
                                    return APPEND_OVERLAP;
                                }
                                flushSinglePartitionChunk(p, false, 0L, breaker);
                            }
                        }
                    }
                }
            } finally {
                if (summariesAddr != 0) {
                    Unsafe.free(summariesAddr, summariesBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                if (statesAddr != 0) {
                    Unsafe.free(statesAddr, statesBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
            }

            // Rule 3: Unsorted input exceeding memory budget enters Mode 3 (bounded-memory LZ4
            // sorted-run spill + streaming K-way merge) whenever no Mode-2 stream has opened yet;
            // only if Mode-2 streaming already began on earlier partitions do we fall back to WAL.
            final long afterFlushBuffered = nativeGetBufferedBytes(sinkPtr);
            final long afterFlushAllocated = nativeGetAllocatedBytes(sinkPtr);
            updateTrackedAllocated(afterFlushAllocated);
            final long afterFlushBytes = Math.max(afterFlushBuffered, afterFlushAllocated);
            if (isOverHardMemoryCap(afterFlushBytes)) {
                if (!hasStreamedPartitions) {
                    if (!ensureStagingInitialized()) {
                        return APPEND_OVERLAP;
                    }
                    spillBufferedPartitions(breaker);
                    return APPEND_OK;
                }
                return APPEND_MEMORY_CAP;
            }
            return APPEND_OK;
        }

        private void encodeSpilledPartitions(
                boolean isForFallbackDrain,
                @Nullable LongList outMeta,
                SqlExecutionCircuitBreaker breaker
        ) {
            final CairoConfiguration configuration = engine.getConfiguration();
            final FilesFacade ff = configuration.getFilesFacade();
            syncProjectedSymbols();

            final long compressionCodec = isForFallbackDrain
                    ? 0L
                    : ParquetCompression.packCompressionCodecLevel(
                    configuration.getPartitionEncoderParquetCompressionCodec(),
                    configuration.getPartitionEncoderParquetCompressionLevel()
            );
            final boolean isStatsEnabled = !isForFallbackDrain
                    && configuration.isPartitionEncoderParquetStatisticsEnabled();
            final boolean isRawArrayEncoding = configuration.isPartitionEncoderParquetRawArrayEncoding();
            final boolean isByteStreamSplitEnabled = !isForFallbackDrain
                    && configuration.isPartitionEncoderParquetByteStreamSplitEnabled();
            final long rowGroupSize = configuration.getPartitionEncoderParquetRowGroupSize();
            final long rowGroupMaxBytes = configuration.getPartitionEncoderParquetRowGroupMaxBytes();
            final long dataPageSize = configuration.getPartitionEncoderParquetDataPageSize();
            final int parquetVersion = configuration.getPartitionEncoderParquetVersion();
            final double bloomFilterFpp = configuration.getPartitionEncoderParquetBloomFilterFpp();
            final double minCompressionRatio = isForFallbackDrain
                    ? 0.0
                    : configuration.getPartitionEncoderParquetMinCompressionRatio();
            final PartitionIndexStreamBuilder.Factory activeIdxFactory = isForFallbackDrain ? null : indexFactory;
            final int colCount = plan.targetColTypes.size();
            final long cancelAddr = prepareCancelFlag(breaker);

            long sinkPtrBuf = 0L;
            long runSetPtr = 0L;
            long spillPartsAddr = 0L;
            long spillPartsBytes = 0L;
            long resultsAddr = 0L;
            long resultsBytes = 0L;
            final ObjList<Path> partDirPaths = new ObjList<>();
            final ObjList<LPSZ> partDirLpszs = new ObjList<>();
            final ObjList<DirectUtf8Sink> parquetPathSinks = new ObjList<>();
            try {
                nativeSpillBuffered(sinkPtr, cancelAddr);
                sinkPtrBuf = Unsafe.malloc(Long.BYTES, MemoryTag.NATIVE_PARQUET_EXPORTER);
                Unsafe.putLong(sinkPtrBuf, sinkPtr);
                runSetPtr = nativeCreateSpillRunSet(sinkPtrBuf, 1, 0L, 0, cancelAddr);
                final int spillPartCount = nativeGetSpillRunSetPartitionCount(runSetPtr);
                if (spillPartCount <= 0) {
                    return;
                }

                spillPartsBytes = (long) spillPartCount * 2L * Long.BYTES;
                spillPartsAddr = Unsafe.malloc(spillPartsBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                nativeGetSpillRunSetPartitions(runSetPtr, spillPartsAddr, spillPartCount);

                resultsBytes = (long) spillPartCount * PARTITION_ENCODE_RESULT_BYTES;
                resultsAddr = Unsafe.malloc(resultsBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);

                for (int p = 0; p < spillPartCount; p++) {
                    final Path partPath = new Path();
                    partDirPaths.add(partPath);
                    ensurePartDirCreated(ff, configuration, partPath, p);
                    final int partDirLen = partPath.size();
                    partPath.concat(TableUtils.PARQUET_PARTITION_NAME);
                    final DirectUtf8Sink dstSink = new DirectUtf8Sink(partPath.size(), true, MemoryTag.NATIVE_PARQUET_EXPORTER);
                    parquetPathSinks.add(dstSink);
                    dstSink.put(partPath);
                    partPath.trimTo(partDirLen);
                    partDirLpszs.add(partPath.$());
                }

                breaker.statefulThrowExceptionIfTrippedOrYield();

                final int maxWorkers = parallelRunner.getMaxWorkers();
                final long remainingBudget = remainingQueryBudgetBytes();
                final int partitionWorkers;
                final int colWorkers;
                final long effectiveRowGroupMaxBytes;
                if (remainingBudget > 0L) {
                    // Size concurrent merge workers and chunk byte ceiling from remaining query budget
                    // so multi-partition Stage-2 merges never burst past cairo.query.memory.limit.bytes.
                    final long mergeBudget = Math.max(MIN_STREAM_FLUSH_BYTES, remainingBudget / 2L);
                    partitionWorkers = Math.max(1, (int) Math.min(maxWorkers, mergeBudget / (16L * 1024L * 1024L)));
                    colWorkers = Math.max(1, (int) Math.min(maxWorkers, mergeBudget / (8L * 1024L * 1024L)));
                    final boolean willRunPartitionParallel = spillPartCount >= partitionWorkers && partitionWorkers > 1;
                    final int activeMergers = willRunPartitionParallel ? Math.min(spillPartCount, partitionWorkers) : 1;
                    final long perMergerBudget = mergeBudget / activeMergers;
                    final long capBytes = Math.max(256L * 1024L, perMergerBudget / 3L);
                    effectiveRowGroupMaxBytes = rowGroupMaxBytes > 0 ? Math.min(rowGroupMaxBytes, capBytes) : capBytes;
                } else {
                    partitionWorkers = maxWorkers;
                    colWorkers = maxWorkers;
                    effectiveRowGroupMaxBytes = rowGroupMaxBytes;
                }

                final long activeRunSet = runSetPtr;
                final long activeSpillPartsAddr = spillPartsAddr;
                final long activeResultsAddr = resultsAddr;
                if (spillPartCount >= partitionWorkers && partitionWorkers > 1) {
                    final Fiber callerFiber = Fiber.current();
                    final Thread callerThread = Thread.currentThread();
                    parallelRunner.run(
                            spillPartCount,
                            partitionWorkers,
                            p -> {
                                final boolean isCaller = callerFiber != null
                                        ? Fiber.current() == callerFiber
                                        : (Fiber.current() == null && Thread.currentThread() == callerThread);
                                final SqlExecutionCircuitBreaker workerBreaker = isCaller ? breaker : null;
                                try (DirectLongList colDescScratch = activeIdxFactory != null
                                        ? new DirectLongList((long) colCount * PartitionIndexStreamBuilder.COL_DESC_STRIDE_LONGS, MemoryTag.NATIVE_PARQUET_EXPORTER)
                                        : null) {
                                    ParquetWindowEncodeScheduler.checkBreaker(workerBreaker, cancelAddr);
                                    final long partTs = Unsafe.getLong(activeSpillPartsAddr + ((long) p * 2L) * Long.BYTES);
                                    final DirectUtf8Sink dstSink = parquetPathSinks.getQuick(p);
                                    final long resultOut = activeResultsAddr + (long) p * PARTITION_ENCODE_RESULT_BYTES;
                                    final long mergerPtr = nativeOpenSpilledParquetMerger(
                                            activeRunSet,
                                            partTs,
                                            dstSink.ptr(),
                                            dstSink.size(),
                                            META_FD_CREATE_BESIDE_DATA,
                                            symDescsAddr,
                                            symColCount,
                                            compressionCodec,
                                            isStatsEnabled,
                                            isRawArrayEncoding,
                                            rowGroupSize,
                                            effectiveRowGroupMaxBytes,
                                            dataPageSize,
                                            parquetVersion,
                                            bloomFilterFpp,
                                            minCompressionRatio,
                                            snapshotSeqTxn,
                                            cancelAddr,
                                            isByteStreamSplitEnabled
                                    );
                                    ParquetWindowEncodeScheduler.runSpilledParquetMerger(
                                            mergerPtr,
                                            colCount,
                                            partDirLpszs.getQuick(p),
                                            activeIdxFactory,
                                            true,
                                            parallelRunner,
                                            1,
                                            workerBreaker,
                                            cancelAddr,
                                            resultOut,
                                            colDescScratch
                                    );
                                } catch (CairoException e) {
                                    ParquetWindowEncodeScheduler.checkCancelledOrRethrow(e, workerBreaker, cancelAddr);
                                }
                            },
                            breaker,
                            cancelAddr
                    );
                } else {
                    try (DirectLongList colDescScratch = activeIdxFactory != null
                            ? new DirectLongList((long) colCount * PartitionIndexStreamBuilder.COL_DESC_STRIDE_LONGS, MemoryTag.NATIVE_PARQUET_EXPORTER)
                            : null) {
                        for (int p = 0; p < spillPartCount; p++) {
                            breaker.statefulThrowExceptionIfTrippedOrYield();
                            final long partTs = Unsafe.getLong(activeSpillPartsAddr + ((long) p * 2L) * Long.BYTES);
                            final DirectUtf8Sink dstSink = parquetPathSinks.getQuick(p);
                            final long resultOut = activeResultsAddr + (long) p * PARTITION_ENCODE_RESULT_BYTES;
                            final long mergerPtr = nativeOpenSpilledParquetMerger(
                                    activeRunSet,
                                    partTs,
                                    dstSink.ptr(),
                                    dstSink.size(),
                                    META_FD_CREATE_BESIDE_DATA,
                                    symDescsAddr,
                                    symColCount,
                                    compressionCodec,
                                    isStatsEnabled,
                                    isRawArrayEncoding,
                                    rowGroupSize,
                                    effectiveRowGroupMaxBytes,
                                    dataPageSize,
                                    parquetVersion,
                                    bloomFilterFpp,
                                    minCompressionRatio,
                                    snapshotSeqTxn,
                                    cancelAddr,
                                    isByteStreamSplitEnabled
                            );
                            ParquetWindowEncodeScheduler.runSpilledParquetMerger(
                                    mergerPtr,
                                    colCount,
                                    partDirLpszs.getQuick(p),
                                    activeIdxFactory,
                                    false,
                                    parallelRunner,
                                    colWorkers,
                                    breaker,
                                    cancelAddr,
                                    resultOut,
                                    colDescScratch
                            );
                        }
                    }
                }

                if (outMeta != null) {
                    for (int p = 0; p < spillPartCount; p++) {
                        final long base = resultsAddr + (long) p * PARTITION_ENCODE_RESULT_BYTES;
                        outMeta.add(Unsafe.getLong(base));      // partition_ts
                        outMeta.add(Unsafe.getLong(base + 8));  // row_count
                        outMeta.add(Unsafe.getLong(base + 16)); // min_ts
                        outMeta.add(Unsafe.getLong(base + 24)); // max_ts
                        outMeta.add(Unsafe.getLong(base + 32)); // parquet_file_size
                    }
                }
                this.spilledParquetPartCount = spillPartCount;
                this.hasStreamedPartitions = true;
            } catch (CairoException e) {
                ParquetWindowEncodeScheduler.checkCancelledOrRethrow(e, breaker, cancelAddr);
            } finally {
                if (runSetPtr != 0L) {
                    nativeDestroySpillRunSet(runSetPtr);
                }
                if (sinkPtrBuf != 0L) {
                    Unsafe.free(sinkPtrBuf, Long.BYTES, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                if (spillPartsAddr != 0L) {
                    Unsafe.free(spillPartsAddr, spillPartsBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                if (resultsAddr != 0L) {
                    Unsafe.free(resultsAddr, resultsBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                for (int i = 0, n = parquetPathSinks.size(); i < n; i++) {
                    Misc.free(parquetPathSinks.getQuick(i));
                }
                for (int i = 0, n = partDirPaths.size(); i < n; i++) {
                    Misc.free(partDirPaths.getQuick(i));
                }
            }
        }

        private void spillBufferedPartitions(SqlExecutionCircuitBreaker breaker) {
            if (!isSpillConfigured) {
                final CairoConfiguration configuration = engine.getConfiguration();
                final FilesFacade ff = configuration.getFilesFacade();
                try (Path spillPath = new Path();
                     DirectUtf8Sink spillSink = new DirectUtf8Sink(128, true, MemoryTag.NATIVE_PARQUET_EXPORTER)) {
                    spillPath.of(stagedRoot).trimTo(stagingRootLen).concat("spill");
                    if (ff.mkdir(spillPath.$(), configuration.getMkDirMode()) != 0) {
                        throw CairoException.critical(ff.errno())
                                .put("could not create direct parquet spill directory [path=").put(spillPath).put(']');
                    }
                    spillSink.put(spillPath);
                    refreshDynamicHardMemCap();
                    final long otherReserved = Math.max(0L, SHARED_RESERVED_BYTES.get() - reservedMemBytes);
                    final long ramSpillBudgetBytes = resolveRamSpillBudgetBytes(
                            hardMemCapBytes,
                            effectiveMemoryLimit,
                            activeMemoryTracker,
                            Math.max(1, ACTIVE_DIRECT_SINKS.get()),
                            otherReserved
                    );
                    reservedRamSpillBytes = ramSpillBudgetBytes;
                    updateReservation(hardMemCapBytes + reservedRamSpillBytes);
                    nativeConfigureSpill(sinkPtr, spillSink.ptr(), spillSink.size(), hardMemCapBytes, ramSpillBudgetBytes, 0);
                }
                isSpillConfigured = true;
            }
            final long cancelAddr = prepareCancelFlag(breaker);
            try {
                nativeSpillBuffered(sinkPtr, cancelAddr);
            } catch (CairoException e) {
                ParquetWindowEncodeScheduler.checkCancelledOrRethrow(e, breaker, cancelAddr);
            }
            updateTrackedAllocated(nativeGetAllocatedBytes(sinkPtr));
            if (nativeHasSpilled(sinkPtr)) {
                SPILLED_RUN_COUNT.incrementAndGet();
                if (!hasSpilledPartitions) {
                    hasSpilledPartitions = true;
                    SPILLED_SINK_COUNT.incrementAndGet();
                }
            }
            breaker.statefulThrowExceptionIfTripped();
        }

        private void stageInRamPartitions(int partCount, LongList outMeta, SqlExecutionCircuitBreaker breaker) {
            final CairoConfiguration configuration = engine.getConfiguration();
            final FilesFacade ff = configuration.getFilesFacade();
            syncProjectedSymbols();

            final int colCount = plan.targetColTypes.size();
            final int maxWorkers = parallelRunner.getMaxWorkers();
            final long remainingBudget = remainingQueryBudgetBytes();
            final int partitionWorkers;
            final int colWorkers;
            final long effectiveRowGroupMaxBytes;
            final long effectiveWindowBytes;
            final long configRowGroupMaxBytes = configuration.getPartitionEncoderParquetRowGroupMaxBytes();
            if (remainingBudget > 0L) {
                final long encodeBudget = Math.max(MIN_STREAM_FLUSH_BYTES, remainingBudget / 2L);
                partitionWorkers = Math.max(1, (int) Math.min(maxWorkers, encodeBudget / (16L * 1024L * 1024L)));
                colWorkers = Math.max(1, (int) Math.min(maxWorkers, encodeBudget / (8L * 1024L * 1024L)));
                final boolean willRunPartitionParallel = partCount >= partitionWorkers && partitionWorkers > 1;
                final int activeEncoders = willRunPartitionParallel ? Math.min(partCount, partitionWorkers) : 1;
                final long capBytes = Math.max(256L * 1024L, (encodeBudget / activeEncoders) / 3L);
                effectiveRowGroupMaxBytes = configRowGroupMaxBytes > 0 ? Math.min(configRowGroupMaxBytes, capBytes) : capBytes;
                effectiveWindowBytes = Math.min(MAX_ENCODE_WINDOW_BYTES, Math.max(256L * 1024L, encodeBudget / 2L));
            } else {
                partitionWorkers = maxWorkers;
                colWorkers = maxWorkers;
                effectiveRowGroupMaxBytes = configRowGroupMaxBytes;
                effectiveWindowBytes = MAX_ENCODE_WINDOW_BYTES;
            }
            final boolean isPartitionParallel = partCount >= partitionWorkers && partitionWorkers > 1;
            final long summariesBytes = (long) partCount * 4L * Long.BYTES;
            final long resultsBytes = (long) partCount * PARTITION_ENCODE_RESULT_BYTES;
            final long colDescBytesPerPart = (long) colCount * PartitionIndexStreamBuilder.COL_DESC_STRIDE_BYTES;
            final long colDescsTotalBytes = indexFactory != null
                    ? (isPartitionParallel ? (long) partCount * colDescBytesPerPart : colDescBytesPerPart)
                    : 0L;

            long summariesAddr = 0L;
            long resultsAddr = 0L;
            long colDescsAddr = 0L;
            final ObjList<Path> partDirPaths = new ObjList<>(partCount);
            final ObjList<LPSZ> partDirLpszs = new ObjList<>(partCount);
            final ObjList<DirectUtf8Sink> parquetPathSinks = new ObjList<>(partCount);
            final long cancelAddr = prepareCancelFlag(breaker);
            try {
                summariesAddr = Unsafe.malloc(summariesBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                resultsAddr = Unsafe.malloc(resultsBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                if (colDescsTotalBytes > 0L) {
                    colDescsAddr = Unsafe.malloc(colDescsTotalBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                nativeGetPartitionSummaries(sinkPtr, summariesAddr, partCount);

                for (int p = 0; p < partCount; p++) {
                    final Path partPath = new Path();
                    partDirPaths.add(partPath);
                    ensurePartDirCreated(ff, configuration, partPath, p);
                    final int partDirLen = partPath.size();
                    partPath.concat(TableUtils.PARQUET_PARTITION_NAME);
                    final DirectUtf8Sink dstSink = new DirectUtf8Sink(partPath.size(), true, MemoryTag.NATIVE_PARQUET_EXPORTER);
                    parquetPathSinks.add(dstSink);
                    dstSink.put(partPath);
                    partPath.trimTo(partDirLen);
                    partDirLpszs.add(partPath.$());
                }

                breaker.statefulThrowExceptionIfTrippedOrYield();

                final long compressionCodec = ParquetCompression.packCompressionCodecLevel(
                        configuration.getPartitionEncoderParquetCompressionCodec(),
                        configuration.getPartitionEncoderParquetCompressionLevel()
                );
                final boolean isStatsEnabled = configuration.isPartitionEncoderParquetStatisticsEnabled();
                final boolean isRawArrayEncoding = configuration.isPartitionEncoderParquetRawArrayEncoding();
                final boolean isByteStreamSplitEnabled = configuration.isPartitionEncoderParquetByteStreamSplitEnabled();
                final long rowGroupSize = configuration.getPartitionEncoderParquetRowGroupSize();
                final long dataPageSize = configuration.getPartitionEncoderParquetDataPageSize();
                final int parquetVersion = configuration.getPartitionEncoderParquetVersion();
                final double bloomFilterFpp = configuration.getPartitionEncoderParquetBloomFilterFpp();
                final double minCompressionRatio = configuration.getPartitionEncoderParquetMinCompressionRatio();
                final PartitionIndexStreamBuilder.Factory activeIdxFactory = indexFactory;

                if (isPartitionParallel) {
                    final Fiber callerFiber = Fiber.current();
                    final Thread callerThread = Thread.currentThread();
                    final long activeSummariesAddr = summariesAddr;
                    final long activeResultsAddr = resultsAddr;
                    final long activeColDescsAddr = colDescsAddr;
                    parallelRunner.run(
                            partCount,
                            partitionWorkers,
                            p -> {
                                final boolean isCaller = callerFiber != null
                                        ? Fiber.current() == callerFiber
                                        : (Fiber.current() == null && Thread.currentThread() == callerThread);
                                final SqlExecutionCircuitBreaker workerBreaker = isCaller ? breaker : null;
                                final long partRows = Unsafe.getLong(activeSummariesAddr + ((long) p * 4L) * Long.BYTES + 8);
                                final long resultOut = activeResultsAddr + (long) p * PARTITION_ENCODE_RESULT_BYTES;
                                final long colDescAddr = activeColDescsAddr != 0L
                                        ? activeColDescsAddr + (long) p * colDescBytesPerPart
                                        : 0L;
                                try {
                                    ParquetWindowEncodeScheduler.checkBreaker(workerBreaker, cancelAddr);
                                    if (nativePrepareSort(sinkPtr, p, cancelAddr) != 0) {
                                        for (int c = 0; c < colCount; c++) {
                                            ParquetWindowEncodeScheduler.checkBreaker(workerBreaker, cancelAddr);
                                            nativePermuteColumn(sinkPtr, p, c, cancelAddr);
                                        }
                                        nativeFinishSort(sinkPtr, p);
                                    }
                                    for (int s = 0, sn = symColIndices.size(); s < sn; s++) {
                                        ParquetWindowEncodeScheduler.checkBreaker(workerBreaker, cancelAddr);
                                        final int colIdx = symColIndices.getQuick(s);
                                        final DirectIntList remap = projRemapLists.getQuick(colIdx);
                                        final long remapLen = remap != null ? remap.size() : 0L;
                                        if (remapLen > 0L) {
                                            nativeRemapSymbolColumn(sinkPtr, p, colIdx, remap.getAddress(), remapLen, cancelAddr);
                                        }
                                    }
                                    ParquetWindowEncodeScheduler.checkBreaker(workerBreaker, cancelAddr);
                                    if (activeIdxFactory != null) {
                                        nativeFillColDescs(sinkPtr, p, colDescAddr, colCount);
                                    }
                                    final DirectUtf8Sink dstSink = parquetPathSinks.getQuick(p);
                                    final long sessionPtr = nativeOpenEncodeSession(
                                            sinkPtr,
                                            p,
                                            dstSink.ptr(),
                                            dstSink.size(),
                                            META_FD_CREATE_BESIDE_DATA,
                                            symDescsAddr,
                                            symColCount,
                                            compressionCodec,
                                            isStatsEnabled,
                                            isRawArrayEncoding,
                                            rowGroupSize,
                                            effectiveRowGroupMaxBytes,
                                            dataPageSize,
                                            parquetVersion,
                                            bloomFilterFpp,
                                            minCompressionRatio,
                                            snapshotSeqTxn,
                                            1,
                                            isByteStreamSplitEnabled
                                    );
                                    ParquetWindowEncodeScheduler.runEncodeSession(
                                            sessionPtr,
                                            colCount,
                                            partDirLpszs.getQuick(p),
                                            partRows,
                                            colDescAddr,
                                            activeIdxFactory,
                                            true,
                                            parallelRunner,
                                            1,
                                            workerBreaker,
                                            cancelAddr,
                                            resultOut
                                    );
                                } catch (CairoException e) {
                                    ParquetWindowEncodeScheduler.checkCancelledOrRethrow(e, workerBreaker, cancelAddr);
                                } finally {
                                    nativeReleaseRemappedSymbols(sinkPtr, p);
                                }
                            },
                            breaker,
                            cancelAddr
                    );
                } else {
                    for (int p = 0; p < partCount; p++) {
                        breaker.statefulThrowExceptionIfTrippedOrYield();
                        final int partIdx = p;
                        final long partRows = Unsafe.getLong(summariesAddr + ((long) p * 4L) * Long.BYTES + 8);
                        final long resultOut = resultsAddr + (long) p * PARTITION_ENCODE_RESULT_BYTES;
                        try {
                            if (nativePrepareSort(sinkPtr, partIdx, cancelAddr) != 0) {
                                if (partRows >= SMALL_SORT_INLINE_ROW_THRESHOLD && colCount > 1 && colWorkers > 1) {
                                    parallelRunner.run(
                                            colCount,
                                            colWorkers,
                                            colIdx -> {
                                                try {
                                                    nativePermuteColumn(sinkPtr, partIdx, colIdx, cancelAddr);
                                                } catch (CairoException e) {
                                                    ParquetWindowEncodeScheduler.checkCancelledOrRethrow(e, null, cancelAddr);
                                                }
                                            },
                                            breaker,
                                            cancelAddr
                                    );
                                } else {
                                    for (int c = 0; c < colCount; c++) {
                                        nativePermuteColumn(sinkPtr, partIdx, c, cancelAddr);
                                    }
                                }
                                nativeFinishSort(sinkPtr, partIdx);
                            }

                            final int symCount = symColIndices.size();
                            if (symCount > 1 && partRows >= SMALL_SORT_INLINE_ROW_THRESHOLD && colWorkers > 1) {
                                parallelRunner.run(
                                        symCount,
                                        colWorkers,
                                        sIdx -> {
                                            final int colIdx = symColIndices.getQuick(sIdx);
                                            final DirectIntList remap = projRemapLists.getQuick(colIdx);
                                            final long remapLen = remap != null ? remap.size() : 0L;
                                            if (remapLen > 0L) {
                                                try {
                                                    nativeRemapSymbolColumn(
                                                            sinkPtr,
                                                            partIdx,
                                                            colIdx,
                                                            remap.getAddress(),
                                                            remapLen,
                                                            cancelAddr
                                                    );
                                                } catch (CairoException e) {
                                                    ParquetWindowEncodeScheduler.checkCancelledOrRethrow(e, null, cancelAddr);
                                                }
                                            }
                                        },
                                        breaker,
                                        cancelAddr
                                );
                            } else {
                                for (int s = 0; s < symCount; s++) {
                                    final int colIdx = symColIndices.getQuick(s);
                                    final DirectIntList remap = projRemapLists.getQuick(colIdx);
                                    final long remapLen = remap != null ? remap.size() : 0L;
                                    if (remapLen > 0L) {
                                        nativeRemapSymbolColumn(
                                                sinkPtr,
                                                partIdx,
                                                colIdx,
                                                remap.getAddress(),
                                                remapLen,
                                                cancelAddr
                                        );
                                    }
                                }
                            }

                            if (activeIdxFactory != null) {
                                nativeFillColDescs(sinkPtr, partIdx, colDescsAddr, colCount);
                            }

                            final int windowRgs = ParquetWindowEncodeScheduler.computeWindowRgs(
                                    colWorkers,
                                    colCount,
                                    partRows,
                                    rowGroupSize,
                                    effectiveWindowBytes
                            );
                            final DirectUtf8Sink dstSink = parquetPathSinks.getQuick(partIdx);
                            final long sessionPtr = nativeOpenEncodeSession(
                                    sinkPtr,
                                    partIdx,
                                    dstSink.ptr(),
                                    dstSink.size(),
                                    META_FD_CREATE_BESIDE_DATA,
                                    symDescsAddr,
                                    symColCount,
                                    compressionCodec,
                                    isStatsEnabled,
                                    isRawArrayEncoding,
                                    rowGroupSize,
                                    effectiveRowGroupMaxBytes,
                                    dataPageSize,
                                    parquetVersion,
                                    bloomFilterFpp,
                                    minCompressionRatio,
                                    snapshotSeqTxn,
                                    windowRgs,
                                    isByteStreamSplitEnabled
                            );
                            ParquetWindowEncodeScheduler.runEncodeSession(
                                    sessionPtr,
                                    colCount,
                                    partDirLpszs.getQuick(partIdx),
                                    partRows,
                                    colDescsAddr,
                                    activeIdxFactory,
                                    false,
                                    parallelRunner,
                                    colWorkers,
                                    breaker,
                                    cancelAddr,
                                    resultOut
                            );
                        } finally {
                            nativeReleaseRemappedSymbols(sinkPtr, partIdx);
                        }
                    }
                }

                for (int p = 0; p < partCount; p++) {
                    final long base = resultsAddr + (long) p * PARTITION_ENCODE_RESULT_BYTES;
                    outMeta.add(Unsafe.getLong(base));      // partition_ts
                    outMeta.add(Unsafe.getLong(base + 8));  // row_count
                    outMeta.add(Unsafe.getLong(base + 16)); // min_ts
                    outMeta.add(Unsafe.getLong(base + 24)); // max_ts
                    outMeta.add(Unsafe.getLong(base + 32)); // parquet_file_size
                }
            } catch (CairoException e) {
                ParquetWindowEncodeScheduler.checkCancelledOrRethrow(e, breaker, cancelAddr);
            } finally {
                if (colDescsAddr != 0L) {
                    Unsafe.free(colDescsAddr, colDescsTotalBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                if (resultsAddr != 0L) {
                    Unsafe.free(resultsAddr, resultsBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                if (summariesAddr != 0L) {
                    Unsafe.free(summariesAddr, summariesBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                for (int i = 0, n = parquetPathSinks.size(); i < n; i++) {
                    Misc.free(parquetPathSinks.getQuick(i));
                }
                for (int i = 0, n = partDirPaths.size(); i < n; i++) {
                    Misc.free(partDirPaths.getQuick(i));
                }
            }
        }

        private void stageStreamedPartitions(int partCount, LongList outMeta, SqlExecutionCircuitBreaker breaker) {
            final long resultAddr = Unsafe.malloc(PARTITION_ENCODE_RESULT_BYTES, MemoryTag.NATIVE_PARQUET_EXPORTER);
            try {
                for (int p = 0; p < partCount; p++) {
                    breaker.statefulThrowExceptionIfTrippedOrYield();
                    flushSinglePartitionChunk(p, true, resultAddr, breaker);
                    outMeta.add(Unsafe.getLong(resultAddr));      // partition_ts
                    outMeta.add(Unsafe.getLong(resultAddr + 8));  // row_count
                    outMeta.add(Unsafe.getLong(resultAddr + 16)); // min_ts
                    outMeta.add(Unsafe.getLong(resultAddr + 24)); // max_ts
                    outMeta.add(Unsafe.getLong(resultAddr + 32)); // parquet_file_size
                }
            } finally {
                Unsafe.free(resultAddr, PARTITION_ENCODE_RESULT_BYTES, MemoryTag.NATIVE_PARQUET_EXPORTER);
            }
        }

        private boolean isOverHardMemoryCap(long bufferedBytes) {
            refreshDynamicHardMemCap();
            if (bufferedBytes >= hardMemCapBytes) {
                return true;
            }
            if (isDynamicHardCap && bufferedBytes >= MIN_STREAM_FLUSH_BYTES) {
                final long rssLimit = Unsafe.getRssMemLimit();
                if (rssLimit > 0L && (rssLimit - Unsafe.getRssMemUsed()) < Math.max(MIN_STREAM_FLUSH_BYTES << 1, rssLimit >>> 3)) {
                    return true;
                }
            }
            final long minAvail = hasStreamedPartitions
                    ? effectiveMemoryLimit / 5L
                    : effectiveMemoryLimit / 2L;
            return isTrackerPressureOver(bufferedBytes, minAvail);
        }

        private void refreshDynamicHardMemCap() {
            if (!isDynamicHardCap) {
                return;
            }
            final long otherReserved = Math.max(0L, SHARED_RESERVED_BYTES.get() - reservedMemBytes);
            final long newCap = resolveHardMemCapBytes(
                    effectiveMemoryLimit,
                    Math.max(1, ACTIVE_DIRECT_SINKS.get()),
                    otherReserved,
                    SHARED_ALLOCATED_BYTES.get(),
                    trackedAllocatedBytes
            );
            hardMemCapBytes = newCap;
            updateReservation(newCap + reservedRamSpillBytes);
        }

        private void updateReservation(long newTargetBytes) {
            final long clamped = Math.max(0L, newTargetBytes);
            final long delta = clamped - reservedMemBytes;
            if (delta != 0L) {
                SHARED_RESERVED_BYTES.addAndGet(delta);
                reservedMemBytes = clamped;
            }
        }

        private void updateTrackedAllocated(long newAllocatedBytes) {
            final long clamped = Math.max(0L, newAllocatedBytes);
            final long delta = clamped - trackedAllocatedBytes;
            if (delta != 0L) {
                SHARED_ALLOCATED_BYTES.addAndGet(delta);
                trackedAllocatedBytes = clamped;
            }
        }

        private boolean isTrackerPressureOver(long bufferedBytes, long minAvail) {
            if (activeMemoryTracker == null
                    || effectiveMemoryLimit < MIN_STREAMING_LIMIT_BYTES
                    || bufferedBytes <= 0) {
                return false;
            }
            final long avail = activeMemoryTracker.getAvailableBytes();
            if (avail > minAvail) {
                return false;
            }
            if (avail <= 0) {
                return true;
            }
            final long minBatchToSpill = Math.min(streamFlushBytes >>> 1, Math.max(1L, avail >>> 1));
            return bufferedBytes >= minBatchToSpill;
        }

        private long prepareCancelFlag(SqlExecutionCircuitBreaker breaker) {
            if (breaker == SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER) {
                return 0L;
            }
            final byte initial = breaker.checkIfTripped() ? (byte) 1 : (byte) 0;
            Unsafe.getUnsafe().putByteVolatile(null, cancelFlagAddr, initial);
            return cancelFlagAddr;
        }

        private long remainingQueryBudgetBytes() {
            final long rssLimit = Unsafe.getRssMemLimit();
            final long rssBudget = rssLimit > 0L
                    ? Math.max(MIN_STREAM_FLUSH_BYTES, Math.max(0L, rssLimit - Unsafe.getRssMemUsed()) / Math.max(1, ACTIVE_DIRECT_SINKS.get()))
                    : 0L;
            if (effectiveMemoryLimit < MIN_STREAMING_LIMIT_BYTES) {
                return rssBudget;
            }
            final long queryBudget = activeMemoryTracker != null
                    ? Math.max(MIN_STREAM_FLUSH_BYTES, activeMemoryTracker.getAvailableBytes())
                    : effectiveMemoryLimit;
            return rssBudget > 0L ? Math.min(queryBudget, rssBudget) : queryBudget;
        }

        private void appendProjectedSymbolValue(int colIdx, int globalKey, String sym) {
            long offsAddr = projOffsAddrs.getQuick(colIdx);
            long offsCap = projOffsCaps.getQuick(colIdx);
            final long neededOffsBytes = (long) (globalKey + 1) << 3;
            if (neededOffsBytes > offsCap) {
                final long oldCap = offsCap;
                final long newCap = Math.max(neededOffsBytes, Math.max(256L, oldCap << 1));
                offsAddr = offsAddr == 0L
                        ? Unsafe.malloc(newCap, MemoryTag.NATIVE_PARQUET_EXPORTER)
                        : Unsafe.realloc(offsAddr, oldCap, newCap, MemoryTag.NATIVE_PARQUET_EXPORTER);
                Unsafe.getUnsafe().setMemory(offsAddr + oldCap, newCap - oldCap, (byte) 0);
                offsCap = newCap;
                projOffsAddrs.setQuick(colIdx, offsAddr);
                projOffsCaps.setQuick(colIdx, offsCap);
            }

            long valsAddr = projValsAddrs.getQuick(colIdx);
            long valsCap = projValsCaps.getQuick(colIdx);
            long valsLen = projValsLens.getQuick(colIdx);
            final int charLen = sym.length();
            final long entryBytes = Integer.BYTES + ((long) charLen << 1);
            final long neededValsBytes = valsLen + entryBytes;
            if (neededValsBytes > valsCap) {
                final long newCap = Math.max(neededValsBytes, Math.max(1024L, valsCap << 1));
                valsAddr = valsAddr == 0L
                        ? Unsafe.malloc(newCap, MemoryTag.NATIVE_PARQUET_EXPORTER)
                        : Unsafe.realloc(valsAddr, valsCap, newCap, MemoryTag.NATIVE_PARQUET_EXPORTER);
                valsCap = newCap;
                projValsAddrs.setQuick(colIdx, valsAddr);
                projValsCaps.setQuick(colIdx, valsCap);
            }

            Unsafe.putLong(offsAddr + ((long) globalKey << 3), valsLen);
            Unsafe.putInt(valsAddr + valsLen, charLen);
            long curPos = valsLen + Integer.BYTES;
            for (int ch = 0; ch < charLen; ch++) {
                Unsafe.putChar(valsAddr + curPos, sym.charAt(ch));
                curPos += Character.BYTES;
            }
            projValsLens.setQuick(colIdx, curPos);
        }

        private void syncProjectedSymbols() {
            if (symColCount == 0) {
                return;
            }
            final int colCount = plan.targetColTypes.size();
            int symSlot = 0;
            for (int c = 0; c < colCount; c++) {
                if (!ColumnType.isSymbol(plan.targetColTypes.getQuick(c))) {
                    continue;
                }
                final long base = symDescsAddr + (long) symSlot * SYMBOL_ENCODE_DESC_BYTES;
                if (plan.targetToSource.getQuick(c) < 0) {
                    // Omitted SYMBOL column is all NULL; never touch existing symbol files.
                    Unsafe.putInt(base, c);
                    Unsafe.putInt(base + 4, 0);
                    Unsafe.putLong(base + 8, 0L);
                    Unsafe.putLong(base + 16, 0L);
                    Unsafe.putLong(base + 24, 0L);
                    Unsafe.putLong(base + 32, 0L);
                    Unsafe.putLong(base + 40, 0L);
                    Unsafe.putLong(base + 48, 0L);
                    symSlot++;
                    continue;
                }

                final int existingCount = expectedSymbolCounts.getQuick(c);
                final SymbolMapReader symReader = existingSymReaders.getQuick(c);
                final ObjList<String> localVals = localSymValues.getQuick(c);
                final ObjList<String> added = newSymbolsToAdd.getQuick(c);
                final int alreadySynced = syncedLocalSymCounts.getQuick(c);
                final int curLocalCount = localVals != null ? localVals.size() : 0;

                DirectIntList remap = projRemapLists.getQuick(c);
                if (curLocalCount > alreadySynced) {
                    if (remap == null) {
                        remap = new DirectIntList(Math.max(curLocalCount, 64), MemoryTag.NATIVE_PARQUET_EXPORTER);
                        projRemapLists.setQuick(c, remap);
                    } else if (remap.getCapacity() < curLocalCount) {
                        remap.setCapacity(curLocalCount);
                    }

                    for (int i = alreadySynced; i < curLocalCount; i++) {
                        final String sym = localVals.getQuick(i);
                        final int existingKey = symReader != null ? symReader.keyOf(sym) : SymbolTable.VALUE_NOT_FOUND;
                        if (existingKey >= 0) {
                            remap.add(existingKey);
                            if (projOffsAddrs.getQuick(c) != 0L) {
                                // Already transitioned to owned load-only buffers; record this existing symbol too.
                                appendProjectedSymbolValue(c, existingKey, sym);
                            }
                        } else {
                            final int globalKey = existingCount + added.size();
                            remap.add(globalKey);
                            added.add(sym);
                            if (projOffsAddrs.getQuick(c) == 0L) {
                                // First new symbol: allocate owned load-only buffers sized to cover globalKey
                                // and backfill only the load's previously resolved symbols (0..i-1).
                                final long initCap = Math.max(256L, (long) (globalKey + 1) << 3);
                                final long offsAddr = Unsafe.malloc(initCap, MemoryTag.NATIVE_PARQUET_EXPORTER);
                                Unsafe.getUnsafe().setMemory(offsAddr, initCap, (byte) 0);
                                projOffsAddrs.setQuick(c, offsAddr);
                                projOffsCaps.setQuick(c, initCap);
                                for (int k = 0; k < i; k++) {
                                    appendProjectedSymbolValue(c, remap.get(k), localVals.getQuick(k));
                                }
                            }
                            appendProjectedSymbolValue(c, globalKey, sym);
                        }
                    }
                    syncedLocalSymCounts.setQuick(c, curLocalCount);
                }

                final boolean isNotNull = !existingSymNullFlags.get(c) && !symbolNullFlags.get(c);
                final long valsAddr;
                final long valsLen;
                final long offsAddr;
                final long projectedCount;
                if (curLocalCount == 0) {
                    valsAddr = 0L;
                    valsLen = 0L;
                    offsAddr = 0L;
                    projectedCount = 0L;
                } else if (projOffsAddrs.getQuick(c) != 0L) {
                    valsAddr = projValsAddrs.getQuick(c);
                    valsLen = projValsLens.getQuick(c);
                    offsAddr = projOffsAddrs.getQuick(c);
                    projectedCount = (long) existingCount + added.size();
                } else if (symReader != null && existingCount > 0) {
                    // Zero-copy mmap mode: every symbol in this load already exists in the table.
                    // The pooled symTableReader keeps these mmaps pinned safely via ReaderPool.
                    final MemoryR offsMem = symReader.getSymbolOffsetsColumn();
                    final MemoryR valsMem = symReader.getSymbolValuesColumn();
                    final long existingValsBytes = offsMem.getLong(SymbolMapWriter.keyToOffset(existingCount));
                    valsAddr = existingValsBytes > 0L ? valsMem.addressOf(0) : 0L;
                    valsLen = existingValsBytes;
                    offsAddr = offsMem.addressOf(SymbolMapWriter.HEADER_SIZE);
                    projectedCount = existingCount;
                } else {
                    valsAddr = 0L;
                    valsLen = 0L;
                    offsAddr = 0L;
                    projectedCount = 0L;
                }

                Unsafe.putInt(base, c);
                Unsafe.putInt(base + 4, isNotNull ? 1 : 0);
                Unsafe.putLong(base + 8, valsAddr);
                Unsafe.putLong(base + 16, valsLen);
                Unsafe.putLong(base + 24, offsAddr);
                Unsafe.putLong(base + 32, projectedCount);
                Unsafe.putLong(base + 40, remap != null && remap.size() > 0 ? remap.getAddress() : 0L);
                Unsafe.putLong(base + 48, remap != null ? remap.size() : 0L);
                symSlot++;
            }
        }

        private DirectIntList translateSymbolsToLocal(int dstCol, ColumnView col, int rowOffset, int rows) {
            DirectIntList buf = localSymScratch.getQuick(dstCol);
            if (buf == null) {
                buf = new DirectIntList(Math.max(rows, 256), MemoryTag.NATIVE_PARQUET_EXPORTER);
                localSymScratch.setQuick(dstCol, buf);
            }
            buf.clear();
            if (buf.getCapacity() < rows) {
                buf.setCapacity(rows);
            }

            final SymbolTable srcTable = col.getSymbolTable();
            final IntList remap = symSrcToLocal.getQuick(dstCol);
            final StaticSymbolTable staticTable = srcTable.getStaticSymbolTable();
            final long gen = staticTable != null
                    ? staticTable.getSymbolTableGeneration()
                    : StaticSymbolTable.NO_SYMBOL_TABLE_GENERATION;
            if (symLastTables.getQuick(dstCol) != srcTable
                    || gen == StaticSymbolTable.NO_SYMBOL_TABLE_GENERATION
                    || symLastGens.getQuick(dstCol) != gen) {
                remap.clear();
                symLastTables.setQuick(dstCol, srcTable);
                symLastGens.setQuick(dstCol, gen);
            }

            final CharSequenceIntHashMap localMap = localSymMaps.getQuick(dstCol);
            final ObjList<String> localVals = localSymValues.getQuick(dstCol);
            final long srcData = col.getDataAddress();
            final long dstAddr = buf.getAddress();
            boolean hasNull = false;

            if (col.isIdentity() && col.getIdentityStep() == 1) {
                final long srcBase = srcData + (((long) col.getIdentityStart() + rowOffset) << 2);
                for (int i = 0; i < rows; i++) {
                    final int srcKey = Unsafe.getInt(srcBase + ((long) i << 2));
                    final int localKey;
                    if (srcKey < 0) {
                        localKey = SymbolTable.VALUE_IS_NULL;
                        hasNull = true;
                    } else {
                        localKey = resolveLocalSymbolKey(srcTable, remap, localMap, localVals, srcKey);
                        if (localKey == SymbolTable.VALUE_IS_NULL) {
                            hasNull = true;
                        }
                    }
                    Unsafe.putInt(dstAddr + ((long) i << 2), localKey);
                }
            } else {
                for (int i = 0; i < rows; i++) {
                    final int srcKey = Unsafe.getInt(srcData + ((long) col.mappedRow(rowOffset + i) << 2));
                    final int localKey;
                    if (srcKey < 0) {
                        localKey = SymbolTable.VALUE_IS_NULL;
                        hasNull = true;
                    } else {
                        localKey = resolveLocalSymbolKey(srcTable, remap, localMap, localVals, srcKey);
                        if (localKey == SymbolTable.VALUE_IS_NULL) {
                            hasNull = true;
                        }
                    }
                    Unsafe.putInt(dstAddr + ((long) i << 2), localKey);
                }
            }
            buf.setPos(rows);
            if (hasNull) {
                symbolNullFlags.set(dstCol);
            }
            return buf;
        }

        private static int resolveLocalSymbolKey(
                SymbolTable srcTable,
                IntList remap,
                CharSequenceIntHashMap localMap,
                ObjList<String> localVals,
                int srcKey
        ) {
            if (srcKey < remap.size()) {
                final int cached = remap.getQuick(srcKey);
                if (cached != UNMAPPED_SYMBOL) {
                    return cached;
                }
            }
            final CharSequence sym = srcTable.valueOf(srcKey);
            final int localKey;
            if (sym == null) {
                localKey = SymbolTable.VALUE_IS_NULL;
            } else {
                final int idx = localMap.keyIndex(sym);
                if (idx < 0) {
                    localKey = localMap.valueAt(idx);
                } else {
                    localKey = localVals.size();
                    final String str = Chars.toString(sym);
                    localMap.putAt(idx, str, localKey);
                    localVals.add(str);
                }
            }
            if (srcKey < 65_536) {
                final int oldSize = remap.size();
                if (srcKey >= oldSize) {
                    remap.setPos(srcKey + 1);
                    for (int k = oldSize; k <= srcKey; k++) {
                        remap.setQuick(k, UNMAPPED_SYMBOL);
                    }
                }
                remap.setQuick(srcKey, localKey);
            }
            return localKey;
        }

        private static void writeBufferedCellToRow(
                TableWriter.Row row,
                int dstCol,
                int type,
                long r,
                long dataPtr,
                long dataLen,
                long auxPtr,
                long auxLen,
                @Nullable ObjList<String> localSymbols,
                boolean isDecodedSymbolAsString,
                Utf8SplitString varcharView,
                DirectString strView
        ) {
            switch (ColumnType.tagOf(type)) {
                case ColumnType.BOOLEAN -> row.putBool(dstCol, Unsafe.getBool(dataPtr + r));
                case ColumnType.BYTE, ColumnType.DECIMAL8 -> row.putByte(dstCol, Unsafe.getByte(dataPtr + r));
                case ColumnType.SHORT, ColumnType.DECIMAL16 ->
                        row.putShort(dstCol, Unsafe.getShort(dataPtr + (r << 1)));
                case ColumnType.CHAR -> row.putChar(dstCol, Unsafe.getChar(dataPtr + (r << 1)));
                case ColumnType.INT, ColumnType.DECIMAL32 -> row.putInt(dstCol, Unsafe.getInt(dataPtr + (r << 2)));
                case ColumnType.LONG, ColumnType.DECIMAL64 -> row.putLong(dstCol, Unsafe.getLong(dataPtr + (r << 3)));
                case ColumnType.DATE -> row.putDate(dstCol, Unsafe.getLong(dataPtr + (r << 3)));
                case ColumnType.TIMESTAMP -> row.putTimestamp(dstCol, Unsafe.getLong(dataPtr + (r << 3)));
                case ColumnType.FLOAT -> row.putFloat(dstCol, Unsafe.getFloat(dataPtr + (r << 2)));
                case ColumnType.DOUBLE -> row.putDouble(dstCol, Unsafe.getDouble(dataPtr + (r << 3)));
                case ColumnType.IPv4 -> row.putIPv4(dstCol, Unsafe.getInt(dataPtr + (r << 2)));
                case ColumnType.GEOBYTE -> row.putGeoHash(dstCol, Unsafe.getByte(dataPtr + r));
                case ColumnType.GEOSHORT -> row.putGeoHash(dstCol, Unsafe.getShort(dataPtr + (r << 1)));
                case ColumnType.GEOINT -> row.putGeoHash(dstCol, Unsafe.getInt(dataPtr + (r << 2)));
                case ColumnType.GEOLONG -> row.putGeoHash(dstCol, Unsafe.getLong(dataPtr + (r << 3)));
                case ColumnType.UUID, ColumnType.LONG128 -> {
                    final long addr = dataPtr + (r << 4);
                    row.putLong128(dstCol, Unsafe.getLong(addr), Unsafe.getLong(addr + 8));
                }
                case ColumnType.LONG256 -> {
                    final long addr = dataPtr + (r << 5);
                    row.putLong256(
                            dstCol,
                            Unsafe.getLong(addr),
                            Unsafe.getLong(addr + 8),
                            Unsafe.getLong(addr + 16),
                            Unsafe.getLong(addr + 24)
                    );
                }
                case ColumnType.DECIMAL128 -> {
                    final long addr = dataPtr + (r << 4);
                    row.putDecimal128(dstCol, Unsafe.getLong(addr), Unsafe.getLong(addr + 8));
                }
                case ColumnType.DECIMAL256 -> {
                    final long addr = dataPtr + (r << 5);
                    row.putDecimal256(
                            dstCol,
                            Unsafe.getLong(addr),
                            Unsafe.getLong(addr + 8),
                            Unsafe.getLong(addr + 16),
                            Unsafe.getLong(addr + 24)
                    );
                }
                case ColumnType.SYMBOL -> {
                    if (isDecodedSymbolAsString) {
                        final long off = Unsafe.getLong(auxPtr + (r << 3));
                        final long cellAddr = dataPtr + off;
                        final int charLen = Unsafe.getInt(cellAddr);
                        if (charLen == TableUtils.NULL_LEN) {
                            row.putSym(dstCol, null);
                        } else {
                            strView.of(cellAddr + Integer.BYTES, cellAddr + Integer.BYTES + ((long) charLen << 1));
                            row.putSym(dstCol, strView);
                        }
                    } else {
                        final int localKey = Unsafe.getInt(dataPtr + (r << 2));
                        row.putSym(dstCol, localKey < 0 || localSymbols == null ? null : localSymbols.getQuick(localKey));
                    }
                }
                case ColumnType.VARCHAR -> {
                    final Utf8Sequence value = VarcharTypeDriver.getSplitValue(
                            auxPtr,
                            auxPtr + auxLen,
                            dataPtr,
                            dataPtr + dataLen,
                            r,
                            varcharView
                    );
                    row.putVarchar(dstCol, value);
                }
                case ColumnType.STRING -> {
                    final long off = Unsafe.getLong(auxPtr + (r << 3));
                    final long cellAddr = dataPtr + off;
                    final int charLen = Unsafe.getInt(cellAddr);
                    if (charLen == TableUtils.NULL_LEN) {
                        row.putStr(dstCol, null);
                    } else {
                        strView.of(cellAddr + Integer.BYTES, cellAddr + Integer.BYTES + ((long) charLen << 1));
                        row.putStr(dstCol, strView);
                    }
                }
                case ColumnType.BINARY -> {
                    final long off = Unsafe.getLong(auxPtr + (r << 3));
                    final long cellAddr = dataPtr + off;
                    final long byteLen = Unsafe.getLong(cellAddr);
                    if (byteLen == TableUtils.NULL_LEN) {
                        row.putBin(dstCol, 0, TableUtils.NULL_LEN);
                    } else {
                        row.putBin(dstCol, cellAddr + Long.BYTES, byteLen);
                    }
                }
                default -> throw CairoException.nonCritical()
                        .put("unsupported buffered direct parquet type [type=").put(ColumnType.nameOf(type)).put(']');
            }
        }
    }
}
