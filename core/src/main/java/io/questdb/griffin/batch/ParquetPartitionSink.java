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
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CairoTable;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.EntityColumnFilter;
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.MapWriter;
import io.questdb.cairo.MetadataCacheReader;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SymbolMapWriter;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.VarcharTypeDriver;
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
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.BitSet;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.CharSequenceIntHashMap;
import io.questdb.std.Chars;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.DirectIntList;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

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
 * column type or layout, deduplication, indexed columns, dependent views, pending WAL txns, or
 * writer contention), the sink drains any buffered rows cleanly into {@link TableWriterAPI} and falls
 * back to the standard WAL/columnar path with zero data loss.
 */
public final class ParquetPartitionSink {
    public static final long DEFAULT_MIN_INSERT_ROWS = 8_192L;

    private static final int APPEND_OK = 0;
    private static final int APPEND_UNSUPPORTED_LAYOUT = 3;
    private static final Log LOG = LogFactory.getLog(ParquetPartitionSink.class);
    private static final int PARTITION_ENCODE_RESULT_BYTES = 40;
    private static final int PARTITION_ENCODE_TARGET_BYTES = 24;
    private static final AtomicLong STAGING_ID = new AtomicLong();
    private static final int SYMBOL_ENCODE_DESC_BYTES = 56;
    private static final int TS_SCALE_IDENTITY = 0;
    private static final int TS_SCALE_MICRO_TO_NANO = 1;
    private static final int TS_SCALE_NANO_TO_MICRO = 2;
    private static final int UNMAPPED_SYMBOL = -2;

    private static volatile @Nullable Runnable afterStageBeforePublishHook;
    private static volatile boolean isDirectSinkEnabled = true;
    private static volatile long minInsertRows = DEFAULT_MIN_INSERT_ROWS;

    private ParquetPartitionSink() {
    }

    public static long getMinInsertRows() {
        return minInsertRows;
    }

    public static boolean isEnabled() {
        return isDirectSinkEnabled;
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
        minInsertRows = Math.max(1L, rows);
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
        if (!isDirectSinkEnabled || !tableToken.isWal()) {
            return -1;
        }
        final ResultBatch batch = ResultBatch.of(cursor);
        if (batch == null) {
            return -1;
        }

        final TableWriter writer;
        try {
            writer = engine.getWriter(tableToken, "create as select direct parquet");
        } catch (EntryUnavailableException e) {
            return -1;
        }

        final DirectPlan plan;
        final LongList existingPartitions = new LongList();
        try {
            final long writerMetaVersion = writer.getMetadataVersion();
            if (!writer.isEligibleForDirectParquetCommit()
                    || engine.getTableSequencerAPI().getStructureVersion(tableToken) != writerMetaVersion) {
                return -1;
            }
            plan = buildPlan(
                    writer.getMetadata(),
                    writerMetaVersion,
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
                true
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
                // Writer became contended or ineligible before commit; drain intact buffers cleanly into WalWriter.
                staged.cleanupStagingDir();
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
     * partition on batch N, or unknown-size cursor with fewer than {@link #minInsertRows} rows), drains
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
        if (!isDirectSinkEnabled
                || !tableToken.isWal()
                || sourceTimestampIndex < 0
                || walWriter.getUncommittedRowCount() != 0) {
            return -1;
        }
        final ResultBatch batch = ResultBatch.of(cursor);
        if (batch == null) {
            return -1;
        }
        final long threshold = minInsertRows;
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
            writer = engine.getWriter(tableToken, "direct parquet insert check");
        } catch (EntryUnavailableException e) {
            return -1;
        }

        final DirectPlan plan;
        final LongList existingPartitions = new LongList();
        try {
            final long writerMetaVersion = writer.getMetadataVersion();
            if (!writer.isEligibleForDirectParquetCommit()
                    || writerMetaVersion != walWriter.getMetadataVersion()
                    || !Chars.equals(writer.getTableToken().getTableName(), walWriter.getTableToken().getTableName())
                    || engine.getTableSequencerAPI().getStructureVersion(tableToken) != writerMetaVersion) {
                return -1;
            }
            plan = buildPlan(
                    writer.getMetadata(),
                    writerMetaVersion,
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
                false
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
            if (dstType <= 0 || targetMetadata.isColumnIndexed(dstCol) || !isSupportedDirectType(dstType)) {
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
            @Nullable RecordToRowCopier copier,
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

        if (copier != null) {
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
        }

        // Row-by-row fallback on the SAME ResultBatch (covers BINARY or null copier).
        final SqlExecutionCircuitBreaker breaker = context.getCircuitBreaker();
        final Decimal128 scratchDec128 = new Decimal128();
        final Decimal256 scratchDec256 = new Decimal256();
        long count = 0;
        long commitTarget = effectiveCommitInterval;
        while (batch.ensureRows()) {
            breaker.statefulThrowExceptionIfTrippedOrYield();
            final int rows = batch.remaining();
            for (int i = 0; i < rows; i++) {
                batch.nextRow();
                final TableWriter.Row row = writer.newRow(tsFn.applyAsLong(record));
                if (copier != null) {
                    copier.copy(context, record, row);
                } else {
                    copyRecordDirectToRow(record, row, plan, scratchDec128, scratchDec256);
                }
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

    private static void copyRecordDirectToRow(
            Record record,
            TableWriter.Row row,
            DirectPlan plan,
            Decimal128 scratchDec128,
            Decimal256 scratchDec256
    ) {
        final int targetCols = plan.targetColTypes.size();
        for (int dstCol = 0; dstCol < targetCols; dstCol++) {
            if (dstCol == plan.targetTsIdx) {
                continue;
            }
            final int srcCol = plan.targetToSource.getQuick(dstCol);
            if (srcCol < 0) {
                continue;
            }
            final int type = plan.targetColTypes.getQuick(dstCol);
            switch (ColumnType.tagOf(type)) {
                case ColumnType.BOOLEAN -> row.putBool(dstCol, record.getBool(srcCol));
                case ColumnType.BYTE -> row.putByte(dstCol, record.getByte(srcCol));
                case ColumnType.SHORT -> row.putShort(dstCol, record.getShort(srcCol));
                case ColumnType.CHAR -> row.putChar(dstCol, record.getChar(srcCol));
                case ColumnType.INT -> row.putInt(dstCol, record.getInt(srcCol));
                case ColumnType.LONG -> row.putLong(dstCol, record.getLong(srcCol));
                case ColumnType.DATE -> row.putDate(dstCol, record.getDate(srcCol));
                case ColumnType.TIMESTAMP -> row.putTimestamp(dstCol, record.getTimestamp(srcCol));
                case ColumnType.FLOAT -> row.putFloat(dstCol, record.getFloat(srcCol));
                case ColumnType.DOUBLE -> row.putDouble(dstCol, record.getDouble(srcCol));
                case ColumnType.IPv4 -> row.putIPv4(dstCol, record.getIPv4(srcCol));
                case ColumnType.UUID, ColumnType.LONG128 ->
                        row.putLong128(dstCol, record.getLong128Lo(srcCol), record.getLong128Hi(srcCol));
                case ColumnType.LONG256 -> row.putLong256(dstCol, record.getLong256A(srcCol));
                case ColumnType.GEOBYTE -> row.putGeoHash(dstCol, record.getGeoByte(srcCol));
                case ColumnType.GEOSHORT -> row.putGeoHash(dstCol, record.getGeoShort(srcCol));
                case ColumnType.GEOINT -> row.putGeoHash(dstCol, record.getGeoInt(srcCol));
                case ColumnType.GEOLONG -> row.putGeoHash(dstCol, record.getGeoLong(srcCol));
                case ColumnType.DECIMAL8 -> row.putByte(dstCol, record.getDecimal8(srcCol));
                case ColumnType.DECIMAL16 -> row.putShort(dstCol, record.getDecimal16(srcCol));
                case ColumnType.DECIMAL32 -> row.putInt(dstCol, record.getDecimal32(srcCol));
                case ColumnType.DECIMAL64 -> row.putLong(dstCol, record.getDecimal64(srcCol));
                case ColumnType.DECIMAL128 -> {
                    record.getDecimal128(srcCol, scratchDec128);
                    row.putDecimal128(dstCol, scratchDec128.getHigh(), scratchDec128.getLow());
                }
                case ColumnType.DECIMAL256 -> {
                    record.getDecimal256(srcCol, scratchDec256);
                    row.putDecimal256(dstCol, scratchDec256.getHh(), scratchDec256.getHl(), scratchDec256.getLh(), scratchDec256.getLl());
                }
                case ColumnType.SYMBOL -> row.putSym(dstCol, record.getSymA(srcCol));
                case ColumnType.VARCHAR -> row.putVarchar(dstCol, record.getVarcharA(srcCol));
                case ColumnType.STRING -> row.putStr(dstCol, record.getStrA(srcCol));
                case ColumnType.BINARY -> row.putBin(dstCol, record.getBin(srcCol));
                default -> throw CairoException.nonCritical()
                        .put("unsupported direct parquet fallback type [type=").put(ColumnType.nameOf(type)).put(']');
            }
        }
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

    private static native int nativeAppendBatch(
            long sinkPtr,
            long descsPtr,
            int colCount,
            int rowCount
    ) throws CairoException;

    private static native long nativeCreate(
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

    private static native void nativeDestroy(long sinkPtr);

    private static native boolean nativeEncodeAll(
            long sinkPtr,
            long targetsPtr,
            int targetCount,
            long symbolDescsPtr,
            int symbolDescCount,
            long compressionCodec,
            boolean isStatisticsEnabled,
            boolean isRawArrayEncoding,
            long rowGroupSize,
            long dataPageSize,
            int version,
            double bloomFilterFpp,
            double minCompressionRatio,
            long seqTxn,
            @Nullable SqlExecutionCircuitBreaker circuitBreaker,
            long resultsOutPtr
    ) throws CairoException;

    private static native void nativeGetColumnBuffers(
            long sinkPtr,
            int partIdx,
            int colIdx,
            long outPtr
    ) throws CairoException;

    private static native int nativeGetPartitionCount(long sinkPtr);

    private static native int nativeGetPartitionSummaries(
            long sinkPtr,
            long outPtr,
            int capacity
    ) throws CairoException;

    private static native long nativeGetTotalRows(long sinkPtr);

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
        private final long batchSize;
        private final SqlExecutionContext context;
        private final CairoEngine engine;
        private final IntList expectedSymbolCounts;
        private final ObjList<CharSequenceIntHashMap> localSymMaps;
        private final ObjList<DirectIntList> localSymScratch;
        private final ObjList<ObjList<String>> localSymValues;
        private final ObjList<ObjList<String>> newSymbolsToAdd;
        private final long o3MaxLag;
        private final DirectPlan plan;
        private final LongList stagedPartitionMeta;
        private final LongList symLastGens;
        private final ObjList<SymbolTable> symLastTables;
        private final ObjList<IntList> symSrcToLocal;
        private final BitSet symbolNullFlags;
        private final TableToken tableToken;
        private long descBufAddr;
        private long descBufSize;
        private boolean hasUnretainedTracker;
        private boolean isParquetStaged;
        private boolean isStagingCreated;
        private boolean isStagingFilesSynced;
        private @Nullable MemoryTracker retainedMemoryTracker;
        private long sinkPtr;
        private long snapshotMetadataVersion;
        private long snapshotSeqTxn;
        private long snapshotTxn;
        private @Nullable String stagedDirName;
        private @Nullable Path stagedRoot;

        static @Nullable StagedDirectInsert tryCreate(
                CairoEngine engine,
                SqlExecutionContext context,
                TableToken tableToken,
                DirectPlan plan,
                LongList existingPartitions,
                long batchSize,
                long o3MaxLag,
                boolean isSyncLifetime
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
                    retained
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
                @Nullable MemoryTracker retainedTracker
        ) {
            this.retainedMemoryTracker = retainedTracker;
            this.hasUnretainedTracker = activeTracker != null && retainedTracker == null;
            this.engine = engine;
            this.context = context;
            this.tableToken = tableToken;
            this.plan = plan;
            this.batchSize = batchSize;
            this.o3MaxLag = o3MaxLag;

            final int colCount = plan.targetColTypes.size();
            this.symbolNullFlags = new BitSet(colCount);
            this.localSymMaps = new ObjList<>(colCount);
            this.localSymValues = new ObjList<>(colCount);
            this.localSymScratch = new ObjList<>(colCount);
            this.symSrcToLocal = new ObjList<>(colCount);
            this.symLastTables = new ObjList<>(colCount);
            this.symLastGens = new LongList(colCount);
            this.expectedSymbolCounts = new IntList(colCount);
            this.newSymbolsToAdd = new ObjList<>(colCount);
            this.stagedPartitionMeta = new LongList();

            long colMetaAddr = 0;
            long existingAddr = 0;
            final long colMetaBytes = (long) colCount * 4L * Long.BYTES;
            final long existingBytes = (long) existingPartitions.size() * Long.BYTES;
            try {
                this.stagedRoot = new Path();
                for (int c = 0; c < colCount; c++) {
                    final boolean isSym = ColumnType.isSymbol(plan.targetColTypes.getQuick(c));
                    localSymMaps.add(isSym ? new CharSequenceIntHashMap() : null);
                    localSymValues.add(isSym ? new ObjList<>() : null);
                    localSymScratch.add(null);
                    symSrcToLocal.add(isSym ? new IntList() : null);
                    symLastTables.add(null);
                    symLastGens.add(StaticSymbolTable.NO_SYMBOL_TABLE_GENERATION);
                    expectedSymbolCounts.add(-1);
                    newSymbolsToAdd.add(null);
                }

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
            if (isStagingCreated && stagedRoot != null) {
                final FilesFacade ff = engine.getConfiguration().getFilesFacade();
                ff.rmdir(stagedRoot);
                isStagingCreated = false;
            }
            if (stagedDirName != null) {
                TableUtils.unregisterDirectParquetStagingDir(stagedDirName);
                stagedDirName = null;
            }
            isParquetStaged = false;
            isStagingFilesSynced = false;
        }

        @Override
        public void close() {
            cleanupStagingDir();
            stagedRoot = Misc.free(stagedRoot);
            if (sinkPtr != 0) {
                nativeDestroy(sinkPtr);
                sinkPtr = 0;
            }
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
         * Drains all intact buffered partitions from Rust into {@code writer} honoring this insert's
         * {@code batchSize} and {@code o3MaxLag}.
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
         * Returns committed row count ({@code >= 0}) on success, or {@code -1} if a concurrent writer,
         * WAL txn, overlap, or symbol addition requires falling back to {@link #drainToWriter}.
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
                writer = engine.getWriter(tableToken, "direct parquet commit");
            } catch (EntryUnavailableException e) {
                cleanupStagingDir();
                return -1;
            }
            try {
                return writer.commitDirectParquetPartitions(
                        stagedRoot,
                        stagedPartitionMeta,
                        symbolNullFlags,
                        snapshotSeqTxn,
                        snapshotTxn,
                        snapshotMetadataVersion,
                        plan.tableName,
                        expectedSymbolCounts,
                        newSymbolsToAdd,
                        isStagingFilesSynced
                );
            } finally {
                cleanupStagingDir();
                writer.close();
            }
        }

        /**
         * Snapshots eligibility and symbol dictionaries without mutating {@link TableWriter}, then
         * sorts and encodes all Parquet partitions in parallel into a unique staging directory
         * outside both the {@link TableWriter} lock and the engine role-switch read lock.
         * <p>
         * Leaves Rust partition buffers and local symbol IDs 100% intact so fallback draining never
         * loses data if {@link #publishStagedPartitions()} later returns {@code -1}.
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

            final TableToken liveToken = engine.getTableTokenIfExists(plan.tableName);
            if (liveToken == null || !liveToken.equals(tableToken)) {
                throw TableReferenceOutOfDateException.of(plan.tableName);
            }

            final TableWriter writer;
            try {
                writer = engine.getWriter(tableToken, "direct parquet snapshot");
            } catch (EntryUnavailableException e) {
                return false;
            }

            final CairoConfiguration configuration = engine.getConfiguration();
            final FilesFacade ff = configuration.getFilesFacade();
            final int colCount = plan.targetColTypes.size();

            final long summariesBytes = (long) partCount * 4L * Long.BYTES;
            final long targetsBytes = (long) partCount * PARTITION_ENCODE_TARGET_BYTES;
            final long resultsBytes = (long) partCount * PARTITION_ENCODE_RESULT_BYTES;
            long summariesAddr = 0;
            long targetsAddr = 0;
            long resultsAddr = 0;
            long symDescsAddr = 0;
            long symDescsBytes = 0;
            int symColCount = 0;
            final int flushMode;

            final LongList openedMetaFds = new LongList(partCount);
            final ObjList<DirectUtf8Sink> pathSinks = new ObjList<>(partCount);
            final ObjList<DirectIntList> symRemapLists = new ObjList<>();
            final LongList projectedBufAddrs = new LongList();
            final LongList projectedBufSizes = new LongList();

            boolean isStagedSuccess = false;
            try {
                try {
                    final long writerMetaVersion = writer.getMetadataVersion();
                    if (writerMetaVersion != plan.metadataVersion
                            || !Chars.equals(writer.getTableToken().getTableName(), plan.tableName)
                            || engine.getTableSequencerAPI().getStructureVersion(tableToken) != plan.metadataVersion) {
                        throw TableReferenceOutOfDateException.of(plan.tableName);
                    }
                    if (!writer.isEligibleForDirectParquetCommit()) {
                        return false;
                    }

                    // Re-check every buffered partition against the writer's floored committed partitions in O(P log K).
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

                    snapshotSeqTxn = writer.getSeqTxn();
                    snapshotTxn = writer.getTxn();
                    snapshotMetadataVersion = writerMetaVersion;
                    flushMode = writer.getFlushCommitMode();

                    for (int c = 0; c < colCount; c++) {
                        if (ColumnType.isSymbol(plan.targetColTypes.getQuick(c))) {
                            symColCount++;
                        }
                    }

                    // Build self-owned read-only projected symbol tables so TableWriter is neither
                    // mutated nor held across parallel Parquet encoding.
                    if (symColCount > 0) {
                        symDescsBytes = (long) symColCount * SYMBOL_ENCODE_DESC_BYTES;
                        symDescsAddr = Unsafe.malloc(symDescsBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                        int symSlot = 0;
                        for (int c = 0; c < colCount; c++) {
                            if (!ColumnType.isSymbol(plan.targetColTypes.getQuick(c))) {
                                continue;
                            }
                            final MapWriter mapWriter = writer.getSymbolMapWriter(c);
                            final int existingCount = mapWriter.getSymbolCount();
                            expectedSymbolCounts.setQuick(c, existingCount);

                            final ObjList<String> localVals = localSymValues.getQuick(c);
                            final ObjList<String> added = new ObjList<>();
                            newSymbolsToAdd.setQuick(c, added);

                            long remapPtr = 0;
                            long remapLen = 0;
                            if (localVals != null && localVals.size() > 0) {
                                final DirectIntList remap = new DirectIntList(localVals.size(), MemoryTag.NATIVE_PARQUET_EXPORTER);
                                symRemapLists.add(remap);
                                for (int i = 0, n = localVals.size(); i < n; i++) {
                                    final String sym = localVals.getQuick(i);
                                    final int existingKey = existingCount > 0 ? mapWriter.lookup(sym) : SymbolTable.VALUE_NOT_FOUND;
                                    if (existingKey >= 0) {
                                        remap.add(existingKey);
                                    } else {
                                        remap.add(existingCount + added.size());
                                        added.add(sym);
                                    }
                                }
                                remapPtr = remap.getAddress();
                                remapLen = remap.size();
                            }

                            final int projectedCount = existingCount + added.size();
                            final long projectedValsPtr;
                            final long projectedValsSize;
                            final long projectedOffsPtr;
                            if (projectedCount > 0) {
                                long existingValsBytes = 0;
                                long existingValsSrcAddr = 0;
                                long existingOffsSrcAddr = 0;
                                if (existingCount > 0) {
                                    final MemoryR offsetsMem = mapWriter.getSymbolOffsetsMemory();
                                    final MemoryR valuesMem = mapWriter.getSymbolValuesMemory();
                                    existingValsBytes = offsetsMem.getLong(SymbolMapWriter.keyToOffset(existingCount));
                                    existingValsSrcAddr = existingValsBytes > 0 ? valuesMem.addressOf(0) : 0;
                                    existingOffsSrcAddr = offsetsMem.addressOf(SymbolMapWriter.HEADER_SIZE);
                                }
                                long addedValsBytes = 0;
                                for (int i = 0, n = added.size(); i < n; i++) {
                                    addedValsBytes += Integer.BYTES + ((long) added.getQuick(i).length() << 1);
                                }
                                projectedValsSize = existingValsBytes + addedValsBytes;
                                final long offsBytes = (long) projectedCount << 3;
                                projectedOffsPtr = Unsafe.malloc(offsBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                                projectedBufAddrs.add(projectedOffsPtr);
                                projectedBufSizes.add(offsBytes);
                                if (projectedValsSize > 0) {
                                    projectedValsPtr = Unsafe.malloc(projectedValsSize, MemoryTag.NATIVE_PARQUET_EXPORTER);
                                    projectedBufAddrs.add(projectedValsPtr);
                                    projectedBufSizes.add(projectedValsSize);
                                } else {
                                    projectedValsPtr = 0;
                                }

                                if (existingCount > 0) {
                                    Unsafe.getUnsafe().copyMemory(existingOffsSrcAddr, projectedOffsPtr, (long) existingCount << 3);
                                    if (existingValsBytes > 0) {
                                        Unsafe.getUnsafe().copyMemory(existingValsSrcAddr, projectedValsPtr, existingValsBytes);
                                    }
                                }
                                long curValOff = existingValsBytes;
                                for (int i = 0, n = added.size(); i < n; i++) {
                                    final String sym = added.getQuick(i);
                                    Unsafe.putLong(projectedOffsPtr + ((long) (existingCount + i) << 3), curValOff);
                                    final int len = sym.length();
                                    Unsafe.putInt(projectedValsPtr + curValOff, len);
                                    curValOff += Integer.BYTES;
                                    for (int ch = 0; ch < len; ch++) {
                                        Unsafe.putChar(projectedValsPtr + curValOff, sym.charAt(ch));
                                        curValOff += Character.BYTES;
                                    }
                                }
                            } else {
                                projectedValsPtr = 0;
                                projectedValsSize = 0;
                                projectedOffsPtr = 0;
                            }

                            final boolean isNotNull = !mapWriter.getNullFlag() && !symbolNullFlags.get(c);
                            final long base = symDescsAddr + (long) symSlot * SYMBOL_ENCODE_DESC_BYTES;
                            Unsafe.putInt(base, c);
                            Unsafe.putInt(base + 4, isNotNull ? 1 : 0);
                            Unsafe.putLong(base + 8, projectedValsPtr);
                            Unsafe.putLong(base + 16, projectedValsSize);
                            Unsafe.putLong(base + 24, projectedOffsPtr);
                            Unsafe.putLong(base + 32, projectedCount);
                            Unsafe.putLong(base + 40, remapPtr);
                            Unsafe.putLong(base + 48, remapLen);
                            symSlot++;
                        }
                    }
                } finally {
                    // Release TableWriter BEFORE parallel sorting & Parquet encoding!
                    writer.close();
                }

                if (engine.isTableDropped(tableToken)) {
                    throw TableReferenceOutOfDateException.of(plan.tableName);
                }

                // Create collision-resistant staging root under table directory via mkdir (never reusing a crashed dir).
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
                final int stagingLen = stagedRoot.size();

                targetsAddr = Unsafe.malloc(targetsBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                resultsAddr = Unsafe.malloc(resultsBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                final Path partPath = new Path();
                try {
                    for (int p = 0; p < partCount; p++) {
                        partPath.of(stagedRoot).trimTo(stagingLen).concat("p").put(p);
                        if (ff.mkdir(partPath.$(), configuration.getMkDirMode()) != 0) {
                            throw CairoException.critical(ff.errno())
                                    .put("could not create staged partition directory [path=").put(partPath).put(']');
                        }
                        final int partDirLen = partPath.size();
                        partPath.concat(TableUtils.PARQUET_METADATA_FILE_NAME);
                        final long metaFd = TableUtils.openRWFresh(ff, partPath.$(), LOG, configuration.getWriterFileOpenOpts());
                        openedMetaFds.add(metaFd);

                        partPath.trimTo(partDirLen).concat(TableUtils.PARQUET_PARTITION_NAME);
                        final DirectUtf8Sink dstSink = new DirectUtf8Sink(partPath.size(), true, MemoryTag.NATIVE_PARQUET_EXPORTER);
                        pathSinks.add(dstSink);
                        dstSink.put(partPath);

                        final long base = targetsAddr + (long) p * PARTITION_ENCODE_TARGET_BYTES;
                        Unsafe.putInt(base, p);
                        Unsafe.putInt(base + 4, Files.toOsFd(metaFd));
                        Unsafe.putLong(base + 8, dstSink.ptr());
                        Unsafe.putInt(base + 16, dstSink.size());
                        Unsafe.putInt(base + 20, 0);
                    }
                } finally {
                    partPath.close();
                }

                breaker.statefulThrowExceptionIfTrippedOrYield();

                final long compressionCodec = ParquetCompression.packCompressionCodecLevel(
                        configuration.getPartitionEncoderParquetCompressionCodec(),
                        configuration.getPartitionEncoderParquetCompressionLevel()
                );
                final SqlExecutionCircuitBreaker encodeBreaker =
                        breaker == SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER ? null : breaker;
                final boolean isCompleted = nativeEncodeAll(
                        sinkPtr,
                        targetsAddr,
                        partCount,
                        symDescsAddr,
                        symColCount,
                        compressionCodec,
                        configuration.isPartitionEncoderParquetStatisticsEnabled(),
                        configuration.isPartitionEncoderParquetRawArrayEncoding(),
                        configuration.getPartitionEncoderParquetRowGroupSize(),
                        configuration.getPartitionEncoderParquetDataPageSize(),
                        configuration.getPartitionEncoderParquetVersion(),
                        configuration.getPartitionEncoderParquetBloomFilterFpp(),
                        configuration.getPartitionEncoderParquetMinCompressionRatio(),
                        snapshotSeqTxn,
                        encodeBreaker,
                        resultsAddr
                );
                if (!isCompleted) {
                    breaker.statefulThrowExceptionIfTripped();
                    throw CairoException.nonCritical().setInterruption(true).put("direct parquet encode cancelled");
                }

                // Close all _pm file descriptors before fsync / atomic move.
                for (int i = 0, n = openedMetaFds.size(); i < n; i++) {
                    final long fd = openedMetaFds.getQuick(i);
                    if (fd != -1) {
                        ff.close(fd);
                        openedMetaFds.setQuick(i, -1);
                    }
                }

                // Under power-loss durable modes, fsync data.parquet before _pm OUTSIDE locks.
                if (CommitMode.isPowerLossDurable(flushMode)) {
                    final Path syncPath = new Path();
                    try {
                        for (int p = 0; p < partCount; p++) {
                            syncPath.of(stagedRoot).trimTo(stagingLen).concat("p").put(p);
                            final int partSyncLen = syncPath.size();
                            TableUtils.fsyncFileDurable(ff, syncPath.concat(TableUtils.PARQUET_PARTITION_NAME).$());
                            syncPath.trimTo(partSyncLen);
                            TableUtils.fsyncFileDurable(ff, syncPath.concat(TableUtils.PARQUET_METADATA_FILE_NAME).$());
                        }
                    } finally {
                        syncPath.close();
                    }
                    isStagingFilesSynced = true;
                } else {
                    isStagingFilesSynced = false;
                }

                stagedPartitionMeta.clear();
                for (int p = 0; p < partCount; p++) {
                    final long base = resultsAddr + (long) p * PARTITION_ENCODE_RESULT_BYTES;
                    stagedPartitionMeta.add(Unsafe.getLong(base));      // partition_ts
                    stagedPartitionMeta.add(Unsafe.getLong(base + 8));  // row_count
                    stagedPartitionMeta.add(Unsafe.getLong(base + 16)); // min_ts
                    stagedPartitionMeta.add(Unsafe.getLong(base + 24)); // max_ts
                    stagedPartitionMeta.add(Unsafe.getLong(base + 32)); // parquet_file_size
                }

                stagedRoot.trimTo(stagingLen);
                isParquetStaged = true;
                isStagedSuccess = true;

                final Runnable hook = afterStageBeforePublishHook;
                if (hook != null) {
                    hook.run();
                }
                return true;
            } finally {
                for (int i = 0, n = openedMetaFds.size(); i < n; i++) {
                    final long fd = openedMetaFds.getQuick(i);
                    if (fd != -1) {
                        ff.close(fd);
                    }
                }
                for (int i = 0, n = pathSinks.size(); i < n; i++) {
                    Misc.free(pathSinks.getQuick(i));
                }
                for (int i = 0, n = symRemapLists.size(); i < n; i++) {
                    Misc.free(symRemapLists.getQuick(i));
                }
                for (int i = 0, n = projectedBufAddrs.size(); i < n; i++) {
                    Unsafe.free(projectedBufAddrs.getQuick(i), projectedBufSizes.getQuick(i), MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                if (summariesAddr != 0) {
                    Unsafe.free(summariesAddr, summariesBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                if (targetsAddr != 0) {
                    Unsafe.free(targetsAddr, targetsBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                if (resultsAddr != 0) {
                    Unsafe.free(resultsAddr, resultsBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                if (symDescsAddr != 0) {
                    Unsafe.free(symDescsAddr, symDescsBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                if (!isStagedSuccess) {
                    cleanupStagingDir();
                }
            }
        }

        /**
         * Drains all buffered partitions from Rust into {@code writer} row by row so no data is
         * lost when falling back to {@code WalWriter}.
         */
        long drainToWriter(TableWriterAPI writer, long commitInterval, long o3MaxLag) {
            if (sinkPtr == 0) {
                return 0;
            }
            final int partCount = nativeGetPartitionCount(sinkPtr);
            if (partCount <= 0) {
                return 0;
            }
            final int colCount = plan.targetColTypes.size();
            final long effectiveCommitInterval = commitInterval > 0 ? commitInterval : Long.MAX_VALUE;
            final SqlExecutionCircuitBreaker breaker = context.getCircuitBreaker();
            final long summariesBytes = (long) partCount * 4L * Long.BYTES;
            final long bufInfoBytes = 4L * Long.BYTES;
            long summariesAddr = 0;
            long bufInfoAddr = 0;
            final LongList colDataPtrs = new LongList(colCount);
            final LongList colDataLens = new LongList(colCount);
            final LongList colAuxPtrs = new LongList(colCount);
            final LongList colAuxLens = new LongList(colCount);
            final Utf8SplitString varcharView = new Utf8SplitString();
            final DirectString strView = new DirectString();
            long totalDrained = 0;
            long commitTarget = effectiveCommitInterval;

            try {
                summariesAddr = Unsafe.malloc(summariesBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                bufInfoAddr = Unsafe.malloc(bufInfoBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                nativeGetPartitionSummaries(sinkPtr, summariesAddr, partCount);

                for (int p = 0; p < partCount; p++) {
                    final long partRows = Unsafe.getLong(summariesAddr + ((long) p * 4L + 1L) * Long.BYTES);
                    if (partRows <= 0) {
                        continue;
                    }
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
                    for (long r = 0; r < partRows; r++) {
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
                return totalDrained;
            } finally {
                if (summariesAddr != 0) {
                    Unsafe.free(summariesAddr, summariesBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
                if (bufInfoAddr != 0) {
                    Unsafe.free(bufInfoAddr, bufInfoBytes, MemoryTag.NATIVE_PARQUET_EXPORTER);
                }
            }
        }

        int ingestAllBatches(
                ResultBatch batch,
                CopyDataProgressReporter reporter,
                int reportFrequency
        ) {
            final SqlExecutionCircuitBreaker breaker = context.getCircuitBreaker();
            final int targetColCount = plan.targetColTypes.size();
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

                final int status = nativeAppendBatch(sinkPtr, descBufAddr, targetColCount, rows);
                if (status != APPEND_OK) {
                    return status;
                }
                batch.skip(rows);
                totalRows += rows;
                if (reportFrequency > 0 && (totalRows % reportFrequency) < rows) {
                    reporter.onProgress(CopyDataProgressReporter.Stage.Inserting, totalRows);
                }
            }
            return APPEND_OK;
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
                    final int localKey = Unsafe.getInt(dataPtr + (r << 2));
                    row.putSym(dstCol, localKey < 0 || localSymbols == null ? null : localSymbols.getQuick(localKey));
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
