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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.StringTypeDriver;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.vm.api.MemoryMA;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.CopyDataProgressReporter;
import io.questdb.griffin.RecordToRowCopier;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.DirectString;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.locks.Lock;
import java.util.function.ToLongFunction;

/**
 * Columnar bulk writer for {@code CREATE TABLE AS SELECT} and {@code INSERT INTO ... SELECT}
 * consuming {@link ResultBatch} batches directly into {@link TableWriter} (non-WAL) or
 * {@link WalWriter} (WAL).
 * <p>
 * Copies dense fixed-width columns with single {@code putBlockOfBytes} calls, dense VARCHAR
 * columns with bulk data copy plus {@code Vect.shiftCopyVarcharColumnAux}, and SYMBOL columns
 * with per-dictionary integer key remapping. Falls back cleanly row by row on O3 rows (non-WAL),
 * invalid timestamps, type conversions, row errors, or unsupported column types/layouts.
 */
public final class ColumnarTableSink {
    private static final int MAX_SYMBOL_REMAP_SIZE = 65_536;
    private static final int UNMAPPED_SYMBOL = -2;

    private ColumnarTableSink() {
    }

    /**
     * Copies all rows from {@code batch} into {@code writer}, using columnar bulk appends when
     * eligible and falling back cleanly to row-by-row {@code copier} otherwise.
     * Returns {@code -1} if the schema or writer is ineligible for columnar copying so the caller
     * runs its standard row loop.
     */
    public static long tryCopy(
            SqlExecutionContext context,
            TableWriterAPI writer,
            RecordMetadata sourceMetadata,
            @Nullable IntList sourceToTarget,
            ResultBatch batch,
            long cursorSize,
            Record record,
            RecordToRowCopier copier,
            @Nullable ToLongFunction<Record> timestampFn,
            int sourceTimestampIndex,
            @Nullable CommonUtils.TimestampUnitConverter timestampConverter,
            long commitInterval,
            long o3MaxLag,
            CopyDataProgressReporter reporter,
            int reportFrequency
    ) {
        return tryCopy0(
                context,
                writer,
                sourceMetadata,
                sourceToTarget,
                batch,
                cursorSize,
                record,
                copier,
                timestampFn,
                sourceTimestampIndex,
                timestampConverter,
                commitInterval,
                o3MaxLag,
                reporter,
                reportFrequency,
                0L,
                true
        );
    }

    /**
     * Continues copying remaining rows from {@code batch} after an earlier stage already emitted
     * {@link CopyDataProgressReporter.Stage#Start} and reported {@code initialProgressCount} rows.
     * Emits strictly monotonic {@link CopyDataProgressReporter.Stage#Inserting} callbacks and leaves
     * {@link CopyDataProgressReporter.Stage#Finish} to the caller.
     */
    static long tryCopyContinuation(
            SqlExecutionContext context,
            TableWriterAPI writer,
            RecordMetadata sourceMetadata,
            @Nullable IntList sourceToTarget,
            ResultBatch batch,
            long cursorSize,
            Record record,
            RecordToRowCopier copier,
            @Nullable ToLongFunction<Record> timestampFn,
            int sourceTimestampIndex,
            @Nullable CommonUtils.TimestampUnitConverter timestampConverter,
            long commitInterval,
            long o3MaxLag,
            CopyDataProgressReporter reporter,
            int reportFrequency,
            long initialProgressCount
    ) {
        return tryCopy0(
                context,
                writer,
                sourceMetadata,
                sourceToTarget,
                batch,
                cursorSize,
                record,
                copier,
                timestampFn,
                sourceTimestampIndex,
                timestampConverter,
                commitInterval,
                o3MaxLag,
                reporter,
                reportFrequency,
                initialProgressCount,
                false
        );
    }

    private static long tryCopy0(
            SqlExecutionContext context,
            TableWriterAPI writer,
            RecordMetadata sourceMetadata,
            @Nullable IntList sourceToTarget,
            ResultBatch batch,
            long cursorSize,
            Record record,
            RecordToRowCopier copier,
            @Nullable ToLongFunction<Record> timestampFn,
            int sourceTimestampIndex,
            @Nullable CommonUtils.TimestampUnitConverter timestampConverter,
            long commitInterval,
            long o3MaxLag,
            CopyDataProgressReporter reporter,
            int reportFrequency,
            long initialProgressCount,
            boolean isEmitStartFinish
    ) {
        final TableWriter tableWriter = writer instanceof TableWriter tw ? tw : null;
        final WalWriter walWriter = writer instanceof WalWriter ww ? ww : null;
        if (tableWriter == null && walWriter == null) {
            return -1;
        }

        final RecordMetadata writerMetadata = writer.getMetadata();
        final int writerColCount = writerMetadata.getColumnCount();
        final int sourceColCount = sourceMetadata.getColumnCount();
        final int writerTsIndex = writerMetadata.getTimestampIndex();
        final boolean isNanoTs = writerTsIndex >= 0 && ColumnType.isTimestampNano(writerMetadata.getColumnType(writerTsIndex));

        if (writerTsIndex >= 0 && (sourceTimestampIndex < 0 || sourceTimestampIndex >= sourceColCount || timestampFn == null)) {
            return -1;
        }
        if (writerTsIndex < 0 && timestampFn != null) {
            return -1;
        }

        // Build validated source -> target column plan; bail out cleanly on deleted columns,
        // duplicate targets, type casts, or unsupported column types.
        final IntList planSrcCols = new IntList(writerColCount);
        final IntList planDstCols = new IntList(writerColCount);
        final IntList planColTypes = new IntList(writerColCount);
        final IntList omittedDstCols = new IntList();
        final boolean[] isTargetMapped = new boolean[writerColCount];

        for (int i = 0; i < writerColCount; i++) {
            if (writerMetadata.getColumnType(i) <= 0) {
                return -1;
            }
        }

        final int mappedCount = sourceToTarget != null ? sourceToTarget.size() : writerColCount;
        if (mappedCount > sourceColCount) {
            return -1;
        }
        for (int srcCol = 0; srcCol < mappedCount; srcCol++) {
            final int dstCol = sourceToTarget != null ? sourceToTarget.getQuick(srcCol) : srcCol;
            if (dstCol < 0 || dstCol >= writerColCount || isTargetMapped[dstCol]) {
                return -1;
            }
            isTargetMapped[dstCol] = true;

            final int srcType = sourceMetadata.getColumnType(srcCol);
            final int dstType = writerMetadata.getColumnType(dstCol);
            if (dstCol == writerTsIndex) {
                if (srcCol != sourceTimestampIndex || !ColumnType.isTimestamp(srcType)) {
                    return -1;
                }
                if (srcType != dstType && timestampConverter == null) {
                    return -1;
                }
                continue;
            }
            if (srcType != dstType || !isSupportedColumnType(dstType)) {
                return -1;
            }
            planSrcCols.add(srcCol);
            planDstCols.add(dstCol);
            planColTypes.add(dstType);
        }

        if (writerTsIndex >= 0 && !isTargetMapped[writerTsIndex]) {
            return -1;
        }
        for (int dstCol = 0; dstCol < writerColCount; dstCol++) {
            if (!isTargetMapped[dstCol]) {
                omittedDstCols.add(dstCol);
            }
        }

        final int copyColCount = planSrcCols.size();
        final ObjList<IntList> symRemaps = new ObjList<>(copyColCount);
        final ObjList<SymbolTable> symLastTables = new ObjList<>(copyColCount);
        final LongList symLastGens = new LongList(copyColCount);
        for (int i = 0; i < copyColCount; i++) {
            final boolean isSym = ColumnType.isSymbol(planColTypes.getQuick(i));
            symRemaps.add(isSym ? new IntList() : null);
            symLastTables.add(null);
            symLastGens.add(StaticSymbolTable.NO_SYMBOL_TABLE_GENERATION);
        }

        final Utf8SplitString varcharView = new Utf8SplitString();
        final DirectString strView = new DirectString();
        final SqlExecutionCircuitBreaker breaker = context.getCircuitBreaker();
        long count = 0;
        long commitTarget = commitInterval;
        int lastWalSegmentId = walWriter != null ? walWriter.getColumnarSegmentId() : -1;

        if (isEmitStartFinish && reporter != CopyDataProgressReporter.NOOP) {
            reporter.onProgress(CopyDataProgressReporter.Stage.Start, cursorSize);
        }

        while (batch.ensureRows()) {
            breaker.statefulThrowExceptionIfTrippedOrYield();

            final BatchView eligibleView;
            if (batch.canReadByColumn()) {
                final BatchView view = batch.currentBatch();
                eligibleView = isBatchLayoutEligible(view, planSrcCols, planColTypes, sourceTimestampIndex) ? view : null;
            } else {
                eligibleView = null;
            }

            while (batch.remaining() > 0) {
                final int maxChunk = computeMaxChunk(batch.remaining(), count, commitTarget, reportFrequency);
                int written = 0;

                if (eligibleView != null) {
                    final int rowOffset = batch.currentRowIndex();
                    if (tableWriter != null && tableWriter.isColumnarAppendSupported()) {
                        written = appendTableWriterRun(
                                tableWriter,
                                eligibleView,
                                rowOffset,
                                maxChunk,
                                planSrcCols,
                                planDstCols,
                                planColTypes,
                                omittedDstCols,
                                sourceTimestampIndex,
                                writerTsIndex,
                                isNanoTs,
                                timestampConverter,
                                symRemaps,
                                symLastTables,
                                symLastGens,
                                varcharView,
                                strView
                        );
                    } else if (walWriter != null && walWriter.isColumnarAppendSupported()) {
                        final int currentSegmentId = walWriter.getColumnarSegmentId();
                        if (currentSegmentId != lastWalSegmentId) {
                            clearSymbolRemaps(symRemaps, symLastTables, symLastGens);
                            lastWalSegmentId = currentSegmentId;
                        }
                        written = appendWalWriterRun(
                                walWriter,
                                eligibleView,
                                rowOffset,
                                maxChunk,
                                planSrcCols,
                                planDstCols,
                                planColTypes,
                                sourceTimestampIndex,
                                writerTsIndex,
                                isNanoTs,
                                timestampConverter,
                                symRemaps,
                                symLastTables,
                                symLastGens,
                                varcharView,
                                strView
                        );
                        final int afterSegmentId = walWriter.getColumnarSegmentId();
                        if (afterSegmentId != lastWalSegmentId) {
                            clearSymbolRemaps(symRemaps, symLastTables, symLastGens);
                            lastWalSegmentId = afterSegmentId;
                        }
                    }
                }

                if (written > 0) {
                    batch.skip(written);
                    count += written;
                    if (count == commitTarget) {
                        commitIntermediateFenced(context, writer, o3MaxLag);
                        commitTarget += commitInterval;
                        if (walWriter != null) {
                            clearSymbolRemaps(symRemaps, symLastTables, symLastGens);
                            lastWalSegmentId = walWriter.getColumnarSegmentId();
                        }
                        breaker.statefulThrowExceptionIfTrippedOrYield();
                    }
                    if (reportFrequency > 0 && (initialProgressCount + count) % reportFrequency == 0) {
                        reporter.onProgress(CopyDataProgressReporter.Stage.Inserting, initialProgressCount + count);
                    }
                } else {
                    // Fall back cleanly for 1 row (O3, invalid timestamp, read-only partition, or ineligible batch).
                    batch.nextRow();
                    final TableWriter.Row row = timestampFn == null ? writer.newRow() : writer.newRow(timestampFn.applyAsLong(record));
                    copier.copy(context, record, row);
                    row.append();
                    if (++count == commitTarget) {
                        commitIntermediateFenced(context, writer, o3MaxLag);
                        commitTarget += commitInterval;
                        if (walWriter != null) {
                            clearSymbolRemaps(symRemaps, symLastTables, symLastGens);
                            lastWalSegmentId = walWriter.getColumnarSegmentId();
                        }
                        breaker.statefulThrowExceptionIfTrippedOrYield();
                    }
                    if (reportFrequency > 0 && (initialProgressCount + count) % reportFrequency == 0) {
                        reporter.onProgress(CopyDataProgressReporter.Stage.Inserting, initialProgressCount + count);
                    }
                }
            }
        }

        if (isEmitStartFinish) {
            reporter.onProgress(CopyDataProgressReporter.Stage.Finish, count);
        }
        return count;
    }

    private static void commitIntermediateFenced(SqlExecutionContext context, TableWriterAPI writer, long o3MaxLag) {
        final CairoEngine engine = context.getCairoEngine();
        if (engine == null) {
            writer.ic(o3MaxLag);
            return;
        }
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

    private static int appendTableWriterRun(
            TableWriter writer,
            BatchView view,
            int rowOffset,
            int maxRows,
            IntList planSrcCols,
            IntList planDstCols,
            IntList planColTypes,
            IntList omittedDstCols,
            int sourceTsIndex,
            int writerTsIndex,
            boolean isNanoTs,
            @Nullable CommonUtils.TimestampUnitConverter tsConverter,
            ObjList<IntList> symRemaps,
            ObjList<SymbolTable> symLastTables,
            LongList symLastGens,
            Utf8SplitString varcharView,
            DirectString strView
    ) {
        final int runLen;
        final long runMaxTs;

        if (writer.isColumnarTimestamped()) {
            final ColumnView tsCol = view.getColumn(sourceTsIndex);
            final long firstTs = readTimestamp(tsCol, rowOffset, tsConverter);
            if (!isValidTimestamp(firstTs, isNanoTs)) {
                return 0;
            }
            long curMaxTs = writer.getColumnarMaxTimestamp();
            if (firstTs < curMaxTs) {
                return 0;
            }

            long partHi;
            if (!writer.isColumnarPartitionOpen() || firstTs > writer.getColumnarPartitionHi()) {
                partHi = writer.openOrSwitchColumnarPartition(firstTs);
                if (partHi == Long.MIN_VALUE) {
                    return 0;
                }
            } else {
                partHi = writer.getColumnarPartitionHi();
            }

            // Scan maximal contiguous in-order run within the active partition.
            int len = 1;
            long prevTs = firstTs;
            if (tsConverter == null && tsCol.isIdentity() && tsCol.getIdentityStep() == 1) {
                final long baseAddr = tsCol.getDataAddress() + (((long) tsCol.getIdentityStart() + rowOffset) << 3);
                for (; len < maxRows; len++) {
                    final long ts = Unsafe.getLong(baseAddr + ((long) len << 3));
                    if (!isValidTimestamp(ts, isNanoTs) || ts < prevTs || ts > partHi) {
                        break;
                    }
                    prevTs = ts;
                }
            } else {
                for (; len < maxRows; len++) {
                    final long ts = readTimestamp(tsCol, rowOffset + len, tsConverter);
                    if (!isValidTimestamp(ts, isNanoTs) || ts < prevTs || ts > partHi) {
                        break;
                    }
                    prevTs = ts;
                }
            }
            runLen = len;
            runMaxTs = prevTs;
        } else {
            runLen = maxRows;
            runMaxTs = 0L;
        }

        final long savedTransientRowCount = writer.beginColumnarAppend();
        try {
            if (writer.isColumnarTimestamped()) {
                writeTableTimestampColumn(writer.getColumnarPrimary(writerTsIndex), view.getColumn(sourceTsIndex), rowOffset, runLen, tsConverter);
            }
            for (int i = 0, n = planSrcCols.size(); i < n; i++) {
                final int srcCol = planSrcCols.getQuick(i);
                final int dstCol = planDstCols.getQuick(i);
                final int colType = planColTypes.getQuick(i);
                final ColumnView col = view.getColumn(srcCol);
                if (col.getLayout() == ColumnView.LAYOUT_ABSENT) {
                    writer.appendColumnarNulls(dstCol, runLen);
                } else if (ColumnType.isSymbol(colType)) {
                    writeTableSymbolColumn(
                            writer,
                            dstCol,
                            col,
                            rowOffset,
                            runLen,
                            symRemaps.getQuick(i),
                            symLastTables,
                            symLastGens,
                            i
                    );
                } else if (ColumnType.isVarchar(colType)) {
                    writeVarcharColumn(writer.getColumnarSecondary(dstCol), writer.getColumnarPrimary(dstCol), col, rowOffset, runLen, varcharView);
                } else if (ColumnType.isString(colType)) {
                    writeStringColumn(writer.getColumnarSecondary(dstCol), writer.getColumnarPrimary(dstCol), col, rowOffset, runLen, strView);
                } else {
                    writeFixedColumn(writer.getColumnarPrimary(dstCol), col, rowOffset, runLen, ColumnType.pow2SizeOf(colType));
                }
            }
            for (int i = 0, n = omittedDstCols.size(); i < n; i++) {
                writer.appendColumnarNulls(omittedDstCols.getQuick(i), runLen);
            }
            writer.commitColumnarAppend(runLen, runMaxTs);
            return runLen;
        } catch (Throwable failure) {
            writer.cancelColumnarAppend(savedTransientRowCount);
            writer.handleColumnarFailure(failure);
            throw failure;
        }
    }

    private static int appendWalWriterRun(
            WalWriter writer,
            BatchView view,
            int rowOffset,
            int maxRows,
            IntList planSrcCols,
            IntList planDstCols,
            IntList planColTypes,
            int sourceTsIndex,
            int writerTsIndex,
            boolean isNanoTs,
            @Nullable CommonUtils.TimestampUnitConverter tsConverter,
            ObjList<IntList> symRemaps,
            ObjList<SymbolTable> symLastTables,
            LongList symLastGens,
            Utf8SplitString varcharView,
            DirectString strView
    ) {
        final ColumnView tsCol = writerTsIndex >= 0 ? view.getColumn(sourceTsIndex) : null;
        int runLen = maxRows;
        long minTs = Long.MAX_VALUE;
        long maxTs = -1L;
        boolean isOutOfOrder = false;

        if (tsCol != null) {
            long prevTs = Long.MIN_VALUE;
            int valid = 0;
            if (tsConverter == null && tsCol.isIdentity() && tsCol.getIdentityStep() == 1) {
                final long baseAddr = tsCol.getDataAddress() + (((long) tsCol.getIdentityStart() + rowOffset) << 3);
                for (; valid < maxRows; valid++) {
                    final long ts = Unsafe.getLong(baseAddr + ((long) valid << 3));
                    if (!isValidTimestamp(ts, isNanoTs)) {
                        break;
                    }
                    if (ts < minTs) {
                        minTs = ts;
                    }
                    if (ts > maxTs) {
                        maxTs = ts;
                    }
                    if (ts < prevTs) {
                        isOutOfOrder = true;
                    }
                    prevTs = ts;
                }
            } else {
                for (; valid < maxRows; valid++) {
                    final long ts = readTimestamp(tsCol, rowOffset + valid, tsConverter);
                    if (!isValidTimestamp(ts, isNanoTs)) {
                        break;
                    }
                    if (ts < minTs) {
                        minTs = ts;
                    }
                    if (ts > maxTs) {
                        maxTs = ts;
                    }
                    if (ts < prevTs) {
                        isOutOfOrder = true;
                    }
                    prevTs = ts;
                }
            }
            if (valid == 0) {
                return 0;
            }
            runLen = valid;
        }

        final long startRowId = writer.beginBatchColumnarWrite();
        final long lastWrittenRow = startRowId + runLen - 1;
        try {
            if (tsCol != null) {
                writeWalTimestampColumn(writer.getColumnarDataColumn(writerTsIndex), tsCol, rowOffset, runLen, startRowId, tsConverter);
                writer.setRowValueNotNullColumnar(writerTsIndex, lastWrittenRow);
            }
            for (int i = 0, n = planSrcCols.size(); i < n; i++) {
                final int srcCol = planSrcCols.getQuick(i);
                final int dstCol = planDstCols.getQuick(i);
                final int colType = planColTypes.getQuick(i);
                final ColumnView col = view.getColumn(srcCol);
                if (col.getLayout() == ColumnView.LAYOUT_ABSENT) {
                    // WalWriter.finishBatchColumnarWrite NULL-fills unwritten columns automatically.
                    continue;
                }
                if (ColumnType.isSymbol(colType)) {
                    writeWalSymbolColumn(
                            writer,
                            dstCol,
                            col,
                            rowOffset,
                            runLen,
                            symRemaps.getQuick(i),
                            symLastTables,
                            symLastGens,
                            i
                    );
                } else if (ColumnType.isVarchar(colType)) {
                    writeVarcharColumn(writer.getColumnarAuxColumn(dstCol), writer.getColumnarDataColumn(dstCol), col, rowOffset, runLen, varcharView);
                } else if (ColumnType.isString(colType)) {
                    writeStringColumn(writer.getColumnarAuxColumn(dstCol), writer.getColumnarDataColumn(dstCol), col, rowOffset, runLen, strView);
                } else {
                    writeFixedColumn(writer.getColumnarDataColumn(dstCol), col, rowOffset, runLen, ColumnType.pow2SizeOf(colType));
                }
                writer.setRowValueNotNullColumnar(dstCol, lastWrittenRow);
            }
            writer.finishBatchColumnarWrite(runLen, minTs, maxTs, isOutOfOrder);
            return runLen;
        } catch (Throwable failure) {
            writer.cancelBatchColumnarWrite(startRowId);
            throw failure;
        }
    }

    private static void clearSymbolRemaps(
            ObjList<IntList> symRemaps,
            ObjList<SymbolTable> symLastTables,
            LongList symLastGens
    ) {
        for (int i = 0, n = symRemaps.size(); i < n; i++) {
            final IntList remap = symRemaps.getQuick(i);
            if (remap != null) {
                remap.clear();
            }
            symLastTables.setQuick(i, null);
            symLastGens.setQuick(i, StaticSymbolTable.NO_SYMBOL_TABLE_GENERATION);
        }
    }

    private static int computeMaxChunk(int remaining, long count, long commitTarget, int reportFrequency) {
        long limit = remaining;
        if (commitTarget > count) {
            limit = Math.min(limit, commitTarget - count);
        }
        if (reportFrequency > 0) {
            final long toReport = reportFrequency - (count % reportFrequency);
            limit = Math.min(limit, toReport);
        }
        return (int) Math.max(1, limit);
    }

    private static boolean isBatchLayoutEligible(
            BatchView view,
            IntList planSrcCols,
            IntList planColTypes,
            int sourceTsIndex
    ) {
        if (sourceTsIndex >= 0) {
            final ColumnView tsCol = view.getColumn(sourceTsIndex);
            if (tsCol.getLayout() != ColumnView.LAYOUT_FIXED || tsCol.getDataAddress() == 0) {
                return false;
            }
        }
        for (int i = 0, n = planSrcCols.size(); i < n; i++) {
            final ColumnView col = view.getColumn(planSrcCols.getQuick(i));
            final int layout = col.getLayout();
            if (layout == ColumnView.LAYOUT_ABSENT) {
                continue;
            }
            final int colType = planColTypes.getQuick(i);
            if (ColumnType.isSymbol(colType)) {
                if (layout != ColumnView.LAYOUT_FIXED || col.getDataAddress() == 0 || col.getSymbolTable() == null) {
                    return false;
                }
            } else if (ColumnType.isVarchar(colType)) {
                if (layout != ColumnView.LAYOUT_VARCHAR
                        && layout != ColumnView.LAYOUT_VARCHAR_SLICE
                        && layout != ColumnView.LAYOUT_DICT) {
                    return false;
                }
            } else if (ColumnType.isString(colType)) {
                if (layout != ColumnView.LAYOUT_STRING) {
                    return false;
                }
            } else {
                if (layout != ColumnView.LAYOUT_FIXED || col.getDataAddress() == 0) {
                    return false;
                }
            }
        }
        return true;
    }

    private static boolean isSupportedColumnType(int type) {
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
                 ColumnType.STRING -> true;
            default -> false;
        };
    }

    private static boolean isValidTimestamp(long timestamp, boolean isNano) {
        return isNano
                ? Long.compareUnsigned(timestamp, CommonUtils.MAX_TIMESTAMP) <= 0
                : Long.compareUnsigned(timestamp, Micros.YEAR_10000) < 0;
    }

    private static void prepareSymbolRemap(
            SymbolTable srcTable,
            IntList remap,
            ObjList<SymbolTable> symLastTables,
            LongList symLastGens,
            int slot
    ) {
        final StaticSymbolTable staticTable = srcTable.getStaticSymbolTable();
        final long gen = staticTable != null
                ? staticTable.getSymbolTableGeneration()
                : StaticSymbolTable.NO_SYMBOL_TABLE_GENERATION;
        if (srcTable != symLastTables.getQuick(slot)
                || gen != symLastGens.getQuick(slot)
                || gen == StaticSymbolTable.NO_SYMBOL_TABLE_GENERATION) {
            remap.clear();
            symLastTables.setQuick(slot, srcTable);
            symLastGens.setQuick(slot, gen);
        }
    }

    private static long readTimestamp(
            ColumnView tsCol,
            int row,
            @Nullable CommonUtils.TimestampUnitConverter converter
    ) {
        final long raw = Unsafe.getLong(tsCol.getDataAddress() + (tsCol.mappedRow(row) << 3));
        return converter == null ? raw : converter.convert(raw);
    }

    private static int resolveTableSymbolKey(
            TableWriter writer,
            int dstCol,
            SymbolTable srcTable,
            IntList remap,
            int srcKey
    ) {
        if (srcKey < MAX_SYMBOL_REMAP_SIZE) {
            if (srcKey < remap.size()) {
                final int cached = remap.getQuick(srcKey);
                if (cached != UNMAPPED_SYMBOL) {
                    return cached;
                }
            } else {
                final int oldSize = remap.size();
                final int newSize = Math.min(MAX_SYMBOL_REMAP_SIZE, Math.max(srcKey + 1, oldSize + 64));
                remap.setPos(newSize);
                for (int k = oldSize; k < newSize; k++) {
                    remap.setQuick(k, UNMAPPED_SYMBOL);
                }
            }
            final int dstKey = writer.putColumnarSymbol(dstCol, srcTable.valueOf(srcKey));
            remap.setQuick(srcKey, dstKey);
            return dstKey;
        }
        return writer.putColumnarSymbol(dstCol, srcTable.valueOf(srcKey));
    }

    private static int resolveWalSymbolKey(
            WalWriter writer,
            int dstCol,
            SymbolTable srcTable,
            IntList remap,
            int srcKey
    ) {
        if (srcKey < MAX_SYMBOL_REMAP_SIZE) {
            if (srcKey < remap.size()) {
                final int cached = remap.getQuick(srcKey);
                if (cached != UNMAPPED_SYMBOL) {
                    return cached;
                }
            } else {
                final int oldSize = remap.size();
                final int newSize = Math.min(MAX_SYMBOL_REMAP_SIZE, Math.max(srcKey + 1, oldSize + 64));
                remap.setPos(newSize);
                for (int k = oldSize; k < newSize; k++) {
                    remap.setQuick(k, UNMAPPED_SYMBOL);
                }
            }
            final int dstKey = writer.resolveColumnarSymbol(dstCol, srcTable.valueOf(srcKey));
            remap.setQuick(srcKey, dstKey);
            return dstKey;
        }
        return writer.resolveColumnarSymbol(dstCol, srcTable.valueOf(srcKey));
    }

    private static void writeFixedColumn(MemoryMA dst, ColumnView col, int rowOffset, int runLen, int shift) {
        final long srcData = col.getDataAddress();
        if (col.isIdentity() && col.getIdentityStep() == 1) {
            final long startOffset = ((long) col.getIdentityStart() + rowOffset) << shift;
            dst.putBlockOfBytes(srcData + startOffset, (long) runLen << shift);
            return;
        }
        switch (shift) {
            case 0 -> {
                for (int i = 0; i < runLen; i++) {
                    dst.putByte(Unsafe.getByte(srcData + col.mappedRow(rowOffset + i)));
                }
            }
            case 1 -> {
                for (int i = 0; i < runLen; i++) {
                    dst.putShort(Unsafe.getShort(srcData + (col.mappedRow(rowOffset + i) << 1)));
                }
            }
            case 2 -> {
                for (int i = 0; i < runLen; i++) {
                    dst.putInt(Unsafe.getInt(srcData + (col.mappedRow(rowOffset + i) << 2)));
                }
            }
            case 3 -> {
                for (int i = 0; i < runLen; i++) {
                    dst.putLong(Unsafe.getLong(srcData + (col.mappedRow(rowOffset + i) << 3)));
                }
            }
            case 4 -> {
                for (int i = 0; i < runLen; i++) {
                    final long addr = srcData + (col.mappedRow(rowOffset + i) << 4);
                    dst.putLong(Unsafe.getLong(addr));
                    dst.putLong(Unsafe.getLong(addr + 8));
                }
            }
            case 5 -> {
                for (int i = 0; i < runLen; i++) {
                    final long addr = srcData + (col.mappedRow(rowOffset + i) << 5);
                    dst.putLong256(
                            Unsafe.getLong(addr),
                            Unsafe.getLong(addr + 8),
                            Unsafe.getLong(addr + 16),
                            Unsafe.getLong(addr + 24)
                    );
                }
            }
            default -> throw CairoException.nonCritical().put("unsupported fixed column shift [shift=").put(shift).put(']');
        }
    }

    private static void writeStringColumn(
            MemoryMA dstAux,
            MemoryMA dstData,
            ColumnView col,
            int rowOffset,
            int runLen,
            DirectString strView
    ) {
        if (col.isIdentity() && col.getIdentityStep() == 1) {
            final long srcAux = col.getAuxAddress();
            final long srcData = col.getDataAddress();
            final long srcRowLo = (long) col.getIdentityStart() + rowOffset;
            final long srcRowHi = srcRowLo + runLen - 1;
            if (srcAux != 0 && ((srcRowHi + 2) << 3) <= col.getAuxSize()) {
                final long srcDataStart = Unsafe.getLong(srcAux + (srcRowLo << 3));
                final long srcDataEnd = Unsafe.getLong(srcAux + ((srcRowHi + 1) << 3));
                final long srcDataBytes = srcDataEnd - srcDataStart;
                if (srcDataStart >= 0 && srcDataBytes >= 0 && srcDataEnd <= col.getDataSize() && (srcDataBytes == 0 || srcData != 0)) {
                    final long dstDataBase = dstData.getAppendOffset();
                    if (srcDataBytes > 0) {
                        dstData.putBlockOfBytes(srcData + srcDataStart, srcDataBytes);
                    }
                    final long shift = dstDataBase - srcDataStart;
                    final long auxBytes = (long) runLen << 3;
                    if (shift == 0) {
                        dstAux.putBlockOfBytes(srcAux + ((srcRowLo + 1) << 3), auxBytes);
                    } else if (auxBytes < dstAux.getAppendAddressSize()) {
                        final long dstPtr = dstAux.getAppendAddress();
                        final long srcBase = srcAux + ((srcRowLo + 1) << 3);
                        for (int i = 0; i < runLen; i++) {
                            Unsafe.putLong(dstPtr + ((long) i << 3), Unsafe.getLong(srcBase + ((long) i << 3)) + shift);
                        }
                        dstAux.skip(auxBytes);
                    } else {
                        final long srcBase = srcAux + ((srcRowLo + 1) << 3);
                        for (int i = 0; i < runLen; i++) {
                            dstAux.putLong(Unsafe.getLong(srcBase + ((long) i << 3)) + shift);
                        }
                    }
                    return;
                }
            }
        }
        for (int i = 0; i < runLen; i++) {
            final long addr = col.variableAddress(rowOffset + i);
            final int charLen = Unsafe.getInt(addr);
            if (charLen == TableUtils.NULL_LEN) {
                dstAux.putLong(dstData.putNullStr());
            } else {
                strView.of(addr + Integer.BYTES, addr + Integer.BYTES + ((long) charLen << 1));
                StringTypeDriver.appendValue(dstAux, dstData, strView);
            }
        }
    }

    private static void writeTableSymbolColumn(
            TableWriter writer,
            int dstCol,
            ColumnView col,
            int rowOffset,
            int runLen,
            IntList remap,
            ObjList<SymbolTable> symLastTables,
            LongList symLastGens,
            int slot
    ) {
        final SymbolTable srcTable = col.getSymbolTable();
        prepareSymbolRemap(srcTable, remap, symLastTables, symLastGens, slot);
        final MemoryMA dst = writer.getColumnarPrimary(dstCol);
        final long srcData = col.getDataAddress();
        boolean hasNull = false;

        if (col.isIdentity() && col.getIdentityStep() == 1) {
            final long srcBase = srcData + (((long) col.getIdentityStart() + rowOffset) << 2);
            final long dstBytes = (long) runLen << 2;
            if (dstBytes < dst.getAppendAddressSize()) {
                final long dstPtr = dst.getAppendAddress();
                for (int i = 0; i < runLen; i++) {
                    final int srcKey = Unsafe.getInt(srcBase + ((long) i << 2));
                    final int dstKey;
                    if (srcKey < 0) {
                        dstKey = SymbolTable.VALUE_IS_NULL;
                        hasNull = true;
                    } else {
                        dstKey = resolveTableSymbolKey(writer, dstCol, srcTable, remap, srcKey);
                        if (dstKey == SymbolTable.VALUE_IS_NULL) {
                            hasNull = true;
                        }
                    }
                    Unsafe.putInt(dstPtr + ((long) i << 2), dstKey);
                }
                dst.skip(dstBytes);
            } else {
                for (int i = 0; i < runLen; i++) {
                    final int srcKey = Unsafe.getInt(srcBase + ((long) i << 2));
                    final int dstKey;
                    if (srcKey < 0) {
                        dstKey = SymbolTable.VALUE_IS_NULL;
                        hasNull = true;
                    } else {
                        dstKey = resolveTableSymbolKey(writer, dstCol, srcTable, remap, srcKey);
                        if (dstKey == SymbolTable.VALUE_IS_NULL) {
                            hasNull = true;
                        }
                    }
                    dst.putInt(dstKey);
                }
            }
        } else {
            for (int i = 0; i < runLen; i++) {
                final int srcKey = Unsafe.getInt(srcData + (col.mappedRow(rowOffset + i) << 2));
                final int dstKey;
                if (srcKey < 0) {
                    dstKey = SymbolTable.VALUE_IS_NULL;
                    hasNull = true;
                } else {
                    dstKey = resolveTableSymbolKey(writer, dstCol, srcTable, remap, srcKey);
                    if (dstKey == SymbolTable.VALUE_IS_NULL) {
                        hasNull = true;
                    }
                }
                dst.putInt(dstKey);
            }
        }
        if (hasNull) {
            writer.markColumnarSymbolNull(dstCol);
        }
    }

    private static void writeTableTimestampColumn(
            MemoryMA dstTs,
            ColumnView tsCol,
            int rowOffset,
            int runLen,
            @Nullable CommonUtils.TimestampUnitConverter converter
    ) {
        final long srcData = tsCol.getDataAddress();
        if (converter == null && tsCol.isIdentity() && tsCol.getIdentityStep() == 1) {
            final long startOffset = ((long) tsCol.getIdentityStart() + rowOffset) << 3;
            dstTs.putBlockOfBytes(srcData + startOffset, (long) runLen << 3);
            return;
        }
        for (int i = 0; i < runLen; i++) {
            dstTs.putLong(readTimestamp(tsCol, rowOffset + i, converter));
        }
    }

    private static void writeVarcharColumn(
            MemoryMA dstAux,
            MemoryMA dstData,
            ColumnView col,
            int rowOffset,
            int runLen,
            Utf8SplitString varcharView
    ) {
        if (col.getLayout() == ColumnView.LAYOUT_VARCHAR && col.isIdentity() && col.getIdentityStep() == 1) {
            final long srcAux = col.getAuxAddress();
            final long srcData = col.getDataAddress();
            final long srcRowLo = (long) col.getIdentityStart() + rowOffset;
            final long srcRowHi = srcRowLo + runLen - 1;
            if (srcAux != 0 && ((srcRowHi + 1) << 4) <= col.getAuxSize()) {
                final long srcDataStart = Unsafe.getLong(srcAux + (srcRowLo << 4) + 8) >>> 16;
                final long lastEntry = srcAux + (srcRowHi << 4);
                final int lastRaw = Unsafe.getInt(lastEntry);
                final long lastOffset = Unsafe.getLong(lastEntry + 8) >>> 16;
                final long srcDataEnd = (lastRaw & 5) != 0
                        ? lastOffset
                        : lastOffset + ((lastRaw >>> 4) & 0x0FFF_FFFF);
                final long srcDataBytes = srcDataEnd - srcDataStart;
                final long dstDataBase = dstData.getAppendOffset();
                if (srcDataStart >= 0
                        && srcDataBytes >= 0
                        && srcDataEnd <= col.getDataSize()
                        && (srcDataBytes == 0 || srcData != 0)
                        && dstDataBase + srcDataBytes < VarcharTypeDriver.VARCHAR_MAX_COLUMN_SIZE) {
                    // Preserve data-before-aux durability order.
                    if (srcDataBytes > 0) {
                        dstData.putBlockOfBytes(srcData + srcDataStart, srcDataBytes);
                    }
                    final long shift = dstDataBase - srcDataStart;
                    if (shift == 0) {
                        dstAux.putBlockOfBytes(srcAux + (srcRowLo << 4), (long) runLen << 4);
                    } else {
                        final long subShift = -shift;
                        long curLo = srcRowLo;
                        final long endRow = srcRowLo + runLen;
                        while (curLo < endRow) {
                            final long avail = dstAux.getAppendAddressSize();
                            // Strictly keep written bytes < avail so MemoryPARWImpl.skip stays in-page.
                            final long maxInPage = avail > 16 ? (avail - 1) >>> 4 : 0;
                            if (maxInPage > 0) {
                                final long chunk = Math.min(endRow - curLo, maxInPage);
                                final long dstPtr = dstAux.getAppendAddress();
                                Vect.shiftCopyVarcharColumnAux(subShift, srcAux, curLo, curLo + chunk - 1, dstPtr);
                                dstAux.skip(chunk << 4);
                                curLo += chunk;
                            } else {
                                final long entry = srcAux + (curLo << 4);
                                final long lo = Unsafe.getLong(entry);
                                final long hi = Unsafe.getLong(entry + 8);
                                dstAux.putLong(lo);
                                dstAux.putLong((((hi >>> 16) + shift) << 16) | (hi & 0xFFFFL));
                                curLo++;
                            }
                        }
                    }
                    return;
                }
            }
        }
        for (int i = 0; i < runLen; i++) {
            final Utf8Sequence value = col.varchar(rowOffset + i, varcharView);
            VarcharTypeDriver.appendValue(dstAux, dstData, value);
        }
    }

    private static void writeWalSymbolColumn(
            WalWriter writer,
            int dstCol,
            ColumnView col,
            int rowOffset,
            int runLen,
            IntList remap,
            ObjList<SymbolTable> symLastTables,
            LongList symLastGens,
            int slot
    ) {
        final SymbolTable srcTable = col.getSymbolTable();
        prepareSymbolRemap(srcTable, remap, symLastTables, symLastGens, slot);
        final MemoryMA dst = writer.getColumnarDataColumn(dstCol);
        final long srcData = col.getDataAddress();
        boolean hasNull = false;

        if (col.isIdentity() && col.getIdentityStep() == 1) {
            final long srcBase = srcData + (((long) col.getIdentityStart() + rowOffset) << 2);
            final long dstBytes = (long) runLen << 2;
            if (dstBytes < dst.getAppendAddressSize()) {
                final long dstPtr = dst.getAppendAddress();
                for (int i = 0; i < runLen; i++) {
                    final int srcKey = Unsafe.getInt(srcBase + ((long) i << 2));
                    final int dstKey;
                    if (srcKey < 0) {
                        dstKey = SymbolTable.VALUE_IS_NULL;
                        hasNull = true;
                    } else {
                        dstKey = resolveWalSymbolKey(writer, dstCol, srcTable, remap, srcKey);
                        if (dstKey == SymbolTable.VALUE_IS_NULL) {
                            hasNull = true;
                        }
                    }
                    Unsafe.putInt(dstPtr + ((long) i << 2), dstKey);
                }
                dst.skip(dstBytes);
            } else {
                for (int i = 0; i < runLen; i++) {
                    final int srcKey = Unsafe.getInt(srcBase + ((long) i << 2));
                    final int dstKey;
                    if (srcKey < 0) {
                        dstKey = SymbolTable.VALUE_IS_NULL;
                        hasNull = true;
                    } else {
                        dstKey = resolveWalSymbolKey(writer, dstCol, srcTable, remap, srcKey);
                        if (dstKey == SymbolTable.VALUE_IS_NULL) {
                            hasNull = true;
                        }
                    }
                    dst.putInt(dstKey);
                }
            }
        } else {
            for (int i = 0; i < runLen; i++) {
                final int srcKey = Unsafe.getInt(srcData + (col.mappedRow(rowOffset + i) << 2));
                final int dstKey;
                if (srcKey < 0) {
                    dstKey = SymbolTable.VALUE_IS_NULL;
                    hasNull = true;
                } else {
                    dstKey = resolveWalSymbolKey(writer, dstCol, srcTable, remap, srcKey);
                    if (dstKey == SymbolTable.VALUE_IS_NULL) {
                        hasNull = true;
                    }
                }
                dst.putInt(dstKey);
            }
        }
        if (hasNull) {
            writer.markColumnarSymbolNull(dstCol);
        }
    }

    private static void writeWalTimestampColumn(
            MemoryMA dstTs,
            ColumnView tsCol,
            int rowOffset,
            int runLen,
            long startRowId,
            @Nullable CommonUtils.TimestampUnitConverter converter
    ) {
        final long dstBytes = (long) runLen << 4;
        if (converter == null && tsCol.isIdentity() && tsCol.getIdentityStep() == 1) {
            final long srcBase = tsCol.getDataAddress() + (((long) tsCol.getIdentityStart() + rowOffset) << 3);
            if (dstBytes < dstTs.getAppendAddressSize()) {
                final long dstPtr = dstTs.getAppendAddress();
                for (int i = 0; i < runLen; i++) {
                    final long off = (long) i << 4;
                    Unsafe.putLong(dstPtr + off, Unsafe.getLong(srcBase + ((long) i << 3)));
                    Unsafe.putLong(dstPtr + off + 8, startRowId + i);
                }
                dstTs.skip(dstBytes);
                return;
            }
            for (int i = 0; i < runLen; i++) {
                dstTs.putLong128(Unsafe.getLong(srcBase + ((long) i << 3)), startRowId + i);
            }
            return;
        }
        for (int i = 0; i < runLen; i++) {
            dstTs.putLong128(readTimestamp(tsCol, rowOffset + i, converter), startRowId + i);
        }
    }
}
