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

package io.questdb.griffin;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypeDriver;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.IndexBuilder;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.UpdateOperator;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.arr.ArrayTypeDriver;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.cairo.vm.Vm;
import io.questdb.cairo.vm.api.MemoryCM;
import io.questdb.cairo.vm.api.MemoryCMARW;
import io.questdb.cairo.vm.api.MemoryCMR;
import io.questdb.griffin.engine.ops.UpdateOperation;
import io.questdb.griffin.engine.table.VirtualRecordCursorFactory;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.FilesFacade;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rnd;
import io.questdb.std.Rows;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;

import static io.questdb.cairo.ColumnType.isVarSize;
import static io.questdb.cairo.TableUtils.dFile;
import static io.questdb.cairo.TableUtils.iFile;

public class UpdateOperatorImpl implements QuietCloseable, UpdateOperator {
    private static final Log LOG = LogFactory.getLog(UpdateOperatorImpl.class);
    private static final long UPDATE_PRE_SCAN_FOUND_PARQUET = -1L;
    private static final long UPDATE_PRE_SCAN_NO_PARQUET = -2L;
    // The indexed columns whose COVERING index the partition being updated must rebuild, see rebuildIndexes().
    private final IntList coveringIndexColumns = new IntList();
    private final long dataAppendPageSize;
    private final ObjList<MemoryCMARW> dstColumns = new ObjList<>();
    private final FilesFacade ff;
    private final int fileOpenOpts;
    // The parquet partitions the last pass of updateRows() reached, to convert back to native before the next pass.
    private final LongList parquetPartitionTimestamps = new LongList();
    private final Path path;
    private final PurgingOperator purgingOperator;
    // Covering sidecar links created by moveIndexedColumnToNewVersion() during an uncommitted pass:
    // tuples of (columnIndex, partitionTimestamp, partitionNameTxn, newColumnNameTxn).
    private final LongList rollbackCoveringLinks = new LongList();
    // Uncommitted version-T column and index files created during the current pass, unlinked on rollback.
    private final PurgingOperator rollbackPurgingOperator;
    private final int rootLen;
    private final ObjList<MemoryCMR> srcColumns = new ObjList<>();
    private final TableWriter tableWriter;
    private final IntList updateColumnIndexes = new IntList();
    private IndexBuilder indexBuilder;
    private long preScanLastRowId = Long.MIN_VALUE;

    public UpdateOperatorImpl(
            CairoConfiguration configuration,
            TableWriter tableWriter,
            Path path,
            int rootLen,
            PurgingOperator purgingOperator
    ) {
        this.tableWriter = tableWriter;
        this.rootLen = rootLen;
        this.purgingOperator = purgingOperator;
        this.rollbackPurgingOperator = new PurgingOperator(LOG, configuration, null);
        // The builder keeps its default NOSYNC commit mode: the update rebuilds its indexes under new column name
        // txns, and under SYNC finishPartitionUpdate() fsyncs the partition directory before the commit that names
        // them.
        this.indexBuilder = new IndexBuilder(configuration);
        this.dataAppendPageSize = tableWriter.getDataAppendPageSize();
        this.fileOpenOpts = configuration.getWriterFileOpenOpts();
        this.ff = configuration.getFilesFacade();
        this.path = path;
    }

    @Override
    public void close() {
        indexBuilder = Misc.free(indexBuilder);
    }

    public long executeUpdate(SqlExecutionContext sqlExecutionContext, UpdateOperation op) throws TableReferenceOutOfDateException {
        TableToken tableToken = tableWriter.getTableToken();
        LOG.info().$("updating [table=").$(tableToken).$(" instance=").$(op.getCorrelationId()).I$();
        QueryRegistry queryRegistry = sqlExecutionContext.getCairoEngine().getQueryRegistry();
        long queryId = -1L;
        try {
            sqlExecutionContext.setUseSimpleCircuitBreaker(true);
            queryId = queryRegistry.register(op.getSqlText(), sqlExecutionContext);
            if (tableWriter.inTransaction()) {
                assert !tableWriter.getTableToken().isWal();
                LOG.info().$("committing current transaction before UPDATE execution [table=").$(tableToken).$(" instance=").$(op.getCorrelationId()).I$();
                tableWriter.commit();
            }

            // Every instance of a WAL table applies the UPDATE, but each converts partitions to parquet on its own,
            // outside the WAL order, as a storage policy's TO PARQUET does, and nothing marks such a conversion once the
            // partition takes a write: the conversion licence lapses then. A partition the UPDATE reaches may thus be
            // parquet on one instance and native on another, and the UPDATE must go through on both. When any native
            // partition precedes a convertible parquet partition, updateRows() runs a read-only pre-scan first so no
            // leading native partition is compacted, rewritten, rolled back, or left with orphaned version-T files
            // before discovering the parquet partitions. Any reached parquet partitions go back to native, and the
            // update runs again from the same random seed, so that every instance updates the same rows to the same
            // values. The WAL apply pins the clock as well, so the next pass selects the rows this one did, and so
            // commits under the UPDATE's seqTxn. Outside WAL, only a parquet partition that a storage policy converted
            // under a conversion licence takes this path, see checkPartitionCanUpdate(). A conversion leaves one
            // parquet partition fewer, so the passes end.
            final Rnd rnd = sqlExecutionContext.getRandom();
            final long rndSeed0 = rnd.getSeed0();
            final long rndSeed1 = rnd.getSeed1();
            final TimestampDriver timestampDriver = ColumnType.getTimestampDriver(tableWriter.getTimestampType());
            final boolean prevPartitionFormatChangeTolerated = sqlExecutionContext.isPartitionFormatChangeTolerated();
            final boolean prevMetadataProbe = sqlExecutionContext.isMetadataProbe();
            boolean allowPreScan = true;
            long stopAfterRowId = Long.MIN_VALUE;
            long rowsUpdated;
            try {
                while ((rowsUpdated = updateRows(sqlExecutionContext, op, tableToken, allowPreScan, stopAfterRowId)) < 0) {
                    if (rowsUpdated == UPDATE_PRE_SCAN_FOUND_PARQUET) {
                        for (int i = 0, n = parquetPartitionTimestamps.size(); i < n; i++) {
                            final long partitionTimestamp = parquetPartitionTimestamps.getQuick(i);
                            LOG.info().$("converting parquet partition back to native to update it [table=").$(tableToken)
                                    .$(", instance=").$(op.getCorrelationId())
                                    .$(", partition=").$ts(timestampDriver, partitionTimestamp)
                                    .I$();
                            tableWriter.convertPartitionParquetToNativeForUpdate(partitionTimestamp);
                        }
                        // Converting the last remaining parquet partition changes the table's parquet
                        // presence between passes; tolerate that format change on the retry pass so the
                        // compiled cursor factory runs its row filter over the newly native partitions
                        // without throwing TableReferenceOutOfDateException.
                        sqlExecutionContext.setPartitionFormatChangeTolerated(true);
                        // Pass 1 already scanned the full cursor and converted every parquet partition the
                        // UPDATE reached; execute the write pass directly instead of pre-scanning again when
                        // an untouched parquet partition still trails the updated native partitions. For
                        // deterministic scans without cursor functions or subqueries, cap Pass 2 at Pass 1's
                        // last matched row so trailing untouched parquet partitions are not re-decompressed
                        // (convertPartitionParquetToNativeForUpdate preserves partition indices and local row IDs).
                        allowPreScan = false;
                        stopAfterRowId = isRowSelectionDeterministic(op)
                                ? preScanLastRowId
                                : Long.MIN_VALUE;
                    } else {
                        assert rowsUpdated == UPDATE_PRE_SCAN_NO_PARQUET;
                        // Pre-scan confirmed this UPDATE touches no parquet partitions; execute the write pass.
                        // For deterministic row selection without cursor functions or subqueries, cap Pass 2
                        // at Pass 1's last matched row so trailing parquet partitions are not re-scanned or
                        // re-decompressed.
                        allowPreScan = false;
                        stopAfterRowId = isRowSelectionDeterministic(op)
                                ? preScanLastRowId
                                : Long.MIN_VALUE;
                    }
                    // Pass 1 already opened and closed op.getFactory(), recording any audited view
                    // reads for this statement. Mark the internal write retry pass as a metadata
                    // probe so closing its cursor cleanly does not emit a duplicate audit row.
                    sqlExecutionContext.setMetadataProbe(true);
                    rnd.reset(rndSeed0, rndSeed1);
                }
            } finally {
                sqlExecutionContext.setMetadataProbe(prevMetadataProbe);
                sqlExecutionContext.setPartitionFormatChangeTolerated(prevPartitionFormatChangeTolerated);
            }
            return rowsUpdated;
        } catch (TableReferenceOutOfDateException e) {
            throw e;
        } catch (SqlException e) {
            throw CairoException.nonCritical().put("could not apply update on SPI side [error=").put(e.getFlyweightMessage())
                    .put(", position=").put(e.getPosition()).put(']');
        } catch (CairoException e) {
            if (e.isAuthorizationError() || e.isCancellation()) {
                LOG.error().$safe(e.getFlyweightMessage()).$();
            } else {
                LOG.error().$("could not update").$((Throwable) e).$();
            }
            throw e;
        } catch (Throwable th) {
            LOG.error().$("could not update").$(th).$();
            throw th;
        } finally {
            sqlExecutionContext.setUseSimpleCircuitBreaker(false);
            queryRegistry.unregister(queryId, sqlExecutionContext);
            op.closeWriter();
        }
    }

    private static long calculatedEffectiveColumnTop(long firstUpdatedPartitionRowId, long columnTop) {
        if (columnTop > -1L) {
            return Math.min(firstUpdatedPartitionRowId, columnTop);
        }
        return firstUpdatedPartitionRowId;
    }

    private static boolean isRowSelectionDeterministic(UpdateOperation op) {
        if (op.hasCursorOrSubquery()) {
            return false;
        }
        // The outer VirtualRecordCursorFactory evaluates SET column expressions, which do not
        // affect which rows match WHERE; inspect its base selection factory for Pass-2 capping.
        RecordCursorFactory selectionFactory = op.getFactory();
        if (selectionFactory instanceof VirtualRecordCursorFactory) {
            selectionFactory = selectionFactory.getBaseFactory();
        }
        return selectionFactory != null && !selectionFactory.isNonDeterministic();
    }

    private void checkPartitionCanUpdate(TableToken tableToken, int rowPartitionIndex) {
        if (tableWriter.isPartitionReadOnly(rowPartitionIndex)) {
            // The read-only flag is sequenced, so this fails deterministically on every instance.
            // Although partition-manipulation errors are generally WAL-tolerable, UPDATE commands
            // must remain unapplied: skipping one would lose DML already acknowledged at sequencing.
            throw CairoException.partitionManipulationRecoverable()
                    .put("cannot update read-only partition [table=").put(tableToken.getTableName())
                    .put(", partitionTimestamp=").ts(
                            tableWriter.getTimestampType(),
                            tableWriter.getPartitionTimestamp(rowPartitionIndex))
                    .put(']');
        }
        if (tableWriter.isPartitionDeltaActive(rowPartitionIndex)) {
            // Like the read-only case, the UPDATE stays unapplied: the apply fails and suspends the
            // WAL. The delta-write bit is set only by the replicated delta-switch event, so every
            // instance fails identically. The insert-only commit-run model cannot express an
            // in-place update of the frozen base.
            throw CairoException.partitionManipulationRecoverable()
                    .put("cannot update delta-active partition [table=").put(tableToken.getTableName())
                    .put(", partitionTimestamp=").ts(
                            tableWriter.getTimestampType(),
                            tableWriter.getPartitionTimestamp(rowPartitionIndex))
                    .put(']');
        }
        // A parquet partition goes back to native before the update writes it, see executeUpdate(): on a WAL table any
        // one, and outside WAL one that a storage policy converted under a conversion licence.
        if (tableWriter.isPartitionParquet(rowPartitionIndex)
                && !tableToken.isWal()
                && !tableWriter.isPartitionConversionLicensed(rowPartitionIndex)) {
            throw CairoException.nonCritical()
                    .put("cannot update parquet-format partition [table=").put(tableToken.getTableName())
                    .put(", partitionTimestamp=").ts(
                            tableWriter.getTimestampType(),
                            tableWriter.getPartitionTimestamp(rowPartitionIndex))
                    .put("]; parquet partitions are read-only (e.g. converted by a TO PARQUET storage policy), restrict the UPDATE to native partitions");
        }
    }

    private static void fillUpdatesGapWithNull(
            int columnType,
            long fromRow, // inclusive
            long toRow, // exclusive
            MemoryCMARW dstAuxMem,
            MemoryCMARW dstDataMem,
            int shl
    ) {
        final short columnTag = ColumnType.tagOf(columnType);
        if (ColumnType.isVarSize(columnTag)) {
            final ColumnTypeDriver columnTypeDriver = ColumnType.getDriver(columnTag);
            for (long row = fromRow; row < toRow; row++) {
                columnTypeDriver.appendNull(dstAuxMem, dstDataMem);
            }
        } else {
            final long rowCount = toRow - fromRow;
            TableUtils.setNull(
                    columnType,
                    dstAuxMem.appendAddressFor(rowCount << shl),
                    rowCount
            );
        }
    }

    private static void updateEffectiveColumnTops(
            TableWriter tableWriter,
            int partitionIndex,
            IntList updateColumnIndexes,
            int columnCount,
            long firstUpdatedPartitionRowId
    ) {
        final long partitionTimestamp = tableWriter.getPartitionTimestamp(partitionIndex);

        for (int columnIndex = 0; columnIndex < columnCount; columnIndex++) {
            final int updateColumnIndex = updateColumnIndexes.get(columnIndex);
            final long columnTop = tableWriter.getColumnTop(partitionTimestamp, updateColumnIndex, -1);
            long effectiveColumnTop = calculatedEffectiveColumnTop(firstUpdatedPartitionRowId, columnTop);
            if (effectiveColumnTop > -1L) {
                tableWriter.upsertColumnVersion(partitionTimestamp, updateColumnIndex, effectiveColumnTop);
            }
        }
    }

    private void appendRowUpdate(
            SqlExecutionContext executionContext,
            int rowPartitionIndex,
            int affectedColumnCount,
            long prevRow,
            long currentRow,
            RecordMetadata metadata,
            Record masterRecord,
            long firstUpdatedRowId
    ) {
        final TableRecordMetadata tableMetadata = tableWriter.getMetadata();
        final long partitionTimestamp = tableWriter.getPartitionTimestamp(rowPartitionIndex);
        for (int i = 0; i < affectedColumnCount; i++) {
            MemoryCMR srcFixMem = srcColumns.get(2 * i);
            MemoryCMARW dstFixMem = dstColumns.get(2 * i);
            MemoryCMR srcVarMem = srcColumns.get(2 * i + 1);
            MemoryCMARW dstVarMem = dstColumns.get(2 * i + 1);

            final int columnIndex = updateColumnIndexes.get(i);
            final int toType = tableMetadata.getColumnType(columnIndex);

            if (currentRow > prevRow) {
                final long oldColumnTop = tableWriter.getColumnTop(partitionTimestamp, columnIndex, -1);
                final long newColumnTop = calculatedEffectiveColumnTop(firstUpdatedRowId, oldColumnTop);
                copyColumn(
                        prevRow,
                        currentRow,
                        srcFixMem,
                        srcVarMem,
                        dstFixMem,
                        dstVarMem,
                        newColumnTop,
                        oldColumnTop,
                        toType
                );
            }
            switch (ColumnType.tagOf(toType)) {
                case ColumnType.INT:
                    dstFixMem.putInt(masterRecord.getInt(i));
                    break;
                case ColumnType.IPv4:
                    dstFixMem.putInt(masterRecord.getIPv4(i));
                    break;
                case ColumnType.FLOAT:
                    dstFixMem.putFloat(masterRecord.getFloat(i));
                    break;
                case ColumnType.LONG:
                    dstFixMem.putLong(masterRecord.getLong(i));
                    break;
                case ColumnType.TIMESTAMP:
                    TimestampDriver driver = ColumnType.getTimestampDriver(toType);
                    final int fromType = metadata.getColumnType(i);
                    dstFixMem.putLong(fromType == ColumnType.DATE
                            ? driver.fromDate(masterRecord.getDate(i))
                            : driver.from(masterRecord.getTimestamp(i), ColumnType.getTimestampType(fromType)));
                    break;
                case ColumnType.DATE:
                    dstFixMem.putLong(masterRecord.getDate(i));
                    break;
                case ColumnType.DOUBLE:
                    dstFixMem.putDouble(masterRecord.getDouble(i));
                    break;
                case ColumnType.SHORT:
                    dstFixMem.putShort(masterRecord.getShort(i));
                    break;
                case ColumnType.CHAR:
                    dstFixMem.putChar(masterRecord.getChar(i));
                    break;
                case ColumnType.BYTE:
                    dstFixMem.putByte(masterRecord.getByte(i));
                    break;
                case ColumnType.BOOLEAN:
                    dstFixMem.putBool(masterRecord.getBool(i));
                    break;
                case ColumnType.GEOBYTE:
                    dstFixMem.putByte(masterRecord.getGeoByte(i));
                    break;
                case ColumnType.GEOSHORT:
                    dstFixMem.putShort(masterRecord.getGeoShort(i));
                    break;
                case ColumnType.GEOINT:
                    dstFixMem.putInt(masterRecord.getGeoInt(i));
                    break;
                case ColumnType.GEOLONG:
                    dstFixMem.putLong(masterRecord.getGeoLong(i));
                    break;
                case ColumnType.SYMBOL:
                    // Use special method to write new symbol values
                    // which does not update _txn file transient symbol counts
                    // so that if update fails and rolled back ILP will not use "dirty" symbol indexes
                    // pre-looked up during update run to insert rows
                    dstFixMem.putInt(
                            tableWriter.getSymbolIndexNoTransientCountUpdate(updateColumnIndexes.get(i), masterRecord.getSymA(i))
                    );
                    break;
                case ColumnType.STRING:
                    dstFixMem.putLong(dstVarMem.putStr(masterRecord.getStrA(i)));
                    break;
                case ColumnType.VARCHAR:
                    VarcharTypeDriver.appendValue(dstFixMem, dstVarMem, masterRecord.getVarcharA(i));
                    break;
                case ColumnType.BINARY:
                    dstFixMem.putLong(dstVarMem.putBin(masterRecord.getBin(i)));
                    break;
                case ColumnType.LONG128:
                    // fall-through
                case ColumnType.UUID:
                    dstFixMem.putLong(masterRecord.getLong128Lo(i));
                    dstFixMem.putLong(masterRecord.getLong128Hi(i));
                    break;
                case ColumnType.ARRAY:
                    ArrayTypeDriver.appendValue(dstFixMem, dstVarMem, masterRecord.getArray(i, toType));
                    break;
                case ColumnType.DECIMAL8:
                    dstFixMem.putByte(masterRecord.getDecimal8(i));
                    break;
                case ColumnType.DECIMAL16:
                    dstFixMem.putShort(masterRecord.getDecimal16(i));
                    break;
                case ColumnType.DECIMAL32:
                    dstFixMem.putInt(masterRecord.getDecimal32(i));
                    break;
                case ColumnType.DECIMAL64:
                    dstFixMem.putLong(masterRecord.getDecimal64(i));
                    break;
                case ColumnType.DECIMAL128: {
                    Decimal128 decimal128 = executionContext.getDecimal128();
                    masterRecord.getDecimal128(i, decimal128);
                    dstFixMem.putDecimal128(decimal128.getHigh(), decimal128.getLow());
                    break;
                }
                case ColumnType.DECIMAL256: {
                    Decimal256 decimal256 = executionContext.getDecimal256();
                    masterRecord.getDecimal256(i, decimal256);
                    dstFixMem.putDecimal256(
                            decimal256.getHh(),
                            decimal256.getHl(),
                            decimal256.getLh(),
                            decimal256.getLl()
                    );
                    break;
                }
                default:
                    throw CairoException.nonCritical()
                            .put("Column type ").put(ColumnType.nameOf(toType))
                            .put(" not supported for updates");
            }
        }
    }

    private void configureColumns(RecordMetadata metadata, int columnCount) {
        for (int i = dstColumns.size(); i < columnCount; i++) {
            int columnType = metadata.getColumnType(updateColumnIndexes.get(i));
            if (ColumnType.isVarSize(columnType)) {
                // Primary and secondary
                srcColumns.add(Vm.getCMRInstance());
                srcColumns.add(Vm.getCMRInstance());
                dstColumns.add(Vm.getCMARWInstance());
                dstColumns.add(Vm.getCMARWInstance());
            } else {
                srcColumns.add(Vm.getCMRInstance());
                srcColumns.add(null);
                dstColumns.add(Vm.getCMARWInstance());
                dstColumns.add(null);
            }
        }
    }

    private void copyColumn(
            long prevRow,
            long maxRow,
            MemoryCMR srcFixMem,
            MemoryCMR srcVarMem,
            MemoryCMARW dstFixMem,
            MemoryCMARW dstVarMem,
            long newColumnTop,
            long oldColumnTop,
            int columnType
    ) {
        assert newColumnTop <= oldColumnTop || oldColumnTop < 0;

        final int shl = ColumnType.pow2SizeOf(columnType);

        if (oldColumnTop == -1 && prevRow > 0) {
            // Column did not exist at the partition
            fillUpdatesGapWithNull(columnType, prevRow, maxRow, dstFixMem, dstVarMem, shl);
        }

        if (oldColumnTop == 0) {
            // Column fully exists in the partition
            copyValues(
                    prevRow,
                    maxRow,
                    srcFixMem,
                    srcVarMem,
                    dstFixMem,
                    dstVarMem,
                    columnType,
                    shl,
                    0
            );
        }

        if (oldColumnTop > 0) {
            if (prevRow >= oldColumnTop) {
                copyValues(
                        prevRow - oldColumnTop,
                        maxRow - oldColumnTop,
                        srcFixMem,
                        srcVarMem, dstFixMem,
                        dstVarMem,
                        columnType,
                        shl,
                        oldColumnTop - newColumnTop
                );
            } else {
                // prevRow < oldColumnTop
                if (maxRow <= oldColumnTop) {
                    if (prevRow > 0) {
                        fillUpdatesGapWithNull(
                                columnType,
                                prevRow,
                                maxRow,
                                dstFixMem,
                                dstVarMem,
                                shl
                        );
                    }
                } else {
                    // prevRow < oldColumnTop &&  oldColumnTop < maxRow
                    if (prevRow > newColumnTop) {
                        fillUpdatesGapWithNull(
                                columnType,
                                prevRow,
                                oldColumnTop,
                                dstFixMem,
                                dstVarMem,
                                shl
                        );
                    }
                    copyValues(
                            0,
                            maxRow - oldColumnTop,
                            srcFixMem,
                            srcVarMem,
                            dstFixMem,
                            dstVarMem,
                            columnType,
                            shl,
                            oldColumnTop - newColumnTop
                    );
                }
            }
        }
    }

    private void copyColumns(int partitionIndex, int affectedColumnCount, long prevRow, long minRow) {
        final TableRecordMetadata tableMetadata = tableWriter.getMetadata();
        final long partitionTimestamp = tableWriter.getPartitionTimestamp(partitionIndex);
        final long maxRow = tableWriter.getPartitionSize(partitionIndex);
        for (int i = 0; i < affectedColumnCount; i++) {
            MemoryCMR srcFixMem = srcColumns.get(2 * i);
            MemoryCMR srcVarMem = srcColumns.get(2 * i + 1);
            MemoryCMARW dstFixMem = dstColumns.get(2 * i);
            MemoryCMARW dstVarMem = dstColumns.get(2 * i + 1);

            final int columnIndex = updateColumnIndexes.getQuick(i);
            final long oldColumnTop = tableWriter.getColumnTop(partitionTimestamp, columnIndex, -1);
            final long newColumnTop = calculatedEffectiveColumnTop(minRow, oldColumnTop);
            final int columnType = tableMetadata.getColumnType(columnIndex);

            if (maxRow > prevRow) {
                copyColumn(
                        prevRow,
                        maxRow,
                        srcFixMem,
                        srcVarMem,
                        dstFixMem,
                        dstVarMem,
                        newColumnTop,
                        oldColumnTop,
                        columnType
                );
            }
        }
    }

    private void copyValues(
            long rowLo,
            long rowHi, // exclusive
            MemoryCMR srcFixMem,
            MemoryCMR srcDataMem,
            MemoryCMARW dstFixMem,
            MemoryCMARW dstDataMem,
            int columnType,
            int shl,
            long dstRowShift
    ) {
        if (ColumnType.isVarSize(columnType)) {
            final ColumnTypeDriver columnTypeDriver = ColumnType.getDriver(columnType);
            long dataOffsetLo = columnTypeDriver.getDataVectorOffset(srcFixMem.addressOf(0), rowLo);
            long srcDataSize = columnTypeDriver.getDataVectorSize(srcFixMem.addressOf(0), rowLo, rowHi - 1);
            long srcDataAddr = srcDataMem.addressOf(dataOffsetLo);
            long copyToOffset = dstDataMem.getAppendOffset();
            dstDataMem.putBlockOfBytes(srcDataAddr, srcDataSize);
            // The destination file starts at the new column top, the source file at the old one,
            // so the same partition row sits dstRowShift rows further into the destination.
            dstFixMem.jumpTo(columnTypeDriver.getAuxVectorSize(rowHi + dstRowShift));
            long dstAddrLimit = dstFixMem.getAppendAddress();
            dstFixMem.jumpTo(columnTypeDriver.getAuxVectorOffset(rowLo + dstRowShift));
            long dstAddr = dstFixMem.getAppendAddress();
            long dstAddrSize = dstAddrLimit - dstAddr;

            columnTypeDriver.shiftCopyAuxVector(
                    dataOffsetLo - copyToOffset,
                    srcFixMem.addressOf(columnTypeDriver.getAuxVectorOffset(rowLo)),
                    0,
                    rowHi - rowLo - 1, // inclusive
                    dstAddr,
                    dstAddrSize
            );
            dstFixMem.jumpTo(columnTypeDriver.getAuxVectorSize(rowHi + dstRowShift));
        } else {
            dstFixMem.putBlockOfBytes(
                    srcFixMem.addressOf(rowLo << shl),
                    (rowHi - rowLo) << shl
            );
        }
    }

    /**
     * Returns the index of the latest reachable convertible parquet partition if at least one native
     * partition precedes it, or {@code -1} otherwise. Reads {@link RecordCursorFactory#getMaxReachableTimestamp()}
     * from the already-opened cursor without re-evaluating interval bounds or advancing {@code Rnd}.
     * All-native tables, all-parquet tables, standard oldest-first archival layouts, and interval-bounded
     * updates that end before the next trailing convertible parquet partition return an index below the
     * targeted native partition (or {@code -1}) so they pay zero pre-scan overhead.
     */
    private int findLastConvertibleParquetIndexWithPrecedingNative(
            TableToken tableToken,
            RecordCursorFactory factory
    ) {
        final boolean isWal = tableToken.isWal();
        final long maxReachableTimestamp = factory.getMaxReachableTimestamp();
        boolean seenNative = false;
        int lastConvertibleParquetIndex = -1;
        for (int i = 0, n = tableWriter.getPartitionCount(); i < n; i++) {
            if (tableWriter.getPartitionTimestamp(i) > maxReachableTimestamp) {
                break;
            }
            if (tableWriter.isPartitionParquet(i)) {
                if (seenNative
                        && !tableWriter.isPartitionReadOnly(i)
                        && !tableWriter.isPartitionDeltaActive(i)
                        && (isWal || tableWriter.isPartitionConversionLicensed(i))) {
                    lastConvertibleParquetIndex = i;
                }
            } else {
                seenNative = true;
            }
        }
        return lastConvertibleParquetIndex;
    }

    private void finishPartitionUpdate(
            int partitionIndex,
            int affectedColumnCount,
            long prevRow,
            long minRow,
            TableRecordMetadata tableMetadata
    ) {
        copyColumns(partitionIndex, affectedColumnCount, prevRow, minRow);
        updateEffectiveColumnTops(
                tableWriter,
                partitionIndex,
                updateColumnIndexes,
                affectedColumnCount,
                minRow
        );
        final boolean isSync = tableWriter.getEffectiveCommitMode() == CommitMode.SYNC;
        if (isSync) {
            syncUpdatedColumns(affectedColumnCount);
        }
        rebuildIndexes(partitionIndex, tableMetadata);
        if (isSync) {
            // The names this update added to the partition directory, the new column versions, the links of the
            // indexed columns it moved and the rebuilt index files, must survive a power loss before the commit
            // that names them.
            tableWriter.fsyncPartitionDirUnderSync(tableWriter.getPartitionTimestamp(partitionIndex), tableWriter.getPartitionNameTxn(partitionIndex));
        }
        tableWriter.markPartitionDataChanged(partitionIndex);
        tableWriter.markPartitionDataActivity(partitionIndex);
    }

    /**
     * Whether the column has a COVERING posting index that INCLUDEs an updated column, while not being updated itself.
     */
    private boolean includesUpdatedColumn(TableRecordMetadata tableMetadata, int columnIndex) {
        if (tableMetadata.getColumnType(columnIndex) <= 0
                || !tableMetadata.isColumnIndexed(columnIndex)
                || !IndexType.isPosting(tableMetadata.getColumnIndexType(columnIndex))
                || updateColumnIndexes.indexOf(columnIndex, 0, updateColumnIndexes.size()) > -1) {
            return false;
        }
        final IntList coveredColumns = tableMetadata.getColumnMetadata(columnIndex).getCoveringColumnIndices();
        if (coveredColumns == null) {
            return false;
        }
        for (int i = 0, n = updateColumnIndexes.size(); i < n; i++) {
            if (coveredColumns.indexOf(updateColumnIndexes.getQuick(i), 0, coveredColumns.size()) > -1) {
                return true;
            }
        }
        return false;
    }

    /**
     * Moves an indexed column of the partition to a new column version without changing its data, the way the
     * updated columns move: hard-links its data file under the new version, links the covering sidecars of the
     * indexes that INCLUDE it, and queues the old version, index files included, for purge. Its index can then be
     * rebuilt under the new version while readers of earlier txns keep using the old one.
     *
     * @return false when the column has no data in the partition, and so no index to rebuild
     */
    private boolean moveIndexedColumnToNewVersion(int partitionIndex, int columnIndex, TableRecordMetadata tableMetadata) {
        final long partitionTimestamp = tableWriter.getPartitionTimestamp(partitionIndex);
        final long columnTop = tableWriter.getColumnTop(partitionTimestamp, columnIndex, -1L);
        if (columnTop == -1L) {
            return false;
        }
        final long partitionNameTxn = tableWriter.getPartitionNameTxn(partitionIndex);
        final String columnName = tableMetadata.getColumnName(columnIndex);
        final long columnNameTxn = tableWriter.getColumnNameTxn(partitionTimestamp, columnIndex);
        try {
            TableUtils.setPathForNativePartition(
                    path.trimTo(rootLen),
                    tableMetadata.getTimestampType(),
                    tableWriter.getPartitionBy(),
                    partitionTimestamp,
                    partitionNameTxn
            );
            final int partitionPathLen = path.size();
            if (!ff.exists(dFile(path, columnName, columnNameTxn))) {
                return false;
            }
            tableWriter.upsertColumnVersion(partitionTimestamp, columnIndex, columnTop);
            final long newColumnNameTxn = tableWriter.getColumnNameTxn(partitionTimestamp, columnIndex);
            final Path newDataFile = Path.getThreadLocal2(path.trimTo(partitionPathLen));
            dFile(newDataFile, columnName, newColumnNameTxn);
            // An earlier attempt at this update that rolled back can have left the link behind.
            ff.removeQuiet(newDataFile.$());
            if (ff.hardLink(dFile(path.trimTo(partitionPathLen), columnName, columnNameTxn), newDataFile.$()) == -1) {
                throw CairoException.critical(ff.errno())
                        .put("cannot hardLink [src=").put(path)
                        .put(", hardLink=").put(newDataFile)
                        .put(']');
            }
            if (newColumnNameTxn != columnNameTxn) {
                rollbackPurgingOperator.add(
                        columnIndex,
                        columnName,
                        ColumnType.SYMBOL,
                        tableMetadata.getColumnIndexType(columnIndex),
                        newColumnNameTxn,
                        partitionTimestamp,
                        partitionNameTxn
                );
                rollbackCoveringLinks.add(columnIndex, partitionTimestamp, partitionNameTxn, newColumnNameTxn);
            }
            tableWriter.linkCoveringSidecars(columnIndex, partitionTimestamp, partitionNameTxn, columnNameTxn, newColumnNameTxn);
            purgingOperator.add(
                    columnIndex,
                    columnName,
                    ColumnType.SYMBOL,
                    tableMetadata.getColumnIndexType(columnIndex),
                    columnNameTxn,
                    partitionTimestamp,
                    partitionNameTxn
            );
            return true;
        } finally {
            path.trimTo(rootLen);
        }
    }

    private void openColumns(ObjList<? extends MemoryCM> columns, int partitionIndex, boolean forWrite) {
        long partitionTimestamp = tableWriter.getPartitionTimestamp(partitionIndex);
        long partitionNameTxn = tableWriter.getPartitionNameTxn(partitionIndex);
        long partitionSize = tableWriter.getPartitionSize(partitionIndex);
        RecordMetadata metadata = tableWriter.getMetadata();
        try {
            path.trimTo(rootLen);
            TableUtils.setPathForNativePartition(
                    path,
                    tableWriter.getMetadata().getTimestampType(),
                    tableWriter.getPartitionBy(),
                    partitionTimestamp,
                    partitionNameTxn
            );
            int pathTrimToLen = path.size();
            for (int i = 0, n = updateColumnIndexes.size(); i < n; i++) {
                int columnIndex = updateColumnIndexes.get(i);
                String columnName = metadata.getColumnName(columnIndex);
                int columnType = metadata.getColumnType(columnIndex);
                byte indexType = ColumnType.isSymbol(columnType) ? metadata.getColumnIndexType(columnIndex) : IndexType.NONE;

                final long columnTop = tableWriter.getColumnTop(partitionTimestamp, columnIndex, -1L);
                long rowCount = columnTop > -1 ? partitionSize - columnTop : 0;

                if (forWrite) {
                    long existingVersion = tableWriter.getColumnNameTxn(partitionTimestamp, columnIndex);
                    tableWriter.upsertColumnVersion(partitionTimestamp, columnIndex, columnTop);
                    if (rowCount > 0) {
                        // columnTop == -1 means column did not exist at the partition
                        purgingOperator.add(columnIndex, columnName, columnType, indexType, existingVersion, partitionTimestamp, partitionNameTxn);
                    }
                    final long newVersion = tableWriter.getColumnNameTxn(partitionTimestamp, columnIndex);
                    if (newVersion != existingVersion) {
                        // A rolled-back attempt can leave a file under the new version, even a hard link to the
                        // committed data of an indexed column (see moveIndexedColumnToNewVersion). Unlink it rather
                        // than write into it.
                        removeStaleFile(dFile(path.trimTo(pathTrimToLen), columnName, newVersion));
                        if (isVarSize(columnType)) {
                            removeStaleFile(iFile(path.trimTo(pathTrimToLen), columnName, newVersion));
                        }
                        rollbackPurgingOperator.add(columnIndex, columnName, columnType, indexType, newVersion, partitionTimestamp, partitionNameTxn);
                    }
                }

                long columnNameTxn = tableWriter.getColumnNameTxn(partitionTimestamp, columnIndex);
                if (isVarSize(columnType)) {
                    MemoryCMR colMemIndex = (MemoryCMR) columns.get(2 * i);
                    colMemIndex.close();
                    assert !colMemIndex.isOpen();
                    MemoryCMR colMemVar = (MemoryCMR) columns.get(2 * i + 1);
                    colMemVar.close();
                    assert !colMemVar.isOpen();

                    if (forWrite || rowCount > 0) {
                        colMemIndex.of(
                                ff,
                                iFile(path.trimTo(pathTrimToLen), columnName, columnNameTxn),
                                dataAppendPageSize,
                                -1,
                                MemoryTag.MMAP_UPDATE,
                                fileOpenOpts
                        );
                        colMemVar.of(
                                ff,
                                dFile(path.trimTo(pathTrimToLen), columnName, columnNameTxn),
                                dataAppendPageSize,
                                -1,
                                MemoryTag.MMAP_UPDATE,
                                fileOpenOpts
                        );
                    }
                } else {
                    MemoryCMR colMem = (MemoryCMR) columns.get(2 * i);
                    colMem.close();
                    assert !colMem.isOpen();

                    if (forWrite || rowCount > 0) {
                        colMem.of(
                                ff,
                                dFile(path.trimTo(pathTrimToLen), columnName, columnNameTxn),
                                dataAppendPageSize,
                                -1,
                                MemoryTag.MMAP_UPDATE,
                                fileOpenOpts
                        );
                    }
                }
                if (forWrite) {
                    if (isVarSize(columnType)) {
                        ColumnType.getDriver(columnType).configureAuxMemMA((MemoryCMARW) columns.get(2 * i));
                    }
                }
            }
        } finally {
            path.trimTo(rootLen);
        }
    }

    private void rebuildIndexes(int partitionIndex, TableRecordMetadata tableMetadata) {
        final long partitionTimestamp = tableWriter.getPartitionTimestamp(partitionIndex);
        int pathTrimToLen = path.size();
        // A COVERING index holds copies of the columns it INCLUDEs, so one that INCLUDEs an updated column is rebuilt
        // along with the updated indexed columns. Its own column moves to a new version first, as theirs did, so the
        // rebuild does not touch the index readers of earlier txns use. Every move comes before every rebuild: an
        // index can INCLUDE a column that moves.
        coveringIndexColumns.clear();
        for (int columnIndex = 0, n = tableMetadata.getColumnCount(); columnIndex < n; columnIndex++) {
            if (includesUpdatedColumn(tableMetadata, columnIndex)
                    && moveIndexedColumnToNewVersion(partitionIndex, columnIndex, tableMetadata)) {
                coveringIndexColumns.add(columnIndex);
            }
        }
        indexBuilder.of(path.trimTo(rootLen));
        for (int i = 0, n = updateColumnIndexes.size(); i < n; i++) {
            int columnIndex = updateColumnIndexes.get(i);
            if (tableMetadata.isColumnIndexed(columnIndex)) {
                CharSequence colName = tableMetadata.getColumnName(columnIndex);
                indexBuilder.reindexAfterUpdate(ff, partitionTimestamp, colName, tableWriter);
            }
        }
        for (int i = 0, n = coveringIndexColumns.size(); i < n; i++) {
            indexBuilder.reindexAfterUpdate(ff, partitionTimestamp, tableMetadata.getColumnName(coveringIndexColumns.getQuick(i)), tableWriter);
        }
        indexBuilder.clear();
        path.trimTo(pathTrimToLen);
    }

    private void removeStaleFile(LPSZ file) {
        if (!ff.removeQuiet(file)) {
            final int errno = ff.errno();
            if (ff.exists(file)) {
                throw CairoException.critical(errno).put("cannot remove stale column file [path=").put(file).put(']');
            }
        }
    }

    /**
     * Under SYNC, makes the column files this update wrote in the partition durable before the commit that names
     * them, data before aux: an aux that became durable before its data could point past the end of the durable
     * data after a power loss. The update writes these files through their mappings, so it flushes them with
     * {@link MemoryCMARW#flushFile(boolean)}, which off Linux writes the mapped pages into the file first. A failed
     * flush is a data-sync failure.
     */
    private void syncUpdatedColumns(int affectedColumnCount) {
        for (int i = 0; i < affectedColumnCount; i++) {
            final MemoryCMARW dstVarMem = dstColumns.get(2 * i + 1);
            if (dstVarMem != null) {
                dstVarMem.flushFile(false);
            }
            dstColumns.get(2 * i).flushFile(false);
        }
    }

    /**
     * Runs one pass of the update: returns the number of rows it updated, {@link #UPDATE_PRE_SCAN_FOUND_PARQUET}
     * when it reached one or more parquet partitions that go back to native first (see {@link #checkPartitionCanUpdate}),
     * or {@link #UPDATE_PRE_SCAN_NO_PARQUET} when a read-only pre-scan found no parquet partitions.
     */
    private long updateRows(
            SqlExecutionContext sqlExecutionContext,
            UpdateOperation op,
            TableToken tableToken,
            boolean allowPreScan,
            long stopAfterRowId
    ) throws SqlException {
        final int tableId = op.getTableId();
        final long tableVersion = op.getTableVersion();
        final RecordCursorFactory factory = op.getFactory();

        // The old column versions of a pass that rolled back stay live.
        purgingOperator.clear();
        rollbackPurgingOperator.clear();
        rollbackCoveringLinks.clear();
        parquetPartitionTimestamps.clear();
        preScanLastRowId = Long.MIN_VALUE;

        // Partition to update
        int partitionIndex = -1;
        boolean hasUncommittedWrites = false;
        boolean committed = false;
        // The timestamps of the first and the last partition the update rewrites. The cursor returns rows in
        // ascending row id order, so the partitions come in ascending timestamp order.
        long rewrittenPartitionTimestampLo = Numbers.LONG_NULL;
        long rewrittenPartitionTimestampHi = Numbers.LONG_NULL;
        boolean isFatalFlushFailure = false;
        try {
            final TableRecordMetadata tableMetadata = tableWriter.getMetadata();

            // Check that table structure hasn't changed between planning and executing the UPDATE
            if (tableMetadata.getTableId() != tableId || tableWriter.getMetadataVersion() != tableVersion) {
                throw TableReferenceOutOfDateException.of(tableToken, tableId, tableMetadata.getTableId(),
                        tableVersion, tableWriter.getMetadataVersion());
            }

            // Select the rows to be updated
            final RecordMetadata updateMetadata = factory.getMetadata();
            final int affectedColumnCount = updateMetadata.getColumnCount();

            // Build index column map from table to update to values returned from the update statement row cursors
            updateColumnIndexes.clear();
            for (int i = 0; i < affectedColumnCount; i++) {
                CharSequence columnName = updateMetadata.getColumnName(i);
                int tableColumnIndex = tableMetadata.getColumnIndex(columnName);
                assert tableColumnIndex >= 0;
                updateColumnIndexes.add(tableColumnIndex);
            }

            // Create update memory list of all columns to be updated
            configureColumns(tableMetadata, affectedColumnCount);

            // Start execution frame by frame
            long rowsUpdated = 0;

            // Update may be queued and requester already disconnected, force check someone still waits for it
            op.forceTestTimeout();
            boolean preScanOnly = false;
            // Row by row updates for now
            // This should happen parallel per file (partition and column)
            PageFrameSequence.enterUntrackedScope();
            try (RecordCursor recordCursor = factory.getCursor(sqlExecutionContext)) {
                final int lastConvertibleParquetIndex = allowPreScan
                        ? findLastConvertibleParquetIndexWithPrecedingNative(tableToken, factory)
                        : -1;
                Record masterRecord = recordCursor.getRecord();

                long prevRow = 0;
                long minRow = -1;
                long lastRowId = Long.MIN_VALUE;
                // The partition of the last row the cursor returned. The pass writes each partition it reaches, until the
                // first parquet one (or skips writing altogether when preScanOnly is active).
                int reachedPartitionIndex = -1;
                while (recordCursor.hasNext()) {
                    long rowId = masterRecord.getUpdateRowId();

                    // Some joins expand results set and returns same row multiple times
                    if (rowId == lastRowId) {
                        continue;
                    }
                    if (rowId < lastRowId) {
                        // We're assuming, but not enforcing the fact that
                        // factory produces rows in incrementing order.
                        throw CairoException.critical(0).put("Update statement generated invalid query plan. Rows are not returned in order.");
                    }
                    lastRowId = rowId;

                    final int rowPartitionIndex = Rows.toPartitionIndex(rowId);
                    final long currentRow = Rows.toLocalRowID(rowId);

                    if (rowPartitionIndex != reachedPartitionIndex) {
                        reachedPartitionIndex = rowPartitionIndex;
                        // Also past the first parquet partition, so the update fails before it converts anything when a
                        // later partition refuses it.
                        checkPartitionCanUpdate(tableToken, rowPartitionIndex);
                        if (tableWriter.isPartitionParquet(rowPartitionIndex)) {
                            // checkPartitionCanUpdate() lets through only a parquet partition that goes back to native.
                            parquetPartitionTimestamps.add(tableWriter.getPartitionTimestamp(rowPartitionIndex));
                        } else if (partitionIndex == -1 && rowPartitionIndex < lastConvertibleParquetIndex) {
                            // A convertible parquet partition exists after this native partition; scan read-only first
                            // to avoid writing, compacting, rolling back, and orphaning version-T files in native
                            // partitions before discovering parquet partitions.
                            preScanOnly = true;
                        }
                    }
                    if (preScanOnly || parquetPartitionTimestamps.size() > 0) {
                        op.testTimeout();
                        continue;
                    }

                    if (rowPartitionIndex != partitionIndex) {
                        rewrittenPartitionTimestampHi = tableWriter.getPartitionTimestamp(rowPartitionIndex);
                        if (rewrittenPartitionTimestampLo == Numbers.LONG_NULL) {
                            rewrittenPartitionTimestampLo = rewrittenPartitionTimestampHi;
                        }
                        if (partitionIndex > -1) {
                            LOG.info()
                                    .$("updating partition [partitionIndex=").$(partitionIndex)
                                    .$(", rowPartitionIndex=").$(rowPartitionIndex)
                                    .$(", rowPartitionTs=").$ts(ColumnType.getTimestampDriver(tableWriter.getTimestampType()), tableWriter.getPartitionTimestamp(rowPartitionIndex))
                                    .$(", affectedColumnCount=").$(affectedColumnCount)
                                    .$(", prevRow=").$(prevRow)
                                    .$(", minRow=").$(minRow)
                                    .I$();

                            finishPartitionUpdate(partitionIndex, affectedColumnCount, prevRow, minRow, tableMetadata);
                        }

                        hasUncommittedWrites = true;
                        // A composite (multi-piece) partition has no row where "live position" and "physical file
                        // position" coincide in general, which this row-by-row streaming rewrite assumes
                        tableWriter.compactPartitionNoCommit(rowPartitionIndex);

                        openColumns(srcColumns, rowPartitionIndex, false);
                        openColumns(dstColumns, rowPartitionIndex, true);

                        partitionIndex = rowPartitionIndex;
                        prevRow = 0;
                        minRow = currentRow;
                    }

                    appendRowUpdate(
                            sqlExecutionContext,
                            rowPartitionIndex,
                            affectedColumnCount,
                            prevRow,
                            currentRow,
                            factory.getMetadata(),
                            masterRecord,
                            minRow
                    );

                    prevRow = currentRow + 1;
                    rowsUpdated++;

                    op.testTimeout();
                    if (rowId == stopAfterRowId) {
                        break;
                    }
                }

                if (parquetPartitionTimestamps.size() > 0) {
                    preScanLastRowId = lastRowId;
                    return UPDATE_PRE_SCAN_FOUND_PARQUET;
                }
                if (preScanOnly) {
                    preScanLastRowId = lastRowId;
                    return UPDATE_PRE_SCAN_NO_PARQUET;
                }
                if (partitionIndex > -1) {
                    finishPartitionUpdate(partitionIndex, affectedColumnCount, prevRow, minRow, tableMetadata);
                }
            } finally {
                PageFrameSequence.leaveUntrackedScope();
                Misc.freeObjList(srcColumns);
                Misc.freeObjList(dstColumns);
                // todo: we are opening columns incrementally, e.g. if we don't have enough objects
                //   but here we're always clearing columns, making incremental "open" pointless
                //   perhaps we should keep N column object max to kick around ?
                srcColumns.clear();
                dstColumns.clear();
            }

            if (partitionIndex > -1) {
                op.forceTestTimeout();
                final long committedTxnBefore = tableWriter.getCommittedTxn();
                try {
                    tableWriter.commit();
                    committed = true;
                } finally {
                    if (tableWriter.getCommittedTxn() != committedTxnBefore) {
                        committed = true;
                        tableWriter.recordCommittedChangedPartitionTimestamps(
                                rewrittenPartitionTimestampLo,
                                rewrittenPartitionTimestampHi
                        );
                    }
                }
                tableWriter.openLastPartition();
                purgingOperator.purge(
                        path.trimTo(rootLen),
                        tableWriter.getTableToken(),
                        tableWriter.getMetadata().getTimestampType(),
                        tableWriter.getPartitionBy(),
                        tableWriter.checkScoreboardHasReadersBeforeLastCommittedTxn()
                                || tableWriter.isCheckpointInProgress(),
                        tableWriter.getTruncateVersion(),
                        tableWriter.getTxn()
                );
            }

            LOG.info().$("update finished [table=").$(tableToken)
                    .$(", instance=").$(op.getCorrelationId())
                    .$(", updated=").$(rowsUpdated)
                    .$(", txn=").$(tableWriter.getTxn())
                    .I$();

            return rowsUpdated;
        } catch (Throwable th) {
            isFatalFlushFailure = sqlExecutionContext.getCairoEngine().isDataSyncFailureFatal(th);
            if (isFatalFlushFailure) {
                // Rollback would only replace this failure with a refusal from the poisoned engine.
                tableWriter.markDistressed();
                sqlExecutionContext.getCairoEngine().handleDataSyncFailure(th);
            }
            throw th;
        } finally {
            try {
                if ((partitionIndex > -1 || hasUncommittedWrites) && !committed && !isFatalFlushFailure) {
                    // Rollback without draining commandQueue BEFORE unlinking covering sidecars so
                    // columnVersionWriter reverts every moved column (including chained covering
                    // indexes) back to its committed version. Otherwise unlinkCoveringSidecars
                    // reads uncommitted .pk.<T> files (which may throw and skip rollback) and
                    // unlinks the wrong version path, leaving committed-version sidecar links behind.
                    tableWriter.rollbackNoCommands();
                    for (int i = 0, n = rollbackCoveringLinks.size(); i < n; i += 4) {
                        final int columnIndex = (int) rollbackCoveringLinks.getQuick(i);
                        try {
                            tableWriter.unlinkCoveringSidecars(
                                    columnIndex,
                                    rollbackCoveringLinks.getQuick(i + 1),
                                    rollbackCoveringLinks.getQuick(i + 2),
                                    rollbackCoveringLinks.getQuick(i + 3)
                            );
                        } catch (Throwable unlinkTh) {
                            // Keep the UPDATE failure (or retry return) as the reported outcome, and still
                            // unlink remaining partitions and purge uncommitted files.
                            LOG.error().$("could not remove covering index links of failed UPDATE [table=").$(tableWriter.getTableToken())
                                    .$(", columnIndex=").$(columnIndex)
                                    .$(", error=").$(unlinkTh).I$();
                        }
                    }
                    rollbackPurgingOperator.removeFiles(
                            path.trimTo(rootLen),
                            tableWriter.getMetadata().getTimestampType(),
                            tableWriter.getPartitionBy()
                    );
                }
            } finally {
                rollbackCoveringLinks.clear();
                rollbackPurgingOperator.clear();
            }
        }
    }
}
