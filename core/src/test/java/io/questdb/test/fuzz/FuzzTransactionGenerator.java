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

package io.questdb.test.fuzz;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetEncoding;
import io.questdb.std.IntList;
import io.questdb.std.LongHashSet;
import io.questdb.std.LongList;
import io.questdb.std.ObjHashSet;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;

public class FuzzTransactionGenerator {
    private static final int MAX_ANCHORS = 32;
    private static final int MAX_COLUMNS = 200;

    /**
     * Generates fuzz transactions. <code>minTimestamp</code> and <code>maxTimestamp</code>
     * are in the native unit of the table's designated timestamp (micros or nanos).
     */
    public static ObjList<FuzzTransaction> generateSet(
            long initialRowCount,
            TableRecordMetadata sequencerMetadata,
            TableMetadata tableMetadata,
            Rnd rnd,
            long minTimestamp,
            long maxTimestamp,
            int rowCount,
            int transactionCount,
            boolean o3,
            double probabilityOfCancelRow,
            double probabilityOfUnassignedColumnValue,
            double probabilityOfAssigningNull,
            double probabilityOfTransactionRollback,
            double probabilityOfAddingNewColumn,
            double probabilityOfRemovingColumn,
            double probabilityOfRenamingColumn,
            double probabilityOfColumnTypeChange,
            double probabilityOfDataInsert,
            double probabilityOfSameTimestamp,
            double probabilityOfDropPartition,
            double probabilityOfConvertPartitionToParquet,
            double probabilityOfConvertPartitionToNative,
            double probabilityOfTruncate,
            double probabilityOfDropTable,
            double probabilityOfSetTtl,
            double replaceInsertProb,
            double probabilityOfSymbolAccessValidation,
            double probabilityOfQuery,
            int maxStrLenForStrColumns,
            String[] symbols,
            int metaVersion,
            double probabilityOfSetParquetEncoding,
            double probabilityOfAddCoveringIndex,
            double probabilityOfSetTableFormat,
            double probabilityOfVacuum
    ) {
        return generateSet(
                initialRowCount,
                sequencerMetadata,
                tableMetadata,
                rnd,
                minTimestamp,
                maxTimestamp,
                rowCount,
                transactionCount,
                o3,
                probabilityOfCancelRow,
                probabilityOfUnassignedColumnValue,
                probabilityOfAssigningNull,
                probabilityOfTransactionRollback,
                probabilityOfAddingNewColumn,
                probabilityOfRemovingColumn,
                probabilityOfRenamingColumn,
                probabilityOfColumnTypeChange,
                probabilityOfDataInsert,
                probabilityOfSameTimestamp,
                probabilityOfDropPartition,
                probabilityOfConvertPartitionToParquet,
                probabilityOfConvertPartitionToNative,
                probabilityOfTruncate,
                probabilityOfDropTable,
                probabilityOfSetTtl,
                replaceInsertProb,
                probabilityOfSymbolAccessValidation,
                probabilityOfQuery,
                maxStrLenForStrColumns,
                symbols,
                metaVersion,
                probabilityOfSetParquetEncoding,
                probabilityOfAddCoveringIndex,
                0.0,
                probabilityOfSetTableFormat,
                probabilityOfVacuum,
                0.0,
                false
        );
    }

    /**
     * {@code isNoSentinelTypeChangeEnabled} makes the first column type change after the first CONVERT TO
     * PARQUET change a STRING, SYMBOL or VARCHAR column to BOOLEAN, BYTE or SHORT, lazily on the parquet
     * partition, and lets BOOLEAN, BYTE and SHORT columns change to text. Those types read their column
     * top as 0 or false; the change back to text shows whether CONVERT TO NATIVE and the ALTER COLUMN TYPE
     * pre-pass kept the top, as the non-WAL twin does. Until the text to BOOLEAN, BYTE or SHORT change, no
     * type change or DROP COLUMN removes the last text column.
     * <p>
     * That change back also shows every other place where the WAL tables and the twin hold the top rows
     * differently, so the generator keeps those out. A native O3 merge and an in-place parquet update
     * write the top rows of these types as 0 or false at points that differ between the tables: the
     * generator writes every row in order and converts to parquet only the partitions before the one taking
     * writes, and the caller applies the WAL with one writer, which keeps that order. A parquet to native
     * conversion stores the top of a text column from the start of its first row group with data, the
     * rows after it as NULL values, which a change to BOOLEAN, BYTE or SHORT turns into 0 or false: the
     * text to BOOLEAN, BYTE or SHORT change comes once, before any partition goes back to native.
     * <p>
     * A backfill is an O3 block clustered at a random point behind the run's front, cutting older days into splits
     * and pieces. A zero {@code probabilityOfBackfill} draws nothing from {@code rnd}, keeping old runs reproducible.
     */
    public static ObjList<FuzzTransaction> generateSet(
            long initialRowCount,
            TableRecordMetadata sequencerMetadata,
            TableMetadata tableMetadata,
            Rnd rnd,
            long minTimestamp,
            long maxTimestamp,
            int rowCount,
            int transactionCount,
            boolean o3,
            double probabilityOfCancelRow,
            double probabilityOfUnassignedColumnValue,
            double probabilityOfAssigningNull,
            double probabilityOfTransactionRollback,
            double probabilityOfAddingNewColumn,
            double probabilityOfRemovingColumn,
            double probabilityOfRenamingColumn,
            double probabilityOfColumnTypeChange,
            double probabilityOfDataInsert,
            double probabilityOfSameTimestamp,
            double probabilityOfDropPartition,
            double probabilityOfConvertPartitionToParquet,
            double probabilityOfConvertPartitionToNative,
            double probabilityOfTruncate,
            double probabilityOfDropTable,
            double probabilityOfSetTtl,
            double replaceInsertProb,
            double probabilityOfSymbolAccessValidation,
            double probabilityOfQuery,
            int maxStrLenForStrColumns,
            String[] symbols,
            int metaVersion,
            double probabilityOfSetParquetEncoding,
            double probabilityOfAddCoveringIndex,
            double probabilityOfDropIndex,
            double probabilityOfSetTableFormat,
            double probabilityOfVacuum,
            double probabilityOfBackfill,
            boolean isNoSentinelTypeChangeEnabled
    ) {
        return generateSet(
                initialRowCount,
                sequencerMetadata,
                tableMetadata,
                rnd,
                minTimestamp,
                maxTimestamp,
                rowCount,
                transactionCount,
                o3,
                probabilityOfCancelRow,
                probabilityOfUnassignedColumnValue,
                probabilityOfAssigningNull,
                probabilityOfTransactionRollback,
                probabilityOfAddingNewColumn,
                probabilityOfRemovingColumn,
                probabilityOfRenamingColumn,
                probabilityOfColumnTypeChange,
                probabilityOfDataInsert,
                probabilityOfSameTimestamp,
                probabilityOfDropPartition,
                probabilityOfConvertPartitionToParquet,
                probabilityOfConvertPartitionToNative,
                probabilityOfTruncate,
                probabilityOfDropTable,
                probabilityOfSetTtl,
                replaceInsertProb,
                probabilityOfSymbolAccessValidation,
                probabilityOfQuery,
                maxStrLenForStrColumns,
                symbols,
                metaVersion,
                probabilityOfSetParquetEncoding,
                probabilityOfAddCoveringIndex,
                probabilityOfDropIndex,
                probabilityOfSetTableFormat,
                probabilityOfVacuum,
                probabilityOfBackfill,
                isNoSentinelTypeChangeEnabled,
                false,
                null
        );
    }

    /**
     * {@link #generateSet} that, with {@code isNoSentinelWideningEnabled}, changes BYTE and SHORT columns to types with
     * NULL, see {@link FuzzChangeColumnTypeOperation#generateNoSentinelWidening}, and adds their names to
     * {@code widenedColumns}. A quarter into the run it converts every day before the one taking writes to native and
     * adds a BYTE or SHORT column, whose column top covers the rows written so far. The rows written later hold values,
     * the late rows that cut older days into splits and pieces included, and no CONVERT PARTITION runs until, three
     * quarters into the run, it converts every day before the one taking writes to parquet and widens a BYTE or SHORT
     * column: a converted day can hold the values of one folder or piece ahead of the column top of the next in one
     * row group, and the WAL tables apply the change lazily on it. After that half of the column type changes widen a
     * BYTE or SHORT column, and no other change alters a column of these types.
     * <p>
     * Only the WAL tables convert partitions, and their merges cover other rows than the twin's commits, so the
     * non-WAL twin and the WAL tables can disagree on which rows of these columns are a column top and which hold a
     * stored 0: the caller compares NULL and the converted 0 of a widened column as one value, see
     * FuzzRunner.setNoSentinelWideningChecked().
     */
    public static ObjList<FuzzTransaction> generateSet(
            long initialRowCount,
            TableRecordMetadata sequencerMetadata,
            TableMetadata tableMetadata,
            Rnd rnd,
            long minTimestamp,
            long maxTimestamp,
            int rowCount,
            int transactionCount,
            boolean o3,
            double probabilityOfCancelRow,
            double probabilityOfUnassignedColumnValue,
            double probabilityOfAssigningNull,
            double probabilityOfTransactionRollback,
            double probabilityOfAddingNewColumn,
            double probabilityOfRemovingColumn,
            double probabilityOfRenamingColumn,
            double probabilityOfColumnTypeChange,
            double probabilityOfDataInsert,
            double probabilityOfSameTimestamp,
            double probabilityOfDropPartition,
            double probabilityOfConvertPartitionToParquet,
            double probabilityOfConvertPartitionToNative,
            double probabilityOfTruncate,
            double probabilityOfDropTable,
            double probabilityOfSetTtl,
            double replaceInsertProb,
            double probabilityOfSymbolAccessValidation,
            double probabilityOfQuery,
            int maxStrLenForStrColumns,
            String[] symbols,
            int metaVersion,
            double probabilityOfSetParquetEncoding,
            double probabilityOfAddCoveringIndex,
            double probabilityOfDropIndex,
            double probabilityOfSetTableFormat,
            double probabilityOfVacuum,
            double probabilityOfBackfill,
            boolean isNoSentinelTypeChangeEnabled,
            boolean isNoSentinelWideningEnabled,
            @Nullable ObjHashSet<String> widenedColumns
    ) {
        return generateSet(
                initialRowCount,
                sequencerMetadata,
                tableMetadata,
                rnd,
                minTimestamp,
                maxTimestamp,
                rowCount,
                transactionCount,
                o3,
                probabilityOfCancelRow,
                probabilityOfUnassignedColumnValue,
                probabilityOfAssigningNull,
                probabilityOfTransactionRollback,
                probabilityOfAddingNewColumn,
                probabilityOfRemovingColumn,
                probabilityOfRenamingColumn,
                probabilityOfColumnTypeChange,
                probabilityOfDataInsert,
                probabilityOfSameTimestamp,
                probabilityOfDropPartition,
                probabilityOfConvertPartitionToParquet,
                probabilityOfConvertPartitionToNative,
                probabilityOfTruncate,
                probabilityOfDropTable,
                probabilityOfSetTtl,
                replaceInsertProb,
                probabilityOfSymbolAccessValidation,
                probabilityOfQuery,
                maxStrLenForStrColumns,
                symbols,
                metaVersion,
                probabilityOfSetParquetEncoding,
                probabilityOfAddCoveringIndex,
                probabilityOfDropIndex,
                probabilityOfSetTableFormat,
                probabilityOfVacuum,
                probabilityOfBackfill,
                isNoSentinelTypeChangeEnabled,
                isNoSentinelWideningEnabled,
                widenedColumns,
                0.0,
                0.0
        );
    }

    /**
     * {@link #generateSet} that, with a non-zero {@code probabilityOfDetachAttach}, detaches a day before the one
     * taking writes and attaches it back, see {@link FuzzDetachAttachPartitionOperation}, and with a non-zero
     * {@code probabilityOfDropNewestPartitions}, drops every partition from the day taking writes or the one before it
     * on, or every partition there is. The next data block writes the dropped days again, up to the front. A DROP that
     * removes the newest partition moves the partition the columns were added at back to the new newest one, and that
     * block creates partitions before the old one. Zero probabilities draw nothing from {@code rnd}, keeping old runs
     * reproducible.
     * <p>
     * A table that drops its replace ranges ahead of time cannot follow a DETACH: the non-WAL table the test compares
     * the WAL tables with leaves out the rows a later replace commit removes, so it can lack a partition or have
     * another active one, where the WAL table has one to detach. A run that detaches takes no replace commits.
     */
    public static ObjList<FuzzTransaction> generateSet(
            long initialRowCount,
            TableRecordMetadata sequencerMetadata,
            TableMetadata tableMetadata,
            Rnd rnd,
            long minTimestamp,
            long maxTimestamp,
            int rowCount,
            int transactionCount,
            boolean o3,
            double probabilityOfCancelRow,
            double probabilityOfUnassignedColumnValue,
            double probabilityOfAssigningNull,
            double probabilityOfTransactionRollback,
            double probabilityOfAddingNewColumn,
            double probabilityOfRemovingColumn,
            double probabilityOfRenamingColumn,
            double probabilityOfColumnTypeChange,
            double probabilityOfDataInsert,
            double probabilityOfSameTimestamp,
            double probabilityOfDropPartition,
            double probabilityOfConvertPartitionToParquet,
            double probabilityOfConvertPartitionToNative,
            double probabilityOfTruncate,
            double probabilityOfDropTable,
            double probabilityOfSetTtl,
            double replaceInsertProb,
            double probabilityOfSymbolAccessValidation,
            double probabilityOfQuery,
            int maxStrLenForStrColumns,
            String[] symbols,
            int metaVersion,
            double probabilityOfSetParquetEncoding,
            double probabilityOfAddCoveringIndex,
            double probabilityOfDropIndex,
            double probabilityOfSetTableFormat,
            double probabilityOfVacuum,
            double probabilityOfBackfill,
            boolean isNoSentinelTypeChangeEnabled,
            boolean isNoSentinelWideningEnabled,
            @Nullable ObjHashSet<String> widenedColumns,
            double probabilityOfDetachAttach,
            double probabilityOfDropNewestPartitions
    ) {
        Assert.assertFalse("no-sentinel type changes need in-order writes", isNoSentinelTypeChangeEnabled && o3);
        Assert.assertTrue("DETACH and ATTACH take no replace commits", probabilityOfDetachAttach == 0 || replaceInsertProb == 0);
        Assert.assertTrue(
                "the writes after a DROP of the newest partitions go behind the front, no-sentinel changes need them in order",
                probabilityOfDropNewestPartitions == 0 || !(isNoSentinelTypeChangeEnabled || isNoSentinelWideningEnabled)
        );
        ObjList<FuzzTransaction> transactionList = new ObjList<>();
        int waitBarrierVersion = 0;
        RecordMetadata meta = deepMetadataCopyOf(sequencerMetadata, tableMetadata);
        final TimestampDriver timestampDriver = ColumnType.getTimestampDriver(
                sequencerMetadata != null ? sequencerMetadata.getTimestampType() : ColumnType.TIMESTAMP_MICRO
        );
        // the length of one partition; the tables have fixed-length partitions: DAY, HOUR or a sub-hour size
        final long partitionDuration = partitionDuration(timestampDriver, tableMetadata);
        final int partitionBy = tableMetadata != null ? tableMetadata.getPartitionBy() : PartitionBy.DAY;
        // DETACH/ATTACH and the newest-partitions DROP work on days, each of which starts a partition
        final long oneDay = timestampDriver.fromDays(1);
        final ReplaceWindowPicker replaceWindowPicker = new ReplaceWindowPicker(timestampDriver, partitionDuration);

        long lastTimestamp = minTimestamp;

        double sumOfProbabilities = probabilityOfAddingNewColumn
                + probabilityOfRemovingColumn
                + probabilityOfRenamingColumn
                + probabilityOfColumnTypeChange
                + probabilityOfTruncate
                + probabilityOfDropPartition
                + probabilityOfConvertPartitionToParquet
                + probabilityOfConvertPartitionToNative
                + probabilityOfAddCoveringIndex
                + probabilityOfDropIndex
                + probabilityOfDetachAttach
                + probabilityOfDropNewestPartitions
                + probabilityOfDataInsert
                + probabilityOfSymbolAccessValidation
                + probabilityOfQuery
                + probabilityOfSetTableFormat
                + probabilityOfSetParquetEncoding;
        probabilityOfAddingNewColumn = probabilityOfAddingNewColumn / sumOfProbabilities;
        probabilityOfRemovingColumn = probabilityOfRemovingColumn / sumOfProbabilities;
        probabilityOfRenamingColumn = probabilityOfRenamingColumn / sumOfProbabilities;
        probabilityOfColumnTypeChange = probabilityOfColumnTypeChange / sumOfProbabilities;
        probabilityOfTruncate = probabilityOfTruncate / sumOfProbabilities;
        probabilityOfDropPartition = probabilityOfDropPartition / sumOfProbabilities;
        probabilityOfConvertPartitionToParquet = probabilityOfConvertPartitionToParquet / sumOfProbabilities;
        probabilityOfConvertPartitionToNative = probabilityOfConvertPartitionToNative / sumOfProbabilities;
        probabilityOfAddCoveringIndex = probabilityOfAddCoveringIndex / sumOfProbabilities;
        probabilityOfDropIndex = probabilityOfDropIndex / sumOfProbabilities;
        probabilityOfDetachAttach = probabilityOfDetachAttach / sumOfProbabilities;
        probabilityOfDropNewestPartitions = probabilityOfDropNewestPartitions / sumOfProbabilities;
        probabilityOfSymbolAccessValidation = probabilityOfSymbolAccessValidation / sumOfProbabilities;
        probabilityOfQuery = probabilityOfQuery / sumOfProbabilities;
        probabilityOfSetParquetEncoding = probabilityOfSetParquetEncoding / sumOfProbabilities;
        probabilityOfSetTableFormat = probabilityOfSetTableFormat / sumOfProbabilities;
        // effectively, probabilityOfDataInsert is as follows, but we don't need this value:
        // probabilityOfDataInsert = probabilityOfDataInsert / sumOfProbabilities;

        // To prevent long loops of cancelling rows, limit max probability of cancelling rows
        probabilityOfCancelRow = Math.min(probabilityOfCancelRow, 0.3);

        // Reduce some random parameters if there is too much data so test can finish in reasonable time
        transactionCount = Math.max(Math.min(transactionCount, 1_500_000 / rowCount), 3);

        // Decide if drop will be generated
        boolean generateTableDrop = rnd.nextDouble() < probabilityOfDropTable;
        int tableDropIteration = generateTableDrop ? rnd.nextInt(transactionCount) : -1;
        if (generateTableDrop) {
            transactionCount++;
        }

        // Decide if TTL will be set
        boolean generateSetTtl = rnd.nextDouble() < probabilityOfSetTtl;
        int setTtlIteration = generateSetTtl ? rnd.nextInt(transactionCount) : -1;
        if (generateSetTtl) {
            transactionCount++;
        }

        // Decide if SET PARQUET ENCODING will be generated
        boolean generateSetParquetEncoding = rnd.nextDouble() < probabilityOfSetParquetEncoding;
        int setParquetEncodingIteration = generateSetParquetEncoding ? rnd.nextInt(transactionCount) : -1;
        if (generateSetParquetEncoding) {
            transactionCount++;
        }

        // Decide if SET FORMAT PARQUET|NATIVE will be generated
        boolean generateSetTableFormat = rnd.nextDouble() < probabilityOfSetTableFormat;
        int setTableFormatIteration = generateSetTableFormat ? rnd.nextInt(transactionCount) : -1;
        if (generateSetTableFormat) {
            transactionCount++;
        }

        long estimatedTotalRows = rowCount + initialRowCount;
        // see the javadoc: the first type change after the first CONVERT TO PARQUET changes text to BOOLEAN,
        // BYTE or SHORT, unless a CONVERT TO NATIVE comes first
        boolean isTextToNoSentinelChangeDue = false;
        boolean isTextToNoSentinelChangeSpent = !isNoSentinelTypeChangeEnabled;
        // see the javadoc: a quarter into the run the generator adds a BYTE or SHORT column, and three quarters into the
        // run it widens it, with no CONVERT PARTITION between the two
        Assert.assertTrue("widening needs a sink for the widened columns", !isNoSentinelWideningEnabled || widenedColumns != null);
        if (isNoSentinelWideningEnabled) {
            // the two take iterations of their own
            transactionCount += 2;
        }
        final int noSentinelColumnIteration = isNoSentinelWideningEnabled ? transactionCount / 4 : Integer.MAX_VALUE;
        final int noSentinelWideningIteration = isNoSentinelWideningEnabled ? transactionCount * 3 / 4 : Integer.MAX_VALUE;
        boolean isNoSentinelColumnAdded = !isNoSentinelWideningEnabled;
        boolean isNoSentinelWideningSpent = !isNoSentinelWideningEnabled;
        // the column added a quarter into the run, which the widening three quarters into the run changes
        String noSentinelColumnName = null;

        // Anchor some O3 blocks near earlier timestamps to exercise collisions and adjacent writes.
        final double probabilityOfAnchoredBlock = o3 && rnd.nextBoolean() ? 0.3 * rnd.nextDouble() : 0;
        final LongList anchors = new LongList();
        long lastAnchor = Long.MIN_VALUE;
        long pendingCollisionTs = Long.MIN_VALUE;
        // the days detached so far, see generateDetachAttachPartition()
        final LongHashSet detachedDays = new LongHashSet();
        // the lowest timestamp the run wrote: a DROP of every partition writes them again from before it
        long lowestTimestamp = minTimestamp;
        // where the next data block writes the partitions a DROP of the newest ones removed again, up to the front
        long refillTimestamp = Long.MIN_VALUE;

        for (int i = 0; i < transactionCount; i++) {
            if (probabilityOfVacuum > 0 && rnd.nextDouble() < probabilityOfVacuum) {
                FuzzTransaction transaction = new FuzzTransaction();
                transaction.operationList.add(new FuzzVacuumOperation());
                transaction.structureVersion = metaVersion;
                transaction.waitBarrierVersion = waitBarrierVersion;
                // VACUUM changes no rows or metadata and must not add a sequencer transaction.
                transaction.rollback = true;
                transactionList.add(transaction);
            }
            if (i == tableDropIteration) {
                generateTableDropCreate(transactionList, metaVersion, waitBarrierVersion++);
                metaVersion = 0;
                continue;
            }
            if (i == setTtlIteration) {
                generateSetTtl(transactionList, metaVersion, waitBarrierVersion++, rnd, timestampDriver, partitionDuration);
                continue;
            }

            Assert.assertNotNull(meta);

            if (i == setParquetEncodingIteration) {
                if (generateSetParquetEncoding(transactionList, metaVersion, waitBarrierVersion, rnd, meta)) {
                    waitBarrierVersion++;
                }
                continue;
            }
            if (i == setTableFormatIteration) {
                generateSetTableFormat(transactionList, metaVersion, waitBarrierVersion++, rnd);
                continue;
            }
            if (!isNoSentinelColumnAdded && i >= noSentinelColumnIteration && getNonDeletedColumnCount(meta) < MAX_COLUMNS) {
                // the days go back to native, so that the late rows after the column cut them into splits and
                // pieces; its column top covers the rows written so far, and later rows hold values
                isNoSentinelColumnAdded = true;
                waitBarrierVersion = generateConvertEveryDay(transactionList, metaVersion, waitBarrierVersion, minTimestamp, lastTimestamp, partitionDuration, false);
                meta = generateAddColumn(transactionList, metaVersion++, waitBarrierVersion++, rnd, meta, rnd.nextBoolean() ? ColumnType.BYTE : ColumnType.SHORT);
                noSentinelColumnName = meta.getColumnName(meta.getColumnCount() - 1);
                continue;
            }
            if (!isNoSentinelWideningSpent && isNoSentinelColumnAdded && i >= noSentinelWideningIteration) {
                isNoSentinelWideningSpent = true;
                // the days the late rows cut into splits and pieces go to parquet, which the widening then reads
                waitBarrierVersion = generateConvertEveryDay(transactionList, metaVersion, waitBarrierVersion, minTimestamp, lastTimestamp, partitionDuration, true);
                final RecordMetadata wideningMeta = FuzzChangeColumnTypeOperation.generateNoSentinelWidening(
                        transactionList,
                        estimatedTotalRows,
                        metaVersion,
                        waitBarrierVersion,
                        rnd,
                        meta,
                        widenedColumns,
                        noSentinelColumnName
                );
                if (wideningMeta != null) {
                    meta = wideningMeta;
                    metaVersion++;
                    waitBarrierVersion++;
                    continue;
                }
            }
            final double rndDouble = rnd.nextDouble();
            double aggregateProbability = 0;
            boolean wantSomething = false;

            aggregateProbability += probabilityOfAddingNewColumn;
            boolean wantToAddNewColumn = rndDouble < aggregateProbability;
            wantSomething |= wantToAddNewColumn;

            aggregateProbability += probabilityOfRemovingColumn;
            boolean wantToRemoveColumn = !wantSomething && rndDouble < aggregateProbability;
            wantSomething |= wantToRemoveColumn;

            aggregateProbability += probabilityOfRenamingColumn;
            boolean wantToRenameColumn = !wantSomething && rndDouble < aggregateProbability;
            wantSomething |= wantToRenameColumn;

            aggregateProbability += probabilityOfColumnTypeChange;
            boolean wantToChangeColumnType = !wantSomething && rndDouble < aggregateProbability;
            wantSomething |= wantToChangeColumnType;

            aggregateProbability += probabilityOfTruncate;
            boolean wantToTruncateTable = !wantSomething && rndDouble < aggregateProbability;
            wantSomething |= wantToTruncateTable;

            aggregateProbability += probabilityOfSymbolAccessValidation;
            boolean wantToValidateSymbolAccess = !wantSomething && rndDouble < aggregateProbability;
            wantSomething |= wantToValidateSymbolAccess;

            aggregateProbability += probabilityOfQuery;
            boolean wantToQuery = !wantSomething && rndDouble < aggregateProbability;
            wantSomething |= wantToQuery;

            aggregateProbability += probabilityOfDropPartition;
            boolean wantToDropPartition = !wantSomething && rndDouble < aggregateProbability;
            wantSomething |= wantToDropPartition;

            aggregateProbability += probabilityOfConvertPartitionToParquet;
            boolean wantToConvertPartitionToParquet = !wantSomething && rndDouble < aggregateProbability;
            wantSomething |= wantToConvertPartitionToParquet;

            aggregateProbability += probabilityOfConvertPartitionToNative;
            boolean wantToConvertPartitionToNative = !wantSomething && rndDouble < aggregateProbability;
            wantSomething |= wantToConvertPartitionToNative;

            aggregateProbability += probabilityOfAddCoveringIndex;
            boolean wantToAddCoveringIndex = !wantSomething && rndDouble < aggregateProbability;
            wantSomething |= wantToAddCoveringIndex;

            aggregateProbability += probabilityOfDropIndex;
            boolean wantToDropIndex = !wantSomething && rndDouble < aggregateProbability;
            wantSomething |= wantToDropIndex;

            aggregateProbability += probabilityOfDetachAttach;
            boolean wantToDetachAttach = !wantSomething && rndDouble < aggregateProbability;
            wantSomething |= wantToDetachAttach;

            aggregateProbability += probabilityOfDropNewestPartitions;
            boolean wantToDropNewestPartitions = !wantSomething && rndDouble < aggregateProbability;

            if (wantToRemoveColumn) {
                RecordMetadata newTableMetadata = generateDropColumn(transactionList, metaVersion, waitBarrierVersion, rnd, meta, !isTextToNoSentinelChangeSpent);
                if (newTableMetadata != null) {
                    // Sometimes there is nothing to remove
                    metaVersion++;
                    waitBarrierVersion++;
                    meta = newTableMetadata;
                }
            } else if (wantToRenameColumn) {
                RecordMetadata newTableMetadata = generateRenameColumn(transactionList, metaVersion, waitBarrierVersion, rnd, meta);
                if (newTableMetadata != null) {
                    // Sometimes there is nothing to rename
                    metaVersion++;
                    waitBarrierVersion++;
                    meta = newTableMetadata;
                }
            } else if (wantToTruncateTable) {
                generateTruncateTable(transactionList, metaVersion, waitBarrierVersion++);
            } else if (wantToDropPartition) {
                generateDropPartition(transactionList, metaVersion, waitBarrierVersion++, lastTimestamp, partitionDuration, rnd);
            } else if (wantToConvertPartitionToParquet && (!isNoSentinelColumnAdded || isNoSentinelWideningSpent)) {
                // between the added column and the widening the days stay native, see the javadoc
                final long cutoffTimestamp = generateConvertPartitionToParquet(
                        transactionList,
                        metaVersion,
                        waitBarrierVersion++,
                        minTimestamp,
                        lastTimestamp,
                        partitionDuration,
                        rnd,
                        isNoSentinelTypeChangeEnabled
                );
                // the partition of the cutoff has rows when its day is not before the first day of data
                isTextToNoSentinelChangeDue |= !isTextToNoSentinelChangeSpent
                        && cutoffTimestamp - cutoffTimestamp % partitionDuration >= minTimestamp - minTimestamp % partitionDuration;
            } else if (wantToConvertPartitionToNative && !isTextToNoSentinelChangeDue && (!isNoSentinelColumnAdded || isNoSentinelWideningSpent)) {
                // waits for the due text to BOOLEAN, BYTE or SHORT change, and for the widening after the added column
                generateConvertPartitionToNative(transactionList, metaVersion, waitBarrierVersion++, minTimestamp, lastTimestamp, partitionDuration, rnd);
            } else if (wantToAddCoveringIndex) {
                if (generateAddCoveringIndex(transactionList, metaVersion, waitBarrierVersion, rnd, meta)) {
                    waitBarrierVersion++;
                }
            } else if (wantToDropIndex) {
                generateDropIndex(transactionList, metaVersion, waitBarrierVersion, rnd, meta);
            } else if (wantToDetachAttach) {
                final int transactionCountBefore = transactionList.size();
                final long dropFrom = generateDetachAttachPartition(
                        transactionList,
                        metaVersion,
                        waitBarrierVersion,
                        lowestTimestamp,
                        lastTimestamp,
                        oneDay,
                        partitionBy,
                        rnd,
                        detachedDays
                );
                if (transactionList.size() > transactionCountBefore) {
                    waitBarrierVersion++;
                    // a DROP from past the front removes no rows to write again
                    if (dropFrom < lastTimestamp) {
                        refillTimestamp = dropFrom;
                    }
                }
            } else if (wantToDropNewestPartitions) {
                refillTimestamp = generateDropNewestPartitions(transactionList, metaVersion, waitBarrierVersion++, lowestTimestamp, lastTimestamp, oneDay, rnd);
            } else if (wantToAddNewColumn && getNonDeletedColumnCount(meta) < MAX_COLUMNS) {
                meta = generateAddColumn(transactionList, metaVersion++, waitBarrierVersion++, rnd, meta);
            } else if (wantToChangeColumnType && FuzzChangeColumnTypeOperation.canChangeColumnType(meta)) {
                RecordMetadata textToNoSentinelMeta = null;
                if (isTextToNoSentinelChangeDue) {
                    isTextToNoSentinelChangeDue = false;
                    isTextToNoSentinelChangeSpent = true;
                    textToNoSentinelMeta = FuzzChangeColumnTypeOperation.generateTextToNoSentinelChange(transactionList, metaVersion, waitBarrierVersion, rnd, meta);
                }
                // after the due widening, half of the type changes widen a BYTE or SHORT column, if there is one
                final RecordMetadata wideningMeta = textToNoSentinelMeta == null && isNoSentinelWideningSpent && isNoSentinelWideningEnabled && rnd.nextBoolean()
                        ? FuzzChangeColumnTypeOperation.generateNoSentinelWidening(transactionList, estimatedTotalRows, metaVersion, waitBarrierVersion, rnd, meta, widenedColumns)
                        : null;
                if (textToNoSentinelMeta != null || wideningMeta != null) {
                    meta = textToNoSentinelMeta != null ? textToNoSentinelMeta : wideningMeta;
                    metaVersion++;
                    waitBarrierVersion++;
                } else if (rnd.nextInt(5) != 0 ||
                        !FuzzChangeSymbolCapacityOperation.generateSymbolCapacityChange(
                                transactionList,
                                metaVersion,
                                waitBarrierVersion,
                                rnd,
                                meta
                        )) {
                    // a symbol capacity change takes 20% of the others; if it was not generated, generate a
                    // column type change
                    if (isNoSentinelWideningEnabled) {
                        // only a widening changes a column without a NULL sentinel, see the javadoc
                        final RecordMetadata changedMeta = FuzzChangeColumnTypeOperation.generateColumnTypeChange(transactionList, estimatedTotalRows, metaVersion, waitBarrierVersion, rnd, meta, true, false, !isTextToNoSentinelChangeSpent);
                        if (changedMeta != null) {
                            meta = changedMeta;
                            metaVersion++;
                            waitBarrierVersion++;
                        }
                    } else {
                        meta = FuzzChangeColumnTypeOperation.generateColumnTypeChange(transactionList, estimatedTotalRows, metaVersion++, waitBarrierVersion++, rnd, meta, false, isNoSentinelTypeChangeEnabled, !isTextToNoSentinelChangeSpent);
                    }
                }
            } else if (wantToValidateSymbolAccess) {
                FuzzTransaction transaction = new FuzzTransaction();
                transaction.operationList.add(new FuzzValidateSymbolFilterOperation(symbols));
                transaction.structureVersion = metaVersion;
                transaction.waitBarrierVersion = waitBarrierVersion;
                // Indicate that this operation will not add a seqTxn
                transaction.rollback = true;
                transactionList.add(transaction);
            } else if (wantToQuery) {
                FuzzTransaction transaction = new FuzzTransaction();
                final int limit = (rnd.nextBoolean() ? 1 : -1) * (1 + rnd.nextInt(1000));
                transaction.operationList.add(new FuzzQueryOperation(limit));
                transaction.structureVersion = metaVersion;
                transaction.waitBarrierVersion = waitBarrierVersion;
                transactionList.add(transaction);
            } else {
                // generate row set
                int blockRows = rowCount / (transactionCount - i);
                if (i < transactionCount - 1) {
                    blockRows = (int) ((rnd.nextDouble() * 0.5 + 0.5) * blockRows);
                }

                final long startTs, stopTs;
                // only a DROP of the newest partitions sets a refill, so a run without them draws from rnd as before
                final boolean isRefill = refillTimestamp != Long.MIN_VALUE;
                final boolean isCollision = !isRefill && pendingCollisionTs != Long.MIN_VALUE;
                final boolean isAnchored = !isRefill
                        && (isCollision || (probabilityOfAnchoredBlock > 0 && anchors.size() > 0 && rnd.nextDouble() < probabilityOfAnchoredBlock));
                final boolean isBackfill = !isRefill
                        && !isAnchored
                        && o3
                        && probabilityOfBackfill > 0
                        && lastTimestamp > minTimestamp
                        && rnd.nextDouble() < probabilityOfBackfill;
                if (isRefill) {
                    // writes the dropped days again, up to the front, as a user reloads the data they dropped
                    startTs = refillTimestamp;
                    stopTs = Math.max(startTs, Math.min(lastTimestamp, maxTimestamp));
                    refillTimestamp = Long.MIN_VALUE;
                    lowestTimestamp = Math.min(lowestTimestamp, startTs);
                } else if (isCollision) {
                    // generate new rows at the previous anchor's timestamp
                    startTs = pendingCollisionTs;
                    stopTs = pendingCollisionTs;
                    pendingCollisionTs = Long.MIN_VALUE;
                    blockRows = Math.min(blockRows, 1 + rnd.nextInt(16));
                } else if (isAnchored) {
                    // revisiting the previous anchor clusters late writes around one timestamp
                    if (lastAnchor == Long.MIN_VALUE || rnd.nextBoolean()) {
                        lastAnchor = anchors.getQuick(rnd.nextInt(anchors.size()));
                    }
                    if (rnd.nextBoolean()) {
                        // write just above the anchor, then revisit its timestamp in the next data block
                        startTs = lastAnchor + 1;
                        pendingCollisionTs = lastAnchor;
                    } else {
                        // just below, exactly at, or just above the anchor
                        startTs = lastAnchor + rnd.nextInt(3) - 1;
                    }
                    final long width = switch (rnd.nextInt(3)) {
                        case 0 -> 0; // every row at the same timestamp
                        case 1 -> rnd.nextLong(1000);
                        default -> (long) ((maxTimestamp - minTimestamp) / transactionCount * rnd.nextDouble());
                    };
                    stopTs = Math.max(startTs, Math.min(startTs + width, maxTimestamp));
                    // a small block keeps the partition's existing prefix large enough to split
                    blockRows = Math.min(blockRows, 1 + rnd.nextInt(16));
                } else {
                    if (isBackfill) {
                        startTs = minTimestamp + rnd.nextLong(lastTimestamp - minTimestamp);
                    } else if (o3) {
                        long offset = (long) ((maxTimestamp - minTimestamp + 1.0) / transactionCount * i);
                        long jitter = (long) ((maxTimestamp - minTimestamp + 1.0) / transactionCount * rnd.nextDouble());
                        if (rnd.nextBoolean()) {
                            startTs = (minTimestamp + offset + jitter);
                        } else {
                            startTs = (minTimestamp + offset - jitter);
                        }
                    } else {
                        long writeInterval = rnd.nextLong((maxTimestamp - minTimestamp) / transactionCount);
                        startTs = isNoSentinelTypeChangeEnabled ? lastTimestamp : lastTimestamp - writeInterval;
                    }
                    long step = (maxTimestamp - minTimestamp) / transactionCount;
                    if (o3) {
                        //noinspection lossy-conversions
                        step *= rnd.nextDouble();
                    }
                    if (isBackfill) {
                        // A tenth of an ordinary block's width at most, so the cluster has existing rows on both sides.
                        step = Math.max(1, step / 10);
                    }
                    stopTs = Math.min(startTs + step, maxTimestamp);
                }

                // Replace commits with TTL may result in partition drop, if the data is deleted from WAL table at the end
                // it'll be the reason to drop prior partitions because of the TTL.
                // Non-wal tables don't have the replaced data inserted, and they will not drop partitions
                // because of TTL, and it will generate expected vs actual difference.
                // The workaround is to not generate replace inserts on the tables with TTL set.
                boolean replaceInsert = rnd.nextDouble() < replaceInsertProb && (setTtlIteration < 0 || i < setTtlIteration);
                waitBarrierVersion = generateDataBlock(
                        transactionList,
                        rnd,
                        metaVersion,
                        waitBarrierVersion,
                        startTs,
                        stopTs,
                        blockRows,
                        o3,
                        probabilityOfCancelRow,
                        probabilityOfUnassignedColumnValue,
                        probabilityOfAssigningNull,
                        probabilityOfTransactionRollback,
                        maxStrLenForStrColumns,
                        symbols,
                        probabilityOfSameTimestamp,
                        replaceInsert,
                        replaceWindowPicker
                );
                rowCount -= blockRows;
                // Drop and convert partition operations use lastTimestamp as their cutoff. An anchored block
                // revisits older data, so it only moves lastTimestamp forward; a backfill and a refill do not move
                // the front the next blocks are placed against.
                if (!isBackfill && !isRefill) {
                    lastTimestamp = isAnchored ? Math.max(lastTimestamp, stopTs) : stopTs;
                }
                if (probabilityOfAnchoredBlock > 0) {
                    addAnchors(transactionList.getLast(), anchors);
                }
            }
        }

        return transactionList;
    }

    // keeps the min and max row timestamps of the most recent committed data blocks
    private static void addAnchors(FuzzTransaction transaction, LongList anchors) {
        if (transaction.rollback) {
            return;
        }
        long minTs = Long.MAX_VALUE;
        long maxTs = Long.MIN_VALUE;
        for (int i = 0, n = transaction.operationList.size(); i < n; i++) {
            if (transaction.operationList.getQuick(i) instanceof FuzzInsertOperation insert) {
                minTs = Math.min(minTs, insert.getTimestamp());
                maxTs = Math.max(maxTs, insert.getTimestamp());
            }
        }
        if (minTs > maxTs) {
            return;
        }
        if (anchors.size() >= MAX_ANCHORS) {
            anchors.removeIndexBlock(0, 2);
        }
        anchors.add(minTs);
        anchors.add(maxTs);
    }

    /**
     * Picks the active day 4 in 10, the day before it 3 in 10, else a random older day, so conversions keep
     * reaching days the O3 commits cut into splits and pieces.
     */
    private static long convertCutoffTimestamp(long minTimestamp, long lastTimestamp, long partitionDuration, Rnd rnd) {
        final int target = rnd.nextInt(100);
        if (target < 30) {
            return lastTimestamp - partitionDuration;
        }
        if (target < 60 && lastTimestamp - minTimestamp > partitionDuration) {
            return minTimestamp + partitionDuration + rnd.nextLong(lastTimestamp - minTimestamp - partitionDuration);
        }
        return lastTimestamp;
    }

    private static void copyColumnsExcept(RecordMetadata from, FuzzTestColumnMeta to, int columnIndex) {
        for (int i = 0, n = from.getColumnCount(); i < n; i++) {
            int columnType = from.getColumnType(i);
            if (i == columnIndex) {
                columnType = -columnType;
            }
            to.add(new TableColumnMetadata(
                    from.getColumnName(i),
                    columnType,
                    from.getColumnIndexType(i),
                    from.getIndexValueBlockCapacity(i),
                    from.isSymbolTableStatic(i),
                    GenericRecordMetadata.copyOf(from.getMetadata(i))
            ));
        }
        to.setTimestampIndex(from.getTimestampIndex());
    }

    private static GenericRecordMetadata deepMetadataCopyOf(TableRecordMetadata sequencerMetadata, TableMetadata tableMetadata) {
        if (sequencerMetadata != null && tableMetadata != null) {
            GenericRecordMetadata metadata = new GenericRecordMetadata();
            for (int i = 0, n = sequencerMetadata.getColumnCount(); i < n; i++) {
                metadata.add(
                        new TableColumnMetadata(
                                sequencerMetadata.getColumnName(i),
                                sequencerMetadata.getColumnType(i),
                                sequencerMetadata.getColumnIndexType(i),
                                sequencerMetadata.getIndexValueBlockCapacity(i),
                                sequencerMetadata.isSymbolTableStatic(i),
                                sequencerMetadata.getMetadata(i),
                                sequencerMetadata.getWriterIndex(i),
                                tableMetadata.getColumnCount() > i && tableMetadata.isDedupKey(i)
                        )
                );
            }
            metadata.setTimestampIndex(sequencerMetadata.getTimestampIndex());
            return metadata;
        }
        return null;
    }

    private static boolean generateAddCoveringIndex(
            ObjList<FuzzTransaction> transactionList, int metadataVersion, int waitBarrierVersion,
            Rnd rnd, RecordMetadata meta
    ) {
        IntList symbolCols = new IntList();
        for (int i = 0, n = meta.getColumnCount(); i < n; i++) {
            int colType = meta.getColumnType(i);
            if (colType > 0 && ColumnType.isSymbol(colType) && !IndexType.isIndexed(meta.getColumnIndexType(i))) {
                symbolCols.add(i);
            }
        }
        if (symbolCols.size() == 0) {
            return false;
        }
        int symCol = symbolCols.getQuick(rnd.nextInt(symbolCols.size()));

        IntList candidates = new IntList();
        int tsIdx = meta.getTimestampIndex();
        for (int i = 0, n = meta.getColumnCount(); i < n; i++) {
            int colType = meta.getColumnType(i);
            if (colType > 0 && i != symCol && i != tsIdx && ColumnType.tagOf(colType) != ColumnType.LONG128) {
                candidates.add(i);
            }
        }
        if (candidates.size() == 0) {
            return false;
        }
        int includeCount = Math.min(1 + rnd.nextInt(3), candidates.size());
        IntList includeIndices = new IntList();
        for (int i = 0; i < includeCount; i++) {
            int pick = rnd.nextInt(candidates.size());
            includeIndices.add(candidates.getQuick(pick));
            candidates.removeIndex(pick);
        }

        // Spread the covering index across all three posting kinds. The row-id encoding rides on
        // the index type, and the covering decoder reads it back per kind, so indexing only with
        // plain POSTING left the delta and EF layouts unexercised by every covering fuzz check.
        final double indexKindPick = rnd.nextDouble();
        final String indexTypeName = indexKindPick < 0.6
                ? "POSTING"
                : (indexKindPick < 0.8 ? "POSTING DELTA" : "POSTING EF");

        FuzzTransaction transaction = new FuzzTransaction();
        transaction.operationList.add(new FuzzAddCoveringIndexOperation(symCol, includeIndices, indexTypeName));
        transaction.structureVersion = metadataVersion;
        transaction.waitBarrierVersion = waitBarrierVersion;
        transaction.waitAllDone = true;
        transactionList.add(transaction);
        return true;
    }

    /**
     * Drops the index of a symbol column and, five times in eight, indexes it again with BITMAP or a POSTING
     * kind.
     * The operation checks the index of the column when it runs, as the generator metadata does not
     * follow the index changes.
     */
    private static void generateDropIndex(
            ObjList<FuzzTransaction> transactionList, int metadataVersion, int waitBarrierVersion,
            Rnd rnd, RecordMetadata meta
    ) {
        IntList symbolCols = new IntList();
        for (int i = 0, n = meta.getColumnCount(); i < n; i++) {
            int colType = meta.getColumnType(i);
            if (colType > 0 && ColumnType.isSymbol(colType)) {
                symbolCols.add(i);
            }
        }
        if (symbolCols.size() == 0) {
            return;
        }
        final int symCol = symbolCols.getQuick(rnd.nextInt(symbolCols.size()));
        final String newIndexTypeName = switch (rnd.nextInt(8)) {
            case 0, 1 -> "BITMAP";
            case 2 -> "POSTING";
            case 3 -> "POSTING DELTA";
            case 4 -> "POSTING EF";
            default -> null;
        };

        FuzzTransaction transaction = new FuzzTransaction();
        transaction.operationList.add(new FuzzDropIndexOperation(symCol, newIndexTypeName));
        transaction.structureVersion = metadataVersion;
        transaction.waitBarrierVersion = waitBarrierVersion;
        transaction.rollback = true;
        transactionList.add(transaction);
    }

    private static void generateConvertPartitionToNative(
            ObjList<FuzzTransaction> transactionList, int metadataVersion, int waitBarrierVersion,
            long minTimestamp, long lastTimestamp, long partitionDuration, Rnd rnd
    ) {
        FuzzTransaction transaction = new FuzzTransaction();
        transaction.operationList.add(new FuzzConvertPartitionToNativeOperation(convertCutoffTimestamp(minTimestamp, lastTimestamp, partitionDuration, rnd), partitionDuration));
        transaction.waitBarrierVersion = waitBarrierVersion;
        transaction.structureVersion = metadataVersion;
        transaction.waitAllDone = true;
        transactionList.add(transaction);
    }

    /**
     * Converts the partition {@link #convertCutoffTimestamp} picks, or with {@code isBeforeLastPartition} the partition
     * before the one taking writes, two partitions before it one time in five, and returns the cutoff timestamp.
     */
    private static long generateConvertPartitionToParquet(
            ObjList<FuzzTransaction> transactionList, int metadataVersion, int waitBarrierVersion,
            long minTimestamp, long lastTimestamp, long partitionDuration, Rnd rnd, boolean isBeforeLastPartition
    ) {
        final long cutoffTimestamp;
        if (isBeforeLastPartition) {
            // The WHERE clause matches partition timestamps in (cutoff - partitionDuration, cutoff): a cutoff just
            // before the partition of lastTimestamp selects the partition before the one taking writes
            final long partitionBeforeLast = lastTimestamp - lastTimestamp % partitionDuration - 1;
            cutoffTimestamp = rnd.nextInt(100) <= 20 ? partitionBeforeLast - partitionDuration : partitionBeforeLast;
        } else {
            cutoffTimestamp = convertCutoffTimestamp(minTimestamp, lastTimestamp, partitionDuration, rnd);
        }
        FuzzTransaction transaction = new FuzzTransaction();
        transaction.operationList.add(new FuzzConvertPartitionToParquetOperation(cutoffTimestamp, partitionDuration));
        transaction.waitBarrierVersion = waitBarrierVersion;
        transaction.structureVersion = metadataVersion;
        transaction.waitAllDone = true;
        transactionList.add(transaction);
        return cutoffTimestamp;
    }


    /**
     * Converts every partition before the one that {@code lastTimestamp} falls in, to parquet or to native, one
     * transaction a partition, and returns the next wait barrier version.
     */
    private static int generateConvertEveryDay(
            ObjList<FuzzTransaction> transactionList,
            int metadataVersion,
            int waitBarrierVersion,
            long minTimestamp,
            long lastTimestamp,
            long partitionDuration,
            boolean isToParquet
    ) {
        for (long partitionTs = minTimestamp - minTimestamp % partitionDuration, frontPartitionTs = lastTimestamp - lastTimestamp % partitionDuration; partitionTs < frontPartitionTs; partitionTs += partitionDuration) {
            final FuzzTransaction transaction = new FuzzTransaction();
            // the operations convert the partition that starts in (cutoff - partitionDuration, cutoff)
            final long cutoffTimestamp = partitionTs + partitionDuration - 1;
            transaction.operationList.add(isToParquet
                    ? new FuzzConvertPartitionToParquetOperation(cutoffTimestamp, partitionDuration)
                    : new FuzzConvertPartitionToNativeOperation(cutoffTimestamp, partitionDuration));
            transaction.waitBarrierVersion = waitBarrierVersion++;
            transaction.structureVersion = metadataVersion;
            transaction.waitAllDone = true;
            transactionList.add(transaction);
        }
        return waitBarrierVersion;
    }

    /**
     * Detaches the partition, of a table partitioned by {@code partitionBy}, that starts a day before the one taking
     * writes, from the day of {@code lowestTimestamp}, the lowest timestamp the run wrote, on, and attaches it back,
     * see {@link FuzzDetachAttachPartitionOperation}. Returns the first day a DROP between the two removes, or
     * {@code Long.MIN_VALUE} when no DROP runs between them or nothing is generated. Generates nothing when there is no such day, or when the day was detached before: a WAL table keeps the detached
     * copy of a partition until a save point covers its attach under the ADAPTIVE commit mode, so a second DETACH of the
     * day could fail on the WAL table alone.
     */
    private static long generateDetachAttachPartition(
            ObjList<FuzzTransaction> transactionList, int metadataVersion, int waitBarrierVersion,
            long lowestTimestamp, long lastTimestamp, long oneDay, int partitionBy, Rnd rnd, LongHashSet detachedDays
    ) {
        final long firstDay = lowestTimestamp - lowestTimestamp % oneDay;
        final long frontDay = lastTimestamp - lastTimestamp % oneDay;
        if (frontDay <= firstDay) {
            return Long.MIN_VALUE;
        }
        // the day before the one taking writes half the time, as the day a run most likely holds, an older one otherwise
        final long day = rnd.nextBoolean() ? frontDay - oneDay : firstDay + rnd.nextLong((frontDay - firstDay) / oneDay) * oneDay;
        if (!detachedDays.add(day)) {
            return Long.MIN_VALUE;
        }
        // BETWEEN_NOTHING, BETWEEN_TRUNCATE, BETWEEN_DROP_NEWEST, BETWEEN_RENAME_AWAY_AND_BACK or
        // BETWEEN_RENAME_CASE_ONLY_AND_BACK
        final int between = rnd.nextInt(5);
        // from two days before the detached day, which drops it, older days and every newer one, to two days after
        final long dropFrom = day + (rnd.nextInt(5) - 2) * oneDay;
        FuzzTransaction transaction = new FuzzTransaction();
        transaction.operationList.add(new FuzzDetachAttachPartitionOperation(day, between, dropFrom, partitionBy));
        transaction.waitBarrierVersion = waitBarrierVersion;
        transaction.structureVersion = metadataVersion;
        transaction.waitAllDone = true;
        transactionList.add(transaction);
        return between == FuzzDetachAttachPartitionOperation.BETWEEN_DROP_NEWEST ? dropFrom : Long.MIN_VALUE;
    }

    /**
     * Drops every partition from a day on: the day taking writes, the day before it, or, one time in five, the day
     * before the one of {@code lowestTimestamp}, the lowest timestamp the run wrote, which drops them all. Returns that
     * day, which is not past {@code lastTimestamp}.
     */
    private static long generateDropNewestPartitions(
            ObjList<FuzzTransaction> transactionList, int metadataVersion, int waitBarrierVersion,
            long lowestTimestamp, long lastTimestamp, long oneDay, Rnd rnd
    ) {
        final long dropFrom = rnd.nextInt(5) == 0
                ? lowestTimestamp - lowestTimestamp % oneDay - oneDay
                : lastTimestamp - lastTimestamp % oneDay - rnd.nextInt(2) * oneDay;
        FuzzTransaction transaction = new FuzzTransaction();
        transaction.operationList.add(new FuzzDropPartitionOperation(dropFrom, 0, true));
        transaction.waitBarrierVersion = waitBarrierVersion;
        transaction.structureVersion = metadataVersion;
        transaction.waitAllDone = true;
        transactionList.add(transaction);
        return dropFrom;
    }

    private static void generateDropPartition(
            ObjList<FuzzTransaction> transactionList, int metadataVersion, int waitBarrierVersion,
            long lastTimestamp, long partitionDuration, Rnd rnd
    ) {
        long cutoffTimestamp = lastTimestamp;
        if (rnd.nextInt(100) <= 20) {
            cutoffTimestamp -= partitionDuration;
        }
        FuzzTransaction transaction = new FuzzTransaction();
        transaction.operationList.add(new FuzzDropPartitionOperation(cutoffTimestamp, partitionDuration, false));
        transaction.waitBarrierVersion = waitBarrierVersion;
        transaction.structureVersion = metadataVersion;
        transaction.waitAllDone = true;
        transactionList.add(transaction);
    }

    private static int generateNewColumnType(Rnd rnd) {
        int columnType = FuzzInsertOperation.SUPPORTED_COLUMN_TYPES[rnd.nextInt(FuzzInsertOperation.SUPPORTED_COLUMN_TYPES.length)];
        return switch (columnType) {
            case ColumnType.GEOBYTE -> ColumnType.getGeoHashTypeWithBits(5);
            case ColumnType.GEOSHORT -> ColumnType.getGeoHashTypeWithBits(10);
            case ColumnType.GEOINT -> ColumnType.getGeoHashTypeWithBits(25);
            case ColumnType.GEOLONG -> ColumnType.getGeoHashTypeWithBits(35);
            case ColumnType.ARRAY -> ColumnType.encodeArrayType(ColumnType.DOUBLE, 2);
            default -> columnType;
        };
    }

    private static RecordMetadata generateRenameColumn(ObjList<FuzzTransaction> transactionList, int metadataVersion, int waitBarrierVersion, Rnd rnd, RecordMetadata tableMetadata) {
        FuzzTransaction transaction = new FuzzTransaction();
        int startColumnIndex = rnd.nextInt(tableMetadata.getColumnCount());
        for (int i = 0; i < tableMetadata.getColumnCount(); i++) {
            int columnIndex = (startColumnIndex + i) % tableMetadata.getColumnCount();

            int type = tableMetadata.getColumnType(columnIndex);
            if (type > 0 && columnIndex != tableMetadata.getTimestampIndex()) {
                String columnName = tableMetadata.getColumnName(columnIndex);
                String newColName;
                for (int col = 0; ; col++) {
                    newColName = "new_col_" + col;
                    int colIndex = tableMetadata.getColumnIndexQuiet(newColName);
                    if (colIndex == -1) {
                        break;
                    }
                }

                transaction.operationList.add(new FuzzRenameColumnOperation(rnd, columnName, newColName));
                transaction.structureVersion = metadataVersion;
                transaction.waitBarrierVersion = waitBarrierVersion;
                transactionList.add(transaction);

                FuzzTestColumnMeta newMeta = new FuzzTestColumnMeta();
                GenericRecordMetadata.copyColumns(tableMetadata, newMeta);
                newMeta.rename(columnIndex, columnName, newColName);
                newMeta.setTimestampIndex(tableMetadata.getTimestampIndex());

                return newMeta;
            }
        }

        // nothing to drop, only timestamp column left
        return null;
    }

    private static boolean generateSetParquetEncoding(
            ObjList<FuzzTransaction> transactionList,
            int metadataVersion,
            int waitBarrierVersion,
            Rnd rnd,
            RecordMetadata meta
    ) {
        // Pick a random non-timestamp column
        int colCount = meta.getColumnCount();
        int tsIndex = meta.getTimestampIndex();
        int startIndex = rnd.nextInt(colCount);
        for (int i = 0; i < colCount; i++) {
            int colIndex = (startIndex + i) % colCount;
            if (colIndex == tsIndex) {
                continue;
            }
            int colType = meta.getColumnType(colIndex);
            if (colType < 0) {
                continue;
            }
            String colName = meta.getColumnName(colIndex);

            // Pick a random valid encoding for this column type
            int encoding = 0;
            if (rnd.nextBoolean()) {
                int validCount = 0;
                for (int e = 1; e < ParquetEncoding.MAX_ENUM_INT; e++) {
                    if (ParquetEncoding.isValidForColumnType(e, colType)) {
                        validCount++;
                    }
                }
                if (validCount > 0) {
                    int pick = rnd.nextInt(validCount);
                    for (int e = 1; e < ParquetEncoding.MAX_ENUM_INT; e++) {
                        if (ParquetEncoding.isValidForColumnType(e, colType)) {
                            if (pick == 0) {
                                encoding = e;
                                break;
                            }
                            pick--;
                        }
                    }
                }
            }

            // Pick random compression
            int compression = -1;
            int level = 0;
            if (rnd.nextBoolean()) {
                int[] codecs = {
                        ParquetCompression.COMPRESSION_UNCOMPRESSED,
                        ParquetCompression.COMPRESSION_SNAPPY,
                        ParquetCompression.COMPRESSION_ZSTD,
                        ParquetCompression.COMPRESSION_LZ4_RAW
                };
                compression = codecs[rnd.nextInt(codecs.length)];
                if (compression == ParquetCompression.COMPRESSION_ZSTD) {
                    level = 1 + rnd.nextInt(ParquetCompression.ZSTD_MAX_COMPRESSION_LEVEL);
                }
            }

            FuzzTransaction transaction = new FuzzTransaction();
            transaction.waitBarrierVersion = waitBarrierVersion;
            transaction.structureVersion = metadataVersion;
            transaction.operationList.add(new FuzzSetParquetEncodingOperation(colName, encoding, compression, level));
            transactionList.add(transaction);
            return true;
        }
        return false;
    }

    private static void generateSetTableFormat(ObjList<FuzzTransaction> transactionList, int metadataVersion, int waitBarrierVersion, Rnd rnd) {
        boolean parquet = rnd.nextBoolean();
        FuzzTransaction transaction = new FuzzTransaction();
        transaction.waitBarrierVersion = waitBarrierVersion;
        transaction.structureVersion = metadataVersion;
        transaction.waitAllDone = true;
        transaction.reopenTable = true;
        transaction.operationList.add(new FuzzSetTableFormatOperation(parquet));
        transactionList.add(transaction);
    }

    /**
     * Sets a TTL of 1 or 2 partitions. TTLs have no unit below an hour, so sub-hour partitions round up to whole hours.
     */
    private static void generateSetTtl(
            ObjList<FuzzTransaction> transactionList,
            int metadataVersion,
            int waitBarrierVersion,
            Rnd rnd,
            TimestampDriver timestampDriver,
            long partitionDuration
    ) {
        final long ttl = (rnd.nextInt(2) + 1) * partitionDuration;
        final long oneHour = timestampDriver.fromHours(1);
        final int ttlHours = (int) ((ttl + oneHour - 1) / oneHour);
        FuzzTransaction transaction = new FuzzTransaction();
        transaction.waitBarrierVersion = waitBarrierVersion;
        transaction.structureVersion = metadataVersion;
        transaction.waitAllDone = true;
        transaction.reopenTable = true;
        transaction.operationList.add(new FuzzSetTtlOperation(ttlHours));
        transactionList.add(transaction);
    }

    private static void generateTableDropCreate(ObjList<FuzzTransaction> transactionList, int metadataVersion, int waitBarrierVersion) {
        FuzzTransaction transaction = new FuzzTransaction();
        transaction.waitBarrierVersion = waitBarrierVersion;
        transaction.structureVersion = metadataVersion;
        transaction.waitAllDone = true;
        transaction.reopenTable = true;
        transaction.operationList.add(new FuzzDropCreateTableOperation());
        transactionList.add(transaction);
    }

    private static void generateTruncateTable(ObjList<FuzzTransaction> transactionList, int metadataVersion, int waitBarrierVersion) {
        FuzzTransaction transaction = new FuzzTransaction();
        transaction.operationList.add(new FuzzTruncateTableOperation());
        transactionList.add(transaction);
        transaction.structureVersion = metadataVersion;
        transaction.waitBarrierVersion = waitBarrierVersion;
        transaction.waitAllDone = true;
    }

    private static int getNonDeletedColumnCount(RecordMetadata tableMetadata) {
        if (tableMetadata instanceof FuzzTestColumnMeta) {
            return ((FuzzTestColumnMeta) tableMetadata).getLiveColumnCount();
        } else {
            return tableMetadata.getColumnCount();
        }
    }

    /**
     * Returns the length of one partition of the table: the fuzz tables partition by DAY, HOUR or a
     * sub-hour size, all fixed-length. Without table metadata, it's a day.
     */
    private static long partitionDuration(TimestampDriver timestampDriver, @Nullable TableMetadata tableMetadata) {
        if (tableMetadata != null) {
            final int partitionBy = tableMetadata.getPartitionBy();
            if (partitionBy == PartitionBy.HOUR || PartitionBy.isMinutePartitioned(partitionBy)) {
                return timestampDriver.approxPartitionDuration(partitionBy);
            }
        }
        return timestampDriver.fromDays(1);
    }

    static RecordMetadata generateAddColumn(
            ObjList<FuzzTransaction> transactionList,
            int metadataVersion,
            int waitBarrierVersion,
            Rnd rnd,
            RecordMetadata tableMetadata
    ) {
        return generateAddColumn(transactionList, metadataVersion, waitBarrierVersion, rnd, tableMetadata, generateNewColumnType(rnd));
    }

    static RecordMetadata generateAddColumn(
            ObjList<FuzzTransaction> transactionList,
            int metadataVersion,
            int waitBarrierVersion,
            Rnd rnd,
            RecordMetadata tableMetadata,
            int newType
    ) {
        FuzzTransaction transaction = new FuzzTransaction();
        byte indexType;
        if (newType == ColumnType.SYMBOL && rnd.nextDouble() < 0.9) {
            // 50/50 split between BITMAP and POSTING variants so the fuzz
            // exercises both index families. POSTING further fans out across
            // the three encoding modes (adaptive, delta, EF) to cover all
            // bitpack code paths.
            double pick = rnd.nextDouble();
            if (pick < 0.5) {
                indexType = IndexType.BITMAP;
            } else if (pick < 0.7) {
                indexType = IndexType.POSTING;
            } else if (pick < 0.85) {
                indexType = IndexType.POSTING_DELTA;
            } else {
                indexType = IndexType.POSTING_EF;
            }
        } else {
            indexType = IndexType.NONE;
        }
        // CAPACITY is parser-rejected for POSTING but the metadata field
        // still must be >= 2 to pass _meta validation, so always pass 256.
        int indexValueBlockCapacity = 256;
        boolean symbolTableStatic = rnd.nextBoolean();

        String newColName;
        for (int col = 0; ; col++) {
            newColName = "new_col_" + col;
            int colIndex = tableMetadata.getColumnIndexQuiet(newColName);
            if (colIndex == -1) {
                break;
            }
        }
        transaction.operationList.add(new FuzzAddColumnOperation(newColName, newType, indexType, indexValueBlockCapacity, symbolTableStatic));
        transaction.structureVersion = metadataVersion;
        transaction.waitBarrierVersion = waitBarrierVersion;
        transactionList.add(transaction);

        FuzzTestColumnMeta newMeta = new FuzzTestColumnMeta();
        GenericRecordMetadata.copyColumns(tableMetadata, newMeta);
        newMeta.add(new TableColumnMetadata(
                newColName,
                newType,
                indexType,
                indexValueBlockCapacity,
                symbolTableStatic,
                null,
                newMeta.getColumnCount(),
                false
        ));
        newMeta.setTimestampIndex(tableMetadata.getTimestampIndex());
        return newMeta;
    }

    static int generateDataBlock(
            ObjList<FuzzTransaction> transactionList,
            Rnd rnd,
            int metadataVersion,
            int waitBarrierVersion,
            long startTs,
            long stopTs,
            int rowCount,
            boolean o3,
            double cancelRows,
            double notSet,
            double nullSet,
            double rollback,
            int strLen,
            String[] symbols,
            double probabilityOfRowsSameTimestamp,
            boolean replaceInsert,
            ReplaceWindowPicker replaceWindowPicker
    ) {
        FuzzTransaction transaction = new FuzzTransaction();
        long timestamp = startTs;
        final long delta = stopTs - startTs;
        long minTs = Long.MAX_VALUE;
        long maxTs = Long.MIN_VALUE;

        for (int i = 0; i < rowCount; i++) {
            // Don't change timestamp sometimes with probabilityOfRowsSameTimestamp
            if (rnd.nextDouble() >= probabilityOfRowsSameTimestamp) {
                if (o3) {
                    timestamp = delta > 0 ? startTs + rnd.nextLong(delta) + i : startTs;
                } else {
                    timestamp = timestamp + delta / rowCount;
                }
            }
            long seed1 = rnd.nextLong();
            long seed2 = rnd.nextLong();
            transaction.operationList.add(new FuzzInsertOperation(seed1, seed2, timestamp, notSet, nullSet, cancelRows, strLen, symbols));
            minTs = Math.min(minTs, timestamp);
            maxTs = Math.max(maxTs, timestamp);
        }

        transaction.rollback = rnd.nextDouble() < rollback;
        transaction.structureVersion = metadataVersion;
        transaction.waitBarrierVersion = waitBarrierVersion;
        transactionList.add(transaction);

        int nextWaitBarrierVersion = waitBarrierVersion;
        if (replaceInsert) {
            if (minTs > maxTs) {
                // no rows: anchor the window on the block's range
                minTs = startTs;
                maxTs = Math.max(startTs, stopTs);
            }
            if (!transaction.rollback) {
                replaceWindowPicker.pick(rnd, transaction, minTs, maxTs);
                nextWaitBarrierVersion++;
            } else if (rnd.nextBoolean()) {
                // Instead of rollback, insert empty replace range
                transaction.operationList.clear();
                transaction.rollback = false;
                replaceWindowPicker.pickWide(transaction, minTs, maxTs);
                nextWaitBarrierVersion++;
            }
        }
        if (!transaction.rollback) {
            replaceWindowPicker.addCommittedRows(transaction);
        }
        return nextWaitBarrierVersion;
    }

    /**
     * Drops a column, with {@code isLastTextKept} not the last STRING, SYMBOL or VARCHAR column. Returns null when no
     * column can be dropped.
     */
    static RecordMetadata generateDropColumn(
            ObjList<FuzzTransaction> transactionList,
            int metadataVersion,
            int waitBarrierVersion,
            Rnd rnd,
            RecordMetadata tableMetadata,
            boolean isLastTextKept
    ) {
        FuzzTransaction transaction = new FuzzTransaction();
        int startColumnIndex = rnd.nextInt(tableMetadata.getColumnCount());
        for (int i = 0; i < tableMetadata.getColumnCount(); i++) {
            int columnIndex = (startColumnIndex + i) % tableMetadata.getColumnCount();

            int type = tableMetadata.getColumnType(columnIndex);
            if (type > 0
                    && columnIndex != tableMetadata.getTimestampIndex()
                    && !(isLastTextKept && FuzzChangeColumnTypeOperation.isLastTextColumn(tableMetadata, columnIndex))) {
                String columnName = tableMetadata.getColumnName(columnIndex);
                transaction.operationList.add(new FuzzDropColumnOperation(rnd, columnName));
                transaction.structureVersion = metadataVersion;
                transaction.waitBarrierVersion = waitBarrierVersion;
                transactionList.add(transaction);
                FuzzTestColumnMeta newMeta = new FuzzTestColumnMeta();
                copyColumnsExcept(tableMetadata, newMeta, columnIndex);
                return newMeta;
            }
        }

        return null;
    }

    /**
     * Picks the range of a replace commit, in table timestamp units, one of:
     * <ul>
     * <li>a wide window, padded by about a third of a partition on each side of the commit's rows;</li>
     * <li>edges on, or one unit next to, the nearest committed rows: {@code lo} on a row,
     * {@code hi - 1} on a row (replaced) or {@code hi} on a row (kept);</li>
     * <li>a narrow window around the commit's rows;</li>
     * <li>a tight window {@code [minTs, maxTs + 1)} matching the commit's own rows, as incremental
     * materialized view refreshes emit when extending a partition or rewriting a single bucket;</li>
     * <li>whole partitions, with or without the commit's rows;</li>
     * <li>no rows: a pure delete, or a narrow window on or next to one committed row.</li>
     * </ul>
     * The non-wide shapes reach the edge cases, partition removal and the no-op path. Every
     * window holds the rows the commit brings, as the WAL requires.
     */
    static final class ReplaceWindowPicker {
        private static final int MAX_TIMESTAMPS = 100_000;
        private final long padding;
        private final long partitionDuration;
        // a sample of the timestamps committed so far
        private final LongList timestamps = new LongList();
        private boolean isSorted = true;
        private int nextOverwrite;

        ReplaceWindowPicker(TimestampDriver timestampDriver, long partitionDuration) {
            this.partitionDuration = partitionDuration;
            // about a third of a partition, enough to cover up to 2 partitions more on each side
            padding = timestampDriver.fromMicros((long) (Math.exp(24) * partitionDuration / timestampDriver.fromDays(1)));
        }

        void addCommittedRows(FuzzTransaction transaction) {
            for (int i = 0, n = transaction.operationList.size(); i < n; i++) {
                if (transaction.operationList.getQuick(i) instanceof FuzzInsertOperation insert) {
                    if (timestamps.size() < MAX_TIMESTAMPS) {
                        timestamps.add(insert.getTimestamp());
                    } else {
                        timestamps.setQuick(nextOverwrite, insert.getTimestamp());
                        nextOverwrite = (nextOverwrite + 1) % MAX_TIMESTAMPS;
                    }
                    isSorted = false;
                }
            }
        }

        void pick(Rnd rnd, FuzzTransaction transaction, long minTs, long maxTs) {
            final long lo;
            final long hi;
            boolean isDroppingRows = false;
            switch (rnd.nextInt(12)) {
                case 0, 1, 2, 3 -> {
                    pickWide(transaction, minTs, maxTs);
                    return;
                }
                case 4, 5 -> {
                    lo = snapLo(rnd, minTs);
                    hi = snapHi(rnd, maxTs);
                }
                case 6 -> {
                    final long margin = padding / 1024 + 1;
                    lo = minTs - rnd.nextLong(margin);
                    hi = maxTs + 1 + rnd.nextLong(margin);
                }
                case 7 -> {
                    lo = floorPartition(minTs) - rnd.nextInt(2) * partitionDuration;
                    hi = floorPartition(maxTs) + (1 + rnd.nextInt(2)) * partitionDuration;
                    isDroppingRows = rnd.nextBoolean();
                }
                case 8 -> {
                    lo = snapLo(rnd, minTs);
                    hi = snapHi(rnd, maxTs);
                    isDroppingRows = true;
                }
                case 10, 11 -> {
                    // Tight window matching the commit's own rows, as incremental materialized view
                    // refreshes emit when extending a partition or rewriting a single bucket.
                    lo = minTs;
                    hi = maxTs + 1;
                }
                default -> {
                    isDroppingRows = true;
                    final long anchor = timestamps.size() > 0 ? timestamps.getQuick(rnd.nextInt(timestamps.size())) : minTs;
                    if (rnd.nextInt(3) == 0) {
                        // next to the row, not on it
                        lo = anchor + 1;
                        hi = lo + 1 + rnd.nextLong(padding / 1024 + 1);
                    } else {
                        lo = anchor - rnd.nextLong(3);
                        hi = anchor + 1 + rnd.nextLong(3);
                    }
                }
            }
            if (isDroppingRows) {
                transaction.operationList.clear();
            }
            transaction.setReplaceRange(lo, hi);
        }

        void pickWide(FuzzTransaction transaction, long minTs, long maxTs) {
            transaction.setReplaceRange(minTs - padding, maxTs + padding);
        }

        private long floorPartition(long ts) {
            return ts - Math.floorMod(ts, partitionDuration);
        }

        private void ensureSorted() {
            if (!isSorted) {
                timestamps.sort();
                isSorted = true;
            }
        }

        // hi (exclusive) on the committed row at or after maxTs (the row stays), one past it
        // (the row is replaced) or two past it; always above maxTs
        private long snapHi(Rnd rnd, long maxTs) {
            ensureSorted();
            int low = 0;
            int high = timestamps.size();
            while (low < high) {
                final int mid = (low + high) >>> 1;
                if (timestamps.getQuick(mid) < maxTs) {
                    low = mid + 1;
                } else {
                    high = mid;
                }
            }
            if (low == timestamps.size() || timestamps.getQuick(low) - maxTs > partitionDuration) {
                return maxTs + 1 + rnd.nextLong(3);
            }
            return Math.max(timestamps.getQuick(low) + rnd.nextLong(3), maxTs + 1);
        }

        // lo on the committed row at or before minTs, or one unit either side of it; never
        // above minTs
        private long snapLo(Rnd rnd, long minTs) {
            ensureSorted();
            int low = 0;
            int high = timestamps.size();
            while (low < high) {
                final int mid = (low + high) >>> 1;
                if (timestamps.getQuick(mid) <= minTs) {
                    low = mid + 1;
                } else {
                    high = mid;
                }
            }
            if (low == 0 || minTs - timestamps.getQuick(low - 1) > partitionDuration) {
                return minTs - rnd.nextLong(3);
            }
            return Math.min(timestamps.getQuick(low - 1) + rnd.nextLong(3) - 1, minTs);
        }
    }
}
