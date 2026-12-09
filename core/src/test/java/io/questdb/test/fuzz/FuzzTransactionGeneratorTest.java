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
import io.questdb.cairo.IndexType;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.std.LowerCaseCharSequenceIntHashMap;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.TreeSet;

public class FuzzTransactionGeneratorTest extends AbstractCairoTest {
    // the runs of generateSet() for each text type, see assertLastTextColumnLosses()
    private static final int RUNS = 10;
    private static final int[] TEXT_TYPES = {ColumnType.STRING, ColumnType.SYMBOL, ColumnType.VARCHAR};

    @Test
    public void testGenerateColumnTypeChange() {
        assertTypeChanges(
                ColumnType.STRING,
                "[SYMBOL, VARCHAR]",
                "[VARCHAR]",
                "[DATE, DOUBLE, FLOAT, INT, LONG, SYMBOL, TIMESTAMP, TIMESTAMP_NS, VARCHAR]"
        );
        assertTypeChanges(
                ColumnType.SYMBOL,
                "[STRING, VARCHAR]",
                "[STRING, VARCHAR]",
                "[DATE, DOUBLE, FLOAT, INT, LONG, STRING, TIMESTAMP, TIMESTAMP_NS, VARCHAR]"
        );
        assertTypeChanges(
                ColumnType.VARCHAR,
                "[STRING, SYMBOL]",
                "[STRING]",
                "[DATE, DOUBLE, FLOAT, INT, LONG, STRING, SYMBOL, TIMESTAMP, TIMESTAMP_NS]"
        );
    }

    @Test
    public void testGenerateDropColumn() {
        for (int columnType : TEXT_TYPES) {
            final String typeName = ColumnType.nameOf(columnType);
            // with the last text column kept, the drops take the other columns only, and none when no other is left:
            // a dropped text column does not count
            Assert.assertEquals(typeName, "[c2]", drawDrops(metadata(columnType, ColumnType.LONG), true));
            Assert.assertEquals(typeName, "[]", drawDrops(metadata(columnType, -ColumnType.STRING), true));
            // without it, or with another text column, the drops take a text column too
            Assert.assertEquals(typeName, "[c1]", drawDrops(metadata(columnType), false));
            Assert.assertEquals(typeName, "[c1, c2]", drawDrops(metadata(columnType, columnType), true));
            // with no text column left, there is none to keep
            Assert.assertEquals(typeName, "[c1]", drawDrops(metadata(ColumnType.LONG, -columnType), true));
        }
    }

    @Test
    public void testGenerateSetKeepsLastTextColumnUntilNoSentinelChange() throws Exception {
        // the type changes and drops of the run would take the only text column of the table away before a CONVERT
        // TO PARQUET makes the change of a text column to BOOLEAN, BYTE or SHORT due; a text column stays until the
        // change, which most runs make, and after it the type changes and drops take the last one away again
        assertLastTextColumnLosses(true);
    }

    @Test
    public void testGenerateSetTakesLastTextColumnWithoutNoSentinelTypeChange() throws Exception {
        // without the change of a text column to BOOLEAN, BYTE or SHORT, the generator keeps no text column: the type
        // changes and drops take the only one away
        assertLastTextColumnLosses(false);
    }

    @Test
    public void testIsLastTextColumn() {
        for (int columnType : TEXT_TYPES) {
            final String typeName = ColumnType.nameOf(columnType);
            // ts, c1 of the type, c2 LONG and c3 a dropped text column, which does not count
            final RecordMetadata metadata = metadata(columnType, ColumnType.LONG, -ColumnType.STRING);
            Assert.assertFalse(typeName, FuzzChangeColumnTypeOperation.isLastTextColumn(metadata, 0));
            Assert.assertTrue(typeName, FuzzChangeColumnTypeOperation.isLastTextColumn(metadata, 1));
            Assert.assertFalse(typeName, FuzzChangeColumnTypeOperation.isLastTextColumn(metadata, 2));
            Assert.assertFalse(typeName, FuzzChangeColumnTypeOperation.isLastTextColumn(metadata, 3));
            // two text columns
            final RecordMetadata twoTextColumns = metadata(columnType, ColumnType.STRING);
            Assert.assertFalse(typeName, FuzzChangeColumnTypeOperation.isLastTextColumn(twoTextColumns, 1));
            Assert.assertFalse(typeName, FuzzChangeColumnTypeOperation.isLastTextColumn(twoTextColumns, 2));
            // no text column left
            final RecordMetadata noTextColumn = metadata(ColumnType.LONG, -columnType);
            Assert.assertFalse(typeName, FuzzChangeColumnTypeOperation.isLastTextColumn(noTextColumn, 1));
            Assert.assertFalse(typeName, FuzzChangeColumnTypeOperation.isLastTextColumn(noTextColumn, 2));
        }
    }

    // Generates RUNS runs for each text type, each from a table with one column of the type, see generateSet(), and
    // replays them, see replayLastTextColumnLosses(). Only with isNoSentinelTypeChangeEnabled does a run change a text
    // column to BOOLEAN, BYTE or SHORT, and at most once. Most runs make that change, but not all: a run may end before
    // the change comes due, or draw no type change after it. Where the generator does not keep a text column, some
    // drops and some type changes of the runs must each take the last one away: with isNoSentinelTypeChangeEnabled
    // after the change, without it anywhere.
    private static void assertLastTextColumnLosses(boolean isNoSentinelTypeChangeEnabled) throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = new Rnd(42, 4242);
            // the losses by drops, then by type changes
            final int[] lossCounts = new int[2];
            int changedRunCount = 0;
            for (int columnType : TEXT_TYPES) {
                final String typeName = ColumnType.nameOf(columnType);
                final String tableName = "t_" + typeName;
                execute("CREATE TABLE " + tableName + " (ts TIMESTAMP, c " + typeName + ", x LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
                drainWalQueue();
                final TableToken tableToken = engine.verifyTableName(tableName);
                try (
                        TableRecordMetadata sequencerMetadata = engine.getLegacyMetadata(tableToken);
                        TableMetadata tableMetadata = engine.getTableMetadata(tableToken)
                ) {
                    for (int run = 0; run < RUNS; run++) {
                        final ObjList<FuzzTransaction> transactions = generateSet(sequencerMetadata, tableMetadata, rnd, isNoSentinelTypeChangeEnabled);
                        try {
                            final String context = "type: " + typeName + ", run: " + run;
                            final int changeCount = replayLastTextColumnLosses(tableMetadata, transactions, isNoSentinelTypeChangeEnabled, context, lossCounts);
                            Assert.assertTrue(
                                    context + ", changes to BOOLEAN, BYTE or SHORT: " + changeCount,
                                    changeCount <= (isNoSentinelTypeChangeEnabled ? 1 : 0)
                            );
                            changedRunCount += changeCount;
                        } finally {
                            Misc.freeObjListAndClear(transactions);
                        }
                    }
                }
            }
            if (isNoSentinelTypeChangeEnabled) {
                Assert.assertTrue("runs that made the change: " + changedRunCount, changedRunCount >= TEXT_TYPES.length * RUNS / 2);
            }
            Assert.assertTrue("no drop took the last text column away", lossCounts[0] > 0);
            Assert.assertTrue("no type change took the last text column away", lossCounts[1] > 0);
        });
    }

    // The types the changes of a column of columnType draw: with the last text column kept, on a table small enough for
    // a SYMBOL column and on one too big for it, and without it, or with another text column.
    private static void assertTypeChanges(int columnType, String keptSmall, String keptBig, String notKept) {
        final String typeName = ColumnType.nameOf(columnType);
        // a dropped text column does not count
        final RecordMetadata lastTextColumn = metadata(columnType, -ColumnType.VARCHAR);
        Assert.assertEquals(typeName, keptSmall, drawTypeChanges(lastTextColumn, 59_999, true));
        Assert.assertEquals(typeName, keptBig, drawTypeChanges(lastTextColumn, 60_000, true));
        Assert.assertEquals(typeName, notKept, drawTypeChanges(metadata(columnType), 0, false));
        Assert.assertEquals(typeName, notKept, drawTypeChanges(metadata(columnType, columnType), 0, true));
        // with no text column left, there is none to keep
        Assert.assertEquals(
                typeName,
                "[DATE, DOUBLE, FLOAT, INT, STRING, TIMESTAMP, TIMESTAMP_NS, VARCHAR]",
                drawTypeChanges(metadata(ColumnType.LONG, -columnType), 0, true)
        );
    }

    // the names of the columns that 20 drops, each from the metadata, take
    private static String drawDrops(RecordMetadata metadata, boolean isLastTextColumnKept) {
        final Rnd rnd = new Rnd(42, 4242);
        final ObjList<FuzzTransaction> transactions = new ObjList<>();
        final TreeSet<String> columnNames = new TreeSet<>();
        try {
            int dropCount = 0;
            for (int i = 0; i < 20; i++) {
                final RecordMetadata droppedMetadata = FuzzTransactionGenerator.generateDropColumn(transactions, 0, 0, rnd, metadata, isLastTextColumnKept);
                if (droppedMetadata != null) {
                    dropCount++;
                    for (int c = 0, n = metadata.getColumnCount(); c < n; c++) {
                        if (metadata.getColumnType(c) > 0 && droppedMetadata.getColumnType(c) < 0) {
                            columnNames.add(metadata.getColumnName(c));
                        }
                    }
                }
            }
            // a drop that finds no column adds no transaction
            Assert.assertEquals(dropCount, transactions.size());
        } finally {
            Misc.freeObjListAndClear(transactions);
        }
        return columnNames.toString();
    }

    // the names of the types that 100 changes, each from the metadata, draw
    private static String drawTypeChanges(RecordMetadata metadata, long estimatedTotalRowCount, boolean isLastTextColumnKept) {
        final Rnd rnd = new Rnd(42, 4242);
        final ObjList<FuzzTransaction> transactions = new ObjList<>();
        final TreeSet<String> typeNames = new TreeSet<>();
        try {
            for (int i = 0; i < 100; i++) {
                final RecordMetadata changedMetadata = FuzzChangeColumnTypeOperation.generateColumnTypeChange(transactions, estimatedTotalRowCount, 0, 0, rnd, metadata, false, true, isLastTextColumnKept);
                Assert.assertNotNull(changedMetadata);
                final FuzzChangeColumnTypeOperation change = (FuzzChangeColumnTypeOperation) transactions.getLast().operationList.getQuick(0);
                typeNames.add(ColumnType.nameOf(change.getNewColumnType()));
            }
        } finally {
            Misc.freeObjListAndClear(transactions);
        }
        return typeNames.toString();
    }

    // rows over 5 days, in order with isNoSentinelTypeChangeEnabled, with frequent column type changes, drops and
    // CONVERT TO PARQUET
    private static ObjList<FuzzTransaction> generateSet(
            TableRecordMetadata sequencerMetadata,
            TableMetadata tableMetadata,
            Rnd rnd,
            boolean isNoSentinelTypeChangeEnabled
    ) {
        final long minTimestamp = MicrosTimestampDriver.floor("2024-01-01");
        return FuzzTransactionGenerator.generateSet(
                0,
                sequencerMetadata,
                tableMetadata,
                rnd,
                minTimestamp,
                minTimestamp + 5 * Micros.DAY_MICROS,
                100,
                100,
                false,
                0,
                0,
                0,
                0,
                0,
                0.1, // probabilityOfRemovingColumn
                0,
                0.5, // probabilityOfColumnTypeChange
                1, // probabilityOfDataInsert
                0,
                0,
                0.3, // probabilityOfConvertPartitionToParquet
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                5,
                new String[]{"a", "b", "c"},
                (int) sequencerMetadata.getMetadataVersion(),
                0,
                0,
                0,
                0,
                0,
                0,
                isNoSentinelTypeChangeEnabled
        );
    }

    // ts, the designated timestamp, then c1, c2, ... of the types, a negative one for a dropped column
    private static RecordMetadata metadata(int... columnTypes) {
        final FuzzTestColumnMeta metadata = new FuzzTestColumnMeta();
        metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
        for (int i = 0; i < columnTypes.length; i++) {
            metadata.add(new TableColumnMetadata("c" + (i + 1), columnTypes[i], IndexType.NONE, 0, false, null, i + 1, false));
        }
        metadata.setTimestampIndex(0);
        return metadata;
    }

    // Replays the column type changes and drops of the transactions on the columns of the table, and adds how many of
    // them take the last STRING, SYMBOL or VARCHAR column of the table away, other than a change of a text column to
    // BOOLEAN, BYTE or SHORT, to lossCounts: the drops to the first, the type changes to the second. Returns how many
    // changes of a text column to BOOLEAN, BYTE or SHORT the run makes. With isNoSentinelTypeChangeEnabled none of the
    // other changes and drops takes the last text column away before the first of them, or in the whole run when the
    // run makes none.
    private static int replayLastTextColumnLosses(
            RecordMetadata tableMetadata,
            ObjList<FuzzTransaction> transactions,
            boolean isNoSentinelTypeChangeEnabled,
            String context,
            int[] lossCounts
    ) {
        final LowerCaseCharSequenceIntHashMap columnTypes = new LowerCaseCharSequenceIntHashMap();
        int textColumnCount = 0;
        for (int i = 0, n = tableMetadata.getColumnCount(); i < n; i++) {
            columnTypes.put(tableMetadata.getColumnName(i), tableMetadata.getColumnType(i));
            textColumnCount += ColumnType.isSymbolOrStringOrVarchar(tableMetadata.getColumnType(i)) ? 1 : 0;
        }
        int textToNoSentinelChangeCount = 0;
        for (int i = 0, n = transactions.size(); i < n; i++) {
            final ObjList<FuzzTransactionOperation> operations = transactions.getQuick(i).operationList;
            for (int j = 0, m = operations.size(); j < m; j++) {
                final FuzzTransactionOperation operation = operations.getQuick(j);
                Assert.assertFalse(
                        context + ": the replay follows no added or renamed column",
                        operation instanceof FuzzAddColumnOperation || operation instanceof FuzzRenameColumnOperation
                );
                final int textColumnCountBefore = textColumnCount;
                boolean isTextToNoSentinelChange = false;
                if (operation instanceof FuzzChangeColumnTypeOperation change) {
                    final int columnType = columnTypes.get(change.getColumnName());
                    final int newColumnType = change.getNewColumnType();
                    Assert.assertTrue(context + ": no column " + change.getColumnName(), columnType > 0);
                    final boolean isTextBefore = ColumnType.isSymbolOrStringOrVarchar(columnType);
                    final boolean isTextAfter = ColumnType.isSymbolOrStringOrVarchar(newColumnType);
                    isTextToNoSentinelChange = isTextBefore && ColumnType.isNoNullSentinelFixedType(newColumnType);
                    textToNoSentinelChangeCount += isTextToNoSentinelChange ? 1 : 0;
                    textColumnCount += (isTextAfter ? 1 : 0) - (isTextBefore ? 1 : 0);
                    columnTypes.put(change.getColumnName(), newColumnType);
                } else if (operation instanceof FuzzDropColumnOperation drop) {
                    final int columnType = columnTypes.get(drop.getColumnName());
                    Assert.assertTrue(context + ": no column " + drop.getColumnName(), columnType > 0);
                    textColumnCount -= ColumnType.isSymbolOrStringOrVarchar(columnType) ? 1 : 0;
                    columnTypes.remove(drop.getColumnName());
                }
                if (textColumnCountBefore > 0 && textColumnCount == 0 && !isTextToNoSentinelChange) {
                    Assert.assertFalse(
                            context + ", transaction " + i + ": no text column left before the change to BOOLEAN, BYTE or SHORT",
                            isNoSentinelTypeChangeEnabled && textToNoSentinelChangeCount == 0
                    );
                    lossCounts[operation instanceof FuzzDropColumnOperation ? 0 : 1]++;
                }
            }
        }
        return textToNoSentinelChangeCount;
    }
}
