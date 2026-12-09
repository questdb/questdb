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
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class FuzzTransactionGeneratorTest extends AbstractCairoTest {
    private static final int DRAWS = 200;
    private static final int RUNS = 20;
    private static final int[] TEXT_TYPES = {ColumnType.STRING, ColumnType.SYMBOL, ColumnType.VARCHAR};

    @Test
    public void testColumnTypeChangeKeepsLastTextColumn() {
        final Rnd rnd = new Rnd();
        final ObjList<FuzzTransaction> transactions = new ObjList<>();
        try {
            for (int textType : TEXT_TYPES) {
                final RecordMetadata metadata = metadata(textType);
                int keptLosses = 0;
                int losses = 0;
                for (int i = 0; i < DRAWS; i++) {
                    if (!isTextAt(generateColumnTypeChange(transactions, rnd, metadata, true), 1)) {
                        keptLosses++;
                    }
                    if (!isTextAt(generateColumnTypeChange(transactions, rnd, metadata, false), 1)) {
                        losses++;
                    }
                }
                Assert.assertEquals(ColumnType.nameOf(textType), 0, keptLosses);
                Assert.assertTrue(ColumnType.nameOf(textType), losses > 0);
            }

            // one of two text columns may still change to another type
            final RecordMetadata metadata = metadata(ColumnType.STRING, ColumnType.VARCHAR);
            int losses = 0;
            for (int i = 0; i < DRAWS; i++) {
                final RecordMetadata changed = generateColumnTypeChange(transactions, rnd, metadata, true);
                if (!isTextAt(changed, 1) || !isTextAt(changed, 2)) {
                    losses++;
                }
            }
            Assert.assertTrue(losses > 0);
        } finally {
            Misc.freeObjListAndClear(transactions);
        }
    }

    @Test
    public void testDropColumnKeepsLastTextColumn() {
        final Rnd rnd = new Rnd();
        final ObjList<FuzzTransaction> transactions = new ObjList<>();
        try {
            for (int textType : TEXT_TYPES) {
                final RecordMetadata metadata = metadata(textType, ColumnType.INT);
                int keptLosses = 0;
                int losses = 0;
                for (int i = 0; i < DRAWS; i++) {
                    if (!isTextAt(FuzzTransactionGenerator.generateDropColumn(transactions, 1, 1, rnd, metadata, true), 1)) {
                        keptLosses++;
                    }
                    if (!isTextAt(FuzzTransactionGenerator.generateDropColumn(transactions, 1, 1, rnd, metadata, false), 1)) {
                        losses++;
                    }
                }
                Assert.assertEquals(ColumnType.nameOf(textType), 0, keptLosses);
                Assert.assertTrue(ColumnType.nameOf(textType), losses > 0);

                // nothing else to drop
                final int transactionCount = transactions.size();
                Assert.assertNull(FuzzTransactionGenerator.generateDropColumn(transactions, 1, 1, rnd, metadata(textType), true));
                Assert.assertEquals(transactionCount, transactions.size());
            }
        } finally {
            Misc.freeObjListAndClear(transactions);
        }
    }

    @Test
    public void testGenerateSetKeepsLastTextColumnUntilNoSentinelChange() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, s STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            final TableToken tableToken = engine.verifyTableName("t");
            try (
                    TableRecordMetadata sequencerMetadata = engine.getLegacyMetadata(tableToken);
                    TableMetadata tableMetadata = engine.getTableMetadata(tableToken)
            ) {
                final Rnd rnd = new Rnd(42, 4242);
                int changedRuns = 0;
                for (int run = 0; run < RUNS; run++) {
                    final ObjList<FuzzTransaction> transactions = generateSet(sequencerMetadata, tableMetadata, rnd);
                    try {
                        int columnType = ColumnType.STRING;
                        int noSentinelChanges = 0;
                        for (int i = 0, n = transactions.size(); i < n; i++) {
                            final ObjList<FuzzTransactionOperation> operations = transactions.getQuick(i).operationList;
                            for (int j = 0, m = operations.size(); j < m; j++) {
                                final FuzzTransactionOperation operation = operations.getQuick(j);
                                if (operation instanceof FuzzDropColumnOperation) {
                                    Assert.assertEquals("run " + run + " dropped s before the change", 1, noSentinelChanges);
                                    columnType = ColumnType.UNDEFINED;
                                } else if (operation instanceof FuzzChangeColumnTypeOperation change) {
                                    final int newColumnType = change.getNewColumnType();
                                    if (ColumnType.isSymbolOrStringOrVarchar(columnType) && ColumnType.isNoNullSentinelFixedType(newColumnType)) {
                                        Assert.assertEquals("run " + run + " made the change twice", 0, noSentinelChanges);
                                        noSentinelChanges++;
                                    } else if (noSentinelChanges == 0) {
                                        Assert.assertTrue(
                                                "run " + run + " changed s to " + ColumnType.nameOf(newColumnType) + " before the change",
                                                ColumnType.isSymbolOrStringOrVarchar(newColumnType)
                                        );
                                    }
                                    columnType = newColumnType;
                                }
                            }
                        }
                        changedRuns += noSentinelChanges;
                    } finally {
                        Misc.freeObjListAndClear(transactions);
                    }
                }
                // A run may end before the change comes due, or draw no type change after it.
                Assert.assertTrue("runs that made the change: " + changedRuns, changedRuns >= RUNS / 2);
            }
        });
    }

    private static RecordMetadata generateColumnTypeChange(
            ObjList<FuzzTransaction> transactions,
            Rnd rnd,
            RecordMetadata metadata,
            boolean isLastTextKept
    ) {
        return FuzzChangeColumnTypeOperation.generateColumnTypeChange(transactions, 1_000, 1, 1, rnd, metadata, false, true, isLastTextKept);
    }

    private static ObjList<FuzzTransaction> generateSet(
            TableRecordMetadata sequencerMetadata,
            TableMetadata tableMetadata,
            Rnd rnd
    ) {
        final long minTimestamp = 1_704_067_200_000_000L;
        return FuzzTransactionGenerator.generateSet(
                0,
                sequencerMetadata,
                tableMetadata,
                rnd,
                minTimestamp,
                minTimestamp + 5 * 86_400_000_000L,
                100,
                100,
                false,
                0,
                0,
                0,
                0,
                0,
                0.2,
                0,
                0.2,
                1,
                0,
                0,
                0.1,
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
                true
        );
    }

    private static boolean isTextAt(RecordMetadata metadata, int columnIndex) {
        return ColumnType.isSymbolOrStringOrVarchar(metadata.getColumnType(columnIndex));
    }

    private static RecordMetadata metadata(int... columnTypes) {
        final FuzzTestColumnMeta metadata = new FuzzTestColumnMeta();
        metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
        for (int i = 0; i < columnTypes.length; i++) {
            metadata.add(new TableColumnMetadata("c" + (i + 1), columnTypes[i], IndexType.NONE, 0, false, null, i + 1, false));
        }
        metadata.setTimestampIndex(0);
        return metadata;
    }
}
