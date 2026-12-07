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
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import org.junit.Assert;
import org.junit.Test;

public class FuzzTransactionGeneratorTest {
    private static final int DRAWS = 200;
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

    private static RecordMetadata generateColumnTypeChange(
            ObjList<FuzzTransaction> transactions,
            Rnd rnd,
            RecordMetadata metadata,
            boolean isLastTextKept
    ) {
        return FuzzChangeColumnTypeOperation.generateColumnTypeChange(transactions, 1_000, 1, 1, rnd, metadata, false, true, isLastTextKept);
    }

    private static boolean isTextAt(RecordMetadata metadata, int columnIndex) {
        final int columnType = metadata.getColumnType(columnIndex);
        return columnType == ColumnType.STRING || columnType == ColumnType.SYMBOL || columnType == ColumnType.VARCHAR;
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
