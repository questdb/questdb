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

package io.questdb.test.griffin;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import static io.questdb.test.griffin.ParallelHashJoinTestUtils.*;

/**
 * The symbol tables that the parallel hash join hands its consumer for SYMBOL columns. A column that
 * a LEFT join NULL-extends reads NULL for a left row without a match, so its shared and fresh tables
 * report that they hold NULL, as the serial outer joins' do, even when the table's dictionary has no
 * NULL; the columns of the left input and of an INNER join's build input report what their
 * dictionaries hold. Consumers such as a WINDOW JOIN on a SYMBOL key read that report to decide
 * whether a NULL key can match. Every case checks the report against the ordinary plan's, in both
 * orientations of a first INNER join that may swap its inputs, and reads the texts of the keys
 * through the tables.
 */
public class AsyncHashJoinNullExtendedSymbolTableTest extends AbstractCairoTest {

    @Override
    @Before
    public void setUp() {
        super.setUp();
        sqlExecutionContext.setParallelHashJoinEnabled(true);
    }

    @Test
    public void testInnerJoinKeepsDictionaryReport() throws Exception {
        assertMemoryLeak(() -> {
            createTables(3, 10);
            assertSymbolTables(
                    "SELECT l.id, l.ls, r.rs FROM l JOIN r ON l.id = r.id",
                    new boolean[]{false, false, false},
                    null
            );
        });
    }

    @Test
    public void testLeftJoinBuildColumnIncludesNull() throws Exception {
        assertMemoryLeak(() -> {
            createTables(10, 3);
            // The left input's column reports its dictionary, which has no NULL; the build input's
            // column reads NULL for the left rows 4 to 10.
            assertSymbolTables(
                    "SELECT l.id, l.ls, r.rs FROM l LEFT JOIN r ON l.id = r.id",
                    new boolean[]{false, false, true},
                    null
            );
            // A post-join filter that keeps the NULL-extended rows, and an ON residual.
            assertSymbolTables(
                    "SELECT l.id, l.ls, r.rs FROM l LEFT JOIN r ON l.id = r.id WHERE r.rs IS NULL OR l.id > 0",
                    new boolean[]{false, false, true},
                    null
            );
            assertSymbolTables(
                    "SELECT l.id, l.ls, r.rs FROM l LEFT JOIN r ON l.id = r.id AND r.rs <> 'r2'",
                    new boolean[]{false, false, true},
                    null
            );
        });
    }

    @Test
    public void testLeftJoinBuildColumnWithNullInDictionary() throws Exception {
        assertMemoryLeak(() -> {
            createTables(10, 3);
            // A dictionary that holds NULL already reports it, with or without the LEFT join.
            execute("INSERT INTO r VALUES (2, NULL)");
            execute("INSERT INTO l VALUES (11, 1, NULL)");
            assertSymbolTables(
                    "SELECT l.id, l.ls, r.rs FROM l LEFT JOIN r ON l.id = r.id",
                    new boolean[]{false, true, true},
                    null
            );
        });
    }

    @Test
    public void testLeftJoinStackedOverSwapCandidate() throws Exception {
        assertMemoryLeak(() -> {
            // l, the smaller input, swaps the first join; the later LEFT join's d column reads NULL for
            // the rows of l whose k has no match in d, and the INNER join's columns do not.
            createTables(3, 10);
            final String sql = "SELECT l.id, l.ls, r.rs, d.ds FROM l JOIN r ON l.id = r.id LEFT JOIN d ON l.k = d.k";
            assertSymbolTables(sql, new boolean[]{false, false, false, true}, true);
            // l, the larger input, keeps the query's orientation.
            execute("DROP TABLE l");
            execute("DROP TABLE r");
            execute("DROP TABLE d");
            createTables(10, 3);
            assertSymbolTables(sql, new boolean[]{false, false, false, true}, false);
        });
    }

    // Compiles the query with the operator on and checks, over two executions of the factory, which
    // SYMBOL columns' shared and fresh tables report NULL, against the expectation and the ordinary
    // plan, that the shared table is the same on each call, and that both tables give the text of each
    // row's key; null for the column of another type. isSwapped, when not null, is the orientation that
    // each execution takes.
    private static void assertSymbolTables(String sql, boolean[] isNullReported, Boolean isSwapped) throws Exception {
        final boolean[] ordinaryReport = reportNull(sql, false, null);
        for (int c = 0; c < isNullReported.length; c++) {
            Assert.assertEquals(sql + ", column " + c, isNullReported[c], ordinaryReport[c]);
        }
        assertParallelHashJoin(sql, sqlExecutionContext);
        final boolean[] report = reportNull(sql, true, isSwapped);
        for (int c = 0; c < isNullReported.length; c++) {
            Assert.assertEquals(sql + ", column " + c, isNullReported[c], report[c]);
        }
    }

    private static void createTables(int leftRows, int rightRows) throws Exception {
        execute("CREATE TABLE l (id INT, k INT, ls SYMBOL)");
        execute("INSERT INTO l SELECT x::INT, (x % 2)::INT, 'l' || x FROM long_sequence(" + leftRows + ")");
        execute("CREATE TABLE r (id INT, rs SYMBOL)");
        execute("INSERT INTO r SELECT x::INT, 'r' || x FROM long_sequence(" + rightRows + ")");
        // d matches the odd ks of l alone.
        execute("CREATE TABLE d (k INT, ds SYMBOL)");
        execute("INSERT INTO d VALUES (1, 'd1')");
    }

    // The NULL report of each SYMBOL column's tables, over two executions of one factory, whose
    // shared and fresh tables agree on it.
    private static boolean[] reportNull(String sql, boolean isParallel, Boolean isSwapped) throws Exception {
        sqlExecutionContext.setParallelHashJoinEnabled(isParallel);
        try (RecordCursorFactory factory = select(sql)) {
            final AsyncHashJoinRecordCursorFactory join = find(factory);
            Assert.assertEquals(sql, isParallel, join != null);
            final int columnCount = factory.getMetadata().getColumnCount();
            final boolean[] report = new boolean[columnCount];
            for (int run = 0; run < 2; run++) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    if (join != null && isSwapped != null) {
                        Assert.assertEquals(sql, isSwapped, join.getAtom().isSwapped());
                    }
                    final ObjList<SymbolTable> shared = new ObjList<>();
                    final ObjList<SymbolTable> fresh = new ObjList<>();
                    try {
                        for (int c = 0; c < columnCount; c++) {
                            if (!ColumnType.isSymbol(factory.getMetadata().getColumnType(c))) {
                                continue;
                            }
                            final SymbolTable sharedTable = cursor.getSymbolTable(c);
                            shared.extendAndSet(c, sharedTable);
                            Assert.assertSame(sql, sharedTable, cursor.getSymbolTable(c));
                            final SymbolTable freshTable = cursor.newSymbolTable(c);
                            fresh.extendAndSet(c, freshTable);
                            final StaticSymbolTable sharedStatic = sharedTable.getStaticSymbolTable();
                            final StaticSymbolTable freshStatic = freshTable.getStaticSymbolTable();
                            Assert.assertNotNull(sql, sharedStatic);
                            Assert.assertNotNull(sql, freshStatic);
                            // A table column's tables, wrapped or not, keep their reader for exports.
                            Assert.assertNotNull(sql, sharedTable.getBackingSymbolMapReader());
                            Assert.assertNotNull(sql, freshTable.getBackingSymbolMapReader());
                            report[c] = sharedStatic.containsNullValue();
                            Assert.assertEquals(sql, report[c], freshStatic.containsNullValue());
                        }
                        final Record record = cursor.getRecord();
                        while (cursor.hasNext()) {
                            for (int c = 0; c < columnCount; c++) {
                                final SymbolTable sharedTable = shared.getQuiet(c);
                                if (sharedTable == null) {
                                    continue;
                                }
                                final CharSequence value = record.getSymA(c);
                                final int key = record.getInt(c);
                                if (value == null) {
                                    Assert.assertEquals(sql, SymbolTable.VALUE_IS_NULL, key);
                                    Assert.assertTrue(sql, report[c]);
                                } else {
                                    Assert.assertEquals(sql, value.toString(), String.valueOf(sharedTable.valueOf(key)));
                                    Assert.assertEquals(sql, value.toString(), String.valueOf(fresh.getQuick(c).valueOf(key)));
                                    Assert.assertEquals(sql, key, sharedTable.getStaticSymbolTable().keyOf(value));
                                }
                            }
                        }
                    } finally {
                        Misc.freeObjListIfCloseable(fresh);
                    }
                }
            }
            return report;
        } finally {
            sqlExecutionContext.setParallelHashJoinEnabled(true);
        }
    }
}
