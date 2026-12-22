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

package io.questdb.test.griffin.engine.functions.catalogue;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class CursorDereferenceFunctionFactoryTest extends AbstractCairoTest {
    @Test
    public void testCatalogue() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table pg_test(a int)");
            assertQuery("select (pg_catalog.pg_class()).relnamespace x, pg_catalog.pg_class() from long_sequence(10);")
                    .noRandomAccess()
                    .returns("""
                            x\tpg_class
                            11\t
                            2200\t
                            11\t
                            2200\t
                            11\t
                            2200\t
                            11\t
                            2200\t
                            11\t
                            2200\t
                            11\t
                            2200\t
                            11\t
                            2200\t
                            11\t
                            2200\t
                            11\t
                            2200\t
                            11\t
                            2200\t
                            """);
        });
    }

    @Test
    public void testNestedFieldLifetimeAndValidation() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table pg_test(a int)");
            final String sql = "select x, pg_catalog.pg_class() r, (pg_catalog.pg_class()).relnamespace ns from long_sequence(2051)";
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    assertNestedRows(sql, false);
                    if (mode == QueryEngine.BATCH) {
                        assertNestedRows(sql + " order by x desc, ns", true);
                    }
                    for (String field : new String[]{"missing_field", "relname"}) {
                        for (int rows = 0; rows < 2; rows++) {
                            final String invalid = "select (pg_catalog.pg_class())." + field + " from long_sequence(" + rows + ")";
                            final SqlException failure = Assert.assertThrows(SqlException.class, () -> {
                                try (RecordCursorFactory ignored = select(invalid)) {
                                    Assert.fail(invalid);
                                }
                            });
                            Assert.assertEquals(invalid.indexOf(field), failure.getPosition());
                            TestUtils.assertContains(failure.getFlyweightMessage(), field.equals("relname") ? "unsupported column type" : "Invalid column");
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    private void assertNestedRows(String sql, boolean descending) throws Exception {
        final int[] namespaces = {11, 2200};
        try (RecordCursorFactory factory = select(sql)) {
            final var nested = factory.getMetadata().getMetadata(1);
            Assert.assertNotNull(nested);
            final int name = nested.getColumnIndex("relname");
            final int ns = nested.getColumnIndex("relnamespace");
            Assert.assertEquals(ColumnType.INT, nested.getColumnType(ns));
            for (int pass = 0; pass < 2; pass++) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record record = cursor.getRecord();
                    for (int i = 0; i < 2051; i++) {
                        for (int expected : namespaces) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(descending ? 2051 - i : i + 1, record.getLong(0));
                            Assert.assertEquals(expected, record.getInt(2));
                            final Record fields = record.getRecord(1);
                            Assert.assertEquals(expected, fields.getInt(ns));
                            TestUtils.assertEquals(expected == 11 ? "pg_class" : "pg_test", fields.getStrA(name));
                            Assert.assertEquals(expected, record.getRecord(1).getInt(ns));
                        }
                    }
                    Assert.assertFalse(cursor.hasNext());
                }
            }
        }
    }
}
