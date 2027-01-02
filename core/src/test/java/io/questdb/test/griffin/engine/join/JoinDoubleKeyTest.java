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

package io.questdb.test.griffin.engine.join;

import io.questdb.cairo.TableWriter;
import io.questdb.griffin.QueryEngine;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class JoinDoubleKeyTest extends AbstractCairoTest {
    private static final double[] VALUES = {
            0.0, 7.5e-11, 1.5e-10, -0.0, Double.NaN, Double.longBitsToDouble(0x7ff8000000000042L), Double.NaN
    };

    @Test
    public void testScalarToleranceAndStoredDoubleKeyIdentity() throws Exception {
        assertMemoryLeak(() -> {
            for (String table : new String[]{"a", "b"}) {
                execute("create table " + table + " (id int, value double)");
                try (TableWriter writer = getWriter(table)) {
                    for (int i = 0; i < VALUES.length; i++) {
                        TableWriter.Row row = writer.newRow();
                        row.putInt(0, i);
                        if (i != VALUES.length - 1) {
                            row.putDouble(1, VALUES[i]);
                        }
                        row.append();
                    }
                    writer.commit();
                }
            }
            try (var factory = select("select value from a"); var cursor = factory.getCursor(sqlExecutionContext)) {
                for (double value : VALUES) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(Double.doubleToRawLongBits(value), Double.doubleToRawLongBits(cursor.getRecord().getDouble(0)));
                }
                Assert.assertFalse(cursor.hasNext());
            }
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine backend : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(backend);
                    check("(a.value - b.value) = 0.0 where a.id < 3 and b.id < 3", "Cross Join",
                            "0\t0\n0\t1\n1\t0\n1\t1\n1\t2\n2\t1\n2\t2\n");
                    check("(a.value - b.value) = 0.0", "Cross Join",
                            "0\t0\n0\t1\n0\t3\n1\t0\n1\t1\n1\t2\n1\t3\n2\t1\n2\t2\n3\t0\n3\t1\n3\t3\n");
                    check("a.value = b.value", "Hash Join",
                            backend == QueryEngine.BATCH
                                    // BATCH hash-join keys canonicalize -0.0 to +0.0 and all NaN payloads to canonical NaN,
                                    // while preserving exact equality without epsilon tolerance for finite non-zero values.
                                    ? "0\t0\n0\t3\n1\t1\n2\t2\n3\t0\n3\t3\n4\t4\n4\t5\n4\t6\n5\t4\n5\t5\n5\t6\n6\t4\n6\t5\n6\t6\n"
                                    : "0\t0\n1\t1\n2\t2\n3\t3\n4\t4\n4\t6\n5\t5\n6\t4\n6\t6\n");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    private static void check(String condition, String join, String expected) throws Exception {
        final String sql = "select a.id i, b.id j from a join b on " + condition + " order by a.id, b.id";
        final StringSink sink = new StringSink();
        TestUtils.printSql(engine, sqlExecutionContext, "explain " + sql, sink);
        TestUtils.assertContains(sink, join);
        TestUtils.printSql(engine, sqlExecutionContext, sql, sink);
        TestUtils.assertEquals("i\tj\n" + expected, sink);
    }
}
