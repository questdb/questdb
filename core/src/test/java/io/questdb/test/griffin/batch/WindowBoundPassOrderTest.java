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

package io.questdb.test.griffin.batch;

import io.questdb.PropertyKey;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.engine.functions.catalogue.TxIDCurrentFunctionFactory;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class WindowBoundPassOrderTest extends AbstractCairoTest {
    private static final String FRAME = " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)";
    private static final String VALUE = "(CASE WHEN x=3 THEN 'bad_window_value' ELSE '1' END)::STRING::DECIMAL(30,0)";

    @Test
    public void testWholeFunctionsVisitTheirForwardSortedAndBackwardPassesInOrder() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            final QueryEngine initial = sqlExecutionContext.getQueryEngine();
            try {
                execute("CREATE TABLE d AS (SELECT x,x::TIMESTAMP ts FROM long_sequence(13)) TIMESTAMP(ts)");
                for (String moving : new String[]{"rnd_int(0,2,0)", "txid_current()%3"}) {
                    for (int keyRow : new int[]{0, 2, 3, 4}) {
                        final String key = keyRow == 0 ? "CASE WHEN x=7 THEN " + moving + " ELSE 0 END"
                                : "CASE WHEN x=" + keyRow + " THEN ((CASE WHEN x=" + keyRow
                                + " THEN 'bad_partition_key' ELSE '1' END)::STRING::DECIMAL(30,0))::LONG ELSE " + moving + " END";
                        for (String keyOrder : new String[]{"ts", "x DESC"}) {
                            for (String valueOrder : new String[]{"ts", "x DESC"}) {
                                final String sum = "sum(" + VALUE + ") OVER (PARTITION BY x%3 ORDER BY " + valueOrder + FRAME;
                                for (String call : new String[]{"count(*)", "last_value(x) IGNORE NULLS"}) {
                                    final boolean independent = keyOrder.equals("x DESC") && valueOrder.equals("x DESC") && call.startsWith("last_value");
                                    final String keyed = call + " OVER (PARTITION BY " + key + " ORDER BY " + keyOrder + FRAME;
                                    for (String projection : new String[]{sum + "," + keyed, keyed + "," + sum}) {
                                        final String sql = "SELECT x," + projection + " FROM d";
                                        if (independent) {
                                            // LAST walks ascending x and SUM walks descending x. Each whole comparator group
                                            // finishes its first pass before the next starts. Both orders occur on LEGACY.
                                            final Outcome keyFirst = traversal(sql, key, sum, true);
                                            final Outcome sumFirst = traversal(sql, key, sum, false);
                                            for (QueryEngine engine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                                                final Outcome actual = repeatedFailure(sql, engine);
                                                Assert.assertTrue(sql + " expected " + keyFirst + " or " + sumFirst + ", got " + actual,
                                                        actual.equals(keyFirst) || actual.equals(sumFirst));
                                            }
                                            if (keyRow > 0) {
                                                final String soleBadKey = sql.replace(VALUE, "x::DECIMAL(30,0)");
                                                Assert.assertEquals(soleBadKey, repeatedFailure(soleBadKey, QueryEngine.LEGACY),
                                                        repeatedFailure(soleBadKey, QueryEngine.BATCH));
                                            }
                                        } else {
                                            Assert.assertEquals(sql, repeatedFailure(sql, QueryEngine.LEGACY), repeatedFailure(sql, QueryEngine.BATCH));
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setRandom(null);
                sqlExecutionContext.setQueryEngine(initial);
            }
        });
    }

    // The standalone key projection visits the same 13 source rows as LAST's ascending first pass.
    // Its own result-producing pass on a stored key has no observable value to replay before SUM.
    private static Outcome traversal(String combined, String key, String sum, boolean keyFirst) throws Exception {
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
        final Rnd random = new Rnd(513, 983);
        final long before = TxIDCurrentFunctionFactory.getTxID();
        if (keyFirst) {
            final String keySql = "SELECT " + key + " FROM d ORDER BY ts";
            try (RecordCursorFactory f = select(keySql)) {
                final Outcome failure = readFailure(f, keySql, combined, random, before);
                if (failure != null) {
                    return failure;
                }
            }
        }
        final String valueSql = "SELECT " + sum + " FROM d";
        try (RecordCursorFactory f = select(valueSql)) {
            final Outcome failure = readFailure(f, valueSql, combined, random, before);
            Assert.assertNotNull(valueSql, failure);
            return failure;
        }
    }

    private static Outcome repeatedFailure(String sql, QueryEngine mode) throws Exception {
        sqlExecutionContext.setQueryEngine(mode);
        try (RecordCursorFactory factory = select(sql)) {
            final Outcome first = readFailure(factory, sql, sql, new Rnd(513, 983), TxIDCurrentFunctionFactory.getTxID());
            Assert.assertNotNull(sql, first);
            Assert.assertEquals(sql, first, readFailure(factory, sql, sql, new Rnd(513, 983), TxIDCurrentFunctionFactory.getTxID()));
            return first;
        }
    }

    private static Outcome readFailure(RecordCursorFactory factory, String source, String combined, Rnd random, long before) throws Exception {
        sqlExecutionContext.setRandom(random);
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), new StringSink(), true, false);
            return null;
        } catch (ImplicitCastException error) {
            for (String token : new String[]{"bad_partition_key", "bad_window_value"}) {
                if (error.getMessage().contains(token)) {
                    final int position = error.getPosition();
                    Assert.assertEquals(source, source.indexOf("::STRING", source.indexOf(token)), position);
                    return new Outcome(token, combined.indexOf(token) + position - source.indexOf(token),
                            TxIDCurrentFunctionFactory.getTxID() - before, random.nextLong());
                }
            }
            throw error;
        }
    }

    private record Outcome(String message, int position, long transactions, long nextRandom) {
    }
}
