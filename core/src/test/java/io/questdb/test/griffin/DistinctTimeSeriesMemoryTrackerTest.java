/*******************************************************************************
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

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.engine.groupby.DistinctTimeSeriesRecordCursorFactory;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

/**
 * Exercises the per-query memory limit through {@link DistinctTimeSeriesRecordCursorFactory}'s
 * {@code dataMap}. Plain SELECT DISTINCT becomes (Async) GROUP BY; a window function in the
 * select list keeps DISTINCT, and a cached window over a designated-timestamp table gives it the
 * random-access, timestamp-ordered base this factory needs. The dataMap clears on every
 * designated-timestamp change, so it only grows under duplicated timestamps; a constant-timestamp
 * table makes it grow unbounded.
 */
public class DistinctTimeSeriesMemoryTrackerTest extends AbstractCairoTest {

    @Before
    public void setUpLimit() {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 3 * 1024 * 1024L);
    }

    @Test
    public void testFailsOnHighCardinality() throws Exception {
        // One shared timestamp: the dataMap never clears and grows with the distinct row
        // count until it trips the per-query limit. The window alone stays under the limit.
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE tab AS (" +
                            "  SELECT 0::timestamp ts, x v" +
                            "  FROM long_sequence(100_000)" +
                            ") TIMESTAMP(ts) PARTITION BY DAY"
            );
            drainWalQueue();
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile("SELECT ts, v, max(v) OVER () m FROM tab", sqlExecutionContext).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                long rows = 0;
                while (cursor.hasNext()) {
                    rows++;
                }
                Assert.assertEquals(100_000, rows);
            }
            final String query = "SELECT DISTINCT ts, v, max(v) OVER () m FROM tab";
            assertBreach(query);
            assertBatchMemoryLimit(query, 3 * 1024 * 1024L);
        });
    }

    @Test
    public void testRepeatedCursorRunsReleaseAllocations() throws Exception {
        // ~10 distinct rows per timestamp group: the dataMap grows then clears on each
        // timestamp change. Repeating the scan must release every byte each close frees and
        // each of() reopens. assertMemoryLeak around the loop catches a malloc/free asymmetry.
        assertMemoryLeak(() -> {
            execute(
                    "CREATE TABLE tab AS (" +
                            "  SELECT ((x / 10) * 1_000_000L)::timestamp ts, x v" +
                            "  FROM long_sequence(1000)" +
                            ") TIMESTAMP(ts) PARTITION BY DAY"
            );
            drainWalQueue();
            final String sql = "SELECT DISTINCT ts, v, max(v) OVER () m FROM tab";
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                assertInTree(factory, sql);
                for (int i = 0; i < 20; i++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        long rows = 0;
                        while (cursor.hasNext()) {
                            rows++;
                        }
                        // v is globally unique, so all 1000 rows are distinct; without this a
                        // cursor returning zero/wrong rows would still pass the leak check.
                        Assert.assertEquals(1000, rows);
                    }
                }
            }
        });
    }

    @Test
    public void testRoutesAndReturnsDistinctRows() throws Exception {
        // Monotonic timestamps: every row is distinct and the dataMap clears each step, so the scan
        // stays under the limit. The plan guard pins the run to DistinctTimeSeries; returns() self-leak-checks.
        assertQuery("SELECT DISTINCT ts, v, max(v) OVER () m FROM tab")
                .ddl("CREATE TABLE tab AS (SELECT (x * 1_000_000L)::timestamp ts, (x % 3)::long v FROM long_sequence(6)) TIMESTAMP(ts) PARTITION BY DAY")
                .timestamp("ts")
                .withPlanContaining("DistinctTimeSeries")
                .withBatchPlanContaining("Distinct", "output ordered by ts")
                .returns("""
                        ts\tv\tm
                        1970-01-01T00:00:01.000000Z\t1\t2
                        1970-01-01T00:00:02.000000Z\t2\t2
                        1970-01-01T00:00:03.000000Z\t0\t2
                        1970-01-01T00:00:04.000000Z\t1\t2
                        1970-01-01T00:00:05.000000Z\t2\t2
                        1970-01-01T00:00:06.000000Z\t0\t2
                        """);
    }

    private static void assertBreach(String sql) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            final CompiledQuery cq = compiler.compile(sql, sqlExecutionContext);
            try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                assertInTree(factory, sql);
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    //noinspection StatementWithEmptyBody
                    while (cursor.hasNext()) {
                        // drain until breach
                    }
                    Assert.fail("expected per-query memory breach");
                } catch (CairoException e) {
                    Assert.assertTrue("expected isOutOfMemory(), got: " + e.getFlyweightMessage(), e.isOutOfMemory());
                    TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
                    TestUtils.assertContains(e.getFlyweightMessage(), "workload=QUERY");
                }
            }
        }
    }

    private static void assertInTree(RecordCursorFactory factory, String sql) throws Exception {
        if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
            // BATCH wraps the compiled pipeline in BatchRecordCursorFactory whose TextPlanSink omits notes; pin via EXPLAIN.
            final String plan = TestUtils.printSqlToString(engine, sqlExecutionContext, "EXPLAIN " + sql, new StringSink());
            TestUtils.assertContains(plan, "Distinct");
            TestUtils.assertContains(plan, "output ordered by ts");
            return;
        }
        RecordCursorFactory cur = factory;
        while (cur != null) {
            if (cur instanceof DistinctTimeSeriesRecordCursorFactory) {
                return;
            }
            RecordCursorFactory next = cur.getBaseFactory();
            if (next == cur) {
                break;
            }
            cur = next;
        }
        Assert.fail("expected DistinctTimeSeriesRecordCursorFactory in base chain of " + factory.getClass().getSimpleName());
    }
}
