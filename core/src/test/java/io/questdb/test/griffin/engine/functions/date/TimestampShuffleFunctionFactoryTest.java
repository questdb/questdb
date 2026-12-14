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
package io.questdb.test.griffin.engine.functions.date;

import io.questdb.PropertyKey;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.table.AsyncFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncJitFilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.FilteredRecordCursorFactory;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.griffin.engine.AbstractFunctionFactoryTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

public class TimestampShuffleFunctionFactoryTest extends AbstractFunctionFactoryTest {

    @Override
    @Before
    public void setUp() {
        super.setUp();
        sqlExecutionContext.setRandom(new Rnd() {
            boolean ran;
            long val;

            @Override
            public long nextPositiveLong() {
                if (!ran) {
                    val = super.nextPositiveLong();
                    ran = true;
                }
                return val;
            }
        });
    }

    @Test
    public void testEndBeforeStart() throws SqlException {
        call(1000000L, 0L).andInit(sqlExecutionContext).andAssertTimestamp(643856L);
        call(1000000L, 0L).andInit(sqlExecutionContext).andAssertTimestamp(643856L);
    }

    @Test
    public void testFunctionPropertiesAndNullBounds() throws SqlException {
        functions.add(getFunctionFactory());
        final var parser = createFunctionParser();
        final var metadata = new GenericRecordMetadata();
        final Function func = parseFunction("timestamp_shuffle(0, 1000000)", metadata, parser);
        Assert.assertTrue(func.isNonDeterministic());
        Assert.assertTrue(func.isRandom());
        Assert.assertFalse(func.isStableWithinExecution());
        Assert.assertTrue(func.shouldMemoize());
        Assert.assertFalse(func.isConstant());
        Assert.assertFalse(func.isThreadSafe());

        final Function nullStart = parseFunction("timestamp_shuffle(null, 1000000)", metadata, parser);
        Assert.assertTrue(nullStart.isConstant());
        Assert.assertFalse(nullStart.isNonDeterministic());
        Assert.assertEquals(Numbers.LONG_NULL, nullStart.getTimestamp(null));

        final Function nullEnd = parseFunction("timestamp_shuffle(0, null)", metadata, parser);
        Assert.assertTrue(nullEnd.isConstant());
        Assert.assertFalse(nullEnd.isNonDeterministic());
        Assert.assertEquals(Numbers.LONG_NULL, nullEnd.getTimestamp(null));
    }

    @Test
    public void testMemoizationInProjection() throws Exception {
        assertMemoryLeak(() -> {
            allowFunctionMemoization();
            sqlExecutionContext.setRandom(new Rnd(42, 99));
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    RecordCursorFactory factory = compiler.compile(
                            "SELECT timestamp_shuffle('2020-01-01', '2020-01-02') ts, ts AS ts2 FROM long_sequence(5)",
                            sqlExecutionContext
                    ).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertFalse(factory.recordCursorSupportsRandomAccess());
                final Record rec = cursor.getRecord();
                int count = 0;
                while (cursor.hasNext()) {
                    Assert.assertEquals(rec.getTimestamp(0), rec.getTimestamp(1));
                    count++;
                }
                Assert.assertEquals(5, count);
            }
        });
    }

    @Test
    public void testRejectedInMaterializedView() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            assertException(
                    "CREATE MATERIALIZED VIEW mv AS (SELECT ts, count() c FROM t WHERE ts > timestamp_shuffle('2020-01-01', '2020-01-02') SAMPLE BY 1h)",
                    71,
                    "non-deterministic function cannot be used in materialized view: timestamp_shuffle"
            );
        });
    }

    @Test
    public void testStartBeforeEnd() throws SqlException {
        call(0L, 1000000L).andInit(sqlExecutionContext).andAssertTimestamp(643856L);
    }

    @Test
    public void testVanilla() throws Exception {
        assertQuery("select timestamp_shuffle(0, 1000000) from long_sequence(1)")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("timestamp_shuffle\n" +
                        "1970-01-01T00:00:00.643856Z\n");
        assertQuery("select timestamp_shuffle(1::timestamp, 1000000::timestamp_ns) from long_sequence(1)")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("timestamp_shuffle\n" +
                        "1970-01-01T00:00:00.000967856Z\n");
    }

    @Test
    public void testWhereFilterRepeatableAcrossParallelWorkersAndMidStreamToTop() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100);
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE a AS (
                        SELECT
                            x AS id,
                            (x % 7)::INT AS k,
                            timestamp_sequence('2020-01-01T00:00:00.000000Z', 30_000_000L) AS t
                        FROM long_sequence(2000)
                    ) TIMESTAMP(t) PARTITION BY DAY
                    """);

            for (int workers : new int[]{0, 4}) {
                final SqlExecutionContext ctx = new SqlExecutionContextImpl(engine, workers)
                        .with(AllowAllSecurityContext.INSTANCE);
                ctx.setParallelFilterEnabled(true);
                ctx.setJitMode(SqlJitMode.JIT_MODE_ENABLED);

                final String query = "SELECT a.id, a.k FROM a WHERE a.t > timestamp_shuffle('2020-01-01', '2020-01-02')";
                final StringSink run1 = new StringSink();
                final StringSink run2 = new StringSink();
                try (
                        SqlCompiler compiler = engine.getSqlCompiler();
                        RecordCursorFactory factory = compiler.compile(query, ctx).getRecordCursorFactory()
                ) {
                    Assert.assertFalse("unstable filter must not use AsyncFilteredRecordCursorFactory",
                            containsFactory(factory, AsyncFilteredRecordCursorFactory.class));
                    Assert.assertFalse("unstable filter must not use AsyncJitFilteredRecordCursorFactory",
                            containsFactory(factory, AsyncJitFilteredRecordCursorFactory.class));
                    Assert.assertTrue("unstable filter must use serial FilteredRecordCursorFactory",
                            containsFactory(factory, FilteredRecordCursorFactory.class));

                    ctx.setRandom(new Rnd(12345L, 67890L));
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), run1);
                    }

                    ctx.setRandom(new Rnd(12345L, 67890L));
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), run2);
                    }
                    TestUtils.assertEquals(run1, run2);
                }

                // Mid-stream toTop() repeatability (CROSS JOIN with LIMIT 5 rewinds inner cursor after 5 rows).
                final String crossJoinQuery = """
                        SELECT s.x, r.id, r.k
                        FROM long_sequence(3) s
                        CROSS JOIN (
                            SELECT a.id, a.k FROM a
                            WHERE a.t > timestamp_shuffle('2020-01-01', '2020-01-02')
                            LIMIT 5
                        ) r
                        """;
                ctx.setRandom(new Rnd(12345L, 67890L));
                try (
                        SqlCompiler compiler = engine.getSqlCompiler();
                        RecordCursorFactory factory = compiler.compile(crossJoinQuery, ctx).getRecordCursorFactory();
                        RecordCursor cursor = factory.getCursor(ctx)
                ) {
                    final Record rec = cursor.getRecord();
                    final long[] expectedIds = new long[5];
                    final int[] expectedKs = new int[5];
                    for (int outer = 1; outer <= 3; outer++) {
                        for (int row = 0; row < 5; row++) {
                            Assert.assertTrue("missing row at outer=" + outer + ", row=" + row, cursor.hasNext());
                            Assert.assertEquals(outer, rec.getLong(0));
                            if (outer == 1) {
                                expectedIds[row] = rec.getLong(1);
                                expectedKs[row] = rec.getInt(2);
                            } else {
                                Assert.assertEquals("mid-stream toTop diverged at outer=" + outer + ", row=" + row,
                                        expectedIds[row], rec.getLong(1));
                                Assert.assertEquals(expectedKs[row], rec.getInt(2));
                            }
                        }
                    }
                    Assert.assertFalse(cursor.hasNext());
                }
            }
        });
    }

    private static boolean containsFactory(RecordCursorFactory factory, Class<?> factoryClass) {
        while (factory != null) {
            if (factoryClass.isInstance(factory)) {
                return true;
            }
            factory = factory.getBaseFactory();
        }
        return false;
    }

    @Override
    protected FunctionFactory getFunctionFactory() {
        return new io.questdb.griffin.engine.functions.date.TimestampShuffleFunctionFactory();
    }
}
