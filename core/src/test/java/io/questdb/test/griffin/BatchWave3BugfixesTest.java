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

import io.questdb.PropertyKey;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.ExchangeEvidence;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.MicrosecondClockImpl;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;

public class BatchWave3BugfixesTest extends AbstractCairoTest {

    @Test
    public void testA21ProjectedConstantGroupByRound() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, d DECIMAL(10,3), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (1, 1.234m, '2024-01-01T00:00:00Z'), (1, 2.345m, '2024-01-01T01:00:00Z'), (2, 3.456m, '2024-01-01T02:00:00Z')");
            execute("INSERT INTO u VALUES (1, '2024-01-01T00:00:00Z'), (2, '2024-01-01T00:00:00Z')");
            assertQuery("SELECT round(d, s) r, count() c FROM (SELECT t.k, t.d, 2 AS s FROM t JOIN u ON t.k = u.k) GROUP BY round(d, s) ORDER BY r")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            r\tc
                            1.230\t1
                            2.350\t1
                            3.460\t1
                            """);
        });
    }

    @Test
    public void testA22ProjectedConstantWhereRoundScalePreserved() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, d DECIMAL(10,3), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (1, 1.234m, '2024-01-01T00:00:00Z'), (1, 2.345m, '2024-01-01T01:00:00Z'), (2, 3.456m, '2024-01-01T02:00:00Z')");
            execute("INSERT INTO u VALUES (1, '2024-01-01T00:00:00Z'), (2, '2024-01-01T00:00:00Z')");
            assertQuery("SELECT k, count() c FROM (SELECT t.k, t.d, 2 AS s FROM t JOIN u ON t.k = u.k) WHERE round(d, s) > 2m GROUP BY k ORDER BY k")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tc
                            1\t1
                            2\t1
                            """);
        });
    }

    @Test
    public void testA22BooleanOrConstantFoldsAndPushesDownUnionAll() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (SELECT x::INT x FROM long_sequence(10))");
            execute("CREATE TABLE b AS (SELECT x::INT x FROM long_sequence(10))");
            final String orSql = """
                    SELECT flag, x FROM (
                        SELECT true AS flag, x FROM a
                        UNION ALL
                        SELECT false AS flag, x FROM b
                    ) WHERE flag OR x > 8
                    ORDER BY flag DESC, x
                    """;
            assertQuery(orSql)
                    .noLeakCheck()
                    .returns("""
                            flag\tx
                            true\t1
                            true\t2
                            true\t3
                            true\t4
                            true\t5
                            true\t6
                            true\t7
                            true\t8
                            true\t9
                            true\t10
                            false\t9
                            false\t10
                            """);
            if (isBatchEngine()) {
                sink.clear();
                printSql("EXPLAIN " + orSql);
                final String plan = sink.toString();
                // true OR x > 8 folds away on branch a, and false OR x > 8 pushes x > 8 down onto branch b
                Assert.assertTrue("expected x > 8 pushed down:\n" + plan, plan.contains("x > 8"));
                Assert.assertFalse("expected constant OR folded away:\n" + plan, plan.contains("flag or"));
            }

            final String andSql = """
                    SELECT flag, x FROM (
                        SELECT true AS flag, x FROM a
                        UNION ALL
                        SELECT false AS flag, x FROM b
                    ) WHERE flag AND x > 8
                    ORDER BY x
                    """;
            assertQuery(andSql)
                    .noLeakCheck()
                    .returns("""
                            flag\tx
                            true\t9
                            true\t10
                            """);
        });
    }

    @Test
    public void testA23RuntimeConstGateBetweenOuterJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ts_src (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ts_src VALUES ('2024-01-01T00:00:00Z'), ('2024-01-01T00:30:00Z')");
            execute("CREATE TABLE l (y LONG, tag VARCHAR)");
            execute("INSERT INTO l VALUES (1, 'L1'), (2, 'L2'), (null, 'LNULL')");
            execute("CREATE TABLE r1 (k LONG)");
            execute("INSERT INTO r1 VALUES (2), (99)");
            execute("CREATE TABLE b (k LONG)");
            execute("INSERT INTO b VALUES (2), (99)");
            execute("CREATE TABLE r2 (k LONG)");
            execute("INSERT INTO r2 VALUES (2), (99), (77)");
            execute("CREATE TABLE d (k LONG)");
            execute("INSERT INTO d VALUES (1)");

            final String sql = "SELECT a.c, l.y, l.tag, r1.k r1k, r2.k r2k, cur.s, d.k dk " +
                    "FROM (SELECT ts, count() c FROM ts_src SAMPLE BY 1h) a " +
                    "LEFT JOIN l ON a.c >= l.y " +
                    "RIGHT JOIN r1 ON a.c = r1.k " +
                    "JOIN b ON r1.k = b.k AND ((r1.k > 0 AND false) OR $1 > 0) " +
                    "RIGHT JOIN r2 ON b.k = r2.k " +
                    "CROSS JOIN (SELECT current_schemas(true) s, x k FROM long_sequence(1)) cur " +
                    "JOIN d ON cur.k = d.k " +
                    "LIMIT -20";
            final String expectedFalse = """
                    c\ty\ttag\tr1k\tr2k\ts\tdk
                    null\tnull\t\tnull\t2\t{public}\t1
                    null\tnull\t\tnull\t77\t{public}\t1
                    null\tnull\t\tnull\t99\t{public}\t1
                    """;
            final String expectedTrue = """
                    c\ty\ttag\tr1k\tr2k\ts\tdk
                    2\t1\tL1\t2\t2\t{public}\t1
                    2\t2\tL2\t2\t2\t{public}\t1
                    null\tnull\t\tnull\t77\t{public}\t1
                    null\tnull\t\t99\t99\t{public}\t1
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            try (RecordCursorFactory factory = select(sql)) {
                assertFactoryRowsUnordered(expectedFalse, factory);
                bindVariableService.clear();
                bindVariableService.setInt(0, 1);
                assertFactoryRowsUnordered(expectedTrue, factory);
                bindVariableService.clear();
                bindVariableService.setInt(0, 0);
                assertFactoryRowsUnordered(expectedFalse, factory);
            }
        });
    }

    @Test
    public void testA24UpdateSetMultipleNewColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE c (id INT, k INT)");
            execute("INSERT INTO c SELECT x::INT, (x % 5)::INT FROM long_sequence(20)");
            execute("ALTER TABLE c ADD COLUMN aid INT");
            execute("ALTER TABLE c ADD COLUMN bid INT");
            execute("UPDATE c SET aid = id * 3 % 40, bid = 100 + id * 3 % 40");
            assertQuery("SELECT id, aid, bid FROM c WHERE id <= 3 ORDER BY id")
                    .noLeakCheck()
                    .returns("""
                            id\taid\tbid
                            1\t3\t103
                            2\t6\t106
                            3\t9\t109
                            """);
        });
    }

    @Test
    public void testA25DeepComputedUnionUnderOuterJoin() throws Exception {
        allowFunctionMemoization();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a INT, b INT, c INT, e INT, k INT, ts TIMESTAMP)");
            execute("INSERT INTO t VALUES (1, 2, 3, 4, 5, '2020-01-01T00:00:01')");
            execute("CREATE TABLE a (k INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO a VALUES (5, '2020-01-01T00:00:00'), (9, '2020-01-01T00:00:06')");
            final String union = '(' + nestedComputedUnion(12) + ')';
            execute("CREATE TABLE ref AS " + union);
            final String sql = "SELECT u.a, u.b, u.c, u.e, u.k, u.ts, a.k ak, a.ts ats FROM {u} u RIGHT JOIN a ON a.k = u.k WHERE u.a > 0 ORDER BY 1, 2, 3, 4, 5, 6, 7, 8";
            assertSqlCursors(sql.replace("{u}", "ref"), sql.replace("{u}", union));
        });
    }

    @Test
    public void testA27SystimestampVolatilityInHashJoinResidual() throws Exception {
        assertMemoryLeak(() -> {
            final long baseMicros = 1_700_000_000_000_000L;
            final long crossTs = baseMicros - 60_000_000L + 6_000L;
            execute("CREATE TABLE a (id INT, k INT)");
            execute("CREATE TABLE b (id INT, k INT, ts TIMESTAMP)");
            execute("INSERT INTO a VALUES (0, 1), (1, 1)");
            execute("INSERT INTO b VALUES (0, 1, " + crossTs + "::TIMESTAMP), (1, 1, " + crossTs + "::TIMESTAMP)");
            final AtomicLong clockCalls = new AtomicLong();
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1) {
                @Override
                public long getMicrosecondTimestamp() {
                    return baseMicros + clockCalls.incrementAndGet() * 2_500L;
                }
            }) {
                ctx.with(AllowAllSecurityContext.INSTANCE, bindVariableService, new Rnd());
                final String sql = "SELECT a.id aid, b.id bid FROM a LEFT JOIN b "
                        + "ON a.k = b.k AND b.ts < dateadd('m', -1, systimestamp()) "
                        + "ORDER BY 1, 2";
                try (RecordCursorFactory factory = select(sql, ctx)) {
                    clockCalls.set(0);
                    final StringSink out = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), out);
                    }
                    // 2x2 matched key pairs -> clock must advance per pair (4 calls, not 1 snapshot)
                    Assert.assertEquals(4L, clockCalls.get());
                    TestUtils.assertEquals("""
                            aid\tbid
                            0\tnull
                            1\t0
                            1\t1
                            """, out.toString());
                }
            }
        });
    }

    @Test
    public void testA27FactoryReuseAcrossSystemAndCustomClock() throws Exception {
        assertMemoryLeak(() -> {
            final long baseMicros = 1_700_000_000_000_000L;
            final long crossTs = baseMicros - 60_000_000L + 6_000L;
            execute("CREATE TABLE a (id INT, k INT)");
            execute("CREATE TABLE b (id INT, k INT, ts TIMESTAMP)");
            execute("INSERT INTO a VALUES (0, 1), (1, 1)");
            execute("INSERT INTO b VALUES (0, 1, " + crossTs + "::TIMESTAMP), (1, 1, " + crossTs + "::TIMESTAMP)");
            final String sql = "SELECT a.id aid, b.id bid FROM a LEFT JOIN b "
                    + "ON a.k = b.k AND b.ts < dateadd('m', -1, systimestamp()) "
                    + "ORDER BY 1, 2";
            final String expectedCustom = """
                    aid\tbid
                    0\tnull
                    1\t0
                    1\t1
                    """;
            final String expectedSystem = """
                    aid\tbid
                    0\t0
                    0\t1
                    1\t0
                    1\t1
                    """;
            final AtomicLong clockCalls = new AtomicLong();
            try (
                    SqlExecutionContextImpl systemCtx = new SqlExecutionContextImpl(engine, 1) {
                        @Override
                        public long getMicrosecondTimestamp() {
                            return MicrosecondClockImpl.INSTANCE.getTicks();
                        }

                        @Override
                        public boolean isSystemClock() {
                            return true;
                        }
                    };
                    SqlExecutionContextImpl customCtx = new SqlExecutionContextImpl(engine, 1) {
                        @Override
                        public long getMicrosecondTimestamp() {
                            return baseMicros + clockCalls.incrementAndGet() * 2_500L;
                        }
                    }
            ) {
                systemCtx.with(AllowAllSecurityContext.INSTANCE, bindVariableService, new Rnd());
                customCtx.with(AllowAllSecurityContext.INSTANCE, bindVariableService, new Rnd());
                Assert.assertTrue(systemCtx.isSystemClock());
                Assert.assertFalse(customCtx.isSystemClock());

                // Direction 1: compile under default system clock, then reuse under custom clock and back
                try (RecordCursorFactory factory = select(sql, systemCtx)) {
                    assertFactoryRows(expectedSystem, factory, systemCtx);
                    clockCalls.set(0);
                    assertFactoryRows(expectedCustom, factory, customCtx);
                    Assert.assertEquals(4L, clockCalls.get());
                    assertFactoryRows(expectedSystem, factory, systemCtx);
                }

                // Direction 2: compile under custom clock, then reuse under system clock and back
                try (RecordCursorFactory factory = select(sql, customCtx)) {
                    clockCalls.set(0);
                    assertFactoryRows(expectedCustom, factory, customCtx);
                    Assert.assertEquals(4L, clockCalls.get());
                    assertFactoryRows(expectedSystem, factory, systemCtx);
                    clockCalls.set(0);
                    assertFactoryRows(expectedCustom, factory, customCtx);
                    Assert.assertEquals(4L, clockCalls.get());
                }
            }
        });
    }

    @Test
    public void testA28DeferredFilterAheadOfJoinProbeAndProjection() throws Exception {
        // Use small page frames and 25_000 rows so kept rows exceed BATCH_ROW_COUNT (2_048) and span multiple batches
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT id, (x % 10)::INT k, (x % 5)::INT v, ('s_' || (x % 5))::STRING s, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(25_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b (k INT, id INT, s STRING)");
            execute("INSERT INTO b VALUES (1, 10, 'abc'), (2, 20, 'abc')");
            final String bigJson = "{\"a\":\"" + "x".repeat(600_000) + "\"}";

            // Case 1: native deferred BatchFilter (stage 0) -> deferred JoinProbe (stage 1) -> BatchProjection (stage 2)
            // Residual references both m and b so it stays on JoinProbe instead of pushing down into the build side
            final String nativePrefixSql = """
                    SELECT m.id + 1 mid, b.id bid
                    FROM m
                    LEFT JOIN b ON m.k = b.k AND (m.id < 0 OR json_extract($2, '$.a') = b.s)
                    WHERE m.s = $1
                    ORDER BY 1, 2
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "s_1");
            bindVariableService.setStr(1, "{\"a\":\"abc\"}");
            try (RecordCursorFactory factory = select(nativePrefixSql)) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576L);
                try {
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "no_match");
                    bindVariableService.setStr(1, bigJson);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertFalse(cursor.hasNext());
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }

                // Re-execute with matching filter: exact count and fused NativeRun engages across batches
                bindVariableService.clear();
                bindVariableService.setStr(0, "s_1");
                bindVariableService.setStr(1, "{\"a\":\"abc\"}");
                long rowCount = 0;
                long matchedBuild = 0;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        rowCount++;
                        if (cursor.getRecord().getInt(1) == 10) {
                            matchedBuild++;
                        }
                    }
                }
                Assert.assertEquals(5_000L, rowCount);
                Assert.assertEquals(2_500L, matchedBuild);
                if (isBatchEngine()) {
                    final ExchangeEvidence evidence = new ExchangeEvidence();
                    ((BatchRecordCursorFactory) factory.getBaseFactory()).readExchangeEvidence(evidence);
                    Assert.assertTrue("expected fused NativeRun batches after deferred stages open", evidence.getNativeRunBatches() > 0);
                }
            }

            // Case 2: non-native Java BatchFilter (stage 0) -> deferred JoinProbe (stage 1) -> BatchProjection (stage 2)
            // Exercises StageChain pendingRuns (lo > 0) deferral on empty output and fusion once rows reach stage 1
            final String javaPrefixSql = """
                    SELECT m.id + 1 mid, b.id bid
                    FROM m
                    LEFT JOIN b ON m.k = b.k AND (m.id < 0 OR json_extract($2, '$.a') = b.s)
                    WHERE to_str(m.ts, 'yyyy') = $1
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024");
            bindVariableService.setStr(1, "{\"a\":\"abc\"}");
            try (RecordCursorFactory factory = select(javaPrefixSql)) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576L);
                try {
                    bindVariableService.clear();
                    bindVariableService.setStr(0, "1999");
                    bindVariableService.setStr(1, bigJson);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertFalse(cursor.hasNext());
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }

                bindVariableService.clear();
                bindVariableService.setStr(0, "2024");
                bindVariableService.setStr(1, "{\"a\":\"abc\"}");
                long rowCount = 0;
                long matchedBuild = 0;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        rowCount++;
                        if (cursor.getRecord().getInt(1) > 0) {
                            matchedBuild++;
                        }
                    }
                }
                Assert.assertEquals(25_000L, rowCount);
                Assert.assertEquals(5_000L, matchedBuild);
                if (isBatchEngine()) {
                    final ExchangeEvidence evidence = new ExchangeEvidence();
                    ((BatchRecordCursorFactory) factory.getBaseFactory()).readExchangeEvidence(evidence);
                    Assert.assertTrue("expected deferred pendingRun (lo > 0) to fuse once rows arrive", evidence.getNativeRunBatches() > 0);
                }
            }
        });
    }

    @Test
    public void testA28EmptyDeferredBuildDropRowNumbers() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (k INT, val LONG)");
            execute("INSERT INTO m VALUES (1, 10), (2, 20), (3, 30)");
            execute("CREATE TABLE d1 (k INT, label VARCHAR)");
            execute("CREATE TABLE d2 (k INT, v INT)");
            execute("INSERT INTO d2 VALUES (1, 100), (1, 200), (2, 300)");

            // Empty deferred build d1 shares NumberedBuilds with duplicate-key build d2 -> dropRowNumbers() must
            // persist until d1 lazily materializes in JoinBuild.getRows()
            assertQuery("""
                    SELECT d1.k, d1.label, d2.k k2, count() c, sum(m.val) s
                    FROM m
                    LEFT JOIN d1 ON m.k = d1.k
                    LEFT JOIN d2 ON m.k = d2.k
                    GROUP BY d1.k, d1.label, d2.k
                    ORDER BY k2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tlabel\tk2\tc\ts
                            null\t\tnull\t1\t30
                            null\t\t1\t2\t20
                            null\t\t2\t1\t20
                            """);

            // Single empty deferred build keeps row numbers (NULL row number 0)
            assertQuery("""
                    SELECT d1.k, d1.label, count() c, sum(m.val) s
                    FROM m
                    LEFT JOIN d1 ON m.k = d1.k
                    GROUP BY d1.k, d1.label
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tlabel\tc\ts
                            null\t\t3\t60
                            """);

            // Larger multi-batch probe table against the same empty d1 + duplicate d2
            execute("CREATE TABLE m_big AS (SELECT ((x % 3) + 1)::INT k, 1L val, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY DAY");
            assertQuery("""
                    SELECT d1.k, d1.label, d2.k k2, count() c, sum(m_big.val) s
                    FROM m_big
                    LEFT JOIN d1 ON m_big.k = d1.k
                    LEFT JOIN d2 ON m_big.k = d2.k
                    GROUP BY d1.k, d1.label, d2.k
                    ORDER BY k2
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tlabel\tk2\tc\ts
                            null\t\tnull\t4000\t4000
                            null\t\t1\t8000\t8000
                            null\t\t2\t4000\t4000
                            """);
        });
    }

    @Test
    public void testA28VarSizeBindFilterKeepsNativeRunFusion() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE big AS (SELECT x id, ('key_' || (x % 10))::STRING s, x v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT id, v + 1 x FROM big WHERE s = $1";
            bindVariableService.clear();
            bindVariableService.setStr(0, "key_3");
            try (RecordCursorFactory factory = select(sql)) {
                long rows = 0;
                long sumX = 0;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        rows++;
                        sumX += cursor.getRecord().getLong(1);
                    }
                }
                Assert.assertEquals(2_000L, rows);
                // x % 10 == 3 for x in 1..20_000: arithmetic progression 3, 13, ..., 19_993; sum(v + 1) = sum(4, 14, ..., 19_994)
                Assert.assertEquals(2_000L * (4L + 19_994L) / 2L, sumX);
                if (isBatchEngine()) {
                    final ExchangeEvidence evidence = new ExchangeEvidence();
                    ((BatchRecordCursorFactory) factory.getBaseFactory()).readExchangeEvidence(evidence);
                    Assert.assertTrue("expected var-size bind filter + projection to run in NativeRun", evidence.getNativeRunBatches() > 0);
                }
            }
        });
    }

    @Test
    public void testA28JoinProbeWithNullMemoryTrackerContext() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_024);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT id, (x % 5)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b (k INT, v INT)");
            execute("INSERT INTO b VALUES (1, 10), (2, 20)");
            final String sql = "SELECT m.id + 1 mid, b.v FROM m JOIN b ON m.k = b.k WHERE m.id > 0";
            try (SqlExecutionContextImpl nullTrackerCtx = new SqlExecutionContextImpl(engine, 1) {
                @Override
                public MemoryTracker getMemoryTracker() {
                    return null;
                }
            }) {
                nullTrackerCtx.with(AllowAllSecurityContext.INSTANCE, bindVariableService, new Rnd());
                Assert.assertNull(nullTrackerCtx.getMemoryTracker());
                try (RecordCursorFactory factory = select(sql, nullTrackerCtx)) {
                    long rows = 0;
                    long sumV = 0;
                    try (RecordCursor cursor = factory.getCursor(nullTrackerCtx)) {
                        while (cursor.hasNext()) {
                            rows++;
                            sumV += cursor.getRecord().getInt(1);
                        }
                    }
                    // k == 1 (1_000 rows, v=10) + k == 2 (1_000 rows, v=20)
                    Assert.assertEquals(2_000L, rows);
                    Assert.assertEquals(30_000L, sumV);
                }
            }
        });
    }

    @Test
    public void testA28EmptyJoinDoesNotExceedMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE g0 (id INT, a INT, v INT, ts TIMESTAMP, s STRING)");
            execute("INSERT INTO g0 VALUES (1, 1, 1, '2024-01-02T00:00:00.000000Z', 'abc')");
            execute("CREATE TABLE g1 (id INT, v INT, ts TIMESTAMP, s STRING)");
            execute("INSERT INTO g1 VALUES (1, 1, '2024-01-02T00:00:00.000000Z', 'bad')");
            execute("CREATE TABLE g2 (id INT)");
            final String bigJson = "{\"a\":\"" + "x".repeat(600_000) + "\"}";
            final String p1bHashSql = """
                    SELECT g0.id, g1.id, g2.id FROM g0
                    RIGHT JOIN g1 ON g1.id = g0.id
                    FULL JOIN g2 ON g2.id = g0.id
                    WHERE g1.v = $1 AND json_extract($2, '$.a') = g0.s
                    """;
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, "{\"a\":\"abc\"}");
            try (RecordCursorFactory factory = select(p1bHashSql)) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576L);
                try {
                    bindVariableService.clear();
                    bindVariableService.setInt(0, 999);
                    bindVariableService.setStr(1, bigJson);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertFalse(cursor.hasNext());
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }
            }

            final String q4ThrowOnSql = """
                    SELECT g0.id, g1.id, g2.id
                    FROM g0
                    RIGHT JOIN g1 ON g1.id = g0.id AND (cast(g1.s as decimal(10, 2)) = 1.00m OR g0.id < 0)
                    FULL JOIN g2 ON g2.id = g0.id
                    WHERE json_extract($1, '$.a') = g0.s
                    """;
            bindVariableService.clear();
            bindVariableService.setStr(0, "{\"a\":\"abc\"}");
            try (RecordCursorFactory factory = select(q4ThrowOnSql)) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576L);
                try {
                    bindVariableService.clear();
                    bindVariableService.setStr(0, bigJson);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            // drain
                        }
                        Assert.fail("Expected ImplicitCastException");
                    } catch (ImplicitCastException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value");
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }
            }
        });
    }

    @Test
    public void testA28EmptyNestedLoopJoinMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE g0 (id INT, a INT, v INT, ts TIMESTAMP, s STRING)");
            execute("INSERT INTO g0 VALUES (1, 1, 1, '2024-01-02T00:00:00.000000Z', 'abc')");
            execute("CREATE TABLE g2 (id INT)");
            execute("CREATE TABLE g1_nl (id INT, v INT)");
            execute("INSERT INTO g1_nl VALUES (2, 2)");
            final String p1bNestedLoopSql = """
                    SELECT g0.id, g1_nl.id, g2.id FROM g0
                    RIGHT JOIN g1_nl ON g1_nl.id > g0.id
                    FULL JOIN g2 ON g2.id > g0.id
                    WHERE g1_nl.v = $1 AND json_extract(coalesce(g0.s, $2), '$.a') = 'match'
                    """;
            final String smallBigJson = "{\"a\":\"" + "x".repeat(8_000) + "\"}";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, "{\"a\":\"abc\"}");
            try (RecordCursorFactory factory = select(p1bNestedLoopSql)) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4_096L);
                try {
                    bindVariableService.clear();
                    bindVariableService.setInt(0, 999);
                    bindVariableService.setStr(1, smallBigJson);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertFalse(cursor.hasNext());
                    }
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                }
            }
        });
    }

    @Test
    public void testA29CachedHashJoinRederivesBuildSideUnderMemoryLimit() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x::INT id FROM long_sequence(3))");
            execute("CREATE TABLE s AS (SELECT x::INT id FROM long_sequence(9))");
            final String sql = "SELECT m.id, s.id FROM m JOIN s ON m.id = s.id";
            final String threeRows = """
                    id\tid1
                    1\t1
                    2\t2
                    3\t3
                    """;
            try (RecordCursorFactory factory = select(sql)) {
                assertFactoryRows(threeRows, factory);
                execute("INSERT INTO m SELECT (x + 1_000)::INT FROM long_sequence(200_000)");
                assertFactoryRows(threeRows, factory);
                execute("TRUNCATE TABLE m");
                execute("INSERT INTO m SELECT x::INT FROM long_sequence(3)");
                execute("INSERT INTO s SELECT (x + 1_000)::INT FROM long_sequence(200_000)");
                assertFactoryRows(threeRows, factory);
            }
        });
    }

    private static void assertFactoryRows(String expected, RecordCursorFactory factory) throws Exception {
        assertFactoryRows(expected, factory, sqlExecutionContext);
    }

    private static void assertFactoryRows(String expected, RecordCursorFactory factory, SqlExecutionContext context) throws Exception {
        final StringSink out = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), out);
        }
        TestUtils.assertEquals(expected, out.toString());
    }

    private static void assertFactoryRowsUnordered(String expected, RecordCursorFactory factory) throws Exception {
        final StringSink out = new StringSink();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), out);
        }
        TestUtils.assertEquals(sortDataLines(expected), sortDataLines(out.toString()));
    }

    private static String sortDataLines(String table) {
        final String[] lines = table.split("\n");
        if (lines.length > 2) {
            Arrays.sort(lines, 1, lines.length);
        }
        return String.join("\n", lines) + "\n";
    }

    private static String nestedComputedUnion(int depth) {
        if (depth == 0) {
            return "t";
        }
        return "SELECT a+b+c+e AS a, a-b+c-e AS b, a+b-c-e AS c, a-b-c+e AS e, k, ts FROM (" + nestedComputedUnion(depth - 1)
                + ") UNION ALL SELECT 1, 2, 3, 4, 5, '2020-01-01'::TIMESTAMP FROM long_sequence(1)";
    }
}
