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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionFactoryCache;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.cairo.Overrides;
import io.questdb.test.tools.TestUtils;
import io.questdb.test.tools.TestUtils.CursorFunctionFactory;
import org.junit.Assert;
import org.junit.Test;

public class SpliceJoinTest extends AbstractCairoTest {
    private static final ObjList<TrackingFactory> inputs = new ObjList<>();

    @Test
    public void testConstructorFailureConsumesBothInputsAndKeepsPrimary() throws Exception {
        Overrides.assumeLegacyEngine("tests legacy SqlCodeGenerator small-map constructor failure cleanup");
        assertMemoryLeak(() -> {
            final RuntimeException failure = new RuntimeException("splice map preparation");
            final RuntimeException closeFailure = new RuntimeException("master close");
            final boolean[] isArmed = {false};
            try (
                    CairoEngine failingEngine = new CairoEngine(new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()) {
                        @Override
                        public int getSqlSmallMapKeyCapacity() {
                            if (isArmed[0]) {
                                throw failure;
                            }
                            return super.getSqlSmallMapKeyCapacity();
                        }
                    });
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(failingEngine, 1).with(AllowAllSecurityContext.INSTANCE)
            ) {
                failingEngine.load();
                registerSources(failingEngine.getFunctionFactoryCache());
                final TrackingFactory master = new TrackingFactory(metadata(ColumnType.INT));
                final TrackingFactory slave = new TrackingFactory(metadata(ColumnType.INT));
                master.closeFailure = closeFailure;
                setInputs(master, slave);
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(failingEngine)) {
                    isArmed[0] = true;
                    final RuntimeException actual = Assert.assertThrows(RuntimeException.class,
                            () -> compiler.compile("SELECT * FROM lp_join_m() m SPLICE JOIN lp_join_s() s ON k", context));
                    isArmed[0] = false;
                    Assert.assertSame(failure, actual);
                    Assert.assertEquals(1, actual.getSuppressed().length);
                    Assert.assertSame(closeFailure, actual.getSuppressed()[0]);
                    Assert.assertEquals(1, master.closeCount);
                    Assert.assertEquals(1, slave.closeCount);
                }
            }
        });
    }

    @Test
    public void testFactoryOwnsInputsAndCopiedKeyDiagnostic() throws Exception {
        assertMemoryLeak(() -> {
            registerSources(engine.getFunctionFactoryCache());
            try {
                for (int key = 0; key < 3; key++) {
                    final String on = key == 0 ? "" : key == 1 ? " ON k" : " ON ts";
                    final TrackingFactory master = new TrackingFactory(metadata(ColumnType.INT));
                    final TrackingFactory slave = new TrackingFactory(metadata(ColumnType.INT));
                    setInputs(master, slave);
                    try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                         RecordCursorFactory factory = compiler.compile(
                                 "SELECT * FROM lp_join_m() m SPLICE JOIN lp_join_s() s" + on, sqlExecutionContext
                         ).getRecordCursorFactory()) {
                        // Runtime diagnostics must survive compilation-pool reuse.
                        compiler.compile("SELECT 1 AS other FROM long_sequence(1)", sqlExecutionContext).getRecordCursorFactory().close();
                        Assert.assertEquals(0, master.closeCount);
                        Assert.assertEquals(0, slave.closeCount);
                        Assert.assertEquals(-1, factory.getMetadata().getTimestampIndex());
                        Assert.assertFalse(factory.recordCursorSupportsRandomAccess());
                        final TextPlanSink plan = new TextPlanSink();
                        plan.of(factory, sqlExecutionContext);
                        TestUtils.assertContains(plan.getSink(), "Splice Join");
                        if (key == 0) {
                            Assert.assertFalse(plan.getSink().toString().contains("condition:"));
                        } else {
                            final String keyName = key == 1 ? "k" : "ts";
                            // BATCH formats join equality conditions master-first with spaces around '='.
                            TestUtils.assertContains(
                                    plan.getSink(),
                                    isBatchEngine()
                                            ? "condition: m." + keyName + " = s." + keyName
                                            : "condition: s." + keyName + "=m." + keyName
                            );
                        }
                    }
                    Assert.assertEquals(1, master.closeCount);
                    Assert.assertEquals(1, slave.closeCount);
                }
            } finally {
                unregisterSources(engine.getFunctionFactoryCache());
            }
        });
    }

    @Test
    public void testKeyedColumnAddedAfterData() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE s (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO m VALUES (1, '1970-01-01T01:00'), (2, '1970-01-01T03:00')");
            execute("INSERT INTO s VALUES (1, '1970-01-01T02:00')");
            execute("ALTER TABLE m ADD COLUMN k SYMBOL");
            execute("ALTER TABLE s ADD COLUMN k SYMBOL");
            // the partition of 03:00 holds rows of m from before and after ADD COLUMN
            execute("""
                    INSERT INTO m VALUES
                        (3, '1970-01-01T03:20', 'B'), (4, '1970-01-01T07:00', 'A'), (5, '1970-01-01T09:00', NULL)
                    """);
            execute("""
                    INSERT INTO s VALUES
                        (2, '1970-01-01T03:10', 'A'), (3, '1970-01-01T06:00', 'B'), (4, '1970-01-01T08:00', 'A'),
                        (5, '1970-01-01T10:00', NULL)
                    """);
            // the rows from before ADD COLUMN have NULL keys, which match each other
            assertQuery("SELECT m.v mv, s.v sv FROM m SPLICE JOIN s ON (k)")
                    .noRandomAccess()
                    .returns("""
                            mv\tsv
                            1\tnull
                            1\t1
                            2\t1
                            null\t2
                            3\tnull
                            3\t3
                            4\t2
                            4\t4
                            5\t1
                            5\t5
                            """);
        });
    }

    @Test
    public void testKeyedDifferentDictionaries() throws Exception {
        assertMemoryLeak(() -> {
            createDictionaryTables();
            final String tq = """
                    id\tk\tv\tk1
                    null\t\t0.5\tk0
                    1\tk1\tnull\t
                    2\tk2\tnull\t
                    null\t\t1.5\tk3
                    3\tk3\t1.5\tk3
                    1\tk1\t2.5\tk1
                    4\tk4\tnull\t
                    2\tk2\t3.5\tk2
                    5\tk0\t0.5\tk0
                    6\tk1\t2.5\tk1
                    6\tk1\t4.5\tk1
                    7\tk2\t3.5\tk2
                    8\tk3\t1.5\tk3
                    9\tk4\tnull\t
                    5\tk0\t5.5\tk0
                    10\tk0\t5.5\tk0
                    8\tk3\t6.5\tk3
                    11\tk1\t4.5\tk1
                    """;
            assertQuery("SELECT t.id, t.k, q.v, q.k FROM t SPLICE JOIN q ON (k)")
                    .noRandomAccess()
                    .returns(tq);
            // no row of t shares its timestamp with a row of q, so each row pairs with the row ASOF JOIN finds for it
            assertQuery("""
                    SELECT id, k, v, k1 FROM (
                        SELECT t.ts, t.id, t.k, q.v, q.k k1 FROM t ASOF JOIN q ON (k)
                        UNION ALL
                        SELECT q.ts, t.id, t.k, q.v, q.k k1 FROM q ASOF JOIN t ON (k)
                    ) ORDER BY ts""")
                    .noRandomAccess()
                    .expectSize()
                    .returns(tq);
            // the master's keys are a subset of the slave's
            assertQuery("SELECT q.v, q.k, t.id, t.k FROM q SPLICE JOIN t ON (k)")
                    .noRandomAccess()
                    .returns("""
                            v\tk\tid\tk1
                            0.5\tk0\tnull\t
                            null\t\t1\tk1
                            null\t\t2\tk2
                            1.5\tk3\tnull\t
                            1.5\tk3\t3\tk3
                            2.5\tk1\t1\tk1
                            null\t\t4\tk4
                            3.5\tk2\t2\tk2
                            0.5\tk0\t5\tk0
                            2.5\tk1\t6\tk1
                            4.5\tk1\t6\tk1
                            3.5\tk2\t7\tk2
                            1.5\tk3\t8\tk3
                            null\t\t9\tk4
                            5.5\tk0\t5\tk0
                            5.5\tk0\t10\tk0
                            6.5\tk3\t8\tk3
                            4.5\tk1\t11\tk1
                            """);
        });
    }

    @Test
    public void testKeyedFilteredMaster() throws Exception {
        assertMemoryLeak(() -> {
            createDictionaryTables();
            final String expected = """
                    id\tk\tv\tk1
                    null\t\t0.5\tk0
                    1\tk1\tnull\t
                    null\t\t1.5\tk3
                    3\tk3\t1.5\tk3
                    1\tk1\t2.5\tk1
                    null\t\t3.5\tk2
                    5\tk0\t0.5\tk0
                    1\tk1\t4.5\tk1
                    7\tk2\t3.5\tk2
                    9\tk4\tnull\t
                    5\tk0\t5.5\tk0
                    3\tk3\t6.5\tk3
                    11\tk1\t4.5\tk1
                    """;
            assertQuery("SELECT t.id, t.k, q.v, q.k FROM (SELECT * FROM t WHERE id % 2 = 1) t SPLICE JOIN q ON (k)")
                    .noRandomAccess()
                    .returns(expected);
            assertQuery("SELECT t.id, t.k, q.v, q.k FROM (t WHERE id % 2 = 1) t SPLICE JOIN q ON (k)")
                    .noRandomAccess()
                    .returns(expected);
            // a filter on a slave key keeps only the rows of that key on either side
            assertQuery("SELECT t.id, t.k, q.v, q.k FROM t SPLICE JOIN (q WHERE k = 'k1') q ON (k)")
                    .noRandomAccess()
                    .returns("""
                            id\tk\tv\tk1
                            1\tk1\tnull\t
                            2\tk2\tnull\t
                            3\tk3\tnull\t
                            1\tk1\t2.5\tk1
                            4\tk4\tnull\t
                            5\tk0\tnull\t
                            6\tk1\t2.5\tk1
                            6\tk1\t4.5\tk1
                            7\tk2\tnull\t
                            8\tk3\tnull\t
                            9\tk4\tnull\t
                            10\tk0\tnull\t
                            11\tk1\t4.5\tk1
                            """);
        });
    }

    @Test
    public void testKeyedMatchesAsOfJoins() throws Exception {
        // small frames, so that the newest row of a key lies on an earlier frame or partition than the row it pairs with
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        assertMemoryLeak(() -> {
            // master rows at even and slave rows at odd multiples of 10s, several per timestamp, so no timestamp is
            // shared; 'a' is a key of the master only and 'e' of the slave only
            execute("""
                    CREATE TABLE m AS (
                        SELECT x::INT id, rnd_symbol('a', 'b', 'c', 'd', NULL) k, ((x / 3) * 20_000_000)::TIMESTAMP ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("""
                    CREATE TABLE s AS (
                        SELECT x::INT id, rnd_symbol('e', 'd', 'c', 'b', NULL) k, ((x / 2) * 20_000_000 + 10_000_000)::TIMESTAMP ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            for (String[] shape : new String[][]{
                    {"m", "s", " ON (k)"},
                    {"s", "m", " ON (k)"},
                    {"(m WHERE id % 3 <> 0)", "(s WHERE id % 2 = 0)", " ON (k)"},
                    {"m", "s", ""}
            }) {
                final StringSink expected = new StringSink();
                printSql("SELECT a, b FROM ("
                        + "SELECT x.ts, x.id seq, x.id a, y.id b FROM " + shape[0] + " x ASOF JOIN " + shape[1] + " y" + shape[2]
                        + " UNION ALL "
                        + "SELECT y.ts, y.id seq, x.id a, y.id b FROM " + shape[1] + " y ASOF JOIN " + shape[0] + " x" + shape[2]
                        + ") ORDER BY ts, seq", expected);
                assertQuery("SELECT x.id a, y.id b FROM " + shape[0] + " x SPLICE JOIN " + shape[1] + " y" + shape[2])
                        .noRandomAccess()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testKeyedMultipleKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (v INT, k SYMBOL, n INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (v INT, k SYMBOL, n INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES (1, 'A', 1, 1), (2, 'A', 2, 3), (3, 'B', 1, 5), (4, 'A', 1, 7)");
            execute("INSERT INTO s VALUES (1, 'B', 1, 2), (2, 'A', 2, 4), (3, 'A', 1, 6), (4, 'A', 2, 8)");
            final String expected = """
                    mv\tsv
                    1\tnull
                    null\t1
                    2\tnull
                    2\t2
                    3\t1
                    1\t3
                    4\t3
                    2\t4
                    """;
            assertQuery("SELECT m.v mv, s.v sv FROM m SPLICE JOIN s ON (k, n)")
                    .noRandomAccess()
                    .returns(expected);
            assertQuery("SELECT m.v mv, s.v sv FROM m SPLICE JOIN s ON s.n = m.n AND m.k = s.k")
                    .noRandomAccess()
                    .returns(expected);
        });
    }

    @Test
    public void testKeyedPairingAndEqualTimestamps() throws Exception {
        assertMemoryLeak(() -> {
            // the master row pairs with the newest slave row of its key, not with the row before it
            assertKeyedSplice("(1, 'A', 5)", "(1, 'A', 1), (2, 'A', 2), (3, 'B', 10)", """
                    mv\tsv
                    null\t1
                    null\t2
                    1\t2
                    null\t3
                    """);
            assertKeyedSplice("(1, 'A', 5)", "(1, 'A', 1), (2, 'A', 2), (3, 'A', 10)", """
                    mv\tsv
                    null\t1
                    null\t2
                    1\t2
                    1\t3
                    """);
            // rows of one timestamp and one key form one row
            assertKeyedSplice("(1, 'A', 5)", "(1, 'A', 5)", """
                    mv\tsv
                    1\t1
                    """);
            // at one timestamp and different keys the slave row leads and the queued master row follows
            assertKeyedSplice("(1, 'A', 5)", "(1, 'B', 5)", """
                    mv\tsv
                    null\t1
                    1\tnull
                    """);
            assertKeyedSplice("(1, 'B', 1), (2, 'B', 2), (3, 'A', 5)", "(1, 'B', 5)", """
                    mv\tsv
                    1\tnull
                    2\tnull
                    2\t1
                    3\tnull
                    """);
            // each of the two rows pairs with the newest row of its own key
            assertKeyedSplice("(1, 'A', 1), (2, 'B', 5)", "(1, 'B', 2), (2, 'A', 5)", """
                    mv\tsv
                    1\tnull
                    null\t1
                    1\t2
                    2\t1
                    """);
            // at one timestamp, matching keys pair together while unmatched master rows flush after the group's slave rows
            assertKeyedSplice("(1, 'A', 5), (2, 'B', 5)", "(1, 'B', 5)", """
                    mv\tsv
                    2\t1
                    1\tnull
                    """);
            // NULL keys match each other
            assertKeyedSplice("(1, NULL, 1), (2, 'A', 3), (3, NULL, 3)", "(1, NULL, 2), (2, 'A', 3), (3, NULL, 3)", """
                    mv\tsv
                    1\tnull
                    1\t1
                    2\t2
                    3\t3
                    """);
        });
    }

    @Test
    public void testKeyedSymbolAndStringKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (v INT, str STRING, vc VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES (1, NULL, 1), (2, 'A', 3), (3, 'C', 5), (4, NULL, 7), (5, 'A', 9)");
            execute("INSERT INTO s VALUES (1, NULL, NULL, 2), (2, 'B', 'B', 4), (3, 'A', 'A', 6), (4, NULL, NULL, 8), (5, 'B', 'B', 10)");
            final String expected = """
                    mv\tsv
                    1\tnull
                    1\t1
                    2\tnull
                    null\t2
                    3\tnull
                    2\t3
                    4\t1
                    4\t4
                    5\t3
                    null\t5
                    """;
            assertQuery("SELECT m.v mv, s.v sv FROM m SPLICE JOIN s ON m.k = s.str")
                    .noRandomAccess()
                    .returns(expected);
            assertQuery("SELECT m.v mv, s.v sv FROM m SPLICE JOIN s ON m.k = s.vc")
                    .noRandomAccess()
                    .returns(expected);
            assertQuery("SELECT m.v mv, s.v sv FROM m SPLICE JOIN (SELECT v, str::SYMBOL k, ts FROM s) s ON (k)")
                    .noRandomAccess()
                    .returns(expected);
        });
    }

    @Test
    public void testKeyedTwoSymbolColumnsOfOneTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w (id INT, a SYMBOL, b SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO w VALUES (1, 'x', 'y', 1), (2, 'y', 'z', 2), (3, 'z', 'x', 3)");
            // a and b number the same values differently
            assertQuery("SELECT w1.id, w1.a, w2.id, w2.a FROM w w1 SPLICE JOIN (SELECT id, b a, ts FROM w) w2 ON (a)")
                    .noRandomAccess()
                    .returns("""
                            id\ta\tid1\ta1
                            null\t\t1\ty
                            1\tx\tnull\t
                            null\t\t2\tz
                            2\ty\t1\ty
                            1\tx\t3\tx
                            3\tz\t2\tz
                            """);
        });
    }

    @Test
    public void testCoveringIndexSide() throws Exception {
        assertMemoryLeak(() -> {
            createCoveringSpliceTables();
            final String[] subqueries = {
                    "SELECT * FROM %s WHERE sym = 'A'",
                    "SELECT * FROM %s WHERE sym IN ('A', 'B')",
                    "SELECT * FROM %s WHERE sym = 'A' AND true",
                    "SELECT * FROM %s WHERE sym = 'A' AND false",
                    "SELECT * FROM %s WHERE sym = 'A' AND price > 1.0",
                    "SELECT * FROM %s WHERE sym IN ('A', 'B') AND price > 0 LIMIT -2",
                    "SELECT * FROM %s WHERE sym = 'A' AND price > 0 LIMIT -2",
                    "SELECT * FROM %s WHERE sym = 'A' LIMIT 2",
                    "SELECT * FROM %s WHERE sym = 'A' LIMIT -2",
                    "SELECT ts, sym, price + 1.0 p FROM %s WHERE sym = 'A'",
                    "SELECT ts, sym, price + 1.0 p FROM %s WHERE sym = 'A' AND price > 1.0",
                    "SELECT * FROM %s WHERE sym ~ '^A'",
                    "SELECT * FROM %s WHERE sym = 'A' LATEST ON ts PARTITION BY sym",
                    "SELECT * FROM %s WHERE sym IN ('A', 'B') LATEST ON ts PARTITION BY sym",
                    "SELECT ts, sym, price + 1.0 p FROM %s WHERE sym = 'A' LATEST ON ts PARTITION BY sym",
                    "SELECT ts, sym, price FROM %s WHERE sym = 'A' EXCEPT SELECT ts, sym, price FROM excl",
                    "SELECT * FROM (SELECT ts, sym, price FROM %s WHERE sym = 'A') WHERE rnd_double() < 2",
                    "SELECT * FROM (SELECT ts, sym, price FROM %s WHERE sym = 'A' LIMIT 2) WHERE rnd_double() < 2"
            };
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelFilterEnabled(isParallel);
                for (String sub : subqueries) {
                    assertSpliceMatchesPlain(
                            "SELECT * FROM (" + sub.formatted("ci") + ") w SPLICE JOIN quotes q ON (w.sym = q.sym)",
                            "SELECT * FROM (" + sub.formatted("plain") + ") w SPLICE JOIN quotes q ON (w.sym = q.sym)"
                    );
                    assertSpliceMatchesPlain(
                            "SELECT * FROM quotes q SPLICE JOIN (" + sub.formatted("ci") + ") w ON (q.sym = w.sym)",
                            "SELECT * FROM quotes q SPLICE JOIN (" + sub.formatted("plain") + ") w ON (q.sym = w.sym)"
                    );
                }
                // Residual filter and symbol pattern keep the covering index when parallel filtering supplies random access.
                // BATCH Splice Join does not require random access, so covering index scans stay enabled in both modes.
                final String residualSql = "SELECT * FROM (SELECT * FROM ci WHERE sym = 'A' AND price > 1.0) w SPLICE JOIN quotes q ON (w.sym = q.sym)";
                final String patternSql = "SELECT * FROM (SELECT * FROM ci WHERE sym ~ '^A') w SPLICE JOIN quotes q ON (w.sym = q.sym)";
                final String unfusedSql = "SELECT * FROM (SELECT * FROM (SELECT ts, sym, price FROM ci WHERE sym = 'A') WHERE rnd_double() < 2) w SPLICE JOIN quotes q ON (w.sym = q.sym)";
                if (isParallel) {
                    assertQuery(residualSql).noLeakCheck()
                            .withBatchPlanContaining("Splice Join", "Index Scan", "covering index: sym", "filter: price > 1.0")
                            .assertsPlanContaining("Async Filter", "CoveringIndex on: sym");
                    assertQuery(patternSql).noLeakCheck()
                            .withBatchPlanContaining("Splice Join", "Frame Scan", "covering index: sym", "key filter: sym ~ '^A'")
                            .assertsPlanContaining("Async Filter", "CoveringIndex on: sym");
                    assertQuery(unfusedSql).noLeakCheck()
                            .withBatchPlanContaining("Splice Join", "Filter", "Index Scan", "covering index: sym")
                            .assertsPlanContaining("Async Filter", "CoveringIndex on: sym");
                } else {
                    assertQuery(residualSql).noLeakCheck()
                            .withBatchPlanContaining("Splice Join", "Index Scan", "covering index: sym", "filter: price > 1.0")
                            .assertsPlanNotContaining("CoveringIndex on: sym");
                    assertQuery(patternSql).noLeakCheck()
                            .withBatchPlanContaining("Splice Join", "Frame Scan", "covering index: sym", "key filter: sym ~ '^A'")
                            .assertsPlanNotContaining("CoveringIndex on: sym");
                    assertQuery(unfusedSql).noLeakCheck()
                            .withBatchPlanContaining("Splice Join", "Filter", "Index Scan", "covering index: sym")
                            .assertsPlanNotContaining("CoveringIndex on: sym");
                }
            }
        });
    }

    @Test
    public void testCoveringIndexSideWithBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createCoveringSpliceTables();
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelFilterEnabled(isParallel);

                // Bind-variable key keeps a backup plan, so the covering scan lacks random access even with parallel filters enabled.
                for (String key : new String[]{"A", "B", null}) {
                    bindVariableService.clear();
                    bindVariableService.setStr(0, key);
                    assertSpliceMatchesPlain(
                            "SELECT * FROM (SELECT * FROM ci WHERE sym = $1 AND price > 0) w SPLICE JOIN quotes q ON (w.sym = q.sym)",
                            "SELECT * FROM (SELECT * FROM plain WHERE sym = $1 AND price > 0) w SPLICE JOIN quotes q ON (w.sym = q.sym)"
                    );
                    assertSpliceMatchesPlain(
                            "SELECT * FROM quotes q SPLICE JOIN (SELECT * FROM ci WHERE sym = $1 AND price > 0) w ON (q.sym = w.sym)",
                            "SELECT * FROM quotes q SPLICE JOIN (SELECT * FROM plain WHERE sym = $1 AND price > 0) w ON (q.sym = w.sym)"
                    );
                }

                // NULL literal key.
                bindVariableService.clear();
                assertSpliceMatchesPlain(
                        "SELECT * FROM (SELECT * FROM ci WHERE sym = null) w SPLICE JOIN quotes q ON (w.sym = q.sym)",
                        "SELECT * FROM (SELECT * FROM plain WHERE sym = null) w SPLICE JOIN quotes q ON (w.sym = q.sym)"
                );

                // force_use_covering suppresses the backup plan, allowing parallel filtering over the covering scan.
                bindVariableService.clear();
                bindVariableService.setStr(0, "A");
                final String forcedSql = "SELECT * FROM (SELECT /*+ force_use_covering(ci) */ * FROM ci WHERE sym = $1 AND price > 0) w SPLICE JOIN quotes q ON (w.sym = q.sym)";
                assertSpliceMatchesPlain(
                        forcedSql,
                        "SELECT * FROM (SELECT * FROM plain WHERE sym = $1 AND price > 0) w SPLICE JOIN quotes q ON (w.sym = q.sym)"
                );
                if (isParallel) {
                    assertQuery(forcedSql).noLeakCheck()
                            .withBatchPlanContaining("Splice Join", "Index Scan", "covering index: sym", "keys: sym = $1", "filter: price > 0")
                            .assertsPlanContaining("Async Filter", "CoveringIndex on: sym");
                } else {
                    assertQuery(forcedSql).noLeakCheck()
                            .withBatchPlanContaining("Splice Join", "Index Scan", "covering index: sym", "keys: sym = $1", "filter: price > 0")
                            .assertsPlanNotContaining("CoveringIndex on: sym");
                }

                // Runtime-constant WHERE gate, fused and unfused.
                for (boolean gate : new boolean[]{true, false}) {
                    bindVariableService.clear();
                    bindVariableService.setBoolean(0, gate);
                    assertSpliceMatchesPlain(
                            "SELECT * FROM (SELECT * FROM ci WHERE sym = 'A' AND $1) w SPLICE JOIN quotes q ON (w.sym = q.sym)",
                            "SELECT * FROM (SELECT * FROM plain WHERE sym = 'A' AND $1) w SPLICE JOIN quotes q ON (w.sym = q.sym)"
                    );
                    assertSpliceMatchesPlain(
                            "SELECT * FROM (SELECT * FROM (SELECT ts, sym, price FROM ci WHERE sym = 'A') WHERE $1) w SPLICE JOIN quotes q ON (w.sym = q.sym)",
                            "SELECT * FROM (SELECT * FROM (SELECT ts, sym, price FROM plain WHERE sym = 'A') WHERE $1) w SPLICE JOIN quotes q ON (w.sym = q.sym)"
                    );
                }

                // Multi-key scan with bind-variable LIMIT that may be negative, reusing one compiled factory.
                final String limitCiSql = "SELECT * FROM (SELECT * FROM ci WHERE sym IN ('A', 'B') AND price > 0 LIMIT $1) w SPLICE JOIN quotes q ON (w.sym = q.sym)";
                final String limitPlainSql = "SELECT * FROM (SELECT * FROM plain WHERE sym IN ('A', 'B') AND price > 0 LIMIT $1) w SPLICE JOIN quotes q ON (w.sym = q.sym)";
                bindVariableService.clear();
                bindVariableService.setLong(0, -2L);
                try (
                        RecordCursorFactory coveringFactory = select(limitCiSql);
                        RecordCursorFactory plainFactory = select(limitPlainSql)
                ) {
                    final StringSink expected = new StringSink();
                    final StringSink actual = new StringSink();
                    for (long limit : new long[]{-2L, 2L, 0L}) {
                        bindVariableService.setLong(0, limit);
                        expected.clear();
                        actual.clear();
                        try (RecordCursor cursor = plainFactory.getCursor(sqlExecutionContext)) {
                            CursorPrinter.println(cursor, plainFactory.getMetadata(), expected);
                        }
                        try (RecordCursor cursor = coveringFactory.getCursor(sqlExecutionContext)) {
                            CursorPrinter.println(cursor, coveringFactory.getMetadata(), actual);
                        }
                        TestUtils.assertEquals(limitCiSql, expected, actual);
                    }
                }
            }
        });
    }

    @Test
    public void testCoveringIndexOnBothSpliceSides() throws Exception {
        assertMemoryLeak(() -> {
            createCoveringSpliceTables();
            for (boolean isParallel : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelFilterEnabled(isParallel);
                assertSpliceMatchesPlain(
                        "WITH c AS (SELECT ts, sym, price FROM ci WHERE sym = 'A') SELECT * FROM c a SPLICE JOIN c b ON (a.sym = b.sym)",
                        "WITH c AS (SELECT ts, sym, price FROM plain WHERE sym = 'A') SELECT * FROM c a SPLICE JOIN c b ON (a.sym = b.sym)"
                );
                assertSpliceMatchesPlain(
                        "SELECT w.ts, w.price, q.bid FROM (SELECT ts, price FROM ci WHERE sym = 'A') w SPLICE JOIN quotes q",
                        "SELECT w.ts, w.price, q.bid FROM (SELECT ts, price FROM plain WHERE sym = 'A') w SPLICE JOIN quotes q"
                );
            }
        });
    }

    private void assertSpliceMatchesPlain(String coveringSql, String plainSql) throws SqlException {
        final StringSink expected = new StringSink();
        final StringSink actual = new StringSink();
        printSql(plainSql, expected);
        printSql(coveringSql, actual);
        TestUtils.assertEquals(coveringSql, expected, actual);
    }

    private void createCoveringSpliceTables() throws SqlException {
        execute("CREATE TABLE ci (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING INCLUDE (price), price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE plain (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE excl (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
        final String rows = """
                ('2024-01-01T09:00:00Z', 'A', 1.0),
                ('2024-01-01T09:00:02Z', null, 1.5),
                ('2024-01-01T09:00:05Z', 'B', 2.0),
                ('2024-01-01T09:00:10Z', 'A', 3.0),
                ('2024-01-02T09:00:00Z', 'A', 4.0)""";
        execute("INSERT INTO ci VALUES " + rows);
        execute("INSERT INTO plain VALUES " + rows);
        execute("""
                INSERT INTO quotes VALUES
                    ('2024-01-01T09:00:00Z', 'A', 100.0),
                    ('2024-01-01T09:00:02Z', null, 150.0),
                    ('2024-01-01T09:00:05Z', 'B', 200.0),
                    ('2024-01-01T09:00:07Z', 'A', 102.0),
                    ('2024-01-02T09:00:01Z', 'A', 104.0)""");
        execute("INSERT INTO excl VALUES ('2024-01-01T09:00:00Z', 'A', 1.0)");
    }

    @Test
    public void testJoinPrefixMaster() throws Exception {
        assertMemoryLeak(() -> {
            createPrefixTables();
            final String[] prefixes = {
                    "{a} LEFT JOIN {b} ON {b}.y > {a}.x",
                    "{a} JOIN {b} ON {a}.k = {b}.k",
                    "{a} LEFT JOIN {b} ON {a}.k = {b}.k",
                    "{a} LEFT JOIN {b} ON {a}.k = {b}.k AND {b}.y > {a}.x",
                    "{a} CROSS JOIN {b}",
                    "{a} ASOF JOIN {b} ON (k)",
                    "{a} LT JOIN {b}",
                    "{a} JOIN {b} ON {a}.k = {b}.k JOIN {b} b2 ON b2.k = {a}.k"
            };
            final String[][] tables = {{"ta", "tb", "tc"}, {"ea", "tb", "tc"}, {"ta", "eb", "tc"}, {"ta", "tb", "ec"}};
            for (String prefix : prefixes) {
                for (String[] names : tables) {
                    final String join = prefix.replace("{a}", names[0]).replace("{b}", names[1]);
                    assertSpliceOverPrefix(join, names[0], names[1], names[2], "");
                    assertSpliceOverPrefix(join, names[0], names[1], names[2], " ON " + names[2] + ".k = " + names[0] + ".k");
                    assertSpliceOverPrefix(join, names[0], names[1], names[2], " ON " + names[2] + ".k = " + names[1] + ".k");
                }
            }
        });
    }

    @Test
    public void testJoinPrefixMasterCopyPlanAndReexecution() throws Exception {
        assertMemoryLeak(() -> {
            createPrefixTables();
            final String sql = "SELECT ta.x, ta.k, ta.ts, tb.y, tb.k kb, tb.ts tsb, tc.z, tc.k kc, tc.ts tsc "
                    + "FROM ta LEFT JOIN tb ON tb.y > ta.x SPLICE JOIN tc ON tc.k = ta.k";
            final String oracle = "SELECT p.x, p.k, p.ts, p.y, p.kb, p.tsb, tc.z, tc.k kc, tc.ts tsc FROM p SPLICE JOIN tc ON tc.k = p.k";
            final String prefix = "CREATE TABLE p AS (SELECT ta.x, ta.k, ta.ts, tb.y, tb.k kb, tb.ts tsb FROM ta LEFT JOIN tb ON tb.y > ta.x) TIMESTAMP(ts)";
            execute(prefix);
            final StringSink expected = new StringSink();
            printSql(oracle, expected);
            assertQuery(sql)
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Splice Join
                                  condition: tc.k=ta.k
                                    Materialize
                                        Nested Loop Left Join
                                          filter: ta.x<tb.y
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: ta
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: tb
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: tc
                            """)
                    .withBatchPlan("""
                            ----------------------------------------------------
                            | Id | Operation                 | Table | Workers |
                            ----------------------------------------------------
                            |  0 | Projection                |       |       1 |
                            |* 1 | └─Splice Join             |       |       1 |
                            |* 2 |   ├─Nested Loop Left Join |       |       1 |
                            |  3 |   │ ├─Table Scan          | ta    |       1 |
                            |  4 |   │ └─Build               |       |       1 |
                            |  5 |   │   └─Table Scan        | tb    |       1 |
                            |  6 |   └─Table Scan            | tc    |       1 |
                            ----------------------------------------------------
                            
                              0 - columns: [ta.x, ta.k, ta.ts, tb.y, tb.k AS kb, tb.ts AS tsb, tc.z, tc.k AS kc, tc.ts AS tsc]
                              1 - condition: ta.k = tc.k
                              2 - filter: tb.y > ta.x
                            """)
                    .returns(expected);

            try (RecordCursorFactory factory = select(sql)) {
                for (int run = 0; run < 3; run++) {
                    if (run > 0) {
                        execute("INSERT INTO ta VALUES (" + (5 + run) + ", " + run + ", '2024-01-01T00:00:1" + run + "')");
                        execute("INSERT INTO tb VALUES (" + (10 + run) + ", " + run + ", '2024-01-01T00:00:1" + run + "')");
                        execute("DROP TABLE p");
                        execute(prefix);
                        printSql(oracle, expected);
                    }
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        sink.clear();
                        println(factory.getMetadata(), cursor, sink);
                        TestUtils.assertEquals(expected, sink);
                        cursor.toTop();
                        sink.clear();
                        println(factory.getMetadata(), cursor, sink);
                        TestUtils.assertEquals(expected, sink);
                    }
                }
            }
        });
    }

    @Test
    public void testJoinPrefixMasterRejections() throws Exception {
        assertMemoryLeak(() -> {
            createPrefixTables();
            // full-fat mode rejects SPLICE, so the master takes no copy and its missing random access is the first error
            String sql = "SELECT * FROM ta LEFT JOIN tb ON tb.y > ta.x SPLICE JOIN tc";
            if (!isBatchEngine()) {
                assertQuery(sql).noLeakCheck().fullFatJoins().fails(sql.indexOf("SPLICE"), "left side of splice join doesn't support random access");
            } else {
                // the batch engine keeps the rows of the master itself, in either mode
                final StringSink expected = new StringSink();
                final QueryEngine previous = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try {
                    printSql(sql, expected);
                } finally {
                    sqlExecutionContext.setQueryEngine(previous);
                }
                assertQuery(sql).noLeakCheck().fullFatJoins().withOrderQuery(sql).inferTimestamp().noRandomAccess().returns(expected);
            }
            // RIGHT and FULL joins NULL-extend the master, whose timestamp they drop
            sql = "SELECT * FROM ta RIGHT JOIN tb ON ta.k = tb.k SPLICE JOIN tc";
            assertQuery(sql).noLeakCheck().fails(sql.indexOf("SPLICE"), "left side of time series join has no timestamp");
            sql = "SELECT * FROM ta FULL JOIN tb ON ta.k = tb.k SPLICE JOIN tc";
            assertQuery(sql).noLeakCheck().fails(sql.indexOf("SPLICE"), "left side of time series join has no timestamp");
            // a SPLICE over a SPLICE reads a master without a designated timestamp
            sql = "SELECT * FROM ta LEFT JOIN tb ON tb.y > ta.x SPLICE JOIN tc SPLICE JOIN tb b2";
            assertQuery(sql).noLeakCheck().fails(sql.lastIndexOf("SPLICE"), "left side of time series join has no timestamp");
            // no copy holds a RECORD
            sql = "SELECT * FROM ta JOIN (SELECT k, ts, information_schema._pg_expandarray(ARRAY[1.0]) r FROM tb) b ON ta.k = b.k SPLICE JOIN tc";
            if (!isBatchEngine()) {
                assertQuery(sql).noLeakCheck().fails(sql.indexOf("SPLICE"), "left side of splice join doesn't support random access");
            } else {
                // where the batch engine keeps it; this function returns no record, so no row of ta is left
                assertQuery(sql).noLeakCheck().noRandomAccess().returns("""
                        x\tk\tts\tk1\tts1\tr\tz\tk2\tts2
                        null\tnull\t\tnull\t\t\t10\t1\t2024-01-01T00:00:02.000000Z
                        null\tnull\t\tnull\t\t\t20\t2\t2024-01-01T00:00:03.000000Z
                        null\tnull\t\tnull\t\t\t30\t1\t2024-01-01T00:00:05.000000Z
                        null\tnull\t\tnull\t\t\t40\t3\t2024-01-01T00:00:06.000000Z
                        """);
            }
        });
    }

    @Test
    public void testKeyedSplicePairsRowsOfTheirOwnKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (k INT, mv INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE s (k INT, sv INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO m VALUES
                    (1, 10, '2024-01-01T00:00:01'),
                    (2, 20, '2024-01-01T00:00:01'),
                    (1, 11, '2024-01-01T00:00:02'),
                    (2, 21, '2024-01-01T00:00:03'),
                    (1, 12, '2024-01-01T00:00:03'),
                    (1, 13, '2024-01-01T00:00:03'),
                    (NULL, 30, '2024-01-01T00:00:04'),
                    (3, 40, '2024-01-01T00:00:05'),
                    (3, 41, '2024-01-01T00:00:05')
                    """);
            execute("""
                    INSERT INTO s VALUES
                    (2, 200, '2024-01-01T00:00:00'),
                    (2, 201, '2024-01-01T00:00:01'),
                    (1, 100, '2024-01-01T00:00:01'),
                    (2, 202, '2024-01-01T00:00:02'),
                    (1, 101, '2024-01-01T00:00:03'),
                    (NULL, 300, '2024-01-01T00:00:03'),
                    (2, 203, '2024-01-01T00:00:04'),
                    (3, 400, '2024-01-01T00:00:05'),
                    (3, 401, '2024-01-01T00:00:05'),
                    (3, 402, '2024-01-01T00:00:05'),
                    (4, 500, '2024-01-01T00:00:05')
                    """);
            final String expected = """
                    mk\tmv\tsk\tsv
                    null\tnull\tnull\t300
                    null\t30\tnull\t300
                    1\t10\t1\t100
                    1\t11\t1\t100
                    1\t12\t1\t101
                    1\t13\t1\t101
                    null\tnull\t2\t200
                    2\t20\t2\t201
                    2\t20\t2\t202
                    2\t21\t2\t202
                    2\t21\t2\t203
                    3\t40\t3\t400
                    3\t41\t3\t401
                    3\t41\t3\t402
                    null\tnull\t4\t500
                    """;
            assertQuery("SELECT m.k mk, m.mv, s.k sk, s.sv FROM m SPLICE JOIN s ON m.k = s.k ORDER BY s.k, m.mv, s.sv")
                    .returns(expected);
            assertQuery("SELECT m.k mk, m.mv, s.k sk, s.sv FROM s SPLICE JOIN m ON m.k = s.k ORDER BY s.k, m.mv, s.sv")
                    .returns(expected);
            final String perKey = """
                    SELECT * FROM (
                        SELECT m.k mk, m.mv, s.k sk, s.sv FROM (SELECT * FROM m WHERE k = 1) m SPLICE JOIN (SELECT * FROM s WHERE k = 1) s
                        UNION ALL SELECT m.k, m.mv, s.k, s.sv FROM (SELECT * FROM m WHERE k = 2) m SPLICE JOIN (SELECT * FROM s WHERE k = 2) s
                        UNION ALL SELECT m.k, m.mv, s.k, s.sv FROM (SELECT * FROM m WHERE k = 3) m SPLICE JOIN (SELECT * FROM s WHERE k = 3) s
                        UNION ALL SELECT m.k, m.mv, s.k, s.sv FROM (SELECT * FROM m WHERE k = 4) m SPLICE JOIN (SELECT * FROM s WHERE k = 4) s
                        UNION ALL SELECT m.k, m.mv, s.k, s.sv FROM (SELECT * FROM m WHERE k IS NULL) m SPLICE JOIN (SELECT * FROM s WHERE k IS NULL) s
                    ) ORDER BY sk, mv, sv
                    """;
            assertQuery(perKey).returns(expected);
        });
    }

    @Test
    public void testKeyedSpliceMatchesSplicePerKey() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            for (int round = 0; round < 8; round++) {
                final int masterRows = 1 + rnd.nextInt(300);
                final int slaveRows = 1 + rnd.nextInt(300);
                final int keyCount = 1 + rnd.nextInt(5);
                final int masterStep = 1 + rnd.nextInt(4);
                final int slaveStep = 1 + rnd.nextInt(4);
                execute("CREATE TABLE m (k INT, mv LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
                execute("CREATE TABLE s (k INT, sv LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
                insertRandomKeyRows(rnd, "m", masterRows, keyCount, masterStep);
                insertRandomKeyRows(rnd, "s", slaveRows, keyCount, slaveStep);
                final StringSink perKey = new StringSink();
                perKey.put("SELECT * FROM (");
                for (int key = 0; key <= keyCount; key++) {
                    final String filter = key == keyCount ? "k IS NULL" : "k = " + key;
                    if (key > 0) {
                        perKey.put(" UNION ALL ");
                    }
                    perKey.put("SELECT m.mv, s.sv FROM (SELECT * FROM m WHERE ").put(filter).put(") m SPLICE JOIN (SELECT * FROM s WHERE ")
                            .put(filter).put(") s");
                }
                perKey.put(") ORDER BY mv, sv");
                assertSqlCursors(perKey, "SELECT m.mv, s.sv FROM m SPLICE JOIN s ON m.k = s.k ORDER BY mv, sv");
                for (int key = 0; key < keyCount; key++) {
                    assertSqlCursors(
                            "SELECT m.mv, s.sv FROM (SELECT * FROM m WHERE k = " + key + ") m SPLICE JOIN (SELECT * FROM s WHERE k = " + key + ") s",
                            "SELECT mv, sv FROM (SELECT m.k mk, m.mv, s.k sk, s.sv FROM m SPLICE JOIN s ON m.k = s.k) WHERE mk = " + key + " OR sk = " + key
                    );
                }
                execute("DROP TABLE m");
                execute("DROP TABLE s");
            }
        });
    }

    @Test
    public void testKeyedSpliceKeepsStoredOrderOfTiedRowsOfKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (k SYMBOL, mv INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE s (k SYMBOL, sv INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO m VALUES
                    ('A', 1, '2024-01-01T00:00:01'),
                    ('B', 2, '2024-01-01T00:00:01'),
                    ('A', 3, '2024-01-01T00:00:01')
                    """);
            execute("INSERT INTO s VALUES ('B', 10, '2024-01-01T00:00:01')");
            assertQuery("SELECT m.mv, s.sv FROM m SPLICE JOIN s ON m.k = s.k")
                    .noRandomAccess()
                    .returns("""
                            mv\tsv
                            2\t10
                            1\tnull
                            3\tnull
                            """);
            assertQuery("SELECT mv FROM (SELECT m.k mk, m.mv FROM m SPLICE JOIN s ON m.k = s.k) WHERE mk = 'A' LIMIT 1")
                    .noRandomAccess()
                    .returns("""
                            mv
                            1
                            """);
            assertQuery("""
                    WITH j AS (SELECT * FROM (SELECT m.ts mts, m.k mk, m.mv FROM m SPLICE JOIN s ON m.k = s.k) TIMESTAMP(mts)),
                    q AS (SELECT * FROM (SELECT 'A'::SYMBOL k, 99 qv, '2024-01-01T00:00:02'::TIMESTAMP ts FROM long_sequence(1)) TIMESTAMP(ts))
                    SELECT q.qv, j.mv FROM q ASOF JOIN j ON q.k = j.mk
                    """)
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            qv\tmv
                            99\t3
                            """);
        });
    }

    @Test
    public void testKeyedSpliceKeepsStoredOrderOfTiedRowsOfKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (k SYMBOL, mv INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE s (k SYMBOL, sv INT, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO m VALUES
                    ('A', 1, '2024-01-01T00:00:01'),
                    ('B', 2, '2024-01-01T00:00:01'),
                    ('A', 3, '2024-01-01T00:00:01'),
                    (NULL, 4, '2024-01-01T00:00:01'),
                    ('A', 5, '2024-01-01T00:00:01'),
                    ('C', 6, '2024-01-01T00:00:01'),
                    ('B', 7, '2024-01-01T00:00:02'),
                    ('B', 8, '2024-01-01T00:00:02')
                    """);
            execute("""
                    INSERT INTO s VALUES
                    ('B', 10, '2024-01-01T00:00:01'),
                    (NULL, 40, '2024-01-01T00:00:01'),
                    ('C', 31, '2024-01-01T00:00:02'),
                    ('B', 11, '2024-01-01T00:00:02'),
                    ('B', 12, '2024-01-01T00:00:02'),
                    ('B', 13, '2024-01-01T00:00:02'),
                    ('D', 50, '2024-01-01T00:00:02')
                    """);
            assertQuery("SELECT m.k mk, m.mv, s.k sk, s.sv FROM m SPLICE JOIN s ON m.k = s.k")
                    .noRandomAccess()
                    .returns("""
                            mk\tmv\tsk\tsv
                            B\t2\tB\t10
                            \t4\t\t40
                            A\t1\t\tnull
                            A\t3\t\tnull
                            A\t5\t\tnull
                            C\t6\t\tnull
                            C\t6\tC\t31
                            B\t7\tB\t11
                            B\t8\tB\t12
                            B\t8\tB\t13
                            \tnull\tD\t50
                            """);
            for (String key : new String[]{"A", "B", "C", "D"}) {
                assertSqlCursors(
                        "SELECT m.mv, s.sv FROM (SELECT * FROM m WHERE k = '" + key + "') m SPLICE JOIN (SELECT * FROM s WHERE k = '" + key + "') s",
                        "SELECT mv, sv FROM (SELECT m.k mk, m.mv, s.k sk, s.sv FROM m SPLICE JOIN s ON m.k = s.k) WHERE mk = '" + key + "' OR sk = '" + key + "'"
                );
                assertSqlCursors(
                        "SELECT s.sv, m.mv FROM (SELECT * FROM s WHERE k = '" + key + "') s SPLICE JOIN (SELECT * FROM m WHERE k = '" + key + "') m",
                        "SELECT sv, mv FROM (SELECT m.k mk, m.mv, s.k sk, s.sv FROM s SPLICE JOIN m ON m.k = s.k) WHERE mk = '" + key + "' OR sk = '" + key + "'"
                );
            }
            assertQuery("SELECT mv FROM (SELECT m.k mk, m.mv FROM m SPLICE JOIN s ON m.k = s.k) WHERE mk = 'A' LIMIT 1")
                    .noRandomAccess()
                    .returns("""
                            mv
                            1
                            """);
            assertQuery("""
                    SELECT mk, mv, row_number() OVER (PARTITION BY mk) rn
                    FROM (SELECT m.k mk, m.mv FROM m SPLICE JOIN s ON m.k = s.k)
                    WHERE mk = 'A'
                    """)
                    .noRandomAccess()
                    .returns("""
                            mk\tmv\trn
                            A\t1\t1
                            A\t3\t2
                            A\t5\t3
                            """);
        });
    }

    @Test
    public void testOrderInsensitiveAggregateOverDescendingInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, qty LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                        ('2024-01-01T00:00:01.000000Z', 'A', 1),
                        ('2024-01-01T00:00:02.000000Z', 'B', 2),
                        ('2024-01-01T00:00:03.000000Z', 'A', 3),
                        ('2024-01-01T00:00:04.000000Z', 'B', 4)
                    """);
            execute("""
                    INSERT INTO quotes VALUES
                        ('2024-01-01T00:00:00.500000Z', 'A', 10),
                        ('2024-01-01T00:00:01.500000Z', 'B', 20),
                        ('2024-01-01T00:00:02.000000Z', 'B', 25),
                        ('2024-01-01T00:00:02.500000Z', 'A', 30),
                        ('2024-01-01T00:00:03.500000Z', 'B', 40),
                        ('2024-01-01T00:00:03.800000Z', 'A', 50)
                    """);
            final String unkeyed = """
                    count\tsum\tsum1
                    9\t19\t265
                    """;
            assertQuery("SELECT count(), sum(t.qty), sum(q.bid) FROM (SELECT * FROM trades ORDER BY ts DESC) t SPLICE JOIN quotes q")
                    .noRandomAccess()
                    .expectSize()
                    .returns(unkeyed);
            assertQuery("SELECT count(), sum(t.qty), sum(q.bid) FROM trades t SPLICE JOIN (SELECT * FROM quotes ORDER BY ts DESC) q")
                    .noRandomAccess()
                    .expectSize()
                    .returns(unkeyed);
            assertQuery("SELECT count(), sum(t.qty), sum(q.bid) FROM trades t SPLICE JOIN quotes q")
                    .noRandomAccess()
                    .expectSize()
                    .returns(unkeyed);
            // (qty, bid) pairs: A splices to (null, 10), (1, 10), (1, 30), (3, 30), (3, 50) and B to (null, 20), (2, 25),
            // (2, 40), (4, 40)
            final String keyed = """
                    count\tsum\tsum1
                    9\t16\t255
                    """;
            assertQuery("""
                    SELECT count(), sum(qty), sum(bid) FROM (
                        SELECT t.qty, q.bid FROM (SELECT * FROM trades WHERE sym = 'A') t SPLICE JOIN (SELECT * FROM quotes WHERE sym = 'A') q
                        UNION ALL
                        SELECT t.qty, q.bid FROM (SELECT * FROM trades WHERE sym = 'B') t SPLICE JOIN (SELECT * FROM quotes WHERE sym = 'B') q
                    )
                    """)
                    .noRandomAccess()
                    .expectSize()
                    .returns(keyed);
            assertQuery("WITH d AS (SELECT * FROM trades ORDER BY ts DESC) SELECT count(), sum(t.qty), sum(q.bid) FROM d t SPLICE JOIN quotes q ON (sym)")
                    .noRandomAccess()
                    .expectSize()
                    .returns(keyed);
            assertQuery("SELECT count(), sum(t.qty), sum(q.bid) FROM trades t SPLICE JOIN quotes q ON (sym)")
                    .noRandomAccess()
                    .expectSize()
                    .returns(keyed);
            assertBatchSortsJoinSide(
                    "SELECT t.qty, q.bid FROM (SELECT * FROM trades ORDER BY ts DESC) t SPLICE JOIN quotes q",
                    67,
                    "left side of time series join doesn't have ASC timestamp order",
                    "SELECT t.qty, q.bid FROM trades t SPLICE JOIN quotes q"
            );
            assertQuery("SELECT count(), sum(t.qty), sum(q.bid) FROM (SELECT * FROM trades ORDER BY qty DESC) t SPLICE JOIN quotes q")
                    .noRandomAccess()
                    .expectSize()
                    .returns(unkeyed);
            assertQuery("SELECT t.qty, q.bid FROM (SELECT * FROM trades ORDER BY qty DESC) t SPLICE JOIN quotes q")
                    .fails(68, "left side of time series join has no timestamp");
            final String resorted = """
                    qty\tbid
                    null\t10
                    1\t10
                    1\t20
                    2\t25
                    2\t30
                    3\t30
                    3\t40
                    3\t50
                    4\t50
                    """;
            assertQuery("SELECT t.qty, q.bid FROM (SELECT * FROM trades ORDER BY qty DESC) t SPLICE JOIN quotes q ORDER BY t.qty, q.bid")
                    .returns(resorted);
            assertQuery("SELECT t.qty, q.bid FROM trades t SPLICE JOIN quotes q ORDER BY t.qty, q.bid")
                    .returns(resorted);
        });
    }

    @Test
    public void testTimestampEndpointSlave() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (l LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (1, '2024-01-01T00:00:00'), (2, '2024-01-01T05:00:00'), (3, '2024-01-02T01:00:00')");
            assertQuery("SELECT t.l, x.r, x.k FROM t SPLICE JOIN ((SELECT min(ts) r, 42 k FROM t) TIMESTAMP(r)) x")
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Splice Join
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                                    SelectedRecord
                                        VirtualRecord
                                          functions: [r,42]
                                            Timestamp Endpoint
                                              value: min(ts)
                                                Limit value: 1 skip-rows: 0 take-rows: 1
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: t
                            """)
                    .withBatchPlan("""
                            -------------------------------------------------
                            | Id | Operation              | Table | Workers |
                            -------------------------------------------------
                            |  0 | Projection             |       |       1 |
                            |  1 | └─Splice Join          |       |       1 |
                            |  2 |   ├─Table Scan         | t     |       1 |
                            |  3 |   └─Projection         |       |       1 |
                            |  4 |     └─Projection       |       |       1 |
                            |  5 |       └─Group By       |       |       1 |
                            |  6 |         └─Limit        |       |       1 |
                            |  7 |           └─Table Scan | t     |       1 |
                            -------------------------------------------------
                            
                              0 - columns: [t.l, x.r, x.k]
                              3 - columns: [r, k]
                              4 - columns: [r, 42 AS k]
                              5 - values: [min(ts) AS r]
                              6 - limit: 1
                            """)
                    .returns("""
                            l	r	k
                            1	2024-01-01T00:00:00.000000Z	42
                            2	2024-01-01T00:00:00.000000Z	42
                            3	2024-01-01T00:00:00.000000Z	42
                            """);
            assertQuery("SELECT t.l, x.r FROM t SPLICE JOIN ((SELECT first(ts) r FROM t WHERE l >= 2) TIMESTAMP(r)) x")
                    .noRandomAccess()
                    .returns("""
                            l	r
                            1\t
                            2	2024-01-01T05:00:00.000000Z
                            3	2024-01-01T05:00:00.000000Z
                            """);
            assertQuery("SELECT t.l, x.r, x.k FROM t SPLICE JOIN ((SELECT max(ts) r, 42 k FROM t) TIMESTAMP(r)) x")
                    .noRandomAccess()
                    .returns("""
                            l	r	k
                            1		null
                            2		null
                            3	2024-01-02T01:00:00.000000Z	42
                            """);
            assertQuery("SELECT t.l, x.r, x.k FROM t SPLICE JOIN ((SELECT last(ts) r, 42 k FROM t WHERE l < 3) TIMESTAMP(r)) x")
                    .noRandomAccess()
                    .returns("""
                            l	r	k
                            1		null
                            2	2024-01-01T05:00:00.000000Z	42
                            3	2024-01-01T05:00:00.000000Z	42
                            """);
            assertQuery("SELECT t.l, x.r, x.k FROM t SPLICE JOIN ((SELECT min(ts) r, 42 k FROM t WHERE l > 1000) TIMESTAMP(r)) x")
                    .noRandomAccess()
                    .returns("""
                            l	r	k
                            null		42
                            1		42
                            2		42
                            3		42
                            """);
        });
    }

    @Test
    public void testValidationOrderAndFailureOwnership() throws Exception {
        Overrides.assumeLegacyEngine("tests legacy SqlCodeGenerator splice join validation order, random-access, and full-fat rejections");
        assertMemoryLeak(() -> {
            registerSources(engine.getFunctionFactoryCache());
            try {
                for (int scenario = 0; scenario < 9; scenario++) {
                    final TrackingFactory master = new TrackingFactory(metadata(ColumnType.INT));
                    final TrackingFactory slave = new TrackingFactory(metadata(scenario == 5 ? ColumnType.LONG : ColumnType.INT));
                    String on = " ON k";
                    final String expected;
                    int expectedPosition = 28;
                    switch (scenario) {
                        case 0 -> {
                            master.metadata.setTimestampIndex(-1);
                            master.direction = RecordCursorFactory.SCAN_DIRECTION_BACKWARD;
                            expected = "left side of time series join has no timestamp";
                        }
                        case 1 -> {
                            slave.metadata.setTimestampIndex(-1);
                            master.direction = RecordCursorFactory.SCAN_DIRECTION_BACKWARD;
                            expected = "right side of time series join has no timestamp";
                        }
                        case 2 -> {
                            master.direction = RecordCursorFactory.SCAN_DIRECTION_BACKWARD;
                            slave.direction = RecordCursorFactory.SCAN_DIRECTION_BACKWARD;
                            expected = "left side of time series join doesn't have ASC timestamp order";
                        }
                        case 3 -> {
                            slave.direction = RecordCursorFactory.SCAN_DIRECTION_BACKWARD;
                            expected = "right side of time series join doesn't have ASC timestamp order";
                        }
                        case 4 -> {
                            on = " ON s.k > m.k";
                            expected = "unsupported SPLICE join expression [expr='s.k > m.k']";
                            expectedPosition = 61;
                        }
                        case 5 -> {
                            expected = "join column type mismatch";
                            expectedPosition = 57;
                        }
                        case 6 -> {
                            master.isRandomAccess = false;
                            slave.isRandomAccess = false;
                            expected = "left side of splice join doesn't support random access";
                        }
                        case 7 -> {
                            slave.isRandomAccess = false;
                            expected = "right side of splice join doesn't support random access";
                        }
                        default -> expected = "splice join doesn't support full fat mode";
                    }
                    setInputs(master, slave);
                    try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                        // Every earlier rejection must win even when full-fat mode is also invalid.
                        compiler.setFullFatJoins(true);
                        final String sql = "SELECT * FROM lp_join_m() m SPLICE JOIN lp_join_s() s" + on;
                        final SqlException error = Assert.assertThrows(SqlException.class, () -> compiler.compile(sql, sqlExecutionContext));
                        Assert.assertEquals(expected, error.getFlyweightMessage().toString());
                        Assert.assertEquals(expectedPosition, error.getPosition());
                        Assert.assertEquals(1, master.closeCount);
                        Assert.assertEquals(1, slave.closeCount);
                    }
                }
            } finally {
                unregisterSources(engine.getFunctionFactoryCache());
            }
        });
    }

    private static void assertSpliceOverPrefix(String prefix, String a, String b, String c, String on) throws Exception {
        execute("CREATE TABLE p AS (SELECT " + a + ".x, " + a + ".k, " + a + ".ts, " + b + ".y, " + b + ".k kb, " + b + ".ts tsb FROM "
                + prefix + ") TIMESTAMP(ts)");
        try {
            final String sql = "SELECT " + a + ".x, " + a + ".k, " + a + ".ts, " + b + ".y, " + b + ".k kb, " + b + ".ts tsb, "
                    + c + ".z, " + c + ".k kc, " + c + ".ts tsc FROM " + prefix + " SPLICE JOIN " + c + on;
            final String oracle = "SELECT p.x, p.k, p.ts, p.y, p.kb, p.tsb, " + c + ".z, " + c + ".k kc, " + c + ".ts tsc FROM p SPLICE JOIN " + c
                    + on.replace(a + ".k", "p.k").replace(b + ".k", "p.kb");
            try {
                assertSqlCursors(oracle, sql);
            } catch (AssertionError e) {
                throw new AssertionError(sql, e);
            }
        } finally {
            execute("DROP TABLE p");
        }
    }

    private static void insertRandomKeyRows(Rnd rnd, String table, int rows, int keyCount, int step) throws SqlException {
        final StringSink sql = new StringSink();
        sql.put("INSERT INTO ").put(table).put(" VALUES ");
        long seconds = 0;
        for (int i = 0; i < rows; i++) {
            seconds += rnd.nextInt(step);
            final int key = rnd.nextInt(keyCount + 1);
            if (i > 0) {
                sql.put(", ");
            }
            sql.put('(');
            if (key == keyCount) {
                sql.put("NULL");
            } else {
                sql.put(key);
            }
            sql.put(", ").put(i).put(", ").put(seconds * 1_000_000L).put("::TIMESTAMP)");
        }
        execute(sql);
    }

    private static void createPrefixTables() throws SqlException {
        execute("CREATE TABLE ta (x INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE tb (y INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE tc (z INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE ea (x INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE eb (y INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE ec (z INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO ta VALUES
                (1, 1, '2024-01-01T00:00:01'),
                (2, 2, '2024-01-01T00:00:03'),
                (3, 1, '2024-01-01T00:00:05'),
                (4, 3, '2024-01-01T00:00:05'),
                (5, null, '2024-01-01T00:00:07')
                """);
        execute("""
                INSERT INTO tb VALUES
                (2, 1, '2024-01-01T00:00:02'),
                (3, 2, '2024-01-01T00:00:03'),
                (6, 1, '2024-01-01T00:00:04'),
                (null, 3, '2024-01-01T00:00:05')
                """);
        execute("""
                INSERT INTO tc VALUES
                (10, 1, '2024-01-01T00:00:02'),
                (20, 2, '2024-01-01T00:00:03'),
                (30, 1, '2024-01-01T00:00:05'),
                (40, 3, '2024-01-01T00:00:06')
                """);
    }

    static GenericRecordMetadata metadata(int keyType) {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("k", keyType));
        metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP_MICRO));
        metadata.setTimestampIndex(1);
        return metadata;
    }

    private void assertKeyedSplice(String masterRows, String slaveRows, String expected) throws Exception {
        execute("DROP TABLE IF EXISTS m");
        execute("DROP TABLE IF EXISTS s");
        execute("CREATE TABLE m (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE s (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO m VALUES " + masterRows);
        execute("INSERT INTO s VALUES " + slaveRows);
        assertQuery("SELECT m.v mv, s.v sv FROM m SPLICE JOIN s ON (k)")
                .noRandomAccess()
                .returns(expected);
    }

    /**
     * Creates {@code t}, which numbers its keys k1, k2, k3, k4, k0 from 0, and {@code q}, which numbers k0, k3, k1, k2
     * from 0 and lacks k4. No row of one shares its timestamp with a row of the other.
     */
    private static void createDictionaryTables() throws SqlException {
        execute("CREATE TABLE t (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE q (v DOUBLE, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO t VALUES
                    (1, 'k1', 10), (2, 'k2', 20), (3, 'k3', 30), (4, 'k4', 40), (5, 'k0', 50), (6, 'k1', 60),
                    (7, 'k2', 70), (8, 'k3', 80), (9, 'k4', 90), (10, 'k0', 100), (11, 'k1', 110)
                """);
        execute("""
                INSERT INTO q VALUES
                    (0.5, 'k0', 5), (1.5, 'k3', 25), (2.5, 'k1', 35), (3.5, 'k2', 45), (4.5, 'k1', 65), (5.5, 'k0', 95),
                    (6.5, 'k3', 105)
                """);
    }

    private static void registerSource(FunctionFactoryCache cache, String name, int inputIndex) throws SqlException {
        final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
        descriptors.add(new FunctionFactoryDescriptor(new CursorFunctionFactory() {
            @Override
            public String getSignature() {
                return name + "()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                        CairoConfiguration configuration, SqlExecutionContext executionContext) {
                return new CursorFunction(inputs.getQuick(inputIndex));
            }
        }));
        cache.getFactories().put(name, descriptors);
    }

    static void registerSources(FunctionFactoryCache cache) throws SqlException {
        registerSource(cache, "lp_join_m", 0);
        registerSource(cache, "lp_join_s", 1);
    }

    static void setInputs(TrackingFactory master, TrackingFactory slave) {
        inputs.clear();
        inputs.add(master);
        inputs.add(slave);
    }

    static void unregisterSources(FunctionFactoryCache cache) {
        cache.getFactories().remove("lp_join_m");
        cache.getFactories().remove("lp_join_s");
    }

    static final class TrackingFactory implements RecordCursorFactory {
        final GenericRecordMetadata metadata;
        int closeCount;
        RuntimeException closeFailure;
        int direction = SCAN_DIRECTION_FORWARD;
        boolean isRandomAccess = true;

        TrackingFactory(GenericRecordMetadata metadata) {
            this.metadata = metadata;
        }

        @Override
        public void close() {
            Assert.assertEquals("input closed twice", 1, ++closeCount);
            if (closeFailure != null) {
                throw closeFailure;
            }
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) {
            throw new UnsupportedOperationException();
        }

        @Override
        public RecordMetadata getMetadata() {
            return metadata;
        }

        @Override
        public int getScanDirection() {
            return direction;
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return isRandomAccess;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.type("input");
        }
    }
}
