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
import io.questdb.cairo.O3PartitionJob;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.table.CoveringIndexRecordCursorFactory;
import io.questdb.griffin.plan.logical.JoinInput;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.MutationStep;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static io.questdb.test.griffin.ParallelHashJoinTestUtils.*;

/**
 * Joins that read an input through a covering index, which the parallel hash join leaves to the ordinary plan. The
 * frames of such a scan name rows of a posting index: their consumer decodes them, through an index reader that it first
 * freezes, and the operator does neither. Over them, it would return NULL for the covered columns, and crash the JVM
 * once a writer commits to the scanned partition.
 * <p>
 * The view {@code v} hides the scan from the join. A query that filters {@code v} on its symbol and reads no window
 * column leaves the covering scan under a parallel filter: the planner moves the symbol's equality below the window
 * function, where it reads the index, keeps every other conjunct over it, and then drops the window. A left input needs
 * no filter, and a sort that the scan delivers, a WINDOW JOIN that pads its rows and a guarded read hide the scan too.
 * <p>
 * An INNER join of a whole left table with a filtered right input keeps the ordinary plan whatever it scans, since that
 * plan may switch the input it hashes, see {@link JoinInput#isTrialBuildPossible()}, unless a consumer of the join
 * reads its rows in the left table's order. Where none does, a query filters the left table too, by a condition that
 * every row passes, so that the covering index alone keeps the join on the ordinary plan.
 * <p>
 * The expected rows are worked out by hand from the inserted ones. {@link #assertSerial(String)} checks that a query reads
 * the covering index, so that no change of the planner leaves a test without its subject, and that it keeps the plan it
 * has with the operator off.
 */
public class AsyncHashJoinCoveringIndexTest extends AbstractCairoTest {
    // The type of a covered column and two of its values: ordinary, boundary and negative ones, an empty string, and
    // four-byte UTF-8 past the size that a VARCHAR inlines.
    private static final String[][] COVERED_TYPES = {
            {"BOOLEAN", "true", "false"},
            {"BYTE", "1::BYTE", "(-128)::BYTE"},
            {"SHORT", "2::SHORT", "(-32768)::SHORT"},
            {"CHAR", "'a'::CHAR", "'z'::CHAR"},
            {"INT", "3", "(-2147483647)"},
            {"LONG", "4::LONG", "(-9223372036854775807L)"},
            {"DATE", "'2024-01-01'::DATE", "'1969-12-31'::DATE"},
            {"TIMESTAMP", "'2024-01-01'::TIMESTAMP", "'1969-12-31'::TIMESTAMP"},
            {"TIMESTAMP_NS", "'2024-01-01T00:00:00.000000001Z'::TIMESTAMP_NS", "'1969-12-31'::TIMESTAMP_NS"},
            {"FLOAT", "1.5::FLOAT", "(-0.0)::FLOAT"},
            {"DOUBLE", "2.5", "(-0.0)"},
            {"STRING", "'str'", "''"},
            {"VARCHAR", "'varchar'::VARCHAR", "'\u00e9\ud83d\ude00 longer than nine bytes'::VARCHAR"},
            {"SYMBOL", "'sym'", "'other'"},
            {"UUID", "'11111111-2222-3333-4444-555555555555'::UUID", "'00000000-0000-0000-0000-000000000001'::UUID"},
            {"IPv4", "'1.2.3.4'::IPv4", "'255.255.255.255'::IPv4"},
            {"LONG256", "'0x01'::LONG256", "'0x7fffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff'::LONG256"},
            {"GEOHASH(1c)", "#u", "#z"},
            {"GEOHASH(2c)", "#u3", "#zz"},
            {"GEOHASH(4c)", "#u33d", "#zzzz"},
            {"GEOHASH(8c)", "#u33d8b12", "#zzzzzzzz"},
            {"BINARY", "rnd_bin(8, 8, 0)", "rnd_bin(4, 4, 0)"},
            {"DECIMAL(2, 1)", "1.5m", "9.9m"},
            {"DECIMAL(4, 2)", "12.34m", "99.99m"},
            {"DECIMAL(9, 3)", "123456.789m", "999999.999m"},
            {"DECIMAL(18, 4)", "1.2345m", "99999999999999.9999m"},
            {"DECIMAL(38, 5)", "1.23456m", "999999999999999999999999999999999.99999m"},
            {"DECIMAL(76, 6)", "1.234567m", "9999999999999999999999999999999999999999999999999999999999999999999999.999999m"},
            {"DOUBLE[]", "ARRAY[1.0, 2.0]", "ARRAY[-3.5]"},
            {"DOUBLE[][]", "ARRAY[[1.0, 2.0], [3.0, 4.0]]", "ARRAY[[5.0]]"},
    };
    // The rows of v that VIEW_FILTER keeps, as a sub-query.
    private static final String FILTERED_VIEW = "(SELECT * FROM v WHERE sym = 'BTC' AND ts IN '2024-01-01')";
    // The rows of createInListTables()'s c with v = 1, 2 and 5 hold s1, s2 and s1, and k = v % 10, whose row of d is
    // w = (k + 1) * 100.
    private static final String IN_LIST_LIMIT = "SELECT x.v, d.w FROM (SELECT k, v FROM c WHERE s IN ('s1', 's2')) x JOIN d ON d.k = x.k LIMIT 3";
    private static final String IN_LIST_LIMIT_ROWS = "v\tw\n1\t200\n2\t300\n5\t600\n";
    // Keeps two trades of v: id 1 at 100.5 and id 2 at 200.5.
    private static final String VIEW_FILTER = "v.sym = 'BTC' AND v.ts IN '2024-01-01'";

    @Override
    @Before
    public void setUp() {
        super.setUp();
        sqlExecutionContext.setParallelHashJoinEnabled(true);
    }

    @After
    public void restoreFrameSizes() {
        CoveringIndexRecordCursorFactory.setMaxRowsPerFrameForTesting(-1);
        sqlExecutionContext.restoreToDefaultPageFrameSizes();
    }

    @Test
    public void testBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // One factory over two intervals of the view: the first 10 seconds hold trade 1 of BTC, and the rest hold
            // its two trades of id 2, the second of which has no price.
            final String sql = "SELECT o.qty, v.price FROM orders o JOIN v ON o.id = v.id WHERE v.sym = 'BTC' AND v.ts >= :lo AND v.ts < :hi AND o.qty > 0 ORDER BY o.ts, v.ts";
            final long start = parseFloorPartialTimestamp("2024-01-01T00:00:00.000000Z");
            final long split = parseFloorPartialTimestamp("2024-01-01T00:00:10.000000Z");
            final long end = parseFloorPartialTimestamp("2024-01-03T00:00:00.000000Z");
            bindVariableService.clear();
            bindVariableService.setTimestamp("lo", start);
            bindVariableService.setTimestamp("hi", split);
            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(BindVarTuple.ok("the first 10 seconds", """
                    qty\tprice
                    10\t100.5
                    150\t100.5
                    """, binds -> {
                binds.setTimestamp("lo", start);
                binds.setTimestamp("hi", split);
            }));
            cases.add(BindVarTuple.ok("the rest", """
                    qty\tprice
                    20\t200.5
                    20\tnull
                    """, binds -> {
                binds.setTimestamp("lo", split);
                binds.setTimestamp("hi", end);
            }));
            assertSerial(sql).assertBinds(cases);
        });
    }

    @Test
    public void testCoveredColumnTypes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::INT k FROM long_sequence(4))");
            // Rows 1 and 2 of t meet the column's two values, row 3 its NULL and row 4 no row.
            final String sql = """
                    SELECT t.k, x.c FROM t LEFT JOIN (
                        SELECT * FROM (SELECT ts, s, k, c, row_number() OVER (PARTITION BY s ORDER BY ts) rn FROM #) WHERE s = 'a' AND k > 0
                    ) x ON t.k = x.k ORDER BY t.k""";
            for (int i = 0; i < COVERED_TYPES.length; i++) {
                final String type = COVERED_TYPES[i][0];
                execute("CREATE TABLE plain" + i + " (ts TIMESTAMP, s SYMBOL, k INT, c " + type + ") TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO plain" + i + " SELECT '2024-01-01T00:00:00.000000Z'::TIMESTAMP, 'a', 1, " + COVERED_TYPES[i][1]);
                execute("INSERT INTO plain" + i + " SELECT '2024-01-01T00:00:01.000000Z'::TIMESTAMP, 'a', 2, " + COVERED_TYPES[i][2]);
                execute("INSERT INTO plain" + i + " (ts, s, k) VALUES ('2024-01-01T00:00:02.000000Z', 'a', 3)");
                execute("CREATE TABLE covered" + i + " (ts TIMESTAMP, s SYMBOL INDEX TYPE POSTING INCLUDE (k, c), k INT, c " + type + ") TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO covered" + i + " SELECT * FROM plain" + i);
                // The ordinary join over the table without an index reads the column's own pages.
                final String expected = ordinary(sql.replace("#", "plain" + i), sqlExecutionContext);
                final String coveredSql = sql.replace("#", "covered" + i);
                assertQuery(coveredSql).noLeakCheck().assertsPlanContaining("CoveringIndex on: s with: ");
                assertOrdinaryPlan(coveredSql, sqlExecutionContext);
                try (RecordCursorFactory factory = select(coveredSql)) {
                    Assert.assertEquals(type, expected, result(factory, sqlExecutionContext));
                }
            }
        });
    }

    @Test
    public void testHashedInputUnderConcurrentCommits() throws Exception {
        // The join hashes 200,000 rows that a covering scan reads in 100 frames, while a writer commits to the partition
        // they live in. Each commit extends the partition's posting index, which an index reader maps again once it
        // reloads: unless the reader is frozen, it does so under the workers that decode frames through it.
        CoveringIndexRecordCursorFactory.setMaxRowsPerFrameForTesting(2_000);
        assertMemoryLeak(() -> executeOnWorkers(WorkerPoolMode.LEGACY, 8, null, configuration, LOG, (db, context) -> {
            db.execute("CREATE TABLE t AS (SELECT (x % 5)::INT k, x v FROM long_sequence(5))", context);
            db.execute("CREATE TABLE c (s SYMBOL INDEX TYPE POSTING INCLUDE (k, v), k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            db.execute("INSERT INTO c SELECT ('s' || (x % 2))::SYMBOL, x::INT, x, timestamp_sequence('2024-01-01', 1_000) FROM long_sequence(400_000)", context);
            context.setParallelHashJoinEnabled(true);
            // Rows 1 and 3 of c, of symbol s1, hold two of t's keys 0 to 4, those of its rows 1 and 3. The writer's rows
            // hold larger keys and values, and every row of t passes its filter.
            final String sql = """
                    SELECT count(*), sum(t.v) FROM t JOIN (
                        SELECT * FROM (SELECT ts, s, k, v, lag(v) OVER (PARTITION BY s ORDER BY ts) prev FROM c) WHERE s = 's1' AND v < 390_000
                    ) x ON t.k = x.k WHERE t.v > 0""";
            final AtomicLong commits = new AtomicLong();
            final AtomicBoolean isDone = new AtomicBoolean();
            final AtomicReference<Throwable> writerError = new AtomicReference<>();
            final Thread writer = new Thread(() -> {
                try (SqlExecutionContextImpl writerContext = new SqlExecutionContextImpl(db, 1).with(AllowAllSecurityContext.INSTANCE)) {
                    for (long lo = 400_000; !isDone.get(); lo += 500) {
                        db.execute("INSERT INTO c SELECT ('s' || (x % 2))::SYMBOL, x::INT + " + lo + ", x + " + lo
                                + ", '2024-01-01'::TIMESTAMP + (x + " + lo + ") * 1_000 FROM long_sequence(500)", writerContext);
                        commits.incrementAndGet();
                    }
                } catch (Throwable th) {
                    writerError.set(th);
                } finally {
                    Path.clearThreadLocals();
                    Misc.free(O3PartitionJob.THREAD_LOCAL_CLEANER);
                }
            }, "covering-hash-join-writer");
            writer.start();
            try {
                for (int i = 0; i < 30; i++) {
                    // Every query reads a partition that changed since the one before it.
                    for (long seen = commits.get(); commits.get() == seen && writerError.get() == null; ) {
                        Os.pause();
                    }
                    try (
                            RecordCursorFactory factory = db.select(sql, context);
                            RecordCursor cursor = factory.getCursor(context)
                    ) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals("query " + i, 2, cursor.getRecord().getLong(0));
                        Assert.assertEquals("query " + i, 4, cursor.getRecord().getLong(1));
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                isDone.set(true);
                writer.join();
            }
            if (writerError.get() != null) {
                throw new AssertionError("the writer failed", writerError.get());
            }
            assertQuery(sql).withEngine(db).withContext(context).noLeakCheck().assertsPlanContaining("CoveringIndex on: s with: ");
        }));
    }

    @Test
    public void testHashedLeftInputOfSwappedJoin() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // An INNER join hashes its smaller input, the view here, on the left.
            assertSerial("SELECT v.id, v.price, b.qty FROM v JOIN big b ON b.id = v.id WHERE " + VIEW_FILTER + " ORDER BY b.qty").returns("""
                    id\tprice\tqty
                    1\t100.5\t10
                    2\t200.5\t20
                    """);
            // Both inputs read the index, whichever the join hashes.
            assertSerial("SELECT a.price, b.price price1 FROM " + FILTERED_VIEW + " a JOIN " + FILTERED_VIEW + " b ON a.id = b.id ORDER BY a.price").returns("""
                    price\tprice1
                    100.5\t100.5
                    200.5\t200.5
                    """);
        });
    }

    @Test
    public void testHashedRightInput() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            assertSerial("SELECT o.id, o.qty, v.price FROM orders o JOIN v ON o.id = v.id WHERE " + VIEW_FILTER + " ORDER BY o.ts").noRandomAccess().returns("""
                    id\tqty\tprice
                    1\t10\t100.5
                    2\t20\t200.5
                    1\t150\t100.5
                    """);
            // Order 3 finds no trade.
            assertSerial("SELECT o.id, o.qty, x.price FROM orders o LEFT JOIN " + FILTERED_VIEW + " x ON o.id = x.id ORDER BY o.ts").noRandomAccess().returns("""
                    id\tqty\tprice
                    1\t10\t100.5
                    2\t20\t200.5
                    3\t30\tnull
                    1\t150\t100.5
                    """);
            // A stored NULL next to a value.
            assertSerial("SELECT o.id, o.qty, v.price FROM orders o JOIN v ON o.id = v.id WHERE v.sym = 'BTC' AND v.id > 1 AND o.qty > 0 ORDER BY o.ts, v.ts").returns("""
                    id\tqty\tprice
                    2\t20\t200.5
                    2\t20\tnull
                    """);
            // The index's own columns, which its INCLUDE list does not name: the symbol and the designated timestamp.
            assertSerial("SELECT o.id, x.sym, x.ts FROM orders o JOIN " + FILTERED_VIEW + " x ON o.id = x.id ORDER BY o.ts").noRandomAccess().returns("""
                    id\tsym\tts
                    1\tBTC\t2024-01-01T00:00:00.000000Z
                    2\tBTC\t2024-01-01T00:00:20.000000Z
                    1\tBTC\t2024-01-01T00:00:00.000000Z
                    """);
            // A covered DOUBLE key, and a composite key of a covered column and the designated timestamp, which order 1
            // of the first day and trade 1 share.
            assertSerial("SELECT f.name, v.id FROM f JOIN v ON f.price = v.price WHERE " + VIEW_FILTER + " AND f.name IS NOT NULL ORDER BY f.name").returns("""
                    name\tid
                    x\t1
                    y\t2
                    """);
            assertSerial("SELECT o.qty, v.price FROM orders o JOIN v ON o.id = v.id AND o.ts = v.ts WHERE " + VIEW_FILTER + " AND o.qty > 0").noRandomAccess().returns("""
                    qty\tprice
                    10\t100.5
                    """);
        });
    }

    @Test
    public void testInListDecodesNoRowUpFront() throws Exception {
        assertMemoryLeak(() -> {
            createInListTables();
            // A parallel GROUP BY lists the frames of an IN list's scan, which decodes every matching row to do so: x % 4 is
            // 1 or 2 for 100,000 of the 200,000 rows.
            CoveringIndexRecordCursorFactory.resetCoveredRowsWrittenForTesting();
            try (
                    RecordCursorFactory factory = select("SELECT count(), sum(v) FROM c WHERE s IN ('s1', 's2')");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(100_000, cursor.getRecord().getLong(0));
            }
            Assert.assertEquals(100_000, CoveringIndexRecordCursorFactory.getCoveredRowsWrittenForTesting());
            // The join streams the same scan row by row, and stops at its LIMIT.
            CoveringIndexRecordCursorFactory.resetCoveredRowsWrittenForTesting();
            assertSerial(IN_LIST_LIMIT).noRandomAccess().returns(IN_LIST_LIMIT_ROWS);
            Assert.assertEquals(0, CoveringIndexRecordCursorFactory.getCoveredRowsWrittenForTesting());
        });
    }

    @Test
    public void testInListLimitStaysUnderMemoryLimit() throws Exception {
        assertMemoryLeak(() -> {
            createInListTables();
            // The rows of the IN list, 12 bytes of k and v each, outgrow the query's 1 MiB when a scan decodes them all.
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024);
            assertQuery(IN_LIST_LIMIT).noLeakCheck().withPlanContaining("CoveringIndex on: s with: ").noRandomAccess().returns(IN_LIST_LIMIT_ROWS);
        });
    }

    @Test
    public void testLateralJoinOverHashedInput() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The LATERAL join reads the rows of the join before it again, through a copy of that join, whose rows no
            // consumer reads in the order of orders. Each trade's price exceeds the one z that e holds for its id.
            assertSerial("""
                    SELECT o.qty, x.price, l.z
                    FROM orders o
                    JOIN %s x ON x.id = o.id
                    JOIN LATERAL (SELECT e.z FROM e WHERE e.id = o.id AND e.z < x.price LIMIT 1) l ON true
                    WHERE o.qty > 0
                    ORDER BY o.ts""".formatted(FILTERED_VIEW)).noRandomAccess().expectSize().returns("""
                    qty\tprice\tz
                    10\t100.5\t5
                    20\t200.5\t6
                    150\t100.5\t5
                    """);
        });
    }

    @Test
    public void testLaterStageKeepsLeadingStages() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The operator runs the join before the one that hashes the covering scan, which an ordinary join runs over it.
            assertQuery("""
                    SELECT o.id, o.qty, d.name, x.price
                    FROM orders o
                    JOIN d ON o.id = d.id
                    LEFT JOIN %s x ON o.id = x.id
                    ORDER BY o.ts""".formatted(FILTERED_VIEW))
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                SelectedRecord
                                    Hash Left Outer Join Light
                                      condition: x.id=o.id
                                        Async Hash Join workers: 1
                                          stages: 1
                                            Probe
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: orders
                                            Build
                                              joinType: inner
                                              condition: d.id=o.id
                                              buildPayload: copied when the probe is large enough
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: d
                                        Hash
                                            SelectedRecord
                                                Async JIT Filter workers: 1
                                                  filter: ts in [1704067200000000,1704153599999999]
                                                    CoveringIndex on: sym with: id, price, ts
                                                      filter: sym='BTC'
                            """)
                    .returns("""
                            id\tqty\tname\tprice
                            1\t10\tone\t100.5
                            2\t20\ttwo\t200.5
                            3\t30\tthree\tnull
                            1\t150\tone\t100.5
                            """);
        });
    }

    @Test
    public void testMaterializedView() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT x.ts, d.name, sum(x.price) s FROM (SELECT ts, id, price FROM trades WHERE sym = 'BTC') x JOIN d ON d.id = x.id SAMPLE BY 1d";
            assertSerial(sql + " ORDER BY x.ts, d.name").timestamp("ts").returns("""
                    ts\tname\ts
                    2024-01-01T00:00:00.000000Z\tone\t100.5
                    2024-01-01T00:00:00.000000Z\ttwo\t200.5
                    2024-01-02T00:00:00.000000Z\ttwo\tnull
                    """);
            execute("CREATE MATERIALIZED VIEW mv WITH BASE trades AS (" + sql + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            assertQuery("SELECT * FROM mv ORDER BY ts, name").noLeakCheck().timestamp("ts").expectSize().returns("""
                    ts\tname\ts
                    2024-01-01T00:00:00.000000Z\tone\t100.5
                    2024-01-01T00:00:00.000000Z\ttwo\t200.5
                    2024-01-02T00:00:00.000000Z\ttwo\tnull
                    """);
            // An incremental refresh of both days.
            execute("INSERT INTO trades VALUES ('2024-01-01T00:00:40.000000Z', 'BTC', 1, 10.25), ('2024-01-02T00:00:10.000000Z', 'BTC', 3, 300.5)");
            drainWalAndMatViewQueues();
            assertQuery("SELECT * FROM mv ORDER BY ts, name").noLeakCheck().timestamp("ts").expectSize().returns("""
                    ts\tname\ts
                    2024-01-01T00:00:00.000000Z\tone\t110.75
                    2024-01-01T00:00:00.000000Z\ttwo\t200.5
                    2024-01-02T00:00:00.000000Z\tthree\t300.5
                    2024-01-02T00:00:00.000000Z\ttwo\tnull
                    """);
        });
    }

    @Test
    public void testNoCoveredRows() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE hollow (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING INCLUDE (id, price), id INT, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            for (String x : new String[]{
                    // A symbol value that no row holds.
                    "(SELECT * FROM v WHERE sym = 'XRP' AND ts IN '2024-01-01')",
                    // An empty table.
                    "(SELECT * FROM (SELECT *, lag(price) OVER (PARTITION BY sym ORDER BY ts) prev FROM hollow) WHERE sym = 'BTC' AND ts IN '2024-01-01')",
            }) {
                assertSerial("SELECT o.id, x.price FROM orders o JOIN " + x + " x ON o.id = x.id ORDER BY o.ts").noRandomAccess().returns("id\tprice\n");
                assertSerial("SELECT o.id, x.price FROM orders o LEFT JOIN " + x + " x ON o.id = x.id ORDER BY o.ts").noRandomAccess().returns("""
                        id\tprice
                        1\tnull
                        2\tnull
                        3\tnull
                        1\tnull
                        """);
            }
        });
    }

    @Test
    public void testPlan() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The plan of the join before the operator existed.
            assertQuery("""
                    WITH t AS (SELECT ts, sym, id, price, lag(price) OVER (PARTITION BY sym ORDER BY ts) prev FROM trades)
                    SELECT o.id, t.price FROM orders o JOIN t ON o.id = t.id WHERE t.sym = 'BTC' AND t.ts IN '2024-01-01' AND o.qty > 0""")
                    .noLeakCheck()
                    .assertsPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: t.id=o.id
                                    Async JIT Filter workers: 1
                                      filter: 0<qty
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: orders
                                    Hash
                                        SelectedRecord
                                            Async JIT Filter workers: 1
                                              filter: ts in [1704067200000000,1704153599999999]
                                                CoveringIndex on: sym with: id, price, ts
                                                  filter: sym='BTC'
                            """);
        });
    }

    @Test
    public void testReusedFactoryAndIndexDdl() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT o.qty, v.price FROM orders o JOIN v ON o.id = v.id WHERE " + VIEW_FILTER + " ORDER BY o.ts";
            assertSerial(sql).noRandomAccess().returns("""
                    qty\tprice
                    10\t100.5
                    20\t200.5
                    150\t100.5
                    """);
            // One factory while its inputs gain rows, one of them out of order, lose them, and gain another.
            final ObjList<MutationStep> steps = new ObjList<>();
            steps.add(MutationStep.of("INSERT INTO trades VALUES ('2024-01-01T00:00:15.000000Z', 'BTC', 3, 300.5)", """
                    qty\tprice
                    10\t100.5
                    20\t200.5
                    30\t300.5
                    150\t100.5
                    """));
            steps.add(MutationStep.of("INSERT INTO orders VALUES ('2024-01-02T00:01:00.000000Z', 2, 250)", """
                    qty\tprice
                    10\t100.5
                    20\t200.5
                    30\t300.5
                    150\t100.5
                    250\t200.5
                    """));
            steps.add(MutationStep.of("TRUNCATE TABLE trades", "qty\tprice\n"));
            steps.add(MutationStep.of("INSERT INTO trades VALUES ('2024-01-01T00:00:05.000000Z', 'BTC', 2, 7.25)", """
                    qty\tprice
                    20\t7.25
                    250\t7.25
                    """));
            assertSerial(sql).noRandomAccess().mutateStepwise(steps);

            // Without its index, the table takes the operator, and leaves it again once the index is back.
            final String projection = "SELECT x.id, x.price, d.name FROM (SELECT id, price FROM trades WHERE sym = 'BTC') x JOIN d ON d.id = x.id";
            final String rows = """
                    id\tprice\tname
                    2\t7.25\ttwo
                    """;
            assertSerial(projection).noRandomAccess().returns(rows);
            execute("ALTER TABLE trades ALTER COLUMN sym DROP INDEX");
            drainWalQueue();
            assertParallelHashJoin(projection, sqlExecutionContext);
            assertQuery(projection).noLeakCheck().withPlanNotContaining("CoveringIndex").noRandomAccess().returns(rows);
            execute("ALTER TABLE trades ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (id, price)");
            drainWalQueue();
            assertSerial(projection).noRandomAccess().returns(rows);
        });
    }

    @Test
    public void testSqlContexts() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE quotes (ts TIMESTAMP, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO quotes VALUES ('2024-01-01T00:00:30.000000Z', 1.5), ('2024-01-01T12:00:00.000000Z', 2.5)");
            // The rows of orders o that meet the view: 1 at 100.5, 2 at 200.5, and 1 of the second day at 100.5.
            final String join = " FROM orders o JOIN v ON o.id = v.id WHERE " + VIEW_FILTER;
            // The same rows, from a join that only the covering index keeps on the ordinary plan.
            final String filteredJoin = join + " AND o.qty > 0";
            final String firstDay = "SELECT o.id, v.price" + join + " AND o.qty < 100";
            final String[][] contexts = {
                    // A CTE and a sub-query in place of the view, with their window columns unread.
                    {
                            """
                            WITH x AS (SELECT ts, sym, id, price, lag(price) OVER (PARTITION BY sym ORDER BY ts) prev FROM trades WHERE sym = 'BTC')
                            SELECT o.qty, x.price FROM orders o JOIN x ON o.id = x.id WHERE x.price > 150 ORDER BY o.ts""",
                            "qty\tprice\n20\t200.5\n"
                    },
                    {
                            """
                            SELECT o.qty, x.price FROM orders o
                            JOIN (SELECT ts, sym, id, price, lag(price) OVER (PARTITION BY sym ORDER BY ts) prev FROM trades) x ON o.id = x.id
                            WHERE x.sym = 'BTC' AND x.price < 150 ORDER BY o.ts""",
                            "qty\tprice\n10\t100.5\n150\t100.5\n"
                    },
                    // Aggregates.
                    {"SELECT sum(v.price) s" + join, "s\n401.5\n"},
                    {"SELECT sum(v.price) s" + filteredJoin, "s\n401.5\n"},
                    {"SELECT o.id, avg(v.price) a" + join + " GROUP BY o.id ORDER BY o.id", "id\ta\n1\t100.5\n2\t200.5\n"},
                    {"SELECT o.id, avg(v.price) a" + filteredJoin + " GROUP BY o.id ORDER BY o.id", "id\ta\n1\t100.5\n2\t200.5\n"},
                    {
                            "SELECT o.ts, sum(v.price) s" + join + " SAMPLE BY 1d",
                            "ts\ts\n2024-01-01T00:00:00.000000Z\t301.0\n2024-01-02T00:00:00.000000Z\t100.5\n"
                    },
                    // Filters over the joined rows.
                    {"SELECT o.id, o.qty, v.price" + join + " AND v.price > o.qty ORDER BY o.ts", "id\tqty\tprice\n1\t10\t100.5\n2\t20\t200.5\n"},
                    {"SELECT o.id, x.price FROM orders o LEFT JOIN " + FILTERED_VIEW + " x ON o.id = x.id WHERE x.price IS NULL ORDER BY o.ts", "id\tprice\n3\tnull\n"},
                    // Set operations, against orders 3 and against trades 1, at 100.5 and 7.5.
                    {firstDay + " UNION ALL SELECT id, 0.5 FROM orders WHERE id = 3", "id\tprice\n1\t100.5\n2\t200.5\n3\t0.5\n"},
                    {firstDay + " EXCEPT SELECT id, price FROM trades WHERE id = 1", "id\tprice\n2\t200.5\n"},
                    {firstDay + " INTERSECT SELECT id, price FROM trades WHERE id = 1", "id\tprice\n1\t100.5\n"},
                    // Orders and LIMITs.
                    {"SELECT o.qty, v.price" + join + " ORDER BY v.price DESC LIMIT 1", "qty\tprice\n20\t200.5\n"},
                    {"SELECT o.qty, v.price" + filteredJoin + " ORDER BY v.price DESC LIMIT 1", "qty\tprice\n20\t200.5\n"},
                    {"SELECT o.qty, v.price" + join + " ORDER BY o.ts LIMIT -1", "qty\tprice\n150\t100.5\n"},
                    // A window function, LATEST ON and an ASOF join over the join.
                    {"SELECT o.qty, sum(v.price) OVER (ORDER BY o.ts) s" + join, "qty\ts\n10\t100.5\n20\t301.0\n150\t401.5\n"},
                    {
                            "SELECT ts, id, price FROM (SELECT o.ts, o.id, v.price" + join + " ORDER BY o.ts) LATEST ON ts PARTITION BY id ORDER BY id",
                            "ts\tid\tprice\n2024-01-02T00:00:00.000000Z\t1\t100.5\n2024-01-01T00:01:00.000000Z\t2\t200.5\n"
                    },
                    {
                            "SELECT o.qty, v.price, q.bid FROM orders o JOIN v ON o.id = v.id ASOF JOIN quotes q WHERE " + VIEW_FILTER,
                            "qty\tprice\tbid\n10\t100.5\tnull\n20\t200.5\t1.5\n150\t100.5\t2.5\n"
                    },
            };
            for (String[] context : contexts) {
                assertSerial(context[0]).inferTimestamp().inferRandomAccess().sizeMayVary().returns(context[1]);
            }

            execute("CREATE TABLE res AS (SELECT o.id, o.qty, v.price" + filteredJoin + ")");
            assertQuery("SELECT * FROM res ORDER BY qty").noLeakCheck().expectSize().returns("""
                    id\tqty\tprice
                    1\t10\t100.5
                    2\t20\t200.5
                    1\t150\t100.5
                    """);
        });
    }

    @Test
    public void testStorageModes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // Several frames a partition, for the covering scan and for the other ones.
            CoveringIndexRecordCursorFactory.setMaxRowsPerFrameForTesting(2);
            sqlExecutionContext.changePageFrameSizes(2, 2);
            final String view = "(SELECT * FROM (SELECT *, lag(price) OVER (PARTITION BY sym ORDER BY ts) prev FROM #) WHERE sym = 'BTC' AND id > 0)";
            final String[] joins = {
                    // The right input, which the join hashes.
                    "SELECT o.qty, x.ts, x.sym, x.id, x.price, x.gone, x.late FROM orders o LEFT JOIN " + view + " x ON o.id = x.id ORDER BY o.ts, x.ts",
                    // The left input, which an INNER join hashes as the smaller one.
                    "SELECT b.qty, x.ts, x.sym, x.id, x.price, x.gone, x.late FROM " + view + " x JOIN big b ON b.id = x.id ORDER BY b.qty, x.ts",
                    // The left input, which the join streams.
                    "SELECT x.*, d.name FROM (SELECT * FROM # WHERE sym = 'BTC') x LEFT JOIN d ON d.id = x.id ORDER BY x.ts",
            };
            int tables = 0;
            for (String wal : new String[]{"WAL", "BYPASS WAL"}) {
                for (String partitions : new String[]{"native", "parquet"}) {
                    final String plain = createStorageTable("plain" + tables, null, wal, partitions);
                    // The reference's own rows of the second join: rows x = 1, 3, 7, 9 and 11 of the first and the third day
                    // are BTC's with an id, x % 5, above 0, at 1.5 * x but for row 7, and big's qty is 10 * id.
                    assertQuery(joins[1].replace("#", plain)).noLeakCheck().returns("""
                            qty\tts\tsym\tid\tprice\tgone\tlate
                            10\t2024-01-01T00:00:00.000000Z\tBTC\t1\t1.5\tnull\t
                            10\t2024-01-01T10:00:00.000000Z\tBTC\t1\t16.5\tnull\t
                            10\t2024-01-03T00:00:00.000000Z\tBTC\t1\t1.5\tnull\tlater1
                            10\t2024-01-03T10:00:00.000000Z\tBTC\t1\t16.5\tnull\tlater11
                            20\t2024-01-01T06:00:00.000000Z\tBTC\t2\tnull\tnull\t
                            20\t2024-01-03T06:00:00.000000Z\tBTC\t2\tnull\tnull\tlater7
                            30\t2024-01-01T02:00:00.000000Z\tBTC\t3\t4.5\tnull\t
                            30\t2024-01-03T02:00:00.000000Z\tBTC\t3\t4.5\tnull\tlater3
                            40\t2024-01-01T08:00:00.000000Z\tBTC\t4\t13.5\tnull\t
                            40\t2024-01-03T08:00:00.000000Z\tBTC\t4\t13.5\tnull\tlater9
                            """);
                    for (String index : new String[]{"POSTING", "POSTING DELTA", "POSTING EF"}) {
                        final String covered = createStorageTable("covered" + tables++, index, wal, partitions);
                        for (int jitMode : new int[]{SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_DISABLED}) {
                            sqlExecutionContext.setJitMode(jitMode);
                            for (boolean isParallelFilter : new boolean[]{true, false}) {
                                sqlExecutionContext.setParallelFilterEnabled(isParallelFilter);
                                for (String join : joins) {
                                    final String sql = join.replace("#", covered);
                                    assertQuery(sql).noLeakCheck().assertsPlanContaining("CoveringIndex on: sym with: ");
                                    assertOrdinaryPlan(sql, sqlExecutionContext);
                                    assertSqlCursors(join.replace("#", plain), sql);
                                }
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testStreamedLeftInput() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A projection over the covering scan, with no filter between the scan and the join.
            for (String joinType : new String[]{"JOIN", "LEFT JOIN"}) {
                assertSerial("SELECT x.id, x.price, d.name FROM (SELECT id, price FROM trades WHERE sym = 'BTC') x " + joinType + " d ON d.id = x.id").noRandomAccess().returns("""
                        id\tprice\tname
                        1\t100.5\tone
                        2\t200.5\ttwo
                        2\tnull\ttwo
                        """);
            }
            // An IN list, whose scan merges the rows of its keys in the order of the timestamps.
            assertSerial("SELECT x.id, x.price, d.name FROM (SELECT id, price FROM trades WHERE sym IN ('BTC', 'ETH')) x JOIN d ON d.id = x.id LIMIT 2").noRandomAccess().returns("""
                    id\tprice\tname
                    1\t100.5\tone
                    1\t7.5\tone
                    """);
        });
    }

    @Test
    public void testTableFrameInputsKeepTheOperator() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // The nodes that hide a covering scan, over a table without an index: the join reads the table's own frames
            // through them. The rows of plain are those of trades, and of lv those of plain that have a price.
            execute("CREATE TABLE plain AS (SELECT * FROM trades) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE flag AS (SELECT true b FROM long_sequence(1))");
            createLiveView();

            // A sort that the scan delivers.
            assertOperator("SELECT x.id, x.price, d.name FROM (SELECT * FROM plain ORDER BY ts) x JOIN d ON d.id = x.id ORDER BY x.ts").noRandomAccess().returns("""
                    id\tprice\tname
                    1\t100.5\tone
                    1\t7.5\tone
                    2\t200.5\ttwo
                    2\tnull\ttwo
                    """);
            // A WINDOW JOIN that pads its rows, on the left, and under a parallel filter on the right.
            final String padded = "(SELECT c.id, c.price, sum(q.qty) s FROM plain c WINDOW JOIN orders q ON 1 = 0 RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING)";
            assertOperator("SELECT x.id, x.price, x.s, d.name FROM " + padded + " x LEFT JOIN d ON d.id = x.id").noRandomAccess().returns("""
                    id\tprice\ts\tname
                    1\t100.5\tnull\tone
                    1\t7.5\tnull\tone
                    2\t200.5\tnull\ttwo
                    2\tnull\tnull\ttwo
                    """);
            assertOperator("SELECT o.id, x.price FROM orders o LEFT JOIN (SELECT * FROM " + padded + " WHERE coalesce(s, price) > 100) x ON o.id = x.id").noRandomAccess().returns("""
                    id\tprice
                    1\t100.5
                    2\t200.5
                    3\tnull
                    1\t100.5
                    """);
            // A filter whose value is a runtime constant, over the table and over a projection of it.
            for (String gated : new String[]{
                    "(SELECT * FROM plain WHERE (SELECT b FROM flag LIMIT 1)) x ON o.id = x.id",
                    "(SELECT * FROM (SELECT id kk, price, ts FROM plain) WHERE (SELECT b FROM flag LIMIT 1)) x ON o.id = x.kk",
            }) {
                assertOperator("SELECT o.id, x.price FROM orders o LEFT JOIN " + gated + " ORDER BY o.ts, x.ts").returns("""
                        id\tprice
                        1\t100.5
                        1\t7.5
                        2\t200.5
                        2\tnull
                        3\tnull
                        1\t100.5
                        1\t7.5
                        """);
            }
            // A guarded read of two intervals of the table. A NULL bound keeps the order that found no trade.
            final String guarded = "SELECT o.id, x.price FROM orders o LEFT JOIN (SELECT * FROM plain WHERE ts < '2024-01-02') x ON o.id = x.id WHERE x.ts >= :lo";
            final long lo = parseFloorPartialTimestamp("2024-01-01T00:00:15.000000Z");
            bindVariableService.clear();
            bindVariableService.setTimestamp("lo", lo);
            assertQuery(guarded).noLeakCheck().assertsPlanContaining("Conditional Filter");
            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(BindVarTuple.ok("a bound", "id\tprice\n2\t200.5\n", binds -> binds.setTimestamp("lo", lo)));
            cases.add(BindVarTuple.ok("a NULL bound", "id\tprice\n3\tnull\n", binds -> binds.setTimestamp("lo", Numbers.LONG_NULL)));
            assertOperator(guarded).noRandomAccess().assertBinds(cases);
            // A live view, as it is and under a filter.
            assertOperator("SELECT o.qty, lv.price FROM orders o LEFT JOIN lv ON o.id = lv.id ORDER BY o.ts, lv.ts").returns("""
                    qty\tprice
                    10\t100.5
                    10\t7.5
                    20\t200.5
                    30\tnull
                    150\t100.5
                    150\t7.5
                    """);
            assertOperator("SELECT o.qty, x.price FROM orders o LEFT JOIN (SELECT id, price FROM lv WHERE price > 100) x ON o.id = x.id").noRandomAccess().returns("""
                    qty\tprice
                    10\t100.5
                    20\t200.5
                    30\tnull
                    150\t100.5
                    """);
        });
    }

    @Test
    public void testWrappedLeftInput() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // A sort that the covering scan delivers.
            assertSerial("SELECT x.id, x.price, d.name FROM (SELECT * FROM trades WHERE sym = 'BTC' ORDER BY ts) x LEFT JOIN d ON d.id = x.id").noRandomAccess().returns("""
                    id\tprice\tname
                    1\t100.5\tone
                    2\t200.5\ttwo
                    2\tnull\ttwo
                    """);
            // A WINDOW JOIN that pads the rows of the covering scan.
            assertSerial("""
                    SELECT x.id, x.price, x.s, d.name FROM (
                        SELECT c.id, c.price, sum(q.qty) s
                        FROM trades c
                        WINDOW JOIN orders q ON 1 = 0 RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING
                        WHERE c.sym = 'BTC'
                    ) x JOIN d ON d.id = x.id""").noRandomAccess().returns("""
                    id\tprice\ts\tname
                    1\t100.5\tnull\tone
                    2\t200.5\tnull\ttwo
                    2\tnull\tnull\ttwo
                    """);
            // One that pads the rows of a table and never reads its right side, which would scan the index. The plan prints
            // no such side, so the same join over the whole table, which takes the operator, shows what the index changes.
            final String padded = """
                    SELECT x.id, x.qty, x.s, d.name FROM (
                        SELECT o.id, o.qty, sum(c.price) s
                        FROM orders o
                        WINDOW JOIN (SELECT * FROM trades#) c ON 1 = 0 RANGE BETWEEN 1 MINUTE PRECEDING AND 1 MINUTE FOLLOWING
                    ) x JOIN d ON d.id = x.id""";
            assertOperator(padded.replace("#", ""));
            final String paddedOverIndex = padded.replace("#", " WHERE sym = 'BTC'");
            assertOrdinaryPlan(paddedOverIndex, sqlExecutionContext);
            assertQuery(paddedOverIndex).noLeakCheck().noRandomAccess().returns("""
                    id\tqty\ts\tname
                    1\t10\tnull\tone
                    2\t20\tnull\ttwo
                    3\t30\tnull\tthree
                    1\t150\tnull\tone
                    """);
            // A guarded read, one of whose reads scans the index: a key that is not NULL drops the row of e that found no
            // trade, and a NULL key keeps that row alone.
            final String guarded = "SELECT /*+ force_use_covering */ c.id, c.price, d.name, e.z FROM trades c JOIN d ON d.id = c.id RIGHT JOIN e ON e.id = c.id WHERE c.sym = :s ORDER BY e.z, c.ts";
            bindVariableService.clear();
            bindVariableService.setStr("s", "BTC");
            assertQuery(guarded).noLeakCheck().assertsPlanContaining("Conditional Filter");
            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(BindVarTuple.ok("a symbol", """
                    id\tprice\tname\tz
                    1\t100.5\tone\t5
                    2\t200.5\ttwo\t6
                    2\tnull\ttwo\t6
                    """, binds -> binds.setStr("s", "BTC")));
            cases.add(BindVarTuple.ok("NULL", """
                    id\tprice\tname\tz
                    null\tnull\t\t7
                    """, binds -> binds.setStr("s", null)));
            assertSerial(guarded).assertBinds(cases);
        });
    }

    // 200,000 rows of four symbols, of which the scan of s1 and s2 reads 100,000, and a dimension of the ten values of k.
    private static void createInListTables() throws Exception {
        execute("CREATE TABLE c (s SYMBOL INDEX TYPE POSTING INCLUDE (k, v), k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
        execute("INSERT INTO c SELECT ('s' || (x % 4))::SYMBOL, (x % 10)::INT, x, timestamp_sequence('2024-01-01', 1_000_000) FROM long_sequence(200_000)");
        execute("CREATE TABLE d AS (SELECT (x - 1)::INT k, x * 100 w FROM long_sequence(10))");
    }

    // A live view over the rows of trades that have a price.
    private static void createLiveView() throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, id INT, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS SELECT ts, sym, id, price, sum(price) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) s FROM base");
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            execute("INSERT INTO base SELECT * FROM trades WHERE price IS NOT NULL");
            drainWalQueue();
            //noinspection StatementWithEmptyBody
            for (int i = 0; i < 64 && job.run(); i++) {
            }
            drainWalQueue();
        }
    }

    private static void createTables() throws Exception {
        execute("CREATE TABLE orders (ts TIMESTAMP, id INT, qty LONG) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO orders VALUES
                    ('2024-01-01T00:00:00.000000Z', 1, 10),
                    ('2024-01-01T00:01:00.000000Z', 2, 20),
                    ('2024-01-01T00:02:00.000000Z', 3, 30),
                    ('2024-01-02T00:00:00.000000Z', 1, 150)
                """);
        execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING INCLUDE (id, price), id INT, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("""
                INSERT INTO trades VALUES
                    ('2024-01-01T00:00:00.000000Z', 'BTC', 1, 100.5),
                    ('2024-01-01T00:00:10.000000Z', 'ETH', 1, 7.5),
                    ('2024-01-01T00:00:20.000000Z', 'BTC', 2, 200.5),
                    ('2024-01-02T00:00:00.000000Z', 'BTC', 2, NULL)
                """);
        drainWalQueue();
        execute("CREATE VIEW v AS (SELECT ts, sym, id, price, lag(price) OVER (PARTITION BY sym ORDER BY ts) prev FROM trades)");
        drainWalQueue();
        execute("CREATE TABLE big AS (SELECT x::INT id, x * 10 qty FROM long_sequence(40))");
        execute("CREATE TABLE d (id INT, name SYMBOL)");
        execute("INSERT INTO d VALUES (1, 'one'), (2, 'two'), (3, 'three')");
        execute("CREATE TABLE e (id INT, z INT)");
        execute("INSERT INTO e VALUES (1, 5), (2, 6), (9, 7)");
        execute("CREATE TABLE f (name STRING, price DOUBLE)");
        execute("INSERT INTO f VALUES ('x', 100.5), ('y', 200.5), ('z', 1.5)");
    }

    /**
     * Asserts that the operator runs the join and returns the rows of the ordinary plan. Returns the builder that
     * asserts those rows.
     */
    private QueryAssertion assertOperator(String sql) throws Exception {
        assertParallelHashJoin(sql, sqlExecutionContext);
        return assertQuery(sql).noLeakCheck();
    }

    /**
     * Asserts that the query, which reads a covering index, keeps the plan it has with the operator off. Returns the
     * builder that asserts its rows.
     */
    private QueryAssertion assertSerial(String sql) throws Exception {
        assertQuery(sql).noLeakCheck().assertsPlanContaining("CoveringIndex on: ");
        assertOrdinaryPlan(sql, sqlExecutionContext);
        return assertQuery(sql).noLeakCheck();
    }

    /**
     * Creates a table of three days and returns its name: twelve rows of BTC and ETH, before the table gains the column
     * late and, with an index type, its covering index; three rows of ETH alone; and twelve rows of both again. The
     * column gone holds no value. The first two days turn into Parquet partitions, or stay native.
     */
    private String createStorageTable(String name, @Nullable String indexType, String wal, String partitions) throws Exception {
        execute("CREATE TABLE " + name + " (ts TIMESTAMP, sym SYMBOL, id INT, price DOUBLE, gone DOUBLE) TIMESTAMP(ts) PARTITION BY DAY " + wal);
        final String columns = "CASE WHEN x % 2 = 0 THEN 'ETH' ELSE 'BTC' END, (x % 5)::INT, CASE WHEN x % 7 = 0 THEN NULL ELSE x * 1.5 END, NULL";
        execute("INSERT INTO " + name + " SELECT timestamp_sequence('2024-01-01', 3_600_000_000), " + columns + " FROM long_sequence(12)");
        execute("ALTER TABLE " + name + " ADD COLUMN late VARCHAR");
        if (indexType != null) {
            execute("ALTER TABLE " + name + " ALTER COLUMN sym ADD INDEX TYPE " + indexType + " INCLUDE (id, price, gone, late)");
        }
        execute("INSERT INTO " + name + " SELECT timestamp_sequence('2024-01-02', 3_600_000_000), 'ETH', x::INT, x * 1.5, NULL, 'late' || x FROM long_sequence(3)");
        execute("INSERT INTO " + name + " SELECT timestamp_sequence('2024-01-03', 3_600_000_000), " + columns + ", 'later' || x FROM long_sequence(12)");
        if (partitions.equals("parquet")) {
            execute("ALTER TABLE " + name + " CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
        }
        drainWalQueue();
        assertQuery("SELECT count() FROM table_partitions('" + name + "') WHERE isParquet").noLeakCheck().noRandomAccess().expectSize()
                .returns("count\n" + (partitions.equals("parquet") ? 2 : 0) + '\n');
        return name;
    }
}
