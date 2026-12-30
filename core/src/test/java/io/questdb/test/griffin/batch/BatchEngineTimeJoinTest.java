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


import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.read.FileReadPool;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NullIncludingSymbolTable;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.StageChain;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.columns.SymbolColumn;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.mp.continuation.TaskWaitRegistration;
import io.questdb.mp.continuation.TaskWalWait;
import io.questdb.std.Chars;
import io.questdb.std.Decimal256;
import io.questdb.std.FilesFacade;
import io.questdb.std.Hash;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import io.questdb.test.tools.TripAtCheckCircuitBreaker;
import org.junit.Assert;
import org.junit.Test;

import java.util.IdentityHashMap;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongUnaryOperator;
import java.util.function.UnaryOperator;


public class BatchEngineTimeJoinTest extends AbstractBatchEngineTest {
    @Test
    public void testAggregateKernelReadsConvertedTemporalCharAndNullInputs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE votes AS (SELECT x, x::INT i, x::TIMESTAMP ts FROM long_sequence(6000)) TIMESTAMP(ts)");
            final ReadProbe probe = new ReadProbe();
            final var factories = engine.getFunctionFactoryCache().getFactories();
            factories.put("count_reads", new ObjList<>(new FunctionFactoryDescriptor(probe)));
            final String[] calls = {"corr(count_reads(i)::DATE, x)", "corr(count_reads(i)::TIMESTAMP, x)",
                    "corr(CASE WHEN count_reads(i) % 2 = 0 THEN '3' ELSE '2' END, i % 2)",
                    "arg_max(CASE WHEN i % 2 = 0 THEN 'A' ELSE 'B' END, count_reads(i)::DATE)"};
            final String[] expected = {"1.0", "1.0", "-1.0", "A"};
            final boolean parallel = sqlExecutionContext.isParallelGroupByEnabled();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setParallelGroupByEnabled(false);
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    for (int q = 0; q < calls.length; q++) {
                        final String sql = "SELECT " + calls[q] + " v FROM votes";
                        try (RecordCursorFactory factory = select(sql)) {
                            for (int pass = 0; pass < 2; pass++) {
                                probe.reads.set(0);
                                TestUtils.assertEquals(sql, "v\n" + expected[q] + "\n", print(factory));
                                if (mode == QueryEngine.BATCH) {
                                    Assert.assertEquals(sql, 6000, probe.reads.get());
                                }
                            }
                        }
                    }
                    final String nulls = "SELECT bool_and(NULL) a, bool_or(NULL) o, sum(NULL) v, count(NULL) c, first(NULL) f, last(NULL) l FROM votes";
                    try (RecordCursorFactory factory = select(nulls)) {
                        for (int pass = 0; pass < 2; pass++) {
                            TestUtils.assertEquals(nulls, "a\to\tv\tc\tf\tl\nfalse\tfalse\tnull\t0\t\t\n", print(factory));
                        }
                    }
                    final String badChar = "corr(CASE WHEN i = 2500 THEN 'x' ELSE '1' END, x)";
                    final String early = "sum((CASE WHEN i = 2499 THEN 'v' ELSE '1' END)::INT)";
                    String sql = "SELECT " + badChar + ", " + early + " FROM votes";
                    assertFailsAtARow(mode, sql, "inconvertible value: v [CHAR -> INT]", "inconvertible value: x [CHAR -> DOUBLE]");
                    sql = sql.replace("2499", "2500");
                    TestUtils.assertContains(sql, failure(sql), "inconvertible value: x [CHAR -> DOUBLE]");
                }
            } finally {
                factories.remove("count_reads");
                sqlExecutionContext.setParallelGroupByEnabled(parallel);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateStoreWaitingWindowJoinReusesTheStateOfEachWindow() throws Exception {
        // a WINDOW JOIN whose aggregate argument can wait updates its windows through the resumable update, which
        // computes each window after the first in the value of the window before it, as the aggregates' own updater does
        // without a wait: string_agg() appends every window to one sink, where a sink for each of 100,000 windows would
        // take more memory than the query's limit
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO waiting VALUES (0)");
            drainWalQueue();
            execute("CREATE TABLE window_master AS (SELECT x::TIMESTAMP ts, x % 3 k FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE window_slave AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT m.ts, string_agg(CASE WHEN wait_wal_table('waiting') THEN s.v::VARCHAR END, ',') a FROM window_master m"
                    + " WINDOW JOIN window_slave s ON (k) RANGE BETWEEN 6 microsecond PRECEDING AND 6 microsecond FOLLOWING";
            // master row t joins the slave rows of its key from t - 6 to t + 6, a value every third row
            long expectedLength = 0;
            for (long t = 1; t <= 100_000; t++) {
                int values = 0;
                for (long v = t - 6; v <= t + 6; v += 3) {
                    if (v >= 1 && v <= 100_000) {
                        expectedLength += Long.toString(v).length();
                        values++;
                    }
                }
                expectedLength += values - 1;
            }
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            // the join takes 1.8 MB, most of it the rows of the slave in its slice and their texts. The windows of explicit
            // reads may take a quarter of the limit beside it, where mapped pages take nothing
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, isExplicitRead() ? (2L << 20) * 4 / 3 : 2L << 20);
            try (RecordCursorFactory factory = select(sql)) {
                for (int execution = 0; execution < 2; execution++) {
                    long rows = 0;
                    long length = 0;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final Record record = cursor.getRecord();
                        while (cursor.hasNext()) {
                            rows++;
                            length += record.getVarcharSize(1);
                        }
                    }
                    Assert.assertEquals(100_000, rows);
                    Assert.assertEquals(expectedLength, length);
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0L);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAsofAndHorizonOverWideRowsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m AS (
                        SELECT x::int id, rnd_symbol('a', 'b', NULL) k, rpad(x::VARCHAR, 400, 'm')::VARCHAR p,
                            ('2024-01-01'::timestamp + (x / 2) * 3_000_000)::timestamp ts
                        FROM long_sequence(6_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("""
                    CREATE TABLE s AS (
                        SELECT x::int id, rnd_symbol('b', 'a', NULL) k, rpad(x::VARCHAR, 300, 's')::VARCHAR q, ARRAY[x::DOUBLE] a,
                            ('2023-12-31T23:50'::timestamp + (x / 3) * 2_000_000)::timestamp ts
                        FROM long_sequence(8_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            // one driver sweeps the rows of a sub-query, whose latest ones it copies, and reads those of a table in place
            final String right = "(SELECT * FROM s LIMIT 8_000) s";
            final String[] sweeps = {
                    "SELECT m.id, s.id, m.p, s.q, s.a FROM m ASOF JOIN " + right,
                    "SELECT m.id, s.id, m.p, s.q, s.a FROM m ASOF JOIN " + right + " ON (k)",
                    "SELECT m.id, s.id, s.q FROM m LT JOIN " + right + " ON (k)",
                    "SELECT m.id, s.id, s.q, s.a FROM m ASOF JOIN " + right + " ON (k) TOLERANCE 5s",
                    "SELECT m.id, s.id, s.q FROM m ASOF JOIN (SELECT * FROM s WHERE id % 3 = 0 AND q IS NOT NULL LIMIT 7_000) s ON (k)",
                    "SELECT m.id, s.id, m.p, s.q, s.a FROM (SELECT id, (k::STRING)::SYMBOL k, p, ts FROM m) m ASOF JOIN " + right + " ON (k)",
                    // a computed column over a non-table sub-query sweeps
                    "SELECT m.id, s.id, s.q FROM m ASOF JOIN (SELECT id, k, q || '' q, ts FROM s LIMIT 8_000) s ON (k) TOLERANCE 5s",
                    "SELECT m.id, s.id, s.q FROM m ASOF JOIN (SELECT id, k, q || '' q, ts FROM s LIMIT 8_000) s"
            };
            final String[] lookups = {
                    "SELECT m.id, s.id, s.q, s.a FROM m ASOF JOIN s ON (k)",
                    "SELECT m.id, s.id, s.q, s.a FROM m ASOF JOIN s ON (k) WHERE s.id % 2 = 0",
                    // a deterministic non-fallible computed projection over a table scan uses Frame Lookup
                    "SELECT m.id, s.id, s.q FROM m ASOF JOIN (SELECT id, k, q || '' q, ts FROM s) s ON (k) TOLERANCE 5s",
                    "SELECT m.id, s.id, s.q FROM m ASOF JOIN (SELECT id, k, q || '' q, ts FROM s) s"
            };
            final String[] horizons = {
                    "SELECT m.id, h.offset, s.id, s.q, s.a FROM m HORIZON JOIN s ON (k) LIST (-2s, 0s, 3s) AS h",
                    "SELECT m.id, h.offset, s.q FROM m HORIZON JOIN s RANGE FROM -4s TO 4s STEP 2s AS h"
            };
            assertSweeps(sweeps);
            assertSerialHorizon(horizons);
            for (int pass = 0; pass < 2; pass++) {
                for (String[] queries : new String[][]{sweeps, lookups, horizons}) {
                    for (String sql : queries) {
                        assertJoinMatchesLegacy(sql);
                    }
                }
                if (pass == 0) {
                    execute("ALTER TABLE m CONVERT PARTITION TO PARQUET LIST '2024-01-01T00', '2024-01-01T02'");
                    execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '2023-12-31T23', '2024-01-01T01'");
                }
            }
        });
    }

    @Test
    public void testAsofAndLtDeliverRowsBeforeSlaveProjectionError() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x, (x != 7)::INT k, (x * 10)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x, (x != 7)::INT k, (x * 10 - 1)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            final String first = "1\t1\n2\t2\n3\t3\n4\t4\n5\t5\n6\t6\n";
            final String failure = "error: inconvertible value: 1000 [LONG -> DECIMAL(2,0)]\n";
            final StringSink rows = new StringSink();
            for (String join : new String[]{"ASOF", "LT"}) {
                final String projected = "(SELECT k, ts, (CASE WHEN x = 7 THEN 1000 ELSE x END)::DECIMAL(2,0) v FROM s)";
                final String from = "SELECT m.x, s.v FROM m " + join + " JOIN " + projected + " s";
                final String limited = "SELECT m.x, s.v FROM m " + join + " JOIN (SELECT * FROM " + projected + " LIMIT 10) s ON (k)";
                final String unmatched = "SELECT m.x, s.v FROM (SELECT * FROM m WHERE k = 1) m " + join + " JOIN " + projected + " s ON (k)";
                for (QueryEngine engine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(engine);
                    try {
                        for (String[] query : new String[][]{
                                {from + " LIMIT 1", "1\t1\n"},
                                {from + " LIMIT 6", first},
                                {from, first + failure},
                                {limited, first + failure},
                                {unmatched, first + "8\t8\n9\t9\n10\t10\n"}
                        }) {
                            try (RecordCursorFactory factory = select(query[0])) {
                                for (int execution = 0; execution < 2; execution++) {
                                    printRowsBeforeError(factory, rows);
                                    TestUtils.assertEquals(query[0], query[1], rows);
                                }
                            }
                        }
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testAsofFrameLookupStopsAtTolerance() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE r AS (SELECT x v, (CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END)::SYMBOL k, (x * 1_000)::TIMESTAMP ts "
                    + "FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE l (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO l VALUES (1, 'b', 100_000_500::TIMESTAMP), (2, 'c', 100_000_500::TIMESTAMP)");
            // no right row passes the filter, and the search from the left rows evaluates the rows of their second of
            // tolerance, 99.001s to 100s, once each, or those that have a key of theirs, and stops at the row of 99s
            final TestLatchedCounterFunctionFactory.Callback rejectAll = new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean canReadAhead() {
                    return true;
                }

                @Override
                public boolean onGet(Record rec, int count) {
                    return false;
                }
            };
            TestLatchedCounterFunctionFactory.reset(rejectAll);
            try {
                for (String join : new String[]{"ASOF", "LT"}) {
                    for (String key : new String[]{"", " ON (k)"}) {
                        final String sql = "SELECT l.id, r.v FROM l " + join + " JOIN (r WHERE test_latched_counter()) r" + key + " TOLERANCE 1s";
                        assertJoinMatchesLegacy(sql);
                        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(sql)) {
                            TestUtils.assertContains(explain(sql), "Frame Lookup");
                            TestLatchedCounterFunctionFactory.reset(rejectAll);
                            assertFactory("id\tv\n1\tnull\n2\tnull\n", factory);
                            Assert.assertEquals(sql, key.isEmpty() ? 1_000 : 500, TestLatchedCounterFunctionFactory.getCount());
                        } finally {
                            sqlExecutionContext.setQueryEngine(previousEngine);
                        }
                    }
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testAsofJoinBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createAsofTables();
            for (String join : new String[]{"ASOF", "LT"}) {
                assertBindingsMatchLegacy("SELECT l.id, r.id FROM l " + join + " JOIN r ON (k) WHERE l.id % $1 = 0 AND r.v > $2::double / 10",
                        new long[][]{{3, 2}, {1, 0}, {7, 9}, {2, 11}});
                assertBindingsMatchLegacy("SELECT l.id, r.id FROM (SELECT * FROM l WHERE id > $1) l " + join + " JOIN (SELECT * FROM r WHERE id % $2 = 0) r ON (k)",
                        new long[][]{{0, 1}, {1_500, 7}, {2_000, 3}, {10, 100_000}});
            }
            // a TOLERANCE is a constant on either engine
            assertBatchFailsLikeLegacy("SELECT l.id, r.id FROM l ASOF JOIN r ON (k) TOLERANCE $1", "TOLERANCE");
            // a reused factory reads the rows added since the last execution
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT count() c, count(r.id) m FROM l ASOF JOIN r ON (k) TOLERANCE 1m")) {
                final String before = print(factory);
                execute("INSERT INTO r SELECT 7_000 + x, 'zz', 'zz', 'zz', 1.0, 'zz', '2024-01-01T02:00:00'::timestamp + x FROM long_sequence(3)");
                execute("INSERT INTO l SELECT 3_000 + x, 'zz', NULL, 'zz', 'zz', '2024-01-01T02:00:01'::timestamp + x FROM long_sequence(5)");
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                final StringSink expected = new StringSink();
                printSql("SELECT count() c, count(r.id) m FROM l ASOF JOIN r ON (k) TOLERANCE 1m", expected);
                Assert.assertNotEquals(before, expected.toString());
                assertFactory(expected, factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAsofJoinCancellation() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (String sql : new String[]{
                        "SELECT a.a_long, b.a_int, b.a_varchar FROM all_types a ASOF JOIN all_types b ON (a_symbol)",
                        "SELECT a.a_long, b.a_int FROM all_types a LT JOIN all_types b",
                        "SELECT a.a_long, b.a_int FROM all_types a HORIZON JOIN all_types b ON (a_symbol) LIST (-1s, 1s) AS h",
                        "SELECT /*+ markout_horizon(a o) */ a.a_long, a.ts + o.x FROM all_types a CROSS JOIN long_sequence(7) o ORDER BY a.ts + o.x",
                        "SELECT a.a_long, b.a_int FROM all_types a SPLICE JOIN all_types b ON (a_symbol)"
                }) {
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            breaker.cancel();
                            cursor.hasNext();
                            Assert.fail("expected cancellation before the first row");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                        }
                        breaker.reset();
                        long rowCount = 0;
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            breaker.cancel();
                            while (cursor.hasNext()) {
                                rowCount++;
                            }
                            Assert.fail("expected cancellation after the first batch");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                            Assert.assertTrue(rowCount < BATCH_ROW_COUNT);
                        }
                        breaker.reset();
                        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                        try (SqlCompiler compiler = engine.getSqlCompiler()) {
                            Assert.assertEquals(count(compiler, sqlExecutionContext, sql), count(factory, sqlExecutionContext));
                        }
                    }
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAsofJoinColumnAddedAfterDataAndParquet() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l AS (SELECT x::int id, rnd_symbol('a', 'b', NULL) k, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(72)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r AS (SELECT x::int id, rnd_symbol('b', 'a', 'c') k, timestamp_sequence('2024-01-01T00:30', 5_400_000_000) ts FROM long_sequence(48)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE l ADD COLUMN s SYMBOL");
            execute("ALTER TABLE r ADD COLUMN s SYMBOL");
            execute("ALTER TABLE r ADD COLUMN v VARCHAR");
            execute("ALTER TABLE r ADD COLUMN d DOUBLE");
            execute("INSERT INTO l SELECT 100 + x::int, rnd_symbol('a', 'b'), '2024-01-04'::timestamp + x * 600_000_000, rnd_symbol('x', 'y', NULL) FROM long_sequence(30)");
            execute("INSERT INTO r SELECT 100 + x::int, rnd_symbol('a', 'b'), '2024-01-04'::timestamp + x * 900_000_000, rnd_symbol('y', 'x', NULL), rnd_varchar('p', NULL), rnd_double() FROM long_sequence(20)");
            final String[] queries = {
                    "SELECT l.id, r.id, r.v, r.d, l.ts FROM l ASOF JOIN r ON (k)",
                    "SELECT l.id, r.id, r.v, r.d, l.ts FROM l LT JOIN r ON (k)",
                    // the key columns hold NULL in the partitions before the column was added
                    "SELECT l.id, r.id, r.v, l.ts FROM l ASOF JOIN r ON (s)",
                    "SELECT l.id, r.id, r.v, l.ts FROM l LT JOIN r ON (s) TOLERANCE 2h",
                    "SELECT l.id, r.id, r.d FROM l ASOF JOIN r ON (k, s)",
                    "SELECT l.id, r.id, r.v FROM l ASOF JOIN r"
            };
            for (String sql : queries) {
                assertJoinMatchesLegacy(sql);
            }
            execute("ALTER TABLE l CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            execute("ALTER TABLE r CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02', '2024-01-03'");
            assertParquetPartitions("l", 2);
            assertParquetPartitions("r", 3);
            for (String sql : queries) {
                assertJoinMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testAsofJoinConformanceCases() throws Exception {
        assertMemoryLeak(() -> {
            // ASOF-BOUNDARY-01, ASOF-TOLERANCE-01 and ASOF-NULL-01 of the design, with timestamps in microseconds
            execute("CREATE TABLE r (k SYMBOL, ts TIMESTAMP, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE l (k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO r VALUES ('A', 1::timestamp, 'x'), ('B', 2::timestamp, 'b'), ('A', 3::timestamp, 'y'), ('A', 3::timestamp, 'z')");
            execute("INSERT INTO l VALUES ('B', 1::timestamp), ('A', 3::timestamp), ('A', 4::timestamp)");
            assertBatch("SELECT l.k, l.ts, r.v FROM l ASOF JOIN r ON (k)", """
                    k\tts\tv
                    B\t1970-01-01T00:00:00.000001Z\t
                    A\t1970-01-01T00:00:00.000003Z\tz
                    A\t1970-01-01T00:00:00.000004Z\tz
                    """, "ts");
            assertBatch("SELECT l.k, l.ts, r.v FROM l LT JOIN r ON (k)", """
                    k\tts\tv
                    B\t1970-01-01T00:00:00.000001Z\t
                    A\t1970-01-01T00:00:00.000003Z\tx
                    A\t1970-01-01T00:00:00.000004Z\tz
                    """, "ts");
            execute("CREATE TABLE r2 (k SYMBOL, ts TIMESTAMP, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE l2 (k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO r2 VALUES ('A', 1::timestamp, 'x'), ('A', 3::timestamp, 'z'), (NULL, 1::timestamp, 'n')");
            execute("INSERT INTO l2 VALUES (NULL, 1::timestamp), ('A', 4::timestamp), ('A', 5::timestamp)");
            assertBatch("SELECT l2.k, l2.ts, r2.v FROM l2 ASOF JOIN r2 ON (k) TOLERANCE 1U", """
                    k\tts\tv
                    \t1970-01-01T00:00:00.000001Z\tn
                    A\t1970-01-01T00:00:00.000004Z\tz
                    A\t1970-01-01T00:00:00.000005Z\t
                    """, "ts");
            assertBatch("SELECT l2.k, l2.ts, r2.v FROM l2 LT JOIN r2 ON (k)", """
                    k\tts\tv
                    \t1970-01-01T00:00:00.000001Z\t
                    A\t1970-01-01T00:00:00.000004Z\tz
                    A\t1970-01-01T00:00:00.000005Z\tz
                    """, "ts");
        });
    }

    @Test
    public void testAsofJoinEmptyAndSingleRowInputs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] queries = {
                    "SELECT l.id, r.v, l.ts FROM l ASOF JOIN r ON (k)",
                    "SELECT l.id, r.v, l.ts FROM l LT JOIN r ON (k)",
                    "SELECT l.id, r.v, l.ts FROM l ASOF JOIN r",
                    "SELECT l.id, r.v, l.ts FROM l LT JOIN r TOLERANCE 1d"
            };
            for (String sql : queries) {
                assertBatch(sql, "id\tv\tts\n", "ts");
            }
            execute("INSERT INTO r VALUES (5, 'a', '2024-01-02')");
            for (String sql : queries) {
                assertBatch(sql, "id\tv\tts\n", "ts");
            }
            execute("INSERT INTO l VALUES (1, 'a', '2024-01-02')");
            assertBatch(queries[0], "id\tv\tts\n1\t5\t2024-01-02T00:00:00.000000Z\n", "ts");
            assertBatch(queries[1], "id\tv\tts\n1\tnull\t2024-01-02T00:00:00.000000Z\n", "ts");
            assertBatch(queries[2], "id\tv\tts\n1\t5\t2024-01-02T00:00:00.000000Z\n", "ts");
            assertBatch(queries[3], "id\tv\tts\n1\tnull\t2024-01-02T00:00:00.000000Z\n", "ts");
            execute("TRUNCATE TABLE r");
            for (String sql : queries) {
                assertBatch(sql, "id\tv\tts\n1\tnull\t2024-01-02T00:00:00.000000Z\n", "ts");
            }
            // the slave starts after the master ends, or ends before it starts
            execute("INSERT INTO r VALUES (6, 'a', '2024-01-03')");
            for (String sql : queries) {
                assertBatch(sql, "id\tv\tts\n1\tnull\t2024-01-02T00:00:00.000000Z\n", "ts");
            }
            execute("INSERT INTO l VALUES (2, 'a', '2024-01-04'), (3, 'b', '2024-01-05')");
            for (String sql : queries) {
                assertJoinMatchesLegacy(sql);
            }
            assertBatch(queries[0], """
                    id\tv\tts
                    1\tnull\t2024-01-02T00:00:00.000000Z
                    2\t6\t2024-01-04T00:00:00.000000Z
                    3\tnull\t2024-01-05T00:00:00.000000Z
                    """, "ts");
            assertBatch(queries[3], """
                    id\tv\tts
                    1\tnull\t2024-01-02T00:00:00.000000Z
                    2\t6\t2024-01-04T00:00:00.000000Z
                    3\tnull\t2024-01-05T00:00:00.000000Z
                    """, "ts");
        });
    }

    @Test
    public void testAsofJoinExplain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, k SYMBOL, k2 SYMBOL, j INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE n (w INT, k SYMBOL, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE w (c INT, j INT)");
            final String plan = """
                    ---------------------------------------------------
                    | Id | Operation                | Table | Workers |
                    ---------------------------------------------------
                    |  0 | Projection               |       |       1 |
                    |* 1 | └─Asof Join Frame Lookup |       |       1 |
                    |  2 |   ├─Table Scan           | t     |       1 |
                    |  3 |   └─Table Scan           | u     |       1 |
                    ---------------------------------------------------
                    
                      0 - columns: [t.id, u.v]
                      1 - condition: t.k = u.k
                          tolerance: 10s
                    """;
            assertExplain("SELECT t.id, u.v FROM t ASOF JOIN u ON (k) TOLERANCE 10s", plan, 3);
            // a hint that names a legacy search changes nothing
            for (String hint : new String[]{"asof_dense", "asof_index", "asof_linear", "asof_memoized", "asof_memoized_driveby"}) {
                assertExplain("SELECT /*+ " + hint + "(t u) */ t.id, u.v FROM t ASOF JOIN u ON (k) TOLERANCE 10s", plan, 3);
            }
            assertExplain("SELECT t.id, u.v FROM t LT JOIN u", """
                    -------------------------------------------------
                    | Id | Operation              | Table | Workers |
                    -------------------------------------------------
                    |  0 | Projection             |       |       1 |
                    |  1 | └─Lt Join Frame Lookup |       |       1 |
                    |  2 |   ├─Table Scan         | t     |       1 |
                    |  3 |   └─Table Scan         | u     |       1 |
                    -------------------------------------------------
                    
                      0 - columns: [t.id, u.v]
                    """, 3);
            // the TOLERANCE is in the units of the more precise timestamp
            assertExplain("SELECT t.id, n.w FROM t ASOF JOIN n TOLERANCE 1500n", """
                    ---------------------------------------------------
                    | Id | Operation                | Table | Workers |
                    ---------------------------------------------------
                    |  0 | Projection               |       |       1 |
                    |* 1 | └─Asof Join Frame Lookup |       |       1 |
                    |  2 |   ├─Table Scan           | t     |       1 |
                    |  3 |   └─Table Scan           | n     |       1 |
                    ---------------------------------------------------
                    
                      0 - columns: [t.id, n.w]
                      1 - tolerance: 1500n
                    """, 3);
            assertExplain("SELECT t.id, u.v FROM t LT JOIN u ON t.k = u.k AND t.k2 = u.k TOLERANCE 90m", """
                    -------------------------------------------------
                    | Id | Operation              | Table | Workers |
                    -------------------------------------------------
                    |  0 | Projection             |       |       1 |
                    |* 1 | └─Lt Join Frame Lookup |       |       1 |
                    |  2 |   ├─Table Scan         | t     |       1 |
                    |  3 |   └─Table Scan         | u     |       1 |
                    -------------------------------------------------
                    
                      0 - columns: [t.id, u.v]
                      1 - condition: t.k = u.k AND t.k2 = u.k
                          tolerance: 90m
                    """, 3);
            assertExplain("SELECT t.id, u.v, w.c FROM t JOIN w ON t.j = w.j ASOF JOIN u ON (k) TOLERANCE 1500T WHERE u.v > t.id", """
                    -----------------------------------------------------
                    | Id | Operation                  | Table | Workers |
                    -----------------------------------------------------
                    |  0 | Projection                 |       |       1 |
                    |* 1 | └─Filter                   |       |       1 |
                    |* 2 |   └─Asof Join Frame Lookup |       |       1 |
                    |* 3 |     ├─Hash Join            |       |       1 |
                    |  4 |     │ ├─Table Scan         | t     |       1 |
                    |  5 |     │ └─Hash Build         |       |       1 |
                    |  6 |     │   └─Table Scan       | w     |       1 |
                    |  7 |     └─Table Scan           | u     |       1 |
                    -----------------------------------------------------
                    
                      0 - columns: [t.id, u.v, w.c]
                      1 - filter: u.v > t.id
                      2 - condition: t.k = u.k
                          tolerance: 1500T
                      3 - condition: t.j = w.j
                    """, 7);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final StringSink sweep = new StringSink();
                TestUtils.printSql(compiler, sqlExecutionContext, "explain select t.id, s.v from t asof join "
                        + "(select ts, k, max(v) v from u sample by 1s) s on (k)", sweep);
                TestUtils.assertContains(sweep, "Asof Join Sweep");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAsofJoinKeysOfEveryTypeMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(300, "HOUR");
            execute("""
                    CREATE TABLE b AS (
                        SELECT *, a_symbol::string s_str, a_symbol::varchar s_vc, a_string::varchar str_vc
                        FROM all_types WHERE a_int % 3 = 0
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            for (String column : SORT_KEY_COLUMNS) {
                assertJoinMatchesLegacy("SELECT a.ts, b.ts, b.a_long FROM all_types a ASOF JOIN b ON a." + column + " = b." + column);
                assertJoinMatchesLegacy("SELECT a.ts, b.ts, b." + column + " FROM all_types a LT JOIN b ON a." + column + " = b." + column);
            }
            final String[][] mixed = {
                    {"a_symbol", "s_str"}, {"a_symbol", "s_vc"}, {"a_string", "str_vc"}, {"a_varchar", "str_vc"}, {"a_string", "s_str"}
            };
            for (String[] pair : mixed) {
                assertJoinMatchesLegacy("SELECT a.ts, b.ts, b.a_long FROM all_types a ASOF JOIN b ON a." + pair[0] + " = b." + pair[1]);
                assertJoinMatchesLegacy("SELECT b.ts, a.ts, a.a_long FROM b LT JOIN all_types a ON a." + pair[0] + " = b." + pair[1]);
            }
            assertJoinMatchesLegacy("SELECT a.ts, b.ts FROM all_types a ASOF JOIN b ON a.a_int = b.a_int AND a.a_symbol = b.s_vc AND a.a_long256 = b.a_long256");
            assertJoinMatchesLegacy("SELECT a.ts, b.ts FROM all_types a LT JOIN b ON a.a_decimal256 = b.a_decimal256 AND a.a_uuid = b.a_uuid");
            // designated timestamps of different precision compare in nanoseconds, and the TOLERANCE is in nanoseconds
            execute("CREATE TABLE n AS (SELECT a_symbol, a_long, ts::timestamp_ns + 3_000 ts FROM all_types WHERE a_int % 2 = 0) TIMESTAMP(ts) PARTITION BY HOUR");
            for (String sql : new String[]{
                    "SELECT a.ts, n.ts, n.a_long FROM all_types a ASOF JOIN n ON (a_symbol)",
                    "SELECT a.ts, n.ts, n.a_long FROM all_types a LT JOIN n ON (a_symbol) TOLERANCE 20s",
                    "SELECT n.ts, a.ts, a.a_long FROM n ASOF JOIN all_types a ON (a_symbol) TOLERANCE 5000n",
                    "SELECT n.ts, a.ts, a.a_long FROM n LT JOIN all_types a",
                    "SELECT n.ts, a.ts, a.a_long FROM n ASOF JOIN all_types a TOLERANCE 2U"
            }) {
                assertJoinMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testAsofJoinLargeInputsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            // more rows than a morsel, and more keys than the copies hold before a compaction
            execute("""
                    CREATE TABLE l AS (
                        SELECT x id, (x % 5_000)::int k, (x % 3)::int k3, timestamp_sequence('2024-01-01', 700_000) ts FROM long_sequence(135_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("""
                    CREATE TABLE r AS (
                        SELECT x id, ((x * 7) % 5_000)::int k, rnd_varchar(1, 20, 1) s, ('2023-12-31T23:00'::timestamp + (x / 4) * 1_900_000)::timestamp ts
                        FROM long_sequence(240_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            // a dense slave with few keys: copies are due for compaction while the output maps rows
            execute("""
                    CREATE TABLE d AS (
                        SELECT x id, (x % 3)::int k, timestamp_sequence('2024-01-01', 2_000) ts FROM long_sequence(400_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            final String[] queries = {
                    "SELECT l.id, r.id, r.s FROM l ASOF JOIN r ON (k)",
                    "SELECT l.id, r.id, r.s FROM l LT JOIN r ON (k) TOLERANCE 30m",
                    "SELECT l.id, r.id FROM l ASOF JOIN r",
                    "SELECT l.id, r.id FROM l LT JOIN r TOLERANCE 1s",
                    "SELECT l.id, d.id FROM l ASOF JOIN d ON l.k3 = d.k",
                    "SELECT l.id, d.id FROM l LT JOIN d",
                    "SELECT count() c, count(r.id) m, sum(r.id) s FROM l ASOF JOIN r ON (k)"
            };
            for (String sql : queries) {
                // legacy searches the frames of r for each key, for seconds, so it runs once for both sizes of the frames
                final StringSink expected = new StringSink();
                printSql(sql, expected);
                final String timestamp = legacyTimestamp(sql);
                assertBatch(sql, expected.toString(), timestamp, false);
                sqlExecutionContext.changePageFrameSizes(100, 1_000);
                try {
                    assertBatch(sql, expected.toString(), timestamp, false);
                } finally {
                    sqlExecutionContext.restoreToDefaultPageFrameSizes();
                }
            }
        });
    }

    @Test
    public void testAsofJoinMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAsofTables();
            for (String join : new String[]{"ASOF", "LT"}) {
                for (String sql : new String[]{
                        // the same text has different keys in the two dictionaries
                        "SELECT l.id, l.ts, r.id, r.v, r.s FROM l #J r ON (k)",
                        "SELECT l.id, r.id, r.s FROM l #J r ON (vk)",
                        "SELECT l.id, r.id, r.s FROM l #J r ON (sk)",
                        "SELECT l.id, r.id FROM l #J r ON l.k = r.vk",
                        "SELECT l.id, r.id FROM l #J r ON l.sk = r.k",
                        "SELECT l.id, r.id FROM l #J r ON (k, vk)",
                        // one slave column for two master columns: a master row whose two columns differ has no match
                        "SELECT l.id, l.k, l.k2, r.id FROM l #J r ON l.k = r.k AND l.k2 = r.k",
                        "SELECT l.id, r.id, r.ts FROM l #J r",
                        // a key on both designated timestamps adds nothing
                        "SELECT l.id, r.id, r.ts FROM l #J r ON l.ts = r.ts",
                        "SELECT l.id, r.id FROM l #J r ON (k) TOLERANCE 10s",
                        "SELECT l.id, r.id FROM l #J r TOLERANCE 3s",
                        // filters on the master, on the slave, which selects among the candidates, and on the join
                        "SELECT l.id, r.id FROM l #J r ON (k) WHERE l.id % 3 = 0",
                        "SELECT l.id, r.id, r.v FROM l #J r ON (k) WHERE r.v > 0.5",
                        "SELECT l.id, r.id, r.v FROM l #J (SELECT * FROM r WHERE v > 0.5) r ON (k)",
                        "SELECT l.id, r.id FROM l #J r ON (k) WHERE r.id IS NULL OR l.id + r.id > 3_000",
                        // a hint that names a legacy search changes nothing
                        "SELECT /*+ asof_dense(l r) */ l.id, r.id FROM l #J r ON (k)",
                        "SELECT /*+ asof_linear(l r) */ l.id, r.id FROM l #J r ON (k) TOLERANCE 10s",
                        "SELECT /*+ asof_memoized(l r) */ l.id, r.id FROM l #J r ON (k)",
                        "SELECT /*+ asof_memoized_driveby(l r) */ l.id, r.id FROM l #J r ON (k)",
                        // a self-join compares the keys of one dictionary
                        "SELECT a.id, b.id FROM l a #J l b ON (k)",
                        "SELECT a.id, b.id, b.k FROM l a #J (SELECT * FROM l WHERE id % 5 = 0) b ON (k)"
                }) {
                    assertJoinMatchesLegacy(sql.replace("#J", join + " JOIN"));
                }
            }
            // a filter over the join that fails to compile fails on either engine, after both inputs are generated
            for (String join : new String[]{"ASOF", "LT", "SPLICE"}) {
                final String sql = "SELECT l.id FROM l " + join + " JOIN r ON (k) WHERE r.s ~ '[' OR l.id > 0";
                assertBatchFailsLikeLegacy(sql, "[" + sql.indexOf("[") + "] Unclosed character class");
            }
        });
    }

    @Test
    public void testAsofJoinNullTimestampsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l AS (SELECT x id, rnd_symbol('a', 'b') k, timestamp_sequence(0, 1_000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            final String nullFirst = "(SELECT * FROM (SELECT x id, CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END::varchar k, CASE WHEN x = 1 THEN NULL ELSE (x * 1_000)::timestamp END ts FROM long_sequence(5)) TIMESTAMP(ts))";
            for (String sql : new String[]{
                    "SELECT l.id, r.id FROM l ASOF JOIN " + nullFirst + " r ON (k)",
                    "SELECT l.id, r.id FROM l LT JOIN " + nullFirst + " r",
                    "SELECT l.id, r.id FROM l ASOF JOIN " + nullFirst + " r TOLERANCE 1s"
            }) {
                assertBatchFailsLikeLegacy(sql, "designated timestamp column cannot be NULL");
            }
            // master rows with a NULL timestamp lead and match nothing
            final String nullMaster = "(SELECT * FROM (SELECT x id, CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END::varchar k, CASE WHEN x <= 2 THEN NULL ELSE (x * 1_500)::timestamp END ts FROM long_sequence(6)) TIMESTAMP(ts))";
            for (String sql : new String[]{
                    "SELECT m.id, l.id FROM " + nullMaster + " m ASOF JOIN l ON (k)",
                    "SELECT m.id, l.id FROM " + nullMaster + " m LT JOIN l TOLERANCE 1s",
                    "SELECT m.id, l.id FROM " + nullMaster + " m ASOF JOIN l TOLERANCE 1s"
            }) {
                assertJoinMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testAsofJoinOfADerivedInputDistributesGroupedSum() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table l as (select (x%31)::int k, x::timestamp ts from long_sequence(26000)) timestamp(ts)", context);
            engine.execute("create table r as (select (x%31)::int k, x v, x::timestamp ts from long_sequence(1000)) timestamp(ts)", context);
            for (boolean union : new boolean[]{true, false}) {
                final String right = union
                        ? "select * from (r union all r) order by ts"
                        : "select k, max(v) v, min(ts) ts from r group by k order by ts";
                final String sql = "select k, sum(v * 2) from (select l.k k, r.v v from l asof join ((" + right + ") timestamp(ts)) r on (k)) group by k";
                final long[] expected = new long[31];
                for (int row = 1; row <= 26000; row++) {
                    final int key = row % expected.length;
                    final int latest = union ? Math.min(row, 1000) : 1000;
                    expected[key] += 2L * (latest - Math.floorMod(latest - key, expected.length));
                }
                context.setQueryEngine(QueryEngine.BATCH);
                sink.clear();
                TestUtils.printSql(compiler, context, "explain " + sql, sink);
                final String plan = sink.toString();
                Assert.assertTrue(plan, plan.lines().anyMatch(line -> line.contains("Asof Join ") && line.endsWith("4 |")));
                Assert.assertTrue(plan, plan.lines().anyMatch(line -> line.contains("Partial Group By") && line.endsWith("4 |")));
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.BATCH, QueryEngine.LEGACY}) {
                    context.setQueryEngine(mode);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(context)) {
                        final boolean[] seen = new boolean[expected.length];
                        final Record record = cursor.getRecord();
                        int groups = 0;
                        while (cursor.hasNext()) {
                            final int key = record.getInt(0);
                            Assert.assertFalse(seen[key]);
                            seen[key] = true;
                            Assert.assertEquals(expected[key], record.getLong(1));
                            groups++;
                        }
                        Assert.assertEquals(expected.length, groups);
                    }
                }
            }
        });
    }

    @Test
    public void testAsofJoinOfSubqueriesUnionsAndFunctions() throws Exception {
        assertMemoryLeak(() -> {
            createAsofTables();
            execute("CREATE TABLE u AS (SELECT CASE x WHEN 1 THEN 'a' WHEN 2 THEN 'b' WHEN 3 THEN 'c' ELSE 'e' END::symbol k, x * 7 w FROM long_sequence(4))");
            execute("CREATE TABLE r2 AS (SELECT x id, rnd_symbol('a', 'b') k, rnd_double() v, timestamp_sequence('2024-01-01T00:50', 3_000_000) ts FROM long_sequence(900)) TIMESTAMP(ts) PARTITION BY HOUR");
            for (String join : new String[]{"ASOF", "LT"}) {
                for (String sql : new String[]{
                        // a slave that is an aggregation, a union, or a table function
                        "SELECT l.id, r.v FROM l #J (SELECT ts, k, max(v) v FROM r SAMPLE BY 1m) r ON (k)",
                        "SELECT l.id, r.v FROM l #J (SELECT ts, max(v) v FROM r SAMPLE BY 1m) r TOLERANCE 30s",
                        "SELECT l.id, w.v FROM l #J (SELECT ts, k, v FROM r WHERE id % 2 = 0 UNION ALL SELECT ts, k, v FROM r2 ORDER BY ts) w ON (k)",
                        "SELECT l.id, g.x FROM l #J (SELECT * FROM (SELECT x, '2024-01-01'::timestamp + x * 13_000_000 ts FROM long_sequence(500)) TIMESTAMP(ts)) g",
                        // a master that is a union or a table function
                        "SELECT w.id, r.id FROM (SELECT id, k, ts FROM l WHERE id < 300 UNION ALL SELECT id, k, ts FROM r2 ORDER BY ts) w #J r ON (k)",
                        "SELECT g.x, r.id FROM (SELECT * FROM (SELECT x, CASE WHEN x % 3 = 0 THEN 'a' ELSE 'b' END::varchar k, '2024-01-01'::timestamp + x * 9_000_000 ts FROM long_sequence(600)) TIMESTAMP(ts)) g #J r ON (k)",
                        // chains with hash joins and other time series joins
                        "SELECT l.id, u.w, r.id FROM l JOIN u ON l.k = u.k #J r ON (k)",
                        "SELECT l.id, r.id, u.w FROM l #J r ON (k) LEFT JOIN u ON r.k = u.k",
                        "SELECT l.id, r.id, r2.id FROM l #J r ON (k) ASOF JOIN r2 ON l.k = r2.k",
                        "SELECT l.id, r.id, r2.id FROM l #J r LT JOIN r2 ON (k) TOLERANCE 1m",
                        "SELECT x.id, u.w FROM (SELECT l.id, r.k FROM l #J r ON (k)) x JOIN u ON x.k = u.k",
                        // consumers of the join; the last digits of a sum follow the morsels its partial states come from
                        "SELECT r.k, count() c, count(r.id) m, round(sum(r.v), 9) s FROM l #J r ON (k) ORDER BY r.k",
                        "SELECT l.id, r.id FROM l #J r ON (k) ORDER BY r.id DESC, l.id LIMIT 15",
                        "SELECT l.id, r.id FROM l #J r ON (k) LIMIT -7",
                        "WITH q AS (SELECT id, k, ts FROM l WHERE id % 4 = 0) SELECT q.id, r.id FROM q #J r ON (k)",
                        "SELECT l.id, r.id FROM l #J r ON (k) WHERE r.v > (SELECT avg(v) FROM r)"
                }) {
                    assertJoinMatchesLegacy(sql.replace("#J", join + " JOIN"));
                }
            }
        });
    }

    @Test
    public void testAsofJoinTolerance() throws Exception {
        assertMemoryLeak(() -> {
            createAsofTables();
            for (String join : new String[]{"ASOF", "LT"}) {
                for (String tolerance : new String[]{"1U", "3999999U", "4s", "4000T", "1m", "1h", "2d", "1w"}) {
                    assertJoinMatchesLegacy("SELECT l.id, l.ts, r.id, r.ts FROM l " + join + " JOIN r ON (k) TOLERANCE " + tolerance);
                    assertJoinMatchesLegacy("SELECT l.id, l.ts, r.id, r.ts FROM l " + join + " JOIN r TOLERANCE " + tolerance);
                }
            }
            // l has rows every 6 seconds, r every 4 seconds: half of l's rows share a timestamp with r
            assertBatch("SELECT count() c, count(r.id) m FROM l ASOF JOIN r TOLERANCE 1U", "c\tm\n2000\t1000\n", null);
            assertBatch("SELECT count() c, count(r.id) m FROM l LT JOIN r TOLERANCE 1U", "c\tm\n2000\t0\n", null);
        });
    }

    @Test
    public void testAsofProjectedRandomValuesBelongToSlaveRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x, x % 2 k, (x * 10)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x, x % 2 k, (x * 10 - 1)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            for (String join : new String[]{"ASOF", "LT"}) {
                final String from = "SELECT m.x, s.v FROM m " + join + " JOIN ";
                assertSameRandomResult(from + "(SELECT ts, k, rnd_long() v FROM s WHERE x % 3 = 0) s");
                assertSameRandomResult(from + "(SELECT ts, k, rnd_long() v FROM s WHERE x % 3 = 0) s ON (k)");
                assertSameRandomResult(from + "(SELECT ts, rnd_long(0,1,0) k, k v FROM s) s ON (k)");
            }
        });
    }

    @Test
    public void testAsofProjectionAcrossCompaction() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s AS (SELECT x % 2 k, x v, x::TIMESTAMP ts FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE m AS (SELECT x % 2 k, x::TIMESTAMP ts FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY DAY");
            for (String join : new String[]{"ASOF", "LT"}) {
                assertBatchMatchesLegacy("SELECT m.ts, r.v FROM m " + join
                        + " JOIN (SELECT k, ts, (v + 1)::STRING v FROM s LIMIT -5_000) r ON (k) TOLERANCE 2U");
            }
        });
    }

    @Test
    public void testAsofSweepDropsTheTextsOfPassedRows() throws Exception {
        assertMemoryLeak(() -> {
            // 20 MB of texts, of which a sweep needs the last one of each of 10 keys; a batch of rows has 2 MB of them
            execute("CREATE TABLE l AS (SELECT (x % 10)::INT k, (x * 1_000)::TIMESTAMP ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE r AS (SELECT (x % 10)::INT k, rpad(x::VARCHAR, 1_000, 'v')::VARCHAR v, (x * 1_000 - 500)::TIMESTAMP ts "
                    + "FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 12 * 1024 * 1024);
            try {
                assertJoinMatchesLegacy("SELECT l.ts, r.ts rts, left(r.v, 8) v FROM l SPLICE JOIN r ON (k)");
                assertJoinMatchesLegacy("SELECT l.ts, r.ts rts, left(r.v, 8) v FROM l ASOF JOIN (SELECT * FROM r LIMIT 20_000) r ON (k)");
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testAsofSweepEvictionAcrossKeyTypes() throws Exception {
        assertMemoryLeak(() -> {
            // 5_000 keys recur every 5s and 1_000 of them fall within the tolerance, so the sweep evicts most keys and
            // takes them back later under new slots; every 97th row has NULL keys
            final String keys = "CASE WHEN x % 97 = 0 THEN NULL ELSE x % 5_000 END kl, "
                    + "CASE WHEN x % 97 = 0 THEN NULL ELSE (x % 5_000)::INT END ki, "
                    + "CASE WHEN x % 97 = 0 THEN NULL ELSE ('s' || (x % 5_000))::SYMBOL END ks, "
                    + "CASE WHEN x % 97 = 0 THEN NULL ELSE ('v' || (x % 5_000))::VARCHAR END kv, "
                    + "CASE WHEN x % 97 = 0 THEN NULL ELSE ('t' || (x % 5_000))::STRING END kt, "
                    + "CASE WHEN x % 97 = 0 THEN NULL ELSE to_uuid(x % 5_000, 7) END ku, "
                    + "CASE WHEN x % 97 = 0 THEN NULL ELSE ((x % 5_000) + 1)::INT::IPv4 END kp";
            execute("CREATE TABLE r1 AS (SELECT x id, " + keys + ", (x * 1_000)::TIMESTAMP ts FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE r2 AS (SELECT x + 30_000 id, " + keys.replace("x %", "(x + 30_000) %") + ", ((x + 30_000) * 1_000)::TIMESTAMP ts "
                    + "FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE l AS (SELECT x id, " + keys.replace("x %", "(x * 7) %") + ", (x * 1_000 + 300)::TIMESTAMP ts "
                    + "FROM long_sequence(60_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE l_ns AS (SELECT id, kl, ts::TIMESTAMP_NS ts FROM l) TIMESTAMP(ts) PARTITION BY HOUR");
            final String right = "((SELECT * FROM r1 UNION ALL SELECT * FROM r2) TIMESTAMP(ts))";
            for (String join : new String[]{"ASOF", "LT"}) {
                for (String key : new String[]{"kl", "ki", "ks", "kv", "kt", "ku", "kp", "kl, ks, kv"}) {
                    assertJoinMatchesLegacy("SELECT l.id, r.id FROM l " + join + " JOIN " + right + " r ON (" + key + ") TOLERANCE 1s");
                }
                // nanosecond master rows compare with microsecond slave rows in nanoseconds
                assertJoinMatchesLegacy("SELECT l.id, r.id FROM l_ns l " + join + " JOIN " + right + " r ON (kl) TOLERANCE 1s");
                // a tolerance below the gap between the rows evicts every key
                assertJoinMatchesLegacy("SELECT l.id, r.id FROM l " + join + " JOIN " + right + " r ON (kl) TOLERANCE 200U");
            }
        });
    }

    @Test
    public void testAsofSweepEvictionKeepsProjectionErrors() throws Exception {
        assertMemoryLeak(() -> {
            // 5_000 keys, one right row each 1ms; the value of the row of 15.007s, the only row of key 99_999, fails to
            // project, and so does the value of the row of 25.007s, of key 7
            execute("CREATE TABLE s AS (SELECT x, CASE WHEN x = 15_007 THEN 99_999 ELSE x % 5_000 END k, (x * 1_000)::TIMESTAMP ts "
                    + "FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE m AS (SELECT x, (x * 7) % 5_000 k, (x * 1_000 + 300)::TIMESTAMP ts FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            // the first row reads 10s of right rows, whose keys pass the eviction size between their batches; the
            // second has the key of the failing row of 15.007s
            execute("CREATE TABLE late (x LONG, k LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO late VALUES (1, 3, 16_000_000::TIMESTAMP), (2, 99_999, 16_500_000::TIMESTAMP)");
            final String right = "(SELECT k, ts, (CASE WHEN x IN (15_007, 25_007) THEN 1000 ELSE x % 90 END)::DECIMAL(2,0) v FROM s)";
            for (String join : new String[]{"ASOF", "LT"}) {
                // no master row reaches a failing row within the tolerance, and the evictions keep the errors while
                // they are within it and drop them later
                assertJoinMatchesLegacy("SELECT m.x, s.v FROM m " + join + " JOIN " + right + " s ON (k) TOLERANCE 1s");
                assertJoinMatchesLegacy("SELECT m.x, s.v FROM (m WHERE k <> 7) m " + join + " JOIN " + right + " s ON (k) TOLERANCE 10s");
                final String failing = "SELECT m.x, s.v FROM late m " + join + " JOIN " + right + " s ON (k) TOLERANCE 10s";
                final String expected = failure(failing);
                TestUtils.assertContains(expected, "inconvertible value: 1000");
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.assertEquals(expected, failure(failing));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testAsofSweepEvictsKeysPastTolerance() throws Exception {
        assertMemoryLeak(() -> {
            // each order has one right row, 1ms after the previous order's, and the left rows probe them in turn
            execute("CREATE TABLE r AS (SELECT x order_id, x v, (x * 1_000)::TIMESTAMP ts FROM long_sequence(400_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE l AS (SELECT x order_id, (x * 1_000 + 500)::TIMESTAMP ts FROM long_sequence(400_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String right = "(SELECT * FROM r LIMIT 400_000)";
            for (String join : new String[]{"ASOF", "LT"}) {
                final String sql = "SELECT l.order_id, r.v FROM l " + join + " JOIN " + right + " r ON (order_id) TOLERANCE 1s";
                final StringSink expected = new StringSink();
                printSql(sql, expected);
                // the join keeps the keys of one second alone
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4 * 1024 * 1024);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    TestUtils.assertEquals(sql, expected, print(factory));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
                assertJoinMatchesLegacy("SELECT l.order_id, r.v FROM l " + join + " JOIN " + right + " r ON (order_id) TOLERANCE 3U WHERE l.order_id % 997 = 0");
            }
        });
    }

    @Test
    public void testAsofSweepReturnsPrefixBeforeRightInputWait() throws Exception {
        // each poll expects the sweep's rows or its own wait, not that of a read
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("create table waiting(ts timestamp) timestamp(ts) partition by day wal");
            execute("create table l(ts timestamp,id int) timestamp(ts)");
            execute("insert into l values ('1970-01-02',1),('1970-01-03',2),('1970-01-05',3),('1970-01-06',4)");
            execute("create table r(ts timestamp,v int) timestamp(ts) partition by day bypass wal");
            execute("insert into r values ('1970-01-02',10),('1970-01-04',20),('1970-01-06',50)");
            execute("insert into waiting values(0)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (var timer = Executors.newSingleThreadScheduledExecutor();
                 RecordCursorFactory factory = select("select l.id,s.v from l asof join (select ts,v+0 v from r where v<50 or wait_wal_table('waiting')) s");
                 RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final var watchdog = timer.schedule(() -> drainWalQueue(), 5, TimeUnit.SECONDS);
                final AtomicReference<TaskWait> wait = new AtomicReference<>();
                final TaskWait.Sink previous = TaskWait.enter(wait::set);
                try {
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    final int[] values = {10, 10, 20, 50};
                    for (int i = 0; i < values.length; i++) {
                        if (i == 2) {
                            Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                            Assert.assertNotNull(wait.get());
                            Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                            drainWalQueue();
                        }
                        Assert.assertEquals(ResultBatch.Status.READY, result.poll());
                        final Record record = result.nextRow();
                        Assert.assertEquals(i + 1, record.getInt(0));
                        Assert.assertEquals(values[i], record.getInt(1));
                    }
                    Assert.assertEquals(ResultBatch.Status.END, result.poll());
                } finally {
                    TaskWait.enter(previous);
                    watchdog.cancel(false);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testCorrectSpliceKeyedMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            // t numbers k1, k2, k3, k4, k0 from 0 and q numbers k3, k2, k1, k0 from 0; k4 is a key of t only, and the
            // two tables share some timestamps
            execute("""
                    CREATE TABLE t AS (
                        SELECT x::INT id, (CASE WHEN x <= 5 THEN 'k' || (x % 5) ELSE rnd_symbol('k1', 'k2', 'k3', 'k4', 'k0', NULL)::STRING END)::SYMBOL k,
                            (x % 3)::INT n, ('2024-01-01'::TIMESTAMP + (x / 2) * 3_000_000)::TIMESTAMP ts
                        FROM long_sequence(3_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("""
                    CREATE TABLE q AS (
                        SELECT x::INT id, (CASE WHEN x <= 4 THEN 'k' || (4 - x) ELSE rnd_symbol('k0', 'k3', 'k1', 'k2', NULL)::STRING END)::SYMBOL k,
                            (x % 3)::INT n, rnd_double() v, ('2023-12-31T23:50'::TIMESTAMP + (x / 3) * 2_000_000)::TIMESTAMP ts
                        FROM long_sequence(4_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("ALTER TABLE q ADD COLUMN ks STRING");
            execute("ALTER TABLE q ADD COLUMN kv VARCHAR");
            execute("ALTER TABLE t ADD COLUMN c SYMBOL");
            execute("ALTER TABLE q ADD COLUMN c SYMBOL");
            execute("""
                    INSERT INTO t (id, k, n, ts, c)
                    SELECT 5_000 + x::INT, rnd_symbol('k1', 'k2', NULL), (x % 3)::INT, '2024-01-01T02:30'::TIMESTAMP + x * 3_000_000,
                        rnd_symbol('y', 'x', NULL)
                    FROM long_sequence(500)""");
            execute("""
                    INSERT INTO q (id, k, n, v, ts, ks, kv, c)
                    SELECT 5_000 + x::INT, rnd_symbol('k2', 'k1', NULL) k, (x % 3)::INT, rnd_double(), '2024-01-01T02:31'::TIMESTAMP + x * 2_000_000,
                        rnd_str('k1', 'k2', 'k4', NULL), rnd_varchar('k1', 'k2', 'k4', NULL), rnd_symbol('x', 'y', NULL)
                    FROM long_sequence(700)""");
            final String[] queries = {
                    "SELECT t.id, t.k, q.id, q.k, q.v FROM t SPLICE JOIN q ON (k)",
                    "SELECT q.id, q.k, t.id, t.k FROM q SPLICE JOIN t ON (k)",
                    "SELECT t.id, q.id FROM (t WHERE id % 3 <> 0) t SPLICE JOIN q ON (k)",
                    "SELECT t.id, q.id FROM (SELECT * FROM t WHERE k <> 'k1') t SPLICE JOIN (q WHERE v > 0.3) q ON (k)",
                    "SELECT t.id, q.id FROM t SPLICE JOIN q ON (k, n)",
                    "SELECT t.id, q.id FROM t SPLICE JOIN q ON q.n = t.n AND t.k = q.k",
                    // a key added after data, NULL in the rows before
                    "SELECT t.id, t.c, q.id, q.c FROM t SPLICE JOIN q ON (c)",
                    "SELECT t.id, q.id FROM t SPLICE JOIN q ON t.k = q.ks",
                    "SELECT t.id, q.id FROM t SPLICE JOIN q ON t.k = q.kv",
                    // two SYMBOL columns of one table
                    "SELECT a.id, b.id FROM t a SPLICE JOIN (SELECT id, c k, ts FROM t) b ON (k)",
                    "SELECT a.id, b.id FROM t a SPLICE JOIN (SELECT id, c k, ts FROM t WHERE id % 2 = 0) b ON (k)",
                    "SELECT t.id, q.id FROM t SPLICE JOIN q"
            };
            final String sums = "SELECT count() c, count(t.id) ct, count(q.id) cq, sum(q.v) sv FROM t SPLICE JOIN q ON (k)";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String sql : queries) {
                    assertPlanLine(compiler, sqlExecutionContext, sql, "Splice Join", 1);
                    assertJoinMatchesLegacy(sql);
                }
                assertPlanLine(compiler, sqlExecutionContext, sums, "Splice Join", 1);
                assertBatchSumsMatchLegacy(sums, UnaryOperator.identity());
            }
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01T00', '2024-01-01T02'");
            execute("ALTER TABLE q CONVERT PARTITION TO PARQUET LIST '2023-12-31T23', '2024-01-01T02'");
            for (String sql : queries) {
                assertJoinMatchesLegacy(sql);
            }
            assertBatchSumsMatchLegacy(sums, UnaryOperator.identity());
        });
    }

    @Test
    public void testFilteredTemporalJoinCompletesLaterMorselFirst() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table m as (select x id, 1 k, timestamp_sequence(0, 1000000) ts from long_sequence(12000)) timestamp(ts) partition by day", context);
            engine.execute("create table s as (select x id, 1 k, timestamp_sequence(0, 1000000) ts from long_sequence(15000)) timestamp(ts) partition by day", context);
            final var factories = engine.getFunctionFactoryCache().getFactories();
            final String name = "observe_temporal_row";
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            context.changePageFrameSizes(64, 256);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (String key : new String[]{"", " on (k)"}) {
                    final CountDownLatch laterProbeDone = new CountDownLatch(1);
                    final AtomicBoolean earlyProbe = new AtomicBoolean();
                    final var descriptors = new ObjList<FunctionFactoryDescriptor>();
                    descriptors.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
                        @Override
                        public boolean canReadAhead() {
                            return true;
                        }

                        @Override
                        public int getResultType(IntList argTypes) {
                            return ColumnType.LONG;
                        }

                        @Override
                        public String getSignature() {
                            return name + "(L)";
                        }

                        @Override
                        public Function newInstance(int position, ObjList<Function> args, IntList positions, CairoConfiguration configuration, SqlExecutionContext context) {
                            final Function id = args.getQuick(0);
                            final LongUnaryOperator observer = newObserver();
                            return new LongFunction() {
                                @Override
                                public void close() {
                                    id.close();
                                }

                                @Override
                                public long getLong(Record rec) {
                                    return observer.applyAsLong(id.getLong(rec));
                                }

                                @Override
                                public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
                                    id.init(symbolTableSource, executionContext);
                                }

                                @Override
                                public boolean supportsParallelism() {
                                    return true;
                                }
                            };
                        }

                        /**
                         * Observes the rows of one driver: the driver of the first row waits until another one read two
                         * rows past it.
                         */
                        private LongUnaryOperator newObserver() {
                            return new LongUnaryOperator() {
                                private long firstLate;

                                @Override
                                public long applyAsLong(long value) {
                                    if (value == 1 && earlyProbe.compareAndSet(false, true)) {
                                        try {
                                            Assert.assertTrue("another driver did not finish its bounded lookup", laterProbeDone.await(5, TimeUnit.SECONDS));
                                        } catch (InterruptedException e) {
                                            throw new AssertionError(e);
                                        }
                                    } else if (value > 64) {
                                        if (firstLate == 0) {
                                            firstLate = value;
                                        } else if (value > firstLate) {
                                            laterProbeDone.countDown();
                                        }
                                    }
                                    return value;
                                }
                            };
                        }
                    }));
                    factories.put(name, descriptors);
                    final String from = "select m.id, r.id from m asof join (select * from s where ";
                    final String suffix = " = 1) r" + key + " tolerance 2s";
                    context.setQueryEngine(QueryEngine.LEGACY);
                    TestUtils.printSql(compiler, context, from + "id" + suffix, expected);
                    context.setQueryEngine(QueryEngine.BATCH);
                    final String sql = from + name + "(id)" + suffix;
                    TestUtils.printSql(compiler, context, "explain " + sql, actual);
                    TestUtils.assertContains(actual, "Frame Lookup");
                    TestUtils.printSql(compiler, context, sql, actual);
                    Assert.assertTrue(earlyProbe.get());
                    Assert.assertEquals(0, laterProbeDone.getCount());
                    TestUtils.assertEquals(sql, expected, actual);
                }
            } finally {
                factories.remove(name);
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testFrameAdmissionHorizonSlavesBeforeAParquetSlaveEndTheirSteps() throws Exception {
        // a HORIZON JOIN over a native slave and then a Parquet slave: on a driver that is not the head of the ordered
        // gather, the search of the native slave needs no admission, and that of the Parquet slave is refused its frames,
        // so the driver waits with both searches begun. At 16 MiB on 4 workers the join returns legacy's rows
        runParallel(4, (engine, compiler, context) -> {
            for (String ddl : SEGMENT_FRAME_LOOKUP_TABLES) {
                engine.execute(ddl, context);
            }
            engine.execute("CREATE TABLE n AS (SELECT * FROM q) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("ALTER TABLE q CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            final String sql = "SELECT m.id, h.offset, n.id, q.id FROM m HORIZON JOIN n ON (vk) HORIZON JOIN q ON (vk) LIST (0s) AS h";
            assertPlanLine(compiler, context, sql, "Horizon Join", 4);
            final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final StringSink rows = new StringSink();
                for (int i = 0; i < 2; i++) {
                    final PlanAnalysis evidence = memoryFloorRows(factory, context, FRAME_ADMISSION_LIMIT, rows);
                    Assert.assertNotNull(sql, evidence);
                    TestUtils.assertEquals(sql, expected, rows);
                    Assert.assertTrue(sql, evidence.getMetric(PlanAnalysis.Metric.PAGE_WAITS) > 0);
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testFrameKeepHorizonDriversMatchLegacy() throws Exception {
        // the drivers of a HORIZON JOIN carry their windows across the batches of a morsel over a native and a Parquet
        // slave, keyed and by time alone, under a filter of the master or of the slave, with 121 offsets whose window
        // fills before a row completes, and with an offset span that keeps most rows of a batch in the window, and return
        // legacy's rows; and so they do when the driver pipelines pause before every other call of a source read, a
        // stage, a morsel end and a publish, resuming each where it paused
        runParallel(4, (engine, compiler, context) -> {
            for (String ddl : FRAME_KEEP_HORIZON_TABLES) {
                engine.execute(ddl, context);
            }
            engine.execute("CREATE TABLE up AS (SELECT * FROM u) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("ALTER TABLE up CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            final String[] queries = {
                    FRAME_KEEP_HORIZON_SHAPES[0],
                    FRAME_KEEP_HORIZON_SHAPES[1],
                    "SELECT m.id, h.offset, u.id FROM m HORIZON JOIN up u ON (k) LIST (-1s, 1s) AS h",
                    "SELECT m.id, h.offset, u.id FROM m HORIZON JOIN up u LIST (-1s, 0s, 2s) AS h",
                    "SELECT m.id, h.offset, u.id FROM (m WHERE id % 3 <> 0) m HORIZON JOIN up u ON (k) LIST (-1s, 1s) AS h",
                    "SELECT m.id, h.offset, u.id FROM m HORIZON JOIN (u WHERE id % 3 <> 0) u ON (k) LIST (-1s, 1s) AS h",
                    "SELECT m.id, h.offset, u.id FROM (m WHERE id < 40_000) m HORIZON JOIN up u ON (k) RANGE FROM -1m TO 1m STEP 1s AS h",
                    // a batch of 204.8s completes the rows before the last 201s of the window, and with a span of 401s
                    // the rows of the batch before it bar the first 4s: the batches the steps emit read the copies of
                    // the rows the window carries, which then takes the rows of the next batch
                    "SELECT m.id, h.offset, u.id FROM m HORIZON JOIN up u ON (k) LIST (-1s, 200s) AS h",
                    "SELECT m.id, h.offset, u.id FROM m HORIZON JOIN up u ON (k) LIST (-1s, 400s) AS h"
            };
            for (String sql : queries) {
                assertParallelMatchesLegacy(compiler, context, sql);
            }
            // per driver pipeline and stage, whether the last visit paused
            final IdentityHashMap<StageChain, IntHashSet> paused = new IdentityHashMap<>();
            final AtomicLong injected = new AtomicLong();
            engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                synchronized (paused) {
                    final IntHashSet stages = paused.computeIfAbsent(pipeline, p -> new IntHashSet());
                    // the source read is stage -1, which the set cannot hold
                    if (stages.remove(stage + 1) >= 0) {
                        return;
                    }
                    stages.add(stage + 1);
                }
                injected.incrementAndGet();
                sink.accept(new TaskWait() {
                    @Override
                    public void arm(Runnable wake) {
                        wake.run();
                    }

                    @Override
                    public void close() {
                    }

                    @Override
                    public int getReason() {
                        return FiberWaitCoordinator.REASON_PROGRESS;
                    }
                });
                throw QueryPendingException.INSTANCE;
            });
            try {
                for (int i = 2; i < 5; i++) {
                    assertParallelMatchesLegacy(compiler, context, queries[i]);
                }
            } finally {
                engine.getBatchTestHooks().setPendingInjection(null);
            }
            Assert.assertTrue(injected.get() > 0);
        });
    }

    @Test
    public void testFrameLookupInputsReopenWithLegacyRows() throws Exception {
        // the frame lookups of each kind over a table whose first two days are Parquet partitions: ASOF on a SYMBOL key,
        // LT on a VARCHAR key with a tolerance and ASOF over a table a filter on a SYMBOL column selects, and HORIZON JOIN,
        // alone, aggregated by a SYMBOL column of the table, and over a table a filter on a SYMBOL column selects, all in the
        // drivers of the master's scan. Each publishes the table's SYMBOL column, and one factory returns legacy's rows
        // twice: the second execution opens the lookups, which share the table's frames, again after the first released them
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE fl_l AS (
                        SELECT x id, (x % 97)::INT k, ('s' || (x % 97))::SYMBOL sk, (x % 97)::VARCHAR vk,
                            timestamp_sequence('2024-01-01', 7_000_000) ts
                        FROM long_sequence(20_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("""
                    CREATE TABLE fl_r AS (
                        SELECT x id, (x % 89)::INT k, ('s' || (x % 89))::SYMBOL sk, (x % 89)::VARCHAR vk, ('v' || (x % 13))::SYMBOL s,
                            timestamp_sequence('2023-12-31T23', 5_000_000) ts
                        FROM long_sequence(40_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            engine.execute("ALTER TABLE fl_r CONVERT PARTITION TO PARQUET LIST '2023-12-31', '2024-01-01'", context);
            for (String[] shape : FRAME_LOOKUP_SHAPES) {
                final String sql = shape[0];
                assertPlanLine(compiler, context, sql, shape[1], Integer.parseInt(shape[2]));
                final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink actual = new StringSink();
                    for (int i = 0; i < 2; i++) {
                        Assert.assertNotNull(sql, memoryFloorRows(factory, context, 0, actual));
                        TestUtils.assertEquals(sql, expected, actual);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testFuzzFixFrameLookupDriversReadTheirOwnSlaveSymbolTables() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE m AS (SELECT x, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(20_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE s AS (SELECT x, ('s' || (x % 7))::SYMBOL sym, timestamp_sequence('2024-01-01', 45_000_000) ts "
                    + "FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            // the drivers evaluate the slave filter and publish the slave's columns; a driver that reads the values of the
            // slave's SYMBOL through the reader's own table races the other drivers for its one value cache, which then
            // hands later queries a wrong value for a key, so the drivers read through tables of their own
            final String[] queries = {
                    "SELECT m.x, s.x, s.sym FROM m ASOF JOIN (s WHERE upper(sym) <> 'S3') s",
                    "SELECT m.x, s.sym, upper(s.sym) FROM m LT JOIN s",
            };
            for (String sql : queries) {
                final StringSink expected = new StringSink();
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.LEGACY);
                TestUtils.printSql(compiler, context, sql, expected);
                engine.releaseAllReaders();
                context.setQueryEngine(QueryEngine.BATCH);
                try {
                    final StringSink plan = new StringSink();
                    TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                    TestUtils.assertContains(plan, "Join Frame Lookup |       |       4 |");
                    final StringSink actual = new StringSink();
                    TestUtils.printSql(compiler, context, sql, actual);
                    TestUtils.assertEquals(sql, expected, actual);
                    try (
                            RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                            RecordCursor cursor = factory.getCursor(context)
                    ) {
                        final int symColumn = factory.getMetadata().getColumnIndex("sym");
                        final ResultBatch batch = ResultBatch.of(cursor);
                        Assert.assertNotNull(sql, batch);
                        int batches = 0;
                        while (batch.poll() == ResultBatch.Status.READY) {
                            SymbolTable batchSymbols = batch.getSymbolTable(symColumn);
                            while (batchSymbols instanceof NullIncludingSymbolTable wrapped) {
                                batchSymbols = wrapped.getDelegate();
                            }
                            Assert.assertNotNull(sql, SymbolMapReaderImpl.getViewedReader(batchSymbols));
                            batches++;
                            batch.skip(batch.remaining());
                        }
                        Assert.assertTrue(sql, batches > 0);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testHorizonFaultEarlyStopsRaiseErrorsOfRowsTheyRead() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertHorizonFaultsOfReadRows(engine, compiler, sqlExecutionContext);
            }
        });
        runParallel(4, (engine, compiler, context) -> {
            context.changePageFrameSizes(500, 500);
            try {
                assertHorizonFaultsOfReadRows(engine, compiler, context);
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testHorizonFaultEvidenceReportsEarlyStoppedSorts() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                assertHorizonFaultEarlyStoppedSorts(engine, compiler, sqlExecutionContext);
            }
        });
        runParallel(4, (engine, compiler, context) -> {
            context.changePageFrameSizes(500, 500);
            try {
                assertHorizonFaultEarlyStoppedSorts(engine, compiler, context);
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testHorizonFaultRaisedOnlyBeforeTopKEarlyStop() throws Exception {
        // QueryFuzzTest seeds 534325999155416, 1795714324342: a HORIZON JOIN with WHERE test_fault() ORDER BY ... LIMIT 16
        // returned rows on the batch engine where legacy failed. The HORIZON JOIN emits the order of the master's
        // timestamp, so the Top K over it stops once a row past its LIMIT starts a new timestamp: the three rows of each
        // master row fill its sixteen rows by the sixth master row, and it reads the first row of the seventh to see the
        // timestamp change. The filter evaluates the whole master batch and raises a row's error only where a consumer
        // reads the row. Legacy sorts every row the HORIZON JOIN emits, and fails on the error of any master row.
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT (x % 3)::STRING::SYMBOL sym, x c2, timestamp_sequence('2024-01-01', 1_800_000_000) ts "
                    + "FROM long_sequence(72)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE p AS (SELECT (x % 3)::STRING::SYMBOL sym, x c1, timestamp_sequence('2024-01-01', 1_800_000_000) ts "
                    + "FROM long_sequence(72)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT h.offset, t.ts, p.c1, t.c2 FROM t HORIZON JOIN p ON (sym) LIST (-2h, -1h, 0h) AS h "
                    + "WHERE test_fault() ORDER BY t.ts, h.offset DESC LIMIT 16";
            // the latest row of p with the master row's key at or before each horizon: offset 0 matches the master row
            // itself, -1h the row three before it and -2h the row six before it
            final String expected = """
                    offset\tts\tc1\tc2
                    0\t2024-01-01T00:00:00.000000Z\t1\t1
                    -3600000000\t2024-01-01T00:00:00.000000Z\tnull\t1
                    -7200000000\t2024-01-01T00:00:00.000000Z\tnull\t1
                    0\t2024-01-01T00:30:00.000000Z\t2\t2
                    -3600000000\t2024-01-01T00:30:00.000000Z\tnull\t2
                    -7200000000\t2024-01-01T00:30:00.000000Z\tnull\t2
                    0\t2024-01-01T01:00:00.000000Z\t3\t3
                    -3600000000\t2024-01-01T01:00:00.000000Z\tnull\t3
                    -7200000000\t2024-01-01T01:00:00.000000Z\tnull\t3
                    0\t2024-01-01T01:30:00.000000Z\t4\t4
                    -3600000000\t2024-01-01T01:30:00.000000Z\t1\t4
                    -7200000000\t2024-01-01T01:30:00.000000Z\tnull\t4
                    0\t2024-01-01T02:00:00.000000Z\t5\t5
                    -3600000000\t2024-01-01T02:00:00.000000Z\t2\t5
                    -7200000000\t2024-01-01T02:00:00.000000Z\tnull\t5
                    0\t2024-01-01T02:30:00.000000Z\t6\t6
                    """;
            final String failed = "offset\tts\tc1\tc2\nerror: test_fault: injected failure\n";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                try {
                    // the seventh evaluation fails on the seventh master row, which both engines read
                    TestFaultFunctionFactory.armToFailAfter(6);
                    TestUtils.assertEquals(failed, horizonFaultRows(compiler, sqlExecutionContext, sql, QueryEngine.BATCH));
                    TestFaultFunctionFactory.armToFailAfter(6);
                    TestUtils.assertEquals(failed, horizonFaultRows(compiler, sqlExecutionContext, sql, QueryEngine.LEGACY));
                    // the eighth fails on the eighth master row: the batch filter evaluates it, and nothing reads it
                    TestFaultFunctionFactory.armToFailAfter(7);
                    TestUtils.assertEquals(expected, horizonFaultRows(compiler, sqlExecutionContext, sql, QueryEngine.BATCH));
                    Assert.assertEquals(1, TestFaultFunctionFactory.faultsTriggered());
                    TestFaultFunctionFactory.armToFailAfter(7);
                    TestUtils.assertEquals(failed, horizonFaultRows(compiler, sqlExecutionContext, sql, QueryEngine.LEGACY));
                } finally {
                    TestFaultFunctionFactory.disarm();
                }
                TestUtils.assertEquals(expected, horizonFaultRows(compiler, sqlExecutionContext, sql, QueryEngine.BATCH));
                TestUtils.assertEquals(expected, horizonFaultRows(compiler, sqlExecutionContext, sql, QueryEngine.LEGACY));
                TestUtils.assertEquals("count\n72\n", horizonFaultRows(compiler, sqlExecutionContext, "SELECT count() FROM t", QueryEngine.BATCH));
            }
        });
    }

    @Test
    public void testHorizonJoinAppliesOnlyTheResidualWhileMatching() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, x::TIMESTAMP ts FROM long_sequence(6)) TIMESTAMP(ts) PARTITION BY DAY");
            final String join = " FROM t m HORIZON JOIN (SELECT ts, ";
            final String where = " FROM t WHERE ts >= '1970-01-01T00:00:00.000003Z'";
            final String end = ") s LIST (0U) AS h";
            final String start = "SELECT m.x id, s.x matched" + join + "x" + where;
            final String interval = start + end;
            final String remainder = " AND x % 2 = 1" + end;
            final String residual = start + remainder;
            final String renamed = "SELECT m.x id, s.v matched" + join + "x AS v" + where + remainder;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                Assert.assertFalse(explainBatch(compiler, sqlExecutionContext, interval).contains("filter: "));
                TestUtils.assertContains(explainBatch(compiler, sqlExecutionContext, residual), "      filter: x % 2 = 1\n");
            }
            assertBatch(interval, "id\tmatched\n1\tnull\n2\tnull\n3\t3\n4\t4\n5\t5\n6\t6\n", null);
            final String matches = "id\tmatched\n1\tnull\n2\tnull\n3\t3\n4\t3\n5\t5\n6\t5\n";
            assertBatch(residual, matches, null);
            assertBatch(renamed, matches, null);
            final String computed = "SELECT m.x id, s.v matched" + join + "x + 1 AS v" + where + remainder;
            assertBatch(computed, "id\tmatched\n1\tnull\n2\tnull\n3\t4\n4\t4\n5\t6\n6\t6\n", null);
            assertQuery(computed).noLeakCheck().fails(
                    computed.indexOf("HORIZON"), "right-hand side of HORIZON JOIN can only be a table with an optional filter"
            );
        });
    }

    @Test
    public void testHorizonJoinDeliversRowsBeforeMasterError() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x, x::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x, x::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT m.v, s.x FROM " +
                    "(SELECT ts, (CASE WHEN x = 7 THEN 1000 ELSE x END)::DECIMAL(2,0) v FROM m) m " +
                    "HORIZON JOIN s s LIST (0U, 20U) AS h";
            final String prefix = "1\t1\n1\t10\n2\t2\n2\t10\n3\t3\n3\t10\n4\t4\n4\t10\n5\t5\n5\t10\n6\t6\n6\t10\n";
            assertRowsBeforeErrorOnBothEngines(sql, prefix, "inconvertible value: 1000 [LONG -> DECIMAL(2,0)]");
        });
    }

    @Test
    public void testHorizonJoinEmptyAndSingleRowInputs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE p (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] queries = {
                    "SELECT t.id, h.offset, p.v, t.ts FROM t HORIZON JOIN p ON (k) LIST (-1d, 0s) AS h",
                    "SELECT t.id, h.offset, p.v, t.ts FROM t HORIZON JOIN p RANGE FROM 0s TO 2d STEP 1d AS h"
            };
            for (String sql : queries) {
                assertBatch(sql, "id\toffset\tv\tts\n", "ts");
            }
            assertBatch("SELECT count() c, count(p.v) m FROM t HORIZON JOIN p p LIST (0s) AS h", "c\tm\n0\t0\n", null);
            execute("INSERT INTO p VALUES (5, 'a', '2024-01-02')");
            for (String sql : queries) {
                assertBatch(sql, "id\toffset\tv\tts\n", "ts");
            }
            execute("INSERT INTO t VALUES (1, 'a', '2024-01-02')");
            assertBatch(queries[0], """
                    id\toffset\tv\tts
                    1\t-86400000000\tnull\t2024-01-02T00:00:00.000000Z
                    1\t0\t5\t2024-01-02T00:00:00.000000Z
                    """, "ts");
            assertBatch(queries[1], """
                    id\toffset\tv\tts
                    1\t0\t5\t2024-01-02T00:00:00.000000Z
                    1\t86400000000\t5\t2024-01-02T00:00:00.000000Z
                    1\t172800000000\t5\t2024-01-02T00:00:00.000000Z
                    """, "ts");
            execute("TRUNCATE TABLE p");
            assertBatch(queries[0], """
                    id\toffset\tv\tts
                    1\t-86400000000\tnull\t2024-01-02T00:00:00.000000Z
                    1\t0\tnull\t2024-01-02T00:00:00.000000Z
                    """, "ts");
            // the slave starts after the last horizon, or ends before the first
            execute("INSERT INTO p VALUES (6, 'a', '2024-01-05')");
            execute("INSERT INTO t VALUES (2, 'a', '2024-01-07'), (3, 'b', '2024-01-08')");
            for (String sql : queries) {
                assertJoinMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testHorizonJoinExplain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT m.id, h.offset, s.v FROM m HORIZON JOIN s ON (k) RANGE FROM -1s TO 1s STEP 1s AS h", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Projection     |       |       1 |
                    |* 1 | └─Horizon Join |       |       1 |
                    |  2 |   ├─Table Scan | m     |       1 |
                    |  3 |   └─Table Scan | s     |       1 |
                    -----------------------------------------
                    
                      0 - columns: [m.id, h.offset, s.v]
                      1 - offsets: [-1s, 0s, 1s]
                          condition: m.k = s.k
                    """, 3);
            // the sub-query has its value before the drivers begin, so each of them filters the rows that it searches
            assertExplain("SELECT m.id, s.v FROM m HORIZON JOIN (s WHERE v > (SELECT min(id) FROM m)) s ON (k) LIST (0s) AS h", """
                    -----------------------------------------------
                    | Id | Operation            | Table | Workers |
                    -----------------------------------------------
                    |  0 | Projection           |       |       1 |
                    |* 1 | └─Horizon Join       |       |       1 |
                    |  2 |   ├─Table Scan       | m     |       1 |
                    |* 3 |   └─Table Scan       | s     |       1 |
                    |  4 |     └─Subquery #1    |       |       1 |
                    |  5 |       └─Group By     |       |       1 |
                    |  6 |         └─Table Scan | m     |       1 |
                    -----------------------------------------------
                    
                      0 - columns: [m.id, s.v]
                      1 - offsets: [0s]
                          condition: m.k = s.k
                      3 - filter: v > (subquery #1)
                      5 - values: [min(id)]
                    """, 3);
        });
    }

    @Test
    public void testHorizonJoinFilterClosesOncePerCursor() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, x::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            final AtomicInteger closed = new AtomicInteger();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public void onCursorClosed() {
                    closed.incrementAndGet();
                }
            });
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final String sql = "SELECT s.x FROM t HORIZON JOIN (t WHERE x > 0 AND test_latched_counter()) s LIST (0U) AS h";
                try (RecordCursorFactory factory = select(sql)) {
                    for (int i = 1; i <= 2; i++) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                        }
                        Assert.assertEquals(i, closed.get());
                    }
                }
                Assert.assertEquals(2, closed.get());
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testHorizonJoinFilteredFramesAcrossPartitions() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE s AS (
                        SELECT x id, (x % 5)::STRING::SYMBOL k,
                            (x / 3 * 10000000000)::TIMESTAMP ts
                        FROM long_sequence(1300)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    CREATE TABLE m AS (
                        SELECT x id, (x % 6)::STRING::SYMBOL k, (x * 40000000000 * 1000 + 1)::TIMESTAMP_NS ts
                        FROM long_sequence(110)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            final String join = "FROM m HORIZON JOIN (SELECT ts, k, id FROM s WHERE id % 73 = 2) s ON (k) ";
            final String sql = "SELECT m.id, h.offset, s.k, s.id, s.ts " + join + "LIST (-20h, 0h, 10h) AS h";
            assertJoinMatchesLegacy(sql);
            execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '1970-01-02'");
            assertJoinMatchesLegacy(sql);
            assertJoinMatchesLegacy("SELECT m.id, s.id, t.id " + join
                    + "HORIZON JOIN (s WHERE id % 7 = 1) t LIST (-20h, 0h, 10h) AS h");
        });
    }

    @Test
    public void testHorizonJoinFirstLastFollowExpandedRowOrder() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE m (k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE s (v LONG, label VARCHAR, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO m VALUES ('a', 2), ('a', 4), ('b', 5)", context);
            engine.execute("INSERT INTO s VALUES (10, 'one', 'a', 1), (30, 'three', 'a', 3), (40, 'four', 'b', 4),"
                    + " (50, 'five', 'a', 5), (null, null, 'a', 6), (60, 'six', 'b', 6), (70, 'seven', 'b', 7)", context);
            context.changePageFrameSizes(1, 1);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (boolean parallel : new boolean[]{false, true}) {
                    context.setParallelHorizonJoinEnabled(parallel);
                    for (String join : new String[]{" FROM m HORIZON JOIN s ON (k)",
                            " FROM m HORIZON JOIN s ON (k) HORIZON JOIN s q ON (m.k = q.k)"}) {
                        for (boolean grouped : new boolean[]{false, true}) {
                            final String sql = "SELECT " + (grouped ? "m.k, " : "")
                                    + "first(s.v) f, last(s.v) l, first(s.label) fv, last(s.label) lv"
                                    + join + " LIST (-1U, 0U, 2U) AS h" + (grouped ? " ORDER BY m.k" : "");
                            final String expected = grouped ? "k\tf\tl\tfv\tlv\na\t10\tnull\tone\t\nb\t40\t70\tfour\tseven\n"
                                    : "f\tl\tfv\tlv\n10\t70\tone\tseven\n";
                            for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                                context.setQueryEngine(mode);
                                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                                     RecordCursor cursor = factory.getCursor(context)) {
                                    TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                                }
                            }
                        }
                    }
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testHorizonJoinOverlappingOffsets() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES (1, 'a', 3), (2, 'b', 4), (3, 'a', 5)");
            execute("INSERT INTO s VALUES (10, 'a', 2), (20, 'b', 3), (30, 'a', 4), (40, 'a', 4)");
            final String join = " FROM m HORIZON JOIN s ON (k) HORIZON JOIN s q LIST (-2U, 0U, 2U) AS h";
            assertBatch("SELECT m.id, h.offset, s.v keyed, q.v latest" + join, """
                    id\toffset\tkeyed\tlatest
                    1\t-2\tnull\tnull
                    1\t0\t10\t20
                    1\t2\t40\t40
                    2\t-2\tnull\t10
                    2\t0\t20\t40
                    2\t2\t20\t40
                    3\t-2\t10\t20
                    3\t0\t40\t40
                    3\t2\t40\t40
                    """, null);
            assertBatch("SELECT count(s.v) c, sum(q.v) v" + join, "c\tv\n7\t250\n", null);
            assertBatch("SELECT m.id, last(q.v) v, count() c" + join + " ORDER BY m.id",
                    "id\tv\tc\n1\t40\t3\n2\t40\t3\n3\t40\t3\n", null);
            assertBindingsMatchLegacy("SELECT m.id, h.offset, s.v FROM (m WHERE id > $1) m "
                            + "HORIZON JOIN (s WHERE v >= $2) s ON (k) LIST (-2U, 0U, 2U) AS h",
                    new long[][]{{0, 0}, {1, 20}, {4, 14}, {0, 0}});
            execute("CREATE TABLE n AS (SELECT v, k, ts::timestamp_ns + 1 ts FROM s) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE n CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            assertJoinMatchesLegacy("SELECT m.id, h.timestamp, n.k, n.v FROM m HORIZON JOIN n ON (k) RANGE FROM -1U TO 2U STEP 1U AS h");
            assertJoinMatchesLegacy("SELECT n.v, h.timestamp, m.k, m.id FROM n HORIZON JOIN m ON (k) LIST (-1n, 0n, 1n) AS h");
        });
    }

    @Test
    public void testHorizonJoinParallelMatchesLegacy() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x id, rnd_symbol('a', 'b', 'c', NULL) k, timestamp_sequence('2024-01-01', 500_000) ts FROM long_sequence(30_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE u AS (
                        SELECT x id, rnd_symbol('c', 'b', 'a', NULL) k, rnd_double() v, timestamp_sequence('2023-12-31T23:30', 400_000) ts FROM long_sequence(40_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            context.changePageFrameSizes(1_000, 1_000);
            try {
                for (String sql : new String[]{
                        "SELECT t.id, h.offset, u.id FROM t HORIZON JOIN u ON (k) LIST (-1s, 0s, 1s) AS h WHERE t.id % 3 = 0",
                        "SELECT t.id, h.offset, u.id FROM t HORIZON JOIN u RANGE FROM -2s TO 2s STEP 1s AS h",
                        "SELECT h.offset, count() c, count(u.id) m, sum(u.id) s FROM t HORIZON JOIN u ON (k) LIST (-1m, 0s, 1m) AS h WHERE t.id % 2 = 0 ORDER BY h.offset"
                }) {
                    assertParallelMatchesLegacy(compiler, context, sql);
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testHorizonJoinParallelStepsAcrossAndWithinBatches() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, rnd_symbol('a', 'b', 'c', NULL) k, timestamp_sequence('2024-01-01', 500_000) ts "
                    + "FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT x id, rnd_symbol('c', 'b', 'a', NULL) k, timestamp_sequence('2023-12-31T23:30', 400_000) ts "
                    + "FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            for (String sql : new String[]{
                    // a step of each driver batch, the helpers walking on across batches
                    "SELECT t.id, h.offset, u.id FROM t HORIZON JOIN u ON (k) LIST (0s) AS h",
                    "SELECT t.id, h.offset, u.id FROM t HORIZON JOIN u ON (k) LIST (-1s, 0s, 1s) AS h",
                    // 41 offsets fit 1_598 rows into the match buffers, so a batch holds two steps, and the second
                    // resumes the sweep of the first
                    "SELECT t.id, h.offset, u.id FROM t HORIZON JOIN u ON (k) RANGE FROM -20s TO 20s STEP 1s AS h"
            }) {
                final StringSink plan = new StringSink();
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                TestUtils.assertContains(plan, "Ordered Gather");
                assertParallelMatchesLegacy(compiler, context, sql);
            }
        });
    }

    @Test
    public void testHorizonJoinReleasesPausedStep() throws Exception {
        // the first wait of the consumer must be the step's, not that of a read
        readOnTheDriver();
        assertMemoryLeak(() -> {
            createLiveViewWithLead(9_000);
            execute("CREATE TABLE probe AS (SELECT x id, ('k' || (x % 7))::SYMBOL g, '2026-05-12T00:00:02'::TIMESTAMP + x * 230_000 ts "
                    + "FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT p.id, h.offset, r.x FROM probe p HORIZON JOIN (lv WHERE x > 0 AND test_latched_counter()) r ON (g) "
                    + "LIST (0s, 1s) AS h";
            final StringSink expected = new StringSink();
            printSql(sql, expected);
            final ConcurrentLinkedQueue<Runnable> wakes = new ConcurrentLinkedQueue<>();
            final AtomicBoolean isPausing = new AtomicBoolean(true);
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record rec, int count) {
                    if (isPausing.get() && TaskWait.current() != null) {
                        throw deferredWait(wakes);
                    }
                    return true;
                }
            });
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final TaskWait.Sink previous = TaskWait.enter(wait -> {
            });
            try (RecordCursorFactory factory = select(sql)) {
                // the consumer stops while the step waits for a slave read, whose wait never becomes ready, then the
                // plan runs again in full
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    Assert.assertEquals(ResultBatch.Status.PENDING, result.poll());
                    Assert.assertFalse(wakes.isEmpty());
                }
                isPausing.set(false);
                TaskWait.enter(previous);
                assertFactory(expected, factory);
            } finally {
                TaskWait.enter(previous);
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testHorizonJoinResumesStepAfterPendingRead() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades AS (SELECT x id, (x % 7)::STRING::SYMBOL sym, x % 20 qty, timestamp_sequence(0, 100_000) ts "
                    + "FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE prices AS (SELECT x id, (x % 5)::STRING::SYMBOL sym, x price, timestamp_sequence(0, 37_000) ts "
                    + "FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            // the predicate reads id, the LONG first column the paused rows are chosen by, which a window read late
            // would read after it
            final String master = "(trades WHERE qty > 10 AND id > 0 AND test_latched_counter()) t";
            final String[] queries = {
                    // a read of the master pauses the step of the slave sweeps
                    "SELECT t.id, h.offset, p.price FROM " + master + " HORIZON JOIN prices p ON (sym) LIST (0s, 1s) AS h",
                    "SELECT t.id, h.offset, h.timestamp, p.price, q.price FROM " + master + " HORIZON JOIN prices p ON (sym) "
                            + "HORIZON JOIN prices q LIST (-1s, 0s, 3s) AS h",
                    // the master reads id, the LONG first column the paused rows are chosen by
                    "SELECT count(), sum(p.price), sum(t.id) FROM " + master + " HORIZON JOIN prices p ON (sym) LIST (0s, 1s) AS h",
                    // a read of the filtered slave pauses the lookup; the slave reads id, the LONG first column the paused
                    // rows are chosen by
                    "SELECT t.id, h.offset, p.price, p.id FROM trades t HORIZON JOIN (prices WHERE test_latched_counter()) p ON (sym) "
                            + "LIST (0s, 1s) AS h WHERE t.qty > 10"
            };
            for (String sql : queries) {
                for (int period : new int[]{2, 997, 2_049, 4_093}) {
                    assertPendingMatchesLegacy(sql, period);
                }
            }
        });
    }

    @Test
    public void testHorizonJoinResumesStepAfterPendingSlaveRead() throws Exception {
        assertMemoryLeak(() -> {
            createLiveViewWithLead(9_000);
            execute("CREATE TABLE probe AS (SELECT x id, ('k' || (x % 7))::SYMBOL g, '2026-05-12T00:00:02'::TIMESTAMP + x * 230_000 ts "
                    + "FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            // the filter of a live view stays in the slave pipeline, where it pauses the reads of the step's preparation
            final String slave = "(lv WHERE x > 0 AND test_latched_counter())";
            final String[] queries = {
                    "SELECT p.id, h.offset, r.x FROM probe p HORIZON JOIN " + slave + " r ON (g) LIST (0s, 1s) AS h",
                    "SELECT p.id, h.offset, r.x, q.x FROM probe p HORIZON JOIN " + slave + " r ON (g) HORIZON JOIN " + slave
                            + " q LIST (-1s, 0s, 3s) AS h"
            };
            for (String sql : queries) {
                for (int period : new int[]{7, 997, 2_049}) {
                    assertPendingMatchesLegacy(sql, period);
                }
            }
        });
    }

    @Test
    public void testHorizonJoinRightFilterErrorsFollowMatches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x, (x = 7)::INT k, x::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x, (x = 7)::INT k, x::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            final String join = " HORIZON JOIN (s WHERE (CASE WHEN x = 7 THEN 1000 ELSE x END)::DECIMAL(2,0) > 0) s";
            final String prefix = "1\t1\n2\t2\n3\t3\n4\t4\n5\t5\n6\t6\n";
            final String error = "inconvertible value: 1000 [LONG -> DECIMAL(2,0)]";
            final String select = "SELECT m.x, s.x FROM m";
            final String keyed = " ON (k) LIST (0U) AS h";
            final String unmatched = "SELECT m.x, s.x FROM (m WHERE k = 0) m" + join + keyed;
            assertJoinMatchesLegacy(unmatched);
            assertSameRandomResult(select + " HORIZON JOIN (s WHERE rnd_double() > 0.4) s" + keyed);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertRowsBeforeError(select + join + keyed, prefix, error);
                assertRowsBeforeError(select + join + " LIST (0U) AS h", prefix, error);
                assertRowsBeforeError(select + join + " ON (k) LIST (0U, 6U) AS h",
                        "1\t1\n1\t6\n2\t2\n2\t8\n3\t3\n3\t9\n4\t4\n4\t10\n5\t5\n5\t10\n6\t6\n6\t10\n", error);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testHorizonJoinSharesRightFramesAcrossDrivers() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE m AS (SELECT x id, (x % 3)::STRING::SYMBOL k, timestamp_sequence(0, 1_000_000) ts "
                    + "FROM long_sequence(9000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE s AS (SELECT x id, (x % 5)::STRING::SYMBOL k, x::VARCHAR v, "
                    + "timestamp_sequence(10_000_000, 1_000_000) ts FROM long_sequence(9000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            context.changePageFrameSizes(512, 512);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                final String from = " FROM m HORIZON JOIN s ON (k) HORIZON JOIN s r LIST (-15s, 0s, 45s) AS h";
                final String sql = "SELECT m.id, m.k, s.k, s.v, r.id, h.offset" + from;
                context.setQueryEngine(QueryEngine.BATCH);
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
                Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains("Horizon Join") && line.endsWith("4 |")));
                assertParallelMatchesLegacy(compiler, context, sql);
                engine.execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '1970-01-01T00'", context);
                assertParallelMatchesLegacy(compiler, context, sql);
                assertParallelMatchesLegacy(compiler, context, "SELECT m.k, first(s.v), last(r.id), count(s.id)" + from + " ORDER BY m.k");
            } finally {
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testHorizonJoinTimestampsAtTheTypeLimits() throws Exception {
        assertMemoryLeak(() -> {
            // the largest table timestamps, 2261-12-31 in nanoseconds and 9999-12-31 in microseconds, with an offset
            // to the largest timestamp of the type
            final String[][] cases = {
                    {"TIMESTAMP_NS", "9_214_646_399_999_999_996", "9_214_646_399_999_999_999", "9_214_646_399_999_999_995",
                            "-1n, 0n, 8_725_636_854_775_808n", "0n, 8_725_636_854_775_809n"},
                    {"TIMESTAMP", "253_402_300_799_999_996", "253_402_300_799_999_999", "253_402_300_799_999_995",
                            "-1U, 0U, 8_969_969_736_054_775_808U", "0U, 8_969_969_736_054_775_809U"}
            };
            for (String[] c : cases) {
                execute("CREATE TABLE m (id INT, ts " + c[0] + ") TIMESTAMP(ts) PARTITION BY YEAR");
                execute("CREATE TABLE s (v INT, ts " + c[0] + ") TIMESTAMP(ts) PARTITION BY YEAR");
                execute("INSERT INTO m VALUES (1, " + c[1] + "::" + c[0] + "), (2, " + c[2] + "::" + c[0] + ")");
                execute("INSERT INTO s VALUES (10, " + c[3] + "::" + c[0] + ")");
                // the last horizon is the largest timestamp
                assertJoinMatchesLegacy("SELECT m.id, h.offset, h.timestamp, s.v FROM m HORIZON JOIN s s LIST (" + c[4] + ") AS h");
                // one past it overflows on both engines
                final String overflow = "SELECT m.id, h.offset, h.timestamp, s.v FROM m HORIZON JOIN s s LIST (" + c[5] + ") AS h";
                final String expected = failure(overflow);
                TestUtils.assertContains(expected, "horizon timestamp overflow");
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    TestUtils.assertEquals(expected, failure(overflow));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                execute("DROP TABLE m");
                execute("DROP TABLE s");
            }
        });
    }

    @Test
    public void testHorizonJoinUnderTheAggregatesOfASubQuery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (v LONG, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES ('a', 2), ('a', 4), ('b', 5)");
            execute("INSERT INTO s VALUES (10, 'a', 1), (30, 'a', 3), (40, 'b', 4), (null, 'a', 6), (70, 'b', 7)");
            final String rows = "(SELECT m.k AS name, s.v AS value FROM m HORIZON JOIN s ON (k) LIST (-1U, 0U, 2U) AS h)";
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertQuery("SELECT name, count() c, sum(value) t FROM " + rows + " ORDER BY name").noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        name\tc\tt
                        a\t6\t110
                        b\t3\t150
                        """);
                assertQuery("SELECT name, count() c, sum(value) t FROM " + rows + " GROUP BY ROLLUP(name) ORDER BY name").noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        name\tc\tt
                        \t9\t260
                        a\t6\t110
                        b\t3\t150
                        """);
                assertQuery("SELECT count() c, sum(value) t FROM " + rows).noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        c\tt
                        9\t260
                        """);
                // a column of the join under two names
                final String repeated = "(SELECT m.k AS a, m.k AS b, s.v AS value FROM m HORIZON JOIN s ON (k) LIST (-1U, 0U, 2U) AS h)";
                assertQuery("SELECT a, b, count() c, sum(value) t FROM " + repeated + " ORDER BY a").noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        a\tb\tc\tt
                        a\ta\t6\t110
                        b\tb\t3\t150
                        """);
                assertQuery("SELECT b, count(a) c FROM " + repeated + " ORDER BY b").noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        b\tc
                        a\t6
                        b\t3
                        """);
                // a value that reads another one by its name
                final String computed = "(SELECT m.k AS name, s.v + 1 AS next, next * 2 AS twice FROM m HORIZON JOIN s ON (k) LIST (-1U, 0U, 2U) AS h)";
                assertQuery("SELECT name, sum(next) n, sum(twice) t FROM " + computed + " ORDER BY name").noLeakCheck().noRandomAccess().sizeMayVary().returns("""
                        name\tn\tt
                        a\t115\t230
                        b\t153\t306
                        """);
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testHorizonParallelDriversJoinOffsetsOfAnySpan() throws Exception {
        // 50_000 rows over 4_999.9s: offsets 1_311s apart span 13_110 of them, more than a batch or a morsel holds, and
        // the drivers join them as those next to each other
        runParallel(4, (engine, compiler, context) -> {
            for (String ddl : HORIZON_PARALLEL_TABLES) {
                engine.execute(ddl, context);
            }
            try (SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext())) {
                for (String[] shape : new String[][]{
                        {"LIST (0s, 1s, 2s, 3s, 1310s)", "s s ON (k)", "s s"},
                        {"LIST (0s, 1s, 2s, 3s, 1311s)", "s s ON (k)", "s s"},
                        {"RANGE FROM -1m TO 1m STEP 1s", "s s ON (k)", "s s"},
                        {"LIST (-1s, 1s)", "s s ON (k)", "s s"},
                        {"LIST (0s, 1s, 2s, 3s, 655s)", "s s ON (k) HORIZON JOIN s r"},
                        {"LIST (0s, 1s, 2s, 3s, 656s)", "s s ON (k) HORIZON JOIN s r"}
                }) {
                    for (int slaves = 1; slaves < shape.length; slaves++) {
                        final String sql = "SELECT m.id, h.offset, s.id FROM m HORIZON JOIN " + shape[slaves] + " " + shape[0] + " AS h";
                        assertPlanLine(compiler, context, sql, "Horizon Join", 4);
                        final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                        TestUtils.assertEquals(sql, expected, printRows(compiler, context, sql, QueryEngine.BATCH));
                        TestUtils.assertEquals(sql, expected, printRows(compiler, serial, sql, QueryEngine.BATCH));
                    }
                }
            }
        });
    }

    @Test
    public void testHorizonParallelLookupsSearchKeysTheSlaveLacksOnce() throws Exception {
        // the odd keys of m, half of its 2_000 keys, have no row in s, which starts 20_000 rows before m: the first
        // search of an odd key by a driver reads back to the start of s. The driver then knows the last row of every key
        // it read, so the search of the next odd key does not read them again: a driver reads each row of s about once.
        // A search of each odd key back to the start of s would read about 80 million rows
        runParallel(4, (engine, compiler, context) -> {
            for (String ddl : HORIZON_PARALLEL_TABLES) {
                engine.execute(ddl, context);
            }
            context.changePageFrameSizes(5_000, 5_000);
            try {
                for (String[] shape : new String[][]{
                        {"SELECT m.id, h.offset, s.id FROM m HORIZON JOIN s ON (k) LIST (1s) AS h", "Horizon Join"},
                        {"SELECT m.id, s.id FROM m ASOF JOIN s ON (k)", "Asof Join"}
                }) {
                    final String sql = shape[0];
                    assertPlanLine(compiler, context, sql, shape[1], 4);
                    final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        final StringSink rows = new StringSink();
                        final PlanAnalysis evidence = memoryFloorRows(factory, context, 0, rows);
                        Assert.assertNotNull(sql, evidence);
                        TestUtils.assertEquals(sql, expected, rows);
                        final long morsels = evidence.getMetric(PlanAnalysis.Metric.MORSELS);
                        Assert.assertTrue(sql + ": " + morsels, morsels > 4);
                        final long searchedRows = evidence.getMetric(PlanAnalysis.Metric.SEARCHED_ROWS);
                        // the first search of an odd key reads at least the 20_000 rows of s before m
                        Assert.assertTrue(sql + ": " + searchedRows, searchedRows >= HORIZON_PARALLEL_SLAVE_ROWS / 2);
                        // each driver, those of 4 workers and that of the query's thread, learns the rows of s once, whichever
                        // morsels it gets; beside that, a batch reads the rows of s among its own, and the block before them
                        Assert.assertTrue(sql + ": " + searchedRows, searchedRows <= (5 + 2) * HORIZON_PARALLEL_SLAVE_ROWS);
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testHorizonParallelMatchesSerialSweepAndReference() throws Exception {
        // the drivers of a parallel HORIZON JOIN return the rows of the serial sweep, of legacy and of a plain query of
        // an ASOF JOIN per offset, over frames of 1_000 rows, hourly partitions whose boundaries the horizons cross, a
        // native slave and its Parquet copy, keyed with keys the slave lacks and by time alone
        runParallel(4, (engine, compiler, context) -> {
            for (String ddl : HORIZON_PARALLEL_TABLES) {
                engine.execute(ddl, context);
            }
            engine.execute("CREATE TABLE sp AS (SELECT * FROM s) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("ALTER TABLE sp CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            context.changePageFrameSizes(1_000, 1_000);
            try (SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext())) {
                serial.changePageFrameSizes(1_000, 1_000);
                for (String slave : new String[]{"s", "sp"}) {
                    for (String keys : new String[]{" ON (k)", ""}) {
                        final String sql = "SELECT m.id, h.offset h_offset, s.id sid FROM m HORIZON JOIN " + slave + " s" + keys + " LIST (-1s, 0s, 1s) AS h";
                        final StringBuilder reference = new StringBuilder("SELECT * FROM (");
                        for (int offset = -1; offset <= 1; offset++) {
                            if (offset > -1) {
                                reference.append(" UNION ALL ");
                            }
                            reference.append("SELECT t.id, ").append(offset * 1_000_000L).append("L h_offset, s.id sid FROM (SELECT * FROM (SELECT id, k, dateadd('s', ")
                                    .append(offset).append(", ts) ts FROM m) TIMESTAMP(ts)) t ASOF JOIN ").append(slave).append(" s").append(keys);
                        }
                        reference.append(") ORDER BY id, h_offset");
                        assertPlanLine(compiler, context, sql, "Horizon Join", 4);
                        final String expected = printRows(compiler, context, reference.toString(), QueryEngine.LEGACY);
                        TestUtils.assertEquals(sql, expected, printRows(compiler, serial, sql, QueryEngine.BATCH));
                        TestUtils.assertEquals(sql, expected, printRows(compiler, context, sql, QueryEngine.BATCH));
                        assertParallelMatchesLegacy(compiler, context, sql);
                    }
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testHorizonStepCarriesRowsAcrossBatches() throws Exception {
        assertMemoryLeak(() -> {
            // 30_000 master rows 100ms apart over 15 batches, whose window copies VARCHAR, STRING and SYMBOL columns as it
            // moves its rows. Key 4 has no slave row before 1_434.05s: the seventh batch ends at 1_433.5s, where the
            // window keeps its rows from 1_428.6s on, and the horizons at 3s of its rows of key 4 from 1_431.3s on
            // match slave rows of key 4 that the next step reads
            execute("CREATE TABLE m AS (SELECT x id, ('k' || x % 23)::VARCHAR vc, ('s' || x % 7)::STRING st, (x % 5)::STRING::SYMBOL k, "
                    + "timestamp_sequence('2024-01-01', 100_000) ts FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE s AS (SELECT x id, (CASE WHEN x < 38_508 THEN x % 4 ELSE x % 5 END)::STRING::SYMBOL k, "
                    + "x * 3 v, timestamp_sequence('2023-12-31T23:59:50', 37_500) ts FROM long_sequence(80_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            // the latest rows of a slave with Parquet partitions are copies, which compact while matches of the window
            // refer to them
            execute("CREATE TABLE sp AS (SELECT * FROM s) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("ALTER TABLE sp CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            final String copied = "sp";
            final String[] queries = {
                    "SELECT m.id, m.vc, m.st, m.k, h.offset, s.v FROM m HORIZON JOIN " + copied + " s ON (k) LIST (-2s, 0s, 3s) AS h",
                    "SELECT m.id, h.offset, h.timestamp, s.v FROM m HORIZON JOIN " + copied + " s LIST (-2s, 0s, 3s) AS h",
                    // the latest rows of a table scan are its row ids
                    "SELECT m.id, m.k, h.offset, s.v FROM m HORIZON JOIN s ON (k) LIST (-2s, 0s, 3s) AS h",
                    // a pipeline slave and a frame lookup share the window
                    "SELECT m.id, m.vc, h.offset, s.v, q.id FROM (m WHERE id % 7 <> 0) m HORIZON JOIN " + copied + " s ON (k) "
                            + "HORIZON JOIN (s WHERE v % 3 = 0) q ON (k) LIST (-1s, 4s) AS h",
                    // 121 offsets fill the window with 541 rows, 54s of the 120s span: no row completes before the
                    // window is full, so each full window matches all its horizons and the next starts over
                    "SELECT m.id, h.offset, s.v, q.id FROM (m WHERE id < 6_000) m HORIZON JOIN " + copied + " s ON (k) "
                            + "HORIZON JOIN (s WHERE v % 3 = 0) q ON (k) RANGE FROM -1m TO 1m STEP 1s AS h",
                    // 41 offsets fill the window with 799 rows, 80s against the 40s span, so full windows complete rows
                    "SELECT m.id, h.offset, s.v FROM m HORIZON JOIN " + copied + " s ON (k) RANGE FROM -20s TO 20s STEP 1s AS h"
            };
            for (String sql : queries) {
                assertJoinMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testHorizonStepDefersSlaveErrorAcrossBatches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x id, (x % 2)::INT k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE s AS (SELECT x id, (x % 2)::INT k, (x * 100_000)::TIMESTAMP ts FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            // the filter of slave row 35_800, at 3_580s, fails: the match of no row but the horizon at -10s of master
            // row 3_590, the other horizon at 3_580s being that of the missing row 3_570; the rows before it match as
            // without the filter. The second master batch ends at row 3_599, where the window keeps the rows from 3_580
            // on, whose horizons at 10s lie after the bound, and drops the 3_578 rows before them
            final String filter = "(s WHERE (CASE WHEN id = 35_800 THEN 1000 ELSE 1 END)::DECIMAL(2,0) > 0) s";
            for (String condition : new String[]{" ON (k)", ""}) {
                final String sql = "SELECT m.id, h.offset, s.id FROM (m WHERE id <> 3_570) m HORIZON JOIN %s" + condition + " LIST (-10s, 10s) AS h";
                final StringSink unfiltered = new StringSink();
                printSql(sql.replace("%s", "s s"), unfiltered);
                final String rows = unfiltered.toString();
                final int failing = rows.lastIndexOf('\n', rows.indexOf("\t35800\n")) + 1;
                final String expected = rows.substring(rows.indexOf('\n') + 1, failing) + "error: inconvertible value: 1000 [INT -> DECIMAL(2,0)]\n";
                Assert.assertTrue(rows.startsWith("3590\t-10000000\t35800\n", failing));
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory batch = select(sql.replace("%s", filter))) {
                    final StringSink actual = new StringSink();
                    printRowsBeforeError(batch, actual);
                    TestUtils.assertEquals(sql, expected, actual);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testHorizonStepResumesSearchesAcrossBatches() throws Exception {
        assertMemoryLeak(() -> {
            // the master's 20_000 rows, a second apart, arrive in 12 batches of up to 2_048 rows, two per partition
            execute("CREATE TABLE m AS (SELECT x id, (x % 2)::STRING::SYMBOL k, (x % 1_000)::INT g, (x * 1_000_000)::TIMESTAMP ts "
                    + "FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE s AS (SELECT x id, (x % 2)::STRING::SYMBOL k, (x % 1_000)::INT g, (x * 100_000)::TIMESTAMP ts "
                    + "FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String slave = " HORIZON JOIN (s WHERE test_latched_counter()) s";
            // the walk of an offset goes on from batch to batch and filters no slave row twice, with keys, too: a walk that
            // started over at a batch would filter the rows of the keys that it looks for again
            for (String sql : new String[]{
                    "SELECT m.id, h.offset, s.id FROM m m" + slave + " LIST (-10s, 10s) AS h",
                    "SELECT m.id, h.offset, s.id FROM m m" + slave + " ON (k) LIST (-10s, 10s) AS h",
                    "SELECT m.id, h.offset, s.id FROM m m" + slave + " ON (g) LIST (-10s, 10s) AS h",
                    "SELECT m.id, h.offset, s.id FROM (m WHERE id % 3 <> 0) m" + slave + " ON (g) LIST (-10s, 10s) AS h"
            }) {
                assertHorizonStepFilterCount(sql, 200_000);
            }
        });
    }

    @Test
    public void testJoinChainCoverageExplainNamesWhyAMarkoutRunsOnOneDriver() throws Exception {
        // document 22, section 4: where the query has four drivers, a step that keeps its rows on one driver says why:
        // a markout, which merges the offsets of its rows. A RIGHT or FULL step, with keys or without, and the OUTER CROSS
        // step after it, which reads its marks, run in the drivers, and so does the probe of an input that waits for WAL,
        // which one driver builds. An UNNEST of rows with symbols that their input computes keeps its rows in the drivers. The rows
        // equal legacy's
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE a (x INT)", context);
            engine.execute("CREATE TABLE b (x INT)", context);
            engine.execute("CREATE TABLE c (x INT)", context);
            engine.execute("INSERT INTO a VALUES (1), (2)", context);
            engine.execute("INSERT INTO b VALUES (1), (3)", context);
            engine.execute("INSERT INTO c VALUES (1), (2), (4)", context);
            engine.execute("CREATE TABLE m AS (SELECT x id, (x * 3)::TIMESTAMP ts FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, timestamp_sequence('2024-01-01', 60_000_000L) ts FROM long_sequence(2_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT (x * 10)::INT v FROM long_sequence(10))", context);
            // {query, its rows, then each operation and why it runs on one driver, or null}; the OUTER CROSS step joins b to each row
            // the step before it does not NULL-extend on a's side, and the NULL row of b to each other row
            final String[][] steps = {
                    {"SELECT a.x ax, b.x bx, c.x cx FROM a, b RIGHT JOIN c ON c.x = a.x ORDER BY cx, ax, bx", """
                            ax\tbx\tcx
                            1\t1\t1
                            1\t3\t1
                            2\t1\t2
                            2\t3\t2
                            null\tnull\t4
                            """, "Hash Right Join", null, "Outer Cross Join", null},
                    {"SELECT a.x ax, b.x bx, c.x cx FROM a, b FULL JOIN c ON c.x = a.x + 1 ORDER BY cx, ax, bx", """
                            ax\tbx\tcx
                            2\t1\tnull
                            2\t3\tnull
                            null\tnull\t1
                            1\t1\t2
                            1\t3\t2
                            null\tnull\t4
                            """, "Hash Full Join", null, "Outer Cross Join", null},
                    {"SELECT a.x ax, b.x bx, c.x cx FROM a, b FULL JOIN c ON c.x > a.x + 2 ORDER BY cx, ax, bx", """
                            ax\tbx\tcx
                            2\t1\tnull
                            2\t3\tnull
                            null\tnull\t1
                            null\tnull\t2
                            1\t1\t4
                            1\t3\t4
                            """, "Nested Loop Full Join", null, "Outer Cross Join", null},
                    {"SELECT a.x ax, b.x bx, c.x cx FROM a, b RIGHT JOIN c ON c.x > a.x ORDER BY cx, ax, bx", """
                            ax\tbx\tcx
                            null\tnull\t1
                            1\t1\t2
                            1\t3\t2
                            1\t1\t4
                            1\t3\t4
                            2\t1\t4
                            2\t3\t4
                            """, "Nested Loop Right Join", null, "Outer Cross Join", null},
                    {"SELECT /*+ markout_horizon(m o) */ m.id, o.x, m.ts + o.x ht FROM m CROSS JOIN (SELECT x FROM long_sequence(7)) o ORDER BY m.ts + o.x",
                            null, "Markout Horizon Join", "runs on one driver as it merges the offsets of its rows in timestamp order"},
                    {"SELECT t.id, u.v FROM t CROSS JOIN (SELECT * FROM u WHERE v > 0 OR wait_wal_table('u')) u", null, "Cross Join", null},
                    {"SELECT t.id, u.v FROM t LEFT JOIN (SELECT * FROM u WHERE v > 0 OR wait_wal_table('u')) u ON t.id < u.v", null, "Nested Loop Left Join", null}
            };
            for (String[] step : steps) {
                final String plan = explainBatch(compiler, context, step[0]);
                for (int i = 2; i < step.length; i += 2) {
                    if (step[i + 1] != null) {
                        assertJoinChainCoverageNote(plan, step[i], step[i + 1]);
                    } else {
                        Assert.assertEquals(plan, 1, countPlanLines(plan, step[i], 4));
                    }
                }
                if (step[1] != null) {
                    TestUtils.assertEquals(step[0], step[1], printRows(compiler, context, step[0], QueryEngine.BATCH));
                }
                assertParallelMatchesLegacy(compiler, context, step[0]);
            }
            final String symbols = "SELECT t.id, t.s, e.x FROM (SELECT id, (id % 3)::STRING::SYMBOL s FROM t) t, UNNEST(ARRAY[t.id::DOUBLE, -t.id::DOUBLE]) e(x)";
            final String plan = explainBatch(compiler, context, symbols);
            Assert.assertEquals(plan, 1, countPlanLines(plan, "Unnest", 4));
            TestUtils.assertNotContains(plan, "runs on one driver");
            assertParallelMatchesLegacy(compiler, context, symbols);
        });
    }

    @Test
    public void testJoinChainFrameLookupsOverDerivedLeftRowsRunInDrivers() throws Exception {
        // document 22, section 4: the rows an ASOF or LT step reads from a subquery, a filter without parallel support
        // or a SAMPLE BY reach it in timestamp order, as the planner requires of a time series join's left side, and a
        // fan-out hands each of four drivers its batches in that order, so the step looks its matches up by time frame
        // in four drivers behind one gather; the rows come in legacy's order, with the equal timestamps of r. The
        // drivers share the dictionary of a SYMBOL the left rows compute.
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, timestamp_sequence('2024-01-01', 20_000_000L) ts"
                    + " FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE r AS (SELECT (x % 7)::INT k, x v, timestamp_sequence('2024-01-01', 33_000_000L) ts FROM long_sequence(1_200)"
                    + " UNION ALL SELECT (x % 7)::INT k, -x v, timestamp_sequence('2024-01-01', 33_000_000L) ts FROM long_sequence(1_200))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            registerRowObserver(engine, "serial_id", false, v -> v);
            context.changePageFrameSizes(128, 128);
            try {
                // {chain, the lookup in four drivers, the order that the gather restores}
                final String[][] chains = {
                        {"SELECT a.id, r.v FROM (SELECT * FROM t LIMIT 2_500) a ASOF JOIN r ON (k)", "Asof Join Frame Lookup", "input"},
                        {"SELECT a.id, r.v FROM (SELECT * FROM t WHERE serial_id(id) % 5 <> 0) a LT JOIN r ON (k) TOLERANCE 40s", "Lt Join Frame Lookup", "input"},
                        // legacy's layout of the keys of a bucket depends on its workers, so the subquery sorts them
                        {"SELECT a.ts, a.k, a.s, r.v FROM (SELECT ts, k, sum(id) s FROM t SAMPLE BY 10m ORDER BY ts, k) a ASOF JOIN r ON (k)",
                                "Asof Join Frame Lookup", "sort"},
                        {"SELECT a.id, r.v FROM (SELECT * FROM t WHERE serial_id(id) > 0) a ASOF JOIN r", "Asof Join Frame Lookup", "input"},
                        {"SELECT a.id, a.ks, r.v FROM (SELECT id, k, (k % 3)::STRING::SYMBOL ks, ts FROM t LIMIT 2_500) a ASOF JOIN r ON (k)", "Asof Join Frame Lookup", "input"}
                };
                for (String[] chain : chains) {
                    final String sql = chain[0];
                    final String plan = explainBatch(compiler, context, sql);
                    Assert.assertEquals(plan, 1, countPlanLines(plan, chain[1], 4));
                    TestUtils.assertContains(plan, "restores " + chain[2] + " order");
                    TestUtils.assertNotContains(plan, "Sweep");
                    assertParallelMatchesLegacy(compiler, context, sql);
                    assertParallelMatchesLegacy(compiler, context, sql + " LIMIT 9");
                    assertParallelMatchesLegacy(compiler, context, sql + " LIMIT -9");
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
                engine.getFunctionFactoryCache().getFactories().remove("serial_id");
            }
        });
    }

    @Test
    public void testJoinChainTimeFrameLookupsMatchSymbolKeysOfEitherDictionary() throws Exception {
        // a time-frame lookup in the drivers of t's scan and behind a fan-out after a step on one driver matches SYMBOL
        // keys by their text, r's dictionary holding the keys in another order and a key t lacks, NULL keys included
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, CASE WHEN x % 11 = 0 THEN NULL ELSE 'k' || (x % 5) END::SYMBOL s,"
                    + " timestamp_sequence('2024-01-01', 20_000_000L) ts FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT (x % 5)::INT k, (x * 10)::INT v FROM long_sequence(10))", context);
            engine.execute("CREATE TABLE r AS (SELECT CASE WHEN x % 13 = 0 THEN NULL ELSE 'k' || (6 - x % 7) END::SYMBOL s, x w,"
                    + " timestamp_sequence('2024-01-01', 33_000_000L) ts FROM long_sequence(900)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            registerRowObserver(engine, "serial_id", false, v -> v);
            context.changePageFrameSizes(128, 128);
            try {
                final String[][] chains = {
                        {"SELECT t.id, t.s, u.v, r.w, r.s FROM t JOIN u ON t.k = u.k ASOF JOIN r ON (s)", "Asof Join Frame Lookup"},
                        {"SELECT t.id, t.s, u.v, r.w, r.s FROM t LEFT JOIN u ON t.k = u.k AND serial_id(u.v + t.id) > 0 LT JOIN r ON (s) TOLERANCE 2m",
                                "Lt Join Frame Lookup"}
                };
                for (String[] chain : chains) {
                    final String sql = chain[0];
                    final String plan = explainBatch(compiler, context, sql);
                    Assert.assertEquals(plan, 1, countPlanLines(plan, chain[1], 4));
                    assertParallelMatchesLegacy(compiler, context, sql);
                    assertParallelMatchesLegacy(compiler, context, sql + " LIMIT -5");
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
                engine.getFunctionFactoryCache().getFactories().remove("serial_id");
            }
        });
    }

    @Test
    public void testJoinRowsHorizonStepEndsAtABatchWhenItsReadCanPause() throws Exception {
        // a step of a serial HORIZON JOIN ends at the end of its master batch, whether or not the read of the next batch
        // can pause, so its rows reach the consumer before that read starts, and the next step resumes the frame
        // lookup's search. Read explicitly, the scan of the master waits under the task wait for its first read, which the read pool holds
        // until the cursor returns with saved state, and the cursor resumes once the read completes
        final AtomicBoolean isHolding = new AtomicBoolean();
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicBoolean isGuardFired = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long read(long fd, long buf, long size, long offset) {
                if (Thread.currentThread().getName().startsWith(FileReadPool.WORKER_NAME_PREFIX) && isHolding.compareAndSet(true, false)) {
                    try {
                        isGuardFired.set(!release.await(60, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return super.read(fd, buf, size, offset);
            }
        };
        assertMemoryLeak(ff, () -> {
            // the read pool starts again with the files facade of the test
            engine.clear();
            execute("CREATE TABLE m AS (SELECT x id, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE s AS (SELECT x id, (x * 100_000)::TIMESTAMP ts FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String sql = "SELECT m.id, h.offset, r.id FROM (m WHERE test_latched_counter()) m HORIZON JOIN (s WHERE id > 0) r LIST (-1s, 1s) AS h";
            for (boolean canPause : new boolean[]{true, false}) {
                final long[] delivered = new long[1];
                final long[] deliveredAtRead = {-1};
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        // the filter of the first row of the master's second batch
                        if (count == BatchRuntime.BATCH_ROW_COUNT + 1) {
                            deliveredAtRead[0] = delivered[0];
                        }
                        return true;
                    }
                });
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                final AtomicReference<TaskWait> registered = new AtomicReference<>();
                final TaskWait.Sink previous = canPause ? TaskWait.enter(registered::set) : null;
                isHolding.set(canPause);
                int readWaits = 0;
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    try {
                        while (true) {
                            try {
                                if (!cursor.hasNext()) {
                                    break;
                                }
                            } catch (QueryPendingException e) {
                                final TaskWait wait = registered.getAndSet(null);
                                Assert.assertNotNull(wait);
                                Assert.assertFalse(wait instanceof TaskWalWait);
                                readWaits++;
                                final CountDownLatch fired = new CountDownLatch(1);
                                wait.arm(fired::countDown);
                                release.countDown();
                                Assert.assertTrue(fired.await(60, TimeUnit.SECONDS));
                                continue;
                            }
                            delivered[0]++;
                        }
                    } finally {
                        // the cursor's close waits for the held read
                        isHolding.set(false);
                        release.countDown();
                    }
                } finally {
                    if (canPause) {
                        TaskWait.enter(previous);
                    }
                    TestLatchedCounterFunctionFactory.reset(null);
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                Assert.assertEquals(6_000, delivered[0]);
                // the two horizons of each row of the first batch
                Assert.assertEquals(2 * BatchRuntime.BATCH_ROW_COUNT, deliveredAtRead[0]);
                // the cursor waited for the held read
                Assert.assertEquals(canPause && isExplicitRead(), readWaits > 0);
            }
            Assert.assertFalse(isGuardFired.get());
        });
    }

    @Test
    public void testLocatorAsofSlaveRowErrorReachesTheMasterRowsItJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x, (x * 10)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x, (x * 10 - 1)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE sk AS (SELECT x, (x % 3)::DECIMAL(2,0) k, rpad(x::VARCHAR, 40, 'q')::VARCHAR q, (x * 10 - 1)::TIMESTAMP ts "
                    + "FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            // the first slave row fails to project and is the one the first master row joins: the sweep keeps its error,
            // which ends the output at its first row, as legacy fails when it reads the value
            final String projected = "(SELECT ts, (CASE WHEN x = 1 THEN 1000 ELSE x END)::DECIMAL(2,0) v FROM s)";
            // the key of the first master row fails, which ends the output before its first row while the latest rows
            // read the slave's pages
            final String keyed = "SELECT m.x, s.q FROM (SELECT x, ts, (CASE WHEN x = 1 THEN 1000 ELSE x % 3 END)::DECIMAL(2,0) k FROM m) m "
                    + "ASOF JOIN (SELECT * FROM sk LIMIT 10) s ON (k)";
            final String[][] queries = {
                    {"SELECT m.x, s.v FROM m ASOF JOIN " + projected + " s", "error: inconvertible value: 1000 [LONG -> DECIMAL(2,0)]\n"},
                    {keyed, "error: inconvertible value: 1000 [LONG -> DECIMAL(2,0)]\n"},
                    // the master rows after the first join the rows after the failed one
                    {"SELECT m.x, s.v FROM (SELECT * FROM m WHERE x > 1) m ASOF JOIN " + projected + " s",
                            "2\t2\n3\t3\n4\t4\n5\t5\n6\t6\n7\t7\n8\t8\n9\t9\n10\t10\n"}
            };
            final StringSink rows = new StringSink();
            for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(queryEngine);
                try {
                    for (String[] query : queries) {
                        try (RecordCursorFactory factory = select(query[0])) {
                            for (int execution = 0; execution < 2; execution++) {
                                printRowsBeforeError(factory, rows);
                                TestUtils.assertEquals(queryEngine + ": " + query[0], query[1], rows);
                            }
                        }
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testMarkoutEmptyOffsetsAndZeroLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES (1, 0)");
            final String join = "SELECT /*+ markout_horizon(t o) */ t.id, o.x, t.ts + o.x ht "
                    + "FROM (m WHERE (id * 10000)::DECIMAL(2,0) > 0) t CROSS JOIN "
                    + "(SELECT x FROM long_sequence(%s)) o ORDER BY t.ts + o.x";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertRowsOnly(join.formatted(0), "id\tx\tht\n");
                final String tooManyOffsets = join.formatted(2147483648L);
                final StringSink plan = new StringSink();
                printSql("EXPLAIN " + tooManyOffsets, plan);
                TestUtils.assertContains(plan, "Markout Horizon Join");
                assertRowsOnly(tooManyOffsets + " LIMIT 0", "id\tx\tht\n");
                TestUtils.assertContains(failure(tooManyOffsets), "markout horizon offset count too large");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMarkoutJoinMergesOffsetStreams() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x id, (x * 3)::timestamp ts FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT /*+ markout_horizon(m o) */ m.id, o.x, m.ts + o.x ht FROM m "
                    + "CROSS JOIN (SELECT x FROM long_sequence(7)) o ORDER BY m.ts + o.x";
            assertJoinMatchesLegacy(sql);
            assertJoinMatchesLegacy(sql + " LIMIT -10");
        });
    }

    @Test
    public void testMarkoutKeepsOffsetsReadBeforePendingRead() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x id, (x * 1_000)::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts) PARTITION BY DAY");
            for (int period : new int[]{2, 997, 2_049, 4_093}) {
                assertPendingMatchesLegacy("SELECT /*+ markout_horizon(m o) */ m.id, o.x, m.ts + o.x ht FROM m "
                        + "CROSS JOIN (SELECT x FROM long_sequence(5_000) WHERE test_latched_counter()) o ORDER BY m.ts + o.x", period);
            }
        });
    }

    @Test
    public void testMarkoutLimitStopsAtMasterBatchBoundary() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (id LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO trades VALUES (1, 0), (2, 86400000000)");
            final String join = "SELECT /*+ markout_horizon(m o) */ m.id, o.x, m.ts + o.x ht "
                    + "FROM (trades WHERE id = 1 OR (id * 10000)::DECIMAL(2,0) > 0) m "
                    + "CROSS JOIN (SELECT x FROM long_sequence(1)) o ORDER BY m.ts + o.x";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink plan = new StringSink();
                printSql("EXPLAIN " + join, plan);
                TestUtils.assertContains(plan, "Markout Horizon Join");
                assertRowsOnly(join + " LIMIT 1", "id\tx\tht\n1\t1\t1970-01-01T00:00:00.000001Z\n");
                TestUtils.assertContains(failure(join), "inconvertible value");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMarkoutTiesAndTailAcrossBatches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, name VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES (1, 'first', 0), (2, null, 0)");
            final String sql = "SELECT /*+ markout_horizon(m o) */ id, name, o.x, m.ts + o.x ht FROM m "
                    + "CROSS JOIN (SELECT x FROM long_sequence(2051)) o ORDER BY m.ts + o.x";
            final String expected = "id\tname\tx\tht\n"
                    + "1\tfirst\t2049\t1970-01-01T00:00:00.002049Z\n2\t\t2049\t1970-01-01T00:00:00.002049Z\n"
                    + "1\tfirst\t2050\t1970-01-01T00:00:00.002050Z\n2\t\t2050\t1970-01-01T00:00:00.002050Z\n"
                    + "1\tfirst\t2051\t1970-01-01T00:00:00.002051Z\n2\t\t2051\t1970-01-01T00:00:00.002051Z\n";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertRowsOnly(sql + " LIMIT -6", expected);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRowAccessWindowJoinReadsEachSlaveLikeLegacy() throws Exception {
        // slave frames of up to 3_000 rows, so a window crosses the ranges of a frame and the frames of an hour; three
        // slave rows share each timestamp, so a bound falls inside a run of equal timestamps that ranges split
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 3_000);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x id, ('s' || (x % 4))::SYMBOL sym, (x % 3)::INT radius, timestamp_sequence(0, 7_000_000) ts "
                    + "FROM long_sequence(1_500)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE s AS (SELECT (x % 9)::INT v, ('s' || (x % 4))::SYMBOL sym, (x / 3 * 1_000_000)::TIMESTAMP ts "
                    + "FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("ALTER TABLE s CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T01'");
            // the frames of the table, and copies of the rows of interval scans, of all of them and of one hour
            for (String slave : new String[]{"s", "(SELECT * FROM s WHERE ts IN '1970-01-01')", "(SELECT * FROM s WHERE ts IN '1970-01-01T01')"}) {
                assertBatchMatchesLegacy("SELECT m.id, count() c, sum(r.v) v, last(r.sym) sym FROM m WINDOW JOIN " + slave
                        + " r RANGE BETWEEN 10 seconds PRECEDING AND m.radius seconds FOLLOWING EXCLUDE PREVAILING");
                assertBatchMatchesLegacy("SELECT m.id, count() c, sum(r.v) v FROM m WINDOW JOIN " + slave
                        + " r ON (r.sym = m.sym) RANGE BETWEEN 30 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING");
                assertBatchMatchesLegacy("SELECT m.id, first(r.v) f, count() c FROM m WINDOW JOIN " + slave
                        + " r ON (r.v > m.radius) RANGE BETWEEN 2 seconds PRECEDING AND 2 seconds FOLLOWING INCLUDE PREVAILING");
            }
        });
    }

    @Test
    public void testRowAccessWindowJoinSharedFramesMatchLegacy() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 3_000);
        runParallel(4, (engine, compiler, context) -> {
            // a master of 9_000 rows, which four drivers read
            engine.execute("CREATE TABLE m AS (SELECT x id, ('s' || (x % 4))::SYMBOL sym, timestamp_sequence(0, 1_100_000) ts "
                    + "FROM long_sequence(9_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE s AS (SELECT (x % 9)::INT v, ('s' || (x % 4))::SYMBOL sym, (x / 3 * 1_000_000)::TIMESTAMP ts "
                    + "FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("ALTER TABLE s CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T01'", context);
            final String sql = "SELECT m.id, count() c, sum(s.v) v, last(s.sym) sym FROM m WINDOW JOIN s ON (s.sym = m.sym) "
                    + "RANGE BETWEEN 10 seconds PRECEDING AND 2 seconds FOLLOWING INCLUDE PREVAILING";
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink plan = new StringSink();
            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
            context.setQueryEngine(QueryEngine.LEGACY);
            // the drivers of the master scan share the frames of the slave
            Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains("Window Join") && line.endsWith("4 |")));
            assertParallelMatchesLegacy(compiler, context, sql);
        });
    }

    @Test
    public void testSampleAndWindowJoinAggregateArgumentKernels() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t (ts timestamp, v long) timestamp(ts)");
            execute("insert into t values (0,-3),(1000000,-5)");
            bindVariableService.setLong("factor", 1);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final AtomicInteger getterCalls = new AtomicInteger();
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public void onScalarGet() {
                    getterCalls.incrementAndGet();
                }
            });
            final String argument = "sum(case when test_latched_counter() then abs(s.v * :factor) else 0L end) total";
            try (
                    RecordCursorFactory sample = select("select " + argument + ", count() n from t s sample by 1s fill(linear) align to first observation");
                    RecordCursorFactory window = select("select " + argument + ", count() n from t m window join t s "
                            + "range between 2 seconds preceding and current row exclude prevailing")
            ) {
                Assert.assertEquals("total\tn\n3\t1\n5\t1\n", print(sample));
                Assert.assertEquals("total\tn\n3\t1\n8\t2\n", print(window));
                bindVariableService.setLong("factor", -2);
                Assert.assertEquals("total\tn\n6\t1\n10\t1\n", print(sample));
                Assert.assertEquals("total\tn\n6\t1\n16\t2\n", print(window));
                Assert.assertEquals(10, TestLatchedCounterFunctionFactory.getCount());
                // an engine without a kernel of the counter calls its getter once for each row
                Assert.assertTrue("aggregate called a scalar getter", getterCalls.get() == 0 || getterCalls.get() == 10);
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSpliceJoinCapsRangesOnManyPartitionsAndHighWorkers() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 500);
        runParallel(4, (engine, compiler, context) -> {
            // 200 small hourly partitions (50 rows each = 10,000 rows per table): adjacent small
            // partitions must merge instead of spawning 200+ ranges.
            engine.execute("""
                    CREATE TABLE pm AS (
                        SELECT x id, (x % 32)::INT k,
                            ('2024-01-01'::TIMESTAMP + ((x - 1) / 50) * 3_600_000_000L + ((x - 1) % 50) * 1_000L)::TIMESTAMP ts
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE ps AS (
                        SELECT x id, (x % 32)::INT k,
                            ('2024-01-01'::TIMESTAMP + ((x - 1) / 50) * 3_600_000_000L + ((x - 1) % 50) * 1_000L + 500L)::TIMESTAMP ts
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final String aggSql = "SELECT count() c, sum(m.id) sm, sum(s.id) ss FROM pm m SPLICE JOIN ps s ON (k)";
            final String orderedSql = "SELECT m.id, s.id FROM pm m SPLICE JOIN ps s ON (k)";
            final String expectedAgg = printRows(compiler, context, aggSql, QueryEngine.LEGACY);
            final String expectedOrdered = printRows(compiler, context, orderedSql, QueryEngine.LEGACY);

            for (boolean isParquet : new boolean[]{false, true}) {
                if (isParquet) {
                    engine.execute("ALTER TABLE pm CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                    engine.execute("ALTER TABLE ps CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                }
                for (String sql : new String[]{aggSql, orderedSql}) {
                    final String expected = sql.equals(aggSql) ? expectedAgg : expectedOrdered;
                    final StringSink actual = new StringSink();
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        final PlanAnalysis evidence;
                        try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                            CursorPrinter.println(factory.getMetadata(), actual);
                            while (cursor.hasNext()) {
                                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                            }
                            evidence = metrics.metrics();
                        }
                        TestUtils.assertEquals("parquet=" + isParquet + " " + sql, expected, actual);
                        // 200 partitions per side (400 total) must merge into bounded ranges, not 200+.
                        final long morsels = evidence.getMetric(PlanAnalysis.Metric.MORSELS);
                        Assert.assertTrue("parquet=" + isParquet + " expected bounded morsels <= 128, actual=" + morsels,
                                morsels > 1 && morsels <= 128);
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
            }

            // High planned driver count (64) in ordered mode must stay capped and match LEGACY.
            engine.getBatchTestHooks().setPlannedDrivers(64);
            try {
                assertParallelMatchesLegacy(compiler, context, orderedSql);
            } finally {
                engine.getBatchTestHooks().setPlannedDrivers(0);
            }
        });
    }

    @Test
    public void testSpliceJoinDeliversRowsBeforePayloadError() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x, 1 k, (10 * x)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x, (10 * x - 1)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            final String cast = "x + (CASE WHEN x = 3 THEN '2300-01-01' ELSE '1970-01-01' END)::TIMESTAMP::TIMESTAMP_NS::LONG";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertSpliceErrorPrefix("SELECT m.x, s.v FROM m SPLICE JOIN (SELECT ts, " + cast + " v FROM s) s",
                        "null\t1\n1\t1\n1\t2\n2\t2\n");
                assertSpliceErrorPrefix("SELECT m.v, s.x FROM (SELECT ts, " + cast + " v FROM m) m SPLICE JOIN s",
                        "null\t1\n1\t1\n1\t2\n2\t2\n2\t3\n");
                assertSpliceErrorPrefix("SELECT m.x, s.v FROM m SPLICE JOIN (SELECT ts, 2 k, " + cast + " v FROM m) s ON (k)",
                        "null\t1\n1\tnull\nnull\t2\n2\tnull\n");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSpliceJoinExplain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT t.id, u.v FROM t SPLICE JOIN u ON (k) WHERE u.v > 1", """
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |  0 | Projection       |       |       1 |
                    |* 1 | └─Filter         |       |       1 |
                    |* 2 |   └─Splice Join  |       |       1 |
                    |  3 |     ├─Table Scan | t     |       1 |
                    |  4 |     └─Table Scan | u     |       1 |
                    -------------------------------------------
                    
                      0 - columns: [t.id, u.v]
                      1 - filter: u.v > 1
                      2 - condition: t.k = u.k
                    """);
            assertExplain("(FORMAT BASIC) SELECT t.id, u.v FROM t SPLICE JOIN u", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Projection     |       |       1 |
                    |  1 | └─Splice Join  |       |       1 |
                    |  2 |   ├─Table Scan | t     |       1 |
                    |  3 |   └─Table Scan | u     |       1 |
                    -----------------------------------------
                    """);
        });
    }

    @Test
    public void testSpliceJoinInDriversCancellation() throws Exception {
        // test_timestamp_counter() counts in dev mode only
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 50);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        runParallel(4, (engine, compiler, context) -> {
            for (String table : new String[]{"m", "s"}) {
                engine.execute("CREATE TABLE " + table + " AS (SELECT x, (x % 7)::VARCHAR k, (10 * x)::TIMESTAMP ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            }
            // rounds have ranges that wait for the next one, and pairs that do
            final CounterCanceller canceller = new CounterCanceller(engine, 2_500);
            for (String order : new String[]{"", " ORDER BY sx"}) {
                final String sql = "SELECT m.x, s.x sx, s.k FROM m SPLICE JOIN (SELECT * FROM s WHERE test_timestamp_counter(ts) > 0) s ON (k)" + order;
                assertPlanLine(compiler, context, sql, "Splice Join", 4);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    canceller.assertCancels(context, factory);
                    Assert.assertEquals(5_000, count(factory, context));
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testSpliceJoinInDriversMatchesLegacy() throws Exception {
        // ranges of time with at most 50 rows of either side, which the drivers join: the latest row of a rare key lies many
        // ranges before the row that pairs with it
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 50);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        final String[] queries = {
                "SELECT m.id, m.k, m.v, s.id, s.k, s.v FROM m SPLICE JOIN s ON (k)",
                "SELECT m.id, s.id, s.v FROM m SPLICE JOIN s ON (r)",
                "SELECT m.id, s.id FROM m SPLICE JOIN s ON (k, r)",
                "SELECT m.id, m.ts, s.id, s.ts, s.v FROM m SPLICE JOIN s",
                // times of two precisions, and keys of two types
                "SELECT m.id, m.ts, n.id, n.ts FROM m SPLICE JOIN n ON (k)",
                "SELECT n.id, m.id FROM n SPLICE JOIN m ON (r)",
                "SELECT m.id, s.id, s.v FROM m SPLICE JOIN s ON m.k = s.v",
                // sides that their drivers filter, rename and compute
                "SELECT m.id, s.id, s.v FROM (SELECT id, k, ts FROM m WHERE id % 3 <> 0) m SPLICE JOIN (SELECT id, k, v, ts FROM s WHERE k <> 'k1') s ON (k)",
                "SELECT m.id, s.id FROM (SELECT * FROM m WHERE id > 2_990) m SPLICE JOIN s ON (k)",
                "SELECT m.id, s.id FROM m SPLICE JOIN (SELECT * FROM s WHERE id < 0) s ON (k)",
                "SELECT m.id, s.id FROM (SELECT * FROM m WHERE ts IN '2024-01-01T01') m SPLICE JOIN (SELECT * FROM s WHERE ts > '2024-01-01T00:40') s ON (k)",
                // consumers that read the order of the rows, and some that do not
                "SELECT m.id, s.id FROM m SPLICE JOIN s ON (k) WHERE s.id IS NULL OR m.id % 7 = 0",
                "SELECT m.id, s.id FROM m SPLICE JOIN s ON (k) LIMIT 70",
                "SELECT m.id, s.id FROM m SPLICE JOIN s ON (k) LIMIT -70",
                "SELECT m.id, s.id, u.w FROM m SPLICE JOIN s ON (k) JOIN u ON m.k = u.k",
                "SELECT s.k, count() c, count(m.id) cm, sum(s.id) si, max(m.v) mv FROM m SPLICE JOIN s ON (r) GROUP BY s.k ORDER BY s.k",
                "SELECT count() c, sum(m.id) mi, sum(s.id) si FROM m SPLICE JOIN s",
                "SELECT s.k, first(m.id) f, last(s.id) l FROM m SPLICE JOIN s ON (k) GROUP BY s.k ORDER BY s.k",
                "SELECT m.id, s.id, row_number() OVER (PARTITION BY s.k) rn FROM m SPLICE JOIN s ON (r)",
                // the join as one input of others, whose phases come before and behind its rounds
                "SELECT m.id FROM m UNION ALL SELECT m.id FROM m SPLICE JOIN s ON (r) UNION ALL SELECT s.id FROM m SPLICE JOIN s ON (k)",
                "SELECT count() c, sum(x.i) i, sum(y.j) j FROM (SELECT m.r, m.id i FROM m SPLICE JOIN s ON (k)) x"
                        + " JOIN (SELECT s.r, s.id j FROM m SPLICE JOIN s ON (r) WHERE s.id % 50 = 0) y ON (r)"
        };
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE m AS (SELECT x::INT id, rnd_symbol('k1', 'k2', 'k3', NULL) k, rnd_int(0, 900, 4) r, rnd_varchar(1, 40, 5) v,"
                    + " ('2024-01-01'::TIMESTAMP + (x / 3) * 4_000_000)::TIMESTAMP ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE s AS (SELECT x::INT id, rnd_symbol('k3', 'k4', 'k1', NULL) k, rnd_int(0, 900, 4) r,"
                    + " rnd_varchar('k1', 'k2', 'a text that is longer than a view holds', NULL) v,"
                    + " ('2023-12-31T23:50'::TIMESTAMP + (x / 2) * 2_000_000)::TIMESTAMP ts FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE n AS (SELECT id, k, r, ts::TIMESTAMP_NS + 1 ts FROM s) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT ('k' || x)::SYMBOL k, x * 7 w FROM long_sequence(4))", context);
            for (String sql : queries) {
                assertPlanLine(compiler, context, sql, "Splice Join", 4);
                assertParallelMatchesLegacy(compiler, context, sql);
            }
            engine.execute("ALTER TABLE m CONVERT PARTITION TO PARQUET LIST '2024-01-01T00'", context);
            engine.execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '2023-12-31T23', '2024-01-01T01'", context);
            for (String sql : queries) {
                assertParallelMatchesLegacy(compiler, context, sql);
            }
        });
    }

    @Test
    public void testSpliceJoinInDriversPutsOutTheRowsBeforeAnError() throws Exception {
        // the tasks of a round read ranges whose rows go out in the next one, so an error of a side waits for the rows before it
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 50);
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MIN_ROWS, 10);
        runParallel(4, (engine, compiler, context) -> {
            for (String table : new String[]{"m", "s"}) {
                engine.execute("CREATE TABLE " + table + " (x LONG, k LONG, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);
            }
            final String[] rows = {
                    "INSERT INTO m SELECT x, x % 7, 1, (10 * x)::TIMESTAMP FROM long_sequence(3_000)",
                    "INSERT INTO s SELECT x, x % 7, 1, (10 * x - 1)::TIMESTAMP FROM long_sequence(3_000)"
            };
            engine.execute(rows[0], context);
            engine.execute(rows[1], context);
            for (String key : new String[]{"", " ON (k)"}) {
                final String expected = printRows(compiler, context, "SELECT m.x, s.x FROM m SPLICE JOIN s" + key, QueryEngine.LEGACY);
                final String header = expected.substring(0, expected.indexOf('\n') + 1);
                for (int side = 0; side < 2; side++) {
                    final String filtered = "(SELECT * FROM " + (side == 0 ? "m" : "s") + " WHERE v::DECIMAL(2,0) > 0) ";
                    final String sql = "SELECT m.x, s.x FROM " + (side == 0 ? filtered : "") + "m SPLICE JOIN " + (side == 1 ? filtered : "") + "s" + key;
                    assertPlanLine(compiler, context, sql, "Splice Join", 4);
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        // one factory: no row fails, one in the middle, the last one, one of the first range, and none again
                        for (int failing : new int[]{0, 900, 3_000, 3, 0}) {
                            engine.execute("TRUNCATE TABLE " + (side == 0 ? "m" : "s"), context);
                            engine.execute(rows[side].replace("x % 7, 1", "x % 7, CASE WHEN x = " + failing + " THEN 1_000 ELSE 1 END"), context);
                            final StringSink actual = new StringSink();
                            actual.put(header);
                            String error = null;
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                while (cursor.hasNext()) {
                                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                                }
                            } catch (ImplicitCastException e) {
                                error = e.getFlyweightMessage().toString();
                            }
                            Assert.assertEquals(sql, failing == 0 ? null : "inconvertible value: 1000 [INT -> DECIMAL(2,0)]", error);
                            if (failing == 0) {
                                TestUtils.assertEquals(sql, expected, actual);
                                continue;
                            }
                            // each row of a side pairs with one of the other, and the pairs before the time of the last row that
                            // does not fail are complete
                            final long count = actual.toString().lines().count() - 1;
                            Assert.assertTrue(sql + ", failing=" + failing + ", rows=" + count, expected.startsWith(actual.toString()));
                            Assert.assertTrue(sql + ", failing=" + failing + ", rows=" + count, count >= 2L * (failing - 2) && count <= 2L * failing);
                        }
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testSpliceJoinMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            // pairings without keys, of keys on both sides, of one key, and of keys present on one side
            execute("""
                    CREATE TABLE m AS (
                        SELECT x::int id, rnd_symbol('a', 'b', NULL) k, rnd_varchar('p', 'q', NULL) s,
                            ('2024-01-01'::timestamp + (x / 2) * 3_000_000)::timestamp ts
                        FROM long_sequence(3_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("""
                    CREATE TABLE s AS (
                        SELECT x::int id, rnd_symbol('b', 'a', NULL) k, rnd_double() v, ('2023-12-31T23:50'::timestamp + (x / 3) * 2_000_000)::timestamp ts
                        FROM long_sequence(4_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("CREATE TABLE n AS (SELECT id, k, v, ts::timestamp_ns + 1 ts FROM s) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE u AS (SELECT CASE x WHEN 1 THEN 'a' ELSE 'b' END::symbol k, x * 7 w FROM long_sequence(2))");
            execute("CREATE TABLE e (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            for (String sql : new String[]{
                    "SELECT m.id, m.ts, s.id, s.ts, m.s, s.v FROM m SPLICE JOIN s",
                    "SELECT m.id, s.id FROM m SPLICE JOIN (SELECT * FROM s WHERE id % 3 = 0) s",
                    "SELECT m.id, s.id, s.v FROM m SPLICE JOIN s WHERE s.v > 0.5 OR m.id IS NULL",
                    "SELECT m.id, n.id, n.ts FROM m SPLICE JOIN n",
                    "SELECT n.id, m.id FROM n SPLICE JOIN m",
                    "SELECT m.id, m.k, s.id, s.k, s.v FROM m SPLICE JOIN s ON (k)",
                    // one key on both sides
                    "SELECT m.id, s.id FROM (SELECT * FROM m WHERE k = 'a') m SPLICE JOIN (SELECT * FROM s WHERE k = 'a') s ON (k)",
                    // a self-join pairs each row with itself
                    "SELECT a.id, b.id FROM m a SPLICE JOIN m b ON (k)",
                    // a key on one side only, at timestamps the other side does not have
                    "SELECT m.id, n.id FROM (SELECT * FROM m WHERE k = 'a') m SPLICE JOIN (SELECT * FROM n WHERE k = 'b') n ON (k)",
                    // an empty input, and an input that ends while the other has rows left
                    "SELECT m.id, e.id FROM m SPLICE JOIN e ON (k)",
                    "SELECT e.id, s.id FROM e SPLICE JOIN s",
                    "SELECT m.id, s.id FROM m SPLICE JOIN (SELECT * FROM s WHERE ts < '2024-01-01T00:10') s",
                    "SELECT m.id, s.id FROM (SELECT * FROM m WHERE ts < '2024-01-01T00:05') m SPLICE JOIN s",
                    // consumers of the join
                    "SELECT count() c, count(m.id) cm, count(s.id) cs, sum(s.id) si, round(sum(s.v), 9) sv FROM m SPLICE JOIN s",
                    "SELECT m.id, s.id, u.w FROM m SPLICE JOIN s JOIN u ON s.k = u.k",
                    "SELECT m.id, s.id FROM m SPLICE JOIN s ORDER BY s.id DESC, m.id LIMIT 9",
                    // SPLICE JOIN over non-random-access ASOF inputs materializes them on both engines
                    "SELECT m.id, x.id FROM m SPLICE JOIN (SELECT s.ts, s.id FROM s ASOF JOIN m) x",
                    "SELECT x.id, s.id FROM (SELECT m.ts, m.id FROM m ASOF JOIN s) x SPLICE JOIN s"
            }) {
                assertJoinMatchesLegacy(sql);
            }
            assertBatchFailsLikeLegacy("SELECT m.id, s.id FROM m SPLICE JOIN s TOLERANCE 1s", "TOLERANCE is only supported for ASOF and LT joins");
            // legacy rejects non-random-access inputs whose RECORD column cannot be copied, and batch keeps the rows it needs:
            // {query, its side, the query without the column}; pg_class joins each row with the rows of the catalogue, and a
            // RECORD prints as nothing
            for (String[] splice : new String[][]{
                    {"SELECT m.id, x.id, x.r FROM m SPLICE JOIN (SELECT s.ts, s.id, pg_class r FROM s ASOF JOIN m) x", "right",
                            "SELECT m.id, x.id, NULL::STRING r FROM m SPLICE JOIN (SELECT s.ts, s.id FROM s ASOF JOIN m CROSS JOIN pg_class()) x"},
                    {"SELECT x.id, s.id, x.r FROM (SELECT m.ts, m.id, pg_class r FROM m ASOF JOIN s) x SPLICE JOIN s", "left",
                            "SELECT x.id, s.id, NULL::STRING r FROM (SELECT m.ts, m.id FROM m ASOF JOIN s CROSS JOIN pg_class()) x SPLICE JOIN s"}
            }) {
                final String sql = splice[0];
                TestUtils.assertContains(failure(sql), splice[1] + " side of splice join doesn't support random access");
                final StringSink expected = new StringSink();
                printSql(splice[2], expected);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try {
                    printSql(sql);
                    TestUtils.assertEquals(sql, expected, sink);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
            execute("ALTER TABLE m ADD COLUMN c SYMBOL");
            execute("ALTER TABLE s ADD COLUMN c SYMBOL");
            execute("INSERT INTO m SELECT 5_000 + x::int, 'a', 'p', '2024-01-01T03:00'::timestamp + x * 1_000_000, rnd_symbol('x', NULL) FROM long_sequence(50)");
            execute("INSERT INTO s SELECT 5_000 + x::int, 'b', 0.5, '2024-01-01T03:00'::timestamp + x * 2_000_000, rnd_symbol('x', NULL) FROM long_sequence(40)");
            execute("ALTER TABLE m CONVERT PARTITION TO PARQUET LIST '2024-01-01T00', '2024-01-01T01'");
            execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '2023-12-31T23', '2024-01-01T00'");
            assertJoinMatchesLegacy("SELECT m.id, m.c, s.id, s.c FROM m SPLICE JOIN s");
            assertJoinMatchesLegacy("SELECT m.id, s.id FROM (SELECT * FROM m WHERE c IS NULL) m SPLICE JOIN (SELECT * FROM s WHERE c IS NULL) s ON (c)");
        });
    }

    @Test
    public void testSpliceJoinMatchesReferenceModel() throws Exception {
        assertMemoryLeak(() -> {
            // the master row pairs with the newest slave row of its key while a slave row of another key is pending
            assertSpliceJoin(new long[]{5}, new String[]{"A"}, new long[]{1, 2, 10}, new String[]{"A", "A", "B"}, """
                    mv\tsv
                    null\t1
                    null\t2
                    1\t2
                    null\t3
                    """);
            // and after the slave input ends
            assertSpliceJoin(new long[]{5}, new String[]{"A"}, new long[]{1, 2}, new String[]{"A", "A"}, """
                    mv\tsv
                    null\t1
                    null\t2
                    1\t2
                    """);
            // within an equal-timestamp group, unmatched slave rows emit before flushing pending master rows
            assertSpliceJoin(new long[]{1, 2, 5}, new String[]{"B", "B", "A"}, new long[]{5}, new String[]{"B"}, """
                    mv\tsv
                    1\tnull
                    2\tnull
                    2\t1
                    3\tnull
                    """);
            assertSpliceJoin(new long[]{5}, new String[]{"A"}, new long[]{5}, new String[]{"B"}, """
                    mv\tsv
                    null\t1
                    1\tnull
                    """);
            // rows of one key and timestamp form one row, NULL keys match each other
            assertSpliceJoin(new long[]{1, 3, 3}, new String[]{null, "A", null}, new long[]{2, 3, 3}, new String[]{null, "A", null}, """
                    mv\tsv
                    1\tnull
                    1\t1
                    2\t2
                    3\t3
                    """);
            // a key of the slave alone takes the first slot, which the copies of the master leave empty when they compact
            final long[] timestamps = new long[3_000];
            final String[] sameKeys = new String[timestamps.length];
            for (int i = 0; i < timestamps.length; i++) {
                timestamps[i] = i + 1;
                sameKeys[i] = "A";
            }
            assertSpliceJoin(timestamps, sameKeys, new long[]{0}, new String[]{"S"}, null);
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final String[] keys = {"A", "B", "C", null};
            for (int i = 0; i < 4; i++) {
                final int masterCount = i == 0 ? 0 : rnd.nextInt(5_000);
                final int slaveCount = i == 1 ? 0 : rnd.nextInt(5_000);
                final long[] masterTimestamps = new long[masterCount];
                final String[] masterKeys = new String[masterCount];
                final long[] slaveTimestamps = new long[slaveCount];
                final String[] slaveKeys = new String[slaveCount];
                for (int j = 0, timestamp = 0; j < masterCount; j++) {
                    masterTimestamps[j] = timestamp += rnd.nextInt(3);
                    masterKeys[j] = keys[rnd.nextInt(keys.length)];
                }
                for (int j = 0, timestamp = 0; j < slaveCount; j++) {
                    slaveTimestamps[j] = timestamp += rnd.nextInt(3);
                    slaveKeys[j] = keys[rnd.nextInt(keys.length)];
                }
                assertSpliceJoin(masterTimestamps, masterKeys, slaveTimestamps, slaveKeys, null);
            }
        });
    }

    @Test
    public void testSpliceJoinOverWideRowsMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE m AS (
                        SELECT x::int id, rnd_symbol('a', 'b', NULL) k, rpad(x::VARCHAR, 400, 'm')::VARCHAR p,
                            ('2024-01-01'::timestamp + (x / 2) * 3_000_000)::timestamp ts
                        FROM long_sequence(6_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            execute("""
                    CREATE TABLE s AS (
                        SELECT x::int id, rnd_symbol('b', 'a', NULL) k, rpad(x::VARCHAR, 300, 's')::VARCHAR q, ARRAY[x::DOUBLE] a,
                            ('2023-12-31T23:50'::timestamp + (x / 3) * 2_000_000)::timestamp ts
                        FROM long_sequence(8_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            final String[] queries = {
                    "SELECT m.id, s.id, m.p, s.q, s.a FROM m SPLICE JOIN s",
                    "SELECT m.id, s.id, m.p, s.q FROM (SELECT * FROM m WHERE k = 'a') m SPLICE JOIN (SELECT * FROM s WHERE k = 'a') s ON (k)",
                    "SELECT m.id, s.id, m.p, s.q FROM m SPLICE JOIN (SELECT id, k, q || '' q, a, ts FROM s WHERE id % 3 = 0) s",
                    "SELECT m.id, s.id, s.q FROM m SPLICE JOIN s ORDER BY s.id DESC, m.id LIMIT 9",
                    // a value of both sides
                    "SELECT m.id, s.id, m.p, s.q, m.p || s.q c FROM m SPLICE JOIN s ORDER BY s.id DESC, m.id LIMIT 9"
            };
            for (String sql : queries) {
                assertJoinMatchesLegacy(sql);
            }
            execute("ALTER TABLE m CONVERT PARTITION TO PARQUET LIST '2024-01-01T00', '2024-01-01T02'");
            execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '2023-12-31T23', '2024-01-01T01'");
            for (String sql : queries) {
                assertJoinMatchesLegacy(sql);
            }
        });
    }

    @Test
    public void testSpliceJoinParquetLimitRepeatedExecutionsMatchLegacy() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 5_000);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE ml AS (
                        SELECT x id, (x % 30)::INT k, (x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(12_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE sl AS (
                        SELECT x id, (x % 30)::INT k, (x * 500_000)::TIMESTAMP ts
                        FROM long_sequence(24_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("ALTER TABLE ml CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            engine.execute("ALTER TABLE sl CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            final String sql = "SELECT m.id, s.id FROM ml m SPLICE JOIN sl s ON (k) LIMIT 70";
            final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
            final StringSink actual = new StringSink();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int i = 0; i < 5; i++) {
                    actual.clear();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(factory.getMetadata(), actual);
                        while (cursor.hasNext()) {
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                        }
                    }
                    TestUtils.assertEquals("execution " + i, expected, actual);
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSpliceJoinParquetRangesParallelAndMinimalDecodes() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 25_000);
        setProperty(PropertyKey.CAIRO_PARQUET_EXPORT_ROW_GROUP_SIZE, 25_000);
        runParallel(4, (engine, compiler, context) -> {
            // Unequal-sized multi-partition tables (40k x 200k) across 8 HOUR partitions each.
            engine.execute("""
                    CREATE TABLE mp AS (
                        SELECT x id, (x % 200)::INT k, (x * 700_000)::TIMESTAMP ts
                        FROM long_sequence(40_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE sp AS (
                        SELECT x id, (x % 200)::INT k, (x * 140_000)::TIMESTAMP ts
                        FROM long_sequence(200_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            final String aggSql = "SELECT count() c, sum(m.id) sm, sum(s.id) ss FROM mp m SPLICE JOIN sp s ON (k)";
            final String orderedSql = "SELECT m.id, s.id FROM mp m SPLICE JOIN sp s ON (k)";
            final String expectedAgg = printRows(compiler, context, aggSql, QueryEngine.LEGACY);
            final String expectedOrdered = printRows(compiler, context, orderedSql, QueryEngine.LEGACY);

            // 1) Mixed native/Parquet (left Parquet, right native)
            engine.execute("ALTER TABLE mp CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            assertSpliceParquetParallel(compiler, context, aggSql, expectedAgg, 24);
            assertSpliceParquetParallel(compiler, context, orderedSql, expectedOrdered, 24);

            // 2) All-Parquet (both sides converted to Parquet)
            engine.execute("ALTER TABLE sp CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            assertSpliceParquetParallel(compiler, context, aggSql, expectedAgg, 32);
            assertSpliceParquetParallel(compiler, context, orderedSql, expectedOrdered, 32);

            // 3) Fixed-width Parquet under memory limits: 256 MiB (limitedRows >= maxParquetFrameRows) runs
            //    parallel ranges, while 64 MiB (M1: limitedRows < maxParquetFrameRows) and 16 MiB fall back
            //    cleanly to a single range, all matching LEGACY.
            final StringSink actual = new StringSink();
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(aggSql, context).getRecordCursorFactory()) {
                final PlanAnalysis parallelEv = memoryFloorRows(factory, context, 256L << 20, actual);
                Assert.assertNotNull(parallelEv);
                TestUtils.assertEquals(expectedAgg, actual);
                Assert.assertTrue("expected parallel ranges on fixed-width Parquet under 256 MiB limit, morsels=" + parallelEv.getMetric(PlanAnalysis.Metric.MORSELS),
                        parallelEv.getMetric(PlanAnalysis.Metric.MORSELS) > 1);

                final PlanAnalysis rgFallbackEv = memoryFloorRows(factory, context, 64L << 20, actual);
                Assert.assertNotNull(rgFallbackEv);
                TestUtils.assertEquals(expectedAgg, actual);
                Assert.assertEquals("expected M1 single-range fallback when limitedRows < maxParquetFrameRows", 1, rgFallbackEv.getMetric(PlanAnalysis.Metric.MORSELS));

                final PlanAnalysis fallbackEv = memoryFloorRows(factory, context, 16L << 20, actual);
                Assert.assertNotNull(fallbackEv);
                TestUtils.assertEquals(expectedAgg, actual);
                Assert.assertEquals("expected single-range fallback under 16 MiB limit", 1, fallbackEv.getMetric(PlanAnalysis.Metric.MORSELS));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testTemporalClocksAndFormats() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tc (d date,t timestamp,n timestamp_ns)");
            execute("insert into tc values ('1969-12-31', -1,-1),('2024-02-29',1001,1000000001),(null,null,null),(0,0,0)");
            assertBatchMatchesLegacy("select to_str(d,'EEE MMM dd yyyy'),to_str(t,'yyyy-MM-dd HH:mm:ss.SSSUUU'),"
                    + "to_str(n,'yyyy-MM-dd HH:mm:ss.SSSUUUNNN'),length(to_str(n,'MMM d')) from tc");
            final String query = "select now(),now_ns(),systimestamp(),systimestamp_ns(),sysdate(),pg_postmaster_start_time() from tc";
            final AtomicInteger micros = new AtomicInteger();
            final AtomicInteger nanos = new AtomicInteger();
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0) {
                @Override
                public long getMicrosecondTimestamp() {
                    return micros.incrementAndGet();
                }

                @Override
                public long getNanosecondTimestamp() {
                    return nanos.incrementAndGet();
                }
            }) {
                context.with(sqlExecutionContext.getSecurityContext());
                context.setQueryEngine(QueryEngine.LEGACY);
                try (RecordCursorFactory legacy = select(query, context)) {
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory batch = select(query, context)) {
                        for (long snap : new long[]{2_000_000L, 9_000_001L}) {
                            setCurrentMicros(snap);
                            context.setNowAndFixClock(snap, ColumnType.TIMESTAMP_MICRO);
                            micros.set(0);
                            nanos.set(0);
                            final String expected = outcome(legacy, context);
                            Assert.assertEquals(4, micros.get());
                            Assert.assertEquals(4, nanos.get());
                            micros.set(0);
                            nanos.set(0);
                            Assert.assertEquals(expected, outcome(batch, context));
                            Assert.assertEquals(4, micros.get());
                            Assert.assertEquals(4, nanos.get());
                        }
                    }
                }
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testTemporalColumnFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table times as (select x, dateadd('h',cast(x-2050 as int),'2024-03-30T00:30:00'::timestamp) t, "
                    + "dateadd('h',cast(x-2050 as int),'2024-03-30T00:30:00.000000035'::timestamp_ns) n, "
                    + "case x%3 when 0 then 'h' when 1 then 'd' else 'M' end::char u, (x%5-2)::int k, "
                    + "case x%4 when 0 then 'Europe/London' when 1 then '+05:30' when 2 then 'unknown' else null end::string z, "
                    + "case x%4 when 0 then '2024-02-29' when 1 then '17292' when 2 then 'invalid' else null end::string s, "
                    + "case x%4 when 0 then '2024-02-29' when 1 then '17292' when 2 then 'invalid' else null end::varchar v "
                    + "from long_sequence(4103))");
            final String query = "select date_trunc('months',t),date_trunc('week',n),timestamp_floor('3h',t),"
                    + "timestamp_floor('2M',n),timestamp_floor('2h',t,'2024-03-01T00:30'::timestamp),timestamp_ceil('d',n), "
                    + "dateadd(u,k,t), dateadd('M',k,n), dateadd('d',k,n,'Europe/London'), datediff(u,t,n),datediff('h',t,n), t+cast(k as long), n-4, "
                    + "to_timezone(n,z),to_utc(t,z),to_timezone(t,'Europe/London'),to_utc(n,'+05:30'), "
                    + "to_timestamp(s),to_timestamp_ns(s),to_pg_date(s),to_timestamp(v),to_timestamp_ns(v),to_pg_date(v), "
                    + "to_timestamp(s,'yyyy-MM-dd'),to_timestamp_ns(s,'yyyy-MM-dd'),to_date(s,'yyyy-MM-dd'),"
                    + "to_timestamp(v,'yyyy-MM-dd'),to_timestamp_ns(v,'yyyy-MM-dd'),to_date(v,'yyyy-MM-dd') from times";
            assertBatchMatchesLegacy("select dateadd(u,k,n,z),datediff('M',n,'2024-02-29'::timestamp),datediff('M','2024-02-29'::timestamp,n) from times where x%4<2");
            assertBatchMatchesLegacy(query);
            assertBatchMatchesLegacy(query + " where x%3=1 order by x desc");
            final StringBuilder extract = new StringBuilder("select x");
            for (String part : new String[]{"century", "day", "decade", "dow", "doy", "epoch", "hour", "isodow", "isoyear",
                    "microseconds", "millennium", "milliseconds", "minute", "month", "nanoseconds", "quarter", "second", "week", "year"}) {
                extract.append(",extract(").append(part).append(" from n),extract(").append(part).append(" from t)");
            }
            assertBatchMatchesLegacy(extract + " from times where x%3=1");
        });
    }

    @Test
    public void testTemporalFrameJoinsResumeContendedRightPartition() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 256);
        final TestWorkerPool pool = new TestWorkerPool("frame-wait", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE m AS (SELECT x id, (x % 7)::string::symbol k, timestamp_sequence(0, 1000000) ts FROM long_sequence(12000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE s AS (SELECT x v, (x % 7)::string::symbol k, timestamp_sequence(0, 1000000) ts FROM long_sequence(12000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            for (String sql : new String[]{
                    "SELECT m.id, first(s.v), last(s.v), count(), sum(s.v) FROM m WINDOW JOIN s ON (m.k = s.k) "
                            + "RANGE BETWEEN 2 SECONDS PRECEDING AND 8 SECONDS FOLLOWING INCLUDE PREVAILING",
                    "SELECT m.id, s.v FROM m ASOF JOIN s ON (k)",
                    "SELECT m.id, s.v FROM m LT JOIN s"
            }) {
                final StringSink expected = new StringSink();
                final StringSink actual = new StringSink();
                context.setQueryEngine(QueryEngine.LEGACY);
                TestUtils.printSql(compiler, context, sql, expected);
                engine.releaseAllReaders();
                final AtomicBoolean held = new AtomicBoolean();
                final CountDownLatch contended = new CountDownLatch(1);
                try (SqlExecutionContextImpl batch = new SqlExecutionContextImpl(engine, 4) {
                    @Override
                    public TaskWaitRegistration createTaskWait(TaskWaitRegistration.Source source) {
                        if (held.get() && contended.getCount() > 0 && openingTimeFramePartition()) {
                            contended.countDown();
                        }
                        return super.createTaskWait(source);
                    }
                }.with(context.getSecurityContext())) {
                    batch.setQueryEngine(QueryEngine.BATCH);
                    engine.setReaderListener((reader, partition) -> {
                        if (Chars.equals(reader.getTableToken().getTableName(), "s") && !held.get() && openingTimeFramePartition() && held.compareAndSet(false, true)) {
                            try {
                                Assert.assertTrue("no worker registered a frame wait", contended.await(5, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                throw new AssertionError(e);
                            }
                        }
                    });
                    final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                    TestUtils.printSql(compiler, batch, sql, actual);
                    Assert.assertTrue(pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED) > launches);
                    Assert.assertTrue("no right partition was opened", held.get());
                    Assert.assertEquals(0, contended.getCount());
                    TestUtils.assertEquals(expected, actual);
                } finally {
                    engine.setReaderListener(null);
                }
            }
        });
    }

    @Test
    public void testTemporalImplicitUnitAndIdentity() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table times (t timestamp_ns, u short, sym symbol, n varchar, s string, v varchar)");
            execute("insert into times values (0,104,'hour','2','arbitrary','猫'),(1,100,'day','1','1970-01-01',''),"
                    + "(null,-1,null,'0',null,null),(5,32767,'x','1','','z')");
            assertBatchMatchesLegacy("select dateadd(u,n,t),dateadd(sym,n,t),datediff(u,0,t),datediff(sym,t,0),"
                    + "date_trunc('nanosecond'::varchar,s),date_trunc('nanosecond',v),date_trunc('nanoseconds',sym) from times");
            assertBatchMatchesLegacy("select length(date_trunc('nanosecond',s)),date_trunc('microsecond',u::int) from times");
            final String sql = "select dateadd(sym,n,t) from times";
            execute("insert into times values (5,104,'hour','NaN',null,null)");
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            try (RecordCursorFactory legacy = select(sql)) {
                printRowsBeforeError(legacy, expected);
            }
            TestUtils.assertContains(expected, "error: ");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory batch = select(sql)) {
                printRowsBeforeError(batch, actual);
                TestUtils.assertEquals(expected, actual);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testTemporalIntervalsSequenceAndOffset() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table td as (select x, ('2024-03-30T10:15'::timestamp + x * 3600000000)::timestamp t,"
                    + " case x%4 when 0 then 'Europe/London' when 1 then '+05:30' when 2 then 'bad' end z from long_sequence(4103))");
            assertBatchMatchesLegacy("select interval(t,t::timestamp_ns), interval_start(interval(t,t::timestamp_ns)),"
                    + "interval_end(interval(t,t::timestamp_ns)) from td where x%2=0");
            assertBatchMatchesLegacy("select interval_start(i),interval_end(i) from (select interval(t,t::timestamp_ns) i from td) where interval_start(i)>0");
            assertBatchMatchesLegacy("select today(),yesterday(),tomorrow(),today(z),yesterday(z),tomorrow(z) from td where x%3=0 limit 31");
            assertBatchMatchesLegacy("select timestamp_floor('3h',t,null,'+00:30','Europe/London'),"
                    + "timestamp_floor_utc('3h',t::timestamp_ns,null,'+00:30','Europe/London'),"
                    + "timestamp_floor('d',t,null,null,'+05:45') from td");
            assertSameRandomResult("select timestamp_sequence('2024-01-01', x),timestamp_sequence_ns(t, x),"
                    + "timestamp_shuffle('2024-01-03','2024-01-01'),rnd_long() from td where x%3=1");
            assertSameRandomResult("select timestamp_sequence(rnd_timestamp(1,5000,0),rnd_long(1,10,0)),"
                    + "timestamp_sequence_ns('2024-01-01'::timestamp,x),rnd_long() from td limit 53");
            assertSameRandomResult("select timestamp_shuffle('2024-01-01','2024-01-15'),"
                    + "timestamp_shuffle('2024-02-01','2024-02-15') from td limit 65");
            execute("create table seq(s symbol,n long)");
            execute("insert into seq values('100',2),('200',3),('bad',4)");
            assertBatchMatchesLegacy("select timestamp_sequence(s,n),timestamp_sequence_ns(s,n) from seq limit 2");
            bindVariableService.setTimestamp(0, 17);
            bindVariableService.setTimestamp(1, 31);
            final String pairSql = "select interval_start(interval($1,$2)) lo,interval_end(interval($1,$2)) hi from td limit 1";
            try (RecordCursorFactory legacy = select(pairSql)) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory batch = select(pairSql)) {
                    for (long[] pair : new long[][]{{17, 31}, {31, 17}, {Numbers.LONG_NULL, 31}, {17, Numbers.LONG_NULL}, {18, 19}}) {
                        bindVariableService.setTimestamp(0, pair[0]);
                        bindVariableService.setTimestamp(1, pair[1]);
                        final String actual = outcome(batch);
                        Assert.assertEquals(outcome(legacy), actual);
                        if (pair[0] == Numbers.LONG_NULL || pair[1] == Numbers.LONG_NULL) {
                            Assert.assertEquals("lo\thi\n\t\n", actual);
                        }
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
            bindVariableService.clear();
            bindVariableService.setStr(0, "UTC");
            bindVariableService.setStr(1, "+01:00");
            final String sql = "select today($1),timestamp_floor_utc('2h',t,null,$2,$1) from td limit 9";
            try (RecordCursorFactory legacy = select(sql)) {
                final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory batch = select(sql)) {
                    for (String[] pair : new String[][]{{"Europe/London", "+00:10"}, {"bad", "+01:00"}, {"UTC", "bad"}, {null, null}, {"+02:00", "-03:00"}}) {
                        bindVariableService.setStr(0, pair[0]);
                        bindVariableService.setStr(1, pair[1]);
                        Assert.assertEquals(outcome(legacy), outcome(batch));
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine2);
                }
            }
            final String query = "select interval(t,case when x=7 then (t-1)::timestamp else t end) from td";
            assertBatchMatchesLegacy(query + " limit 6");
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            try (RecordCursorFactory legacy = select(query)) {
                printRowsBeforeError(legacy, expected);
                TestUtils.assertContains(expected, "invalid interval boundaries");
            }
            final QueryEngine previousEngine3 = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory batch = select(query)) {
                printRowsBeforeError(batch, actual);
                TestUtils.assertEquals(expected, actual);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine3);
            }
        });
    }

    @Test
    public void testTemporalJoinSymbolTables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE s (k SYMBOL, n LONG, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE q (k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO m VALUES ('master', 100)");
            execute("INSERT INTO s VALUES ('slave', 0, 100)");
            execute("INSERT INTO q VALUES ('second', 100)");
            final String[] expected = {"master", "slave", "second"};
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                for (String sql : new String[]{
                        "SELECT m.k, s.k, q.k FROM m HORIZON JOIN s ON (m.ts = s.ts) HORIZON JOIN q ON (m.ts = q.ts) LIST (0s) AS h",
                        "SELECT m.k, first(s.k) FROM m WINDOW JOIN s RANGE BETWEEN 1 PRECEDING AND CURRENT ROW",
                        "SELECT /*+ markout_horizon(m s) */ m.k, s.k, m.ts + s.n ht FROM m CROSS JOIN "
                                + "(SELECT x n, (CASE WHEN x = 1 THEN 'slave' ELSE 'extra' END)::SYMBOL k FROM long_sequence(1)) s "
                                + "ORDER BY m.ts + s.n"
                }) {
                    if (sql.contains("markout_horizon")) {
                        final StringSink plan = new StringSink();
                        printSql("EXPLAIN " + sql, plan);
                        TestUtils.assertContains(plan, "Markout Horizon Join");
                    }
                    try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(sql, cursor.hasNext());
                        final Record record = cursor.getRecord();
                        final int symbolCount = sql.contains("HORIZON JOIN") ? 3 : 2;
                        for (int i = 0; i < symbolCount; i++) {
                            Assert.assertTrue(sql, ColumnType.isSymbol(factory.getMetadata().getColumnType(i)));
                            final int key = record.getInt(i);
                            TestUtils.assertEquals(expected[i], cursor.getSymbolTable(i).valueOf(key));
                            final SymbolTable copy = cursor.newSymbolTable(i);
                            try {
                                TestUtils.assertEquals(expected[i], copy.valueOf(key));
                            } finally {
                                Misc.freeIfCloseable(copy);
                            }
                        }
                        Assert.assertFalse(sql, cursor.hasNext());
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
            }
        });
    }

    @Test
    public void testTemporalJoinsResumeAfterPendingReads() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE r1 AS (SELECT x id, x % 300 k, (x * 1_000)::TIMESTAMP ts FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE r2 AS (SELECT x + 6_000 id, x % 300 k, ((x + 6_000) * 1_000)::TIMESTAMP ts FROM long_sequence(6_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE l AS (SELECT x id, x % 300 k, (x * 1_700)::TIMESTAMP ts FROM long_sequence(7_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String right = "((SELECT * FROM r1 WHERE test_latched_counter() UNION ALL SELECT * FROM r2 WHERE test_latched_counter()) TIMESTAMP(ts))";
            final String[] queries = {
                    "SELECT l.id, r.id FROM (l WHERE test_latched_counter()) l ASOF JOIN " + right + " r ON (k) TOLERANCE 1s",
                    "SELECT l.id, r.id FROM (l WHERE test_latched_counter()) l LT JOIN " + right + " r",
                    // the frame lookup, whose filter pauses its search
                    "SELECT l.id, r.id FROM (l WHERE test_latched_counter()) l ASOF JOIN (r1 WHERE test_latched_counter()) r ON (k) TOLERANCE 1s",
                    "SELECT l.id, r.id FROM (l WHERE test_latched_counter()) l LT JOIN (r1 WHERE test_latched_counter()) r",
                    "SELECT l.id, r.id FROM (l WHERE test_latched_counter()) l SPLICE JOIN (r1 WHERE test_latched_counter()) r ON (k)",
                    "SELECT l.id, count(), sum(r.id), last(r.id) FROM (l WHERE test_latched_counter()) l WINDOW JOIN r1 r "
                            + "ON (l.k = r.k) RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING INCLUDE PREVAILING"
            };
            for (String sql : queries) {
                for (int period : new int[]{7, 997, 2_049}) {
                    assertPendingMatchesLegacy(sql, period);
                }
            }
        });
    }

    @Test
    public void testTemporalZoneReopenAndRowErrors() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table times (t timestamp_ns, u char, k int, z string)");
            execute("insert into times values ('2024-03-31T00:30:00.000000035Z','h',1,'Europe/London'),"
                    + "('2024-03-31T01:30:00.000000035Z','h',null,'bad'),(null,'!',0,null)");
            bindVariableService.setStr(0, "UTC");
            final String sql = "select to_timezone(t,$1), to_utc(t,$1) from times";
            try (RecordCursorFactory legacy = select(sql)) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory batch = select(sql)) {
                    for (String zone : new String[]{"Europe/London", "+05:30", "bad", null, "UTC"}) {
                        bindVariableService.setStr(0, zone);
                        if (zone == null || "bad".equals(zone)) {
                            Assert.assertEquals(failureOf(legacy), failureOf(batch));
                        } else {
                            Assert.assertEquals(outcome(legacy), outcome(batch));
                        }
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            for (String expression : new String[]{"dateadd(u,k,t)", "dateadd(u,k,t,z)", "dateadd('h',k,t,'UTC')",
                    "dateadd(u,1,t,z)"}) {
                final String query = "select " + expression + " from times";
                assertBatchMatchesLegacy(query + " limit 1");
                try (RecordCursorFactory legacy = select(query)) {
                    printRowsBeforeError(legacy, expected);
                }
                TestUtils.assertContains(expected, "2024-03-31T");
                TestUtils.assertContains(expected, "error: ");
                final QueryEngine previousEngine2 = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory batch = select(query)) {
                    printRowsBeforeError(batch, actual);
                    TestUtils.assertEquals(query, expected, actual);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine2);
                }
            }
        });
    }

    @Test
    public void testWindowJoinAggregateKeepsItsAdvertisedStaticSymbolTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE labels (label SYMBOL, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO labels VALUES ('red',1),('green',2),('red',3),('blue',4)");
            registerSupportSourceFunctions(engine, new SupportSourceHooks());
            final boolean wasCloning = sqlExecutionContext.getCloneSymbolTables();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                final String window = " FROM labels m WINDOW JOIN labels s RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
                for (String extra : new String[]{"", ", sum(s.ts::LONG) FILTER (WHERE s.label = 'red') matched",
                        ", first(support_echo(support_echo(s.label))) computed"}) {
                    final String sql = "SELECT m.ts, first(s.label) direct" + extra + window;
                    assertBatchMatchesLegacy(sql);
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (boolean clone : new boolean[]{false, true}) {
                            for (int column = 1; column < factory.getMetadata().getColumnCount(); column++) {
                                if (!ColumnType.isSymbol(factory.getMetadata().getColumnType(column))) {
                                    continue;
                                }
                                final boolean isStatic = factory.getMetadata().isSymbolTableStatic(column);
                                Assert.assertEquals(column == 1, isStatic);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext); SymbolColumn value = new SymbolColumn(column, isStatic)) {
                                    sqlExecutionContext.setCloneSymbolTables(clone);
                                    try {
                                        value.init(cursor, sqlExecutionContext);
                                    } finally {
                                        sqlExecutionContext.setCloneSymbolTables(wasCloning);
                                    }
                                    final StaticSymbolTable symbols = value.getStaticSymbolTable();
                                    if (isStatic) {
                                        Assert.assertNotNull(symbols);
                                    }
                                    for (int pass = 0; pass < 2; pass++) {
                                        for (String label : new String[]{"red", "red", "green", "red"}) {
                                            Assert.assertTrue(cursor.hasNext());
                                            if (isStatic) {
                                                Assert.assertEquals(symbols.keyOf(label), cursor.getRecord().getInt(column));
                                            }
                                            TestUtils.assertEquals(label, value.getSymbol(cursor.getRecord()));
                                        }
                                        Assert.assertFalse(cursor.hasNext());
                                        if (pass == 0) {
                                            cursor.toTop();
                                        }
                                    }
                                }
                            }
                        }
                    }
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                }
            } finally {
                sqlExecutionContext.setCloneSymbolTables(wasCloning);
                sqlExecutionContext.setQueryEngine(previousEngine);
                unregisterSupportSourceFunctions(engine);
            }
        });
    }

    @Test
    public void testWindowJoinAggregatesReadOnlyRowsInsideTheWindowAndKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE votes AS (SELECT x, (x % 2)::STRING::SYMBOL k, x::TIMESTAMP ts FROM long_sequence(9)) TIMESTAMP(ts)");
            execute("CREATE TABLE sparse AS (SELECT x, k, ts FROM votes WHERE x IN (2, 8)) TIMESTAMP(ts)");
            final String unmatchedTime = "sum((CASE WHEN s.x = 4 THEN 'x' ELSE '1' END)::INT)";
            final String unmatchedKey = "sum((CASE WHEN s.x = 7 THEN 'x' ELSE '1' END)::INT)";
            final String point = " RANGE BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE PREVAILING";
            final String range = " RANGE BETWEEN 2 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            final String atTime = " JOIN votes s ON (m.ts = s.ts)";
            final String inRange = "s.x BETWEEN m.x - 2 AND m.x";
            final String keyedRange = " JOIN votes s ON (m.k = s.k) WHERE " + inRange;
            record WindowCase(String aggregate, String window, String reference, int first, int second) {
            }
            final WindowCase[] cases = {
                    new WindowCase(unmatchedTime, point, atTime, 1, 1),
                    new WindowCase(unmatchedTime, " ON (k)" + point, atTime + " WHERE m.k = s.k", 1, 1),
                    new WindowCase(unmatchedKey, " ON (k)" + range, keyedRange, 1, 2),
                    new WindowCase("sum(s.x + m.x)", range, " CROSS JOIN votes s WHERE " + inRange, 7, 45),
                    new WindowCase("sum(s.x + m.x)", " ON (k)" + range, keyedRange, 4, 30)
            };
            final boolean parallel = sqlExecutionContext.isParallelWindowJoinEnabled();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (WindowCase check : cases) {
                    final String start = "SELECT v FROM (SELECT m.x, " + check.aggregate() + " v FROM sparse m";
                    final String reference = start + check.reference() + " ORDER BY m.x)";
                    final String window = start + " WINDOW JOIN votes s" + check.window() + ")";
                    final String first = "v\n" + check.first() + "\n";
                    final String expected = first + check.second() + "\n";
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    try (RecordCursorFactory factory = select(reference)) {
                        TestUtils.assertEquals(reference, expected, print(factory));
                    }
                    for (boolean useParallel : new boolean[]{false, true}) {
                        sqlExecutionContext.setParallelWindowJoinEnabled(useParallel);
                        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = select(window); RecordCursorFactory limited = select(window + " LIMIT 1")) {
                            for (int pass = 0; pass < 2; pass++) {
                                TestUtils.assertEquals(window, expected, print(factory));
                                TestUtils.assertEquals(window, first, print(limited));
                            }
                        }
                    }
                }
                final String positive = "SELECT m.x, " + unmatchedKey.replace("= 7", "= 8") + " v FROM sparse m WINDOW JOIN votes s ON (k) "
                        + "RANGE BETWEEN 2 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    TestUtils.assertContains(positive, failure(positive), "inconvertible value: x [CHAR -> INT]");
                }
            } finally {
                sqlExecutionContext.setParallelWindowJoinEnabled(parallel);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowJoinBindingsAndParquet() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m AS (SELECT x id, (x % 3)::INT radius, timestamp_sequence(0, 10_000_000) ts FROM long_sequence(2_150)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE s AS (SELECT (x % 7)::INT v, (x % 5)::STRING tag, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(21_501)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("ALTER TABLE s CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T04'");
            assertBindingsMatchLegacy("SELECT m.id, count() c, last(s.tag) t, sum(s.v) v FROM m WINDOW JOIN s "
                            + "ON (s.v > m.radius) RANGE BETWEEN $1 seconds PRECEDING AND m.radius seconds FOLLOWING INCLUDE PREVAILING",
                    new long[][]{{0}, {12}, {1}});
            assertBatchMatchesLegacy("SELECT m.ts, first(q.tag) tag, count(r.v) c FROM m "
                    + "WINDOW JOIN s q RANGE BETWEEN 2 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING "
                    + "WINDOW JOIN s r ON (1 = 0) RANGE BETWEEN CURRENT ROW AND 1 second FOLLOWING EXCLUDE PREVAILING", "ts");
        });
    }

    @Test
    public void testWindowJoinCancellationReusesFactory() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES (0, '1970-01-01T00:00:00.020000Z')");
            execute("CREATE TABLE s AS (SELECT x v, timestamp_sequence(0, 1) ts FROM long_sequence(40_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT count() c FROM m WINDOW JOIN s ON (s.v > m.id) "
                    + "RANGE BETWEEN 10_000 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            final SqlExecutionCircuitBreaker breaker = sqlExecutionContext.getCircuitBreaker();
            final SqlExecutionContextImpl context = (SqlExecutionContextImpl) sqlExecutionContext;
            final TripAtCheckCircuitBreaker tripping = new TripAtCheckCircuitBreaker(breaker, 1);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                int cancellations = 0;
                for (boolean isCancelled = true; isCancelled; ) {
                    tripping.arm(cancellations + 1);
                    context.with(tripping);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(10_001, cursor.getRecord().getLong(0));
                        Assert.assertFalse(cursor.hasNext());
                        isCancelled = false;
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isInterruption());
                        cancellations++;
                    }
                    context.with(breaker);
                    assertFactory("c\n10001\n", factory);
                }
                // the join reads its window, and the pairs of that, in batches with a check for each
                final int batches = 10_001 / BatchRuntime.BATCH_ROW_COUNT;
                Assert.assertTrue("cancellations: " + cancellations, cancellations > 2 * batches);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowJoinDeliversRowsBeforeAggregateOverflow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES (1), (2), (3), (4), (5)");
            execute("CREATE TABLE s (v DECIMAL(76,0), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final String max = "9".repeat(76);
            execute("INSERT INTO s VALUES ('" + max + "', 5), ('" + max + "', 5)");
            final String sql = "SELECT count() c, sum(s.v) v FROM m WINDOW JOIN s "
                    + "RANGE BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE PREVAILING";
            assertBatch(sql + " LIMIT 4", "c\tv\n0\t\n0\t\n0\t\n0\t\n", null);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                for (int execution = 0; execution < 2; execution++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int row = 0; row < 4; row++) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(0, cursor.getRecord().getLong(0));
                        }
                        // the sum of the fifth window fails as its cell is read, as legacy's does: its count reads
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(2, cursor.getRecord().getLong(0));
                        try {
                            cursor.getRecord().getDecimal256(1, new Decimal256());
                            Assert.fail("expected overflow in the fifth window");
                        } catch (CairoException e) {
                            TestUtils.assertEquals("sum aggregation failed: an overflow occurred", e.getFlyweightMessage());
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowJoinExplain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // the drivers read the rows of their windows, and those that prevail in them, in the table
            assertExplain("SELECT m.id, count() c, sum(s.v) v FROM m WINDOW JOIN s RANGE BETWEEN 2 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Projection     |       |       1 |
                    |  1 | └─Window Join  |       |       1 |
                    |  2 |   ├─Table Scan | m     |       1 |
                    |  3 |   └─Table Scan | s     |       1 |
                    -----------------------------------------
                    
                      0 - columns: [id, c, v]
                      1 - range: between 2s preceding and current row
                          prevailing: include
                          values: [count() AS c, sum(v) AS v]
                    """, 3);
            // the row that prevails is the latest one that passes the filter, which reads both sides
            assertExplain("SELECT m.id, count() c FROM m WINDOW JOIN s ON (s.v > m.id) "
                    + "RANGE BETWEEN 2 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Projection     |       |       1 |
                    |* 1 | └─Window Join  |       |       1 |
                    |  2 |   ├─Table Scan | m     |       1 |
                    |  3 |   └─Table Scan | s     |       1 |
                    -----------------------------------------
                    
                      0 - columns: [id, c]
                      1 - range: between 2s preceding and current row
                          prevailing: include
                          filter: v > id
                          values: [count() AS c]
                    """, 3);
            // a filter that is not the same when it runs again decides each pair once, over collected rows
            assertExplain("SELECT m.id, count() c FROM m WINDOW JOIN s ON (s.v > m.id AND rnd_boolean()) "
                    + "RANGE BETWEEN 2 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                    --------------------------------------------
                    | Id | Operation         | Table | Workers |
                    --------------------------------------------
                    |  0 | Projection        |       |       1 |
                    |* 1 | └─Window Join     |       |       1 |
                    |  2 |   ├─Table Scan    | m     |       1 |
                    |  3 |   └─Ordered Build |       |       1 |
                    |  4 |     └─Table Scan  | s     |       1 |
                    --------------------------------------------
                    
                      0 - columns: [id, c]
                      1 - range: between 2s preceding and current row
                          prevailing: include
                          filter: v > id AND rnd_boolean()
                          values: [count() AS c]
                    """);
        });
    }

    @Test
    public void testWindowJoinIndexesKeysAcrossOverlappingWindows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s AS (SELECT (x % 128)::SYMBOL k, x v, timestamp_sequence(1, 1) ts "
                    + "FROM long_sequence(16384)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE m AS (SELECT (x % 128)::SYMBOL k, 8192 radius, timestamp_sequence(8193, 1) ts "
                    + "FROM long_sequence(256)) TIMESTAMP(ts) PARTITION BY DAY");
            // the equality keys the windows wherever it stands among the conjuncts, and under bounds of the row
            for (String windows : new String[]{
                    "(m.k = s.k AND s.v > 0) RANGE BETWEEN 8192 PRECEDING",
                    "(s.v > 0 AND m.k = s.k) RANGE BETWEEN 8192 PRECEDING",
                    "(s.v > 0 AND s.v < 1_000_000 AND s.k = m.k) RANGE BETWEEN m.radius PRECEDING"
            }) {
                assertWindowKeysIndexed("SELECT first(s.v) f, last(s.v) l, count() c FROM m WINDOW JOIN s ON " + windows
                        + " AND CURRENT ROW EXCLUDE PREVAILING");
            }
        });
    }

    @Test
    public void testWindowJoinKernelCellErrorsFailLikeLegacy() throws Exception {
        // an argument that fails at a slave row fails the window that reads the row, after the windows before it came
        // out, and a filter that fails first at an earlier row fails it with the filter's error, as legacy reads the
        // filter of a row before the arguments
        assertMemoryLeak(() -> {
            createWindowJoinKernelTables();
            final String failsAt1000 = "CASE WHEN s.id = 1_000 THEN 'x' ELSE '1' END::INT";
            final String failsAt500 = "CASE WHEN s.id = 500 THEN 'y' ELSE '1' END::INT";
            // rows 995 and 996 first meet in the window of the master row at 100 seconds
            final String failsAt995 = "CASE WHEN s.id = 995 THEN 'x' ELSE '1' END::INT";
            final String failsAt996 = "CASE WHEN s.id = 996 THEN 'y' ELSE '1' END::INT";
            final String window = " RANGE BETWEEN 3 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING";
            for (String[] failure : new String[][]{
                    {"SELECT m.id, count() c, sum(" + failsAt1000 + ") v FROM wm m WINDOW JOIN ws s" + window, "x"},
                    {"SELECT m.id, sum(" + failsAt1000 + ") v FROM wm m WINDOW JOIN ws s ON (" + failsAt500 + " > 0)" + window, "y"},
                    {"SELECT m.id, sum(" + failsAt500 + ") v FROM wm m WINDOW JOIN ws s ON (" + failsAt1000 + " > 0)" + window, "y"},
                    {"SELECT m.id, sum(" + failsAt995 + ") v FROM wm m WINDOW JOIN ws s ON (" + failsAt996 + " > 0)" + window, "x"},
                    {"SELECT m.id, sum(" + failsAt1000 + ") v FROM wm m WINDOW JOIN ws s ON (m.k = s.k)" + window, "x"}
            }) {
                assertBatchFailsLikeLegacy(failure[0], failure[1]);
                Assert.assertEquals(failure[0], 0, aggregateKernelLegacyCalls(failure[0]));
            }
        });
    }

    @Test
    public void testWindowJoinKernelComputedSymbolTablesFollowTheCursor() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE wm AS (SELECT x id, x::TIMESTAMP ts FROM long_sequence(9000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE ws AS (SELECT x * 2 id, (x * 2)::TIMESTAMP ts FROM long_sequence(4500)) TIMESTAMP(ts) PARTITION BY DAY", context);
            context.setQueryEngine(QueryEngine.BATCH);
            final String window = " FROM wm m WINDOW JOIN ws s RANGE BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE PREVAILING";
            // The computed argument interns new keys while the join runs. Both a table acquired before the first row
            // and the dictionary published with each batch must resolve them, including after a reopened execution.
            for (String extra : new String[]{"", ", sum(m.id + s.id + timestamp_sequence(0, 1)::LONG)"}) {
                context.getBindVariableService().setStr(0, "!");
                final String sql = "SELECT m.id, first((s.id::VARCHAR || $1)::SYMBOL) label, first('fixed'::SYMBOL) fixed, last(NULL::SYMBOL) missing"
                        + extra + window;
                final AtomicInteger legacy = countLegacyAggregateCalls(engine.getBatchTestHooks());
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    Assert.assertFalse(factory.getMetadata().isSymbolTableStatic(1));
                    for (String suffix : new String[]{"!", "?"}) {
                        context.getBindVariableService().setStr(0, suffix);
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final SymbolTable held = cursor.newSymbolTable(1);
                            try {
                                long rows = 0;
                                final Record record = cursor.getRecord();
                                while (cursor.hasNext()) {
                                    final long id = record.getLong(0);
                                    final String expected = id % 2 == 0 ? id + suffix : null;
                                    final int key = record.getInt(1);
                                    TestUtils.assertEquals(expected, record.getSymA(1));
                                    TestUtils.assertEquals(expected, held.valueOf(key));
                                    TestUtils.assertEquals(expected, cursor.getSymbolTable(1).valueBOf(key));
                                    TestUtils.assertEquals(id % 2 == 0 ? "fixed" : null, record.getSymA(2));
                                    Assert.assertNull(record.getSymA(3));
                                    rows++;
                                }
                                Assert.assertEquals(9000, rows);
                            } finally {
                                Misc.freeIfCloseable(held);
                            }
                        }
                    }
                    Assert.assertEquals(sql, 0, legacy.get());
                } finally {
                    engine.getBatchTestHooks().setCompileObserver(null);
                }
            }
        });
    }

    @Test
    public void testWindowJoinKernelComputesWideArgumentsOncePerSlaveRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wm AS (SELECT 4096::TIMESTAMP ts FROM long_sequence(1)) TIMESTAMP(ts)");
            execute("CREATE TABLE ws AS (SELECT x id, x::TIMESTAMP ts FROM long_sequence(4096)) TIMESTAMP(ts)");
            final String sql = "SELECT max(rpad(s.id::VARCHAR, 4096, 'p')) m, count() c FROM wm m WINDOW JOIN ws s "
                    + "RANGE BETWEEN 4096 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                // the join keeps the 4 KiB that it computes for each of the 4,096 rows
                assertMemoryFloorAt(compiler, sqlExecutionContext, sql, 6 * 4096 * 4096);
            }
        });
    }

    @Test
    public void testWindowJoinKernelGroupingCallsRequireGroupingSets() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w AS (SELECT x id, x::TIMESTAMP ts FROM long_sequence(5)) TIMESTAMP(ts)");
            for (String name : new String[]{"grouping", "grouping_id"}) {
                // A grouping function reads the grouping-set mask. The key may have been projected by a fallible cast.
                final String grouped = "SELECT k, " + name + "(k) g, count() FROM (SELECT id::VARCHAR::LONG k FROM w) GROUP BY ROLLUP(k)";
                assertBatchMatchesLegacyUnordered(grouped);
                Assert.assertEquals(grouped, 0, aggregateKernelLegacyCalls(grouped));
                // A WINDOW JOIN has no grouping sets. The binder rejects both functions at their call sites.
                final String sql = "SELECT m.id, " + name + "(s.id) FROM w m WINDOW JOIN w s RANGE BETWEEN 5 PRECEDING AND CURRENT ROW";
                for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(queryEngine);
                    try {
                        final SqlException e = Assert.assertThrows(SqlException.class, () -> Misc.free(select(sql)));
                        Assert.assertEquals(sql.indexOf(name), e.getPosition());
                        TestUtils.assertEquals("GROUPING() / GROUPING_ID() can only be used with GROUPING SETS, ROLLUP, or CUBE", e.getFlyweightMessage());
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testWindowJoinKernelIsOrderedStopsReadingAtTheFirstDecrease() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE wm AS (SELECT x id, x::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts)");
            execute("CREATE TABLE ws AS (SELECT x id, (10 - x)::INT::IPv4 ip, x::TIMESTAMP ts FROM long_sequence(5)) TIMESTAMP(ts)");
            final String window = " FROM wm m WINDOW JOIN ws s RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING EXCLUDE PREVAILING";
            final String value = "CASE WHEN s.id = 1 THEN '2' WHEN s.id = 2 THEN '1' ELSE 'x' END::LONG";
            final String ordered = "SELECT m.id, isOrdered(" + value + "), isOrdered(s.ip)" + window;
            assertAggregateKernelMatchesLegacy(ordered);
            assertAggregateKernelMatchesLegacy("SELECT ts, isOrdered(" + value.replace("s.id", "id") + ") FROM ws SAMPLE BY 10U ALIGN TO FIRST OBSERVATION");
            final String fail = ordered.replace("THEN '2'", "THEN '1'");
            assertBatchFailsLikeLegacy(fail, "x");
            Assert.assertEquals(0, aggregateKernelLegacyCalls(fail));
            // LEGACY calls the counter for the two rows of a window up to the decrease. BATCH computes the argument of all five,
            // so that it can wait for one behind the decrease, as in the second query, which changes no result.
            final String waiting = "SELECT m.id, isOrdered(CASE WHEN test_latched_counter() AND (s.id <> 2 OR wait_wal_table('waiting')) "
                    + "THEN -s.id END), count()" + window;
            assertWaitSuspends(1, -1, false, waiting, waiting.replace("s.id <> 2", "s.id <> 4"));
        });
    }

    @Test
    public void testWindowJoinKernelMasksSlaveAggregateFilters() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE wm (id LONG, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE ws (id LONG, v LONG, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("INSERT INTO wm VALUES (1, 5), (2, 10), (3, 11)");
            execute("INSERT INTO ws VALUES (1, 21, 8), (2, null, 9), (3, 6, 10), (4, 7, 15)");
            final String window = " FROM wm m WINDOW JOIN ws s RANGE BETWEEN 2 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            final String keeps = " FILTER (WHERE s.id > 1)";
            final String rejects = " FILTER (WHERE s.id < 0)";
            final String query = "SELECT m.id, count()" + keeps + " n, count(s.v)" + keeps + " nv, sum(s.v)" + keeps + " total, "
                    + "avg(s.v)" + keeps + " mean, min(s.v)" + rejects + " smallest, max(s.v)" + keeps + " largest, "
                    + "count_distinct(s.v)" + keeps + " vals" + window;
            assertAggregateKernelMatchesLegacy(query);
            assertAggregateKernelMatchesLegacy("SELECT m.id, sum(s.v) FILTER (WHERE s.id >= m.id) total" + window);

            final String outOfRange = "CASE WHEN s.id = 4 THEN 'z' ELSE '1' END::LONG";
            final String selected = "CASE WHEN s.id = 3 THEN 'y' ELSE '1' END::LONG";
            assertAggregateKernelMatchesLegacy("SELECT m.id, count() FILTER (WHERE " + outOfRange + " = 1) n" + window);
            assertAggregateKernelMatchesLegacy("SELECT m.id, sum(" + selected + ") FILTER (WHERE s.id < 3) total" + window);
            final String fails = "SELECT m.id, count() FILTER (WHERE " + selected + " = 1) n" + window;
            assertBatchFailsLikeLegacy(fails, "y");
            Assert.assertEquals(fails, 0, aggregateKernelLegacyCalls(fails));
        });
    }

    @Test
    public void testWindowJoinKernelMasterArgumentsUseTheCurrentRow() throws Exception {
        assertMemoryLeak(() -> {
            createWindowJoinKernelTables();
            final String calls = "sum(m.id * s.i) total, first(s.st || m.k) label, last(m.k) symbol, count() n";
            for (String sql : new String[]{
                    "SELECT m.id, " + calls + " FROM wm m WINDOW JOIN ws s RANGE BETWEEN 10 seconds PRECEDING AND CURRENT ROW EXCLUDE PREVAILING",
                    "SELECT m.id, " + calls + " FROM (SELECT * FROM wm WHERE id % 7 < 3) m WINDOW JOIN ws s ON (m.k = s.k) "
                            + "RANGE BETWEEN 2 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING",
                    "SELECT m.id, " + calls + " FROM wm m WINDOW JOIN ws s ON (s.id < 3) "
                            + "RANGE BETWEEN 2 seconds PRECEDING AND CURRENT ROW EXCLUDE PREVAILING"
            }) {
                assertBatchMatchesLegacy(sql);
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            }
            final String fail = "SELECT m.id, sum(s.i * (CASE WHEN m.id = 11 THEN 'x' ELSE '2' END)::INT) v "
                    + "FROM wm m WINDOW JOIN ws s RANGE BETWEEN 2 seconds PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            assertBatchFailsLikeLegacy(fail, "x");
            Assert.assertEquals(0, aggregateKernelLegacyCalls(fail));
        });
    }

    @Test
    public void testWindowJoinKernelResumesRowArgumentsAcrossWindows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE wm AS (SELECT x id, x::TIMESTAMP ts FROM long_sequence(6)) TIMESTAMP(ts)");
            execute("CREATE TABLE ws AS (SELECT x id, ('k' || x)::SYMBOL k, x::TIMESTAMP ts FROM long_sequence(9)) TIMESTAMP(ts)");
            final String window = " FROM wm m WINDOW JOIN ws s RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING EXCLUDE PREVAILING";
            // A sequence continues across overlapping windows, for each of their rows.
            assertBatchMatchesLegacy("SELECT m.id, sum(timestamp_sequence(0, 1)::LONG + m.id + s.id), last(s.k)" + window);
            // LEGACY computes the argument of first() for the first row of a window alone, so that its sequence goes on by one
            // from window to window. BATCH computes a volatile argument once for each row of each window, whichever of the
            // values the call reads, so that it goes on by the rows of the windows: 3, 4, 5, 5 and 5.
            final String first = "SELECT m.id, first(timestamp_sequence(20, 1)::LONG) f, last(s.k) l" + window;
            TestUtils.assertEquals(
                    """
                            id\tf\tl
                            1\t20\tk3
                            2\t21\tk4
                            3\t22\tk5
                            4\t23\tk6
                            5\t24\tk7
                            6\t25\tk8
                            """,
                    printed(first)
            );
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                TestUtils.assertEquals(
                        """
                                id\tf\tl
                                1\t20\tk3
                                2\t23\tk4
                                3\t27\tk5
                                4\t32\tk6
                                5\t37\tk7
                                6\t42\tk8
                                """,
                        printed(first)
                );
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }

            // The second row of the first window waits after count() and the first random draw. Resuming keeps the
            // earlier row, the preceding calls, and the volatile operand evaluated before the wait.
            final String calls = "SELECT m.id, count(), sum(rnd_int(1, 100, 0) + s.id), "
                    + "sum(CASE WHEN test_latched_counter() AND (m.id <> 1 OR s.id <> 2 OR wait_wal_table('waiting')) "
                    + "THEN rnd_int(1, 100, 0) + s.id END)";
            final String unfiltered = calls + window;
            final String filtered = calls + window.replace(" RANGE", " ON (test_latched_counter() AND s.id >= m.id) RANGE");
            // A computed SYMBOL result keeps the dictionary of its argument across the wait.
            final String computedSymbol = unfiltered.replace("count(),", "first((s.k || '!')::SYMBOL), count(),");
            // corr() reads its arguments in order. arg_max() reads the ordering key before the value it selects.
            // Each wait leaves one completed sibling and a later random draw that detects a repeated evaluation.
            final String secondWaits = "SELECT m.id, corr((s.id + rnd_int(1, 100, 0))::DOUBLE, "
                    + "CASE WHEN m.id <> 1 OR s.id <> 2 OR wait_wal_table('waiting') THEN s.id::DOUBLE END), "
                    + "sum(s.id + rnd_int(1, 100, 0))" + window;
            final String firstWaits = "SELECT m.id, arg_max(CASE WHEN m.id <> 1 OR s.id <> 2 OR wait_wal_table('waiting') "
                    + "THEN s.id END, rnd_int(1000, 2000, 0) + 5000 * s.id), sum(s.id + rnd_int(1, 100, 0))" + window;
            final String timestampWaits = "SELECT m.id, arg_max(CASE WHEN test_latched_counter() AND (m.id <> 1 OR s.id <> 2"
                    + " OR wait_wal_table('waiting')) THEN (s.id::TIMESTAMP_NS)::STRING END, to_uuid(0L,s.id))" + window;
            assertWaitSuspends(1, unfiltered, filtered, computedSymbol, secondWaits, firstWaits, timestampWaits);
        });
    }

    @Test
    public void testWindowJoinKernelRunsNoLegacyAggregate() throws Exception {
        // a WINDOW JOIN step whose every call has a kernel and reads the slave rows alone reduces each window on kernels and
        // returns legacy's rows: with and without the prevailing row, with a filter and a key, over empty windows and
        // windows that span the batches of the slave rows, with computed, fallible, some-row and variable-size arguments
        assertMemoryLeak(() -> {
            createWindowJoinKernelTables();
            // one GEOHASH of each width of storage, and a row without any
            execute("CREATE TABLE wg AS (SELECT rnd_symbol('a', 'b', 'c') k, rnd_geohash(5) g1, rnd_geohash(10) g2, rnd_geohash(20) g4, rnd_geohash(40) g8, "
                    + "(x * 1_000_000)::TIMESTAMP ts FROM long_sequence(6_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO wg (k, ts) VALUES ('a', 1_500_000)");
            final String calls = """
                    count() c, sum(s.v) sv, avg(s.d) a, min(s.i) mi, max(s.d) ma, first(s.v) f, last(s.d) l, ksum(s.d) ks, sum(s.v * 2) s2,
                    count_distinct(s.i) cd, string_agg(s.st, ',') sa, approx_percentile(s.i::DOUBLE, 0.5) p, first((s.v % 100)::DECIMAL(2, 0)) fd""";
            final String geohashes = "first(s.g1) f1, last(s.g2) l2, first_not_null(s.g4) f4, last_not_null(s.g8) l8, last(s.g1) l1, first(s.g8) f8";
            for (String sql : new String[]{
                    "SELECT m.id, " + calls + " FROM wm m WINDOW JOIN ws s RANGE BETWEEN 10 seconds PRECEDING AND CURRENT ROW EXCLUDE PREVAILING",
                    "SELECT m.id, " + calls + " FROM wm m WINDOW JOIN ws s RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING INCLUDE PREVAILING",
                    "SELECT m.id, " + calls + " FROM wm m WINDOW JOIN ws s ON (s.i > 40) RANGE BETWEEN 3 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING",
                    "SELECT m.id, " + calls + " FROM wm m WINDOW JOIN ws s ON (m.k = s.k) RANGE BETWEEN 5 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING",
                    "SELECT m.id, " + calls + " FROM wm m WINDOW JOIN ws s ON (m.k = s.k AND s.i % 3 = 0) RANGE BETWEEN 5 seconds PRECEDING AND CURRENT ROW EXCLUDE PREVAILING",
                    "SELECT m.id, first(s.st) f, last(s.st) l, arg_min(s.st::VARCHAR, s.id) a FROM wm m WINDOW JOIN ws s RANGE BETWEEN 1 second PRECEDING AND CURRENT ROW EXCLUDE PREVAILING",
                    "SELECT m.id, count() c, sum(s.v) sv, first(s.d) f FROM wm m WINDOW JOIN ws s RANGE BETWEEN 10 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING",
                    "SELECT m.id, count() c, sum(s.v) sv, last(s.d) l FROM wm m WINDOW JOIN ws s RANGE BETWEEN 3600 seconds PRECEDING AND CURRENT ROW EXCLUDE PREVAILING LIMIT 40",
                    "SELECT m.id, " + geohashes + " FROM wm m WINDOW JOIN wg s RANGE BETWEEN 3 seconds PRECEDING AND CURRENT ROW EXCLUDE PREVAILING",
                    "SELECT m.id, " + geohashes + " FROM wm m WINDOW JOIN wg s ON (m.k = s.k) RANGE BETWEEN 1 second PRECEDING AND CURRENT ROW INCLUDE PREVAILING",
                    "SELECT m.id, " + geohashes + " FROM wm m WINDOW JOIN wg s ON (s.g2 IS NOT NULL) RANGE BETWEEN 3 seconds PRECEDING AND CURRENT ROW INCLUDE PREVAILING"
            }) {
                assertAggregateKernelSumsMatchLegacy(sql);
            }
        });
    }

    @Test
    public void testWindowJoinKeysOfEveryTypeMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(300, "HOUR");
            execute("""
                    CREATE TABLE b AS (
                        SELECT *, a_symbol::string s_str, a_symbol::varchar s_vc, a_string::varchar str_vc, (ts::timestamp_ns + a_long % 2)::timestamp_ns n
                        FROM all_types WHERE a_int % 3 = 0
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            for (String column : SORT_KEY_COLUMNS) {
                // the equality of floating point numbers has a tolerance, which no key has
                final boolean isKey = !column.equals("a_float") && !column.equals("a_double");
                assertWindowJoinKeys("a." + column + " = b." + column, isKey ? "condition: " + column + " = " + column : "filter: ");
            }
            assertWindowJoinKeys("b.s_str = a.a_symbol", "condition: a_symbol = s_str");
            assertWindowJoinKeys("a.a_symbol = b.s_vc", "condition: a_symbol = s_vc");
            assertWindowJoinKeys("a.a_string = b.str_vc", "condition: a_string = str_vc");
            assertWindowJoinKeys("a.a_varchar = b.a_symbol", "condition: a_varchar = a_symbol");
            // nanoseconds between two microseconds equal none
            assertWindowJoinKeys("a.ts = b.n", "condition: ts = n");
            assertWindowJoinKeys("a.a_int = b.a_int AND a.a_symbol = b.s_vc AND a.a_long256 = b.a_long256",
                    "condition: a_int = a_int AND a_symbol = s_vc AND a_long256 = a_long256");
            assertWindowJoinKeys("a.a_symbol = b.a_symbol AND a.a_varchar = b.a_symbol", "condition: a_symbol = a_symbol AND a_varchar = a_symbol");
            // two columns of one side, a constant and a computed value are no keys
            assertWindowJoinKeys("a.a_boolean = b.a_boolean AND b.s_str = b.s_vc AND b.a_int + 1 = a.a_int + 1 AND b.a_byte = 1::BYTE",
                    "condition: a_boolean = a_boolean\n");
        });
    }

    @Test
    public void testWindowJoinMatchesHandComputedResults() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO m VALUES
                    (1, 'a', '2024-01-01T00:00:10.000000Z'),
                    (2, 'b', '2024-01-01T00:00:20.000000Z'),
                    (3, NULL, '2024-01-01T00:00:30.000000Z'),
                    (4, 'a', '2024-01-01T00:01:00.000000Z')
                    """);
            execute("CREATE TABLE s (k SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO s VALUES
                    ('a', 1.0, '2024-01-01T00:00:00.000000Z'),
                    ('b', 2.0, '2024-01-01T00:00:05.000000Z'),
                    ('a', NULL, '2024-01-01T00:00:10.000000Z'),
                    (NULL, 4.0, '2024-01-01T00:00:15.000000Z'),
                    ('b', 5.0, '2024-01-01T00:00:25.000000Z'),
                    ('a', 3.0, '2024-01-01T00:00:50.000000Z')
                    """);
            final String select = "SELECT m.id, count() c, sum(s.v) sv, first(s.v) f FROM m WINDOW JOIN s ";
            final String[][] cases = {
                    {"RANGE BETWEEN 5 second PRECEDING AND CURRENT ROW EXCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t2\t2.0\t2.0
                            2\t1\t4.0\t4.0
                            3\t1\t5.0\t5.0
                            4\t0\tnull\tnull
                            """},
                    {"RANGE BETWEEN 5 second PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t2\t2.0\t2.0
                            2\t1\t4.0\t4.0
                            3\t1\t5.0\t5.0
                            4\t1\t3.0\t3.0
                            """},
                    {"RANGE BETWEEN 4 second PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t2\t2.0\t2.0
                            2\t1\t4.0\t4.0
                            3\t1\t5.0\t5.0
                            4\t1\t3.0\t3.0
                            """},
                    {"ON (m.k = s.k) RANGE BETWEEN 5 second PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t2\t1.0\t1.0
                            2\t1\t2.0\t2.0
                            3\t1\t4.0\t4.0
                            4\t1\t3.0\t3.0
                            """},
                    {"ON (m.k = s.k) RANGE BETWEEN 5 second PRECEDING AND CURRENT ROW EXCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t1\tnull\tnull
                            2\t0\tnull\tnull
                            3\t0\tnull\tnull
                            4\t0\tnull\tnull
                            """},
                    {"ON (m.k = s.k AND s.v > 1.5) RANGE BETWEEN 5 second PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t0\tnull\tnull
                            2\t1\t2.0\t2.0
                            3\t1\t4.0\t4.0
                            4\t1\t3.0\t3.0
                            """},
                    {"ON (s.v > m.id + 0.5) RANGE BETWEEN 4 second PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t1\t2.0\t2.0
                            2\t1\t4.0\t4.0
                            3\t1\t5.0\t5.0
                            4\t1\t5.0\t5.0
                            """},
                    {"ON (s.v > m.id + 0.5) RANGE BETWEEN 5 second PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t1\t2.0\t2.0
                            2\t1\t4.0\t4.0
                            3\t1\t5.0\t5.0
                            4\t1\t5.0\t5.0
                            """},
                    {"ON (s.v > m.id + 1.5) RANGE BETWEEN 5 second PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t0\tnull\tnull
                            2\t1\t4.0\t4.0
                            3\t1\t5.0\t5.0
                            4\t0\tnull\tnull
                            """},
                    {"ON (1 = 0) RANGE BETWEEN 5 second PRECEDING AND CURRENT ROW INCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t0\tnull\tnull
                            2\t0\tnull\tnull
                            3\t0\tnull\tnull
                            4\t0\tnull\tnull
                            """},
                    {"RANGE BETWEEN 1 second FOLLOWING AND 10 second FOLLOWING EXCLUDE PREVAILING", """
                            id\tc\tsv\tf
                            1\t1\t4.0\t4.0
                            2\t1\t5.0\t5.0
                            3\t0\tnull\tnull
                            4\t0\tnull\tnull
                            """},
                    {"RANGE BETWEEN 1 second PRECEDING AND CURRENT ROW EXCLUDE PREVAILING WHERE 1 = 0", "id\tc\tsv\tf\n"}
            };
            for (String[] c : cases) {
                final String sql = select + c[0];
                final StringSink legacy = new StringSink();
                printSql(sql, legacy);
                TestUtils.assertEquals(sql, c[1], legacy);
                assertBatch(sql, c[1], null);
            }
            assertBatch("SELECT m.ts, m.id, count() c FROM m WINDOW JOIN s RANGE BETWEEN 10 second PRECEDING AND CURRENT ROW EXCLUDE PREVAILING", """
                    ts\tid\tc
                    2024-01-01T00:00:10.000000Z\t1\t3
                    2024-01-01T00:00:20.000000Z\t2\t2
                    2024-01-01T00:00:30.000000Z\t3\t1
                    2024-01-01T00:01:00.000000Z\t4\t1
                    """, "ts");
        });
    }

    @Test
    public void testWindowJoinOversizedFirstAndLastWithShortFinalChunk() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_WINDOW_STORE_PAGE_SIZE, 1024);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES (259), (260)");
            execute("CREATE TABLE s AS (SELECT x v, timestamp_sequence(1, 1) ts FROM long_sequence(260)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT first(s.v) f, last(s.v) l, min(s.v) lo, max(s.v) hi, count() c, sum(s.v) total"
                    + " FROM m WINDOW JOIN s RANGE BETWEEN 258 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            final String expected = "f\tl\tlo\thi\tc\ttotal\n1\t259\t1\t259\t259\t33670\n2\t260\t2\t260\t259\t33929\n";
            assertBatch(sql, expected, null);
            execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            assertBatch(sql, expected, null);
        });
    }

    @Test
    public void testWindowJoinPrevailingFailsWhereAWindowNeedsTheRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES (1, 7, 2_000_000), (2, 7, 3_500_000), (9, 7, 4_500_000), (3, 7, 5_000_000), (4, 7, 6_500_000)");
            execute("CREATE TABLE s AS (SELECT x v, 7 k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            final String error = "inconvertible value: 1000 [LONG -> DECIMAL(2,0)]";
            for (String key : new String[]{"", "m.k = s.k AND "}) {
                for (String slave : new String[]{"s", "(s WHERE v <> 1) s"}) {
                    // the filter fails for the row at 4s, which prevails in the window of master row 9 alone: that of row 3
                    // begins with a row at its first time
                    final String sql = "SELECT m.id, count() c, sum(s.v) n FROM (m WHERE id <> %d) m WINDOW JOIN " + slave + " ON (" + key
                            + "(CASE WHEN s.v = 4 AND m.id > 0 THEN 1000 ELSE s.v END)::DECIMAL(2,0) > 0) RANGE BETWEEN CURRENT ROW AND CURRENT ROW INCLUDE PREVAILING";
                    assertBatch(String.format(sql, 9), "id\tc\tn\n1\t1\t2\n2\t1\t3\n3\t1\t5\n4\t1\t6\n", null);
                    // legacy joins a whole frame before it returns a row, and takes no sub-query on the right side
                    if (slave.equals("s")) {
                        assertBatchFailsLikeLegacy(String.format(sql, 0), error);
                    }
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try {
                        assertRowsBeforeError(String.format(sql, 0), "1\t1\t2\n2\t1\t3\n", error);
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testWindowJoinPrevailingKeysWithResidualAndMovingBounds() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s (k SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO s VALUES ('a',10,10), ('b',11,11), (null,12,12), ('a',20,20), "
                    + "('b',21,21), (null,22,22), ('a',30,30), ('a',31,30), ('b',32,32)");
            execute("CREATE TABLE m (k SYMBOL, ceiling INT, radius INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES ('b',30,0,40), ('a',25,0,41), (null,50,0,42), "
                    + "('a',20,23,43), ('a',50,45,44), (null,5,0,45), ('missing',50,0,46)");
            final String sql = "SELECT m.k, first(s.v) f, last(s.v) l, count() c FROM m WINDOW JOIN s "
                    + "ON (s.k = m.k AND s.v <= m.ceiling) RANGE BETWEEN m.radius PRECEDING AND CURRENT ROW INCLUDE PREVAILING";
            final String expected = """
                    k	f	l	c
                    b	21	21	1
                    a	20	20	1
                    	22	22	1
                    a	20	20	1
                    a	10	31	4
                    	null	null	0
                    missing	null	null	0
                    """;
            assertBatch(sql, expected, null);
            execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '1970-01-01'");
            assertBatch(sql, expected, null);
        });
    }

    @Test
    public void testWindowJoinPrevailingPassesAFilterOfBothSidesInPlace() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE m AS (SELECT x id, CASE WHEN x % 17 > 0 THEN (x % 5)::STRING END::SYMBOL k, CASE WHEN x % 13 > 0 THEN rnd_long(0, 999, 0) END w,
                    CASE WHEN x % 11 > 0 THEN (x % 9 - 2)::INT END radius, (x * 3_000_000)::TIMESTAMP ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("""
                    CREATE TABLE s AS (SELECT x id, CASE WHEN x % 19 > 0 THEN (x % 6)::STRING END::SYMBOL k, CASE WHEN x % 7 > 0 THEN rnd_long(0, 999, 0) END v,
                    ('g' || x % 23)::SYMBOL g, (x / 2 * 2_000_000)::TIMESTAMP ts FROM long_sequence(9_000)) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("CREATE TABLE f AS (SELECT * FROM s WHERE id % 4 <> 1) TIMESTAMP(ts) PARTITION BY HOUR", context);
            for (int run = 0; run < 2; run++) {
                for (String condition : new String[]{
                        "s.v > m.w",
                        // few rows pass, or none
                        "s.v <= m.w AND s.v >= m.w",
                        "s.v > m.w + 5_000",
                        "m.k = s.k AND s.v < m.w",
                        "m.k = s.k AND s.v <= m.w AND s.v >= m.w AND s.id > 100",
                        // a value of the master in an argument, and the symbols of a value, need the row for each pair as well
                        "m.k = s.k",
                        ""
                }) {
                    for (String range : new String[]{"5 SECONDS PRECEDING AND CURRENT ROW", "m.radius SECONDS PRECEDING AND 1 SECOND FOLLOWING", "CURRENT ROW AND CURRENT ROW"}) {
                        final String sql = "SELECT m.id, count() c, first(s.id) f, last(s.id) l, sum(s.v - m.w) d, last(s.g) g, first(s.v::SYMBOL) y FROM m WINDOW JOIN $s s"
                                + (condition.isEmpty() ? "" : " ON (" + condition + ')') + " RANGE BETWEEN " + range + " INCLUDE PREVAILING";
                        assertWindowJoinInPlace(compiler, context, sql, "s", "s");
                        // the filter and the columns of the slave are those of a sub-query
                        assertWindowJoinInPlace(compiler, context, sql, "f", "(SELECT ts, g, v, id, k FROM s WHERE id % 4 <> 1)");
                    }
                }
                engine.execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '1970-01-01T00'", context);
            }
        });
    }

    @Test
    public void testWindowJoinPrevailingReadsSparseKeysOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s AS (SELECT (CASE WHEN x <= 4096 THEN x ELSE 0 END)::SYMBOL k, "
                    + "x v, timestamp_sequence(1, 1) ts FROM long_sequence(30_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE m AS (SELECT x::SYMBOL k, timestamp_sequence(30_001, 1) ts FROM long_sequence(64)) TIMESTAMP(ts) PARTITION BY DAY");
            final String sql = "SELECT m.k, first(s.v) v FROM m WINDOW JOIN s ON (m.k = s.k) "
                    + "RANGE BETWEEN CURRENT ROW AND CURRENT ROW INCLUDE PREVAILING";
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final int[] checks = {0};
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(new AtomicBooleanCircuitBreaker(engine) {
                    @Override
                    public void statefulThrowExceptionIfTrippedNoThrottle() {
                        checks[0]++;
                        super.statefulThrowExceptionIfTrippedNoThrottle();
                    }
                });
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record record = cursor.getRecord();
                    for (int key = 1; key <= 64; key++) {
                        Assert.assertTrue(cursor.hasNext());
                        TestUtils.assertEquals(Integer.toString(key), record.getSymA(0));
                        Assert.assertEquals(key, record.getLong(1));
                    }
                    Assert.assertFalse(cursor.hasNext());
                }
                Assert.assertTrue("candidate checks: " + checks[0], checks[0] < 60_000);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testWindowJoinReadsChangedTimestampParameterInLaterOutputBatches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE mutable_join_bind AS (SELECT x id,to_uuid(0L,x) u,(x*1000L)::TIMESTAMP ts"
                    + " FROM long_sequence(4096)) TIMESTAMP(ts)");
            final String beforeEpoch = "1969-12-31T23:59:59.999999993Z";
            final String seven = "1970-01-01T00:00:00.000000007Z";
            final String nine = "1970-01-01T00:00:00.000000009Z";
            final String sql = "SELECT m.ts,arg_max($1,t.u) FROM mutable_join_bind m WINDOW JOIN mutable_join_bind t"
                    + " RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            final boolean parallel = sqlExecutionContext.isParallelWindowJoinEnabled();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setParallelWindowJoinEnabled(false);
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (boolean varchar : new boolean[]{false, true}) {
                    bindVariableService.clear();
                    setTimestampTextParameter(varchar, beforeEpoch);
                    try (RecordCursorFactory factory = select(sql)) {
                        for (int open = 0; open < 4; open++) {
                            final String initial = open == 1 ? null : open == 2 ? beforeEpoch : open == 3 ? nine : seven;
                            final long expected = open == 1 ? Numbers.LONG_NULL : open == 2 ? -7 : open == 3 ? 9 : 7;
                            setTimestampTextParameter(varchar, initial);
                            int rows = 0;
                            // Temporal text bind variables are parsed once at cursor open; mid-cursor mutation keeps the open-time value,
                            // while reopening reflects the updated bind value.
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                while (cursor.hasNext()) {
                                    Assert.assertEquals(sql, expected, cursor.getRecord().getTimestamp(1));
                                    if (++rows == 1025) {
                                        setTimestampTextParameter(varchar, nine);
                                    } else if (rows == 2049) {
                                        setTimestampTextParameter(varchar, open == 0 ? "wrong_join_bind" : initial);
                                    }
                                }
                                Assert.assertEquals(4096, rows);
                            }
                        }
                        setTimestampTextParameter(varchar, "wrong_join_bind");
                        final ImplicitCastException failure = Assert.assertThrows(ImplicitCastException.class,
                                () -> printFactoryRows(factory, sqlExecutionContext));
                        TestUtils.assertContains(failure.getFlyweightMessage(), "wrong_join_bind");
                    }
                }
            } finally {
                sqlExecutionContext.setParallelWindowJoinEnabled(parallel);
                sqlExecutionContext.setQueryEngine(previousEngine);
                bindVariableService.clear();
            }
        });
    }

    @Test
    public void testWindowJoinReadsTimestampAtItsDemandedJoinedRow() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE offset_values AS (SELECT id,s,s::VARCHAR v,s::SYMBOL sym,wanted,"
                    + " CASE WHEN wanted THEN '00000000-0000-0000-0000-000000000001'::UUID END score,"
                    + " '00000000-0000-0000-0000-000000000001'::UUID all_scores,ts FROM (SELECT x id,"
                    + " x IN (3,5,7,14,20) wanted, CASE x"
                    + " WHEN 3 THEN '1970-01-01T00:00:00.000000003Z' WHEN 5 THEN '1970-01-01T00:00:00.000000005Z'"
                    + " WHEN 7 THEN '1970-01-01T00:00:00.000000007Z' WHEN 14 THEN '1970-01-01T00:00:00.000000014Z'"
                    + " WHEN 20 THEN '1970-01-01T00:00:00.000000020Z' ELSE 'unread_range_row' END s,"
                    + " (x*1_000_000L)::TIMESTAMP ts FROM long_sequence(21) WHERE x NOT IN (16,17,18))) TIMESTAMP(ts)");
            execute("CREATE TABLE offset_probes AS (SELECT ((x-1)*3_000_000L)::TIMESTAMP ts FROM long_sequence(8)) TIMESTAMP(ts)");
            // Each nonempty three-row range demands position 2, 1, 0, no position, 1, or 1. The range at 18 is empty.
            final long[] expected = {Numbers.LONG_NULL, 3, 5, 7, Numbers.LONG_NULL, 14, Numbers.LONG_NULL, 20};
            for (String column : new String[]{"s", "v", "sym"}) {
                for (String call : new String[]{"arg_max(t." + column + ",t.score)", "arg_min(t." + column + ",t.all_scores) FILTER (WHERE t.wanted)"}) {
                    final String sql = "SELECT m.ts, " + call + " stamp FROM offset_probes m WINDOW JOIN offset_values t"
                            + " RANGE BETWEEN 2000000 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
                    for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                        sqlExecutionContext.setQueryEngine(mode);
                        try (RecordCursorFactory factory = select(sql)) {
                            Assert.assertTrue(sql, ColumnType.isTimestampNano(factory.getMetadata().getColumnType(1)));
                            for (int pass = 0; pass < 2; pass++) {
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    for (int i = 0; i < expected.length; i++) {
                                        Assert.assertTrue(sql, cursor.hasNext());
                                        Assert.assertEquals(sql, i * 3_000_000L, cursor.getRecord().getTimestamp(0));
                                        Assert.assertEquals(sql, expected[i], cursor.getRecord().getTimestamp(1));
                                    }
                                    Assert.assertFalse(sql, cursor.hasNext());
                                }
                            }
                        } finally {
                            sqlExecutionContext.setQueryEngine(previousEngine);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testWindowJoinSharesRightFramesAcrossDrivers() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table m as (select x id, (x % 5)::string::symbol k, timestamp_sequence(0, 1000000) ts "
                    + "from long_sequence(9000)) timestamp(ts) partition by hour", context);
            engine.execute("create table s as (select (x % 5)::string::symbol k, x v, timestamp_sequence(0, 1000000) ts "
                    + "from long_sequence(9000)) timestamp(ts) partition by hour", context);
            final String sql = "select m.id, first(s.v), last(s.v), count() from m window join s on (m.k = s.k) "
                    + "range between 2 seconds preceding and 1 second following include prevailing";
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink plan = new StringSink();
            TestUtils.printSql(compiler, context, "explain " + sql, plan);
            Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains("Window Join") && line.endsWith("4 |")));
            assertParallelMatchesLegacy(compiler, context, sql);
            engine.execute("alter table s convert partition to parquet list '1970-01-01T00'", context);
            assertParallelMatchesLegacy(compiler, context, sql);
        });
    }

    @Test
    public void testWindowJoinVectorAggregatesSkipInfiniteMaximum() throws Exception {
        // max() skips +/-Infinity as NULL on every path, the vectorized one included, so the window holds 5.0 as its
        // maximum; it used to return Infinity, which the vectorized path compared as a number
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO m VALUES (2)");
            execute("CREATE TABLE s (v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO s VALUES ('Infinity', 1), (5.0, 2)");
            final String sql = "SELECT max(s.v), count() FROM m WINDOW JOIN s "
                    + "RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(mode);
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(5.0, cursor.getRecord().getDouble(0), 0.0);
                    Assert.assertEquals(2, cursor.getRecord().getLong(1));
                    Assert.assertFalse(cursor.hasNext());
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }
}
