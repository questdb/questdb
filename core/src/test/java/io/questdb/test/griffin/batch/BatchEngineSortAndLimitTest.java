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
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.SymbolMapReaderImpl;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.sort.BatchMerge;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchUnionAllSource;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Chars;
import io.questdb.std.Hash;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;


public class BatchEngineSortAndLimitTest extends AbstractBatchEngineTest {
    @Test
    public void testBucketWorkersFullSortAndTopK() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_SORT_ENCODED_PARALLEL_THRESHOLD, 512);
        final TestWorkerPool pool = new TestWorkerPool("batch-sort", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            final Thread owner = Thread.currentThread();
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            final String keys = "select x, case when x % 7 = 0 then null else x * 1597 % 89 end k, "
                    + "('a long shared sort prefix ' || (x % 17))::varchar v from long_sequence(32768) ";
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (String order : new String[]{
                        // a LIMIT keeps more rows than the threshold, for the workers to order
                        "order by k",
                        "order by k desc, v limit 19, 5051",
                        "order by k, v desc limit -5051,-19"
                }) {
                    context.setQueryEngine(QueryEngine.LEGACY);
                    final StringSink expected = new StringSink();
                    TestUtils.printSql(compiler, context, keys + order, expected);
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(compiler, keys + order, context)) {
                        for (boolean cancel : new boolean[]{true, false}) {
                            final CountDownLatch worker = new CountDownLatch(1);
                            final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                            ((SqlExecutionContextImpl) context).with(new AtomicBooleanCircuitBreaker(engine) {
                                // the drivers read it before each step, a part of a round of the sort included
                                @Override
                                public int getState(long millis, long fd) {
                                    if (Thread.currentThread() != owner) {
                                        worker.countDown();
                                        if (cancel) {
                                            return STATE_CANCELLED;
                                        }
                                    } else {
                                        awaitWorker();
                                    }
                                    return super.getState(millis, fd);
                                }

                                @Override
                                public void statefulThrowExceptionIfTrippedTimeThrottled() {
                                    if (Thread.currentThread() == owner) {
                                        awaitWorker();
                                    }
                                }

                                private void awaitWorker() {
                                    if (worker.getCount() > 0
                                            && pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED) > launches) {
                                        try {
                                            Assert.assertTrue("sort worker did not run", worker.await(10, TimeUnit.SECONDS));
                                        } catch (InterruptedException e) {
                                            throw new AssertionError(e);
                                        }
                                    }
                                }
                            });
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, sink);
                                Assert.assertFalse("sort worker did not cancel the query", cancel);
                            } catch (CairoException e) {
                                Assert.assertTrue(cancel);
                                Assert.assertEquals(SqlExecutionCircuitBreaker.STATE_CANCELLED, e.getInterruptionReason());
                            } finally {
                                ((SqlExecutionContextImpl) context).with(previous);
                            }
                            Assert.assertEquals("sort worker did not visit the breaker", 0, worker.getCount());
                            Assert.assertNull(context.getMemoryTracker());
                        }
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        }, configuration, LOG));
    }

    @Test
    public void testDistinctMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            assertBatchMatchesLegacyUnordered("SELECT DISTINCT a_symbol FROM all_types");
            assertBatchMatchesLegacyUnordered("SELECT DISTINCT a_int, a_varchar FROM all_types WHERE a_boolean");
            assertBatchMatchesLegacyUnordered("SELECT DISTINCT a_symbol, a_long256, a_uuid FROM all_types");
            assertBatchMatchesLegacyUnordered("SELECT DISTINCT a_int % 10 k FROM all_types");
            assertBatchMatchesLegacyUnordered("SELECT count(DISTINCT a_varchar) c, count(DISTINCT a_symbol) s FROM all_types");
            assertBatchMatchesLegacyUnordered("SELECT a_boolean, count(DISTINCT a_long) c, string_agg(DISTINCT a_symbol, ',') s FROM all_types");
        });
    }

    @Test
    public void testDistinctPerTimestampKeepsOneTimestampsTuples() throws Exception {
        assertMemoryLeak(() -> {
            // every tuple differs, which a set of every tuple seen holds at once
            execute("CREATE TABLE tab AS (SELECT (x * 1_000_000L)::TIMESTAMP ts, x v FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE one AS (SELECT 0::TIMESTAMP ts, x v FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final StringSink expected = new StringSink();
            printSql("SELECT DISTINCT ts, v, max(v) OVER () m FROM tab", expected);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory factory = select("SELECT DISTINCT ts, v, max(v) OVER () m FROM tab");
                    RecordCursorFactory oneTimestamp = select("SELECT DISTINCT ts, v, max(v) OVER () m FROM one")
            ) {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4L * 1024 * 1024);
                assertFactory(expected, factory);
                assertFactoryFails(oneTimestamp, "query memory limit exceeded");
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testExceptAndIntersectMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE l AS (
                        SELECT (x % 7)::int k, rnd_symbol('a', 'b', 'c', NULL) s, CASE WHEN x % 5 = 0 THEN NULL ELSE 'v' || (x % 4) END v,
                        (x % 3)::long g, timestamp_sequence('2024-01-01', 600_000_000) ts
                        FROM long_sequence(300)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("""
                    CREATE TABLE r AS (
                        SELECT (x % 4)::int k, rnd_symbol('b', 'c', 'd', NULL) s, CASE WHEN x % 3 = 0 THEN NULL ELSE 'v' || (x % 6) END v,
                        (x % 2)::long g, timestamp_sequence('2024-01-01', 1_200_000_000) ts
                        FROM long_sequence(150)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE e (k INT, s SYMBOL, v VARCHAR, g LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            for (String operation : new String[]{"EXCEPT", "EXCEPT ALL", "INTERSECT", "INTERSECT ALL"}) {
                for (String columns : new String[]{"k", "k, s", "s, v", "v, k, g"}) {
                    assertSetRowsMatchLegacy("SELECT " + columns + " FROM l " + operation + " SELECT " + columns + " FROM r");
                    assertSetRowsMatchLegacy("SELECT " + columns + " FROM r " + operation + " SELECT " + columns + " FROM l");
                    assertSetRowsMatchLegacy("SELECT " + columns + " FROM l " + operation + " SELECT " + columns + " FROM l");
                    assertSetRowsMatchLegacy("SELECT " + columns + " FROM l " + operation + " SELECT " + columns + " FROM e");
                    assertSetRowsMatchLegacy("SELECT " + columns + " FROM e " + operation + " SELECT " + columns + " FROM l");
                    assertSetRowsMatchLegacy("(SELECT " + columns + " FROM l LIMIT 1) " + operation + " SELECT " + columns + " FROM r");
                }
                assertBatchMatchesLegacy("SELECT k, ts FROM l " + operation + " SELECT k, ts FROM r", "ts");
                assertBatchMatchesLegacy("SELECT ts, s FROM l " + operation + " SELECT ts, s FROM r WHERE k > 1", "ts");
                assertSetRowsMatchLegacy("SELECT k, ts FROM l " + operation + " SELECT g, ts FROM r");
                assertSetRowsMatchLegacy("SELECT s FROM l " + operation + " SELECT v FROM r");
                assertSetRowsMatchLegacy("SELECT v FROM l " + operation + " SELECT s FROM r");
                assertSetRowsMatchLegacy("SELECT s FROM l " + operation + " SELECT s::string FROM r");
            }
        });
    }

    @Test
    public void testLimitBatchAndFrameBoundariesMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 30_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String[] limits = {
                    "2_047", "2_048", "2_049", "4_096", "4_097", "-2_047", "-2_048", "-2_049", "-4_096", "-4_097",
                    "2_047, 2_049", "2_048, 4_097", "-4_097, -2_047", "-6_000, -2_048", "2_048, -2_048", "0, -2_049",
                    "4_097, -4_097", "1, -1", "-9_999, -1"
            };
            final String[] queries = {
                    "SELECT a, ts FROM t",
                    "SELECT a, ts FROM t WHERE a > 0",
                    "SELECT a, ts FROM t WHERE a % 2 = 0"
            };
            for (String query : queries) {
                for (String limit : limits) {
                    assertBatchMatchesLegacy(query + " LIMIT " + limit, "ts");
                }
            }
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                for (String query : queries) {
                    for (String limit : limits) {
                        assertBatchMatchesLegacy(query + " LIMIT " + limit, "ts");
                    }
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testLimitBindVariablesOnReusedFactory() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            final long max = Long.MAX_VALUE;
            final long min = Long.MIN_VALUE + 1;
            final long nul = Numbers.LONG_NULL;
            final long[][] values = {
                    {nul}, {0}, {1}, {5}, {99}, {100}, {101}, {max}, {-1}, {-5}, {-99}, {-100}, {-101}, {min}, {3_000_000_000L}
            };
            final long[][] pairs = {
                    {nul, nul}, {nul, 5}, {nul, -5}, {nul, 0}, {5, nul}, {-5, nul}, {0, nul}, {0, 0}, {5, 5}, {-5, -5},
                    {2, 5}, {5, 2}, {-2, -5}, {-5, -2}, {5, -2}, {0, -2}, {-2, 0}, {2, 0}, {0, 2}, {99, 101}, {101, 200},
                    {-200, -101}, {-101, -99}, {max, max - 1}, {max - 1, max}, {min, -1}, {-1, min}, {min, 0}, {0, min},
                    {max, -1}, {3, min}, {2_147_483_648L, 2_147_483_650L}, {98, -1}, {0, -100}, {0, -101}
            };
            for (String query : new String[]{"SELECT a, ts FROM t", "SELECT a, ts FROM t WHERE a % 3 <> 0"}) {
                assertBindingsMatchLegacy(query + " LIMIT $1", values);
                assertBindingsMatchLegacy(query + " LIMIT $1, $2", pairs);
            }
            final String sql = "SELECT a, ts FROM t WHERE a % 3 <> 0 LIMIT $1, $2";
            bindVariableService.clear();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                bindVariableService.setLong(0, -5);
                bindVariableService.setLong(1, 2);
                try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                    Assert.fail("expected the bounds to be rejected");
                } catch (SqlException e) {
                    Assert.assertEquals(sql.indexOf("$1"), e.getPosition());
                    TestUtils.assertContains(e.getFlyweightMessage(), "LIMIT <negative>, <positive> is not allowed");
                }
                bindVariableService.setLong(0, -2);
                bindVariableService.setLong(1, 0);
                assertFactory("a\tts\n98\t2024-01-05T01:00:00.000000Z\n100\t2024-01-05T03:00:00.000000Z\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLimitCancellation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 30_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 128L * 1024);
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory tail = select("SELECT a FROM t WHERE a % 3 <> 0 LIMIT -5_000");
                    RecordCursorFactory skip = select("SELECT a FROM t LIMIT -3")
            ) {
                try (RecordCursor cursor = tail.getCursor(sqlExecutionContext)) {
                    breaker.cancel();
                    cursor.hasNext();
                    Assert.fail("expected cancellation while keeping the tail");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                }
                breaker.reset();
                try (RecordCursor cursor = skip.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    breaker.cancel();
                    cursor.toTop();
                    cursor.hasNext();
                    Assert.fail("expected cancellation after rewinding");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                }
                breaker.reset();
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                final StringSink expected = new StringSink();
                printSql("SELECT a FROM t WHERE a % 3 <> 0 LIMIT -5_000", expected);
                assertFactory(expected, tail);
                assertFactory("a\n9998\n9999\n10000\n", skip);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testLimitEmptyAndSingleRowTables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u (a INT)");
            for (String query : new String[]{"SELECT a FROM t", "SELECT a FROM t WHERE a > 0", "SELECT a FROM u", "SELECT a FROM u WHERE a > 0"}) {
                for (String limit : new String[]{"3", "-3", "0", "2, 5", "-5, -2", "5, -2", "-5, 0", "0, -1"}) {
                    assertBatch(query + " LIMIT " + limit, "a\n", null);
                }
            }
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 7)");
            execute("INSERT INTO u VALUES (7)");
            for (String query : new String[]{"SELECT a FROM t", "SELECT a FROM t WHERE a > 0", "SELECT a FROM u", "SELECT a FROM u WHERE a > 0"}) {
                for (String limit : new String[]{"1", "-1", "5", "-5", "0, 1", "-1, 0", "-5, 0", "0, 5"}) {
                    assertBatch(query + " LIMIT " + limit, "a\n7\n", null);
                }
                for (String limit : new String[]{"0", "1, 2", "-1, -1", "-5, -1", "0, -1", "1, -1"}) {
                    assertBatch(query + " LIMIT " + limit, "a\n", null);
                }
            }
        });
    }

    @Test
    public void testLimitEmptyRangeOverBackwardScan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab AS (SELECT x l, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            for (String limit : new String[]{"0", "8, 8", "-8, -8", "11, 12", "-11, -15", "5, 8", "-8, -5"}) {
                assertBatchMatchesLegacy("SELECT l FROM tab ORDER BY ts DESC LIMIT " + limit);
                assertBatchMatchesLegacy("SELECT l, ts FROM tab ORDER BY ts DESC LIMIT " + limit);
            }
        });
    }

    @Test
    public void testLimitFailsOnlyWhereSerialExecutionFails() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 30_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory head = select("SELECT a FROM t WHERE test_fault() LIMIT 3");
                    RecordCursorFactory empty = select("SELECT a FROM t WHERE test_fault() LIMIT 2, 2");
                    RecordCursorFactory tail = select("SELECT a FROM t WHERE test_fault() LIMIT -2")
            ) {
                TestFaultFunctionFactory.armToFailAfter(BATCH_ROW_COUNT);
                assertFactory("a\n1\n2\n3\n", head);
                TestFaultFunctionFactory.armToFailAfter(0);
                assertFactory("a\n", empty);
                Assert.assertEquals(0, TestFaultFunctionFactory.faultsTriggered());
                TestFaultFunctionFactory.disarm();
                TestFaultFunctionFactory.armToFailAfter(2);
                assertFactoryFails(head, "test_fault: injected failure");
                TestFaultFunctionFactory.armToFailAfter(9_999);
                assertFactoryFails(tail, "test_fault: injected failure");
                Assert.assertEquals(1, TestFaultFunctionFactory.faultsTriggered());
                assertFactory("a\n1\n2\n3\n", head);
                assertFactory("a\n9999\n10000\n", tail);
            } finally {
                TestFaultFunctionFactory.disarm();
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLimitFormsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, x % 5 = 0 b, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE tops AS (SELECT x::int a, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(60)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE tops ADD COLUMN v VARCHAR");
            execute("ALTER TABLE tops ADD COLUMN d DOUBLE");
            execute("ALTER TABLE tops ADD COLUMN arr DOUBLE[]");
            execute("INSERT INTO tops SELECT (60 + x)::int, timestamp_sequence('2024-01-03T12', 3_600_000_000), 'v' || x, x / 2.0, ARRAY[x::double] FROM long_sequence(60)");
            final String[] limits = {
                    "0", "1", "5", "999", "1_000", "1_001", "3_000_000_000", "-1", "-5", "-999", "-1_000", "-1_001",
                    "-3_000_000_000", "9_223_372_036_854_775_807", "-9_223_372_036_854_775_807", "2, 5", "5, 2", "0, 5",
                    "5, 0", "5, 5", "0, 0", ",5", "5,", "-5, -2", "-2, -5", "-5, 0", "0, -5", "-5, -5", "5, -2", "2, -5",
                    "998, -1", "999, -1", "1_000, -1", "0, -1_000", "0, -1_001", "3, -3_000_000_000", "-1_001, -2",
                    "-3_000_000_000, -2", "-2, -3_000_000_000", "2_147_483_648, 2_147_483_650",
                    "-2_147_483_650, -2_147_483_648", "NULL::long", "-(2 * 3)", "1 + 2, 10 - 1"
            };
            final String[] queries = {
                    "SELECT * FROM t",
                    "SELECT a * 2 AS c, ts FROM t",
                    "SELECT a, ts FROM t WHERE a % 7 <> 3",
                    "SELECT * FROM (SELECT a, ts FROM t LIMIT 2, -2)",
                    "SELECT * FROM (SELECT a, b, ts FROM t WHERE a % 7 <> 3 LIMIT -600) WHERE b",
                    "WITH c AS (SELECT a + 1 AS c, ts FROM t WHERE a > 10) SELECT * FROM c",
                    "SELECT * FROM tops",
                    "SELECT * FROM tops WHERE a % 2 = 0"
            };
            for (String query : queries) {
                for (String limit : limits) {
                    assertBatchMatchesLegacy(query + " LIMIT " + limit, "ts");
                }
            }
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            assertException("SELECT a FROM t LIMIT -5, 2", 22, "LIMIT <negative>, <positive> is not allowed");
        });
    }

    @Test
    public void testLimitFreesItsFunctions() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            final String three = "alloc_ts('1970-01-01T00:00:00.000003Z'::timestamp)::long";
            assertBatch("SELECT a FROM t LIMIT -" + three, "a\n98\n99\n100\n", null);
            assertBatch("SELECT a FROM t WHERE a > 1 LIMIT 1, " + three, "a\n3\n4\n", null);
            assertBatch("SELECT a, row_number() OVER () rn FROM (SELECT a FROM t LIMIT -" + three + ")", "a\trn\n98\t1\n99\t2\n100\t3\n", null);
            assertBatch("SELECT DISTINCT a, count() n FROM (SELECT a, ts FROM t LIMIT " + three + ") ORDER BY a", "a\tn\n1\t1\n2\t1\n3\t1\n", null);
            assertBatchMatchesLegacy("SELECT * FROM (SELECT a, ts FROM t LIMIT " + three + ") LATEST ON ts PARTITION BY a", null);
        });
    }

    @Test
    public void testLimitIntervalScanMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 30_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            for (String query : new String[]{
                    "SELECT a, ts FROM t WHERE ts > '2024-01-02T03'",
                    "SELECT a, ts FROM t WHERE ts IN '2024-01-02' AND a % 2 = 0",
                    "SELECT a, ts FROM t WHERE ts IN '2025'"
            }) {
                for (String limit : new String[]{"0", "5", "100, 200", "-5", "-3_000", "2, -2", "-100, -50", "0, -5"}) {
                    assertBatchMatchesLegacy(query + " LIMIT " + limit, "ts");
                }
            }
        });
    }

    @Test
    public void testLimitOverBackwardScanSkipsPartitions() throws Exception {
        assertMemoryLeak(() -> {
            // ten partitions of ten rows, which a backward scan reads from partition 9
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 360_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String[][] cases = {
                    {"SELECT * FROM t ORDER BY ts DESC LIMIT 20, 30", "[7]"},
                    {"SELECT * FROM t ORDER BY ts DESC LIMIT 25, 35", "[7,6]"},
                    {"SELECT * FROM t ORDER BY ts DESC LIMIT -10", "[0]"},
                    {"SELECT * FROM t ORDER BY ts DESC LIMIT -15, -5", "[1,0]"},
                    {"SELECT a FROM t ORDER BY ts DESC LIMIT 95, 200", "[0]"},
                    {"SELECT * FROM t ORDER BY ts DESC LIMIT 8, 8", "[]"}
            };
            final IntList opened = new IntList();
            // explicit reads open the column files of the partitions they read, and no partition of the reader
            final IntList read = new IntList();
            ff = partitionReads("/t~", "/2024-01-01T", 0, read);
            for (int pass = 0; pass < 2; pass++) {
                if (pass == 1) {
                    // a Parquet frame is one row group, which the skip lands inside
                    execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T09'");
                    assertParquetPartitions("t", 9);
                }
                for (String[] c : cases) {
                    engine.releaseAllReaders();
                    opened.clear();
                    read.clear();
                    engine.setReaderListener((tableToken, partitionIndex) -> opened.add(partitionIndex));
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(c[0])) {
                        count(factory, sqlExecutionContext);
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                        engine.setReaderListener(null);
                    }
                    Assert.assertEquals(c[0], c[1], (isExplicitRead() ? read : opened).toString());
                    assertBatchMatchesLegacy(c[0]);
                }
            }
        });
    }

    @Test
    public void testLimitParquetPartitionsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(5_000, "HOUR");
            final String[] queries = {
                    "SELECT * FROM all_types LIMIT 150, 160",
                    "SELECT * FROM all_types LIMIT 1_000, 1_005",
                    "SELECT * FROM all_types LIMIT -3",
                    "SELECT * FROM all_types LIMIT -1_500, -1_490",
                    "SELECT * FROM all_types WHERE a_int > -500 LIMIT -3_000",
                    "SELECT * FROM all_types WHERE a_int > -500 LIMIT 100, -2_100",
                    "SELECT * FROM all_types WHERE a_int > -500 LIMIT -2_500, -100",
                    "SELECT * FROM all_types WHERE a_int > -500 LIMIT 1_000, 1_010"
            };
            for (String query : queries) {
                assertBatchMatchesLegacy(query, "ts");
            }
            execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T09'");
            assertParquetPartitions("all_types", 9);
            for (String query : queries) {
                assertBatchMatchesLegacy(query, "ts");
            }
        });
    }

    @Test
    public void testLimitPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT a FROM t WHERE a > 0 LIMIT 3", """
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Limit        |       |       1 |
                            |* 1 | └─Table Scan | t     |       1 |
                            ---------------------------------------

                              0 - limit: 3
                              1 - filter: a > 0
                            """);
            bindVariableService.clear();
            assertExplain("SELECT * FROM (SELECT a + 1 AS b, ts FROM t LIMIT -5, $1) LIMIT 2", """
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Limit            |       |       1 |
                            |  1 | └─Limit          |       |       1 |
                            |  2 |   └─Projection   |       |       1 |
                            |  3 |     └─Table Scan | t     |       1 |
                            -------------------------------------------

                              0 - limit: 2
                              1 - limit: -5, $1
                              2 - columns: [a + 1 AS b, ts]

                            Note
                              - output ordered by ts
                            """);
        });
    }

    @Test
    public void testLimitReadsOnlyTheRowsItNeeds() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 30_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            bindVariableService.clear();
            bindVariableService.setLong(0, Numbers.LONG_NULL);
            assertRowsEvaluated("SELECT a FROM t WHERE test_latched_counter() LIMIT 5", "a\n1\n2\n3\n4\n5\n", 5);
            assertRowsEvaluated("SELECT test_latched_counter() c, a FROM t LIMIT -3", "c\ta\ntrue\t9998\ntrue\t9999\ntrue\t10000\n", 3);
            assertRowsEvaluated("SELECT test_latched_counter() c, a FROM t LIMIT 9_000, 9_002", "c\ta\ntrue\t9001\ntrue\t9002\n", 2);
            assertRowsEvaluated("SELECT test_latched_counter() c, a FROM t WHERE ts > '2024-01-02' LIMIT -2", "c\ta\ntrue\t9999\ntrue\t10000\n", 2);
            assertRowsEvaluated("SELECT test_latched_counter() c, a FROM t LIMIT 20_000, 20_005", "c\ta\n", 0);
            assertRowsEvaluated("SELECT a FROM t WHERE test_latched_counter() LIMIT 0", "a\n", 0);
            assertRowsEvaluated("SELECT a FROM t WHERE test_latched_counter() LIMIT 7, 7", "a\n", 0);
            assertRowsEvaluated("SELECT a FROM t WHERE test_latched_counter() LIMIT 5, $1", "a\n", 0);
            assertRowsEvaluated("SELECT * FROM (SELECT a FROM t WHERE test_latched_counter() LIMIT 5, -5) LIMIT 0", "a\n", 0);
        });
    }

    @Test
    public void testLimitServesInsertAsSelect() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(10)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            execute("INSERT INTO u SELECT a, ts FROM t WHERE a % 2 = 0 LIMIT -3");
            execute("CREATE TABLE w AS (SELECT a, ts FROM t LIMIT 2, 4) TIMESTAMP(ts) PARTITION BY DAY");
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            assertQuery("SELECT * FROM u UNION ALL SELECT * FROM w")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            a\tts
                            6\t2024-01-01T05:00:00.000000Z
                            8\t2024-01-01T07:00:00.000000Z
                            10\t2024-01-01T09:00:00.000000Z
                            3\t2024-01-01T02:00:00.000000Z
                            4\t2024-01-01T03:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testLimitZeroReadsNoInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp (k INT, g INT)");
            execute("INSERT INTO lp VALUES (1, 1), (2, 2)");
            execute("CREATE TABLE lb (k INT, w INT)");
            execute("INSERT INTO lb VALUES (1, 10), (2, 20)");
            // every row fails these conditions, so the query fails wherever its input runs
            final String lpPoison = "(g * 100_000)::DECIMAL(4,0) > 0::DECIMAL(4,0)";
            final String lbPoison = "(lb.w * 100_000)::DECIMAL(4,0) > 0::DECIMAL(4,0)";
            assertBatchMatchesLegacy("SELECT k FROM lp WHERE " + lpPoison + " ORDER BY k LIMIT 0");
            assertBatchMatchesLegacy("SELECT count() c FROM (SELECT k FROM lp WHERE " + lpPoison + " ORDER BY k LIMIT 0)");
            assertBatchMatchesLegacy("SELECT lp.g, count() c, sum(lb.w) w FROM lp LEFT JOIN lb ON lp.k = lb.k AND " + lbPoison + " GROUP BY lp.g LIMIT 0");
            assertBatchMatchesLegacy("SELECT lp.k, l.w FROM lp JOIN (SELECT k, w FROM lb WHERE " + lbPoison + " ORDER BY w LIMIT 0) l ON lp.k = l.k");
            assertBatchMatchesLegacy("SELECT lp.k, l.w FROM (SELECT k, w FROM lb WHERE " + lbPoison + " ORDER BY w LIMIT 0) l JOIN lp ON lp.k = l.k");

            assertRowsEvaluated("SELECT k FROM lp WHERE test_latched_counter() ORDER BY k LIMIT 0", "k\n", 0);
            assertRowsEvaluated("SELECT k FROM lp WHERE test_latched_counter() ORDER BY k LIMIT -2, -2", "k\n", 0);
            assertRowsEvaluated("SELECT g, count() c FROM lp WHERE test_latched_counter() GROUP BY g LIMIT 0", "g\tc\n", 0);
            assertRowsEvaluated("SELECT lp.k, lb.w FROM (SELECT * FROM lp WHERE test_latched_counter()) lp JOIN lb ON lp.k = lb.k LIMIT 0", "k\tw\n", 0);
            assertRowsEvaluated("SELECT lp.k, lb.w FROM (SELECT * FROM lp WHERE test_latched_counter()) lp JOIN lb ON lp.k = lb.k ORDER BY lb.w LIMIT 0", "k\tw\n", 0);

            // a LIMIT bound to zero reads nothing, bound to a row it reads the input and fails
            bindVariableService.clear();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (
                    RecordCursorFactory sorted = select("SELECT k FROM lp WHERE " + lpPoison + " ORDER BY k LIMIT $1");
                    RecordCursorFactory joined = select("SELECT lp.g, count() c, sum(lb.w) w FROM lp LEFT JOIN lb ON lp.k = lb.k AND " + lbPoison + " GROUP BY lp.g LIMIT $1")
            ) {
                for (int i = 0; i < 2; i++) {
                    bindVariableService.setLong(0, 0);
                    assertFactory("k\n", sorted);
                    assertFactory("g\tc\tw\n", joined);
                    bindVariableService.setLong(0, 1);
                    TestUtils.assertContains(assertCastFails(sorted, sqlExecutionContext), "inconvertible value: 100000 [INT -> DECIMAL(4,0)]");
                    TestUtils.assertContains(assertCastFails(joined, sqlExecutionContext), "inconvertible value: 1000000 [INT -> DECIMAL(4,0)]");
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testLimitsOverParquetAndCompositePartitionsMatchLegacy() throws Exception {
        // the query fuzzer's shapes: a LIMIT that ends in a parquet day stops the gather while a driver may still be
        // finishing the morsel of the last batch, whose rows the outer LIMIT, a DISTINCT and calculateSize() read
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (sym SYMBOL, k INT, c4 LONG, c5 DOUBLE, c8 TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // 48 rows a day over 2024-01-01 to 2024-01-04; c8 is NULL on the second day
            execute("""
                    INSERT INTO t SELECT 's' || (x % 6), (x % 16)::INT, x * 7, CASE WHEN x % 5 = 0 THEN NULL ELSE x / 4.0 END,
                        CASE WHEN x BETWEEN 49 AND 96 OR x % 16 = 0 THEN NULL ELSE (x * 60_000_000L)::TIMESTAMP END,
                        timestamp_sequence('2024-01-01', 1_800_000_000L)
                    FROM long_sequence(150)""");
            drainWalQueue();
            // three rows between the rows of the second day leave it a composite partition
            execute("""
                    INSERT INTO t SELECT 'b' || x, x::INT, -x, x / 2.0, NULL, timestamp_sequence('2024-01-02T00:15', 1_800_000_000L)
                    FROM long_sequence(3)""");
            drainWalQueue();
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-03'");
            drainWalQueue();
            assertQuery("SELECT name, isParquet, deadRows > 0 composite FROM table_partitions('t')")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            name\tisParquet\tcomposite
                            2024-01-01\ttrue\tfalse
                            2024-01-02\tfalse\ttrue
                            2024-01-03\ttrue\tfalse
                            2024-01-04\tfalse\tfalse
                            """);
            final TestWorkerPool pool = new TestWorkerPool("limit-shapes", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 4)
            ) {
                assertExecutionsMatchLegacy(compiler, context, "SELECT t0.* FROM (SELECT * FROM t WHERE c5 IS NOT NULL LIMIT 96) t0 LIMIT 27", true, 100);
                assertExecutionsMatchLegacy(compiler, context, """
                        WITH cte0 AS (SELECT * FROM t WHERE c8 IS NOT NULL LIMIT 51)
                        SELECT DISTINCT '2024-01-01T00:00:00.000000Z'::TIMESTAMP, c4 FROM cte0""", false, 100);
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testLocatorRetentionCompactsSparseStorage() throws Exception {
        assertMemoryLeak(() -> {
            // one row of each batch of the scan passes the filter, with a payload the drivers compute into a buffer
            // sized for a whole batch, as the sort key is a value of the same projection: holding every such buffer
            // takes about fifty times what the rows hold; a buffer takes what its rows hold, so the sort keeps it
            execute("CREATE TABLE t AS (SELECT x id FROM long_sequence(4_000_000))");
            final String sql = "SELECT -id k, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t WHERE id % 2048 = 0 ORDER BY k";
            final StringSink expected = new StringSink();
            printSql(sql, expected);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 24L << 20);
            try {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    assertFactory(expected, factory);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                final long copied = retainedCopyBytes(sql);
                // a row's payload moves to the copy at most once, when the storage it keeps exceeds four times what it
                // reads: its VARCHAR entry and its bytes
                Assert.assertTrue(copied <= 1953L * (2 * Long.BYTES + 1024));
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testLocatorSortOverFailingAggregateReadsOnlyEmittedRows() throws Exception {
        // DECIMAL(76, 4) holds 72 integer digits: the sum of key a passes the largest value and fails when it is read
        final String big = "4" + "0".repeat(71) + ".0000m";
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ds (k SYMBOL, v DECIMAL(76, 4), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO ds VALUES ('a', " + big + ", '1970-01-01T00'), ('a', " + big + ", '1970-01-01T01'), ('a', " + big + ", '1970-01-01T02'),"
                    + " ('b', 1.5m, '1970-01-01T03'), ('c', 2.5m, '1970-01-01T04'), ('d', -1.0m, '1970-01-01T05')");
            final String groups = "SELECT k, sum(v) s FROM ds GROUP BY k";
            // the sort reads the keys of every group and the sums of the groups it emits
            assertBatch(groups + " ORDER BY k DESC LIMIT 1", "k\ts\nd\t-1.0000\n", null);
            assertBatchMatchesLegacy(groups + " ORDER BY k DESC LIMIT 1");
            assertBatchMatchesLegacy(groups + " ORDER BY k DESC LIMIT 3");
            assertBatchMatchesLegacy(groups + " ORDER BY k LIMIT 1, 3");
            assertBatchMatchesLegacy(groups + " ORDER BY k LIMIT -3");
            assertRowsBeforeErrorOnBothEngines(groups + " ORDER BY k DESC", "d\t-1.0000\nc\t2.5000\nb\t1.5000\n", "sum aggregation failed: an overflow occurred");
            assertBatchFailsLikeLegacy(groups + " ORDER BY k LIMIT 1", "sum aggregation failed: an overflow occurred");
            // a sort by the sum reads every sum
            assertBatchFailsLikeLegacy(groups + " ORDER BY s DESC LIMIT 1", "sum aggregation failed: an overflow occurred");
            // groups of several batches: the failing group of the first batch sorts between groups of the second, so
            // the sort's output gathers it from several of its input batches and keeps its error for its reader
            execute("INSERT INTO ds SELECT CASE WHEN x <= 3 THEN 'k2500x' ELSE 'k' || lpad((x - 3)::VARCHAR, 4, '0') END,"
                    + " CASE WHEN x <= 3 THEN " + big + " ELSE 1.5m END, '1970-01-02'::TIMESTAMP + x FROM long_sequence(5_003)");
            final StringSink prefix = new StringSink();
            for (int k = 5_000; k > 2_500; k--) {
                prefix.put('k').put(String.format("%04d", k)).put("\t1.5000\n");
            }
            assertRowsBeforeErrorOnBothEngines(groups + " ORDER BY k DESC", prefix.toString(), "sum aggregation failed: an overflow occurred");
            assertBatchMatchesLegacy(groups + " ORDER BY k LIMIT 1, 2_500");
            assertBatchMatchesLegacy(groups + " ORDER BY k DESC LIMIT 2_500");
            // a failing value of variable size, which the sort gathers from the pages of two batches, fails when it is
            // read; legacy reads every value of the rows of UNNEST as it sorts them, so it fails before the first row
            final String unnest = "SELECT x, u.n, u.s FROM long_sequence(3_000), UNNEST('[{\"s\":\"a\"},{\"s\":\"" + "x".repeat(5_000)
                    + "\"},{\"s\":\"c\"}]'::VARCHAR COLUMNS(s VARCHAR)) WITH ORDINALITY u(s, n) ORDER BY x DESC, u.n";
            final String tooLarge = "JSON UNNEST: value exceeds maximum size of 4096 bytes for column 's' at array index 1";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                assertRowsBeforeError(unnest, "3000\t1\ta\n", tooLarge);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertBatchFailsLikeLegacy(unnest + " LIMIT 2, 10", tooLarge);
        });
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE dp (k SYMBOL, v DECIMAL(76, 4), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO dp SELECT CASE WHEN x <= 3 THEN 'a' ELSE 'k' || lpad(x::VARCHAR, 5, '0') END,"
                    + " CASE WHEN x <= 3 THEN " + big + " ELSE 1.5m END, (x * 10_000_000L)::TIMESTAMP FROM long_sequence(20_000)", context);
            final String groups = "SELECT k, sum(v) s, count() c FROM dp GROUP BY k";
            for (String order : new String[]{" ORDER BY k DESC LIMIT 10", " ORDER BY k LIMIT 1, 40", " ORDER BY k LIMIT -19_996", " ORDER BY c, k DESC LIMIT 7"}) {
                assertParallelMatchesLegacy(compiler, context, groups + order);
            }
        });
    }

    @Test
    public void testLocatorSortsKeepWidePayloadInPlace() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // ties of k and of payload prefixes, a payload of 1 KiB, an array, two parquet hours among native ones
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT x id, (x % 7)::INT k, rpad((x % 5)::VARCHAR, 1024, 'p')::VARCHAR payload,
                            ARRAY[x::DOUBLE, (x % 3)::DOUBLE] a, timestamp_sequence('2024-01-01', 600_000) ts
                        FROM long_sequence(30_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
            engine.execute("CREATE TABLE u AS (SELECT x id, rpad(x::VARCHAR, 512, 'u')::VARCHAR w FROM long_sequence(30_000))", context);
            // inputs whose rows are not a scan's: driver projections, a hash join and an aggregate
            final String[] inputs = {
                    "SELECT id, k, payload || '' p, a FROM t",
                    "SELECT t.id, t.k, u.w p, t.a FROM t JOIN u ON (id)",
                    "SELECT k id, k, first(payload) p, count() c FROM t GROUP BY k",
                    // a build that keeps the values its input computes, which the join's output reads in place
                    "SELECT t.id, t.k, u.w p, t.a FROM t JOIN (SELECT id, w || '' w FROM u WHERE id % 3 <> 0) u ON (id)"
            };
            // the sort of the first, whose payload computes p for the rows it emits, keeps the rows of the scan by locator.
            // Over explicit reads, which keep no pages, it copies the arrays of a, which take less than 64 bytes a row of
            // their data, of every row, and no payload. The sort of the groups keeps them where the aggregate has them, and
            // those of the joins copy the values of their input
            final long arrayRowBytes = columnBytes(engine, "t", "a") / 30_000;
            for (int i = 0; i < inputs.length; i++) {
                final String sql = "SELECT * FROM (" + inputs[i] + ") ORDER BY k DESC, id";
                if (i == 0) {
                    assertRetainedCopy(compiler, context, sql, arrayRowBytes, 30_000, 30_000);
                } else {
                    assertRetainedCopy(compiler, context, sql, i != 2);
                }
            }
            // the Top K keeps the rows of the scan on its pages, or by locator over explicit reads: it copies no value of
            // payload, and reads back those of the 40 rows it emits, and copies the arrays of a of its candidates, whole
            // rows of them, each at most once
            final String topK = "SELECT * FROM t ORDER BY k DESC, id LIMIT -40";
            assertRetainedCopy(compiler, context, topK, arrayRowBytes, 40, 30_000);
            if (isExplicitRead()) {
                Assert.assertEquals(40, decodeEvidence(compiler, context, topK, printRows(compiler, context, topK, QueryEngine.LEGACY)).getMetric(PlanAnalysis.Metric.REFETCHED_ROWS));
            }
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01T01', '2024-01-01T03'", context);
            for (String input : inputs) {
                for (String order : new String[]{"k, id", "k DESC, id DESC", "k", "k DESC", "p DESC, id"}) {
                    for (String limit : new String[]{"", " LIMIT 10", " LIMIT -10", " LIMIT 3, 20", " LIMIT -20, -3", " LIMIT 4_000"}) {
                        assertParallelMatchesLegacy(compiler, context, "SELECT * FROM (" + input + ") ORDER BY " + order + limit);
                    }
                }
            }
        });
    }

    @Test
    public void testMergeDrainsPrefixBeforeEitherSourceWaits() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
            metadata.add(new TableColumnMetadata("id", ColumnType.LONG));
            final TaskWait.Sink sink = wait -> Assert.fail();
            for (boolean waitOnLeft : new boolean[]{true, false}) {
                final AtomicInteger reads = new AtomicInteger();
                final BatchSource delayed = batchSource(new long[][]{{1, 11}, {3, 33}}, () -> {
                    if (reads.incrementAndGet() == 2) {
                        Assert.assertSame(sink, TaskWait.current());
                        throw QueryPendingException.INSTANCE;
                    }
                });
                final BatchSource other = batchSource(new long[][]{{4, 44}});
                final BatchMerge merge = new BatchMerge(metadata, new ObjList<>(waitOnLeft ? delayed : other, waitOnLeft ? other : delayed), 0, true);
                try (BatchPipeline pipeline = new BatchPipeline(merge, new ObjList<>()); BatchRecord record = new BatchRecord()) {
                    BatchOpen.openInPlace(pipeline, sqlExecutionContext);
                    final TaskWait.Sink previous = TaskWait.enter(sink);
                    try {
                        BatchView batch = pipeline.next();
                        Assert.assertEquals(1, batch.getRowCount());
                        record.of(batch);
                        Assert.assertEquals(11, record.getLong(1));
                        Assert.assertEquals(1, reads.get());
                        Assert.assertThrows(QueryPendingException.class, pipeline::next);
                        final List<Long> rest = new ArrayList<>();
                        while ((batch = pipeline.next()) != null) {
                            record.of(batch);
                            for (int row = 0; row < batch.getRowCount(); row++) {
                                record.setRow(row);
                                rest.add(record.getLong(1));
                            }
                        }
                        Assert.assertEquals(List.of(33L, 44L), rest);
                    } finally {
                        TaskWait.enter(previous);
                    }
                }
            }
        });
    }

    @Test
    public void testMergeFixKernelsOpenAgainAfterAWalWait() throws Exception {
        // an aggregation of kernels whose key or argument waits for the WAL as it opens runs in row mode, and the
        // pipeline opens it again once the wait completes: the second open reuses what the first allocated, and the
        // execution frees it all, so the tracker the query returns is clean for the next one
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, (x % 3)::INT k FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            final String[] queries = {
                    "SELECT ts, count() FROM w SAMPLE BY 1d ALIGN TO CALENDAR WITH OFFSET " + waits + "'00:10' END",
                    "SELECT ts, k, count(), sum(v) s, max(v) m FROM w SAMPLE BY 1d ALIGN TO CALENDAR WITH OFFSET " + waits + "'00:10' END ORDER BY ts, k",
                    "SELECT k, sum(v + " + waits + "1 END) s, min(v) m FROM w ORDER BY k",
                    "SELECT wait_wal_table('waiting') ready, k, max(rpad(v::VARCHAR, 256, 'p')) m FROM w GROUP BY ready, k ORDER BY k"
            };
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 8 * 1024 * 1024);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String sql : queries) {
                    Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
                    final StringSink expected = new StringSink();
                    printSql(sql, expected);
                    // a transaction that the WAL has not applied yet makes the open wait
                    execute("INSERT INTO waiting VALUES (1)");
                    final StringSink actual = new StringSink();
                    Assert.assertEquals(sql, 1, pollWalWaits(compiler, sqlExecutionContext, sql, actual));
                    TestUtils.assertEquals(sql, expected, actual);
                    Assert.assertNull(sqlExecutionContext.getMemoryTracker());
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testMergeFixOrderFamiliesReadTheTableOrderUnderAnIndexedFilter() throws Exception {
        // legacy lets an aggregate without keys whose values follow the order of their input, string_agg(),
        // string_distinct_agg() and the ties of mode(), read several keys of an index key by key within each page frame,
        // an order the statement leaves open, see FunctionFactory.OrderDependence.INPUT_ORDER, and legacy's result then
        // depends on whether the column has an index; array_agg() reads the table order, which legacy keeps then. The
        // batch engine reads the table order for each, serially and in parallel: legacy's result over the same rows
        // without the index, by hand where the order shows
        final String rows = """
                ('b', 1, '2024-01-01T00:00'), ('a', 2, '2024-01-01T01:00'), ('c', 3, '2024-01-01T02:00'), ('a', 4, '2024-01-01T03:00'),
                ('c', 5, '2024-01-02T00:00'), ('b', 6, '2024-01-02T01:00')""";
        final String[][] queries = {
                {"SELECT string_distinct_agg(s, ',') d, string_agg(s, ',') a FROM %s WHERE s != 'z'", "d\ta\nb,a,c\tb,a,c,a,c,b\n"},
                {"SELECT mode(s) m FROM %s WHERE s != 'z'", null},
                {"SELECT array_agg(v::DOUBLE) a FROM %s WHERE s != 'z'", "a\n[1.0,2.0,3.0,4.0,5.0,6.0]\n"}
        };
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ti (s SYMBOL INDEX, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("CREATE TABLE tp (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO ti VALUES " + rows);
            execute("INSERT INTO tp VALUES " + rows);
            final StringSink plan = new StringSink();
            printSql("EXPLAIN " + queries[0][0].formatted("ti"), plan);
            TestUtils.assertContains(plan, "Cursor-order scan");
            for (String[] query : queries) {
                final StringSink expected = new StringSink();
                printSql(query[0].formatted("tp"), expected);
                if (query[1] != null) {
                    TestUtils.assertEquals(query[1], expected);
                }
                assertBatch(query[0].formatted("ti"), expected.toString(), null);
            }
            execute("DROP TABLE ti");
            execute("DROP TABLE tp");
        });
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE ti (s SYMBOL INDEX, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("CREATE TABLE tp (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO ti VALUES " + rows, context);
            engine.execute("INSERT INTO tp VALUES " + rows, context);
            context.setParallelGroupByEnabled(false);
            final ObjList<String> expected = new ObjList<>();
            try {
                for (String[] query : queries) {
                    expected.add(printRows(compiler, context, query[0].formatted("tp"), QueryEngine.LEGACY));
                }
            } finally {
                context.setParallelGroupByEnabled(true);
            }
            for (int i = 0; i < queries.length; i++) {
                for (int j = 0; j < 2; j++) {
                    TestUtils.assertEquals(queries[i][0], expected.getQuick(i), printRows(compiler, context, queries[i][0].formatted("ti"), QueryEngine.BATCH));
                }
            }
        });
    }

    @Test
    public void testMergeFixOrderModeTiesFollowLegacysSerialPlan() throws Exception {
        // mode() of a value other than a BOOLEAN takes the first value of the highest count in the slot order of a map
        // that the values build in input order; legacy's parallel plan merges the maps of its workers, the larger taking
        // the smaller, see ModeLongGroupByFunction.merge(), so its ties follow how the workers split the rows, and the
        // fuzzer found legacy's parallel tie 14912 where its serial plan and the batch engine take -21062. The batch
        // engine keeps the place of the first row of each value, so states that merge in any order break a tie as
        // legacy's serial plan does, keyless and keyed, serially and on any number of drivers, over 100 values of every
        // type mode() reads that each appear four times
        final String table = """
                CREATE TABLE t AS (
                    SELECT (x % 3)::INT k, ((x * 7_919) % 100 - 50)::SHORT s, ((x * 7_919) % 100 - 50) * 1.5 d,
                        'v' || ((x * 7_919) % 100) vc, ('s' || (x % 100))::SYMBOL sym, timestamp_sequence('2024-01-01', 3_600_000_000) ts
                    FROM long_sequence(400)
                ) TIMESTAMP(ts) PARTITION BY DAY""";
        final String[] queries = {
                "SELECT mode(s) ms, mode(d) md, mode(vc) mv, mode(sym) my, count() c FROM t",
                "SELECT k, mode(s) ms, mode(d) md, mode(vc) mv, mode(sym) my, count() c FROM t ORDER BY k"
        };
        assertMemoryLeak(() -> {
            execute(table);
            sqlExecutionContext.setParallelGroupByEnabled(false);
            final ObjList<String> expected = new ObjList<>();
            try {
                for (String sql : queries) {
                    final StringSink rows = new StringSink();
                    printSql(sql, rows);
                    expected.add(rows.toString());
                }
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(true);
            }
            // every value ties at four rows, so the result is the tie legacy's serial plan breaks
            final StringSink ties = new StringSink();
            printSql("SELECT count() c FROM (SELECT s, count() n FROM t GROUP BY s) WHERE n = 4", ties);
            TestUtils.assertEquals("c\n100\n", ties);
            for (int i = 0; i < queries.length; i++) {
                assertBatch(queries[i], expected.getQuick(i), null);
            }
            execute("DROP TABLE t");
        });
        for (int workers : new int[]{2, 4, 7}) {
            runParallel(workers, (engine, compiler, context) -> {
                engine.execute(table, context);
                for (String sql : queries) {
                    TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Partial Group By");
                    assertAggregateOrderedMatchesSerialLegacy(compiler, context, sql);
                }
                engine.execute("DROP TABLE t", context);
            });
        }
    }

    @Test
    public void testMergeFixWideArgumentFailsInALaterSliceAndRunsAgain() throws Exception {
        // under a limit, a wide argument that fails at a row of a slice past the first of its batch fails the aggregation
        // with legacy's error, and the same factory then runs again from the first slice of its first batch
        assertMemoryLeak(() -> {
            execute(MERGE_FIX_WIDE_TABLE);
            // id 5_000 is row 1_400 of the first batch of the second partition, and id 7_000 row 1_352 of its second; a CHAR
            // that is no digit fails its cast to INT
            final String sql = "SELECT k, count() c, max(rpad((CASE WHEN id = $1 THEN 'x' ELSE '1' END::INT + id::INT)::VARCHAR, 1024, 'p')) m "
                    + "FROM t GROUP BY k ORDER BY k";
            final String[] outcomes = new String[2];
            for (int e = 0; e < 2; e++) {
                bindVariableService.clear();
                bindVariableService.setLong(0, 5_000);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(e == 0 ? QueryEngine.LEGACY : QueryEngine.BATCH);
                final StringSink outcome = new StringSink();
                try (RecordCursorFactory factory = select(sql)) {
                    for (long failingId : new long[]{5_000, -1, 7_000, -1}) {
                        bindVariableService.setLong(0, failingId);
                        outcome.put(mergeFixOutcome(factory, MEMORY_FLOOR_MIN_LIMIT)).put('\n');
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                outcomes[e] = outcome.toString();
            }
            TestUtils.assertContains(outcomes[0], "inconvertible value");
            TestUtils.assertContains(outcomes[0], "\t1091\t");
            TestUtils.assertEquals(outcomes[0], outcomes[1]);
        });
    }

    @Test
    public void testMergeFixWideArgumentGathersTheEntriesOfASlice() throws Exception {
        // an argument of computed text gathers an entry of 16 bytes for each row the kernels update at a time: under a
        // limit for the rows of a slice, a few dozen rows of 2 KiB values, and without one for every row of a batch
        assertMemoryLeak(() -> {
            execute(MERGE_FIX_WIDE_TABLE);
            final String sql = "SELECT k, max(rpad(id::VARCHAR, 1024, 'p')) m FROM t";
            final long[] heldApart = new long[2];
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final boolean isParallel = sqlExecutionContext.isParallelGroupByEnabled();
            sqlExecutionContext.setParallelGroupByEnabled(false);
            try (RecordCursorFactory factory = select(sql)) {
                final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
                for (int i = 0; i < 2; i++) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, i == 0 ? 0 : MEMORY_FLOOR_MIN_LIMIT);
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        heldApart[i] = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION) - before;
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                    assertIdleGroupMemory(sql, before);
                }
            } finally {
                sqlExecutionContext.setParallelGroupByEnabled(isParallel);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // the entries of a batch less those of 128 rows, more than any slice takes at 2 KiB a row under the limit
            Assert.assertTrue(heldApart[0] + " vs " + heldApart[1], heldApart[0] - heldApart[1] >= (BatchRuntime.BATCH_ROW_COUNT - 128) * 16L);
        });
    }

    @Test
    public void testMergeFixWideArgumentResumesTheSliceAWaitInterrupted() throws Exception {
        // under a limit, an argument that waits pauses the slice of its batch before any group of the slice updates, and
        // the aggregate resumes that slice: every row updates its groups once
        assertMemoryLeak(() -> {
            execute(MERGE_FIX_WIDE_TABLE);
            // count(id) makes id, a LONG, the first input column, whose value the latched counter reads as the row's
            final String sql = "SELECT k, count(id) c, max(CASE WHEN test_latched_counter() THEN rpad(id::VARCHAR, 1024, 'p') END) m FROM t ORDER BY k";
            Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, MEMORY_FLOOR_MIN_LIMIT);
            try {
                assertPendingMatchesLegacy(sql, 97);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testMergeFixWideArgumentRunsAgainAfterAClosedWait() throws Exception {
        // under a limit, an execution that closes while an argument waits in a slice past the first of its batch leaves
        // no slice to resume: the same factory then runs from the first slice of its first batch
        assertMemoryLeak(() -> {
            execute(MERGE_FIX_WIDE_TABLE);
            // count(id) makes id, a LONG, the first input column, whose value the latched counter reads as the row's
            final String sql = "SELECT k, count(id) c, max(CASE WHEN test_latched_counter() THEN rpad(id::VARCHAR, 1024, 'p') END) m FROM t ORDER BY k";
            TestLatchedCounterFunctionFactory.reset(null);
            final StringSink expected = new StringSink();
            printSql(sql, expected);
            final AtomicBoolean isWaiting = new AtomicBoolean(true);
            final ConcurrentLinkedQueue<Runnable> wakes = new ConcurrentLinkedQueue<>();
            // the function takes the callback as it compiles
            TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record rec, int count) {
                    // id 1_000 is in a slice past the first of the first batch
                    if (rec.getLong(0) == 1_000 && TaskWait.current() != null && isWaiting.compareAndSet(true, false)) {
                        throw deferredWait(wakes);
                    }
                    return true;
                }
            });
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, MEMORY_FLOOR_MIN_LIMIT);
            final TaskWait.Sink previous = TaskWait.enter(wait -> {
            });
            try (RecordCursorFactory factory = select(sql)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                    // explicit reads may wait for their files before the argument does
                    ResultBatch.Status status;
                    do {
                        status = result.poll();
                        Assert.assertEquals(ResultBatch.Status.PENDING, status);
                    } while (isWaiting.get());
                }
                // the run that follows blocks for what it reads
                TaskWait.enter(previous);
                final StringSink actual = new StringSink();
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    CursorPrinter.println(factory.getMetadata(), actual);
                    while (cursor.hasNext()) {
                        CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                    }
                }
                TestUtils.assertEquals(expected, actual);
            } finally {
                TaskWait.enter(previous);
                TestLatchedCounterFunctionFactory.reset(null);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMergeFixWideArgumentsComputeInSlicesOfTheirShare() throws Exception {
        // an aggregate computes text and arrays of up to 1 KiB a row for as many rows of a batch at a time as fit the
        // share of a batch of the query's memory limit, on one worker and on four. A computed-key parallel aggregate
        // holds a partial map per driver, including when its argument comes from an ordinary stored column.
        final CustomisableRunnable shapes = (engine, compiler, context) -> {
            engine.execute(MERGE_FIX_WIDE_TABLE, context);
            for (String sql : MERGE_FIX_WIDE_SHAPES) {
                if (sql.equals(MERGE_FIX_COMPUTED_GROUPS) && context.getSharedQueryWorkerCount() > 1) {
                    // The parallel plan keeps up to 300 string maxima per driver, and each driver that may read the groups
                    // opens a map of 27 KiB to merge them into. It fits in 1,472 KiB with bounded arguments and merge
                    // scratch sized to its shards. Four whole argument batches alone need 4 MiB.
                    // So does the plan of the drivers that claim the batches of a LIMIT, which admits every row here.
                    // The drivers share the dictionary of a computed SYMBOL key, so its groups are partial as well.
                    final String symbols = "SELECT (id % 300)::SYMBOL g, max(rpad(id::VARCHAR, 256, 'p')) m FROM t GROUP BY g ORDER BY g";
                    final String limited = "SELECT id % 300 g, max(rpad(id::VARCHAR, 256, 'p')) m FROM (SELECT id FROM t LIMIT "
                            + MEMORY_FLOOR_ROWS + ") GROUP BY g ORDER BY g";
                    for (String parallel : new String[]{sql, symbols, limited}) {
                        TestUtils.assertContains(explainBatch(compiler, context, parallel), "Partial Group By");
                        assertMemoryFloorAt(compiler, context, parallel, 1472L << 10);
                    }
                } else {
                    assertMemoryFloor(compiler, context, sql);
                }
            }
            // the partial states of a keyed aggregate, and those of one with a stream key, whose groups the drivers deliver
            // in the order of their first rows: they emit the rows of each slice that created groups at their places in
            // the batch
            final String[][] groups = {
                    {"SELECT g, first(id) f, max(rpad(id::VARCHAR, 256, 'p')) m FROM t GROUP BY g", "merges partial groups"},
                    {"SELECT timestamp_floor('1d', ts) d, g, first(id) f, count(rpad(id::VARCHAR, 256, 'p')) c FROM t GROUP BY d, g",
                            "Stream Group By"}
            };
            for (String[] group : groups) {
                final String sql = group[0];
                if (context.getSharedQueryWorkerCount() > 1) {
                    TestUtils.assertContains(explainBatch(compiler, context, sql), group[1]);
                }
                final String legacyRows = sortedRows(printRows(compiler, context, sql, QueryEngine.LEGACY));
                // the partial state of each driver holds the values of the 300 groups, and its slices take a few dozen rows
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 4 * MEMORY_FLOOR_MIN_LIMIT);
                try {
                    TestUtils.assertEquals(sql, legacyRows, sortedRows(printRows(compiler, context, sql, QueryEngine.BATCH)));
                } finally {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                }
            }
            engine.execute("DROP TABLE t", context);
        };
        assertMemoryLeak(() -> {
            execute(MERGE_FIX_WIDE_TABLE);
            for (String sql : MERGE_FIX_WIDE_SHAPES) {
                Assert.assertEquals(sql, 0, aggregateKernelLegacyCalls(sql));
            }
            execute("DROP TABLE t");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                shapes.run(engine, compiler, sqlExecutionContext);
            }
        });
        runParallel(4, shapes);
    }

    @Test
    public void testMergeOfDescendingSources() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
            metadata.add(new TableColumnMetadata("id", ColumnType.LONG));
            final long[][] first = {{9, 100, 7, 101, 7, 102, 3, 103}, {2, 104, 1, 105}};
            final long[][] second = {{8, 200, 7, 201}, {5, 202}};
            try (BatchMerge merge = new BatchMerge(metadata, new ObjList<>(batchSource(first), batchSource(second)), 0, false)) {
                for (int pass = 0; pass < 2; pass++) {
                    BatchOpen.openInPlace(merge, sqlExecutionContext);
                    final StringSink sink = new StringSink();
                    final BatchRecord record = new BatchRecord();
                    BatchView batch;
                    while ((batch = merge.next()) != null) {
                        record.of(batch);
                        for (int row = 0, n = batch.getRowCount(); row < n; row++) {
                            record.setRow(row);
                            sink.put(record.getTimestamp(0)).put(':').put(record.getLong(1)).put(' ');
                        }
                    }
                    TestUtils.assertEquals("9:100 8:200 7:101 7:102 7:201 5:202 3:103 2:104 1:105 ", sink);
                    CairoException.rethrowCleanupFailure(merge.release(null));
                }
            }
        });
    }

    @Test
    public void testMergeOfManySourcesResumesWithoutPartialOutput() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
            metadata.add(new TableColumnMetadata("id", ColumnType.LONG));
            final TaskWait.Sink sink = wait -> Assert.fail();
            final AtomicInteger reads = new AtomicInteger();
            // the middle source waits on its second read; equal timestamps come in source order
            final BatchSource delayed = batchSource(new long[][]{{1, 21, 5, 22}, {5, 23, 9, 24}}, () -> {
                if (reads.incrementAndGet() == 2) {
                    throw QueryPendingException.INSTANCE;
                }
            });
            final BatchSource first = batchSource(new long[][]{{1, 11, 5, 12, 7, 13}, {9, 14}});
            final BatchSource last = batchSource(new long[][]{{1, 31}, {5, 32, 9, 33, 10, 34}});
            final BatchMerge merge = new BatchMerge(metadata, new ObjList<>(first, delayed, last), 0, true);
            try (BatchPipeline pipeline = new BatchPipeline(merge, new ObjList<>()); BatchRecord record = new BatchRecord()) {
                for (int pass = 0; pass < 2; pass++) {
                    reads.set(pass == 0 ? 0 : 2);
                    BatchOpen.openInPlace(pipeline, sqlExecutionContext);
                    final TaskWait.Sink previous = TaskWait.enter(sink);
                    final StringSink rows = new StringSink();
                    try {
                        int pauses = 0;
                        while (true) {
                            final BatchView batch;
                            try {
                                batch = pipeline.next();
                            } catch (QueryPendingException e) {
                                pauses++;
                                rows.put("| ");
                                continue;
                            }
                            if (batch == null) {
                                break;
                            }
                            record.of(batch);
                            for (int row = 0; row < batch.getRowCount(); row++) {
                                record.setRow(row);
                                rows.put(record.getLong(1)).put(' ');
                            }
                        }
                        Assert.assertEquals(pass == 0 ? 1 : 0, pauses);
                        TestUtils.assertEquals(pass == 0 ? "11 21 31 12 22 | 23 32 13 14 24 33 34 " : "11 21 31 12 22 23 32 13 14 24 33 34 ", rows);
                    } finally {
                        TaskWait.enter(previous);
                        CairoException.rethrowCleanupFailure(pipeline.release(null));
                    }
                }
            }
        });
    }

    @Test
    public void testMergeRunsAtEveryLimitAboveItsFloor() throws Exception {
        // the merge of two scans of rows of 600-byte VARCHARs whose timestamps interleave copies every row into a batch
        // of its own, at limits from 1 MiB in steps of 128 KiB: from the first limit at which it runs at four steps
        // running, every limit up to twice it runs it as well. The batch takes the rows the share of its sources' batches
        // holds, and its buffers grow to what it needs. Before, they grew by page steps, which doubled the buffer of the
        // values past 1 MiB: the merge ran from 3.3 MB and failed from 4.2 MB to 5.2 MB. Explicit reads on the driver, so
        // that every execution takes the same memory
        readOnTheDriver();
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        final String sql = "SELECT * FROM (SELECT id, p, ts FROM st UNION ALL SELECT id, p, ts FROM su) ORDER BY ts";
        runOnOneThread((engine, compiler, context) -> {
            engine.execute("CREATE TABLE st AS (SELECT x id, rpad(x::VARCHAR, 600, 'm')::VARCHAR p, timestamp_sequence('2024-01-01', 100_000) ts"
                    + " FROM long_sequence(60_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE su AS (SELECT x id, rpad(x::VARCHAR, 600, 'u')::VARCHAR p, timestamp_sequence('2024-01-01T00:00:00.05', 100_000) ts"
                    + " FROM long_sequence(60_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            TestUtils.assertContains(explainBatch(compiler, context, sql), "Merge");
            final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final StringSink actual = new StringSink();
                final long step = 1L << 17;
                long floor = 0;
                int runs = 0;
                for (long limit = 1L << 20; floor == 0 || limit <= 2 * floor; limit += step) {
                    Assert.assertTrue(limit < 32L << 20);
                    final boolean isRun = memoryFloorRows(factory, context, limit, actual) != null;
                    if (floor > 0) {
                        Assert.assertTrue("ran from " + floor + " and failed at " + limit, isRun);
                        TestUtils.assertEquals(expected, actual);
                    } else if (!isRun) {
                        runs = 0;
                    } else if (++runs == 4) {
                        floor = limit - 3 * step;
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMergeUnionAllDescendingMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE m1 AS (SELECT x, timestamp_sequence('2024-01-01', 7_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE m2 AS (SELECT -x x, timestamp_sequence('2024-01-01', 3_000_000) ts FROM long_sequence(9_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO m2 SELECT x * 1_000 x, ts FROM m1 WHERE x % 50 = 0");
            assertBatchMatchesLegacy("SELECT x, ts FROM m1 UNION ALL SELECT x, ts FROM m2 ORDER BY ts DESC");
            assertBatchMatchesLegacy("SELECT x, ts FROM m1 WHERE x % 3 = 0 UNION ALL SELECT x, ts FROM m2 ORDER BY ts DESC LIMIT 2_000");
            assertBatchMatchesLegacy("SELECT x, ts FROM m1 UNION ALL SELECT x, ts FROM m2 WHERE ts > '2024-01-01T05:00' ORDER BY ts DESC");
            assertExplain("SELECT x, ts FROM m1 UNION ALL SELECT x, ts FROM m2 ORDER BY ts DESC", """
                            ------------------------------------------
                            | Id | Operation       | Table | Workers |
                            ------------------------------------------
                            |  0 | Merge Union All |       |       1 |
                            |  1 | ├─Table Scan    | m1    |       1 |
                            |  2 | └─Table Scan    | m2    |       1 |
                            ------------------------------------------

                              0 - order: ts desc
                              1 - order: ts desc
                              2 - order: ts desc

                            Note
                              - output ordered by ts desc
                            """);
        });
    }

    @Test
    public void testMergeUnionAllMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 AS (SELECT x::int a, x * 1.5 d, rnd_symbol('a', 'b', NULL) s, timestamp_sequence('2024-01-01', 1_800_000_000) ts FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t2 AS (SELECT (x + 1_000)::int a, x * 2.5 d, rnd_symbol('b', 'c') s, timestamp_sequence('2024-01-01', 2_700_000_000) ts FROM long_sequence(150)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t3 AS (SELECT (x + 2_000)::int a, x * 3.5 d, rnd_symbol('c', 'd') s, timestamp_sequence('2024-01-01T00:15', 3_600_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE e (a INT, d DOUBLE, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            for (String sql : new String[]{
                    "SELECT a, ts FROM t1 UNION ALL SELECT a, ts FROM t2 ORDER BY ts",
                    "SELECT a, ts FROM t2 UNION ALL SELECT a, ts FROM t1 ORDER BY ts",
                    "SELECT a, ts FROM t1 UNION ALL SELECT a, ts FROM t1 ORDER BY ts",
                    "SELECT a, ts FROM t1 UNION ALL SELECT a, ts FROM t2 UNION ALL SELECT a, ts FROM t3 ORDER BY ts",
                    "SELECT a, ts FROM t3 UNION ALL (SELECT a, ts FROM t2 UNION ALL SELECT a, ts FROM t1) ORDER BY ts",
                    "SELECT a, ts FROM t1 UNION ALL SELECT d, ts FROM t2 ORDER BY ts",
                    "SELECT s, ts FROM t1 UNION ALL SELECT s, ts FROM t2 UNION ALL SELECT s, ts FROM t3 ORDER BY ts",
                    "SELECT a, ts FROM t1 WHERE a % 2 = 0 UNION ALL SELECT a, ts FROM t2 WHERE ts IN '2024-01-03' ORDER BY ts",
                    "SELECT a, ts FROM e UNION ALL SELECT a, ts FROM t1 ORDER BY ts",
                    "SELECT a, ts FROM t1 UNION ALL SELECT a, ts FROM e ORDER BY ts",
                    "SELECT a, ts FROM e UNION ALL SELECT a, ts FROM e ORDER BY ts",
                    "SELECT * FROM (SELECT a, ts FROM t1 UNION ALL SELECT a, ts FROM t2 ORDER BY ts) WHERE a > 1_050 OR a < 10",
                    "SELECT * FROM (SELECT a, ts FROM t1 UNION ALL SELECT a, ts FROM t2 ORDER BY ts) LIMIT 7",
                    "SELECT * FROM (SELECT a, ts FROM t1 UNION ALL SELECT a, ts FROM t2 ORDER BY ts) LIMIT -7",
                    "SELECT * FROM (SELECT a, ts FROM t1 UNION ALL SELECT a, ts FROM t2 ORDER BY ts) LIMIT 3, 9",
                    "SELECT a, ts FROM t1 UNION ALL (SELECT * FROM ((SELECT x::int a, (x * 600_000_000)::timestamp ts FROM long_sequence(30)) TIMESTAMP(ts)) ORDER BY ts DESC LIMIT 5) ORDER BY ts"
            }) {
                assertBatchMatchesLegacy(sql, "ts");
            }
            assertBatchMatchesLegacy("SELECT a FROM (SELECT a, ts FROM t1 UNION ALL SELECT a, ts FROM t2 ORDER BY ts)", null);
            assertExplain("(FORMAT BASIC) SELECT a, ts FROM t1 UNION ALL SELECT a, ts FROM t2 ORDER BY ts", """
                    ------------------------------------------
                    | Id | Operation       | Table | Workers |
                    ------------------------------------------
                    |  0 | Merge Union All |       |       1 |
                    |  1 | ├─Table Scan    | t1    |       1 |
                    |  2 | └─Table Scan    | t2    |       1 |
                    ------------------------------------------
                    """);

            // A merged chain casts each branch to the type of the union it belongs to, as a concatenated one does:
            // legacy merges the chain into one operation and casts the DATE branch to STRING directly.
            execute("CREATE TABLE d1 AS (SELECT (x * 86_400_000)::date d, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(2)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE d2 AS (SELECT (x * 86_400_000_000)::timestamp d, timestamp_sequence('2024-01-01T00:20', 3_600_000_000) ts FROM long_sequence(2)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE d3 AS (SELECT x::string d, timestamp_sequence('2024-01-01T00:40', 3_600_000_000) ts FROM long_sequence(2)) TIMESTAMP(ts) PARTITION BY DAY");
            final String expected = """
                    d\tts
                    1970-01-02T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z
                    1970-01-02T00:00:00.000000Z\t2024-01-01T00:20:00.000000Z
                    1\t2024-01-01T00:40:00.000000Z
                    1970-01-03T00:00:00.000000Z\t2024-01-01T01:00:00.000000Z
                    1970-01-03T00:00:00.000000Z\t2024-01-01T01:20:00.000000Z
                    2\t2024-01-01T01:40:00.000000Z
                    """;
            assertBatch("SELECT d, ts FROM d1 UNION ALL SELECT d, ts FROM d2 UNION ALL SELECT d, ts FROM d3 ORDER BY ts", expected, "ts");
            assertBatch("SELECT * FROM (SELECT d, ts FROM d1 UNION ALL SELECT d, ts FROM d2 UNION ALL SELECT d, ts FROM d3) ORDER BY ts", expected, "ts");
        });
    }

    @Test
    public void testMergeUnionAllOfManyBranchesIsOneMerge() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE mb1 AS (SELECT x, timestamp_sequence('2024-01-01', 7_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE mb2 AS (SELECT -x x, timestamp_sequence('2024-01-01', 3_000_000) ts FROM long_sequence(9_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE mb3 AS (SELECT 100_000 + x x, timestamp_sequence('2024-01-01', 21_000_000) ts FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE mb4 AS (SELECT 200_000 + x x, timestamp_sequence('2024-01-01', 21_000_000) ts FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String[] unions = {
                    "SELECT x, ts FROM mb1 UNION ALL SELECT x, ts FROM mb2 UNION ALL SELECT x, ts FROM mb3",
                    "SELECT x, ts FROM mb3 UNION ALL (SELECT x, ts FROM mb1 UNION ALL SELECT x, ts FROM mb4)",
                    "SELECT x, ts FROM mb4 UNION ALL SELECT x, ts FROM mb3 UNION ALL SELECT x, ts FROM mb2 UNION ALL SELECT x, ts FROM mb1",
                    "SELECT x, ts FROM mb1 WHERE x % 3 = 0 UNION ALL SELECT x, ts FROM mb3 UNION ALL SELECT x, ts FROM mb2 WHERE x % 5 = 0"
            };
            for (String union : unions) {
                assertBatchMatchesLegacy(union + " ORDER BY ts");
                assertBatchMatchesLegacy(union + " ORDER BY ts DESC");
                assertBatchMatchesLegacy(union + " ORDER BY ts DESC LIMIT 3_000");
            }
            assertExplain("SELECT x, ts FROM mb1 UNION ALL (SELECT x, ts FROM mb2 UNION ALL SELECT x, ts FROM mb3) UNION ALL SELECT x, ts FROM mb4 ORDER BY ts", """
                    ------------------------------------------
                    | Id | Operation       | Table | Workers |
                    ------------------------------------------
                    |  0 | Merge Union All |       |       1 |
                    |  1 | ├─Table Scan    | mb1   |       1 |
                    |  2 | ├─Table Scan    | mb2   |       1 |
                    |  3 | ├─Table Scan    | mb3   |       1 |
                    |  4 | └─Table Scan    | mb4   |       1 |
                    ------------------------------------------

                      0 - order: ts

                    Note
                      - output ordered by ts
                    """);
        });
    }

    @Test
    public void testOrderSensitiveFilterDispatchBoundary() throws Exception {
        assertMemoryLeak(() -> {
            final int capacity = configuration.getPageFrameReduceQueueCapacity();
            execute("CREATE TABLE frames AS (SELECT timestamp_sequence(0, 3600000000L) ts FROM long_sequence(" + (capacity + 1) + ")) TIMESTAMP(ts) PARTITION BY HOUR");
            assertSameRandomResult("SELECT rnd_long() FROM frames WHERE rnd_double() > 2");
            for (int count = capacity - 1; count <= capacity + 1; count++) {
                final String sql = "SELECT rnd_long() FROM frames WHERE ts < " + (count * 3_600_000_000L) + "::timestamp AND rnd_double() > 0.5";
                assertSameRandomResult(sql);
                assertSameRandomResult(sql + " LIMIT 3");
            }
        });
    }

    @Test
    public void testOrderSensitiveFunctionsRunInScanOrder() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(5_000, "HOUR");
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                assertSameRandomResult("SELECT rnd_int() a, a_int, rnd_long() b, rnd_varchar(1, 8, 1) c FROM all_types");
                assertSameRandomResult("SELECT a_int, ts FROM all_types WHERE rnd_double() > 0.5");
                assertSameRandomResult("SELECT a_int, timestamp_sequence(0, 1_000) s FROM all_types WHERE a_int > 0");
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
            assertSameRandomResult("SELECT rnd_int() r FROM all_types WHERE rnd_double() > 0.5");
            assertSameRandomResult("SELECT a, rnd_long() r FROM (SELECT rnd_int() a, ts FROM all_types LIMIT 3000) WHERE a > 0");
            assertSameRandomResult("SELECT rnd_long(), a FROM (SELECT rnd_int() a FROM all_types WHERE rnd_double() > 0.5) LIMIT 3000");
            assertSameRandomResult("SELECT rnd_long() a FROM long_sequence(5000, 42, 7) WHERE rnd_double() > 0.5");
            sqlExecutionContext.changePageFrameSizes(8, 16);
            try {
                assertSameRandomResult("SELECT rnd_long() FROM all_types WHERE rnd_double() > 0.5");
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testOrderSensitiveProjectionAggregated() throws Exception {
        assertMemoryLeak(() -> {
            // a projection under an aggregation computes its columns from left to right for each row that it returns, where
            // legacy's aggregation computes a value when it reads it, a key first: the rows are legacy's over a table of the
            // rows that the projection returns, without the columns that the query does not read, which draw no value
            final String rows = "(SELECT rnd_int() a, rnd_int(0, 3, 0) b, timestamp_sequence(0, 1) s FROM long_sequence(5_000, 42, 7))";
            final String positive = "(SELECT * FROM " + rows + " WHERE a > 0)";
            final String keys = "(SELECT rnd_int(0, 3, 0) b FROM long_sequence(5_000, 42, 7))";
            // {query, its rows, those of the columns that it reads when it does not read all of them}
            for (String[] query : new String[][]{
                    {"SELECT b, sum(a) total FROM $t ORDER BY b", rows},
                    {"SELECT sum(b) sb, sum(a) sa FROM $t", rows},
                    {"SELECT b, sum(a) total, first(s) f, last(s) l FROM $t ORDER BY b", positive},
                    {"SELECT b, count() c FROM $t ORDER BY b", positive},
                    {"SELECT count() c FROM $t", positive, "(SELECT * FROM (SELECT rnd_int() a FROM long_sequence(5_000, 42, 7)) WHERE a > 0)"},
                    {"SELECT count() c FROM $t", rows},
                    {"SELECT b % 2 k, sum(a - b) d FROM $t ORDER BY k", "(SELECT a, b FROM " + rows + " LIMIT 100, 4_000)"},
                    {"SELECT b, count() c FROM $t GROUP BY ROLLUP(b) ORDER BY b", keys},
                    {"SELECT b, sum(a) total FROM $t ORDER BY b", "(SELECT x a, x % 4 b FROM long_sequence(5_000))"},
                    {"SELECT b::symbol k, count() c FROM $t ORDER BY k", rows, keys},
                    {"SELECT k, count() c FROM $t ORDER BY k", "(SELECT b::symbol k FROM " + rows + ")"}
            }) {
                execute("CREATE TABLE drawn AS " + query[query.length - 1]);
                final StringSink expected = new StringSink();
                printSql(query[0].replace("$t", "drawn"), expected);
                assertBatch(query[0].replace("$t", query[1]), expected.toString(), null);
                execute("DROP TABLE drawn");
            }
        });
    }

    @Test
    public void testOrderSensitiveProjectionBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            final String rows = "(SELECT rnd_int() a, rnd_int() b, timestamp_sequence(0, 1) s FROM long_sequence(3_000, 42, 7))";
            assertBindingsMatchLegacy("SELECT b, s FROM " + rows + " WHERE a > $1::long",
                    new long[][]{{0}, {1_500_000_000}, {-2_147_483_647}, {2_147_483_647}});
            assertBindingsMatchLegacy("SELECT b - a d, s FROM " + rows + " LIMIT $1, $2", new long[][]{{2_100, 2_110}, {-5, -1}, {0, 3}});
        });
    }

    @Test
    public void testOrderSensitiveProjectionCancellationAndFaults() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
            createAllTypes(10_000, "DAY");
            final Rnd rnd = new Rnd();
            sqlExecutionContext.setRandom(rnd);
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            try {
                for (String sql : new String[]{
                        "SELECT b, a_int FROM (SELECT a_int, rnd_int() a, rnd_int() b FROM all_types) WHERE a > 0 AND test_fault()",
                        "SELECT count() c, sum(b) s FROM (SELECT rnd_int() a, rnd_int() b FROM all_types) WHERE a > 0 AND test_fault()"
                }) {
                    rnd.reset(42, 7);
                    final StringSink expected = new StringSink();
                    printSql(sql, expected);
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    TestFaultFunctionFactory.armToFailAfterCompiles(0);
                    try {
                        select(sql).close();
                        Assert.fail("expected compile failure");
                    } catch (SqlException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "test_fault: injected compile failure");
                    }
                    try (RecordCursorFactory factory = select(sql)) {
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            breaker.cancel();
                            cursor.hasNext();
                            Assert.fail("expected cancellation");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                        }
                        breaker.reset();
                        if (factory.getMetadata().getColumnCount() == 2 && factory.getMetadata().getColumnName(0).equals("b")) {
                            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                Assert.assertTrue(cursor.hasNext());
                                breaker.cancel();
                                while (cursor.hasNext()) {
                                }
                                Assert.fail("expected cancellation after the first batch");
                            } catch (CairoException e) {
                                Assert.assertTrue(e.isInterruption());
                            }
                            breaker.reset();
                        }
                        TestFaultFunctionFactory.armToFailAfterInits(0);
                        try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                            Assert.fail("expected init failure");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "test_fault: injected init failure");
                        }
                        TestFaultFunctionFactory.disarm();
                        TestFaultFunctionFactory.armToFailAfter(3_000);
                        assertFactoryFails(factory, "test_fault: injected failure");
                        TestFaultFunctionFactory.disarm();
                        rnd.reset(42, 7);
                        assertFactory(expected, factory);
                    } finally {
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                TestFaultFunctionFactory.disarm();
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setRandom(null);
            }
        });
    }

    @Test
    public void testOrderSensitiveProjectionExplain() throws Exception {
        assertMemoryLeak(() -> {
            final String rows = "(SELECT rnd_int() a, rnd_int() b FROM long_sequence(10, 42, 7))";
            assertExplain("SELECT d FROM (SELECT b - a d, a FROM " + rows + ") WHERE a > 0", """
                    ------------------------------------------------------
                    | Id | Operation           | Table         | Workers |
                    ------------------------------------------------------
                    |  0 | Projection          |               |       1 |
                    |* 1 | └─Filter            |               |       1 |
                    |  2 |   └─Projection      |               |       1 |
                    |  3 |     └─Function Scan | long_sequence |       1 |
                    ------------------------------------------------------

                      0 - columns: [b - a AS d]
                      1 - filter: a > 0
                      2 - columns: [rnd_int() AS a, rnd_int() AS b]
                      3 - count: 10
                          seed: 42, 7

                    Note
                      - operation 2 computes each value when an operation above it first reads it
                    """);
            // one projection draws the values in the order in which the result reads them, b first
            assertExplain("SELECT b, a FROM " + rows, """
                    --------------------------------------------------
                    | Id | Operation       | Table         | Workers |
                    --------------------------------------------------
                    |  0 | Projection      |               |       1 |
                    |  1 | └─Function Scan | long_sequence |       1 |
                    --------------------------------------------------

                      0 - columns: [rnd_int() AS b, rnd_int() AS a]
                      1 - count: 10
                          seed: 42, 7
                    """);
            // the LIMIT skips rows before the projection computes them
            assertExplain("SELECT * FROM " + rows + " LIMIT 3, 6", """
                    ----------------------------------------------------
                    | Id | Operation         | Table         | Workers |
                    ----------------------------------------------------
                    |  0 | Projection        |               |       1 |
                    |  1 | └─Limit           |               |       1 |
                    |  2 |   └─Function Scan | long_sequence |       1 |
                    ----------------------------------------------------

                      0 - columns: [rnd_int() AS a, rnd_int() AS b]
                      1 - limit: 3, 6
                      2 - count: 10
                          seed: 42, 7
                    """);
            assertExplain("SELECT b, sum(a) s FROM (SELECT rnd_int() a, rnd_int(0, 3, 0) b FROM long_sequence(10, 42, 7)) WHERE a > 0", """
                    ------------------------------------------------------
                    | Id | Operation           | Table         | Workers |
                    ------------------------------------------------------
                    |  0 | Group By            |               |       1 |
                    |* 1 | └─Filter            |               |       1 |
                    |  2 |   └─Projection      |               |       1 |
                    |  3 |     └─Function Scan | long_sequence |       1 |
                    ------------------------------------------------------

                      0 - keys: [b]
                          values: [sum(a) AS s]
                      1 - filter: a > 0
                      2 - columns: [rnd_int() AS a, rnd_int(0, 3, 0) AS b]
                      3 - count: 10
                          seed: 42, 7

                    Note
                      - operation 2 computes each value when an operation above it first reads it
                    """);
            // a projection that is not order-sensitive, and one that nothing but the result reads, compute column by column
            assertExplain("SELECT b - a d FROM (SELECT x a, x * 2 b FROM long_sequence(10)) WHERE a > 3", """
                    ------------------------------------------------------
                    | Id | Operation           | Table         | Workers |
                    ------------------------------------------------------
                    |  0 | Projection          |               |       1 |
                    |  1 | └─Projection        |               |       1 |
                    |* 2 |   └─Filter          |               |       1 |
                    |  3 |     └─Function Scan | long_sequence |       1 |
                    ------------------------------------------------------

                      0 - columns: [b - a AS d]
                      1 - columns: [x AS a, x * 2 AS b]
                      2 - filter: x > 3
                      3 - count: 10
                    """);
            assertExplain("SELECT rnd_int() a, x FROM long_sequence(10, 42, 7)", """
                    --------------------------------------------------
                    | Id | Operation       | Table         | Workers |
                    --------------------------------------------------
                    |  0 | Projection      |               |       1 |
                    |  1 | └─Function Scan | long_sequence |       1 |
                    --------------------------------------------------

                      0 - columns: [rnd_int() AS a, x]
                      1 - count: 10
                          seed: 42, 7
                    """);
        });
    }

    @Test
    public void testOrderSensitiveProjectionOfEveryType() throws Exception {
        assertMemoryLeak(() -> {
            final String rows = """
                    (SELECT rnd_int() k, rnd_boolean() c1, rnd_byte(-10, 10) c2, rnd_short(-10, 10) c3, rnd_char() c4,
                        rnd_int(-1_000, 1_000, 5) c5, rnd_ipv4('10.0.0.0/8', 5) c6, rnd_float(5) c7, rnd_long(-1_000, 1_000, 5) c8,
                        rnd_date(to_date('2020', 'yyyy'), to_date('2030', 'yyyy'), 5) c9, rnd_double(5) c10, rnd_geohash(5) c11,
                        rnd_geohash(15) c12, rnd_geohash(30) c13, rnd_geohash(60) c14, rnd_decimal(2, 1, 5) c15,
                        rnd_decimal(4, 2, 5) c16, rnd_decimal(9, 3, 5) c17, rnd_decimal(18, 4, 5) c18, rnd_decimal(38, 5, 5) c19,
                        rnd_decimal(76, 6, 5) c20, rnd_long256() c21, rnd_str(1, 8, 5) c22, rnd_varchar(1, 40, 5) c23,
                        rnd_bin(1, 16, 5) c24, rnd_double_array(1, 5) c25, list('p', 'q', 'r')::varchar c26,
                        timestamp_sequence(0, 1_000) c27
                    FROM long_sequence(3_000, 42, 7))""";
            final String filtered = "SELECT * FROM " + rows + " WHERE k > 0";
            assertSameRandomResult(filtered);
            long expectedSize = -1;
            for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(queryEngine);
                try (RecordCursorFactory factory = select(filtered); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final RecordCursor.Counter size = new RecordCursor.Counter();
                    cursor.calculateSize(sqlExecutionContext.getCircuitBreaker(), size);
                    if (queryEngine == QueryEngine.LEGACY) {
                        expectedSize = size.get();
                    } else {
                        Assert.assertEquals(expectedSize, size.get());
                    }
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
            assertSameRandomResult("""
                    SELECT c27, c26, c25, c24, c23, c22, c21, c20, c19, c18, c17, c16, c15, c14, c13, c12, c11, c10,
                        c9, c8, c7, c6, c5, c4, c3, c2, c1, k
                    FROM\s""" + rows);
        });
    }

    @Test
    public void testOrderSensitiveProjectionOverTable() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(5_000, "HOUR");
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                final String rows = "(SELECT a_int, ts, rnd_int() a, a_symbol, rnd_int() b FROM all_types)";
                assertSameRandomResult("SELECT concat(a_symbol, b) c, a_symbol, ts FROM " + rows + " WHERE a > 0");
                assertSameRandomResult("SELECT a_symbol, b, a_int FROM " + rows + " WHERE a > 0 ORDER BY a_symbol, b");
                assertSameRandomResult("SELECT a_symbol, sum(a) s, count() c FROM " + rows + " WHERE b > 0 ORDER BY a_symbol");
                assertSameRandomResult("SELECT b, a, a_symbol FROM " + rows + " LIMIT 2_000, 2_010");
                assertSameRandomResult("SELECT ts, sum(a) s FROM " + rows + " SAMPLE BY 1h");
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (String sql : new String[]{
                        "SELECT a_symbol, b FROM " + rows + " WHERE a > 0",
                        "SELECT a_symbol, count() c FROM " + rows + " WHERE a > 0"
                }) {
                    try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final SymbolTable symbols = cursor.newSymbolTable(0);
                        final Record record = cursor.getRecord();
                        long rowCount = 0;
                        while (cursor.hasNext()) {
                            Assert.assertEquals(Chars.toString(record.getSymA(0)), Chars.toString(symbols.valueOf(record.getInt(0))));
                            rowCount++;
                        }
                        Assert.assertTrue(rowCount > 0);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testOrderSensitiveProjectionReadByFilter() throws Exception {
        assertMemoryLeak(() -> {
            // legacy computes a value only for the rows the filter keeps, unless the filter reads it
            final String rows = "(SELECT x, rnd_int() a, rnd_int() b, timestamp_sequence(0, 1) s, list('p', 'q', 'r')::varchar l FROM long_sequence(5_000, 42, 7))";
            for (String sql : new String[]{
                    "SELECT * FROM " + rows + " WHERE a > 0",
                    "SELECT * FROM " + rows + " WHERE b > 0",
                    "SELECT x, s FROM " + rows + " WHERE a > 0 AND b > 0",
                    "SELECT * FROM " + rows + " WHERE a > 0 OR b > 0",
                    "SELECT l, b FROM (SELECT * FROM " + rows + " WHERE a > 0) WHERE b > 0",
                    "SELECT d, s FROM (SELECT b - a d, a, s FROM " + rows + ") WHERE a > 0",
                    "SELECT b + 1 e, x FROM (SELECT * FROM " + rows + " WHERE a > 0)",
                    "SELECT * FROM " + rows + " WHERE a > 0 LIMIT 3",
                    "SELECT * FROM " + rows + " WHERE a > 3_000_000_000"
            }) {
                assertVolatileFilterResult(sql);
            }
        });
    }

    @Test
    public void testOrderSensitiveProjectionReadByProjection() throws Exception {
        assertMemoryLeak(() -> {
            // GeoHashQueryTest's repro: legacy computes lon, which make_geohash() reads first, before lat
            assertBatchMatchesLegacy("SELECT make_geohash(lon, lat, 40) h FROM (SELECT rnd_double() * 180.0 - 90.0 lat, rnd_double() * 360.0 - 180.0 lon FROM long_sequence(5_000, 42, 7))");
            final String rows = "(SELECT x, rnd_int() a, rnd_int() b, rnd_int() c FROM long_sequence(5_000, 42, 7))";
            for (String sql : new String[]{
                    "SELECT b, a FROM " + rows,
                    "SELECT b - a d, x FROM " + rows,
                    "SELECT a + a d, b FROM " + rows,
                    "SELECT CASE WHEN a > 0 THEN b ELSE c END d FROM " + rows,
                    "SELECT coalesce(nullif(a % 3, 0), b) d FROM " + rows,
                    "SELECT a > 0 AND b > 0 d, c FROM " + rows,
                    "SELECT c, d + 1 e FROM (SELECT b - a d, c FROM " + rows + ")",
                    "SELECT concat(t, s) d FROM (SELECT rnd_str(1, 4, 1) s, rnd_varchar(1, 4, 1) t FROM long_sequence(5_000, 42, 7))"
            }) {
                assertBatchMatchesLegacy(sql);
            }
            assertBatchMatchesLegacy("SELECT b::symbol s FROM " + rows);
        });
    }

    @Test
    public void testOrderSensitiveProjectionUnderLimit() throws Exception {
        assertMemoryLeak(() -> {
            // legacy skips the rows a LIMIT drops without computing them
            final String rows = "(SELECT x, rnd_int() a, rnd_int() b, timestamp_sequence(0, 1) s FROM long_sequence(5_000, 42, 7))";
            for (String limit : new String[]{"3", "2_100, 2_110", "-3", "-2_100, -2_090", "4_990, 6_000", "0"}) {
                assertBatchMatchesLegacy("SELECT * FROM " + rows + " LIMIT " + limit);
                assertBatchMatchesLegacy("SELECT b - a d, s FROM " + rows + " LIMIT " + limit);
                assertBatchMatchesLegacy("SELECT rnd_int() a, x FROM long_sequence(5_000, 42, 7) LIMIT " + limit);
            }
        });
    }

    @Test
    public void testOrderedNumericGroupsKeepValuesAfterLateWideKeys() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 131_072);
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 16);
        runParallel(4, (engine, compiler, context) -> {
            // The input first fills even keys, then adds the interleaved odd keys before it leaves the range.
            engine.execute("""
                    CREATE TABLE compact_groups AS (
                        SELECT (CASE WHEN x <= 300000 THEN 2 * (x * 7919 % 70001)
                                     WHEN x = 500001 THEN 1700000000 WHEN x = 500002 THEN NULL
                                     ELSE x * 7919 % 140002 END)::INT k,
                               CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN 1.0E16
                                          WHEN 2 THEN -1.0E16 ELSE x * 0.125 END d, (x % 10)::DECIMAL(4, 0) n,
                               (x*100)::TIMESTAMP ts
                        FROM long_sequence(650123)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """, context);
            final String sql = "SELECT k, sum(d), count(*), sum(n) FROM compact_groups";
            assertPlanLine(compiler, context, sql, "Partial Group By", 4);
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                final String expected = printRows(compiler, serial, sql.replace(" FROM", ", sum(abs(d)) FROM"), QueryEngine.LEGACY);
                // the header and the groups
                Assert.assertEquals(1 + 140_004, expected.lines().count());
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory grouped = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int open = 0; open < 2; open++) {
                        assertNumericGroups(sql, expected, printFactoryRows(grouped, context));
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testSetLanePlanningFailuresFreeWhatTheyBuilt() throws Exception {
        // a generation that fails at any event it passes while it plans the lanes of a set operation under an
        // aggregate, in the drivers of its branches' scans or behind a fan-out over function or table scans, fails the compilation with that error
        // and leaves nothing open; the plan then compiles and returns legacy's rows
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, (x % 7)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT x id, (x % 5)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String left = "SELECT x % 37 % 5 g, x % 37 k FROM long_sequence(20_000)";
            final String right = "SELECT x % 13 % 5 g, x % 13 k FROM long_sequence(10_000)";
            assertPlanningFailuresFreeWhatTheyBuilt(engine, compiler, context,
                    "SELECT g, count() n, sum(k) s FROM (" + left + " UNION " + right + ") GROUP BY g ORDER BY g",
                    "SELECT g, count() n, sum(k) s FROM (" + left + " INTERSECT " + right + ") GROUP BY g ORDER BY g",
                    // the fan-out over the filtered scans of computed branches
                    "SELECT g, count() n, sum(k) s FROM (SELECT k % 3 g, k FROM t WHERE id > 5 UNION SELECT k % 3 g, k FROM u WHERE id > 2) GROUP BY g ORDER BY g",
                    "SELECT k, count() n, sum(id) s FROM (SELECT id, k FROM t WHERE id > 5 UNION ALL SELECT id, k FROM u) GROUP BY k ORDER BY k",
                    "SELECT k, count() n FROM (SELECT k FROM t EXCEPT SELECT k FROM u) GROUP BY k ORDER BY k"
            );
        });
    }

    @Test
    public void testSetLaneUnionBranchScanReadsAheadOfItsTurn() throws Exception {
        // the lanes in the scan drivers of the branches of a UNION ALL under an aggregate aggregate the rows they read,
        // so the scan of the second branch starts with the first branch's and reads ahead of its turn: the driver that
        // evaluates t's first row holds until a driver evaluated a row of u, which only overlapping scans let happen
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, (x % 7)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT x + 1_000_000 id, (x % 7)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final CountDownLatch uRead = new CountDownLatch(1);
            final AtomicBoolean isHeld = new AtomicBoolean();
            final AtomicBoolean isGuardFired = new AtomicBoolean();
            registerRowObserver(engine, "hold_t", id -> {
                if (id == 1 && isHeld.compareAndSet(false, true)) {
                    awaitGuarded(uRead, isGuardFired);
                }
                return id;
            });
            registerRowObserver(engine, "see_u", id -> {
                uRead.countDown();
                return id;
            });
            final String sql = "SELECT k, count() n, sum(id) s FROM (SELECT id, k FROM t WHERE hold_t(id) > 0"
                    + " UNION ALL SELECT id, k FROM u WHERE see_u(id) > 0) GROUP BY k ORDER BY k";
            try {
                final String plan = explainBatch(compiler, context, sql);
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Partial Group By", 4));
                Assert.assertEquals(plan, 2, countPlanLines(plan, "Table Scan", 4));
                final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                final String actual = printRows(compiler, context, sql, QueryEngine.BATCH);
                Assert.assertTrue("no driver evaluated t's first row", isHeld.get());
                Assert.assertFalse("the scan of u did not read ahead of its turn", isGuardFired.get());
                TestUtils.assertEquals(expected, actual);
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("hold_t");
                engine.getFunctionFactoryCache().getFactories().remove("see_u");
            }
        });
    }

    @Test
    public void testSetOperationBindVariablesOnReusedFactory() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l AS (SELECT (x % 9)::int k, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r AS (SELECT (x % 6)::long k, timestamp_sequence('2024-01-01', 900_000_000) ts FROM long_sequence(80)) TIMESTAMP(ts) PARTITION BY DAY");
            final long nul = Numbers.LONG_NULL;
            final long[][] values = {{nul, nul}, {0, 3}, {2, 5}, {7, 0}, {-1, 10}, {3, 3}, {9, 9}, {Integer.MIN_VALUE + 1, Long.MAX_VALUE}, {Integer.MAX_VALUE, Long.MIN_VALUE + 1}};
            for (String operation : new String[]{"UNION", "UNION ALL", "EXCEPT", "EXCEPT ALL", "INTERSECT", "INTERSECT ALL"}) {
                assertBindingsMatchLegacy("SELECT k FROM l WHERE k > $1 " + operation + " SELECT k FROM r WHERE k < $2", values);
            }
            assertBindingsMatchLegacy("SELECT k, ts FROM l WHERE k > $1 UNION ALL SELECT k, ts FROM r WHERE k < $2 ORDER BY ts", values);
            assertBindingsMatchLegacy("SELECT * FROM (SELECT k FROM l UNION SELECT k FROM r) ORDER BY k LIMIT $1, $2", new long[][]{{0, 3}, {2, 5}, {-3, -1}, {1, nul}});
        });
    }

    @Test
    public void testSetOperationCancellation() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (String sql : new String[]{
                        "SELECT a_long, a_varchar FROM all_types EXCEPT SELECT a_long, a_varchar FROM all_types WHERE a_boolean",
                        "SELECT a_varchar, a_int FROM all_types UNION SELECT a_varchar, a_long FROM all_types",
                        "SELECT a_symbol, a_int, ts FROM all_types UNION ALL SELECT a_symbol, a_int, ts FROM all_types ORDER BY ts"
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
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertTrue(cursor.hasNext());
                            breaker.cancel();
                            //noinspection StatementWithEmptyBody
                            while (cursor.hasNext()) {
                            }
                            Assert.fail("expected cancellation while emitting");
                        } catch (CairoException e) {
                            Assert.assertTrue(e.isInterruption());
                        }
                        breaker.reset();
                        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                        final StringSink expected = new StringSink();
                        printSql(sql, expected);
                        assertFactory(expected, factory);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testSetOperationChainsAndContextsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l AS (SELECT (x % 9)::int k, rnd_symbol('a', 'b', 'c', NULL) s, 'v' || (x % 5) v, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(400)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r AS (SELECT (x % 6)::int k, rnd_symbol('b', 'c', 'd', NULL) s, 'v' || (x % 7) v, timestamp_sequence('2024-01-01', 900_000_000) ts FROM long_sequence(300)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE m AS (SELECT (x % 4 + 2)::int k, rnd_symbol('c', 'e') s, 'v' || (x % 3) v, timestamp_sequence('2024-01-01', 1_800_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            for (String sql : new String[]{
                    "SELECT k FROM l UNION SELECT k FROM r EXCEPT SELECT k FROM m",
                    "SELECT k FROM l UNION (SELECT k FROM r EXCEPT SELECT k FROM m)",
                    "SELECT k, s FROM l INTERSECT SELECT k, s FROM r UNION ALL SELECT k, s FROM m",
                    "(SELECT k, v FROM l EXCEPT ALL SELECT k, v FROM m) INTERSECT ALL (SELECT k, v FROM r UNION ALL SELECT k, v FROM m)",
                    "SELECT k FROM l EXCEPT (SELECT k FROM r INTERSECT SELECT k FROM m)",
                    "SELECT * FROM (SELECT k, s FROM l EXCEPT SELECT k, s FROM r) WHERE k > 2 OR s IS NULL",
                    "SELECT k * 2 k2, s FROM (SELECT k, s FROM l INTERSECT SELECT k, s FROM r)",
                    "SELECT * FROM (SELECT k, v FROM l UNION SELECT k, v FROM r) ORDER BY v DESC, k",
                    "SELECT * FROM (SELECT k, v FROM l UNION ALL SELECT k, v FROM r) ORDER BY v, k LIMIT 5",
                    "SELECT * FROM (SELECT k, v FROM l EXCEPT ALL SELECT k, v FROM r) LIMIT 3",
                    "SELECT * FROM (SELECT k, v FROM l EXCEPT ALL SELECT k, v FROM r) LIMIT -3",
                    "SELECT * FROM (SELECT k, v FROM l UNION SELECT k, v FROM r) ORDER BY k, v LIMIT 2, 5",
                    "SELECT * FROM (SELECT k, v FROM l INTERSECT ALL SELECT k, v FROM r) LIMIT -4, -1",
                    "SELECT count() c, sum(k) s FROM (SELECT k FROM l EXCEPT ALL SELECT k FROM r)",
                    "SELECT x FROM long_sequence(12) EXCEPT SELECT k FROM r",
                    "SELECT x FROM long_sequence(12) INTERSECT ALL SELECT k FROM l",
                    "SELECT k FROM l UNION SELECT x FROM long_sequence(12)",
                    "WITH q AS (SELECT k, s FROM l WHERE k > 1) SELECT * FROM q EXCEPT SELECT k, s FROM r",
                    "WITH q AS (SELECT k, v FROM l UNION SELECT k, v FROM m) SELECT k, v FROM r INTERSECT SELECT * FROM q",
                    "SELECT k, s FROM l WHERE s IN ('a', 'b') INTERSECT SELECT k, s FROM r WHERE s <> 'd'",
                    "SELECT k, ts FROM l WHERE ts IN '2024-01-02' EXCEPT SELECT k, ts FROM r WHERE ts IN '2024-01-02'",
                    "SELECT s, k FROM (SELECT k, s FROM l UNION ALL SELECT k, s FROM m) WHERE k = 3"
            }) {
                if (sql.contains(", ts FROM l WHERE ts")) {
                    assertBatchMatchesLegacy(sql, "ts");
                } else {
                    assertSetRowsMatchLegacy(sql);
                }
            }
            for (String sql : new String[]{
                    "SELECT k, count() c FROM l UNION SELECT k, count() FROM r",
                    "SELECT k, count() c FROM l EXCEPT SELECT k, count() FROM m",
                    "SELECT k, count() c FROM (SELECT k FROM l UNION ALL SELECT k FROM r)",
                    "SELECT s, count() c, max(v) mv FROM (SELECT s, v FROM l INTERSECT ALL SELECT s, v FROM r)"
            }) {
                assertBatchMatchesLegacyUnordered(sql);
            }
        });
    }

    @Test
    public void testSetOperationColumnTopsAndParquetMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT (x % 6)::int a, timestamp_sequence('2024-01-01', 1_800_000_000) ts FROM long_sequence(150)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT (x % 4)::int a, timestamp_sequence('2024-01-01', 2_400_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE t ADD COLUMN v VARCHAR");
            execute("ALTER TABLE t ADD COLUMN s SYMBOL");
            execute("ALTER TABLE u ADD COLUMN v VARCHAR");
            execute("ALTER TABLE u ADD COLUMN s SYMBOL");
            execute("INSERT INTO t SELECT (x % 6)::int, timestamp_sequence('2024-01-05', 1_800_000_000), 'v' || (x % 3), rnd_symbol('a', 'b', NULL) FROM long_sequence(100)");
            execute("INSERT INTO u SELECT (x % 4)::int, timestamp_sequence('2024-01-05', 2_400_000_000), 'v' || (x % 2), rnd_symbol('b', 'c') FROM long_sequence(80)");
            final String[] queries = {
                    "SELECT a, v, s FROM t UNION SELECT a, v, s FROM u",
                    "SELECT a, v, s FROM t UNION ALL SELECT a, v, s FROM u",
                    "SELECT v, s FROM t EXCEPT SELECT v, s FROM u",
                    "SELECT v, s FROM t EXCEPT ALL SELECT v, s FROM u",
                    "SELECT a, v FROM t INTERSECT SELECT a, v FROM u",
                    "SELECT a, s FROM t INTERSECT ALL SELECT a, s FROM u",
                    "SELECT v, s, ts FROM t UNION ALL SELECT v, s, ts FROM u ORDER BY ts"
            };
            for (String sql : queries) {
                assertBatchMatchesLegacy(sql, sql.endsWith("ORDER BY ts") ? "ts" : null);
            }
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-06'");
            execute("ALTER TABLE u CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-03'");
            assertParquetPartitions("t", 5);
            assertParquetPartitions("u", 2);
            for (String sql : queries) {
                assertBatchMatchesLegacy(sql, sql.endsWith("ORDER BY ts") ? "ts" : null);
            }
        });
    }

    @Test
    public void testSetOperationColumnTypesMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(1_000, "HOUR");
            execute("CREATE TABLE other AS (SELECT * FROM all_types WHERE a_boolean)");
            final String[] operations = {"UNION", "UNION ALL", "EXCEPT", "EXCEPT ALL", "INTERSECT", "INTERSECT ALL"};
            for (String operation : operations) {
                for (String column : SORT_KEY_COLUMNS) {
                    assertSetRowsMatchLegacy("SELECT " + column + " FROM all_types " + operation + " SELECT " + column + " FROM other");
                }
                assertSetRowsMatchLegacy("SELECT a_binary FROM all_types " + operation + " SELECT a_binary FROM other");
                assertSetRowsMatchLegacy("SELECT a_array FROM all_types " + operation + " SELECT a_array FROM other");
                for (String columns : new String[]{"ts", "*"}) {
                    final String sql = "SELECT " + columns + " FROM all_types " + operation + " SELECT " + columns + " FROM other";
                    if (operation.startsWith("UNION")) {
                        assertSetRowsMatchLegacy(sql);
                    } else {
                        // INTERSECT and EXCEPT keep the timestamp of the left input
                        assertBatchMatchesLegacy(sql, "ts");
                    }
                }
                for (String[] pair : new String[][]{
                        {"a_byte", "a_short"}, {"a_short", "a_int"}, {"a_int", "a_long"}, {"a_float", "a_double"},
                        {"a_int", "a_double"}, {"a_byte", "a_char"}, {"a_char", "a_string"}, {"a_symbol", "a_string"},
                        {"a_symbol", "a_varchar"}, {"a_string", "a_varchar"}, {"a_geobyte", "a_geoint"},
                        {"a_geolong", "a_varchar"}, {"a_decimal8", "a_decimal64"}, {"a_decimal32", "a_decimal256"},
                        {"a_decimal16", "a_int"}, {"a_decimal128", "a_decimal16::string"}, {"a_date", "ts"}, {"a_date", "a_varchar"},
                        {"a_uuid", "a_string"}, {"a_ipv4", "a_varchar"}, {"a_long256", "a_string"},
                        {"a_boolean", "a_int"}, {"a_array", "a_double"}, {"a_array", "a_varchar"}
                }) {
                    assertSetRowsMatchLegacy("SELECT " + pair[0] + " FROM all_types " + operation + " SELECT " + pair[1] + " FROM other");
                    assertSetRowsMatchLegacy("SELECT " + pair[1] + " FROM other " + operation + " SELECT " + pair[0] + " FROM all_types");
                }
                assertBatchFailsLikeLegacy("SELECT a_decimal128 FROM all_types " + operation + " SELECT a_string FROM other", "inconvertible value");
            }
        });
    }

    @Test
    public void testSetOperationLargeInputsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE big1 AS (SELECT x % 40_000 k, (x % 997)::int m, rnd_varchar(1, 8, 1) v, timestamp_sequence('2024-01-01', 10_000_000) ts FROM long_sequence(60_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE big2 AS (SELECT (x * 3) % 50_000 k, (x % 991)::int m, rnd_varchar(1, 8, 1) v, timestamp_sequence('2024-01-01T00:00:05', 7_000_000) ts FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String[] queries = {
                    "SELECT k FROM big1 UNION SELECT k FROM big2",
                    "SELECT k FROM big1 EXCEPT SELECT k FROM big2",
                    "SELECT k FROM big1 EXCEPT ALL SELECT k FROM big2",
                    "SELECT k FROM big1 INTERSECT SELECT k FROM big2",
                    "SELECT k FROM big2 INTERSECT ALL SELECT k FROM big1",
                    "SELECT m, v FROM big1 UNION SELECT m, v FROM big2",
                    "SELECT m, v FROM big1 INTERSECT SELECT m, v FROM big2",
                    "SELECT k, m FROM big1 UNION ALL SELECT k, m FROM big2",
                    "SELECT k, v, ts FROM big1 UNION ALL SELECT k, v, ts FROM big2 ORDER BY ts",
                    "SELECT k, ts FROM big2 UNION ALL SELECT k, ts FROM big1 WHERE k % 3 = 0 ORDER BY ts",
                    "SELECT count() c, count_distinct(k) d FROM (SELECT k FROM big1 UNION SELECT k FROM big2)"
            };
            for (String sql : queries) {
                assertSetRowsMatchLegacy(sql);
            }
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                for (String sql : queries) {
                    assertSetRowsMatchLegacy(sql);
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testSetOperationNullsDuplicatesAndEmptyBranches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, s SYMBOL, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b (k INT, s SYMBOL, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO a VALUES
                    (1, 'x', 'p', '2024-01-01T00:00:00.000000Z'),
                    (1, 'x', 'p', '2024-01-01T01:00:00.000000Z'),
                    (NULL, NULL, NULL, '2024-01-01T02:00:00.000000Z'),
                    (NULL, NULL, NULL, '2024-01-01T03:00:00.000000Z'),
                    (2, 'y', '', '2024-01-02T00:00:00.000000Z'),
                    (3, 'z', 'q', '2024-01-02T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO b VALUES
                    (4, 'w', 'r', '2024-01-01T00:30:00.000000Z'),
                    (2, 'y', '', '2024-01-01T01:30:00.000000Z'),
                    (NULL, NULL, NULL, '2024-01-01T02:30:00.000000Z'),
                    (2, 'y', '', '2024-01-02T00:30:00.000000Z')
                    """);
            final String header = "k\ts\tv\tn\n";
            final String a1 = "1\tx\tp\tfalse\n";
            final String aNull = "null\t\t\ttrue\n";
            final String a2 = "2\ty\t\tfalse\n";
            final String a3 = "3\tz\tq\tfalse\n";
            final String b4 = "4\tw\tr\tfalse\n";
            final String[][] cases = {
                    {"a", "UNION", "b", a1 + aNull + a2 + a3 + b4},
                    {"a", "UNION ALL", "b", a1 + a1 + aNull + aNull + a2 + a3 + b4 + a2 + aNull + a2},
                    {"a", "EXCEPT", "b", a1 + a3},
                    {"a", "EXCEPT ALL", "b", a1 + a1 + a3},
                    {"a", "INTERSECT", "b", aNull + a2},
                    {"a", "INTERSECT ALL", "b", aNull + aNull + a2},
                    {"b", "UNION", "a", b4 + a2 + aNull + a1 + a3},
                    {"b", "EXCEPT", "a", b4},
                    {"b", "EXCEPT ALL", "a", b4},
                    {"b", "INTERSECT", "a", a2 + aNull},
                    {"b", "INTERSECT ALL", "a", a2 + aNull + a2},
                    {"a", "UNION", "a", a1 + aNull + a2 + a3},
                    {"a", "EXCEPT", "a", ""},
                    {"a", "INTERSECT ALL", "a", a1 + a1 + aNull + aNull + a2 + a3},
                    {"a WHERE k > 10", "UNION", "b", b4 + a2 + aNull},
                    {"a WHERE k > 10", "UNION ALL", "b WHERE k > 10", ""},
                    {"a WHERE k > 10", "EXCEPT", "b", ""},
                    {"a", "EXCEPT", "b WHERE k > 10", a1 + aNull + a2 + a3},
                    {"a", "EXCEPT ALL", "b WHERE k > 10", a1 + a1 + aNull + aNull + a2 + a3},
                    {"a", "INTERSECT", "b WHERE k > 10", ""},
                    {"a", "INTERSECT ALL", "b WHERE k > 10", ""},
                    {"a WHERE k = 3", "INTERSECT ALL", "a", a3},
                    {"a WHERE k = 3", "EXCEPT", "b", a3},
                    {"a WHERE k = 3", "UNION", "a WHERE k = 3", a3}
            };
            for (String[] c : cases) {
                final String sql = "SELECT k, s, v, v IS NULL n FROM (SELECT k, s, v FROM " + c[0] + " " + c[1] + " SELECT k, s, v FROM " + c[2] + ")";
                assertBatch(sql, header + c[3], null);
            }

            // a NULL literal has the type NULL, which the set operation casts to the type of the other branch
            final String literals = "SELECT a, b, b IS NULL n FROM (SELECT 1 a, NULL b FROM long_sequence(2) %s SELECT 2, 'x' FROM long_sequence(1))";
            assertBatch(String.format(literals, "UNION ALL"), "a\tb\tn\n1\t\ttrue\n1\t\ttrue\n2\tx\tfalse\n", null);
            assertBatch(String.format(literals, "UNION"), "a\tb\tn\n1\t\ttrue\n2\tx\tfalse\n", null);
            assertBatch(String.format(literals, "EXCEPT ALL"), "a\tb\tn\n1\t\ttrue\n1\t\ttrue\n", null);
            assertBatch(String.format(literals, "INTERSECT"), "a\tb\tn\n", null);
            assertBatch("SELECT b, b IS NULL n FROM (SELECT 'x' b FROM long_sequence(2) INTERSECT ALL SELECT NULL FROM long_sequence(1) UNION ALL SELECT 'x' FROM long_sequence(1))", "b\tn\nx\tfalse\n", null);
            for (String sql : new String[]{
                    "SELECT NULL n, x FROM long_sequence(3)",
                    "SELECT * FROM (SELECT NULL n, x FROM long_sequence(3)) LIMIT -2",
                    "SELECT NULL b FROM long_sequence(2) UNION SELECT NULL FROM long_sequence(2)",
                    "SELECT x, NULL b FROM long_sequence(3) INTERSECT ALL SELECT x, NULL FROM long_sequence(2)",
                    "SELECT n, count() c FROM (SELECT NULL n, x FROM long_sequence(3))"
            }) {
                // the cursor comparison has no NULL type
                final StringSink expected = new StringSink();
                printSql(sql, expected);
                assertBatch(sql, expected.toString(), null);
            }
            assertBatchFailsLikeLegacy("SELECT NULL n, x FROM long_sequence(3) ORDER BY n", "column type is not supported for order by: NULL");
        });
    }

    @Test
    public void testSetOperationOverEmptyLeft() throws Exception {
        // the rows of an INTERSECT or EXCEPT come from its left input, so the batch engine reads none of the right input
        // where the left one is empty, whose errors then fail no query, as legacy's do
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE empty_left (x LONG)");
            execute("CREATE TABLE right_rows AS (SELECT x FROM long_sequence(10))");
            for (String operation : new String[]{"INTERSECT", "INTERSECT ALL", "EXCEPT", "EXCEPT ALL"}) {
                final String sql = "SELECT x FROM empty_left " + operation + " SELECT x FROM right_rows WHERE test_fault()";
                for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                    sqlExecutionContext.setQueryEngine(queryEngine);
                    try (RecordCursorFactory factory = select(sql)) {
                        TestFaultFunctionFactory.armToFailAfter(3);
                        if (queryEngine == QueryEngine.LEGACY) {
                            assertFactoryFails(factory, "test_fault: injected failure");
                            TestFaultFunctionFactory.disarm();
                        }
                        assertFactory("x\n", factory);
                    } finally {
                        TestFaultFunctionFactory.disarm();
                        sqlExecutionContext.setQueryEngine(previousEngine);
                    }
                }
            }
        });
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE empty_probe (x LONG)", context);
            engine.execute("CREATE TABLE built_rows AS (SELECT x FROM long_sequence(10_000))", context);
            for (String operation : new String[]{"INTERSECT", "EXCEPT"}) {
                final String sql = "SELECT count() FROM (SELECT x FROM empty_probe " + operation + " SELECT x FROM built_rows WHERE test_fault())";
                for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    final QueryEngine previousEngine2 = context.getQueryEngine();
                    context.setQueryEngine(queryEngine);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        TestFaultFunctionFactory.armToFailAfter(3);
                        if (queryEngine == QueryEngine.LEGACY) {
                            try {
                                count(factory, context);
                                Assert.fail("expected the right input to fail");
                            } catch (CairoException e) {
                                TestUtils.assertContains(e.getFlyweightMessage(), "test_fault: injected failure");
                            }
                            TestFaultFunctionFactory.disarm();
                        }
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(0, cursor.getRecord().getLong(0));
                            Assert.assertFalse(cursor.hasNext());
                        }
                    } finally {
                        TestFaultFunctionFactory.disarm();
                        context.setQueryEngine(previousEngine2);
                    }
                }
            }
        });
    }

    @Test
    public void testSetOperationPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (k INT, s SYMBOL, g LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r (k INT, s SYMBOL, g LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT k FROM l UNION SELECT k FROM r", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Group By       |       |       1 |
                    |  1 | └─Union All    |       |       1 |
                    |  2 |   ├─Table Scan | l     |       1 |
                    |  3 |   └─Table Scan | r     |       1 |
                    -----------------------------------------

                      0 - keys: [k]
                          values: []
                    """);
            assertExplain("SELECT k FROM l UNION ALL SELECT k FROM r", """
                    ---------------------------------------
                    | Id | Operation    | Table | Workers |
                    ---------------------------------------
                    |  0 | Union All    |       |       1 |
                    |  1 | ├─Table Scan | l     |       1 |
                    |  2 | └─Table Scan | r     |       1 |
                    ---------------------------------------
                    """);
            assertExplain("SELECT k FROM l EXCEPT SELECT k FROM r", """
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |  0 | Group By         |       |       1 |
                    |* 1 | └─Hash Anti Join |       |       1 |
                    |  2 |   ├─Table Scan   | l     |       1 |
                    |  3 |   └─Hash Build   |       |       1 |
                    |  4 |     └─Table Scan | r     |       1 |
                    -------------------------------------------

                      0 - keys: [k]
                          values: []
                      1 - condition: k = right.k

                    Note
                      - operation 3 keeps the keys of its rows
                    """);
            assertExplain("SELECT k FROM l EXCEPT ALL SELECT g FROM r", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |* 0 | Hash Anti Join |       |       1 |
                    |  1 | ├─Projection   |       |       1 |
                    |  2 | │ └─Table Scan | l     |       1 |
                    |  3 | └─Hash Build   |       |       1 |
                    |  4 |   └─Table Scan | r     |       1 |
                    -----------------------------------------

                      0 - condition: k = right.g
                      1 - columns: [k::LONG AS k]

                    Note
                      - operation 3 keeps the keys of its rows
                    """);
            assertExplain("SELECT k, ts FROM l INTERSECT SELECT k, ts FROM r", """
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |  0 | Distinct         |       |       1 |
                    |* 1 | └─Hash Semi Join |       |       1 |
                    |  2 |   ├─Table Scan   | l     |       1 |
                    |  3 |   └─Hash Build   |       |       1 |
                    |  4 |     └─Table Scan | r     |       1 |
                    -------------------------------------------

                      1 - condition: k = right.k AND ts = right.ts

                    Note
                      - operation 3 keeps the keys of its rows
                      - output ordered by ts
                    """);
            assertExplain("SELECT k FROM l INTERSECT ALL SELECT k FROM r WHERE k > 1", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |* 0 | Hash Semi Join |       |       1 |
                    |  1 | ├─Table Scan   | l     |       1 |
                    |  2 | └─Hash Build   |       |       1 |
                    |* 3 |   └─Table Scan | r     |       1 |
                    -----------------------------------------

                      0 - condition: k = right.k
                      3 - filter: k > 1

                    Note
                      - operation 2 keeps the keys of its rows
                    """);
            assertExplain("SELECT s, k FROM l UNION ALL SELECT s, g FROM r", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |  0 | Union All      |       |       1 |
                    |  1 | ├─Projection   |       |       1 |
                    |  2 | │ └─Table Scan | l     |       1 |
                    |  3 | └─Projection   |       |       1 |
                    |  4 |   └─Table Scan | r     |       1 |
                    -----------------------------------------

                      1 - columns: [s::SYMBOL, k::LONG]
                      3 - columns: [s::SYMBOL, g]
                    """);
            assertExplain("SELECT k, ts FROM l UNION ALL SELECT k, ts FROM r ORDER BY ts", """
                    ------------------------------------------
                    | Id | Operation       | Table | Workers |
                    ------------------------------------------
                    |  0 | Merge Union All |       |       1 |
                    |  1 | ├─Table Scan    | l     |       1 |
                    |  2 | └─Table Scan    | r     |       1 |
                    ------------------------------------------

                      0 - order: ts

                    Note
                      - output ordered by ts
                    """);
            assertExplain("SELECT k, ts FROM l UNION ALL (SELECT * FROM ((SELECT x::int k, (x * 600_000_000)::timestamp ts FROM long_sequence(30)) TIMESTAMP(ts)) ORDER BY ts DESC LIMIT 5) ORDER BY ts", """
                    ----------------------------------------------------------
                    | Id | Operation               | Table         | Workers |
                    ----------------------------------------------------------
                    |  0 | Merge Union All         |               |       1 |
                    |  1 | ├─Table Scan            | l             |       1 |
                    |  2 | └─Sort                  |               |       1 |
                    |  3 |   └─Top K               |               |       1 |
                    |  4 |     └─Projection        |               |       1 |
                    |  5 |       └─Projection      |               |       1 |
                    |  6 |         └─Function Scan | long_sequence |       1 |
                    ----------------------------------------------------------

                      0 - order: ts
                      2 - keys: [ts]
                      3 - keys: [ts desc]
                          limit: 5
                      4 - columns: [k, ts]
                      5 - columns: [x::INT AS k, (x * 600000000)::TIMESTAMP AS ts]
                      6 - count: 30

                    Note
                      - output ordered by ts
                    """);
            assertExplain("(FORMAT ALL) SELECT k FROM l EXCEPT ALL SELECT g FROM r", """
                    -----------------------------------------
                    | Id | Operation      | Table | Workers |
                    -----------------------------------------
                    |* 0 | Hash Anti Join |       |       1 |
                    |  1 | ├─Projection   |       |       1 |
                    |  2 | │ └─Table Scan | l     |       1 |
                    |  3 | └─Hash Build   |       |       1 |
                    |  4 |   └─Table Scan | r     |       1 |
                    -----------------------------------------

                      0 - condition: k = right.g
                          output: [k LONG]
                      1 - columns: [k::LONG AS k]
                          output: [k LONG]
                      2 - output: [k INT]
                      3 - output: [g LONG]
                      4 - output: [g LONG]

                    Note
                      - operation 3 keeps the keys of its rows
                    """);
        });
    }

    @Test
    public void testSortBucketsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            setProperty(PropertyKey.CAIRO_SQL_SORT_ENCODED_PARALLEL_THRESHOLD, 100);
            // a boolean key leaves buckets that split down to the slot word; wider keys span several words
            for (String keys : new String[]{
                    "a_int", "a_boolean DESC", "a_long, a_uuid DESC", "a_long256", "a_decimal256, a_short",
                    "a_symbol, a_string", "a_varchar DESC", "a_char, a_varchar"
            }) {
                assertBatchMatchesLegacy("SELECT * FROM all_types ORDER BY " + keys, null);
            }
            // keys equal in their prefix words, which only the native routine compares further
            assertBatchMatchesLegacy("SELECT 'a long shared key prefix ' || a_int k, a_long FROM all_types ORDER BY k, a_long", null);
            assertBatchMatchesLegacy("SELECT * FROM all_types ORDER BY a_varchar LIMIT 3_000", null);
            assertBatchMatchesLegacy("SELECT * FROM all_types ORDER BY a_long LIMIT -3_000", null);
        });
    }

    @Test
    public void testSortByEveryKeyTypeMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            for (String column : SORT_KEY_COLUMNS) {
                assertBatchMatchesLegacy("SELECT * FROM all_types ORDER BY " + column, null);
                assertBatchMatchesLegacy("SELECT * FROM all_types ORDER BY " + column + " DESC", null);
            }
            assertBatchMatchesLegacy("SELECT * FROM all_types ORDER BY a_boolean, a_symbol DESC, a_varchar, a_int DESC", null);
            assertBatchMatchesLegacy("SELECT * FROM all_types ORDER BY a_geobyte, a_char DESC, a_decimal128, a_ipv4", null);
            assertBatchMatchesLegacy("SELECT * FROM all_types ORDER BY a_byte DESC, ts", null);
        });
    }

    @Test
    public void testSortCancellation() throws Exception {
        // the test trips each check in turn by its count, to which the owner adds a check each time it waits for a driver
        // that waits for an asynchronous read
        readOnTheDriver();
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            setProperty(PropertyKey.CAIRO_SQL_SORT_ENCODED_PARALLEL_THRESHOLD, 1_000);
            final String sql = "SELECT * FROM all_types ORDER BY a_varchar, a_int";
            final StringSink expected = new StringSink();
            printSql(sql, expected);
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                long cancelledEmissions = 0;
                boolean isEndCancelled = false;
                // trips at each check in turn: in the scan, in the sort, while it emits and before the end
                for (int cancelAt = 1; ; cancelAt++) {
                    final int[] checkCount = {0};
                    final int checkToCancel = cancelAt;
                    ((SqlExecutionContextImpl) sqlExecutionContext).with(new AtomicBooleanCircuitBreaker(engine) {
                        @Override
                        public void statefulThrowExceptionIfTrippedNoThrottle() {
                            if (++checkCount[0] == checkToCancel) {
                                cancel();
                            }
                            super.statefulThrowExceptionIfTrippedNoThrottle();
                        }
                    });
                    long rowCount = 0;
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        while (cursor.hasNext()) {
                            rowCount++;
                        }
                        Assert.assertEquals(10_000, rowCount);
                        break;
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isInterruption());
                        // only the last check, before the end is reported, follows the last row
                        Assert.assertFalse(isEndCancelled);
                        isEndCancelled = rowCount == 10_000;
                        if (rowCount > 0 && !isEndCancelled) {
                            cancelledEmissions++;
                        }
                    }
                }
                Assert.assertTrue(cancelledEmissions > 0);
                Assert.assertTrue(isEndCancelled);
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                assertFactory(expected, factory);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            }
        });
    }

    @Test
    public void testSortColumnTopsAndParquetMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(3_000, "HOUR");
            execute("CREATE TABLE tops AS (SELECT ts, a_int FROM all_types WHERE ts < '2024-01-01T03') TIMESTAMP(ts) PARTITION BY HOUR");
            execute("ALTER TABLE tops ADD COLUMN a_varchar VARCHAR");
            execute("ALTER TABLE tops ADD COLUMN a_string STRING");
            execute("ALTER TABLE tops ADD COLUMN a_symbol SYMBOL");
            execute("ALTER TABLE tops ADD COLUMN a_double DOUBLE");
            execute("ALTER TABLE tops ADD COLUMN a_uuid UUID");
            execute("INSERT INTO tops SELECT ts, a_int, a_varchar, a_string, a_symbol, a_double, a_uuid FROM all_types WHERE ts >= '2024-01-01T03'");
            execute("ALTER TABLE tops CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T02' OR ts IN '2024-01-01T04' OR ts IN '2024-01-01T06'");
            assertParquetPartitions("tops", 4);
            for (String keys : new String[]{"a_varchar", "a_string DESC", "a_symbol, a_int", "a_double DESC", "a_uuid", "a_varchar, a_double LIMIT 50"}) {
                assertBatchMatchesLegacy("SELECT * FROM tops ORDER BY " + keys, null);
            }
            execute("ALTER TABLE all_types CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T05'");
            assertParquetPartitions("all_types", 5);
            for (String keys : new String[]{"a_varchar", "a_string DESC", "a_symbol, a_long256", "a_decimal64", "a_varchar DESC LIMIT 20"}) {
                assertBatchMatchesLegacy("SELECT a_int, a_varchar, a_string, a_symbol, a_long256, a_decimal64, a_binary, a_array FROM all_types ORDER BY " + keys, null);
            }
        });
    }

    @Test
    public void testSortElidedByScanOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 3),
                    ('2024-01-01T00:00:00.000000Z', 1),
                    ('2024-01-02T00:00:00.000000Z', 2),
                    ('2024-01-03T00:00:00.000000Z', NULL)
                    """);
            assertBatch(
                    "SELECT * FROM t ORDER BY ts",
                    """
                            ts\ta
                            2024-01-01T00:00:00.000000Z\t3
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-02T00:00:00.000000Z\t2
                            2024-01-03T00:00:00.000000Z\tnull
                            """,
                    "ts"
            );
            assertBatch(
                    "SELECT * FROM t ORDER BY ts, a",
                    """
                            ts\ta
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-01T00:00:00.000000Z\t3
                            2024-01-02T00:00:00.000000Z\t2
                            2024-01-03T00:00:00.000000Z\tnull
                            """,
                    "ts"
            );
            assertExplain("SELECT * FROM t ORDER BY ts", """
                            -------------------------------------
                            | Id | Operation  | Table | Workers |
                            -------------------------------------
                            |  0 | Table Scan | t     |       1 |
                            -------------------------------------

                            Note
                              - output ordered by ts
                            """);
        });
    }

    @Test
    public void testSortEmptyTableSingleRowAndNullKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            for (String suffix : new String[]{"", " LIMIT 3", " LIMIT -3", " LIMIT 1, 3"}) {
                assertBatch("SELECT a, v FROM t ORDER BY v DESC, a" + suffix, "a\tv\n", null);
            }
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 7, 'x')");
            for (String suffix : new String[]{"", " LIMIT 3", " LIMIT -3"}) {
                assertBatch("SELECT a, v FROM t ORDER BY v DESC, a" + suffix, "a\tv\n7\tx\n", null);
            }
            assertBatch("SELECT a, v FROM t ORDER BY a LIMIT 1, 3", "a\tv\n", null);
            assertBatch("SELECT a, v FROM t ORDER BY a LIMIT 0", "a\tv\n", null);
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T01:00:00.000000Z', NULL, NULL),
                    ('2024-01-01T02:00:00.000000Z', NULL, NULL),
                    ('2024-01-02T00:00:00.000000Z', NULL, NULL)
                    """);
            // NULL keys only: the order of the input
            assertBatch(
                    "SELECT ts, a, v FROM t WHERE a IS NULL ORDER BY a DESC, v",
                    """
                            ts\ta\tv
                            2024-01-01T01:00:00.000000Z\tnull\t
                            2024-01-01T02:00:00.000000Z\tnull\t
                            2024-01-02T00:00:00.000000Z\tnull\t
                            """,
                    null
            );
            assertBatch(
                    "SELECT ts, a, v FROM t WHERE a IS NULL ORDER BY v LIMIT -2",
                    """
                            ts\ta\tv
                            2024-01-01T02:00:00.000000Z\tnull\t
                            2024-01-02T00:00:00.000000Z\tnull\t
                            """,
                    null
            );
        });
    }

    @Test
    public void testSortKeepsRecordColumns() throws Exception {
        // the rows of a cursor call in a SELECT list are one RECORD column, which a sort keeps as any other; legacy sorts
        // the fields instead, as it keeps no RECORD
        final String[] inputs = {
                "SELECT x, k, pg_catalog.pg_class() r FROM a",
                // the readers of these rows compute them
                "SELECT x + 1 x, k, pg_catalog.pg_class() r FROM a LIMIT 3_000"
        };
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (engine, compiler, context) -> {
                engine.execute("CREATE TABLE a AS (SELECT x, x * 7_919 % 1_000 k FROM long_sequence(5_000))", context);
                for (String input : inputs) {
                    for (String order : new String[]{"k", "k DESC, x", "k LIMIT 7", "k DESC LIMIT -7", "k, x LIMIT 1_000, 2_900"}) {
                        final String sql = "SELECT x, k, (r).oid n, (r).relnamespace m FROM (SELECT * FROM (" + input + ") ORDER BY " + order + ")";
                        final String fields = "SELECT x, k, n, m FROM (SELECT x, k, (r).oid n, (r).relnamespace m FROM (" + input + ")) ORDER BY " + order;
                        if (workers > 1) {
                            TestUtils.assertContains(sql, explainBatch(compiler, context, sql), order.contains("LIMIT") ? "Top K" : "Partial Sort");
                        }
                        TestUtils.assertEquals(sql, printRows(compiler, context, fields, QueryEngine.LEGACY), printRows(compiler, context, sql, QueryEngine.BATCH));
                    }
                }
                engine.execute("DROP TABLE a", context);
            });
        }
    }

    @Test
    public void testSortKeepsTextArrayColumns() throws Exception {
        // a sort keeps the text[] of a function as any other column, on one driver and on 4
        final String rows = "SELECT i % 3_000 k, support_text_array(i) a, ts FROM pt";
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (engine, compiler, context) -> {
                engine.execute("CREATE TABLE pt AS (SELECT CASE WHEN x % 4 = 0 THEN NULL ELSE x::INT END i, timestamp_sequence(0, 1_000_000) ts"
                        + " FROM long_sequence(9_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
                registerSupportSourceFunctions(engine, new SupportSourceHooks());
                try {
                    for (String input : new String[]{rows, rows + " LIMIT 5_000", rows + " WHERE i < 3_000 LATEST ON ts PARTITION BY i"}) {
                        for (String order : new String[]{"k", "k DESC", "k LIMIT 7", "k LIMIT -7", "k, ts LIMIT 1_000, 2_100"}) {
                            final String sql = "SELECT k, support_text_length(a) n, a, ts FROM (SELECT * FROM (" + input + ") ORDER BY " + order + ")";
                            TestUtils.assertEquals(sql, printRows(compiler, context, sql, QueryEngine.LEGACY), printRows(compiler, context, sql, QueryEngine.BATCH));
                        }
                    }
                } finally {
                    unregisterSupportSourceFunctions(engine);
                }
                engine.execute("DROP TABLE pt", context);
            });
        }
    }

    @Test
    public void testSortKeysEqualInPrefixMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE p (v VARCHAR, s STRING, sym SYMBOL, i INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO p VALUES
                    ('shared prefix of many bytes, then b', 'shared prefix of many bytes, then b', 'shared prefix of many bytes, then b', 1, '2024-01-01T00:00:00.000000Z'),
                    ('shared prefix of many bytes, then a', 'shared prefix of many bytes, then a', 'shared prefix of many bytes, then a', 2, '2024-01-01T01:00:00.000000Z'),
                    ('shared prefix of many bytes', 'shared prefix of many bytes', 'shared prefix of many bytes', 3, '2024-01-01T02:00:00.000000Z'),
                    ('shared prefix of many bytes, then é', 'shared prefix of many bytes, then é', 'shared prefix of many bytes, then é', 4, '2024-01-01T03:00:00.000000Z'),
                    (NULL, NULL, NULL, 5, '2024-01-01T04:00:00.000000Z'),
                    ('shared prefix of many bytes, then a', 'shared prefix of many bytes, then a', 'shared prefix of many bytes, then a', 6, '2024-01-02T00:00:00.000000Z'),
                    ('', '', '', 7, '2024-01-02T01:00:00.000000Z'),
                    ('shared prefix of many bytes, then 😀', 'shared prefix of many bytes, then 😀', 'shared prefix of many bytes, then 😀', 8, '2024-01-02T02:00:00.000000Z'),
                    ('shared', 'shared', 'shared', 9, '2024-01-02T03:00:00.000000Z'),
                    (NULL, NULL, NULL, 10, '2024-01-02T04:00:00.000000Z')
                    """);
            // NULL first, then the empty value, and UTF-8 bytes or UTF-16 code units in order; equal keys in input order
            for (String key : new String[]{"v", "s", "sym"}) {
                assertBatch(
                        "SELECT i FROM p ORDER BY " + key,
                        "i\n5\n10\n7\n9\n3\n2\n6\n1\n4\n8\n",
                        null
                );
                assertBatch(
                        "SELECT i FROM p ORDER BY " + key + " DESC",
                        "i\n8\n4\n1\n2\n6\n3\n9\n7\n5\n10\n",
                        null
                );
                assertBatch("SELECT i FROM p ORDER BY " + key + " LIMIT 7", "i\n5\n10\n7\n9\n3\n2\n6\n", null);
                assertBatch("SELECT i FROM p ORDER BY " + key + " LIMIT -4", "i\n6\n1\n4\n8\n", null);
            }
            for (String keys : new String[]{"v, i DESC", "i % 2, v DESC", "s DESC, sym", "sym, v LIMIT 5", "v, s LIMIT -5"}) {
                assertBatchMatchesLegacy("SELECT * FROM p ORDER BY " + keys, null);
            }
        });
    }

    @Test
    public void testSortNullOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE n (i INT, l LONG, d DOUBLE, f FLOAT, v VARCHAR, s SYMBOL, u UUID, ip IPv4, g GEOHASH(4c), id INT)");
            execute("""
                    INSERT INTO n VALUES
                    (1, 1, 1.5, 1.5, 'b', 'b', '00000000-0000-0000-0000-000000000002', '10.0.0.2', #s00c, 1),
                    (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 2),
                    (-1, -1, -1.5, -1.5, '', 'a', '00000000-0000-0000-0000-000000000001', '10.0.0.1', #s00b, 3),
                    (NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 4)
                    """);
            // NULL is the smallest value for every type, including floating-point NaN
            for (String key : new String[]{"i", "l", "d", "f", "v", "s", "u", "ip", "g"}) {
                assertBatch("SELECT id FROM n ORDER BY " + key, "id\n2\n4\n3\n1\n", null);
                assertBatch("SELECT id FROM n ORDER BY " + key + " DESC", "id\n1\n3\n2\n4\n", null);
                assertBatch("SELECT id FROM n ORDER BY " + key + " NULLS LAST", "id\n3\n1\n2\n4\n", null);
                assertBatch("SELECT id FROM n ORDER BY " + key + " DESC NULLS FIRST", "id\n2\n4\n1\n3\n", null);
                assertBatchMatchesLegacy("SELECT * FROM n ORDER BY " + key, null);
                assertBatchMatchesLegacy("SELECT * FROM n ORDER BY " + key + " DESC", null);
                assertBatchMatchesLegacy("SELECT * FROM n ORDER BY " + key + " NULLS LAST", null);
                assertBatchMatchesLegacy("SELECT * FROM n ORDER BY " + key + " DESC NULLS FIRST", null);
            }
        });
    }

    @Test
    public void testSortOverFilterAndProjectionMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            assertBatchMatchesLegacy("SELECT a_int + 1 AS b, a_varchar FROM all_types WHERE a_boolean ORDER BY b DESC, a_varchar", null);
            assertBatchMatchesLegacy("SELECT a_symbol, a_long, a_varchar FROM all_types ORDER BY 2, 1 DESC", null);
            assertBatchMatchesLegacy("SELECT a_varchar, ts FROM all_types ORDER BY a_int, a_short DESC", null);
            assertBatchMatchesLegacy("SELECT a_varchar, a_long FROM all_types WHERE a_int > 0 ORDER BY a_int % 7, length(a_varchar) DESC, a_long", null);
            assertBatchMatchesLegacy("SELECT * FROM (SELECT a_int, a_symbol, a_varchar FROM all_types ORDER BY a_symbol, a_varchar) WHERE a_int > 100", null);
            assertBatchMatchesLegacy("SELECT a_symbol, a_int * 2 AS c FROM (SELECT * FROM all_types ORDER BY a_int DESC, a_symbol LIMIT 1_000) WHERE a_boolean", null);
            assertBatchMatchesLegacy("SELECT a_int - 1 AS c, a_varchar FROM all_types WHERE a_long > 0 ORDER BY a_string DESC LIMIT 5, 50", null);
            assertBatchMatchesLegacy("WITH s AS (SELECT a_int, a_varchar FROM all_types ORDER BY a_varchar LIMIT 200) SELECT a_varchar FROM s WHERE a_int < 0", null);
            assertBatchMatchesLegacy("SELECT * FROM (SELECT * FROM all_types ORDER BY a_int LIMIT 300) ORDER BY a_symbol DESC, a_string", null);
        });
    }

    @Test
    public void testSortPayloadFollowsProjectedInputRandomAccess() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sort_rows (txt STRING, id INT, g INT)");
            execute("INSERT INTO sort_rows VALUES ('bad', 2, 1), ('7', 1, 1), ('9', 3, 0)");
            final String order = " FROM sort_rows ORDER BY g DESC, id";
            final String repeatable = "SELECT g, id, txt::INT AS v" + order;
            final String sequence = "SELECT g, id, timestamp_sequence(0, 1)::LONG AS v" + order;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final String deferred = "computes the rows the sort below it emits";
                TestUtils.assertContains(explainBatch(compiler, sqlExecutionContext, repeatable), deferred);
                Assert.assertFalse(explainBatch(compiler, sqlExecutionContext, sequence).contains(deferred));
            }
            assertBatch(repeatable + " LIMIT 1", "g\tid\tv\n1\t1\t7\n", null);
            assertBatch(sequence, "g\tid\tv\n1\t1\t1\n1\t2\t0\n0\t3\t2\n", null);
        });
    }

    @Test
    public void testSortPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            assertExplain("SELECT a, v FROM t WHERE a > 0 ORDER BY v DESC, a", """
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Sort         |       |       1 |
                            |* 1 | └─Table Scan | t     |       1 |
                            ---------------------------------------

                              0 - keys: [v desc, a]
                              1 - filter: a > 0
                                  read after filter: v
                            """);
            assertExplain("SELECT a + 1 AS b, v FROM t ORDER BY b LIMIT 3", """
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Top K          |       |       1 |
                            |  1 | └─Projection   |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------

                              0 - keys: [b]
                                  limit: 3
                              1 - columns: [a + 1 AS b, v]
                            """);
            assertExplain("SELECT a, v FROM t ORDER BY a DESC LIMIT 2, 5", """
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Top K        |       |       1 |
                            |  1 | └─Table Scan | t     |       1 |
                            ---------------------------------------

                              0 - keys: [a desc]
                                  limit: 2, 5
                            """);
        });
    }

    @Test
    public void testSortReusesFactoryAfterNewDataAndBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 2, 'b'), ('2024-01-02T00:00:00.000000Z', 1, 'c')");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            bindVariableService.clear();
            bindVariableService.setLong(0, 2);
            try (
                    RecordCursorFactory sort = select("SELECT a, v FROM t ORDER BY v DESC");
                    RecordCursorFactory topK = select("SELECT a, v FROM t ORDER BY a LIMIT $1")
            ) {
                assertFactory("a\tv\n1\tc\n2\tb\n", sort);
                assertFactory("a\tv\n1\tc\n2\tb\n", topK);
                execute("INSERT INTO t VALUES ('2024-01-03T00:00:00.000000Z', 0, 'a'), ('2024-01-04T00:00:00.000000Z', 3, 'd')");
                assertFactory("a\tv\n3\td\n1\tc\n2\tb\n0\ta\n", sort);
                assertFactory("a\tv\n0\ta\n1\tc\n", topK);
                bindVariableService.setLong(0, -3);
                assertFactory("a\tv\n1\tc\n2\tb\n3\td\n", topK);
                bindVariableService.setLong(0, 0);
                assertFactory("a\tv\n", topK);
            }
        });
    }

    @Test
    public void testSortTextShapesMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            // texts of any length, in order, in the opposite one, in stretches, few of them, most of them equal, and texts
            // that begin alike: each differs from the rest further on, or all of them only after a long stretch
            execute("""
                    CREATE TABLE t AS (
                        SELECT x,
                            rnd_str(1, 70, 5) random,
                            lpad(x::STRING, 30, '0') sorted,
                            lpad((20_000 - x)::STRING, 30, '0') reversed,
                            lpad((x % 3_000)::STRING, 30, '0') stretches,
                            'https://a.host/path?id=' || x * 7_919 % 50 few,
                            CASE WHEN x % 10 = 0 THEN rnd_str(1, 40, 0) ELSE 'the same' END skewed,
                            rpad('a', (x * 7_919 % 500)::INT * 16 + 1, 'a') || 'b' steps
                        FROM long_sequence(20_000)
                    )
                    """);
            for (String column : new String[]{"random", "sorted", "reversed", "stretches", "few", "skewed", "steps"}) {
                for (String key : new String[]{column, column + "::VARCHAR"}) {
                    assertBatchMatchesLegacy("SELECT x FROM t ORDER BY " + key, null);
                    assertBatchMatchesLegacy("SELECT x FROM t ORDER BY " + key + " DESC", null);
                    assertBatchMatchesLegacy("SELECT x FROM t ORDER BY " + key + " LIMIT 100", null);
                }
            }
            assertBatchMatchesLegacy("SELECT x FROM (SELECT x, rpad('a', 1_000_000 + (x % 3)::INT, 'a') || x % 5 k FROM long_sequence(20)) ORDER BY k", null);
        });
    }

    @Test
    public void testSortTiesAfterBackwardScan() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t as (select x id, (x % 2)::int k, x::timestamp ts from long_sequence(8)) timestamp(ts)");
            final String backward = " from (select * from t order by ts desc limit 6) order by k";
            assertBatch("select id" + backward, "id\n4\n6\n8\n3\n5\n7\n", null);
            assertBatch("select id" + backward + " limit 2", "id\n4\n6\n", null);
            assertBatchMatchesLegacy("select id from (select * from t order by ts desc limit 6) order by k + rnd_int(0,7,0) * 0");
            execute("create table days as (select x id, (x % 2)::int k, (x * 86400000000L)::timestamp ts from long_sequence(8)) timestamp(ts) partition by day");
            assertBatch("select id from (select * from days order by ts desc limit 6) order by k limit 2", "id\n8\n6\n", null);
            execute("create table large as (select x id, (x % 3)::int k, x::timestamp ts from long_sequence(12003)) timestamp(ts)");
            final String filtered = " from (select id, k, ts from large where id % 5 <> 0 order by ts desc limit 10000)";
            for (String limit : new String[]{"", " limit 2", " limit -3", " limit 4,17"}) {
                assertBatchMatchesLegacy("select id, k + 10 key" + filtered + " order by key" + limit);
                assertBatchMatchesLegacy("select id" + filtered + " order by cast(k as varchar)" + limit);
            }
            assertBatchMatchesLegacy("select id from (select -x id, (x%2)::int k from long_sequence(9)) order by k limit 4");
        });
    }

    @Test
    public void testSortWithBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT, v VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-01-01T00:00:00.000000Z', 5, 'e'),
                    ('2024-01-02T00:00:00.000000Z', 3, 'c'),
                    ('2024-01-03T00:00:00.000000Z', 1, 'a'),
                    ('2024-01-04T00:00:00.000000Z', 4, 'd'),
                    ('2024-01-05T00:00:00.000000Z', 2, 'b')
                    """);
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setLong(1, 1);
            bindVariableService.setLong(2, 3);
            assertBatch("SELECT a FROM t WHERE a > $1 ORDER BY v DESC LIMIT $2, $3", "a\n4\n3\n", null);
            // a reversed pair applies as LIMIT hi, lo; negative bounds select the last rows
            bindVariableService.setLong(1, 3);
            bindVariableService.setLong(2, 1);
            assertBatch("SELECT a FROM t WHERE a > $1 ORDER BY v DESC LIMIT $2, $3", "a\n4\n3\n", null);
            bindVariableService.setLong(1, -3);
            bindVariableService.setLong(2, -1);
            assertBatch("SELECT a FROM t WHERE a > $1 ORDER BY v DESC LIMIT $2, $3", "a\n4\n3\n", null);
            // a NULL lower bound reads 0, a NULL upper bound keeps no rows
            bindVariableService.setLong(1, Numbers.LONG_NULL);
            bindVariableService.setLong(2, 2);
            assertBatch("SELECT a FROM t WHERE a > $1 ORDER BY v DESC LIMIT $2, $3", "a\n5\n4\n", null);
            bindVariableService.setLong(1, 1);
            bindVariableService.setLong(2, Numbers.LONG_NULL);
            assertBatch("SELECT a FROM t WHERE a > $1 ORDER BY v DESC LIMIT $2, $3", "a\n", null);
            // a non-negative lower bound with a negative upper bound skips rows at both ends
            bindVariableService.setLong(1, 1);
            bindVariableService.setLong(2, -1);
            assertBatch("SELECT a FROM t WHERE a > $1 ORDER BY v DESC LIMIT $2, $3", "a\n4\n3\n", null);
            bindVariableService.setLong(1, -2);
            bindVariableService.setLong(2, 2);
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            assertException("SELECT a FROM t WHERE a > $1 ORDER BY v DESC LIMIT $2, $3", 51, "LIMIT <negative>, <positive> is not allowed");
            bindVariableService.setLong(1, 2);
            bindVariableService.setLong(2, 3);
            assertBatch("SELECT a FROM t WHERE a > $1 ORDER BY v DESC LIMIT $2, $3", "a\n3\n", null);
        });
    }

    @Test
    public void testTopKCompactsAndRejectsCandidates() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x, ('k' || (100_000_000 + x))::varchar k, ('a long shared key prefix ' || (100_000_000 + x))::varchar p, x % 3 m
                        FROM long_sequence(20_000)
                    )
                    """);
            // the input ascends: rows keep entering the top-K of a descending order, and never that of an ascending one
            assertBatch("SELECT x FROM t ORDER BY x DESC LIMIT 4", "x\n20000\n19999\n19998\n19997\n", null);
            assertBatch("SELECT x FROM t ORDER BY x LIMIT 4", "x\n1\n2\n3\n4\n", null);
            assertBatch("SELECT x FROM t ORDER BY x LIMIT -4", "x\n19997\n19998\n19999\n20000\n", null);
            assertBatch("SELECT x FROM t ORDER BY x DESC LIMIT -3", "x\n3\n2\n1\n", null);
            assertBatch("SELECT x FROM t ORDER BY k DESC LIMIT 3", "x\n20000\n19999\n19998\n", null);
            assertBatch("SELECT x FROM t ORDER BY k LIMIT 3", "x\n1\n2\n3\n", null);
            assertBatch("SELECT x FROM t ORDER BY p DESC LIMIT 3", "x\n20000\n19999\n19998\n", null);
            assertBatch("SELECT x FROM t ORDER BY p LIMIT 3", "x\n1\n2\n3\n", null);
            assertBatch("SELECT x FROM t ORDER BY p LIMIT -3", "x\n19998\n19999\n20000\n", null);
            // ties at the boundary keep the earliest rows, or the latest for the last rows
            assertBatch("SELECT x FROM t ORDER BY m LIMIT 3", "x\n3\n6\n9\n", null);
            assertBatch("SELECT x FROM t ORDER BY m DESC LIMIT 3", "x\n2\n5\n8\n", null);
            assertBatch("SELECT x FROM t ORDER BY m LIMIT -3", "x\n19994\n19997\n20000\n", null);
            assertBatch("SELECT x FROM t ORDER BY m, p LIMIT 2", "x\n3\n6\n", null);
            assertBatch("SELECT x FROM t ORDER BY m DESC, k DESC LIMIT -2", "x\n6\n3\n", null);
            assertBatch("SELECT x FROM t ORDER BY m, x DESC LIMIT 6_665, 6_668", "x\n3\n19999\n19996\n", null);
        });
    }

    @Test
    public void testTopKMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            for (String keys : new String[]{"a_int", "a_varchar DESC", "a_symbol, a_long DESC", "a_boolean", "a_uuid DESC, a_string"}) {
                for (String limit : new String[]{"10", "-10", "3, 17", "-17, -3", "0", "20_000", "-20_000", "9_990, 10_010", "5, 5", "6_000"}) {
                    assertBatchMatchesLegacy("SELECT * FROM all_types ORDER BY " + keys + " LIMIT " + limit, null);
                }
            }
            assertBatchMatchesLegacy("SELECT * FROM all_types WHERE a_int > 0 ORDER BY a_long LIMIT 25", null);
            assertBatchMatchesLegacy("SELECT * FROM all_types ORDER BY ts, a_int LIMIT 25", "ts");
            assertBatchMatchesLegacy("SELECT * FROM all_types ORDER BY ts, a_varchar LIMIT 3_000", "ts");
            assertBatchMatchesLegacy("SELECT * FROM all_types ORDER BY ts, a_varchar DESC LIMIT 3, 40", "ts");
            bindVariableService.clear();
            bindVariableService.setLong(0, -25);
            assertBatchMatchesLegacy("SELECT * FROM all_types ORDER BY ts, a_int LIMIT $1", "ts");
        });
    }

    @Test
    public void testTopKOfOuterLimitMatchesLegacy() throws Exception {
        // the sort of a sub-query keeps no more rows than the LIMIT of the outer query reads, where legacy sorts them all;
        // of rows with equal keys it keeps the first ones, or the last ones for the last rows, as the whole order has them
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, (x * 7_919 % 10)::INT k, CASE WHEN x % 13 <> 0 THEN x % 1_000 END v, ('s' || x % 3)::VARCHAR s "
                    + "FROM long_sequence(20_000))", context);
            for (String order : new String[]{"k", "k DESC", "v, s DESC", "s", "v DESC, id"}) {
                for (String limit : new String[]{"5", "-5", "7, 2_010", "-2_010, -7", "-3_000", "$1", "$1, $2"}) {
                    context.getBindVariableService().clear();
                    context.getBindVariableService().setLong(0, limit.contains("$2") ? 3 : -2_005);
                    context.getBindVariableService().setLong(1, 11);
                    for (String rows : new String[]{"SELECT id FROM t", "SELECT id, k, v, s FROM t", "SELECT s || id c, v + 1 d FROM t WHERE id % 5 <> 0"}) {
                        final String sql = "SELECT * FROM (" + rows + " ORDER BY " + order + ") LIMIT " + limit;
                        TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Top K");
                        assertExecutionsMatchLegacy(compiler, context, sql, true, 2);
                    }
                }
                for (String value : new String[]{"first(id) x, first(s) y", "last(id) x, last(s) y"}) {
                    final String sql = "SELECT " + value + " FROM (SELECT * FROM t ORDER BY " + order + ")";
                    TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Top K");
                    assertExecutionsMatchLegacy(compiler, context, sql, true, 2);
                }
            }
            // the rows that go to the LIMIT are not those of the sort
            for (String sql : new String[]{
                    "SELECT * FROM (SELECT * FROM t ORDER BY k LIMIT 100) LIMIT 5",
                    "SELECT * FROM (SELECT DISTINCT k FROM (SELECT * FROM t ORDER BY v)) ORDER BY k LIMIT 5",
                    "SELECT * FROM (SELECT id, row_number() OVER () n FROM (SELECT * FROM t ORDER BY k)) LIMIT -5"
            }) {
                assertExecutionsMatchLegacy(compiler, context, sql, true, 2);
            }
        });
    }

    @Test
    public void testTopKPresortedRunsInDrivers() throws Exception {
        assertTopKPresortedRunsInDrivers();
    }

    @Test
    public void testTopKPresortedRunsInDriversThatWaitForReads() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, "io");
        assertTopKPresortedRunsInDrivers();
    }

    @Test
    public void testTopKStopsReadingInputInFirstKeyOrder() throws Exception {
        assertMemoryLeak(() -> {
            // the query must not read the partition at the other end
            final String[] refused = {"2024-01-03"};
            ff = new RefusedOpens() {
                @Override
                boolean isRefused(LPSZ name) {
                    return Utf8s.containsAscii(name, refused[0]);
                }
            };
            // two rows an hour
            execute("""
                    CREATE TABLE t AS (
                        SELECT (x % 4)::int a, ('v' || x)::varchar v, dateadd('h', (x / 2)::int, '2024-01-01'::timestamp) ts FROM long_sequence(100)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            assertBatch(
                    "SELECT * FROM t ORDER BY ts, a DESC LIMIT 4",
                    """
                            a\tv\tts
                            1\tv1\t2024-01-01T00:00:00.000000Z
                            3\tv3\t2024-01-01T01:00:00.000000Z
                            2\tv2\t2024-01-01T01:00:00.000000Z
                            1\tv5\t2024-01-01T02:00:00.000000Z
                            """,
                    "ts"
            );
            assertBatch(
                    "SELECT * FROM t WHERE a > 0 ORDER BY ts, v DESC LIMIT 1, 3",
                    """
                            a\tv\tts
                            3\tv3\t2024-01-01T01:00:00.000000Z
                            2\tv2\t2024-01-01T01:00:00.000000Z
                            """,
                    "ts"
            );
            assertBatch(
                    "SELECT a + 1 b, ts FROM t ORDER BY ts, b DESC LIMIT 3",
                    """
                            b\tts
                            2\t2024-01-01T00:00:00.000000Z
                            4\t2024-01-01T01:00:00.000000Z
                            3\t2024-01-01T01:00:00.000000Z
                            """,
                    "ts"
            );
            // a clause that names the timestamp of the table again leaves the order of the table
            assertBatch(
                    "SELECT * FROM ((SELECT a, ts FROM t WHERE a > 0) TIMESTAMP(ts)) ORDER BY ts, a LIMIT 3",
                    """
                            a\tts
                            1\t2024-01-01T00:00:00.000000Z
                            2\t2024-01-01T01:00:00.000000Z
                            3\t2024-01-01T01:00:00.000000Z
                            """,
                    "ts"
            );
            assertBatch(
                    "SELECT * FROM (SELECT a, ts FROM t UNION ALL SELECT a + 10 a, ts FROM t) ORDER BY ts LIMIT 5",
                    """
                            a\tts
                            1\t2024-01-01T00:00:00.000000Z
                            11\t2024-01-01T00:00:00.000000Z
                            2\t2024-01-01T01:00:00.000000Z
                            3\t2024-01-01T01:00:00.000000Z
                            12\t2024-01-01T01:00:00.000000Z
                            """,
                    "ts"
            );
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            assertException("SELECT * FROM t ORDER BY a, ts LIMIT 3", 0, "could not open");
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            refused[0] = "2024-01-01";
            assertBatch(
                    "SELECT a, ts FROM t ORDER BY ts DESC, a LIMIT 3",
                    """
                            a\tts
                            0\t2024-01-03T02:00:00.000000Z
                            2\t2024-01-03T01:00:00.000000Z
                            3\t2024-01-03T01:00:00.000000Z
                            """,
                    "ts",
                    true
            );
        });
    }

    @Test
    public void testUnionAll() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int a, x * 10 b, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT (x + 100)::int a, x b, timestamp_sequence('2023-06-01', 60_000_000) ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE e (a INT, b LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertBatchMatchesLegacy("SELECT a, b FROM t UNION ALL SELECT a, b FROM u", null);
            assertBatchMatchesLegacy("SELECT a, b FROM t WHERE a % 7 = 0 UNION ALL SELECT a, b * 2 FROM u WHERE b < 100", null);
            assertBatchMatchesLegacy("SELECT a, b FROM e UNION ALL SELECT a, b FROM u UNION ALL SELECT a, b FROM e", null);
            assertBatchMatchesLegacy("SELECT a, b FROM e UNION ALL SELECT a, b FROM e", null);
            assertBatchMatchesLegacy("SELECT a, b FROM t UNION ALL SELECT a, b FROM t", null);
            assertBatchMatchesLegacy("SELECT * FROM (SELECT a, b FROM t UNION ALL SELECT a, b FROM u) WHERE a > 4_990 OR a < 103", null);
            assertBatchMatchesLegacy("SELECT * FROM (SELECT a, b FROM t UNION ALL SELECT a, b FROM u) LIMIT 4_998, 5_003", null);
            assertBatchMatchesLegacy("SELECT * FROM (SELECT a, b FROM t UNION ALL SELECT a, b FROM u) LIMIT -3", null);
            assertBatchMatchesLegacy("SELECT a, count() c, sum(b) s FROM (SELECT a % 10 a, b FROM t UNION ALL SELECT a % 10 a, b FROM u) ORDER BY a", null);
            assertBatchMatchesLegacy("SELECT x FROM long_sequence(3) UNION ALL SELECT x FROM long_sequence(2)", null);
            assertBatch("SELECT count() FROM (SELECT a FROM t UNION ALL SELECT a FROM u)", "count\n8000\n", null);
            assertBatch("SELECT * FROM (SELECT a FROM t UNION ALL SELECT a FROM u) LIMIT 4_999, 5_002", "a\n5000\n101\n102\n", null);
            assertBatch("SELECT * FROM (SELECT a FROM e UNION ALL SELECT a FROM e)", "a\n", null);
            assertExplain("SELECT a FROM t WHERE a > 3 UNION ALL SELECT a FROM u", """
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Union All    |       |       1 |
                            |* 1 | ├─Table Scan | t     |       1 |
                            |  2 | └─Table Scan | u     |       1 |
                            ---------------------------------------

                              1 - filter: a > 3
                            """);
            assertExplain("SELECT * FROM (SELECT a::long a, (-b)::int c, (a + 1)::double d FROM t UNION ALL SELECT x, x::int, x::double FROM long_sequence(3)) LIMIT 5", """
                            ------------------------------------------------------
                            | Id | Operation           | Table         | Workers |
                            ------------------------------------------------------
                            |  0 | Limit               |               |       1 |
                            |  1 | └─Union All         |               |       1 |
                            |  2 |   ├─Projection      |               |       1 |
                            |  3 |   │ └─Table Scan    | t             |       1 |
                            |  4 |   └─Projection      |               |       1 |
                            |  5 |     └─Function Scan | long_sequence |       1 |
                            ------------------------------------------------------

                              0 - limit: 5
                              2 - columns: [a::LONG AS a, (-b)::INT AS c, (a + 1)::DOUBLE AS d]
                              4 - columns: [x, x::INT, x::DOUBLE AS cast1]
                              5 - count: 3
                            """);

            assertSetRowsMatchLegacy("SELECT a FROM t UNION SELECT a FROM u");
            assertBatchMatchesLegacy("SELECT a FROM t UNION ALL SELECT b FROM u", null);
            assertBatchMatchesLegacy("SELECT a, ts FROM t UNION ALL SELECT a, ts FROM u ORDER BY ts", "ts");

            assertSameRandomResult("SELECT a FROM t UNION ALL SELECT rnd_int() FROM u UNION ALL SELECT rnd_int() FROM t");
            assertSameRandomResult("SELECT a, rnd_long() b FROM (SELECT rnd_int() a FROM t UNION ALL SELECT rnd_int() FROM u)");
            assertSameRandomResult("SELECT rnd_long() b, a FROM (SELECT rnd_int() a FROM t UNION ALL SELECT rnd_int() FROM u)");
            assertSameRandomResult("SELECT rnd_long() b, a FROM (SELECT rnd_int() a FROM t UNION ALL SELECT rnd_long() FROM u)");
            assertSameRandomResult("SELECT rnd_long() b, a FROM (SELECT rnd_int() a FROM t UNION ALL SELECT rnd_int() FROM u UNION ALL SELECT rnd_int() FROM t)");
            assertSameRandomResult("SELECT rnd_long() b, a FROM (SELECT 1 a FROM t UNION ALL SELECT rnd_int() FROM u)");
            assertSameRandomResult("SELECT rnd_long() b, a FROM (SELECT rnd_int() a FROM t UNION ALL SELECT 1 FROM u)");
            assertSameRandomResult("SELECT rnd_long() b, a FROM (SELECT rnd_int() a FROM t UNION ALL SELECT rnd_int() FROM u) LIMIT 2, 7");
            assertSameRandomResult("SELECT rnd_long() b, a FROM (SELECT x + rnd_int() a FROM long_sequence(20) UNION ALL SELECT x + rnd_int() FROM long_sequence(20)) LIMIT 2, 7");
            assertSameRandomResult("SELECT rnd_long() b, a FROM (SELECT rnd_int() a FROM t UNION ALL SELECT rnd_int() FROM u) LIMIT -3");
            assertSameRandomResult("SELECT rnd_long() b, a FROM (SELECT rnd_int() a FROM t UNION ALL SELECT rnd_long() FROM u) LIMIT -3002, -2998");
            assertSameRandomResult("SELECT rnd_long() b, a FROM (SELECT rnd_int() a FROM t WHERE a > 15 UNION ALL SELECT a FROM u WHERE a > 105) LIMIT -3010");
            assertSameRandomResult("SELECT rnd_long() b, a FROM (SELECT a FROM t UNION ALL SELECT rnd_int() FROM u) LIMIT -3002, -2998");
            assertSameRandomResult("SELECT * FROM (SELECT rnd_int() a, rnd_long() b FROM t UNION ALL SELECT rnd_int(), rnd_long() FROM u) WHERE rnd_boolean()");
            assertSameRandomResult("SELECT b FROM (SELECT rnd_int() a, rnd_long() b FROM t UNION ALL SELECT rnd_int(), rnd_long() FROM u) WHERE a > 0");
            assertBatchMatchesLegacy("SELECT a, b FROM t UNION ALL SELECT a, b FROM u WHERE a > (SELECT max(a) - 50 FROM u)");
            assertBatchMatchesLegacy("SELECT a::symbol s FROM (SELECT a FROM t UNION ALL SELECT a FROM u)");
        });
    }

    @Test
    public void testUnionAllSourceStackDepth() throws Exception {
        assertMemoryLeak(() -> {
            final String sql = "SELECT * FROM (SELECT x FROM long_sequence(1)"
                    + " UNION ALL SELECT x FROM long_sequence(1)".repeat(31) + ") LIMIT 1";
            final int[] depth = {0};
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(new AtomicBooleanCircuitBreaker(engine) {
                    @Override
                    public void statefulThrowExceptionIfTrippedTimeThrottled() {
                        int count = 0;
                        for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
                            if (frame.getClassName().equals(BatchUnionAllSource.class.getName())) {
                                count++;
                            }
                        }
                        depth[0] = Math.max(depth[0], count);
                    }
                });
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getLong(0));
                    Assert.assertFalse(cursor.hasNext());
                }
                Assert.assertEquals(1, depth[0]);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testUnionPreparesLaterBranchesBesideTheOneItReads() throws Exception {
        // A worker that reads a late row of t, the first branch, holds until the preparation of the second one has read a
        // row of d: the first query reads t itself, the others group it, so its drivers without a morsel wait for the one
        // that holds. An execution that may end before the second branch, or whose memory is limited, prepares it only
        // once it read all of t.
        runParallel(4, (engine, compiler, context) -> {
            createUnionTables(engine, context);
            // so late that the drivers may read every morsel after the one that holds
            final int lateRow = 150_000;
            final int rowCount = 160_000;
            final AtomicReference<WorkerHold> hold = new AtomicReference<>();
            final AtomicReference<CountDownLatch> isRead = new AtomicReference<>();
            final AtomicLong rowsBefore = new AtomicLong();
            final AtomicLong rowsRead = new AtomicLong();
            registerRowObserver(engine, "hold_t", v -> {
                final WorkerHold tHold = hold.get();
                if (tHold != null && v >= lateRow) {
                    tHold.hold();
                }
                rowsRead.incrementAndGet();
                return v;
            });
            registerRowObserver(engine, "see_d", id -> {
                rowsBefore.compareAndSet(-1, rowsRead.get());
                isRead.get().countDown();
                return id;
            });
            final String groupsOfD = " UNION ALL SELECT k, sum(id) s FROM d WHERE see_d(id) > 0 GROUP BY k";
            final String rowsOfT = "SELECT k, v s FROM t WHERE hold_t(v) > 0";
            final String groupsOfT = "SELECT k, sum(v) s FROM t WHERE hold_t(v) > 0 GROUP BY k";
            final String[] ahead = {
                    rowsOfT + groupsOfD,
                    groupsOfT + groupsOfD,
                    groupsOfT + " UNION ALL SELECT a.k, d.id s FROM (SELECT * FROM a WHERE see_d(v) > 0) a JOIN d ON a.k = d.k",
                    "SELECT s, count() n FROM (" + groupsOfT + groupsOfD + ") GROUP BY s",
            };
            final String[] inTurn = {
                    "SELECT * FROM (" + rowsOfT + groupsOfD + ") LIMIT 1_000_000",
                    "SELECT * FROM (" + groupsOfT + groupsOfD + ") LIMIT 1_000_000",
                    "SELECT DISTINCT s FROM (" + groupsOfT + groupsOfD + ") LIMIT 1_000_000",
                    "SELECT /*+ parallel(1) */ * FROM (" + groupsOfT + groupsOfD + ")",
            };
            context.changePageFrameSizes(1024, 1024);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (int i = 0, n = 2 * ahead.length + inTurn.length; i < n; i++) {
                    final boolean isAhead = i < ahead.length;
                    final String sql = isAhead ? ahead[i] : i < 2 * ahead.length ? ahead[i - ahead.length] : inTurn[i - 2 * ahead.length];
                    final String expected = sortedRows(printRows(compiler, context, sql, QueryEngine.LEGACY));
                    context.setQueryEngine(QueryEngine.BATCH);
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, i >= ahead.length && i < 2 * ahead.length ? 256L << 20 : 0);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (int run = 0; run < 2; run++) {
                            rowsBefore.set(-1);
                            rowsRead.set(0);
                            isRead.set(new CountDownLatch(1));
                            hold.set(isAhead ? new WorkerHold(isRead.get()) : null);
                            final StringSink actual = new StringSink();
                            final long overlapped;
                            try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                overlapped = metrics.get(PlanAnalysis.Metric.OVERLAPPED_PREPARATIONS);
                            }
                            Assert.assertEquals(expected, sortedRows(actual));
                            Assert.assertEquals(sql, isAhead ? 1 : 0, overlapped);
                            if (isAhead) {
                                Assert.assertTrue("no worker held a late row of t: " + sql, hold.get().isHeld());
                                Assert.assertFalse("the second branch waited for the first: " + sql, hold.get().isGuardFired());
                            } else {
                                Assert.assertEquals(sql, rowCount, rowsBefore.get());
                            }
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                }
            } finally {
                hold.set(null);
                engine.getFunctionFactoryCache().getFactories().remove("hold_t");
                engine.getFunctionFactoryCache().getFactories().remove("see_d");
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testUnionPreparesLaterBranchesUntilItCloses() throws Exception {
        // A failure of a branch that the consumer prepares ahead fails the query, and a cursor that closes while it
        // prepares one leaves nothing behind: the query runs again.
        runParallel(4, (engine, compiler, context) -> {
            createUnionTables(engine, context);
            final AtomicBoolean isFailing = new AtomicBoolean();
            registerRowObserver(engine, "fail_d", id -> {
                if (id == 9_000 && isFailing.get()) {
                    throw CairoException.nonCritical().put("no row 9000 today");
                }
                return id;
            });
            final String groupsOfD = " UNION ALL SELECT k, sum(id) s FROM d WHERE fail_d(id) > 0 GROUP BY k";
            final String[] queries = {
                    "SELECT k, v s FROM t WHERE v > 0" + groupsOfD + groupsOfD,
                    "SELECT k, sum(v) s FROM t GROUP BY k" + groupsOfD + groupsOfD,
                    "SELECT k, v s FROM a" + groupsOfD + groupsOfD,
            };
            context.changePageFrameSizes(1024, 1024);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (String sql : queries) {
                    final String expected = sortedRows(printRows(compiler, context, sql, QueryEngine.LEGACY));
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (int run = 0; run < 20; run++) {
                            isFailing.set(run % 3 == 1);
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                if (run % 3 == 0) {
                                    Assert.assertTrue(cursor.hasNext());
                                } else {
                                    final StringSink actual = new StringSink();
                                    CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                    Assert.assertFalse(sql, isFailing.get());
                                    Assert.assertEquals(expected, sortedRows(actual));
                                }
                            } catch (CairoException e) {
                                Assert.assertTrue(sql, isFailing.get());
                                TestUtils.assertContains(e.getFlyweightMessage(), "no row 9000 today");
                            }
                        }
                    }
                }
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("fail_d");
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testUnionPreparesManyBranchesAtOnce() throws Exception {
        // branches of every kind, those that share a sub-query with each other or with a build among them, over tables with
        // rows for one driver and for all: the rows are those of LEGACY whatever the consumer prepares ahead
        runParallel(4, (engine, compiler, context) -> {
            createUnionTables(engine, context);
            engine.execute("CREATE TABLE e (k INT, v LONG)", context);
            final String groupsOfT = "SELECT k, sum(v) s FROM t GROUP BY k";
            final String groupsOfD = "SELECT k, sum(id) s FROM d GROUP BY k";
            final StringSink many = new StringSink();
            for (int i = 0; i < 20; i++) {
                many.put(i == 0 ? "" : " UNION ALL ").put("SELECT k, sum(v) + ").put(i).put(" s FROM ")
                        .put(i % 5 == 1 ? "e" : i % 5 == 3 ? "a" : "t").put(" WHERE v % 20 >= ").put(i).put(" GROUP BY k");
            }
            final String[] queries = {
                    many.toString(),
                    "SELECT s, count() n FROM (" + many + ") GROUP BY s",
                    "SELECT u.k, u.s, a.v FROM (" + many + ") u JOIN a ON u.k = a.k",
                    "SELECT a.k, u.s FROM a LEFT JOIN (" + many + ") u ON u.k = a.k",
                    "WITH c AS (" + groupsOfT + ") SELECT k, s FROM c UNION ALL SELECT k, s + 1 FROM c WHERE k > 3 UNION ALL " + groupsOfD,
                    "WITH c AS (" + groupsOfT + ") " + groupsOfD + " UNION ALL SELECT k, s FROM c UNION ALL " + groupsOfD + " UNION ALL SELECT k, s + 1 FROM c",
                    "WITH c AS (" + groupsOfT + ") SELECT u.k, u.s, c.s cs FROM (" + groupsOfD + " UNION ALL SELECT k, s FROM c UNION ALL " + groupsOfT + ") u JOIN c ON u.k = c.k",
                    "(SELECT k, v s FROM t ORDER BY v DESC LIMIT 5) UNION ALL " + groupsOfD + " UNION ALL (SELECT k, id s FROM d ORDER BY id LIMIT 3)",
                    "SELECT k, v s FROM e UNION ALL " + groupsOfD + " UNION ALL SELECT k, v s FROM e WHERE v > 0 UNION ALL " + groupsOfT,
            };
            for (String sql : queries) {
                final String expected = sortedRows(printRows(compiler, context, sql, QueryEngine.LEGACY));
                for (int run = 0; run < 5; run++) {
                    Assert.assertEquals(sql, expected, sortedRows(printRows(compiler, context, sql, QueryEngine.BATCH)));
                }
            }
            context.setQueryEngine(QueryEngine.LEGACY);
        });
    }

    @Test
    public void testUnionReleasesBothInputsAfterFailure() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
            for (boolean sorted : new boolean[]{false, true}) {
                final RuntimeException firstRelease = new RuntimeException("release first");
                final RuntimeException secondRelease = new RuntimeException("release second");
                final RuntimeException firstClose = new RuntimeException("close first");
                final RuntimeException secondClose = new RuntimeException("close second");
                final BatchSource first = failingSource(firstRelease, firstClose);
                final BatchSource second = failingSource(secondRelease, secondClose);
                final BatchSource union = sorted ? new BatchMerge(metadata, new ObjList<>(first, second), 0, true) : new BatchUnionAllSource(new ObjList<>(first, second));
                BatchOpen.openInPlace(union, sqlExecutionContext);
                if (sorted) {
                    Assert.assertSame(firstRelease, Assert.assertThrows(RuntimeException.class, union::close));
                    Assert.assertArrayEquals(new Throwable[]{secondRelease, firstClose, secondClose}, firstRelease.getSuppressed());
                } else {
                    Assert.assertSame(firstRelease, union.release(null));
                    Assert.assertArrayEquals(new Throwable[]{secondRelease}, firstRelease.getSuppressed());
                    Assert.assertSame(firstClose, Assert.assertThrows(RuntimeException.class, union::close));
                    Assert.assertArrayEquals(new Throwable[]{secondClose}, firstClose.getSuppressed());
                }
            }
        });
    }

    @Test
    public void testUnionSymbolRestoration() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT rnd_symbol('a', 'b', 'c', NULL) s, (x % 5)::int a, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(300)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT rnd_symbol('c', 'd', NULL) s, (x % 3)::int a, timestamp_sequence('2024-01-01', 700_000_000) ts FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE v AS (SELECT rnd_symbol('e', 'a') s, (x % 4)::int a, timestamp_sequence('2024-01-01', 800_000_000) ts FROM long_sequence(100)) TIMESTAMP(ts) PARTITION BY DAY");
            for (String sql : new String[]{
                    "SELECT s FROM t UNION SELECT s FROM u",
                    "SELECT s, a FROM t UNION ALL SELECT s, a FROM u UNION ALL SELECT s, a FROM v",
                    "SELECT s, a FROM t UNION (SELECT s, a FROM u UNION SELECT s, a FROM v)",
                    "SELECT * FROM (SELECT s FROM t UNION ALL SELECT s FROM u) WHERE s IN ('c', 'e') OR s IS NULL",
                    "SELECT * FROM (SELECT s, a FROM t UNION SELECT s, a FROM u) ORDER BY s, a",
                    "SELECT * FROM (SELECT s, a FROM t UNION ALL SELECT s, a FROM v) LIMIT -5",
                    "(SELECT s FROM t UNION SELECT s FROM u) EXCEPT SELECT s FROM v",
                    "SELECT s FROM v INTERSECT (SELECT s FROM t UNION ALL SELECT s FROM u)",
                    "SELECT s FROM t UNION ALL SELECT s::string FROM u",
                    "SELECT s, ts FROM t UNION ALL SELECT s, ts FROM u ORDER BY ts"
            }) {
                assertSetRowsMatchLegacy(sql);
            }
            assertBatchMatchesLegacyUnordered("SELECT s, count() c FROM (SELECT s FROM t UNION ALL SELECT s FROM u UNION ALL SELECT s FROM v)");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT s, a FROM t UNION ALL SELECT s, a FROM u UNION ALL SELECT s, a FROM v")) {
                final RecordMetadata metadata = factory.getMetadata();
                Assert.assertEquals(ColumnType.SYMBOL, metadata.getColumnType(0));
                Assert.assertFalse(metadata.isSymbolTableStatic(0));
                for (int pass = 0; pass < 2; pass++) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        final SymbolTable table = cursor.getSymbolTable(0);
                        final SymbolTable copy = cursor.newSymbolTable(0);
                        final Record record = cursor.getRecord();
                        int rowCount = 0;
                        while (cursor.hasNext()) {
                            final int key = record.getInt(0);
                            final String value = Chars.toString(record.getSymA(0));
                            Assert.assertEquals(value, Chars.toString(record.getSymB(0)));
                            Assert.assertEquals(value, Chars.toString(table.valueOf(key)));
                            Assert.assertEquals(value, Chars.toString(table.valueBOf(key)));
                            Assert.assertEquals(value, Chars.toString(copy.valueOf(key)));
                            Assert.assertEquals(value == null, key == SymbolTable.VALUE_IS_NULL);
                            rowCount++;
                        }
                        Assert.assertEquals(600, rowCount);
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testOrderBySymbolUsesCachedReaderOrderAndSkipsFullDictSortWhenFiltered() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 2_048);
        runParallel(4, (engine, compiler, context) -> {
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                // Reverse-ordered 1,000-symbol dictionaries across multiple page frames.
                engine.execute(
                        "CREATE TABLE sym_filtered (s SYMBOL, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute(
                        "INSERT INTO sym_filtered "
                                + "SELECT CASE WHEN x % 250 = 0 THEN NULL ELSE 's' || (2000 - (x % 1000)) END, "
                                + "x, timestamp_sequence(0, 1_000) "
                                + "FROM long_sequence(20_000)",
                        context
                );
                engine.execute(
                        "CREATE TABLE sym_cached (s SYMBOL, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                        context
                );
                engine.execute(
                        "INSERT INTO sym_cached "
                                + "SELECT CASE WHEN x % 250 = 0 THEN NULL ELSE 's' || (2000 - (x % 1000)) END, "
                                + "x, timestamp_sequence(0, 1_000) "
                                + "FROM long_sequence(20_000)",
                        context
                );

                // 1) Filtered ORDER BY symbol (both full and LIMIT) must never sort the full dictionary via reader.
                final String filteredFullSql = "SELECT s, x FROM sym_filtered WHERE x <= 20 ORDER BY s ASC, x ASC";
                final String filteredLimitSql = "SELECT s, x FROM sym_filtered WHERE x <= 20 ORDER BY s ASC, x ASC LIMIT 10";
                final String batchFilteredFull;
                final String batchFilteredLimit;
                SymbolMapReaderImpl.testKeySorts.set(0);
                SymbolMapReaderImpl.isKeySortCounterEnabled = true;
                try {
                    batchFilteredFull = printRows(compiler, context, filteredFullSql, QueryEngine.BATCH);
                    batchFilteredLimit = printRows(compiler, context, filteredLimitSql, QueryEngine.BATCH);
                    Assert.assertEquals(
                            "filtered ORDER BY symbol must not trigger full-dictionary sort",
                            0L,
                            SymbolMapReaderImpl.testKeySorts.get()
                    );
                } finally {
                    SymbolMapReaderImpl.isKeySortCounterEnabled = false;
                }
                Assert.assertEquals(printRows(compiler, context, filteredFullSql, QueryEngine.LEGACY), batchFilteredFull);
                Assert.assertEquals(printRows(compiler, context, filteredLimitSql, QueryEngine.LEGACY), batchFilteredLimit);

                // 2) Unfiltered ORDER BY symbol LIMIT N uses SymbolMapReader's cached order: sorts once on first run,
                //    zero sorts on repeated executions (both cached factory and freshly compiled).
                final String limitAscSql = "SELECT s, x FROM sym_cached ORDER BY s ASC, x ASC LIMIT 10";
                final String limitDescSql = "SELECT s, x FROM sym_cached ORDER BY s DESC, x ASC LIMIT 10";
                final String run1;
                final String run2;
                final String run3;
                final String runDesc;
                SymbolMapReaderImpl.testKeySorts.set(0);
                SymbolMapReaderImpl.isKeySortCounterEnabled = true;
                try {
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select(compiler, limitAscSql, context)) {
                        Assert.assertEquals(ColumnType.SYMBOL, factory.getMetadata().getColumnType(0));
                        Assert.assertTrue(factory.getMetadata().isSymbolTableStatic(0));
                        run1 = printFactory(factory, context);
                        Assert.assertEquals("first run should populate reader cache once", 1L, SymbolMapReaderImpl.testKeySorts.get());
                        run2 = printFactory(factory, context);
                        Assert.assertEquals("re-execution must reuse cached symbol order", 1L, SymbolMapReaderImpl.testKeySorts.get());
                    }
                    run3 = printRows(compiler, context, limitAscSql, QueryEngine.BATCH);
                    runDesc = printRows(compiler, context, limitDescSql, QueryEngine.BATCH);
                    Assert.assertEquals("fresh compile and DESC order must reuse cached symbol order", 1L, SymbolMapReaderImpl.testKeySorts.get());
                } finally {
                    SymbolMapReaderImpl.isKeySortCounterEnabled = false;
                }
                Assert.assertEquals(printRows(compiler, context, limitAscSql, QueryEngine.LEGACY), run1);
                Assert.assertEquals(run1, run2);
                Assert.assertEquals(run1, run3);
                Assert.assertEquals(printRows(compiler, context, limitDescSql, QueryEngine.LEGACY), runDesc);
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    private static String printFactory(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink out = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            final RecordMetadata md = factory.getMetadata();
            final Record record = cursor.getRecord();
            CursorPrinter.println(md, out);
            while (cursor.hasNext()) {
                TestUtils.println(record, md, out);
            }
        }
        return out.toString();
    }
}
