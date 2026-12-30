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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.arr.VarcharArrayParser;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.StageChain;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.mp.CarrierIdentity;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.Chars;
import io.questdb.std.FiberLocal;
import io.questdb.std.Hash;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.BitSet;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;


public class BatchEngineHashJoinTest extends AbstractBatchEngineTest {
    @Test
    public void testAggregateManyGroupsAcrossBatchesAndFrames() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final String[] queries = {
                    "SELECT a_long, a_int, count() c, sum(a_double) s, first(a_varchar) f, count_distinct(a_short) cd FROM all_types",
                    "SELECT a_varchar, a_string, count() c, max(a_long) m FROM all_types",
                    "SELECT a_int, count() c FROM all_types WHERE a_boolean",
                    "SELECT count() c, sum(a_long) s, count_distinct(a_varchar) cd, last(a_symbol) l FROM all_types"
            };
            for (String sql : queries) {
                assertBatchMatchesLegacyUnordered(sql);
            }
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                for (String sql : queries) {
                    assertBatchMatchesLegacyUnordered(sql);
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testAggregateParBufferedBatchesKeepTheirGroupsAcrossCacheMisses() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE buffered_keys AS (SELECT x id,"
                    + " CASE WHEN x <= 65536 AND x % 16 = 0 THEN NULL WHEN x <= 65536 THEN x % 16 * 1025L"
                    + " WHEN x <= 81920 AND x % 2048 = 2047 THEN 4000L WHEN x <= 81920 THEN x % 16 * 1025L"
                    + " WHEN x % 17 = 0 THEN NULL WHEN x < 96000 THEN -(x % 379) ELSE x % 1900 END k,"
                    + " CASE x % 3 WHEN 0 THEN 1.0E9 WHEN 1 THEN -1.0E9 ELSE x::DOUBLE END d,"
                    + " (x % 10)::DECIMAL(4, 0) n, timestamp_sequence(0, 1000) ts FROM long_sequence(140000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String sql = "SELECT k, sum(d) total, first(id), last(id), count(), sum(n) FROM buffered_keys";
            assertAggregateParRowsWithinBudgets(compiler, context, sql, 0, 0, 4L << 20);
        });
    }

    @Test
    public void testAggregateParNumericSlotsKeepCollidingKeysDistinctAcrossExecutions() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE slot_keys AS (SELECT x id, x::DOUBLE d,"
                    + " CASE WHEN x % 19 = 0 THEN NULL ELSE (x % 16)::INT END k,"
                    + " CASE WHEN x % 23 = 0 THEN NULL WHEN x <= 8192 THEN (x % 32) * 1025 ELSE x % 1750 END l,"
                    + " timestamp_sequence(0, 1000) ts FROM long_sequence(16384)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final QueryEngine previousEngine = context.getQueryEngine();
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                for (String calls : new String[]{"k, sum(d), count()", "l, sum(d), count()", "k, sum(d), first(id)", "l, sum(d), first(id)"}) {
                    final String sql = "SELECT " + calls + " FROM " + aggregateParStream(aggregateParUnion("slot_keys", 8192));
                    // the drivers deliver their batches as they are ready, so the groups come in no fixed order
                    final String expected = sortedRows(printRows(compiler, serial, sql, QueryEngine.LEGACY));
                    TestUtils.assertContains(explainBatch(compiler, context, sql), "Partial Group By");
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (int i = 0; i < 2; i++) {
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                final StringSink actual = new StringSink();
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                TestUtils.assertEquals(sql, expected, sortedRows(actual));
                            }
                        }
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateParSerialRepeatedKeysAcrossMapGrowth() throws Exception {
        runOnOneThread((engine, compiler, context) -> {
            // The second batch revisits keys with the same hash bucket, then a later batch inserts enough keys to move the map.
            engine.execute("CREATE TABLE repeated_keys AS (SELECT x id, x::DOUBLE d,"
                    + " (CASE WHEN x % 7 = 0 THEN NULL WHEN x > 4500 THEN x ELSE x % 2 * 257 END)::INT k,"
                    + " CASE WHEN x % 7 = 0 THEN NULL WHEN x > 4500 THEN -x ELSE x % 2 * 4294967297L END l,"
                    + " timestamp_sequence(0, 1000) ts FROM long_sequence(6500)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                for (String key : new String[]{"k", "l"}) {
                    final String sql = "SELECT " + key + ", sum(d), count(), min(id), max(id) FROM repeated_keys";
                    final String expected = printRows(compiler, serial, sql, QueryEngine.LEGACY);
                    serial.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, serial).getRecordCursorFactory()) {
                        for (int i = 0; i < 2; i++) {
                            try (RecordCursor cursor = factory.getCursor(serial)) {
                                final StringSink actual = new StringSink();
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                TestUtils.assertEquals(sql, expected, actual);
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testAggregateSharedByLateralReadersFailsAndReopens() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE orders AS (
                        SELECT rnd_symbol('a', 'b', 'c') category, rnd_double() * 100 amount, timestamp_sequence('2024-01-01', 60_000_000) ts
                        FROM long_sequence(1_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE rates AS (SELECT (x * 2_000)::DOUBLE min_amount FROM long_sequence(20))");
            final String sql = "SELECT o.category, l.c, r.c c2 FROM ("
                    + "SELECT category, sum(amount) total FROM orders WHERE category ~ $1 AND (amount * $2)::DECIMAL(6, 0) >= 0::DECIMAL(6, 0) GROUP BY category"
                    + ") o JOIN LATERAL (SELECT count() c FROM rates WHERE min_amount <= o.total) l ON true"
                    + " JOIN LATERAL (SELECT count() c FROM rates WHERE min_amount < o.total) r ON true ORDER BY o.category";
            bindVariableService.clear();
            bindVariableService.setStr(0, "(");
            bindVariableService.setLong(1, 1);
            final String openFailure;
            final String drainFailure;
            try (RecordCursorFactory legacy = select(sql)) {
                openFailure = failureOf(legacy, true);
                bindVariableService.setStr(0, ".");
                bindVariableService.setLong(1, 1_000_000);
                drainFailure = failureOf(legacy, true);
            }
            TestUtils.assertContains(openFailure, "Unclosed group");
            TestUtils.assertContains(drainFailure, "inconvertible value");
            bindVariableService.setLong(1, 1);
            final StringSink expected = new StringSink();
            printSql(sql, expected);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                // the producer fails to open, then to compute; no reader gets a row, and the factory works again
                bindVariableService.setStr(0, "(");
                TestUtils.assertEquals(openFailure, failureOf(factory, true));
                bindVariableService.setStr(0, ".");
                bindVariableService.setLong(1, 1_000_000);
                TestUtils.assertEquals(drainFailure, failureOf(factory, true));
                bindVariableService.setLong(1, 1);
                assertFactory(expected, factory);
                execute("INSERT INTO orders VALUES ('d', 1000.0, '2024-02-01')");
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                printSql(sql, expected);
                assertFactory(expected, factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testAggregateSharedByLateralReadersParallel() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 128);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE orders AS (
                        SELECT (x % 64)::INT category, (x % 5)::INT region, (x % 100)::LONG amount,
                            timestamp_sequence('2024-01-01', 60_000_000) ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """, context);
            engine.execute("CREATE TABLE rates AS (SELECT (x * 5_000)::DOUBLE min_amount, x / 10.0 rate FROM long_sequence(20))", context);
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            for (String master : sharedAggregateMasters()) {
                context.setQueryEngine(QueryEngine.LEGACY);
                engine.execute("CREATE TABLE m AS (" + String.format(master, "true") + ")", context);
                TestUtils.printSql(compiler, context, "SELECT o.*, l.c, r.c c2 FROM m" + SHARED_AGGREGATE_READERS, expected);
                engine.execute("DROP TABLE m", context);
                final String sql = "SELECT o.*, l.c, r.c c2 FROM (" + String.format(master, "test_latched_counter()") + ")" + SHARED_AGGREGATE_READERS;
                TestUtils.printSql(compiler, context, sql, actual);
                TestUtils.assertEquals(expected, actual);
                context.setQueryEngine(QueryEngine.BATCH);
                TestUtils.printSql(compiler, context, "EXPLAIN " + sql, actual);
                final String plan = actual.toString();
                Assert.assertEquals(plan, 1, occurrences(plan, "Shared Result #1"));
                Assert.assertEquals(plan, 2, occurrences(plan, "Shared Read #1"));
                Assert.assertEquals(plan, 1, occurrences(plan, "| orders"));
                if (master.contains("GROUP BY ts")) {
                    TestUtils.assertContains(plan, "Partial Group By");
                }
                TestLatchedCounterFunctionFactory.reset(null);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int execution = 1; execution <= 2; execution++) {
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
                        }
                        Assert.assertEquals(sql, execution * 5_000, TestLatchedCounterFunctionFactory.getCount());
                    }
                }
            }
        });
    }

    @Test
    public void testAggregateSharedByLateralReadersRunsOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE orders AS (
                        SELECT rnd_symbol('a', 'b', 'c') category, rnd_symbol('n', 's') region, rnd_int(0, 100, 0)::DOUBLE amount,
                            timestamp_sequence('2024-01-01', 60_000_000) ts
                        FROM long_sequence(5_000)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """);
            execute("CREATE TABLE rates AS (SELECT (x * 5_000)::DOUBLE min_amount, x / 10.0 rate FROM long_sequence(20))");
            final StringSink expected = new StringSink();
            final StringSink actual = new StringSink();
            for (String master : sharedAggregateMasters()) {
                final String sql = "SELECT o.*, l.c, r.c c2 FROM (" + String.format(master, "test_latched_counter()") + ")" + SHARED_AGGREGATE_READERS;
                execute("CREATE TABLE m AS (" + String.format(master, "true") + ")");
                printSql("SELECT o.*, l.c, r.c c2 FROM m" + SHARED_AGGREGATE_READERS, expected);
                execute("DROP TABLE m");
                assertBatchMatchesLegacy(sql);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql)) {
                    TestLatchedCounterFunctionFactory.reset(null);
                    assertFactory(expected, factory);
                    Assert.assertEquals(sql, 5_000, TestLatchedCounterFunctionFactory.getCount());
                    // each execution runs the master once over its own snapshot
                    assertFactory(expected, factory);
                    Assert.assertEquals(sql, 10_000, TestLatchedCounterFunctionFactory.getCount());
                    TestLatchedCounterFunctionFactory.reset(null);
                    printSql(sql + " LIMIT 1", actual);
                    Assert.assertEquals(sql, 5_000, TestLatchedCounterFunctionFactory.getCount());
                    final String plan = explain(sql);
                    Assert.assertEquals(plan, 1, occurrences(plan, "Shared Result #1"));
                    Assert.assertEquals(plan, 2, occurrences(plan, "Shared Read #1"));
                    Assert.assertEquals(plan, 1, occurrences(plan, "| orders"));
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
                // a LIMIT stops the master's reader after its first row, and the other readers read every row
                assertBatchMatchesLegacy(sql + " LIMIT 1");
            }
        });
    }

    @Test
    public void testBlockJoinMaterializesMixedMatchesAndColumnTops() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 32);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_PAGE_SIZE, 32768);
        setProperty(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_MAX_PAGES, 2);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table l(k int)", context);
            engine.execute("insert into l values(-1),(3),(-2),(3),(128),(130),(-3)", context);
            engine.execute("create table r(id int, ts timestamp, v varchar, a double[], b binary) timestamp(ts) partition by day bypass wal", context);
            engine.execute("insert into r select x::int,timestamp_sequence(0,1000),('载荷'||x)::varchar,array[x::double],"
                    + "from_base64('AQID/w==') from long_sequence(128)", context);
            engine.execute("alter table r add column late string", context);
            engine.execute("insert into r values(129,'1970-01-01T00:01:00',null,null,null,'last cold'),"
                    + "(130,'1970-01-02','hot',array[130d],null,'hot')", context);
            engine.execute("alter table r convert partition to parquet list '1970-01-01'", context);
            for (String build : new String[]{"r", "(select id,v||'!' v,a,b,late from r limit 130)"}) {
                final String sql = "select l.k,d.id,d.v,d.a,d.b,d.late from l full join " + build + " d on d.id>=l.k and d.id<l.k+1";
                context.setQueryEngine(QueryEngine.BATCH);
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "explain " + sql, plan);
                Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains("Join") && line.endsWith("4 |")));
                try (RecordCursorFactory batch = compiler.compile(sql, context).getRecordCursorFactory()) {
                    context.setQueryEngine(QueryEngine.LEGACY);
                    try (RecordCursorFactory legacy = compiler.compile(sql, context).getRecordCursorFactory();
                         RecordCursor reference = legacy.getCursor(context);
                         RecordCursor result = batch.getCursor(context)) {
                        TestUtils.assertEquals(reference, legacy.getMetadata(), result, batch.getMetadata(), false);
                    }
                }
            }
        });
    }

    @Test
    public void testBlockJoinReadsTheTransactionOfItsOpen() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 64);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l (x INT)", context);
            engine.execute("INSERT INTO l VALUES (0), (1)", context);
            engine.execute("CREATE TABLE r AS (SELECT x::int y, '" + "v".repeat(512) + "'::varchar v, (x * 1_000_000L)::timestamp ts "
                    + "FROM long_sequence(30000)) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            final String sql = "SELECT l.x, d.y, d.v FROM l CROSS JOIN (SELECT y * 2 y, v FROM r) d";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            ((SqlExecutionContextImpl) context).with(breaker);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                 SqlExecutionContextImpl writer = new SqlExecutionContextImpl(engine, 0).with(context.getSecurityContext())) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                    breaker.cancel();
                    final CairoException error = Assert.assertThrows(CairoException.class, () -> {
                        while (cursor.hasNext()) {
                            cursor.getRecord().getInt(0);
                        }
                    });
                    Assert.assertTrue(error.isInterruption());
                } finally {
                    breaker.reset();
                }
                Assert.assertNull(context.getMemoryTracker());
                for (int pass = 0; pass < 2; pass++) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final Record row = cursor.getRecord();
                        final Set<Long> pairs = new HashSet<>();
                        while (cursor.hasNext()) {
                            final int x = row.getInt(0);
                            final int y = row.getInt(1) / 2;
                            Assert.assertTrue(x >= 0 && x < 2 && y >= 1 && y <= 30_000 + pass && pairs.add(2L * y + x));
                            Assert.assertEquals(y <= 30_000 ? 512 : 1, row.getVarcharA(2).size());
                            if (pass == 0 && pairs.size() == 1) {
                                engine.execute("INSERT INTO r VALUES (30001, 'a', 0)", writer);
                            }
                        }
                        Assert.assertEquals(2 * (30_000 + pass), pairs.size());
                    }
                    Assert.assertNull(context.getMemoryTracker());
                }
            } finally {
                ((SqlExecutionContextImpl) context).with(previous);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testCallsReturningAnArgumentKeepTheirSemantics() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ra (ts TIMESTAMP, tn TIMESTAMP_NS, s STRING, r STRING, v VARCHAR, w VARCHAR, k SYMBOL, b BOOLEAN, i INT)");
            execute("""
                    INSERT INTO ra VALUES
                    ('2024-01-01T00:00:00.123456Z', '2024-01-01T00:00:00.123456789Z', 'ab', NULL, 'cd', NULL, 'x', true, 1),
                    (NULL, NULL, NULL, 'q', NULL, 'q', NULL, false, 2),
                    ('1969-12-31T23:59:59.999999Z', '1969-12-31T23:59:59.999999999Z', '', 'z', '', 'z', 'y', true, -3)
                    """);
            // Each factory returns one of its arguments, and the plan keeps the call: date_trunc at the timestamp's own
            // unit, replace of an empty term, which returns the value even for a NULL replacement, and not of a
            // comparison, which legacy complements.
            final String sql = "SELECT date_trunc('microsecond', ts) a, date_trunc('nanosecond', tn) n, replace(s, '', r) c, "
                    + "replace(v, '', w) d, replace(k, '', r) e, not(i > 1) f, b AND true g, b OR false h FROM ra";
            assertBatch(sql, """
                    a\tn\tc\td\te\tf\tg\th
                    2024-01-01T00:00:00.123456Z\t2024-01-01T00:00:00.123456789Z\tab\tcd\tx\ttrue\ttrue\ttrue
                    \t\t\t\t\tfalse\tfalse\tfalse
                    1969-12-31T23:59:59.999999Z\t1969-12-31T23:59:59.999999999Z\t\t\ty\ttrue\ttrue\ttrue
                    """, null);
            assertBatchMatchesLegacy(sql);
            assertBatchMatchesLegacy("SELECT e, count() FROM (" + sql + ") ORDER BY e");
        });
    }

    @Test
    public void testComputedTimestampAndIntegerGroupsKeepCollisionsAndInterleavedBucketsAcrossReopen() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE keyed_bucket_runs AS (SELECT id, k, boundary::TIMESTAMP bucket,"
                    + " (boundary + id % 997)::TIMESTAMP value_ts, id::TIMESTAMP ts FROM (SELECT x id,"
                    + " CASE WHEN x % 97 = 0 THEN NULL WHEN x BETWEEN 4800 AND 8200 THEN (x * 257)::INT"
                    + " WHEN x % 7 = 0 THEN -(x % 31)::INT ELSE ((x % 13) * 65536 + x % 3)::INT END k,"
                    + " CASE WHEN x <= 3400 THEN NULL WHEN x <= 13000 THEN ((x-3401)/563-3)*1000000L"
                    + " ELSE (x%5-3)*1000000L END boundary FROM long_sequence(19013)))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                for (String type : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                    final String groups = " b,sum(id),max(id),count() FROM keyed_bucket_runs GROUP BY k,b ORDER BY b,k";
                    final String expected = printRows(compiler, serial, "SELECT k,bucket::" + type + groups, QueryEngine.LEGACY);
                    final String sql = "SELECT k,timestamp_floor_utc('1s',value_ts::" + type + ",null,'00:00',null)" + groups;
                    for (SqlExecutionContext execution : new SqlExecutionContext[]{serial, context}) {
                        final QueryEngine previousEngine = execution.getQueryEngine();
                        execution.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile(sql, execution).getRecordCursorFactory()) {
                            TestUtils.assertEquals(sql, expected, printFactoryRows(factory, execution));
                            TestUtils.assertEquals(sql, expected, printFactoryRows(factory, execution));
                        } finally {
                            execution.setQueryEngine(previousEngine);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testComputedTimestampArgumentReadsWinningJoinedRowsAndKeepsErrorPrefix() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE time_choices AS (SELECT id, s, s::VARCHAR v, s::SYMBOL sym, ts,"
                    + " CASE WHEN wanted THEN to_uuid(0L,id) END safe_score,"
                    + " CASE WHEN wanted OR id=8 THEN to_uuid(0L,id) END next_score,"
                    + " '00000000-0000-0000-0000-000000000001'::UUID tie FROM (SELECT x id, x IN (3,5,7,14,20) wanted,"
                    + " CASE WHEN x IN (3,5,7,14,20) THEN (x::TIMESTAMP_NS)::STRING WHEN x=8 THEN 'improving_bad'"
                    + " ELSE ('discarded_'||x)::STRING END s, (x*1_000_000L)::TIMESTAMP ts FROM long_sequence(21)"
                    + " WHERE x NOT IN (16,17,18))) TIMESTAMP(ts)");
            execute("CREATE TABLE time_probes AS (SELECT ((x-1)*3_000_000L)::TIMESTAMP ts FROM long_sequence(8)) TIMESTAMP(ts)");
            execute("CREATE TABLE single_choices AS (SELECT * FROM time_choices WHERE id NOT IN (1,2,8,9)) TIMESTAMP(ts)");
            final long absent = Numbers.LONG_NULL;
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine mode : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(mode);
                    for (String column : new String[]{"s", "v", "sym", "computed_symbol"}) {
                        final boolean asSymbol = column.equals("computed_symbol");
                        final String source = asSymbol ? "s" : column;
                        final String value = "(CASE WHEN id>0 THEN " + source + " END)" + (asSymbol ? "::SYMBOL" : "");
                        final String joined = "(CASE WHEN t.id>0 THEN t." + source + " END)" + (asSymbol ? "::SYMBOL" : "");
                        final String window = " FROM time_probes m WINDOW JOIN time_choices t"
                                + " RANGE BETWEEN 2000000 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
                        assertTimestampArgumentRows("SELECT arg_min(" + value + ",tie) FROM time_choices WHERE id>=3", null, 3);
                        assertTimestampArgumentRows("SELECT (id%2)::INT k, arg_max(" + value + ",safe_score) FROM time_choices ORDER BY k", null, 20, 7);
                        assertTimestampArgumentRows("SELECT ts, arg_max(" + value + ",safe_score) FROM time_choices SAMPLE BY 3s ALIGN TO FIRST OBSERVATION",
                                null, 3, 5, 7, absent, 14, 20);
                        assertTimestampArgumentRows("SELECT arg_max(" + value + ",next_score) FILTER (WHERE id<>8) FROM time_choices", null, 20);
                        assertTimestampArgumentRows("SELECT arg_max(" + value + ",next_score) FROM time_choices", "improving_bad");
                        assertTimestampArgumentRows("SELECT m.ts, arg_max(" + joined + ",t.safe_score)" + window,
                                null, absent, 3, 5, 7, absent, 14, absent, 20);
                        final String mixedWidths = window.replace("time_choices t", "single_choices t");
                        // The first three nonempty joined ranges have one, three, and one input row.
                        assertTimestampArgumentRows("SELECT m.ts, arg_max(" + joined + ",t.safe_score)" + mixedWidths,
                                null, absent, 3, 5, 7, absent, 14, absent, 20);
                        final String failing = "SELECT m.ts, arg_max(" + joined + ",t.next_score)" + window;
                        // BATCH and the LEGACY computed SYMBOL window publish the completed ranges before this failure.
                        if (mode == QueryEngine.BATCH || asSymbol) {
                            assertTimestampArgumentRows(failing, "improving_bad", absent, 3, 5);
                        } else {
                            assertTimestampArgumentRows(failing, "improving_bad");
                        }
                    }
                    for (boolean asSymbol : new boolean[]{false, true}) {
                        final String parameter = asSymbol ? "$1::SYMBOL" : "CASE WHEN length($1)>0 THEN $1 END";
                        final String allNull = "SELECT arg_max(" + parameter + ", CASE WHEN id<0 THEN safe_score END) FROM time_choices";
                        final String late = "SELECT ts, arg_max(" + parameter + ", CASE WHEN id=3 THEN safe_score END)"
                                + " FROM time_choices WHERE id<=3 SAMPLE BY 2s ALIGN TO FIRST OBSERVATION";
                        bindVariableService.setStr(0, "runtime_bad_timestamp");
                        if (asSymbol) {
                            assertTimestampArgumentRows(allNull, null, absent);
                            assertTimestampArgumentRows(late, "runtime_bad_timestamp", absent);
                        } else {
                            assertTimestampArgumentRows(allNull, "runtime_bad_timestamp");
                            assertTimestampArgumentRows(late, "runtime_bad_timestamp");
                        }
                        bindVariableService.setStr(0, "1970-01-01T00:00:00.000000009Z");
                        assertTimestampArgumentRows(late, null, absent, 9);
                    }
                    final String siblings = "SELECT ts, (a::LONG+b::LONG+c-c2)::TIMESTAMP_NS FROM (SELECT m.ts, count() c,"
                            + " arg_max(CASE WHEN t.id>0 THEN t.s END,t.safe_score) a, count(t.id) c2,"
                            + " arg_min(CASE WHEN t.id>0 THEN t.v END,t.safe_score) b FROM time_probes m WINDOW JOIN single_choices t"
                            + " RANGE BETWEEN 2000000 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING)";
                    assertTimestampArgumentRows(siblings, null, absent, 6, 10, 14, absent, 28, absent, 40);
                    final String singleFails = "SELECT m.ts, arg_max(CASE WHEN t.id=7 THEN 'single_bad' ELSE t.s END,t.safe_score)"
                            + " FROM time_probes m WINDOW JOIN single_choices t RANGE BETWEEN 2000000 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
                    if (mode == QueryEngine.BATCH) {
                        assertTimestampArgumentRows(singleFails, "single_bad", absent, 3, 5);
                    } else {
                        assertTimestampArgumentRows(singleFails, "single_bad");
                    }
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testComputedTimestampGroupsKeepRunsAndRevisitedKeysAcrossReopen() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE bucket_runs AS (SELECT id, boundary::TIMESTAMP bucket,"
                    + " (boundary + id % 2 * 999999)::TIMESTAMP stamp, id::TIMESTAMP ts FROM (SELECT x id,"
                    + " CASE WHEN x <= 2050 OR x % 97 = 0 THEN NULL"
                    + " WHEN x <= 8704 THEN ((x - 2051) / 17 - 2) * 1000000L"
                    + " WHEN x <= 12544 THEN (x * 7919 % 5003) * 1000000L"
                    + " ELSE x % 37 * 1000000L END boundary FROM long_sequence(17924)))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                for (String type : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                    final String suffix = " b, sum(id), max(id), count() FROM bucket_runs GROUP BY b ORDER BY b";
                    final String sql = "SELECT timestamp_floor_utc('1s', stamp::" + type + ", null, '00:00', null)" + suffix;
                    final String expected = printRows(compiler, serial, "SELECT bucket::" + type + suffix, QueryEngine.LEGACY);
                    for (SqlExecutionContext execution : new SqlExecutionContext[]{serial, context}) {
                        final QueryEngine previousEngine = execution.getQueryEngine();
                        execution.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory factory = compiler.compile(sql, execution).getRecordCursorFactory()) {
                            TestUtils.assertEquals(sql, expected, printFactoryRows(factory, execution));
                            TestUtils.assertEquals(sql, expected, printFactoryRows(factory, execution));
                        } finally {
                            execution.setQueryEngine(previousEngine);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testConstantColumnsAcrossBatches() throws Exception {
        assertMemoryLeak(() -> {
            final String text = "abcd".repeat(1024);
            final String sql = "select x, '" + text + "'::varchar v, '11223344-5566-7788-99aa-bbccddeeff01'::uuid u "
                    + "from long_sequence(4101)";
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 512L << 10);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                 BatchView kept = new BatchView(3, 1); BatchRecord record = new BatchRecord()) {
                final ResultBatch batches = ResultBatch.of(cursor);
                final BatchCopier copier = new BatchCopier(factory.getMetadata());
                int total = 0;
                while (batches.ensureRows()) {
                    final int rows = batches.remaining();
                    copier.clear(kept);
                    batches.copyTo(copier, rows - 1, rows, kept);
                    total += rows;
                    record.of(kept);
                    record.setRow(0);
                    Assert.assertEquals(total, record.getLong(0));
                    TestUtils.assertEquals(text, record.getVarcharA(1));
                    Assert.assertEquals(0x1122334455667788L, record.getLong128Hi(2));
                    Assert.assertEquals(0x99aabbccddeeff01L, record.getLong128Lo(2));
                    batches.skip(rows);
                }
                Assert.assertEquals(4101, total);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testCorrectOuterJoinOnFalseOpensNoInputItNullExtends() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l AS (SELECT (x + 8)::INT k, x lk, timestamp_sequence('2024-01-01T20:00', 600_000) ts FROM long_sequence(100)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE r AS (SELECT x::INT k, x lk, timestamp_sequence('2024-01-02', 600_000_000) ts FROM long_sequence(5)) "
                    + "TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE m (k INT, w INT)");
            execute("INSERT INTO m VALUES (1, 10), (3, 30), (5, 50)");
            // an input that fails when it opens: its scalar sub-query returns two rows
            final String failing = "(SELECT * FROM l WHERE lk > (SELECT x FROM long_sequence(2)))";
            final String error = "scalar sub-query returned more than one row";
            assertBatchFailsLikeLegacy("SELECT * FROM " + failing, error);
            assertBatchFailsLikeLegacy("SELECT r.k, f.k FROM r LEFT JOIN " + failing + " f ON f.lk = r.lk AND r.k > 10", error);
            // a keyed LEFT or RIGHT step whose ON residual is constant false opens nothing of the input it NULL-extends,
            // as the first step and over a join, as legacy joins an empty table in its place
            final String nulls = "1\tnull\n2\tnull\n3\tnull\n4\tnull\n5\tnull\n";
            final String[][] queries = {
                    {"SELECT r.k, f.k FROM r LEFT JOIN " + failing + " f ON f.lk = r.lk AND 1 = 2", "k\tk1\n" + nulls},
                    {"SELECT r.k, f.k FROM " + failing + " f RIGHT JOIN r ON f.lk = r.lk AND 1 = 2 ORDER BY r.k", "k\tk1\n" + nulls},
                    {"SELECT r.k, m.w, f.k FROM r JOIN m ON (k) LEFT JOIN " + failing + " f ON f.lk = r.lk AND 1 = 2 ORDER BY r.k",
                            "k\tw\tk1\n1\t10\tnull\n3\t30\tnull\n5\t50\tnull\n"},
                    {"SELECT r.k, f.k FROM " + failing + " f JOIN m ON (k) RIGHT JOIN r ON f.lk = r.lk AND 1 = 2 ORDER BY r.k", "k\tk1\n" + nulls}
            };
            for (String[] query : queries) {
                assertBatch(query[0], query[1], null);
                assertBatchMatchesLegacy(query[0]);
            }
            assertExplain(queries[3][0], """
                    ----------------------------------------------
                    | Id | Operation           | Table | Workers |
                    ----------------------------------------------
                    |  0 | Sort                |       |       1 |
                    |  1 | └─Projection        |       |       1 |
                    |* 2 |   └─Hash Right Join |       |       1 |
                    |  3 |     ├─Empty Scan    |       |       1 |
                    |  4 |     └─Hash Build    |       |       1 |
                    |  5 |       └─Table Scan  | r     |       1 |
                    ----------------------------------------------
                    
                      0 - keys: [k]
                      1 - columns: [r.k, f.k AS k1]
                      2 - condition: f.lk = r.lk
                          filter: false
                    """);
            // the empty input still checks the reads of the tables of the input it replaces, at every opening
            final StringSink authorized = new StringSink();
            final boolean[] isDenied = {false};
            final AllowAllSecurityContext securityContext = new AllowAllSecurityContext() {
                @Override
                public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
                    authorizeSelectOnAnyColumn(tableToken);
                }

                @Override
                public void authorizeSelectOnAnyColumn(TableToken tableToken) {
                    authorized.put(tableToken.getTableName()).put('\n');
                    if (isDenied[0] && Chars.equals(tableToken.getTableName(), "l")) {
                        throw CairoException.nonCritical().put("permission denied");
                    }
                }
            };
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0)) {
                context.with(securityContext, null, null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                for (String[] query : queries) {
                    final StringSink expected = new StringSink();
                    for (QueryEngine queryEngine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                        context.setQueryEngine(queryEngine);
                        isDenied[0] = false;
                        authorized.clear();
                        try (RecordCursorFactory factory = engine.select(query[0], context)) {
                            factory.getCursor(context).close();
                            if (queryEngine == QueryEngine.LEGACY) {
                                expected.put(distinctLines(authorized));
                            } else {
                                TestUtils.assertEquals(query[0], expected, distinctLines(authorized));
                            }
                            isDenied[0] = true;
                            final CairoException denied = Assert.assertThrows(query[0], CairoException.class, () -> factory.getCursor(context).close());
                            TestUtils.assertContains(denied.getFlyweightMessage(), "permission denied");
                        }
                    }
                    TestUtils.assertContains(expected, "l");
                }
            }
        });
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE pl AS (SELECT (x + 8)::INT k, x lk, timestamp_sequence('2024-01-01T20:00', 600_000) ts FROM long_sequence(20_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE pr AS (SELECT x::INT k, x lk, timestamp_sequence('2024-01-01T20:00', 6_000_000) ts FROM long_sequence(3_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String failing = "(SELECT * FROM pl WHERE lk > (SELECT x FROM long_sequence(2)))";
            for (String sql : new String[]{
                    "SELECT count(), count(f.k), sum(r.k) FROM pr r LEFT JOIN " + failing + " f ON f.lk = r.lk AND 1 = 2",
                    "SELECT count(), count(f.k), sum(r.k) FROM " + failing + " f RIGHT JOIN pr r ON f.lk = r.lk AND 1 = 2",
                    "SELECT r.k, f.k FROM pr r LEFT JOIN " + failing + " f ON f.lk = r.lk AND 1 = 2 WHERE r.k > 2_990"
            }) {
                assertParallelMatchesLegacy(compiler, context, sql);
            }
        });
    }

    @Test
    public void testCorrectRuntimeIntervalsBoundTheScansJoinsReadDirectly() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE l AS (SELECT ('s' || (x % 3))::SYMBOL sym, x lk, '2024-01-01T02:30'::TIMESTAMP ex, "
                    + "timestamp_sequence('2024-01-01', 900_000_000) ts FROM long_sequence(150)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE r AS (SELECT ('s' || (x % 3))::SYMBOL sym, x k, '2024-01-01T02:30'::TIMESTAMP ex, "
                    + "timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY DAY", context);
            // a scan extracts the intervals that runtime values bound from the predicate the plan fuses with it, also where a
            // join reads the scan without its filter node: the drivers of a hash probe, a frame lookup and a block join read
            // the master, and a HORIZON JOIN matches the rows of its filtered slave; each query names the qualifier of the
            // columns its predicate reads first
            final String[][] queries = {
                    {"", "SELECT ts, lk FROM l WHERE %s"},
                    {"l.", "SELECT l.ts, r.k FROM l LEFT JOIN r ON r.sym = l.sym WHERE %s"},
                    {"l.", "SELECT r.k, l.ts, avg(l.lk), count(), count(r.k) FROM l LEFT JOIN r ON r.sym = l.sym WHERE %s GROUP BY 1, 2 ORDER BY 1, 2"},
                    {"", "SELECT l.ts, r.k FROM (l WHERE %s) l ASOF JOIN r ON (sym)"},
                    {"", "SELECT l.ts, r.k FROM (l WHERE %s) l CROSS JOIN r WHERE r.k < 3"},
                    {"", "SELECT h.offset, count(), sum(r.k) FROM l HORIZON JOIN (r WHERE %s AND k > 3) r ON (sym) RANGE FROM 0s TO 1h STEP 30m AS h ORDER BY 1"},
            };
            // an exclusion in bind form, then its values as bind text and as a literal: inside the interval, at its lower and
            // upper bounds, before the data, NULL, the fuzz case's cast of a BYTE, and a column, which holds 02:30
            final String[][] exclusions = {
                    {":x::TIMESTAMP", "2024-01-01T02:30:00.000000Z", "'2024-01-01T02:30:00.000000Z'::TIMESTAMP", "2024-01-01T02:00:00.000000Z",
                            "'2024-01-01T02:00:00.000000Z'::TIMESTAMP", "2024-01-01T03:00:00.000000Z", "'2024-01-01T03:00:00.000000Z'::TIMESTAMP",
                            "2023-12-31T00:00:00.000000Z", "'2023-12-31T00:00:00.000000Z'::TIMESTAMP", null, "NULL::TIMESTAMP"},
                    {"(:x::BYTE)::TIMESTAMP", "55", "(55::BYTE)::TIMESTAMP"},
                    {"%sex", null, "%sex"},
            };
            // the interval holds rows of both tables, then none: it starts after the last row
            final String[][] intervals = {
                    {"2024-01-01T02:00:00.000000Z", "2024-01-01T03:00:00.000000Z"},
                    {"2024-01-02T17:00:00.000000Z", "2024-01-04T17:00:00.000000Z"},
            };
            final String predicate = "%1$sts != %2$s AND %1$sts >= %3$s AND %1$sts < %4$s";
            final BindVariableService bindings = context.getBindVariableService();
            for (String[] query : queries) {
                for (String[] exclusion : exclusions) {
                    final String bindSql = String.format(query[1], String.format(predicate, query[0], String.format(exclusion[0], query[0]),
                            ":lo::TIMESTAMP", ":hi::TIMESTAMP"));
                    // each factory evaluates the intervals of the values bound as it opens
                    bindings.clear();
                    bindings.setStr("x", exclusion[1]);
                    bindings.setStr("lo", intervals[0][0]);
                    bindings.setStr("hi", intervals[0][1]);
                    final QueryEngine previousEngine = context.getQueryEngine();
                    try {
                        context.setQueryEngine(QueryEngine.LEGACY);
                        try (RecordCursorFactory legacy = compiler.compile(bindSql, context).getRecordCursorFactory()) {
                            context.setQueryEngine(QueryEngine.BATCH);
                            try (RecordCursorFactory batch = compiler.compile(bindSql, context).getRecordCursorFactory()) {
                                for (String[] interval : intervals) {
                                    for (int i = 1; i < exclusion.length; i += 2) {
                                        final String literalSql = String.format(query[1], String.format(predicate, query[0],
                                                String.format(exclusion[i + 1], query[0]), "'" + interval[0] + "'::TIMESTAMP", "'" + interval[1] + "'::TIMESTAMP"));
                                        final String expected = printRows(compiler, context, literalSql, QueryEngine.LEGACY);
                                        assertRowsMatchLegacy(compiler, context, literalSql, expected, printRows(compiler, context, literalSql, QueryEngine.BATCH));
                                        bindings.clear();
                                        bindings.setStr("x", exclusion[i]);
                                        bindings.setStr("lo", interval[0]);
                                        bindings.setStr("hi", interval[1]);
                                        TestUtils.assertEquals(bindSql, expected, print(legacy, context));
                                        assertRowsMatchLegacy(compiler, context, bindSql, expected, print(batch, context));
                                    }
                                }
                            }
                        }
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
            }
            bindings.clear();
            bindings.setStr("x", "2024-01-01T02:30:00.000000Z");
            bindings.setStr("lo", "2024-01-01T02:00:00.000000Z");
            bindings.setStr("hi", "2024-01-01T03:00:00.000000Z");
            TestUtils.assertEquals("""
                            ts\tlk
                            2024-01-01T02:00:00.000000Z\t9
                            2024-01-01T02:15:00.000000Z\t10
                            2024-01-01T02:45:00.000000Z\t12
                            """,
                    printRows(compiler, context, "SELECT l.ts, l.lk FROM (l WHERE ts != :x::TIMESTAMP AND ts >= :lo::TIMESTAMP AND ts < :hi::TIMESTAMP) l "
                            + "ASOF JOIN r ON (sym)", QueryEngine.BATCH));
            final String plan = printRows(compiler, context, "EXPLAIN SELECT l.ts, r.k FROM l LEFT JOIN r ON r.sym = l.sym "
                    + "WHERE l.ts != :x::TIMESTAMP AND l.ts >= :lo::TIMESTAMP AND l.ts < :hi::TIMESTAMP", QueryEngine.BATCH);
            TestUtils.assertContains(plan, "Hash Left Join  |       |       4 |");
            TestUtils.assertContains(plan, "intervals: l.ts != :x::TIMESTAMP AND l.ts >= :lo::TIMESTAMP AND l.ts < :hi::TIMESTAMP");
            // the fuzz case: a bind variable bounds the scan beside literal intervals that hold no row
            bindings.clear();
            bindings.setStr("b0", "55");
            TestUtils.assertEquals("e0\te1\ta0\ta1\ta2\n", printRows(compiler, context, "SELECT r.k AS e0, l.ts AS e1, avg(l.lk) AS a0, count() AS a1, "
                    + "count(r.k) AS a2 FROM l LEFT JOIN r ON r.sym = l.sym WHERE (l.ts != (:b0::BYTE)::TIMESTAMP) "
                    + "AND (l.ts >= '2024-01-02T17:00:00.000000Z' AND l.ts < '2024-01-04T17:00:00.000000Z') GROUP BY 1, 2", QueryEngine.BATCH));
        });
    }

    @Test
    public void testCountOfCrossJoinExceedingLongRange() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1024 * 1024);
        assertMemoryLeak(() -> {
            final String from = " FROM long_sequence(4294967296) a CROSS JOIN long_sequence(2147483648) b";
            assertBatch("SELECT count()" + from, "count\n9223372036854775807\n", null);
            assertBatch("SELECT count(), count(*) c FROM long_sequence(9223372036854775807)",
                    "count\tc\n9223372036854775807\t9223372036854775807\n", null);
            final String smallBuild = " FROM long_sequence(4611686018427387904) a CROSS JOIN long_sequence(2) b";
            assertBatch("SELECT count() FROM (SELECT a.x" + smallBuild + " LIMIT 5,8)", "count\n3\n", null);
            assertBatch("SELECT count() FROM (SELECT * FROM (SELECT a.x" + smallBuild + " LIMIT 10) LIMIT -3)", "count\n3\n", null);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final String sql = "SELECT count() FROM (SELECT a.x" + from + " LIMIT 0,-1)";
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(Long.MAX_VALUE, cursor.getRecord().getLong(0));
                    Assert.assertFalse(cursor.hasNext());
                } catch (CairoException e) {
                    Assert.assertTrue(e.isOutOfMemory());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testCoveringIndexAcrossDriverBatches() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL INDEX TYPE POSTING INCLUDE (v, s), v LONG, s VARCHAR)"
                    + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO t SELECT timestamp_sequence(0, 10000000L), ('k' || x % 4)::symbol, x, x::varchar FROM long_sequence(40000)", context);
            context.changePageFrameSizes(256, 6000);
            try {
                final String from = " FROM t WHERE k IN ('k2', 'k0', 'absent')";
                assertParallelMatchesLegacy(compiler, context, "SELECT k, s, v" + from);
                assertParallelMatchesLegacy(compiler, context, "SELECT v" + from + " ORDER BY v DESC LIMIT 2100");
                assertParallelMatchesLegacy(compiler, context, "SELECT k, v, s" + from + " AND v < 32000 LATEST ON ts PARTITION BY k");
                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
                assertParallelMatchesLegacy(compiler, context, "SELECT k, v, s" + from);
                assertParallelMatchesLegacy(compiler, context, "SELECT k, v, s" + from + " AND v < 2000 LATEST ON ts PARTITION BY k");
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testCoveringIndexColumnRunsAcrossGenerations() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL INDEX TYPE POSTING INCLUDE(ts, v, d, s, vc, bin, a),"
                    + " v LONG, d DECIMAL(38,10), s STRING, vc VARCHAR, bin BINARY, a DOUBLE[])"
                    + " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            for (int gen = 0; gen < 3; gen++) {
                execute("INSERT INTO t SELECT (" + gen * 2500 + " + x)::TIMESTAMP, CASE x%8 WHEN 0 THEN NULL WHEN 1 THEN 'B' ELSE 'A' END,"
                        + " x, rnd_decimal(38,10,7), rnd_str(2,24,3), rnd_varchar(2,32,5), rnd_bin(1,9,4),"
                        + " CASE WHEN x%7=0 THEN NULL ELSE ARRAY[x::DOUBLE,(x+1)::DOUBLE] END FROM long_sequence(2500)");
                engine.releaseAllWriters();
            }
            execute("CREATE TABLE oracle AS (SELECT * FROM t) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            for (String ending : new String[]{" ORDER BY ts", " ORDER BY ts DESC LIMIT 2070", " AND v<2001 LATEST ON ts PARTITION BY k ORDER BY ts"}) {
                final String projection = "SELECT ts,k,v,d,s,vc,bin,a FROM ";
                final String filter = " WHERE k IN ('A','B',null)" + ending;
                final StringSink expected = new StringSink();
                printSql(projection + "oracle" + filter, expected);
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(projection + "t" + filter)) {
                    assertFactory(expected, factory);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testCrossSegmentAdmitAndPublishHoldNoPages() throws Exception {
        // Two Parquet segments under a tight memory limit on 4 workers: parked drivers in OrderedGather.admit()
        // and OrderedGather.publish() must release both reservedPageBytes and framePageBytes (hasPages() == false)
        // so cross-segment execution never deadlocks.
        runParallel(4, (engine, compiler, context) -> {
            for (String ddl : SEGMENT_FRAME_LOOKUP_TABLES) {
                engine.execute(ddl, context);
            }
            engine.execute("ALTER TABLE m CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            engine.execute("ALTER TABLE q CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            for (String sql : new String[]{
                    "SELECT m.id, q.id FROM m ASOF JOIN q ON (vk)",
                    "SELECT id, vk FROM m UNION ALL SELECT id, vk FROM q"
            }) {
                final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink rows = new StringSink();
                    for (int run = 0; run < 2; run++) {
                        final PlanAnalysis evidence = memoryFloorRows(factory, context, 24L << 20, rows);
                        Assert.assertNotNull(sql, evidence);
                        TestUtils.assertEquals(sql + " run=" + run, expected, rows);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testExecutionReadsTheRowsOfABatchWithoutATaskWaitLookup() throws Exception {
        // the cursor reads each row of its batch after the first without a pull, so a row looks up no task-wait sink,
        // whose lookup reads the fiber-local slots of the thread: with the slots of the thread's carrier gone, the rest
        // of the first batch of long_sequence, BATCH_ROW_COUNT rows, reads, and only the pull of the next batch fails on
        // them; once they are back, the cursor reads on
        assertMemoryLeak(() -> {
            final int carrier = CarrierIdentity.bind();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select("SELECT x FROM long_sequence(5_000)");
                     RecordCursor cursor = factory.getBaseFactory().getCursor(sqlExecutionContext)) {
                    final Record record = cursor.getRecord();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, record.getLong(0));
                    final AtomicLong rows = new AtomicLong(1);
                    final IllegalStateException noSlots;
                    FiberLocal.releaseCarrier(carrier);
                    try {
                        noSlots = Assert.assertThrows(IllegalStateException.class, () -> {
                            while (cursor.hasNext()) {
                                Assert.assertEquals(rows.incrementAndGet(), record.getLong(0));
                            }
                        });
                    } finally {
                        FiberLocal.bindCarrier(carrier);
                    }
                    TestUtils.assertContains(noSlots.getMessage(), "carrier has no Fiber-local slots");
                    Assert.assertEquals(BatchRuntime.BATCH_ROW_COUNT, rows.get());
                    while (cursor.hasNext()) {
                        Assert.assertEquals(rows.incrementAndGet(), record.getLong(0));
                    }
                    Assert.assertEquals(5_000, rows.get());
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                CarrierIdentity.unbind();
            }
        });
    }

    @Test
    public void testFrameAdmissionLookupsReserveWhatTheirFramesHold() throws Exception {
        // under a limit a frame lookup of a driver keeps decoded the frame its record reads and the frame its frame
        // memory reads, and no more beside them than it reserved, and its steps measure what its frames take at once,
        // which its reservation covers beside the pages a decode holds, see assertFrameAdmissionEvidence. Before, a
        // lookup reserved four times the decompressed pages of the largest frame, 2x of which ran at 16 MiB and failed at
        // 24 and 32 MiB, and kept up to four frames decoded, past what it reserved. At 16, 24 and 32 MiB on 4 workers the
        // ASOF and HORIZON JOIN return legacy's rows
        runParallel(4, (engine, compiler, context) -> {
            for (String ddl : SEGMENT_FRAME_LOOKUP_TABLES) {
                engine.execute(ddl, context);
            }
            engine.execute("ALTER TABLE q CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            for (String[] shape : SEGMENT_FRAME_LOOKUP_SHAPES) {
                final String sql = shape[0];
                final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final StringSink rows = new StringSink();
                    for (long limit : new long[]{16L << 20, 24L << 20, 32L << 20}) {
                        final PlanAnalysis evidence = memoryFloorRows(factory, context, limit, rows);
                        Assert.assertNotNull(sql, evidence);
                        TestUtils.assertEquals(sql, expected, rows);
                        assertFrameAdmissionEvidence(sql, evidence);
                    }
                    // without a limit a lookup reserves nothing and keeps the frames its pool caches
                    final PlanAnalysis unlimited = memoryFloorRows(factory, context, 0, rows);
                    Assert.assertNotNull(sql, unlimited);
                    TestUtils.assertEquals(sql, expected, rows);
                    Assert.assertEquals(sql, 0, unlimited.getMetric(PlanAnalysis.Metric.FRAME_BYTES));
                    Assert.assertEquals(sql, 0, unlimited.getMetric(PlanAnalysis.Metric.FRAME_PAGE_BYTES));
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
            engine.execute("DROP TABLE m", context);
            engine.execute("DROP TABLE q", context);
        });
        // on one worker the master rows of one hour are one morsel of the one driver, whose lookup starts before any
        // lookup measured its frames, so its reservation grows to what its steps measure: the frames of that hour and
        // of the hour before
        runOnOneThread((engine, compiler, context) -> {
            for (String ddl : SEGMENT_FRAME_LOOKUP_TABLES) {
                engine.execute(ddl, context);
            }
            engine.execute("ALTER TABLE q CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            final String hour = "SELECT m.id, q.id FROM (m WHERE ts IN '2024-01-01T05') m ASOF JOIN q ON (vk)";
            assertPlanLine(compiler, context, hour, "Frame Lookup", 1);
            final String expected = printRows(compiler, context, hour, QueryEngine.LEGACY);
            final QueryEngine previousEngine2 = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(hour, context).getRecordCursorFactory()) {
                final StringSink rows = new StringSink();
                final PlanAnalysis evidence = memoryFloorRows(factory, context, FRAME_ADMISSION_LIMIT, rows);
                Assert.assertNotNull(hour, evidence);
                TestUtils.assertEquals(hour, expected, rows);
                assertFrameAdmissionEvidence(hour, evidence);
            } finally {
                context.setQueryEngine(previousEngine2);
            }
        });
    }

    @Test
    public void testFrameAdmissionTimeJoinsWaitForAPartitionInTheMiddleOfABatch() throws Exception {
        // a driver that wants a partition which another one opens waits in the middle of a batch, and lets go of the decoded
        // frames of its table meanwhile: the join goes on with the batch and returns legacy's rows. The first partition that a
        // step opens stays closed until such a driver left its step
        final CountDownLatch[] release = new CountDownLatch[1];
        // the pipeline of the driver that a thread runs, while that is in a stage and has not told of another wait
        final ConcurrentHashMap<Thread, StageChain> stepping = new ConcurrentHashMap<>();
        final AtomicReference<Thread> opener = new AtomicReference<>();
        final AtomicInteger timeouts = new AtomicInteger();
        final TestWorkerPool pool = new TestWorkerPool("batch-parallel", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        pool.assign(_ -> {
            // the worker of a driver that waits takes other work
            if (stepping.remove(Thread.currentThread()) != null && opener.get() != null) {
                release[0].countDown();
            }
            return false;
        });
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE m AS (SELECT x id, (x % 7)::SYMBOL k, timestamp_sequence('2024-01-01', 2_000_000) ts"
                    + " FROM long_sequence(21_600)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE s AS (SELECT x id, (x % 7)::SYMBOL k, x * 3 v, timestamp_sequence('2024-01-01', 3_000_000) ts"
                    + " FROM long_sequence(14_400)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            // the native partitions between the Parquet ones open when a driver comes to them
            engine.execute("ALTER TABLE s CONVERT PARTITION TO PARQUET LIST '2024-01-01T00', '2024-01-01T02', '2024-01-01T04', '2024-01-01T06', '2024-01-01T08', '2024-01-01T10'", context);
            engine.setReaderListener((reader, _) -> {
                if (stepping.containsKey(Thread.currentThread()) && "s".equals(reader.getTableToken().getTableName()) && opener.compareAndSet(null, Thread.currentThread())) {
                    stepping.remove(Thread.currentThread());
                    try {
                        if (!release[0].await(20, TimeUnit.SECONDS)) {
                            timeouts.incrementAndGet();
                        }
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                }
            });
            for (String sql : new String[]{
                    "SELECT m.id, s.id, s.v FROM m ASOF JOIN s ON (k)",
                    "SELECT m.id, s.id, s.v FROM m LT JOIN s",
                    "SELECT m.id, h.offset, s.v FROM m HORIZON JOIN s ON (k) LIST (0s, 5s) AS h",
                    "SELECT m.id, sum(s.v) v, count() c FROM m WINDOW JOIN s ON (k) RANGE BETWEEN 30 seconds PRECEDING AND 30 seconds FOLLOWING EXCLUDE PREVAILING"
            }) {
                final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    engine.releaseAllReaders();
                    opener.set(null);
                    stepping.clear();
                    release[0] = new CountDownLatch(1);
                    engine.getBatchTestHooks().setGatherWaitObserver(_ -> stepping.remove(Thread.currentThread()));
                    engine.getBatchTestHooks().setPageWaitObserver(() -> stepping.remove(Thread.currentThread()));
                    engine.getBatchTestHooks().setPendingInjection((pipeline, _, stage) -> {
                        // the slices of a WINDOW JOIN have a pipeline of their own, which runs in a stage of the driver's
                        if (stage >= 0) {
                            stepping.putIfAbsent(Thread.currentThread(), pipeline);
                        } else {
                            stepping.remove(Thread.currentThread(), pipeline);
                        }
                    });
                    final StringSink rows = new StringSink();
                    Assert.assertNotNull(sql, memoryFloorRows(factory, context, 64L << 20, rows));
                    TestUtils.assertEquals(sql, expected, rows);
                    Assert.assertNotNull(sql, opener.get());
                    Assert.assertEquals(sql, 0, timeouts.get());
                } finally {
                    engine.getBatchTestHooks().setPendingInjection(null);
                    engine.getBatchTestHooks().setPageWaitObserver(null);
                    engine.getBatchTestHooks().setGatherWaitObserver(null);
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testFrameKeepDriverDecodesEachFrameOnceAcrossMorsels() throws Exception {
        // the one driver of an execution on one worker claims the 27 hourly morsels of m from its second hour on in
        // order, and the ASOF JOIN's lookup reads q's frame of each hour and of the hour before: under a 64 MiB and a
        // 100 MiB limit, where its reservation fits, the lookup keeps its frames from one morsel to the next and decodes
        // each frame of q at most once, as many times as without a limit. Before, the driver let go of the frames at
        // every morsel end, and the next morsel decoded the frame of the hour before again, about twice as often
        runOnOneThread((engine, compiler, context) -> {
            for (String ddl : SEGMENT_FRAME_LOOKUP_TABLES) {
                engine.execute(ddl, context);
            }
            engine.execute("ALTER TABLE q CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            final String sql = "SELECT m.id, q.id FROM (m WHERE ts >= '2024-01-01T01') m ASOF JOIN q ON (vk)";
            assertPlanLine(compiler, context, sql, "Frame Lookup", 1);
            final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                final StringSink rows = new StringSink();
                final PlanAnalysis unlimited = memoryFloorRows(factory, context, 0, rows);
                Assert.assertNotNull(unlimited);
                TestUtils.assertEquals(expected, rows);
                Assert.assertEquals(27, unlimited.getMetric(PlanAnalysis.Metric.MORSELS));
                // q has 28 frames, which no execution decodes twice
                Assert.assertTrue(String.valueOf(unlimited.getMetric(PlanAnalysis.Metric.FRAME_DECODES)), unlimited.getMetric(PlanAnalysis.Metric.FRAME_DECODES) <= 28);
                for (long limit : new long[]{64L << 20, 100L << 20}) {
                    final PlanAnalysis evidence = memoryFloorRows(factory, context, limit, rows);
                    Assert.assertNotNull(evidence);
                    TestUtils.assertEquals(expected, rows);
                    Assert.assertEquals(unlimited.getMetric(PlanAnalysis.Metric.FRAME_DECODES), evidence.getMetric(PlanAnalysis.Metric.FRAME_DECODES));
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testFuzzFixLimitOverCrossAndBlockJoinsEvaluatesTheRowsLegacyEvaluates() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final TestWorkerPool pool = new TestWorkerPool("limit-block-joins", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 4)
            ) {
                // the predicate counts each row it evaluates, but the one of v = %1$d, which waits; %2$d is the LIMIT
                final String predicate = "((v <> %1$d AND test_latched_counter()) OR wait_wal_table('waiting'))";
                // unkeyed joins, which run in the drivers of the master's scan unless its filter waits: the two right
                // rows match every master row but the first of the last join, which none matches, and the second, which
                // one does
                final String[] shapes = {
                        "SELECT a.v, b.v FROM (w WHERE " + predicate + ") a CROSS JOIN (u WHERE v < 3) b LIMIT %2$d",
                        "SELECT a.v, b.v FROM (w WHERE " + predicate + ") a JOIN (u WHERE v < 3) b ON a.v + b.v > 0 LIMIT %2$d",
                        "SELECT a.v, b.v FROM (w WHERE " + predicate + ") a LEFT JOIN (u WHERE v < 3) b ON a.v + b.v > 0 LIMIT %2$d",
                        "SELECT a.v, b.v FROM (w WHERE " + predicate + ") a JOIN (u WHERE v < 3) b ON a.v > b.v LIMIT %2$d",
                };
                final String[] driverJoins = {"Cross Join", "Cross Join", "Nested Loop Left Join", "Cross Join"};
                // n inside the first batch and across its end, with the wait beyond the rows read and inside them
                final int[] limits = {10, 2_100, 10, 2_100};
                final int[] waits = {4_000, 4_000, 5, 2_090};
                for (int shape = 0; shape < shapes.length; shape++) {
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try {
                        final StringSink plan = new StringSink();
                        TestUtils.printSql(compiler, context, "EXPLAIN " + String.format(shapes[shape].replace(" AND test_latched_counter()", "").replace(" OR wait_wal_table('waiting')", ""), 4_000, 10), plan);
                        final String driverJoin = driverJoins[shape];
                        final String join = plan.toString().lines().filter(line -> line.contains(driverJoin)).findFirst().orElseThrow();
                        Assert.assertTrue(join, join.endsWith("|       4 |"));
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                    for (int i = 0; i < limits.length; i++) {
                        final int n = limits[i];
                        final int read = shape == 3 ? (n + 4) / 2 : (n + 1) / 2;
                        final int evaluated = read - (waits[i] <= read ? 1 : 0);
                        final String sql = String.format(shapes[shape], waits[i], n);
                        // legacy waits in place, so it reads the table once its WAL is applied
                        execute("INSERT INTO waiting VALUES (" + i + ")");
                        drainWalQueue();
                        final StringSink expected = new StringSink();
                        TestLatchedCounterFunctionFactory.reset(null);
                        context.setParallelFilterEnabled(false);
                        try {
                            TestUtils.printSql(compiler, context, sql, expected);
                        } finally {
                            context.setParallelFilterEnabled(true);
                        }
                        Assert.assertEquals(sql, evaluated, TestLatchedCounterFunctionFactory.getCount());
                        execute("INSERT INTO waiting VALUES (" + i + ")");
                        TestLatchedCounterFunctionFactory.reset(null);
                        final StringSink actual = new StringSink();
                        Assert.assertEquals(sql, waits[i] <= read ? 1 : 0, pollWalWaits(compiler, context, sql, actual));
                        Assert.assertEquals(sql, evaluated, TestLatchedCounterFunctionFactory.getCount());
                        TestUtils.assertEquals(sql, expected, actual);
                    }
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testFuzzFixOuterJoinOnFalseReadsNoRowOfTheInputItNullExtends() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l AS (SELECT (x + 8)::INT k, x lk, timestamp_sequence('2024-01-01T20:00', 600_000) ts FROM long_sequence(10_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE r AS (SELECT x::INT k, x lk, timestamp_sequence('2024-01-02', 600_000_000) ts FROM long_sequence(5)) "
                    + "TIMESTAMP(ts) PARTITION BY DAY");
            // the ON residual is constant false, so the step NULL-extends every row of the input it keeps and reads no row
            // of the other one, whose casts fail on every row: the WHERE then drops every NULL-extended row, as in
            // PostgreSQL, whose planner proves the join empty before reading either input
            final String cast = "(l.k - 742334L)::DECIMAL(2,0) > 31::DECIMAL(18,0)";
            final String onFalse = "l.lk = r.lk AND -74685.3::DECIMAL(76,1) >= 413142.5598::DECIMAL(38,4)";
            final String aggregates = "SELECT sum(l.lk::DOUBLE), count(), count(l.k) FROM ";
            final String none = "sum\tcount\tcount1\nnull\t0\t0\n";
            final String[][] queries = {
                    {aggregates + "l RIGHT JOIN r ON " + onFalse + " WHERE " + cast, none},
                    {aggregates + "l RIGHT JOIN r ON " + onFalse + " WHERE " + cast + " AND l.ts >= '2024-01-01T20:00' AND l.ts < '2024-01-01T21:00'", none},
                    {aggregates + "r LEFT JOIN l ON " + onFalse + " WHERE " + cast, none},
                    {aggregates + "(l WHERE " + cast + ") l RIGHT JOIN r ON " + onFalse, "sum\tcount\tcount1\nnull\t5\t0\n"},
            };
            for (String[] query : queries) {
                final StringSink legacy = new StringSink();
                printSql(query[0], legacy);
                TestUtils.assertEquals(query[0], query[1], legacy);
                assertBatchMatchesLegacy(query[0]);
            }
            final String rows = "SELECT r.k, l.k FROM r LEFT JOIN (l WHERE " + cast + ") l ON " + onFalse;
            assertBatch(rows, "k\tk1\n1\tnull\n2\tnull\n3\tnull\n4\tnull\n5\tnull\n", null);
            assertBatchMatchesLegacy(rows);
            // the step reads an empty input in place of the one it reads no row of, which it never opens
            assertExplain(rows, """
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |  0 | Projection       |       |       1 |
                    |* 1 | └─Hash Left Join |       |       1 |
                    |  2 |   ├─Table Scan   | r     |       1 |
                    |  3 |   └─Hash Build   |       |       1 |
                    |  4 |     └─Empty Scan |       |       1 |
                    -------------------------------------------
                    
                      0 - columns: [r.k, l.k AS k1]
                      1 - condition: r.lk = l.lk
                          filter: false
                    """);
            // the drivers of a parallel scan probe a keyed step only when the step reads the rows of both inputs
            final TestWorkerPool pool = new TestWorkerPool("outer-join-on-false", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 4)
            ) {
                for (String[] query : queries) {
                    assertParallelMatchesLegacy(compiler, context, query[0]);
                }
                assertParallelMatchesLegacy(compiler, context, rows);
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testGroupingSetsManyKeysAcrossBatchesAndFrames() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            // by the column with the set of a row
            final String[][] queries = {
                    {"SELECT a_long, a_int, grouping_id(a_long, a_int) g, count() c, sum(a_double) s, first(a_varchar) f, count_distinct(a_short) cd FROM all_types GROUP BY CUBE(a_long, a_int)", "2"},
                    {"SELECT a_varchar, a_string, grouping_id(a_varchar, a_string) g, count() c, max(a_long) m FROM all_types GROUP BY ROLLUP(a_varchar, a_string)", "2"},
                    {"SELECT a_int, grouping(a_int) g, count() c FROM all_types WHERE a_boolean GROUP BY GROUPING SETS ((a_int), (), (a_int))", "1"}
            };
            for (String[] query : queries) {
                assertBatchSumsMatchLegacy(query[0], text -> sortedRuns(text, Integer.parseInt(query[1])));
            }
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                for (String[] query : queries) {
                    assertBatchSumsMatchLegacy(query[0], text -> sortedRuns(text, Integer.parseInt(query[1])));
                }
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testHashJoinCompactLongKeysKeepDuplicatesAcrossPartitions() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            // the drivers partition a table by the places of its keys from 262,144 rows on, and one of keys that lie far apart,
            // which hashes them, from 65,536 rows on
            engine.execute("CREATE TABLE p AS (SELECT x id, x * 11 % 131_904 - 65_952 k FROM long_sequence(12_288))", context);
            engine.execute("CREATE TABLE b AS (SELECT x v, 2 * (x % 65_536) - 65_536 k FROM long_sequence(262_144))", context);
            engine.execute("CREATE TABLE far_p AS (SELECT x id, (x * 3 % 33_600 - 16_800) * 1_000_003 k FROM long_sequence(12_288))", context);
            engine.execute("CREATE TABLE far_b AS (SELECT x v, (2 * (x % 16_384) - 16_384) * 1_000_003 k FROM long_sequence(65_536))", context);
            context.changePageFrameSizes(128, 128);
            final AtomicBoolean partitioned = new AtomicBoolean();
            engine.getBatchTestHooks().setMergeObserver((_, _, tasks) -> {
                if (tasks > 1) {
                    partitioned.set(true);
                }
            });
            try {
                for (String prefix : new String[]{"", "far_"}) {
                    // Each key occurs in four different morsels. Compare the rows, including those of a mapped probe.
                    final String sql = "SELECT p.id, b.v FROM " + prefix + "p p LEFT JOIN " + prefix + "b b ON p.k = b.k";
                    partitioned.set(false);
                    assertParallelMatchesLegacy(compiler, context, sql);
                    Assert.assertTrue(sql, partitioned.get());
                    assertParallelMatchesLegacy(compiler, context, sql + " AND b.v < p.id WHERE p.id % 3 <> 0");
                }
            } finally {
                engine.getBatchTestHooks().setMergeObserver(null);
            }
        });
    }

    @Test
    public void testHashJoinPlansBuildPartitionsFromExactRowCount() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT (x * 7 % 90_000)::int k, x * 7 % 90_000 * 1_000_003 far, x id FROM long_sequence(20_000))", context);
            engine.execute("CREATE TABLE big AS (SELECT x::int k, x * 1_000_003 far, x w FROM long_sequence(300_000))", context);
            // a build of more than one partition merges them in as many tasks
            final AtomicBoolean isPartitioned = new AtomicBoolean();
            engine.getBatchTestHooks().setMergeObserver((_, _, tasks) -> {
                if (tasks > 1) {
                    isPartitioned.set(true);
                }
            });
            try {
                // the build scan reports 300,000 rows; the filter keeps some of them, and the kernel's threshold decides on the
                // rows the build collected: 16,384 rows for drivers that run already, whether the table finds them by hash or
                // by the places of keys that lie together
                final int threshold = 16_384;
                for (String key : new String[]{"far", "k"}) {
                    for (int rows : new int[]{999, threshold - 1, threshold, 80_000}) {
                        final String sql = "SELECT t.id, b.w FROM (SELECT * FROM t WHERE id > 0) t JOIN (SELECT * FROM big WHERE k <= " + rows + ") b ON t." + key + " = b." + key;
                        isPartitioned.set(false);
                        assertParallelMatchesLegacy(compiler, context, sql);
                        Assert.assertEquals(sql, rows >= threshold, isPartitioned.get());
                    }
                }
            } finally {
                engine.getBatchTestHooks().setMergeObserver(null);
            }
        });
    }

    @Test
    public void testHashJoinReadsWideNativeBuildPayloadOnMatch() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table l as (select (x * 6000)::int id from long_sequence(3))");
            execute("create table r as (select x::int id, '" + "z".repeat(2048) + "'::varchar payload from long_sequence(12000))");
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, buildReadLimit(engine, "r", "payload", 2L << 20, 1));
            try {
                assertBatch("select l.id, length(r.payload) n from l left join r on l.id = r.id", "id\tn\n6000\t2048\n12000\t2048\n18000\t-1\n", null);
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testHashJoinReopensAcrossBuildBucketSizes() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE p AS (SELECT x::INT near, (x * 200_003)::INT far FROM long_sequence(8_192))", context);
            engine.execute("CREATE TABLE b (near INT, far INT, v LONG)", context);
            final AtomicBoolean partitioned = new AtomicBoolean();
            engine.getBatchTestHooks().setMergeObserver((_, _, tasks) -> {
                if (tasks > 1) {
                    partitioned.set(true);
                }
            });
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                // the drivers partition a table by the places of its keys from 262,144 rows on, and one of keys that lie far
                // apart, which hashes them, from 65,536 rows on
                for (String key : new String[]{"near", "far"}) {
                    final int many = key.equals("near") ? 270_000 : 70_000;
                    final String sql = "SELECT p.near, b.v FROM p LEFT JOIN b ON p." + key + " = b." + key + " ORDER BY p.near, b.v";
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (int rows : new int[]{999, many, 0, 37}) {
                            engine.execute("TRUNCATE TABLE b", context);
                            if (rows > 0) {
                                engine.execute("INSERT INTO b SELECT (x % 40_000)::INT, (x % 2_000 * 200_003)::INT, x FROM long_sequence(" + rows + ")", context);
                            }
                            final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                            context.setQueryEngine(QueryEngine.BATCH);
                            partitioned.set(false);
                            TestUtils.assertEquals(expected, printFactoryRows(factory, context));
                            Assert.assertEquals(key + " " + rows, rows == many, partitioned.get());
                        }
                    }
                }
            } finally {
                engine.getBatchTestHooks().setMergeObserver(null);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testHashJoinReopensAcrossLongKeyRanges() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE b (v LONG, k LONG)", context);
            engine.execute("INSERT INTO b SELECT x, x FROM long_sequence(8)", context);
            engine.execute("CREATE TABLE p AS (SELECT x id, CASE x % 10 WHEN 0 THEN null WHEN 1 THEN -9223372036854775807L"
                    + " WHEN 2 THEN 9223372036854775807L ELSE x % 7 - 3 END k FROM long_sequence(4_096))", context);
            final String sql = "SELECT p.id, b.v FROM p JOIN b ON p.k = b.k";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                // Exercise holes, an overflowing span, dense ranges at both ends of LONG, and ordinary sparse keys.
                for (String key : new String[]{
                        "2 * (x % 4) - 3",
                        "CASE WHEN x % 2 = 0 THEN null ELSE 9223372036854775807L END",
                        "CASE WHEN x % 2 = 0 THEN null ELSE -9223372036854775807L END",
                        "9223372036854775807L - x % 2",
                        "x * 100 - 100",
                        "-2L"
                }) {
                    engine.execute("TRUNCATE TABLE b", context);
                    engine.execute("INSERT INTO b SELECT x, " + key + " FROM long_sequence(8)", context);
                    final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                    context.setQueryEngine(QueryEngine.BATCH);
                    assertRowsMatchLegacy(compiler, context, sql, expected, printFactoryRows(factory, context));
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testHashJoinReopensAcrossSingleLongKeys() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE b (id LONG, k LONG)", context);
            engine.execute("CREATE TABLE p AS (SELECT x id, CASE WHEN x % 3 = 0 THEN null ELSE x % 5 END k FROM long_sequence(1_000))", context);
            engine.execute("INSERT INTO b SELECT 0L, 0L FROM long_sequence(1_000)", context);
            for (String predicate : new String[]{"", " AND b.id < p.id"}) {
                final String sql = "SELECT b.id, p.id FROM b JOIN p ON b.k = p.k" + predicate
                        + " WHERE b.id % 3 = 1 ORDER BY b.id, p.id";
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // Keep the snapshot size constant so the same cached join runs with different filtered builds.
                    final int[] selected = {1, 1, 1, 2, 0, 1};
                    final String[] keys = {"2L", "null::long", "9L", "2L", "3L", "3L"};
                    for (int i = 0; i < selected.length; i++) {
                        engine.execute("TRUNCATE TABLE b", context);
                        engine.execute("INSERT INTO b SELECT CASE WHEN x <= " + selected[i]
                                + " THEN x * 3 + 1 ELSE 0 END, " + keys[i] + " FROM long_sequence(1_000)", context);
                        final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                        context.setQueryEngine(QueryEngine.BATCH);
                        TestUtils.assertEquals(expected, printFactoryRows(factory, context));
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
            // A larger probe snapshot uses workers again. Compiling this execution also refreshes its size guards.
            engine.execute("INSERT INTO p SELECT x + 1_000, x % 5 FROM long_sequence(4_096)", context);
            assertParallelMatchesLegacy(compiler, context,
                    "SELECT b.id, p.id FROM b JOIN p ON b.k = p.k WHERE b.id % 3 = 1 ORDER BY b.id, p.id");
        });
    }

    @Test
    public void testHashJoinResumesSelectedResidualWithoutReevaluatingArguments() throws Exception {
        // the first poll must wait at the staged wait, not at an asynchronous read before it
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE seq AS (SELECT x FROM long_sequence(3))");
            execute("create table partners (x long)");
            execute("insert into partners values (1),(1),(2),(3),(8)");
            execute("INSERT INTO waiting VALUES (0)");
            final LongList visits = new LongList();
            final AtomicBoolean pair = new AtomicBoolean();
            final TestLatchedCounterFunctionFactory.Callback counter = new TestLatchedCounterFunctionFactory.Callback() {
                @Override
                public boolean onGet(Record record, int count) {
                    visits.add(10 * record.getLong(0) + (pair.get() ? record.getLong(1) : 0));
                    return true;
                }
            };
            TestLatchedCounterFunctionFactory.reset(counter);
            final String sql = "SELECT a.x, b.x FROM seq a LEFT JOIN seq b ON a.x=b.x AND (a.x+b.x=2 OR (test_latched_counter() AND wait_wal_table('waiting')))";
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 4).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = planCapacityPrepared("select x from seq where x%2=1 and test_latched_counter()", context)) {
                    Assert.assertEquals(2, count(factory, context));
                    Assert.assertEquals("[10,30]", visits.toString());
                }
                visits.clear();
                pair.set(true);
                final String join = "select a.x,b.x from seq a left join partners b on a.x=b.x and (a.x+b.x<>4 and test_latched_counter())";
                try (RecordCursorFactory factory = planCapacityPrepared(join, context)) {
                    Assert.assertEquals(4, count(factory, context));
                    Assert.assertEquals("[11,11,33]", visits.toString());
                }
                visits.clear();
                TestLatchedCounterFunctionFactory.reset(counter);
                try (RecordCursorFactory factory = planCapacityPrepared(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                    final AtomicReference<TaskWait> waiting = new AtomicReference<>();
                    final TaskWait.Sink previous = TaskWait.enter(waiting::set);
                    try {
                        final ResultBatch batch = ResultBatch.of(cursor);
                        Assert.assertNotNull(batch);
                        // a consumer of batches reads every row, so the batch keeps the pair of 1 until the wait of the
                        // pair of 2 completes
                        Assert.assertEquals(ResultBatch.Status.PENDING, batch.poll());
                        Assert.assertEquals("[22]", visits.toString());
                        Assert.assertEquals(ResultBatch.Status.PENDING, batch.poll());
                        Assert.assertThrows(QueryPendingException.class, batch::ensureRows);
                        Assert.assertEquals("[22]", visits.toString());
                        Assert.assertNotNull(waiting.get());
                        drainWalQueue();
                        Assert.assertEquals(ResultBatch.Status.READY, batch.poll());
                        Assert.assertEquals(3, batch.remaining());
                        for (long a = 1; a <= 3; a++) {
                            final Record row = batch.nextRow();
                            Assert.assertEquals(a, row.getLong(0));
                            Assert.assertEquals(a, row.getLong(1));
                        }
                        Assert.assertEquals(ResultBatch.Status.END, batch.poll());
                        Assert.assertEquals(2, TestLatchedCounterFunctionFactory.getCount());
                        Assert.assertEquals("[22,33]", visits.toString());
                    } finally {
                        TaskWait.enter(previous);
                    }
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testHashSplitOpenFailuresReleaseEveryBlockJoinCopy() throws Exception {
        // the copy of a block join and the rows under it, which the driver of each probe and of each segment of rows
        // nothing matched holds open
        runParallel(4, (engine, compiler, context) -> {
            hashSplitTables(engine, context);
            final String window = "t.id >= w.lo AND t.id < w.lo + 3";
            hashSplitAssertOpenFailuresReleaseSharedObjects(engine, compiler, context,
                    "SELECT t.id, u.v, w.lo FROM t JOIN u ON t.k = u.k FULL JOIN (SELECT (x * 7 - 300)::INT lo FROM long_sequence(300)) w ON " + window,
                    "SELECT t.id, u.v, w.c FROM t JOIN u ON t.k = u.k RIGHT JOIN (SELECT * FROM w WHERE c > 300) w ON " + window
                            + " WHERE t.id IS NULL OR w.c > t.id"
            );
        });
    }

    @Test
    public void testIntegerCountsAddUpAcrossDenseAndSparseInput() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE count_runs AS (
                        SELECT x id,
                            CASE
                                WHEN x <= 65536 THEN (x % 8192 - 4096)::INT
                                WHEN x <= 98304 THEN (x % 4096 - 2048)::INT
                                WHEN x <= 131072 THEN (2147479552 + (x - 1) % 4096)::INT
                                WHEN x <= 163840 THEN (-2147483648 + (x - 1) % 4096)::INT
                                WHEN x <= 196613 AND x % 127 = 65 THEN -21
                                WHEN x > 196613 AND x <= 720901 THEN -21
                                ELSE (x % 8192 - 4096)::INT
                            END k,
                            timestamp_sequence(0, 1000) ts
                        FROM long_sequence(786433)
                    ) TIMESTAMP(ts) PARTITION BY DAY
                    """, context);
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                final String sql = "SELECT k,count(*) FROM count_runs WHERE id <= :hi";
                context.getBindVariableService().setLong("hi", 786433);
                assertPlanLine(compiler, context, sql, "Partial Group By", 4);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory counts = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (long hi : new long[]{786433, 2, 131072, 0, 196613, 786433}) {
                        context.getBindVariableService().setLong("hi", hi);
                        serial.getBindVariableService().setLong("hi", hi);
                        final String expected = printRows(compiler, serial, sql, QueryEngine.LEGACY);
                        TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(printFactoryRows(counts, context)));
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testJoinBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int id, (x % 60)::int k, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x::int k, (x * 3)::long v FROM long_sequence(50))");
            assertBindingsMatchLegacy("SELECT t.id, u.v FROM t LEFT JOIN u ON t.k = u.k AND u.v > $1 WHERE t.id < $2",
                    new long[][]{{0, 100}, {90, 300}, {1_000, 20}, {-1, 0}});
            assertBindingsMatchLegacy("SELECT t.id, u.v FROM t JOIN u ON t.k = u.k WHERE t.id + u.v > $1",
                    new long[][]{{0}, {500}, {2_000}});
            assertBindingsMatchLegacy("SELECT t.id, u.v FROM t JOIN (SELECT * FROM u WHERE v < $1) u ON t.k = u.k",
                    new long[][]{{10}, {100}, {0}});
        });
    }

    @Test
    public void testJoinBuildCountsOuterAndResidualJoinsInProbes() throws Exception {
        // a global count() over a RIGHT, FULL or ON-residual step counts in the probe drivers: a residual passes before
        // a pair counts, and the build rows no probe row matched count once, after every probe finished
        runParallel(4, (engine, compiler, context) -> {
            // p keys 1, 1, 2, NULL and d keys 1, 3, NULL, NULL: NULL keys match each other, so INNER counts 2 + 2 = 4
            // pairs, LEFT adds p's key 2, RIGHT d's key 3 and FULL both
            engine.execute("CREATE TABLE p AS (SELECT CASE x WHEN 4 THEN NULL WHEN 3 THEN 2 ELSE 1 END::INT k, x id,"
                    + " x::TIMESTAMP ts FROM long_sequence(4)) TIMESTAMP(ts)", context);
            engine.execute("CREATE TABLE d AS (SELECT CASE x WHEN 1 THEN 1 WHEN 2 THEN 3 ELSE NULL END::INT k, x v FROM long_sequence(4))", context);
            engine.execute("CREATE TABLE pp AS (SELECT CASE WHEN x % 11 = 0 THEN NULL ELSE (x % 40)::INT END k, x id, x::TIMESTAMP ts"
                    + " FROM long_sequence(5_000)) TIMESTAMP(ts)", context);
            engine.execute("CREATE TABLE dd AS (SELECT CASE WHEN x % 13 = 0 THEN NULL ELSE (x % 60)::INT END k, x v FROM long_sequence(3_000))", context);
            engine.execute("CREATE TABLE none (k INT, v LONG)", context);
            engine.execute("CREATE TABLE pe (k INT, id LONG, ts TIMESTAMP) TIMESTAMP(ts)", context);
            context.changePageFrameSizes(256, 256);
            try {
                final String[] kinds = {"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"};
                final String[] counts = {"4", "5", "5", "6"};
                // of the four pairs the residual d.v >= p.id passes (k 1, id 1, v 1) and (NULL, id 4, v 4); LEFT adds p's ids
                // 2 and 3, RIGHT d's v 2 and 3, and FULL all four
                final String[] residualCounts = {"2", "4", "4", "6"};
                final StringSink actual = new StringSink();
                for (int i = 0; i < kinds.length; i++) {
                    final String sql = "SELECT count(*) FROM p " + kinds[i] + " d ON p.k = d.k";
                    final String residual = sql + " AND d.v >= p.id";
                    // a FULL first step builds the smaller input when it executes, so its probe is no scan of p
                    final String chain = "SELECT count(*) FROM pp JOIN d ON pp.id = d.v " + kinds[i] + " dd ON pp.k = dd.k";
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try {
                        for (String counted : i < 3 ? new String[]{sql, chain} : new String[]{chain}) {
                            TestUtils.printSql(compiler, context, "EXPLAIN " + counted, actual);
                            TestUtils.assertContains(counted, actual, "counts matches per key");
                            TestUtils.assertContains(counted, actual, "Partial Group By");
                            TestUtils.assertNotContains(counted, actual, "Gather");
                        }
                        TestUtils.printSql(compiler, context, "EXPLAIN " + chain + " AND dd.v >= pp.id", actual);
                        TestUtils.assertNotContains(actual, "counts matches per key");
                        TestUtils.assertContains(actual, "Partial Group By");
                        TestUtils.assertNotContains(actual, "Gather");
                        TestUtils.printSql(compiler, context, sql, actual);
                        TestUtils.assertEquals(sql, "count\n" + counts[i] + "\n", actual);
                        TestUtils.printSql(compiler, context, residual, actual);
                        TestUtils.assertEquals(residual, "count\n" + residualCounts[i] + "\n", actual);
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                    assertParallelMatchesLegacy(compiler, context, sql);
                    assertParallelMatchesLegacy(compiler, context, residual);
                    for (String build : new String[]{"dd", "none", "(SELECT * FROM dd WHERE v % 2 = 0)"}) {
                        final String joined = "SELECT count(*) FROM pp " + kinds[i] + " " + build + " b ON pp.k = b.k";
                        assertParallelMatchesLegacy(compiler, context, joined);
                        assertParallelMatchesLegacy(compiler, context, joined + " AND b.v % 3 <> pp.id % 3");
                    }
                    assertParallelMatchesLegacy(compiler, context, chain);
                    assertParallelMatchesLegacy(compiler, context, chain + " AND dd.v >= pp.id");
                    // an empty probe input leaves every build row of a RIGHT or FULL step unmatched
                    assertParallelMatchesLegacy(compiler, context, "SELECT count(*) FROM pe " + kinds[i] + " dd ON pe.k = dd.k");
                    assertParallelMatchesLegacy(compiler, context, "SELECT count(*) FROM dd " + kinds[i] + " pp ON pp.k = dd.k");
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testJoinBuildFailureStopsAnEarlierBuildThatStillCollects() throws Exception {
        // A worker that collects y, the first build, holds a row of y until w, the second, has failed and the failure has
        // stopped y: the first failure ends the execution, whichever build it comes from. When y is empty, w is
        // unreachable and never runs. When y fails while a large w still collects, w stops. A cancellation while y
        // collects ends the query, which then runs again.
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, (x % 4)::INT j, x::TIMESTAMP ts FROM long_sequence(200))"
                    + " TIMESTAMP(ts)", context);
            engine.execute("CREATE TABLE u AS (SELECT x::INT k, x v FROM long_sequence(5))", context);
            engine.execute("CREATE TABLE w AS (SELECT x::INT j, x * 100 c FROM long_sequence(3))", context);
            engine.execute("CREATE TABLE y AS (SELECT x % 401 c, x id, timestamp_sequence(0, 1_000_000L) ts FROM long_sequence(16_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            final CountDownLatch wFailed = new CountDownLatch(1);
            final WorkerHold yHold = new WorkerHold(wFailed);
            final AtomicBoolean isYStopSeen = new AtomicBoolean();
            final AtomicInteger wCalls = new AtomicInteger();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            registerRowObserver(engine, "fail_w", j -> {
                wCalls.incrementAndGet();
                wFailed.countDown();
                throw CairoException.nonCritical().put("w failed");
            });
            registerRowObserver(engine, "hold_y", id -> {
                if (yHold.hold()) {
                    // the stop signal of y's driver
                    final FiberCancellationSignal stop = SuspensionScope.getSupplementalCancellationSignal();
                    isYStopSeen.set(stop != null && awaitCancelled(stop, SuspensionScope.getSupplementalCancellationSignalGeneration()));
                }
                return id;
            });
            engine.execute("CREATE TABLE wb AS (SELECT (x % 4)::INT j, x c FROM long_sequence(1_000_000))", context);
            registerRowObserver(engine, "fail_y_late", id -> {
                if (id == 16_000) {
                    throw CairoException.nonCritical().put("y failed late");
                }
                return id;
            });
            registerRowObserver(engine, "cancel_y", id -> {
                if (id == 16_000) {
                    breaker.cancel();
                }
                return id;
            });
            final String prefix = "SELECT t.id, u.v, w.c, y.id FROM t JOIN u ON t.k = u.k JOIN (SELECT * FROM w WHERE fail_w(j) > 0) w ON t.j = w.j"
                    + " JOIN (SELECT * FROM y WHERE ";
            final String suffix = ") y ON w.c = y.c";
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            context.changePageFrameSizes(64, 64);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink actual = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + prefix + "hold_y(id) > 0" + suffix, actual);
                Assert.assertEquals(actual.toString(), 3, actual.toString().lines().filter(line -> line.contains("Hash Build") && line.endsWith("4 |")).count());
                try {
                    TestUtils.printSql(compiler, context, prefix + "hold_y(id) > 0" + suffix, actual);
                    Assert.fail("expected the failure of w");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "w failed");
                }
                Assert.assertFalse("no worker held y until w failed", yHold.isGuardFired());
                Assert.assertTrue("the failure of w did not stop y", isYStopSeen.get());
                // w's million rows still collect when y fails, so the failure stops them
                try {
                    TestUtils.printSql(compiler, context, "SELECT t.id, u.v, w.c, y.id FROM t JOIN u ON t.k = u.k JOIN wb w ON t.j = w.j"
                            + " JOIN (SELECT * FROM y WHERE fail_y_late(id) > 0) y ON w.c = y.c", actual);
                    Assert.fail("expected the failure of y");
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "y failed late");
                }
                wCalls.set(0);
                TestUtils.printSql(compiler, context, prefix + "id < 0" + suffix, actual);
                TestUtils.assertEquals("id\tv\tc\tid1\n", actual);
                Assert.assertEquals(0, wCalls.get());
                final String cancelled = "SELECT t.id, u.v, w.c, y.id FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j"
                        + " JOIN (SELECT * FROM y WHERE cancel_y(id) > 0) y ON w.c = y.c";
                ((SqlExecutionContextImpl) context).with(breaker);
                try (RecordCursorFactory factory = compiler.compile(cancelled, context).getRecordCursorFactory()) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        cursor.hasNext();
                        Assert.fail("expected cancellation while building");
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isInterruption());
                    }
                    breaker.reset();
                    ((SqlExecutionContextImpl) context).with(previous);
                    context.setQueryEngine(QueryEngine.LEGACY);
                    final StringSink expected = new StringSink();
                    TestUtils.printSql(compiler, context, cancelled, expected);
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        actual.clear();
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    }
                    breaker.reset();
                    assertRowsMatchLegacy(compiler, context, cancelled, expected, actual);
                }
            } finally {
                ((SqlExecutionContextImpl) context).with(previous);
                engine.getFunctionFactoryCache().getFactories().remove("fail_w");
                engine.getFunctionFactoryCache().getFactories().remove("hold_y");
                engine.getFunctionFactoryCache().getFactories().remove("cancel_y");
                engine.getFunctionFactoryCache().getFactories().remove("fail_y_late");
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testJoinBuildFeedsSerialStepsFromScanDrivers() throws Exception {
        // The ON residual calls a function without parallel support, so the step joins on one driver, while the drivers of the scan of u
        // collect its build. The driver of the first morsel of u holds until another has collected the last row, so the
        // later morsels complete first.
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT (x % 50)::INT k, x id, x::TIMESTAMP ts FROM long_sequence(300)) TIMESTAMP(ts)", context);
            engine.execute("CREATE TABLE u AS (SELECT (x % 50)::INT k, x v, timestamp_sequence(0, 1_000_000L) ts FROM long_sequence(4_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE w AS (SELECT (x % 50)::INT k, x m FROM long_sequence(150))", context);
            final AtomicLong holdOn = new AtomicLong(-1);
            final AtomicLong releaseOn = new AtomicLong(-1);
            final AtomicReference<CountDownLatch> released = new AtomicReference<>();
            final AtomicBoolean isGuardFired = new AtomicBoolean();
            registerRowObserver(engine, "hold_u", v -> {
                final CountDownLatch latch = released.get();
                if (latch != null) {
                    if (v == holdOn.get()) {
                        awaitGuarded(latch, isGuardFired);
                    } else if (v == releaseOn.get()) {
                        latch.countDown();
                    }
                }
                return v;
            });
            registerRowObserver(engine, "serial_id", false, v -> v);
            final String residual = " AND serial_id(u.v + t.id) > 0";
            final String held = "(SELECT * FROM u WHERE hold_u(v) > 0) u";
            final String reversed = "(SELECT * FROM u WHERE hold_u(v) > 0 ORDER BY ts DESC) u";
            final String derived = "(SELECT u.k, u.v * 1_000 + w.m v FROM u JOIN w ON u.k = w.k) u";
            context.changePageFrameSizes(64, 64);
            try {
                final StringSink plan = new StringSink();
                withQueryEngine(QueryEngine.BATCH, context, () ->
                        TestUtils.printSql(compiler, context, "EXPLAIN SELECT t.id, u.v FROM t LEFT JOIN " + held + " ON t.k = u.k" + residual, plan)
                );
                Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains("Hash Left Join") && line.endsWith("1 |")));
                Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains("Hash Build") && line.endsWith("4 |")));
                for (boolean isFullFat : new boolean[]{false, true}) {
                    compiler.setFullFatJoins(isFullFat);
                    for (String build : new String[]{held, reversed, derived}) {
                        final boolean isReversed = build == reversed;
                        for (String sql : new String[]{
                                "SELECT t.id, u.v FROM t LEFT JOIN " + build + " ON t.k = u.k" + residual,
                                "SELECT t.id, u.v FROM t LEFT JOIN " + build + " ON t.k = u.k" + residual + " LIMIT 7",
                                "SELECT t.id, u.v FROM t LEFT JOIN " + build + " ON t.k = u.k" + residual + " LIMIT -7",
                                "SELECT t.id, min(u.v) f, max(u.v) l FROM t LEFT JOIN " + build + " ON t.k = u.k" + residual + " ORDER BY t.id"
                        }) {
                            final StringSink expected = new StringSink();
                            final StringSink actual = new StringSink();
                            withQueryEngine(QueryEngine.LEGACY, context, () -> TestUtils.printSql(compiler, context, sql, expected));
                            holdOn.set(isReversed ? 4_000 : 1);
                            releaseOn.set(isReversed ? 1 : 4_000);
                            released.set(new CountDownLatch(1));
                            try {
                                withQueryEngine(QueryEngine.BATCH, context, () -> TestUtils.printSql(compiler, context, sql, actual));
                            } finally {
                                released.set(null);
                            }
                            Assert.assertFalse(sql, isGuardFired.get());
                            assertRowsMatchLegacy(compiler, context, sql, expected, actual);
                        }
                    }
                }
            } finally {
                compiler.setFullFatJoins(false);
                engine.getFunctionFactoryCache().getFactories().remove("hold_u");
                engine.getFunctionFactoryCache().getFactories().remove("serial_id");
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testJoinBuildFollowsDemand() throws Exception {
        // ye, the first build, is empty, so neither the probe of t nor the builds of w and u it makes unreachable read a
        // row, and the volatile filter of u never runs; it runs on one driver, whose rows four drivers build, which starts only
        // once the build before it has a row. An empty LEFT build still lets the probe run.
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, (x % 4)::INT j, timestamp_sequence('2024-01-01', 3_600_000_000L) ts"
                    + " FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE u AS (SELECT x::INT k, x v FROM long_sequence(5))", context);
            engine.execute("CREATE TABLE w AS (SELECT x::INT j, x * 100 c, timestamp_sequence('2024-01-01', 3_600_000_000L) ts FROM long_sequence(72))"
                    + " TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE y AS (SELECT x % 401 c, x id, timestamp_sequence(0, 1_000_000L) ts FROM long_sequence(16_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE ye (c LONG, id LONG)", context);
            final AtomicLong wRows = new AtomicLong();
            final AtomicLong yRows = new AtomicLong();
            final AtomicBoolean isVolatileEarly = new AtomicBoolean();
            registerRowObserver(engine, "see_w", j -> {
                wRows.incrementAndGet();
                return j;
            });
            registerRowObserver(engine, "see_y", id -> {
                yRows.incrementAndGet();
                return id;
            });
            final AtomicInteger opens = new AtomicInteger();
            final String joins = " FROM t JOIN (SELECT * FROM u WHERE test_latched_counter() AND rnd_int() IS NOT NULL) u ON t.k = u.k"
                    + " JOIN (SELECT * FROM w WHERE see_w(j) > 0) w ON t.j = w.j";
            context.changePageFrameSizes(16, 16);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                final StringSink actual = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN SELECT t.id, u.v, w.c, ye.id" + joins + " JOIN ye ON w.c = ye.c", actual);
                Assert.assertEquals(actual.toString(), 3, countPlanLines(actual.toString(), "Hash Build", 4));
                Assert.assertEquals(actual.toString(), 1, countPlanLines(actual.toString(), "Filter", 1));
                TestLatchedCounterFunctionFactory.reset(null);
                engine.releaseAllReaders();
                engine.setReaderListener((reader, partition) -> {
                    if ("t".equals(reader.getTableToken().getTableName()) || "w".equals(reader.getTableToken().getTableName())) {
                        opens.incrementAndGet();
                    }
                });
                TestUtils.printSql(compiler, context, "SELECT t.id, u.v, w.c, ye.id" + joins + " JOIN ye ON w.c = ye.c", actual);
                TestUtils.assertEquals("id\tv\tc\tid1\n", actual);
                Assert.assertEquals(0, opens.get());
                Assert.assertEquals(0, wRows.get());
                Assert.assertEquals(0, TestLatchedCounterFunctionFactory.getCount());
                engine.setReaderListener(null);
                final String sql = "SELECT t.id, u.v, w.c, y.id" + joins + " JOIN (SELECT * FROM y WHERE see_y(id) > 0) y ON w.c = y.c";
                final StringSink expected = new StringSink();
                context.setQueryEngine(QueryEngine.LEGACY);
                TestUtils.printSql(compiler, context, sql, expected);
                context.setQueryEngine(QueryEngine.BATCH);
                // the volatile filter of u starts only once y, the first build, has a row
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        if (yRows.get() == 0) {
                            isVolatileEarly.set(true);
                        }
                        return true;
                    }
                });
                TestUtils.printSql(compiler, context, sql, actual);
                assertRowsMatchLegacy(compiler, context, sql, expected, actual);
                Assert.assertFalse(isVolatileEarly.get());
                Assert.assertTrue(TestLatchedCounterFunctionFactory.getCount() > 0);
                TestLatchedCounterFunctionFactory.reset(null);
                context.setQueryEngine(QueryEngine.LEGACY);
                assertParallelMatchesLegacy(compiler, context, "SELECT t.id, u.v, w.c, ye.id" + joins + " LEFT JOIN ye ON w.c = ye.c");
                assertParallelMatchesLegacy(compiler, context, "SELECT t.id, u.v, w.c, ye.id FROM t LEFT JOIN u ON t.k = u.k"
                        + " LEFT JOIN (SELECT * FROM w WHERE see_w(j) > 0) w ON t.j = w.j LEFT JOIN ye ON w.c = ye.c");
            } finally {
                engine.setReaderListener(null);
                TestLatchedCounterFunctionFactory.reset(null);
                engine.getFunctionFactoryCache().getFactories().remove("see_w");
                engine.getFunctionFactoryCache().getFactories().remove("see_y");
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testJoinBuildGroupsTakeTheirFirstPartialValue() throws Exception {
        // A parallel GROUP BY registers its groups in first-occurrence order with the aggregates' empty value, which
        // bit_and() of a BYTE or SHORT has no neutral form of: 0. Each group must take its first partial's value and
        // merge only the later ones. r's key k holds b = 8 + x % 8 for x % 8 in {k, k + 4}, so bit_and(b) = 8 + k.
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE r AS (SELECT (x % 4)::INT k, (8 + x % 8)::BYTE b, (1_024 + x % 8)::SHORT s,"
                    + " timestamp_sequence('2024-01-01', 600_000_000L) ts FROM long_sequence(400)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE l AS (SELECT (x % 5)::INT k, x % 2 = 0 f, timestamp_sequence('2024-01-01', 900_000_000L) ts"
                    + " FROM long_sequence(300)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final String scan = "SELECT k, bit_and(b) ab, bit_and(s) sb, bit_or(b) ob, count() c FROM r GROUP BY k ORDER BY k";
            // the 150 odd rows of l hold each k of 0..4 30 times; k = 4 has no r row, its NULL-extended b and s read 0
            final String join = "SELECT r.k, bit_and(r.b) ab, bit_and(r.s) sb, count() c FROM l LEFT JOIN r ON r.k = l.k"
                    + " WHERE NOT l.f GROUP BY r.k ORDER BY r.k";
            // a sum of a DECIMAL(4, 0), which can overflow, has partial states as well
            final String layout = "SELECT r.k, bit_and(r.b) ab, bit_and(r.s) sb, count() c, sum(r.k::DECIMAL(4, 0)) FROM l LEFT JOIN r ON r.k = l.k"
                    + " WHERE NOT l.f GROUP BY r.k";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN " + scan, plan);
                TestUtils.assertContains(plan, "merges partial groups");
                // the probe drivers aggregate in partial states, as the sort reads no layout of the groups
                TestUtils.printSql(compiler, context, "EXPLAIN " + join, plan);
                TestUtils.assertContains(plan, "Partial Group By");
                TestUtils.assertContains(plan, "merges partial groups");
                TestUtils.printSql(compiler, context, "EXPLAIN " + layout, plan);
                TestUtils.assertContains(plan, "Partial Group By");
                final StringSink actual = new StringSink();
                TestUtils.printSql(compiler, context, scan, actual);
                TestUtils.assertEquals("k\tab\tsb\tob\tc\n0\t8\t1024\t12\t100\n1\t9\t1025\t13\t100\n2\t10\t1026\t14\t100\n3\t11\t1027\t15\t100\n", actual);
                TestUtils.printSql(compiler, context, join, actual);
                TestUtils.assertEquals("k\tab\tsb\tc\nnull\t0\t0\t30\n0\t8\t1024\t3000\n1\t9\t1025\t3000\n2\t10\t1026\t3000\n3\t11\t1027\t3000\n", actual);
            } finally {
                context.setQueryEngine(previousEngine);
            }
            assertParallelMatchesLegacy(compiler, context, scan);
            assertParallelMatchesLegacy(compiler, context, join);
            assertParallelMatchesLegacy(compiler, context, layout);
        });
    }

    @Test
    public void testJoinBuildOverlapsIndependentBuilds() throws Exception {
        // A worker that collects a late row of y, the build of the last step, holds until w, another build, of enough rows
        // for several tasks as its keys lie far apart, has started merging them, which happens only when the collection of
        // y and the collection and merge of w overlap. The consumer, which helps the drivers, never holds (WorkerHold). The
        // first probe, which evaluates the ON residual of t's step, must see every build complete.
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, (x % 4 * 30_011)::INT j, x::TIMESTAMP ts FROM long_sequence(200))"
                    + " TIMESTAMP(ts)", context);
            engine.execute("CREATE TABLE u AS (SELECT x::INT k, x v FROM long_sequence(5))", context);
            engine.execute("CREATE TABLE w AS (SELECT (x * 30_011)::INT j, x * 100 c FROM long_sequence(65_536))", context);
            engine.execute("CREATE TABLE y AS (SELECT x % 401 c, x id, timestamp_sequence(0, 1_000_000L) ts FROM long_sequence(16_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            final CountDownLatch wMergeStarted = new CountDownLatch(1);
            final WorkerHold yHold = new WorkerHold(wMergeStarted);
            final AtomicLong yRows = new AtomicLong();
            final AtomicLong wRows = new AtomicLong();
            final AtomicBoolean isProbeEarly = new AtomicBoolean();
            final AtomicReference<Thread> consumer = new AtomicReference<>();
            registerRowObserver(engine, "hold_y", id -> {
                if (consumer.get() != null && id >= 8_000) {
                    yHold.hold();
                }
                yRows.incrementAndGet();
                return id;
            });
            registerRowObserver(engine, "see_w", j -> {
                wRows.incrementAndGet();
                return j;
            });
            registerRowObserver(engine, "probe_t", id -> {
                if (consumer.get() != null && (yRows.get() != 16_000 || wRows.get() != 65_536)) {
                    isProbeEarly.set(true);
                }
                return id;
            });
            final String sql = "SELECT t.id, u.v, w.c, y.id FROM t JOIN u ON t.k = u.k AND probe_t(t.id + u.v) > 0"
                    + " JOIN (SELECT * FROM w WHERE see_w(j) > 0) w ON t.j = w.j JOIN (SELECT * FROM y WHERE hold_y(id) > 0) y ON w.c = y.c";
            context.changePageFrameSizes(64, 64);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                final StringSink expected = new StringSink();
                final StringSink actual = new StringSink();
                TestUtils.printSql(compiler, context, sql, expected);
                context.setQueryEngine(QueryEngine.BATCH);
                TestUtils.printSql(compiler, context, "EXPLAIN " + sql, actual);
                Assert.assertEquals(actual.toString(), 3, actual.toString().lines().filter(line -> line.contains("Hash Build") && line.endsWith("4 |")).count());
                yRows.set(0);
                wRows.set(0);
                engine.getBatchTestHooks().setMergeObserver((build, _, _) -> {
                    if (build.getColumnIndexQuiet("j") >= 0) {
                        wMergeStarted.countDown();
                    }
                });
                consumer.set(Thread.currentThread());
                TestUtils.printSql(compiler, context, sql, actual);
                consumer.set(null);
                Assert.assertTrue("no worker collected a late row of y", yHold.isHeld());
                Assert.assertFalse("the builds did not overlap", yHold.isGuardFired());
                Assert.assertFalse("the probe started before its builds", isProbeEarly.get());
                Assert.assertEquals(16_000, yRows.get());
                assertRowsMatchLegacy(compiler, context, sql, expected, actual);
            } finally {
                consumer.set(null);
                engine.getBatchTestHooks().setMergeObserver(null);
                engine.getFunctionFactoryCache().getFactories().remove("hold_y");
                engine.getFunctionFactoryCache().getFactories().remove("see_w");
                engine.getFunctionFactoryCache().getFactories().remove("probe_t");
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testJoinBuildOverlapsTheGroupsThatProbeIt() throws Exception {
        // A worker that collects a late row of d holds until the aggregation that the probe reads has read a row of t,
        // which happens only when the build and the aggregation overlap. In the second query d is the build of a join that
        // is itself the build of a LEFT step, so the join waits for d while the segment above it goes on. Under a memory
        // limit, an aggregation, which bounds no size, starts after the build.
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT (x % 10)::INT k, x v FROM long_sequence(20_000))", context);
            engine.execute("CREATE TABLE d AS (SELECT (x % 400)::INT k, x id FROM long_sequence(16_000))", context);
            engine.execute("CREATE TABLE a AS (SELECT (x % 12)::INT k, x::INT n FROM long_sequence(40))", context);
            final AtomicReference<WorkerHold> hold = new AtomicReference<>();
            final AtomicReference<CountDownLatch> isRead = new AtomicReference<>(new CountDownLatch(1));
            registerRowObserver(engine, "hold_d", id -> {
                final WorkerHold dHold = hold.get();
                if (dHold != null && id >= 8_000) {
                    dHold.hold();
                }
                return id;
            });
            registerRowObserver(engine, "see_t", v -> {
                isRead.get().countDown();
                return v;
            });
            final String groups = "SELECT g.k, g.s, d.id FROM (SELECT k, sum(v) s FROM t WHERE see_t(v) > 0 GROUP BY k) g ";
            final String[] queries = {
                    groups + "JOIN (SELECT * FROM d WHERE hold_d(id) > 0) d ON g.k = d.k",
                    groups + "LEFT JOIN (SELECT a.n k, d.id FROM a JOIN (SELECT * FROM d WHERE hold_d(id) > 0) d ON a.k = d.k) d ON g.k = d.k",
            };
            context.changePageFrameSizes(64, 64);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (String sql : queries) {
                    final String expected = sortedRows(printRows(compiler, context, sql, QueryEngine.LEGACY));
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (long limit : new long[]{0, 256L << 20}) {
                            isRead.set(new CountDownLatch(1));
                            hold.set(limit == 0 ? new WorkerHold(isRead.get()) : null);
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                            final StringSink actual = new StringSink();
                            final long overlapped;
                            try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                                overlapped = metrics.get(PlanAnalysis.Metric.OVERLAPPED_PREPARATIONS);
                            }
                            Assert.assertEquals(expected, sortedRows(actual));
                            Assert.assertEquals(sql, limit == 0 ? 1 : 0, overlapped);
                            if (limit == 0) {
                                Assert.assertTrue("no worker collected a late row of d", hold.get().isHeld());
                                Assert.assertFalse("the build and the aggregation did not overlap: " + sql, hold.get().isGuardFired());
                            }
                        }
                    } finally {
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                    }
                }
            } finally {
                hold.set(null);
                engine.getFunctionFactoryCache().getFactories().remove("hold_d");
                engine.getFunctionFactoryCache().getFactories().remove("see_t");
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testJoinBuildParksAFiberConsumer() throws Exception {
        // a consumer on a fiber of another runtime parks on the progress of its builds while they collect and insert
        final TestWorkerPool owners = new TestWorkerPool("build-consumer", 1, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, (x % 4)::INT j, x::TIMESTAMP ts FROM long_sequence(2_000))"
                    + " TIMESTAMP(ts)", context);
            engine.execute("CREATE TABLE u AS (SELECT x::INT k, x v FROM long_sequence(5))", context);
            engine.execute("CREATE TABLE w AS (SELECT x::INT j, x * 100 c FROM long_sequence(3))", context);
            engine.execute("CREATE TABLE y AS (SELECT x % 401 c, x id, timestamp_sequence(0, 1_000_000L) ts FROM long_sequence(16_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String sql = "SELECT t.id, u.v, w.c, y.id FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j JOIN y ON w.c = y.c";
            context.changePageFrameSizes(64, 64);
            owners.start(LOG);
            try {
                final StringSink expected = new StringSink();
                final StringSink actual = new StringSink();
                TestUtils.printSql(compiler, context, sql, expected);
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final CountDownLatch done = new CountDownLatch(1);
                Assert.assertSame(LaunchResult.LAUNCHED, owners.getFiberRuntime().launch(new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        final QueryEngine previousEngine = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.BATCH);
                        try {
                            TestUtils.printSql(compiler, context, sql, actual);
                        } catch (Throwable th) {
                            failure.set(th);
                        } finally {
                            context.setQueryEngine(previousEngine);
                            done.countDown();
                        }
                        return true;
                    }
                }));
                Assert.assertTrue(done.await(60, TimeUnit.SECONDS));
                if (failure.get() != null) {
                    throw new AssertionError(failure.get());
                }
                assertRowsMatchLegacy(compiler, context, sql, expected, actual);
            } finally {
                owners.halt();
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testJoinBuildProgressesWithOneLane() throws Exception {
        // a task holds one of the two workers for the whole run, so the overlapping builds, their insertions and the
        // probe share the other worker and the consumer
        final TestWorkerPool pool = new TestWorkerPool("one-lane", 2, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, (x % 4)::INT j, x::TIMESTAMP ts FROM long_sequence(2_000))"
                    + " TIMESTAMP(ts)", context);
            engine.execute("CREATE TABLE u AS (SELECT x::INT k, x v FROM long_sequence(5))", context);
            engine.execute("CREATE TABLE w AS (SELECT x::INT j, x * 100 c FROM long_sequence(3))", context);
            engine.execute("CREATE TABLE y AS (SELECT x % 401 c, x id, timestamp_sequence(0, 1_000_000L) ts FROM long_sequence(16_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            final CountDownLatch held = new CountDownLatch(1);
            final CountDownLatch release = new CountDownLatch(1);
            Assert.assertSame(LaunchResult.LAUNCHED, pool.getFiberRuntime().launch(new FiberTask() {
                @Override
                protected boolean runStep() {
                    held.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                    return true;
                }
            }));
            context.changePageFrameSizes(64, 64);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                Assert.assertTrue(held.await(10, TimeUnit.SECONDS));
                final String joins = " FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j";
                context.setQueryEngine(QueryEngine.BATCH);
                final StringSink plan = new StringSink();
                TestUtils.printSql(compiler, context, "EXPLAIN SELECT t.id, u.v, w.c, y.id" + joins + " JOIN y ON w.c = y.c", plan);
                Assert.assertEquals(plan.toString(), 3, plan.toString().lines().filter(line -> line.contains("Hash Build") && line.endsWith("2 |")).count());
                context.setQueryEngine(QueryEngine.LEGACY);
                assertParallelMatchesLegacy(compiler, context, "SELECT t.id, u.v, w.c, y.id" + joins + " JOIN y ON w.c = y.c");
                assertParallelMatchesLegacy(compiler, context, "SELECT t.id, u.v, w.c, y.id" + joins + " LEFT JOIN y ON w.c = y.c");
                assertParallelMatchesLegacy(compiler, context, "SELECT count(*)" + joins + " JOIN y ON w.c = y.c");
            } finally {
                release.countDown();
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testJoinBuildSideFollowsReportedRowCounts() throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1_048_576);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE small_input AS (SELECT x::int id, x::int k FROM long_sequence(100_000))");
            execute("CREATE TABLE large_input AS (SELECT x::int id, (x % 100_000 + 1)::int k FROM long_sequence(200_000))");
            // a LIMIT over an input that reports its rows reports the rows it returns, a projection and a sort pass the
            // count on, and the join hashes the input that reports fewer rows, as legacy does; hashing small_input
            // exceeds the memory limit
            final String[] inputs = {
                    "SELECT id, k FROM large_input LIMIT :lo, :hi",
                    "SELECT id + 0 id, k FROM (SELECT id, k FROM large_input LIMIT :lo, :hi)",
                    "SELECT id, k FROM (SELECT id, k FROM large_input LIMIT :lo, :hi) ORDER BY id DESC"
            };
            // {lo, hi, rows of l JOIN s in the order of s, rows of s JOIN l in the order of s}
            final Object[][] bounds = {
                    {0L, 2L, "1\t2\n2\t3\n", "2\t1\n3\t2\n"},
                    {-2L, 0L, "200000\t1\n199999\t100000\n", "1\t200000\n100000\t199999\n"},
                    {3L, 5L, "4\t5\n5\t6\n", "5\t4\n6\t5\n"},
                    {0L, -199_998L, "1\t2\n2\t3\n", "2\t1\n3\t2\n"},
                    {0L, 0L, "", ""},
                    {5L, 5L, "", ""},
                    {300_000L, 300_002L, "", ""}
            };
            for (String input : inputs) {
                for (Object[] b : bounds) {
                    bindVariableService.setLong("lo", (Long) b[0]);
                    bindVariableService.setLong("hi", (Long) b[1]);
                    assertJoinOrder("SELECT l.id, s.id FROM (" + input + ") l JOIN small_input s ON s.k = l.k", "id\tid1\n" + b[2], false);
                    assertJoinOrder("SELECT l.id, s.id FROM (" + input + ") l FULL JOIN small_input s ON s.k = l.k WHERE l.id IS NOT NULL OR s.id IS NULL", "id\tid1\n" + b[2], false);
                    assertJoinOrder("SELECT s.id, l.id FROM small_input s JOIN (" + input + ") l ON s.k = l.k", "id\tid1\n" + b[3], false);
                }
            }
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select("SELECT l.id, s.id FROM (" + inputs[0] + ") l JOIN small_input s ON s.k = l.k")) {
                for (Object[] b : bounds) {
                    bindVariableService.setLong("lo", (Long) b[0]);
                    bindVariableService.setLong("hi", (Long) b[1]);
                    assertFactory("id\tid1\n" + b[2], factory);
                }
                execute("INSERT INTO large_input SELECT (x + 200_000)::int, x::int FROM long_sequence(100_000)");
                bindVariableService.setLong("lo", -1);
                bindVariableService.setLong("hi", 0);
                assertFactory("id\tid1\n300000\t100000\n", factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            // the count decides at its boundary: the join hashes the master only when it reports fewer rows than q's 3,
            // and then follows q's order
            execute("CREATE TABLE p AS (SELECT x::int id, x::int k FROM long_sequence(10))");
            execute("CREATE TABLE q (k INT, v INT)");
            execute("INSERT INTO q VALUES (3, 300), (2, 200), (1, 100)");
            execute("CREATE TABLE q2 (k INT, v INT)");
            execute("INSERT INTO q2 VALUES (10, 1_000), (9, 900), (1, 100)");
            // {lo, hi, slave, rows}
            final Object[][] boundaries = {
                    {0L, 3L, "q", "1\t100\n2\t200\n3\t300\n"},
                    {1L, 3L, "q", "3\t300\n2\t200\n"},
                    {-10L, -7L, "q", "1\t100\n2\t200\n3\t300\n"},
                    {-12L, -8L, "q", "2\t200\n1\t100\n"},
                    {0L, -7L, "q", "1\t100\n2\t200\n3\t300\n"},
                    {1L, -7L, "q", "3\t300\n2\t200\n"},
                    {8L, 12L, "q2", "10\t1000\n9\t900\n"},
                    {-2L, -2L, "q", ""}
            };
            for (Object[] b : boundaries) {
                bindVariableService.setLong("lo", (Long) b[0]);
                bindVariableService.setLong("hi", (Long) b[1]);
                assertJoinOrder("SELECT a.id, b.v FROM (SELECT id, k FROM p LIMIT :lo, :hi) a JOIN " + b[2] + " b ON a.k = b.k", "id\tv\n" + b[3], false);
            }
            // long_sequence() and a series of constant step report their rows too, a series of calendar step reports none
            // {n, rows of long_sequence(n), rows of generate_series(1, n), which descends to 0 for n = 0}
            final Object[][] sequences = {
                    {2L, "2\t200\n1\t100\n", "2\t200\n1\t100\n"},
                    {3L, "1\t100\n2\t200\n3\t300\n", "1\t100\n2\t200\n3\t300\n"},
                    {0L, "", "1\t100\n"}
            };
            for (Object[] c : sequences) {
                bindVariableService.setLong("n", (Long) c[0]);
                assertJoinOrder("SELECT a.x, b.v FROM (SELECT x::int x FROM long_sequence(:n)) a JOIN q b ON a.x = b.k", "x\tv\n" + c[1], false);
                assertJoinOrder("SELECT a.x, b.v FROM (SELECT generate_series::int x FROM generate_series(1, :n)) a JOIN q b ON a.x = b.k",
                        "x\tv\n" + c[2], false);
            }
            bindVariableService.setStr("e", "2024-02-01");
            assertJoinOrder("SELECT a.x, b.v FROM (SELECT month(generate_series) x FROM generate_series('2024-01-01', :e, '1M')) a JOIN q b ON a.x = b.k",
                    "x\tv\n1\t100\n2\t200\n", false);
            // LIMIT n, n returns no row whether or not its input reports its rows
            bindVariableService.setLong("lo", -2);
            bindVariableService.setLong("hi", -2);
            assertJoinOrder("SELECT l.id, s.id FROM (SELECT id, k FROM large_input WHERE id > 0 LIMIT :lo, :hi) l JOIN small_input s ON s.k = l.k", "id\tid1\n", false);
            // a LIMIT over a filter, a filter and a limited sort report no rows, so the join hashes the slave and follows
            // the master
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            bindVariableService.setLong("lo", -3);
            bindVariableService.setLong("hi", 0);
            assertJoinOrder("SELECT l.id, s.id FROM (SELECT id, k FROM large_input WHERE id % 2 = 0 AND id <= 200_000 LIMIT :lo, :hi) l JOIN small_input s ON s.k = l.k",
                    "id\tid1\n199996\t99997\n199998\t99999\n200000\t1\n", false);
            bindVariableService.setLong("lo", 0);
            bindVariableService.setLong("hi", 3);
            assertJoinOrder("SELECT l.id, s.id FROM (SELECT id, k FROM large_input WHERE id >= 99_999 LIMIT :lo, :hi) l JOIN small_input s ON s.k = l.k",
                    "id\tid1\n99999\t100000\n100000\t1\n100001\t2\n", false);
            bindVariableService.setLong("lo", 99_998);
            bindVariableService.setLong("hi", 100_001);
            assertJoinOrder("SELECT l.id, s.id FROM (SELECT id, k FROM (SELECT id, k FROM large_input LIMIT :lo, :hi) WHERE k > 0) l JOIN small_input s ON s.k = l.k",
                    "id\tid1\n99999\t100000\n100000\t1\n100001\t2\n", false);
            bindVariableService.setLong("lo", 0);
            bindVariableService.setLong("hi", 3);
            assertJoinOrder("SELECT l.id, s.id FROM (SELECT id, k FROM large_input WHERE id <= 200_000 ORDER BY id DESC LIMIT :lo, :hi) l JOIN small_input s ON s.k = l.k",
                    "id\tid1\n200000\t1\n199999\t100000\n199998\t99999\n", false);
            bindVariableService.setLong("n", 5);
            assertJoinOrder("SELECT l.id, s.id FROM (SELECT id, k FROM (SELECT id, k FROM large_input LIMIT :n) ORDER BY id DESC LIMIT :lo, :hi) l JOIN small_input s ON s.k = l.k",
                    "id\tid1\n5\t6\n4\t5\n3\t4\n", false);
            // a pipeline over a source that cannot tell its rows reports none
            try (BatchPipeline pipeline = new BatchPipeline(batchSource(new long[][]{{1, 1}}), new ObjList<>())) {
                Assert.assertEquals(-1, pipeline.reportedSize());
            }
        });
    }

    @Test
    public void testJoinBuildSideFollowsThePlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE s AS (SELECT x::int k, x * 100 sv FROM long_sequence(10))");
            execute("CREATE TABLE b AS (SELECT x id, (x % 20)::int k, timestamp_sequence('2024-01-01', 60_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            // the plan hashes the smaller master and the output follows the slave
            assertJoinMatchesLegacy("SELECT s.sv, b.id FROM s JOIN b ON s.k = b.k");
            // decided at execution: legacy trial-builds filtered slave then switches to hashing known-size s;
            // batch hashes the unknown-size slave, so rows match as multisets
            assertBatchMatchesLegacyUnordered("SELECT s.sv, b.id FROM s JOIN b ON s.k = b.k WHERE b.id % 3 = 0");
            assertBatchMatchesLegacyUnordered("SELECT s.sv, b.id FROM s JOIN (SELECT * FROM b WHERE ts IN '2024-01-01T01') b ON s.k = b.k");
            // decided at execution: a master filtered on one owner reports no row count either
            assertJoinMatchesLegacy("SELECT s.sv, b.id FROM (SELECT * FROM s WHERE rnd_double() < 2) s JOIN b ON s.k = b.k WHERE b.id % 3 = 0");
            assertJoinMatchesLegacy("SELECT b.id, s.sv FROM b JOIN s ON s.k = b.k WHERE b.id % 3 = 0");
            assertJoinMatchesLegacy("SELECT b.id, s.sv FROM b JOIN s ON s.k = b.k WHERE s.sv > 300");
            assertJoinMatchesLegacy("SELECT b.id, s.sv FROM (SELECT * FROM b WHERE ts IN '2024-01-01T01') b JOIN s ON s.k = b.k");
            assertJoinMatchesLegacy("SELECT b.id, s.sv FROM (SELECT * FROM b WHERE ts IN '2024-01-01T01') b JOIN (SELECT * FROM s LIMIT 7) s ON s.k = b.k");
            assertOuterJoinMatchesLegacy("SELECT s.sv, b.id FROM s FULL JOIN b ON s.k = b.k", 1);
            assertOuterJoinMatchesLegacy("SELECT s.sv, b.id FROM s FULL JOIN b ON s.k = b.k WHERE b.id % 3 = 0 OR b.id IS NULL", 1);
            assertOuterJoinMatchesLegacy("SELECT b.id, s.sv FROM b FULL JOIN s ON s.k = b.k AND s.sv > b.id", 0);
        });
    }

    @Test
    public void testJoinBuildWithoutRowsLeavesUnreadWhatNoRowReaches() throws Exception {
        // An empty build ends the rows of the input and of the steps before it: the aggregation that the probe reads and
        // the builds of those steps stay unread, unless a later RIGHT or FULL step puts out rows that nothing matched,
        // for which the builds from that step on complete. An input without rows does the same.
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT (x % 10)::INT k, x v FROM long_sequence(20_000))", context);
            engine.execute("CREATE TABLE d AS (SELECT (x % 12)::INT k, x id FROM long_sequence(30))", context);
            engine.execute("CREATE TABLE e AS (SELECT (x % 14)::INT k, x n FROM long_sequence(14))", context);
            final AtomicLong tRows = new AtomicLong();
            final AtomicLong eRows = new AtomicLong();
            registerRowObserver(engine, "see_t", v -> {
                tRows.incrementAndGet();
                return v;
            });
            registerRowObserver(engine, "see_e", n -> {
                eRows.incrementAndGet();
                return n;
            });
            final String groups = " FROM (SELECT k, sum(v) s FROM t WHERE see_t(v) > 0 GROUP BY k) g ";
            final String noGroups = " FROM (SELECT k, sum(v) s FROM t WHERE see_t(v) < 0 GROUP BY k) g ";
            final String e = "(SELECT * FROM e WHERE see_e(n) > 0) e ON g.k = e.k ";
            final String none = "JOIN (SELECT * FROM d WHERE id < 0) d ON g.k = d.k ";
            // the rows of t and of e that each query reads
            final Object[][] queries = {
                    {"SELECT g.k, d.id" + groups + none, 0, 0},
                    {"SELECT g.k, e.n" + groups + "JOIN " + e + none, 0, 0},
                    {"SELECT g.k, e.n" + groups + none + "JOIN " + e, 0, 14},
                    {"SELECT g.k, e.n" + groups + none + "RIGHT JOIN " + e, 0, 14},
                    {"SELECT g.k, e.n, f.id" + groups + "JOIN " + e + none + "FULL JOIN d f ON g.k = f.k", 0, 0},
                    {"SELECT count()" + groups + none + "RIGHT JOIN " + e, 0, 14},
                    {"SELECT count()" + groups + none + "FULL JOIN " + e, 0, 14},
                    {"SELECT g.k, d.id" + groups + "LEFT " + none, 20_000, 0},
                    {"SELECT g.k, e.n" + noGroups + "JOIN " + e, 20_000, 14},
                    {"SELECT g.k, e.n" + noGroups + "FULL JOIN " + e, 20_000, 14},
                    {"SELECT count()" + noGroups + "FULL JOIN " + e, 20_000, 14},
            };
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (Object[] query : queries) {
                    final String sql = (String) query[0];
                    final String expected = sortedRows(printRows(compiler, context, sql, QueryEngine.LEGACY));
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (int i = 0; i < 2; i++) {
                            tRows.set(0);
                            eRows.set(0);
                            final StringSink actual = new StringSink();
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                CursorPrinter.println(cursor, factory.getMetadata(), actual);
                            }
                            Assert.assertEquals(sql, expected, sortedRows(actual));
                            Assert.assertEquals(sql, (int) query[1], tRows.get());
                            Assert.assertEquals(sql, (int) query[2], eRows.get());
                        }
                    }
                }
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("see_t");
                engine.getFunctionFactoryCache().getFactories().remove("see_e");
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testJoinCancellation() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            final String sql = "SELECT a.a_long, b.a_int, b.a_varchar FROM all_types a JOIN all_types b ON a.a_int = b.a_int";
            final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = select(sql)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    breaker.cancel();
                    cursor.hasNext();
                    Assert.fail("expected cancellation while building");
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
                    Assert.fail("expected cancellation while probing");
                } catch (CairoException e) {
                    Assert.assertTrue(e.isInterruption());
                    Assert.assertTrue(rowCount < BatchRuntime.BATCH_ROW_COUNT);
                }
                breaker.reset();
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    Assert.assertEquals(count(compiler, sqlExecutionContext, sql), count(factory, sqlExecutionContext));
                }
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
            assertBatchMatchesLegacyUnordered("SELECT count() c, sum(a.a_long) s FROM all_types a JOIN all_types b ON a.a_int = b.a_int");
        });
    }

    @Test
    public void testJoinChainBuildFailsWhileItsPartitionsMerge() throws Exception {
        // a task that fails as the partitions of y's build merge ends the query with its error, whichever task it is and
        // however many fail, also when the kernel finds no memory left, and the next execution of the same plan returns
        // its rows
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT (x * 100)::INT id, x::TIMESTAMP ts FROM long_sequence(8)) TIMESTAMP(ts)", context);
            engine.execute("CREATE TABLE y AS (SELECT (x % 1_000)::INT c, x id, timestamp_sequence(0, 100_000L) ts FROM long_sequence(300_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            // a LEFT step builds its slave
            final String sql = "SELECT t.id, y.id FROM t LEFT JOIN y ON t.id = y.c";
            final AtomicBoolean isCharging = new AtomicBoolean();
            final AtomicLong charge = new AtomicLong();
            final AtomicLong chargedBytes = new AtomicLong();
            final AtomicInteger step = new AtomicInteger();
            final AtomicInteger merged = new AtomicInteger();
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                final String expected = sortedRows(printRows(compiler, context, sql, QueryEngine.LEGACY));
                engine.getBatchTestHooks().setMergeObserver((_, task, tasks) -> {
                    if (isCharging.compareAndSet(true, false)) {
                        // the rounds that lay the partitions out allocate them
                        final MemoryTracker tracker = context.getMemoryTracker();
                        while (charge.get() == 0) {
                            final long bytes = tracker.getAvailableBytes();
                            try {
                                charge.set(Unsafe.malloc(bytes, MemoryTag.NATIVE_DEFAULT, tracker));
                                chargedBytes.set(bytes);
                            } catch (CairoException e) {
                                // another task took some of them
                                Assert.assertTrue(e.isOutOfMemory());
                            }
                        }
                    }
                    if (tasks <= 8) {
                        // the round that spreads the rows of the drivers
                        return;
                    }
                    merged.incrementAndGet();
                    if (step.get() > 0 && task % step.get() == 1) {
                        throw CairoException.nonCritical().put("a merge fails");
                    }
                });
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256L << 20);
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    // no failure, one of a task amid the others, and one of every second task
                    for (int failing : new int[]{0, 8, 0, 2, 0}) {
                        step.set(failing);
                        merged.set(0);
                        if (failing == 0) {
                            TestUtils.assertEquals(expected, sortedRows(printFactoryRows(factory, context)));
                        } else {
                            final CairoException e = Assert.assertThrows(CairoException.class, () -> printFactoryRows(factory, context));
                            TestUtils.assertContains(e.getFlyweightMessage(), "a merge fails");
                        }
                        Assert.assertTrue(merged.get() > 0);
                    }
                    isCharging.set(true);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final CairoException e = Assert.assertThrows(CairoException.class, cursor::hasNext);
                        Assert.assertTrue(e.isOutOfMemory());
                        Unsafe.free(charge.get(), chargedBytes.get(), MemoryTag.NATIVE_DEFAULT, context.getMemoryTracker());
                    }
                    TestUtils.assertEquals(expected, sortedRows(printFactoryRows(factory, context)));
                }
            } finally {
                context.setQueryEngine(previousEngine);
                engine.getBatchTestHooks().setMergeObserver(null);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        });
    }

    @Test
    public void testJoinChainBuildMergesTwoPartitionsAtOnce() throws Exception {
        // the first task that merges a partition of y's build holds until another has started, which happens only when
        // two merge at once
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 4)::INT j, x::TIMESTAMP ts FROM long_sequence(200)) TIMESTAMP(ts)", context);
            engine.execute("CREATE TABLE w AS (SELECT x::INT j, x * 100 near, x * 100 * 1_000_003 far FROM long_sequence(3))", context);
            engine.execute("CREATE TABLE y AS (SELECT x % 4_001 near, x % 4_001 * 1_000_003 far, x id, timestamp_sequence(0, 1_000_000L) ts"
                    + " FROM long_sequence(270_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final AtomicBoolean isFirst = new AtomicBoolean();
            final AtomicBoolean isGuardFired = new AtomicBoolean();
            final AtomicReference<CountDownLatch> second = new AtomicReference<>();
            context.changePageFrameSizes(64, 64);
            try {
                engine.getBatchTestHooks().setMergeObserver((build, _, tasks) -> {
                    // a round of one task moves the few rows of one driver to their partitions
                    if (build.getColumnIndexQuiet("id") >= 0 && tasks > 1) {
                        if (isFirst.compareAndSet(true, false)) {
                            awaitGuarded(second.get(), isGuardFired);
                        } else {
                            second.get().countDown();
                        }
                    }
                });
                // a table by the places of its keys, and one that hashes keys that lie far apart
                for (String key : new String[]{"near", "far"}) {
                    final String sql = "SELECT t.id, w." + key + ", y.id FROM t JOIN w ON t.j = w.j JOIN y ON w." + key + " = y." + key;
                    final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                    second.set(new CountDownLatch(1));
                    isFirst.set(true);
                    assertRowsMatchLegacy(compiler, context, sql, expected, printRows(compiler, context, sql, QueryEngine.BATCH));
                    Assert.assertFalse("no round of several tasks: " + key, isFirst.get());
                    Assert.assertFalse("no two partitions merged at once: " + key, isGuardFired.get());
                }
            } finally {
                engine.getBatchTestHooks().setMergeObserver(null);
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testJoinChainBuildOfEitherInputIsCollectedByItsScanDrivers() throws Exception {
        // document 22, section 2: the drivers of a table scan collect the master a step builds by plan, so that build
        // may overlap w's, which the drivers of w's scan collect: s's rows are collected while w's still are, and the
        // drivers of b's scan probe both builds. A FULL
        // step builds the input that reports fewer rows when it executes: the drivers of that input's scan collect it,
        // and the other input reaches the probe through its gather; one factory builds s, then b once s holds more rows.
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE s AS (SELECT x::INT k, x * 100 sv FROM long_sequence(10))", context);
            engine.execute("CREATE TABLE b AS (SELECT x id, (x % 4)::INT j, timestamp_sequence('2024-01-01', 60_000_000L) ts FROM long_sequence(5_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE w AS (SELECT x c, timestamp_sequence(0, 1_000_000L) ts FROM long_sequence(1_000_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final AtomicLong wRows = new AtomicLong();
            final AtomicLong wRowsAtS = new AtomicLong(-1);
            final CountDownLatch sStarted = new CountDownLatch(1);
            final Thread consumer = Thread.currentThread();
            final WorkerHold hold = new WorkerHold(sStarted);
            final AtomicBoolean measuring = new AtomicBoolean();
            registerRowObserver(engine, "see_w", c -> {
                // Only a worker may hold a row of w. The consumer can be the only driver with a ready read
                // and must finish its step before it can start s.
                if (measuring.get() && sStarted.getCount() != 0 && Thread.currentThread() != consumer) {
                    hold.hold();
                }
                wRows.incrementAndGet();
                return c;
            });
            registerRowObserver(engine, "see_s", sv -> {
                if (measuring.get() && wRowsAtS.compareAndSet(-1, wRows.get())) {
                    sStarted.countDown();
                }
                return sv;
            });
            try {
                final String chain = "SELECT s.sv, b.id, w.c FROM (SELECT k, see_s(sv) sv FROM s) s JOIN b ON s.k = b.j"
                        + " LEFT JOIN (SELECT * FROM w WHERE see_w(c) > 0) w ON b.id = w.c";
                String plan = explainBatch(compiler, context, chain);
                Assert.assertEquals(plan, 2, countPlanLines(plan, "Hash Build", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Ordered Gather", 1));
                final String expected = printRows(compiler, context, chain, QueryEngine.LEGACY);
                wRows.set(0);
                measuring.set(true);
                try {
                    TestUtils.assertEquals(expected, printRows(compiler, context, chain, QueryEngine.BATCH));
                } finally {
                    measuring.set(false);
                }
                Assert.assertFalse("s did not start while w could still collect rows", hold.isGuardFired());
                Assert.assertEquals(1_000_000, wRows.get());
                Assert.assertTrue("s collected after w row " + wRowsAtS.get(), wRowsAtS.get() >= 0 && wRowsAtS.get() < 1_000_000);
                assertParallelMatchesLegacy(compiler, context, chain + " LIMIT 5");
                assertParallelMatchesLegacy(compiler, context, chain + " LIMIT -5");
                final String full = "SELECT s.sv, b.id FROM s FULL JOIN b ON s.k = b.j";
                plan = explainBatch(compiler, context, full);
                TestUtils.assertContains(plan, "builds the input that reports fewer rows when it executes and probes the other");
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Ordered Gather", 1));
                Assert.assertEquals(plan, 2, countPlanLines(plan, "Table Scan", 4));
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(full, context).getRecordCursorFactory()) {
                    for (int i = 0; i < 2; i++) {
                        final StringSink actual = new StringSink();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            CursorPrinter.println(cursor, factory.getMetadata(), actual);
                        }
                        // the unmatched build rows come in an order of the build's own
                        TestUtils.assertEquals(sortedRows(printRows(compiler, context, full, QueryEngine.LEGACY)), sortedRows(actual));
                        context.setQueryEngine(QueryEngine.BATCH);
                        engine.execute("INSERT INTO s SELECT (x + 10)::INT, x FROM long_sequence(10_000)", context);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("see_w");
                engine.getFunctionFactoryCache().getFactories().remove("see_s");
            }
        });
    }

    @Test
    public void testJoinChainBuildStartsTheNextBuildBetweenDriverSteps() throws Exception {
        // a read wait of w's scan would delay its first row past the batch of y the test counts
        readOnTheDriver();
        // Tasks hold three of the four workers, so the consumer helps the four drivers of y, the first build: it
        // returns to the builds after each driver step, so w, which may overlap y once y holds a row, starts and
        // completes while y still collects. Each step the consumer of a measured execution helps yields at its first
        // batch (SteppedClock), and the free worker holds its first row of y until w starts (WorkerHold): w starts
        // after the consumer's first step, a batch of y in. Under a memory limit the same holds while it leaves
        // headroom for both builds, and a y read by an interval scan, which bounds no row count, does not overlap w.
        final TestWorkerPool pool = new TestWorkerPool("one-lane", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        final SteppedClock clock = new SteppedClock();
        runParallel(pool, clock.configuration(configuration), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 4)::INT j, x::TIMESTAMP ts FROM long_sequence(8)) TIMESTAMP(ts)", context);
            engine.execute("CREATE TABLE w AS (SELECT x::INT j, x * 100 c FROM long_sequence(3))", context);
            engine.execute("CREATE TABLE y AS (SELECT x % 401 c, x id, timestamp_sequence(0, 1_000_000L) ts FROM long_sequence(1_000_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            final AtomicLong yRows = new AtomicLong();
            final AtomicLong yRowsAtW = new AtomicLong(-1);
            final AtomicReference<WorkerHold> yHold = new AtomicReference<>();
            final AtomicReference<CountDownLatch> wStarted = new AtomicReference<>();
            registerRowObserver(engine, "see_y", id -> {
                final WorkerHold hold = yHold.get();
                if (hold != null) {
                    hold.hold();
                }
                yRows.incrementAndGet();
                return id;
            });
            registerRowObserver(engine, "see_w", j -> {
                if (yRowsAtW.compareAndSet(-1, yRows.get())) {
                    final CountDownLatch started = wStarted.get();
                    if (started != null) {
                        started.countDown();
                    }
                }
                return j;
            });
            final CountDownLatch held = new CountDownLatch(3);
            final CountDownLatch release = new CountDownLatch(1);
            for (int i = 0; i < 3; i++) {
                Assert.assertSame(LaunchResult.LAUNCHED, pool.getFiberRuntime().launch(new FiberTask() {
                    @Override
                    protected boolean runStep() {
                        held.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException e) {
                            throw new AssertionError(e);
                        }
                        return true;
                    }
                }));
            }
            final String join = "SELECT t.id, w.c, y.id FROM t JOIN (SELECT * FROM w WHERE see_w(j) > 0) w ON t.j = w.j JOIN (SELECT * FROM y WHERE ";
            final String all = join + "see_y(id) > 0) y ON w.c = y.c";
            final String interval = join + "see_y(id) > 0 AND ts < '1970-01-12') y ON w.c = y.c";
            try {
                Assert.assertTrue(held.await(10, TimeUnit.SECONDS));
                final String plan = explainBatch(compiler, context, all);
                Assert.assertEquals(plan, 2, countPlanLines(plan, "Hash Build", 4));
                for (long limit : new long[]{0, 1L << 30}) {
                    setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
                    assertParallelMatchesLegacy(compiler, context, all);
                    // the legacy run reads y first and w then, the batch run reads w while y collects
                    final String expected = printRows(compiler, context, all, QueryEngine.LEGACY);
                    final CountDownLatch started = new CountDownLatch(1);
                    final WorkerHold hold = new WorkerHold(started);
                    yRows.set(0);
                    yRowsAtW.set(-1);
                    wStarted.set(started);
                    yHold.set(hold);
                    clock.step(Thread.currentThread());
                    final String actual;
                    try {
                        actual = printRows(compiler, context, all, QueryEngine.BATCH);
                    } finally {
                        clock.step(null);
                        yHold.set(null);
                        wStarted.set(null);
                    }
                    assertRowsMatchLegacy(compiler, context, all, expected, actual);
                    Assert.assertEquals(1_000_000, yRows.get());
                    Assert.assertTrue("no worker held y", hold.isHeld());
                    Assert.assertFalse("w did not start while a worker held y", hold.isGuardFired());
                    final long atW = yRowsAtW.get();
                    Assert.assertTrue("w started at y row " + atW, atW > 0 && atW <= BatchRuntime.BATCH_ROW_COUNT);
                }
                // y's interval holds the exact bounded rows of 11 days (950,400 rows): under 1 GiB
                // headroom both builds overlap; under a tight 50 MiB limit (above y's actual build
                // footprint, below its ~57 MiB estimateBytes()) headroom rejects overlap so y
                // completes before w starts.
                final String expectedInterval = printRows(compiler, context, interval, QueryEngine.LEGACY);
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 1L << 30);
                final CountDownLatch intervalStarted = new CountDownLatch(1);
                final WorkerHold intervalHold = new WorkerHold(intervalStarted);
                yRows.set(0);
                yRowsAtW.set(-1);
                wStarted.set(intervalStarted);
                yHold.set(intervalHold);
                clock.step(Thread.currentThread());
                final String actualInterval;
                try {
                    actualInterval = printRows(compiler, context, interval, QueryEngine.BATCH);
                } finally {
                    clock.step(null);
                    yHold.set(null);
                    wStarted.set(null);
                }
                assertRowsMatchLegacy(compiler, context, interval, expectedInterval, actualInterval);
                Assert.assertEquals(950_400, yRows.get());
                Assert.assertTrue("no worker held interval y", intervalHold.isHeld());
                Assert.assertFalse("w did not start while a worker held interval y", intervalHold.isGuardFired());
                final long atIntervalW = yRowsAtW.get();
                Assert.assertTrue("w started at interval y row " + atIntervalW, atIntervalW > 0 && atIntervalW <= BatchRuntime.BATCH_ROW_COUNT);

                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 50L << 20);
                yRows.set(0);
                yRowsAtW.set(-1);
                assertRowsMatchLegacy(compiler, context, interval, expectedInterval, printRows(compiler, context, interval, QueryEngine.BATCH));
                Assert.assertEquals(950_400, yRows.get());
                Assert.assertEquals(950_400, yRowsAtW.get());
            } finally {
                release.countDown();
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                engine.getFunctionFactoryCache().getFactories().remove("see_y");
                engine.getFunctionFactoryCache().getFactories().remove("see_w");
            }
        });
    }

    @Test
    public void testJoinChainCoveragePlanningFailuresPartwayThroughASegment() throws Exception {
        // a generation that fails at any event it passes, partway through a segment of probes, a block join's copy, a
        // frame lookup's table, a RIGHT block join's segment, a fan-out after a serial step, a horizon or a window join,
        // fails the compilation with that error and leaves nothing open; the plan then compiles and returns legacy's
        // rows
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, (x % 4)::INT j, timestamp_sequence('2024-01-01', 60_000_000L) ts"
                    + " FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT (x % 5)::INT k, (x * 10)::INT v FROM long_sequence(10))", context);
            engine.execute("CREATE TABLE w AS (SELECT (x / 2 * 7 - 300)::INT lo, (x % 4)::INT j, x * 100 c FROM long_sequence(700))", context);
            engine.execute("CREATE TABLE s AS (SELECT (x % 4)::INT j, x v, timestamp_sequence('2024-01-01', 90_000_000L) ts"
                    + " FROM long_sequence(300)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE m AS (SELECT x id, (x % 5)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts"
                    + " FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE q AS (SELECT x id, (x % 5)::INT k, timestamp_sequence('2024-01-01', 3_000_000) ts"
                    + " FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE a AS (SELECT x::INT x FROM long_sequence(2))", context);
            engine.execute("CREATE TABLE b AS (SELECT (x * 2 - 1)::INT x FROM long_sequence(2))", context);
            engine.execute("CREATE TABLE c AS (SELECT x::INT x FROM long_sequence(4))", context);
            final String window = "t.id >= w.lo AND t.id < w.lo + 3";
            assertPlanningFailuresFreeWhatTheyBuilt(engine, compiler, context,
                    // three probes in the drivers of t's filtered scan, each build fed by its scan's drivers; a row of t joins
                    // 26,000 rows
                    "SELECT t.id, u.v, w.c, s.v FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j JOIN s ON t.j = s.j WHERE t.id > 1_950",
                    // a probe and a FULL block join, whose copy of a sub-query it builds at once and whose rows nothing
                    // matched it emits
                    "SELECT t.id, u.v, w.lo FROM t JOIN u ON t.k = u.k FULL JOIN (SELECT (x * 7 - 300)::INT lo FROM long_sequence(300)) w ON " + window,
                    // a frame lookup of a filtered table after a probe, and a probe after it
                    "SELECT t.id, u.v, s.v, w.c FROM t JOIN u ON t.k = u.k ASOF JOIN (s WHERE v > 2) s ON (j) JOIN w ON t.j = w.j",
                    // a RIGHT block join's segment over a filtered table and the rows of the probe before it, with a filter
                    // of the joined rows
                    "SELECT t.id, u.v, w.c FROM t JOIN u ON t.k = u.k RIGHT JOIN (SELECT * FROM w WHERE c > 300) w ON " + window
                            + " WHERE t.id IS NULL OR w.c > t.id",
                    // a serial SPLICE, then a fan-out to the probes after it, and a projection behind a fan-out
                    "SELECT t.id, s.v, w.c, u.v, lpad(t.id::VARCHAR, 9, '0') p FROM (t WHERE id > 5) t SPLICE JOIN (s WHERE v > 2) s"
                            + " JOIN w ON t.j = w.j JOIN u ON t.k = u.k",
                    // a sort over the probes of t's scan drivers, and a filter over a limit of them
                    "SELECT t.id, u.v, w.c FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j ORDER BY u.v DESC, t.id, w.c",
                    "SELECT * FROM (SELECT t.id, u.v FROM t JOIN u ON t.k = u.k LIMIT 1_000_000) WHERE v > 20",
                    // a count the probes of t's scan drivers compute, and groups they partition
                    "SELECT count() FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j",
                    "SELECT t.k, sum(u.v) s FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j GROUP BY t.k ORDER BY t.k",
                    // a serial RIGHT step, the OUTER CROSS step after it and a filter of their rows
                    "SELECT a.x ax, b.x bx, c.x cx FROM a, b RIGHT JOIN c ON c.x = a.x WHERE c.x + b.x > 2 ORDER BY cx, ax, bx",
                    // a serial UNNEST of rows whose symbols their input builds, with a filter of its rows
                    "SELECT t.id, t.s, e.x FROM (SELECT id, (id % 3)::STRING::SYMBOL s FROM t) t, UNNEST(ARRAY[t.id::DOUBLE, -t.id::DOUBLE]) e(x) WHERE e.x > 3",
                    // a horizon in the drivers of m's scan, one over a filtered slave and one over a slave whose filter
                    // reads a sub-query
                    "SELECT m.id, h.offset, q.id FROM m HORIZON JOIN q ON (k) LIST (-5s, 0s, 5s) AS h",
                    "SELECT m.id, h.offset, q.id FROM m HORIZON JOIN (q WHERE id > 3) q ON (k) LIST (0s, 5s) AS h",
                    "SELECT m.id, h.offset, q.id FROM m HORIZON JOIN (q WHERE id > (SELECT min(id) + 2 FROM q)) q ON (k) LIST (0s) AS h",
                    // a horizon on one driver over t's scan, too short to split
                    "SELECT t.id, h.offset, s.v FROM t HORIZON JOIN s ON (j) LIST (0s, 5s) AS h",
                    // a window join in the drivers of m's scan, and one on one driver over t's
                    "SELECT m.id, sum(q.id) s FROM m WINDOW JOIN q ON (k) RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING",
                    "SELECT t.id, sum(s.v) sv FROM t WINDOW JOIN s ON (j) RANGE BETWEEN 1 minute PRECEDING AND 1 minute FOLLOWING"
            );
        });
    }

    @Test
    public void testJoinChainCoverageSerialFilterOfJoinedRowsEndsTheSegmentBeforeTheNextStep() throws Exception {
        // document 22, section 4: a filter of the rows an UNNEST step expands that cannot run in drivers ends the
        // segment after that step: the owner filters the rows the drivers of t's scan expanded, behind an ordered
        // gather, and a fan-out hands them to the drivers of the join after it, which looks up the key it computes from
        // e.x or, for a range, tests pairs of rows. The rows equal legacy's, in its order
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, timestamp_sequence('2024-01-01', 60_000_000L) ts"
                    + " FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE w AS (SELECT (x * 3)::INT c, x n FROM long_sequence(700))", context);
            registerRowObserver(engine, "serial_id", false, v -> v);
            try {
                for (String[] join : new String[][]{
                        {"w.c = e.x::INT", "Hash Join"},
                        {"w.c BETWEEN e.x::INT - 1 AND e.x::INT", "Cross Join"}
                }) {
                    final String sql = "SELECT t.id, e.x, w.n FROM t, UNNEST(ARRAY[t.id::DOUBLE, (t.id + 1)::DOUBLE]) e(x)"
                            + " JOIN w ON " + join[0] + " WHERE serial_id(e.x::LONG) % 2 = 0";
                    final String plan = explainBatch(compiler, context, sql);
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Unnest", 4));
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Filter", 1));
                    TestUtils.assertContains(plan, "filter: serial_id(e.x::LONG) % 2 = 0");
                    Assert.assertEquals(plan, 1, countPlanLines(plan, join[1], 4));
                    Assert.assertEquals(plan, 2, countPlanLines(plan, "Ordered Gather", 1));
                    assertParallelMatchesLegacy(compiler, context, sql);
                    assertParallelMatchesLegacy(compiler, context, sql + " LIMIT 7");
                }
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("serial_id");
            }
        });
    }

    @Test
    public void testJoinChainCoverageStepNullExtendedByItsOnConditionRunsInDrivers() throws Exception {
        // document 22, section 4: the equalities a later INNER join implies key an outer step whose ON condition decides
        // the rows it NULL-extends, as each NULL key of the other input matches only through that condition, and the
        // drivers run the step as any other. The rows are those of the same join over a
        // LIMIT that implies no key, which a NULL key of fh_a, fh_b or fh_c joins to NULL keys
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE fh_a (id INT, x INT, w INT)", context);
            engine.execute("CREATE TABLE fh_b (id INT, x INT, k INT)", context);
            engine.execute("CREATE TABLE fh_c (id INT, k INT)", context);
            engine.execute("INSERT INTO fh_a VALUES (1, 1, NULL), (2, 1, 5), (3, 0, 5), (4, NULL, NULL), (5, 1, 7)", context);
            engine.execute("INSERT INTO fh_b VALUES (10, 2, 5), (11, 0, NULL), (12, 3, 9), (13, 3, NULL), (14, 2, 5), (15, NULL, NULL)", context);
            engine.execute("INSERT INTO fh_c VALUES (20, NULL), (21, 5), (22, 9), (23, 7)", context);
            // every row of fh_a pairs with a row of fh_b whose x > 1, and fh_b's rows 11 and 15 with none
            final String preserved = """
                    aid\tbid\tcid
                    1\t13\t20
                    2\t10\t21
                    2\t14\t21
                    3\t10\t21
                    3\t14\t21
                    4\t13\t20
                    """;
            final String extended = """
                    aid\tbid\tcid
                    null\t11\t20
                    null\t15\t20
                    1\t13\t20
                    2\t10\t21
                    2\t14\t21
                    3\t10\t21
                    3\t14\t21
                    4\t13\t20
                    """;
            // {join, operation, rows}
            final String[][] steps = {{"LEFT", "Hash Left Join", preserved}, {"RIGHT", "Hash Right Join", extended}, {"FULL", "Hash Full Join", extended}};
            for (String[] step : steps) {
                final String sql = "SELECT a.id aid, b.id bid, c.id cid FROM fh_a a " + step[0] + " JOIN fh_b b ON b.x > 1"
                        + " JOIN fh_c c ON a.w = c.k AND b.k = c.k ORDER BY 1, 2, 3";
                final String plan = explainBatch(compiler, context, sql);
                Assert.assertEquals(plan, 1, countPlanLines(plan, step[1], 4));
                TestUtils.assertNotContains(plan, "runs on one driver");
                TestUtils.assertContains(plan, "condition: a.w = b.k");
                final String reference = "SELECT ab.aid, ab.bid, c.id cid FROM (SELECT a.id aid, a.w aw, b.id bid, b.k bk FROM fh_a a " + step[0]
                        + " JOIN fh_b b ON b.x > 1 LIMIT 1_000_000) ab JOIN fh_c c ON c.k = ab.aw AND c.k = ab.bk ORDER BY 1, 2, 3";
                TestUtils.assertEquals(sql, step[2], printRows(compiler, context, reference, QueryEngine.LEGACY));
                TestUtils.assertEquals(sql, step[2], printRows(compiler, context, sql, QueryEngine.BATCH));
                assertParallelMatchesLegacy(compiler, context, sql);
            }
        });
    }

    @Test
    public void testJoinChainCoverageWalApplicationRunsEveryStepOnOneDriver() throws Exception {
        // the WAL apply job compiles the UPDATE of a WAL table again in a context that applies the transaction in one
        // thread, so every step of a join in its sub-queries runs on one driver, a hash step and an LT step, which
        // sweeps where one driver would look its matches up by time frame; the batch engine applies the rows legacy
        // applies to a copy of the table. A WAL UPDATE reads no other table, so its joins read the table itself
        assertMemoryLeak(() -> {
            for (String table : new String[]{"dst_legacy", "dst_batch"}) {
                execute("CREATE TABLE " + table + " AS (SELECT x id, (x % 5)::INT k, ('i' || x)::SYMBOL s, 0L v, timestamp_sequence('2024-01-01', 10_000_000) ts"
                        + " FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY WAL");
            }
            drainWalQueue();
            // the hash step keeps the rows whose previous id has key 2, and the LT step those whose previous row of their
            // key, five ids before, has an id that is a multiple of 3
            final String[] updates = {
                    "UPDATE %1$s SET v = v + 1 WHERE s IN (SELECT a.s FROM %1$s a JOIN %1$s b ON a.id = b.id + 1 WHERE b.k = 2)",
                    "UPDATE %1$s SET v = v + 2 WHERE s IN (SELECT a.s FROM %1$s a LT JOIN %1$s b ON (k) WHERE b.id %% 3 = 0)"
            };
            final AtomicInteger generations = new AtomicInteger();
            engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                @Override
                public void onGenerate() {
                    generations.incrementAndGet();
                }
            });
            final QueryEngine previousEngine = configuration.getSqlQueryEngine();
            final QueryEngine previousContextEngine = sqlExecutionContext.getQueryEngine();
            try {
                setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "legacy");
                sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                for (String update : updates) {
                    execute(String.format(update, "dst_legacy"));
                }
                drainWalQueue();
                Assert.assertEquals(0, generations.get());
                setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, "batch");
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                for (String update : updates) {
                    execute(String.format(update, "dst_batch"));
                }
                generations.set(0);
                drainWalQueue();
                Assert.assertTrue("the batch engine applied no UPDATE", generations.get() >= updates.length);
            } finally {
                engine.getBatchTestHooks().setCompileObserver(null);
                setProperty(PropertyKey.CAIRO_SQL_QUERY_ENGINE, previousEngine.getName());
                sqlExecutionContext.setQueryEngine(previousContextEngine);
            }
            // ids 3 mod 5 take 1: 1_000 of them; ids 2 mod 3 past 5 take 2: 1_665 of them, 8 to 5_000; ids 8 mod 15 take both: 333
            for (String table : new String[]{"dst_legacy", "dst_batch"}) {
                assertQuery("SELECT count() n, sum(v) total, count_distinct(v) d FROM " + table + " WHERE v <> 0").noLeakCheck().expectSize().noRandomAccess()
                        .returns("n\ttotal\td\n2332\t4330\t3\n");
            }
            assertSqlCursors("SELECT * FROM dst_legacy", "SELECT * FROM dst_batch");
            // no EXPLAIN runs in the WAL apply job: a context that reports a WAL application shows the steps the job
            // plans, an LT step without a filter sweeping on one driver with its reason, where a context with four
            // drivers, or one, looks its matches up by time frame
            final String lt = "SELECT a.s, b.id FROM dst_batch a LT JOIN dst_batch b ON (k)";
            try (
                    PlanCapacityWorkers ignored = new PlanCapacityWorkers(4);
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl walApplication = new SqlExecutionContextImpl(engine, 4) {
                        @Override
                        public boolean isWalApplication() {
                            return true;
                        }
                    }.with(engine.getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext())
            ) {
                final String plan = explainBatch(compiler, walApplication, lt);
                assertJoinChainCoverageNote(plan, "Lt Join Sweep", "runs on one driver as it applies a WAL transaction in one thread");
                Assert.assertEquals(plan, 0, plan.lines().filter(line -> line.endsWith(" 4 |")).count());
                for (int workers : new int[]{1, 4}) {
                    try (SqlExecutionContextImpl query = TestUtils.createSqlExecutionCtx(engine, workers)) {
                        TestUtils.assertContains(explainBatch(compiler, query, lt), "Lt Join Frame Lookup");
                    }
                }
            }
        });
    }

    @Test
    public void testJoinChainEmptyBuildKeepsTheUnmatchedRowsOfLaterOuterSteps() throws Exception {
        // an empty INNER build ends the probe of its segment, but the rows a later FULL step matched to nothing still
        // follow, a block join's copy and a hash step's build alike, through the steps after it; an outer step before
        // the empty build has no row left, and legacy reads no row of a copy that no row reaches. e is empty.
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, timestamp_sequence('2024-01-01', 20_000_000L) ts"
                    + " FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT (1 + x % 5)::INT k, (x * 10)::INT v FROM long_sequence(10))", context);
            engine.execute("CREATE TABLE w AS (SELECT (x / 2 * 7 - 300)::INT lo, x c, timestamp_sequence('2024-01-01', 1_000_000L) ts"
                    + " FROM long_sequence(700)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE v AS (SELECT x::INT x FROM long_sequence(3))", context);
            engine.execute("CREATE TABLE e (k INT, v INT)", context);
            final AtomicLong wRows = new AtomicLong();
            registerRowObserver(engine, "see_w", c -> {
                wRows.incrementAndGet();
                return c;
            });
            context.changePageFrameSizes(128, 128);
            try {
                final String window = "t.id >= w.lo AND t.id < w.lo + 3";
                // {chain, rows of the result}
                final Object[][] chains = {
                        {"SELECT t.id, w.c FROM t JOIN e ON t.k = e.k FULL JOIN w ON " + window, 700},
                        {"SELECT t.id, w.c, v.x FROM t JOIN e ON t.k = e.k FULL JOIN w ON " + window + " CROSS JOIN v", 2_100},
                        {"SELECT t.id, u.v FROM t JOIN e ON t.k = e.k FULL JOIN u ON t.k = u.k", 10},
                        {"SELECT t.id, u.v, w.c FROM t JOIN e ON t.k = e.k FULL JOIN u ON t.k = u.k FULL JOIN w ON " + window, 710},
                        {"SELECT t.id, w.c FROM t FULL JOIN (SELECT lo, see_w(c) c FROM w) w ON " + window + " JOIN e ON w.lo = e.k", 0},
                        {"SELECT t.id, u.v FROM t FULL JOIN u ON t.k = u.k JOIN e ON u.k = e.k", 0}
                };
                for (Object[] chain : chains) {
                    final String sql = (String) chain[0];
                    final String plan = explainBatch(compiler, context, sql);
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Nested Loop Full Join", 4) + countPlanLines(plan, "Hash Full Join", 4)
                            - (sql.contains("FULL JOIN w") && sql.contains("FULL JOIN u") ? 1 : 0));
                    wRows.set(0);
                    final String batch = printRows(compiler, context, sql, QueryEngine.BATCH);
                    Assert.assertEquals(sql, (int) chain[1], batch.lines().count() - 1);
                    if ((int) chain[1] == 0) {
                        Assert.assertEquals(sql, 0, wRows.get());
                    }
                    // the unmatched rows of a hash step come in an order of its build's own
                    TestUtils.assertEquals(sql, sortedRows(printRows(compiler, context, sql, QueryEngine.LEGACY)), sortedRows(batch));
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
                engine.getFunctionFactoryCache().getFactories().remove("see_w");
            }
        });
    }

    @Test
    public void testJoinChainExplainNamesEachStepsDegreeAndWhyAStepRunsOnOneDriver() throws Exception {
        // document 22, section 5: each step shows the drivers it runs in, and a step that runs on one driver where the
        // query has four says why; the steps after it fan out to four drivers again
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, (x % 4)::INT j, timestamp_sequence('2024-01-01', 60_000_000L) ts"
                    + " FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT (x % 5)::INT k, (x * 10)::INT v FROM long_sequence(10))", context);
            engine.execute("CREATE TABLE w AS (SELECT x::INT j, (x * 100)::INT c FROM long_sequence(3))", context);
            engine.execute("CREATE TABLE s AS (SELECT (x % 4)::INT j, x v, timestamp_sequence('2024-01-01', 90_000_000L) ts"
                    + " FROM long_sequence(300)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            registerRowObserver(engine, "serial_id", false, v -> v);
            try {
                // the ON residual of w's LEFT step calls a function without parallel support, so that step runs on one
                // driver, as does the filter of an INNER step that calls it; the drivers of t's scan probe u, an ordered
                // gather feeds w's step and a fan-out the probe of s
                final String left = "SELECT t.id, u.v, w.c, s.v FROM t JOIN u ON t.k = u.k LEFT JOIN w ON t.j = w.j AND serial_id(w.c + t.id) > 0"
                        + " JOIN s ON t.j = s.j";
                String plan = explainBatch(compiler, context, left);
                assertParallelMatchesLegacy(compiler, context, left);
                Assert.assertEquals(plan, 2, countPlanLines(plan, "Hash Join", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Hash Left Join", 1));
                Assert.assertEquals(plan, 2, countPlanLines(plan, "Ordered Gather", 1));
                TestUtils.assertContains(plan, "runs on one driver as it evaluates an ON condition that cannot run in parallel");
                final String inner = "SELECT t.id, u.v, w.c, s.v FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j AND serial_id(w.c + t.id) > 0"
                        + " JOIN s ON t.j = s.j";
                plan = explainBatch(compiler, context, inner);
                assertParallelMatchesLegacy(compiler, context, inner);
                Assert.assertEquals(plan, 3, countPlanLines(plan, "Hash Join", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Filter", 1));
                TestUtils.assertContains(plan, "runs on one driver as it applies a filter that cannot run in parallel");
                // each driver of a SPLICE of two tables filters and joins the rows of a range of time, and the hash steps
                // after it run in the same drivers
                final String splice = "SELECT t.id, s.v, w.c, u.v FROM (t WHERE id % 3 <> 0) t SPLICE JOIN (s WHERE v % 2 = 0) s"
                        + " JOIN w ON t.j = w.j JOIN u ON t.k = u.k";
                plan = explainBatch(compiler, context, splice);
                assertParallelMatchesLegacy(compiler, context, splice);
                Assert.assertEquals(plan, 2, countPlanLines(plan, "Hash Join", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Splice Join", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Ordered Gather", 1));
                // non-table inputs collect into Splice Build and join time ranges in parallel, and the hash steps after run in four
                final String spliceOfRows = "SELECT t.id, s.v, w.c, u.v FROM (t WHERE id % 3 <> 0) t"
                        + " SPLICE JOIN ((SELECT * FROM (s UNION ALL s) ORDER BY ts) TIMESTAMP(ts)) s JOIN w ON t.j = w.j JOIN u ON t.k = u.k";
                plan = explainBatch(compiler, context, spliceOfRows);
                assertParallelMatchesLegacy(compiler, context, spliceOfRows);
                Assert.assertEquals(plan, 2, countPlanLines(plan, "Hash Join", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Splice Join", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Splice Build", 4));
                TestUtils.assertContains(plan, "joins time ranges in parallel");
                // a brief LIMIT keeps non-table SPLICE streaming on one driver without materializing the subquery
                final String briefSplice = spliceOfRows + " LIMIT 10";
                plan = explainBatch(compiler, context, briefSplice);
                assertParallelMatchesLegacy(compiler, context, briefSplice);
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Splice Join", 1));
                TestUtils.assertContains(plan, "runs on one driver as it advances both inputs in timestamp order");
                // an ASOF step over a derived right input runs in the drivers of the step before it, over a build whose
                // drivers collect the rows that the UNION ALL merges on one
                final String asof = "SELECT t.id, u.v, s.v, w.c FROM t JOIN u ON t.k = u.k"
                        + " ASOF JOIN ((SELECT * FROM (s UNION ALL s) ORDER BY ts) TIMESTAMP(ts)) s ON (j) JOIN w ON t.j = w.j";
                plan = explainBatch(compiler, context, asof);
                assertParallelMatchesLegacy(compiler, context, asof);
                Assert.assertEquals(plan, 2, countPlanLines(plan, "Hash Join", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Asof Join", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Ordered Build", 4));
                // {query, the reason its step gives}
                final String[][] reasons = {
                        {"SELECT t.id, e.x FROM t, UNNEST(ARRAY[rnd_double()]) e(x)", "runs on one driver as it evaluates an expression that cannot run in parallel"},
                        {"SELECT * FROM UNNEST(ARRAY[1.0, 2.0]) e(x)", "runs on one driver as it expands values of no input row"}
                };
                for (String[] reason : reasons) {
                    TestUtils.assertContains(reason[0], explainBatch(compiler, context, reason[0]), reason[1]);
                }
                // the drivers share the dictionary of a SYMBOL the input computes
                final String symbols = "SELECT t.id, t.ks, u.v FROM (SELECT id, k, (k % 3)::STRING::SYMBOL ks FROM t) t JOIN u ON t.k = u.k";
                plan = explainBatch(compiler, context, symbols);
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Hash Join", 4));
                TestUtils.assertNotContains(plan, "runs on one driver");
                assertParallelMatchesLegacy(compiler, context, symbols);
            } finally {
                engine.getFunctionFactoryCache().getFactories().remove("serial_id");
            }
        });
    }

    @Test
    public void testJoinChainFailedBuildStopsABuildThatStillCollects() throws Exception {
        // y, the first build, fails once a worker that collects w, which overlaps it, holds its morsel until its build
        // stops: a serial execution reports y's error, and the failure stops w, which reads only part of its rows; a
        // second execution of the factory returns legacy's rows. A worker holds a row of y until a worker holds w
        // (WorkerHold), so y still collects then; the other rows of w that workers read wait for the stop as well, and
        // each step the consumer helps yields at its first batch (SteppedClock), so w reads few rows before it stops.
        final SteppedClock clock = new SteppedClock();
        final TestWorkerPool pool = new TestWorkerPool("batch-parallel", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        runParallel(pool, clock.configuration(configuration), (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 4)::INT j, x::TIMESTAMP ts FROM long_sequence(8)) TIMESTAMP(ts)", context);
            engine.execute("CREATE TABLE w AS (SELECT (x % 4)::INT j, x c, timestamp_sequence(0, 1_000_000L) ts FROM long_sequence(1_000_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE y AS (SELECT x % 401 c, x id, timestamp_sequence(0, 1_000_000L) ts FROM long_sequence(1_000_000))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            final AtomicLong wRows = new AtomicLong();
            final AtomicBoolean isFailing = new AtomicBoolean(true);
            final CountDownLatch wHeld = new CountDownLatch(1);
            final WorkerHold yHold = new WorkerHold(wHeld);
            final AtomicBoolean isWHeld = new AtomicBoolean();
            final AtomicBoolean isGuardFired = new AtomicBoolean();
            final CountDownLatch wStopped = new CountDownLatch(1);
            registerRowObserver(engine, "see_w", j -> {
                wRows.incrementAndGet();
                if (!isFailing.get()) {
                    return j;
                }
                if (TaskWait.current() != TaskWait.currentTaskSink()) {
                    // the consumer decides the failure of y, so it waits for a worker to hold w, never for the stop
                    awaitGuarded(wHeld, isGuardFired);
                    wHeld.countDown();
                    return j;
                }
                final boolean isFirst = isWHeld.compareAndSet(false, true);
                if (isFirst) {
                    wHeld.countDown();
                }
                // the driver's stop signal tells when the build of w stops it
                final FiberCancellationSignal stop = SuspensionScope.getSupplementalCancellationSignal();
                final long generation = SuspensionScope.getSupplementalCancellationSignalGeneration();
                if (stop != null && awaitCancelled(stop, generation) && isFirst) {
                    wStopped.countDown();
                }
                return j;
            });
            registerRowObserver(engine, "fail_y", id -> {
                if (isFailing.get() && yHold.hold()) {
                    throw CairoException.nonCritical().put("y failed");
                }
                return id;
            });
            final String sql = "SELECT t.id, w.c, y.id FROM (SELECT * FROM t WHERE id > 0) t JOIN (SELECT * FROM w WHERE see_w(j) >= 0) w ON t.j = w.j"
                    + " JOIN (SELECT * FROM y WHERE fail_y(id) > 0) y ON w.c = y.c";
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    clock.step(Thread.currentThread());
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        try {
                            cursor.hasNext();
                            Assert.fail("expected the failure of y");
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "y failed");
                        }
                        // the failure, not the close of the cursor, stops the driver of w
                        Assert.assertTrue("the build of w did not stop its driver", wStopped.await(10, TimeUnit.SECONDS));
                    } finally {
                        clock.step(null);
                    }
                    Assert.assertTrue("no worker held y", yHold.isHeld());
                    Assert.assertFalse("a hold timed out", isGuardFired.get() || yHold.isGuardFired());
                    Assert.assertTrue("w read " + wRows.get() + " rows", wRows.get() < 1_000_000);
                    isFailing.set(false);
                    context.setQueryEngine(QueryEngine.LEGACY);
                    final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                    context.setQueryEngine(QueryEngine.BATCH);
                    final StringSink actual = new StringSink();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(cursor, factory.getMetadata(), actual);
                    }
                    TestUtils.assertEquals(sortedRows(expected), sortedRows(actual));
                }
            } finally {
                context.setQueryEngine(previousEngine);
                engine.getFunctionFactoryCache().getFactories().remove("see_w");
                engine.getFunctionFactoryCache().getFactories().remove("fail_y");
            }
        });
    }

    @Test
    public void testJoinChainFansOutAgainAfterASerialStep() throws Exception {
        // document 22, section 4: after a step that runs on one driver, here a LEFT step whose ON residual has no
        // parallel support, a block join, a time-frame lookup and an UNNEST fan its rows out to four drivers again,
        // through a fan-out of their own that no hash step owns. The rows come in legacy's order.
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, (x % 4)::INT j, ARRAY[x::DOUBLE, -x::DOUBLE] a,"
                    + " timestamp_sequence('2024-01-01', 20_000_000L) ts FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT (x % 5)::INT k, (x * 10)::INT v FROM long_sequence(10))", context);
            engine.execute("CREATE TABLE v AS (SELECT x::INT x FROM long_sequence(6))", context);
            engine.execute("CREATE TABLE r AS (SELECT (x % 7)::INT k, x w, timestamp_sequence('2024-01-01', 33_000_000L) ts FROM long_sequence(900))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            registerRowObserver(engine, "serial_id", false, v -> v);
            final String serial = "FROM t LEFT JOIN u ON t.k = u.k AND serial_id(u.v + t.id) > 0";
            // {chain, the operation in four drivers after the serial step}
            final String[][] chains = {
                    {"SELECT t.id, u.v, v.x " + serial + " CROSS JOIN v", "Cross Join"},
                    {"SELECT t.id, u.v, v.x " + serial + " JOIN v ON v.x > t.j", "Cross Join"},
                    {"SELECT t.id, u.v, r.w " + serial + " ASOF JOIN r ON (k)", "Asof Join Frame Lookup"},
                    {"SELECT t.id, u.v, e.x, e.n " + serial + ", UNNEST(t.a) WITH ORDINALITY e(x, n)", "Unnest"}
            };
            context.changePageFrameSizes(128, 128);
            try {
                for (String[] chain : chains) {
                    final String plan = explainBatch(compiler, context, chain[0]);
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Hash Left Join", 1));
                    Assert.assertEquals(plan, 1, countPlanLines(plan, chain[1], 4));
                    TestUtils.assertContains(plan, "restores input order");
                    assertParallelMatchesLegacy(compiler, context, chain[0]);
                    assertParallelMatchesLegacy(compiler, context, chain[0] + " LIMIT 6");
                    assertParallelMatchesLegacy(compiler, context, chain[0] + " LIMIT -6");
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
                engine.getFunctionFactoryCache().getFactories().remove("serial_id");
            }
        });
    }

    @Test
    public void testJoinChainFullStepsKeepTheirSegment() throws Exception {
        // document 22, section 4: a FULL block join, and a RIGHT or FULL hash step, do not end their segment: the steps
        // after them run in the same drivers, and the rows nothing matched, which drivers of their own emit once every
        // row before them passed the step, run through the same later steps, filters, UNNEST and projections. A block
        // join's copied rows nothing matched follow in the copy's order, as legacy's nested loop emits them, so the rows
        // equal legacy's in order; a hash step emits them in an order of its build's own, so those compare as a
        // multiset. t holds ids 1..2,000, u two rows per key but key 0, w a window of three ids per row, with duplicate
        // windows and windows that hold no id; t and w hold SYMBOL columns
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, ('k' || (x % 4))::SYMBOL s,"
                    + " timestamp_sequence('2024-01-01', 20_000_000L) ts FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT (1 + x % 5)::INT k, (x * 10)::INT v FROM long_sequence(10))", context);
            engine.execute("CREATE TABLE w AS (SELECT (x / 2 * 7 - 300)::INT lo, x c, ('w' || (x % 3))::SYMBOL ws,"
                    + " timestamp_sequence('2024-01-01', 1_000_000L) ts FROM long_sequence(700)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE y AS (SELECT x % 50 c, x e, (x % 7)::INT k FROM long_sequence(100))", context);
            final AtomicLong failingC = new AtomicLong(-1);
            registerRowObserver(engine, "fail_w", c -> {
                if (c == failingC.get()) {
                    throw CairoException.nonCritical().put("w fails at ").put(c);
                }
                return c;
            });
            context.changePageFrameSizes(128, 128);
            try {
                final String window = "t.id >= w.lo AND t.id < w.lo + 3";
                final String chain = "FROM t JOIN u ON t.k = u.k FULL JOIN w ON " + window + " JOIN y ON w.c = y.c";
                // {chain, operations, the lines of each that run in four drivers}
                final Object[][] ordered = {
                        {"SELECT t.id, t.s, u.v, w.c, w.ws, y.e " + chain, new String[]{"Nested Loop Full Join", "Hash Join"}, new int[]{1, 2}},
                        {"SELECT t.id, w.c, y.e FROM t FULL JOIN w ON " + window + " LEFT JOIN y ON w.c = y.c WHERE y.e IS NULL OR y.e % 3 = 0",
                                new String[]{"Nested Loop Full Join", "Hash Left Join", "Filter"}, new int[]{1, 1, 1}},
                        {"SELECT t.id, w.c, y.e, u.v FROM t FULL JOIN w ON " + window + " LEFT JOIN y ON w.c = y.c FULL JOIN u ON u.v < y.e",
                                new String[]{"Nested Loop Full Join", "Hash Left Join"}, new int[]{2, 1}},
                        {"SELECT t.id, w.c FROM t FULL JOIN w ON " + window + " WHERE t.id IS NULL OR w.c % 5 <> 0",
                                new String[]{"Nested Loop Full Join", "Filter"}, new int[]{1, 1}},
                        {"SELECT t.id, w.c, e.x FROM t FULL JOIN w ON " + window + ", UNNEST(ARRAY[w.c::DOUBLE, -w.c::DOUBLE]) e(x)",
                                new String[]{"Nested Loop Full Join", "Unnest"}, new int[]{1, 1}},
                        {"SELECT concat(t.s, '-', w.c::VARCHAR) v, w.ws FROM t FULL JOIN w ON " + window,
                                new String[]{"Nested Loop Full Join", "Projection"}, new int[]{1, 1}}
                };
                for (Object[] query : ordered) {
                    final String sql = (String) query[0];
                    final String plan = explainBatch(compiler, context, sql);
                    final String[] operations = (String[]) query[1];
                    for (int i = 0; i < operations.length; i++) {
                        Assert.assertEquals(plan, ((int[]) query[2])[i], countPlanLines(plan, operations[i], 4));
                    }
                    // the gather of the result, under the projection or above the projection the drivers run
                    Assert.assertEquals(plan, 1, plan.lines().filter(line -> line.contains("Ordered Gather") && line.endsWith(" 1 |")).count());
                    assertParallelMatchesLegacy(compiler, context, sql);
                    assertParallelMatchesLegacy(compiler, context, sql + " LIMIT 11");
                    assertParallelMatchesLegacy(compiler, context, sql + " LIMIT -11");
                }
                // the scan's drivers count no rows that the drivers of the unmatched rows run as well
                assertParallelMatchesLegacy(compiler, context, "SELECT count(*) " + chain);
                final String[] hashed = {
                        "SELECT t.id, u.v, y.e FROM t FULL JOIN u ON t.k = u.k JOIN y ON u.k = y.k",
                        "SELECT t.id, u.v, y.e FROM t RIGHT JOIN u ON t.k = u.k LEFT JOIN y ON u.k = y.k AND y.e > 50"
                };
                for (String sql : hashed) {
                    final String plan = explainBatch(compiler, context, sql);
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Ordered Gather", 1));
                    TestUtils.assertEquals(sql, sortedRows(printRows(compiler, context, sql, QueryEngine.LEGACY)),
                            sortedRows(printRows(compiler, context, sql, QueryEngine.BATCH)));
                    final String totals = "SELECT count(*) n, sum(t.id) ids, sum(y.e) es " + sql.substring(sql.indexOf("FROM"));
                    assertParallelMatchesLegacy(compiler, context, totals);
                }
                // no row drives the FULL step, whose build fails at a row of its input, the first one or a later one
                final String full = "SELECT t.id, w.c2 FROM (t WHERE id < 0) t FULL JOIN (SELECT lo, c * 2 c2 FROM w WHERE ";
                for (long c : new long[]{1, 500}) {
                    failingC.set(c);
                    TestUtils.assertEquals("id\tc2\nerror: w fails at " + c + "\n",
                            printRows(compiler, context, full + "fail_w(c) > 0) w ON " + window, QueryEngine.BATCH));
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
                engine.getFunctionFactoryCache().getFactories().remove("fail_w");
            }
        });
    }

    @Test
    public void testJoinChainKeepsEveryStepOnOneDriverWhenDemandBoundsAWaitingFilter() throws Exception {
        // A filter of the join's first input that waits for WAL, under plans that pass the consumer's demand on, keeps
        // every step on one driver, a hash probe, an UNNEST and a block join alike, so that each serial step passes the
        // demand to the filter and it evaluates the rows legacy evaluates; under an aggregate, which reads every row,
        // the steps run in drivers, and so does a block join that a filter without a wait over an interval scan drives
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            // each row of w joins ten of s's, which the join builds
            execute("CREATE TABLE s AS (SELECT x v, x % 3 k FROM long_sequence(30))");
            final TestWorkerPool pool = new TestWorkerPool("demand-bound-joins", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 4)
            ) {
                final String filter = "((v > 0 AND test_latched_counter()) OR wait_wal_table('waiting'))";
                final String filteredW = "(w WHERE " + filter + ")";
                final String note = "runs on one driver as it passes its consumer's demand to a filter that waits for WAL";
                // {query, the operations on one driver}
                final String[][] bound = {
                        {"SELECT a.v, b.v FROM " + filteredW + " a JOIN s b ON a.k = b.k LIMIT 25", "Hash Join"},
                        {"SELECT a.v, e.x FROM " + filteredW + " a, UNNEST(ARRAY[a.v::DOUBLE, -a.v::DOUBLE]) e(x) LIMIT 10", "Unnest"},
                        {"SELECT a.v, c.v, b.v FROM " + filteredW + " a CROSS JOIN (u WHERE v < 3) b LEFT JOIN u c ON a.k = c.k LIMIT 2_100",
                                "Hash Left Join,Cross Join"}
                };
                for (String[] query : bound) {
                    final String plan = explainBatch(compiler, context, query[0]);
                    for (String operation : query[1].split(",")) {
                        Assert.assertEquals(plan, 1, countPlanLines(plan, operation, 1));
                    }
                    TestUtils.assertContains(plan, note);
                    assertEvaluatesLikeLegacy(compiler, context, query[0]);
                }
                // an INNER step that builds the filtered input reads all of it whatever its consumer demands, and the drivers
                // of the other input run the steps
                final String built = "SELECT a.v, c.v, b.v FROM " + filteredW + " a CROSS JOIN (u WHERE v < 3) b JOIN u c ON a.k = c.k LIMIT 2_100";
                final String builtPlan = explainBatch(compiler, context, built);
                Assert.assertEquals(builtPlan, 1, countPlanLines(builtPlan, "Hash Join", 4));
                Assert.assertEquals(builtPlan, 1, countPlanLines(builtPlan, "Cross Join", 4));
                assertEvaluatesLikeLegacy(compiler, context, built);
                final String aggregate = "SELECT count() FROM " + filteredW + " a CROSS JOIN (u WHERE v < 3) b";
                Assert.assertEquals(1, countPlanLines(explainBatch(compiler, context, aggregate), "Cross Join", 4));
                assertEvaluatesLikeLegacy(compiler, context, aggregate);
                final String interval = "SELECT a.v, b.v FROM w a CROSS JOIN (u WHERE v < 3) b WHERE a.ts IN '1970-01-01' AND a.v % 7 = 0 LIMIT 10";
                final String plan = explainBatch(compiler, context, interval);
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Cross Join", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Interval Scan", 4));
                assertParallelMatchesLegacy(compiler, context, interval);
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testJoinChainKeepsThePrefixDegreeWhenTheLastStepChanges() throws Exception {
        // document 22, section 5, mixed chains: whether the last step is an equality, a LEFT one, a composite equality
        // or a bounded non-equality, the two probes before it run in the four drivers of t's scan, and so does the
        // last step, with one gather for the whole chain; the rows, the duplicates of u and either end of the result
        // equal legacy's
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, (x % 4)::INT j, timestamp_sequence('2024-01-01', 60_000_000L) ts"
                    + " FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT (x % 5)::INT k, (x * 10)::INT v FROM long_sequence(10))", context);
            engine.execute("CREATE TABLE w AS (SELECT x::INT j, (x * 100)::INT c FROM long_sequence(3))", context);
            engine.execute("CREATE TABLE y AS (SELECT (x % 4 * 100)::INT c, (x % 4)::INT j, x e FROM long_sequence(40))", context);
            final String prefix = "SELECT t.id, u.v, w.c, y.e FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j ";
            final String[][] lastSteps = {
                    {"JOIN y ON w.c = y.c", "Hash Join"},
                    {"LEFT JOIN y ON w.c = y.c", "Hash Left Join"},
                    {"JOIN y ON w.c = y.c AND t.j = y.j", "Hash Join"},
                    {"JOIN y ON y.c > w.c AND y.c <= w.c + 100", "Cross Join"}
            };
            context.changePageFrameSizes(256, 256);
            try {
                for (String[] last : lastSteps) {
                    final String sql = prefix + last[0];
                    final String plan = explainBatch(compiler, context, sql);
                    final boolean isHashJoin = last[1].equals("Hash Join");
                    Assert.assertEquals(plan, isHashJoin ? 3 : 2, countPlanLines(plan, "Hash Join", 4));
                    Assert.assertEquals(plan, isHashJoin ? 3 : 1, countPlanLines(plan, last[1], 4));
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Ordered Gather", 1));
                    assertParallelMatchesLegacy(compiler, context, sql);
                    assertParallelMatchesLegacy(compiler, context, sql + " LIMIT 7");
                    assertParallelMatchesLegacy(compiler, context, sql + " LIMIT -7");
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testJoinChainOrderFollowsThePlanAlgorithm() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x INT, s SYMBOL, i INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u (ts TIMESTAMP, x INT, s SYMBOL, y INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (1, 1, 'a', 1), (2, 2, 'a', 2), (3, NULL, 'a', 3), (4, 9, 'a', 4), (5, 1, 'a', 5)");
            execute("""
                    INSERT INTO u VALUES (1, 1, 'a', 10), (2, 1, 'a', 20), (3, 1, 'a', 30), (4, 2, 'a', 40), (5, 2, 'a', 50),
                        (6, NULL, 'a', 60), (7, NULL, 'a', 70), (8, 8, 'a', 80)""");
            // {query, light: a key's build rows last inserted first, full-fat: in insertion order}; NULL keys match
            final String[][] cases = {
                    {
                            "SELECT a.i, b.y FROM t a LEFT JOIN u b ON a.x = b.x",
                            "1\t30\n1\t20\n1\t10\n2\t50\n2\t40\n3\t70\n3\t60\n4\tnull\n5\t30\n5\t20\n5\t10\n",
                            "1\t10\n1\t20\n1\t30\n2\t40\n2\t50\n3\t60\n3\t70\n4\tnull\n5\t10\n5\t20\n5\t30\n"
                    },
                    {
                            "SELECT a.i, b.y FROM t a LEFT JOIN u b ON a.x = b.x AND a.s = b.s AND a.i + b.y <> 21",
                            "1\t30\n1\t10\n2\t50\n2\t40\n3\t70\n3\t60\n4\tnull\n5\t30\n5\t20\n5\t10\n",
                            "1\t10\n1\t30\n2\t40\n2\t50\n3\t60\n3\t70\n4\tnull\n5\t10\n5\t20\n5\t30\n"
                    },
                    {
                            // the master's order, which the ORDER BY reads, fixes the slave as the input to hash
                            "SELECT a.i, b.y FROM t a JOIN u b ON a.x = b.x ORDER BY a.ts",
                            "1\t30\n1\t20\n1\t10\n2\t50\n2\t40\n3\t70\n3\t60\n5\t30\n5\t20\n5\t10\n",
                            "1\t10\n1\t20\n1\t30\n2\t40\n2\t50\n3\t60\n3\t70\n5\t10\n5\t20\n5\t30\n"
                    },
                    {
                            // the light join hashes the smaller master and probes with the slave
                            "SELECT a.i, b.y FROM t a JOIN u b ON a.x = b.x",
                            "5\t10\n1\t10\n5\t20\n1\t20\n5\t30\n1\t30\n2\t40\n2\t50\n3\t60\n3\t70\n",
                            "1\t10\n1\t20\n1\t30\n2\t40\n2\t50\n3\t60\n3\t70\n5\t10\n5\t20\n5\t30\n"
                    },
                    {
                            "SELECT a.i, b.y FROM t a RIGHT JOIN u b ON a.x = b.x",
                            "1\t30\n1\t20\n1\t10\n2\t50\n2\t40\n3\t70\n3\t60\n5\t30\n5\t20\n5\t10\nnull\t80\n",
                            "1\t10\n1\t20\n1\t30\n2\t40\n2\t50\n3\t60\n3\t70\n5\t10\n5\t20\n5\t30\nnull\t80\n"
                    },
                    {
                            // the light join hashes the master, which reports fewer rows when the join opens
                            "SELECT a.i, b.y FROM t a FULL JOIN u b ON a.x = b.x",
                            "5\t10\n1\t10\n5\t20\n1\t20\n5\t30\n1\t30\n2\t40\n2\t50\n3\t60\n3\t70\nnull\t80\n4\tnull\n",
                            "1\t10\n1\t20\n1\t30\n2\t40\n2\t50\n3\t60\n3\t70\n4\tnull\n5\t10\n5\t20\n5\t30\nnull\t80\n"
                    },
                    {
                            "SELECT a.i, b.y FROM t a LEFT JOIN u b ON a.x = b.x LIMIT 2",
                            "1\t30\n1\t20\n",
                            "1\t10\n1\t20\n"
                    },
                    {
                            "SELECT a.i, b.y FROM t a LEFT JOIN u b ON a.x = b.x LIMIT -2",
                            "5\t20\n5\t10\n",
                            "5\t20\n5\t30\n"
                    },
                    {
                            "SELECT a.i, b.y, row_number() OVER (PARTITION BY a.i) n FROM t a LEFT JOIN u b ON a.x = b.x",
                            "1\t30\t1\n1\t20\t2\n1\t10\t3\n2\t50\t1\n2\t40\t2\n3\t70\t1\n3\t60\t2\n4\tnull\t1\n5\t30\t1\n5\t20\t2\n5\t10\t3\n",
                            "1\t10\t1\n1\t20\t2\n1\t30\t3\n2\t40\t1\n2\t50\t2\n3\t60\t1\n3\t70\t2\n4\tnull\t1\n5\t10\t1\n5\t20\t2\n5\t30\t3\n"
                    }
            };
            for (String[] c : cases) {
                final String header = c[0].contains("row_number") ? "i\ty\tn\n" : "i\ty\n";
                assertJoinOrder(c[0], header + c[1], false);
                assertJoinOrder(c[0], header + c[2], true);
            }
            assertOuterJoinMatchesLegacy("SELECT a.i, b.y FROM t a RIGHT JOIN u b ON a.x = b.x AND a.i + b.y <> 21", 0);
            assertOuterJoinMatchesLegacy("SELECT a.i, b.y FROM t a FULL JOIN u b ON a.x = b.x AND a.s = b.s AND a.i + b.y <> 21", 1);
            assertBindingsMatchLegacy("SELECT a.i, b.y FROM t a LEFT JOIN u b ON a.x = b.x AND b.y <> $1", new long[][]{{20}, {50}, {0}});

            // one key's build rows span batches and page frames, and its matches span output batches
            execute("CREATE TABLE w AS (SELECT x::int y, 1 x, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                assertJoinOrder("SELECT a.i, b.y FROM t a LEFT JOIN w b ON a.x = b.x LIMIT 3", "i\ty\n1\t5000\n1\t4999\n1\t4998\n", false);
                assertJoinOrder("SELECT a.i, b.y FROM t a LEFT JOIN w b ON a.x = b.x LIMIT -3", "i\ty\n5\t3\n5\t2\n5\t1\n", false);
                assertJoinOrder("SELECT a.i, b.y FROM t a LEFT JOIN w b ON a.x = b.x LIMIT 3", "i\ty\n1\t1\n1\t2\n1\t3\n", true);
                assertJoinOrder("SELECT a.i, b.y FROM t a LEFT JOIN w b ON a.x = b.x LIMIT -3", "i\ty\n5\t4998\n5\t4999\n5\t5000\n", true);
                assertJoinMatchesLegacy("SELECT a.i, b.y FROM t a LEFT JOIN w b ON a.x = b.x");
                assertJoinMatchesLegacy("SELECT b.y, a.i FROM w b JOIN t a ON a.x = b.x");
                assertOuterJoinMatchesLegacy("SELECT b.y, a.i FROM t a FULL JOIN w b ON a.x = b.x", 0);
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testJoinChainOwnerStagesFollowTheDriversOfTheirStep() throws Exception {
        // A filter of a block join's or an UNNEST's rows without parallel support runs on the owner after the gather,
        // which ends the segment; an empty INNER build ends the probe before the block join copies its input, as
        // legacy reads no row of it; the drivers that emit the unmatched rows of a FULL last step run its filter, as
        // the probe drivers do, and the projection above the join runs after them, on the owner.
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, ARRAY[x::DOUBLE, -x::DOUBLE] a,"
                    + " timestamp_sequence('2024-01-01', 20_000_000L) ts FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT (x % 9)::INT k, (x * 10)::INT v FROM long_sequence(30))", context);
            engine.execute("CREATE TABLE v AS (SELECT x::INT x FROM long_sequence(6))", context);
            engine.execute("CREATE TABLE e (k INT, v INT)", context);
            final AtomicLong vRows = new AtomicLong();
            registerRowObserver(engine, "serial_id", false, v -> v);
            registerRowObserver(engine, "see_v", x -> {
                vRows.incrementAndGet();
                return x;
            });
            context.changePageFrameSizes(128, 128);
            try {
                final String[][] filtered = {
                        {"SELECT t.id, v.x FROM t CROSS JOIN v WHERE serial_id(t.id + v.x) % 7 = 0", "Cross Join"},
                        {"SELECT t.id, e.x FROM t, UNNEST(t.a) e(x) WHERE serial_id(t.id) % 3 = 0 OR e.x < 0", "Unnest"}
                };
                for (String[] sql : filtered) {
                    final String plan = explainBatch(compiler, context, sql[0]);
                    Assert.assertEquals(plan, 1, countPlanLines(plan, sql[1], 4));
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Filter", 1));
                    assertParallelMatchesLegacy(compiler, context, sql[0]);
                }
                final String empty = "SELECT t.id, e.v, v.x FROM t JOIN e ON t.k = e.k CROSS JOIN (SELECT * FROM v WHERE see_v(x) > 0) v";
                final String plan = explainBatch(compiler, context, empty);
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Cross Join", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Hash Join", 4));
                vRows.set(0);
                TestUtils.assertEquals("id\tv\tx\n", printRows(compiler, context, empty, QueryEngine.BATCH));
                Assert.assertEquals(0, vRows.get());
                final String full = "SELECT concat(t.id::VARCHAR, '-', u.v::VARCHAR) s, u.v FROM t FULL JOIN u ON t.k = u.k WHERE u.v IS NULL OR u.v % 20 = 0";
                final String fullPlan = explainBatch(compiler, context, full);
                Assert.assertEquals(fullPlan, 1, countPlanLines(fullPlan, "Hash Full Join", 4));
                Assert.assertEquals(fullPlan, 1, countPlanLines(fullPlan, "Filter", 4));
                // u's keys 6, 7 and 8 match no row of t and pass the filter only with v = 60, 70, 80 (or NULL)
                TestUtils.assertEquals(full, sortedRows(printRows(compiler, context, full, QueryEngine.LEGACY)),
                        sortedRows(printRows(compiler, context, full, QueryEngine.BATCH)));
            } finally {
                context.restoreToDefaultPageFrameSizes();
                engine.getFunctionFactoryCache().getFactories().remove("serial_id");
                engine.getFunctionFactoryCache().getFactories().remove("see_v");
            }
        });
    }

    @Test
    public void testJoinChainRightAndFullStepsSendUnmatchedRowsDownstreamOnce() throws Exception {
        // document 22, section 5, mixed chains: a RIGHT or FULL step keeps its segment, and the step after it, which
        // the four drivers run over the probe output and those of the unmatched build rows over them, joins every row once.
        // t holds k = x % 10 200 times each, u holds k 5..14 with v = k - 4 and j = v % 3, w holds j 0, 1, 2 and NULL:
        // 1,000 pairs and the 5 build rows of k 10..14 join w once each, with sum(u.v) = 200 * 15 + 40; the 1,000 rows
        // of t that FULL adds have a NULL j, which matches w's NULL key
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 10)::INT k, timestamp_sequence('2024-01-01', 30_000_000L) ts"
                    + " FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT (4 + x)::INT k, x::INT v, (x % 3)::INT j FROM long_sequence(10))", context);
            engine.execute("CREATE TABLE w AS (SELECT (x - 1)::INT j, x * 100 c FROM long_sequence(3) UNION ALL SELECT NULL::INT, 999L)", context);
            context.changePageFrameSizes(128, 128);
            try {
                // {join, kind of the outer step, its count, sum(u.v), rows of w's NULL key}
                final Object[][] chains = {
                        {"FROM t RIGHT JOIN u ON t.k = u.k JOIN w ON u.j = w.j", "Hash Right Join", "1005", "3040", "0"},
                        {"FROM t RIGHT JOIN u ON t.k = u.k LEFT JOIN w ON u.j = w.j", "Hash Right Join", "1005", "3040", "0"},
                        {"FROM t FULL JOIN u ON t.k = u.k JOIN w ON u.j = w.j", "Hash Full Join", "2005", "3040", "1000"},
                        {"FROM t FULL JOIN u ON t.k = u.k LEFT JOIN w ON u.j = w.j", "Hash Full Join", "2005", "3040", "1000"}
                };
                for (Object[] chain : chains) {
                    final String rows = "SELECT t.id, u.v, w.c " + chain[0];
                    final String plan = explainBatch(compiler, context, rows);
                    Assert.assertEquals(plan, 1, countPlanLines(plan, (String) chain[1], 4));
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Hash Join", 4) + countPlanLines(plan, "Hash Left Join", 4));
                    // the unmatched rows come in an order of the build's own, so the rows compare as a multiset
                    TestUtils.assertEquals(rows, sortedRows(printRows(compiler, context, rows, QueryEngine.LEGACY)),
                            sortedRows(printRows(compiler, context, rows, QueryEngine.BATCH)));
                    final String totals = "SELECT count(*) n, sum(u.v) v, count_distinct(t.id) ids, sum(CASE WHEN w.c = 999 THEN 1 ELSE 0 END) nulls " + chain[0];
                    TestUtils.assertEquals(totals, "n\tv\tids\tnulls\n" + chain[2] + "\t" + chain[3] + "\t" + (chain[1].equals("Hash Full Join") ? 2000 : 1000)
                            + "\t" + chain[4] + "\n", printRows(compiler, context, totals, QueryEngine.BATCH));
                    assertParallelMatchesLegacy(compiler, context, totals);
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testJoinChainRightBlockJoinDrivesByItsRightInputAtAnyStep() throws Exception {
        // document 22, section 4: a RIGHT block join drives by its right input whatever step it is: the rows of the
        // steps before it, which come as they are ready, are its copy, and the drivers of its right input's scan, or a
        // fan-out of a right input that runs on one driver, join each right row to the copied rows that match it, or to
        // the NULL row; the steps after it run in the same drivers. t holds ids 1..2,000, u two rows per key but key 0,
        // w a window of three ids per row, with duplicate windows and windows that hold no id
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, timestamp_sequence('2024-01-01', 20_000_000L) ts"
                    + " FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT (1 + x % 5)::INT k, (x * 10)::INT v FROM long_sequence(10))", context);
            engine.execute("CREATE TABLE w AS (SELECT (x / 2 * 7 - 300)::INT lo, x c, timestamp_sequence('2024-01-01', 1_000_000L) ts"
                    + " FROM long_sequence(700)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE y AS (SELECT x % 50 c, x e FROM long_sequence(100))", context);
            registerRowObserver(engine, "serial_id", false, v -> v);
            context.changePageFrameSizes(128, 128);
            try {
                final String window = "t.id >= w.lo AND t.id < w.lo + 3";
                // {chain, hash steps in four drivers, ordered gathers}
                final Object[][] chains = {
                        {"SELECT t.id, u.v, w.c FROM t JOIN u ON t.k = u.k RIGHT JOIN w ON " + window, 1, 1},
                        {"SELECT t.id, u.v, w.c, y.e FROM t JOIN u ON t.k = u.k RIGHT JOIN w ON " + window + " JOIN y ON w.c = y.c", 2, 1},
                        {"SELECT t.id, u.v, w.c FROM t LEFT JOIN u ON t.k = u.k AND serial_id(u.v + t.id) > 0 RIGHT JOIN w ON " + window, 0, 1},
                        {"SELECT t.id, w.c FROM t RIGHT JOIN (SELECT * FROM w WHERE serial_id(c) > 0) w ON " + window, 0, 2},
                        {"SELECT t.id, w.c, y.e FROM t RIGHT JOIN (SELECT * FROM w WHERE serial_id(c) > 0) w ON " + window + " LEFT JOIN y ON w.c = y.c", 1, 2},
                        // the drivers share the dictionary of a SYMBOL the right input computes
                        {"SELECT t.id, w.c, w.s FROM t RIGHT JOIN (SELECT lo, c, (c % 3)::STRING::SYMBOL s FROM w) w ON " + window, 0, 1}
                };
                for (Object[] chain : chains) {
                    final String sql = (String) chain[0];
                    final String plan = explainBatch(compiler, context, sql);
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Nested Loop Left Join", 4));
                    Assert.assertEquals(plan, (int) chain[1], countPlanLines(plan, "Hash Join", 4) + countPlanLines(plan, "Hash Left Join", 4));
                    Assert.assertEquals(plan, (int) chain[2], countPlanLines(plan, "Ordered Gather", 1));
                    assertParallelMatchesLegacy(compiler, context, sql);
                    assertParallelMatchesLegacy(compiler, context, sql + " LIMIT 11");
                    assertParallelMatchesLegacy(compiler, context, sql + " LIMIT -11");
                }
                // a filter that waits for WAL runs on one driver, whose rows four drivers build for the step before the RIGHT
                // step, and the drivers of both steps do without it
                final String waiting = "SELECT t.id, u.v, w.c FROM t JOIN (SELECT * FROM u WHERE v > 0 OR wait_wal_table('w')) u"
                        + " ON t.k = u.k RIGHT JOIN w ON " + window;
                final String plan = explainBatch(compiler, context, waiting);
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Nested Loop Left Join", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Hash Join", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Hash Build", 4));
                Assert.assertEquals(plan, 1, countPlanLines(plan, "Filter", 1));
                assertParallelMatchesLegacy(compiler, context, waiting);
            } finally {
                context.restoreToDefaultPageFrameSizes();
                engine.getFunctionFactoryCache().getFactories().remove("serial_id");
            }
        });
    }

    @Test
    public void testJoinChainTimeBasedStepsAndUnnestFeedAndFollowOtherSteps() throws Exception {
        // document 22, section 5, mixed chains: an ASOF or LT lookup by time frame and an UNNEST run in the drivers of
        // t's scan whether they produce the rows of a later hash step or read the rows of an earlier one, so every
        // step of each chain runs in four drivers behind one gather; the rows come in legacy's order, with the equal
        // timestamps of r, the duplicate keys of u and the elements of each array in their order
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, (x % 4)::INT j, ARRAY[x::DOUBLE, -x::DOUBLE, (x % 3)::DOUBLE] a,"
                    + " timestamp_sequence('2024-01-01', 20_000_000L) ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT (x % 5)::INT k, (x * 10)::INT v FROM long_sequence(10))", context);
            engine.execute("CREATE TABLE w AS (SELECT x::INT j, (x * 100)::INT c FROM long_sequence(3))", context);
            // pairs of rows of one timestamp and key, which ASOF resolves to the later one
            engine.execute("CREATE TABLE r AS (SELECT (x % 7)::INT k, x v, timestamp_sequence('2024-01-01', 33_000_000L) ts FROM long_sequence(1_200)"
                    + " UNION ALL SELECT (x % 7)::INT k, -x v, timestamp_sequence('2024-01-01', 33_000_000L) ts FROM long_sequence(1_200))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            // {chain, operations each in four drivers}
            final Object[][] chains = {
                    {"SELECT t.id, r.v, w.c FROM t ASOF JOIN r ON (k) JOIN w ON t.j = w.j", new String[]{"Asof Join Frame Lookup", "Hash Join"}},
                    {"SELECT t.id, u.v, r.v FROM t JOIN u ON t.k = u.k ASOF JOIN r ON (k)", new String[]{"Hash Join", "Asof Join Frame Lookup"}},
                    {"SELECT t.id, u.v, r.v FROM t JOIN u ON t.k = u.k LT JOIN r ON (k) TOLERANCE 40s", new String[]{"Hash Join", "Lt Join Frame Lookup"}},
                    {"SELECT t.id, u.v, r.v FROM t JOIN u ON t.k = u.k ASOF JOIN r", new String[]{"Hash Join", "Asof Join Frame Lookup"}},
                    {"SELECT t.id, e.x, w.c FROM t, UNNEST(t.a) e(x) JOIN w ON t.j = w.j", new String[]{"Unnest", "Hash Join"}},
                    {"SELECT t.id, u.v, e.x FROM t JOIN u ON t.k = u.k, UNNEST(t.a) e(x)", new String[]{"Hash Join", "Unnest"}},
                    {"SELECT t.id, r.v, e.x FROM t ASOF JOIN r ON (k), UNNEST(t.a) e(x)", new String[]{"Asof Join Frame Lookup", "Unnest"}}
            };
            context.changePageFrameSizes(128, 128);
            try {
                for (Object[] chain : chains) {
                    final String sql = (String) chain[0];
                    final String plan = explainBatch(compiler, context, sql);
                    for (String operation : (String[]) chain[1]) {
                        Assert.assertEquals(plan, 1, countPlanLines(plan, operation, 4));
                    }
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Ordered Gather", 1));
                    assertParallelMatchesLegacy(compiler, context, sql);
                    assertParallelMatchesLegacy(compiler, context, sql + " LIMIT 9");
                    assertParallelMatchesLegacy(compiler, context, sql + " LIMIT -9");
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testJoinChainTimeStepsRunBetweenParallelSteps() throws Exception {
        // an ASOF or LT step over a build of a derived right input runs in the drivers of the hash steps around it, those
        // of t's scan, as a SPLICE of two tables does with the filters of its inputs; the rows come in legacy's order, with the duplicate keys of u and the equal timestamps of s
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, (x % 4)::INT j, timestamp_sequence('2024-01-01', 30_000_000L) ts"
                    + " FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT (x % 5)::INT k, (x * 10)::INT v FROM long_sequence(10))", context);
            engine.execute("CREATE TABLE w AS (SELECT x::INT j, (x * 100)::INT c FROM long_sequence(3))", context);
            // two rows of each timestamp, of different keys
            engine.execute("CREATE TABLE s AS (SELECT (x % 4)::INT j, x v, timestamp_sequence('2024-01-01', 45_000_000L) ts FROM long_sequence(600)"
                    + " UNION ALL SELECT ((x + 1) % 4)::INT j, -x v, timestamp_sequence('2024-01-01', 45_000_000L) ts FROM long_sequence(600))"
                    + " TIMESTAMP(ts) PARTITION BY HOUR", context);
            // {chain, the time series step, its drivers, the hash step after it}
            final String[][] chains = {
                    {"SELECT t.id, s.v, w.c, u.v FROM (t WHERE id % 3 <> 0) t SPLICE JOIN (s WHERE v % 2 = 0) s JOIN w ON t.j = w.j JOIN u ON t.k = u.k",
                            "Splice Join", "4", "Hash Join"},
                    {"SELECT t.id, u.v, s.v, w.c FROM t JOIN u ON t.k = u.k ASOF JOIN ((SELECT * FROM (s UNION ALL s) ORDER BY ts) TIMESTAMP(ts)) s"
                            + " ON (j) JOIN w ON t.j = w.j", "Asof Join", "4", "Hash Join"},
                    {"SELECT t.id, u.v, s.v, w.c FROM t JOIN u ON t.k = u.k LT JOIN ((SELECT * FROM (s UNION ALL s) ORDER BY ts) TIMESTAMP(ts)) s"
                            + " ON (j) TOLERANCE 1m LEFT JOIN w ON s.j = w.j", "Lt Join", "4", "Hash Left Join"}
            };
            context.changePageFrameSizes(128, 128);
            try {
                for (String[] chain : chains) {
                    final String sql = chain[0];
                    final String plan = explainBatch(compiler, context, sql);
                    Assert.assertEquals(plan, 1, countPlanLines(plan, chain[1], Integer.parseInt(chain[2])));
                    Assert.assertEquals(plan, chain[3].equals("Hash Join") ? 2 : 1, countPlanLines(plan, "Hash Join", 4));
                    Assert.assertEquals(plan, 1, countPlanLines(plan, chain[3], 4) - (chain[3].equals("Hash Join") ? 1 : 0));
                    assertParallelMatchesLegacy(compiler, context, sql);
                    assertParallelMatchesLegacy(compiler, context, sql + " LIMIT 11");
                    assertParallelMatchesLegacy(compiler, context, sql + " LIMIT -11");
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testJoinColumnAddedAfterDataAndParquet() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int id, (x % 4)::int k, timestamp_sequence('2024-01-01', 21_600_000_000) ts FROM long_sequence(12)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x::int k, timestamp_sequence('2024-01-01', 43_200_000_000) ts FROM long_sequence(6)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("ALTER TABLE t ADD COLUMN s SYMBOL");
            execute("ALTER TABLE t ADD COLUMN v VARCHAR");
            execute("ALTER TABLE u ADD COLUMN s SYMBOL");
            execute("ALTER TABLE u ADD COLUMN d DOUBLE");
            execute("INSERT INTO t VALUES (13, 1, '2024-01-04T01:00:00', 'x', 'v13'), (14, 2, '2024-01-04T02:00:00', NULL, 'v14'), (15, 3, '2024-01-04T03:00:00', 'y', NULL)");
            execute("INSERT INTO u VALUES (7, '2024-01-04T01:00:00', 'y', 1.5), (8, '2024-01-04T02:00:00', 'x', NULL)");
            final String[] perProbeRow = {
                    "SELECT t.id, u.k, u.d, t.v FROM t JOIN u ON t.k = u.k",
                    "SELECT t.id, u.k, u.d, t.v FROM t LEFT JOIN u ON t.s = u.s",
                    "SELECT t.id, u.k, u.d FROM t LEFT JOIN u ON t.k = u.k AND u.d > 1"
            };
            final String[] unordered = {
                    "SELECT t.id, u.k, u.d, t.v FROM t RIGHT JOIN u ON t.s = u.s",
                    "SELECT t.id, u.k, u.d, t.v FROM t FULL JOIN u ON t.s = u.s AND t.v IS NOT NULL"
            };
            for (String sql : perProbeRow) {
                assertJoinMatchesLegacy(sql);
            }
            for (String sql : unordered) {
                assertBatchMatchesLegacyUnordered(sql);
            }
            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02'");
            execute("ALTER TABLE u CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02', '2024-01-03'");
            assertParquetPartitions("t", 2);
            assertParquetPartitions("u", 3);
            for (String sql : perProbeRow) {
                assertJoinMatchesLegacy(sql);
            }
            for (String sql : unordered) {
                assertBatchMatchesLegacyUnordered(sql);
            }
            // NULL keys match each other: 13 rows of t times 6 rows of u
            assertBatch("SELECT count() FROM t JOIN u ON t.s = u.s", "count\n80\n", null);
            assertBatch("SELECT t.id, u.k, u.s FROM t JOIN u ON t.s = u.s WHERE u.s IS NOT NULL ORDER BY t.id", "id\tk\ts\n13\t8\tx\n15\t7\ty\n", null);
        });
    }

    @Test
    public void testJoinCountsOnlyTimesThatEqualAMicrosecond() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE us AS (SELECT (x - 1)::TIMESTAMP ts FROM long_sequence(20))");
            execute("CREATE TABLE ns AS (SELECT ((x - 1) * 500)::TIMESTAMP_NS ts FROM long_sequence(50))");
            final String count = "SELECT count(*) FROM ns {j} us ON ns.ts = us.ts";
            // the times from 0 to 19 microseconds, of which every other one lies between two
            assertBatch(count.replace("{j}", "JOIN"), "count\n20\n", null);
            assertBatch(count.replace("{j}", "LEFT JOIN"), "count\n50\n", null);
            execute("INSERT INTO us VALUES (NULL)");
            assertBatch(count.replace("{j}", "JOIN"), "count\n20\n", null);
            execute("INSERT INTO ns VALUES (NULL)");
            assertBatch(count.replace("{j}", "JOIN"), "count\n21\n", null);
            assertBatch("SELECT count(*) FROM us JOIN ns ON ns.ts = us.ts", "count\n21\n", null);
        });
    }

    @Test
    public void testJoinCrossAndNestedLoopJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int id, (x % 3)::int a, timestamp_sequence('2024-01-01', 3_600_000_000) ts FROM long_sequence(40)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT (x * 10)::int v, (x % 5)::int b FROM long_sequence(70))");
            execute("CREATE TABLE e (v INT, b INT)");
            // master order, and the slave rows of each master row in slave order
            assertJoinMatchesLegacy("SELECT t.id, u.v FROM t CROSS JOIN u");
            assertJoinMatchesLegacy("SELECT t.id, u.v, t.ts FROM t CROSS JOIN u");
            assertJoinMatchesLegacy("SELECT t.id, u.v FROM t CROSS JOIN u WHERE t.a + u.b > 4");
            assertJoinMatchesLegacy("SELECT t.id, u.v FROM t JOIN u ON t.id > u.v / 20");
            assertJoinMatchesLegacy("SELECT t.id, u.v FROM t LEFT JOIN u ON t.id * 10 = u.v + 300");
            assertJoinMatchesLegacy("SELECT t.id, u.v FROM t LEFT JOIN u ON t.id > u.v / 10");
            // the slave rows in slave order, and the master rows of each slave row in master order
            assertJoinMatchesLegacy("SELECT t.id, u.v FROM t RIGHT JOIN u ON t.id > u.v / 10");
            assertJoinMatchesLegacy("SELECT t.id, u.v FROM t RIGHT JOIN u ON t.id * 10 = u.v + 300");
            // unmatched slave rows follow in slave order
            assertJoinMatchesLegacy("SELECT t.id, u.v FROM t FULL JOIN u ON t.id * 10 = u.v + 300");
            assertJoinMatchesLegacy("SELECT t.id, u.v FROM t FULL JOIN u ON t.id > u.v / 10");
            assertJoinMatchesLegacy("SELECT t.id, e.v FROM t CROSS JOIN e");
            assertJoinMatchesLegacy("SELECT t.id, e.v FROM t LEFT JOIN e ON t.id < e.v");
            assertJoinMatchesLegacy("SELECT t.id, e.v FROM t RIGHT JOIN e ON t.id < e.v");
            assertJoinMatchesLegacy("SELECT t.id, e.v FROM t FULL JOIN e ON t.id < e.v");
            assertJoinMatchesLegacy("SELECT t.id, e.v FROM e FULL JOIN t ON t.id < e.v");
            assertJoinMatchesLegacy("SELECT e.v, t.id FROM e CROSS JOIN t");
            assertBatch("SELECT count() FROM t CROSS JOIN u", "count\n2800\n", null);
        });
    }

    @Test
    public void testJoinEmptyAndSingleRowInputs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u (v INT, k INT)");
            final String[] kinds = {"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"};
            for (String kind : kinds) {
                assertBatch("SELECT t.id, u.v FROM t " + kind + " u ON t.k = u.k", "id\tv\n", null);
            }
            execute("INSERT INTO t VALUES (1, 7, '2024-01-01')");
            assertBatch("SELECT t.id, u.v FROM t JOIN u ON t.k = u.k", "id\tv\n", null);
            assertBatch("SELECT t.id, u.v FROM t LEFT JOIN u ON t.k = u.k", "id\tv\n1\tnull\n", null);
            assertBatch("SELECT t.id, u.v FROM t RIGHT JOIN u ON t.k = u.k", "id\tv\n", null);
            assertBatch("SELECT t.id, u.v FROM t FULL JOIN u ON t.k = u.k", "id\tv\n1\tnull\n", null);
            assertBatch("SELECT t.id, u.v FROM u RIGHT JOIN t ON t.k = u.k", "id\tv\n1\tnull\n", null);
            execute("INSERT INTO u VALUES (5, 8)");
            assertBatch("SELECT t.id, u.v FROM t JOIN u ON t.k = u.k", "id\tv\n", null);
            assertBatch("SELECT t.id, u.v FROM t LEFT JOIN u ON t.k = u.k", "id\tv\n1\tnull\n", null);
            assertBatch("SELECT t.id, u.v FROM t RIGHT JOIN u ON t.k = u.k", "id\tv\nnull\t5\n", null);
            assertBatchUnordered("SELECT t.id, u.v FROM t FULL JOIN u ON t.k = u.k", "id\tv\n1\tnull\nnull\t5\n");
            execute("INSERT INTO u VALUES (6, 7)");
            assertBatch("SELECT t.id, u.v, t.ts FROM t JOIN u ON t.k = u.k", "id\tv\tts\n1\t6\t2024-01-01T00:00:00.000000Z\n", null);
            assertBatch("SELECT t.id, u.v, t.ts FROM t LEFT JOIN u ON t.k = u.k", "id\tv\tts\n1\t6\t2024-01-01T00:00:00.000000Z\n", "ts");
            assertBatch("SELECT t.id, u.v FROM t LEFT JOIN u ON t.k = u.k", "id\tv\n1\t6\n", null);
            assertBatchUnordered("SELECT t.id, u.v FROM t RIGHT JOIN u ON t.k = u.k", "id\tv\nnull\t5\n1\t6\n");
            assertBatchUnordered("SELECT t.id, u.v FROM t FULL JOIN u ON t.k = u.k", "id\tv\nnull\t5\n1\t6\n");
            assertBatch("SELECT t.id, u.v FROM t LEFT JOIN u ON t.k = u.k AND u.v > 6", "id\tv\n1\tnull\n", null);
        });
    }

    @Test
    public void testJoinExplain() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, k INT, j INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u (v INT, k INT, j INT)");
            execute("CREATE TABLE w (c INT, j INT)");
            assertExplain("SELECT t.id, u.v FROM t JOIN u ON t.k = u.k AND t.j = u.j", """
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |  0 | Projection       |       |       1 |
                    |* 1 | └─Hash Join      |       |       1 |
                    |  2 |   ├─Table Scan   | t     |       1 |
                    |  3 |   └─Hash Build   |       |       1 |
                    |  4 |     └─Table Scan | u     |       1 |
                    -------------------------------------------
                    
                      0 - columns: [t.id, u.v]
                      1 - condition: t.k = u.k AND t.j = u.j
                    """);
            assertExplain("SELECT t.id, u.v FROM t LEFT JOIN u ON t.k = u.k AND u.v > 3 WHERE t.id > 1", """
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |  0 | Projection       |       |       1 |
                    |* 1 | └─Hash Left Join |       |       1 |
                    |* 2 |   ├─Table Scan   | t     |       1 |
                    |  3 |   └─Hash Build   |       |       1 |
                    |* 4 |     └─Table Scan | u     |       1 |
                    -------------------------------------------
                    
                      0 - columns: [t.id, u.v]
                      1 - condition: t.k = u.k
                      2 - filter: t.id > 1
                          read after filter: k
                      4 - filter: u.v > 3
                          read after filter: k
                    """);
            assertExplain("SELECT t.id, u.v FROM t CROSS JOIN u WHERE t.id + u.v > 5", """
                    ---------------------------------------------
                    | Id | Operation          | Table | Workers |
                    ---------------------------------------------
                    |  0 | Projection         |       |       1 |
                    |* 1 | └─Filter           |       |       1 |
                    |  2 |   └─Cross Join     |       |       1 |
                    |  3 |     ├─Table Scan   | t     |       1 |
                    |  4 |     └─Build        |       |       1 |
                    |  5 |       └─Table Scan | u     |       1 |
                    ---------------------------------------------
                    
                      0 - columns: [t.id, u.v]
                      1 - filter: t.id + u.v > 5
                    """);
            assertExplain("SELECT t.id, u.v, w.c FROM t FULL JOIN u ON t.k = u.k AND t.id < u.v RIGHT JOIN w ON t.j = w.j", """
                    ---------------------------------------------
                    | Id | Operation          | Table | Workers |
                    ---------------------------------------------
                    |  0 | Projection         |       |       1 |
                    |* 1 | └─Hash Right Join  |       |       1 |
                    |* 2 |   ├─Hash Full Join |       |       1 |
                    |  3 |   │ ├─Table Scan   | t     |       1 |
                    |  4 |   │ └─Table Scan   | u     |       1 |
                    |  5 |   └─Hash Build     |       |       1 |
                    |  6 |     └─Table Scan   | w     |       1 |
                    ---------------------------------------------
                    
                      0 - columns: [t.id, u.v, w.c]
                      1 - condition: t.j = w.j
                      2 - condition: t.k = u.k
                          filter: t.id < u.v
                    
                    Note
                      - operation 2 builds the input that reports fewer rows when it executes and probes the other
                    """);
            assertExplain("SELECT t.id, u.v FROM t RIGHT JOIN u ON t.id > u.v", """
                    --------------------------------------------------
                    | Id | Operation               | Table | Workers |
                    --------------------------------------------------
                    |  0 | Projection              |       |       1 |
                    |* 1 | └─Nested Loop Left Join |       |       1 |
                    |  2 |   ├─Table Scan          | u     |       1 |
                    |  3 |   └─Build               |       |       1 |
                    |  4 |     └─Table Scan        | t     |       1 |
                    --------------------------------------------------
                    
                      0 - columns: [t.id, u.v]
                      1 - filter: t.id > u.v
                    """);
            assertExplain("SELECT t.ts, u.v FROM t LEFT JOIN u ON t.k = u.k", """
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |  0 | Projection       |       |       1 |
                    |* 1 | └─Hash Left Join |       |       1 |
                    |  2 |   ├─Table Scan   | t     |       1 |
                    |  3 |   └─Hash Build   |       |       1 |
                    |  4 |     └─Table Scan | u     |       1 |
                    -------------------------------------------
                    
                      0 - columns: [t.ts, u.v]
                      1 - condition: t.k = u.k
                    
                    Note
                      - output ordered by ts
                    """);
            assertExplain("(FORMAT BASIC) SELECT t.ts, u.v FROM t LEFT JOIN u ON t.k = u.k", """
                    -------------------------------------------
                    | Id | Operation        | Table | Workers |
                    -------------------------------------------
                    |  0 | Projection       |       |       1 |
                    |  1 | └─Hash Left Join |       |       1 |
                    |  2 |   ├─Table Scan   | t     |       1 |
                    |  3 |   └─Hash Build   |       |       1 |
                    |  4 |     └─Table Scan | u     |       1 |
                    -------------------------------------------
                    """);
        });
    }

    @Test
    public void testJoinFanOutAcrossBatchesAndFrames() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int id, (x % 3)::int k, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(4)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x::int v, (x % 2)::int k, (x * 3)::int v3, (x * 50)::int v50, timestamp_sequence('2024-01-01', 10_000_000) ts FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE w AS (SELECT x id, x::int k, rnd_varchar(1, 10, 1) s, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String[] perProbeRow = {
                    // each probe row matches 2,500 rows, so its matches span output batches
                    "SELECT t.id, u.v FROM t LEFT JOIN u ON t.k = u.k",
                    "SELECT t.id, u.v FROM t LEFT JOIN u ON t.k = u.k AND u.v % 7 <> 0",
                    "SELECT t.id, u.v FROM t LEFT JOIN u ON t.k = u.k AND u.v > 4_998",
                    // the map grows to 100,000 keys
                    "SELECT w.id, u.v, w.s FROM w JOIN u ON w.k = u.v",
                    "SELECT w.id, u.v FROM w LEFT JOIN u ON w.k = u.v3"
            };
            for (String sql : perProbeRow) {
                assertJoinMatchesLegacy(sql);
            }
            // the plan hashes the smaller master, whose rows each slave row matches
            assertJoinMatchesLegacy("SELECT t.id, u.v FROM t JOIN u ON t.k = u.k");
            assertBatchMatchesLegacyUnordered("SELECT t.id, u.v FROM t RIGHT JOIN u ON t.k = u.k AND t.id <> u.v % 4");
            assertBatchMatchesLegacyUnordered("SELECT u.v, w.id FROM u FULL JOIN w ON u.v50 = w.k");
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                for (String sql : perProbeRow) {
                    assertJoinMatchesLegacy(sql);
                }
                assertBatchMatchesLegacyUnordered("SELECT u.v, w.id FROM u FULL JOIN w ON u.v50 = w.k");
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
            // t holds k = 1, 2, 0, 1 and u holds k = x % 2: twice the 2,500 odd x, once the 2,500 even x
            assertBatch("SELECT count() c, sum(u.v) s FROM t JOIN u ON t.k = u.k", "c\ts\n7500\t18752500\n", null);
            // the matches of the first probe row fill an output batch, and the next probe row is NULL-extended
            execute("CREATE TABLE f AS (SELECT x::int id, CASE WHEN x = 1 THEN 0 ELSE 7 END k, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(3)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE g AS (SELECT x::int v, 0 k FROM long_sequence(2_048))");
            assertJoinMatchesLegacy("SELECT f.id, g.v FROM f LEFT JOIN g ON f.k = g.k");
            assertBatch("SELECT f.id, g.v FROM f LEFT JOIN g ON f.k = g.k LIMIT -2", "id\tv\n2\tnull\n3\tnull\n", null);
        });
    }

    @Test
    public void testJoinKeepsRecordColumns() throws Exception {
        // a join keeps the RECORD column of the side that it builds, and passes on that of the other
        final String calls = "(SELECT x, k, pg_catalog.pg_class() r FROM a) c";
        final String[] joins = {
                calls + " JOIN b ON b.k = c.k",
                "b JOIN " + calls + " ON b.k = c.k",
                calls + " CROSS JOIN (b LIMIT 3)",
                calls + " JOIN b ON b.k = (c.r).oid",
                // Java reads the fields of the pairs
                calls + " JOIN b ON b.k = c.k AND (c.r).oid % 7 < b.y % 5",
                "b JOIN " + calls + " ON b.k = c.k AND (c.r).oid % 7 < b.y % 5",
                calls + " LEFT JOIN b ON b.k = c.k AND (c.r).oid % 7 < b.y % 5"
        };
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (engine, compiler, context) -> {
                // either side is the smaller one, which the join builds
                for (int[] rows : new int[][]{{5_000, 300}, {300, 5_000}}) {
                    engine.execute("CREATE TABLE a AS (SELECT x, x * 7_919 % 1_000 k FROM long_sequence(" + rows[0] + "))", context);
                    engine.execute("CREATE TABLE b AS (SELECT x y, x * 31 % 997 k FROM long_sequence(" + rows[1] + "))", context);
                    for (String join : joins) {
                        final String sql = "SELECT x, y, (r).oid n, (r).relnamespace m FROM " + join + " ORDER BY x, y, n, m";
                        TestUtils.assertEquals(sql, printRows(compiler, context, sql, QueryEngine.LEGACY), printRows(compiler, context, sql, QueryEngine.BATCH));
                    }
                    engine.execute("DROP TABLE a", context);
                    engine.execute("DROP TABLE b", context);
                }
            });
        }
    }

    @Test
    public void testJoinKeysOfEveryTypeMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(200, "HOUR");
            execute("""
                    CREATE TABLE b AS (
                        SELECT *, a_symbol::string s_str, a_symbol::varchar s_vc, a_string::varchar str_vc, ts::timestamp_ns ts_ns
                        FROM all_types WHERE a_int % 3 = 0
                    )""");
            for (String column : SORT_KEY_COLUMNS) {
                assertJoinMatchesLegacy("SELECT a.ts, b.ts FROM all_types a JOIN b ON a." + column + " = b." + column);
                assertJoinMatchesLegacy("SELECT a.ts, b.ts, b." + column + " FROM all_types a LEFT JOIN b ON a." + column + " = b." + column);
            }
            final String[][] mixed = {
                    {"a_symbol", "s_str"}, {"a_symbol", "s_vc"}, {"a_string", "str_vc"}, {"a_varchar", "str_vc"},
                    {"a_string", "s_str"}, {"ts", "ts_ns"}
            };
            for (String[] pair : mixed) {
                assertJoinMatchesLegacy("SELECT a.ts, b.ts FROM all_types a JOIN b ON a." + pair[0] + " = b." + pair[1]);
                // the plan hashes the smaller master
                assertJoinMatchesLegacy("SELECT b.ts, a.ts FROM b JOIN all_types a ON a." + pair[0] + " = b." + pair[1]);
            }
            assertJoinMatchesLegacy("SELECT a.ts, b.ts FROM all_types a JOIN b ON a.a_int = b.a_int AND a.a_symbol = b.s_vc AND a.a_long256 = b.a_long256");
            assertJoinMatchesLegacy("SELECT a.ts, b.ts FROM all_types a JOIN b ON a.a_decimal256 = b.a_decimal256 AND a.a_uuid = b.a_uuid");
            assertBatchMatchesLegacyUnordered("SELECT a.ts, b.ts, b.a_ipv4 FROM all_types a FULL JOIN b ON a.a_ipv4 = b.a_ipv4 AND a.a_char = b.a_char");
        });
    }

    @Test
    public void testJoinKindsMatchLegacy() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x::int id, CASE WHEN x % 6 = 0 THEN NULL ELSE (x % 9)::int END k, rnd_varchar('a', 'bb', NULL) s,
                            timestamp_sequence('2024-01-01', 900_000_000) ts
                        FROM long_sequence(300)
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    CREATE TABLE u AS (
                        SELECT (x * 10)::int v, CASE WHEN x % 5 = 0 THEN NULL ELSE (x % 13)::int END k, rnd_varchar('a', 'ccc', NULL) s
                        FROM long_sequence(120)
                    )""");
            assertJoinMatchesLegacy("SELECT t.id, u.v, t.s, u.s FROM t JOIN u ON t.k = u.k");
            assertJoinMatchesLegacy("SELECT t.id, u.v, t.ts FROM t JOIN u ON t.k = u.k");
            assertJoinMatchesLegacy("SELECT t.id, u.v, t.s, u.s FROM t LEFT JOIN u ON t.k = u.k");
            assertJoinMatchesLegacy("SELECT t.id, u.v, t.ts FROM t LEFT JOIN u ON t.k = u.k");
            assertJoinMatchesLegacy("SELECT t.id, u.v FROM t LEFT JOIN u ON t.k = u.k AND t.s = u.s");
            assertJoinMatchesLegacy("SELECT u.v, t.id FROM u LEFT JOIN t ON t.k = u.k");
            assertOuterJoinMatchesLegacy("SELECT t.id, u.v, t.s, u.s FROM t RIGHT JOIN u ON t.k = u.k", 0);
            assertOuterJoinMatchesLegacy("SELECT t.id, u.v, t.s, u.s FROM t FULL JOIN u ON t.k = u.k", 0);
            assertOuterJoinMatchesLegacy("SELECT t.id, u.v FROM t FULL JOIN u ON t.k = u.k AND t.s = u.s", 0);
            assertOuterJoinMatchesLegacy("SELECT u.v, t.id FROM u RIGHT JOIN t ON t.k = u.k", 0);
            // every slave row matches, so the output is the probe output alone
            assertJoinMatchesLegacy("SELECT t.id, u.v FROM t RIGHT JOIN (SELECT * FROM u WHERE k < 9) u ON t.k = u.k");
            // NULL keys match each other, as they do in QuestDB's = and in legacy's join
            assertBatch("SELECT count() c FROM t JOIN u ON t.k = u.k WHERE t.k IS NULL", "c\n1200\n", null);
        });
    }

    @Test
    public void testJoinNullExtendedByOnResidual() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (SELECT x::int id, (x % 4)::int x, CASE WHEN x % 3 = 0 THEN NULL ELSE (x % 5)::int END w FROM long_sequence(9))");
            execute("CREATE TABLE b AS (SELECT (x + 100)::int id, (x % 3)::int x, CASE WHEN x % 4 = 0 THEN NULL ELSE (x % 6)::int END k FROM long_sequence(14))");
            execute("CREATE TABLE c AS (SELECT (x + 200)::int id, CASE WHEN x = 7 THEN NULL ELSE (x % 6)::int END k FROM long_sequence(8))");
            execute("CREATE TABLE z (id INT, x INT, k INT, w INT)");
            final String[] residuals = {"b.x > 1", "a.x > 1", "a.x > 1 AND b.x > 1", "b.x > a.x", "a.x > 1 OR a.id = 2", "b.x = 0 OR a.x = 3"};
            for (String kind : new String[]{"LEFT", "RIGHT", "FULL"}) {
                for (String residual : residuals) {
                    final String sql = "SELECT a.id, b.id, c.id FROM a " + kind + " JOIN b ON " + residual + " JOIN c ON a.w = c.k AND b.k = c.k";
                    assertBatchMatchesLegacyUnordered(sql);
                    // no slave row, then no master row
                    assertBatchMatchesLegacyUnordered(sql.replace(" JOIN b ON", " JOIN z b ON"));
                    assertBatchMatchesLegacyUnordered(sql.replace(" JOIN b ON", " JOIN (SELECT * FROM b WHERE id < 0) b ON"));
                    // no slave row has NULL keys, so a master row with NULL keys has partners only by the ON residual
                    assertBatchMatchesLegacyUnordered(sql.replace(" JOIN b ON", " JOIN (SELECT * FROM b WHERE k IS NOT NULL) b ON"));
                    assertBatchMatchesLegacyUnordered(sql.replace("FROM a ", "FROM z a "));
                }
            }
            // the master is smaller, so the FULL join hashes it at execution
            execute("INSERT INTO b SELECT (x + 300)::int, (x % 3)::int, (x % 6)::int FROM long_sequence(30)");
            for (String residual : residuals) {
                assertBatchMatchesLegacyUnordered("SELECT a.id, b.id, c.id FROM a FULL JOIN b ON " + residual + " JOIN c ON a.w = c.k AND b.k = c.k");
            }
        });
    }

    @Test
    public void testJoinOfSubqueriesFunctionsAndUnions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int id, x % 10 k, rnd_symbol('p', 'q', 'r') s, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(500)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x % 10 k, x * 7 v, rnd_symbol('p', 'q', 'z') s FROM long_sequence(40))");
            assertJoinMatchesLegacy("SELECT t.id, g.c FROM t JOIN (SELECT k, count() c FROM u) g ON t.k = g.k");
            assertJoinMatchesLegacy("SELECT t.id, l.x FROM t JOIN long_sequence(5) l ON t.k = l.x");
            assertJoinMatchesLegacy("SELECT l.x, t.id FROM long_sequence(20) l JOIN t ON t.k = l.x * 3");
            assertJoinMatchesLegacy("SELECT t.id, w.v FROM t JOIN (SELECT k, v FROM u WHERE v < 100 UNION ALL SELECT k, v FROM u WHERE v > 200) w ON t.k = w.k");
            assertJoinMatchesLegacy("SELECT w.id, u.v FROM (SELECT id, k FROM t WHERE id < 50 UNION ALL SELECT id, k FROM t WHERE id > 480) w LEFT JOIN u ON w.k = u.k");
            assertJoinMatchesLegacy("SELECT t.k, count() c, sum(u.v) s FROM t JOIN u ON t.k = u.k ORDER BY t.k");
            assertJoinMatchesLegacy("SELECT t.id, u.v FROM t JOIN u ON t.k = u.k ORDER BY u.v DESC, t.id LIMIT 7");
            assertJoinMatchesLegacy("SELECT t.id, u.v FROM t JOIN u ON t.k = u.k ORDER BY t.id, u.v LIMIT -5");
            assertJoinMatchesLegacy("SELECT * FROM (SELECT t.id, u.v FROM t JOIN u ON t.k = u.k ORDER BY t.id, u.v) LIMIT 3, 9");
            assertJoinMatchesLegacy("SELECT count() FROM (SELECT t.id FROM t JOIN u ON t.k = u.k LIMIT 25)");
            assertJoinMatchesLegacy("SELECT t.id, u.v FROM (SELECT * FROM t ORDER BY id DESC LIMIT 12) t JOIN (SELECT * FROM u ORDER BY v LIMIT 15) u ON t.k = u.k");
            assertJoinMatchesLegacy("WITH q AS (SELECT id, k + 1 k1, s FROM t WHERE id % 4 = 0) SELECT q.id, u.v, u.s FROM q JOIN u ON q.k1 = u.k AND q.s = u.s");
            assertJoinMatchesLegacy("SELECT s, count() c FROM (SELECT t.s, u.v FROM t LEFT JOIN u ON t.k = u.k AND t.s = u.s) ORDER BY s");
            assertJoinMatchesLegacy("SELECT t.id, t.id * u.v p, concat(t.s, u.s) cs FROM t JOIN u ON t.k = u.k WHERE u.v % 3 = 1");
        });
    }

    @Test
    public void testJoinOnResidualOfOuterJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int id, (x % 7)::int k, rnd_int(0, 20, 2) a, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(400)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT (x * 10)::int v, (x % 9)::int k, rnd_int(0, 20, 2) b FROM long_sequence(150))");
            final String[] residuals = {"u.b > 10", "t.a > 10", "t.a > u.b", "t.a + u.b = 20 OR u.b IS NULL", "1 = 2", "t.a IS NULL"};
            for (String residual : residuals) {
                assertJoinMatchesLegacy("SELECT t.id, u.v, t.a, u.b FROM t LEFT JOIN u ON t.k = u.k AND " + residual);
                assertBatchMatchesLegacyUnordered("SELECT t.id, u.v, t.a, u.b FROM t RIGHT JOIN u ON t.k = u.k AND " + residual);
                assertBatchMatchesLegacyUnordered("SELECT t.id, u.v, t.a, u.b FROM t FULL JOIN u ON t.k = u.k AND " + residual);
                assertJoinMatchesLegacy("SELECT t.id, u.v FROM t JOIN u ON t.k = u.k AND " + residual);
            }
            // a WHERE filter does not turn a joined pair into an unmatched row
            assertJoinMatchesLegacy("SELECT t.id, u.v, u.b FROM t LEFT JOIN u ON t.k = u.k WHERE u.b > 5 OR u.b IS NULL");
            assertBatchMatchesLegacyUnordered("SELECT t.id, u.v FROM t FULL JOIN u ON t.k = u.k AND t.a > u.b WHERE t.id IS NULL OR u.v IS NULL");
        });
    }

    @Test
    public void testJoinResidualResumesAfterWalWaitWithFullBatches() throws Exception {
        // the test counts the polls that wait, to which the waits of asynchronous reads would add
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x::TIMESTAMP ts, x v FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final String join = "SELECT a.v, b.v FROM w a LEFT JOIN u b ON a.v = b.v";
            final StringSink expected = new StringSink();
            printSql(join, expected);
            final IntList expectedBatches = new IntList();
            final StringSink actual = new StringSink();
            Assert.assertEquals(0, pollFilterBatches(join, expectedBatches, actual));
            TestUtils.assertEquals(expected, actual);
            Assert.assertTrue(expectedBatches.toString(), expectedBatches.size() > 1);
            // the LEFT JOIN evaluates its residual on each pair, which reads both sides; the pair of v = row waits at the
            // first row, inside the first batch, at its last row, at the first row of the next batch and at the last row,
            // and the pairs found before the wait stay in the batch
            final int[] rows = {1, 1_000, 2_048, 2_049, 5_000};
            final IntList batches = new IntList();
            for (int i = 0; i < rows.length; i++) {
                final String sql = join + " AND (a.v + b.v <> " + 2 * rows[i] + " OR wait_wal_table('waiting'))";
                execute("INSERT INTO waiting VALUES (" + i + ")");
                batches.clear();
                actual.clear();
                Assert.assertEquals(sql, 1, pollFilterBatches(sql, batches, actual));
                TestUtils.assertEquals(sql, expected, actual);
                TestUtils.assertEquals(sql, expectedBatches.toString(), batches.toString());
            }
        });
    }

    @Test
    public void testJoinRowsFullBlockJoinReportsItsInputsFailure() throws Exception {
        // the filter of the derived input that a FULL join without keys builds fails at its fifth row or at its first
        // one, and ends the query before any row, on either engine
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t (a LONG)", context);
            engine.execute("CREATE TABLE u AS (SELECT x b FROM long_sequence(8))", context);
            final String failure = "error: inconvertible value: 1000 [LONG -> DECIMAL(2,0)]\n";
            for (int failing : new int[]{5, 1}) {
                final String sql = "SELECT t.a, u.b, u.d FROM t FULL JOIN (SELECT b, b * 2 d FROM u WHERE (CASE WHEN b = " + failing
                        + " THEN 1000 ELSE b END)::DECIMAL(2,0) > 0) u ON t.a < u.b";
                Assert.assertEquals(1, countPlanLines(explainBatch(compiler, context, sql), "Nested Loop Full Join", 4));
                TestUtils.assertEquals(failure, joinRowsBeforeFailure(compiler, context, sql, QueryEngine.LEGACY));
                for (int execution = 0; execution < 2; execution++) {
                    TestUtils.assertEquals(sql, failure, joinRowsBeforeFailure(compiler, context, sql, QueryEngine.BATCH));
                }
            }
        });
    }

    @Test
    public void testJoinRowsNullExtendedRowsAreGathered() throws Exception {
        // the rows of an ASOF JOIN over a derived slave that alternate with NULL-extended ones are gathered in one dense column
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, x % 2 k, (x * 1_000)::TIMESTAMP ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("CREATE TABLE u AS (SELECT x * 7 v, 1L k, x::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String[] queries = {
                    "SELECT t.id, u.v FROM t ASOF JOIN (SELECT v + 0 v, k, ts FROM u) u ON (k)"
            };
            for (String sql : queries) {
                final String expected;
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    expected = printRows(compiler, sqlExecutionContext, sql, QueryEngine.LEGACY);
                }
                final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
                sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final ResultBatch batch = Objects.requireNonNull(ResultBatch.of(cursor));
                    final StringSink actual = new StringSink();
                    CursorPrinter.println(factory.getMetadata(), actual);
                    int batches = 0;
                    while (batch.ensureRows()) {
                        Assert.assertNotNull(sql, batch.denseColumn(1));
                        for (int i = 0, n = batch.remaining(); i < n; i++) {
                            CursorPrinter.println(batch.nextRow(), factory.getMetadata(), actual);
                        }
                        batches++;
                    }
                    Assert.assertTrue(batches > 1);
                    TestUtils.assertEquals(sql, expected, actual);
                } finally {
                    sqlExecutionContext.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testJoinRowsNullExtendedRowsOfEveryTypeMatchLegacy() throws Exception {
        // the NULL-extended rows of every column type: a build or a slave with rows and NULL rows in one batch, a build
        // that holds no row, a build that the drivers of its scan collect in lanes, and the unmatched rows of RIGHT and
        // FULL joins; BOOLEAN, BYTE, SHORT and CHAR read false or 0 there, as legacy's NULL record does
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1_024);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute(allTypesTable(20_000, "HOUR"), context);
            engine.execute("CREATE TABLE b AS (SELECT * FROM all_types WHERE a_int % 3 = 0) TIMESTAMP(ts) PARTITION BY HOUR", context);
            final String[] queries = {
                    "SELECT a.ts, b.* FROM all_types a LEFT JOIN b ON a.a_int = b.a_int",
                    "SELECT a.ts, b.* FROM all_types a LEFT JOIN (b WHERE a_int > 5_000) b ON a.a_int = b.a_int",
                    "SELECT a.ts, b.* FROM all_types a ASOF JOIN (SELECT *, a_int + 0 k FROM b) b ON (a_int)",
                    "SELECT a.ts, b.* FROM all_types a LT JOIN (SELECT *, a_int + 0 k FROM b) b ON (a_int)",
                    "SELECT a.ts, b.* FROM all_types a SPLICE JOIN (SELECT *, a_int + 0 k FROM b) b ON (a_int)"
            };
            for (String sql : queries) {
                assertParallelMatchesLegacy(compiler, context, sql);
            }
            // the unmatched rows of b hold NULL in every column of the probing input; the engines order the rows of a
            // RIGHT join with keys of several rows each differently, so the query orders them
            assertParallelMatchesLegacy(compiler, context, "SELECT b.ts, a.* FROM all_types a RIGHT JOIN b ON a.a_int = b.a_int ORDER BY b.ts, a.ts");
            assertParallelMatchesLegacy(compiler, context, "SELECT count(), count(b.a_varchar), count(b.a_symbol), sum(b.a_long) FROM all_types a "
                    + "FULL JOIN b ON a.a_int = b.a_int");
        });
    }

    @Test
    public void testJoinSeveralInputs() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int id, (x % 6)::int k, (x % 4)::int j, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(200)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x::int k, (x * 10)::int v FROM long_sequence(5))");
            execute("CREATE TABLE w AS (SELECT x::int j, (x * 100)::int c, rnd_symbol('m', 'n') s FROM long_sequence(3))");
            execute("CREATE TABLE y AS (SELECT x::int c, rnd_varchar('e', 'f') e FROM long_sequence(400))");
            assertJoinMatchesLegacy("SELECT t.id, u.v, w.c FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j");
            assertJoinMatchesLegacy("SELECT t.id, u.v, w.c, t.ts FROM t LEFT JOIN u ON t.k = u.k LEFT JOIN w ON t.j = w.j");
            assertJoinMatchesLegacy("SELECT t.id, u.v, w.c, y.e FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j JOIN y ON w.c = y.c");
            assertJoinMatchesLegacy("SELECT t.id, u.v, w.c FROM t JOIN u ON t.k = u.k CROSS JOIN w WHERE u.v + w.c > 220");
            assertJoinMatchesLegacy("SELECT t.id, u.v, w.c FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j WHERE t.id + u.v > w.c");
            assertJoinMatchesLegacy("SELECT x.id, x.v, w.s FROM (SELECT t.id, t.j, u.v FROM t JOIN u ON t.k = u.k) x JOIN w ON x.j = w.j");
            assertJoinMatchesLegacy("SELECT a.id, b.id FROM t a JOIN t b ON a.id = b.id + 1 JOIN t c ON b.id = c.id + 1");
            assertBatchMatchesLegacyUnordered("SELECT t.id, u.v, w.c FROM t LEFT JOIN u ON t.k = u.k RIGHT JOIN w ON t.j = w.j AND u.v > 20");
            assertBatchMatchesLegacyUnordered("SELECT t.id, u.v, w.c FROM t FULL JOIN u ON t.k = u.k FULL JOIN w ON t.j = w.j");
            assertBatchMatchesLegacyUnordered("SELECT u.v, w.c, count() c FROM t JOIN u ON t.k = u.k JOIN w ON t.j = w.j");
        });
    }

    /**
     * One driver cuts the rows of a LIMIT, and those of the plan filter and compute them for the join over it.
     */
    @Test
    public void testJoinSideOverALimitIsFilteredInDrivers() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE t AS (SELECT x id, x % 1_000 k, timestamp_sequence(0, 3_000_000) ts FROM long_sequence(90_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE u AS (SELECT x * 3 k, x v FROM long_sequence(500))", context);
            final String query = "SELECT a.id, a.w, u.v FROM (SELECT id, k, id % 7 w FROM (SELECT * FROM t LIMIT 80_000) WHERE k % 2 = 0) a JOIN u ON a.k = u.k";
            assertPlanLine(compiler, context, query, "Filter", 4);
            TestUtils.assertEquals(printRows(compiler, context, query, QueryEngine.LEGACY), printRows(compiler, context, query, QueryEngine.BATCH));
        });
    }

    @Test
    public void testJoinSubqueriesAndReorderedCrossInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01', 1), ('2024-01-02', 2), ('2024-01-03', 2), ('2024-01-04', 3)");
            execute("INSERT INTO u VALUES ('2024-01-01', 2), ('2024-01-02', 3), ('2024-01-03', 3), ('2024-01-04', 4)");
            assertJoinMatchesLegacy("SELECT t.a, u.a, x.a FROM t CROSS JOIN u x RIGHT JOIN u ON t.a = u.a");
            assertBatchMatchesLegacy("SELECT t.a, x.n FROM t JOIN (SELECT a, row_number() OVER () n FROM u) x ON t.a = x.a");
            assertBatchMatchesLegacy("SELECT t.a, x.n FROM t JOIN u ON t.a = u.a JOIN (SELECT a, row_number() OVER () n FROM u) x ON t.a = x.a");
            assertBatchMatchesLegacy("SELECT t.a FROM t JOIN u ON t.a = u.a WHERE t.a > (SELECT min(a) FROM u)");
            assertBatchMatchesLegacy("SELECT t.a, u.a FROM t LEFT JOIN u ON t.a = u.a WHERE coalesce(u.a, 0) + t.a > (SELECT min(a) FROM u)");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            // an ON residual that fails to compile fails on either engine, after both inputs are generated
            final String invalidRegex = "SELECT t.a FROM t LEFT JOIN u ON t.a = u.a AND u.a::string ~ '['";
            assertException(invalidRegex, invalidRegex.indexOf("["), "Unclosed character class");
            sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
            assertException(invalidRegex, invalidRegex.indexOf("["), "Unclosed character class");
        });
    }

    @Test
    public void testJoinSymbolAliasesUseTheirOwnDictionaries() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table s (id long, a symbol, b symbol)");
            execute("insert into s values (1,'a','b'),(2,'b','b'),(3,'a','a')");
            final String sql = "select l.id lid, r.id rid from (select id, a k from s) l join (select id, b k from s) r on (k) order by lid, rid";
            assertBatch(sql, "lid\trid\n1\t3\n2\t1\n2\t2\n3\t3\n", null);
        });
    }

    @Test
    public void testJoinSymbolKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x::int id, rnd_symbol('a', 'b', 'c', NULL) s, rnd_varchar('a', 'c', 'e', NULL) v, timestamp_sequence('2024-01-01', 600_000_000) ts FROM long_sequence(300)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x::int id, rnd_symbol('e', 'c', 'a', NULL) s, rnd_str('a', 'b', NULL) str FROM long_sequence(40))");
            execute("CREATE TABLE i (id INT, s SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO i SELECT x::int, rnd_symbol('c', 'a', 'x'), timestamp_sequence('2024-01-01', 3_600_000_000) FROM long_sequence(30)");
            execute("CREATE TABLE n AS (SELECT x::int id, NULL::SYMBOL s FROM long_sequence(3))");
            final String[] queries = {
                    // the same text has different keys in the two dictionaries
                    "SELECT t.id, u.id FROM t JOIN u ON t.s = u.s",
                    "SELECT t.id, u.id FROM t LEFT JOIN u ON t.s = u.s",
                    "SELECT t.id, u.id FROM t JOIN u ON t.s = u.str",
                    "SELECT t.id, u.id FROM t JOIN u ON t.v = u.s",
                    "SELECT t.id, u.id FROM t JOIN u ON t.v = u.str",
                    "SELECT t.id, i.id FROM t JOIN i ON t.s = i.s",
                    "SELECT i.id, t.id FROM i LEFT JOIN t ON t.s = i.s AND t.id < 100",
                    // a dictionary without any text, on either side
                    "SELECT t.id, n.id FROM t JOIN n ON t.s = n.s",
                    "SELECT t.id, n.id FROM t LEFT JOIN n ON t.s = n.s",
                    "SELECT n.id, t.id FROM n LEFT JOIN t ON t.s = n.s",
                    "SELECT i.id, n.id FROM i LEFT JOIN n ON i.s = n.s",
                    // a self-join compares the keys of one dictionary
                    "SELECT a.id, b.id FROM t a JOIN t b ON a.s = b.s",
                    "SELECT a.id, b.id, b.s FROM t a JOIN (SELECT * FROM t WHERE id % 5 = 0) b ON a.s = b.s"
            };
            for (String sql : queries) {
                assertJoinMatchesLegacy(sql);
            }
            assertJoinMatchesLegacy("SELECT u.id, t.id FROM u JOIN t ON t.s = u.s");
            assertBatchMatchesLegacyUnordered("SELECT t.id, u.id, u.s FROM t FULL JOIN u ON t.s = u.s");
            assertBatchMatchesLegacyUnordered("SELECT t.s, u.s, count() c FROM t RIGHT JOIN u ON t.s = u.s");
        });
    }

    @Test
    public void testJoinsByTimeFilterSlaveBySubquery() throws Exception {
        // the drivers of a join read the slave's table in place, and each filters by the value of the sub-query, which the
        // execution computes once; a sub-query without a row is NULL, so no slave row passes. Legacy joins a table of the
        // rows that pass
        final String range = " RANGE BETWEEN 2 seconds PRECEDING AND 2 seconds FOLLOWING";
        final String[] joins = {
                "x, y FROM a ASOF JOIN %1$s c ON (k)",
                "x, y FROM a LT JOIN %1$s c ON (k)",
                "x, y FROM a ASOF JOIN %1$s c",
                "x, h.offset o, y FROM a HORIZON JOIN %1$s c ON (k) LIST (0s, 1s, 7s) AS h",
                "x, sum(y) n, max(y) m FROM a WINDOW JOIN %1$s c ON (a.k = c.k)" + range,
                "x, sum(y) n, max(y) m FROM a WINDOW JOIN %1$s c ON (a.k = c.k)" + range + " INCLUDE PREVAILING"
        };
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (engine, compiler, context) -> {
                engine.execute("CREATE TABLE a AS (SELECT x, x % 7 k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(1_500)) TIMESTAMP(ts) PARTITION BY HOUR", context);
                engine.execute("CREATE TABLE b AS (SELECT x y, x % 7 k, (x * 1_500_000)::TIMESTAMP ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
                for (String subquery : new String[]{"SELECT max(x) - 1_490 FROM a", "SELECT max(x) FROM a WHERE x < 0"}) {
                    final String filter = "y % 9 < (" + subquery + ")";
                    engine.execute("CREATE TABLE passing AS (SELECT * FROM b WHERE " + filter + ") TIMESTAMP(ts) PARTITION BY HOUR", context);
                    for (String join : joins) {
                        final String sql = "SELECT * FROM (SELECT " + String.format(join, "(b WHERE " + filter + ")") + ") ORDER BY 1, 2";
                        final String expected = printRows(compiler, context, "SELECT * FROM (SELECT " + String.format(join, "passing") + ") ORDER BY 1, 2", QueryEngine.LEGACY);
                        TestUtils.assertEquals(sql, expected, printRows(compiler, context, sql, QueryEngine.BATCH));
                        final String plan = explainBatch(compiler, context, sql);
                        Assert.assertFalse(plan, plan.contains("Ordered Build"));
                    }
                    engine.execute("DROP TABLE passing", context);
                }
                engine.execute("DROP TABLE a", context);
                engine.execute("DROP TABLE b", context);
            });
        }
    }

    @Test
    public void testJoinsByTimeKeepRecordColumns() throws Exception {
        // a join by time keeps a RECORD column of either side as the relational joins do; legacy, which takes no such side,
        // joins tables that have the field instead
        final String records = "(SELECT ts, x, k, pg_catalog.pg_class() r FROM a)";
        final String range = " RANGE BETWEEN 2 seconds PRECEDING AND 2 seconds FOLLOWING";
        // {columns and joins with %1$s for the side with the RECORD and %2$s for its field}
        final String[] joins = {
                "y, x, %2$s n FROM b SPLICE JOIN %1$s c ON (k)",
                "y, x, %2$s n FROM %1$s c SPLICE JOIN b ON (k)",
                "y, x, %2$s n FROM b SPLICE JOIN %1$s c",
                "x, %2$s n, y FROM %1$s c ASOF JOIN b ON (k)",
                "y, x, %2$s n, h.offset o FROM b HORIZON JOIN %1$s c ON (k) LIST (0s, 1s, 7s) AS h",
                "y, sum(%2$s) n, max(x) m FROM b WINDOW JOIN %1$s c ON (b.k = c.k)" + range,
                "y, sum(%2$s * b.y) n, max(x) m FROM b WINDOW JOIN %1$s c ON (b.k = c.k) AND %2$s %% 2 = b.y %% 2" + range,
                "x, sum(%2$s * b.y) n, max(b.y) m FROM %1$s c WINDOW JOIN b ON (b.k = c.k) AND %2$s %% 2 = b.y %% 2" + range,
                "/*+ markout_horizon(c o) */ x, %2$s n, o.y FROM %1$s c CROSS JOIN (SELECT y, y * 1_500_000 d FROM b LIMIT 5) o ORDER BY c.ts + o.d"
        };
        for (int workers : new int[]{1, 4}) {
            runParallel(workers, (engine, compiler, context) -> {
                engine.execute("CREATE TABLE a AS (SELECT x, x % 7 k, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(1_500)) TIMESTAMP(ts) PARTITION BY HOUR", context);
                engine.execute("CREATE TABLE b AS (SELECT x y, x % 7 k, (x * 1_500_000)::TIMESTAMP ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
                // pg_class has a row for this table, too
                engine.execute("CREATE TABLE fields (ts TIMESTAMP, x LONG, k LONG, oid INT) TIMESTAMP(ts) PARTITION BY HOUR", context);
                engine.execute("INSERT INTO fields SELECT ts, x, k, (r).oid FROM " + records, context);
                for (String join : joins) {
                    // rows of one time come in any order
                    final String sql = "SELECT * FROM (SELECT " + join + ") ORDER BY 1, 2, 3";
                    TestUtils.assertEquals(join, printRows(compiler, context, String.format(sql, "fields", "c.oid"), QueryEngine.LEGACY),
                            printRows(compiler, context, String.format(sql, records, "(c.r).oid"), QueryEngine.BATCH));
                }
                for (String table : new String[]{"a", "b", "fields"}) {
                    engine.execute("DROP TABLE " + table, context);
                }
            });
        }
    }

    @Test
    public void testLimitOverJoinsUnionAllAndDistinctEvaluatesTheRowsLegacyEvaluates() throws Exception {
        // the test counts the polls that wait, to which the waits of asynchronous reads would add
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT x::TIMESTAMP ts, x v, x % 3 k FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            // the predicate counts each row it evaluates, but the one of v = %1$d, which waits; %2$d is the LIMIT
            final String predicate = "((a.v <> %1$d AND test_latched_counter()) OR wait_wal_table('waiting'))";
            // the master rows, or UNION ALL rows, that a LIMIT of n reads: one per row of the 1:1 joins and the first
            // branch, one per two rows of the CROSS JOIN with two right rows, n - 2 of the second branch
            final String filteredW = "(w WHERE " + predicate.replace("a.v", "v") + ")";
            final String[] shapes = {
                    "SELECT a.v, b.v FROM w a JOIN u b ON a.v = b.v AND ((a.ts::LONG + b.v <> 2 * %1$d AND test_latched_counter()) "
                            + "OR wait_wal_table('waiting')) LIMIT %2$d",
                    "SELECT a.v, b.v FROM w a LEFT JOIN u b ON a.v = b.v AND " + predicate + " LIMIT %2$d",
                    "SELECT a.v, b.v FROM " + filteredW + " a CROSS JOIN (u WHERE v < 3) b LIMIT %2$d",
                    "SELECT a.v, b.v FROM " + filteredW + " a ASOF JOIN u b ON (k) LIMIT %2$d",
                    "SELECT a.v, b.v FROM " + filteredW + " a LT JOIN u b ON (k) LIMIT %2$d",
                    "SELECT a.v, count() FROM " + filteredW + " a WINDOW JOIN u b ON (k) RANGE BETWEEN 1 microsecond PRECEDING AND 1 microsecond FOLLOWING LIMIT %2$d",
                    "SELECT * FROM (SELECT a.v FROM w a WHERE " + predicate + " UNION ALL SELECT v FROM u) LIMIT %2$d",
                    "SELECT * FROM (SELECT v FROM u WHERE v < 3 UNION ALL SELECT a.v FROM w a WHERE " + predicate + ") LIMIT %2$d",
            };
            // n inside the first batch and across its end, with the wait beyond the rows read and inside them
            final int[] limits = {10, 2_100, 10, 2_100};
            final int[] waits = {4_000, 4_000, 5, 2_090};
            for (int shape = 0; shape < shapes.length; shape++) {
                for (int i = 0; i < limits.length; i++) {
                    final int n = limits[i];
                    final int read = shape == 2 ? (n + 1) / 2 : shape == 7 ? n - 2 : n;
                    final int evaluated = read - (waits[i] <= read ? 1 : 0);
                    final String sql = String.format(shapes[shape], waits[i], n);
                    // legacy waits in place, so it reads the table once its WAL is applied, and its parallel filter
                    // evaluates whole frames
                    execute("INSERT INTO waiting VALUES (" + i + ")");
                    drainWalQueue();
                    final StringSink expected = new StringSink();
                    TestLatchedCounterFunctionFactory.reset(null);
                    sqlExecutionContext.setParallelFilterEnabled(false);
                    try {
                        printSql(sql, expected);
                    } finally {
                        sqlExecutionContext.setParallelFilterEnabled(true);
                    }
                    Assert.assertEquals(sql, evaluated, TestLatchedCounterFunctionFactory.getCount());
                    execute("INSERT INTO waiting VALUES (" + i + ")");
                    TestLatchedCounterFunctionFactory.reset(null);
                    final StringSink actual = new StringSink();
                    Assert.assertEquals(sql, waits[i] <= read ? 1 : 0, pollFilterBatches(sql, new IntList(), actual));
                    Assert.assertEquals(sql, evaluated, TestLatchedCounterFunctionFactory.getCount());
                    TestUtils.assertEquals(sql, expected, actual);
                }
            }
            // the JOIN that builds its hash table from the filtered input reads its whole input before its first row, as
            // legacy's does, so it evaluates every row and waits beyond the LIMIT. So does legacy's DISTINCT, where the
            // batch one stops at the row that completes the keys the LIMIT takes
            final String[] whole = {
                    "SELECT DISTINCT CASE WHEN " + predicate + " THEN a.k END k FROM w a LIMIT 3",
                    "SELECT a.v, b.v FROM " + filteredW + " a JOIN u b ON a.v = b.v LIMIT 3"
            };
            for (String shape : whole) {
                final String sql = String.format(shape, 4_000);
                final boolean stopsEarly = shape.contains("DISTINCT");
                execute("INSERT INTO waiting VALUES (0)");
                drainWalQueue();
                final StringSink expected = new StringSink();
                TestLatchedCounterFunctionFactory.reset(null);
                printSql(sql, expected);
                Assert.assertEquals(sql, 4_999, TestLatchedCounterFunctionFactory.getCount());
                execute("INSERT INTO waiting VALUES (0)");
                TestLatchedCounterFunctionFactory.reset(null);
                final StringSink actual = new StringSink();
                Assert.assertEquals(sql, stopsEarly ? 0 : 1, pollFilterBatches(sql, new IntList(), actual));
                Assert.assertEquals(sql, stopsEarly ? 3 : 4_999, TestLatchedCounterFunctionFactory.getCount());
                // neither promises an order of its rows
                TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(actual));
            }
        });
    }

    @Test
    public void testLimitPropagatesThroughStreamingParentsToObservedJoins() throws Exception {
        // DeliveryPlanning and BatchStageRule must propagate delivery.isLimited() through demand-preserving streaming
        // parents (ASOF JOIN left & right, WINDOW JOIN, Merge Union All, SAMPLE BY, and FILL) so an observed
        // relational join underneath stays on one driver and never evaluates rows past LIMIT (where
        // wait_wal_table('waiting') at v = 4_000 would suspend).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT timestamp_sequence('2024-01-01', 1_000_000L) ts, x v, x % 3 k FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE u AS (SELECT timestamp_sequence('2024-01-01', 1_000_000L) ts, x v, x % 3 k FROM long_sequence(5_000)) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE s AS (SELECT x v, x % 3 k FROM long_sequence(6))");
            final TestWorkerPool pool = new TestWorkerPool("limit-streaming-parents", 4, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            WorkerPoolUtils.setupQueryJobs(pool, engine, true);
            pool.start(LOG);
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, 4)
            ) {
                // An observed projection (not filter) keeps drivenFilter == null, so JoinStepRules.relationalReason
                // relies strictly on delivery.isLimited() to keep Hash Join on one driver.
                final String observed = "CASE WHEN ((v <> 4_000 AND test_latched_counter()) OR wait_wal_table('waiting')) THEN 1 ELSE 0 END f";
                final String observedJoin = "(SELECT a.ts, a.v, a.k, a.f FROM (SELECT ts, v, k, " + observed + " FROM w) a JOIN s b ON a.k = b.k)";
                final String demandNote = "passes its consumer's demand to an earlier step that cannot run in parallel";

                // 1) ASOF JOIN probe side (DeliveryPlanning.requireJoin)
                final String asofLeftSql = "SELECT l.v, l.f, r.v FROM " + observedJoin + " l ASOF JOIN u r ON (k) LIMIT 10";
                // 2) ASOF JOIN right side (DeliveryPlanning.requireJoin)
                final String asofRightSql = "SELECT l.v, r.v, r.f FROM u l ASOF JOIN " + observedJoin + " r ON (k) LIMIT 10";
                // 3) WINDOW JOIN (DeliveryPlanning.require default streaming branch)
                final String windowJoinSql = "SELECT l.v, l.f, count() FROM " + observedJoin
                        + " l WINDOW JOIN u r ON (k) RANGE BETWEEN 1 second PRECEDING AND 1 second FOLLOWING LIMIT 10";
                // 4) Merge Union All (DeliveryPlanning.requireSetOperation)
                final String mergeSql = "SELECT ts, v, f FROM ("
                        + "SELECT ts, v, f FROM " + observedJoin
                        + " UNION ALL "
                        + "SELECT ts, v, 0 f FROM u"
                        + ") ORDER BY ts LIMIT 10";
                // 5) SAMPLE BY (BatchStageRule.SAMPLE_BY)
                final String sampleSql = "SELECT ts, sum(f) s FROM " + observedJoin + " SAMPLE BY 10s LIMIT 10";
                // 6) SAMPLE BY FILL (BatchStageRule.FILL + BatchStageRule.SAMPLE_BY)
                final String fillSql = "SELECT ts, sum(f) s FROM " + observedJoin + " SAMPLE BY 10s FILL(PREV) LIMIT 10";

                final String[][] cases = {
                        {asofLeftSql, "Asof Join Frame Lookup", "exact"},
                        {asofRightSql, "Asof Join", "bounded"},
                        {windowJoinSql, "Window Join", "exact"},
                        {mergeSql, "Merge Union All", "exact"},
                        {sampleSql, "Sample By", "bounded"},
                        {fillSql, "Sample By", "bounded"},
                };

                for (String[] testCase : cases) {
                    final String sql = testCase[0];
                    final String parentOp = testCase[1];
                    final boolean expectExact = "exact".equals(testCase[2]);

                    final String plan = explainBatch(compiler, context, sql);
                    if ("Merge Union All".equals(parentOp) || "Asof Join".equals(parentOp)) {
                        TestUtils.assertContains(sql, plan, parentOp);
                    } else {
                        Assert.assertEquals(plan, 1, countPlanLines(plan, parentOp, 1));
                    }
                    Assert.assertEquals(plan, 1, countPlanLines(plan, "Hash Join", 1));
                    TestUtils.assertContains(sql, plan, demandNote);

                    // Run LEGACY on drained WAL to capture expected rows and legacy evaluation count.
                    drainWalQueue();
                    final StringSink expected = new StringSink();
                    TestLatchedCounterFunctionFactory.reset(null);
                    context.setParallelFilterEnabled(false);
                    try {
                        TestUtils.printSql(compiler, context, sql, expected);
                    } finally {
                        context.setParallelFilterEnabled(true);
                    }
                    final int evaluated = TestLatchedCounterFunctionFactory.getCount();

                    // Insert an undrained WAL row before BATCH so evaluating v = 4_000 would suspend.
                    execute("INSERT INTO waiting VALUES (0)");
                    TestLatchedCounterFunctionFactory.reset(null);
                    final StringSink actual = new StringSink();
                    Assert.assertEquals(sql, 0, pollWalWaits(compiler, context, sql, actual));
                    final int batchCount = TestLatchedCounterFunctionFactory.getCount();
                    if (expectExact) {
                        Assert.assertTrue(sql + " evaluated too many rows [legacy=" + evaluated + ", batch=" + batchCount + ']',
                                batchCount > 0 && batchCount <= evaluated);
                    } else {
                        Assert.assertTrue(sql + " evaluated too many rows: " + batchCount, batchCount > 0 && batchCount < 4_000);
                    }
                    TestUtils.assertEquals(sql, expected, actual);
                }
            } finally {
                pool.halt();
            }
        });
    }

    @Test
    public void testMaterializedIntegerPartitionIdsKeepSignedAndCollidingKeysAcrossReopen() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE cached_int_groups AS (SELECT x id,
                    CASE WHEN x % 64 < 56 THEN NULL WHEN x % 64 = 56 THEN -1048576 WHEN x % 64 = 57 THEN 64
                         WHEN x % 64 = 58 THEN -128 ELSE (x % 7 - 3)::INT END k,
                    (x * 1024)::INT many, (x % 16 - 8)::INT small_key,
                    CASE WHEN x <= 8192 THEN (x % 16)::INT ELSE (x % 2 * 64)::INT END late_collision,
                    CASE WHEN x % 11 = 0 THEN NULL ELSE x::DOUBLE END v,
                    timestamp_sequence(0, 1000000) ts FROM long_sequence(32793)) TIMESTAMP(ts) PARTITION BY HOUR
                    """, context);
            for (String key : new String[]{"k", "many", "small_key", "late_collision"}) {
                for (String filter : new String[]{"", " WHERE id % 5 != 1"}) {
                    final String sql = "SELECT id, avg(v) OVER (PARTITION BY " + key + ") FROM cached_int_groups" + filter;
                    TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "Cached Window");
                    assertParallelMatchesLegacy(compiler, context, sql);
                }
            }
            assertParallelMatchesLegacy(compiler, context, "SELECT id, avg(v) OVER (PARTITION BY k) FROM cached_int_groups WHERE id < 17");
            final String bound = "SELECT id, avg(v) OVER (PARTITION BY small_key) FROM cached_int_groups WHERE id >= :lo";
            context.getBindVariableService().setLong("lo", 1);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.LEGACY);
            try (RecordCursorFactory legacy = compiler.compile(bound, context).getRecordCursorFactory()) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory batch = compiler.compile(bound, context).getRecordCursorFactory()) {
                    for (long lo : new long[]{1, 8195, 32790, 7}) {
                        context.getBindVariableService().setLong("lo", lo);
                        try (RecordCursor expected = legacy.getCursor(context); RecordCursor actual = batch.getCursor(context)) {
                            TestUtils.assertEquals(expected, legacy.getMetadata(), actual, batch.getMetadata(), false);
                        }
                    }
                }
            } finally {
                context.getBindVariableService().clear();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testMergeFixOrderGroupingSetsKeepTheirStatesWhenALookUpGrowsTheMapAgain() throws Exception {
        // the look-up of the groups of a batch again after their map grew copies each key into the map, which grows an
        // OrderedMap's heap again when a key does not fit after its last group, even a key it holds, and moves the states
        // looked up before: the fuzzer's SAMPLE BY with a duplicated grouping set found every group of its parquet
        // partition with the states of no row
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 256);
            execute(MERGE_FIX_ORDER_GROWING_KEYS);
            final String sql = """
                    SELECT ts, e0, length(e1) n, g0, a0
                    FROM (SELECT ts, c0 e0, c4 e1, grouping_id(c0) g0, min(k) a0 FROM t SAMPLE BY 2h GROUPING SETS ((c4), (c4), (c0, c4)))
                    ORDER BY ts, g0, e0, e1""";
            final String expected = """
                    ts\te0\tn\tg0\ta0
                    2024-01-01T00:00:00.000000Z\t0.5\t1\t0\t1
                    2024-01-01T00:00:00.000000Z\t1.5\t1\t0\t2
                    2024-01-01T00:00:00.000000Z\t2.5\t1\t0\t3
                    2024-01-01T00:00:00.000000Z\t3.5\t1000\t0\t4
                    2024-01-01T00:00:00.000000Z\tnull\t1\t1\t1
                    2024-01-01T00:00:00.000000Z\tnull\t1\t1\t1
                    2024-01-01T00:00:00.000000Z\tnull\t1\t1\t3
                    2024-01-01T00:00:00.000000Z\tnull\t1\t1\t3
                    2024-01-01T00:00:00.000000Z\tnull\t1000\t1\t4
                    2024-01-01T00:00:00.000000Z\tnull\t1000\t1\t4
                    2024-01-01T02:00:00.000000Z\t4.5\t1\t0\t5
                    2024-01-01T02:00:00.000000Z\tnull\t1\t1\t5
                    2024-01-01T02:00:00.000000Z\tnull\t1\t1\t5
                    """;
            assertBatch(sql, expected, "ts");
            assertBatchMatchesLegacy(sql);
        });
    }

    @Test
    public void testMergeFixOrderKeyedGroupsKeepTheirStatesWhenALookUpGrowsTheMapAgain() throws Exception {
        // the groups by two keys, one of them a VARCHAR, live in an OrderedMap, which a look-up again grows as it does the
        // map of a grouping set, see testMergeFixOrderGroupingSetsKeepTheirStatesWhenALookUpGrowsTheMapAgain
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 256);
            execute(MERGE_FIX_ORDER_GROWING_KEYS);
            final String sql = "SELECT length(e1) n, k, m FROM (SELECT c4 e1, k, min(c0) m FROM t) ORDER BY e1, k";
            assertBatch(sql, """
                    n\tk\tm
                    1\t1\t0.5
                    1\t2\t1.5
                    1\t5\t4.5
                    1\t3\t2.5
                    1000\t4\t3.5
                    """, null);
            assertBatchMatchesLegacy(sql);
        });
    }

    @Test
    public void testMergeFixOrderParallelGroupsKeepTheirStatesWhenALookUpGrowsTheMapAgain() throws Exception {
        // the merge of the partial groups of the drivers finds the groups the drivers share while it adds those only one
        // of them holds: each day holds 30 keys every day holds and 10 keys of its own, of 1 to 3,000 bytes
        setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, 256);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE t AS (
                        SELECT 0 k, x::DOUBLE c0, rpad('k' || id, ((id * 397) % 3_000 + 1)::INT, 'p')::VARCHAR c4, ts
                        FROM (
                            SELECT x, CASE WHEN (x - 1) % 40 < 30 THEN (x - 1) % 40 ELSE 100 + (x - 1) / 40 * 10 + (x - 1) % 40 - 30 END id,
                                '2024-01-01'::TIMESTAMP + (x - 1) / 40 * 86_400_000_000 + (x - 1) % 40 * 1_000_000 ts
                            FROM long_sequence(1_280)
                        )
                    ) TIMESTAMP(ts) PARTITION BY DAY""", context);
            assertParallelMatchesLegacy(compiler, context, "SELECT c4, k, min(c0) m, count() c FROM t ORDER BY c4, k");
        });
    }

    @Test
    public void testOrderedIndexFetchAcrossRequestsAndColumnTops() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, "1024");
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table prices (ts timestamp, k symbol index type posting include(ts,v), v long)"
                    + " timestamp(ts) partition by day bypass wal", context);
            engine.execute("insert into prices select timestamp_sequence('2024-01-01', 10_000_000), "
                    + "case x%5 when 0 then 'A' when 1 then 'B' else 'C' end, x from long_sequence(8640)", context);
            engine.execute("alter table prices add column note varchar", context);
            engine.execute("insert into prices select timestamp_sequence('2024-01-02', 10_000_000), "
                    + "case x%5 when 0 then 'B' when 1 then 'A' else 'C' end, x, 'value-' || x from long_sequence(17280)", context);
            engine.execute("alter table prices convert partition to parquet where ts<'2024-01-03'", context);
            for (String day : new String[]{"2024-01-01", "2024-01-02", "2024-01-03"}) {
                for (String order : new String[]{"k, ts desc", "k desc, ts"}) {
                    final String source = " from prices where k in ('B','A','B') and ts in '" + day + "'";
                    final String tail = " order by " + order;
                    assertParallelMatchesLegacy(compiler, context, "select v, k, note" + source + tail);
                    assertParallelMatchesLegacy(compiler, context, "select v, k" + source + tail);
                    assertParallelMatchesLegacy(compiler, context, "select v, note" + source + " and v%7=2" + tail + " limit -5");
                }
            }
        });
    }

    @Test
    public void testOrderedNumericGroupsKeepFullKeysAcrossReorderedInputAndGrowth() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 131072);
        setProperty(PropertyKey.CAIRO_SQL_UNORDERED_MAP_MAX_ENTRY_SIZE, 16);
        runParallel(4, (engine, compiler, context) -> {
            // These unequal signed keys have the same low 32 bits of OrderedMap's fixed-key hash.
            Assert.assertEquals(io.questdb.std.Hash.hashLong32(-182960), io.questdb.std.Hash.hashLong32(-139407));
            engine.execute("""
                    CREATE TABLE ordered_groups AS (
                        SELECT id, k, CASE WHEN k=13 THEN 4294967309L WHEN k=-13 THEN -4294967309L ELSE k::LONG END l,
                               CASE WHEN id%19=0 THEN NULL WHEN id%11=0 THEN 1.0E16 WHEN id%13=0 THEN -1.0E16 ELSE id%17 END d, (id%10)::DECIMAL(4, 0) n,
                               (id*100)::TIMESTAMP ts
                        FROM (
                            SELECT id, CASE WHEN r=0 THEN -182960 WHEN r=1 THEN -139407 WHEN r=2 THEN NULL::INT
                                            ELSE (r-2000)::INT END k
                            FROM (
                                SELECT x id, CASE WHEN x<=24576 THEN x%4096 WHEN x<=49152 THEN x*7919%4096
                                                  ELSE x*7993%8192 END r
                                FROM long_sequence(131101)
                            )
                        )
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """, context);
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                for (String key : new String[]{"k", "l"}) {
                    final String full = "SELECT " + key + ", sum(d), count(*), sum(n) FROM ordered_groups";
                    assertPlanLine(compiler, context, full, "Partial Group By", 4);
                    final String expectedFull = printRows(compiler, serial, full.replace(" FROM", ", sum(abs(d)) FROM"), QueryEngine.LEGACY);
                    assertNumericGroups(full, expectedFull, printRows(compiler, context, full, QueryEngine.BATCH));
                    for (String where : new String[]{"", " AND id%7<>2"}) {
                        final String sql = "SELECT " + key + ", sum(d), count(*), sum(n) FROM ordered_groups WHERE id>=:lo" + where;
                        context.getBindVariableService().setLong("lo", 1);
                        assertPlanLine(compiler, context, sql, "Partial Group By", 4);
                        final QueryEngine previousEngine = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.BATCH);
                        try (RecordCursorFactory grouped = compiler.compile(sql, context).getRecordCursorFactory()) {
                            for (long lo : new long[]{1, 24578, 131050, 132000, 1}) {
                                serial.getBindVariableService().setLong("lo", lo);
                                context.getBindVariableService().setLong("lo", lo);
                                final String expected = printRows(compiler, serial, sql.replace(" FROM", ", sum(abs(d)) FROM"), QueryEngine.LEGACY);
                                assertNumericGroups(sql, expected, printFactoryRows(grouped, context));
                                assertNumericGroups(sql, expected, printRows(compiler, serial, sql, QueryEngine.BATCH));
                            }
                        } finally {
                            context.setQueryEngine(previousEngine);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testOuterCrossJoinExplain() throws Exception {
        assertMemoryLeak(() -> {
            createOuterCrossTables();
            assertExplain("SELECT a.k, c.y, d.k dk FROM a CROSS JOIN c RIGHT JOIN d ON a.x = d.k WHERE c.y > 10", """
                    ---------------------------------------------
                    | Id | Operation          | Table | Workers |
                    ---------------------------------------------
                    |  0 | Projection         |       |       1 |
                    |  1 | └─Cross Join       |       |       1 |
                    |* 2 |   ├─Hash Join      |       |       1 |
                    |  3 |   │ ├─Table Scan   | a     |       1 |
                    |  4 |   │ └─Hash Build   |       |       1 |
                    |  5 |   │   └─Table Scan | d     |       1 |
                    |  6 |   └─Build          |       |       1 |
                    |* 7 |     └─Table Scan   | c     |       1 |
                    ---------------------------------------------
                    
                      0 - columns: [a.k, c.y, d.k AS dk]
                      2 - condition: a.x = d.k
                      7 - filter: c.y > 10
                    """);
            assertExplain("SELECT a.k, d.w FROM a CROSS JOIN long_sequence(2) FULL JOIN d ON a.x < d.w WHERE coalesce(a.k, 0) + d.w > 3", """
                    ---------------------------------------------------------------
                    | Id | Operation                    | Table         | Workers |
                    ---------------------------------------------------------------
                    |  0 | Projection                   |               |       1 |
                    |  1 | └─Outer Cross Join           |               |       1 |
                    |* 2 |   ├─Filter                   |               |       1 |
                    |* 3 |   │ └─Nested Loop Right Join |               |       1 |
                    |  4 |   │   ├─Table Scan           | a             |       1 |
                    |  5 |   │   └─Build                |               |       1 |
                    |  6 |   │     └─Table Scan         | d             |       1 |
                    |  7 |   └─Build                    |               |       1 |
                    |  8 |     └─Function Scan          | long_sequence |       1 |
                    ---------------------------------------------------------------
                    
                      0 - columns: [a.k, d.w]
                      2 - filter: coalesce(a.k, 0) + d.w > 3
                      3 - filter: a.x < d.w
                      8 - count: 2
                    """);
        });
    }

    @Test
    public void testOuterCrossJoinLargeInputsAndParallel() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (SELECT x::int k, (x * 2)::int x, rnd_symbol('p', 'q', NULL) s FROM long_sequence(3_000))");
            execute("CREATE TABLE c AS (SELECT x::int y, rnd_varchar('m', 'n', NULL) v FROM long_sequence(3))");
            execute("CREATE TABLE d AS (SELECT x::int k, (x % 50)::int w FROM long_sequence(2_500))");
            for (String join : new String[]{"RIGHT", "FULL"}) {
                assertBatchMatchesLegacyUnordered("SELECT a.k, a.s, c.y, c.v, d.k, d.w FROM a CROSS JOIN c " + join + " JOIN d ON a.x = d.k");
                assertBatchMatchesLegacyUnordered("SELECT a.k, c.y, d.k FROM (SELECT * FROM a WHERE k < 60) a CROSS JOIN c " + join
                        + " JOIN (SELECT * FROM d WHERE k < 40) d ON a.k < d.w");
            }
        });
    }

    @Test
    public void testOuterCrossJoinMatchesHandComputedRows() throws Exception {
        assertMemoryLeak(() -> {
            createOuterCrossTables();
            assertBatch("SELECT a.k, a.x, c.y, c.v, d.k dk, d.w FROM a CROSS JOIN c RIGHT JOIN d ON a.x = d.k ORDER BY d.w, c.y", """
                    k\tx\ty\tv\tdk\tw
                    2\t2\tnull\tn\t2\t1
                    2\t2\t10\tten\t2\t1
                    2\t2\t20\t\t2\t1
                    2\t5\tnull\tn\t5\t2
                    2\t5\t10\tten\t5\t2
                    2\t5\t20\t\t5\t2
                    null\tnull\tnull\t\tnull\t3
                    2\t2\tnull\tn\t2\t4
                    2\t2\t10\tten\t2\t4
                    2\t2\t20\t\t2\t4
                    null\tnull\tnull\t\t9\t5
                    """, null);
            assertBatch("SELECT a.k, a.x, o.y, o.v, d.k dk, d.w FROM a CROSS JOIN o FULL JOIN d ON a.x = d.k ORDER BY d.w, a.k", """
                    k\tx\ty\tv\tdk\tw
                    null\t4\t7\tseven\tnull\tnull
                    1\t1\t7\tseven\tnull\tnull
                    3\t3\t7\tseven\tnull\tnull
                    2\t2\t7\tseven\t2\t1
                    2\t5\t7\tseven\t5\t2
                    null\tnull\tnull\t\tnull\t3
                    2\t2\t7\tseven\t2\t4
                    null\tnull\tnull\t\t9\t5
                    """, null);
            for (String join : new String[]{"RIGHT", "FULL"}) {
                assertBatch("SELECT a.k, a.x, e.y, e.v, d.k dk, d.w FROM a CROSS JOIN e " + join + " JOIN d ON a.x = d.k ORDER BY d.w", """
                        k\tx\ty\tv\tdk\tw
                        null\tnull\tnull\t\t2\t1
                        null\tnull\tnull\t\t5\t2
                        null\tnull\tnull\t\tnull\t3
                        null\tnull\tnull\t\t2\t4
                        null\tnull\tnull\t\t9\t5
                        """, null);
            }
        });
    }

    @Test
    public void testOuterCrossJoinMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createOuterCrossTables();
            for (String join : new String[]{"RIGHT", "FULL"}) {
                for (String cross : new String[]{"c", "o", "e"}) {
                    final String from = " FROM a CROSS JOIN " + cross + " c " + join + " JOIN d ON ";
                    assertBatchMatchesLegacyUnordered("SELECT a.k, a.x, a.s, c.y, c.v, d.k dk, d.w" + from + "a.x = d.k");
                    assertBatchMatchesLegacyUnordered("SELECT a.k, c.y, d.w" + from + "a.x < d.w");
                    assertBatchMatchesLegacyUnordered("SELECT a.k, a.s, c.y, d.w" + from + "a.x = d.k AND a.s = 'q'");
                    assertBatchMatchesLegacyUnordered("SELECT a.k, c.y, c.v, d.w" + from + "a.x = d.k WHERE c.y > 10 OR c.v IS NULL");
                    assertBatchMatchesLegacyUnordered("SELECT a.k, c.y, d.w" + from + "a.x = d.k WHERE coalesce(a.k, 0) + d.w > 3");
                    assertBatchMatchesLegacyUnordered("SELECT count() n, sum(c.y) sy, sum(d.w) sw, count(a.s) ns" + from + "a.x = d.k");
                }
            }
            assertBatchMatchesLegacyUnordered("SELECT a.k, c.y, d.w, o.v FROM a CROSS JOIN c RIGHT JOIN d ON a.x = d.k JOIN o ON o.y > d.w");
            for (String secondCross : new String[]{"e", "o", "c"}) {
                assertBatchMatchesLegacyUnordered("SELECT a.k, c.y, d.w, b.v, f.k FROM a CROSS JOIN c FULL JOIN d ON a.x = d.k "
                        + "CROSS JOIN " + secondCross + " b FULL JOIN d f ON d.w = f.k");
            }
        });
    }

    @Test
    public void testOuterCrossJoinParallel() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE a AS (SELECT x::int k, (x * 2)::int x, rnd_symbol('p', 'q', NULL) s FROM long_sequence(200_000))", context);
            engine.execute("CREATE TABLE c AS (SELECT x::int y FROM long_sequence(3))", context);
            engine.execute("CREATE TABLE d AS (SELECT x::int k, (x % 50)::int w FROM long_sequence(150_000))", context);
            for (String sql : new String[]{
                    "SELECT count() n, sum(a.k) sk, sum(c.y) sy, sum(d.w) sw, count(a.s) ns FROM a CROSS JOIN c RIGHT JOIN d ON a.x = d.k",
                    "SELECT count() n, sum(a.k) sk, sum(c.y) sy, sum(d.w) sw FROM a CROSS JOIN c FULL JOIN d ON a.x = d.k WHERE a.k % 3 = 0 OR d.k IS NULL",
                    "SELECT a.k, c.y, d.k FROM a CROSS JOIN c RIGHT JOIN d ON a.x = d.k ORDER BY d.k DESC, c.y LIMIT 7"
            }) {
                assertParallelMatchesLegacy(compiler, context, sql);
            }
        });
    }

    @Test
    public void testOuterJoinResidualReadsOnlySelectedPairs() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table probe (id long,k int)", context);
            engine.execute("insert into probe values (5,1),(7,2)", context);
            engine.execute("create table build (id long,k int,v varchar)", context);
            engine.execute("insert into build values (1,1,'0'),(2,1,'0'),(3,1,'bad'),(4,1,'0'),(5,1,'0'),(6,9,'bad')", context);
            for (String condition : new String[]{"p.k=b.k", "p.k+b.k=2"}) {
                final String from = " from probe p left join build b on " + condition;
                assertParallelMatchesLegacy(compiler, context, "select p.id, b.id" + from + " and b.id<>3 and b.v<=p.id");
                final String sql = "select b.id" + from + " and b.v<=p.id";
                context.setQueryEngine(QueryEngine.BATCH);
                final StringSink actual = new StringSink();
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                     RecordCursor cursor = factory.getCursor(context)) {
                    final ImplicitCastException error = Assert.assertThrows(ImplicitCastException.class, () -> {
                        while (cursor.hasNext()) {
                            actual.put(cursor.getRecord().getLong(0)).put('\n');
                        }
                    });
                    TestUtils.assertContains(error.getFlyweightMessage(), "bad");
                    // the rows have no order, so any of them may come before the pair that fails, that of the row
                    // without a match included
                    for (String id : actual.toString().split("\n")) {
                        Assert.assertTrue(sql + ": " + actual, id.isEmpty() || "1 2 4 5 null".contains(id));
                    }
                }
            }
        });
    }

    @Test
    public void testProgressWaitPartitionedAggregateReusesItsWaitAcrossExecutions() throws Exception {
        // a partitioned GROUP BY whose aggregates wait for WAL progress returns with saved state through one wait for
        // its partitions' progress, which its consumer's sink receives in every execution of the factory; read column
        // files on the driver so asynchronous reads do not add waits of their own
        readOnTheDriver();
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    CREATE TABLE p AS (
                        SELECT timestamp_sequence(0, 10_000_000) ts, x v, (x % 5)::INT ki, x % 7 k FROM long_sequence(2_000)
                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
            final String value = waitingValue("v", 1_501);
            // the sum of a DECIMAL(4, 0), which can overflow, has partial states as well
            final String sql = "SELECT p.ki, count_distinct(" + value + "), sum(" + value + "), sum(p.k::DECIMAL(4, 0)) FROM p "
                    + "JOIN (SELECT x::INT ki FROM long_sequence(3)) d ON (ki) GROUP BY p.ki";
            TestLatchedCounterFunctionFactory.reset(null);
            final StringSink expected = new StringSink();
            printSql(sql, expected);
            final ObjList<TaskWait> waits = new ObjList<>();
            try (PlanCapacityWorkers workers = new PlanCapacityWorkers(4); SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 4).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                context.changePageFrameSizes(100, 100);
                try (RecordCursorFactory factory = select(sql, context)) {
                    final StringSink plan = new StringSink();
                    TestUtils.printSql(engine, context, "EXPLAIN " + sql, plan);
                    TestUtils.assertContains(plan, "Partial Group By");
                    // the executions run one driver each, on the owner, once the workers left
                    workers.close();
                    for (int run = 0; run < 2; run++) {
                        execute("INSERT INTO waiting VALUES (0)");
                        final StringSink actual = new StringSink();
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            CursorPrinter.println(factory.getMetadata(), actual);
                            final TaskWait.Sink previous = TaskWait.enter(waits::add);
                            try {
                                while (true) {
                                    try {
                                        if (!cursor.hasNext()) {
                                            break;
                                        }
                                    } catch (QueryPendingException e) {
                                        drainWalQueue();
                                        continue;
                                    }
                                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                                }
                            } finally {
                                TaskWait.enter(previous);
                            }
                        }
                        TestUtils.assertEquals(sql, expected, actual);
                        Assert.assertEquals(run + 1, waits.size());
                    }
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
            Assert.assertSame(waits.getQuick(0), waits.getQuick(1));
        });
    }

    @Test
    public void testReadParquetDrivesTheProbesOfItsJoins() throws Exception {
        // the drivers of a read_parquet() scan run the filters and projections over it and probe with their rows the join
        // that the scan leads, as the drivers of a table scan do, so that no gather stands between the scan and the join.
        // The drivers that probe a SEMI, an ANTI or a LEFT join compute the partial aggregate over it too; those that scan
        // the right input of a nested loop RIGHT join hand their rows to the aggregate through a gather above the join. The
        // SEMI and ANTI joins compare with legacy's rows of a join to the distinct keys
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE li AS (SELECT (x % 700)::INT pk, (x % 300)::INT ok, rnd_decimal(15, 2, 5) price, (x % 5)::INT flag "
                    + "FROM long_sequence(6_000))", context);
            engine.execute("CREATE TABLE pa AS (SELECT x::INT pk FROM long_sequence(500))", context);
            engine.execute("CREATE TABLE od AS (SELECT x::INT ok, (x % 4)::INT prio FROM long_sequence(300))", context);
            writeParquet(engine, "li", "li.parquet", 256);
            writeParquet(engine, "pa", "pa.parquet", 64);
            writeParquet(engine, "od", "od.parquet", 64);
            final String[][] fused = {
                    {
                            "SELECT o.prio, count() c FROM read_parquet('od.parquet') o WHERE o.ok > 10"
                                    + " AND EXISTS (SELECT * FROM read_parquet('li.parquet') l WHERE l.ok = o.ok AND l.flag > 1) ORDER BY 1",
                            "SELECT o.prio, count() c FROM od o JOIN (SELECT DISTINCT ok FROM li WHERE flag > 1) l ON l.ok = o.ok WHERE o.ok > 10 ORDER BY 1"
                    },
                    {
                            "SELECT o.prio, count() c FROM read_parquet('od.parquet') o WHERE o.ok > 10"
                                    + " AND NOT EXISTS (SELECT * FROM read_parquet('li.parquet') l WHERE l.ok = o.ok AND l.flag > 3 AND l.pk < 100) ORDER BY 1",
                            "SELECT o.prio, count() c FROM od o LEFT JOIN (SELECT DISTINCT ok FROM li WHERE flag > 3 AND pk < 100) l ON l.ok = o.ok"
                                    + " WHERE o.ok > 10 AND l.ok IS NULL ORDER BY 1"
                    },
                    {
                            "SELECT sum(l.v) v, count(p.pk) m, count() c FROM (SELECT pk, price * 2 v FROM read_parquet('li.parquet') WHERE flag > 0) l"
                                    + " LEFT JOIN read_parquet('pa.parquet') p ON l.pk = p.pk",
                            null
                    },
                    {
                            "SELECT o.p2, count() c FROM (SELECT ok, prio + 1 p2 FROM od) o WHERE EXISTS (SELECT * FROM li WHERE li.ok = o.ok AND li.flag = 0) ORDER BY 1",
                            "SELECT o.p2, count() c FROM (SELECT ok, prio + 1 p2 FROM od) o JOIN (SELECT DISTINCT ok FROM li WHERE flag = 0) l ON l.ok = o.ok ORDER BY 1"
                    }
            };
            for (String[] query : fused) {
                final String sql = query[0];
                if (query[1] != null) {
                    assertParallelMatchesLegacyOf(compiler, context, sql, query[1]);
                } else {
                    assertParallelMatchesLegacy(compiler, context, sql);
                }
                final String plan = explainBatch(compiler, context, sql);
                Assert.assertEquals(sql, 1, countPlanLines(plan, "Partial Group By", 4));
                TestUtils.assertContains(sql, plan, "merges partial groups");
                assertGathersSortedResultOnly(sql, plan);
            }
            // the filter of the outer input runs in the drivers of its scan, which probe the build of the sub-query's keys
            final String semi = fused[0][0];
            TestUtils.assertEquals(semi, """
                    QUERY PLAN
                    ------------------------------------------------------------------------
                    |  Id | Seg | Operation                       | Table        | Workers |
                    ------------------------------------------------------------------------
                    |   0 | S0  | Ordered Gather                  |              |       1 |
                    ------------------------------------------------------------------------
                    |   1 | S1  | └─Sort                          |              |       4 |
                    ------------------------------------------------------------------------
                    |   2 | S2  |   └─Partial Sort                |              |       4 |
                    |   3 | S2  |     └─Group By                  |              |       4 |
                    ------------------------------------------------------------------------
                    |   4 | S3  |       └─Partial Group By        |              |       4 |
                    |*  5 | S3  |         └─Hash Semi Join        |              |       4 |
                    |*  6 | S3  |           ├─Filter              |              |       4 |
                    |*  7 | S3  |           │ └─Function Scan     | read_parquet |       4 |
                    ------------------------------------------------------------------------
                    |   8 | S4  |           └─Hash Build          |              |       4 |
                    |   9 | S4  |             └─Projection        |              |       4 |
                    |* 10 | S4  |               └─Filter          |              |       4 |
                    |* 11 | S4  |                 └─Function Scan | read_parquet |       4 |
                    ------------------------------------------------------------------------
                    
                       1 - keys: [prio]
                       3 - keys: [o.prio]
                           values: [count() AS c]
                       5 - condition: o.ok = _xQdbA0.__qdb_outer_ref__0_ok
                       6 - filter: o.ok > 10
                       7 - path: 'od.parquet'
                           dictionary filter: o.ok > 10
                       9 - columns: [ok AS __qdb_outer_ref__0_ok]
                      10 - filter: flag > 1 AND ok > 10
                      11 - path: 'li.parquet'
                           dictionary filter: flag > 1 AND ok > 10
                    
                    Note
                      - operation 0 restores sort order for the result
                      - operation 3 merges partial groups
                      - operation 8 keeps the keys of its rows
                    """, explainBatch(compiler, context, semi));
            // the scan that drives the probes skips the row groups whose statistics prove the filter over it keeps none of
            // their rows, 1 to 192 of the 64-row groups of od.parquet, and the build's scan skips none
            final String pruned = "SELECT count() c FROM read_parquet('od.parquet') o WHERE o.ok > 200"
                    + " AND EXISTS (SELECT * FROM read_parquet('li.parquet') l WHERE l.ok = o.ok AND l.flag > 1)";
            assertParallelMatchesLegacyOf(compiler, context, pruned,
                    "SELECT count() c FROM od o JOIN (SELECT DISTINCT ok FROM li WHERE flag > 1) l ON l.ok = o.ok WHERE o.ok > 200");
            TestUtils.assertNotContains(pruned, explainBatch(compiler, context, pruned), "Gather");
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(pruned, context).getRecordCursorFactory()) {
                ParquetRowGroupFilter.resetRowGroupsSkipped();
                try (RecordCursor cursor = factory.getCursor(context)) {
                    Assert.assertTrue(cursor.hasNext());
                }
                Assert.assertEquals(3, ParquetRowGroupFilter.getRowGroupsSkipped());
            } finally {
                context.setQueryEngine(previousEngine);
            }
            // the drivers of the right input's scan run its filter, and drivers join its rows to those of the left input
            final String right = "SELECT count() c, sum(o.prio) s, count(p.pk) m FROM read_parquet('pa.parquet') p"
                    + " RIGHT JOIN (SELECT ok, prio FROM read_parquet('od.parquet') WHERE prio > 0) o ON p.pk < o.ok % 7";
            assertParallelMatchesLegacy(compiler, context, right);
            final String rightPlan = explainBatch(compiler, context, right);
            Assert.assertEquals(rightPlan, 1, countPlanLines(rightPlan, "Nested Loop Right Join", 4));
            TestUtils.assertContains(rightPlan, """
                    |* 4 | S2  |     └─Filter               |              |       4 |
                    |* 5 | S2  |       └─Function Scan      | read_parquet |       4 |
                    """);
            // the projection over the scan fails for rows of two row groups, and the drivers fail the query with the error
            // of one of them
            final String failing = "SELECT max(o.d) d, count() c FROM (SELECT ok, (CASE WHEN ok = 290 THEN 200_000 WHEN ok = 20 THEN 100_000 ELSE ok END)"
                    + "::DECIMAL(4, 0) d FROM read_parquet('od.parquet')) o LEFT JOIN read_parquet('li.parquet') l ON l.ok = o.ok";
            Assert.assertEquals("inconvertible value: 100000 [INT -> DECIMAL(4,0)]", failureOf(compiler, context, failing, QueryEngine.LEGACY));
            final String failure = failureOf(compiler, context, failing, QueryEngine.BATCH);
            Assert.assertTrue(failure, "inconvertible value: 100000 [INT -> DECIMAL(4,0)]".equals(failure)
                    || "inconvertible value: 200000 [INT -> DECIMAL(4,0)]".equals(failure));
            final String failingPlan = explainBatch(compiler, context, failing);
            TestUtils.assertContains(failingPlan, """
                    |  1 | S1  | └─Partial Group By    |              |       4 |
                    |* 2 | S1  |   └─Hash Left Join    |              |       4 |
                    |  3 | S1  |     ├─Projection      |              |       4 |
                    |  4 | S1  |     │ └─Function Scan | read_parquet |       4 |
                    """);
            TestUtils.assertNotContains(failingPlan, "Gather");
        });
    }

    @Test
    public void testReadParquetJoinsBuildAndAggregateInTheScanDrivers() throws Exception {
        // the drivers of a read_parquet() scan collect the hash build that reads it, as a table scan's do, and the
        // drivers of a join whose first step leaves its build side to the execution aggregate the joined rows, a global
        // aggregate and a keyed one, in a partial state each
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE li AS (SELECT (x % 700)::INT pk, (x % 300)::INT ok, rnd_decimal(15, 2, 5) price, "
                    + "rnd_decimal(3, 2, 5)::DECIMAL(15, 2) disc, (x % 5)::INT flag FROM long_sequence(6_000))", context);
            engine.execute("CREATE TABLE pa AS (SELECT x::INT pk, CASE x % 3 WHEN 0 THEN 'PROMO BRUSHED' WHEN 1 THEN 'STANDARD' END::VARCHAR type "
                    + "FROM long_sequence(500))", context);
            engine.execute("CREATE TABLE od AS (SELECT x::INT ok, (x % 4)::INT prio FROM long_sequence(300))", context);
            writeParquet(engine, "li", "li.parquet", 256);
            writeParquet(engine, "pa", "pa.parquet", 64);
            writeParquet(engine, "od", "od.parquet", 64);
            final String join = " FROM read_parquet('li.parquet') l JOIN read_parquet('pa.parquet') p ON l.pk = p.pk";
            final String twoJoins = " FROM read_parquet('li.parquet') l JOIN read_parquet('pa.parquet') p ON l.pk = p.pk "
                    + "JOIN read_parquet('od.parquet') o ON l.ok = o.ok WHERE l.flag > 0";
            for (String sql : new String[]{
                    "SELECT sum(l.price * (1 - l.disc)) revenue, sum(CASE WHEN p.type LIKE 'PROMO%' THEN l.price * (1 - l.disc) ELSE 0 END) promo, count()" + join,
                    "SELECT o.prio, p.type, sum(l.price * (1 - l.disc)) revenue, count()" + twoJoins + " ORDER BY o.prio, p.type",
                    "SELECT p.type, count(), max(l.price)" + join + " ORDER BY 1"
            }) {
                assertParallelMatchesLegacy(compiler, context, sql);
                final String plan = explainBatch(compiler, context, sql);
                Assert.assertEquals(sql, 1, countPlanLines(plan, "Partial Group By", 4));
                TestUtils.assertContains(sql, plan, "merges partial groups");
                assertGathersSortedResultOnly(sql, plan);
                if (sql.contains("WHERE")) {
                    // the rows a filter keeps are unknown before the execution reads them, so the plan builds the other input
                    Assert.assertEquals(sql, 2, countPlanLines(plan, "Hash Build", 4));
                } else {
                    TestUtils.assertContains(sql, plan, "builds the input that reports fewer rows when it executes and probes the other");
                }
            }
            // the sum of a DECIMAL(4, 0), which can overflow, has partial states as well
            final String layout = "SELECT p.type, count(), sum(l.price), sum(l.flag::DECIMAL(4, 0))" + join;
            TestUtils.assertEquals(layout, sortedRows(printRows(compiler, context, layout, QueryEngine.LEGACY)),
                    sortedRows(printRows(compiler, context, layout, QueryEngine.BATCH)));
            final String plan = explainBatch(compiler, context, layout);
            Assert.assertEquals(layout, 1, countPlanLines(plan, "Partial Group By", 4));
            TestUtils.assertContains(layout, plan, "merges partial groups");
        });
    }

    @Test
    public void testReadParquetJoinsReachTheirConsumersInOrderOnlyWhereTheyReadIt() throws Exception {
        // the drivers of a join sort the rows they join, whatever order they come in and whether or not what they evaluate
        // over them can fail, so no gather restores an order that nobody reads. A step on one driver reads the rows of the
        // join below it as they arrive. A SEMI join reads the keys of its slave as a set
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE li AS (SELECT x id, (x % 700)::INT pk, (x % 300)::INT ok, rnd_decimal(15, 2, 5) price, "
                    + "(x % 97) / 4.0 dv, (x % 5)::INT flag FROM long_sequence(6_000))", context);
            engine.execute("CREATE TABLE pa AS (SELECT x::INT pk, CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END::SYMBOL s FROM long_sequence(500))", context);
            engine.execute("CREATE TABLE od AS (SELECT x::INT ok, (x % 4)::INT prio FROM long_sequence(300))", context);
            writeParquet(engine, "li", "li.parquet", 256);
            writeParquet(engine, "pa", "pa.parquet", 64);
            writeParquet(engine, "od", "od.parquet", 64);
            // two decimals compare at the larger scale, where 10^75 has no room, and lies past any value of the other
            engine.execute("CREATE TABLE dc (id INT, big DECIMAL(76, 0), small DECIMAL(10, 5))", context);
            final String power = "'1" + "0".repeat(75) + "'";
            engine.execute("INSERT INTO dc VALUES (1, " + power + "::DECIMAL(76, 0), '1.5'::DECIMAL(10, 5)), (2, ('-' || " + power
                    + ")::DECIMAL(76, 0), '1.5'::DECIMAL(10, 5)), (3, '1'::DECIMAL(76, 0), '1.00000'::DECIMAL(10, 5))", context);
            final String compared = "SELECT id, big = small e, big < small l, small < big g FROM dc ORDER BY id";
            assertParallelMatchesLegacy(compiler, context, compared);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(compared, context).getRecordCursorFactory()) {
                TestUtils.assertEquals("""
                        id\te\tl\tg
                        1\tfalse\tfalse\ttrue
                        2\tfalse\ttrue\tfalse
                        3\ttrue\tfalse\tfalse
                        """, printFactoryRows(factory, context));
            } finally {
                context.setQueryEngine(previousEngine);
            }
            final String groups = " FROM (SELECT pk, min(price) m, avg(price) a, sum(price::DECIMAL(76, 2)) s, percentile_disc(dv, 0.5) q"
                    + " FROM read_parquet('li.parquet') GROUP BY pk) x LEFT JOIN read_parquet('pa.parquet') p ON p.pk = x.pk";
            // a cast of an INT to a DECIMAL(3, 0) can fail, and so can the end of a group of a percentile
            for (String sql : new String[]{
                    "SELECT x.pk, p.pk::DECIMAL(19, 0) d, x.m, x.a, x.s, p.s = 'a' e, x.m > p.pk::DECIMAL(19, 0) g" + groups + " ORDER BY 1",
                    "SELECT x.pk, p.pk::DECIMAL(3, 0) d, x.m" + groups + " ORDER BY 1",
                    "SELECT x.pk, x.q" + groups + " ORDER BY 1",
                    "SELECT x.pk, l.id FROM (SELECT pk, count() c FROM read_parquet('pa.parquet') GROUP BY pk) x"
                            + " CROSS JOIN read_parquet('li.parquet') l WHERE l.id < 3 ORDER BY 1, 2"
            }) {
                assertParallelMatchesLegacy(compiler, context, sql);
                final String plan = explainBatch(compiler, context, sql);
                Assert.assertEquals(sql, 1, countPlanLines(plan, "Partial Sort", 4));
                assertGathersSortedResultOnly(sql, plan);
            }
            // the drivers of the scan evaluate the filter under the join, which fails for every ok from 100 to 299, and sort
            // the joined rows, so the query raises the error of the driver that fails first. The GROUP BY of an expression,
            // which equals its column, aggregates every row, see SemiJoinReduction
            final String driverFailure = "SELECT l.id, x.c FROM (SELECT id, pk FROM read_parquet('li.parquet') WHERE ok::DECIMAL(2, 0) >= 0) l"
                    + " JOIN (SELECT pk % 1_000 k, count() c FROM read_parquet('pa.parquet') GROUP BY k) x ON x.k = l.pk ORDER BY 1";
            Assert.assertEquals("inconvertible value: 100 [INT -> DECIMAL(2,0)]", failureOf(compiler, context, driverFailure, QueryEngine.LEGACY));
            final String batchFailure = failureOf(compiler, context, driverFailure, QueryEngine.BATCH);
            Assert.assertTrue(batchFailure, batchFailure.matches("inconvertible value: [12]\\d\\d \\[INT -> DECIMAL\\(2,0\\)]"));
            final String driverFailurePlan = explainBatch(compiler, context, driverFailure);
            Assert.assertEquals(driverFailure, 1, countPlanLines(driverFailurePlan, "Partial Sort", 4));
            assertGathersSortedResultOnly(driverFailure, driverFailurePlan);
            TestUtils.assertContains(driverFailure, driverFailurePlan, """
                    |*  4 | S2  |       └─Hash Join              |              |       4 |
                    |   5 | S2  |         ├─Projection           |              |       4 |
                    |*  6 | S2  |         │ └─Filter             |              |       4 |
                    |*  7 | S2  |         │   └─Function Scan    | read_parquet |       4 |
                    """);
            // the join that applies a filter of random draws runs on one driver, which reads the rows its input's drivers
            // hand over as they arrive
            for (String filter : new String[]{"l.pk + rnd_int() > x.k", "(l.pk + rnd_int())::DECIMAL(3, 0) > x.k"}) {
                final String sql = "SELECT x.c, l.flag FROM read_parquet('li.parquet') l JOIN (SELECT pk % 1_000 k, count() c FROM read_parquet('pa.parquet')"
                        + " GROUP BY k) x ON x.k = l.pk WHERE " + filter + " GROUP BY x.c, l.flag ORDER BY 1, 2";
                final String plan = explainBatch(compiler, context, sql);
                TestUtils.assertContains(sql, plan, "delivers ready batches to Group By, which reads no order");
                TestUtils.assertContains(sql, plan, "runs on one driver as it applies a filter that cannot run in parallel");
            }
            // the build of the SEMI join reads the keys of the rows of the join under it in any order, also where a
            // condition reads its rows
            final String keys = "SELECT o.prio, count() c FROM read_parquet('od.parquet') o WHERE o.ok IN (SELECT l.ok FROM read_parquet('li.parquet') l"
                    + " JOIN read_parquet('pa.parquet') p ON l.pk = p.pk WHERE l.flag > 1) ORDER BY 1";
            assertParallelMatchesLegacyOf(compiler, context, keys, "SELECT o.prio, count() c FROM od o JOIN (SELECT DISTINCT l.ok FROM li l"
                    + " JOIN pa p ON l.pk = p.pk WHERE l.flag > 1) l ON l.ok = o.ok ORDER BY 1");
            final String keysPlan = explainBatch(compiler, context, keys);
            TestUtils.assertContains(keys, keysPlan, "keeps the keys of its rows");
            TestUtils.assertNotContains(keys, keysPlan, "to Hash Build");
            final String condition = "SELECT o.prio, count() c FROM read_parquet('od.parquet') o WHERE EXISTS (SELECT * FROM read_parquet('li.parquet') l"
                    + " JOIN read_parquet('pa.parquet') p ON l.pk = p.pk WHERE l.ok = o.ok AND l.price > o.prio::DECIMAL(2, 0)) ORDER BY 1";
            assertParallelMatchesLegacyOf(compiler, context, condition, "SELECT o.prio, count() c FROM od o JOIN (SELECT DISTINCT o2.ok FROM od o2"
                    + " JOIN li l ON l.ok = o2.ok JOIN pa p ON l.pk = p.pk WHERE l.price > o2.prio::DECIMAL(2, 0)) s ON s.ok = o.ok ORDER BY 1");
            final String conditionPlan = explainBatch(compiler, context, condition);
            TestUtils.assertContains(condition, conditionPlan, """
                    |   7 | S4  |           └─Hash Build          |              |       4 |
                    |   8 | S4  |             └─Projection        |              |       4 |
                    |*  9 | S4  |               └─Hash Join       |              |       4 |
                    """);
            TestUtils.assertNotContains(condition, conditionPlan, "to Hash Build");
            // each driver keeps the first rows of those it joins to the minima of the correlated sub-query, which reads the
            // input it shares with the outer query in any order
            final String correlated = "SELECT p.pk, l.id, l.price FROM read_parquet('pa.parquet') p JOIN read_parquet('li.parquet') l ON l.pk = p.pk"
                    + " WHERE p.pk % 7 = 1 AND l.price = (SELECT min(l2.price) FROM read_parquet('li.parquet') l2 WHERE l2.pk = p.pk)"
                    + " ORDER BY l.price DESC, l.id LIMIT 10";
            assertParallelMatchesLegacyOf(compiler, context, correlated, "SELECT p.pk, l.id, l.price FROM pa p JOIN li l ON l.pk = p.pk"
                    + " JOIN (SELECT pk, min(price) mp FROM li GROUP BY pk) m ON m.pk = p.pk WHERE p.pk % 7 = 1 AND l.price = m.mp"
                    + " ORDER BY l.price DESC, l.id LIMIT 10");
            final String correlatedPlan = explainBatch(compiler, context, correlated);
            Assert.assertEquals(correlated, 1, countPlanLines(correlatedPlan, "Partial Top K", 4));
            TestUtils.assertContains(correlated, correlatedPlan, "Shared Read #1");
            TestUtils.assertNotContains(correlated, correlatedPlan, "Gather");
        });
    }

    @Test
    public void testRowAccessBlockJoinPairsEachRowOnce() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16);
        runParallel(4, (engine, compiler, context) -> {
            // 64 driving rows in frames of 16, which four drivers read; the build reads the 15 MB of v on the pages of r
            engine.execute("CREATE TABLE l AS (SELECT x::INT x FROM long_sequence(64))", context);
            engine.execute("CREATE TABLE r AS (SELECT x::int y, '" + "v".repeat(512) + "'::varchar v FROM long_sequence(30_000))", context);
            // each x joins the last x rows of d, those after 60_000 - 2x
            final String sql = "SELECT l.x, d.y, length(d.v) n FROM l JOIN (SELECT y * 2 y, v FROM r) d ON d.y > 60_000 - 2 * l.x";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                assertRowAccessBlockJoin(compiler, context, sql);
                // explicit reads keep no pages, so the build copies the values
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, (isExplicitRead() ? 64L : 8L) << 20);
                for (int pass = 0; pass < 2; pass++) {
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final Record row = cursor.getRecord();
                        for (int x = 1; x <= 64; x++) {
                            final BitSet ys = new BitSet();
                            for (int i = 0; i < x; i++) {
                                Assert.assertTrue(cursor.hasNext());
                                Assert.assertEquals(x, row.getInt(0));
                                ys.set((60_000 - row.getInt(1)) / 2);
                                Assert.assertEquals(0, row.getInt(1) % 2);
                                Assert.assertEquals(512, row.getInt(2));
                            }
                            Assert.assertEquals(x, ys.cardinality());
                            Assert.assertEquals(x, ys.length());
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                    Assert.assertNull(context.getMemoryTracker());
                }
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testRowCountsKeepTheirGroupsAcrossReopens() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 512);
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("""
                    CREATE TABLE count_shards AS (
                        SELECT x id,
                               CASE WHEN x%43 = 0 THEN NULL WHEN x%11 = 0 THEN 0
                                    ELSE (x*7919%4093-2046)::INT END k,
                               CASE WHEN x%19 = 0 THEN NULL ELSE ((x%257)+1)::INT::IPv4 END ip,
                               CASE WHEN x%17 = 0 THEN NULL ELSE ('s' || (x%251))::SYMBOL END s,
                               timestamp_sequence(0,1000000) ts
                        FROM long_sequence(49201)
                    ) TIMESTAMP(ts) PARTITION BY HOUR
                    """, context);
            try (SqlExecutionContextImpl serial = aggregateParSerialContext(engine, context)) {
                for (String key : new String[]{"k", "ip", "s"}) {
                    final String sql = "SELECT " + key + ", count(*) FROM count_shards WHERE id >= :lo AND id%7 <> 0";
                    context.getBindVariableService().setLong("lo", 1);
                    assertPlanLine(compiler, context, sql, "Partial Group By", 4);
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory counts = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (long lo : new long[]{1, 32761, 49199, 50000, 1}) {
                            serial.getBindVariableService().setLong("lo", lo);
                            context.getBindVariableService().setLong("lo", lo);
                            final String expected = printRows(compiler, serial, sql, QueryEngine.LEGACY);
                            TestUtils.assertEquals(sql, sortedRows(expected), sortedRows(printFactoryRows(counts, context)));
                        }
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
            }
        });
    }

    @Test
    public void testScalarCursorCardinalityAcrossComparisonTypes() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table scalars as (select x::int i, x l, x::double d, x::timestamp ts from long_sequence(2))");
            final String error = "scalar sub-query returned more than one row";
            for (String column : new String[]{"i", "l", "d", "ts", "null"}) {
                final boolean isNull = column.equals("null");
                final String select = "select " + (isNull ? "ts" : column) + " from scalars";
                for (String op : isNull ? new String[]{"=", "!=", "<>"} : new String[]{"=", "!=", "<>", "<", "<=", ">", ">="}) {
                    for (boolean swapped : new boolean[]{false, true}) {
                        final String prefix = "select " + (swapped ? "" : column + op);
                        final String suffix = (swapped ? op + column : "") + " from scalars";
                        assertBatchMatchesLegacy(prefix + "(" + select + " where l=3)" + suffix);
                        assertBatchFailsLikeLegacy(prefix + "(" + select + ")" + suffix, error);
                    }
                }
            }
        });
    }

    @Test
    public void testScalarSubqueryFiltersOfTheProbingInputRunInTheJoinDrivers() throws Exception {
        // the drivers of a hash join that probes with a scan run the scan's filter ahead of their probes, also where it
        // reads a scalar sub-query, whose value they share: the first driver reads the sub-query, once an execution
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE pr AS (SELECT x id, (x % 700)::INT k, (x % 5)::INT g, "
                    + "CASE WHEN x % 11 != 0 THEN (x % 1_999) / 4.0 END::DECIMAL(15, 2) price FROM long_sequence(12_000))", context);
            engine.execute("CREATE TABLE bd AS (SELECT (x * 3)::INT k, x v FROM long_sequence(200))", context);
            writeParquet(engine, "pr", "pr.parquet", 512);
            writeParquet(engine, "bd", "bd.parquet", 64);
            context.changePageFrameSizes(512, 512);
            final String average = "(SELECT avg(price) FROM pr WHERE price > 0 AND test_latched_counter())";
            final String[] predicates = {
                    "p.price > " + average,
                    average + " < p.price AND p.g != 2",
                    "(p.g = 1 OR p.price <= " + average + ")",
                    "p.id > (SELECT max(id) / 2 FROM pr WHERE test_latched_counter())",
                    // a value that is NULL, and one of no row
                    "p.price != (SELECT max(price) FROM pr WHERE id < 0 AND test_latched_counter())",
                    "p.price = (SELECT price FROM pr WHERE id < 0 AND test_latched_counter())"
            };
            // each join, and an equivalent one that legacy runs
            final String[][] joins = {
                    {"Hash Join", " p JOIN %b b ON p.k = b.k WHERE %p", null},
                    {"Hash Left Join", " p LEFT JOIN %b b ON p.k = b.k WHERE %p", null},
                    {"Hash Semi Join", " p WHERE %p AND EXISTS (SELECT * FROM %b b WHERE b.k = p.k)", " p JOIN bd b ON p.k = b.k WHERE %p"},
                    {"Hash Anti Join", " p WHERE %p AND NOT EXISTS (SELECT * FROM %b b WHERE b.k = p.k)", " p LEFT JOIN bd b ON p.k = b.k WHERE %p AND b.k = NULL"}
            };
            try {
                for (boolean isParquet : new boolean[]{false, true}) {
                    final String probe = isParquet ? "read_parquet('pr.parquet')" : "pr";
                    final String build = isParquet ? "read_parquet('bd.parquet')" : "bd";
                    for (String[] join : joins) {
                        for (String predicate : predicates) {
                            final String head = "SELECT p.g, count() c, sum(p.id) s FROM ";
                            final String sql = head + probe + join[1].replace("%b", build).replace("%p", predicate) + " GROUP BY p.g ORDER BY p.g";
                            final String reference = join[2] == null ? sql : head + "pr" + join[2].replace("%p", predicate) + " GROUP BY p.g ORDER BY p.g";
                            final String plan = explainBatch(compiler, context, sql).replaceAll(" +", " ");
                            // the scan, its filter and the probes run in the same drivers, which hand no rows over; the
                            // dictionary of one column does not decide the OR of two
                            final String mark = predicate.contains(" OR ") ? "| 7 | S3 |" : "|* 7 | S3 |";
                            TestUtils.assertContains(sql, plan, "└─" + join[0] + " | | 4 |\n|* 6 | S3 | " + (isParquet
                                    ? "├─Filter | | 4 |\n" + mark + " │ ├─Function Scan | read_parquet | 4 |" : "├─Table Scan | pr | 4 |"));
                            TestUtils.assertNotContains(sql, plan, "serial order");
                            Assert.assertEquals(plan, 2, plan.split("Subquery #", -1).length);
                            assertParallelMatchesLegacyOf(compiler, context, sql, reference);
                            for (boolean isReversed : new boolean[]{false, true}) {
                                engine.getBatchTestHooks().setLaneOrderReversed(isReversed);
                                TestLatchedCounterFunctionFactory.reset(null);
                                final String expected = printRows(compiler, context, reference, QueryEngine.LEGACY);
                                final int reads = TestLatchedCounterFunctionFactory.getCount();
                                TestLatchedCounterFunctionFactory.reset(null);
                                Assert.assertEquals(sql, expected, printRows(compiler, context, sql, QueryEngine.BATCH));
                                Assert.assertEquals(sql, reads, TestLatchedCounterFunctionFactory.getCount());
                            }
                            engine.getBatchTestHooks().setLaneOrderReversed(false);
                        }
                        // a sub-query of more than one row fails as the first driver opens, at its position, and the next
                        // execution reads it again
                        final String failing = "SELECT count() c FROM " + probe + join[1].replace("%b", build).replace("%p", "p.price > (SELECT price FROM pr WHERE id < 3)");
                        for (int i = 0; i < 2; i++) {
                            try {
                                printRows(compiler, context, failing, QueryEngine.BATCH);
                                Assert.fail(failing);
                            } catch (SqlException e) {
                                Assert.assertEquals(failing, "[" + (failing.indexOf("(SELECT price") + 1) + "] scalar sub-query returned more than one row", e.getMessage());
                            }
                        }
                    }
                    // the drivers of the input the join builds run its filter alike, also where the join picks the input it
                    // builds as it executes, the first one here, which reports fewer rows
                    final String filtered = "(SELECT * FROM " + build + " WHERE v::DECIMAL(9, 1) <= (SELECT max(price) / 4 FROM pr WHERE test_latched_counter())) b";
                    for (String inputs : new String[]{probe + " p JOIN " + filtered, filtered + " JOIN " + probe + " p"}) {
                        final String sql = "SELECT p.g, count() c, sum(p.id) s, sum(b.v) t FROM " + inputs + " ON p.k = b.k GROUP BY p.g ORDER BY p.g";
                        final String plan = explainBatch(compiler, context, sql).replaceAll(" +", " ");
                        Assert.assertEquals(plan, 2, plan.split("Subquery #", -1).length);
                        TestUtils.assertContains(sql, plan, isParquet ? "─Filter | | 4 |" : "─Table Scan | bd | 4 |");
                        TestUtils.assertNotContains(sql, plan, "serial order");
                        TestLatchedCounterFunctionFactory.reset(null);
                        final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                        final int reads = TestLatchedCounterFunctionFactory.getCount();
                        TestLatchedCounterFunctionFactory.reset(null);
                        Assert.assertEquals(sql, expected, printRows(compiler, context, sql, QueryEngine.BATCH));
                        Assert.assertEquals(sql, reads, TestLatchedCounterFunctionFactory.getCount());
                        assertParallelMatchesLegacy(compiler, context, sql);
                    }
                }
            } finally {
                engine.getBatchTestHooks().setLaneOrderReversed(false);
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testSharedObjectLanesInstantiateInAnyOrder() throws Exception {
        // the stages of each driver share the objects of the execution by handle, which the segment builds before them or
        // the first of them that the execution builds builds, whatever the order: executions that build the stages of
        // each segment stage by stage, the last driver first, return legacy's rows, and the plan runs each shape in four
        // drivers
        runParallel(4, (engine, compiler, context) -> {
            sharedObjectTables(engine, context);
            for (String sql : SHARED_OBJECT_SHAPES) {
                TestUtils.assertContains(sql, explainBatch(compiler, context, sql), "|       4 |");
            }
            engine.getBatchTestHooks().setLaneOrderReversed(true);
            try {
                for (String sql : SHARED_OBJECT_SHAPES) {
                    assertSharedObjectExecutionsMatchLegacy(compiler, context, sql);
                }
            } finally {
                engine.getBatchTestHooks().setLaneOrderReversed(false);
            }
        });
    }

    @Test
    public void testSleepInJoinAndSetInputs() throws Exception {
        assertMemoryLeak(() -> {
            assertBatch("SELECT count() FROM sleep(0.002) a CROSS JOIN sleep(0.002) b", "count\n1\n", null);
            assertBatch("SELECT count() FROM (SELECT sleep FROM sleep(0.002) UNION ALL SELECT sleep FROM sleep(0.002))", "count\n2\n", null);
            assertBatch("SELECT 3 i FROM sleep(0.002) INTERSECT SELECT 3 i FROM sleep(0.002)", "i\n3\n", null);
        });
    }

    @Test
    public void testSmallLongSumReopensAcrossFrameBoundaries() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE small_sum (k LONG, v DOUBLE)", context);
            final String sql = "SELECT k, sum(v) s FROM small_sum GROUP BY k";
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int rows : new int[]{1, 2048, 2049, 1024, 1000, 0, 17}) {
                    context.changePageFrameSizes(rows == 1024 ? 64 : 4096, rows == 1024 ? 64 : 4096);
                    engine.execute("TRUNCATE TABLE small_sum", context);
                    if (rows != 0) {
                        // Include the out-of-line zero key, NULL keys and values, resizes and multiple updates per group.
                        final String key = rows == 2048 ? "x - 2048" : "CASE WHEN x % 23 = 0 THEN NULL ELSE (x - 1) % 67 END";
                        engine.execute("INSERT INTO small_sum SELECT " + key + ", CASE WHEN x % 7 = 1 THEN NULL ELSE "
                                + "(x - 9)::DOUBLE END FROM long_sequence(" + rows + ")", context);
                    }
                    final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                    context.setQueryEngine(QueryEngine.BATCH);
                    final String first = printFactoryRows(factory, context);
                    // Without ORDER BY the groups have no order, in either engine and from execution to execution.
                    Assert.assertEquals(expected.lines().sorted().toList(), first.lines().sorted().toList());
                    TestUtils.assertEquals(sortedRows(first), sortedRows(printFactoryRows(factory, context)));
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
            assertParallelMatchesLegacy(compiler, context, sql + " ORDER BY k");
            assertParallelMatchesLegacy(compiler, context, "SELECT k, sum(v) FILTER (WHERE v > 2) FROM small_sum GROUP BY k ORDER BY k");
            assertParallelMatchesLegacy(compiler, context, "SELECT k, sum(v * 2), count() FROM small_sum GROUP BY k ORDER BY k");
            engine.execute("ALTER TABLE small_sum ADD COLUMN extra DOUBLE", context);
            assertParallelMatchesLegacy(compiler, context, "SELECT k, sum(extra) FROM small_sum GROUP BY k ORDER BY k");
            assertParallelMatchesLegacy(compiler, context, "SELECT k, extra FROM small_sum WHERE k % 2 = 0");
        });
    }

    @Test
    public void testSmallScanRemainderRebindsAndCrossesPartitions() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE mod_scan (k LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("INSERT INTO mod_scan SELECT CASE WHEN x = 7 THEN NULL ELSE x - 9 END, "
                    + "timestamp_sequence(0, 1000000) FROM long_sequence(17)", context);
            final String sql = "SELECT k FROM mod_scan WHERE k % $1 != $2";
            context.getBindVariableService().setLong(0, 3);
            context.getBindVariableService().setLong(1, 0);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                for (int i = 0; i < 2; i++) {
                    for (long divisor : new long[]{0, Numbers.LONG_NULL, -3, 3, -1, 1, Long.MAX_VALUE}) {
                        context.getBindVariableService().setLong(0, divisor);
                        context.getBindVariableService().setLong(1, divisor == 0 ? Numbers.LONG_NULL : 0);
                        final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                        context.setQueryEngine(QueryEngine.BATCH);
                        TestUtils.assertEquals(expected, printFactoryRows(factory, context));
                    }
                    if (i == 0) {
                        engine.execute("INSERT INTO mod_scan SELECT x, timestamp_sequence('2020-01-01', 1000000) FROM long_sequence(8)", context);
                    }
                }
            } finally {
                context.getBindVariableService().clear();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSmallScanReopensAcrossFrameBoundaries() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE small_scan (k LONG, v DOUBLE)", context);
            for (String predicate : new String[]{"k % 7 = -1", "k % -7 != 2", "k % 10000 = 9999", "k > 3"}) {
                final String sql = "SELECT k, v FROM small_scan WHERE " + predicate;
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    for (int rows : new int[]{0, 1, 1000, 2048, 2049, 1024, 999}) {
                        context.changePageFrameSizes(rows == 1024 ? 64 : 4096, rows == 1024 ? 64 : 4096);
                        engine.execute("TRUNCATE TABLE small_scan", context);
                        if (rows > 0) {
                            engine.execute("INSERT INTO small_scan SELECT CASE WHEN x % 19 = 0 THEN NULL ELSE x - 500 END, "
                                    + "x::DOUBLE FROM long_sequence(" + rows + ")", context);
                        }
                        final String expected = printRows(compiler, context, sql, QueryEngine.LEGACY);
                        context.setQueryEngine(QueryEngine.BATCH);
                        TestUtils.assertEquals(expected, printFactoryRows(factory, context));
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            final boolean first = cursor.hasNext();
                            cursor.toTop();
                            Assert.assertEquals(first, cursor.hasNext());
                        }
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testSortAndHashJoinAcrossCopiedAndNativePages() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table r as (select x id, (x % 811)::varchar k, lpad(x::varchar, 30, '0')::varchar payload, "
                    + "timestamp_sequence(0, 60_000_000) ts from long_sequence(10_000)) timestamp(ts) partition by day", context);
            engine.execute("alter table r convert partition to parquet where ts < '1970-01-03'", context);
            engine.execute("create table p as (select x id, (x * 113)::varchar k from long_sequence(8))", context);
            assertParallelMatchesLegacy(compiler, context, "select id, payload from r order by k, id desc");
            assertParallelMatchesLegacy(compiler, context, "select id, payload from r order by k, id desc limit -2700");
            for (String limit : new String[]{"17", "0", "9500"}) {
                final String build = "(select * from r where id <= " + limit + ") b";
                assertParallelMatchesLegacy(compiler, context, "select p.id, b.id, b.payload from p left join " + build
                        + " on p.k = b.k and b.id % 3 <> 0");
            }
        });
    }

    @Test
    public void testSortLargeAcrossPageFramesMatchesLegacy() throws Exception {
        assertMemoryLeak(() -> {
            createAllTypes(10_000, "DAY");
            sqlExecutionContext.changePageFrameSizes(100, 1_000);
            try {
                assertBatchMatchesLegacy("SELECT * FROM all_types ORDER BY a_int, a_varchar DESC", null);
                assertBatchMatchesLegacy("SELECT * FROM all_types WHERE a_boolean ORDER BY a_symbol DESC, a_long", null);
                assertBatchMatchesLegacy("SELECT * FROM all_types ORDER BY a_double LIMIT 2_500", null);
            } finally {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        });
    }

    @Test
    public void testSumLongCrossesNullSentinel() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE agg (k INT, s SYMBOL INDEX, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("""
                    INSERT INTO agg VALUES (1,'hit',9223372036854775807L,0),(1,'hit',1,1),(2,'hit',null,2),
                      (3,'hit',7,3),(4,'hit',9223372036854775807L,4),(4,'hit',1,5)
                    """, context);
            engine.execute("INSERT INTO agg SELECT 0,'miss',null,x::timestamp FROM long_sequence(4096)", context);
            engine.execute("INSERT INTO agg VALUES (1,'hit',1,'1970-01-02')", context);
            engine.execute("CREATE TABLE frames AS (SELECT v,ts FROM agg WHERE k=1) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            engine.execute("ALTER TABLE frames ADD COLUMN top_key INT", context);
            final StringSink actual = new StringSink();
            final QueryEngine previousEngine = context.getQueryEngine();
            try (SqlExecutionContext serial = TestUtils.createSqlExecutionCtx(engine)) {
                for (SqlExecutionContext execution : new SqlExecutionContext[]{serial, context}) {
                    // legacy's functions, which add row by row, take a partial sum of Long.MIN_VALUE for NULL
                    execution.setQueryEngine(QueryEngine.BATCH);
                    for (String sql : new String[]{
                            "SELECT k,sum(v) total FROM agg WHERE s='hit' ORDER BY k",
                            "SELECT k,sum(CASE WHEN k>0 THEN v ELSE null END) total FROM agg WHERE k>0 ORDER BY k"
                    }) {
                        TestUtils.printSql(compiler, execution, sql, actual);
                        TestUtils.assertEquals(sql, "k\ttotal\n1\t-9223372036854775807\n2\tnull\n3\t7\n4\tnull\n", actual);
                    }
                    TestUtils.printSql(compiler, execution, "SELECT sum(v) total FROM agg", actual);
                    TestUtils.assertEquals("total\n8\n", actual);
                    TestUtils.printSql(compiler, execution, "SELECT sum(v) total FROM frames", actual);
                    TestUtils.assertEquals("total\n-9223372036854775807\n", actual);
                    // the vectorized keyed aggregates of legacy count the values
                    for (QueryEngine queryEngine : QueryEngine.values()) {
                        execution.setQueryEngine(queryEngine);
                        TestUtils.printSql(compiler, execution, "SELECT k,sum(v) total FROM agg ORDER BY k", actual);
                        TestUtils.assertEquals("k\ttotal\n0\tnull\n1\t-9223372036854775807\n2\tnull\n3\t7\n4\tnull\n", actual);
                        TestUtils.printSql(compiler, execution, "SELECT top_key,sum(v) total FROM frames", actual);
                        TestUtils.assertEquals("top_key\ttotal\nnull\t-9223372036854775807\n", actual);
                    }
                }
            } finally {
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSupportArrayVarcharValuesAcrossBatches() throws Exception {
        // a join build and a window hold the arrays of every row, many pages of them from page frames of 12 partitions
        assertMemoryLeak(() -> {
            execute("CREATE TABLE big AS (SELECT x id, timestamp_sequence(0, 10_000_000) ts FROM long_sequence(100_000)) TIMESTAMP(ts) PARTITION BY DAY");
            final VarcharArrayParser varchars = new VarcharArrayParser();
            final String value = "{" + "多字节".repeat(4) + ",NULL,\"\",𝄞}";
            final int weakVarchar = ColumnType.encodeArrayTypeWithWeakDims(ColumnType.VARCHAR, false);
            try {
                for (String[] query : new String[][]{
                        {"SELECT y.id, x.arr FROM big y JOIN (SELECT id, $1 arr FROM big) x ON x.id = y.id WHERE y.id % 25_000 = 0",
                                "id\tarr\n25000\t%1$s\n50000\t%1$s\n75000\t%1$s\n100000\t%1$s\n"},
                        {"SELECT x.id, x.arr, y.id id1 FROM (SELECT id, $1 arr FROM big) x JOIN big y ON x.id = y.id WHERE y.id % 25_000 = 0",
                                "id\tarr\tid1\n25000\t%1$s\t25000\n50000\t%1$s\t50000\n75000\t%1$s\t75000\n100000\t%1$s\t100000\n"},
                        {"SELECT id, arr, lag(id) OVER (ORDER BY id) l FROM (SELECT id, $1 arr FROM big UNION ALL SELECT id + 100_000, $1 FROM big) LIMIT -3",
                                "id\tarr\tl\n199998\t%1$s\t199997\n199999\t%1$s\t199998\n200000\t%1$s\t199999\n"}
                }) {
                    assertSupportArrayBindReturnsValue(query[0], query[1], () -> bindVariableService.define(0, weakVarchar, 0), () -> {
                        varchars.of(value);
                        bindVariableService.setArray(0, varchars);
                    });
                    assertSupportArrayBindReturnsValue(query[0], query[1], () -> {
                        varchars.of(value);
                        bindVariableService.setArray(0, varchars);
                    }, () -> {
                    });
                }
            } finally {
                varchars.close();
                bindVariableService.clear();
            }
        });
    }

    @Test
    public void testSupportSourceRowsRetainRecordSymbolsAcrossBatches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE held_fields AS (SELECT x::INT i, ('v' || (x % 43))::SYMBOL s FROM long_sequence(4_111))");
            final SupportSourceHooks hooks = new SupportSourceHooks();
            hooks.recordDepth = 1;
            registerSupportSourceFunctions(engine, hooks);
            final String rows = "support_rows('SELECT i, s FROM held_fields')";
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try {
                assertBatch("SELECT (r).i i FROM " + rows + " ORDER BY i DESC LIMIT 2", "i\n4111\n4110\n", null);
                try (RecordCursorFactory reference = select("SELECT i, s FROM held_fields ORDER BY i DESC");
                     RecordCursor expected = reference.getCursor(sqlExecutionContext)) {
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = select("SELECT r FROM " + rows + " ORDER BY (r).i DESC");
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int i = 4_111; i > 0; i--) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertTrue(expected.hasNext());
                            final Record row = cursor.getRecord().getRecord(0);
                            Assert.assertEquals(i, row.getInt(0));
                            TestUtils.assertEquals("v" + i % 43, row.getSymA(1));
                            TestUtils.assertEquals(expected.getRecord().getSymA(1), row.getSymB(1));
                        }
                        Assert.assertFalse(cursor.hasNext());
                        Assert.assertFalse(expected.hasNext());
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
                unregisterSupportSourceFunctions(engine);
            }
            Assert.assertEquals(hooks.instances.get(), hooks.closes.get());
        });
    }

    @Test
    public void testTableAliasesShareSnapshotAcrossCommit() throws Exception {
        assertTableSnapshot("SELECT a.x v FROM t a UNION ALL SELECT b.y v FROM t b", "v\n1\n10\n", "v\n1\n2\n10\n20\n");
    }

    @Test
    public void testTimeJoinsRunAgainOverOtherRows() throws Exception {
        // the first driver of a join keeps its state from one execution to the next, but nothing of the rows
        runParallel(4, (engine, compiler, context) -> {
            for (String table : new String[]{"m", "s"}) {
                engine.execute("CREATE TABLE " + table + " (id LONG, k SYMBOL, t VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);
            }
            final String copied = "(SELECT id * 2 id, k, t, ts FROM s) s";
            final String window = " RANGE BETWEEN 3 seconds PRECEDING AND 3 seconds FOLLOWING";
            for (String sql : new String[]{
                    "SELECT m.id, s.id, s.k, s.t FROM m ASOF JOIN s ON (k)",
                    "SELECT m.id, s.id, s.k, s.t FROM m ASOF JOIN s",
                    "SELECT m.id, s.id, s.k, s.t FROM m ASOF JOIN " + copied + " ON (k)",
                    "SELECT m.id, s.id, s.k, s.t FROM m LT JOIN s ON (k)",
                    "SELECT m.id, m.t, s.id, s.k, s.t FROM m SPLICE JOIN s ON (k)",
                    "SELECT m.id, h.offset, s.id, s.t FROM m HORIZON JOIN s ON (k) LIST (-2s, 0s, 3s) AS h",
                    "SELECT m.id, h.offset, s.id, s.t FROM m HORIZON JOIN " + copied + " LIST (-2s, 0s, 3s) AS h",
                    "SELECT m.id, count() c, sum(s.id) n FROM m WINDOW JOIN s ON (k)" + window + " EXCLUDE PREVAILING",
                    "SELECT m.id, count() c, max(s.id) n FROM m WINDOW JOIN s ON s.id > m.id - 9" + window + " INCLUDE PREVAILING",
                    "SELECT m.id, count() c, sum(s.id) n FROM m WINDOW JOIN " + copied + " ON (k)" + window + " INCLUDE PREVAILING"
            }) {
                // legacy refuses a sub-query on the right side of a HORIZON or WINDOW JOIN: it doubles the values of the pairs
                final boolean isTableOnly = sql.contains(copied) && !sql.contains("ASOF");
                final String legacySql = isTableOnly ? sql.replace(copied, "s s").replace("sum(s.id)", "sum(s.id * 2)").replace("s.id,", "s.id * 2 id1,") : sql;
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final int[][] sizes = {{1, 1}, {1, 0}, {0, 1}, {5_000, 3_000}, {1, 2_000}, {40, 1}, {1, 1}};
                    for (int i = 0; i < sizes.length; i++) {
                        for (int side = 0; side < 2; side++) {
                            final String table = side == 0 ? "m" : "s";
                            engine.execute("TRUNCATE TABLE " + table, context);
                            // the symbols have other ids each time
                            engine.execute("INSERT INTO " + table + " SELECT x, 'k' || (x * " + (i + 1) + " % 7), 'text ' || x || ' of " + i
                                    + "', timestamp_sequence('2024-01-01', 1_500_000) FROM long_sequence(" + sizes[i][side] + ")", context);
                        }
                        final String expected = printRows(compiler, context, legacySql, QueryEngine.LEGACY);
                        context.setQueryEngine(QueryEngine.BATCH);
                        assertRowsMatchLegacy(compiler, context, sql, expected, printFactoryRows(factory, context));
                        // an execution that ends early, or fails, leaves nothing behind either
                        try (RecordCursor cursor = factory.getCursor(context)) {
                            cursor.hasNext();
                        }
                        final boolean isWithinLimit = memoryFloorRows(factory, context, 512, new StringSink()) != null;
                        Assert.assertTrue(sql, sizes[i][0] < 5_000 || !isWithinLimit);
                        assertRowsMatchLegacy(compiler, context, sql, expected, printFactoryRows(factory, context));
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                }
            }
        });
    }

    @Test
    public void testTopKPresortedGroupCrossesFrameBoundary() throws Exception {
        runParallel(4, (engine, compiler, context) -> {
            engine.execute("create table t as (select ((x-1)/4)::timestamp ts, x id,"
                    + " case when x between 41 and 46 then 0 else (200-x%91)::int end k from long_sequence(300))"
                    + " timestamp(ts) partition by day bypass wal", context);
            context.changePageFrameSizes(2, 2);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (String order : new String[]{"ts, k limit 5", "k limit 3", "k limit 2,5", "k limit -3"}) {
                    final String sql = "select id from t order by " + order;
                    assertParallelMatchesLegacy(compiler, context, sql);
                    if (order.startsWith("ts")) {
                        context.setQueryEngine(QueryEngine.BATCH);
                        final StringSink result = new StringSink();
                        TestUtils.printSql(compiler, context, sql, result);
                        TestUtils.assertEquals("id\n4\n3\n2\n1\n8\n", result);
                    }
                }
            } finally {
                context.restoreToDefaultPageFrameSizes();
                context.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testUnnestAcrossBatches() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE r (id INT, j VARCHAR)");
            execute("INSERT INTO r VALUES (1, '[" + "17,".repeat(4096) + "99]'), (2, '[]'), (3, '[3]')");
            final String sql = "SELECT r.id, u.n, u.x FROM r, UNNEST(r.j COLUMNS(x INT)) WITH ORDINALITY u(x, n) "
                    + "WHERE u.n IN (1, 2048, 2049, 4096, 4097)";
            final String expected = """
                    id\tn\tx
                    1\t1\t17
                    1\t2048\t17
                    1\t2049\t17
                    1\t4096\t17
                    1\t4097\t99
                    3\t1\t3
                    """;
            assertQuery(sql).noRandomAccess().sizeMayVary().returns(expected);
            assertBatch(sql, expected, null);
        });
    }
}
